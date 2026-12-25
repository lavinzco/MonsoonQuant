package publisher

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lavinzco/fhft/go-marketdata/internal/protocol"
)

const (
	defaultSubscriberBuf = 4096
	writeDeadline        = 2 * time.Second
)

// Publisher defines the interface used by market data feeds to publish normalized events.
type Publisher interface {
	Publish(event any) error
	NextSeq() uint64
}

type subscriber struct {
	id   uint64
	conn net.Conn
	ch   chan []byte
}

// TapeOptions controls optional NDJSON/gzip tape recording, UTC daily rotation, and auto-pruning.
type TapeOptions struct {
	Path          string
	RotateDaily   bool
	RetentionDays int
}

// UDSPublisher broadcasts NDJSON market data frames to all connected Unix Domain Socket clients,
// with non-blocking drop-oldest backpressure per subscriber and optional gzipped tape recording.
type UDSPublisher struct {
	socketPath string
	listener   net.Listener
	seq        atomic.Uint64
	subIDGen   atomic.Uint64
	dropped    atomic.Uint64
	published  atomic.Uint64

	mu   sync.RWMutex
	subs map[uint64]*subscriber

	cacheMu      sync.RWMutex
	venueStatus  map[string][]byte
	venueBooks   map[string]map[string][]byte // venue -> cacheKey(symbol or symbol#legacy) -> frame
	venueStats   map[string]map[string][]byte // venue -> symbol -> frame
	venueGuards  map[string]map[string][]byte // venue -> symbol -> frame
	qfexBooks    map[string][]byte            // backward-compat alias for legacy tests
	lighterBooks map[string][]byte            // backward-compat alias for legacy tests

	tapeMu            sync.Mutex
	tapeBasePath      string
	tapeRotateDaily   bool
	tapeRetentionDays int
	tapeCurrentDay    string
	tapeFile          *os.File
	tapeGz            *gzip.Writer
	tapeBuf           *bufio.Writer
}

func NewUDSPublisher(socketPath, tapePath string) (*UDSPublisher, error) {
	return NewUDSPublisherWithOptions(socketPath, TapeOptions{Path: tapePath})
}

func NewUDSPublisherWithOptions(socketPath string, tapeOpts TapeOptions) (*UDSPublisher, error) {
	if err := os.MkdirAll(filepath.Dir(socketPath), 0o755); err != nil {
		return nil, fmt.Errorf("mkdir socket dir: %w", err)
	}
	if err := os.Remove(socketPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("remove stale socket %s: %w", socketPath, err)
	}
	ln, err := net.Listen("unix", socketPath)
	if err != nil {
		return nil, fmt.Errorf("listen unix %s: %w", socketPath, err)
	}
	if err := os.Chmod(socketPath, 0o600); err != nil {
		_ = ln.Close()
		return nil, fmt.Errorf("chmod socket %s: %w", socketPath, err)
	}

	p := &UDSPublisher{
		socketPath:        socketPath,
		listener:          ln,
		subs:              make(map[uint64]*subscriber),
		venueStatus:       make(map[string][]byte, 8),
		venueBooks:        make(map[string]map[string][]byte, 8),
		venueStats:        make(map[string]map[string][]byte, 8),
		venueGuards:       make(map[string]map[string][]byte, 8),
		qfexBooks:         make(map[string][]byte, 8),
		lighterBooks:      make(map[string][]byte, 8),
		tapeBasePath:      strings.TrimSpace(tapeOpts.Path),
		tapeRotateDaily:   tapeOpts.RotateDaily,
		tapeRetentionDays: tapeOpts.RetentionDays,
	}

	if p.tapeBasePath != "" {
		if err := p.openTapeLocked(time.Now().UTC()); err != nil {
			_ = ln.Close()
			return nil, err
		}
	}

	return p, nil
}

func splitTapeTemplate(basePath string) (dir, stem, ext string) {
	dir = filepath.Dir(basePath)
	base := filepath.Base(basePath)
	lower := strings.ToLower(base)
	switch {
	case strings.HasSuffix(lower, ".jsonl.gz"):
		return dir, base[:len(base)-len(".jsonl.gz")], ".jsonl.gz"
	case strings.HasSuffix(lower, ".ndjson.gz"):
		return dir, base[:len(base)-len(".ndjson.gz")], ".ndjson.gz"
	case strings.HasSuffix(lower, ".gz"):
		return dir, base[:len(base)-len(".gz")], ".gz"
	case strings.HasSuffix(lower, ".jsonl"):
		return dir, base[:len(base)-len(".jsonl")], ".jsonl.gz"
	default:
		return dir, base, ".jsonl.gz"
	}
}

func (p *UDSPublisher) closeTapeLocked() {
	if p.tapeBuf != nil {
		_ = p.tapeBuf.Flush()
		p.tapeBuf = nil
	}
	if p.tapeGz != nil {
		_ = p.tapeGz.Close()
		p.tapeGz = nil
	}
	if p.tapeFile != nil {
		_ = p.tapeFile.Close()
		p.tapeFile = nil
	}
}

func (p *UDSPublisher) openTapeLocked(nowUTC time.Time) error {
	p.closeTapeLocked()
	target := p.tapeBasePath
	day := nowUTC.Format("2006-01-02")
	if p.tapeRotateDaily {
		dir, stem, ext := splitTapeTemplate(p.tapeBasePath)
		target = filepath.Join(dir, fmt.Sprintf("%s_%s%s", stem, day, ext))
	}
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		return fmt.Errorf("mkdir tape dir: %w", err)
	}
	f, err := os.OpenFile(target, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("open tape %s: %w", target, err)
	}
	p.tapeFile = f
	p.tapeCurrentDay = day
	if strings.HasSuffix(strings.ToLower(target), ".gz") {
		p.tapeGz = gzip.NewWriter(f)
		p.tapeBuf = bufio.NewWriterSize(p.tapeGz, 64*1024)
	} else {
		p.tapeBuf = bufio.NewWriterSize(f, 64*1024)
	}
	if p.tapeRotateDaily && p.tapeRetentionDays > 0 {
		p.pruneOldTapesLocked(nowUTC)
	}
	slog.Info("tape recording opened", "path", target, "rotate_daily", p.tapeRotateDaily, "retention_days", p.tapeRetentionDays)
	return nil
}

func (p *UDSPublisher) pruneOldTapesLocked(nowUTC time.Time) {
	dir, stem, ext := splitTapeTemplate(p.tapeBasePath)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	prefix := stem + "_"
	cutoff := nowUTC.Truncate(24 * time.Hour).AddDate(0, 0, -p.tapeRetentionDays)
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasPrefix(name, prefix) || !strings.HasSuffix(name, ext) {
			continue
		}
		datePart := strings.TrimSuffix(strings.TrimPrefix(name, prefix), ext)
		fileDay, err := time.Parse("2006-01-02", datePart)
		if err != nil {
			continue
		}
		if fileDay.Before(cutoff) {
			full := filepath.Join(dir, name)
			if err := os.Remove(full); err == nil {
				slog.Info("pruned expired tape file", "path", full, "retention_days", p.tapeRetentionDays)
			}
		}
	}
}

func (p *UDSPublisher) ensureCacheMapsLocked() {
	if p.venueStatus == nil {
		p.venueStatus = make(map[string][]byte, 8)
	}
	if p.venueBooks == nil {
		p.venueBooks = make(map[string]map[string][]byte, 8)
	}
	if p.venueStats == nil {
		p.venueStats = make(map[string]map[string][]byte, 8)
	}
	if p.venueGuards == nil {
		p.venueGuards = make(map[string]map[string][]byte, 8)
	}
	if p.qfexBooks == nil {
		p.qfexBooks = make(map[string][]byte, 8)
	}
	if p.lighterBooks == nil {
		p.lighterBooks = make(map[string][]byte, 8)
	}
}

func (p *UDSPublisher) SocketPath() string { return p.socketPath }

func (p *UDSPublisher) NextSeq() uint64 { return p.seq.Add(1) }

func (p *UDSPublisher) Stats() (published, dropped uint64, subscribers int) {
	p.mu.RLock()
	n := len(p.subs)
	p.mu.RUnlock()
	return p.published.Load(), p.dropped.Load(), n
}

// Serve accepts subscriber connections until ctx is canceled.
func (p *UDSPublisher) Serve(ctx context.Context) {
	go func() {
		<-ctx.Done()
		_ = p.listener.Close()
	}()

	for {
		conn, err := p.listener.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			slog.Warn("uds accept error", "err", err)
			continue
		}
		sub := &subscriber{
			id:   p.subIDGen.Add(1),
			conn: conn,
			ch:   make(chan []byte, defaultSubscriberBuf),
		}
		// Atomically capture snapshot AND register subscriber under p.mu so no Publish()
		// (e.g. feed_status connected:false) can be missed between snapshot and registration.
		p.mu.Lock()
		for _, frame := range p.SnapshotFrames() {
			select {
			case sub.ch <- frame:
			default:
			}
		}
		p.subs[sub.id] = sub
		p.mu.Unlock()
		slog.Info("marketdata subscriber connected", "sub_id", sub.id)
		go p.writeLoop(ctx, sub)
	}
}

func (p *UDSPublisher) writeLoop(ctx context.Context, sub *subscriber) {
	defer func() {
		p.mu.Lock()
		delete(p.subs, sub.id)
		p.mu.Unlock()
		_ = sub.conn.Close()
		slog.Info("marketdata subscriber disconnected", "sub_id", sub.id)
	}()

	for {
		select {
		case <-ctx.Done():
			return
		case frame, ok := <-sub.ch:
			if !ok {
				return
			}
			_ = sub.conn.SetWriteDeadline(time.Now().Add(writeDeadline))
			if _, err := sub.conn.Write(frame); err != nil {
				if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
					slog.Warn("subscriber write failed", "sub_id", sub.id, "err", err)
				}
				return
			}
		}
	}
}

// Publish marshals event as a single newline-terminated JSON frame and fans it out to all subscribers.
func (p *UDSPublisher) Publish(event any) error {
	raw, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal event: %w", err)
	}
	frame := append(raw, '\n')
	p.published.Add(1)
	if p.tapeBasePath != "" {
		p.tapeMu.Lock()
		if p.tapeRotateDaily {
			nowUTC := time.Now().UTC()
			if day := nowUTC.Format("2006-01-02"); day != p.tapeCurrentDay {
				if err := p.openTapeLocked(nowUTC); err != nil {
					slog.Warn("daily tape rotation failed", "err", err)
				}
			}
		}
		if p.tapeBuf != nil {
			_, _ = p.tapeBuf.Write(frame)
		}
		p.tapeMu.Unlock()
	}

	// Lock order is strictly p.mu -> p.cacheMu (matches Serve) so cache update + fan-out is atomic vs new subscribers.
	p.mu.RLock()
	p.updateCache(event, frame)
	for _, sub := range p.subs {
		select {
		case sub.ch <- frame:
		default:
			// Drop oldest queued frame so slow consumers never block fresh market data.
			select {
			case <-sub.ch:
				p.dropped.Add(1)
			default:
			}
			select {
			case sub.ch <- frame:
			default:
				p.dropped.Add(1)
			}
		}
	}
	p.mu.RUnlock()
	return nil
}

func putNested(m map[string]map[string][]byte, venue, key string, frame []byte) {
	inner, ok := m[venue]
	if !ok {
		inner = make(map[string][]byte, 8)
		m[venue] = inner
	}
	inner[key] = frame
}

func (p *UDSPublisher) updateCache(event any, frame []byte) {
	p.cacheMu.Lock()
	defer p.cacheMu.Unlock()
	p.ensureCacheMapsLocked()

	switch ev := event.(type) {
	case protocol.QfexBboEvent:
		p.qfexBooks[ev.Symbol] = frame
	case *protocol.QfexBboEvent:
		if ev != nil {
			p.qfexBooks[ev.Symbol] = frame
		}
	case protocol.LighterBookEvent:
		p.lighterBooks[ev.Symbol] = frame
	case *protocol.LighterBookEvent:
		if ev != nil {
			p.lighterBooks[ev.Symbol] = frame
		}
	case protocol.BookUpdateEvent:
		putNested(p.venueBooks, ev.Venue, ev.Symbol, frame)
	case *protocol.BookUpdateEvent:
		if ev != nil {
			putNested(p.venueBooks, ev.Venue, ev.Symbol, frame)
		}
	case protocol.MarketStatsEvent:
		putNested(p.venueStats, ev.Venue, ev.Symbol, frame)
	case *protocol.MarketStatsEvent:
		if ev != nil {
			putNested(p.venueStats, ev.Venue, ev.Symbol, frame)
		}
	case protocol.VenueGuardEvent:
		putNested(p.venueGuards, ev.Venue, ev.Symbol, frame)
	case *protocol.VenueGuardEvent:
		if ev != nil {
			putNested(p.venueGuards, ev.Venue, ev.Symbol, frame)
		}
	case protocol.FeedStatusEvent:
		p.updateStatusCacheLocked(ev, frame)
	case *protocol.FeedStatusEvent:
		if ev != nil {
			p.updateStatusCacheLocked(*ev, frame)
		}
	}
}

func (p *UDSPublisher) updateStatusCacheLocked(ev protocol.FeedStatusEvent, frame []byte) {
	if ev.Symbol == "" {
		p.venueStatus[ev.Venue] = frame
		if !ev.Connected {
			delete(p.venueBooks, ev.Venue)
			switch ev.Venue {
			case "qfex_mds":
				clear(p.qfexBooks)
			case "lighter":
				clear(p.lighterBooks)
			}
		}
		return
	}
	if inner, ok := p.venueBooks[ev.Venue]; ok {
		delete(inner, ev.Symbol)
	}
	switch ev.Venue {
	case "qfex_mds":
		delete(p.qfexBooks, ev.Symbol)
	case "lighter":
		delete(p.lighterBooks, ev.Symbol)
	}
}

// SnapshotFrames returns ordered cached frames (venue statuses, guards, stats, then books)
// to bootstrap late-joining or reconnecting subscribers.
func (p *UDSPublisher) SnapshotFrames() [][]byte {
	p.cacheMu.RLock()
	defer p.cacheMu.RUnlock()

	venues := make([]string, 0, len(p.venueStatus))
	for v := range p.venueStatus {
		venues = append(venues, v)
	}
	sort.Strings(venues)

	var out [][]byte
	for _, v := range venues {
		out = append(out, p.venueStatus[v])
	}
	appendNestedSorted := func(m map[string]map[string][]byte) {
		vs := make([]string, 0, len(m))
		for v := range m {
			vs = append(vs, v)
		}
		sort.Strings(vs)
		for _, v := range vs {
			syms := make([]string, 0, len(m[v]))
			for s := range m[v] {
				syms = append(syms, s)
			}
			sort.Strings(syms)
			for _, s := range syms {
				out = append(out, m[v][s])
			}
		}
	}
	appendNestedSorted(p.venueGuards)
	appendNestedSorted(p.venueStats)
	appendNestedSorted(p.venueBooks)

	for _, f := range p.qfexBooks {
		out = append(out, f)
	}
	for _, f := range p.lighterBooks {
		out = append(out, f)
	}
	return out
}

func (p *UDSPublisher) Close() error {
	_ = p.listener.Close()
	p.mu.Lock()
	for _, sub := range p.subs {
		_ = sub.conn.Close()
	}
	clear(p.subs)
	p.mu.Unlock()

	p.tapeMu.Lock()
	p.closeTapeLocked()
	p.tapeMu.Unlock()

	if err := os.Remove(p.socketPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}
