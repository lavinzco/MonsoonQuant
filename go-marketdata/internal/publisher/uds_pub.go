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
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lavinzco/fhft/go-marketdata/internal/protocol"
)

const (
	defaultSubscriberBuf = 2048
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
	qfexBooks    map[string][]byte
	lighterBooks map[string][]byte
	arb5Books    map[string][]byte
	arb5Fundings map[string][]byte

	tapeMu   sync.Mutex
	tapeFile *os.File
	tapeGz   *gzip.Writer
	tapeBuf  *bufio.Writer
}

func NewUDSPublisher(socketPath, tapePath string) (*UDSPublisher, error) {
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
		socketPath:   socketPath,
		listener:     ln,
		subs:         make(map[uint64]*subscriber),
		venueStatus:  make(map[string][]byte, 8),
		qfexBooks:    make(map[string][]byte, 8),
		lighterBooks: make(map[string][]byte, 8),
		arb5Books:    make(map[string][]byte, 128),
		arb5Fundings: make(map[string][]byte, 128),
	}

	if strings.TrimSpace(tapePath) != "" {
		if err := os.MkdirAll(filepath.Dir(tapePath), 0o755); err != nil {
			_ = ln.Close()
			return nil, fmt.Errorf("mkdir tape dir: %w", err)
		}
		f, err := os.OpenFile(tapePath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			_ = ln.Close()
			return nil, fmt.Errorf("open tape %s: %w", tapePath, err)
		}
		p.tapeFile = f
		if strings.HasSuffix(strings.ToLower(tapePath), ".gz") {
			p.tapeGz = gzip.NewWriter(f)
			p.tapeBuf = bufio.NewWriterSize(p.tapeGz, 64*1024)
		} else {
			p.tapeBuf = bufio.NewWriterSize(f, 64*1024)
		}
	}

	return p, nil
}

// NewTCPPublisher creates a localhost TCP NDJSON publisher (for Windows development / non-UDS harnesses).
func NewTCPPublisher(tcpAddr, tapePath string) (*UDSPublisher, error) {
	ln, err := net.Listen("tcp", tcpAddr)
	if err != nil {
		return nil, fmt.Errorf("listen tcp %s: %w", tcpAddr, err)
	}
	p := &UDSPublisher{
		socketPath:   "",
		listener:     ln,
		subs:         make(map[uint64]*subscriber),
		venueStatus:  make(map[string][]byte, 8),
		qfexBooks:    make(map[string][]byte, 8),
		lighterBooks: make(map[string][]byte, 8),
		arb5Books:    make(map[string][]byte, 128),
		arb5Fundings: make(map[string][]byte, 128),
	}
	if strings.TrimSpace(tapePath) != "" {
		if err := os.MkdirAll(filepath.Dir(tapePath), 0o755); err != nil {
			_ = ln.Close()
			return nil, fmt.Errorf("mkdir tape dir: %w", err)
		}
		f, err := os.OpenFile(tapePath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			_ = ln.Close()
			return nil, fmt.Errorf("open tape %s: %w", tapePath, err)
		}
		p.tapeFile = f
		if strings.HasSuffix(strings.ToLower(tapePath), ".gz") {
			p.tapeGz = gzip.NewWriter(f)
			p.tapeBuf = bufio.NewWriterSize(p.tapeGz, 64*1024)
		} else {
			p.tapeBuf = bufio.NewWriterSize(f, 64*1024)
		}
	}
	return p, nil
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
	if p.tapeBuf != nil {
		p.tapeMu.Lock()
		_, _ = p.tapeBuf.Write(frame)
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

func (p *UDSPublisher) updateCache(event any, frame []byte) {
	p.cacheMu.Lock()
	defer p.cacheMu.Unlock()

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
	case protocol.Arb5BookEvent:
		p.arb5Books[ev.Venue+"|"+ev.Symbol] = frame
	case *protocol.Arb5BookEvent:
		if ev != nil {
			p.arb5Books[ev.Venue+"|"+ev.Symbol] = frame
		}
	case protocol.Arb5FundingEvent:
		p.arb5Fundings[ev.Venue+"|"+ev.Symbol] = frame
	case *protocol.Arb5FundingEvent:
		if ev != nil {
			p.arb5Fundings[ev.Venue+"|"+ev.Symbol] = frame
		}
	case protocol.FeedStatusEvent:
		p.updateStatusCache(ev, frame)
	case *protocol.FeedStatusEvent:
		if ev != nil {
			p.updateStatusCache(*ev, frame)
		}
	}
}

func (p *UDSPublisher) updateStatusCache(ev protocol.FeedStatusEvent, frame []byte) {
	if ev.Symbol == "" {
		p.venueStatus[ev.Venue] = frame
		if !ev.Connected {
			switch ev.Venue {
			case "qfex_mds":
				clear(p.qfexBooks)
			case "lighter":
				clear(p.lighterBooks)
			}
			prefix := ev.Venue + "|"
			for k := range p.arb5Books {
				if strings.HasPrefix(k, prefix) {
					delete(p.arb5Books, k)
				}
			}
			for k := range p.arb5Fundings {
				if strings.HasPrefix(k, prefix) {
					delete(p.arb5Fundings, k)
				}
			}
		}
		return
	}
	switch ev.Venue {
	case "qfex_mds":
		delete(p.qfexBooks, ev.Symbol)
	case "lighter":
		delete(p.lighterBooks, ev.Symbol)
	}
	delete(p.arb5Books, ev.Venue+"|"+ev.Symbol)
}

// SnapshotFrames returns the ordered cached frames (venue statuses followed by valid BBOs)
// to bootstrap late-joining or reconnecting subscribers.
func (p *UDSPublisher) SnapshotFrames() [][]byte {
	p.cacheMu.RLock()
	defer p.cacheMu.RUnlock()

	out := make([][]byte, 0, len(p.venueStatus)+len(p.qfexBooks)+len(p.lighterBooks)+len(p.arb5Books)+len(p.arb5Fundings))
	seen := make(map[string]struct{}, len(p.venueStatus))
	for _, venue := range []string{"qfex_mds", "lighter", "bulk", "arcus", "entropy_hl", "risex"} {
		if f, ok := p.venueStatus[venue]; ok {
			out = append(out, f)
			seen[venue] = struct{}{}
		}
	}
	for venue, f := range p.venueStatus {
		if _, ok := seen[venue]; !ok {
			out = append(out, f)
		}
	}
	for _, f := range p.qfexBooks {
		out = append(out, f)
	}
	for _, f := range p.lighterBooks {
		out = append(out, f)
	}
	for _, f := range p.arb5Books {
		out = append(out, f)
	}
	for _, f := range p.arb5Fundings {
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
	if p.tapeBuf != nil {
		_ = p.tapeBuf.Flush()
	}
	if p.tapeGz != nil {
		_ = p.tapeGz.Close()
	}
	if p.tapeFile != nil {
		_ = p.tapeFile.Close()
	}
	p.tapeMu.Unlock()

	if p.socketPath != "" {
		if err := os.Remove(p.socketPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}
