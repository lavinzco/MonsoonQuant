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
	defaultSubscriberBuf     = 2048
	maxAttestedSnapshotItems = 2048
	writeDeadline            = 2 * time.Second
)

var pubInstanceSeq atomic.Uint64

func nextPublisherInstanceID() string {
	id := pubInstanceSeq.Add(1)
	return fmt.Sprintf("go-pub:%d:%d:%d", os.Getpid(), time.Now().UnixNano(), id)
}

// Publisher defines the interface used by market data feeds to publish normalized events.
type Publisher interface {
	Publish(event any) error
	NextSeq() uint64
}

type subscriber struct {
	id        uint64
	conn      net.Conn
	ch        chan []byte
	streamSeq uint64
	dropCount uint64
	closed    bool
}

// UDSPublisher broadcasts NDJSON market data frames to all connected Unix Domain Socket (or local TCP)
// clients. All Publish calls are strictly serialized under p.mu so wire delivery order and global
// sequence numbers are strictly contiguous across concurrent venue goroutines.
//
// In Attested V2 mode (SetAttestedV2(true) or NewAttested*Publisher), every wire frame is wrapped
// in protocol.AttestedV2Envelope with publisher_instance_id, bounded snapshot_begin/snapshot_item/
// snapshot_end watermarks, contiguous per-subscriber stream_seq covering all frames (including
// feed_status and symbol invalidations), explicit non-silent drop attestation + disconnect on slow
// consumers, and a clean stream_end frame on Close().
type UDSPublisher struct {
	instanceID       string
	socketPath       string
	listener         net.Listener
	seq              atomic.Uint64
	subIDGen         atomic.Uint64
	dropped          atomic.Uint64
	published        atomic.Uint64
	lastEmitTsMs     int64
	attestedV2       bool
	disconnectOnDrop bool
	subscriberBuf    int

	mu   sync.Mutex
	subs map[uint64]*subscriber
	wg   sync.WaitGroup

	venueStatus  map[string][]byte
	symbolStatus map[string][]byte
	qfexBooks    map[string][]byte
	lighterBooks map[string][]byte
	arb5Books    map[string][]byte
	arb5Fundings map[string][]byte

	tapeMu   sync.Mutex
	tapeFile *os.File
	tapeGz   *gzip.Writer
	tapeBuf  *bufio.Writer
}

func newPublisher(socketPath string, ln net.Listener, tapePath string, attestedV2 bool) (*UDSPublisher, error) {
	p := &UDSPublisher{
		instanceID:       nextPublisherInstanceID(),
		socketPath:       socketPath,
		listener:         ln,
		attestedV2:       attestedV2,
		disconnectOnDrop: attestedV2,
		subscriberBuf:    defaultSubscriberBuf,
		subs:             make(map[uint64]*subscriber),
		venueStatus:      make(map[string][]byte, 8),
		symbolStatus:     make(map[string][]byte, 64),
		qfexBooks:        make(map[string][]byte, 8),
		lighterBooks:     make(map[string][]byte, 8),
		arb5Books:        make(map[string][]byte, 128),
		arb5Fundings:     make(map[string][]byte, 128),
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
	return newPublisher(socketPath, ln, tapePath, false)
}

// NewAttestedUDSPublisher creates a 0600 UDS publisher emitting Attested V2 envelopes.
func NewAttestedUDSPublisher(socketPath, tapePath string) (*UDSPublisher, error) {
	p, err := NewUDSPublisher(socketPath, tapePath)
	if err != nil {
		return nil, err
	}
	p.SetAttestedV2(true)
	return p, nil
}

// NewTCPPublisher creates a localhost TCP NDJSON publisher (for Windows development / non-UDS harnesses).
func NewTCPPublisher(tcpAddr, tapePath string) (*UDSPublisher, error) {
	ln, err := net.Listen("tcp", tcpAddr)
	if err != nil {
		return nil, fmt.Errorf("listen tcp %s: %w", tcpAddr, err)
	}
	return newPublisher("", ln, tapePath, false)
}

// NewAttestedTCPPublisher creates a localhost TCP publisher emitting Attested V2 envelopes.
func NewAttestedTCPPublisher(tcpAddr, tapePath string) (*UDSPublisher, error) {
	p, err := NewTCPPublisher(tcpAddr, tapePath)
	if err != nil {
		return nil, err
	}
	p.SetAttestedV2(true)
	return p, nil
}

func (p *UDSPublisher) SocketPath() string { return p.socketPath }

func (p *UDSPublisher) Addr() net.Addr {
	if p.listener == nil {
		return nil
	}
	return p.listener.Addr()
}

func (p *UDSPublisher) InstanceID() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.instanceID == "" {
		p.instanceID = nextPublisherInstanceID()
	}
	return p.instanceID
}

// SetAttestedV2 enables or disables Attested V2 wire envelopes and strict non-silent slow-consumer handling.
func (p *UDSPublisher) SetAttestedV2(enabled bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.attestedV2 = enabled
	if enabled {
		p.disconnectOnDrop = true
	}
}

// SetDisconnectOnDrop controls whether slow subscribers are disconnected on queue overflow rather than silently dropping frames.
func (p *UDSPublisher) SetDisconnectOnDrop(enabled bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.disconnectOnDrop = enabled
}

// SetSubscriberBuffer overrides the minimum per-subscriber channel capacity (useful for slow-consumer tests).
func (p *UDSPublisher) SetSubscriberBuffer(size int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if size > 0 {
		p.subscriberBuf = size
	}
}

func (p *UDSPublisher) NextSeq() uint64 { return p.seq.Add(1) }

func (p *UDSPublisher) Stats() (published, dropped uint64, subscribers int) {
	p.mu.Lock()
	n := len(p.subs)
	p.mu.Unlock()
	return p.published.Load(), p.dropped.Load(), n
}

func (p *UDSPublisher) ensureInitLocked() {
	if p.instanceID == "" {
		p.instanceID = nextPublisherInstanceID()
	}
	if p.subscriberBuf <= 0 {
		p.subscriberBuf = defaultSubscriberBuf
	}
	if p.subs == nil {
		p.subs = make(map[uint64]*subscriber)
	}
	if p.venueStatus == nil {
		p.venueStatus = make(map[string][]byte, 8)
	}
	if p.symbolStatus == nil {
		p.symbolStatus = make(map[string][]byte, 64)
	}
	if p.qfexBooks == nil {
		p.qfexBooks = make(map[string][]byte, 8)
	}
	if p.lighterBooks == nil {
		p.lighterBooks = make(map[string][]byte, 8)
	}
	if p.arb5Books == nil {
		p.arb5Books = make(map[string][]byte, 128)
	}
	if p.arb5Fundings == nil {
		p.arb5Fundings = make(map[string][]byte, 128)
	}
}

func (p *UDSPublisher) monotonicEmitTsLocked(minTsMs int64) int64 {
	now := time.Now().UnixMilli()
	if now <= 0 {
		now = 1
	}
	if minTsMs > now {
		now = minTsMs
	}
	if now < p.lastEmitTsMs {
		now = p.lastEmitTsMs
	}
	p.lastEmitTsMs = now
	return now
}

func payloadEventTsMs(raw []byte) int64 {
	var ts struct {
		RecvMs   int64 `json:"recv_ms"`
		WsRecvMs int64 `json:"ws_recv_ms"`
	}
	if json.Unmarshal(raw, &ts) == nil {
		if ts.RecvMs > ts.WsRecvMs {
			return ts.RecvMs
		}
		return ts.WsRecvMs
	}
	return 0
}

func (p *UDSPublisher) nextGlobalSeqLocked(provided uint64) uint64 {
	if provided > 0 {
		for {
			cur := p.seq.Load()
			if provided <= cur {
				return p.seq.Add(1)
			}
			if p.seq.CompareAndSwap(cur, provided) {
				return provided
			}
		}
	}
	return p.seq.Add(1)
}

func (p *UDSPublisher) stampSequenceLocked(event any) (any, uint64) {
	switch ev := event.(type) {
	case protocol.Arb5BookEvent:
		ev.Seq = p.nextGlobalSeqLocked(ev.Seq)
		return ev, ev.Seq
	case *protocol.Arb5BookEvent:
		if ev != nil {
			cp := *ev
			cp.Seq = p.nextGlobalSeqLocked(cp.Seq)
			return cp, cp.Seq
		}
	case protocol.Arb5FundingEvent:
		ev.Seq = p.nextGlobalSeqLocked(ev.Seq)
		return ev, ev.Seq
	case *protocol.Arb5FundingEvent:
		if ev != nil {
			cp := *ev
			cp.Seq = p.nextGlobalSeqLocked(cp.Seq)
			return cp, cp.Seq
		}
	case protocol.QfexBboEvent:
		ev.Seq = p.nextGlobalSeqLocked(ev.Seq)
		return ev, ev.Seq
	case *protocol.QfexBboEvent:
		if ev != nil {
			cp := *ev
			cp.Seq = p.nextGlobalSeqLocked(cp.Seq)
			return cp, cp.Seq
		}
	case protocol.LighterBookEvent:
		ev.Seq = p.nextGlobalSeqLocked(ev.Seq)
		return ev, ev.Seq
	case *protocol.LighterBookEvent:
		if ev != nil {
			cp := *ev
			cp.Seq = p.nextGlobalSeqLocked(cp.Seq)
			return cp, cp.Seq
		}
	case protocol.FeedStatusEvent:
		ev.Seq = p.nextGlobalSeqLocked(ev.Seq)
		return ev, ev.Seq
	case *protocol.FeedStatusEvent:
		if ev != nil {
			cp := *ev
			cp.Seq = p.nextGlobalSeqLocked(cp.Seq)
			return cp, cp.Seq
		}
	}
	return event, p.seq.Load()
}

func (p *UDSPublisher) marshalEnvelopeLocked(sub *subscriber, phase string, payload []byte, watermark *uint64) ([]byte, error) {
	sub.streamSeq++
	var minTs int64
	if len(payload) > 0 {
		minTs = payloadEventTsMs(payload)
	}
	env := protocol.AttestedV2Envelope{
		ProtocolVersion:      protocol.AttestedProtocolVersion,
		PublisherInstanceID:  p.instanceID,
		StreamSeq:            sub.streamSeq,
		Phase:                phase,
		PublisherDropCount:   sub.dropCount,
		EmitTsMs:             p.monotonicEmitTsLocked(minTs),
		SnapshotWatermarkSeq: watermark,
	}
	if len(payload) > 0 {
		trimmed := payload
		if trimmed[len(trimmed)-1] == '\n' {
			trimmed = trimmed[:len(trimmed)-1]
		}
		env.Payload = json.RawMessage(trimmed)
	}
	raw, err := json.Marshal(env)
	if err != nil {
		return nil, err
	}
	return append(raw, '\n'), nil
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

		// Atomically capture deterministic snapshot + watermark AND register subscriber under p.mu
		// so no Publish() can be missed, reordered, or silently skipped on >2048 cached items.
		p.mu.Lock()
		p.ensureInitLocked()
		snap := p.snapshotFramesLocked()
		watermark := p.seq.Load()

		bufCap := p.subscriberBuf
		needed := len(snap) + 4
		if p.attestedV2 {
			needed += 4 // snapshot_begin + snapshot_end + heartbeat/stream_end headroom
		}
		if needed > bufCap {
			bufCap = needed
		}

		sub := &subscriber{
			id:   p.subIDGen.Add(1),
			conn: conn,
			ch:   make(chan []byte, bufCap),
		}

		if p.attestedV2 {
			if len(snap) > maxAttestedSnapshotItems {
				// Fail closed on snapshot overflow (>2048 bounded snapshot contract): never silently skip!
				p.dropped.Add(uint64(len(snap) - maxAttestedSnapshotItems))
				sub.dropCount += uint64(len(snap) - maxAttestedSnapshotItems)
				if hb, err := p.marshalEnvelopeLocked(sub, protocol.PhaseHeartbeat, nil, nil); err == nil {
					sub.ch <- hb
				}
				sub.closed = true
				close(sub.ch)
				p.wg.Add(1)
				p.mu.Unlock()
				slog.Warn("attested v2 snapshot exceeded bound; disconnecting subscriber with drop attestation", "sub_id", sub.id, "snapshot_items", len(snap))
				go p.writeLoop(ctx, sub)
				continue
			}
			// SnapshotBegin carries no watermark; SnapshotEnd carries last preceding stream_seq (== end.StreamSeq - 1).
			if beginFrame, err := p.marshalEnvelopeLocked(sub, protocol.PhaseSnapshotBegin, nil, nil); err == nil {
				sub.ch <- beginFrame
			}
			for _, frame := range snap {
				if itemFrame, err := p.marshalEnvelopeLocked(sub, protocol.PhaseSnapshotItem, frame, nil); err == nil {
					sub.ch <- itemFrame
				}
			}
			wm := sub.streamSeq
			if endFrame, err := p.marshalEnvelopeLocked(sub, protocol.PhaseSnapshotEnd, nil, &wm); err == nil {
				sub.ch <- endFrame
			}
		} else {
			for _, frame := range snap {
				sub.ch <- frame
			}
		}

		p.subs[sub.id] = sub
		p.wg.Add(1)
		p.mu.Unlock()
		slog.Info("marketdata subscriber connected", "sub_id", sub.id, "attested_v2", p.attestedV2, "snapshot_items", len(snap), "watermark_seq", watermark)
		go p.writeLoop(ctx, sub)
	}
}

func (p *UDSPublisher) writeLoop(ctx context.Context, sub *subscriber) {
	defer func() {
		p.mu.Lock()
		if cur, ok := p.subs[sub.id]; ok && cur == sub {
			delete(p.subs, sub.id)
		}
		sub.closed = true
		p.mu.Unlock()
		_ = sub.conn.Close()
		p.wg.Done()
		slog.Info("marketdata subscriber disconnected", "sub_id", sub.id)
	}()

	for {
		select {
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
		case <-ctx.Done():
			// Drain any already-enqueued terminal frames (e.g. stream_end) without blocking.
			for {
				select {
				case frame, ok := <-sub.ch:
					if !ok {
						return
					}
					_ = sub.conn.SetWriteDeadline(time.Now().Add(writeDeadline))
					if _, err := sub.conn.Write(frame); err != nil {
						return
					}
				default:
					return
				}
			}
		}
	}
}

// PublishHeartbeat emits an attested v2 heartbeat frame to all subscribers (no-op in legacy v1 mode).
func (p *UDSPublisher) PublishHeartbeat() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.ensureInitLocked()
	if !p.attestedV2 {
		return nil
	}
	for id, sub := range p.subs {
		frame, err := p.marshalEnvelopeLocked(sub, protocol.PhaseHeartbeat, nil, nil)
		if err != nil {
			continue
		}
		p.enqueueLocked(id, sub, frame)
	}
	return nil
}

// Publish strictly serializes sequence assignment, cache update, tape write, and subscriber fan-out
// under p.mu so concurrent feed goroutines can never deliver out-of-order sequence numbers.
func (p *UDSPublisher) Publish(event any) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.ensureInitLocked()

	stamped, _ := p.stampSequenceLocked(event)
	raw, err := json.Marshal(stamped)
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

	p.updateCacheLocked(stamped, frame)

	for id, sub := range p.subs {
		outFrame := frame
		if p.attestedV2 {
			envFrame, err := p.marshalEnvelopeLocked(sub, protocol.PhaseDelta, raw, nil)
			if err != nil {
				continue
			}
			outFrame = envFrame
		}
		p.enqueueLocked(id, sub, outFrame)
	}
	return nil
}

func (p *UDSPublisher) enqueueLocked(id uint64, sub *subscriber, frame []byte) {
	if sub.closed {
		return
	}
	select {
	case sub.ch <- frame:
		return
	default:
	}

	// Queue full: account for drop explicitly.
	p.dropped.Add(1)
	sub.dropCount++

	if p.attestedV2 || p.disconnectOnDrop {
		// NEVER silently drop frames while pretending the stream is lossless:
		// emit a final loss-attested heartbeat if room can be made, then disconnect the slow consumer.
		if p.attestedV2 {
			select {
			case <-sub.ch:
			default:
			}
			if hb, err := p.marshalEnvelopeLocked(sub, protocol.PhaseHeartbeat, nil, nil); err == nil {
				select {
				case sub.ch <- hb:
				default:
				}
			}
		}
		sub.closed = true
		delete(p.subs, id)
		close(sub.ch)
		return
	}

	// Legacy v1 compatibility path: drop oldest queued frame and enqueue latest.
	select {
	case <-sub.ch:
	default:
	}
	select {
	case sub.ch <- frame:
	default:
		p.dropped.Add(1)
		sub.dropCount++
	}
}

func (p *UDSPublisher) updateCacheLocked(event any, frame []byte) {
	switch ev := event.(type) {
	case protocol.QfexBboEvent:
		p.qfexBooks[ev.Symbol] = frame
		delete(p.symbolStatus, "qfex_mds|"+ev.Symbol)
	case *protocol.QfexBboEvent:
		if ev != nil {
			p.qfexBooks[ev.Symbol] = frame
			delete(p.symbolStatus, "qfex_mds|"+ev.Symbol)
		}
	case protocol.LighterBookEvent:
		p.lighterBooks[ev.Symbol] = frame
		delete(p.symbolStatus, "lighter|"+ev.Symbol)
	case *protocol.LighterBookEvent:
		if ev != nil {
			p.lighterBooks[ev.Symbol] = frame
			delete(p.symbolStatus, "lighter|"+ev.Symbol)
		}
	case protocol.Arb5BookEvent:
		key := ev.Venue + "|" + ev.Symbol
		p.arb5Books[key] = frame
		delete(p.symbolStatus, key)
	case *protocol.Arb5BookEvent:
		if ev != nil {
			key := ev.Venue + "|" + ev.Symbol
			p.arb5Books[key] = frame
			delete(p.symbolStatus, key)
		}
	case protocol.Arb5FundingEvent:
		p.arb5Fundings[ev.Venue+"|"+ev.Symbol] = frame
	case *protocol.Arb5FundingEvent:
		if ev != nil {
			p.arb5Fundings[ev.Venue+"|"+ev.Symbol] = frame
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
			for k := range p.symbolStatus {
				if strings.HasPrefix(k, prefix) {
					delete(p.symbolStatus, k)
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
	key := ev.Venue + "|" + ev.Symbol
	delete(p.arb5Books, key)
	p.symbolStatus[key] = frame
}

func appendSortedMapFrames(out [][]byte, m map[string][]byte) [][]byte {
	if len(m) == 0 {
		return out
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		out = append(out, m[k])
	}
	return out
}

func (p *UDSPublisher) snapshotFramesLocked() [][]byte {
	out := make([][]byte, 0, len(p.venueStatus)+len(p.symbolStatus)+len(p.qfexBooks)+len(p.lighterBooks)+len(p.arb5Books)+len(p.arb5Fundings))
	seen := make(map[string]struct{}, len(p.venueStatus))
	for _, venue := range []string{"qfex_mds", "lighter", "bulk", "arcus", "entropy_hl", "risex", "ondo"} {
		if f, ok := p.venueStatus[venue]; ok {
			out = append(out, f)
			seen[venue] = struct{}{}
		}
	}
	extraVenues := make([]string, 0, len(p.venueStatus))
	for venue := range p.venueStatus {
		if _, ok := seen[venue]; !ok {
			extraVenues = append(extraVenues, venue)
		}
	}
	sort.Strings(extraVenues)
	for _, venue := range extraVenues {
		out = append(out, p.venueStatus[venue])
	}
	out = appendSortedMapFrames(out, p.symbolStatus)
	out = appendSortedMapFrames(out, p.qfexBooks)
	out = appendSortedMapFrames(out, p.lighterBooks)
	out = appendSortedMapFrames(out, p.arb5Books)
	out = appendSortedMapFrames(out, p.arb5Fundings)
	return out
}

// SnapshotFrames returns deterministically ordered cached frames (venue statuses, symbol
// invalidations, then books and fundings) to bootstrap late-joining or reconnecting subscribers.
func (p *UDSPublisher) SnapshotFrames() [][]byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.ensureInitLocked()
	return p.snapshotFramesLocked()
}

// Close gracefully terminates the publisher. In Attested V2 mode, emits stream_end and drains
// queued frames before closing subscriber connections so clean captures complete with StreamEnd.
func (p *UDSPublisher) Close() error {
	if p.listener != nil {
		_ = p.listener.Close()
	}

	p.mu.Lock()
	for id, sub := range p.subs {
		if !sub.closed {
			if p.attestedV2 {
				if endFrame, err := p.marshalEnvelopeLocked(sub, protocol.PhaseStreamEnd, nil, nil); err == nil {
					select {
					case sub.ch <- endFrame:
					default:
						select {
						case <-sub.ch:
							p.dropped.Add(1)
							sub.dropCount++
						default:
						}
						select {
						case sub.ch <- endFrame:
						default:
						}
					}
				}
			}
			sub.closed = true
			close(sub.ch)
		}
		delete(p.subs, id)
	}
	p.mu.Unlock()

	p.wg.Wait()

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
