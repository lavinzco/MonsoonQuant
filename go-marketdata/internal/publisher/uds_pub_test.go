package publisher

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/lavinzco/fhft/go-marketdata/internal/protocol"
)

func TestUDSPublisherMultiSubscriber(t *testing.T) {
	if runtime.GOOS == "windows" {
		// Also verify TCP multi-subscriber on Windows; Unix UDS is verified on Linux/WSL.
		pub, err := NewTCPPublisher("127.0.0.1:0", filepath.Join(t.TempDir(), "tape.jsonl"))
		if err != nil {
			t.Fatalf("NewTCPPublisher: %v", err)
		}
		defer pub.Close()
		runMultiSubscriberCheck(t, pub, func() (net.Conn, error) {
			return net.Dial("tcp", pub.Addr().String())
		})
		return
	}

	dir := t.TempDir()
	sock := filepath.Join(dir, fmt.Sprintf("md_%d.sock", time.Now().UnixNano()))
	tape := filepath.Join(dir, "tape.jsonl")

	pub, err := NewUDSPublisher(sock, tape)
	if err != nil {
		t.Fatalf("NewUDSPublisher: %v", err)
	}
	defer pub.Close()
	runMultiSubscriberCheck(t, pub, func() (net.Conn, error) {
		return net.Dial("unix", sock)
	})
}

func runMultiSubscriberCheck(t *testing.T, pub *UDSPublisher, dial func() (net.Conn, error)) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go pub.Serve(ctx)

	c1, err := dial()
	if err != nil {
		t.Fatalf("dial c1: %v", err)
	}
	defer c1.Close()
	c2, err := dial()
	if err != nil {
		t.Fatalf("dial c2: %v", err)
	}
	defer c2.Close()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		_, _, n := pub.Stats()
		if n == 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	ev := protocol.QfexBboEvent{
		Type:       "qfex_bbo",
		Symbol:     "NBIS-USD",
		BestBid:    "31.25",
		BestBidQty: "10",
		BestAsk:    "31.27",
		BestAskQty: "12",
		Mid:        "31.26",
		SpreadBps:  "6.3980",
		RecvMs:     1797050000100,
	}
	if err := pub.Publish(ev); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	for idx, conn := range []net.Conn{c1, c2} {
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		line, err := bufio.NewReader(conn).ReadBytes('\n')
		if err != nil {
			t.Fatalf("subscriber %d read: %v", idx, err)
		}
		var got protocol.QfexBboEvent
		if err := json.Unmarshal(line, &got); err != nil {
			t.Fatalf("subscriber %d unmarshal: %v", idx, err)
		}
		if got.Symbol != "NBIS-USD" || got.BestBid != "31.25" || got.Seq != 1 {
			t.Fatalf("subscriber %d unexpected event: %+v", idx, got)
		}
	}
}

func TestUDSPublisherSnapshotCacheAndInvalidation(t *testing.T) {
	p := &UDSPublisher{
		subs:         make(map[uint64]*subscriber),
		venueStatus:  make(map[string][]byte),
		qfexBooks:    make(map[string][]byte),
		lighterBooks: make(map[string][]byte),
	}

	_ = p.Publish(protocol.FeedStatusEvent{
		Type: "feed_status", Venue: "qfex_mds", Connected: true, WsRecvMs: 1000, Reason: "connected",
	})
	_ = p.Publish(protocol.FeedStatusEvent{
		Type: "feed_status", Venue: "lighter", Connected: true, WsRecvMs: 1000, Reason: "connected",
	})
	_ = p.Publish(&protocol.QfexBboEvent{
		Type: "qfex_bbo", Symbol: "NBIS-USD", BestBid: "35.0", BestAsk: "35.1", RecvMs: 1001,
	})
	_ = p.Publish(&protocol.LighterBookEvent{
		Type: "lighter_book", Symbol: "NBIS-USD", MarketID: 189, BestBid: "35.01", BestAsk: "35.09", RecvMs: 1001, WsRecvMs: 1001,
	})
	_ = p.Publish(&protocol.LighterBookEvent{
		Type: "lighter_book", Symbol: "AMD-USD", MarketID: 138, BestBid: "125.0", BestAsk: "125.1", RecvMs: 1001, WsRecvMs: 1001,
	})

	frames := p.SnapshotFrames()
	if len(frames) != 5 {
		t.Fatalf("expected 5 cached frames (2 statuses + 1 qfex + 2 lighter), got %d", len(frames))
	}

	// Per-symbol invalidation removes that symbol's cached book AND preserves its symbol invalidation status!
	_ = p.Publish(protocol.FeedStatusEvent{
		Type: "feed_status", Venue: "qfex_mds", Connected: true, WsRecvMs: 1005, Symbol: "NBIS-USD", Reason: "book_invalid",
	})
	frames = p.SnapshotFrames()
	if len(frames) != 5 {
		t.Fatalf("expected 5 cached frames (2 venue statuses + 1 symbol invalidation + 2 lighter books), got %d", len(frames))
	}
	foundSymInvalid := false
	for _, f := range frames {
		var meta struct {
			Type   string `json:"type"`
			Venue  string `json:"venue"`
			Symbol string `json:"symbol"`
			Reason string `json:"reason"`
			Seq    uint64 `json:"seq"`
		}
		if err := json.Unmarshal(f, &meta); err != nil {
			t.Fatalf("unmarshal snapshot frame: %v", err)
		}
		if meta.Type == "qfex_bbo" && meta.Symbol == "NBIS-USD" {
			t.Fatalf("invalidated qfex_bbo should have been removed from snapshot cache")
		}
		if meta.Type == "feed_status" && meta.Venue == "qfex_mds" && meta.Symbol == "NBIS-USD" && meta.Reason == "book_invalid" {
			if meta.Seq == 0 {
				t.Fatalf("symbol invalidation status frame must carry monotonic seq")
			}
			foundSymInvalid = true
		}
	}
	if !foundSymInvalid {
		t.Fatalf("expected symbol invalidation status frame to be cached in snapshot")
	}

	// Venue disconnect clears all cached books and symbol statuses for that venue.
	_ = p.Publish(protocol.FeedStatusEvent{
		Type: "feed_status", Venue: "lighter", Connected: false, WsRecvMs: 1010, Reason: "eof",
	})
	frames = p.SnapshotFrames()
	if len(frames) != 3 {
		t.Fatalf("expected 3 cached frames (2 venue statuses + 1 qfex symbol invalidation) after lighter disconnect, got %d", len(frames))
	}
}

func TestAttestedV2ConcurrentPublishStrictMonotonicAllFrames(t *testing.T) {
	pub, err := NewAttestedTCPPublisher("127.0.0.1:0", "")
	if err != nil {
		t.Fatalf("NewAttestedTCPPublisher: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go pub.Serve(ctx)

	conn, err := net.Dial("tcp", pub.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, _, n := pub.Stats(); n == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	const workers = 8
	const perWorker = 25
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(id int) {
			defer wg.Done()
			sym := fmt.Sprintf("SYM%d", id)
			for i := 0; i < perWorker; i++ {
				switch i % 3 {
				case 0:
					_ = pub.Publish(protocol.Arb5BookEvent{
						Type:      protocol.TypeArb5Book,
						Venue:     protocol.VenueBulk,
						Symbol:    sym,
						RawSymbol: sym,
						Bids:      [][2]float64{{100.0, 5.0}},
						Asks:      [][2]float64{{100.5, 5.0}},
						Mid:       100.25,
						SpreadBps: 49.87,
						RecvMs:    1700000000000 + int64(i),
					})
				case 1:
					_ = pub.Publish(protocol.Arb5FundingEvent{
						Type:             protocol.TypeArb5Funding,
						Venue:            protocol.VenueBulk,
						Symbol:           sym,
						RawSymbol:        sym,
						Category:         protocol.CategoryCrypto,
						Rate1hDec:        0.0001,
						MarkPx:           100.25,
						IndexPx:          100.25,
						FundingIntervalH: 1,
						RecvMs:           1700000000000 + int64(i),
					})
				default:
					_ = pub.Publish(protocol.FeedStatusEvent{
						Type:      protocol.TypeFeedStatus,
						Venue:     protocol.VenueBulk,
						Connected: true,
						Symbol:    sym,
						Reason:    "book_invalid_or_crossed",
						WsRecvMs:  uint64(1700000000000 + i),
					})
				}
			}
		}(w)
	}
	wg.Wait()
	if err := pub.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	scanner := bufio.NewScanner(conn)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)

	var lastStreamSeq uint64
	var lastPayloadSeq uint64
	var deltas int
	var sawBegin, sawEnd, sawStreamEnd bool
	expectedInst := pub.InstanceID()

	for scanner.Scan() {
		var env protocol.AttestedV2Envelope
		if err := json.Unmarshal(scanner.Bytes(), &env); err != nil {
			t.Fatalf("unmarshal envelope: %v", err)
		}
		if env.ProtocolVersion != protocol.AttestedProtocolVersion {
			t.Fatalf("unexpected protocol_version=%d", env.ProtocolVersion)
		}
		if env.PublisherInstanceID != expectedInst {
			t.Fatalf("unexpected publisher_instance_id=%s", env.PublisherInstanceID)
		}
		if env.PublisherDropCount != 0 {
			t.Fatalf("unexpected publisher_drop_count=%d", env.PublisherDropCount)
		}
		if env.StreamSeq != lastStreamSeq+1 {
			t.Fatalf("stream_seq non-contiguous: got=%d want=%d phase=%s", env.StreamSeq, lastStreamSeq+1, env.Phase)
		}
		lastStreamSeq = env.StreamSeq

		switch env.Phase {
		case protocol.PhaseSnapshotBegin:
			sawBegin = true
		case protocol.PhaseSnapshotEnd:
			sawEnd = true
		case protocol.PhaseStreamEnd:
			sawStreamEnd = true
		case protocol.PhaseDelta:
			deltas++
			var meta struct {
				Seq uint64 `json:"seq"`
			}
			if err := json.Unmarshal(env.Payload, &meta); err != nil {
				t.Fatalf("unmarshal payload: %v", err)
			}
			if meta.Seq != lastPayloadSeq+1 {
				t.Fatalf("payload seq out of order under concurrency: got=%d want=%d", meta.Seq, lastPayloadSeq+1)
			}
			lastPayloadSeq = meta.Seq
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scanner err: %v", err)
	}
	if !sawBegin || !sawEnd || !sawStreamEnd {
		t.Fatalf("missing boundaries: begin=%v end=%v stream_end=%v", sawBegin, sawEnd, sawStreamEnd)
	}
	if deltas != workers*perWorker {
		t.Fatalf("expected %d deltas, got %d", workers*perWorker, deltas)
	}
}

func TestAttestedV2BoundedSnapshotOver2048AndRestartInstanceID(t *testing.T) {
	// Part A: Full 2048-item bounded snapshot delivers 100% losslessly with exact SnapshotEnd watermark = 2049.
	pub1, err := NewAttestedTCPPublisher("127.0.0.1:0", "")
	if err != nil {
		t.Fatalf("NewAttestedTCPPublisher: %v", err)
	}

	const totalCached = maxAttestedSnapshotItems
	for i := 0; i < totalCached; i++ {
		_ = pub1.Publish(protocol.Arb5BookEvent{
			Type:      protocol.TypeArb5Book,
			Venue:     protocol.VenueBulk,
			Symbol:    fmt.Sprintf("S%04d", i),
			RawSymbol: fmt.Sprintf("S%04d", i),
			Bids:      [][2]float64{{10.0, 1.0}},
			Asks:      [][2]float64{{11.0, 1.0}},
			Mid:       10.5,
			SpreadBps: 952.38,
			RecvMs:    1700000000000 + int64(i),
		})
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go pub1.Serve(ctx)

	conn, err := net.Dial("tcp", pub1.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, _, n := pub1.Stats(); n == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	type readRes struct {
		snapItems    int
		deltas       int
		endWatermark uint64
		err          error
	}
	resCh := make(chan readRes, 1)
	go func() {
		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		r := bufio.NewReaderSize(conn, 256*1024)
		var out readRes
		var lastSeq uint64
		for {
			line, err := r.ReadBytes('\n')
			if err != nil {
				if err == io.EOF {
					break
				}
				out.err = fmt.Errorf("read: %w", err)
				resCh <- out
				return
			}
			var env protocol.AttestedV2Envelope
			if err := json.Unmarshal(line, &env); err != nil {
				out.err = fmt.Errorf("unmarshal: %w", err)
				resCh <- out
				return
			}
			if env.StreamSeq != lastSeq+1 {
				out.err = fmt.Errorf("non-contiguous stream_seq=%d want=%d", env.StreamSeq, lastSeq+1)
				resCh <- out
				return
			}
			lastSeq = env.StreamSeq
			switch env.Phase {
			case protocol.PhaseSnapshotBegin:
				if env.SnapshotWatermarkSeq != nil {
					out.err = fmt.Errorf("snapshot_begin must not set watermark")
					resCh <- out
					return
				}
			case protocol.PhaseSnapshotItem:
				out.snapItems++
			case protocol.PhaseSnapshotEnd:
				if env.SnapshotWatermarkSeq == nil {
					out.err = fmt.Errorf("snapshot_end missing watermark")
					resCh <- out
					return
				}
				out.endWatermark = *env.SnapshotWatermarkSeq
			case protocol.PhaseDelta:
				out.deltas++
			}
		}
		resCh <- out
	}()

	_ = pub1.Publish(protocol.Arb5BookEvent{
		Type:      protocol.TypeArb5Book,
		Venue:     protocol.VenueBulk,
		Symbol:    "LIVE",
		RawSymbol: "LIVE",
		Bids:      [][2]float64{{10.0, 1.0}},
		Asks:      [][2]float64{{11.0, 1.0}},
		Mid:       10.5,
		SpreadBps: 952.38,
		RecvMs:    1700000099999,
	})
	_ = pub1.Close()

	res := <-resCh
	if res.err != nil {
		t.Fatal(res.err)
	}
	if res.snapItems != totalCached {
		t.Fatalf("expected all %d snapshot items, got %d", totalCached, res.snapItems)
	}
	// StreamSeq 1 = SnapshotBegin, 2..2049 = 2048 SnapshotItems -> SnapshotEnd watermark = 2049!
	if res.endWatermark != totalCached+1 {
		t.Fatalf("expected snapshot watermark %d, got %d", totalCached+1, res.endWatermark)
	}
	if res.deltas != 1 {
		t.Fatalf("expected 1 live delta after snapshot, got %d", res.deltas)
	}

	// Part B: Cache exceeding 2048 items MUST NOT silently skip; emits drop attestation + disconnects.
	pubOverflow, err := NewAttestedTCPPublisher("127.0.0.1:0", "")
	if err != nil {
		t.Fatalf("pubOverflow: %v", err)
	}
	defer pubOverflow.Close()
	for i := 0; i < maxAttestedSnapshotItems+5; i++ {
		_ = pubOverflow.Publish(protocol.Arb5BookEvent{
			Type:      protocol.TypeArb5Book,
			Venue:     protocol.VenueBulk,
			Symbol:    fmt.Sprintf("O%04d", i),
			RawSymbol: fmt.Sprintf("O%04d", i),
			Bids:      [][2]float64{{10.0, 1.0}},
			Asks:      [][2]float64{{11.0, 1.0}},
			Mid:       10.5,
			SpreadBps: 952.38,
			RecvMs:    1700000000000 + int64(i),
		})
	}
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	go pubOverflow.Serve(ctx2)
	conn2, err := net.Dial("tcp", pubOverflow.Addr().String())
	if err != nil {
		t.Fatalf("dial overflow: %v", err)
	}
	defer conn2.Close()
	_ = conn2.SetReadDeadline(time.Now().Add(3 * time.Second))
	sc2 := bufio.NewScanner(conn2)
	sawOverflowDrop := false
	for sc2.Scan() {
		var env protocol.AttestedV2Envelope
		if json.Unmarshal(sc2.Bytes(), &env) == nil && env.PublisherDropCount >= 5 {
			sawOverflowDrop = true
		}
	}
	if !sawOverflowDrop {
		t.Fatalf("expected explicit drop attestation on >2048 snapshot overflow")
	}

	// Part C: Restarting a publisher MUST generate a distinct publisher_instance_id.
	if pubOverflow.InstanceID() == pub1.InstanceID() {
		t.Fatalf("restarted publisher reused instance_id=%s", pubOverflow.InstanceID())
	}
}

type pipeListener struct {
	ch     chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func newPipeListener() *pipeListener {
	return &pipeListener{ch: make(chan net.Conn, 8), closed: make(chan struct{})}
}

func (l *pipeListener) Dial() net.Conn {
	c, s := net.Pipe()
	l.ch <- s
	return c
}

func (l *pipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.ch:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *pipeListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

type pipeAddr struct{}

func (pipeAddr) Network() string { return "pipe" }
func (pipeAddr) String() string  { return "pipe" }
func (l *pipeListener) Addr() net.Addr { return pipeAddr{} }

func TestAttestedV2SlowConsumerExplicitDropAndDisconnect(t *testing.T) {
	ln := newPipeListener()
	pub, err := newPublisher("", ln, "", true)
	if err != nil {
		t.Fatalf("newPublisher: %v", err)
	}
	pub.SetSubscriberBuffer(4)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go pub.Serve(ctx)

	// Slow subscriber: synchronous zero-buffer net.Pipe() that does NOT read while publisher sends frames.
	slowConn := ln.Dial()
	defer slowConn.Close()
	// Fast subscriber: actively drains frames concurrently.
	fastConn := ln.Dial()
	defer fastConn.Close()

	fastReady := make(chan struct{})
	fastDone := make(chan int, 1)
	go func() {
		sc := bufio.NewScanner(fastConn)
		sc.Buffer(make([]byte, 64*1024), 1024*1024)
		count := 0
		signaled := false
		for sc.Scan() {
			var env protocol.AttestedV2Envelope
			if json.Unmarshal(sc.Bytes(), &env) == nil && env.PublisherDropCount == 0 {
				count++
				if !signaled && env.Phase == protocol.PhaseSnapshotEnd {
					signaled = true
					close(fastReady)
				}
			}
		}
		if !signaled {
			close(fastReady)
		}
		fastDone <- count
	}()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, _, n := pub.Stats(); n == 2 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	<-fastReady

	// Send 16 frames: slowConn blocks on frame #1 in net.Pipe(), fills 4-slot channel, overflows & gets evicted;
	// fastConn drains every frame losslessly.
	for i := 0; i < 16; i++ {
		_ = pub.Publish(protocol.Arb5BookEvent{
			Type:      protocol.TypeArb5Book,
			Venue:     protocol.VenueBulk,
			Symbol:    fmt.Sprintf("SLOW%02d", i),
			RawSymbol: fmt.Sprintf("SLOW%02d", i),
			Bids:      [][2]float64{{100.0, 10.0}},
			Asks:      [][2]float64{{101.0, 10.0}},
			Mid:       100.5,
			SpreadBps: 99.5,
			RecvMs:    1700000000000 + int64(i),
		})
		time.Sleep(2 * time.Millisecond)
	}

	_, dropped, subs := pub.Stats()
	if dropped == 0 {
		t.Fatalf("expected slow consumer overflow drop to be detected and counted")
	}
	if subs != 1 {
		t.Fatalf("expected slow consumer to be disconnected leaving 1 healthy subscriber, got subs=%d", subs)
	}

	// Drain slowConn now: must receive queued frames + explicit publisher_drop_count > 0 heartbeat, then EOF (NO stream_end!).
	_ = slowConn.SetReadDeadline(time.Now().Add(3 * time.Second))
	sc := bufio.NewScanner(slowConn)
	sc.Buffer(make([]byte, 64*1024), 1024*1024)
	sawDropAttestation := false
	sawStreamEnd := false
	for sc.Scan() {
		var env protocol.AttestedV2Envelope
		if json.Unmarshal(sc.Bytes(), &env) == nil {
			if env.PublisherDropCount > 0 {
				sawDropAttestation = true
			}
			if env.Phase == protocol.PhaseStreamEnd {
				sawStreamEnd = true
			}
		}
	}
	if sawStreamEnd {
		t.Fatalf("overflowed slow consumer must NEVER receive clean stream_end")
	}
	if !sawDropAttestation {
		t.Fatalf("overflowed slow consumer must observe explicit publisher_drop_count > 0 before disconnect")
	}

	_ = pub.Close()
	fastCount := <-fastDone
	if fastCount < 18 {
		t.Fatalf("fast sibling subscriber should have received all snapshot+delta+stream_end frames cleanly, got %d", fastCount)
	}
}
