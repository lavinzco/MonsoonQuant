package publisher

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lavinzco/fhft/go-marketdata/internal/protocol"
)

func TestUDSPublisherMultiSubscriber(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "fhft_uds_*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	defer os.RemoveAll(dir)
	sock := filepath.Join(dir, fmt.Sprintf("md_%d.sock", time.Now().UnixNano()))
	tape := filepath.Join(dir, "tape.jsonl")

	pub, err := NewUDSPublisher(sock, tape)
	if err != nil {
		t.Fatalf("NewUDSPublisher: %v", err)
	}
	defer pub.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go pub.Serve(ctx)

	c1, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatalf("dial c1: %v", err)
	}
	defer c1.Close()
	c2, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatalf("dial c2: %v", err)
	}
	defer c2.Close()

	// Wait until both subscribers are registered.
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
		Seq:        pub.NextSeq(),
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
		Type: "qfex_bbo", Symbol: "NBIS-USD", BestBid: "35.0", BestAsk: "35.1", RecvMs: 1001, Seq: p.NextSeq(),
	})
	_ = p.Publish(&protocol.LighterBookEvent{
		Type: "lighter_book", Symbol: "NBIS-USD", MarketID: 189, BestBid: "35.01", BestAsk: "35.09", RecvMs: 1001, WsRecvMs: 1001, Seq: p.NextSeq(),
	})
	_ = p.Publish(&protocol.LighterBookEvent{
		Type: "lighter_book", Symbol: "AMD-USD", MarketID: 138, BestBid: "125.0", BestAsk: "125.1", RecvMs: 1001, WsRecvMs: 1001, Seq: p.NextSeq(),
	})

	frames := p.SnapshotFrames()
	if len(frames) != 5 {
		t.Fatalf("expected 5 cached frames (2 statuses + 1 qfex + 2 lighter), got %d", len(frames))
	}

	// Per-symbol invalidation removes only that symbol's cached book.
	_ = p.Publish(protocol.FeedStatusEvent{
		Type: "feed_status", Venue: "qfex_mds", Connected: true, WsRecvMs: 1005, Symbol: "NBIS-USD", Reason: "book_invalid",
	})
	frames = p.SnapshotFrames()
	if len(frames) != 4 {
		t.Fatalf("expected 4 cached frames after qfex per-symbol invalidation, got %d", len(frames))
	}

	// Venue disconnect clears all cached books for that venue.
	_ = p.Publish(protocol.FeedStatusEvent{
		Type: "feed_status", Venue: "lighter", Connected: false, WsRecvMs: 1010, Reason: "eof",
	})
	frames = p.SnapshotFrames()
	if len(frames) != 2 {
		t.Fatalf("expected 2 cached frames (only venue statuses) after lighter disconnect, got %d", len(frames))
	}
}

func TestUDSPublisherMultiVenueCache(t *testing.T) {
	p := &UDSPublisher{
		subs: make(map[uint64]*subscriber),
	}
	_ = p.Publish(protocol.FeedStatusEvent{
		Type: "feed_status", Venue: "ondo", Connected: true, WsRecvMs: 1000, Reason: "connected",
	})
	_ = p.Publish(&protocol.BookUpdateEvent{
		Type: "book_update", Venue: "ondo", Symbol: "AAPL-USD", BestBid: "225.1", BestAsk: "225.2", DepthLevels: 10, RecvMs: 1001, Seq: p.NextSeq(),
	})
	_ = p.Publish(&protocol.MarketStatsEvent{
		Type: "market_stats", Venue: "ondo", Symbol: "AAPL-USD", MarkPrice: "225.15", OraclePrice: "225.14", RecvMs: 1002, Seq: p.NextSeq(),
	})
	_ = p.Publish(&protocol.VenueGuardEvent{
		Type: "venue_guard", Venue: "arcus", Symbol: "NVDA-USD", StatusOnline: true, IsOutsideRTH: true, Reason: "snapshot", RecvMs: 1003, Seq: p.NextSeq(),
	})

	frames := p.SnapshotFrames()
	if len(frames) != 4 {
		t.Fatalf("expected 4 cached frames (status + book + stats + guard), got %d", len(frames))
	}

	// Disconnect ondo clears ondo's book but retains status + stats + arcus guard.
	_ = p.Publish(protocol.FeedStatusEvent{
		Type: "feed_status", Venue: "ondo", Connected: false, WsRecvMs: 1010, Reason: "eof",
	})
	frames = p.SnapshotFrames()
	if len(frames) != 3 {
		t.Fatalf("expected 3 cached frames after ondo disconnect, got %d", len(frames))
	}
}
