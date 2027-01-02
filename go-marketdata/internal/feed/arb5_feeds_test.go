package feed

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/lavinzco/fhft/go-marketdata/internal/orderbook"
	"github.com/lavinzco/fhft/go-marketdata/internal/protocol"
)

type capturePublisher struct {
	mu     sync.Mutex
	seq    uint64
	events []any
}

func (p *capturePublisher) Publish(ev any) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	switch e := ev.(type) {
	case protocol.Arb5BookEvent:
		p.seq++
		e.Seq = p.seq
		ev = e
	case protocol.Arb5FundingEvent:
		p.seq++
		e.Seq = p.seq
		ev = e
	case protocol.FeedStatusEvent:
		p.seq++
		e.Seq = p.seq
		ev = e
	}
	p.events = append(p.events, ev)
	return nil
}

func (p *capturePublisher) NextSeq() uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.seq++
	return p.seq
}

func (p *capturePublisher) snapshot() []any {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]any, len(p.events))
	copy(out, p.events)
	return out
}

func TestArb5PublishBookInvalidatesEmptyCrossedAndZeroLevels(t *testing.T) {
	pub := &capturePublisher{}
	runner := &Arb5VenueRunner{
		Venue:      protocol.VenueLighter,
		BookLevels: 5,
		Pub:        pub,
	}
	spec := protocol.Arb5MarketSpec{
		Venue:     protocol.VenueLighter,
		Symbol:    "MON",
		RawSymbol: "MON",
		MarketID:  "91",
	}

	// 1. Empty side emits symbol-level FeedStatus invalidation
	runner.publishBook(spec, nil, [][2]float64{{1.01, 100}})
	// 2. Crossed book emits symbol-level FeedStatus invalidation
	runner.publishBook(spec, [][2]float64{{1.05, 100}}, [][2]float64{{1.01, 100}})
	// 3. Zero size / price emits symbol-level FeedStatus invalidation
	runner.publishBook(spec, [][2]float64{{1.00, 0}}, [][2]float64{{1.01, 100}})
	// 4. NaN emits symbol-level FeedStatus invalidation
	runner.publishBook(spec, [][2]float64{{math.NaN(), 100}}, [][2]float64{{1.01, 100}})

	events := pub.snapshot()
	if len(events) != 4 {
		t.Fatalf("expected 4 invalidation status events, got %d", len(events))
	}
	for i, ev := range events {
		st, ok := ev.(protocol.FeedStatusEvent)
		if !ok {
			t.Fatalf("event %d expected FeedStatusEvent, got %T", i, ev)
		}
		if st.Symbol != "MON" || st.Venue != protocol.VenueLighter || !st.Connected {
			t.Fatalf("unexpected invalidation event %d: %+v", i, st)
		}
	}

	// 5. Valid book publishes Arb5BookEvent
	runner.publishBook(spec, [][2]float64{{1.00, 50}}, [][2]float64{{1.01, 60}})
	events = pub.snapshot()
	if len(events) != 5 {
		t.Fatalf("expected 5 total events, got %d", len(events))
	}
	bk, ok := events[4].(protocol.Arb5BookEvent)
	if !ok {
		t.Fatalf("expected Arb5BookEvent, got %T", events[4])
	}
	if bk.Symbol != "MON" || math.Abs(bk.Mid-1.005) > 1e-9 || bk.Seq != 5 {
		t.Fatalf("unexpected book event: %+v", bk)
	}
}

func TestArb5LighterNonceGapPreventsGhostLevelCorruption(t *testing.T) {
	b := orderbook.NewLocalBook("MON")
	n10 := int64(10)
	if !b.ApplySnapshot(
		[]orderbook.Level{{Price: 1.00, Size: 500}},
		[]orderbook.Level{{Price: 1.01, Size: 500}},
		&n10,
		1_000,
	) {
		t.Fatal("snapshot should succeed")
	}

	// Simulated missed delta (begin_nonce=12 != 10) must reject & reset book instead of keeping ghost level
	n12, n13 := int64(12), int64(13)
	ok := b.ApplyDelta(
		[]orderbook.Level{{Price: 1.29, Size: 500}},
		nil,
		&n12, &n13,
		1_100,
	)
	if ok {
		t.Fatal("nonce gap must return false")
	}
	if b.Initialized {
		t.Fatal("book must be reset after nonce gap")
	}

	// Fresh resubscribed snapshot cleanly rebuilds the book
	n20 := int64(20)
	if !b.ApplySnapshot(
		[]orderbook.Level{{Price: 1.002, Size: 400}},
		[]orderbook.Level{{Price: 1.006, Size: 400}},
		&n20,
		1_200,
	) {
		t.Fatal("resubscribed snapshot must succeed")
	}
	_, _, _, _, mid, _, valid := b.TopOfBook()
	if !valid || math.Abs(mid-1.004) > 1e-6 {
		t.Fatalf("expected rebuilt mid=1.004, got valid=%v mid=%.6f", valid, mid)
	}
}

func TestArb5LighterWSLargeNonceSingleResubAndMissingNonceSnapshot(t *testing.T) {
	// Tests full runLighterWS over mock WebSocket:
	// 1) Snapshot missing `nonce` is rejected and triggers resubscribe
	// 2) > 2^53 int64 nonces (9007199254740993 -> 9007199254740994) preserve exact int64 precision via UseNumber
	// 3) Nonce gap triggers SINGLE unsubscribe+subscribe (in-flight stale deltas do NOT spam resub)
	// 4) Resubscribed snapshot cleanly recovers book
	var mu sync.Mutex
	var clientMsgs []map[string]any

	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()

		// Read initial 2 subscribe messages (order_book/91, market_stats/91)
		for i := 0; i < 2; i++ {
			var m map[string]any
			if err := c.ReadJSON(&m); err != nil {
				return
			}
			mu.Lock()
			clientMsgs = append(clientMsgs, m)
			mu.Unlock()
		}

		// 1. Send snapshot WITHOUT nonce -> must be rejected and resubscribed!
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{"type":"subscribed/order_book","channel":"order_book:91","order_book":{"bids":[{"price":"1.00","size":"100"}],"asks":[{"price":"1.01","size":"100"}]}}`))
		// Wait for resubscribe (unsubscribe + subscribe)
		for i := 0; i < 2; i++ {
			var m map[string]any
			if err := c.ReadJSON(&m); err != nil {
				return
			}
			mu.Lock()
			clientMsgs = append(clientMsgs, m)
			mu.Unlock()
		}

		// 2. Send valid snapshot with >2^53 int64 nonce = 9007199254740993 (2^53 + 1)
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{"type":"subscribed/order_book","channel":"order_book:91","order_book":{"nonce":9007199254740993,"bids":[{"price":"1.00","size":"100"}],"asks":[{"price":"1.01","size":"100"}]}}`))
		// 3. Send exact next delta 9007199254740993 -> 9007199254740994 (float64 would collapse both to 9007199254740992!)
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{"type":"update/order_book","channel":"order_book:91","order_book":{"begin_nonce":9007199254740993,"nonce":9007199254740994,"bids":[{"price":"1.002","size":"120"}],"asks":[]}}`))

		// 4. Send nonce gap followed immediately by 3 in-flight stale deltas -> MUST send ONLY ONE unsub+sub!
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{"type":"update/order_book","channel":"order_book:91","order_book":{"begin_nonce":9007199254740996,"nonce":9007199254740997,"bids":[{"price":"1.29","size":"100"}],"asks":[]}}`))
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{"type":"update/order_book","channel":"order_book:91","order_book":{"begin_nonce":9007199254740997,"nonce":9007199254740998,"bids":[{"price":"1.29","size":"100"}],"asks":[]}}`))
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{"type":"update/order_book","channel":"order_book:91","order_book":{"begin_nonce":9007199254740998,"nonce":9007199254740999,"bids":[{"price":"1.29","size":"100"}],"asks":[]}}`))

		// Read the single unsubscribe + subscribe pair
		for i := 0; i < 2; i++ {
			var m map[string]any
			if err := c.ReadJSON(&m); err != nil {
				return
			}
			mu.Lock()
			clientMsgs = append(clientMsgs, m)
			mu.Unlock()
		}

		// 5. Send clean recovery snapshot
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{"type":"subscribed/order_book","channel":"order_book:91","order_book":{"nonce":9007199254741010,"bids":[{"price":"1.004","size":"200"}],"asks":[{"price":"1.006","size":"200"}]}}`))
		time.Sleep(150 * time.Millisecond)
		_ = c.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, "done"))
	}))
	defer srv.Close()

	pub := &capturePublisher{}
	runner := &Arb5VenueRunner{
		Venue:                protocol.VenueLighter,
		WsURL:                "ws" + strings.TrimPrefix(srv.URL, "http"),
		BookLevels:           5,
		Pub:                  pub,
		ResubSnapshotTimeout: 2 * time.Second,
		Specs: []protocol.Arb5MarketSpec{{
			Venue: protocol.VenueLighter, Symbol: "MON", RawSymbol: "MON", MarketID: "91",
		}},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = runner.runLighterWS(ctx)

	mu.Lock()
	unsubs := 0
	for _, m := range clientMsgs {
		if m["type"] == "unsubscribe" {
			unsubs++
		}
	}
	mu.Unlock()
	if unsubs != 2 {
		t.Fatalf("expected exactly 2 unsubscribes (1 missing-nonce + 1 single nonce-gap), got %d (msgs=%v)", unsubs, clientMsgs)
	}

	var mids []float64
	var reasons []string
	for _, ev := range pub.snapshot() {
		switch e := ev.(type) {
		case protocol.Arb5BookEvent:
			mids = append(mids, e.Mid)
		case protocol.FeedStatusEvent:
			if e.Symbol == "MON" {
				reasons = append(reasons, e.Reason)
			}
		}
	}
	// Expect 3 valid books: snapshot (1.005), >2^53 delta (1.006), and recovery snapshot (1.005)
	if len(mids) != 3 {
		t.Fatalf("expected 3 published book events (snapshot, >2^53 delta, recovery), got %d (%v)", len(mids), mids)
	}
	if math.Abs(mids[1]-1.006) > 1e-6 {
		t.Fatalf("expected >2^53 delta mid=1.006, got %.6f", mids[1])
	}
	if len(reasons) != 2 || reasons[0] != "snapshot_missing_nonce" || reasons[1] != "nonce_gap_resub" {
		t.Fatalf("unexpected symbol invalidation reasons: %v", reasons)
	}
}

func TestArb5LighterWSMissingSnapshotForcesReconnectDespiteOtherMarketTraffic(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()

		// Consume initial 4 subscribes (2 markets x 2 channels)
		for i := 0; i < 4; i++ {
			var m map[string]any
			if err := c.ReadJSON(&m); err != nil {
				return
			}
		}
		// Snapshot both markets
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{"type":"subscribed/order_book","channel":"order_book:91","order_book":{"nonce":10,"bids":[{"price":"1.00","size":"100"}],"asks":[{"price":"1.01","size":"100"}]}}`))
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{"type":"subscribed/order_book","channel":"order_book:92","order_book":{"nonce":10,"bids":[{"price":"10.0","size":"100"}],"asks":[{"price":"10.1","size":"100"}]}}`))
		// Trigger nonce gap on market 91 and NEVER send recovery snapshot for 91,
		// while keeping the socket alive with continuous deltas on market 92!
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{"type":"update/order_book","channel":"order_book:91","order_book":{"begin_nonce":99,"nonce":100,"bids":[{"price":"1.50","size":"100"}],"asks":[]}}`))
		for seq := 10; seq < 40; seq++ {
			msg, _ := json.Marshal(map[string]any{
				"type":    "update/order_book",
				"channel": "order_book:92",
				"order_book": map[string]any{
					"begin_nonce": seq,
					"nonce":       seq + 1,
					"bids":        []map[string]string{{"price": "10.01", "size": "100"}},
					"asks":        []map[string]string{},
				},
			})
			if err := c.WriteMessage(websocket.TextMessage, msg); err != nil {
				return
			}
			time.Sleep(25 * time.Millisecond)
		}
	}))
	defer srv.Close()

	pub := &capturePublisher{}
	runner := &Arb5VenueRunner{
		Venue:                protocol.VenueLighter,
		WsURL:                "ws" + strings.TrimPrefix(srv.URL, "http"),
		BookLevels:           5,
		Pub:                  pub,
		ResubSnapshotTimeout: 180 * time.Millisecond,
		Specs: []protocol.Arb5MarketSpec{
			{Venue: protocol.VenueLighter, Symbol: "MON", RawSymbol: "MON", MarketID: "91"},
			{Venue: protocol.VenueLighter, Symbol: "SOL", RawSymbol: "SOL", MarketID: "92"},
		},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := runner.runLighterWS(ctx)
	if err == nil || !strings.Contains(err.Error(), "snapshot timeout") {
		t.Fatalf("expected snapshot timeout error to force reconnect, got: %v", err)
	}
}

func TestArb5RisexWSMissingSequenceAndGapResubscribeAndTimeout(t *testing.T) {
	var mu sync.Mutex
	var unsubCount int

	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()

		// Read initial subscribe
		var initSub map[string]any
		if err := c.ReadJSON(&initSub); err != nil {
			return
		}
		go func() {
			for {
				var m map[string]any
				if err := c.ReadJSON(&m); err != nil {
					return
				}
				if m["method"] == "unsubscribe" {
					mu.Lock()
					unsubCount++
					mu.Unlock()
				}
			}
		}()

		// 1. Sequenced snapshot seq=10
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{"channel":"orderbook","type":"snapshot","market_id":3,"data":{"sequence":10,"bids":[{"price":"100.0","quantity":"5"}],"asks":[{"price":"100.2","quantity":"5"}]}}`))
		// 2. Delta MISSING sequence on sequenced book -> must reset + single resub!
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{"channel":"orderbook","type":"update","market_id":3,"data":{"bids":[{"price":"100.1","quantity":"5"}],"asks":[]}}`))
		// 3. In-flight stale deltas while waiting for snapshot -> must NOT trigger extra resub!
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{"channel":"orderbook","type":"update","market_id":3,"data":{"sequence":12,"bids":[{"price":"120.0","quantity":"5"}],"asks":[]}}`))
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{"channel":"orderbook","type":"update","market_id":3,"data":{"sequence":13,"bids":[{"price":"120.0","quantity":"5"}],"asks":[]}}`))
		time.Sleep(40 * time.Millisecond)

		// 4. Recovery snapshot seq=20 -> then valid delta seq=21 -> then gap seq=25 with NO recovery snapshot (forces timeout)
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{"channel":"orderbook","type":"snapshot","market_id":3,"data":{"sequence":20,"bids":[{"price":"100.4","quantity":"5"}],"asks":[{"price":"100.6","quantity":"5"}]}}`))
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{"channel":"orderbook","type":"update","market_id":3,"data":{"sequence":21,"bids":[{"price":"100.5","quantity":"5"}],"asks":[]}}`))
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{"channel":"orderbook","type":"update","market_id":3,"data":{"sequence":25,"bids":[{"price":"150.0","quantity":"5"}],"asks":[]}}`))
		time.Sleep(500 * time.Millisecond)
	}))
	defer srv.Close()

	pub := &capturePublisher{}
	runner := &Arb5VenueRunner{
		Venue:                protocol.VenueRisex,
		WsURL:                "ws" + strings.TrimPrefix(srv.URL, "http"),
		BookLevels:           5,
		Pub:                  pub,
		ResubSnapshotTimeout: 200 * time.Millisecond,
		Specs: []protocol.Arb5MarketSpec{{
			Venue: protocol.VenueRisex, Symbol: "SOL", RawSymbol: "SOL-USD", MarketID: "3",
		}},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := runner.runRisexWS(ctx)
	if err == nil || !strings.Contains(err.Error(), "snapshot timeout") {
		t.Fatalf("expected risex snapshot timeout error, got: %v", err)
	}

	mu.Lock()
	gotUnsubs := unsubCount
	mu.Unlock()
	if gotUnsubs != 2 {
		t.Fatalf("expected exactly 2 unsubscribes (missing_sequence + sequence_gap, zero spam), got %d", gotUnsubs)
	}

	var mids []float64
	var reasons []string
	for _, ev := range pub.snapshot() {
		switch e := ev.(type) {
		case protocol.Arb5BookEvent:
			mids = append(mids, e.Mid)
		case protocol.FeedStatusEvent:
			if e.Symbol == "SOL" {
				reasons = append(reasons, e.Reason)
			}
		}
	}
	if len(mids) != 3 {
		t.Fatalf("expected 3 valid book events (snap10, snap20, delta21), got %d (%v)", len(mids), mids)
	}
	if len(reasons) != 2 || reasons[0] != "missing_sequence_resub" || reasons[1] != "sequence_gap_resub" {
		t.Fatalf("unexpected risex symbol invalidation reasons: %v", reasons)
	}
}

func TestArb5LighterWSRepeatedMissingNonceSnapshotCapsResubAndForcesReconnect(t *testing.T) {
	var mu sync.Mutex
	var unsubCount int

	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()

		// Consume initial 2 subscribes (order_book/91, market_stats/91)
		for i := 0; i < 2; i++ {
			var m map[string]any
			if err := c.ReadJSON(&m); err != nil {
				return
			}
		}
		// Repeatedly send missing-nonce snapshots whenever client subscribes
		for attempt := 0; attempt < 5; attempt++ {
			if err := c.WriteMessage(
				websocket.TextMessage,
				[]byte(`{"type":"subscribed/order_book","channel":"order_book:91","order_book":{"bids":[{"price":"1.00","size":"100"}],"asks":[{"price":"1.01","size":"100"}]}}`),
			); err != nil {
				return
			}
			for i := 0; i < 2; i++ {
				var m map[string]any
				if err := c.ReadJSON(&m); err != nil {
					return
				}
				if m["type"] == "unsubscribe" {
					mu.Lock()
					unsubCount++
					mu.Unlock()
				}
			}
		}
	}))
	defer srv.Close()

	pub := &capturePublisher{}
	runner := &Arb5VenueRunner{
		Venue:                protocol.VenueLighter,
		WsURL:                "ws" + strings.TrimPrefix(srv.URL, "http"),
		BookLevels:           5,
		Pub:                  pub,
		ResubSnapshotTimeout: 5 * time.Second,
		Specs: []protocol.Arb5MarketSpec{{
			Venue: protocol.VenueLighter, Symbol: "MON", RawSymbol: "MON", MarketID: "91",
		}},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := runner.runLighterWS(ctx)
	if err == nil || !strings.Contains(err.Error(), "repeated snapshots missing nonce") {
		t.Fatalf("expected repeated missing-nonce reconnect error, got: %v", err)
	}
	mu.Lock()
	gotUnsubs := unsubCount
	mu.Unlock()
	if gotUnsubs != 2 {
		t.Fatalf("expected missing-nonce resubscribe loop to cap at 2 retries, got %d unsubscribes", gotUnsubs)
	}
}

func TestArb5Phase4ContractFieldsAndValidation(t *testing.T) {
	pub := &capturePublisher{}
	runner := &Arb5VenueRunner{
		Venue:      protocol.VenueBulk,
		BookLevels: 5,
		Pub:        pub,
	}
	spec := protocol.Arb5MarketSpec{
		Venue:              protocol.VenueBulk,
		Symbol:             "SOL",
		RawSymbol:          "SOL-USD",
		MarketID:           "SOL-USD",
		Category:           protocol.CategoryCrypto,
		ContractMultiplier: 1.0,
		TickSize:           0.01,
		StepSize:           0.1,
		PriceDecimals:      2,
		QtyDecimals:        1,
		MinQty:             0.1,
		MinNotional:        10.0,
		FundingIntervalH:   1.0,
		FundingIntervalSec: 3600,
	}

	// Valid book & funding with nanosecond exchange timestamp normalized to ms
	runner.publishBookWithTs(spec, [][2]float64{{100.00, 50}}, [][2]float64{{100.05, 50}}, 1_730_000_000_123_000_000)
	runner.publishFundingWithTs(spec, 0.00015, 100.02, 100.01, 0, 1_730_000_000_456_000_000)

	// Invalid negative contract multiplier must NOT emit a funding event (emits symbol invalidation)
	badSpec := spec
	badSpec.ContractMultiplier = -1.0
	runner.publishFundingWithTs(badSpec, 0.00015, 100.02, 100.01, 0, 1_730_000_000_789_000_000)

	events := pub.snapshot()
	if len(events) != 3 {
		t.Fatalf("expected 3 events (book, funding, invalid_contract_multiplier status), got %d", len(events))
	}
	bk, ok := events[0].(protocol.Arb5BookEvent)
	if !ok || bk.ExchangeTsMs != 1_730_000_000_123 || bk.RecvMs <= 0 {
		t.Fatalf("unexpected book contract event: %+v", events[0])
	}
	fn, ok := events[1].(protocol.Arb5FundingEvent)
	if !ok {
		t.Fatalf("expected Arb5FundingEvent, got %T", events[1])
	}
	if fn.ContractMultiplier != 1.0 || fn.FundingIntervalSec != 3600 || fn.PriceDecimals != 2 || fn.QtyDecimals != 1 || fn.NextFundingMs <= fn.RecvMs || fn.ExchangeTsMs != 1_730_000_000_456 {
		t.Fatalf("unexpected funding contract fields: %+v", fn)
	}
	st, ok := events[2].(protocol.FeedStatusEvent)
	if !ok || st.Reason != "invalid_contract_multiplier" || st.Symbol != "SOL" {
		t.Fatalf("expected invalid_contract_multiplier status, got %+v", events[2])
	}

	// R10: Zero-decimal integer precision markets must explicitly serialize price_decimals=0, qty_decimals=0
	zeroSpec := spec
	zeroSpec.TickSize = 1.0
	zeroSpec.StepSize = 1.0
	zeroSpec.PriceDecimals = 0
	zeroSpec.QtyDecimals = 0
	runner.publishFundingWithTs(zeroSpec, 0.0001, 100.0, 100.0, 0, 1_730_000_001_000)
	evZero := pub.snapshot()[3].(protocol.Arb5FundingEvent)
	rawZero, _ := json.Marshal(evZero)
	if !strings.Contains(string(rawZero), `"price_decimals":0`) || !strings.Contains(string(rawZero), `"qty_decimals":0`) {
		t.Fatalf("expected explicit zero decimals in JSON, got %s", string(rawZero))
	}
}
