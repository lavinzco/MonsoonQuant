package feed

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/lavinzco/fhft/go-marketdata/internal/orderbook"
	"github.com/lavinzco/fhft/go-marketdata/internal/protocol"
	"github.com/lavinzco/fhft/go-marketdata/internal/publisher"
)

const (
	bulkPingInterval        = 15 * time.Second
	bulkIdleTimeout         = 40 * time.Second
	bulkFundingIntervalSecs = 3600
)

// BulkOptions configures BULK Exchange WS L2 (l2Snapshot + l2Delta) + ticker (mark/oracle/funding) feed.
type BulkOptions struct {
	WSURL       string
	Symbols     []string
	SymbolMap   map[string]string
	DepthLevels int
}

// BulkBookFrame represents a parsed BULK l2Snapshot or l2Delta message.
type BulkBookFrame struct {
	IsSnapshot bool
	Symbol     string
	ExTsNs     uint64
	Bids       []orderbook.Level
	Asks       []orderbook.Level
}

func defaultBulkVenueSymbol(canonical string) string {
	s := strings.ToUpper(strings.TrimSpace(canonical))
	if !strings.Contains(s, "-") {
		return s + "-USD"
	}
	return s
}

func parseBulkLevels(raw any) []orderbook.Level {
	arr, ok := raw.([]any)
	if !ok {
		return nil
	}
	out := make([]orderbook.Level, 0, len(arr))
	for _, item := range arr {
		var px, sz float64
		var okP, okS bool
		switch v := item.(type) {
		case []any:
			if len(v) >= 2 {
				px, okP = parseFloat(v[0])
				sz, okS = parseFloat(v[1])
			}
		case map[string]any:
			px, okP = firstFloat(v, "px", "price", "p")
			sz, okS = firstFloat(v, "sz", "size", "qty", "quantity", "q")
		}
		if okP && okS && px > 0 {
			out = append(out, orderbook.Level{Price: px, Size: sz})
		}
	}
	return out
}

// ParseBulkBookFrame parses BULK l2Snapshot / l2Delta frames (supporting data.book, data, top-level,
// l2Delta with updateType=="snapshot", and levels=[bids,asks]).
func ParseBulkBookFrame(root map[string]any) (BulkBookFrame, bool) {
	msgType := firstString(root, "type", "channel")
	topic := firstString(root, "topic")

	var isSnap bool
	switch {
	case msgType == "l2Snapshot" || strings.HasPrefix(topic, "l2Snapshot."):
		isSnap = true
	case msgType == "l2Delta" || strings.HasPrefix(topic, "l2Delta."):
		isSnap = false
	default:
		return BulkBookFrame{}, false
	}

	data := root
	if d, ok := root["data"].(map[string]any); ok {
		data = d
	}
	book := data
	if b, ok := data["book"].(map[string]any); ok {
		book = b
	}

	if !isSnap {
		ut := firstString(book, "updateType")
		if ut == "" {
			ut = firstString(data, "updateType")
		}
		if ut == "" {
			ut = firstString(root, "updateType")
		}
		if strings.EqualFold(ut, "snapshot") {
			isSnap = true
		}
	}

	sym := firstString(book, "symbol")
	if sym == "" {
		sym = firstString(data, "symbol")
	}
	if sym == "" {
		sym = firstString(root, "symbol")
	}
	if sym == "" && strings.Contains(topic, ".") {
		if _, rest, ok := strings.Cut(topic, "."); ok {
			sym = rest
		}
	}
	if sym == "" {
		return BulkBookFrame{}, false
	}

	rawTs, _ := firstUint64(book, "timestamp", "ts", "time")
	if rawTs == 0 {
		rawTs, _ = firstUint64(data, "timestamp", "ts", "time")
	}
	if rawTs == 0 {
		rawTs, _ = firstUint64(root, "timestamp", "ts", "time")
	}

	var bids, asks []orderbook.Level
	if levels, ok := book["levels"].([]any); ok {
		if len(levels) > 0 {
			bids = parseBulkLevels(levels[0])
		}
		if len(levels) > 1 {
			asks = parseBulkLevels(levels[1])
		}
	} else {
		bids = parseBulkLevels(book["bids"])
		if len(bids) == 0 {
			bids = parseBulkLevels(book["b"])
		}
		asks = parseBulkLevels(book["asks"])
		if len(asks) == 0 {
			asks = parseBulkLevels(book["a"])
		}
	}

	return BulkBookFrame{
		IsSnapshot: isSnap,
		Symbol:     strings.ToUpper(sym),
		ExTsNs:     normalizeTsNs(rawTs),
		Bids:       bids,
		Asks:       asks,
	}, true
}

// ParseBulkTicker parses BULK ticker frames into MarketStatsEvent (markPrice, oraclePrice, fundingRate, OI).
func ParseBulkTicker(root map[string]any, venueToCanonical map[string]string, recvMs, seq uint64) (*protocol.MarketStatsEvent, bool) {
	msgType := firstString(root, "type", "channel")
	topic := firstString(root, "topic")
	if msgType != "ticker" && !strings.HasPrefix(topic, "ticker.") {
		return nil, false
	}

	data := root
	if d, ok := root["data"].(map[string]any); ok {
		data = d
	}
	ticker := data
	if t, ok := data["ticker"].(map[string]any); ok {
		ticker = t
	}
	vs := strings.ToUpper(firstString(ticker, "symbol"))
	if vs == "" {
		vs = strings.ToUpper(firstString(data, "symbol"))
	}
	if vs == "" {
		vs = strings.ToUpper(firstString(root, "symbol"))
	}
	if vs == "" && strings.Contains(topic, ".") {
		if _, rest, ok := strings.Cut(topic, "."); ok {
			vs = strings.ToUpper(rest)
		}
	}
	canon, ok := venueToCanonical[vs]
	if !ok {
		return nil, false
	}

	markPx, okMark := firstFloat(ticker, "markPrice", "mark_price")
	oraclePx, okOracle := firstFloat(ticker, "oraclePrice", "oracle_price", "indexPrice", "index_price")
	fundingRate, okFund := firstFloat(ticker, "fundingRate", "funding_rate")
	oi, okOI := firstFloat(ticker, "openInterest", "open_interest")
	if !okMark && !okOracle && !okFund && !okOI {
		return nil, false
	}

	var exTsPtr *uint64
	if rawTs, okTs := firstUint64(ticker, "timestamp", "ts", "time"); okTs && rawTs > 0 {
		exTsPtr = uint64Ptr(normalizeTsMs(rawTs))
	}
	var nextFundPtr *uint64
	if nft, okNft := firstUint64(ticker, "nextFundingTime", "next_funding_time"); okNft && nft > 0 {
		nextFundPtr = uint64Ptr(normalizeTsMs(nft))
	}

	return &protocol.MarketStatsEvent{
		Type:                "market_stats",
		Venue:               "bulk",
		Symbol:              canon,
		VenueSymbol:         vs,
		MarkPrice:           formatPositiveDecimalOpt(markPx, okMark),
		OraclePrice:         formatPositiveDecimalOpt(oraclePx, okOracle),
		IndexPrice:          formatPositiveDecimalOpt(oraclePx, okOracle),
		FundingRate:         formatDecimalOpt(fundingRate, okFund),
		FundingIntervalSecs: bulkFundingIntervalSecs,
		FundingHourlyBps:    computeHourlyFundingBps(fundingRate, okFund, bulkFundingIntervalSecs),
		NextFundingMs:       nextFundPtr,
		OpenInterest:        formatPositiveDecimalOpt(oi, okOI),
		ExchangeTsMs:        exTsPtr,
		RecvMs:              recvMs,
		Seq:                 seq,
	}, true
}

// RunBulkFeed connects to BULK Exchange WS, maintains ghost-level-safe local L2 books,
// and publishes normalized book_update + market_stats events.
func RunBulkFeed(
	ctx context.Context,
	opts BulkOptions,
	store *orderbook.Store,
	pub publisher.Publisher,
) {
	if opts.DepthLevels <= 0 {
		opts.DepthLevels = 10
	}
	dialer := websocket.Dialer{HandshakeTimeout: defaultDialTimeout}
	backoff := 500 * time.Millisecond

	venueToCanonical := make(map[string]string, len(opts.Symbols))
	subs := make([]map[string]any, 0, len(opts.Symbols)*3)
	for _, sym := range opts.Symbols {
		vs := strings.ToUpper(resolveVenueSymbol(sym, opts.SymbolMap, defaultBulkVenueSymbol))
		venueToCanonical[vs] = sym
		subs = append(subs,
			map[string]any{"type": "l2Snapshot", "symbol": vs},
			map[string]any{"type": "l2Delta", "symbol": vs},
			map[string]any{"type": "ticker", "symbol": vs},
		)
	}

	for {
		if ctx.Err() != nil {
			return
		}
		store.ResetAll()
		_ = pub.Publish(protocol.FeedStatusEvent{
			Type:      "feed_status",
			Venue:     "bulk",
			Connected: false,
			WsRecvMs:  nowMs(),
			Reason:    "connecting",
		})

		slog.Info("connecting BULK WS", "url", opts.WSURL, "symbols", opts.Symbols)
		conn, _, err := dialer.DialContext(ctx, opts.WSURL, nil)
		if err != nil {
			slog.Warn("BULK WS dial failed", "err", err, "backoff", backoff)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			backoff = min(backoff*2, 15*time.Second)
			continue
		}

		backoff = 500 * time.Millisecond
		if err := conn.WriteJSON(map[string]any{
			"method":       "subscribe",
			"subscription": subs,
		}); err != nil {
			slog.Warn("BULK WS subscribe failed", "err", err)
			_ = conn.Close()
			continue
		}

		_ = pub.Publish(protocol.FeedStatusEvent{
			Type:      "feed_status",
			Venue:     "bulk",
			Connected: true,
			WsRecvMs:  nowMs(),
			Reason:    "connected",
		})
		slog.Info("BULK WS subscribed (l2Snapshot + l2Delta + ticker)", "symbols", opts.Symbols)

		err = serveBulkConn(ctx, conn, opts, venueToCanonical, store, pub)
		_ = conn.Close()
		store.ResetAll()
		_ = pub.Publish(protocol.FeedStatusEvent{
			Type:      "feed_status",
			Venue:     "bulk",
			Connected: false,
			WsRecvMs:  nowMs(),
			Reason:    fmt.Sprintf("disconnected:%v", err),
		})

		if ctx.Err() != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 15*time.Second)
	}
}

func serveBulkConn(
	ctx context.Context,
	conn *websocket.Conn,
	opts BulkOptions,
	venueToCanonical map[string]string,
	store *orderbook.Store,
	pub publisher.Publisher,
) error {
	connCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var writeMu sync.Mutex
	sendPing := func() error {
		writeMu.Lock()
		defer writeMu.Unlock()
		return conn.WriteControl(websocket.PingMessage, []byte("bulk-md"), time.Now().Add(5*time.Second))
	}

	_ = conn.SetReadDeadline(time.Now().Add(bulkIdleTimeout))
	conn.SetPongHandler(func(string) error {
		_ = conn.SetReadDeadline(time.Now().Add(bulkIdleTimeout))
		return nil
	})

	errCh := make(chan error, 1)
	go func() {
		pingTicker := time.NewTicker(bulkPingInterval)
		defer pingTicker.Stop()
		rotateTimer := time.NewTimer(defaultRotateDuration)
		defer rotateTimer.Stop()
		for {
			select {
			case <-connCtx.Done():
				return
			case <-rotateTimer.C:
				_ = conn.Close()
				errCh <- fmt.Errorf("22h_rotation")
				return
			case <-pingTicker.C:
				if err := sendPing(); err != nil {
					_ = conn.Close()
					errCh <- fmt.Errorf("ping:%w", err)
					return
				}
			}
		}
	}()

	for {
		msgType, data, err := conn.ReadMessage()
		if err != nil {
			select {
			case rotErr := <-errCh:
				return rotErr
			default:
				return err
			}
		}
		_ = conn.SetReadDeadline(time.Now().Add(bulkIdleTimeout))
		if msgType != websocket.TextMessage {
			continue
		}

		recv := nowMs()
		var root map[string]any
		if err := json.Unmarshal(data, &root); err != nil {
			continue
		}

		if statsEv, ok := ParseBulkTicker(root, venueToCanonical, recv, pub.NextSeq()); ok {
			_ = pub.Publish(statsEv)
			continue
		}

		frame, ok := ParseBulkBookFrame(root)
		if !ok {
			continue
		}
		canon, ok := venueToCanonical[frame.Symbol]
		if !ok {
			continue
		}

		var ev *protocol.BookUpdateEvent
		invalidBook := false
		store.WithBook(canon, func(b *orderbook.LocalBook) {
			var applied bool
			if frame.IsSnapshot {
				applied = b.ApplyBulkSnapshot(frame.ExTsNs, frame.Bids, frame.Asks, recv)
			} else {
				applied = b.ApplyBulkDelta(frame.ExTsNs, frame.Bids, frame.Asks, recv)
			}
			if !applied {
				return
			}
			var exTsPtr *uint64
			if frame.ExTsNs > 0 {
				exTsPtr = uint64Ptr(frame.ExTsNs / 1_000_000)
			}
			if built, ok := buildBookUpdateEvent("bulk", canon, frame.Symbol, nil, b, opts.DepthLevels, nil, exTsPtr, nil, recv, pub); ok {
				ev = built
			} else {
				invalidBook = true
			}
		})

		if invalidBook {
			_ = pub.Publish(protocol.FeedStatusEvent{
				Type:      "feed_status",
				Venue:     "bulk",
				Connected: true,
				WsRecvMs:  recv,
				Symbol:    canon,
				Reason:    "book_invalid",
			})
		} else if ev != nil {
			_ = pub.Publish(ev)
		}
	}
}
