package feed

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/lavinzco/fhft/go-marketdata/internal/orderbook"
	"github.com/lavinzco/fhft/go-marketdata/internal/protocol"
	"github.com/lavinzco/fhft/go-marketdata/internal/publisher"
)

const (
	lighterRotateDuration      = 22 * time.Hour
	lighterAppPingInterval     = 2 * time.Second
	lighterHealthCheckInterval = 10 * time.Second
	lighterIdleTimeout         = 15 * time.Second
	lighterUninitGraceMs       = 10_000
	lighterSilentChannelMs     = 90_000
	lighterResubCooldownMs     = 15_000
	lighterFundingIntervalSecs = 3600
)

// LighterOptions configures Lighter WS market data + market_stats subscriptions.
type LighterOptions struct {
	RestDetailsURL string
	WSURL          string
	Symbols        []string
	SymbolMap      map[string]string
	Fallbacks      map[string]uint64
	DepthLevels    int
	EmitLegacy     bool
}

// ResolveLighterMarketIDs dynamically maps active Lighter market_id -> canonical symbol
// (including commodity aliases SILVER->XAG, GOLD->XAU, CL->WTI, BRENT->BRENTOIL)
// with fallback to configured static market IDs.
func ResolveLighterMarketIDs(raw []byte, qfexSymbols []string, fallbacks map[string]uint64) map[uint64]string {
	return ResolveLighterMarketIDsWithMap(raw, qfexSymbols, nil, fallbacks)
}

// ResolveLighterMarketIDsWithMap supports explicit canonical -> Lighter symbol overrides.
func ResolveLighterMarketIDsWithMap(raw []byte, symbols []string, symbolMap map[string]string, fallbacks map[string]uint64) map[uint64]string {
	var parsed struct {
		OrderBookDetails []struct {
			Symbol   string `json:"symbol"`
			Status   string `json:"status"`
			MarketID uint64 `json:"market_id"`
		} `json:"order_book_details"`
	}
	active := make(map[string]uint64)
	inactive := make(map[string]struct{})
	if err := json.Unmarshal(raw, &parsed); err == nil {
		for _, item := range parsed.OrderBookDetails {
			sym := strings.ToUpper(strings.TrimSpace(item.Symbol))
			if sym == "" {
				continue
			}
			if item.Status != "" && !strings.EqualFold(item.Status, "active") {
				inactive[sym] = struct{}{}
				continue
			}
			active[sym] = item.MarketID
		}
	}

	aliases := map[string]string{
		"SILVER": "XAG",
		"GOLD":   "XAU",
		"CL":     "WTI",
		"BRENT":  "BRENTOIL",
	}

	isExplicitlyInactive := func(keys ...string) bool {
		for _, k := range keys {
			if k == "" {
				continue
			}
			if _, bad := inactive[k]; bad {
				return true
			}
		}
		return false
	}

	out := make(map[uint64]string, len(symbols))
	for _, sym := range symbols {
		mapped := strings.ToUpper(resolveVenueSymbol(sym, symbolMap, nil))
		upper := strings.ToUpper(strings.TrimSpace(sym))
		stripped := strings.TrimSuffix(upper, "-USD")
		stripped = strings.TrimSuffix(stripped, "-PERP")
		alias := aliases[stripped]

		if mapped != "" && mapped != upper {
			if mid, ok := active[mapped]; ok {
				out[mid] = sym
				continue
			}
		}
		if mid, ok := active[upper]; ok {
			out[mid] = sym
			continue
		}
		if mid, ok := active[stripped]; ok {
			out[mid] = sym
			continue
		}
		if alias != "" {
			if mid, ok2 := active[alias]; ok2 {
				out[mid] = sym
				continue
			}
		}
		if isExplicitlyInactive(mapped, upper, stripped, alias) {
			slog.Warn("Lighter market explicitly inactive; skipping fallback subscription", "symbol", sym)
			continue
		}
		if mid, ok := fallbacks[sym]; ok && mid > 0 {
			out[mid] = sym
		}
	}
	return out
}

func parseLighterChannelID(channel string) (kind string, id uint64, ok bool) {
	for _, prefix := range []struct {
		p string
		k string
	}{
		{"order_book:", "order_book"},
		{"order_book/", "order_book"},
		{"market_stats:", "market_stats"},
		{"market_stats/", "market_stats"},
	} {
		if rest, matched := strings.CutPrefix(channel, prefix.p); matched {
			val, err := strconv.ParseUint(rest, 10, 64)
			if err == nil {
				return prefix.k, val, true
			}
		}
	}
	return "", 0, false
}

func parseLighterLevels(raw any) []orderbook.Level {
	arr, ok := raw.([]any)
	if !ok {
		return nil
	}
	out := make([]orderbook.Level, 0, len(arr))
	for _, item := range arr {
		obj, ok := item.(map[string]any)
		if !ok {
			continue
		}
		px, okP := parseFloat(obj["price"])
		sz, okS := parseFloat(obj["size"])
		if okP && okS && px > 0 {
			out = append(out, orderbook.Level{Price: px, Size: sz})
		}
	}
	return out
}

func parseInt64Ptr(v any) *int64 {
	if v == nil {
		return nil
	}
	switch t := v.(type) {
	case float64:
		val := int64(t)
		return &val
	case int64:
		val := t
		return &val
	case json.Number:
		if val, err := t.Int64(); err == nil {
			return &val
		}
	case string:
		if val, err := strconv.ParseInt(strings.TrimSpace(t), 10, 64); err == nil {
			return &val
		}
	}
	return nil
}

func formatOptBps(v float64, ok bool) *string {
	if !ok {
		return nil
	}
	s := fmt.Sprintf("%.4f", v)
	return &s
}

// ParseLighterMarketStats parses a Lighter market_stats payload into a normalized MarketStatsEvent.
func ParseLighterMarketStats(sym string, marketID uint64, stats map[string]any, recvMs uint64, seq uint64) (*protocol.MarketStatsEvent, bool) {
	if len(stats) == 0 {
		return nil, false
	}
	markPx, okMark := firstFloat(stats, "mark_price")
	indexPx, okIndex := firstFloat(stats, "index_price")
	oraclePx, okOracle := firstFloat(stats, "oracle_price")
	if !okOracle && okIndex {
		oraclePx, okOracle = indexPx, true
	}
	fundingRate, okFund := firstFloat(stats, "current_funding_rate", "funding_rate")
	oi, okOI := firstFloat(stats, "open_interest")

	if !okMark && !okIndex && !okOracle && !okFund && !okOI {
		return nil, false
	}

	var nextFundPtr *uint64
	if ts, okTs := firstUint64(stats, "funding_timestamp", "next_funding_timestamp"); okTs && ts > 0 {
		tsMs := normalizeTsMs(ts)
		// Lighter's funding_timestamp is the last settlement timestamp; advance by 1h if in the past.
		if tsMs <= recvMs {
			tsMs += lighterFundingIntervalSecs * 1000
		}
		nextFundPtr = uint64Ptr(tsMs)
	}

	// Lighter current_funding_rate / funding_rate is reported in percentage (e.g. "0.0012" = 0.0012% = 0.12 bps/h).
	fundingDecimal := fundingRate / 100.0

	mid := marketID
	return &protocol.MarketStatsEvent{
		Type:                "market_stats",
		Venue:               "lighter",
		Symbol:              sym,
		MarketID:            &mid,
		MarkPrice:           formatPositiveDecimalOpt(markPx, okMark),
		OraclePrice:         formatPositiveDecimalOpt(oraclePx, okOracle),
		IndexPrice:          formatPositiveDecimalOpt(indexPx, okIndex),
		FundingRate:         formatDecimalOpt(fundingDecimal, okFund),
		FundingIntervalSecs: lighterFundingIntervalSecs,
		FundingHourlyBps:    computeHourlyFundingBps(fundingDecimal, okFund, lighterFundingIntervalSecs),
		NextFundingMs:       nextFundPtr,
		OpenInterest:        formatPositiveDecimalOpt(oi, okOI),
		RecvMs:              recvMs,
		Seq:                 seq,
	}, true
}

// RunLighterFeed preserves the original signature for legacy QFEX+Lighter configs.
func RunLighterFeed(
	ctx context.Context,
	restDetailsURL string,
	wsURL string,
	symbols []string,
	fallbacks map[string]uint64,
	store *orderbook.Store,
	pub publisher.Publisher,
) {
	RunLighterFeedWithOptions(ctx, LighterOptions{
		RestDetailsURL: restDetailsURL,
		WSURL:          wsURL,
		Symbols:        symbols,
		Fallbacks:      fallbacks,
		DepthLevels:    5,
		EmitLegacy:     true,
	}, store, pub)
}

// RunLighterFeedWithOptions connects to Lighter mainnet WS, resolves market IDs dynamically,
// maintains nonce-checked L2 orderbooks, subscribes to market_stats (mark/index/funding),
// heals silent channels, and publishes normalized book_update + market_stats (+ optional legacy lighter_book).
func RunLighterFeedWithOptions(
	ctx context.Context,
	opts LighterOptions,
	store *orderbook.Store,
	pub publisher.Publisher,
) {
	if opts.DepthLevels <= 0 {
		opts.DepthLevels = 10
	}
	httpClient := &http.Client{Timeout: defaultHTTPTimeout}
	dialer := websocket.Dialer{HandshakeTimeout: defaultDialTimeout}
	backoff := 500 * time.Millisecond

	for {
		if ctx.Err() != nil {
			return
		}

		idToSymbol := fetchLighterMarketMap(ctx, httpClient, opts.RestDetailsURL, opts.Symbols, opts.SymbolMap, opts.Fallbacks)
		if len(idToSymbol) == 0 {
			slog.Warn("no active Lighter markets matched", "symbols", opts.Symbols, "backoff", backoff)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			backoff = min(backoff*2, 15*time.Second)
			continue
		}

		store.ResetAll()
		_ = pub.Publish(protocol.FeedStatusEvent{
			Type:      "feed_status",
			Venue:     "lighter",
			Connected: false,
			WsRecvMs:  nowMs(),
			Reason:    "connecting",
		})

		slog.Info("connecting Lighter WS", "url", opts.WSURL, "markets", idToSymbol)
		conn, _, err := dialer.DialContext(ctx, opts.WSURL, nil)
		if err != nil {
			slog.Warn("Lighter WS dial failed", "err", err, "backoff", backoff)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			backoff = min(backoff*2, 15*time.Second)
			continue
		}

		backoff = 500 * time.Millisecond
		subOK := true
		for mid := range idToSymbol {
			if err := conn.WriteJSON(map[string]any{
				"type":    "subscribe",
				"channel": fmt.Sprintf("order_book/%d", mid),
			}); err != nil {
				slog.Warn("Lighter WS order_book subscribe failed", "market_id", mid, "err", err)
				subOK = false
				break
			}
			if err := conn.WriteJSON(map[string]any{
				"type":    "subscribe",
				"channel": fmt.Sprintf("market_stats/%d", mid),
			}); err != nil {
				slog.Warn("Lighter WS market_stats subscribe failed", "market_id", mid, "err", err)
				subOK = false
				break
			}
		}
		if !subOK {
			_ = conn.Close()
			continue
		}

		_ = pub.Publish(protocol.FeedStatusEvent{
			Type:      "feed_status",
			Venue:     "lighter",
			Connected: true,
			WsRecvMs:  nowMs(),
			Reason:    "connected",
		})
		slog.Info("Lighter WS subscribed (order_book + market_stats)", "markets", idToSymbol)

		err = serveLighterConn(ctx, conn, idToSymbol, opts, store, pub)
		_ = conn.Close()
		store.ResetAll()
		_ = pub.Publish(protocol.FeedStatusEvent{
			Type:      "feed_status",
			Venue:     "lighter",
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

func fetchLighterMarketMap(
	ctx context.Context,
	client *http.Client,
	url string,
	symbols []string,
	symbolMap map[string]string,
	fallbacks map[string]uint64,
) map[uint64]string {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err == nil {
		req.Header.Set("User-Agent", "fhft-go-marketdata/0.2")
		if resp, err := client.Do(req); err == nil {
			defer resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				var raw json.RawMessage
				if err := json.NewDecoder(resp.Body).Decode(&raw); err == nil {
					return ResolveLighterMarketIDsWithMap(raw, symbols, symbolMap, fallbacks)
				}
			}
		}
	}
	out := make(map[uint64]string, len(fallbacks))
	for sym, mid := range fallbacks {
		if mid > 0 {
			out[mid] = sym
		}
	}
	return out
}

func serveLighterConn(
	ctx context.Context,
	conn *websocket.Conn,
	idToSymbol map[uint64]string,
	opts LighterOptions,
	store *orderbook.Store,
	pub publisher.Publisher,
) error {
	connCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var writeMu sync.Mutex
	writeJSON := func(v any) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		return conn.WriteJSON(v)
	}

	resubscribe := func(marketID uint64, sym, reason string) error {
		slog.Warn("Lighter resubscribing channel", "market_id", marketID, "symbol", sym, "reason", reason)
		store.ResetSymbol(sym)
		_ = pub.Publish(protocol.FeedStatusEvent{
			Type:      "feed_status",
			Venue:     "lighter",
			Connected: true,
			WsRecvMs:  nowMs(),
			Symbol:    sym,
			Reason:    reason,
		})
		ch := fmt.Sprintf("order_book/%d", marketID)
		_ = writeJSON(map[string]any{"type": "unsubscribe", "channel": ch})
		return writeJSON(map[string]any{"type": "subscribe", "channel": ch})
	}

	connectedMs := nowMs()
	lastResub := make(map[uint64]uint64)
	_ = conn.SetReadDeadline(time.Now().Add(lighterIdleTimeout))
	conn.SetPongHandler(func(string) error {
		_ = conn.SetReadDeadline(time.Now().Add(lighterIdleTimeout))
		return nil
	})

	errCh := make(chan error, 1)
	go func() {
		pingTicker := time.NewTicker(lighterAppPingInterval)
		defer pingTicker.Stop()
		healthTicker := time.NewTicker(lighterHealthCheckInterval)
		defer healthTicker.Stop()
		rotateTimer := time.NewTimer(lighterRotateDuration)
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
				if err := writeJSON(map[string]any{"type": "ping"}); err != nil {
					_ = conn.Close()
					errCh <- fmt.Errorf("app_ping:%w", err)
					return
				}
			case <-healthTicker.C:
				now := nowMs()
				stale := store.StaleOrUninitialized(idToSymbol, now, connectedMs, lighterUninitGraceMs, lighterSilentChannelMs)
				for _, ch := range stale {
					if prev, ok := lastResub[ch.MarketID]; ok && now-prev < lighterResubCooldownMs {
						continue
					}
					lastResub[ch.MarketID] = now
					if err := resubscribe(ch.MarketID, ch.Symbol, ch.Reason); err != nil {
						_ = conn.Close()
						errCh <- fmt.Errorf("resub:%w", err)
						return
					}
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
		_ = conn.SetReadDeadline(time.Now().Add(lighterIdleTimeout))
		if msgType != websocket.TextMessage {
			continue
		}

		recv := nowMs()
		var root map[string]any
		if err := json.Unmarshal(data, &root); err != nil {
			continue
		}
		mType, _ := root["type"].(string)
		if mType == "ping" {
			_ = writeJSON(map[string]any{"type": "pong"})
			_ = pub.Publish(protocol.FeedStatusEvent{
				Type:      "feed_status",
				Venue:     "lighter",
				Connected: true,
				WsRecvMs:  recv,
				Reason:    "heartbeat",
			})
			continue
		}
		if mType == "pong" {
			_ = pub.Publish(protocol.FeedStatusEvent{
				Type:      "feed_status",
				Venue:     "lighter",
				Connected: true,
				WsRecvMs:  recv,
				Reason:    "heartbeat",
			})
			continue
		}

		chStr, _ := root["channel"].(string)
		kind, marketID, okID := parseLighterChannelID(chStr)
		if !okID {
			continue
		}
		sym, okSym := idToSymbol[marketID]
		if !okSym {
			continue
		}

		if kind == "market_stats" {
			statsObj, okStats := root["market_stats"].(map[string]any)
			if !okStats {
				continue
			}
			if ev, ok := ParseLighterMarketStats(sym, marketID, statsObj, recv, pub.NextSeq()); ok {
				_ = pub.Publish(ev)
			}
			continue
		}

		ob, okOb := root["order_book"].(map[string]any)
		if !okOb {
			continue
		}

		bids := parseLighterLevels(ob["bids"])
		asks := parseLighterLevels(ob["asks"])
		nonce := parseInt64Ptr(ob["nonce"])
		beginNonce := parseInt64Ptr(ob["begin_nonce"])

		needResub := false
		invalidBook := false
		var unifiedEv *protocol.BookUpdateEvent
		var legacyEv *protocol.LighterBookEvent
		store.WithBook(sym, func(b *orderbook.LocalBook) {
			var applied bool
			if strings.HasPrefix(mType, "subscribed") {
				applied = b.ApplySnapshot(bids, asks, nonce, recv)
			} else if strings.HasPrefix(mType, "update") {
				applied = b.ApplyDelta(bids, asks, beginNonce, nonce, recv)
				if !applied {
					needResub = true
				}
			}
			if !applied {
				return
			}
			midCopy := marketID
			ev, ok := buildBookUpdateEvent("lighter", sym, "", &midCopy, b, opts.DepthLevels, nonce, nil, nil, recv, pub)
			if !ok {
				invalidBook = true
				return
			}
			unifiedEv = ev
			if opts.EmitLegacy {
				legacyEv = &protocol.LighterBookEvent{
					Type:        "lighter_book",
					Symbol:      sym,
					MarketID:    marketID,
					BestBid:     ev.BestBid,
					BestBidQty:  ev.BestBidQty,
					BestAsk:     ev.BestAsk,
					BestAskQty:  ev.BestAskQty,
					Mid:         ev.Mid,
					SpreadBps:   ev.SpreadBps,
					Bids:        ev.Bids,
					Asks:        ev.Asks,
					DepthLevels: ev.DepthLevels,
					Ret50msBps:  ev.Ret50msBps,
					Ret150msBps: ev.Ret150msBps,
					Ret500msBps: ev.Ret500msBps,
					Nonce:       nonce,
					RecvMs:      recv,
					WsRecvMs:    recv,
					Seq:         pub.NextSeq(),
				}
			}
		})

		if needResub {
			if err := resubscribe(marketID, sym, "nonce_gap_resub"); err != nil {
				return fmt.Errorf("nonce_gap_resub:%w", err)
			}
			continue
		}
		if invalidBook {
			_ = pub.Publish(protocol.FeedStatusEvent{
				Type:      "feed_status",
				Venue:     "lighter",
				Connected: true,
				WsRecvMs:  recv,
				Symbol:    sym,
				Reason:    "book_invalid",
			})
		} else {
			if unifiedEv != nil {
				_ = pub.Publish(unifiedEv)
			}
			if legacyEv != nil {
				_ = pub.Publish(legacyEv)
			}
		}
	}
}
