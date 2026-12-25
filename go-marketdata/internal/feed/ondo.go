package feed

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/lavinzco/fhft/go-marketdata/internal/orderbook"
	"github.com/lavinzco/fhft/go-marketdata/internal/protocol"
	"github.com/lavinzco/fhft/go-marketdata/internal/publisher"
)

const (
	ondoPingInterval        = 15 * time.Second
	ondoIdleTimeout         = 40 * time.Second
	ondoFundingIntervalSecs = 3600
)

// OndoOptions configures Ondo Perps WS (depthBooksPerps + markPricesPerps + fundingRatesPerps)
// and optional REST /v1/markets metadata/stats polling.
type OndoOptions struct {
	WSURL         string
	RestURL       string
	Symbols       []string
	SymbolMap     map[string]string
	DepthLevels   int
	StatsPollSecs int
}

func defaultOndoVenueSymbol(canonical string) string {
	s := strings.ToUpper(strings.TrimSpace(canonical))
	if strings.HasSuffix(s, ".P") {
		return s
	}
	if strings.HasSuffix(s, "-USD") {
		return s + ".P"
	}
	if strings.HasSuffix(s, "-PERP") {
		return strings.TrimSuffix(s, "-PERP") + "-USD.P"
	}
	return s + "-USD.P"
}

func parseOndoLevels(raw any) []orderbook.Level {
	arr, ok := raw.([]any)
	if !ok {
		return nil
	}
	out := make([]orderbook.Level, 0, len(arr))
	for _, item := range arr {
		switch v := item.(type) {
		case []any:
			if len(v) >= 2 {
				px, okP := parseFloat(v[0])
				sz, okS := parseFloat(v[1])
				if okP && okS && px > 0 {
					out = append(out, orderbook.Level{Price: px, Size: sz})
				}
			}
		case map[string]any:
			px, okP := firstFloat(v, "price", "px", "p")
			sz, okS := firstFloat(v, "size", "quantity", "sz", "q", "amount")
			if okP && okS && px > 0 {
				out = append(out, orderbook.Level{Price: px, Size: sz})
			}
		}
	}
	return out
}

// ParseOndoDepthBook parses an Ondo Perps depthBooksPerps frame.
func ParseOndoDepthBook(root map[string]any) (venueSym string, isSnap bool, bids, asks []orderbook.Level, seq *int64, exTsMs *uint64, ok bool) {
	ch := firstString(root, "channel")
	if ch != "depthBooksPerps" {
		return "", false, nil, nil, nil, nil, false
	}
	data := root
	if d, exists := root["data"].(map[string]any); exists {
		data = d
	} else if r, exists := root["result"].(map[string]any); exists {
		data = r
	}

	venueSym = strings.ToUpper(firstString(data, "market", "symbol"))
	if venueSym == "" {
		venueSym = strings.ToUpper(firstString(root, "market", "symbol"))
	}
	if venueSym == "" {
		return "", false, nil, nil, nil, nil, false
	}

	mType := strings.ToLower(firstString(root, "type", "action", "event"))
	dataType := strings.ToLower(firstString(data, "type", "action", "event"))
	isSnap = mType == "snapshot" || mType == "subscribed" || dataType == "snapshot" || mType == ""

	bids = parseOndoLevels(data["bids"])
	asks = parseOndoLevels(data["asks"])
	if len(bids) == 0 && len(asks) == 0 {
		if _, hasB := data["bids"]; !hasB {
			if _, hasA := data["asks"]; !hasA {
				return "", false, nil, nil, nil, nil, false
			}
		}
	}

	seq = parseInt64Ptr(data["sequence"])
	if seq == nil {
		seq = parseInt64Ptr(data["seq"])
	}
	if ts, okTs := firstUint64(data, "timestamp", "time", "ts"); okTs && ts > 0 {
		exTsMs = uint64Ptr(normalizeTsMs(ts))
	}
	return venueSym, isSnap, bids, asks, seq, exTsMs, true
}

// ParseOndoStats parses Ondo Perps markPricesPerps or fundingRatesPerps payloads into MarketStatsEvent.
func ParseOndoStats(root map[string]any, venueToCanonical map[string]string, recvMs, seq uint64) (*protocol.MarketStatsEvent, bool) {
	ch := firstString(root, "channel")
	if ch != "markPricesPerps" && ch != "fundingRatesPerps" {
		return nil, false
	}
	data := root
	if d, exists := root["data"].(map[string]any); exists {
		data = d
	} else if r, exists := root["result"].(map[string]any); exists {
		data = r
	}

	vs := strings.ToUpper(firstString(data, "market", "symbol"))
	if vs == "" {
		vs = strings.ToUpper(firstString(root, "market", "symbol"))
	}
	canon, ok := venueToCanonical[vs]
	if !ok {
		return nil, false
	}

	markPx, okMark := firstFloat(data, "markPrice", "mark_price", "price")
	oraclePx, okOracle := firstFloat(data, "oraclePrice", "oracle_price", "indexPrice", "index_price")
	fundRate, okFund := firstFloat(data, "fundingRate", "funding_rate", "rate")
	oi, okOI := firstFloat(data, "openInterest", "open_interest")
	if !okMark && !okOracle && !okFund && !okOI {
		return nil, false
	}

	intervalSecs := uint64(ondoFundingIntervalSecs)
	if iv, okIv := firstUint64(data, "fundingIntervalSeconds", "funding_interval_secs", "intervalSeconds"); okIv && iv > 0 {
		intervalSecs = iv
	}
	var nextFund *uint64
	if nft, okNft := firstUint64(data, "nextFundingTime", "next_funding_time", "nextFundingTimestamp"); okNft && nft > 0 {
		nextFund = uint64Ptr(normalizeTsMs(nft))
	}
	var exTsPtr *uint64
	if ts, okTs := firstUint64(data, "timestamp", "time", "ts"); okTs && ts > 0 {
		exTsPtr = uint64Ptr(normalizeTsMs(ts))
	}

	return &protocol.MarketStatsEvent{
		Type:                "market_stats",
		Venue:               "ondo",
		Symbol:              canon,
		VenueSymbol:         vs,
		MarkPrice:           formatPositiveDecimalOpt(markPx, okMark),
		OraclePrice:         formatPositiveDecimalOpt(oraclePx, okOracle),
		IndexPrice:          formatPositiveDecimalOpt(oraclePx, okOracle),
		FundingRate:         formatDecimalOpt(fundRate, okFund),
		FundingIntervalSecs: intervalSecs,
		FundingHourlyBps:    computeHourlyFundingBps(fundRate, okFund, intervalSecs),
		NextFundingMs:       nextFund,
		OpenInterest:        formatPositiveDecimalOpt(oi, okOI),
		ExchangeTsMs:        exTsPtr,
		RecvMs:              recvMs,
		Seq:                 seq,
	}, true
}

func extractOndoPerpsMarkets(raw any) []any {
	switch v := raw.(type) {
	case []any:
		return v
	case map[string]any:
		// Actual Ondo Perps /v1/markets shape: {"success":true,"result":{"perps":{"tradingPairs":[...]}}}
		if res, ok := v["result"].(map[string]any); ok {
			if perps, ok := res["perps"].(map[string]any); ok {
				if pairs, ok := perps["tradingPairs"].([]any); ok {
					return pairs
				}
				if mkts, ok := perps["markets"].([]any); ok {
					return mkts
				}
			}
			if pairs, ok := res["tradingPairs"].([]any); ok {
				return pairs
			}
		}
		for _, k := range []string{"markets", "result", "data"} {
			if arr, ok := v[k].([]any); ok {
				return arr
			}
		}
	}
	return nil
}

func discoverOndoMarkets(
	ctx context.Context,
	client *http.Client,
	restURL string,
	symbols []string,
	symbolMap map[string]string,
) (map[string]string, []string) {
	url := strings.TrimRight(restURL, "/") + "/v1/markets"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, nil
	}
	req.Header.Set("accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return nil, nil
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, nil
	}
	var raw any
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		return nil, nil
	}
	rows := extractOndoPerpsMarkets(raw)
	// Map exact market & base -> actual active Ondo perp market symbol (preserving exact case)
	available := make(map[string]string, len(rows)*2)
	for _, item := range rows {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		if disabled, okD := parseBool(m["disabled"]); okD && disabled {
			continue
		}
		vs := firstString(m, "market", "symbol", "name")
		if vs == "" {
			continue
		}
		vsUpper := strings.ToUpper(vs)
		available[vsUpper] = vs
		base := ""
		if pairObj, okP := m["pair"].(map[string]any); okP {
			base = strings.ToUpper(firstString(pairObj, "base"))
		}
		if base == "" {
			base = strings.Split(strings.Split(vsUpper, "-")[0], "/")[0]
		}
		baseClean := strings.TrimSuffix(base, "ON")
		if base != "" {
			if _, exists := available[base]; !exists {
				available[base] = vs
			}
		}
		if baseClean != "" {
			if _, exists := available[baseClean]; !exists {
				available[baseClean] = vs
			}
		}
	}
	out := make(map[string]string, len(symbols))
	rawMarkets := make([]string, 0, len(symbols))
	for _, sym := range symbols {
		mapped := strings.ToUpper(resolveVenueSymbol(sym, symbolMap, defaultOndoVenueSymbol))
		if exact, ok := available[mapped]; ok {
			out[strings.ToUpper(exact)] = sym
			rawMarkets = append(rawMarkets, exact)
			continue
		}
		base := strings.ToUpper(strings.Split(strings.TrimSpace(sym), "-")[0])
		if found, ok := available[base]; ok {
			out[strings.ToUpper(found)] = sym
			rawMarkets = append(rawMarkets, found)
		}
	}
	return out, rawMarkets
}

func fetchOndoRestStats(
	ctx context.Context,
	client *http.Client,
	restURL string,
	venueToCanonical map[string]string,
) []*protocol.MarketStatsEvent {
	url := strings.TrimRight(restURL, "/") + "/v1/markets"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil
	}
	req.Header.Set("accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil
	}
	var raw any
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		return nil
	}

	rows := extractOndoPerpsMarkets(raw)

	recv := nowMs()
	var out []*protocol.MarketStatsEvent
	for _, item := range rows {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		vs := strings.ToUpper(firstString(m, "market", "symbol", "name"))
		canon, matched := venueToCanonical[vs]
		if !matched {
			continue
		}
		markPx, okMark := firstFloat(m, "markPrice", "mark_price")
		oraclePx, okOracle := firstFloat(m, "oraclePrice", "oracle_price", "indexPrice", "index_price")
		fundRate, okFund := firstFloat(m, "fundingRate", "funding_rate")
		oi, okOI := firstFloat(m, "openInterest", "open_interest")
		if !okMark && !okOracle && !okFund && !okOI {
			continue
		}
		out = append(out, &protocol.MarketStatsEvent{
			Type:                "market_stats",
			Venue:               "ondo",
			Symbol:              canon,
			VenueSymbol:         vs,
			MarkPrice:           formatPositiveDecimalOpt(markPx, okMark),
			OraclePrice:         formatPositiveDecimalOpt(oraclePx, okOracle),
			IndexPrice:          formatPositiveDecimalOpt(oraclePx, okOracle),
			FundingRate:         formatDecimalOpt(fundRate, okFund),
			FundingIntervalSecs: ondoFundingIntervalSecs,
			FundingHourlyBps:    computeHourlyFundingBps(fundRate, okFund, ondoFundingIntervalSecs),
			OpenInterest:        formatPositiveDecimalOpt(oi, okOI),
			RecvMs:              recv,
		})
	}
	return out
}

// RunOndoFeed connects to Ondo Perps WS (depthBooksPerps + markPricesPerps + fundingRatesPerps)
// and publishes normalized book_update + market_stats events.
func RunOndoFeed(
	ctx context.Context,
	opts OndoOptions,
	store *orderbook.Store,
	pub publisher.Publisher,
) {
	if opts.DepthLevels <= 0 {
		opts.DepthLevels = 10
	}
	if opts.StatsPollSecs <= 0 {
		opts.StatsPollSecs = 15
	}
	httpClient := &http.Client{Timeout: defaultHTTPTimeout}
	dialer := websocket.Dialer{HandshakeTimeout: defaultDialTimeout}
	backoff := 500 * time.Millisecond

	venueToCanonical := make(map[string]string, len(opts.Symbols))
	markets := make([]string, 0, len(opts.Symbols))
	for _, sym := range opts.Symbols {
		vs := strings.ToUpper(resolveVenueSymbol(sym, opts.SymbolMap, defaultOndoVenueSymbol))
		venueToCanonical[vs] = sym
		markets = append(markets, vs)
	}

	// Dynamically resolve actual Ondo Perps market names from REST /v1/markets when available.
	if discovered, rawMkts := discoverOndoMarkets(ctx, httpClient, opts.RestURL, opts.Symbols, opts.SymbolMap); len(discovered) > 0 {
		venueToCanonical = discovered
		markets = rawMkts
		slog.Info("Ondo Perps discovered active markets from REST", "markets", rawMkts)
	}

	for {
		if ctx.Err() != nil {
			return
		}
		store.ResetAll()
		_ = pub.Publish(protocol.FeedStatusEvent{
			Type:      "feed_status",
			Venue:     "ondo",
			Connected: false,
			WsRecvMs:  nowMs(),
			Reason:    "connecting",
		})

		slog.Info("connecting Ondo Perps WS", "url", opts.WSURL, "markets", markets)
		conn, _, err := dialer.DialContext(ctx, opts.WSURL, nil)
		if err != nil {
			slog.Warn("Ondo Perps WS dial failed", "err", err, "backoff", backoff)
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
		for _, ch := range []string{"depthBooksPerps", "markPricesPerps", "fundingRatesPerps"} {
			if err := conn.WriteJSON(map[string]any{
				"op":      "subscribe",
				"channel": ch,
				"markets": markets,
			}); err != nil {
				slog.Warn("Ondo Perps WS subscribe failed", "channel", ch, "err", err)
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
			Venue:     "ondo",
			Connected: true,
			WsRecvMs:  nowMs(),
			Reason:    "connected",
		})
		slog.Info("Ondo Perps WS subscribed (depthBooksPerps + markPricesPerps + fundingRatesPerps)", "markets", markets)

		err = serveOndoConn(ctx, conn, httpClient, opts, venueToCanonical, store, pub)
		_ = conn.Close()
		store.ResetAll()
		_ = pub.Publish(protocol.FeedStatusEvent{
			Type:      "feed_status",
			Venue:     "ondo",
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

func serveOndoConn(
	ctx context.Context,
	conn *websocket.Conn,
	httpClient *http.Client,
	opts OndoOptions,
	venueToCanonical map[string]string,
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

	_ = conn.SetReadDeadline(time.Now().Add(ondoIdleTimeout))
	conn.SetPongHandler(func(string) error {
		_ = conn.SetReadDeadline(time.Now().Add(ondoIdleTimeout))
		return nil
	})

	errCh := make(chan error, 1)
	go func() {
		pingTicker := time.NewTicker(ondoPingInterval)
		defer pingTicker.Stop()
		statsTicker := time.NewTicker(time.Duration(opts.StatsPollSecs) * time.Second)
		defer statsTicker.Stop()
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
				if err := writeJSON(map[string]any{"op": "ping"}); err != nil {
					_ = conn.Close()
					errCh <- fmt.Errorf("app_ping:%w", err)
					return
				}
			case <-statsTicker.C:
				for _, st := range fetchOndoRestStats(connCtx, httpClient, opts.RestURL, venueToCanonical) {
					st.Seq = pub.NextSeq()
					_ = pub.Publish(st)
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
		_ = conn.SetReadDeadline(time.Now().Add(ondoIdleTimeout))
		if msgType != websocket.TextMessage {
			continue
		}

		recv := nowMs()
		var root map[string]any
		if err := json.Unmarshal(data, &root); err != nil {
			continue
		}

		mType := strings.ToLower(firstString(root, "type", "op"))
		if mType == "ping" {
			_ = writeJSON(map[string]any{"op": "pong"})
			continue
		}
		if mType == "pong" {
			_ = pub.Publish(protocol.FeedStatusEvent{
				Type:      "feed_status",
				Venue:     "ondo",
				Connected: true,
				WsRecvMs:  recv,
				Reason:    "heartbeat",
			})
			continue
		}

		if statsEv, ok := ParseOndoStats(root, venueToCanonical, recv, pub.NextSeq()); ok {
			_ = pub.Publish(statsEv)
			continue
		}

		vs, isSnap, bids, asks, seqPtr, exTsPtr, ok := ParseOndoDepthBook(root)
		if !ok {
			slog.Debug("Ondo Perps unhandled WS frame", "raw", string(data))
			continue
		}
		canon, exists := venueToCanonical[vs]
		if !exists {
			continue
		}

		var ev *protocol.BookUpdateEvent
		invalidBook := false
		store.WithBook(canon, func(b *orderbook.LocalBook) {
			if isSnap {
				b.ApplySnapshot(bids, asks, nil, recv)
			} else if !b.ApplyDelta(bids, asks, nil, nil, recv) {
				return
			}
			if built, ok := buildBookUpdateEvent("ondo", canon, vs, nil, b, opts.DepthLevels, seqPtr, exTsPtr, nil, recv, pub); ok {
				ev = built
			} else {
				invalidBook = true
			}
		})

		if invalidBook {
			_ = pub.Publish(protocol.FeedStatusEvent{
				Type:      "feed_status",
				Venue:     "ondo",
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
