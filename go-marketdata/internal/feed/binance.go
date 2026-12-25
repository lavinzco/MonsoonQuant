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
	binancePingInterval        = 15 * time.Second
	binanceIdleTimeout         = 45 * time.Second
	binanceDefaultFundingSecs  = 8 * 3600
	binanceSnapshotDepthLimit  = 1000
	binanceMaxBufferedEvents   = 256
)

// BinanceOptions configures Binance USD-M Futures L2 depth + markPrice/funding feed.
type BinanceOptions struct {
	WSURL       string
	RestURL     string
	Symbols     []string
	SymbolMap   map[string]string
	DepthLevels int
}

type binanceDepthDelta struct {
	FirstU int64
	FinalU int64
	PrevU  int64
	ExTsMs uint64
	Bids   []orderbook.Level
	Asks   []orderbook.Level
}

func defaultBinanceVenueSymbol(canonical string) string {
	s := strings.ToUpper(strings.TrimSpace(canonical))
	s = strings.TrimSuffix(s, "-PERP")
	if base, ok := strings.CutSuffix(s, "-USD"); ok {
		return base + "USDT"
	}
	if base, ok := strings.CutSuffix(s, "-USDT"); ok {
		return base + "USDT"
	}
	if !strings.HasSuffix(s, "USDT") && !strings.HasSuffix(s, "USDC") {
		return s + "USDT"
	}
	return s
}

func parseBinanceLevels(raw any) []orderbook.Level {
	arr, ok := raw.([]any)
	if !ok {
		return nil
	}
	out := make([]orderbook.Level, 0, len(arr))
	for _, item := range arr {
		pair, ok := item.([]any)
		if !ok || len(pair) < 2 {
			continue
		}
		px, okP := parseFloat(pair[0])
		sz, okS := parseFloat(pair[1])
		if okP && okS && px > 0 {
			out = append(out, orderbook.Level{Price: px, Size: sz})
		}
	}
	return out
}

// ParseBinanceMarkPrice parses a Binance Futures @markPrice@1s data payload into MarketStatsEvent.
func ParseBinanceMarkPrice(canonicalSym, venueSym string, data map[string]any, intervalSecs uint64, recvMs, seq uint64) (*protocol.MarketStatsEvent, bool) {
	if len(data) == 0 {
		return nil, false
	}
	if intervalSecs == 0 {
		intervalSecs = binanceDefaultFundingSecs
	}
	markPx, okMark := firstFloat(data, "p")
	indexPx, okIndex := firstFloat(data, "i")
	fundingRate, okFund := firstFloat(data, "r")
	if !okMark && !okIndex && !okFund {
		return nil, false
	}
	var nextFundPtr *uint64
	if t, okT := firstUint64(data, "T"); okT && t > 0 {
		nextFundPtr = uint64Ptr(normalizeTsMs(t))
	}
	var exTsPtr *uint64
	if e, okE := firstUint64(data, "E"); okE && e > 0 {
		exTsPtr = uint64Ptr(normalizeTsMs(e))
	}

	return &protocol.MarketStatsEvent{
		Type:                "market_stats",
		Venue:               "binance",
		Symbol:              canonicalSym,
		VenueSymbol:         venueSym,
		MarkPrice:           formatPositiveDecimalOpt(markPx, okMark),
		OraclePrice:         formatPositiveDecimalOpt(indexPx, okIndex),
		IndexPrice:          formatPositiveDecimalOpt(indexPx, okIndex),
		FundingRate:         formatDecimalOpt(fundingRate, okFund),
		FundingIntervalSecs: intervalSecs,
		FundingHourlyBps:    computeHourlyFundingBps(fundingRate, okFund, intervalSecs),
		NextFundingMs:       nextFundPtr,
		ExchangeTsMs:        exTsPtr,
		RecvMs:              recvMs,
		Seq:                 seq,
	}, true
}

// ParseBinanceDepthUpdate extracts a Binance Futures depthUpdate event.
func ParseBinanceDepthUpdate(data map[string]any) (venueSym string, delta binanceDepthDelta, ok bool) {
	venueSym = strings.ToUpper(firstString(data, "s"))
	if venueSym == "" {
		return "", delta, false
	}
	firstU := parseInt64Ptr(data["U"])
	finalU := parseInt64Ptr(data["u"])
	if firstU == nil || finalU == nil {
		return "", delta, false
	}
	var prevU int64
	if p := parseInt64Ptr(data["pu"]); p != nil {
		prevU = *p
	}
	exTs, _ := firstUint64(data, "E", "T")
	delta = binanceDepthDelta{
		FirstU: *firstU,
		FinalU: *finalU,
		PrevU:  prevU,
		ExTsMs: normalizeTsMs(exTs),
		Bids:   parseBinanceLevels(data["b"]),
		Asks:   parseBinanceLevels(data["a"]),
	}
	return venueSym, delta, true
}

func fetchBinanceFundingIntervals(ctx context.Context, client *http.Client, restURL string) map[string]uint64 {
	out := make(map[string]uint64)
	url := strings.TrimRight(restURL, "/") + "/fapi/v1/fundingInfo"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return out
	}
	resp, err := client.Do(req)
	if err != nil {
		return out
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return out
	}
	var rows []struct {
		Symbol               string `json:"symbol"`
		FundingIntervalHours uint64 `json:"fundingIntervalHours"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&rows); err != nil {
		return out
	}
	for _, r := range rows {
		if r.Symbol != "" && r.FundingIntervalHours > 0 {
			out[strings.ToUpper(r.Symbol)] = r.FundingIntervalHours * 3600
		}
	}
	return out
}

func fetchBinanceDepthSnapshot(ctx context.Context, client *http.Client, restURL, venueSym string) (int64, []orderbook.Level, []orderbook.Level, error) {
	url := fmt.Sprintf("%s/fapi/v1/depth?symbol=%s&limit=%d", strings.TrimRight(restURL, "/"), venueSym, binanceSnapshotDepthLimit)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, nil, nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, nil, nil, fmt.Errorf("binance depth snapshot HTTP %d", resp.StatusCode)
	}
	var payload struct {
		LastUpdateID int64 `json:"lastUpdateId"`
		Bids         []any `json:"bids"`
		Asks         []any `json:"asks"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return 0, nil, nil, err
	}
	return payload.LastUpdateID, parseBinanceLevels(payload.Bids), parseBinanceLevels(payload.Asks), nil
}

// RunBinanceFeed connects to Binance USD-M Futures combined stream (@depth@100ms + @markPrice@1s),
// synchronizes local L2 books with REST /fapi/v1/depth snapshots, and publishes book_update + market_stats.
func RunBinanceFeed(
	ctx context.Context,
	opts BinanceOptions,
	store *orderbook.Store,
	pub publisher.Publisher,
) {
	if opts.DepthLevels <= 0 {
		opts.DepthLevels = 10
	}
	httpClient := &http.Client{Timeout: defaultHTTPTimeout}
	dialer := websocket.Dialer{HandshakeTimeout: defaultDialTimeout}
	backoff := 500 * time.Millisecond

	venueToCanonical := make(map[string]string, len(opts.Symbols))
	depthStreams := make([]string, 0, len(opts.Symbols))
	markStreams := make([]string, 0, len(opts.Symbols))
	for _, sym := range opts.Symbols {
		vs := strings.ToUpper(resolveVenueSymbol(sym, opts.SymbolMap, defaultBinanceVenueSymbol))
		venueToCanonical[vs] = sym
		lower := strings.ToLower(vs)
		depthStreams = append(depthStreams, lower+"@depth@100ms")
		markStreams = append(markStreams, lower+"@markPrice@1s")
	}

	baseWS := strings.TrimRight(opts.WSURL, "/")
	depthWS := baseWS
	if !strings.Contains(depthWS, "streams=") {
		depthWS = depthWS + "?streams=" + strings.Join(depthStreams, "/")
	}
	// Binance Futures routes @markPrice streams through /market/stream.
	markWS := strings.Replace(baseWS, "/stream", "/market/stream", 1)
	if !strings.Contains(markWS, "streams=") {
		markWS = markWS + "?streams=" + strings.Join(markStreams, "/")
	}

	// Launch dedicated companion loop for @markPrice@1s (funding + mark + index price).
	go runBinanceMarkPriceLoop(ctx, httpClient, dialer, markWS, opts.RestURL, venueToCanonical, pub)

	for {
		if ctx.Err() != nil {
			return
		}
		store.ResetAll()
		fundingIntervals := fetchBinanceFundingIntervals(ctx, httpClient, opts.RestURL)

		_ = pub.Publish(protocol.FeedStatusEvent{
			Type:      "feed_status",
			Venue:     "binance",
			Connected: false,
			WsRecvMs:  nowMs(),
			Reason:    "connecting",
		})

		slog.Info("connecting Binance Futures depth WS", "streams", len(depthStreams))
		conn, _, err := dialer.DialContext(ctx, depthWS, nil)
		if err != nil {
			slog.Warn("Binance WS dial failed", "err", err, "backoff", backoff)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			backoff = min(backoff*2, 15*time.Second)
			continue
		}

		backoff = 500 * time.Millisecond
		_ = pub.Publish(protocol.FeedStatusEvent{
			Type:      "feed_status",
			Venue:     "binance",
			Connected: true,
			WsRecvMs:  nowMs(),
			Reason:    "connected",
		})

		err = serveBinanceConn(ctx, conn, httpClient, opts, venueToCanonical, fundingIntervals, store, pub)
		_ = conn.Close()
		store.ResetAll()
		_ = pub.Publish(protocol.FeedStatusEvent{
			Type:      "feed_status",
			Venue:     "binance",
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

func serveBinanceConn(
	ctx context.Context,
	conn *websocket.Conn,
	httpClient *http.Client,
	opts BinanceOptions,
	venueToCanonical map[string]string,
	fundingIntervals map[string]uint64,
	store *orderbook.Store,
	pub publisher.Publisher,
) error {
	connCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var writeMu sync.Mutex
	sendPing := func() error {
		writeMu.Lock()
		defer writeMu.Unlock()
		return conn.WriteControl(websocket.PingMessage, []byte("binance-md"), time.Now().Add(5*time.Second))
	}

	_ = conn.SetReadDeadline(time.Now().Add(binanceIdleTimeout))
	conn.SetPongHandler(func(string) error {
		_ = conn.SetReadDeadline(time.Now().Add(binanceIdleTimeout))
		return nil
	})

	errCh := make(chan error, 1)
	go func() {
		pingTicker := time.NewTicker(binancePingInterval)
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

	type syncState struct {
		mu       sync.Mutex
		syncing  bool
		buffered []binanceDepthDelta
	}
	syncStates := make(map[string]*syncState, len(venueToCanonical))
	for vs := range venueToCanonical {
		syncStates[vs] = &syncState{}
	}

	triggerResync := func(venueSym, canonicalSym string) {
		st := syncStates[venueSym]
		st.mu.Lock()
		if st.syncing {
			st.mu.Unlock()
			return
		}
		st.syncing = true
		st.mu.Unlock()

		go func() {
			lastID, bids, asks, err := fetchBinanceDepthSnapshot(connCtx, httpClient, opts.RestURL, venueSym)
			if err != nil {
				slog.Warn("Binance depth snapshot failed", "symbol", venueSym, "err", err)
				st.mu.Lock()
				st.syncing = false
				st.mu.Unlock()
				return
			}
			recv := nowMs()
			st.mu.Lock()
			pending := st.buffered
			st.buffered = nil
			var ev *protocol.BookUpdateEvent
			store.WithBook(canonicalSym, func(b *orderbook.LocalBook) {
				b.ApplyBinanceSnapshot(lastID, bids, asks, recv)
				for _, d := range pending {
					_, gap := b.ApplyBinanceDelta(d.FirstU, d.FinalU, d.PrevU, d.Bids, d.Asks, recv)
					if gap {
						return
					}
				}
				seq := b.LastUpdateID
				if built, ok := buildBookUpdateEvent("binance", canonicalSym, venueSym, nil, b, opts.DepthLevels, &seq, nil, nil, recv, pub); ok {
					ev = built
				}
			})
			st.syncing = false
			st.mu.Unlock()

			if ev != nil {
				_ = pub.Publish(ev)
			}
		}()
	}

	// Kick off initial REST depth snapshots for all subscribed symbols.
	for vs, canon := range venueToCanonical {
		triggerResync(vs, canon)
	}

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
		_ = conn.SetReadDeadline(time.Now().Add(binanceIdleTimeout))
		if msgType != websocket.TextMessage {
			continue
		}

		recv := nowMs()
		var root map[string]any
		if err := json.Unmarshal(data, &root); err != nil {
			continue
		}
		payload := root
		if inner, ok := root["data"].(map[string]any); ok {
			payload = inner
		}
		evType, _ := payload["e"].(string)

		switch evType {
		case "markPriceUpdate":
			vs := strings.ToUpper(firstString(payload, "s"))
			canon, ok := venueToCanonical[vs]
			if !ok {
				continue
			}
			interval := fundingIntervals[vs]
			if interval == 0 {
				interval = binanceDefaultFundingSecs
			}
			if ev, ok := ParseBinanceMarkPrice(canon, vs, payload, interval, recv, pub.NextSeq()); ok {
				_ = pub.Publish(ev)
			}

		case "depthUpdate":
			vs, delta, ok := ParseBinanceDepthUpdate(payload)
			if !ok {
				continue
			}
			canon, ok := venueToCanonical[vs]
			if !ok {
				continue
			}
			st := syncStates[vs]
			st.mu.Lock()
			if st.syncing {
				if len(st.buffered) < binanceMaxBufferedEvents {
					st.buffered = append(st.buffered, delta)
				}
				st.mu.Unlock()
				continue
			}
			st.mu.Unlock()

			var ev *protocol.BookUpdateEvent
			var needResync bool
			var invalidBook bool
			store.WithBook(canon, func(b *orderbook.LocalBook) {
				if !b.Initialized {
					needResync = true
					return
				}
				applied, gap := b.ApplyBinanceDelta(delta.FirstU, delta.FinalU, delta.PrevU, delta.Bids, delta.Asks, recv)
				if gap {
					needResync = true
					return
				}
				if !applied {
					return
				}
				seq := b.LastUpdateID
				var exTsPtr *uint64
				if delta.ExTsMs > 0 {
					exTsPtr = uint64Ptr(delta.ExTsMs)
				}
				if built, ok := buildBookUpdateEvent("binance", canon, vs, nil, b, opts.DepthLevels, &seq, exTsPtr, nil, recv, pub); ok {
					ev = built
				} else {
					invalidBook = true
				}
			})

			if needResync {
				_ = pub.Publish(protocol.FeedStatusEvent{
					Type:      "feed_status",
					Venue:     "binance",
					Connected: true,
					WsRecvMs:  recv,
					Symbol:    canon,
					Reason:    "depth_gap_resync",
				})
				triggerResync(vs, canon)
				continue
			}
			if invalidBook {
				_ = pub.Publish(protocol.FeedStatusEvent{
					Type:      "feed_status",
					Venue:     "binance",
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
}

func runBinanceMarkPriceLoop(
	ctx context.Context,
	httpClient *http.Client,
	dialer websocket.Dialer,
	markWS string,
	restURL string,
	venueToCanonical map[string]string,
	pub publisher.Publisher,
) {
	backoff := 500 * time.Millisecond
	for {
		if ctx.Err() != nil {
			return
		}
		intervals := fetchBinanceFundingIntervals(ctx, httpClient, restURL)
		slog.Info("connecting Binance Futures markPrice WS", "url", markWS)
		conn, _, err := dialer.DialContext(ctx, markWS, nil)
		if err != nil {
			slog.Warn("Binance markPrice WS dial failed", "err", err, "backoff", backoff)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			backoff = min(backoff*2, 15*time.Second)
			continue
		}
		backoff = 500 * time.Millisecond
		_ = conn.SetReadDeadline(time.Now().Add(binanceIdleTimeout))
		conn.SetPongHandler(func(string) error {
			_ = conn.SetReadDeadline(time.Now().Add(binanceIdleTimeout))
			return nil
		})

		connCtx, cancel := context.WithCancel(ctx)
		go func() {
			t := time.NewTicker(binancePingInterval)
			defer t.Stop()
			rot := time.NewTimer(defaultRotateDuration)
			defer rot.Stop()
			for {
				select {
				case <-connCtx.Done():
					return
				case <-rot.C:
					_ = conn.Close()
					return
				case <-t.C:
					_ = conn.WriteControl(websocket.PingMessage, []byte("bn-mp"), time.Now().Add(5*time.Second))
				}
			}
		}()

		for {
			msgType, data, err := conn.ReadMessage()
			if err != nil {
				break
			}
			_ = conn.SetReadDeadline(time.Now().Add(binanceIdleTimeout))
			if msgType != websocket.TextMessage {
				continue
			}
			recv := nowMs()
			var root map[string]any
			if err := json.Unmarshal(data, &root); err != nil {
				continue
			}
			payload := root
			if inner, ok := root["data"].(map[string]any); ok {
				payload = inner
			}
			if evType, _ := payload["e"].(string); evType != "markPriceUpdate" {
				continue
			}
			vs := strings.ToUpper(firstString(payload, "s"))
			canon, ok := venueToCanonical[vs]
			if !ok {
				continue
			}
			iv := intervals[vs]
			if iv == 0 {
				iv = binanceDefaultFundingSecs
			}
			if ev, ok := ParseBinanceMarkPrice(canon, vs, payload, iv, recv, pub.NextSeq()); ok {
				_ = pub.Publish(ev)
			}
		}
		cancel()
		_ = conn.Close()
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
