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
	risexPingInterval        = 20 * time.Second
	risexIdleTimeout         = 45 * time.Second
	risexFundingIntervalSecs = 3600
)

// RisexOptions configures RISEx public WS orderbook + REST/WS oracle/funding feed.
type RisexOptions struct {
	WSURL         string
	RestURL       string
	Symbols       []string
	SymbolMap     map[string]string
	Fallbacks     map[string]uint64
	DepthLevels   int
	StatsPollSecs int
}

type risexMarketMeta struct {
	MarketID    uint64
	Canonical   string
	VenueSymbol string
}

func extractRisexBase(m map[string]any) string {
	cfg, _ := m["config"].(map[string]any)
	raw := ""
	if cfg != nil {
		raw = firstString(cfg, "name")
	}
	if raw == "" {
		raw = firstString(m, "display_name", "base_asset_symbol", "underlying", "symbol")
	}
	if raw == "" {
		return ""
	}
	raw = strings.Split(raw, "/")[0]
	raw = strings.Split(raw, "-")[0]
	return strings.ToUpper(strings.TrimSpace(raw))
}

func fetchRisexMarkets(
	ctx context.Context,
	client *http.Client,
	restURL string,
	symbols []string,
	symbolMap map[string]string,
	fallbacks map[string]uint64,
) (map[uint64]risexMarketMeta, []*protocol.MarketStatsEvent) {
	wanted := make(map[string]string, len(symbols)) // upper base -> canonical
	for _, s := range symbols {
		vs := strings.ToUpper(resolveVenueSymbol(s, symbolMap, func(c string) string {
			u := strings.ToUpper(strings.TrimSpace(c))
			u = strings.TrimSuffix(u, "-USD")
			u = strings.TrimSuffix(u, "-PERP")
			return u
		}))
		wanted[vs] = s
	}

	byID := make(map[uint64]risexMarketMeta, len(symbols))
	var stats []*protocol.MarketStatsEvent

	url := strings.TrimRight(restURL, "/") + "/v1/markets"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err == nil {
		req.Header.Set("accept", "application/json")
		if resp, err := client.Do(req); err == nil {
			defer resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				var root map[string]any
				if err := json.NewDecoder(resp.Body).Decode(&root); err == nil {
					dataObj, _ := root["data"].(map[string]any)
					var rawMarkets []any
					if dataObj != nil {
						rawMarkets, _ = dataObj["markets"].([]any)
					} else {
						rawMarkets, _ = root["markets"].([]any)
					}
					recv := nowMs()
					for _, item := range rawMarkets {
						m, ok := item.(map[string]any)
						if !ok {
							continue
						}
						mid, okID := firstUint64(m, "market_id")
						if !okID {
							continue
						}
						base := extractRisexBase(m)
						canon, matched := wanted[base]
						if !matched {
							continue
						}
						disp := firstString(m, "display_name")
						if disp == "" {
							disp = base
						}
						byID[mid] = risexMarketMeta{
							MarketID:    mid,
							Canonical:   canon,
							VenueSymbol: disp,
						}
						if st, ok := ParseRisexMarketStats(canon, disp, mid, m, recv, 0); ok {
							stats = append(stats, st)
						}
					}
				}
			}
		}
	}

	for sym, mid := range fallbacks {
		if mid == 0 {
			continue
		}
		if _, exists := byID[mid]; !exists {
			byID[mid] = risexMarketMeta{
				MarketID:    mid,
				Canonical:   sym,
				VenueSymbol: sym,
			}
		}
	}
	return byID, stats
}

// ParseRisexMarketStats extracts mark/oracle/funding/OI from a RISEx market or stats object.
func ParseRisexMarketStats(canon, venueSym string, marketID uint64, obj map[string]any, recvMs, seq uint64) (*protocol.MarketStatsEvent, bool) {
	markPx, okMark := firstFloat(obj, "mark_price", "markPrice")
	oraclePx, okOracle := firstFloat(obj, "oracle_price", "oraclePrice", "index_price", "indexPrice")
	if !okMark && okOracle {
		markPx, okMark = oraclePx, true
	}
	fundRate, okFund := firstFloat(obj, "funding_rate", "fundingRate", "expected_funding_rate", "expectedFundingRate", "current_funding_rate", "last_funding_rate", "next_funding_rate", "rate")
	oi, okOI := firstFloat(obj, "open_interest", "openInterest")
	if !okMark && !okOracle && !okFund && !okOI {
		return nil, false
	}

	var nextFund *uint64
	if nft, okNft := firstUint64(obj, "next_funding_time", "next_funding_timestamp"); okNft && nft > 0 {
		nextFund = uint64Ptr(normalizeTsMs(nft))
	}
	midCopy := marketID
	return &protocol.MarketStatsEvent{
		Type:                "market_stats",
		Venue:               "risex",
		Symbol:              canon,
		VenueSymbol:         venueSym,
		MarketID:            &midCopy,
		MarkPrice:           formatPositiveDecimalOpt(markPx, okMark),
		OraclePrice:         formatPositiveDecimalOpt(oraclePx, okOracle),
		IndexPrice:          formatPositiveDecimalOpt(oraclePx, okOracle),
		FundingRate:         formatDecimalOpt(fundRate, okFund),
		FundingIntervalSecs: risexFundingIntervalSecs,
		FundingHourlyBps:    computeHourlyFundingBps(fundRate, okFund, risexFundingIntervalSecs),
		NextFundingMs:       nextFund,
		OpenInterest:        formatPositiveDecimalOpt(oi, okOI),
		RecvMs:              recvMs,
		Seq:                 seq,
	}, true
}

func parseRisexLevels(raw any) []orderbook.Level {
	arr, ok := raw.([]any)
	if !ok {
		return nil
	}
	out := make([]orderbook.Level, 0, len(arr))
	for _, item := range arr {
		switch v := item.(type) {
		case map[string]any:
			px, okP := firstFloat(v, "price", "px")
			sz, okS := firstFloat(v, "quantity", "size", "qty")
			if okP && okS && px > 0 {
				out = append(out, orderbook.Level{Price: px, Size: sz})
			}
		case []any:
			if len(v) >= 2 {
				px, okP := parseFloat(v[0])
				sz, okS := parseFloat(v[1])
				if okP && okS && px > 0 {
					out = append(out, orderbook.Level{Price: px, Size: sz})
				}
			}
		}
	}
	return out
}

// RunRisexFeed connects to RISEx WS (orderbook snapshot/delta) and polls REST /v1/markets
// for oracle/mark/funding updates.
func RunRisexFeed(
	ctx context.Context,
	opts RisexOptions,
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

	for {
		if ctx.Err() != nil {
			return
		}
		byID, initStats := fetchRisexMarkets(ctx, httpClient, opts.RestURL, opts.Symbols, opts.SymbolMap, opts.Fallbacks)
		if len(byID) == 0 {
			slog.Warn("RISEx REST /v1/markets matched no target symbols", "symbols", opts.Symbols, "backoff", backoff)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			backoff = min(backoff*2, 15*time.Second)
			continue
		}
		for _, st := range initStats {
			st.Seq = pub.NextSeq()
			_ = pub.Publish(st)
		}

		marketIDs := make([]uint64, 0, len(byID))
		for mid := range byID {
			marketIDs = append(marketIDs, mid)
		}

		store.ResetAll()
		_ = pub.Publish(protocol.FeedStatusEvent{
			Type:      "feed_status",
			Venue:     "risex",
			Connected: false,
			WsRecvMs:  nowMs(),
			Reason:    "connecting",
		})

		slog.Info("connecting RISEx WS", "url", opts.WSURL, "market_ids", marketIDs)
		conn, _, err := dialer.DialContext(ctx, opts.WSURL, nil)
		if err != nil {
			slog.Warn("RISEx WS dial failed", "err", err, "backoff", backoff)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			backoff = min(backoff*2, 15*time.Second)
			continue
		}

		backoff = 500 * time.Millisecond
		for _, ch := range []string{"orderbook", "expected_funding_rate", "oracle_prices"} {
			if err := conn.WriteJSON(map[string]any{
				"method": "subscribe",
				"params": map[string]any{
					"channel":    ch,
					"market_ids": marketIDs,
				},
			}); err != nil {
				slog.Warn("RISEx WS subscribe failed", "channel", ch, "err", err)
				if ch == "orderbook" {
					_ = conn.Close()
					goto reconnect
				}
			}
		}

		_ = pub.Publish(protocol.FeedStatusEvent{
			Type:      "feed_status",
			Venue:     "risex",
			Connected: true,
			WsRecvMs:  nowMs(),
			Reason:    "connected",
		})
		slog.Info("RISEx WS subscribed", "market_ids", marketIDs)

		err = serveRisexConn(ctx, conn, httpClient, opts, byID, store, pub)
		_ = conn.Close()
		store.ResetAll()
		_ = pub.Publish(protocol.FeedStatusEvent{
			Type:      "feed_status",
			Venue:     "risex",
			Connected: false,
			WsRecvMs:  nowMs(),
			Reason:    fmt.Sprintf("disconnected:%v", err),
		})

		if ctx.Err() != nil {
			return
		}
	reconnect:
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 15*time.Second)
	}
}

func serveRisexConn(
	ctx context.Context,
	conn *websocket.Conn,
	httpClient *http.Client,
	opts RisexOptions,
	byID map[uint64]risexMarketMeta,
	store *orderbook.Store,
	pub publisher.Publisher,
) error {
	connCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var writeMu sync.Mutex
	sendPing := func() error {
		writeMu.Lock()
		defer writeMu.Unlock()
		return conn.WriteControl(websocket.PingMessage, []byte("risex-md"), time.Now().Add(5*time.Second))
	}

	_ = conn.SetReadDeadline(time.Now().Add(risexIdleTimeout))
	conn.SetPongHandler(func(string) error {
		_ = conn.SetReadDeadline(time.Now().Add(risexIdleTimeout))
		return nil
	})

	errCh := make(chan error, 1)
	go func() {
		pingTicker := time.NewTicker(risexPingInterval)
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
				if err := sendPing(); err != nil {
					_ = conn.Close()
					errCh <- fmt.Errorf("ping:%w", err)
					return
				}
			case <-statsTicker.C:
				_, polled := fetchRisexMarkets(connCtx, httpClient, opts.RestURL, opts.Symbols, opts.SymbolMap, opts.Fallbacks)
				for _, st := range polled {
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
		_ = conn.SetReadDeadline(time.Now().Add(risexIdleTimeout))
		if msgType != websocket.TextMessage {
			continue
		}

		recv := nowMs()
		var root map[string]any
		if err := json.Unmarshal(data, &root); err != nil {
			continue
		}
		ch := firstString(root, "channel")
		payload, okPayload := root["data"].(map[string]any)
		if !okPayload {
			continue
		}
		mid, okID := firstUint64(root, "market_id")
		if !okID {
			mid, okID = firstUint64(payload, "market_id")
		}
		if !okID {
			continue
		}
		meta, exists := byID[mid]
		if !exists {
			continue
		}

		if ch != "orderbook" {
			if st, ok := ParseRisexMarketStats(meta.Canonical, meta.VenueSymbol, mid, payload, recv, pub.NextSeq()); ok {
				_ = pub.Publish(st)
			}
			continue
		}

		mType := firstString(root, "type")
		method := firstString(root, "method")
		isSnap := mType == "snapshot" || method == "snapshot"
		bids := parseRisexLevels(payload["bids"])
		asks := parseRisexLevels(payload["asks"])
		seqPtr := parseInt64Ptr(payload["sequence"])
		if seqPtr == nil {
			seqPtr = parseInt64Ptr(payload["nonce"])
		}

		var ev *protocol.BookUpdateEvent
		invalidBook := false
		store.WithBook(meta.Canonical, func(b *orderbook.LocalBook) {
			if isSnap {
				b.ApplySnapshot(bids, asks, nil, recv)
			} else if !b.ApplyDelta(bids, asks, nil, nil, recv) {
				return
			}
			midCopy := mid
			if built, ok := buildBookUpdateEvent("risex", meta.Canonical, meta.VenueSymbol, &midCopy, b, opts.DepthLevels, seqPtr, nil, nil, recv, pub); ok {
				ev = built
			} else {
				invalidBook = true
			}
		})

		if invalidBook {
			_ = pub.Publish(protocol.FeedStatusEvent{
				Type:      "feed_status",
				Venue:     "risex",
				Connected: true,
				WsRecvMs:  recv,
				Symbol:    meta.Canonical,
				Reason:    "book_invalid",
			})
		} else if ev != nil {
			_ = pub.Publish(ev)
		}
	}
}
