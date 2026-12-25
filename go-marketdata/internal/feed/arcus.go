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
	arcusPingInterval        = 15 * time.Second
	arcusIdleTimeout         = 30 * time.Second
	arcusFundingIntervalSecs = 3600
)

// ArcusOptions configures Arcus public L2 orderbook + oraclePrices + marketAttributes/Updates + REST funding poller.
type ArcusOptions struct {
	WSURL         string
	RestURL       string
	Symbols       []string
	SymbolMap     map[string]string
	DepthLevels   int
	StatsPollSecs int
}

type arcusMarketMeta struct {
	MarketID    uint64
	Canonical   string
	VenueSymbol string
}

type arcusGuardState struct {
	StatusOnline   bool
	IsHalted       bool
	IsOutsideRTH   bool
	UpperExpansion bool
	LowerExpansion bool
	UpperBound     string
	LowerBound     string
	MarkPrice      string
}

func defaultArcusVenueSymbol(canonical string) string {
	s := strings.ToUpper(strings.TrimSpace(canonical))
	if !strings.Contains(s, "-") {
		return s + "-USD"
	}
	return s
}

func fetchArcusMarkets(
	ctx context.Context,
	client *http.Client,
	restURL string,
	symbols []string,
	symbolMap map[string]string,
) (byID map[uint64]arcusMarketMeta, byVenueSym map[string]arcusMarketMeta, stats []*protocol.MarketStatsEvent) {
	byID = make(map[uint64]arcusMarketMeta, len(symbols))
	byVenueSym = make(map[string]arcusMarketMeta, len(symbols))

	wanted := make(map[string]string, len(symbols)) // upper venueSym -> canonical
	for _, s := range symbols {
		vs := strings.ToUpper(resolveVenueSymbol(s, symbolMap, defaultArcusVenueSymbol))
		wanted[vs] = s
	}

	url := strings.TrimRight(restURL, "/") + "/v1/markets"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return byID, byVenueSym, nil
	}
	resp, err := client.Do(req)
	if err != nil {
		return byID, byVenueSym, nil
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return byID, byVenueSym, nil
	}

	var root map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&root); err != nil {
		return byID, byVenueSym, nil
	}
	rawMarkets, _ := root["markets"].([]any)
	recv := nowMs()
	for _, item := range rawMarkets {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		display := strings.ToUpper(firstString(m, "marketDisplayName", "market_display_name", "symbol"))
		canon, matched := wanted[display]
		if !matched {
			continue
		}
		mid, okID := firstUint64(m, "marketId", "market_id")
		if !okID {
			continue
		}
		meta := arcusMarketMeta{
			MarketID:    mid,
			Canonical:   canon,
			VenueSymbol: display,
		}
		byID[mid] = meta
		byVenueSym[display] = meta

		markPx, okMark := firstFloat(m, "markPrice", "mark_price")
		oraclePx, okOracle := firstFloat(m, "oraclePrice", "oracle_price", "indexPrice", "index_price")
		fundRate, okFund := firstFloat(m, "fundingRate", "funding_rate", "currentFundingRate", "nextFundingRate")
		oi, okOI := firstFloat(m, "openInterest", "open_interest")
		if okMark || okOracle || okFund || okOI {
			midCopy := mid
			var nextFund *uint64
			if nft, okNft := firstUint64(m, "nextFundingTime", "next_funding_time"); okNft && nft > 0 {
				nextFund = uint64Ptr(normalizeTsMs(nft))
			}
			stats = append(stats, &protocol.MarketStatsEvent{
				Type:                "market_stats",
				Venue:               "arcus",
				Symbol:              canon,
				VenueSymbol:         display,
				MarketID:            &midCopy,
				MarkPrice:           formatPositiveDecimalOpt(markPx, okMark),
				OraclePrice:         formatPositiveDecimalOpt(oraclePx, okOracle),
				IndexPrice:          formatPositiveDecimalOpt(oraclePx, okOracle),
				FundingRate:         formatDecimalOpt(fundRate, okFund),
				FundingIntervalSecs: arcusFundingIntervalSecs,
				FundingHourlyBps:    computeHourlyFundingBps(fundRate, okFund, arcusFundingIntervalSecs),
				NextFundingMs:       nextFund,
				OpenInterest:        formatPositiveDecimalOpt(oi, okOI),
				RecvMs:              recv,
			})
		}
	}
	return byID, byVenueSym, stats
}

func parseArcusLevels(raw any) []orderbook.Level {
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
			sz, okS := firstFloat(v, "size", "quantity", "sz", "q")
			if okP && okS && px > 0 {
				out = append(out, orderbook.Level{Price: px, Size: sz})
			}
		}
	}
	return out
}

// ParseArcusOraclePrices parses an Arcus oraclePrices WS contents payload.
// Per Arcus docs, markPrice == 0 means unavailable and must NOT fall back to oracle price.
func ParseArcusOraclePrices(contents map[string]any, byID map[uint64]arcusMarketMeta, recvMs uint64, nextSeq func() uint64) []*protocol.MarketStatsEvent {
	rows, ok := contents["prices"].([]any)
	if !ok {
		return nil
	}
	var out []*protocol.MarketStatsEvent
	for _, item := range rows {
		row, ok := item.(map[string]any)
		if !ok {
			continue
		}
		mid, okID := firstUint64(row, "marketId", "market_id")
		if !okID {
			continue
		}
		meta, exists := byID[mid]
		if !exists {
			continue
		}
		markPx, okMark := firstFloat(row, "markPrice", "mark_price")
		if okMark && markPx <= 0 {
			okMark = false // 0 means unavailable; never fall back to oracle price
		}
		oraclePx, okOracle := firstFloat(row, "price", "oraclePrice", "oracle_price")
		if okOracle && oraclePx <= 0 {
			okOracle = false
		}
		if !okMark && !okOracle {
			continue
		}
		var exTsPtr *uint64
		if ts, okTs := firstUint64(row, "timestamp"); okTs && ts > 0 {
			exTsPtr = uint64Ptr(normalizeTsMs(ts))
		}
		midCopy := mid
		out = append(out, &protocol.MarketStatsEvent{
			Type:         "market_stats",
			Venue:        "arcus",
			Symbol:       meta.Canonical,
			VenueSymbol:  meta.VenueSymbol,
			MarketID:     &midCopy,
			MarkPrice:    formatPositiveDecimalOpt(markPx, okMark),
			OraclePrice:  formatPositiveDecimalOpt(oraclePx, okOracle),
			IndexPrice:   formatPositiveDecimalOpt(oraclePx, okOracle),
			ExchangeTsMs: exTsPtr,
			RecvMs:       recvMs,
			Seq:          nextSeq(),
		})
	}
	return out
}

// RunArcusFeed connects to Arcus public WS (orderbook + oraclePrices + marketAttributes + marketUpdates)
// and periodically polls REST /v1/markets for funding rates.
func RunArcusFeed(
	ctx context.Context,
	opts ArcusOptions,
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
		byID, byVenueSym, initStats := fetchArcusMarkets(ctx, httpClient, opts.RestURL, opts.Symbols, opts.SymbolMap)
		if len(byVenueSym) == 0 {
			slog.Warn("Arcus REST /v1/markets matched no target symbols", "symbols", opts.Symbols, "backoff", backoff)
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

		store.ResetAll()
		_ = pub.Publish(protocol.FeedStatusEvent{
			Type:      "feed_status",
			Venue:     "arcus",
			Connected: false,
			WsRecvMs:  nowMs(),
			Reason:    "connecting",
		})

		slog.Info("connecting Arcus WS", "url", opts.WSURL, "markets", len(byVenueSym))
		conn, _, err := dialer.DialContext(ctx, opts.WSURL, nil)
		if err != nil {
			slog.Warn("Arcus WS dial failed", "err", err, "backoff", backoff)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			backoff = min(backoff*2, 15*time.Second)
			continue
		}

		backoff = 500 * time.Millisecond
		subs := []map[string]any{
			{"type": "subscribe", "channel": "marketAttributes"},
			{"type": "subscribe", "channel": "marketUpdates"},
		}
		for vs := range byVenueSym {
			subs = append(subs,
				map[string]any{"type": "subscribe", "channel": "l2Orderbook", "id": vs, "nLevels": opts.DepthLevels},
				map[string]any{"type": "subscribe", "channel": "oraclePrices", "id": vs},
			)
		}
		subOK := true
		for _, s := range subs {
			if err := conn.WriteJSON(s); err != nil {
				slog.Warn("Arcus WS subscribe failed", "sub", s, "err", err)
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
			Venue:     "arcus",
			Connected: true,
			WsRecvMs:  nowMs(),
			Reason:    "connected",
		})
		slog.Info("Arcus WS subscribed (orderbook + oraclePrices + guards)", "markets", len(byVenueSym))

		err = serveArcusConn(ctx, conn, httpClient, opts, byID, byVenueSym, store, pub)
		_ = conn.Close()
		store.ResetAll()
		_ = pub.Publish(protocol.FeedStatusEvent{
			Type:      "feed_status",
			Venue:     "arcus",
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

func serveArcusConn(
	ctx context.Context,
	conn *websocket.Conn,
	httpClient *http.Client,
	opts ArcusOptions,
	byID map[uint64]arcusMarketMeta,
	byVenueSym map[string]arcusMarketMeta,
	store *orderbook.Store,
	pub publisher.Publisher,
) error {
	connCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var writeMu sync.Mutex
	sendPing := func() error {
		writeMu.Lock()
		defer writeMu.Unlock()
		return conn.WriteControl(websocket.PingMessage, []byte("arcus-md"), time.Now().Add(5*time.Second))
	}

	_ = conn.SetReadDeadline(time.Now().Add(arcusIdleTimeout))
	conn.SetPongHandler(func(string) error {
		_ = conn.SetReadDeadline(time.Now().Add(arcusIdleTimeout))
		return nil
	})

	errCh := make(chan error, 1)
	go func() {
		pingTicker := time.NewTicker(arcusPingInterval)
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
				_, _, polled := fetchArcusMarkets(connCtx, httpClient, opts.RestURL, opts.Symbols, opts.SymbolMap)
				for _, st := range polled {
					st.Seq = pub.NextSeq()
					_ = pub.Publish(st)
				}
			}
		}
	}()

	guards := make(map[uint64]*arcusGuardState, len(byID))
	for mid := range byID {
		guards[mid] = &arcusGuardState{StatusOnline: true}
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
		_ = conn.SetReadDeadline(time.Now().Add(arcusIdleTimeout))
		if msgType != websocket.TextMessage {
			continue
		}

		recv := nowMs()
		var root map[string]any
		if err := json.Unmarshal(data, &root); err != nil {
			continue
		}
		ch := firstString(root, "channel")
		mType := firstString(root, "type")
		symID := strings.ToUpper(firstString(root, "id"))
		contents, _ := root["contents"].(map[string]any)

		switch ch {
		case "l2Orderbook", "orderbook":
			meta, ok := byVenueSym[symID]
			if !ok || contents == nil {
				continue
			}
			bids := parseArcusLevels(contents["bids"])
			asks := parseArcusLevels(contents["asks"])
			seqPtr := parseInt64Ptr(contents["lastSequenceId"])
			if seqPtr == nil {
				seqPtr = parseInt64Ptr(contents["sequenceId"])
			}
			var exTsPtr, lagPtr *uint64
			if tsUs, okTs := firstUint64(contents, "timestamp"); okTs && tsUs > 0 {
				exMs := normalizeTsMs(tsUs)
				exTsPtr = uint64Ptr(exMs)
				if mType != "subscribed" && recv >= exMs {
					lagPtr = uint64Ptr(recv - exMs)
				}
			}

			var ev *protocol.BookUpdateEvent
			invalidBook := false
			store.WithBook(meta.Canonical, func(b *orderbook.LocalBook) {
				// l2Orderbook is a full snapshot channel on every frame.
				if ch == "l2Orderbook" || mType == "subscribed" {
					b.ApplySnapshot(bids, asks, nil, recv)
				} else {
					b.ApplyDelta(bids, asks, nil, nil, recv)
				}
				midCopy := meta.MarketID
				if built, ok := buildBookUpdateEvent("arcus", meta.Canonical, meta.VenueSymbol, &midCopy, b, opts.DepthLevels, seqPtr, exTsPtr, lagPtr, recv, pub); ok {
					ev = built
				} else {
					invalidBook = true
				}
			})
			if invalidBook {
				_ = pub.Publish(protocol.FeedStatusEvent{
					Type:      "feed_status",
					Venue:     "arcus",
					Connected: true,
					WsRecvMs:  recv,
					Symbol:    meta.Canonical,
					Reason:    "book_invalid",
				})
			} else if ev != nil {
				_ = pub.Publish(ev)
			}

		case "oraclePrices":
			if contents == nil {
				continue
			}
			for _, st := range ParseArcusOraclePrices(contents, byID, recv, pub.NextSeq) {
				if st.MarketID != nil && st.MarkPrice != "" {
					if g, ok := guards[*st.MarketID]; ok {
						g.MarkPrice = st.MarkPrice
					}
				}
				_ = pub.Publish(st)
			}

		case "marketAttributes":
			if contents == nil {
				continue
			}
			entries, _ := contents["entries"].([]any)
			for _, item := range entries {
				entry, ok := item.(map[string]any)
				if !ok {
					continue
				}
				mid, okID := firstUint64(entry, "marketId", "market_id")
				if !okID {
					continue
				}
				meta, exists := byID[mid]
				if !exists {
					continue
				}
				g := guards[mid]
				if v, ok := parseBool(entry["isOutsideRth"]); ok {
					g.IsOutsideRTH = v
				}
				if v, ok := parseBool(entry["isUpperInExpansionZone"]); ok {
					g.UpperExpansion = v
				}
				if v, ok := parseBool(entry["isLowerInExpansionZone"]); ok {
					g.LowerExpansion = v
				}
				if ub, ok := firstFloat(entry, "upperTradingBound"); ok && ub > 0 {
					g.UpperBound = orderbook.FormatDecimal(ub)
				}
				if lb, ok := firstFloat(entry, "lowerTradingBound"); ok && lb > 0 {
					g.LowerBound = orderbook.FormatDecimal(lb)
				}
				reason := firstString(entry, "boundEvent")
				if reason == "" {
					reason = "market_attributes"
				}
				midCopy := mid
				_ = pub.Publish(protocol.VenueGuardEvent{
					Type:           "venue_guard",
					Venue:          "arcus",
					Symbol:         meta.Canonical,
					VenueSymbol:    meta.VenueSymbol,
					MarketID:       &midCopy,
					StatusOnline:   g.StatusOnline,
					IsHalted:       g.IsHalted,
					IsOutsideRTH:   g.IsOutsideRTH,
					UpperExpansion: g.UpperExpansion,
					LowerExpansion: g.LowerExpansion,
					UpperBound:     g.UpperBound,
					LowerBound:     g.LowerBound,
					MarkPrice:      g.MarkPrice,
					Reason:         reason,
					RecvMs:         recv,
					Seq:            pub.NextSeq(),
				})
			}

		case "marketUpdates":
			var items []any
			if arr, ok := root["contents"].([]any); ok {
				items = arr
			} else if contents != nil {
				if arr, ok := contents["updates"].([]any); ok {
					items = arr
				} else {
					items = []any{contents}
				}
			}
			for _, rawItem := range items {
				item, ok := rawItem.(map[string]any)
				if !ok {
					continue
				}
				mid, okID := firstUint64(item, "marketId", "market_id")
				if !okID {
					continue
				}
				meta, exists := byID[mid]
				if !exists {
					continue
				}
				state := strings.ToUpper(firstString(item, "state"))
				if state != "HALTED" && state != "RESUMED" {
					continue
				}
				g := guards[mid]
				g.IsHalted = state == "HALTED"
				g.StatusOnline = !g.IsHalted
				midCopy := mid
				_ = pub.Publish(protocol.VenueGuardEvent{
					Type:           "venue_guard",
					Venue:          "arcus",
					Symbol:         meta.Canonical,
					VenueSymbol:    meta.VenueSymbol,
					MarketID:       &midCopy,
					StatusOnline:   g.StatusOnline,
					IsHalted:       g.IsHalted,
					IsOutsideRTH:   g.IsOutsideRTH,
					UpperExpansion: g.UpperExpansion,
					LowerExpansion: g.LowerExpansion,
					UpperBound:     g.UpperBound,
					LowerBound:     g.LowerBound,
					MarkPrice:      g.MarkPrice,
					Reason:         "MARKET_" + state,
					RecvMs:         recv,
					Seq:            pub.NextSeq(),
				})
			}
		}
	}
}
