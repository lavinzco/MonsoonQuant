package feed

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/lavinzco/fhft/go-marketdata/internal/orderbook"
	"github.com/lavinzco/fhft/go-marketdata/internal/protocol"
	"github.com/lavinzco/fhft/go-marketdata/internal/publisher"
)

// Arb5VenueRunner manages live WS + REST polling for one venue's discovered overlapping symbols.
type Arb5VenueRunner struct {
	Venue      string
	RestURL    string
	WsURL      string
	Hip3Dex    string
	Specs      []protocol.Arb5MarketSpec
	BookLevels int
	Pub        publisher.Publisher
}

func (r *Arb5VenueRunner) Run(ctx context.Context) {
	if len(r.Specs) == 0 {
		slog.Info("arb5 venue has no overlapping symbols; idling", "venue", r.Venue)
		r.publishStatus(false, "no_overlap_symbols")
		<-ctx.Done()
		return
	}
	if r.BookLevels <= 0 {
		r.BookLevels = 5
	}
	backoff := time.Second
	for {
		if ctx.Err() != nil {
			return
		}
		var err error
		switch r.Venue {
		case protocol.VenueBulk:
			err = r.runBulkWS(ctx)
		case protocol.VenueLighter:
			err = r.runLighterWS(ctx)
		case protocol.VenueEntropyHL:
			err = r.runEntropyHLWS(ctx)
		case protocol.VenueArcus:
			err = r.runArcusWS(ctx)
		case protocol.VenueRisex:
			err = r.runRisexWS(ctx)
		default:
			slog.Warn("unknown arb5 venue", "venue", r.Venue)
			return
		}
		r.publishStatus(false, fmt.Sprintf("disconnected: %v", err))
		if ctx.Err() != nil {
			return
		}
		slog.Warn("arb5 venue feed disconnected; reconnecting", "venue", r.Venue, "err", err, "backoff", backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 30*time.Second)
	}
}

func (r *Arb5VenueRunner) publishStatus(connected bool, reason string) {
	_ = r.Pub.Publish(protocol.FeedStatusEvent{
		Type:      protocol.TypeFeedStatus,
		Venue:     r.Venue,
		Connected: connected,
		Reason:    reason,
		WsRecvMs:  uint64(time.Now().UnixMilli()),
	})
}

func (r *Arb5VenueRunner) publishBook(spec protocol.Arb5MarketSpec, bids, asks [][2]float64) {
	if len(bids) == 0 || len(asks) == 0 {
		return
	}
	bestBid := bids[0][0]
	bestAsk := asks[0][0]
	if bestBid <= 0 || bestAsk <= 0 || bestAsk < bestBid {
		return
	}
	mid := 0.5 * (bestBid + bestAsk)
	spreadBps := (bestAsk - bestBid) / mid * 10000.0
	if len(bids) > r.BookLevels {
		bids = bids[:r.BookLevels]
	}
	if len(asks) > r.BookLevels {
		asks = asks[:r.BookLevels]
	}
	_ = r.Pub.Publish(protocol.Arb5BookEvent{
		Type:      protocol.TypeArb5Book,
		Venue:     r.Venue,
		Symbol:    spec.Symbol,
		RawSymbol: spec.RawSymbol,
		MarketID:  spec.MarketID,
		Bids:      bids,
		Asks:      asks,
		Mid:       mid,
		SpreadBps: spreadBps,
		RecvMs:    time.Now().UnixMilli(),
		Seq:       r.Pub.NextSeq(),
	})
}

func (r *Arb5VenueRunner) publishFunding(spec protocol.Arb5MarketSpec, rate1hDec, markPx, indexPx float64, nextFundingMs int64) {
	if math.IsNaN(rate1hDec) || math.IsInf(rate1hDec, 0) {
		return
	}
	_ = r.Pub.Publish(protocol.Arb5FundingEvent{
		Type:             protocol.TypeArb5Funding,
		Venue:            r.Venue,
		Symbol:           spec.Symbol,
		RawSymbol:        spec.RawSymbol,
		MarketID:         spec.MarketID,
		Category:         spec.Category,
		Rate1hDec:        rate1hDec,
		MarkPx:           markPx,
		IndexPx:          indexPx,
		FundingIntervalH: spec.FundingIntervalH,
		NextFundingMs:    nextFundingMs,
		TickSize:         spec.TickSize,
		StepSize:         spec.StepSize,
		MinQty:           spec.MinQty,
		MinNotional:      spec.MinNotional,
		GrowthMode:       spec.GrowthMode,
		RecvMs:           time.Now().UnixMilli(),
		Seq:              r.Pub.NextSeq(),
	})
}

// --- 1. BULK Exchange WS ---
func (r *Arb5VenueRunner) runBulkWS(ctx context.Context) error {
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, r.WsURL, nil)
	if err != nil {
		return err
	}
	defer conn.Close()
	go func() { <-ctx.Done(); _ = conn.Close() }()

	byRaw := make(map[string]protocol.Arb5MarketSpec, len(r.Specs))
	subs := make([]map[string]any, 0, len(r.Specs)*2)
	for _, s := range r.Specs {
		byRaw[s.RawSymbol] = s
		subs = append(subs,
			map[string]any{"type": "l2Snapshot", "symbol": s.RawSymbol, "nlevels": r.BookLevels},
			map[string]any{"type": "ticker", "symbol": s.RawSymbol},
		)
	}
	if err := conn.WriteJSON(map[string]any{"method": "subscribe", "subscription": subs}); err != nil {
		return err
	}
	r.publishStatus(true, "ws_connected")

	for {
		_ = conn.SetReadDeadline(time.Now().Add(45 * time.Second))
		_, msg, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		var env map[string]any
		if json.Unmarshal(msg, &env) != nil {
			continue
		}
		typ := firstString(env, "type", "channel")
		data, _ := env["data"].(map[string]any)
		if data == nil {
			data = env
		}
		rawSym := firstString(data, "symbol", "s")
		spec, ok := byRaw[rawSym]
		if !ok {
			continue
		}
		switch strings.ToLower(typ) {
		case "l2snapshot", "l2book", "book":
			if levels, ok := data["levels"].([]any); ok && len(levels) >= 2 {
				bids := parseBulkSide(levels[0], true)
				asks := parseBulkSide(levels[1], false)
				r.publishBook(spec, bids, asks)
			} else {
				bids := parseGenericSide(data["bids"], true)
				asks := parseGenericSide(data["asks"], false)
				r.publishBook(spec, bids, asks)
			}
		case "ticker":
			rate := firstFloat(data, "fundingRate", "funding_rate")
			mark := firstFloat(data, "markPrice", "mark_price")
			idx := firstFloat(data, "oraclePrice", "indexPrice", "index_price")
			r.publishFunding(spec, rate, mark, idx, 0)
		}
	}
}

// --- 2. LIGHTER Exchange WS ---
func (r *Arb5VenueRunner) runLighterWS(ctx context.Context) error {
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, r.WsURL, nil)
	if err != nil {
		return err
	}
	defer conn.Close()
	go func() { <-ctx.Done(); _ = conn.Close() }()

	byID := make(map[string]protocol.Arb5MarketSpec, len(r.Specs))
	books := make(map[string]*orderbook.LocalBook, len(r.Specs))
	for _, s := range r.Specs {
		byID[s.MarketID] = s
		books[s.MarketID] = orderbook.NewLocalBook(s.Symbol)
		_ = conn.WriteJSON(map[string]any{"type": "subscribe", "channel": "order_book/" + s.MarketID})
		_ = conn.WriteJSON(map[string]any{"type": "subscribe", "channel": "market_stats/" + s.MarketID})
	}
	r.publishStatus(true, "ws_connected")

	for {
		_ = conn.SetReadDeadline(time.Now().Add(45 * time.Second))
		_, msg, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		var env map[string]any
		if json.Unmarshal(msg, &env) != nil {
			continue
		}
		typ := firstString(env, "type")
		if typ == "ping" {
			_ = conn.WriteJSON(map[string]any{"type": "pong"})
			continue
		}
		channel := firstString(env, "channel")
		parts := strings.Split(channel, ":")
		if len(parts) < 2 {
			parts = strings.Split(channel, "/")
		}
		if len(parts) < 2 {
			continue
		}
		mid := parts[1]
		spec, ok := byID[mid]
		if !ok {
			continue
		}
		if strings.Contains(channel, "order_book") {
			ob, _ := env["order_book"].(map[string]any)
			if ob == nil {
				continue
			}
			book := books[mid]
			nowMs := uint64(time.Now().UnixMilli())
			if strings.HasPrefix(typ, "subscribed") {
				book.ApplySnapshot(parseLighterLevels(ob["bids"]), parseLighterLevels(ob["asks"]), nil, nowMs)
			} else {
				book.ApplyDelta(parseLighterLevels(ob["bids"]), parseLighterLevels(ob["asks"]), nil, nil, nowMs)
			}
			bids, asks := topNFromOrderbook(book, r.BookLevels)
			r.publishBook(spec, bids, asks)
		} else if strings.Contains(channel, "market_stats") {
			ms, _ := env["market_stats"].(map[string]any)
			if ms == nil {
				continue
			}
			// Lighter WS reports current_funding_rate in PERCENTAGE (e.g. "0.0012" => 0.0012% = 0.000012 decimal)
			ratePct := firstFloat(ms, "current_funding_rate", "funding_rate")
			rate1hDec := ratePct / 100.0
			mark := firstFloat(ms, "mark_price")
			idx := firstFloat(ms, "index_price")
			nextMs := int64(firstFloat(ms, "funding_timestamp"))
			r.publishFunding(spec, rate1hDec, mark, idx, nextMs)
		}
	}
}

// --- 3. ENTROPY (Hyperliquid HIP-3 io:) WS ---
func (r *Arb5VenueRunner) runEntropyHLWS(ctx context.Context) error {
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, r.WsURL, nil)
	if err != nil {
		return err
	}
	defer conn.Close()
	go func() { <-ctx.Done(); _ = conn.Close() }()

	byRaw := make(map[string]protocol.Arb5MarketSpec, len(r.Specs))
	for _, s := range r.Specs {
		byRaw[s.RawSymbol] = s
		_ = conn.WriteJSON(map[string]any{
			"method":       "subscribe",
			"subscription": map[string]any{"type": "l2Book", "coin": s.RawSymbol},
		})
		_ = conn.WriteJSON(map[string]any{
			"method":       "subscribe",
			"subscription": map[string]any{"type": "activeAssetCtx", "coin": s.RawSymbol},
		})
	}
	r.publishStatus(true, "ws_connected")

	pingTicker := time.NewTicker(25 * time.Second)
	defer pingTicker.Stop()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-pingTicker.C:
				_ = conn.WriteJSON(map[string]any{"method": "ping"})
			}
		}
	}()

	for {
		_ = conn.SetReadDeadline(time.Now().Add(45 * time.Second))
		_, msg, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		var env map[string]any
		if json.Unmarshal(msg, &env) != nil {
			continue
		}
		ch := firstString(env, "channel")
		data, _ := env["data"].(map[string]any)
		if data == nil {
			continue
		}
		coin := firstString(data, "coin")
		spec, ok := byRaw[coin]
		if !ok {
			continue
		}
		switch ch {
		case "l2Book":
			if levels, ok := data["levels"].([]any); ok && len(levels) >= 2 {
				bids := parseBulkSide(levels[0], true)
				asks := parseBulkSide(levels[1], false)
				r.publishBook(spec, bids, asks)
			}
		case "activeAssetCtx":
			ctxMap, _ := data["ctx"].(map[string]any)
			if ctxMap == nil {
				continue
			}
			rate := firstFloat(ctxMap, "funding")
			mark := firstFloat(ctxMap, "markPx")
			idx := firstFloat(ctxMap, "oraclePx")
			r.publishFunding(spec, rate, mark, idx, 0)
		}
	}
}

// --- 4. ARCUS WS + REST Funding Poller ---
func (r *Arb5VenueRunner) runArcusWS(ctx context.Context) error {
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, r.WsURL, nil)
	if err != nil {
		return err
	}
	defer conn.Close()
	go func() { <-ctx.Done(); _ = conn.Close() }()

	byRaw := make(map[string]protocol.Arb5MarketSpec, len(r.Specs))
	for _, s := range r.Specs {
		byRaw[s.RawSymbol] = s
		_ = conn.WriteJSON(map[string]any{"op": "subscribe", "channel": "orderbook", "symbol": s.RawSymbol})
		_ = conn.WriteJSON(map[string]any{"op": "subscribe", "channel": "ticker", "symbol": s.RawSymbol})
	}
	r.publishStatus(true, "ws_connected")

	for {
		_ = conn.SetReadDeadline(time.Now().Add(45 * time.Second))
		_, msg, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		var env map[string]any
		if json.Unmarshal(msg, &env) != nil {
			continue
		}
		ch := strings.ToLower(firstString(env, "channel", "type"))
		data, _ := env["data"].(map[string]any)
		if data == nil {
			data = env
		}
		rawSym := firstString(data, "symbol", "market")
		spec, ok := byRaw[rawSym]
		if !ok {
			continue
		}
		if strings.Contains(ch, "book") {
			bids := parseGenericSide(data["bids"], true)
			asks := parseGenericSide(data["asks"], false)
			r.publishBook(spec, bids, asks)
		} else if strings.Contains(ch, "tick") || strings.Contains(ch, "fund") || strings.Contains(ch, "stat") {
			rate := firstFloat(data, "fundingRate", "funding_rate")
			mark := firstFloat(data, "markPrice", "mark_price")
			idx := firstFloat(data, "indexPrice", "oraclePrice", "index_price")
			r.publishFunding(spec, rate, mark, idx, 0)
		}
	}
}

// --- 5. RISEX WS + REST Funding Poller ---
func (r *Arb5VenueRunner) runRisexWS(ctx context.Context) error {
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, r.WsURL, nil)
	if err != nil {
		return err
	}
	defer conn.Close()
	go func() { <-ctx.Done(); _ = conn.Close() }()

	byRaw := make(map[string]protocol.Arb5MarketSpec, len(r.Specs))
	for _, s := range r.Specs {
		byRaw[s.RawSymbol] = s
		_ = conn.WriteJSON(map[string]any{"method": "subscribe", "channel": "orderbook", "market": s.RawSymbol})
		_ = conn.WriteJSON(map[string]any{"method": "subscribe", "channel": "ticker", "market": s.RawSymbol})
	}
	r.publishStatus(true, "ws_connected")

	// Lightweight REST funding poller fallback in case WS ticker omits funding fields.
	pollCtx, cancelPoll := context.WithCancel(ctx)
	defer cancelPoll()
	go r.pollRisexFunding(pollCtx)

	for {
		_ = conn.SetReadDeadline(time.Now().Add(45 * time.Second))
		_, msg, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		var env map[string]any
		if json.Unmarshal(msg, &env) != nil {
			continue
		}
		ch := strings.ToLower(firstString(env, "channel", "type"))
		data, _ := env["data"].(map[string]any)
		if data == nil {
			data = env
		}
		rawSym := firstString(data, "market", "symbol")
		spec, ok := byRaw[rawSym]
		if !ok {
			continue
		}
		if strings.Contains(ch, "book") {
			bids := parseGenericSide(data["bids"], true)
			asks := parseGenericSide(data["asks"], false)
			r.publishBook(spec, bids, asks)
		} else if strings.Contains(ch, "tick") || strings.Contains(ch, "fund") {
			rate := firstFloat(data, "funding_rate", "fundingRate")
			mark := firstFloat(data, "mark_price", "markPrice")
			idx := firstFloat(data, "index_price", "indexPrice")
			r.publishFunding(spec, rate, mark, idx, 0)
		}
	}
}

func (r *Arb5VenueRunner) pollRisexFunding(ctx context.Context) {
	client := &http.Client{Timeout: 8 * time.Second}
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	byRaw := make(map[string]protocol.Arb5MarketSpec, len(r.Specs))
	for _, s := range r.Specs {
		byRaw[s.RawSymbol] = s
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			url := strings.TrimRight(r.RestURL, "/") + "/v1/markets"
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
			if err != nil {
				continue
			}
			resp, err := client.Do(req)
			if err != nil {
				continue
			}
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
			_ = resp.Body.Close()
			var list []map[string]any
			if json.Unmarshal(body, &list) != nil {
				var wrapped struct {
					Markets []map[string]any `json:"markets"`
					Data    []map[string]any `json:"data"`
				}
				if json.Unmarshal(body, &wrapped) == nil {
					if len(wrapped.Markets) > 0 {
						list = wrapped.Markets
					} else {
						list = wrapped.Data
					}
				}
			}
			for _, m := range list {
				rawSym := firstString(m, "symbol", "market", "name")
				if spec, ok := byRaw[rawSym]; ok {
					rate := firstFloat(m, "funding_rate", "fundingRate")
					mark := firstFloat(m, "mark_price", "markPrice")
					idx := firstFloat(m, "index_price", "indexPrice")
					if mark > 0 {
						r.publishFunding(spec, rate, mark, idx, 0)
					}
				}
			}
		}
	}
}

// --- Parsing helpers ---

func parseBulkSide(raw any, desc bool) [][2]float64 {
	arr, ok := raw.([]any)
	if !ok {
		return nil
	}
	out := make([][2]float64, 0, len(arr))
	for _, item := range arr {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		px := firstFloat(m, "px", "price", "p")
		sz := firstFloat(m, "sz", "size", "s", "qty")
		if px > 0 && sz > 0 {
			out = append(out, [2]float64{px, sz})
		}
	}
	sortSide(out, desc)
	return out
}

func parseGenericSide(raw any, desc bool) [][2]float64 {
	arr, ok := raw.([]any)
	if !ok {
		return nil
	}
	out := make([][2]float64, 0, len(arr))
	for _, item := range arr {
		switch t := item.(type) {
		case []any:
			if len(t) >= 2 {
				px := anyFloat(t[0])
				sz := anyFloat(t[1])
				if px > 0 && sz > 0 {
					out = append(out, [2]float64{px, sz})
				}
			}
		case map[string]any:
			px := firstFloat(t, "price", "px", "p")
			sz := firstFloat(t, "size", "sz", "qty", "quantity", "s")
			if px > 0 && sz > 0 {
				out = append(out, [2]float64{px, sz})
			}
		}
	}
	sortSide(out, desc)
	return out
}

func parseLighterLevels(raw any) []orderbook.Level {
	arr, ok := raw.([]any)
	if !ok {
		return nil
	}
	out := make([]orderbook.Level, 0, len(arr))
	for _, item := range arr {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		px := firstFloat(m, "price", "px")
		sz := firstFloat(m, "size", "sz")
		if px > 0 {
			out = append(out, orderbook.Level{
				Price: px,
				Size:  sz,
			})
		}
	}
	return out
}

func topNFromOrderbook(b *orderbook.LocalBook, n int) (bids, asks [][2]float64) {
	bidStrs, askStrs := b.TopLevels(n)
	bids = make([][2]float64, 0, len(bidStrs))
	for _, l := range bidStrs {
		px, _ := strconv.ParseFloat(l[0], 64)
		sz, _ := strconv.ParseFloat(l[1], 64)
		if px > 0 && sz > 0 {
			bids = append(bids, [2]float64{px, sz})
		}
	}
	asks = make([][2]float64, 0, len(askStrs))
	for _, l := range askStrs {
		px, _ := strconv.ParseFloat(l[0], 64)
		sz, _ := strconv.ParseFloat(l[1], 64)
		if px > 0 && sz > 0 {
			asks = append(asks, [2]float64{px, sz})
		}
	}
	return bids, asks
}

func sortSide(levels [][2]float64, desc bool) {
	sort.Slice(levels, func(i, j int) bool {
		if desc {
			return levels[i][0] > levels[j][0]
		}
		return levels[i][0] < levels[j][0]
	})
}

func anyFloat(v any) float64 {
	switch t := v.(type) {
	case float64:
		return t
	case string:
		f, _ := strconv.ParseFloat(strings.TrimSpace(t), 64)
		return f
	default:
		return 0
	}
}
