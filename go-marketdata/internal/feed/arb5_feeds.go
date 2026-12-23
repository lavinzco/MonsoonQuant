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
	"sync"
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
		started := time.Now()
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
		case protocol.VenueOndo:
			err = r.runOndoWS(ctx)
		default:
			slog.Warn("unknown arb5 venue", "venue", r.Venue)
			return
		}
		// Planned shutdown or hot-reload cancellation must not emit a spurious feed_down event.
		if ctx.Err() != nil {
			return
		}
		if time.Since(started) > 15*time.Second {
			backoff = time.Second
		}
		r.publishStatus(false, fmt.Sprintf("disconnected: %v", err))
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
type arb5BulkParsed struct {
	IsPing  bool
	Kind    string // "book" | "funding"
	RawSym  string
	Bids    [][2]float64
	Asks    [][2]float64
	Rate1h  float64
	MarkPx  float64
	IndexPx float64
}

// ParseBulkWSMessage decodes BULK WS frames where payloads live under data.book / data.ticker
// (falling back to top-level data when unnested).
func ParseBulkWSMessage(msg []byte) (arb5BulkParsed, bool) {
	var env map[string]any
	if json.Unmarshal(msg, &env) != nil {
		return arb5BulkParsed{}, false
	}
	typ := strings.ToLower(arb5FirstString(env, "type", "channel"))
	if typ == "ping" {
		return arb5BulkParsed{IsPing: true}, true
	}
	data, _ := env["data"].(map[string]any)
	if data == nil {
		data = env
	}
	switch typ {
	case "l2snapshot", "l2book", "book":
		payload := data
		if nested, ok := data["book"].(map[string]any); ok && nested != nil {
			payload = nested
		}
		rawSym := arb5FirstString(payload, "symbol", "s")
		if rawSym == "" {
			rawSym = arb5FirstString(data, "symbol", "s")
		}
		if rawSym == "" {
			return arb5BulkParsed{}, false
		}
		var bids, asks [][2]float64
		if levels, ok := payload["levels"].([]any); ok && len(levels) >= 2 {
			bids = arb5ParseBulkSide(levels[0], true)
			asks = arb5ParseBulkSide(levels[1], false)
		} else {
			bids = arb5ParseGenericSide(payload["bids"], true)
			asks = arb5ParseGenericSide(payload["asks"], false)
		}
		return arb5BulkParsed{
			Kind:   "book",
			RawSym: rawSym,
			Bids:   bids,
			Asks:   asks,
		}, true
	case "ticker":
		payload := data
		if nested, ok := data["ticker"].(map[string]any); ok && nested != nil {
			payload = nested
		}
		rawSym := arb5FirstString(payload, "symbol", "s")
		if rawSym == "" {
			rawSym = arb5FirstString(data, "symbol", "s")
		}
		if rawSym == "" {
			return arb5BulkParsed{}, false
		}
		return arb5BulkParsed{
			Kind:    "funding",
			RawSym:  rawSym,
			Rate1h:  arb5FirstFloat(payload, "fundingRate", "funding_rate"),
			MarkPx:  arb5FirstFloat(payload, "markPrice", "mark_price"),
			IndexPx: arb5FirstFloat(payload, "oraclePrice", "indexPrice", "index_price"),
		}, true
	default:
		return arb5BulkParsed{}, false
	}
}

func (r *Arb5VenueRunner) runBulkWS(ctx context.Context) error {
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, r.WsURL, nil)
	if err != nil {
		return err
	}
	defer conn.Close()
	connCtx, cancelConn := context.WithCancel(ctx)
	defer cancelConn()
	go func() { <-connCtx.Done(); _ = conn.Close() }()

	nlevels := r.BookLevels
	if nlevels < 10 {
		nlevels = 10
	}
	byRaw := make(map[string]protocol.Arb5MarketSpec, len(r.Specs))
	subs := make([]map[string]any, 0, len(r.Specs)*2)
	for _, s := range r.Specs {
		byRaw[s.RawSymbol] = s
		subs = append(subs,
			map[string]any{"type": "l2Snapshot", "symbol": s.RawSymbol, "nlevels": nlevels},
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
		parsed, ok := ParseBulkWSMessage(msg)
		if !ok {
			continue
		}
		if parsed.IsPing {
			_ = conn.WriteJSON(map[string]any{"type": "pong"})
			continue
		}
		spec, ok := byRaw[parsed.RawSym]
		if !ok {
			continue
		}
		switch parsed.Kind {
		case "book":
			r.publishBook(spec, parsed.Bids, parsed.Asks)
		case "funding":
			r.publishFunding(spec, parsed.Rate1h, parsed.MarkPx, parsed.IndexPx, 0)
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
	connCtx, cancelConn := context.WithCancel(ctx)
	defer cancelConn()
	go func() { <-connCtx.Done(); _ = conn.Close() }()

	var writeMu sync.Mutex
	writeJSON := func(v any) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		return conn.WriteJSON(v)
	}

	const lighterReadTimeout = 45 * time.Second
	conn.SetPongHandler(func(string) error {
		_ = conn.SetReadDeadline(time.Now().Add(lighterReadTimeout))
		return nil
	})

	byID := make(map[string]protocol.Arb5MarketSpec, len(r.Specs))
	books := make(map[string]*orderbook.LocalBook, len(r.Specs))
	for _, s := range r.Specs {
		byID[s.MarketID] = s
		books[s.MarketID] = orderbook.NewLocalBook(s.Symbol)
		if err := writeJSON(map[string]any{"type": "subscribe", "channel": "order_book/" + s.MarketID}); err != nil {
			return fmt.Errorf("lighter subscribe order_book/%s: %w", s.MarketID, err)
		}
		if err := writeJSON(map[string]any{"type": "subscribe", "channel": "market_stats/" + s.MarketID}); err != nil {
			return fmt.Errorf("lighter subscribe market_stats/%s: %w", s.MarketID, err)
		}
	}
	r.publishStatus(true, "ws_connected")

	// Lighter WS closes idle clients after ~2-3m without outbound frames; send app-level ping every 10s.
	pingErrCh := make(chan error, 1)
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-connCtx.Done():
				return
			case <-ticker.C:
				if err := writeJSON(map[string]any{"type": "ping"}); err != nil {
					select {
					case pingErrCh <- fmt.Errorf("lighter app_ping: %w", err):
					default:
					}
					_ = conn.Close()
					return
				}
			}
		}
	}()

	for {
		_ = conn.SetReadDeadline(time.Now().Add(lighterReadTimeout))
		_, msg, err := conn.ReadMessage()
		if err != nil {
			select {
			case pErr := <-pingErrCh:
				return pErr
			default:
				return err
			}
		}
		var env map[string]any
		if json.Unmarshal(msg, &env) != nil {
			continue
		}
		typ := arb5FirstString(env, "type")
		if typ == "ping" {
			if err := writeJSON(map[string]any{"type": "pong"}); err != nil {
				return fmt.Errorf("lighter pong: %w", err)
			}
			continue
		}
		if typ == "pong" {
			continue
		}
		channel := arb5FirstString(env, "channel")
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
				book.ApplySnapshot(arb5ParseLighterLevels(ob["bids"]), arb5ParseLighterLevels(ob["asks"]), nil, nowMs)
			} else {
				book.ApplyDelta(arb5ParseLighterLevels(ob["bids"]), arb5ParseLighterLevels(ob["asks"]), nil, nil, nowMs)
			}
			bids, asks := arb5TopNFromOrderbook(book, r.BookLevels)
			r.publishBook(spec, bids, asks)
		} else if strings.Contains(channel, "market_stats") {
			ms, _ := env["market_stats"].(map[string]any)
			if ms == nil {
				continue
			}
			// Lighter WS reports current_funding_rate in PERCENTAGE (e.g. "0.0012" => 0.0012% = 0.000012 decimal)
			ratePct := arb5FirstFloat(ms, "current_funding_rate", "funding_rate")
			rate1hDec := ratePct / 100.0
			mark := arb5FirstFloat(ms, "mark_price")
			idx := arb5FirstFloat(ms, "index_price")
			nextMs := int64(arb5FirstFloat(ms, "funding_timestamp"))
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
	connCtx, cancelConn := context.WithCancel(ctx)
	defer cancelConn()
	go func() { <-connCtx.Done(); _ = conn.Close() }()

	var writeMu sync.Mutex
	writeJSON := func(v any) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		return conn.WriteJSON(v)
	}

	byRaw := make(map[string]protocol.Arb5MarketSpec, len(r.Specs))
	for _, s := range r.Specs {
		byRaw[s.RawSymbol] = s
		_ = writeJSON(map[string]any{
			"method":       "subscribe",
			"subscription": map[string]any{"type": "l2Book", "coin": s.RawSymbol},
		})
		_ = writeJSON(map[string]any{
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
			case <-connCtx.Done():
				return
			case <-pingTicker.C:
				if err := writeJSON(map[string]any{"method": "ping"}); err != nil {
					_ = conn.Close()
					return
				}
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
		ch := arb5FirstString(env, "channel")
		data, _ := env["data"].(map[string]any)
		if data == nil {
			continue
		}
		coin := arb5FirstString(data, "coin")
		spec, ok := byRaw[coin]
		if !ok {
			continue
		}
		switch ch {
		case "l2Book":
			if levels, ok := data["levels"].([]any); ok && len(levels) >= 2 {
				bids := arb5ParseBulkSide(levels[0], true)
				asks := arb5ParseBulkSide(levels[1], false)
				r.publishBook(spec, bids, asks)
			}
		case "activeAssetCtx":
			ctxMap, _ := data["ctx"].(map[string]any)
			if ctxMap == nil {
				continue
			}
			rate := arb5FirstFloat(ctxMap, "funding")
			mark := arb5FirstFloat(ctxMap, "markPx")
			idx := arb5FirstFloat(ctxMap, "oraclePx")
			r.publishFunding(spec, rate, mark, idx, 0)
		}
	}
}

// --- 4. ARCUS WS (l2Orderbook) + REST Funding Poller ---
// Matches verified protocol in risex-arcus-open/arcus_client.py & arcus-rwa-mm/src/marketdata/arcus_ws.rs.
func (r *Arb5VenueRunner) runArcusWS(ctx context.Context) error {
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, r.WsURL, nil)
	if err != nil {
		return err
	}
	defer conn.Close()
	connCtx, cancelConn := context.WithCancel(ctx)
	defer cancelConn()
	go func() { <-connCtx.Done(); _ = conn.Close() }()

	byRaw := make(map[string]protocol.Arb5MarketSpec, len(r.Specs))
	for _, s := range r.Specs {
		byRaw[s.RawSymbol] = s
		if err := conn.WriteJSON(map[string]any{
			"type":    "subscribe",
			"channel": "l2Orderbook",
			"id":      s.RawSymbol,
		}); err != nil {
			return err
		}
	}
	r.publishStatus(true, "ws_connected")

	pollCtx, cancelPoll := context.WithCancel(ctx)
	defer cancelPoll()
	go r.pollArcusFunding(pollCtx)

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
		mtype := arb5FirstString(env, "type")
		if mtype != "subscribed" && mtype != "channel_data" {
			continue
		}
		ch := arb5FirstString(env, "channel")
		if ch != "l2Orderbook" {
			continue
		}
		rawSym := arb5FirstString(env, "id")
		spec, ok := byRaw[rawSym]
		if !ok {
			continue
		}
		contents, _ := env["contents"].(map[string]any)
		if contents == nil {
			continue
		}
		bids := arb5ParseGenericSide(contents["bids"], true)
		asks := arb5ParseGenericSide(contents["asks"], false)
		r.publishBook(spec, bids, asks)
	}
}

func (r *Arb5VenueRunner) pollArcusFunding(ctx context.Context) {
	client := &http.Client{Timeout: 8 * time.Second}
	byRaw := make(map[string]protocol.Arb5MarketSpec, len(r.Specs))
	for _, s := range r.Specs {
		byRaw[s.RawSymbol] = s
	}
	pollOnce := func() {
		url := strings.TrimRight(r.RestURL, "/") + "/v1/markets"
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return
		}
		resp, err := client.Do(req)
		if err != nil {
			return
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		_ = resp.Body.Close()
		_, list, err := ParseArcusMarketsPayload(body)
		if err != nil {
			return
		}
		for _, m := range list {
			rawSym := arb5FirstString(m, "marketDisplayName", "market_display_name", "symbol", "market")
			if spec, ok := byRaw[rawSym]; ok {
				rate := arb5FirstFloat(m, "fundingRate", "nextFundingRate", "currentFundingRate", "funding_rate")
				mark := arb5FirstFloat(m, "markPrice", "mark_price")
				idx := arb5FirstFloat(m, "oraclePrice", "indexPrice", "index_price")
				if mark > 0 || idx > 0 {
					r.publishFunding(spec, rate, mark, idx, 0)
				}
			}
		}
	}
	pollOnce()
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			pollOnce()
		}
	}
}

// --- 5. RISEX WS (incremental orderbook by integer market_ids) + REST Funding Poller ---
// Matches verified protocol in risex-arcus-open/risex_client.py.
func (r *Arb5VenueRunner) runRisexWS(ctx context.Context) error {
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, r.WsURL, nil)
	if err != nil {
		return err
	}
	defer conn.Close()
	connCtx, cancelConn := context.WithCancel(ctx)
	defer cancelConn()
	go func() { <-connCtx.Done(); _ = conn.Close() }()

	byID := make(map[string]protocol.Arb5MarketSpec, len(r.Specs))
	books := make(map[string]*orderbook.LocalBook, len(r.Specs))
	marketIDsInt := make([]int, 0, len(r.Specs))
	for _, s := range r.Specs {
		byID[s.MarketID] = s
		books[s.MarketID] = orderbook.NewLocalBook(s.Symbol)
		if idInt, err := strconv.Atoi(s.MarketID); err == nil {
			marketIDsInt = append(marketIDsInt, idInt)
		}
	}
	if len(marketIDsInt) == 0 {
		return fmt.Errorf("risex has no numeric market_ids to subscribe")
	}
	if err := conn.WriteJSON(map[string]any{
		"method": "subscribe",
		"params": map[string]any{
			"channel":    "orderbook",
			"market_ids": marketIDsInt,
		},
	}); err != nil {
		return err
	}
	r.publishStatus(true, "ws_connected")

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
		if arb5FirstString(env, "channel") != "orderbook" {
			continue
		}
		data, _ := env["data"].(map[string]any)
		if data == nil {
			continue
		}
		mid := arb5FirstString(env, "market_id")
		if mid == "" {
			mid = arb5FirstString(data, "market_id")
		}
		spec, ok := byID[mid]
		if !ok {
			continue
		}
		book := books[mid]
		nowMs := uint64(time.Now().UnixMilli())
		mtype := strings.ToLower(arb5FirstString(env, "type"))
		method := strings.ToLower(arb5FirstString(env, "method"))
		if mtype == "snapshot" || method == "snapshot" {
			book.ApplySnapshot(arb5ParseRisexLevels(data["bids"]), arb5ParseRisexLevels(data["asks"]), nil, nowMs)
		} else {
			book.ApplyDelta(arb5ParseRisexLevels(data["bids"]), arb5ParseRisexLevels(data["asks"]), nil, nil, nowMs)
		}
		bids, asks := arb5TopNFromOrderbook(book, r.BookLevels)
		r.publishBook(spec, bids, asks)
	}
}

func (r *Arb5VenueRunner) pollRisexFunding(ctx context.Context) {
	client := &http.Client{Timeout: 8 * time.Second}
	byID := make(map[string]protocol.Arb5MarketSpec, len(r.Specs))
	for _, s := range r.Specs {
		byID[s.MarketID] = s
	}
	pollOnce := func() {
		url := strings.TrimRight(r.RestURL, "/") + "/v1/markets"
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return
		}
		req.Header.Set("Accept", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			return
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		_ = resp.Body.Close()
		_, list, err := ParseRisexMarketsPayload(body)
		if err != nil {
			return
		}
		for _, m := range list {
			mid := arb5FirstString(m, "market_id", "marketId", "id")
			if spec, ok := byID[mid]; ok {
				rate := arb5FirstFloat(m, "funding_rate", "next_funding_rate", "current_funding_rate", "fundingRate")
				mark := arb5FirstFloat(m, "mark_price", "markPrice")
				idx := arb5FirstFloat(m, "index_price", "oracle_price", "indexPrice")
				if mark > 0 || idx > 0 {
					r.publishFunding(spec, rate, mark, idx, 0)
				}
			}
		}
	}
	pollOnce()
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			pollOnce()
		}
	}
}

// --- Parsing helpers (arb5-prefixed to avoid package feed symbol collisions) ---

func arb5ParseBulkSide(raw any, desc bool) [][2]float64 {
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
		px := arb5FirstFloat(m, "px", "price", "p")
		sz := arb5FirstFloat(m, "sz", "size", "s", "qty")
		if px > 0 && sz > 0 {
			out = append(out, [2]float64{px, sz})
		}
	}
	arb5SortSide(out, desc)
	return out
}

func arb5ParseGenericSide(raw any, desc bool) [][2]float64 {
	arr, ok := raw.([]any)
	if !ok {
		return nil
	}
	out := make([][2]float64, 0, len(arr))
	for _, item := range arr {
		switch t := item.(type) {
		case []any:
			if len(t) >= 2 {
				px := arb5AnyFloat(t[0])
				sz := arb5AnyFloat(t[1])
				if px > 0 && sz > 0 {
					out = append(out, [2]float64{px, sz})
				}
			}
		case map[string]any:
			px := arb5FirstFloat(t, "price", "px", "p")
			sz := arb5FirstFloat(t, "size", "sz", "qty", "quantity", "s")
			if px > 0 && sz > 0 {
				out = append(out, [2]float64{px, sz})
			}
		}
	}
	arb5SortSide(out, desc)
	return out
}

func arb5ParseLighterLevels(raw any) []orderbook.Level {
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
		px := arb5FirstFloat(m, "price", "px")
		sz := arb5FirstFloat(m, "size", "sz")
		if px > 0 {
			out = append(out, orderbook.Level{
				Price: px,
				Size:  sz,
			})
		}
	}
	return out
}

func arb5ParseRisexLevels(raw any) []orderbook.Level {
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
		px := arb5FirstFloat(m, "price", "px")
		sz := arb5FirstFloat(m, "quantity", "size", "sz")
		if px > 0 {
			out = append(out, orderbook.Level{
				Price: px,
				Size:  sz,
			})
		}
	}
	return out
}

func arb5TopNFromOrderbook(b *orderbook.LocalBook, n int) (bids, asks [][2]float64) {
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

func arb5SortSide(levels [][2]float64, desc bool) {
	sort.Slice(levels, func(i, j int) bool {
		if desc {
			return levels[i][0] > levels[j][0]
		}
		return levels[i][0] < levels[j][0]
	})
}

func arb5AnyFloat(v any) float64 {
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

// --- 6. ONDO PERPS WS (depthBooksPerps) + REST Funding Poller (/v1/perps/contracts) ---
type arb5OndoDepthUpdate struct {
	Market string
	Bids   [][2]float64
	Asks   [][2]float64
}

// ParseOndoDepthMessage decodes Ondo Perps `depthBooksPerps` WS frames:
// `{"type":"update","channel":"depthBooksPerps","data":[{"market":"BTC-USD.P","asks":[...],"bids":[...]}]}`.
func ParseOndoDepthMessage(msg []byte) []arb5OndoDepthUpdate {
	var env map[string]any
	if json.Unmarshal(msg, &env) != nil {
		return nil
	}
	if arb5FirstString(env, "channel") != "depthBooksPerps" {
		return nil
	}
	arr, ok := env["data"].([]any)
	if !ok {
		return nil
	}
	out := make([]arb5OndoDepthUpdate, 0, len(arr))
	for _, item := range arr {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		mkt := arb5FirstString(m, "market")
		if mkt == "" {
			continue
		}
		bids := arb5ParseGenericSide(m["bids"], true)
		asks := arb5ParseGenericSide(m["asks"], false)
		if len(bids) > 0 && len(asks) > 0 {
			out = append(out, arb5OndoDepthUpdate{Market: mkt, Bids: bids, Asks: asks})
		}
	}
	return out
}

func (r *Arb5VenueRunner) runOndoWS(ctx context.Context) error {
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, r.WsURL, nil)
	if err != nil {
		return err
	}
	defer conn.Close()
	connCtx, cancelConn := context.WithCancel(ctx)
	defer cancelConn()
	go func() { <-connCtx.Done(); _ = conn.Close() }()

	byRaw := make(map[string]protocol.Arb5MarketSpec, len(r.Specs))
	markets := make([]string, 0, len(r.Specs))
	for _, s := range r.Specs {
		byRaw[s.RawSymbol] = s
		markets = append(markets, s.RawSymbol)
	}
	// Subscribe in chunks of 30 markets to stay well within WS frame limits.
	const chunkSize = 30
	for i := 0; i < len(markets); i += chunkSize {
		end := i + chunkSize
		if end > len(markets) {
			end = len(markets)
		}
		if err := conn.WriteJSON(map[string]any{
			"op":      "subscribe",
			"channel": "depthBooksPerps",
			"markets": markets[i:end],
		}); err != nil {
			return fmt.Errorf("ondo subscribe depthBooksPerps: %w", err)
		}
	}
	r.publishStatus(true, "ws_connected")

	pollCtx, cancelPoll := context.WithCancel(connCtx)
	defer cancelPoll()
	go r.pollOndoFunding(pollCtx)

	for {
		_ = conn.SetReadDeadline(time.Now().Add(45 * time.Second))
		_, msg, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		updates := ParseOndoDepthMessage(msg)
		for _, u := range updates {
			if spec, ok := byRaw[u.Market]; ok {
				r.publishBook(spec, u.Bids, u.Asks)
			}
		}
	}
}

func (r *Arb5VenueRunner) pollOndoFunding(ctx context.Context) {
	client := &http.Client{Timeout: 8 * time.Second}
	byRaw := make(map[string]protocol.Arb5MarketSpec, len(r.Specs))
	for _, s := range r.Specs {
		byRaw[s.RawSymbol] = s
	}
	pollOnce := func() {
		url := strings.TrimRight(r.RestURL, "/") + "/v1/perps/contracts"
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return
		}
		req.Header.Set("User-Agent", "fhft-arb5-gateway/1.0")
		resp, err := client.Do(req)
		if err != nil {
			return
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		_ = resp.Body.Close()
		var env struct {
			Success bool             `json:"success"`
			Result  []map[string]any `json:"result"`
		}
		if json.Unmarshal(body, &env) != nil || !env.Success {
			return
		}
		for _, m := range env.Result {
			rawSym := arb5FirstString(m, "market")
			spec, ok := byRaw[rawSym]
			if !ok {
				continue
			}
			rate := arb5FirstFloat(m, "fundingRate", "nextFundingRate")
			mark := arb5FirstFloat(m, "lastPrice", "indexPrice")
			idx := arb5FirstFloat(m, "indexPrice", "lastPrice")
			var nextMs int64
			if tsStr := arb5FirstString(m, "nextFundingRateTimestamp"); tsStr != "" {
				if parsed, err := time.Parse(time.RFC3339, tsStr); err == nil {
					nextMs = parsed.UnixMilli()
				}
			}
			if mark > 0 || idx > 0 {
				r.publishFunding(spec, rate, mark, idx, nextMs)
			}
		}
	}
	pollOnce()
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			pollOnce()
		}
	}
}
