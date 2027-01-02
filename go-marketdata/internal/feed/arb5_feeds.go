package feed

import (
	"bytes"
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
	Venue                string
	RestURL              string
	WsURL                string
	Hip3Dex              string
	Specs                []protocol.Arb5MarketSpec
	BookLevels           int
	Pub                  publisher.Publisher
	ResubSnapshotTimeout time.Duration
}

func (r *Arb5VenueRunner) resubSnapshotTimeout() time.Duration {
	if r.ResubSnapshotTimeout > 0 {
		return r.ResubSnapshotTimeout
	}
	return 10 * time.Second
}

func decodeJSONUseNumber(raw []byte, out any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	return dec.Decode(out)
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

func (r *Arb5VenueRunner) publishSymbolStatus(symbol string, connected bool, reason string) {
	_ = r.Pub.Publish(protocol.FeedStatusEvent{
		Type:      protocol.TypeFeedStatus,
		Venue:     r.Venue,
		Connected: connected,
		Symbol:    symbol,
		Reason:    reason,
		WsRecvMs:  uint64(time.Now().UnixMilli()),
	})
}

func (r *Arb5VenueRunner) publishBook(spec protocol.Arb5MarketSpec, bids, asks [][2]float64) {
	r.publishBookWithTs(spec, bids, asks, 0)
}

func (r *Arb5VenueRunner) publishBookWithTs(spec protocol.Arb5MarketSpec, bids, asks [][2]float64, exchangeTsMs int64) {
	if len(bids) == 0 || len(asks) == 0 {
		r.publishSymbolStatus(spec.Symbol, true, "book_empty_side")
		return
	}
	bestBid, bestBidSz := bids[0][0], bids[0][1]
	bestAsk, bestAskSz := asks[0][0], asks[0][1]
	if math.IsNaN(bestBid) || math.IsInf(bestBid, 0) ||
		math.IsNaN(bestAsk) || math.IsInf(bestAsk, 0) ||
		math.IsNaN(bestBidSz) || math.IsInf(bestBidSz, 0) ||
		math.IsNaN(bestAskSz) || math.IsInf(bestAskSz, 0) ||
		bestBid <= 0 || bestAsk <= 0 || bestBidSz <= 0 || bestAskSz <= 0 ||
		bestAsk <= bestBid {
		r.publishSymbolStatus(spec.Symbol, true, "book_invalid_or_crossed")
		return
	}
	mid := 0.5 * (bestBid + bestAsk)
	spreadBps := (bestAsk - bestBid) / mid * 10000.0
	if math.IsNaN(mid) || math.IsInf(mid, 0) || math.IsNaN(spreadBps) || math.IsInf(spreadBps, 0) {
		r.publishSymbolStatus(spec.Symbol, true, "book_non_finite")
		return
	}
	if len(bids) > r.BookLevels {
		bids = bids[:r.BookLevels]
	}
	if len(asks) > r.BookLevels {
		asks = asks[:r.BookLevels]
	}
	_ = r.Pub.Publish(protocol.Arb5BookEvent{
		Type:         protocol.TypeArb5Book,
		Venue:        r.Venue,
		Symbol:       spec.Symbol,
		RawSymbol:    spec.RawSymbol,
		MarketID:     spec.MarketID,
		Bids:         bids,
		Asks:         asks,
		Mid:          mid,
		SpreadBps:    spreadBps,
		ExchangeTsMs: protocol.NormalizeExchangeTsMs(exchangeTsMs),
		RecvMs:       time.Now().UnixMilli(),
	})
}

func (r *Arb5VenueRunner) publishFunding(spec protocol.Arb5MarketSpec, rate1hDec, markPx, indexPx float64, nextFundingMs int64) {
	r.publishFundingWithTs(spec, rate1hDec, markPx, indexPx, nextFundingMs, 0)
}

func (r *Arb5VenueRunner) publishFundingWithTs(spec protocol.Arb5MarketSpec, rate1hDec, markPx, indexPx float64, nextFundingMs, exchangeTsMs int64) {
	if math.IsNaN(rate1hDec) || math.IsInf(rate1hDec, 0) {
		return
	}
	mult := spec.ContractMultiplier
	if math.IsNaN(mult) || math.IsInf(mult, 0) || mult < 0 {
		r.publishSymbolStatus(spec.Symbol, true, "invalid_contract_multiplier")
		return
	}
	if mult == 0 {
		mult = 1.0
	}
	intervalH := spec.FundingIntervalH
	if math.IsNaN(intervalH) || math.IsInf(intervalH, 0) || intervalH < 0 {
		r.publishSymbolStatus(spec.Symbol, true, "invalid_funding_interval")
		return
	}
	intervalSec := spec.FundingIntervalSec
	if intervalSec <= 0 && intervalH > 0 {
		intervalSec = int64(math.Round(intervalH * 3600.0))
	}
	if intervalSec <= 0 {
		intervalSec = 3600
		intervalH = 1.0
	} else if intervalH == 0 {
		intervalH = float64(intervalSec) / 3600.0
	}
	recvMs := time.Now().UnixMilli()
	normNextMs := protocol.NormalizeExchangeTsMs(nextFundingMs)
	if normNextMs == 0 {
		normNextMs = protocol.NextFundingBoundaryMs(recvMs, intervalSec)
	}
	priceDec := spec.PriceDecimals
	if priceDec == 0 && spec.TickSize > 0 {
		priceDec = protocol.DecimalsFromIncrement(spec.TickSize)
	}
	qtyDec := spec.QtyDecimals
	if qtyDec == 0 && spec.StepSize > 0 {
		qtyDec = protocol.DecimalsFromIncrement(spec.StepSize)
	}
	_ = r.Pub.Publish(protocol.Arb5FundingEvent{
		Type:               protocol.TypeArb5Funding,
		Venue:              r.Venue,
		Symbol:             spec.Symbol,
		RawSymbol:          spec.RawSymbol,
		MarketID:           spec.MarketID,
		Category:           spec.Category,
		ContractMultiplier: mult,
		Rate1hDec:          rate1hDec,
		MarkPx:             markPx,
		IndexPx:            indexPx,
		FundingIntervalH:   intervalH,
		FundingIntervalSec: intervalSec,
		NextFundingMs:      normNextMs,
		TickSize:           spec.TickSize,
		StepSize:           spec.StepSize,
		PriceDecimals:      priceDec,
		QtyDecimals:        qtyDec,
		MinQty:             spec.MinQty,
		MinNotional:        spec.MinNotional,
		GrowthMode:         spec.GrowthMode,
		ExchangeTsMs:       protocol.NormalizeExchangeTsMs(exchangeTsMs),
		RecvMs:             recvMs,
	})
}

func arb5FirstTsMs(m map[string]any, keys ...string) int64 {
	if m == nil {
		return 0
	}
	for _, k := range keys {
		v, ok := m[k]
		if !ok || v == nil {
			continue
		}
		if p := parseInt64Ptr(v); p != nil {
			if ms := protocol.NormalizeExchangeTsMs(*p); ms > 0 {
				return ms
			}
		}
		if s, ok := v.(string); ok {
			if parsed, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(s)); err == nil {
				return parsed.UnixMilli()
			}
		}
	}
	return 0
}

// --- 1. BULK Exchange WS ---
type arb5BulkParsed struct {
	IsPing       bool
	Kind         string // "book" | "funding"
	RawSym       string
	Bids         [][2]float64
	Asks         [][2]float64
	Rate1h       float64
	MarkPx       float64
	IndexPx      float64
	ExchangeTsMs int64
}

// ParseBulkWSMessage decodes BULK WS frames where payloads live under data.book / data.ticker
// (falling back to top-level data when unnested).
func ParseBulkWSMessage(msg []byte) (arb5BulkParsed, bool) {
	var env map[string]any
	if decodeJSONUseNumber(msg, &env) != nil {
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
		exchTs := arb5FirstTsMs(payload, "timestamp", "ts", "time")
		if exchTs == 0 {
			exchTs = arb5FirstTsMs(data, "timestamp", "ts", "time")
		}
		return arb5BulkParsed{
			Kind:         "book",
			RawSym:       rawSym,
			Bids:         bids,
			Asks:         asks,
			ExchangeTsMs: exchTs,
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
		exchTs := arb5FirstTsMs(payload, "timestamp", "ts", "time")
		if exchTs == 0 {
			exchTs = arb5FirstTsMs(data, "timestamp", "ts", "time")
		}
		return arb5BulkParsed{
			Kind:         "funding",
			RawSym:       rawSym,
			Rate1h:       arb5FirstFloat(payload, "fundingRate", "funding_rate"),
			MarkPx:       arb5FirstFloat(payload, "markPrice", "mark_price"),
			IndexPx:      arb5FirstFloat(payload, "oraclePrice", "indexPrice", "index_price"),
			ExchangeTsMs: exchTs,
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
			r.publishBookWithTs(spec, parsed.Bids, parsed.Asks, parsed.ExchangeTsMs)
		case "funding":
			r.publishFundingWithTs(spec, parsed.Rate1h, parsed.MarkPx, parsed.IndexPx, 0, parsed.ExchangeTsMs)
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
	waitingSnapshot := make(map[string]bool, len(r.Specs))
	resubSince := make(map[string]time.Time, len(r.Specs))
	missingNonceRetries := make(map[string]int, len(r.Specs))
	const maxMissingNonceRetries = 2
	subStart := time.Now()
	for _, s := range r.Specs {
		byID[s.MarketID] = s
		books[s.MarketID] = orderbook.NewLocalBook(s.Symbol)
		waitingSnapshot[s.MarketID] = true
		resubSince[s.MarketID] = subStart
		if err := writeJSON(map[string]any{"type": "subscribe", "channel": "order_book/" + s.MarketID}); err != nil {
			return fmt.Errorf("lighter subscribe order_book/%s: %w", s.MarketID, err)
		}
		if err := writeJSON(map[string]any{"type": "subscribe", "channel": "market_stats/" + s.MarketID}); err != nil {
			return fmt.Errorf("lighter subscribe market_stats/%s: %w", s.MarketID, err)
		}
	}
	r.publishStatus(true, "ws_connected")

	resubTimeout := r.resubSnapshotTimeout()
	checkPendingSnapshots := func() error {
		now := time.Now()
		for mid, waiting := range waitingSnapshot {
			if !waiting {
				continue
			}
			if since, ok := resubSince[mid]; ok && now.Sub(since) >= resubTimeout {
				spec := byID[mid]
				return fmt.Errorf("lighter snapshot timeout waiting for %s (market_id=%s) after %v", spec.Symbol, mid, now.Sub(since))
			}
		}
		return nil
	}
	nextReadDeadline := func() time.Time {
		dl := time.Now().Add(lighterReadTimeout)
		for mid, waiting := range waitingSnapshot {
			if !waiting {
				continue
			}
			if since, ok := resubSince[mid]; ok {
				cand := since.Add(resubTimeout)
				if cand.Before(dl) {
					dl = cand
				}
			}
		}
		return dl
	}
	triggerLighterResub := func(mid string, spec protocol.Arb5MarketSpec, reason string, forceSend bool) error {
		books[mid].Reset()
		if waitingSnapshot[mid] && !forceSend {
			return nil
		}
		waitingSnapshot[mid] = true
		if _, alreadyWaiting := resubSince[mid]; !alreadyWaiting {
			resubSince[mid] = time.Now()
		}
		r.publishSymbolStatus(spec.Symbol, true, reason)
		ch := "order_book/" + mid
		_ = writeJSON(map[string]any{"type": "unsubscribe", "channel": ch})
		if err := writeJSON(map[string]any{"type": "subscribe", "channel": ch}); err != nil {
			return fmt.Errorf("lighter resubscribe %s: %w", ch, err)
		}
		return nil
	}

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
		if err := checkPendingSnapshots(); err != nil {
			return err
		}
		_ = conn.SetReadDeadline(nextReadDeadline())
		_, msg, err := conn.ReadMessage()
		if err != nil {
			if snapErr := checkPendingSnapshots(); snapErr != nil {
				return snapErr
			}
			select {
			case pErr := <-pingErrCh:
				return pErr
			default:
				return err
			}
		}
		var env map[string]any
		if decodeJSONUseNumber(msg, &env) != nil {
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
			bidsIn := arb5ParseLighterLevels(ob["bids"])
			asksIn := arb5ParseLighterLevels(ob["asks"])
			nonce := parseInt64Ptr(ob["nonce"])
			beginNonce := parseInt64Ptr(ob["begin_nonce"])
			if strings.HasPrefix(typ, "subscribed") {
				if nonce == nil {
					missingNonceRetries[mid]++
					slog.Warn("arb5 lighter orderbook snapshot missing nonce; rejecting and resubscribing",
						"symbol", spec.Symbol, "market_id", mid, "attempt", missingNonceRetries[mid])
					if missingNonceRetries[mid] > maxMissingNonceRetries {
						r.publishSymbolStatus(spec.Symbol, true, "snapshot_missing_nonce_reconnect")
						return fmt.Errorf(
							"lighter repeated snapshots missing nonce for %s (market_id=%s) after %d attempts",
							spec.Symbol, mid, missingNonceRetries[mid],
						)
					}
					if err := triggerLighterResub(mid, spec, "snapshot_missing_nonce", true); err != nil {
						return err
					}
					continue
				}
				if !book.ApplySnapshot(bidsIn, asksIn, nonce, nowMs) {
					r.publishSymbolStatus(spec.Symbol, true, "book_invalid")
					continue
				}
				waitingSnapshot[mid] = false
				delete(resubSince, mid)
				delete(missingNonceRetries, mid)
			} else {
				if waitingSnapshot[mid] {
					// Ignore in-flight stale deltas while waiting for the resubscribed snapshot.
					continue
				}
				if !book.ApplyDelta(bidsIn, asksIn, beginNonce, nonce, nowMs) {
					slog.Warn("arb5 lighter orderbook nonce gap or uninitialized delta; resetting and resubscribing",
						"symbol", spec.Symbol, "market_id", mid, "begin_nonce", beginNonce, "nonce", nonce)
					if err := triggerLighterResub(mid, spec, "nonce_gap_resub", false); err != nil {
						return err
					}
					continue
				}
			}
			if _, _, _, _, _, _, valid := book.TopOfBook(); !valid {
				r.publishSymbolStatus(spec.Symbol, true, "book_invalid")
				continue
			}
			bids, asks := arb5TopNFromOrderbook(book, r.BookLevels)
			exchTs := arb5FirstTsMs(ob, "timestamp", "ts")
			if exchTs == 0 {
				exchTs = arb5FirstTsMs(env, "timestamp", "ts")
			}
			r.publishBookWithTs(spec, bids, asks, exchTs)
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
			nextMs := arb5FirstTsMs(ms, "funding_timestamp", "next_funding_timestamp")
			exchTs := arb5FirstTsMs(ms, "timestamp", "ts")
			if exchTs == 0 {
				exchTs = arb5FirstTsMs(env, "timestamp", "ts")
			}
			r.publishFundingWithTs(spec, rate1hDec, mark, idx, nextMs, exchTs)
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
				exchTs := arb5FirstTsMs(data, "time", "timestamp", "ts")
				r.publishBookWithTs(spec, bids, asks, exchTs)
			}
		case "activeAssetCtx":
			ctxMap, _ := data["ctx"].(map[string]any)
			if ctxMap == nil {
				continue
			}
			rate := arb5FirstFloat(ctxMap, "funding")
			mark := arb5FirstFloat(ctxMap, "markPx")
			idx := arb5FirstFloat(ctxMap, "oraclePx")
			exchTs := arb5FirstTsMs(data, "time", "timestamp", "ts")
			r.publishFundingWithTs(spec, rate, mark, idx, 0, exchTs)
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
		exchTs := arb5FirstTsMs(contents, "timestamp", "ts", "time")
		if exchTs == 0 {
			exchTs = arb5FirstTsMs(env, "timestamp", "ts", "time")
		}
		r.publishBookWithTs(spec, bids, asks, exchTs)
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
	lastSeq := make(map[string]int64, len(r.Specs))
	hasSeq := make(map[string]bool, len(r.Specs))
	waitingSnapshot := make(map[string]bool, len(r.Specs))
	resubSince := make(map[string]time.Time, len(r.Specs))
	marketIDsInt := make([]int, 0, len(r.Specs))
	subStart := time.Now()
	for _, s := range r.Specs {
		byID[s.MarketID] = s
		books[s.MarketID] = orderbook.NewLocalBook(s.Symbol)
		waitingSnapshot[s.MarketID] = true
		resubSince[s.MarketID] = subStart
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

	const risexReadTimeout = 45 * time.Second
	resubTimeout := r.resubSnapshotTimeout()
	checkPendingSnapshots := func() error {
		now := time.Now()
		for mid, waiting := range waitingSnapshot {
			if !waiting {
				continue
			}
			if since, ok := resubSince[mid]; ok && now.Sub(since) >= resubTimeout {
				spec := byID[mid]
				return fmt.Errorf("risex snapshot timeout waiting for %s (market_id=%s) after %v", spec.Symbol, mid, now.Sub(since))
			}
		}
		return nil
	}
	nextReadDeadline := func() time.Time {
		dl := time.Now().Add(risexReadTimeout)
		for mid, waiting := range waitingSnapshot {
			if !waiting {
				continue
			}
			if since, ok := resubSince[mid]; ok {
				cand := since.Add(resubTimeout)
				if cand.Before(dl) {
					dl = cand
				}
			}
		}
		return dl
	}
	triggerRisexResub := func(mid string, spec protocol.Arb5MarketSpec, reason string) error {
		books[mid].Reset()
		delete(lastSeq, mid)
		delete(hasSeq, mid)
		if waitingSnapshot[mid] {
			return nil
		}
		waitingSnapshot[mid] = true
		resubSince[mid] = time.Now()
		r.publishSymbolStatus(spec.Symbol, true, reason)
		if idInt, errConv := strconv.Atoi(mid); errConv == nil {
			_ = conn.WriteJSON(map[string]any{
				"method": "unsubscribe",
				"params": map[string]any{"channel": "orderbook", "market_ids": []int{idInt}},
			})
			if errSub := conn.WriteJSON(map[string]any{
				"method": "subscribe",
				"params": map[string]any{"channel": "orderbook", "market_ids": []int{idInt}},
			}); errSub != nil {
				return fmt.Errorf("risex resubscribe %s: %w", mid, errSub)
			}
		}
		return nil
	}

	pollCtx, cancelPoll := context.WithCancel(ctx)
	defer cancelPoll()
	if strings.TrimSpace(r.RestURL) != "" {
		go r.pollRisexFunding(pollCtx)
	}

	for {
		if err := checkPendingSnapshots(); err != nil {
			return err
		}
		_ = conn.SetReadDeadline(nextReadDeadline())
		_, msg, err := conn.ReadMessage()
		if err != nil {
			if snapErr := checkPendingSnapshots(); snapErr != nil {
				return snapErr
			}
			return err
		}
		var env map[string]any
		if decodeJSONUseNumber(msg, &env) != nil {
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
		seqPtr := parseInt64Ptr(data["sequence"])
		if seqPtr == nil {
			seqPtr = parseInt64Ptr(data["seq"])
		}
		if seqPtr == nil {
			seqPtr = parseInt64Ptr(env["sequence"])
		}
		if mtype == "snapshot" || method == "snapshot" {
			if !book.ApplySnapshot(arb5ParseRisexLevels(data["bids"]), arb5ParseRisexLevels(data["asks"]), nil, nowMs) {
				r.publishSymbolStatus(spec.Symbol, true, "book_invalid")
				continue
			}
			waitingSnapshot[mid] = false
			delete(resubSince, mid)
			if seqPtr != nil {
				lastSeq[mid] = *seqPtr
				hasSeq[mid] = true
			} else {
				delete(lastSeq, mid)
				delete(hasSeq, mid)
			}
		} else {
			if waitingSnapshot[mid] || !book.Initialized {
				continue
			}
			if hasSeq[mid] && seqPtr == nil {
				slog.Warn("arb5 risex orderbook delta missing sequence on sequenced book; resetting and resubscribing",
					"symbol", spec.Symbol, "market_id", mid, "prev_seq", lastSeq[mid])
				if err := triggerRisexResub(mid, spec, "missing_sequence_resub"); err != nil {
					return err
				}
				continue
			}
			if seqPtr != nil {
				if hasSeq[mid] {
					prev := lastSeq[mid]
					if *seqPtr <= prev {
						continue
					}
					if *seqPtr > prev+1 {
						slog.Warn("arb5 risex orderbook sequence gap; resetting and resubscribing",
							"symbol", spec.Symbol, "market_id", mid, "prev_seq", prev, "got_seq", *seqPtr)
						if err := triggerRisexResub(mid, spec, "sequence_gap_resub"); err != nil {
							return err
						}
						continue
					}
				}
				lastSeq[mid] = *seqPtr
				hasSeq[mid] = true
			}
			if !book.ApplyDelta(arb5ParseRisexLevels(data["bids"]), arb5ParseRisexLevels(data["asks"]), nil, nil, nowMs) {
				if err := triggerRisexResub(mid, spec, "book_delta_rejected"); err != nil {
					return err
				}
				continue
			}
		}
		if _, _, _, _, _, _, valid := book.TopOfBook(); !valid {
			r.publishSymbolStatus(spec.Symbol, true, "book_invalid")
			continue
		}
		bids, asks := arb5TopNFromOrderbook(book, r.BookLevels)
		exchTs := arb5FirstTsMs(data, "timestamp", "ts", "time")
		if exchTs == 0 {
			exchTs = arb5FirstTsMs(env, "timestamp", "ts", "time")
		}
		r.publishBookWithTs(spec, bids, asks, exchTs)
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
	case json.Number:
		f, _ := t.Float64()
		return f
	case string:
		f, _ := strconv.ParseFloat(strings.TrimSpace(t), 64)
		return f
	default:
		return 0
	}
}

// --- 6. ONDO PERPS WS (depthBooksPerps) + REST Funding Poller (/v1/perps/contracts) ---
type arb5OndoDepthUpdate struct {
	Market       string
	Bids         [][2]float64
	Asks         [][2]float64
	ExchangeTsMs int64
}

// ParseOndoDepthMessage decodes Ondo Perps `depthBooksPerps` WS frames:
// `{"type":"update","channel":"depthBooksPerps","data":[{"market":"BTC-USD.P","asks":[...],"bids":[...]}]}`.
func ParseOndoDepthMessage(msg []byte) []arb5OndoDepthUpdate {
	var env map[string]any
	if decodeJSONUseNumber(msg, &env) != nil {
		return nil
	}
	if arb5FirstString(env, "channel") != "depthBooksPerps" {
		return nil
	}
	envTs := arb5FirstTsMs(env, "timestamp", "ts", "time")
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
		exchTs := arb5FirstTsMs(m, "timestamp", "ts", "time")
		if exchTs == 0 {
			exchTs = envTs
		}
		if len(bids) > 0 && len(asks) > 0 {
			out = append(out, arb5OndoDepthUpdate{Market: mkt, Bids: bids, Asks: asks, ExchangeTsMs: exchTs})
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
				r.publishBookWithTs(spec, u.Bids, u.Asks, u.ExchangeTsMs)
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
			exchTs := arb5FirstTsMs(m, "timestamp", "updatedAt", "ts")
			if mark > 0 || idx > 0 {
				r.publishFundingWithTs(spec, rate, mark, idx, nextMs, exchTs)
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
