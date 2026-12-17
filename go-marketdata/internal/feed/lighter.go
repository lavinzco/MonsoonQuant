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
)

// ResolveLighterMarketIDs dynamically maps active Lighter market_id -> QFEX symbol
// (including commodity aliases SILVER->XAG, GOLD->XAU, CL->WTI, BRENT->BRENTOIL)
// with fallback to configured static market IDs.
func ResolveLighterMarketIDs(raw []byte, qfexSymbols []string, fallbacks map[string]uint64) map[uint64]string {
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

	out := make(map[uint64]string, len(qfexSymbols))
	for _, sym := range qfexSymbols {
		upper := strings.ToUpper(strings.TrimSpace(sym))
		stripped := strings.TrimSuffix(upper, "-USD")
		alias := aliases[stripped]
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
		if isExplicitlyInactive(upper, stripped, alias) {
			slog.Warn("Lighter market explicitly inactive; skipping fallback subscription", "symbol", sym)
			continue
		}
		if mid, ok := fallbacks[sym]; ok && mid > 0 {
			out[mid] = sym
		}
	}
	return out
}

func parseLighterChannelID(channel string) (uint64, bool) {
	if rest, ok := strings.CutPrefix(channel, "order_book:"); ok {
		id, err := strconv.ParseUint(rest, 10, 64)
		return id, err == nil
	}
	if rest, ok := strings.CutPrefix(channel, "order_book/"); ok {
		id, err := strconv.ParseUint(rest, 10, 64)
		return id, err == nil
	}
	return 0, false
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

// RunLighterFeed connects to Lighter mainnet WS, resolves market IDs dynamically, maintains
// nonce-checked L2 orderbooks, heals silent channels, and publishes normalized lighter_book events.
func RunLighterFeed(
	ctx context.Context,
	restDetailsURL string,
	wsURL string,
	symbols []string,
	fallbacks map[string]uint64,
	store *orderbook.Store,
	pub publisher.Publisher,
) {
	httpClient := &http.Client{Timeout: 8 * time.Second}
	dialer := websocket.Dialer{HandshakeTimeout: 10 * time.Second}
	backoff := 500 * time.Millisecond

	for {
		if ctx.Err() != nil {
			return
		}

		idToSymbol := fetchLighterMarketMap(ctx, httpClient, restDetailsURL, symbols, fallbacks)
		if len(idToSymbol) == 0 {
			slog.Warn("no active Lighter markets matched", "symbols", symbols, "backoff", backoff)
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

		slog.Info("connecting Lighter fast-anchor WS", "url", wsURL, "markets", idToSymbol)
		conn, _, err := dialer.DialContext(ctx, wsURL, nil)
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
				slog.Warn("Lighter WS subscribe failed", "market_id", mid, "err", err)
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
		slog.Info("Lighter fast-anchor WS subscribed", "markets", idToSymbol)

		err = serveLighterConn(ctx, conn, idToSymbol, store, pub)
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
	fallbacks map[string]uint64,
) map[uint64]string {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err == nil {
		req.Header.Set("User-Agent", "fhft-go-marketdata/0.1")
		if resp, err := client.Do(req); err == nil {
			defer resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				var raw json.RawMessage
				if err := json.NewDecoder(resp.Body).Decode(&raw); err == nil {
					return ResolveLighterMarketIDs(raw, symbols, fallbacks)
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
		marketID, okID := parseLighterChannelID(chStr)
		if !okID {
			continue
		}
		sym, okSym := idToSymbol[marketID]
		if !okSym {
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
		var ev *protocol.LighterBookEvent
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
			bb, bbSz, ba, baSz, mid, spreadBps, valid := b.TopOfBook()
			if !valid {
				invalidBook = true
				return
			}
			ret50, ok50 := b.CausalReturnBps(recv, 50)
			ret150 := b.FastAnchorRet150Bps(recv)
			ret500, ok500 := b.CausalReturnBps(recv, 500)
			ret150Str := fmt.Sprintf("%.4f", ret150)

			ev = &protocol.LighterBookEvent{
				Type:        "lighter_book",
				Symbol:      sym,
				MarketID:    marketID,
				BestBid:     orderbook.FormatDecimal(bb),
				BestBidQty:  orderbook.FormatDecimal(bbSz),
				BestAsk:     orderbook.FormatDecimal(ba),
				BestAskQty:  orderbook.FormatDecimal(baSz),
				Mid:         orderbook.FormatDecimal(mid),
				SpreadBps:   fmt.Sprintf("%.4f", spreadBps),
				Ret50msBps:  formatOptBps(ret50, ok50),
				Ret150msBps: &ret150Str,
				Ret500msBps: formatOptBps(ret500, ok500),
				Nonce:       nonce,
				RecvMs:      recv,
				WsRecvMs:    recv,
				Seq:         pub.NextSeq(),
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
		} else if ev != nil {
			_ = pub.Publish(ev)
		}
	}
}
