package feed

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/lavinzco/fhft/go-marketdata/internal/orderbook"
	"github.com/lavinzco/fhft/go-marketdata/internal/protocol"
	"github.com/lavinzco/fhft/go-marketdata/internal/publisher"
)

const (
	qfexRotateDuration = 22 * time.Hour
	qfexPingInterval   = 15 * time.Second
	qfexIdleTimeout    = 30 * time.Second
)

// ParseQfexLevel2 extracts symbol, bids, and asks from a QFEX MDS level2 JSON message.
// Supports both array pairs ([price, size]) and object levels ({price/px/p, quantity/size/sz/q}),
// nested under data/level2 or at top-level.
func ParseQfexLevel2(raw []byte) (symbol string, bids []orderbook.Level, asks []orderbook.Level, ok bool) {
	var root map[string]any
	if err := json.Unmarshal(raw, &root); err != nil {
		return "", nil, nil, false
	}
	payload := root
	if d, exists := root["data"].(map[string]any); exists {
		payload = d
	} else if l2, exists := root["level2"].(map[string]any); exists {
		payload = l2
	}

	symbol = firstString(payload, "symbol", "s", "instrument")
	if symbol == "" {
		symbol = firstString(root, "symbol", "s")
	}
	if symbol == "" {
		return "", nil, nil, false
	}

	bidsRaw, hasBids := payload["bids"]
	if !hasBids {
		bidsRaw, hasBids = payload["bid"]
	}
	asksRaw, hasAsks := payload["asks"]
	if !hasAsks {
		asksRaw, hasAsks = payload["ask"]
	}
	if !hasBids && !hasAsks {
		return "", nil, nil, false
	}
	bids = parseBookLevels(bidsRaw)
	asks = parseBookLevels(asksRaw)
	return symbol, bids, asks, true
}

func parseBookLevels(raw any) []orderbook.Level {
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
			px, okP = firstFloat(v, "price", "px", "p")
			sz, okS = firstFloat(v, "quantity", "size", "sz", "q")
		}
		if okP && okS && px > 0 && sz > 0 {
			out = append(out, orderbook.Level{Price: px, Size: sz})
		}
	}
	return out
}

func firstString(m map[string]any, keys ...string) string {
	for _, k := range keys {
		v, ok := m[k]
		if !ok || v == nil {
			continue
		}
		switch s := v.(type) {
		case string:
			if t := strings.TrimSpace(s); t != "" {
				return t
			}
		case float64:
			return strconv.FormatFloat(s, 'f', -1, 64)
		}
	}
	return ""
}

func firstFloat(m map[string]any, keys ...string) (float64, bool) {
	for _, k := range keys {
		if v, ok := m[k]; ok {
			if f, okF := parseFloat(v); okF {
				return f, true
			}
		}
	}
	return 0, false
}

func parseFloat(v any) (float64, bool) {
	switch t := v.(type) {
	case float64:
		return t, true
	case int64:
		return float64(t), true
	case json.Number:
		f, err := t.Float64()
		return f, err == nil
	case string:
		s := strings.TrimSpace(t)
		if s == "" {
			return 0, false
		}
		f, err := strconv.ParseFloat(s, 64)
		return f, err == nil
	default:
		return 0, false
	}
}

func nowMs() uint64 {
	return uint64(time.Now().UnixMilli())
}

// RunQfexMdsFeed connects to QFEX public market data WS (wss://mds.qfex.com), maintains
// local L2 books, and publishes normalized qfex_bbo + feed_status events until ctx is canceled.
func RunQfexMdsFeed(
	ctx context.Context,
	wsURL string,
	symbols []string,
	depthLevels int,
	store *orderbook.Store,
	pub publisher.Publisher,
) {
	backoff := 500 * time.Millisecond
	dialer := websocket.Dialer{
		HandshakeTimeout: 10 * time.Second,
	}

	for {
		if ctx.Err() != nil {
			return
		}
		store.ResetAll()
		_ = pub.Publish(protocol.FeedStatusEvent{
			Type:      "feed_status",
			Venue:     "qfex_mds",
			Connected: false,
			WsRecvMs:  nowMs(),
			Reason:    "connecting",
		})

		slog.Info("connecting QFEX MDS WS", "url", wsURL, "symbols", symbols)
		conn, _, err := dialer.DialContext(ctx, wsURL, nil)
		if err != nil {
			slog.Warn("QFEX MDS WS dial failed", "err", err, "backoff", backoff)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			backoff = min(backoff*2, 10*time.Second)
			continue
		}

		backoff = 500 * time.Millisecond
		subMsg := map[string]any{
			"type":     "subscribe",
			"channels": []string{"level2"},
			"symbols":  symbols,
		}
		if err := conn.WriteJSON(subMsg); err != nil {
			slog.Warn("QFEX MDS WS subscribe failed", "err", err)
			_ = conn.Close()
			continue
		}
		slog.Info("QFEX MDS WS subscribed", "symbols", symbols)
		_ = pub.Publish(protocol.FeedStatusEvent{
			Type:      "feed_status",
			Venue:     "qfex_mds",
			Connected: true,
			WsRecvMs:  nowMs(),
			Reason:    "connected",
		})

		err = serveQfexConn(ctx, conn, depthLevels, store, pub)
		_ = conn.Close()
		store.ResetAll()
		_ = pub.Publish(protocol.FeedStatusEvent{
			Type:      "feed_status",
			Venue:     "qfex_mds",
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
		backoff = min(backoff*2, 10*time.Second)
	}
}

func serveQfexConn(
	ctx context.Context,
	conn *websocket.Conn,
	depthLevels int,
	store *orderbook.Store,
	pub publisher.Publisher,
) error {
	connCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var writeMu = make(chan struct{}, 1)
	writeMu <- struct{}{}
	sendPing := func() error {
		<-writeMu
		defer func() { writeMu <- struct{}{} }()
		return conn.WriteControl(websocket.PingMessage, []byte("qfex-mds"), time.Now().Add(5*time.Second))
	}

	conn.SetPongHandler(func(string) error {
		_ = conn.SetReadDeadline(time.Now().Add(qfexIdleTimeout))
		return nil
	})
	_ = conn.SetReadDeadline(time.Now().Add(qfexIdleTimeout))

	// Heartbeat + 22h proactive rotation goroutine.
	errCh := make(chan error, 1)
	go func() {
		pingTicker := time.NewTicker(qfexPingInterval)
		defer pingTicker.Stop()
		rotateTimer := time.NewTimer(qfexRotateDuration)
		defer rotateTimer.Stop()
		for {
			select {
			case <-connCtx.Done():
				return
			case <-rotateTimer.C:
				slog.Info("QFEX MDS WS reached 22h rotation")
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
		_ = conn.SetReadDeadline(time.Now().Add(qfexIdleTimeout))
		if msgType != websocket.TextMessage {
			continue
		}
		sym, bids, asks, ok := ParseQfexLevel2(data)
		if !ok {
			continue
		}
		recv := nowMs()
		var ev *protocol.QfexBboEvent
		invalidBook := false
		store.WithBook(sym, func(b *orderbook.LocalBook) {
			b.ApplySnapshot(bids, asks, nil, recv)
			bb, bbSz, ba, baSz, mid, spreadBps, valid := b.TopOfBook()
			if !valid {
				b.Reset()
				invalidBook = true
				return
			}
			topBids, topAsks := b.TopLevels(depthLevels)
			ev = &protocol.QfexBboEvent{
				Type:        "qfex_bbo",
				Symbol:      sym,
				BestBid:     orderbook.FormatDecimal(bb),
				BestBidQty:  orderbook.FormatDecimal(bbSz),
				BestAsk:     orderbook.FormatDecimal(ba),
				BestAskQty:  orderbook.FormatDecimal(baSz),
				Mid:         orderbook.FormatDecimal(mid),
				SpreadBps:   fmt.Sprintf("%.4f", spreadBps),
				Bids:        topBids,
				Asks:        topAsks,
				DepthLevels: depthLevels,
				RecvMs:      recv,
				Seq:         pub.NextSeq(),
			}
		})
		if invalidBook {
			_ = pub.Publish(protocol.FeedStatusEvent{
				Type:      "feed_status",
				Venue:     "qfex_mds",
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
