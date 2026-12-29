package venuereadonly

import (
	"crypto/ed25519"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const testBaseNowMs int64 = 1_700_000_000_000

func fixedTestClock(tsMs int64) func() time.Time {
	return func() time.Time { return time.UnixMilli(tsMs) }
}

var testUpgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

// --- 1. Local Mock BULK HTTP + WS Server (127.0.0.1:0) ---

type mockBulkServer struct {
	srv         *httptest.Server
	pubKey      ed25519.PublicKey
	accountID   string
	mu          sync.Mutex
	mode        string // "ok" | "401" | "429" | "500" | "cross_account" | "dup_oid" | "cursor_loop" | "broken_page" | "overflow" | "bad_json" | "missing_price"
	wsStep      int
	wsDropped   bool
	restCalls   int
	authChecked int
}

func newMockBulkServer(pub ed25519.PublicKey, accountID string) *mockBulkServer {
	m := &mockBulkServer{pubKey: pub, accountID: accountID, mode: "ok"}
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/account", m.handleAccount)
	mux.HandleFunc("/ws", m.handleWS)
	m.srv = httptest.NewServer(mux)
	return m
}

func (m *mockBulkServer) restURL() string { return m.srv.URL }
func (m *mockBulkServer) wsURL() string   { return "ws" + strings.TrimPrefix(m.srv.URL, "http") + "/ws" }
func (m *mockBulkServer) close()          { m.srv.Close() }

func (m *mockBulkServer) handleAccount(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	tsStr := r.Header.Get("X-BULK-TIMESTAMP")
	nonce := r.Header.Get("X-BULK-NONCE")
	sig := r.Header.Get("X-BULK-SIGNATURE")
	pk := r.Header.Get("X-BULK-PUBKEY")
	tsMs, err := strconv.ParseInt(tsStr, 10, 64)
	if err != nil || pk != m.accountID || !VerifyBulkReadOnlyEd25519(m.pubKey, pk, tsMs, nonce, body, sig) {
		http.Error(w, `{"error":"invalid bulk ed25519 signature"}`, http.StatusUnauthorized)
		return
	}

	m.mu.Lock()
	mode := m.mode
	m.restCalls++
	m.authChecked++
	wsDropped := m.wsDropped
	m.mu.Unlock()

	switch mode {
	case "401":
		http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
		return
	case "429":
		w.Header().Set("Retry-After", "2")
		http.Error(w, `{"error":"rate limited","retryAfterMs":2500}`, http.StatusTooManyRequests)
		return
	case "500":
		http.Error(w, `{"error":"internal error"}`, http.StatusInternalServerError)
		return
	case "bad_json":
		_, _ = w.Write([]byte("{broken"))
		return
	}

	var req map[string]any
	_ = json.Unmarshal(body, &req)
	typ, _ := req["type"].(string)
	w.Header().Set("Content-Type", "application/json")

	switch typ {
	case "fullAccount":
		acct := m.accountID
		if mode == "cross_account" {
			acct = "OTHER_ACCOUNT_PUBKEY"
		}
		openOrders := []map[string]any{
			{"orderId": "bulk-oid-1", "clientOrderId": "cid-bulk-1", "symbol": "SOL-USD", "side": "buy", "originalSize": "2.0", "size": "1.5", "executedSize": "0.5", "price": "185.10", "vwap": "185.05", "status": "partiallyFilled", "fee": "0.05"},
		}
		if mode == "dup_oid" {
			openOrders = append(openOrders, map[string]any{"orderId": "bulk-oid-1", "clientOrderId": "cid-bulk-2", "symbol": "SOL-USD", "side": "buy", "size": "1.0"})
		}
		if mode == "non_canonical_cid" {
			openOrders[0]["clientOrderId"] = " cid-bulk-1 "
		}
		posSize := "2.5"
		if mode == "overflow" {
			posSize = "99999999999999999999999.99"
		}
		positions := []map[string]any{
			{"symbol": "SOL-USD", "size": posSize, "entryPrice": "184.50"},
			{"symbol": "XAU-USD", "size": "-1.0"}, // intentionally missing entryPrice -> must stay nil!
		}
		_ = json.NewEncoder(w).Encode([]map[string]any{{
			"fullAccount": map[string]any{
				"account":    acct,
				"timestamp":  testBaseNowMs,
				"margin":     map[string]any{"totalMargin": "10000.50", "marginUsed": "2000.25"},
				"positions":  positions,
				"openOrders": openOrders,
			},
		}})
	case "orderHistory":
		_ = json.NewEncoder(w).Encode(map[string]any{
			"account": m.accountID,
			"data": []map[string]any{
				{"orderId": "bulk-oid-done", "clientOrderId": "cid-bulk-done", "symbol": "SOL-USD", "side": "sell", "executedSize": "3.0", "avgPrice": "186.25", "status": "filled", "fee": "0.18", "updatedAt": testBaseNowMs - 100},
			},
		})
	case "fills":
		cursor, _ := req["cursor"].(string)
		if mode == "cursor_loop" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"account": m.accountID,
				"data": []map[string]any{
					{"slot": 100, "sequence": 1, "symbol": "SOL-USD", "side": "buy", "size": "1.0", "price": "185.00", "orderId": "bulk-oid-1", "timestamp": testBaseNowMs - 500},
				},
				"page": map[string]any{"hasMore": true, "nextCursor": "loop-cur"},
			})
			return
		}
		if mode == "broken_page" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"account": m.accountID,
				"data": []map[string]any{
					{"slot": 100, "sequence": 1, "symbol": "SOL-USD", "side": "buy", "size": "1.0", "price": "185.00", "timestamp": testBaseNowMs - 500},
				},
				"page": map[string]any{"hasMore": true},
			})
			return
		}
		if mode == "missing_price" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"account": m.accountID,
				"data": []map[string]any{
					{"slot": 100, "sequence": 1, "symbol": "SOL-USD", "side": "buy", "size": "1.0", "timestamp": testBaseNowMs - 500},
				},
				"page": map[string]any{"hasMore": false, "nextCursor": "c-end"},
			})
			return
		}

		// 3-page pagination with cross-page duplicate fill (slot:101:2 upgrades Missing -> Reported fee)
		// plus post-WS-disconnect backfill page when cursor == "bulk-c3" && wsDropped.
		switch cursor {
		case "":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"account": m.accountID,
				"data": []map[string]any{
					{"slot": 100, "sequence": 1, "symbol": "SOL-USD", "side": "buy", "size": "0.5", "price": "185.00", "orderId": "bulk-oid-1", "clientOrderId": "cid-bulk-1", "fee": "0.0", "timestamp": testBaseNowMs - 300},
					{"slot": 101, "sequence": 2, "symbol": "SOL-USD", "side": "buy", "size": "0.5", "price": "185.10", "orderId": "bulk-oid-1", "clientOrderId": "cid-bulk-1", "timestamp": testBaseNowMs - 200},
				},
				"page": map[string]any{"hasMore": true, "nextCursor": "bulk-c1"},
			})
		case "bulk-c1":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"account": m.accountID,
				"data": []map[string]any{
					// Cross-page duplicate of slot:101:2 now carrying explicit Reported fee!
					{"slot": 101, "sequence": 2, "symbol": "SOL-USD", "side": "buy", "size": "0.5", "price": "185.10", "orderId": "bulk-oid-1", "clientOrderId": "cid-bulk-1", "fee": "0.04", "timestamp": testBaseNowMs - 200},
					{"slot": 102, "sequence": 1, "symbol": "XAU-USD", "side": "sell", "size": "1.0", "price": "2650.00", "orderId": "bulk-oid-2", "fee": "0.25", "timestamp": testBaseNowMs - 100},
				},
				"page": map[string]any{"hasMore": true, "nextCursor": "bulk-c2"},
			})
		case "bulk-c2":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"account": m.accountID,
				"data": []map[string]any{
					// Two fills sharing the exact same watermark ms to verify IncludedSameMsFillIDs!
					{"slot": 103, "sequence": 1, "symbol": "SOL-USD", "side": "sell", "size": "0.25", "price": "186.00", "orderId": "bulk-oid-done", "fee": "0.02", "timestamp": testBaseNowMs},
					{"slot": 103, "sequence": 2, "symbol": "SOL-USD", "side": "sell", "size": "0.25", "price": "186.05", "orderId": "bulk-oid-done", "fee": "0.02", "timestamp": testBaseNowMs},
				},
				"page": map[string]any{"hasMore": false, "nextCursor": "bulk-c3"},
			})
		case "bulk-c3":
			if wsDropped {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"account": m.accountID,
					"data": []map[string]any{
						{"slot": 104, "sequence": 1, "symbol": "SOL-USD", "side": "buy", "size": "0.10", "price": "186.20", "orderId": "bulk-oid-ws", "fee": "0.01", "timestamp": testBaseNowMs + 20},
						{"slot": 105, "sequence": 1, "symbol": "SOL-USD", "side": "buy", "size": "0.15", "price": "186.30", "orderId": "bulk-oid-missed", "fee": "0.01", "timestamp": testBaseNowMs + 50},
					},
					"page": map[string]any{"hasMore": false, "nextCursor": "bulk-c4"},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"account": m.accountID,
				"data":    []map[string]any{},
				"page":    map[string]any{"hasMore": false, "nextCursor": "bulk-c3"},
			})
		}
	}
}

func (m *mockBulkServer) handleWS(w http.ResponseWriter, r *http.Request) {
	conn, err := testUpgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()

	_, rawSub, err := conn.ReadMessage()
	if err != nil {
		return
	}
	var sub map[string]any
	if err := json.Unmarshal(rawSub, &sub); err != nil {
		return
	}
	authObj, _ := sub["auth"].(map[string]any)
	delete(sub, "auth")
	unsigned, _ := json.Marshal(sub)
	tsVal, _ := authObj["timestamp"].(float64)
	nonceStr, _ := authObj["nonce"].(string)
	sigStr, _ := authObj["signature"].(string)
	pkStr, _ := authObj["pubkey"].(string)
	if pkStr != m.accountID || !VerifyBulkReadOnlyEd25519(m.pubKey, pkStr, int64(tsVal), nonceStr, unsigned, sigStr) {
		_ = conn.WriteJSON(map[string]any{"type": "error", "message": "invalid ws signature"})
		return
	}

	_ = conn.WriteJSON(map[string]any{"type": "subscribed"})
	_ = conn.WriteJSON(map[string]any{"type": "ping"})
	_, _, _ = conn.ReadMessage() // expect pong

	_ = conn.WriteJSON(map[string]any{
		"type": "account",
		"data": map[string]any{
			"type":       "accountSnapshot",
			"account":    m.accountID,
			"seq":        1,
			"timestamp":  testBaseNowMs + 10,
			"margin":     map[string]any{"totalMargin": "10000.50", "availableMargin": "8000.25"},
			"positions":  []map[string]any{{"symbol": "SOL-USD", "size": "2.6"}},
			"openOrders": []map[string]any{},
		},
	})
	_ = conn.WriteJSON(map[string]any{
		"type": "account",
		"data": map[string]any{
			"type":          "orderUpdate",
			"account":       m.accountID,
			"seq":           2,
			"orderId":       "bulk-oid-ws",
			"clientOrderId": "cid-bulk-ws",
			"symbol":        "SOL-USD",
			"side":          "buy",
			"executedSize":  "0.10",
			"avgPrice":      "186.20",
			"status":        "filled",
			"fee":           "0.01",
			"updatedAt":     testBaseNowMs + 20,
		},
	})
	_ = conn.WriteJSON(map[string]any{
		"type": "account",
		"data": map[string]any{
			"type":      "fill",
			"account":   m.accountID,
			"seq":       3,
			"slot":      104,
			"sequence":  1,
			"symbol":    "SOL-USD",
			"side":      "buy",
			"size":      "0.10",
			"price":     "186.20",
			"orderId":   "bulk-oid-ws",
			"fee":       "0.01",
			"timestamp": testBaseNowMs + 20,
		},
	})

	// Simulate abrupt disconnect while slot:105:1 happens during outage!
	m.mu.Lock()
	m.wsDropped = true
	m.wsStep++
	m.mu.Unlock()
}

// --- 2. Local Mock LIGHTER HTTP + WS Server (127.0.0.1:0) ---

type mockLighterServer struct {
	srv          *httptest.Server
	secret       []byte
	accountIndex int64
	apiKeyIndex  int
	mu           sync.Mutex
	mode         string
	wsDropped    bool
}

func newMockLighterServer(secret []byte, accountIndex int64, apiKeyIndex int) *mockLighterServer {
	m := &mockLighterServer{secret: secret, accountIndex: accountIndex, apiKeyIndex: apiKeyIndex, mode: "ok"}
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/account", m.handleAccount)
	mux.HandleFunc("/api/v1/accountActiveOrders", m.handleActiveOrders)
	mux.HandleFunc("/api/v1/accountInactiveOrders", m.handleInactiveOrders)
	mux.HandleFunc("/api/v1/trades", m.handleTrades)
	mux.HandleFunc("/stream", m.handleWS)
	m.srv = httptest.NewServer(mux)
	return m
}

func (m *mockLighterServer) restURL() string { return m.srv.URL }
func (m *mockLighterServer) wsURL() string   { return "ws" + strings.TrimPrefix(m.srv.URL, "http") + "/stream" }
func (m *mockLighterServer) close()          { m.srv.Close() }

func (m *mockLighterServer) checkAuth(w http.ResponseWriter, r *http.Request) bool {
	hdr := r.Header.Get("Authorization")
	qTok := r.URL.Query().Get("auth")
	if hdr == "" || hdr != qTok || !VerifyLighterHMACAuthToken(m.secret, hdr, m.accountIndex, m.apiKeyIndex, testBaseNowMs/1000) {
		http.Error(w, `{"code":401,"message":"invalid lighter auth token"}`, http.StatusUnauthorized)
		return false
	}
	return true
}

func (m *mockLighterServer) handleAccount(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	mode := m.mode
	m.mu.Unlock()
	if mode == "500" {
		http.Error(w, `{"code":500}`, http.StatusInternalServerError)
		return
	}
	if mode == "429" {
		w.Header().Set("Retry-After", "3")
		http.Error(w, `{"code":429}`, http.StatusTooManyRequests)
		return
	}
	acctIdx := m.accountIndex
	if mode == "cross_account" {
		acctIdx = m.accountIndex + 99
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"timestamp": testBaseNowMs,
		"accounts": []map[string]any{{
			"account_index":     acctIdx,
			"total_asset_value": "12000.00",
			"available_balance": "9500.00",
			"positions": []map[string]any{
				{"symbol": "SOL", "position": "4.0", "sign": 1, "avg_entry_price": "184.00"},
				{"symbol": "BTC", "position": "0.1", "sign": -1}, // missing avg_entry_price -> nil
			},
		}},
	})
}

func (m *mockLighterServer) handleActiveOrders(w http.ResponseWriter, r *http.Request) {
	if !m.checkAuth(w, r) {
		return
	}
	m.mu.Lock()
	mode := m.mode
	m.mu.Unlock()
	if mode == "401" {
		http.Error(w, `{"code":401}`, http.StatusUnauthorized)
		return
	}
	orders := []map[string]any{
		{"order_index": 90001, "client_order_index": 55501, "symbol": "SOL", "is_ask": false, "remaining_base_amount": "1.0", "filled_base_amount": "0", "status": "open", "timestamp": testBaseNowMs},
	}
	if mode == "sendtx_fake_fill" {
		orders = []map[string]any{
			{"order_index": 90002, "client_order_index": 55502, "symbol": "SOL", "is_ask": false, "remaining_base_amount": "1.0", "filled_base_amount": "1.0", "filled_quote_amount": "185.0", "status": "submitted", "timestamp": testBaseNowMs},
		}
	}
	if mode == "missing_quote" {
		orders = []map[string]any{
			{"order_index": 90003, "client_order_index": 55503, "symbol": "SOL", "is_ask": false, "remaining_base_amount": "1.0", "filled_base_amount": "1.0", "status": "filled", "timestamp": testBaseNowMs},
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"account_index": m.accountIndex,
		"orders":        orders,
	})
}

func (m *mockLighterServer) handleInactiveOrders(w http.ResponseWriter, r *http.Request) {
	if !m.checkAuth(w, r) {
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"account_index": m.accountIndex,
		"orders": []map[string]any{
			{"order_index": 90099, "client_order_index": 55599, "symbol": "SOL", "status": "filled", "filled_base_amount": "2.0", "filled_quote_amount": "371.0", "fee": "0.0", "timestamp": testBaseNowMs - 50},
		},
	})
}

func (m *mockLighterServer) handleTrades(w http.ResponseWriter, r *http.Request) {
	if !m.checkAuth(w, r) {
		return
	}
	m.mu.Lock()
	mode := m.mode
	wsDropped := m.wsDropped
	m.mu.Unlock()
	cursor := r.URL.Query().Get("cursor")
	w.Header().Set("Content-Type", "application/json")

	if mode == "cursor_loop" {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"account_index": m.accountIndex,
			"trades":        []map[string]any{{"trade_id": "lt-1", "symbol": "SOL", "bid_account_id": m.accountIndex, "size": "1.0", "price": "185.0", "timestamp": testBaseNowMs - 100}},
			"has_more":      true,
			"next_cursor":   "lt-stuck",
		})
		return
	}

	switch cursor {
	case "":
		_ = json.NewEncoder(w).Encode(map[string]any{
			"account_index": m.accountIndex,
			"trades": []map[string]any{
				{"trade_id": "lt-t1", "symbol": "SOL", "bid_account_id": m.accountIndex, "size": "1.0", "price": "185.00", "order_index": 90099, "fee": "0.0", "timestamp": testBaseNowMs - 300},
			},
			"has_more":    true,
			"next_cursor": "lt-c1",
		})
	case "lt-c1":
		_ = json.NewEncoder(w).Encode(map[string]any{
			"account_index": m.accountIndex,
			"trades": []map[string]any{
				{"trade_id": "lt-t1", "symbol": "SOL", "bid_account_id": m.accountIndex, "size": "1.0", "price": "185.00", "order_index": 90099, "fee": "0.0", "timestamp": testBaseNowMs - 300},
				{"trade_id": "lt-t2", "symbol": "SOL", "bid_account_id": m.accountIndex, "size": "1.0", "price": "186.00", "order_index": 90099, "fee": "0.0", "timestamp": testBaseNowMs - 200},
			},
			"has_more":    true,
			"next_cursor": "lt-c2",
		})
	case "lt-c2":
		_ = json.NewEncoder(w).Encode(map[string]any{
			"account_index": m.accountIndex,
			"trades": []map[string]any{
				{"trade_id": "lt-t3", "symbol": "BTC", "ask_account_id": m.accountIndex, "size": "0.1", "price": "90000.00", "order_index": 90100, "fee": "0.0", "timestamp": testBaseNowMs},
			},
			"has_more":    false,
			"next_cursor": "lt-c3",
		})
	case "lt-c3":
		if wsDropped {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"account_index": m.accountIndex,
				"trades": []map[string]any{
					{"trade_id": "lt-ws-1", "symbol": "SOL", "bid_account_id": m.accountIndex, "size": "0.5", "price": "186.10", "order_index": 90101, "fee": "0.0", "timestamp": testBaseNowMs + 20},
					{"trade_id": "lt-missed-1", "symbol": "SOL", "bid_account_id": m.accountIndex, "size": "0.25", "price": "186.15", "order_index": 90102, "fee": "0.0", "timestamp": testBaseNowMs + 40},
				},
				"has_more":    false,
				"next_cursor": "lt-c4",
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"account_index": m.accountIndex, "trades": []any{}, "has_more": false, "next_cursor": "lt-c3"})
	}
}

func (m *mockLighterServer) handleWS(w http.ResponseWriter, r *http.Request) {
	conn, err := testUpgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()

	var sub map[string]any
	if err := conn.ReadJSON(&sub); err != nil {
		return
	}
	tok, _ := sub["auth"].(string)
	if !VerifyLighterHMACAuthToken(m.secret, tok, m.accountIndex, m.apiKeyIndex, testBaseNowMs/1000) {
		_ = conn.WriteJSON(map[string]any{"type": "error", "message": "invalid ws token"})
		return
	}
	_ = conn.WriteJSON(map[string]any{"type": "subscribed/account_all", "account_index": m.accountIndex, "nonce": 1, "orders": []any{}, "trades": []any{}})
	_ = conn.WriteJSON(map[string]any{
		"type":          "update/account_all",
		"account_index": m.accountIndex,
		"nonce":         2,
		"orders": []map[string]any{
			{"order_index": 90101, "client_order_index": 55601, "symbol": "SOL", "status": "filled", "filled_base_amount": "0.5", "filled_quote_amount": "93.05", "fee": "0.0", "timestamp": testBaseNowMs + 20},
		},
		"trades": []map[string]any{
			{"trade_id": "lt-ws-1", "symbol": "SOL", "bid_account_id": m.accountIndex, "size": "0.5", "price": "186.10", "order_index": 90101, "fee": "0.0", "timestamp": testBaseNowMs + 20},
		},
	})
	m.mu.Lock()
	m.wsDropped = true
	m.mu.Unlock()
}

// --- 3. Local Mock ENTROPY_HL (Hyperliquid HIP-3 io:) HTTP + WS Server (127.0.0.1:0) ---

type mockEntropyServer struct {
	srv          *httptest.Server
	userAddr     string
	attestSecret string
	mu           sync.Mutex
	mode         string
	wsDropped    bool
}

func newMockEntropyServer(userAddr, attestSecret string) *mockEntropyServer {
	m := &mockEntropyServer{userAddr: strings.ToLower(userAddr), attestSecret: attestSecret, mode: "ok"}
	mux := http.NewServeMux()
	mux.HandleFunc("/info", m.handleInfo)
	mux.HandleFunc("/ws", m.handleWS)
	m.srv = httptest.NewServer(mux)
	return m
}

func (m *mockEntropyServer) restURL() string { return m.srv.URL }
func (m *mockEntropyServer) wsURL() string   { return "ws" + strings.TrimPrefix(m.srv.URL, "http") + "/ws" }
func (m *mockEntropyServer) close()          { m.srv.Close() }

func (m *mockEntropyServer) handleInfo(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	if m.attestSecret != "" {
		tsMs, err := strconv.ParseInt(r.Header.Get("X-HL-TIMESTAMP"), 10, 64)
		want := SignEntropyReadOnlyHeader(m.userAddr, tsMs, body, m.attestSecret)
		if err != nil || !strings.EqualFold(r.Header.Get("X-HL-READONLY-USER"), m.userAddr) || r.Header.Get("X-HL-DIGEST") != want {
			http.Error(w, `{"error":"invalid hl readonly attestation"}`, http.StatusUnauthorized)
			return
		}
	}
	m.mu.Lock()
	mode := m.mode
	wsDropped := m.wsDropped
	m.mu.Unlock()

	if mode == "403" {
		http.Error(w, `{"error":"forbidden"}`, http.StatusForbidden)
		return
	}
	if mode == "429" {
		w.Header().Set("Retry-After", "1.5")
		http.Error(w, `{"error":"too many requests"}`, http.StatusTooManyRequests)
		return
	}

	var req map[string]any
	_ = json.Unmarshal(body, &req)
	typ, _ := req["type"].(string)
	w.Header().Set("Content-Type", "application/json")

	switch typ {
	case "clearinghouseState":
		u := m.userAddr
		if mode == "cross_account" {
			u = "0x9999999999999999999999999999999999999999"
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"user":          u,
			"time":          testBaseNowMs,
			"marginSummary": map[string]any{"accountValue": "8500.00", "totalMarginUsed": "1500.00"},
			"withdrawable":  "7000.00",
			"assetPositions": []map[string]any{
				{"type": "oneWay", "position": map[string]any{"coin": "io:NVDA", "szi": "2.5", "entryPx": "138.00"}},
				{"type": "oneWay", "position": map[string]any{"coin": "io:XAU", "szi": "-0.5"}}, // missing entryPx -> nil
			},
		})
	case "openOrders":
		_ = json.NewEncoder(w).Encode([]map[string]any{
			{"coin": "io:NVDA", "oid": 77001, "cloid": "0x00000000000000000000000000000001", "side": "B", "limitPx": "137.50", "sz": "1.0", "origSz": "1.0"},
		})
	case "orderStatus":
		_ = json.NewEncoder(w).Encode(map[string]any{
			"user":   m.userAddr,
			"status": "order",
			"order": map[string]any{
				"order":           map[string]any{"coin": "io:NVDA", "side": "A", "limitPx": "138.25", "avgPx": "138.30", "sz": "0.0", "origSz": "2.0", "oid": 77002, "cloid": "0x00000000000000000000000000000002"},
				"status":          "filled",
				"statusTimestamp": testBaseNowMs - 25,
			},
		})
	case "userFillsByTime":
		cursor, _ := req["cursor"].(string)
		switch cursor {
		case "":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"user": m.userAddr,
				"fills": []map[string]any{
					{"coin": "io:NVDA", "px": "138.00", "sz": "1.0", "side": "B", "time": testBaseNowMs - 300, "oid": 77002, "tid": 1001, "fee": "0.12"},
				},
				"hasMore":    true,
				"nextCursor": "hl-c1",
			})
		case "hl-c1":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"user": m.userAddr,
				"fills": []map[string]any{
					{"coin": "io:NVDA", "px": "138.00", "sz": "1.0", "side": "B", "time": testBaseNowMs - 300, "oid": 77002, "tid": 1001, "fee": "0.12"},
					{"coin": "io:NVDA", "px": "138.30", "sz": "1.0", "side": "A", "time": testBaseNowMs - 150, "oid": 77002, "tid": 1002, "fee": "0.13"},
				},
				"hasMore":    true,
				"nextCursor": "hl-c2",
			})
		case "hl-c2":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"user": m.userAddr,
				"fills": []map[string]any{
					{"coin": "io:XAU", "px": "2650.00", "sz": "0.5", "side": "A", "time": testBaseNowMs, "oid": 77003, "tid": 1003, "fee": "0.20"},
				},
				"hasMore":    false,
				"nextCursor": "hl-c3",
			})
		case "hl-c3":
			if wsDropped {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"user": m.userAddr,
					"fills": []map[string]any{
						{"coin": "io:NVDA", "px": "138.40", "sz": "0.5", "side": "B", "time": testBaseNowMs + 20, "oid": 77004, "tid": 1004, "fee": "0.06"},
						{"coin": "io:NVDA", "px": "138.50", "sz": "0.5", "side": "B", "time": testBaseNowMs + 45, "oid": 77005, "tid": 1005, "fee": "0.06"},
					},
					"hasMore":    false,
					"nextCursor": "hl-c4",
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"user": m.userAddr, "fills": []any{}, "hasMore": false, "nextCursor": "hl-c3"})
		}
	}
}

func (m *mockEntropyServer) handleWS(w http.ResponseWriter, r *http.Request) {
	conn, err := testUpgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()

	// Read 3 subscriptions (webData2, orderUpdates, userFills)
	for i := 0; i < 3; i++ {
		var sub map[string]any
		if err := conn.ReadJSON(&sub); err != nil {
			return
		}
	}
	_ = conn.WriteJSON(map[string]any{
		"channel": "webData2",
		"data": map[string]any{
			"user": m.userAddr,
			"clearinghouseState": map[string]any{
				"user":           m.userAddr,
				"time":           testBaseNowMs + 10,
				"marginSummary":  map[string]any{"accountValue": "8500.00"},
				"withdrawable":   "7000.00",
				"assetPositions": []any{},
			},
			"openOrders": []any{},
		},
	})
	_ = conn.WriteJSON(map[string]any{
		"channel": "orderUpdates",
		"data": []map[string]any{{
			"order":           map[string]any{"coin": "io:NVDA", "side": "B", "limitPx": "138.40", "avgPx": "138.40", "sz": "0.0", "origSz": "0.5", "oid": 77004, "cloid": "0x00000000000000000000000000000004"},
			"status":          "filled",
			"statusTimestamp": testBaseNowMs + 20,
		}},
	})
	_ = conn.WriteJSON(map[string]any{
		"channel": "userFills",
		"data": map[string]any{
			"user": m.userAddr,
			"fills": []map[string]any{
				{"coin": "io:NVDA", "px": "138.40", "sz": "0.5", "side": "B", "time": testBaseNowMs + 20, "oid": 77004, "tid": 1004, "fee": "0.06"},
			},
		},
	})
	m.mu.Lock()
	m.wsDropped = true
	m.mu.Unlock()
}

// --- 4. Local Mock ONDO PERPS HTTP + WS Server (127.0.0.1:0) ---

type mockOndoServer struct {
	srv       *httptest.Server
	apiKeyID  string
	apiSecret string
	accountID string
	mu        sync.Mutex
	mode      string
	wsDropped bool
}

func newMockOndoServer(apiKeyID, apiSecret, accountID string) *mockOndoServer {
	m := &mockOndoServer{apiKeyID: apiKeyID, apiSecret: apiSecret, accountID: accountID, mode: "ok"}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/perps/account", m.handleAccount)
	mux.HandleFunc("/v1/perps/positions", m.handlePositions)
	mux.HandleFunc("/v1/perps/orders", m.handleOrders)
	mux.HandleFunc("/v1/perps/orders/", m.handleOrderByID)
	mux.HandleFunc("/v1/perps/fills", m.handleFills)
	mux.HandleFunc("/ws", m.handleWS)
	m.srv = httptest.NewServer(mux)
	return m
}

func (m *mockOndoServer) restURL() string { return m.srv.URL }
func (m *mockOndoServer) wsURL() string   { return "ws" + strings.TrimPrefix(m.srv.URL, "http") + "/ws" }
func (m *mockOndoServer) close()          { m.srv.Close() }

func (m *mockOndoServer) checkHMAC(w http.ResponseWriter, r *http.Request) bool {
	keyID := r.Header.Get("ONDO-KEY-ID")
	tsStr := r.Header.Get("ONDO-TIMESTAMP")
	sig := r.Header.Get("ONDO-SIGN")
	tsMs, err := strconv.ParseInt(tsStr, 10, 64)
	if err != nil || keyID != m.apiKeyID || !VerifyOndoHMAC(m.apiSecret, tsMs, r.Method, r.URL.RequestURI(), "", sig) {
		http.Error(w, `{"success":false,"error":"invalid ondo hmac"}`, http.StatusUnauthorized)
		return false
	}
	return true
}

func (m *mockOndoServer) handleAccount(w http.ResponseWriter, r *http.Request) {
	if !m.checkHMAC(w, r) {
		return
	}
	m.mu.Lock()
	mode := m.mode
	m.mu.Unlock()
	if mode == "500" {
		http.Error(w, `{"success":false}`, http.StatusInternalServerError)
		return
	}
	if mode == "biz_error" {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"success": false, "code": 4001, "error": "account locked"})
		return
	}
	acct := m.accountID
	if mode == "cross_account" {
		acct = "ondo-other-acct"
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"success": true,
		"result": map[string]any{
			"accountId":       acct,
			"equity":          "6000.00",
			"availableMargin": "4800.00",
			"timestamp":       testBaseNowMs,
		},
	})
}

func (m *mockOndoServer) handlePositions(w http.ResponseWriter, r *http.Request) {
	if !m.checkHMAC(w, r) {
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"success": true,
		"result": []map[string]any{
			{"market": "NVDA-USD.P", "side": "short", "size": "2.5", "entryPrice": "136.00"},
			{"market": "BTC-USD.P", "side": "long", "size": "0.05"}, // missing entryPrice -> nil
		},
	})
}

func (m *mockOndoServer) handleOrders(w http.ResponseWriter, r *http.Request) {
	if !m.checkHMAC(w, r) {
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"success": true,
		"result": []map[string]any{
			{"orderID": "ondo-oid-1", "clientOrderId": "cid-ondo-1", "market": "NVDA-USD.P", "side": "sell", "size": "2.5", "filledSize": "0.5", "status": "partially_filled", "avgFillPrice": "136.10", "fee": "0.03", "updatedAt": testBaseNowMs},
		},
	})
}

func (m *mockOndoServer) handleOrderByID(w http.ResponseWriter, r *http.Request) {
	if !m.checkHMAC(w, r) {
		return
	}
	oid := strings.TrimPrefix(r.URL.Path, "/v1/perps/orders/")
	w.Header().Set("Content-Type", "application/json")
	if oid == "ondo-oid-done" {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"success": true,
			"result": map[string]any{
				"orderID":       "ondo-oid-done",
				"clientOrderId": "cid-ondo-done",
				"market":        "NVDA-USD.P",
				"side":          "sell",
				"status":        "filled",
				"filledSize":    "2.5",
				"avgFillPrice":  "135.95",
				"fee":           "0.17",
				"updatedAt":     testBaseNowMs - 30,
			},
		})
		return
	}
	http.Error(w, `{"success":false,"error":"not found"}`, http.StatusNotFound)
}

func (m *mockOndoServer) handleFills(w http.ResponseWriter, r *http.Request) {
	if !m.checkHMAC(w, r) {
		return
	}
	m.mu.Lock()
	wsDropped := m.wsDropped
	m.mu.Unlock()
	cursor := r.URL.Query().Get("cursor")
	w.Header().Set("Content-Type", "application/json")
	switch cursor {
	case "":
		_ = json.NewEncoder(w).Encode(map[string]any{
			"success": true,
			"result": []map[string]any{
				{"fillID": "ondo-f1", "market": "NVDA-USD.P", "side": "sell", "size": "1.0", "price": "136.00", "orderID": "ondo-oid-done", "clientOrderId": "cid-ondo-done", "fee": "0.07", "timestamp": testBaseNowMs - 300},
			},
			"hasMore":    true,
			"nextCursor": "ondo-c1",
		})
	case "ondo-c1":
		_ = json.NewEncoder(w).Encode(map[string]any{
			"success": true,
			"result": []map[string]any{
				{"fillID": "ondo-f1", "market": "NVDA-USD.P", "side": "sell", "size": "1.0", "price": "136.00", "orderID": "ondo-oid-done", "clientOrderId": "cid-ondo-done", "fee": "0.07", "timestamp": testBaseNowMs - 300},
				{"fillID": "ondo-f2", "market": "NVDA-USD.P", "side": "sell", "size": "1.5", "price": "135.92", "orderID": "ondo-oid-done", "clientOrderId": "cid-ondo-done", "fee": "0.10", "timestamp": testBaseNowMs - 150},
			},
			"hasMore":    true,
			"nextCursor": "ondo-c2",
		})
	case "ondo-c2":
		_ = json.NewEncoder(w).Encode(map[string]any{
			"success": true,
			"result": []map[string]any{
				{"fillID": "ondo-f3", "market": "BTC-USD.P", "side": "buy", "size": "0.05", "price": "90100.00", "orderID": "ondo-oid-btc", "fee": "0.22", "timestamp": testBaseNowMs},
			},
			"hasMore":    false,
			"nextCursor": "ondo-c3",
		})
	case "ondo-c3":
		if wsDropped {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"success": true,
				"result": []map[string]any{
					{"fillID": "ondo-ws-f1", "market": "NVDA-USD.P", "side": "buy", "size": "0.5", "price": "135.50", "orderID": "ondo-oid-ws", "fee": "0.03", "timestamp": testBaseNowMs + 20},
					{"fillID": "ondo-missed-f1", "market": "NVDA-USD.P", "side": "buy", "size": "0.5", "price": "135.40", "orderID": "ondo-oid-missed", "fee": "0.03", "timestamp": testBaseNowMs + 50},
				},
				"hasMore":    false,
				"nextCursor": "ondo-c4",
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "result": []any{}, "hasMore": false, "nextCursor": "ondo-c3"})
	}
}

func (m *mockOndoServer) handleWS(w http.ResponseWriter, r *http.Request) {
	conn, err := testUpgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()

	var auth map[string]any
	if err := conn.ReadJSON(&auth); err != nil {
		return
	}
	keyID, _ := auth["keyId"].(string)
	tsFloat, _ := auth["timestamp"].(float64)
	sig, _ := auth["sign"].(string)
	if keyID != m.apiKeyID || !VerifyOndoHMAC(m.apiSecret, int64(tsFloat), http.MethodGet, "/ws", "", sig) {
		_ = conn.WriteJSON(map[string]any{"authenticated": false, "error": "bad hmac"})
		return
	}
	_ = conn.WriteJSON(map[string]any{"authenticated": true})
	// Read 3 subscriptions
	for i := 0; i < 3; i++ {
		var sub map[string]any
		if err := conn.ReadJSON(&sub); err != nil {
			return
		}
	}
	_ = conn.WriteJSON(map[string]any{
		"type":      "update",
		"channel":   "ordersPerps",
		"accountId": m.accountID,
		"data": []map[string]any{
			{"orderID": "ondo-oid-ws", "clientOrderId": "cid-ondo-ws", "market": "NVDA-USD.P", "side": "buy", "status": "filled", "filledSize": "0.5", "avgFillPrice": "135.50", "fee": "0.03", "updatedAt": testBaseNowMs + 20},
		},
	})
	_ = conn.WriteJSON(map[string]any{
		"type":      "update",
		"channel":   "fillsPerps",
		"accountId": m.accountID,
		"data": []map[string]any{
			{"fillID": "ondo-ws-f1", "market": "NVDA-USD.P", "side": "buy", "size": "0.5", "price": "135.50", "orderID": "ondo-oid-ws", "fee": "0.03", "timestamp": testBaseNowMs + 20},
		},
	})
	m.mu.Lock()
	m.wsDropped = true
	m.mu.Unlock()
}
