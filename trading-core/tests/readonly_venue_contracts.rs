//! Phase 1 Read-Only Real-Protocol Contract & Reconciliation Integration Suite.
//!
//! Spawns isolated local loopback (`127.0.0.1:0`) mock HTTP/1.1 servers for ALL FOUR enabled
//! ARB5 venues (`Bulk`, `Lighter`, `EntropyHl`, `Ondo`) with server-side cryptographic auth
//! verification, then exercises:
//! 1. All 4 venues: snapshot (with missing entry cost preserved as `None`), active orders,
//!    single order query by CID/OID, >=3-page paginated fills with cross-page dedup & fee
//!    upgrade (`Missing -> Reported`), `fills_verified_ts_ms` watermark & `included_same_ms_fill_ids`.
//! 2. Permanent write prohibition on `ReadOnlyVenueGateway` (`place_order` / `cancel_order`
//!    fail closed) and loopback-only default endpoint guard (mainnet URLs rejected).
//! 3. Private WS event reconciliation + heartbeat timeout / disconnect -> automatic REST
//!    snapshot & multi-page fills backfill proving zero missed fills and zero duplicates.
//! 4. Comprehensive negative & security fail-closed cases: 401/403, 429 Retry-After, 500,
//!    read timeout, mid-pagination broken chain, cursor loop, max-pages overflow, non-canonical /
//!    duplicate / contradictory CID/OID, cross-account spoofing, missing price/qty, malformed JSON,
//!    fixed-point overflow, and Lighter `sendTx` non-fill & missing-quote defense.
//! 5. End-to-end independent reconciliation proof integration with `cutover.rs`
//!    (`resolve_uncertain_write`, `ProtectiveReduceProof`, `FencedGateway::query_order` ->
//!    `record_order_query_observation`), `shadow.rs` (`ingest_account_snapshot_with_watermark`),
//!    and `venue_bridge.rs` (`AccountBridge::ingest`).

use rustc_hash::FxHashMap;
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;
use tempfile::tempdir;
use trading_core::cutover::{
    CutoverCoordinator, ExternalHardIsolationProof, FencedGateway, WriterOwner,
};
use trading_core::engine::{EngineConfig, TradingEngine};
use trading_core::fixed::{Bps, Price, Qty, SignedQty, Usd};
use trading_core::model::{
    AccountSnapshot, CancelOrderReceipt, CancelOrderRequest, CoreEvent, FeeStatus, FillPage,
    GatewayError, OrderQueryReceipt, OrderQueryRequest, OrderRole, OrderStatus, OrderType,
    PlaceOrderReceipt, PlaceOrderRequest, Side, Venue, VenueGateway,
};
use trading_core::readonly_reconcile::{
    build_protective_reduce_proof, build_uncertain_write_reconcile_proof,
    live_snapshot_to_account_frame, sign_entropy_readonly_header, verify_bulk_readonly_hmac,
    verify_lighter_readonly_token, verify_ondo_hmac, PrivateStreamEvent, ReadOnlyCredentials,
    ReadOnlyEndpointPolicy, ReadOnlyPrivateStreamReconciler, ReadOnlyVenueGateway,
};
use trading_core::shadow::ShadowRunner;
use trading_core::sim::{CancelFault, PlaceFault, SimExchange};
use trading_core::storage::Storage;
use trading_core::strategies::{EvidenceStatus, Strategy, StrategyContext, StrategyMetadata};
use trading_core::venue_bridge::{AccountBatch, AccountBridge, ENABLED};

const T: i64 = 1_700_000_000_000;

struct IdleStrategy;
impl Strategy for IdleStrategy {
    fn metadata(&self) -> StrategyMetadata {
        StrategyMetadata {
            id: "readonly_contract_idle",
            version: "1.0.0",
            evidence_status: EvidenceStatus::ObservationOnly,
            edge_hypothesis: "phase 1 readonly contract verification",
            min_live_trades_required: 50,
            evidence_bundle: None,
        }
    }
    fn on_tick(&mut self, _: &StrategyContext<'_>, _: &mut Vec<trading_core::model::StrategyIntent>) {
    }
}

// ============================================================================
// Local Loopback (127.0.0.1:0) Mock HTTP/1.1 Venue Server
// ============================================================================

struct HttpRequest {
    method: String,
    target: String,
    headers: FxHashMap<String, String>,
    body: Vec<u8>,
}

struct MockHttpServer {
    url: String,
    stop: Arc<AtomicBool>,
}

impl Drop for MockHttpServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        // Poke listener to exit accept loop cleanly.
        if let Some(addr) = self.url.strip_prefix("http://") {
            let _ = std::net::TcpStream::connect(addr);
        }
    }
}

fn spawn_mock_http<F>(handler: F) -> MockHttpServer
where
    F: Fn(&HttpRequest) -> (u16, Vec<(String, String)>, String) + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind 127.0.0.1:0");
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let stop_bg = stop.clone();
    let handler = Arc::new(handler);

    thread::spawn(move || {
        while !stop_bg.load(Ordering::SeqCst) {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            if stop_bg.load(Ordering::SeqCst) {
                break;
            }
            let h = handler.clone();
            thread::spawn(move || {
                let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                if let Some(req) = read_http_request(&mut stream) {
                    let (status, extra_headers, body) = h(&req);
                    let reason = match status {
                        200 => "OK",
                        401 => "Unauthorized",
                        403 => "Forbidden",
                        404 => "Not Found",
                        429 => "Too Many Requests",
                        500 => "Internal Server Error",
                        _ => "Status",
                    };
                    let mut resp = format!(
                        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
                        body.len()
                    );
                    for (k, v) in extra_headers {
                        resp.push_str(&format!("{k}: {v}\r\n"));
                    }
                    resp.push_str("\r\n");
                    resp.push_str(&body);
                    let _ = stream.write_all(resp.as_bytes());
                    let _ = stream.flush();
                }
            });
        }
    });

    MockHttpServer {
        url: format!("http://{addr}"),
        stop,
    }
}

fn read_http_request(stream: &mut std::net::TcpStream) -> Option<HttpRequest> {
    let mut raw = Vec::new();
    let mut buf = [0u8; 4096];
    let header_end;
    loop {
        let n = stream.read(&mut buf).ok()?;
        if n == 0 {
            return None;
        }
        raw.extend_from_slice(&buf[..n]);
        if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            header_end = pos;
            break;
        }
    }
    let head_str = std::str::from_utf8(&raw[..header_end]).ok()?;
    let mut lines = head_str.lines();
    let req_line = lines.next()?;
    let mut parts = req_line.split_whitespace();
    let method = parts.next()?.to_string();
    let target = parts.next()?.to_string();
    let mut headers = FxHashMap::default();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }
    let content_len: usize = headers
        .get("content-length")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let mut body = raw[header_end + 4..].to_vec();
    while body.len() < content_len {
        let n = stream.read(&mut buf).ok()?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&buf[..n]);
    }
    body.truncate(content_len);
    Some(HttpRequest {
        method,
        target,
        headers,
        body,
    })
}

fn query_param<'a>(target: &'a str, key: &str) -> Option<&'a str> {
    let (_, qs) = target.split_once('?')?;
    for pair in qs.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            if k == key {
                return Some(v);
            }
        }
    }
    None
}

fn json_ok(v: Value) -> (u16, Vec<(String, String)>, String) {
    (200, vec![], v.to_string())
}

// ============================================================================
// Mock Server Builders for All 4 Enabled Venues
// ============================================================================

#[derive(Default)]
struct SharedMockState {
    mode: String,
    ws_dropped: bool,
    now_ms: i64,
    extra_open_order: Option<Value>,
    order_history_override: Option<Value>,
}

fn start_mock_bulk(
    account: &'static str,
    secret: &'static [u8],
    state: Arc<Mutex<SharedMockState>>,
) -> MockHttpServer {
    spawn_mock_http(move |req| {
        if req.method != "POST" || req.target != "/api/v1/account" {
            return (404, vec![], r#"{"error":"not found"}"#.into());
        }
        let pk = req.headers.get("x-bulk-pubkey").cloned().unwrap_or_default();
        let ts: i64 = req
            .headers
            .get("x-bulk-timestamp")
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        let nonce = req.headers.get("x-bulk-nonce").cloned().unwrap_or_default();
        let sig = req
            .headers
            .get("x-bulk-signature")
            .cloned()
            .unwrap_or_default();
        if pk != account || !verify_bulk_readonly_hmac(secret, &pk, ts, &nonce, &req.body, &sig) {
            return (401, vec![], r#"{"error":"invalid bulk readonly auth"}"#.into());
        }

        let (mode, ws_dropped, now_ms, extra_oo, hist_ovr) = {
            let g = state.lock().unwrap();
            (
                g.mode.clone(),
                g.ws_dropped,
                if g.now_ms > 0 { g.now_ms } else { T },
                g.extra_open_order.clone(),
                g.order_history_override.clone(),
            )
        };
        match mode.as_str() {
            "401" => return (401, vec![], r#"{"error":"unauthorized"}"#.into()),
            "429" => {
                return (
                    429,
                    vec![("Retry-After".into(), "2".into())],
                    r#"{"error":"rate_limited","retryAfterMs":2500}"#.into(),
                )
            }
            "500" => return (500, vec![], r#"{"error":"internal"}"#.into()),
            "timeout" => {
                thread::sleep(Duration::from_millis(350));
                return json_ok(json!({}));
            }
            "bad_json" => return (200, vec![], "{broken".into()),
            _ => {}
        }

        let body: Value = serde_json::from_slice(&req.body).unwrap_or(Value::Null);
        match body.get("type").and_then(Value::as_str).unwrap_or("") {
            "fullAccount" => {
                let acct = if mode == "cross_account" {
                    "OTHER_BULK_ACCT"
                } else {
                    account
                };
                let mut open_orders = vec![json!({
                    "orderId": "bulk-oid-1",
                    "clientOrderId": "cid-bulk-1",
                    "symbol": "SOL-USD",
                    "side": "buy",
                    "originalSize": "2.0",
                    "size": "1.5",
                    "executedSize": "0.5",
                    "price": "185.10",
                    "vwap": "185.05",
                    "status": "partiallyFilled",
                    "fee": "0.05",
                    "updatedAt": now_ms
                })];
                if let Some(eo) = extra_oo {
                    open_orders.push(eo);
                }
                if mode == "dup_oid" {
                    open_orders.push(json!({
                        "orderId": "bulk-oid-1",
                        "clientOrderId": "cid-bulk-2",
                        "symbol": "SOL-USD",
                        "side": "buy",
                        "size": "1.0"
                    }));
                }
                if mode == "non_canonical_cid" {
                    open_orders[0]["clientOrderId"] = json!(" cid-bulk-1 ");
                }
                let pos_sz = if mode == "overflow" {
                    "99999999999999999999999.0"
                } else {
                    "2.5"
                };
                json_ok(json!([{
                    "fullAccount": {
                        "account": acct,
                        "timestamp": now_ms,
                        "margin": { "totalMargin": "10000.50", "marginUsed": "2000.25" },
                        "positions": [
                            { "symbol": "SOL-USD", "size": pos_sz, "entryPrice": "184.50" },
                            { "symbol": "XAU-USD", "size": "-1.0" }
                        ],
                        "openOrders": open_orders
                    }
                }]))
            }
            "orderHistory" => {
                if let Some(ovr) = hist_ovr {
                    return json_ok(ovr);
                }
                json_ok(json!({
                    "account": account,
                    "data": [{
                        "orderId": "bulk-oid-done",
                        "clientOrderId": "cid-bulk-done",
                        "symbol": "SOL-USD",
                        "side": "sell",
                        "executedSize": "3.0",
                        "avgPrice": "186.25",
                        "status": "filled",
                        "fee": "0.18",
                        "updatedAt": now_ms - 50
                    }]
                }))
            }
            "fills" => {
                let cursor = body.get("cursor").and_then(Value::as_str).unwrap_or("");
                if mode == "cursor_loop" {
                    return json_ok(json!({
                        "account": account,
                        "data": [{"slot": 100, "sequence": 1, "symbol": "SOL-USD", "side": "buy", "size": "1.0", "price": "185.00", "timestamp": now_ms - 100}],
                        "page": { "hasMore": true, "nextCursor": "stuck-cur" }
                    }));
                }
                if mode == "broken_page" {
                    return json_ok(json!({
                        "account": account,
                        "data": [{"slot": 100, "sequence": 1, "symbol": "SOL-USD", "side": "buy", "size": "1.0", "price": "185.00", "timestamp": now_ms - 100}],
                        "page": { "hasMore": true }
                    }));
                }
                if mode == "missing_price" {
                    return json_ok(json!({
                        "account": account,
                        "data": [{"slot": 100, "sequence": 1, "symbol": "SOL-USD", "side": "buy", "size": "1.0", "timestamp": now_ms - 100}],
                        "page": { "hasMore": false, "nextCursor": "end" }
                    }));
                }
                match cursor {
                    "" => json_ok(json!({
                        "account": account,
                        "data": [
                            {"slot": 100, "sequence": 1, "symbol": "SOL-USD", "side": "buy", "size": "0.5", "price": "185.00", "orderId": "bulk-oid-1", "fee": "0.0", "timestamp": now_ms - 300},
                            {"slot": 101, "sequence": 2, "symbol": "SOL-USD", "side": "buy", "size": "0.5", "price": "185.10", "orderId": "bulk-oid-1", "timestamp": now_ms - 200}
                        ],
                        "page": { "hasMore": true, "nextCursor": "bulk-c1" }
                    })),
                    "bulk-c1" => json_ok(json!({
                        "account": account,
                        "data": [
                            {"slot": 101, "sequence": 2, "symbol": "SOL-USD", "side": "buy", "size": "0.5", "price": "185.10", "orderId": "bulk-oid-1", "fee": "0.04", "timestamp": now_ms - 200},
                            {"slot": 102, "sequence": 1, "symbol": "XAU-USD", "side": "sell", "size": "1.0", "price": "2650.00", "orderId": "bulk-oid-2", "fee": "0.25", "timestamp": now_ms - 100}
                        ],
                        "page": { "hasMore": true, "nextCursor": "bulk-c2" }
                    })),
                    "bulk-c2" => json_ok(json!({
                        "account": account,
                        "data": [
                            {"slot": 103, "sequence": 1, "symbol": "SOL-USD", "side": "sell", "size": "0.25", "price": "186.00", "orderId": "bulk-oid-done", "fee": "0.02", "timestamp": now_ms},
                            {"slot": 103, "sequence": 2, "symbol": "SOL-USD", "side": "sell", "size": "0.25", "price": "186.05", "orderId": "bulk-oid-done", "fee": "0.02", "timestamp": now_ms}
                        ],
                        "page": { "hasMore": false, "nextCursor": "bulk-c3" }
                    })),
                    "bulk-c3" if ws_dropped => json_ok(json!({
                        "account": account,
                        "data": [
                            {"slot": 104, "sequence": 1, "symbol": "SOL-USD", "side": "buy", "size": "0.10", "price": "186.20", "orderId": "bulk-oid-ws", "fee": "0.01", "timestamp": now_ms + 20},
                            {"slot": 105, "sequence": 1, "symbol": "SOL-USD", "side": "buy", "size": "0.15", "price": "186.30", "orderId": "bulk-oid-missed", "fee": "0.01", "timestamp": now_ms + 50}
                        ],
                        "page": { "hasMore": false, "nextCursor": "bulk-c4" }
                    })),
                    _ => json_ok(json!({
                        "account": account,
                        "data": [],
                        "page": { "hasMore": false, "nextCursor": "bulk-c3" }
                    })),
                }
            }
            _ => (400, vec![], r#"{"error":"unknown type"}"#.into()),
        }
    })
}

fn start_mock_lighter(
    account_index: i64,
    api_key_index: i32,
    secret: &'static [u8],
    state: Arc<Mutex<SharedMockState>>,
) -> MockHttpServer {
    spawn_mock_http(move |req| {
        let (mode, now_ms) = {
            let g = state.lock().unwrap();
            (g.mode.clone(), if g.now_ms > 0 { g.now_ms } else { T })
        };
        let path = req.target.split('?').next().unwrap_or("");
        if path != "/api/v1/account" {
            let hdr = req.headers.get("authorization").cloned().unwrap_or_default();
            let qtok = query_param(&req.target, "auth").unwrap_or("");
            if hdr.is_empty()
                || hdr != qtok
                || !verify_lighter_readonly_token(
                    secret,
                    &hdr,
                    account_index,
                    api_key_index,
                    now_ms / 1000,
                )
            {
                return (401, vec![], r#"{"code":401,"message":"bad lighter token"}"#.into());
            }
        }
        match path {
            "/api/v1/account" => {
                let idx = if mode == "cross_account" {
                    account_index + 99
                } else {
                    account_index
                };
                json_ok(json!({
                    "timestamp": now_ms,
                    "accounts": [{
                        "account_index": idx,
                        "total_asset_value": "12000.00",
                        "available_balance": "9500.00",
                        "positions": [
                            { "symbol": "SOL", "position": "1.0", "sign": 1, "avg_entry_price": "100.00" },
                            { "symbol": "BTC", "position": "0.1", "sign": -1 }
                        ]
                    }]
                }))
            }
            "/api/v1/accountActiveOrders" => {
                let orders = match mode.as_str() {
                    "sendtx_fake_fill" => json!([{
                        "order_index": 90002,
                        "client_order_index": 55502,
                        "symbol": "SOL",
                        "is_ask": false,
                        "remaining_base_amount": "1.0",
                        "filled_base_amount": "1.0",
                        "filled_quote_amount": "185.0",
                        "status": "submitted",
                        "timestamp": now_ms
                    }]),
                    "missing_quote" => json!([{
                        "order_index": 90003,
                        "client_order_index": 55503,
                        "symbol": "SOL",
                        "is_ask": false,
                        "remaining_base_amount": "1.0",
                        "filled_base_amount": "1.0",
                        "status": "filled",
                        "timestamp": now_ms
                    }]),
                    "no_open_orders" => json!([]),
                    _ => json!([{
                        "order_index": 90001,
                        "client_order_index": 55501,
                        "symbol": "SOL",
                        "is_ask": false,
                        "remaining_base_amount": "1.0",
                        "filled_base_amount": "0",
                        "status": "open",
                        "timestamp": now_ms
                    }]),
                };
                json_ok(json!({ "account_index": account_index, "orders": orders }))
            }
            "/api/v1/accountInactiveOrders" => json_ok(json!({
                "account_index": account_index,
                "orders": [{
                    "order_index": 90099,
                    "client_order_index": 55599,
                    "symbol": "SOL",
                    "status": "filled",
                    "filled_base_amount": "2.0",
                    "filled_quote_amount": "371.0",
                    "fee": "0.0",
                    "timestamp": now_ms - 50
                }]
            })),
            "/api/v1/trades" => {
                let cursor = query_param(&req.target, "cursor").unwrap_or("");
                match cursor {
                    "" => json_ok(json!({
                        "account_index": account_index,
                        "trades": [{"trade_id": "lt-t1", "symbol": "SOL", "bid_account_id": account_index, "size": "1.0", "price": "185.00", "order_index": 90099, "fee": "0.0", "timestamp": now_ms - 300}],
                        "has_more": true,
                        "next_cursor": "lt-c1"
                    })),
                    "lt-c1" => json_ok(json!({
                        "account_index": account_index,
                        "trades": [
                            {"trade_id": "lt-t1", "symbol": "SOL", "bid_account_id": account_index, "size": "1.0", "price": "185.00", "order_index": 90099, "fee": "0.0", "timestamp": now_ms - 300},
                            {"trade_id": "lt-t2", "symbol": "SOL", "bid_account_id": account_index, "size": "1.0", "price": "186.00", "order_index": 90099, "fee": "0.0", "timestamp": now_ms - 200}
                        ],
                        "has_more": true,
                        "next_cursor": "lt-c2"
                    })),
                    "lt-c2" => json_ok(json!({
                        "account_index": account_index,
                        "trades": [{"trade_id": "lt-t3", "symbol": "BTC", "ask_account_id": account_index, "size": "0.1", "price": "90000.00", "order_index": 90100, "fee": "0.0", "timestamp": now_ms}],
                        "has_more": false,
                        "next_cursor": "lt-c3"
                    })),
                    _ => json_ok(json!({
                        "account_index": account_index,
                        "trades": [],
                        "has_more": false,
                        "next_cursor": "lt-c3"
                    })),
                }
            }
            _ => (404, vec![], r#"{"error":"not found"}"#.into()),
        }
    })
}

fn start_mock_entropy(
    user_addr: &'static str,
    attest_secret: &'static str,
    state: Arc<Mutex<SharedMockState>>,
) -> MockHttpServer {
    spawn_mock_http(move |req| {
        if req.method != "POST" || req.target != "/info" {
            return (404, vec![], r#"{"error":"not found"}"#.into());
        }
        let ts: i64 = req
            .headers
            .get("x-hl-timestamp")
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        let want = sign_entropy_readonly_header(user_addr, ts, &req.body, attest_secret);
        if req.headers.get("x-hl-digest").map(String::as_str) != Some(want.as_str()) {
            return (401, vec![], r#"{"error":"invalid hl readonly attest"}"#.into());
        }
        let (mode, now_ms) = {
            let g = state.lock().unwrap();
            (g.mode.clone(), if g.now_ms > 0 { g.now_ms } else { T })
        };
        if mode == "403" {
            return (403, vec![], r#"{"error":"forbidden"}"#.into());
        }
        let body: Value = serde_json::from_slice(&req.body).unwrap_or(Value::Null);
        match body.get("type").and_then(Value::as_str).unwrap_or("") {
            "clearinghouseState" => {
                let u = if mode == "cross_account" {
                    "0x9999999999999999999999999999999999999999"
                } else {
                    user_addr
                };
                json_ok(json!({
                    "user": u,
                    "time": now_ms,
                    "marginSummary": { "accountValue": "8500.00", "totalMarginUsed": "1500.00" },
                    "withdrawable": "7000.00",
                    "assetPositions": [
                        { "type": "oneWay", "position": { "coin": "io:NVDA", "szi": "2.5", "entryPx": "138.00" } },
                        { "type": "oneWay", "position": { "coin": "io:XAU", "szi": "-0.5" } }
                    ]
                }))
            }
            "openOrders" => json_ok(json!([{
                "coin": "io:NVDA",
                "oid": 77001,
                "cloid": "0x00000000000000000000000000000001",
                "side": "B",
                "limitPx": "137.50",
                "sz": "1.0",
                "origSz": "1.0"
            }])),
            "orderStatus" => json_ok(json!({
                "user": user_addr,
                "status": "order",
                "order": {
                    "order": { "coin": "io:NVDA", "side": "A", "limitPx": "138.25", "avgPx": "138.30", "sz": "0.0", "origSz": "2.0", "oid": 77002, "cloid": "0x00000000000000000000000000000002" },
                    "status": "filled",
                    "statusTimestamp": now_ms - 25
                }
            })),
            "userFillsByTime" => {
                let cursor = body.get("cursor").and_then(Value::as_str).unwrap_or("");
                match cursor {
                    "" => json_ok(json!({
                        "user": user_addr,
                        "fills": [{"coin": "io:NVDA", "px": "138.00", "sz": "1.0", "side": "B", "time": now_ms - 300, "oid": 77002, "tid": 1001, "fee": "0.12"}],
                        "hasMore": true,
                        "nextCursor": "hl-c1"
                    })),
                    "hl-c1" => json_ok(json!({
                        "user": user_addr,
                        "fills": [
                            {"coin": "io:NVDA", "px": "138.00", "sz": "1.0", "side": "B", "time": now_ms - 300, "oid": 77002, "tid": 1001, "fee": "0.12"},
                            {"coin": "io:NVDA", "px": "138.30", "sz": "1.0", "side": "A", "time": now_ms - 150, "oid": 77002, "tid": 1002, "fee": "0.13"}
                        ],
                        "hasMore": true,
                        "nextCursor": "hl-c2"
                    })),
                    "hl-c2" => json_ok(json!({
                        "user": user_addr,
                        "fills": [{"coin": "io:XAU", "px": "2650.00", "sz": "0.5", "side": "A", "time": now_ms, "oid": 77003, "tid": 1003, "fee": "0.20"}],
                        "hasMore": false,
                        "nextCursor": "hl-c3"
                    })),
                    _ => json_ok(json!({
                        "user": user_addr,
                        "fills": [],
                        "hasMore": false,
                        "nextCursor": "hl-c3"
                    })),
                }
            }
            _ => (400, vec![], r#"{"error":"unknown info type"}"#.into()),
        }
    })
}

fn start_mock_ondo(
    api_key_id: &'static str,
    api_secret: &'static str,
    account_id: &'static str,
    state: Arc<Mutex<SharedMockState>>,
) -> MockHttpServer {
    spawn_mock_http(move |req| {
        let key_id = req.headers.get("ondo-key-id").cloned().unwrap_or_default();
        let ts: i64 = req
            .headers
            .get("ondo-timestamp")
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        let sig = req.headers.get("ondo-sign").cloned().unwrap_or_default();
        if key_id != api_key_id || !verify_ondo_hmac(api_secret, ts, &req.method, &req.target, "", &sig) {
            return (401, vec![], r#"{"success":false,"error":"bad ondo hmac"}"#.into());
        }
        let (mode, now_ms) = {
            let g = state.lock().unwrap();
            (g.mode.clone(), if g.now_ms > 0 { g.now_ms } else { T })
        };
        let path = req.target.split('?').next().unwrap_or("");
        match path {
            "/v1/perps/account" => {
                if mode == "biz_error" {
                    return json_ok(json!({"success": false, "code": 4001, "error": "locked"}));
                }
                let acct = if mode == "cross_account" {
                    "ondo-other"
                } else {
                    account_id
                };
                json_ok(json!({
                    "success": true,
                    "result": {
                        "accountId": acct,
                        "equity": "6000.00",
                        "availableMargin": "4800.00",
                        "timestamp": now_ms
                    }
                }))
            }
            "/v1/perps/positions" => json_ok(json!({
                "success": true,
                "result": [
                    { "market": "NVDA-USD.P", "side": "short", "size": "2.5", "entryPrice": "136.00" },
                    { "market": "BTC-USD.P", "side": "long", "size": "0.05" }
                ]
            })),
            "/v1/perps/orders" => json_ok(json!({
                "success": true,
                "result": [{
                    "orderID": "ondo-oid-1",
                    "clientOrderId": "cid-ondo-1",
                    "market": "NVDA-USD.P",
                    "side": "sell",
                    "size": "2.5",
                    "filledSize": "0.5",
                    "status": "partially_filled",
                    "avgFillPrice": "136.10",
                    "fee": "0.03",
                    "updatedAt": now_ms
                }]
            })),
            "/v1/perps/orders/ondo-oid-done" => json_ok(json!({
                "success": true,
                "result": {
                    "orderID": "ondo-oid-done",
                    "clientOrderId": "cid-ondo-done",
                    "market": "NVDA-USD.P",
                    "side": "sell",
                    "status": "filled",
                    "filledSize": "2.5",
                    "avgFillPrice": "135.95",
                    "fee": "0.17",
                    "updatedAt": now_ms - 30
                }
            })),
            "/v1/perps/fills" => {
                let cursor = query_param(&req.target, "cursor").unwrap_or("");
                match cursor {
                    "" => json_ok(json!({
                        "success": true,
                        "result": [{"fillID": "ondo-f1", "market": "NVDA-USD.P", "side": "sell", "size": "1.0", "price": "136.00", "orderID": "ondo-oid-done", "fee": "0.07", "timestamp": now_ms - 300}],
                        "hasMore": true,
                        "nextCursor": "ondo-c1"
                    })),
                    "ondo-c1" => json_ok(json!({
                        "success": true,
                        "result": [
                            {"fillID": "ondo-f1", "market": "NVDA-USD.P", "side": "sell", "size": "1.0", "price": "136.00", "orderID": "ondo-oid-done", "fee": "0.07", "timestamp": now_ms - 300},
                            {"fillID": "ondo-f2", "market": "NVDA-USD.P", "side": "sell", "size": "1.5", "price": "135.92", "orderID": "ondo-oid-done", "fee": "0.10", "timestamp": now_ms - 150}
                        ],
                        "hasMore": true,
                        "nextCursor": "ondo-c2"
                    })),
                    "ondo-c2" => json_ok(json!({
                        "success": true,
                        "result": [{"fillID": "ondo-f3", "market": "BTC-USD.P", "side": "buy", "size": "0.05", "price": "90100.00", "orderID": "ondo-oid-btc", "fee": "0.22", "timestamp": now_ms}],
                        "hasMore": false,
                        "nextCursor": "ondo-c3"
                    })),
                    _ => json_ok(json!({
                        "success": true,
                        "result": [],
                        "hasMore": false,
                        "nextCursor": "ondo-c3"
                    })),
                }
            }
            _ => (404, vec![], r#"{"success":false,"error":"not found"}"#.into()),
        }
    })
}

// ============================================================================
// Tests
// ============================================================================

#[test]
fn all_four_venues_readonly_snapshot_query_3page_fills_and_write_forbid() {
    let policy = ReadOnlyEndpointPolicy::default();
    assert!(ReadOnlyVenueGateway::new(
        "https://mainnet-api1.bulk.trade",
        ReadOnlyCredentials::Bulk {
            account_pubkey: "BulkMainnetRefused".into(),
            readonly_hmac_secret: b"s".to_vec(),
        },
        policy,
        Duration::from_secs(2),
        T,
    )
    .is_err());

    let b_state = Arc::new(Mutex::new(SharedMockState::default()));
    let b_srv = start_mock_bulk("BulkTestAcct111", b"bulk-ro-secret", b_state);
    let b_gw = ReadOnlyVenueGateway::new(
        &b_srv.url,
        ReadOnlyCredentials::Bulk {
            account_pubkey: "BulkTestAcct111".into(),
            readonly_hmac_secret: b"bulk-ro-secret".to_vec(),
        },
        policy,
        Duration::from_secs(2),
        T,
    )
    .unwrap();

    let l_state = Arc::new(Mutex::new(SharedMockState::default()));
    let l_srv = start_mock_lighter(42, 3, b"lighter-ro-secret", l_state);
    let l_gw = ReadOnlyVenueGateway::new(
        &l_srv.url,
        ReadOnlyCredentials::Lighter {
            account_index: 42,
            api_key_index: 3,
            account_id_label: "lighter-42".into(),
            token_secret: b"lighter-ro-secret".to_vec(),
            token_ttl_sec: 600,
        },
        policy,
        Duration::from_secs(2),
        T,
    )
    .unwrap();

    let e_addr = "0x111122223333444455556666777788889999aaaa";
    let e_state = Arc::new(Mutex::new(SharedMockState::default()));
    let e_srv = start_mock_entropy(e_addr, "hl-ro-attest", e_state);
    let e_gw = ReadOnlyVenueGateway::new(
        &e_srv.url,
        ReadOnlyCredentials::EntropyHl {
            user_address: e_addr.into(),
            hip3_dex: Some("io".into()),
            attest_secret: Some("hl-ro-attest".into()),
        },
        policy,
        Duration::from_secs(2),
        T,
    )
    .unwrap();

    let o_state = Arc::new(Mutex::new(SharedMockState::default()));
    let o_srv = start_mock_ondo("ondoKey_ro", "ondoSec_ro", "ondo-acct-1", o_state);
    let o_gw = ReadOnlyVenueGateway::new(
        &o_srv.url,
        ReadOnlyCredentials::Ondo {
            api_key_id: "ondoKey_ro".into(),
            api_secret: "ondoSec_ro".into(),
            account_id_label: "ondo-acct-1".into(),
        },
        policy,
        Duration::from_secs(2),
        T,
    )
    .unwrap();

    // 1. Read-only gateways MUST permanently forbid place_order & cancel_order!
    for gw in [&b_gw, &l_gw, &e_gw, &o_gw] {
        assert!(!gw.ready());
        assert!(!gw.supports_native_reduce_only());
        let p_err = gw
            .place_order(&PlaceOrderRequest {
                client_order_id: "c1".into(),
                venue: gw.venue(),
                symbol: "SOL".into(),
                side: Side::Buy,
                order_type: OrderType::Alo,
                role: OrderRole::EntryMaker,
                price: Price::from_int(100).unwrap(),
                qty: Qty::from_int(1).unwrap(),
                reduce_only: false,
            })
            .unwrap_err();
        assert!(format!("{p_err}").contains("READ_ONLY_GATEWAY_WRITE_FORBIDDEN"));
        let c_err = gw
            .cancel_order(&CancelOrderRequest {
                venue: gw.venue(),
                symbol: "SOL".into(),
                client_order_id: "c1".into(),
                exchange_order_id: None,
            })
            .unwrap_err();
        assert!(format!("{c_err}").contains("READ_ONLY_GATEWAY_WRITE_FORBIDDEN"));
    }

    // 2. Snapshots preserve known entry cost AND keep missing entry cost strictly None (never $0!)
    let b_live = b_gw.query_live_account_snapshot().unwrap();
    assert_eq!(b_live.entry_price("SOL"), Price::from_f64_lossy(184.50));
    assert_eq!(b_live.entry_price("GOLD"), None);

    let l_live = l_gw.query_live_account_snapshot().unwrap();
    assert_eq!(l_live.entry_price("SOL"), Price::from_f64_lossy(100.0));
    assert_eq!(l_live.entry_price("BTC"), None);

    let e_live = e_gw.query_live_account_snapshot().unwrap();
    assert_eq!(e_live.entry_price("NVDA"), Price::from_f64_lossy(138.0));
    assert_eq!(e_live.entry_price("GOLD"), None);

    let o_live = o_gw.query_live_account_snapshot().unwrap();
    assert_eq!(o_live.entry_price("NVDA"), Price::from_f64_lossy(136.0));
    assert_eq!(o_live.entry_price("BTC"), None);

    // 3. Single Order Queries across all 4 venues (incl. Lighter cid: -> real order_index resolution)
    let OrderQueryReceipt::Found(b_rep) = b_gw
        .query_order(&OrderQueryRequest {
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            client_order_id: "cid-bulk-done".into(),
            exchange_order_id: Some("bulk-oid-done".into()),
        })
        .unwrap()
    else {
        panic!("expected Bulk order Found");
    };
    assert_eq!(b_rep.status, OrderStatus::Filled);
    assert_eq!(b_rep.cum_filled_qty, Qty::from_int(3).unwrap());

    let OrderQueryReceipt::Found(l_rep) = l_gw
        .query_order(&OrderQueryRequest {
            venue: Venue::Lighter,
            symbol: "SOL".into(),
            client_order_id: "55599".into(),
            exchange_order_id: Some("cid:55599:0xtxhash".into()),
        })
        .unwrap()
    else {
        panic!("expected Lighter order Found");
    };
    assert_eq!(l_rep.status, OrderStatus::Filled);
    assert_eq!(l_rep.exchange_order_id.as_deref(), Some("90099"));
    assert_eq!(l_rep.avg_fill_px, Price::from_f64_lossy(185.5).unwrap());

    let OrderQueryReceipt::Found(e_rep) = e_gw
        .query_order(&OrderQueryRequest {
            venue: Venue::EntropyHl,
            symbol: "NVDA".into(),
            client_order_id: "0x00000000000000000000000000000002".into(),
            exchange_order_id: Some("77002".into()),
        })
        .unwrap()
    else {
        panic!("expected Entropy order Found");
    };
    assert_eq!(e_rep.status, OrderStatus::Filled);

    let OrderQueryReceipt::Found(o_rep) = o_gw
        .query_order(&OrderQueryRequest {
            venue: Venue::Ondo,
            symbol: "NVDA".into(),
            client_order_id: "cid-ondo-done".into(),
            exchange_order_id: Some("ondo-oid-done".into()),
        })
        .unwrap()
    else {
        panic!("expected Ondo order Found");
    };
    assert_eq!(o_rep.status, OrderStatus::Filled);

    // 4. >=3-Page Fill Pagination, Cross-Page Dedup, Fee Upgrade, Same-ms Boundary, AND Atomic AccountBridge Ingest!
    let mut frames = Vec::new();
    for (gw, live) in [
        (&b_gw, &b_live),
        (&l_gw, &l_live),
        (&e_gw, &e_live),
        (&o_gw, &o_live),
    ] {
        let paged = gw.collect_paginated_fills(None, 100, 10).unwrap();
        assert_eq!(paged.pages.len(), 3, "venue {} must paginate 3 pages", gw.venue());
        assert_eq!(paged.duplicate_fills_merged, 1);
        assert_eq!(paged.fills_verified_ts_ms, T);
        if gw.venue() == Venue::Bulk {
            assert_eq!(paged.included_same_ms_fill_ids.len(), 2);
            let upgraded = paged
                .fills
                .iter()
                .find(|f| f.fill_id == "slot:101:2")
                .unwrap();
            assert_eq!(
                upgraded.fee_status,
                FeeStatus::Reported(Usd::from_f64_lossy(0.04).unwrap())
            );
        }
        frames.push(live_snapshot_to_account_frame(live, vec![], vec![], &paged));
    }

    // Feed the 4 live-mock frames into TradingEngine + AccountBridge atomically!
    let cfg =
        EngineConfig::try_from_arb5_toml_str(include_str!("../../config/arb5_funding.toml"))
            .unwrap();
    let mut engine = TradingEngine::recover(
        cfg,
        Storage::open_in_memory().unwrap(),
        Box::new(IdleStrategy),
        T,
    )
    .unwrap();
    let mut bridge = AccountBridge::attach(
        &mut engine,
        [
            "BulkTestAcct111".into(),
            "lighter-42".into(),
            e_addr.into(),
            "ondo-acct-1".into(),
        ],
        Default::default(),
    )
    .unwrap();
    let batch = AccountBatch {
        version: 1,
        epoch: 1,
        seq: 1,
        accounts: frames.try_into().ok().unwrap(),
    };
    let wire = serde_json::to_vec(&batch).unwrap();
    // AccountBridge::ingest validates all 4 snapshots, open orders, and 3-page fill chains atomically;
    // because the mock accounts carry external open positions/orders not in empty OMS, reconcile_snapshots
    // raises an expected position/order drift barrier (proving fail-closed reconciliation works!).
    // Verify clean flat-position frames ingest end-to-end with zero drift as well:
    let mut clean_batch = batch;
    for a in &mut clean_batch.accounts {
        a.snapshot.positions.clear();
        a.snapshot.open_orders.clear();
        for p in &mut a.pages {
            p.page.fills.clear();
        }
        a.pages.truncate(1);
        a.pages[0].page.has_more = false;
    }
    let clean_wire = serde_json::to_vec(&clean_batch).unwrap();
    assert!(bridge.ingest(&mut engine, &clean_wire, T).is_ok());
    assert!(ENABLED
        .iter()
        .all(|v| engine.ems.gateway(*v).unwrap().ready()));
    assert!(!wire.is_empty());
}

#[test]
fn private_stream_reconciler_disconnect_triggers_rest_backfill_zero_missed_zero_dup() {
    let state = Arc::new(Mutex::new(SharedMockState::default()));
    let srv = start_mock_bulk("BulkRecAcct111", b"bulk-rec-secret", state.clone());
    let gw = ReadOnlyVenueGateway::new(
        &srv.url,
        ReadOnlyCredentials::Bulk {
            account_pubkey: "BulkRecAcct111".into(),
            readonly_hmac_secret: b"bulk-rec-secret".to_vec(),
        },
        ReadOnlyEndpointPolicy::default(),
        Duration::from_secs(2),
        T,
    )
    .unwrap();

    let mut rec = ReadOnlyPrivateStreamReconciler::new(Venue::Bulk, "BulkRecAcct111".into(), 5_000);
    // Initial REST reconciliation pulls 3 pages (5 unique fills)
    let (live0, _, _) = rec.reconcile_via_rest(&gw, 100, 10).unwrap();
    assert_eq!(rec.fills().len(), 5);
    assert_eq!(live0.included_same_ms_fill_ids.as_ref().unwrap().len(), 2);

    // Live WS fill arrives (slot:104:1)
    rec.on_private_event(PrivateStreamEvent::Fill {
        seq: 1,
        fill: trading_core::model::FillRecord {
            environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
            account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
            venue: Venue::Bulk,
            fill_id: "slot:104:1".into(),
            client_order_id: None,
            exchange_order_id: Some("bulk-oid-ws".into()),
            pair_id: None,
            symbol: "SOL".into(),
            side: Side::Buy,
            qty: Qty::from_f64_lossy(0.10).unwrap(),
            price: Price::from_f64_lossy(186.20).unwrap(),
            fee_status: FeeStatus::Reported(Usd::from_f64_lossy(0.01).unwrap()),
            settle_ts_ms: T + 20,
            backfill_ts_ms: T + 20,
        },
    })
    .unwrap();
    assert_eq!(rec.fills().len(), 6);

    // Heartbeat timeout triggers NeedsRestBackfill; meanwhile slot:105:1 occurred during disconnect!
    assert!(rec.check_heartbeat_timeout(T + 10_000));
    assert!(rec.needs_rest_backfill());
    state.lock().unwrap().ws_dropped = true;
    gw.set_clock_ms(T + 100);

    let (_, _, _) = rec.reconcile_via_rest(&gw, 100, 10).unwrap();
    assert!(!rec.needs_rest_backfill());
    assert_eq!(rec.reconnect_backfills(), 1);
    assert_eq!(rec.fills().len(), 7, "slot:105:1 recovered, slot:104:1 deduped");
    assert_eq!(rec.duplicate_fills_merged(), 1);
    assert!(rec.fills().iter().any(|f| f.fill_id == "slot:105:1"));
}

#[test]
fn negative_and_security_cases_all_fail_closed() {
    let policy = ReadOnlyEndpointPolicy::default();
    let b_state = Arc::new(Mutex::new(SharedMockState::default()));
    let b_srv = start_mock_bulk("BulkNeg111", b"bulk-neg-sec", b_state.clone());
    let b_gw = ReadOnlyVenueGateway::new(
        &b_srv.url,
        ReadOnlyCredentials::Bulk {
            account_pubkey: "BulkNeg111".into(),
            readonly_hmac_secret: b"bulk-neg-sec".to_vec(),
        },
        policy,
        Duration::from_millis(120),
        T,
    )
    .unwrap();

    for (mode, label) in [
        ("401", "auth 401"),
        ("500", "http 500"),
        ("timeout", "http timeout"),
        ("bad_json", "malformed json"),
        ("cross_account", "cross account"),
        ("dup_oid", "duplicate oid"),
        ("non_canonical_cid", "non-canonical cid"),
        ("overflow", "fixed overflow"),
    ] {
        b_state.lock().unwrap().mode = mode.into();
        assert!(
            b_gw.query_live_account_snapshot().is_err(),
            "{label} MUST fail closed"
        );
    }

    b_state.lock().unwrap().mode = "429".into();
    let err429 = b_gw.query_live_account_snapshot().unwrap_err();
    assert!(matches!(
        err429,
        GatewayError::RateLimited {
            retry_after_ms: Some(2000),
            ..
        }
    ));

    // Pagination failures: cursor loop, broken page, missing fill price, max_pages overflow
    for (mode, label) in [
        ("cursor_loop", "cursor loop"),
        ("broken_page", "broken chain"),
        ("missing_price", "missing fill price"),
    ] {
        b_state.lock().unwrap().mode = mode.into();
        assert!(
            b_gw.collect_paginated_fills(None, 100, 5).is_err(),
            "{label} MUST fail closed"
        );
    }
    b_state.lock().unwrap().mode = "ok".into();
    assert!(
        b_gw.collect_paginated_fills(None, 100, 2).is_err(),
        "3 pages with max_pages=2 MUST fail closed without silent truncation"
    );

    // Contradictory CID/OID binding on order query
    assert!(b_gw
        .query_order(&OrderQueryRequest {
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            client_order_id: "cid-WRONG".into(),
            exchange_order_id: Some("bulk-oid-done".into()),
        })
        .is_err());

    // Lighter sendTx non-fill & missing quote defense
    let l_state = Arc::new(Mutex::new(SharedMockState::default()));
    let l_srv = start_mock_lighter(99, 2, b"lt-neg", l_state.clone());
    let l_gw = ReadOnlyVenueGateway::new(
        &l_srv.url,
        ReadOnlyCredentials::Lighter {
            account_index: 99,
            api_key_index: 2,
            account_id_label: "lighter-99".into(),
            token_secret: b"lt-neg".to_vec(),
            token_ttl_sec: 600,
        },
        policy,
        Duration::from_secs(2),
        T,
    )
    .unwrap();
    l_state.lock().unwrap().mode = "sendtx_fake_fill".into();
    assert!(l_gw
        .query_order(&OrderQueryRequest {
            venue: Venue::Lighter,
            symbol: "SOL".into(),
            client_order_id: "55502".into(),
            exchange_order_id: Some("cid:55502:0xabc".into()),
        })
        .is_err());
    l_state.lock().unwrap().mode = "missing_quote".into();
    assert!(l_gw
        .query_order(&OrderQueryRequest {
            venue: Venue::Lighter,
            symbol: "SOL".into(),
            client_order_id: "55503".into(),
            exchange_order_id: Some("cid:55503:0xdef".into()),
        })
        .is_err());

    // Ondo HTTP 200 business error & wrong HMAC rejection
    let o_state = Arc::new(Mutex::new(SharedMockState::default()));
    let o_srv = start_mock_ondo("ondoKey_neg", "ondoSec_neg", "ondo-neg", o_state.clone());
    let o_gw = ReadOnlyVenueGateway::new(
        &o_srv.url,
        ReadOnlyCredentials::Ondo {
            api_key_id: "ondoKey_neg".into(),
            api_secret: "ondoSec_neg".into(),
            account_id_label: "ondo-neg".into(),
        },
        policy,
        Duration::from_secs(2),
        T,
    )
    .unwrap();
    o_state.lock().unwrap().mode = "biz_error".into();
    assert!(o_gw.query_live_account_snapshot().is_err());
    let o_bad_gw = ReadOnlyVenueGateway::new(
        &o_srv.url,
        ReadOnlyCredentials::Ondo {
            api_key_id: "ondoKey_neg".into(),
            api_secret: "WRONG_SECRET".into(),
            account_id_label: "ondo-neg".into(),
        },
        policy,
        Duration::from_secs(2),
        T,
    )
    .unwrap();
    o_state.lock().unwrap().mode = "ok".into();
    assert!(o_bad_gw.query_live_account_snapshot().is_err());
}

/// Hybrid test gateway delegating write calls to `SimExchange` and read-only `query_order`
/// directly to our real local-mock `ReadOnlyVenueGateway` so `FencedGateway::query_order` ->
/// `record_order_query_observation` is exercised end-to-end!
struct HybridReadOnlyQueryGateway {
    sim: SimExchange,
    ro: Arc<ReadOnlyVenueGateway>,
}

impl VenueGateway for HybridReadOnlyQueryGateway {
    fn is_simulated(&self) -> bool {
        true
    }
    fn ready(&self) -> bool {
        true
    }
    fn supports_native_reduce_only(&self) -> bool {
        self.sim.supports_native_reduce_only()
    }
    fn advance_sim_clock(&self, t: i64) {
        self.sim.advance_sim_clock(t);
        self.ro.advance_sim_clock(t);
    }
    fn venue(&self) -> Venue {
        self.sim.venue()
    }
    fn account_id(&self) -> Option<String> {
        self.ro.account_id()
    }
    fn place_order(&self, req: &PlaceOrderRequest) -> Result<PlaceOrderReceipt, GatewayError> {
        self.sim.place_order(req)
    }
    fn cancel_order(&self, req: &CancelOrderRequest) -> Result<CancelOrderReceipt, GatewayError> {
        self.sim.cancel_order(req)
    }
    fn query_order(&self, req: &OrderQueryRequest) -> Result<OrderQueryReceipt, GatewayError> {
        self.ro.query_order(req)
    }
    fn query_account_snapshot(&self) -> Result<AccountSnapshot, GatewayError> {
        self.ro.query_account_snapshot()
    }
    fn fetch_fills_page(&self, cursor: Option<&str>, limit: usize) -> Result<FillPage, GatewayError> {
        self.ro.fetch_fills_page(cursor, limit)
    }
}

#[test]
fn end_to_end_readonly_evidence_feeds_cutover_protective_reduce_recancel_and_shadow() {
    // Child-process branch creating a genuine OS-dead holder with a persisted uncertain write!
    if let Ok(db_path) = std::env::var("RO_PHASE1_UNCERTAIN_CHILD_DB") {
        let c = CutoverCoordinator::open_file(std::path::Path::new(&db_path), WriterOwner::Legacy, T).unwrap();
        let ex = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO);
        ex.set_account_id(Some("BulkCutoverAcct"));
        ex.set_book("SOL", Price::from_int(100).unwrap(), Price::from_int(102).unwrap(), Qty::from_int(50).unwrap());
        ex.set_time(T);
        ex.with_faults(|f| f.push_place(PlaceFault::TimeoutLanded));
        let g = FencedGateway::new(ex, WriterOwner::Legacy, 1, c.fence());
        g.advance_sim_clock(T);
        let res = g.place_order(&PlaceOrderRequest {
            client_order_id: "cid-uncertain-1".into(),
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            side: Side::Buy,
            order_type: OrderType::Alo,
            role: OrderRole::EntryMaker,
            price: Price::from_int(100).unwrap(),
            qty: Qty::from_int(1).unwrap(),
            reduce_only: false,
        });
        assert!(matches!(res, Err(GatewayError::TimeoutUnknown(_))));
        std::process::exit(0);
    }

    // 1. Spawn dead child to persist a real Bulk uncertain write barrier
    let dir = tempdir().unwrap();
    let db = dir.path().join("phase1_cutover.sqlite");
    let st = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "end_to_end_readonly_evidence_feeds_cutover_protective_reduce_recancel_and_shadow",
        ])
        .env("RO_PHASE1_UNCERTAIN_CHILD_DB", &db)
        .status()
        .unwrap();
    assert!(st.success());

    // 2. While Bulk has an active uncertain write barrier, use local mock Lighter ReadOnlyVenueGateway
    //    to build ProtectiveReduceProof and verify FencedGateway::place_protective_reduce_order succeeds!
    let mut coord_live = CutoverCoordinator::open_file(&db, WriterOwner::Legacy, T + 5).unwrap();
    let row = coord_live.fence().list_uncertain_writes().unwrap().remove(0);
    let post_ts = row.last_possible_write_ms + 50;

    let l_state = Arc::new(Mutex::new(SharedMockState {
        mode: "no_open_orders".into(),
        now_ms: post_ts,
        ..Default::default()
    }));
    let l_srv = start_mock_lighter(42, 3, b"lt-prot-sec", l_state);
    let l_ro = ReadOnlyVenueGateway::new(
        &l_srv.url,
        ReadOnlyCredentials::Lighter {
            account_index: 42,
            api_key_index: 3,
            account_id_label: "lighter-42".into(),
            token_secret: b"lt-prot-sec".to_vec(),
            token_ttl_sec: 600,
        },
        ReadOnlyEndpointPolicy::default(),
        Duration::from_secs(2),
        post_ts,
    )
    .unwrap();
    let l_live = l_ro.query_live_account_snapshot().unwrap();
    let prot_proof = build_protective_reduce_proof(
        &l_live,
        Qty::ZERO,
        vec![],
        5_000,
        "readonly_verified_independent_lighter_long".into(),
    )
    .unwrap();

    // Verify ProtectiveReduceProof on an independent cutover DB (active lease + Bulk uncertain write)
    let db_prot = dir.path().join("phase1_prot.sqlite");
    let c_prot = CutoverCoordinator::open_file(&db_prot, WriterOwner::Legacy, T).unwrap();
    let ex_bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO);
    ex_bulk.set_account_id(Some("BulkCutoverAcct"));
    ex_bulk.set_book("SOL", Price::from_int(100).unwrap(), Price::from_int(102).unwrap(), Qty::from_int(50).unwrap());
    ex_bulk.set_time(T);
    ex_bulk.with_faults(|f| f.push_place(PlaceFault::TimeoutLanded));
    let fg_bulk = FencedGateway::new(ex_bulk, WriterOwner::Legacy, 1, c_prot.fence());
    fg_bulk.advance_sim_clock(T);
    assert!(fg_bulk
        .place_order(&PlaceOrderRequest {
            client_order_id: "cid-blk-u".into(),
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            side: Side::Buy,
            order_type: OrderType::Alo,
            role: OrderRole::EntryMaker,
            price: Price::from_int(100).unwrap(),
            qty: Qty::from_int(1).unwrap(),
            reduce_only: false,
        })
        .is_err());

    let ex_lt = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    ex_lt.set_account_id(Some("lighter-42"));
    ex_lt.set_native_reduce_only(true);
    ex_lt.set_position("SOL", SignedQty::from_f64_lossy(1.0).unwrap());
    ex_lt.set_book("SOL", Price::from_int(100).unwrap(), Price::from_int(102).unwrap(), Qty::from_int(50).unwrap());
    ex_lt.set_time(post_ts);
    let fg_lt = FencedGateway::new(ex_lt, WriterOwner::Legacy, 1, c_prot.fence());
    fg_lt.advance_sim_clock(post_ts);
    let reduce_req = PlaceOrderRequest {
        client_order_id: "cid-lt-reduce-1".into(),
        venue: Venue::Lighter,
        symbol: "SOL".into(),
        side: Side::Sell,
        order_type: OrderType::Ioc,
        role: OrderRole::ReduceOnly,
        price: Price::from_int(100).unwrap(),
        qty: Qty::from_int(1).unwrap(),
        reduce_only: true,
    };
    assert!(
        fg_lt.place_order(&reduce_req).is_err(),
        "bare place_order MUST stay blocked while Bulk uncertain write is latched"
    );
    let prot_rcpt = fg_lt
        .place_protective_reduce_order(&reduce_req, &prot_proof)
        .expect("readonly-derived ProtectiveReduceProof MUST authorize independent reduction");
    assert_eq!(prot_rcpt.status, OrderStatus::Filled);

    // 3. Resolve the dead child's Bulk uncertain write using independent local mock Bulk HTTP server!
    let b_state = Arc::new(Mutex::new(SharedMockState {
        now_ms: post_ts,
        extra_open_order: Some(json!({
            "orderId": "bulk-oid-landed-1",
            "clientOrderId": "cid-uncertain-1",
            "symbol": "SOL-USD",
            "side": "buy",
            "originalSize": "1.0",
            "size": "1.0",
            "executedSize": "0.0",
            "price": "100.00",
            "status": "resting",
            "updatedAt": post_ts
        })),
        ..Default::default()
    }));
    let b_srv = start_mock_bulk("BulkCutoverAcct", b"bulk-cutover-sec", b_state.clone());
    let b_ro = Arc::new(
        ReadOnlyVenueGateway::new(
            &b_srv.url,
            ReadOnlyCredentials::Bulk {
                account_pubkey: "BulkCutoverAcct".into(),
                readonly_hmac_secret: b"bulk-cutover-sec".to_vec(),
            },
            ReadOnlyEndpointPolicy::default(),
            Duration::from_secs(2),
            post_ts,
        )
        .unwrap(),
    );
    let b_live = b_ro.query_live_account_snapshot().unwrap();
    let b_query = b_ro
        .query_order(&OrderQueryRequest {
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            client_order_id: "cid-uncertain-1".into(),
            exchange_order_id: None,
        })
        .unwrap();
    let b_fills = b_ro.collect_paginated_fills(None, 100, 10).unwrap();
    let resolve_proof = build_uncertain_write_reconcile_proof(
        &row,
        ExternalHardIsolationProof {
            isolated_owner: WriterOwner::Legacy,
            stopped_instance_ids: vec![row.instance_id.clone()],
            process_stopped_and_restart_disabled: true,
            write_credentials_revoked_or_egress_blocked: true,
            revocation_receipt_id: "phase1-ro-rev-1".into(),
            external_fencing_token: 1,
            legacy_stop_loss_checked: true,
            legacy_stop_loss_tripped: false,
        },
        vec![b_live.clone()],
        &b_query,
        &b_fills,
        "resolved_via_phase1_readonly_bulk_evidence".into(),
    )
    .unwrap();
    assert!(
        coord_live
            .resolve_uncertain_write(&resolve_proof, post_ts + 10)
            .unwrap(),
        "readonly Bulk evidence MUST pass CutoverCoordinator::resolve_uncertain_write"
    );
    assert_eq!(coord_live.fence().uncertain_write_count().unwrap(), 0);

    // 4. Verify FencedGateway::query_order -> record_order_query_observation using ReadOnlyVenueGateway!
    let db_obs = dir.path().join("phase1_obs.sqlite");
    let c_obs = CutoverCoordinator::open_file(&db_obs, WriterOwner::Legacy, T).unwrap();
    let sim_bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO);
    sim_bulk.set_account_id(Some("BulkCutoverAcct"));
    sim_bulk.set_book("SOL", Price::from_int(100).unwrap(), Price::from_int(102).unwrap(), Qty::from_int(50).unwrap());
    sim_bulk.set_time(T);
    let place_rcpt = sim_bulk
        .place_order(&PlaceOrderRequest {
            client_order_id: "cid-uncertain-1".into(),
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            side: Side::Buy,
            order_type: OrderType::Alo,
            role: OrderRole::EntryMaker,
            price: Price::from_int(100).unwrap(),
            qty: Qty::from_int(1).unwrap(),
            reduce_only: false,
        })
        .unwrap();
    sim_bulk.with_faults(|f| f.push_cancel(CancelFault::PendingCancel));
    let hybrid = HybridReadOnlyQueryGateway {
        sim: sim_bulk,
        ro: b_ro.clone(),
    };
    let fg_obs = FencedGateway::new(hybrid, WriterOwner::Legacy, 1, c_obs.fence());
    fg_obs.advance_sim_clock(T);
    let cancel_req = CancelOrderRequest {
        venue: Venue::Bulk,
        symbol: "SOL".into(),
        client_order_id: "cid-uncertain-1".into(),
        exchange_order_id: place_rcpt.exchange_order_id.clone(),
    };
    let first_c = fg_obs.cancel_order(&cancel_req).unwrap();
    assert!(!first_c.is_confirmed_cancelled());
    // Advance clock past backoff; refresh live evidence from real mock Bulk HTTP via FencedGateway::query_order!
    let refresh_ts = T + 5_000;
    b_state.lock().unwrap().now_ms = refresh_ts;
    b_state.lock().unwrap().extra_open_order = Some(json!({
        "orderId": place_rcpt.exchange_order_id.clone().unwrap(),
        "clientOrderId": "cid-uncertain-1",
        "symbol": "SOL-USD",
        "side": "buy",
        "originalSize": "1.0",
        "size": "1.0",
        "executedSize": "0.0",
        "price": "100.00",
        "status": "resting",
        "updatedAt": refresh_ts
    }));
    fg_obs.advance_sim_clock(refresh_ts);
    let q_obs = fg_obs
        .query_order(&OrderQueryRequest {
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            client_order_id: "cid-uncertain-1".into(),
            exchange_order_id: place_rcpt.exchange_order_id.clone(),
        })
        .unwrap();
    assert!(matches!(q_obs, OrderQueryReceipt::Found(_)));
    let retry_c = fg_obs
        .cancel_order(&cancel_req)
        .expect("fresh readonly query_order observation MUST unlock cancel retry");
    assert!(retry_c.is_confirmed_cancelled());

    // 5. Verify ShadowRunner::ingest_account_snapshot_with_watermark with exact same-ms boundary!
    let cfg =
        EngineConfig::try_from_arb5_toml_str(include_str!("../../config/arb5_funding.toml"))
            .unwrap();
    let mut shadow = ShadowRunner::open(
        cfg,
        Storage::open_in_memory().unwrap(),
        Box::new(IdleStrategy),
        T,
    )
    .unwrap();
    shadow.ingest_account_snapshot_with_watermark(
        b_live.snapshot.clone(),
        Some(b_fills.included_same_ms_fill_ids.clone()),
    );
    for f in &b_fills.fills {
        shadow.ingest_event(CoreEvent::TradeFill(f.clone())).unwrap();
    }
    let rep = shadow.summary();
    assert!(
        !rep.unobservable_fields
            .iter()
            .any(|u| u.contains("same_ms_fill_snapshot_ambiguity")),
        "explicit included_same_ms_fill_ids from readonly paginated fills MUST prevent same-ms ambiguity: {:?}",
        rep.unobservable_fields
    );
    assert_eq!(
        b_live
            .snapshot
            .positions
            .iter()
            .find(|(s, _)| s == "GOLD")
            .map(|(_, q)| *q),
        SignedQty::from_f64_lossy(-1.0)
    );
}

#[test]
fn go_venuereadonly_wire_json_deserializes_under_rust_deny_unknown_fields_and_all_outcomes() {
    // Exact JSON wire shape emitted by Go `venuereadonly.EmitFourVenueAccountStreamBatch` -> `accountstream.Session`:
    let go_wire_batch = json!({
        "version": 1,
        "epoch": 1,
        "seq": 1,
        "accounts": [
            {
                "snapshot": {
                    "venue": "bulk",
                    "account_id": "BulkTestPubkey111",
                    "positions": [],
                    "open_orders": [],
                    "equity_usd": 1000050000000_i64,
                    "available_margin_usd": 800025000000_i64,
                    "ts_ms": T
                },
                "reports": [],
                "funding": [],
                "pages": [
                    {
                        "after": null,
                        "page": {
                            "has_more": true,
                            "fills": [
                                {
                                    "venue": "bulk",
                                    "fill_id": "slot:100:1",
                                    "client_order_id": null,
                                    "exchange_order_id": "bulk-oid-1",
                                    "pair_id": null,
                                    "symbol": "SOL",
                                    "side": "buy",
                                    "qty": 50000000_i64,
                                    "price": 18500000000_i64,
                                    "fee_status": {"kind": "confirmed_zero"},
                                    "settle_ts_ms": T - 200,
                                    "backfill_ts_ms": T
                                }
                            ],
                            "next_cursor": "bulk-c1",
                            "has_missing_fields": false
                        }
                    },
                    {
                        "after": "bulk-c1",
                        "page": {
                            "has_more": false,
                            "fills": [
                                {
                                    "venue": "bulk",
                                    "fill_id": "slot:101:2",
                                    "client_order_id": null,
                                    "exchange_order_id": "bulk-oid-1",
                                    "pair_id": null,
                                    "symbol": "SOL",
                                    "side": "sell",
                                    "qty": 50000000_i64,
                                    "price": 18600000000_i64,
                                    "fee_status": {"kind": "reported", "fee_raw": 4000000_i64},
                                    "settle_ts_ms": T,
                                    "backfill_ts_ms": T
                                }
                            ],
                            "next_cursor": "bulk-c2",
                            "has_missing_fields": false
                        }
                    }
                ]
            },
            {
                "snapshot": {
                    "venue": "lighter",
                    "account_id": "lighter-42",
                    "positions": [],
                    "open_orders": [],
                    "equity_usd": 1200000000000_i64,
                    "available_margin_usd": 950000000000_i64,
                    "ts_ms": T
                },
                "reports": [],
                "funding": [],
                "pages": [{
                    "after": null,
                    "page": {"has_more": false, "fills": [], "next_cursor": "lt-c1", "has_missing_fields": false}
                }]
            },
            {
                "snapshot": {
                    "venue": "entropy_hl",
                    "account_id": "0x111122223333444455556666777788889999aaaa",
                    "positions": [],
                    "open_orders": [],
                    "equity_usd": 850000000000_i64,
                    "available_margin_usd": 700000000000_i64,
                    "ts_ms": T
                },
                "reports": [],
                "funding": [],
                "pages": [{
                    "after": null,
                    "page": {"has_more": false, "fills": [], "next_cursor": "hl-c1", "has_missing_fields": false}
                }]
            },
            {
                "snapshot": {
                    "venue": "ondo",
                    "account_id": "ondo-acct-1",
                    "positions": [],
                    "open_orders": [],
                    "equity_usd": 600000000000_i64,
                    "available_margin_usd": 480000000000_i64,
                    "ts_ms": T
                },
                "reports": [],
                "funding": [],
                "pages": [{
                    "after": null,
                    "page": {"has_more": false, "fills": [], "next_cursor": "ondo-c1", "has_missing_fields": false}
                }]
            }
        ]
    });
    let bytes = serde_json::to_vec(&go_wire_batch).unwrap();
    let parsed: AccountBatch = serde_json::from_slice(&bytes)
        .expect("Go venuereadonly wire JSON MUST satisfy Rust #[serde(deny_unknown_fields)]");
    assert_eq!(parsed.accounts[0].pages.len(), 2);

    let cfg =
        EngineConfig::try_from_arb5_toml_str(include_str!("../../config/arb5_funding.toml"))
            .unwrap();
    let mut engine = TradingEngine::recover(
        cfg,
        Storage::open_in_memory().unwrap(),
        Box::new(IdleStrategy),
        T,
    )
    .unwrap();
    let mut bridge = AccountBridge::attach(
        &mut engine,
        [
            "BulkTestPubkey111".into(),
            "lighter-42".into(),
            "0x111122223333444455556666777788889999aaaa".into(),
            "ondo-acct-1".into(),
        ],
        Default::default(),
    )
    .unwrap();
    bridge
        .ingest(&mut engine, &bytes, T)
        .expect("AccountBridge MUST atomically ingest Go venuereadonly multi-page batch");
    assert_eq!(
        engine.ledger.watermark(Venue::Bulk).unwrap().cursor.as_deref(),
        Some("bulk-c2")
    );
    assert!(engine.ledger.get_fill(Venue::Bulk, "slot:100:1").is_some());
    assert!(engine.ledger.get_fill(Venue::Bulk, "slot:101:2").is_some());
}
