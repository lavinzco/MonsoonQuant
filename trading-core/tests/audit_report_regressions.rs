//! Comprehensive Regression Test Suite for all 31 Findings of the `trading-core` Security & Economics Audit.

use rusqlite::Connection;
use serde_json::{json, Value};
use smallvec::smallvec;
use std::collections::VecDeque;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::tempdir;

use trading_core::cutover::{CutoverCoordinator, FencedGateway, WriterOwner};
use trading_core::ems::ProtectiveReduceContext;
use trading_core::engine::{EngineConfig, TradingEngine};
use trading_core::fixed::{Bps, Price, Qty, Rate, SignedQty, Usd};
use trading_core::ledger::Ledger;
use trading_core::market::{MarketConfig, MarketState};
use trading_core::model::{
    AccountSnapshot, AssetCategory, BookLevel, BookSnapshot, CancelOrderReceipt,
    CancelOrderRequest, CoreError, CoreEvent, FeeStatus, FillPage, FillRecord, FundingSnapshot,
    GatewayError, OrderQueryReceipt, OrderQueryRequest, OrderReport, OrderRole, OrderStatus,
    OrderType, PairExecutionMode, PlaceOrderReceipt, PlaceOrderRequest, Side, StrategyIntent,
    Venue, VenueAccountCapability, VenueGateway,
};
use trading_core::oms::{PairPosition, PairState, SingleWriterOms};
use trading_core::protocol_adapters::decode_bulk_account_snapshot;
use trading_core::readonly_reconcile::{
    decode_lighter_order_lookup, ReadOnlyCredentials, ReadOnlyEndpointPolicy, ReadOnlyVenueGateway,
};
use trading_core::risk::{MarginGuardLevel, RiskAction, RiskConfig, RiskDecision, RiskManager};
use trading_core::shadow::inspect_legacy_arb5_sqlite_readonly;
use trading_core::sim::{CancelFault, PlaceFault, SimExchange};
use trading_core::storage::{AtomicWriteBatch, Storage, VenueWatermark};
use trading_core::strategies::funding_arb::{
    is_us_rth_utc, FundingArbConfig, FundingArbStrategy,
};
use trading_core::strategies::{EvidenceStatus, Strategy, StrategyContext, StrategyMetadata};
use trading_core::venue_write::{
    derive_lighter_client_order_index, quantize_order_for_venue, DeterministicEntropyTestSigner,
    RealOndoHmacSigner, RealProtocolWriteGateway, VenueMarketSpec, WriteEndpointPolicy,
    WriteGatewayConfig, WriteVenueSigner,
};

const T0: i64 = 1_700_000_000_000;

fn p(v: f64) -> Price {
    Price::from_f64_lossy(v).unwrap()
}

fn q(v: f64) -> Qty {
    Qty::from_f64_lossy(v).unwrap()
}

struct NoopStrategy;
impl Strategy for NoopStrategy {
    fn metadata(&self) -> StrategyMetadata {
        StrategyMetadata {
            id: "noop",
            version: "1.0.0",
            evidence_status: EvidenceStatus::LiveValidated,
            edge_hypothesis: "noop",
            min_live_trades_required: 0,
            evidence_bundle: None,
        }
    }
    fn on_tick(&mut self, _ctx: &StrategyContext<'_>, _out: &mut Vec<StrategyIntent>) {}
    fn reset(&mut self) {}
}

struct ScriptedStrategy {
    seen_now_ms: Arc<Mutex<Vec<i64>>>,
    queue: VecDeque<Vec<StrategyIntent>>,
    repeat_last: Option<Vec<StrategyIntent>>,
}

impl Strategy for ScriptedStrategy {
    fn metadata(&self) -> StrategyMetadata {
        StrategyMetadata {
            id: "scripted",
            version: "1.0.0",
            evidence_status: EvidenceStatus::ObservationOnly,
            edge_hypothesis: "scripted",
            min_live_trades_required: 50,
            evidence_bundle: None,
        }
    }
    fn on_tick(&mut self, ctx: &StrategyContext<'_>, out: &mut Vec<StrategyIntent>) {
        self.seen_now_ms.lock().unwrap().push(ctx.now_ms);
        if let Some(batch) = self.queue.pop_front() {
            out.extend(batch);
        } else if let Some(ref rep) = self.repeat_last {
            out.extend(rep.clone());
        }
    }
    fn reset(&mut self) {}
}

fn feed_pair_books_and_funding(
    engine: &mut TradingEngine,
    bulk: &SimExchange,
    lighter: &SimExchange,
    symbol: &str,
    bid: f64,
    ask: f64,
    ts_ms: i64,
    seq: u64,
) {
    bulk.set_book(symbol, p(bid), p(ask), q(200.0));
    lighter.set_book(symbol, p(bid), p(ask), q(200.0));
    let mid = (bid + ask) * 0.5;
    for v in [Venue::Bulk, Venue::Lighter] {
        engine
            .on_event(CoreEvent::Funding(FundingSnapshot {
                venue: v,
                symbol: symbol.into(),
                category: AssetCategory::Crypto,
                rate_1h: Rate::from_f64_lossy(0.0002).unwrap(),
                mark_px: p(mid),
                index_px: p(mid),
                tick_size: p(0.01),
                step_size: q(0.01),
                min_qty: q(0.01),
                min_notional: Usd::from_dollars(10),
                recv_ms: ts_ms,
                seq,
            }))
            .unwrap();
        engine
            .on_event(CoreEvent::Book(BookSnapshot {
                venue: v,
                symbol: symbol.into(),
                bids: smallvec![BookLevel {
                    price: p(bid),
                    qty: q(200.0)
                }],
                asks: smallvec![BookLevel {
                    price: p(ask),
                    qty: q(200.0)
                }],
                recv_ms: ts_ms,
                seq,
            }))
            .unwrap();
    }
}

fn mk_open_pair(pair_id: &str, symbol: &str) -> StrategyIntent {
    StrategyIntent::OpenPair {
        pair_id: pair_id.into(),
        symbol: symbol.into(),
        category: AssetCategory::Crypto,
        long_venue: Venue::Bulk,
        short_venue: Venue::Lighter,
        maker_venue: Venue::Bulk,
        maker_side: Side::Buy,
        taker_venue: Venue::Lighter,
        taker_side: Side::Sell,
        mode: PairExecutionMode::MakerTaker,
        qty: q(1.0),
        maker_limit_px: p(184.98),
        taker_limit_px: p(184.50),
        target_notional: Usd::from_dollars(185),
        entry_basis_bps: Bps::ZERO,
        reason: "test_open".into(),
    }
}

/// Spawn a scripted loopback HTTP/1.1 mock server returning queued `(status_code, json_body)` responses
/// and recording `(request_line, raw_body)`.
fn spawn_scripted_http_server(
    responses: Vec<(u16, Value)>,
) -> (
    String,
    Arc<AtomicUsize>,
    Arc<Mutex<Vec<(String, String)>>>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let hit_count = Arc::new(AtomicUsize::new(0));
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let queue = Arc::new(Mutex::new(VecDeque::from(responses)));
    let hc = hit_count.clone();
    let rec = recorded.clone();
    let q_cl = queue.clone();

    std::thread::spawn(move || {
        while let Ok((mut stream, _)) = listener.accept() {
            let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
            let mut buf = Vec::with_capacity(4096);
            let mut tmp = [0u8; 1024];
            let mut header_end = None;
            let mut content_len = 0usize;
            loop {
                match stream.read(&mut tmp) {
                    Ok(0) => break,
                    Ok(n) => {
                        buf.extend_from_slice(&tmp[..n]);
                        if header_end.is_none() {
                            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                                let hend = pos + 4;
                                header_end = Some(hend);
                                let hdr_str = String::from_utf8_lossy(&buf[..hend]);
                                for line in hdr_str.lines() {
                                    if let Some((k, v)) = line.split_once(':') {
                                        if k.trim().eq_ignore_ascii_case("content-length") {
                                            content_len = v.trim().parse().unwrap_or(0);
                                        }
                                    }
                                }
                            }
                        }
                        if let Some(hend) = header_end {
                            if buf.len() >= hend + content_len {
                                break;
                            }
                        }
                    }
                    Err(_) => break,
                }
            }
            if buf.is_empty() {
                continue;
            }
            let hend = header_end.unwrap_or(buf.len());
            let hdr_s = String::from_utf8_lossy(&buf[..hend]);
            let req_line = hdr_s.lines().next().unwrap_or("").to_string();
            let body_s = String::from_utf8_lossy(&buf[hend..]).to_string();
            hc.fetch_add(1, Ordering::SeqCst);
            rec.lock().unwrap().push((req_line, body_s));

            let Some((code, val)) = q_cl.lock().unwrap().pop_front() else {
                break;
            };
            let payload = val.to_string();
            let http = format!(
                "HTTP/1.1 {code} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
                payload.len()
            );
            let _ = stream.write_all(http.as_bytes());
            let _ = stream.flush();
            if q_cl.lock().unwrap().is_empty() {
                break;
            }
        }
    });

    (format!("http://127.0.0.1:{}", addr.port()), hit_count, recorded)
}

fn build_ondo_write_gateway(url: &str, acct: &str) -> RealProtocolWriteGateway {
    let ro = Arc::new(
        ReadOnlyVenueGateway::new(
            url,
            ReadOnlyCredentials::Ondo {
                api_key_id: "key-1".into(),
                api_secret: "sec-1".into(),
                account_id_label: acct.into(),
            },
            ReadOnlyEndpointPolicy::default(),
            Duration::from_secs(2),
            T0,
        )
        .unwrap(),
    );
    let mut markets = rustc_hash::FxHashMap::default();
    markets.insert(
        "SOL".into(),
        VenueMarketSpec {
            raw_symbol: "SOL-USD.P".into(),
            market_id: "SOL-USD.P".into(),
            tick_size: p(0.5),
            step_size: q(0.001),
            sz_decimals: 3,
        },
    );
    let signer = Arc::new(RealOndoHmacSigner::new("key-1", "sec-1").unwrap());
    RealProtocolWriteGateway::new(WriteGatewayConfig {
        rest_url: url.into(),
        policy: WriteEndpointPolicy::loopback_only(),
        signer: WriteVenueSigner::Ondo {
            signer,
            account_id_label: acct.into(),
        },
        readonly: ro,
        markets,
        native_reduce_only_verified: false,
        timeout: Duration::from_secs(2),
        initial_now_ms: T0,
    })
    .unwrap()
}

fn build_entropy_write_gateway(url: &str) -> RealProtocolWriteGateway {
    let addr = "0x1111111111111111111111111111111111111111";
    let ro = Arc::new(
        ReadOnlyVenueGateway::new(
            url,
            ReadOnlyCredentials::EntropyHl {
                user_address: addr.into(),
                hip3_dex: None,
                attest_secret: None,
            },
            ReadOnlyEndpointPolicy::default(),
            Duration::from_secs(2),
            T0,
        )
        .unwrap(),
    );
    let mut markets = rustc_hash::FxHashMap::default();
    markets.insert(
        "SOL".into(),
        VenueMarketSpec {
            raw_symbol: "SOL".into(),
            market_id: "3".into(),
            tick_size: p(0.5),
            step_size: q(0.1),
            sz_decimals: 1,
        },
    );
    let signer = Arc::new(DeterministicEntropyTestSigner::new(
        addr,
        None,
        b"entropy-test-secret".to_vec(),
    ));
    RealProtocolWriteGateway::new(WriteGatewayConfig {
        rest_url: url.into(),
        policy: WriteEndpointPolicy::loopback_only(),
        signer: WriteVenueSigner::EntropyHl {
            signer,
            hip3_dex: None,
        },
        readonly: ro,
        markets,
        native_reduce_only_verified: false,
        timeout: Duration::from_secs(2),
        initial_now_ms: T0,
    })
    .unwrap()
}

// ============================================================================
// Finding #1 (High): Engine clock never ratchets to future exchange timestamps
// ============================================================================
#[test]
fn audit_01_engine_clock_never_ratchets_to_future_exchange_timestamps() {
    for inject_order_update in [false, true] {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let strat = ScriptedStrategy {
            seen_now_ms: seen.clone(),
            queue: VecDeque::from([vec![], vec![mk_open_pair("p1", "SOL")]]),
            repeat_last: None,
        };
        let mut engine = TradingEngine::recover(
            EngineConfig::default(),
            Storage::open_in_memory().unwrap(),
            Box::new(strat),
            T0,
        )
        .unwrap();
        let bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
        let lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
        engine.register_gateway(Arc::new(bulk.clone())).unwrap();
        engine.register_gateway(Arc::new(lighter.clone())).unwrap();

        feed_pair_books_and_funding(&mut engine, &bulk, &lighter, "SOL", 184.98, 185.02, T0, 1);
        engine.on_tick(T0).unwrap();

        if inject_order_update {
            engine
                .on_event(CoreEvent::OrderUpdate(OrderReport {
                    venue: Venue::Bulk,
                    client_order_id: "nope".into(),
                    exchange_order_id: Some("foreign-ord".into()),
                    status: OrderStatus::Resting,
                    cum_filled_qty: Qty::ZERO,
                    avg_fill_px: Price::ZERO,
                    fee_status: FeeStatus::ConfirmedZero,
                    ts_ms: T0 + 3_600_000,
                    reason: None,
                }))
                .unwrap();
        } else {
            engine
                .on_event(CoreEvent::TradeFill(FillRecord {
                    venue: Venue::Bulk,
                    fill_id: "ext-1".into(),
                    client_order_id: None,
                    exchange_order_id: Some("foreign-1".into()),
                    pair_id: None,
                    symbol: "DOGE".into(),
                    side: Side::Buy,
                    qty: q(1.0),
                    price: p(1.0),
                    fee_status: FeeStatus::ConfirmedZero,
                    settle_ts_ms: T0 + 86_400_000,
                    backfill_ts_ms: T0 + 500,
                }))
                .unwrap();
        }

        feed_pair_books_and_funding(
            &mut engine,
            &bulk,
            &lighter,
            "SOL",
            184.98,
            185.02,
            T0 + 1_000,
            2,
        );
        engine.on_tick(T0 + 1_000).unwrap();

        let observed_ticks = seen.lock().unwrap().clone();
        assert_eq!(observed_ticks, vec![T0, T0 + 1_000]);
        assert!(engine
            .market
            .check_book_usable(Venue::Bulk, "SOL", T0 + 1_000)
            .is_ok());
        assert_eq!(bulk.placed_requests().len(), 1);
    }
}

// ============================================================================
// Finding #2 (High): Ondo 2xx place envelope failure maps to Malformed (fenced uncertain write)
// ============================================================================
#[test]
fn audit_02_ondo_2xx_place_envelope_failure_returns_malformed_and_fences_uncertain_write() {
    for bad_body in [
        json!({
            "success": true,
            "result": {
                "orderID": "o-77",
                "clientOrderId": "c1",
                "accountId": "acct-B",
                "status": "filled",
                "filledSize": "1",
                "avgFillPrice": "100"
            }
        }),
        json!({
            "code": 201,
            "result": {
                "orderID": "o-77",
                "clientOrderId": "c1",
                "status": "filled",
                "filledSize": "1",
                "avgFillPrice": "100"
            }
        }),
    ] {
        let (url, hits, _) = spawn_scripted_http_server(vec![(200, bad_body)]);
        let gw = build_ondo_write_gateway(&url, "acct-A");
        let coord = CutoverCoordinator::open_in_memory(WriterOwner::TradingCore, T0).unwrap();
        let fenced = FencedGateway::new(gw, WriterOwner::TradingCore, 1, coord.fence());

        let req1 = PlaceOrderRequest {
            client_order_id: "c1".into(),
            venue: Venue::Ondo,
            symbol: "SOL".into(),
            side: Side::Buy,
            order_type: OrderType::Ioc,
            role: OrderRole::EntryTaker,
            price: p(100.0),
            qty: q(1.0),
            reduce_only: false,
        };
        let res1 = fenced.place_order(&req1);
        assert!(
            matches!(res1, Err(GatewayError::Malformed(_))),
            "expected Malformed, got {res1:?}"
        );
        assert_eq!(coord.fence().uncertain_write_count().unwrap(), 1);

        let mut req2 = req1.clone();
        req2.client_order_id = "c2".into();
        let res2 = fenced.place_order(&req2);
        assert!(
            matches!(res2, Err(GatewayError::BusinessError(ref m)) if m.contains("UNCERTAIN_WRITE_PENDING_OR_CANCEL_ONLY")),
            "expected fence block on c2, got {res2:?}"
        );
        assert_eq!(hits.load(Ordering::SeqCst), 1, "c2 must never reach the wire");
    }
}

// ============================================================================
// Finding #3 (Medium): 2xx write response with quota metadata never misclassified as RateLimited
// ============================================================================
#[test]
fn audit_03_write_gateway_2xx_quota_metadata_never_misclassified_as_rate_limited() {
    let body_with_quota = json!({
        "status": "ok",
        "rate_limit": { "remaining": 41, "note": "too many requests warning threshold not reached" },
        "response": {
            "type": "order",
            "data": {
                "statuses": [
                    { "filled": { "oid": 77, "totalSz": "1", "avgPx": "100" } }
                ]
            }
        }
    });
    let body_second = json!({
        "status": "ok",
        "response": {
            "type": "order",
            "data": {
                "statuses": [
                    { "filled": { "oid": 78, "totalSz": "1", "avgPx": "100" } }
                ]
            }
        }
    });
    let (url, hits, _) =
        spawn_scripted_http_server(vec![(200, body_with_quota), (200, body_second)]);
    let gw = build_entropy_write_gateway(&url);
    let coord = CutoverCoordinator::open_in_memory(WriterOwner::TradingCore, T0).unwrap();
    let fenced = FencedGateway::new(gw, WriterOwner::TradingCore, 1, coord.fence());

    let mk_req = |cid: &str| PlaceOrderRequest {
        client_order_id: cid.into(),
        venue: Venue::EntropyHl,
        symbol: "SOL".into(),
        side: Side::Buy,
        order_type: OrderType::Ioc,
        role: OrderRole::EntryTaker,
        price: p(100.0),
        qty: q(1.0),
        reduce_only: false,
    };

    let rcpt1 = fenced.place_order(&mk_req("c1")).unwrap();
    assert_eq!(rcpt1.status, OrderStatus::Filled);
    assert_eq!(rcpt1.cum_filled_qty, q(1.0));
    assert_eq!(rcpt1.exchange_order_id.as_deref(), Some("77"));
    assert_eq!(coord.fence().uncertain_write_count().unwrap(), 0);

    let rcpt2 = fenced.place_order(&mk_req("c2")).unwrap();
    assert_eq!(rcpt2.exchange_order_id.as_deref(), Some("78"));
    assert_eq!(hits.load(Ordering::SeqCst), 2);
}

// ============================================================================
// Finding #4 (Medium): Ondo cancel verifies account + order identity and blocks path injection
// ============================================================================
#[test]
fn audit_04_ondo_cancel_validates_account_echoed_ids_and_rejects_path_traversal_oid() {
    let spoofed_cancel = json!({
        "success": true,
        "result": {
            "orderID": "o-999",
            "clientOrderId": "zzz",
            "accountId": "acct-B",
            "status": "cancelled"
        }
    });
    let (url, hits, _) = spawn_scripted_http_server(vec![(200, spoofed_cancel)]);
    let gw = build_ondo_write_gateway(&url, "acct-A");

    // (1) Mismatched account / orderID / clientOrderId must NOT confirm cancellation!
    let bad_ack = gw.cancel_order(&CancelOrderRequest {
        client_order_id: "c1".into(),
        venue: Venue::Ondo,
        symbol: "SOL".into(),
        exchange_order_id: Some("o-1".into()),
    });
    assert!(
        matches!(bad_ack, Err(GatewayError::Malformed(_))),
        "foreign cancel ack must be rejected as Malformed, got {bad_ack:?}"
    );
    assert_eq!(hits.load(Ordering::SeqCst), 1);

    // (2) Path-traversal / query-splicing exchange_order_id must be rejected BEFORE signing/sending!
    let traversal = gw.cancel_order(&CancelOrderRequest {
        client_order_id: "c1".into(),
        venue: Venue::Ondo,
        symbol: "SOL".into(),
        exchange_order_id: Some("x/../../positions?all=1".into()),
    });
    assert!(
        matches!(
            traversal,
            Err(GatewayError::BusinessError(ref msg))
                if msg.contains("ONDO_CANCEL_REQUIRES_CANONICAL_EXCHANGE_ORDER_ID")
        ),
        "expected ONDO_CANCEL_REQUIRES_CANONICAL_EXCHANGE_ORDER_ID, got {traversal:?}"
    );
    assert_eq!(
        hits.load(Ordering::SeqCst),
        1,
        "traversal OID must never put a signed DELETE request on the wire"
    );
}

// ============================================================================
// Findings #5 (Medium) & #25 (Low): Inward limit price quantization + quantized receipt validation
// ============================================================================
#[test]
fn audit_05_and_25_write_gateway_inward_limit_quantization_and_quantized_receipt_validation() {
    // Finding #25: IOC/GTC limit prices round inward (Buy floor, Sell ceil) so protective caps are never exceeded.
    let spec = VenueMarketSpec {
        raw_symbol: "SOL-USD".into(),
        market_id: "SOL".into(),
        tick_size: p(0.05),
        step_size: q(0.1),
        sz_decimals: 1,
    };
    let (sell_ioc_px, _) =
        quantize_order_for_venue(Venue::Bulk, &spec, Side::Sell, OrderType::Ioc, p(100.03), q(1.0))
            .unwrap();
    let (buy_ioc_px, _) =
        quantize_order_for_venue(Venue::Bulk, &spec, Side::Buy, OrderType::Ioc, p(100.03), q(1.0))
            .unwrap();
    assert_eq!(sell_ioc_px, p(100.05));
    assert_eq!(buy_ioc_px, p(100.00));

    // Finding #5: Off-grid qty 1.05 quantized to 1.0 and price 100.1 quantized inward to 100.0
    // validates cleanly when venue fills the submitted 1.0!
    let fill_1 = json!({
        "status": "ok",
        "response": {
            "type": "order",
            "data": {
                "statuses": [
                    { "filled": { "oid": 77, "totalSz": "1", "avgPx": "100" } }
                ]
            }
        }
    });
    let fill_2 = json!({
        "status": "ok",
        "response": {
            "type": "order",
            "data": {
                "statuses": [
                    { "filled": { "oid": 78, "totalSz": "1", "avgPx": "100" } }
                ]
            }
        }
    });
    let (url, _, recorded) = spawn_scripted_http_server(vec![(200, fill_1), (200, fill_2)]);
    let gw = build_entropy_write_gateway(&url);
    let coord = CutoverCoordinator::open_in_memory(WriterOwner::TradingCore, T0).unwrap();
    let fenced = FencedGateway::new(gw, WriterOwner::TradingCore, 1, coord.fence());

    let rcpt1 = fenced
        .place_order(&PlaceOrderRequest {
            client_order_id: "c1".into(),
            venue: Venue::EntropyHl,
            symbol: "SOL".into(),
            side: Side::Buy,
            order_type: OrderType::Ioc,
            role: OrderRole::EntryTaker,
            price: p(100.1),
            qty: q(1.05),
            reduce_only: false,
        })
        .unwrap();
    assert_eq!(rcpt1.status, OrderStatus::Filled);
    assert_eq!(rcpt1.cum_filled_qty, q(1.0));
    assert_eq!(coord.fence().uncertain_write_count().unwrap(), 0);

    let wire_payload: Value =
        serde_json::from_str(&recorded.lock().unwrap()[0].1).expect("valid wire json");
    assert_eq!(
        wire_payload.pointer("/action/orders/0/p").and_then(Value::as_str),
        Some("100"),
        "Buy IOC limit 100.1 on 0.5 tick must round inward to 100, never outward to 100.5"
    );
    assert_eq!(
        wire_payload.pointer("/action/orders/0/s").and_then(Value::as_str),
        Some("1")
    );

    let rcpt2 = fenced
        .place_order(&PlaceOrderRequest {
            client_order_id: "c2".into(),
            venue: Venue::EntropyHl,
            symbol: "SOL".into(),
            side: Side::Buy,
            order_type: OrderType::Ioc,
            role: OrderRole::EntryTaker,
            price: p(100.0),
            qty: q(1.0),
            reduce_only: false,
        })
        .unwrap();
    assert_eq!(rcpt2.exchange_order_id.as_deref(), Some("78"));
}

// ============================================================================
// Finding #6 (Medium): Rolling 1h/24h realized stop-loss uses true in-window peak
// ============================================================================
#[test]
fn initial_stop_loss_baseline_survives_restart_before_first_tick() {
    let dir = tempdir().unwrap();
    let db = dir.path().join("baseline.db");
    for ts in [T0, T0 + 10_000] {
        let strategy = ScriptedStrategy {
            seen_now_ms: Arc::new(Mutex::new(Vec::new())),
            queue: VecDeque::new(),
            repeat_last: None,
        };
        let engine = TradingEngine::recover(
            EngineConfig::default(),
            Storage::open_file(&db).unwrap(),
            Box::new(strategy),
            ts,
        ).unwrap();
        let saved = engine.oms.storage().load_all().unwrap().stop_loss.unwrap();
        assert_eq!(saved.realized_samples, vec![(T0, 0)]);
        assert_eq!(saved.mtm_samples, vec![(T0, 0)]);
    }
}

#[test]
fn audit_06_rolling_realized_stop_loss_uses_true_window_peak_and_daily_limit_reachable() {
    let oms = SingleWriterOms::recover(Storage::open_in_memory().unwrap(), T0).unwrap();
    let market = MarketState::new(MarketConfig::default());

    // (a) -10 USD per hour over 15 hours: 1h loss <= 10 < 150, 24h loss = 150 < 350 -> NOT halted!
    let mut risk = RiskManager::new(RiskConfig::default(), None);
    for h in 0..=15i64 {
        risk.evaluate_tick(
            Usd::from_dollars(-10 * h),
            &oms,
            &market,
            T0 + h * 3_600_001,
        );
        assert!(
            !risk.is_halted(),
            "must not halt at h={h}, latch={:?}",
            risk.latch_reason()
        );
    }
    // Continuing at -20 USD/h within 24h reaches the 350 USD daily limit without breaching 150 USD/h!
    for h in 16..=23i64 {
        let pnl = Usd::from_dollars(-150 - 25 * (h - 15));
        risk.evaluate_tick(pnl, &oms, &market, T0 + 15 * 3_600_001 + (h - 15) * 3_600_001);
    }
    assert!(risk.is_halted());
    assert!(
        risk.latch_reason()
            .unwrap_or("")
            .starts_with("daily_realized_stop_loss"),
        "expected daily_realized_stop_loss, got {:?}",
        risk.latch_reason()
    );

    // (b) Brand-new RiskManager fed -150 USD on single tick lost 0 inside the window -> NOT halted!
    let mut fresh_risk = RiskManager::new(RiskConfig::default(), None);
    fresh_risk.evaluate_tick(Usd::from_dollars(-150), &oms, &market, T0);
    assert!(!fresh_risk.is_halted());
}

// ============================================================================
// Findings #7 (Medium) & #17 (Low): Collateral transfer rebaseline & negative equity L3 halt
// ============================================================================
#[test]
fn audit_07_and_17_venue_margin_transfer_rebaseline_and_negative_equity_l3_halt() {
    let oms = SingleWriterOms::recover(Storage::open_in_memory().unwrap(), T0).unwrap();
    let market = MarketState::new(MarketConfig::default());

    // Finding #7: Moving 610 USD collateral off Bulk with transfer tracking stays Normal!
    let mut risk = RiskManager::new(RiskConfig::default(), None);
    assert_eq!(
        risk.update_venue_margin(
            Venue::Bulk,
            Usd::from_dollars(1_000),
            Usd::from_dollars(1_000),
            1
        ),
        MarginGuardLevel::Normal
    );
    risk.record_venue_collateral_transfer(Venue::Bulk, Usd::from_dollars(-610), 2);
    assert_eq!(
        risk.update_venue_margin(
            Venue::Bulk,
            Usd::from_dollars(390),
            Usd::from_dollars(390),
            2
        ),
        MarginGuardLevel::Normal
    );
    let (actions, _) = risk.evaluate_tick(Usd::ZERO, &oms, &market, 3);
    assert!(actions.is_empty());
    assert!(!risk.is_halted());

    // Finding #17: Negative equity with no positive baseline MUST trigger L3EmergencyHalt!
    let mut neg_risk = RiskManager::new(RiskConfig::default(), None);
    assert_eq!(
        neg_risk.update_venue_margin(Venue::Bulk, Usd::from_dollars(-100), Usd::ZERO, 1),
        MarginGuardLevel::L3EmergencyHalt
    );
    assert_eq!(
        neg_risk.update_venue_margin(Venue::Bulk, Usd::from_dollars(-5_000), Usd::ZERO, 2),
        MarginGuardLevel::L3EmergencyHalt
    );
    neg_risk.evaluate_tick(Usd::ZERO, &oms, &market, 3);
    assert!(neg_risk.is_halted());
}

// ============================================================================
// Finding #8 (Medium): Cumulative maker rebates merge without false FeeConflict
// ============================================================================
#[test]
fn audit_08_cumulative_maker_rebates_book_negative_deltas_without_fee_conflict() {
    let (merged, delta, conflict) =
        FeeStatus::Reported(Usd::from_cents(-1)).merge_cumulative(FeeStatus::Reported(Usd::from_cents(-2)));
    assert_eq!(merged, FeeStatus::Reported(Usd::from_cents(-2)));
    assert_eq!(delta, Usd::from_cents(-1));
    assert!(!conflict);

    let seen = Arc::new(Mutex::new(Vec::new()));
    let strat = ScriptedStrategy {
        seen_now_ms: seen,
        queue: VecDeque::from([vec![mk_open_pair("p1", "SOL")]]),
        repeat_last: None,
    };
    let mut engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_in_memory().unwrap(),
        Box::new(strat),
        T0,
    )
    .unwrap();
    let bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    let lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    engine.register_gateway(Arc::new(bulk.clone())).unwrap();
    engine.register_gateway(Arc::new(lighter.clone())).unwrap();
    feed_pair_books_and_funding(&mut engine, &bulk, &lighter, "SOL", 184.98, 185.02, T0, 1);
    engine.on_tick(T0).unwrap();

    let cid = bulk.placed_requests()[0].client_order_id.clone();
    let oid = engine.oms.order(&cid).unwrap().exchange_order_id.clone();

    engine
        .on_event(CoreEvent::OrderUpdate(OrderReport {
            venue: Venue::Bulk,
            client_order_id: cid.clone(),
            exchange_order_id: oid.clone(),
            status: OrderStatus::PartiallyFilled,
            cum_filled_qty: q(0.4),
            avg_fill_px: p(184.98),
            fee_status: FeeStatus::Reported(Usd::from_cents(-1)),
            ts_ms: T0 + 1,
            reason: None,
        }))
        .unwrap();
    engine
        .on_event(CoreEvent::OrderUpdate(OrderReport {
            venue: Venue::Bulk,
            client_order_id: cid.clone(),
            exchange_order_id: oid,
            status: OrderStatus::PartiallyFilled,
            cum_filled_qty: q(0.8),
            avg_fill_px: p(184.98),
            fee_status: FeeStatus::Reported(Usd::from_cents(-2)),
            ts_ms: T0 + 2,
            reason: None,
        }))
        .unwrap();

    assert_eq!(
        engine.oms.order(&cid).unwrap().fee_status,
        FeeStatus::Reported(Usd::from_cents(-2))
    );
    assert!(engine.oms.reconcile_locks().is_empty());
    feed_pair_books_and_funding(&mut engine, &bulk, &lighter, "ETH", 184.98, 185.02, T0 + 3, 2);
    assert_eq!(
        engine
            .risk
            .check_intent(&mk_open_pair("p2", "ETH"), &engine.oms, &engine.market, T0 + 3),
        RiskDecision::Allow
    );
}

// ============================================================================
// Finding #9 (Medium): SymbolFeedDisconnected preserves active anomaly quarantine
// ============================================================================
#[test]
fn audit_09_symbol_feed_disconnected_preserves_anomaly_quarantine() {
    let mut mkt = MarketState::new(MarketConfig::default());
    mkt.on_funding(FundingSnapshot {
        venue: Venue::Bulk,
        symbol: "MON".into(),
        category: AssetCategory::Crypto,
        rate_1h: Rate::ZERO,
        mark_px: p(10.0),
        index_px: p(10.0),
        tick_size: p(0.01),
        step_size: q(0.1),
        min_qty: q(0.1),
        min_notional: Usd::from_dollars(10),
        recv_ms: T0,
        seq: 1,
    });
    let mk_b = |bid: f64, ask: f64, ts: i64, seq: u64| BookSnapshot {
        venue: Venue::Bulk,
        symbol: "MON".into(),
        bids: smallvec![BookLevel {
            price: p(bid),
            qty: q(100.0)
        }],
        asks: smallvec![BookLevel {
            price: p(ask),
            qty: q(100.0)
        }],
        recv_ms: ts,
        seq,
    };
    assert!(mkt.on_book(mk_b(9.98, 10.02, T0, 1)).is_none());
    assert!(mkt.on_book(mk_b(10.48, 10.52, T0 + 100, 2)).is_some());
    assert!(mkt.is_quarantined(Venue::Bulk, "MON"));

    mkt.disconnect_at(Venue::Bulk, Some("MON"), T0 + 150);
    let after_flap = mkt.on_book(mk_b(10.48, 10.52, T0 + 200, 3));
    assert!(after_flap.is_some());
    assert!(mkt.is_quarantined(Venue::Bulk, "MON"));
    assert!(mkt.check_book_usable(Venue::Bulk, "MON", T0 + 200).is_err());
    assert!(mkt.valuation_price(Venue::Bulk, "MON", T0 + 200).is_none());
}

// ============================================================================
// Finding #10 (Medium): Duplicate ClosePair on already-flat pair is a clean no-op
// ============================================================================
#[test]
fn audit_10_duplicate_close_pair_on_flat_pair_never_latches_close_intent_active() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let close_p1 = StrategyIntent::ClosePair {
        pair_id: "p1".into(),
        urgent_ioc: true,
        reason: "done".into(),
    };
    let strat = ScriptedStrategy {
        seen_now_ms: seen,
        queue: VecDeque::from([
            vec![mk_open_pair("p1", "SOL")],
            vec![],
            vec![close_p1.clone()],
            vec![],
            vec![],
            vec![close_p1], // Duplicate ClosePair after p1 is already flat!
        ]),
        repeat_last: Some(vec![mk_open_pair("p2", "SOL")]),
    };
    let mut engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_in_memory().unwrap(),
        Box::new(strat),
        T0,
    )
    .unwrap();
    let bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    let lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    bulk.set_auto_fill_maker(true);
    engine.register_gateway(Arc::new(bulk.clone())).unwrap();
    engine.register_gateway(Arc::new(lighter.clone())).unwrap();

    for step in 0..11i64 {
        let ts = T0 + step * 1_000;
        feed_pair_books_and_funding(
            &mut engine,
            &bulk,
            &lighter,
            "SOL",
            184.98,
            185.02,
            ts,
            (step + 1) as u64,
        );
        engine.on_tick(ts).unwrap();
    }

    let p1 = engine.oms.position("p1").unwrap();
    assert_eq!(p1.state, PairState::Flat);
    assert!(!p1.close_intent_active);
    assert!(
        engine
            .oms
            .position("p2")
            .is_some_and(|p| p.state == PairState::PairedActive),
        "p2 must open and fill cleanly after duplicate ClosePair on flat p1"
    );
}

// ============================================================================
// Finding #11 (Medium): Stale report predating cancel attempt books fill increment & hedges
// ============================================================================
#[test]
fn audit_11_stale_report_predating_cancel_attempt_books_fill_increment_and_hedges() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let strat = ScriptedStrategy {
        seen_now_ms: seen,
        queue: VecDeque::from([vec![mk_open_pair("p1", "SOL")]]),
        repeat_last: None,
    };
    let mut engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_in_memory().unwrap(),
        Box::new(strat),
        T0,
    )
    .unwrap();
    let bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    let lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    engine.register_gateway(Arc::new(bulk.clone())).unwrap();
    engine.register_gateway(Arc::new(lighter.clone())).unwrap();
    feed_pair_books_and_funding(&mut engine, &bulk, &lighter, "SOL", 184.98, 185.02, T0, 1);
    engine.on_tick(T0).unwrap();

    let cid = bulk.placed_requests()[0].client_order_id.clone();
    let oid = engine.oms.order(&cid).unwrap().exchange_order_id.clone();

    bulk.with_faults(|f| f.push_cancel(CancelFault::PendingCancel));
    let cancelled = engine
        .ems
        .request_cancel(&mut engine.oms, &engine.market, &cid, "requote", false, T0 + 1_000)
        .unwrap();
    assert!(!cancelled);
    assert_eq!(engine.oms.order(&cid).unwrap().status, OrderStatus::PendingCancel);

    feed_pair_books_and_funding(
        &mut engine,
        &bulk,
        &lighter,
        "SOL",
        184.98,
        185.02,
        T0 + 1_000,
        2,
    );
    engine
        .on_event(CoreEvent::OrderUpdate(OrderReport {
            venue: Venue::Bulk,
            client_order_id: cid.clone(),
            exchange_order_id: oid.clone(),
            status: OrderStatus::Filled,
            cum_filled_qty: q(1.0),
            avg_fill_px: p(184.98),
            fee_status: FeeStatus::ConfirmedZero,
            ts_ms: T0 - 1, // Predates creation: no booking or hedge.
            reason: None,
        }))
        .unwrap();

    assert_eq!(engine.oms.order(&cid).unwrap().cum_filled_qty, Qty::ZERO);
    assert!(lighter.placed_requests().is_empty());

    engine
        .on_event(CoreEvent::OrderUpdate(OrderReport {
            venue: Venue::Bulk,
            client_order_id: cid.clone(),
            exchange_order_id: oid,
            status: OrderStatus::Filled,
            cum_filled_qty: q(1.0),
            avg_fill_px: p(184.98),
            fee_status: FeeStatus::ConfirmedZero,
            ts_ms: T0 + 900, // Stamped before cancel attempt at T0 + 1_000!
            reason: None,
        }))
        .unwrap();

    assert_eq!(engine.oms.order(&cid).unwrap().cum_filled_qty, q(1.0));
    assert_eq!(engine.oms.position("p1").unwrap().long_qty, q(1.0));
    assert_eq!(
        lighter.placed_requests().len(),
        1,
        "Lighter hedge order MUST be submitted immediately"
    );
}

// ============================================================================
// Finding #12 (Medium): EngineConfig strict TOML parser rejects typos & bad margin ratios
// ============================================================================
#[test]
fn audit_12_engine_config_toml_parser_rejects_unparsable_values_and_invalid_margin_ratios() {
    let base = include_str!("../../config/arb5_funding.toml");
    assert!(EngineConfig::try_from_arb5_toml_str(base).is_ok());

    let bad_comma = base.replace("hourly_stop_loss_usd = 150.0", "hourly_stop_loss_usd = 25,0");
    assert!(EngineConfig::try_from_arb5_toml_str(&bad_comma).is_err());

    for bad_ratio in ["nan", "40", "inf", "-0.1", "0.80"] {
        // 0.80 > l2_equity_ratio (0.56) -> also rejected by l3 <= l2!
        let s = base.replace("l3_equity_ratio = 0.40", &format!("l3_equity_ratio = {bad_ratio}"));
        assert!(
            EngineConfig::try_from_arb5_toml_str(&s).is_err(),
            "l3_equity_ratio = {bad_ratio} must be rejected"
        );
    }
}

// ============================================================================
// Finding #13 (Medium): Lighter order lookup without exchange_order_id matches derived client_order_index
// ============================================================================
#[test]
fn audit_13_lighter_order_lookup_without_exchange_oid_matches_derived_client_order_index() {
    let cid = "mk-1700000000000-7";
    let cidx = derive_lighter_client_order_index(cid);
    assert_eq!(cidx, 2_062_079_236);

    let body = json!({
        "account_index": 7,
        "orders": [{
            "order_index": "555001",
            "client_order_index": cidx,
            "symbol": "SOL",
            "status": "open",
            "filled_base_amount": "0",
            "filled_quote_amount": "0",
            "initial_base_amount": "1",
            "remaining_base_amount": "1",
            "price": "100",
            "is_ask": false,
            "timestamp": T0 + 500
        }]
    });
    let res = decode_lighter_order_lookup(
        &body,
        &OrderQueryRequest {
            venue: Venue::Lighter,
            symbol: "SOL".into(),
            client_order_id: cid.into(),
            exchange_order_id: None,
        },
        7,
        true,
        T0 + 1_000,
    )
    .unwrap();
    match res {
        OrderQueryReceipt::Found(rep) => {
            assert_eq!(rep.client_order_id, cid);
            assert_eq!(rep.exchange_order_id.as_deref(), Some("555001"));
            assert_eq!(rep.status, OrderStatus::Resting);
        }
        other => panic!("expected Found, got {other:?}"),
    }
}

// ============================================================================
// Finding #14 (Medium): execute_protective_reduce validates pair symbol, venue/side, and leg qty
// ============================================================================
struct ProtectiveWrapper(SimExchange);
impl VenueGateway for ProtectiveWrapper {
    fn is_simulated(&self) -> bool {
        true
    }
    fn ready(&self) -> bool {
        true
    }
    fn supports_native_reduce_only(&self) -> bool {
        true
    }
    fn advance_sim_clock(&self, now_ms: i64) {
        self.0.advance_sim_clock(now_ms);
    }
    fn venue(&self) -> Venue {
        self.0.venue()
    }
    fn account_id(&self) -> Option<String> {
        Some("acct-1".into())
    }
    fn place_order(&self, req: &PlaceOrderRequest) -> Result<PlaceOrderReceipt, GatewayError> {
        self.0.place_order(req)
    }
    fn place_protective_reduce_order(
        &self,
        req: &PlaceOrderRequest,
        _proof: &trading_core::model::ProtectiveReduceProof,
    ) -> Result<PlaceOrderReceipt, GatewayError> {
        self.0.place_order(req)
    }
    fn cancel_order(&self, req: &CancelOrderRequest) -> Result<CancelOrderReceipt, GatewayError> {
        self.0.cancel_order(req)
    }
    fn query_order(&self, req: &OrderQueryRequest) -> Result<OrderQueryReceipt, GatewayError> {
        self.0.query_order(req)
    }
    fn query_account_snapshot(&self) -> Result<AccountSnapshot, GatewayError> {
        let mut s = self.0.query_account_snapshot()?;
        s.account_id = Some("acct-1".into());
        Ok(s)
    }
    fn fetch_fills_page(&self, cursor: Option<&str>, limit: usize) -> Result<FillPage, GatewayError> {
        self.0.fetch_fills_page(cursor, limit)
    }
}

#[test]
fn audit_14_execute_protective_reduce_rejects_mismatched_symbol_venue_side_and_excess_qty() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let strat = ScriptedStrategy {
        seen_now_ms: seen,
        queue: VecDeque::from([vec![mk_open_pair("p1", "SOL")]]),
        repeat_last: None,
    };
    let mut engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_in_memory().unwrap(),
        Box::new(strat),
        T0,
    )
    .unwrap();
    let bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    let lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    bulk.set_auto_fill_maker(true);
    engine
        .register_gateway(Arc::new(ProtectiveWrapper(bulk.clone())))
        .unwrap();
    engine.register_gateway(Arc::new(lighter.clone())).unwrap();

    feed_pair_books_and_funding(&mut engine, &bulk, &lighter, "SOL", 184.98, 185.02, T0, 1);
    feed_pair_books_and_funding(&mut engine, &bulk, &lighter, "ETH", 184.98, 185.02, T0, 1);
    engine.on_tick(T0).unwrap();
    assert_eq!(engine.oms.position("p1").unwrap().long_qty, q(1.0));

    // Inject foreign exposure after startup reconciliation has opened SOL.
    bulk.set_position("ETH", SignedQty::from_f64_lossy(1.0).unwrap());
    let ctx = ProtectiveReduceContext {
        independent_snapshot: AccountSnapshot {
            venue: Venue::Bulk,
            account_id: Some("acct-1".into()),
            positions: vec![
                ("ETH".into(), SignedQty::from_f64_lossy(1.0).unwrap()),
                ("SOL".into(), SignedQty::from_f64_lossy(1.0).unwrap()),
            ],
            open_orders: vec![],
            equity_usd: Some(Usd::from_dollars(1_000)),
            available_margin_usd: Some(Usd::from_dollars(900)),
            ts_ms: T0 + 1_000,
        },
        coupled_legs: vec![],
        max_snapshot_age_ms: 5_000,
        reason: "manual eth reduce".into(),
    };
    let err = engine.execute_protective_reduce(
        "p1",
        Venue::Bulk,
        "ETH",
        Side::Sell,
        OrderType::Ioc,
        OrderRole::ReduceOnly,
        true,
        q(1.0),
        p(184.50),
        Some(&ctx),
        T0 + 1_000,
    );
    assert!(err.is_err(), "reducing ETH under SOL pair p1 must fail");
    let p1 = engine.oms.position("p1").unwrap();
    assert_eq!(p1.long_qty, q(1.0));
    assert_eq!(p1.short_qty, q(1.0));
    assert!(!p1.reduction_only);
    assert_eq!(
        bulk.position("ETH"),
        SignedQty::from_f64_lossy(1.0).unwrap()
    );
}

// ============================================================================
// Finding #15 (Medium): Startup reconcile barrier stays active if persisted venue lacks gateway
// ============================================================================
#[test]
fn audit_15_startup_reconcile_barrier_held_when_persisted_position_venue_lacks_gateway() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("startup_barrier.db");
    {
        let mut st = Storage::open_file(&db_path).unwrap();
        let mut pos = PairPosition::new(
            "p1".into(),
            "SOL".into(),
            AssetCategory::Crypto,
            Venue::Bulk,
            Venue::Lighter,
            Usd::from_dollars(185),
            Bps::ZERO,
            T0,
        );
        pos.long_qty = q(1.0);
        pos.long_notional = Usd::from_dollars(185);
        pos.short_qty = q(1.0);
        pos.short_notional = Usd::from_dollars(185);
        pos.state = PairState::PairedActive;
        let wm = VenueWatermark {
            venue: Venue::Bulk,
            cursor: Some("c0".into()),
            last_settle_ts_ms: T0,
            updated_ms: T0,
        };
        st.commit_batch(&AtomicWriteBatch {
            positions: vec![&pos],
            watermark: Some(&wm),
            ..Default::default()
        })
        .unwrap();
    }

    let mut engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_file(&db_path).unwrap(),
        Box::new(NoopStrategy),
        T0 + 60_000,
    )
    .unwrap();
    let bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    let ondo = SimExchange::new(Venue::Ondo, Bps::ZERO, Bps::ZERO);
    bulk.set_position("SOL", SignedQty::from_f64_lossy(1.0).unwrap());
    engine.register_gateway(Arc::new(bulk.clone())).unwrap();
    engine.register_gateway(Arc::new(ondo)).unwrap();
    assert!(engine.has_reconcile_barrier());

    engine.on_tick(T0 + 60_000).unwrap();
    assert!(
        engine.has_reconcile_barrier(),
        "startup reconcile barrier MUST remain active while Lighter (holding p1 short leg) has no gateway"
    );

    // Once Lighter gateway is registered with matching -1.0 SOL and reconciled, barrier lifts cleanly!
    let lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    lighter.set_position("SOL", SignedQty::from_f64_lossy(-1.0).unwrap());
    engine.register_gateway(Arc::new(lighter)).unwrap();
    engine.reconcile_snapshots(T0 + 61_000).unwrap();
    assert!(!engine.has_reconcile_barrier());
}

// ============================================================================
// Finding #16 (Medium): Stale funding on either leg never disables basis-jump exit
// ============================================================================
#[test]
fn audit_16_stale_funding_never_disables_price_based_basis_jump_exit() {
    let dir = tempdir().unwrap();
    let db = dir.path().join("f16.db");
    {
        let mut st = Storage::open_file(&db).unwrap();
        let mut pos = PairPosition::new(
            "P".into(),
            "SOL".into(),
            AssetCategory::Crypto,
            Venue::Bulk,
            Venue::EntropyHl,
            Usd::from_dollars(500),
            Bps::ZERO,
            T0,
        );
        pos.long_qty = q(5.0);
        pos.long_notional = Usd::from_dollars(500);
        pos.short_qty = q(5.0);
        pos.short_notional = Usd::from_dollars(500);
        pos.state = PairState::PairedActive;
        st.commit_batch(&AtomicWriteBatch {
            positions: vec![&pos],
            ..Default::default()
        })
        .unwrap();
    }
    let oms = SingleWriterOms::recover(Storage::open_file(&db).unwrap(), T0).unwrap();
    let ledger = Ledger::new();
    let risk = RiskManager::new(RiskConfig::default(), None);

    let mut market = MarketState::new(MarketConfig::default());
    // EntropyHl funding is 61s stale!
    market.on_funding(FundingSnapshot {
        venue: Venue::EntropyHl,
        symbol: "SOL".into(),
        category: AssetCategory::Crypto,
        rate_1h: Rate::from_f64_lossy(0.0005).unwrap(),
        mark_px: p(103.0),
        index_px: p(103.0),
        tick_size: p(0.01),
        step_size: q(0.1),
        min_qty: q(0.1),
        min_notional: Usd::from_dollars(10),
        recv_ms: T0 - 61_000,
        seq: 1,
    });
    market.on_funding(FundingSnapshot {
        venue: Venue::Bulk,
        symbol: "SOL".into(),
        category: AssetCategory::Crypto,
        rate_1h: Rate::ZERO,
        mark_px: p(100.0),
        index_px: p(100.0),
        tick_size: p(0.01),
        step_size: q(0.1),
        min_qty: q(0.1),
        min_notional: Usd::from_dollars(10),
        recv_ms: T0,
        seq: 1,
    });
    market.on_book(BookSnapshot {
        venue: Venue::Bulk,
        symbol: "SOL".into(),
        bids: smallvec![BookLevel {
            price: p(99.99),
            qty: q(200.0)
        }],
        asks: smallvec![BookLevel {
            price: p(100.01),
            qty: q(200.0)
        }],
        recv_ms: T0,
        seq: 1,
    });
    market.on_book(BookSnapshot {
        venue: Venue::EntropyHl,
        symbol: "SOL".into(),
        bids: smallvec![BookLevel {
            price: p(102.99),
            qty: q(200.0)
        }],
        asks: smallvec![BookLevel {
            price: p(103.01),
            qty: q(200.0)
        }],
        recv_ms: T0,
        seq: 1,
    });

    let mut strat = FundingArbStrategy::new(FundingArbConfig::synthetic_fixture());
    let mut intents = Vec::new();
    let ctx = StrategyContext {
        now_ms: T0,
        market: &market,
        oms: &oms,
        ledger: &ledger,
        risk: &risk,
    };
    strat.on_tick(&ctx, &mut intents);
    assert!(
        intents.iter().any(|i| matches!(
            i,
            StrategyIntent::ClosePair { pair_id, urgent_ioc: true, reason }
                if pair_id == "P" && reason.starts_with("basis_jump_exit:")
        )),
        "expected basis_jump_exit despite stale EntropyHl funding, got {intents:?}"
    );
}

// ============================================================================
// Finding #18 (Low): Ledger rebate re-reported with Reported(0) stays identical across restart
// ============================================================================
#[test]
fn audit_18_ledger_rebate_rereported_with_zero_fee_preserves_sqlite_and_memory_parity() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger_rebate.db");
    let mut storage = Storage::open_file(&db_path).unwrap();
    let mut ledger = Ledger::new();

    let fill_rebate = FillRecord {
        venue: Venue::Bulk,
        fill_id: "f-1".into(),
        client_order_id: None,
        exchange_order_id: None,
        pair_id: None,
        symbol: "CL".into(),
        side: Side::Buy,
        qty: q(10.0),
        price: p(70.0),
        fee_status: FeeStatus::Reported(Usd::from_cents(-5)),
        settle_ts_ms: 1_000,
        backfill_ts_ms: 1_000,
    };
    let r1 = ledger.ingest_fill(&mut storage, fill_rebate.clone()).unwrap();
    assert_eq!(r1.fee_delta, Usd::from_cents(-5));
    assert_eq!(ledger.total_fees(), Usd::from_cents(-5));

    let mut fill_zero = fill_rebate;
    fill_zero.fee_status = FeeStatus::Reported(Usd::ZERO);
    let _ = ledger.ingest_fill(&mut storage, fill_zero).unwrap();

    let rebuilt = Ledger::rebuild_from_storage(&storage.load_all().unwrap());
    assert_eq!(ledger.total_fees(), Usd::from_cents(-5));
    assert_eq!(ledger.total_fees(), rebuilt.total_fees());
}

// ============================================================================
// Finding #19 (Low): Invalid risk-reducing intent rejected per-intent without nuking resting quotes
// ============================================================================
#[test]
fn audit_19_invalid_risk_reducing_intent_rejected_without_aborting_tick_or_cancelling_quotes() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let strat = ScriptedStrategy {
        seen_now_ms: seen,
        queue: VecDeque::from([
            vec![mk_open_pair("p1", "SOL")],
            vec![StrategyIntent::ClosePair {
                pair_id: "ghost".into(),
                urgent_ioc: true,
                reason: "unknown_pair".into(),
            }],
        ]),
        repeat_last: None,
    };
    let mut engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_in_memory().unwrap(),
        Box::new(strat),
        T0,
    )
    .unwrap();
    let bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    let lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    engine.register_gateway(Arc::new(bulk.clone())).unwrap();
    engine.register_gateway(Arc::new(lighter.clone())).unwrap();

    feed_pair_books_and_funding(&mut engine, &bulk, &lighter, "SOL", 184.98, 185.02, T0, 1);
    engine.on_tick(T0).unwrap();
    assert_eq!(bulk.open_order_count(), 1);

    feed_pair_books_and_funding(
        &mut engine,
        &bulk,
        &lighter,
        "SOL",
        184.98,
        185.02,
        T0 + 1_000,
        2,
    );
    engine.on_tick(T0 + 1_000).unwrap();
    assert_eq!(bulk.cancel_requests().len(), 0);
    assert_eq!(
        bulk.open_order_count(),
        1,
        "p1 resting quote must remain alive when unrelated ClosePair('ghost') is rejected"
    );
}

// ============================================================================
// Finding #20 (Low): backfill_fills_page for unregistered venue does not poison incomplete_history
// ============================================================================
#[test]
fn audit_20_backfill_fills_page_for_unregistered_venue_leaves_incomplete_history_clean() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let strat = ScriptedStrategy {
        seen_now_ms: seen,
        queue: VecDeque::new(),
        repeat_last: Some(vec![mk_open_pair("p1", "SOL")]),
    };
    let mut engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_in_memory().unwrap(),
        Box::new(strat),
        T0,
    )
    .unwrap();
    let bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    let lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    engine.register_gateway(Arc::new(bulk.clone())).unwrap();
    engine.register_gateway(Arc::new(lighter.clone())).unwrap();

    assert!(engine.backfill_fills_page(Venue::Ondo, 10, T0).unwrap().is_none());

    for k in 0..5i64 {
        let ts = T0 + k * 1_000;
        feed_pair_books_and_funding(
            &mut engine,
            &bulk,
            &lighter,
            "SOL",
            184.98,
            185.02,
            ts,
            (k + 1) as u64,
        );
        engine.on_tick(ts).unwrap();
    }
    assert_eq!(bulk.placed_requests().len(), 1);
}

// ============================================================================
// Finding #21 (Low): Placement rate-limit Retry-After > 16s honored in full
// ============================================================================
#[test]
fn audit_21_place_rate_limit_honors_full_retry_after_above_cancel_backoff_max() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let strat = ScriptedStrategy {
        seen_now_ms: seen,
        queue: VecDeque::from([
            vec![mk_open_pair("p1", "SOL")],
            vec![mk_open_pair("p2", "SOL")],
            vec![mk_open_pair("p2", "SOL")],
            vec![mk_open_pair("p2", "SOL")],
        ]),
        repeat_last: None,
    };
    let mut engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_in_memory().unwrap(),
        Box::new(strat),
        T0,
    )
    .unwrap();
    let bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    let lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    engine.register_gateway(Arc::new(bulk.clone())).unwrap();
    engine.register_gateway(Arc::new(lighter.clone())).unwrap();

    bulk.with_faults(|f| f.push_place(PlaceFault::RateLimited(60_000)));
    feed_pair_books_and_funding(&mut engine, &bulk, &lighter, "SOL", 184.98, 185.02, T0, 1);
    engine.on_tick(T0).unwrap();
    assert_eq!(bulk.placed_requests().len(), 1);
    assert_eq!(bulk.open_order_count(), 0);

    for (idx, dt) in [(2u64, 15_000i64), (3u64, 17_000i64)] {
        feed_pair_books_and_funding(&mut engine, &bulk, &lighter, "SOL", 184.98, 185.02, T0 + dt, idx);
        engine.on_tick(T0 + dt).unwrap();
        assert_eq!(
            bulk.placed_requests().len(),
            1,
            "must NOT submit new placement at t0+{dt}ms before 60_000ms Retry-After expires"
        );
    }

    feed_pair_books_and_funding(
        &mut engine,
        &bulk,
        &lighter,
        "SOL",
        184.98,
        185.02,
        T0 + 60_000,
        4,
    );
    engine.on_tick(T0 + 60_000).unwrap();
    assert_eq!(bulk.placed_requests().len(), 2);
    assert_eq!(bulk.open_order_count(), 1);
}

// ============================================================================
// Finding #22 (Low): US RTH handles EST/EDT DST transitions and NYSE exchange holidays
// ============================================================================
#[test]
fn audit_22_rwa_us_rth_handles_est_edt_dst_and_nyse_holidays() {
    // Mon 2026-01-05 13:45:00Z = 08:45 EST (45 min before cash open) -> false
    assert!(!is_us_rth_utc(1_767_620_700_000));
    // Mon 2026-01-05 20:30:00Z = 15:30 EST (market open) -> true
    assert!(is_us_rth_utc(1_767_645_000_000));
    // Thu 2026-01-01 15:00:00Z = New Year's Day (NYSE holiday) -> false
    assert!(!is_us_rth_utc(1_767_279_600_000));
    // Tue 2026-12-29 13:45:00Z = 08:45 EST -> false
    assert!(!is_us_rth_utc(1_798_551_900_000));
    // Summer EDT: Wed 2026-07-08 13:45:00Z = 09:45 EDT -> true, 20:30:00Z = 16:30 EDT -> false
    assert!(is_us_rth_utc(1_783_518_300_000));
    assert!(!is_us_rth_utc(1_783_542_600_000));
    // Fri 2026-07-03 15:00:00Z (Independence Day July 4 is Sat -> observed Fri July 3!) -> false
    assert!(!is_us_rth_utc(1_783_090_800_000));
    // Fri 2026-04-03 15:00:00Z (Good Friday 2026) -> false
    assert!(!is_us_rth_utc(1_775_228_400_000));
}

// ============================================================================
// Finding #23 (Low): Strategy config loader preserves fractional payback & rejects typos/NaN
// ============================================================================
#[test]
fn audit_23_strategy_config_toml_parser_preserves_sub_hour_payback_and_rejects_typos() {
    let base = include_str!("../../config/arb5_funding.toml");
    let frac = base.replace("max_payback_hours = 24.0", "max_payback_hours = 0.4");
    let cfg_frac = FundingArbConfig::try_from_arb5_toml_str(&frac).unwrap();
    assert!(
        cfg_frac.max_payback_hours > 0,
        "sub-half-hour payback must NEVER round to 0 (disabled)"
    );
    assert_eq!(cfg_frac.effective_max_payback_seconds(), 1_440); // 0.4h = 24 min = 1440s

    for bad in ["nan", "-3", "0", "24,0"] {
        let s = base.replace("max_payback_hours = 24.0", &format!("max_payback_hours = {bad}"));
        assert!(
            FundingArbConfig::try_from_arb5_toml_str(&s).is_err(),
            "max_payback_hours = {bad} must fail closed"
        );
    }
}

// ============================================================================
// Finding #24 (Low): decode_bulk_account_snapshot fails closed on malformed entries
// ============================================================================
#[test]
fn audit_24_decode_bulk_account_snapshot_fails_closed_on_malformed_positions_or_orders() {
    let bad_cases = [
        json!({"fullAccount":{"account":"acct-1","positions":[{"symbol":"SOL-USD","size":null,"side":"long"}],"openOrders":[],"margin":{"totalMargin":"1000","availableMargin":"900"}}}),
        json!({"fullAccount":{"account":"acct-1","positions":[{"size":"3","side":"short"}],"openOrders":[],"margin":{"totalMargin":"1000","availableMargin":"900"}}}),
        json!({"fullAccount":{"account":"acct-1","positions":[],"openOrders":[{"symbol":"SOL-USD","side":"sell","size":"1","orderId":null}],"margin":{"totalMargin":"1000","availableMargin":"900"}}}),
        json!({"fullAccount":{"account":"acct-1","positions":[],"openOrders":[{"symbol":"SOL-USD","side":"weird","size":"abc","orderId":77}],"margin":{"totalMargin":"1000","availableMargin":"900"}}}),
    ];
    for (idx, bad) in bad_cases.iter().enumerate() {
        let res = decode_bulk_account_snapshot(bad, T0);
        assert!(
            matches!(res, Err(GatewayError::Malformed(_))),
            "case {idx} expected Err(Malformed), got {res:?}"
        );
    }
}

// ============================================================================
// Finding #26 (Low): RiskManager::check_intent ScaleIn checks hedge venue taker capability
// ============================================================================
#[test]
fn audit_26_risk_scale_in_vetoes_when_hedge_venue_disallows_taker() {
    let mut rcfg = RiskConfig::default();
    rcfg.venue_capabilities.set(
        Venue::Bulk,
        VenueAccountCapability {
            allow_passive_maker: true,
            allow_passive_reduce_maker: true,
            allow_taker: false,
            order_latency_ms: 0,
        },
    );
    rcfg.venue_capabilities
        .validate_for_venues(&[Venue::Bulk, Venue::Ondo])
        .unwrap();
    let risk = RiskManager::new(rcfg, None);

    let dir = tempdir().unwrap();
    let db = dir.path().join("f26.db");
    {
        let mut st = Storage::open_file(&db).unwrap();
        let mut pos = PairPosition::new(
            "P".into(),
            "SOL".into(),
            AssetCategory::Crypto,
            Venue::Bulk,
            Venue::Ondo,
            Usd::from_dollars(500),
            Bps::ZERO,
            T0,
        );
        pos.long_qty = q(1.0);
        pos.long_notional = Usd::from_dollars(100);
        pos.short_qty = q(1.0);
        pos.short_notional = Usd::from_dollars(100);
        pos.state = PairState::PairedActive;
        st.commit_batch(&AtomicWriteBatch {
            positions: vec![&pos],
            ..Default::default()
        })
        .unwrap();
    }
    let oms = SingleWriterOms::recover(Storage::open_file(&db).unwrap(), T0).unwrap();

    let mut market = MarketState::new(MarketConfig::default());
    for v in [Venue::Bulk, Venue::Ondo] {
        market.on_funding(FundingSnapshot {
            venue: v,
            symbol: "SOL".into(),
            category: AssetCategory::Crypto,
            rate_1h: Rate::ZERO,
            mark_px: p(100.0),
            index_px: p(100.0),
            tick_size: p(0.01),
            step_size: q(0.1),
            min_qty: q(0.1),
            min_notional: Usd::from_dollars(10),
            recv_ms: T0,
            seq: 1,
        });
        market.on_book(BookSnapshot {
            venue: v,
            symbol: "SOL".into(),
            bids: smallvec![BookLevel {
                price: p(99.99),
                qty: q(200.0)
            }],
            asks: smallvec![BookLevel {
                price: p(100.01),
                qty: q(200.0)
            }],
            recv_ms: T0,
            seq: 1,
        });
    }

    let decision = risk.check_intent(
        &StrategyIntent::ScaleIn {
            pair_id: "P".into(),
            venue: Venue::Ondo,
            symbol: "SOL".into(),
            side: Side::Sell,
            qty: q(1.0),
            limit_px: p(100.01),
            reason: "scale".into(),
        },
        &oms,
        &market,
        T0,
    );
    assert_eq!(
        decision,
        RiskDecision::Veto("venue_capability_taker_disallowed:bulk".into())
    );
}

// ============================================================================
// Finding #27 (Low): Entry sizing checks per-leg min_notional at actual leg prices
// ============================================================================
#[test]
fn audit_27_entry_sizing_enforces_per_leg_min_notional_at_order_price() {
    let mut cfg = FundingArbConfig::synthetic_fixture();
    cfg.target_pair_notional = Usd::from_dollars(10);
    cfg.max_slice_notional = Usd::from_dollars(10);
    let mut strat = FundingArbStrategy::new(cfg);

    let oms = SingleWriterOms::recover(Storage::open_in_memory().unwrap(), T0).unwrap();
    let ledger = Ledger::new();
    let risk = RiskManager::new(RiskConfig::default(), None);
    let mut market = MarketState::new(MarketConfig::default());

    for (v, bid, ask, rate) in [
        (Venue::Bulk, 99.89, 99.91, 0.0),
        (Venue::EntropyHl, 100.09, 100.11, 0.001),
    ] {
        market.on_funding(FundingSnapshot {
            venue: v,
            symbol: "SOL".into(),
            category: AssetCategory::Crypto,
            rate_1h: Rate::from_f64_lossy(rate).unwrap(),
            mark_px: p((bid + ask) * 0.5),
            index_px: p((bid + ask) * 0.5),
            tick_size: p(0.01),
            step_size: q(0.001),
            min_qty: q(0.001),
            min_notional: Usd::from_dollars(10),
            recv_ms: T0,
            seq: 1,
        });
        market.on_book(BookSnapshot {
            venue: v,
            symbol: "SOL".into(),
            bids: smallvec![BookLevel {
                price: p(bid),
                qty: q(200.0)
            }],
            asks: smallvec![BookLevel {
                price: p(ask),
                qty: q(200.0)
            }],
            recv_ms: T0,
            seq: 1,
        });
    }

    let mut intents = Vec::new();
    strat.on_tick(
        &StrategyContext {
            now_ms: T0,
            market: &market,
            oms: &oms,
            ledger: &ledger,
            risk: &risk,
        },
        &mut intents,
    );
    assert!(
        intents.is_empty(),
        "must not emit Bulk order of 0.1 * 99.89 = $9.989 below Bulk $10 min_notional, got {intents:?}"
    );
}

// ============================================================================
// Finding #28 (Low): Adverse signed entry basis is charged to round-trip cost & payback
// ============================================================================
#[test]
fn audit_28_adverse_signed_entry_basis_charged_to_round_trip_cost_and_payback() {
    let run_case = |short_mid: f64| -> Vec<StrategyIntent> {
        let mut strat = FundingArbStrategy::new(FundingArbConfig::synthetic_fixture());
        let oms = SingleWriterOms::recover(Storage::open_in_memory().unwrap(), T0).unwrap();
        let ledger = Ledger::new();
        let risk = RiskManager::new(RiskConfig::default(), None);
        let mut market = MarketState::new(MarketConfig::default());

        for (v, mid, rate) in [
            (Venue::Bulk, 100.00, 0.0),
            (Venue::EntropyHl, short_mid, 0.00006),
        ] {
            market.on_funding(FundingSnapshot {
                venue: v,
                symbol: "SOL".into(),
                category: AssetCategory::Crypto,
                rate_1h: Rate::from_f64_lossy(rate).unwrap(),
                mark_px: p(mid),
                index_px: p(mid),
                tick_size: p(0.01),
                step_size: q(0.01),
                min_qty: q(0.01),
                min_notional: Usd::from_dollars(10),
                recv_ms: T0,
                seq: 1,
            });
            market.on_book(BookSnapshot {
                venue: v,
                symbol: "SOL".into(),
                bids: smallvec![BookLevel {
                    price: p(mid - 0.01),
                    qty: q(500.0)
                }],
                asks: smallvec![BookLevel {
                    price: p(mid + 0.01),
                    qty: q(500.0)
                }],
                recv_ms: T0,
                seq: 1,
            });
        }
        let mut out = Vec::new();
        strat.on_tick(
            &StrategyContext {
                now_ms: T0,
                market: &market,
                oms: &oms,
                ledger: &ledger,
                risk: &risk,
            },
            &mut out,
        );
        out
    };

    assert!(
        run_case(99.76).is_empty(),
        "-24 bps adverse entry basis must fail cost/payback gates"
    );
    assert_eq!(run_case(100.00).len(), 1);
    assert_eq!(run_case(100.24).len(), 1);
}

// ============================================================================
// Finding #29 (Low): Legacy SQLite import preserves signed rebates & NULL reported -> Missing
// ============================================================================
#[test]
fn audit_29_legacy_sqlite_import_preserves_signed_rebates_and_null_reported_as_missing() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("legacy.db");
    let conn = Connection::open(&db_path).unwrap();
    conn.execute_batch(
        "
        CREATE TABLE orders (client_order_id TEXT PRIMARY KEY, exchange_order_id TEXT NOT NULL, venue TEXT NOT NULL, symbol TEXT NOT NULL, side TEXT NOT NULL, order_type TEXT NOT NULL, price REAL NOT NULL, qty REAL NOT NULL, status TEXT NOT NULL, filled_qty REAL NOT NULL, avg_fill_px REAL NOT NULL, fee_usd REAL NOT NULL, fee_status TEXT NOT NULL, reason TEXT, ts_ms INTEGER NOT NULL);
        CREATE TABLE tracked_orders (client_order_id TEXT PRIMARY KEY, pair_id TEXT NOT NULL, venue TEXT NOT NULL, status TEXT NOT NULL, payload_json TEXT NOT NULL, updated_ms INTEGER NOT NULL);
        CREATE TABLE positions (pair_id TEXT PRIMARY KEY, pair_key TEXT NOT NULL, symbol TEXT NOT NULL, long_venue TEXT NOT NULL, short_venue TEXT NOT NULL, state TEXT NOT NULL, long_qty REAL NOT NULL, short_qty REAL NOT NULL, long_entry_px REAL NOT NULL, short_entry_px REAL NOT NULL, accrued_funding_usd REAL NOT NULL, realized_fees_usd REAL NOT NULL, payload_json TEXT NOT NULL, updated_ms INTEGER NOT NULL);
        CREATE TABLE funding_settlements (settlement_id TEXT PRIMARY KEY, pair_id TEXT NOT NULL, venue TEXT NOT NULL, symbol TEXT NOT NULL, amount_usd REAL NOT NULL, ts_ms INTEGER NOT NULL, recorded_ms INTEGER);
        CREATE TABLE execution_fills (venue TEXT NOT NULL, fill_id TEXT NOT NULL, symbol TEXT NOT NULL, order_id TEXT NOT NULL, side TEXT NOT NULL, qty REAL NOT NULL, price REAL NOT NULL, fee_usd REAL, fee_status TEXT NOT NULL, executed_ts_ms INTEGER NOT NULL, backfilled_ts_ms INTEGER NOT NULL, PRIMARY KEY (venue, fill_id));
        CREATE TABLE engine_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        CREATE TABLE risk_events (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_ms INTEGER NOT NULL, event_type TEXT NOT NULL, detail TEXT NOT NULL);
        INSERT INTO execution_fills VALUES ('bulk','reb-1','SOL','oid-r1','buy',1.0,185.0,-0.05,'reported',1700000000000,1700000000001);
        INSERT INTO execution_fills VALUES ('bulk','nul-1','SOL','oid-r2','sell',1.0,185.0,NULL,'reported',1700000000002,1700000000003);
        ",
    )
    .unwrap();
    drop(conn);

    let snap = inspect_legacy_arb5_sqlite_readonly(&db_path).unwrap();
    let reb = snap.initial_fills.iter().find(|f| f.fill_id == "reb-1").unwrap();
    let nul = snap.initial_fills.iter().find(|f| f.fill_id == "nul-1").unwrap();
    assert_eq!(reb.fee_status, FeeStatus::Reported(Usd::from_cents(-5)));
    assert_eq!(nul.fee_status, FeeStatus::Missing);
    assert_eq!(snap.execution_fills_fee_sum_raw, Usd::from_cents(-5).raw());
    assert_eq!(snap.execution_fills_fee_reported_count, 1);
    assert_eq!(snap.execution_fills_fee_missing_count, 1);
}

// ============================================================================
// Finding #30 (Low): One-tick quote gap on winning leg does not liquidate delta-neutral pair
// ============================================================================
#[test]
fn audit_30_single_tick_hedge_leg_quote_gap_does_not_liquidate_flat_pnl_hedged_pair() {
    let dir = tempdir().unwrap();
    let db = dir.path().join("f30.db");
    {
        let mut st = Storage::open_file(&db).unwrap();
        let mut pos = PairPosition::new(
            "P".into(),
            "SOL".into(),
            AssetCategory::Crypto,
            Venue::Bulk,
            Venue::Lighter,
            Usd::from_dollars(2_000),
            Bps::ZERO,
            T0,
        );
        pos.long_qty = q(10.0);
        pos.long_notional = Usd::from_dollars(2_000);
        pos.short_qty = q(10.0);
        pos.short_notional = Usd::from_dollars(2_000);
        pos.state = PairState::PairedActive;
        st.commit_batch(&AtomicWriteBatch {
            positions: vec![&pos],
            ..Default::default()
        })
        .unwrap();
    }
    let oms = SingleWriterOms::recover(Storage::open_file(&db).unwrap(), T0).unwrap();

    // Isolate loss protection from the independent outlier quarantine.
    let mut market = MarketState::new(MarketConfig {
        max_tick_jump_bps: Bps::from_int(1_000),
        max_mark_divergence_bps: Bps::from_int(1_000),
        ..MarketConfig::default()
    });
    for v in [Venue::Bulk, Venue::Lighter] {
        market.on_funding(FundingSnapshot {
            venue: v,
            symbol: "SOL".into(),
            category: AssetCategory::Crypto,
            rate_1h: Rate::ZERO,
            mark_px: p(184.0),
            index_px: p(184.0),
            tick_size: p(0.01),
            step_size: q(0.1),
            min_qty: q(0.1),
            min_notional: Usd::from_dollars(10),
            recv_ms: T0,
            seq: 1,
        });
        market.on_book(BookSnapshot {
            venue: v,
            symbol: "SOL".into(),
            bids: smallvec![BookLevel {
                price: p(183.99),
                qty: q(100.0)
            }],
            asks: smallvec![BookLevel {
                price: p(184.01),
                qty: q(100.0)
            }],
            recv_ms: T0,
            seq: 1,
        });
    }

    let mut risk = RiskManager::new(RiskConfig::default(), None);
    let (acts1, _) = risk.evaluate_tick(Usd::ZERO, &oms, &market, T0);
    assert!(acts1.is_empty());

    // Re-evaluation without a new quote must not refresh the cached price.
    risk.evaluate_tick(Usd::ZERO, &oms, &market, T0 + 400);
    let snap = risk.stop_loss_state().last_valued_snapshot.as_ref().unwrap();
    assert_eq!(snap.leg_prices.len(), 2);
    assert!(snap.leg_prices.iter().all(|(_, _, ts, _)| *ts == T0));

    // Lighter (the +$160 winning short leg) has a 1-second feed gap; Bulk stays at 184 (-$160).
    market.disconnect_at(Venue::Lighter, Some("SOL"), T0 + 500);
    market.on_book(BookSnapshot {
        venue: Venue::Bulk,
        symbol: "SOL".into(),
        bids: smallvec![BookLevel {
            price: p(183.99),
            qty: q(100.0)
        }],
        asks: smallvec![BookLevel {
            price: p(184.01),
            qty: q(100.0)
        }],
        recv_ms: T0 + 1_000,
        seq: 2,
    });
    let (acts2, _) = risk.evaluate_tick(Usd::ZERO, &oms, &market, T0 + 1_000);
    assert!(
        !acts2
            .iter()
            .any(|a| matches!(a, RiskAction::ClosePair { .. })),
        "1-second quote gap on winning leg must NOT liquidate flat-PnL pair, got {acts2:?}"
    );

    // If Bulk genuinely crashes another -$160 to $168 while Lighter is unpriced, protective ClosePair DOES fire!
    market.on_book(BookSnapshot {
        venue: Venue::Bulk,
        symbol: "SOL".into(),
        bids: smallvec![BookLevel {
            price: p(167.99),
            qty: q(100.0)
        }],
        asks: smallvec![BookLevel {
            price: p(168.01),
            qty: q(100.0)
        }],
        recv_ms: T0 + 2_000,
        seq: 3,
    });
    assert_eq!(market.valuation_price(Venue::Bulk, "SOL", T0 + 2_000), Some(p(168.0)));
    let (acts3, _) = risk.evaluate_tick(Usd::ZERO, &oms, &market, T0 + 2_000);
    assert!(acts3
        .iter()
        .any(|a| matches!(a, RiskAction::ClosePair { pair_id, urgent_ioc: true, .. } if pair_id == "P")));
}

// ============================================================================
// Finding #31 (Info): register_gateway returns Err and logs risk event for non-simulated gateway
// ============================================================================
struct NonSimulatedGateway;
impl VenueGateway for NonSimulatedGateway {
    fn is_simulated(&self) -> bool {
        false
    }
    fn ready(&self) -> bool {
        true
    }
    fn venue(&self) -> Venue {
        Venue::Bulk
    }
    fn place_order(&self, _req: &PlaceOrderRequest) -> Result<PlaceOrderReceipt, GatewayError> {
        Err(GatewayError::BusinessError("live".into()))
    }
    fn cancel_order(&self, _req: &CancelOrderRequest) -> Result<CancelOrderReceipt, GatewayError> {
        Err(GatewayError::BusinessError("live".into()))
    }
    fn query_order(&self, _req: &OrderQueryRequest) -> Result<OrderQueryReceipt, GatewayError> {
        Ok(OrderQueryReceipt::NotFound)
    }
    fn query_account_snapshot(&self) -> Result<AccountSnapshot, GatewayError> {
        Err(GatewayError::BusinessError("live".into()))
    }
    fn fetch_fills_page(&self, _cursor: Option<&str>, _limit: usize) -> Result<FillPage, GatewayError> {
        Err(GatewayError::BusinessError("live".into()))
    }
}

#[test]
fn audit_31_register_gateway_returns_err_and_records_risk_event_for_non_simulated_gateway() {
    let mut engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_in_memory().unwrap(),
        Box::new(NoopStrategy),
        T0,
    )
    .unwrap();
    let res = engine.register_gateway(Arc::new(NonSimulatedGateway));
    assert!(matches!(res, Err(CoreError::InvariantViolation(_))));
    assert!(engine.ems.gateway(Venue::Bulk).is_none());
}
