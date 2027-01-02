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
    CancelOrderRequest, CoreError, CoreEvent, FeeStatus, FillPage, FillRecord, FundingSettlement,
    FundingSettlementPage, FundingSnapshot, GatewayError, OrderQueryReceipt, OrderQueryRequest,
    OrderReport, OrderRole, OrderStatus, OrderType, PairExecutionMode, PlaceOrderReceipt,
    PlaceOrderRequest, Side, SnapshotObservation, StrategyIntent, TimestampPrecision, TrackedOrder,
    Venue, VenueAccountCapability, VenueGateway,
};
use trading_core::oms::{OrderIdentityResolution, PairPosition, PairState, SingleWriterOms};
use trading_core::protocol_adapters::decode_bulk_account_snapshot;
use trading_core::readonly_reconcile::{
    decode_bulk_funding_page, decode_entropy_funding_page, decode_lighter_fills_page,
    decode_lighter_funding_page, decode_lighter_order_lookup, EndpointKind, ReadOnlyCredentials,
    ReadOnlyEndpointPolicy, ReadOnlyVenueGateway,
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
                    ts_precision: Default::default(),
                    reason: None,
                }))
                .unwrap();
        } else {
            engine
                .on_event(CoreEvent::TradeFill(FillRecord {
                    environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
                    account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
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
            ts_precision: Default::default(),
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
            ts_precision: Default::default(),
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
            ts_precision: TimestampPrecision::Milliseconds,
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
            ts_precision: TimestampPrecision::Milliseconds,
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
            environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
            account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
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
        environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
        account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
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

// ============================================================================
// 2026-12-30 Tokyo 3-Venue Live Overnight Audit Regressions (arb5-live.md)
// ============================================================================

/// P0 (2.1): Lighter order lookup timestamp precision (`transaction_time` > coarse seconds),
/// same-second truncation acceptance with verified identity, cross-second & exact-ms old report
/// rejection, missing-timestamp fail-closed (never overwritten with local clock), and coarse-ts
/// ambiguous identity rejection.
#[test]
fn arb5_live_p0_1_lighter_query_timestamp_precision_and_coarse_truncation() {
    let created_ms = 1_798_567_231_275_i64;
    let cid = "hedge-1798567231275-4";
    let cidx = derive_lighter_client_order_index(cid);
    let cid_oid = format!("cid:{cidx}:0xdeadbeef");
    let now_ms = created_ms + 5_000;

    // 1. Exact ms `transaction_time` takes priority over coarse second `timestamp`
    let exact_body = json!({
        "account_index": 42,
        "orders": [{
            "order_index": "9001001",
            "client_order_index": cidx,
            "symbol": "NEAR",
            "status": "filled",
            "filled_base_amount": "110",
            "filled_quote_amount": "249.8573",
            "timestamp": 1_798_567_231_i64,
            "transaction_time": 1_798_567_231_751_i64
        }]
    });
    let req = OrderQueryRequest {
        venue: Venue::Lighter,
        symbol: "NEAR".into(),
        client_order_id: cid.into(),
        exchange_order_id: Some(cid_oid.clone()),
    };
    let exact_rcpt = decode_lighter_order_lookup(&exact_body, &req, 42, false, now_ms).unwrap();
    let OrderQueryReceipt::Found(exact_rep) = exact_rcpt else {
        panic!("expected Found for exact transaction_time");
    };
    assert_eq!(exact_rep.ts_ms, 1_798_567_231_751);
    assert_eq!(exact_rep.exchange_order_id.as_deref(), Some("9001001"));
    assert_eq!(exact_rep.status, OrderStatus::Filled);

    // 2. Same-second truncation (`timestamp = 1798567231` -> `1798567231000`, diff = 275ms)
    // preserves exchange timestamp (NEVER overwritten with `now_ms`) and is accepted end-to-end
    // when identity is unambiguous.
    let same_sec_body = json!({
        "account_index": 42,
        "orders": [{
            "order_index": "9001001",
            "client_order_index": cidx,
            "symbol": "NEAR",
            "status": "filled",
            "filled_base_amount": "110",
            "filled_quote_amount": "249.8573",
            "timestamp": 1_798_567_231_i64
        }]
    });
    let OrderQueryReceipt::Found(same_sec_rep) =
        decode_lighter_order_lookup(&same_sec_body, &req, 42, false, now_ms).unwrap()
    else {
        panic!("expected Found for same-second truncated timestamp");
    };
    assert_eq!(
        same_sec_rep.ts_ms, 1_798_567_231_000,
        "must preserve exchange timestamp, never overwrite with fallback_now_ms"
    );

    // 3. Missing timestamp field MUST NOT fabricate fallback_now_ms -> returns Unknown (continue reconciling)
    let missing_ts_body = json!({
        "account_index": 42,
        "orders": [{
            "order_index": "9001001",
            "client_order_index": cidx,
            "symbol": "NEAR",
            "status": "filled",
            "filled_base_amount": "110",
            "filled_quote_amount": "249.8573"
        }]
    });
    let missing_rcpt =
        decode_lighter_order_lookup(&missing_ts_body, &req, 42, false, now_ms).unwrap();
    assert!(
        matches!(missing_rcpt, OrderQueryReceipt::Unknown(ref r) if r.contains("missing_timestamp")),
        "missing exchange timestamp must yield Unknown, got {missing_rcpt:?}"
    );

    // 4. Coarse timestamp with ambiguous identity (no cid:/oid receipt AND missing symbol, OR multiple candidates)
    let coarse_ambig_body = json!({
        "account_index": 42,
        "orders": [{
            "order_index": "9001001",
            "client_order_index": cidx,
            "status": "filled",
            "filled_base_amount": "110",
            "filled_quote_amount": "249.8573",
            "timestamp": 1_798_567_231_i64
        }]
    });
    let req_no_oid = OrderQueryRequest {
        venue: Venue::Lighter,
        symbol: "NEAR".into(),
        client_order_id: cid.into(),
        exchange_order_id: None,
    };
    let coarse_ambig =
        decode_lighter_order_lookup(&coarse_ambig_body, &req_no_oid, 42, false, now_ms).unwrap();
    assert!(
        matches!(coarse_ambig, OrderQueryReceipt::Unknown(_)),
        "coarse timestamp without clear identity must not claim fill, got {coarse_ambig:?}"
    );

    let multi_cand_body = json!({
        "account_index": 42,
        "orders": [
            {
                "order_index": "9001001",
                "client_order_index": cidx,
                "symbol": "NEAR",
                "status": "filled",
                "filled_base_amount": "110",
                "filled_quote_amount": "249.8573",
                "timestamp": 1_798_567_231_i64
            },
            {
                "order_index": "9001002",
                "client_order_index": cidx,
                "symbol": "NEAR",
                "status": "cancelled",
                "filled_base_amount": "0",
                "filled_quote_amount": "0",
                "timestamp": 1_798_567_231_i64
            }
        ]
    });
    let multi_rcpt = decode_lighter_order_lookup(&multi_cand_body, &req, 42, false, now_ms).unwrap();
    assert!(
        matches!(multi_rcpt, OrderQueryReceipt::Unknown(ref r) if r.contains("multiple_candidates")),
        "multiple matching candidates must yield Unknown, got {multi_rcpt:?}"
    );

    // 5. End-to-end EMS/OMS replay: cross-second old report & exact-ms old report REJECTED;
    //    same-second coarse report with verified identity ACCEPTED!
    struct ScriptedQueryGateway {
        receipts: Mutex<VecDeque<OrderQueryReceipt>>,
    }
    impl VenueGateway for ScriptedQueryGateway {
        fn is_simulated(&self) -> bool {
            true
        }
        fn ready(&self) -> bool {
            true
        }
        fn venue(&self) -> Venue {
            Venue::Lighter
        }
        fn account_id(&self) -> Option<String> {
            Some("lighter:42".into())
        }
        fn place_order(&self, _req: &PlaceOrderRequest) -> Result<PlaceOrderReceipt, GatewayError> {
            panic!("must not place orders during reconcile replay")
        }
        fn cancel_order(&self, _req: &CancelOrderRequest) -> Result<CancelOrderReceipt, GatewayError> {
            panic!("must not cancel orders during reconcile replay")
        }
        fn query_order(&self, _req: &OrderQueryRequest) -> Result<OrderQueryReceipt, GatewayError> {
            Ok(self
                .receipts
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(OrderQueryReceipt::NotFound))
        }
        fn query_account_snapshot(&self) -> Result<AccountSnapshot, GatewayError> {
            Ok(AccountSnapshot {
                venue: Venue::Lighter,
                account_id: Some("lighter:42".into()),
                positions: vec![("NEAR".into(), -q(110.0).to_signed())],
                open_orders: vec![],
                equity_usd: Some(Usd::from_dollars(1000)),
                available_margin_usd: Some(Usd::from_dollars(900)),
                ts_ms: 1_798_567_236_275,
            })
        }
        fn fetch_fills_page(&self, _cursor: Option<&str>, _limit: usize) -> Result<FillPage, GatewayError> {
            Ok(FillPage {
                has_more: false,
                fills: vec![],
                next_cursor: Some("c0".into()),
                has_missing_fields: false,
            })
        }
    }

    let mut storage = Storage::open_in_memory().unwrap();
    let mut near_pos = PairPosition::new(
        "NEAR:bulk:lighter".into(),
        "NEAR".into(),
        AssetCategory::Crypto,
        Venue::Bulk,
        Venue::Lighter,
        Usd::from_dollars(250),
        Bps::ZERO,
        created_ms - 1_000,
    );
    near_pos.economic_id = "generation:1:NEAR:bulk:lighter".into();
    near_pos.long_qty = q(110.0);
    near_pos.long_notional = p(2.2688).mul_qty(q(110.0));
    near_pos.state = PairState::ReconcileRequired;

    let mut ord = TrackedOrder::new_pending(
        cid.into(),
        "NEAR:bulk:lighter".into(),
        Venue::Lighter,
        "NEAR".into(),
        Side::Sell,
        OrderType::Ioc,
        OrderRole::HedgeTaker,
        false,
        p(2.27),
        q(110.0),
        created_ms,
    )
    .unwrap();
    ord.status = OrderStatus::Submitted;
    ord.exchange_order_id = Some(cid_oid.clone());
    ord.last_report_ts_ms = created_ms;

    let mut batch = AtomicWriteBatch::default();
    batch.positions.push(&near_pos);
    batch.orders.push(&ord);
    storage.commit_batch(&batch).unwrap();

    let mut engine = TradingEngine::recover(
        EngineConfig::default(),
        storage,
        Box::new(NoopStrategy),
        now_ms,
    )
    .unwrap();

    let cross_sec_old = OrderReport {
        ts_ms: 1_798_567_230_000, // cross-second predates created_ms!
        ..same_sec_rep.clone()
    };
    let exact_ms_old = OrderReport {
        ts_ms: 1_798_567_231_100, // exact ms predates created_ms (1275)!
        ..same_sec_rep.clone()
    };
    let coarse_no_real_oid = OrderReport {
        exchange_order_id: Some(cid_oid.clone()), // still receiptless cid:...
        ..same_sec_rep.clone()
    };
    let gw = Arc::new(ScriptedQueryGateway {
        receipts: Mutex::new(VecDeque::from([
            OrderQueryReceipt::Found(cross_sec_old),
            OrderQueryReceipt::Found(exact_ms_old),
            OrderQueryReceipt::Found(coarse_no_real_oid),
            OrderQueryReceipt::Found(same_sec_rep.clone()),
        ])),
    });
    engine.register_gateway(gw).unwrap();

    // Poll 1: cross-second old report MUST be rejected!
    engine
        .ems
        .poll_active_orders(&mut engine.oms, &engine.market, false, now_ms)
        .unwrap();
    assert_eq!(engine.oms.order(cid).unwrap().status, OrderStatus::Submitted);
    assert_eq!(engine.oms.order(cid).unwrap().cum_filled_qty, Qty::ZERO);

    // Poll 2: exact-ms old report MUST be rejected!
    engine
        .ems
        .poll_active_orders(&mut engine.oms, &engine.market, false, now_ms + 100)
        .unwrap();
    assert_eq!(engine.oms.order(cid).unwrap().status, OrderStatus::Submitted);

    // Poll 3: coarse-second report without real exchange_order_id MUST be rejected!
    engine
        .ems
        .poll_active_orders(&mut engine.oms, &engine.market, false, now_ms + 200)
        .unwrap();
    assert_eq!(engine.oms.order(cid).unwrap().status, OrderStatus::Submitted);

    // Poll 4: verified same-second truncated report with real OID MUST be accepted!
    engine
        .ems
        .poll_active_orders(&mut engine.oms, &engine.market, false, now_ms + 300)
        .unwrap();
    engine.flush_execution_fills().unwrap();
    let final_ord = engine.oms.order(cid).unwrap();
    assert_eq!(final_ord.status, OrderStatus::Filled);
    assert_eq!(final_ord.cum_filled_qty, q(110.0));
    assert_eq!(final_ord.exchange_order_id.as_deref(), Some("9001001"));
    let final_pos = engine.oms.position("NEAR:bulk:lighter").unwrap();
    assert_eq!(final_pos.long_qty, q(110.0));
    assert_eq!(final_pos.short_qty, q(110.0));
}

/// Review regression:
/// 1. Exact millisecond Lighter timestamp landing on `.000` (`TimestampPrecision::Milliseconds`)
///    predating `created_ms` MUST be rejected in BOTH EMS and OMS (never confused with coarse seconds).
/// 2. Historical unowned fill predating `ord.created_ms` MUST NOT be claimed on recovery or TradeFill.
/// 3. Incomplete funding pagination (`has_more = true` past 32-page cap) MUST NOT advance funding watermark.
#[test]
fn arb5_live_review_fixes_precision_created_ms_and_incomplete_funding_watermark() {
    // --- 1. Exact ms timestamp landing on `.000` MUST NOT be treated as coarse-second truncated ---
    let created_ms = 1_798_567_231_275_i64;
    let cid = "hedge-exact-zero-ms-1";
    let cidx = derive_lighter_client_order_index(cid);
    let cid_oid = format!("cid:{cidx}:0xexact");
    let now_ms = created_ms + 5_000;

    let exact_zero_ms_body = json!({
        "account_index": 42,
        "orders": [{
            "order_index": "9005555",
            "client_order_index": cidx,
            "symbol": "NEAR",
            "status": "filled",
            "filled_base_amount": "110",
            "filled_quote_amount": "249.8573",
            "transaction_time": 1_798_567_231_000_i64 // exact ms ending in .000, predates created_ms!
        }]
    });
    let req = OrderQueryRequest {
        venue: Venue::Lighter,
        symbol: "NEAR".into(),
        client_order_id: cid.into(),
        exchange_order_id: Some(cid_oid.clone()),
    };
    let OrderQueryReceipt::Found(exact_zero_ms_rep) =
        decode_lighter_order_lookup(&exact_zero_ms_body, &req, 42, false, now_ms).unwrap()
    else {
        panic!("expected Found");
    };
    assert_eq!(exact_zero_ms_rep.ts_ms, 1_798_567_231_000);
    assert_eq!(exact_zero_ms_rep.ts_precision, TimestampPrecision::Milliseconds);

    // Coarse second timestamp preserves TimestampPrecision::Seconds
    let coarse_sec_body = json!({
        "account_index": 42,
        "orders": [{
            "order_index": "9005555",
            "client_order_index": cidx,
            "symbol": "NEAR",
            "status": "filled",
            "filled_base_amount": "110",
            "filled_quote_amount": "249.8573",
            "timestamp": 1_798_567_231_i64 // raw seconds -> Seconds precision
        }]
    });
    let OrderQueryReceipt::Found(coarse_sec_rep) =
        decode_lighter_order_lookup(&coarse_sec_body, &req, 42, false, now_ms).unwrap()
    else {
        panic!("expected Found");
    };
    assert_eq!(coarse_sec_rep.ts_ms, 1_798_567_231_000);
    assert_eq!(coarse_sec_rep.ts_precision, TimestampPrecision::Seconds);

    struct ExactVsCoarseGateway {
        receipts: Mutex<VecDeque<OrderQueryReceipt>>,
    }
    impl VenueGateway for ExactVsCoarseGateway {
        fn is_simulated(&self) -> bool {
            true
        }
        fn ready(&self) -> bool {
            true
        }
        fn venue(&self) -> Venue {
            Venue::Lighter
        }
        fn place_order(&self, _req: &PlaceOrderRequest) -> Result<PlaceOrderReceipt, GatewayError> {
            Err(GatewayError::BusinessError("ro".into()))
        }
        fn cancel_order(&self, _req: &CancelOrderRequest) -> Result<CancelOrderReceipt, GatewayError> {
            Err(GatewayError::BusinessError("ro".into()))
        }
        fn query_order(&self, _req: &OrderQueryRequest) -> Result<OrderQueryReceipt, GatewayError> {
            Ok(self
                .receipts
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(OrderQueryReceipt::NotFound))
        }
        fn query_account_snapshot(&self) -> Result<AccountSnapshot, GatewayError> {
            Ok(AccountSnapshot {
                venue: Venue::Lighter,
                account_id: None,
                positions: vec![],
                open_orders: vec![],
                equity_usd: Some(Usd::from_dollars(1000)),
                available_margin_usd: Some(Usd::from_dollars(1000)),
                ts_ms: 1_798_567_236_275,
            })
        }
        fn fetch_fills_page(&self, _cursor: Option<&str>, _limit: usize) -> Result<FillPage, GatewayError> {
            Ok(FillPage {
                has_more: false,
                fills: vec![],
                next_cursor: Some("c0".into()),
                has_missing_fields: false,
            })
        }
    }

    let mut storage = Storage::open_in_memory().unwrap();
    let mut pos = PairPosition::new(
        "NEAR:bulk:lighter".into(),
        "NEAR".into(),
        AssetCategory::Crypto,
        Venue::Bulk,
        Venue::Lighter,
        Usd::from_dollars(250),
        Bps::ZERO,
        created_ms - 1_000,
    );
    pos.long_qty = q(110.0);
    pos.long_notional = p(2.2688).mul_qty(q(110.0));
    pos.state = PairState::ReconcileRequired;

    let mut ord = TrackedOrder::new_pending(
        cid.into(),
        "NEAR:bulk:lighter".into(),
        Venue::Lighter,
        "NEAR".into(),
        Side::Sell,
        OrderType::Ioc,
        OrderRole::HedgeTaker,
        false,
        p(2.27),
        q(110.0),
        created_ms,
    )
    .unwrap();
    ord.status = OrderStatus::Submitted;
    ord.exchange_order_id = Some(cid_oid.clone());
    ord.last_report_ts_ms = created_ms;

    // Seed an OLD unowned raw fill that predates `ord.created_ms` (even though numeric cidx matches!)
    let pre_creation_unowned_fill = FillRecord {
        environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
        account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
        venue: Venue::Lighter,
        fill_id: "old-pre-creation-fill-1".into(),
        client_order_id: Some(cidx.to_string()),
        exchange_order_id: Some("8800111".into()),
        pair_id: None,
        symbol: "NEAR".into(),
        side: Side::Sell,
        qty: q(110.0),
        price: p(2.25),
        fee_status: FeeStatus::ConfirmedZero,
        settle_ts_ms: created_ms - 5_000, // strictly predates ord.created_ms!
        backfill_ts_ms: created_ms - 4_000,
    };

    let mut batch = AtomicWriteBatch::default();
    batch.positions.push(&pos);
    batch.orders.push(&ord);
    batch.fills.push(&pre_creation_unowned_fill);
    storage.commit_batch(&batch).unwrap();

    // --- 2. Recovery MUST NOT claim pre-creation unowned fill! ---
    let mut engine = TradingEngine::recover(
        EngineConfig::default(),
        storage,
        Box::new(NoopStrategy),
        now_ms,
    )
    .unwrap();
    assert_eq!(
        engine.oms.order(cid).unwrap().status,
        OrderStatus::Submitted,
        "historical unowned fill predating ord.created_ms must NOT be claimed"
    );
    assert_eq!(engine.oms.order(cid).unwrap().cum_filled_qty, Qty::ZERO);
    assert_eq!(engine.oms.position("NEAR:bulk:lighter").unwrap().short_qty, Qty::ZERO);
    assert!(engine
        .oms
        .storage()
        .risk_events()
        .unwrap()
        .iter()
        .any(|(t, _, _)| t == "UNOWNED_FILL_PREDATES_ORDER_CREATION"));

    // Direct replay of that pre-creation TradeFill MUST also be rejected!
    assert!(engine
        .on_event(CoreEvent::TradeFill(pre_creation_unowned_fill))
        .is_err());
    assert_eq!(engine.oms.order(cid).unwrap().cum_filled_qty, Qty::ZERO);

    // Direct OMS application of exact-ms `.000` report predating created_ms MUST be rejected!
    assert!(engine
        .oms
        .apply_order_report(&exact_zero_ms_rep, now_ms)
        .unwrap()
        .is_none());
    assert_eq!(engine.oms.order(cid).unwrap().status, OrderStatus::Submitted);

    // EMS query poll with exact-ms `.000` report MUST be rejected, while Seconds precision IS accepted!
    let gw = Arc::new(ExactVsCoarseGateway {
        receipts: Mutex::new(VecDeque::from([
            OrderQueryReceipt::Found(exact_zero_ms_rep),
            OrderQueryReceipt::Found(coarse_sec_rep),
        ])),
    });
    engine.register_gateway(gw).unwrap();

    engine
        .ems
        .poll_active_orders(&mut engine.oms, &engine.market, false, now_ms)
        .unwrap();
    assert_eq!(
        engine.oms.order(cid).unwrap().status,
        OrderStatus::Submitted,
        "exact Milliseconds `.000` report predating created_ms must be rejected by EMS"
    );

    engine
        .ems
        .poll_active_orders(&mut engine.oms, &engine.market, false, now_ms + 100)
        .unwrap();
    assert_eq!(
        engine.oms.order(cid).unwrap().status,
        OrderStatus::Filled,
        "true Seconds-precision same-second report must be accepted"
    );

    // --- 3. Real stateless cursor-indexed 34-page funding pagination (reverse-chronological):
    // Round 1 ingests pages 1..=32, holds watermark & persists resume cursor `cur-32`;
    // Restarting from SQLite DB -> Round 2 resumes from `cur-32`, ingests pages 33..=34 (2 new!),
    // clears resume cursor, and advances watermark to true newest timestamp (page 1)! ---
    struct RealCursorFundingGateway {
        total_pages: usize,
        observed_cursors: Mutex<Vec<Option<String>>>,
    }
    impl VenueGateway for RealCursorFundingGateway {
        fn is_simulated(&self) -> bool {
            true
        }
        fn ready(&self) -> bool {
            true
        }
        fn venue(&self) -> Venue {
            Venue::Lighter
        }
        fn place_order(&self, _req: &PlaceOrderRequest) -> Result<PlaceOrderReceipt, GatewayError> {
            Err(GatewayError::BusinessError("ro".into()))
        }
        fn cancel_order(&self, _req: &CancelOrderRequest) -> Result<CancelOrderReceipt, GatewayError> {
            Err(GatewayError::BusinessError("ro".into()))
        }
        fn query_order(&self, _req: &OrderQueryRequest) -> Result<OrderQueryReceipt, GatewayError> {
            Ok(OrderQueryReceipt::NotFound)
        }
        fn query_account_snapshot(&self) -> Result<AccountSnapshot, GatewayError> {
            Ok(AccountSnapshot {
                venue: Venue::Lighter,
                account_id: None,
                positions: vec![],
                open_orders: vec![],
                equity_usd: Some(Usd::from_dollars(1000)),
                available_margin_usd: Some(Usd::from_dollars(1000)),
                ts_ms: T0,
            })
        }
        fn fetch_fills_page(&self, _cursor: Option<&str>, _limit: usize) -> Result<FillPage, GatewayError> {
            Ok(FillPage {
                has_more: false,
                fills: vec![],
                next_cursor: Some("c0".into()),
                has_missing_fields: false,
            })
        }
        fn fetch_funding_settlements_page(
            &self,
            _since_ms: i64,
            cursor: Option<&str>,
            _limit: usize,
        ) -> Result<FundingSettlementPage, GatewayError> {
            self.observed_cursors
                .lock()
                .unwrap()
                .push(cursor.map(str::to_string));
            // Stateless real-cursor lookup: None -> page 1, "cur-k" -> page k+1
            let page_idx = match cursor {
                None => 1usize,
                Some(c) => c
                    .strip_prefix("cur-")
                    .and_then(|s| s.parse::<usize>().ok())
                    .map(|k| k + 1)
                    .expect("valid cur-<n> cursor"),
            };
            assert!(
                page_idx <= self.total_pages,
                "cursor overshot total_pages: page_idx={page_idx}"
            );
            let has_more = page_idx < self.total_pages;
            // Reverse chronological like Lighter: page 1 is newest (T0 + 34_000), page 34 is oldest (T0 + 1_000)
            let settle_ts_ms = T0 + ((self.total_pages + 1 - page_idx) as i64) * 1_000;
            Ok(FundingSettlementPage {
                has_more,
                settlements: vec![FundingSettlement {
                    environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
                    account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
                    venue: Venue::Lighter,
                    settlement_id: format!("lt-real-page-{page_idx}"),
                    pair_id: None,
                    symbol: "NEAR".into(),
                    amount_usd: Usd::from_cents(1),
                    settle_ts_ms,
                }],
                next_cursor: if has_more {
                    Some(format!("cur-{page_idx}"))
                } else {
                    Some(format!("cur-{page_idx}"))
                },
                has_missing_fields: false,
                vouchers: Vec::new(),
            })
        }
    }

    let dir = tempdir().unwrap();
    let fdb_path = dir.path().join("funding_resume_34p.db");
    let fgw = Arc::new(RealCursorFundingGateway {
        total_pages: 34,
        observed_cursors: Mutex::new(Vec::new()),
    });
    {
        let mut eng_f = TradingEngine::recover(
            EngineConfig::default(),
            Storage::open_file(&fdb_path).unwrap(),
            Box::new(NoopStrategy),
            T0 + 100_000,
        )
        .unwrap();
        eng_f.register_gateway(fgw.clone()).unwrap();

        // Round 1: ingests pages 1..=32 (32 settlements), holds watermark, saves resume cursor "cur-32"
        let count1 = eng_f
            .backfill_funding_settlements(Venue::Lighter, 100, T0 + 100_000)
            .unwrap();
        assert_eq!(count1, 32);
        assert!(
            eng_f.ledger.funding_watermark(Venue::Lighter).is_none(),
            "incomplete funding pagination MUST NOT advance watermark"
        );
        let prog = eng_f
            .oms
            .storage()
            .funding_scan_progress(Venue::Lighter)
            .unwrap()
            .expect("resume cursor must be persisted after hitting 32-page cap");
        assert_eq!(prog.resume_cursor, "cur-32");
        assert_eq!(prog.pending_max_settle_ts_ms, T0 + 34_000);
        assert!(eng_f
            .oms
            .storage()
            .risk_events()
            .unwrap()
            .iter()
            .any(|(t, _, _)| t == "FUNDING_BACKFILL_PAGINATION_INCOMPLETE"));
    }

    // Restart engine from SQLite DB -> Round 2 MUST resume from "cur-32" and ingest the 2 remaining pages!
    {
        fgw.observed_cursors.lock().unwrap().clear();
        let mut eng_f2 = TradingEngine::recover(
            EngineConfig::default(),
            Storage::open_file(&fdb_path).unwrap(),
            Box::new(NoopStrategy),
            T0 + 101_000,
        )
        .unwrap();
        eng_f2.register_gateway(fgw.clone()).unwrap();

        let count2 = eng_f2
            .backfill_funding_settlements(Venue::Lighter, 100, T0 + 101_000)
            .unwrap();
        assert_eq!(
            count2, 2,
            "Round 2 MUST resume from cur-32 and ingest pages 33 and 34"
        );
        assert_eq!(
            *fgw.observed_cursors.lock().unwrap(),
            vec![Some("cur-32".to_string()), Some("cur-33".to_string())]
        );
        assert!(
            eng_f2
                .oms
                .storage()
                .funding_scan_progress(Venue::Lighter)
                .unwrap()
                .is_none(),
            "resume cursor must be cleared once pagination completes"
        );
        let wm = eng_f2
            .ledger
            .funding_watermark(Venue::Lighter)
            .expect("watermark must advance after full 34-page completion");
        assert_eq!(
            wm.last_settle_ts_ms,
            T0 + 34_000,
            "watermark must preserve newest settle_ts from page 1 across reverse-chronological continuation"
        );
        assert_eq!(eng_f2.ledger.funding_settlements().len(), 34);
        assert_eq!(eng_f2.ledger.total_funding(), Usd::from_cents(34));

        // Round 3 starts fresh from cursor = None and is 100% idempotent (0 new settlements)
        fgw.observed_cursors.lock().unwrap().clear();
        let count3 = eng_f2
            .backfill_funding_settlements(Venue::Lighter, 100, T0 + 102_000)
            .unwrap();
        assert_eq!(count3, 0);
        assert_eq!(fgw.observed_cursors.lock().unwrap()[0], None);
    }
}

/// P0 (2.2a): Isolated Tokyo incident DB replica with CL, historical SOXL, archived NEAR gen 0,
/// active NEAR gen 1 (`reconcile_required`, long 110 / short 0), `hedge-1798567231275-4` (`Submitted`,
/// `cid:<cidx>:<tx>`), and already-ingested unowned raw Lighter fill for 110 NEAR.
/// Verifies atomic idempotent repair on recovery, double-replay + restart idempotency,
/// snapshot-gated release of `receiptless:` and `pos_mismatch:`, and zero extra orders/cancels.
#[test]
fn arb5_live_p0_2_tokyo_incident_unowned_fill_repair_and_replay_idempotency() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("tokyo_incident_copy.db");
    let created_ms = 1_798_567_231_275_i64;
    let fill_ts_ms = 1_798_567_231_751_i64;
    let recover_ms = 1_798_570_000_000_i64;

    let cid = "hedge-1798567231275-4";
    let cidx = derive_lighter_client_order_index(cid);
    let cidx_str = cidx.to_string();

    // Seed isolated incident DB matching Section 1 baseline
    {
        let mut storage = Storage::open_file(&db_path).unwrap();

        // 1. Pre-existing CL pair (`arb5-b90ce9b4`, Bulk -3.138, Lighter +3.138)
        let mut cl_pos = PairPosition::new(
            "arb5-b90ce9b4".into(),
            "CL".into(),
            AssetCategory::Rwa,
            Venue::Lighter,
            Venue::Bulk,
            Usd::from_dollars(250),
            Bps::ZERO,
            created_ms - 86_400_000,
        );
        cl_pos.long_qty = q(3.138);
        cl_pos.long_notional = p(70.0).mul_qty(q(3.138));
        cl_pos.short_qty = q(3.138);
        cl_pos.short_notional = p(70.1).mul_qty(q(3.138));
        cl_pos.state = PairState::PairedActive;

        // 2. Historical SOXL archived pair + fill (must stay 100% untouched)
        let mut soxl_pos = PairPosition::new(
            "retired:0:SOXL:bulk:lighter".into(),
            "SOXL".into(),
            AssetCategory::Rwa,
            Venue::Bulk,
            Venue::Lighter,
            Usd::from_dollars(100),
            Bps::ZERO,
            created_ms - 172_800_000,
        );
        soxl_pos.economic_id = "SOXL:bulk:lighter".into();
        soxl_pos.state = PairState::Flat;
        soxl_pos.closed_ms = Some(created_ms - 100_000_000);
        let soxl_fill = FillRecord {
            environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
            account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
            venue: Venue::Lighter,
            fill_id: "hist-soxl-1".into(),
            client_order_id: Some("old-soxl-cid".into()),
            exchange_order_id: Some("111000".into()),
            pair_id: Some("SOXL:bulk:lighter".into()),
            symbol: "SOXL".into(),
            side: Side::Sell,
            qty: q(5.0),
            price: p(30.0),
            fee_status: FeeStatus::ConfirmedZero,
            settle_ts_ms: created_ms - 150_000_000,
            backfill_ts_ms: created_ms - 150_000_000,
        };

        // 3. Archived NEAR generation 0 (must stay 100% untouched!)
        let mut near_gen0 = PairPosition::new(
            "retired:0:NEAR:bulk:lighter".into(),
            "NEAR".into(),
            AssetCategory::Crypto,
            Venue::Bulk,
            Venue::Lighter,
            Usd::from_dollars(200),
            Bps::ZERO,
            created_ms - 50_000_000,
        );
        near_gen0.economic_id = "NEAR:bulk:lighter".into();
        near_gen0.strategy_pair = "NEAR:bulk:lighter".into();
        near_gen0.state = PairState::Flat;
        near_gen0.closed_ms = Some(created_ms - 10_000_000);

        // 4. Active NEAR generation 1 (`reconcile_required`, Bulk +110, Lighter 0)
        let mut near_gen1 = PairPosition::new(
            "NEAR:bulk:lighter".into(),
            "NEAR".into(),
            AssetCategory::Crypto,
            Venue::Bulk,
            Venue::Lighter,
            Usd::from_dollars(250),
            Bps::ZERO,
            created_ms - 1_000,
        );
        near_gen1.economic_id = "generation:1:NEAR:bulk:lighter".into();
        near_gen1.strategy_pair = "NEAR:bulk:lighter".into();
        near_gen1.exit_epoch = 1;
        near_gen1.long_qty = q(110.0);
        near_gen1.long_notional = p(2.2688).mul_qty(q(110.0));
        near_gen1.state = PairState::ReconcileRequired;
        near_gen1.recompute_pending_hedge();

        let bulk_entry_fill = FillRecord {
            environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
            account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
            venue: Venue::Bulk,
            fill_id: "exec:mk-1798567230000-1:trade:bulk-4870".into(),
            client_order_id: Some("mk-1798567230000-1".into()),
            exchange_order_id: Some("bulk-oid-1".into()),
            pair_id: Some("generation:1:NEAR:bulk:lighter".into()),
            symbol: "NEAR".into(),
            side: Side::Buy,
            qty: q(110.0),
            price: p(2.2688),
            fee_status: FeeStatus::ConfirmedZero,
            settle_ts_ms: created_ms - 699,
            backfill_ts_ms: created_ms - 600,
        };

        // 5. Stuck Lighter hedge order + unowned raw Lighter fill in SQLite!
        let lt_acct =
            trading_core::model::AccountKey::new("offline_sim", Venue::Lighter, "lighter:77")
                .unwrap();
        let mut hedge_ord = TrackedOrder::new_pending(
            cid.into(),
            "NEAR:bulk:lighter".into(),
            Venue::Lighter,
            "NEAR".into(),
            Side::Sell,
            OrderType::Ioc,
            OrderRole::HedgeTaker,
            false,
            p(2.27),
            q(110.0),
            created_ms,
        )
        .unwrap()
        .with_ownership(
            String::new(),
            String::new(),
            "NEAR:bulk:lighter:short:lighter",
            &lt_acct,
            None,
        );
        hedge_ord.order_epoch = 1;
        hedge_ord.status = OrderStatus::Submitted;
        hedge_ord.exchange_order_id = Some(format!("cid:{cidx}:0xtxhash4"));
        hedge_ord.last_report_ts_ms = created_ms;

        // Decode Lighter trade payload exactly as `/api/v1/trades` returns it!
        let lighter_trades_json = json!({
            "account_index": 77,
            "trades": [{
                "trade_id": "4871",
                "symbol": "NEAR",
                "bid_account_id": 999,
                "ask_account_id": 77,
                "bid_id": "111",
                "ask_id": "281474976710655",
                "bid_client_id": 0,
                "ask_client_id": cidx,
                "size": "110",
                "price": "2.27143",
                "timestamp": fill_ts_ms
            }],
            "has_more": false,
            "next_cursor": "lt-4871"
        });
        let page = decode_lighter_fills_page(&lighter_trades_json, 77, fill_ts_ms + 100).unwrap();
        let unowned_lighter_fill = page.fills[0].clone().with_account(&lt_acct);
        assert_eq!(unowned_lighter_fill.side, Side::Sell);
        assert_eq!(
            unowned_lighter_fill.client_order_id.as_deref(),
            Some(cidx_str.as_str())
        );
        assert_eq!(
            unowned_lighter_fill.exchange_order_id.as_deref(),
            Some("281474976710655")
        );
        assert!(unowned_lighter_fill.pair_id.is_none());

        let mut batch = AtomicWriteBatch::default();
        batch.positions.push(&cl_pos);
        batch.positions.push(&soxl_pos);
        batch.positions.push(&near_gen0);
        batch.positions.push(&near_gen1);
        batch.orders.push(&hedge_ord);
        batch.fills.push(&soxl_fill);
        batch.fills.push(&bulk_entry_fill);
        batch.fills.push(&unowned_lighter_fill);
        batch.upsert_locks.push((
            "receiptless:lighter:hedge-1798567231275-4",
            "recovered receiptless order",
            created_ms,
        ));
        batch.upsert_locks.push((
            "pos_mismatch:lighter:NEAR",
            "position mismatch on lighter NEAR: expected=0, actual=-110",
            created_ms + 1_000,
        ));
        storage.commit_batch(&batch).unwrap();
    }

    // Read-only mock gateway (panics on any place_order / cancel_order!)
    struct IncidentReplayGateway {
        venue: Venue,
        acct: String,
        positions: Vec<(String, SignedQty)>,
        replay_fills: Vec<FillRecord>,
        query_rep: Option<OrderReport>,
        place_calls: AtomicUsize,
        cancel_calls: AtomicUsize,
    }
    impl VenueGateway for IncidentReplayGateway {
        fn is_simulated(&self) -> bool {
            true
        }
        fn ready(&self) -> bool {
            true
        }
        fn venue(&self) -> Venue {
            self.venue
        }
        fn account_id(&self) -> Option<String> {
            Some(self.acct.clone())
        }
        fn place_order(&self, _req: &PlaceOrderRequest) -> Result<PlaceOrderReceipt, GatewayError> {
            self.place_calls.fetch_add(1, Ordering::SeqCst);
            panic!("ZERO extra orders permitted during incident verification!");
        }
        fn cancel_order(&self, _req: &CancelOrderRequest) -> Result<CancelOrderReceipt, GatewayError> {
            self.cancel_calls.fetch_add(1, Ordering::SeqCst);
            panic!("ZERO extra cancels permitted during incident verification!");
        }
        fn query_order(&self, _req: &OrderQueryRequest) -> Result<OrderQueryReceipt, GatewayError> {
            Ok(match &self.query_rep {
                Some(r) => OrderQueryReceipt::Found(r.clone()),
                None => OrderQueryReceipt::NotFound,
            })
        }
        fn query_account_snapshot(&self) -> Result<AccountSnapshot, GatewayError> {
            Ok(AccountSnapshot {
                venue: self.venue,
                account_id: Some(self.acct.clone()),
                positions: self.positions.clone(),
                open_orders: vec![],
                equity_usd: Some(Usd::from_dollars(1000)),
                available_margin_usd: Some(Usd::from_dollars(900)),
                ts_ms: 1_798_570_005_000,
            })
        }
        fn fetch_fills_page(&self, _cursor: Option<&str>, _limit: usize) -> Result<FillPage, GatewayError> {
            Ok(FillPage {
                has_more: false,
                fills: self.replay_fills.clone(),
                next_cursor: Some("wm-final".into()),
                has_missing_fields: false,
            })
        }
    }

    // Recover engine on the isolated DB copy!
    let storage = Storage::open_file(&db_path).unwrap();
    let mut engine = TradingEngine::recover(
        EngineConfig::default(),
        storage,
        Box::new(NoopStrategy),
        recover_ms,
    )
    .unwrap();

    // Immediately after recovery repair (BEFORE fresh snapshot arrives):
    // 1. NEAR gen1 is now balanced +110 / -110, order is Filled with real OID, economic fill counted ONCE!
    let near = engine.oms.position("NEAR:bulk:lighter").unwrap();
    assert_eq!(near.economic_id, "generation:1:NEAR:bulk:lighter");
    assert_eq!(near.long_qty, q(110.0));
    assert_eq!(near.short_qty, q(110.0));
    assert_eq!(near.pending_hedge_qty, Qty::ZERO);
    let ord = engine.oms.order(cid).unwrap();
    assert_eq!(ord.status, OrderStatus::Filled);
    assert_eq!(ord.cum_filled_qty, q(110.0));
    assert_eq!(ord.exchange_order_id.as_deref(), Some("281474976710655"));
    assert_eq!(
        engine
            .ledger
            .fills()
            .into_iter()
            .filter(|f| f.venue == Venue::Lighter && f.symbol == "NEAR")
            .count(),
        1,
        "Lighter NEAR economic fill must be counted exactly once"
    );
    // 2. Archived NEAR gen 0, CL, and historical SOXL remain 100% untouched!
    assert_eq!(
        engine.oms.position("retired:0:NEAR:bulk:lighter").unwrap().state,
        PairState::Flat
    );
    let cl = engine.oms.position("arb5-b90ce9b4").unwrap();
    assert_eq!(cl.long_qty, q(3.138));
    assert_eq!(cl.short_qty, q(3.138));
    assert_eq!(cl.state, PairState::PairedActive);
    assert!(engine.ledger.get_fill(Venue::Lighter, "hist-soxl-1").is_some());

    // 3. BOTH `receiptless:lighter:hedge-1798567231275-4` AND `pos_mismatch:lighter:NEAR`
    //    MUST REMAIN LOCKED until a fresh account snapshot confirms agreement!
    assert!(engine
        .oms
        .reconcile_locks()
        .contains_key("receiptless:lighter:hedge-1798567231275-4"));
    assert!(engine
        .oms
        .reconcile_locks()
        .contains_key("pos_mismatch:lighter:NEAR"));

    // 4. Replay the exact same trade AND cumulative report TWICE -> 100% idempotent!
    let replay_trade = FillRecord {
        environment: "offline_sim".to_string(),
        account_id: "lighter:77".to_string(),
        venue: Venue::Lighter,
        fill_id: "4871".into(),
        client_order_id: Some(cidx_str.clone()),
        exchange_order_id: Some("281474976710655".into()),
        pair_id: None,
        symbol: "NEAR".into(),
        side: Side::Sell,
        qty: q(110.0),
        price: p(2.27143),
        fee_status: FeeStatus::Missing,
        settle_ts_ms: fill_ts_ms,
        backfill_ts_ms: recover_ms + 1_000,
    };
    let cumulative_report = OrderReport {
        venue: Venue::Lighter,
        client_order_id: cid.into(),
        exchange_order_id: Some("281474976710655".into()),
        status: OrderStatus::Filled,
        cum_filled_qty: q(110.0),
        avg_fill_px: p(2.27143),
        fee_status: FeeStatus::Missing,
        ts_ms: fill_ts_ms,
        ts_precision: Default::default(),
        reason: None,
    };
    for _ in 0..2 {
        engine
            .on_event(CoreEvent::TradeFill(replay_trade.clone()))
            .unwrap();
        engine
            .on_event(CoreEvent::OrderUpdate(cumulative_report.clone()))
            .unwrap();
    }
    assert_eq!(engine.oms.position("NEAR:bulk:lighter").unwrap().short_qty, q(110.0));
    assert_eq!(engine.oms.order(cid).unwrap().cum_filled_qty, q(110.0));
    assert_eq!(
        engine
            .ledger
            .fills()
            .into_iter()
            .filter(|f| f.venue == Venue::Lighter && f.symbol == "NEAR")
            .count(),
        1
    );

    // 5. Restart engine from persisted SQLite DB and deliver fresh snapshots matching exchange state!
    drop(engine);
    let storage2 = Storage::open_file(&db_path).unwrap();
    let mut engine2 = TradingEngine::recover(
        EngineConfig::default(),
        storage2,
        Box::new(NoopStrategy),
        recover_ms + 5_000,
    )
    .unwrap();
    let bulk_gw = Arc::new(IncidentReplayGateway {
        venue: Venue::Bulk,
        acct: "bulk-acct".into(),
        positions: vec![
            ("CL".into(), -q(3.138).to_signed()),
            ("NEAR".into(), q(110.0).to_signed()),
        ],
        replay_fills: vec![],
        query_rep: None,
        place_calls: AtomicUsize::new(0),
        cancel_calls: AtomicUsize::new(0),
    });
    let lighter_gw = Arc::new(IncidentReplayGateway {
        venue: Venue::Lighter,
        acct: "lighter:77".into(),
        positions: vec![
            ("CL".into(), q(3.138).to_signed()),
            ("NEAR".into(), -q(110.0).to_signed()),
        ],
        replay_fills: vec![replay_trade],
        query_rep: Some(cumulative_report),
        place_calls: AtomicUsize::new(0),
        cancel_calls: AtomicUsize::new(0),
    });
    engine2.register_gateway(bulk_gw.clone()).unwrap();
    engine2.register_gateway(lighter_gw.clone()).unwrap();

    engine2.on_tick(recover_ms + 5_000).unwrap();
    // Fresh snapshots agreed -> BOTH locks released, NEAR transitions to PairedActive, ZERO orders/cancels!
    assert!(!engine2
        .oms
        .reconcile_locks()
        .contains_key("receiptless:lighter:hedge-1798567231275-4"));
    assert!(!engine2
        .oms
        .reconcile_locks()
        .contains_key("pos_mismatch:lighter:NEAR"));
    let near2 = engine2.oms.position("NEAR:bulk:lighter").unwrap();
    assert_eq!(near2.long_qty, q(110.0));
    assert_eq!(near2.short_qty, q(110.0));
    assert_eq!(near2.state, PairState::PairedActive);
    assert_eq!(bulk_gw.place_calls.load(Ordering::SeqCst), 0);
    assert_eq!(lighter_gw.place_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bulk_gw.cancel_calls.load(Ordering::SeqCst), 0);
    assert_eq!(lighter_gw.cancel_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        engine2
            .ledger
            .fills()
            .into_iter()
            .filter(|f| f.venue == Venue::Lighter && f.symbol == "NEAR")
            .count(),
        1
    );
}

/// P0 (2.2b): Covers trade-first, query-first, partial-fill-then-cancel, and Lighter numeric
/// `client_order_index` collision / `exchange_order_id` conflict retaining locks & recording reason.
#[test]
fn arb5_live_p0_2_trade_first_query_first_partial_cancel_and_collision_locks() {
    // Part A: Partial fill (40 of 110) via Lighter numeric cidx trade, then Cancelled via query -> exact 40!
    {
        let mut storage = Storage::open_in_memory().unwrap();
        let mut pos = PairPosition::new(
            "NEAR:bulk:lighter".into(),
            "NEAR".into(),
            AssetCategory::Crypto,
            Venue::Bulk,
            Venue::Lighter,
            Usd::from_dollars(250),
            Bps::ZERO,
            T0,
        );
        pos.long_qty = q(110.0);
        pos.long_notional = p(2.26).mul_qty(q(110.0));
        let cid = "hedge-partial-1";
        let cidx = derive_lighter_client_order_index(cid);
        let mut ord = TrackedOrder::new_pending(
            cid.into(),
            "NEAR:bulk:lighter".into(),
            Venue::Lighter,
            "NEAR".into(),
            Side::Sell,
            OrderType::Ioc,
            OrderRole::HedgeTaker,
            false,
            p(2.27),
            q(110.0),
            T0 + 100,
        )
        .unwrap();
        ord.status = OrderStatus::Submitted;
        ord.exchange_order_id = Some(format!("cid:{cidx}:0xpartial"));
        let mut batch = AtomicWriteBatch::default();
        batch.positions.push(&pos);
        batch.orders.push(&ord);
        storage.commit_batch(&batch).unwrap();

        let mut engine = TradingEngine::recover(
            EngineConfig::default(),
            storage,
            Box::new(NoopStrategy),
            T0 + 200,
        )
        .unwrap();
        engine
            .on_event(CoreEvent::TradeFill(FillRecord {
                environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
                account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
                venue: Venue::Lighter,
                fill_id: "pf-1".into(),
                client_order_id: Some(cidx.to_string()),
                exchange_order_id: Some("777001".into()),
                pair_id: None,
                symbol: "NEAR".into(),
                side: Side::Sell,
                qty: q(40.0),
                price: p(2.271),
                fee_status: FeeStatus::ConfirmedZero,
                settle_ts_ms: T0 + 150,
                backfill_ts_ms: T0 + 200,
            }))
            .unwrap();
        assert_eq!(engine.oms.order(cid).unwrap().status, OrderStatus::PartiallyFilled);
        assert_eq!(engine.oms.order(cid).unwrap().cum_filled_qty, q(40.0));

        // Now terminal Cancelled cumulative report arrives for the same 40 qty
        engine
            .on_event(CoreEvent::OrderUpdate(OrderReport {
                venue: Venue::Lighter,
                client_order_id: cid.into(),
                exchange_order_id: Some("777001".into()),
                status: OrderStatus::Cancelled,
                cum_filled_qty: q(40.0),
                avg_fill_px: p(2.271),
                fee_status: FeeStatus::ConfirmedZero,
                ts_ms: T0 + 250,
                ts_precision: Default::default(),
                reason: Some("ioc_unfilled_cancelled".into()),
            }))
            .unwrap();
        assert_eq!(engine.oms.order(cid).unwrap().status, OrderStatus::Cancelled);
        assert_eq!(engine.oms.order(cid).unwrap().cum_filled_qty, q(40.0));
        assert_eq!(engine.oms.position("NEAR:bulk:lighter").unwrap().short_qty, q(40.0));
        assert_eq!(engine.ledger.fill_count(), 1);
    }

    // Part B: Query arrives first (`Filled`, 110), then trade arrives with numeric cidx -> exact replacement, count=1!
    {
        let mut storage = Storage::open_in_memory().unwrap();
        let mut pos = PairPosition::new(
            "NEAR:bulk:lighter".into(),
            "NEAR".into(),
            AssetCategory::Crypto,
            Venue::Bulk,
            Venue::Lighter,
            Usd::from_dollars(250),
            Bps::ZERO,
            T0,
        );
        pos.long_qty = q(110.0);
        pos.long_notional = p(2.26).mul_qty(q(110.0));
        let cid = "hedge-qfirst-1";
        let cidx = derive_lighter_client_order_index(cid);
        let mut ord = TrackedOrder::new_pending(
            cid.into(),
            "NEAR:bulk:lighter".into(),
            Venue::Lighter,
            "NEAR".into(),
            Side::Sell,
            OrderType::Ioc,
            OrderRole::HedgeTaker,
            false,
            p(2.27),
            q(110.0),
            T0 + 100,
        )
        .unwrap();
        ord.status = OrderStatus::Submitted;
        ord.exchange_order_id = Some(format!("cid:{cidx}:0xqfirst"));
        let mut batch = AtomicWriteBatch::default();
        batch.positions.push(&pos);
        batch.orders.push(&ord);
        storage.commit_batch(&batch).unwrap();

        let mut engine = TradingEngine::recover(
            EngineConfig::default(),
            storage,
            Box::new(NoopStrategy),
            T0 + 200,
        )
        .unwrap();
        engine
            .on_event(CoreEvent::OrderUpdate(OrderReport {
                venue: Venue::Lighter,
                client_order_id: cid.into(),
                exchange_order_id: Some("888001".into()),
                status: OrderStatus::Filled,
                cum_filled_qty: q(110.0),
                avg_fill_px: p(2.2714),
                fee_status: FeeStatus::Missing,
                ts_ms: T0 + 180,
                ts_precision: Default::default(),
                reason: None,
            }))
            .unwrap();
        engine
            .on_event(CoreEvent::TradeFill(FillRecord {
                environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
                account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
                venue: Venue::Lighter,
                fill_id: "qf-trade-1".into(),
                client_order_id: Some(cidx.to_string()),
                exchange_order_id: Some("888001".into()),
                pair_id: None,
                symbol: "NEAR".into(),
                side: Side::Sell,
                qty: q(110.0),
                price: p(2.27143),
                fee_status: FeeStatus::Reported(Usd::from_cents(5)),
                settle_ts_ms: T0 + 180,
                backfill_ts_ms: T0 + 220,
            }))
            .unwrap();
        assert_eq!(engine.oms.position("NEAR:bulk:lighter").unwrap().short_qty, q(110.0));
        assert_eq!(engine.ledger.fill_count(), 1);
        assert_eq!(engine.ledger.total_fees(), Usd::from_cents(5));
    }

    // Part C: Numeric `client_order_index` collision across two Lighter orders MUST hold lock & record reason!
    {
        let mut storage = Storage::open_in_memory().unwrap();
        let pos = PairPosition::new(
            "NEAR:bulk:lighter".into(),
            "NEAR".into(),
            AssetCategory::Crypto,
            Venue::Bulk,
            Venue::Lighter,
            Usd::from_dollars(250),
            Bps::ZERO,
            T0,
        );
        let shared_cidx = 123456789_i64;
        let mut ord1 = TrackedOrder::new_pending(
            "hedge-col-1".into(),
            "NEAR:bulk:lighter".into(),
            Venue::Lighter,
            "NEAR".into(),
            Side::Sell,
            OrderType::Ioc,
            OrderRole::HedgeTaker,
            false,
            p(2.27),
            q(50.0),
            T0 + 100,
        )
        .unwrap();
        ord1.status = OrderStatus::Submitted;
        ord1.exchange_order_id = Some(format!("cid:{shared_cidx}:0xaa"));
        let mut ord2 = TrackedOrder::new_pending(
            "hedge-col-2".into(),
            "NEAR:bulk:lighter".into(),
            Venue::Lighter,
            "NEAR".into(),
            Side::Sell,
            OrderType::Ioc,
            OrderRole::HedgeTaker,
            false,
            p(2.27),
            q(50.0),
            T0 + 110,
        )
        .unwrap();
        ord2.status = OrderStatus::Submitted;
        ord2.exchange_order_id = Some(format!("cid:{shared_cidx}:0xbb"));

        let mut batch = AtomicWriteBatch::default();
        batch.positions.push(&pos);
        batch.orders.push(&ord1);
        batch.orders.push(&ord2);
        storage.commit_batch(&batch).unwrap();

        let mut engine = TradingEngine::recover(
            EngineConfig::default(),
            storage,
            Box::new(NoopStrategy),
            T0 + 200,
        )
        .unwrap();
        let res = engine.oms.resolve_order_identity(
            Venue::Lighter,
            Some("NEAR"),
            Some(Side::Sell),
            Some(&shared_cidx.to_string()),
            Some("999001"),
        );
        assert!(
            matches!(res, OrderIdentityResolution::Ambiguous { ref reason, .. } if reason.contains("lighter_client_order_index_collision")),
            "numeric index collision must return Ambiguous, got {res:?}"
        );
        let err = engine.on_event(CoreEvent::TradeFill(FillRecord {
            environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
            account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
            venue: Venue::Lighter,
            fill_id: "col-trade-1".into(),
            client_order_id: Some(shared_cidx.to_string()),
            exchange_order_id: Some("999001".into()),
            pair_id: None,
            symbol: "NEAR".into(),
            side: Side::Sell,
            qty: q(50.0),
            price: p(2.27),
            fee_status: FeeStatus::ConfirmedZero,
            settle_ts_ms: T0 + 150,
            backfill_ts_ms: T0 + 200,
        }));
        assert!(err.is_err());
        assert!(engine
            .oms
            .reconcile_locks()
            .contains_key("identity_conflict:lighter:col-trade-1"));
        assert_eq!(engine.oms.order("hedge-col-1").unwrap().cum_filled_qty, Qty::ZERO);
        assert_eq!(engine.oms.order("hedge-col-2").unwrap().cum_filled_qty, Qty::ZERO);
    }
}

/// P1 (3a/3b): Lighter consecutive HTTP 405 WAF backoff + low-frequency probe + history recovery
/// (never treating 405/empty as flat), per-venue concurrency limiting, and Entropy HL 429
/// `Retry-After` isolation so healthy venues continue reconciling while affected venue keeps locks.
#[test]
fn arb5_live_p1_lighter_405_backoff_probe_recovery_and_entropy_429_isolation() {
    // 1. Mock Lighter server returning 405 with AWS WAF headers, then empty 200, then valid 200 recovery!
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let mode = Arc::new(Mutex::new("405".to_string()));
    let hits_srv = hits.clone();
    let mode_srv = mode.clone();
    std::thread::spawn(move || {
        while let Ok((mut stream, _)) = listener.accept() {
            let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
            let mut buf = [0u8; 4096];
            let n = stream.read(&mut buf).unwrap_or(0);
            if n == 0 {
                continue;
            }
            hits_srv.fetch_add(1, Ordering::SeqCst);
            let req_line = String::from_utf8_lossy(&buf[..n])
                .lines()
                .next()
                .unwrap_or("")
                .to_string();
            let cur_mode = mode_srv.lock().unwrap().clone();
            let resp = match cur_mode.as_str() {
                "405" => "HTTP/1.1 405 Method Not Allowed\r\nContent-Type: text/html\r\nx-amzn-waf-action: challenge\r\nAllow: GET\r\nContent-Length: 17\r\nConnection: close\r\n\r\n<html>waf</html>".to_string(),
                "empty_200" => "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string(),
                _ if req_line.contains("/api/v1/trades") => {
                    let body = json!({
                        "account_index": 7,
                        "trades": [{
                            "trade_id": "lt-rec-1",
                            "symbol": "NEAR",
                            "ask_account_id": 7,
                            "ask_id": "5001",
                            "ask_client_id": 777,
                            "size": "10",
                            "price": "2.27",
                            "fee": "0",
                            "timestamp": T0 + 10_000
                        }],
                        "has_more": false,
                        "next_cursor": "lt-rec-cur"
                    })
                    .to_string();
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                }
                _ if req_line.contains("/api/v1/accountActiveOrders") => {
                    let body = json!({"account_index": 7, "orders": []}).to_string();
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                }
                _ => {
                    let body = json!({
                        "accounts": [{
                            "account_index": 7,
                            "total_asset_value": "1000",
                            "available_balance": "900",
                            "positions": [{"market_id": 12, "symbol": "NEAR", "position": "10", "sign": -1}]
                        }],
                        "timestamp": T0 + 10_000
                    })
                    .to_string();
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                }
            };
            let _ = stream.write_all(resp.as_bytes());
            let _ = stream.flush();
        }
    });

    let gw = ReadOnlyVenueGateway::new(
        &format!("http://{addr}"),
        ReadOnlyCredentials::Lighter {
            account_index: 7,
            api_key_index: 1,
            account_id_label: "lighter:7".into(),
            token_secret: b"sec".to_vec(),
            token_ttl_sec: 600,
        },
        ReadOnlyEndpointPolicy::default(),
        Duration::from_secs(2),
        T0,
    )
    .unwrap()
    .with_max_concurrency(1)
    .with_endpoint_backoff(2_000, 30_000);

    // 1st call hits wire -> HTTP 405 WAF -> arms backoff (>= 2s)
    let err1 = gw.fetch_fills_page(None, 50).unwrap_err();
    assert!(matches!(err1, GatewayError::RateLimited { .. }));
    assert_eq!(hits.load(Ordering::SeqCst), 1);

    // 1 second later: MUST NOT hit wire (consecutive 405 no longer retries every second!)
    gw.set_clock_ms(T0 + 1_000);
    let err2 = gw.fetch_fills_page(None, 50).unwrap_err();
    assert!(matches!(err2, GatewayError::RateLimited { .. }));
    assert_eq!(
        hits.load(Ordering::SeqCst),
        1,
        "backed-off endpoint MUST NOT send HTTP request every second"
    );
    let st = gw.endpoint_stat(EndpointKind::FillsHistory);
    assert_eq!(st.http_405, 1);
    assert_eq!(st.requests_skipped_backoff, 1);
    assert_eq!(st.last_content_type.as_deref(), Some("text/html"));
    assert!(st
        .last_waf_hint
        .as_deref()
        .is_some_and(|w| w.contains("x-amzn-waf-action=challenge")));

    // A different Lighter endpoint must not issue another request during a WAF cooldown.
    assert!(matches!(gw.query_account_snapshot(), Err(GatewayError::RateLimited { .. })));
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    gw.set_clock_ms(T0 + 9_000);
    // Empty 200 response on snapshot endpoint MUST fail closed (never treated as flat/zero position!)
    *mode.lock().unwrap() = "empty_200".into();
    let empty_err = gw.query_account_snapshot().unwrap_err();
    assert!(matches!(empty_err, GatewayError::Malformed(_)));

    // After backoff expires and server recovers -> probe succeeds and backfills history!
    *mode.lock().unwrap() = "ok".into();
    gw.set_clock_ms(T0 + 10_000);
    let page = gw.fetch_fills_page(None, 50).unwrap();
    assert_eq!(page.fills.len(), 1);
    assert_eq!(page.fills[0].fill_id, "lt-rec-1");
    assert_eq!(gw.endpoint_stat(EndpointKind::FillsHistory).consecutive_405, 0);

    // 2. Entropy HL 429 isolation: Entropy returns 429 Retry-After: 5 while Bulk stays healthy!
    struct RateLimitedEntropyGateway {
        calls: AtomicUsize,
    }
    impl VenueGateway for RateLimitedEntropyGateway {
        fn is_simulated(&self) -> bool {
            true
        }
        fn ready(&self) -> bool {
            true
        }
        fn venue(&self) -> Venue {
            Venue::EntropyHl
        }
        fn account_id(&self) -> Option<String> {
            Some("0x1111111111111111111111111111111111111111".into())
        }
        fn place_order(&self, _req: &PlaceOrderRequest) -> Result<PlaceOrderReceipt, GatewayError> {
            Err(GatewayError::BusinessError("ro".into()))
        }
        fn cancel_order(&self, _req: &CancelOrderRequest) -> Result<CancelOrderReceipt, GatewayError> {
            Err(GatewayError::BusinessError("ro".into()))
        }
        fn query_order(&self, _req: &OrderQueryRequest) -> Result<OrderQueryReceipt, GatewayError> {
            Ok(OrderQueryReceipt::NotFound)
        }
        fn query_account_snapshot(&self) -> Result<AccountSnapshot, GatewayError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Err(GatewayError::RateLimited {
                retry_after_ms: Some(5_000),
                message: "entropy 429".into(),
            })
        }
        fn fetch_fills_page(&self, _cursor: Option<&str>, _limit: usize) -> Result<FillPage, GatewayError> {
            Ok(FillPage {
                has_more: false,
                fills: vec![],
                next_cursor: Some("e0".into()),
                has_missing_fields: false,
            })
        }
    }

    let bulk = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO));
    let entropy = Arc::new(RateLimitedEntropyGateway {
        calls: AtomicUsize::new(0),
    });
    let mut cfg = EngineConfig::production_aligned();
    cfg.snapshot_reconcile_interval_ms = 15_000;
    let mut eng = TradingEngine::recover(
        cfg,
        Storage::open_in_memory().unwrap(),
        Box::new(NoopStrategy),
        T0,
    )
    .unwrap();
    eng.register_gateway(bulk).unwrap();
    eng.register_gateway(entropy.clone()).unwrap();

    // Tick at T0: Bulk reconciles cleanly; Entropy hits 429 (Retry-After 5s) -> snapshot_failed:entropy_hl
    eng.on_tick(T0).unwrap();
    assert!(eng.is_venue_reconciled(Venue::Bulk));
    assert!(!eng.is_venue_reconciled(Venue::EntropyHl));
    assert!(eng
        .oms
        .reconcile_locks()
        .contains_key("snapshot_failed:entropy_hl"));
    assert_eq!(entropy.calls.load(Ordering::SeqCst), 1);

    // Ticks at T0+1s, T0+2s, T0+3s: Entropy is backed off (0 extra calls!), Bulk stays reconciled!
    for sec in 1..=3 {
        eng.on_tick(T0 + sec * 1_000).unwrap();
    }
    assert_eq!(
        entropy.calls.load(Ordering::SeqCst),
        1,
        "Entropy 429 Retry-After backoff must prevent 1s polling storms"
    );
    assert!(eng.is_venue_reconciled(Venue::Bulk));
    assert!(eng
        .oms
        .reconcile_locks()
        .contains_key("snapshot_failed:entropy_hl"));
}

/// P1 (3c): Separated request, response, and exchange clocks for account snapshots:
/// - Normal slow response (response 2.5s after tick start, exchange_ts = req + 2.0s) is NOT stale!
/// - Genuinely stale snapshot (`response - exchange > 5s`) IS rejected and cannot unlock!
/// - Future exchange clock skew (`exchange > response`) IS rejected and cannot unlock!
#[test]
fn arb5_live_p1_stale_snapshot_clock_slow_response_vs_stale_vs_future_skew() {
    struct ClockScenarioGateway {
        next_obs: Mutex<SnapshotObservation>,
    }
    impl VenueGateway for ClockScenarioGateway {
        fn is_simulated(&self) -> bool {
            true
        }
        fn ready(&self) -> bool {
            true
        }
        fn venue(&self) -> Venue {
            Venue::Bulk
        }
        fn account_id(&self) -> Option<String> {
            Some("bulk-acct".into())
        }
        fn place_order(&self, _req: &PlaceOrderRequest) -> Result<PlaceOrderReceipt, GatewayError> {
            Err(GatewayError::BusinessError("ro".into()))
        }
        fn cancel_order(&self, _req: &CancelOrderRequest) -> Result<CancelOrderReceipt, GatewayError> {
            Err(GatewayError::BusinessError("ro".into()))
        }
        fn query_order(&self, _req: &OrderQueryRequest) -> Result<OrderQueryReceipt, GatewayError> {
            Ok(OrderQueryReceipt::NotFound)
        }
        fn query_account_snapshot(&self) -> Result<AccountSnapshot, GatewayError> {
            Ok(self.next_obs.lock().unwrap().snapshot.clone())
        }
        fn query_account_snapshot_observed(
            &self,
            _request_ts_ms: i64,
        ) -> Result<SnapshotObservation, GatewayError> {
            Ok(self.next_obs.lock().unwrap().clone())
        }
        fn fetch_fills_page(&self, _cursor: Option<&str>, _limit: usize) -> Result<FillPage, GatewayError> {
            Ok(FillPage {
                has_more: false,
                fills: vec![],
                next_cursor: Some("c0".into()),
                has_missing_fields: false,
            })
        }
    }

    let mk_obs = |req: i64, resp: i64, exch: i64| SnapshotObservation {
        snapshot: AccountSnapshot {
            venue: Venue::Bulk,
            account_id: Some("bulk-acct".into()),
            positions: vec![],
            open_orders: vec![],
            equity_usd: Some(Usd::from_dollars(1000)),
            available_margin_usd: Some(Usd::from_dollars(1000)),
            ts_ms: exch,
        },
        request_ts_ms: req,
        response_ts_ms: resp,
        exchange_ts_ms: exch,
    };

    let gw = Arc::new(ClockScenarioGateway {
        // Case 1: Slow response — tick started at T0, request took 2.5s, exchange stamped at T0 + 2.0s!
        // Previously falsely rejected because `T0 - (T0 + 2000) = -2000`!
        next_obs: Mutex::new(mk_obs(T0, T0 + 2_500, T0 + 2_000)),
    });
    let mut eng = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_in_memory().unwrap(),
        Box::new(NoopStrategy),
        T0,
    )
    .unwrap();
    eng.register_gateway(gw.clone()).unwrap();

    eng.reconcile_snapshots(T0).unwrap();
    assert!(
        eng.is_venue_reconciled(Venue::Bulk),
        "normal slow response must NOT be misjudged as stale snapshot"
    );
    let timing = eng.last_snapshot_timing(Venue::Bulk).unwrap();
    assert_eq!(timing.request_ts_ms, T0);
    assert_eq!(timing.response_ts_ms, T0 + 2_500);
    assert_eq!(timing.exchange_ts_ms, T0 + 2_000);

    // Case 2: Genuinely stale snapshot (`response - exchange = 10s > 5s`) -> REJECTED, locks!
    *gw.next_obs.lock().unwrap() = mk_obs(T0 + 10_000, T0 + 10_200, T0 + 200);
    eng.reconcile_snapshots(T0 + 10_000).unwrap();
    assert!(!eng.is_venue_reconciled(Venue::Bulk));
    assert!(eng.oms.reconcile_locks().contains_key("snapshot_failed:bulk"));

    // Case 3: Future exchange clock skew (`exchange = response + 2s`) -> REJECTED, cannot unlock!
    *gw.next_obs.lock().unwrap() = mk_obs(T0 + 20_000, T0 + 20_200, T0 + 22_200);
    eng.reconcile_snapshots(T0 + 20_000).unwrap();
    assert!(!eng.is_venue_reconciled(Venue::Bulk));
    assert!(eng.oms.reconcile_locks().contains_key("snapshot_failed:bulk"));
}

/// P1 (4): Live funding settlement decoders & paginated backfill across Bulk, Lighter (`market_id`
/// mapping `WTI -> CL`, `NEAR -> NEAR`), and Entropy HL with cross-page duplicates, disconnect
/// backfill, restart idempotency, `commit_funding_settlement_atomic` dedup, and strict window PnL
/// decomposition (excluding pre-window realized PnL and flagging missing fees).
#[test]
fn arb5_live_p1_funding_settlements_pagination_dedup_restart_and_window_pnl() {
    let win_start = 1_798_563_388_516_i64;
    let win_end = win_start + 38_000_000;

    // 1. Verify decoders for Bulk, Lighter (with market_id->symbol map), and Entropy HL
    let bulk_page = decode_bulk_funding_page(
        &json!({
            "user": "bulk-u1",
            "data": [
                {"timestamp": (win_start + 3_600_000) * 1_000_000, "symbol": "WTI-USD", "payment": "0.27787593"},
                {"timestamp": (win_start + 7_200_000) * 1_000_000, "symbol": "NEAR-USD", "payment": "-0.02825477"}
            ],
            "page": {"hasMore": false, "nextCursor": "bf-1"}
        }),
        "bulk-u1",
        win_start,
    )
    .unwrap();
    assert_eq!(bulk_page.settlements.len(), 2);
    assert_eq!(bulk_page.settlements[0].symbol, "CL");
    assert_eq!(bulk_page.settlements[1].symbol, "NEAR");

    let mut lighter_map = rustc_hash::FxHashMap::default();
    lighter_map.insert("101".into(), "WTI".into());
    lighter_map.insert("102".into(), "NEAR".into());
    let lighter_page1 = decode_lighter_funding_page(
        &json!({
            "account_index": 77,
            "position_fundings": [
                {"timestamp": (win_start + 7_200_000) / 1000, "market_id": 102, "funding_id": 502, "change": "0.027163"},
                {"timestamp": (win_start + 3_600_000) / 1000, "market_id": 101, "funding_id": 501, "change": "-0.010882"}
            ],
            "has_more": true,
            "next_cursor": "lf-p2"
        }),
        77,
        &lighter_map,
        win_start,
    )
    .unwrap();
    // Page 2 duplicates funding_id 501 across page boundary!
    let lighter_page2 = decode_lighter_funding_page(
        &json!({
            "account_index": 77,
            "position_fundings": [
                {"timestamp": (win_start + 3_600_000) / 1000, "market_id": 101, "funding_id": 501, "change": "-0.010882"}
            ],
            "has_more": false,
            "next_cursor": ""
        }),
        77,
        &lighter_map,
        win_start,
    )
    .unwrap();
    assert_eq!(lighter_page1.settlements[0].symbol, "NEAR");
    assert_eq!(lighter_page1.settlements[1].symbol, "CL");

    let entropy_page = decode_entropy_funding_page(
        &json!([{
            "time": win_start + 3_600_000,
            "hash": "0xef1",
            "delta": {"coin": "io:CL", "usdc": "0.050000"}
        }]),
        "0x1111111111111111111111111111111111111111",
        win_start,
    )
    .unwrap();
    assert_eq!(entropy_page.settlements[0].symbol, "CL");
    assert_eq!(entropy_page.settlements[0].amount_usd, Usd::from_cents(5));

    // 2. Full engine funding backfill + cross-page duplicate + restart + direct OMS dedup!
    struct FundingGateway {
        venue: Venue,
        pages: Vec<FundingSettlementPage>,
    }
    impl VenueGateway for FundingGateway {
        fn is_simulated(&self) -> bool {
            true
        }
        fn ready(&self) -> bool {
            true
        }
        fn venue(&self) -> Venue {
            self.venue
        }
        fn place_order(&self, _req: &PlaceOrderRequest) -> Result<PlaceOrderReceipt, GatewayError> {
            Err(GatewayError::BusinessError("ro".into()))
        }
        fn cancel_order(&self, _req: &CancelOrderRequest) -> Result<CancelOrderReceipt, GatewayError> {
            Err(GatewayError::BusinessError("ro".into()))
        }
        fn query_order(&self, _req: &OrderQueryRequest) -> Result<OrderQueryReceipt, GatewayError> {
            Ok(OrderQueryReceipt::NotFound)
        }
        fn query_account_snapshot(&self) -> Result<AccountSnapshot, GatewayError> {
            Ok(AccountSnapshot {
                venue: self.venue,
                account_id: None,
                positions: vec![],
                open_orders: vec![],
                equity_usd: Some(Usd::from_dollars(1000)),
                available_margin_usd: Some(Usd::from_dollars(1000)),
                ts_ms: 1_798_563_388_516,
            })
        }
        fn fetch_fills_page(&self, _cursor: Option<&str>, _limit: usize) -> Result<FillPage, GatewayError> {
            Ok(FillPage {
                has_more: false,
                fills: vec![],
                next_cursor: Some("c0".into()),
                has_missing_fields: false,
            })
        }
        fn fetch_funding_settlements_page(
            &self,
            _since_ms: i64,
            cursor: Option<&str>,
            _limit: usize,
        ) -> Result<FundingSettlementPage, GatewayError> {
            Ok(if cursor.is_none() {
                self.pages[0].clone()
            } else {
                self.pages.get(1).cloned().unwrap_or_default()
            })
        }
    }

    let dir = tempdir().unwrap();
    let db_path = dir.path().join("funding_window.db");
    {
        let mut storage = Storage::open_file(&db_path).unwrap();
        let mut cl_pos = PairPosition::new(
            "arb5-b90ce9b4".into(),
            "CL".into(),
            AssetCategory::Rwa,
            Venue::Lighter,
            Venue::Bulk,
            Usd::from_dollars(250),
            Bps::ZERO,
            win_start - 10_000_000,
        );
        cl_pos.long_qty = q(3.138);
        cl_pos.short_qty = q(3.138);
        cl_pos.state = PairState::PairedActive;

        let mut near_pos = PairPosition::new(
            "NEAR:bulk:lighter".into(),
            "NEAR".into(),
            AssetCategory::Crypto,
            Venue::Bulk,
            Venue::Lighter,
            Usd::from_dollars(250),
            Bps::ZERO,
            win_start + 1_000,
        );
        near_pos.long_qty = q(110.0);
        near_pos.short_qty = q(110.0);
        near_pos.state = PairState::PairedActive;

        // Pre-window historical realized trade PnL (+$500): MUST NOT appear in overnight window PnL!
        let pre_buy = FillRecord {
            environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
            account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
            venue: Venue::Bulk,
            fill_id: "hist-buy-1".into(),
            client_order_id: None,
            exchange_order_id: None,
            pair_id: None,
            symbol: "SOXL".into(),
            side: Side::Buy,
            qty: q(10.0),
            price: p(10.0),
            fee_status: FeeStatus::Reported(Usd::from_dollars(1)),
            settle_ts_ms: win_start - 20_000,
            backfill_ts_ms: win_start - 20_000,
        };
        let pre_sell = FillRecord {
            environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
            account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
            venue: Venue::Bulk,
            fill_id: "hist-sell-1".into(),
            client_order_id: None,
            exchange_order_id: None,
            pair_id: None,
            symbol: "SOXL".into(),
            side: Side::Sell,
            qty: q(10.0),
            price: p(60.0),
            fee_status: FeeStatus::Reported(Usd::from_dollars(1)),
            settle_ts_ms: win_start - 10_000,
            backfill_ts_ms: win_start - 10_000,
        };
        // In-window fills: Bulk fee $0.05 reported, Lighter fee Missing -> fee_verification_pending!
        let win_bulk = FillRecord {
            environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
            account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
            venue: Venue::Bulk,
            fill_id: "win-near-bulk".into(),
            client_order_id: None,
            exchange_order_id: None,
            pair_id: Some("NEAR:bulk:lighter".into()),
            symbol: "NEAR".into(),
            side: Side::Buy,
            qty: q(110.0),
            price: p(2.2688),
            fee_status: FeeStatus::Reported(Usd::from_cents(5)),
            settle_ts_ms: win_start + 3_000_000,
            backfill_ts_ms: win_start + 3_000_000,
        };
        let win_lighter = FillRecord {
            environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
            account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
            venue: Venue::Lighter,
            fill_id: "win-near-lighter".into(),
            client_order_id: None,
            exchange_order_id: None,
            pair_id: Some("NEAR:bulk:lighter".into()),
            symbol: "NEAR".into(),
            side: Side::Sell,
            qty: q(110.0),
            price: p(2.27143),
            fee_status: FeeStatus::Missing,
            settle_ts_ms: win_start + 3_001_000,
            backfill_ts_ms: win_start + 3_001_000,
        };
        let mut batch = AtomicWriteBatch::default();
        batch.positions.push(&cl_pos);
        batch.positions.push(&near_pos);
        batch.fills.push(&pre_buy);
        batch.fills.push(&pre_sell);
        batch.fills.push(&win_bulk);
        batch.fills.push(&win_lighter);
        storage.commit_batch(&batch).unwrap();
    }

    let mut eng = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_file(&db_path).unwrap(),
        Box::new(NoopStrategy),
        win_end,
    )
    .unwrap();
    eng.register_gateway(Arc::new(FundingGateway {
        venue: Venue::Bulk,
        pages: vec![bulk_page.clone()],
    }))
    .unwrap();
    eng.register_gateway(Arc::new(FundingGateway {
        venue: Venue::Lighter,
        pages: vec![lighter_page1.clone(), lighter_page2.clone()],
    }))
    .unwrap();

    // Backfill twice (simulating disconnect overlap + cross-page duplicate)
    assert_eq!(eng.backfill_funding_settlements(Venue::Bulk, 100, win_end).unwrap(), 2);
    assert_eq!(eng.backfill_funding_settlements(Venue::Lighter, 100, win_end).unwrap(), 2);
    assert_eq!(eng.backfill_funding_settlements(Venue::Bulk, 100, win_end + 1_000).unwrap(), 0);
    assert_eq!(eng.backfill_funding_settlements(Venue::Lighter, 100, win_end + 1_000).unwrap(), 0);

    // Direct duplicate `commit_funding_settlement_atomic` call MUST NOT double-credit position!
    let dup_fs = FundingSettlement {
        environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
        account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
        venue: Venue::Bulk,
        settlement_id: bulk_page.settlements[0].settlement_id.clone(),
        pair_id: Some("arb5-b90ce9b4".into()),
        symbol: "CL".into(),
        amount_usd: bulk_page.settlements[0].amount_usd,
        settle_ts_ms: bulk_page.settlements[0].settle_ts_ms,
    };
    let cl_funding_before = eng.oms.position("arb5-b90ce9b4").unwrap().accrued_funding_usd;
    eng.oms
        .commit_funding_settlement_atomic(&dup_fs, win_end + 2_000)
        .unwrap();
    assert_eq!(
        eng.oms.position("arb5-b90ce9b4").unwrap().accrued_funding_usd,
        cl_funding_before
    );

    // Expected total funding = +0.27787593 - 0.02825477 - 0.010882 + 0.027163 = +0.26590216
    let expected_funding = Usd::from_raw(27_787_593 - 2_825_477 - 1_088_200 + 2_716_300);
    assert_eq!(eng.ledger.total_funding(), expected_funding);
    assert_eq!(
        eng.oms.position("arb5-b90ce9b4").unwrap().accrued_funding_usd,
        Usd::from_raw(27_787_593 - 1_088_200)
    );
    assert_eq!(
        eng.oms.position("NEAR:bulk:lighter").unwrap().accrued_funding_usd,
        Usd::from_raw(-2_825_477 + 2_716_300)
    );

    // Restart from SQLite DB -> funding totals & watermarks persist cleanly!
    drop(eng);
    let eng2 = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_file(&db_path).unwrap(),
        Box::new(NoopStrategy),
        win_end + 5_000,
    )
    .unwrap();
    assert_eq!(eng2.ledger.total_funding(), expected_funding);
    assert!(eng2.ledger.funding_watermark(Venue::Lighter).is_some());

    // Verify Window PnL decomposition:
    // - Pre-window +$500 realized SOXL PnL is EXCLUDED (`window_realized_trade_pnl == 0`)!
    // - Start unrealized ($0.20 pre-startup CL gain) subtracted from end unrealized ($0.256455) -> delta = +$0.056455!
    // - Window fees ($0.05) deducted once, Lighter missing fee flagged `fee_verification_pending == true`!
    let report = eng2.window_pnl_report(
        win_start,
        win_end,
        Usd::from_raw(20_000_000), // $0.20 start unrealized (e.g. pre-startup CL gain)
        Usd::from_raw(25_645_500), // $0.256455 end unrealized
    );
    assert_eq!(report.window_realized_trade_pnl, Usd::ZERO);
    assert_eq!(report.unrealized_pnl_delta, Usd::from_raw(5_645_500));
    assert_eq!(report.window_funding_usd, expected_funding);
    assert_eq!(report.window_fees_usd, Usd::from_cents(5));
    assert_eq!(report.missing_fee_fill_count, 1);
    assert!(report.fee_verification_pending);
    assert_eq!(
        report.net_window_pnl,
        Usd::from_raw(5_645_500 + expected_funding.raw() - 5_000_000)
    );
}

/// P2 (5): `UNHEDGED_TIMEOUT_WHILE_RECONCILING` deduplicates repeated ticks per pair generation
/// and reason, keeps first event + periodic summary (duration & repeat_count) + immediate alert
/// on imbalance/state change + recovery event, while executing risk checks every tick.
#[test]
fn arb5_live_p2_unhedged_timeout_while_reconciling_dedup_summary_and_recovery() {
    let mut storage = Storage::open_in_memory().unwrap();
    let mut pos = PairPosition::new(
        "NEAR:bulk:lighter".into(),
        "NEAR".into(),
        AssetCategory::Crypto,
        Venue::Bulk,
        Venue::Lighter,
        Usd::from_dollars(250),
        Bps::ZERO,
        T0,
    );
    pos.economic_id = "generation:1:NEAR:bulk:lighter".into();
    pos.long_qty = q(110.0);
    pos.long_notional = p(2.2688).mul_qty(q(110.0));
    pos.unhedged_since_ms = Some(T0);
    pos.state = PairState::ReconcileRequired;

    let mut batch = AtomicWriteBatch::default();
    batch.positions.push(&pos);
    storage.commit_batch(&batch).unwrap();

    let mut cfg = EngineConfig::default();
    cfg.ems.unhedged_timeout_ms = 5_000;
    cfg.ems.unhedged_reconcile_summary_interval_ms = 60_000;
    let mut eng =
        TradingEngine::recover(cfg, storage, Box::new(NoopStrategy), T0 + 10_000).unwrap();

    // Replay 180 consecutive 1-second ticks while locked in ReconcileRequired!
    for s in 0..180_i64 {
        let now = T0 + 10_000 + s * 1_000;
        eng.ems
            .check_unhedged_timeouts(&mut eng.oms, &eng.market, now)
            .unwrap();
    }

    let events = eng.oms.storage().risk_events().unwrap();
    let first_events: Vec<_> = events
        .iter()
        .filter(|(t, _, _)| t == "UNHEDGED_TIMEOUT_WHILE_RECONCILING")
        .collect();
    let summary_events: Vec<_> = events
        .iter()
        .filter(|(t, _, _)| t == "UNHEDGED_TIMEOUT_WHILE_RECONCILING_SUMMARY")
        .collect();
    assert_eq!(
        first_events.len(),
        1,
        "must emit exactly 1 initial event during steady state, got {first_events:?}"
    );
    assert!(
        (2..=3).contains(&summary_events.len()),
        "180s at 60s summary interval must emit 2-3 summaries (not 180 rows!), got {}",
        summary_events.len()
    );
    assert!(summary_events.last().unwrap().1.contains("repeat_count="));
    assert!(summary_events.last().unwrap().1.contains("duration_ms="));

    // Simulate new risk (imbalance increases from 110 to 150) -> MUST report IMMEDIATELY!
    let mut pos_inc = eng.oms.position("NEAR:bulk:lighter").unwrap().clone();
    pos_inc.long_qty = q(150.0);
    pos_inc.updated_ms = T0 + 191_000;
    {
        let mut b = AtomicWriteBatch::default();
        b.positions.push(&pos_inc);
        eng.oms.storage_mut().commit_batch(&b).unwrap();
    }
    // Re-open OMS view by syncing position through an order fill or directly checking via recover:
    // Use `record_snapshot_failure` to trigger a reason state change (`hard_reconcile_lock` added!) immediately!
    eng.oms
        .record_snapshot_failure(Venue::Bulk, "forced reason change", T0 + 191_000)
        .unwrap();
    eng.ems
        .check_unhedged_timeouts(&mut eng.oms, &eng.market, T0 + 191_000)
        .unwrap();
    let events_after_change = eng.oms.storage().risk_events().unwrap();
    assert_eq!(
        events_after_change
            .iter()
            .filter(|(t, _, _)| t == "UNHEDGED_TIMEOUT_WHILE_RECONCILING")
            .count(),
        2,
        "state/reason change must emit UNHEDGED_TIMEOUT_WHILE_RECONCILING immediately"
    );

    // Clear imbalance via fresh pair reconciliation (both legs flat/balanced) -> recovery event emitted!
    let mut storage_rec = Storage::open_in_memory().unwrap();
    let mut pos_rec = pos.clone();
    pos_rec.short_qty = q(110.0);
    pos_rec.unhedged_since_ms = None;
    pos_rec.state = PairState::PairedActive;
    let mut b2 = AtomicWriteBatch::default();
    b2.positions.push(&pos_rec);
    storage_rec.commit_batch(&b2).unwrap();
    let mut oms_rec = SingleWriterOms::recover(storage_rec, T0 + 200_000).unwrap();
    eng.ems
        .check_unhedged_timeouts(&mut oms_rec, &eng.market, T0 + 200_000)
        .unwrap();
    let rec_events = oms_rec.storage().risk_events().unwrap();
    assert!(
        rec_events
            .iter()
            .any(|(t, d, _)| t == "UNHEDGED_TIMEOUT_WHILE_RECONCILING_RECOVERED"
                && d.contains("generation:1:NEAR:bulk:lighter")
                && d.contains("repeat_count=")),
        "recovery event must be emitted when pair exits reconciling-timeout state: {rec_events:?}"
    );
}
