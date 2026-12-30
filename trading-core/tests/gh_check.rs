//! Permanent Security Regression Suite Incorporating ALL 10 Independent Review Probes
//! (`worker29b6gh/tests/gh_check.rs`) With Strict Safety Assertions + Targeted Sub-Case Coverage.
//!
//! Covers all 7 defect probes (now asserting fixed, fail-closed safety invariants) AND preserves
//! all 3 control probes (`paired`, `blank`, `page`) at full assertion strength, plus additional
//! regressions for reconnect reconcile barriers, Go bad-book recovery, trade-level VWAP cost
//! reconciliation, crash/restart same-valuation-set stop-loss, and Lighter capability overrides.

use smallvec::smallvec;
use std::sync::Arc;
use tempfile::tempdir;
use trading_core::engine::{EngineConfig, TradingEngine};
use trading_core::fixed::{Bps, Price, Qty, Rate, SignedQty, Usd};
use trading_core::market::{BookUnavailableReason, MarketConfig, MarketState};
use trading_core::model::{
    AssetCategory, BookLevel, BookSnapshot, CoreEvent, FeeStatus, FillRecord, FundingSettlement,
    FundingSnapshot, OrderReport, OrderRole, OrderStatus, OrderType, OrderUpdateAnomaly,
    PairExecutionMode, Side, StrategyIntent, TrackedOrder, Venue, VenueAccountCapability,
    VenueGateway,
};
use trading_core::oms::{PairPosition, PairState, SingleWriterOms};
use trading_core::risk::{RiskConfig, RiskDecision, RiskManager};
use trading_core::sim::{CancelFault, SimExchange};
use trading_core::storage::Storage;
use trading_core::strategies::{EvidenceStatus, Strategy, StrategyContext, StrategyMetadata};

const T: i64 = 1_700_000_000_000;

fn q(x: f64) -> Qty {
    Qty::from_f64_lossy(x).unwrap()
}

fn p(x: f64) -> Price {
    Price::from_f64_lossy(x).unwrap()
}

struct NoopStrategy;
impl Strategy for NoopStrategy {
    fn metadata(&self) -> StrategyMetadata {
        StrategyMetadata {
            id: "noop_test",
            version: "1.0.0",
            evidence_status: EvidenceStatus::ReferenceExample,
            edge_hypothesis: "test harness",
            min_live_trades_required: 50,
            evidence_bundle: None,
        }
    }
    fn on_tick(&mut self, _ctx: &StrategyContext<'_>, _out: &mut Vec<StrategyIntent>) {}
}

struct Demo;
impl Strategy for Demo {
    fn metadata(&self) -> StrategyMetadata {
        NoopStrategy.metadata()
    }
    fn on_tick(&mut self, c: &StrategyContext<'_>, v: &mut Vec<StrategyIntent>) {
        if c.oms.positions().is_empty() {
            v.push(open_sol_intent("p", 1.0));
        }
    }
}

fn open_sol_intent(pair_id: &str, qty: f64) -> StrategyIntent {
    StrategyIntent::OpenPair {
        pair_id: pair_id.into(),
        symbol: "SOL".into(),
        category: AssetCategory::Crypto,
        long_venue: Venue::Bulk,
        short_venue: Venue::Lighter,
        maker_venue: Venue::Bulk,
        maker_side: Side::Buy,
        taker_venue: Venue::Lighter,
        taker_side: Side::Sell,
        mode: PairExecutionMode::MakerTaker,
        qty: q(qty),
        maker_limit_px: p(184.98),
        taker_limit_px: p(184.90),
        target_notional: Usd::from_f64_lossy(qty * 185.0).unwrap(),
        entry_basis_bps: Bps::ZERO,
        reason: "probe_open".into(),
    }
}

fn seed_books_and_funding(
    engine: &mut TradingEngine,
    ex_a: &SimExchange,
    ex_b: &SimExchange,
    sym: &str,
    mid: f64,
    ts_ms: i64,
    seq: u64,
) {
    let bid = p(mid - 0.02);
    let ask = p(mid + 0.02);
    for ex in [ex_a, ex_b] {
        ex.set_book(sym, bid, ask, Qty::from_int(500).unwrap());
    }
    for v in [Venue::Bulk, Venue::Lighter] {
        engine
            .on_event(CoreEvent::Funding(FundingSnapshot {
                venue: v,
                symbol: sym.into(),
                category: AssetCategory::Crypto,
                rate_1h: Rate::ZERO,
                mark_px: p(mid),
                index_px: p(mid),
                tick_size: p(0.01),
                step_size: q(0.1),
                min_qty: q(0.1),
                min_notional: Usd::from_dollars(10),
                recv_ms: ts_ms,
                seq,
            }))
            .unwrap();
        engine
            .on_event(CoreEvent::Book(BookSnapshot {
                venue: v,
                symbol: sym.into(),
                bids: smallvec![BookLevel {
                    price: bid,
                    qty: Qty::from_int(500).unwrap()
                }],
                asks: smallvec![BookLevel {
                    price: ask,
                    qty: Qty::from_int(500).unwrap()
                }],
                recv_ms: ts_ms,
                seq,
            }))
            .unwrap();
    }
}

#[allow(clippy::too_many_arguments)]
fn mk_fill(
    venue: Venue,
    fill_id: &str,
    side: Side,
    qty: f64,
    px: f64,
    fee: FeeStatus,
    settle_ts: i64,
    backfill_ts: i64,
) -> FillRecord {
    FillRecord {
        environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
        account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
        venue,
        fill_id: fill_id.into(),
        client_order_id: Some("cid-1".into()),
        exchange_order_id: Some("oid-1".into()),
        pair_id: Some("pair-1".into()),
        symbol: "CL".into(),
        side,
        qty: q(qty),
        price: p(px),
        fee_status: fee,
        settle_ts_ms: settle_ts,
        backfill_ts_ms: backfill_ts,
    }
}

fn fill() -> FillRecord {
    mk_fill(
        Venue::Bulk,
        "f",
        Side::Buy,
        1.0,
        100.0,
        FeeStatus::Reported(Usd::from_cents(15)),
        T,
        T,
    )
}

fn fs() -> FundingSettlement {
    FundingSettlement {
        environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
        account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
        venue: Venue::Bulk,
        settlement_id: "X".into(),
        pair_id: Some("p".into()),
        symbol: "SOL".into(),
        amount_usd: Usd::from_dollars(-200),
        settle_ts_ms: T + 1,
    }
}

fn attach(e: &mut TradingEngine, a: &SimExchange, b: &SimExchange) {
    e.register_gateway(Arc::new(a.clone())).unwrap();
    e.register_gateway(Arc::new(b.clone())).unwrap();
    seed_books_and_funding(e, a, b, "SOL", 185.0, T, 1);
}

fn setup(s: Storage) -> (TradingEngine, SimExchange, SimExchange) {
    let mut e = TradingEngine::recover(EngineConfig::default(), s, Box::new(Demo), T).unwrap();
    let a = SimExchange::new(Venue::Bulk, Bps::from_int(1), Bps::from_int(3));
    let b = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    attach(&mut e, &a, &b);
    (e, a, b)
}

/// Probe 1 (P0 FIXED): External position drift on hedge venue MUST be detected before hedging,
/// lock `AccountPositionMismatch` immediately, NEVER double-sell to -0.8, and preserve reduce_only close.
#[test]
fn drift() {
    let (mut e, a, b) = setup(Storage::open_in_memory().unwrap());
    e.on_tick(T).unwrap();
    let cid = a.placed_requests()[0].client_order_id.clone();
    a.trigger_fill(&cid, q(0.4), p(184.98), true);
    let f = a.fetch_fills_page(None, 1).unwrap().fills.remove(0);
    b.set_position("SOL", -q(0.4).to_signed());
    e.on_event(CoreEvent::TradeFill(f)).unwrap();
    assert_eq!(
        b.position("SOL"),
        -q(0.4).to_signed(),
        "pre-hedge account verification MUST prevent double-selling to -0.8"
    );
    assert!(
        b.placed_requests().is_empty(),
        "zero duplicate hedge orders may be sent on mismatched hedge venue"
    );
    assert!(
        e.oms.has_hard_reconcile_locks(),
        "account position mismatch MUST lock reconcile immediately"
    );
    // Protective reduce_only close MUST remain available even while hard reconcile lock is active!
    e.ems
        .execute_close_pair(
            &mut e.oms,
            &e.market,
            "p",
            true,
            "protective_close".into(),
            T + 2,
        )
        .unwrap();
    assert_eq!(a.position("SOL"), SignedQty::ZERO);
}

/// Probe 2 (P0 FIXED): After restart, before first tick, startup reconciliation barrier MUST block
/// automated new-risk hedging until trusted reconciliation completes, and mismatch locks immediately on reconcile.
#[test]
fn restart_drift() {
    let dir = tempdir().unwrap();
    let db = dir.path().join("r.db");
    let (mut e, a, b) = setup(Storage::open_file(&db).unwrap());
    e.on_tick(T).unwrap();
    let cid = a.placed_requests()[0].client_order_id.clone();
    drop(e);
    a.trigger_fill(&cid, q(0.4), p(184.98), true);
    let f = a.fetch_fills_page(None, 1).unwrap().fills.remove(0);
    b.set_position("SOL", -q(0.4).to_signed());
    let (mut e, _, _) = setup(Storage::open_file(&db).unwrap());
    attach(&mut e, &a, &b);
    assert!(
        e.has_reconcile_barrier(),
        "restarted engine with persisted state MUST activate startup reconcile barrier"
    );
    e.on_event(CoreEvent::TradeFill(f)).unwrap();
    assert_eq!(
        b.position("SOL"),
        -q(0.4).to_signed(),
        "pre-first-tick TradeFill after restart MUST NOT auto-hedge before reconciliation"
    );
    assert!(b.placed_requests().is_empty());
    // Explicit reconcile (or first tick) detects mismatch and keeps hedge blocked while locking OMS:
    e.reconcile_snapshots(T + 1).unwrap();
    assert!(e.oms.has_hard_reconcile_locks());
    e.on_tick(T + 2).unwrap();
    assert_eq!(b.position("SOL"), -q(0.4).to_signed());
    assert!(b.placed_requests().is_empty());
}

/// Probe 3 (P1 FIXED): Positive VWAP rounding boundary (`1000@100 -> 1000.1@100.01`, Buy limit 101)
/// MUST NOT derive an out-of-limit 200.01 execution price; quantity is booked cleanly and exact
/// individual trade observations idempotently reconcile cost without altering quantity.
#[test]
fn vwap() {
    let mut ord = TrackedOrder::new_pending(
        "cid".into(),
        "p".into(),
        Venue::Bulk,
        "SOL".into(),
        Side::Buy,
        OrderType::Alo,
        OrderRole::EntryMaker,
        false,
        p(101.),
        q(1001.),
        T,
    )
    .unwrap();
    let r1 = ord.apply_report(&OrderReport {
        venue: Venue::Bulk,
        client_order_id: "cid".into(),
        exchange_order_id: None,
        status: OrderStatus::PartiallyFilled,
        cum_filled_qty: q(1000.),
        avg_fill_px: p(100.),
        fee_status: FeeStatus::ConfirmedZero,
        ts_ms: T,
        ts_precision: Default::default(),
        reason: None,
    });
    assert_eq!(r1.delta_fill_qty, q(1000.));
    assert_eq!(r1.delta_fill_px, p(100.));
    assert!(r1.anomalies.is_empty());

    let r2 = ord.apply_report(&OrderReport {
        venue: Venue::Bulk,
        client_order_id: "cid".into(),
        exchange_order_id: None,
        status: OrderStatus::PartiallyFilled,
        cum_filled_qty: q(1000.1),
        avg_fill_px: p(100.01),
        fee_status: FeeStatus::ConfirmedZero,
        ts_ms: T + 1,
        ts_precision: Default::default(),
        reason: None,
    });
    assert_eq!(r2.delta_fill_qty, q(0.1));
    assert!(
        r2.delta_fill_px <= p(101.),
        "Buy fill price MUST respect directional limit 101.00, got {}",
        r2.delta_fill_px
    );
    assert_eq!(r2.delta_fill_px, p(100.01));
    assert!(r2.anomalies.is_empty());
    assert!(ord.cost_estimated);

    // Individual trade confirmations idempotently reconcile exact cost without changing cum_filled_qty:
    ord.trade_observations = vec![
        mk_fill(
            Venue::Bulk,
            "t1",
            Side::Buy,
            1000.0,
            100.0049,
            FeeStatus::ConfirmedZero,
            T,
            T,
        ),
        mk_fill(
            Venue::Bulk,
            "t2",
            Side::Buy,
            0.1,
            100.20,
            FeeStatus::ConfirmedZero,
            T + 1,
            T + 1,
        ),
    ];
    let adj1 = ord.reconcile_confirmed_trade_cost();
    assert!(adj1.is_some());
    assert!(!ord.cost_estimated);
    assert_eq!(ord.cum_filled_qty, q(1000.1));
    let exact_notional = p(100.0049).mul_qty(q(1000.0)) + p(100.20).mul_qty(q(0.1));
    assert_eq!(ord.cum_filled_notional, exact_notional);
    // Second call is strictly idempotent (zero drift!):
    assert_eq!(ord.reconcile_confirmed_trade_cost(), None);
    assert_eq!(ord.cum_filled_notional, exact_notional);

    // Meanwhile, genuinely out-of-limit average price (Buy limit 101, avg 150) is STILL rejected!
    let bad = ord.apply_report(&OrderReport {
        venue: Venue::Bulk,
        client_order_id: "cid".into(),
        exchange_order_id: None,
        status: OrderStatus::Filled,
        cum_filled_qty: q(1001.),
        avg_fill_px: p(150.),
        fee_status: FeeStatus::ConfirmedZero,
        ts_ms: T + 2,
        ts_precision: Default::default(),
        reason: None,
    });
    assert_eq!(bad.delta_fill_qty, Qty::ZERO);
    assert!(bad
        .anomalies
        .contains(&OrderUpdateAnomaly::InvalidExecutionPrice));
}

/// Probe 4 (P1 FIXED): Coarse negative VWAP rounding (`100000@1.01 -> 100010.1@1.00`, Buy limit 1.01)
/// MUST NOT drop the 10.1 tail fill or emit false `InvalidExecutionPrice`.
#[test]
fn coarse() {
    let mut ord = TrackedOrder::new_pending(
        "cid".into(),
        "p".into(),
        Venue::Bulk,
        "SOL".into(),
        Side::Buy,
        OrderType::Alo,
        OrderRole::EntryMaker,
        false,
        p(1.01),
        q(100011.),
        T,
    )
    .unwrap();
    let r1 = ord.apply_report(&OrderReport {
        venue: Venue::Bulk,
        client_order_id: "cid".into(),
        exchange_order_id: None,
        status: OrderStatus::PartiallyFilled,
        cum_filled_qty: q(100000.),
        avg_fill_px: p(1.01),
        fee_status: FeeStatus::ConfirmedZero,
        ts_ms: T,
        ts_precision: Default::default(),
        reason: None,
    });
    assert_eq!(r1.delta_fill_qty, q(100000.));
    assert!(r1.anomalies.is_empty());

    let r2 = ord.apply_report(&OrderReport {
        venue: Venue::Bulk,
        client_order_id: "cid".into(),
        exchange_order_id: None,
        status: OrderStatus::PartiallyFilled,
        cum_filled_qty: q(100010.1),
        avg_fill_px: p(1.0),
        fee_status: FeeStatus::ConfirmedZero,
        ts_ms: T + 1,
        ts_precision: Default::default(),
        reason: None,
    });
    assert_eq!(
        r2.delta_fill_qty,
        q(10.1),
        "coarse tick VWAP rounding MUST preserve exact 10.1 tail fill quantity"
    );
    assert!(r2.delta_fill_px > Price::ZERO && r2.delta_fill_px <= p(1.01));
    assert!(r2.anomalies.is_empty());
    assert_eq!(ord.cum_filled_qty, q(100010.1));
}

/// Probe 5 (Control — preserved at full strength): Multi-page scan across 64+ pages + restart
/// resolves pending trade, latches real -200 stop loss, and advances watermark to exact history length.
#[test]
fn page() {
    let dir = tempdir().unwrap();
    let db = dir.path().join("q.db");
    let (mut e, a, b) = setup(Storage::open_file(&db).unwrap());
    e.on_tick(T).unwrap();
    for i in 0..65 {
        let mut g = fill();
        g.fill_id = format!("g{i}");
        g.fee_status = FeeStatus::ConfirmedZero;
        a.push_external_fill(g);
    }
    a.trigger_fill(
        &a.placed_requests()[0].client_order_id,
        q(1.),
        p(184.98),
        true,
    );
    let mut f = a.fetch_fills_page(Some("65"), 1).unwrap().fills.remove(0);
    f.client_order_id = Some("   ".into());
    f.exchange_order_id = None;
    a.push_external_fill(mk_fill(
        Venue::Bulk,
        "loss",
        Side::Sell,
        4.,
        50.,
        FeeStatus::ConfirmedZero,
        T + 2,
        T + 2,
    ));
    e.on_event(CoreEvent::TradeFill(f)).unwrap();
    e.backfill_fills_page(Venue::Bulk, 1, T + 3).unwrap();
    drop(e);
    let (mut e, _, _) = setup(Storage::open_file(&db).unwrap());
    attach(&mut e, &a, &b);
    for k in 4..10 {
        e.backfill_fills_page(Venue::Bulk, 1, T + k).unwrap();
    }
    assert_eq!(e.ledger.pending_count(), 0);
    assert_eq!(e.ledger.realized_trade_pnl(), Usd::from_dollars(-200));
    assert!(e.risk.is_halted());
    assert_eq!(
        e.ledger.watermark(Venue::Bulk).unwrap().cursor.as_deref(),
        Some(
            a.fetch_fills_page(None, 999)
                .unwrap()
                .fills
                .len()
                .to_string()
                .as_str()
        )
    );
}

/// Probe 6 (Control — preserved at full strength): Disconnect during emergency close + reconnect
/// without book preserves matched +1/-1 inventory without naked single-leg close.
#[test]
fn paired() {
    let (mut e, a, b) = setup(Storage::open_in_memory().unwrap());
    a.set_auto_fill_maker(true);
    e.on_tick(T).unwrap();
    e.on_event(CoreEvent::VenueFeedDisconnected {
        venue: Venue::Lighter,
        reason: "x".into(),
        ts_ms: T + 2,
    })
    .unwrap();
    e.ems
        .execute_close_pair(&mut e.oms, &e.market, "p", true, "x".into(), T + 3)
        .unwrap();
    e.on_event(CoreEvent::VenueFeedReconnected {
        venue: Venue::Lighter,
        ts_ms: T + 4,
    })
    .unwrap();
    e.on_tick(T + 4).unwrap();
    assert_eq!(a.position("SOL"), q(1.).to_signed());
    assert_eq!(b.position("SOL"), -q(1.).to_signed());
}

/// Probe 7 (Control — preserved at full strength): Blank CID/OID normalization and -149.97 funding
/// settlement across restart is deducted once with no false stop-loss latch.
#[test]
fn blank() {
    let dir = tempdir().unwrap();
    let db = dir.path().join("q.db");
    let (mut e, a, _) = setup(Storage::open_file(&db).unwrap());
    a.set_auto_fill_maker(true);
    e.on_tick(T).unwrap();
    let mut f = a.fetch_fills_page(None, 1).unwrap().fills.remove(0);
    let fee = f.fee_status.fee_usd_or_zero();
    f.client_order_id = Some(" \t".into());
    f.exchange_order_id = Some(" ".into());
    e.on_event(CoreEvent::TradeFill(f)).unwrap();
    e.on_event(CoreEvent::FundingSettlement(FundingSettlement {
        environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
        account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
        amount_usd: Usd::from_cents(-14997),
        ..fs()
    }))
    .unwrap();
    e.on_tick(T + 1).unwrap();
    drop(e);
    let (e, _, _) = setup(Storage::open_file(&db).unwrap());
    assert_eq!(e.ledger.total_fees(), fee);
    assert!(!e.risk.is_halted());
}

/// Probe 8 (P2 FIXED): Common `Risk` and `Ems` enforce Lighter 300ms Standard account capability:
/// passive ALO Maker is vetoed & blocked, DualTaker IOC remains fully allowed, and capability
/// override (e.g. Premium 0ms) is purely config-driven.
#[test]
fn lighter() {
    let (mut e, _, b) = setup(Storage::open_in_memory().unwrap());
    let mut i = open_sol_intent("p", 1.);
    if let StrategyIntent::OpenPair {
        ref mut maker_venue,
        ref mut maker_side,
        ref mut taker_venue,
        ref mut taker_side,
        ref mut maker_limit_px,
        ref mut taker_limit_px,
        ..
    } = i
    {
        *maker_venue = Venue::Lighter;
        *maker_side = Side::Sell;
        *taker_venue = Venue::Bulk;
        *taker_side = Side::Buy;
        *maker_limit_px = p(185.02);
        *taker_limit_px = p(185.10);
    }
    // 1. Common RiskManager vetoes passive ALO Maker on Lighter 300ms Standard account:
    assert!(
        matches!(
            e.risk.check_intent(&i, &e.oms, &e.market, T),
            RiskDecision::Veto(ref r) if r.contains("venue_capability_passive_maker_disallowed:lighter")
        ),
        "RiskManager MUST veto passive ALO Maker on Lighter 300ms account"
    );
    // 2. EMS also blocks execute_open_pair (0 orders placed on Lighter):
    e.ems
        .execute_open_pair(&mut e.oms, &e.market, i.clone(), false, T)
        .unwrap();
    assert!(
        b.placed_requests().is_empty(),
        "EMS MUST NOT place ALO order on Lighter 300ms account"
    );
    // 3. Direct submit_tracked_order bypass attempt with ALO on Lighter is hard-rejected:
    let direct_alo = TrackedOrder::new_pending(
        "bypass-alo".into(),
        "p-bypass".into(),
        Venue::Lighter,
        "SOL".into(),
        Side::Sell,
        OrderType::Alo,
        OrderRole::EntryMaker,
        false,
        p(185.02),
        q(1.0),
        T,
    )
    .unwrap();
    assert!(e
        .ems
        .submit_tracked_order(&mut e.oms, &e.market, None, direct_alo, false, T)
        .is_err());
    assert!(b.placed_requests().is_empty());

    // 4. Compliant DualTaker IOC path on Lighter MUST remain allowed!
    for v in [Venue::Bulk, Venue::Lighter] {
        e.risk
            .update_venue_margin(v, Usd::from_dollars(10_000), Usd::from_dollars(8_000), T);
    }
    e.ems.sync_risk(&e.risk);
    let mut dual_taker = i.clone();
    if let StrategyIntent::OpenPair { ref mut mode, .. } = dual_taker {
        *mode = PairExecutionMode::DualTaker;
    }
    assert_eq!(
        e.risk.check_intent(&dual_taker, &e.oms, &e.market, T),
        RiskDecision::Allow
    );
    e.ems
        .execute_open_pair(&mut e.oms, &e.market, dual_taker, false, T)
        .unwrap();
    assert_eq!(b.placed_requests().len(), 1);
    assert_eq!(b.placed_requests()[0].order_type, OrderType::Ioc);

    // 5. Config-driven Premium 0ms capability explicitly permits Lighter passive ALO without code changes:
    let (mut e_prem, _, b_prem) = setup(Storage::open_in_memory().unwrap());
    for v in [Venue::Bulk, Venue::Lighter] {
        e_prem
            .risk
            .update_venue_margin(v, Usd::from_dollars(10_000), Usd::from_dollars(8_000), T);
    }
    e_prem.risk.cfg.venue_capabilities.set(
        Venue::Lighter,
        VenueAccountCapability::standard_low_latency(),
    );
    e_prem.ems.sync_risk(&e_prem.risk);
    assert_eq!(
        e_prem.risk.check_intent(&i, &e_prem.oms, &e_prem.market, T),
        RiskDecision::Allow
    );
    e_prem
        .ems
        .execute_open_pair(&mut e_prem.oms, &e_prem.market, i, false, T)
        .unwrap();
    assert_eq!(b_prem.placed_requests().len(), 1);
    assert_eq!(b_prem.placed_requests()[0].order_type, OrderType::Alo);
}

/// Probe 9 (P1 FIXED): Real Go production `feed_status` with `symbol` and `connected: true`
/// (`book_invalid_or_crossed`, `book_empty_side`, `nonce_gap_resub`, etc.) MUST evict ONLY that
/// symbol's dirty book, cancel associated risk orders (sparing other symbols & reduce-only orders),
/// block new opens until clean snapshot arrives, and recover cleanly after a fresh book + funding!
#[test]
fn invalid_book() {
    let (mut e, a, b) = setup(Storage::open_in_memory().unwrap());
    // Seed a second symbol BTC so we prove bad-book isolation does NOT affect unrelated symbols!
    seed_books_and_funding(&mut e, &a, &b, "BTC", 100_000.0, T, 2);

    // First place a resting risk order on SOL (Bulk Buy ALO paired with Lighter):
    e.on_tick(T).unwrap();
    assert_eq!(a.open_order_count(), 1);

    // Real Go production wire message: connected=true, symbol="SOL", reason="book_invalid_or_crossed"
    let wire = br#"{"type":"feed_status","venue":"lighter","symbol":"SOL","connected":true,"reason":"book_invalid_or_crossed","ws_recv_ms":1700000000001}"#;
    let (ev, summary) = trading_core::replay::load_arb5_ndjson_events(&wire[..]).unwrap();
    assert_eq!(summary.status_events, 1);
    assert_eq!(ev.len(), 1);
    assert!(matches!(
        &ev[0],
        CoreEvent::SymbolFeedDisconnected {
            venue: Venue::Lighter,
            symbol,
            reason,
            ts_ms: 1_700_000_000_001
        } if symbol == "SOL" && reason == "book_invalid_or_crossed"
    ));
    for x in ev {
        e.on_event(x).unwrap();
    }
    // 1. SOL dirty book evicted on Lighter, resting SOL risk order on Bulk immediately cancelled!
    assert_eq!(
        e.market.check_book_usable(Venue::Lighter, "SOL", T + 2),
        Err(BookUnavailableReason::SymbolDisconnected)
    );
    assert_eq!(a.open_order_count(), 0);
    // 2. Unrelated symbol BTC remains completely usable!
    assert!(e
        .market
        .check_book_usable(Venue::Lighter, "BTC", T + 2)
        .is_ok());
    // 3. No new SOL order may be opened while SOL is invalidated:
    let placed_before = a.placed_requests().len();
    e.on_tick(T + 2).unwrap();
    assert_eq!(a.placed_requests().len(), placed_before);

    // 4. Fresh clean snapshot + funding (even with reset seq=1) recovers SOL cleanly!
    let recovery_wire = br#"
{"type":"arb5_funding","venue":"lighter","symbol":"SOL","raw_symbol":"SOL","category":"crypto","rate_1h_dec":0.0,"mark_px":185.0,"index_px":185.0,"funding_interval_h":1.0,"tick_size":0.01,"step_size":0.1,"min_qty":0.1,"min_notional":10.0,"recv_ms":1700000000010,"seq":1}
{"type":"arb5_book","venue":"lighter","symbol":"SOL","raw_symbol":"SOL","bids":[[184.98,100.0]],"asks":[[185.02,100.0]],"mid":185.0,"spread_bps":2.16,"recv_ms":1700000000010,"seq":1}
"#;
    let (rec_ev, _) = trading_core::replay::load_arb5_ndjson_events(&recovery_wire[..]).unwrap();
    for x in rec_ev {
        e.on_event(x).unwrap();
    }
    assert!(e
        .market
        .check_book_usable(Venue::Lighter, "SOL", T + 11)
        .is_ok());
    assert!(e
        .market
        .funding_fresh(Venue::Lighter, "SOL", T + 11)
        .is_some());
}

/// Probe 10 (P1 FIXED): Same-valuation-set stop-loss:
/// - Losing valuation of winning pair (`MON` +$200) MUST NOT fabricate drawdown on `SOL` (-$200);
/// - Real additional loss on valued pair (`SOL` drops another $160) MUST trip hard stop-loss;
/// - Crash & restart preserves both the same-valuation-set baseline AND any latched stop-loss!
#[test]
fn loss_of_winner() {
    let dir = tempdir().unwrap();
    let db = dir.path().join("r5_06.db");
    let mut oms = SingleWriterOms::recover(Storage::open_file(&db).unwrap(), T).unwrap();

    // Pair A ("MON"): +$200 unrealized; Pair B ("SOL"): -$200 unrealized; total MTM = $0.
    let mut pair_a = PairPosition::new(
        "p-mon".into(),
        "MON".into(),
        AssetCategory::Crypto,
        Venue::Bulk,
        Venue::Lighter,
        Usd::from_dollars(100),
        Bps::ZERO,
        T,
    );
    pair_a.long_qty = q(10.0);
    pair_a.long_notional = Usd::from_dollars(100);
    pair_a.short_qty = q(10.0);
    pair_a.short_notional = Usd::from_dollars(300);
    pair_a.state = PairState::PairedActive;

    let mut pair_b = PairPosition::new(
        "p-sol".into(),
        "SOL".into(),
        AssetCategory::Crypto,
        Venue::Bulk,
        Venue::Lighter,
        Usd::from_dollars(200),
        Bps::ZERO,
        T,
    );
    pair_b.short_qty = q(1.0);
    pair_b.short_notional = Usd::from_dollars(200);
    pair_b.state = PairState::PairedActive;

    let mut batch = trading_core::storage::AtomicWriteBatch::default();
    batch.positions.push(&pair_a);
    batch.positions.push(&pair_b);
    oms.storage_mut().commit_batch(&batch).unwrap();
    let mut oms = SingleWriterOms::recover(Storage::open_file(&db).unwrap(), T).unwrap();

    let mut mkt = MarketState::new(MarketConfig::default());
    for (sym, px) in [("MON", 10.0), ("SOL", 400.0)] {
        for v in [Venue::Bulk, Venue::Lighter] {
            mkt.on_book(BookSnapshot {
                venue: v,
                symbol: sym.into(),
                bids: smallvec![BookLevel {
                    price: p(px - 0.01),
                    qty: q(100.0)
                }],
                asks: smallvec![BookLevel {
                    price: p(px + 0.01),
                    qty: q(100.0)
                }],
                recv_ms: T,
                seq: 1,
            });
        }
    }

    let mut risk = RiskManager::new(RiskConfig::default(), None);
    let (_, dirty1) = risk.evaluate_tick(Usd::ZERO, &oms, &mkt, T + 1);
    assert!(dirty1);
    assert!(!risk.is_halted());
    oms.persist_stop_loss(risk.stop_loss_state()).unwrap();

    // 1. MON (winning +$200) loses valuation with NO price change on SOL -> MUST NOT falsely halt!
    mkt.on_symbol_disconnect(Venue::Bulk, "MON");
    let (_, dirty2) = risk.evaluate_tick(Usd::ZERO, &oms, &mkt, T + 2);
    assert!(dirty2);
    assert!(
        !risk.is_halted(),
        "losing price on winning pair MUST NOT fabricate stop-loss drawdown; reason={:?}",
        risk.latch_reason()
    );
    oms.persist_stop_loss(risk.stop_loss_state()).unwrap();

    // 2. Crash & restart while MON is still disconnected -> same-valuation-set baseline persists!
    let recovered = oms.storage().load_all().unwrap();
    let mut risk_after_restart = RiskManager::new(RiskConfig::default(), recovered.stop_loss);
    risk_after_restart.evaluate_tick(Usd::ZERO, &oms, &mkt, T + 3);
    assert!(
        !risk_after_restart.is_halted(),
        "post-restart same-valuation-set recovery MUST preserve baseline without false halt"
    );

    // 3. Real additional loss on SOL ($400 -> $560 = -$160 real incremental drawdown >= $150) MUST halt!
    for v in [Venue::Bulk, Venue::Lighter] {
        mkt.on_book(BookSnapshot {
            venue: v,
            symbol: "SOL".into(),
            bids: smallvec![BookLevel {
                price: p(559.99),
                qty: q(100.0)
            }],
            asks: smallvec![BookLevel {
                price: p(560.01),
                qty: q(100.0)
            }],
            recv_ms: T + 10_000,
            seq: 2,
        });
    }
    risk_after_restart.evaluate_tick(Usd::ZERO, &oms, &mkt, T + 10_001);
    assert!(
        risk_after_restart.is_halted(),
        "real -$160 loss on valued SOL leg MUST trip hard stop-loss even while MON is unpriced"
    );
    oms.persist_stop_loss(risk_after_restart.stop_loss_state())
        .unwrap();

    // 4. Crash & restart AFTER real stop-loss latch -> latch remains permanently latched!
    let recovered2 = oms.storage().load_all().unwrap();
    let risk_latched = RiskManager::new(RiskConfig::default(), recovered2.stop_loss);
    assert!(risk_latched.is_halted());
}

/// Additional reconnect reconciliation gate regression: after VenueFeedDisconnected + Reconnected,
/// new risk (auto-hedging / opens) is blocked until clean snapshot reconciliation succeeds,
/// while protective reduce_only closes remain available.
#[test]
fn reconnect_reconcile_gate_blocks_new_risk_until_verified_and_keeps_reduce_only_live() {
    let (mut e, a, b) = setup(Storage::open_in_memory().unwrap());
    e.on_tick(T).unwrap();
    let cid = a.placed_requests()[0].client_order_id.clone();

    // Cancel during disconnect returns non-terminal PendingCancel so order stays live on Bulk:
    a.with_faults(|f| f.push_cancel(CancelFault::PendingCancel));
    // Disconnect then reconnect Lighter (simulating network blip):
    e.on_event(CoreEvent::VenueFeedDisconnected {
        venue: Venue::Lighter,
        reason: "ws_drop".into(),
        ts_ms: T + 10,
    })
    .unwrap();
    e.on_event(CoreEvent::VenueFeedReconnected {
        venue: Venue::Lighter,
        ts_ms: T + 20,
    })
    .unwrap();
    seed_books_and_funding(&mut e, &a, &b, "SOL", 185.0, T + 30, 5);
    assert!(
        !e.is_venue_reconciled(Venue::Lighter),
        "reconnected venue MUST require snapshot reconciliation before new risk"
    );

    // Partial fill arrives on live PendingCancel Bulk order before reconnect reconciliation runs:
    a.trigger_fill(&cid, q(0.3), p(184.98), true);
    let f = a.fetch_fills_page(None, 1).unwrap().fills.remove(0);
    e.on_event(CoreEvent::TradeFill(f)).unwrap();
    assert!(
        b.placed_requests().is_empty(),
        "reconnect barrier MUST block auto-hedge before post-reconnect account reconciliation"
    );

    // Clean snapshot reconciliation lifts barrier -> hedging resumes cleanly!
    e.reconcile_snapshots(T + 40).unwrap();
    assert!(e.is_venue_reconciled(Venue::Lighter));
    e.on_tick(T + 50).unwrap();
    assert_eq!(b.position("SOL"), -q(0.3).to_signed());
}
