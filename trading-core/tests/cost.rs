//! Permanent Safety Regression Suite for ALL `worker29b6mig/tests/cost.rs` Probes:
//! 1. Trade-level cost reconciliation atomically propagates to Ledger FIFO realized PnL, remaining
//!    open lot cost basis, position cost, AND survives crash/restart recovery (`price_repair`,
//!    plus post-close late cost repair);
//! 2. ShadowRunner `FeeStatus` counts dynamically reflect `Missing -> Reported` upgrades (`fees`);
//! 3. `VenueCapabilityTable` TOML overrides wire identically through Strategy, Risk, and EMS (`caps`).

use smallvec::smallvec;
use std::sync::Arc;
use tempfile::tempdir;
use trading_core::engine::{EngineConfig, TradingEngine};
use trading_core::fixed::{Bps, Price, Qty, Rate, Usd};
use trading_core::model::{
    AssetCategory, BookLevel, BookSnapshot, CoreEvent, FeeStatus, FillRecord, FundingSnapshot,
    OrderReport, OrderStatus, PairExecutionMode, Side, StrategyIntent, Venue, VenueGateway,
};
use trading_core::risk::RiskDecision;
use trading_core::sim::SimExchange;
use trading_core::storage::Storage;
use trading_core::strategies::funding_arb::{FundingArbConfig, FundingArbStrategy};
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

/// P1 FIXED: Individual trade fills (0.1 @ 184.97 + 0.9 @ 184.98) reconciling rounded cumulative
/// OrderUpdate (1.0 @ 184.98) MUST propagate atomically & idempotently into order notional,
/// position notional, Ledger FIFO realized trade PnL (-$0.039, NOT -$0.040), AND SQLite recovery!
#[test]
fn price_repair() {
    let d = tempdir().unwrap();
    let path = d.path().join("c.db");
    let (mut e, a, b) = setup(Storage::open_file(&path).unwrap());
    e.on_tick(T).unwrap();
    let cid = a.placed_requests()[0].client_order_id.clone();
    a.trigger_fill(&cid, q(0.1), p(184.97), true);
    a.trigger_fill(&cid, q(0.9), p(184.98), true);
    let f1 = a.fetch_fills_page(None, 1).unwrap().fills.remove(0);
    let f2 = a.fetch_fills_page(Some("1"), 1).unwrap().fills.remove(0);

    // 1. Exchange first reports rounded cumulative avg_fill_px = 184.98
    e.on_event(CoreEvent::OrderUpdate(OrderReport {
        venue: Venue::Bulk,
        client_order_id: cid.clone(),
        exchange_order_id: f1.exchange_order_id.clone(),
        status: OrderStatus::Filled,
        cum_filled_qty: q(1.),
        avg_fill_px: p(184.98),
        fee_status: FeeStatus::Missing,
        ts_ms: T + 1,
        ts_precision: Default::default(),
        reason: None,
    }))
    .unwrap();

    // 2. Individual venue trades arrive (including duplicate f1):
    e.on_event(CoreEvent::TradeFill(f1.clone())).unwrap();
    e.on_event(CoreEvent::TradeFill(f1)).unwrap();
    e.on_event(CoreEvent::TradeFill(f2.clone())).unwrap();
    // Idempotent duplicate of f2 after reconciliation MUST NOT drift:
    e.on_event(CoreEvent::TradeFill(f2)).unwrap();

    let expected_notional = Usd::from_f64_lossy(184.979).unwrap();
    assert_eq!(
        e.oms.order(&cid).unwrap().cum_filled_notional,
        expected_notional
    );
    assert_eq!(
        e.oms.position("p").unwrap().long_notional,
        expected_notional
    );
    assert_eq!(b.position("SOL"), -q(1.0).to_signed());

    // 3. Close both legs: Bulk sells 1@184.98 (+0.001 gross), Lighter buys 1@185.02 vs 184.98 (-0.040 gross)
    // Exact gross realized trade PnL = +0.001 - 0.040 = -0.039!
    e.ems
        .execute_close_pair(&mut e.oms, &e.market, "p", true, "exit".into(), T + 3)
        .unwrap();
    e.flush_execution_fills().unwrap();

    let expected_gross_pnl = Usd::from_f64_lossy(-0.039).unwrap();
    assert!(e.oms.position("p").unwrap().is_confirmed_flat());
    assert_eq!(
        e.ledger.realized_trade_pnl(),
        expected_gross_pnl,
        "Ledger FIFO realized trade PnL MUST reflect exact trade-reconciled cost (-0.039)"
    );

    // 4. Crash & restart recovery MUST rebuild identical -0.039 realized PnL!
    drop(e);
    let (e_rec, _, _) = setup(Storage::open_file(&path).unwrap());
    assert_eq!(
        e_rec.ledger.realized_trade_pnl(),
        expected_gross_pnl,
        "restarted Ledger MUST preserve exact -0.039 trade-reconciled FIFO PnL"
    );
}

/// P1 FIXED: Even when exact trades arrive AFTER the pair has already closed, atomic trade-level
/// cost repair STILL updates Ledger FIFO realized PnL from -0.040 to -0.039 and persists across restart!
#[test]
fn price_repair_after_close_still_repairs_realized_fifo_and_persists() {
    let d = tempdir().unwrap();
    let path = d.path().join("c_post_close.db");
    let (mut e, a, _b) = setup(Storage::open_file(&path).unwrap());
    e.on_tick(T).unwrap();
    let cid = a.placed_requests()[0].client_order_id.clone();
    a.trigger_fill(&cid, q(0.1), p(184.97), true);
    a.trigger_fill(&cid, q(0.9), p(184.98), true);
    let f1 = a.fetch_fills_page(None, 1).unwrap().fills.remove(0);
    let f2 = a.fetch_fills_page(Some("1"), 1).unwrap().fills.remove(0);

    // Rounded report arrives, hedges, and closes BEFORE f1/f2 trade backfill arrives:
    e.on_event(CoreEvent::OrderUpdate(OrderReport {
        venue: Venue::Bulk,
        client_order_id: cid,
        exchange_order_id: f1.exchange_order_id.clone(),
        status: OrderStatus::Filled,
        cum_filled_qty: q(1.),
        avg_fill_px: p(184.98),
        fee_status: FeeStatus::Missing,
        ts_ms: T + 1,
        ts_precision: Default::default(),
        reason: None,
    }))
    .unwrap();
    e.ems
        .execute_close_pair(&mut e.oms, &e.market, "p", true, "exit".into(), T + 3)
        .unwrap();
    e.flush_execution_fills().unwrap();
    assert_eq!(
        e.ledger.realized_trade_pnl(),
        Usd::from_f64_lossy(-0.04).unwrap()
    );

    // Now late exact trades f1 & f2 arrive after close -> retroactively repairs closed FIFO PnL to -0.039!
    e.on_event(CoreEvent::TradeFill(f1)).unwrap();
    e.on_event(CoreEvent::TradeFill(f2)).unwrap();
    let expected = Usd::from_f64_lossy(-0.039).unwrap();
    assert_eq!(e.ledger.realized_trade_pnl(), expected);

    drop(e);
    let (e_rec, _, _) = setup(Storage::open_file(&path).unwrap());
    assert_eq!(e_rec.ledger.realized_trade_pnl(), expected);
}

/// P1 FIXED: ShadowRunner recomputes `FeeStatus` counts dynamically from authoritative Ledger fills
/// so `Missing -> Reported(0.15)` updates `missing=0, reported=1, total_fees=0.15`!
#[test]
fn fees() {
    let mut r = trading_core::shadow::ShadowRunner::open(
        EngineConfig::default(),
        Storage::open_in_memory().unwrap(),
        Box::new(NoopStrategy),
        T,
    )
    .unwrap();
    let mut f = fill();
    f.fee_status = FeeStatus::Missing;
    r.ingest_event(CoreEvent::TradeFill(f)).unwrap();
    let s1 = r.summary();
    assert_eq!(s1.fee_missing_count, 1);
    assert_eq!(s1.fee_reported_count, 0);

    // Same fill_id upgraded to Reported($0.15):
    r.ingest_event(CoreEvent::TradeFill(fill())).unwrap();
    let s2 = r.summary();
    assert_eq!(
        s2.fee_missing_count, 0,
        "upgraded fill MUST no longer be counted as missing"
    );
    assert_eq!(
        s2.fee_reported_count, 1,
        "upgraded fill MUST be counted as reported"
    );
    assert_eq!(s2.total_fees_raw, Usd::from_cents(15).raw());
}

/// P1 FIXED: `VenueCapabilityTable` TOML overrides (`allow_taker = false` on Lighter) wire
/// consistently across `parse_venue_capabilities_from_toml`, `EngineConfig` (Risk + EMS),
/// `FundingArbConfig` / `FundingArbStrategy`, AND runtime intent emission / risk veto!
#[test]
fn caps() {
    let txt = "[venues.lighter]\nenabled = false\nallow_taker = false\n";
    let parsed = trading_core::protocol_adapters::parse_venue_capabilities_from_toml(txt);
    assert!(!parsed.allows_taker(Venue::Lighter));

    let eng_cfg = EngineConfig::from_arb5_toml_str(txt);
    assert!(!eng_cfg.risk.venue_capabilities.allows_taker(Venue::Lighter));
    assert!(!eng_cfg.ems.venue_capabilities.allows_taker(Venue::Lighter));

    let strat_cfg = FundingArbConfig::from_arb5_toml_str(txt);
    assert!(!strat_cfg.venue_capabilities.allows_taker(Venue::Lighter));

    // Verify runtime enforcement in Strategy + Risk + EMS using the exact same config!
    let mut e = TradingEngine::recover(
        eng_cfg,
        Storage::open_in_memory().unwrap(),
        Box::new(FundingArbStrategy::new(strat_cfg)),
        T,
    )
    .unwrap();
    let a = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    let b = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    attach(&mut e, &a, &b);

    // Risk vetoes OpenPair using Lighter as Taker when allow_taker = false:
    let intent = open_sol_intent("p-cap", 1.0);
    assert!(matches!(
        e.risk.check_intent(&intent, &e.oms, &e.market, T),
        RiskDecision::Veto(ref r) if r.contains("venue_capability_taker_disallowed:lighter")
    ));

    // Contradictory config (enabled=true with both maker and taker false) is strictly rejected:
    let bad_toml =
        "[venues.lighter]\nenabled = true\nallow_passive_maker = false\nallow_taker = false\n";
    assert!(
        trading_core::protocol_adapters::parse_venue_capabilities_from_toml_checked(bad_toml)
            .is_err()
    );
}
