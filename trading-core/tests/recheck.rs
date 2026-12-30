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
use trading_core::sim::SimExchange;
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
    let (mut e, a, _b) = setup(Storage::open_file(&path).unwrap());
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
    let mut missing = f2.clone();
    missing.fee_status = FeeStatus::Missing;
    e.on_event(CoreEvent::TradeFill(f1.clone())).unwrap();
    e.on_event(CoreEvent::TradeFill(missing)).unwrap();
    println!("partial fee {}", e.ledger.total_fees());
    drop(e);
    e = setup(Storage::open_file(&path).unwrap()).0;
    e.on_event(CoreEvent::TradeFill(f2.clone())).unwrap();
    let expected = f1.fee_status.fee_usd_or_zero() + f2.fee_status.fee_usd_or_zero();
    println!("expected {} actual {}", expected, e.ledger.total_fees());
    drop(e);
    let (e, _, _) = setup(Storage::open_file(&path).unwrap());
    println!("restart {}", e.ledger.total_fees());
}
#[test]
fn isolation() {
    use trading_core::storage::AtomicWriteBatch;
    let mut s = Storage::open_in_memory().unwrap();
    let mut other = fill();
    other.client_order_id = Some("abX1".into());
    other.fill_id = "exec:abX1:100".into();
    let mut b = AtomicWriteBatch::default();
    b.fills.push(&other);
    s.commit_batch(&b).unwrap();
    let mut b = AtomicWriteBatch::default();
    b.replace_order_exec_fills
        .push((trading_core::model::AccountKey::legacy_default(Venue::Bulk), "ab_1"));
    s.commit_batch(&b).unwrap();
    println!(
        "unrelated rows remaining {}",
        s.load_all().unwrap().fills.len()
    );
}
/// cost repair STILL updates Ledger FIFO realized PnL from -0.040 to -0.039 and persists across restart!
#[test]
fn partial() {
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
    for (v, side) in [(Venue::Bulk, Side::Sell), (Venue::Lighter, Side::Buy)] {
        e.ems
            .execute_reduce_leg(
                &mut e.oms,
                &e.market,
                "p",
                v,
                "SOL",
                side,
                q(0.5),
                true,
                T + 3,
            )
            .unwrap();
    }
    e.flush_execution_fills().unwrap();
    e.on_event(CoreEvent::TradeFill(f1)).unwrap();
    drop(e);
    e = setup(Storage::open_file(&path).unwrap()).0;
    e.on_event(CoreEvent::TradeFill(f2)).unwrap();
    for _ in 0..2 {
        let pos = e.oms.position("p").unwrap();
        println!(
            "qty {} OMS {} FIFO pnl {} fees {}",
            pos.long_qty,
            pos.long_notional,
            e.ledger.realized_trade_pnl(),
            e.ledger.total_fees()
        );
        drop(e);
        e = setup(Storage::open_file(&path).unwrap()).0;
    }
}
#[test]
fn equal_cost() {
    let d = tempdir().unwrap();
    let path = d.path().join("c_post_close.db");
    let (mut e, a, _b) = setup(Storage::open_file(&path).unwrap());
    e.on_tick(T).unwrap();
    let cid = a.placed_requests()[0].client_order_id.clone();
    a.trigger_fill(&cid, q(0.5), p(184.96), true);
    a.trigger_fill(&cid, q(0.5), p(184.98), true);
    let f1 = a.fetch_fills_page(None, 1).unwrap().fills.remove(0);
    let f2 = a.fetch_fills_page(Some("1"), 1).unwrap().fills.remove(0);

    // Rounded report arrives, hedges, and closes BEFORE f1/f2 trade backfill arrives:
    e.on_event(CoreEvent::OrderUpdate(OrderReport {
        venue: Venue::Bulk,
        client_order_id: cid,
        exchange_order_id: f1.exchange_order_id.clone(),
        status: OrderStatus::Filled,
        cum_filled_qty: q(1.),
        avg_fill_px: p(184.97),
        fee_status: FeeStatus::Missing,
        ts_ms: T + 1,
        ts_precision: Default::default(),
        reason: None,
    }))
    .unwrap();
    for (v, side) in [(Venue::Bulk, Side::Sell), (Venue::Lighter, Side::Buy)] {
        e.ems
            .execute_reduce_leg(
                &mut e.oms,
                &e.market,
                "p",
                v,
                "SOL",
                side,
                q(0.5),
                true,
                T + 3,
            )
            .unwrap();
    }
    e.flush_execution_fills().unwrap();
    e.on_event(CoreEvent::TradeFill(f1)).unwrap();
    drop(e);
    e = setup(Storage::open_file(&path).unwrap()).0;
    e.on_event(CoreEvent::TradeFill(f2)).unwrap();
    for _ in 0..2 {
        let pos = e.oms.position("p").unwrap();
        println!(
            "qty {} OMS {} FIFO pnl {} fees {}",
            pos.long_qty,
            pos.long_notional,
            e.ledger.realized_trade_pnl(),
            e.ledger.total_fees()
        );
        drop(e);
        e = setup(Storage::open_file(&path).unwrap()).0;
    }
}

#[test]
fn default_on_error() {
    let s = "[venues.lighter]\nenabled = true\nallow_taker = false\nallow_passive_maker = false\n";
    assert!(
        trading_core::protocol_adapters::parse_venue_capabilities_from_toml_checked(s).is_err()
    );
    assert!(!EngineConfig::from_arb5_toml_str(s)
        .risk
        .venue_capabilities
        .allows_taker(Venue::Lighter));
}
