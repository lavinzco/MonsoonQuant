//! Permanent Safety Regression Suite for ALL `worker29b6m2/tests/edge.rs` Blockers:
//! 1. Late per-trade fee updates NEVER double-count already-reported fees (`price_repair`);
//! 2. Exact structured `(venue, client_order_id, fill_source = 'oms_exec')` deletion NEVER matches
//!    SQL LIKE wildcards (`_`, `%`) or overlapping CID prefixes (`ord-1` vs `ord-10`) (`isolation`);
//! 3. Partial close BEFORE trade breakdown unifies OMS open-leg cost (`92.49`) with Ledger FIFO
//!    remaining lot cost (`92.49`) and realized PnL (`-0.019`), surviving restart (`partial`);
//! 4. Equal-total-cost trade split (`0.5@184.96 + 0.5@184.98` vs `1.0@184.97`) STILL rebuilds
//!    per-trade FIFO realized PnL (`-0.01`, NOT `-0.015`) and OMS remaining cost (`92.49`) (`equal_cost`);
//! 5. Direct config entrypoints (`EngineConfig`, `FundingArbConfig`, `TradingEngine::recover`)
//!    fail CLOSED on contradictory/mismatched capabilities (`default_on_error`).

use smallvec::smallvec;
use std::sync::Arc;
use tempfile::tempdir;
use trading_core::engine::{EngineConfig, TradingEngine};
use trading_core::fixed::{Bps, Price, Qty, Rate, Usd};
use trading_core::model::{
    AssetCategory, BookLevel, BookSnapshot, CoreEvent, FeeStatus, FillRecord, FundingSnapshot,
    OrderReport, OrderStatus, PairExecutionMode, Side, StrategyIntent, Venue,
    VenueAccountCapability, VenueGateway,
};
use trading_core::sim::SimExchange;
use trading_core::storage::{AtomicWriteBatch, Storage};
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
            id: "m2_edge_noop",
            version: "1.0.0",
            evidence_status: EvidenceStatus::ReferenceExample,
            edge_hypothesis: "m2 edge regression harness",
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
            v.push(StrategyIntent::OpenPair {
                pair_id: "p".into(),
                symbol: "SOL".into(),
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
                taker_limit_px: p(184.90),
                target_notional: Usd::from_f64_lossy(185.0).unwrap(),
                entry_basis_bps: Bps::ZERO,
                reason: "probe_open".into(),
            });
        }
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

fn setup(s: Storage) -> (TradingEngine, SimExchange, SimExchange) {
    let mut e = TradingEngine::recover(EngineConfig::default(), s, Box::new(Demo), T).unwrap();
    let a = SimExchange::new(Venue::Bulk, Bps::from_int(1), Bps::from_int(3));
    let b = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    e.register_gateway(Arc::new(a.clone())).unwrap();
    e.register_gateway(Arc::new(b.clone())).unwrap();
    seed_books_and_funding(&mut e, &a, &b, "SOL", 185.0, T, 1);
    (e, a, b)
}

#[test]
fn price_repair_late_fee_never_double_counts_and_persists() {
    let d = tempdir().unwrap();
    let path = d.path().join("c_late_fee.db");
    let (mut e, a, _b) = setup(Storage::open_file(&path).unwrap());
    e.on_tick(T).unwrap();
    let cid = a.placed_requests()[0].client_order_id.clone();
    a.trigger_fill(&cid, q(0.1), p(184.97), true);
    a.trigger_fill(&cid, q(0.9), p(184.98), true);
    let f1 = a.fetch_fills_page(None, 1).unwrap().fills.remove(0);
    let f2 = a.fetch_fills_page(Some("1"), 1).unwrap().fills.remove(0);

    e.on_event(CoreEvent::OrderUpdate(OrderReport {
        venue: Venue::Bulk,
        client_order_id: cid,
        exchange_order_id: f1.exchange_order_id.clone(),
        status: OrderStatus::Filled,
        cum_filled_qty: q(1.0),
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
    assert_eq!(e.ledger.total_fees(), f1.fee_status.fee_usd_or_zero());

    // Late fee arrives on f2: total fee MUST equal f1.fee + f2.fee (0.0184979), NOT 0.0203476!
    e.on_event(CoreEvent::TradeFill(f2.clone())).unwrap();
    let expected = f1.fee_status.fee_usd_or_zero() + f2.fee_status.fee_usd_or_zero();
    assert_eq!(e.ledger.total_fees(), expected);

    // Idempotent replay of f2 keeps exact fee:
    e.on_event(CoreEvent::TradeFill(f2)).unwrap();
    assert_eq!(e.ledger.total_fees(), expected);

    drop(e);
    let (restarted, _, _) = setup(Storage::open_file(&path).unwrap());
    assert_eq!(restarted.ledger.total_fees(), expected);
}

#[test]
fn structured_exact_fill_replacement_defeats_sql_like_wildcards_and_prefix_overlap() {
    let mut s = Storage::open_in_memory().unwrap();
    let mk = |cid: &str, fid: &str| FillRecord {
        environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
        account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
        venue: Venue::Bulk,
        fill_id: fid.into(),
        client_order_id: Some(cid.into()),
        exchange_order_id: Some("oid-1".into()),
        pair_id: Some("pair-1".into()),
        symbol: "CL".into(),
        side: Side::Buy,
        qty: q(1.0),
        price: p(100.0),
        fee_status: FeeStatus::Reported(Usd::from_cents(15)),
        settle_ts_ms: T,
        backfill_ts_ms: T,
    };
    let f_wild_other = mk("abX1", "exec:abX1:100");
    let f_target = mk("ab_1", "exec:ab_1:100");
    let f_prefix_other = mk("ord-10", "exec:ord-10:100");
    let f_prefix_target = mk("ord-1", "exec:ord-1:100");
    let mut b = AtomicWriteBatch::default();
    b.fills.push(&f_wild_other);
    b.fills.push(&f_target);
    b.fills.push(&f_prefix_other);
    b.fills.push(&f_prefix_target);
    s.commit_batch(&b).unwrap();

    // Delete ONLY exact `ab_1` and `ord-1` OMS exec fills:
    let mut del = AtomicWriteBatch::default();
    del.replace_order_exec_fills
        .push((trading_core::model::AccountKey::legacy_default(Venue::Bulk), "ab_1"));
    del.replace_order_exec_fills
        .push((trading_core::model::AccountKey::legacy_default(Venue::Bulk), "ord-1"));
    s.commit_batch(&del).unwrap();

    let remaining = s.load_all().unwrap().fills;
    assert_eq!(remaining.len(), 2);
    assert!(remaining
        .iter()
        .any(|f| f.client_order_id.as_deref() == Some("abX1")));
    assert!(remaining
        .iter()
        .any(|f| f.client_order_id.as_deref() == Some("ord-10")));
}

#[test]
fn partial_close_before_trade_repair_unifies_oms_and_fifo_remaining_cost() {
    let d = tempdir().unwrap();
    let path = d.path().join("c_partial.db");
    let (mut e, a, _b) = setup(Storage::open_file(&path).unwrap());
    e.on_tick(T).unwrap();
    let cid = a.placed_requests()[0].client_order_id.clone();
    a.trigger_fill(&cid, q(0.1), p(184.97), true);
    a.trigger_fill(&cid, q(0.9), p(184.98), true);
    let f1 = a.fetch_fills_page(None, 1).unwrap().fills.remove(0);
    let f2 = a.fetch_fills_page(Some("1"), 1).unwrap().fills.remove(0);

    e.on_event(CoreEvent::OrderUpdate(OrderReport {
        venue: Venue::Bulk,
        client_order_id: cid,
        exchange_order_id: f1.exchange_order_id.clone(),
        status: OrderStatus::Filled,
        cum_filled_qty: q(1.0),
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
    e.on_event(CoreEvent::TradeFill(f2)).unwrap();

    for _ in 0..2 {
        let pos = e.oms.position("p").unwrap();
        assert_eq!(pos.long_qty, q(0.5));
        // Remaining FIFO lot is 0.5 @ 184.98 = $92.49 (NOT proportional $92.4895!):
        assert_eq!(pos.long_notional, Usd::from_f64_lossy(92.49).unwrap());
        assert_eq!(
            e.ledger.realized_trade_pnl(),
            Usd::from_f64_lossy(-0.019).unwrap()
        );
        drop(e);
        e = setup(Storage::open_file(&path).unwrap()).0;
    }
}

#[test]
fn equal_total_cost_trade_split_still_rebuilds_fifo_and_unifies_oms_cost() {
    let d = tempdir().unwrap();
    let path = d.path().join("c_equal_cost.db");
    let (mut e, a, _b) = setup(Storage::open_file(&path).unwrap());
    e.on_tick(T).unwrap();
    let cid = a.placed_requests()[0].client_order_id.clone();
    a.trigger_fill(&cid, q(0.5), p(184.96), true);
    a.trigger_fill(&cid, q(0.5), p(184.98), true);
    let f1 = a.fetch_fills_page(None, 1).unwrap().fills.remove(0);
    let f2 = a.fetch_fills_page(Some("1"), 1).unwrap().fills.remove(0);

    // Aggregated OrderUpdate has EXACT same total notional (184.97) as f1 + f2!
    e.on_event(CoreEvent::OrderUpdate(OrderReport {
        venue: Venue::Bulk,
        client_order_id: cid,
        exchange_order_id: f1.exchange_order_id.clone(),
        status: OrderStatus::Filled,
        cum_filled_qty: q(1.0),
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
    e.on_event(CoreEvent::TradeFill(f2)).unwrap();

    for _ in 0..2 {
        let pos = e.oms.position("p").unwrap();
        assert_eq!(pos.long_qty, q(0.5));
        // FIFO consumed 0.5@184.96 -> Bulk +0.01, Lighter -0.02 => net -0.01 (NOT -0.015)!
        // Remaining FIFO lot is 0.5@184.98 => $92.49 (NOT $92.485)!
        assert_eq!(pos.long_notional, Usd::from_f64_lossy(92.49).unwrap());
        assert_eq!(
            e.ledger.realized_trade_pnl(),
            Usd::from_f64_lossy(-0.01).unwrap()
        );
        drop(e);
        e = setup(Storage::open_file(&path).unwrap()).0;
    }
}

#[test]
fn direct_config_entrypoints_fail_closed_on_contradictions_and_mismatches() {
    let bad_toml =
        "[venues.lighter]\nenabled = true\nallow_taker = false\nallow_passive_maker = false\n";
    assert!(
        trading_core::protocol_adapters::parse_venue_capabilities_from_toml_checked(bad_toml)
            .is_err()
    );
    assert!(EngineConfig::try_from_arb5_toml_str(bad_toml).is_err());
    assert!(FundingArbConfig::try_from_arb5_toml_str(bad_toml).is_err());

    // Infallible convenience wrappers MUST FAIL CLOSED (NEVER fall back to allowing taker!):
    let eng_bad = EngineConfig::from_arb5_toml_str(bad_toml);
    assert!(!eng_bad.risk.venue_capabilities.allows_taker(Venue::Lighter));
    assert!(!eng_bad.ems.venue_capabilities.allows_taker(Venue::Lighter));
    assert!(eng_bad.validate().is_err());
    assert!(TradingEngine::recover(
        eng_bad,
        Storage::open_in_memory().unwrap(),
        Box::new(NoopStrategy),
        T
    )
    .is_err());

    let strat_bad = FundingArbConfig::from_arb5_toml_str(bad_toml);
    assert!(!strat_bad.venue_capabilities.allows_taker(Venue::Lighter));
    assert!(strat_bad.validate().is_err());
    assert!(TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_in_memory().unwrap(),
        Box::new(FundingArbStrategy::new(strat_bad)),
        T
    )
    .is_err());

    // Direct struct construction bypassing Risk vs EMS parity -> rejected by TradingEngine::recover!
    let mut mismatch_cfg = EngineConfig::default();
    mismatch_cfg.ems.venue_capabilities.set(
        Venue::Lighter,
        VenueAccountCapability::standard_low_latency(),
    );
    assert!(TradingEngine::recover(
        mismatch_cfg,
        Storage::open_in_memory().unwrap(),
        Box::new(NoopStrategy),
        T
    )
    .is_err());

    // Direct struct construction enabling passive maker on a 300ms delayed venue -> rejected!
    let mut delayed_maker_cfg = EngineConfig::default();
    let bad_cap = VenueAccountCapability {
        allow_passive_maker: true,
        allow_passive_reduce_maker: false,
        allow_taker: true,
        order_latency_ms: 300,
    };
    delayed_maker_cfg
        .risk
        .venue_capabilities
        .set(Venue::Lighter, bad_cap);
    delayed_maker_cfg
        .ems
        .venue_capabilities
        .set(Venue::Lighter, bad_cap);
    assert!(TradingEngine::recover(
        delayed_maker_cfg,
        Storage::open_in_memory().unwrap(),
        Box::new(NoopStrategy),
        T
    )
    .is_err());
}
