//! Permanent Regression Test Suite Incorporating ALL 19 Independent Review Probes (`worker29b6/tests/probe.rs`)
//! Plus Targeted Regressions for Every P0 / P1 Review Finding.
//!
//! Every single one of the 19 probes from the coordinator's independent review is preserved here
//! at full assertion strength, verifying that all 16 reproduced defects are now FIXED and all 3
//! already-passing crash/peak invariants remain unbroken.

use smallvec::smallvec;
use std::sync::Arc;
use tempfile::tempdir;
use trading_core::engine::{EngineConfig, TradingEngine};
use trading_core::fixed::{Bps, Price, Qty, Rate, SignedQty, Usd};
use trading_core::model::{
    AssetCategory, BookLevel, BookSnapshot, CoreEvent, FeeStatus, FillPage, FillRecord,
    FundingSettlement, FundingSnapshot, OrderReport, OrderRole, OrderStatus, OrderType,
    PairExecutionMode, PlaceOrderRequest, Side, StrategyIntent, TrackedOrder, Venue, VenueGateway,
};
use trading_core::oms::{PairPosition, PairState};
use trading_core::risk::{RiskAction, RiskDecision};
use trading_core::sim::{PlaceFault, SimExchange};
use trading_core::storage::Storage;
use trading_core::strategies::funding_arb::{FundingArbConfig, FundingArbStrategy};
use trading_core::strategies::{
    EvidenceStatus, ExecutionEnvironment, Strategy, StrategyContext, StrategyMetadata,
};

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
        venue: Venue::Bulk,
        settlement_id: "X".into(),
        pair_id: Some("p".into()),
        symbol: "SOL".into(),
        amount_usd: Usd::from_dollars(-200),
        settle_ts_ms: T + 1,
    }
}

fn attach(e: &mut TradingEngine, a: &SimExchange, b: &SimExchange) {
    e.register_gateway(Arc::new(a.clone()));
    e.register_gateway(Arc::new(b.clone()));
    seed_books_and_funding(e, a, b, "SOL", 185.0, T, 1);
}

fn setup(s: Storage) -> (TradingEngine, SimExchange, SimExchange) {
    let mut e = TradingEngine::recover(EngineConfig::default(), s, Box::new(Demo), T).unwrap();
    let a = SimExchange::new(Venue::Bulk, Bps::from_int(1), Bps::from_int(3));
    let b = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    attach(&mut e, &a, &b);
    (e, a, b)
}

/// Probe 1 (P0-3 + P1-11): Hedge leg (Lighter) disconnect MUST cancel resting Maker on Bulk,
/// reconnect MUST NOT reuse stale pre-disconnect book, and MainnetLive MUST reject Demo!
#[test]
fn probe_01_disconnect_cancels_dependent_maker_and_mainnet_blocks_demo() {
    // MainnetLive refuses Demo (ReferenceExample) directly at engine entry!
    let mut live_cfg = EngineConfig::default();
    live_cfg.execution_env = ExecutionEnvironment::MainnetLive {
        confirm_mainnet: true,
    };
    assert!(TradingEngine::recover(
        live_cfg,
        Storage::open_in_memory().unwrap(),
        Box::new(Demo),
        T
    )
    .is_err());

    let (mut e, a, _) = setup(Storage::open_in_memory().unwrap());
    assert!(trading_core::strategies::check_production_graduation_gate(
        &e.strategy_metadata(),
        true
    )
    .is_err());
    e.on_tick(T).unwrap();
    assert_eq!(a.open_order_count(), 1);

    // Lighter (hedge leg) disconnects -> Bulk Maker MUST be cancelled immediately!
    e.on_event(CoreEvent::VenueFeedDisconnected {
        venue: Venue::Lighter,
        reason: "lost".into(),
        ts_ms: T + 1,
    })
    .unwrap();
    e.on_tick(T + 10).unwrap();
    assert_eq!(
        a.open_order_count(),
        0,
        "dependent Bulk Maker MUST be cancelled when Lighter disconnects!"
    );
    assert!(!a.cancel_requests().is_empty());

    // Reconnecting Lighter WITHOUT a fresh SOL snapshot MUST NOT make pre-disconnect SOL book usable!
    e.on_event(CoreEvent::VenueFeedReconnected {
        venue: Venue::Lighter,
        ts_ms: T + 20,
    })
    .unwrap();
    assert!(
        e.market
            .check_book_usable(Venue::Lighter, "SOL", T + 20)
            .is_err(),
        "stale pre-disconnect cache MUST be cleared on disconnect!"
    );
}

/// Probe 2 (P0-5): Opening & closing legs MUST automatically sync execution fills & fees into Ledger!
#[test]
fn probe_02_execution_fills_sync_to_ledger_and_close_once() {
    let (mut e, a, b) = setup(Storage::open_in_memory().unwrap());
    a.set_auto_fill_maker(true);
    e.on_tick(T).unwrap();

    // Ledger MUST have recorded BOTH Bulk buy + Lighter sell execution fills + Bulk fee!
    assert_eq!(
        e.ledger.fill_count(),
        2,
        "OMS execution fills MUST sync into Ledger automatically!"
    );
    assert!(e.oms.position("p").unwrap().realized_fees_usd > Usd::ZERO);
    assert_eq!(
        e.ledger.total_fees(),
        e.oms.position("p").unwrap().realized_fees_usd,
        "Ledger fees MUST match OMS realized fees!"
    );

    e.ems
        .execute_close_pair(&mut e.oms, &e.market, "p", true, "exit".into(), T + 1)
        .unwrap();
    e.flush_execution_fills().unwrap();
    assert_eq!(
        b.placed_requests().iter().filter(|r| r.reduce_only).count(),
        1
    );
    assert_eq!(
        e.ledger.fill_count(),
        4,
        "closing fills MUST also sync into Ledger!"
    );
}

/// Probe 3 (P1-9): Two concurrent resting `reduce_only` sell 1 orders against Long 1 MUST NEVER
/// reverse the position into Short -1 when matched!
#[test]
fn probe_03_delayed_reduce_only_never_reverses_position() {
    let (_, a, _) = setup(Storage::open_in_memory().unwrap());
    a.set_position("SOL", q(1.0).to_signed());
    for i in 1..=2 {
        a.place_order(&PlaceOrderRequest {
            client_order_id: i.to_string(),
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            side: Side::Sell,
            order_type: OrderType::Alo,
            role: OrderRole::CloseMaker,
            price: p(186.0),
            qty: q(1.0),
            reduce_only: true,
        })
        .unwrap();
    }
    a.match_resting_against_market("SOL", p(186.0), p(187.0));
    assert_eq!(
        a.position("SOL"),
        SignedQty::ZERO,
        "delayed reduce_only matching MUST clip to 0 and NEVER flip short!"
    );
}

/// Probe 4 (P1-7): Page commit failure MUST NOT poison memory; retry MUST persist fill & watermark,
/// and duplicate cursor replay MUST NOT report watermark_advanced=true!
#[test]
fn probe_04_page_failure_retry_commits_fill_and_dedups_cursor() {
    let (mut e, _, _) = setup(Storage::open_in_memory().unwrap());
    let page = FillPage {
        has_more: false,
        fills: vec![fill()],
        next_cursor: Some("A".into()),
        has_missing_fields: false,
    };
    e.oms.storage().fault_hook().fail_next(1);
    assert!(e
        .ledger
        .ingest_fills_page(e.oms.storage_mut(), Venue::Bulk, page.clone(), T)
        .is_err());

    // Memory MUST remain clean after failed commit!
    assert_eq!(e.ledger.fill_count(), 0);
    assert!(e.ledger.watermark(Venue::Bulk).is_none());

    // First retry commits BOTH fill AND watermark!
    let r1 = e
        .ledger
        .ingest_fills_page(e.oms.storage_mut(), Venue::Bulk, page.clone(), T)
        .unwrap();
    assert!(r1.watermark_advanced);
    assert_eq!(r1.new_fills, 1);

    // Second identical replay of cursor "A" MUST NOT claim watermark_advanced=true!
    let r2 = e
        .ledger
        .ingest_fills_page(e.oms.storage_mut(), Venue::Bulk, page, T)
        .unwrap();
    assert!(!r2.watermark_advanced);

    let db = e.oms.storage().load_all().unwrap();
    assert_eq!(
        db.fills.len(),
        1,
        "DB MUST persist fill after failed-commit retry!"
    );
    assert_eq!(db.watermarks.len(), 1);
}

/// Probe 5 (P1-8): Fill arriving without OID and later updated with OID MUST index OID so
/// `bind_late_order_attribution` finds & binds it (returning 1, not 0)!
#[test]
fn probe_05_late_oid_updates_index_and_binds_attribution() {
    let (mut e, _, _) = setup(Storage::open_in_memory().unwrap());
    let mut f = fill();
    f.pair_id = None;
    f.client_order_id = None;
    f.exchange_order_id = None;
    e.on_event(CoreEvent::TradeFill(f.clone())).unwrap();
    f.exchange_order_id = Some("oid-1".into());
    e.on_event(CoreEvent::TradeFill(f)).unwrap();

    let bound = e
        .ledger
        .bind_late_order_attribution(
            e.oms.storage_mut(),
            Venue::Bulk,
            "oid-1",
            "cid",
            "p",
            FeeStatus::Missing,
            T,
        )
        .unwrap();
    assert_eq!(bound, 1, "late OID MUST be indexed and bound!");
    assert_eq!(
        e.ledger
            .get_fill(Venue::Bulk, "f")
            .unwrap()
            .pair_id
            .as_deref(),
        Some("p")
    );
}

/// Probe 6 (P1-8): Out-of-order fills (t=2 Buy 110, t=1 Buy 100, t=3 Sell 120) MUST converge
/// identically ($20 realized FIFO PnL) both live AND after SQLite rebuild!
#[test]
fn probe_06_fifo_out_of_order_converges_with_restart_rebuild() {
    let (mut e, _, _) = setup(Storage::open_in_memory().unwrap());
    for (id, s, x, t) in [
        ("a", Side::Buy, 110.0, 2),
        ("b", Side::Buy, 100.0, 1),
        ("c", Side::Sell, 120.0, 3),
    ] {
        e.on_event(CoreEvent::TradeFill(mk_fill(
            Venue::Bulk,
            id,
            s,
            1.0,
            x,
            FeeStatus::ConfirmedZero,
            T + t,
            T + 4,
        )))
        .unwrap();
    }
    assert_eq!(
        e.ledger.realized_trade_pnl(),
        Usd::from_dollars(20),
        "live out-of-order FIFO MUST match timestamp order ($20)!"
    );
    let l =
        trading_core::ledger::Ledger::rebuild_from_storage(&e.oms.storage().load_all().unwrap());
    assert_eq!(l.realized_trade_pnl(), Usd::from_dollars(20));
}

/// Probe 7 (preserved original passing invariant): Partial fill + TimeoutLanded hedge -> restart -> 1 hedge total!
#[test]
fn probe_07_restart_partial_timeout() {
    let d = tempdir().unwrap();
    let db = d.path().join("test.db");
    let (mut e, a, b) = setup(Storage::open_file(&db).unwrap());
    e.on_tick(T).unwrap();
    let cid = a.placed_requests()[0].client_order_id.clone();
    a.trigger_fill(&cid, q(0.3), p(184.98), true);
    b.with_faults(|f| f.push_place(PlaceFault::TimeoutLanded));
    e.on_tick(T + 1).unwrap();
    drop(e);

    let mut e = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_file(&db).unwrap(),
        Box::new(NoopStrategy),
        T + 2,
    )
    .unwrap();
    attach(&mut e, &a, &b);
    e.on_tick(T + 3).unwrap();
    e.on_tick(T + 4).unwrap();
    assert_eq!(b.placed_requests().len(), 1);
    assert_eq!(e.oms.position("p").unwrap().short_qty, q(0.3));
}

/// Probe 8 (preserved original passing invariant): Pre-submit crash windows (dropped vs landed).
#[test]
fn probe_08_crash_windows() {
    for landed in [false, true] {
        let d = tempdir().unwrap();
        let db = d.path().join("test.db");
        let (mut e, a, b) = setup(Storage::open_file(&db).unwrap());
        let pos = PairPosition::new(
            "p".into(),
            "SOL".into(),
            AssetCategory::Crypto,
            Venue::Bulk,
            Venue::Lighter,
            Usd::from_dollars(185),
            Bps::ZERO,
            T,
        );
        let ord = TrackedOrder::new_pending(
            "cid".into(),
            "p".into(),
            Venue::Bulk,
            "SOL".into(),
            Side::Buy,
            OrderType::Alo,
            OrderRole::EntryMaker,
            false,
            p(184.98),
            q(1.0),
            T,
        )
        .unwrap();
        e.oms.register_presubmit_order(Some(pos), ord, T).unwrap();
        if landed {
            a.set_auto_fill_maker(true);
            a.place_order(&PlaceOrderRequest {
                client_order_id: "cid".into(),
                venue: Venue::Bulk,
                symbol: "SOL".into(),
                side: Side::Buy,
                order_type: OrderType::Alo,
                role: OrderRole::EntryMaker,
                price: p(184.98),
                qty: q(1.0),
                reduce_only: false,
            })
            .unwrap();
        }
        drop(e);
        let mut e = TradingEngine::recover(
            EngineConfig::default(),
            Storage::open_file(&db).unwrap(),
            Box::new(NoopStrategy),
            T + 1,
        )
        .unwrap();
        attach(&mut e, &a, &b);
        assert!(e.oms.has_reconcile_locks());
        e.on_tick(T + 2).unwrap();
        e.on_tick(T + 3).unwrap();
        assert_eq!(b.placed_requests().len(), usize::from(landed));
        assert!(!e.oms.has_reconcile_locks());
        assert!(e.oms.active_orders().is_empty());
    }
}

/// Probe 9 (P0-2): Late fill on an order cancelled via `ClosePair` (after Flat cleared close_intent)
/// MUST NEVER open a non-reduce opposite leg; MUST only reduce risk via `reduce_only`!
#[test]
fn probe_09_late_fill_after_cancel_never_reopens_and_only_reduces() {
    let (mut e, a, b) = setup(Storage::open_in_memory().unwrap());
    e.on_tick(T).unwrap();
    let cid = a.placed_requests()[0].client_order_id.clone();

    e.ems
        .execute_close_pair(&mut e.oms, &e.market, "p", true, "exit".into(), T + 1)
        .unwrap();
    assert_eq!(e.oms.position("p").unwrap().state, PairState::Flat);

    // Late Cancelled report with 0.3 fill arrives TWICE for the old cancelled CID!
    a.set_position("SOL", q(0.3).to_signed());
    let report = OrderReport {
        venue: Venue::Bulk,
        client_order_id: cid,
        exchange_order_id: None,
        status: OrderStatus::Cancelled,
        cum_filled_qty: q(0.3),
        avg_fill_px: p(184.98),
        fee_status: FeeStatus::ConfirmedZero,
        ts_ms: T + 2,
        reason: None,
    };
    for _ in 0..2 {
        e.on_event(CoreEvent::OrderUpdate(report.clone())).unwrap();
    }

    // Opposite venue Lighter MUST have ZERO orders (never re-opens a non-reduce leg!)
    assert_eq!(
        b.placed_requests().len(),
        0,
        "late fill after exit MUST NEVER open an opposite non-reduce leg!"
    );
    // Bulk MUST have received a reduce_only Sell for 0.3 to dispose of the late fill!
    assert_eq!(a.placed_requests().len(), 2);
    assert!(a.placed_requests()[1].reduce_only);
    assert_eq!(a.placed_requests()[1].side, Side::Sell);
    assert_eq!(e.oms.position("p").unwrap().state, PairState::Flat);
}

/// Probe 10 (P1-9): DualTaker Leg-1 Buy MUST use `maker_limit_px` (185.10), NOT Leg-2 `taker_limit_px` (184.90),
/// and execute both legs cleanly!
#[test]
fn probe_10_dual_taker_uses_correct_leg1_and_leg2_limits() {
    let (mut e, a, b) = setup(Storage::open_in_memory().unwrap());
    let mut i = open_sol_intent("p", 1.0);
    if let StrategyIntent::OpenPair {
        ref mut mode,
        ref mut maker_limit_px,
        ..
    } = i
    {
        *mode = PairExecutionMode::DualTaker;
        *maker_limit_px = p(185.10);
    }
    e.ems
        .execute_open_pair(&mut e.oms, &e.market, i, false, T)
        .unwrap();
    assert_eq!(a.placed_requests()[0].price, p(185.10));
    assert_eq!(b.placed_requests().len(), 1);
    assert_eq!(b.placed_requests()[0].price, p(184.90));
    assert_eq!(e.oms.position("p").unwrap().state, PairState::PairedActive);
}

/// Probe 11 (P0-4): Negative serde `Qty`/`Price` MUST be rejected, AND identity mismatch + overfill (10 > 1)
/// MUST be rejected, lock reconcile, and trigger ZERO hedge!
#[test]
fn probe_11_serde_rejects_negative_and_overfill_or_wrong_oid_blocked() {
    assert!(
        serde_json::from_str::<Qty>("-1").is_err(),
        "negative Qty MUST fail deserialization!"
    );
    assert!(
        serde_json::from_str::<Price>("-1").is_err(),
        "negative Price MUST fail deserialization!"
    );

    let (mut e, a, b) = setup(Storage::open_in_memory().unwrap());
    e.on_tick(T).unwrap();
    let cid = a.placed_requests()[0].client_order_id.clone();

    // Wrong OID + 10x overfill -> MUST be rejected, lock reconcile, ZERO Lighter hedge!
    e.on_event(CoreEvent::OrderUpdate(OrderReport {
        venue: Venue::Bulk,
        client_order_id: cid.clone(),
        exchange_order_id: Some("wrong".into()),
        status: OrderStatus::Filled,
        cum_filled_qty: q(10.0),
        avg_fill_px: p(184.98),
        fee_status: FeeStatus::ConfirmedZero,
        ts_ms: T + 2,
        reason: None,
    }))
    .unwrap();
    assert_eq!(
        b.placed_requests().len(),
        0,
        "wrong OID / overfill MUST NOT trigger hedge!"
    );
    assert!(e.oms.has_hard_reconcile_locks());

    // Even with correct OID, overfill (10 > 1) MUST STILL be rejected!
    let real_oid = e.oms.order(&cid).unwrap().exchange_order_id.clone();
    e.on_event(CoreEvent::OrderUpdate(OrderReport {
        venue: Venue::Bulk,
        client_order_id: cid,
        exchange_order_id: real_oid,
        status: OrderStatus::Filled,
        cum_filled_qty: q(10.0),
        avg_fill_px: p(184.98),
        fee_status: FeeStatus::ConfirmedZero,
        ts_ms: T + 3,
        reason: None,
    }))
    .unwrap();
    assert_eq!(
        b.placed_requests().len(),
        0,
        "overfill MUST NEVER trigger hedge!"
    );
    assert!(e.oms.has_hard_reconcile_locks());
}

/// Probe 12 (P0-6): One missing leg + -$174.98 known-leg loss MUST emit independent `ClosePair` risk disposal
/// (without fabricating missing leg's price into `fully_valued_unrealized_pnl`)!
#[test]
fn probe_12_one_missing_leg_with_severe_known_leg_loss_triggers_independent_disposal() {
    let (mut e, a, _) = setup(Storage::open_in_memory().unwrap());
    a.set_auto_fill_maker(true);
    e.on_tick(T).unwrap();
    e.market.on_venue_disconnect(Venue::Lighter);

    let mut m = trading_core::market::MarketState::new(Default::default());
    m.on_book(BookSnapshot {
        venue: Venue::Bulk,
        symbol: "SOL".into(),
        bids: smallvec![BookLevel {
            price: p(9.99),
            qty: q(1.0)
        }],
        asks: smallvec![BookLevel {
            price: p(10.01),
            qty: q(1.0)
        }],
        recv_ms: T + 1,
        seq: 2,
    });
    let val = trading_core::risk::RiskManager::evaluate_valuations(e.oms.positions(), &m, T + 1);
    assert!(!val.all_positions_valued);
    assert_eq!(val.fully_valued_unrealized_pnl, Usd::ZERO);
    assert_eq!(val.partial_known_leg_losses.len(), 1);
    assert!(val.partial_known_leg_losses[0].1 < Usd::from_dollars(-150));

    let (actions, _) = e.risk.evaluate_tick(Usd::ZERO, &e.oms, &m, T + 1);
    // Does NOT fabricate net loss to trip global StopLoss latch, YET independently emits ClosePair!
    assert!(!e.risk.is_halted());
    assert!(
        actions.iter().any(|act| matches!(
            act,
            RiskAction::ClosePair { pair_id, urgent_ioc: true, .. } if pair_id == "p"
        )),
        "severe known-leg loss under missing valuation MUST emit protective ClosePair!"
    );
}

/// Probe 13 (P1-8): Partial fill 0.3 with Reported($0.10) then terminal Filled 1.0 with Missing fee
/// MUST keep `fee_complete == false` until full 1.0 qty has fee coverage!
#[test]
fn probe_13_partial_fee_then_missing_terminal_never_marks_fee_complete() {
    let (mut e, a, _) = setup(Storage::open_in_memory().unwrap());
    e.on_tick(T).unwrap();
    let cid = a.placed_requests()[0].client_order_id.clone();

    for (x, status, fee) in [
        (
            0.3,
            OrderStatus::PartiallyFilled,
            FeeStatus::Reported(Usd::from_cents(10)),
        ),
        (1.0, OrderStatus::Filled, FeeStatus::Missing),
    ] {
        e.on_event(CoreEvent::OrderUpdate(OrderReport {
            venue: Venue::Bulk,
            client_order_id: cid.clone(),
            exchange_order_id: None,
            status,
            cum_filled_qty: q(x),
            avg_fill_px: p(184.98),
            fee_status: fee,
            ts_ms: T + 1,
            reason: None,
        }))
        .unwrap();
    }
    let ord = e.oms.order(&cid).unwrap();
    assert_eq!(ord.fee_covered_qty, q(0.3));
    assert!(
        !ord.fee_complete,
        "terminal order with uncovered 0.7 qty MUST NOT mark fee_complete=true!"
    );
}

/// Probe 14 (P1-10): Fresh book + 1-hour-old STALE funding MUST NOT open a new FundingArb trade!
#[test]
fn probe_14_stale_funding_never_opens_trade() {
    let mut e = TradingEngine::recover(
        Default::default(),
        Storage::open_in_memory().unwrap(),
        Box::new(FundingArbStrategy::new(FundingArbConfig::default())),
        T,
    )
    .unwrap();
    let a = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO);
    let b = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    attach(&mut e, &a, &b);

    let mut f = e.market.funding(Venue::Lighter, "SOL").unwrap().clone();
    f.seq += 1;
    f.rate_1h = Rate::from_f64_lossy(0.001).unwrap();
    e.market.on_funding(f);

    // Refresh books 1 hour later WITHOUT refreshing funding!
    for v in [Venue::Bulk, Venue::Lighter] {
        e.market.on_book(BookSnapshot {
            venue: v,
            symbol: "SOL".into(),
            bids: smallvec![BookLevel {
                price: p(184.98),
                qty: q(500.0)
            }],
            asks: smallvec![BookLevel {
                price: p(185.02),
                qty: q(500.0)
            }],
            recv_ms: T + 3_600_000,
            seq: 2,
        });
    }
    for k in 0..31 {
        e.on_tick(T + 3_600_000 + k).unwrap();
    }
    assert_eq!(
        a.placed_requests().len(),
        0,
        "1h-stale funding MUST NEVER open a position!"
    );
}

/// Probe 15 (P0-1): Account position mismatch reconcile lock MUST block automated non-reduce hedging
/// (Lighter already at -0.3 MUST stay -0.3, NEVER double-hedged to -0.6)!
#[test]
fn probe_15_account_mismatch_reconcile_lock_blocks_double_hedge() {
    let (mut e, a, b) = setup(Storage::open_in_memory().unwrap());
    e.on_tick(T).unwrap();
    let cid = a.placed_requests()[0].client_order_id.clone();

    a.trigger_fill(&cid, q(0.3), p(184.98), true);
    b.set_position("SOL", SignedQty::from_raw(-q(0.3).raw()));
    e.reconcile_snapshots(T + 1).unwrap();
    assert!(e.oms.has_hard_reconcile_locks());

    e.on_tick(T + 2).unwrap();
    assert_eq!(
        b.position("SOL"),
        SignedQty::from_raw(-q(0.3).raw()),
        "AccountPositionMismatch lock MUST block duplicate hedging!"
    );
    assert_eq!(b.placed_requests().len(), 0);
}

/// Probe 16 (P1-7): Live `TradeFill` with empty `fill_id` and `settle_ts_ms == 0` MUST be rejected!
#[test]
fn probe_16_live_trade_fill_rejects_empty_id_and_zero_timestamp() {
    let (mut e, _, _) = setup(Storage::open_in_memory().unwrap());
    let mut f = fill();
    f.settle_ts_ms = 0;
    f.fill_id.clear();
    assert!(
        e.on_event(CoreEvent::TradeFill(f)).is_err(),
        "invalid live TradeFill MUST be rejected!"
    );
    assert_eq!(e.ledger.fill_count(), 0);
}

/// Probe 17 (preserved original passing invariant): +$200 complete profit followed by missing leg
/// MUST NOT falsely latch StopLoss!
#[test]
fn probe_17_peak_then_missing_does_not_false_latch() {
    let (mut e, a, _) = setup(Storage::open_in_memory().unwrap());
    a.set_auto_fill_maker(true);
    e.on_tick(T).unwrap();

    let mut m = trading_core::market::MarketState::new(Default::default());
    for (v, x) in [(Venue::Bulk, 385.0), (Venue::Lighter, 185.0)] {
        m.on_book(BookSnapshot {
            venue: v,
            symbol: "SOL".into(),
            bids: smallvec![BookLevel {
                price: p(x - 0.01),
                qty: q(1.0)
            }],
            asks: smallvec![BookLevel {
                price: p(x + 0.01),
                qty: q(1.0)
            }],
            recv_ms: T + 1,
            seq: 2,
        });
    }
    e.risk.evaluate_tick(Usd::ZERO, &e.oms, &m, T + 1);
    m.on_venue_disconnect(Venue::Lighter);
    e.risk.evaluate_tick(Usd::ZERO, &e.oms, &m, T + 2);
    assert!(!e.risk.is_halted());
}

/// Probe 18 (P0-5): Even if a crash splits `funding_settlements` from `positions`, startup recovery
/// MUST deterministically reconcile `PairPosition::accrued_funding_usd` from authoritative Ledger!
#[test]
fn probe_18_crash_between_funding_commits_converges_on_recovery() {
    let d = tempdir().unwrap();
    let db = d.path().join("test.db");
    let (mut e, a, _) = setup(Storage::open_file(&db).unwrap());
    a.set_auto_fill_maker(true);
    e.on_tick(T).unwrap();

    // Simulate legacy split crash where only `funding_settlements` committed before drop!
    e.ledger
        .ingest_funding_settlement(e.oms.storage_mut(), fs())
        .unwrap();
    drop(e);

    let mut e = TradingEngine::recover(
        Default::default(),
        Storage::open_file(&db).unwrap(),
        Box::new(NoopStrategy),
        T + 2,
    )
    .unwrap();
    // Replay funding event after recovery -> idempotent AND position accrued_funding converges to -$200!
    e.on_event(CoreEvent::FundingSettlement(fs())).unwrap();
    assert_eq!(e.ledger.total_funding(), Usd::from_dollars(-200));
    assert_eq!(
        e.oms.position("p").unwrap().accrued_funding_usd,
        Usd::from_dollars(-200),
        "startup recovery MUST reconcile PairPosition funding from authoritative Ledger!"
    );
}

/// Probe 19 (P0-1): Pre-existing -$200 funding loss MUST latch StopLoss BEFORE polling discovers
/// a Maker fill, so ZERO non-reduce hedge is sent on Lighter (only reduce_only close on Bulk)!
#[test]
fn probe_19_stop_loss_latches_before_poll_prevents_non_reduce_hedge() {
    let (mut e, a, b) = setup(Storage::open_in_memory().unwrap());
    e.on_tick(T).unwrap();
    let cid = a.placed_requests()[0].client_order_id.clone();

    e.on_event(CoreEvent::FundingSettlement(fs())).unwrap();
    a.trigger_fill(&cid, q(1.0), p(184.98), true);
    e.on_tick(T + 2).unwrap();

    assert!(e.risk.is_halted());
    assert_eq!(
        b.placed_requests().len(),
        0,
        "StopLoss MUST latch BEFORE polling so Lighter receives ZERO non-reduce hedge!"
    );
    // Bulk receives reduce_only Sell to flatten the 1.0 SOL fill!
    assert_eq!(a.placed_requests().len(), 2);
    assert!(a.placed_requests()[1].reduce_only);
    assert_eq!(a.placed_requests()[1].side, Side::Sell);
}

/// Additional targeted regression covering P1-9 (`ReduceLeg` single-leg reduction + `maker_exit_enabled`)
/// and P0-4 (`ScaleIn` gross/venue caps & in-flight reservation) and P0-3 (`seq` regression).
#[test]
fn extra_reduce_leg_maker_exit_seq_regression_and_scale_in_caps() {
    let (mut e, a, _b) = setup(Storage::open_in_memory().unwrap());
    a.set_auto_fill_maker(true);
    e.on_tick(T).unwrap();
    assert_eq!(e.oms.position("p").unwrap().long_qty, q(1.0));
    assert_eq!(e.oms.position("p").unwrap().short_qty, q(1.0));

    // 1. ReduceLeg reduces ONLY 0.4 on Bulk long leg, leaving Lighter short leg at 1.0!
    e.ems
        .execute_reduce_leg(
            &mut e.oms,
            &e.market,
            "p",
            Venue::Bulk,
            "SOL",
            Side::Sell,
            q(0.4),
            true,
            T + 100,
        )
        .unwrap();
    assert_eq!(e.oms.position("p").unwrap().long_qty, q(0.6));
    assert_eq!(e.oms.position("p").unwrap().short_qty, q(1.0));

    // 2. Sequence regression in MarketState is ignored!
    e.market.on_book(BookSnapshot {
        venue: Venue::Bulk,
        symbol: "SOL".into(),
        bids: smallvec![BookLevel {
            price: p(185.0),
            qty: q(500.0)
        }],
        asks: smallvec![BookLevel {
            price: p(185.04),
            qty: q(500.0)
        }],
        recv_ms: T + 200,
        seq: 10,
    });
    e.market.on_book(BookSnapshot {
        venue: Venue::Bulk,
        symbol: "SOL".into(),
        bids: smallvec![BookLevel {
            price: p(180.0),
            qty: q(500.0)
        }],
        asks: smallvec![BookLevel {
            price: p(180.04),
            qty: q(500.0)
        }],
        recv_ms: T + 201,
        seq: 5, // older seq!
    });
    assert_eq!(
        e.market.book_raw(Venue::Bulk, "SOL").unwrap().best_bid(),
        Some(p(185.0))
    );

    // 3. Risk check_intent rejects invalid OpenPair (same venue) and ScaleIn exceeding max_gross_notional!
    let mut bad_open = open_sol_intent("bad", 1.0);
    if let StrategyIntent::OpenPair {
        ref mut short_venue,
        ..
    } = bad_open
    {
        *short_venue = Venue::Bulk;
    }
    assert!(matches!(
        e.risk.check_intent(&bad_open, &e.oms, &e.market, T + 200),
        RiskDecision::Veto(_)
    ));

    // 4. maker_exit_enabled places passive ALO CloseMaker on non-urgent close!
    let mut ems_cfg = trading_core::ems::EmsConfig::default();
    ems_cfg.maker_exit_enabled = true;
    let mut cfg = EngineConfig::default();
    cfg.ems = ems_cfg;
    let mut e2 =
        TradingEngine::recover(cfg, Storage::open_in_memory().unwrap(), Box::new(Demo), T).unwrap();
    let a2 = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_int(3));
    let b2 = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    attach(&mut e2, &a2, &b2);
    a2.set_auto_fill_maker(true);
    e2.on_tick(T).unwrap();
    a2.set_auto_fill_maker(false);
    e2.ems
        .execute_close_pair(
            &mut e2.oms,
            &e2.market,
            "p",
            false,
            "passive_exit".into(),
            T + 10,
        )
        .unwrap();
    let last_bulk = a2.placed_requests().last().unwrap().clone();
    assert_eq!(last_bulk.order_type, OrderType::Alo);
    assert_eq!(last_bulk.role, OrderRole::CloseMaker);
    assert!(last_bulk.reduce_only);
}

#[test]
fn trade_first_then_order_poll_page_and_restart_is_one_execution() {
    let dir = tempdir().unwrap();
    let db = dir.path().join("trades.db");
    let (mut e, a, b) = setup(Storage::open_file(&db).unwrap());
    e.on_tick(T).unwrap();
    let cid = a.placed_requests()[0].client_order_id.clone();
    a.trigger_fill(&cid, q(0.4), p(184.98), true);
    let trade = a.fetch_fills_page(None, 1).unwrap().fills.remove(0);
    e.on_event(CoreEvent::TradeFill(trade.clone())).unwrap();
    assert_eq!(b.placed_requests().len(), 1);
    assert_eq!(e.oms.position("p").unwrap().short_qty, q(0.4));
    assert_eq!(e.ledger.fill_count(), 2);
    let fees = e.ledger.total_fees();
    assert!(fees > Usd::ZERO);
    drop(e);
    let (mut e, _, _) = setup(Storage::open_file(&db).unwrap());
    attach(&mut e, &a, &b);
    e.on_event(CoreEvent::TradeFill(trade)).unwrap();
    e.on_tick(T + 1).unwrap();
    assert_eq!(e.ledger.fill_count(), 2);
    assert_eq!(e.ledger.total_fees(), fees);
    assert_eq!(b.placed_requests().len(), 1);
    assert_eq!(e.oms.order(&cid).unwrap().hedged_qty, q(0.4));
}

#[test]
fn fee_only_terminal_upgrade_books_only_uncovered_delta() {
    let (mut e, a, _) = setup(Storage::open_in_memory().unwrap());
    e.on_tick(T).unwrap();
    let cid = a.placed_requests()[0].client_order_id.clone();
    for (qty, fee) in [
        (0.3, FeeStatus::Reported(Usd::from_cents(10))),
        (1., FeeStatus::Missing),
        (1., FeeStatus::Reported(Usd::from_cents(25))),
        (1., FeeStatus::Reported(Usd::from_cents(25))),
    ] {
        e.on_event(CoreEvent::OrderUpdate(OrderReport {
            venue: Venue::Bulk,
            client_order_id: cid.clone(),
            exchange_order_id: None,
            status: if qty < 1. {
                OrderStatus::PartiallyFilled
            } else {
                OrderStatus::Filled
            },
            cum_filled_qty: q(qty),
            avg_fill_px: p(184.98),
            fee_status: fee,
            ts_ms: T + 1,
            reason: None,
        }))
        .unwrap();
    }
    assert!(e.oms.order(&cid).unwrap().fee_complete);
    assert_eq!(
        e.oms.position("p").unwrap().realized_fees_usd,
        Usd::from_cents(25)
    );
    assert_eq!(e.ledger.total_fees(), Usd::from_cents(25));
    let recovered =
        trading_core::ledger::Ledger::rebuild_from_storage(&e.oms.storage().load_all().unwrap());
    assert_eq!(recovered.total_fees(), Usd::from_cents(25));
    assert_eq!(recovered.fill_count(), 4);
}

#[test]
fn old_generation_late_fill_does_not_close_reopened_pair() {
    let (mut e, a, b) = setup(Storage::open_in_memory().unwrap());
    e.on_tick(T).unwrap();
    let old = a.placed_requests()[0].client_order_id.clone();
    e.ems
        .execute_close_pair(&mut e.oms, &e.market, "p", true, "exit".into(), T + 1)
        .unwrap();
    a.set_auto_fill_maker(true);
    e.ems
        .execute_open_pair(
            &mut e.oms,
            &e.market,
            open_sol_intent("p", 1.),
            false,
            T + 2,
        )
        .unwrap();
    a.set_position("SOL", q(1.3).to_signed());
    e.on_event(CoreEvent::OrderUpdate(OrderReport {
        venue: Venue::Bulk,
        client_order_id: old,
        exchange_order_id: None,
        status: OrderStatus::Cancelled,
        cum_filled_qty: q(0.3),
        avg_fill_px: p(184.98),
        fee_status: FeeStatus::ConfirmedZero,
        ts_ms: T + 3,
        reason: None,
    }))
    .unwrap();
    assert_eq!(a.position("SOL"), q(1.).to_signed());
    assert_eq!(b.placed_requests().len(), 1);
    assert_eq!(e.oms.position("p").unwrap().state, PairState::PairedActive);
    assert_eq!(a.placed_requests().last().unwrap().qty, q(0.3));
    assert!(a.placed_requests().last().unwrap().reduce_only);
}

#[test]
fn duplicate_rows_cursor_cycle_and_conflict_hold() {
    let (mut e, _, _) = setup(Storage::open_in_memory().unwrap());
    let mut page = FillPage {
        has_more: true,
        has_missing_fields: false,
        next_cursor: Some("A".into()),
        fills: vec![fill(), fill()],
    };
    for (token, advance) in [
        (Some("A"), true),
        (Some("B"), true),
        (Some("A"), false),
        (None, false),
    ] {
        page.next_cursor = token.map(String::from);
        assert_eq!(
            e.ledger
                .ingest_fills_page(e.oms.storage_mut(), Venue::Bulk, page.clone(), T)
                .unwrap()
                .watermark_advanced,
            advance
        );
    }
    page.next_cursor = Some("C".into());
    page.fills[1].fee_status = FeeStatus::ConfirmedZero;
    let result = e
        .ledger
        .ingest_fills_page(e.oms.storage_mut(), Venue::Bulk, page, T)
        .unwrap();
    assert_eq!(result.fee_conflicts, 1);
    assert!(!result.watermark_advanced);
    let db = e.oms.storage().load_all().unwrap();
    assert_eq!(db.fills.len(), 1);
    assert_eq!(db.watermarks[0].cursor.as_deref(), Some("B"));
    assert_eq!(db.fills[0].fee_status, fill().fee_status);
}

#[test]
fn symbol_dependency_disconnect_rejects_delayed_book() {
    let (mut e, a, _) = setup(Storage::open_in_memory().unwrap());
    e.on_tick(T).unwrap();
    let book = e.market.book_raw(Venue::Lighter, "SOL").unwrap().clone();
    e.on_event(CoreEvent::SymbolFeedDisconnected {
        venue: Venue::Lighter,
        symbol: "SOL".into(),
        ts_ms: T + 1,
        reason: "lost".into(),
    })
    .unwrap();
    assert_eq!(a.open_order_count(), 0);
    e.on_event(CoreEvent::Book(book)).unwrap();
    assert!(e
        .market
        .check_book_usable(Venue::Lighter, "SOL", T + 2)
        .is_err());
    assert!(e.market.funding(Venue::Lighter, "SOL").is_none());
}

#[test]
fn stop_loss_persist_failure_still_cancels() {
    let (mut e, a, b) = setup(Storage::open_in_memory().unwrap());
    e.on_tick(T).unwrap();
    e.on_event(CoreEvent::FundingSettlement(fs())).unwrap();
    e.oms.storage().fault_hook().fail_next(1);
    assert!(e.on_tick(T + 2).is_err());
    assert!(e.risk.is_halted());
    assert!(
        e.oms
            .storage()
            .load_all()
            .unwrap()
            .stop_loss
            .unwrap()
            .latched
    );
    assert_eq!(a.open_order_count(), 0);
    assert!(b.placed_requests().is_empty());
}

#[test]
fn page_walk_and_true_termination_resume_without_rewind() {
    let (mut e, a, _) = setup(Storage::open_in_memory().unwrap());
    for i in 0..5 {
        let mut row = fill();
        row.fill_id = format!("id{i}");
        a.push_external_fill(row);
    }
    let first = e.backfill_fills_page(Venue::Bulk, 2, T).unwrap().unwrap();
    assert!(first.complete && first.watermark_advanced);
    assert_eq!(first.new_fills, 5);
    let next = e
        .backfill_fills_page(Venue::Bulk, 2, T + 1)
        .unwrap()
        .unwrap();
    assert!(next.complete && !next.watermark_advanced);
    assert_eq!(next.new_fills, 0);
    assert_eq!(
        e.ledger.watermark(Venue::Bulk).unwrap().cursor.as_deref(),
        Some("5")
    );
}

#[test]
fn scale_in_rechecks_direction_and_gross_cap() {
    let (mut e, a, _) = setup(Storage::open_in_memory().unwrap());
    a.set_auto_fill_maker(true);
    e.on_tick(T).unwrap();
    let mut intent = StrategyIntent::ScaleIn {
        pair_id: "p".into(),
        symbol: "SOL".into(),
        venue: Venue::Bulk,
        side: Side::Sell,
        qty: q(1.),
        limit_px: p(184.98),
        reason: "test".into(),
    };
    assert!(matches!(
        e.risk.check_intent(&intent, &e.oms, &e.market, T),
        RiskDecision::Veto(_)
    ));
    if let StrategyIntent::ScaleIn { side, .. } = &mut intent {
        *side = Side::Buy;
    }
    assert_eq!(
        e.risk.check_intent(&intent, &e.oms, &e.market, T),
        RiskDecision::Allow
    );
    let risk = trading_core::risk::RiskManager::new(
        trading_core::risk::RiskConfig {
            max_gross_notional: Usd::from_dollars(600),
            ..Default::default()
        },
        None,
    );
    assert_eq!(
        risk.check_intent(&intent, &e.oms, &e.market, T),
        RiskDecision::Veto("scale_exceeds_max_gross_notional".into())
    );
}

mod round2 {
    use super::*;
    #[test]
    fn unmatched_then_bound() {
        let d = tempdir().unwrap();
        let db = d.path().join("x.db");
        let (mut e, a, b) = setup(Storage::open_file(&db).unwrap());
        e.on_tick(T).unwrap();
        let cid = a.placed_requests()[0].client_order_id.clone();
        a.trigger_fill(&cid, q(0.4), p(184.98), true);
        let trade = a.fetch_fills_page(None, 1).unwrap().fills.remove(0);
        let fee = trade.fee_status.fee_usd_or_zero();
        let mut orphan = trade.clone();
        orphan.client_order_id = None;
        orphan.exchange_order_id = None;
        e.on_event(CoreEvent::TradeFill(orphan)).unwrap();
        e.on_event(CoreEvent::TradeFill(trade)).unwrap();
        e.on_tick(T + 1).unwrap();
        assert_eq!(b.placed_requests().len(), 1);
        assert_eq!(e.ledger.total_fees(), fee);
        drop(e);
        let (e, _, _) = setup(Storage::open_file(&db).unwrap());
        assert_eq!(e.ledger.total_fees(), fee);
    }
    #[test]
    fn absent_gateway() {
        let mut e = TradingEngine::recover(
            Default::default(),
            Storage::open_in_memory().unwrap(),
            Box::new(Demo),
            T,
        )
        .unwrap();
        let a = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO);
        let b = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
        e.register_gateway(Arc::new(a.clone()));
        seed_books_and_funding(&mut e, &a, &b, "SOL", 185., T, 1);
        a.set_auto_fill_maker(true);
        e.on_tick(T).unwrap();
        assert_eq!(a.position("SOL"), SignedQty::ZERO);
        assert!(a.placed_requests().is_empty());
        assert!(e.oms.positions().is_empty());
        assert!(!e.oms.has_reconcile_locks());
    }
    #[test]
    fn delayed_event_after_aging() {
        let (mut e, a, b) = setup(Storage::open_in_memory().unwrap());
        e.on_tick(T).unwrap();
        let cid = a.placed_requests()[0].client_order_id.clone();
        a.trigger_fill(&cid, q(0.4), p(184.98), true);
        let trade = a.fetch_fills_page(None, 1).unwrap().fills.remove(0);
        e.on_event(CoreEvent::FundingSettlement(FundingSettlement {
            amount_usd: Usd::ZERO,
            settle_ts_ms: T + 60000,
            ..fs()
        }))
        .unwrap();
        assert!(e
            .market
            .check_book_usable(Venue::Lighter, "SOL", T + 60000)
            .is_err());
        e.on_event(CoreEvent::TradeFill(trade)).unwrap();
        assert!(b.placed_requests().is_empty());
        assert_eq!(a.open_order_count(), 0);
    }
    #[test]
    fn known_leg_real() {
        let (mut e, a, b) = setup(Storage::open_in_memory().unwrap());
        a.set_auto_fill_maker(true);
        e.on_tick(T).unwrap();
        e.market = trading_core::market::MarketState::new(Default::default());
        a.set_book("SOL", p(9.99), p(10.01), q(100.));
        e.market.on_book(BookSnapshot {
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            bids: smallvec![BookLevel {
                price: p(9.99),
                qty: q(1.)
            }],
            asks: smallvec![BookLevel {
                price: p(10.01),
                qty: q(1.)
            }],
            recv_ms: T + 1,
            seq: 2,
        });
        e.on_tick(T + 1).unwrap();
        assert_eq!(a.position("SOL"), SignedQty::ZERO);
        assert!(e.oms.position("p").unwrap().close_intent_active);
        seed_books_and_funding(&mut e, &a, &b, "SOL", 185., T + 2, 3);
        e.on_tick(T + 2).unwrap();
        assert_eq!(b.position("SOL"), SignedQty::ZERO);
    }
    #[test]
    fn prior_generation_trade_with_pair() {
        let (mut e, a, b) = setup(Storage::open_in_memory().unwrap());
        e.on_tick(T).unwrap();
        let old = a.placed_requests()[0].client_order_id.clone();
        e.ems
            .execute_close_pair(&mut e.oms, &e.market, "p", true, "exit".into(), T + 1)
            .unwrap();
        a.set_auto_fill_maker(true);
        e.ems
            .execute_open_pair(
                &mut e.oms,
                &e.market,
                open_sol_intent("p", 1.),
                false,
                T + 2,
            )
            .unwrap();
        a.set_position("SOL", q(1.3).to_signed());
        let f = FillRecord {
            client_order_id: Some(old),
            pair_id: Some("p".into()),
            symbol: "SOL".into(),
            exchange_order_id: None,
            qty: q(0.3),
            price: p(184.98),
            ..fill()
        };
        e.on_event(CoreEvent::TradeFill(f.clone())).unwrap();
        e.on_event(CoreEvent::TradeFill(f)).unwrap();
        assert_eq!(a.position("SOL"), q(1.).to_signed());
        assert_eq!(e.oms.position("p").unwrap().long_qty, q(1.));
        assert!(a.placed_requests().last().unwrap().reduce_only);
        assert!(!e.oms.has_reconcile_locks());
        assert_eq!(b.placed_requests().len(), 1);
    }
    fn passive() -> (TradingEngine, SimExchange, SimExchange) {
        let (mut e, a, b) = setup(Storage::open_in_memory().unwrap());
        a.set_auto_fill_maker(true);
        e.on_tick(T).unwrap();
        a.set_auto_fill_maker(false);
        e.ems
            .execute_close_pair(&mut e.oms, &e.market, "p", false, "decay".into(), T + 1)
            .unwrap();
        (e, a, b)
    }
    #[test]
    fn partial_close_unpairs() {
        let (mut e, a, b) = passive();
        let id = a.placed_requests()[1].client_order_id.clone();
        a.trigger_fill(&id, q(0.3), p(185.02), true);
        e.on_tick(T + 2).unwrap();
        assert_eq!(a.position("SOL"), q(0.7).to_signed());
        assert_eq!(b.position("SOL"), SignedQty::from_raw(-q(0.7).raw()));
        assert_eq!(b.placed_requests()[1].qty, q(0.3));
        assert!(b.placed_requests()[1].reduce_only);
    }
    #[test]
    fn passive_stop() {
        let (mut e, a, b) = passive();
        e.on_event(CoreEvent::FundingSettlement(fs())).unwrap();
        e.on_tick(T + 2).unwrap();
        assert!(e.risk.is_halted());
        assert_eq!(a.open_order_count(), 0);
        assert_eq!(b.placed_requests().len(), 2);
        assert!(e.oms.position("p").unwrap().close_urgent_ioc);
        assert_eq!(a.position("SOL"), SignedQty::ZERO);
        assert_eq!(b.position("SOL"), SignedQty::ZERO);
        assert!(!a.cancel_requests().is_empty());
    }
    #[test]
    fn funding_generation_restart() {
        let d = tempdir().unwrap();
        let db = d.path().join("x.db");
        let (mut e, a, _) = setup(Storage::open_file(&db).unwrap());
        a.set_auto_fill_maker(true);
        e.on_tick(T).unwrap();
        e.on_event(CoreEvent::FundingSettlement(FundingSettlement {
            amount_usd: Usd::from_dollars(5),
            ..fs()
        }))
        .unwrap();
        e.ems
            .execute_close_pair(&mut e.oms, &e.market, "p", true, "exit".into(), T + 2)
            .unwrap();
        e.ems
            .execute_open_pair(
                &mut e.oms,
                &e.market,
                open_sol_intent("p", 1.),
                false,
                T + 3,
            )
            .unwrap();
        assert_eq!(e.oms.position("p").unwrap().accrued_funding_usd, Usd::ZERO);
        drop(e);
        let (e, _, _) = setup(Storage::open_file(&db).unwrap());
        assert_eq!(e.oms.position("p").unwrap().accrued_funding_usd, Usd::ZERO);
        assert!(e
            .oms
            .positions()
            .values()
            .any(|p| p.pair_id != "p" && p.accrued_funding_usd == Usd::from_dollars(5)));
        assert_eq!(e.ledger.total_funding(), Usd::from_dollars(5));
    }
    #[test]
    fn locked_restart() {
        let d = tempdir().unwrap();
        let db = d.path().join("x.db");
        let (mut e, a, b) = setup(Storage::open_file(&db).unwrap());
        e.on_tick(T).unwrap();
        let cid = a.placed_requests()[0].client_order_id.clone();
        a.trigger_fill(&cid, q(0.3), p(184.98), true);
        b.set_position("SOL", SignedQty::from_raw(-q(0.3).raw()));
        e.reconcile_snapshots(T + 1).unwrap();
        drop(e);
        let (mut e, _, _) = setup(Storage::open_file(&db).unwrap());
        attach(&mut e, &a, &b);
        e.on_tick(T + 3).unwrap();
        assert!(e.oms.has_hard_reconcile_locks());
        assert!(b.placed_requests().is_empty());
    }
    #[test]
    fn forged_bundle() {
        let mut m = Demo.metadata();
        m.evidence_status = EvidenceStatus::LiveValidated;
        m.evidence_bundle = Some(trading_core::strategies::VerifiedEvidenceBundle {
            live_trade_count: 500,
            net_markout_bps_x10: 14,
            realized_net_pnl_cents: 100,
            audit_artifact_ref: "fake".into(),
        });
        assert!(trading_core::strategies::check_production_graduation_gate(&m, true).is_err());
    }
    #[test]
    fn history_retry_engine() {
        let d = tempdir().unwrap();
        let db = d.path().join("x.db");
        let (mut e, a, _) = setup(Storage::open_file(&db).unwrap());
        a.push_external_fill(fill());
        e.oms.storage().fault_hook().fail_next(1);
        assert!(e.backfill_fills_page(Venue::Bulk, 1, T).is_err());
        assert_eq!(e.ledger.fill_count(), 0);
        assert!(e.ledger.watermark(Venue::Bulk).is_none());
        assert!(
            e.backfill_fills_page(Venue::Bulk, 1, T + 1)
                .unwrap()
                .unwrap()
                .complete
        );
        drop(e);
        let (mut e, _, _) = setup(Storage::open_file(&db).unwrap());
        e.register_gateway(Arc::new(a));
        e.backfill_fills_page(Venue::Bulk, 1, T + 2).unwrap();
        assert_eq!(e.ledger.fill_count(), 1);
    }
    #[test]
    fn stale_vs_fresh() {
        for fresh in [false, true] {
            let t = T + 3600000;
            let mut e = TradingEngine::recover(
                Default::default(),
                Storage::open_in_memory().unwrap(),
                Box::new(FundingArbStrategy::new(Default::default())),
                T,
            )
            .unwrap();
            let a = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO);
            let b = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
            attach(&mut e, &a, &b);
            if fresh {
                seed_books_and_funding(&mut e, &a, &b, "SOL", 185., t, 2);
            }
            let mut f = e.market.funding(Venue::Lighter, "SOL").unwrap().clone();
            f.seq += 1;
            f.rate_1h = Rate::from_f64_lossy(0.001).unwrap();
            e.market.on_funding(f);
            for v in [Venue::Bulk, Venue::Lighter] {
                e.market.on_book(BookSnapshot {
                    venue: v,
                    symbol: "SOL".into(),
                    bids: smallvec![BookLevel {
                        price: p(184.98),
                        qty: q(500.)
                    }],
                    asks: smallvec![BookLevel {
                        price: p(185.02),
                        qty: q(500.)
                    }],
                    recv_ms: t,
                    seq: 3,
                });
            }
            for k in 0..31 {
                e.on_tick(t + k).unwrap();
            }
            assert_eq!(a.placed_requests().len(), usize::from(fresh));
        }
    }

    #[test]
    fn partial_restart_second_fill_then_timeout() {
        let dir = tempdir().unwrap();
        let db = dir.path().join("exit.db");
        let (mut e, a, b) = setup(Storage::open_file(&db).unwrap());
        a.set_auto_fill_maker(true);
        e.on_tick(T).unwrap();
        a.set_auto_fill_maker(false);
        e.ems
            .execute_close_pair(&mut e.oms, &e.market, "p", false, "decay".into(), T + 1)
            .unwrap();
        let cid = a.placed_requests()[1].client_order_id.clone();
        a.trigger_fill(&cid, q(0.3), p(185.02), true);
        e.on_tick(T + 2).unwrap();
        drop(e);
        let (mut e, _, _) = setup(Storage::open_file(&db).unwrap());
        attach(&mut e, &a, &b);
        a.trigger_fill(&cid, q(0.2), p(185.02), true);
        e.on_tick(T + 3).unwrap();
        assert_eq!(b.placed_requests()[2].qty, q(0.2));
        assert_eq!(a.position("SOL"), q(0.5).to_signed());
        assert_eq!(b.position("SOL"), -q(0.5).to_signed());
        seed_books_and_funding(&mut e, &a, &b, "SOL", 185., T + 9000, 3);
        e.on_tick(T + 9000).unwrap();
        assert_eq!(a.position("SOL"), SignedQty::ZERO);
        assert_eq!(b.position("SOL"), SignedQty::ZERO);
        assert_eq!(a.open_order_count(), 0);
        assert_eq!(b.placed_requests().last().unwrap().qty, q(0.5));
    }
    #[test]
    fn stop_cancel_race_clips_residual() {
        let (mut e, a, b) = passive();
        a.with_faults(|f| {
            f.push_cancel(trading_core::sim::CancelFault::RaceFill {
                fill_qty: q(0.4),
                fill_px: p(185.02),
            })
        });
        e.on_event(CoreEvent::FundingSettlement(fs())).unwrap();
        e.on_tick(T + 2).unwrap();
        assert_eq!(a.placed_requests().len(), 3);
        assert_eq!(a.placed_requests()[2].qty, q(0.6));
        assert_eq!(b.placed_requests().len(), 2);
        assert_eq!(a.position("SOL"), SignedQty::ZERO);
        assert_eq!(b.position("SOL"), SignedQty::ZERO);
        assert!(e.oms.active_orders().is_empty());
    }
    #[test]
    fn pending_cancel_stop_waits_for_resolution() {
        let (mut e, a, b) = passive();
        a.with_faults(|f| f.push_cancel(trading_core::sim::CancelFault::PendingCancel));
        e.on_event(CoreEvent::FundingSettlement(fs())).unwrap();
        e.on_tick(T + 2).unwrap();
        assert!(e.risk.is_halted());
        assert!(e.oms.position("p").unwrap().close_urgent_ioc);
        assert_eq!(b.placed_requests().len(), 1);
        e.on_tick(T + 4000).unwrap();
        assert_eq!(a.position("SOL"), SignedQty::ZERO);
        assert_eq!(b.position("SOL"), SignedQty::ZERO);
    }
    #[test]
    fn orphan_failure_retry_then_unbound_redelivery() {
        let (mut e, a, b) = setup(Storage::open_in_memory().unwrap());
        e.on_tick(T).unwrap();
        let cid = a.placed_requests()[0].client_order_id.clone();
        a.trigger_fill(&cid, q(0.4), p(184.98), true);
        let trade = a.fetch_fills_page(None, 1).unwrap().fills.remove(0);
        let mut orphan = trade.clone();
        orphan.client_order_id = None;
        orphan.exchange_order_id = None;
        e.on_event(CoreEvent::TradeFill(orphan.clone())).unwrap();
        e.oms.storage().fault_hook().fail_next(1);
        assert!(e.on_event(CoreEvent::TradeFill(trade.clone())).is_err());
        assert_eq!(e.oms.storage().load_all().unwrap().fills.len(), 1);
        e.on_event(CoreEvent::TradeFill(trade.clone())).unwrap();
        e.on_event(CoreEvent::TradeFill(orphan)).unwrap();
        assert!(b.placed_requests().is_empty());
        assert!(e.oms.has_hard_reconcile_locks());
        assert_eq!(e.ledger.fill_count(), 1);
        assert_eq!(e.ledger.total_fees(), trade.fee_status.fee_usd_or_zero());
        assert_eq!(e.oms.storage().load_all().unwrap().fills.len(), 1);
    }
    #[test]
    fn overfill_isolated_valid_oid() {
        let (mut e, a, b) = setup(Storage::open_in_memory().unwrap());
        e.on_tick(T).unwrap();
        let o = e
            .oms
            .order(&a.placed_requests()[0].client_order_id)
            .unwrap();
        assert!(!e.oms.has_reconcile_locks());
        e.on_event(CoreEvent::OrderUpdate(OrderReport {
            venue: o.venue,
            client_order_id: o.client_order_id.clone(),
            exchange_order_id: o.exchange_order_id.clone(),
            status: OrderStatus::Filled,
            cum_filled_qty: q(10.),
            avg_fill_px: p(184.98),
            fee_status: FeeStatus::ConfirmedZero,
            ts_ms: T + 1,
            reason: None,
        }))
        .unwrap();
        assert!(e.oms.has_hard_reconcile_locks());
        assert!(b.placed_requests().is_empty());
        assert_eq!(e.ledger.fill_count(), 0);
    }
    #[test]
    fn mon_real_config_cost_boundary() {
        let parsed =
            FundingArbConfig::from_arb5_toml_str(include_str!("../../config/arb5_funding.toml"));
        for cfg in [FundingArbConfig::default(), parsed] {
            assert_eq!(cfg.max_rt_cost_bps, Bps::from_int(25));
            assert_eq!(cfg.min_persistence_ticks, 30);
            assert_eq!(cfg.min_bottleneck_top5_usd, Usd::from_dollars(5000));
            assert_eq!(cfg.max_slice_notional, Usd::from_dollars(250));
            assert_eq!(cfg.exit_confirm_ticks, 300);
            assert!(cfg.rwa_rth_only && cfg.maker_exit_enabled && cfg.scale_in_enabled);
            for (bulk_half, lighter_half, expected, allow) in [
                (0.02, 0.02, 129.5, false),
                (0.00259, 0.00259, 25.04, false),
                (0.00255, 0.00260, 25.0, true),
                (0.00258, 0.00258, 24.98, true),
            ] {
                let bulk = cfg.fees[Venue::Bulk.idx()];
                let lighter = cfg.fees[Venue::Lighter.idx()];
                let cost = bulk.maker_bps(AssetCategory::Crypto)
                    + lighter.taker_bps(AssetCategory::Crypto)
                    + bulk.taker_bps(AssetCategory::Crypto)
                    + lighter.taker_bps(AssetCategory::Crypto);
                let slip = p(5. + lighter_half).bps_diff_from(p(5.)).unwrap();
                let bulk_exit = p(5. - bulk_half).bps_diff_from(p(5.)).unwrap().abs();
                let total = cost
                    + cfg.lighter_taker_latency_cost_bps
                    + cfg.lighter_taker_latency_cost_bps
                    + slip
                    + slip
                    + bulk_exit;
                assert_eq!(total, Bps::from_f64_lossy(expected).unwrap());
                assert_eq!(total <= cfg.max_rt_cost_bps, allow);
                let mut e = TradingEngine::recover(
                    Default::default(),
                    Storage::open_in_memory().unwrap(),
                    Box::new(FundingArbStrategy::new(cfg.clone())),
                    T,
                )
                .unwrap();
                let a = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
                let b = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
                a.set_auto_fill_maker(true);
                for (ex, half) in [(&a, bulk_half), (&b, lighter_half)] {
                    e.register_gateway(Arc::new(ex.clone()));
                    ex.set_book("MON", p(5. - half), p(5. + half), q(2000.));
                }
                // A quarantined book must recover before the persistence window starts.
                seed_books_and_funding(&mut e, &a, &b, "MON", 5., T, 1);
                let mut jump = e.market.book_raw(Venue::Bulk, "MON").unwrap().clone();
                jump.seq = 2;
                jump.recv_ms = T + 1;
                jump.bids[0].price = p(5.24);
                jump.asks[0].price = p(5.26);
                e.on_event(CoreEvent::Book(jump)).unwrap();
                assert!(e.market.is_quarantined(Venue::Bulk, "MON"));
                for k in 1..=3 {
                    seed_books_and_funding(&mut e, &a, &b, "MON", 5., T + k, k as u64 + 2);
                }
                assert!(!e.market.is_quarantined(Venue::Bulk, "MON"));
                for (ex, half) in [(&a, bulk_half), (&b, lighter_half)] {
                    ex.set_book("MON", p(5. - half), p(5. + half), q(2000.));
                }
                for k in 1..=30 {
                    let t = T + k as i64 * 1000;
                    let seq = k + 5;
                    for (venue, half) in [(Venue::Bulk, bulk_half), (Venue::Lighter, lighter_half)]
                    {
                        e.on_event(CoreEvent::Funding(FundingSnapshot {
                            venue,
                            symbol: "MON".into(),
                            category: AssetCategory::Crypto,
                            rate_1h: Rate::from_f64_lossy(if venue == Venue::Bulk {
                                -0.0005
                            } else {
                                0.0005
                            })
                            .unwrap(),
                            mark_px: p(5.),
                            index_px: p(5.),
                            tick_size: p(0.00001),
                            step_size: q(0.1),
                            min_qty: q(0.1),
                            min_notional: Usd::from_dollars(10),
                            recv_ms: t,
                            seq,
                        }))
                        .unwrap();
                        e.on_event(CoreEvent::Book(BookSnapshot {
                            venue,
                            symbol: "MON".into(),
                            bids: smallvec![BookLevel {
                                price: p(5. - half),
                                qty: q(2000.)
                            }],
                            asks: smallvec![BookLevel {
                                price: p(5. + half),
                                qty: q(2000.)
                            }],
                            recv_ms: t,
                            seq,
                        }))
                        .unwrap();
                    }
                    e.on_tick(t).unwrap();
                    assert_eq!(a.placed_requests().len(), usize::from(allow && k == 30));
                }
                assert_eq!(b.placed_requests().len(), usize::from(allow));
                if allow {
                    assert_eq!(a.position("MON"), q(50.).to_signed());
                    assert_eq!(b.position("MON"), -q(50.).to_signed());
                    assert_eq!(
                        e.oms.position("MON:bulk:lighter").unwrap().state,
                        PairState::PairedActive
                    );
                } else {
                    assert!(e.oms.positions().is_empty());
                }
            }
        }
    }

    #[test]
    fn gateway_loss_cancels_quote_and_defers_paired_exit() {
        let (mut e, a, b) = setup(Storage::open_in_memory().unwrap());
        e.on_tick(T).unwrap();
        b.set_ready(false);
        e.on_tick(T + 1).unwrap();
        assert_eq!(a.open_order_count(), 0);
        assert_eq!(a.cancel_requests().len(), 1);
        let (mut e, a, b) = setup(Storage::open_in_memory().unwrap());
        a.set_auto_fill_maker(true);
        e.on_tick(T).unwrap();
        b.set_ready(false);
        e.ems
            .execute_close_pair(&mut e.oms, &e.market, "p", true, "exit".into(), T + 1)
            .unwrap();
        assert_eq!(a.position("SOL"), q(1.).to_signed());
        assert_eq!(b.position("SOL"), -q(1.).to_signed());
        assert!(e.oms.position("p").unwrap().close_intent_active);
        b.set_ready(true);
        e.on_tick(T + 2).unwrap();
        assert_eq!(a.position("SOL"), SignedQty::ZERO);
        assert_eq!(b.position("SOL"), SignedQty::ZERO);
    }
    #[test]
    fn out_of_order_tick_does_not_revive_stale_rate() {
        let (mut e, a, b) = setup(Storage::open_in_memory().unwrap());
        e.on_tick(T).unwrap();
        let cid = a.placed_requests()[0].client_order_id.clone();
        a.trigger_fill(&cid, q(0.4), p(184.98), true);
        let trade = a.fetch_fills_page(None, 1).unwrap().fills.remove(0);
        let mut stale = e.market.funding(Venue::Lighter, "SOL").unwrap().clone();
        for venue in [Venue::Bulk, Venue::Lighter] {
            let mut book = e.market.book_raw(venue, "SOL").unwrap().clone();
            book.recv_ms = T + 61000;
            book.seq += 1;
            e.on_event(CoreEvent::Book(book)).unwrap();
        }
        stale.recv_ms = T + 61000;
        e.on_event(CoreEvent::Funding(stale)).unwrap();
        assert!(e
            .market
            .funding_fresh(Venue::Lighter, "SOL", T + 61000)
            .is_none());
        e.on_event(CoreEvent::TradeFill(trade)).unwrap();
        e.on_tick(T + 2).unwrap();
        assert!(b.placed_requests().is_empty());
        assert_eq!(a.open_order_count(), 0);
    }
    #[test]
    fn settlement_arriving_after_reopen_keeps_economic_generation() {
        let dir = tempdir().unwrap();
        let db = dir.path().join("generations.db");
        let (mut e, a, _) = setup(Storage::open_file(&db).unwrap());
        a.set_auto_fill_maker(true);
        e.on_tick(T).unwrap();
        e.ems
            .execute_close_pair(&mut e.oms, &e.market, "p", true, "exit".into(), T + 2)
            .unwrap();
        e.ems
            .execute_open_pair(
                &mut e.oms,
                &e.market,
                open_sol_intent("p", 1.),
                false,
                T + 3,
            )
            .unwrap();
        let id = e.oms.position("p").unwrap().economic_id.clone();
        for _ in 0..2 {
            e.on_event(CoreEvent::FundingSettlement(FundingSettlement {
                amount_usd: Usd::from_dollars(5),
                ..fs()
            }))
            .unwrap();
            e.on_event(CoreEvent::FundingSettlement(FundingSettlement {
                amount_usd: Usd::from_dollars(2),
                settle_ts_ms: T + 4,
                settlement_id: "new".into(),
                ..fs()
            }))
            .unwrap();
        }
        assert_eq!(
            e.oms.position("p").unwrap().accrued_funding_usd,
            Usd::from_dollars(2)
        );
        drop(e);
        let (e, _, _) = setup(Storage::open_file(&db).unwrap());
        assert_eq!(e.ledger.total_funding(), Usd::from_dollars(7));
        assert_eq!(
            e.ledger.pair_pnl(&id).unwrap().total_funding,
            Usd::from_dollars(2)
        );
        assert_eq!(
            e.oms.position("p").unwrap().accrued_funding_usd,
            Usd::from_dollars(2)
        );
    }

    #[test]
    fn short_first_reduction_is_mirrored_before_requoting() {
        let (mut e, a, b) = setup(Storage::open_in_memory().unwrap());
        a.set_auto_fill_maker(true);
        e.on_tick(T).unwrap();
        a.set_auto_fill_maker(false);
        e.ems
            .execute_reduce_leg(
                &mut e.oms,
                &e.market,
                "p",
                Venue::Lighter,
                "SOL",
                Side::Buy,
                q(0.3),
                true,
                T + 1,
            )
            .unwrap();
        e.ems
            .execute_close_pair(&mut e.oms, &e.market, "p", false, "rebalance".into(), T + 2)
            .unwrap();
        assert_eq!(a.placed_requests()[1].qty, q(0.3));
        assert!(a.placed_requests()[1].reduce_only);
        assert_eq!(a.position("SOL"), q(0.7).to_signed());
        assert_eq!(b.position("SOL"), -q(0.7).to_signed());
        e.on_tick(T + 3).unwrap();
        assert_eq!(a.placed_requests()[2].role, OrderRole::CloseMaker);
        assert_eq!(a.placed_requests()[2].qty, q(0.7));
    }
    #[test]
    fn orphan_restart_then_poll_page_and_replay() {
        let dir = tempdir().unwrap();
        let db = dir.path().join("orphan.db");
        let (mut e, a, b) = setup(Storage::open_file(&db).unwrap());
        e.on_tick(T).unwrap();
        let cid = a.placed_requests()[0].client_order_id.clone();
        a.trigger_fill(&cid, q(0.4), p(184.98), true);
        let mut raw = a.fetch_fills_page(None, 1).unwrap().fills.remove(0);
        raw.client_order_id = None;
        raw.exchange_order_id = None;
        e.on_event(CoreEvent::TradeFill(raw.clone())).unwrap();
        drop(e);
        let (mut e, _, _) = setup(Storage::open_file(&db).unwrap());
        attach(&mut e, &a, &b);
        e.on_tick(T + 10).unwrap();
        drop(e);
        let (mut e, _, _) = setup(Storage::open_file(&db).unwrap());
        attach(&mut e, &a, &b);
        e.on_event(CoreEvent::TradeFill(raw.clone())).unwrap();
        assert_eq!(e.ledger.total_fees(), raw.fee_status.fee_usd_or_zero());
        assert_eq!(e.ledger.fill_count(), 2);
        assert_eq!(b.placed_requests().len(), 1);
        assert_eq!(e.oms.storage().load_all().unwrap().fills.len(), 2);
    }
}

mod round3 {
    use super::*;
    fn passive() -> (TradingEngine, SimExchange, SimExchange) {
        let (mut e, a, b) = setup(Storage::open_in_memory().unwrap());
        a.set_auto_fill_maker(true);
        e.on_tick(T).unwrap();
        a.set_auto_fill_maker(false);
        e.ems
            .execute_close_pair(&mut e.oms, &e.market, "p", false, "decay".into(), T + 1)
            .unwrap();
        (e, a, b)
    }
    use trading_core::sim::CancelFault;
    #[test]
    fn naked_outage() {
        let (mut e, a, b) = setup(Storage::open_in_memory().unwrap());
        e.on_tick(T).unwrap();
        b.set_ready(false);
        a.with_faults(|f| {
            f.push_cancel(CancelFault::RaceFill {
                fill_qty: q(0.4),
                fill_px: p(184.98),
            })
        });
        e.on_tick(T + 1).unwrap();
        assert_eq!(a.position("SOL"), q(0.4).to_signed());
        assert_eq!(a.open_order_count(), 0);
        seed_books_and_funding(&mut e, &a, &b, "SOL", 185., T + 10000, 2);
        e.on_tick(T + 10000).unwrap();
        assert!(e.oms.position("p").unwrap().close_urgent_ioc);
        assert_eq!(a.position("SOL"), SignedQty::ZERO);
        assert_eq!(a.placed_requests().len(), 2);
        assert!(a.placed_requests()[1].reduce_only);
        assert_eq!(a.placed_requests()[1].qty, q(0.4));
        b.set_ready(true);
        e.on_tick(T + 10001).unwrap();
        assert_eq!(a.position("SOL"), SignedQty::ZERO);
    }
    #[test]
    fn passive_outage() {
        let (mut e, a, b) = passive();
        b.set_ready(false);
        e.on_tick(T + 2).unwrap();
        assert_eq!(a.open_order_count(), 0);
        a.trigger_fill(
            &a.placed_requests()[1].client_order_id,
            q(1.),
            p(185.02),
            true,
        );
        e.on_tick(T + 3).unwrap();
        // trigger_fill forces even a terminal order to deliver a delayed trade.
        assert_eq!(a.position("SOL"), SignedQty::ZERO);
        assert_eq!(b.position("SOL"), -q(1.).to_signed());
        b.set_ready(true);
        e.on_tick(T + 4).unwrap();
        assert_eq!(b.position("SOL"), SignedQty::ZERO);
    }
    #[test]
    fn late_anon_false_stop() {
        let (mut e, a, b) = setup(Storage::open_in_memory().unwrap());
        a.set_auto_fill_maker(true);
        e.on_tick(T).unwrap();
        let mut f = a.fetch_fills_page(None, 1).unwrap().fills.remove(0);
        let fee = f.fee_status.fee_usd_or_zero();
        f.client_order_id = None;
        f.exchange_order_id = None;
        e.on_event(CoreEvent::TradeFill(f)).unwrap();
        assert_eq!(e.ledger.total_fees(), fee);
        e.on_event(CoreEvent::FundingSettlement(FundingSettlement {
            amount_usd: Usd::from_cents(-14997),
            ..fs()
        }))
        .unwrap();
        e.on_tick(T + 1).unwrap();
        assert!(!e.risk.is_halted());
        assert_eq!(b.position("SOL"), -q(1.).to_signed());
        println!("latch {:?}", e.risk.latch_reason());
    }
    #[test]
    fn partial_stop_race() {
        let (mut e, a, b) = passive();
        let id = a.placed_requests()[1].client_order_id.clone();
        a.trigger_fill(&id, q(0.3), p(185.02), true);
        e.on_tick(T + 2).unwrap();
        a.with_faults(|f| {
            f.push_cancel(CancelFault::RaceFill {
                fill_qty: q(0.2),
                fill_px: p(185.02),
            })
        });
        e.on_event(CoreEvent::FundingSettlement(fs())).unwrap();
        e.on_tick(T + 3).unwrap();
        assert_eq!(a.position("SOL"), SignedQty::ZERO);
        assert_eq!(b.position("SOL"), SignedQty::ZERO);
        assert_eq!(a.placed_requests()[2].qty, q(0.5));
        assert_eq!(b.placed_requests()[2].qty, q(0.7));
    }
    #[test]
    fn settle_wrong_symbol() {
        let (mut e, a, _) = setup(Storage::open_in_memory().unwrap());
        a.set_auto_fill_maker(true);
        e.on_tick(T).unwrap();
        e.on_event(CoreEvent::FundingSettlement(FundingSettlement {
            symbol: "ETH".into(),
            amount_usd: Usd::from_dollars(3),
            ..fs()
        }))
        .unwrap();
        assert_eq!(e.oms.position("p").unwrap().accrued_funding_usd, Usd::ZERO);
    }
    #[test]
    fn config_change() {
        let raw = include_str!("../../config/arb5_funding.toml");
        let cfg = FundingArbConfig::from_arb5_toml_str(
            &raw.replace("max_rt_cost_bps = 25.0", "max_rt_cost_bps = 23.5")
                .replace("min_persistence_ticks = 30", "min_persistence_ticks = 17")
                .replace("taker_fee_bps_crypto = 3.5", "taker_fee_bps_crypto = 4.8")
                .replace(
                    "target_pair_notional_usd = 1000.0",
                    "target_pair_notional_usd = 900.0",
                ),
        );
        assert_eq!(cfg.max_rt_cost_bps, Bps::from_tenths(235));
        assert_eq!(cfg.min_persistence_ticks, 17);
        assert_eq!(
            cfg.fees[Venue::Bulk.idx()].taker_bps(AssetCategory::Crypto),
            Bps::from_tenths(48)
        );
        assert_eq!(cfg.target_pair_notional, Usd::from_dollars(900));
    }
    #[test]
    fn control_latch() {
        let (mut e, a, _) = setup(Storage::open_in_memory().unwrap());
        a.set_auto_fill_maker(true);
        e.on_tick(T).unwrap();
        e.on_event(CoreEvent::FundingSettlement(FundingSettlement {
            amount_usd: Usd::from_cents(-14997),
            ..fs()
        }))
        .unwrap();
        e.on_tick(T + 1).unwrap();
        assert!(!e.risk.is_halted());
    }
    #[test]
    fn restart_old_event() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("s.db");
        let (mut e, a, b) = setup(Storage::open_file(&path).unwrap());
        e.on_tick(T).unwrap();
        let cid = a.placed_requests()[0].client_order_id.clone();
        a.trigger_fill(&cid, q(0.3), p(184.98), true);
        let trade = a.fetch_fills_page(None, 1).unwrap().fills.remove(0);
        drop(e);
        let mut e = TradingEngine::recover(
            Default::default(),
            Storage::open_file(&path).unwrap(),
            Box::new(NoopStrategy),
            T + 61000,
        )
        .unwrap();
        attach(&mut e, &a, &b);
        e.on_event(CoreEvent::TradeFill(trade)).unwrap();
        e.on_tick(T + 1).unwrap();
        assert!(b.placed_requests().is_empty());
        assert_eq!(a.open_order_count(), 0);
    }
    #[test]
    fn generations() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("g.db");
        let (mut e, a, _) = setup(Storage::open_file(&path).unwrap());
        a.set_auto_fill_maker(true);
        e.on_tick(T).unwrap();
        let mut ids = vec![e.oms.position("p").unwrap().economic_id.clone()];
        for i in 1..3 {
            e.ems
                .execute_close_pair(
                    &mut e.oms,
                    &e.market,
                    "p",
                    true,
                    "done".into(),
                    T + 10 * i - 1,
                )
                .unwrap();
            e.ems
                .execute_open_pair(
                    &mut e.oms,
                    &e.market,
                    open_sol_intent("p", 1.),
                    false,
                    T + 10 * i,
                )
                .unwrap();
            ids.push(e.oms.position("p").unwrap().economic_id.clone());
        }
        for i in [2, 0, 1, 0, 2, 1] {
            e.on_event(CoreEvent::FundingSettlement(FundingSettlement {
                settlement_id: format!("s{i}"),
                settle_ts_ms: T + 10 * i + 1,
                amount_usd: Usd::from_dollars(i + 1),
                ..fs()
            }))
            .unwrap();
        }
        drop(e);
        let (e, _, _) = setup(Storage::open_file(&path).unwrap());
        assert_eq!(e.ledger.total_funding(), Usd::from_dollars(6));
        for (i, id) in ids.iter().enumerate() {
            assert_eq!(
                e.ledger.pair_pnl(id).unwrap().total_funding,
                Usd::from_dollars(i as i64 + 1)
            );
        }
    }
    #[test]
    fn independent_mon() {
        let cfg =
            FundingArbConfig::from_arb5_toml_str(include_str!("../../config/arb5_funding.toml"));
        for (x, y) in [(254, 260), (255, 260), (256, 260), (259, 259), (2000, 2000)] {
            let mut e = TradingEngine::recover(
                Default::default(),
                Storage::open_in_memory().unwrap(),
                Box::new(FundingArbStrategy::new(cfg.clone())),
                T,
            )
            .unwrap();
            let a = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
            let b = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
            a.set_auto_fill_maker(true);
            for (ex, h) in [(&a, x), (&b, y)] {
                e.register_gateway(Arc::new(ex.clone()));
                ex.set_book(
                    "MON",
                    p(5. - h as f64 / 100000.),
                    p(5. + h as f64 / 100000.),
                    q(2000.),
                );
            }
            let hundredths = 950 + 2 * (x + 2 * y);
            for k in 1..=30 {
                let t = T + k * 1000;
                for (v, h, r) in [(Venue::Bulk, x, -0.0005), (Venue::Lighter, y, 0.0005)] {
                    e.on_event(CoreEvent::Funding(FundingSnapshot {
                        venue: v,
                        symbol: "MON".into(),
                        category: AssetCategory::Crypto,
                        rate_1h: Rate::from_f64_lossy(r).unwrap(),
                        mark_px: p(5.),
                        index_px: p(5.),
                        tick_size: p(0.00001),
                        step_size: q(0.1),
                        min_qty: q(0.1),
                        min_notional: Usd::from_dollars(10),
                        recv_ms: t,
                        seq: k as u64,
                    }))
                    .unwrap();
                    e.on_event(CoreEvent::Book(BookSnapshot {
                        venue: v,
                        symbol: "MON".into(),
                        bids: smallvec![BookLevel {
                            price: p(5. - h as f64 / 100000.),
                            qty: q(2000.)
                        }],
                        asks: smallvec![BookLevel {
                            price: p(5. + h as f64 / 100000.),
                            qty: q(2000.)
                        }],
                        recv_ms: t,
                        seq: k as u64,
                    }))
                    .unwrap();
                }
                e.on_tick(t).unwrap();
                let n = usize::from(k == 30 && hundredths <= 2500);
                assert_eq!(a.placed_requests().len(), n);
                assert_eq!(b.placed_requests().len(), n);
            }
            println!("MON {x} {y} {hundredths} {}", a.placed_requests().len());
        }
    }
    #[test]
    fn false_stop_survives_merge() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("false.db");
        let (mut e, a, _) = setup(Storage::open_file(&path).unwrap());
        a.set_auto_fill_maker(true);
        e.on_tick(T).unwrap();
        let mut f = a.fetch_fills_page(None, 1).unwrap().fills.remove(0);
        let id = f.fill_id.clone();
        f.client_order_id = None;
        f.exchange_order_id = None;
        e.on_event(CoreEvent::TradeFill(f)).unwrap();
        e.on_event(CoreEvent::FundingSettlement(FundingSettlement {
            amount_usd: Usd::from_cents(-14997),
            ..fs()
        }))
        .unwrap();
        e.on_tick(T + 1).unwrap();
        assert!(e.ledger.get_fill(Venue::Bulk, &id).is_none());
        assert!(!e.risk.is_halted());
        drop(e);
        let (e, _, _) = setup(Storage::open_file(&path).unwrap());
        assert!(!e.risk.is_halted());
        println!("survived {:?}", e.risk.latch_reason());
    }

    #[test]
    fn outage_after_either_first_reduction_preserves_matched_inventory() {
        for long_first in [true, false] {
            let (mut e, a, b) = setup(Storage::open_in_memory().unwrap());
            a.set_auto_fill_maker(true);
            e.on_tick(T).unwrap();
            let (first, second, side) = if long_first {
                (&a, &b, Side::Sell)
            } else {
                (&b, &a, Side::Buy)
            };
            e.ems
                .execute_reduce_leg(
                    &mut e.oms,
                    &e.market,
                    "p",
                    first.venue(),
                    "SOL",
                    side,
                    q(0.4),
                    true,
                    T + 1,
                )
                .unwrap();
            first.set_ready(false);
            e.ems
                .execute_close_pair(&mut e.oms, &e.market, "p", true, "exit".into(), T + 2)
                .unwrap();
            e.on_tick(T + 3).unwrap();
            assert_eq!(a.position("SOL"), q(0.6).to_signed());
            assert_eq!(b.position("SOL"), -q(0.6).to_signed());
            assert_eq!(second.placed_requests().len(), 2);
            assert!(second.placed_requests()[1].reduce_only);
            assert_eq!(second.placed_requests()[1].qty, q(0.4));
            first.set_ready(true);
            e.on_tick(T + 4).unwrap();
            assert_eq!(a.position("SOL"), SignedQty::ZERO);
            assert_eq!(b.position("SOL"), SignedQty::ZERO);
        }
    }
    #[test]
    fn short_or_long_orphan_restart_outage() {
        for long in [true, false] {
            let dir = tempdir().unwrap();
            let db = dir.path().join("orphan.db");
            let (mut e, a, b) = setup(Storage::open_file(&db).unwrap());
            let mut intent = open_sol_intent("p", 1.);
            if !long {
                if let StrategyIntent::OpenPair {
                    maker_venue,
                    maker_side,
                    taker_venue,
                    taker_side,
                    maker_limit_px,
                    taker_limit_px,
                    ..
                } = &mut intent
                {
                    *maker_venue = Venue::Lighter;
                    *maker_side = Side::Sell;
                    *taker_venue = Venue::Bulk;
                    *taker_side = Side::Buy;
                    *maker_limit_px = p(185.02);
                    *taker_limit_px = p(185.1);
                }
            }
            e.ems
                .execute_open_pair(&mut e.oms, &e.market, intent, false, T)
                .unwrap();
            let (maker, other) = if long { (&a, &b) } else { (&b, &a) };
            other.set_ready(false);
            maker.with_faults(|f| {
                f.push_cancel(CancelFault::RaceFill {
                    fill_qty: q(0.4),
                    fill_px: if long { p(184.98) } else { p(185.02) },
                })
            });
            e.on_tick(T + 1).unwrap();
            drop(e);
            let (mut e, _, _) = setup(Storage::open_file(&db).unwrap());
            attach(&mut e, &a, &b);
            seed_books_and_funding(&mut e, &a, &b, "SOL", 185., T + 9000, 2);
            e.on_tick(T + 9000).unwrap();
            e.on_tick(T + 9001).unwrap();
            assert_eq!(maker.position("SOL"), SignedQty::ZERO);
            assert_eq!(maker.placed_requests().len(), 2);
            assert!(maker.placed_requests()[1].reduce_only);
            assert_eq!(maker.placed_requests()[1].qty, q(0.4));
            assert!(other.placed_requests().is_empty());
        }
    }
    #[test]
    fn passive_disconnect_race_restart_recovery() {
        for whole in [true, false] {
            let dir = tempdir().unwrap();
            let db = dir.path().join("cancel.db");
            let (mut e, a, b) = setup(Storage::open_file(&db).unwrap());
            a.set_auto_fill_maker(true);
            e.on_tick(T).unwrap();
            a.set_auto_fill_maker(false);
            e.ems
                .execute_close_pair(&mut e.oms, &e.market, "p", false, "exit".into(), T + 1)
                .unwrap();
            a.with_faults(|f| {
                f.push_cancel(CancelFault::RaceFill {
                    fill_qty: q(0.3),
                    fill_px: p(185.02),
                })
            });
            e.on_event(if whole {
                CoreEvent::VenueFeedDisconnected {
                    venue: Venue::Lighter,
                    reason: "down".into(),
                    ts_ms: T + 2,
                }
            } else {
                CoreEvent::SymbolFeedDisconnected {
                    venue: Venue::Lighter,
                    symbol: "SOL".into(),
                    reason: "down".into(),
                    ts_ms: T + 2,
                }
            })
            .unwrap();
            assert_eq!(a.open_order_count(), 0);
            assert_eq!(a.position("SOL"), q(0.7).to_signed());
            drop(e);
            b.set_ready(false);
            let (mut e, _, _) = setup(Storage::open_file(&db).unwrap());
            attach(&mut e, &a, &b);
            e.on_tick(T + 3).unwrap();
            assert_eq!(a.open_order_count(), 0);
            assert_eq!(b.placed_requests().len(), 1);
            b.set_ready(true);
            e.on_tick(T + 4).unwrap();
            assert_eq!(b.position("SOL"), -q(0.7).to_signed());
            assert_eq!(b.placed_requests()[1].qty, q(0.3));
        }
    }
    #[test]
    fn pending_restart_and_true_loss() {
        for cents in [14997, 14999] {
            let dir = tempdir().unwrap();
            let db = dir.path().join("fee.db");
            let (mut e, a, b) = setup(Storage::open_file(&db).unwrap());
            a.set_auto_fill_maker(true);
            e.on_tick(T).unwrap();
            let mut f = a.fetch_fills_page(None, 1).unwrap().fills.remove(0);
            let fee = f.fee_status.fee_usd_or_zero();
            f.client_order_id = None;
            f.exchange_order_id = None;
            e.on_event(CoreEvent::TradeFill(f.clone())).unwrap();
            drop(e);
            let (mut e, _, _) = setup(Storage::open_file(&db).unwrap());
            attach(&mut e, &a, &b);
            assert_eq!(e.ledger.pending_count(), 1);
            assert!(e.oms.has_reconcile_locks());
            assert_eq!(e.ledger.total_fees(), fee);
            e.on_event(CoreEvent::TradeFill(f)).unwrap();
            e.on_event(CoreEvent::FundingSettlement(FundingSettlement {
                amount_usd: Usd::from_cents(-cents),
                ..fs()
            }))
            .unwrap();
            e.on_tick(T + 1).unwrap();
            assert_eq!(e.risk.is_halted(), cents == 14999);
            assert_eq!(e.ledger.pending_count(), 0);
            drop(e);
            let (e, _, _) = setup(Storage::open_file(&db).unwrap());
            assert_eq!(e.risk.is_halted(), cents == 14999);
        }
    }
    #[test]
    fn disputed_fee_does_not_inflate_confirmed_loss() {
        let (mut e, a, _) = setup(Storage::open_in_memory().unwrap());
        a.set_auto_fill_maker(true);
        e.on_tick(T).unwrap();
        let mut f = a.fetch_fills_page(None, 1).unwrap().fills.remove(0);
        let fee = e.ledger.total_fees();
        f.fee_status = FeeStatus::Reported(Usd::from_dollars(200));
        assert!(e.on_event(CoreEvent::TradeFill(f)).is_err());
        assert_eq!(e.ledger.total_fees(), fee);
        assert!(e.oms.has_reconcile_locks());
        assert!(!e.risk.is_halted());
    }
    #[test]
    fn settlement_window_and_venue_restart() {
        let dir = tempdir().unwrap();
        let db = dir.path().join("fund.db");
        let (mut e, a, _) = setup(Storage::open_file(&db).unwrap());
        a.set_auto_fill_maker(true);
        e.on_tick(T).unwrap();
        e.ems
            .execute_close_pair(&mut e.oms, &e.market, "p", true, "exit".into(), T + 4)
            .unwrap();
        for (i, t) in [T - 1, T + 4, T + 5, T + 1, T + 1].into_iter().enumerate() {
            let f = FundingSettlement {
                settlement_id: format!("s{i}"),
                settle_ts_ms: t,
                venue: if i == 3 {
                    Venue::ALL
                        .into_iter()
                        .find(|v| ![Venue::Bulk, Venue::Lighter].contains(v))
                        .unwrap()
                } else {
                    Venue::Bulk
                },
                pair_id: Some(if i == 4 { "generation:99:p" } else { "p" }.into()),
                amount_usd: Usd::from_dollars(-1),
                ..fs()
            };
            e.on_event(CoreEvent::FundingSettlement(f.clone())).unwrap();
            e.on_event(CoreEvent::FundingSettlement(f)).unwrap();
        }
        drop(e);
        let (e, _, _) = setup(Storage::open_file(&db).unwrap());
        assert_eq!(e.ledger.total_funding(), Usd::from_dollars(-5));
        assert_eq!(e.oms.position("p").unwrap().accrued_funding_usd, Usd::ZERO);
        assert!(e
            .oms
            .storage()
            .load_all()
            .unwrap()
            .funding_settlements
            .iter()
            .all(|f| f.pair_id.is_none()));
    }

    #[test]
    fn pending_passive_cancel_restarts_before_race() {
        let dir = tempdir().unwrap();
        let db = dir.path().join("pending.db");
        let (mut e, a, b) = setup(Storage::open_file(&db).unwrap());
        a.set_auto_fill_maker(true);
        e.on_tick(T).unwrap();
        a.set_auto_fill_maker(false);
        e.ems
            .execute_close_pair(&mut e.oms, &e.market, "p", false, "exit".into(), T + 1)
            .unwrap();
        a.with_faults(|f| f.push_cancel(CancelFault::PendingCancel));
        e.on_event(CoreEvent::VenueFeedDisconnected {
            venue: Venue::Lighter,
            reason: "down".into(),
            ts_ms: T + 2,
        })
        .unwrap();
        assert_eq!(a.open_order_count(), 1);
        assert_eq!(a.cancel_requests().len(), 1);
        drop(e);
        b.set_ready(false);
        a.trigger_fill(
            &a.placed_requests()[1].client_order_id,
            q(0.2),
            p(185.02),
            true,
        );
        let (mut e, _, _) = setup(Storage::open_file(&db).unwrap());
        attach(&mut e, &a, &b);
        e.on_tick(T + 500).unwrap();
        e.on_tick(T + 1000).unwrap();
        assert_eq!(a.open_order_count(), 1);
        assert_eq!(a.cancel_requests().len(), 1);
        assert_eq!(a.placed_requests().len(), 2);
        e.on_tick(T + 1002).unwrap();
        assert_eq!(a.open_order_count(), 0);
        assert_eq!(a.placed_requests().len(), 2);
        assert_eq!(b.placed_requests().len(), 1);
        b.set_ready(true);
        e.on_tick(T + 1003).unwrap();
        assert_eq!(b.placed_requests().len(), 2);
        assert_eq!(b.placed_requests()[1].qty, q(0.2));
        assert_eq!(a.position("SOL"), q(0.8).to_signed());
        assert_eq!(b.position("SOL"), -q(0.8).to_signed());
    }
    #[test]
    fn unresolved_page_holds_cursor_until_identified() {
        let (mut e, a, _) = setup(Storage::open_in_memory().unwrap());
        a.set_auto_fill_maker(true);
        e.on_tick(T).unwrap();
        let mut f = a.fetch_fills_page(None, 1).unwrap().fills.remove(0);
        f.fill_id = "awaiting-owner".into();
        f.client_order_id = None;
        f.exchange_order_id = None;
        a.push_external_fill(f);
        let out = e
            .backfill_fills_page(Venue::Bulk, 256, T + 1)
            .unwrap()
            .unwrap();
        assert!(!out.complete && !out.watermark_advanced);
        assert!(e.oms.has_reconcile_locks());
        assert_eq!(e.ledger.pending_count(), 1);
        assert_eq!(e.ledger.fill_count(), 2);
    }

    #[test]
    fn unfilled_leg_cannot_receive_settlement() {
        let (mut e, _, _) = setup(Storage::open_in_memory().unwrap());
        e.on_tick(T).unwrap();
        e.on_event(CoreEvent::FundingSettlement(fs())).unwrap();
        assert_eq!(e.ledger.total_funding(), Usd::from_dollars(-200));
        assert_eq!(e.oms.position("p").unwrap().accrued_funding_usd, Usd::ZERO);
        assert!(e.oms.storage().load_all().unwrap().funding_settlements[0]
            .pair_id
            .is_none());
    }
    #[test]
    fn disconnect_keeps_matched_inventory_during_urgent_takeover() {
        let (mut e, a, b) = passive();
        e.on_event(CoreEvent::VenueFeedDisconnected {
            venue: Venue::Lighter,
            reason: "down".into(),
            ts_ms: T + 2,
        })
        .unwrap();
        e.ems
            .execute_close_pair(&mut e.oms, &e.market, "p", true, "exit".into(), T + 3)
            .unwrap();
        assert_eq!(a.open_order_count(), 0);
        assert_eq!(a.position("SOL"), q(1.).to_signed());
        assert_eq!(b.position("SOL"), -q(1.).to_signed());
        seed_books_and_funding(&mut e, &a, &b, "SOL", 185., T + 4, 2);
        e.on_tick(T + 4).unwrap();
        assert_eq!(a.position("SOL"), SignedQty::ZERO);
        assert_eq!(b.position("SOL"), SignedQty::ZERO);
    }
}

mod round4 {
    use super::*;
    fn passive() -> (TradingEngine, SimExchange, SimExchange) {
        let (mut e, a, b) = setup(Storage::open_in_memory().unwrap());
        a.set_auto_fill_maker(true);
        e.on_tick(T).unwrap();
        a.set_auto_fill_maker(false);
        e.ems
            .execute_close_pair(&mut e.oms, &e.market, "p", false, "decay".into(), T + 1)
            .unwrap();
        (e, a, b)
    }
    use trading_core::sim::CancelFault;
    #[test]
    fn stale_timeout() {
        let (mut e, a, b) = passive();
        let mut bk = e.market.book_raw(Venue::Bulk, "SOL").unwrap().clone();
        bk.recv_ms = T + 9000;
        bk.seq += 1;
        e.on_event(CoreEvent::Book(bk)).unwrap();
        assert!(e
            .market
            .check_book_usable(Venue::Lighter, "SOL", T + 9000)
            .is_err());
        e.on_tick(T + 9000).unwrap();
        assert_eq!(a.position("SOL"), q(1.).to_signed());
        assert_eq!(b.position("SOL"), -q(1.).to_signed());
    }
    #[test]
    fn stale_stop() {
        let (mut e, a, b) = passive();
        let mut bk = e.market.book_raw(Venue::Bulk, "SOL").unwrap().clone();
        bk.recv_ms = T + 6000;
        bk.seq += 1;
        e.on_event(CoreEvent::Book(bk)).unwrap();
        e.on_event(CoreEvent::FundingSettlement(fs())).unwrap();
        e.on_tick(T + 6000).unwrap();
        assert!(e.risk.is_halted());
        assert_eq!(a.position("SOL"), q(1.).to_signed());
        assert_eq!(b.position("SOL"), -q(1.).to_signed());
    }
    #[test]
    fn page_deadlock() {
        let dir = tempdir().unwrap();
        let db = dir.path().join("test.db");
        let (mut e, a, b) = setup(Storage::open_file(&db).unwrap());
        e.on_tick(T).unwrap();
        for i in 0..256 {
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
        let mut f = a.fetch_fills_page(Some("256"), 1).unwrap().fills.remove(0);
        f.client_order_id = None;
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
        e.on_tick(T + 3).unwrap();
        assert_eq!(e.ledger.pending_count(), 0);
        assert!(e.risk.is_halted());
        assert_eq!(e.ledger.realized_trade_pnl(), Usd::from_dollars(-200));
        drop(e);
        let (mut e, _, _) = setup(Storage::open_file(&db).unwrap());
        attach(&mut e, &a, &b);
        e.on_tick(T + 4).unwrap();
        assert!(e.risk.is_halted());
        assert_eq!(e.ledger.realized_trade_pnl(), Usd::from_dollars(-200));
        assert_eq!(e.ledger.pending_count(), 0);
        assert_eq!(
            e.ledger.watermark(Venue::Bulk).unwrap().cursor.as_deref(),
            Some("259")
        );
        assert!(b.placed_requests().is_empty());
        e.backfill_fills_page(Venue::Bulk, 512, T + 5).unwrap();
        assert_eq!(e.ledger.realized_trade_pnl(), Usd::from_dollars(-200));
        assert!(e.risk.is_halted());
    }
    #[test]
    fn external_confirmed() {
        let (mut e, a, _) = setup(Storage::open_in_memory().unwrap());
        a.set_auto_fill_maker(true);
        e.on_tick(T).unwrap();
        let mut f = mk_fill(
            Venue::Bulk,
            "external",
            Side::Buy,
            1.,
            184.,
            FeeStatus::Reported(Usd::from_dollars(200)),
            T + 1,
            T + 1,
        );
        f.symbol = "SOL".into();
        f.exchange_order_id = None;
        f.client_order_id = None;
        f.pair_id = None;
        e.on_event(CoreEvent::TradeFill(f.clone())).unwrap();
        f.exchange_order_id = Some("external-not-local".into());
        f.client_order_id = Some("external-not-local".into());
        e.on_event(CoreEvent::TradeFill(f)).unwrap();
        e.on_tick(T + 2).unwrap();
        assert_eq!(e.ledger.pending_count(), 1);
        assert!(!e.risk.is_halted());
    }
    #[test]
    fn restart_race() {
        let dir = tempdir().unwrap();
        let db = dir.path().join("race.db");
        let (mut e, a, b) = setup(Storage::open_file(&db).unwrap());
        a.set_auto_fill_maker(true);
        e.on_tick(T).unwrap();
        a.set_auto_fill_maker(false);
        e.ems
            .execute_close_pair(&mut e.oms, &e.market, "p", false, "passive".into(), T + 1)
            .unwrap();
        b.set_ready(false);
        a.with_faults(|f| f.push_cancel(CancelFault::PendingCancel));
        e.on_tick(T + 2).unwrap();
        drop(e);
        a.trigger_fill(
            &a.placed_requests()[1].client_order_id,
            q(0.4),
            p(185.02),
            true,
        );
        let (mut e, _, _) = setup(Storage::open_file(&db).unwrap());
        attach(&mut e, &a, &b);
        e.on_tick(T + 1200).unwrap();
        assert_eq!(a.open_order_count(), 0);
        assert_eq!(a.position("SOL"), q(0.6).to_signed());
        assert_eq!(b.position("SOL"), -q(1.).to_signed());
        b.set_ready(true);
        e.on_tick(T + 1201).unwrap();
        assert_eq!(b.placed_requests()[1].qty, q(0.4));
        assert_eq!(b.position("SOL"), -q(0.6).to_signed());
    }

    #[test]
    fn reconnect_without_book() {
        let (mut e, a, b) = passive();
        e.on_event(CoreEvent::VenueFeedDisconnected {
            venue: Venue::Lighter,
            reason: "down".into(),
            ts_ms: T + 2,
        })
        .unwrap();
        e.ems
            .execute_close_pair(&mut e.oms, &e.market, "p", true, "exit".into(), T + 3)
            .unwrap();
        assert_eq!(a.position("SOL"), q(1.).to_signed());
        assert_eq!(b.position("SOL"), -q(1.).to_signed());
        e.on_event(CoreEvent::VenueFeedReconnected {
            venue: Venue::Lighter,
            ts_ms: T + 4,
        })
        .unwrap();
        e.on_tick(T + 4).unwrap();
        assert!(e.market.book_raw(Venue::Lighter, "SOL").is_none());
        assert_eq!(a.position("SOL"), q(1.).to_signed());
        assert_eq!(b.position("SOL"), -q(1.).to_signed());
    }
    #[test]
    fn blank_id() {
        let dir = tempdir().unwrap();
        let db = dir.path().join("blank.db");
        let (mut e, a, _) = setup(Storage::open_file(&db).unwrap());
        a.set_auto_fill_maker(true);
        e.on_tick(T).unwrap();
        let mut f = a.fetch_fills_page(None, 1).unwrap().fills.remove(0);
        let fee = f.fee_status.fee_usd_or_zero();
        f.client_order_id = Some(String::new());
        f.exchange_order_id = None;
        e.on_event(CoreEvent::TradeFill(f)).unwrap();
        assert_eq!(e.ledger.total_fees(), fee);
        e.on_event(CoreEvent::FundingSettlement(FundingSettlement {
            amount_usd: Usd::from_cents(-14997),
            ..fs()
        }))
        .unwrap();
        e.on_tick(T + 1).unwrap();
        assert!(!e.risk.is_halted());
        drop(e);
        let (e, _, _) = setup(Storage::open_file(&db).unwrap());
        assert!(!e.risk.is_halted());
        assert_eq!(e.ledger.total_fees(), fee);
    }
    #[test]
    fn funding_real() {
        let dir = tempdir().unwrap();
        let db = dir.path().join("fund.db");
        let (mut e, a, _) = setup(Storage::open_file(&db).unwrap());
        a.set_auto_fill_maker(true);
        e.on_tick(T).unwrap();
        e.ems
            .execute_close_pair(&mut e.oms, &e.market, "p", true, "exit".into(), T + 4)
            .unwrap();
        e.ems
            .execute_open_pair(
                &mut e.oms,
                &e.market,
                open_sol_intent("p", 1.),
                false,
                T + 8,
            )
            .unwrap();
        for (id, sym, ts, amt) in [
            ("two", "SOL", 9, 2),
            ("one", "SOL", 2, 5),
            ("gap", "SOL", 6, -1),
            ("bad", "ETH", 10, -3),
        ] {
            let fs = FundingSettlement {
                settlement_id: id.into(),
                symbol: sym.into(),
                settle_ts_ms: T + ts,
                amount_usd: Usd::from_dollars(amt),
                ..fs()
            };
            for _ in 0..2 {
                e.on_event(CoreEvent::FundingSettlement(fs.clone()))
                    .unwrap();
            }
        }
        drop(e);
        let (e, _, _) = setup(Storage::open_file(&db).unwrap());
        assert_eq!(e.ledger.total_funding(), Usd::from_dollars(3));
        assert_eq!(
            e.oms.position("p").unwrap().accrued_funding_usd,
            Usd::from_dollars(2)
        );
        assert_eq!(
            e.ledger.pair_pnl("p").unwrap().total_funding,
            Usd::from_dollars(5)
        );
    }

    #[test]
    fn scan_budget_failure_restart_and_loss() {
        use trading_core::sim::FillPageFault;
        let dir = tempdir().unwrap();
        let db = dir.path().join("scan.db");
        let (mut e, a, b) = setup(Storage::open_file(&db).unwrap());
        e.on_tick(T).unwrap();
        for i in 0..140 {
            a.push_external_fill(mk_fill(
                Venue::Bulk,
                &format!("prefix-{i}"),
                Side::Buy,
                1.,
                100.,
                FeeStatus::ConfirmedZero,
                T,
                T,
            ));
        }
        a.trigger_fill(
            &a.placed_requests()[0].client_order_id,
            q(1.),
            p(184.98),
            true,
        );
        let mut f = a.fetch_fills_page(Some("140"), 1).unwrap().fills.remove(0);
        f.client_order_id = Some("  ".into());
        f.exchange_order_id = Some("".into());
        a.push_external_fill(mk_fill(
            Venue::Bulk,
            "actual-loss",
            Side::Sell,
            4.,
            50.,
            FeeStatus::ConfirmedZero,
            T + 2,
            T + 2,
        ));
        e.on_event(CoreEvent::TradeFill(f)).unwrap();
        let v = Venue::Bulk;
        let page = e.backfill_fills_page(v, 1, T + 3).unwrap().unwrap();
        assert!(!page.complete && !page.watermark_advanced);
        assert_eq!(
            e.oms.storage().scan_cursor(v).unwrap().as_deref(),
            Some("64")
        );
        assert_eq!(e.ledger.watermark(v).unwrap().cursor.as_deref(), Some("0"));
        e.oms.storage().fault_hook().fail_next(1);
        assert!(e.backfill_fills_page(v, 1, T + 4).is_err());
        assert_eq!(
            e.oms.storage().scan_cursor(v).unwrap().as_deref(),
            Some("64")
        );
        drop(e);
        let (mut e, _, _) = setup(Storage::open_file(&db).unwrap());
        attach(&mut e, &a, &b);
        assert!(e.oms.storage().history_incomplete(v).unwrap());
        a.with_faults(|f| f.push_fill_page(FillPageFault::Error("offline".into())));
        assert!(e.backfill_fills_page(v, 1, T + 5).unwrap().is_none());
        assert!(
            !e.backfill_fills_page(v, 1, T + 6)
                .unwrap()
                .unwrap()
                .complete
        );
        assert_eq!(
            e.oms.storage().scan_cursor(v).unwrap().as_deref(),
            Some("128")
        );
        assert_eq!(e.ledger.watermark(v).unwrap().cursor.as_deref(), Some("0"));
        assert_eq!(e.ledger.pending_count(), 1);
        assert!(
            !e.backfill_fills_page(v, 1, T + 7)
                .unwrap()
                .unwrap()
                .complete
        );
        assert_eq!(e.ledger.pending_count(), 0);
        assert!(e.oms.storage().scan_cursor(v).unwrap().is_none());
        assert!(e.oms.storage().history_incomplete(v).unwrap());
        assert!(b.placed_requests().is_empty());
        drop(e);
        let (mut e, _, _) = setup(Storage::open_file(&db).unwrap());
        attach(&mut e, &a, &b);
        for i in 8..14 {
            if e.backfill_fills_page(v, 1, T + i)
                .unwrap()
                .unwrap()
                .complete
            {
                break;
            }
        }
        assert!(!e.oms.storage().history_incomplete(v).unwrap());
        assert_eq!(e.ledger.realized_trade_pnl(), Usd::from_dollars(-200));
        assert!(e.risk.is_halted());
        assert!(b.placed_requests().is_empty());
        assert_eq!(
            e.ledger.watermark(v).unwrap().cursor.as_deref(),
            Some("142")
        );
        drop(e);
        let (e, _, _) = setup(Storage::open_file(&db).unwrap());
        assert!(e.risk.is_halted());
    }
    #[test]
    fn blank_matrix_live_page_restart() {
        for cid in [None, Some(""), Some(" \t\n"), Some("\u{3000}")] {
            for oid in [None, Some(""), Some("   ")] {
                let dir = tempdir().unwrap();
                let db = dir.path().join("ids.db");
                let (mut e, a, b) = setup(Storage::open_file(&db).unwrap());
                a.set_auto_fill_maker(true);
                e.on_tick(T).unwrap();
                let mut f = a.fetch_fills_page(None, 1).unwrap().fills.remove(0);
                let fee = f.fee_status.fee_usd_or_zero();
                f.client_order_id = cid.map(String::from);
                f.exchange_order_id = oid.map(String::from);
                e.on_event(CoreEvent::TradeFill(f.clone())).unwrap();
                e.on_event(CoreEvent::TradeFill(f.clone())).unwrap();
                let raw = e
                    .oms
                    .storage()
                    .load_all()
                    .unwrap()
                    .fills
                    .into_iter()
                    .find(|r| r.fill_id == f.fill_id)
                    .unwrap();
                assert!(raw.client_order_id.is_none() && raw.exchange_order_id.is_none());
                assert_eq!(e.ledger.pending_count(), 1);
                assert_eq!(e.ledger.total_fees(), fee);
                drop(e);
                let (mut e, _, _) = setup(Storage::open_file(&db).unwrap());
                attach(&mut e, &a, &b);
                a.push_external_fill(f.clone());
                e.on_event(CoreEvent::FundingSettlement(FundingSettlement {
                    amount_usd: Usd::from_cents(-14997),
                    ..fs()
                }))
                .unwrap();
                e.on_tick(T + 1).unwrap();
                e.on_event(CoreEvent::TradeFill(f)).unwrap();
                assert_eq!(e.ledger.pending_count(), 0);
                assert!(!e.oms.has_reconcile_locks());
                assert_eq!(e.ledger.total_fees(), fee);
                assert!(!e.risk.is_halted());
                drop(e);
                let (e, _, _) = setup(Storage::open_file(&db).unwrap());
                assert_eq!(e.ledger.total_fees(), fee);
                assert!(!e.risk.is_halted());
                assert!(!e.oms.has_reconcile_locks());
            }
        }
    }
    #[test]
    fn one_real_id_resolves_other_blank() {
        for blank_cid in [true, false] {
            let (mut e, a, _) = setup(Storage::open_in_memory().unwrap());
            a.set_auto_fill_maker(true);
            e.on_tick(T).unwrap();
            let mut f = a.fetch_fills_page(None, 1).unwrap().fills.remove(0);
            let fee = f.fee_status.fee_usd_or_zero();
            if blank_cid {
                f.client_order_id = Some("  ".into());
            } else {
                f.exchange_order_id = Some("\t".into());
            }
            e.on_event(CoreEvent::OrderUpdate(OrderReport {
                venue: f.venue,
                client_order_id: f.client_order_id.clone().unwrap(),
                exchange_order_id: f.exchange_order_id.clone(),
                status: OrderStatus::Filled,
                cum_filled_qty: f.qty,
                avg_fill_px: f.price,
                fee_status: f.fee_status,
                ts_ms: T + 1,
                reason: None,
            }))
            .unwrap();
            e.on_event(CoreEvent::TradeFill(f)).unwrap();
            assert!(!e.oms.has_reconcile_locks());
            assert_eq!(e.ledger.pending_count(), 0);
            assert_eq!(e.ledger.total_fees(), fee);
        }
    }
    #[test]
    fn sqlite_normalizes_direct_batch_and_late_binding() {
        let mut db = Storage::open_in_memory().unwrap();
        let mut f = fill();
        f.exchange_order_id = Some("   ".into());
        f.client_order_id = Some("\t".into());
        let mut batch = trading_core::storage::AtomicWriteBatch::default();
        batch.fills.push(&f);
        db.commit_batch(&batch).unwrap();
        let loaded = db.load_all().unwrap();
        assert_eq!(loaded.fills[0].client_order_id, None);
        assert_eq!(loaded.fills[0].exchange_order_id, None);
        let mut l = trading_core::ledger::Ledger::rebuild_from_storage(&loaded);
        l.ingest_fill(&mut db, fill()).unwrap();
        l.ingest_fill(&mut db, f).unwrap();
        assert_eq!(l.total_fees(), Usd::from_cents(15));
        assert_eq!(l.fill_count(), 1);
        assert_eq!(
            db.load_all().unwrap().fills[0].exchange_order_id.as_deref(),
            Some("oid-1")
        );
    }
    #[test]
    fn quarantine_or_zero_depth_never_splits_pair() {
        for empty in [true, false] {
            let (mut e, a, b) = passive();
            let mut bk = e.market.book_raw(Venue::Lighter, "SOL").unwrap().clone();
            bk.recv_ms = T + 2;
            bk.seq += 1;
            if empty {
                bk.asks[0].qty = Qty::ZERO;
            } else {
                bk.asks[0].price = p(211.);
                bk.bids[0].price = p(210.);
            }
            e.on_event(CoreEvent::Book(bk)).unwrap();
            assert!(e.market.is_quarantined(Venue::Lighter, "SOL"));
            e.on_event(CoreEvent::FundingSettlement(fs())).unwrap();
            e.on_tick(T + 3).unwrap();
            assert!(e.risk.is_halted());
            assert_eq!(a.open_order_count(), 0);
            assert_eq!(a.position("SOL"), q(1.).to_signed());
            assert_eq!(b.position("SOL"), -q(1.).to_signed());
        }
    }

    #[test]
    fn urgent_outage_trims_only_naked_imbalance_and_preserves_short_leg_severe_loss_disposal() {
        // Part A: Matched 0.6 + naked 0.4 on Bulk while Lighter reconnects without book ->
        // urgent stop-loss trims ONLY the confirmed 0.4 naked excess, keeping ±0.6 matched!
        let (mut e, a, b) = setup(Storage::open_in_memory().unwrap());
        a.set_auto_fill_maker(true);
        e.on_tick(T).unwrap();
        a.set_auto_fill_maker(false);
        e.ems
            .execute_reduce_leg(
                &mut e.oms,
                &e.market,
                "p",
                Venue::Lighter,
                "SOL",
                Side::Buy,
                q(0.4),
                true,
                T + 1,
            )
            .unwrap();
        e.flush_execution_fills().unwrap();
        assert_eq!(a.position("SOL"), q(1.0).to_signed());
        assert_eq!(b.position("SOL"), -q(0.6).to_signed());

        e.on_event(CoreEvent::VenueFeedDisconnected {
            venue: Venue::Lighter,
            reason: "down".into(),
            ts_ms: T + 2,
        })
        .unwrap();
        e.on_event(CoreEvent::VenueFeedReconnected {
            venue: Venue::Lighter,
            ts_ms: T + 3,
        })
        .unwrap();
        e.on_event(CoreEvent::FundingSettlement(fs())).unwrap();
        e.on_tick(T + 4).unwrap();
        assert!(e.risk.is_halted());
        assert!(e.market.book_raw(Venue::Lighter, "SOL").is_none());
        assert_eq!(a.position("SOL"), q(0.6).to_signed());
        assert_eq!(b.position("SOL"), -q(0.6).to_signed());

        // Once Lighter book recovers, both remaining ±0.6 legs flatten cleanly.
        seed_books_and_funding(&mut e, &a, &b, "SOL", 185.0, T + 5, 2);
        e.on_tick(T + 5).unwrap();
        assert_eq!(a.position("SOL"), SignedQty::ZERO);
        assert_eq!(b.position("SOL"), SignedQty::ZERO);

        // Part B: Symmetric short-leg severe known-leg loss disposal while Bulk valuation is missing.
        // Deliver matching mark_px=400 and confirm ticks so Lighter's genuine rally is unquarantined and usable.
        let (mut e2, a2, b2) = setup(Storage::open_in_memory().unwrap());
        a2.set_auto_fill_maker(true);
        e2.on_tick(T).unwrap();
        e2.on_event(CoreEvent::VenueFeedDisconnected {
            venue: Venue::Bulk,
            reason: "bulk_down".into(),
            ts_ms: T + 1,
        })
        .unwrap();
        b2.set_book("SOL", p(399.98), p(400.02), q(100.0));
        e2.on_event(CoreEvent::Funding(FundingSnapshot {
            venue: Venue::Lighter,
            symbol: "SOL".into(),
            category: AssetCategory::Crypto,
            rate_1h: Rate::ZERO,
            mark_px: p(400.0),
            index_px: p(400.0),
            tick_size: p(0.01),
            step_size: q(0.1),
            min_qty: q(0.1),
            min_notional: Usd::from_dollars(10),
            recv_ms: T + 2,
            seq: 2,
        }))
        .unwrap();
        for step in 0..3 {
            e2.on_event(CoreEvent::Book(BookSnapshot {
                venue: Venue::Lighter,
                symbol: "SOL".into(),
                bids: smallvec![BookLevel {
                    price: p(399.98),
                    qty: q(100.0),
                }],
                asks: smallvec![BookLevel {
                    price: p(400.02),
                    qty: q(100.0),
                }],
                recv_ms: T + 2 + step,
                seq: 2 + step as u64,
            }))
            .unwrap();
        }
        assert!(e2
            .market
            .check_book_usable(Venue::Lighter, "SOL", T + 5)
            .is_ok());
        e2.on_tick(T + 5).unwrap();
        // Protective short-leg disposal closes Lighter at ~400.02, realizing >$200 loss and
        // legitimately latching realized stop-loss while Bulk remains untouched until reconnect.
        assert_eq!(b2.position("SOL"), SignedQty::ZERO);
        assert_eq!(a2.position("SOL"), q(1.0).to_signed());
        assert!(e2.oms.position("p").unwrap().close_intent_active);
        assert!(e2.ledger.realized_trade_pnl() <= Usd::from_dollars(-200));
        assert!(e2.risk.is_halted());
    }

    #[test]
    fn scan_257th_across_multi_round_malformed_page_holds_cursor_and_recovers_after_restart() {
        use trading_core::sim::FillPageFault;
        let dir = tempdir().unwrap();
        let db = dir.path().join("scan257.db");
        let (mut e, a, b) = setup(Storage::open_file(&db).unwrap());
        e.on_tick(T).unwrap();
        for i in 0..256 {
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
        let mut anon = a.fetch_fills_page(Some("256"), 1).unwrap().fills.remove(0);
        anon.client_order_id = Some("  ".into());
        anon.exchange_order_id = Some("\t".into());
        a.push_external_fill(mk_fill(
            Venue::Bulk,
            "loss-258",
            Side::Sell,
            4.,
            50.,
            FeeStatus::ConfirmedZero,
            T + 2,
            T + 2,
        ));
        e.on_event(CoreEvent::TradeFill(anon)).unwrap();
        assert_eq!(e.ledger.pending_count(), 1);

        // Round 1: scan 64 pages * limit=2 -> stops at scan_cursor="128" with confirmed watermark held at "0".
        let out0 = e
            .backfill_fills_page(Venue::Bulk, 2, T + 3)
            .unwrap()
            .unwrap();
        assert!(!out0.complete && !out0.watermark_advanced);
        assert_eq!(
            e.oms.storage().scan_cursor(Venue::Bulk).unwrap().as_deref(),
            Some("128")
        );
        assert_eq!(
            e.ledger.watermark(Venue::Bulk).unwrap().cursor.as_deref(),
            Some("0")
        );

        // Round 2: inject transient MissingFields right at scan_cursor="128":
        // scan_cursor MUST hold at "128" (never rewind to "0" and never advance confirmed watermark!).
        a.with_faults(|f| {
            f.push_fill_page(FillPageFault::MissingFields);
        });
        let out = e
            .backfill_fills_page(Venue::Bulk, 64, T + 4)
            .unwrap()
            .unwrap();
        assert!(!out.complete && !out.watermark_advanced);
        assert_eq!(
            e.oms.storage().scan_cursor(Venue::Bulk).unwrap().as_deref(),
            Some("128")
        );
        assert_eq!(
            e.ledger.watermark(Venue::Bulk).unwrap().cursor.as_deref(),
            Some("0")
        );
        assert_eq!(e.ledger.pending_count(), 1);

        // Crash & restart right at scan_cursor="128": resume scanning without losing progress,
        // discover the 257th record, replay from confirmed watermark "0", book -200 loss & latch stop-loss!
        drop(e);
        let (mut e, _, _) = setup(Storage::open_file(&db).unwrap());
        attach(&mut e, &a, &b);
        assert_eq!(
            e.oms.storage().scan_cursor(Venue::Bulk).unwrap().as_deref(),
            Some("128")
        );
        assert!(e.oms.storage().history_incomplete(Venue::Bulk).unwrap());
        let out2 = e
            .backfill_fills_page(Venue::Bulk, 64, T + 5)
            .unwrap()
            .unwrap();
        assert!(out2.complete && out2.watermark_advanced);
        assert_eq!(e.ledger.pending_count(), 0);
        assert!(e.oms.storage().scan_cursor(Venue::Bulk).unwrap().is_none());
        assert_eq!(
            e.ledger.watermark(Venue::Bulk).unwrap().cursor.as_deref(),
            Some("258")
        );
        assert_eq!(e.ledger.realized_trade_pnl(), Usd::from_dollars(-200));
        assert!(e.risk.is_halted());
        assert!(b.placed_requests().is_empty());
    }

    #[test]
    fn blank_pair_id_and_pending_id_preservation_across_duplicates_and_restart() {
        let dir = tempdir().unwrap();
        let db = dir.path().join("blank_pair.db");
        let (mut e, a, b) = setup(Storage::open_file(&db).unwrap());
        a.set_auto_fill_maker(true);
        e.on_tick(T).unwrap();

        // 1. Live fill for local order carrying blank pair_id + blank CID/OID must normalize cleanly
        //    (no false identity conflict, no double fee, no dirty "" pair summary).
        let mut f = a.fetch_fills_page(None, 1).unwrap().fills.remove(0);
        let fee = f.fee_status.fee_usd_or_zero();
        f.client_order_id = Some("  ".into());
        f.exchange_order_id = Some("".into());
        f.pair_id = Some(" \t ".into());
        e.on_event(CoreEvent::TradeFill(f.clone())).unwrap();
        assert_eq!(e.ledger.pending_count(), 1);
        assert_eq!(e.ledger.total_fees(), fee);
        assert!(e.ledger.pair_pnl("").is_none());
        assert!(e.ledger.pair_pnl(" \t ").is_none());

        // 2. External unknown fill: first with real external IDs, then redelivered with blank IDs ->
        //    must preserve the already-known external IDs across memory & SQLite restart!
        let mut ext = mk_fill(
            Venue::Bulk,
            "ext-preserve",
            Side::Buy,
            1.0,
            184.0,
            FeeStatus::Reported(Usd::from_cents(50)),
            T + 1,
            T + 1,
        );
        ext.symbol = "SOL".into();
        ext.client_order_id = None;
        ext.exchange_order_id = None;
        ext.pair_id = None;
        e.on_event(CoreEvent::TradeFill(ext.clone())).unwrap();
        ext.client_order_id = Some("ext-cid".into());
        ext.exchange_order_id = Some("ext-oid".into());
        e.on_event(CoreEvent::TradeFill(ext.clone())).unwrap();
        let mut ext_blank = ext.clone();
        ext_blank.client_order_id = Some("  ".into());
        ext_blank.exchange_order_id = Some("".into());
        ext_blank.pair_id = Some("\n".into());
        e.on_event(CoreEvent::TradeFill(ext_blank)).unwrap();

        let stored_ext = e
            .oms
            .storage()
            .load_all()
            .unwrap()
            .fills
            .into_iter()
            .find(|r| r.fill_id == "ext-preserve")
            .unwrap();
        assert_eq!(stored_ext.client_order_id.as_deref(), Some("ext-cid"));
        assert_eq!(stored_ext.exchange_order_id.as_deref(), Some("ext-oid"));
        assert_eq!(stored_ext.pair_id, None);

        // 3. bind_late_order_attribution rejects blank pair_id.
        assert!(e
            .ledger
            .bind_late_order_attribution(
                e.oms.storage_mut(),
                Venue::Bulk,
                "oid-1",
                "cid-1",
                "   ",
                FeeStatus::Missing,
                T + 2,
            )
            .is_err());

        // 4. Restart & tick: local blank-pair fill resolves cleanly via backfill; external remains pending.
        drop(e);
        let (mut e, _, _) = setup(Storage::open_file(&db).unwrap());
        attach(&mut e, &a, &b);
        e.on_tick(T + 3).unwrap();
        assert_eq!(e.ledger.pending_count(), 1);
        assert_eq!(e.ledger.total_fees(), fee);
        assert!(!e.risk.is_halted());
        let stored_ext_after = e.ledger.get_fill(Venue::Bulk, "ext-preserve").unwrap();
        assert_eq!(stored_ext_after.client_order_id.as_deref(), Some("ext-cid"));
        assert_eq!(
            stored_ext_after.exchange_order_id.as_deref(),
            Some("ext-oid")
        );
    }
}
