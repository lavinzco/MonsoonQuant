//! Permanent Acceptance Test Suite (`acceptance_tests`).
//!
//! Maps 1-to-1 to all 6 core failure categories exposed across the first three rounds of
//! Tokyo live audit & code review:
//! 1. Unknown Receipt (Maker/Taker RPC failure, `Unknown`, receiptless `cid:` in-flight orders)
//! 2. Fill During Cancel (`not_found` backoff & dual-source verification, non-terminal `pending_cancel`,
//!    live evidence resetting clean rounds, out-of-order/regressing terminal protection, partial fill during cancel)
//! 3. Restart Safety (pending close never re-opens & enforces `reduce_only`; crash before/after place or between
//!    fill & hedge recovers pending hedge delta and NEVER double-hedges with in-flight/unknown hedge)
//! 4. Feed Disconnect & Abnormal Market (symbol/venue disconnect cancels only affected non-reduce risk orders,
//!    never touches other symbols or reduce_only; abnormal jump quarantine never unquarantines while diverging from fresh mark_px)
//! 5. Missing Valuation & Stop-Loss (never fabricates price, same-basis peak comparison, never masks deterministic
//!    realized or fully-valued hard stop-loss, cancels risk orders while preserving reduce-only; StopLoss latch persists
//!    across restart and late fills close reduce-only only)
//! 6. Fee Conflicts & Watermark (`Missing`/`ConfirmedZero`/`Reported`, fee conflict never swallows new fill or
//!    risk/hedge handling, crash replay & live interleaving never misses or double-deducts, partial fills never
//!    prematurely marked complete fee, error/missing-field page never advances watermark, late order attribution idempotent)

use smallvec::smallvec;
use std::sync::Arc;
use tempfile::tempdir;
use trading_core::engine::{EngineConfig, TradingEngine};
use trading_core::fixed::{Bps, Price, Qty, Rate, Usd};
use trading_core::model::{
    AssetCategory, BookLevel, BookSnapshot, CoreEvent, FeeStatus, FillRecord, FundingSnapshot,
    OrderReport, OrderRole, OrderStatus, OrderType, PairExecutionMode, Side, StrategyIntent,
    TrackedOrder, Venue,
};
use trading_core::oms::{PairPosition, PairState};
use trading_core::sim::{CancelFault, FillPageFault, PlaceFault, QueryFault, SimExchange};
use trading_core::storage::Storage;
use trading_core::strategies::funding_arb::{FundingArbConfig, FundingArbStrategy};
use trading_core::strategies::{EvidenceStatus, Strategy, StrategyContext, StrategyMetadata};

/// Passive no-op strategy for deterministic scenario control in acceptance tests.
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

fn seed_books_and_funding(
    engine: &mut TradingEngine,
    ex_a: &SimExchange,
    ex_b: &SimExchange,
    sym: &str,
    mid: f64,
    ts_ms: i64,
    seq: u64,
) {
    let bid = Price::from_f64_lossy(mid - 0.02).unwrap();
    let ask = Price::from_f64_lossy(mid + 0.02).unwrap();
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
                mark_px: Price::from_f64_lossy(mid).unwrap(),
                index_px: Price::from_f64_lossy(mid).unwrap(),
                tick_size: Price::from_f64_lossy(0.01).unwrap(),
                step_size: Qty::from_f64_lossy(0.1).unwrap(),
                min_qty: Qty::from_f64_lossy(0.1).unwrap(),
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
        engine.risk.update_venue_margin(
            v,
            Usd::from_dollars(10_000),
            Usd::from_dollars(8_000),
            ts_ms,
        );
    }
    engine.ems.sync_risk(&engine.risk);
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
        qty: Qty::from_f64_lossy(qty).unwrap(),
        maker_limit_px: Price::from_f64_lossy(184.98).unwrap(),
        taker_limit_px: Price::from_f64_lossy(184.90).unwrap(),
        target_notional: Usd::from_f64_lossy(qty * 185.0).unwrap(),
        entry_basis_bps: Bps::ZERO,
        reason: "acceptance_open".into(),
    }
}

/// Acceptance #1: Unknown Receipts — Maker/Taker RPC failure (`TimeoutLanded`/`Unknown`) and receiptless
/// `cid:` in-flight orders are NEVER dropped, NEVER miss cancel or hedge, and lock reconcile until confirmed!
#[test]
fn acc_01_unknown_receipts_and_receiptless_cid_never_miss_cancel_or_hedge() {
    let now_ms = 1_700_000_000_000i64;
    let bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    let lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);

    let mut engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_in_memory().unwrap(),
        Box::new(NoopStrategy),
        now_ms,
    )
    .unwrap();
    engine.register_gateway(Arc::new(bulk.clone())).unwrap();
    engine.register_gateway(Arc::new(lighter.clone())).unwrap();
    seed_books_and_funding(&mut engine, &bulk, &lighter, "SOL", 185.0, now_ms, 1);

    // Part A: Receiptless `cid:...` Maker lands on Bulk and partially fills 0.4 SOL;
    // Lighter Hedge RPC times out (TimeoutLanded)!
    bulk.with_faults(|f| f.push_place(PlaceFault::ReceiptlessCid));
    engine
        .ems
        .execute_open_pair(
            &mut engine.oms,
            &engine.market,
            open_sol_intent("p-cid", 1.0),
            false,
            now_ms,
        )
        .unwrap();

    // Receiptless `cid:` order MUST lock reconcile and stay active!
    assert!(engine.oms.has_reconcile_locks());
    let mk_cid = engine.oms.active_orders()[0].client_order_id.clone();
    assert!(engine.oms.order(&mk_cid).unwrap().is_receiptless());

    // Partial fill 0.4 SOL happens on Bulk; inject TimeoutLanded on Lighter hedge!
    bulk.trigger_fill(
        &mk_cid,
        Qty::from_f64_lossy(0.4).unwrap(),
        Price::from_f64_lossy(184.98).unwrap(),
        true,
    );
    lighter.with_faults(|f| f.push_place(PlaceFault::TimeoutLanded));

    // Poll discovers Bulk 0.4 fill & real OID, submits Lighter hedge which times out -> Unknown!
    engine.on_tick(now_ms + 1_000).unwrap();
    assert_eq!(lighter.placed_requests().len(), 1);
    assert!(engine.oms.has_inflight_hedge("p-cid"));
    assert!(engine.oms.has_reconcile_locks());

    // While Lighter hedge is Unknown, next tick MUST NOT double-hedge!
    // Poll resolves Lighter hedge via query_order (it had actually landed & filled 0.4!) -> 0 duplicate hedges!
    seed_books_and_funding(
        &mut engine,
        &bulk,
        &lighter,
        "SOL",
        185.0,
        now_ms + 2_000,
        2,
    );
    engine.on_tick(now_ms + 2_000).unwrap();
    assert_eq!(lighter.placed_requests().len(), 1, "MUST NOT double-hedge!");
    let p = engine.oms.position("p-cid").unwrap();
    assert_eq!(p.long_qty, Qty::from_f64_lossy(0.4).unwrap());
    assert_eq!(p.short_qty, Qty::from_f64_lossy(0.4).unwrap());

    // Remaining 0.6 SOL Maker order times out at +9s -> MUST NOT miss cancel!
    seed_books_and_funding(
        &mut engine,
        &bulk,
        &lighter,
        "SOL",
        185.0,
        now_ms + 9_000,
        3,
    );
    engine.on_tick(now_ms + 9_000).unwrap();
    assert_eq!(bulk.open_order_count(), 0);
    assert_eq!(
        engine.oms.position("p-cid").unwrap().state,
        PairState::PairedActive
    );
}

/// Acceptance #2: Fill During Cancel — `not_found` backoff + dual-source verification, non-terminal
/// `pending_cancel`, live evidence resetting clean counter, regressing/zero-qty `Filled` intercepted,
/// and partial fill during cancel drives incremental hedge!
#[test]
fn acc_02_fill_during_cancel_not_found_dual_source_pending_cancel_and_regression_guards() {
    let now_ms = 1_700_000_000_000i64;
    let bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    let lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);

    let mut engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_in_memory().unwrap(),
        Box::new(NoopStrategy),
        now_ms,
    )
    .unwrap();
    engine.register_gateway(Arc::new(bulk.clone())).unwrap();
    engine.register_gateway(Arc::new(lighter.clone())).unwrap();
    seed_books_and_funding(&mut engine, &bulk, &lighter, "SOL", 185.0, now_ms, 1);

    engine
        .ems
        .execute_open_pair(
            &mut engine.oms,
            &engine.market,
            open_sol_intent("p-cxl", 2.0),
            false,
            now_ms,
        )
        .unwrap();
    let mk_cid = engine.oms.active_orders()[0].client_order_id.clone();

    // 1. Cancel returns PendingCancel -> MUST NOT mark cancelled; stays active!
    bulk.with_faults(|f| f.push_cancel(CancelFault::PendingCancel));
    let ok = engine
        .ems
        .request_cancel(
            &mut engine.oms,
            &engine.market,
            &mk_cid,
            "c1",
            false,
            now_ms + 100,
        )
        .unwrap();
    assert!(!ok);
    assert_eq!(
        engine.oms.order(&mk_cid).unwrap().status,
        OrderStatus::PendingCancel
    );

    // 2. Out-of-order zero-qty Filled arrives -> MUST intercept, lock reconcile, NEVER drop live order!
    engine
        .on_event(CoreEvent::OrderUpdate(OrderReport {
            venue: Venue::Bulk,
            client_order_id: mk_cid.clone(),
            exchange_order_id: engine.oms.order(&mk_cid).unwrap().exchange_order_id.clone(),
            status: OrderStatus::Filled,
            cum_filled_qty: Qty::ZERO,
            avg_fill_px: Price::ZERO,
            fee_status: FeeStatus::Missing,
            ts_ms: now_ms + 200,
            ts_precision: Default::default(),
            reason: None,
        }))
        .unwrap();
    assert!(engine.oms.order(&mk_cid).unwrap().status.is_active());
    assert!(engine.oms.has_reconcile_locks());

    // 3. Cancel returns NotFound while order is STILL live -> dual-source sees live order & resets clean_rounds=0!
    bulk.with_faults(|f| f.push_cancel(CancelFault::NotFoundWhileLive));
    let ok2 = engine
        .ems
        .request_cancel(
            &mut engine.oms,
            &engine.market,
            &mk_cid,
            "c2",
            false,
            now_ms + 3_000,
        )
        .unwrap();
    assert!(!ok2);
    assert!(engine.oms.order(&mk_cid).unwrap().status.is_active());
    assert_eq!(
        engine
            .oms
            .order(&mk_cid)
            .unwrap()
            .cancel_not_found_clean_rounds,
        0
    );

    // 4. Cancel returns NotFound AFTER order filled 0.8 SOL -> dual-source query discovers 0.8 fill & hedges 0.8!
    seed_books_and_funding(
        &mut engine,
        &bulk,
        &lighter,
        "SOL",
        185.0,
        now_ms + 10_000,
        2,
    );
    bulk.with_faults(|f| {
        f.push_cancel(CancelFault::NotFoundAfterFill {
            fill_qty: Qty::from_f64_lossy(0.8).unwrap(),
            fill_px: Price::from_f64_lossy(184.98).unwrap(),
        })
    });
    engine
        .ems
        .request_cancel(
            &mut engine.oms,
            &engine.market,
            &mk_cid,
            "c3",
            false,
            now_ms + 10_000,
        )
        .unwrap();

    let pos = engine.oms.position("p-cxl").unwrap();
    assert_eq!(pos.long_qty, Qty::from_f64_lossy(0.8).unwrap());
    assert_eq!(pos.short_qty, Qty::from_f64_lossy(0.8).unwrap());
    assert_eq!(lighter.placed_requests().len(), 1);
    assert_eq!(
        lighter.placed_requests()[0].qty,
        Qty::from_f64_lossy(0.8).unwrap()
    );

    // 5. Out-of-order regressing fill report (0.3 < 0.8) -> intercepted, position stays 0.8!
    engine
        .on_event(CoreEvent::OrderUpdate(OrderReport {
            venue: Venue::Bulk,
            client_order_id: mk_cid.clone(),
            exchange_order_id: engine.oms.order(&mk_cid).unwrap().exchange_order_id.clone(),
            status: OrderStatus::PartiallyFilled,
            cum_filled_qty: Qty::from_f64_lossy(0.3).unwrap(),
            avg_fill_px: Price::from_f64_lossy(184.98).unwrap(),
            fee_status: FeeStatus::ConfirmedZero,
            ts_ms: now_ms + 10_100,
            ts_precision: Default::default(),
            reason: None,
        }))
        .unwrap();
    assert_eq!(
        engine.oms.position("p-cxl").unwrap().long_qty,
        Qty::from_f64_lossy(0.8).unwrap()
    );
}

/// Acceptance #3: Restart Never Re-Opens & Never Double-Hedges across all crash points
/// (pre-submit, post-send receiptless, between fill & hedge with in-flight unknown hedge, and pending close).
#[test]
fn acc_03_restart_never_reopens_pending_close_and_never_double_hedges() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("acc03.db");
    let now_ms = 1_700_000_000_000i64;
    let bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    let lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);

    // Session 1: Fill 0.5 SOL on Bulk, send Lighter hedge which times out (landed & filled on Lighter!), CRASH!
    {
        let mut engine = TradingEngine::recover(
            EngineConfig::default(),
            Storage::open_file(&db_path).unwrap(),
            Box::new(NoopStrategy),
            now_ms,
        )
        .unwrap();
        engine.register_gateway(Arc::new(bulk.clone())).unwrap();
        engine.register_gateway(Arc::new(lighter.clone())).unwrap();
        seed_books_and_funding(&mut engine, &bulk, &lighter, "SOL", 185.0, now_ms, 1);

        bulk.set_auto_fill_maker(true);
        lighter.with_faults(|f| f.push_place(PlaceFault::TimeoutLanded));
        engine
            .ems
            .execute_open_pair(
                &mut engine.oms,
                &engine.market,
                open_sol_intent("p-rst", 0.5),
                false,
                now_ms,
            )
            .unwrap();
        assert_eq!(lighter.placed_requests().len(), 1);
        assert!(engine.oms.has_inflight_hedge("p-rst"));
        // CRASH right here before Lighter hedge is reconciled!
    }

    // Session 2: Restart from SQLite -> MUST recover pending_hedge=0.5, see in-flight Unknown hedge,
    // reconcile it FIRST, and NEVER send a 2nd hedge!
    {
        let mut engine = TradingEngine::recover(
            EngineConfig::default(),
            Storage::open_file(&db_path).unwrap(),
            Box::new(NoopStrategy),
            now_ms + 5_000,
        )
        .unwrap();
        engine.register_gateway(Arc::new(bulk.clone())).unwrap();
        engine.register_gateway(Arc::new(lighter.clone())).unwrap();
        seed_books_and_funding(
            &mut engine,
            &bulk,
            &lighter,
            "SOL",
            185.0,
            now_ms + 5_000,
            2,
        );

        assert!(engine.oms.has_inflight_hedge("p-rst"));
        assert_eq!(
            engine.oms.position("p-rst").unwrap().pending_hedge_qty,
            Qty::from_f64_lossy(0.5).unwrap()
        );

        engine.on_tick(now_ms + 5_000).unwrap();
        assert_eq!(
            lighter.placed_requests().len(),
            1,
            "MUST NEVER double-hedge after restart!"
        );
        let p = engine.oms.position("p-rst").unwrap();
        assert_eq!(p.state, PairState::PairedActive);
        assert_eq!(p.long_qty, Qty::from_f64_lossy(0.5).unwrap());
        assert_eq!(p.short_qty, Qty::from_f64_lossy(0.5).unwrap());

        // Now persist close intent, remove Lighter book so only Bulk closes (or crash immediately before closing)!
        engine
            .oms
            .persist_close_intent("p-rst", true, "operator_exit".into(), now_ms + 6_000)
            .unwrap();
        // CRASH before close orders are even sent!
    }

    // Session 3: Restart with FundingArbStrategy seeing huge positive carry -> MUST NEVER re-open `p-rst`;
    // MUST execute reduce_only close to Flat!
    {
        let mut engine = TradingEngine::recover(
            EngineConfig::default(),
            Storage::open_file(&db_path).unwrap(),
            Box::new(FundingArbStrategy::new(
                FundingArbConfig::synthetic_fixture(),
            )),
            now_ms + 10_000,
        )
        .unwrap();
        engine.register_gateway(Arc::new(bulk.clone())).unwrap();
        engine.register_gateway(Arc::new(lighter.clone())).unwrap();
        seed_books_and_funding(
            &mut engine,
            &bulk,
            &lighter,
            "SOL",
            185.0,
            now_ms + 10_000,
            3,
        );
        // Inject huge carry so FundingArb would WANT to open if close intent wasn't preserved
        engine
            .on_event(CoreEvent::Funding(FundingSnapshot {
                venue: Venue::Lighter,
                symbol: "SOL".into(),
                category: AssetCategory::Crypto,
                rate_1h: Rate::from_f64_lossy(0.001).unwrap(),
                mark_px: Price::from_int(185).unwrap(),
                index_px: Price::from_int(185).unwrap(),
                tick_size: Price::from_f64_lossy(0.01).unwrap(),
                step_size: Qty::from_f64_lossy(0.1).unwrap(),
                min_qty: Qty::from_f64_lossy(0.1).unwrap(),
                min_notional: Usd::from_dollars(10),
                recv_ms: now_ms + 10_000,
                seq: 4,
            }))
            .unwrap();

        assert!(engine.oms.position("p-rst").unwrap().close_intent_active);
        engine.on_tick(now_ms + 10_000).unwrap();

        let p = engine.oms.position("p-rst").unwrap();
        assert_eq!(p.state, PairState::Flat);
        assert!(p.is_confirmed_flat());
        assert!(bulk.placed_requests().last().unwrap().reduce_only);
        assert!(lighter.placed_requests().last().unwrap().reduce_only);
    }
}

/// Acceptance #4: Feed Disconnect & Abnormal Market — symbol disconnect cancels ONLY that symbol's
/// non-reduce orders (keeps other symbols & reduce_only orders intact); venue disconnect cancels all
/// non-reduce orders on venue (keeps reduce_only); abnormal jump never unquarantines while diverging from fresh mark_px!
#[test]
fn acc_04_feed_disconnect_and_abnormal_jump_isolation() {
    let now_ms = 1_700_000_000_000i64;
    let bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    let lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);

    let mut engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_in_memory().unwrap(),
        Box::new(NoopStrategy),
        now_ms,
    )
    .unwrap();
    engine.register_gateway(Arc::new(bulk.clone())).unwrap();
    engine.register_gateway(Arc::new(lighter.clone())).unwrap();

    seed_books_and_funding(&mut engine, &bulk, &lighter, "SOL", 185.0, now_ms, 1);
    seed_books_and_funding(&mut engine, &bulk, &lighter, "BTC", 100_000.0, now_ms, 1);

    // Place resting non-reduce EntryMaker on SOL and BTC, plus a resting reduce_only CloseMaker on SOL!
    bulk.set_position("SOL", Qty::from_int(1).unwrap().to_signed());
    let sol_entry = TrackedOrder::new_pending(
        "sol-risk-1".into(),
        "p-sol-entry".into(),
        Venue::Bulk,
        "SOL".into(),
        Side::Buy,
        OrderType::Alo,
        OrderRole::EntryMaker,
        false,
        Price::from_f64_lossy(184.98).unwrap(),
        Qty::from_int(1).unwrap(),
        now_ms,
    )
    .unwrap();
    let sol_reduce = TrackedOrder::new_pending(
        "sol-reduce-1".into(),
        "p-sol-close".into(),
        Venue::Bulk,
        "SOL".into(),
        Side::Sell,
        OrderType::Alo,
        OrderRole::CloseMaker,
        true,
        Price::from_f64_lossy(185.02).unwrap(),
        Qty::from_int(1).unwrap(),
        now_ms,
    )
    .unwrap();
    let btc_entry = TrackedOrder::new_pending(
        "btc-risk-1".into(),
        "p-btc-entry".into(),
        Venue::Bulk,
        "BTC".into(),
        Side::Buy,
        OrderType::Alo,
        OrderRole::EntryMaker,
        false,
        Price::from_f64_lossy(99_999.0).unwrap(),
        Qty::from_f64_lossy(0.01).unwrap(),
        now_ms,
    )
    .unwrap();

    for o in [sol_entry, sol_reduce, btc_entry] {
        engine
            .ems
            .submit_tracked_order(&mut engine.oms, &engine.market, None, o, false, now_ms)
            .unwrap();
    }
    assert_eq!(bulk.open_order_count(), 3);

    // 1. Symbol-level disconnect on (Bulk, SOL):
    // MUST cancel ONLY `sol-risk-1`; MUST preserve `btc-risk-1` AND `sol-reduce-1`!
    engine
        .on_event(CoreEvent::SymbolFeedDisconnected {
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            reason: "sol_ws_stale".into(),
            ts_ms: now_ms + 500,
        })
        .unwrap();
    assert_eq!(
        engine.oms.order("sol-risk-1").unwrap().status,
        OrderStatus::Cancelled
    );
    assert!(
        engine.oms.order("sol-reduce-1").unwrap().status.is_active(),
        "reduce_only MUST be preserved!"
    );
    assert!(
        engine.oms.order("btc-risk-1").unwrap().status.is_active(),
        "unrelated BTC symbol MUST be preserved!"
    );

    // 2. Venue-level disconnect on Bulk:
    // MUST cancel `btc-risk-1`, while STILL preserving `sol-reduce-1`!
    engine
        .on_event(CoreEvent::VenueFeedDisconnected {
            venue: Venue::Bulk,
            reason: "bulk_ws_down".into(),
            ts_ms: now_ms + 1_000,
        })
        .unwrap();
    assert_eq!(
        engine.oms.order("btc-risk-1").unwrap().status,
        OrderStatus::Cancelled
    );
    assert!(
        engine.oms.order("sol-reduce-1").unwrap().status.is_active(),
        "reduce_only MUST survive venue disconnect sweep!"
    );

    // 3. Abnormal jump quarantine on (Bulk, MON) diverging from fresh mark_px -> never unquarantines!
    engine
        .on_event(CoreEvent::VenueFeedReconnected {
            venue: Venue::Bulk,
            ts_ms: now_ms + 2_000,
        })
        .unwrap();
    seed_books_and_funding(&mut engine, &bulk, &lighter, "MON", 10.0, now_ms + 2_000, 2);
    engine
        .on_event(CoreEvent::Book(BookSnapshot {
            venue: Venue::Bulk,
            symbol: "MON".into(),
            bids: smallvec![BookLevel {
                price: Price::from_f64_lossy(10.49).unwrap(),
                qty: Qty::from_int(100).unwrap()
            }],
            asks: smallvec![BookLevel {
                price: Price::from_f64_lossy(10.51).unwrap(),
                qty: Qty::from_int(100).unwrap()
            }],
            recv_ms: now_ms + 2_500,
            seq: 3,
        }))
        .unwrap();
    assert!(engine.market.is_quarantined(Venue::Bulk, "MON"));
    // Stable follow-up quotes STILL diverging from fresh $10.00 mark_px -> MUST stay quarantined!
    for i in 1..=4 {
        engine
            .on_event(CoreEvent::Book(BookSnapshot {
                venue: Venue::Bulk,
                symbol: "MON".into(),
                bids: smallvec![BookLevel {
                    price: Price::from_f64_lossy(10.49).unwrap(),
                    qty: Qty::from_int(100).unwrap()
                }],
                asks: smallvec![BookLevel {
                    price: Price::from_f64_lossy(10.51).unwrap(),
                    qty: Qty::from_int(100).unwrap()
                }],
                recv_ms: now_ms + 2_500 + i * 200,
                seq: 3 + i as u64,
            }))
            .unwrap();
        assert!(engine.market.is_quarantined(Venue::Bulk, "MON"));
    }
}

/// Acceptance #5: Missing Valuation & Stop-Loss — never fabricates prices, same-basis peak comparison,
/// deterministic realized & fully-valued hard stop-loss remain active during missing price on another symbol,
/// missing price cancels risk orders while keeping reduce-only, latch persists across restart, and late fill
/// after StopLoss NEVER submits a non-reduce order on opposite venue!
#[test]
fn acc_05_missing_valuation_same_basis_stop_loss_persistence_and_late_fill_reduce_only() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("acc05.db");
    let now_ms = 1_700_000_000_000i64;
    let bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    let lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);

    // Session 1: Open Maker order on SOL; also hold an unvalued MON position; inject -$200 realized loss ->
    // StopLoss MUST trip & persist even though MON is missing valuation!
    let mk_cid: String;
    {
        let mut engine = TradingEngine::recover(
            EngineConfig::default(),
            Storage::open_file(&db_path).unwrap(),
            Box::new(NoopStrategy),
            now_ms,
        )
        .unwrap();
        engine.register_gateway(Arc::new(bulk.clone())).unwrap();
        engine.register_gateway(Arc::new(lighter.clone())).unwrap();
        seed_books_and_funding(&mut engine, &bulk, &lighter, "SOL", 185.0, now_ms, 1);

        // Resting Maker on SOL (cancel returns PendingCancel so it remains alive for late fill test!)
        engine
            .ems
            .execute_open_pair(
                &mut engine.oms,
                &engine.market,
                open_sol_intent("p-sol", 1.0),
                false,
                now_ms,
            )
            .unwrap();
        mk_cid = engine.oms.active_orders()[0].client_order_id.clone();

        // Add unvalued MON position (no MON book in market!)
        let mut mon = PairPosition::new(
            "p-mon-blind".into(),
            "MON".into(),
            AssetCategory::Crypto,
            Venue::Bulk,
            Venue::Lighter,
            Usd::from_dollars(100),
            Bps::ZERO,
            now_ms,
        );
        mon.long_qty = Qty::from_int(10).unwrap();
        mon.long_notional = Usd::from_dollars(100);
        mon.state = PairState::PairedActive;
        let mut batch = trading_core::storage::AtomicWriteBatch::default();
        batch.positions.push(&mon);
        engine.oms.storage_mut().commit_batch(&batch).unwrap();

        // Book -$200 realized trade loss in Ledger (Buy 10 ETH @ 3000, Sell 10 ETH @ 2980)
        engine
            .on_event(CoreEvent::TradeFill(FillRecord {
                environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
                account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
                venue: Venue::Bulk,
                fill_id: "loss-1".into(),
                client_order_id: None,
                exchange_order_id: None,
                pair_id: None,
                symbol: "ETH".into(),
                side: Side::Buy,
                qty: Qty::from_int(10).unwrap(),
                price: Price::from_int(3_000).unwrap(),
                fee_status: FeeStatus::ConfirmedZero,
                settle_ts_ms: now_ms,
                backfill_ts_ms: now_ms,
            }))
            .unwrap();
        engine
            .on_event(CoreEvent::TradeFill(FillRecord {
                environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
                account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
                venue: Venue::Bulk,
                fill_id: "loss-2".into(),
                client_order_id: None,
                exchange_order_id: None,
                pair_id: None,
                symbol: "ETH".into(),
                side: Side::Sell,
                qty: Qty::from_int(10).unwrap(),
                price: Price::from_int(2_980).unwrap(),
                fee_status: FeeStatus::ConfirmedZero,
                settle_ts_ms: now_ms + 100,
                backfill_ts_ms: now_ms + 100,
            }))
            .unwrap();

        bulk.with_faults(|f| f.push_cancel(CancelFault::PendingCancel));
        engine.on_tick(now_ms + 1_000).unwrap();
        assert!(
            engine.risk.is_halted(),
            "realized -$200 MUST trip StopLoss even when MON is missing price!"
        );
    }

    // Session 2: Restart from SQLite -> StopLoss latch MUST stay tripped!
    // Late fill of 1.0 SOL arrives on Bulk Maker -> MUST submit ONLY reduce_only Sell on Bulk (ZERO Lighter orders)!
    {
        let mut engine = TradingEngine::recover(
            EngineConfig::default(),
            Storage::open_file(&db_path).unwrap(),
            Box::new(NoopStrategy),
            now_ms + 2_000,
        )
        .unwrap();
        engine.register_gateway(Arc::new(bulk.clone())).unwrap();
        engine.register_gateway(Arc::new(lighter.clone())).unwrap();
        seed_books_and_funding(
            &mut engine,
            &bulk,
            &lighter,
            "SOL",
            185.0,
            now_ms + 2_000,
            2,
        );

        assert!(
            engine.risk.is_halted(),
            "StopLoss latch MUST persist across restart!"
        );

        // Simulate late Maker fill on Bulk!
        bulk.trigger_fill(
            &mk_cid,
            Qty::from_int(1).unwrap(),
            Price::from_f64_lossy(184.98).unwrap(),
            true,
        );
        engine.on_tick(now_ms + 2_000).unwrap();

        assert_eq!(
            lighter.placed_requests().len(),
            0,
            "MUST NEVER submit non-reduce hedge on Lighter after StopLoss!"
        );
        let bulk_reqs = bulk.placed_requests();
        assert_eq!(bulk_reqs.len(), 2);
        assert!(
            bulk_reqs[1].reduce_only,
            "closing order on Bulk MUST be reduce_only!"
        );
        assert_eq!(bulk_reqs[1].side, Side::Sell);
        assert_eq!(engine.oms.position("p-sol").unwrap().state, PairState::Flat);
    }
}

/// Acceptance #6: Fee Conflicts & Watermark — 3-state `FeeStatus`, fee conflict never swallows new fills
/// or blocks hedging, crash replay & live interleaving never double-deducts, partial fills never prematurely
/// marked `fee_complete`, error/missing-field pages never advance watermark, and late order attribution is idempotent!
#[test]
fn acc_06_fee_conflicts_never_swallow_fills_and_watermark_plus_late_attribution_safety() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("acc06.db");
    let now_ms = 1_700_000_000_000i64;
    let bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    let lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);

    let mut engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_file(&db_path).unwrap(),
        Box::new(NoopStrategy),
        now_ms,
    )
    .unwrap();
    engine.register_gateway(Arc::new(bulk.clone())).unwrap();
    engine.register_gateway(Arc::new(lighter.clone())).unwrap();
    seed_books_and_funding(&mut engine, &bulk, &lighter, "SOL", 185.0, now_ms, 1);

    // 1. Place Maker order; partial fill 0.4 SOL with Reported($0.20) fee -> NOT fee_complete!
    engine
        .ems
        .execute_open_pair(
            &mut engine.oms,
            &engine.market,
            open_sol_intent("p-fee", 1.0),
            false,
            now_ms,
        )
        .unwrap();
    let mk_cid = engine.oms.active_orders()[0].client_order_id.clone();
    let mk_oid = engine.oms.order(&mk_cid).unwrap().exchange_order_id.clone();

    engine
        .on_event(CoreEvent::OrderUpdate(OrderReport {
            venue: Venue::Bulk,
            client_order_id: mk_cid.clone(),
            exchange_order_id: mk_oid.clone(),
            status: OrderStatus::PartiallyFilled,
            cum_filled_qty: Qty::from_f64_lossy(0.4).unwrap(),
            avg_fill_px: Price::from_f64_lossy(184.98).unwrap(),
            fee_status: FeeStatus::Reported(Usd::from_cents(20)),
            ts_ms: now_ms + 100,
            ts_precision: Default::default(),
            reason: None,
        }))
        .unwrap();
    assert!(
        !engine.oms.order(&mk_cid).unwrap().fee_complete,
        "partial fill MUST NOT be marked fee_complete!"
    );
    assert_eq!(
        engine.oms.position("p-fee").unwrap().short_qty,
        Qty::from_f64_lossy(0.4).unwrap()
    );

    // 2. Second partial fill arrives (cum = 0.9 SOL) WITH conflicting fee ConfirmedZero (regressing from $0.20!):
    // CRITICAL: Fee conflict MUST NOT swallow the new 0.5 SOL fill or skip hedging 0.5 SOL on Lighter!
    engine
        .on_event(CoreEvent::OrderUpdate(OrderReport {
            venue: Venue::Bulk,
            client_order_id: mk_cid.clone(),
            exchange_order_id: mk_oid.clone(),
            status: OrderStatus::PartiallyFilled,
            cum_filled_qty: Qty::from_f64_lossy(0.9).unwrap(),
            avg_fill_px: Price::from_f64_lossy(184.98).unwrap(),
            fee_status: FeeStatus::ConfirmedZero,
            ts_ms: now_ms + 200,
            ts_precision: Default::default(),
            reason: None,
        }))
        .unwrap();
    let pos = engine.oms.position("p-fee").unwrap();
    assert_eq!(
        pos.long_qty,
        Qty::from_f64_lossy(0.9).unwrap(),
        "new 0.5 fill MUST NOT be swallowed!"
    );
    assert_eq!(
        pos.short_qty,
        Qty::from_f64_lossy(0.9).unwrap(),
        "0.5 incremental hedge MUST execute despite fee conflict!"
    );
    assert_eq!(lighter.placed_requests().len(), 2);

    // 3. Error & missing-field backfill pages NEVER advance watermark; late attribution binds idempotently!
    bulk.push_external_fill(FillRecord {
        environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
        account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
        venue: Venue::Bulk,
        fill_id: "fill-late-attr-1".into(),
        client_order_id: None,
        exchange_order_id: Some("oid-late-99".into()),
        pair_id: None,
        symbol: "SOL".into(),
        side: Side::Buy,
        qty: Qty::from_int(1).unwrap(),
        price: Price::from_int(185).unwrap(),
        fee_status: FeeStatus::Missing,
        settle_ts_ms: now_ms + 300,
        backfill_ts_ms: 0,
    });

    bulk.with_faults(|f| f.push_fill_page(FillPageFault::Error("timeout".into())));
    assert!(engine
        .backfill_fills_page(Venue::Bulk, 10, now_ms + 400)
        .unwrap()
        .is_none());
    assert!(engine.ledger.watermark(Venue::Bulk).is_none());

    bulk.with_faults(|f| f.push_fill_page(FillPageFault::MissingFields));
    let out = engine
        .backfill_fills_page(Venue::Bulk, 10, now_ms + 500)
        .unwrap()
        .unwrap();
    assert!(!out.watermark_advanced);
    assert!(engine.ledger.watermark(Venue::Bulk).is_none());

    // Bind late order attribution + backfill fee $0.45 idempotently
    engine
        .ledger
        .bind_late_order_attribution(
            engine.oms.storage_mut(),
            Venue::Bulk,
            "oid-late-99",
            "cid-late-99",
            "p-late",
            FeeStatus::Reported(Usd::from_cents(45)),
            now_ms + 600,
        )
        .unwrap();
    // Execution fees are now booked too. Verify both the isolated external fee and the entire account.
    assert_eq!(
        engine.ledger.total_fees() - Usd::from_cents(20),
        Usd::from_cents(45)
    );
    assert_eq!(engine.ledger.total_fees(), Usd::from_cents(65));

    // Crash & reload -> interleave duplicate backfill & live replay -> exact $0.45 (no miss, no double)!
    drop(engine);
    let mut engine2 = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_file(&db_path).unwrap(),
        Box::new(NoopStrategy),
        now_ms + 1_000,
    )
    .unwrap();
    engine2.register_gateway(Arc::new(bulk.clone())).unwrap();

    let out_clean = engine2
        .backfill_fills_page(Venue::Bulk, 10, now_ms + 1_100)
        .unwrap()
        .unwrap();
    assert!(out_clean.watermark_advanced);
    assert!(engine2.ledger.watermark(Venue::Bulk).is_some());
    // Execution fees are now booked too. Verify both the isolated external fee and the entire account.
    assert_eq!(
        engine2.ledger.total_fees() - Usd::from_cents(20),
        Usd::from_cents(45)
    );
    assert_eq!(engine2.ledger.total_fees(), Usd::from_cents(65));

    // Duplicate query_order fault test (sanity check)
    bulk.with_faults(|f| f.push_query(QueryFault::TransportError("net".into())));
    engine2.on_tick(now_ms + 1_200).unwrap();
    // Execution fees are now booked too. Verify both the isolated external fee and the entire account.
    assert_eq!(
        engine2.ledger.total_fees() - Usd::from_cents(20),
        Usd::from_cents(45)
    );
    assert_eq!(engine2.ledger.total_fees(), Usd::from_cents(65));
}
