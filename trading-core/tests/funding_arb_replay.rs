//! Stage 5 Offline Replay & Integration Tests for `FundingArbStrategy` on `trading-core`.
//!
//! Scenarios replayed:
//! 1. Typical cross-venue Funding Arb open (Maker-Taker) -> funding accrual -> carry-decay exit to Flat
//! 2. MON `BASIS_JUMP` abnormal jump quarantine -> blocked while diverging from fresh `mark_px` -> clean recovery
//! 3. CL synthetic fill deduplication, fee backfill, and watermark safety
//! 4. Lighter position mismatch reconcile lock -> blocks new opens while preserving `reduce_only` exit

use smallvec::smallvec;
use std::sync::Arc;
use tempfile::tempdir;
use trading_core::engine::{EngineConfig, TradingEngine};
use trading_core::fixed::{Bps, Price, Qty, Rate, SignedQty, Usd};
use trading_core::model::{
    AssetCategory, BookLevel, BookSnapshot, CoreEvent, FeeStatus, FillRecord, FundingSettlement,
    FundingSnapshot, Side, Venue,
};
use trading_core::oms::PairState;
use trading_core::sim::{FillPageFault, SimExchange, SnapshotFault};
use trading_core::storage::Storage;
use trading_core::strategies::funding_arb::{FundingArbConfig, FundingArbStrategy};

#[allow(clippy::too_many_arguments)]
fn feed_pair_market(
    engine: &mut TradingEngine,
    sym: &str,
    v_a: Venue,
    mid_a: f64,
    rate_a: f64,
    v_b: Venue,
    mid_b: f64,
    rate_b: f64,
    ts_ms: i64,
    seq: u64,
) {
    for (v, mid, rate) in [(v_a, mid_a, rate_a), (v_b, mid_b, rate_b)] {
        engine
            .on_event(CoreEvent::Funding(FundingSnapshot {
                venue: v,
                symbol: sym.into(),
                category: AssetCategory::Crypto,
                rate_1h: Rate::from_f64_lossy(rate).unwrap(),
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
                    price: Price::from_f64_lossy(mid - 0.02).unwrap(),
                    qty: Qty::from_int(500).unwrap(),
                }],
                asks: smallvec![BookLevel {
                    price: Price::from_f64_lossy(mid + 0.02).unwrap(),
                    qty: Qty::from_int(500).unwrap(),
                }],
                recv_ms: ts_ms,
                seq,
            }))
            .unwrap();
    }
}

#[test]
fn replay_01_typical_funding_arb_open_funding_accrual_and_carry_decay_exit() {
    let dir = tempdir().unwrap();
    let now_ms = 1_700_000_000_000i64;
    let bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    let lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    bulk.set_auto_fill_maker(true);
    for ex in [&bulk, &lighter] {
        ex.set_book(
            "SOL",
            Price::from_f64_lossy(184.98).unwrap(),
            Price::from_f64_lossy(185.02).unwrap(),
            Qty::from_int(500).unwrap(),
        );
    }

    let strategy = Box::new(FundingArbStrategy::new(
        FundingArbConfig::synthetic_fixture(),
    ));
    let mut engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_file(&dir.path().join("arb.db")).unwrap(),
        strategy,
        now_ms,
    )
    .unwrap();
    engine.register_gateway(Arc::new(bulk.clone())).unwrap();
    engine.register_gateway(Arc::new(lighter.clone())).unwrap();

    // 1. Positive funding carry: Bulk -0.00005/h vs Lighter +0.00025/h => spread 0.0003/h (~262.8% APR)
    feed_pair_market(
        &mut engine,
        "SOL",
        Venue::Bulk,
        185.00,
        -0.00005,
        Venue::Lighter,
        185.00,
        0.00025,
        now_ms,
        1,
    );
    engine.on_tick(now_ms).unwrap();

    let pair_id = "SOL:bulk:lighter";
    let pos = engine.oms.position(pair_id).unwrap();
    assert_eq!(pos.state, PairState::PairedActive);
    assert!(pos.long_qty.is_positive());
    assert_eq!(pos.long_qty, pos.short_qty);

    // 2. Hourly funding settlement + duplicate replay -> credited exactly ONCE!
    let fs = FundingSettlement {
        environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
        account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
        venue: Venue::Lighter,
        settlement_id: "fs-sol-h1".into(),
        pair_id: Some(pair_id.into()),
        symbol: "SOL".into(),
        amount_usd: Usd::from_cents(150),
        settle_ts_ms: now_ms + 3_600_000,
    };
    engine
        .on_event(CoreEvent::FundingSettlement(fs.clone()))
        .unwrap();
    engine.on_event(CoreEvent::FundingSettlement(fs)).unwrap();
    assert_eq!(engine.ledger.total_funding(), Usd::from_cents(150));
    assert_eq!(
        engine.oms.position(pair_id).unwrap().accrued_funding_usd,
        Usd::from_cents(150)
    );

    // 3. Carry decays to 0% for 2 consecutive ticks -> strategy emits ClosePair -> reduces cleanly to Flat!
    for i in 1..=2 {
        let t = now_ms + 3_600_000 + i * 1_000;
        feed_pair_market(
            &mut engine,
            "SOL",
            Venue::Bulk,
            185.00,
            0.0,
            Venue::Lighter,
            185.00,
            0.0,
            t,
            1 + i as u64,
        );
        engine.on_tick(t).unwrap();
    }

    let end_pos = engine.oms.position(pair_id).unwrap();
    assert_eq!(end_pos.state, PairState::Flat);
    assert!(end_pos.is_confirmed_flat());
    assert_eq!(bulk.position("SOL"), SignedQty::ZERO);
    assert_eq!(lighter.position("SOL"), SignedQty::ZERO);
}

#[test]
fn replay_02_mon_basis_jump_quarantine_and_mark_px_gated_recovery() {
    let now_ms = 1_700_000_000_000i64;
    let bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    let lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    for ex in [&bulk, &lighter] {
        ex.set_book(
            "MON",
            Price::from_f64_lossy(4.99).unwrap(),
            Price::from_f64_lossy(5.01).unwrap(),
            Qty::from_int(1000).unwrap(),
        );
    }

    let mut engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_in_memory().unwrap(),
        Box::new(FundingArbStrategy::new(
            // Preserve the original 150 bp synthetic stress case solely for quarantine recovery.
            // The default and actual TOML cost boundary are tested independently in round2.
            FundingArbConfig {
                max_rt_cost_bps: Bps::from_int(150),
                ..FundingArbConfig::synthetic_fixture()
            },
        )),
        now_ms,
    )
    .unwrap();
    engine.register_gateway(Arc::new(bulk.clone())).unwrap();
    engine.register_gateway(Arc::new(lighter.clone())).unwrap();

    // Normal baseline quote at $5.00 (zero carry so no open yet)
    feed_pair_market(
        &mut engine,
        "MON",
        Venue::Bulk,
        5.00,
        0.0,
        Venue::Lighter,
        5.00,
        0.0,
        now_ms,
        1,
    );

    // MON suffers abnormal BASIS_JUMP on Bulk to $5.25 (+500 bps) while fresh mark_px remains $5.00!
    engine
        .on_event(CoreEvent::Book(BookSnapshot {
            venue: Venue::Bulk,
            symbol: "MON".into(),
            bids: smallvec![BookLevel {
                price: Price::from_f64_lossy(5.24).unwrap(),
                qty: Qty::from_int(500).unwrap(),
            }],
            asks: smallvec![BookLevel {
                price: Price::from_f64_lossy(5.26).unwrap(),
                qty: Qty::from_int(500).unwrap(),
            }],
            recv_ms: now_ms + 500,
            seq: 2,
        }))
        .unwrap();
    assert!(engine.market.is_quarantined(Venue::Bulk, "MON"));

    // Even with huge funding spread, quarantined MON MUST NOT open!
    for i in 1..=3 {
        let t = now_ms + 500 + i * 500;
        engine
            .on_event(CoreEvent::Funding(FundingSnapshot {
                venue: Venue::Bulk,
                symbol: "MON".into(),
                category: AssetCategory::Crypto,
                rate_1h: Rate::from_f64_lossy(-0.0005).unwrap(),
                mark_px: Price::from_f64_lossy(5.00).unwrap(), // Fresh mark still $5.00!
                index_px: Price::from_f64_lossy(5.00).unwrap(),
                tick_size: Price::from_f64_lossy(0.01).unwrap(),
                step_size: Qty::from_f64_lossy(1.0).unwrap(),
                min_qty: Qty::from_f64_lossy(1.0).unwrap(),
                min_notional: Usd::from_dollars(10),
                recv_ms: t,
                seq: 2 + i as u64,
            }))
            .unwrap();
        // Book stays stuck at $5.25 (still diverging from fresh $5.00 mark) -> MUST NOT unquarantine!
        engine
            .on_event(CoreEvent::Book(BookSnapshot {
                venue: Venue::Bulk,
                symbol: "MON".into(),
                bids: smallvec![BookLevel {
                    price: Price::from_f64_lossy(5.24).unwrap(),
                    qty: Qty::from_int(500).unwrap(),
                }],
                asks: smallvec![BookLevel {
                    price: Price::from_f64_lossy(5.26).unwrap(),
                    qty: Qty::from_int(500).unwrap(),
                }],
                recv_ms: t,
                seq: 2 + i as u64,
            }))
            .unwrap();
        engine.on_tick(t).unwrap();
        assert!(engine.market.is_quarantined(Venue::Bulk, "MON"));
        assert!(engine.oms.positions().is_empty());
    }

    // Book finally converges back to $5.00 matching fresh mark_px -> unquarantines after confirm ticks!
    for i in 1..=3 {
        let t = now_ms + 3_000 + i * 500;
        feed_pair_market(
            &mut engine,
            "MON",
            Venue::Bulk,
            5.00,
            -0.0005,
            Venue::Lighter,
            5.00,
            0.0005,
            t,
            10 + i as u64,
        );
    }
    assert!(!engine.market.is_quarantined(Venue::Bulk, "MON"));
    bulk.set_auto_fill_maker(true);
    engine.on_tick(now_ms + 4_500).unwrap();
    assert_eq!(
        engine.oms.position("MON:bulk:lighter").unwrap().state,
        PairState::PairedActive
    );
}

#[test]
fn synthetic_replay_03_cl_fill_dedup_fee_backfill_and_watermark() {
    let now_ms = 1_700_000_000_000i64;
    let bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(15));
    bulk.push_external_fill(FillRecord {
        environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
        account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
        venue: Venue::Bulk,
        fill_id: "cl-hist-1".into(),
        client_order_id: Some("cid-cl-1".into()),
        exchange_order_id: Some("oid-cl-1".into()),
        pair_id: Some("CL:bulk:lighter".into()),
        symbol: "CL".into(),
        side: Side::Buy,
        qty: Qty::from_int(5).unwrap(),
        price: Price::from_int(70).unwrap(),
        fee_status: FeeStatus::Reported(Usd::from_cents(52)),
        settle_ts_ms: now_ms - 60_000,
        backfill_ts_ms: 0,
    });
    bulk.push_external_fill(FillRecord {
        environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
        account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
        venue: Venue::Bulk,
        fill_id: "cl-hist-2".into(),
        client_order_id: Some("cid-cl-2".into()),
        exchange_order_id: Some("oid-cl-2".into()),
        pair_id: Some("CL:bulk:lighter".into()),
        symbol: "CL".into(),
        side: Side::Sell,
        qty: Qty::from_int(5).unwrap(),
        price: Price::from_int(71).unwrap(),
        fee_status: FeeStatus::Reported(Usd::from_cents(53)),
        settle_ts_ms: now_ms - 30_000,
        backfill_ts_ms: 0,
    });

    let mut engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_in_memory().unwrap(),
        Box::new(FundingArbStrategy::new(
            FundingArbConfig::synthetic_fixture(),
        )),
        now_ms,
    )
    .unwrap();
    engine.register_gateway(Arc::new(bulk.clone())).unwrap();

    // First simulated fill arrived earlier with Missing fee
    engine
        .on_event(CoreEvent::TradeFill(FillRecord {
            environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
            account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
            venue: Venue::Bulk,
            fill_id: "cl-hist-1".into(),
            client_order_id: Some("cid-cl-1".into()),
            exchange_order_id: Some("oid-cl-1".into()),
            pair_id: Some("CL:bulk:lighter".into()),
            symbol: "CL".into(),
            side: Side::Buy,
            qty: Qty::from_int(5).unwrap(),
            price: Price::from_int(70).unwrap(),
            fee_status: FeeStatus::Missing,
            settle_ts_ms: now_ms - 60_000,
            backfill_ts_ms: now_ms - 59_000,
        }))
        .unwrap();
    assert_eq!(engine.ledger.total_fees(), Usd::ZERO);

    // Inject error page first -> watermark MUST stay None!
    bulk.with_faults(|f| f.push_fill_page(FillPageFault::Error("502_bad_gateway".into())));
    assert!(engine
        .backfill_fills_page(Venue::Bulk, 10, now_ms)
        .unwrap()
        .is_none());
    assert!(engine.ledger.watermark(Venue::Bulk).is_none());

    // Inject missing-fields page -> fills ingested idempotently, watermark STILL held!
    bulk.with_faults(|f| f.push_fill_page(FillPageFault::MissingFields));
    let out_bad = engine
        .backfill_fills_page(Venue::Bulk, 10, now_ms + 1_000)
        .unwrap()
        .unwrap();
    assert!(!out_bad.watermark_advanced);
    assert!(engine.ledger.watermark(Venue::Bulk).is_none());
    // Both fills are deduped & exact fees ($0.52 + $0.53 = $1.05) booked, gross PnL = +$5.00, net = +$3.95
    assert_eq!(engine.ledger.fill_count(), 2);
    assert_eq!(engine.ledger.realized_trade_pnl(), Usd::from_dollars(5));
    assert_eq!(engine.ledger.total_fees(), Usd::from_cents(105));
    assert_eq!(engine.ledger.realized_net_pnl(), Usd::from_cents(395));

    // Clean retry page -> ZERO double deduction, watermark advances cleanly!
    let out_ok = engine
        .backfill_fills_page(Venue::Bulk, 10, now_ms + 2_000)
        .unwrap()
        .unwrap();
    assert!(out_ok.watermark_advanced);
    assert!(engine.ledger.watermark(Venue::Bulk).is_some());
    assert_eq!(engine.ledger.total_fees(), Usd::from_cents(105));
    assert_eq!(engine.ledger.realized_net_pnl(), Usd::from_cents(395));
}

#[test]
fn replay_04_lighter_position_mismatch_blocks_opens_but_preserves_reduce_only_exit() {
    let now_ms = 1_700_000_000_000i64;
    let bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    let lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    bulk.set_auto_fill_maker(true);
    for ex in [&bulk, &lighter] {
        ex.set_book(
            "SOL",
            Price::from_f64_lossy(184.98).unwrap(),
            Price::from_f64_lossy(185.02).unwrap(),
            Qty::from_int(500).unwrap(),
        );
    }

    let mut engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_in_memory().unwrap(),
        Box::new(FundingArbStrategy::new(
            FundingArbConfig::synthetic_fixture(),
        )),
        now_ms,
    )
    .unwrap();
    engine.register_gateway(Arc::new(bulk.clone())).unwrap();
    engine.register_gateway(Arc::new(lighter.clone())).unwrap();

    // Open SOL pair cleanly
    feed_pair_market(
        &mut engine,
        "SOL",
        Venue::Bulk,
        185.00,
        -0.0001,
        Venue::Lighter,
        185.00,
        0.0003,
        now_ms,
        1,
    );
    engine.on_tick(now_ms).unwrap();
    assert_eq!(
        engine.oms.position("SOL:bulk:lighter").unwrap().state,
        PairState::PairedActive
    );

    // Lighter reports an unexpected extra ETH position -> reconcile lock raised!
    lighter.with_faults(|f| {
        f.push_snapshot(SnapshotFault::ExtraPosition {
            symbol: "ETH".into(),
            qty: SignedQty::from_f64_lossy(0.5).unwrap(),
        })
    });
    engine.reconcile_snapshots(now_ms + 1_000).unwrap();
    assert!(engine.oms.has_reconcile_locks());

    // Even with huge carry on BTC, reconcile lock MUST block new opens!
    feed_pair_market(
        &mut engine,
        "BTC",
        Venue::Bulk,
        100_000.0,
        -0.0005,
        Venue::Lighter,
        100_000.0,
        0.0005,
        now_ms + 2_000,
        2,
    );
    engine.on_tick(now_ms + 2_000).unwrap();
    assert!(engine.oms.position("BTC:bulk:lighter").is_none());

    // Meanwhile, carry decays on SOL -> reduce_only exit path MUST STILL WORK while unreconciled!
    for i in 1..=2 {
        let t = now_ms + 2_000 + i * 1_000;
        feed_pair_market(
            &mut engine,
            "SOL",
            Venue::Bulk,
            185.00,
            0.0,
            Venue::Lighter,
            185.00,
            0.0,
            t,
            2 + i as u64,
        );
        engine.on_tick(t).unwrap();
    }

    let sol_pos = engine.oms.position("SOL:bulk:lighter").unwrap();
    assert_eq!(sol_pos.state, PairState::Flat);
    assert!(sol_pos.is_confirmed_flat());
    assert!(
        lighter.placed_requests().last().unwrap().reduce_only,
        "exit order on Lighter MUST be reduce_only"
    );
}

/// Phase 3 Primary Dual-Leg Acceptance Test:
/// Maker cumulative fill progresses 0.5 -> 1.0 while the first Hedge (0.5) is in `Unknown` state
/// (timed-out place). Core MUST:
/// 1. Compute exact shortfall: `confirmed_leading=1.0`, `confirmed_hedged=0.0`,
///    `inflight_unconfirmed=0.5`, `net_uncovered=0.5` — NEVER double-covering the unknown 0.5!
/// 2. Query the timed-out hedge FIRST before placing any supplement hedge.
/// 3. Branch A (first hedge landed & filled 0.5): supplement ONLY 0.5 -> final short = 1.0 (NEVER 1.5!).
/// 4. Branch B (first hedge never landed -> NotFound dual-source verified): supplement exact 1.0 -> final short = 1.0.
#[test]
fn phase3_maker_cum_fill_05_then_10_with_unknown_first_hedge_never_double_covers() {
    use trading_core::model::{OrderStatus, PairExecutionMode, StrategyIntent, StrategyRequest};
    use trading_core::sim::{PlaceFault, QueryFault};
    use trading_core::strategies::{EvidenceStatus, Strategy, StrategyContext, StrategyMetadata};

    struct OpenOnceStrategy(Option<StrategyIntent>);
    impl Strategy for OpenOnceStrategy {
        fn metadata(&self) -> StrategyMetadata {
            StrategyMetadata {
                id: "phase3_hedge_math",
                version: "1.0.0",
                evidence_status: EvidenceStatus::ObservationOnly,
                edge_hypothesis: "verify exact hedge shortfall with unknown inflight hedge",
                min_live_trades_required: 50,
                evidence_bundle: None,
            }
        }
        fn on_tick(&mut self, _ctx: &StrategyContext<'_>, out: &mut Vec<StrategyIntent>) {
            if let Some(i) = self.0.take() {
                out.push(i);
            }
        }
        fn on_tick_requests(&mut self, ctx: &StrategyContext<'_>, out: &mut Vec<StrategyRequest>) {
            let mut v = Vec::new();
            self.on_tick(ctx, &mut v);
            for intent in v {
                out.push(StrategyRequest::from_intent(self.strategy_instance_id(), intent));
            }
        }
    }

    for first_hedge_landed in [true, false] {
        let t0 = 1_700_000_000_000i64;
        let bulk = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35)));
        let lighter = Arc::new(SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO));
        bulk.set_auto_fill_maker(false);
        for ex in [&bulk, &lighter] {
            ex.set_time(t0);
            ex.set_book(
                "SOL",
                Price::from_int(100).unwrap(),
                Price::from_f64_lossy(100.1).unwrap(),
                Qty::from_int(500).unwrap(),
            );
        }

        let pair_id = "SOL:bulk:lighter";
        let open_intent = StrategyIntent::OpenPair {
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
            qty: Qty::from_int(1).unwrap(),
            maker_limit_px: Price::from_int(100).unwrap(),
            taker_limit_px: Price::from_int(100).unwrap(),
            target_notional: Usd::from_dollars(100),
            entry_basis_bps: Bps::ZERO,
            reason: "phase3_test".into(),
        };

        let mut engine = TradingEngine::recover(
            EngineConfig::default(),
            Storage::open_in_memory().unwrap(),
            Box::new(OpenOnceStrategy(Some(open_intent))),
            t0,
        )
        .unwrap();
        engine.register_gateway(bulk.clone()).unwrap();
        engine.register_gateway(lighter.clone()).unwrap();
        feed_pair_market(
            &mut engine,
            "SOL",
            Venue::Bulk,
            100.0,
            -0.0001,
            Venue::Lighter,
            100.0,
            0.0003,
            t0,
            1,
        );

        // Tick 0: EntryMaker (qty=1.0) rests on Bulk
        engine.on_tick(t0).unwrap();
        let mk_cid = bulk.placed_requests()[0].client_order_id.clone();

        // Inject Timeout on Hedge #1 (0.5): either landed on exchange or never landed!
        lighter.with_faults(|f| {
            f.push_place(if first_hedge_landed {
                PlaceFault::TimeoutLanded
            } else {
                PlaceFault::TimeoutDropped
            });
        });

        // Step 1: Maker cumulative fill = 0.5 -> Hedge #1 (0.5) sent -> times out -> Unknown!
        bulk.trigger_fill(
            &mk_cid,
            Qty::from_f64_lossy(0.5).unwrap(),
            Price::from_int(100).unwrap(),
            true,
        );
        engine.on_tick(t0 + 100).unwrap();
        assert_eq!(lighter.placed_requests().len(), 1);
        assert_eq!(lighter.placed_requests()[0].qty, Qty::from_f64_lossy(0.5).unwrap());
        let h1_cid = lighter.placed_requests()[0].client_order_id.clone();
        assert_eq!(engine.oms.order(&h1_cid).unwrap().status, OrderStatus::Unknown);

        // Keep Lighter query_order & fills_page unavailable during Step 2 so Hedge #1 remains
        // genuinely Unknown while Maker cumulative fills grow from 0.5 -> 1.0!
        lighter.with_faults(|f| {
            f.push_query(QueryFault::TransportError("query timeout".into()));
            f.push_fill_page(trading_core::sim::FillPageFault::Error(
                "fills api timeout".into(),
            ));
        });

        // Step 2: Maker fills another 0.5 -> cumulative Maker fill = 1.0 while Hedge #1 (0.5) is STILL Unknown!
        bulk.trigger_fill(
            &mk_cid,
            Qty::from_f64_lossy(0.5).unwrap(),
            Price::from_int(100).unwrap(),
            true,
        );
        engine.on_tick(t0 + 200).unwrap();

        // Verify exact shortfall math: leading=1.0, hedged=0.0, inflight_unconfirmed=0.5, net_uncovered=0.5!
        let sf = engine.oms.compute_net_hedge_shortfall(pair_id).unwrap();
        assert_eq!(sf.confirmed_leading_qty, Qty::from_int(1).unwrap());
        assert_eq!(sf.confirmed_hedged_qty, Qty::ZERO);
        assert_eq!(sf.inflight_unconfirmed_hedge_qty, Qty::from_f64_lossy(0.5).unwrap());
        assert!(sf.has_unknown_inflight_hedge);
        assert_eq!(sf.net_uncovered_qty, Qty::from_f64_lossy(0.5).unwrap());

        // While Hedge #1 is Unknown (query timed out), Core MUST NOT double-cover it!
        assert_eq!(
            lighter.placed_requests().len(),
            1,
            "while Hedge #1 (0.5) is Unknown, Core must query first and never double-cover (landed={first_hedge_landed})"
        );

        // Step 3: Next ticks (advancing past transient 1s API backoff) allow query_order &
        // dual-source verification to resolve Hedge #1 cleanly!
        for k in 1..=4 {
            let t = t0 + 200 + k * 1_500;
            feed_pair_market(
                &mut engine,
                "SOL",
                Venue::Bulk,
                100.0,
                -0.0001,
                Venue::Lighter,
                100.0,
                0.0003,
                t,
                1 + k as u64,
            );
            engine.on_tick(t).unwrap();
        }

        let pos = engine.oms.position(pair_id).unwrap();
        assert_eq!(pos.long_qty, Qty::from_int(1).unwrap());
        assert_eq!(pos.short_qty, Qty::from_int(1).unwrap());
        assert_eq!(pos.state, PairState::PairedActive);
        assert_eq!(lighter.position("SOL"), -Qty::from_int(1).unwrap().to_signed());
        assert_eq!(lighter.placed_requests().len(), 2);
        let expected_h2_qty = if first_hedge_landed {
            Qty::from_f64_lossy(0.5).unwrap()
        } else {
            Qty::from_int(1).unwrap()
        };
        assert_eq!(
            lighter.placed_requests()[1].qty,
            expected_h2_qty,
            "supplement hedge qty must be exact uncovered delta (landed={first_hedge_landed})"
        );
    }
}

/// Phase 3 Acceptance:
/// 1. `VenueFeedDisconnected` immediately cancels resting risk orders (no new opens during disconnect).
/// 2. Stop-loss latch persists across restart: after restart, new opens are vetoed (and reported
///    back to the strategy via `StrategyRejection`), while reduce-only exits remain allowed.
#[test]
fn phase3_disconnect_cancels_resting_orders_and_stop_loss_persists_across_restart() {
    use trading_core::strategies::StrategyRejectionStage;

    let dir = tempdir().unwrap();
    let db_path = dir.path().join("phase3_sl_restart.db");
    let t0 = 1_700_000_000_000i64;
    let bulk = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35)));
    let lighter = Arc::new(SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO));
    bulk.set_auto_fill_maker(false);
    for ex in [&bulk, &lighter] {
        ex.set_time(t0);
        ex.set_book(
            "SOL",
            Price::from_int(185).unwrap(),
            Price::from_f64_lossy(185.04).unwrap(),
            Qty::from_int(500).unwrap(),
        );
    }

    // Session 1: Open resting Maker -> VenueFeedDisconnected cancels it -> reconnect -> open PairedActive -> latch StopLoss!
    {
        let mut cfg = EngineConfig::default();
        cfg.risk.hourly_stop_loss_usd = Usd::from_dollars(50);
        let mut engine = TradingEngine::recover(
            cfg,
            Storage::open_file(&db_path).unwrap(),
            Box::new(FundingArbStrategy::new(FundingArbConfig::synthetic_fixture())),
            t0,
        )
        .unwrap();
        engine.register_gateway(bulk.clone()).unwrap();
        engine.register_gateway(lighter.clone()).unwrap();
        feed_pair_market(
            &mut engine,
            "SOL",
            Venue::Bulk,
            185.0,
            -0.00005,
            Venue::Lighter,
            185.0,
            0.00025,
            t0,
            1,
        );
        engine.on_tick(t0).unwrap();
        assert_eq!(bulk.open_order_count(), 1, "Maker quote should be resting");

        // Disconnect Bulk -> resting Maker quote MUST be cancelled immediately!
        engine
            .on_event(CoreEvent::VenueFeedDisconnected {
                venue: Venue::Bulk,
                reason: "ws_eof".into(),
                ts_ms: t0 + 500,
            })
            .unwrap();
        assert_eq!(bulk.open_order_count(), 0, "disconnect MUST cancel resting risk orders");

        // Reconnect, fill a paired position, then hit -$60 realized funding loss (> $50 hourly stop-loss!)
        engine
            .on_event(CoreEvent::VenueFeedReconnected {
                venue: Venue::Bulk,
                ts_ms: t0 + 1_000,
            })
            .unwrap();
        bulk.set_auto_fill_maker(true);
        feed_pair_market(
            &mut engine,
            "SOL",
            Venue::Bulk,
            185.0,
            -0.00005,
            Venue::Lighter,
            185.0,
            0.00025,
            t0 + 1_500,
            2,
        );
        engine.reconcile_snapshots(t0 + 1_500).unwrap();
        engine.on_tick(t0 + 1_500).unwrap();
        assert_eq!(
            engine.oms.position("SOL:bulk:lighter").unwrap().state,
            PairState::PairedActive
        );

        engine
            .on_event(CoreEvent::FundingSettlement(FundingSettlement {
                environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
                account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
                venue: Venue::Bulk,
                settlement_id: "sl-loss-1".into(),
                pair_id: Some("SOL:bulk:lighter".into()),
                symbol: "SOL".into(),
                amount_usd: -Usd::from_dollars(60),
                settle_ts_ms: t0 + 2_000,
            }))
            .unwrap();
        // Trigger stop-loss evaluation WITHOUT closing yet by running risk check on tick
        engine.on_tick(t0 + 2_000).unwrap();
        assert!(engine.risk.is_halted(), "stop-loss must latch on -$60 loss");
    }

    // Session 2: Restart from persisted SQLite DB -> StopLoss MUST still be latched,
    // and even a strategy that ignores `ctx.risk.is_halted()` MUST be independently vetoed by Core
    // with `RiskVeto(stop_loss_latched)` routed back to it!
    {
        use trading_core::model::{PairExecutionMode, StrategyIntent};
        use trading_core::strategies::{EvidenceStatus, Strategy, StrategyContext, StrategyMetadata};
        struct AggressiveProbeStrategy(Option<StrategyIntent>, Vec<trading_core::strategies::StrategyRejection>);
        impl Strategy for AggressiveProbeStrategy {
            fn metadata(&self) -> StrategyMetadata {
                StrategyMetadata {
                    id: "aggressive_probe",
                    version: "1.0.0",
                    evidence_status: EvidenceStatus::ObservationOnly,
                    edge_hypothesis: "verify independent core stop-loss veto across restart",
                    min_live_trades_required: 50,
                    evidence_bundle: None,
                }
            }
            fn strategy_instance_id(&self) -> String {
                "probe-after-sl".into()
            }
            fn on_tick(&mut self, _ctx: &StrategyContext<'_>, out: &mut Vec<StrategyIntent>) {
                if let Some(i) = self.0.take() {
                    out.push(i);
                }
            }
            fn on_intent_rejected(&mut self, r: &trading_core::strategies::StrategyRejection) {
                self.1.push(r.clone());
            }
        }

        let probe_intent = StrategyIntent::OpenPair {
            pair_id: "BTC:bulk:lighter".into(),
            symbol: "BTC".into(),
            category: AssetCategory::Crypto,
            long_venue: Venue::Bulk,
            short_venue: Venue::Lighter,
            maker_venue: Venue::Bulk,
            maker_side: Side::Buy,
            taker_venue: Venue::Lighter,
            taker_side: Side::Sell,
            mode: PairExecutionMode::MakerTaker,
            qty: Qty::from_f64_lossy(0.01).unwrap(),
            maker_limit_px: Price::from_int(100_000).unwrap(),
            taker_limit_px: Price::from_int(100_000).unwrap(),
            target_notional: Usd::from_dollars(1_000),
            entry_basis_bps: Bps::ZERO,
            reason: "should_be_vetoed_by_latched_sl".into(),
        };

        let mut cfg = EngineConfig::default();
        cfg.risk.hourly_stop_loss_usd = Usd::from_dollars(50);
        let mut engine = TradingEngine::recover_multi(
            cfg,
            Storage::open_file(&db_path).unwrap(),
            vec![
                Box::new(FundingArbStrategy::new(FundingArbConfig::synthetic_fixture())),
                Box::new(AggressiveProbeStrategy(Some(probe_intent), Vec::new())),
            ],
            t0 + 5_000,
        )
        .unwrap();
        assert!(engine.risk.is_halted(), "stop-loss latch MUST persist across restart");
        engine.register_gateway(bulk.clone()).unwrap();
        engine.register_gateway(lighter.clone()).unwrap();
        let bulk_before = bulk.placed_requests().len();

        // Feed huge positive carry on BTC after restart -> MUST be vetoed!
        feed_pair_market(
            &mut engine,
            "BTC",
            Venue::Bulk,
            100_000.0,
            -0.0005,
            Venue::Lighter,
            100_000.0,
            0.0005,
            t0 + 5_500,
            3,
        );
        engine.reconcile_snapshots(t0 + 5_500).unwrap();
        engine.on_tick(t0 + 5_500).unwrap();
        assert_eq!(
            bulk.placed_requests().len(),
            bulk_before,
            "no new entry order may be placed after stop-loss restart"
        );
        let rejs = engine.drain_strategy_rejections();
        assert!(
            rejs.iter().any(|r| r.strategy_instance_id == "probe-after-sl"
                && r.stage == StrategyRejectionStage::RiskVeto
                && r.reason.contains("stop_loss_latched")),
            "strategy must receive stop_loss_latched rejection feedback after restart, got {rejs:?}"
        );
    }
}

/// Phase 3 Acceptance:
/// Replay the EXACT SAME market snapshots and account events against BOTH the legacy
/// `funding-arb-5ex` rules and the new `trading-core` engine, verifying itemized per-event
/// explanations across candidate filtering, open/close behavior, funding timing, and order sizing.
#[test]
fn phase3_legacy_arb5_vs_new_core_same_events_diff_report() {
    use trading_core::legacy_parity::{
        compare_legacy_vs_core_replay, mk_parity_book, mk_parity_funding, DiffCategory,
    };

    let t0 = 1_700_000_000_000i64;
    let mut strat_cfg = FundingArbConfig::synthetic_fixture();
    strat_cfg.maker_exit_enabled = true;
    strat_cfg.min_persistence_ticks = 1;
    strat_cfg.exit_confirm_ticks = 1;
    strat_cfg.cost_amortization_hours = 24;
    strat_cfg.min_net_apr_pct_x100 = 1_000; // 10% min net APR
    strat_cfg.target_pair_notional = Usd::from_dollars(260);
    strat_cfg.max_slice_notional = Usd::from_dollars(260);

    let mut events = Vec::new();

    // Event 1: SOL on Bulk (maker 0, taker 3.5bps) vs Lighter (0/0, 300ms passive maker banned!),
    // with distinct step sizes (Bulk=0.15, Lighter=0.10 -> LCM=0.30 vs legacy max=0.15 -> order sizing diff!)
    // and Lighter maker disallowed by new core's VenueCapabilityTable!
    events.push(CoreEvent::Funding(mk_parity_funding(
        Venue::Bulk,
        "SOL",
        -0.00005,
        100.0,
        0.15,
        10.0,
        t0,
        1,
    )));
    events.push(CoreEvent::Funding(mk_parity_funding(
        Venue::Lighter,
        "SOL",
        0.00030,
        100.0,
        0.10,
        10.0,
        t0,
        1,
    )));
    events.push(CoreEvent::Book(mk_parity_book(
        Venue::Bulk,
        "SOL",
        99.98,
        100.02,
        500.0,
        t0,
        1,
    )));
    events.push(CoreEvent::Book(mk_parity_book(
        Venue::Lighter,
        "SOL",
        99.98,
        100.02,
        500.0,
        t0,
        1,
    )));
    events.push(CoreEvent::TimerTick { now_ms: t0 });

    // Event 2: UTC hour boundary rollover -> legacy synthesizes hourly bucket funding,
    // while new core awaits authoritative FundingSettlement voucher!
    let next_hour = ((t0 / 3_600_000) + 1) * 3_600_000 + 1_000;
    events.push(CoreEvent::Funding(mk_parity_funding(
        Venue::Bulk,
        "SOL",
        0.0,
        100.0,
        0.15,
        10.0,
        next_hour,
        2,
    )));
    events.push(CoreEvent::Funding(mk_parity_funding(
        Venue::Lighter,
        "SOL",
        0.0,
        100.0,
        0.10,
        10.0,
        next_hour,
        2,
    )));
    events.push(CoreEvent::Book(mk_parity_book(
        Venue::Bulk,
        "SOL",
        99.98,
        100.02,
        500.0,
        next_hour,
        2,
    )));
    events.push(CoreEvent::Book(mk_parity_book(
        Venue::Lighter,
        "SOL",
        99.98,
        100.02,
        500.0,
        next_hour,
        2,
    )));
    events.push(CoreEvent::TimerTick { now_ms: next_hour });

    // Event 3: Advance past maker_exit_timeout_ms (8s) while carry is 0 (non-negative) ->
    // legacy escalates CloseMaker to IOC and flattens; new core (0adce7f) keeps passive CloseMaker queued!
    // Also inject a marginal candidate (ETH) that passes legacy 168h amortization but fails new core 24h!
    let after_timeout = next_hour + 10_000;
    events.push(CoreEvent::Funding(mk_parity_funding(
        Venue::Bulk,
        "SOL",
        0.0,
        100.0,
        0.15,
        10.0,
        after_timeout,
        3,
    )));
    events.push(CoreEvent::Funding(mk_parity_funding(
        Venue::Lighter,
        "SOL",
        0.0,
        100.0,
        0.10,
        10.0,
        after_timeout,
        3,
    )));
    events.push(CoreEvent::Book(mk_parity_book(
        Venue::Bulk,
        "SOL",
        99.98,
        100.02,
        500.0,
        after_timeout,
        3,
    )));
    events.push(CoreEvent::Book(mk_parity_book(
        Venue::Lighter,
        "SOL",
        99.98,
        100.02,
        500.0,
        after_timeout,
        3,
    )));
    // Marginal ETH candidate: spread 0.00004/h (~35% gross APR), RT cost ~7bps ->
    // legacy 168h drag = 3.65% -> net ~31% (> 10% -> legacy OPENS!),
    // new core 24h drag + Lighter 3bp latency = 36.5% -> net < 10% -> new core FILTERS!
    events.push(CoreEvent::Funding(mk_parity_funding(
        Venue::Bulk,
        "ETH",
        0.0,
        2_000.0,
        0.01,
        10.0,
        after_timeout,
        3,
    )));
    events.push(CoreEvent::Funding(mk_parity_funding(
        Venue::Lighter,
        "ETH",
        0.00004,
        2_000.0,
        0.01,
        10.0,
        after_timeout,
        3,
    )));
    events.push(CoreEvent::Book(mk_parity_book(
        Venue::Bulk,
        "ETH",
        1999.8,
        2000.2,
        50.0,
        after_timeout,
        3,
    )));
    events.push(CoreEvent::Book(mk_parity_book(
        Venue::Lighter,
        "ETH",
        1999.8,
        2000.2,
        50.0,
        after_timeout,
        3,
    )));
    events.push(CoreEvent::TimerTick {
        now_ms: after_timeout,
    });

    let report = compare_legacy_vs_core_replay(
        strat_cfg,
        EngineConfig::default(),
        &events,
        t0,
        8_000,
    )
    .unwrap();

    assert!(
        !report.diffs_in(DiffCategory::CandidateFilter).is_empty(),
        "expected CandidateFilter diff (Lighter capability / 24h vs 168h amortization): {report:?}"
    );
    assert!(
        !report.diffs_in(DiffCategory::OpenClose).is_empty(),
        "expected OpenClose diff (legacy timeout IOC vs passive CloseMaker retention): {report:?}"
    );
    assert!(
        !report.diffs_in(DiffCategory::OrderSizing).is_empty(),
        "expected OrderSizing diff (LCM 0.30 -> 2.40 vs legacy max 0.15 -> 2.55): {report:?}"
    );
    assert!(
        !report.diffs_in(DiffCategory::FundingTiming).is_empty(),
        "expected FundingTiming diff (legacy hourly bucket vs voucher): {report:?}"
    );
    // Verify every diff entry has a non-empty explanation
    for d in &report.diffs {
        assert!(!d.explanation.trim().is_empty());
        assert!(!d.legacy_decision.trim().is_empty());
        assert!(!d.core_decision.trim().is_empty());
    }
}
