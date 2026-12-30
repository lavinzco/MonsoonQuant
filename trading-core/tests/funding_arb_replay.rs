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
