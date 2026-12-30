//! Stage 6: Strategy Adapter Contract, Runtime Graduation Gate & Offline Example Replay Tests.

use smallvec::smallvec;
use std::sync::Arc;
use trading_core::engine::{EngineConfig, TradingEngine};
use trading_core::fixed::{Bps, Price, Qty, Rate, Usd};
use trading_core::model::{
    AssetCategory, BookLevel, BookSnapshot, CoreEvent, FundingSnapshot, Side, Venue,
};
use trading_core::oms::PairState;
use trading_core::sim::SimExchange;
use trading_core::storage::Storage;
use trading_core::strategies::example_basis::{BasisExampleConfig, BasisReversionExampleStrategy};
use trading_core::strategies::funding_arb::{FundingArbConfig, FundingArbStrategy};
use trading_core::strategies::{
    check_execution_env_gate, check_production_graduation_gate, EvidenceStatus,
    ExecutionEnvironment, Strategy, VerifiedEvidenceBundle,
};

#[test]
fn evidence_gate_blocks_unverified_strategies_at_engine_entry_and_rejects_self_attestation() {
    // 1. FundingArbStrategy requires confirm_mainnet=true for MainnetLive (no evidence JSON required).
    let arb = FundingArbStrategy::new(FundingArbConfig::default());
    let arb_meta = arb.metadata();
    assert_eq!(arb_meta.evidence_status, EvidenceStatus::ObservationOnly);
    assert!(check_production_graduation_gate(&arb_meta, false).is_ok());
    assert!(check_production_graduation_gate(&arb_meta, true).is_ok());

    let unconfirmed_cfg = EngineConfig {
        execution_env: ExecutionEnvironment::MainnetLive {
            confirm_mainnet: false,
        },
        ..Default::default()
    };
    assert!(
        TradingEngine::recover(
            unconfirmed_cfg,
            Storage::open_in_memory().unwrap(),
            Box::new(FundingArbStrategy::new(FundingArbConfig::default())),
            1_700_000_000_000,
        )
        .is_err(),
        "TradingEngine MUST refuse MainnetLive when confirm_mainnet=false!"
    );

    let live_cfg = EngineConfig {
        execution_env: ExecutionEnvironment::MainnetLive {
            confirm_mainnet: true,
        },
        ..Default::default()
    };
    assert!(
        TradingEngine::recover(
            live_cfg.clone(),
            Storage::open_in_memory().unwrap(),
            Box::new(FundingArbStrategy::new(FundingArbConfig::default())),
            1_700_000_000_000,
        )
        .is_ok(),
        "TradingEngine allows FundingArbStrategy in MainnetLive when confirm_mainnet=true"
    );

    // 2. ReferenceExample is STILL blocked in MainnetLive even with confirm_mainnet=true!
    let example =
        BasisReversionExampleStrategy::new(BasisExampleConfig::default(), Bps::from_int(10));
    let ex_meta = example.metadata();
    assert_eq!(ex_meta.evidence_status, EvidenceStatus::ReferenceExample);
    assert!(ex_meta.min_live_trades_required >= 50);
    assert!(check_production_graduation_gate(&ex_meta, false).is_ok());
    assert!(check_production_graduation_gate(&ex_meta, true).is_err());
    assert!(
        TradingEngine::recover(
            live_cfg,
            Storage::open_in_memory().unwrap(),
            Box::new(example),
            1_700_000_000_000,
        )
        .is_err(),
        "TradingEngine MUST refuse ReferenceExample in MainnetLive!"
    );

    // 3. VerifiedEvidenceBundle helper thresholds remain intact and confirm_mainnet=false is rejected.
    let bundle = VerifiedEvidenceBundle {
        live_trade_count: 85,
        net_markout_bps_x10: 14, // +1.4 bps
        realized_net_pnl_cents: 42_50,
        audit_artifact_ref: "audit/verified_live_run_sample.json".into(),
    };
    assert!(bundle.meets_playbook_threshold(50));
    assert!(!bundle.meets_playbook_threshold(100));
    let arb_verified =
        FundingArbStrategy::with_verified_evidence(FundingArbConfig::default(), bundle);
    assert!(check_execution_env_gate(
        &arb_verified.metadata(),
        ExecutionEnvironment::MainnetLive {
            confirm_mainnet: false
        }
    )
    .is_err());
}

#[test]
fn offline_example_strategy_runs_two_full_rounds_via_adapter_contract() {
    let now_ms = 1_700_000_000_000i64;
    let risex = SimExchange::new(Venue::Risex, Bps::ZERO, Bps::from_tenths(35));
    let arcus = SimExchange::new(Venue::Arcus, Bps::ZERO, Bps::from_tenths(22));

    let cfg = BasisExampleConfig {
        target_notional: Usd::from_dollars(140),
        ..Default::default()
    };
    let strategy = Box::new(BasisReversionExampleStrategy::new(cfg, Bps::from_int(5)));

    let mut engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_in_memory().unwrap(),
        strategy,
        now_ms,
    )
    .unwrap();
    engine.register_gateway(Arc::new(risex.clone())).unwrap();
    engine.register_gateway(Arc::new(arcus.clone())).unwrap();

    let pid = "basis:NVDA:risex:arcus";

    // Run TWO complete open -> revert -> Flat rounds to prove Flat position does NOT block round 2 (P1-11)!
    for round in 0..2 {
        let t_open = now_ms + round * 20_000;
        let seq_open = (round * 2 + 1) as u64;
        for (v, ex, mid) in [
            (Venue::Risex, &risex, 140.50),
            (Venue::Arcus, &arcus, 140.00),
        ] {
            ex.set_book(
                "NVDA",
                Price::from_f64_lossy(mid - 0.02).unwrap(),
                Price::from_f64_lossy(mid + 0.02).unwrap(),
                Qty::from_int(100).unwrap(),
            );
            engine
                .on_event(CoreEvent::Funding(FundingSnapshot {
                    venue: v,
                    symbol: "NVDA".into(),
                    category: AssetCategory::Rwa,
                    rate_1h: Rate::ZERO,
                    mark_px: Price::from_f64_lossy(mid).unwrap(),
                    index_px: Price::from_f64_lossy(mid).unwrap(),
                    tick_size: Price::from_f64_lossy(0.01).unwrap(),
                    step_size: Qty::from_f64_lossy(0.1).unwrap(),
                    min_qty: Qty::from_f64_lossy(0.1).unwrap(),
                    min_notional: Usd::from_dollars(10),
                    recv_ms: t_open,
                    seq: seq_open,
                }))
                .unwrap();
            engine
                .on_event(CoreEvent::Book(BookSnapshot {
                    venue: v,
                    symbol: "NVDA".into(),
                    bids: smallvec![BookLevel {
                        price: Price::from_f64_lossy(mid - 0.02).unwrap(),
                        qty: Qty::from_int(100).unwrap()
                    }],
                    asks: smallvec![BookLevel {
                        price: Price::from_f64_lossy(mid + 0.02).unwrap(),
                        qty: Qty::from_int(100).unwrap()
                    }],
                    recv_ms: t_open,
                    seq: seq_open,
                }))
                .unwrap();
        }

        engine.on_tick(t_open).unwrap();
        let pos = engine.oms.position(pid).unwrap();
        assert_eq!(
            pos.state,
            PairState::PairedActive,
            "round {round} must open PairedActive"
        );
        assert_eq!(pos.long_venue, Venue::Arcus);
        assert_eq!(pos.short_venue, Venue::Risex);
        assert_eq!(pos.long_qty, pos.short_qty);
        assert!(pos.long_qty.is_positive());

        let t_close = t_open + 5_000;
        let seq_close = seq_open + 1;
        for (v, ex, mid) in [
            (Venue::Risex, &risex, 140.07),
            (Venue::Arcus, &arcus, 140.00),
        ] {
            ex.set_book(
                "NVDA",
                Price::from_f64_lossy(mid - 0.02).unwrap(),
                Price::from_f64_lossy(mid + 0.02).unwrap(),
                Qty::from_int(100).unwrap(),
            );
            engine
                .on_event(CoreEvent::Book(BookSnapshot {
                    venue: v,
                    symbol: "NVDA".into(),
                    bids: smallvec![BookLevel {
                        price: Price::from_f64_lossy(mid - 0.02).unwrap(),
                        qty: Qty::from_int(100).unwrap()
                    }],
                    asks: smallvec![BookLevel {
                        price: Price::from_f64_lossy(mid + 0.02).unwrap(),
                        qty: Qty::from_int(100).unwrap()
                    }],
                    recv_ms: t_close,
                    seq: seq_close,
                }))
                .unwrap();
        }
        engine.on_tick(t_close).unwrap();
        assert_eq!(engine.oms.position(pid).unwrap().state, PairState::Flat);
        assert!(engine.oms.position(pid).unwrap().is_confirmed_flat());

        let rx_reqs = risex.placed_requests();
        let ax_reqs = arcus.placed_requests();
        assert_eq!(rx_reqs.last().unwrap().side, Side::Buy);
        assert!(rx_reqs.last().unwrap().reduce_only);
        assert_eq!(ax_reqs.last().unwrap().side, Side::Sell);
        assert!(ax_reqs.last().unwrap().reduce_only);
    }
    // 2 rounds * 2 orders per venue (open + close) = 4 orders on each venue!
    assert_eq!(risex.placed_requests().len(), 4);
    assert_eq!(arcus.placed_requests().len(), 4);
}
