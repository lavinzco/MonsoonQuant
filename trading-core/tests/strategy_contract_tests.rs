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

/// Phase 3 Acceptance:
/// Two distinct strategy instances (`strat-alpha` & `strat-beta`) share the SAME execution
/// accounts `(Bulk, Lighter)` inside one `TradingEngine::recover_multi`.
/// Core uniformly checks shared-account margin, inflight orders, gross notional, and net exposure,
/// and routes every rejection reason STRICTLY back to the originating strategy instance!
#[test]
fn phase3_multi_instance_shared_account_quota_contention_and_rejection_routing() {
    use std::sync::Mutex;
    use trading_core::model::{
        AccountAuthorizationPolicy, AccountKey, PairExecutionMode, PairLegBindings,
        StrategyIntent, StrategyRequest,
    };
    use trading_core::risk::AccountRiskLimit;
    use trading_core::strategies::{StrategyContext, StrategyMetadata, StrategyRejection, StrategyRejectionStage};

    struct ContendingStrategy {
        inst_id: String,
        req_once: Option<StrategyRequest>,
        received_rejections: Arc<Mutex<Vec<StrategyRejection>>>,
    }
    impl Strategy for ContendingStrategy {
        fn metadata(&self) -> StrategyMetadata {
            StrategyMetadata {
                id: "contending_arb",
                version: "1.0.0",
                evidence_status: EvidenceStatus::ObservationOnly,
                edge_hypothesis: "phase3 multi-instance shared account test",
                min_live_trades_required: 50,
                evidence_bundle: None,
            }
        }
        fn strategy_instance_id(&self) -> String {
            self.inst_id.clone()
        }
        fn on_tick(&mut self, _ctx: &StrategyContext<'_>, _out: &mut Vec<StrategyIntent>) {}
        fn on_tick_requests(
            &mut self,
            _ctx: &StrategyContext<'_>,
            out: &mut Vec<StrategyRequest>,
        ) {
            if let Some(r) = self.req_once.take() {
                out.push(r);
            }
        }
        fn on_intent_rejected(&mut self, rejection: &StrategyRejection) {
            self.received_rejections.lock().unwrap().push(rejection.clone());
        }
    }

    let t0 = 1_700_000_000_000i64;
    let shared_bulk = AccountKey::new("offline_sim", Venue::Bulk, "shared-desk").unwrap();
    let shared_lighter = AccountKey::new("offline_sim", Venue::Lighter, "shared-desk").unwrap();

    let gw_bulk = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35)));
    gw_bulk.set_account_id(Some("shared-desk"));
    gw_bulk.set_time(t0);
    gw_bulk.set_margin(Usd::from_dollars(10_000), Usd::from_dollars(9_000));
    gw_bulk.set_book(
        "SOL",
        Price::from_int(100).unwrap(),
        Price::from_f64_lossy(100.1).unwrap(),
        Qty::from_int(200).unwrap(),
    );
    // Keep Maker resting (inflight!) so Strategy B contends with Strategy A's inflight order & net exposure!
    gw_bulk.set_auto_fill_maker(false);

    let gw_lighter = Arc::new(SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO));
    gw_lighter.set_account_id(Some("shared-desk"));
    gw_lighter.set_time(t0);
    gw_lighter.set_margin(Usd::from_dollars(10_000), Usd::from_dollars(9_000));
    gw_lighter.set_book(
        "SOL",
        Price::from_int(100).unwrap(),
        Price::from_f64_lossy(100.1).unwrap(),
        Qty::from_int(200).unwrap(),
    );

    let mk_req = |strat_id: &str, pair_id: &str, qty_int: i64| StrategyRequest {
        strategy_instance_id: strat_id.to_string(),
        intent: StrategyIntent::OpenPair {
            pair_id: pair_id.to_string(),
            symbol: "SOL".into(),
            category: AssetCategory::Crypto,
            long_venue: Venue::Bulk,
            short_venue: Venue::Lighter,
            maker_venue: Venue::Bulk,
            maker_side: Side::Buy,
            taker_venue: Venue::Lighter,
            taker_side: Side::Sell,
            mode: PairExecutionMode::MakerTaker,
            qty: Qty::from_int(qty_int).unwrap(),
            maker_limit_px: Price::from_int(100).unwrap(),
            taker_limit_px: Price::from_int(100).unwrap(),
            target_notional: Usd::from_dollars(qty_int * 100),
            entry_basis_bps: Bps::ZERO,
            reason: "shared_quota_contention".into(),
        },
        leg_bindings: Some(PairLegBindings {
            strategy_instance_id: strat_id.to_string(),
            pair_id: pair_id.to_string(),
            long_leg_id: format!("{pair_id}:long:bulk"),
            long_account: shared_bulk.clone(),
            short_leg_id: format!("{pair_id}:short:lighter"),
            short_account: shared_lighter.clone(),
        }),
        target_account: None,
        target_leg_id: None,
    };

    let mut auth = AccountAuthorizationPolicy::default();
    for s in ["strat-alpha", "strat-beta", "strat-gamma"] {
        auth.authorize(s, shared_bulk.clone());
        auth.authorize(s, shared_lighter.clone());
    }

    let mut cfg = EngineConfig::default();
    cfg.execution_env = ExecutionEnvironment::OfflineSim;
    cfg.account_authorizations = auth;
    // Shared account cap: $500 gross notional, $400 inflight notional, $400 net notional, $8,500 min free margin.
    // strat-alpha requests $300 (fits!) -> strat-beta requests $300 in the SAME tick (total $600 > $500 -> VETO!).
    cfg.risk.account_limits.insert(
        shared_bulk.clone(),
        AccountRiskLimit {
            max_account_notional: Usd::from_dollars(500),
            max_concurrent_pairs: Some(2),
            max_account_net_notional: Some(Usd::from_dollars(450)),
            max_inflight_order_notional: Some(Usd::from_dollars(450)),
            min_free_margin_after_order: Some(Usd::from_dollars(8_500)),
        },
    );

    let rej_alpha = Arc::new(Mutex::new(Vec::new()));
    let rej_beta = Arc::new(Mutex::new(Vec::new()));
    let rej_gamma = Arc::new(Mutex::new(Vec::new()));

    let strat_alpha = Box::new(ContendingStrategy {
        inst_id: "strat-alpha".into(),
        req_once: Some(mk_req("strat-alpha", "pair-alpha", 3)), // $300
        received_rejections: rej_alpha.clone(),
    });
    let strat_beta = Box::new(ContendingStrategy {
        inst_id: "strat-beta".into(),
        req_once: Some(mk_req("strat-beta", "pair-beta", 3)), // $300 -> pushes shared account to $600 > $500!
        received_rejections: rej_beta.clone(),
    });
    let strat_gamma = Box::new(ContendingStrategy {
        inst_id: "strat-gamma".into(),
        req_once: Some(mk_req("strat-gamma", "pair-gamma", 2)), // $200 -> gross $500 ok, but inflight $500 > $450!
        received_rejections: rej_gamma.clone(),
    });

    let mut engine = TradingEngine::recover_multi(
        cfg,
        Storage::open_in_memory().unwrap(),
        vec![strat_alpha, strat_beta, strat_gamma],
        t0,
    )
    .unwrap();
    assert_eq!(
        engine.strategy_instance_ids(),
        vec!["strat-alpha", "strat-beta", "strat-gamma"]
    );
    engine
        .register_gateway_for_account(shared_bulk.clone(), gw_bulk.clone())
        .unwrap();
    engine
        .register_gateway_for_account(shared_lighter.clone(), gw_lighter.clone())
        .unwrap();

    for v in [Venue::Bulk, Venue::Lighter] {
        engine
            .on_event(CoreEvent::Funding(FundingSnapshot {
                venue: v,
                symbol: "SOL".into(),
                category: AssetCategory::Crypto,
                rate_1h: Rate::ZERO,
                mark_px: Price::from_int(100).unwrap(),
                index_px: Price::from_int(100).unwrap(),
                tick_size: Price::from_f64_lossy(0.01).unwrap(),
                step_size: Qty::from_f64_lossy(0.1).unwrap(),
                min_qty: Qty::from_f64_lossy(0.1).unwrap(),
                min_notional: Usd::from_dollars(10),
                recv_ms: t0,
                seq: 1,
            }))
            .unwrap();
        engine
            .on_event(CoreEvent::Book(BookSnapshot {
                venue: v,
                symbol: "SOL".into(),
                bids: smallvec![BookLevel {
                    price: Price::from_int(100).unwrap(),
                    qty: Qty::from_int(200).unwrap(),
                }],
                asks: smallvec![BookLevel {
                    price: Price::from_f64_lossy(100.1).unwrap(),
                    qty: Qty::from_int(200).unwrap(),
                }],
                recv_ms: t0,
                seq: 1,
            }))
            .unwrap();
    }

    engine.on_tick(t0).unwrap();

    // Strategy Alpha succeeded and placed 1 order on shared Bulk account
    assert_eq!(gw_bulk.placed_requests().len(), 1);
    assert!(engine.oms.position("pair-alpha").is_some());
    assert!(engine.oms.position("pair-beta").is_none());
    assert!(engine.oms.position("pair-gamma").is_none());

    // Rejection routing isolation:
    // - Alpha: 0 rejections
    // - Beta: exact RiskVeto(exceeds_max_account_notional)
    // - Gamma: exact RiskVeto(exceeds_max_account_inflight_notional)
    assert!(rej_alpha.lock().unwrap().is_empty());
    let b_rejs = rej_beta.lock().unwrap().clone();
    assert_eq!(b_rejs.len(), 1);
    assert_eq!(b_rejs[0].strategy_instance_id, "strat-beta");
    assert_eq!(b_rejs[0].stage, StrategyRejectionStage::RiskVeto);
    assert!(
        b_rejs[0].reason.contains("exceeds_max_account_notional"),
        "expected gross notional veto for beta, got {:?}",
        b_rejs[0]
    );

    let g_rejs = rej_gamma.lock().unwrap().clone();
    assert_eq!(g_rejs.len(), 1);
    assert_eq!(g_rejs[0].strategy_instance_id, "strat-gamma");
    assert_eq!(g_rejs[0].stage, StrategyRejectionStage::RiskVeto);
    assert!(
        g_rejs[0]
            .reason
            .contains("exceeds_max_account_inflight_notional"),
        "expected inflight notional veto for gamma, got {:?}",
        g_rejs[0]
    );
}

/// Phase 3 Acceptance:
/// Single-leg exchange rejection (`OrderStatus::Rejected` on `HedgeTaker` after partial Maker fill)
/// cancels the remaining resting Maker quote and routes the exact `ExecutionRejected` feedback
/// strictly back to the originating strategy instance!
#[test]
fn phase3_single_leg_hedge_rejection_cancels_maker_and_routes_feedback_to_origin_strategy() {
    use std::sync::Mutex;
    use trading_core::model::{PairExecutionMode, StrategyIntent, StrategyRequest};
    use trading_core::sim::PlaceFault;
    use trading_core::strategies::{
        StrategyContext, StrategyMetadata, StrategyRejection, StrategyRejectionStage,
    };

    struct SingleLegStrategy {
        inst_id: String,
        req_once: Option<StrategyRequest>,
        rejs: Arc<Mutex<Vec<StrategyRejection>>>,
    }
    impl Strategy for SingleLegStrategy {
        fn metadata(&self) -> StrategyMetadata {
            StrategyMetadata {
                id: "single_leg_test",
                version: "1.0.0",
                evidence_status: EvidenceStatus::ObservationOnly,
                edge_hypothesis: "single leg reject feedback test",
                min_live_trades_required: 50,
                evidence_bundle: None,
            }
        }
        fn strategy_instance_id(&self) -> String {
            self.inst_id.clone()
        }
        fn on_tick(&mut self, _ctx: &StrategyContext<'_>, _out: &mut Vec<StrategyIntent>) {}
        fn on_tick_requests(
            &mut self,
            _ctx: &StrategyContext<'_>,
            out: &mut Vec<StrategyRequest>,
        ) {
            if let Some(r) = self.req_once.take() {
                out.push(r);
            }
        }
        fn on_intent_rejected(&mut self, rejection: &StrategyRejection) {
            self.rejs.lock().unwrap().push(rejection.clone());
        }
    }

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
            Qty::from_int(200).unwrap(),
        );
    }

    let rejs_a = Arc::new(Mutex::new(Vec::new()));
    let rejs_b = Arc::new(Mutex::new(Vec::new()));
    let strat_a = Box::new(SingleLegStrategy {
        inst_id: "strat-a".into(),
        req_once: Some(StrategyRequest::from_intent(
            "strat-a",
            StrategyIntent::OpenPair {
                pair_id: "pair-single-leg".into(),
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
                reason: "single_leg_test".into(),
            },
        )),
        rejs: rejs_a.clone(),
    });
    let strat_b = Box::new(SingleLegStrategy {
        inst_id: "strat-b".into(),
        req_once: None,
        rejs: rejs_b.clone(),
    });

    let mut engine = TradingEngine::recover_multi(
        EngineConfig::default(),
        Storage::open_in_memory().unwrap(),
        vec![strat_a, strat_b],
        t0,
    )
    .unwrap();
    engine.register_gateway(bulk.clone()).unwrap();
    engine.register_gateway(lighter.clone()).unwrap();
    for v in [Venue::Bulk, Venue::Lighter] {
        engine
            .on_event(CoreEvent::Funding(FundingSnapshot {
                venue: v,
                symbol: "SOL".into(),
                category: AssetCategory::Crypto,
                rate_1h: Rate::ZERO,
                mark_px: Price::from_int(100).unwrap(),
                index_px: Price::from_int(100).unwrap(),
                tick_size: Price::from_f64_lossy(0.01).unwrap(),
                step_size: Qty::from_f64_lossy(0.1).unwrap(),
                min_qty: Qty::from_f64_lossy(0.1).unwrap(),
                min_notional: Usd::from_dollars(10),
                recv_ms: t0,
                seq: 1,
            }))
            .unwrap();
        engine
            .on_event(CoreEvent::Book(BookSnapshot {
                venue: v,
                symbol: "SOL".into(),
                bids: smallvec![BookLevel {
                    price: Price::from_int(100).unwrap(),
                    qty: Qty::from_int(200).unwrap(),
                }],
                asks: smallvec![BookLevel {
                    price: Price::from_f64_lossy(100.1).unwrap(),
                    qty: Qty::from_int(200).unwrap(),
                }],
                recv_ms: t0,
                seq: 1,
            }))
            .unwrap();
    }

    // Tick 0: EntryMaker rests on Bulk
    engine.on_tick(t0).unwrap();
    let mk_cid = bulk.placed_requests()[0].client_order_id.clone();

    // Inject single-leg Http200BusinessError on Lighter hedge leg, then partial-fill 0.5 on Bulk Maker
    lighter.with_faults(|f| f.push_place(PlaceFault::Http200BusinessError("insufficient_margin_leg2".into())));
    bulk.trigger_fill(&mk_cid, Qty::from_f64_lossy(0.5).unwrap(), Price::from_int(100).unwrap(), true);
    engine.on_tick(t0 + 100).unwrap();

    // Remaining Maker quote MUST be cancelled when HedgeTaker is rejected!
    assert_eq!(bulk.open_order_count(), 0, "remaining Maker quote must be cancelled on hedge reject");
    // Only strat-a (originating strategy) receives ExecutionRejected feedback; strat-b receives 0!
    let a_list = rejs_a.lock().unwrap().clone();
    assert!(
        a_list.iter().any(|r| r.stage == StrategyRejectionStage::ExecutionRejected
            && r.reason.contains("insufficient_margin_leg2")),
        "expected ExecutionRejected callback on strat-a, got {a_list:?}"
    );
    assert!(rejs_b.lock().unwrap().is_empty(), "strat-b must not receive strat-a's rejection");
}
