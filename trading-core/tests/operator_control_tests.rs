//! Phase 5 Controlled Operator Actions Acceptance Tests (`trading-core` v5):
//! 1. Duplicate clicks (`request_id`) execute AT MOST ONCE (even across process restart).
//! 2. Unauthorized operator or out-of-scope action/strategy/account is rejected (`Failed`) fail-closed.
//! 3. `PauseOpen` blocks new opens (routed as `OperatorHeld` to strategy) while preserving exits.
//! 4. `SetReduceOnly` cancels resting Maker orders and blocks new opens across restart.
//! 5. `ExitPair` transitions `Accepted -> Executing -> Succeeded` (and `Unknown` on timeout)
//!    and recovers true persisted status after disconnect/restart.

use smallvec::smallvec;
use std::sync::Arc;
use tempfile::tempdir;
use trading_core::engine::{EngineConfig, TradingEngine};
use trading_core::fixed::{Bps, Price, Qty, Rate, Usd};
use trading_core::model::{
    AssetCategory, BookLevel, BookSnapshot, CoreEvent, FundingSnapshot, OperatorControlAction,
    OperatorControlPolicy, OperatorControlRequest, OperatorControlScope, OperatorControlStatus,
    Venue,
};
use trading_core::oms::PairState;
use trading_core::sim::{PlaceFault, SimExchange};
use trading_core::storage::{Storage, CURRENT_SCHEMA_VERSION};
use trading_core::strategies::funding_arb::{FundingArbConfig, FundingArbStrategy};
use trading_core::strategies::StrategyRejectionStage;

fn admin_scope() -> OperatorControlScope {
    OperatorControlScope {
        allowed_actions: vec!["*".into()],
        allowed_environments: vec!["*".into()],
        allowed_strategies: vec!["*".into()],
        allowed_accounts: vec![],
        allow_all_accounts: true,
    }
}

fn feed_sol(engine: &mut TradingEngine, rate_b: f64, rate_l: f64, ts_ms: i64, seq: u64) {
    for (v, r) in [(Venue::Bulk, rate_b), (Venue::Lighter, rate_l)] {
        engine
            .on_event(CoreEvent::Funding(FundingSnapshot {
                venue: v,
                symbol: "SOL".into(),
                category: AssetCategory::Crypto,
                rate_1h: Rate::from_f64_lossy(r).unwrap(),
                mark_px: Price::from_int(185).unwrap(),
                index_px: Price::from_int(185).unwrap(),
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
                symbol: "SOL".into(),
                bids: smallvec![BookLevel {
                    price: Price::from_int(185).unwrap(),
                    qty: Qty::from_int(500).unwrap(),
                }],
                asks: smallvec![BookLevel {
                    price: Price::from_f64_lossy(185.04).unwrap(),
                    qty: Qty::from_int(500).unwrap(),
                }],
                recv_ms: ts_ms,
                seq,
            }))
            .unwrap();
    }
}

#[test]
fn phase5_operator_control_idempotency_authorization_and_restart_recovery() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("phase5_controls.db");
    let t0 = 1_730_000_000_000i64;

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

    let mut policy = OperatorControlPolicy::default();
    policy.grant("ops-alice", admin_scope());
    policy.grant(
        "ops-readonly",
        OperatorControlScope {
            allowed_actions: vec!["pause_open".into()],
            allowed_environments: vec!["offline_sim".into()],
            allowed_strategies: vec!["funding_arb_5ex".into()],
            allowed_accounts: vec![],
            allow_all_accounts: true,
        },
    );

    // Session 1: Unauthorized rejection, PauseOpen + duplicate request_id, SetReduceOnly cancels resting Maker
    {
        let mut cfg = EngineConfig::default();
        cfg.operator_control_policy = policy.clone();
        let storage = Storage::open_file(&db_path).unwrap();
        assert_eq!(storage.schema_version().unwrap(), CURRENT_SCHEMA_VERSION);
        let mut strat_cfg = FundingArbConfig::synthetic_fixture();
        strat_cfg.min_persistence_ticks = 1;
        let mut engine = TradingEngine::recover(
            cfg,
            storage,
            Box::new(FundingArbStrategy::new(strat_cfg)),
            t0,
        )
        .unwrap();
        engine.register_gateway(bulk.clone()).unwrap();
        engine.register_gateway(lighter.clone()).unwrap();

        // 1. Unauthorized operator rejected fail-closed
        let r_unauth = engine
            .submit_operator_control(
                OperatorControlRequest {
                    request_id: "req-unauth-1".into(),
                    operator: "mallory".into(),
                    scope: admin_scope(),
                    action: OperatorControlAction::PauseOpen {
                        strategy_instance_id: None,
                        account: None,
                    },
                    reason: "unauthorized attempt".into(),
                    requested_ms: t0,
                },
                t0,
            )
            .unwrap();
        assert_eq!(r_unauth.status, OperatorControlStatus::Failed);
        assert!(r_unauth.detail.contains("unauthorized_operator_control"));
        assert!(!engine.operator_control_state().open_paused_global);

        // 2. Out-of-scope action for ops-readonly (`reduce_only` denied; only `pause_open` granted)
        let r_scope = engine
            .submit_operator_control(
                OperatorControlRequest {
                    request_id: "req-scope-1".into(),
                    operator: "ops-readonly".into(),
                    scope: admin_scope(),
                    action: OperatorControlAction::SetReduceOnly {
                        strategy_instance_id: None,
                        account: None,
                    },
                    reason: "out of scope".into(),
                    requested_ms: t0 + 10,
                },
                t0 + 10,
            )
            .unwrap();
        assert_eq!(r_scope.status, OperatorControlStatus::Failed);
        assert!(r_scope.detail.contains("policy_denies_action"));

        // 3. Place resting Maker order first
        feed_sol(&mut engine, -0.00005, 0.00030, t0 + 100, 1);
        engine.on_tick(t0 + 100).unwrap();
        assert_eq!(bulk.open_order_count(), 1);

        // 4. Authorized SetReduceOnly cancels resting Maker & persists control state!
        let r_ro1 = engine
            .submit_operator_control(
                OperatorControlRequest {
                    request_id: "req-ro-1".into(),
                    operator: "ops-alice".into(),
                    scope: admin_scope(),
                    action: OperatorControlAction::SetReduceOnly {
                        strategy_instance_id: None,
                        account: None,
                    },
                    reason: "pre-maintenance drain".into(),
                    requested_ms: t0 + 200,
                },
                t0 + 200,
            )
            .unwrap();
        assert_eq!(r_ro1.status, OperatorControlStatus::Succeeded);
        assert!(!r_ro1.duplicate_of_existing);
        assert_eq!(bulk.open_order_count(), 0, "SetReduceOnly must cancel resting Maker");

        // 5. Duplicate click with same request_id executes ONLY ONCE (`duplicate_of_existing = true`)
        let r_ro_dup = engine
            .submit_operator_control(
                OperatorControlRequest {
                    request_id: "req-ro-1".into(),
                    operator: "ops-alice".into(),
                    scope: admin_scope(),
                    action: OperatorControlAction::SetReduceOnly {
                        strategy_instance_id: None,
                        account: None,
                    },
                    reason: "duplicate click".into(),
                    requested_ms: t0 + 210,
                },
                t0 + 210,
            )
            .unwrap();
        assert_eq!(r_ro_dup.status, OperatorControlStatus::Succeeded);
        assert!(r_ro_dup.duplicate_of_existing);
    }

    // Session 2: Restart from SQLite v5 DB -> reduce_only state & receipts persist; new opens blocked!
    {
        let mut cfg = EngineConfig::default();
        cfg.operator_control_policy = policy;
        let mut strat_cfg = FundingArbConfig::synthetic_fixture();
        strat_cfg.min_persistence_ticks = 1;
        let mut engine = TradingEngine::recover(
            cfg,
            Storage::open_file(&db_path).unwrap(),
            Box::new(FundingArbStrategy::new(strat_cfg)),
            t0 + 1_000,
        )
        .unwrap();
        assert!(engine.operator_control_state().reduce_only_global);
        assert_eq!(
            engine.operator_control_receipt("req-ro-1").unwrap().status,
            OperatorControlStatus::Succeeded
        );
        engine.register_gateway(bulk.clone()).unwrap();
        engine.register_gateway(lighter.clone()).unwrap();

        let placed_before = bulk.placed_requests().len();
        feed_sol(&mut engine, -0.00005, 0.00030, t0 + 1_100, 2);
        engine.reconcile_snapshots(t0 + 1_100).unwrap();
        engine.on_tick(t0 + 1_100).unwrap();
        assert_eq!(bulk.placed_requests().len(), placed_before);
        let rejs = engine.drain_strategy_rejections();
        assert!(
            rejs.iter().any(|r| r.stage == StrategyRejectionStage::OperatorHeld
                && r.reason.contains("operator_reduce_only")),
            "expected OperatorHeld rejection after restart, got {rejs:?}"
        );
    }
}

#[test]
fn phase5_operator_exit_pair_tracks_unknown_and_recovers_succeeded() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("phase5_exit.db");
    let t0 = 1_730_000_000_000i64;

    let bulk = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35)));
    let lighter = Arc::new(SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO));
    bulk.set_auto_fill_maker(true);
    for ex in [&bulk, &lighter] {
        ex.set_time(t0);
        ex.set_book(
            "SOL",
            Price::from_int(185).unwrap(),
            Price::from_f64_lossy(185.04).unwrap(),
            Qty::from_int(500).unwrap(),
        );
    }

    let mut policy = OperatorControlPolicy::default();
    policy.grant("ops-alice", admin_scope());

    let mut cfg = EngineConfig::default();
    cfg.operator_control_policy = policy;
    let mut strat_cfg = FundingArbConfig::synthetic_fixture();
    strat_cfg.min_persistence_ticks = 1;
    let mut engine = TradingEngine::recover(
        cfg,
        Storage::open_file(&db_path).unwrap(),
        Box::new(FundingArbStrategy::new(strat_cfg)),
        t0,
    )
    .unwrap();
    engine.register_gateway(bulk.clone()).unwrap();
    engine.register_gateway(lighter.clone()).unwrap();

    // Open PairedActive SOL:bulk:lighter
    feed_sol(&mut engine, -0.00005, 0.00030, t0, 1);
    engine.on_tick(t0).unwrap();
    assert_eq!(
        engine.oms.position("SOL:bulk:lighter").unwrap().state,
        PairState::PairedActive
    );

    // Inject TimeoutLanded on Bulk close order -> ExitPair receipt MUST report `Unknown` (NOT Succeeded!)
    bulk.with_faults(|f| f.push_place(PlaceFault::TimeoutLanded));
    let r_exit = engine
        .submit_operator_control(
            OperatorControlRequest {
                request_id: "req-exit-1".into(),
                operator: "ops-alice".into(),
                scope: admin_scope(),
                action: OperatorControlAction::ExitPair {
                    pair_id: "SOL:bulk:lighter".into(),
                    urgent_ioc: true,
                },
                reason: "manual exit".into(),
                requested_ms: t0 + 500,
            },
            t0 + 500,
        )
        .unwrap();
    assert_eq!(r_exit.status, OperatorControlStatus::Unknown);

    // Subsequent ticks (with neutral carry so strategy doesn't immediately re-enter) resolve
    // unknown Bulk order & finish closing Lighter leg -> pair confirmed flat -> `Succeeded`!
    for k in 1..=3 {
        let t = t0 + 500 + k * 500;
        feed_sol(&mut engine, 0.0, 0.0, t, 1 + k as u64);
        engine.on_tick(t).unwrap();
    }
    assert!(engine.oms.position("SOL:bulk:lighter").unwrap().is_confirmed_flat());
    assert_eq!(
        engine.operator_control_receipt("req-exit-1").unwrap().status,
        OperatorControlStatus::Succeeded
    );
}

/// R05 + R16 Regression:
/// - `SetReduceOnly` scoped to `strat-a` cancels ONLY `strat-a`'s resting Maker order,
///   leaving `strat-b`'s resting Maker order untouched on the same venue!
/// - `strat-a`'s subsequent `ScaleIn` is blocked with `OperatorHeld`!
/// - `ClearReduceOnly` restores `strat-a` opening cleanly!
#[test]
fn r05_r16_scoped_reduce_only_isolates_cancels_blocks_scale_in_and_clear_restores() {
    use trading_core::model::{AccountKey, PairExecutionMode, Side, StrategyIntent};
    use trading_core::strategies::{EvidenceStatus, Strategy, StrategyContext, StrategyMetadata};

    struct ScriptedStrat {
        id: String,
        queue: std::collections::VecDeque<Option<StrategyIntent>>,
    }
    impl Strategy for ScriptedStrat {
        fn metadata(&self) -> StrategyMetadata {
            StrategyMetadata {
                id: "scripted_r05",
                version: "1.0.0",
                evidence_status: EvidenceStatus::ObservationOnly,
                edge_hypothesis: "r05 regression",
                min_live_trades_required: 50,
                evidence_bundle: None,
            }
        }
        fn strategy_instance_id(&self) -> String {
            self.id.clone()
        }
        fn on_tick(&mut self, _ctx: &StrategyContext<'_>, out: &mut Vec<StrategyIntent>) {
            if let Some(Some(i)) = self.queue.pop_front() {
                out.push(i);
            }
        }
    }

    let t0 = 1_730_000_000_000i64;
    let bulk = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35)));
    let lighter = Arc::new(SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO));
    bulk.set_auto_fill_maker(false);
    for ex in [&bulk, &lighter] {
        ex.set_time(t0);
        ex.set_book(
            "SOL",
            Price::from_int(100).unwrap(),
            Price::from_f64_lossy(100.05).unwrap(),
            Qty::from_int(500).unwrap(),
        );
        ex.set_book(
            "ETH",
            Price::from_int(2_000).unwrap(),
            Price::from_f64_lossy(2_000.5).unwrap(),
            Qty::from_int(500).unwrap(),
        );
    }

    let mut policy = OperatorControlPolicy::default();
    policy.grant("ops-alice", admin_scope());
    let mut cfg = EngineConfig::default();
    cfg.operator_control_policy = policy;

    let open_a = StrategyIntent::OpenPair {
        pair_id: "SOL:bulk:lighter".into(),
        symbol: "SOL".into(),
        category: AssetCategory::Crypto,
        long_venue: Venue::Bulk,
        short_venue: Venue::Lighter,
        maker_venue: Venue::Bulk,
        maker_side: Side::Buy,
        taker_venue: Venue::Lighter,
        taker_side: Side::Sell,
        mode: PairExecutionMode::MakerTaker,
        qty: Qty::from_int(2).unwrap(),
        maker_limit_px: Price::from_int(100).unwrap(),
        taker_limit_px: Price::from_int(100).unwrap(),
        target_notional: Usd::from_dollars(200),
        entry_basis_bps: Bps::ZERO,
        reason: "open_a".into(),
    };
    let scale_a = StrategyIntent::ScaleIn {
        pair_id: "SOL:bulk:lighter".into(),
        symbol: "SOL".into(),
        venue: Venue::Bulk,
        side: Side::Buy,
        qty: Qty::from_int(2).unwrap(),
        limit_px: Price::from_int(100).unwrap(),
        reason: "scale_a".into(),
    };
    let open_b = StrategyIntent::OpenPair {
        pair_id: "ETH:bulk:lighter".into(),
        symbol: "ETH".into(),
        category: AssetCategory::Crypto,
        long_venue: Venue::Bulk,
        short_venue: Venue::Lighter,
        maker_venue: Venue::Bulk,
        maker_side: Side::Buy,
        taker_venue: Venue::Lighter,
        taker_side: Side::Sell,
        mode: PairExecutionMode::MakerTaker,
        qty: Qty::from_f64_lossy(0.1).unwrap(),
        maker_limit_px: Price::from_int(2_000).unwrap(),
        taker_limit_px: Price::from_int(2_000).unwrap(),
        target_notional: Usd::from_dollars(200),
        entry_basis_bps: Bps::ZERO,
        reason: "open_b".into(),
    };

    let mut qa = std::collections::VecDeque::new();
    qa.push_back(Some(open_a));
    qa.push_back(None); // tick t0+100: allow hedge to finish -> PairedActive before SetReduceOnly
    qa.push_back(Some(scale_a)); // tick t0+300: AFTER SetReduceOnly -> MUST be blocked with OperatorHeld!
    let mut qb = std::collections::VecDeque::new();
    qb.push_back(Some(open_b));

    let mut engine = TradingEngine::recover_multi(
        cfg,
        Storage::open_in_memory().unwrap(),
        vec![
            Box::new(ScriptedStrat { id: "strat-a".into(), queue: qa }),
            Box::new(ScriptedStrat { id: "strat-b".into(), queue: qb }),
        ],
        t0,
    )
    .unwrap();
    engine.register_gateway(bulk.clone()).unwrap();
    engine.register_gateway(lighter.clone()).unwrap();

    for (sym, px) in [("SOL", 100.0), ("ETH", 2_000.0)] {
        for v in [Venue::Bulk, Venue::Lighter] {
            engine
                .on_event(CoreEvent::Funding(FundingSnapshot {
                    venue: v,
                    symbol: sym.into(),
                    category: AssetCategory::Crypto,
                    rate_1h: Rate::ZERO,
                    mark_px: Price::from_f64_lossy(px).unwrap(),
                    index_px: Price::from_f64_lossy(px).unwrap(),
                    tick_size: Price::from_f64_lossy(0.01).unwrap(),
                    step_size: Qty::from_f64_lossy(0.01).unwrap(),
                    min_qty: Qty::from_f64_lossy(0.01).unwrap(),
                    min_notional: Usd::from_dollars(10),
                    recv_ms: t0,
                    seq: 1,
                }))
                .unwrap();
            engine
                .on_event(CoreEvent::Book(BookSnapshot {
                    venue: v,
                    symbol: sym.into(),
                    bids: smallvec![BookLevel {
                        price: Price::from_f64_lossy(px).unwrap(),
                        qty: Qty::from_int(500).unwrap(),
                    }],
                    asks: smallvec![BookLevel {
                        price: Price::from_f64_lossy(px + 0.05).unwrap(),
                        qty: Qty::from_int(500).unwrap(),
                    }],
                    recv_ms: t0,
                    seq: 1,
                }))
                .unwrap();
        }
    }

    // Tick 0: both strat-a (SOL) and strat-b (ETH) rest Maker orders on Bulk
    engine.on_tick(t0).unwrap();
    assert_eq!(bulk.open_order_count(), 2);

    // Fill strat-a partially (1.0) so it becomes PairedActive + still has 1.0 resting;
    // strat-b stays resting!
    let cid_a = bulk.placed_requests()[0].client_order_id.clone();
    bulk.trigger_fill(&cid_a, Qty::from_int(1).unwrap(), Price::from_int(100).unwrap(), true);
    engine.on_tick(t0 + 100).unwrap();

    // Scoped SetReduceOnly on strat-a ONLY:
    // 1. Cancels strat-a's remaining resting order on Bulk, while strat-b's resting order stays open!
    let r = engine
        .submit_operator_control(
            OperatorControlRequest {
                request_id: "r05-scoped-ro".into(),
                operator: "ops-alice".into(),
                scope: admin_scope(),
                action: OperatorControlAction::SetReduceOnly {
                    strategy_instance_id: Some("strat-a".into()),
                    account: None,
                },
                reason: "pause only strat-a".into(),
                requested_ms: t0 + 200,
            },
            t0 + 200,
        )
        .unwrap();
    assert_eq!(r.status, OperatorControlStatus::Succeeded);
    assert_eq!(
        bulk.open_order_count(),
        1,
        "ONLY strat-a's resting order may be cancelled; strat-b's order MUST remain open"
    );

    // 2. Next tick: strat-a emits ScaleIn -> MUST be blocked with OperatorHeld!
    let placed_before = bulk.placed_requests().len();
    engine.on_tick(t0 + 300).unwrap();
    assert_eq!(
        bulk.placed_requests().len(),
        placed_before,
        "ScaleIn MUST be blocked by SetReduceOnly"
    );
    let rejs = engine.drain_strategy_rejections();
    assert!(
        rejs.iter().any(|x| x.strategy_instance_id == "strat-a"
            && x.intent_kind == "scale_in"
            && x.stage == StrategyRejectionStage::OperatorHeld),
        "expected OperatorHeld rejection for strat-a ScaleIn, got {rejs:?}"
    );

    // 3. R16: ClearReduceOnly restores strat-a cleanly!
    let r_clr = engine
        .submit_operator_control(
            OperatorControlRequest {
                request_id: "r16-clear-ro".into(),
                operator: "ops-alice".into(),
                scope: admin_scope(),
                action: OperatorControlAction::ClearReduceOnly {
                    strategy_instance_id: Some("strat-a".into()),
                    account: None,
                },
                reason: "resume strat-a".into(),
                requested_ms: t0 + 400,
            },
            t0 + 400,
        )
        .unwrap();
    assert_eq!(r_clr.status, OperatorControlStatus::Succeeded);
    assert!(engine
        .operator_control_state()
        .is_open_blocked("strat-a", &[])
        .is_none());

    // 4. R08 AccountKey canonical string deserialization check
    let ak: AccountKey = serde_json::from_str("\"mainnet_live:bulk:acct-1/sub:desk2\"").unwrap();
    assert_eq!(ak.environment, "mainnet_live");
    assert_eq!(ak.venue, Venue::Bulk);
    assert_eq!(ak.account_id, "acct-1/sub:desk2");
}

/// R06 Regression:
/// When `short_account` already holds `-400 USD` short and `max_account_net_notional = 500 USD`,
/// a `Side::Buy` `200 USD` `ScaleIn` on `long_account` MUST compute `short_account` projected
/// net exposure as `|-400 - 200| = 600 USD > 500 USD` and VETO!
#[test]
fn r06_scale_in_net_notional_uses_opposite_sign_on_short_hedge_account() {
    use trading_core::market::{MarketConfig, MarketState};
    use trading_core::model::{AccountKey, Side, StrategyIntent};
    use trading_core::oms::{PairPosition, SingleWriterOms};
    use trading_core::risk::{AccountRiskLimit, RiskConfig, RiskDecision, RiskManager};

    let t0 = 1_730_000_000_000i64;
    let long_acct = AccountKey::normalized("offline_sim", Venue::Bulk, "acct-long");
    let short_acct = AccountKey::normalized("offline_sim", Venue::Lighter, "acct-short");

    let mut rcfg = RiskConfig::default();
    rcfg.account_limits.insert(
        short_acct.clone(),
        AccountRiskLimit {
            max_account_notional: Usd::from_dollars(10_000),
            max_account_net_notional: Some(Usd::from_dollars(500)),
            ..Default::default()
        },
    );
    let risk = RiskManager::new(rcfg, None);
    let mut oms = SingleWriterOms::recover(Storage::open_in_memory().unwrap(), t0).unwrap();

    // Seed existing PairedActive position: long 4 SOL @ $100 on Bulk, short 4 SOL @ $100 on Lighter (-$400 net!)
    let mut pos = PairPosition::new(
        "SOL:bulk:lighter".into(),
        "SOL".into(),
        AssetCategory::Crypto,
        Venue::Bulk,
        Venue::Lighter,
        Usd::from_dollars(400),
        Bps::ZERO,
        t0,
    );
    pos.strategy_instance_id = "strat-a".into();
    pos.run_id = "run-1".into();
    pos.long_leg_id = "SOL:bulk:lighter:long:bulk".into();
    pos.long_account = Some(long_acct.clone());
    pos.short_leg_id = "SOL:bulk:lighter:short:lighter".into();
    pos.short_account = Some(short_acct.clone());
    pos.long_qty = Qty::from_int(4).unwrap();
    pos.long_notional = Usd::from_dollars(400);
    pos.short_qty = Qty::from_int(4).unwrap();
    pos.short_notional = Usd::from_dollars(400);
    pos.state = PairState::PairedActive;
    let mut batch = trading_core::storage::AtomicWriteBatch::default();
    batch.positions.push(&pos);
    oms.storage_mut().commit_batch(&batch).unwrap();
    let oms = SingleWriterOms::recover(Storage::open_in_memory().unwrap(), t0).unwrap();
    let _ = oms;

    // Re-open with persisted position in temp file so OMS holds the exact position
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("r06.db");
    {
        let mut st = Storage::open_file(&db_path).unwrap();
        let mut b = trading_core::storage::AtomicWriteBatch::default();
        b.positions.push(&pos);
        st.commit_batch(&b).unwrap();
    }
    let oms = SingleWriterOms::recover(Storage::open_file(&db_path).unwrap(), t0).unwrap();
    let mut market = MarketState::new(MarketConfig::default());
    for v in [Venue::Bulk, Venue::Lighter] {
        market.on_book(BookSnapshot {
            venue: v,
            symbol: "SOL".into(),
            bids: smallvec![BookLevel {
                price: Price::from_int(100).unwrap(),
                qty: Qty::from_int(500).unwrap(),
            }],
            asks: smallvec![BookLevel {
                price: Price::from_f64_lossy(100.05).unwrap(),
                qty: Qty::from_int(500).unwrap(),
            }],
            recv_ms: t0,
            seq: 1,
        });
    }

    let scale_in = StrategyIntent::ScaleIn {
        pair_id: "SOL:bulk:lighter".into(),
        symbol: "SOL".into(),
        venue: Venue::Bulk,
        side: Side::Buy,
        qty: Qty::from_int(2).unwrap(), // +$200 on Bulk, -$200 on Lighter -> |-400 - 200| = $600 > $500!
        limit_px: Price::from_int(100).unwrap(),
        reason: "r06_test".into(),
    };

    let dec = risk.check_intent_for_accounts(
        &scale_in,
        Some(&long_acct),
        Some(&short_acct),
        &oms,
        &market,
        t0,
    );
    match dec {
        RiskDecision::Veto(reason) => {
            assert!(
                reason.contains("exceeds_max_account_net_notional")
                    && reason.contains("acct-short"),
                "expected short_account net notional veto, got: {reason}"
            );
        }
        other => panic!("R06 FAILED: expected Veto(exceeds_max_account_net_notional), got {other:?}"),
    }
}

/// R07 Regression:
/// Single-account `fee_conflict` MUST mark `AccountReconcileReport.is_clean == false`
/// and `new_risk_restricted == true`.
#[test]
fn r07_single_account_fee_conflict_marks_reconcile_not_clean() {
    use trading_core::model::{FeeStatus, FillRecord, Side};

    let t0 = 1_730_000_000_000i64;
    let bulk = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35)));
    bulk.set_time(t0);

    let mut engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_in_memory().unwrap(),
        Box::new(FundingArbStrategy::new(FundingArbConfig::synthetic_fixture())),
        t0,
    )
    .unwrap();
    engine.register_gateway(bulk.clone()).unwrap();
    let acct = engine.ems.default_account_for_venue(Venue::Bulk);

    // Deliver fill #1 with fee $0.50, then conflicting fill #1 with lower fee $0.40 via external backfill!
    let mk_fill = |fee_cents: i64| FillRecord {
        environment: acct.environment.clone(),
        venue: Venue::Bulk,
        account_id: acct.account_id.clone(),
        fill_id: "fill-conflict-1".into(),
        client_order_id: None,
        exchange_order_id: None,
        pair_id: None,
        symbol: "SOL".into(),
        side: Side::Buy,
        qty: Qty::from_int(1).unwrap(),
        price: Price::from_int(100).unwrap(),
        fee_status: FeeStatus::Reported(Usd::from_cents(fee_cents)),
        settle_ts_ms: t0 + 10,
        backfill_ts_ms: 0,
    };
    engine.on_event(CoreEvent::TradeFill(mk_fill(50))).unwrap();
    bulk.push_external_fill(mk_fill(40));
    engine.on_tick(t0 + 100).unwrap();
    assert_eq!(engine.ledger.fee_conflicts().len(), 1);

    let clean = engine.reconcile_account_snapshot(&acct, t0 + 200).unwrap();
    assert!(!clean, "single-account fee_conflict MUST fail reconcile clean check");
    let rep = engine.account_reconcile_report(&acct).unwrap();
    assert!(!rep.is_clean);
    assert!(rep.new_risk_restricted);
    assert!(!rep.discrepancies.is_empty());
}
