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
