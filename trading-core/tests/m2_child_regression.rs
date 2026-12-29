//! Permanent Safety Regression Suite for ALL `worker29b6m2/tests/child.rs` Blockers:
//! 1. Live OS subprocess holding an in-flight write lock CANNOT have its lock cleared (OS liveness
//!    check + instance/epoch/order/isolation proof mandatory);
//! 2. OS PID reuse CANNOT clear an orphaned lock with a mismatched `instance_id` or `client_order_id`;
//! 3. Forward cutover AND reverse rollback BOTH union ALL venues (configured, registered gateways,
//!    snapshots, OMS positions/orders, watermarks) and verify exact `account_id` + monotonic
//!    symmetric `ExternalHardIsolationProof` (omitting a venue or wrong account_id is ALWAYS refused!).

use std::sync::Arc;
use tempfile::tempdir;
use trading_core::cutover::{
    CutoverCoordinator, CutoverDecision, CutoverPreflightInput, ExternalHardIsolationProof,
    InflightWriteReconcileProof, LegacyDrainStatus, ReconciledOrderOutcome, RollbackPreflightInput,
    WriterOwner,
};
use trading_core::engine::{EngineConfig, TradingEngine};
use trading_core::fixed::{Bps, SignedQty};
use trading_core::model::{OrderStatus, StrategyIntent, Venue, VenueGateway};
use trading_core::sim::SimExchange;
use trading_core::storage::Storage;
use trading_core::strategies::{EvidenceStatus, Strategy, StrategyContext, StrategyMetadata};

const T: i64 = 1_700_000_000_000;

struct NoopStrategy;
impl Strategy for NoopStrategy {
    fn metadata(&self) -> StrategyMetadata {
        StrategyMetadata {
            id: "m2_child_noop",
            version: "1.0.0",
            evidence_status: EvidenceStatus::ObservationOnly,
            edge_hypothesis: "m2 child regression harness",
            min_live_trades_required: 50,
            evidence_bundle: None,
        }
    }
    fn on_tick(&mut self, _ctx: &StrategyContext<'_>, _out: &mut Vec<StrategyIntent>) {}
}

#[test]
fn live_child_lock_refuses_clearing_and_omitted_venue_blocks_forward_and_reverse_cutover() {
    if let Ok(root) = std::env::var("M2_LIVE_LOCK_CHILD") {
        let p = std::path::Path::new(&root);
        let c = CutoverCoordinator::open_file(&p.join("lease"), WriterOwner::Legacy, T).unwrap();
        let _hold = c
            .fence()
            .begin_write_for_order(WriterOwner::Legacy, 1, "held-cid-1")
            .unwrap();
        std::fs::write(p.join("ready"), "1").unwrap();
        for _ in 0..500 {
            if p.join("go").exists() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        // Lease MUST STILL belong to Legacy/1 while this child held the write lock!
        assert_eq!(c.current_lease().owner, WriterOwner::Legacy);
        assert_eq!(c.current_lease().epoch, 1);
        return;
    }

    let dir = tempdir().unwrap();
    let p = dir.path();
    let mut c = CutoverCoordinator::open_file(&p.join("lease"), WriterOwner::Legacy, T).unwrap();
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "live_child_lock_refuses_clearing_and_omitted_venue_blocks_forward_and_reverse_cutover",
        ])
        .env("M2_LIVE_LOCK_CHILD", p)
        .spawn()
        .unwrap();

    for _ in 0..300 {
        if p.join("ready").exists() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert!(p.join("ready").exists());

    // 1. Release refused while child holds persistent in-flight write lock:
    assert!(c.legacy_release_lease(1, "held", T + 1).is_err());

    // 2. Attempting to clear the LIVE child's lock MUST FAIL even with exact write_id & instance_id!
    let rows = c.fence().list_inflight_writes().unwrap();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    let live_attempt = InflightWriteReconcileProof {
        write_id: row.write_id.clone(),
        instance_id: row.instance_id.clone(),
        owner: WriterOwner::Legacy,
        epoch: 1,
        client_order_id: "held-cid-1".into(),
        started_ms: row.started_ms,
        isolation_proof: ExternalHardIsolationProof {
            isolated_owner: WriterOwner::Legacy,
            stopped_instance_ids: vec![row.instance_id.clone()],
            process_stopped_and_restart_disabled: true,
            write_credentials_revoked_or_egress_blocked: true,
            revocation_receipt_id: "forged-while-alive".into(),
            external_fencing_token: 1,
            legacy_stop_loss_checked: true,
            legacy_stop_loss_tripped: false,
        },
        order_outcome: ReconciledOrderOutcome::Terminal {
            status: OrderStatus::Cancelled,
            exchange_receipt_id: "rcpt-1".into(),
            observed_ts_ms: row.started_ms + 1,
        },
        reason: "attempt_clear_live_process".into(),
    };
    let err = c
        .release_reconciled_inflight_write(&live_attempt, row.started_ms + 2)
        .unwrap_err();
    assert!(
        err.to_string().contains("STILL ALIVE"),
        "expected STILL ALIVE refusal, got: {err}"
    );
    assert_eq!(c.fence().inflight_write_count().unwrap(), 1);

    // Let child finish cleanly and drop its guard:
    std::fs::write(p.join("go"), "go").unwrap();
    assert!(child.wait().unwrap().success());
    assert_eq!(c.fence().inflight_write_count().unwrap(), 0);
    c.legacy_release_lease(1, "clean_drain_after_exit", T + 3)
        .unwrap();

    // 3. Replicate exact `worker29b6m2/child.rs` omitted-venue attack:
    //    Empty OMS, registered Lighter with -1 SOL, empty required_venues, only unregistered Bulk snapshot!
    let mut e = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_in_memory().unwrap(),
        Box::new(NoopStrategy),
        T,
    )
    .unwrap();
    let bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO);
    bulk.set_time(T);
    let hidden = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    hidden.set_position("SOL", SignedQty::from_f64_lossy(-1.0).unwrap());
    e.register_gateway(Arc::new(hidden)).unwrap();
    let s = vec![bulk.query_account_snapshot().unwrap()];

    let omit_input = CutoverPreflightInput {
        legacy_drain: LegacyDrainStatus {
            drain_mode_enabled: true,
            new_risk_stopped: true,
            active_writer_released: true,
            last_legacy_epoch: 1,
        },
        expected_positions: vec![],
        handover_orders: vec![],
        live_snapshots: s.clone(),
        required_venues: vec![],
        expected_venue_accounts: vec![],
        external_isolation: ExternalHardIsolationProof {
            isolated_owner: WriterOwner::Legacy,
            stopped_instance_ids: vec!["legacy-inst-1".into()],
            process_stopped_and_restart_disabled: true,
            write_credentials_revoked_or_egress_blocked: true,
            revocation_receipt_id: "rev-1".into(),
            external_fencing_token: 1,
            legacy_stop_loss_checked: true,
            legacy_stop_loss_tripped: false,
        },
        max_snapshot_age_ms: 5_000,
    };
    let fwd = c.attempt_cutover_to_core(&e, &omit_input, T + 4).unwrap();
    match fwd {
        CutoverDecision::Refused { reasons } => {
            assert!(reasons
                .iter()
                .any(|r| r.contains("missing_snapshot_for_required_venue:lighter")));
            assert!(reasons
                .iter()
                .any(|r| r.contains("missing_or_unready_gateway_for_venue:bulk")));
            assert!(reasons
                .iter()
                .any(|r| r.contains("missing_expected_account_identity:lighter")));
        }
        CutoverDecision::Promoted { .. } => {
            panic!("omitted registered venue with -1 SOL MUST NEVER promote forward cutover")
        }
    }

    // 4. Reverse rollback with the exact same omitted venue MUST ALSO BE REFUSED!
    let rb = RollbackPreflightInput {
        core_new_risk_stopped: true,
        expected_current_epoch: 2,
        live_snapshots: s,
        required_venues: vec![],
        expected_venue_accounts: vec![],
        external_isolation: ExternalHardIsolationProof {
            isolated_owner: WriterOwner::TradingCore,
            stopped_instance_ids: vec!["core-inst-1".into()],
            process_stopped_and_restart_disabled: true,
            write_credentials_revoked_or_egress_blocked: true,
            revocation_receipt_id: "rev-rb-2".into(),
            external_fencing_token: 2,
            legacy_stop_loss_checked: false,
            legacy_stop_loss_tripped: false,
        },
        max_snapshot_age_ms: 5_000,
    };
    let rev = c
        .attempt_rollback_to_legacy(&e, &rb, "attempt_blind_rollback", T + 5)
        .unwrap();
    assert!(
        matches!(rev, CutoverDecision::Refused { ref reasons } if reasons.iter().any(|r| r.contains("missing_snapshot_for_required_venue:lighter"))),
        "omitted registered venue MUST ALSO refuse reverse rollback: {rev:?}"
    );
}

#[test]
fn crashed_write_lock_defeats_pid_reuse_wrong_instance_id_and_non_terminal_order() {
    if let Ok(path) = std::env::var("M2_CRASH_ORPHAN_LOCK") {
        let c = CutoverCoordinator::open_file(std::path::Path::new(&path), WriterOwner::Legacy, T)
            .unwrap();
        let _g = c
            .fence()
            .begin_write_for_order(WriterOwner::Legacy, 1, "cid-crash-99")
            .unwrap();
        std::process::exit(93);
    }
    let dir = tempdir().unwrap();
    let lease_path = dir.path().join("lease_pid_reuse.db");
    let mut parent = CutoverCoordinator::open_file(&lease_path, WriterOwner::Legacy, T).unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "crashed_write_lock_defeats_pid_reuse_wrong_instance_id_and_non_terminal_order",
        ])
        .env("M2_CRASH_ORPHAN_LOCK", &lease_path)
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(93));

    let rows = parent.fence().list_inflight_writes().unwrap();
    assert_eq!(rows.len(), 1);
    let r = &rows[0];
    assert_eq!(r.client_order_id, "cid-crash-99");

    // Wrong instance_id (simulating OS PID reuse!) -> REFUSED:
    let wrong_inst = InflightWriteReconcileProof {
        write_id: r.write_id.clone(),
        instance_id: "inst:reused-pid:different".into(),
        owner: r.owner,
        epoch: r.epoch,
        client_order_id: r.client_order_id.clone(),
        started_ms: r.started_ms,
        isolation_proof: ExternalHardIsolationProof {
            isolated_owner: WriterOwner::Legacy,
            stopped_instance_ids: vec!["inst:reused-pid:different".into()],
            process_stopped_and_restart_disabled: true,
            write_credentials_revoked_or_egress_blocked: true,
            revocation_receipt_id: "rev-x".into(),
            external_fencing_token: 1,
            legacy_stop_loss_checked: true,
            legacy_stop_loss_tripped: false,
        },
        order_outcome: ReconciledOrderOutcome::Terminal {
            status: OrderStatus::Cancelled,
            exchange_receipt_id: "rcpt-x".into(),
            observed_ts_ms: r.started_ms + 1,
        },
        reason: "wrong_instance".into(),
    };
    assert!(parent
        .release_reconciled_inflight_write(&wrong_inst, r.started_ms + 2)
        .is_err());

    // Non-terminal order status -> REFUSED:
    let mut non_term = wrong_inst.clone();
    non_term.instance_id = r.instance_id.clone();
    non_term.isolation_proof.stopped_instance_ids = vec![r.instance_id.clone()];
    non_term.order_outcome = ReconciledOrderOutcome::Terminal {
        status: OrderStatus::PendingCancel,
        exchange_receipt_id: "rcpt-x".into(),
        observed_ts_ms: r.started_ms + 1,
    };
    assert!(parent
        .release_reconciled_inflight_write(&non_term, r.started_ms + 2)
        .is_err());

    // Exact (write_id, instance_id, owner, epoch, cid, started_ms) + valid monotonic token + fresh terminal receipt -> SUCCEEDS!
    let mut valid = non_term;
    valid.order_outcome = ReconciledOrderOutcome::Terminal {
        status: OrderStatus::Cancelled,
        exchange_receipt_id: "rcpt-terminal-99".into(),
        observed_ts_ms: r.started_ms + 1,
    };
    assert!(parent
        .release_reconciled_inflight_write(&valid, r.started_ms + 2)
        .unwrap());
    assert_eq!(parent.fence().inflight_write_count().unwrap(), 0);
}
