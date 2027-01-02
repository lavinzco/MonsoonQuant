//! Permanent Safety Regression Suite for ALL `worker29b6m3/tests/independent.rs` Probes:
//! 1. Persistent `writer_lease` binds ONE unique `holder_instance_id` per `(owner, epoch)` — a
//!    second independent OS process CANNOT concurrently (or after drop) acquire writes for the
//!    same `(owner, epoch)`, neither for the same CID nor for a different CID;
//! 2. Duplicate `(owner, epoch, client_order_id / op_key)` submission is rejected even by the
//!    legitimate lease holder (both concurrently and post-completion);
//! 3. Clearing an orphaned `inflight_write_leases` row strictly validates persisted
//!    `external_fence_token` monotonicity, exact persisted `started_ms`, and fresh per-order
//!    `ReconciledOrderOutcome` (`evidence_ts_ms >= inflight.started_ms` and within freshness window).

use std::sync::{Arc, Barrier};
use tempfile::tempdir;
use trading_core::cutover::{
    CutoverCoordinator, CutoverDecision, CutoverPreflightInput, ExternalHardIsolationProof,
    FencedGateway, InflightWriteReconcileProof, LegacyDrainStatus, ReconciledOrderOutcome,
    RollbackPreflightInput, WriterOwner, MAX_INFLIGHT_RECONCILE_EVIDENCE_AGE_MS,
};
use trading_core::engine::{EngineConfig, TradingEngine};
use trading_core::fixed::{Bps, Price, Qty, SignedQty, Usd};
use trading_core::model::{
    AccountSnapshot, AssetCategory, CancelOrderReceipt, CancelOrderRequest, FillPage, GatewayError,
    OrderQueryReceipt, OrderQueryRequest, OrderRole, OrderType, PlaceOrderReceipt,
    PlaceOrderRequest, Side, StrategyIntent, Venue, VenueGateway,
};
use trading_core::oms::{PairPosition, PairState};
use trading_core::sim::SimExchange;
use trading_core::storage::{AtomicWriteBatch, Storage, VenueWatermark};
use trading_core::strategies::{EvidenceStatus, Strategy, StrategyContext, StrategyMetadata};

const T: i64 = 1_700_000_000_000;

struct NoopStrategy;
impl Strategy for NoopStrategy {
    fn metadata(&self) -> StrategyMetadata {
        StrategyMetadata {
            id: "races_noop",
            version: "1.0.0",
            evidence_status: EvidenceStatus::ObservationOnly,
            edge_hypothesis: "races regression harness",
            min_live_trades_required: 50,
            evidence_bundle: None,
        }
    }
    fn on_tick(&mut self, _ctx: &StrategyContext<'_>, _out: &mut Vec<StrategyIntent>) {}
}

fn sample_place_req(cid: &str, venue: Venue) -> PlaceOrderRequest {
    PlaceOrderRequest {
        client_order_id: cid.into(),
        venue,
        symbol: "SOL".into(),
        side: Side::Buy,
        order_type: OrderType::Ioc,
        role: OrderRole::EntryTaker,
        price: Price::from_int(186).unwrap(),
        qty: Qty::from_f64_lossy(0.5).unwrap(),
        reduce_only: false,
    }
}

struct Hold(SimExchange, Arc<Barrier>);
impl VenueGateway for Hold {
    fn is_simulated(&self) -> bool {
        true
    }
    fn ready(&self) -> bool {
        true
    }
    fn venue(&self) -> Venue {
        Venue::Bulk
    }
    fn place_order(&self, r: &PlaceOrderRequest) -> Result<PlaceOrderReceipt, GatewayError> {
        self.1.wait();
        self.1.wait();
        self.0.place_order(r)
    }
    fn cancel_order(&self, r: &CancelOrderRequest) -> Result<CancelOrderReceipt, GatewayError> {
        self.0.cancel_order(r)
    }
    fn query_order(&self, r: &OrderQueryRequest) -> Result<OrderQueryReceipt, GatewayError> {
        self.0.query_order(r)
    }
    fn query_account_snapshot(&self) -> Result<AccountSnapshot, GatewayError> {
        self.0.query_account_snapshot()
    }
    fn fetch_fills_page(&self, c: Option<&str>, n: usize) -> Result<FillPage, GatewayError> {
        self.0.fetch_fills_page(c, n)
    }
}

fn seed_paired_core_db(core_db: &std::path::Path, long_q: f64, short_q: f64, ts_ms: i64) {
    let mut storage = Storage::open_file(core_db).unwrap();
    let mut pair = PairPosition::new(
        "SOL:bulk:lighter".into(),
        "SOL".into(),
        AssetCategory::Crypto,
        Venue::Bulk,
        Venue::Lighter,
        Usd::from_dollars(185),
        Bps::ZERO,
        ts_ms,
    );
    pair.long_qty = Qty::from_f64_lossy(long_q).unwrap();
    pair.long_notional = Price::from_int(185).unwrap().mul_qty(pair.long_qty);
    pair.short_qty = Qty::from_f64_lossy(short_q).unwrap();
    pair.short_notional = Price::from_int(185).unwrap().mul_qty(pair.short_qty);
    pair.state = PairState::PairedActive;

    let wm_b = VenueWatermark {
        environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
        account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
        venue: Venue::Bulk,
        cursor: Some("wmb".into()),
        last_settle_ts_ms: ts_ms,
        updated_ms: ts_ms,
    };
    let wm_l = VenueWatermark {
        environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
        account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
        venue: Venue::Lighter,
        cursor: Some("wml".into()),
        last_settle_ts_ms: ts_ms,
        updated_ms: ts_ms,
    };
    let mut b1 = AtomicWriteBatch::default();
    b1.positions.push(&pair);
    b1.watermark = Some(&wm_b);
    storage.commit_batch(&b1).unwrap();
    let b2 = AtomicWriteBatch {
        watermark: Some(&wm_l),
        ..Default::default()
    };
    storage.commit_batch(&b2).unwrap();
}

/// P0 FIXED: Suspended in-flight write blocks lease release; stale second connection cannot
/// zombie-write; empty OMS cannot take over non-empty accounts; rollback requires reconciliation;
/// stale connection cannot ABA-regress epoch back to 2!
#[test]
fn stale_and_suspended() {
    if let Ok(path) = std::env::var("M3_CHILD_CONTEST_SAME_EPOCH") {
        let c = CutoverCoordinator::open_file(std::path::Path::new(&path), WriterOwner::Legacy, T)
            .unwrap();
        // Same-order attempt by second independent OS process MUST be rejected!
        let same_err = c
            .fence()
            .begin_write_for_order(WriterOwner::Legacy, 4, "same-order")
            .is_err();
        // Different-order attempt by second independent OS process under same (Legacy, 4) MUST ALSO be rejected!
        let diff_err = c
            .fence()
            .begin_write_for_order(WriterOwner::Legacy, 4, "other-order")
            .is_err();
        if same_err && diff_err {
            std::process::exit(95);
        }
        std::process::exit(94);
    }
    if let Ok(path) = std::env::var("M3_CHILD_CRASH_OWNER") {
        let c = CutoverCoordinator::open_file(std::path::Path::new(&path), WriterOwner::Legacy, T)
            .unwrap();
        let _held = c
            .fence()
            .begin_write_for_order(WriterOwner::Legacy, 4, "crashed-order")
            .unwrap();
        std::process::exit(96);
    }
    let dir = tempdir().unwrap();
    let lease_db = dir.path().join("lease_clean.db");
    let empty_core_db = dir.path().join("empty_core.db");
    let matched_core_db = dir.path().join("matched_core.db");
    let mut coord = CutoverCoordinator::open_file(&lease_db, WriterOwner::Legacy, T).unwrap();
    let fence = coord.fence();

    let sim_bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    let sim_lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    for ex in [&sim_bulk, &sim_lighter] {
        ex.set_time(T + 500);
        ex.set_book(
            "SOL",
            Price::from_f64_lossy(184.98).unwrap(),
            Price::from_f64_lossy(185.02).unwrap(),
            Qty::from_int(100).unwrap(),
        );
    }
    sim_bulk.set_position("SOL", SignedQty::from_f64_lossy(1.0).unwrap());
    sim_lighter.set_position("SOL", SignedQty::from_f64_lossy(-1.0).unwrap());

    let legacy_gw = FencedGateway::new(sim_bulk.clone(), WriterOwner::Legacy, 1, fence.clone());
    let core_gw = FencedGateway::new(sim_bulk.clone(), WriterOwner::TradingCore, 0, fence.clone());
    let mut stale = CutoverCoordinator::open_file(&lease_db, WriterOwner::Legacy, T).unwrap();
    let old = FencedGateway::new(sim_bulk.clone(), WriterOwner::Legacy, 1, stale.fence());

    // 1. Start a Legacy/1 write and suspend it mid-flight BEFORE inner.place_order completes:
    let bar = Arc::new(Barrier::new(2));
    let h = FencedGateway::new(
        Hold(sim_bulk.clone(), bar.clone()),
        WriterOwner::Legacy,
        1,
        coord.fence(),
    );
    let th = std::thread::spawn(move || h.place_order(&sample_place_req("held", Venue::Bulk)));
    bar.wait();

    // While `held` is in flight, SQLite `inflight_write_leases` == 1 -> release MUST BE REFUSED!
    assert_eq!(coord.fence().inflight_write_count().unwrap(), 1);
    assert!(
        coord
            .legacy_release_lease(1, "attempt_release_while_inflight", T + 400)
            .is_err(),
        "MUST refuse releasing writer lease while an in-flight write is active"
    );

    // Let the in-flight Legacy/1 write drain cleanly before releasing:
    bar.wait();
    th.join().unwrap().unwrap();
    assert_eq!(coord.fence().inflight_write_count().unwrap(), 0);
    assert_eq!(sim_bulk.placed_requests().len(), 1);
    assert_eq!(sim_bulk.placed_requests()[0].client_order_id, "held");

    // Now release Legacy/1 -> None/2 succeeds:
    let released = coord
        .legacy_release_lease(1, "legacy_entered_drain_read_only", T + 400)
        .unwrap();
    assert_eq!(released.owner, WriterOwner::None);
    assert_eq!(released.epoch, 2);

    // BOTH original gateway AND separate-connection `old` zombie MUST be rejected immediately!
    assert!(legacy_gw
        .place_order(&sample_place_req("stale-leg", Venue::Bulk))
        .is_err());
    assert!(
        old.place_order(&sample_place_req("zombie", Venue::Bulk))
            .is_err(),
        "stale second connection MUST read live SQLite lease and reject Legacy/1"
    );

    // 2. Empty OMS MUST BE REFUSED from taking over non-empty +1.5/-1.0 accounts!
    let empty_core = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_file(&empty_core_db).unwrap(),
        Box::new(NoopStrategy),
        T + 500,
    )
    .unwrap();
    let snap_b = sim_bulk.query_account_snapshot().unwrap();
    let snap_l = sim_lighter.query_account_snapshot().unwrap();
    let preflight_empty = CutoverPreflightInput {
        legacy_drain: LegacyDrainStatus {
            drain_mode_enabled: true,
            new_risk_stopped: true,
            active_writer_released: true,
            last_legacy_epoch: 1,
        },
        expected_positions: vec![
            (
                Venue::Bulk,
                "SOL".into(),
                SignedQty::from_f64_lossy(1.5).unwrap(),
            ),
            (
                Venue::Lighter,
                "SOL".into(),
                SignedQty::from_f64_lossy(-1.0).unwrap(),
            ),
        ],
        handover_orders: vec![],
        live_snapshots: vec![snap_b.clone(), snap_l.clone()],
        required_venues: vec![Venue::Bulk, Venue::Lighter],
        expected_venue_accounts: vec![
            (Venue::Bulk, "sim:bulk".into()),
            (Venue::Lighter, "sim:lighter".into()),
        ],
        external_isolation: ExternalHardIsolationProof {
            isolated_owner: WriterOwner::Legacy,
            stopped_instance_ids: vec!["legacy-inst-1".into()],
            process_stopped_and_restart_disabled: true,
            write_credentials_revoked_or_egress_blocked: true,
            revocation_receipt_id: "rev-leg-1".into(),
            external_fencing_token: 1,
            legacy_stop_loss_checked: true,
            legacy_stop_loss_tripped: false,
        },
        max_snapshot_age_ms: 5_000,
    };
    let dec_empty = coord
        .attempt_cutover_to_core(&empty_core, &preflight_empty, T + 500)
        .unwrap();
    assert!(
        matches!(dec_empty, CutoverDecision::Refused { .. }),
        "empty OMS MUST NEVER be promoted to take over non-empty exchange accounts"
    );
    assert_eq!(coord.current_lease().owner, WriterOwner::None);

    // 3. Real recovered OMS matching +1.5/-1.0 + registered gateways + watermarks IS promoted to Core/3!
    seed_paired_core_db(&matched_core_db, 1.5, 1.0, T + 500);
    let mut matched_core = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_file(&matched_core_db).unwrap(),
        Box::new(NoopStrategy),
        T + 500,
    )
    .unwrap();
    matched_core.register_gateway(Arc::new(sim_bulk.clone())).unwrap();
    matched_core.register_gateway(Arc::new(sim_lighter.clone())).unwrap();
    let mut mismatch = preflight_empty.clone();
    mismatch.live_snapshots[0].account_id = Some("wrong".into());
    assert!(!coord
        .evaluate_preflight(&matched_core, &mismatch, T + 500)
        .is_empty());
    let mut trip = preflight_empty.clone();
    trip.external_isolation.legacy_stop_loss_tripped = true;
    assert!(!coord
        .evaluate_preflight(&matched_core, &trip, T + 500)
        .is_empty());

    let dec_ok = coord
        .attempt_cutover_to_core(&matched_core, &preflight_empty, T + 500)
        .unwrap();
    assert_eq!(
        dec_ok,
        CutoverDecision::Promoted {
            new_owner: WriterOwner::TradingCore,
            new_epoch: 3
        }
    );
    core_gw.set_claimed_epoch(3);
    core_gw
        .place_order(&sample_place_req("core", Venue::Bulk))
        .unwrap();
    // Stale Legacy/1 STILL rejected!
    assert!(old
        .place_order(&sample_place_req("zombie2", Venue::Bulk))
        .is_err());

    // 4. Reopen after restart; blind/mismatched rollback refused, reconciled rollback advances to Legacy/4!
    drop(coord);
    let mut restart =
        CutoverCoordinator::open_file(&lease_db, WriterOwner::Legacy, T + 600).unwrap();
    assert_eq!(restart.current_lease().epoch, 3);

    // Sync sim_bulk to match recovered OMS (1.5) for clean reconciled rollback:
    sim_bulk.set_position("SOL", SignedQty::from_f64_lossy(1.5).unwrap());
    sim_bulk.set_time(T + 700);
    sim_lighter.set_time(T + 700);
    let rb_in = RollbackPreflightInput {
        core_new_risk_stopped: true,
        expected_current_epoch: 3,
        live_snapshots: vec![
            sim_bulk.query_account_snapshot().unwrap(),
            sim_lighter.query_account_snapshot().unwrap(),
        ],
        required_venues: vec![Venue::Bulk, Venue::Lighter],
        expected_venue_accounts: vec![
            (Venue::Bulk, "sim:bulk".into()),
            (Venue::Lighter, "sim:lighter".into()),
        ],
        external_isolation: ExternalHardIsolationProof {
            isolated_owner: WriterOwner::TradingCore,
            stopped_instance_ids: {
                let mut ids = vec!["core-inst-1".into()];
                if let Some(h) = restart.current_lease().holder_instance_id {
                    ids.push(h);
                }
                ids
            },
            process_stopped_and_restart_disabled: true,
            write_credentials_revoked_or_egress_blocked: true,
            revocation_receipt_id: "rev-core-2".into(),
            external_fencing_token: 2,
            legacy_stop_loss_checked: false,
            legacy_stop_loss_tripped: false,
        },
        max_snapshot_age_ms: 5_000,
    };

    let mut mismatch = rb_in.clone();
    mismatch.expected_venue_accounts[0].1 = "wrong".into();
    assert!(!restart
        .evaluate_rollback_preflight(&matched_core, &mismatch, T + 700)
        .is_empty());
    let mut staleproof = rb_in.clone();
    staleproof.external_isolation.external_fencing_token = 1;
    assert!(!restart
        .evaluate_rollback_preflight(&matched_core, &staleproof, T + 700)
        .is_empty());
    let rb = restart
        .attempt_rollback_to_legacy(&matched_core, &rb_in, "reconciled_rollback", T + 700)
        .unwrap();
    assert_eq!(
        rb,
        CutoverDecision::Promoted {
            new_owner: WriterOwner::Legacy,
            new_epoch: 4
        }
    );

    // 5. Post-rollback: Core/3 is IMMEDIATELY fenced; stale `stale` coordinator CANNOT ABA-regress epoch to 2!
    assert!(
        core_gw
            .place_order(&sample_place_req("postrollback", Venue::Bulk))
            .is_err(),
        "Core/3 MUST be rejected immediately after rollback to Legacy/4"
    );
    assert!(stale.legacy_release_lease(1, "aba", T + 800).is_err(),);
    let parent2 = &mut restart;
    assert_eq!(parent2.current_lease().external_fence_token, 2);
    assert_eq!(parent2.current_lease().holder_instance_id, None);

    // 6. P0 FIXED: Parent holds (Legacy, 4, "same-order") -> binds holder_instance_id exclusively!
    let hold = parent2
        .fence()
        .begin_write_for_order(WriterOwner::Legacy, 4, "same-order")
        .unwrap();
    assert_eq!(
        parent2.current_lease().holder_instance_id.as_deref(),
        Some(parent2.fence().instance_id())
    );
    // Duplicate same-order by the SAME instance while in-flight MUST be rejected!
    assert!(
        parent2
            .fence()
            .begin_write_for_order(WriterOwner::Legacy, 4, "same-order")
            .is_err(),
        "duplicate in-flight (owner, epoch, cid) MUST be rejected"
    );

    // Independent second OS process trying same (Legacy, 4) MUST BE REJECTED (exit 95, inflight stays 1)!
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "stale_and_suspended"])
        .env("M3_CHILD_CONTEST_SAME_EPOCH", &lease_db)
        .status()
        .unwrap();
    assert_eq!(
        status.code(),
        Some(95),
        "second OS process MUST be rejected from competing under same (Legacy, 4)"
    );
    assert_eq!(parent2.fence().inflight_write_count().unwrap(), 1);
    drop(hold);
    assert_eq!(parent2.fence().inflight_write_count().unwrap(), 0);

    // Even AFTER `hold` completes, duplicate `"same-order"` in same (Legacy, 4) MUST STILL be rejected!
    assert!(
        parent2
            .fence()
            .begin_write_for_order(WriterOwner::Legacy, 4, "same-order")
            .is_err(),
        "post-completion duplicate (owner, epoch, cid) MUST be rejected"
    );
    // And even AFTER `hold` drops, a second OS process STILL cannot hijack (Legacy, 4)!
    let status_after_drop = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "stale_and_suspended"])
        .env("M3_CHILD_CONTEST_SAME_EPOCH", &lease_db)
        .status()
        .unwrap();
    assert_eq!(
        status_after_drop.code(),
        Some(95),
        "holder_instance_id MUST remain exclusively bound for the entire epoch even after drop"
    );

    // 7. P1 FIXED: Separate fresh lease DB rolled back to Legacy/4 with external_fence_token == 2,
    //    where a real child OS process claims Legacy/4, inserts an in-flight write, and crashes!
    let lease_db_crash = dir.path().join("lease_crash_reconcile.db");
    let mut coord_c =
        CutoverCoordinator::open_file(&lease_db_crash, WriterOwner::Legacy, T).unwrap();
    coord_c
        .legacy_release_lease(1, "drain_for_crash_probe", T + 100)
        .unwrap();
    assert_eq!(
        coord_c
            .attempt_cutover_to_core(&matched_core, &preflight_empty, T + 500)
            .unwrap(),
        CutoverDecision::Promoted {
            new_owner: WriterOwner::TradingCore,
            new_epoch: 3
        }
    );
    assert_eq!(
        coord_c
            .attempt_rollback_to_legacy(&matched_core, &rb_in, "rollback_for_crash_probe", T + 700)
            .unwrap(),
        CutoverDecision::Promoted {
            new_owner: WriterOwner::Legacy,
            new_epoch: 4
        }
    );
    assert_eq!(coord_c.current_lease().external_fence_token, 2);

    // Child OS process claims unclaimed Legacy/4, records "crashed-order", and hard-exits(96):
    let crash_st = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "stale_and_suspended"])
        .env("M3_CHILD_CRASH_OWNER", &lease_db_crash)
        .status()
        .unwrap();
    assert_eq!(crash_st.code(), Some(96));

    let rows = coord_c.fence().list_inflight_writes().unwrap();
    assert_eq!(rows.len(), 1);
    let r = &rows[0];
    assert_eq!(r.client_order_id, "crashed-order");
    assert_eq!(r.lease_external_fence_token, 2);
    assert!(r.started_ms >= T + 700);

    // 7a. Stale external_fencing_token (1 <= 2) AND stale snapshot_ts_ms (T + 10 < started_ms) -> REJECTED!
    let stale_both = InflightWriteReconcileProof {
        write_id: r.write_id.clone(),
        instance_id: r.instance_id.clone(),
        owner: r.owner,
        epoch: r.epoch,
        client_order_id: r.client_order_id.clone(),
        started_ms: r.started_ms,
        isolation_proof: ExternalHardIsolationProof {
            isolated_owner: WriterOwner::Legacy,
            stopped_instance_ids: vec![r.instance_id.clone()],
            process_stopped_and_restart_disabled: true,
            write_credentials_revoked_or_egress_blocked: true,
            revocation_receipt_id: "rev-stale-1".into(),
            external_fencing_token: 1,
            legacy_stop_loss_checked: true,
            legacy_stop_loss_tripped: false,
        },
        order_outcome: ReconciledOrderOutcome::VerifiedNotFoundDualSource {
            snapshot_ts_ms: T + 10,
            query_evidence: "dual_source_clean_not_found".into(),
        },
        reason: "stale_token_and_stale_snapshot".into(),
    };
    assert!(
        coord_c
            .release_reconciled_inflight_write(&stale_both, r.started_ms + 50)
            .is_err(),
        "stale token (1 <= 2) and stale snapshot (T+10 < started_ms) MUST be rejected"
    );

    // 7b. Equal external_fencing_token (2 <= 2) with fresh snapshot -> REJECTED!
    let mut equal_token = stale_both.clone();
    equal_token.isolation_proof.external_fencing_token = 2;
    equal_token.order_outcome = ReconciledOrderOutcome::VerifiedNotFoundDualSource {
        snapshot_ts_ms: r.started_ms + 10,
        query_evidence: "dual_source_clean_not_found".into(),
    };
    assert!(
        coord_c
            .release_reconciled_inflight_write(&equal_token, r.started_ms + 50)
            .is_err(),
        "non-monotonic external_fencing_token (2 == persisted 2) MUST be rejected"
    );

    // 7c. Fresh monotonic token (3 > 2) but stale evidence predating started_ms -> REJECTED!
    let mut pre_order_evidence = equal_token.clone();
    pre_order_evidence.isolation_proof.external_fencing_token = 3;
    pre_order_evidence.order_outcome = ReconciledOrderOutcome::VerifiedNotFoundDualSource {
        snapshot_ts_ms: r.started_ms - 1,
        query_evidence: "stale_before_order".into(),
    };
    assert!(
        coord_c
            .release_reconciled_inflight_write(&pre_order_evidence, r.started_ms + 50)
            .is_err(),
        "evidence predating inflight.started_ms MUST be rejected"
    );

    // 7d. Fresh monotonic token (3 > 2) but wrong started_ms -> REJECTED!
    let mut wrong_started = equal_token.clone();
    wrong_started.isolation_proof.external_fencing_token = 3;
    wrong_started.started_ms = r.started_ms - 1;
    assert!(
        coord_c
            .release_reconciled_inflight_write(&wrong_started, r.started_ms + 50)
            .is_err(),
        "mismatched started_ms MUST be rejected"
    );

    // 7e. Evidence outside freshness window (`now_ms - snapshot_ts_ms > MAX_INFLIGHT_RECONCILE_EVIDENCE_AGE_MS`) -> REJECTED!
    let mut expired_evidence = equal_token.clone();
    expired_evidence.isolation_proof.external_fencing_token = 3;
    assert!(
        coord_c
            .release_reconciled_inflight_write(
                &expired_evidence,
                r.started_ms + 10 + MAX_INFLIGHT_RECONCILE_EVIDENCE_AGE_MS + 1
            )
            .is_err(),
        "evidence outside freshness window MUST be rejected"
    );

    // 7f. Valid fresh monotonic token (3 > 2) + exact started_ms + fresh snapshot within window -> SUCCEEDS & burns token to 3!
    let mut valid_proof = equal_token;
    valid_proof.isolation_proof.external_fencing_token = 3;
    assert!(coord_c
        .release_reconciled_inflight_write(&valid_proof, r.started_ms + 50)
        .unwrap());
    assert_eq!(coord_c.fence().inflight_write_count().unwrap(), 0);
    assert_eq!(coord_c.current_lease().external_fence_token, 3);
}
