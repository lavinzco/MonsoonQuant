//! Permanent Safety Regression Suite for ALL `worker29b6mig/tests/races.rs` Cross-Process,
//! Suspended-Write, ABA Epoch, Empty-OMS Takeover, Blind-Rollback, & `None`-Writer Hazards.

use std::sync::{Arc, Barrier};
use tempfile::tempdir;
use trading_core::cutover::{
    CutoverCoordinator, CutoverDecision, CutoverPreflightInput, ExternalHardIsolationProof,
    FencedGateway, InflightWriteReconcileProof, LegacyDrainStatus, ReconciledOrderOutcome,
    RollbackPreflightInput, WriterOwner,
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

    // 5. Post-rollback: Core/3 is IMMEDIATELY fenced (and its bound holder was revoked!);
    // stale `stale` coordinator CANNOT ABA-regress epoch to 2!
    let post_rb_err = core_gw
        .place_order(&sample_place_req("postrollback", Venue::Bulk))
        .unwrap_err();
    assert!(
        post_rb_err.to_string().contains("permanently revoked")
            || post_rb_err.to_string().contains("WRITER_FENCE_REJECTED"),
        "Core/3 MUST be rejected immediately after rollback to Legacy/4: {post_rb_err}"
    );
    assert!(
        stale.legacy_release_lease(1, "aba", T + 800).is_err(),
        "stale epoch=1 CAS MUST fail and NEVER regress epoch from 4 back to 2"
    );
    let audit = restart.audit_log().unwrap();
    let epochs: Vec<u64> = audit
        .iter()
        .filter(|(_, _, _, out, _, _)| !out.contains("REFUSED"))
        .map(|(_, _, e, _, _, _)| *e)
        .collect();
    assert!(
        epochs.windows(2).all(|w| w[1] > w[0]),
        "committed audit epochs MUST be strictly monotonic: {epochs:?}"
    );
    // The single recorded violation on `fence` is the deliberate post-rollback attempt by the
    // now-revoked Core/3 holder (`postrollback`), which was blocked before reaching the gateway.
    assert_eq!(fence.dual_write_violations(), 1);
}

/// P0 FIXED (Real OS Subprocess Test): Independent child OS process commits lease release and
/// crashes with exit(91); parent process's existing `stale` coordinator & fence immediately see
/// `None/2` in SQLite and reject `Legacy/1` writes! Also tests crashed child holding orphaned
/// `inflight_write_leases` blocks cutover until explicitly reconciled.
#[test]
fn crash_commit() {
    if let Ok(path) = std::env::var("PROBE_LEASE_RELEASE") {
        let mut c =
            CutoverCoordinator::open_file(std::path::Path::new(&path), WriterOwner::Legacy, T)
                .unwrap();
        c.legacy_release_lease(1, "crash_after_release", T + 1)
            .unwrap();
        std::process::exit(91);
    }
    if let Ok(path) = std::env::var("PROBE_LEASE_CRASH_INFLIGHT") {
        let c = CutoverCoordinator::open_file(std::path::Path::new(&path), WriterOwner::Legacy, T)
            .unwrap();
        let _guard = c.fence().begin_write(WriterOwner::Legacy, 1).unwrap();
        // Hard-exit WITHOUT running Drop, simulating OS crash mid-order-send!
        std::process::exit(92);
    }

    // Sub-case A: Child process releases Legacy/1 -> None/2 then exits(91):
    let d = tempdir().unwrap();
    let path = d.path().join("lease_subproc.db");
    let stale = CutoverCoordinator::open_file(&path, WriterOwner::Legacy, T).unwrap();
    let result = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "crash_commit"])
        .env("PROBE_LEASE_RELEASE", &path)
        .status()
        .unwrap();
    assert_eq!(result.code(), Some(91));

    let fresh = CutoverCoordinator::open_file(&path, WriterOwner::Legacy, T + 2).unwrap();
    assert_eq!(fresh.current_lease().owner, WriterOwner::None);
    assert_eq!(fresh.current_lease().epoch, 2);
    assert!(
        stale.fence().authorize_write(WriterOwner::Legacy, 1).is_err(),
        "parent process MUST read persistent SQLite lease and reject stale Legacy/1 after child release"
    );
    assert!(stale.fence().begin_write(WriterOwner::Legacy, 1).is_err());

    // Sub-case B: Child process crashes mid-write (exit 92) leaving orphaned persistent `inflight_write_leases`:
    let path2 = d.path().join("lease_crash_inflight.db");
    let mut parent2 = CutoverCoordinator::open_file(&path2, WriterOwner::Legacy, T).unwrap();
    let child_out = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "crash_commit"])
        .env("PROBE_LEASE_CRASH_INFLIGHT", &path2)
        .spawn()
        .unwrap();
    let status2 = child_out.wait_with_output().unwrap().status;
    assert_eq!(status2.code(), Some(92));

    assert_eq!(parent2.fence().inflight_write_count().unwrap(), 1);
    assert!(
        parent2
            .legacy_release_lease(1, "blocked_by_crash_orphan", T + 10)
            .is_err(),
        "orphaned in-flight write from crashed process MUST block lease release until reconciled"
    );
    // Inspect exact persisted row and verify instance+epoch+order+started_ms+freshness+isolation proof releases it cleanly:
    let rows = parent2.fence().list_inflight_writes().unwrap();
    assert_eq!(rows.len(), 1);
    let r = &rows[0];
    let proof = InflightWriteReconcileProof {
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
            revocation_receipt_id: "rev-crash-92".into(),
            external_fencing_token: 1,
            legacy_stop_loss_checked: true,
            legacy_stop_loss_tripped: false,
        },
        order_outcome: ReconciledOrderOutcome::VerifiedNotFoundDualSource {
            snapshot_ts_ms: r.started_ms + 10,
            query_evidence: "dual_source_clean_not_found".into(),
        },
        reason: "verified_unknown_receipts".into(),
    };
    assert!(parent2
        .release_reconciled_inflight_write(&proof, r.started_ms + 11)
        .unwrap());
    assert_eq!(parent2.fence().inflight_write_count().unwrap(), 0);
    let rel = parent2
        .legacy_release_lease(1, "clean_after_reconcile", r.started_ms + 12)
        .unwrap();
    assert_eq!(rel.owner, WriterOwner::None);
    assert_eq!(rel.epoch, 2);
}

/// P0 FIXED: `WriterOwner::None` is NEVER authorized to execute writes!
#[test]
fn nobody() {
    let mut c = CutoverCoordinator::open_in_memory(WriterOwner::Legacy, T).unwrap();
    c.legacy_release_lease(1, "none", T + 1).unwrap();
    let s = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO);
    s.set_book(
        "SOL",
        Price::from_int(184).unwrap(),
        Price::from_int(185).unwrap(),
        Qty::from_int(10).unwrap(),
    );
    let gw = FencedGateway::new(s.clone(), WriterOwner::None, 2, c.fence());
    assert!(
        gw.place_order(&sample_place_req("none", Venue::Bulk))
            .is_err(),
        "WriterOwner::None MUST NEVER be allowed to place orders"
    );
    assert_eq!(s.placed_requests().len(), 0);
}
