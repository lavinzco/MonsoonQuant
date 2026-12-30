//! Offline Cutover & Rollback Drill Tests Enforcing Cross-Process Single-Writer,
//! Real Recovered-OMS Verification (Both Directions), & Zero Dual-Write Invariants.

use smallvec::smallvec;
use std::sync::Arc;
use tempfile::tempdir;
use trading_core::cutover::{
    verify_handover_duplicate_event_idempotency, CutoverCoordinator, CutoverDecision,
    CutoverPreflightInput, ExternalHardIsolationProof, FencedGateway, HandoverOrderEntry,
    LegacyDrainStatus, RollbackPreflightInput, WriterOwner,
};
use trading_core::engine::{EngineConfig, TradingEngine};
use trading_core::fixed::{Bps, Price, Qty, Rate, SignedQty, Usd};
use trading_core::model::{
    AccountSnapshot, AssetCategory, BookLevel, BookSnapshot, CoreEvent, FeeStatus, FillRecord,
    FundingSettlement, FundingSnapshot, OrderRole, OrderStatus, OrderType, PlaceOrderRequest, Side,
    SnapshotOpenOrder, StrategyIntent, TrackedOrder, Venue, VenueGateway,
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
            id: "cutover_noop",
            version: "1.0.0",
            evidence_status: EvidenceStatus::ObservationOnly,
            edge_hypothesis: "cutover drill harness",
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

fn seed_recovered_core_db(
    core_db: &std::path::Path,
    long_qty: f64,
    short_qty: f64,
    resting_order: Option<(&str, &str, Venue, Side, f64)>,
    ts_ms: i64,
) {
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
    pair.long_qty = Qty::from_f64_lossy(long_qty).unwrap();
    pair.long_notional = Price::from_int(185).unwrap().mul_qty(pair.long_qty);
    pair.short_qty = Qty::from_f64_lossy(short_qty).unwrap();
    pair.short_notional = Price::from_int(185).unwrap().mul_qty(pair.short_qty);
    pair.state = if long_qty > 0.0 || short_qty > 0.0 {
        PairState::PairedActive
    } else {
        PairState::Flat
    };

    let mut ord_holder = resting_order.map(|(cid, oid, v, side, qty)| {
        let mut o = TrackedOrder::new_pending(
            cid.into(),
            pair.pair_id.clone(),
            v,
            "SOL".into(),
            side,
            OrderType::Alo,
            OrderRole::EntryMaker,
            false,
            Price::from_f64_lossy(184.98).unwrap(),
            Qty::from_f64_lossy(qty).unwrap(),
            ts_ms,
        )
        .unwrap();
        o.exchange_order_id = Some(oid.into());
        o.status = OrderStatus::Resting;
        o
    });

    let wm_bulk = VenueWatermark {
        environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
        account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
        venue: Venue::Bulk,
        cursor: Some("wm-b-1".into()),
        last_settle_ts_ms: ts_ms,
        updated_ms: ts_ms,
    };
    let wm_lighter = VenueWatermark {
        environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
        account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
        venue: Venue::Lighter,
        cursor: Some("wm-l-1".into()),
        last_settle_ts_ms: ts_ms,
        updated_ms: ts_ms,
    };

    let mut batch = AtomicWriteBatch::default();
    if long_qty > 0.0 || short_qty > 0.0 || ord_holder.is_some() {
        batch.positions.push(&pair);
    }
    if let Some(ref mut o) = ord_holder {
        batch.orders.push(o);
    }
    batch.watermark = Some(&wm_bulk);
    storage.commit_batch(&batch).unwrap();

    let wm_batch = AtomicWriteBatch {
        watermark: Some(&wm_lighter),
        ..Default::default()
    };
    storage.commit_batch(&wm_batch).unwrap();
}

fn legacy_iso_proof(token: u64) -> ExternalHardIsolationProof {
    ExternalHardIsolationProof {
        isolated_owner: WriterOwner::Legacy,
        stopped_instance_ids: vec!["legacy-rust-inst-1".into()],
        process_stopped_and_restart_disabled: true,
        write_credentials_revoked_or_egress_blocked: true,
        revocation_receipt_id: format!("rev-legacy-{token}"),
        external_fencing_token: token,
        legacy_stop_loss_checked: true,
        legacy_stop_loss_tripped: false,
    }
}

fn core_iso_proof(token: u64) -> ExternalHardIsolationProof {
    ExternalHardIsolationProof {
        isolated_owner: WriterOwner::TradingCore,
        stopped_instance_ids: vec!["core-rust-inst-1".into()],
        process_stopped_and_restart_disabled: true,
        write_credentials_revoked_or_egress_blocked: true,
        revocation_receipt_id: format!("rev-core-{token}"),
        external_fencing_token: token,
        legacy_stop_loss_checked: false,
        legacy_stop_loss_tripped: false,
    }
}

#[test]
fn cutover_drill_01_refuses_while_legacy_active_and_fences_core_zero_dual_writes() {
    let dir = tempdir().unwrap();
    let lease_db = dir.path().join("lease.db");
    let core_db = dir.path().join("core_01.db");
    let mut coord = CutoverCoordinator::open_file(&lease_db, WriterOwner::Legacy, T).unwrap();
    let fence = coord.fence();

    let sim_bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    sim_bulk.set_time(T);
    sim_bulk.set_book(
        "SOL",
        Price::from_f64_lossy(184.98).unwrap(),
        Price::from_f64_lossy(185.02).unwrap(),
        Qty::from_int(100).unwrap(),
    );

    let legacy_gw = FencedGateway::new(sim_bulk.clone(), WriterOwner::Legacy, 1, fence.clone());
    let core_gw = FencedGateway::new(sim_bulk.clone(), WriterOwner::TradingCore, 1, fence.clone());

    assert!(legacy_gw
        .place_order(&sample_place_req("leg-1", Venue::Bulk))
        .is_ok());
    assert!(core_gw
        .place_order(&sample_place_req("core-unauth", Venue::Bulk))
        .is_err());
    assert_eq!(fence.dual_write_violations(), 0);
    assert_eq!(fence.fenced_writes_rejected(), 1);

    seed_recovered_core_db(&core_db, 0.5, 0.0, None, T);
    let mut core_engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_file(&core_db).unwrap(),
        Box::new(NoopStrategy),
        T,
    )
    .unwrap();
    core_engine.register_gateway(Arc::new(sim_bulk.clone())).unwrap();

    let snap = sim_bulk.query_account_snapshot().unwrap();
    let input = CutoverPreflightInput {
        legacy_drain: LegacyDrainStatus {
            drain_mode_enabled: false,
            new_risk_stopped: false,
            active_writer_released: false,
            last_legacy_epoch: 1,
        },
        expected_positions: vec![(
            Venue::Bulk,
            "SOL".into(),
            SignedQty::from_f64_lossy(0.5).unwrap(),
        )],
        handover_orders: vec![],
        live_snapshots: vec![snap],
        required_venues: vec![Venue::Bulk],
        expected_venue_accounts: vec![(Venue::Bulk, "sim:bulk".into())],
        external_isolation: legacy_iso_proof(1),
        max_snapshot_age_ms: 5_000,
    };
    let decision = coord
        .attempt_cutover_to_core(&core_engine, &input, T + 100)
        .unwrap();
    match decision {
        CutoverDecision::Refused { reasons } => {
            assert!(reasons
                .iter()
                .any(|r| r.contains("legacy_not_in_drain_mode")));
            assert!(reasons
                .iter()
                .any(|r| r.contains("legacy_still_allowing_new_risk")));
            assert!(reasons
                .iter()
                .any(|r| r.contains("legacy_writer_lease_still_active")));
        }
        CutoverDecision::Promoted { .. } => panic!("cutover MUST refuse while legacy is active"),
    }
    assert_eq!(coord.current_lease().owner, WriterOwner::Legacy);
    assert_eq!(fence.dual_write_violations(), 0);
}

#[test]
fn cutover_drill_02_clean_handover_duplicate_idempotency_crash_recovery_and_reconciled_rollback() {
    let dir = tempdir().unwrap();
    let lease_db = dir.path().join("lease_clean.db");
    let core_db = dir.path().join("core_handover.db");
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

    // Step 1: Legacy enters drain/read-only and releases its lease (Legacy/1 -> None/2):
    let released = coord
        .legacy_release_lease(1, "legacy_entered_drain_read_only", T + 400)
        .unwrap();
    assert_eq!(released.owner, WriterOwner::None);
    assert_eq!(released.epoch, 2);
    assert!(legacy_gw
        .place_order(&sample_place_req("stale-leg", Venue::Bulk))
        .is_err());

    // Step 2: Recover REAL SQLite-backed Core OMS holding matching +1/-1 SOL positions + watermarks!
    seed_recovered_core_db(&core_db, 1.0, 1.0, None, T + 500);
    let mut core_engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_file(&core_db).unwrap(),
        Box::new(NoopStrategy),
        T + 500,
    )
    .unwrap();
    core_engine.register_gateway(Arc::new(sim_bulk.clone())).unwrap();
    core_engine.register_gateway(Arc::new(sim_lighter.clone())).unwrap();

    let snap_b = sim_bulk.query_account_snapshot().unwrap();
    let snap_l = sim_lighter.query_account_snapshot().unwrap();
    let preflight = CutoverPreflightInput {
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
                SignedQty::from_f64_lossy(1.0).unwrap(),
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
        external_isolation: legacy_iso_proof(1),
        max_snapshot_age_ms: 5_000,
    };

    // Step 3: Promote TradingCore (None/2 -> TradingCore/3):
    let decision = coord
        .attempt_cutover_to_core(&core_engine, &preflight, T + 500)
        .unwrap();
    assert_eq!(
        decision,
        CutoverDecision::Promoted {
            new_owner: WriterOwner::TradingCore,
            new_epoch: 3
        }
    );
    core_gw.set_claimed_epoch(3);
    assert!(core_gw
        .place_order(&sample_place_req("core-ep3", Venue::Bulk))
        .is_ok());
    assert!(legacy_gw
        .place_order(&sample_place_req("leg-stale-ep1", Venue::Bulk))
        .is_err());
    assert_eq!(fence.dual_write_violations(), 0);

    // Step 4: Duplicate event replay across handover window MUST be strictly idempotent!
    let handover_events = vec![
        CoreEvent::Funding(FundingSnapshot {
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            category: AssetCategory::Crypto,
            rate_1h: Rate::ZERO,
            mark_px: Price::from_int(185).unwrap(),
            index_px: Price::from_int(185).unwrap(),
            tick_size: Price::from_f64_lossy(0.01).unwrap(),
            step_size: Qty::from_f64_lossy(0.1).unwrap(),
            min_qty: Qty::from_f64_lossy(0.1).unwrap(),
            min_notional: Usd::from_dollars(10),
            recv_ms: T + 600,
            seq: 10,
        }),
        CoreEvent::Book(BookSnapshot {
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            bids: smallvec![BookLevel {
                price: Price::from_f64_lossy(184.98).unwrap(),
                qty: Qty::from_int(50).unwrap()
            }],
            asks: smallvec![BookLevel {
                price: Price::from_f64_lossy(185.02).unwrap(),
                qty: Qty::from_int(50).unwrap()
            }],
            recv_ms: T + 600,
            seq: 10,
        }),
        CoreEvent::TradeFill(FillRecord {
            environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
            account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
            venue: Venue::Bulk,
            fill_id: "handover-dup-fill-1".into(),
            client_order_id: Some("legacy-cid-9".into()),
            exchange_order_id: Some("legacy-oid-9".into()),
            pair_id: Some("SOL:bulk:lighter".into()),
            symbol: "SOL".into(),
            side: Side::Buy,
            qty: Qty::from_int(1).unwrap(),
            price: Price::from_int(185).unwrap(),
            fee_status: FeeStatus::Reported(Usd::from_cents(18)),
            settle_ts_ms: T + 601,
            backfill_ts_ms: T + 601,
        }),
        CoreEvent::FundingSettlement(FundingSettlement {
            environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
            account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
            venue: Venue::Lighter,
            settlement_id: "handover-dup-fs-1".into(),
            pair_id: None,
            symbol: "SOL".into(),
            amount_usd: Usd::from_cents(95),
            settle_ts_ms: T + 602,
        }),
    ];
    verify_handover_duplicate_event_idempotency(&mut core_engine, &handover_events).unwrap();
    assert_eq!(core_engine.ledger.fill_count(), 1);
    assert_eq!(core_engine.ledger.total_fees(), Usd::from_cents(18));
    assert_eq!(core_engine.ledger.total_funding(), Usd::from_cents(95));

    // Step 5: Simulate coordinator crash & reopen from SQLite WAL -> lease `(TradingCore, epoch=3)` persists!
    drop(coord);
    let mut coord_reopened =
        CutoverCoordinator::open_file(&lease_db, WriterOwner::None, T + 700).unwrap();
    assert_eq!(
        coord_reopened.current_lease().owner,
        WriterOwner::TradingCore
    );
    assert_eq!(coord_reopened.current_lease().epoch, 3);

    // Step 6: Reconciled Lossless Rollback to Legacy (verifying real recovered OMS vs snapshots!):
    // Restore sim_bulk position back to +1.0 matching recovered OMS (core-ep3 added +0.5 above)
    sim_bulk.set_position("SOL", SignedQty::from_f64_lossy(1.0).unwrap());
    sim_bulk.set_time(T + 800);
    sim_lighter.set_time(T + 800);
    let snap_b2 = sim_bulk.query_account_snapshot().unwrap();
    let snap_l2 = sim_lighter.query_account_snapshot().unwrap();
    let rb_input = RollbackPreflightInput {
        core_new_risk_stopped: true,
        expected_current_epoch: 3,
        live_snapshots: vec![snap_b2, snap_l2],
        required_venues: vec![Venue::Bulk, Venue::Lighter],
        expected_venue_accounts: vec![
            (Venue::Bulk, "sim:bulk".into()),
            (Venue::Lighter, "sim:lighter".into()),
        ],
        external_isolation: {
            let mut iso = core_iso_proof(2);
            if let Some(h) = coord_reopened.current_lease().holder_instance_id {
                iso.stopped_instance_ids.push(h);
            }
            iso
        },
        max_snapshot_age_ms: 5_000,
    };

    let fence2 = coord_reopened.fence();
    let core_gw2 = FencedGateway::new(
        sim_bulk.clone(),
        WriterOwner::TradingCore,
        3,
        fence2.clone(),
    );
    let legacy_gw2 = FencedGateway::new(sim_bulk.clone(), WriterOwner::Legacy, 1, fence2.clone());

    let rb_dec = coord_reopened
        .attempt_rollback_to_legacy(&core_engine, &rb_input, "drill_lossless_rollback", T + 800)
        .unwrap();
    assert_eq!(
        rb_dec,
        CutoverDecision::Promoted {
            new_owner: WriterOwner::Legacy,
            new_epoch: 4
        }
    );

    // Core epoch 3 is IMMEDIATELY fenced (even across connections!); Legacy epoch 4 resumes cleanly!
    assert!(core_gw
        .place_order(&sample_place_req("core-orig-gw-post-rb", Venue::Bulk))
        .is_err());
    assert!(core_gw2
        .place_order(&sample_place_req("core-post-rb", Venue::Bulk))
        .is_err());
    legacy_gw2.set_claimed_epoch(4);
    assert!(legacy_gw2
        .place_order(&sample_place_req("leg-ep4", Venue::Bulk))
        .is_ok());
    assert_eq!(fence2.dual_write_violations(), 0);
    assert!(coord_reopened.audit_log().unwrap().len() >= 3);
}

#[test]
fn cutover_drill_03_fail_closed_on_empty_oms_mismatch_dangling_order_uncertain_order_and_db_fault()
{
    let dir = tempdir().unwrap();
    let lease_db = dir.path().join("lease_fail.db");
    let core_db_clean = dir.path().join("core_clean.db");
    let mut coord = CutoverCoordinator::open_file(&lease_db, WriterOwner::Legacy, T).unwrap();
    coord.legacy_release_lease(1, "drain", T + 10).unwrap();

    // Case A: Empty OMS trying to take over non-empty exchange account + dangling order + uncertain order
    // + missing cross-process fence -> ALL caught & refused!
    let empty_core = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_in_memory().unwrap(),
        Box::new(NoopStrategy),
        T + 20,
    )
    .unwrap();

    let bad_input = CutoverPreflightInput {
        legacy_drain: LegacyDrainStatus {
            drain_mode_enabled: true,
            new_risk_stopped: true,
            active_writer_released: true,
            last_legacy_epoch: 1,
        },
        expected_positions: vec![(
            Venue::Bulk,
            "SOL".into(),
            SignedQty::from_f64_lossy(1.0).unwrap(),
        )],
        handover_orders: vec![HandoverOrderEntry {
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            client_order_id: "unknown-cid".into(),
            exchange_order_id: None,
            status: OrderStatus::Unknown,
            remaining_qty: Qty::from_f64_lossy(0.5).unwrap(),
        }],
        live_snapshots: vec![AccountSnapshot {
            venue: Venue::Bulk,
            account_id: Some("sim:bulk".into()),
            positions: vec![("SOL".into(), SignedQty::from_f64_lossy(1.5).unwrap())],
            open_orders: vec![SnapshotOpenOrder {
                exchange_order_id: "foreign-oid-99".into(),
                client_order_id: None,
                symbol: "SOL".into(),
                side: Side::Buy,
                remaining_qty: Qty::from_f64_lossy(0.2).unwrap(),
            }],
            equity_usd: Some(Usd::from_dollars(10_000)),
            available_margin_usd: Some(Usd::from_dollars(8_000)),
            ts_ms: T + 20,
        }],
        required_venues: vec![Venue::Bulk],
        expected_venue_accounts: vec![(Venue::Bulk, "sim:bulk".into())],
        external_isolation: ExternalHardIsolationProof {
            isolated_owner: WriterOwner::Legacy,
            stopped_instance_ids: vec![],
            process_stopped_and_restart_disabled: false,
            write_credentials_revoked_or_egress_blocked: false,
            revocation_receipt_id: String::new(),
            external_fencing_token: 0,
            legacy_stop_loss_checked: false,
            legacy_stop_loss_tripped: false,
        },
        max_snapshot_age_ms: 5_000,
    };
    let dec_a = coord
        .attempt_cutover_to_core(&empty_core, &bad_input, T + 25)
        .unwrap();
    match dec_a {
        CutoverDecision::Refused { reasons } => {
            assert!(reasons
                .iter()
                .any(|r| r.contains("external_isolation_process_not_stopped_or_restart_enabled")));
            assert!(reasons
                .iter()
                .any(|r| r
                    .contains("external_isolation_write_credentials_not_revoked_or_egress_open")));
            assert!(reasons
                .iter()
                .any(|r| r.contains("recovered_oms_position_mismatch")));
            assert!(reasons
                .iter()
                .any(|r| r.contains("uncertain_handover_order")));
            assert!(reasons
                .iter()
                .any(|r| r.contains("dangling_untracked_open_order")));
            assert!(reasons
                .iter()
                .any(|r| r.contains("missing_or_unready_gateway_for_venue")));
            assert!(reasons
                .iter()
                .any(|r| r.contains("missing_fill_watermark_for_venue")));
        }
        CutoverDecision::Promoted { .. } => {
            panic!("MUST refuse on empty OMS / mismatch / dangling / unknown / missing fence")
        }
    }
    assert_eq!(coord.current_lease().owner, WriterOwner::None);

    // Case B: Fully matching recovered OMS + snapshots + watermarks EXCEPT injected SQLite DB commit failure
    seed_recovered_core_db(
        &core_db_clean,
        1.0,
        0.0,
        Some(("known-cid", "known-oid", Venue::Bulk, Side::Buy, 0.2)),
        T + 30,
    );
    let mut clean_core = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_file(&core_db_clean).unwrap(),
        Box::new(NoopStrategy),
        T + 30,
    )
    .unwrap();
    let sim_bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    let sim_lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    sim_lighter.set_time(T + 30);
    clean_core.register_gateway(Arc::new(sim_bulk)).unwrap();
    clean_core.register_gateway(Arc::new(sim_lighter.clone())).unwrap();

    let clean_snap = AccountSnapshot {
        venue: Venue::Bulk,
        account_id: Some("sim:bulk".into()),
        positions: vec![("SOL".into(), SignedQty::from_f64_lossy(1.0).unwrap())],
        open_orders: vec![SnapshotOpenOrder {
            exchange_order_id: "known-oid".into(),
            client_order_id: Some("known-cid".into()),
            symbol: "SOL".into(),
            side: Side::Buy,
            remaining_qty: Qty::from_f64_lossy(0.2).unwrap(),
        }],
        equity_usd: Some(Usd::from_dollars(10_000)),
        available_margin_usd: Some(Usd::from_dollars(8_000)),
        ts_ms: T + 30,
    };
    let clean_snap_lighter = sim_lighter.query_account_snapshot().unwrap();
    let clean_input = CutoverPreflightInput {
        legacy_drain: LegacyDrainStatus {
            drain_mode_enabled: true,
            new_risk_stopped: true,
            active_writer_released: true,
            last_legacy_epoch: 1,
        },
        expected_positions: vec![(
            Venue::Bulk,
            "SOL".into(),
            SignedQty::from_f64_lossy(1.0).unwrap(),
        )],
        handover_orders: vec![HandoverOrderEntry {
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            client_order_id: "known-cid".into(),
            exchange_order_id: Some("known-oid".into()),
            status: OrderStatus::Resting,
            remaining_qty: Qty::from_f64_lossy(0.2).unwrap(),
        }],
        live_snapshots: vec![clean_snap.clone(), clean_snap_lighter.clone()],
        required_venues: vec![Venue::Bulk, Venue::Lighter],
        expected_venue_accounts: vec![
            (Venue::Bulk, "sim:bulk".into()),
            (Venue::Lighter, "sim:lighter".into()),
        ],
        external_isolation: legacy_iso_proof(1),
        max_snapshot_age_ms: 5_000,
    };

    coord.fault_hook().fail_next(1);
    let dec_b = coord
        .attempt_cutover_to_core(&clean_core, &clean_input, T + 35)
        .unwrap();
    assert!(matches!(
        dec_b,
        CutoverDecision::Refused { ref reasons } if reasons.iter().any(|r| r.contains("db_commit_failed"))
    ));
    assert_eq!(coord.current_lease().owner, WriterOwner::None);

    // After DB fault clears, reconciled rollback to Legacy succeeds cleanly!
    let rb_input = RollbackPreflightInput {
        core_new_risk_stopped: true,
        expected_current_epoch: 2,
        live_snapshots: vec![clean_snap, clean_snap_lighter],
        required_venues: vec![Venue::Bulk, Venue::Lighter],
        expected_venue_accounts: vec![
            (Venue::Bulk, "sim:bulk".into()),
            (Venue::Lighter, "sim:lighter".into()),
        ],
        external_isolation: {
            let mut iso = core_iso_proof(2);
            if let Some(h) = coord.current_lease().holder_instance_id {
                iso.stopped_instance_ids.push(h);
            }
            iso
        },
        max_snapshot_age_ms: 5_000,
    };
    let rb = coord
        .attempt_rollback_to_legacy(
            &clean_core,
            &rb_input,
            "aborted_cutover_return_to_legacy",
            T + 40,
        )
        .unwrap();
    assert_eq!(
        rb,
        CutoverDecision::Promoted {
            new_owner: WriterOwner::Legacy,
            new_epoch: 3
        }
    );
    assert_eq!(coord.fence().dual_write_violations(), 0);
}
