//! Phase 6 End-to-End Acceptance Tests:
//! 1. DB-copy legacy migration drill with per-account audit (positions, open orders, cost basis,
//!    fill/funding cursors, pending unattributed records, stop-loss checkpoint) + restart &
//!    end-to-end funding voucher -> account -> strategy allocation -> dual-leg traceability.
//! 2. Single-writer cutover (`Legacy -> TradingCore`) with backup preservation + post-cutover
//!    new fill/funding backfill & reconciled rollback (forbidding blind old-snapshot overwrite).
//! 3. Pre-cutover mainnet readiness gate (online version, explicit non-default account scope,
//!    operator policy, daemon auto-restart disabled, dual-switch mainnet auth, zero discrepancies).

use rusqlite::{params, Connection};
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use tempfile::tempdir;
use trading_core::cutover::{
    CutoverBackupBinding, CutoverCoordinator, CutoverDecision, CutoverPreflightInput,
    ExternalHardIsolationProof, FencedGateway, HandoverOrderEntry, LegacyDrainStatus,
    RollbackPreflightInput, WriterOwner,
};
use trading_core::cutover_migration::{
    attempt_reconciled_rollback_to_legacy, drill_import_legacy_copy,
    promote_mainnet_core_with_readiness, verify_mainnet_cutover_readiness,
    verify_post_cutover_rollback_safety, LegacyMigrationDrillRequest, MainnetCutoverReadinessInput,
    RollbackSafetyInput,
};
use trading_core::engine::{EngineConfig, TradingEngine};
use trading_core::fixed::{Bps, Price, Qty, SignedQty, Usd};
use trading_core::model::{
    AccountDiscrepancy, AccountKey, AccountReconcileReport, BalanceBasis, BalanceReconcileScope,
    BalanceReconcileStatus, CoreEvent, FeeStatus, FillRecord, FundingSettlement, OrderRole,
    OrderStatus, OrderType, PlaceOrderRequest, Side, StrategyIntent, Venue, VenueGateway,
};
use trading_core::path_guard::sha256_hex;
use trading_core::sim::SimExchange;
use trading_core::storage::Storage;
use trading_core::strategies::{EvidenceStatus, Strategy, StrategyContext, StrategyMetadata};
use trading_core::venue_write::{MainnetWriteAuthorization, MAINNET_WRITE_CONFIRMATION_TOKEN};

const T0: i64 = 1_730_000_000_000;
const LEGACY_SCHEMA_SQL: &str = include_str!("../src/bin/offline_cutover/schema.sql");

struct DrillObserver;
impl Strategy for DrillObserver {
    fn metadata(&self) -> StrategyMetadata {
        StrategyMetadata {
            id: "funding_arb_5ex",
            version: "1.0.0",
            evidence_status: EvidenceStatus::ObservationOnly,
            edge_hypothesis: "phase6 cutover acceptance",
            min_live_trades_required: 50,
            evidence_bundle: None,
        }
    }
    fn on_tick(&mut self, _ctx: &StrategyContext<'_>, _out: &mut Vec<StrategyIntent>) {}
}

fn seed_rich_legacy_db(dir: &Path, tripped_stop: bool) -> (std::path::PathBuf, std::path::PathBuf) {
    let legacy_db = dir.join("legacy_prod_copy.db");
    let stop_json = dir.join("legacy_stop_loss.json");

    let conn = Connection::open(&legacy_db).unwrap();
    conn.execute_batch(LEGACY_SCHEMA_SQL).unwrap();
    conn.execute_batch(
        "INSERT INTO engine_meta VALUES ('ledger_identity','acct-bulk-main'),('realized_pnl_usd','12.5');
         INSERT INTO positions VALUES (
            'SOL:bulk:lighter','SOL:bulk:lighter','SOL','bulk','lighter',
            'PairedActive', 2.0, 2.0, 180.0, 181.0, 10.0, -0.7, '{}', 1730000000000
         );",
    )
    .unwrap();

    // 1 historical filled order + 1 active resting maker order
    conn.execute(
        "INSERT INTO orders VALUES ('cid-open-b','oid-open-b','bulk','SOL','buy','Alo',180.0,2.0,'Filled',2.0,180.0,0.2,'reported',NULL,?1)",
        params![T0 - 5_000],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO tracked_orders VALUES ('cid-open-b','SOL:bulk:lighter','bulk','Filled','{}',?1)",
        params![T0 - 5_000],
    )
    .unwrap();

    conn.execute(
        "INSERT INTO orders VALUES ('cid-rest-b','oid-rest-b','bulk','SOL','buy','Alo',179.5,1.0,'Resting',0.0,0.0,0.0,'confirmed_zero',NULL,?1)",
        params![T0 - 1_000],
    )
    .unwrap();
    let resting_payload = serde_json::json!({
        "client_order_id": "cid-rest-b",
        "exchange_order_id": "oid-rest-b",
        "pair_id": "SOL:bulk:lighter",
        "venue": "bulk",
        "symbol": "SOL",
        "side": "buy",
        "order_type": "alo",
        "role": "entry_maker",
        "status": "resting",
        "price": 179.5,
        "qty": 1.0,
        "cum_filled_qty": 0.0,
        "reduce_only": false,
        "strategy_owned": true,
        "cancel_requested": false,
        "cancel_attempts": 0
    });
    conn.execute(
        "INSERT INTO tracked_orders VALUES ('cid-rest-b','SOL:bulk:lighter','bulk','Resting',?1,?2)",
        params![resting_payload.to_string(), T0 - 1_000],
    )
    .unwrap();

    // 1 attributed fill + 1 unattributed historical fill (unknown order_id -> pending unattributed queue!)
    conn.execute(
        "INSERT INTO execution_fills VALUES ('bulk','fill-attr-1','SOL','oid-open-b','buy',2.0,180.0,0.2,'reported',?1,?1)",
        params![T0 - 5_000],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO execution_fills VALUES ('lighter','fill-orphan-99','SOL','oid-unknown-legacy','sell',0.5,181.0,0.1,'reported',?1,?1)",
        params![T0 - 4_000],
    )
    .unwrap();

    // 1 attributed funding settlement ($10) + 1 unattributed funding settlement ($3)
    conn.execute(
        "INSERT INTO funding_settlements VALUES ('settle-sol-10','SOL:bulk:lighter','bulk','SOL',10.0,?1,?1)",
        params![T0 - 2_000],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO funding_settlements VALUES ('settle-orphan-3','UNKNOWN_PAIR','lighter','SOL',3.0,?1,?1)",
        params![T0 - 1_500],
    )
    .unwrap();

    // 1 historical informational risk event
    conn.execute(
        "INSERT INTO risk_events (ts_ms, event_type, detail) VALUES (?1, 'INFO_BOOT', 'legacy started')",
        params![T0 - 10_000],
    )
    .unwrap();
    drop(conn);

    let stop_payload = if tripped_stop {
        serde_json::json!({
            "tripped": true,
            "trip_reason": "daily_drawdown_exceeded",
            "tripped_at_secs": (T0 / 1000),
            "last_ts_secs": (T0 / 1000),
            "samples": [
                {"ts_secs": (T0 / 1000) - 60, "equity_usd": 10000.0},
                {"ts_secs": (T0 / 1000), "equity_usd": 9200.0}
            ]
        })
    } else {
        serde_json::json!({
            "tripped": false,
            "last_ts_secs": (T0 / 1000),
            "samples": [
                {"ts_secs": (T0 / 1000) - 60, "equity_usd": 10000.0},
                {"ts_secs": (T0 / 1000), "equity_usd": 10012.5}
            ]
        })
    };
    fs::write(&stop_json, stop_payload.to_string()).unwrap();
    (legacy_db, stop_json)
}

#[test]
fn phase6_01_db_copy_migration_drill_per_account_audit_and_full_traceability() {
    let dir = tempdir().unwrap();
    let (legacy_db, stop_json) = seed_rich_legacy_db(dir.path(), false);
    let orig_db_hash = sha256_hex(&fs::read(&legacy_db).unwrap());

    let mut venue_accounts = BTreeMap::new();
    venue_accounts.insert(Venue::Bulk, "acct-bulk-main".to_string());
    venue_accounts.insert(Venue::Lighter, "acct-lighter-main".to_string());

    let work_dir = dir.path().join("drill_work");
    let report = drill_import_legacy_copy(&LegacyMigrationDrillRequest {
        legacy_db_path: legacy_db.clone(),
        legacy_stop_loss_path: stop_json.clone(),
        work_dir: work_dir.clone(),
        environment: "mainnet_live".into(),
        strategy_instance_id: "funding_arb_5ex".into(),
        run_id: "run-cutover-1".into(),
        venue_accounts,
        cutover_ts_ms: T0,
    })
    .unwrap();

    // 1. Original legacy DB was NEVER modified; backup manifest matches exact SHA-256
    assert_eq!(sha256_hex(&fs::read(&legacy_db).unwrap()), orig_db_hash);
    assert_eq!(report.backup_manifest.legacy_db_sha256, orig_db_hash);
    assert!(work_dir.join("cutover_backup_manifest.json").exists());
    assert!(!report.new_risk_blocked, "blocking: {:?}", report.blocking_reasons);
    assert!(!report.stop_loss_tripped);
    assert!(!report.stop_loss_latched);
    assert_eq!(report.pending_risk_events_count, 1);

    // 2. Per-account audit checks positions, cost basis, open orders, cursors, pending unattributed
    assert_eq!(report.per_account_audits.len(), 2);
    let bulk_audit = report
        .per_account_audits
        .iter()
        .find(|a| a.account_key.venue == Venue::Bulk)
        .unwrap();
    assert_eq!(bulk_audit.account_key.account_id, "acct-bulk-main");
    assert_eq!(bulk_audit.position_legs_count, 1);
    assert_eq!(bulk_audit.total_long_qty_raw, Qty::from_int(2).unwrap().raw());
    assert_eq!(
        bulk_audit.total_long_notional_raw,
        Usd::from_dollars(360).raw()
    );
    assert_eq!(bulk_audit.open_order_count, 1);
    assert_eq!(bulk_audit.imported_fills_count, 1);
    assert_eq!(bulk_audit.imported_funding_count, 1);
    assert_eq!(bulk_audit.fill_cursor_ts_ms, T0 - 5_000);
    assert_eq!(bulk_audit.funding_cursor_ts_ms, T0 - 2_000);
    assert_eq!(bulk_audit.pending_unattributed_count, 0);

    let lighter_audit = report
        .per_account_audits
        .iter()
        .find(|a| a.account_key.venue == Venue::Lighter)
        .unwrap();
    assert_eq!(lighter_audit.account_key.account_id, "acct-lighter-main");
    assert_eq!(lighter_audit.total_short_qty_raw, Qty::from_int(2).unwrap().raw());
    assert_eq!(
        lighter_audit.total_short_notional_raw,
        Usd::from_dollars(362).raw()
    );
    // Orphan fill + orphan funding preserved as pending unattributed records (never silently dropped!)
    assert_eq!(lighter_audit.pending_unattributed_count, 2);

    // 3. Recover TradingEngine from migrated_core.db and verify Completion Standard:
    //    Any funding settlement traces to raw voucher -> AccountKey -> Strategy Allocation -> Dual-Leg Pair!
    let mut engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_file(&report.backup_manifest.migrated_core_db_path).unwrap(),
        Box::new(DrillObserver),
        T0 + 100,
    )
    .unwrap();
    assert_eq!(engine.oms.active_orders().len(), 1);
    assert_eq!(engine.oms.positions().len(), 1);
    let loaded = engine.oms.storage().load_all().unwrap();
    assert_eq!(loaded.funding_allocations.len(), 2);
    for alloc in &loaded.funding_allocations {
        assert!(
            alloc.conserves_exact_amount(),
            "strategy allocations + unattributed MUST equal raw funding voucher"
        );
        assert!(!alloc.raw_voucher_json.is_empty());
        if alloc.settlement_id == "settle-sol-10" {
            assert_eq!(
                alloc.account_key(),
                AccountKey::normalized("mainnet_live", Venue::Bulk, "acct-bulk-main")
            );
            assert_eq!(alloc.allocations.len(), 1);
            let e = &alloc.allocations[0];
            assert_eq!(e.strategy_instance_id, "funding_arb_5ex");
            let pair = engine.oms.position(&e.pair_id).expect("pair exists");
            assert_eq!(pair.long_venue, Venue::Bulk);
            assert_eq!(pair.short_venue, Venue::Lighter);
            assert_eq!(pair.long_leg_id, e.leg_id);
        }
    }

    // 4. Restart recovery + duplicate fill/funding replay MUST NOT create duplicate orders or postings!
    let fills_before = engine.ledger.fill_count();
    let funding_before = engine.ledger.total_funding();
    engine
        .on_event(CoreEvent::FundingSettlement(FundingSettlement {
            environment: "mainnet_live".into(),
            account_id: "acct-bulk-main".into(),
            venue: Venue::Bulk,
            settlement_id: "settle-sol-10".into(),
            pair_id: Some("SOL:bulk:lighter".into()),
            symbol: "SOL".into(),
            amount_usd: Usd::from_dollars(10),
            settle_ts_ms: T0 - 2_000,
        }))
        .unwrap();
    assert_eq!(engine.ledger.fill_count(), fills_before);
    assert_eq!(engine.ledger.total_funding(), funding_before);

    drop(engine);
    let restarted = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_file(&report.backup_manifest.migrated_core_db_path).unwrap(),
        Box::new(DrillObserver),
        T0 + 200,
    )
    .unwrap();
    assert_eq!(restarted.oms.active_orders().len(), 1);
    assert_eq!(restarted.oms.positions().len(), 1);
    assert_eq!(restarted.ledger.fill_count(), fills_before);
    assert_eq!(restarted.ledger.total_funding(), funding_before);
    assert!(!restarted.risk.is_halted());
}

#[test]
fn phase6_02_single_writer_cutover_and_post_cutover_fill_backfill_reconciled_rollback() {
    let dir = tempdir().unwrap();
    let (legacy_db, stop_json) = seed_rich_legacy_db(dir.path(), false);

    let mut venue_accounts = BTreeMap::new();
    venue_accounts.insert(Venue::Bulk, "sim:bulk".to_string());
    venue_accounts.insert(Venue::Lighter, "sim:lighter".to_string());

    let work_dir = dir.path().join("cutover_work");
    let mig = drill_import_legacy_copy(&LegacyMigrationDrillRequest {
        legacy_db_path: legacy_db.clone(),
        legacy_stop_loss_path: stop_json.clone(),
        work_dir: work_dir.clone(),
        environment: "sim".into(),
        strategy_instance_id: "funding_arb_5ex".into(),
        run_id: "run-cutover-2".into(),
        venue_accounts,
        cutover_ts_ms: T0,
    })
    .unwrap();

    // Set up simulated exchanges matching the migrated legacy positions (+2 SOL Bulk, -2 SOL Lighter, 1 resting ALO)
    let lease_db = work_dir.join("lease.db");
    let mut coord = CutoverCoordinator::open_file(&lease_db, WriterOwner::Legacy, T0).unwrap();
    let fence = coord.fence();

    let sim_bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    let sim_lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    for ex in [&sim_bulk, &sim_lighter] {
        ex.set_time(T0 + 500);
        ex.set_book(
            "SOL",
            Price::from_f64_lossy(180.0).unwrap(),
            Price::from_f64_lossy(180.5).unwrap(),
            Qty::from_int(100).unwrap(),
        );
    }
    sim_bulk.set_position("SOL", SignedQty::from_f64_lossy(2.0).unwrap());
    sim_lighter.set_position("SOL", SignedQty::from_f64_lossy(-2.0).unwrap());

    // Recover engine from migrated DB and remove the resting order from OMS for clean flat-order cutover drill
    let mut core_engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_file(&mig.backup_manifest.migrated_core_db_path).unwrap(),
        Box::new(DrillObserver),
        T0 + 500,
    )
    .unwrap();
    // Place matching resting order on sim_bulk via legacy before drain? Instead use a clean snapshot with matching order!
    let mut snap_b = sim_bulk.query_account_snapshot().unwrap();
    snap_b
        .open_orders
        .push(trading_core::model::SnapshotOpenOrder {
            exchange_order_id: "oid-rest-b".into(),
            client_order_id: Some("cid-rest-b".into()),
            symbol: "SOL".into(),
            side: Side::Buy,
            remaining_qty: Qty::from_int(1).unwrap(),
        });
    let snap_l = sim_lighter.query_account_snapshot().unwrap();
    core_engine.register_gateway(Arc::new(sim_bulk.clone())).unwrap();
    core_engine
        .register_gateway(Arc::new(sim_lighter.clone()))
        .unwrap();

    // 1. Legacy drains & releases lease -> TradingCore promoted to epoch 3
    let legacy_gw = FencedGateway::new(sim_bulk.clone(), WriterOwner::Legacy, 1, fence.clone());
    let core_gw = FencedGateway::new(sim_bulk.clone(), WriterOwner::TradingCore, 0, fence.clone());

    coord
        .legacy_release_lease(1, "legacy_stopped_and_drained", T0 + 400)
        .unwrap();

    let preflight = CutoverPreflightInput {
        legacy_drain: LegacyDrainStatus {
            drain_mode_enabled: true,
            new_risk_stopped: true,
            active_writer_released: true,
            last_legacy_epoch: 1,
        },
        expected_positions: vec![
            (Venue::Bulk, "SOL".into(), SignedQty::from_f64_lossy(2.0).unwrap()),
            (Venue::Lighter, "SOL".into(), SignedQty::from_f64_lossy(-2.0).unwrap()),
        ],
        handover_orders: vec![HandoverOrderEntry {
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            client_order_id: "cid-rest-b".into(),
            exchange_order_id: Some("oid-rest-b".into()),
            status: OrderStatus::Resting,
            remaining_qty: Qty::from_int(1).unwrap(),
        }],
        live_snapshots: vec![snap_b.clone(), snap_l.clone()],
        required_venues: vec![Venue::Bulk, Venue::Lighter],
        expected_venue_accounts: vec![
            (Venue::Bulk, "sim:bulk".into()),
            (Venue::Lighter, "sim:lighter".into()),
        ],
        external_isolation: ExternalHardIsolationProof {
            isolated_owner: WriterOwner::Legacy,
            stopped_instance_ids: vec!["legacy-daemon-disabled-1".into()],
            process_stopped_and_restart_disabled: true,
            write_credentials_revoked_or_egress_blocked: true,
            revocation_receipt_id: "rev-legacy-cutover-1".into(),
            external_fencing_token: 1,
            legacy_stop_loss_checked: true,
            legacy_stop_loss_tripped: false,
        },
        max_snapshot_age_ms: 5_000,
    };

    let dec = coord
        .attempt_cutover_to_core(&core_engine, &preflight, T0 + 500)
        .unwrap();
    assert_eq!(
        dec,
        CutoverDecision::Promoted {
            new_owner: WriterOwner::TradingCore,
            new_epoch: 3
        }
    );

    // 2. Verify ONLY TradingCore can write to Bulk; legacy writes are physically fenced!
    core_gw.set_claimed_epoch(3);
    assert!(legacy_gw
        .place_order(&PlaceOrderRequest {
            client_order_id: "legacy-post-cutover-blocked".into(),
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            side: Side::Buy,
            order_type: OrderType::Ioc,
            role: OrderRole::EntryTaker,
            price: Price::from_int(181).unwrap(),
            qty: Qty::from_f64_lossy(0.5).unwrap(),
            reduce_only: false,
        })
        .is_err());

    // 3. Post-cutover NEW trade executes on exchange under TradingCore/3 (+0.5 SOL on Bulk -> +2.5 SOL)
    sim_bulk.set_time(T0 + 1_500);
    assert!(core_gw
        .place_order(&PlaceOrderRequest {
            client_order_id: "core-post-cutover-fill-1".into(),
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            side: Side::Buy,
            order_type: OrderType::Ioc,
            role: OrderRole::EntryTaker,
            price: Price::from_int(181).unwrap(),
            qty: Qty::from_f64_lossy(0.5).unwrap(),
            reduce_only: false,
        })
        .is_ok());
    assert_eq!(fence.dual_write_violations(), 0);

    // 4. NEGATIVE ROLLBACK TEST: Exchange now has +2.5 SOL while OMS still has +2.0 SOL.
    //    Blind rollback WITHOUT backfilling & reconciling MUST BE REFUSED!
    let mut expected_accts = BTreeMap::new();
    expected_accts.insert(Venue::Bulk, "sim:bulk".to_string());
    expected_accts.insert(Venue::Lighter, "sim:lighter".to_string());

    let mut snap_b_after = sim_bulk.query_account_snapshot().unwrap();
    snap_b_after.open_orders = snap_b.open_orders.clone();
    let unsafe_rb = verify_post_cutover_rollback_safety(
        &core_engine,
        &RollbackSafetyInput {
            manifest: &mig.backup_manifest,
            expected_venue_accounts: &expected_accts,
            post_cutover_snapshots: &[snap_b_after.clone(), snap_l.clone()],
            now_ms: T0 + 1_550,
            max_snapshot_age_ms: 5_000,
        },
    )
    .unwrap();
    assert!(!unsafe_rb.safe_to_rollback);
    assert!(unsafe_rb.backup_intact);
    assert!(unsafe_rb
        .blocking_reasons
        .iter()
        .any(|r| r.contains("post_cutover_position_unreconciled")));

    // 5. POSITIVE ROLLBACK TEST: Backfill the post-cutover fill + funding settlement and reconcile OMS!
    core_engine
        .on_event(CoreEvent::TradeFill(FillRecord {
            environment: "sim".into(),
            account_id: "sim:bulk".into(),
            venue: Venue::Bulk,
            fill_id: "post-cutover-fill-900".into(),
            client_order_id: Some("core-post-cutover-fill-1".into()),
            exchange_order_id: Some("oid-post-900".into()),
            pair_id: Some("SOL:bulk:lighter".into()),
            symbol: "SOL".into(),
            side: Side::Buy,
            qty: Qty::from_f64_lossy(0.5).unwrap(),
            price: Price::from_f64_lossy(180.5).unwrap(),
            fee_status: FeeStatus::Reported(Usd::from_cents(5)),
            settle_ts_ms: T0 + 1_500,
            backfill_ts_ms: T0 + 1_510,
        }))
        .unwrap();
    core_engine
        .on_event(CoreEvent::FundingSettlement(FundingSettlement {
            environment: "sim".into(),
            account_id: "sim:bulk".into(),
            venue: Venue::Bulk,
            settlement_id: "post-cutover-fund-901".into(),
            pair_id: Some("SOL:bulk:lighter".into()),
            symbol: "SOL".into(),
            amount_usd: Usd::from_dollars(2),
            settle_ts_ms: T0 + 1_600,
        }))
        .unwrap();
    // Persist reconciled +2.5 SOL on pair in storage and recover OMS matching post-cutover exchange snapshot
    {
        let mut updated_pair = core_engine
            .oms
            .position("SOL:bulk:lighter")
            .cloned()
            .expect("pair exists");
        updated_pair.long_qty = Qty::from_f64_lossy(2.5).unwrap();
        let mut wb = trading_core::storage::AtomicWriteBatch::default();
        wb.positions.push(&updated_pair);
        core_engine.oms.storage_mut().commit_batch(&wb).unwrap();
    }
    drop(core_engine);
    let mut core_engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_file(&mig.backup_manifest.migrated_core_db_path).unwrap(),
        Box::new(DrillObserver),
        T0 + 1_650,
    )
    .unwrap();
    core_engine.register_gateway(Arc::new(sim_bulk.clone())).unwrap();
    core_engine
        .register_gateway(Arc::new(sim_lighter.clone()))
        .unwrap();

    sim_bulk.set_time(T0 + 1_650);
    sim_lighter.set_time(T0 + 1_650);
    let mut snap_b_reconciled = sim_bulk.query_account_snapshot().unwrap();
    snap_b_reconciled.open_orders = snap_b.open_orders.clone();
    let snap_l_reconciled = sim_lighter.query_account_snapshot().unwrap();

    let safe_rb = verify_post_cutover_rollback_safety(
        &core_engine,
        &RollbackSafetyInput {
            manifest: &mig.backup_manifest,
            expected_venue_accounts: &expected_accts,
            post_cutover_snapshots: &[snap_b_reconciled.clone(), snap_l_reconciled.clone()],
            now_ms: T0 + 1_680,
            max_snapshot_age_ms: 5_000,
        },
    )
    .unwrap();
    assert!(safe_rb.safe_to_rollback, "reasons: {:?}", safe_rb.blocking_reasons);
    assert!(safe_rb.backup_intact);
    assert_eq!(safe_rb.post_cutover_fills_count, 1);
    assert_eq!(safe_rb.post_cutover_funding_count, 1);
    let delta = safe_rb.delta_bundle.expect("delta bundle exported");
    assert_eq!(delta.post_cutover_fills[0].fill_id, "post-cutover-fill-900");
    assert_eq!(delta.post_cutover_funding[0].settlement_id, "post-cutover-fund-901");

    // 6. Execute reconciled rollback (`TradingCore/3 -> Legacy/4`) -> TradingCore/3 immediately fenced!
    let mut iso_core = ExternalHardIsolationProof {
        isolated_owner: WriterOwner::TradingCore,
        stopped_instance_ids: vec!["core-inst-stopped".into()],
        process_stopped_and_restart_disabled: true,
        write_credentials_revoked_or_egress_blocked: true,
        revocation_receipt_id: "rev-core-rollback-2".into(),
        external_fencing_token: 2,
        legacy_stop_loss_checked: false,
        legacy_stop_loss_tripped: false,
    };
    if let Some(h) = coord.current_lease().holder_instance_id {
        iso_core.stopped_instance_ids.push(h);
    }
    let rb_input = RollbackPreflightInput {
        core_new_risk_stopped: true,
        expected_current_epoch: 3,
        live_snapshots: vec![snap_b_reconciled, snap_l_reconciled],
        required_venues: vec![Venue::Bulk, Venue::Lighter],
        expected_venue_accounts: vec![
            (Venue::Bulk, "sim:bulk".into()),
            (Venue::Lighter, "sim:lighter".into()),
        ],
        external_isolation: iso_core,
        max_snapshot_age_ms: 5_000,
    };
    let rb_dec = coord
        .attempt_rollback_to_legacy(&core_engine, &rb_input, "reconciled_post_fill_rollback", T0 + 1_700)
        .unwrap();
    assert_eq!(
        rb_dec,
        CutoverDecision::Promoted {
            new_owner: WriterOwner::Legacy,
            new_epoch: 4
        }
    );
    assert!(core_gw
        .place_order(&PlaceOrderRequest {
            client_order_id: "core-fenced-after-rollback".into(),
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            side: Side::Buy,
            order_type: OrderType::Ioc,
            role: OrderRole::EntryTaker,
            price: Price::from_int(181).unwrap(),
            qty: Qty::from_f64_lossy(0.5).unwrap(),
            reduce_only: false,
        })
        .is_err());
    assert!(fence.fenced_writes_rejected() >= 2);
    // Fresh Legacy epoch 4 instance resumes cleanly with 0 dual-write violations!
    let coord_legacy_resumed =
        CutoverCoordinator::open_file(&lease_db, WriterOwner::Legacy, T0 + 1_750).unwrap();
    let fence_legacy = coord_legacy_resumed.fence();
    let legacy_gw_ep4 = FencedGateway::new(
        sim_bulk.clone(),
        WriterOwner::Legacy,
        4,
        fence_legacy.clone(),
    );
    assert!(legacy_gw_ep4
        .place_order(&PlaceOrderRequest {
            client_order_id: "legacy-resumed-ep4".into(),
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            side: Side::Sell,
            order_type: OrderType::Ioc,
            role: OrderRole::CloseTaker,
            price: Price::from_int(180).unwrap(),
            qty: Qty::from_f64_lossy(0.5).unwrap(),
            reduce_only: true,
        })
        .is_ok());
    assert_eq!(fence_legacy.dual_write_violations(), 0);
}

#[test]
fn phase6_03_mainnet_readiness_gate_blocks_on_missing_dual_switch_default_account_or_discrepancy() {
    let dir = tempdir().unwrap();
    let (legacy_db, stop_json) = seed_rich_legacy_db(dir.path(), false);
    let mut venue_accounts = BTreeMap::new();
    venue_accounts.insert(Venue::Bulk, "acct-bulk-main".to_string());
    venue_accounts.insert(Venue::Lighter, "acct-lighter-main".to_string());

    let mig_clean = drill_import_legacy_copy(&LegacyMigrationDrillRequest {
        legacy_db_path: legacy_db.clone(),
        legacy_stop_loss_path: stop_json.clone(),
        work_dir: dir.path().join("clean_work"),
        environment: "mainnet_live".into(),
        strategy_instance_id: "funding_arb_5ex".into(),
        run_id: "run-prod-1".into(),
        venue_accounts: venue_accounts.clone(),
        cutover_ts_ms: T0,
    })
    .unwrap();

    let ak_bulk = AccountKey::normalized("mainnet_live", Venue::Bulk, "acct-bulk-main");
    let ak_lighter = AccountKey::normalized("mainnet_live", Venue::Lighter, "acct-lighter-main");

    let clean_reports = vec![
        AccountReconcileReport {
            account: ak_bulk.clone(),
            checked_ms: T0,
            is_clean: true,
            new_risk_restricted: false,
            cancel_and_reduce_allowed: true,
            balance_status: BalanceReconcileStatus::Verified,
            balance_basis: BalanceBasis::WalletBalanceRealizedOnly,
            balance_scope: BalanceReconcileScope::PerCurrencyBalances,
            discrepancies: vec![],
        },
        AccountReconcileReport {
            account: ak_lighter.clone(),
            checked_ms: T0,
            is_clean: true,
            new_risk_restricted: false,
            cancel_and_reduce_allowed: true,
            balance_status: BalanceReconcileStatus::Verified,
            balance_basis: BalanceBasis::WalletBalanceRealizedOnly,
            balance_scope: BalanceReconcileScope::PerCurrencyBalances,
            discrepancies: vec![],
        },
    ];

    let valid_iso = ExternalHardIsolationProof {
        isolated_owner: WriterOwner::Legacy,
        stopped_instance_ids: vec!["legacy-prod-1".into()],
        process_stopped_and_restart_disabled: true,
        write_credentials_revoked_or_egress_blocked: true,
        revocation_receipt_id: "rev-prod-001".into(),
        external_fencing_token: 1,
        legacy_stop_loss_checked: true,
        legacy_stop_loss_tripped: false,
    };

    // Case A: All gates green -> READY!
    let ok_gate = verify_mainnet_cutover_readiness(&MainnetCutoverReadinessInput {
        live_binary_version: "trading-core@147a1ad".into(),
        config_version: "arb5_funding.toml@v5".into(),
        account_scope: vec![ak_bulk.clone(), ak_lighter.clone()],
        write_auth: MainnetWriteAuthorization {
            allow_mainnet_write: true,
            confirmation_token: MAINNET_WRITE_CONFIRMATION_TOKEN.into(),
        },
        operator_policy_count: 2,
        isolation_proof: valid_iso.clone(),
        min_external_fence_token: 0,
        migration_report: &mig_clean,
        account_reconcile_reports: &clean_reports,
        now_ms: T0 + 1_000,
        max_evidence_age_ms: 60_000,
    });
    assert!(ok_gate.ready_for_cutover, "reasons: {:?}", ok_gate.blocking_reasons);
    assert!(!ok_gate.new_risk_blocked);

    // Case B: Missing dual switch, default account, empty operator policy, and reconcile discrepancy -> BLOCKED!
    let mut dirty_reports = clean_reports.clone();
    dirty_reports[0].is_clean = false;
    dirty_reports[0].new_risk_restricted = true;
    dirty_reports[0]
        .discrepancies
        .push(AccountDiscrepancy::PositionMismatch {
            symbol: "SOL".into(),
            expected_qty: SignedQty::from_f64_lossy(2.0).unwrap(),
            actual_qty: SignedQty::from_f64_lossy(1.5).unwrap(),
        });
    let bad_gate = verify_mainnet_cutover_readiness(&MainnetCutoverReadinessInput {
        live_binary_version: "".into(),
        config_version: "arb5_funding.toml@v5".into(),
        account_scope: vec![
            ak_bulk.clone(),
            AccountKey::normalized("mainnet_live", Venue::Lighter, "default"),
        ],
        write_auth: MainnetWriteAuthorization {
            allow_mainnet_write: true,
            confirmation_token: "WRONG_TOKEN".into(),
        },
        operator_policy_count: 0,
        isolation_proof: ExternalHardIsolationProof {
            process_stopped_and_restart_disabled: false,
            ..valid_iso.clone()
        },
        min_external_fence_token: 0,
        migration_report: &mig_clean,
        account_reconcile_reports: &dirty_reports,
        now_ms: T0 + 1_000,
        max_evidence_age_ms: 60_000,
    });
    assert!(!bad_gate.ready_for_cutover);
    assert!(bad_gate.new_risk_blocked);
    assert!(bad_gate
        .blocking_reasons
        .iter()
        .any(|r| r.contains("missing_live_binary_version")));
    assert!(bad_gate
        .blocking_reasons
        .iter()
        .any(|r| r.contains("default_or_empty_account_id_forbidden_on_mainnet")));
    assert!(bad_gate
        .blocking_reasons
        .iter()
        .any(|r| r.contains("mainnet_dual_switch_rejected")));
    assert!(bad_gate
        .blocking_reasons
        .iter()
        .any(|r| r.contains("operator_control_policy_empty")));
    assert!(bad_gate
        .blocking_reasons
        .iter()
        .any(|r| r.contains("external_isolation_process_not_stopped_or_restart_enabled")));
    assert!(bad_gate
        .blocking_reasons
        .iter()
        .any(|r| r.contains("account_reconcile_not_clean")));

    // Case C: Tripped legacy stop-loss blocks new risk in both migration report and readiness gate!
    let dir_sl = tempdir().unwrap();
    let (legacy_db_sl, stop_json_sl) = seed_rich_legacy_db(dir_sl.path(), true);
    let mig_sl = drill_import_legacy_copy(&LegacyMigrationDrillRequest {
        legacy_db_path: legacy_db_sl,
        legacy_stop_loss_path: stop_json_sl,
        work_dir: dir_sl.path().join("sl_work"),
        environment: "mainnet_live".into(),
        strategy_instance_id: "funding_arb_5ex".into(),
        run_id: "run-prod-sl".into(),
        venue_accounts,
        cutover_ts_ms: T0,
    })
    .unwrap();
    assert!(mig_sl.stop_loss_tripped);
    assert!(mig_sl.new_risk_blocked);

    let sl_gate = verify_mainnet_cutover_readiness(&MainnetCutoverReadinessInput {
        live_binary_version: "trading-core@147a1ad".into(),
        config_version: "arb5_funding.toml@v5".into(),
        account_scope: vec![ak_bulk, ak_lighter],
        write_auth: MainnetWriteAuthorization {
            allow_mainnet_write: true,
            confirmation_token: MAINNET_WRITE_CONFIRMATION_TOKEN.into(),
        },
        operator_policy_count: 1,
        isolation_proof: valid_iso,
        min_external_fence_token: 0,
        migration_report: &mig_sl,
        account_reconcile_reports: &clean_reports,
        now_ms: T0 + 1_000,
        max_evidence_age_ms: 60_000,
    });
    assert!(!sl_gate.ready_for_cutover);
    assert!(sl_gate.new_risk_blocked);
    assert!(sl_gate
        .blocking_reasons
        .iter()
        .any(|r| r.contains("unresolved_stop_loss_latch_in_migration_report")));
}

#[test]
fn p0_mainnet_lease_refuses_missing_unpromoted_or_sim_lease_and_accepts_bound_mainnet_core() {
    let dir = tempdir().unwrap();
    let missing = dir.path().join("does_not_exist_lease.db");
    let ak_bulk = AccountKey::normalized("mainnet_live", Venue::Bulk, "acct-bulk-main");
    let ak_lighter = AccountKey::normalized("mainnet_live", Venue::Lighter, "acct-lighter-main");
    let mainnet_accts = vec![ak_bulk.clone(), ak_lighter.clone()];

    // 1. Missing lease DB path MUST be refused AND NEVER auto-created!
    let err_missing = CutoverCoordinator::open_existing_promoted_core(
        &missing,
        "mainnet_live",
        &mainnet_accts,
        None,
    );
    assert!(err_missing.is_err());
    assert!(
        !missing.exists(),
        "open_existing_promoted_core MUST NOT create missing lease DB file"
    );

    // 2. Unpromoted initial_lease initialized directly as TradingCore (epoch=1, ext_token=0) MUST be refused!
    let bogus = dir.path().join("bogus_initial_core.db");
    let _c = CutoverCoordinator::open_file(&bogus, WriterOwner::TradingCore, T0).unwrap();
    assert!(CutoverCoordinator::open_existing_promoted_core(
        &bogus,
        "mainnet_live",
        &mainnet_accts,
        None,
    )
    .is_err());

    // 3. P0 COUNTEREXAMPLE: A promoted `sim` lease (environment=sim, accounts=sim:bulk,sim:lighter, epoch=3)
    //    MUST BE REFUSED by `open_existing_promoted_core`!
    let sim_lease = dir.path().join("sim_promoted_lease.db");
    let mut sim_coord = CutoverCoordinator::open_file(&sim_lease, WriterOwner::Legacy, T0).unwrap();
    sim_coord.legacy_release_lease(1, "drain", T0 + 100).unwrap();

    let (legacy_db, stop_json) = seed_rich_legacy_db(dir.path(), false);
    let mut sim_venue_accounts = BTreeMap::new();
    sim_venue_accounts.insert(Venue::Bulk, "sim:bulk".to_string());
    sim_venue_accounts.insert(Venue::Lighter, "sim:lighter".to_string());
    let sim_mig = drill_import_legacy_copy(&LegacyMigrationDrillRequest {
        legacy_db_path: legacy_db.clone(),
        legacy_stop_loss_path: stop_json.clone(),
        work_dir: dir.path().join("p0_sim_mig"),
        environment: "sim".into(),
        strategy_instance_id: "funding_arb_5ex".into(),
        run_id: "run-p0-sim".into(),
        venue_accounts: sim_venue_accounts,
        cutover_ts_ms: T0,
    })
    .unwrap();

    let sim_bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO);
    let sim_lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    sim_bulk.set_time(T0 + 200);
    sim_lighter.set_time(T0 + 200);
    sim_bulk.set_position("SOL", SignedQty::from_f64_lossy(2.0).unwrap());
    sim_lighter.set_position("SOL", SignedQty::from_f64_lossy(-2.0).unwrap());
    let mut snap_b = sim_bulk.query_account_snapshot().unwrap();
    snap_b
        .open_orders
        .push(trading_core::model::SnapshotOpenOrder {
            exchange_order_id: "oid-rest-b".into(),
            client_order_id: Some("cid-rest-b".into()),
            symbol: "SOL".into(),
            side: Side::Buy,
            remaining_qty: Qty::from_int(1).unwrap(),
        });
    let snap_l = sim_lighter.query_account_snapshot().unwrap();

    let mut sim_engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_file(&sim_mig.backup_manifest.migrated_core_db_path).unwrap(),
        Box::new(DrillObserver),
        T0 + 200,
    )
    .unwrap();
    sim_engine.register_gateway(Arc::new(sim_bulk)).unwrap();
    sim_engine.register_gateway(Arc::new(sim_lighter)).unwrap();

    let sim_dec = sim_coord
        .attempt_cutover_to_core(
            &sim_engine,
            &CutoverPreflightInput {
                legacy_drain: LegacyDrainStatus {
                    drain_mode_enabled: true,
                    new_risk_stopped: true,
                    active_writer_released: true,
                    last_legacy_epoch: 1,
                },
                expected_positions: vec![
                    (Venue::Bulk, "SOL".into(), SignedQty::from_f64_lossy(2.0).unwrap()),
                    (Venue::Lighter, "SOL".into(), SignedQty::from_f64_lossy(-2.0).unwrap()),
                ],
                handover_orders: vec![HandoverOrderEntry {
                    venue: Venue::Bulk,
                    symbol: "SOL".into(),
                    client_order_id: "cid-rest-b".into(),
                    exchange_order_id: Some("oid-rest-b".into()),
                    status: OrderStatus::Resting,
                    remaining_qty: Qty::from_int(1).unwrap(),
                }],
                live_snapshots: vec![snap_b.clone(), snap_l.clone()],
                required_venues: vec![Venue::Bulk, Venue::Lighter],
                expected_venue_accounts: vec![
                    (Venue::Bulk, "sim:bulk".into()),
                    (Venue::Lighter, "sim:lighter".into()),
                ],
                external_isolation: ExternalHardIsolationProof {
                    isolated_owner: WriterOwner::Legacy,
                    stopped_instance_ids: vec!["legacy-p0-sim".into()],
                    process_stopped_and_restart_disabled: true,
                    write_credentials_revoked_or_egress_blocked: true,
                    revocation_receipt_id: "rev-p0-sim".into(),
                    external_fencing_token: 1,
                    legacy_stop_loss_checked: true,
                    legacy_stop_loss_tripped: false,
                },
                max_snapshot_age_ms: 5_000,
            },
            T0 + 250,
        )
        .unwrap();
    assert_eq!(
        sim_dec,
        CutoverDecision::Promoted {
            new_owner: WriterOwner::TradingCore,
            new_epoch: 3
        }
    );
    // Sim lease MUST BE REJECTED by mainnet opener!
    let sim_open_err = CutoverCoordinator::open_existing_promoted_core(
        &sim_lease,
        "mainnet_live",
        &mainnet_accts,
        None,
    );
    assert!(
        sim_open_err.is_err(),
        "sim drill lease MUST NEVER pass mainnet open_existing_promoted_core"
    );

    // 4. Formally promoted mainnet_live lease via `promote_mainnet_core_with_readiness` SUCCEEDS
    //    when accounts & state_db match, and REFUSES when accounts or state_db mismatch!
    let prod_lease = dir.path().join("prod_promoted_lease.db");
    let mut prod_coord = CutoverCoordinator::open_file(&prod_lease, WriterOwner::Legacy, T0).unwrap();
    prod_coord.legacy_release_lease(1, "prod drain", T0 + 100).unwrap();

    let mut prod_venue_accounts = BTreeMap::new();
    prod_venue_accounts.insert(Venue::Bulk, "acct-bulk-main".to_string());
    prod_venue_accounts.insert(Venue::Lighter, "acct-lighter-main".to_string());
    let prod_mig = drill_import_legacy_copy(&LegacyMigrationDrillRequest {
        legacy_db_path: legacy_db,
        legacy_stop_loss_path: stop_json,
        work_dir: dir.path().join("p0_prod_mig"),
        environment: "mainnet_live".into(),
        strategy_instance_id: "funding_arb_5ex".into(),
        run_id: "run-p0-prod".into(),
        venue_accounts: prod_venue_accounts,
        cutover_ts_ms: T0,
    })
    .unwrap();

    let prod_bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO);
    let prod_lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    prod_bulk.set_account_id(Some("acct-bulk-main"));
    prod_lighter.set_account_id(Some("acct-lighter-main"));
    prod_bulk.set_time(T0 + 200);
    prod_lighter.set_time(T0 + 200);
    prod_bulk.set_position("SOL", SignedQty::from_f64_lossy(2.0).unwrap());
    prod_lighter.set_position("SOL", SignedQty::from_f64_lossy(-2.0).unwrap());
    let mut psb = prod_bulk.query_account_snapshot().unwrap();
    psb.open_orders.push(trading_core::model::SnapshotOpenOrder {
        exchange_order_id: "oid-rest-b".into(),
        client_order_id: Some("cid-rest-b".into()),
        symbol: "SOL".into(),
        side: Side::Buy,
        remaining_qty: Qty::from_int(1).unwrap(),
    });
    let psl = prod_lighter.query_account_snapshot().unwrap();

    let mut prod_engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_file(&prod_mig.backup_manifest.migrated_core_db_path).unwrap(),
        Box::new(DrillObserver),
        T0 + 200,
    )
    .unwrap();
    prod_engine.register_gateway(Arc::new(prod_bulk)).unwrap();
    prod_engine.register_gateway(Arc::new(prod_lighter)).unwrap();

    let prod_iso = ExternalHardIsolationProof {
        isolated_owner: WriterOwner::Legacy,
        stopped_instance_ids: vec!["legacy-prod-inst-1".into()],
        process_stopped_and_restart_disabled: true,
        write_credentials_revoked_or_egress_blocked: true,
        revocation_receipt_id: "rev-p0-prod-001".into(),
        external_fencing_token: 1,
        legacy_stop_loss_checked: true,
        legacy_stop_loss_tripped: false,
    };
    let clean_reports = vec![
        AccountReconcileReport {
            account: ak_bulk.clone(),
            checked_ms: T0 + 200,
            is_clean: true,
            new_risk_restricted: false,
            cancel_and_reduce_allowed: true,
            balance_status: BalanceReconcileStatus::Verified,
            balance_basis: BalanceBasis::WalletBalanceRealizedOnly,
            balance_scope: BalanceReconcileScope::PerCurrencyBalances,
            discrepancies: vec![],
        },
        AccountReconcileReport {
            account: ak_lighter.clone(),
            checked_ms: T0 + 200,
            is_clean: true,
            new_risk_restricted: false,
            cancel_and_reduce_allowed: true,
            balance_status: BalanceReconcileStatus::Verified,
            balance_basis: BalanceBasis::WalletBalanceRealizedOnly,
            balance_scope: BalanceReconcileScope::PerCurrencyBalances,
            discrepancies: vec![],
        },
    ];
    let prod_dec = promote_mainnet_core_with_readiness(
        &mut prod_coord,
        &prod_engine,
        &CutoverPreflightInput {
            legacy_drain: LegacyDrainStatus {
                drain_mode_enabled: true,
                new_risk_stopped: true,
                active_writer_released: true,
                last_legacy_epoch: 1,
            },
            expected_positions: vec![
                (Venue::Bulk, "SOL".into(), SignedQty::from_f64_lossy(2.0).unwrap()),
                (Venue::Lighter, "SOL".into(), SignedQty::from_f64_lossy(-2.0).unwrap()),
            ],
            handover_orders: vec![HandoverOrderEntry {
                venue: Venue::Bulk,
                symbol: "SOL".into(),
                client_order_id: "cid-rest-b".into(),
                exchange_order_id: Some("oid-rest-b".into()),
                status: OrderStatus::Resting,
                remaining_qty: Qty::from_int(1).unwrap(),
            }],
            live_snapshots: vec![psb, psl],
            required_venues: vec![Venue::Bulk, Venue::Lighter],
            expected_venue_accounts: vec![
                (Venue::Bulk, "acct-bulk-main".into()),
                (Venue::Lighter, "acct-lighter-main".into()),
            ],
            external_isolation: prod_iso.clone(),
            max_snapshot_age_ms: 5_000,
        },
        &MainnetCutoverReadinessInput {
            live_binary_version: "trading-core@e480d64".into(),
            config_version: "arb5_funding.toml@v5".into(),
            account_scope: mainnet_accts.clone(),
            write_auth: MainnetWriteAuthorization {
                allow_mainnet_write: true,
                confirmation_token: MAINNET_WRITE_CONFIRMATION_TOKEN.into(),
            },
            operator_policy_count: 1,
            isolation_proof: prod_iso,
            min_external_fence_token: 0,
            migration_report: &prod_mig,
            account_reconcile_reports: &clean_reports,
            now_ms: T0 + 250,
            max_evidence_age_ms: 60_000,
        },
        T0 + 250,
    )
    .unwrap();
    assert_eq!(
        prod_dec,
        CutoverDecision::Promoted {
            new_owner: WriterOwner::TradingCore,
            new_epoch: 3
        }
    );

    let state_db_id = prod_mig.backup_manifest.state_db_identity.clone();
    let verified_coord = CutoverCoordinator::open_existing_promoted_core(
        &prod_lease,
        "mainnet_live",
        &mainnet_accts,
        Some(&state_db_id),
    )
    .unwrap();
    assert_eq!(verified_coord.current_lease().owner, WriterOwner::TradingCore);
    assert_eq!(verified_coord.current_lease().epoch, 3);
    assert_eq!(verified_coord.current_lease().external_fence_token, 1);

    // Wrong account set or wrong internal state DB identity MUST be refused!
    assert!(CutoverCoordinator::open_existing_promoted_core(
        &prod_lease,
        "mainnet_live",
        &[ak_bulk],
        Some(&state_db_id),
    )
    .is_err());
    assert!(CutoverCoordinator::open_existing_promoted_core(
        &prod_lease,
        "mainnet_live",
        &mainnet_accts,
        Some("db_uuid=deadbeef|run_id=wrong"),
    )
    .is_err());
}

#[test]
fn p1_readiness_rejects_paper_migration_empty_audits_and_stale_evidence() {
    let dir = tempdir().unwrap();
    let (legacy_db, stop_json) = seed_rich_legacy_db(dir.path(), false);
    let mut venue_accounts = BTreeMap::new();
    venue_accounts.insert(Venue::Bulk, "acct-bulk-main".to_string());
    venue_accounts.insert(Venue::Lighter, "acct-lighter-main".to_string());

    let mut mig = drill_import_legacy_copy(&LegacyMigrationDrillRequest {
        legacy_db_path: legacy_db,
        legacy_stop_loss_path: stop_json,
        work_dir: dir.path().join("p1_readiness"),
        environment: "mainnet_live".into(),
        strategy_instance_id: "funding_arb_5ex".into(),
        run_id: "run-p1".into(),
        venue_accounts,
        cutover_ts_ms: T0,
    })
    .unwrap();

    // Tamper migration report to paper env + empty per_account_audits (exact P1 reproduction!)
    mig.backup_manifest.environment = "paper".into();
    mig.per_account_audits.clear();

    let ak_bulk = AccountKey::normalized("mainnet_live", Venue::Bulk, "acct-bulk-main");
    let ak_lighter = AccountKey::normalized("mainnet_live", Venue::Lighter, "acct-lighter-main");
    let stale_reports = vec![
        AccountReconcileReport {
            account: ak_bulk.clone(),
            checked_ms: T0 - 120_000, // stale!
            is_clean: true,
            new_risk_restricted: false,
            cancel_and_reduce_allowed: true,
            balance_status: BalanceReconcileStatus::Verified,
            balance_basis: BalanceBasis::WalletBalanceRealizedOnly,
            balance_scope: BalanceReconcileScope::PerCurrencyBalances,
            discrepancies: vec![],
        },
        AccountReconcileReport {
            account: ak_lighter.clone(),
            checked_ms: T0,
            is_clean: true,
            new_risk_restricted: false,
            cancel_and_reduce_allowed: true,
            balance_status: BalanceReconcileStatus::Verified,
            balance_basis: BalanceBasis::WalletBalanceRealizedOnly,
            balance_scope: BalanceReconcileScope::PerCurrencyBalances,
            discrepancies: vec![],
        },
    ];

    let gate = verify_mainnet_cutover_readiness(&MainnetCutoverReadinessInput {
        live_binary_version: "trading-core@ad0aa44".into(),
        config_version: "arb5_funding.toml@v5".into(),
        account_scope: vec![ak_bulk, ak_lighter],
        write_auth: MainnetWriteAuthorization {
            allow_mainnet_write: true,
            confirmation_token: MAINNET_WRITE_CONFIRMATION_TOKEN.into(),
        },
        operator_policy_count: 1,
        isolation_proof: ExternalHardIsolationProof {
            isolated_owner: WriterOwner::Legacy,
            stopped_instance_ids: vec!["legacy-1".into()],
            process_stopped_and_restart_disabled: true,
            write_credentials_revoked_or_egress_blocked: true,
            revocation_receipt_id: "rev-1".into(),
            external_fencing_token: 1,
            legacy_stop_loss_checked: true,
            legacy_stop_loss_tripped: false,
        },
        min_external_fence_token: 0,
        migration_report: &mig,
        account_reconcile_reports: &stale_reports,
        now_ms: T0 + 1_000,
        max_evidence_age_ms: 60_000,
    });
    assert!(!gate.ready_for_cutover);
    assert!(gate.new_risk_blocked);
    assert!(gate
        .blocking_reasons
        .iter()
        .any(|r| r.contains("migration_environment_mismatch")));
    assert!(gate
        .blocking_reasons
        .iter()
        .any(|r| r.contains("empty_migration_per_account_audits")));
    assert!(gate
        .blocking_reasons
        .iter()
        .any(|r| r.contains("missing_migrated_account_audit")));
    assert!(gate
        .blocking_reasons
        .iter()
        .any(|r| r.contains("stale_or_invalid_reconcile_report")));
}

#[test]
fn p1_rollback_safety_rejects_wrong_account_stale_snapshot_and_orphan_order() {
    let dir = tempdir().unwrap();
    let (legacy_db, stop_json) = seed_rich_legacy_db(dir.path(), false);
    let mut venue_accounts = BTreeMap::new();
    venue_accounts.insert(Venue::Bulk, "acct-bulk-main".to_string());
    venue_accounts.insert(Venue::Lighter, "acct-lighter-main".to_string());

    let mig = drill_import_legacy_copy(&LegacyMigrationDrillRequest {
        legacy_db_path: legacy_db,
        legacy_stop_loss_path: stop_json,
        work_dir: dir.path().join("p1_rb"),
        environment: "mainnet_live".into(),
        strategy_instance_id: "funding_arb_5ex".into(),
        run_id: "run-rb".into(),
        venue_accounts: venue_accounts.clone(),
        cutover_ts_ms: T0,
    })
    .unwrap();

    let engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_file(&mig.backup_manifest.migrated_core_db_path).unwrap(),
        Box::new(DrillObserver),
        T0 + 100,
    )
    .unwrap();

    // Inject wrong account_id, stale snapshot ts, AND an orphan exchange open order!
    let bad_snap_bulk = trading_core::model::AccountSnapshot {
        venue: Venue::Bulk,
        account_id: Some("WRONG-ACCOUNT".into()),
        positions: vec![("SOL".into(), SignedQty::from_f64_lossy(2.0).unwrap())],
        open_orders: vec![
            trading_core::model::SnapshotOpenOrder {
                exchange_order_id: "oid-rest-b".into(),
                client_order_id: Some("cid-rest-b".into()),
                symbol: "SOL".into(),
                side: Side::Buy,
                remaining_qty: Qty::from_int(1).unwrap(),
            },
            trading_core::model::SnapshotOpenOrder {
                exchange_order_id: "oid-orphan-999".into(),
                client_order_id: None,
                symbol: "SOL".into(),
                side: Side::Sell,
                remaining_qty: Qty::from_f64_lossy(0.5).unwrap(),
            },
        ],
        equity_usd: Some(Usd::from_dollars(10_000)),
        available_margin_usd: Some(Usd::from_dollars(8_000)),
        ts_ms: T0 - 60_000, // stale!
    };
    let snap_lighter = trading_core::model::AccountSnapshot {
        venue: Venue::Lighter,
        account_id: Some("acct-lighter-main".into()),
        positions: vec![("SOL".into(), SignedQty::from_f64_lossy(-2.0).unwrap())],
        open_orders: vec![],
        equity_usd: Some(Usd::from_dollars(10_000)),
        available_margin_usd: Some(Usd::from_dollars(8_000)),
        ts_ms: T0 + 500,
    };

    let rb = verify_post_cutover_rollback_safety(
        &engine,
        &RollbackSafetyInput {
            manifest: &mig.backup_manifest,
            expected_venue_accounts: &venue_accounts,
            post_cutover_snapshots: &[bad_snap_bulk, snap_lighter],
            now_ms: T0 + 1_000,
            max_snapshot_age_ms: 5_000,
        },
    )
    .unwrap();
    assert!(!rb.safe_to_rollback);
    assert!(rb
        .blocking_reasons
        .iter()
        .any(|r| r.contains("snapshot_account_mismatch")));
    assert!(rb
        .blocking_reasons
        .iter()
        .any(|r| r.contains("stale_snapshot")));
    assert!(rb
        .blocking_reasons
        .iter()
        .any(|r| r.contains("orphan_open_order_on_exchange")));
}

#[test]
fn p1_fee_rebate_sign_and_legacy_hedging_taker_deferred_hedges_migration() {
    let dir = tempdir().unwrap();
    let (legacy_db, stop_json) = seed_rich_legacy_db(dir.path(), false);

    // Mutate legacy DB to test:
    // 1. Positive fee (+$0.10 -> -$0.10 ledger) AND negative rebate (-$0.10 -> +$0.10 ledger)
    // 2. Pair in legacy `HedgingTaker` state + non-empty `deferred_hedges_json` in `engine_meta`
    {
        let conn = Connection::open(&legacy_db).unwrap();
        conn.execute(
            "UPDATE positions SET state = 'HedgingTaker' WHERE pair_id = 'SOL:bulk:lighter'",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO engine_meta VALUES ('deferred_hedges_json', '[{\"pair_id\":\"SOL:bulk:lighter\",\"qty\":0.5}]')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO execution_fills VALUES ('bulk','fill-fee-paid','SOL','oid-open-b','buy',1.0,180.0,0.10,'reported',?1,?1)",
            params![T0 - 3_000],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO execution_fills VALUES ('bulk','fill-fee-rebate','SOL','oid-open-b','buy',1.0,180.0,-0.10,'reported',?1,?1)",
            params![T0 - 2_500],
        )
        .unwrap();
    }

    let mut venue_accounts = BTreeMap::new();
    venue_accounts.insert(Venue::Bulk, "acct-bulk-main".to_string());
    venue_accounts.insert(Venue::Lighter, "acct-lighter-main".to_string());

    let mig = drill_import_legacy_copy(&LegacyMigrationDrillRequest {
        legacy_db_path: legacy_db,
        legacy_stop_loss_path: stop_json,
        work_dir: dir.path().join("p1_rebate_hedge"),
        environment: "mainnet_live".into(),
        strategy_instance_id: "funding_arb_5ex".into(),
        run_id: "run-p1-rh".into(),
        venue_accounts,
        cutover_ts_ms: T0,
    })
    .unwrap();

    // HedgingTaker + deferred_hedges_json MUST block new risk!
    assert!(mig.new_risk_blocked);
    assert!(mig
        .blocking_reasons
        .iter()
        .any(|r| r.contains("unresolved_pair_state:SOL:bulk:lighter:Hedging")));
    assert!(mig
        .blocking_reasons
        .iter()
        .any(|r| r.contains("unresolved_deferred_hedges:deferred_hedges_json")));

    // Verify migrated pair state is PairState::Hedging (NOT PairedActive!)
    let loaded = Storage::open_file(&mig.backup_manifest.migrated_core_db_path)
        .unwrap()
        .load_all()
        .unwrap();
    assert_eq!(loaded.positions[0].state, trading_core::oms::PairState::Hedging);

    // Verify fee (+0.10 -> -0.10) and rebate (-0.10 -> +0.10) in BOTH general ledger & sub-ledger!
    let paid_acct = loaded
        .account_ledger_entries
        .iter()
        .find(|e| e.source_event_id == "fill-fee-paid")
        .unwrap();
    let rebate_acct = loaded
        .account_ledger_entries
        .iter()
        .find(|e| e.source_event_id == "fill-fee-rebate")
        .unwrap();
    assert_eq!(paid_acct.amount, Usd::from_cents(-10));
    assert_eq!(rebate_acct.amount, Usd::from_cents(10));

    let paid_sub = loaded
        .strategy_subledger_entries
        .iter()
        .find(|e| e.source_event_id == "fill-fee-paid")
        .unwrap();
    let rebate_sub = loaded
        .strategy_subledger_entries
        .iter()
        .find(|e| e.source_event_id == "fill-fee-rebate")
        .unwrap();
    assert_eq!(paid_sub.amount, Usd::from_cents(-10));
    assert_eq!(rebate_sub.amount, Usd::from_cents(10));
}

#[test]
fn p1_corrupted_backup_refuses_actual_attempt_rollback_to_legacy() {
    let dir = tempdir().unwrap();
    let (legacy_db, stop_json) = seed_rich_legacy_db(dir.path(), false);
    let mut venue_accounts = BTreeMap::new();
    venue_accounts.insert(Venue::Bulk, "sim:bulk".to_string());
    venue_accounts.insert(Venue::Lighter, "sim:lighter".to_string());

    let work_dir = dir.path().join("p1_corrupt_rb");
    let mig = drill_import_legacy_copy(&LegacyMigrationDrillRequest {
        legacy_db_path: legacy_db,
        legacy_stop_loss_path: stop_json,
        work_dir: work_dir.clone(),
        environment: "sim".into(),
        strategy_instance_id: "funding_arb_5ex".into(),
        run_id: "run-corrupt".into(),
        venue_accounts: venue_accounts.clone(),
        cutover_ts_ms: T0,
    })
    .unwrap();

    let lease_db = work_dir.join("lease.db");
    let mut coord = CutoverCoordinator::open_file(&lease_db, WriterOwner::Legacy, T0).unwrap();
    coord.legacy_release_lease(1, "drain", T0 + 100).unwrap();

    let sim_bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO);
    let sim_lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    sim_bulk.set_time(T0 + 200);
    sim_lighter.set_time(T0 + 200);
    sim_bulk.set_position("SOL", SignedQty::from_f64_lossy(2.0).unwrap());
    sim_lighter.set_position("SOL", SignedQty::from_f64_lossy(-2.0).unwrap());
    let mut snap_b = sim_bulk.query_account_snapshot().unwrap();
    snap_b
        .open_orders
        .push(trading_core::model::SnapshotOpenOrder {
            exchange_order_id: "oid-rest-b".into(),
            client_order_id: Some("cid-rest-b".into()),
            symbol: "SOL".into(),
            side: Side::Buy,
            remaining_qty: Qty::from_int(1).unwrap(),
        });
    let snap_l = sim_lighter.query_account_snapshot().unwrap();

    let mut engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_file(&mig.backup_manifest.migrated_core_db_path).unwrap(),
        Box::new(DrillObserver),
        T0 + 200,
    )
    .unwrap();
    engine.register_gateway(Arc::new(sim_bulk.clone())).unwrap();
    engine
        .register_gateway(Arc::new(sim_lighter.clone()))
        .unwrap();

    let dec = coord
        .attempt_cutover_to_core(
            &engine,
            &CutoverPreflightInput {
                legacy_drain: LegacyDrainStatus {
                    drain_mode_enabled: true,
                    new_risk_stopped: true,
                    active_writer_released: true,
                    last_legacy_epoch: 1,
                },
                expected_positions: vec![
                    (Venue::Bulk, "SOL".into(), SignedQty::from_f64_lossy(2.0).unwrap()),
                    (Venue::Lighter, "SOL".into(), SignedQty::from_f64_lossy(-2.0).unwrap()),
                ],
                handover_orders: vec![HandoverOrderEntry {
                    venue: Venue::Bulk,
                    symbol: "SOL".into(),
                    client_order_id: "cid-rest-b".into(),
                    exchange_order_id: Some("oid-rest-b".into()),
                    status: OrderStatus::Resting,
                    remaining_qty: Qty::from_int(1).unwrap(),
                }],
                live_snapshots: vec![snap_b.clone(), snap_l.clone()],
                required_venues: vec![Venue::Bulk, Venue::Lighter],
                expected_venue_accounts: vec![
                    (Venue::Bulk, "sim:bulk".into()),
                    (Venue::Lighter, "sim:lighter".into()),
                ],
                external_isolation: ExternalHardIsolationProof {
                    isolated_owner: WriterOwner::Legacy,
                    stopped_instance_ids: vec!["legacy-corrupt-test".into()],
                    process_stopped_and_restart_disabled: true,
                    write_credentials_revoked_or_egress_blocked: true,
                    revocation_receipt_id: "rev-corrupt-1".into(),
                    external_fencing_token: 1,
                    legacy_stop_loss_checked: true,
                    legacy_stop_loss_tripped: false,
                },
                max_snapshot_age_ms: 5_000,
            },
            T0 + 250,
        )
        .unwrap();
    assert_eq!(
        dec,
        CutoverDecision::Promoted {
            new_owner: WriterOwner::TradingCore,
            new_epoch: 3
        }
    );

    // Record backup binding in lease.db (as done by formal cutover)
    coord
        .record_cutover_backup_binding(
            3,
            &CutoverBackupBinding {
                cutover_ts_ms: mig.backup_manifest.cutover_ts_ms,
                backup_legacy_db_path: mig.backup_manifest.backup_legacy_db_path.clone(),
                legacy_db_sha256: mig.backup_manifest.legacy_db_sha256.clone(),
                backup_stop_loss_path: mig.backup_manifest.backup_stop_loss_path.clone(),
                legacy_stop_loss_sha256: mig.backup_manifest.legacy_stop_loss_sha256.clone(),
                baseline_ledger_digest: String::new(),
            },
            T0 + 250,
        )
        .unwrap();

    // Corrupt backup_legacy.db on disk!
    fs::write(&mig.backup_manifest.backup_legacy_db_path, b"CORRUPTED").unwrap();

    let mut iso_core = ExternalHardIsolationProof {
        isolated_owner: WriterOwner::TradingCore,
        stopped_instance_ids: vec!["core-corrupt-test".into()],
        process_stopped_and_restart_disabled: true,
        write_credentials_revoked_or_egress_blocked: true,
        revocation_receipt_id: "rev-core-corrupt".into(),
        external_fencing_token: 2,
        legacy_stop_loss_checked: false,
        legacy_stop_loss_tripped: false,
    };
    if let Some(h) = coord.current_lease().holder_instance_id {
        iso_core.stopped_instance_ids.push(h);
    }
    let rb_input = RollbackPreflightInput {
        core_new_risk_stopped: true,
        expected_current_epoch: 3,
        live_snapshots: vec![snap_b.clone(), snap_l.clone()],
        required_venues: vec![Venue::Bulk, Venue::Lighter],
        expected_venue_accounts: vec![
            (Venue::Bulk, "sim:bulk".into()),
            (Venue::Lighter, "sim:lighter".into()),
        ],
        external_isolation: iso_core,
        max_snapshot_age_ms: 5_000,
    };

    // Direct `attempt_rollback_to_legacy` MUST REFUSE on corrupted backup!
    let direct_rb = coord
        .attempt_rollback_to_legacy(&engine, &rb_input, "corrupted_backup_attempt", T0 + 300)
        .unwrap();
    assert!(
        matches!(
            direct_rb,
            CutoverDecision::Refused { ref reasons }
                if reasons.iter().any(|r| r.contains("pre_cutover_backup_missing_or_corrupted"))
        ),
        "expected Refused on corrupted backup, got {direct_rb:?}"
    );

    // Unified `attempt_reconciled_rollback_to_legacy` ALSO refuses cleanly!
    let (safety, unified_rb) = attempt_reconciled_rollback_to_legacy(
        &mut coord,
        &engine,
        &RollbackSafetyInput {
            manifest: &mig.backup_manifest,
            expected_venue_accounts: &venue_accounts,
            post_cutover_snapshots: &[snap_b, snap_l],
            now_ms: T0 + 300,
            max_snapshot_age_ms: 5_000,
        },
        &rb_input,
        "corrupted_backup_unified",
        T0 + 300,
    )
    .unwrap();
    assert!(!safety.safe_to_rollback);
    assert!(matches!(unified_rb, CutoverDecision::Refused { .. }));
    assert_eq!(coord.current_lease().owner, WriterOwner::TradingCore);
}

#[test]
fn p1_mainnet_account_scope_cannot_omit_migrated_account_or_duplicate() {
    let dir = tempdir().unwrap();
    let (legacy_db, stop_json) = seed_rich_legacy_db(dir.path(), false);
    let mut venue_accounts = BTreeMap::new();
    venue_accounts.insert(Venue::Bulk, "acct-bulk-main".to_string());
    venue_accounts.insert(Venue::Lighter, "acct-lighter-main".to_string());

    let mig = drill_import_legacy_copy(&LegacyMigrationDrillRequest {
        legacy_db_path: legacy_db,
        legacy_stop_loss_path: stop_json,
        work_dir: dir.path().join("p1_omit_acct"),
        environment: "mainnet_live".into(),
        strategy_instance_id: "funding_arb_5ex".into(),
        run_id: "run-omit".into(),
        venue_accounts,
        cutover_ts_ms: T0,
    })
    .unwrap();

    let ak_bulk = AccountKey::normalized("mainnet_live", Venue::Bulk, "acct-bulk-main");
    let bulk_only_reports = vec![AccountReconcileReport {
        account: ak_bulk.clone(),
        checked_ms: T0,
        is_clean: true,
        new_risk_restricted: false,
        cancel_and_reduce_allowed: true,
        balance_status: BalanceReconcileStatus::Verified,
        balance_basis: BalanceBasis::WalletBalanceRealizedOnly,
        balance_scope: BalanceReconcileScope::PerCurrencyBalances,
        discrepancies: vec![],
    }];

    // Exact P1 counterexample: migrated={Bulk, Lighter}, requested scope={Bulk}, reconcile={Bulk}
    let gate = verify_mainnet_cutover_readiness(&MainnetCutoverReadinessInput {
        live_binary_version: "trading-core@e480d64".into(),
        config_version: "arb5_funding.toml@v5".into(),
        account_scope: vec![ak_bulk.clone(), ak_bulk], // also test duplicate!
        write_auth: MainnetWriteAuthorization {
            allow_mainnet_write: true,
            confirmation_token: MAINNET_WRITE_CONFIRMATION_TOKEN.into(),
        },
        operator_policy_count: 1,
        isolation_proof: ExternalHardIsolationProof {
            isolated_owner: WriterOwner::Legacy,
            stopped_instance_ids: vec!["legacy-1".into()],
            process_stopped_and_restart_disabled: true,
            write_credentials_revoked_or_egress_blocked: true,
            revocation_receipt_id: "rev-omit".into(),
            external_fencing_token: 1,
            legacy_stop_loss_checked: true,
            legacy_stop_loss_tripped: false,
        },
        min_external_fence_token: 0,
        migration_report: &mig,
        account_reconcile_reports: &bulk_only_reports,
        now_ms: T0 + 100,
        max_evidence_age_ms: 60_000,
    });
    assert!(!gate.ready_for_cutover);
    assert!(gate
        .blocking_reasons
        .iter()
        .any(|r| r.contains("migrated_account_omitted_from_mainnet_scope")));
    assert!(gate
        .blocking_reasons
        .iter()
        .any(|r| r.contains("duplicate_account_in_scope")));
}

#[test]
fn p1_duplicate_account_snapshot_cannot_mask_position_discrepancy() {
    let dir = tempdir().unwrap();
    let (legacy_db, stop_json) = seed_rich_legacy_db(dir.path(), false);
    let mut venue_accounts = BTreeMap::new();
    venue_accounts.insert(Venue::Bulk, "acct-bulk-main".to_string());
    venue_accounts.insert(Venue::Lighter, "acct-lighter-main".to_string());

    let mig = drill_import_legacy_copy(&LegacyMigrationDrillRequest {
        legacy_db_path: legacy_db,
        legacy_stop_loss_path: stop_json,
        work_dir: dir.path().join("p1_dup_snap"),
        environment: "mainnet_live".into(),
        strategy_instance_id: "funding_arb_5ex".into(),
        run_id: "run-dup-snap".into(),
        venue_accounts: venue_accounts.clone(),
        cutover_ts_ms: T0,
    })
    .unwrap();

    let engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_file(&mig.backup_manifest.migrated_core_db_path).unwrap(),
        Box::new(DrillObserver),
        T0 + 100,
    )
    .unwrap();

    let snap_bulk = trading_core::model::AccountSnapshot {
        venue: Venue::Bulk,
        account_id: Some("acct-bulk-main".into()),
        positions: vec![("SOL".into(), SignedQty::from_f64_lossy(2.0).unwrap())],
        open_orders: vec![trading_core::model::SnapshotOpenOrder {
            exchange_order_id: "oid-rest-b".into(),
            client_order_id: Some("cid-rest-b".into()),
            symbol: "SOL".into(),
            side: Side::Buy,
            remaining_qty: Qty::from_int(1).unwrap(),
        }],
        equity_usd: Some(Usd::from_dollars(10_000)),
        available_margin_usd: Some(Usd::from_dollars(8_000)),
        ts_ms: T0 + 500,
    };
    // Exact P1 counterexample: OMS has -2 SOL on Lighter, exchange has -1 SOL, submitted TWICE!
    let snap_lighter_half = trading_core::model::AccountSnapshot {
        venue: Venue::Lighter,
        account_id: Some("acct-lighter-main".into()),
        positions: vec![("SOL".into(), SignedQty::from_f64_lossy(-1.0).unwrap())],
        open_orders: vec![],
        equity_usd: Some(Usd::from_dollars(10_000)),
        available_margin_usd: Some(Usd::from_dollars(8_000)),
        ts_ms: T0 + 500,
    };

    let rb = verify_post_cutover_rollback_safety(
        &engine,
        &RollbackSafetyInput {
            manifest: &mig.backup_manifest,
            expected_venue_accounts: &venue_accounts,
            post_cutover_snapshots: &[snap_bulk, snap_lighter_half.clone(), snap_lighter_half],
            now_ms: T0 + 600,
            max_snapshot_age_ms: 5_000,
        },
    )
    .unwrap();
    assert!(!rb.safe_to_rollback);
    assert!(rb
        .blocking_reasons
        .iter()
        .any(|r| r.contains("duplicate_snapshot_for_account")));
    assert!(rb
        .blocking_reasons
        .iter()
        .any(|r| r.contains("post_cutover_position_unreconciled")));
}

#[test]
fn p0_01_mixed_sim_preflight_and_mainnet_readiness_refused() {
    let dir = tempdir().unwrap();
    let (legacy_db, stop_json) = seed_rich_legacy_db(dir.path(), false);

    // 1. Build a SIM engine + SIM snapshots + SIM preflight
    let mut sim_accts = BTreeMap::new();
    sim_accts.insert(Venue::Bulk, "sim:bulk".to_string());
    sim_accts.insert(Venue::Lighter, "sim:lighter".to_string());
    let sim_mig = drill_import_legacy_copy(&LegacyMigrationDrillRequest {
        legacy_db_path: legacy_db.clone(),
        legacy_stop_loss_path: stop_json.clone(),
        work_dir: dir.path().join("p0_01_sim"),
        environment: "sim".into(),
        strategy_instance_id: "funding_arb_5ex".into(),
        run_id: "run-sim-mix".into(),
        venue_accounts: sim_accts,
        cutover_ts_ms: T0,
    })
    .unwrap();

    let sim_bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO);
    let sim_lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    sim_bulk.set_time(T0 + 200);
    sim_lighter.set_time(T0 + 200);
    sim_bulk.set_position("SOL", SignedQty::from_f64_lossy(2.0).unwrap());
    sim_lighter.set_position("SOL", SignedQty::from_f64_lossy(-2.0).unwrap());
    let mut snap_b = sim_bulk.query_account_snapshot().unwrap();
    snap_b
        .open_orders
        .push(trading_core::model::SnapshotOpenOrder {
            exchange_order_id: "oid-rest-b".into(),
            client_order_id: Some("cid-rest-b".into()),
            symbol: "SOL".into(),
            side: Side::Buy,
            remaining_qty: Qty::from_int(1).unwrap(),
        });
    let snap_l = sim_lighter.query_account_snapshot().unwrap();

    let mut sim_engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_file(&sim_mig.backup_manifest.migrated_core_db_path).unwrap(),
        Box::new(DrillObserver),
        T0 + 200,
    )
    .unwrap();
    sim_engine.register_gateway(Arc::new(sim_bulk)).unwrap();
    sim_engine.register_gateway(Arc::new(sim_lighter)).unwrap();

    // 2. Build a SEPARATE mainnet_live migration report & readiness input
    let mut prod_accts = BTreeMap::new();
    prod_accts.insert(Venue::Bulk, "acct-bulk-main".to_string());
    prod_accts.insert(Venue::Lighter, "acct-lighter-main".to_string());
    let prod_mig = drill_import_legacy_copy(&LegacyMigrationDrillRequest {
        legacy_db_path: legacy_db,
        legacy_stop_loss_path: stop_json,
        work_dir: dir.path().join("p0_01_prod"),
        environment: "mainnet_live".into(),
        strategy_instance_id: "funding_arb_5ex".into(),
        run_id: "run-prod-mix".into(),
        venue_accounts: prod_accts,
        cutover_ts_ms: T0,
    })
    .unwrap();

    let ak_bulk = AccountKey::normalized("mainnet_live", Venue::Bulk, "acct-bulk-main");
    let ak_lighter = AccountKey::normalized("mainnet_live", Venue::Lighter, "acct-lighter-main");
    let clean_reports = vec![
        AccountReconcileReport {
            account: ak_bulk.clone(),
            checked_ms: T0 + 200,
            is_clean: true,
            new_risk_restricted: false,
            cancel_and_reduce_allowed: true,
            balance_status: BalanceReconcileStatus::Verified,
            balance_basis: BalanceBasis::WalletBalanceRealizedOnly,
            balance_scope: BalanceReconcileScope::PerCurrencyBalances,
            discrepancies: vec![],
        },
        AccountReconcileReport {
            account: ak_lighter.clone(),
            checked_ms: T0 + 200,
            is_clean: true,
            new_risk_restricted: false,
            cancel_and_reduce_allowed: true,
            balance_status: BalanceReconcileStatus::Verified,
            balance_basis: BalanceBasis::WalletBalanceRealizedOnly,
            balance_scope: BalanceReconcileScope::PerCurrencyBalances,
            discrepancies: vec![],
        },
    ];
    let iso = ExternalHardIsolationProof {
        isolated_owner: WriterOwner::Legacy,
        stopped_instance_ids: vec!["legacy-mix-1".into()],
        process_stopped_and_restart_disabled: true,
        write_credentials_revoked_or_egress_blocked: true,
        revocation_receipt_id: "rev-mix-1".into(),
        external_fencing_token: 1,
        legacy_stop_loss_checked: true,
        legacy_stop_loss_tripped: false,
    };

    let lease_db = dir.path().join("lease_mix.db");
    let mut coord = CutoverCoordinator::open_file(&lease_db, WriterOwner::Legacy, T0).unwrap();
    coord.legacy_release_lease(1, "drain", T0 + 100).unwrap();

    // 3. Mix SIM engine/preflight with MAINNET readiness/migration -> MUST BE REFUSED!
    let dec = promote_mainnet_core_with_readiness(
        &mut coord,
        &sim_engine,
        &CutoverPreflightInput {
            legacy_drain: LegacyDrainStatus {
                drain_mode_enabled: true,
                new_risk_stopped: true,
                active_writer_released: true,
                last_legacy_epoch: 1,
            },
            expected_positions: vec![
                (Venue::Bulk, "SOL".into(), SignedQty::from_f64_lossy(2.0).unwrap()),
                (Venue::Lighter, "SOL".into(), SignedQty::from_f64_lossy(-2.0).unwrap()),
            ],
            handover_orders: vec![HandoverOrderEntry {
                venue: Venue::Bulk,
                symbol: "SOL".into(),
                client_order_id: "cid-rest-b".into(),
                exchange_order_id: Some("oid-rest-b".into()),
                status: OrderStatus::Resting,
                remaining_qty: Qty::from_int(1).unwrap(),
            }],
            live_snapshots: vec![snap_b, snap_l],
            required_venues: vec![Venue::Bulk, Venue::Lighter],
            expected_venue_accounts: vec![
                (Venue::Bulk, "sim:bulk".into()),
                (Venue::Lighter, "sim:lighter".into()),
            ],
            external_isolation: iso.clone(),
            max_snapshot_age_ms: 5_000,
        },
        &MainnetCutoverReadinessInput {
            live_binary_version: "trading-core@9f094b7".into(),
            config_version: "arb5_funding.toml@v5".into(),
            account_scope: vec![ak_bulk, ak_lighter],
            write_auth: MainnetWriteAuthorization {
                allow_mainnet_write: true,
                confirmation_token: MAINNET_WRITE_CONFIRMATION_TOKEN.into(),
            },
            operator_policy_count: 1,
            isolation_proof: iso,
            min_external_fence_token: 0,
            migration_report: &prod_mig,
            account_reconcile_reports: &clean_reports,
            now_ms: T0 + 250,
            max_evidence_age_ms: 60_000,
        },
        T0 + 250,
    )
    .unwrap();
    match dec {
        CutoverDecision::Refused { reasons } => {
            assert!(reasons
                .iter()
                .any(|r| r.contains("engine_state_db_identity_mismatch")));
            assert!(reasons
                .iter()
                .any(|r| r.contains("preflight_accounts_mismatch_with_readiness")));
        }
        CutoverDecision::Promoted { .. } => {
            panic!("mixed sim preflight + mainnet readiness MUST be refused")
        }
    }
    assert_eq!(coord.current_lease().owner, WriterOwner::None);
    assert_eq!(coord.current_lease().epoch, 2);
}

#[test]
fn p0_02_p1_01_p1_02_p1_03_atomic_promotion_uuid_missing_backup_and_stale_delta() {
    let dir = tempdir().unwrap();
    let (legacy_db, stop_json) = seed_rich_legacy_db(dir.path(), false);
    let mut prod_accts = BTreeMap::new();
    prod_accts.insert(Venue::Bulk, "acct-bulk-main".to_string());
    prod_accts.insert(Venue::Lighter, "acct-lighter-main".to_string());
    let prod_mig = drill_import_legacy_copy(&LegacyMigrationDrillRequest {
        legacy_db_path: legacy_db,
        legacy_stop_loss_path: stop_json,
        work_dir: dir.path().join("p0_02_prod"),
        environment: "mainnet_live".into(),
        strategy_instance_id: "funding_arb_5ex".into(),
        run_id: "run-atomic-1".into(),
        venue_accounts: prod_accts.clone(),
        cutover_ts_ms: T0,
    })
    .unwrap();

    let ak_bulk = AccountKey::normalized("mainnet_live", Venue::Bulk, "acct-bulk-main");
    let ak_lighter = AccountKey::normalized("mainnet_live", Venue::Lighter, "acct-lighter-main");
    let mainnet_accts = vec![ak_bulk.clone(), ak_lighter.clone()];

    let prod_bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO);
    let prod_lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    prod_bulk.set_account_id(Some("acct-bulk-main"));
    prod_lighter.set_account_id(Some("acct-lighter-main"));
    prod_bulk.set_time(T0 + 200);
    prod_lighter.set_time(T0 + 200);
    prod_bulk.set_position("SOL", SignedQty::from_f64_lossy(2.0).unwrap());
    prod_lighter.set_position("SOL", SignedQty::from_f64_lossy(-2.0).unwrap());
    let mut psb = prod_bulk.query_account_snapshot().unwrap();
    psb.open_orders.push(trading_core::model::SnapshotOpenOrder {
        exchange_order_id: "oid-rest-b".into(),
        client_order_id: Some("cid-rest-b".into()),
        symbol: "SOL".into(),
        side: Side::Buy,
        remaining_qty: Qty::from_int(1).unwrap(),
    });
    let psl = prod_lighter.query_account_snapshot().unwrap();

    let mut prod_engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_existing_file(&prod_mig.backup_manifest.migrated_core_db_path).unwrap(),
        Box::new(DrillObserver),
        T0 + 200,
    )
    .unwrap();
    prod_engine
        .register_gateway(Arc::new(prod_bulk.clone()))
        .unwrap();
    prod_engine
        .register_gateway(Arc::new(prod_lighter.clone()))
        .unwrap();

    let iso = ExternalHardIsolationProof {
        isolated_owner: WriterOwner::Legacy,
        stopped_instance_ids: vec!["legacy-atomic-1".into()],
        process_stopped_and_restart_disabled: true,
        write_credentials_revoked_or_egress_blocked: true,
        revocation_receipt_id: "rev-atomic-1".into(),
        external_fencing_token: 1,
        legacy_stop_loss_checked: true,
        legacy_stop_loss_tripped: false,
    };
    let clean_reports = vec![
        AccountReconcileReport {
            account: ak_bulk.clone(),
            checked_ms: T0 + 200,
            is_clean: true,
            new_risk_restricted: false,
            cancel_and_reduce_allowed: true,
            balance_status: BalanceReconcileStatus::Verified,
            balance_basis: BalanceBasis::WalletBalanceRealizedOnly,
            balance_scope: BalanceReconcileScope::PerCurrencyBalances,
            discrepancies: vec![],
        },
        AccountReconcileReport {
            account: ak_lighter.clone(),
            checked_ms: T0 + 200,
            is_clean: true,
            new_risk_restricted: false,
            cancel_and_reduce_allowed: true,
            balance_status: BalanceReconcileStatus::Verified,
            balance_basis: BalanceBasis::WalletBalanceRealizedOnly,
            balance_scope: BalanceReconcileScope::PerCurrencyBalances,
            discrepancies: vec![],
        },
    ];
    let preflight = CutoverPreflightInput {
        legacy_drain: LegacyDrainStatus {
            drain_mode_enabled: true,
            new_risk_stopped: true,
            active_writer_released: true,
            last_legacy_epoch: 1,
        },
        expected_positions: vec![
            (Venue::Bulk, "SOL".into(), SignedQty::from_f64_lossy(2.0).unwrap()),
            (Venue::Lighter, "SOL".into(), SignedQty::from_f64_lossy(-2.0).unwrap()),
        ],
        handover_orders: vec![HandoverOrderEntry {
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            client_order_id: "cid-rest-b".into(),
            exchange_order_id: Some("oid-rest-b".into()),
            status: OrderStatus::Resting,
            remaining_qty: Qty::from_int(1).unwrap(),
        }],
        live_snapshots: vec![psb.clone(), psl.clone()],
        required_venues: vec![Venue::Bulk, Venue::Lighter],
        expected_venue_accounts: vec![
            (Venue::Bulk, "acct-bulk-main".into()),
            (Venue::Lighter, "acct-lighter-main".into()),
        ],
        external_isolation: iso.clone(),
        max_snapshot_age_ms: 5_000,
    };
    let readiness_in = MainnetCutoverReadinessInput {
        live_binary_version: "trading-core@9f094b7".into(),
        config_version: "arb5_funding.toml@v5".into(),
        account_scope: mainnet_accts.clone(),
        write_auth: MainnetWriteAuthorization {
            allow_mainnet_write: true,
            confirmation_token: MAINNET_WRITE_CONFIRMATION_TOKEN.into(),
        },
        operator_policy_count: 1,
        isolation_proof: iso,
        min_external_fence_token: 0,
        migration_report: &prod_mig,
        account_reconcile_reports: &clean_reports,
        now_ms: T0 + 250,
        max_evidence_age_ms: 60_000,
    };

    // --- P0-02: Inject SQLite fault on `cutover_backup_bindings` -> ENTIRE promotion MUST roll back! ---
    let lease_db = dir.path().join("lease_atomic.db");
    let mut coord = CutoverCoordinator::open_file(&lease_db, WriterOwner::Legacy, T0).unwrap();
    coord.legacy_release_lease(1, "drain", T0 + 100).unwrap();
    {
        let raw = Connection::open(&lease_db).unwrap();
        raw.execute_batch(
            "CREATE TRIGGER fail_backup_bind BEFORE INSERT ON cutover_backup_bindings
             BEGIN SELECT RAISE(ABORT, 'injected_backup_bind_failure'); END;",
        )
        .unwrap();
    }
    let failed_dec = promote_mainnet_core_with_readiness(
        &mut coord,
        &prod_engine,
        &preflight,
        &readiness_in,
        T0 + 250,
    )
    .unwrap();
    assert!(matches!(failed_dec, CutoverDecision::Refused { .. }));
    // Lease MUST still be None/2 and mainnet opener MUST refuse!
    assert_eq!(coord.current_lease().owner, WriterOwner::None);
    assert_eq!(coord.current_lease().epoch, 2);
    assert!(CutoverCoordinator::open_existing_promoted_core(
        &lease_db,
        "mainnet_live",
        &mainnet_accts,
        Some(&prod_mig.backup_manifest.state_db_identity),
    )
    .is_err());

    // Drop trigger and complete real atomic promotion -> succeeds!
    {
        let raw = Connection::open(&lease_db).unwrap();
        raw.execute_batch("DROP TRIGGER fail_backup_bind;").unwrap();
    }
    let ok_dec = promote_mainnet_core_with_readiness(
        &mut coord,
        &prod_engine,
        &preflight,
        &readiness_in,
        T0 + 260,
    )
    .unwrap();
    assert_eq!(
        ok_dec,
        CutoverDecision::Promoted {
            new_owner: WriterOwner::TradingCore,
            new_epoch: 3
        }
    );

    // --- P1-01: Replace state DB at SAME path with fresh empty DB -> MUST be refused by database_uuid! ---
    let moved_db = dir.path().join("moved_original_state.db");
    let orig_path = prod_mig.backup_manifest.migrated_core_db_path.clone();
    drop(prod_engine);
    // Verify open_existing_file refuses missing path without creating it
    let missing_state = dir.path().join("missing_state.db");
    assert!(Storage::open_existing_file(&missing_state).is_err());
    assert!(!missing_state.exists());

    fs::rename(&orig_path, &moved_db).unwrap();
    let empty_replacement = Storage::open_file(&orig_path).unwrap();
    let replacement_id = empty_replacement.state_db_identity().unwrap();
    assert_ne!(replacement_id, prod_mig.backup_manifest.state_db_identity);
    assert!(
        CutoverCoordinator::open_existing_promoted_core(
            &lease_db,
            "mainnet_live",
            &mainnet_accts,
            Some(&replacement_id),
        )
        .is_err(),
        "empty replacement DB at same path MUST be rejected by internal database_uuid"
    );
    drop(empty_replacement);
    fs::remove_file(&orig_path).unwrap();
    fs::rename(&moved_db, &orig_path).unwrap();

    // Reopen real engine for P1-03 & P1-02 checks
    let mut prod_engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_existing_file(&orig_path).unwrap(),
        Box::new(DrillObserver),
        T0 + 300,
    )
    .unwrap();
    prod_engine
        .register_gateway(Arc::new(prod_bulk.clone()))
        .unwrap();
    prod_engine
        .register_gateway(Arc::new(prod_lighter.clone()))
        .unwrap();

    // --- P1-03: Verify delta once (rollback refused because core_new_risk_stopped=false),
    //     then record a 2nd post-cutover funding settlement -> old delta MUST NOT authorize rollback! ---
    prod_engine
        .on_event(CoreEvent::FundingSettlement(FundingSettlement {
            environment: "mainnet_live".into(),
            account_id: "acct-bulk-main".into(),
            venue: Venue::Bulk,
            settlement_id: "post-fund-1".into(),
            pair_id: Some("SOL:bulk:lighter".into()),
            symbol: "SOL".into(),
            amount_usd: Usd::from_dollars(1),
            settle_ts_ms: T0 + 400,
        }))
        .unwrap();
    prod_bulk.set_time(T0 + 500);
    prod_lighter.set_time(T0 + 500);
    let mut psb2 = prod_bulk.query_account_snapshot().unwrap();
    psb2.open_orders = psb.open_orders.clone();
    let psl2 = prod_lighter.query_account_snapshot().unwrap();

    let mut iso_core = ExternalHardIsolationProof {
        isolated_owner: WriterOwner::TradingCore,
        stopped_instance_ids: vec!["core-p103".into()],
        process_stopped_and_restart_disabled: true,
        write_credentials_revoked_or_egress_blocked: true,
        revocation_receipt_id: "rev-core-p103".into(),
        external_fencing_token: 2,
        legacy_stop_loss_checked: false,
        legacy_stop_loss_tripped: false,
    };
    if let Some(h) = coord.current_lease().holder_instance_id {
        iso_core.stopped_instance_ids.push(h);
    }
    let (_, rb_refused_risk) = attempt_reconciled_rollback_to_legacy(
        &mut coord,
        &prod_engine,
        &RollbackSafetyInput {
            manifest: &prod_mig.backup_manifest,
            expected_venue_accounts: &prod_accts,
            post_cutover_snapshots: &[psb2.clone(), psl2.clone()],
            now_ms: T0 + 550,
            max_snapshot_age_ms: 5_000,
        },
        &RollbackPreflightInput {
            core_new_risk_stopped: false, // refuses rollback after recording delta!
            expected_current_epoch: 3,
            live_snapshots: vec![psb2.clone(), psl2.clone()],
            required_venues: vec![Venue::Bulk, Venue::Lighter],
            expected_venue_accounts: vec![
                (Venue::Bulk, "acct-bulk-main".into()),
                (Venue::Lighter, "acct-lighter-main".into()),
            ],
            external_isolation: iso_core.clone(),
            max_snapshot_age_ms: 5_000,
        },
        "first_attempt_risk_not_stopped",
        T0 + 550,
    )
    .unwrap();
    assert!(matches!(rb_refused_risk, CutoverDecision::Refused { .. }));

    // Now a 2nd post-cutover funding settlement arrives!
    prod_engine
        .on_event(CoreEvent::FundingSettlement(FundingSettlement {
            environment: "mainnet_live".into(),
            account_id: "acct-bulk-main".into(),
            venue: Venue::Bulk,
            settlement_id: "post-fund-2".into(),
            pair_id: Some("SOL:bulk:lighter".into()),
            symbol: "SOL".into(),
            amount_usd: Usd::from_dollars(2),
            settle_ts_ms: T0 + 600,
        }))
        .unwrap();
    prod_bulk.set_time(T0 + 650);
    prod_lighter.set_time(T0 + 650);
    let mut psb3 = prod_bulk.query_account_snapshot().unwrap();
    psb3.open_orders = psb.open_orders.clone();
    let psl3 = prod_lighter.query_account_snapshot().unwrap();

    // Direct rollback using stale earlier delta verification MUST BE REFUSED!
    let stale_delta_rb = coord
        .attempt_rollback_to_legacy(
            &prod_engine,
            &RollbackPreflightInput {
                core_new_risk_stopped: true,
                expected_current_epoch: 3,
                live_snapshots: vec![psb3.clone(), psl3.clone()],
                required_venues: vec![Venue::Bulk, Venue::Lighter],
                expected_venue_accounts: vec![
                    (Venue::Bulk, "acct-bulk-main".into()),
                    (Venue::Lighter, "acct-lighter-main".into()),
                ],
                external_isolation: iso_core.clone(),
                max_snapshot_age_ms: 5_000,
            },
            "stale_delta_attempt",
            T0 + 700,
        )
        .unwrap();
    assert!(
        matches!(
            stale_delta_rb,
            CutoverDecision::Refused { ref reasons }
                if reasons.iter().any(|r| r.contains("post_cutover_delta_stale_ledger_changed"))
        ),
        "expected stale delta refusal, got {stale_delta_rb:?}"
    );

    // --- P1-02: Missing `cutover_backup_bindings` on a promoted mainnet epoch MUST refuse rollback! ---
    {
        let raw = Connection::open(&lease_db).unwrap();
        raw.execute("DELETE FROM cutover_backup_bindings WHERE epoch = 3", [])
            .unwrap();
    }
    let missing_backup_rb = coord
        .attempt_rollback_to_legacy(
            &prod_engine,
            &RollbackPreflightInput {
                core_new_risk_stopped: true,
                expected_current_epoch: 3,
                live_snapshots: vec![psb3, psl3],
                required_venues: vec![Venue::Bulk, Venue::Lighter],
                expected_venue_accounts: vec![
                    (Venue::Bulk, "acct-bulk-main".into()),
                    (Venue::Lighter, "acct-lighter-main".into()),
                ],
                external_isolation: iso_core,
                max_snapshot_age_ms: 5_000,
            },
            "missing_backup_binding_attempt",
            T0 + 750,
        )
        .unwrap();
    assert!(
        matches!(
            missing_backup_rb,
            CutoverDecision::Refused { ref reasons }
                if reasons.iter().any(|r| r.contains("missing_cutover_backup_binding_for_promoted_core"))
        ),
        "expected missing backup binding refusal, got {missing_backup_rb:?}"
    );
}

#[test]
fn round4_p1_01_p1_02_p1_03_p1_04_db_swap_late_backfill_corrupt_pre_cutover_and_dual_clock() {
    let dir = tempdir().unwrap();
    let (legacy_db, stop_json) = seed_rich_legacy_db(dir.path(), false);
    let mut prod_accts = BTreeMap::new();
    prod_accts.insert(Venue::Bulk, "acct-bulk-main".to_string());
    prod_accts.insert(Venue::Lighter, "acct-lighter-main".to_string());

    let mig_a = drill_import_legacy_copy(&LegacyMigrationDrillRequest {
        legacy_db_path: legacy_db.clone(),
        legacy_stop_loss_path: stop_json.clone(),
        work_dir: dir.path().join("r4_db_a"),
        environment: "mainnet_live".into(),
        strategy_instance_id: "funding_arb_5ex".into(),
        run_id: "run-r4-a".into(),
        venue_accounts: prod_accts.clone(),
        cutover_ts_ms: T0,
    })
    .unwrap();
    // Separate DB B with identical positions/accounts but DIFFERENT internal database_uuid!
    let mig_b = drill_import_legacy_copy(&LegacyMigrationDrillRequest {
        legacy_db_path: legacy_db,
        legacy_stop_loss_path: stop_json,
        work_dir: dir.path().join("r4_db_b"),
        environment: "mainnet_live".into(),
        strategy_instance_id: "funding_arb_5ex".into(),
        run_id: "run-r4-a".into(),
        venue_accounts: prod_accts.clone(),
        cutover_ts_ms: T0,
    })
    .unwrap();
    assert_ne!(
        mig_a.backup_manifest.state_db_identity,
        mig_b.backup_manifest.state_db_identity
    );

    let ak_bulk = AccountKey::normalized("mainnet_live", Venue::Bulk, "acct-bulk-main");
    let ak_lighter = AccountKey::normalized("mainnet_live", Venue::Lighter, "acct-lighter-main");
    let mainnet_accts = vec![ak_bulk.clone(), ak_lighter.clone()];

    let prod_bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO);
    let prod_lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    prod_bulk.set_account_id(Some("acct-bulk-main"));
    prod_lighter.set_account_id(Some("acct-lighter-main"));
    prod_bulk.set_time(T0 + 200);
    prod_lighter.set_time(T0 + 200);
    prod_bulk.set_position("SOL", SignedQty::from_f64_lossy(2.0).unwrap());
    prod_lighter.set_position("SOL", SignedQty::from_f64_lossy(-2.0).unwrap());
    let mut psb = prod_bulk.query_account_snapshot().unwrap();
    psb.open_orders.push(trading_core::model::SnapshotOpenOrder {
        exchange_order_id: "oid-rest-b".into(),
        client_order_id: Some("cid-rest-b".into()),
        symbol: "SOL".into(),
        side: Side::Buy,
        remaining_qty: Qty::from_int(1).unwrap(),
    });
    let psl = prod_lighter.query_account_snapshot().unwrap();

    let mut engine_a = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_existing_file(&mig_a.backup_manifest.migrated_core_db_path).unwrap(),
        Box::new(DrillObserver),
        T0 + 200,
    )
    .unwrap();
    engine_a.register_gateway(Arc::new(prod_bulk.clone())).unwrap();
    engine_a
        .register_gateway(Arc::new(prod_lighter.clone()))
        .unwrap();

    let mut engine_b = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_existing_file(&mig_b.backup_manifest.migrated_core_db_path).unwrap(),
        Box::new(DrillObserver),
        T0 + 200,
    )
    .unwrap();
    engine_b.register_gateway(Arc::new(prod_bulk.clone())).unwrap();
    engine_b
        .register_gateway(Arc::new(prod_lighter.clone()))
        .unwrap();

    let iso = ExternalHardIsolationProof {
        isolated_owner: WriterOwner::Legacy,
        stopped_instance_ids: vec!["legacy-r4-1".into()],
        process_stopped_and_restart_disabled: true,
        write_credentials_revoked_or_egress_blocked: true,
        revocation_receipt_id: "rev-r4-1".into(),
        external_fencing_token: 1,
        legacy_stop_loss_checked: true,
        legacy_stop_loss_tripped: false,
    };
    let clean_reports = vec![
        AccountReconcileReport {
            account: ak_bulk.clone(),
            checked_ms: T0 + 200,
            is_clean: true,
            new_risk_restricted: false,
            cancel_and_reduce_allowed: true,
            balance_status: BalanceReconcileStatus::Verified,
            balance_basis: BalanceBasis::WalletBalanceRealizedOnly,
            balance_scope: BalanceReconcileScope::PerCurrencyBalances,
            discrepancies: vec![],
        },
        AccountReconcileReport {
            account: ak_lighter.clone(),
            checked_ms: T0 + 200,
            is_clean: true,
            new_risk_restricted: false,
            cancel_and_reduce_allowed: true,
            balance_status: BalanceReconcileStatus::Verified,
            balance_basis: BalanceBasis::WalletBalanceRealizedOnly,
            balance_scope: BalanceReconcileScope::PerCurrencyBalances,
            discrepancies: vec![],
        },
    ];
    let preflight = CutoverPreflightInput {
        legacy_drain: LegacyDrainStatus {
            drain_mode_enabled: true,
            new_risk_stopped: true,
            active_writer_released: true,
            last_legacy_epoch: 1,
        },
        expected_positions: vec![
            (Venue::Bulk, "SOL".into(), SignedQty::from_f64_lossy(2.0).unwrap()),
            (Venue::Lighter, "SOL".into(), SignedQty::from_f64_lossy(-2.0).unwrap()),
        ],
        handover_orders: vec![HandoverOrderEntry {
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            client_order_id: "cid-rest-b".into(),
            exchange_order_id: Some("oid-rest-b".into()),
            status: OrderStatus::Resting,
            remaining_qty: Qty::from_int(1).unwrap(),
        }],
        live_snapshots: vec![psb.clone(), psl.clone()],
        required_venues: vec![Venue::Bulk, Venue::Lighter],
        expected_venue_accounts: vec![
            (Venue::Bulk, "acct-bulk-main".into()),
            (Venue::Lighter, "acct-lighter-main".into()),
        ],
        external_isolation: iso.clone(),
        max_snapshot_age_ms: 5_000,
    };
    let readiness_in = MainnetCutoverReadinessInput {
        live_binary_version: "trading-core@6ec1b29".into(),
        config_version: "arb5_funding.toml@v5".into(),
        account_scope: mainnet_accts,
        write_auth: MainnetWriteAuthorization {
            allow_mainnet_write: true,
            confirmation_token: MAINNET_WRITE_CONFIRMATION_TOKEN.into(),
        },
        operator_policy_count: 1,
        isolation_proof: iso,
        min_external_fence_token: 0,
        migration_report: &mig_a,
        account_reconcile_reports: &clean_reports,
        now_ms: T0 + 250,
        max_evidence_age_ms: 60_000,
    };

    let lease_db = dir.path().join("lease_r4.db");
    let mut coord = CutoverCoordinator::open_file(&lease_db, WriterOwner::Legacy, T0).unwrap();
    coord.legacy_release_lease(1, "drain", T0 + 100).unwrap();

    // --- P1-04: Dual clock test (readiness.now_ms = T0+250, actual promotion now_ms = T0+90_000) -> REFUSED! ---
    prod_bulk.set_time(T0 + 90_000);
    prod_lighter.set_time(T0 + 90_000);
    let mut psb_90s = prod_bulk.query_account_snapshot().unwrap();
    psb_90s.open_orders = psb.open_orders.clone();
    let psl_90s = prod_lighter.query_account_snapshot().unwrap();
    let mut preflight_90s = preflight.clone();
    preflight_90s.live_snapshots = vec![psb_90s, psl_90s];
    let dec_expired = promote_mainnet_core_with_readiness(
        &mut coord,
        &engine_a,
        &preflight_90s,
        &readiness_in,
        T0 + 90_000,
    )
    .unwrap();
    assert!(
        matches!(
            dec_expired,
            CutoverDecision::Refused { ref reasons }
                if reasons.iter().any(|r| r.contains("stale_or_invalid_reconcile_report"))
        ),
        "expired readiness at actual promotion clock MUST be refused, got {dec_expired:?}"
    );
    assert_eq!(coord.current_lease().owner, WriterOwner::None);

    // --- P1-03: Corrupt backup_legacy.db BEFORE promotion -> MUST BE REFUSED! ---
    let saved_backup = fs::read(&mig_a.backup_manifest.backup_legacy_db_path).unwrap();
    fs::write(&mig_a.backup_manifest.backup_legacy_db_path, b"CORRUPTED_BEFORE_PROMOTE").unwrap();
    prod_bulk.set_time(T0 + 250);
    prod_lighter.set_time(T0 + 250);
    let dec_corrupt = promote_mainnet_core_with_readiness(
        &mut coord,
        &engine_a,
        &preflight,
        &readiness_in,
        T0 + 250,
    )
    .unwrap();
    assert!(
        matches!(
            dec_corrupt,
            CutoverDecision::Refused { ref reasons }
                if reasons.iter().any(|r| r.contains("pre_cutover_backup_missing_or_corrupted"))
        ),
        "corrupted pre-cutover backup MUST refuse promotion, got {dec_corrupt:?}"
    );
    assert_eq!(coord.current_lease().owner, WriterOwner::None);
    // Restore intact backup and complete real promotion!
    fs::write(&mig_a.backup_manifest.backup_legacy_db_path, &saved_backup).unwrap();
    let dec_ok = promote_mainnet_core_with_readiness(
        &mut coord,
        &engine_a,
        &preflight,
        &readiness_in,
        T0 + 250,
    )
    .unwrap();
    assert_eq!(
        dec_ok,
        CutoverDecision::Promoted {
            new_owner: WriterOwner::TradingCore,
            new_epoch: 3
        }
    );

    // --- P1-01: Swapped DB B (different database_uuid, same positions/accounts) MUST refuse rollback! ---
    let mut iso_core = ExternalHardIsolationProof {
        isolated_owner: WriterOwner::TradingCore,
        stopped_instance_ids: vec!["core-r4".into()],
        process_stopped_and_restart_disabled: true,
        write_credentials_revoked_or_egress_blocked: true,
        revocation_receipt_id: "rev-core-r4".into(),
        external_fencing_token: 2,
        legacy_stop_loss_checked: false,
        legacy_stop_loss_tripped: false,
    };
    if let Some(h) = coord.current_lease().holder_instance_id {
        iso_core.stopped_instance_ids.push(h);
    }
    let rb_input_b = RollbackPreflightInput {
        core_new_risk_stopped: true,
        expected_current_epoch: 3,
        live_snapshots: vec![psb.clone(), psl.clone()],
        required_venues: vec![Venue::Bulk, Venue::Lighter],
        expected_venue_accounts: vec![
            (Venue::Bulk, "acct-bulk-main".into()),
            (Venue::Lighter, "acct-lighter-main".into()),
        ],
        external_isolation: iso_core.clone(),
        max_snapshot_age_ms: 5_000,
    };
    let dec_swap_b = coord
        .attempt_rollback_to_legacy(&engine_b, &rb_input_b, "swapped_db_b", T0 + 300)
        .unwrap();
    assert!(
        matches!(
            dec_swap_b,
            CutoverDecision::Refused { ref reasons }
                if reasons.iter().any(|r| r.contains("rollback_state_db_identity_mismatch"))
        ),
        "swapped DB B MUST be rejected on rollback, got {dec_swap_b:?}"
    );
    let safety_b = verify_post_cutover_rollback_safety(
        &engine_b,
        &RollbackSafetyInput {
            manifest: &mig_a.backup_manifest,
            expected_venue_accounts: &prod_accts,
            post_cutover_snapshots: &[psb.clone(), psl.clone()],
            now_ms: T0 + 300,
            max_snapshot_age_ms: 5_000,
        },
    )
    .unwrap();
    assert!(!safety_b.safe_to_rollback);
    assert!(safety_b
        .blocking_reasons
        .iter()
        .any(|r| r.contains("rollback_engine_state_db_identity_mismatch")));

    // --- P1-02: Late-arriving funding settlement with settle_ts_ms = T0 - 1 (< cutover_ts_ms)
    //     MUST invalidate earlier delta verification AND appear in PostCutoverDeltaBundle! ---
    let (_, rb_first) = attempt_reconciled_rollback_to_legacy(
        &mut coord,
        &engine_a,
        &RollbackSafetyInput {
            manifest: &mig_a.backup_manifest,
            expected_venue_accounts: &prod_accts,
            post_cutover_snapshots: &[psb.clone(), psl.clone()],
            now_ms: T0 + 550,
            max_snapshot_age_ms: 5_000,
        },
        &RollbackPreflightInput {
            core_new_risk_stopped: false, // verify & record delta, refuse rollback
            ..rb_input_b.clone()
        },
        "first_delta_verify",
        T0 + 550,
    )
    .unwrap();
    assert!(matches!(rb_first, CutoverDecision::Refused { .. }));

    // Late REST backfill arrives AFTER cutover & after first verification, with settle_ts_ms = T0 - 1!
    engine_a
        .on_event(CoreEvent::FundingSettlement(FundingSettlement {
            environment: "mainnet_live".into(),
            account_id: "acct-bulk-main".into(),
            venue: Venue::Bulk,
            settlement_id: "late-backfill-settle-before-t0".into(),
            pair_id: Some("SOL:bulk:lighter".into()),
            symbol: "SOL".into(),
            amount_usd: Usd::from_dollars(5),
            settle_ts_ms: T0 - 1,
        }))
        .unwrap();

    // Reusing the earlier delta authorization MUST BE REFUSED!
    let dec_late = coord
        .attempt_rollback_to_legacy(&engine_a, &rb_input_b, "stale_after_late_backfill", T0 + 600)
        .unwrap();
    assert!(
        matches!(
            dec_late,
            CutoverDecision::Refused { ref reasons }
                if reasons.iter().any(|r| r.contains("post_cutover_delta_stale_ledger_changed"))
        ),
        "late backfill with settle_ts_ms < cutover_ts_ms MUST invalidate old delta, got {dec_late:?}"
    );

    // Re-running verify_post_cutover_rollback_safety MUST capture the late settlement in delta bundle!
    let safety_late = verify_post_cutover_rollback_safety(
        &engine_a,
        &RollbackSafetyInput {
            manifest: &mig_a.backup_manifest,
            expected_venue_accounts: &prod_accts,
            post_cutover_snapshots: &[psb, psl],
            now_ms: T0 + 600,
            max_snapshot_age_ms: 5_000,
        },
    )
    .unwrap();
    assert!(safety_late.safe_to_rollback);
    assert_eq!(safety_late.post_cutover_funding_count, 1);
    assert_eq!(
        safety_late.delta_bundle.unwrap().post_cutover_funding[0].settlement_id,
        "late-backfill-settle-before-t0"
    );
}
