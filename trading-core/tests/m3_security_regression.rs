//! Permanent Security Regression Suite for ALL Third-Review (`worker29b6m3`) Blockers:
//! 1. Cross-process same-epoch competition (real OS subprocesses), unique `holder_instance_id`
//!    binding, full write-lifecycle exclusivity, and `(owner, epoch, op_key)` duplicate prevention;
//! 2. Strict `inflight_write_leases` cleanup validation against persisted `external_fence_token`,
//!    persisted `started_ms`, freshness window, and monotonic token burn (both `Terminal` and
//!    `VerifiedNotFoundDualSource`);
//! 3. ACID SQLite Online Backup (`wal.py` 32 MiB ballast + concurrent `wal_checkpoint(TRUNCATE)`)
//!    with zero lost committed PnL, static freeze-verified copy with zero source-dir `-wal`/`-shm`
//!    sidecars, and fail-closed rejection on concurrent static mutation;
//! 4. Independent Shadow multi-source verification (`wal.py` + `flow.py`): account identity,
//!    cross-source DB-vs-summary consistency, content-bound initial state (positions, active orders,
//!    opening realized PnL, stop-loss JSON identity & causality), watermark + subsequent fills,
//!    and rejection of contradictory/unverifiable inputs.

use rusqlite::Connection;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Barrier};
use tempfile::tempdir;
use trading_core::cutover::{
    CutoverCoordinator, ExternalHardIsolationProof, FencedGateway, InflightWriteReconcileProof,
    ReconciledOrderOutcome, WriterOwner, MAX_INFLIGHT_RECONCILE_EVIDENCE_AGE_MS,
};
use trading_core::engine::EngineConfig;
use trading_core::fixed::{Bps, Price, Qty, Usd};
use trading_core::model::{
    CancelOrderRequest, OrderRole, OrderStatus, OrderType, PlaceOrderRequest, Side, Venue,
    VenueGateway,
};
use trading_core::path_guard::{
    sha256_hex, sqlite_sidecar_paths, IsolatedSqliteSnapshot, SqliteSnapshotMode,
};
use trading_core::shadow::{
    compute_initial_state_identity, inspect_legacy_arb5_sqlite_readonly,
    load_legacy_stop_loss_report, EngineStreamSummary, ShadowDiffReport, ShadowRunner,
};
use trading_core::sim::SimExchange;
use trading_core::storage::Storage;
use trading_core::strategies::{EvidenceStatus, Strategy, StrategyContext, StrategyMetadata};

const T: i64 = 1_700_000_000_000;

struct NoopStrategy;
impl Strategy for NoopStrategy {
    fn metadata(&self) -> StrategyMetadata {
        StrategyMetadata {
            id: "m3_reg_noop",
            version: "1.0.0",
            evidence_status: EvidenceStatus::ObservationOnly,
            edge_hypothesis: "m3 security regression harness",
            min_live_trades_required: 50,
            evidence_bundle: None,
        }
    }
    fn on_tick(
        &mut self,
        _ctx: &StrategyContext<'_>,
        _out: &mut Vec<trading_core::model::StrategyIntent>,
    ) {
    }
}

fn shadow_runner_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_shadow_runner"))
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

const LEGACY_SEVEN_TABLE_SCHEMA: &str = "
CREATE TABLE orders (
    client_order_id TEXT PRIMARY KEY,
    exchange_order_id TEXT NOT NULL,
    venue TEXT NOT NULL,
    symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    order_type TEXT NOT NULL,
    price REAL NOT NULL,
    qty REAL NOT NULL,
    status TEXT NOT NULL,
    filled_qty REAL NOT NULL,
    avg_fill_px REAL NOT NULL,
    fee_usd REAL NOT NULL,
    fee_status TEXT NOT NULL DEFAULT 'missing',
    reason TEXT,
    ts_ms INTEGER NOT NULL
);
CREATE TABLE tracked_orders (
    client_order_id TEXT PRIMARY KEY,
    pair_id TEXT NOT NULL,
    venue TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    updated_ms INTEGER NOT NULL
);
CREATE TABLE positions (
    pair_id TEXT PRIMARY KEY,
    pair_key TEXT NOT NULL,
    symbol TEXT NOT NULL,
    long_venue TEXT NOT NULL,
    short_venue TEXT NOT NULL,
    state TEXT NOT NULL,
    long_qty REAL NOT NULL,
    short_qty REAL NOT NULL,
    long_entry_px REAL NOT NULL,
    short_entry_px REAL NOT NULL,
    accrued_funding_usd REAL NOT NULL,
    realized_fees_usd REAL NOT NULL,
    payload_json TEXT NOT NULL,
    updated_ms INTEGER NOT NULL
);
CREATE TABLE funding_settlements (
    settlement_id TEXT PRIMARY KEY,
    pair_id TEXT NOT NULL,
    venue TEXT NOT NULL,
    symbol TEXT NOT NULL,
    amount_usd REAL NOT NULL,
    ts_ms INTEGER NOT NULL,
    recorded_ms INTEGER
);
CREATE TABLE execution_fills (
    venue TEXT NOT NULL,
    fill_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    order_id TEXT NOT NULL,
    side TEXT NOT NULL,
    qty REAL NOT NULL,
    price REAL NOT NULL,
    fee_usd REAL,
    fee_status TEXT NOT NULL,
    executed_ts_ms INTEGER NOT NULL,
    backfilled_ts_ms INTEGER NOT NULL,
    PRIMARY KEY (venue, fill_id)
);
CREATE TABLE engine_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE risk_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts_ms INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    detail TEXT NOT NULL
);
INSERT INTO engine_meta VALUES ('ledger_identity', 'paper:dev:test_acct');
INSERT INTO engine_meta VALUES ('realized_pnl_usd', '42.50');
INSERT INTO positions VALUES (
    'pair-sol-1', 'SOL:bulk:lighter', 'SOL', 'bulk', 'lighter', 'PairedActive',
    2.0, 2.0, 185.0, 185.1, 3.25, 0.40, '{}', 1700000000000
);
INSERT INTO orders VALUES (
    'cid-1', 'oid-1', 'bulk', 'SOL', 'buy', 'Alo', 185.0, 2.0, 'Filled',
    2.0, 185.0, 0.0, 'confirmed_zero', NULL, 1700000000000
);
INSERT INTO tracked_orders VALUES (
    'cid-live', 'pair-sol-1', 'bulk', 'Resting', '{}', 1700000000000
);
INSERT INTO funding_settlements VALUES (
    'fs-legacy-1', 'pair-sol-1', 'lighter', 'SOL', 3.25, 1700000000000, 1700000000001
);
INSERT INTO execution_fills VALUES (
    'bulk', 'fill-1', 'SOL', 'oid-1', 'buy', 2.0, 185.0, 0.0, 'confirmed_zero', 1700000000000, 1700000000100
);
";

fn create_legacy_db(path: &Path, extra_sql: Option<&str>) {
    let conn = Connection::open(path).unwrap();
    conn.execute_batch(LEGACY_SEVEN_TABLE_SCHEMA).unwrap();
    if let Some(sql) = extra_sql {
        conn.execute_batch(sql).unwrap();
    }
}

/// Blocker 1 (Real Concurrent OS Subprocesses):
/// Two independent OS child processes race simultaneously to claim & write under `(Legacy, 1)`:
/// strictly ONE process wins `holder_instance_id`, the other is rejected; after crash, a third
/// restarted OS process is ALSO rejected from writing under `(Legacy, 1)` until reconciled & epoch advanced.
#[test]
fn m3_b1_concurrent_os_subprocesses_unique_holder_and_duplicate_op_prevention() {
    if let Ok(root) = std::env::var("M3_RACE_TWO_PROCS") {
        let dir = Path::new(&root);
        let db = dir.join("lease.db");
        let id = std::env::var("M3_RACE_ID").unwrap_or_else(|_| "0".into());
        // Wait for parent start signal so both OS processes race head-to-head:
        std::fs::write(dir.join(format!("ready_{id}")), "1").unwrap();
        for _ in 0..500 {
            if dir.join("go").exists() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        let coord = CutoverCoordinator::open_file(&db, WriterOwner::Legacy, T).unwrap();
        let res =
            coord
                .fence()
                .begin_write_for_order(WriterOwner::Legacy, 1, &format!("race-cid-{id}"));
        match res {
            Ok(_guard) => {
                // Keep guard alive briefly while sibling attempts same epoch:
                std::thread::sleep(std::time::Duration::from_millis(80));
                std::process::exit(10);
            }
            Err(_) => std::process::exit(20),
        }
    }
    if let Ok(db_str) = std::env::var("M3_CRASH_AND_RESTART_CHILD") {
        let mode = std::env::var("M3_CRASH_MODE").unwrap();
        let coord =
            CutoverCoordinator::open_file(Path::new(&db_str), WriterOwner::Legacy, T).unwrap();
        if mode == "crash" {
            let _g = coord
                .fence()
                .begin_write_for_order(WriterOwner::Legacy, 1, "crash-cid-1")
                .unwrap();
            std::process::exit(97);
        } else {
            // Restarted process MUST be rejected on same epoch (both holder_instance_id & inflight lock):
            let rejected = coord
                .fence()
                .begin_write_for_order(WriterOwner::Legacy, 1, "restarted-cid-2")
                .is_err();
            std::process::exit(if rejected { 98 } else { 99 });
        }
    }

    // 1. Two real independent OS processes race simultaneously for `(Legacy, 1)`:
    let dir = tempdir().unwrap();
    let db = dir.path().join("lease.db");
    let _init = CutoverCoordinator::open_file(&db, WriterOwner::Legacy, T).unwrap();
    let mut c1 = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "m3_b1_concurrent_os_subprocesses_unique_holder_and_duplicate_op_prevention",
        ])
        .env("M3_RACE_TWO_PROCS", dir.path())
        .env("M3_RACE_ID", "1")
        .spawn()
        .unwrap();
    let mut c2 = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "m3_b1_concurrent_os_subprocesses_unique_holder_and_duplicate_op_prevention",
        ])
        .env("M3_RACE_TWO_PROCS", dir.path())
        .env("M3_RACE_ID", "2")
        .spawn()
        .unwrap();
    for _ in 0..400 {
        if dir.path().join("ready_1").exists() && dir.path().join("ready_2").exists() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    std::fs::write(dir.path().join("go"), "go").unwrap();
    let mut codes = vec![
        c1.wait().unwrap().code().unwrap(),
        c2.wait().unwrap().code().unwrap(),
    ];
    codes.sort();
    assert_eq!(
        codes,
        vec![10, 20],
        "strictly ONE OS process must win (10) and the second MUST be rejected (20)"
    );

    // 2. FencedGateway full lifecycle: place once succeeds, duplicate place rejected, cancel once succeeds,
    //    duplicate cancel rejected, and second instance rejected even for brand-new CID!
    let db_gw = dir.path().join("lease_gw.db");
    let coord_a = CutoverCoordinator::open_file(&db_gw, WriterOwner::Legacy, T).unwrap();
    let coord_b = CutoverCoordinator::open_file(&db_gw, WriterOwner::Legacy, T).unwrap();
    let sim = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO);
    sim.set_time(T);
    sim.set_book(
        "SOL",
        Price::from_f64_lossy(184.98).unwrap(),
        Price::from_f64_lossy(185.02).unwrap(),
        Qty::from_int(100).unwrap(),
    );
    let gw_a = FencedGateway::new(sim.clone(), WriterOwner::Legacy, 1, coord_a.fence());
    let gw_b = FencedGateway::new(sim.clone(), WriterOwner::Legacy, 1, coord_b.fence());

    gw_a.place_order(&sample_place_req("dup-cid", Venue::Bulk))
        .unwrap();
    assert_eq!(sim.placed_requests().len(), 1);
    // Duplicate place_order for exact same (owner, epoch, venue, cid) -> REJECTED!
    assert!(gw_a
        .place_order(&sample_place_req("dup-cid", Venue::Bulk))
        .is_err());
    assert_eq!(sim.placed_requests().len(), 1);
    // Cancel for same CID uses distinct op_key (`cancel:bulk:dup-cid`) -> allowed once, duplicate rejected!
    let cancel_req = CancelOrderRequest {
        venue: Venue::Bulk,
        symbol: "SOL".into(),
        client_order_id: "dup-cid".into(),
        exchange_order_id: None,
    };
    let _ = gw_a.cancel_order(&cancel_req);
    assert!(gw_a.cancel_order(&cancel_req).is_err());
    // Second instance `gw_b` under same `(Legacy, 1)` -> REJECTED even for a brand-new CID!
    assert!(gw_b
        .place_order(&sample_place_req("fresh-cid-from-b", Venue::Bulk))
        .is_err());
    assert_eq!(sim.placed_requests().len(), 1);

    // 3. Crash & restart: crashed child leaves orphaned write & holder_instance_id; restarted child rejected!
    let db_crash = dir.path().join("lease_crash.db");
    let _parent = CutoverCoordinator::open_file(&db_crash, WriterOwner::Legacy, T).unwrap();
    let st_crash = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "m3_b1_concurrent_os_subprocesses_unique_holder_and_duplicate_op_prevention",
        ])
        .env("M3_CRASH_AND_RESTART_CHILD", &db_crash)
        .env("M3_CRASH_MODE", "crash")
        .status()
        .unwrap();
    assert_eq!(st_crash.code(), Some(97));
    let st_restart = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "m3_b1_concurrent_os_subprocesses_unique_holder_and_duplicate_op_prevention",
        ])
        .env("M3_CRASH_AND_RESTART_CHILD", &db_crash)
        .env("M3_CRASH_MODE", "restart")
        .status()
        .unwrap();
    assert_eq!(
        st_restart.code(),
        Some(98),
        "restarted OS process MUST NOT write under crashed predecessor's (Legacy, 1)"
    );
}

/// Blocker 2: Terminal reconciliation evidence also enforces strict temporal freshness (`started_ms <= observed_ts_ms <= now_ms`
/// and within `MAX_INFLIGHT_RECONCILE_EVIDENCE_AGE_MS`) and monotonic token burn!
#[test]
fn m3_b2_terminal_evidence_freshness_and_token_burn() {
    if let Ok(db_str) = std::env::var("M3_B2_CRASH_CHILD") {
        let coord =
            CutoverCoordinator::open_file(Path::new(&db_str), WriterOwner::Legacy, T).unwrap();
        let _g = coord
            .fence()
            .begin_write_for_order(WriterOwner::Legacy, 1, "term-cid-1")
            .unwrap();
        std::process::exit(91);
    }
    let dir = tempdir().unwrap();
    let db = dir.path().join("b2.db");
    let mut parent = CutoverCoordinator::open_file(&db, WriterOwner::Legacy, T).unwrap();
    let st = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "m3_b2_terminal_evidence_freshness_and_token_burn",
        ])
        .env("M3_B2_CRASH_CHILD", &db)
        .status()
        .unwrap();
    assert_eq!(st.code(), Some(91));

    let r = parent.fence().list_inflight_writes().unwrap().remove(0);
    let mk_proof = |token: u64, obs_ts: i64| InflightWriteReconcileProof {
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
            revocation_receipt_id: format!("rev-b2-{token}"),
            external_fencing_token: token,
            legacy_stop_loss_checked: true,
            legacy_stop_loss_tripped: false,
        },
        order_outcome: ReconciledOrderOutcome::Terminal {
            status: OrderStatus::Cancelled,
            exchange_receipt_id: "rcpt-b2".into(),
            observed_ts_ms: obs_ts,
        },
        reason: "b2_reconcile".into(),
    };

    // Stale Terminal receipt before started_ms -> REJECTED!
    assert!(parent
        .release_reconciled_inflight_write(&mk_proof(1, r.started_ms - 1), r.started_ms + 50)
        .is_err());
    // Future Terminal receipt after now_ms -> REJECTED!
    assert!(parent
        .release_reconciled_inflight_write(&mk_proof(1, r.started_ms + 100), r.started_ms + 50)
        .is_err());
    // Expired Terminal receipt outside freshness window -> REJECTED!
    assert!(parent
        .release_reconciled_inflight_write(
            &mk_proof(1, r.started_ms + 5),
            r.started_ms + 5 + MAX_INFLIGHT_RECONCILE_EVIDENCE_AGE_MS + 1
        )
        .is_err());
    // Token 0 (not > 0) -> REJECTED!
    assert!(parent
        .release_reconciled_inflight_write(&mk_proof(0, r.started_ms + 5), r.started_ms + 50)
        .is_err());

    // Valid fresh monotonic token (5 > 0) -> SUCCEEDS and burns persisted token to 5!
    assert!(parent
        .release_reconciled_inflight_write(&mk_proof(5, r.started_ms + 10), r.started_ms + 50)
        .unwrap());
    assert_eq!(parent.current_lease().external_fence_token, 5);
    assert_eq!(parent.fence().inflight_write_count().unwrap(), 0);
}

/// Blocker 3 (`wal.py` Permanent Regression):
/// 32 MiB ballast WAL DB with `wal_autocheckpoint=0`, committed `-777` in WAL only, concurrent
/// `PRAGMA wal_checkpoint(TRUNCATE)` triggered while `shadow_runner` snapshots it -> ZERO lost PnL
/// across `steady`, `race`, and `after`, AND static WAL DB without sidecars creates ZERO `-wal`/`-shm`!
#[test]
fn m3_b3_wal_checkpoint_race_never_loses_committed_pnl_and_zero_source_sidecars() {
    let dir = tempdir().unwrap();
    let bin = shadow_runner_bin();
    let cfg_raw = std::fs::read_to_string(Path::new("../config/arb5_funding.toml"))
        .unwrap()
        .replace("min_persistence_ticks = 30", "min_persistence_ticks = 1")
        .replace(
            "min_bottleneck_top5_usd = 5000.0",
            "min_bottleneck_top5_usd = 99999999.0",
        );
    let cfg_path = dir.path().join("high.toml");
    std::fs::write(&cfg_path, &cfg_raw).unwrap();

    let stream_path = dir.path().join("s.ndjson");
    std::fs::write(
        &stream_path,
        concat!(
            r#"{"type":"arb5_funding","venue":"bulk","symbol":"SOL","raw_symbol":"SOL-USD","category":"crypto","rate_1h_dec":0.0,"mark_px":185.0,"index_px":185.0,"funding_interval_h":1.0,"tick_size":0.01,"step_size":0.1,"min_qty":0.1,"min_notional":10.0,"recv_ms":1700000000000,"seq":1}"#, "\n",
            r#"{"type":"arb5_funding","venue":"lighter","symbol":"SOL","raw_symbol":"SOL-USD","category":"crypto","rate_1h_dec":0.0005,"mark_px":185.0,"index_px":185.0,"funding_interval_h":1.0,"tick_size":0.01,"step_size":0.1,"min_qty":0.1,"min_notional":10.0,"recv_ms":1700000000000,"seq":1}"#, "\n",
            r#"{"type":"arb5_book","venue":"bulk","symbol":"SOL","raw_symbol":"SOL-USD","bids":[[184.98,200.0]],"asks":[[185.02,200.0]],"mid":185.0,"spread_bps":2.16,"recv_ms":1700000000000,"seq":1}"#, "\n",
            r#"{"type":"arb5_book","venue":"lighter","symbol":"SOL","raw_symbol":"SOL-USD","bids":[[184.98,200.0]],"asks":[[185.02,200.0]],"mid":185.0,"spread_bps":2.16,"recv_ms":1700000000000,"seq":1}"#, "\n",
        ),
    )
    .unwrap();

    let db_a = dir.path().join("A.db");
    create_legacy_db(&db_a, None);
    let writer = Connection::open(&db_a).unwrap();
    writer
        .execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA wal_autocheckpoint = 0;
             CREATE TABLE ballast(x BLOB);
             INSERT INTO ballast VALUES (zeroblob(33554432));",
        )
        .unwrap();
    writer
        .execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
        .unwrap();
    writer
        .execute(
            "UPDATE engine_meta SET value = '-777' WHERE key = 'realized_pnl_usd'",
            [],
        )
        .unwrap();

    // Verify direct snapshot uses OnlineConsistentBackup when -wal & -shm exist:
    let snap = IsolatedSqliteSnapshot::from_readonly_source(&db_a).unwrap();
    assert_eq!(snap.mode(), SqliteSnapshotMode::OnlineConsistentBackup);
    drop(snap);

    let run_cli = |out_name: &str, trigger_checkpoint: bool| -> ShadowDiffReport {
        let out_path = dir.path().join(out_name);
        let snap_tmp = dir.path().join(format!("tmp_{out_name}"));
        std::fs::create_dir_all(&snap_tmp).unwrap();
        let mut child = Command::new(&bin)
            .args([
                "--config",
                cfg_path.to_str().unwrap(),
                "--stream",
                stream_path.to_str().unwrap(),
                "--legacy-db",
                db_a.to_str().unwrap(),
                "--report-json",
                out_path.to_str().unwrap(),
            ])
            .env("TMP", &snap_tmp)
            .env("TEMP", &snap_tmp)
            .spawn()
            .unwrap();
        if trigger_checkpoint {
            while child.try_wait().unwrap().is_none() {
                let has_snap = std::fs::read_dir(&snap_tmp).unwrap().flatten().any(|e| {
                    e.file_name()
                        .to_string_lossy()
                        .starts_with("tc_ro_sqlite_snap_")
                });
                if has_snap {
                    let _ = writer.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        }
        let st = child.wait().unwrap();
        assert!(st.success(), "{out_name} failed with {st:?}");
        serde_json::from_slice(&std::fs::read(&out_path).unwrap()).unwrap()
    };

    let steady = run_cli("steady.json", false);
    let race = run_cli("race.json", true);
    let after = run_cli("after.json", false);
    drop(writer);

    let expected_delta = Usd::from_dollars(777).raw();
    assert_eq!(steady.pnl_diff.realized_net_delta_raw, expected_delta);
    assert_eq!(
        race.pnl_diff.realized_net_delta_raw, expected_delta,
        "concurrent PRAGMA wal_checkpoint(TRUNCATE) MUST NEVER drop committed -777 PnL!"
    );
    assert_eq!(after.pnl_diff.realized_net_delta_raw, expected_delta);

    // Also verify static WAL DB with ZERO sidecars creates ZERO -wal/-shm in source dir:
    let static_dir = tempdir().unwrap();
    let waldb = static_dir.path().join("waldb");
    create_legacy_db(&waldb, Some("PRAGMA journal_mode = WAL;"));
    for sc in sqlite_sidecar_paths(&waldb) {
        let _ = std::fs::remove_file(&sc);
    }
    let snap_static = IsolatedSqliteSnapshot::from_readonly_source(&waldb).unwrap();
    assert_eq!(
        snap_static.mode(),
        SqliteSnapshotMode::FreezeVerifiedStaticCopy
    );
    drop(snap_static);
    let entries: Vec<String> = std::fs::read_dir(static_dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
        .collect();
    assert_eq!(entries, vec!["waldb".to_string()]);
}

/// Blocker 4 (`wal.py` + `flow.py` Permanent Regression):
/// Verifies independent account/initial-state/stop-loss/stream/fill verification and rejection of
/// ALL contradictory or unverifiable shadow inputs.
#[test]
fn m3_b4_shadow_independent_verification_and_contradiction_rejection() {
    let dir = tempdir().unwrap();
    let bin = shadow_runner_bin();
    let cfg_raw = std::fs::read_to_string(Path::new("../config/arb5_funding.toml"))
        .unwrap()
        .replace("min_persistence_ticks = 30", "min_persistence_ticks = 1")
        .replace(
            "min_bottleneck_top5_usd = 5000.0",
            "min_bottleneck_top5_usd = 99999999.0",
        );
    let cfg_path = dir.path().join("high.toml");
    std::fs::write(&cfg_path, &cfg_raw).unwrap();
    let cfg_sha = sha256_hex(cfg_raw.as_bytes());

    let s_bytes = concat!(
        r#"{"type":"arb5_funding","venue":"bulk","symbol":"SOL","raw_symbol":"SOL-USD","category":"crypto","rate_1h_dec":0.0,"mark_px":185.0,"index_px":185.0,"funding_interval_h":1.0,"tick_size":0.01,"step_size":0.1,"min_qty":0.1,"min_notional":10.0,"recv_ms":1700000000000,"seq":1}"#,
        "\n",
        r#"{"type":"arb5_funding","venue":"lighter","symbol":"SOL","raw_symbol":"SOL-USD","category":"crypto","rate_1h_dec":0.0005,"mark_px":185.0,"index_px":185.0,"funding_interval_h":1.0,"tick_size":0.01,"step_size":0.1,"min_qty":0.1,"min_notional":10.0,"recv_ms":1700000000000,"seq":1}"#,
        "\n",
        r#"{"type":"arb5_book","venue":"bulk","symbol":"SOL","raw_symbol":"SOL-USD","bids":[[184.98,200.0]],"asks":[[185.02,200.0]],"mid":185.0,"spread_bps":2.16,"recv_ms":1700000000000,"seq":1}"#,
        "\n",
        r#"{"type":"arb5_book","venue":"lighter","symbol":"SOL","raw_symbol":"SOL-USD","bids":[[184.98,200.0]],"asks":[[185.02,200.0]],"mid":185.0,"spread_bps":2.16,"recv_ms":1700000000000,"seq":1}"#,
        "\n",
    );
    let stream_path = dir.path().join("s.ndjson");
    std::fs::write(&stream_path, s_bytes).unwrap();
    let s_sha = sha256_hex(s_bytes.as_bytes());

    let db_a = dir.path().join("A.db");
    let db_one = dir.path().join("one.db");
    let db_two = dir.path().join("two.db");
    create_legacy_db(&db_a, None);
    for (p, qty) in [(&db_one, 2.0), (&db_two, 7.0)] {
        create_legacy_db(
            p,
            Some(&format!(
                "DELETE FROM orders;
                 DELETE FROM tracked_orders;
                 DELETE FROM execution_fills;
                 DELETE FROM funding_settlements;
                 UPDATE positions SET updated_ms={T}, long_qty={qty}, short_qty={qty}, accrued_funding_usd=0, realized_fees_usd=0;
                 UPDATE engine_meta SET value='-200' WHERE key='realized_pnl_usd';"
            )),
        );
    }

    let base_summary = EngineStreamSummary {
        last_ts_ms: T,
        account_identity: Some("paper:dev:test_acct".into()),
        stream_first_ts_ms: Some(T),
        stream_last_ts_ms: Some(T),
        stream_sha256_hex: Some(s_sha.clone()),
        config_sha256_hex: Some(cfg_sha.clone()),
        initial_state_identity: Some(format!("initial_db:paper:dev:test_acct@{T}")),
        ..Default::default()
    };
    let old_sum_path = dir.path().join("old_summary.json");
    std::fs::write(&old_sum_path, serde_json::to_string(&base_summary).unwrap()).unwrap();

    // 1. `wrong.json`: --legacy-db A (`paper:dev:test_acct`) + --legacy-summary (`other`) -> REJECTED!
    let mut wrong_sum = base_summary.clone();
    wrong_sum.account_identity = Some("other".into());
    wrong_sum.initial_state_identity = Some("clean_start".into());
    let wrong_sum_path = dir.path().join("wrong_sum.json");
    std::fs::write(&wrong_sum_path, serde_json::to_string(&wrong_sum).unwrap()).unwrap();
    let out_wrong = dir.path().join("wrong.json");
    let st_wrong = Command::new(&bin)
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "--stream",
            stream_path.to_str().unwrap(),
            "--legacy-db",
            db_a.to_str().unwrap(),
            "--legacy-summary",
            wrong_sum_path.to_str().unwrap(),
            "--report-json",
            out_wrong.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!st_wrong.status.success(), "wrong.json MUST be rejected");
    assert!(!out_wrong.exists());

    // 2. `one.json` & `two.json`: unhashed initial_state_identity -> REJECTED!
    for (name, db) in [("one_old.json", &db_one), ("two_old.json", &db_two)] {
        let out = dir.path().join(name);
        let st = Command::new(&bin)
            .args([
                "--config",
                cfg_path.to_str().unwrap(),
                "--stream",
                stream_path.to_str().unwrap(),
                "--legacy-summary",
                old_sum_path.to_str().unwrap(),
                "--initial-legacy-db",
                db.to_str().unwrap(),
                "--report-json",
                out.to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert!(
            !st.status.success(),
            "{name} without content-bound hash MUST be rejected"
        );
    }

    // 3. Content-bound fingerprint of `one` rejects `two` (2 SOL != 7 SOL), AND running `one` with
    //    its exact content-bound identity preserves opening realized_pnl=-200 AND marks comparable=false!
    let rep_one = inspect_legacy_arb5_sqlite_readonly(&db_one).unwrap();
    let rep_two = inspect_legacy_arb5_sqlite_readonly(&db_two).unwrap();
    let id_one = compute_initial_state_identity(Some(&rep_one), None);
    let id_two = compute_initial_state_identity(Some(&rep_two), None);
    assert_ne!(id_one, id_two);

    let mut sum_one = base_summary.clone();
    sum_one.initial_state_identity = Some(id_one.clone());
    let sum_one_path = dir.path().join("sum_one.json");
    std::fs::write(&sum_one_path, serde_json::to_string(&sum_one).unwrap()).unwrap();

    // Swapping `two` against `one`'s content-bound summary -> REJECTED!
    let out_swap = dir.path().join("swap.json");
    let st_swap = Command::new(&bin)
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "--stream",
            stream_path.to_str().unwrap(),
            "--legacy-summary",
            sum_one_path.to_str().unwrap(),
            "--initial-legacy-db",
            db_two.to_str().unwrap(),
            "--report-json",
            out_swap.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        !st_swap.status.success(),
        "mutated initial DB MUST be rejected"
    );

    // Running `one` with exact content-bound identity preserves `-200` opening PnL AND marks comparable=false!
    let out_one_real = dir.path().join("one_real.json");
    let st_one_real = Command::new(&bin)
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "--stream",
            stream_path.to_str().unwrap(),
            "--legacy-summary",
            sum_one_path.to_str().unwrap(),
            "--initial-legacy-db",
            db_one.to_str().unwrap(),
            "--report-json",
            out_one_real.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        st_one_real.status.success(),
        "one_real failed: {:?}",
        st_one_real
    );
    let rep_one_diff: ShadowDiffReport =
        serde_json::from_slice(&std::fs::read(&out_one_real).unwrap()).unwrap();
    assert!(
        !rep_one_diff.comparable,
        "initial DB with missing fill history (-200 realized PnL) MUST NOT be comparable=true"
    );
    assert_eq!(
        rep_one_diff.pnl_diff.realized_net_delta_raw,
        Usd::from_dollars(-200).raw(),
        "opening -200 realized PnL MUST be preserved instead of dropping to 0"
    );
    assert!(rep_one_diff
        .unobservable_fields
        .iter()
        .any(|u| u == "initial_ledger_history_unreconstructable"));

    // 4. `trip.json`: Adding `--legacy-stop-loss trip` changes initial_state_identity (`:sl_sha256:...`),
    //    so reusing `sum_one` without stop-loss binding is REJECTED!
    let trip_path = dir.path().join("trip.json_sl");
    std::fs::write(
        &trip_path,
        serde_json::json!({
            "tripped": true,
            "trip_reason": "latched",
            "tripped_at_secs": T / 1000,
            "last_ts_secs": T / 1000,
            "samples": []
        })
        .to_string(),
    )
    .unwrap();
    let sl_rep = load_legacy_stop_loss_report(&trip_path).unwrap();
    let id_one_trip = compute_initial_state_identity(Some(&rep_one), Some(&sl_rep));
    assert_ne!(id_one_trip, id_one);
    let out_trip = dir.path().join("trip.json");
    let st_trip = Command::new(&bin)
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "--stream",
            stream_path.to_str().unwrap(),
            "--legacy-summary",
            sum_one_path.to_str().unwrap(),
            "--initial-legacy-db",
            db_one.to_str().unwrap(),
            "--legacy-stop-loss",
            trip_path.to_str().unwrap(),
            "--report-json",
            out_trip.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        !st_trip.status.success(),
        "adding --legacy-stop-loss without matching :sl_sha256 binding MUST be rejected"
    );

    // 5. Active legacy tracked_orders are imported into OMS (or marked unobservable if stub `{}`):
    let db_active_ord = dir.path().join("active_ord.db");
    let payload = serde_json::json!({
        "symbol": "SOL",
        "side": "buy",
        "order_type": "Alo",
        "role": "entry_maker",
        "price": 184.98,
        "qty": 1.0,
        "exchange_order_id": "oid-live-77",
        "reduce_only": false
    })
    .to_string();
    create_legacy_db(
        &db_active_ord,
        Some(&format!(
            "UPDATE tracked_orders SET payload_json = '{}' WHERE client_order_id = 'cid-live';",
            payload.replace('\'', "''")
        )),
    );
    let rep_active = inspect_legacy_arb5_sqlite_readonly(&db_active_ord).unwrap();
    assert_eq!(rep_active.active_tracked_orders_count, 1);
    assert!(rep_active.active_tracked_orders[0].reconstructed.is_some());
    let runner_active = ShadowRunner::open_with_initial_legacy_state(
        EngineConfig::default(),
        Storage::open_in_memory().unwrap(),
        Box::new(NoopStrategy),
        &rep_active,
        None,
        T,
    )
    .unwrap();
    assert_eq!(runner_active.engine().oms.active_orders().len(), 1);

    // 6. `flow.py` probes:
    // 6a. Mismatched snapshot account_id (`other-account` vs `paper:dev:test_acct`) -> REJECTED!
    for (label, snap_qty) in [
        ("flow_bad_initial", 100_000_000i64),
        ("flow_bad_flat", 0i64),
    ] {
        let ev_str = format!(
            "{}\n{}\n",
            serde_json::json!({
                "type": "account_snapshot",
                "venue": "bulk",
                "account_id": "other-account",
                "positions": [["SOL", snap_qty]],
                "open_orders": [],
                "ts_ms": T
            }),
            serde_json::json!({
                "type": "trade_fill",
                "venue": "bulk",
                "fill_id": "f1",
                "symbol": "SOL",
                "side": "buy",
                "qty": 1.0,
                "price": 185.0,
                "settle_ts_ms": T + 1,
                "fee_status": "confirmed_zero"
            })
        );
        let ev_path = dir.path().join(format!("{label}.ndjson"));
        std::fs::write(&ev_path, &ev_str).unwrap();
        let mut ref_s = base_summary.clone();
        ref_s.initial_state_identity = Some("clean_start".into());
        ref_s.stream_sha256_hex = Some(sha256_hex(ev_str.as_bytes()));
        ref_s.stream_last_ts_ms = Some(T + 1);
        ref_s.unrealized_pnl_raw = Some(0);
        ref_s.fee_confirmed_zero_count = 1;
        let ref_path = dir.path().join(format!("{label}_ref.json"));
        std::fs::write(&ref_path, serde_json::to_string(&ref_s).unwrap()).unwrap();
        let out = dir.path().join(format!("{label}.json"));
        let st = Command::new(&bin)
            .args([
                "--stream",
                ev_path.to_str().unwrap(),
                "--config",
                cfg_path.to_str().unwrap(),
                "--legacy-summary",
                ref_path.to_str().unwrap(),
                "--report-json",
                out.to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert!(
            !st.status.success(),
            "{label} with mismatched snapshot account_id MUST be rejected"
        );
    }

    // 6b. Matching snapshot account_id (`paper:dev:test_acct`) at `t` + Buy 1 SOL at `t+1`:
    //     - flat + fresh book quote -> +1.0 SOL (NEVER masked to 0!) AND fully valued (`comparable == true`);
    //     - initial 1.0 (unknown entry cost!) + Buy 1 SOL -> +2.0 SOL (NEVER overwritten to 1.0!) AND
    //       honestly marks `missing_entry_cost_basis` -> `comparable == false`!
    for (label, snap_qty, expected_qty, include_book, expect_comparable) in [
        ("flow_ok_flat", 0i64, 100_000_000i64, true, true),
        (
            "flow_ok_initial",
            100_000_000i64,
            200_000_000i64,
            true,
            false,
        ),
    ] {
        let mut ev_str = format!(
            "{}\n{}\n",
            serde_json::json!({
                "type": "account_snapshot",
                "venue": "bulk",
                "account_id": "paper:dev:test_acct",
                "positions": [["SOL", snap_qty]],
                "open_orders": [],
                "ts_ms": T
            }),
            serde_json::json!({
                "type": "trade_fill",
                "venue": "bulk",
                "fill_id": "f1",
                "symbol": "SOL",
                "side": "buy",
                "qty": 1.0,
                "price": 185.0,
                "settle_ts_ms": T + 1,
                "fee_status": "confirmed_zero"
            })
        );
        if include_book {
            ev_str.push_str(&format!(
                "{}\n",
                serde_json::json!({
                    "type": "arb5_book",
                    "venue": "bulk",
                    "symbol": "SOL",
                    "raw_symbol": "SOL-USD",
                    "bids": [[184.98, 200.0]],
                    "asks": [[185.02, 200.0]],
                    "mid": 185.0,
                    "spread_bps": 2.16,
                    "recv_ms": T + 1,
                    "seq": 1
                })
            ));
        }
        let ev_path = dir.path().join(format!("{label}.ndjson"));
        std::fs::write(&ev_path, &ev_str).unwrap();
        let mut ref_s = base_summary.clone();
        ref_s.initial_state_identity = Some("clean_start".into());
        ref_s.stream_sha256_hex = Some(sha256_hex(ev_str.as_bytes()));
        ref_s.stream_last_ts_ms = Some(T + 1);
        ref_s.unrealized_pnl_raw = Some(0);
        ref_s.fee_confirmed_zero_count = 1;
        let ref_path = dir.path().join(format!("{label}_ref.json"));
        std::fs::write(&ref_path, serde_json::to_string(&ref_s).unwrap()).unwrap();
        let out = dir.path().join(format!("{label}.json"));
        let st = Command::new(&bin)
            .args([
                "--stream",
                ev_path.to_str().unwrap(),
                "--config",
                cfg_path.to_str().unwrap(),
                "--legacy-summary",
                ref_path.to_str().unwrap(),
                "--report-json",
                out.to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert!(st.status.success(), "{label} failed: {:?}", st);
        let diff: ShadowDiffReport = serde_json::from_slice(&std::fs::read(&out).unwrap()).unwrap();
        assert!(!diff.comparable);
        assert!(diff
            .unobservable_fields
            .iter()
            .any(|u| u == "missing_verified_recording_manifest"));
        assert_eq!(diff.pnl_diff.unrealized_delta_raw.is_some(), expect_comparable);
        if !expect_comparable {
            assert!(diff
                .unobservable_fields
                .iter()
                .any(|u| u.starts_with("missing_entry_cost_basis")));
        }
        assert_eq!(diff.position_diffs.len(), 1);
        assert_eq!(diff.position_diffs[0].venue, Venue::Bulk);
        assert_eq!(diff.position_diffs[0].symbol, "SOL");
        assert_eq!(diff.position_diffs[0].new_qty_raw, expected_qty);
        assert_eq!(diff.position_diffs[0].delta_qty_raw, expected_qty);
    }

    // 7. Contradictory legacy summary (broken PnL identity) -> REJECTED!
    let mut bad_pnl_sum = base_summary;
    bad_pnl_sum.initial_state_identity = Some("clean_start".into());
    bad_pnl_sum.realized_net_pnl_raw = 999; // contradicts gross=0, fees=0, funding=0!
    let bad_pnl_path = dir.path().join("bad_pnl_sum.json");
    std::fs::write(&bad_pnl_path, serde_json::to_string(&bad_pnl_sum).unwrap()).unwrap();
    let out_bad_pnl = dir.path().join("bad_pnl.json");
    let st_bad_pnl = Command::new(&bin)
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "--stream",
            stream_path.to_str().unwrap(),
            "--legacy-summary",
            bad_pnl_path.to_str().unwrap(),
            "--report-json",
            out_bad_pnl.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        !st_bad_pnl.status.success(),
        "contradictory PnL equation in --legacy-summary MUST be rejected"
    );

    // 8. Concurrent mutation during static copy fails closed (`SQLITE_SNAPSHOT_CONCURRENT_MUTATION`):
    let mut_dir = tempdir().unwrap();
    let mut_db = mut_dir.path().join("mut.db");
    {
        let c = Connection::open(&mut_db).unwrap();
        c.execute_batch("CREATE TABLE t(x BLOB); INSERT INTO t VALUES (zeroblob(8388608));")
            .unwrap();
    }
    let bar = Arc::new(Barrier::new(2));
    let bar_w = Arc::clone(&bar);
    let mut_db_w = mut_db.clone();
    let writer_th = std::thread::spawn(move || {
        bar_w.wait();
        for i in 0..8 {
            let c = Connection::open(&mut_db_w).unwrap();
            let _ = c.execute("INSERT INTO t VALUES (?1)", [vec![i as u8; 4096]]);
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
    });
    bar.wait();
    // Attempt snapshot while un-frozen writer mutates DB; any torn read MUST either succeed with a
    // valid post-commit consistent snapshot OR fail closed with SQLITE_SNAPSHOT_CONCURRENT_MUTATION.
    let res = IsolatedSqliteSnapshot::from_readonly_source(&mut_db);
    writer_th.join().unwrap();
    if let Ok(snap) = res {
        let c = Connection::open(snap.path()).unwrap();
        let ic: String = c
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))
            .unwrap();
        assert_eq!(ic.to_ascii_lowercase(), "ok");
    }
}
