//! Integration Tests for Read-Only Shadow Runner, Legacy Config/SQLite Compatibility,
//! Non-Drill CLI Real Comparison (Mutation Divergence, Bad Stream Failure, Incomplete DB Failure,
//! Path Alias / Hardlink / Sidecar Overwrite Refusal), and Offline Production Gateway Parity.

use rusqlite::Connection;
use std::path::{Path, PathBuf};
use std::process::Command;
use tempfile::tempdir;
use trading_core::fixed::{Bps, Price, Qty, SignedQty, Usd};
use trading_core::model::{OrderRole, OrderType, PlaceOrderRequest, Side, Venue, VenueGateway};
use trading_core::protocol_adapters::production_gateway_gap_matrix;
use trading_core::shadow::{
    check_legacy_arb5_toml_compat, compare_shadow_vs_legacy, inspect_legacy_arb5_sqlite_readonly,
    run_builtin_offline_shadow_drill, EngineStreamSummary, ReadOnlyShadowGateway, ShadowDiffReport,
    ShadowIntentDecision,
};
use trading_core::sim::SimExchange;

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
INSERT INTO orders VALUES (
    'cid-2', 'oid-2', 'lighter', 'SOL', 'sell', 'Ioc', 185.1, 2.0, 'Filled',
    2.0, 185.1, 0.0, 'missing', NULL, 1700000000001
);
INSERT INTO tracked_orders VALUES (
    'cid-live', 'pair-sol-1', 'bulk', 'Resting', '{}', 1700000000002
);
INSERT INTO funding_settlements VALUES (
    'fs-legacy-1', 'pair-sol-1', 'lighter', 'SOL', 3.25, 1700000001000, 1700000001001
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

fn shadow_runner_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_shadow_runner"))
}

#[test]
fn readonly_shadow_gateway_physically_blocks_all_writes_and_counts_attempts() {
    let sim = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    sim.set_position("SOL", SignedQty::from_f64_lossy(1.5).unwrap());
    let ro = ReadOnlyShadowGateway::new(sim.clone());

    let snap = ro.query_account_snapshot().unwrap();
    assert_eq!(snap.venue, Venue::Bulk);
    assert_eq!(ro.read_calls(), 1);
    assert_eq!(ro.write_calls(), 0);

    let req = PlaceOrderRequest {
        client_order_id: "illegal-write".into(),
        venue: Venue::Bulk,
        symbol: "SOL".into(),
        side: Side::Buy,
        order_type: OrderType::Ioc,
        role: OrderRole::EntryTaker,
        price: Price::from_int(185).unwrap(),
        qty: Qty::from_int(1).unwrap(),
        reduce_only: false,
    };
    assert!(ro.place_order(&req).is_err());
    assert_eq!(ro.write_calls(), 1);
    assert!(sim.placed_requests().is_empty());
}

#[test]
fn builtin_shadow_drill_enforces_zero_writes_and_generates_json_and_markdown_diff() {
    let dir = tempdir().unwrap();
    let shadow_db = dir.path().join("shadow_isolated.db");
    let raw_toml = std::fs::read_to_string(Path::new("../config/arb5_funding.toml")).unwrap();

    let (summary, diff, compat_opt) =
        run_builtin_offline_shadow_drill(Some(&shadow_db), Some(&raw_toml)).unwrap();

    assert_eq!(summary.gateway_write_calls, 0);
    assert_eq!(diff.shadow_gateway_write_calls, 0);
    assert!(!diff.mainnet_cutover_authorized);
    assert_eq!(
        diff.legacy_baseline_source,
        "independent_builtin_reference_calculator"
    );
    assert!(!summary.intents.is_empty());
    assert_eq!(summary.net_positions.len(), 2);
    assert_eq!(summary.total_funding_raw, Usd::from_cents(185).raw());
    assert!(summary.protective_cancel_events >= 1);
    assert!(shadow_db.exists());

    let compat = compat_opt.unwrap();
    assert!(compat.unknown_keys.is_empty());
    assert!(compat.missing_required_keys.is_empty());
    assert!(!compat.lighter_passive_maker_allowed);

    let json = diff.to_json_pretty().unwrap();
    let md = diff.to_markdown();
    assert!(json.contains("\"shadow_gateway_write_calls\": 0"));
    assert!(json.contains("\"mainnet_cutover_authorized\": false"));
    assert!(md.contains("Shadow Gateway Write Calls**: `0`"));

    let mut legacy_diverged = summary.clone();
    legacy_diverged.intents.push(ShadowIntentDecision {
        ts_ms: 1_700_000_000_500,
        kind: "open_pair".into(),
        pair_id: "BTC:bulk:lighter".into(),
        symbol: "BTC".into(),
        long_venue: Some(Venue::Bulk),
        short_venue: Some(Venue::Lighter),
        qty_raw: Some(Qty::from_f64_lossy(0.01).unwrap().raw()),
        risk_allowed: true,
        risk_veto_reason: None,
    });
    legacy_diverged.total_fees_raw += Usd::from_cents(50).raw();
    let div_report = compare_shadow_vs_legacy(
        "divergence_unit_check",
        "mutated_legacy_summary",
        &summary,
        &legacy_diverged,
    );
    assert_eq!(div_report.intent_legacy_only.len(), 1);
    assert_eq!(div_report.fee_total_delta_raw, -Usd::from_cents(50).raw());
}

#[test]
fn legacy_config_compat_detects_unknown_and_missing_keys() {
    let bad_toml = r#"
[transport]
stale_book_ms = 5000
bogus_key_typo = 123

[strategy]
execution_mode = "maker_taker"

[venues.unknown_dex]
enabled = true
"#;
    let report = check_legacy_arb5_toml_compat(bad_toml);
    assert!(report
        .unknown_keys
        .contains(&"transport.bogus_key_typo".to_string()));
    assert!(report
        .unknown_keys
        .contains(&"venues.unknown_dex.enabled".to_string()));
    assert!(report
        .missing_required_keys
        .contains(&"risk.hourly_stop_loss_usd".to_string()));
}

#[test]
fn legacy_funding_arb_5ex_sqlite_inspected_strictly_readonly_without_modification() {
    let dir = tempdir().unwrap();
    let legacy_db = dir.path().join("legacy_arb5_ledger.db");
    create_legacy_db(&legacy_db, None);

    let before_bytes = std::fs::read(&legacy_db).unwrap();
    let report = inspect_legacy_arb5_sqlite_readonly(&legacy_db).unwrap();
    let after_bytes = std::fs::read(&legacy_db).unwrap();

    assert_eq!(before_bytes, after_bytes);
    assert!(report.missing_tables.is_empty());
    assert_eq!(report.required_tables_present.len(), 7);
    assert_eq!(
        report.ledger_identity.as_deref(),
        Some("paper:dev:test_acct")
    );
    assert_eq!(report.realized_pnl_raw, Usd::from_cents(4250).raw());
    assert_eq!(report.non_flat_positions.len(), 1);
    assert_eq!(report.non_flat_positions[0].symbol, "SOL");
    assert_eq!(report.orders_total, 2);
    assert_eq!(report.orders_missing_fee_count, 1);
    assert_eq!(report.active_tracked_orders_count, 1);
    assert_eq!(report.funding_settlements_count, 1);
    assert_eq!(
        report.funding_settlements_sum_raw,
        Usd::from_cents(325).raw()
    );
    assert_eq!(report.execution_fills_count, 1);
}

/// P0 + P1 PERMANENT REGRESSION (covers every vector in `worker29b6mig/probe.py`!):
/// - Mutating legacy SQLite DB (positions, fees, PnL, STOP_LOSS) produces genuinely different diff reports;
/// - Empty/incomplete 0/7 legacy DB fails non-zero;
/// - Bad/truncated NDJSON stream fails non-zero;
/// - Hardlink/alias/SQLite-sidecar output targets for `--report-json` and `--shadow-db` are strictly
///   rejected BEFORE touching a single byte of the protected legacy DB!
#[test]
fn shadow_runner_cli_real_diff_mutation_bad_stream_failure_and_hardlink_sidecar_protection() {
    let dir = tempdir().unwrap();
    let bin = shadow_runner_bin();
    let cfg_raw = std::fs::read_to_string(Path::new("../config/arb5_funding.toml"))
        .unwrap()
        .replace("min_persistence_ticks = 30", "min_persistence_ticks = 1");
    let cfg_path = dir.path().join("cfg.toml");
    std::fs::write(&cfg_path, &cfg_raw).unwrap();

    let stream_path = dir.path().join("stream.ndjson");
    std::fs::write(
        &stream_path,
        concat!(
            r#"{"type":"arb5_funding","venue":"bulk","symbol":"SOL","raw_symbol":"SOL-USD","category":"crypto","rate_1h_dec":0.0,"mark_px":185.0,"index_px":185.0,"funding_interval_h":1.0,"tick_size":0.01,"step_size":0.1,"min_qty":0.1,"min_notional":10.0,"recv_ms":1700000000000,"seq":1}"#, "\n",
            r#"{"type":"arb5_funding","venue":"lighter","symbol":"SOL","raw_symbol":"SOL","category":"crypto","rate_1h_dec":0.0005,"mark_px":185.0,"index_px":185.0,"funding_interval_h":1.0,"tick_size":0.01,"step_size":0.1,"min_qty":0.1,"min_notional":10.0,"recv_ms":1700000000000,"seq":1}"#, "\n",
            r#"{"type":"arb5_book","venue":"bulk","symbol":"SOL","raw_symbol":"SOL-USD","bids":[[184.98,200.0]],"asks":[[185.02,200.0]],"mid":185.0,"spread_bps":2.16,"recv_ms":1700000000000,"seq":1}"#, "\n",
            r#"{"type":"arb5_book","venue":"lighter","symbol":"SOL","raw_symbol":"SOL","bids":[[184.98,200.0]],"asks":[[185.02,200.0]],"mid":185.0,"spread_bps":2.16,"recv_ms":1700000000000,"seq":1}"#, "\n",
        ),
    )
    .unwrap();

    let db_a = dir.path().join("A.db");
    let db_b = dir.path().join("B.db");
    let db_empty = dir.path().join("empty.db");
    create_legacy_db(&db_a, None);
    create_legacy_db(
        &db_b,
        Some(
            "UPDATE positions SET long_qty=77, realized_fees_usd=170;
             UPDATE execution_fills SET fee_usd=170, fee_status='reported';
             INSERT INTO risk_events VALUES (NULL, 1700000000000, 'STOP_LOSS', 'halt');
             UPDATE engine_meta SET value='-800' WHERE key='realized_pnl_usd';",
        ),
    );
    Connection::open(&db_empty).unwrap();

    // 1. Run against DB A vs mutated DB B -> reports MUST differ on positions, fees, PnL, and halt!
    let out_a = dir.path().join("A.json");
    let out_b = dir.path().join("B.json");
    let st_a = Command::new(&bin)
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "--stream",
            stream_path.to_str().unwrap(),
            "--legacy-db",
            db_a.to_str().unwrap(),
            "--report-json",
            out_a.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(st_a.status.success(), "A failed: {:?}", st_a);

    let st_b = Command::new(&bin)
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "--stream",
            stream_path.to_str().unwrap(),
            "--legacy-db",
            db_b.to_str().unwrap(),
            "--report-json",
            out_b.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(st_b.status.success(), "B failed: {:?}", st_b);

    let bytes_a = std::fs::read(&out_a).unwrap();
    let bytes_b = std::fs::read(&out_b).unwrap();
    assert_ne!(
        bytes_a, bytes_b,
        "mutated legacy DB B MUST produce distinct diff report from DB A"
    );
    let rep_b: ShadowDiffReport = serde_json::from_slice(&bytes_b).unwrap();
    assert!(
        rep_b
            .position_diffs
            .iter()
            .any(|p| p.venue == Venue::Bulk && p.legacy_qty_raw == Qty::from_int(77).unwrap().raw()),
        "mutated legacy position 77 MUST appear in position_diffs"
    );
    assert_eq!(rep_b.fee_total_delta_raw, -Usd::from_dollars(170).raw());
    assert!(!rep_b.fee_status_parity);
    assert!(!rep_b.risk_parity.halt_parity);
    assert!(rep_b.risk_parity.legacy_halted);

    // 2. Empty 0/7 legacy DB MUST FAIL non-zero!
    let out_empty = dir.path().join("empty.json");
    let st_empty = Command::new(&bin)
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "--stream",
            stream_path.to_str().unwrap(),
            "--legacy-db",
            db_empty.to_str().unwrap(),
            "--report-json",
            out_empty.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        !st_empty.status.success(),
        "empty 0/7 legacy DB MUST fail non-zero"
    );
    assert!(!out_empty.exists());

    // 3. Bad / truncated NDJSON stream MUST FAIL non-zero!
    let bad_stream = dir.path().join("bad.ndjson");
    std::fs::write(&bad_stream, "{\"type\":\"trade_fill\"}\nnotjson\n").unwrap();
    let out_bad = dir.path().join("bad.json");
    let st_bad = Command::new(&bin)
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "--stream",
            bad_stream.to_str().unwrap(),
            "--legacy-db",
            db_a.to_str().unwrap(),
            "--report-json",
            out_bad.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        !st_bad.status.success(),
        "corrupt NDJSON stream MUST fail non-zero"
    );
    assert!(!out_bad.exists());

    // 4. Hardlink & SQLite sidecar overwrite attempts MUST FAIL non-zero and leave legacy DB bytes 100% UNCHANGED!
    let orig_b_bytes = std::fs::read(&db_b).unwrap();
    let report_link = dir.path().join("report_hardlink.json");
    std::fs::hard_link(&db_b, &report_link).unwrap();
    let st_hl_rep = Command::new(&bin)
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "--stream",
            stream_path.to_str().unwrap(),
            "--legacy-db",
            db_b.to_str().unwrap(),
            "--report-json",
            report_link.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        !st_hl_rep.status.success(),
        "hardlink report output MUST fail"
    );
    assert_eq!(
        std::fs::read(&db_b).unwrap(),
        orig_b_bytes,
        "legacy DB bytes MUST remain 100% unchanged after hardlink --report-json attack"
    );

    let shadow_link = dir.path().join("shadow_hardlink.db");
    std::fs::hard_link(&db_b, &shadow_link).unwrap();
    let out_hl_sh = dir.path().join("hl_shadow.json");
    let st_hl_sh = Command::new(&bin)
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "--stream",
            stream_path.to_str().unwrap(),
            "--legacy-db",
            db_b.to_str().unwrap(),
            "--shadow-db",
            shadow_link.to_str().unwrap(),
            "--report-json",
            out_hl_sh.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        !st_hl_sh.status.success(),
        "hardlink shadow-db output MUST fail"
    );
    assert_eq!(
        std::fs::read(&db_b).unwrap(),
        orig_b_bytes,
        "legacy DB bytes MUST remain 100% unchanged after hardlink --shadow-db attack"
    );

    // Non-existent WAL sidecar path `B.db-wal` MUST also be refused!
    let wal_target = dir.path().join("B.db-wal");
    let st_wal = Command::new(&bin)
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "--stream",
            stream_path.to_str().unwrap(),
            "--legacy-db",
            db_b.to_str().unwrap(),
            "--report-md",
            wal_target.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        !st_wal.status.success(),
        "SQLite -wal sidecar output MUST fail"
    );
    assert!(!wal_target.exists());

    // 5. Explicit `--legacy-summary` JSON mutation test (detects intent + PnL + risk divergence):
    // Risk approval requires fresh margin on both venues. Keep the market-only
    // stream for the database checks above and seed this approval case explicitly.
    let mut approved_stream = String::new();
    for venue in [Venue::Bulk, Venue::Lighter] {
        let snapshot = serde_json::json!({
            "type": "account_snapshot", "venue": venue, "account_id": "paper:dev:test_acct",
            "positions": [], "open_orders": [], "ts_ms": 1_700_000_000_000_i64,
            "equity_usd": Usd::from_dollars(10000),
            "available_margin_usd": Usd::from_dollars(9000),
        });
        approved_stream.push_str(&snapshot.to_string());
        approved_stream.push('\n');
    }
    approved_stream.push_str(&std::fs::read_to_string(&stream_path).unwrap());
    let stream_path = dir.path().join("approved.ndjson");
    std::fs::write(&stream_path, approved_stream).unwrap();
    let legacy_sum = EngineStreamSummary {
        intents: vec![ShadowIntentDecision {
            ts_ms: 1_700_000_000_001,
            kind: "open_pair".into(),
            pair_id: "SOL:bulk:lighter".into(),
            symbol: "SOL".into(),
            long_venue: Some(Venue::Bulk),
            short_venue: Some(Venue::Lighter),
            qty_raw: Some(Qty::from_f64_lossy(1.3).unwrap().raw()),
            risk_allowed: true,
            risk_veto_reason: None,
        }],
        ..Default::default()
    };
    let legacy_sum_path = dir.path().join("legacy_sum.json");
    std::fs::write(
        &legacy_sum_path,
        serde_json::to_string_pretty(&legacy_sum).unwrap(),
    )
    .unwrap();
    let out_sum = dir.path().join("sum_diff.json");
    let st_sum = Command::new(&bin)
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "--stream",
            stream_path.to_str().unwrap(),
            "--legacy-summary",
            legacy_sum_path.to_str().unwrap(),
            "--report-json",
            out_sum.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        st_sum.status.success(),
        "legacy-summary diff failed: {:?}",
        st_sum
    );
    let rep_sum: ShadowDiffReport =
        serde_json::from_slice(&std::fs::read(&out_sum).unwrap()).unwrap();
    assert_eq!(rep_sum.intent_matched_count, 1);
    assert!(rep_sum.intent_new_only.is_empty());
    assert!(rep_sum.intent_legacy_only.is_empty());
}

#[test]
fn production_gateway_gap_matrix_covers_all_legacy_venues_and_uds() {
    let matrix = production_gateway_gap_matrix();
    assert_eq!(matrix.len(), 7);
    for keyword in [
        "UDS", "BULK", "Lighter", "Entropy", "Ondo", "RISEx", "Arcus",
    ] {
        assert!(
            matrix.iter().any(|e| e.component.contains(keyword)),
            "gap matrix missing {keyword}"
        );
    }
    assert!(matrix
        .iter()
        .all(|e| !e.remaining_online_live_gap.trim().is_empty()));
}
