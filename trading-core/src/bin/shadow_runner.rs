//! Runnable Read-Only Shadow Mode CLI Entry (`shadow_runner`).
//!
//! Hard Safety Guarantees:
//! - `OutputPathGuard` strictly isolates ALL writable outputs (`--shadow-db`, `--report-json`,
//!   `--report-md`) from ALL protected read-only inputs (`--legacy-db` + `-wal`/`-shm`/`-journal`,
//!   `--initial-legacy-db` + sidecars, `--legacy-stop-loss`, `--config`, `--stream`, `--legacy-summary`)
//!   via canonicalization, OS file identity checks, and kernel-level exclusive creation (`create_new`).
//! - Legacy SQLite DBs are NEVER opened directly by SQLite; `inspect_legacy_arb5_sqlite_readonly`
//!   copies bytes to an isolated temp directory first so the source directory has ZERO `-wal`/`-shm`
//!   sidecar creation and ZERO byte changes.
//! - Non-drill (`--stream`) mode enforces same-origin provenance (account identity, causal initial
//!   timestamp <= stream start, stream/config SHA-256 digests when provided, and explicit reporting
//!   of any unobservable fields), hydrates full OMS/Ledger/StopLoss state when `--initial-legacy-db`
//!   (and optional `--legacy-stop-loss`) is provided, and replays events & account snapshots in
//!   exact chronological stream order (no look-ahead).

#[path = "shadow_runner/recording.rs"]
mod recording;
use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::io::Cursor;
use std::path::PathBuf;
use trading_core::engine::EngineConfig;
use trading_core::model::Venue;
use trading_core::path_guard::{sha256_hex, OutputPathGuard};
use trading_core::shadow::{
    check_legacy_arb5_toml_compat, compare_shadow_vs_legacy, compute_initial_state_identity,
    legacy_summary_from_sqlite_readonly, load_legacy_stop_loss_report, load_legacy_summary_json,
    load_shadow_ndjson_strict_ordered, run_builtin_offline_shadow_drill_with_storage, ShadowRunner,
    ShadowStreamItem,
};
use trading_core::storage::Storage;
use trading_core::strategies::funding_arb::{FundingArbConfig, FundingArbStrategy};
use trading_core::strategies::ExecutionEnvironment;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().skip(1).collect();
    let mut config_path: Option<PathBuf> = None;
    let mut legacy_db_path: Option<PathBuf> = None;
    let mut initial_legacy_db_path: Option<PathBuf> = None;
    let mut legacy_stop_loss_path: Option<PathBuf> = None;
    let mut legacy_summary_path: Option<PathBuf> = None;
    let mut recording = recording::RecordingOptions::default();
    let mut stream_path: Option<PathBuf> = None;
    let mut shadow_db_path: Option<PathBuf> = None;
    let mut report_json_path: Option<PathBuf> = None;
    let mut report_md_path: Option<PathBuf> = None;
    let mut cli_account_identity: Option<String> = None;
    let mut cli_venue_accounts: BTreeMap<Venue, String> = BTreeMap::new();
    let mut builtin_drill = false;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--config" => {
                i += 1;
                config_path = args.get(i).map(PathBuf::from);
            }
            "--legacy-db" => {
                i += 1;
                legacy_db_path = args.get(i).map(PathBuf::from);
            }
            "--initial-legacy-db" => {
                i += 1;
                initial_legacy_db_path = args.get(i).map(PathBuf::from);
            }
            "--legacy-stop-loss" => {
                i += 1;
                legacy_stop_loss_path = args.get(i).map(PathBuf::from);
            }
            "--legacy-summary" => {
                i += 1;
                legacy_summary_path = args.get(i).map(PathBuf::from);
            }
            "--manifest"
            | "--target"
            | "--source-kind"
            | "--min-window-ms"
            | "--expected-stream-sha256"
            | "--expected-manifest-sha256" => {
                recording.parse(
                    &args[i],
                    args.get(i + 1).ok_or("missing recording option value")?,
                )?;
                i += 1;
            }
            "--stream" => {
                i += 1;
                stream_path = args.get(i).map(PathBuf::from);
            }
            "--shadow-db" => {
                i += 1;
                shadow_db_path = args.get(i).map(PathBuf::from);
            }
            "--report-json" => {
                i += 1;
                report_json_path = args.get(i).map(PathBuf::from);
            }
            "--report-md" => {
                i += 1;
                report_md_path = args.get(i).map(PathBuf::from);
            }
            "--account-identity" => {
                i += 1;
                let v = args
                    .get(i)
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .ok_or("--account-identity requires a non-empty value")?;
                cli_account_identity = Some(v);
            }
            "--venue-account" => {
                i += 1;
                let raw = args
                    .get(i)
                    .ok_or("--venue-account requires <venue=account_id>")?;
                let (v_s, acct_s) = raw
                    .split_once('=')
                    .ok_or("--venue-account must be formatted as <venue=account_id>")?;
                let venue = Venue::from_str_opt(v_s.trim())
                    .ok_or_else(|| format!("unknown venue in --venue-account: '{v_s}'"))?;
                let acct = acct_s.trim();
                if acct.is_empty() {
                    return Err(format!("blank account_id in --venue-account for {venue}").into());
                }
                if let Some(prev) = cli_venue_accounts.insert(venue, acct.to_string()) {
                    if prev != acct {
                        return Err(format!(
                            "SHADOW_CONTRADICTORY_INPUT: conflicting --venue-account for {venue}: '{prev}' vs '{acct}'"
                        )
                        .into());
                    }
                }
            }
            "--builtin-drill" => {
                builtin_drill = true;
            }
            "--help" | "-h" => {
                println!(
                    "shadow_runner (read-only Shadow Mode; write_calls == 0; exclusive output isolation)\n\
                     Modes (must specify exactly one of --builtin-drill or --stream):\n\
                       --builtin-drill             Run deterministic self-contained offline shadow drill\n\
                       --stream <ndjson>           Replay NDJSON (diagnostics only without manifest)\n\
                       --manifest <json>           Verify v2 recording against these exact bytes\n\
                       --target <venue=symbol>     Required book pair (repeatable with manifest)\n\
                       --source-kind <kind>        Expected unix_socket or local_tcp (default unix_socket)\n\
                       --min-window-ms <ms>        Required positive minimum market window\n\
                     Inputs:\n\
                       --config <path>             Legacy arb5_funding.toml (required in --stream mode)\n\
                       --legacy-db <path>          Legacy funding-arb-5ex SQLite DB (consistent isolated snapshot, 7/7 tables)\n\
                       --initial-legacy-db <p>     Optional pre-stream legacy SQLite DB (hydrates OMS/orders/Ledger/StopLoss)\n\
                       --legacy-stop-loss <json>   Optional legacy Rust stop-loss JSON state file\n\
                       --legacy-summary <json>     Independent legacy EngineStreamSummary JSON for same-stream diff\n\
                       --account-identity <id>     Optional independent account identity for clean-start runs\n\
                       --venue-account <v=id>      Optional explicit per-venue account mapping (repeatable)\n\
                     Exclusive Outputs (create_new; aliases/hardlinks/sidecars strictly rejected):\n\
                       --shadow-db <path>          Isolated SQLite file for Shadow storage\n\
                       --report-json <path>        Write structured ShadowDiffReport JSON\n\
                       --report-md <path>          Write structured ShadowDiffReport Markdown"
                );
                return Ok(());
            }
            other => {
                return Err(format!("unknown argument: {other}").into());
            }
        }
        i += 1;
    }

    if !builtin_drill && stream_path.is_none() {
        return Err(
            "must explicitly specify either `--builtin-drill` or `--stream <ndjson>` (no silent fallback)"
                .into(),
        );
    }
    if builtin_drill && stream_path.is_some() {
        return Err("cannot combine `--builtin-drill` with `--stream`".into());
    }

    recording.validate(builtin_drill)?;
    // 1. Protect ALL read-only inputs (including legacy SQLite + -wal/-shm/-journal sidecars) BEFORE any output!
    let mut path_guard = OutputPathGuard::new();
    if let Some(ref p) = config_path {
        path_guard.protect_input(p)?;
    }
    if let Some(ref p) = recording.manifest {
        path_guard.protect_input(p)?;
    }
    if let Some(ref p) = stream_path {
        path_guard.protect_input(p)?;
    }
    if let Some(ref p) = legacy_summary_path {
        path_guard.protect_input(p)?;
    }
    if let Some(ref p) = legacy_stop_loss_path {
        path_guard.protect_input(p)?;
    }
    if let Some(ref p) = legacy_db_path {
        path_guard.protect_readonly_sqlite(p)?;
    }
    if let Some(ref p) = initial_legacy_db_path {
        path_guard.protect_readonly_sqlite(p)?;
    }

    // 2. Pre-validate report outputs BEFORE creating `--shadow-db`!
    if let Some(ref jp) = report_json_path {
        path_guard.prevalidate_output_path(jp, "report_json")?;
    }
    if let Some(ref mp) = report_md_path {
        path_guard.prevalidate_output_path(mp, "report_md")?;
    }

    // 3. Exclusively reserve `--shadow-db` BEFORE doing anything writable (rejects hardlinks/aliases immediately)!
    if let Some(ref sdb) = shadow_db_path {
        path_guard.prepare_exclusive_sqlite_path(sdb, "shadow_db")?;
    }
    if let Some(ref jp) = report_json_path {
        path_guard.prevalidate_output_path(jp, "report_json")?;
    }
    if let Some(ref mp) = report_md_path {
        path_guard.prevalidate_output_path(mp, "report_md")?;
    }

    let toml_text = match &config_path {
        Some(p) => Some(fs::read_to_string(p)?),
        None => None,
    };

    let (summary, diff, compat_opt) = if builtin_drill {
        let storage = match &shadow_db_path {
            Some(p) => Storage::open_file(p)?,
            None => Storage::open_in_memory()?,
        };
        run_builtin_offline_shadow_drill_with_storage(storage, toml_text.as_deref())?
    } else {
        let cfg_text = toml_text
            .as_deref()
            .ok_or("non-drill `--stream` mode requires `--config <arb5_funding.toml>`")?;
        let stream_file = stream_path
            .as_ref()
            .ok_or("missing required `--stream <ndjson>`")?;

        if legacy_db_path.is_none() && legacy_summary_path.is_none() {
            return Err(
                "non-drill `--stream` mode requires an independent legacy baseline (`--legacy-summary <json>` and/or valid `--legacy-db <sqlite>`); refusing to compare against an empty default"
                    .into(),
            );
        }

        let config_sha256 = sha256_hex(cfg_text.as_bytes());
        let stream_bytes = fs::read(stream_file)?;
        let stream_sha256 = sha256_hex(&stream_bytes);

        // Strictly parse & validate EngineConfig & FundingArbConfig (fail-closed on any contradiction!).
        let mut eng_cfg = EngineConfig::try_from_arb5_toml_str(cfg_text)?;
        eng_cfg.execution_env = ExecutionEnvironment::Shadow;
        let strat_cfg = FundingArbConfig::try_from_arb5_toml_str(cfg_text)?;
        let compat = check_legacy_arb5_toml_compat(cfg_text);

        // Strictly parse NDJSON stream in exact chronological order (fails on ANY bad/truncated/unknown line!).
        let (items, load_summary, manifest_hash) = if let Some(path) = &recording.manifest {
            let manifest = fs::read(path)?;
            let (items, counts) =
                recording.load(&stream_bytes, &manifest, eng_cfg.market.stale_book_ms)?;
            (items, counts, Some(sha256_hex(&manifest)))
        } else {
            let (items, counts) = load_shadow_ndjson_strict_ordered(Cursor::new(&stream_bytes))?;
            (items, counts, None)
        };
        let mut first_ts = i64::MAX;
        let mut last_stream_ts = i64::MIN;
        let mut stream_snap_ts_by_venue: BTreeMap<Venue, i64> = BTreeMap::new();
        let mut stream_snap_accounts: BTreeMap<Venue, String> = BTreeMap::new();
        for item in &items {
            let ts = item.timestamp_ms();
            if ts <= 0 {
                return Err(format!(
                    "SHADOW_CONTRADICTORY_INPUT: stream item has non-positive timestamp ({ts})"
                )
                .into());
            }
            if ts < last_stream_ts {
                return Err(
                    "SHADOW_CONTRADICTORY_INPUT: non-causal stream timestamp regression".into(),
                );
            }
            first_ts = first_ts.min(ts);
            last_stream_ts = last_stream_ts.max(ts);
            if let ShadowStreamItem::AccountSnapshot(snap, _) = item {
                if let Some(&prev_ts) = stream_snap_ts_by_venue.get(&snap.venue) {
                    if snap.ts_ms < prev_ts {
                        return Err(format!(
                            "SHADOW_CONTRADICTORY_INPUT: out-of-order account_snapshot for {} (ts_ms={} < prev={prev_ts})",
                            snap.venue, snap.ts_ms
                        )
                        .into());
                    }
                }
                stream_snap_ts_by_venue.insert(snap.venue, snap.ts_ms);
                let acct = snap
                    .account_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        format!(
                            "SHADOW_PROVENANCE_FAILED: account_snapshot for venue {} at ts_ms={} missing non-empty account_id",
                            snap.venue, snap.ts_ms
                        )
                    })?;
                if let Some(prev_acct) = stream_snap_accounts.insert(snap.venue, acct.to_string()) {
                    if prev_acct != acct {
                        return Err(format!(
                            "SHADOW_CONTRADICTORY_INPUT: conflicting account_id in stream account_snapshots for {}: '{}' vs '{}'",
                            snap.venue, prev_acct, acct
                        )
                        .into());
                    }
                }
            }
        }

        // Load & validate optional legacy stop-loss JSON (strictly causal & self-consistent!).
        let legacy_stop_loss_rep = match &legacy_stop_loss_path {
            Some(p) => {
                let rep = load_legacy_stop_loss_report(p)?;
                if rep.last_ts_ms > first_ts {
                    return Err(format!(
                        "SHADOW_PROVENANCE_FAILED: --legacy-stop-loss last_ts_ms ({}) is AFTER stream start ({first_ts}); refusing future/non-causal stop-loss state",
                        rep.last_ts_ms
                    )
                    .into());
                }
                if let Some(trip_ms) = rep.tripped_at_ms {
                    if trip_ms > first_ts {
                        return Err(format!(
                            "SHADOW_PROVENANCE_FAILED: --legacy-stop-loss tripped_at_ms ({trip_ms}) is AFTER stream start ({first_ts})"
                        )
                        .into());
                    }
                }
                Some(rep)
            }
            None => None,
        };

        // Load & INDEPENDENTLY validate ALL legacy baseline sources (SQLite uses consistent snapshot!).
        let mut final_db_max_ts: Option<i64> = None;
        let (legacy_baseline_source, legacy_summary) = if let Some(ref sum_path) =
            legacy_summary_path
        {
            let s = load_legacy_summary_json(sum_path)?;
            s.validate_internal_consistency()?;
            if let Some(ref db_path) = legacy_db_path {
                let (db_rep, db_summary) = legacy_summary_from_sqlite_readonly(db_path)?;
                final_db_max_ts = db_rep.max_state_ts_ms;
                println!(
                    "[legacy-db-compat] path={} identity={:?} tables={}/{} non_flat_positions={} active_tracked_orders={} funding_settlements={} warnings={}",
                    db_rep.db_path,
                    db_rep.ledger_identity,
                    db_rep.required_tables_present.len(),
                    db_rep.required_tables_present.len() + db_rep.missing_tables.len(),
                    db_rep.non_flat_positions.len(),
                    db_rep.active_tracked_orders_count,
                    db_rep.funding_settlements_count,
                    db_rep.schema_warnings.len(),
                );
                // INDEPENDENT CROSS-CHECK when BOTH --legacy-db AND --legacy-summary are provided!
                let db_acct = db_rep
                    .ledger_identity
                    .as_deref()
                    .map(str::trim)
                    .filter(|v| !v.is_empty())
                    .ok_or("SHADOW_PROVENANCE_FAILED: --legacy-db missing required non-empty engine_meta.ledger_identity")?;
                let sum_acct = s
                    .account_identity
                    .as_deref()
                    .map(str::trim)
                    .filter(|v| !v.is_empty())
                    .ok_or("SHADOW_PROVENANCE_FAILED: --legacy-summary missing account_identity while paired with --legacy-db")?;
                if db_acct != sum_acct {
                    return Err(format!(
                        "SHADOW_PROVENANCE_FAILED: account identity mismatch between --legacy-db ('{db_acct}') and --legacy-summary ('{sum_acct}')"
                    )
                    .into());
                }
                if db_summary.net_positions != s.net_positions {
                    return Err(format!(
                        "SHADOW_CONTRADICTORY_INPUT: --legacy-db positions ({:?}) contradict --legacy-summary positions ({:?})",
                        db_summary.net_positions, s.net_positions
                    )
                    .into());
                }
                if db_summary.realized_net_pnl_raw != s.realized_net_pnl_raw {
                    return Err(format!(
                        "SHADOW_CONTRADICTORY_INPUT: --legacy-db realized_net_pnl_raw ({}) contradicts --legacy-summary ({})",
                        db_summary.realized_net_pnl_raw, s.realized_net_pnl_raw
                    )
                    .into());
                }
                if db_summary.total_funding_raw != s.total_funding_raw {
                    return Err(format!(
                        "SHADOW_CONTRADICTORY_INPUT: --legacy-db total_funding_raw ({}) contradicts --legacy-summary ({})",
                        db_summary.total_funding_raw, s.total_funding_raw
                    )
                    .into());
                }
                if db_summary.risk_halted && !s.risk_halted {
                    return Err(
                        "SHADOW_CONTRADICTORY_INPUT: --legacy-db recorded STOP_LOSS halt but --legacy-summary claims risk_halted=false"
                            .into(),
                    );
                }
            }
            (format!("legacy_summary_json:{}", sum_path.display()), s)
        } else {
            let db_path = legacy_db_path.as_ref().unwrap();
            let (db_rep, db_summary) = legacy_summary_from_sqlite_readonly(db_path)?;
            final_db_max_ts = db_rep.max_state_ts_ms;
            println!(
                "[legacy-db-compat] path={} identity={:?} tables={}/{} non_flat_positions={} active_tracked_orders={} funding_settlements={} warnings={}",
                db_rep.db_path,
                db_rep.ledger_identity,
                db_rep.required_tables_present.len(),
                db_rep.required_tables_present.len() + db_rep.missing_tables.len(),
                db_rep.non_flat_positions.len(),
                db_rep.active_tracked_orders_count,
                db_rep.funding_settlements_count,
                db_rep.schema_warnings.len(),
            );
            (
                format!("legacy_sqlite_readonly:{}", db_path.display()),
                db_summary,
            )
        };

        // STRICT PROVENANCE GATE 1: Legacy baseline MUST declare a non-empty account identity
        // when sourced from a legacy SQLite DB (prevents empty/anonymous `bare` DB false-parity!).
        let legacy_acct = legacy_summary
            .account_identity
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        if legacy_db_path.is_some() && legacy_acct.is_none() {
            return Err(
                "SHADOW_PROVENANCE_FAILED: legacy SQLite baseline missing required non-empty engine_meta.ledger_identity"
                    .into(),
            );
        }

        // STRICT PROVENANCE GATE 2: If `--initial-legacy-db` is provided, verify identical account
        // identity, causal time ordering (`initial.max_state_ts_ms <= stream_first_ts_ms` and
        // `<= final.max_state_ts_ms`), and stop-loss consistency before hydrating OMS/orders/Ledger!
        let initial_report_opt = if let Some(ref init_db) = initial_legacy_db_path {
            let (init_rep, _) = legacy_summary_from_sqlite_readonly(init_db)?;
            let init_acct = init_rep
                .ledger_identity
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or(
                    "SHADOW_PROVENANCE_FAILED: --initial-legacy-db missing required non-empty engine_meta.ledger_identity",
                )?;
            if let Some(ref target_acct) = legacy_acct {
                if init_acct != target_acct {
                    return Err(format!(
                        "SHADOW_PROVENANCE_FAILED: account identity mismatch between --initial-legacy-db ('{init_acct}') and legacy baseline ('{target_acct}')"
                    )
                    .into());
                }
            }
            if let Some(ref cli_acct) = cli_account_identity {
                if init_acct != cli_acct {
                    return Err(format!(
                        "SHADOW_PROVENANCE_FAILED: --account-identity ('{cli_acct}') contradicts --initial-legacy-db ('{init_acct}')"
                    )
                    .into());
                }
            }
            if let Some(init_ts) = init_rep.max_state_ts_ms {
                if init_ts > first_ts {
                    return Err(format!(
                        "SHADOW_PROVENANCE_FAILED: --initial-legacy-db state timestamp ({init_ts}) is AFTER stream start ({first_ts}); refusing future/non-causal initial state"
                    )
                    .into());
                }
                if let Some(fin_ts) = final_db_max_ts {
                    if fin_ts > 0 && init_ts > fin_ts {
                        return Err(format!(
                            "SHADOW_PROVENANCE_FAILED: --initial-legacy-db timestamp ({init_ts}) exceeds final --legacy-db timestamp ({fin_ts})"
                        )
                        .into());
                    }
                }
            }
            if let Some(ref sl_rep) = legacy_stop_loss_rep {
                if init_rep.stop_loss_risk_events_count > 0 && !sl_rep.tripped {
                    return Err(
                        "SHADOW_CONTRADICTORY_INPUT: --initial-legacy-db recorded STOP_LOSS halt but --legacy-stop-loss claims tripped=false"
                            .into(),
                    );
                }
            }
            Some(init_rep)
        } else {
            None
        };

        // STRICT PROVENANCE GATE 3: Independent new-side account identity & stream snapshot account binding!
        // NEVER blindly copy `legacy_summary.account_identity` onto the new runner!
        let independent_new_acct: Option<String> = initial_report_opt
            .as_ref()
            .and_then(|r| r.ledger_identity.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| cli_account_identity.clone())
            .or_else(|| {
                if stream_snap_accounts.is_empty() {
                    None
                } else {
                    let unique: std::collections::BTreeSet<&str> =
                        stream_snap_accounts.values().map(String::as_str).collect();
                    if unique.len() == 1 {
                        unique.into_iter().next().map(str::to_string)
                    } else {
                        None
                    }
                }
            });

        // Verify every stream `account_snapshot` account_id against explicit `--venue-account` mapping
        // or the authoritative run/legacy account identity (rejects `other-account` mismatches!).
        for (&venue, snap_acct) in &stream_snap_accounts {
            if let Some(expected_v_acct) = cli_venue_accounts.get(&venue) {
                if snap_acct != expected_v_acct {
                    return Err(format!(
                        "SHADOW_PROVENANCE_FAILED: account_snapshot for {venue} has account_id='{snap_acct}' != --venue-account '{expected_v_acct}'"
                    )
                    .into());
                }
            } else {
                let expected_acct = initial_report_opt
                    .as_ref()
                    .and_then(|r| r.ledger_identity.as_deref())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .or(cli_account_identity.as_deref())
                    .or(legacy_acct.as_deref());
                if let Some(exp) = expected_acct {
                    if snap_acct != exp {
                        return Err(format!(
                            "SHADOW_PROVENANCE_FAILED: account_snapshot for {venue} declares account_id='{snap_acct}' which contradicts expected account identity '{exp}' (and no --venue-account mapping was provided)"
                        )
                        .into());
                    }
                }
            }
        }

        if let (Some(ref new_a), Some(ref leg_a)) = (&independent_new_acct, &legacy_acct) {
            if new_a != leg_a {
                return Err(format!(
                    "SHADOW_PROVENANCE_FAILED: independent new-side account identity ('{new_a}') contradicts legacy baseline account identity ('{leg_a}')"
                )
                .into());
            }
        }

        // Content-bound initial state fingerprint (positions + active orders + opening PnL + stop-loss JSON SHA-256)!
        let initial_state_identity = compute_initial_state_identity(
            initial_report_opt.as_ref(),
            legacy_stop_loss_rep.as_ref(),
        );

        // STRICT PROVENANCE GATE 4: If `--legacy-summary` explicitly declares stream/config/initial
        // hashes or time windows, refuse ANY mismatch with the actual run inputs!
        if let Some(ref leg_s_hash) = legacy_summary.stream_sha256_hex {
            if !leg_s_hash.trim().is_empty() && leg_s_hash.trim() != stream_sha256 {
                return Err(format!(
                    "SHADOW_PROVENANCE_FAILED: --legacy-summary stream_sha256_hex ({leg_s_hash}) != actual stream SHA-256 ({stream_sha256})"
                )
                .into());
            }
        }
        if let Some(ref leg_c_hash) = legacy_summary.config_sha256_hex {
            if !leg_c_hash.trim().is_empty() && leg_c_hash.trim() != config_sha256 {
                return Err(format!(
                    "SHADOW_PROVENANCE_FAILED: --legacy-summary config_sha256_hex ({leg_c_hash}) != actual config SHA-256 ({config_sha256})"
                )
                .into());
            }
        }
        if let Some(ref leg_init) = legacy_summary.initial_state_identity {
            if !leg_init.trim().is_empty() && leg_init.trim() != initial_state_identity {
                return Err(format!(
                    "SHADOW_PROVENANCE_FAILED: --legacy-summary initial_state_identity ({leg_init}) != actual ({initial_state_identity})"
                )
                .into());
            }
        }
        if let Some(leg_first) = legacy_summary.stream_first_ts_ms {
            if leg_first != first_ts {
                return Err(format!(
                    "SHADOW_PROVENANCE_FAILED: --legacy-summary stream_first_ts_ms ({leg_first}) != actual stream start ({first_ts})"
                )
                .into());
            }
        }
        if let Some(leg_last) = legacy_summary.stream_last_ts_ms {
            if legacy_summary_path.is_some() && leg_last != last_stream_ts {
                return Err(format!(
                    "SHADOW_PROVENANCE_FAILED: --legacy-summary stream_last_ts_ms ({leg_last}) != actual stream end ({last_stream_ts})"
                )
                .into());
            }
        }

        let legacy_stop_loss_persisted = legacy_stop_loss_rep.map(|r| r.persisted);
        let storage = match &shadow_db_path {
            Some(p) => Storage::open_file(p)?,
            None => Storage::open_in_memory()?,
        };
        let mut runner = if let Some(ref init_rep) = initial_report_opt {
            ShadowRunner::open_with_initial_legacy_state(
                eng_cfg,
                storage,
                Box::new(FundingArbStrategy::new(strat_cfg)),
                init_rep,
                legacy_stop_loss_persisted,
                first_ts,
            )?
        } else {
            let mut s = storage;
            if let Some(ref sl) = legacy_stop_loss_persisted {
                let mut batch = trading_core::storage::AtomicWriteBatch::default();
                batch.stop_loss = Some(sl);
                s.commit_batch(&batch)?;
            }
            ShadowRunner::open(
                eng_cfg,
                s,
                Box::new(FundingArbStrategy::new(strat_cfg)),
                first_ts,
            )?
        };
        runner.set_provenance(
            independent_new_acct,
            Some(first_ts),
            Some(last_stream_ts),
            Some(stream_sha256.clone()),
            Some(config_sha256),
            Some(initial_state_identity),
        );

        // Replay ALL events and account snapshots in EXACT chronological stream order (no look-ahead!).
        let mut last_tick_ms = first_ts;
        for item in items {
            let item_ts = item.timestamp_ms();
            match item {
                ShadowStreamItem::Event(ev) => runner.ingest_event(ev)?,
                ShadowStreamItem::AccountSnapshot(snap, included_same_ms) => {
                    runner.ingest_account_snapshot_with_watermark(snap, included_same_ms)
                }
            }
            if item_ts.saturating_sub(last_tick_ms) >= 1_000 {
                runner.on_tick(item_ts)?;
                last_tick_ms = item_ts;
            }
        }
        runner.on_tick(last_stream_ts)?;
        let mut new_summary = runner.summary();
        // Output bytes cannot prove transport losses, private history or independent custody.
        // No self-asserted flag or mutable sidecar may promote this replay to a comparison.
        if manifest_hash.is_some() {
            recording.check_end(&runner, last_stream_ts)?;
            recording.check_accounts(&cli_venue_accounts, &legacy_summary, &mut new_summary)?;
            new_summary
                .unobservable_fields
                .push("independent_recording_and_private_history_attestation_missing".into());
        } else {
            new_summary
                .unobservable_fields
                .push("missing_verified_recording_manifest".into());
        }
        let diff = compare_shadow_vs_legacy(
            format!(
                "offline_ndjson_file:{} stream_sha256={stream_sha256} manifest_sha256={manifest_hash:?} (books={}, funding={}, status={}, skipped={})",
                stream_file.display(),
                load_summary.book_events,
                load_summary.funding_events,
                load_summary.status_events,
                load_summary.skipped_lines
            ),
            legacy_baseline_source,
            &new_summary,
            &legacy_summary,
        );
        (new_summary, diff, Some(compat))
    };

    assert_eq!(
        summary.gateway_write_calls, 0,
        "CRITICAL: shadow_runner write_calls MUST equal 0"
    );

    if let Some(compat) = compat_opt {
        println!(
            "[config-compat] mapped={} legacy_only={} unknown={} missing_required={} lighter_passive_maker_allowed={}",
            compat.mapped_keys.len(),
            compat.legacy_only_unmapped_keys.len(),
            compat.unknown_keys.len(),
            compat.missing_required_keys.len(),
            compat.lighter_passive_maker_allowed
        );
    }

    if let Some(ref jp) = report_json_path {
        let json_bytes = diff.to_json_pretty()?;
        path_guard.write_exclusive_file(jp, "report_json", json_bytes.as_bytes())?;
        println!("[shadow-runner] wrote JSON diff report to {}", jp.display());
    }
    if let Some(ref mp) = report_md_path {
        let md_bytes = diff.to_markdown();
        path_guard.write_exclusive_file(mp, "report_md", md_bytes.as_bytes())?;
        println!(
            "[shadow-runner] wrote Markdown diff report to {}",
            mp.display()
        );
    }

    println!(
        "[shadow-runner] provenance={} legacy_source={} comparable={} intents={} positions={} write_calls={} risk_halted={} protective_cancels={} mainnet_cutover_authorized={}",
        diff.stream_provenance,
        diff.legacy_baseline_source,
        diff.comparable,
        summary.intents.len(),
        summary.net_positions.len(),
        summary.gateway_write_calls,
        summary.risk_halted,
        summary.protective_cancel_events,
        diff.mainnet_cutover_authorized
    );
    Ok(())
}
