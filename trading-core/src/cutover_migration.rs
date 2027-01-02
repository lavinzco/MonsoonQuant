//! Phase 6 Legacy Engine Migration Drill, Post-Cutover Delta Rollback Guard,
//! and Pre-Cutover Mainnet Readiness Gate.
//!
//! Guarantees:
//! 1. **Copy-Only Non-Destructive Import**: Copies legacy SQLite DB + stop-loss JSON into an
//!    isolated drill workspace after rejecting active WAL/SHM/journal/pending sidecars, records
//!    SHA-256 checksums, and imports positions, open orders, cost basis, fills, funding
//!    settlements, watermarks, pending unattributed records, and stop-loss state into a fresh
//!    `trading-core` v5 SQLite database with explicit per-account identity (`AccountKey`).
//! 2. **Per-Account Audit**: Verifies per `(environment, venue, account_id)` positions, cost
//!    basis, open orders, fill/funding cursors, pending events, and stop-loss state. Any
//!    unresolved discrepancy blocks new risk (`new_risk_blocked = true`).
//! 3. **No Blind Snapshot Rollback**: If new fills or funding settlements occurred after
//!    `cutover_ts_ms`, rollback is refused until those post-cutover flows are backfilled and
//!    re-reconciled against live snapshots, exporting an explicit `PostCutoverDeltaBundle` while
//!    proving the pre-cutover backup files remain untouched.
//! 4. **Mainnet Pre-Cutover Readiness Gate**: Verifies live binary/config version, explicit
//!    non-default mainnet account scope, operator policy, external hard isolation (auto-restart
//!    disabled), dual-switch `MainnetWriteAuthorization`, and zero unresolved discrepancies.

use crate::cutover::{
    compute_post_cutover_ledger_digest, CutoverBackupBinding, CutoverCoordinator, CutoverDecision,
    CutoverPreflightInput, ExternalHardIsolationProof, MainnetPromotionBinding,
    RollbackPreflightInput,
};
use crate::engine::TradingEngine;
use crate::fixed::{Bps, Price, Qty, SignedQty, Usd};
use crate::model::{
    AccountCashflowKind, AccountKey, AccountLedgerEntry, AccountReconcileReport, AccountSnapshot,
    AssetCategory, CoreError, FeeStatus, FillAttribution, FillRecord, FundingAllocationRecord,
    FundingLegAllocation, FundingSettlement, OrderStatus, Side, StrategySubLedgerEntry,
    TrackedOrder, Venue, VenueFundingSettlementMode, DEFAULT_ACCOUNT_ID,
};
use crate::oms::{PairPosition, PairState};
use crate::path_guard::{sha256_hex, sqlite_sidecar_paths};
use crate::shadow::{inspect_legacy_arb5_sqlite_readonly, load_legacy_stop_loss_report};
use crate::storage::{AtomicWriteBatch, Storage, VenueWatermark};
use crate::venue_write::MainnetWriteAuthorization;
use rusqlite::{Connection, OpenFlags};
use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

/// Input parameters for running a Phase 6 legacy DB copy migration drill.
#[derive(Debug, Clone)]
pub struct LegacyMigrationDrillRequest {
    pub legacy_db_path: PathBuf,
    pub legacy_stop_loss_path: PathBuf,
    pub work_dir: PathBuf,
    pub environment: String,
    pub strategy_instance_id: String,
    pub run_id: String,
    /// Explicit mapping from venue to target `account_id` for this cutover scope.
    pub venue_accounts: BTreeMap<Venue, String>,
    pub cutover_ts_ms: i64,
}

/// Persisted backup & cutover point manifest proving pre-cutover files were preserved intact.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CutoverBackupManifest {
    pub cutover_ts_ms: i64,
    pub environment: String,
    pub strategy_instance_id: String,
    pub run_id: String,
    pub legacy_db_sha256: String,
    pub legacy_stop_loss_sha256: String,
    pub backup_legacy_db_path: PathBuf,
    pub backup_stop_loss_path: PathBuf,
    pub migrated_core_db_path: PathBuf,
    #[serde(default)]
    pub state_db_identity: String,
    /// Exact canonical fill keys (`env:venue:account_id:fill_id`) present at cutover baseline (P1-02).
    #[serde(default)]
    pub baseline_fill_keys: Vec<String>,
    /// Exact canonical funding settlement keys (`env:venue:account_id:settlement_id`) present at cutover baseline (P1-02).
    #[serde(default)]
    pub baseline_funding_keys: Vec<String>,
}

/// Per-account migration verification summary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountMigrationAudit {
    pub account_key: AccountKey,
    pub position_legs_count: usize,
    pub total_long_qty_raw: i64,
    pub total_short_qty_raw: i64,
    pub total_long_notional_raw: i128,
    pub total_short_notional_raw: i128,
    pub open_order_count: usize,
    pub imported_fills_count: usize,
    pub imported_funding_count: usize,
    pub fill_cursor_ts_ms: i64,
    pub funding_cursor_ts_ms: i64,
    pub pending_unattributed_count: usize,
    pub discrepancies: Vec<String>,
}

/// Complete report emitted by `drill_import_legacy_copy`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigrationDrillReport {
    pub backup_manifest: CutoverBackupManifest,
    pub per_account_audits: Vec<AccountMigrationAudit>,
    pub stop_loss_tripped: bool,
    pub stop_loss_latched: bool,
    pub stop_loss_last_ts_ms: i64,
    pub pending_risk_events_count: usize,
    pub new_risk_blocked: bool,
    pub blocking_reasons: Vec<String>,
}

fn parse_venue_strict(raw: &str) -> Result<Venue, CoreError> {
    Venue::from_str_opt(raw.trim())
        .ok_or_else(|| CoreError::InvariantViolation(format!("unknown legacy venue '{raw}'")))
}

fn parse_pair_state(raw: &str) -> (PairState, bool) {
    match raw.trim().to_ascii_lowercase().as_str() {
        "flat" => (PairState::Flat, true),
        "makerresting" | "maker_resting" => (PairState::MakerResting, true),
        "hedging" | "hedgingtaker" | "hedging_taker" => (PairState::Hedging, true),
        "pairedactive" | "paired_active" => (PairState::PairedActive, true),
        "closing" | "closingmaker" | "closing_maker" | "closinghedge" | "closing_hedge" => {
            (PairState::Closing, true)
        }
        "reconcilerequired" | "reconcile_required" => (PairState::ReconcileRequired, true),
        _ => (PairState::ReconcileRequired, false),
    }
}

fn parse_side(raw: &str) -> Side {
    if raw.trim().eq_ignore_ascii_case("sell") {
        Side::Sell
    } else {
        Side::Buy
    }
}

fn parse_order_status(raw: &str) -> OrderStatus {
    match raw.trim().to_ascii_lowercase().as_str() {
        "pending_submit" | "pendingsubmit" | "pending" => OrderStatus::PendingSubmit,
        "submitted" => OrderStatus::Submitted,
        "resting" => OrderStatus::Resting,
        "partially_filled" | "partiallyfilled" | "partialfill" | "partial_fill" => {
            OrderStatus::PartiallyFilled
        }
        "filled" => OrderStatus::Filled,
        "pending_cancel" | "pendingcancel" => OrderStatus::PendingCancel,
        "cancelled" | "canceled" => OrderStatus::Cancelled,
        "rejected" => OrderStatus::Rejected,
        "expired" => OrderStatus::Expired,
        _ => OrderStatus::Unknown,
    }
}

fn ensure_frozen_legacy_files(
    db_path: &Path,
    stop_path: &Path,
) -> Result<(Vec<u8>, Vec<u8>), CoreError> {
    for sidecar in sqlite_sidecar_paths(db_path)
        .into_iter()
        .chain([stop_path.with_extension("json.pending")])
    {
        if sidecar.exists() {
            return Err(CoreError::InvariantViolation(format!(
                "unfrozen legacy source sidecar present: {}",
                sidecar.display()
            )));
        }
    }
    let db_bytes = fs::read(db_path)
        .map_err(|e| CoreError::Storage(format!("read legacy db {}: {e}", db_path.display())))?;
    let stop_bytes = fs::read(stop_path)
        .map_err(|e| CoreError::Storage(format!("read legacy stop {}: {e}", stop_path.display())))?;
    Ok((db_bytes, stop_bytes))
}

struct PendingUnattr {
    record_type: String,
    account: AccountKey,
    record_key: String,
    reason: String,
    raw_json: String,
    created_ms: i64,
}

/// Run a non-destructive Phase 6 migration drill on a copy of the legacy SQLite DB and stop-loss
/// JSON, producing a fresh `trading-core` v5 DB, backup manifest, and per-account audit report.
pub fn drill_import_legacy_copy(
    req: &LegacyMigrationDrillRequest,
) -> Result<MigrationDrillReport, CoreError> {
    if req.environment.trim().is_empty()
        || req.strategy_instance_id.trim().is_empty()
        || req.run_id.trim().is_empty()
    {
        return Err(CoreError::InvariantViolation(
            "environment, strategy_instance_id, and run_id must be non-empty".into(),
        ));
    }
    if req.venue_accounts.is_empty() {
        return Err(CoreError::InvariantViolation(
            "venue_accounts scope must not be empty".into(),
        ));
    }

    let (db_bytes, stop_bytes) =
        ensure_frozen_legacy_files(&req.legacy_db_path, &req.legacy_stop_loss_path)?;
    let legacy_db_sha256 = sha256_hex(&db_bytes);
    let legacy_stop_loss_sha256 = sha256_hex(&stop_bytes);

    fs::create_dir_all(&req.work_dir).map_err(|e| {
        CoreError::Storage(format!(
            "create work_dir {}: {e}",
            req.work_dir.display()
        ))
    })?;
    let backup_legacy_db_path = req.work_dir.join("backup_legacy.db");
    let backup_stop_loss_path = req.work_dir.join("backup_stop_loss.json");
    let migrated_core_db_path = req.work_dir.join("migrated_core.db");
    if migrated_core_db_path.exists() {
        return Err(CoreError::InvariantViolation(format!(
            "migrated_core_db_path already exists: {}",
            migrated_core_db_path.display()
        )));
    }
    fs::write(&backup_legacy_db_path, &db_bytes).map_err(|e| {
        CoreError::Storage(format!(
            "write backup_legacy.db {}: {e}",
            backup_legacy_db_path.display()
        ))
    })?;
    fs::write(&backup_stop_loss_path, &stop_bytes).map_err(|e| {
        CoreError::Storage(format!(
            "write backup_stop_loss.json {}: {e}",
            backup_stop_loss_path.display()
        ))
    })?;

    let stop_report = load_legacy_stop_loss_report(&backup_stop_loss_path)?;
    let legacy_inspect = inspect_legacy_arb5_sqlite_readonly(&backup_legacy_db_path)?;

    let legacy_conn = Connection::open_with_flags(
        &backup_legacy_db_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|e| CoreError::Storage(format!("open backup_legacy.db ro: {e}")))?;
    legacy_conn
        .execute_batch("PRAGMA query_only = ON;")
        .map_err(|e| CoreError::Storage(format!("PRAGMA query_only: {e}")))?;

    let mut blocking_reasons: Vec<String> = Vec::new();
    if !legacy_inspect.missing_tables.is_empty() {
        blocking_reasons.push(format!(
            "legacy_missing_tables:{:?}",
            legacy_inspect.missing_tables
        ));
    }
    if stop_report.tripped || stop_report.persisted.latched {
        blocking_reasons.push(format!(
            "legacy_stop_loss_active:tripped={}:latched={}",
            stop_report.tripped, stop_report.persisted.latched
        ));
    }

    // Build per-account audit map initialized for every venue in explicit scope.
    let mut audits: BTreeMap<AccountKey, AccountMigrationAudit> = BTreeMap::new();
    let resolve_acct = |venue: Venue| -> Result<AccountKey, CoreError> {
        let aid = req.venue_accounts.get(&venue).ok_or_else(|| {
            CoreError::InvariantViolation(format!(
                "venue {venue} missing from venue_accounts scope"
            ))
        })?;
        AccountKey::new(&req.environment, venue, aid)
    };
    for (&v, aid) in &req.venue_accounts {
        let ak = AccountKey::new(&req.environment, v, aid)?;
        audits.insert(
            ak.clone(),
            AccountMigrationAudit {
                account_key: ak,
                position_legs_count: 0,
                total_long_qty_raw: 0,
                total_short_qty_raw: 0,
                total_long_notional_raw: 0,
                total_short_notional_raw: 0,
                open_order_count: 0,
                imported_fills_count: 0,
                imported_funding_count: 0,
                fill_cursor_ts_ms: 0,
                funding_cursor_ts_ms: 0,
                pending_unattributed_count: 0,
                discrepancies: Vec::new(),
            },
        );
    }

    // 1. Read legacy positions
    let mut pairs: Vec<PairPosition> = Vec::new();
    let mut pair_by_id: FxHashMap<String, PairPosition> = FxHashMap::default();
    {
        let mut stmt = legacy_conn
            .prepare(
                "SELECT pair_id, symbol, long_venue, short_venue, state,
                        long_qty, short_qty, long_entry_px, short_entry_px,
                        accrued_funding_usd, realized_fees_usd, updated_ms
                 FROM positions ORDER BY pair_id",
            )
            .map_err(|e| CoreError::Storage(format!("prepare legacy positions: {e}")))?;
        let rows = stmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, f64>(5)?,
                    r.get::<_, f64>(6)?,
                    r.get::<_, f64>(7)?,
                    r.get::<_, f64>(8)?,
                    r.get::<_, f64>(9)?,
                    r.get::<_, f64>(10)?,
                    r.get::<_, i64>(11)?,
                ))
            })
            .map_err(|e| CoreError::Storage(format!("query legacy positions: {e}")))?;
        for row in rows {
            let (
                pair_id,
                symbol,
                lv_s,
                sv_s,
                state_s,
                lq_f,
                sq_f,
                lpx_f,
                spx_f,
                fund_f,
                fee_f,
                upd_ms,
            ) = row.map_err(|e| CoreError::Storage(format!("read legacy position: {e}")))?;
            let long_v = parse_venue_strict(&lv_s)?;
            let short_v = parse_venue_strict(&sv_s)?;
            let long_acct = resolve_acct(long_v)?;
            let short_acct = resolve_acct(short_v)?;

            let long_qty = Qty::from_f64_lossy(lq_f.max(0.0)).unwrap_or(Qty::ZERO);
            let short_qty = Qty::from_f64_lossy(sq_f.max(0.0)).unwrap_or(Qty::ZERO);
            let long_notional = if lpx_f > 0.0 && !long_qty.is_zero() {
                Price::from_f64_lossy(lpx_f)
                    .map(|p| p.mul_qty(long_qty))
                    .unwrap_or(Usd::ZERO)
            } else {
                Usd::ZERO
            };
            let short_notional = if spx_f > 0.0 && !short_qty.is_zero() {
                Price::from_f64_lossy(spx_f)
                    .map(|p| p.mul_qty(short_qty))
                    .unwrap_or(Usd::ZERO)
            } else {
                Usd::ZERO
            };
            let target_notional = if long_notional.raw() > 0 {
                long_notional
            } else if short_notional.raw() > 0 {
                short_notional
            } else {
                Usd::from_dollars(100)
            };

            let mut pair = PairPosition::new(
                pair_id.clone(),
                symbol.clone(),
                AssetCategory::Crypto,
                long_v,
                short_v,
                target_notional,
                Bps::ZERO,
                upd_ms,
            );
            pair.strategy_instance_id = req.strategy_instance_id.clone();
            pair.run_id = req.run_id.clone();
            pair.long_leg_id = format!("{}:long:{}", pair.pair_id, long_v.as_str());
            pair.short_leg_id = format!("{}:short:{}", pair.pair_id, short_v.as_str());
            pair.long_account = Some(long_acct.clone());
            pair.short_account = Some(short_acct.clone());
            let (parsed_state, state_known) = parse_pair_state(&state_s);
            pair.state = parsed_state;
            pair.long_qty = long_qty;
            pair.short_qty = short_qty;
            pair.long_notional = long_notional;
            pair.short_notional = short_notional;
            pair.accrued_funding_usd = Usd::from_f64_lossy(fund_f).unwrap_or(Usd::ZERO);
            pair.realized_fees_usd = Usd::from_f64_lossy(fee_f).unwrap_or(Usd::ZERO);
            pair.updated_ms = upd_ms;

            if !long_qty.is_zero() {
                let a = audits.get_mut(&long_acct).unwrap();
                a.position_legs_count += 1;
                a.total_long_qty_raw += long_qty.raw();
                a.total_long_notional_raw += long_notional.raw();
            }
            if !short_qty.is_zero() {
                let a = audits.get_mut(&short_acct).unwrap();
                a.position_legs_count += 1;
                a.total_short_qty_raw += short_qty.raw();
                a.total_short_notional_raw += short_notional.raw();
            }
            if !state_known {
                let msg = format!("unknown_legacy_pair_state:{pair_id}:{state_s}");
                audits
                    .get_mut(&long_acct)
                    .unwrap()
                    .discrepancies
                    .push(msg.clone());
                blocking_reasons.push(msg);
            }
            if matches!(pair.state, PairState::Hedging | PairState::ReconcileRequired) {
                let msg = format!("unresolved_pair_state:{pair_id}:{:?}", pair.state);
                audits
                    .get_mut(&long_acct)
                    .unwrap()
                    .discrepancies
                    .push(msg.clone());
                blocking_reasons.push(msg);
            }
            if (long_qty.raw() - short_qty.raw()).abs() > 0 && pair.state == PairState::PairedActive
            {
                let msg = format!(
                    "unhedged_pair_position:{pair_id}:long={}:short={}",
                    long_qty.raw(),
                    short_qty.raw()
                );
                audits
                    .get_mut(&long_acct)
                    .unwrap()
                    .discrepancies
                    .push(msg.clone());
                blocking_reasons.push(msg);
            }

            pair_by_id.insert(pair_id, pair.clone());
            pairs.push(pair);
        }
    }

    // 2. Read active legacy orders (prefer tracked_orders reconstructed orders; flag unknown/ambiguous!)
    let mut orders: Vec<TrackedOrder> = Vec::new();
    let mut order_pair_by_oid: FxHashMap<(Venue, String), (String, String, String)> =
        FxHashMap::default();
    for active in &legacy_inspect.active_tracked_orders {
        let Some(mut ord) = active.reconstructed.clone() else {
            blocking_reasons.push(format!(
                "unrecoverable_legacy_order:{}",
                active.client_order_id
            ));
            continue;
        };
        let acct = resolve_acct(ord.venue)?;
        let leg_id = pair_by_id
            .get(&ord.pair_id)
            .map(|p| {
                if ord.venue == p.long_venue {
                    p.long_leg_id.clone()
                } else {
                    p.short_leg_id.clone()
                }
            })
            .unwrap_or_else(|| format!("{}:leg:{}", ord.pair_id, ord.venue.as_str()));
        ord.environment = acct.environment.clone();
        ord.account_id = acct.account_id.clone();
        ord.strategy_instance_id = req.strategy_instance_id.clone();
        ord.run_id = req.run_id.clone();
        ord.leg_id = leg_id.clone();
        if matches!(
            ord.status,
            OrderStatus::Unknown | OrderStatus::PendingSubmit | OrderStatus::PendingCancel
        ) {
            let msg = format!(
                "unresolved_open_order_status:{}:{:?}",
                ord.client_order_id, ord.status
            );
            audits
                .get_mut(&acct)
                .unwrap()
                .discrepancies
                .push(msg.clone());
            blocking_reasons.push(msg);
        }
        audits.get_mut(&acct).unwrap().open_order_count += 1;
        if let Some(ref oid) = ord.exchange_order_id {
            order_pair_by_oid.insert(
                (ord.venue, oid.clone()),
                (ord.pair_id.clone(), leg_id, ord.client_order_id.clone()),
            );
        }
        orders.push(ord);
    }

    // Also index historical terminal orders by exchange_order_id for fill attribution!
    {
        let mut stmt = legacy_conn
            .prepare("SELECT client_order_id, exchange_order_id, venue, status FROM orders")
            .map_err(|e| CoreError::Storage(format!("prepare legacy orders: {e}")))?;
        let rows = stmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                ))
            })
            .map_err(|e| CoreError::Storage(format!("query legacy orders: {e}")))?;
        for row in rows {
            let (cid, oid, v_s, st_s) =
                row.map_err(|e| CoreError::Storage(format!("read legacy order: {e}")))?;
            let v = parse_venue_strict(&v_s)?;
            let st = parse_order_status(&st_s);
            if st == OrderStatus::Unknown {
                let acct = resolve_acct(v)?;
                let msg = format!("legacy_order_unknown_status:{cid}");
                audits
                    .get_mut(&acct)
                    .unwrap()
                    .discrepancies
                    .push(msg.clone());
                blocking_reasons.push(msg);
            }
            let pair_opt: Option<String> = legacy_conn
                .query_row(
                    "SELECT pair_id FROM tracked_orders WHERE client_order_id = ?1",
                    [&cid],
                    |r| r.get(0),
                )
                .ok();
            if let Some(pid) = pair_opt {
                let leg_id = pair_by_id
                    .get(&pid)
                    .map(|p| {
                        if v == p.long_venue {
                            p.long_leg_id.clone()
                        } else {
                            p.short_leg_id.clone()
                        }
                    })
                    .unwrap_or_else(|| format!("{pid}:leg:{}", v.as_str()));
                order_pair_by_oid
                    .entry((v, oid))
                    .or_insert((pid, leg_id, cid));
            }
        }
    }

    // 3. Read legacy execution_fills -> FillRecord + FillAttribution / PendingUnattr + Ledger entries
    let mut fills: Vec<FillRecord> = Vec::new();
    let mut fill_attrs: Vec<(AccountKey, String, FillAttribution)> = Vec::new();
    let mut acct_ledger_entries: Vec<AccountLedgerEntry> = Vec::new();
    let mut subledger_entries: Vec<StrategySubLedgerEntry> = Vec::new();
    let mut unattributed_records: Vec<PendingUnattr> = Vec::new();

    {
        let mut stmt = legacy_conn
            .prepare(
                "SELECT venue, fill_id, symbol, order_id, side, qty, price, fee_usd, fee_status,
                        executed_ts_ms, backfilled_ts_ms
                 FROM execution_fills ORDER BY executed_ts_ms, fill_id",
            )
            .map_err(|e| CoreError::Storage(format!("prepare legacy fills: {e}")))?;
        let rows = stmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, f64>(5)?,
                    r.get::<_, f64>(6)?,
                    r.get::<_, Option<f64>>(7)?,
                    r.get::<_, String>(8)?,
                    r.get::<_, i64>(9)?,
                    r.get::<_, i64>(10)?,
                ))
            })
            .map_err(|e| CoreError::Storage(format!("query legacy fills: {e}")))?;
        for row in rows {
            let (v_s, fill_id, symbol, oid, side_s, qty_f, px_f, fee_opt, fee_st_s, exec_ts, bf_ts) =
                row.map_err(|e| CoreError::Storage(format!("read legacy fill: {e}")))?;
            let venue = parse_venue_strict(&v_s)?;
            let acct = resolve_acct(venue)?;
            let fee_status = match (fee_st_s.trim().to_ascii_lowercase().as_str(), fee_opt) {
                ("reported", Some(f)) => {
                    FeeStatus::Reported(Usd::from_f64_lossy(f).unwrap_or(Usd::ZERO))
                }
                ("confirmed_zero", _) => FeeStatus::ConfirmedZero,
                _ => FeeStatus::Missing,
            };
            let matched = order_pair_by_oid.get(&(venue, oid.clone())).cloned();
            let (pair_id_opt, cid_opt, leg_id_opt) = match matched {
                Some((pid, lid, cid)) => (Some(pid), Some(cid), Some(lid)),
                None => (None, None, None),
            };

            let fill = FillRecord {
                environment: acct.environment.clone(),
                account_id: acct.account_id.clone(),
                venue,
                fill_id: fill_id.clone(),
                client_order_id: cid_opt,
                exchange_order_id: Some(oid.clone()),
                pair_id: pair_id_opt.clone(),
                symbol: symbol.clone(),
                side: parse_side(&side_s),
                qty: Qty::from_f64_lossy(qty_f.max(0.0)).unwrap_or(Qty::ZERO),
                price: Price::from_f64_lossy(px_f.max(0.00000001))
                    .unwrap_or(Price::from_int(1).unwrap()),
                fee_status,
                settle_ts_ms: exec_ts,
                backfill_ts_ms: bf_ts,
            };

            let a = audits.get_mut(&acct).unwrap();
            a.imported_fills_count += 1;
            a.fill_cursor_ts_ms = a.fill_cursor_ts_ms.max(exec_ts);

            if let FeeStatus::Reported(fee_usd) = fee_status {
                if !fee_usd.is_zero() {
                    // Model convention: positive fee_usd = fee paid (negative ledger impact),
                    // negative fee_usd = maker rebate received (positive ledger impact).
                    let fee_amt = Usd::from_raw(-fee_usd.raw());
                    acct_ledger_entries.push(AccountLedgerEntry {
                        entry_id: format!("mig:fee:{acct}:{fill_id}"),
                        environment: acct.environment.clone(),
                        venue: acct.venue,
                        account_id: acct.account_id.clone(),
                        event_type: AccountCashflowKind::Fee,
                        source_event_id: fill_id.clone(),
                        currency: "USD".into(),
                        amount: fee_amt,
                        symbol: Some(symbol.clone()),
                        event_ts_ms: exec_ts,
                        posted_ms: req.cutover_ts_ms,
                        raw_voucher_json: Some(
                            serde_json::json!({"legacy_fill_id": fill_id, "order_id": oid})
                                .to_string(),
                        ),
                    });
                    if let (Some(pid), Some(lid)) = (&pair_id_opt, &leg_id_opt) {
                        subledger_entries.push(StrategySubLedgerEntry {
                            entry_id: format!("mig:subfee:{acct}:{fill_id}"),
                            environment: acct.environment.clone(),
                            venue: acct.venue,
                            account_id: acct.account_id.clone(),
                            source_event_type: AccountCashflowKind::Fee,
                            source_event_id: fill_id.clone(),
                            strategy_instance_id: req.strategy_instance_id.clone(),
                            pair_id: pid.clone(),
                            leg_id: lid.clone(),
                            symbol: symbol.clone(),
                            currency: "USD".into(),
                            amount: fee_amt,
                            event_ts_ms: exec_ts,
                            rule_version: "legacy_migration_v1".into(),
                            basis_json: serde_json::json!({"source": "legacy_execution_fills"})
                                .to_string(),
                        });
                    }
                }
            }

            if let (Some(pid), Some(lid)) = (pair_id_opt, leg_id_opt) {
                fill_attrs.push((
                    acct.clone(),
                    fill_id.clone(),
                    FillAttribution {
                        strategy_instance_id: req.strategy_instance_id.clone(),
                        pair_id: pid,
                        leg_id: lid,
                        currency: "USD".into(),
                    },
                ));
            } else {
                a.pending_unattributed_count += 1;
                unattributed_records.push(PendingUnattr {
                    record_type: "legacy_fill".into(),
                    account: acct.clone(),
                    record_key: fill_id.clone(),
                    reason: format!("unmatched_legacy_order_id:{oid}"),
                    raw_json: serde_json::to_string(&fill).unwrap_or_default(),
                    created_ms: req.cutover_ts_ms,
                });
            }

            fills.push(fill);
        }
    }

    // 4. Read legacy funding_settlements -> FundingSettlement + FundingAllocationRecord + Ledger/SubLedger
    let mut funding_settlements: Vec<FundingSettlement> = Vec::new();
    let mut funding_allocations: Vec<FundingAllocationRecord> = Vec::new();
    {
        let mut stmt = legacy_conn
            .prepare(
                "SELECT settlement_id, pair_id, venue, symbol, amount_usd, ts_ms
                 FROM funding_settlements ORDER BY ts_ms, settlement_id",
            )
            .map_err(|e| CoreError::Storage(format!("prepare legacy funding: {e}")))?;
        let rows = stmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, f64>(4)?,
                    r.get::<_, i64>(5)?,
                ))
            })
            .map_err(|e| CoreError::Storage(format!("query legacy funding: {e}")))?;
        for row in rows {
            let (settle_id, pair_id, v_s, symbol, amt_f, ts_ms) =
                row.map_err(|e| CoreError::Storage(format!("read legacy funding: {e}")))?;
            let venue = parse_venue_strict(&v_s)?;
            let acct = resolve_acct(venue)?;
            let amount = Usd::from_f64_lossy(amt_f).unwrap_or(Usd::ZERO);
            let raw_voucher = serde_json::json!({
                "source": "legacy_funding_settlements",
                "settlement_id": settle_id,
                "pair_id": pair_id,
                "venue": venue.as_str(),
                "symbol": symbol,
                "amount_usd": amt_f,
                "ts_ms": ts_ms,
            })
            .to_string();

            let fs_rec = FundingSettlement {
                environment: acct.environment.clone(),
                account_id: acct.account_id.clone(),
                venue,
                settlement_id: settle_id.clone(),
                pair_id: if pair_id.trim().is_empty() {
                    None
                } else {
                    Some(pair_id.clone())
                },
                symbol: symbol.clone(),
                amount_usd: amount,
                settle_ts_ms: ts_ms,
            };

            let a = audits.get_mut(&acct).unwrap();
            a.imported_funding_count += 1;
            a.funding_cursor_ts_ms = a.funding_cursor_ts_ms.max(ts_ms);

            acct_ledger_entries.push(AccountLedgerEntry {
                entry_id: format!("mig:fund:{acct}:{settle_id}"),
                environment: acct.environment.clone(),
                venue: acct.venue,
                account_id: acct.account_id.clone(),
                event_type: AccountCashflowKind::FundingSettlement,
                source_event_id: settle_id.clone(),
                currency: "USD".into(),
                amount,
                symbol: Some(symbol.clone()),
                event_ts_ms: ts_ms,
                posted_ms: req.cutover_ts_ms,
                raw_voucher_json: Some(raw_voucher.clone()),
            });

            let matched_pair = pair_by_id.get(&pair_id);
            let (unattr_amt, leg_allocs, net_attr_qty) = if let Some(p) = matched_pair {
                let (leg_id, pos_signed) = if venue == p.long_venue {
                    (
                        p.long_leg_id.clone(),
                        SignedQty::from_raw(p.long_qty.raw()),
                    )
                } else {
                    (
                        p.short_leg_id.clone(),
                        SignedQty::from_raw(-p.short_qty.raw()),
                    )
                };
                subledger_entries.push(StrategySubLedgerEntry {
                    entry_id: format!("mig:subfund:{acct}:{settle_id}"),
                    environment: acct.environment.clone(),
                    venue: acct.venue,
                    account_id: acct.account_id.clone(),
                    source_event_type: AccountCashflowKind::FundingSettlement,
                    source_event_id: settle_id.clone(),
                    strategy_instance_id: req.strategy_instance_id.clone(),
                    pair_id: p.pair_id.clone(),
                    leg_id: leg_id.clone(),
                    symbol: symbol.clone(),
                    currency: "USD".into(),
                    amount,
                    event_ts_ms: ts_ms,
                    rule_version: "legacy_migration_v1".into(),
                    basis_json: serde_json::json!({
                        "method": "legacy_pair_direct",
                        "pair_id": p.pair_id
                    })
                    .to_string(),
                });
                let leg_alloc = FundingLegAllocation {
                    strategy_instance_id: req.strategy_instance_id.clone(),
                    pair_id: p.pair_id.clone(),
                    leg_id,
                    position_qty_at_settle: pos_signed,
                    weight_numerator: pos_signed.raw().abs() as i128,
                    weight_denominator: pos_signed.raw().abs().max(1) as i128,
                    amount_usd: amount,
                    rounding_adjustment_raw: 0,
                };
                (Usd::ZERO, vec![leg_alloc], pos_signed)
            } else {
                a.pending_unattributed_count += 1;
                unattributed_records.push(PendingUnattr {
                    record_type: "legacy_funding".into(),
                    account: acct.clone(),
                    record_key: settle_id.clone(),
                    reason: format!("unmatched_legacy_pair_id:{pair_id}"),
                    raw_json: raw_voucher.clone(),
                    created_ms: req.cutover_ts_ms,
                });
                (amount, Vec::new(), SignedQty::ZERO)
            };

            funding_allocations.push(FundingAllocationRecord {
                environment: acct.environment.clone(),
                venue: acct.venue,
                account_id: acct.account_id.clone(),
                settlement_id: settle_id.clone(),
                symbol: symbol.clone(),
                currency: "USD".into(),
                settle_ts_ms: ts_ms,
                raw_amount_usd: amount,
                unattributed_amount_usd: unattr_amt,
                rule_version: "legacy_migration_v1".into(),
                settlement_mode: VenueFundingSettlementMode::NettedAccount,
                include_same_ms_fills: false,
                net_attributed_qty: net_attr_qty,
                exchange_position_qty: None,
                funding_rate: None,
                rounding_residual_raw: 0,
                raw_voucher_json: raw_voucher,
                allocations: leg_allocs,
                allocated_ms: req.cutover_ts_ms,
                revision: 1,
                revision_reason: "initial_legacy_migration".into(),
            });
            funding_settlements.push(fs_rec);
        }
    }

    // 5. Check pending legacy deferred hedges in engine_meta & count risk events
    {
        let mut stmt = legacy_conn
            .prepare(
                "SELECT key, value FROM engine_meta WHERE key IN ('deferred_hedges_json', 'deferred_hedges')",
            )
            .map_err(|e| CoreError::Storage(format!("prepare legacy deferred_hedges: {e}")))?;
        let rows = stmt
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
            .map_err(|e| CoreError::Storage(format!("query legacy deferred_hedges: {e}")))?;
        for row in rows {
            let (k, v) =
                row.map_err(|e| CoreError::Storage(format!("read legacy deferred_hedges: {e}")))?;
            let trimmed = v.trim();
            if trimmed.is_empty() || trimmed == "[]" || trimmed == "{}" || trimmed == "null" {
                continue;
            }
            match serde_json::from_str::<serde_json::Value>(trimmed) {
                Ok(serde_json::Value::Array(arr)) if arr.is_empty() => {}
                Ok(serde_json::Value::Object(map)) if map.is_empty() => {}
                Ok(serde_json::Value::Array(arr)) => {
                    blocking_reasons.push(format!(
                        "unresolved_deferred_hedges:{k}:count={}",
                        arr.len()
                    ));
                }
                Ok(serde_json::Value::Object(map)) => {
                    blocking_reasons.push(format!(
                        "unresolved_deferred_hedges:{k}:count={}",
                        map.len()
                    ));
                }
                Ok(_) => {
                    blocking_reasons.push(format!("unresolved_deferred_hedges:{k}:non_empty"));
                }
                Err(_) => {
                    blocking_reasons.push(format!("malformed_deferred_hedges:{k}"));
                }
            }
        }
    }
    let pending_risk_events_count: usize = legacy_conn
        .query_row("SELECT COUNT(*) FROM risk_events", [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap_or(0) as usize;

    // Re-verify frozen source files did not change during import!
    let (after_db_bytes, after_stop_bytes) =
        ensure_frozen_legacy_files(&req.legacy_db_path, &req.legacy_stop_loss_path)?;
    if sha256_hex(&after_db_bytes) != legacy_db_sha256
        || sha256_hex(&after_stop_bytes) != legacy_stop_loss_sha256
    {
        return Err(CoreError::InvariantViolation(
            "legacy source files mutated during migration copy".into(),
        ));
    }

    // 6. Commit all migrated state atomically into fresh trading-core v5 SQLite DB!
    let mut store = Storage::open_file(&migrated_core_db_path)?;
    store.set_migration_run_id_once(&req.run_id)?;
    let state_db_identity = store.state_db_identity()?;
    let mut batch = AtomicWriteBatch {
        stop_loss: Some(&stop_report.persisted),
        ..Default::default()
    };
    for p in &pairs {
        batch.positions.push(p);
    }
    for o in &orders {
        batch.orders.push(o);
    }
    for f in &fills {
        batch.fills.push(f);
    }
    for (ak, fid, fa) in &fill_attrs {
        batch
            .fill_attributions
            .push((ak.clone(), fid.as_str(), fa));
    }
    for fs_rec in &funding_settlements {
        batch.funding_settlements.push(fs_rec);
    }
    for alloc in &funding_allocations {
        batch.funding_allocations.push(alloc);
    }
    for le in &acct_ledger_entries {
        batch.account_ledger_entries.push(le);
    }
    for se in &subledger_entries {
        batch.strategy_subledger_entries.push(se);
    }
    for ur in &unattributed_records {
        batch.upsert_unattributed.push((
            ur.record_type.as_str(),
            ur.account.clone(),
            ur.record_key.as_str(),
            ur.reason.as_str(),
            ur.raw_json.as_str(),
            ur.created_ms,
        ));
    }
    store.commit_batch(&batch)?;

    // Persist per-account fill & funding watermarks so cutover & subsequent backfill resume cleanly!
    for (ak, audit) in &audits {
        let fill_ts = if audit.fill_cursor_ts_ms > 0 {
            audit.fill_cursor_ts_ms
        } else {
            req.cutover_ts_ms
        };
        let fund_ts = if audit.funding_cursor_ts_ms > 0 {
            audit.funding_cursor_ts_ms
        } else {
            req.cutover_ts_ms
        };
        let wm = VenueWatermark::for_account(
            ak,
            Some(format!("migrated-fill-ts:{fill_ts}")),
            fill_ts,
            req.cutover_ts_ms,
        );
        let fwm = VenueWatermark::for_account(
            ak,
            Some(format!("migrated-funding-ts:{fund_ts}")),
            fund_ts,
            req.cutover_ts_ms,
        );
        let mut wb = AtomicWriteBatch::default();
        wb.watermark = Some(&wm);
        wb.funding_watermark = Some(&fwm);
        store.commit_batch(&wb)?;
    }

    let mut baseline_fill_keys: Vec<String> = fills
        .iter()
        .map(|f| format!("{}:{}:{}:{}", f.environment, f.venue.as_str(), f.account_id, f.fill_id))
        .collect();
    baseline_fill_keys.sort();
    let mut baseline_funding_keys: Vec<String> = funding_settlements
        .iter()
        .map(|f| {
            format!(
                "{}:{}:{}:{}",
                f.environment,
                f.venue.as_str(),
                f.account_id,
                f.settlement_id
            )
        })
        .collect();
    baseline_funding_keys.sort();

    let backup_manifest = CutoverBackupManifest {
        cutover_ts_ms: req.cutover_ts_ms,
        environment: req.environment.clone(),
        strategy_instance_id: req.strategy_instance_id.clone(),
        run_id: req.run_id.clone(),
        legacy_db_sha256,
        legacy_stop_loss_sha256,
        backup_legacy_db_path,
        backup_stop_loss_path,
        migrated_core_db_path,
        state_db_identity,
        baseline_fill_keys,
        baseline_funding_keys,
    };
    let manifest_path = req.work_dir.join("cutover_backup_manifest.json");
    let manifest_json = serde_json::to_string_pretty(&backup_manifest)
        .map_err(|e| CoreError::Storage(format!("serialize manifest: {e}")))?;
    fs::write(&manifest_path, manifest_json).map_err(|e| {
        CoreError::Storage(format!("write manifest {}: {e}", manifest_path.display()))
    })?;

    let per_account_audits: Vec<AccountMigrationAudit> = audits.into_values().collect();
    let new_risk_blocked = !blocking_reasons.is_empty()
        || per_account_audits
            .iter()
            .any(|a| !a.discrepancies.is_empty());

    Ok(MigrationDrillReport {
        backup_manifest,
        per_account_audits,
        stop_loss_tripped: stop_report.tripped,
        stop_loss_latched: stop_report.persisted.latched,
        stop_loss_last_ts_ms: stop_report.last_ts_ms,
        pending_risk_events_count,
        new_risk_blocked,
        blocking_reasons,
    })
}

/// Exported post-cutover delta bundle required before any rollback when trades/funding occurred
/// after `cutover_ts_ms`, preventing blind overwrite with the pre-cutover legacy snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PostCutoverDeltaBundle {
    pub cutover_ts_ms: i64,
    pub backup_legacy_db_sha256: String,
    pub post_cutover_fills: Vec<FillRecord>,
    pub post_cutover_funding: Vec<FundingSettlement>,
    pub reconciled_positions: Vec<(Venue, String, SignedQty)>,
}

/// Result of `verify_post_cutover_rollback_safety`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RollbackSafetyReport {
    pub safe_to_rollback: bool,
    pub backup_intact: bool,
    pub post_cutover_fills_count: usize,
    pub post_cutover_funding_count: usize,
    pub blocking_reasons: Vec<String>,
    pub delta_bundle: Option<PostCutoverDeltaBundle>,
}

/// Inputs for `verify_post_cutover_rollback_safety` enforcing account-scoped position matching,
/// snapshot freshness, and open/orphan order verification.
#[derive(Debug, Clone)]
pub struct RollbackSafetyInput<'a> {
    pub manifest: &'a CutoverBackupManifest,
    pub expected_venue_accounts: &'a BTreeMap<Venue, String>,
    pub post_cutover_snapshots: &'a [AccountSnapshot],
    pub now_ms: i64,
    pub max_snapshot_age_ms: i64,
}

/// Verify that rolling back after `cutover_ts_ms` NEVER blindly overwrites new post-cutover
/// fills/funding with the old snapshot:
/// 1. Pre-cutover backup files MUST still match their original SHA-256 checksums.
/// 2. Every venue in `expected_venue_accounts` MUST provide a fresh snapshot (`<= max_snapshot_age_ms`,
///    `>= cutover_ts_ms`, `>= max_post_cutover_fill_ts`) with exact matching `account_id`.
/// 3. Live exchange positions MUST match `engine.oms` positions per `(AccountKey, symbol)`.
/// 4. Live exchange open orders MUST match `engine.oms.active_orders()` per `AccountKey` (zero
///    orphan exchange orders and zero missing active OMS orders).
/// 5. When clean, returns an explicit `PostCutoverDeltaBundle` containing all flows after
///    `cutover_ts_ms` so the operator can carry them forward cleanly.
pub fn verify_post_cutover_rollback_safety(
    engine: &TradingEngine,
    input: &RollbackSafetyInput<'_>,
) -> Result<RollbackSafetyReport, CoreError> {
    let manifest = input.manifest;
    let mut blocking_reasons = Vec::new();

    // 1. Verify pre-cutover backup files are untouched AND engine matches manifest DB UUID (P1-01)
    let backup_db_ok = fs::read(&manifest.backup_legacy_db_path)
        .map(|b| sha256_hex(&b) == manifest.legacy_db_sha256)
        .unwrap_or(false);
    let backup_stop_ok = fs::read(&manifest.backup_stop_loss_path)
        .map(|b| sha256_hex(&b) == manifest.legacy_stop_loss_sha256)
        .unwrap_or(false);
    let backup_intact = backup_db_ok && backup_stop_ok;
    if !backup_intact {
        blocking_reasons.push("pre_cutover_backup_missing_or_corrupted".into());
    }
    if !manifest.state_db_identity.trim().is_empty() {
        let eng_db_id = engine.oms.storage().state_db_identity()?;
        if eng_db_id != manifest.state_db_identity {
            blocking_reasons.push(format!(
                "rollback_engine_state_db_identity_mismatch:engine='{eng_db_id}':manifest='{}'",
                manifest.state_db_identity
            ));
        }
    }

    // 2. Collect ALL newly added fills & funding settlements since cutover baseline (P1-02):
    //    Uses baseline key sets so late-arriving historical backfills with `settle_ts_ms <= cutover_ts_ms`
    //    are ALWAYS captured in the rollback delta bundle!
    let loaded = engine.oms.storage().load_all()?;
    let base_fill_set: FxHashSet<&str> = manifest
        .baseline_fill_keys
        .iter()
        .map(String::as_str)
        .collect();
    let base_fund_set: FxHashSet<&str> = manifest
        .baseline_funding_keys
        .iter()
        .map(String::as_str)
        .collect();
    let post_fills: Vec<FillRecord> = loaded
        .fills
        .into_iter()
        .filter(|f| {
            let k = format!(
                "{}:{}:{}:{}",
                f.environment,
                f.venue.as_str(),
                f.account_id,
                f.fill_id
            );
            !base_fill_set.contains(k.as_str())
        })
        .collect();
    let post_funding: Vec<FundingSettlement> = loaded
        .funding_settlements
        .into_iter()
        .filter(|f| {
            let k = format!(
                "{}:{}:{}:{}",
                f.environment,
                f.venue.as_str(),
                f.account_id,
                f.settlement_id
            );
            !base_fund_set.contains(k.as_str())
        })
        .collect();
    let max_post_event_ts = post_fills
        .iter()
        .map(|f| f.settle_ts_ms)
        .chain(post_funding.iter().map(|f| f.settle_ts_ms))
        .max()
        .unwrap_or(manifest.cutover_ts_ms);

    // 3. Validate snapshot coverage, uniqueness, account_id identity, and freshness (P1)
    let mut seen_venues: FxHashSet<Venue> = FxHashSet::default();
    let mut seen_accounts: FxHashSet<AccountKey> = FxHashSet::default();
    let mut snap_pos_by_acct: BTreeMap<(AccountKey, String), SignedQty> = BTreeMap::new();
    let mut snap_pos_by_venue: BTreeMap<(Venue, String), SignedQty> = BTreeMap::new();
    let mut snap_orders_by_acct: BTreeMap<AccountKey, Vec<&crate::model::SnapshotOpenOrder>> =
        BTreeMap::new();

    for snap in input.post_cutover_snapshots {
        seen_venues.insert(snap.venue);
        let expected_aid = input.expected_venue_accounts.get(&snap.venue);
        let actual_aid = snap
            .account_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        match (expected_aid, actual_aid) {
            (Some(exp), Some(act)) if exp == act => {}
            (Some(exp), act) => {
                blocking_reasons.push(format!(
                    "snapshot_account_mismatch:{}:expected={exp}:actual={act:?}",
                    snap.venue
                ));
            }
            (None, _) => {
                blocking_reasons.push(format!("unexpected_snapshot_venue:{}", snap.venue));
            }
        }

        let aid_for_key = actual_aid.unwrap_or(DEFAULT_ACCOUNT_ID);
        let ak = AccountKey::normalized(&manifest.environment, snap.venue, aid_for_key);
        if !seen_accounts.insert(ak.clone()) {
            blocking_reasons.push(format!("duplicate_snapshot_for_account:{ak}"));
            continue;
        }

        if snap.ts_ms <= 0 || snap.ts_ms > input.now_ms {
            blocking_reasons.push(format!(
                "invalid_snapshot_ts:{}:ts={}:now={}",
                snap.venue, snap.ts_ms, input.now_ms
            ));
        } else {
            let age = input.now_ms.saturating_sub(snap.ts_ms);
            if age > input.max_snapshot_age_ms {
                blocking_reasons.push(format!(
                    "stale_snapshot:{}:age_ms={age}:max_age_ms={}",
                    snap.venue, input.max_snapshot_age_ms
                ));
            }
            if snap.ts_ms < manifest.cutover_ts_ms || snap.ts_ms < max_post_event_ts {
                blocking_reasons.push(format!(
                    "snapshot_predates_post_cutover_flow:{}:snap_ts={}:min_required={}",
                    snap.venue,
                    snap.ts_ms,
                    manifest.cutover_ts_ms.max(max_post_event_ts)
                ));
            }
        }

        let mut seen_syms_in_snap: FxHashSet<&str> = FxHashSet::default();
        for (sym, qty) in &snap.positions {
            if !seen_syms_in_snap.insert(sym.as_str()) {
                blocking_reasons.push(format!("duplicate_position_entry_in_snapshot:{ak}:{sym}"));
                continue;
            }
            if !qty.is_zero() {
                snap_pos_by_acct.insert((ak.clone(), sym.clone()), *qty);
                let ev = snap_pos_by_venue
                    .entry((snap.venue, sym.clone()))
                    .or_insert(SignedQty::ZERO);
                *ev = SignedQty::from_raw(ev.raw().saturating_add(qty.raw()));
            }
        }
        let mut seen_oids_in_snap: FxHashSet<&str> = FxHashSet::default();
        for live in &snap.open_orders {
            if !seen_oids_in_snap.insert(live.exchange_order_id.as_str()) {
                blocking_reasons.push(format!(
                    "duplicate_open_order_in_snapshot:{ak}:oid={}",
                    live.exchange_order_id
                ));
                continue;
            }
            snap_orders_by_acct.entry(ak.clone()).or_default().push(live);
        }
    }

    for &req_v in input.expected_venue_accounts.keys() {
        if !seen_venues.contains(&req_v) {
            blocking_reasons.push(format!("missing_post_cutover_snapshot:{req_v}"));
        }
    }

    // 4. Compare engine OMS net positions vs snapshots per (AccountKey, symbol)
    let mut oms_pos_by_acct: BTreeMap<(AccountKey, String), SignedQty> = BTreeMap::new();
    for (_, pair) in engine.oms.positions() {
        if !pair.long_qty.is_zero() {
            let lak = pair.long_account_key();
            let e = oms_pos_by_acct
                .entry((lak, pair.symbol.clone()))
                .or_insert(SignedQty::ZERO);
            *e = SignedQty::from_raw(e.raw().saturating_add(pair.long_qty.raw()));
        }
        if !pair.short_qty.is_zero() {
            let sak = pair.short_account_key();
            let e = oms_pos_by_acct
                .entry((sak, pair.symbol.clone()))
                .or_insert(SignedQty::ZERO);
            *e = SignedQty::from_raw(e.raw().saturating_sub(pair.short_qty.raw()));
        }
    }

    let all_pos_keys: FxHashSet<(AccountKey, String)> = oms_pos_by_acct
        .keys()
        .chain(snap_pos_by_acct.keys())
        .cloned()
        .collect();
    for (ak, sym) in all_pos_keys {
        let oq = oms_pos_by_acct
            .get(&(ak.clone(), sym.clone()))
            .copied()
            .unwrap_or(SignedQty::ZERO);
        let sq = snap_pos_by_acct
            .get(&(ak.clone(), sym.clone()))
            .copied()
            .unwrap_or(SignedQty::ZERO);
        if oq != sq {
            blocking_reasons.push(format!(
                "post_cutover_position_unreconciled:{ak}:{sym}:oms={}:snapshot={}",
                oq.raw(),
                sq.raw()
            ));
        }
    }

    // 5. Verify open orders per AccountKey (no orphan exchange orders, no missing active OMS orders)
    let active_oms_orders = engine.oms.active_orders();
    let mut matched_oms_cids: FxHashSet<&str> = FxHashSet::default();
    for (ak, live_orders) in &snap_orders_by_acct {
        for live in live_orders {
            let found = active_oms_orders.iter().find(|o| {
                o.account_key() == *ak
                    && o.symbol == live.symbol
                    && o.side == live.side
                    && o.remaining_qty() == live.remaining_qty
                    && o.exchange_order_id.as_deref() == Some(live.exchange_order_id.as_str())
                    && (live.client_order_id.is_none()
                        || live.client_order_id.as_deref() == Some(o.client_order_id.as_str()))
            });
            match found {
                Some(o) => {
                    if !matched_oms_cids.insert(o.client_order_id.as_str()) {
                        blocking_reasons.push(format!(
                            "duplicate_open_order_match_in_snapshot:{ak}:oid={}:cid={}",
                            live.exchange_order_id, o.client_order_id
                        ));
                    }
                }
                None => {
                    blocking_reasons.push(format!(
                        "orphan_open_order_on_exchange:{ak}:oid={}:sym={}",
                        live.exchange_order_id, live.symbol
                    ));
                }
            }
        }
    }
    for o in &active_oms_orders {
        if !matched_oms_cids.contains(o.client_order_id.as_str()) {
            blocking_reasons.push(format!(
                "active_order_missing_on_exchange:{}:cid={}",
                o.account_key(),
                o.client_order_id
            ));
        }
    }

    if !loaded.reconcile_locks.is_empty() {
        blocking_reasons.push(format!(
            "unresolved_reconcile_locks:{}",
            loaded.reconcile_locks.len()
        ));
    }

    let safe_to_rollback = blocking_reasons.is_empty();
    let delta_bundle = if safe_to_rollback {
        Some(PostCutoverDeltaBundle {
            cutover_ts_ms: manifest.cutover_ts_ms,
            backup_legacy_db_sha256: manifest.legacy_db_sha256.clone(),
            post_cutover_fills: post_fills.clone(),
            post_cutover_funding: post_funding.clone(),
            reconciled_positions: snap_pos_by_venue
                .into_iter()
                .map(|((v, s), q)| (v, s, q))
                .collect(),
        })
    } else {
        None
    };

    Ok(RollbackSafetyReport {
        safe_to_rollback,
        backup_intact,
        post_cutover_fills_count: post_fills.len(),
        post_cutover_funding_count: post_funding.len(),
        blocking_reasons,
        delta_bundle,
    })
}

/// Inputs for the Phase 6 production mainnet pre-cutover readiness gate.
#[derive(Debug, Clone)]
pub struct MainnetCutoverReadinessInput<'a> {
    pub live_binary_version: String,
    pub config_version: String,
    pub account_scope: Vec<AccountKey>,
    pub write_auth: MainnetWriteAuthorization,
    pub operator_policy_count: usize,
    pub isolation_proof: ExternalHardIsolationProof,
    pub min_external_fence_token: u64,
    pub migration_report: &'a MigrationDrillReport,
    pub account_reconcile_reports: &'a [AccountReconcileReport],
    pub now_ms: i64,
    pub max_evidence_age_ms: i64,
}

/// Outcome of `verify_mainnet_cutover_readiness`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MainnetCutoverReadinessReport {
    pub ready_for_cutover: bool,
    pub new_risk_blocked: bool,
    pub blocking_reasons: Vec<String>,
}

/// Fail-closed pre-cutover gate checking online version, explicit mainnet account scope,
/// migration report environment & per-account binding, evidence freshness, operator policy,
/// dual-switch mainnet authorization, external hard isolation (no daemon auto-restart),
/// and zero unresolved position / open-order / stop-loss / reconcile discrepancies.
pub fn verify_mainnet_cutover_readiness(
    input: &MainnetCutoverReadinessInput<'_>,
) -> MainnetCutoverReadinessReport {
    let mut reasons = Vec::new();

    if input.live_binary_version.trim().is_empty() {
        reasons.push("missing_live_binary_version".into());
    }
    if input.config_version.trim().is_empty() {
        reasons.push("missing_config_version".into());
    }
    let mut scope_accts: FxHashSet<&AccountKey> = FxHashSet::default();
    if input.account_scope.is_empty() {
        reasons.push("empty_mainnet_account_scope".into());
    }
    for ak in &input.account_scope {
        if !scope_accts.insert(ak) {
            reasons.push(format!("duplicate_account_in_scope:{ak}"));
        }
        if ak.environment != "mainnet_live" {
            reasons.push(format!("non_mainnet_account_in_scope:{ak}"));
        }
        if ak.account_id.trim().is_empty() || ak.account_id == DEFAULT_ACCOUNT_ID {
            reasons.push(format!(
                "default_or_empty_account_id_forbidden_on_mainnet:{ak}"
            ));
        }
    }
    if !input.write_auth.is_authorized() {
        reasons.push("mainnet_dual_switch_rejected:allow_mainnet_write_or_token_invalid".into());
    }
    if input.operator_policy_count == 0 {
        reasons.push("operator_control_policy_empty".into());
    }

    input.isolation_proof.validate_common(
        crate::cutover::WriterOwner::Legacy,
        input.min_external_fence_token,
        true,
        &mut reasons,
    );

    // Bind migration report environment, freshness, and exact bidirectional account-set equality (P1)
    let mig_env = input.migration_report.backup_manifest.environment.trim();
    if mig_env != "mainnet_live" {
        reasons.push(format!(
            "migration_environment_mismatch:expected=mainnet_live:actual={mig_env}"
        ));
    }
    let cutover_ts = input.migration_report.backup_manifest.cutover_ts_ms;
    if cutover_ts <= 0
        || cutover_ts > input.now_ms
        || input.now_ms.saturating_sub(cutover_ts) > input.max_evidence_age_ms
    {
        reasons.push(format!(
            "stale_or_invalid_migration_manifest_ts:cutover_ts={cutover_ts}:now_ms={}:max_age_ms={}",
            input.now_ms, input.max_evidence_age_ms
        ));
    }
    if input.migration_report.per_account_audits.is_empty() {
        reasons.push("empty_migration_per_account_audits".into());
    }
    let mut migrated_accts: FxHashSet<&AccountKey> = FxHashSet::default();
    for audit in &input.migration_report.per_account_audits {
        if !migrated_accts.insert(&audit.account_key) {
            reasons.push(format!(
                "duplicate_migrated_account_audit:{}",
                audit.account_key
            ));
        }
        if audit.account_key.environment != "mainnet_live" {
            reasons.push(format!(
                "non_mainnet_migrated_account_audit:{}",
                audit.account_key
            ));
        }
        if !audit.discrepancies.is_empty() {
            reasons.push(format!(
                "migrated_account_audit_has_discrepancies:{}:count={}",
                audit.account_key,
                audit.discrepancies.len()
            ));
        }
    }
    for ak in &input.account_scope {
        if !migrated_accts.contains(ak) {
            reasons.push(format!("missing_migrated_account_audit:{ak}"));
        }
    }
    for ak in &migrated_accts {
        if !scope_accts.contains(ak) {
            reasons.push(format!("migrated_account_omitted_from_mainnet_scope:{ak}"));
        }
    }

    if input.migration_report.stop_loss_tripped || input.migration_report.stop_loss_latched {
        reasons.push("unresolved_stop_loss_latch_in_migration_report".into());
    }
    if input.migration_report.new_risk_blocked {
        for r in &input.migration_report.blocking_reasons {
            reasons.push(format!("migration_discrepancy:{r}"));
        }
    }

    let mut reconciled_accts: FxHashSet<&AccountKey> = FxHashSet::default();
    for rr in input.account_reconcile_reports {
        if !reconciled_accts.insert(&rr.account) {
            reasons.push(format!("duplicate_account_reconcile_report:{}", rr.account));
        }
        if rr.checked_ms <= 0
            || rr.checked_ms > input.now_ms
            || input.now_ms.saturating_sub(rr.checked_ms) > input.max_evidence_age_ms
        {
            reasons.push(format!(
                "stale_or_invalid_reconcile_report:{}:checked_ms={}:now_ms={}",
                rr.account, rr.checked_ms, input.now_ms
            ));
        }
        if !rr.is_clean || rr.new_risk_restricted {
            reasons.push(format!(
                "account_reconcile_not_clean:{}:discrepancies={}",
                rr.account,
                rr.discrepancies.len()
            ));
        }
    }
    for ak in &input.account_scope {
        if !reconciled_accts.contains(ak) {
            reasons.push(format!("missing_account_reconcile_report:{ak}"));
        }
    }
    for ak in &reconciled_accts {
        if !scope_accts.contains(ak) {
            reasons.push(format!("reconciled_account_omitted_from_mainnet_scope:{ak}"));
        }
    }

    let ready = reasons.is_empty();
    MainnetCutoverReadinessReport {
        ready_for_cutover: ready,
        new_risk_blocked: !ready,
        blocking_reasons: reasons,
    }
}

/// Unified, cross-bound, single-transaction mainnet cutover promotion flow (P0-01 & P0-02):
/// 1. Runs `verify_mainnet_cutover_readiness` (refuses immediately if not ready).
/// 2. Cross-verifies that `engine`, `preflight`, `readiness_input`, and `migration_report` all
///    belong to the EXACT same `mainnet_live` environment, account set, internal `state_db_identity`
///    (`database_uuid + migration_run_id`), and `ExternalHardIsolationProof` (P0-01).
/// 3. Calls `coord.attempt_mainnet_cutover_to_core_atomic` to commit `writer_lease`,
///    `revoked_instances`, `cutover_audit`, `promotion_bindings`, AND `cutover_backup_bindings`
///    in ONE single atomic SQLite transaction (P0-02).
pub fn promote_mainnet_core_with_readiness(
    coord: &mut CutoverCoordinator,
    engine: &TradingEngine,
    preflight: &CutoverPreflightInput,
    readiness_input: &MainnetCutoverReadinessInput<'_>,
    now_ms: i64,
) -> Result<CutoverDecision, CoreError> {
    // P1-04: Unify readiness evaluation clock to the ACTUAL promotion execution clock (`now_ms`)!
    if readiness_input.now_ms > now_ms {
        return Ok(CutoverDecision::Refused {
            reasons: vec![format!(
                "readiness_clock_ahead_of_promotion:readiness_now_ms={}:promotion_now_ms={now_ms}",
                readiness_input.now_ms
            )],
        });
    }
    let mut unified_readiness_input = readiness_input.clone();
    unified_readiness_input.now_ms = now_ms;
    let readiness = verify_mainnet_cutover_readiness(&unified_readiness_input);
    if !readiness.ready_for_cutover {
        return Ok(CutoverDecision::Refused {
            reasons: readiness.blocking_reasons,
        });
    }

    let m = &readiness_input.migration_report.backup_manifest;
    let mut cross_reasons = Vec::new();

    // P1-03: Re-verify pre-cutover backup files on disk BEFORE allowing mainnet promotion!
    let backup_db_ok = fs::read(&m.backup_legacy_db_path)
        .map(|b| sha256_hex(&b) == m.legacy_db_sha256)
        .unwrap_or(false);
    let backup_stop_ok = fs::read(&m.backup_stop_loss_path)
        .map(|b| sha256_hex(&b) == m.legacy_stop_loss_sha256)
        .unwrap_or(false);
    if !backup_db_ok || !backup_stop_ok {
        cross_reasons.push("pre_cutover_backup_missing_or_corrupted".into());
    }

    // 1. Bind engine's internal SQLite database_uuid + migration_run_id to migration manifest!
    let engine_db_id = engine.oms.storage().state_db_identity()?;
    if m.state_db_identity.trim().is_empty() || engine_db_id != m.state_db_identity {
        cross_reasons.push(format!(
            "engine_state_db_identity_mismatch:engine='{engine_db_id}':manifest='{}'",
            m.state_db_identity
        ));
    }

    // 2. Bind preflight isolation proof to readiness isolation proof
    if preflight.external_isolation != readiness_input.isolation_proof {
        cross_reasons.push("preflight_isolation_proof_mismatch_with_readiness".into());
    }

    // 3. Bind preflight expected_venue_accounts & required_venues to exact readiness account_scope
    let mut scope_set: FxHashSet<AccountKey> = FxHashSet::default();
    let mut scope_venues: FxHashSet<Venue> = FxHashSet::default();
    let mut scope_aid_by_venue: BTreeMap<Venue, String> = BTreeMap::new();
    for ak in &readiness_input.account_scope {
        scope_set.insert(ak.clone());
        scope_venues.insert(ak.venue);
        scope_aid_by_venue.insert(ak.venue, ak.account_id.clone());
    }

    let mut preflight_accts: FxHashSet<AccountKey> = FxHashSet::default();
    for (v, aid) in &preflight.expected_venue_accounts {
        let ak = AccountKey::normalized("mainnet_live", *v, aid);
        if !preflight_accts.insert(ak.clone()) {
            cross_reasons.push(format!("preflight_duplicate_expected_account:{ak}"));
        }
    }
    if preflight_accts != scope_set {
        cross_reasons.push(format!(
            "preflight_accounts_mismatch_with_readiness:preflight={preflight_accts:?}:readiness={scope_set:?}"
        ));
    }

    let preflight_venues: FxHashSet<Venue> = preflight.required_venues.iter().copied().collect();
    if preflight_venues != scope_venues {
        cross_reasons.push(format!(
            "preflight_required_venues_mismatch:preflight={preflight_venues:?}:readiness={scope_venues:?}"
        ));
    }

    // 4. Bind every snapshot & registered engine gateway account_id to mainnet readiness scope
    for snap in &preflight.live_snapshots {
        let exp_aid = scope_aid_by_venue.get(&snap.venue).map(String::as_str);
        if snap.account_id.as_deref() != exp_aid {
            cross_reasons.push(format!(
                "preflight_snapshot_account_mismatch:{}:snap={:?}:expected={exp_aid:?}",
                snap.venue, snap.account_id
            ));
        }
    }
    for (v, exp_aid) in &scope_aid_by_venue {
        match engine.ems.gateway(*v) {
            Some(gw) => {
                if gw.account_id().as_deref() != Some(exp_aid.as_str()) {
                    cross_reasons.push(format!(
                        "engine_gateway_account_mismatch:{v}:gateway={:?}:expected={exp_aid}",
                        gw.account_id()
                    ));
                }
            }
            None => {
                cross_reasons.push(format!("engine_missing_gateway_for_mainnet_venue:{v}"));
            }
        }
    }

    // 5. Bind every OMS position & active order to mainnet_live and readiness account_scope
    for (_, pair) in engine.oms.positions() {
        for ak in [pair.long_account_key(), pair.short_account_key()] {
            if ak.environment != "mainnet_live" || !scope_set.contains(&ak) {
                cross_reasons.push(format!(
                    "engine_position_outside_mainnet_scope:{}:acct={ak}",
                    pair.pair_id
                ));
            }
        }
    }
    for ord in engine.oms.active_orders() {
        let ak = ord.account_key();
        if ak.environment != "mainnet_live" || !scope_set.contains(&ak) {
            cross_reasons.push(format!(
                "engine_order_outside_mainnet_scope:{}:acct={ak}",
                ord.client_order_id
            ));
        }
    }

    if !cross_reasons.is_empty() {
        return Ok(CutoverDecision::Refused {
            reasons: cross_reasons,
        });
    }

    let digest_payload = format!(
        "{}|{}|{}|{}|{}|{}",
        readiness_input.live_binary_version,
        readiness_input.config_version,
        m.run_id,
        engine_db_id,
        m.legacy_db_sha256,
        m.legacy_stop_loss_sha256
    );
    let binding = MainnetPromotionBinding {
        environment: m.environment.clone(),
        accounts: readiness_input.account_scope.clone(),
        migration_run_id: m.run_id.clone(),
        state_db_identity: engine_db_id,
        readiness_verified: true,
        readiness_digest: sha256_hex(digest_payload.as_bytes()),
    };
    let loaded_baseline = engine.oms.storage().load_all()?;
    let baseline_ledger_digest =
        compute_post_cutover_ledger_digest(&loaded_baseline, m.cutover_ts_ms);
    let backup = CutoverBackupBinding {
        cutover_ts_ms: m.cutover_ts_ms,
        backup_legacy_db_path: m.backup_legacy_db_path.clone(),
        legacy_db_sha256: m.legacy_db_sha256.clone(),
        backup_stop_loss_path: m.backup_stop_loss_path.clone(),
        legacy_stop_loss_sha256: m.legacy_stop_loss_sha256.clone(),
        baseline_ledger_digest,
    };
    coord.attempt_mainnet_cutover_to_core_atomic(engine, preflight, &binding, &backup, now_ms)
}

/// Unified reconciled rollback flow (P1-02 & P1-03):
/// 1. Runs `verify_post_cutover_rollback_safety` (refuses immediately if backup corrupted,
///    duplicate/stale snapshots, orphan orders, or unreconciled positions).
/// 2. Computes the live ledger post-cutover digest (`compute_post_cutover_ledger_digest`) and
///    records it in `lease.db` (`cutover_backup_bindings`), propagating any storage error.
/// 3. Executes `coord.attempt_rollback_to_legacy` (which independently re-checks backup SHA-256
///    and recomputes the live ledger digest right before committing rollback).
pub fn attempt_reconciled_rollback_to_legacy(
    coord: &mut CutoverCoordinator,
    engine: &TradingEngine,
    safety_input: &RollbackSafetyInput<'_>,
    rollback_input: &RollbackPreflightInput,
    reason: &str,
    now_ms: i64,
) -> Result<(RollbackSafetyReport, CutoverDecision), CoreError> {
    let safety = verify_post_cutover_rollback_safety(engine, safety_input)?;
    if !safety.safe_to_rollback {
        let reasons = safety.blocking_reasons.clone();
        return Ok((safety, CutoverDecision::Refused { reasons }));
    }
    let loaded = engine.oms.storage().load_all()?;
    let live_digest =
        compute_post_cutover_ledger_digest(&loaded, safety_input.manifest.cutover_ts_ms);
    let cur_epoch = coord.current_lease().epoch;
    coord.record_verified_rollback_delta(cur_epoch, &live_digest, now_ms)?;
    let dec = coord.attempt_rollback_to_legacy(engine, rollback_input, reason, now_ms)?;
    Ok((safety, dec))
}
