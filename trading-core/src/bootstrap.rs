//! Shared startup bootstrap, gateway account-identity resolution, and legacy default-account
//! history audit/migration utilities (R03 + R04).
//!
//! Used directly by `src/bin/live_runner.rs` AND integration tests so startup initialization,
//! multi-account reader indexing, initial fill backfill, and initial balance baseline persistence
//! execute the exact same code path.

use crate::fixed::Usd;
use crate::ledger::Ledger;
use crate::model::{
    is_canonical_id, normalize_currency, AccountBalanceBaseline, AccountKey, BalanceReconcileScope,
    CoreError, FillRecord, FundingSettlement, Venue, VenueGateway, DEFAULT_ACCOUNT_ID,
    DEFAULT_CURRENCY,
};
use crate::path_guard::{IsolatedSqliteSnapshot, OutputPathGuard};
use crate::storage::{AtomicWriteBatch, Storage, VenueWatermark};
use crate::strategies::ExecutionEnvironment;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

/// Resolve the authoritative `AccountKey` for a gateway in `env`.
///
/// Fails closed if `gw.account_id()` is missing, blank, non-canonical, or equal to the legacy
/// `"default"` placeholder so startup bootstrap and ongoing backfill can NEVER silently fall back
/// to `default:<venue>:default`.
pub fn resolve_gateway_account_key(
    env: ExecutionEnvironment,
    gw: &dyn VenueGateway,
) -> Result<AccountKey, CoreError> {
    let venue = gw.venue();
    let Some(raw_id) = gw.account_id() else {
        return Err(CoreError::InvariantViolation(format!(
            "missing gateway account_id for venue {venue} in env {}",
            env.account_env_slug()
        )));
    };
    let trimmed = raw_id.trim();
    if !is_canonical_id(trimmed) || trimmed.eq_ignore_ascii_case(DEFAULT_ACCOUNT_ID) {
        return Err(CoreError::InvariantViolation(format!(
            "invalid or default gateway account_id '{raw_id}' for venue {venue} in env {}",
            env.account_env_slug()
        )));
    }
    AccountKey::new(env.account_env_slug(), venue, trimmed)
}

/// Validate that `expected` matches the gateway's authoritative identity in `env`.
pub fn validate_gateway_account_identity(
    expected: &AccountKey,
    env: ExecutionEnvironment,
    gw: &dyn VenueGateway,
) -> Result<(), CoreError> {
    let resolved = resolve_gateway_account_key(env, gw)?;
    if *expected != resolved {
        return Err(CoreError::InvariantViolation(format!(
            "conflicting gateway account identity: expected={expected} resolved={resolved}"
        )));
    }
    Ok(())
}

/// Index a collection of read-only gateways by full `AccountKey`, supporting multiple distinct
/// accounts on the same venue while failing closed on missing or duplicate/conflicting identities.
pub fn build_readonly_readers_map<G: VenueGateway>(
    env: ExecutionEnvironment,
    gateways: impl IntoIterator<Item = Arc<G>>,
) -> Result<BTreeMap<AccountKey, Arc<G>>, CoreError> {
    let mut readers = BTreeMap::new();
    for gw in gateways {
        let acct = resolve_gateway_account_key(env, gw.as_ref())?;
        if readers.contains_key(&acct) {
            return Err(CoreError::InvariantViolation(format!(
                "conflicting duplicate readonly gateway for account {acct}"
            )));
        }
        readers.insert(acct, gw);
    }
    Ok(readers)
}

/// Summary returned by `bootstrap_readonly_history_for_accounts`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadonlyBootstrapSummary {
    pub skipped_non_empty_db: bool,
    pub accounts_bootstrapped: Vec<AccountKey>,
    pub fills_persisted: usize,
    pub watermarks_persisted: usize,
    pub balance_baselines_persisted: usize,
}

/// For a brand-new observation DB, bootstrap initial fill history, per-account backfill
/// watermarks, and opening R03 balance baselines atomically using the EXACT same `AccountKey`
/// scheme (`(env, venue, gw.account_id())`) used by subsequent engine backfill & reconciliation.
///
/// - Always validates all `(acct, gw)` identities fail-closed (even on recovered DBs).
/// - Never rebases or overwrites a non-empty / recovered DB or its persisted balance baselines.
/// - Supports multiple accounts on the same venue via `BTreeMap<AccountKey, Arc<G>>`.
pub fn bootstrap_readonly_history_for_accounts<G: VenueGateway>(
    storage: &mut Storage,
    env: ExecutionEnvironment,
    readers: &BTreeMap<AccountKey, Arc<G>>,
    now_ms: i64,
) -> Result<ReadonlyBootstrapSummary, CoreError> {
    for (acct, gw) in readers {
        validate_gateway_account_identity(acct, env, gw.as_ref())?;
    }

    let old = storage.load_all()?;
    if old.stop_loss.is_some()
        || !old.fills.is_empty()
        || !old.orders.is_empty()
        || !old.intents.is_empty()
        || !old.watermarks.is_empty()
        || !old.funding_settlements.is_empty()
        || !old.reconcile_locks.is_empty()
        || !old.account_balance_baselines.is_empty()
    {
        return Ok(ReadonlyBootstrapSummary {
            skipped_non_empty_db: true,
            accounts_bootstrapped: Vec::new(),
            fills_persisted: 0,
            watermarks_persisted: 0,
            balance_baselines_persisted: 0,
        });
    }

    let mut scratch = Storage::open_in_memory()?;
    let mut ledger = Ledger::new();
    let mut watermarks: Vec<VenueWatermark> = Vec::new();
    let mut baselines: Vec<AccountBalanceBaseline> = Vec::new();
    let mut accounts_bootstrapped: Vec<AccountKey> = Vec::with_capacity(readers.len());

    for (acct, gw) in readers {
        let mut cursor = None;
        let mut complete = false;
        for _ in 0..64 {
            gw.advance_sim_clock(now_ms);
            let page = gw.fetch_fills_page(cursor.as_deref(), 256).map_err(|e| {
                CoreError::Gateway(crate::model::GatewayError::Transport(format!(
                    "readonly initial history query failed on {acct}: {e}"
                )))
            })?;
            let more = page.has_more;
            cursor = page.next_cursor.clone();
            let outcome = ledger.ingest_fills_page_for_account(&mut scratch, acct, page, now_ms)?;
            if outcome.invalid_records != 0
                || outcome.fee_conflicts != 0
                || (more && !outcome.watermark_advanced)
            {
                return Err(CoreError::InvariantViolation(format!(
                    "ambiguous readonly initial history on {acct}"
                )));
            }
            if !more {
                complete = outcome.complete;
                break;
            }
        }
        if !complete {
            return Err(CoreError::InvariantViolation(format!(
                "incomplete readonly initial history on {acct}"
            )));
        }

        if let Some(wm) = ledger.watermark_for_account(acct).cloned() {
            watermarks.push(wm);
        }

        // Capture opening R03 balance baseline at startup with cutoff >= max bootstrapped fill ts
        // so historical fills already reflected in the opening balance are never double-counted.
        gw.advance_sim_clock(now_ms);
        let snap = gw.query_account_snapshot()?;
        if snap.venue != acct.venue {
            return Err(CoreError::InvariantViolation(format!(
                "bootstrap snapshot venue mismatch for {acct}: got {}",
                snap.venue
            )));
        }
        if let Some(ref snap_acct) = snap.account_id {
            if snap_acct.trim() != acct.account_id {
                return Err(CoreError::InvariantViolation(format!(
                    "bootstrap snapshot account_id mismatch for {acct}: got '{snap_acct}'"
                )));
            }
        }
        let eq = snap.equity_usd.ok_or_else(|| {
            CoreError::InvariantViolation(format!(
                "readonly startup bootstrap missing equity_usd on {acct}"
            ))
        })?;
        let basis = gw.balance_basis();
        let scope = gw.balance_reconcile_scope();
        let gw_balances = gw.query_account_balances()?;
        let max_fill_ts = ledger
            .fills_for_account(acct)
            .into_iter()
            .map(|f| f.settle_ts_ms)
            .max()
            .unwrap_or(0);
        let baseline_ts_ms = snap.ts_ms.max(now_ms);
        let cutoff_ts_ms = max_fill_ts.max(baseline_ts_ms);

        // R07: For `EquityWithUnrealized` gateways, pre-existing open positions mean `snap.equity`
        // already includes initial unrealized PnL U_0. Never silently persist `baseline_unrealized_pnl = 0`
        // (which would double-count U_0 on subsequent reconciliation); require flat account or explicit
        // operator baseline injection.
        if basis == crate::model::BalanceBasis::EquityWithUnrealized
            && snap.positions.iter().any(|(_, q)| !q.is_zero())
        {
            return Err(CoreError::InvariantViolation(format!(
                "readonly startup bootstrap on {acct} refused: EquityWithUnrealized account has {} open position(s); flatten first or inject explicit baseline_unrealized_pnl",
                snap.positions.iter().filter(|(_, q)| !q.is_zero()).count()
            )));
        }

        match scope {
            BalanceReconcileScope::PerCurrencyBalances => {
                if gw_balances.is_empty() {
                    return Err(CoreError::InvariantViolation(format!(
                        "readonly startup bootstrap on {acct} with PerCurrencyBalances returned empty balances"
                    )));
                }
                for (cur, bal) in gw_balances {
                    baselines.push(AccountBalanceBaseline {
                        account: acct.clone(),
                        currency: normalize_currency(&cur),
                        baseline_balance: bal,
                        basis,
                        scope,
                        baseline_ts_ms,
                        cutoff_ts_ms,
                        baseline_unrealized_pnl: Usd::ZERO,
                        source: "readonly_startup_bootstrap".to_string(),
                    });
                }
            }
            BalanceReconcileScope::TotalEquityOnly => {
                if gw_balances.is_empty() {
                    baselines.push(AccountBalanceBaseline {
                        account: acct.clone(),
                        currency: DEFAULT_CURRENCY.to_string(),
                        baseline_balance: eq,
                        basis,
                        scope,
                        baseline_ts_ms,
                        cutoff_ts_ms,
                        baseline_unrealized_pnl: Usd::ZERO,
                        source: "readonly_startup_bootstrap".to_string(),
                    });
                } else {
                    for (cur, bal) in gw_balances {
                        baselines.push(AccountBalanceBaseline {
                            account: acct.clone(),
                            currency: normalize_currency(&cur),
                            baseline_balance: bal,
                            basis,
                            scope,
                            baseline_ts_ms,
                            cutoff_ts_ms,
                            baseline_unrealized_pnl: Usd::ZERO,
                            source: "readonly_startup_bootstrap".to_string(),
                        });
                    }
                }
            }
        }
        accounts_bootstrapped.push(acct.clone());
    }

    let mut batch = AtomicWriteBatch::default();
    batch.fills = ledger.fills();
    for wm in &watermarks {
        batch.watermarks.push(wm);
    }
    for bl in &baselines {
        batch.account_balance_baselines.push(bl);
    }
    batch.risk_events.push((
        "READONLY_OPENING_HISTORY",
        "account-scoped historical fills, watermarks, and balance baselines initialized",
        now_ms,
    ));
    let fills_persisted = batch.fills.len();
    let watermarks_persisted = watermarks.len();
    let balance_baselines_persisted = baselines.len();
    storage.commit_batch(&batch)?;

    Ok(ReadonlyBootstrapSummary {
        skipped_non_empty_db: false,
        accounts_bootstrapped,
        fills_persisted,
        watermarks_persisted,
        balance_baselines_persisted,
    })
}

/// Summary report returned by `audit_and_migrate_default_account_records_on_copy`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DefaultAccountMigrationReport {
    pub default_fills_scanned: usize,
    pub default_funding_scanned: usize,
    pub fills_migrated: usize,
    pub fills_deduplicated: usize,
    pub funding_migrated: usize,
    pub funding_deduplicated: usize,
    pub records_queued_unattributed: usize,
    pub total_fills_before: usize,
    pub total_fills_after: usize,
    pub total_fees_before: Usd,
    pub total_fees_after: Usd,
    pub total_funding_before: Usd,
    pub total_funding_after: Usd,
}

fn fill_core_matches(a: &FillRecord, b: &FillRecord) -> bool {
    a.venue == b.venue
        && a.fill_id == b.fill_id
        && a.symbol == b.symbol
        && a.side == b.side
        && a.qty == b.qty
        && a.price == b.price
        && a.settle_ts_ms == b.settle_ts_ms
}

fn funding_core_matches(a: &FundingSettlement, b: &FundingSettlement) -> bool {
    a.venue == b.venue
        && a.settlement_id == b.settlement_id
        && a.symbol == b.symbol
        && a.amount_usd == b.amount_usd
        && a.settle_ts_ms == b.settle_ts_ms
}

/// Audit historical rows stored under legacy `default` account keys on an isolated copy of
/// `src_db` (never modifying `src_db`).
///
/// - When `provable_accounts_by_venue[venue]` has EXACTLY ONE valid non-default `AccountKey`:
///   - Duplicate rows already present on the real account with identical economics are pruned.
///   - Uniquely provable rows missing from the real account are migrated atomically to that account.
///   - Conflicting rows (same ID, differing economics) are preserved and queued for manual review.
/// - When `provable_accounts_by_venue[venue]` is empty or has >1 accounts (cannot prove ownership):
///   - Original rows are preserved untouched and queued into `unattributed_records` (`pending`).
pub fn audit_and_migrate_default_account_records_on_copy(
    src_db: &Path,
    dst_copy_db: &Path,
    provable_accounts_by_venue: &BTreeMap<Venue, Vec<AccountKey>>,
    now_ms: i64,
) -> Result<DefaultAccountMigrationReport, CoreError> {
    let mut guard = OutputPathGuard::new();
    guard.protect_readonly_sqlite(src_db)?;
    guard.prepare_exclusive_sqlite_path(dst_copy_db, "default_account_audit_copy")?;
    let snap = IsolatedSqliteSnapshot::from_readonly_source(src_db)?;
    std::fs::copy(snap.path(), dst_copy_db).map_err(|e| {
        CoreError::Storage(format!(
            "copy isolated snapshot to {}: {e}",
            dst_copy_db.display()
        ))
    })?;

    let mut storage = Storage::open_file(dst_copy_db)?;
    let loaded_before = storage.load_all()?;
    let ledger_before = Ledger::rebuild_from_storage(&loaded_before);
    let total_fills_before = ledger_before.fill_count();
    let total_fees_before = ledger_before.total_fees();
    let total_funding_before = ledger_before.total_funding();

    let mut default_fills_scanned = 0usize;
    let mut default_funding_scanned = 0usize;
    let mut fills_migrated = 0usize;
    let mut fills_deduplicated = 0usize;
    let mut funding_migrated = 0usize;
    let mut funding_deduplicated = 0usize;
    let mut records_queued_unattributed = 0usize;

    let mut delete_fills: Vec<(AccountKey, String)> = Vec::new();
    let mut insert_fills: Vec<FillRecord> = Vec::new();
    let mut delete_funding: Vec<(AccountKey, String)> = Vec::new();
    let mut insert_funding: Vec<FundingSettlement> = Vec::new();
    let mut unattr_rows: Vec<(&'static str, AccountKey, String, &'static str, String, i64)> =
        Vec::new();

    for fill in &loaded_before.fills {
        let acct = fill.account_key();
        if !acct.is_legacy_default() {
            continue;
        }
        default_fills_scanned += 1;
        let candidates: Vec<&AccountKey> = provable_accounts_by_venue
            .get(&fill.venue)
            .map(|v| {
                v.iter()
                    .filter(|a| a.venue == fill.venue && !a.is_legacy_default())
                    .collect()
            })
            .unwrap_or_default();
        if candidates.len() == 1 {
            let target = candidates[0];
            if let Some(existing) = ledger_before.get_fill_for_account(target, &fill.fill_id) {
                if fill_core_matches(fill, existing) {
                    delete_fills.push((acct, fill.fill_id.clone()));
                    fills_deduplicated += 1;
                } else {
                    let raw_json = serde_json::to_string(fill).unwrap_or_default();
                    unattr_rows.push((
                        "fill",
                        acct,
                        fill.fill_id.clone(),
                        "default_account_fill_conflict_with_real_account",
                        raw_json,
                        now_ms.max(fill.settle_ts_ms),
                    ));
                    records_queued_unattributed += 1;
                }
            } else {
                delete_fills.push((acct, fill.fill_id.clone()));
                insert_fills.push(fill.clone().with_account(target));
                fills_migrated += 1;
            }
        } else {
            let raw_json = serde_json::to_string(fill).unwrap_or_default();
            unattr_rows.push((
                "fill",
                acct,
                fill.fill_id.clone(),
                "ambiguous_default_account_ownership",
                raw_json,
                now_ms.max(fill.settle_ts_ms),
            ));
            records_queued_unattributed += 1;
        }
    }

    for fs in &loaded_before.funding_settlements {
        let acct = fs.account_key();
        if !acct.is_legacy_default() {
            continue;
        }
        default_funding_scanned += 1;
        let candidates: Vec<&AccountKey> = provable_accounts_by_venue
            .get(&fs.venue)
            .map(|v| {
                v.iter()
                    .filter(|a| a.venue == fs.venue && !a.is_legacy_default())
                    .collect()
            })
            .unwrap_or_default();
        if candidates.len() == 1 {
            let target = candidates[0];
            let existing = loaded_before
                .funding_settlements
                .iter()
                .find(|other| other.account_key() == *target && other.settlement_id == fs.settlement_id);
            if let Some(ex) = existing {
                if funding_core_matches(fs, ex) {
                    delete_funding.push((acct, fs.settlement_id.clone()));
                    funding_deduplicated += 1;
                } else {
                    let raw_json = serde_json::to_string(fs).unwrap_or_default();
                    unattr_rows.push((
                        "funding_settlement",
                        acct,
                        fs.settlement_id.clone(),
                        "default_account_funding_conflict_with_real_account",
                        raw_json,
                        now_ms.max(fs.settle_ts_ms),
                    ));
                    records_queued_unattributed += 1;
                }
            } else {
                delete_funding.push((acct, fs.settlement_id.clone()));
                insert_funding.push(fs.clone().with_account(target));
                funding_migrated += 1;
            }
        } else {
            let raw_json = serde_json::to_string(fs).unwrap_or_default();
            unattr_rows.push((
                "funding_settlement",
                acct,
                fs.settlement_id.clone(),
                "ambiguous_default_account_ownership",
                raw_json,
                now_ms.max(fs.settle_ts_ms),
            ));
            records_queued_unattributed += 1;
        }
    }

    if !delete_fills.is_empty()
        || !insert_fills.is_empty()
        || !delete_funding.is_empty()
        || !insert_funding.is_empty()
        || !unattr_rows.is_empty()
    {
        let mut batch = AtomicWriteBatch::default();
        for (a, id) in &delete_fills {
            batch.replace_raw.push((a.clone(), id.as_str()));
        }
        for f in &insert_fills {
            batch.fills.push(f);
        }
        for (a, sid) in &delete_funding {
            batch.delete_funding_settlements.push((a.clone(), sid.as_str()));
        }
        for fs in &insert_funding {
            batch.funding_settlements.push(fs);
        }
        for (rt, a, key, reason, raw, ts) in &unattr_rows {
            batch.upsert_unattributed.push((
                rt,
                a.clone(),
                key.as_str(),
                reason,
                raw.as_str(),
                *ts,
            ));
        }
        let detail = format!(
            "fills_migrated={fills_migrated} fills_dedup={fills_deduplicated} funding_migrated={funding_migrated} funding_dedup={funding_deduplicated} unattributed={records_queued_unattributed}"
        );
        batch
            .risk_events
            .push(("DEFAULT_ACCOUNT_AUDIT_MIGRATION", detail.as_str(), now_ms));
        storage.commit_batch(&batch)?;
    }

    let loaded_after = storage.load_all()?;
    let ledger_after = Ledger::rebuild_from_storage(&loaded_after);

    Ok(DefaultAccountMigrationReport {
        default_fills_scanned,
        default_funding_scanned,
        fills_migrated,
        fills_deduplicated,
        funding_migrated,
        funding_deduplicated,
        records_queued_unattributed,
        total_fills_before,
        total_fills_after: ledger_after.fill_count(),
        total_fees_before,
        total_fees_after: ledger_after.total_fees(),
        total_funding_before,
        total_funding_after: ledger_after.total_funding(),
    })
}
