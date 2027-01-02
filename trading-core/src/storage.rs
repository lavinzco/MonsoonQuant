//! Single-transaction atomic SQLite WAL persistence with account-scoped keys,
//! strategy/run ownership metadata, versioned schema migrations, and fault injection support.
//!
//! All OMS, Ledger, Risk, and Watermark mutations commit atomically inside a single
//! `BEGIN IMMEDIATE ... COMMIT` transaction to guarantee deterministic crash recovery.

use crate::model::{
    default_account_env, default_account_id, is_canonical_id, AccountBalanceBaseline,
    AccountCashflowEvent, AccountKey, AccountLedgerEntry, AccountReconcileReport, CoreError,
    FillAttribution, FillRecord, FundingAllocationRecord, FundingAllocationRevision,
    FundingSettlement, OperatorControlReceipt, OperatorControlState, PendingFundingReallocation,
    StrategyIntent, StrategySubLedgerEntry, TrackedOrder, Venue, DEFAULT_ACCOUNT_ENV,
    DEFAULT_ACCOUNT_ID,
};
use crate::oms::PairPosition;
use crate::path_guard::{IsolatedSqliteSnapshot, OutputPathGuard};
use rusqlite::{params, Connection, OptionalExtension};
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

/// Current SQLite schema version (`PRAGMA user_version`).
pub const CURRENT_SCHEMA_VERSION: i32 = 5;

/// Programmable fault hook for testing DB commit failures and crash boundaries.
#[derive(Debug, Default)]
pub struct StorageFaultHook {
    fail_next_commits: AtomicUsize,
    fail_all_commits: AtomicBool,
}

impl StorageFaultHook {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn fail_next(&self, count: usize) {
        self.fail_next_commits.store(count, Ordering::SeqCst);
    }

    pub fn set_fail_all(&self, fail: bool) {
        self.fail_all_commits.store(fail, Ordering::SeqCst);
    }

    pub fn should_fail_commit(&self) -> bool {
        if self.fail_all_commits.load(Ordering::SeqCst) {
            return true;
        }
        let mut cur = self.fail_next_commits.load(Ordering::SeqCst);
        while cur > 0 {
            match self.fail_next_commits.compare_exchange(
                cur,
                cur - 1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return true,
                Err(actual) => cur = actual,
            }
        }
        false
    }
}

/// Persisted account-scoped fill or funding backfill watermark.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VenueWatermark {
    #[serde(default = "default_account_env")]
    pub environment: String,
    pub venue: Venue,
    #[serde(default = "default_account_id")]
    pub account_id: String,
    pub cursor: Option<String>,
    pub last_settle_ts_ms: i64,
    pub updated_ms: i64,
}

impl VenueWatermark {
    pub fn for_account(
        account: &AccountKey,
        cursor: Option<String>,
        last_settle_ts_ms: i64,
        updated_ms: i64,
    ) -> Self {
        Self {
            environment: account.environment.clone(),
            venue: account.venue,
            account_id: account.account_id.clone(),
            cursor,
            last_settle_ts_ms,
            updated_ms,
        }
    }

    #[inline]
    pub fn account_key(&self) -> AccountKey {
        AccountKey::normalized(&self.environment, self.venue, &self.account_id)
    }
}

/// Persisted in-progress funding backfill continuation state when pagination spans multiple
/// batches (e.g. >32 pages or transient mid-pagination failure). Cleared atomically once a full
/// sweep completes (`has_more == false`) and advances `funding_watermarks`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FundingScanProgress {
    #[serde(default = "default_account_env")]
    pub environment: String,
    pub venue: Venue,
    #[serde(default = "default_account_id")]
    pub account_id: String,
    pub resume_cursor: String,
    pub since_ms: i64,
    pub pending_max_settle_ts_ms: i64,
    pub updated_ms: i64,
}

impl FundingScanProgress {
    #[inline]
    pub fn account_key(&self) -> AccountKey {
        AccountKey::normalized(&self.environment, self.venue, &self.account_id)
    }
}

/// Persisted snapshot of per-pair unrealized PnL at the last tick where open pairs were valued.
/// Used for exact same-valuation-set drawdown reconstruction when a pair loses valuation or across restarts.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedValuedSnapshot {
    pub ts_ms: i64,
    pub realized_raw: i128,
    pub all_mtm_raw: i128,
    /// Pre-disconnect 1h full-MTM drawdown already accumulated at `ts_ms` (`>= 0`).
    pub prior_mtm_dd_1h_raw: i128,
    /// Pre-disconnect 24h full-MTM drawdown already accumulated at `ts_ms` (`>= 0`).
    pub prior_mtm_dd_24h_raw: i128,
    /// Sorted `(pair_id, unrealized_pnl_raw)` for all fully-valued non-flat pairs at `ts_ms`.
    pub pair_unrealized: Vec<(String, i128)>,
    /// Last observed valid leg valuation prices `(venue, symbol, ts_ms, price_raw)` for avoiding
    /// false single-tick `known_leg_loss` liquidations on delta-neutral pairs during brief feed blips.
    #[serde(default)]
    pub leg_prices: Vec<(Venue, String, i64, i64)>,
}

/// Persisted stop-loss state payload (stored as JSON blob in singleton row).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedStopLoss {
    pub latched: bool,
    pub latch_reason: Option<String>,
    pub latched_ms: Option<i64>,
    /// Rolling realized-only equity samples `(ts_ms, realized_usd_raw)`.
    pub realized_samples: Vec<(i64, i128)>,
    /// Rolling full mark-to-market equity samples `(ts_ms, mtm_usd_raw)` — only recorded when valuation is complete.
    pub mtm_samples: Vec<(i64, i128)>,
    /// Legacy lower-bound floor samples retained for backwards-compatible deserialization.
    #[serde(default)]
    pub partial_floor_samples: Vec<(i64, i128)>,
    /// Last fully-valued (or wider-set) per-pair valuation snapshot for same-valuation-set peak reconstruction.
    #[serde(default)]
    pub last_valued_snapshot: Option<PersistedValuedSnapshot>,
    /// Active partial valuation set key (sorted `pair_id`s currently valued) while missing valuation is active.
    #[serde(default)]
    pub active_partial_set_key: Vec<String>,
    /// Rolling 1h same-valuation-set equity samples `(ts_ms, valued_equity_raw)` for `active_partial_set_key`.
    #[serde(default)]
    pub partial_set_samples_1h: Vec<(i64, i128)>,
    /// Rolling 24h same-valuation-set equity samples `(ts_ms, valued_equity_raw)` for `active_partial_set_key`.
    #[serde(default)]
    pub partial_set_samples_24h: Vec<(i64, i128)>,
    /// Persisted per-venue baseline high-water equity (`Usd::raw()`) for L2/L3 margin drawdown guards across restarts.
    #[serde(default)]
    pub venue_baseline_equities: [Option<i128>; 6],
    /// Pending collateral transfers (`> 0` deposit, `< 0` withdrawal) recorded before the venue
    /// account snapshot has reflected them; settled atomically as snapshots arrive.
    #[serde(default)]
    pub venue_pending_transfers: [i128; 6],
    /// Last snapshot equity observed per venue (`Usd::raw()`) for transfer-delta settlement.
    #[serde(default)]
    pub venue_last_observed_equities: [Option<i128>; 6],
    /// Recent unmatched snapshot equity change (`Usd::raw()`) so a transfer recorded *after* the
    /// snapshot that already observed it is not double-counted into the baseline.
    #[serde(default)]
    pub venue_recent_unmatched_deltas: [i128; 6],
    /// Portion of `venue_recent_unmatched_deltas` that already raised `venue_baseline_equities`.
    #[serde(default)]
    pub venue_recent_baseline_increases: [i128; 6],
    /// Timestamp of the last unmatched snapshot delta per venue (bounded matching window).
    #[serde(default)]
    pub venue_recent_delta_ts_ms: [i64; 6],
    /// Per-account baseline high-water equities for multi-account margin guard persistence.
    #[serde(default)]
    pub account_baseline_equities: Vec<(AccountKey, i128)>,
}

/// Persisted intent record stored atomically BEFORE order submission.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedIntent {
    pub intent_id: String,
    pub pair_id: String,
    #[serde(default)]
    pub strategy_instance_id: String,
    #[serde(default)]
    pub run_id: String,
    #[serde(default)]
    pub leg_id: Option<String>,
    #[serde(default = "default_account_env")]
    pub environment: String,
    #[serde(default)]
    pub venue: Option<Venue>,
    #[serde(default = "default_account_id")]
    pub account_id: String,
    #[serde(default)]
    pub client_order_id: Option<String>,
    pub intent: StrategyIntent,
    pub created_ms: i64,
}

/// Recorded schema migration audit row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaMigrationRecord {
    pub version: i32,
    pub name: String,
    pub applied_ms: i64,
    pub details: String,
}

/// Recorded engine launch/run row separating `run_id` from stable `strategy_instance_id`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EngineRunRecord {
    pub run_seq: i64,
    pub run_id: String,
    pub strategy_instance_id: String,
    pub environment: String,
    pub started_ms: i64,
}

/// Historical record whose account/strategy ownership could not be proven during migration.
/// Original raw rows remain preserved verbatim in their source tables and in `raw_json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnattributedRecord {
    pub id: i64,
    pub record_type: String,
    pub environment: String,
    pub venue: Venue,
    pub account_id: String,
    pub record_key: String,
    pub reason: String,
    pub raw_json: String,
    pub status: String,
    pub created_ms: i64,
    pub resolved_ms: Option<i64>,
    pub resolved_by: Option<String>,
}

/// Options controlling legacy SQLite migration behavior.
#[derive(Debug, Clone)]
pub struct MigrationOptions {
    pub target_environment: String,
    pub default_account_by_venue: FxHashMap<Venue, String>,
    pub now_ms: i64,
}

impl Default for MigrationOptions {
    fn default() -> Self {
        Self {
            target_environment: DEFAULT_ACCOUNT_ENV.to_string(),
            default_account_by_venue: FxHashMap::default(),
            now_ms: 0,
        }
    }
}

impl MigrationOptions {
    fn account_id_for_venue(&self, venue: Venue) -> &str {
        self.default_account_by_venue
            .get(&venue)
            .map(String::as_str)
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(DEFAULT_ACCOUNT_ID)
    }
}

/// Summary report returned after migrating a legacy SQLite database copy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigrationReport {
    pub from_version: i32,
    pub to_version: i32,
    pub source_kind: String,
    pub preserved_positions: usize,
    pub preserved_orders: usize,
    pub preserved_fills: usize,
    pub preserved_funding_settlements: usize,
    pub preserved_watermarks: usize,
    pub unattributed_records_created: usize,
}

/// Atomic commit bundle executed inside a single SQLite IMMEDIATE transaction.
#[derive(Default)]
pub struct AtomicWriteBatch<'a> {
    pub positions: Vec<&'a PairPosition>,
    pub orders: Vec<&'a TrackedOrder>,
    pub upsert_intents: Vec<&'a PersistedIntent>,
    pub delete_intent_ids: Vec<&'a str>,
    pub upsert_locks: Vec<(&'a str, &'a str, i64)>,
    pub delete_locks: Vec<&'a str>,
    pub fills: Vec<&'a FillRecord>,
    pub fill_attributions: Vec<(AccountKey, &'a str, &'a FillAttribution)>,
    pub replace_raw: Vec<(AccountKey, &'a str)>,
    /// Atomic exact-key deletion `(account_key, client_order_id)` for replacing OMS execution fills
    /// (`fill_source = 'oms_exec'`) with exact trade-reconciled fills. Never uses SQL `LIKE`!
    pub replace_order_exec_fills: Vec<(AccountKey, &'a str)>,
    pub funding_settlements: Vec<&'a FundingSettlement>,
    pub delete_funding_settlements: Vec<(AccountKey, &'a str)>,
    pub funding_allocations: Vec<&'a FundingAllocationRecord>,
    pub funding_allocation_revisions: Vec<&'a FundingAllocationRevision>,
    /// Delete stale funding sub-ledger entries for `(account_key, settlement_id)` before inserting revised rows.
    pub replace_funding_subledger_sources: Vec<(AccountKey, &'a str)>,
    pub account_cashflows: Vec<&'a AccountCashflowEvent>,
    pub account_ledger_entries: Vec<&'a AccountLedgerEntry>,
    pub strategy_subledger_entries: Vec<&'a StrategySubLedgerEntry>,
    /// `(record_type, account_key, record_key, reason, raw_json, created_ms)`
    pub upsert_unattributed: Vec<(&'a str, AccountKey, &'a str, &'a str, &'a str, i64)>,
    /// `(record_type, account_key, record_key, resolved_by, resolved_ms)`
    pub resolve_unattributed_keys: Vec<(&'a str, AccountKey, &'a str, &'a str, i64)>,
    pub upsert_pending_funding_reallocations: Vec<&'a PendingFundingReallocation>,
    pub delete_pending_funding_reallocations: Vec<(AccountKey, &'a str)>,
    pub account_balance_baselines: Vec<&'a AccountBalanceBaseline>,
    pub account_reconcile_reports: Vec<&'a AccountReconcileReport>,
    pub operator_control_receipts: Vec<&'a OperatorControlReceipt>,
    pub operator_control_state: Option<&'a OperatorControlState>,
    pub history_state: Option<(AccountKey, bool)>,
    pub scan_step: Option<(AccountKey, Option<&'a str>)>,
    pub watermark: Option<&'a VenueWatermark>,
    pub watermarks: Vec<&'a VenueWatermark>,
    pub funding_watermark: Option<&'a VenueWatermark>,
    /// `Some((account_key, Some(&progress)))` upserts continuation cursor; `Some((account_key, None))` clears it.
    pub funding_scan_step: Option<(AccountKey, Option<&'a FundingScanProgress>)>,
    pub stop_loss: Option<&'a PersistedStopLoss>,
    pub risk_events: Vec<(&'a str, &'a str, i64)>,
}

/// Full snapshot loaded during deterministic startup recovery.
#[derive(Debug, Default)]
pub struct RecoveredStorageState {
    pub positions: Vec<PairPosition>,
    pub orders: Vec<TrackedOrder>,
    pub intents: Vec<PersistedIntent>,
    pub reconcile_locks: Vec<(String, String)>,
    pub fills: Vec<FillRecord>,
    pub fill_attributions: Vec<(AccountKey, String, FillAttribution)>,
    pub funding_settlements: Vec<FundingSettlement>,
    pub funding_allocations: Vec<FundingAllocationRecord>,
    pub funding_allocation_revisions: Vec<FundingAllocationRevision>,
    pub pending_funding_reallocations: Vec<PendingFundingReallocation>,
    pub account_cashflows: Vec<AccountCashflowEvent>,
    pub account_ledger_entries: Vec<AccountLedgerEntry>,
    pub strategy_subledger_entries: Vec<StrategySubLedgerEntry>,
    pub account_balance_baselines: Vec<AccountBalanceBaseline>,
    pub account_reconcile_reports: Vec<AccountReconcileReport>,
    pub operator_control_receipts: Vec<OperatorControlReceipt>,
    pub operator_control_state: Option<OperatorControlState>,
    pub watermarks: Vec<VenueWatermark>,
    pub funding_watermarks: Vec<VenueWatermark>,
    pub stop_loss: Option<PersistedStopLoss>,
}

/// SQLite WAL storage engine.
pub struct Storage {
    conn: Connection,
    fault_hook: Arc<StorageFaultHook>,
}

const V1_SCHEMA_SQL: &str = "
CREATE TABLE IF NOT EXISTS schema_migrations (
    version INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    applied_ms INTEGER NOT NULL,
    details TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS engine_runs (
    run_seq INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL UNIQUE,
    strategy_instance_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    started_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS unattributed_records (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    record_type TEXT NOT NULL,
    environment TEXT NOT NULL,
    venue TEXT NOT NULL,
    account_id TEXT NOT NULL,
    record_key TEXT NOT NULL,
    reason TEXT NOT NULL,
    raw_json TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    created_ms INTEGER NOT NULL,
    resolved_ms INTEGER,
    resolved_by TEXT,
    UNIQUE(record_type, environment, venue, account_id, record_key)
);

CREATE TABLE IF NOT EXISTS incomplete_history (
    environment TEXT NOT NULL,
    venue TEXT NOT NULL,
    account_id TEXT NOT NULL,
    PRIMARY KEY (environment, venue, account_id)
);

CREATE TABLE IF NOT EXISTS scan_progress (
    environment TEXT NOT NULL,
    venue TEXT NOT NULL,
    account_id TEXT NOT NULL,
    token TEXT NOT NULL,
    UNIQUE(environment, venue, account_id, token)
);

CREATE TABLE IF NOT EXISTS cursor_history (
    environment TEXT NOT NULL,
    venue TEXT NOT NULL,
    account_id TEXT NOT NULL,
    token TEXT NOT NULL,
    PRIMARY KEY (environment, venue, account_id, token)
);

CREATE TABLE IF NOT EXISTS positions (
    pair_id TEXT PRIMARY KEY,
    strategy_instance_id TEXT NOT NULL DEFAULT '',
    run_id TEXT NOT NULL DEFAULT '',
    long_leg_id TEXT NOT NULL DEFAULT '',
    short_leg_id TEXT NOT NULL DEFAULT '',
    long_environment TEXT NOT NULL DEFAULT 'default',
    long_account_id TEXT NOT NULL DEFAULT 'default',
    short_environment TEXT NOT NULL DEFAULT 'default',
    short_account_id TEXT NOT NULL DEFAULT 'default',
    json TEXT NOT NULL,
    updated_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS orders (
    client_order_id TEXT PRIMARY KEY,
    environment TEXT NOT NULL DEFAULT 'default',
    venue TEXT NOT NULL,
    account_id TEXT NOT NULL DEFAULT 'default',
    exchange_order_id TEXT,
    pair_id TEXT NOT NULL,
    strategy_instance_id TEXT NOT NULL DEFAULT '',
    run_id TEXT NOT NULL DEFAULT '',
    leg_id TEXT NOT NULL DEFAULT '',
    intent_id TEXT,
    replaced_from_client_order_id TEXT,
    is_active INTEGER NOT NULL,
    json TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    updated_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_orders_active ON orders(is_active);
CREATE INDEX IF NOT EXISTS idx_orders_venue_oid ON orders(venue, exchange_order_id);
CREATE INDEX IF NOT EXISTS idx_orders_account_oid ON orders(environment, venue, account_id, exchange_order_id);
CREATE INDEX IF NOT EXISTS idx_orders_strategy_pair_leg ON orders(strategy_instance_id, pair_id, leg_id);

CREATE TABLE IF NOT EXISTS intents (
    intent_id TEXT PRIMARY KEY,
    pair_id TEXT NOT NULL,
    strategy_instance_id TEXT NOT NULL DEFAULT '',
    run_id TEXT NOT NULL DEFAULT '',
    leg_id TEXT,
    environment TEXT NOT NULL DEFAULT 'default',
    venue TEXT,
    account_id TEXT NOT NULL DEFAULT 'default',
    client_order_id TEXT,
    json TEXT NOT NULL,
    created_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_intents_pair_cid ON intents(pair_id, client_order_id);

CREATE TABLE IF NOT EXISTS reconcile_locks (
    lock_key TEXT PRIMARY KEY,
    reason TEXT NOT NULL,
    created_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS fills (
    environment TEXT NOT NULL,
    venue TEXT NOT NULL,
    account_id TEXT NOT NULL,
    fill_id TEXT NOT NULL,
    client_order_id TEXT,
    exchange_order_id TEXT,
    pair_id TEXT,
    symbol TEXT NOT NULL,
    fill_source TEXT NOT NULL DEFAULT 'raw',
    json TEXT NOT NULL,
    settle_ts_ms INTEGER NOT NULL,
    backfill_ts_ms INTEGER NOT NULL,
    PRIMARY KEY (environment, venue, account_id, fill_id)
);
CREATE INDEX IF NOT EXISTS idx_fills_account_cid_source ON fills(environment, venue, account_id, client_order_id, fill_source);

CREATE TABLE IF NOT EXISTS funding_settlements (
    environment TEXT NOT NULL,
    venue TEXT NOT NULL,
    account_id TEXT NOT NULL,
    settlement_id TEXT NOT NULL,
    json TEXT NOT NULL,
    PRIMARY KEY (environment, venue, account_id, settlement_id)
);

CREATE TABLE IF NOT EXISTS watermarks (
    environment TEXT NOT NULL,
    venue TEXT NOT NULL,
    account_id TEXT NOT NULL,
    cursor TEXT,
    last_settle_ts_ms INTEGER NOT NULL,
    updated_ms INTEGER NOT NULL,
    PRIMARY KEY (environment, venue, account_id)
);

CREATE TABLE IF NOT EXISTS funding_watermarks (
    environment TEXT NOT NULL,
    venue TEXT NOT NULL,
    account_id TEXT NOT NULL,
    cursor TEXT,
    last_settle_ts_ms INTEGER NOT NULL,
    updated_ms INTEGER NOT NULL,
    PRIMARY KEY (environment, venue, account_id)
);

CREATE TABLE IF NOT EXISTS funding_scan_progress (
    environment TEXT NOT NULL,
    venue TEXT NOT NULL,
    account_id TEXT NOT NULL,
    resume_cursor TEXT NOT NULL,
    since_ms INTEGER NOT NULL,
    pending_max_settle_ts_ms INTEGER NOT NULL,
    updated_ms INTEGER NOT NULL,
    PRIMARY KEY (environment, venue, account_id)
);

CREATE TABLE IF NOT EXISTS stop_loss_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS risk_events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    event_type TEXT NOT NULL,
    detail TEXT NOT NULL,
    ts_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS quarantined_invalid_fills (
    environment TEXT NOT NULL,
    venue TEXT NOT NULL,
    account_id TEXT NOT NULL,
    fill_id TEXT NOT NULL,
    reason TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    resolved INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (environment, venue, account_id, fill_id)
);
";

const V2_LEDGER_SCHEMA_SQL: &str = "
CREATE TABLE IF NOT EXISTS fill_attributions (
    environment TEXT NOT NULL,
    venue TEXT NOT NULL,
    account_id TEXT NOT NULL,
    fill_id TEXT NOT NULL,
    strategy_instance_id TEXT NOT NULL,
    pair_id TEXT NOT NULL,
    leg_id TEXT NOT NULL,
    currency TEXT NOT NULL,
    PRIMARY KEY (environment, venue, account_id, fill_id)
);

CREATE TABLE IF NOT EXISTS account_cashflows (
    environment TEXT NOT NULL,
    venue TEXT NOT NULL,
    account_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    currency TEXT NOT NULL,
    amount_raw TEXT NOT NULL,
    ts_ms INTEGER NOT NULL,
    raw_voucher_json TEXT,
    json TEXT NOT NULL,
    PRIMARY KEY (environment, venue, account_id, event_id)
);
CREATE INDEX IF NOT EXISTS idx_account_cashflows_currency_ts
    ON account_cashflows(environment, venue, account_id, currency, ts_ms);

CREATE TABLE IF NOT EXISTS account_ledger_entries (
    environment TEXT NOT NULL,
    venue TEXT NOT NULL,
    account_id TEXT NOT NULL,
    entry_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    source_event_id TEXT NOT NULL,
    currency TEXT NOT NULL,
    amount_raw TEXT NOT NULL,
    symbol TEXT,
    event_ts_ms INTEGER NOT NULL,
    posted_ms INTEGER NOT NULL,
    raw_voucher_json TEXT,
    json TEXT NOT NULL,
    PRIMARY KEY (environment, venue, account_id, entry_id)
);
CREATE INDEX IF NOT EXISTS idx_account_ledger_source
    ON account_ledger_entries(environment, venue, account_id, source_event_id);
CREATE INDEX IF NOT EXISTS idx_account_ledger_currency_ts
    ON account_ledger_entries(environment, venue, account_id, currency, event_ts_ms);

CREATE TABLE IF NOT EXISTS strategy_subledger_entries (
    environment TEXT NOT NULL,
    venue TEXT NOT NULL,
    account_id TEXT NOT NULL,
    entry_id TEXT NOT NULL,
    source_event_type TEXT NOT NULL,
    source_event_id TEXT NOT NULL,
    strategy_instance_id TEXT NOT NULL,
    pair_id TEXT NOT NULL,
    leg_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    currency TEXT NOT NULL,
    amount_raw TEXT NOT NULL,
    event_ts_ms INTEGER NOT NULL,
    rule_version TEXT NOT NULL,
    basis_json TEXT NOT NULL,
    json TEXT NOT NULL,
    PRIMARY KEY (environment, venue, account_id, entry_id)
);
CREATE INDEX IF NOT EXISTS idx_subledger_strategy_pair_leg
    ON strategy_subledger_entries(strategy_instance_id, pair_id, leg_id, event_ts_ms);
CREATE INDEX IF NOT EXISTS idx_subledger_source
    ON strategy_subledger_entries(environment, venue, account_id, source_event_id);

CREATE TABLE IF NOT EXISTS funding_allocations (
    environment TEXT NOT NULL,
    venue TEXT NOT NULL,
    account_id TEXT NOT NULL,
    settlement_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    currency TEXT NOT NULL,
    settle_ts_ms INTEGER NOT NULL,
    raw_amount_raw TEXT NOT NULL,
    unattributed_amount_raw TEXT NOT NULL,
    rule_version TEXT NOT NULL,
    settlement_mode TEXT NOT NULL,
    raw_voucher_json TEXT NOT NULL,
    json TEXT NOT NULL,
    allocated_ms INTEGER NOT NULL,
    PRIMARY KEY (environment, venue, account_id, settlement_id)
);
CREATE INDEX IF NOT EXISTS idx_funding_alloc_ts
    ON funding_allocations(environment, venue, account_id, settle_ts_ms);

CREATE TABLE IF NOT EXISTS account_reconcile_reports (
    environment TEXT NOT NULL,
    venue TEXT NOT NULL,
    account_id TEXT NOT NULL,
    checked_ms INTEGER NOT NULL,
    is_clean INTEGER NOT NULL,
    new_risk_restricted INTEGER NOT NULL,
    json TEXT NOT NULL,
    PRIMARY KEY (environment, venue, account_id)
);
";

const V3_R02_SCHEMA_SQL: &str = "
CREATE TABLE IF NOT EXISTS funding_allocation_revisions (
    environment TEXT NOT NULL,
    venue TEXT NOT NULL,
    account_id TEXT NOT NULL,
    settlement_id TEXT NOT NULL,
    revision INTEGER NOT NULL,
    reason TEXT NOT NULL,
    rule_version TEXT NOT NULL,
    revised_ms INTEGER NOT NULL,
    json TEXT NOT NULL,
    PRIMARY KEY (environment, venue, account_id, settlement_id, revision)
);

CREATE TABLE IF NOT EXISTS pending_funding_reallocations (
    environment TEXT NOT NULL,
    venue TEXT NOT NULL,
    account_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    min_affected_ts_ms INTEGER NOT NULL,
    reason TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    PRIMARY KEY (environment, venue, account_id, symbol)
);
";

const V4_R03_SCHEMA_SQL: &str = "
CREATE TABLE IF NOT EXISTS account_balance_baselines (
    environment TEXT NOT NULL,
    venue TEXT NOT NULL,
    account_id TEXT NOT NULL,
    currency TEXT NOT NULL,
    baseline_ts_ms INTEGER NOT NULL,
    cutoff_ts_ms INTEGER NOT NULL,
    json TEXT NOT NULL,
    PRIMARY KEY (environment, venue, account_id, currency)
);
";

const V5_CONTROL_SCHEMA_SQL: &str = "
CREATE TABLE IF NOT EXISTS operator_control_requests (
    request_id TEXT PRIMARY KEY,
    operator TEXT NOT NULL,
    action_type TEXT NOT NULL,
    status TEXT NOT NULL,
    reason TEXT NOT NULL,
    detail TEXT NOT NULL,
    accepted_ms INTEGER NOT NULL,
    updated_ms INTEGER NOT NULL,
    json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_operator_control_updated
    ON operator_control_requests(updated_ms DESC);

CREATE TABLE IF NOT EXISTS operator_control_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    updated_ms INTEGER NOT NULL,
    json TEXT NOT NULL
);
";

fn migrate_trading_core_v1_to_v2(conn: &mut Connection, now_ms: i64) -> Result<(), CoreError> {
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| CoreError::Storage(format!("begin v1->v2 migration tx: {e}")))?;
    tx.execute_batch(V2_LEDGER_SCHEMA_SQL)
        .map_err(|e| CoreError::Storage(format!("v1->v2 create ledger tables: {e}")))?;
    tx.execute(
        "INSERT OR REPLACE INTO schema_migrations (version, name, applied_ms, details) VALUES (2, ?1, ?2, ?3)",
        params![
            "account_general_ledger_and_strategy_subledger_v2",
            now_ms,
            "added fill_attributions, account_cashflows, account_ledger_entries, strategy_subledger_entries, funding_allocations, account_reconcile_reports"
        ],
    )
    .map_err(|e| CoreError::Storage(format!("v1->v2 record schema_migration: {e}")))?;
    tx.pragma_update(None, "user_version", 2)
        .map_err(|e| CoreError::Storage(format!("v1->v2 set user_version: {e}")))?;
    tx.commit()
        .map_err(|e| CoreError::Storage(format!("commit v1->v2 migration: {e}")))?;
    Ok(())
}

fn migrate_trading_core_v2_to_v3(conn: &mut Connection, now_ms: i64) -> Result<(), CoreError> {
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| CoreError::Storage(format!("begin v2->v3 migration tx: {e}")))?;
    tx.execute_batch(V3_R02_SCHEMA_SQL)
        .map_err(|e| CoreError::Storage(format!("v2->v3 create revision tables: {e}")))?;
    tx.execute(
        "INSERT OR REPLACE INTO schema_migrations (version, name, applied_ms, details) VALUES (3, ?1, ?2, ?3)",
        params![
            "funding_reallocation_revisions_v3",
            now_ms,
            "added funding_allocation_revisions and pending_funding_reallocations"
        ],
    )
    .map_err(|e| CoreError::Storage(format!("v2->v3 record schema_migration: {e}")))?;
    tx.pragma_update(None, "user_version", 3)
        .map_err(|e| CoreError::Storage(format!("v2->v3 set user_version: {e}")))?;
    tx.commit()
        .map_err(|e| CoreError::Storage(format!("commit v2->v3 migration: {e}")))?;
    Ok(())
}

fn migrate_trading_core_v3_to_v4(conn: &mut Connection, now_ms: i64) -> Result<(), CoreError> {
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| CoreError::Storage(format!("begin v3->v4 migration tx: {e}")))?;
    tx.execute_batch(V4_R03_SCHEMA_SQL)
        .map_err(|e| CoreError::Storage(format!("v3->v4 create balance baseline table: {e}")))?;
    tx.execute(
        "INSERT OR REPLACE INTO schema_migrations (version, name, applied_ms, details) VALUES (4, ?1, ?2, ?3)",
        params![
            "account_balance_baselines_v4",
            now_ms,
            "added account_balance_baselines table for persistent balance reconciliation"
        ],
    )
    .map_err(|e| CoreError::Storage(format!("v3->v4 record schema_migration: {e}")))?;
    tx.pragma_update(None, "user_version", 4)
        .map_err(|e| CoreError::Storage(format!("v3->v4 set user_version: {e}")))?;
    tx.commit()
        .map_err(|e| CoreError::Storage(format!("commit v3->v4 migration: {e}")))?;
    Ok(())
}

fn migrate_trading_core_v4_to_v5(conn: &mut Connection, now_ms: i64) -> Result<(), CoreError> {
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| CoreError::Storage(format!("begin v4->v5 migration tx: {e}")))?;
    tx.execute_batch(V5_CONTROL_SCHEMA_SQL)
        .map_err(|e| CoreError::Storage(format!("v4->v5 create operator control tables: {e}")))?;
    tx.execute(
        "INSERT OR REPLACE INTO schema_migrations (version, name, applied_ms, details) VALUES (5, ?1, ?2, ?3)",
        params![
            "operator_control_plane_v5",
            now_ms,
            "added operator_control_requests and operator_control_state tables for idempotent controlled actions"
        ],
    )
    .map_err(|e| CoreError::Storage(format!("v4->v5 record schema_migration: {e}")))?;
    tx.pragma_update(None, "user_version", 5)
        .map_err(|e| CoreError::Storage(format!("v4->v5 set user_version: {e}")))?;
    tx.commit()
        .map_err(|e| CoreError::Storage(format!("commit v4->v5 migration: {e}")))?;
    Ok(())
}

fn table_exists(conn: &Connection, name: &str) -> Result<bool, CoreError> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
        params![name],
        |r| r.get::<_, bool>(0),
    )
    .map_err(|e| CoreError::Storage(format!("check table {name}: {e}")))
}

fn table_has_column(conn: &Connection, table: &str, col: &str) -> Result<bool, CoreError> {
    let mut stmt = conn
        .prepare(&format!("PRAGMA table_info({table})"))
        .map_err(|e| CoreError::Storage(format!("pragma table_info({table}): {e}")))?;
    let cols = stmt
        .query_map([], |r| r.get::<_, String>(1))
        .map_err(|e| CoreError::Storage(format!("read {table} cols: {e}")))?;
    for c in cols {
        if c.map_err(|e| CoreError::Storage(e.to_string()))? == col {
            return Ok(true);
        }
    }
    Ok(false)
}

fn migrate_trading_core_v0_to_v1(
    conn: &mut Connection,
    opts: &MigrationOptions,
) -> Result<MigrationReport, CoreError> {
    let env = if opts.target_environment.trim().is_empty() {
        DEFAULT_ACCOUNT_ENV
    } else {
        opts.target_environment.trim()
    };

    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| CoreError::Storage(format!("begin v0->v1 migration tx: {e}")))?;

    // 1. Ensure metadata & pending-reconciliation tables exist.
    tx.execute_batch(
        "
        CREATE TABLE IF NOT EXISTS schema_migrations (
            version INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            applied_ms INTEGER NOT NULL,
            details TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS engine_runs (
            run_seq INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id TEXT NOT NULL UNIQUE,
            strategy_instance_id TEXT NOT NULL,
            environment TEXT NOT NULL,
            started_ms INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS unattributed_records (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            record_type TEXT NOT NULL,
            environment TEXT NOT NULL,
            venue TEXT NOT NULL,
            account_id TEXT NOT NULL,
            record_key TEXT NOT NULL,
            reason TEXT NOT NULL,
            raw_json TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            created_ms INTEGER NOT NULL,
            resolved_ms INTEGER,
            resolved_by TEXT,
            UNIQUE(record_type, environment, venue, account_id, record_key)
        );
        ",
    )
    .map_err(|e| CoreError::Storage(format!("v0->v1 create meta tables: {e}")))?;

    let mut unattributed_count = 0usize;

    // 2. Migrate positions table (add ownership/leg columns, preserve JSON, flag unprovable ownership).
    let mut preserved_positions = 0usize;
    if table_exists(&tx, "positions")? {
        for (col, def) in [
            ("strategy_instance_id", "TEXT NOT NULL DEFAULT ''"),
            ("run_id", "TEXT NOT NULL DEFAULT ''"),
            ("long_leg_id", "TEXT NOT NULL DEFAULT ''"),
            ("short_leg_id", "TEXT NOT NULL DEFAULT ''"),
            ("long_environment", "TEXT NOT NULL DEFAULT 'default'"),
            ("long_account_id", "TEXT NOT NULL DEFAULT 'default'"),
            ("short_environment", "TEXT NOT NULL DEFAULT 'default'"),
            ("short_account_id", "TEXT NOT NULL DEFAULT 'default'"),
        ] {
            if !table_has_column(&tx, "positions", col)? {
                tx.execute(&format!("ALTER TABLE positions ADD COLUMN {col} {def}"), [])
                    .map_err(|e| {
                        CoreError::Storage(format!("v0->v1 alter positions.{col}: {e}"))
                    })?;
            }
        }
        let rows: Vec<(String, String, i64)> = {
            let mut stmt = tx
                .prepare("SELECT pair_id, json, updated_ms FROM positions")
                .map_err(|e| CoreError::Storage(format!("v0->v1 read positions: {e}")))?;
            let out = stmt
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                .map_err(|e| CoreError::Storage(format!("v0->v1 map positions: {e}")))?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| CoreError::Storage(format!("v0->v1 collect positions: {e}")))?;
            out
        };
        for (pair_id, raw_json, updated_ms) in rows {
            preserved_positions += 1;
            let parsed: Option<PairPosition> = serde_json::from_str(&raw_json).ok();
            let (long_v, short_v, has_proven_owner) = match parsed.as_ref() {
                Some(p) => (
                    p.long_venue,
                    p.short_venue,
                    !p.strategy_instance_id.trim().is_empty()
                        && p.long_account.is_some()
                        && p.short_account.is_some(),
                ),
                None => (Venue::Bulk, Venue::Bulk, false),
            };
            let long_acct = opts.account_id_for_venue(long_v);
            let short_acct = opts.account_id_for_venue(short_v);
            tx.execute(
                "UPDATE positions SET long_environment = ?1, long_account_id = ?2, short_environment = ?3, short_account_id = ?4 WHERE pair_id = ?5",
                params![env, long_acct, env, short_acct, pair_id],
            )
            .map_err(|e| CoreError::Storage(format!("v0->v1 update position: {e}")))?;
            if !has_proven_owner {
                let inserted = tx
                    .execute(
                        "INSERT OR IGNORE INTO unattributed_records
                         (record_type, environment, venue, account_id, record_key, reason, raw_json, status, created_ms)
                         VALUES ('position', ?1, ?2, ?3, ?4, 'legacy_missing_strategy_and_account_ownership', ?5, 'pending', ?6)",
                        params![
                            env,
                            long_v.as_str(),
                            long_acct,
                            pair_id,
                            raw_json,
                            opts.now_ms.max(updated_ms)
                        ],
                    )
                    .map_err(|e| {
                        CoreError::Storage(format!("v0->v1 insert unattributed position: {e}"))
                    })?;
                unattributed_count += inserted;
            }
        }
    }

    // 3. Migrate orders table.
    let mut preserved_orders = 0usize;
    let mut proven_order_cids: rustc_hash::FxHashSet<String> = rustc_hash::FxHashSet::default();
    if table_exists(&tx, "orders")? {
        for (col, def) in [
            ("environment", "TEXT NOT NULL DEFAULT 'default'"),
            ("account_id", "TEXT NOT NULL DEFAULT 'default'"),
            ("strategy_instance_id", "TEXT NOT NULL DEFAULT ''"),
            ("run_id", "TEXT NOT NULL DEFAULT ''"),
            ("leg_id", "TEXT NOT NULL DEFAULT ''"),
            ("intent_id", "TEXT"),
            ("replaced_from_client_order_id", "TEXT"),
        ] {
            if !table_has_column(&tx, "orders", col)? {
                tx.execute(&format!("ALTER TABLE orders ADD COLUMN {col} {def}"), [])
                    .map_err(|e| CoreError::Storage(format!("v0->v1 alter orders.{col}: {e}")))?;
            }
        }
        let rows: Vec<(String, String, String, i64)> = {
            let mut stmt = tx
                .prepare("SELECT client_order_id, venue, json, updated_ms FROM orders")
                .map_err(|e| CoreError::Storage(format!("v0->v1 read orders: {e}")))?;
            let out = stmt
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
                .map_err(|e| CoreError::Storage(format!("v0->v1 map orders: {e}")))?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| CoreError::Storage(format!("v0->v1 collect orders: {e}")))?;
            out
        };
        for (cid, venue_str, raw_json, updated_ms) in rows {
            preserved_orders += 1;
            let venue = Venue::from_str_opt(&venue_str).unwrap_or(Venue::Bulk);
            let acct = opts.account_id_for_venue(venue);
            let parsed: Option<TrackedOrder> = serde_json::from_str(&raw_json).ok();
            let has_proven_owner = parsed.as_ref().is_some_and(|o| {
                !o.strategy_instance_id.trim().is_empty()
                    && !o.leg_id.trim().is_empty()
                    && !o.account_id.trim().is_empty()
                    && o.account_id != DEFAULT_ACCOUNT_ID
            });
            tx.execute(
                "UPDATE orders SET environment = ?1, account_id = ?2 WHERE client_order_id = ?3",
                params![env, acct, cid],
            )
            .map_err(|e| CoreError::Storage(format!("v0->v1 update order: {e}")))?;
            if has_proven_owner {
                proven_order_cids.insert(cid);
            } else {
                let inserted = tx
                    .execute(
                        "INSERT OR IGNORE INTO unattributed_records
                         (record_type, environment, venue, account_id, record_key, reason, raw_json, status, created_ms)
                         VALUES ('order', ?1, ?2, ?3, ?4, 'legacy_missing_strategy_leg_account_ownership', ?5, 'pending', ?6)",
                        params![
                            env,
                            venue.as_str(),
                            acct,
                            cid,
                            raw_json,
                            opts.now_ms.max(updated_ms)
                        ],
                    )
                    .map_err(|e| {
                        CoreError::Storage(format!("v0->v1 insert unattributed order: {e}"))
                    })?;
                unattributed_count += inserted;
            }
        }
        tx.execute_batch(
            "CREATE INDEX IF NOT EXISTS idx_orders_account_oid ON orders(environment, venue, account_id, exchange_order_id);
             CREATE INDEX IF NOT EXISTS idx_orders_strategy_pair_leg ON orders(strategy_instance_id, pair_id, leg_id);",
        )
        .map_err(|e| CoreError::Storage(format!("v0->v1 create order indices: {e}")))?;
    }

    // 4. Migrate intents table.
    if table_exists(&tx, "intents")? {
        for (col, def) in [
            ("strategy_instance_id", "TEXT NOT NULL DEFAULT ''"),
            ("run_id", "TEXT NOT NULL DEFAULT ''"),
            ("leg_id", "TEXT"),
            ("environment", "TEXT NOT NULL DEFAULT 'default'"),
            ("venue", "TEXT"),
            ("account_id", "TEXT NOT NULL DEFAULT 'default'"),
            ("client_order_id", "TEXT"),
        ] {
            if !table_has_column(&tx, "intents", col)? {
                tx.execute(&format!("ALTER TABLE intents ADD COLUMN {col} {def}"), [])
                    .map_err(|e| {
                        CoreError::Storage(format!("v0->v1 alter intents.{col}: {e}"))
                    })?;
            }
        }
        tx.execute(
            "UPDATE intents SET environment = ?1 WHERE environment = '' OR environment = 'default'",
            params![env],
        )
        .map_err(|e| CoreError::Storage(format!("v0->v1 update intents env: {e}")))?;
        tx.execute(
            "CREATE INDEX IF NOT EXISTS idx_intents_pair_cid ON intents(pair_id, client_order_id)",
            [],
        )
        .map_err(|e| CoreError::Storage(format!("v0->v1 idx_intents_pair_cid: {e}")))?;
    }

    // 5. Rebuild fills table with PRIMARY KEY (environment, venue, account_id, fill_id).
    let mut preserved_fills = 0usize;
    if table_exists(&tx, "fills")? && !table_has_column(&tx, "fills", "account_id")? {
        let has_fill_source = table_has_column(&tx, "fills", "fill_source")?;
        let select_sql = if has_fill_source {
            "SELECT venue, fill_id, client_order_id, exchange_order_id, pair_id, symbol, fill_source, json, settle_ts_ms, backfill_ts_ms FROM fills"
        } else {
            "SELECT venue, fill_id, client_order_id, exchange_order_id, pair_id, symbol, CASE WHEN substr(fill_id, 1, 5) = 'exec:' THEN 'oms_exec' ELSE 'raw' END, json, settle_ts_ms, backfill_ts_ms FROM fills"
        };
        #[allow(clippy::type_complexity)]
        let old_fills: Vec<(
            String,
            String,
            Option<String>,
            Option<String>,
            Option<String>,
            String,
            String,
            String,
            i64,
            i64,
        )> = {
            let mut stmt = tx
                .prepare(select_sql)
                .map_err(|e| CoreError::Storage(format!("v0->v1 read fills: {e}")))?;
            let out = stmt
                .query_map([], |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                        r.get(7)?,
                        r.get(8)?,
                        r.get(9)?,
                    ))
                })
                .map_err(|e| CoreError::Storage(format!("v0->v1 map fills: {e}")))?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| CoreError::Storage(format!("v0->v1 collect fills: {e}")))?;
            out
        };

        tx.execute_batch(
            "DROP TABLE fills;
             CREATE TABLE fills (
                environment TEXT NOT NULL,
                venue TEXT NOT NULL,
                account_id TEXT NOT NULL,
                fill_id TEXT NOT NULL,
                client_order_id TEXT,
                exchange_order_id TEXT,
                pair_id TEXT,
                symbol TEXT NOT NULL,
                fill_source TEXT NOT NULL DEFAULT 'raw',
                json TEXT NOT NULL,
                settle_ts_ms INTEGER NOT NULL,
                backfill_ts_ms INTEGER NOT NULL,
                PRIMARY KEY (environment, venue, account_id, fill_id)
             );
             CREATE INDEX IF NOT EXISTS idx_fills_account_cid_source ON fills(environment, venue, account_id, client_order_id, fill_source);",
        )
        .map_err(|e| CoreError::Storage(format!("v0->v1 rebuild fills: {e}")))?;

        for (v_str, fid, cid, oid, pid, sym, fsrc, raw_json, settle_ts, backfill_ts) in old_fills {
            preserved_fills += 1;
            let venue = Venue::from_str_opt(&v_str).unwrap_or(Venue::Bulk);
            let acct = opts.account_id_for_venue(venue);
            let updated_json = match serde_json::from_str::<FillRecord>(&raw_json) {
                Ok(mut f) => {
                    f.environment = env.to_string();
                    f.account_id = acct.to_string();
                    serde_json::to_string(&f).unwrap_or_else(|_| raw_json.clone())
                }
                Err(_) => raw_json.clone(),
            };
            tx.execute(
                "INSERT INTO fills (environment, venue, account_id, fill_id, client_order_id, exchange_order_id, pair_id, symbol, fill_source, json, settle_ts_ms, backfill_ts_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
                params![env, v_str, acct, fid, cid, oid, pid, sym, fsrc, updated_json, settle_ts, backfill_ts],
            )
            .map_err(|e| CoreError::Storage(format!("v0->v1 insert migrated fill: {e}")))?;

            let has_proven_owner = cid
                .as_deref()
                .is_some_and(|c| proven_order_cids.contains(c))
                && pid.as_deref().is_some_and(|p| !p.trim().is_empty());
            if !has_proven_owner {
                let inserted = tx
                    .execute(
                        "INSERT OR IGNORE INTO unattributed_records
                         (record_type, environment, venue, account_id, record_key, reason, raw_json, status, created_ms)
                         VALUES ('fill', ?1, ?2, ?3, ?4, 'legacy_unprovable_fill_ownership', ?5, 'pending', ?6)",
                        params![
                            env,
                            v_str,
                            acct,
                            fid,
                            raw_json,
                            opts.now_ms.max(backfill_ts.max(settle_ts))
                        ],
                    )
                    .map_err(|e| {
                        CoreError::Storage(format!("v0->v1 insert unattributed fill: {e}"))
                    })?;
                unattributed_count += inserted;
            }
        }
    }

    // 6. Rebuild funding_settlements with PRIMARY KEY (environment, venue, account_id, settlement_id).
    let mut preserved_funding = 0usize;
    if table_exists(&tx, "funding_settlements")?
        && !table_has_column(&tx, "funding_settlements", "account_id")?
    {
        let old_fs: Vec<(String, String, String)> = {
            let mut stmt = tx
                .prepare("SELECT venue, settlement_id, json FROM funding_settlements")
                .map_err(|e| CoreError::Storage(format!("v0->v1 read funding_settlements: {e}")))?;
            let out = stmt
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                .map_err(|e| CoreError::Storage(format!("v0->v1 map funding_settlements: {e}")))?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| {
                    CoreError::Storage(format!("v0->v1 collect funding_settlements: {e}"))
                })?;
            out
        };
        tx.execute_batch(
            "DROP TABLE funding_settlements;
             CREATE TABLE funding_settlements (
                environment TEXT NOT NULL,
                venue TEXT NOT NULL,
                account_id TEXT NOT NULL,
                settlement_id TEXT NOT NULL,
                json TEXT NOT NULL,
                PRIMARY KEY (environment, venue, account_id, settlement_id)
             );",
        )
        .map_err(|e| CoreError::Storage(format!("v0->v1 rebuild funding_settlements: {e}")))?;

        for (v_str, sid, raw_json) in old_fs {
            preserved_funding += 1;
            let venue = Venue::from_str_opt(&v_str).unwrap_or(Venue::Bulk);
            let acct = opts.account_id_for_venue(venue);
            let (updated_json, settle_ts) = match serde_json::from_str::<FundingSettlement>(&raw_json)
            {
                Ok(mut fs) => {
                    fs.environment = env.to_string();
                    fs.account_id = acct.to_string();
                    let ts = fs.settle_ts_ms;
                    (
                        serde_json::to_string(&fs).unwrap_or_else(|_| raw_json.clone()),
                        ts,
                    )
                }
                Err(_) => (raw_json.clone(), 0),
            };
            tx.execute(
                "INSERT INTO funding_settlements (environment, venue, account_id, settlement_id, json)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![env, v_str, acct, sid, updated_json],
            )
            .map_err(|e| CoreError::Storage(format!("v0->v1 insert migrated funding: {e}")))?;

            let inserted = tx
                .execute(
                    "INSERT OR IGNORE INTO unattributed_records
                     (record_type, environment, venue, account_id, record_key, reason, raw_json, status, created_ms)
                     VALUES ('funding_settlement', ?1, ?2, ?3, ?4, 'legacy_unprovable_funding_ownership', ?5, 'pending', ?6)",
                    params![env, v_str, acct, sid, raw_json, opts.now_ms.max(settle_ts)],
                )
                .map_err(|e| {
                    CoreError::Storage(format!("v0->v1 insert unattributed funding: {e}"))
                })?;
            unattributed_count += inserted;
        }
    }

    // 7. Rebuild watermarks, funding_watermarks, funding_scan_progress, incomplete_history,
    //    scan_progress, cursor_history, quarantined_invalid_fills with account scope.
    let mut preserved_watermarks = 0usize;
    for tbl in ["watermarks", "funding_watermarks"] {
        if table_exists(&tx, tbl)? && !table_has_column(&tx, tbl, "account_id")? {
            let old_wm: Vec<(String, Option<String>, i64, i64)> = {
                let mut stmt = tx
                    .prepare(&format!(
                        "SELECT venue, cursor, last_settle_ts_ms, updated_ms FROM {tbl}"
                    ))
                    .map_err(|e| CoreError::Storage(format!("v0->v1 read {tbl}: {e}")))?;
                let out = stmt
                    .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
                    .map_err(|e| CoreError::Storage(format!("v0->v1 map {tbl}: {e}")))?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| CoreError::Storage(format!("v0->v1 collect {tbl}: {e}")))?;
                out
            };
            tx.execute_batch(&format!(
                "DROP TABLE {tbl};
                 CREATE TABLE {tbl} (
                    environment TEXT NOT NULL,
                    venue TEXT NOT NULL,
                    account_id TEXT NOT NULL,
                    cursor TEXT,
                    last_settle_ts_ms INTEGER NOT NULL,
                    updated_ms INTEGER NOT NULL,
                    PRIMARY KEY (environment, venue, account_id)
                 );"
            ))
            .map_err(|e| CoreError::Storage(format!("v0->v1 rebuild {tbl}: {e}")))?;
            for (v_str, cursor, last_ts, upd_ms) in old_wm {
                preserved_watermarks += 1;
                let venue = Venue::from_str_opt(&v_str).unwrap_or(Venue::Bulk);
                let acct = opts.account_id_for_venue(venue);
                tx.execute(
                    &format!(
                        "INSERT INTO {tbl} (environment, venue, account_id, cursor, last_settle_ts_ms, updated_ms)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6)"
                    ),
                    params![env, v_str, acct, cursor, last_ts, upd_ms],
                )
                .map_err(|e| CoreError::Storage(format!("v0->v1 insert {tbl}: {e}")))?;
            }
        }
    }

    if table_exists(&tx, "funding_scan_progress")?
        && !table_has_column(&tx, "funding_scan_progress", "account_id")?
    {
        let old_rows: Vec<(String, String, i64, i64, i64)> = {
            let mut stmt = tx
                .prepare("SELECT venue, resume_cursor, since_ms, pending_max_settle_ts_ms, updated_ms FROM funding_scan_progress")
                .map_err(|e| CoreError::Storage(format!("v0->v1 read funding_scan_progress: {e}")))?;
            let out = stmt
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)))
                .map_err(|e| CoreError::Storage(format!("v0->v1 map funding_scan_progress: {e}")))?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| CoreError::Storage(format!("v0->v1 collect funding_scan_progress: {e}")))?;
            out
        };
        tx.execute_batch(
            "DROP TABLE funding_scan_progress;
             CREATE TABLE funding_scan_progress (
                environment TEXT NOT NULL,
                venue TEXT NOT NULL,
                account_id TEXT NOT NULL,
                resume_cursor TEXT NOT NULL,
                since_ms INTEGER NOT NULL,
                pending_max_settle_ts_ms INTEGER NOT NULL,
                updated_ms INTEGER NOT NULL,
                PRIMARY KEY (environment, venue, account_id)
             );",
        )
        .map_err(|e| CoreError::Storage(format!("v0->v1 rebuild funding_scan_progress: {e}")))?;
        for (v_str, rc, since_ms, pmax, upd) in old_rows {
            let venue = Venue::from_str_opt(&v_str).unwrap_or(Venue::Bulk);
            let acct = opts.account_id_for_venue(venue);
            tx.execute(
                "INSERT INTO funding_scan_progress (environment, venue, account_id, resume_cursor, since_ms, pending_max_settle_ts_ms, updated_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![env, v_str, acct, rc, since_ms, pmax, upd],
            )
            .map_err(|e| CoreError::Storage(format!("v0->v1 insert funding_scan_progress: {e}")))?;
        }
    }

    if table_exists(&tx, "incomplete_history")?
        && !table_has_column(&tx, "incomplete_history", "account_id")?
    {
        let old_rows: Vec<String> = {
            let mut stmt = tx
                .prepare("SELECT venue FROM incomplete_history")
                .map_err(|e| CoreError::Storage(format!("v0->v1 read incomplete_history: {e}")))?;
            let out = stmt
                .query_map([], |r| r.get(0))
                .map_err(|e| CoreError::Storage(format!("v0->v1 map incomplete_history: {e}")))?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| CoreError::Storage(format!("v0->v1 collect incomplete_history: {e}")))?;
            out
        };
        tx.execute_batch(
            "DROP TABLE incomplete_history;
             CREATE TABLE incomplete_history (
                environment TEXT NOT NULL,
                venue TEXT NOT NULL,
                account_id TEXT NOT NULL,
                PRIMARY KEY (environment, venue, account_id)
             );",
        )
        .map_err(|e| CoreError::Storage(format!("v0->v1 rebuild incomplete_history: {e}")))?;
        for v_str in old_rows {
            let venue = Venue::from_str_opt(&v_str).unwrap_or(Venue::Bulk);
            let acct = opts.account_id_for_venue(venue);
            tx.execute(
                "INSERT OR IGNORE INTO incomplete_history (environment, venue, account_id) VALUES (?1, ?2, ?3)",
                params![env, v_str, acct],
            )
            .map_err(|e| CoreError::Storage(format!("v0->v1 insert incomplete_history: {e}")))?;
        }
    }

    for (tbl, uniq_sql) in [
        (
            "scan_progress",
            "UNIQUE(environment, venue, account_id, token)",
        ),
        (
            "cursor_history",
            "PRIMARY KEY (environment, venue, account_id, token)",
        ),
    ] {
        if table_exists(&tx, tbl)? && !table_has_column(&tx, tbl, "account_id")? {
            let old_rows: Vec<(String, String)> = {
                let mut stmt = tx
                    .prepare(&format!("SELECT venue, token FROM {tbl}"))
                    .map_err(|e| CoreError::Storage(format!("v0->v1 read {tbl}: {e}")))?;
                let out = stmt
                    .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                    .map_err(|e| CoreError::Storage(format!("v0->v1 map {tbl}: {e}")))?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| CoreError::Storage(format!("v0->v1 collect {tbl}: {e}")))?;
                out
            };
            tx.execute_batch(&format!(
                "DROP TABLE {tbl};
                 CREATE TABLE {tbl} (
                    environment TEXT NOT NULL,
                    venue TEXT NOT NULL,
                    account_id TEXT NOT NULL,
                    token TEXT NOT NULL,
                    {uniq_sql}
                 );"
            ))
            .map_err(|e| CoreError::Storage(format!("v0->v1 rebuild {tbl}: {e}")))?;
            for (v_str, token) in old_rows {
                let venue = Venue::from_str_opt(&v_str).unwrap_or(Venue::Bulk);
                let acct = opts.account_id_for_venue(venue);
                tx.execute(
                    &format!("INSERT OR IGNORE INTO {tbl} (environment, venue, account_id, token) VALUES (?1, ?2, ?3, ?4)"),
                    params![env, v_str, acct, token],
                )
                .map_err(|e| CoreError::Storage(format!("v0->v1 insert {tbl}: {e}")))?;
            }
        }
    }

    if table_exists(&tx, "quarantined_invalid_fills")?
        && !table_has_column(&tx, "quarantined_invalid_fills", "account_id")?
    {
        let old_rows: Vec<(String, String, String, i64, i64)> = {
            let mut stmt = tx
                .prepare("SELECT venue, fill_id, reason, created_ms, resolved FROM quarantined_invalid_fills")
                .map_err(|e| CoreError::Storage(format!("v0->v1 read quarantined_invalid_fills: {e}")))?;
            let out = stmt
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)))
                .map_err(|e| CoreError::Storage(format!("v0->v1 map quarantined_invalid_fills: {e}")))?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| CoreError::Storage(format!("v0->v1 collect quarantined_invalid_fills: {e}")))?;
            out
        };
        tx.execute_batch(
            "DROP TABLE quarantined_invalid_fills;
             CREATE TABLE quarantined_invalid_fills (
                environment TEXT NOT NULL,
                venue TEXT NOT NULL,
                account_id TEXT NOT NULL,
                fill_id TEXT NOT NULL,
                reason TEXT NOT NULL,
                created_ms INTEGER NOT NULL,
                resolved INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (environment, venue, account_id, fill_id)
             );",
        )
        .map_err(|e| CoreError::Storage(format!("v0->v1 rebuild quarantined_invalid_fills: {e}")))?;
        for (v_str, fid, reason, created_ms, resolved) in old_rows {
            let venue = Venue::from_str_opt(&v_str).unwrap_or(Venue::Bulk);
            let acct = opts.account_id_for_venue(venue);
            tx.execute(
                "INSERT INTO quarantined_invalid_fills (environment, venue, account_id, fill_id, reason, created_ms, resolved)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![env, v_str, acct, fid, reason, created_ms, resolved],
            )
            .map_err(|e| CoreError::Storage(format!("v0->v1 insert quarantined_invalid_fills: {e}")))?;
        }
    }

    // Ensure any missing v1 + v2 + v3 + v4 tables are created.
    tx.execute_batch(V1_SCHEMA_SQL)
        .map_err(|e| CoreError::Storage(format!("v0->v1 ensure v1 schema: {e}")))?;
    tx.execute_batch(V2_LEDGER_SCHEMA_SQL)
        .map_err(|e| CoreError::Storage(format!("v0->v2 ensure v2 schema: {e}")))?;
    tx.execute_batch(V3_R02_SCHEMA_SQL)
        .map_err(|e| CoreError::Storage(format!("v0->v3 ensure v3 schema: {e}")))?;
    tx.execute_batch(V4_R03_SCHEMA_SQL)
        .map_err(|e| CoreError::Storage(format!("v0->v4 ensure v4 schema: {e}")))?;
    tx.execute_batch(V5_CONTROL_SCHEMA_SQL)
        .map_err(|e| CoreError::Storage(format!("v0->v5 ensure v5 schema: {e}")))?;

    let details = format!(
        "migrated v0->v1 positions={preserved_positions} orders={preserved_orders} fills={preserved_fills} funding={preserved_funding} watermarks={preserved_watermarks} unattributed={unattributed_count}"
    );
    tx.execute(
        "INSERT OR REPLACE INTO schema_migrations (version, name, applied_ms, details) VALUES (1, ?1, ?2, ?3)",
        params![
            "account_strategy_ownership_v1",
            opts.now_ms,
            details
        ],
    )
    .map_err(|e| CoreError::Storage(format!("v0->v1 record schema_migration: {e}")))?;
    tx.execute(
        "INSERT OR REPLACE INTO schema_migrations (version, name, applied_ms, details) VALUES (2, ?1, ?2, ?3)",
        params![
            "account_general_ledger_and_strategy_subledger_v2",
            opts.now_ms,
            "chained v0->v2 general ledger, sub-ledger, funding allocation, and reconcile tables"
        ],
    )
    .map_err(|e| CoreError::Storage(format!("v0->v2 record schema_migration: {e}")))?;
    tx.execute(
        "INSERT OR REPLACE INTO schema_migrations (version, name, applied_ms, details) VALUES (3, ?1, ?2, ?3)",
        params![
            "funding_reallocation_revisions_v3",
            opts.now_ms,
            "chained v0->v3 funding reallocation revisions and pending tasks"
        ],
    )
    .map_err(|e| CoreError::Storage(format!("v0->v3 record schema_migration: {e}")))?;
    tx.execute(
        "INSERT OR REPLACE INTO schema_migrations (version, name, applied_ms, details) VALUES (4, ?1, ?2, ?3)",
        params![
            "account_balance_baselines_v4",
            opts.now_ms,
            "chained v0->v4 persistent account balance baselines"
        ],
    )
    .map_err(|e| CoreError::Storage(format!("v0->v4 record schema_migration: {e}")))?;
    tx.execute(
        "INSERT OR REPLACE INTO schema_migrations (version, name, applied_ms, details) VALUES (?1, ?2, ?3, ?4)",
        params![
            CURRENT_SCHEMA_VERSION,
            "operator_control_plane_v5",
            opts.now_ms,
            "chained v0->v5 operator control tables"
        ],
    )
    .map_err(|e| CoreError::Storage(format!("v0->v5 record schema_migration: {e}")))?;
    tx.pragma_update(None, "user_version", CURRENT_SCHEMA_VERSION)
        .map_err(|e| CoreError::Storage(format!("v0->v4 set user_version: {e}")))?;

    tx.commit()
        .map_err(|e| CoreError::Storage(format!("commit v0->v4 migration: {e}")))?;

    Ok(MigrationReport {
        from_version: 0,
        to_version: CURRENT_SCHEMA_VERSION,
        source_kind: "trading_core_v0".to_string(),
        preserved_positions,
        preserved_orders,
        preserved_fills,
        preserved_funding_settlements: preserved_funding,
        preserved_watermarks,
        unattributed_records_created: unattributed_count,
    })
}

impl Storage {
    pub fn open(path: &Path) -> Result<Self, CoreError> {
        Self::open_file(path)
    }

    pub fn open_file(path: &Path) -> Result<Self, CoreError> {
        let conn = Connection::open(path)
            .map_err(|e| CoreError::Storage(format!("open sqlite {}: {e}", path.display())))?;
        Self::init(conn, Arc::new(StorageFaultHook::new()))
    }

    /// Strict fail-closed opener for `mainnet-live` (P1-01):
    /// NEVER creates a missing state DB file and requires an existing `db_identity` row.
    pub fn open_existing_file(path: &Path) -> Result<Self, CoreError> {
        if !path.exists() || !path.is_file() {
            return Err(CoreError::InvariantViolation(format!(
                "mainnet_state_db_missing: '{}' does not exist; mainnet-live refuses to auto-create a fresh state DB",
                path.display()
            )));
        }
        let conn = Connection::open_with_flags(
            path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(|e| CoreError::Storage(format!("open existing sqlite {}: {e}", path.display())))?;
        let has_id_tbl: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='db_identity'",
                [],
                |r| r.get(0),
            )
            .map_err(|e| CoreError::Storage(format!("check db_identity table: {e}")))?;
        if has_id_tbl == 0 {
            return Err(CoreError::InvariantViolation(format!(
                "mainnet_state_db_missing_identity: '{}' has no db_identity table",
                path.display()
            )));
        }
        let has_row: i64 = conn
            .query_row("SELECT COUNT(*) FROM db_identity WHERE id = 1", [], |r| {
                r.get(0)
            })
            .map_err(|e| CoreError::Storage(format!("check db_identity row: {e}")))?;
        if has_row == 0 {
            return Err(CoreError::InvariantViolation(format!(
                "mainnet_state_db_missing_identity_row: '{}' has no db_identity row",
                path.display()
            )));
        }
        Self::init(conn, Arc::new(StorageFaultHook::new()))
    }

    /// Return the immutable internal `database_uuid` persisted inside this SQLite DB.
    pub fn database_uuid(&self) -> Result<String, CoreError> {
        self.conn
            .query_row(
                "SELECT database_uuid FROM db_identity WHERE id = 1",
                [],
                |r| r.get(0),
            )
            .map_err(|e| CoreError::Storage(format!("read database_uuid: {e}")))
    }

    /// Return the immutable `migration_run_id` persisted inside this SQLite DB (empty if not migrated).
    pub fn migration_run_id(&self) -> Result<String, CoreError> {
        self.conn
            .query_row(
                "SELECT migration_run_id FROM db_identity WHERE id = 1",
                [],
                |r| r.get(0),
            )
            .map_err(|e| CoreError::Storage(format!("read migration_run_id: {e}")))
    }

    /// Bind an immutable `migration_run_id` onto this SQLite DB (idempotent for same run_id;
    /// refuses overwriting with a different run_id).
    pub fn set_migration_run_id_once(&mut self, run_id: &str) -> Result<(), CoreError> {
        let trimmed = run_id.trim();
        if trimmed.is_empty() {
            return Err(CoreError::InvariantViolation(
                "migration_run_id must be non-empty".into(),
            ));
        }
        let cur = self.migration_run_id()?;
        if !cur.is_empty() {
            if cur == trimmed {
                return Ok(());
            }
            return Err(CoreError::InvariantViolation(format!(
                "migration_run_id_immutable: already='{cur}', attempted='{trimmed}'"
            )));
        }
        self.conn
            .execute(
                "UPDATE db_identity SET migration_run_id = ?1 WHERE id = 1 AND migration_run_id = ''",
                params![trimmed],
            )
            .map_err(|e| CoreError::Storage(format!("set migration_run_id: {e}")))?;
        Ok(())
    }

    /// Canonical internal database identity string (`db_uuid=<uuid>|run_id=<run_id>`),
    /// independent of filesystem path so replacing the file at the same path always fails checks!
    pub fn state_db_identity(&self) -> Result<String, CoreError> {
        let uuid = self.database_uuid()?;
        let run_id = self.migration_run_id()?;
        Ok(format!("db_uuid={uuid}|run_id={run_id}"))
    }

    pub fn open_in_memory() -> Result<Self, CoreError> {
        let conn = Connection::open_in_memory()
            .map_err(|e| CoreError::Storage(format!("open in-memory sqlite: {e}")))?;
        Self::init(conn, Arc::new(StorageFaultHook::new()))
    }

    pub fn open_file_with_hook(
        path: &Path,
        fault_hook: Arc<StorageFaultHook>,
    ) -> Result<Self, CoreError> {
        let conn = Connection::open(path)
            .map_err(|e| CoreError::Storage(format!("open sqlite {}: {e}", path.display())))?;
        Self::init(conn, fault_hook)
    }

    /// Verify and apply versioned migration strictly on a fresh copy of `source_db` without
    /// modifying or creating WAL/SHM sidecars next to `source_db`.
    pub fn migrate_sqlite_copy(
        source_db: &Path,
        target_copy_db: &Path,
        opts: &MigrationOptions,
    ) -> Result<MigrationReport, CoreError> {
        let mut guard = OutputPathGuard::new();
        guard.protect_readonly_sqlite(source_db)?;
        guard.prepare_exclusive_sqlite_path(target_copy_db, "migrated_db_copy")?;
        let snap = IsolatedSqliteSnapshot::from_readonly_source(source_db)?;
        std::fs::copy(snap.path(), target_copy_db).map_err(|e| {
            CoreError::Storage(format!(
                "copy isolated snapshot to {}: {e}",
                target_copy_db.display()
            ))
        })?;
        let mut conn = Connection::open(target_copy_db)
            .map_err(|e| CoreError::Storage(format!("open migrated copy: {e}")))?;
        conn.execute_batch(
            "PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL; PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 5000;",
        )
        .map_err(|e| CoreError::Storage(format!("configure migrated copy pragmas: {e}")))?;

        let user_ver: i32 = conn
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .map_err(|e| CoreError::Storage(format!("read user_version: {e}")))?;
        if user_ver > CURRENT_SCHEMA_VERSION {
            return Err(CoreError::Storage(format!(
                "unsupported future schema version {user_ver} > {CURRENT_SCHEMA_VERSION}"
            )));
        }
        if (1..CURRENT_SCHEMA_VERSION).contains(&user_ver) {
            let from_ver = user_ver;
            if user_ver == 1 {
                migrate_trading_core_v1_to_v2(&mut conn, opts.now_ms)?;
            }
            if user_ver <= 2 {
                migrate_trading_core_v2_to_v3(&mut conn, opts.now_ms)?;
            }
            if user_ver <= 3 {
                migrate_trading_core_v3_to_v4(&mut conn, opts.now_ms)?;
            }
            if user_ver <= 4 {
                migrate_trading_core_v4_to_v5(&mut conn, opts.now_ms)?;
            }
            let count = |tbl: &str| -> Result<usize, CoreError> {
                if !table_exists(&conn, tbl)? {
                    return Ok(0);
                }
                conn.query_row(&format!("SELECT COUNT(*) FROM {tbl}"), [], |r| {
                    r.get::<_, i64>(0)
                })
                .map(|n| n.max(0) as usize)
                .map_err(|e| CoreError::Storage(format!("count {tbl}: {e}")))
            };
            return Ok(MigrationReport {
                from_version: from_ver,
                to_version: CURRENT_SCHEMA_VERSION,
                source_kind: format!("trading_core_v{from_ver}"),
                preserved_positions: count("positions")?,
                preserved_orders: count("orders")?,
                preserved_fills: count("fills")?,
                preserved_funding_settlements: count("funding_settlements")?,
                preserved_watermarks: count("watermarks")? + count("funding_watermarks")?,
                unattributed_records_created: 0,
            });
        }
        if user_ver == CURRENT_SCHEMA_VERSION {
            let count = |tbl: &str| -> Result<usize, CoreError> {
                if !table_exists(&conn, tbl)? {
                    return Ok(0);
                }
                conn.query_row(&format!("SELECT COUNT(*) FROM {tbl}"), [], |r| {
                    r.get::<_, i64>(0)
                })
                .map(|n| n.max(0) as usize)
                .map_err(|e| CoreError::Storage(format!("count {tbl}: {e}")))
            };
            return Ok(MigrationReport {
                from_version: user_ver,
                to_version: CURRENT_SCHEMA_VERSION,
                source_kind: format!("trading_core_v{CURRENT_SCHEMA_VERSION}"),
                preserved_positions: count("positions")?,
                preserved_orders: count("orders")?,
                preserved_fills: count("fills")?,
                preserved_funding_settlements: count("funding_settlements")?,
                preserved_watermarks: count("watermarks")? + count("funding_watermarks")?,
                unattributed_records_created: 0,
            });
        }

        if table_exists(&conn, "fills")? {
            return migrate_trading_core_v0_to_v1(&mut conn, opts);
        }

        // Handle legacy `funding-arb-5ex` schema copies (preserve original legacy tables untouched,
        // create v1 tables alongside them, and route every unprovable historical record into
        // `unattributed_records` with exact raw JSON!).
        let env = if opts.target_environment.trim().is_empty() {
            DEFAULT_ACCOUNT_ENV
        } else {
            opts.target_environment.trim()
        };
        let tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|e| CoreError::Storage(format!("begin legacy arb5 migration: {e}")))?;
        tx.execute_batch(V1_SCHEMA_SQL)
            .map_err(|e| CoreError::Storage(format!("create v1 tables on legacy copy: {e}")))?;
        tx.execute_batch(V2_LEDGER_SCHEMA_SQL)
            .map_err(|e| CoreError::Storage(format!("create v2 tables on legacy copy: {e}")))?;
        tx.execute_batch(V3_R02_SCHEMA_SQL)
            .map_err(|e| CoreError::Storage(format!("create v3 tables on legacy copy: {e}")))?;
        tx.execute_batch(V4_R03_SCHEMA_SQL)
            .map_err(|e| CoreError::Storage(format!("create v4 tables on legacy copy: {e}")))?;
        tx.execute_batch(V5_CONTROL_SCHEMA_SQL)
            .map_err(|e| CoreError::Storage(format!("create v5 tables on legacy copy: {e}")))?;

        let mut unattributed_count = 0usize;
        let mut preserved_fills = 0usize;
        let mut preserved_funding = 0usize;
        let mut preserved_positions = 0usize;

        // Import legacy `funding-arb-5ex` `fills` / `trade_fills` / `funding_events` / `positions` if present.
        if table_exists(&tx, "funding_events")? {
            let rows: Vec<(String, String, String, f64, i64)> = {
                let mut stmt = tx
                    .prepare("SELECT venue, settlement_id, symbol, amount_usd, settle_ts_ms FROM funding_events")
                    .map_err(|e| CoreError::Storage(format!("read legacy funding_events: {e}")))?;
                let out = stmt
                    .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)))
                    .map_err(|e| CoreError::Storage(format!("map legacy funding_events: {e}")))?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| CoreError::Storage(format!("collect legacy funding_events: {e}")))?;
                out
            };
            for (v_str, sid, sym, amt, ts) in rows {
                let venue = Venue::from_str_opt(&v_str).unwrap_or(Venue::Bulk);
                let acct = opts.account_id_for_venue(venue);
                let raw_json = serde_json::json!({
                    "legacy_table": "funding_events",
                    "venue": v_str,
                    "settlement_id": sid,
                    "symbol": sym,
                    "amount_usd": amt,
                    "settle_ts_ms": ts
                })
                .to_string();
                if let Some(amt_usd) = crate::fixed::Usd::from_f64_lossy(amt) {
                    let fs = FundingSettlement {
                        environment: env.to_string(),
                        venue,
                        account_id: acct.to_string(),
                        settlement_id: sid.clone(),
                        pair_id: None,
                        symbol: sym,
                        amount_usd: amt_usd,
                        settle_ts_ms: ts,
                    };
                    let fs_json = serde_json::to_string(&fs)
                        .map_err(|e| CoreError::Storage(format!("serialize legacy funding: {e}")))?;
                    tx.execute(
                        "INSERT OR IGNORE INTO funding_settlements (environment, venue, account_id, settlement_id, json) VALUES (?1, ?2, ?3, ?4, ?5)",
                        params![env, venue.as_str(), acct, sid, fs_json],
                    )
                    .map_err(|e| CoreError::Storage(format!("insert legacy funding: {e}")))?;
                    preserved_funding += 1;
                }
                let ins = tx
                    .execute(
                        "INSERT OR IGNORE INTO unattributed_records
                         (record_type, environment, venue, account_id, record_key, reason, raw_json, status, created_ms)
                         VALUES ('funding_settlement', ?1, ?2, ?3, ?4, 'legacy_arb5_unprovable_ownership', ?5, 'pending', ?6)",
                        params![env, venue.as_str(), acct, sid, raw_json, opts.now_ms.max(ts)],
                    )
                    .map_err(|e| CoreError::Storage(format!("insert unattributed legacy funding: {e}")))?;
                unattributed_count += ins;
            }
        }
        if table_exists(&tx, "pair_positions")? {
            let rows: Vec<(String, String)> = {
                let mut stmt = tx
                    .prepare("SELECT pair_id, symbol FROM pair_positions")
                    .map_err(|e| CoreError::Storage(format!("read legacy pair_positions: {e}")))?;
                let out = stmt
                    .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                    .map_err(|e| CoreError::Storage(format!("map legacy pair_positions: {e}")))?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| CoreError::Storage(format!("collect legacy pair_positions: {e}")))?;
                out
            };
            for (pid, sym) in rows {
                preserved_positions += 1;
                let raw_json = serde_json::json!({
                    "legacy_table": "pair_positions",
                    "pair_id": pid,
                    "symbol": sym
                })
                .to_string();
                let ins = tx
                    .execute(
                        "INSERT OR IGNORE INTO unattributed_records
                         (record_type, environment, venue, account_id, record_key, reason, raw_json, status, created_ms)
                         VALUES ('position', ?1, 'bulk', ?2, ?3, 'legacy_arb5_unprovable_ownership', ?4, 'pending', ?5)",
                        params![env, DEFAULT_ACCOUNT_ID, pid, raw_json, opts.now_ms],
                    )
                    .map_err(|e| CoreError::Storage(format!("insert unattributed legacy position: {e}")))?;
                unattributed_count += ins;
            }
        }
        let _ = &mut preserved_fills;

        let details = format!(
            "migrated legacy_arb5->v1 positions={preserved_positions} fills={preserved_fills} funding={preserved_funding} unattributed={unattributed_count}"
        );
        tx.execute(
            "INSERT OR REPLACE INTO schema_migrations (version, name, applied_ms, details) VALUES (?1, ?2, ?3, ?4)",
            params![
                CURRENT_SCHEMA_VERSION,
                "account_strategy_ownership_v1_legacy_arb5",
                opts.now_ms,
                details
            ],
        )
        .map_err(|e| CoreError::Storage(format!("record legacy arb5 migration: {e}")))?;
        tx.pragma_update(None, "user_version", CURRENT_SCHEMA_VERSION)
            .map_err(|e| CoreError::Storage(format!("set user_version on legacy copy: {e}")))?;
        tx.commit()
            .map_err(|e| CoreError::Storage(format!("commit legacy arb5 migration: {e}")))?;

        Ok(MigrationReport {
            from_version: 0,
            to_version: CURRENT_SCHEMA_VERSION,
            source_kind: "legacy_funding_arb_5ex".to_string(),
            preserved_positions,
            preserved_orders: 0,
            preserved_fills,
            preserved_funding_settlements: preserved_funding,
            preserved_watermarks: 0,
            unattributed_records_created: unattributed_count,
        })
    }

    fn init(mut conn: Connection, fault_hook: Arc<StorageFaultHook>) -> Result<Self, CoreError> {
        conn.execute_batch(
            "
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;
            PRAGMA foreign_keys = ON;
            PRAGMA busy_timeout = 5000;
            ",
        )
        .map_err(|e| CoreError::Storage(format!("init pragmas: {e}")))?;

        let user_ver: i32 = conn
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .map_err(|e| CoreError::Storage(format!("query user_version: {e}")))?;
        if user_ver > CURRENT_SCHEMA_VERSION {
            return Err(CoreError::Storage(format!(
                "unsupported sqlite schema version {user_ver} > {CURRENT_SCHEMA_VERSION}"
            )));
        }

        if user_ver == 0 && table_exists(&conn, "fills")? && !table_has_column(&conn, "fills", "account_id")? {
            let _ = migrate_trading_core_v0_to_v1(&mut conn, &MigrationOptions::default())?;
        } else if (1..CURRENT_SCHEMA_VERSION).contains(&user_ver) {
            if user_ver == 1 {
                migrate_trading_core_v1_to_v2(&mut conn, 0)?;
            }
            if user_ver <= 2 {
                migrate_trading_core_v2_to_v3(&mut conn, 0)?;
            }
            if user_ver <= 3 {
                migrate_trading_core_v3_to_v4(&mut conn, 0)?;
            }
            if user_ver <= 4 {
                migrate_trading_core_v4_to_v5(&mut conn, 0)?;
            }
        } else {
            conn.execute_batch(V1_SCHEMA_SQL)
                .map_err(|e| CoreError::Storage(format!("init v1 schema: {e}")))?;
            conn.execute_batch(V2_LEDGER_SCHEMA_SQL)
                .map_err(|e| CoreError::Storage(format!("init v2 schema: {e}")))?;
            conn.execute_batch(V3_R02_SCHEMA_SQL)
                .map_err(|e| CoreError::Storage(format!("init v3 schema: {e}")))?;
            conn.execute_batch(V4_R03_SCHEMA_SQL)
                .map_err(|e| CoreError::Storage(format!("init v4 schema: {e}")))?;
            conn.execute_batch(V5_CONTROL_SCHEMA_SQL)
                .map_err(|e| CoreError::Storage(format!("init v5 schema: {e}")))?;
            if user_ver < CURRENT_SCHEMA_VERSION {
                conn.execute(
                    "INSERT OR IGNORE INTO schema_migrations (version, name, applied_ms, details) VALUES (1, 'account_strategy_ownership_v1', 0, 'fresh_init')",
                    [],
                )
                .map_err(|e| CoreError::Storage(format!("record fresh v1 schema_migration: {e}")))?;
                conn.execute(
                    "INSERT OR IGNORE INTO schema_migrations (version, name, applied_ms, details) VALUES (2, 'account_general_ledger_and_strategy_subledger_v2', 0, 'fresh_init')",
                    [],
                )
                .map_err(|e| CoreError::Storage(format!("record fresh v2 schema_migration: {e}")))?;
                conn.execute(
                    "INSERT OR IGNORE INTO schema_migrations (version, name, applied_ms, details) VALUES (3, 'funding_reallocation_revisions_v3', 0, 'fresh_init')",
                    [],
                )
                .map_err(|e| CoreError::Storage(format!("record fresh v3 schema_migration: {e}")))?;
                conn.execute(
                    "INSERT OR IGNORE INTO schema_migrations (version, name, applied_ms, details) VALUES (4, 'account_balance_baselines_v4', 0, 'fresh_init')",
                    [],
                )
                .map_err(|e| CoreError::Storage(format!("record fresh v4 schema_migration: {e}")))?;
                conn.execute(
                    "INSERT OR IGNORE INTO schema_migrations (version, name, applied_ms, details) VALUES (?1, ?2, 0, 'fresh_init')",
                    params![CURRENT_SCHEMA_VERSION, "operator_control_plane_v5"],
                )
                .map_err(|e| CoreError::Storage(format!("record fresh v5 schema_migration: {e}")))?;
                conn.pragma_update(None, "user_version", CURRENT_SCHEMA_VERSION)
                    .map_err(|e| CoreError::Storage(format!("set user_version: {e}")))?;
            }
        }

        // Ensure immutable internal database identity (`database_uuid` + `migration_run_id`) exists (P1-01).
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS db_identity (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                database_uuid TEXT NOT NULL,
                migration_run_id TEXT NOT NULL DEFAULT '',
                created_ms INTEGER NOT NULL
            );",
        )
        .map_err(|e| CoreError::Storage(format!("init db_identity table: {e}")))?;
        let has_id: i64 = conn
            .query_row("SELECT COUNT(*) FROM db_identity WHERE id = 1", [], |r| {
                r.get(0)
            })
            .map_err(|e| CoreError::Storage(format!("check db_identity: {e}")))?;
        if has_id == 0 {
            static NEXT_DB_UUID_SEQ: std::sync::atomic::AtomicU64 =
                std::sync::atomic::AtomicU64::new(1);
            let seq = NEXT_DB_UUID_SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0);
            let seed = format!("db:{}:{nanos}:{seq}", std::process::id());
            let uuid = crate::path_guard::sha256_hex(seed.as_bytes());
            let created_ms = (nanos / 1_000_000) as i64;
            conn.execute(
                "INSERT INTO db_identity (id, database_uuid, migration_run_id, created_ms)
                 VALUES (1, ?1, '', ?2)",
                params![uuid, created_ms],
            )
            .map_err(|e| CoreError::Storage(format!("seed db_identity: {e}")))?;
        }

        Ok(Self { conn, fault_hook })
    }

    pub fn fault_hook(&self) -> Arc<StorageFaultHook> {
        Arc::clone(&self.fault_hook)
    }

    pub fn schema_version(&self) -> Result<i32, CoreError> {
        self.conn
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .map_err(|e| CoreError::Storage(format!("query user_version: {e}")))
    }

    pub fn schema_migrations(&self) -> Result<Vec<SchemaMigrationRecord>, CoreError> {
        let mut stmt = self
            .conn
            .prepare("SELECT version, name, applied_ms, details FROM schema_migrations ORDER BY version ASC")
            .map_err(|e| CoreError::Storage(format!("prepare schema_migrations: {e}")))?;
        let rows = stmt
            .query_map([], |r| {
                Ok(SchemaMigrationRecord {
                    version: r.get(0)?,
                    name: r.get(1)?,
                    applied_ms: r.get(2)?,
                    details: r.get(3)?,
                })
            })
            .map_err(|e| CoreError::Storage(format!("query schema_migrations: {e}")))?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r.map_err(|e| CoreError::Storage(format!("row schema_migration: {e}")))?);
        }
        Ok(out)
    }

    /// Register a new engine launch (`run_id`) separated from stable `strategy_instance_id`.
    pub fn register_engine_run(
        &mut self,
        strategy_instance_id: &str,
        environment: &str,
        explicit_run_id: Option<&str>,
        started_ms: i64,
    ) -> Result<EngineRunRecord, CoreError> {
        if !is_canonical_id(strategy_instance_id) {
            return Err(CoreError::InvariantViolation(format!(
                "invalid strategy_instance_id: {strategy_instance_id:?}"
            )));
        }
        if !is_canonical_id(environment) {
            return Err(CoreError::InvariantViolation(format!(
                "invalid environment for engine run: {environment:?}"
            )));
        }
        if self.fault_hook.should_fail_commit() {
            return Err(CoreError::Storage("injected_db_write_failure".into()));
        }
        let tx = self
            .conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|e| CoreError::Storage(format!("begin register_engine_run: {e}")))?;
        let next_seq: i64 = tx
            .query_row(
                "SELECT COALESCE(MAX(run_seq), 0) + 1 FROM engine_runs",
                [],
                |r| r.get(0),
            )
            .map_err(|e| CoreError::Storage(format!("next run_seq: {e}")))?;
        let run_id = match explicit_run_id {
            Some(rid) => {
                if !is_canonical_id(rid) {
                    return Err(CoreError::InvariantViolation(format!(
                        "invalid explicit run_id: {rid:?}"
                    )));
                }
                rid.to_string()
            }
            None => format!("run-{next_seq}-{started_ms}"),
        };
        tx.execute(
            "INSERT INTO engine_runs (run_id, strategy_instance_id, environment, started_ms)
             VALUES (?1, ?2, ?3, ?4)",
            params![run_id, strategy_instance_id, environment, started_ms],
        )
        .map_err(|e| CoreError::Storage(format!("insert engine_run: {e}")))?;
        let run_seq = tx.last_insert_rowid();
        tx.commit()
            .map_err(|e| CoreError::Storage(format!("commit register_engine_run: {e}")))?;
        Ok(EngineRunRecord {
            run_seq,
            run_id,
            strategy_instance_id: strategy_instance_id.to_string(),
            environment: environment.to_string(),
            started_ms,
        })
    }

    pub fn engine_runs(&self) -> Result<Vec<EngineRunRecord>, CoreError> {
        let mut stmt = self
            .conn
            .prepare("SELECT run_seq, run_id, strategy_instance_id, environment, started_ms FROM engine_runs ORDER BY run_seq ASC")
            .map_err(|e| CoreError::Storage(format!("prepare engine_runs: {e}")))?;
        let rows = stmt
            .query_map([], |r| {
                Ok(EngineRunRecord {
                    run_seq: r.get(0)?,
                    run_id: r.get(1)?,
                    strategy_instance_id: r.get(2)?,
                    environment: r.get(3)?,
                    started_ms: r.get(4)?,
                })
            })
            .map_err(|e| CoreError::Storage(format!("query engine_runs: {e}")))?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r.map_err(|e| CoreError::Storage(format!("row engine_run: {e}")))?);
        }
        Ok(out)
    }

    pub fn unattributed_records(&self) -> Result<Vec<UnattributedRecord>, CoreError> {
        let mut stmt = self
            .conn
            .prepare(
                "SELECT id, record_type, environment, venue, account_id, record_key, reason, raw_json, status, created_ms, resolved_ms, resolved_by
                 FROM unattributed_records ORDER BY id ASC",
            )
            .map_err(|e| CoreError::Storage(format!("prepare unattributed_records: {e}")))?;
        let rows = stmt
            .query_map([], |r| {
                let v_str: String = r.get(3)?;
                Ok(UnattributedRecord {
                    id: r.get(0)?,
                    record_type: r.get(1)?,
                    environment: r.get(2)?,
                    venue: Venue::from_str_opt(&v_str).unwrap_or(Venue::Bulk),
                    account_id: r.get(4)?,
                    record_key: r.get(5)?,
                    reason: r.get(6)?,
                    raw_json: r.get(7)?,
                    status: r.get(8)?,
                    created_ms: r.get(9)?,
                    resolved_ms: r.get(10)?,
                    resolved_by: r.get(11)?,
                })
            })
            .map_err(|e| CoreError::Storage(format!("query unattributed_records: {e}")))?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r.map_err(|e| CoreError::Storage(format!("row unattributed_record: {e}")))?);
        }
        Ok(out)
    }

    pub fn resolve_unattributed_record(
        &mut self,
        id: i64,
        resolved_by: &str,
        now_ms: i64,
    ) -> Result<bool, CoreError> {
        let changed = self
            .conn
            .execute(
                "UPDATE unattributed_records SET status = 'resolved', resolved_ms = ?1, resolved_by = ?2 WHERE id = ?3 AND status = 'pending'",
                params![now_ms, resolved_by, id],
            )
            .map_err(|e| CoreError::Storage(format!("resolve_unattributed_record: {e}")))?;
        Ok(changed > 0)
    }

    /// Execute an entire `AtomicWriteBatch` inside a single SQLite `IMMEDIATE` transaction.
    pub fn commit_batch(&mut self, batch: &AtomicWriteBatch<'_>) -> Result<(), CoreError> {
        if self.fault_hook.should_fail_commit() {
            return Err(CoreError::Storage("injected_db_write_failure".into()));
        }

        let tx = self
            .conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|e| CoreError::Storage(format!("begin immediate: {e}")))?;

        for pos in &batch.positions {
            let json = serde_json::to_string(pos)
                .map_err(|e| CoreError::Storage(format!("serialize position: {e}")))?;
            let long_acct = pos
                .long_account
                .clone()
                .unwrap_or_else(|| AccountKey::legacy_default(pos.long_venue));
            let short_acct = pos
                .short_account
                .clone()
                .unwrap_or_else(|| AccountKey::legacy_default(pos.short_venue));
            tx.execute(
                "INSERT INTO positions (pair_id, strategy_instance_id, run_id, long_leg_id, short_leg_id, long_environment, long_account_id, short_environment, short_account_id, json, updated_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
                 ON CONFLICT(pair_id) DO UPDATE SET
                   strategy_instance_id = excluded.strategy_instance_id,
                   run_id = excluded.run_id,
                   long_leg_id = excluded.long_leg_id,
                   short_leg_id = excluded.short_leg_id,
                   long_environment = excluded.long_environment,
                   long_account_id = excluded.long_account_id,
                   short_environment = excluded.short_environment,
                   short_account_id = excluded.short_account_id,
                   json = excluded.json,
                   updated_ms = excluded.updated_ms",
                params![
                    pos.pair_id,
                    pos.strategy_instance_id,
                    pos.run_id,
                    pos.long_leg_id,
                    pos.short_leg_id,
                    long_acct.environment,
                    long_acct.account_id,
                    short_acct.environment,
                    short_acct.account_id,
                    json,
                    pos.updated_ms
                ],
            )
            .map_err(|e| CoreError::Storage(format!("upsert position: {e}")))?;
        }

        for original in &batch.orders {
            let mut ord = (*original).clone();
            ord.normalize_ids()?;
            let acct = ord.account_key();
            let json = serde_json::to_string(&ord)
                .map_err(|e| CoreError::Storage(format!("serialize order: {e}")))?;
            let active_flag: i32 = if ord.status.is_active() { 1 } else { 0 };
            tx.execute(
                "INSERT INTO orders (client_order_id, environment, venue, account_id, exchange_order_id, pair_id, strategy_instance_id, run_id, leg_id, intent_id, replaced_from_client_order_id, is_active, json, created_ms, updated_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)
                 ON CONFLICT(client_order_id) DO UPDATE SET
                   environment = excluded.environment,
                   venue = excluded.venue,
                   account_id = excluded.account_id,
                   exchange_order_id = excluded.exchange_order_id,
                   pair_id = excluded.pair_id,
                   strategy_instance_id = excluded.strategy_instance_id,
                   run_id = excluded.run_id,
                   leg_id = excluded.leg_id,
                   intent_id = COALESCE(excluded.intent_id, orders.intent_id),
                   replaced_from_client_order_id = COALESCE(excluded.replaced_from_client_order_id, orders.replaced_from_client_order_id),
                   is_active = excluded.is_active,
                   json = excluded.json,
                   updated_ms = excluded.updated_ms",
                params![
                    ord.client_order_id,
                    acct.environment,
                    ord.venue.as_str(),
                    acct.account_id,
                    ord.exchange_order_id.as_deref(),
                    ord.pair_id,
                    ord.strategy_instance_id,
                    ord.run_id,
                    ord.leg_id,
                    ord.intent_id.as_deref(),
                    ord.replaced_from_client_order_id.as_deref(),
                    active_flag,
                    json,
                    ord.created_ms,
                    ord.updated_ms,
                ],
            )
            .map_err(|e| CoreError::Storage(format!("upsert order: {e}")))?;
        }

        for pi in &batch.upsert_intents {
            let json = serde_json::to_string(pi)
                .map_err(|e| CoreError::Storage(format!("serialize intent: {e}")))?;
            let env = if pi.environment.trim().is_empty() {
                DEFAULT_ACCOUNT_ENV
            } else {
                pi.environment.as_str()
            };
            let acct = if pi.account_id.trim().is_empty() {
                DEFAULT_ACCOUNT_ID
            } else {
                pi.account_id.as_str()
            };
            tx.execute(
                "INSERT INTO intents (intent_id, pair_id, strategy_instance_id, run_id, leg_id, environment, venue, account_id, client_order_id, json, created_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
                 ON CONFLICT(intent_id) DO UPDATE SET
                   pair_id = excluded.pair_id,
                   strategy_instance_id = excluded.strategy_instance_id,
                   run_id = excluded.run_id,
                   leg_id = excluded.leg_id,
                   environment = excluded.environment,
                   venue = excluded.venue,
                   account_id = excluded.account_id,
                   client_order_id = excluded.client_order_id,
                   json = excluded.json,
                   created_ms = excluded.created_ms",
                params![
                    pi.intent_id,
                    pi.pair_id,
                    pi.strategy_instance_id,
                    pi.run_id,
                    pi.leg_id.as_deref(),
                    env,
                    pi.venue.map(Venue::as_str),
                    acct,
                    pi.client_order_id.as_deref(),
                    json,
                    pi.created_ms
                ],
            )
            .map_err(|e| CoreError::Storage(format!("upsert intent: {e}")))?;
        }

        for id in &batch.delete_intent_ids {
            tx.execute("DELETE FROM intents WHERE intent_id = ?1", params![id])
                .map_err(|e| CoreError::Storage(format!("delete intent: {e}")))?;
        }

        for (k, reason, ts) in &batch.upsert_locks {
            tx.execute(
                "INSERT INTO reconcile_locks (lock_key, reason, created_ms) VALUES (?1, ?2, ?3)
                 ON CONFLICT(lock_key) DO UPDATE SET reason = excluded.reason",
                params![k, reason, ts],
            )
            .map_err(|e| CoreError::Storage(format!("upsert lock: {e}")))?;
        }

        for k in &batch.delete_locks {
            tx.execute(
                "DELETE FROM reconcile_locks WHERE lock_key = ?1",
                params![k],
            )
            .map_err(|e| CoreError::Storage(format!("delete lock: {e}")))?;
        }

        for (acct, id) in &batch.replace_raw {
            tx.execute(
                "DELETE FROM fills WHERE environment = ?1 AND venue = ?2 AND account_id = ?3 AND fill_id = ?4",
                params![acct.environment, acct.venue.as_str(), acct.account_id, id],
            )
            .map_err(|e| CoreError::Storage(e.to_string()))?;
        }
        for (acct, cid) in &batch.replace_order_exec_fills {
            tx.execute(
                "DELETE FROM fills WHERE environment = ?1 AND venue = ?2 AND account_id = ?3 AND client_order_id = ?4 AND fill_source = 'oms_exec'",
                params![acct.environment, acct.venue.as_str(), acct.account_id, cid],
            )
            .map_err(|e| CoreError::Storage(format!("delete replaced order exec fills: {e}")))?;
        }
        for original in &batch.fills {
            let mut fill = (*original).clone();
            fill.normalize_ids();
            let acct = fill.account_key();
            if fill.client_order_id.is_none()
                || fill.exchange_order_id.is_none()
                || fill.pair_id.is_none()
            {
                let prev_ids: Option<(Option<String>, Option<String>, Option<String>)> = tx
                    .query_row(
                        "SELECT client_order_id, exchange_order_id, pair_id FROM fills
                         WHERE environment = ?1 AND venue = ?2 AND account_id = ?3 AND fill_id = ?4",
                        params![acct.environment, acct.venue.as_str(), acct.account_id, fill.fill_id],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                    )
                    .optional()
                    .map_err(|e| CoreError::Storage(format!("lookup existing fill ids: {e}")))?;
                if let Some((mut pcid, mut poid, mut ppair)) = prev_ids {
                    crate::model::normalize_id(&mut pcid);
                    crate::model::normalize_id(&mut poid);
                    crate::model::normalize_id(&mut ppair);
                    if fill.client_order_id.is_none() {
                        fill.client_order_id = pcid;
                    }
                    if fill.exchange_order_id.is_none() {
                        fill.exchange_order_id = poid;
                    }
                    if fill.pair_id.is_none() {
                        fill.pair_id = ppair;
                    }
                }
            }
            let fill_source = if fill.fill_id.starts_with("exec:") {
                "oms_exec"
            } else {
                "raw"
            };
            let json = serde_json::to_string(&fill)
                .map_err(|e| CoreError::Storage(format!("serialize fill: {e}")))?;
            tx.execute(
                "INSERT INTO fills (environment, venue, account_id, fill_id, client_order_id, exchange_order_id, pair_id, symbol, fill_source, json, settle_ts_ms, backfill_ts_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
                 ON CONFLICT(environment, venue, account_id, fill_id) DO UPDATE SET
                   client_order_id = COALESCE(excluded.client_order_id, NULLIF(TRIM(fills.client_order_id), '')),
                   exchange_order_id = COALESCE(excluded.exchange_order_id, NULLIF(TRIM(fills.exchange_order_id), '')),
                   pair_id = COALESCE(excluded.pair_id, NULLIF(TRIM(fills.pair_id), '')),
                   fill_source = excluded.fill_source,
                   json = excluded.json,
                   backfill_ts_ms = excluded.backfill_ts_ms",
                params![
                    acct.environment,
                    acct.venue.as_str(),
                    acct.account_id,
                    fill.fill_id,
                    fill.client_order_id.as_deref(),
                    fill.exchange_order_id.as_deref(),
                    fill.pair_id.as_deref(),
                    fill.symbol,
                    fill_source,
                    json,
                    fill.settle_ts_ms,
                    fill.backfill_ts_ms,
                ],
            )
            .map_err(|e| CoreError::Storage(format!("upsert fill: {e}")))?;
        }

        for (acct, fill_id, attr) in &batch.fill_attributions {
            let cur = crate::model::normalize_currency(&attr.currency);
            tx.execute(
                "INSERT INTO fill_attributions (environment, venue, account_id, fill_id, strategy_instance_id, pair_id, leg_id, currency)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                 ON CONFLICT(environment, venue, account_id, fill_id) DO UPDATE SET
                   strategy_instance_id = CASE WHEN TRIM(excluded.strategy_instance_id) <> '' THEN excluded.strategy_instance_id ELSE fill_attributions.strategy_instance_id END,
                   pair_id = CASE WHEN TRIM(excluded.pair_id) <> '' THEN excluded.pair_id ELSE fill_attributions.pair_id END,
                   leg_id = CASE WHEN TRIM(excluded.leg_id) <> '' THEN excluded.leg_id ELSE fill_attributions.leg_id END,
                   currency = excluded.currency",
                params![
                    acct.environment,
                    acct.venue.as_str(),
                    acct.account_id,
                    fill_id,
                    attr.strategy_instance_id,
                    attr.pair_id,
                    attr.leg_id,
                    cur,
                ],
            )
            .map_err(|e| CoreError::Storage(format!("upsert fill_attribution: {e}")))?;
        }

        for original_fs in &batch.funding_settlements {
            let mut fs = (*original_fs).clone();
            fs.normalize_ids();
            let acct = fs.account_key();
            let json = serde_json::to_string(&fs)
                .map_err(|e| CoreError::Storage(format!("serialize funding: {e}")))?;
            tx.execute(
                "INSERT OR IGNORE INTO funding_settlements (environment, venue, account_id, settlement_id, json)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![acct.environment, acct.venue.as_str(), acct.account_id, fs.settlement_id, json],
            )
            .map_err(|e| CoreError::Storage(format!("insert funding: {e}")))?;
        }

        for alloc in &batch.funding_allocations {
            if !alloc.conserves_exact_amount() {
                return Err(CoreError::InvariantViolation(format!(
                    "funding allocation conservation violation for {}:{}",
                    alloc.account_key(),
                    alloc.settlement_id
                )));
            }
            let acct = alloc.account_key();
            let cur = crate::model::normalize_currency(&alloc.currency);
            let json = serde_json::to_string(alloc)
                .map_err(|e| CoreError::Storage(format!("serialize funding_allocation: {e}")))?;
            tx.execute(
                "INSERT INTO funding_allocations
                 (environment, venue, account_id, settlement_id, symbol, currency, settle_ts_ms, raw_amount_raw, unattributed_amount_raw, rule_version, settlement_mode, raw_voucher_json, json, allocated_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)
                 ON CONFLICT(environment, venue, account_id, settlement_id) DO UPDATE SET
                   unattributed_amount_raw = excluded.unattributed_amount_raw,
                   rule_version = excluded.rule_version,
                   settlement_mode = excluded.settlement_mode,
                   json = excluded.json,
                   allocated_ms = excluded.allocated_ms",
                params![
                    acct.environment,
                    acct.venue.as_str(),
                    acct.account_id,
                    alloc.settlement_id,
                    alloc.symbol,
                    cur,
                    alloc.settle_ts_ms,
                    alloc.raw_amount_usd.raw().to_string(),
                    alloc.unattributed_amount_usd.raw().to_string(),
                    alloc.rule_version,
                    alloc.settlement_mode.as_str(),
                    alloc.raw_voucher_json,
                    json,
                    alloc.allocated_ms,
                ],
            )
            .map_err(|e| CoreError::Storage(format!("upsert funding_allocation: {e}")))?;
        }

        for rev in &batch.funding_allocation_revisions {
            let acct = rev.account_key();
            let json = serde_json::to_string(rev)
                .map_err(|e| CoreError::Storage(format!("serialize funding_allocation_revision: {e}")))?;
            tx.execute(
                "INSERT OR IGNORE INTO funding_allocation_revisions
                 (environment, venue, account_id, settlement_id, revision, reason, rule_version, revised_ms, json)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    acct.environment,
                    acct.venue.as_str(),
                    acct.account_id,
                    rev.settlement_id,
                    rev.revision as i64,
                    rev.reason,
                    rev.rule_version,
                    rev.revised_ms,
                    json,
                ],
            )
            .map_err(|e| CoreError::Storage(format!("insert funding_allocation_revision: {e}")))?;
        }

        for (acct, sid) in &batch.replace_funding_subledger_sources {
            tx.execute(
                "DELETE FROM strategy_subledger_entries
                 WHERE environment = ?1 AND venue = ?2 AND account_id = ?3
                   AND source_event_type = 'funding_settlement' AND source_event_id = ?4",
                params![acct.environment, acct.venue.as_str(), acct.account_id, sid],
            )
            .map_err(|e| CoreError::Storage(format!("delete stale funding subledger entries: {e}")))?;
        }

        for original_cf in &batch.account_cashflows {
            let mut cf = (*original_cf).clone();
            cf.normalize_ids();
            let acct = cf.account_key();
            let json = serde_json::to_string(&cf)
                .map_err(|e| CoreError::Storage(format!("serialize account_cashflow: {e}")))?;
            tx.execute(
                "INSERT OR IGNORE INTO account_cashflows
                 (environment, venue, account_id, event_id, kind, currency, amount_raw, ts_ms, raw_voucher_json, json)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                params![
                    acct.environment,
                    acct.venue.as_str(),
                    acct.account_id,
                    cf.event_id,
                    cf.kind.as_str(),
                    cf.currency,
                    cf.amount.raw().to_string(),
                    cf.ts_ms,
                    cf.raw_voucher_json.as_deref(),
                    json,
                ],
            )
            .map_err(|e| CoreError::Storage(format!("insert account_cashflow: {e}")))?;
        }

        for entry in &batch.account_ledger_entries {
            let acct = entry.account_key();
            let cur = crate::model::normalize_currency(&entry.currency);
            let json = serde_json::to_string(entry)
                .map_err(|e| CoreError::Storage(format!("serialize account_ledger_entry: {e}")))?;
            tx.execute(
                "INSERT INTO account_ledger_entries
                 (environment, venue, account_id, entry_id, event_type, source_event_id, currency, amount_raw, symbol, event_ts_ms, posted_ms, raw_voucher_json, json)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
                 ON CONFLICT(environment, venue, account_id, entry_id) DO UPDATE SET
                   amount_raw = excluded.amount_raw,
                   posted_ms = excluded.posted_ms,
                   raw_voucher_json = COALESCE(excluded.raw_voucher_json, account_ledger_entries.raw_voucher_json),
                   json = excluded.json",
                params![
                    acct.environment,
                    acct.venue.as_str(),
                    acct.account_id,
                    entry.entry_id,
                    entry.event_type.as_str(),
                    entry.source_event_id,
                    cur,
                    entry.amount.raw().to_string(),
                    entry.symbol.as_deref(),
                    entry.event_ts_ms,
                    entry.posted_ms,
                    entry.raw_voucher_json.as_deref(),
                    json,
                ],
            )
            .map_err(|e| CoreError::Storage(format!("upsert account_ledger_entry: {e}")))?;
        }

        for sub in &batch.strategy_subledger_entries {
            let acct = sub.account_key();
            let cur = crate::model::normalize_currency(&sub.currency);
            let json = serde_json::to_string(sub)
                .map_err(|e| CoreError::Storage(format!("serialize strategy_subledger_entry: {e}")))?;
            tx.execute(
                "INSERT INTO strategy_subledger_entries
                 (environment, venue, account_id, entry_id, source_event_type, source_event_id, strategy_instance_id, pair_id, leg_id, symbol, currency, amount_raw, event_ts_ms, rule_version, basis_json, json)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)
                 ON CONFLICT(environment, venue, account_id, entry_id) DO UPDATE SET
                   amount_raw = excluded.amount_raw,
                   basis_json = excluded.basis_json,
                   json = excluded.json",
                params![
                    acct.environment,
                    acct.venue.as_str(),
                    acct.account_id,
                    sub.entry_id,
                    sub.source_event_type.as_str(),
                    sub.source_event_id,
                    sub.strategy_instance_id,
                    sub.pair_id,
                    sub.leg_id,
                    sub.symbol,
                    cur,
                    sub.amount.raw().to_string(),
                    sub.event_ts_ms,
                    sub.rule_version,
                    sub.basis_json,
                    json,
                ],
            )
            .map_err(|e| CoreError::Storage(format!("upsert strategy_subledger_entry: {e}")))?;
        }

        for (record_type, acct, record_key, reason, raw_json, created_ms) in &batch.upsert_unattributed {
            tx.execute(
                "INSERT INTO unattributed_records
                 (record_type, environment, venue, account_id, record_key, reason, raw_json, status, created_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'pending', ?8)
                 ON CONFLICT(record_type, environment, venue, account_id, record_key) DO UPDATE SET
                   reason = excluded.reason,
                   raw_json = excluded.raw_json,
                   status = 'pending',
                   resolved_ms = NULL,
                   resolved_by = NULL",
                params![
                    record_type,
                    acct.environment,
                    acct.venue.as_str(),
                    acct.account_id,
                    record_key,
                    reason,
                    raw_json,
                    created_ms,
                ],
            )
            .map_err(|e| CoreError::Storage(format!("upsert unattributed_record: {e}")))?;
        }

        for (record_type, acct, record_key, resolved_by, resolved_ms) in
            &batch.resolve_unattributed_keys
        {
            tx.execute(
                "UPDATE unattributed_records
                 SET status = 'resolved', resolved_ms = ?1, resolved_by = ?2
                 WHERE record_type = ?3 AND environment = ?4 AND venue = ?5 AND account_id = ?6 AND record_key = ?7 AND status = 'pending'",
                params![
                    resolved_ms,
                    resolved_by,
                    record_type,
                    acct.environment,
                    acct.venue.as_str(),
                    acct.account_id,
                    record_key,
                ],
            )
            .map_err(|e| CoreError::Storage(format!("resolve unattributed_record key: {e}")))?;
        }

        for task in &batch.upsert_pending_funding_reallocations {
            let acct = task.account_key();
            tx.execute(
                "INSERT INTO pending_funding_reallocations
                 (environment, venue, account_id, symbol, min_affected_ts_ms, reason, created_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT(environment, venue, account_id, symbol) DO UPDATE SET
                   min_affected_ts_ms = MIN(pending_funding_reallocations.min_affected_ts_ms, excluded.min_affected_ts_ms),
                   reason = excluded.reason,
                   created_ms = MAX(pending_funding_reallocations.created_ms, excluded.created_ms)",
                params![
                    acct.environment,
                    acct.venue.as_str(),
                    acct.account_id,
                    task.symbol,
                    task.min_affected_ts_ms,
                    task.reason,
                    task.created_ms,
                ],
            )
            .map_err(|e| CoreError::Storage(format!("upsert pending_funding_reallocation: {e}")))?;
        }

        for (acct, sym) in &batch.delete_pending_funding_reallocations {
            tx.execute(
                "DELETE FROM pending_funding_reallocations
                 WHERE environment = ?1 AND venue = ?2 AND account_id = ?3 AND symbol = ?4",
                params![acct.environment, acct.venue.as_str(), acct.account_id, sym],
            )
            .map_err(|e| CoreError::Storage(format!("delete pending_funding_reallocation: {e}")))?;
        }

        for bl in &batch.account_balance_baselines {
            let cur = crate::model::normalize_currency(&bl.currency);
            let json = serde_json::to_string(bl)
                .map_err(|e| CoreError::Storage(format!("serialize account_balance_baseline: {e}")))?;
            tx.execute(
                "INSERT INTO account_balance_baselines
                 (environment, venue, account_id, currency, baseline_ts_ms, cutoff_ts_ms, json)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT(environment, venue, account_id, currency) DO UPDATE SET
                   baseline_ts_ms = excluded.baseline_ts_ms,
                   cutoff_ts_ms = excluded.cutoff_ts_ms,
                   json = excluded.json",
                params![
                    bl.account.environment,
                    bl.account.venue.as_str(),
                    bl.account.account_id,
                    cur,
                    bl.baseline_ts_ms,
                    bl.cutoff_ts_ms,
                    json,
                ],
            )
            .map_err(|e| CoreError::Storage(format!("upsert account_balance_baseline: {e}")))?;
        }

        for rec in &batch.operator_control_receipts {
            let json = serde_json::to_string(rec)
                .map_err(|e| CoreError::Storage(format!("serialize operator_control_receipt: {e}")))?;
            tx.execute(
                "INSERT INTO operator_control_requests
                 (request_id, operator, action_type, status, reason, detail, accepted_ms, updated_ms, json)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
                 ON CONFLICT(request_id) DO UPDATE SET
                   status = excluded.status,
                   detail = excluded.detail,
                   updated_ms = excluded.updated_ms,
                   json = excluded.json",
                params![
                    rec.request_id,
                    rec.operator,
                    rec.action.action_name(),
                    rec.status.as_str(),
                    rec.reason,
                    rec.detail,
                    rec.accepted_ms,
                    rec.updated_ms,
                    json,
                ],
            )
            .map_err(|e| CoreError::Storage(format!("upsert operator_control_request: {e}")))?;
        }

        if let Some(ctrl_state) = batch.operator_control_state {
            let json = serde_json::to_string(ctrl_state)
                .map_err(|e| CoreError::Storage(format!("serialize operator_control_state: {e}")))?;
            tx.execute(
                "INSERT INTO operator_control_state (id, updated_ms, json)
                 VALUES (1, ?1, ?2)
                 ON CONFLICT(id) DO UPDATE SET
                   updated_ms = excluded.updated_ms,
                   json = excluded.json",
                params![ctrl_state.updated_ms, json],
            )
            .map_err(|e| CoreError::Storage(format!("upsert operator_control_state: {e}")))?;
        }

        for rep in &batch.account_reconcile_reports {
            let json = serde_json::to_string(rep)
                .map_err(|e| CoreError::Storage(format!("serialize account_reconcile_report: {e}")))?;
            tx.execute(
                "INSERT INTO account_reconcile_reports
                 (environment, venue, account_id, checked_ms, is_clean, new_risk_restricted, json)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT(environment, venue, account_id) DO UPDATE SET
                   checked_ms = excluded.checked_ms,
                   is_clean = excluded.is_clean,
                   new_risk_restricted = excluded.new_risk_restricted,
                   json = excluded.json",
                params![
                    rep.account.environment,
                    rep.account.venue.as_str(),
                    rep.account.account_id,
                    rep.checked_ms,
                    i32::from(rep.is_clean),
                    i32::from(rep.new_risk_restricted),
                    json,
                ],
            )
            .map_err(|e| CoreError::Storage(format!("upsert account_reconcile_report: {e}")))?;
        }

        if let Some((ref acct, unfinished)) = batch.history_state {
            if unfinished {
                tx.execute(
                    "INSERT OR IGNORE INTO incomplete_history (environment, venue, account_id) VALUES (?1, ?2, ?3)",
                    params![acct.environment, acct.venue.as_str(), acct.account_id],
                )
            } else {
                tx.execute(
                    "DELETE FROM incomplete_history WHERE environment = ?1 AND venue = ?2 AND account_id = ?3",
                    params![acct.environment, acct.venue.as_str(), acct.account_id],
                )
            }
            .map_err(|e| CoreError::Storage(e.to_string()))?;
        }
        if let Some((ref acct, step)) = batch.scan_step {
            if let Some(token) = step {
                tx.execute(
                    "INSERT OR IGNORE INTO scan_progress (environment, venue, account_id, token) VALUES (?1, ?2, ?3, ?4)",
                    params![acct.environment, acct.venue.as_str(), acct.account_id, token],
                )
            } else {
                tx.execute(
                    "DELETE FROM scan_progress WHERE environment = ?1 AND venue = ?2 AND account_id = ?3",
                    params![acct.environment, acct.venue.as_str(), acct.account_id],
                )
            }
            .map_err(|e| CoreError::Storage(e.to_string()))?;
        }
        for (acct, sid) in &batch.delete_funding_settlements {
            tx.execute(
                "DELETE FROM funding_settlements
                 WHERE environment = ?1 AND venue = ?2 AND account_id = ?3 AND settlement_id = ?4",
                params![acct.environment, acct.venue.as_str(), acct.account_id, sid],
            )
            .map_err(|e| CoreError::Storage(format!("delete funding settlement: {e}")))?;
        }
        for wm in batch.watermark.into_iter().chain(batch.watermarks.iter().copied()) {
            let acct = wm.account_key();
            if let Some(token) = &wm.cursor {
                tx.execute(
                    "INSERT OR IGNORE INTO cursor_history (environment, venue, account_id, token) VALUES (?1, ?2, ?3, ?4)",
                    params![acct.environment, acct.venue.as_str(), acct.account_id, token],
                )
                .map_err(|e| CoreError::Storage(e.to_string()))?;
            }
            tx.execute(
                "INSERT INTO watermarks (environment, venue, account_id, cursor, last_settle_ts_ms, updated_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT(environment, venue, account_id) DO UPDATE SET
                   cursor = excluded.cursor,
                   last_settle_ts_ms = excluded.last_settle_ts_ms,
                   updated_ms = excluded.updated_ms",
                params![
                    acct.environment,
                    acct.venue.as_str(),
                    acct.account_id,
                    wm.cursor.as_deref(),
                    wm.last_settle_ts_ms,
                    wm.updated_ms
                ],
            )
            .map_err(|e| CoreError::Storage(format!("upsert watermark: {e}")))?;
        }

        if let Some(fwm) = batch.funding_watermark {
            let acct = fwm.account_key();
            tx.execute(
                "INSERT INTO funding_watermarks (environment, venue, account_id, cursor, last_settle_ts_ms, updated_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT(environment, venue, account_id) DO UPDATE SET
                   cursor = excluded.cursor,
                   last_settle_ts_ms = excluded.last_settle_ts_ms,
                   updated_ms = excluded.updated_ms",
                params![
                    acct.environment,
                    acct.venue.as_str(),
                    acct.account_id,
                    fwm.cursor.as_deref(),
                    fwm.last_settle_ts_ms,
                    fwm.updated_ms
                ],
            )
            .map_err(|e| CoreError::Storage(format!("upsert funding_watermark: {e}")))?;
        }

        if let Some((ref acct, step)) = batch.funding_scan_step {
            if let Some(prog) = step {
                tx.execute(
                    "INSERT INTO funding_scan_progress (environment, venue, account_id, resume_cursor, since_ms, pending_max_settle_ts_ms, updated_ms)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                     ON CONFLICT(environment, venue, account_id) DO UPDATE SET
                       resume_cursor = excluded.resume_cursor,
                       since_ms = excluded.since_ms,
                       pending_max_settle_ts_ms = excluded.pending_max_settle_ts_ms,
                       updated_ms = excluded.updated_ms",
                    params![
                        acct.environment,
                        acct.venue.as_str(),
                        acct.account_id,
                        prog.resume_cursor,
                        prog.since_ms,
                        prog.pending_max_settle_ts_ms,
                        prog.updated_ms,
                    ],
                )
                .map_err(|e| CoreError::Storage(format!("upsert funding_scan_progress: {e}")))?;
            } else {
                tx.execute(
                    "DELETE FROM funding_scan_progress WHERE environment = ?1 AND venue = ?2 AND account_id = ?3",
                    params![acct.environment, acct.venue.as_str(), acct.account_id],
                )
                .map_err(|e| CoreError::Storage(format!("delete funding_scan_progress: {e}")))?;
            }
        }

        if let Some(sl) = batch.stop_loss {
            let json = serde_json::to_string(sl)
                .map_err(|e| CoreError::Storage(format!("serialize stop_loss: {e}")))?;
            tx.execute(
                "INSERT INTO stop_loss_state (id, json) VALUES (1, ?1)
                 ON CONFLICT(id) DO UPDATE SET json = excluded.json",
                params![json],
            )
            .map_err(|e| CoreError::Storage(format!("upsert stop_loss: {e}")))?;
        }

        for (evt_type, detail, ts) in &batch.risk_events {
            tx.execute(
                "INSERT INTO risk_events (event_type, detail, ts_ms) VALUES (?1, ?2, ?3)",
                params![evt_type, detail, ts],
            )
            .map_err(|e| CoreError::Storage(format!("insert risk_event: {e}")))?;
        }

        tx.commit()
            .map_err(|e| CoreError::Storage(format!("commit tx: {e}")))?;
        Ok(())
    }

    pub fn history_incomplete_for_account(&self, acct: &AccountKey) -> Result<bool, CoreError> {
        self.conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM incomplete_history WHERE environment = ?1 AND venue = ?2 AND account_id = ?3)",
                params![acct.environment, acct.venue.as_str(), acct.account_id],
                |row| row.get(0),
            )
            .map_err(|e| CoreError::Storage(e.to_string()))
    }

    pub fn history_incomplete(&self, v: Venue) -> Result<bool, CoreError> {
        self.conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM incomplete_history WHERE venue = ?1)",
                params![v.as_str()],
                |row| row.get(0),
            )
            .map_err(|e| CoreError::Storage(e.to_string()))
    }

    pub fn scan_cursor_for_account(&self, acct: &AccountKey) -> Result<Option<String>, CoreError> {
        self.conn
            .query_row(
                "SELECT (SELECT token FROM scan_progress WHERE environment = ?1 AND venue = ?2 AND account_id = ?3 ORDER BY rowid DESC LIMIT 1)",
                params![acct.environment, acct.venue.as_str(), acct.account_id],
                |row| row.get(0),
            )
            .map_err(|e| CoreError::Storage(e.to_string()))
    }

    pub fn scan_cursor(&self, v: Venue) -> Result<Option<String>, CoreError> {
        if let Some(tok) = self.scan_cursor_for_account(&AccountKey::legacy_default(v))? {
            return Ok(Some(tok));
        }
        self.conn
            .query_row(
                "SELECT (SELECT token FROM scan_progress WHERE venue = ?1 ORDER BY rowid DESC LIMIT 1)",
                params![v.as_str()],
                |row| row.get(0),
            )
            .map_err(|e| CoreError::Storage(e.to_string()))
    }

    pub fn funding_scan_progress_for_account(
        &self,
        acct: &AccountKey,
    ) -> Result<Option<FundingScanProgress>, CoreError> {
        self.conn
            .query_row(
                "SELECT resume_cursor, since_ms, pending_max_settle_ts_ms, updated_ms
                 FROM funding_scan_progress WHERE environment = ?1 AND venue = ?2 AND account_id = ?3",
                params![acct.environment, acct.venue.as_str(), acct.account_id],
                |row| {
                    Ok(FundingScanProgress {
                        environment: acct.environment.clone(),
                        venue: acct.venue,
                        account_id: acct.account_id.clone(),
                        resume_cursor: row.get(0)?,
                        since_ms: row.get(1)?,
                        pending_max_settle_ts_ms: row.get(2)?,
                        updated_ms: row.get(3)?,
                    })
                },
            )
            .optional()
            .map_err(|e| CoreError::Storage(format!("query funding_scan_progress: {e}")))
    }

    pub fn funding_scan_progress(
        &self,
        v: Venue,
    ) -> Result<Option<FundingScanProgress>, CoreError> {
        if let Some(p) = self.funding_scan_progress_for_account(&AccountKey::legacy_default(v))? {
            return Ok(Some(p));
        }
        self.conn
            .query_row(
                "SELECT environment, account_id, resume_cursor, since_ms, pending_max_settle_ts_ms, updated_ms
                 FROM funding_scan_progress WHERE venue = ?1 ORDER BY updated_ms DESC LIMIT 1",
                params![v.as_str()],
                |row| {
                    Ok(FundingScanProgress {
                        environment: row.get(0)?,
                        venue: v,
                        account_id: row.get(1)?,
                        resume_cursor: row.get(2)?,
                        since_ms: row.get(3)?,
                        pending_max_settle_ts_ms: row.get(4)?,
                        updated_ms: row.get(5)?,
                    })
                },
            )
            .optional()
            .map_err(|e| CoreError::Storage(format!("query funding_scan_progress: {e}")))
    }

    pub(crate) fn scanned_for_account(
        &self,
        acct: &AccountKey,
        t: &str,
    ) -> Result<bool, CoreError> {
        self.conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM scan_progress WHERE environment = ?1 AND venue = ?2 AND account_id = ?3 AND token = ?4)",
                params![acct.environment, acct.venue.as_str(), acct.account_id, t],
                |row| row.get(0),
            )
            .map_err(|e| CoreError::Storage(e.to_string()))
    }

    pub(crate) fn seen_cursor_for_account(
        &self,
        acct: &AccountKey,
        token: &str,
    ) -> Result<bool, CoreError> {
        self.conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM cursor_history WHERE environment = ?1 AND venue = ?2 AND account_id = ?3 AND token = ?4)",
                params![acct.environment, acct.venue.as_str(), acct.account_id, token],
                |r| r.get(0),
            )
            .map_err(|e| CoreError::Storage(e.to_string()))
    }

    pub fn load_all(&self) -> Result<RecoveredStorageState, CoreError> {
        let mut out = RecoveredStorageState::default();

        {
            let mut stmt = self
                .conn
                .prepare("SELECT json FROM positions ORDER BY pair_id ASC")
                .map_err(|e| CoreError::Storage(format!("prepare positions: {e}")))?;
            let rows = stmt
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(|e| CoreError::Storage(format!("query positions: {e}")))?;
            for r in rows {
                let raw = r.map_err(|e| CoreError::Storage(format!("row position: {e}")))?;
                let pos: PairPosition = serde_json::from_str(&raw)
                    .map_err(|e| CoreError::Storage(format!("parse position: {e}")))?;
                out.positions.push(pos);
            }
        }

        {
            let mut stmt = self
                .conn
                .prepare("SELECT json FROM orders ORDER BY created_ms ASC, client_order_id ASC")
                .map_err(|e| CoreError::Storage(format!("prepare orders: {e}")))?;
            let rows = stmt
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(|e| CoreError::Storage(format!("query orders: {e}")))?;
            for r in rows {
                let raw = r.map_err(|e| CoreError::Storage(format!("row order: {e}")))?;
                let mut ord: TrackedOrder = serde_json::from_str(&raw)
                    .map_err(|e| CoreError::Storage(format!("parse order: {e}")))?;
                ord.normalize_ids()?;
                out.orders.push(ord);
            }
        }

        {
            let mut stmt = self
                .conn
                .prepare("SELECT json FROM intents ORDER BY created_ms ASC, intent_id ASC")
                .map_err(|e| CoreError::Storage(format!("prepare intents: {e}")))?;
            let rows = stmt
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(|e| CoreError::Storage(format!("query intents: {e}")))?;
            for r in rows {
                let raw = r.map_err(|e| CoreError::Storage(format!("row intent: {e}")))?;
                let intent: PersistedIntent = serde_json::from_str(&raw)
                    .map_err(|e| CoreError::Storage(format!("parse intent: {e}")))?;
                out.intents.push(intent);
            }
        }

        {
            let mut stmt = self
                .conn
                .prepare("SELECT lock_key, reason FROM reconcile_locks ORDER BY lock_key ASC")
                .map_err(|e| CoreError::Storage(format!("prepare locks: {e}")))?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })
                .map_err(|e| CoreError::Storage(format!("query locks: {e}")))?;
            for r in rows {
                out.reconcile_locks
                    .push(r.map_err(|e| CoreError::Storage(format!("row lock: {e}")))?);
            }
        }

        {
            let mut stmt = self
                .conn
                .prepare(
                    "SELECT environment, account_id, json FROM fills
                     ORDER BY environment ASC, venue ASC, account_id ASC, settle_ts_ms ASC, fill_id ASC",
                )
                .map_err(|e| CoreError::Storage(format!("prepare fills: {e}")))?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                })
                .map_err(|e| CoreError::Storage(format!("query fills: {e}")))?;
            for r in rows {
                let (env, acct, raw) = r.map_err(|e| CoreError::Storage(format!("row fill: {e}")))?;
                let mut fill: FillRecord = serde_json::from_str(&raw)
                    .map_err(|e| CoreError::Storage(format!("parse fill: {e}")))?;
                fill.environment = env;
                fill.account_id = acct;
                fill.normalize_ids();
                out.fills.push(fill);
            }
        }

        {
            let mut stmt = self
                .conn
                .prepare(
                    "SELECT environment, venue, account_id, fill_id, strategy_instance_id, pair_id, leg_id, currency
                     FROM fill_attributions
                     ORDER BY environment ASC, venue ASC, account_id ASC, fill_id ASC",
                )
                .map_err(|e| CoreError::Storage(format!("prepare fill_attributions: {e}")))?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, String>(4)?,
                        row.get::<_, String>(5)?,
                        row.get::<_, String>(6)?,
                        row.get::<_, String>(7)?,
                    ))
                })
                .map_err(|e| CoreError::Storage(format!("query fill_attributions: {e}")))?;
            for r in rows {
                let (env, v_str, acct_id, fill_id, strat, pair_id, leg_id, currency) =
                    r.map_err(|e| CoreError::Storage(format!("row fill_attribution: {e}")))?;
                if let Some(venue) = Venue::from_str_opt(&v_str) {
                    out.fill_attributions.push((
                        AccountKey::normalized(&env, venue, &acct_id),
                        fill_id,
                        FillAttribution {
                            strategy_instance_id: strat,
                            pair_id,
                            leg_id,
                            currency,
                        },
                    ));
                }
            }
        }

        {
            let mut stmt = self
                .conn
                .prepare(
                    "SELECT environment, account_id, json FROM funding_settlements
                     ORDER BY environment ASC, venue ASC, account_id ASC, settlement_id ASC",
                )
                .map_err(|e| CoreError::Storage(format!("prepare funding: {e}")))?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                })
                .map_err(|e| CoreError::Storage(format!("query funding: {e}")))?;
            for r in rows {
                let (env, acct, raw) =
                    r.map_err(|e| CoreError::Storage(format!("row funding: {e}")))?;
                let mut fs: FundingSettlement = serde_json::from_str(&raw)
                    .map_err(|e| CoreError::Storage(format!("parse funding: {e}")))?;
                fs.environment = env;
                fs.account_id = acct;
                fs.normalize_ids();
                out.funding_settlements.push(fs);
            }
        }

        {
            let mut stmt = self
                .conn
                .prepare(
                    "SELECT json FROM funding_allocations
                     ORDER BY environment ASC, venue ASC, account_id ASC, settle_ts_ms ASC, settlement_id ASC",
                )
                .map_err(|e| CoreError::Storage(format!("prepare funding_allocations: {e}")))?;
            let rows = stmt
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(|e| CoreError::Storage(format!("query funding_allocations: {e}")))?;
            for r in rows {
                let raw = r.map_err(|e| CoreError::Storage(format!("row funding_allocation: {e}")))?;
                let alloc: FundingAllocationRecord = serde_json::from_str(&raw)
                    .map_err(|e| CoreError::Storage(format!("parse funding_allocation: {e}")))?;
                out.funding_allocations.push(alloc);
            }
        }

        {
            let mut stmt = self
                .conn
                .prepare(
                    "SELECT json FROM funding_allocation_revisions
                     ORDER BY environment ASC, venue ASC, account_id ASC, settlement_id ASC, revision ASC",
                )
                .map_err(|e| CoreError::Storage(format!("prepare funding_allocation_revisions: {e}")))?;
            let rows = stmt
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(|e| CoreError::Storage(format!("query funding_allocation_revisions: {e}")))?;
            for r in rows {
                let raw = r.map_err(|e| CoreError::Storage(format!("row funding_allocation_revision: {e}")))?;
                let rev: FundingAllocationRevision = serde_json::from_str(&raw)
                    .map_err(|e| CoreError::Storage(format!("parse funding_allocation_revision: {e}")))?;
                out.funding_allocation_revisions.push(rev);
            }
        }

        {
            let mut stmt = self
                .conn
                .prepare(
                    "SELECT environment, venue, account_id, symbol, min_affected_ts_ms, reason, created_ms
                     FROM pending_funding_reallocations
                     ORDER BY min_affected_ts_ms ASC, environment ASC, venue ASC, account_id ASC, symbol ASC",
                )
                .map_err(|e| CoreError::Storage(format!("prepare pending_funding_reallocations: {e}")))?;
            let rows = stmt
                .query_map([], |row| {
                    let v_str: String = row.get(1)?;
                    Ok(PendingFundingReallocation {
                        environment: row.get(0)?,
                        venue: Venue::from_str_opt(&v_str).unwrap_or(Venue::Bulk),
                        account_id: row.get(2)?,
                        symbol: row.get(3)?,
                        min_affected_ts_ms: row.get(4)?,
                        reason: row.get(5)?,
                        created_ms: row.get(6)?,
                    })
                })
                .map_err(|e| CoreError::Storage(format!("query pending_funding_reallocations: {e}")))?;
            for r in rows {
                out.pending_funding_reallocations.push(
                    r.map_err(|e| CoreError::Storage(format!("row pending_funding_reallocation: {e}")))?,
                );
            }
        }

        {
            let mut stmt = self
                .conn
                .prepare(
                    "SELECT json FROM account_cashflows
                     ORDER BY environment ASC, venue ASC, account_id ASC, ts_ms ASC, event_id ASC",
                )
                .map_err(|e| CoreError::Storage(format!("prepare account_cashflows: {e}")))?;
            let rows = stmt
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(|e| CoreError::Storage(format!("query account_cashflows: {e}")))?;
            for r in rows {
                let raw = r.map_err(|e| CoreError::Storage(format!("row account_cashflow: {e}")))?;
                let mut cf: AccountCashflowEvent = serde_json::from_str(&raw)
                    .map_err(|e| CoreError::Storage(format!("parse account_cashflow: {e}")))?;
                cf.normalize_ids();
                out.account_cashflows.push(cf);
            }
        }

        {
            let mut stmt = self
                .conn
                .prepare(
                    "SELECT json FROM account_ledger_entries
                     ORDER BY environment ASC, venue ASC, account_id ASC, event_ts_ms ASC, entry_id ASC",
                )
                .map_err(|e| CoreError::Storage(format!("prepare account_ledger_entries: {e}")))?;
            let rows = stmt
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(|e| CoreError::Storage(format!("query account_ledger_entries: {e}")))?;
            for r in rows {
                let raw = r.map_err(|e| CoreError::Storage(format!("row account_ledger_entry: {e}")))?;
                let entry: AccountLedgerEntry = serde_json::from_str(&raw)
                    .map_err(|e| CoreError::Storage(format!("parse account_ledger_entry: {e}")))?;
                out.account_ledger_entries.push(entry);
            }
        }

        {
            let mut stmt = self
                .conn
                .prepare(
                    "SELECT json FROM strategy_subledger_entries
                     ORDER BY environment ASC, venue ASC, account_id ASC, event_ts_ms ASC, entry_id ASC",
                )
                .map_err(|e| CoreError::Storage(format!("prepare strategy_subledger_entries: {e}")))?;
            let rows = stmt
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(|e| CoreError::Storage(format!("query strategy_subledger_entries: {e}")))?;
            for r in rows {
                let raw = r.map_err(|e| CoreError::Storage(format!("row strategy_subledger_entry: {e}")))?;
                let entry: StrategySubLedgerEntry = serde_json::from_str(&raw)
                    .map_err(|e| CoreError::Storage(format!("parse strategy_subledger_entry: {e}")))?;
                out.strategy_subledger_entries.push(entry);
            }
        }

        {
            let mut stmt = self
                .conn
                .prepare(
                    "SELECT json FROM account_balance_baselines
                     ORDER BY environment ASC, venue ASC, account_id ASC, currency ASC",
                )
                .map_err(|e| CoreError::Storage(format!("prepare account_balance_baselines: {e}")))?;
            let rows = stmt
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(|e| CoreError::Storage(format!("query account_balance_baselines: {e}")))?;
            for r in rows {
                let raw = r
                    .map_err(|e| CoreError::Storage(format!("row account_balance_baseline: {e}")))?;
                let bl: AccountBalanceBaseline = serde_json::from_str(&raw).map_err(|e| {
                    CoreError::Storage(format!("parse account_balance_baseline: {e}"))
                })?;
                out.account_balance_baselines.push(bl);
            }
        }

        if table_exists(&self.conn, "operator_control_requests")? {
            let mut stmt = self
                .conn
                .prepare(
                    "SELECT json FROM operator_control_requests
                     ORDER BY accepted_ms ASC, request_id ASC",
                )
                .map_err(|e| CoreError::Storage(format!("prepare operator_control_requests: {e}")))?;
            let rows = stmt
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(|e| CoreError::Storage(format!("query operator_control_requests: {e}")))?;
            for r in rows {
                let raw = r
                    .map_err(|e| CoreError::Storage(format!("row operator_control_request: {e}")))?;
                let rec: OperatorControlReceipt = serde_json::from_str(&raw).map_err(|e| {
                    CoreError::Storage(format!("parse operator_control_request: {e}"))
                })?;
                out.operator_control_receipts.push(rec);
            }
        }

        if table_exists(&self.conn, "operator_control_state")? {
            let raw: Option<String> = self
                .conn
                .query_row(
                    "SELECT json FROM operator_control_state WHERE id = 1",
                    [],
                    |row| row.get(0),
                )
                .optional()
                .map_err(|e| CoreError::Storage(format!("query operator_control_state: {e}")))?;
            if let Some(json) = raw {
                let st: OperatorControlState = serde_json::from_str(&json).map_err(|e| {
                    CoreError::Storage(format!("parse operator_control_state: {e}"))
                })?;
                out.operator_control_state = Some(st);
            }
        }

        {
            let mut stmt = self
                .conn
                .prepare(
                    "SELECT json FROM account_reconcile_reports
                     ORDER BY environment ASC, venue ASC, account_id ASC",
                )
                .map_err(|e| CoreError::Storage(format!("prepare account_reconcile_reports: {e}")))?;
            let rows = stmt
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(|e| CoreError::Storage(format!("query account_reconcile_reports: {e}")))?;
            for r in rows {
                let raw = r.map_err(|e| CoreError::Storage(format!("row account_reconcile_report: {e}")))?;
                let rep: AccountReconcileReport = serde_json::from_str(&raw)
                    .map_err(|e| CoreError::Storage(format!("parse account_reconcile_report: {e}")))?;
                out.account_reconcile_reports.push(rep);
            }
        }

        {
            let mut stmt = self
                .conn
                .prepare(
                    "SELECT environment, venue, account_id, cursor, last_settle_ts_ms, updated_ms FROM watermarks",
                )
                .map_err(|e| CoreError::Storage(format!("prepare watermarks: {e}")))?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, Option<String>>(3)?,
                        row.get::<_, i64>(4)?,
                        row.get::<_, i64>(5)?,
                    ))
                })
                .map_err(|e| CoreError::Storage(format!("query watermarks: {e}")))?;
            for r in rows {
                let (environment, v_str, account_id, cursor, last_settle_ts_ms, updated_ms) =
                    r.map_err(|e| CoreError::Storage(format!("row watermark: {e}")))?;
                if let Some(venue) = Venue::from_str_opt(&v_str) {
                    out.watermarks.push(VenueWatermark {
                        environment,
                        venue,
                        account_id,
                        cursor,
                        last_settle_ts_ms,
                        updated_ms,
                    });
                }
            }
        }

        {
            let mut stmt = self
                .conn
                .prepare(
                    "SELECT environment, venue, account_id, cursor, last_settle_ts_ms, updated_ms FROM funding_watermarks",
                )
                .map_err(|e| CoreError::Storage(format!("prepare funding_watermarks: {e}")))?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, Option<String>>(3)?,
                        row.get::<_, i64>(4)?,
                        row.get::<_, i64>(5)?,
                    ))
                })
                .map_err(|e| CoreError::Storage(format!("query funding_watermarks: {e}")))?;
            for r in rows {
                let (environment, v_str, account_id, cursor, last_settle_ts_ms, updated_ms) =
                    r.map_err(|e| CoreError::Storage(format!("row funding_watermark: {e}")))?;
                if let Some(venue) = Venue::from_str_opt(&v_str) {
                    out.funding_watermarks.push(VenueWatermark {
                        environment,
                        venue,
                        account_id,
                        cursor,
                        last_settle_ts_ms,
                        updated_ms,
                    });
                }
            }
        }

        {
            let raw: Option<String> = self
                .conn
                .query_row("SELECT json FROM stop_loss_state WHERE id = 1", [], |row| {
                    row.get(0)
                })
                .optional()
                .map_err(|e| CoreError::Storage(format!("query stop_loss: {e}")))?;
            if let Some(s) = raw {
                let sl: PersistedStopLoss = serde_json::from_str(&s)
                    .map_err(|e| CoreError::Storage(format!("parse stop_loss: {e}")))?;
                out.stop_loss = Some(sl);
            }
        }

        Ok(out)
    }

    /// Query recorded risk event types (useful for audit & acceptance tests).
    pub fn risk_events(&self) -> Result<Vec<(String, String, i64)>, CoreError> {
        let mut stmt = self
            .conn
            .prepare("SELECT event_type, detail, ts_ms FROM risk_events ORDER BY seq ASC")
            .map_err(|e| CoreError::Storage(format!("prepare risk_events: {e}")))?;
        let rows = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            })
            .map_err(|e| CoreError::Storage(format!("query risk_events: {e}")))?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r.map_err(|e| CoreError::Storage(format!("row risk_event: {e}")))?);
        }
        Ok(out)
    }

    pub fn upsert_quarantined_invalid_fill_for_account(
        &mut self,
        acct: &AccountKey,
        fill_id: &str,
        reason: &str,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        let fid = fill_id.trim();
        if fid.is_empty() {
            return Ok(());
        }
        if self.fault_hook.should_fail_commit() {
            return Err(CoreError::Storage(
                "injected commit failure: upsert_quarantined_invalid_fill".into(),
            ));
        }
        self.conn
            .execute(
                "INSERT OR IGNORE INTO quarantined_invalid_fills (environment, venue, account_id, fill_id, reason, created_ms, resolved)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0)",
                params![acct.environment, acct.venue.as_str(), acct.account_id, fid, reason, now_ms],
            )
            .map_err(|e| CoreError::Storage(format!("upsert_quarantined_invalid_fill: {e}")))?;
        Ok(())
    }

    pub fn upsert_quarantined_invalid_fill(
        &mut self,
        venue: Venue,
        fill_id: &str,
        reason: &str,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        self.upsert_quarantined_invalid_fill_for_account(
            &AccountKey::legacy_default(venue),
            fill_id,
            reason,
            now_ms,
        )
    }

    pub fn is_quarantined_invalid_fill_resolved_for_account(
        &self,
        acct: &AccountKey,
        fill_id: &str,
    ) -> Result<bool, CoreError> {
        let fid = fill_id.trim();
        if fid.is_empty() {
            return Ok(false);
        }
        let resolved: Option<i64> = self
            .conn
            .query_row(
                "SELECT resolved FROM quarantined_invalid_fills
                 WHERE environment = ?1 AND venue = ?2 AND account_id = ?3 AND fill_id = ?4",
                params![acct.environment, acct.venue.as_str(), acct.account_id, fid],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| {
                CoreError::Storage(format!("is_quarantined_invalid_fill_resolved: {e}"))
            })?;
        Ok(resolved == Some(1))
    }

    pub fn is_quarantined_invalid_fill_resolved(
        &self,
        venue: Venue,
        fill_id: &str,
    ) -> Result<bool, CoreError> {
        self.is_quarantined_invalid_fill_resolved_for_account(
            &AccountKey::legacy_default(venue),
            fill_id,
        )
    }

    pub fn resolve_quarantined_invalid_fill_for_account(
        &mut self,
        acct: &AccountKey,
        fill_id: &str,
        operator_reason: &str,
        now_ms: i64,
    ) -> Result<bool, CoreError> {
        let fid = fill_id.trim();
        if fid.is_empty() {
            return Err(CoreError::InvariantViolation(
                "blank fill_id for quarantine resolution".into(),
            ));
        }
        if self.fault_hook.should_fail_commit() {
            return Err(CoreError::Storage(
                "injected commit failure: resolve_quarantined_invalid_fill".into(),
            ));
        }
        let tx = self
            .conn
            .transaction()
            .map_err(|e| CoreError::Storage(format!("begin resolve_quarantined: {e}")))?;
        tx.execute(
            "INSERT INTO quarantined_invalid_fills (environment, venue, account_id, fill_id, reason, created_ms, resolved)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, 1)
             ON CONFLICT(environment, venue, account_id, fill_id) DO UPDATE SET resolved = 1, reason = excluded.reason",
            params![
                acct.environment,
                acct.venue.as_str(),
                acct.account_id,
                fid,
                operator_reason,
                now_ms
            ],
        )
        .map_err(|e| CoreError::Storage(format!("resolve_quarantined_invalid_fill: {e}")))?;
        tx.execute(
            "INSERT INTO risk_events (event_type, detail, ts_ms) VALUES (?1, ?2, ?3)",
            params![
                "INVALID_FILL_QUARANTINE_RESOLVED",
                format!("{acct}:{fid} {operator_reason}"),
                now_ms
            ],
        )
        .map_err(|e| CoreError::Storage(format!("record quarantine resolve event: {e}")))?;
        tx.commit()
            .map_err(|e| CoreError::Storage(format!("commit resolve_quarantined: {e}")))?;
        Ok(true)
    }

    pub fn resolve_quarantined_invalid_fill(
        &mut self,
        venue: Venue,
        fill_id: &str,
        operator_reason: &str,
        now_ms: i64,
    ) -> Result<bool, CoreError> {
        self.resolve_quarantined_invalid_fill_for_account(
            &AccountKey::legacy_default(venue),
            fill_id,
            operator_reason,
            now_ms,
        )
    }

    pub fn record_risk_event(
        &mut self,
        event_type: &str,
        detail: &str,
        ts_ms: i64,
    ) -> Result<(), CoreError> {
        let mut batch = AtomicWriteBatch::default();
        batch.risk_events.push((event_type, detail, ts_ms));
        self.commit_batch(&batch)
    }

    pub fn account_cashflows(&self) -> Result<Vec<AccountCashflowEvent>, CoreError> {
        let mut stmt = self
            .conn
            .prepare("SELECT json FROM account_cashflows ORDER BY ts_ms ASC, event_id ASC")
            .map_err(|e| CoreError::Storage(format!("prepare account_cashflows: {e}")))?;
        let rows = stmt
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(|e| CoreError::Storage(format!("query account_cashflows: {e}")))?;
        let mut out = Vec::new();
        for r in rows {
            let raw = r.map_err(|e| CoreError::Storage(format!("row account_cashflow: {e}")))?;
            out.push(
                serde_json::from_str(&raw)
                    .map_err(|e| CoreError::Storage(format!("parse account_cashflow: {e}")))?,
            );
        }
        Ok(out)
    }

    pub fn account_ledger_entries(&self) -> Result<Vec<AccountLedgerEntry>, CoreError> {
        let mut stmt = self
            .conn
            .prepare("SELECT json FROM account_ledger_entries ORDER BY event_ts_ms ASC, entry_id ASC")
            .map_err(|e| CoreError::Storage(format!("prepare account_ledger_entries: {e}")))?;
        let rows = stmt
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(|e| CoreError::Storage(format!("query account_ledger_entries: {e}")))?;
        let mut out = Vec::new();
        for r in rows {
            let raw =
                r.map_err(|e| CoreError::Storage(format!("row account_ledger_entry: {e}")))?;
            out.push(
                serde_json::from_str(&raw)
                    .map_err(|e| CoreError::Storage(format!("parse account_ledger_entry: {e}")))?,
            );
        }
        Ok(out)
    }

    pub fn strategy_subledger_entries(&self) -> Result<Vec<StrategySubLedgerEntry>, CoreError> {
        let mut stmt = self
            .conn
            .prepare("SELECT json FROM strategy_subledger_entries ORDER BY event_ts_ms ASC, entry_id ASC")
            .map_err(|e| CoreError::Storage(format!("prepare strategy_subledger_entries: {e}")))?;
        let rows = stmt
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(|e| CoreError::Storage(format!("query strategy_subledger_entries: {e}")))?;
        let mut out = Vec::new();
        for r in rows {
            let raw = r
                .map_err(|e| CoreError::Storage(format!("row strategy_subledger_entry: {e}")))?;
            out.push(
                serde_json::from_str(&raw).map_err(|e| {
                    CoreError::Storage(format!("parse strategy_subledger_entry: {e}"))
                })?,
            );
        }
        Ok(out)
    }

    pub fn funding_allocations(&self) -> Result<Vec<FundingAllocationRecord>, CoreError> {
        let mut stmt = self
            .conn
            .prepare("SELECT json FROM funding_allocations ORDER BY settle_ts_ms ASC, settlement_id ASC")
            .map_err(|e| CoreError::Storage(format!("prepare funding_allocations: {e}")))?;
        let rows = stmt
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(|e| CoreError::Storage(format!("query funding_allocations: {e}")))?;
        let mut out = Vec::new();
        for r in rows {
            let raw =
                r.map_err(|e| CoreError::Storage(format!("row funding_allocation: {e}")))?;
            out.push(
                serde_json::from_str(&raw)
                    .map_err(|e| CoreError::Storage(format!("parse funding_allocation: {e}")))?,
            );
        }
        Ok(out)
    }

    pub fn account_reconcile_reports(&self) -> Result<Vec<AccountReconcileReport>, CoreError> {
        let mut stmt = self
            .conn
            .prepare("SELECT json FROM account_reconcile_reports ORDER BY environment ASC, venue ASC, account_id ASC")
            .map_err(|e| CoreError::Storage(format!("prepare account_reconcile_reports: {e}")))?;
        let rows = stmt
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(|e| CoreError::Storage(format!("query account_reconcile_reports: {e}")))?;
        let mut out = Vec::new();
        for r in rows {
            let raw =
                r.map_err(|e| CoreError::Storage(format!("row account_reconcile_report: {e}")))?;
            out.push(
                serde_json::from_str(&raw).map_err(|e| {
                    CoreError::Storage(format!("parse account_reconcile_report: {e}"))
                })?,
            );
        }
        Ok(out)
    }

    pub fn funding_allocation_revisions(&self) -> Result<Vec<FundingAllocationRevision>, CoreError> {
        let mut stmt = self
            .conn
            .prepare("SELECT json FROM funding_allocation_revisions ORDER BY settlement_id ASC, revision ASC")
            .map_err(|e| CoreError::Storage(format!("prepare funding_allocation_revisions: {e}")))?;
        let rows = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(|e| CoreError::Storage(format!("query funding_allocation_revisions: {e}")))?;
        let mut out = Vec::new();
        for r in rows {
            let raw = r
                .map_err(|e| CoreError::Storage(format!("row funding_allocation_revision: {e}")))?;
            out.push(
                serde_json::from_str(&raw).map_err(|e| {
                    CoreError::Storage(format!("parse funding_allocation_revision: {e}"))
                })?,
            );
        }
        Ok(out)
    }

    pub fn pending_funding_reallocations(&self) -> Result<Vec<PendingFundingReallocation>, CoreError> {
        let mut stmt = self
            .conn
            .prepare(
                "SELECT environment, venue, account_id, symbol, min_affected_ts_ms, reason, created_ms
                 FROM pending_funding_reallocations
                 ORDER BY min_affected_ts_ms ASC, environment ASC, venue ASC, account_id ASC, symbol ASC",
            )
            .map_err(|e| CoreError::Storage(format!("prepare pending_funding_reallocations: {e}")))?;
        let rows = stmt
            .query_map([], |row| {
                let v_str: String = row.get(1)?;
                Ok(PendingFundingReallocation {
                    environment: row.get(0)?,
                    venue: Venue::from_str_opt(&v_str).unwrap_or(Venue::Bulk),
                    account_id: row.get(2)?,
                    symbol: row.get(3)?,
                    min_affected_ts_ms: row.get(4)?,
                    reason: row.get(5)?,
                    created_ms: row.get(6)?,
                })
            })
            .map_err(|e| CoreError::Storage(format!("query pending_funding_reallocations: {e}")))?;
        let mut out = Vec::new();
        for r in rows {
            out.push(
                r.map_err(|e| CoreError::Storage(format!("row pending_funding_reallocation: {e}")))?,
            );
        }
        Ok(out)
    }

    pub fn account_balance_baselines(&self) -> Result<Vec<AccountBalanceBaseline>, CoreError> {
        let mut stmt = self
            .conn
            .prepare(
                "SELECT json FROM account_balance_baselines
                 ORDER BY environment ASC, venue ASC, account_id ASC, currency ASC",
            )
            .map_err(|e| CoreError::Storage(format!("prepare account_balance_baselines: {e}")))?;
        let rows = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(|e| CoreError::Storage(format!("query account_balance_baselines: {e}")))?;
        let mut out = Vec::new();
        for r in rows {
            let raw =
                r.map_err(|e| CoreError::Storage(format!("row account_balance_baseline: {e}")))?;
            out.push(serde_json::from_str(&raw).map_err(|e| {
                CoreError::Storage(format!("parse account_balance_baseline: {e}"))
            })?);
        }
        Ok(out)
    }
}
