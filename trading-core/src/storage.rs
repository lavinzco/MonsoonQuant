//! Single-transaction atomic SQLite WAL persistence with fault injection support.
//!
//! All OMS, Ledger, Risk, and Watermark mutations commit atomically inside a single
//! `BEGIN IMMEDIATE ... COMMIT` transaction to guarantee deterministic crash recovery.

use crate::model::{CoreError, FillRecord, FundingSettlement, StrategyIntent, TrackedOrder, Venue};
use crate::oms::PairPosition;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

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

/// Persisted venue fill backfill watermark.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VenueWatermark {
    pub venue: Venue,
    pub cursor: Option<String>,
    pub last_settle_ts_ms: i64,
    pub updated_ms: i64,
}

/// Persisted in-progress funding backfill continuation state when pagination spans multiple
/// batches (e.g. >32 pages or transient mid-pagination failure). Cleared atomically once a full
/// sweep completes (`has_more == false`) and advances `funding_watermarks`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FundingScanProgress {
    pub venue: Venue,
    pub resume_cursor: String,
    pub since_ms: i64,
    pub pending_max_settle_ts_ms: i64,
    pub updated_ms: i64,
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
}

/// Persisted intent record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedIntent {
    pub intent_id: String,
    pub pair_id: String,
    pub intent: StrategyIntent,
    pub created_ms: i64,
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
    pub replace_raw: Vec<(Venue, &'a str)>,
    /// Atomic exact-key deletion `(venue, client_order_id)` for replacing OMS execution fills
    /// (`fill_source = 'oms_exec'`) with exact trade-reconciled fills. Never uses SQL `LIKE`!
    pub replace_order_exec_fills: Vec<(Venue, &'a str)>,
    pub funding_settlements: Vec<&'a FundingSettlement>,
    pub history_state: Option<(Venue, bool)>,
    pub scan_step: Option<(Venue, Option<&'a str>)>,
    pub watermark: Option<&'a VenueWatermark>,
    pub funding_watermark: Option<&'a VenueWatermark>,
    /// `Some((venue, Some(&progress)))` upserts continuation cursor; `Some((venue, None))` clears it.
    pub funding_scan_step: Option<(Venue, Option<&'a FundingScanProgress>)>,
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
    pub funding_settlements: Vec<FundingSettlement>,
    pub watermarks: Vec<VenueWatermark>,
    pub funding_watermarks: Vec<VenueWatermark>,
    pub stop_loss: Option<PersistedStopLoss>,
}

/// SQLite WAL storage engine.
pub struct Storage {
    conn: Connection,
    fault_hook: Arc<StorageFaultHook>,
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

    fn init(conn: Connection, fault_hook: Arc<StorageFaultHook>) -> Result<Self, CoreError> {
        conn.execute_batch(
            "
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;
            PRAGMA foreign_keys = ON;
            PRAGMA busy_timeout = 5000;

            CREATE TABLE IF NOT EXISTS incomplete_history(venue TEXT PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS scan_progress (venue TEXT NOT NULL, token TEXT NOT NULL, UNIQUE(venue,token));
            CREATE TABLE IF NOT EXISTS cursor_history (venue TEXT NOT NULL, token TEXT NOT NULL, PRIMARY KEY(venue,token));
            CREATE TABLE IF NOT EXISTS positions (
                pair_id TEXT PRIMARY KEY,
                json TEXT NOT NULL,
                updated_ms INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS orders (
                client_order_id TEXT PRIMARY KEY,
                venue TEXT NOT NULL,
                exchange_order_id TEXT,
                pair_id TEXT NOT NULL,
                is_active INTEGER NOT NULL,
                json TEXT NOT NULL,
                created_ms INTEGER NOT NULL,
                updated_ms INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_orders_active ON orders(is_active);
            CREATE INDEX IF NOT EXISTS idx_orders_venue_oid ON orders(venue, exchange_order_id);

            CREATE TABLE IF NOT EXISTS intents (
                intent_id TEXT PRIMARY KEY,
                pair_id TEXT NOT NULL,
                json TEXT NOT NULL,
                created_ms INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS reconcile_locks (
                lock_key TEXT PRIMARY KEY,
                reason TEXT NOT NULL,
                created_ms INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS fills (
                venue TEXT NOT NULL,
                fill_id TEXT NOT NULL,
                client_order_id TEXT,
                exchange_order_id TEXT,
                pair_id TEXT,
                symbol TEXT NOT NULL,
                fill_source TEXT NOT NULL DEFAULT 'raw',
                json TEXT NOT NULL,
                settle_ts_ms INTEGER NOT NULL,
                backfill_ts_ms INTEGER NOT NULL,
                PRIMARY KEY (venue, fill_id)
            );

            CREATE TABLE IF NOT EXISTS funding_settlements (
                venue TEXT NOT NULL,
                settlement_id TEXT NOT NULL,
                json TEXT NOT NULL,
                PRIMARY KEY (venue, settlement_id)
            );

            CREATE TABLE IF NOT EXISTS watermarks (
                venue TEXT PRIMARY KEY,
                cursor TEXT,
                last_settle_ts_ms INTEGER NOT NULL,
                updated_ms INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS funding_watermarks (
                venue TEXT PRIMARY KEY,
                cursor TEXT,
                last_settle_ts_ms INTEGER NOT NULL,
                updated_ms INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS funding_scan_progress (
                venue TEXT PRIMARY KEY,
                resume_cursor TEXT NOT NULL,
                since_ms INTEGER NOT NULL,
                pending_max_settle_ts_ms INTEGER NOT NULL,
                updated_ms INTEGER NOT NULL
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
                venue TEXT NOT NULL,
                fill_id TEXT NOT NULL,
                reason TEXT NOT NULL,
                created_ms INTEGER NOT NULL,
                resolved INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (venue, fill_id)
            );
            ",
        )
        .map_err(|e| CoreError::Storage(format!("init schema: {e}")))?;

        // Idempotent migration for pre-existing DBs created before `fills.fill_source` existed.
        let mut has_fill_source = false;
        {
            let mut stmt = conn
                .prepare("PRAGMA table_info(fills)")
                .map_err(|e| CoreError::Storage(format!("pragma table_info(fills): {e}")))?;
            let cols = stmt
                .query_map([], |r| r.get::<_, String>(1))
                .map_err(|e| CoreError::Storage(format!("read fills cols: {e}")))?;
            for c in cols {
                if c.map_err(|e| CoreError::Storage(e.to_string()))? == "fill_source" {
                    has_fill_source = true;
                }
            }
        }
        if !has_fill_source {
            conn.execute_batch(
                "ALTER TABLE fills ADD COLUMN fill_source TEXT NOT NULL DEFAULT 'raw';
                 UPDATE fills SET fill_source = 'oms_exec' WHERE substr(fill_id, 1, 5) = 'exec:';",
            )
            .map_err(|e| CoreError::Storage(format!("migrate fills.fill_source: {e}")))?;
        }
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_fills_venue_cid_source ON fills(venue, client_order_id, fill_source)",
            [],
        )
        .map_err(|e| CoreError::Storage(format!("create idx_fills_venue_cid_source: {e}")))?;

        Ok(Self { conn, fault_hook })
    }

    pub fn fault_hook(&self) -> Arc<StorageFaultHook> {
        Arc::clone(&self.fault_hook)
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
            tx.execute(
                "INSERT INTO positions (pair_id, json, updated_ms) VALUES (?1, ?2, ?3)
                 ON CONFLICT(pair_id) DO UPDATE SET json = excluded.json, updated_ms = excluded.updated_ms",
                params![pos.pair_id, json, pos.updated_ms],
            )
            .map_err(|e| CoreError::Storage(format!("upsert position: {e}")))?;
        }

        for original in &batch.orders {
            let mut ord = (*original).clone();
            ord.normalize_ids()?;
            let json = serde_json::to_string(&ord)
                .map_err(|e| CoreError::Storage(format!("serialize order: {e}")))?;
            let active_flag: i32 = if ord.status.is_active() { 1 } else { 0 };
            tx.execute(
                "INSERT INTO orders (client_order_id, venue, exchange_order_id, pair_id, is_active, json, created_ms, updated_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                 ON CONFLICT(client_order_id) DO UPDATE SET
                   venue = excluded.venue,
                   exchange_order_id = excluded.exchange_order_id,
                   pair_id = excluded.pair_id,
                   is_active = excluded.is_active,
                   json = excluded.json,
                   updated_ms = excluded.updated_ms",
                params![
                    ord.client_order_id,
                    ord.venue.as_str(),
                    ord.exchange_order_id.as_deref(),
                    ord.pair_id,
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
            tx.execute(
                "INSERT INTO intents (intent_id, pair_id, json, created_ms) VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(intent_id) DO UPDATE SET pair_id = excluded.pair_id, json = excluded.json, created_ms = excluded.created_ms",
                params![pi.intent_id, pi.pair_id, json, pi.created_ms],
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

        for (venue, id) in &batch.replace_raw {
            tx.execute(
                "DELETE FROM fills WHERE venue=? AND fill_id=?",
                params![venue.as_str(), id],
            )
            .map_err(|e| CoreError::Storage(e.to_string()))?;
        }
        for (venue, cid) in &batch.replace_order_exec_fills {
            tx.execute(
                "DELETE FROM fills WHERE venue = ?1 AND client_order_id = ?2 AND fill_source = 'oms_exec'",
                params![venue.as_str(), cid],
            )
            .map_err(|e| CoreError::Storage(format!("delete replaced order exec fills: {e}")))?;
        }
        for original in &batch.fills {
            let mut fill = (*original).clone();
            fill.normalize_ids();
            if fill.client_order_id.is_none()
                || fill.exchange_order_id.is_none()
                || fill.pair_id.is_none()
            {
                let prev_ids: Option<(Option<String>, Option<String>, Option<String>)> = tx
                    .query_row(
                        "SELECT client_order_id, exchange_order_id, pair_id FROM fills WHERE venue = ?1 AND fill_id = ?2",
                        params![fill.venue.as_str(), fill.fill_id],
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
                "INSERT INTO fills (venue, fill_id, client_order_id, exchange_order_id, pair_id, symbol, fill_source, json, settle_ts_ms, backfill_ts_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
                 ON CONFLICT(venue, fill_id) DO UPDATE SET
                   client_order_id = COALESCE(excluded.client_order_id, NULLIF(TRIM(fills.client_order_id), '')),
                   exchange_order_id = COALESCE(excluded.exchange_order_id, NULLIF(TRIM(fills.exchange_order_id), '')),
                   pair_id = COALESCE(excluded.pair_id, NULLIF(TRIM(fills.pair_id), '')),
                   fill_source = excluded.fill_source,
                   json = excluded.json,
                   backfill_ts_ms = excluded.backfill_ts_ms",
                params![
                    fill.venue.as_str(),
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

        for fs in &batch.funding_settlements {
            let json = serde_json::to_string(fs)
                .map_err(|e| CoreError::Storage(format!("serialize funding: {e}")))?;
            tx.execute(
                "INSERT OR IGNORE INTO funding_settlements (venue, settlement_id, json) VALUES (?1, ?2, ?3)",
                params![fs.venue.as_str(), fs.settlement_id, json],
            )
            .map_err(|e| CoreError::Storage(format!("insert funding: {e}")))?;
        }

        if let Some((v, unfinished)) = batch.history_state {
            let sql = if unfinished {
                "INSERT OR IGNORE INTO incomplete_history VALUES(?)"
            } else {
                "DELETE FROM incomplete_history WHERE venue=?"
            };
            tx.execute(sql, params![v.as_str()])
                .map_err(|e| CoreError::Storage(e.to_string()))?;
        }
        if let Some((v, step)) = batch.scan_step {
            if let Some(token) = step {
                tx.execute(
                    "INSERT OR IGNORE INTO scan_progress VALUES(?,?)",
                    params![v.as_str(), token],
                )
            } else {
                tx.execute(
                    "DELETE FROM scan_progress WHERE venue=?",
                    params![v.as_str()],
                )
            }
            .map_err(|e| CoreError::Storage(e.to_string()))?;
        }
        if let Some(wm) = batch.watermark {
            if let Some(token) = &wm.cursor {
                tx.execute(
                    "INSERT OR IGNORE INTO cursor_history VALUES(?,?)",
                    params![wm.venue.as_str(), token],
                )
                .map_err(|e| CoreError::Storage(e.to_string()))?;
            }
            tx.execute(
                "INSERT INTO watermarks (venue, cursor, last_settle_ts_ms, updated_ms) VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(venue) DO UPDATE SET
                   cursor = excluded.cursor,
                   last_settle_ts_ms = excluded.last_settle_ts_ms,
                   updated_ms = excluded.updated_ms",
                params![wm.venue.as_str(), wm.cursor.as_deref(), wm.last_settle_ts_ms, wm.updated_ms],
            )
            .map_err(|e| CoreError::Storage(format!("upsert watermark: {e}")))?;
        }

        if let Some(fwm) = batch.funding_watermark {
            tx.execute(
                "INSERT INTO funding_watermarks (venue, cursor, last_settle_ts_ms, updated_ms) VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(venue) DO UPDATE SET
                   cursor = excluded.cursor,
                   last_settle_ts_ms = excluded.last_settle_ts_ms,
                   updated_ms = excluded.updated_ms",
                params![
                    fwm.venue.as_str(),
                    fwm.cursor.as_deref(),
                    fwm.last_settle_ts_ms,
                    fwm.updated_ms
                ],
            )
            .map_err(|e| CoreError::Storage(format!("upsert funding_watermark: {e}")))?;
        }

        if let Some((v, step)) = batch.funding_scan_step {
            if let Some(prog) = step {
                tx.execute(
                    "INSERT INTO funding_scan_progress (venue, resume_cursor, since_ms, pending_max_settle_ts_ms, updated_ms)
                     VALUES (?1, ?2, ?3, ?4, ?5)
                     ON CONFLICT(venue) DO UPDATE SET
                       resume_cursor = excluded.resume_cursor,
                       since_ms = excluded.since_ms,
                       pending_max_settle_ts_ms = excluded.pending_max_settle_ts_ms,
                       updated_ms = excluded.updated_ms",
                    params![
                        v.as_str(),
                        prog.resume_cursor,
                        prog.since_ms,
                        prog.pending_max_settle_ts_ms,
                        prog.updated_ms,
                    ],
                )
                .map_err(|e| CoreError::Storage(format!("upsert funding_scan_progress: {e}")))?;
            } else {
                tx.execute(
                    "DELETE FROM funding_scan_progress WHERE venue = ?1",
                    params![v.as_str()],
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

    pub fn history_incomplete(&self, v: Venue) -> Result<bool, CoreError> {
        self.conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM incomplete_history WHERE venue=?)",
                params![v.as_str()],
                |row| row.get(0),
            )
            .map_err(|e| CoreError::Storage(e.to_string()))
    }
    pub fn scan_cursor(&self, v: Venue) -> Result<Option<String>, CoreError> {
        self.conn.query_row("SELECT (SELECT token FROM scan_progress WHERE venue=? ORDER BY rowid DESC LIMIT 1)",params![v.as_str()],|row|row.get(0)).map_err(|e|CoreError::Storage(e.to_string()))
    }
    pub fn funding_scan_progress(
        &self,
        v: Venue,
    ) -> Result<Option<FundingScanProgress>, CoreError> {
        self.conn
            .query_row(
                "SELECT resume_cursor, since_ms, pending_max_settle_ts_ms, updated_ms
                 FROM funding_scan_progress WHERE venue = ?1",
                params![v.as_str()],
                |row| {
                    Ok(FundingScanProgress {
                        venue: v,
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
    pub(crate) fn scanned(&self, v: Venue, t: &str) -> Result<bool, CoreError> {
        self.conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM scan_progress WHERE venue=? AND token=?)",
                params![v.as_str(), t],
                |row| row.get(0),
            )
            .map_err(|e| CoreError::Storage(e.to_string()))
    }
    pub(crate) fn seen_cursor(&self, venue: Venue, token: &str) -> Result<bool, CoreError> {
        self.conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM cursor_history WHERE venue=? AND token=?)",
                params![venue.as_str(), token],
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
                .prepare("SELECT json FROM fills ORDER BY settle_ts_ms ASC, fill_id ASC")
                .map_err(|e| CoreError::Storage(format!("prepare fills: {e}")))?;
            let rows = stmt
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(|e| CoreError::Storage(format!("query fills: {e}")))?;
            for r in rows {
                let raw = r.map_err(|e| CoreError::Storage(format!("row fill: {e}")))?;
                let mut fill: FillRecord = serde_json::from_str(&raw)
                    .map_err(|e| CoreError::Storage(format!("parse fill: {e}")))?;
                fill.normalize_ids();
                out.fills.push(fill);
            }
        }

        {
            let mut stmt = self
                .conn
                .prepare("SELECT json FROM funding_settlements ORDER BY settlement_id ASC")
                .map_err(|e| CoreError::Storage(format!("prepare funding: {e}")))?;
            let rows = stmt
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(|e| CoreError::Storage(format!("query funding: {e}")))?;
            for r in rows {
                let raw = r.map_err(|e| CoreError::Storage(format!("row funding: {e}")))?;
                let fs: FundingSettlement = serde_json::from_str(&raw)
                    .map_err(|e| CoreError::Storage(format!("parse funding: {e}")))?;
                out.funding_settlements.push(fs);
            }
        }

        {
            let mut stmt = self
                .conn
                .prepare("SELECT venue, cursor, last_settle_ts_ms, updated_ms FROM watermarks")
                .map_err(|e| CoreError::Storage(format!("prepare watermarks: {e}")))?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, Option<String>>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, i64>(3)?,
                    ))
                })
                .map_err(|e| CoreError::Storage(format!("query watermarks: {e}")))?;
            for r in rows {
                let (v_str, cursor, last_settle_ts_ms, updated_ms) =
                    r.map_err(|e| CoreError::Storage(format!("row watermark: {e}")))?;
                if let Some(venue) = Venue::from_str_opt(&v_str) {
                    out.watermarks.push(VenueWatermark {
                        venue,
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
                .prepare("SELECT venue, cursor, last_settle_ts_ms, updated_ms FROM funding_watermarks")
                .map_err(|e| CoreError::Storage(format!("prepare funding_watermarks: {e}")))?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, Option<String>>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, i64>(3)?,
                    ))
                })
                .map_err(|e| CoreError::Storage(format!("query funding_watermarks: {e}")))?;
            for r in rows {
                let (v_str, cursor, last_settle_ts_ms, updated_ms) =
                    r.map_err(|e| CoreError::Storage(format!("row funding_watermark: {e}")))?;
                if let Some(venue) = Venue::from_str_opt(&v_str) {
                    out.funding_watermarks.push(VenueWatermark {
                        venue,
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

    pub fn upsert_quarantined_invalid_fill(
        &mut self,
        venue: Venue,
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
                "INSERT OR IGNORE INTO quarantined_invalid_fills (venue, fill_id, reason, created_ms, resolved)
                 VALUES (?1, ?2, ?3, ?4, 0)",
                params![venue.as_str(), fid, reason, now_ms],
            )
            .map_err(|e| CoreError::Storage(format!("upsert_quarantined_invalid_fill: {e}")))?;
        Ok(())
    }

    pub fn is_quarantined_invalid_fill_resolved(
        &self,
        venue: Venue,
        fill_id: &str,
    ) -> Result<bool, CoreError> {
        let fid = fill_id.trim();
        if fid.is_empty() {
            return Ok(false);
        }
        let resolved: Option<i64> = self
            .conn
            .query_row(
                "SELECT resolved FROM quarantined_invalid_fills WHERE venue = ?1 AND fill_id = ?2",
                params![venue.as_str(), fid],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| {
                CoreError::Storage(format!("is_quarantined_invalid_fill_resolved: {e}"))
            })?;
        Ok(resolved == Some(1))
    }

    pub fn resolve_quarantined_invalid_fill(
        &mut self,
        venue: Venue,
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
            "INSERT INTO quarantined_invalid_fills (venue, fill_id, reason, created_ms, resolved)
             VALUES (?1, ?2, ?3, ?4, 1)
             ON CONFLICT(venue, fill_id) DO UPDATE SET resolved = 1, reason = excluded.reason",
            params![venue.as_str(), fid, operator_reason, now_ms],
        )
        .map_err(|e| CoreError::Storage(format!("resolve_quarantined_invalid_fill: {e}")))?;
        tx.execute(
            "INSERT INTO risk_events (event_type, detail, ts_ms) VALUES (?1, ?2, ?3)",
            params![
                "INVALID_FILL_QUARANTINE_RESOLVED",
                format!("{venue}:{fid} {operator_reason}"),
                now_ms
            ],
        )
        .map_err(|e| CoreError::Storage(format!("record quarantine resolve event: {e}")))?;
        tx.commit()
            .map_err(|e| CoreError::Storage(format!("commit resolve_quarantined: {e}")))?;
        Ok(true)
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
}
