use crate::types::{
    ExecutionFill, FeeStatus, FundingSettlement, OrderAck, OrderRequest, PairPosition, Side,
    TrackedOrder, Venue,
};
use anyhow::{bail, Context, Result};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::json;
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::Path;

/// Outcome of idempotent execution-fill upsert in SQLite (`execution_fills`).
#[derive(Debug, Clone, PartialEq)]
pub enum ExecutionFillUpsertOutcome {
    Inserted,
    FeeUpgraded { fee_delta_usd: f64 },
    DuplicateUnchanged,
    Conflict { reason: String },
}

/// Summary of an existing strategy order looked up by `(venue, exchange_order_id)`.
#[derive(Debug, Clone)]
pub struct OrderFeeRecord {
    pub client_order_id: String,
    pub pair_id: Option<String>,
    pub status: String,
    #[allow(dead_code)]
    pub qty: f64,
    pub filled_qty: f64,
    pub fee_usd: f64,
    pub fee_status: FeeStatus,
}

/// Aggregate of persisted `execution_fills` for a single `(venue, order_id)`.
#[derive(Debug, Clone, Default)]
pub struct OrderFillFeeAggregate {
    pub fill_count: usize,
    pub total_qty: f64,
    pub reported_fee_usd: f64,
    pub missing_fee_fills: usize,
    pub reported_fee_fills: usize,
}

fn fee_status_to_str(status: FeeStatus) -> &'static str {
    match status {
        FeeStatus::Missing => "missing",
        FeeStatus::ConfirmedZero => "confirmed_zero",
        FeeStatus::Reported => "reported",
    }
}

fn fee_status_from_str(s: &str) -> FeeStatus {
    match s {
        "confirmed_zero" => FeeStatus::ConfirmedZero,
        "reported" => FeeStatus::Reported,
        _ => FeeStatus::Missing,
    }
}

fn table_has_column(tx: &rusqlite::Transaction<'_>, table: &str, column: &str) -> Result<bool> {
    let sql = format!("PRAGMA table_info({table})");
    let mut stmt = tx.prepare(&sql)?;
    let cols = stmt
        .query_map([], |row| row.get::<_, String>(1))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(cols.iter().any(|c| c == column))
}

/// Restored state loaded from SQLite on startup (P1-4, R2-04).
#[derive(Debug, Default)]
pub struct RecoveredState {
    /// Non-flat positions persisted in `positions`.
    pub positions: HashMap<String, PairPosition>,
    /// All persisted positions indexed by `pair_id` (including Flat, for orphan order re-attachment).
    pub positions_by_id: HashMap<String, PairPosition>,
    pub realized_pnl_usd: f64,
    /// All non-terminal `tracked_orders` persisted in `tracked_orders`.
    pub active_tracked_orders: Vec<TrackedOrder>,
    /// Persisted deferred-hedge intents (`pair_id -> reason`) surviving restarts.
    pub deferred_hedges: HashMap<String, String>,
}

/// Dual persistence store: SQLite WAL for structured queries/atomic recovery + append-only JSONL ledger.
pub struct LedgerStore {
    conn: Connection,
    jsonl: File,
    jsonl_path: std::path::PathBuf,
    jsonl_bytes: u64,
    identity: String,
}

impl LedgerStore {
    /// Opens a ledger with default identity `"default"` (convenience wrapper for tests).
    #[allow(dead_code)]
    pub fn open(data_dir: &Path, sqlite_file: &str, jsonl_file: &str) -> Result<Self> {
        Self::open_with_identity(data_dir, sqlite_file, jsonl_file, "default")
    }

    /// P1-Ledger Isolation: Opens SQLite + JSONL and validates that the database's stored
    /// `ledger_identity` (`mode:env:account`) matches the current process identity.
    /// Refuses to open a Paper database in Live mode or across mismatched accounts/environments!
    pub fn open_with_identity(
        data_dir: &Path,
        sqlite_file: &str,
        jsonl_file: &str,
        identity: &str,
    ) -> Result<Self> {
        fs::create_dir_all(data_dir)
            .with_context(|| format!("create data dir {}", data_dir.display()))?;
        let db_path = data_dir.join(sqlite_file);
        let conn = Connection::open(&db_path)
            .with_context(|| format!("open sqlite {}", db_path.display()))?;
        conn.execute_batch(
            "
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;
            CREATE TABLE IF NOT EXISTS orders (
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
            CREATE TABLE IF NOT EXISTS tracked_orders (
                client_order_id TEXT PRIMARY KEY,
                pair_id TEXT NOT NULL,
                venue TEXT NOT NULL,
                status TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                updated_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS positions (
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
            CREATE TABLE IF NOT EXISTS funding_settlements (
                settlement_id TEXT PRIMARY KEY,
                pair_id TEXT NOT NULL,
                venue TEXT NOT NULL,
                symbol TEXT NOT NULL,
                amount_usd REAL NOT NULL,
                ts_ms INTEGER NOT NULL,
                recorded_ms INTEGER
            );
            CREATE TABLE IF NOT EXISTS execution_fills (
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
            CREATE TABLE IF NOT EXISTS engine_meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS risk_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts_ms INTEGER NOT NULL,
                event_type TEXT NOT NULL,
                detail TEXT NOT NULL
            );
            ",
        )?;
        // Transactional, error-checked schema migrations for existing SQLite databases.
        let mut conn = conn;
        {
            let tx = conn.transaction()?;
            if !table_has_column(&tx, "funding_settlements", "recorded_ms")? {
                tx.execute(
                    "ALTER TABLE funding_settlements ADD COLUMN recorded_ms INTEGER",
                    [],
                )
                .context("migrate funding_settlements.recorded_ms")?;
            }
            if !table_has_column(&tx, "orders", "fee_status")? {
                tx.execute(
                    "ALTER TABLE orders ADD COLUMN fee_status TEXT NOT NULL DEFAULT 'missing'",
                    [],
                )
                .context("migrate orders.fee_status")?;
                // Preserve historical non-zero recorded fees as `reported`; keep `0.0` as `missing`
                // because legacy rows did not distinguish omitted fees from confirmed zero fees.
                tx.execute(
                    "UPDATE orders SET fee_status = 'reported' WHERE fee_status = 'missing' AND ABS(fee_usd) > 1e-12",
                    [],
                )
                .context("backfill historical non-zero orders.fee_status")?;
            }
            tx.commit()?;
        }

        let existing_id: Option<String> = conn
            .query_row(
                "SELECT value FROM engine_meta WHERE key = 'ledger_identity'",
                [],
                |row| row.get(0),
            )
            .ok();
        match existing_id {
            Some(prev) if prev != identity => {
                bail!(
                    "LEDGER IDENTITY MISMATCH at {}: database belongs to `{}` but process identity is `{}` — refusing to mix Paper/Live or different accounts!",
                    db_path.display(),
                    prev,
                    identity
                );
            }
            None => {
                conn.execute(
                    "INSERT INTO engine_meta (key, value) VALUES ('ledger_identity', ?1)",
                    params![identity],
                )?;
            }
            _ => {}
        }

        let jsonl_path = data_dir.join(jsonl_file);
        let jsonl = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&jsonl_path)
            .with_context(|| format!("open jsonl {}", jsonl_path.display()))?;

        Ok(Self {
            conn,
            jsonl_bytes: jsonl.metadata()?.len(),
            jsonl_path,
            jsonl,
            identity: identity.to_string(),
        })
    }

    #[allow(dead_code)]
    pub fn identity(&self) -> &str {
        &self.identity
    }

    /// Loads persisted positions, ALL non-terminal `tracked_orders` (including orphans whose position
    /// snapshot may be Flat; R2-04), and realized PnL for restart recovery.
    pub fn load_state(&self) -> Result<RecoveredState> {
        let mut out = RecoveredState::default();

        {
            let mut stmt = self
                .conn
                .prepare("SELECT state, payload_json FROM positions")?;
            let rows = stmt.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            for r in rows {
                let (state_s, raw) = r?;
                let pos: PairPosition = serde_json::from_str(&raw)
                    .context("deserialize persisted PairPosition")?;
                out.positions_by_id.insert(pos.pair_id.clone(), pos.clone());
                if state_s != "Flat" {
                    out.positions.insert(pos.pair_key(), pos);
                }
            }
        }

        {
            let mut stmt = self.conn.prepare(
                "SELECT payload_json FROM tracked_orders WHERE status NOT IN ('Filled', 'Cancelled', 'Rejected')",
            )?;
            let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
            for r in rows {
                let raw = r?;
                let ord: TrackedOrder = serde_json::from_str(&raw)
                    .context("deserialize persisted TrackedOrder")?;
                if ord.status.is_open_or_ambiguous() {
                    out.active_tracked_orders.push(ord);
                }
            }
        }

        let realized: Option<String> = self
            .conn
            .query_row(
                "SELECT value FROM engine_meta WHERE key = 'realized_pnl_usd'",
                [],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(s) = realized {
            out.realized_pnl_usd = s.parse().unwrap_or(0.0);
        }

        let deferred_raw: Option<String> = self
            .conn
            .query_row(
                "SELECT value FROM engine_meta WHERE key = 'deferred_hedges_json'",
                [],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(raw) = deferred_raw {
            out.deferred_hedges = serde_json::from_str(&raw)
                .context("deserialize persisted deferred_hedges_json")?;
        }

        Ok(out)
    }

    /// R2-04: Atomically persists position, optional tracked order (syncing `orders` fee/qty/status),
    /// and realized PnL in a single SQLite transaction.
    #[allow(dead_code)]
    pub fn save_state_atomic(
        &mut self,
        pos: &PairPosition,
        ord: Option<&TrackedOrder>,
        realized_pnl_usd: f64,
    ) -> Result<()> {
        self.save_state_inner(pos, ord, realized_pnl_usd, None)
    }

    /// Atomically persists position, optional tracked order (syncing `orders`), realized PnL,
    /// AND the persisted `deferred_hedges` map in a single SQLite transaction so restarts never
    /// lose pending orphan-leg hedge intents.
    pub fn save_state_and_deferred_atomic(
        &mut self,
        pos: &PairPosition,
        ord: Option<&TrackedOrder>,
        realized_pnl_usd: f64,
        deferred_hedges: &HashMap<String, String>,
    ) -> Result<()> {
        self.save_state_inner(pos, ord, realized_pnl_usd, Some(deferred_hedges))
    }

    fn save_state_inner(
        &mut self,
        pos: &PairPosition,
        ord: Option<&TrackedOrder>,
        realized_pnl_usd: f64,
        deferred_hedges: Option<&HashMap<String, String>>,
    ) -> Result<()> {
        let tx = self.conn.transaction()?;
        {
            let state_str = format!("{:?}", pos.state);
            let payload = serde_json::to_string(pos)?;
            tx.execute(
                "INSERT OR REPLACE INTO positions
                 (pair_id, pair_key, symbol, long_venue, short_venue, state, long_qty, short_qty, long_entry_px, short_entry_px, accrued_funding_usd, realized_fees_usd, payload_json, updated_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
                params![
                    pos.pair_id,
                    pos.pair_key(),
                    pos.symbol,
                    pos.long_venue.as_str(),
                    pos.short_venue.as_str(),
                    state_str,
                    pos.long_qty,
                    pos.short_qty,
                    pos.long_entry_px,
                    pos.short_entry_px,
                    pos.accrued_funding_usd,
                    pos.realized_fees_usd,
                    payload,
                    pos.updated_ms,
                ],
            )?;

            if let Some(o) = ord {
                let o_status = format!("{:?}", o.status);
                let o_payload = serde_json::to_string(o)?;
                tx.execute(
                    "INSERT OR REPLACE INTO tracked_orders
                     (client_order_id, pair_id, venue, status, payload_json, updated_ms)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![
                        o.client_order_id,
                        o.pair_id,
                        o.venue.as_str(),
                        o_status,
                        o_payload,
                        o.updated_ms,
                    ],
                )?;
                // Keep `orders` table synchronized with live `TrackedOrder` fills/fees/status so
                // live polling and execution-fill backfill share one authoritative accounted baseline!
                tx.execute(
                    "UPDATE orders
                     SET exchange_order_id = CASE WHEN ?2 != '' THEN ?2 ELSE exchange_order_id END,
                         status = ?3,
                         filled_qty = MAX(filled_qty, ?4),
                         avg_fill_px = CASE WHEN ?4 > 0 THEN ?5 ELSE avg_fill_px END,
                         fee_status = CASE
                             WHEN ?7 = 'missing' AND ?4 <= filled_qty + 1e-12 AND fee_status != 'missing' THEN fee_status
                             WHEN fee_usd > ?6 + 1e-12 THEN fee_status
                             ELSE ?7
                         END,
                         fee_usd = MAX(fee_usd, ?6)
                     WHERE client_order_id = ?1",
                    params![
                        o.client_order_id,
                        o.exchange_order_id,
                        o_status,
                        o.cum_filled_qty,
                        o.avg_fill_px,
                        o.cum_fee_usd,
                        fee_status_to_str(o.fee_status),
                    ],
                )?;
            }

            tx.execute(
                "INSERT OR REPLACE INTO engine_meta (key, value) VALUES ('realized_pnl_usd', ?1)",
                params![format!("{realized_pnl_usd:.10}")],
            )?;

            if let Some(dh) = deferred_hedges {
                let dh_json = serde_json::to_string(dh)?;
                tx.execute(
                    "INSERT OR REPLACE INTO engine_meta (key, value) VALUES ('deferred_hedges_json', ?1)",
                    params![dh_json],
                )?;
            }
        }
        tx.commit()?;

        let _ = self.append_jsonl(&json!({
            "kind": "atomic_state",
            "position": pos,
            "order": ord,
            "realized_pnl_usd": realized_pnl_usd,
        }));
        Ok(())
    }

    #[allow(dead_code)]
    pub fn save_realized_pnl(&mut self, realized_pnl_usd: f64) -> Result<()> {
        self.conn.execute(
            "INSERT OR REPLACE INTO engine_meta (key, value) VALUES ('realized_pnl_usd', ?1)",
            params![format!("{realized_pnl_usd:.10}")],
        )?;
        Ok(())
    }

    pub fn record_order(&mut self, req: &OrderRequest, ack: &OrderAck) -> Result<()> {
        let status_str = format!("{:?}", ack.status);
        let type_str = format!("{:?}", req.order_type);
        let fee_status_str = match ack.fee_status {
            FeeStatus::Missing => "missing",
            FeeStatus::ConfirmedZero => "confirmed_zero",
            FeeStatus::Reported => "reported",
        };
        self.conn.execute(
            "INSERT OR REPLACE INTO orders
             (client_order_id, exchange_order_id, venue, symbol, side, order_type, price, qty, status, filled_qty, avg_fill_px, fee_usd, fee_status, reason, ts_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
            params![
                req.client_order_id,
                ack.exchange_order_id,
                req.venue.as_str(),
                req.symbol,
                req.side.to_string(),
                type_str,
                req.price,
                req.qty,
                status_str,
                ack.filled_qty,
                ack.avg_fill_px,
                ack.fee_usd,
                fee_status_str,
                ack.reason,
                ack.ts_ms,
            ],
        )?;
        self.append_jsonl(&json!({
            "kind": "order",
            "req": req,
            "ack": ack,
        }))
    }

    /// Atomically upserts an execution fill deduplicated by `(venue, fill_id)`:
    /// - Inserts new fills (storing SQL `NULL` in `fee_usd` when `fee_status == Missing`).
    /// - Upgrades an existing `Missing`-fee fill when a later backfill supplies `Reported`/`ConfirmedZero`.
    /// - Never downgrades a known fee back to `Missing` and never silently overwrites conflicting
    ///   fill attributes or non-missing fees (returns `Conflict` for alerting).
    pub fn upsert_execution_fill_atomic(
        &mut self,
        fill: &ExecutionFill,
    ) -> Result<ExecutionFillUpsertOutcome> {
        let fee_status_str = fee_status_to_str(fill.fee_status);
        let fee_opt = match fill.fee_status {
            FeeStatus::Missing => None,
            FeeStatus::ConfirmedZero => Some(0.0),
            FeeStatus::Reported => fill.fee_usd.map(f64::abs),
        };
        let tx = self.conn.transaction()?;
        let existing: Option<(String, String, String, f64, f64, Option<f64>, String, i64)> = tx
            .query_row(
                "SELECT symbol, order_id, side, qty, price, fee_usd, fee_status, executed_ts_ms
                 FROM execution_fills WHERE venue = ?1 AND fill_id = ?2",
                params![fill.venue.as_str(), fill.fill_id],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                        row.get(6)?,
                        row.get(7)?,
                    ))
                },
            )
            .optional()?;

        let outcome = match existing {
            None => {
                tx.execute(
                    "INSERT INTO execution_fills
                     (venue, fill_id, symbol, order_id, side, qty, price, fee_usd, fee_status, executed_ts_ms, backfilled_ts_ms)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                    params![
                        fill.venue.as_str(),
                        fill.fill_id,
                        fill.symbol,
                        fill.order_id,
                        fill.side.to_string(),
                        fill.qty,
                        fill.price,
                        fee_opt,
                        fee_status_str,
                        fill.executed_ts_ms,
                        fill.backfilled_ts_ms,
                    ],
                )?;
                ExecutionFillUpsertOutcome::Inserted
            }
            Some((
                ex_sym,
                ex_oid,
                ex_side,
                ex_qty,
                ex_px,
                ex_fee,
                ex_fee_st_s,
                ex_exec_ts,
            )) => {
                let side_s = fill.side.to_string();
                if ex_sym != fill.symbol
                    || !ex_side.eq_ignore_ascii_case(&side_s)
                    || (ex_qty - fill.qty).abs() > 1e-9
                    || (ex_px - fill.price).abs() > 1e-9
                {
                    ExecutionFillUpsertOutcome::Conflict {
                        reason: format!(
                            "core_mismatch existing(sym={ex_sym},side={ex_side},qty={ex_qty},px={ex_px}) vs incoming(sym={},side={side_s},qty={},px={})",
                            fill.symbol, fill.qty, fill.price
                        ),
                    }
                } else {
                    let ex_status = fee_status_from_str(&ex_fee_st_s);
                    let resolved_oid = if !ex_oid.is_empty() {
                        ex_oid
                    } else {
                        fill.order_id.clone()
                    };
                    let resolved_exec_ts = if ex_exec_ts > 0 {
                        ex_exec_ts
                    } else {
                        fill.executed_ts_ms
                    };
                    match (ex_status, fill.fee_status) {
                        (FeeStatus::Missing, FeeStatus::Reported | FeeStatus::ConfirmedZero) => {
                            let new_fee = fee_opt.unwrap_or(0.0).abs();
                            tx.execute(
                                "UPDATE execution_fills
                                 SET order_id = ?3, fee_usd = ?4, fee_status = ?5, executed_ts_ms = ?6, backfilled_ts_ms = ?7
                                 WHERE venue = ?1 AND fill_id = ?2",
                                params![
                                    fill.venue.as_str(),
                                    fill.fill_id,
                                    resolved_oid,
                                    fee_opt,
                                    fee_status_str,
                                    resolved_exec_ts,
                                    fill.backfilled_ts_ms,
                                ],
                            )?;
                            ExecutionFillUpsertOutcome::FeeUpgraded {
                                fee_delta_usd: new_fee,
                            }
                        }
                        (_, FeeStatus::Missing) => ExecutionFillUpsertOutcome::DuplicateUnchanged,
                        (a, b) => {
                            let prev_v = ex_fee.unwrap_or(0.0).abs();
                            let new_v = fee_opt.unwrap_or(0.0).abs();
                            if a == b && (prev_v - new_v).abs() <= 1e-9 {
                                ExecutionFillUpsertOutcome::DuplicateUnchanged
                            } else {
                                ExecutionFillUpsertOutcome::Conflict {
                                    reason: format!(
                                        "fee_conflict existing({a:?},{prev_v:.8}) vs incoming({b:?},{new_v:.8})"
                                    ),
                                }
                            }
                        }
                    }
                }
            }
        };
        tx.commit()?;

        match &outcome {
            ExecutionFillUpsertOutcome::Inserted => {
                let _ = self.append_jsonl(&json!({
                    "kind": "execution_fill",
                    "fill": fill,
                }));
            }
            ExecutionFillUpsertOutcome::FeeUpgraded { fee_delta_usd } => {
                let _ = self.append_jsonl(&json!({
                    "kind": "execution_fill_fee_upgraded",
                    "fill": fill,
                    "fee_delta_usd": fee_delta_usd,
                }));
            }
            ExecutionFillUpsertOutcome::DuplicateUnchanged
            | ExecutionFillUpsertOutcome::Conflict { .. } => {}
        }
        Ok(outcome)
    }

    /// Idempotently persists an execution fill deduplicated by `(venue, fill_id)`.
    /// Returns `true` when newly inserted or fee-upgraded from `Missing`, `false` on unchanged duplicate.
    #[allow(dead_code)]
    pub fn record_execution_fill(&mut self, fill: &ExecutionFill) -> Result<bool> {
        match self.upsert_execution_fill_atomic(fill)? {
            ExecutionFillUpsertOutcome::Inserted
            | ExecutionFillUpsertOutcome::FeeUpgraded { .. } => Ok(true),
            ExecutionFillUpsertOutcome::DuplicateUnchanged
            | ExecutionFillUpsertOutcome::Conflict { .. } => Ok(false),
        }
    }

    /// Looks up a strategy-owned order by `(venue, exchange_order_id)` for live fee backfill.
    /// Propagates real SQLite errors instead of swallowing them with `.ok()`.
    pub fn find_order_by_exchange_id(
        &self,
        venue: Venue,
        exchange_order_id: &str,
    ) -> Result<Option<OrderFeeRecord>> {
        if exchange_order_id.trim().is_empty() {
            return Ok(None);
        }
        let row: Option<(String, String, f64, f64, f64, String)> = self
            .conn
            .query_row(
                "SELECT client_order_id, status, qty, filled_qty, fee_usd, fee_status
                 FROM orders WHERE venue = ?1 AND exchange_order_id = ?2 LIMIT 1",
                params![venue.as_str(), exchange_order_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
            )
            .optional()
            .context("query orders by exchange_order_id")?;
        let Some((client_order_id, status, qty, filled_qty, fee_usd, fee_status_s)) = row else {
            return Ok(None);
        };
        let pair_id: Option<String> = self
            .conn
            .query_row(
                "SELECT pair_id FROM tracked_orders WHERE client_order_id = ?1 LIMIT 1",
                params![client_order_id],
                |r| r.get(0),
            )
            .optional()
            .context("query tracked_orders pair_id")?;
        Ok(Some(OrderFeeRecord {
            client_order_id,
            pair_id,
            status,
            qty,
            filled_qty,
            fee_usd,
            fee_status: fee_status_from_str(&fee_status_s),
        }))
    }

    /// Returns all `(venue, exchange_order_id)` pairs that have persisted `execution_fills`
    /// matching a strategy order in `orders` so startup recovery converges any fee backfill
    /// interrupted by a crash between fill persistence and order/PnL accounting.
    pub fn list_execution_fill_orders(&self) -> Result<Vec<(Venue, String)>> {
        let mut stmt = self.conn.prepare(
            "SELECT DISTINCT ef.venue, ef.order_id
             FROM execution_fills ef
             INNER JOIN orders o
               ON o.venue = ef.venue AND o.exchange_order_id = ef.order_id
             WHERE ef.order_id != ''
             ORDER BY ef.venue ASC, ef.order_id ASC",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        let mut out = Vec::new();
        for r in rows {
            let (v_s, oid) = r?;
            if let Some(v) = Venue::from_str_opt(&v_s) {
                out.push((v, oid));
            }
        }
        Ok(out)
    }

    pub fn load_fill_watermark_ms(&self, venue: Venue) -> Result<Option<i64>> {
        let key = format!("fill_watermark_ms:{}", venue.as_str());
        let raw: Option<String> = self
            .conn
            .query_row(
                "SELECT value FROM engine_meta WHERE key = ?1",
                params![key],
                |row| row.get(0),
            )
            .optional()?;
        Ok(raw.and_then(|s| s.parse::<i64>().ok()))
    }

    pub fn save_fill_watermark_ms(&mut self, venue: Venue, ts_ms: i64) -> Result<()> {
        let key = format!("fill_watermark_ms:{}", venue.as_str());
        let prev = self.load_fill_watermark_ms(venue)?.unwrap_or(0);
        let next = prev.max(ts_ms);
        self.conn.execute(
            "INSERT OR REPLACE INTO engine_meta (key, value) VALUES (?1, ?2)",
            params![key, next.to_string()],
        )?;
        Ok(())
    }

    /// Aggregates all deduplicated `execution_fills` stored for `(venue, order_id)`.
    pub fn aggregate_execution_fills_for_order(
        &self,
        venue: Venue,
        order_id: &str,
    ) -> Result<OrderFillFeeAggregate> {
        let mut stmt = self.conn.prepare(
            "SELECT qty, fee_usd, fee_status FROM execution_fills WHERE venue = ?1 AND order_id = ?2",
        )?;
        let rows = stmt.query_map(params![venue.as_str(), order_id], |row| {
            Ok((
                row.get::<_, f64>(0)?,
                row.get::<_, Option<f64>>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?;
        let mut agg = OrderFillFeeAggregate::default();
        for r in rows {
            let (qty, fee_opt, st_s) = r?;
            agg.fill_count += 1;
            agg.total_qty += qty;
            match (fee_status_from_str(&st_s), fee_opt) {
                (FeeStatus::Missing, _) | (_, None) => agg.missing_fee_fills += 1,
                (FeeStatus::Reported, Some(f)) => {
                    agg.reported_fee_usd += f.abs();
                    agg.reported_fee_fills += 1;
                }
                (FeeStatus::ConfirmedZero, Some(_)) => {}
            }
        }
        Ok(agg)
    }

    /// Atomically persists an order's backfilled fee into `orders`, optional `tracked_orders`,
    /// `positions`, and `engine_meta` inside a single SQLite transaction.
    pub fn apply_order_fee_backfill_atomic(
        &mut self,
        client_order_id: &str,
        new_order_fee_usd: f64,
        new_order_fee_status: FeeStatus,
        new_realized_pnl_usd: f64,
        updated_pos: Option<&PairPosition>,
        updated_tracked_order: Option<&TrackedOrder>,
    ) -> Result<()> {
        let tx = self.conn.transaction()?;
        tx.execute(
            "UPDATE orders SET fee_usd = ?2, fee_status = ?3 WHERE client_order_id = ?1",
            params![
                client_order_id,
                new_order_fee_usd,
                fee_status_to_str(new_order_fee_status),
            ],
        )?;
        if let Some(o) = updated_tracked_order {
            let o_status = format!("{:?}", o.status);
            let o_payload = serde_json::to_string(o)?;
            tx.execute(
                "INSERT OR REPLACE INTO tracked_orders
                 (client_order_id, pair_id, venue, status, payload_json, updated_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    o.client_order_id,
                    o.pair_id,
                    o.venue.as_str(),
                    o_status,
                    o_payload,
                    o.updated_ms,
                ],
            )?;
        }
        tx.execute(
            "INSERT OR REPLACE INTO engine_meta (key, value) VALUES ('realized_pnl_usd', ?1)",
            params![format!("{new_realized_pnl_usd:.10}")],
        )?;
        if let Some(pos) = updated_pos {
            let state_str = format!("{:?}", pos.state);
            let payload = serde_json::to_string(pos)?;
            tx.execute(
                "INSERT OR REPLACE INTO positions
                 (pair_id, pair_key, symbol, long_venue, short_venue, state, long_qty, short_qty, long_entry_px, short_entry_px, accrued_funding_usd, realized_fees_usd, payload_json, updated_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
                params![
                    pos.pair_id,
                    pos.pair_key(),
                    pos.symbol,
                    pos.long_venue.as_str(),
                    pos.short_venue.as_str(),
                    state_str,
                    pos.long_qty,
                    pos.short_qty,
                    pos.long_entry_px,
                    pos.short_entry_px,
                    pos.accrued_funding_usd,
                    pos.realized_fees_usd,
                    payload,
                    pos.updated_ms,
                ],
            )?;
        }
        tx.commit()?;
        let _ = self.append_jsonl(&json!({
            "kind": "order_fee_backfill",
            "client_order_id": client_order_id,
            "fee_usd": new_order_fee_usd,
            "fee_status": new_order_fee_status,
            "realized_pnl_usd": new_realized_pnl_usd,
        }));
        Ok(())
    }

    #[allow(dead_code)]
    pub fn load_execution_fills(&self, symbol: &str) -> Result<Vec<ExecutionFill>> {
        let mut stmt = self.conn.prepare(
            "SELECT venue, fill_id, symbol, order_id, side, qty, price, fee_usd, fee_status, executed_ts_ms, backfilled_ts_ms
             FROM execution_fills WHERE symbol = ?1 ORDER BY executed_ts_ms ASC, fill_id ASC",
        )?;
        let rows = stmt.query_map([symbol], |row| {
            let venue_s: String = row.get(0)?;
            let side_s: String = row.get(4)?;
            let fee_opt: Option<f64> = row.get(7)?;
            let fee_st_s: String = row.get(8)?;
            let fee_status = match fee_st_s.as_str() {
                "confirmed_zero" => FeeStatus::ConfirmedZero,
                "reported" => FeeStatus::Reported,
                _ => FeeStatus::Missing,
            };
            Ok(ExecutionFill {
                fill_id: row.get(1)?,
                venue: Venue::from_str_opt(&venue_s).unwrap_or(Venue::Bulk),
                symbol: row.get(2)?,
                order_id: row.get(3)?,
                side: if side_s.eq_ignore_ascii_case("sell") { Side::Sell } else { Side::Buy },
                qty: row.get(5)?,
                price: row.get(6)?,
                fee_usd: fee_opt,
                fee_status,
                executed_ts_ms: row.get(9)?,
                backfilled_ts_ms: row.get(10)?,
            })
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>().map_err(Into::into)
    }

    #[allow(dead_code)]
    pub fn upsert_tracked_order(&mut self, ord: &TrackedOrder) -> Result<()> {
        let status_str = format!("{:?}", ord.status);
        let payload = serde_json::to_string(ord)?;
        self.conn.execute(
            "INSERT OR REPLACE INTO tracked_orders
             (client_order_id, pair_id, venue, status, payload_json, updated_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                ord.client_order_id,
                ord.pair_id,
                ord.venue.as_str(),
                status_str,
                payload,
                ord.updated_ms,
            ],
        )?;
        self.append_jsonl(&json!({
            "kind": "tracked_order",
            "order": ord,
        }))
    }

    pub fn settlement_candidates(&self, since_ms: i64) -> Result<Vec<PairPosition>> {
        let mut stmt = self.conn.prepare(
            "SELECT payload_json FROM positions WHERE state != 'Flat' OR updated_ms >= ?1")?;
        let rows = stmt.query_map([since_ms], |r| r.get::<_, String>(0))?;
        rows.map(|row| Ok(serde_json::from_str(&row?)?)).collect()
    }

    pub fn upsert_position(&mut self, pos: &PairPosition) -> Result<()> {
        let state_str = format!("{:?}", pos.state);
        let payload = serde_json::to_string(pos)?;
        self.conn.execute(
            "INSERT OR REPLACE INTO positions
             (pair_id, pair_key, symbol, long_venue, short_venue, state, long_qty, short_qty, long_entry_px, short_entry_px, accrued_funding_usd, realized_fees_usd, payload_json, updated_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
            params![
                pos.pair_id,
                pos.pair_key(),
                pos.symbol,
                pos.long_venue.as_str(),
                pos.short_venue.as_str(),
                state_str,
                pos.long_qty,
                pos.short_qty,
                pos.long_entry_px,
                pos.short_entry_px,
                pos.accrued_funding_usd,
                pos.realized_fees_usd,
                payload,
                pos.updated_ms,
            ],
        )?;
        self.append_jsonl(&json!({
            "kind": "position",
            "position": pos,
        }))
    }

    /// Round 3 P1: Atomically inserts deduplicated funding settlement, updates `realized_pnl_usd`,
    /// and updates `positions` inside a SINGLE SQLite transaction.
    /// If any step fails, the entire transaction rolls back so replay applies cleanly exactly once!
    pub fn apply_funding_settlement_atomic(
        &mut self,
        s: &FundingSettlement,
        new_realized_pnl_usd: f64,
        updated_pos: Option<&PairPosition>,
    ) -> Result<bool> {
        let tx = self.conn.transaction()?;
        let changed = tx.execute(
            "INSERT OR IGNORE INTO funding_settlements
             (settlement_id, pair_id, venue, symbol, amount_usd, ts_ms, recorded_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                s.settlement_id,
                s.pair_id,
                s.venue.as_str(),
                s.symbol,
                s.amount_usd,
                s.ts_ms,
                s.recorded_ms,
            ],
        )?;
        if changed == 0 {
            tx.commit()?;
            return Ok(false);
        }
        tx.execute(
            "INSERT OR REPLACE INTO engine_meta (key, value) VALUES ('realized_pnl_usd', ?1)",
            params![format!("{new_realized_pnl_usd:.10}")],
        )?;
        if let Some(pos) = updated_pos {
            let state_str = format!("{:?}", pos.state);
            let payload = serde_json::to_string(pos)?;
            tx.execute(
                "INSERT OR REPLACE INTO positions
                 (pair_id, pair_key, symbol, long_venue, short_venue, state, long_qty, short_qty, long_entry_px, short_entry_px, accrued_funding_usd, realized_fees_usd, payload_json, updated_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
                params![
                    pos.pair_id,
                    pos.pair_key(),
                    pos.symbol,
                    pos.long_venue.as_str(),
                    pos.short_venue.as_str(),
                    state_str,
                    pos.long_qty,
                    pos.short_qty,
                    pos.long_entry_px,
                    pos.short_entry_px,
                    pos.accrued_funding_usd,
                    pos.realized_fees_usd,
                    payload,
                    pos.updated_ms,
                ],
            )?;
        }
        tx.commit()?;
        let _ = self.append_jsonl(&json!({
            "kind": "funding_settlement",
            "settlement": s,
            "realized_pnl_usd": new_realized_pnl_usd,
        }));
        Ok(true)
    }

    #[allow(dead_code)]
    pub fn record_funding_settlement(&mut self, s: &FundingSettlement) -> Result<bool> {
        let changed = self.conn.execute(
            "INSERT OR IGNORE INTO funding_settlements
             (settlement_id, pair_id, venue, symbol, amount_usd, ts_ms, recorded_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                s.settlement_id,
                s.pair_id,
                s.venue.as_str(),
                s.symbol,
                s.amount_usd,
                s.ts_ms,
                s.recorded_ms,
            ],
        )?;
        if changed > 0 {
            self.append_jsonl(&json!({
                "kind": "funding_settlement",
                "settlement": s,
            }))?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    pub fn record_risk_event(&mut self, ts_ms: i64, event_type: &str, detail: &str) -> Result<()> {
        self.conn.execute(
            "INSERT INTO risk_events (ts_ms, event_type, detail) VALUES (?1, ?2, ?3)",
            params![ts_ms, event_type, detail],
        )?;
        self.append_jsonl(&json!({
            "kind": "risk_event",
            "ts_ms": ts_ms,
            "event_type": event_type,
            "detail": detail,
        }))
    }

    #[cfg(test)]
    pub fn order_count(&self) -> usize {
        self.conn
            .query_row("SELECT COUNT(*) FROM orders", [], |r| r.get::<_, i64>(0))
            .unwrap_or(0) as usize
    }

    #[cfg(test)]
    pub fn risk_event_types(&self) -> Vec<String> {
        let mut stmt = self
            .conn
            .prepare("SELECT event_type FROM risk_events ORDER BY id ASC")
            .unwrap();
        stmt.query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .filter_map(|r| r.ok())
            .collect()
    }

    fn append_jsonl(&mut self, val: &serde_json::Value) -> Result<()> {
        let line = serde_json::to_string(val)?;
        if self.jsonl_bytes >= 256 * 1024 * 1024 {
            let archive = self.jsonl_path.with_extension(format!("{}.jsonl", uuid::Uuid::new_v4()));
            fs::rename(&self.jsonl_path, &archive)?;
            match OpenOptions::new().create_new(true).append(true).open(&self.jsonl_path) {
                Ok(next) => { self.jsonl = next; self.jsonl_bytes = 0; }
                Err(e) => {
                    if !self.jsonl_path.exists() { fs::rename(&archive, &self.jsonl_path)?; }
                    return Err(e.into());
                }
            }
        }
        writeln!(self.jsonl, "{line}")?;
        self.jsonl_bytes += line.len() as u64 + 1;
        self.jsonl.flush()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{OrderStatus, OrderType, Side, Venue};
    use tempfile::tempdir;

    #[test]
    fn rotates_ledger_without_losing_events() {
        let dir = tempdir().unwrap();
        let mut store = LedgerStore::open(dir.path(), "test.db", "events.jsonl").unwrap();
        store.append_jsonl(&json!(1)).unwrap();
        store.jsonl_bytes = 256 * 1024 * 1024;
        store.append_jsonl(&json!(2)).unwrap();
        assert_eq!(fs::read_to_string(dir.path().join("events.jsonl")).unwrap(), "2\n");
        assert!(fs::read_dir(dir.path()).unwrap().flatten().any(|f|
            f.file_name().to_string_lossy().starts_with("events.") &&
            fs::read_to_string(f.path()).unwrap() == "1\n"));
    }

    #[test]
    fn test_sqlite_wal_and_jsonl_persistence_and_identity_isolation() {
        let dir = tempdir().unwrap();
        let mut store = LedgerStore::open_with_identity(
            dir.path(),
            "test.db",
            "test.jsonl",
            "paper:paper:default",
        )
        .unwrap();
        let req = OrderRequest {
            client_order_id: "c1".into(),
            venue: Venue::Lighter,
            symbol: "BTC".into(),
            raw_symbol: "BTC".into(),
            market_id: "1".into(),
            side: Side::Buy,
            order_type: OrderType::Ioc,
            price: 95000.0,
            qty: 0.01,
            reduce_only: false,
            tick_size: 0.1,
            step_size: 0.001,
        };
        let ack = OrderAck {
            client_order_id: "c1".into(),
            exchange_order_id: "ex1".into(),
            venue: Venue::Lighter,
            symbol: "BTC".into(),
            side: Side::Buy,
            status: OrderStatus::Filled,
            filled_qty: 0.01,
            avg_fill_px: 95005.0,
            fee_usd: 0.0,
            fee_status: FeeStatus::ConfirmedZero,
            reason: None,
            ts_ms: 1700000000000,
        };
        store.record_order(&req, &ack).unwrap();
        store.record_risk_event(1700000000000, "TEST", "ok").unwrap();

        let content = std::fs::read_to_string(dir.path().join("test.jsonl")).unwrap();
        assert_eq!(content.lines().count(), 2);
        assert_eq!(store.order_count(), 1);
        drop(store);

        // Attempting to open the same Paper DB as Live MUST fail!
        let cross_open = LedgerStore::open_with_identity(
            dir.path(),
            "test.db",
            "test.jsonl",
            "live:mainnet:acct1",
        );
        assert!(cross_open.is_err());
    }
}
