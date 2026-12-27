use crate::types::{FundingSettlement, OrderAck, OrderRequest, PairPosition, TrackedOrder};
use anyhow::{bail, Context, Result};
use rusqlite::{params, Connection};
use serde_json::json;
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::Path;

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
                ts_ms INTEGER NOT NULL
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
            .ok();
        if let Some(s) = realized {
            out.realized_pnl_usd = s.parse().unwrap_or(0.0);
        }

        Ok(out)
    }

    /// R2-04: Atomically persists position, optional tracked order, and realized PnL in a single SQLite transaction.
    pub fn save_state_atomic(
        &mut self,
        pos: &PairPosition,
        ord: Option<&TrackedOrder>,
        realized_pnl_usd: f64,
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
            }

            tx.execute(
                "INSERT OR REPLACE INTO engine_meta (key, value) VALUES ('realized_pnl_usd', ?1)",
                params![format!("{realized_pnl_usd:.10}")],
            )?;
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
        self.conn.execute(
            "INSERT OR REPLACE INTO orders
             (client_order_id, exchange_order_id, venue, symbol, side, order_type, price, qty, status, filled_qty, avg_fill_px, fee_usd, reason, ts_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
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
             (settlement_id, pair_id, venue, symbol, amount_usd, ts_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                s.settlement_id,
                s.pair_id,
                s.venue.as_str(),
                s.symbol,
                s.amount_usd,
                s.ts_ms,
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
             (settlement_id, pair_id, venue, symbol, amount_usd, ts_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                s.settlement_id,
                s.pair_id,
                s.venue.as_str(),
                s.symbol,
                s.amount_usd,
                s.ts_ms,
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
