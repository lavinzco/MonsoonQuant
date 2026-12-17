use anyhow::{Context, Result};
use rusqlite::{params, Connection};
use serde_json::Value;
use std::path::Path;
use std::sync::Mutex;

#[derive(Debug, Clone)]
pub struct SessionRecord {
    pub session_id: String,
    pub network: String,
    pub mode: String,
    pub started_ms: u64,
    pub git_commit: String,
    pub dirty: bool,
    pub strategy_version: String,
    pub config_hash: String,
    pub symbols_json: String,
}

#[derive(Debug, Clone)]
pub struct OrderPersistRecord {
    pub session_id: String,
    pub client_order_id: String,
    pub order_id: Option<String>,
    pub symbol: String,
    pub side: String,
    pub order_type: String,
    pub price: String,
    pub qty: String,
    pub filled_qty: String,
    pub reduce_only: bool,
    pub status: String,
    pub ts_ms: u64,
    pub reason: Option<String>,
}

#[derive(Debug, Clone)]
pub struct RiskEventRecord {
    pub session_id: String,
    pub ts_ms: u64,
    pub event_type: String,
    pub symbol: Option<String>,
    pub severity: String,
    pub reason: String,
    pub details_json: String,
}

/// 线程安全的 SQLite (WAL 模式) 订单、成交、Markout、风控事件与账户快照持久化引擎。
/// 与 JSONL 双账本并存，供 Python `py-analytics` 直接执行复盘、数据整理与报表生成。
pub struct SqliteStore {
    conn: Mutex<Connection>,
}

impl SqliteStore {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(path)
            .with_context(|| format!("failed to open sqlite db {}", path.display()))?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "busy_timeout", 5_000i64)?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        let store = Self {
            conn: Mutex::new(conn),
        };
        store.init_schema()?;
        Ok(store)
    }

    fn init_schema(&self) -> Result<()> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        conn.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS sessions (
                session_id TEXT PRIMARY KEY,
                network TEXT NOT NULL,
                mode TEXT NOT NULL,
                started_ms INTEGER NOT NULL,
                git_commit TEXT NOT NULL,
                dirty INTEGER NOT NULL,
                strategy_version TEXT NOT NULL,
                config_hash TEXT NOT NULL,
                symbols_json TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS orders (
                client_order_id TEXT PRIMARY KEY,
                session_id TEXT NOT NULL,
                order_id TEXT,
                symbol TEXT NOT NULL,
                side TEXT NOT NULL,
                order_type TEXT NOT NULL,
                price TEXT NOT NULL,
                qty TEXT NOT NULL,
                filled_qty TEXT NOT NULL DEFAULT '0',
                reduce_only INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL,
                created_ms INTEGER NOT NULL,
                updated_ms INTEGER NOT NULL,
                last_reason TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_orders_session_symbol ON orders(session_id, symbol);
            CREATE INDEX IF NOT EXISTS idx_orders_status ON orders(status);

            CREATE TABLE IF NOT EXISTS order_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                session_id TEXT NOT NULL,
                ts_ms INTEGER NOT NULL,
                client_order_id TEXT NOT NULL,
                order_id TEXT,
                symbol TEXT NOT NULL,
                side TEXT NOT NULL,
                status TEXT NOT NULL,
                price TEXT NOT NULL,
                qty TEXT NOT NULL,
                filled_qty TEXT NOT NULL,
                reduce_only INTEGER NOT NULL DEFAULT 0,
                reason TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_order_events_cid ON order_events(client_order_id);
            CREATE INDEX IF NOT EXISTS idx_order_events_ts ON order_events(ts_ms);

            CREATE TABLE IF NOT EXISTS fills (
                trade_id TEXT PRIMARY KEY,
                session_id TEXT NOT NULL,
                ts_ms INTEGER NOT NULL,
                order_id TEXT,
                client_order_id TEXT,
                symbol TEXT NOT NULL,
                side TEXT NOT NULL,
                role TEXT NOT NULL,
                reduce_only INTEGER NOT NULL DEFAULT 0,
                price REAL NOT NULL,
                qty REAL NOT NULL,
                notional_usd REAL NOT NULL,
                fee_usd REAL NOT NULL,
                mid_at_fill REAL,
                lighter_mid_at_fill REAL,
                spread_capture_bps REAL,
                spread_capture_usd REAL,
                position_effect TEXT,
                inventory_before REAL,
                inventory_after REAL,
                holding_secs INTEGER,
                order_age_ms INTEGER,
                age_bucket TEXT,
                cancel_pending INTEGER,
                from_snapshot INTEGER NOT NULL DEFAULT 0,
                qfex_spread_bps REAL,
                qfex_age_ms INTEGER,
                lighter_spread_bps REAL,
                lighter_age_ms INTEGER,
                basis_bps REAL,
                basis_ema_bps REAL,
                lighter_ret_50ms_bps REAL,
                lighter_ret_150ms_bps REAL,
                lighter_ret_500ms_bps REAL,
                raw_json TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_fills_session_ts ON fills(session_id, ts_ms);
            CREATE INDEX IF NOT EXISTS idx_fills_symbol ON fills(symbol);

            CREATE TABLE IF NOT EXISTS markouts (
                trade_id TEXT NOT NULL,
                horizon_secs INTEGER NOT NULL,
                session_id TEXT NOT NULL,
                ts_ms INTEGER NOT NULL,
                symbol TEXT NOT NULL,
                side TEXT NOT NULL,
                fill_price REAL NOT NULL,
                qty REAL NOT NULL,
                ref_mid REAL,
                markout_bps REAL,
                markout_usd REAL,
                lighter_mid REAL,
                lighter_markout_bps REAL,
                lighter_markout_usd REAL,
                position_effect TEXT,
                age_bucket TEXT,
                delay_ms INTEGER,
                PRIMARY KEY (trade_id, horizon_secs)
            );
            CREATE INDEX IF NOT EXISTS idx_markouts_session_sym ON markouts(session_id, symbol, horizon_secs);

            CREATE TABLE IF NOT EXISTS risk_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                session_id TEXT NOT NULL,
                ts_ms INTEGER NOT NULL,
                event_type TEXT NOT NULL,
                symbol TEXT,
                severity TEXT NOT NULL,
                reason TEXT NOT NULL,
                details_json TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_risk_events_session_ts ON risk_events(session_id, ts_ms);

            CREATE TABLE IF NOT EXISTS account_snapshots (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                session_id TEXT NOT NULL,
                ts_ms INTEGER NOT NULL,
                equity_usd REAL,
                realised_pnl_usd REAL,
                unrealised_pnl_usd REAL,
                net_funding_usd REAL,
                positions_json TEXT NOT NULL,
                summary_json TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_acct_snaps_session_ts ON account_snapshots(session_id, ts_ms);
            "#,
        )?;
        Ok(())
    }

    pub fn record_session(&self, rec: &SessionRecord) -> Result<()> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        conn.execute(
            r#"
            INSERT OR REPLACE INTO sessions (
                session_id, network, mode, started_ms, git_commit, dirty,
                strategy_version, config_hash, symbols_json
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
            "#,
            params![
                rec.session_id,
                rec.network,
                rec.mode,
                rec.started_ms as i64,
                rec.git_commit,
                i64::from(rec.dirty),
                rec.strategy_version,
                rec.config_hash,
                rec.symbols_json,
            ],
        )?;
        Ok(())
    }

    pub fn upsert_order(&self, rec: &OrderPersistRecord) -> Result<()> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        conn.execute(
            r#"
            INSERT INTO orders (
                client_order_id, session_id, order_id, symbol, side, order_type,
                price, qty, filled_qty, reduce_only, status, created_ms, updated_ms, last_reason
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?12, ?13)
            ON CONFLICT(client_order_id) DO UPDATE SET
                order_id = COALESCE(excluded.order_id, orders.order_id),
                filled_qty = excluded.filled_qty,
                status = excluded.status,
                updated_ms = excluded.updated_ms,
                last_reason = COALESCE(excluded.last_reason, orders.last_reason)
            "#,
            params![
                rec.client_order_id,
                rec.session_id,
                rec.order_id,
                rec.symbol,
                rec.side,
                rec.order_type,
                rec.price,
                rec.qty,
                rec.filled_qty,
                i64::from(rec.reduce_only),
                rec.status,
                rec.ts_ms as i64,
                rec.reason,
            ],
        )?;
        conn.execute(
            r#"
            INSERT INTO order_events (
                session_id, ts_ms, client_order_id, order_id, symbol, side,
                status, price, qty, filled_qty, reduce_only, reason
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
            "#,
            params![
                rec.session_id,
                rec.ts_ms as i64,
                rec.client_order_id,
                rec.order_id,
                rec.symbol,
                rec.side,
                rec.status,
                rec.price,
                rec.qty,
                rec.filled_qty,
                i64::from(rec.reduce_only),
                rec.reason,
            ],
        )?;
        Ok(())
    }

    pub fn record_fill_event(&self, session_id: &str, event: &Value) -> Result<()> {
        let trade_id = event
            .get("trade_id")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if trade_id.is_empty() {
            return Ok(());
        }
        let market = event.get("market");
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        conn.execute(
            r#"
            INSERT OR IGNORE INTO fills (
                trade_id, session_id, ts_ms, order_id, client_order_id, symbol, side, role,
                reduce_only, price, qty, notional_usd, fee_usd, mid_at_fill, lighter_mid_at_fill,
                spread_capture_bps, spread_capture_usd, position_effect, inventory_before,
                inventory_after, holding_secs, order_age_ms, age_bucket, cancel_pending,
                from_snapshot, qfex_spread_bps, qfex_age_ms, lighter_spread_bps, lighter_age_ms,
                basis_bps, basis_ema_bps, lighter_ret_50ms_bps, lighter_ret_150ms_bps,
                lighter_ret_500ms_bps, raw_json
            ) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8,
                ?9, ?10, ?11, ?12, ?13, ?14, ?15,
                ?16, ?17, ?18, ?19,
                ?20, ?21, ?22, ?23, ?24,
                ?25, ?26, ?27, ?28, ?29,
                ?30, ?31, ?32, ?33,
                ?34, ?35
            )
            "#,
            params![
                trade_id,
                session_id,
                val_i64(event.get("ts_ms")).unwrap_or(0),
                event.get("order_id").and_then(Value::as_str),
                event.get("client_order_id").and_then(Value::as_str),
                event.get("symbol").and_then(Value::as_str).unwrap_or("UNKNOWN"),
                event.get("side").and_then(Value::as_str).unwrap_or("UNKNOWN"),
                event.get("role").and_then(Value::as_str).unwrap_or("MAKER"),
                i64::from(event.get("reduce_only").and_then(Value::as_bool).unwrap_or(false)),
                val_f64(event.get("price")).unwrap_or(0.0),
                val_f64(event.get("size")).unwrap_or(0.0),
                val_f64(event.get("notional_usd")).unwrap_or(0.0),
                val_f64(event.get("fee_usd")).unwrap_or(0.0),
                val_f64(event.get("mid_at_fill")),
                val_f64(event.get("lighter_mid_at_fill")),
                val_f64(event.get("spread_capture_bps")),
                val_f64(event.get("spread_capture_usd")),
                event.get("position_effect").and_then(Value::as_str),
                val_f64(event.get("inventory_before")),
                val_f64(event.get("inventory_after")),
                val_i64(event.get("holding_secs")),
                val_i64(event.get("order_age_ms")),
                event.get("age_bucket").and_then(Value::as_str),
                event.get("cancel_pending").and_then(Value::as_bool).map(i64::from),
                i64::from(event.get("from_snapshot").and_then(Value::as_bool).unwrap_or(false)),
                market.and_then(|m| val_f64(m.get("qfex_spread_bps"))),
                market.and_then(|m| val_i64(m.get("qfex_age_ms"))),
                market.and_then(|m| val_f64(m.get("lighter_spread_bps"))),
                market.and_then(|m| val_i64(m.get("lighter_age_ms"))),
                market.and_then(|m| val_f64(m.get("basis_bps"))),
                market.and_then(|m| val_f64(m.get("basis_ema_bps"))),
                market.and_then(|m| val_f64(m.get("lighter_ret_50ms_bps"))),
                market.and_then(|m| val_f64(m.get("lighter_ret_150ms_bps"))),
                market.and_then(|m| val_f64(m.get("lighter_ret_500ms_bps"))),
                event.to_string(),
            ],
        )?;
        Ok(())
    }

    pub fn record_markout_event(&self, session_id: &str, event: &Value) -> Result<()> {
        let trade_id = event
            .get("trade_id")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let horizon = val_i64(event.get("horizon_secs")).unwrap_or(0);
        if trade_id.is_empty() || horizon <= 0 {
            return Ok(());
        }
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        conn.execute(
            r#"
            INSERT OR IGNORE INTO markouts (
                trade_id, horizon_secs, session_id, ts_ms, symbol, side, fill_price, qty,
                ref_mid, markout_bps, markout_usd, lighter_mid, lighter_markout_bps,
                lighter_markout_usd, position_effect, age_bucket, delay_ms
            ) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8,
                ?9, ?10, ?11, ?12, ?13,
                ?14, ?15, ?16, ?17
            )
            "#,
            params![
                trade_id,
                horizon,
                session_id,
                val_i64(event.get("ts_ms")).unwrap_or(0),
                event.get("symbol").and_then(Value::as_str).unwrap_or("UNKNOWN"),
                event.get("side").and_then(Value::as_str).unwrap_or("UNKNOWN"),
                val_f64(event.get("fill_price")).unwrap_or(0.0),
                val_f64(event.get("size")).unwrap_or(0.0),
                val_f64(event.get("ref_mid")),
                val_f64(event.get("markout_bps")),
                val_f64(event.get("markout_usd")),
                val_f64(event.get("lighter_mid")),
                val_f64(event.get("lighter_markout_bps")),
                val_f64(event.get("lighter_markout_usd")),
                event.get("position_effect").and_then(Value::as_str),
                event.get("age_bucket").and_then(Value::as_str),
                val_i64(event.get("delay_ms")),
            ],
        )?;
        Ok(())
    }

    pub fn record_risk_event(&self, rec: &RiskEventRecord) -> Result<()> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        conn.execute(
            r#"
            INSERT INTO risk_events (
                session_id, ts_ms, event_type, symbol, severity, reason, details_json
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
            "#,
            params![
                rec.session_id,
                rec.ts_ms as i64,
                rec.event_type,
                rec.symbol,
                rec.severity,
                rec.reason,
                rec.details_json,
            ],
        )?;
        Ok(())
    }

    pub fn record_account_snapshot(&self, session_id: &str, summary: &Value) -> Result<()> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let positions_json = summary
            .get("positions")
            .map(Value::to_string)
            .unwrap_or_else(|| "{}".to_string());
        conn.execute(
            r#"
            INSERT INTO account_snapshots (
                session_id, ts_ms, equity_usd, realised_pnl_usd, unrealised_pnl_usd,
                net_funding_usd, positions_json, summary_json
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
            "#,
            params![
                session_id,
                val_i64(summary.get("ts_ms")).unwrap_or(0),
                val_f64(summary.get("equity_usd")),
                val_f64(summary.get("realised_pnl_usd")),
                val_f64(summary.get("unrealised_pnl_usd")),
                val_f64(summary.get("net_funding_usd")),
                positions_json,
                summary.to_string(),
            ],
        )?;
        Ok(())
    }
}

fn val_f64(v: Option<&Value>) -> Option<f64> {
    let v = v?;
    if let Some(f) = v.as_f64() {
        Some(f)
    } else if let Some(s) = v.as_str() {
        s.trim().parse::<f64>().ok()
    } else {
        None
    }
}

fn val_i64(v: Option<&Value>) -> Option<i64> {
    let v = v?;
    if let Some(i) = v.as_i64() {
        Some(i)
    } else if let Some(u) = v.as_u64() {
        i64::try_from(u).ok()
    } else if let Some(s) = v.as_str() {
        s.trim().parse::<i64>().ok()
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn persists_orders_fills_markouts_and_risk_idempotently() {
        let dir = std::env::temp_dir().join(format!(
            "qfex_sqlite_test_{}_{}",
            std::process::id(),
            crate::marketdata::now_ms()
        ));
        let db_path = dir.join("test.db");
        let store = SqliteStore::open(&db_path).unwrap();

        store
            .record_session(&SessionRecord {
                session_id: "sess-1".into(),
                network: "paper".into(),
                mode: "paper".into(),
                started_ms: 1_797_050_000_000,
                git_commit: "abc123".into(),
                dirty: false,
                strategy_version: "0.1.0".into(),
                config_hash: "deadbeef".into(),
                symbols_json: r#"["NBIS-USD"]"#.into(),
            })
            .unwrap();

        store
            .upsert_order(&OrderPersistRecord {
                session_id: "sess-1".into(),
                client_order_id: "cid-1".into(),
                order_id: None,
                symbol: "NBIS-USD".into(),
                side: "BUY".into(),
                order_type: "ALO".into(),
                price: "35.00".into(),
                qty: "1.0".into(),
                filled_qty: "0".into(),
                reduce_only: false,
                status: "PENDING_PLACE".into(),
                ts_ms: 1_797_050_000_100,
                reason: None,
            })
            .unwrap();
        store
            .upsert_order(&OrderPersistRecord {
                session_id: "sess-1".into(),
                client_order_id: "cid-1".into(),
                order_id: Some("oid-1".into()),
                symbol: "NBIS-USD".into(),
                side: "BUY".into(),
                order_type: "ALO".into(),
                price: "35.00".into(),
                qty: "1.0".into(),
                filled_qty: "1.0".into(),
                reduce_only: false,
                status: "FILLED".into(),
                ts_ms: 1_797_050_001_000,
                reason: None,
            })
            .unwrap();

        let fill_ev = json!({
            "event": "fill",
            "ts_ms": 1_797_050_001_000u64,
            "trade_id": "t-1",
            "order_id": "oid-1",
            "client_order_id": "cid-1",
            "symbol": "NBIS-USD",
            "side": "BUY",
            "role": "MAKER",
            "reduce_only": false,
            "price": "35.00",
            "size": "1.0",
            "notional_usd": "35.00",
            "fee_usd": "0",
            "mid_at_fill": "35.01",
            "spread_capture_bps": "2.856",
            "spread_capture_usd": "0.010000",
            "position_effect": "open",
            "order_age_ms": 900,
            "age_bucket": "500_1999ms"
        });
        // Duplicate trade_id insert must be ignored idempotently.
        store.record_fill_event("sess-1", &fill_ev).unwrap();
        store.record_fill_event("sess-1", &fill_ev).unwrap();

        let mo_ev = json!({
            "event": "markout",
            "ts_ms": 1_797_050_002_000u64,
            "trade_id": "t-1",
            "symbol": "NBIS-USD",
            "horizon_secs": 1,
            "side": "BUY",
            "fill_price": "35.00",
            "size": "1.0",
            "ref_mid": "35.02",
            "markout_bps": "5.714",
            "markout_usd": "0.020000",
            "position_effect": "open",
            "age_bucket": "500_1999ms",
            "delay_ms": 5
        });
        store.record_markout_event("sess-1", &mo_ev).unwrap();

        store
            .record_risk_event(&RiskEventRecord {
                session_id: "sess-1".into(),
                ts_ms: 1_797_050_003_000,
                event_type: "lighter_jump_cancel".into(),
                symbol: Some("NBIS-USD".into()),
                severity: "WARN".into(),
                reason: "LIGHTER_JUMP".into(),
                details_json: "{}".into(),
            })
            .unwrap();

        let conn = store.conn.lock().unwrap();
        let fills_cnt: i64 = conn
            .query_row("SELECT COUNT(*) FROM fills", [], |r| r.get(0))
            .unwrap();
        let ev_cnt: i64 = conn
            .query_row("SELECT COUNT(*) FROM order_events", [], |r| r.get(0))
            .unwrap();
        let status: String = conn
            .query_row(
                "SELECT status FROM orders WHERE client_order_id = 'cid-1'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(fills_cnt, 1);
        assert_eq!(ev_cnt, 2);
        assert_eq!(status, "FILLED");
        drop(conn);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
