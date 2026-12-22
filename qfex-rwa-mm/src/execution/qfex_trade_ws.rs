use super::audit::{OrderStats, PositionAudit};
use crate::auth::{build_auth_message, build_trade_ws_url, generate_nonce, now_unix_secs};
use crate::config::Credentials;
use crate::marketdata::now_ms;
use crate::protocol::{
    build_add_alo_order_msg, build_cancel_all_orders_msg, build_cancel_on_disconnect_msg,
    build_cancel_order_msg, build_get_user_orders_msg, build_trade_subscribe_msg,
    parse_trade_ws_event, sanitize_for_schema_log, BalanceResponseEvent, OrderResponseEvent,
    TradeWsEvent,
};
use crate::telemetry::ledger::{ExecOpKind, FillRecord, StrategyTelemetryCounters};
use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, mpsc, RwLock};
use tokio::time::sleep;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, info, warn};

/// 订单生命周期状态机（红线 2：下单提交仅停留在 PendingPlace，必须等撮合 ACK 才升格 Open）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalOrderState {
    PendingPlace,
    Open,
    PendingCancel,
}

#[derive(Debug, Clone)]
pub struct TrackedOrder {
    pub client_order_id: String,
    pub order_id: Option<String>,
    pub symbol: String,
    pub side: String,
    pub price: Decimal,
    pub qty: Decimal,
    pub filled_qty: Decimal,
    seen_trade_ids: HashSet<String>,
    pub reduce_only: bool,
    pub state: LocalOrderState,
    sent: bool,
    pub place_sent_at: Instant,
    pub cancel_sent_at: Option<Instant>,
    pub last_update_ms: u64,
}

#[derive(Debug, Clone, Default)]
pub struct PositionState {
    pub qty: Decimal,
    pub average_price: Option<Decimal>,
    pub since_non_zero_ms: Option<u64>,
    pub last_update_ms: u64,
}

impl PositionState {
    pub fn update_qty(&mut self, new_qty: Decimal, now: u64) {
        if new_qty.is_zero() {
            self.since_non_zero_ms = None;
        } else if self.qty.is_zero() || (self.qty.is_sign_positive() != new_qty.is_sign_positive())
        {
            self.since_non_zero_ms = Some(now);
        }
        self.qty = new_qty;
        self.last_update_ms = now;
    }

    pub fn holding_secs(&self, now: u64) -> u64 {
        match self.since_non_zero_ms {
            Some(t0) if !self.qty.is_zero() => now.saturating_sub(t0) / 1_000,
            _ => 0,
        }
    }
}

/// 控制台与日志可读的实盘就绪模式（区分进程在线、可开仓、可减仓、对账中、仓位未知）
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadinessMode {
    CanOpen,
    CanReduceOnly,
    Reconciling,
    PositionUnknown,
}

#[derive(Debug, Default)]
pub struct AccountExecutionState {
    pub connected: bool,
    pub authenticated: bool,
    pub sub_orders: bool,
    pub sub_balances: bool,
    pub sub_positions: bool,
    pub balances_synced: bool,
    pub positions_sync_ready_at_ms: u64,
    initial_sync_complete: bool,
    // Only exchange position frames contribute, never optimistic local fills.
    snapshot_open_orders: HashSet<String>,
    snapshot_margins: HashMap<String, Option<Decimal>>,
    /// 独立查询已验证活动订单的标的集合（用于在共享账户存在外部策略挂单保证金时自证本策略无遗留挂单）
    verified_order_symbols: HashSet<String>,
    /// 独立查询中发现属于本策略（qf- 前缀）的活动挂单标的
    own_open_orders_in_snapshot: HashSet<String>,
    /// 独立查询中发现属于外部策略（非 qf- 前缀）的活动挂单标的
    foreign_open_orders_in_snapshot: HashSet<String>,
    /// 独立查询已证明的标的实际持仓（不把空值转成零，仅接受显式独立查询回执）
    verified_positions: HashMap<String, Decimal>,
    /// 断线前最后已知的非零持仓（用于在断线/重连/收盘期间持续告警，绝不静默遗忘）
    pub last_known_positions: HashMap<String, PositionState>,
    /// 断线时已发出但尚未确认终态的本策略订单（严禁自动标记为已撤）
    pub unconfirmed_orders: HashMap<String, TrackedOrder>,
    /// 同步阻断状态与退避/告警追踪
    pub first_blocked_at_ms: Option<u64>,
    pub last_sync_ok_ms: Option<u64>,
    pub sync_retry_count: u64,
    pub last_sync_outage_ms: Option<u64>,
    last_sync_alert_ms: Option<u64>,
    suppressed_sync_alerts: u64,
    open_pos_alert_sent: bool,
    pub balance: Option<BalanceResponseEvent>,
    pub positions: HashMap<String, PositionState>,
    pub audits: HashMap<String, PositionAudit>,
    pub stats: HashMap<String, OrderStats>,
    pub active_orders: HashMap<String, TrackedOrder>,
    /// 进程级全局成交去重缓存（跨订单移除与重连保留，封顶 4096 条）
    seen_trade_ids: HashSet<String>,
    seen_trade_order: VecDeque<String>,
    /// 最近订单已记账累计成交量缓存（按 client_order_id / order_id 索引，防撤单竞态漏记尾单）
    recent_order_filled: HashMap<String, Decimal>,
    // Sum of unique executions, independent of the cumulative order/snapshot watermark.
    executions: HashMap<String, Decimal>,
    recent_order_keys: VecDeque<String>,
}

impl AccountExecutionState {
    /// 判断 client_order_id 是否归属本做市策略（qf- 前缀）
    pub fn is_own_client_order_id(cid: Option<&str>) -> bool {
        cid.is_some_and(|id| id.starts_with("qf-"))
    }

    /// 显式记录独立查询验证后的标的持仓（例如交易所省略零仓或非零仓缺失 margin_alloc 时由独立查询补证）
    pub fn record_verified_position(
        &mut self,
        symbol: &str,
        qty: Decimal,
        average_price: Option<Decimal>,
        now: u64,
    ) {
        self.verified_positions.insert(symbol.to_string(), qty);
        let audit = self.audits.entry(symbol.to_string()).or_default();
        audit.exchange = qty;
        if self.initial_sync_complete {
            audit.compare(now);
        }
        let entry = self.positions.entry(symbol.to_string()).or_default();
        if average_price.is_some() {
            entry.average_price = average_price;
        }
        entry.update_qty(qty, now);
    }

    /// 显式标记指定标的已完成独立活动订单查询（用于共享账户下区分本策略与外部策略挂单）
    pub fn mark_orders_verified_for_symbol(&mut self, symbol: &str, has_own_open: bool, has_foreign_open: bool) {
        self.verified_order_symbols.insert(symbol.to_string());
        if has_own_open {
            self.own_open_orders_in_snapshot.insert(symbol.to_string());
        } else {
            self.own_open_orders_in_snapshot.remove(symbol);
            // 若该标的已由独立订单查询证明无本策略挂单，则清除仅由 position_response 带来的 open_orders 阻断
            if has_foreign_open {
                self.snapshot_open_orders.remove(symbol);
            }
        }
        if has_foreign_open {
            self.foreign_open_orders_in_snapshot.insert(symbol.to_string());
        } else {
            self.foreign_open_orders_in_snapshot.remove(symbol);
        }
    }

    /// 计算当前所有未满足同步条件的明确阻断项（禁止删除保证金检查或把空值静默转零）
    pub fn blocking_reasons(&self, now: u64, symbols: &[String]) -> Vec<String> {
        let mut reasons = Vec::new();
        if !self.connected {
            reasons.push("disconnected".to_string());
        }
        if !self.authenticated {
            reasons.push("unauthenticated".to_string());
        }
        if !self.sub_orders {
            reasons.push("sub_orders_pending".to_string());
        }
        if !self.sub_balances {
            reasons.push("sub_balances_pending".to_string());
        }
        if !self.sub_positions {
            reasons.push("sub_positions_pending".to_string());
        }
        if !self.balances_synced || self.balance.is_none() {
            reasons.push("balance_unsynced".to_string());
        }
        if self.positions_sync_ready_at_ms == 0 || now < self.positions_sync_ready_at_ms {
            reasons.push("positions_sync_window_open".to_string());
        }

        let Some(balance) = &self.balance else {
            return reasons;
        };
        if balance.total_equity_usd().is_none_or(|eq| eq <= Decimal::ZERO) {
            reasons.push("equity_unavailable_or_non_positive".to_string());
        }

        let all_orders_verified =
            !symbols.is_empty() && symbols.iter().all(|s| self.verified_order_symbols.contains(s));

        // 1. 本策略活动挂单检查
        for sym in &self.own_open_orders_in_snapshot {
            reasons.push(format!("own_open_orders_remaining:{sym}"));
        }
        for sym in &self.snapshot_open_orders {
            if !self.verified_order_symbols.contains(sym) {
                reasons.push(format!("unverified_open_orders_on_symbol:{sym}"));
            }
        }

        // 2. 挂单保证金检查（边界情况 1：其他策略占用挂单保证金时，必须由独立查询证明本策略目标标的无遗留挂单且账户风险可控）
        if balance.order_margin != Some(Decimal::ZERO) {
            let foreign_only_proven = all_orders_verified
                && self.own_open_orders_in_snapshot.is_empty()
                && balance.available_balance.is_some_and(|ab| ab > Decimal::ZERO);
            if !foreign_only_proven {
                reasons.push("foreign_order_margin_unverified".to_string());
            }
        }

        // 3. 仓位覆盖与保证金字段检查（边界情况 2：交易所省略零仓标的；边界情况 3：非零仓缺少 margin_alloc）
        let allocated: Option<Decimal> = self.snapshot_margins.values().copied().sum();
        let exact_margin_match = allocated.is_some() && allocated == balance.position_margin;
        let all_targets_in_ws = symbols.iter().all(|s| self.snapshot_margins.contains_key(s));

        if !exact_margin_match && !all_targets_in_ws {
            for sym in symbols {
                if !self.snapshot_margins.contains_key(sym) && !self.verified_positions.contains_key(sym) {
                    reasons.push(format!("missing_target_position_snapshot:{sym}"));
                }
            }
        }

        for sym in symbols {
            let missing_margin_alloc = self
                .positions
                .get(sym)
                .is_some_and(|p| !p.qty.is_zero())
                && matches!(self.snapshot_margins.get(sym), Some(None));
            if missing_margin_alloc && !(all_orders_verified && self.verified_positions.contains_key(sym)) {
                reasons.push(format!("missing_position_margin:{sym}"));
            }
        }

        let has_nonzero_pos = self.positions.values().any(|p| !p.qty.is_zero());
        let inconsistent_flat = balance
            .position_margin
            .is_some_and(|margin| margin.is_zero() == has_nonzero_pos);
        if inconsistent_flat {
            reasons.push("position_margin_inconsistent".to_string());
        }

        // 4. 本地账本对账检查
        for sym in symbols {
            if self.audits.get(sym).is_some_and(|a| a.since.is_some()) {
                reasons.push(format!("ledger_position_mismatch:{sym}"));
            }
        }

        reasons
    }

    /// 计算某标的指定平仓方向的在途只减仓剩余量（用于扣除在途减仓量，防重复减仓反向翻仓）
    pub fn in_flight_reduce_qty(&self, symbol: &str, close_side: &str) -> Decimal {
        self.active_orders
            .values()
            .filter(|o| {
                o.reduce_only
                    && o.symbol.eq_ignore_ascii_case(symbol)
                    && o.side.eq_ignore_ascii_case(close_side)
            })
            .map(|o| (o.qty - o.filled_qty).max(Decimal::ZERO))
            .sum()
    }

    /// 扣除在途减仓量后的可继续减仓净数量
    pub fn remaining_reducible_qty(&self, symbol: &str) -> Decimal {
        let pos = self.position_qty(symbol);
        if pos.is_zero() {
            return Decimal::ZERO;
        }
        let close_side = if pos > Decimal::ZERO { "SELL" } else { "BUY" };
        let in_flight = self.in_flight_reduce_qty(symbol, close_side);
        (pos.abs() - in_flight).max(Decimal::ZERO)
    }

    /// 是否存在已知或断线前残留的非零持仓（用于断线/收盘/重启后持续告警）
    pub fn has_any_open_or_carried_position(&self, symbols: &[String]) -> bool {
        symbols.iter().any(|s| {
            !self.position_qty(s).is_zero()
                || self
                    .last_known_positions
                    .get(s)
                    .is_some_and(|p| !p.qty.is_zero())
        })
    }

    /// 计算控制台就绪模式：区分可开仓、可减仓、对账中和仓位未知
    pub fn readiness_mode(
        &self,
        now: u64,
        symbols: &[String],
        can_open_window: bool,
        can_reduce_window: bool,
    ) -> ReadinessMode {
        if !self.initial_sync_complete {
            let blockers = self.blocking_reasons(now, symbols);
            let pos_unknown = blockers.iter().any(|r| {
                r.starts_with("missing_target_position_snapshot:")
                    || r.starts_with("missing_position_margin:")
                    || r == "disconnected"
                    || r == "positions_sync_window_open"
                    || r == "position_margin_inconsistent"
            });
            return if pos_unknown {
                ReadinessMode::PositionUnknown
            } else {
                ReadinessMode::Reconciling
            };
        }
        if !self.is_ready_to_quote(now)
            || symbols
                .iter()
                .any(|s| self.audits.get(s).is_some_and(|a| a.since.is_some()))
        {
            return ReadinessMode::Reconciling;
        }
        if can_open_window {
            ReadinessMode::CanOpen
        } else if can_reduce_window {
            ReadinessMode::CanReduceOnly
        } else {
            ReadinessMode::Reconciling
        }
    }

    /// 导出分项同步状态与阻断诊断（供日志、告警与控制台展示）
    pub fn sync_status_json(&self, now: u64, symbols: &[String]) -> Value {
        let blockers = if self.initial_sync_complete && self.is_ready_to_quote(now) {
            Vec::new()
        } else {
            self.blocking_reasons(now, symbols)
        };
        let blocked_duration_ms = self
            .first_blocked_at_ms
            .map(|t0| now.saturating_sub(t0))
            .unwrap_or(0);
        let target_positions_synced = symbols
            .iter()
            .all(|s| self.snapshot_margins.contains_key(s) || self.verified_positions.contains_key(s));
        let active_orders_synced =
            !symbols.is_empty() && symbols.iter().all(|s| self.verified_order_symbols.contains(s));
        let ledger_synced = symbols
            .iter()
            .all(|s| self.audits.get(s).is_none_or(|a| a.since.is_none()));
        json!({
            "connected": self.connected,
            "authenticated": self.authenticated,
            "sub_orders": self.sub_orders,
            "sub_balances": self.sub_balances,
            "sub_positions": self.sub_positions,
            "balances_synced": self.balances_synced,
            "target_positions_synced": target_positions_synced,
            "active_orders_synced": active_orders_synced,
            "ledger_synced": ledger_synced,
            "initial_sync_complete": self.initial_sync_complete,
            "blocking_reasons": blockers,
            "first_blocked_at_ms": self.first_blocked_at_ms,
            "blocked_duration_ms": blocked_duration_ms,
            "last_sync_ok_ms": self.last_sync_ok_ms,
            "last_sync_outage_ms": self.last_sync_outage_ms,
            "retry_count": self.sync_retry_count,
            "unconfirmed_orders": self.unconfirmed_orders.len(),
            "foreign_open_order_symbols": self.foreign_open_orders_in_snapshot.iter().cloned().collect::<Vec<_>>(),
        })
    }

    /// 同步失败告警合并：首次失败且有持仓时立即告警，后续重复告警按间隔合并
    pub fn evaluate_sync_alert(&mut self, now: u64, symbols: &[String], repeat_interval_ms: u64) -> Option<Value> {
        if self.initial_sync_complete && self.is_ready_to_quote(now) {
            return None;
        }
        let has_pos = self.has_any_open_or_carried_position(symbols);
        let first_with_pos = has_pos && !self.open_pos_alert_sent;
        let due_repeat = self
            .last_sync_alert_ms
            .is_none_or(|last| now.saturating_sub(last) >= repeat_interval_ms);
        if first_with_pos || due_repeat {
            let suppressed = self.suppressed_sync_alerts;
            self.suppressed_sync_alerts = 0;
            self.last_sync_alert_ms = Some(now);
            if has_pos {
                self.open_pos_alert_sent = true;
            }
            Some(json!({
                "event": "sync_blocked_alert",
                "ts_ms": now,
                "has_open_position": has_pos,
                "suppressed_repeats": suppressed,
                "sync_status": self.sync_status_json(now, symbols),
            }))
        } else {
            self.suppressed_sync_alerts += 1;
            None
        }
    }

    /// 红线 2：私有 WS 必须完成鉴权、订阅、余额首帧同步以及仓位首帧同步窗口后，才允许放行报价。
    pub fn is_ready_to_quote(&self, now: u64) -> bool {
        self.initial_sync_complete
            && self.connected
            && self.authenticated
            && self.sub_orders
            && self.sub_balances
            && self.sub_positions
            && self.balances_synced
            && self.equity_usd().is_some_and(|eq| eq > Decimal::ZERO)
            && self.positions_sync_ready_at_ms > 0
            && now >= self.positions_sync_ready_at_ms
    }

    fn try_finish_sync(&mut self, now: u64, symbols: &[String]) -> bool {
        if !self.initial_sync_complete {
            let blockers = self.blocking_reasons(now, symbols);
            if !blockers.is_empty() {
                self.first_blocked_at_ms.get_or_insert(now);
                return false;
            }
            for sym in symbols {
                self.audits.entry(sym.clone()).or_default().seed();
            }
            self.initial_sync_complete = true;
            self.last_sync_outage_ms = self
                .first_blocked_at_ms
                .take()
                .map(|t0| now.saturating_sub(t0));
            self.last_sync_ok_ms = Some(now);
            self.open_pos_alert_sent = false;
            self.suppressed_sync_alerts = 0;
            self.last_sync_alert_ms = None;
            // 同步完成后，以当前真实仓位刷新 last_known_positions
            self.last_known_positions.clear();
            for (sym, pos) in &self.positions {
                if !pos.qty.is_zero() {
                    self.last_known_positions.insert(sym.clone(), pos.clone());
                }
            }
        }
        self.is_ready_to_quote(now)
    }

    pub fn equity_usd(&self) -> Option<Decimal> {
        self.balance.as_ref().and_then(|b| b.total_equity_usd())
    }

    pub fn position_qty(&self, symbol: &str) -> Decimal {
        self.positions
            .get(symbol)
            .map(|p| p.qty)
            .unwrap_or(Decimal::ZERO)
    }

    pub fn position_holding_secs(&self, symbol: &str, now: u64) -> u64 {
        self.positions
            .get(symbol)
            .map(|p| p.holding_secs(now))
            .unwrap_or(0)
    }

    /// 导出目标标的真实持仓快照（供每分钟 ledger_summary 落盘复盘）
    pub fn positions_snapshot(&self, symbols: &[String]) -> serde_json::Map<String, Value> {
        let mut out = serde_json::Map::new();
        for sym in symbols {
            if !self.initial_sync_complete {
                out.insert(sym.clone(), json!({"qty": null, "avg_px": null}));
            } else if let Some(p) = self.positions.get(sym) {
                out.insert(
                    sym.clone(),
                    json!({
                        "qty": p.qty.normalize().to_string(),
                        "avg_px": p.average_price.map(|d| d.normalize().to_string()),
                    }),
                );
            } else {
                out.insert(sym.clone(), json!({"qty": "0", "avg_px": null}));
            }
        }
        out
    }

    fn mark_trade_id_seen(&mut self, tid: &str) -> bool {
        if !self.seen_trade_ids.insert(tid.to_string()) {
            return false;
        }
        self.seen_trade_order.push_back(tid.to_string());
        while self.seen_trade_order.len() > 4096 {
            if let Some(old) = self.seen_trade_order.pop_front() {
                self.seen_trade_ids.remove(&old);
            }
        }
        true
    }

    fn get_recent_filled(&self, cid: Option<&str>, oid: Option<&str>) -> Decimal {
        let f_cid = cid
            .and_then(|k| self.recent_order_filled.get(k))
            .copied()
            .unwrap_or(Decimal::ZERO);
        let f_oid = oid
            .and_then(|k| self.recent_order_filled.get(k))
            .copied()
            .unwrap_or(Decimal::ZERO);
        f_cid.max(f_oid)
    }

    fn set_recent_filled(&mut self, cid: Option<&str>, oid: Option<&str>, cum_filled: Decimal) {
        for key in [cid, oid].into_iter().flatten() {
            if !self.recent_order_filled.contains_key(key) {
                self.recent_order_keys.push_back(key.to_string());
            }
            let entry = self
                .recent_order_filled
                .entry(key.to_string())
                .or_insert(Decimal::ZERO);
            if cum_filled > *entry {
                *entry = cum_filled;
            }
        }
        while self.recent_order_keys.len() > 2048 {
            if let Some(old) = self.recent_order_keys.pop_front() {
                self.recent_order_filled.remove(&old);
                self.executions.remove(&old);
            }
        }
    }

    /// 查找指定标的与方向的活跃订单（PendingPlace / Open / PendingCancel）
    pub fn active_orders_for_side(&self, symbol: &str, side: &str) -> Vec<TrackedOrder> {
        self.active_orders
            .values()
            .filter(|o| o.symbol.eq_ignore_ascii_case(symbol) && o.side.eq_ignore_ascii_case(side))
            .cloned()
            .collect()
    }

    #[allow(dead_code)]
    pub fn has_stale_pending(&self, now: u64, timeout_ms: u64) -> bool {
        self.active_orders.values().any(|o| {
            o.state != LocalOrderState::Open && now.saturating_sub(o.last_update_ms) >= timeout_ms
        })
    }

    pub fn stale_pending_details(
        &self,
        now: u64,
        timeout_ms: u64,
    ) -> Vec<(String, String, Option<String>, LocalOrderState, u64)> {
        self.active_orders
            .values()
            .filter_map(|o| {
                let age = now.saturating_sub(o.last_update_ms);
                if o.state != LocalOrderState::Open && age >= timeout_ms {
                    Some((
                        o.symbol.clone(),
                        o.client_order_id.clone(),
                        o.order_id.clone(),
                        o.state,
                        age,
                    ))
                } else {
                    None
                }
            })
            .collect()
    }

    pub fn exposure(&self, symbol: &str, mid: Decimal) -> Decimal {
        let mut buy = Decimal::ZERO;
        let mut sell = Decimal::ZERO;
        for o in self
            .active_orders
            .values()
            .filter(|o| o.symbol == symbol && !o.reduce_only)
        {
            let cost = (o.qty - o.filled_qty).max(Decimal::ZERO) * o.price.max(mid);
            if o.side == "BUY" {
                buy += cost;
            } else {
                sell += cost;
            }
        }
        self.position_qty(symbol).abs() * mid + buy.max(sell)
    }

    pub fn check_positions(&mut self, now: u64, timeout: u64) -> Option<Value> {
        if !self.is_ready_to_quote(now) {
            return None;
        }
        let (symbol, audit) = self
            .audits
            .iter()
            .find(|(_, a)| a.since.is_some_and(|t| now.saturating_sub(t) >= timeout))?;
        let details = json!({"symbol":symbol, "positions":audit.snapshot(self.position_qty(symbol)),
            "active_orders":self.active_orders.values().filter(|o| &o.symbol==symbol)
                .map(|o| &o.client_order_id).collect::<Vec<_>>()});
        self.sub_positions = false;
        Some(details)
    }

    fn disconnect_with_audit(&mut self, tx: &broadcast::Sender<ExecEvent>) {
        let ts_ms = now_ms();
        for o in self.active_orders.values().filter(|o| o.sent) {
            let _ = tx.send(ExecEvent::OrderStateChanged(Box::new(OrderStateEvent {
                client_order_id: o.client_order_id.clone(), order_id: o.order_id.clone(),
                symbol: o.symbol.clone(), side: o.side.clone(), price: o.price, qty: o.qty,
                filled_qty: o.filled_qty, reduce_only: o.reduce_only, ts_ms,
                status: "UNCONFIRMED".into(), reason: Some("trade_ws_disconnect".into()),
            })));
        }
        self.disconnect();
    }

    fn disconnect(&mut self) {
        self.connected = false;
        self.authenticated = false;
        self.sub_orders = false;
        self.sub_positions = false;
        self.sub_balances = false;
        self.positions_sync_ready_at_ms = 0;
        self.first_blocked_at_ms.get_or_insert_with(now_ms);
        // 保留断线前已知的非零持仓供持续告警；实时仓位清空等待重连重新核实
        for (sym, pos) in &self.positions {
            if !pos.qty.is_zero() {
                self.last_known_positions.insert(sym.clone(), pos.clone());
            }
        }
        for order in self.active_orders.values().filter(|o| o.sent) {
            self.stats
                .entry(order.symbol.clone())
                .or_default()
                .unconfirmed += 1;
            // 严禁将断线期间的未知订单自动标为已撤，保留至 unconfirmed_orders 等待重连补查
            self.unconfirmed_orders
                .insert(order.client_order_id.clone(), order.clone());
        }
        self.audits.clear();
        self.active_orders.clear();
        self.positions.clear();
        self.initial_sync_complete = false;
        self.snapshot_margins.clear();
        self.snapshot_open_orders.clear();
        self.verified_order_symbols.clear();
        self.own_open_orders_in_snapshot.clear();
        self.foreign_open_orders_in_snapshot.clear();
        self.verified_positions.clear();
        self.balance = None;
        self.balances_synced = false;
    }
}

#[derive(Debug, Clone)]
pub enum ExecCommand {
    PlaceAlo {
        symbol: String,
        side: String,
        price: Decimal,
        qty: Decimal,
        client_order_id: String,
        reduce_only: bool,
    },
    CancelOrder {
        symbol: String,
        order_id: Option<String>,
        client_order_id: String,
        reason: &'static str,
    },
    CancelAll {
        symbol: String,
    },
    QueryUserOrders {
        symbol: String,
    },
    ForceResync {
        reason: String,
    },
    Shutdown,
}

#[derive(Debug, Clone)]
pub struct OrderStateEvent {
    pub client_order_id: String,
    pub order_id: Option<String>,
    pub symbol: String,
    pub side: String,
    pub price: Decimal,
    pub qty: Decimal,
    pub filled_qty: Decimal,
    pub reduce_only: bool,
    pub status: String,
    pub ts_ms: u64,
    pub reason: Option<String>,
}

#[derive(Debug, Clone)]
pub enum ExecEvent {
    Rtt {
        op: ExecOpKind,
        ok: bool,
        rtt_ms: f64,
    },
    OrderStateChanged(Box<OrderStateEvent>),
    Fill(Box<FillRecord>),
    Rejected {
        symbol: Option<String>,
        reason: String,
    },
    AccountUpdated(Decimal),
}

#[derive(Clone)]
pub struct QfexExecHandle {
    pub state: Arc<RwLock<AccountExecutionState>>,
    cmd_tx: mpsc::UnboundedSender<ExecCommand>,
}

impl TrackedOrder {
    // A partial fill may leave less than the minimum for a NEW order.
    // Only retain a confirmed reduce-only remainder matching the entire position.
    pub fn closes_dust(&self, pos: Decimal, min_qty: Decimal, min_value: Decimal) -> bool {
        let leaves = self.qty - self.filled_qty;
        self.state == LocalOrderState::Open && self.reduce_only
            && self.filled_qty > Decimal::ZERO && leaves > Decimal::ZERO
            && ((self.side == "BUY" && pos == -leaves) || (self.side == "SELL" && pos == leaves))
            && (leaves < min_qty || leaves * self.price < min_value)
    }
}

impl QfexExecHandle {
    pub async fn send_place_alo(
        &self,
        symbol: String,
        side: String,
        price: Decimal,
        qty: Decimal,
        client_order_id: String,
        reduce_only: bool,
    ) {
        let mut st = self.state.write().await;
        let now = now_ms();
        if !st.is_ready_to_quote(now) || !st.active_orders_for_side(&symbol, &side).is_empty() {
            return;
        }
        // Reserve before enqueueing so subsequent markets see this order immediately.
        st.active_orders.insert(
            client_order_id.clone(),
            TrackedOrder {
                client_order_id: client_order_id.clone(),
                order_id: None,
                symbol: symbol.clone(),
                side: side.clone(),
                price,
                qty,
                filled_qty: Decimal::ZERO,
                seen_trade_ids: HashSet::new(),
                reduce_only,
                state: LocalOrderState::PendingPlace,
                sent: false,
                place_sent_at: Instant::now(),
                cancel_sent_at: None,
                last_update_ms: now,
            },
        );
        let key = client_order_id.clone();
        if self
            .cmd_tx
            .send(ExecCommand::PlaceAlo {
                symbol,
                side,
                price,
                qty,
                client_order_id,
                reduce_only,
            })
            .is_err()
        {
            st.active_orders.remove(&key);
        }
    }

    pub fn send_cancel_order(
        &self,
        symbol: String,
        order_id: Option<String>,
        client_order_id: String,
        reason: &'static str,
    ) {
        let _ = self.cmd_tx.send(ExecCommand::CancelOrder {
            reason,
            symbol,
            order_id,
            client_order_id,
        });
    }

    pub fn send_cancel_all(&self, symbol: String) {
        let _ = self.cmd_tx.send(ExecCommand::CancelAll { symbol });
    }

    pub fn send_query_user_orders(&self, symbol: String) {
        let _ = self.cmd_tx.send(ExecCommand::QueryUserOrders { symbol });
    }

    pub fn send_force_resync(&self, reason: String) {
        let _ = self.cmd_tx.send(ExecCommand::ForceResync { reason });
    }

    pub fn send_shutdown(&self) {
        let _ = self.cmd_tx.send(ExecCommand::Shutdown);
    }
}

/// 启动 QFEX 私有交易 WS 协程（自动鉴权、开启 COD、首帧门控、FLAT 防卡死与 REDUCE_ONLY 自愈）
pub fn spawn_qfex_trade_ws_task(
    base_ws_url: String,
    creds: Credentials,
    target_symbols: Vec<String>,
    pilot: bool,
    counters: Arc<StrategyTelemetryCounters>,
    event_tx: broadcast::Sender<ExecEvent>,
) -> (QfexExecHandle, tokio::task::JoinHandle<()>) {
    let state = Arc::new(RwLock::new(AccountExecutionState::default()));
    let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel::<ExecCommand>();
    let handle = QfexExecHandle {
        state: Arc::clone(&state),
        cmd_tx,
    };

    let task = tokio::spawn(async move {
        let mut backoff_ms: u64 = 500;
        let mut shutdown = false;

        'session: while !shutdown {
            state.write().await.disconnect_with_audit(&event_tx);
            let connect_url = build_trade_ws_url(&base_ws_url, &creds.api_key);
            info!(
                url = %base_ws_url,
                api_key = %creds.masked_key(),
                "connecting QFEX private Trade WS"
            );

            match connect_async(&connect_url).await {
                Ok((mut ws, _)) => {
                    {
                        let mut st = state.write().await;
                        st.connected = true;
                    }

                    // 1. 立即发送 HMAC-SHA256 auth
                    let nonce = generate_nonce();
                    let ts = now_unix_secs();
                    let auth_msg =
                        match build_auth_message(&creds.api_key, &creds.api_secret, &nonce, ts) {
                            Ok(m) => m,
                            Err(e) => {
                                warn!(err = %e, "failed to build auth message");
                                break;
                            }
                        };
                    if let Err(e) = ws.send(Message::Text(auth_msg.to_string())).await {
                        warn!(err = %e, "failed to send auth frame");
                        sleep(Duration::from_millis(backoff_ms)).await;
                        continue;
                    }

                    // 2. 立即开启 Cancel-on-Disconnect 死人开关（红线 4）
                    let cod_msg = build_cancel_on_disconnect_msg(true);
                    if let Err(err) = ws.send(Message::Text(cod_msg.to_string())).await {
                        warn!(%err, "COD setup failed");
                        state.write().await.disconnect_with_audit(&event_tx);
                        sleep(Duration::from_millis(backoff_ms)).await;
                        continue;
                    }

                    // 3. 订阅私有频道（orders / balances / positions）
                    let sub_msg =
                        build_trade_subscribe_msg(&["order_responses", "balances", "positions"]);
                    if ws.send(Message::Text(sub_msg.to_string())).await.is_err() {
                        state.write().await.disconnect_with_audit(&event_tx);
                        sleep(Duration::from_millis(backoff_ms)).await;
                        continue;
                    }

                    // 4. 重连先补查目标标的订单/成交/撤单状态，避免误撤其他策略挂单并补齐掉线期间回报
                    for sym in &target_symbols {
                        let q = build_get_user_orders_msg(sym, 50, 0);
                        if ws.send(Message::Text(q.to_string())).await.is_err() {
                            state.write().await.disconnect_with_audit(&event_tx);
                            sleep(Duration::from_millis(backoff_ms)).await;
                            continue 'session;
                        }
                    }
                    // 仅对本策略已确认归属且需要清理的目标标的发撤单（共享账户下不盲目跨策略误撤）
                    if std::env::var("QFEX_SHARED_ACCOUNT_OWN_CANCEL_ONLY")
                        .ok()
                        .as_deref()
                        != Some("1")
                    {
                        for sym in &target_symbols {
                            let ca = build_cancel_all_orders_msg(sym);
                            if ws.send(Message::Text(ca.to_string())).await.is_err() {
                                state.write().await.disconnect_with_audit(&event_tx);
                                sleep(Duration::from_millis(backoff_ms)).await;
                                continue 'session;
                            }
                        }
                    }

                    let mut sync_tick = tokio::time::interval(Duration::from_millis(100));
                    let sync_start = Instant::now();
                    let mut syncing = true;
                    let rotate_sleep = tokio::time::sleep(Duration::from_secs(22 * 3600));
                    tokio::pin!(rotate_sleep);
                    let mut ping_interval = tokio::time::interval(Duration::from_secs(15));
                    ping_interval.tick().await;
                    let idle = tokio::time::sleep(Duration::from_secs(45));
                    tokio::pin!(idle);

                    loop {
                        tokio::select! {
                            _ = sync_tick.tick(), if syncing => {
                                let now = now_ms();
                                let mut st = state.write().await;
                                if st.try_finish_sync(now, &target_symbols) {
                                    syncing = false;
                                    backoff_ms = 500;
                                    if let Some(outage_ms) = st.last_sync_outage_ms {
                                        info!(
                                            outage_ms,
                                            retry_count = st.sync_retry_count,
                                            "QFEX private sync recovered"
                                        );
                                    }
                                } else if sync_start.elapsed() >= Duration::from_secs(15) {
                                    st.sync_retry_count += 1;
                                    let diag = st.sync_status_json(now, &target_symbols);
                                    if let Some(alert) = st.evaluate_sync_alert(now, &target_symbols, 60_000) {
                                        warn!(alert = %alert, "QFEX sync blocked alert");
                                    }
                                    warn!(
                                        sync_status = %diag,
                                        backoff_ms,
                                        "private snapshot incomplete; quotes blocked, restarting sync with backoff"
                                    );
                                    break;
                                }
                            }
                            _ = &mut rotate_sleep => {
                                info!("QFEX Trade WS reached 22h rotation; cancelling all & reconnecting");
                                for sym in &target_symbols {
                                    let _ = ws.send(Message::Text(build_cancel_all_orders_msg(sym).to_string())).await;
                                }
                                let _ = ws.close(None).await;
                                break;
                            }
                            _ = ping_interval.tick() => {
                                if let Err(e) = ws.send(Message::Ping(b"qfex-trade".to_vec())).await {
                                    warn!(err = %e, "QFEX Trade WS ping failed");
                                    break;
                                }
                            }
                            _ = &mut idle => {
                                warn!("QFEX Trade WS idle timeout (45s); reconnecting");
                                let _ = ws.close(None).await;
                                break;
                            }
                            cmd = cmd_rx.recv() => {
                                match cmd {
                                    None | Some(ExecCommand::Shutdown) => {
                                        info!("QFEX Trade WS received Shutdown; cancelling all open orders");
                                        for sym in &target_symbols {
                                            let _ = ws.send(Message::Text(build_cancel_all_orders_msg(sym).to_string())).await;
                                        }
                                        // Keep consuming private responses while cancellation is in flight.
                                        let deadline = tokio::time::sleep(Duration::from_secs(2));
                                        tokio::pin!(deadline);
                                        while !state.read().await.active_orders.is_empty() {
                                            tokio::select! {
                                                _ = &mut deadline => break,
                                                frame = ws.next() => match frame {
                                                    Some(Ok(Message::Text(text))) => {
                                                        if let Ok(value) = serde_json::from_str(&text) {
                                                            handle_trade_ws_message(&value, &state, &counters, &event_tx).await;
                                                        }
                                                    }
                                                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                                                    _ => {}
                                                }
                                            }
                                        }
                                        let outstanding = state.read().await.active_orders.len();
                                        if outstanding > 0 {
                                            warn!(outstanding, "shutdown cancellation unconfirmed");
                                        }
                                        let _ = ws.close(None).await;
                                        shutdown = true;
                                        break;
                                    }
                                    Some(ExecCommand::PlaceAlo { symbol, side, price, qty, client_order_id, reduce_only }) => {
                                        let msg = {
                                            let mut st = state.write().await;
                                            // Disconnect invalidates reservations. Never replay an old quote.
                                            let Some(order) = st.active_orders.get(&client_order_id) else { continue };
                                            let now = now_ms();
                                            // Recheck at dispatch, including queued commands crossing the cutoff.
                                            if !st.is_ready_to_quote(now)
                                                || (pilot && (!crate::config::PilotRule::allowed(now, reduce_only)
                                                    || price * qty > Decimal::from(15)
                                                    || (!reduce_only && !st.position_qty(&symbol).is_zero())))
                                                || order.place_sent_at.elapsed() > Duration::from_millis(250)
                                            {
                                                st.active_orders.remove(&client_order_id);
                                                continue;
                                            }
                                            match build_add_alo_order_msg(&symbol, &side, price, qty, &client_order_id, reduce_only) {
                                                Ok(msg) => {
                                                    let o = st.active_orders.get_mut(&client_order_id).unwrap();
                                                    o.sent = true;
                                                    o.place_sent_at = Instant::now();
                                                    msg
                                                },
                                                Err(e) => {
                                                    st.active_orders.remove(&client_order_id);
                                                    warn!(err = %e, symbol = %symbol, "invalid ALO order params");
                                                    continue;
                                                }
                                            }
                                        };
                                        if let Err(e) = ws.send(Message::Text(msg.to_string())).await {
                                            warn!(err = %e, "failed to send add_order");
                                            break;
                                        }
                                        state.write().await.stats.entry(symbol.clone()).or_default().sent += 1;
                                        let _ = event_tx.send(ExecEvent::OrderStateChanged(Box::new(OrderStateEvent {
                                            client_order_id,
                                            order_id: None,
                                            symbol,
                                            side,
                                            price,
                                            qty,
                                            filled_qty: Decimal::ZERO,
                                            reduce_only,
                                            status: "PENDING_PLACE".into(),
                                            ts_ms: now_ms(),
                                            reason: None,
                                        })));
                                    }
                                    Some(ExecCommand::CancelOrder { symbol, order_id, client_order_id, reason }) => {
                                        let (id_str, by_cid) = match order_id.as_deref() {
                                            Some(oid) => (oid, false),
                                            None => (client_order_id.as_str(), true),
                                        };
                                        let msg = build_cancel_order_msg(id_str, &symbol, by_cid);
                                        let now = now_ms();
                                        let cancel_ev = {
                                            let mut st = state.write().await;
                                            if let Some(o) = st.active_orders.get_mut(&client_order_id) {
                                                if o.state == LocalOrderState::PendingCancel { continue; }
                                                o.state = LocalOrderState::PendingCancel;
                                                o.cancel_sent_at = Some(Instant::now());
                                                o.last_update_ms = now;
                                                let age = o.place_sent_at.elapsed().as_millis() as u64;
                                                let ev = OrderStateEvent {
                                                    client_order_id: o.client_order_id.clone(),
                                                    order_id: o.order_id.clone(),
                                                    symbol: o.symbol.clone(),
                                                    side: o.side.clone(),
                                                    price: o.price,
                                                    qty: o.qty,
                                                    filled_qty: o.filled_qty,
                                                    reduce_only: o.reduce_only,
                                                    status: "PENDING_CANCEL".into(),
                                                    ts_ms: now,
                                                    reason: Some(reason.to_string()),
                                                };
                                                st.stats.entry(symbol.clone()).or_default().cancel(reason, age);
                                                ev
                                            } else { continue; }
                                        };
                                        if let Err(e) = ws.send(Message::Text(msg.to_string())).await {
                                            warn!(err = %e, "failed to send cancel_order");
                                            break;
                                        }
                                        let _ = event_tx.send(ExecEvent::OrderStateChanged(Box::new(cancel_ev)));
                                    }
                                    Some(ExecCommand::CancelAll { symbol }) => {
                                        let msg = build_cancel_all_orders_msg(&symbol);
                                        if let Err(e) = ws.send(Message::Text(msg.to_string())).await {
                                            warn!(err = %e, "failed to send cancel_all_orders");
                                            break;
                                        }
                                    }
                                    Some(ExecCommand::QueryUserOrders { symbol }) => {
                                        let msg = build_get_user_orders_msg(&symbol, 50, 0);
                                        if let Err(e) = ws.send(Message::Text(msg.to_string())).await {
                                            warn!(err = %e, "failed to send get_user_orders");
                                            break;
                                        }
                                    }
                                    Some(ExecCommand::ForceResync { reason }) => {
                                        warn!(reason = %reason, "QFEX Trade WS forcing cancel-all & reconnect resync");
                                        for sym in &target_symbols {
                                            let _ = ws.send(Message::Text(build_cancel_all_orders_msg(sym).to_string())).await;
                                        }
                                        sleep(Duration::from_millis(250)).await;
                                        let _ = ws.close(None).await;
                                        break;
                                    }
                                }
                            }
                            msg = ws.next() => {
                                idle.as_mut().reset(tokio::time::Instant::now() + Duration::from_secs(45));
                                match msg {
                                    Some(Ok(Message::Text(txt))) => {
                                        if let Ok(val) = serde_json::from_str::<Value>(&txt) {
                                            let (need_resync_sym, retry_cancel) = handle_trade_ws_message(
                                                &val,
                                                &state,
                                                &counters,
                                                &event_tx,
                                            )
                                            .await;
                                            if let Some((sym, oid, cid)) = retry_cancel {
                                                info!(
                                                    symbol = %sym,
                                                    order_id = %oid,
                                                    client_order_id = %cid,
                                                    "order ACK arrived while PendingCancel; resending cancel_order by order_id"
                                                );
                                                state.write().await.stats.entry(sym.clone()).or_default().cancel_retries += 1;
                                                let cancel_msg = build_cancel_order_msg(&oid, &sym, false);
                                                if let Err(e) = ws.send(Message::Text(cancel_msg.to_string())).await {
                                                    warn!(err = %e, "failed to resend cancel_order after late ACK");
                                                    break;
                                                }
                                            }
                                            if need_resync_sym.is_some() {
                                                // A flat account may not receive a position frame on resubscribe.
                                                // Cancel and restart the full initial sync instead.
                                                for sym in &target_symbols {
                                                    let _ = ws.send(Message::Text(build_cancel_all_orders_msg(sym).to_string())).await;
                                                }
                                                break;
                                            }
                                        }
                                    }
                                    Some(Ok(Message::Ping(p))) => {
                                        let _ = ws.send(Message::Pong(p)).await;
                                    }
                                    Some(Ok(Message::Pong(_))) => {
                                        debug!("QFEX Trade WS pong");
                                    }
                                    Some(Ok(Message::Close(f))) => {
                                        warn!(frame = ?f, "QFEX Trade WS closed by server");
                                        break;
                                    }
                                    Some(Err(e)) => {
                                        warn!(err = %e, "QFEX Trade WS read error");
                                        break;
                                    }
                                    None => {
                                        warn!("QFEX Trade WS stream ended");
                                        break;
                                    }
                                    _ => {}
                                }
                            }
                        }
                    }
                }
                Err(e) => {
                    warn!(err = %e, backoff_ms, "QFEX Trade WS connect failed");
                }
            }

            state.write().await.disconnect_with_audit(&event_tx);
            if !shutdown {
                sleep(Duration::from_millis(backoff_ms)).await;
                backoff_ms = (backoff_ms * 2).min(30_000);
            }
        }
    });

    (handle, task)
}

fn is_reduce_rejection(reason: &str) -> bool {
    reason
        .to_ascii_uppercase()
        .replace(' ', "_")
        .contains("REDUCE_ONLY")
}

async fn handle_trade_ws_message(
    val: &Value,
    state: &Arc<RwLock<AccountExecutionState>>,
    counters: &Arc<StrategyTelemetryCounters>,
    event_tx: &broadcast::Sender<ExecEvent>,
) -> (Option<String>, Option<(String, String, String)>) {
    let now = now_ms();
    match parse_trade_ws_event(val) {
        TradeWsEvent::Authenticated(ok) => {
            let mut st = state.write().await;
            st.authenticated = ok;
            info!(authenticated = ok, "QFEX Trade WS auth response");
            (None, None)
        }
        TradeWsEvent::Subscribed(ch) => {
            let mut st = state.write().await;
            match ch.as_str() {
                "order_responses" => st.sub_orders = true,
                "balances" => st.sub_balances = true,
                "positions" => {
                    st.sub_positions = true;
                    // 若账户为空仓可能不推某标的 position_response，给 1200ms 首帧快照接收窗口后放行
                    if st.positions_sync_ready_at_ms == 0 {
                        st.positions_sync_ready_at_ms = now.saturating_add(1_200);
                    }
                }
                _ => {}
            }
            info!(channel = %ch, "QFEX Trade WS subscribed");
            (None, None)
        }
        TradeWsEvent::BalanceResponse(bal) => {
            let eq = bal.total_equity_usd();
            let mut st = state.write().await;
            st.balances_synced = true;
            st.balance = Some(bal);
            debug!(equity_usd = ?eq, "updated QFEX balance snapshot");
            // 缺失/不可解析的 available_balance 绝不当作 0 权益触发永久止损锁死；
            // is_ready_to_quote 已经会在 equity 为 None 时暂停报价。
            if let Some(valid_eq) = eq {
                let _ = event_tx.send(ExecEvent::AccountUpdated(valid_eq));
            } else {
                warn!("QFEX balance frame missing parseable available_balance; skipping stop-loss update");
            }
            (None, None)
        }
        TradeWsEvent::PositionResponse(pos) => {
            let mut st = state.write().await;
            if !st.initial_sync_complete {
                if pos.open_orders.is_some_and(|n| n > 0) || pos.open_quantity.is_some_and(|q| !q.is_zero()) {
                    st.snapshot_open_orders.insert(pos.symbol.clone());
                } else if pos.open_orders == Some(0) {
                    st.snapshot_open_orders.remove(&pos.symbol);
                }
                st.snapshot_margins.insert(pos.symbol.clone(), if pos.position.is_zero() {
                    Some(Decimal::ZERO)
                } else {
                    pos.margin_alloc.filter(|m| *m > Decimal::ZERO)
                });
            }
            let synced = st.initial_sync_complete;
            let audit = st.audits.entry(pos.symbol.clone()).or_default();
            audit.exchange = pos.position;
            if synced {
                audit.compare(now);
            }
            let entry = st.positions.entry(pos.symbol.clone()).or_default();
            entry.average_price = pos.average_price;
            entry.update_qty(pos.position, now);
            debug!(
                symbol = %pos.symbol,
                position = %pos.position,
                open_orders = ?pos.open_orders,
                "updated QFEX position snapshot"
            );
            (None, None)
        }
        TradeWsEvent::ParseWarning(msg) => {
            // 红线 1：解析失败显式打 WARN，绝不静默丢弃
            warn!(detail = %msg, "QFEX Trade WS payload parse warning");
            (None, None)
        }
        TradeWsEvent::OrderResponse(ord) => {
            let status_up = ord.status.to_ascii_uppercase();
            let is_fill_frame = ord.trade_id.is_some()
                || status_up.contains("FILL")
                || status_up.contains("PARTIAL")
                || ord
                    .quantity
                    .zip(ord.quantity_remaining)
                    .is_some_and(|(q, r)| q > r);
            if is_fill_frame {
                info!(
                    symbol = ?ord.symbol,
                    status = %ord.status,
                    side = ?ord.side,
                    price = ?ord.price,
                    qty = ?ord.quantity,
                    qty_rem = ?ord.quantity_remaining,
                    reduce_only = ord.reduce_only,
                    order_id = ?ord.order_id,
                    cid = ?ord.client_order_id,
                    trade_id = ?ord.trade_id,
                    raw = %sanitize_for_schema_log(val),
                    "QFEX fill/partial order_response frame"
                );
            }
            let (retry_cancel, resync) =
                apply_order_response(&ord, state, event_tx, now, false).await;
            if resync {
                return (Some(ord.symbol.unwrap_or_default()), retry_cancel);
            }
            if status_up.contains("REJECT")
                && ord
                    .rejection_reason
                    .as_deref()
                    .is_some_and(is_reduce_rejection)
            {
                counters.reduce_only_resyncs.fetch_add(1, Ordering::Relaxed);
                state.write().await.sub_positions = false;
                return (Some(ord.symbol.unwrap_or_default()), retry_cancel);
            }
            (None, retry_cancel)
        }
        TradeWsEvent::UserOrdersSnapshot(orders) => {
            // A scoped, paginated response cannot prove absence for any other order.
            // Only process positive matches, including terminal and partial-fill updates.
            // Never auto-mark unknown/unconfirmed orders as cancelled.
            let mut resync = None;
            let mut retry = None;
            let mut seen_symbols: HashMap<String, (bool, bool)> = HashMap::new();
            for order in orders {
                let status_up = order.status.to_ascii_uppercase();
                let live_partial = status_up == "FILLED"
                    && order.quantity_remaining.is_some_and(|r| r > Decimal::ZERO);
                let is_open_like = live_partial
                    || matches!(
                        status_up.as_str(),
                        "ACK"
                            | "ACCEPTED"
                            | "OPEN"
                            | "NEW"
                            | "PARTIALLY_FILLED"
                            | "PARTIAL"
                            | "PARTIAL_FILL"
                    );
                let is_terminal = !live_partial
                    && matches!(
                        status_up.as_str(),
                        "FILLED" | "CANCELLED" | "CANCELED" | "EXPIRED" | "REJECTED"
                    );
                let is_own = AccountExecutionState::is_own_client_order_id(
                    order.client_order_id.as_deref(),
                );
                if let Some(ref sym) = order.symbol {
                    let entry = seen_symbols.entry(sym.clone()).or_insert((false, false));
                    if is_open_like {
                        if is_own {
                            entry.0 = true;
                        } else {
                            entry.1 = true;
                        }
                    }
                }
                let (known, terminal_tail, was_unconfirmed) = {
                    let mut st = state.write().await;
                    let active = st.active_orders.values().any(|o| {
                        order.client_order_id.as_ref() == Some(&o.client_order_id)
                            || (order.order_id.is_some() && o.order_id == order.order_id)
                    });
                    let unconf_key = order
                        .client_order_id
                        .clone()
                        .filter(|cid| st.unconfirmed_orders.contains_key(cid))
                        .or_else(|| {
                            order.order_id.as_ref().and_then(|oid| {
                                st.unconfirmed_orders
                                    .iter()
                                    .find(|(_, v)| v.order_id.as_deref() == Some(oid.as_str()))
                                    .map(|(k, _)| k.clone())
                            })
                        });
                    if is_terminal {
                        if let Some(ref uk) = unconf_key {
                            st.unconfirmed_orders.remove(uk);
                        }
                    }
                    let partial = st.get_recent_filled(
                        order.client_order_id.as_deref(),
                        order.order_id.as_deref(),
                    ) > Decimal::ZERO;
                    (
                        active,
                        partial
                            && matches!(
                                status_up.as_str(),
                                "FILLED" | "CANCELLED" | "CANCELED" | "EXPIRED"
                            ),
                        unconf_key.is_some(),
                    )
                };
                if known || was_unconfirmed || (terminal_tail && !live_partial) {
                    let (cancel, recovered) =
                        apply_order_response(&order, state, event_tx, now, true).await;
                    if cancel.is_some() {
                        if retry.is_some() {
                            state.write().await.sub_orders = false;
                            resync = Some(order.symbol.clone().unwrap_or_default());
                        }
                        retry = cancel;
                    }
                    if recovered {
                        resync = Some(order.symbol.unwrap_or_default());
                    }
                } else if is_open_like && is_own {
                    warn!("untracked active bot order; cancelling and resyncing");
                    state.write().await.sub_orders = false;
                    resync = Some(order.symbol.unwrap_or_default());
                }
            }
            if !seen_symbols.is_empty() {
                let mut st = state.write().await;
                for (sym, (has_own_open, has_foreign_open)) in seen_symbols {
                    st.mark_orders_verified_for_symbol(&sym, has_own_open, has_foreign_open);
                }
            }
            (resync, retry)
        }
        TradeWsEvent::Error(err) => {
            let combined = format!("{}: {}", err.code, err.message);
            let operation = val
                .get("err")
                .or_else(|| val.get("error"))
                .and_then(|e| e.pointer("/incoming_message/type"))
                .and_then(Value::as_str);
            if matches!(
                operation,
                Some("cancel_on_disconnect" | "cancel_all_orders")
            ) {
                warn!(?operation, %combined, "protective command rejected; blocking quotes");
                state.write().await.sub_orders = false;
                return (Some(err.incoming_symbol.unwrap_or_default()), None);
            }
            warn!(
                code = %err.code,
                message = %err.message,
                symbol = ?err.incoming_symbol,
                cid = ?err.incoming_client_order_id,
                "QFEX Trade WS error"
            );
            let _ = event_tx.send(ExecEvent::Rejected {
                symbol: err.incoming_symbol.clone(),
                reason: combined.clone(),
            });

            // 清理对应挂单：add_order 失败时无论本地处于 PendingPlace 还是已被抢先标为 PendingCancel 都应立即移除
            if let Some(cid) = &err.incoming_client_order_id {
                let is_add_order_err = err
                    .incoming_type
                    .as_deref()
                    .is_some_and(|t| t.eq_ignore_ascii_case("add_order"));
                let removed = {
                    let mut st = state.write().await;
                    if st.active_orders.get(cid).is_some_and(|o| {
                        o.state == LocalOrderState::PendingPlace
                            || (is_add_order_err && o.state == LocalOrderState::PendingCancel)
                    }) {
                        if let Some(o) = st.active_orders.remove(cid) {
                            st.stats
                                .entry(o.symbol.clone())
                                .or_default()
                                .finish("REJECTED", o.place_sent_at.elapsed().as_millis() as u64);
                            Some(o)
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                };
                if let Some(o) = removed {
                    let _ = event_tx.send(ExecEvent::OrderStateChanged(Box::new(OrderStateEvent {
                        client_order_id: o.client_order_id,
                        order_id: o.order_id,
                        symbol: o.symbol,
                        side: o.side,
                        price: o.price,
                        qty: o.qty,
                        filled_qty: o.filled_qty,
                        reduce_only: o.reduce_only,
                        status: "REJECTED".into(),
                        ts_ms: now,
                        reason: Some(combined.clone()),
                    })));
                }
            }

            if is_reduce_rejection(&combined) {
                counters.reduce_only_resyncs.fetch_add(1, Ordering::Relaxed);
                state.write().await.sub_positions = false;
                return (Some(err.incoming_symbol.unwrap_or_default()), None);
            }
            (None, None)
        }
        TradeWsEvent::Other => {
            let text_lc = val.to_string().to_ascii_lowercase();
            if text_lc.contains("fill")
                || text_lc.contains("trade_id")
                || text_lc.contains("partial")
                || text_lc.contains("execution")
            {
                warn!(
                    raw = %sanitize_for_schema_log(val),
                    "unhandled Trade WS frame containing fill/trade keywords"
                );
            }
            (None, None)
        }
    }
}

// Only a FILLED status can supply an omitted remaining quantity.
fn cumulative_fill(total: Decimal, remaining: Option<Decimal>, status: &str) -> Option<Decimal> {
    if total <= Decimal::ZERO {
        return None;
    }
    match remaining {
        Some(q) if q >= Decimal::ZERO && q <= total => Some(total - q),
        None if status == "FILLED" => Some(total),
        _ => None,
    }
}

async fn apply_order_response(
    ord: &OrderResponseEvent,
    state: &Arc<RwLock<AccountExecutionState>>,
    event_tx: &broadcast::Sender<ExecEvent>,
    now: u64,
    from_snapshot: bool,
) -> (Option<(String, String, String)>, bool) {
    let status_up = ord.status.to_ascii_uppercase();
    let mut st = state.write().await;

    // 定位本地跟踪订单（优先 client_order_id，其次 order_id）
    let key = ord
        .client_order_id
        .clone()
        .filter(|cid| st.active_orders.contains_key(cid))
        .or_else(|| {
            ord.order_id.as_ref().and_then(|oid| {
                st.active_orders
                    .iter()
                    .find(|(_, v)| v.order_id.as_deref() == Some(oid.as_str()))
                    .map(|(k, _)| k.clone())
            })
        });

    // Tokyo mainnet FILLED carries the size of ONE trade, even if leaves > size.
    // A cancellation or order query instead describes cumulative progress. Taking
    // the higher watermark prevents a delayed execution duplicating a snapshot.
    let execution = !from_snapshot && status_up == "FILLED" && ord.trade_id.is_some();
    let mut execution_total = None;
    if execution {
        let tid = ord.trade_id.as_deref().unwrap();
        if st.seen_trade_ids.contains(tid) {
            return (None, false);
        }
        let tracked = key.as_ref().and_then(|k| st.active_orders.get(k));
        let cid = key.as_deref().or(ord.client_order_id.as_deref());
        let oid = ord
            .order_id
            .as_deref()
            .or_else(|| tracked.and_then(|o| o.order_id.as_deref()));
        if tracked.is_none() {
            let ours = cid.is_some_and(|id| id.starts_with("qf-"))
                || oid.is_some_and(|id| st.recent_order_filled.contains_key(id));
            if !ours {
                return (None, false);
            }
            if ord.symbol.is_none()
                || !ord.price.is_some_and(|p| p > Decimal::ZERO)
                || !ord.side.as_deref().is_some_and(|s| {
                    s.eq_ignore_ascii_case("BUY") || s.eq_ignore_ascii_case("SELL")
                })
            {
                warn!(%tid,"invalid tail execution; resync required");
                st.sub_orders = false;
                return (None, true);
            }
        }
        let Some(qty) = ord.quantity.filter(|q| *q > Decimal::ZERO) else {
            warn!(%tid,"missing or invalid execution quantity; resync required");
            st.sub_orders = false;
            return (None, true);
        };
        let prior = [cid, oid]
            .into_iter()
            .flatten()
            .filter_map(|id| st.executions.get(id))
            .copied()
            .max()
            .unwrap_or_default();
        let total = prior + qty;
        if ord.quantity_remaining.is_some_and(|q| q < Decimal::ZERO)
            || tracked.is_some_and(|o| total > o.qty)
        {
            warn!(%tid, %total, "inconsistent execution quantity; resync required");
            st.sub_orders = false;
            return (None, true);
        }
        let ids = [cid.map(str::to_owned), oid.map(str::to_owned)];
        let booked = st.get_recent_filled(cid, oid);
        st.set_recent_filled(ids[0].as_deref(), ids[1].as_deref(), booked);
        for id in ids.into_iter().flatten() {
            st.executions.insert(id, total);
        }
        if total <= booked {
            st.mark_trade_id_seen(tid);
        }
        execution_total = Some(total);
    }

    let mut emit_fill: Option<FillRecord> = None;
    let mut emit_order_state: Option<OrderStateEvent> = None;
    let mut emit_rtt: Option<(ExecOpKind, bool, f64)> = None;
    let mut remove_key = false;
    let mut retry_cancel: Option<(String, String, String)> = None;
    let mut filled_update: Option<(Option<String>, Option<String>, Decimal)> = None;

    if let Some(ref k) = key {
        let mut seen_tid_candidate: Option<(String, Decimal, OrderResponseEvent, TrackedOrder)> =
            None;
        {
            let st_inner = &mut *st;
            let active_orders = &mut st_inner.active_orders;
            if let Some(tracked) = active_orders.get_mut(k) {
                if let Some(oid) = &ord.order_id {
                    tracked.order_id = Some(oid.clone());
                }
                if tracked.state == LocalOrderState::Open {
                    tracked.last_update_ms = now;
                }

                // 检测成交增量（quantity - quantity_remaining 或 FILLED）
                let total_q = ord.quantity.unwrap_or(tracked.qty);
                if let Some(cum_filled) = execution_total
                    .or_else(|| cumulative_fill(total_q, ord.quantity_remaining, &status_up))
                {
                    let fill_qty = cum_filled - tracked.filled_qty;
                    if fill_qty > Decimal::ZERO {
                        let tid = ord.trade_id.clone().unwrap_or_else(|| {
                            format!(
                                "{}-{}",
                                tracked
                                    .order_id
                                    .as_deref()
                                    .unwrap_or(&tracked.client_order_id),
                                cum_filled.normalize()
                            )
                        });
                        if tracked.seen_trade_ids.insert(tid.clone()) {
                            tracked.filled_qty = cum_filled.max(tracked.filled_qty + fill_qty);
                            seen_tid_candidate =
                                Some((tid, fill_qty, ord.clone(), tracked.clone()));
                            filled_update = Some((
                                Some(tracked.client_order_id.clone()),
                                tracked.order_id.clone(),
                                tracked.filled_qty,
                            ));
                        }
                    }
                }

                if (status_up == "FILLED"
                    && ord.quantity_remaining.is_some_and(|r| r > Decimal::ZERO))
                    || matches!(
                    status_up.as_str(),
                    "ACK"
                        | "NEW"
                        | "OPEN"
                        | "ACCEPTED"
                        | "PARTIALLY_FILLED"
                        | "PARTIAL"
                        | "PARTIAL_FILL"
                ) {
                    if tracked.state == LocalOrderState::PendingPlace {
                        let rtt_ms = tracked.place_sent_at.elapsed().as_secs_f64() * 1000.0;
                        emit_rtt = Some((ExecOpKind::AddOrder, true, rtt_ms));
                        tracked.state = LocalOrderState::Open;
                        tracked.last_update_ms = now;
                    } else if tracked.state == LocalOrderState::PendingCancel {
                        // PendingPlace 期间已发过撤单，现在晚到 ACK 拿到真实 order_id，立即补发一次按 order_id 撤单
                        if let Some(oid) = tracked.order_id.clone() {
                            tracked.cancel_sent_at = Some(Instant::now());
                            // A retry must not extend the original pending timeout.
                            retry_cancel = Some((
                                tracked.symbol.clone(),
                                oid,
                                tracked.client_order_id.clone(),
                            ));
                        }
                    }
                } else if (status_up.contains("CANCEL") && !status_up.contains("REJECT"))
                    || status_up == "EXPIRED"
                {
                    if let Some(t_c) = tracked.cancel_sent_at {
                        let rtt_ms = t_c.elapsed().as_secs_f64() * 1000.0;
                        emit_rtt = Some((ExecOpKind::CancelOrder, true, rtt_ms));
                    }
                    remove_key = true;
                } else if status_up == "FILLED" {
                    remove_key = true;
                } else if status_up.contains("REJECT") && !status_up.contains("CANCEL") {
                    if tracked.state == LocalOrderState::PendingPlace {
                        let rtt_ms = tracked.place_sent_at.elapsed().as_secs_f64() * 1000.0;
                        emit_rtt = Some((ExecOpKind::AddOrder, false, rtt_ms));
                    }
                    remove_key = true;
                }

                let persisted_status = if remove_key {
                    if status_up.contains("CANCEL") && !status_up.contains("REJECT") {
                        Some("CANCELLED")
                    } else if status_up == "EXPIRED" {
                        Some("EXPIRED")
                    } else if status_up == "FILLED" {
                        Some("FILLED")
                    } else if status_up.contains("REJECT") && !status_up.contains("CANCEL") {
                        Some("REJECTED")
                    } else {
                        None
                    }
                } else if tracked.filled_qty > Decimal::ZERO {
                    Some("PARTIALLY_FILLED")
                } else if tracked.state == LocalOrderState::Open {
                    Some("OPEN")
                } else if tracked.state == LocalOrderState::PendingCancel {
                    Some("PENDING_CANCEL")
                } else {
                    None
                };
                if let Some(status_str) = persisted_status {
                    emit_order_state = Some(OrderStateEvent {
                        client_order_id: tracked.client_order_id.clone(),
                        order_id: tracked.order_id.clone(),
                        symbol: tracked.symbol.clone(),
                        side: tracked.side.clone(),
                        price: tracked.price,
                        qty: tracked.qty,
                        filled_qty: tracked.filled_qty,
                        reduce_only: tracked.reduce_only,
                        status: status_str.to_string(),
                        ts_ms: now,
                        reason: ord.rejection_reason.clone(),
                    });
                }
            }
        }
        if let Some((tid, fill_qty, ord_c, tracked_snap)) = seen_tid_candidate {
            if st.mark_trade_id_seen(&tid) {
                let is_maker = ord_c
                    .order_type
                    .as_deref()
                    .map(|t| t.eq_ignore_ascii_case("ALO") || t.eq_ignore_ascii_case("LIMIT"))
                    .unwrap_or(true);
                emit_fill = Some(FillRecord {
                    context: Default::default(),
                    from_snapshot,
                    trade_id: tid,
                    order_id: tracked_snap.order_id.unwrap_or_default(),
                    client_order_id: tracked_snap.client_order_id,
                    symbol: tracked_snap.symbol,
                    side: ord_c.side.unwrap_or(tracked_snap.side),
                    price: ord_c.price.unwrap_or(tracked_snap.price),
                    qty: fill_qty,
                    fee_usd: Decimal::ZERO, // QFEX Maker 0 bps
                    is_maker,
                    reduce_only: ord_c.reduce_only || tracked_snap.reduce_only,
                });
            }
        }
    } else if from_snapshot
        || matches!(
            status_up.as_str(),
            "FILLED" | "PARTIALLY_FILLED" | "PARTIAL" | "PARTIAL_FILL"
        )
        || (ord.trade_id.is_some()
            && ord.quantity.is_some()
            && ord.quantity_remaining.is_some()
            && ord.quantity.unwrap() > ord.quantity_remaining.unwrap())
    {
        // 尾单兜底补录：订单已因撤单/重连离开 active_orders，但交易所仍推送了未记账成交
        if let (Some(sym), Some(side), Some(price), Some(total_q)) = (
            ord.symbol.clone(),
            ord.side.clone(),
            ord.price,
            ord.quantity,
        ) {
            // Never infer a full execution from a partial update with missing leaves.
            let Some(cum_filled) = execution_total
                .or_else(|| cumulative_fill(total_q, ord.quantity_remaining, &status_up))
            else {
                warn!(order_id = ?ord.order_id, "ambiguous tail quantity; skipping fill");
                return (None, false);
            };
            let known_id = ord.order_id.as_ref().is_some_and(|id| st.recent_order_filled.contains_key(id));
            if !known_id && !ord.client_order_id.as_deref().is_some_and(|id| id.starts_with("qf-")) {
                return (None, false);
            }
            let side = side.to_ascii_uppercase();
            if price <= Decimal::ZERO || !matches!(side.as_str(), "BUY" | "SELL") {
                return (None, false);
            }
            let prev_filled =
                st.get_recent_filled(ord.client_order_id.as_deref(), ord.order_id.as_deref());
            let fill_qty = (cum_filled - prev_filled).max(Decimal::ZERO);
            if fill_qty > Decimal::ZERO {
                let tid = ord.trade_id.clone().unwrap_or_else(|| {
                    format!(
                        "{}-{}",
                        ord.order_id
                            .as_deref()
                            .or(ord.client_order_id.as_deref())
                            .unwrap_or("untracked"),
                        cum_filled.normalize()
                    )
                });
                if st.mark_trade_id_seen(&tid) {
                    filled_update = Some((
                        ord.client_order_id.clone(),
                        ord.order_id.clone(),
                        cum_filled,
                    ));
                    let is_maker = ord
                        .order_type
                        .as_deref()
                        .map(|t| t.eq_ignore_ascii_case("ALO") || t.eq_ignore_ascii_case("LIMIT"))
                        .unwrap_or(true);
                    info!(
                        symbol = %sym,
                        side = %side,
                        price = %price,
                        qty = %fill_qty,
                        cum_filled = %cum_filled,
                        prev_filled = %prev_filled,
                        trade_id = %tid,
                        "recovered untracked/tail order fill outside active_orders"
                    );
                    emit_fill = Some(FillRecord {
                        context: Default::default(),
                        from_snapshot,
                        trade_id: tid,
                        order_id: ord.order_id.clone().unwrap_or_default(),
                        client_order_id: ord.client_order_id.clone().unwrap_or_default(),
                        symbol: sym,
                        side,
                        price,
                        qty: fill_qty,
                        fee_usd: Decimal::ZERO,
                        is_maker,
                        reduce_only: ord.reduce_only,
                    });
                }
            }
        }
    }

    // Legacy PARTIAL aliases use cumulative quantity minus leaves.
    if !from_snapshot && status_up.starts_with("PARTIAL") && ord.trade_id.is_some() {
        if let Some((cid, oid, cum)) = &filled_update {
            for id in [cid, oid].into_iter().flatten() {
                st.executions.insert(id.clone(), *cum);
            }
        }
    }
    let first_fill = key
        .as_ref()
        .and_then(|k| st.active_orders.get(k))
        .zip(emit_fill.as_ref())
        .is_some_and(|(o, fill)| o.sent && o.filled_qty == fill.qty);
    if let Some((cid, oid, cum)) = filled_update {
        st.set_recent_filled(cid.as_deref(), oid.as_deref(), cum);
    }

    let recovered = from_snapshot && emit_fill.is_some();
    if let Some(mut fill) = emit_fill {
        fill.context.received_ms = now;
        if let Some(order) = key.as_ref().and_then(|k| st.active_orders.get(k)) {
            if !recovered {
                fill.context.age_ms = Some(order.place_sent_at.elapsed().as_millis() as u64);
                fill.context.cancel_pending = Some(order.state == LocalOrderState::PendingCancel);
            }
        }
        let stats = st.stats.entry(fill.symbol.clone()).or_default();
        stats.fills += 1;
        stats.filled_orders += u64::from(first_fill);
        stats.cancel_pending_fills += u64::from(fill.context.cancel_pending == Some(true));
        stats.unknown_age_fills += u64::from(fill.context.age_ms.is_none());
        if recovered {
            // The account snapshot may already include this historical execution.
            st.sub_positions = false;
            warn!(symbol = %fill.symbol, trade_id = %fill.trade_id, qty = %fill.qty,
                "recovered fill from order query; blocking quotes until fresh account sync");
        } else {
            // 乐观更新本地仓位，随后由交易所 position_response 精确覆盖
            let signed_delta = if fill.side.eq_ignore_ascii_case("BUY") {
                fill.qty
            } else {
                -fill.qty
            };
            let holding = st.position_holding_secs(&fill.symbol, now);
            let synced = st.initial_sync_complete;
            let audit = st.audits.entry(fill.symbol.clone()).or_default();
            let before = audit.ledger;
            let after = before + signed_delta;
            audit.ledger = after;
            audit.last_fill = Some((fill.client_order_id.clone(), fill.trade_id.clone()));
            if synced {
                audit.compare(now);
                fill.context.before = Some(before);
                fill.context.after = Some(after);
                fill.context.holding_secs = Some(holding);
            }
            let exchange_confirmed = audit.exchange == after;
            // A position update can precede the corresponding order response.
            let entry = st.positions.entry(fill.symbol.clone()).or_default();
            let next_qty = if synced && (exchange_confirmed || entry.qty == after) {
                after
            } else {
                entry.qty + signed_delta
            };
            entry.update_qty(next_qty, now);
            info!(
                symbol = %fill.symbol,
                side = %fill.side,
                price = %fill.price,
                qty = %fill.qty,
                est_pos = %next_qty,
                "QFEX order fill recorded"
            );
        }
        let _ = event_tx.send(ExecEvent::Fill(Box::new(fill)));
    }

    if remove_key {
        if let Some(k) = key {
            if let Some(o) = st.active_orders.remove(&k) {
                st.stats
                    .entry(o.symbol)
                    .or_default()
                    .finish(&status_up, o.place_sent_at.elapsed().as_millis() as u64);
            }
        }
    }

    drop(st);

    if let Some(order_ev) = emit_order_state {
        let _ = event_tx.send(ExecEvent::OrderStateChanged(Box::new(order_ev)));
    }
    if let Some((op, ok, rtt_ms)) = emit_rtt {
        let _ = event_tx.send(ExecEvent::Rtt { op, ok, rtt_ms });
    }
    if status_up.contains("REJECT") {
        let _ = event_tx.send(ExecEvent::Rejected {
            symbol: ord.symbol.clone(),
            reason: ord
                .rejection_reason
                .clone()
                .unwrap_or_else(|| ord.status.clone()),
        });
    }
    (retry_cancel, recovered)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    async fn fixture() -> (QfexExecHandle, mpsc::UnboundedReceiver<ExecCommand>) {
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let state = Arc::new(RwLock::new(AccountExecutionState {
            connected: true,
            authenticated: true,
            sub_orders: true,
            sub_positions: true,
            sub_balances: true,
            positions_sync_ready_at_ms: 1,
            initial_sync_complete: true,
            ..Default::default()
        }));
        let (tx, _) = broadcast::channel(8);
        handle_trade_ws_message(
            &json!({"balance_response":{"available_balance":100}}),
            &state,
            &Arc::default(),
            &tx,
        )
        .await;
        let handle = QfexExecHandle { state, cmd_tx };
        for symbol in ["MSTR", "NBIS"] {
            handle
                .send_place_alo(
                    symbol.into(),
                    "BUY".into(),
                    10.into(),
                    2.into(),
                    format!("qf-{symbol}"),
                    false,
                )
                .await;
        }
        (handle, cmd_rx)
    }

    #[tokio::test]
    async fn sync_requires_covered_positions_and_no_outstanding_orders() {
        let (handle, _rx) = fixture().await;
        let symbols = ["MSTR".into(), "NBIS".into()];
        let (tx, _) = broadcast::channel(8);
        {
            let mut st = handle.state.write().await;
            st.initial_sync_complete = false;
            st.active_orders.clear();
            assert!(!st.try_finish_sync(now_ms(), &symbols));
            assert!(st.positions_snapshot(&symbols)["NBIS"]["qty"].is_null());
        }
        for (msg, ready) in [
            (json!({"balance_response":{"available_balance":90,"order_margin":0,"position_margin":10}}), false),
            (json!({"position_response":{"symbol":"NBIS","position":1,"margin_alloc":10,"open_orders":1}}), false),
            (json!({"balance_response":{"available_balance":89,"order_margin":1,"position_margin":10}}), false),
            (json!({"position_response":{"symbol":"NBIS","position":1,"margin_alloc":10,"open_orders":0}}), false),
            (json!({"balance_response":{"available_balance":90,"order_margin":0,"position_margin":10}}), true),
        ] {
            handle_trade_ws_message(&msg, &handle.state, &Arc::default(), &tx).await;
            assert_eq!(handle.state.write().await.try_finish_sync(now_ms(), &symbols), ready);
        }
    }

    #[tokio::test]
    async fn explicit_flat_can_sync_without_position_frames() {
        let (handle, _rx) = fixture().await;
        let mut st = handle.state.write().await;
        st.initial_sync_complete = false;
        st.active_orders.clear();
        let bal = st.balance.as_mut().unwrap();
        bal.order_margin = Some(Decimal::ZERO);
        bal.position_margin = Some(Decimal::ZERO);
        assert!(!st.try_finish_sync(0, &["MSTR".into()]));
        assert!(st.try_finish_sync(1, &["MSTR".into()]));
        st.disconnect();
        assert!(!st.try_finish_sync(now_ms(), &["MSTR".into()]));
    }

    #[test]
    fn ambiguous_partial_never_means_full_execution() {
        assert_eq!(cumulative_fill(2.into(), None, "PARTIALLY_FILLED"), None);
        assert_eq!(cumulative_fill(2.into(), Some((-1).into()), "FILLED"), None);
        assert_eq!(cumulative_fill(2.into(), Some(3.into()), "OPEN"), None);
        assert_eq!(cumulative_fill(2.into(), None, "FILLED"), Some(2.into()));
    }

    #[test]
    fn cumulative_cache_keeps_high_water_mark_on_replays() {
        let mut st = AccountExecutionState::default();
        st.set_recent_filled(Some("qf-test"), Some("oid"), 2.into());
        for _ in 0..3000 {
            st.set_recent_filled(Some("qf-test"), None, 1.into());
        }
        assert_eq!(st.get_recent_filled(None, Some("oid")), 2.into());
        assert_eq!(st.recent_order_keys.len(), 2);
    }

    #[tokio::test]
    async fn query_tail_is_booked_once_without_adding_to_snapshot_position() {
        let (handle, _rx) = fixture().await;
        let (tx, mut rx) = broadcast::channel(8);
        {
            let mut st = handle.state.write().await;
            st.active_orders.remove("qf-MSTR");
            st.set_recent_filled(Some("qf-MSTR"), Some("oid"), 1.into());
            st.positions.entry("MSTR".into()).or_default().update_qty(2.into(), 1);
        }
        let msg = json!({"orders":[{"symbol":"MSTR","client_order_id":"qf-MSTR",
            "order_id":"oid","quantity":2,"price":10,"side":"BUY","status":"FILLED"}]});
        for expected in [Some("MSTR"), None] {
            let (resync, _) = handle_trade_ws_message(&msg, &handle.state, &Arc::default(), &tx).await;
            assert_eq!(resync.as_deref(), expected);
        }
        let st = handle.state.read().await;
        assert!(!st.is_ready_to_quote(now_ms()));
        assert_eq!(st.position_qty("MSTR"), Decimal::TWO);
        assert!(matches!(rx.try_recv(), Ok(ExecEvent::Fill(fill)) if fill.from_snapshot && fill.qty == Decimal::ONE));
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn scoped_snapshot_never_prunes_other_markets() {
        let (handle, _rx) = fixture().await;
        let (tx, _) = broadcast::channel(8);
        for o in handle.state.write().await.active_orders.values_mut() {
            o.last_update_ms = 1;
        }
        for value in [
            json!({"user_orders_response":[]}),
            json!({"orders":[{"client_order_id":"qf-MSTR","status":"OPEN"}]}),
        ] {
            handle_trade_ws_message(&value, &handle.state, &Arc::default(), &tx).await;
        }
        let st = handle.state.read().await;
        assert_eq!(st.active_orders.len(), 2);
        assert_eq!(st.active_orders["qf-MSTR"].state, LocalOrderState::Open);
        assert!(st.has_stale_pending(now_ms(), 5000));
        assert_eq!(st.exposure("NBIS", 10.into()), Decimal::from(20));
    }

    #[tokio::test]
    async fn partial_exit_and_disconnect_are_audited() {
        let (handle, _rx) = fixture().await;
        let mut st = handle.state.write().await;
        let o = st.active_orders.get_mut("qf-NBIS").unwrap();
        o.qty = Decimal::new(23, 3);
        o.filled_qty = Decimal::new(15, 3);
        o.state = LocalOrderState::Open;
        o.sent = true;
        let pos = Decimal::new(-8, 3);
        let min = Decimal::new(1, 2);
        assert!(!o.closes_dust(pos, min, Decimal::ZERO));
        o.reduce_only = true;
        assert!(o.closes_dust(pos, min, Decimal::ZERO));
        assert!(!o.closes_dust(-pos, min, Decimal::ZERO));
        assert!(!o.closes_dust(pos, Decimal::new(1, 3), Decimal::ZERO));
        o.state = LocalOrderState::PendingCancel;
        assert!(!o.closes_dust(pos, min, Decimal::ZERO));
        let (tx, mut events) = broadcast::channel(8);
        st.disconnect_with_audit(&tx);
        assert!(matches!(events.try_recv(), Ok(ExecEvent::OrderStateChanged(o))
            if o.status == "UNCONFIRMED" && o.client_order_id == "qf-NBIS"));
        assert!(events.try_recv().is_err());
    }

    #[tokio::test]
    async fn disconnect_invalidates_queued_orders_and_snapshot_window() {
        let (handle, mut rx) = fixture().await;
        let mut st = handle.state.write().await;
        assert!(st.is_ready_to_quote(now_ms()));
        st.positions
            .entry("NBIS".into())
            .or_default()
            .update_qty(1.into(), 1);
        st.disconnect();
        assert!(!st.is_ready_to_quote(now_ms()));
        assert!(st.positions.is_empty());
        assert_eq!(st.positions_sync_ready_at_ms, 0);
        let ExecCommand::PlaceAlo {
            client_order_id, ..
        } = rx.try_recv().unwrap()
        else {
            panic!()
        };
        assert!(!st.active_orders.contains_key(&client_order_id));
    }

    #[tokio::test]
    async fn rejected_disconnect_protection_blocks_quotes() {
        let (handle, _rx) = fixture().await;
        let (tx, _) = broadcast::channel(8);
        let (resync, _) = handle_trade_ws_message(
            &json!({"err":{"code":"FAIL",
            "incoming_message":{"type":"cancel_on_disconnect"}}}),
            &handle.state,
            &Arc::default(),
            &tx,
        )
        .await;
        assert!(resync.is_some());
        assert!(!handle.state.read().await.is_ready_to_quote(now_ms()));
    }

    #[tokio::test]
    async fn reduce_reject_blocks_quotes_without_assuming_flat() {
        let (handle, _rx) = fixture().await;
        handle
            .state
            .write()
            .await
            .positions
            .entry("MSTR".into())
            .or_default()
            .update_qty(2.into(), 1);
        let (tx, _) = broadcast::channel(8);
        let (resync, _) = handle_trade_ws_message(
            &json!({"err":{"code":"REDUCE_ONLY",
            "incoming_message":{"params":{"symbol":"MSTR"}}}}),
            &handle.state,
            &Arc::default(),
            &tx,
        )
        .await;
        assert_eq!(resync.as_deref(), Some("MSTR"));
        let st = handle.state.read().await;
        assert!(!st.is_ready_to_quote(now_ms()));
        assert_eq!(st.position_qty("MSTR"), Decimal::from(2));
    }

    #[tokio::test]
    async fn late_ack_while_pending_cancel_triggers_retry_cancel_by_order_id() {
        let (handle, _rx) = fixture().await;
        {
            let mut st = handle.state.write().await;
            let ord = st.active_orders.get_mut("qf-MSTR").unwrap();
            ord.state = LocalOrderState::PendingCancel;
            ord.order_id = None;
        }
        let (tx, _) = broadcast::channel(8);
        let (resync, retry) = handle_trade_ws_message(
            &json!({
                "order_response": {
                    "client_order_id": "qf-MSTR",
                    "order_id": "ex-oid-999",
                    "symbol": "MSTR",
                    "status": "ACK"
                }
            }),
            &handle.state,
            &Arc::default(),
            &tx,
        )
        .await;
        assert!(resync.is_none());
        assert_eq!(
            retry,
            Some(("MSTR".to_string(), "ex-oid-999".to_string(), "qf-MSTR".to_string()))
        );
    }

    #[tokio::test]
    async fn recovers_tail_fill_after_order_removed_without_double_counting() {
        let (handle, _rx) = fixture().await;
        let (tx, mut rx_ev) = broadcast::channel(16);

        // 1. 首次部分成交 0.20 / 0.26（仍在 active_orders 中）
        handle_trade_ws_message(
            &json!({
                "order_response": {
                    "client_order_id": "qf-MSTR",
                    "order_id": "oid-tail-1",
                    "symbol": "MSTR",
                    "side": "BUY",
                    "status": "PARTIALLY_FILLED",
                    "price": 60.0,
                    "quantity": 0.26,
                    "quantity_remaining": 0.06,
                    "trade_id": "t-part-1",
                    "type": "ALO"
                }
            }),
            &handle.state,
            &Arc::default(),
            &tx,
        )
        .await;

        // 2. 模拟撤单竞态提前把订单移出 active_orders
        handle.state.write().await.active_orders.remove("qf-MSTR");

        // 3. 尾单 0.06 成交到达（FILLED, remaining=0）-> 应精准补录 0.06，不可重复记 0.26
        handle_trade_ws_message(
            &json!({
                "order_response": {
                    "client_order_id": "qf-MSTR",
                    "order_id": "oid-tail-1",
                    "symbol": "MSTR",
                    "side": "BUY",
                    "status": "FILLED",
                    "price": 60.0,
                    "quantity": 0.06,
                    "quantity_remaining": 0.0,
                    "trade_id": "t-part-2",
                    "type": "ALO"
                }
            }),
            &handle.state,
            &Arc::default(),
            &tx,
        )
        .await;

        // 4. 重复推送相同 trade_id -> 必须忽略
        handle_trade_ws_message(
            &json!({
                "order_response": {
                    "client_order_id": "qf-MSTR",
                    "order_id": "oid-tail-1",
                    "symbol": "MSTR",
                    "side": "BUY",
                    "status": "FILLED",
                    "price": 60.0,
                    "quantity": 0.06,
                    "quantity_remaining": 0.0,
                    "trade_id": "t-part-2",
                    "type": "ALO"
                }
            }),
            &handle.state,
            &Arc::default(),
            &tx,
        )
        .await;

        let mut fills = Vec::new();
        while let Ok(ev) = rx_ev.try_recv() {
            if let ExecEvent::Fill(f) = ev {
                fills.push(f);
            }
        }
        assert_eq!(fills.len(), 2);
        assert_eq!(fills[0].qty, Decimal::new(20, 2));
        assert_eq!(fills[1].qty, Decimal::new(6, 2));
    }

    #[tokio::test]
    async fn keeps_order_active_when_filled_status_has_positive_remaining_qty() {
        let (handle, _rx) = fixture().await;
        let (tx, mut rx_ev) = broadcast::channel(16);

        // 1. 若部分成交也携带 status=FILLED 但 quantity_remaining > 0，不可过早移除 active_orders
        handle_trade_ws_message(
            &json!({
                "order_response": {
                    "client_order_id": "qf-MSTR",
                    "order_id": "oid-pf-1",
                    "symbol": "MSTR",
                    "side": "BUY",
                    "status": "FILLED",
                    "price": 85.71,
                    "quantity": 0.080,
                    "quantity_remaining": 0.096,
                    "trade_id": "t-pf-1",
                    "type": "ALO"
                }
            }),
            &handle.state,
            &Arc::default(),
            &tx,
        )
        .await;
        assert!(handle.state.read().await.active_orders.contains_key("qf-MSTR"));

        // 2. 剩余 0.096 成交到达（quantity_remaining = 0）后应记录增量并移出 active_orders
        handle_trade_ws_message(
            &json!({
                "order_response": {
                    "client_order_id": "qf-MSTR",
                    "order_id": "oid-pf-1",
                    "symbol": "MSTR",
                    "side": "BUY",
                    "status": "FILLED",
                    "price": 85.71,
                    "quantity": 0.096,
                    "quantity_remaining": 0.0,
                    "trade_id": "t-pf-2",
                    "type": "ALO"
                }
            }),
            &handle.state,
            &Arc::default(),
            &tx,
        )
        .await;
        assert!(!handle.state.read().await.active_orders.contains_key("qf-MSTR"));

        let mut fills = Vec::new();
        while let Ok(ev) = rx_ev.try_recv() {
            if let ExecEvent::Fill(f) = ev {
                fills.push(f);
            }
        }
        assert_eq!(fills.len(), 2);
        assert_eq!(fills[0].qty, Decimal::new(80, 3));
        assert_eq!(fills[1].qty, Decimal::new(96, 3));
    }

    #[tokio::test]
    async fn handles_partial_status_aliases_and_subsequent_completion() {
        let (handle, _rx) = fixture().await;
        let (tx, mut rx_ev) = broadcast::channel(16);

        handle_trade_ws_message(
            &json!({
                "order_response": {
                    "client_order_id": "qf-MSTR",
                    "order_id": "oid-alias-1",
                    "symbol": "MSTR",
                    "side": "BUY",
                    "status": "PARTIAL",
                    "price": 57.90,
                    "quantity": 0.26,
                    "quantity_remaining": 0.08,
                    "trade_id": "t-alias-1",
                    "type": "ALO"
                }
            }),
            &handle.state,
            &Arc::default(),
            &tx,
        )
        .await;
        assert!(handle.state.read().await.active_orders.contains_key("qf-MSTR"));

        handle_trade_ws_message(
            &json!({
                "order_response": {
                    "client_order_id": "qf-MSTR",
                    "order_id": "oid-alias-1",
                    "symbol": "MSTR",
                    "side": "BUY",
                    "status": "FILLED",
                    "price": 57.90,
                    "quantity": 0.08,
                    "quantity_remaining": 0.0,
                    "trade_id": "t-alias-2",
                    "type": "ALO"
                }
            }),
            &handle.state,
            &Arc::default(),
            &tx,
        )
        .await;
        assert!(!handle.state.read().await.active_orders.contains_key("qf-MSTR"));

        let mut fills = Vec::new();
        while let Ok(ev) = rx_ev.try_recv() {
            if let ExecEvent::Fill(f) = ev {
                fills.push(f);
            }
        }
        assert_eq!(fills.len(), 2);
        assert_eq!(fills[0].qty, Decimal::new(18, 2));
        assert_eq!(fills[1].qty, Decimal::new(8, 2));
    }

    #[tokio::test]
    async fn partial_filled_while_cancelling_retries_without_extending_deadline() {
        let (handle, _rx) = fixture().await;
        let (tx, mut events) = broadcast::channel(8);
        {
            let mut st = handle.state.write().await;
            let order = st.active_orders.get_mut("qf-MSTR").unwrap();
            order.state = LocalOrderState::PendingCancel;
            order.last_update_ms = 1;
        }
        let order = json!({"client_order_id":"qf-MSTR","order_id":"ex1","symbol":"MSTR",
            "quantity":1,"quantity_remaining":1,"status":"FILLED","trade_id":"t1"});
        for msg in [json!({"order_response":order}), json!({"orders":[order]})] {
            let (resync, retry) =
                handle_trade_ws_message(&msg, &handle.state, &Arc::default(), &tx).await;
            assert!(resync.is_none());
            assert_eq!(retry.unwrap().1, "ex1");
        }
        let mut fills = vec![];
        while let Ok(ev) = events.try_recv() {
            if let ExecEvent::Fill(f) = ev {
                fills.push(f);
            }
        }
        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].context.cancel_pending, Some(true));
        let st = handle.state.read().await;
        assert_eq!(st.active_orders["qf-MSTR"].last_update_ms, 1);
        assert_eq!(st.stats["MSTR"].cancel_pending_fills, 1);
        assert!(st.has_stale_pending(5001, 5000));
    }

    #[tokio::test]
    async fn position_first_then_fill_does_not_double_count_and_drift_blocks_quotes() {
        let (handle, _rx) = fixture().await;
        let (tx, _) = broadcast::channel(8);
        let position = json!({"position_response":{"symbol":"MSTR","position":1}});
        handle_trade_ws_message(&position, &handle.state, &Arc::default(), &tx).await;
        let fill = json!({"order_response":{"client_order_id":"qf-MSTR","symbol":"MSTR",
            "quantity":2,"quantity_remaining":1,"status":"PARTIAL","trade_id":"t1"}});
        handle_trade_ws_message(&fill, &handle.state, &Arc::default(), &tx).await;
        {
            let st = handle.state.read().await;
            assert_eq!(st.position_qty("MSTR"), Decimal::ONE);
            assert!(st.audits["MSTR"].since.is_none());
        }
        let position = json!({"position_response":{"symbol":"MSTR","position":2}});
        handle_trade_ws_message(&position, &handle.state, &Arc::default(), &tx).await;
        let mut st = handle.state.write().await;
        let t = st.audits["MSTR"].since.unwrap();
        assert!(st.check_positions(t + 4999, 5000).is_none());
        assert!(st.is_ready_to_quote(t + 4999));
        assert_eq!(
            st.check_positions(t + 5000, 5000).unwrap()["symbol"],
            "MSTR"
        );
        assert!(!st.is_ready_to_quote(t + 5000));
        st.disconnect();
        assert!(st.audits.is_empty());
    }

    #[tokio::test]
    async fn untracked_filled_with_leaves_cannot_be_ignored() {
        let (handle, _rx) = fixture().await;
        let (tx, _) = broadcast::channel(8);
        let msg = json!({"orders":[{"client_order_id":"qf-unknown","symbol":"MSTR",
            "quantity":2,"quantity_remaining":1,"status":"FILLED"}]});
        let (resync, _) = handle_trade_ws_message(&msg, &handle.state, &Arc::default(), &tx).await;
        assert_eq!(resync.as_deref(), Some("MSTR"));
        assert!(!handle.state.read().await.is_ready_to_quote(now_ms()));
    }

    #[tokio::test]
    async fn late_execution_after_cancel_does_not_duplicate_cumulative_progress() {
        let (handle, _rx) = fixture().await;
        let (tx, mut rx) = broadcast::channel(16);
        for (status, qty, tid) in [("CANCELLED", 2, None), ("FILLED", 1, Some("late"))] {
            let msg = json!({"order_response":{"symbol":"MSTR","client_order_id":"qf-MSTR",
                "side":"BUY","quantity":qty,"quantity_remaining":1,"price":10,"status":status,"trade_id":tid}});
            handle_trade_ws_message(&msg, &handle.state, &Arc::default(), &tx).await;
        }
        assert_eq!(handle.state.read().await.position_qty("MSTR"), Decimal::ONE);
        let mut fills = 0usize;
        while let Ok(ev) = rx.try_recv() {
            if matches!(ev, ExecEvent::Fill(_)) {
                fills += 1;
            }
        }
        assert_eq!(fills, 1);
    }

    #[tokio::test]
    async fn tokyo_20261216_replay() {
        // Sanitized in wire order: order, trade, market, side, status, price, size, leaves.
        type Row = (
            u32,
            Option<u32>,
            String,
            String,
            String,
            Decimal,
            Decimal,
            Decimal,
        );
        let rows: Vec<Row> =
            serde_json::from_str(include_str!("../../tests/fixtures/tokyo_20261216.json")).unwrap();
        let (handle, _commands) = fixture().await;
        handle.state.write().await.active_orders.clear();
        let (tx, mut events) = broadcast::channel(16);
        let mut seen = HashSet::new();
        let mut cash = HashMap::<String, Decimal>::new();
        let mut count = 0;
        for (oid, tid, sym, side, status, price, qty, leaves) in rows {
            let cid = format!("qf-test-{oid}");
            if seen.insert(oid) {
                handle
                    .send_place_alo(
                        sym.clone(),
                        side.clone(),
                        price,
                        qty + leaves,
                        cid.clone(),
                        false,
                    )
                    .await;
                assert!(handle.state.read().await.active_orders.contains_key(&cid));
            }
            let frame = json!({"order_response":{"client_order_id":cid,"order_id":format!("ord-{oid}"),
                "trade_id":tid,"symbol":sym,"side":side,"status":status,"price":price,
                "quantity":qty,"quantity_remaining":leaves,"type":"ALO"}});
            for repeat in [false, true] {
                let (resync, _) =
                    handle_trade_ws_message(&frame, &handle.state, &Arc::default(), &tx).await;
                assert!(resync.is_none(), "{frame}");
                let mut received = 0;
                while let Ok(event) = events.try_recv() {
                    if let ExecEvent::Fill(fill) = event {
                        assert_eq!(fill.qty, qty, "{frame}");
                        assert_eq!(fill.trade_id, tid.unwrap().to_string());
                        let sign = if fill.side == "BUY" {
                            -Decimal::ONE
                        } else {
                            Decimal::ONE
                        };
                        *cash.entry(fill.symbol).or_default() += sign * fill.qty * fill.price;
                        received += 1;
                        count += 1;
                    }
                }
                assert_eq!(
                    received,
                    usize::from(!repeat && status == "FILLED"),
                    "{frame}"
                );
            }
        }
        assert_eq!(count, 122);
        assert_eq!(cash["MSTR-USD"], Decimal::new(-22501, 4));
        assert_eq!(cash["NBIS-USD"], Decimal::new(65595, 5));
        let st = handle.state.read().await;
        assert!(st.active_orders.is_empty());
        for sym in ["MSTR-USD", "NBIS-USD"] {
            assert!(st.position_qty(sym).is_zero());
            assert!(st.audits[sym].ledger.is_zero());
        }
    }

    #[tokio::test]
    async fn all_orders_ack_reconciles_known_and_blocks_orphan() {
        let (handle, _rx) = fixture().await;
        let (tx, _) = broadcast::channel(8);
        let msg = |cid: &str, oid: &str| {
            json!({"all_orders_response":{"orders":[{
                "client_order_id":cid,"order_id":oid,"symbol":"MSTR","status":"ACK",
                "quantity":2,"quantity_remaining":2,"trade_id":null
            }]}})
        };
        let (resync, _) =
            handle_trade_ws_message(&msg("qf-MSTR", "1"), &handle.state, &Arc::default(), &tx)
                .await;
        assert!(resync.is_none());
        assert_eq!(
            handle.state.read().await.active_orders["qf-MSTR"].state,
            LocalOrderState::Open
        );
        let (resync, _) =
            handle_trade_ws_message(&msg("qf-other", "2"), &handle.state, &Arc::default(), &tx)
                .await;
        assert!(resync.is_some());
        assert!(!handle.state.read().await.sub_orders);
    }

    #[tokio::test]
    async fn query_before_late_execution_does_not_charge_twice() {
        let (handle, _rx) = fixture().await;
        let (tx, mut rx) = broadcast::channel(8);
        let order = json!({"client_order_id":"qf-MSTR","order_id":"1","symbol":"MSTR",
            "side":"BUY","price":10,"status":"ACK","quantity":2,"quantity_remaining":1});
        handle_trade_ws_message(
            &json!({"all_orders_response":{"orders":[order]}}),
            &handle.state,
            &Arc::default(),
            &tx,
        )
        .await;
        for (id, rem) in [(1, 1), (2, 0)] {
            let frame = json!({"order_response":{"client_order_id":"qf-MSTR","order_id":"1",
                "symbol":"MSTR","side":"BUY","price":10,"status":"FILLED","trade_id":id,
                "quantity":1,"quantity_remaining":rem}});
            handle_trade_ws_message(&frame, &handle.state, &Arc::default(), &tx).await;
        }
        let mut fills = vec![];
        while let Ok(ev) = rx.try_recv() {
            if let ExecEvent::Fill(fill) = ev {
                fills.push((fill.from_snapshot, fill.qty));
            }
        }
        assert_eq!(fills, vec![(true, Decimal::ONE), (false, Decimal::ONE)]);
    }

    #[tokio::test]
    async fn order_state_events_track_ack_partial_fill_cancel_and_reject() {
        let (handle, _rx) = fixture().await;
        let (tx, mut rx) = broadcast::channel(32);

        // 1. ACK -> OPEN
        handle_trade_ws_message(
            &json!({"order_response":{"client_order_id":"qf-MSTR","order_id":"oid-1",
                "symbol":"MSTR","side":"BUY","price":10,"status":"ACK","quantity":2,"quantity_remaining":2}}),
            &handle.state,
            &Arc::default(),
            &tx,
        )
        .await;
        // 2. Partial fill #1 (qty=0.5, rem=1.5) -> PARTIALLY_FILLED, cumulative filled_qty=0.5
        handle_trade_ws_message(
            &json!({"order_response":{"client_order_id":"qf-MSTR","order_id":"oid-1",
                "symbol":"MSTR","side":"BUY","price":10,"status":"FILLED","trade_id":"t-p1",
                "quantity":"0.5","quantity_remaining":"1.5"}}),
            &handle.state,
            &Arc::default(),
            &tx,
        )
        .await;
        // 3. Partial fill #2 (qty=1.5, rem=0) -> FILLED, cumulative filled_qty=2
        handle_trade_ws_message(
            &json!({"order_response":{"client_order_id":"qf-MSTR","order_id":"oid-1",
                "symbol":"MSTR","side":"BUY","price":10,"status":"FILLED","trade_id":"t-p2",
                "quantity":"1.5","quantity_remaining":"0"}}),
            &handle.state,
            &Arc::default(),
            &tx,
        )
        .await;
        // 4. Async WS error reject on qf-NBIS -> REJECTED
        handle_trade_ws_message(
            &json!({"err":{"error_code":"ALO_CROSS","message":"would cross",
                "incoming_message":{"type":"add_order","params":{"symbol":"NBIS","client_order_id":"qf-NBIS"}}}}),
            &handle.state,
            &Arc::default(),
            &tx,
        )
        .await;

        let mut states = vec![];
        while let Ok(ev) = rx.try_recv() {
            if let ExecEvent::OrderStateChanged(os) = ev {
                states.push((os.client_order_id, os.order_id, os.status, os.filled_qty));
            }
        }
        assert_eq!(
            states,
            vec![
                ("qf-MSTR".into(), Some("oid-1".into()), "OPEN".into(), Decimal::ZERO),
                ("qf-MSTR".into(), Some("oid-1".into()), "PARTIALLY_FILLED".into(), Decimal::new(5, 1)),
                ("qf-MSTR".into(), Some("oid-1".into()), "FILLED".into(), Decimal::TWO),
                ("qf-NBIS".into(), None, "REJECTED".into(), Decimal::ZERO),
            ]
        );
    }

    #[tokio::test]
    async fn replay_nbis_long_googl_omitted_and_foreign_order_margin_reports_blockers_and_recovers_only_when_proven() {
        let (handle, mut cmd_rx) = fixture().await;
        while cmd_rx.try_recv().is_ok() {}
        let symbols = vec!["NBIS-USD".to_string(), "GOOGL-USD".to_string()];
        let (tx, _) = broadcast::channel(16);
        {
            let mut st = handle.state.write().await;
            st.initial_sync_complete = false;
            st.active_orders.clear();
            st.positions.clear();
            st.snapshot_margins.clear();
            st.snapshot_open_orders.clear();
            st.balance = None;
            st.balances_synced = false;
        }

        // 1. 回放：其他策略占用挂单保证金 (order_margin=5)、NBIS 多仓 0.138 但缺少 margin_alloc、GOOGL 无快照
        handle_trade_ws_message(
            &json!({"balance_response":{"available_balance":120,"order_margin":5,"position_margin":14}}),
            &handle.state,
            &Arc::default(),
            &tx,
        )
        .await;
        handle_trade_ws_message(
            &json!({"position_response":{"symbol":"NBIS-USD","position":"0.138","average_price":"101.51","open_orders":0}}),
            &handle.state,
            &Arc::default(),
            &tx,
        )
        .await;

        let now = now_ms();
        {
            let mut st = handle.state.write().await;
            assert!(!st.try_finish_sync(now, &symbols));
            let blockers = st.blocking_reasons(now, &symbols);
            assert!(blockers.contains(&"foreign_order_margin_unverified".to_string()), "{blockers:?}");
            assert!(blockers.contains(&"missing_target_position_snapshot:GOOGL-USD".to_string()), "{blockers:?}");
            assert!(blockers.contains(&"missing_position_margin:NBIS-USD".to_string()), "{blockers:?}");
            assert_eq!(st.readiness_mode(now, &symbols, true, true), ReadinessMode::PositionUnknown);
            // 仓位快照在未同步完成前必须保持 null，绝不把空值转成 0
            assert!(st.positions_snapshot(&symbols)["GOOGL-USD"]["qty"].is_null());
        }

        // 无法证明仓位时零新增订单
        handle
            .send_place_alo("NBIS-USD".into(), "SELL".into(), 102.into(), Decimal::new(138, 3), "qf-nbis-exit".into(), true)
            .await;
        assert!(cmd_rx.try_recv().is_err());

        // 2. 独立查询证明：目标标的无本策略挂单（仅存在外部策略订单），且独立查明 NBIS=0.138, GOOGL=0
        handle_trade_ws_message(
            &json!({"all_orders_response":{"orders":[
                {"client_order_id":"arb-nbis-1","order_id":"ext-1","symbol":"NBIS-USD","status":"OPEN","quantity":"0.1","quantity_remaining":"0.1"}
            ]}}),
            &handle.state,
            &Arc::default(),
            &tx,
        )
        .await;
        {
            let mut st = handle.state.write().await;
            st.mark_orders_verified_for_symbol("GOOGL-USD", false, false);
            st.record_verified_position("NBIS-USD", Decimal::new(138, 3), Some(Decimal::new(10151, 2)), now);
            st.record_verified_position("GOOGL-USD", Decimal::ZERO, None, now);
            assert!(st.try_finish_sync(now + 10, &symbols));
            // 开仓窗口关闭但减仓窗口有效时，仅允许 CanReduceOnly
            assert_eq!(st.readiness_mode(now + 10, &symbols, false, true), ReadinessMode::CanReduceOnly);
            assert_eq!(st.readiness_mode(now + 10, &symbols, true, true), ReadinessMode::CanOpen);
            assert_eq!(st.remaining_reducible_qty("NBIS-USD"), Decimal::new(138, 3));
        }

        // 下发只减仓挂单后，在途减仓量应立即从可减仓量中扣除
        handle
            .send_place_alo("NBIS-USD".into(), "SELL".into(), 102.into(), Decimal::new(100, 3), "qf-nbis-ro1".into(), true)
            .await;
        assert!(cmd_rx.try_recv().is_ok());
        assert_eq!(
            handle.state.read().await.remaining_reducible_qty("NBIS-USD"),
            Decimal::new(38, 3)
        );
    }

    #[tokio::test]
    async fn disconnect_preserves_open_position_alert_unconfirmed_orders_and_dedups_fills() {
        let (handle, _rx) = fixture().await;
        let symbols = vec!["NBIS-USD".to_string()];
        let (tx, mut rx) = broadcast::channel(16);
        let t0 = 100_000u64;
        {
            let mut st = handle.state.write().await;
            st.active_orders.clear();
            st.positions.entry("NBIS-USD".into()).or_default().update_qty(Decimal::new(138, 3), t0);
            st.active_orders.insert(
                "qf-nbis-1".into(),
                TrackedOrder {
                    client_order_id: "qf-nbis-1".into(),
                    order_id: Some("ex-nbis-1".into()),
                    symbol: "NBIS-USD".into(),
                    side: "SELL".into(),
                    price: Decimal::new(102, 0),
                    qty: Decimal::new(138, 3),
                    filled_qty: Decimal::ZERO,
                    seen_trade_ids: HashSet::new(),
                    reduce_only: true,
                    state: LocalOrderState::Open,
                    sent: true,
                    place_sent_at: Instant::now(),
                    cancel_sent_at: None,
                    last_update_ms: t0,
                },
            );
            st.disconnect_with_audit(&tx);
            // 未知订单不得自动标记为已撤，保留在 unconfirmed_orders
            assert!(st.unconfirmed_orders.contains_key("qf-nbis-1"));
            assert!(st.has_any_open_or_carried_position(&symbols));
            // 首次失败且有持仓时立即告警，后续重复告警合并
            let a1 = st.evaluate_sync_alert(t0 + 1_000, &symbols, 60_000);
            assert!(a1.is_some());
            assert_eq!(a1.unwrap()["has_open_position"], true);
            assert!(st.evaluate_sync_alert(t0 + 5_000, &symbols, 60_000).is_none());
            let a2 = st.evaluate_sync_alert(t0 + 62_000, &symbols, 60_000).unwrap();
            assert_eq!(a2["suppressed_repeats"], 1);
        }

        // 重连后补查收到同一笔成交的重复回执，只入账一次并核销 unconfirmed_orders
        let fill_frame = json!({
            "all_orders_response": {
                "orders": [{
                    "client_order_id": "qf-nbis-1",
                    "order_id": "ex-nbis-1",
                    "symbol": "NBIS-USD",
                    "side": "SELL",
                    "price": "102.0",
                    "quantity": "0.138",
                    "quantity_remaining": "0",
                    "status": "FILLED",
                    "trade_id": "tid-nbis-dup"
                }]
            }
        });
        handle_trade_ws_message(&fill_frame, &handle.state, &Arc::default(), &tx).await;
        handle_trade_ws_message(&fill_frame, &handle.state, &Arc::default(), &tx).await;
        assert!(handle.state.read().await.unconfirmed_orders.is_empty());

        let mut fill_count = 0;
        while let Ok(ev) = rx.try_recv() {
            if matches!(ev, ExecEvent::Fill(_)) {
                fill_count += 1;
            }
        }
        assert_eq!(fill_count, 1);
    }
}
