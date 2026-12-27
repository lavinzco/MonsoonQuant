use crate::auth::generate_nonce;
use crate::config::{AppConfig, LiveMarketConfig};
use crate::execution::audit::OrderStats;
use crate::marketdata::lighter_ws::LighterMarketStore;
use crate::marketdata::qfex_mds_ws::QfexMarketStore;
use crate::marketdata::uds_client::spawn_uds_marketdata_task;
use crate::marketdata::{now_ms, MarketWake};
use crate::protocol::RefDataInstrument;
use crate::risk::StopLossGuard;
use crate::storage::{OrderPersistRecord, RiskEventRecord, SessionRecord, SqliteStore};
use crate::strategy::quote_engine::{
    evaluate_quote, is_us_rth_epoch_secs, update_basis_ema, DesiredOrder, MarketRuntimeState,
    QuoteAction,
};
use crate::telemetry::ledger::{
    append_ledger_jsonl, DualLedger, ExecOpKind, FillContext, FillRecord,
    StrategyTelemetryCounters,
};
use anyhow::Result;
use rust_decimal::Decimal;
use serde_json::json;
use std::collections::HashMap;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{broadcast, RwLock};
use tracing::{error, info, warn};

#[derive(Debug, Clone)]
struct PaperOrder {
    client_order_id: String,
    order_id: String,
    side: String,
    price: Decimal,
    qty: Decimal,
    reduce_only: bool,
    created_ms: u64,
    placed_mid: Decimal,
}

#[derive(Debug, Clone, Default)]
struct PaperPosition {
    qty: Decimal,
    avg_entry: Decimal,
    since_non_zero_ms: Option<u64>,
}

impl PaperPosition {
    fn holding_secs(&self, now: u64) -> u64 {
        match self.since_non_zero_ms {
            Some(t0) if !self.qty.is_zero() => now.saturating_sub(t0) / 1_000,
            _ => 0,
        }
    }

    /// 更新纸面持仓并返回本次成交产生的已实现盈亏（USD）
    fn apply_fill(&mut self, is_buy: bool, fill_px: Decimal, fill_qty: Decimal, now: u64) -> Decimal {
        let signed = if is_buy { fill_qty } else { -fill_qty };
        let prev = self.qty;
        let next = prev + signed;
        let mut realised = Decimal::ZERO;

        if prev.is_zero() || (prev.is_sign_positive() == signed.is_sign_positive()) {
            // Opening / adding to same side
            let total_qty = prev.abs() + fill_qty;
            if total_qty > Decimal::ZERO {
                self.avg_entry = (self.avg_entry * prev.abs() + fill_px * fill_qty) / total_qty;
            }
            if prev.is_zero() && !next.is_zero() {
                self.since_non_zero_ms = Some(now);
            }
        } else {
            // Reducing or flipping
            let closed = prev.abs().min(fill_qty);
            if prev > Decimal::ZERO {
                realised = (fill_px - self.avg_entry) * closed;
            } else {
                realised = (self.avg_entry - fill_px) * closed;
            }
            if next.is_zero() {
                self.avg_entry = Decimal::ZERO;
                self.since_non_zero_ms = None;
            } else if prev.is_sign_positive() != next.is_sign_positive() {
                self.avg_entry = fill_px;
                self.since_non_zero_ms = Some(now);
            }
        }
        self.qty = next;
        realised
    }

    fn unrealised_pnl(&self, mid: Decimal) -> Decimal {
        if self.qty.is_zero() || self.avg_entry <= Decimal::ZERO || mid <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        (mid - self.avg_entry) * self.qty
    }
}

struct PaperMarketTracker {
    spec: RefDataInstrument,
    cfg: LiveMarketConfig,
    basis_ema_bps: Option<Decimal>,
    last_basis_ts_ms: u64,
    bid_cooldown_until_ms: u64,
    ask_cooldown_until_ms: u64,
    last_bid_quote_ms: u64,
    last_ask_quote_ms: u64,
    halt_since_ms: Option<u64>,
    halted_ms: u64,
    last_halt_reason: Option<&'static str>,
}

fn default_paper_spec(symbol: &str) -> RefDataInstrument {
    let upper = symbol.to_ascii_uppercase();
    let (tick, lot) = match upper.as_str() {
        "SILVER-USD" => ("0.005", "0.01"),
        _ => ("0.01", "0.01"),
    };
    RefDataInstrument {
        symbol: symbol.to_string(),
        clob_pair_id: Some("paper".to_string()),
        tick_size: Decimal::from_str(tick).unwrap(),
        lot_size: Decimal::from_str(lot).unwrap(),
        min_quantity: Some(Decimal::from_str(lot).unwrap()),
        max_quantity: Some(Decimal::from(100_000)),
        min_price: Some(Decimal::from_str("0.01").unwrap()),
        max_price: Some(Decimal::from(100_000)),
        min_notional: Some(Decimal::from(5)),
        underlier_price: None,
        default_max_leverage: Some(Decimal::from(10)),
        order_types: vec!["LIMIT".into(), "ALO".into()],
        order_time_in_force: vec!["GTC".into()],
    }
}

/// 本地 Paper 纸面撮合与全链路验证引擎：
/// - 从 Go 行情网关 (`go-marketdata`) UDS 接收实时/仿真 QFEX + Lighter 行情
/// - 完整执行 `evaluate_quote` 做市策略与 `StopLossGuard` 硬风控
/// - 维护真实订单生命周期并双写持久化至 SQLite (WAL) + JSONL 双账本，供 Python 复盘与生成报告
pub async fn run_paper(
    cfg: &AppConfig,
    uds_override: Option<PathBuf>,
    duration_secs: Option<u64>,
    ignore_rth: bool,
) -> Result<()> {
    let (runtime_cfg, risk_cfg, filter_cfg, live_markets) = cfg.require_live_sections()?;
    std::fs::create_dir_all(&runtime_cfg.log_dir)?;

    let uds_path = uds_override.unwrap_or_else(|| cfg.marketdata.uds_path.clone());
    let db_path = runtime_cfg.sqlite_db_path("paper");
    let ledger_path = runtime_cfg.log_dir.join("ledger_paper.jsonl");
    let risk_path = runtime_cfg.log_dir.join("stop_loss_paper.json");

    let sqlite = Arc::new(SqliteStore::open(&db_path)?);
    let session = generate_nonce();
    let symbols: Vec<String> = live_markets.iter().map(|m| m.symbol.clone()).collect();

    sqlite.record_session(&SessionRecord {
        session_id: session.clone(),
        network: "paper".into(),
        mode: "paper".into(),
        started_ms: now_ms(),
        git_commit: env!("BUILD_COMMIT").into(),
        dirty: env!("BUILD_DIRTY") == "true",
        strategy_version: env!("CARGO_PKG_VERSION").into(),
        config_hash: cfg.config_hash.clone(),
        symbols_json: serde_json::to_string(&symbols)?,
    })?;

    let write_event = |mut event: serde_json::Value| {
        event["session_id"] = json!(session);
        append_ledger_jsonl(&ledger_path, &event);
    };

    let startup = json!({
        "event": "session_start",
        "ts_ms": now_ms(),
        "session_id": session,
        "git_commit": env!("BUILD_COMMIT"),
        "dirty": env!("BUILD_DIRTY") == "true",
        "build_timestamp_unix_s": env!("BUILD_TS").parse::<u64>().unwrap_or(0),
        "strategy_version": env!("CARGO_PKG_VERSION"),
        "config_hash": cfg.config_hash,
        "symbols": symbols,
        "network": "paper",
        "mode": "paper",
    });
    write_event(startup);

    let mut trackers: HashMap<String, PaperMarketTracker> = HashMap::new();
    let mut positions: HashMap<String, PaperPosition> = HashMap::new();
    let mut order_stats: HashMap<String, OrderStats> = HashMap::new();
    for m in live_markets {
        trackers.insert(
            m.symbol.clone(),
            PaperMarketTracker {
                spec: default_paper_spec(&m.symbol),
                cfg: m.clone(),
                basis_ema_bps: None,
                last_basis_ts_ms: 0,
                bid_cooldown_until_ms: 0,
                ask_cooldown_until_ms: 0,
                last_bid_quote_ms: 0,
                last_ask_quote_ms: 0,
                halt_since_ms: None,
                halted_ms: 0,
                last_halt_reason: None,
            },
        );
        positions.insert(m.symbol.clone(), PaperPosition::default());
        order_stats.insert(m.symbol.clone(), OrderStats::default());
    }

    let mut stop_loss = StopLossGuard::new(now_ms());
    let start_capital = risk_cfg.total_capital_usd;
    let mut realised_pnl_total = Decimal::ZERO;
    let mut active_orders: HashMap<(String, String), PaperOrder> = HashMap::new();
    let mut seq_id: u64 = 0;

    let (wake_tx, mut wake_rx) = broadcast::channel::<MarketWake>(2048);
    let qfex_store = QfexMarketStore::new();
    let lighter_store = LighterMarketStore::new(&symbols);
    let counters = Arc::new(StrategyTelemetryCounters::default());
    let ledger = Arc::new(RwLock::new(DualLedger::default()));

    let _uds_task = spawn_uds_marketdata_task(
        uds_path.clone(),
        symbols.clone(),
        Arc::clone(&qfex_store),
        Arc::clone(&lighter_store),
        wake_tx,
    );

    info!(
        uds = %uds_path.display(),
        db = %db_path.display(),
        ledger = %ledger_path.display(),
        symbols = ?symbols,
        duration_secs = ?duration_secs,
        ignore_rth,
        "starting qfex-rwa-mm paper engine (Go UDS -> Rust Strategy/Risk/SQLite)"
    );

    let mut tick_interval = tokio::time::interval(Duration::from_millis(200));
    let mut markout_interval = tokio::time::interval(Duration::from_millis(250));
    let summary_secs = duration_secs.map(|d| d.min(5).max(2)).unwrap_or(runtime_cfg.summary_interval_secs.max(10));
    let mut summary_interval = tokio::time::interval(Duration::from_secs(summary_secs));
    summary_interval.tick().await;
    let deadline_ms = duration_secs.map(|s| now_ms().saturating_add(s * 1_000));

    let emit_summary = |now: u64,
                        realised_pnl_total: Decimal,
                        positions: &HashMap<String, PaperPosition>,
                        mids: &HashMap<String, Decimal>,
                        ledger_guard: &DualLedger,
                        order_stats: &HashMap<String, OrderStats>,
                        trackers: &HashMap<String, PaperMarketTracker>,
                        stop_loss: &StopLossGuard| {
        let mut unrealised = Decimal::ZERO;
        let mut pos_map = serde_json::Map::new();
        for sym in &symbols {
            if let Some(p) = positions.get(sym) {
                if let Some(&mid) = mids.get(sym) {
                    unrealised += p.unrealised_pnl(mid);
                }
                pos_map.insert(
                    sym.clone(),
                    json!({
                        "qty": p.qty.normalize().to_string(),
                        "avg_px": if p.qty.is_zero() { None } else { Some(p.avg_entry.normalize().to_string()) },
                    }),
                );
            }
        }
        let equity = start_capital + realised_pnl_total + unrealised;
        let mut summary = ledger_guard.build_summary(
            now,
            Some(equity),
            Some(realised_pnl_total),
            Some(unrealised),
            Some(Decimal::ZERO),
            pos_map,
            &counters,
        );
        summary["stop_loss"] = json!(stop_loss);
        let mut stats_map = serde_json::Map::new();
        for sym in &symbols {
            if let Some(st) = order_stats.get(sym) {
                stats_map.insert(sym.clone(), st.summary());
            }
        }
        summary["order_lifecycle"] = stats_map.into();
        for (sym, tracker) in trackers {
            let elapsed = tracker
                .halt_since_ms
                .map_or(0, |start| now.saturating_sub(start));
            summary["market_halts"][sym.as_str()] = json!({
                "reason": tracker.last_halt_reason,
                "total_ms": tracker.halted_ms + elapsed,
            });
        }
        summary["session_id"] = json!(session);
        append_ledger_jsonl(&ledger_path, &summary);
        let _ = sqlite.record_account_snapshot(&session, &summary);
        equity
    };

    let shutdown = crate::live::shutdown_signal();
    tokio::pin!(shutdown);

    loop {
        if let Some(dl) = deadline_ms {
            if now_ms() >= dl {
                info!("paper engine duration elapsed; flushing final snapshot and stopping");
                break;
            }
        }

        let mut symbols_to_eval: Vec<String> = Vec::new();
        tokio::select! {
            _ = &mut shutdown => {
                warn!("paper engine received SIGINT/SIGTERM; shutting down");
                break;
            }
            wake = wake_rx.recv() => {
                match wake {
                    Ok(MarketWake::QfexBbo { symbol }) | Ok(MarketWake::LighterTick { symbol }) => {
                        symbols_to_eval.push(symbol);
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        symbols_to_eval.extend(symbols.iter().cloned());
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            _ = tick_interval.tick() => {
                symbols_to_eval.extend(symbols.iter().cloned());
            }
            _ = markout_interval.tick() => {
                let now = now_ms();
                let mut mids = HashMap::new();
                for sym in &symbols {
                    let qfex = qfex_store.get(sym).await
                        .filter(|b| b.age_ms(now) <= risk_cfg.qfex_bbo_max_age_ms)
                        .map(|b| b.mid());
                    let lighter = lighter_store.get_signal(sym, now).await
                        .filter(|s| s.ws_age_ms <= filter_cfg.max_ws_age_ms)
                        .map(|s| s.mid);
                    mids.insert(sym.clone(), (qfex, lighter));
                }
                let emitted = {
                    let mut l = ledger.write().await;
                    l.drain_due_markouts(now, |sym| mids.get(sym).copied().unwrap_or_default())
                };
                for ev in emitted {
                    let _ = sqlite.record_markout_event(&session, &ev);
                    write_event(ev);
                }
            }
            _ = summary_interval.tick() => {
                let now = now_ms();
                let mut mids = HashMap::new();
                for sym in &symbols {
                    if let Some(b) = qfex_store.get(sym).await {
                        mids.insert(sym.clone(), b.mid());
                    }
                }
                let l = ledger.read().await;
                let eq = emit_summary(now, realised_pnl_total, &positions, &mids, &l, &order_stats, &trackers, &stop_loss);
                info!(equity_usd = %eq.round_dp(4), realised_pnl = %realised_pnl_total.round_dp(4), "paper ledger_summary");
            }
        }

        if symbols_to_eval.is_empty() {
            continue;
        }
        let now = now_ms();
        let unix_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_secs() as i64;
        let is_rth = if ignore_rth {
            true
        } else {
            is_us_rth_epoch_secs(unix_secs)
        };

        let mut mids = HashMap::new();
        for sym in &symbols {
            if let Some(book) = qfex_store.get(sym).await {
                mids.insert(sym.clone(), book.mid());
            }
        }

        // 1. 先检查纸面挂单是否被最新 QFEX 盘口被动成交（严格 ALO Maker）
        for sym in &symbols_to_eval {
            let Some(book) = qfex_store.get(sym).await else {
                continue;
            };
            let cur_mid = book.mid();
            for side in ["BUY", "SELL"] {
                let key = (sym.clone(), side.to_string());
                let should_fill = active_orders.get(&key).is_some_and(|ord| {
                    let age = now.saturating_sub(ord.created_ms);
                    if side == "BUY" {
                        book.best_ask <= ord.price
                            || (book.best_bid <= ord.price && cur_mid < ord.placed_mid && age >= 150)
                    } else {
                        book.best_bid >= ord.price
                            || (book.best_ask >= ord.price && cur_mid > ord.placed_mid && age >= 150)
                    }
                });
                if !should_fill {
                    continue;
                }
                let Some(ord) = active_orders.remove(&key) else {
                    continue;
                };
                seq_id += 1;
                let trade_id = format!("paper-{session}-t-{seq_id}");
                let is_buy = side == "BUY";
                let pos = positions.entry(sym.clone()).or_default();
                let before = pos.qty;
                let holding_secs = pos.holding_secs(now);
                let rpnl = pos.apply_fill(is_buy, ord.price, ord.qty, now);
                realised_pnl_total += rpnl;
                let after = pos.qty;
                let age_ms = now.saturating_sub(ord.created_ms);

                if let Some(st) = order_stats.get_mut(sym) {
                    st.filled_orders += 1;
                    st.fills += 1;
                    st.finish("FILLED", age_ms);
                }
                let _ = sqlite.upsert_order(&OrderPersistRecord {
                    session_id: session.clone(),
                    client_order_id: ord.client_order_id.clone(),
                    order_id: Some(ord.order_id.clone()),
                    symbol: sym.clone(),
                    side: ord.side.clone(),
                    order_type: "ALO".into(),
                    price: ord.price.to_string(),
                    qty: ord.qty.to_string(),
                    filled_qty: ord.qty.to_string(),
                    reduce_only: ord.reduce_only,
                    status: "FILLED".into(),
                    ts_ms: now,
                    reason: None,
                });

                let signal = lighter_store
                    .at_fill(sym, now, filter_cfg.max_ws_age_ms)
                    .await;
                let lighter_mid = signal.map(|s| s.0);
                let fill_rec = FillRecord {
                    context: FillContext {
                        received_ms: now,
                        age_ms: Some(age_ms),
                        cancel_pending: Some(false),
                        before: Some(before),
                        after: Some(after),
                        holding_secs: Some(holding_secs),
                    },
                    from_snapshot: false,
                    trade_id: trade_id.clone(),
                    order_id: ord.order_id.clone(),
                    client_order_id: ord.client_order_id.clone(),
                    symbol: sym.clone(),
                    side: ord.side.clone(),
                    price: ord.price,
                    qty: ord.qty,
                    fee_usd: Decimal::ZERO,
                    is_maker: true,
                    reduce_only: ord.reduce_only,
                };
                let mut fill_ev = ledger
                    .write()
                    .await
                    .record_fill(&fill_rec, Some(cur_mid), lighter_mid, now);
                let ret = if signal.is_some() {
                    lighter_store.fill_returns(sym, now).await
                } else {
                    [None; 3]
                };
                let basis = lighter_mid.map(|l| (l - cur_mid) / cur_mid * Decimal::from(10_000));
                fill_ev["market"] = json!({
                    "sample_ms": now,
                    "delay_ms": 0,
                    "qfex_spread_bps": book.spread_bps(),
                    "qfex_age_ms": book.age_ms(now),
                    "lighter_spread_bps": signal.map(|s| s.1),
                    "lighter_age_ms": signal.map(|s| s.2),
                    "basis_bps": basis,
                    "basis_ema_bps": trackers.get(sym).and_then(|t| t.basis_ema_bps),
                    "lighter_ret_50ms_bps": ret[0],
                    "lighter_ret_150ms_bps": ret[1],
                    "lighter_ret_500ms_bps": ret[2],
                });
                let _ = sqlite.record_fill_event(&session, &fill_ev);
                write_event(fill_ev);
            }
        }

        // 2. 更新权益并执行硬止损风控检查
        let mut unrealised_now = Decimal::ZERO;
        for sym in &symbols {
            if let (Some(p), Some(&mid)) = (positions.get(sym), mids.get(sym)) {
                unrealised_now += p.unrealised_pnl(mid);
            }
        }
        let equity_now = start_capital + realised_pnl_total + unrealised_now;
        if let Some(reason) = stop_loss.update_and_check(
            equity_now,
            now,
            risk_cfg.hourly_stop_loss_usd,
            risk_cfg.daily_stop_loss_usd,
        ) {
            error!(reason = %reason, equity = %equity_now, "PAPER HARD STOP LOSS triggered");
            let _ = stop_loss.checkpoint(&risk_path);
            let _ = sqlite.record_risk_event(&RiskEventRecord {
                session_id: session.clone(),
                ts_ms: now,
                event_type: "hard_stop_loss".into(),
                symbol: None,
                severity: "CRITICAL".into(),
                reason: reason.clone(),
                details_json: json!({"equity_usd": equity_now}).to_string(),
            });
            break;
        }

        // 3. 逐标的执行策略决策 + 挂撤单持久化
        for sym in symbols_to_eval {
            let Some(tracker) = trackers.get_mut(&sym) else {
                continue;
            };
            let Some(book) = qfex_store.get(&sym).await else {
                continue;
            };
            let lighter_sig = lighter_store.get_signal(&sym, now).await;
            let eff_max_spread = tracker
                .cfg
                .lighter_max_spread_bps
                .unwrap_or(filter_cfg.max_spread_bps);
            if let Some(ref sig) = lighter_sig {
                if sig.ws_age_ms <= filter_cfg.max_ws_age_ms && sig.spread_bps <= eff_max_spread {
                    let dt = if tracker.last_basis_ts_ms == 0 {
                        0.0
                    } else {
                        now.saturating_sub(tracker.last_basis_ts_ms) as f64 / 1000.0
                    };
                    tracker.basis_ema_bps = update_basis_ema(
                        tracker.basis_ema_bps,
                        sig.mid,
                        book.mid(),
                        dt,
                        tracker.cfg.basis_ema_window_secs,
                    );
                    tracker.last_basis_ts_ms = now;
                }
            }

            let pos = positions.get(&sym).cloned().unwrap_or_default();
            let other_notional: Decimal = symbols
                .iter()
                .filter(|s| *s != &sym)
                .map(|s| {
                    let pq = positions.get(s).map(|p| p.qty.abs()).unwrap_or(Decimal::ZERO);
                    let pm = mids.get(s).copied().unwrap_or(Decimal::ZERO);
                    pq * pm
                })
                .sum();

            let mstate = MarketRuntimeState {
                position_qty: pos.qty,
                holding_secs: pos.holding_secs(now),
                other_markets_abs_notional_usd: other_notional,
                basis_ema_bps: tracker.basis_ema_bps,
                now_ms: now,
                bid_cooldown_until_ms: tracker.bid_cooldown_until_ms,
                ask_cooldown_until_ms: tracker.ask_cooldown_until_ms,
            };

            let action = evaluate_quote(
                &tracker.spec,
                &tracker.cfg,
                risk_cfg,
                filter_cfg,
                &book,
                lighter_sig.as_ref(),
                &mstate,
                is_rth,
            );

            let mut reconcile_paper_side = |side: &str,
                                            desired: Option<&DesiredOrder>,
                                            emergency: bool,
                                            reason: &'static str,
                                            last_quote_ms: &mut u64| {
                let key = (sym.clone(), side.to_string());
                match desired {
                    None => {
                        if let Some(old) = active_orders.remove(&key) {
                            let age = now.saturating_sub(old.created_ms);
                            if let Some(st) = order_stats.get_mut(&sym) {
                                st.cancel(reason, age);
                                st.finish("CANCELLED", age);
                            }
                            let _ = sqlite.upsert_order(&OrderPersistRecord {
                                session_id: session.clone(),
                                client_order_id: old.client_order_id,
                                order_id: Some(old.order_id),
                                symbol: sym.clone(),
                                side: old.side,
                                order_type: "ALO".into(),
                                price: old.price.to_string(),
                                qty: old.qty.to_string(),
                                filled_qty: "0".into(),
                                reduce_only: old.reduce_only,
                                status: "CANCELLED".into(),
                                ts_ms: now,
                                reason: Some(reason.to_string()),
                            });
                            if let Ok(mut l) = ledger.try_write() {
                                l.record_rtt(ExecOpKind::CancelOrder, true, 4.2);
                            }
                        }
                    }
                    Some(target) => {
                        if let Some(cur) = active_orders.get(&key) {
                            if cur.price == target.price
                                && cur.qty == target.qty
                                && cur.reduce_only == target.reduce_only
                            {
                                return;
                            }
                        }
                        if !emergency && now.saturating_sub(*last_quote_ms) < tracker.cfg.min_requote_ms {
                            return;
                        }
                        if let Some(old) = active_orders.remove(&key) {
                            let age = now.saturating_sub(old.created_ms);
                            if let Some(st) = order_stats.get_mut(&sym) {
                                st.cancel(reason, age);
                                st.finish("CANCELLED", age);
                            }
                            let _ = sqlite.upsert_order(&OrderPersistRecord {
                                session_id: session.clone(),
                                client_order_id: old.client_order_id,
                                order_id: Some(old.order_id),
                                symbol: sym.clone(),
                                side: old.side,
                                order_type: "ALO".into(),
                                price: old.price.to_string(),
                                qty: old.qty.to_string(),
                                filled_qty: "0".into(),
                                reduce_only: old.reduce_only,
                                status: "CANCELLED".into(),
                                ts_ms: now,
                                reason: Some(reason.to_string()),
                            });
                            if let Ok(mut l) = ledger.try_write() {
                                l.record_rtt(ExecOpKind::CancelOrder, true, 4.2);
                            }
                        }
                        seq_id += 1;
                        let cid = format!("paper-{session}-{}-{}-{seq_id}", sym.to_ascii_lowercase(), side.to_ascii_lowercase());
                        let oid = format!("poid-{session}-{seq_id}");
                        *last_quote_ms = now;
                        if let Some(st) = order_stats.get_mut(&sym) {
                            st.sent += 1;
                        }
                        let _ = sqlite.upsert_order(&OrderPersistRecord {
                            session_id: session.clone(),
                            client_order_id: cid.clone(),
                            order_id: Some(oid.clone()),
                            symbol: sym.clone(),
                            side: side.to_string(),
                            order_type: "ALO".into(),
                            price: target.price.to_string(),
                            qty: target.qty.to_string(),
                            filled_qty: "0".into(),
                            reduce_only: target.reduce_only,
                            status: "OPEN".into(),
                            ts_ms: now,
                            reason: None,
                        });
                        if let Ok(mut l) = ledger.try_write() {
                            l.record_rtt(ExecOpKind::AddOrder, true, 4.6);
                        }
                        active_orders.insert(
                            key,
                            PaperOrder {
                                client_order_id: cid,
                                order_id: oid,
                                side: side.to_string(),
                                price: target.price,
                                qty: target.qty,
                                reduce_only: target.reduce_only,
                                created_ms: now,
                                placed_mid: book.mid(),
                            },
                        );
                    }
                }
            };

            match action {
                QuoteAction::CancelAllHalt { reason } => {
                    if reason.starts_with("LIGHTER_") {
                        counters.lighter_invalid_ticks.fetch_add(1, Ordering::Relaxed);
                        counters.lighter_offline_halts.fetch_add(1, Ordering::Relaxed);
                    }
                    if tracker.last_halt_reason != Some(reason) {
                        tracker.halt_since_ms.get_or_insert(now);
                        tracker.last_halt_reason = Some(reason);
                        let _ = sqlite.record_risk_event(&RiskEventRecord {
                            session_id: session.clone(),
                            ts_ms: now,
                            event_type: "market_halt".into(),
                            symbol: Some(sym.clone()),
                            severity: "WARN".into(),
                            reason: reason.to_string(),
                            details_json: "{}".into(),
                        });
                    }
                    reconcile_paper_side("BUY", None, true, reason, &mut tracker.last_bid_quote_ms);
                    reconcile_paper_side("SELL", None, true, reason, &mut tracker.last_ask_quote_ms);
                }
                QuoteAction::Quote {
                    bid,
                    ask,
                    emergency_cancel_bid,
                    emergency_cancel_ask,
                    lighter_valid,
                    lighter_jump_triggered,
                    basis_defend_triggered,
                    new_bid_cooldown_until_ms,
                    new_ask_cooldown_until_ms,
                    note,
                } => {
                    if let Some(start) = tracker.halt_since_ms.take() {
                        tracker.halted_ms += now.saturating_sub(start);
                    }
                    tracker.last_halt_reason = None;
                    if lighter_valid {
                        counters.lighter_valid_ticks.fetch_add(1, Ordering::Relaxed);
                    } else {
                        counters.lighter_invalid_ticks.fetch_add(1, Ordering::Relaxed);
                    }
                    if lighter_jump_triggered {
                        counters.lighter_jump_cancels.fetch_add(1, Ordering::Relaxed);
                        let _ = sqlite.record_risk_event(&RiskEventRecord {
                            session_id: session.clone(),
                            ts_ms: now,
                            event_type: "lighter_jump_cancel".into(),
                            symbol: Some(sym.clone()),
                            severity: "INFO".into(),
                            reason: "LIGHTER_JUMP".into(),
                            details_json: json!({"note": note}).to_string(),
                        });
                    }
                    if basis_defend_triggered {
                        counters.basis_defends.fetch_add(1, Ordering::Relaxed);
                        let _ = sqlite.record_risk_event(&RiskEventRecord {
                            session_id: session.clone(),
                            ts_ms: now,
                            event_type: "basis_defend".into(),
                            symbol: Some(sym.clone()),
                            severity: "INFO".into(),
                            reason: "BASIS_DEFEND".into(),
                            details_json: json!({"note": note}).to_string(),
                        });
                    }
                    tracker.bid_cooldown_until_ms = new_bid_cooldown_until_ms;
                    tracker.ask_cooldown_until_ms = new_ask_cooldown_until_ms;
                    let bid_reason = if emergency_cancel_bid { note } else { "replace" };
                    let ask_reason = if emergency_cancel_ask { note } else { "replace" };
                    reconcile_paper_side("BUY", bid.as_ref(), emergency_cancel_bid, bid_reason, &mut tracker.last_bid_quote_ms);
                    reconcile_paper_side("SELL", ask.as_ref(), emergency_cancel_ask, ask_reason, &mut tracker.last_ask_quote_ms);
                }
            }
        }
    }

    // Drain any due markouts and flush final summary snapshot before exit.
    let now = now_ms();
    let mut final_mids = HashMap::new();
    let mut mo_mids = HashMap::new();
    for sym in &symbols {
        let q = qfex_store.get(sym).await.map(|b| b.mid());
        let l = lighter_store.get_signal(sym, now).await.map(|s| s.mid);
        if let Some(m) = q {
            final_mids.insert(sym.clone(), m);
        }
        mo_mids.insert(sym.clone(), (q, l));
    }
    let final_mo = ledger
        .write()
        .await
        .drain_due_markouts(now, |sym| mo_mids.get(sym).copied().unwrap_or_default());
    for ev in final_mo {
        let _ = sqlite.record_markout_event(&session, &ev);
        write_event(ev);
    }
    let l = ledger.read().await;
    let final_eq = emit_summary(
        now,
        realised_pnl_total,
        &positions,
        &final_mids,
        &l,
        &order_stats,
        &trackers,
        &stop_loss,
    );
    info!(
        session = %session,
        final_equity = %final_eq.round_dp(4),
        fills = l.maker_fills + l.taker_fills,
        db = %db_path.display(),
        ledger = %ledger_path.display(),
        "paper session finished cleanly"
    );
    Ok(())
}
