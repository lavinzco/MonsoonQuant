use crate::auth::generate_nonce;
use crate::config::{AppConfig, Credentials, LiveMarketConfig, NetworkEnv};
use crate::execution::qfex_trade_ws::{
    spawn_qfex_trade_ws_task, ExecEvent, LocalOrderState, QfexExecHandle,
};
use crate::marketdata::lighter_ws::{
    spawn_lighter_ws_task, LighterMarketStore, LIGHTER_MAINNET_REST_DETAILS_URL,
    LIGHTER_MAINNET_WS_URL,
};
use crate::marketdata::qfex_mds_ws::{spawn_qfex_mds_ws_task, QfexMarketStore};
use crate::marketdata::uds_client::spawn_uds_marketdata_task;
use crate::marketdata::{now_ms, MarketWake};
use crate::protocol::{parse_refdata_response, RefDataInstrument};
use crate::risk::StopLossGuard;
use crate::storage::{OrderPersistRecord, RiskEventRecord, SessionRecord, SqliteStore};
use crate::strategy::quote_engine::{
    evaluate_quote, is_observe_only_for_open, is_us_rth_epoch_secs, update_basis_ema, DesiredOrder,
    MarketRuntimeState, QuoteAction,
};
use crate::telemetry::ledger::{append_ledger_jsonl, DualLedger, StrategyTelemetryCounters};
use anyhow::{anyhow, bail, Context, Result};
use rust_decimal::Decimal;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{broadcast, RwLock};
use tracing::{error, info, warn};

struct PerMarketTracker {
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
    pilot_checks: u64,
    pilot_quotes: u64,
    pilot_signals: u64,
}

impl PerMarketTracker {
    fn end_halt(&mut self, now: u64) {
        if let Some(start) = self.halt_since_ms.take() {
            self.halted_ms += now.saturating_sub(start);
        }
        self.last_halt_reason = None;
    }
}

async fn fetch_refdata_map(env: NetworkEnv) -> Result<HashMap<String, RefDataInstrument>> {
    let url = format!("{}/refdata", env.rest_base());
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;
    let raw: serde_json::Value = client
        .get(&url)
        .send()
        .await
        .with_context(|| format!("GET {url} failed"))?
        .error_for_status()?
        .json()
        .await?;
    let list = parse_refdata_response(&raw)?;
    Ok(list
        .into_iter()
        .map(|i| (i.symbol.to_ascii_uppercase(), i))
        .collect())
}

fn next_client_order_id(symbol: &str, side: &str) -> String {
    let base = symbol
        .split('-')
        .next()
        .unwrap_or("qf")
        .to_ascii_lowercase();
    let s = if side.eq_ignore_ascii_case("BUY") {
        "b"
    } else {
        "s"
    };
    let nonce = generate_nonce();
    format!("qf-{base}-{s}-{}", &nonce[..10])
}

/// 监听 Ctrl+C (SIGINT) 与 Unix SIGTERM，确保容器/systemd 停机也能走优雅全撤流程。
pub(crate) async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        match signal(SignalKind::terminate()) {
            Ok(mut sigterm) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = sigterm.recv() => {}
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// 防止切换 `log_dir`（例如从旧 `logs/` 切到新 `data/qfex/`）时静默丢弃既有硬止损检查点。
fn ensure_no_unmigrated_stop_loss_checkpoint(
    risk_path: &Path,
    legacy_candidates: &[PathBuf],
) -> Result<()> {
    if risk_path.exists() || risk_path.with_extension("pending").exists() {
        return Ok(());
    }
    let target_canon = risk_path
        .parent()
        .and_then(|p| std::fs::canonicalize(p).ok())
        .map(|d| d.join(risk_path.file_name().unwrap_or_default()));
    for cand in legacy_candidates {
        let cand_pending = cand.with_extension("pending");
        if !cand.exists() && !cand_pending.exists() {
            continue;
        }
        let cand_canon = cand
            .parent()
            .and_then(|p| std::fs::canonicalize(p).ok())
            .map(|d| d.join(cand.file_name().unwrap_or_default()));
        if target_canon.is_some() && target_canon == cand_canon {
            continue;
        }
        bail!(
            "found unmigrated legacy stop-loss checkpoint at {} while {} is missing; \
             reconcile and migrate it to {} before starting to avoid resetting stop-loss baselines",
            cand.display(),
            risk_path.display(),
            risk_path.display()
        );
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn reconcile_side(
    exec: &QfexExecHandle,
    symbol: &str,
    side: &str,
    desired: Option<&DesiredOrder>,
    retain_partial: Option<&RefDataInstrument>,
    emergency_cancel: bool,
    reason: &'static str,
    min_requote_ms: u64,
    last_quote_ms: &mut u64,
    now: u64,
) {
    let active = {
        let st = exec.state.read().await;
        let orders = st.active_orders_for_side(symbol, side);
        if let (Some(spec), [o]) = (retain_partial, orders.as_slice()) {
            if !emergency_cancel && desired.is_none() && o.closes_dust(
                st.position_qty(symbol), spec.effective_min_qty(), spec.min_notional.unwrap_or_default(),
            ) {
                return;
            }
        }
        orders
    };

    match desired {
        None => {
            for ord in active {
                if ord.state != LocalOrderState::PendingCancel {
                    exec.send_cancel_order(
                        symbol.to_string(),
                        ord.order_id.clone(),
                        ord.client_order_id.clone(),
                        reason,
                    );
                }
            }
        }
        Some(target) => {
            // 若已有完全一致的 Open 或 PendingPlace 订单则保持队头不动
            if active.len() == 1 {
                let cur = &active[0];
                if cur.state != LocalOrderState::PendingCancel
                    && cur.price == target.price
                    && cur.qty - cur.filled_qty == target.qty
                    && cur.reduce_only == target.reduce_only
                {
                    return;
                }
            }

            // 非紧急状态下遵守 min_requote_ms 防过度刷单
            if !emergency_cancel && now.saturating_sub(*last_quote_ms) < min_requote_ms {
                return;
            }

            // 若有旧单先撤，等待下一次 tick / 撤单确认后再挂，避免双挂超敞口
            if !active.is_empty() {
                for ord in active {
                    if ord.state != LocalOrderState::PendingCancel {
                        exec.send_cancel_order(
                            symbol.to_string(),
                            ord.order_id.clone(),
                            ord.client_order_id.clone(),
                            reason,
                        );
                    }
                }
                return;
            }

            // 只减仓下单前扣除在途减仓量，防重复减仓反向翻仓
            let place_qty = if target.reduce_only {
                let rem = exec.state.read().await.remaining_reducible_qty(symbol);
                if rem <= Decimal::ZERO {
                    return;
                }
                target.qty.min(rem)
            } else {
                target.qty
            };

            let cid = next_client_order_id(symbol, side);
            *last_quote_ms = now;
            exec.send_place_alo(
                symbol.to_string(),
                side.to_string(),
                target.price,
                place_qty,
                cid,
                target.reduce_only,
            )
            .await;
        }
    }
}

/// Stage 2 实盘主循环（严格 0 bps ALO + Go UDS 行情网关/直连回退 + 独立风控 + SQLite/JSONL 双写持久化）
pub async fn run_live(
    env: NetworkEnv,
    cfg: &AppConfig,
    uds_override: Option<PathBuf>,
) -> Result<()> {
    let (runtime_cfg, risk_cfg, filter_cfg, live_markets) = cfg.require_live_sections()?;
    let creds = Credentials::require_from_env()?;

    let refdata = fetch_refdata_map(env).await?;
    let mut trackers: HashMap<String, PerMarketTracker> = HashMap::new();
    let mut symbols = Vec::with_capacity(live_markets.len());
    let mut lighter_fallbacks: HashMap<String, u64> = HashMap::new();

    for mcfg in live_markets {
        let key = mcfg.symbol.to_ascii_uppercase();
        let spec = refdata
            .get(&key)
            .ok_or_else(|| {
                anyhow!(
                    "symbol {} not found in /refdata on {}",
                    mcfg.symbol,
                    env.as_str()
                )
            })?
            .clone();
        if !spec.supports_alo() {
            bail!(
                "symbol {} does not support ALO on {}",
                spec.symbol,
                env.as_str()
            );
        }
        info!(
            symbol = %spec.symbol,
            tick_size = %spec.tick_size,
            lot_size = %spec.lot_size,
            lighter_id = mcfg.lighter_market_id,
            order_notional = %mcfg.order_notional_usd,
            max_inv = %mcfg.max_net_inventory_usd,
            reduce_only = mcfg.reduce_only,
            "loaded live market spec"
        );
        symbols.push(spec.symbol.clone());
        lighter_fallbacks.insert(spec.symbol.clone(), mcfg.lighter_market_id);
        trackers.insert(
            spec.symbol.clone(),
            PerMarketTracker {
                spec,
                cfg: mcfg.clone(),
                basis_ema_bps: None,
                last_basis_ts_ms: 0,
                bid_cooldown_until_ms: 0,
                ask_cooldown_until_ms: 0,
                last_bid_quote_ms: 0,
                last_ask_quote_ms: 0,
                halt_since_ms: None,
                halted_ms: 0,
                last_halt_reason: None,
                pilot_checks: 0,
                pilot_quotes: 0,
                pilot_signals: 0,
            },
        );
    }

    let ledger_path: PathBuf = runtime_cfg
        .log_dir
        .join(format!("ledger_{}.jsonl", env.as_str()));
    info!(
        env = env.as_str(),
        ledger = %ledger_path.display(),
        total_capital_usd = %risk_cfg.total_capital_usd,
        outside_rth_reduce_only = risk_cfg.outside_rth_reduce_only,
        hourly_stop_loss = %risk_cfg.hourly_stop_loss_usd,
        daily_stop_loss = %risk_cfg.daily_stop_loss_usd,
        "starting qfex-rwa-mm Stage 2 live engine"
    );

    // A config change or rebuild must not reset an active risk window.
    std::fs::create_dir_all(&runtime_cfg.log_dir)?;
    let db_path = runtime_cfg.sqlite_db_path(env.as_str());
    let sqlite = Arc::new(SqliteStore::open(&db_path)?);
    let risk_filename = format!("stop_loss_{}.json", env.as_str());
    let risk_path = runtime_cfg.log_dir.join(&risk_filename);
    let legacy_risk_paths = [
        PathBuf::from("logs").join(&risk_filename),
        PathBuf::from("qfex-rwa-mm/logs").join(&risk_filename),
        PathBuf::from("data/qfex").join(&risk_filename),
        PathBuf::from("../data/qfex").join(&risk_filename),
    ];
    ensure_no_unmigrated_stop_loss_checkpoint(&risk_path, &legacy_risk_paths)?;
    let mut stop_loss = StopLossGuard::restore(&risk_path, now_ms())
        .with_context(|| format!("cannot restore {}", risk_path.display()))?;
    let mut risk_checked = false;
    let session = generate_nonce();
    sqlite.record_session(&SessionRecord {
        session_id: session.clone(),
        network: env.as_str().to_string(),
        mode: "live".to_string(),
        started_ms: now_ms(),
        git_commit: env!("BUILD_COMMIT").to_string(),
        dirty: env!("BUILD_DIRTY") == "true",
        strategy_version: env!("CARGO_PKG_VERSION").to_string(),
        config_hash: cfg.config_hash.clone(),
        symbols_json: serde_json::to_string(&symbols)?,
    })?;
    let write_event = |mut event: serde_json::Value| {
        event["session_id"] = serde_json::json!(session);
        append_ledger_jsonl(&ledger_path, &event);
    };
    let startup = serde_json::json!({
        "event":"session_start", "ts_ms":now_ms(), "session_id":session,
        "git_commit": env!("BUILD_COMMIT"), "dirty":env!("BUILD_DIRTY")=="true",
        "build_timestamp_unix_s": env!("BUILD_TS").parse::<u64>()?,
        "strategy_version":env!("CARGO_PKG_VERSION"), "config_hash":cfg.config_hash,
        "symbols":symbols, "network":env.as_str(),
    });
    info!(metadata=%startup, sqlite_db=%db_path.display(), "live session");
    write_event(startup);

    let (wake_tx, mut wake_rx) = broadcast::channel::<MarketWake>(2048);
    let (exec_tx, mut exec_rx) = broadcast::channel::<ExecEvent>(1024);

    let qfex_store = QfexMarketStore::new();
    let lighter_store = LighterMarketStore::new(&symbols);
    let counters = Arc::new(StrategyTelemetryCounters::default());
    let ledger = Arc::new(RwLock::new(DualLedger::default()));

    // 1 & 2. 行情接入：优先从 Go 行情网关 (UDS) 订阅 QFEX + Lighter，否则回退内置直连 WS
    let use_uds = cfg.marketdata.use_external_gateway || uds_override.is_some();
    let _md_tasks: Vec<tokio::task::JoinHandle<()>> = if use_uds {
        let uds_path = uds_override.unwrap_or_else(|| cfg.marketdata.uds_path.clone());
        info!(uds = %uds_path.display(), "subscribing marketdata from Go UDS gateway");
        vec![spawn_uds_marketdata_task(
            uds_path,
            symbols.clone(),
            Arc::clone(&qfex_store),
            Arc::clone(&lighter_store),
            wake_tx.clone(),
        )]
    } else {
        info!("using built-in direct WS feeds (QFEX MDS + Lighter)");
        vec![
            spawn_qfex_mds_ws_task(
                env.mds_ws_url(),
                symbols.clone(),
                Arc::clone(&qfex_store),
                wake_tx.clone(),
            ),
            spawn_lighter_ws_task(
                LIGHTER_MAINNET_REST_DETAILS_URL.to_string(),
                LIGHTER_MAINNET_WS_URL.to_string(),
                symbols.clone(),
                lighter_fallbacks,
                Arc::clone(&lighter_store),
                wake_tx.clone(),
            ),
        ]
    };

    // 3. 拉起 QFEX 私有交易 WS（自动鉴权 + COD + 首帧门控 + REDUCE_ONLY 自愈）
    let (exec_handle, trade_task) = spawn_qfex_trade_ws_task(
        env.trade_ws_url(),
        creds,
        symbols.clone(),
        live_markets.iter().any(|m| m.pilot.is_some()),
        Arc::clone(&counters),
        exec_tx,
    );

    let mut tick_interval = tokio::time::interval(Duration::from_millis(250));
    let mut reconcile_interval = tokio::time::interval(Duration::from_secs(
        runtime_cfg.reconcile_interval_secs.max(5),
    ));
    let mut summary_interval = tokio::time::interval(Duration::from_secs(
        runtime_cfg.summary_interval_secs.max(10),
    ));
    // 跳过第 0 秒立即触发的空摘要（避免首条 equity_usd=null 干扰复盘）
    summary_interval.tick().await;
    let mut markout_interval = tokio::time::interval(Duration::from_millis(500));

    let mut ready_logged = false;
    // 在线自愈重连滑窗：5 分钟内最多允许 5 次 stale-pending 自愈，避免偶发竞态杀进程，同时防死循环
    let mut resync_timestamps_ms: std::collections::VecDeque<u64> =
        std::collections::VecDeque::new();
    let mut last_resync_trigger_ms: u64 = 0;

    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);
    let mut draining = false;
    let mut drain_exit_err: Option<String> = None;
    let drain_timeout = tokio::time::sleep(Duration::from_secs(3));
    tokio::pin!(drain_timeout);

    loop {
        let mut symbols_to_eval: Vec<String> = Vec::new();

        tokio::select! {
            _ = &mut drain_timeout, if draining => {
                bail!("shutdown timed out while draining execution events; reconcile orders");
            }
            _ = &mut shutdown, if !draining => {
                warn!("received SIGINT/SIGTERM; cancelling all open orders and shutting down");
                for sym in &symbols {
                    exec_handle.send_cancel_all(sym.clone());
                }
                exec_handle.send_shutdown();
                // Keep persisting fills and final order events until the WS sender closes.
                draining = true;
                drain_timeout.as_mut().reset(tokio::time::Instant::now() + Duration::from_secs(3));
            }
            wake = wake_rx.recv(), if !draining => {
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
            ev = exec_rx.recv() => {
                match ev {
                    Ok(ExecEvent::Rtt { op, ok, rtt_ms }) => {
                        let mut l = ledger.write().await;
                        l.record_rtt(op, ok, rtt_ms);
                    }
                    Ok(ExecEvent::OrderStateChanged(ord)) => {
                        if !ord.client_order_id.is_empty() {
                            if let Err(e) = sqlite.upsert_order(&OrderPersistRecord {
                                session_id: session.clone(),
                                client_order_id: ord.client_order_id,
                                order_id: ord.order_id,
                                symbol: ord.symbol,
                                side: ord.side,
                                order_type: "ALO".into(),
                                price: ord.price.to_string(),
                                qty: ord.qty.to_string(),
                                filled_qty: ord.filled_qty.to_string(),
                                reduce_only: ord.reduce_only,
                                status: ord.status,
                                ts_ms: ord.ts_ms,
                                reason: ord.reason,
                            }) {
                                warn!(err = %e, "sqlite upsert_order failed");
                            }
                        }
                    }
                    Ok(ExecEvent::Fill(fill)) => {
                        let now = now_ms();
                        let received = fill.context.received_ms;
                        let book = qfex_store.get(&fill.symbol).await.filter(|b| {
                            !fill.from_snapshot && b.recv_ms <= received
                                && b.age_ms(received) <= risk_cfg.qfex_bbo_max_age_ms
                        });
                        let signal = if fill.from_snapshot { None } else {
                            lighter_store.at_fill(&fill.symbol, received, filter_cfg.max_ws_age_ms).await
                        };
                        let qfex_mid = book.as_ref().map(|b| b.mid());
                        let lighter_mid = signal.map(|s| s.0);
                        let mut event = ledger.write().await.record_fill(
                            &fill, qfex_mid, lighter_mid, fill.context.received_ms);
                        if !fill.from_snapshot {
                            let ret = if signal.is_some() {
                                lighter_store.fill_returns(&fill.symbol, fill.context.received_ms).await
                            } else { [None; 3] };
                            let basis = qfex_mid.filter(|q| *q > Decimal::ZERO).zip(lighter_mid)
                                .map(|(q,l)| (l-q)/q*Decimal::from(10_000));
                            event["market"] = serde_json::json!({
                                "sample_ms": received,
                                "delay_ms": now.saturating_sub(fill.context.received_ms),
                                "qfex_spread_bps": book.as_ref().map(|b| b.spread_bps()),
                                "qfex_age_ms": book.as_ref().map(|b| b.age_ms(received)),
                                "lighter_spread_bps": signal.map(|s| s.1),
                                "lighter_age_ms": signal.map(|s| s.2),
                                "basis_bps": basis,
                                "basis_ema_bps": trackers.get(&fill.symbol).filter(|t| t.last_basis_ts_ms <= received).and_then(|t| t.basis_ema_bps),
                                "lighter_ret_50ms_bps":ret[0], "lighter_ret_150ms_bps":ret[1],
                                "lighter_ret_500ms_bps":ret[2],
                            });
                        }
                        if let Err(e) = sqlite.record_fill_event(&session, &event) {
                            warn!(err = %e, "sqlite record_fill_event failed");
                        }
                        write_event(event);
                        symbols_to_eval.push(fill.symbol);
                    }
                    Ok(ExecEvent::Rejected { symbol, reason }) => {
                        {
                            let mut l = ledger.write().await;
                            l.record_reject(&reason);
                        }
                        if let Some(sym) = symbol {
                            symbols_to_eval.push(sym);
                        }
                    }
                    Ok(ExecEvent::AccountUpdated(equity)) => {
                        let previous = stop_loss.clone();
                        let breach = stop_loss.update_and_check(
                            equity,
                            now_ms(),
                            risk_cfg.hourly_stop_loss_usd,
                            risk_cfg.daily_stop_loss_usd,
                        );
                        if breach.is_some() {
                            exec_handle.state.write().await.sub_positions = false;
                        }
                        if stop_loss != previous {
                            if let Err(e) = stop_loss.checkpoint(&risk_path) {
                                exec_handle.state.write().await.sub_positions = false;
                                if !draining {
                                    for sym in &symbols {
                                        exec_handle.send_cancel_all(sym.clone());
                                    }
                                    exec_handle.send_shutdown();
                                    draining = true;
                                    drain_exit_err = Some(format!(
                                        "stop-loss checkpoint failed; quotes blocked: {e}"
                                    ));
                                    drain_timeout.as_mut().reset(
                                        tokio::time::Instant::now() + Duration::from_secs(3),
                                    );
                                }
                                continue;
                            }
                        }
                        if let Some(reason) = breach {
                            error!(reason = %reason, equity_usd = %equity, "HARD STOP LOSS triggered; cancelling all & draining execution events");
                            let _ = sqlite.record_risk_event(&RiskEventRecord {
                                session_id: session.clone(),
                                ts_ms: now_ms(),
                                event_type: "hard_stop_loss".into(),
                                symbol: None,
                                severity: "CRITICAL".into(),
                                reason: reason.clone(),
                                details_json: serde_json::json!({"equity_usd": equity}).to_string(),
                            });
                            if !draining {
                                for sym in &symbols {
                                    exec_handle.send_cancel_all(sym.clone());
                                }
                                exec_handle.send_shutdown();
                                // 复用事件排空逻辑，确保硬止损退出前落盘最后成交与撤单回执
                                draining = true;
                                drain_timeout.as_mut().reset(
                                    tokio::time::Instant::now() + Duration::from_secs(3),
                                );
                            }
                            continue;
                        }
                        risk_checked = true;
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        exec_handle.send_shutdown();
                        let _ = tokio::time::timeout(Duration::from_secs(3), trade_task).await;
                        bail!("missed {n} execution events; stopped for reconciliation");
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            _ = tick_interval.tick(), if !draining => {
                let now = now_ms();
                let drift = exec_handle.state.write().await.check_positions(now, runtime_cfg.pending_order_timeout_ms);
                if let Some(details) = &drift {
                    warn!(%details, "persistent position mismatch; blocking quotes for resync");
                    let _ = sqlite.record_risk_event(&RiskEventRecord {
                        session_id: session.clone(),
                        ts_ms: now,
                        event_type: "position_mismatch".into(),
                        symbol: None,
                        severity: "ERROR".into(),
                        reason: "POSITION_MISMATCH".into(),
                        details_json: details.to_string(),
                    });
                    write_event(serde_json::json!({"event":"position_mismatch","ts_ms":now,"details":details}));
                }
                let stale = exec_handle
                    .state
                    .read()
                    .await
                    .stale_pending_details(now, runtime_cfg.pending_order_timeout_ms);
                if drift.is_some() || (!stale.is_empty() && now.saturating_sub(last_resync_trigger_ms) >= 3_000) {
                    last_resync_trigger_ms = now;
                    while let Some(&ts) = resync_timestamps_ms.front() {
                        if now.saturating_sub(ts) > 300_000 {
                            resync_timestamps_ms.pop_front();
                        } else {
                            break;
                        }
                    }
                    resync_timestamps_ms.push_back(now);
                    warn!(
                        stale = ?stale,
                        recent_resyncs_5m = resync_timestamps_ms.len(),
                        "order or position mismatch; triggering cancel-all & Trade WS resync"
                    );
                    if resync_timestamps_ms.len() > 5 {
                        exec_handle.send_shutdown();
                        let _ = tokio::time::timeout(Duration::from_secs(3), trade_task).await;
                        bail!("repeated account resyncs (>5 in 5m); stopped for reconciliation");
                    }
                    exec_handle.state.write().await.sub_positions = false;
                    exec_handle.send_force_resync(if drift.is_some() {
                        "position_mismatch".into()
                    } else { "stale_pending_order_timeout".into() });
                }
                symbols_to_eval.extend(symbols.iter().cloned());
            }
            _ = reconcile_interval.tick(), if !draining => {
                for sym in &symbols {
                    exec_handle.send_query_user_orders(sym.clone());
                }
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
                let unix_secs_sum = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .expect("clock")
                    .as_secs() as i64;
                let is_rth_sum = is_us_rth_epoch_secs(unix_secs_sum);
                let any_pilot = trackers.values().any(|t| t.cfg.pilot.is_some());
                let can_open_win = is_rth_sum
                    && (!any_pilot || crate::config::PilotRule::allowed(now, false));
                let can_reduce_win = (!any_pilot && (!risk_cfg.outside_rth_reduce_only || is_rth_sum || true))
                    || (any_pilot && is_rth_sum && crate::config::PilotRule::allowed(now, true));
                let (eq, rpnl, upnl, fund, exch_fees, pos_snap, stats, audits, sync_status, readiness_mode, has_open_pos) = {
                    let st = exec_handle.state.read().await;
                    let mut stats = serde_json::Map::new();
                    let mut audits = serde_json::Map::new();
                    for sym in &symbols {
                        if let Some(values) = st.stats.get(sym) {
                            stats.insert(sym.clone(), values.summary());
                        }
                        if st.is_ready_to_quote(now) {
                            if let Some(audit) = st.audits.get(sym) {
                                audits.insert(sym.clone(), audit.snapshot(st.position_qty(sym)));
                            }
                        }
                    }
                    (
                        st.equity_usd(),
                        st.balance.as_ref().and_then(|b| b.realised_pnl),
                        st.balance.as_ref().and_then(|b| b.unrealised_pnl),
                        st.balance.as_ref().and_then(|b| b.net_funding),
                        st.balance.as_ref().and_then(|b| b.fees),
                        st.positions_snapshot(&symbols),
                        stats,
                        audits,
                        st.sync_status_json(now, &symbols),
                        st.readiness_mode(now, &symbols, can_open_win, can_reduce_win),
                        st.has_any_open_or_carried_position(&symbols),
                    )
                };
                let mut summary = {
                    let l = ledger.read().await;
                    l.build_summary(now, eq, rpnl, upnl, fund, pos_snap, &counters)
                };
                summary["process_online"] = serde_json::json!(true);
                summary["readiness_mode"] = serde_json::json!(readiness_mode);
                summary["sync_status"] = sync_status;
                summary["has_open_or_carried_position"] = serde_json::json!(has_open_pos);
                summary["exchange_fees_usd"] = serde_json::json!(exch_fees.map(|d| d.to_string()));
                summary["stop_loss"] = serde_json::json!(stop_loss);
                summary["order_lifecycle"] = stats.into();
                summary["position_audit"] = audits.into();
                for (sym, tracker) in &trackers {
                    if let Some(qty) = summary["positions"][sym.as_str()]["qty"].as_str()
                        .and_then(|v| v.parse::<Decimal>().ok())
                    {
                        if !qty.is_zero() && qty.abs() < tracker.spec.effective_min_qty() {
                            summary["below_minimum"][sym.as_str()] = serde_json::json!({
                                "qty":qty, "min_qty":tracker.spec.effective_min_qty()
                            });
                        }
                    }
                    let ref_bid = qfex_store.get(sym).await.map(|b| b.best_bid);
                    let observe_only = ref_bid
                        .map(|px| is_observe_only_for_open(&tracker.spec, &tracker.cfg, px))
                        .unwrap_or(false);
                    if let Some(rule) = tracker.cfg.pilot {
                        summary["pilot"][sym.as_str()] = serde_json::json!({
                            "rule":format!("{rule:?}"), "checks":tracker.pilot_checks,
                            "entry_quote_ticks":tracker.pilot_quotes,
                            "raw_signal_ticks":tracker.pilot_signals,
                            "min_qty":tracker.spec.effective_min_qty(),
                            "min_order_usd":ref_bid.map(|px| px * tracker.spec.effective_min_qty()),
                            "observe_only": observe_only,
                        });
                    }
                    let elapsed = tracker.halt_since_ms.map_or(0, |start| now.saturating_sub(start));
                    summary["market_halts"][sym.as_str()] = serde_json::json!({
                        "reason": tracker.last_halt_reason,
                        "total_ms": tracker.halted_ms + elapsed,
                    });
                }
                summary["session_id"] = serde_json::json!(session);
                append_ledger_jsonl(&ledger_path, &summary);
                let _ = sqlite.record_account_snapshot(&session, &summary);
                info!(summary = %summary, "ledger_summary");
            }
        }

        if draining || !risk_checked || symbols_to_eval.is_empty() {
            continue;
        }

        let now = now_ms();
        let is_ready = {
            let st = exec_handle.state.read().await;
            st.is_ready_to_quote(now)
        };
        if !is_ready {
            if let Some(alert) = exec_handle
                .state
                .write()
                .await
                .evaluate_sync_alert(now, &symbols, 60_000)
            {
                warn!(alert = %alert, "QFEX sync blocked; quoting frozen");
                write_event(alert);
            }
            if ready_logged {
                ready_logged = false;
                for tracker in trackers.values_mut() {
                    tracker.end_halt(now);
                }
            }
            continue;
        }
        if !ready_logged {
            ready_logged = true;
            let positions = exec_handle.state.read().await.positions_snapshot(&symbols);
            write_event(
                serde_json::json!({"event":"position_baseline","ts_ms":now,"positions":positions}),
            );
            info!("private WS initial sync gate passed; quoting enabled");
        }

        let unix_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_secs() as i64;
        let is_rth = is_us_rth_epoch_secs(unix_secs);

        // 计算各标的当前绝对名义敞口用于组合上限检查
        let mut mids = HashMap::new();
        for sym in &symbols {
            if let Some(book) = qfex_store.get(sym).await {
                mids.insert(sym.clone(), book.mid());
            }
        }

        for sym in symbols_to_eval {
            let Some(tracker) = trackers.get_mut(&sym) else {
                continue;
            };
            let Some(book) = qfex_store.get(&sym).await else {
                for (side, last) in [
                    ("BUY", &mut tracker.last_bid_quote_ms),
                    ("SELL", &mut tracker.last_ask_quote_ms),
                ] {
                    reconcile_side(
                        &exec_handle,
                        &sym,
                        side,
                        None,
                        None,
                        true,
                        "missing_book",
                        0,
                        last,
                        now,
                    )
                    .await;
                }
                continue;
            };
            let lighter_sig = lighter_store.get_signal(&sym, now).await;

            // 更新 60s 基差 EMA（使用分标的 lighter_max_spread_bps 覆盖）
            let eff_max_spread = tracker
                .cfg
                .lighter_max_spread_bps
                .unwrap_or(filter_cfg.max_spread_bps);
            if let Some(ref sig) = lighter_sig {
                if sig.ws_age_ms <= filter_cfg.max_ws_age_ms
                    && sig.spread_bps <= eff_max_spread
                {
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

            let (pos_qty, holding_secs, other_notional) = {
                let st = exec_handle.state.read().await;
                let other = symbols
                    .iter()
                    .filter(|s| *s != &sym)
                    .map(|s| match mids.get(s) {
                        Some(&mid) => st.exposure(s, mid),
                        None if !st.position_qty(s).is_zero() => risk_cfg.max_combined_notional_usd,
                        None => st.exposure(s, Decimal::ZERO),
                    })
                    .sum();
                (
                    st.position_qty(&sym),
                    st.position_holding_secs(&sym, now),
                    other,
                )
            };

            let mstate = MarketRuntimeState {
                position_qty: pos_qty,
                holding_secs,
                other_markets_abs_notional_usd: other_notional,
                basis_ema_bps: tracker.basis_ema_bps,
                now_ms: now,
                bid_cooldown_until_ms: tracker.bid_cooldown_until_ms,
                ask_cooldown_until_ms: tracker.ask_cooldown_until_ms,
            };

            if let Some(rule) = tracker.cfg.pilot {
                if is_rth && crate::config::PilotRule::allowed(now, false)
                    && book.age_ms(now) <= risk_cfg.qfex_bbo_max_age_ms
                    && (rule.accepts(book.best_bid, book.best_bid_qty, book.best_ask_qty, book.spread_bps())
                        || rule.accepts(book.best_ask, book.best_ask_qty, book.best_bid_qty, book.spread_bps()))
                {
                    tracker.pilot_signals += 1;
                }
            }
            match evaluate_quote(
                &tracker.spec,
                &tracker.cfg,
                risk_cfg,
                filter_cfg,
                &book,
                lighter_sig.as_ref(),
                &mstate,
                is_rth,
            ) {
                QuoteAction::CancelAllHalt { reason } => {
                    if reason.starts_with("LIGHTER_") {
                        counters
                            .lighter_invalid_ticks
                            .fetch_add(1, Ordering::Relaxed);
                        counters
                            .lighter_offline_halts
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    if tracker.last_halt_reason != Some(reason) {
                        warn!(symbol = %sym, reason = reason, "per-market halt active; cancelling open orders");
                        tracker.halt_since_ms.get_or_insert(now);
                        tracker.last_halt_reason = Some(reason);
                        let is_hard_cutoff_open = reason == "PILOT_CLOSED" && !pos_qty.is_zero();
                        let _ = sqlite.record_risk_event(&RiskEventRecord {
                            session_id: session.clone(),
                            ts_ms: now,
                            event_type: if is_hard_cutoff_open {
                                "manual_intervention_required".into()
                            } else {
                                "market_halt".into()
                            },
                            symbol: Some(sym.clone()),
                            severity: if is_hard_cutoff_open { "CRITICAL" } else { "WARN" }.into(),
                            reason: reason.to_string(),
                            details_json: serde_json::json!({"position_qty": pos_qty.to_string()}).to_string(),
                        });
                        if is_hard_cutoff_open {
                            write_event(serde_json::json!({
                                "event": "unclosed_position_manual_handoff",
                                "ts_ms": now,
                                "symbol": sym,
                                "position_qty": pos_qty.to_string(),
                                "reason": reason,
                            }));
                        }
                    }
                    reconcile_side(
                        &exec_handle,
                        &sym,
                        "BUY",
                        None,
                        None,
                        true,
                        reason,
                        tracker.cfg.min_requote_ms,
                        &mut tracker.last_bid_quote_ms,
                        now,
                    )
                    .await;
                    reconcile_side(
                        &exec_handle,
                        &sym,
                        "SELL",
                        None,
                        None,
                        true,
                        reason,
                        tracker.cfg.min_requote_ms,
                        &mut tracker.last_ask_quote_ms,
                        now,
                    )
                    .await;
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
                    ..
                } => {
                    tracker.end_halt(now);
                    if tracker.cfg.pilot.is_some() {
                        tracker.pilot_checks += 1;
                        if bid.iter().chain(ask.iter()).any(|o| !o.reduce_only) {
                            tracker.pilot_quotes += 1;
                        }
                    }
                    tracker.bid_cooldown_until_ms = new_bid_cooldown_until_ms;
                    tracker.ask_cooldown_until_ms = new_ask_cooldown_until_ms;

                    if lighter_valid {
                        counters.lighter_valid_ticks.fetch_add(1, Ordering::Relaxed);
                    } else {
                        counters
                            .lighter_invalid_ticks
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    if lighter_jump_triggered {
                        counters
                            .lighter_jump_cancels
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    if basis_defend_triggered {
                        counters.basis_defends.fetch_add(1, Ordering::Relaxed);
                    }

                    reconcile_side(
                        &exec_handle,
                        &sym,
                        "BUY",
                        bid.as_ref(),
                        (lighter_valid && now >= tracker.bid_cooldown_until_ms).then_some(&tracker.spec),
                        emergency_cancel_bid,
                        if emergency_cancel_bid {
                            "emergency"
                        } else if bid.is_some() {
                            "replace"
                        } else {
                            "withdraw"
                        },
                        tracker.cfg.min_requote_ms,
                        &mut tracker.last_bid_quote_ms,
                        now,
                    )
                    .await;
                    reconcile_side(
                        &exec_handle,
                        &sym,
                        "SELL",
                        ask.as_ref(),
                        (lighter_valid && now >= tracker.ask_cooldown_until_ms).then_some(&tracker.spec),
                        emergency_cancel_ask,
                        if emergency_cancel_ask {
                            "emergency"
                        } else if ask.is_some() {
                            "replace"
                        } else {
                            "withdraw"
                        },
                        tracker.cfg.min_requote_ms,
                        &mut tracker.last_ask_quote_ms,
                        now,
                    )
                    .await;
                }
            }
        }
    }

    let _ = tokio::time::timeout(Duration::from_secs(3), trade_task).await;
    if let Some(err_msg) = drain_exit_err {
        bail!("{err_msg}");
    }
    info!("qfex-rwa-mm live engine stopped cleanly");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checkpoint_survives_restart_and_fails_closed() {
        let dir = std::env::temp_dir().join(generate_nonce());
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("risk.json");
        let mut g = StopLossGuard::restore(&path, 1).unwrap();
        g.update_and_check(300.into(), 1, 6.into(), 12.into());
        g.checkpoint(&path).unwrap();
        let mut restored = StopLossGuard::restore(&path, 100).unwrap();
        assert!(restored
            .update_and_check(294.into(), 100, 6.into(), 12.into())
            .unwrap()
            .contains("HOURLY"));
        restored.checkpoint(&path).unwrap();
        assert!(StopLossGuard::restore(&path, 101).is_err());
        g.update_and_check(295.into(), 3_600_001, 6.into(), 12.into());
        g.checkpoint(&path).unwrap();
        let mut restarted = StopLossGuard::restore(&path, 3_600_002).unwrap();
        assert!(restarted
            .update_and_check(288.into(), 3_600_003, 10.into(), 12.into())
            .unwrap()
            .contains("DAILY"));
        let pending = path.with_extension("pending");
        std::fs::write(&pending, b"interrupted").unwrap();
        assert!(StopLossGuard::restore(&path, 3_600_004).is_err());
        std::fs::remove_file(pending).unwrap();
        std::fs::write(&path, b"{}").unwrap();
        assert!(StopLossGuard::restore(&path, 3_600_004).is_err());
        std::fs::remove_file(path).unwrap();
        std::fs::remove_dir(dir).unwrap();
    }

    #[test]
    fn stop_loss_is_latched_and_checks_boundary_before_reset() {
        let mut g = StopLossGuard::new(0);
        let mut check = |eq: i64, now| g.update_and_check(eq.into(), now, 2.into(), 5.into());
        assert!(check(100, 0).is_none());
        assert!(check(98, 3_600_000).unwrap().contains("HOURLY"));
        assert!(check(101, 3_600_001).is_some());
        let mut g = StopLossGuard::new(0);
        assert!(g
            .update_and_check(0.into(), 0, 2.into(), 5.into())
            .is_some());
    }

    #[test]
    fn daily_baseline_advances_after_24_hours() {
        let mut g = StopLossGuard::new(0);
        for (now, eq) in [(0, 100), (86_400_000, 96), (86_400_001, 94)] {
            assert!(g
                .update_and_check(eq.into(), now, 10.into(), 5.into())
                .is_none());
        }
        assert_eq!(g.start_equity, Some(96.into()));
    }

    #[test]
    fn blocks_startup_when_legacy_stop_loss_checkpoint_is_unmigrated() {
        let base = std::env::temp_dir().join(generate_nonce());
        let old_dir = base.join("logs");
        let new_dir = base.join("data/qfex");
        std::fs::create_dir_all(&old_dir).unwrap();
        std::fs::create_dir_all(&new_dir).unwrap();

        let old_file = old_dir.join("stop_loss_mainnet.json");
        let new_file = new_dir.join("stop_loss_mainnet.json");
        std::fs::write(&old_file, b"{}").unwrap();

        // Missing in new_dir while present in old_dir => fail closed.
        assert!(ensure_no_unmigrated_stop_loss_checkpoint(&new_file, &[old_file.clone()]).is_err());

        // Same directory => allowed.
        assert!(ensure_no_unmigrated_stop_loss_checkpoint(&old_file, &[old_file.clone()]).is_ok());

        // After migrating into new_dir => allowed.
        std::fs::write(&new_file, b"{}").unwrap();
        assert!(ensure_no_unmigrated_stop_loss_checkpoint(&new_file, &[old_file]).is_ok());

        let _ = std::fs::remove_dir_all(&base);
    }
}
