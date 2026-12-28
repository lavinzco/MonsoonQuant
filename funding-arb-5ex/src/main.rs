mod config;
mod execution;
mod marketdata;
mod risk;
mod storage;
mod strategy;
mod types;

use anyhow::Result;
use clap::{Parser, ValueEnum};
use config::{enforce_mainnet_safety_gate, Arb5Config, LiveCredentials};
use execution::ExecutionRouter;
use marketdata::uds_client::{spawn_feed_reader, FeedEvent, FeedSource};
use marketdata::MarketState;
use risk::RiskManager;
use std::path::PathBuf;
use std::time::Duration;
use storage::LedgerStore;
use strategy::engine::Arb5Engine;
use tokio::sync::mpsc;
use tracing::{info, warn};

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum RunMode {
    Paper,
    Live,
}

#[derive(Debug, Parser)]
#[command(
    name = "funding-arb-5ex",
    about = "MonsoonQuant 5-Exchange (BULK/ARCUS/LIGHTER/ENTROPY/RISEX) Funding-Rate Arbitrage Engine"
)]
struct Cli {
    #[arg(long, default_value = "config/arb5_funding.toml")]
    config: PathBuf,

    #[arg(long, default_value = "paper")]
    env: String,

    #[arg(long, value_enum, default_value = "paper")]
    mode: RunMode,

    #[arg(long, default_value_t = false)]
    confirm_mainnet: bool,

    /// Read account positions and settlement coverage, without opening the ledger or trading.
    #[arg(long)]
    inspect_accounts: bool,

    #[arg(long)]
    uds: Option<PathBuf>,

    #[arg(long)]
    tcp: Option<String>,

    #[arg(long)]
    tape: Option<PathBuf>,

    #[arg(long, default_value = "default")]
    account_tag: String,

    #[arg(long, default_value_t = 0)]
    duration_secs: u64,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .json()
        .init();

    let cli = Cli::parse();
    let cfg = Arb5Config::load(&cli.config)?;
    let live_mode = cli.mode == RunMode::Live;

    enforce_mainnet_safety_gate(&cfg, &cli.env, live_mode, cli.confirm_mainnet)?;

    let mode_tag = if live_mode { "live" } else { "paper" };
    let ledger_identity = format!("{mode_tag}:{}:{}", cli.env, cli.account_tag);
    let data_dir = PathBuf::from(&cfg.storage.data_dir);
    let stop_loss_path = data_dir.join(format!(
        "{}_{}_{}_{}.json",
        cfg.storage.stop_loss_prefix, mode_tag, cli.env, cli.account_tag
    ));
    let sqlite_file = format!(
        "{}_{}_{}_{}",
        mode_tag, cli.env, cli.account_tag, cfg.storage.sqlite_filename
    );
    let jsonl_file = format!(
        "{}_{}_{}_{}",
        mode_tag, cli.env, cli.account_tag, cfg.storage.jsonl_filename
    );
    let now_secs = chrono::Utc::now().timestamp();

    if cli.inspect_accounts {
        anyhow::ensure!(live_mode, "inspection needs live credentials");
        let router = ExecutionRouter::new_live(cfg.clone(), &LiveCredentials::from_env())?;
        for (venue, result) in router.query_all_snapshots().await {
            let snap = result.map_err(|_| anyhow::anyhow!("snapshot unavailable for {venue}"))?;
            println!("SNAP {}", serde_json::json!({"venue": venue.as_str(),
                "positions":snap.positions,"orders":snap.open_order_ids.len(),
                "equity":snap.equity_usd,"available":snap.available_margin_usd}));
        }
        let db = rusqlite::Connection::open_with_flags(data_dir.join(&sqlite_file),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let mut stmt = db.prepare("SELECT t.payload_json FROM tracked_orders t JOIN positions p
            ON p.pair_id=t.pair_id WHERE t.venue='lighter' AND t.status='Filled' AND p.state!='Flat'")?;
        let orders = stmt.query_map([], |r| r.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
        for raw in orders {
            let order: types::TrackedOrder = serde_json::from_str(&raw)?;
            let req = types::OrderQuery {
                venue: order.venue, symbol: order.symbol, raw_symbol: order.raw_symbol,
                market_id: order.market_id, client_order_id: order.client_order_id,
                exchange_order_id: order.exchange_order_id, expected_qty: order.qty,
            };
            let ack = router.query_order(&req).await.map_err(|_| anyhow::anyhow!("order lookup failed"))?;
            println!("FILL {}", serde_json::json!({"symbol":req.symbol, "side":order.side,
                "qty":ack.filled_qty,"px":ack.avg_fill_px,"recorded":order.avg_fill_px}));
        }
        for (venue, ex) in router.funding_sources() {
            let rows = ex.funding_history(now_secs * 1000 - 86_400_000).await
                .map_err(|_| anyhow::anyhow!("funding unavailable for {venue}"))?;
            println!("FUND {venue} {}", rows.len());
        }
        return Ok(());
    }

    let risk = RiskManager::new(cfg.risk.clone(), stop_loss_path, now_secs)?;
    let ledger = LedgerStore::open_with_identity(
        &data_dir,
        &sqlite_file,
        &jsonl_file,
        &ledger_identity,
    )?;

    let router = if live_mode {
        let creds = LiveCredentials::from_env();
        info!("initializing LIVE execution router");
        ExecutionRouter::new_live(cfg.clone(), &creds)?
    } else {
        info!("initializing PAPER (dry-run) execution router");
        ExecutionRouter::new_paper(cfg.clone())
    };

    let feed_source = if let Some(tape) = cli.tape {
        FeedSource::Tape(tape)
    } else if let Some(tcp) = cli.tcp.or_else(|| {
        if cfg.transport.tcp_addr.is_empty() {
            None
        } else {
            Some(cfg.transport.tcp_addr.clone())
        }
    }) {
        FeedSource::Tcp(tcp)
    } else {
        let uds = cli
            .uds
            .unwrap_or_else(|| PathBuf::from(&cfg.transport.uds_path));
        FeedSource::Uds(uds)
    };

    info!(
        mode = ?cli.mode,
        env = %cli.env,
        ?feed_source,
        exec_mode = ?cfg.strategy.execution_mode,
        "starting MonsoonQuant 5-exchange funding arbitrage engine"
    );

    let (tx, mut rx) = mpsc::channel::<FeedEvent>(4096);
    let _reader = spawn_feed_reader(feed_source, tx);

    let mut market = MarketState::default();
    let mut engine = Arb5Engine::new(cfg.clone(), risk, router, ledger);
    // P1-4: Restore persisted positions/orders/PnL and reconcile on startup
    engine
        .recover_from_storage(chrono::Utc::now().timestamp_millis())
        .await?;

    // Dedicated bounded workers keep account HTTP latency out of the execution loop.
    let (funding_tx, mut funding_rx) = tokio::sync::mpsc::channel(8);
    let (fills_tx, mut fills_rx) = tokio::sync::mpsc::channel(8);
    let mut fill_watermarks: std::collections::HashMap<types::Venue, std::sync::Arc<std::sync::atomic::AtomicI64>> =
        std::collections::HashMap::new();
    if live_mode {
        for (venue, ex) in engine.router.funding_sources() {
            let tx = funding_tx.clone();
            tokio::spawn(async move {
                loop {
                    let since = chrono::Utc::now().timestamp_millis() - 86_400_000;
                    let batch = tokio::time::timeout(Duration::from_secs(20), ex.funding_history(since))
                        .await.unwrap_or_else(|_| Err(anyhow::anyhow!("funding timeout")));
                    if tx.send((venue, since, batch)).await.is_err() { break; }
                    tokio::time::sleep(Duration::from_secs(120)).await;
                }
            });
        }
        for (venue, ex) in engine.router.fill_history_sources() {
            let init_wm = engine
                .ledger
                .load_fill_watermark_ms(venue)
                .ok()
                .flatten()
                .unwrap_or_else(|| chrono::Utc::now().timestamp_millis() - 86_400_000);
            let wm_atomic = std::sync::Arc::new(std::sync::atomic::AtomicI64::new(init_wm));
            fill_watermarks.insert(venue, wm_atomic.clone());
            let tx = fills_tx.clone();
            tokio::spawn(async move {
                loop {
                    let wm = wm_atomic.load(std::sync::atomic::Ordering::SeqCst);
                    let since = wm.saturating_sub(300_000).max(0);
                    let batch = tokio::time::timeout(
                        Duration::from_secs(20),
                        ex.execution_fills_history(since),
                    )
                    .await
                    .unwrap_or_else(|_| Err(anyhow::anyhow!("execution fills timeout")));
                    if tx.send((venue, batch)).await.is_err() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_secs(60)).await;
                }
            });
        }
    }
    drop(funding_tx);
    drop(fills_tx);
    let mut eval_interval =
        tokio::time::interval(Duration::from_millis(cfg.strategy.eval_interval_ms));
    let deadline = if cli.duration_secs > 0 {
        Some(tokio::time::Instant::now() + Duration::from_secs(cli.duration_secs))
    } else {
        None
    };

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                warn!("received Ctrl+C — cancelling strategy-owned resting quotes and shutting down");
                engine.shutdown(chrono::Utc::now().timestamp_millis()).await;
                break;
            }
            _ = async {
                if let Some(d) = deadline {
                    tokio::time::sleep_until(d).await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                info!(duration_secs = cli.duration_secs, "duration elapsed — cancelling strategy-owned orders and shutting down");
                engine.shutdown(chrono::Utc::now().timestamp_millis()).await;
                break;
            }
            Some(fev) = rx.recv() => {
                let now_ms = chrono::Utc::now().timestamp_millis();
                match fev {
                    FeedEvent::TransportConnected => {
                        market.transport_connected = true;
                        info!("marketdata transport connected");
                    }
                    FeedEvent::TransportDisconnected(reason) => {
                        market.clear_all();
                        engine.on_venue_disconnect(None, &reason, now_ms).await;
                    }
                    FeedEvent::Wire(wev) => {
                        if let marketdata::WireEvent::FundingSettlement {
                            settlement_id,
                            pair_id,
                            venue,
                            symbol,
                            amount_usd,
                            ts_ms,
                        } = &wev
                        {
                            if let Some(v) = types::Venue::from_str_opt(venue) {
                                if live_mode && execution::funding::supported(v) {
                                    // Account history is authoritative, never mix gateway IDs.
                                    continue;
                                }
                                if let Err(e) = engine.apply_funding_settlement(types::FundingSettlement {
                                    settlement_id: settlement_id.clone(),
                                    pair_id: pair_id.clone(),
                                    venue: v,
                                    symbol: symbol.clone(),
                                    amount_usd: *amount_usd,
                                    ts_ms: *ts_ms,
                                    recorded_ms: Some(now_ms),
                                }) {
                                    warn!(
                                        settlement_id = %settlement_id,
                                        error = %e,
                                        "failed to persist funding settlement atomically — recording risk alert"
                                    );
                                    let _ = engine.ledger.record_risk_event(
                                        now_ms,
                                        "FUNDING_SETTLEMENT_ERROR",
                                        &format!("settlement_id={settlement_id} err={e}"),
                                    );
                                }
                            }
                        } else {
                            let sym_invalidation = match &wev {
                                marketdata::WireEvent::FeedStatus {
                                    venue,
                                    connected: true,
                                    symbol: Some(sym),
                                    reason,
                                    ..
                                } if !sym.trim().is_empty() => types::Venue::from_str_opt(venue)
                                    .map(|v| (v, sym.trim().to_string(), reason.clone())),
                                _ => None,
                            };
                            if let Some(disconnected_venue) = market.apply_event(wev) {
                                engine.on_venue_disconnect(Some(disconnected_venue), "venue_feed_down", now_ms).await;
                            } else if let Some((inv_venue, inv_sym, inv_reason)) = sym_invalidation {
                                engine
                                    .on_symbol_book_invalidated(inv_venue, &inv_sym, &inv_reason, &market, now_ms)
                                    .await;
                            }
                        }
                    }
                }
            }
            Some((venue, since, batch)) = funding_rx.recv() => {
                let now = chrono::Utc::now().timestamp_millis();
                match batch {
                    Ok(rows) => match engine.ingest_funding_batch(venue, since, rows, now) {
                        Ok(report) if report.attribution_errors > 0 => {
                            warn!(
                                %venue,
                                applied = report.applied,
                                duplicates = report.duplicates,
                                unmatched = report.unmatched,
                                attribution_errors = report.attribution_errors,
                                "funding history batch completed with attribution errors"
                            );
                        }
                        Ok(_) => {}
                        Err(err) => {
                            warn!(%venue, %err, "funding history batch failed");
                            let _ = engine.ledger.record_risk_event(
                                now,
                                "FUNDING_HISTORY_ERROR",
                                &format!("venue={venue} err={err}"),
                            );
                        }
                    },
                    Err(err) => {
                        warn!(%venue, %err, "funding history incomplete");
                        let _ = engine.ledger.record_risk_event(
                            now,
                            "FUNDING_HISTORY_ERROR",
                            &format!("venue={venue} err={err}"),
                        );
                    }
                }
            }
            Some((venue, batch)) = fills_rx.recv() => {
                let now = chrono::Utc::now().timestamp_millis();
                match batch {
                    Ok(rows) => {
                        let max_ts = rows
                            .iter()
                            .map(|f| f.executed_ts_ms)
                            .filter(|t| *t > 0)
                            .max()
                            .unwrap_or(now);
                        match engine.ingest_execution_fills(venue, rows, now) {
                            Ok(report) => {
                                if let Some(wm) = fill_watermarks.get(&venue) {
                                    wm.fetch_max(max_ts, std::sync::atomic::Ordering::SeqCst);
                                }
                                let _ = engine.ledger.save_fill_watermark_ms(venue, max_ts);
                                if report.order_fees_backfilled > 0 || report.conflicts > 0 {
                                    info!(
                                        %venue,
                                        inserted = report.inserted,
                                        fee_upgraded = report.fee_upgraded,
                                        order_fees_backfilled = report.order_fees_backfilled,
                                        fee_delta_usd = report.fee_delta_usd,
                                        conflicts = report.conflicts,
                                        "execution fills reconciliation batch processed"
                                    );
                                }
                            }
                            Err(err) => {
                                warn!(%venue, %err, "execution fills reconciliation batch failed — retaining watermark for retry");
                                let _ = engine.ledger.record_risk_event(
                                    now,
                                    "EXECUTION_FILLS_ERROR",
                                    &format!("venue={venue} err={err}"),
                                );
                            }
                        }
                    }
                    Err(err) => {
                        warn!(%venue, %err, "execution fills history fetch failed or truncated — retaining watermark for retry");
                        let _ = engine.ledger.record_risk_event(
                            now,
                            "EXECUTION_FILLS_GAP_OR_ERROR",
                            &format!("venue={venue} err={err}"),
                        );
                    }
                }
            }
            _ = eval_interval.tick() => {
                let now_ms = chrono::Utc::now().timestamp_millis();
                if let Err(e) = engine.on_tick(&market, now_ms).await {
                    warn!(error = %e, "engine tick error");
                }
            }
        }
    }

    let final_eq = engine.compute_equity_usd(&market);
    info!(
        active_pairs = engine
            .positions
            .values()
            .filter(|p| p.state != types::PairState::Flat)
            .count(),
        realized_pnl_usd = format!("{:.2}", engine.realized_pnl_usd),
        equity_usd = format!("{:.2}", final_eq),
        "funding-arb-5ex shutdown summary"
    );
    Ok(())
}

#[cfg(test)]
mod review_regression_tests;
