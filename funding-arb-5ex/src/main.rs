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

    let risk = RiskManager::new(cfg.risk.clone(), stop_loss_path, now_secs)?;
    let ledger = LedgerStore::open_with_identity(
        &data_dir,
        &sqlite_file,
        &jsonl_file,
        &ledger_identity,
    )?;

    let router = if live_mode {
        let creds = LiveCredentials::from_env();
        info!(?creds, "initializing LIVE execution router");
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
                                if let Err(e) = engine.apply_funding_settlement(types::FundingSettlement {
                                    settlement_id: settlement_id.clone(),
                                    pair_id: pair_id.clone(),
                                    venue: v,
                                    symbol: symbol.clone(),
                                    amount_usd: *amount_usd,
                                    ts_ms: *ts_ms,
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
                        } else if let Some(disconnected_venue) = market.apply_event(wev) {
                            engine.on_venue_disconnect(Some(disconnected_venue), "venue_feed_down", now_ms).await;
                        }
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
