mod auth;
mod config;
mod execution;
mod live;
mod marketdata;
mod probe;
mod protocol;
mod risk;
mod storage;
mod strategy;
mod telemetry;

use anyhow::{bail, Result};
use clap::Parser;
use config::{AppConfig, NetworkEnv};
use std::path::PathBuf;
use tracing::info;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(
    name = "qfex-rwa-mm",
    about = "QFEX 0 bps ALO Strategy, Risk & Order Persistence Engine (Go UDS Gateway -> Rust Engine -> SQLite/JSONL)"
)]
struct Cli {
    /// Target environment (default: uat)
    #[arg(long, value_enum, default_value_t = NetworkEnv::Uat)]
    env: NetworkEnv,

    /// Mandatory safety interlock for any mainnet write operation (--probe-rtt / --live)
    #[arg(long, default_value_t = false)]
    confirm_mainnet: bool,

    /// Path to TOML config (e.g. ../config/qfex_300u.toml or config/live_300u.toml)
    #[arg(long, default_value = "config/stage1_probe.toml")]
    config: PathBuf,

    /// Override Unix Domain Socket path for Go marketdata gateway (forces external gateway mode)
    #[arg(long)]
    uds: Option<PathBuf>,

    /// Mode 1: zero-write connectivity, /refdata precision & private auth/balance check
    #[arg(long, conflicts_with_all = ["probe_rtt", "live", "paper"])]
    dry_run: bool,

    /// Mode 2: far-off Post-Only (ALO) place + cancel RTT & raw JSON Schema probe
    #[arg(long, conflicts_with_all = ["dry_run", "live", "paper"])]
    probe_rtt: bool,

    /// Mode 3: Stage 2 live 0 bps ALO market making (Go UDS gateway or built-in WS)
    #[arg(long, conflicts_with_all = ["dry_run", "probe_rtt", "paper"])]
    live: bool,

    /// Mode 4: Local paper-trading engine consuming Go UDS marketdata + full SQLite/JSONL persistence
    #[arg(long, conflicts_with_all = ["dry_run", "probe_rtt", "live"])]
    paper: bool,

    /// Optional duration limit (seconds) for --paper mode
    #[arg(long)]
    paper_duration_secs: Option<u64>,

    /// Treat all timestamps as US RTH in --paper mode so quoting works 24/7 during local testing
    #[arg(long, default_value_t = false)]
    ignore_rth: bool,

    /// Target symbol for --probe-rtt
    #[arg(long, default_value = "MSTR-USD")]
    probe_symbol: String,

    /// Number of place+cancel rounds for --probe-rtt
    #[arg(long, default_value_t = 10)]
    probe_rounds: usize,

    /// Cancel by client_order_id instead of exchange order_id during --probe-rtt
    #[arg(long, default_value_t = false)]
    probe_cancel_by_client_id: bool,

    /// Skip cancel_on_disconnect arming during --probe-rtt
    #[arg(long, default_value_t = false)]
    skip_cod: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    let effective_env = cli.env.effective_env();

    // 绝对安全红线：主网任何写操作（--probe-rtt / --live，含通过 QFEX_*_URL 指向 qfex.com）必须显式双开关 --confirm-mainnet
    if (cli.probe_rtt || cli.live) && effective_env == NetworkEnv::Mainnet && !cli.confirm_mainnet {
        bail!("refusing to run mainnet write operation without explicit --confirm-mainnet");
    }

    let cfg = AppConfig::load(&cli.config)?;
    info!(
        cli_env = cli.env.as_str(),
        env = effective_env.as_str(),
        config = %cli.config.display(),
        "qfex-rwa-mm starting"
    );

    if cli.dry_run {
        probe::run_dry_run(effective_env, &cfg).await?;
    } else if cli.probe_rtt {
        probe::run_probe_rtt(
            effective_env,
            &cfg,
            &cli.probe_symbol,
            cli.probe_rounds,
            cli.probe_cancel_by_client_id,
            cli.skip_cod,
        )
        .await?;
    } else if cli.live {
        live::run_live(effective_env, &cfg, cli.uds).await?;
    } else if cli.paper {
        execution::paper_exec::run_paper(&cfg, cli.uds, cli.paper_duration_secs, cli.ignore_rth)
            .await?;
    } else {
        bail!("must specify one of --dry-run, --probe-rtt, --live, or --paper");
    }

    Ok(())
}
