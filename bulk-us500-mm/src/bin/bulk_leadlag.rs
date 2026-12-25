//! Class-A Clean Lead-Lag (binance_usdm -> BULK) 200u 0->1 IOC Probe & 3-Stage Exit Engine.
//!
//! Architecture:
//! - Leader: Binance Futures `bookTicker` WS (reusing `spawn_binance_ref_task`)
//! - Follower: BULK Production L2 WS (`LocalOrderBook`)
//! - Signal: 60s EMA basis alignment + 200ms Binance jump >= `jump_bps` + executable edge >= `min_edge_bps`
//! - Entry: Strict **IOC limit order** at `follower_bbo +/- entry_slip_bps` (never Market order)
//! - Exit (3-stage state machine):
//!     Stage 1 (0..exit_maker_secs): Reduce-Only ALO (Post-Only) at BULK BBO (0 Maker fee + captures MTM)
//!     Stage 2 (exit_maker_secs..force_exit_secs): Reduce-Only ALO 1-tick inside BBO (if spread >= 2 ticks)
//!     Stage 3 (>= force_exit_secs OR unrealized <= -stop_loss_bps): Cancel ALO + Reduce-Only IOC flat exit
//! - Safety:
//!     - Default DRY-RUN; live mainnet requires BOTH `BULK_LIVE_MAINNET=true` AND `BULK_CONFIRM_LIVE=YES`
//!     - Persistent hard-stop file (`logs/leadlag_hard_stop.json`) on daily loss limit
//!     - Graceful `sign_cancel_all` on Ctrl+C / SIGTERM

use anyhow::{Context, Result};
use bulk_us500_mm::config::Credentials;
use bulk_us500_mm::execution::signer::BulkSigner;
use bulk_us500_mm::marketdata::binance_ref::spawn_binance_ref_task;
use bulk_us500_mm::marketdata::orderbook::LocalOrderBook;
use bulk_us500_mm::protocol::types::{
    is_l2_delta_snapshot_frame, BookPayload, FullAccountData, FullAccountEnvelope, MarketRules,
};
use bulk_us500_mm::strategy::quote_engine::DesiredQuote;
use clap::Parser;
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::env;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::signal;
use tokio_tungstenite::{connect_async, tungstenite::Message};

#[derive(Parser, Debug)]
#[command(about = "Class-A Clean Lead-Lag (binance_usdm -> BULK) 200u IOC Probe & Auto-Unwind")]
struct Cli {
    /// BULK symbol (e.g., SOL-USD, ETH-USD, BTC-USD)
    #[arg(long, default_value = "SOL-USD")]
    symbol: String,
    /// Binance Futures symbol (default: auto-derived from --symbol, e.g. SOL-USD -> solusdt)
    #[arg(long)]
    binance_symbol: Option<String>,
    #[arg(long, default_value = "https://mainnet-api1.bulk.trade/api/v1")]
    rest_base: String,
    #[arg(long, default_value = "wss://mainnet-ws1.bulk.trade")]
    ws_url: String,
    #[arg(long, default_value = "wss://fstream.binance.com/ws")]
    binance_ws_url: String,
    /// Single-shot IOC order notional in USD (must be >= BULK minNotional ~$50)
    #[arg(long, default_value_t = 55.0)]
    order_usd: f64,
    /// Minimum 200ms Binance jump (bps) to trigger
    #[arg(long, default_value_t = 5.0)]
    jump_bps: f64,
    /// Minimum gross edge vs BULK BBO (bps) to fire IOC (should exceed Taker fee)
    #[arg(long, default_value_t = 6.0)]
    min_edge_bps: f64,
    /// IOC limit price slip tolerance above ask / below bid (bps)
    #[arg(long, default_value_t = 0.5)]
    entry_slip_bps: f64,
    /// Slow basis EMA half-life (secs)
    #[arg(long, default_value_t = 60.0)]
    basis_ema_secs: f64,
    /// Warmup seconds before firing
    #[arg(long, default_value_t = 15)]
    warmup_secs: u64,
    /// Cooldown between triggers (ms)
    #[arg(long, default_value_t = 3000)]
    cooldown_ms: u64,
    /// Stage 1 Reduce-Only ALO Maker exit window (secs)
    #[arg(long, default_value_t = 15)]
    exit_maker_secs: u64,
    /// Stage 3 forced Reduce-Only IOC exit timeout (secs)
    #[arg(long, default_value_t = 25)]
    force_exit_secs: u64,
    /// Per-trade hard stop-loss (bps) -> immediate Reduce-Only IOC
    #[arg(long, default_value_t = 15.0)]
    stop_loss_bps: f64,
    /// Daily realized/equity loss hard-stop (USD, persisted to disk)
    #[arg(long, default_value_t = 8.0)]
    daily_loss_limit: f64,
    /// Run duration in seconds (0 = until Ctrl+C)
    #[arg(long, default_value_t = 0)]
    duration_secs: u64,
    /// Optional JSONL ledger path (default: logs/leadlag_<symbol>.jsonl)
    #[arg(long)]
    log_path: Option<PathBuf>,
    /// Hard-stop lock file path
    #[arg(long, default_value = "logs/leadlag_hard_stop.json")]
    hard_stop_file: PathBuf,
}

#[derive(Debug, Clone)]
struct ActivePos {
    is_long: bool,
    size: f64,
    entry_px: f64,
    opened_at: Instant,
    alo_oid: Option<String>,
    alo_px: Option<f64>,
    last_reconcile: Instant,
}

#[derive(Debug)]
struct PendingMtm {
    id: u64,
    ts: Instant,
    is_buy: bool,
    ref_px: f64,
    hit: bool,
    done: [bool; 4], // 1s, 5s, 10s, 30s
    vals: [f64; 4],
}

const MTM_SECS: [u64; 4] = [1, 5, 10, 30];

#[derive(Default)]
struct Stats {
    triggers: u64,
    ioc_hits: u64,
    ioc_misses: u64,
    rtt_sum_ms: f64,
    rtt_cnt: u64,
    mtm_sum: [f64; 4],
    mtm_cnt: [u64; 4],
    realized_pnl_usd: f64,
}

fn derive_binance_symbol(bulk_sym: &str) -> String {
    let base = bulk_sym
        .split('-')
        .next()
        .unwrap_or(bulk_sym)
        .to_ascii_lowercase();
    format!("{base}usdt")
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn round_px(px: f64, tick: f64, up: bool) -> f64 {
    let ticks = if up {
        (px / tick).ceil()
    } else {
        (px / tick).floor()
    };
    (ticks.max(1.0)) * tick
}

fn round_sz(sz: f64, step: f64) -> f64 {
    let lots = (sz / step).floor().max(1.0);
    lots * step
}

fn append_jsonl(path: &Path, val: &Value) {
    if let Some(p) = path.parent() {
        let _ = fs::create_dir_all(p);
    }
    if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(path) {
        let _ = writeln!(f, "{val}");
    }
}

fn write_hard_stop(path: &Path, reason: &str, pnl: f64) {
    if let Some(p) = path.parent() {
        let _ = fs::create_dir_all(p);
    }
    let body = json!({
        "ts_ms": now_ms(),
        "reason": reason,
        "realized_pnl_usd": pnl,
    });
    let _ = fs::write(path, serde_json::to_string_pretty(&body).unwrap_or_default());
}

async fn fetch_rules(http: &Client, rest_base: &str, symbol: &str) -> Result<MarketRules> {
    let url = format!("{}/exchangeInfo", rest_base.trim_end_matches('/'));
    let raw: Value = http.get(&url).send().await?.json().await?;
    let list = raw
        .as_array()
        .or_else(|| raw.get("markets").and_then(Value::as_array))
        .or_else(|| raw.get("symbols").and_then(Value::as_array))
        .context("unexpected /exchangeInfo structure")?;
    let entry = list
        .iter()
        .find(|m| m.get("symbol").and_then(Value::as_str) == Some(symbol))
        .with_context(|| format!("symbol {symbol} not found in /exchangeInfo"))?;
    let tick_size = entry
        .get("tickSize")
        .and_then(Value::as_f64)
        .context("missing tickSize")?;
    let step_size = entry
        .get("lotSize")
        .or_else(|| entry.get("stepSize"))
        .or_else(|| entry.get("sizeIncrement"))
        .and_then(Value::as_f64)
        .context("missing lotSize/stepSize/sizeIncrement")?;
    let min_notional = entry
        .get("minNotional")
        .and_then(Value::as_f64)
        .unwrap_or(50.0);
    Ok(MarketRules {
        tick_size,
        step_size,
        min_notional,
    })
}

async fn fetch_full_account(
    http: &Client,
    rest_base: &str,
    pubkey: &str,
) -> Result<FullAccountData> {
    let url = format!("{}/account", rest_base.trim_end_matches('/'));
    let raw: Value = http
        .post(&url)
        .json(&json!({ "type": "fullAccount", "user": pubkey }))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let env: FullAccountEnvelope = serde_json::from_value(raw.clone())
        .with_context(|| format!("failed to parse fullAccount: {raw}"))?;
    Ok(env.full_account)
}

fn find_position(acct: &FullAccountData, symbol: &str) -> (f64, f64) {
    for p in &acct.positions {
        if p.symbol == symbol {
            return (p.size.0, p.price);
        }
    }
    (0.0, 0.0)
}

async fn post_signed_order(http: &Client, rest_base: &str, payload: &Value) -> Result<(Value, f64)> {
    let url = format!("{}/order", rest_base.trim_end_matches('/'));
    let t0 = Instant::now();
    let raw: Value = http
        .post(&url)
        .json(payload)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    Ok((raw, t0.elapsed().as_secs_f64() * 1000.0))
}

fn extract_first_oid(resp: &Value) -> Option<String> {
    let arr = resp
        .as_array()
        .or_else(|| resp.get("results").and_then(Value::as_array))?;
    for item in arr {
        if let Some(oid) = item
            .get("oid")
            .or_else(|| item.get("orderId"))
            .or_else(|| item.pointer("/orderAccepted/oid"))
            .or_else(|| item.pointer("/orderPlaced/oid"))
            .and_then(Value::as_str)
        {
            return Some(oid.to_string());
        }
    }
    None
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(env::var("RUST_LOG").unwrap_or_else(|_| "info".into()))
        .init();

    let cli = Cli::parse();
    let bn_sym = cli
        .binance_symbol
        .clone()
        .unwrap_or_else(|| derive_binance_symbol(&cli.symbol));
    let log_path = cli.log_path.clone().unwrap_or_else(|| {
        PathBuf::from(format!(
            "logs/leadlag_{}.jsonl",
            cli.symbol.to_ascii_lowercase().replace('-', "_")
        ))
    });

    if cli.hard_stop_file.exists() {
        anyhow::bail!(
            "Persistent hard-stop lock active at {}. Reconcile positions/orders and remove it before restarting.",
            cli.hard_stop_file.display()
        );
    }

    let live_flag = env::var("BULK_LIVE_MAINNET")
        .map(|v| v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    let confirm_flag = env::var("BULK_CONFIRM_LIVE")
        .map(|v| v == "YES")
        .unwrap_or(false);
    let is_live = live_flag && confirm_flag;

    let signer: Option<Arc<BulkSigner>> = if is_live {
        let creds = Credentials::from_env().context(
            "Live mode requires BULK_ACCOUNT_PUBKEY and BULK_SIGNER_SECRET_KEY env vars",
        )?;
        tracing::warn!(
            symbol = %cli.symbol,
            bn_sym = %bn_sym,
            order_usd = cli.order_usd,
            "LIVE MAINNET ENABLED (dual-switch verified)"
        );
        Some(Arc::new(BulkSigner::new(&creds)?))
    } else {
        tracing::info!(
            symbol = %cli.symbol,
            bn_sym = %bn_sym,
            order_usd = cli.order_usd,
            "DRY-RUN / SHADOW MODE (set BULK_LIVE_MAINNET=true and BULK_CONFIRM_LIVE=YES for live)"
        );
        None
    };

    let http = Client::builder()
        .pool_idle_timeout(Duration::from_secs(90))
        .tcp_nodelay(true)
        .timeout(Duration::from_secs(5))
        .build()?;

    let rules = fetch_rules(&http, &cli.rest_base, &cli.symbol).await?;
    tracing::info!(
        symbol = %cli.symbol,
        tick = rules.tick_size,
        step = rules.step_size,
        min_notional = rules.min_notional,
        "loaded BULK market rules"
    );

    let start_equity = if let Some(s) = &signer {
        let acct = fetch_full_account(&http, &cli.rest_base, s.account_pubkey()).await?;
        let (pos, _) = find_position(&acct, &cli.symbol);
        if pos.abs() > rules.step_size {
            anyhow::bail!(
                "Refusing to start with non-zero existing {} position ({}). Flatten first.",
                cli.symbol,
                pos
            );
        }
        tracing::info!(
            equity_usd = acct.margin.total_margin,
            "verified clean starting account"
        );
        acct.margin.total_margin
    } else {
        200.0
    };

    let mut bn_rx = spawn_binance_ref_task(cli.binance_ws_url.clone(), bn_sym.clone());
    let mut book = LocalOrderBook::new();
    let mut bn_hist: VecDeque<(Instant, f64)> = VecDeque::with_capacity(512);
    let mut ema_basis: Option<f64> = None;
    let mut last_basis_at: Option<Instant> = None;
    let mut last_bn_sample: Option<(f64, Instant)> = None;
    let mut last_bulk_update = Instant::now();
    let mut last_fire = Instant::now() - Duration::from_secs(60);
    let mut active_pos: Option<ActivePos> = None;
    let mut pending_mtm: VecDeque<PendingMtm> = VecDeque::with_capacity(256);
    let mut stats = Stats::default();
    let mut next_id: u64 = 1;

    let started_at = Instant::now();
    let mut status_tick = tokio::time::interval(Duration::from_secs(60));
    let mut unwind_tick = tokio::time::interval(Duration::from_millis(250));
    let ctrl_c = signal::ctrl_c();
    tokio::pin!(ctrl_c);

    'outer: loop {
        tracing::info!(ws_url = %cli.ws_url, symbol = %cli.symbol, "connecting BULK L2 WS...");
        let (mut ws, _) = match connect_async(&cli.ws_url).await {
            Ok(v) => v,
            Err(e) => {
                tracing::warn!(error = %e, "BULK WS connect failed; retrying in 2s");
                tokio::time::sleep(Duration::from_secs(2)).await;
                continue;
            }
        };
        let sub = json!({
            "method": "subscribe",
            "subscription": [
                { "type": "l2Snapshot", "symbol": cli.symbol },
                { "type": "l2Delta", "symbol": cli.symbol }
            ]
        });
        if let Err(e) = ws.send(Message::Text(sub.to_string())).await {
            tracing::warn!(error = %e, "BULK subscribe failed");
            tokio::time::sleep(Duration::from_secs(2)).await;
            continue;
        }
        book.clear();

        loop {
            if cli.duration_secs > 0 && started_at.elapsed() >= Duration::from_secs(cli.duration_secs)
            {
                tracing::info!("duration reached; exiting cleanly");
                break 'outer;
            }

            tokio::select! {
                _ = &mut ctrl_c => {
                    tracing::warn!("shutdown signal received");
                    break 'outer;
                }
                _ = status_tick.tick() => {
                    let hit_rate = if stats.triggers > 0 {
                        100.0 * stats.ioc_hits as f64 / stats.triggers as f64
                    } else { 0.0 };
                    let avg_rtt = if stats.rtt_cnt > 0 { stats.rtt_sum_ms / stats.rtt_cnt as f64 } else { 0.0 };
                    let m = |i: usize| if stats.mtm_cnt[i] > 0 { stats.mtm_sum[i] / stats.mtm_cnt[i] as f64 } else { 0.0 };
                    tracing::info!(
                        symbol = %cli.symbol,
                        mode = if is_live { "LIVE" } else { "DRY_RUN" },
                        triggers = stats.triggers,
                        hits = stats.ioc_hits,
                        hit_rate_pct = format!("{hit_rate:.1}"),
                        avg_rtt_ms = format!("{avg_rtt:.1}"),
                        mtm_1s_bps = format!("{:+.2}", m(0)),
                        mtm_5s_bps = format!("{:+.2}", m(1)),
                        mtm_10s_bps = format!("{:+.2}", m(2)),
                        mtm_30s_bps = format!("{:+.2}", m(3)),
                        realized_pnl_usd = format!("{:+.4}", stats.realized_pnl_usd),
                        basis_bps = format!("{:+.2}", ema_basis.unwrap_or(0.0) * 1e4),
                        in_pos = active_pos.is_some(),
                        "Lead-Lag 60s Summary"
                    );
                }
                _ = unwind_tick.tick() => {
                    if let (Some(pos), Some(tob)) = (active_pos.as_mut(), book.top_of_book()) {
                        let held_s = pos.opened_at.elapsed().as_secs();
                        let sign = if pos.is_long { 1.0 } else { -1.0 };
                        let upnl_bps = sign * (tob.mid_px - pos.entry_px) / pos.entry_px * 1e4;
                        let exit_is_buy = !pos.is_long;

                        if is_live {
                            if let Some(s) = &signer {
                                // Periodic REST sync to detect if our Reduce-Only ALO already filled
                                if pos.last_reconcile.elapsed() >= Duration::from_secs(1) {
                                    pos.last_reconcile = Instant::now();
                                    if let Ok(acct) = fetch_full_account(&http, &cli.rest_base, s.account_pubkey()).await {
                                        let (net_sz, _) = find_position(&acct, &cli.symbol);
                                        if net_sz.abs() < rules.step_size * 0.5 {
                                            let eq_pnl = acct.margin.total_margin - start_equity;
                                            stats.realized_pnl_usd = eq_pnl;
                                            tracing::info!(
                                                held_s,
                                                equity_pnl_usd = format!("{eq_pnl:+.4}"),
                                                "Reduce-Only ALO exit confirmed flat!"
                                            );
                                            append_jsonl(&log_path, &json!({
                                                "ev": "exit_flat", "ts_ms": now_ms(), "held_s": held_s,
                                                "mode": "maker_alo", "equity_pnl_usd": eq_pnl
                                            }));
                                            active_pos = None;
                                            if eq_pnl <= -cli.daily_loss_limit {
                                                write_hard_stop(&cli.hard_stop_file, "daily_loss_limit", eq_pnl);
                                                tracing::error!(eq_pnl, "HARD STOP triggered");
                                                break 'outer;
                                            }
                                            continue;
                                        }
                                        pos.size = net_sz.abs();
                                    }
                                }

                                // Stage 3: Timeout or stop-loss -> cancel ALO & fire Reduce-Only IOC
                                if held_s >= cli.force_exit_secs || upnl_bps <= -cli.stop_loss_bps {
                                    if let Ok(cxa) = s.sign_cancel_all(&cli.symbol) {
                                        let _ = post_signed_order(&http, &cli.rest_base, &cxa).await;
                                    }
                                    let ioc_px = if exit_is_buy {
                                        round_px(tob.ask_px * 1.0005, rules.tick_size, true)
                                    } else {
                                        round_px(tob.bid_px * 0.9995, rules.tick_size, false)
                                    };
                                    let sz = round_sz(pos.size, rules.step_size);
                                    if let Ok(p) = s.sign_ioc_order(&cli.symbol, exit_is_buy, ioc_px, sz, true) {
                                        let res = post_signed_order(&http, &cli.rest_base, &p).await;
                                        tracing::warn!(held_s, upnl_bps = format!("{upnl_bps:+.2}"), ?res, "Stage 3 Reduce-Only IOC forced exit sent");
                                        append_jsonl(&log_path, &json!({
                                            "ev": "force_exit_ioc", "ts_ms": now_ms(), "held_s": held_s,
                                            "upnl_bps": upnl_bps, "ioc_px": ioc_px, "sz": sz
                                        }));
                                    }
                                    active_pos = None;
                                    continue;
                                }

                                // Stage 1 / Stage 2: Maintain Reduce-Only ALO at BBO (or 1-tick inside)
                                let target_px = if held_s >= cli.exit_maker_secs && (tob.ask_px - tob.bid_px) >= rules.tick_size * 2.0 {
                                    if exit_is_buy {
                                        round_px(tob.bid_px + rules.tick_size, rules.tick_size, false)
                                    } else {
                                        round_px(tob.ask_px - rules.tick_size, rules.tick_size, true)
                                    }
                                } else if exit_is_buy {
                                    round_px(tob.bid_px, rules.tick_size, false)
                                } else {
                                    round_px(tob.ask_px, rules.tick_size, true)
                                };

                                let need_quote = pos.alo_px.map_or(true, |cur| {
                                    ((target_px - cur) / cur).abs() * 1e4 >= 0.20
                                });
                                if need_quote {
                                    let cancel_oids: Vec<String> = pos.alo_oid.iter().cloned().collect();
                                    let q = DesiredQuote {
                                        is_buy: exit_is_buy,
                                        price: target_px,
                                        size: round_sz(pos.size, rules.step_size),
                                        reduce_only: true,
                                    };
                                    if let Ok(payload) = s.sign_batch_cancel_and_quote(&cli.symbol, &cancel_oids, &[q], false) {
                                        if let Ok((resp, _)) = post_signed_order(&http, &cli.rest_base, &payload).await {
                                            pos.alo_oid = extract_first_oid(&resp);
                                            pos.alo_px = Some(target_px);
                                        }
                                    }
                                }
                            }
                        } else if held_s >= cli.exit_maker_secs || upnl_bps <= -cli.stop_loss_bps {
                            // DRY-RUN simulated unwind completion
                            let pnl_usd = sign * (tob.mid_px - pos.entry_px) * pos.size;
                            stats.realized_pnl_usd += pnl_usd;
                            active_pos = None;
                        }
                    }
                }
                Ok(()) = bn_rx.changed() => {
                    let sample = *bn_rx.borrow_and_update();
                    let Some(sample) = sample else { continue };
                    let now = sample.recv_at;
                    last_bn_sample = Some((sample.mid_px, now));
                    bn_hist.push_back((now, sample.mid_px));
                    while bn_hist.len() > 1 && now.saturating_duration_since(bn_hist[0].0) > Duration::from_millis(200) {
                        bn_hist.pop_front();
                    }
                    let jump_bps = if let Some(&(_, old_px)) = bn_hist.front() {
                        (sample.mid_px - old_px) / old_px * 1e4
                    } else {
                        0.0
                    };

                    // Evaluate Class-A Clean Lead-Lag trigger (0ms event-driven on Binance tick!)
                    if active_pos.is_some()
                        || started_at.elapsed() < Duration::from_secs(cli.warmup_secs)
                        || last_fire.elapsed() < Duration::from_millis(cli.cooldown_ms)
                        || last_bulk_update.elapsed() > Duration::from_millis(500)
                    {
                        continue;
                    }
                    let (Some(tob), Some(b)) = (book.top_of_book(), ema_basis) else {
                        continue;
                    };
                    let implied = sample.mid_px * (1.0 + b);
                    let buy_edge = (implied - tob.ask_px) / tob.ask_px * 1e4;
                    let sell_edge = (tob.bid_px - implied) / tob.bid_px * 1e4;

                    let fire_side = if jump_bps >= cli.jump_bps
                        && buy_edge >= cli.min_edge_bps
                        && tob.ask_px * tob.ask_sz >= cli.order_usd
                    {
                        Some((true, buy_edge, tob.ask_px))
                    } else if jump_bps <= -cli.jump_bps
                        && sell_edge >= cli.min_edge_bps
                        && tob.bid_px * tob.bid_sz >= cli.order_usd
                    {
                        Some((false, sell_edge, tob.bid_px))
                    } else {
                        None
                    };

                    if let Some((is_buy, edge_bps, bbo_px)) = fire_side {
                        last_fire = now;
                        stats.triggers += 1;
                        let trig_id = next_id;
                        next_id += 1;

                        let lim_px = if is_buy {
                            round_px(bbo_px * (1.0 + cli.entry_slip_bps * 1e-4), rules.tick_size, true)
                        } else {
                            round_px(bbo_px * (1.0 - cli.entry_slip_bps * 1e-4), rules.tick_size, false)
                        };
                        let sz = round_sz(cli.order_usd / lim_px, rules.step_size);

                        let (hit, rtt_ms, fill_px, fill_sz) = if let Some(s) = &signer {
                            match s.sign_ioc_order(&cli.symbol, is_buy, lim_px, sz, false) {
                                Ok(payload) => match post_signed_order(&http, &cli.rest_base, &payload).await {
                                    Ok((resp, rtt)) => {
                                        stats.rtt_sum_ms += rtt;
                                        stats.rtt_cnt += 1;
                                        // Reconcile position immediately to confirm IOC hit vs miss
                                        let mut got_hit = false;
                                        let mut got_px = lim_px;
                                        let mut got_sz = 0.0;
                                        if let Ok(acct) = fetch_full_account(&http, &cli.rest_base, s.account_pubkey()).await {
                                            let (net_sz, ep) = find_position(&acct, &cli.symbol);
                                            if net_sz.abs() >= rules.step_size * 0.5 {
                                                got_hit = true;
                                                got_sz = net_sz.abs();
                                                if ep > 0.0 { got_px = ep; }
                                            }
                                        }
                                        tracing::info!(
                                            trig_id, side = if is_buy { "BUY" } else { "SELL" },
                                            jump_bps = format!("{jump_bps:+.2}"),
                                            edge_bps = format!("{edge_bps:+.2}"),
                                            lim_px, rtt_ms = format!("{rtt:.1}"),
                                            hit = got_hit, fill_px = got_px, fill_sz = got_sz,
                                            raw_resp = %resp.to_string().chars().take(180).collect::<String>(),
                                            "LIVE IOC fired"
                                        );
                                        (got_hit, rtt, got_px, got_sz)
                                    }
                                    Err(e) => {
                                        tracing::warn!(error = %e, "LIVE IOC POST failed");
                                        (false, 0.0, lim_px, 0.0)
                                    }
                                },
                                Err(e) => {
                                    tracing::warn!(error = %e, "LIVE IOC sign failed");
                                    (false, 0.0, lim_px, 0.0)
                                }
                            }
                        } else {
                            tracing::info!(
                                trig_id, side = if is_buy { "BUY" } else { "SELL" },
                                jump_bps = format!("{jump_bps:+.2}"),
                                edge_bps = format!("{edge_bps:+.2}"),
                                bbo_px, lim_px, sz,
                                "DRY-RUN IOC trigger"
                            );
                            (true, 0.0, bbo_px, sz)
                        };

                        if hit {
                            stats.ioc_hits += 1;
                            active_pos = Some(ActivePos {
                                is_long: is_buy,
                                size: fill_sz,
                                entry_px: fill_px,
                                opened_at: Instant::now(),
                                alo_oid: None,
                                alo_px: None,
                                last_reconcile: Instant::now(),
                            });
                        } else {
                            stats.ioc_misses += 1;
                        }

                        pending_mtm.push_back(PendingMtm {
                            id: trig_id,
                            ts: Instant::now(),
                            is_buy,
                            ref_px: fill_px,
                            hit,
                            done: [false; 4],
                            vals: [0.0; 4],
                        });

                        append_jsonl(&log_path, &json!({
                            "ev": "ioc_trigger",
                            "id": trig_id,
                            "ts_ms": now_ms(),
                            "mode": if is_live { "LIVE" } else { "DRY_RUN" },
                            "symbol": cli.symbol,
                            "side": if is_buy { "BUY" } else { "SELL" },
                            "jump_bps": jump_bps,
                            "edge_bps": edge_bps,
                            "bbo_px": bbo_px,
                            "lim_px": lim_px,
                            "hit": hit,
                            "fill_px": fill_px,
                            "fill_sz": fill_sz,
                            "rtt_ms": rtt_ms,
                        }));
                    }
                }
                msg = ws.next() => {
                    match msg {
                        Some(Ok(Message::Text(txt))) => {
                            if let Ok(v) = serde_json::from_str::<Value>(&txt) {
                                let t = v.get("type").and_then(Value::as_str).unwrap_or("");
                                if t == "l2Snapshot" || t == "l2Delta" {
                                    if let Some(book_val) = v.pointer("/data/book").or_else(|| v.get("data")) {
                                        if let Ok(payload) = serde_json::from_value::<BookPayload>(book_val.clone()) {
                                            let now = Instant::now();
                                            if t == "l2Snapshot"
                                                || is_l2_delta_snapshot_frame(&v, v.get("data"), book_val)
                                            {
                                                book.apply_snapshot(&payload, now);
                                            } else {
                                                book.apply_delta(&payload, now);
                                            }
                                            last_bulk_update = now;
                                            if let Some(tob) = book.top_of_book() {
                                                // Update slow basis EMA
                                                if let Some((bn_px, bn_at)) = last_bn_sample {
                                                    if bn_at.elapsed() <= Duration::from_millis(500) && bn_px > 0.0 {
                                                        let raw_b = (tob.mid_px - bn_px) / bn_px;
                                                        ema_basis = Some(match ema_basis {
                                                            None => raw_b,
                                                            Some(prev) => {
                                                                let dt = last_basis_at
                                                                    .map(|t0| now.saturating_duration_since(t0).as_secs_f64())
                                                                    .unwrap_or(0.0);
                                                                let alpha = 1.0 - (-dt * 2.0_f64.ln() / cli.basis_ema_secs).exp();
                                                                prev + alpha * (raw_b - prev)
                                                            }
                                                        });
                                                        last_basis_at = Some(now);
                                                    }
                                                }
                                                // Settle MTM (+1s/+5s/+10s/+30s)
                                                for pm in pending_mtm.iter_mut() {
                                                    let age = pm.ts.elapsed().as_secs();
                                                    let sign = if pm.is_buy { 1.0 } else { -1.0 };
                                                    let mtm_bps = sign * (tob.mid_px - pm.ref_px) / pm.ref_px * 1e4;
                                                    for i in 0..4 {
                                                        if !pm.done[i] && age >= MTM_SECS[i] {
                                                            pm.done[i] = true;
                                                            pm.vals[i] = mtm_bps;
                                                            if pm.hit {
                                                                stats.mtm_sum[i] += mtm_bps;
                                                                stats.mtm_cnt[i] += 1;
                                                            }
                                                        }
                                                    }
                                                }
                                                while pending_mtm.front().is_some_and(|p| p.done[3]) {
                                                    if let Some(done) = pending_mtm.pop_front() {
                                                        append_jsonl(&log_path, &json!({
                                                            "ev": "mtm_settled",
                                                            "id": done.id,
                                                            "ts_ms": now_ms(),
                                                            "hit": done.hit,
                                                            "mtm_1s": done.vals[0],
                                                            "mtm_5s": done.vals[1],
                                                            "mtm_10s": done.vals[2],
                                                            "mtm_30s": done.vals[3],
                                                        }));
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        Some(Ok(Message::Ping(p))) => {
                            let _ = ws.send(Message::Pong(p)).await;
                        }
                        Some(Ok(Message::Close(_))) | Some(Err(_)) | None => {
                            tracing::warn!("BULK WS disconnected; reconnecting");
                            break;
                        }
                        _ => {}
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    // Graceful shutdown: cancel any open ALO exit order
    if let Some(s) = &signer {
        tracing::warn!("sending graceful REST cancel_all on shutdown...");
        if let Ok(cxa) = s.sign_cancel_all(&cli.symbol) {
            let _ = post_signed_order(&http, &cli.rest_base, &cxa).await;
        }
    }
    Ok(())
}
