//! Class-A Clean Lead-Lag (binance_usdm -> BULK) Multi-Symbol 200u IOC Probe & 3-Stage Exit Engine.
//!
//! Key fixes from 2026-12-25 live SOL-USD diagnostic:
//! 1. Multi-symbol in one process (`--symbols SOL-USD,ETH-USD,BTC-USD,NEAR-USD,HYPE-USD,ZEC-USD`)
//!    sharing one combined Binance Futures WS stream and one BULK WS connection.
//! 2. HTTP/2 Keep-Alive heartbeat every 20s so idle TCP/TLS never drops (fixes 1,100ms cold-start RTT).
//! 3. Clean decimal rounding for `lim_px` / `sz` (eliminates `61.407000000000004` float dust) and logs
//!    `raw_resp` into JSONL on every IOC trigger.
//! 4. Configurable `--entry-slip-bps` (default 2.0 bps) and global `--max-open-positions` cap (default 2)
//!    for 200u account safety.

use anyhow::{Context, Result};
use bulk_us500_mm::config::Credentials;
use bulk_us500_mm::execution::signer::BulkSigner;
use bulk_us500_mm::marketdata::orderbook::LocalOrderBook;
use bulk_us500_mm::protocol::types::{
    is_l2_delta_snapshot_frame, BookPayload, FullAccountData, FullAccountEnvelope, MarketRules,
};
use bulk_us500_mm::strategy::quote_engine::DesiredQuote;
use clap::Parser;
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::env;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::signal;
use tokio::sync::mpsc;
use tokio_tungstenite::{
    client_async_tls, connect_async, tungstenite::Message, MaybeTlsStream, WebSocketStream,
};

#[derive(Parser, Debug)]
#[command(about = "Multi-Symbol Class-A Clean Lead-Lag (binance_usdm -> BULK) 200u IOC Engine")]
struct Cli {
    /// Comma-separated BULK symbols (e.g., SOL-USD,ETH-USD,BTC-USD,NEAR-USD,HYPE-USD,ZEC-USD)
    #[arg(long, default_value = "SOL-USD,ETH-USD,BTC-USD,NEAR-USD,HYPE-USD,ZEC-USD")]
    symbols: String,
    #[arg(long, default_value = "https://mainnet-api1.bulk.trade/api/v1")]
    rest_base: String,
    #[arg(long, default_value = "wss://mainnet-ws1.bulk.trade")]
    ws_url: String,
    /// Single-shot IOC order notional in USD (must be >= BULK minNotional ~$50)
    #[arg(long, default_value_t = 55.0)]
    order_usd: f64,
    /// Max concurrent open positions across all symbols (2 * $55 = $110 for 200u account)
    #[arg(long, default_value_t = 2)]
    max_open_positions: usize,
    /// Minimum 200ms Binance jump (bps) to trigger
    #[arg(long, default_value_t = 5.0)]
    jump_bps: f64,
    /// Minimum gross edge vs BULK BBO (bps) to fire IOC
    #[arg(long, default_value_t = 6.0)]
    min_edge_bps: f64,
    /// IOC limit price slip tolerance above ask / below bid (bps)
    #[arg(long, default_value_t = 2.0)]
    entry_slip_bps: f64,
    /// Slow basis EMA half-life (secs)
    #[arg(long, default_value_t = 60.0)]
    basis_ema_secs: f64,
    /// Warmup seconds before firing
    #[arg(long, default_value_t = 15)]
    warmup_secs: u64,
    /// Per-symbol cooldown between triggers (ms)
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
    /// JSONL ledger path
    #[arg(long, default_value = "logs/leadlag_multi.jsonl")]
    log_path: PathBuf,
    /// Hard-stop lock file path
    #[arg(long, default_value = "logs/leadlag_hard_stop.json")]
    hard_stop_file: PathBuf,
}

#[derive(Debug)]
struct BnTick {
    bulk_sym: String,
    mid_px: f64,
    recv_at: Instant,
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

struct SymState {
    symbol: String,
    rules: MarketRules,
    book: LocalOrderBook,
    bn_hist: VecDeque<(Instant, f64)>,
    ema_basis: Option<f64>,
    last_basis_at: Option<Instant>,
    last_bn_sample: Option<(f64, Instant)>,
    last_bulk_update: Instant,
    last_fire: Instant,
    active_pos: Option<ActivePos>,
    pending_mtm: VecDeque<PendingMtm>,
}

impl SymState {
    fn new(symbol: String, rules: MarketRules) -> Self {
        Self {
            symbol,
            rules,
            book: LocalOrderBook::new(),
            bn_hist: VecDeque::with_capacity(512),
            ema_basis: None,
            last_basis_at: None,
            last_bn_sample: None,
            last_bulk_update: Instant::now() - Duration::from_secs(60),
            last_fire: Instant::now() - Duration::from_secs(60),
            active_pos: None,
            pending_mtm: VecDeque::with_capacity(128),
        }
    }
}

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

/// Clean decimal rounding aligned to `tick` without IEEE-754 trailing dust (e.g. `61.407000000000004`)
fn round_px(px: f64, tick: f64, up: bool) -> f64 {
    let ticks = if up {
        (px / tick).ceil()
    } else {
        (px / tick).floor()
    }
    .max(1.0);
    let decimals = (-tick.log10()).ceil().clamp(0.0, 8.0) as i32;
    let factor = 10_f64.powi(decimals);
    ((ticks * tick) * factor).round() / factor
}

fn round_sz(sz: f64, step: f64) -> f64 {
    let lots = (sz / step).floor().max(1.0);
    let decimals = (-step.log10()).ceil().clamp(0.0, 8.0) as i32;
    let factor = 10_f64.powi(decimals);
    ((lots * step) * factor).round() / factor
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

async fn connect_ws_maybe_proxy(url: &str) -> Result<WebSocketStream<MaybeTlsStream<TcpStream>>> {
    if let Ok(proxy) = env::var("WS_PROXY") {
        let proxy = proxy
            .trim()
            .trim_start_matches("http://")
            .trim_start_matches("https://");
        if !proxy.is_empty() {
            let without = url
                .trim_start_matches("wss://")
                .trim_start_matches("ws://");
            let hp = without.split('/').next().unwrap_or("");
            let target = if hp.contains(':') {
                hp.to_string()
            } else {
                format!("{hp}:443")
            };
            let mut stream = TcpStream::connect(proxy).await?;
            let req = format!(
                "CONNECT {target} HTTP/1.1\r\nHost: {target}\r\nProxy-Connection: Keep-Alive\r\n\r\n"
            );
            stream.write_all(req.as_bytes()).await?;
            let mut buf = [0u8; 1024];
            let n = stream.read(&mut buf).await?;
            let resp = String::from_utf8_lossy(&buf[..n]);
            if !resp.starts_with("HTTP/1.1 200") && !resp.starts_with("HTTP/1.0 200") {
                anyhow::bail!("proxy CONNECT failed: {}", resp.lines().next().unwrap_or(""));
            }
            let (ws, _) = client_async_tls(url, stream).await?;
            return Ok(ws);
        }
    }
    let (ws, _) = connect_async(url).await?;
    Ok(ws)
}

fn spawn_multi_binance_task(
    sym_map: HashMap<String, String>, // UPPERCASE BN -> BULK_SYM (e.g. SOLUSDT -> SOL-USD)
) -> mpsc::Receiver<BnTick> {
    let (tx, rx) = mpsc::channel::<BnTick>(16384);
    let streams: Vec<String> = sym_map
        .keys()
        .map(|s| format!("{}@bookTicker", s.to_ascii_lowercase()))
        .collect();
    let url = format!(
        "wss://fstream.binance.com/stream?streams={}",
        streams.join("/")
    );

    tokio::spawn(async move {
        loop {
            match connect_ws_maybe_proxy(&url).await {
                Ok(ws) => {
                    tracing::info!(streams = streams.len(), "connected Binance multi-symbol bookTicker WS");
                    let (mut write, mut read) = ws.split();
                    loop {
                        match tokio::time::timeout(Duration::from_secs(15), read.next()).await {
                            Ok(Some(Ok(Message::Text(txt)))) => {
                                if let Ok(v) = serde_json::from_str::<Value>(&txt) {
                                    let data = v.get("data").unwrap_or(&v);
                                    if let Some(raw_s) = data.get("s").and_then(Value::as_str) {
                                        if let Some(bulk_sym) = sym_map.get(raw_s) {
                                            let b = data.get("b").and_then(|x| x.as_str().and_then(|s| s.parse::<f64>().ok()).or_else(|| x.as_f64()));
                                            let a = data.get("a").and_then(|x| x.as_str().and_then(|s| s.parse::<f64>().ok()).or_else(|| x.as_f64()));
                                            if let (Some(b), Some(a)) = (b, a) {
                                                if b > 0.0 && a >= b {
                                                    let _ = tx.try_send(BnTick {
                                                        bulk_sym: bulk_sym.clone(),
                                                        mid_px: 0.5 * (b + a),
                                                        recv_at: Instant::now(),
                                                    });
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                            Ok(Some(Ok(Message::Ping(p)))) => {
                                if write.send(Message::Pong(p)).await.is_err() {
                                    break;
                                }
                            }
                            Ok(Some(Ok(Message::Close(_)))) | Ok(Some(Err(_))) | Ok(None) | Err(_) => {
                                tracing::warn!("Binance multi WS disconnected/timeout; reconnecting");
                                break;
                            }
                            _ => {}
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!(error = %e, "Binance multi WS connect failed; retrying in 2s");
                }
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    });
    rx
}

async fn fetch_all_rules(
    http: &Client,
    rest_base: &str,
    symbols: &[String],
) -> Result<HashMap<String, MarketRules>> {
    let url = format!("{}/exchangeInfo", rest_base.trim_end_matches('/'));
    let raw: Value = http.get(&url).send().await?.json().await?;
    let list = raw
        .as_array()
        .or_else(|| raw.get("markets").and_then(Value::as_array))
        .or_else(|| raw.get("symbols").and_then(Value::as_array))
        .context("unexpected /exchangeInfo structure")?;

    let mut out = HashMap::new();
    for sym in symbols {
        if let Some(entry) = list
            .iter()
            .find(|m| m.get("symbol").and_then(Value::as_str) == Some(sym.as_str()))
        {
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
            out.insert(
                sym.clone(),
                MarketRules {
                    tick_size,
                    step_size,
                    min_notional,
                },
            );
        } else {
            tracing::warn!(symbol = %sym, "symbol not found in BULK /exchangeInfo; skipping");
        }
    }
    anyhow::ensure!(!out.is_empty(), "no valid BULK symbols found");
    Ok(out)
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
    let req_symbols: Vec<String> = cli
        .symbols
        .split(',')
        .map(|s| s.trim().to_ascii_uppercase())
        .filter(|s| !s.is_empty())
        .collect();
    anyhow::ensure!(!req_symbols.is_empty(), "--symbols must not be empty");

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
            symbols = ?req_symbols,
            order_usd = cli.order_usd,
            entry_slip_bps = cli.entry_slip_bps,
            max_open_positions = cli.max_open_positions,
            "LIVE MAINNET MULTI-SYMBOL ENABLED"
        );
        Some(Arc::new(BulkSigner::new(&creds)?))
    } else {
        tracing::info!(
            symbols = ?req_symbols,
            order_usd = cli.order_usd,
            entry_slip_bps = cli.entry_slip_bps,
            "DRY-RUN / SHADOW MODE (set BULK_LIVE_MAINNET=true and BULK_CONFIRM_LIVE=YES for live)"
        );
        None
    };

    // Keep HTTP/2 + TCP warm to prevent 1,100ms cold TLS handshakes on sparse triggers
    let http = Client::builder()
        .pool_idle_timeout(Duration::from_secs(300))
        .tcp_keepalive(Duration::from_secs(15))
        .tcp_nodelay(true)
        .timeout(Duration::from_secs(5))
        .build()?;

    let rules_map = fetch_all_rules(&http, &cli.rest_base, &req_symbols).await?;
    let active_symbols: Vec<String> = req_symbols
        .into_iter()
        .filter(|s| rules_map.contains_key(s))
        .collect();

    let mut states: HashMap<String, SymState> = HashMap::new();
    let mut bn_to_bulk: HashMap<String, String> = HashMap::new();
    for sym in &active_symbols {
        let r = rules_map[sym];
        tracing::info!(
            symbol = %sym,
            tick = r.tick_size,
            step = r.step_size,
            min_notional = r.min_notional,
            "loaded BULK market rules"
        );
        bn_to_bulk.insert(derive_binance_symbol(sym).to_ascii_uppercase(), sym.clone());
        states.insert(sym.clone(), SymState::new(sym.clone(), r));
    }

    let start_equity = if let Some(s) = &signer {
        let acct = fetch_full_account(&http, &cli.rest_base, s.account_pubkey()).await?;
        for sym in &active_symbols {
            let (pos, _) = find_position(&acct, sym);
            if pos.abs() > states[sym].rules.step_size {
                anyhow::bail!(
                    "Refusing to start with non-zero existing {} position ({}). Flatten first.",
                    sym,
                    pos
                );
            }
        }
        tracing::info!(equity_usd = acct.margin.total_margin, "verified clean starting account");
        acct.margin.total_margin
    } else {
        200.0
    };

    let mut bn_rx = spawn_multi_binance_task(bn_to_bulk);
    let mut stats = Stats::default();
    let mut next_id: u64 = 1;

    let started_at = Instant::now();
    let mut status_tick = tokio::time::interval(Duration::from_secs(60));
    let mut unwind_tick = tokio::time::interval(Duration::from_millis(250));
    let mut keepalive_tick = tokio::time::interval(Duration::from_secs(20));
    let ctrl_c = signal::ctrl_c();
    tokio::pin!(ctrl_c);

    'outer: loop {
        tracing::info!(ws_url = %cli.ws_url, symbols = ?active_symbols, "connecting BULK multi-symbol L2 WS...");
        let (mut ws, _) = match connect_async(&cli.ws_url).await {
            Ok(v) => v,
            Err(e) => {
                tracing::warn!(error = %e, "BULK WS connect failed; retrying in 2s");
                tokio::time::sleep(Duration::from_secs(2)).await;
                continue;
            }
        };
        let mut subs = Vec::with_capacity(active_symbols.len() * 2);
        for sym in &active_symbols {
            subs.push(json!({ "type": "l2Snapshot", "symbol": sym }));
            subs.push(json!({ "type": "l2Delta", "symbol": sym }));
        }
        let sub = json!({ "method": "subscribe", "subscription": subs });
        if let Err(e) = ws.send(Message::Text(sub.to_string())).await {
            tracing::warn!(error = %e, "BULK subscribe failed");
            tokio::time::sleep(Duration::from_secs(2)).await;
            continue;
        }
        for st in states.values_mut() {
            st.book.clear();
        }

        loop {
            if cli.duration_secs > 0
                && started_at.elapsed() >= Duration::from_secs(cli.duration_secs)
            {
                tracing::info!("duration reached; exiting cleanly");
                break 'outer;
            }

            tokio::select! {
                _ = &mut ctrl_c => {
                    tracing::warn!("shutdown signal received");
                    break 'outer;
                }
                // Keep HTTP/2 + TLS pool hot every 20s to prevent 1,100ms cold-connection spikes
                _ = keepalive_tick.tick() => {
                    let ping_url = format!("{}/exchangeInfo", cli.rest_base.trim_end_matches('/'));
                    let _ = http.head(&ping_url).send().await;
                }
                _ = status_tick.tick() => {
                    let hit_rate = if stats.triggers > 0 {
                        100.0 * stats.ioc_hits as f64 / stats.triggers as f64
                    } else { 0.0 };
                    let avg_rtt = if stats.rtt_cnt > 0 { stats.rtt_sum_ms / stats.rtt_cnt as f64 } else { 0.0 };
                    let m = |i: usize| if stats.mtm_cnt[i] > 0 { stats.mtm_sum[i] / stats.mtm_cnt[i] as f64 } else { 0.0 };
                    let open_pos = states.values().filter(|s| s.active_pos.is_some()).count();
                    let ready_syms = states.values().filter(|s| s.ema_basis.is_some() && s.book.top_of_book().is_some()).count();
                    tracing::info!(
                        mode = if is_live { "LIVE" } else { "DRY_RUN" },
                        ready_syms,
                        total_syms = active_symbols.len(),
                        open_pos,
                        triggers = stats.triggers,
                        hits = stats.ioc_hits,
                        hit_rate_pct = format!("{hit_rate:.1}"),
                        avg_rtt_ms = format!("{avg_rtt:.1}"),
                        mtm_1s_bps = format!("{:+.2}", m(0)),
                        mtm_5s_bps = format!("{:+.2}", m(1)),
                        mtm_10s_bps = format!("{:+.2}", m(2)),
                        mtm_30s_bps = format!("{:+.2}", m(3)),
                        realized_pnl_usd = format!("{:+.4}", stats.realized_pnl_usd),
                        "Multi-Symbol Lead-Lag 60s Summary"
                    );
                }
                _ = unwind_tick.tick() => {
                    let syms_with_pos: Vec<String> = states
                        .iter()
                        .filter_map(|(k, v)| v.active_pos.as_ref().map(|_| k.clone()))
                        .collect();
                    for sym in syms_with_pos {
                        let st = states.get_mut(&sym).unwrap();
                        let (Some(pos), Some(tob)) = (st.active_pos.as_mut(), st.book.top_of_book()) else {
                            continue;
                        };
                        let held_s = pos.opened_at.elapsed().as_secs();
                        let sign = if pos.is_long { 1.0 } else { -1.0 };
                        let upnl_bps = sign * (tob.mid_px - pos.entry_px) / pos.entry_px * 1e4;
                        let exit_is_buy = !pos.is_long;

                        if is_live {
                            if let Some(s) = &signer {
                                if pos.last_reconcile.elapsed() >= Duration::from_secs(1) {
                                    pos.last_reconcile = Instant::now();
                                    if let Ok(acct) = fetch_full_account(&http, &cli.rest_base, s.account_pubkey()).await {
                                        let (net_sz, _) = find_position(&acct, &sym);
                                        if net_sz.abs() < st.rules.step_size * 0.5 {
                                            let eq_pnl = acct.margin.total_margin - start_equity;
                                            stats.realized_pnl_usd = eq_pnl;
                                            tracing::info!(
                                                symbol = %sym, held_s,
                                                equity_pnl_usd = format!("{eq_pnl:+.4}"),
                                                "Reduce-Only ALO exit confirmed flat!"
                                            );
                                            append_jsonl(&cli.log_path, &json!({
                                                "ev": "exit_flat", "symbol": sym, "ts_ms": now_ms(),
                                                "held_s": held_s, "mode": "maker_alo", "equity_pnl_usd": eq_pnl
                                            }));
                                            st.active_pos = None;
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

                                if held_s >= cli.force_exit_secs || upnl_bps <= -cli.stop_loss_bps {
                                    if let Ok(cxa) = s.sign_cancel_all(&sym) {
                                        let _ = post_signed_order(&http, &cli.rest_base, &cxa).await;
                                    }
                                    let ioc_px = if exit_is_buy {
                                        round_px(tob.ask_px * 1.0005, st.rules.tick_size, true)
                                    } else {
                                        round_px(tob.bid_px * 0.9995, st.rules.tick_size, false)
                                    };
                                    let sz = round_sz(pos.size, st.rules.step_size);
                                    if let Ok(p) = s.sign_ioc_order(&sym, exit_is_buy, ioc_px, sz, true) {
                                        let res = post_signed_order(&http, &cli.rest_base, &p).await;
                                        tracing::warn!(symbol = %sym, held_s, upnl_bps = format!("{upnl_bps:+.2}"), ?res, "Stage 3 Reduce-Only IOC forced exit sent");
                                        append_jsonl(&cli.log_path, &json!({
                                            "ev": "force_exit_ioc", "symbol": sym, "ts_ms": now_ms(),
                                            "held_s": held_s, "upnl_bps": upnl_bps, "ioc_px": ioc_px, "sz": sz
                                        }));
                                    }
                                    st.active_pos = None;
                                    continue;
                                }

                                let target_px = if held_s >= cli.exit_maker_secs && (tob.ask_px - tob.bid_px) >= st.rules.tick_size * 2.0 {
                                    if exit_is_buy {
                                        round_px(tob.bid_px + st.rules.tick_size, st.rules.tick_size, false)
                                    } else {
                                        round_px(tob.ask_px - st.rules.tick_size, st.rules.tick_size, true)
                                    }
                                } else if exit_is_buy {
                                    round_px(tob.bid_px, st.rules.tick_size, false)
                                } else {
                                    round_px(tob.ask_px, st.rules.tick_size, true)
                                };

                                let need_quote = pos.alo_px.map_or(true, |cur| {
                                    ((target_px - cur) / cur).abs() * 1e4 >= 0.20
                                });
                                if need_quote {
                                    let cancel_oids: Vec<String> = pos.alo_oid.iter().cloned().collect();
                                    let q = DesiredQuote {
                                        is_buy: exit_is_buy,
                                        price: target_px,
                                        size: round_sz(pos.size, st.rules.step_size),
                                        reduce_only: true,
                                    };
                                    if let Ok(payload) = s.sign_batch_cancel_and_quote(&sym, &cancel_oids, &[q], false) {
                                        if let Ok((resp, _)) = post_signed_order(&http, &cli.rest_base, &payload).await {
                                            pos.alo_oid = extract_first_oid(&resp);
                                            pos.alo_px = Some(target_px);
                                        }
                                    }
                                }
                            }
                        } else if held_s >= cli.exit_maker_secs || upnl_bps <= -cli.stop_loss_bps {
                            let pnl_usd = sign * (tob.mid_px - pos.entry_px) * pos.size;
                            stats.realized_pnl_usd += pnl_usd;
                            st.active_pos = None;
                        }
                    }
                }
                Some(tick) = bn_rx.recv() => {
                    let open_positions = states.values().filter(|s| s.active_pos.is_some()).count();
                    let Some(st) = states.get_mut(&tick.bulk_sym) else { continue };
                    let now = tick.recv_at;
                    st.last_bn_sample = Some((tick.mid_px, now));
                    st.bn_hist.push_back((now, tick.mid_px));
                    while st.bn_hist.len() > 1 && now.saturating_duration_since(st.bn_hist[0].0) > Duration::from_millis(200) {
                        st.bn_hist.pop_front();
                    }
                    let jump_bps = if let Some(&(_, old_px)) = st.bn_hist.front() {
                        (tick.mid_px - old_px) / old_px * 1e4
                    } else {
                        0.0
                    };

                    if st.active_pos.is_some()
                        || open_positions >= cli.max_open_positions
                        || started_at.elapsed() < Duration::from_secs(cli.warmup_secs)
                        || st.last_fire.elapsed() < Duration::from_millis(cli.cooldown_ms)
                        || st.last_bulk_update.elapsed() > Duration::from_millis(500)
                    {
                        continue;
                    }
                    let (Some(tob), Some(b)) = (st.book.top_of_book(), st.ema_basis) else {
                        continue;
                    };
                    let implied = tick.mid_px * (1.0 + b);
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
                        st.last_fire = now;
                        stats.triggers += 1;
                        let trig_id = next_id;
                        next_id += 1;

                        let lim_px = if is_buy {
                            round_px(bbo_px * (1.0 + cli.entry_slip_bps * 1e-4), st.rules.tick_size, true)
                        } else {
                            round_px(bbo_px * (1.0 - cli.entry_slip_bps * 1e-4), st.rules.tick_size, false)
                        };
                        let sz = round_sz(cli.order_usd / lim_px, st.rules.step_size);

                        let (hit, rtt_ms, fill_px, fill_sz, raw_resp_str) = if let Some(s) = &signer {
                            match s.sign_ioc_order(&st.symbol, is_buy, lim_px, sz, false) {
                                Ok(payload) => match post_signed_order(&http, &cli.rest_base, &payload).await {
                                    Ok((resp, rtt)) => {
                                        stats.rtt_sum_ms += rtt;
                                        stats.rtt_cnt += 1;
                                        let mut got_hit = false;
                                        let mut got_px = lim_px;
                                        let mut got_sz = 0.0;
                                        if let Ok(acct) = fetch_full_account(&http, &cli.rest_base, s.account_pubkey()).await {
                                            let (net_sz, ep) = find_position(&acct, &st.symbol);
                                            if net_sz.abs() >= st.rules.step_size * 0.5 {
                                                got_hit = true;
                                                got_sz = net_sz.abs();
                                                if ep > 0.0 { got_px = ep; }
                                            }
                                        }
                                        let rstr: String = resp.to_string().chars().take(240).collect();
                                        tracing::info!(
                                            trig_id, symbol = %st.symbol,
                                            side = if is_buy { "BUY" } else { "SELL" },
                                            jump_bps = format!("{jump_bps:+.2}"),
                                            edge_bps = format!("{edge_bps:+.2}"),
                                            lim_px, rtt_ms = format!("{rtt:.1}"),
                                            hit = got_hit, fill_px = got_px, fill_sz = got_sz,
                                            raw_resp = %rstr,
                                            "LIVE IOC fired"
                                        );
                                        (got_hit, rtt, got_px, got_sz, rstr)
                                    }
                                    Err(e) => {
                                        let es = format!("POST_ERR: {e}");
                                        tracing::warn!(symbol = %st.symbol, error = %e, "LIVE IOC POST failed");
                                        (false, 0.0, lim_px, 0.0, es)
                                    }
                                },
                                Err(e) => {
                                    let es = format!("SIGN_ERR: {e}");
                                    tracing::warn!(symbol = %st.symbol, error = %e, "LIVE IOC sign failed");
                                    (false, 0.0, lim_px, 0.0, es)
                                }
                            }
                        } else {
                            tracing::info!(
                                trig_id, symbol = %st.symbol,
                                side = if is_buy { "BUY" } else { "SELL" },
                                jump_bps = format!("{jump_bps:+.2}"),
                                edge_bps = format!("{edge_bps:+.2}"),
                                bbo_px, lim_px, sz,
                                "DRY-RUN IOC trigger"
                            );
                            (true, 0.0, bbo_px, sz, "DRY_RUN".to_string())
                        };

                        if hit {
                            stats.ioc_hits += 1;
                            st.active_pos = Some(ActivePos {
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

                        st.pending_mtm.push_back(PendingMtm {
                            id: trig_id,
                            ts: Instant::now(),
                            is_buy,
                            ref_px: fill_px,
                            hit,
                            done: [false; 4],
                            vals: [0.0; 4],
                        });

                        append_jsonl(&cli.log_path, &json!({
                            "ev": "ioc_trigger",
                            "id": trig_id,
                            "ts_ms": now_ms(),
                            "mode": if is_live { "LIVE" } else { "DRY_RUN" },
                            "symbol": st.symbol,
                            "side": if is_buy { "BUY" } else { "SELL" },
                            "jump_bps": jump_bps,
                            "edge_bps": edge_bps,
                            "bbo_px": bbo_px,
                            "lim_px": lim_px,
                            "hit": hit,
                            "fill_px": fill_px,
                            "fill_sz": fill_sz,
                            "rtt_ms": rtt_ms,
                            "raw_resp": raw_resp_str,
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
                                        let sym_opt = book_val
                                            .get("symbol")
                                            .and_then(Value::as_str)
                                            .or_else(|| v.get("topic").and_then(Value::as_str).and_then(|tp| tp.split('.').nth(1)));
                                        if let Some(sym) = sym_opt {
                                            if let Some(st) = states.get_mut(sym) {
                                                if let Ok(payload) = serde_json::from_value::<BookPayload>(book_val.clone()) {
                                                    let now = Instant::now();
                                                    if t == "l2Snapshot" || is_l2_delta_snapshot_frame(&v, v.get("data"), book_val) {
                                                        st.book.apply_snapshot(&payload, now);
                                                    } else {
                                                        st.book.apply_delta(&payload, now);
                                                    }
                                                    st.last_bulk_update = now;
                                                    if let Some(tob) = st.book.top_of_book() {
                                                        if let Some((bn_px, bn_at)) = st.last_bn_sample {
                                                            if bn_at.elapsed() <= Duration::from_millis(500) && bn_px > 0.0 {
                                                                let raw_b = (tob.mid_px - bn_px) / bn_px;
                                                                st.ema_basis = Some(match st.ema_basis {
                                                                    None => raw_b,
                                                                    Some(prev) => {
                                                                        let dt = st.last_basis_at
                                                                            .map(|t0| now.saturating_duration_since(t0).as_secs_f64())
                                                                            .unwrap_or(0.0);
                                                                        let alpha = 1.0 - (-dt * 2.0_f64.ln() / cli.basis_ema_secs).exp();
                                                                        prev + alpha * (raw_b - prev)
                                                                    }
                                                                });
                                                                st.last_basis_at = Some(now);
                                                            }
                                                        }
                                                        for pm in st.pending_mtm.iter_mut() {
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
                                                        while st.pending_mtm.front().is_some_and(|p| p.done[3]) {
                                                            if let Some(done) = st.pending_mtm.pop_front() {
                                                                append_jsonl(&cli.log_path, &json!({
                                                                    "ev": "mtm_settled",
                                                                    "symbol": st.symbol,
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

    if let Some(s) = &signer {
        tracing::warn!("sending graceful REST cancel_all across all active symbols...");
        for sym in &active_symbols {
            if let Ok(cxa) = s.sign_cancel_all(sym) {
                let _ = post_signed_order(&http, &cli.rest_base, &cxa).await;
            }
        }
    }
    Ok(())
}
