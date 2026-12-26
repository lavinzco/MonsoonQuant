mod shadow;

use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use shadow::{BulkGridConfig, BulkShadowEngine};
use std::collections::{HashMap, VecDeque};
use std::env;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio_tungstenite::{
    client_async_tls, connect_async, tungstenite::Message, MaybeTlsStream, WebSocketStream,
};
use tracing::{info, warn};

const BINANCE_FUTURES_WS: &str =
    "wss://fstream.binance.com/stream?streams=btcusdt@bookTicker/ethusdt@bookTicker/solusdt@bookTicker";
const BULK_WS_URL: &str = "wss://mainnet-ws1.bulk.trade";
const SYMBOLS: [&str; 3] = ["BTC-USD", "ETH-USD", "SOL-USD"];

#[derive(Debug)]
enum MarketEvent {
    BinanceFair {
        symbol: &'static str,
        ts_ms: u64,
        fair_px: f64,
    },
    BulkTrade {
        symbol: &'static str,
        ts_ms: u64,
        price: f64,
    },
    BulkBookUpdate {
        symbol: &'static str,
        mid_px: Option<f64>,
    },
    BulkUnmatched,
}

/// 基于 1s 库存采样序列的 AR(1) 因果库存半衰期估算器：
/// q_t = phi * q_{t-1} + eps  =>  half_life_s = -ln(2) / ln(phi)
struct InventoryHalfLife {
    samples: VecDeque<f64>,
    max_samples: usize,
}

impl InventoryHalfLife {
    fn new(max_samples: usize) -> Self {
        Self {
            samples: VecDeque::with_capacity(max_samples),
            max_samples,
        }
    }

    fn push(&mut self, q_usd: f64) {
        if self.samples.len() >= self.max_samples {
            self.samples.pop_front();
        }
        self.samples.push_back(q_usd);
    }

    fn estimate_seconds(&self) -> Option<f64> {
        if self.samples.len() < 30 {
            return None;
        }
        let mut num = 0.0;
        let mut den = 0.0;
        for i in 1..self.samples.len() {
            let prev = self.samples[i - 1];
            let curr = self.samples[i];
            num += prev * curr;
            den += prev * prev;
        }
        if den <= 1e-6 {
            return None;
        }
        let phi = num / den;
        if phi <= 0.0 || phi >= 0.9999 {
            return None;
        }
        Some(-2.0_f64.ln() / phi.ln())
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter("info")
        .init();

    let dry_run = env::var("DRY_RUN")
        .map(|v| v.to_lowercase() != "false")
        .unwrap_or(true);
    if !dry_run {
        warn!("bulk-mm 当前仅为 Step 2 Shadow Mode，已强制忽略 DRY_RUN=false 并继续纯模拟运行");
    }

    let report_interval_secs: u64 = env::var("REPORT_INTERVAL_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(300);

    info!(
        report_interval_secs,
        "启动 BULK 744430 微网格 Shadow Mode (BTC-USD / ETH-USD / SOL-USD)"
    );

    let (tx, mut rx) = mpsc::channel::<MarketEvent>(8192);

    let tx_bn = tx.clone();
    tokio::spawn(async move {
        run_binance_feed(tx_bn).await;
    });

    let tx_bulk = tx.clone();
    tokio::spawn(async move {
        run_bulk_feed(tx_bulk).await;
    });

    let mut engines: HashMap<&'static str, BulkShadowEngine> = HashMap::new();
    let mut half_lives: HashMap<&'static str, InventoryHalfLife> = HashMap::new();
    let mut binance_ticks: HashMap<&'static str, u64> = HashMap::new();
    let mut book_updates: HashMap<&'static str, u64> = HashMap::new();
    let mut trade_counts: HashMap<&'static str, u64> = HashMap::new();
    let mut last_bn_mid: HashMap<&'static str, f64> = HashMap::new();
    let mut last_bulk_mid: HashMap<&'static str, f64> = HashMap::new();
    let mut unmatched_bulk: u64 = 0;

    for sym in SYMBOLS {
        engines.insert(
            sym,
            BulkShadowEngine::new(BulkGridConfig {
                gamma_bps: 2.0,
                q_max_usd: 1000.0,
                delta0_bps: 1.0,
                step_bps: 0.4,
                levels: 5,
                level_usd: 150.0,
                vol_gate_bps: 5.0,
            }),
        );
        half_lives.insert(sym, InventoryHalfLife::new(1800));
        binance_ticks.insert(sym, 0);
        book_updates.insert(sym, 0);
        trade_counts.insert(sym, 0);
    }

    let mut inv_tick = tokio::time::interval(Duration::from_secs(1));
    let report_dur = Duration::from_secs(report_interval_secs);
    let mut report_tick = tokio::time::interval_at(
        tokio::time::Instant::now() + report_dur,
        report_dur,
    );

    loop {
        tokio::select! {
            Some(ev) = rx.recv() => {
                match ev {
                    MarketEvent::BinanceFair { symbol, ts_ms, fair_px } => {
                        *binance_ticks.entry(symbol).or_insert(0) += 1;
                        last_bn_mid.insert(symbol, fair_px);
                        if let Some(eng) = engines.get_mut(symbol) {
                            eng.on_fair_price(ts_ms, fair_px);
                        }
                    }
                    MarketEvent::BulkTrade { symbol, ts_ms, price } => {
                        *trade_counts.entry(symbol).or_insert(0) += 1;
                        if let Some(eng) = engines.get_mut(symbol) {
                            eng.on_bulk_trade(ts_ms, price);
                        }
                    }
                    MarketEvent::BulkBookUpdate { symbol, mid_px } => {
                        *book_updates.entry(symbol).or_insert(0) += 1;
                        if let Some(m) = mid_px {
                            last_bulk_mid.insert(symbol, m);
                        }
                    }
                    MarketEvent::BulkUnmatched => {
                        unmatched_bulk += 1;
                    }
                }
            }
            _ = inv_tick.tick() => {
                for sym in SYMBOLS {
                    if let (Some(eng), Some(hl)) = (engines.get(sym), half_lives.get_mut(sym)) {
                        hl.push(eng.q_usd);
                    }
                }
            }
            _ = report_tick.tick() => {
                for sym in SYMBOLS {
                    if let (Some(eng), Some(hl)) = (engines.get(sym), half_lives.get(sym)) {
                        let st = &eng.markout.stats;
                        let hl_str = match hl.estimate_seconds() {
                            Some(s) => format!("{s:.1}s"),
                            None => "N/A".to_string(),
                        };
                        let bn_px = last_bn_mid.get(sym).copied().unwrap_or(0.0);
                        let bk_px = last_bulk_mid.get(sym).copied().unwrap_or(0.0);
                        let basis_bps = if bn_px > 0.0 && bk_px > 0.0 {
                            (bk_px - bn_px) / bn_px * 10_000.0
                        } else {
                            0.0
                        };
                        info!(
                            symbol = sym,
                            fills = st.fills,
                            notional_usd = format!("{:.0}", st.total_notional),
                            q_usd = format!("{:.0}", eng.q_usd),
                            half_life = %hl_str,
                            mk_1s_bps = format!("{:+.2}", st.avg_1s_bps()),
                            mk_10s_bps = format!("{:+.2}", st.avg_10s_bps()),
                            mk_60s_bps = format!("{:+.2}", st.avg_60s_bps()),
                            bn_mid = format!("{:.2}", bn_px),
                            bulk_mid = format!("{:.2}", bk_px),
                            basis_bps = format!("{:+.2}", basis_bps),
                            bn_ticks = binance_ticks[sym],
                            bulk_trades = trade_counts[sym],
                            bulk_book_msgs = book_updates[sym],
                            bulk_unmatched = unmatched_bulk,
                            "Shadow Mode 定期统计"
                        );
                    }
                }
            }
        }
    }
}

async fn connect_ws_maybe_proxy(
    url: &str,
) -> Result<WebSocketStream<MaybeTlsStream<TcpStream>>> {
    if let Ok(proxy) = env::var("WS_PROXY") {
        let proxy = proxy
            .trim()
            .trim_start_matches("http://")
            .trim_start_matches("https://");
        if !proxy.is_empty() {
            let without_scheme = url
                .trim_start_matches("wss://")
                .trim_start_matches("ws://");
            let host_port = without_scheme.split('/').next().unwrap_or("");
            let target = if host_port.contains(':') {
                host_port.to_string()
            } else {
                format!("{host_port}:443")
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

async fn run_binance_feed(tx: mpsc::Sender<MarketEvent>) {
    loop {
        info!("连接 Binance 永续 bookTicker WS...");
        match connect_ws_maybe_proxy(BINANCE_FUTURES_WS).await {
            Ok(mut ws) => {
                info!("Binance 永续 WS 已连接");
                loop {
                    match tokio::time::timeout(Duration::from_secs(30), ws.next()).await {
                        Ok(Some(Ok(Message::Text(txt)))) => {
                            if let Ok(v) = serde_json::from_str::<serde_json::Value>(&txt) {
                                let data = v.get("data").unwrap_or(&v);
                                let raw_sym = data.get("s").and_then(|s| s.as_str()).unwrap_or("");
                                let mapped = match raw_sym {
                                    "BTCUSDT" => Some("BTC-USD"),
                                    "ETHUSDT" => Some("ETH-USD"),
                                    "SOLUSDT" => Some("SOL-USD"),
                                    _ => None,
                                };
                                if let Some(symbol) = mapped {
                                    let bid = parse_f64(data.get("b"));
                                    let ask = parse_f64(data.get("a"));
                                    if let (Some(b), Some(a)) = (bid, ask) {
                                        if b > 0.0 && a > 0.0 {
                                            let _ = tx.try_send(MarketEvent::BinanceFair {
                                                symbol,
                                                ts_ms: now_ms(),
                                                fair_px: 0.5 * (b + a),
                                            });
                                        }
                                    }
                                }
                            }
                        }
                        Ok(Some(Ok(Message::Ping(p)))) => {
                            let _ = ws.send(Message::Pong(p)).await;
                        }
                        Ok(Some(Ok(Message::Close(_)))) | Ok(Some(Err(_))) | Ok(None) => break,
                        Err(_) => {
                            warn!("Binance WS 30s 无新消息，主动重连");
                            break;
                        }
                        _ => {}
                    }
                }
            }
            Err(e) => warn!(error = %e, "Binance WS 连接失败，2 秒后重连"),
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

async fn run_bulk_feed(tx: mpsc::Sender<MarketEvent>) {
    loop {
        info!("连接 BULK 生产 WS...");
        match connect_async(BULK_WS_URL).await {
            Ok((mut ws, _)) => {
                info!("BULK WS 已连接，订阅 l2Snapshot / l2Delta / trades");
                let sub = json!({
                    "method": "subscribe",
                    "subscription": [
                        { "type": "l2Snapshot", "symbol": "BTC-USD" },
                        { "type": "l2Delta", "symbol": "BTC-USD" },
                        { "type": "trades", "symbol": "BTC-USD" },
                        { "type": "l2Snapshot", "symbol": "ETH-USD" },
                        { "type": "l2Delta", "symbol": "ETH-USD" },
                        { "type": "trades", "symbol": "ETH-USD" },
                        { "type": "l2Snapshot", "symbol": "SOL-USD" },
                        { "type": "l2Delta", "symbol": "SOL-USD" },
                        { "type": "trades", "symbol": "SOL-USD" }
                    ]
                });
                if let Err(e) = ws.send(Message::Text(sub.to_string())).await {
                    warn!(error = %e, "BULK 订阅发送失败");
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    continue;
                }

                let mut sample_logged = 0usize;
                loop {
                    match tokio::time::timeout(Duration::from_secs(30), ws.next()).await {
                        Ok(Some(Ok(Message::Text(txt)))) => {
                            if sample_logged < 5 {
                                let preview: String = txt.chars().take(300).collect();
                                info!(idx = sample_logged, raw = %preview, "BULK WS 原始帧样本");
                                sample_logged += 1;
                            }
                            if let Ok(v) = serde_json::from_str::<serde_json::Value>(&txt) {
                                dispatch_bulk_frame(&v, &tx);
                            }
                        }
                        Ok(Some(Ok(Message::Ping(p)))) => {
                            let _ = ws.send(Message::Pong(p)).await;
                        }
                        Ok(Some(Ok(Message::Close(_)))) | Ok(Some(Err(_))) | Ok(None) => break,
                        Err(_) => {
                            warn!("BULK WS 30s 无新消息，主动重连");
                            break;
                        }
                        _ => {}
                    }
                }
            }
            Err(e) => warn!(error = %e, "BULK WS 连接失败，2 秒后重连"),
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

fn dispatch_bulk_frame(v: &serde_json::Value, tx: &mpsc::Sender<MarketEvent>) {
    let msg_type = v.get("type").and_then(|s| s.as_str()).unwrap_or("");

    // 1. 控制帧显式日志
    if msg_type == "subscriptionResponse" {
        info!(topics = %v.get("topics").unwrap_or(&serde_json::Value::Null), "BULK 订阅已确认");
        return;
    }
    if msg_type.eq_ignore_ascii_case("error") || v.get("error").is_some() {
        warn!(frame = %v, "BULK 服务端返回错误帧");
        return;
    }

    let topic = v.get("topic").and_then(|s| s.as_str()).unwrap_or("");
    let type_lower = msg_type.to_ascii_lowercase();

    // 2. 成交帧：data.trades[{ s, px, sz, time, side }]
    if type_lower == "trades" || topic.starts_with("trades.") {
        let ts_ms = now_ms();
        let topic_sym = match_symbol(topic);
        if let Some(arr) = v.pointer("/data/trades").and_then(|d| d.as_array()) {
            for item in arr {
                let sym = item
                    .get("s")
                    .and_then(|s| s.as_str())
                    .and_then(match_symbol)
                    .or(topic_sym);
                if let (Some(symbol), Some(px)) = (sym, extract_trade_px(item)) {
                    let _ = tx.try_send(MarketEvent::BulkTrade {
                        symbol,
                        ts_ms,
                        price: px,
                    });
                }
            }
            return;
        }
    }

    // 3. 盘口帧：l2Snapshot / l2Delta
    if type_lower.contains("l2") || topic.starts_with("l2") {
        let sym = match_symbol(topic).or_else(|| {
            v.pointer("/data/symbol")
                .or_else(|| v.pointer("/data/book/symbol"))
                .and_then(|s| s.as_str())
                .and_then(match_symbol)
        });
        if let Some(symbol) = sym {
            let mid_px = extract_book_mid(v);
            let _ = tx.try_send(MarketEvent::BulkBookUpdate { symbol, mid_px });
            return;
        }
    }

    let _ = tx.try_send(MarketEvent::BulkUnmatched);
}

fn extract_book_mid(v: &serde_json::Value) -> Option<f64> {
    let levels = v.pointer("/data/book/levels").and_then(|x| x.as_array())?;
    let bid = levels
        .first()
        .and_then(|b| b.as_array())
        .and_then(|b| b.first())
        .and_then(|l| parse_f64(l.get("px")))?;
    let ask = levels
        .get(1)
        .and_then(|a| a.as_array())
        .and_then(|a| a.first())
        .and_then(|l| parse_f64(l.get("px")))?;
    if bid > 0.0 && ask > 0.0 {
        Some(0.5 * (bid + ask))
    } else {
        None
    }
}

fn match_symbol(text: &str) -> Option<&'static str> {
    let upper = text.to_ascii_uppercase();
    SYMBOLS.iter().copied().find(|&s| upper.contains(s))
}

fn extract_trade_px(v: &serde_json::Value) -> Option<f64> {
    parse_f64(v.get("px"))
        .or_else(|| parse_f64(v.get("price")))
        .or_else(|| parse_f64(v.get("p")))
        .or_else(|| v.get(0).and_then(|x| parse_f64(Some(x))))
}

fn parse_f64(v: Option<&serde_json::Value>) -> Option<f64> {
    let val = v?;
    val.as_f64()
        .or_else(|| val.as_str().and_then(|s| s.parse::<f64>().ok()))
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
