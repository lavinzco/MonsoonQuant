//! Dry-run live shadow probe for BTC-USD on BULK using Binance Futures as leading leg.
//! Models realistic order submit/cancel latency (AWS EC2 Tokyo: submit ~6.9ms, cancel ~8.5ms),
//! in-flight stale fills, quote hysteresis, 60s EMA basis alignment, ALO BBO clamp,
//! and Opening vs Reducing markout breakdown (+1s/+5s/+10s/+30s/+60s).
//! Never places orders.

use anyhow::Result;
use core_signals::{Side, VolTracker};
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use std::collections::VecDeque;
use std::env;
use std::fs::OpenOptions;
use std::io::Write;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio_tungstenite::{
    client_async_tls, connect_async, tungstenite::Message, MaybeTlsStream, WebSocketStream,
};

const BINANCE_BTC_WS: &str = "wss://fstream.binance.com/ws/btcusdt@bookTicker";
const BULK_WS_URL: &str = "wss://mainnet-ws1.bulk.trade";
const HORIZONS_MS: [u64; 5] = [1_000, 5_000, 10_000, 30_000, 60_000];

#[derive(Debug)]
enum Ev {
    Bn { ts: u64, mid: f64 },
    BulkBook { ts: u64, bid: f64, ask: f64, bid_sz: f64, ask_sz: f64 },
    BulkTrade { ts: u64, px: f64, sz: f64 },
}

#[derive(Clone, Debug)]
struct SimOrder {
    px: f64,
    live_at: u64,
    cancel_at: Option<u64>,
}

impl SimOrder {
    fn is_executable(&self, ts: u64) -> bool {
        ts >= self.live_at && self.cancel_at.map_or(true, |c| ts < c)
    }
    fn is_cancelling(&self, ts: u64) -> bool {
        self.cancel_at.is_some_and(|c| ts < c)
    }
}

#[derive(Default)]
struct BucketStats {
    fills: u64,
    w_sc: f64,
    n_sc: f64,
    w_mk: [f64; 5],
    w_dr: [f64; 5],
    n_mk: [f64; 5],
}

impl BucketStats {
    fn record_sc(&mut self, sc: f64, notional: f64) {
        self.fills += 1;
        self.w_sc += sc * notional;
        self.n_sc += notional;
    }
    fn record_horizon(&mut self, idx: usize, mk: f64, dr: f64, notional: f64) {
        self.w_mk[idx] += mk * notional;
        self.w_dr[idx] += dr * notional;
        self.n_mk[idx] += notional;
    }
    fn avg_sc(&self) -> f64 {
        if self.n_sc > 0.0 { self.w_sc / self.n_sc } else { 0.0 }
    }
    fn avg_mk(&self, i: usize) -> f64 {
        if self.n_mk[i] > 0.0 { self.w_mk[i] / self.n_mk[i] } else { 0.0 }
    }
    fn avg_dr(&self, i: usize) -> f64 {
        if self.n_mk[i] > 0.0 { self.w_dr[i] / self.n_mk[i] } else { 0.0 }
    }
}

struct FillRec {
    ts: u64,
    side: Side,
    fill_px: f64,
    mid_t0: f64,
    notional: f64,
    is_opening: bool,
    stale_cancel: bool,
    done: [bool; 5],
    mk_bps: [f64; 5],
}

struct SimStrat {
    name: &'static str,
    use_binance: bool,
    delta0_bps: f64,
    hyst_bps: f64,
    submit_ms: u64,
    cancel_ms: u64,
    gamma_bps: f64,
    q_max_usd: f64,
    level_usd: f64,
    vol_gate_bps: f64,
    q_usd: f64,
    vol: VolTracker,
    bids: Vec<SimOrder>,
    asks: Vec<SimOrder>,
    replaces: u64,
    stale_fills: u64,
    buy_fills: u64,
    sell_fills: u64,
    all: BucketStats,
    opening: BucketStats,
    reducing: BucketStats,
    pending: VecDeque<FillRec>,
}

impl SimStrat {
    fn new(
        name: &'static str,
        use_binance: bool,
        delta0_bps: f64,
        submit_ms: u64,
        cancel_ms: u64,
    ) -> Self {
        Self {
            name,
            use_binance,
            delta0_bps,
            hyst_bps: 0.15,
            submit_ms,
            cancel_ms,
            gamma_bps: 2.0,
            q_max_usd: 1_000.0,
            level_usd: 150.0,
            vol_gate_bps: 5.0,
            q_usd: 0.0,
            vol: VolTracker::new(1_000),
            bids: Vec::new(),
            asks: Vec::new(),
            replaces: 0,
            stale_fills: 0,
            buy_fills: 0,
            sell_fills: 0,
            all: BucketStats::default(),
            opening: BucketStats::default(),
            reducing: BucketStats::default(),
            pending: VecDeque::with_capacity(2048),
        }
    }

    fn gc_orders(&mut self, ts: u64) {
        self.bids.retain(|o| o.cancel_at.map_or(true, |c| ts < c));
        self.asks.retain(|o| o.cancel_at.map_or(true, |c| ts < c));
    }

    fn reconcile_side(
        orders: &mut Vec<SimOrder>,
        ts: u64,
        target: Option<f64>,
        hyst_bps: f64,
        submit_ms: u64,
        cancel_ms: u64,
        replaces: &mut u64,
    ) {
        orders.retain(|o| o.cancel_at.map_or(true, |c| ts < c));
        // Find active (non-cancelling) order if any
        let active_px = orders.iter().find(|o| o.cancel_at.is_none()).map(|o| o.px);

        match (active_px, target) {
            (None, None) => {}
            (Some(_), None) => {
                for o in orders.iter_mut() {
                    if o.cancel_at.is_none() {
                        o.cancel_at = Some(ts + cancel_ms);
                    }
                }
            }
            (None, Some(t_px)) => {
                orders.push(SimOrder {
                    px: t_px,
                    live_at: ts + submit_ms,
                    cancel_at: None,
                });
                *replaces += 1;
            }
            (Some(cur_px), Some(t_px)) => {
                let diff_bps = ((t_px - cur_px) / cur_px).abs() * 10_000.0;
                if diff_bps >= hyst_bps {
                    for o in orders.iter_mut() {
                        if o.cancel_at.is_none() {
                            o.cancel_at = Some(ts + cancel_ms);
                        }
                    }
                    orders.push(SimOrder {
                        px: t_px,
                        live_at: ts + submit_ms,
                        cancel_at: None,
                    });
                    *replaces += 1;
                }
            }
        }
    }

    fn update_quotes(&mut self, ts: u64, fair_px: f64, bulk_bid: f64, bulk_ask: f64) {
        if fair_px <= 0.0 || bulk_bid <= 0.0 || bulk_ask <= 0.0 || bulk_ask <= bulk_bid {
            return;
        }
        let move_1s = self.vol.update(ts, fair_px);
        let toxic = move_1s > self.vol_gate_bps;
        let eff_delta = if toxic {
            self.delta0_bps.max(0.5) * 2.5
        } else {
            self.delta0_bps
        };
        let inv_ratio = (self.q_usd / self.q_max_usd).clamp(-1.0, 1.0);
        let r = fair_px * (1.0 - self.gamma_bps * inv_ratio * 1e-4);
        let tick = 0.01;
        let alo_bid = (r * (1.0 - eff_delta * 1e-4)).min(bulk_ask - tick);
        let alo_ask = (r * (1.0 + eff_delta * 1e-4)).max(bulk_bid + tick);

        let target_bid = if self.q_usd + self.level_usd <= self.q_max_usd {
            Some(alo_bid)
        } else {
            None
        };
        let target_ask = if self.q_usd - self.level_usd >= -self.q_max_usd {
            Some(alo_ask)
        } else {
            None
        };

        Self::reconcile_side(
            &mut self.bids,
            ts,
            target_bid,
            self.hyst_bps,
            self.submit_ms,
            self.cancel_ms,
            &mut self.replaces,
        );
        Self::reconcile_side(
            &mut self.asks,
            ts,
            target_ask,
            self.hyst_bps,
            self.submit_ms,
            self.cancel_ms,
            &mut self.replaces,
        );
    }

    fn on_bulk_trade(&mut self, ts: u64, trade_px: f64, bulk_mid: f64) {
        if trade_px <= 0.0 || bulk_mid <= 0.0 {
            return;
        }
        self.gc_orders(ts);

        // Check bids: at most 1 order filled per side per trade (our single level)
        if let Some(pos) = self
            .bids
            .iter()
            .position(|o| o.is_executable(ts) && trade_px < o.px)
        {
            let o = self.bids.remove(pos);
            let stale_cancel = o.is_cancelling(ts);
            if stale_cancel {
                self.stale_fills += 1;
            }
            let is_opening = self.q_usd >= 0.0;
            self.q_usd += self.level_usd;
            self.buy_fills += 1;
            let sc = (bulk_mid - o.px) / o.px * 10_000.0;
            self.all.record_sc(sc, self.level_usd);
            if is_opening {
                self.opening.record_sc(sc, self.level_usd);
            } else {
                self.reducing.record_sc(sc, self.level_usd);
            }
            self.pending.push_back(FillRec {
                ts,
                side: Side::Buy,
                fill_px: o.px,
                mid_t0: bulk_mid,
                notional: self.level_usd,
                is_opening,
                stale_cancel,
                done: [false; 5],
                mk_bps: [0.0; 5],
            });
        }

        if let Some(pos) = self
            .asks
            .iter()
            .position(|o| o.is_executable(ts) && trade_px > o.px)
        {
            let o = self.asks.remove(pos);
            let stale_cancel = o.is_cancelling(ts);
            if stale_cancel {
                self.stale_fills += 1;
            }
            let is_opening = self.q_usd <= 0.0;
            self.q_usd -= self.level_usd;
            self.sell_fills += 1;
            let sc = (o.px - bulk_mid) / o.px * 10_000.0;
            self.all.record_sc(sc, self.level_usd);
            if is_opening {
                self.opening.record_sc(sc, self.level_usd);
            } else {
                self.reducing.record_sc(sc, self.level_usd);
            }
            self.pending.push_back(FillRec {
                ts,
                side: Side::Sell,
                fill_px: o.px,
                mid_t0: bulk_mid,
                notional: self.level_usd,
                is_opening,
                stale_cancel,
                done: [false; 5],
                mk_bps: [0.0; 5],
            });
        }
    }

    fn settle_markouts(&mut self, ts: u64, bulk_mid: f64, log_file: &mut Option<std::fs::File>) {
        if bulk_mid <= 0.0 {
            return;
        }
        for rec in self.pending.iter_mut() {
            let sign = match rec.side {
                Side::Buy => 1.0,
                Side::Sell => -1.0,
            };
            let mk = sign * (bulk_mid - rec.fill_px) / rec.fill_px * 10_000.0;
            let dr = sign * (bulk_mid - rec.mid_t0) / rec.mid_t0 * 10_000.0;
            let age = ts.saturating_sub(rec.ts);
            for i in 0..5 {
                if !rec.done[i] && age >= HORIZONS_MS[i] {
                    self.all.record_horizon(i, mk, dr, rec.notional);
                    if rec.is_opening {
                        self.opening.record_horizon(i, mk, dr, rec.notional);
                    } else {
                        self.reducing.record_horizon(i, mk, dr, rec.notional);
                    }
                    rec.mk_bps[i] = mk;
                    rec.done[i] = true;
                }
            }
        }
        while self.pending.front().is_some_and(|r| r.done[4]) {
            if let Some(done_rec) = self.pending.pop_front() {
                if let Some(f) = log_file.as_mut() {
                    let line = json!({
                        "strat": self.name,
                        "ts_ms": done_rec.ts,
                        "side": match done_rec.side { Side::Buy => "BUY", Side::Sell => "SELL" },
                        "fill_px": done_rec.fill_px,
                        "mid_t0": done_rec.mid_t0,
                        "is_opening": done_rec.is_opening,
                        "stale_cancel": done_rec.stale_cancel,
                        "mk_1s": done_rec.mk_bps[0],
                        "mk_5s": done_rec.mk_bps[1],
                        "mk_10s": done_rec.mk_bps[2],
                        "mk_30s": done_rec.mk_bps[3],
                        "mk_60s": done_rec.mk_bps[4],
                    });
                    let _ = writeln!(f, "{line}");
                }
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let duration_secs: u64 = env::var("DURATION_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1800);
    let report_secs: u64 = env::var("REPORT_INTERVAL_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(300);
    let mut log_file = env::var("FILL_LOG_PATH").ok().and_then(|p| {
        OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(p)
            .ok()
    });

    eprintln!(
        "[probe] starting BTC-USD Binance-led BULK EC2-Tokyo probe: duration={duration_secs}s report={report_secs}s (submit=7ms, cancel=9ms; dry-run only)"
    );

    let (tx, mut rx) = mpsc::channel::<Ev>(16384);
    let tx_bn = tx.clone();
    tokio::spawn(async move { run_bn(tx_bn).await });
    let tx_bk = tx.clone();
    tokio::spawn(async move { run_bulk(tx_bk).await });

    // AWS EC2 Tokyo: submit RTT ~6.9ms (7ms), cancel RTT ~8.5ms (9ms)
    // Plus 50ms jitter sensitivity variant and BULK-only control group.
    let mut strats = vec![
        SimStrat::new("bn_d0.00_ec2", true, 0.00, 7, 9),
        SimStrat::new("bn_d0.25_ec2", true, 0.25, 7, 9),
        SimStrat::new("bn_d0.50_ec2", true, 0.50, 7, 9),
        SimStrat::new("bn_d1.00_ec2", true, 1.00, 7, 9),
        SimStrat::new("bn_d0.50_50m", true, 0.50, 50, 50),
        SimStrat::new("bk_d0.00_ec2", false, 0.00, 7, 9),
        SimStrat::new("bk_d0.50_ec2", false, 0.50, 7, 9),
    ];

    let mut last_bn = 0.0_f64;
    let mut last_bid = 0.0_f64;
    let mut last_ask = 0.0_f64;
    let mut ema_basis = None::<f64>;
    let mut last_basis_ts = 0_u64;

    let mut spreads = Vec::<f64>::with_capacity(65536);
    let mut top1_usd = Vec::<f64>::with_capacity(65536);
    let mut bases = Vec::<f64>::with_capacity(65536);
    let mut n_bn = 0_u64;
    let mut n_bk = 0_u64;
    let mut n_tr = 0_u64;
    let mut tr_usd = 0.0_f64;

    let start = tokio::time::Instant::now();
    let deadline = start + Duration::from_secs(duration_secs);
    let mut report = tokio::time::interval_at(
        start + Duration::from_secs(report_secs),
        Duration::from_secs(report_secs),
    );

    loop {
        tokio::select! {
            _ = tokio::time::sleep_until(deadline) => break,
            _ = report.tick() => {
                print_summary("INTERIM", start.elapsed().as_secs(), n_bn, n_bk, n_tr, tr_usd, &spreads, &top1_usd, &bases, &strats);
            }
            Some(ev) = rx.recv() => {
                match ev {
                    Ev::Bn { ts, mid } => {
                        n_bn += 1;
                        last_bn = mid;
                        if let Some(b) = ema_basis {
                            let fair_bulk = mid * (1.0 + b);
                            for s in &mut strats {
                                if s.use_binance {
                                    s.update_quotes(ts, fair_bulk, last_bid, last_ask);
                                }
                            }
                        }
                    }
                    Ev::BulkBook { ts, bid, ask, bid_sz, ask_sz } => {
                        n_bk += 1;
                        last_bid = bid;
                        last_ask = ask;
                        let bk_mid = 0.5 * (bid + ask);
                        if bk_mid > 0.0 {
                            spreads.push((ask - bid) / bk_mid * 10_000.0);
                            top1_usd.push((bid * bid_sz).min(ask * ask_sz));
                            if last_bn > 0.0 {
                                let raw_b = (bk_mid - last_bn) / last_bn;
                                bases.push(raw_b * 10_000.0);
                                ema_basis = Some(match ema_basis {
                                    None => { last_basis_ts = ts; raw_b }
                                    Some(prev) => {
                                        let dt = ts.saturating_sub(last_basis_ts) as f64 / 1000.0;
                                        last_basis_ts = ts;
                                        let alpha = 1.0 - (-dt * 2.0_f64.ln() / 60.0).exp();
                                        prev + alpha * (raw_b - prev)
                                    }
                                });
                            }
                            for s in &mut strats {
                                s.settle_markouts(ts, bk_mid, &mut log_file);
                                if !s.use_binance {
                                    s.update_quotes(ts, bk_mid, bid, ask);
                                }
                            }
                        }
                    }
                    Ev::BulkTrade { ts, px, sz } => {
                        n_tr += 1;
                        tr_usd += px * sz;
                        let bk_mid = 0.5 * (last_bid + last_ask);
                        if bk_mid > 0.0 {
                            for s in &mut strats {
                                s.on_bulk_trade(ts, px, bk_mid);
                            }
                        }
                    }
                }
            }
        }
    }

    print_summary(
        "FINAL",
        start.elapsed().as_secs(),
        n_bn,
        n_bk,
        n_tr,
        tr_usd,
        &spreads,
        &top1_usd,
        &bases,
        &strats,
    );
    Ok(())
}

fn pct(v: &[f64], p: f64) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    let mut s = v.to_vec();
    s.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let idx = ((s.len() - 1) as f64 * p).round() as usize;
    s[idx]
}

fn print_summary(
    tag: &str,
    elapsed_s: u64,
    n_bn: u64,
    n_bk: u64,
    n_tr: u64,
    tr_usd: f64,
    spreads: &[f64],
    top1_usd: &[f64],
    bases: &[f64],
    strats: &[SimStrat],
) {
    println!("\n=== [{tag} t+{elapsed_s}s] BTC-USD BULK Microstructure (EC2 Tokyo: sub=7ms, cxl=9ms) ===");
    println!(
        "bn_ticks={n_bn} bulk_books={n_bk} bulk_trades={n_tr} bulk_vol=${tr_usd:.0} | spread_bps p50={:.3} p95={:.3} | top1_min_usd p50=${:.0} | basis_bps p50={:+.2} p10={:+.2} p90={:+.2}",
        pct(spreads, 0.50),
        pct(spreads, 0.95),
        pct(top1_usd, 0.50),
        pct(bases, 0.50),
        pct(bases, 0.10),
        pct(bases, 0.90)
    );
    println!(
        "{:<13} {:>5} {:>4}/{:<4} {:>5} {:>6} {:>7} {:>6} | {:>6} {:>6} {:>6} {:>6} {:>6} | {:>6} {:>6} {:>6}",
        "strat", "fills", "buy", "sell", "stale", "repl", "q_usd", "SC", "MK1s", "MK5s", "MK10s", "MK30s", "MK60s", "DR1s", "DR10s", "DR60s"
    );
    for s in strats {
        println!(
            "{:<13} {:>5} {:>4}/{:<4} {:>5} {:>6} {:>+7.0} {:>+6.2} | {:>+6.2} {:>+6.2} {:>+6.2} {:>+6.2} {:>+6.2} | {:>+6.2} {:>+6.2} {:>+6.2}",
            s.name,
            s.all.fills,
            s.buy_fills,
            s.sell_fills,
            s.stale_fills,
            s.replaces,
            s.q_usd,
            s.all.avg_sc(),
            s.all.avg_mk(0),
            s.all.avg_mk(1),
            s.all.avg_mk(2),
            s.all.avg_mk(3),
            s.all.avg_mk(4),
            s.all.avg_dr(0),
            s.all.avg_dr(2),
            s.all.avg_dr(4)
        );
    }
    if tag == "FINAL" {
        println!("\n--- Opening vs Reducing Breakdown (FINAL) ---");
        println!(
            "{:<13} {:<6} {:>5} {:>6} | {:>6} {:>6} {:>6} {:>6} {:>6}",
            "strat", "leg", "fills", "SC", "MK1s", "MK5s", "MK10s", "MK30s", "MK60s"
        );
        for s in strats {
            for (lbl, b) in [("open", &s.opening), ("reduce", &s.reducing)] {
                println!(
                    "{:<13} {:<6} {:>5} {:>+6.2} | {:>+6.2} {:>+6.2} {:>+6.2} {:>+6.2} {:>+6.2}",
                    s.name,
                    lbl,
                    b.fills,
                    b.avg_sc(),
                    b.avg_mk(0),
                    b.avg_mk(1),
                    b.avg_mk(2),
                    b.avg_mk(3),
                    b.avg_mk(4)
                );
            }
        }
    }
}

async fn connect_ws_maybe_proxy(url: &str) -> Result<WebSocketStream<MaybeTlsStream<TcpStream>>> {
    if let Ok(proxy) = env::var("WS_PROXY") {
        let proxy = proxy
            .trim()
            .trim_start_matches("http://")
            .trim_start_matches("https://");
        if !proxy.is_empty() {
            let without = url.trim_start_matches("wss://").trim_start_matches("ws://");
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

async fn run_bn(tx: mpsc::Sender<Ev>) {
    loop {
        if let Ok(mut ws) = connect_ws_maybe_proxy(BINANCE_BTC_WS).await {
            eprintln!("[probe] Binance BTCUSDT WS connected");
            while let Ok(Some(Ok(msg))) =
                tokio::time::timeout(Duration::from_secs(30), ws.next()).await
            {
                match msg {
                    Message::Text(txt) => {
                        if let Ok(v) = serde_json::from_str::<serde_json::Value>(&txt) {
                            let b = parse_f64(v.get("b"));
                            let a = parse_f64(v.get("a"));
                            if let (Some(b), Some(a)) = (b, a) {
                                if b > 0.0 && a > 0.0 {
                                    let _ = tx.try_send(Ev::Bn {
                                        ts: now_ms(),
                                        mid: 0.5 * (b + a),
                                    });
                                }
                            }
                        }
                    }
                    Message::Ping(p) => {
                        let _ = ws.send(Message::Pong(p)).await;
                    }
                    Message::Close(_) => break,
                    _ => {}
                }
            }
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

async fn run_bulk(tx: mpsc::Sender<Ev>) {
    loop {
        if let Ok((mut ws, _)) = connect_async(BULK_WS_URL).await {
            eprintln!("[probe] BULK WS connected");
            let sub = json!({
                "method": "subscribe",
                "subscription": [
                    { "type": "l2Snapshot", "symbol": "BTC-USD" },
                    { "type": "l2Delta", "symbol": "BTC-USD" },
                    { "type": "trades", "symbol": "BTC-USD" }
                ]
            });
            if ws.send(Message::Text(sub.to_string())).await.is_err() {
                tokio::time::sleep(Duration::from_secs(2)).await;
                continue;
            }
            while let Ok(Some(Ok(msg))) =
                tokio::time::timeout(Duration::from_secs(30), ws.next()).await
            {
                match msg {
                    Message::Text(txt) => {
                        if let Ok(v) = serde_json::from_str::<serde_json::Value>(&txt) {
                            let t = v
                                .get("type")
                                .and_then(|s| s.as_str())
                                .unwrap_or("")
                                .to_ascii_lowercase();
                            let ts = now_ms();
                            if t == "trades" {
                                if let Some(arr) =
                                    v.pointer("/data/trades").and_then(|d| d.as_array())
                                {
                                    for item in arr {
                                        let px = parse_f64(item.get("px"))
                                            .or_else(|| parse_f64(item.get("price")));
                                        let sz = parse_f64(item.get("sz"))
                                            .or_else(|| parse_f64(item.get("size")))
                                            .unwrap_or(0.0);
                                        if let Some(px) = px {
                                            let _ = tx.try_send(Ev::BulkTrade { ts, px, sz });
                                        }
                                    }
                                }
                            } else if t.contains("l2") {
                                if let Some(levels) =
                                    v.pointer("/data/book/levels").and_then(|x| x.as_array())
                                {
                                    let b0 = levels
                                        .first()
                                        .and_then(|x| x.as_array())
                                        .and_then(|x| x.first());
                                    let a0 = levels
                                        .get(1)
                                        .and_then(|x| x.as_array())
                                        .and_then(|x| x.first());
                                    if let (Some(b0), Some(a0)) = (b0, a0) {
                                        if let (Some(bid), Some(ask)) = (
                                            parse_f64(b0.get("px")),
                                            parse_f64(a0.get("px")),
                                        ) {
                                            let bid_sz = parse_f64(b0.get("sz")).unwrap_or(0.0);
                                            let ask_sz = parse_f64(a0.get("sz")).unwrap_or(0.0);
                                            let _ = tx.try_send(Ev::BulkBook {
                                                ts,
                                                bid,
                                                ask,
                                                bid_sz,
                                                ask_sz,
                                            });
                                        }
                                    }
                                }
                            }
                        }
                    }
                    Message::Ping(p) => {
                        let _ = ws.send(Message::Pong(p)).await;
                    }
                    Message::Close(_) => break,
                    _ => {}
                }
            }
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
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
