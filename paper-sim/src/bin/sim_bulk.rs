//! bulk-us500-mm 模拟盘：复用真实 `quote_engine`/`orderbook`/`config`，
//! 用 paper_sim::sim 的排队模型代替真实下单，模拟"挂单 → 排队 → 成交"。
//!
//! 用法：
//!   cargo run --release --bin paper_bulk -- --mode synthetic --duration-secs 600
//!   cargo run --release --bin paper_bulk -- --mode live --duration-secs 3600   # 连 BULK 主网公共行情，不发任何订单
#![allow(dead_code, unused_imports)]

#[path = "../../../bulk-us500-mm/src/config.rs"]
mod config;

mod protocol {
    #[path = "../../../../bulk-us500-mm/src/protocol/types.rs"]
    pub mod types;
}
#[path = "../../../bulk-us500-mm/src/risk/guard.rs"]
mod guard;
#[path = "../tape.rs"]
mod tape;
#[path = "../probe.rs"]
mod probe;
#[path = "../budget.rs"]
mod budget;

mod marketdata {
    #[path = "../../../../bulk-us500-mm/src/marketdata/hl_ref.rs"]
    pub mod hl_ref;
    #[path = "../../../../bulk-us500-mm/src/marketdata/lighter_ref.rs"]
    pub mod lighter_ref;
    #[path = "../../../../bulk-us500-mm/src/marketdata/orderbook.rs"]
    pub mod orderbook;
}
mod strategy {
    #[path = "../../../../bulk-us500-mm/src/strategy/quote_engine.rs"]
    pub mod quote_engine;
}

use anyhow::{Context, Result};
use clap::{Parser, ValueEnum};
use config::{is_us_market_open_hour_utc, AppConfig};
use futures_util::{SinkExt, StreamExt};
use marketdata::orderbook::LocalOrderBook;
use paper_sim::sim::{CancelModel, PaperExchange, Side, SimConfig, SimEvent};
use paper_sim::synth::{MarketEvent, SynthMarket};
use protocol::types::{BookPayload, MarketRules, PublicTrade, RawBookLevel};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use strategy::quote_engine::{
    compute_quotes_with_defense, HysteresisState, InventoryState, QuoteDefense,
    QuoteMode, RefBasisState, SideAction,
};
use tokio::sync::mpsc;
use tokio_tungstenite::{connect_async, tungstenite::Message};

#[derive(Copy, Clone, Debug, ValueEnum)]
enum Mode {
    Synthetic,
    Live,
    Record,
    Replay,
}

#[derive(Parser, Debug)]
#[command(about = "BULK US500 paper-trading simulator with queue-position modelling")]
struct Cli {
    /// Offline experiment only. Shadow records observations without changing orders.
    #[arg(long, value_enum)]
    probe: Option<probe::Mode>,
    #[arg(long, default_value = "../bulk-us500-mm/config.example.toml")]
    config: PathBuf,
    #[arg(long, value_enum, default_value = "synthetic")]
    mode: Mode,
    /// Raw JSONL recording to create or replay. Use - for replay from stdin.
    #[arg(long)]
    tape: Option<PathBuf>,
    /// Opt in to full trade-through fills instead of bounded volume.
    #[arg(long)]
    sweep_all: bool,
    /// Accept snapshot-only historical inputs with unknown clock alignment.
    #[arg(long)]
    approximate: bool,
    /// Explicit public BULK-only recording, without reference data.
    #[arg(long)]
    bulk_only: bool,
    /// 覆盖配置中的标的（如 US500-USD）
    #[arg(long)]
    symbol: Option<String>,
    /// 模拟/实盘行情的运行时长（秒；synthetic 为模拟时间）
    #[arg(long, default_value_t = 600)]
    duration_secs: u64,
    #[arg(long, default_value_t = 42)]
    seed: u64,
    #[arg(long, default_value_t = 7200.0)]
    start_mid: f64,
    #[arg(long, default_value_t = 0.001)]
    tick: f64,
    #[arg(long, default_value_t = 0.00000001)]
    step: f64,
    #[arg(long, default_value_t = 50.0)]
    min_notional: f64,
    /// synthetic 档位间距（tick 数）
    #[arg(long, default_value_t = 30)]
    synth_lvl_ticks: i64,
    /// synthetic 平均档位深度（合约张数）
    #[arg(long, default_value_t = 12.0)]
    synth_mean_level: f64,
    #[arg(long, default_value_t = 15)]
    submit_latency_ms: u64,
    #[arg(long, default_value_t = 15)]
    cancel_latency_ms: u64,
    /// conservative | proportional | optimistic
    #[arg(long, default_value = "proportional")]
    cancel_model: CancelModel,
    /// 负数 = 返佣 bps
    #[arg(long, default_value_t = 0.0, allow_hyphen_values = true)]
    maker_fee_bps: f64,
    /// 最小重报价间隔（ms，按事件时间）
    #[arg(long, default_value_t = 250)]
    requote_ms: u64,
    #[arg(long)]
    log: Option<String>,
    #[arg(long, default_value_t = 60)]
    status_secs: u64,
    /// synthetic 回放倍速（1=实时，0=尽快）
    #[arg(long, default_value_t = 0.0)]
    speed: f64,
}

fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64
}

fn to_payload(ts_ns: u64, bids: &[(f64, f64)], asks: &[(f64, f64)]) -> BookPayload {
    let mk = |v: &[(f64, f64)]| {
        v.iter()
            .map(|&(p, s)| RawBookLevel::Arr(p, s))
            .collect::<Vec<_>>()
    };
    BookPayload {
        symbol: None,
        timestamp: ts_ns,
        levels: [mk(bids), mk(asks)],
    }
}

// ------------------------------------------------------------------ strategy glue

struct Strategy {
    budget: budget::Budget,
    probe: probe::Probe,
    cfg: AppConfig,
    rules: MarketRules,
    hyst: HysteresisState,
    last_quote_ns: u64,
    requote_ns: u64,
    use_open_hour: bool,
    basis: RefBasisState,
    momentum: marketdata::lighter_ref::LighterMomentumState,
    flatten: bool,
    local: [(bool, f64); 2],
    cycles: u64,
    decisions_keep: u64,
}

impl Strategy {
    fn cycle(&mut self, ex: &mut PaperExchange, book: &LocalOrderBook, now: u64) {
        if now.saturating_sub(self.last_quote_ns) < self.requote_ns {
            return;
        }
        let Some(tob) = book.top_of_book() else {
            return;
        };
        self.last_quote_ns = now;
        self.cycles += 1;

        // 同 main.rs：某侧无存活订单则清掉迟滞记忆，避免"静默不再挂"
        if ex.active_orders(Side::Buy).is_empty() {
            self.hyst.last_bid_px = None;
            self.hyst.last_bid_sz = None;
        }
        if ex.active_orders(Side::Sell).is_empty() {
            self.hyst.last_ask_px = None;
            self.hyst.last_ask_sz = None;
        }

        let p = &ex.portfolio;
        let inv = InventoryState {
            net_size: p.net_size,
            avg_entry_px: p.avg_entry_px,
            long_held_since_ns: p.long_since_ns,
            short_held_since_ns: p.short_since_ns,
            snapshot_synced: true,
            ..Default::default()
        };
        let i_cfg = &self.cfg.inventory;
        let inv_notional = (p.net_size * tob.mid_px).abs();
        let mode =
            if self.flatten || inv_notional >= i_cfg.hard_cap_usd * i_cfg.hard_cap_buffer_ratio {
                QuoteMode::ForceReduceOnly
            } else {
                QuoteMode::Normal
            };
        let utc = chrono::DateTime::from_timestamp_nanos(now as i64);
        let defense = QuoteDefense {
            is_premarket: self.use_open_hour && config::is_us_premarket_utc(utc),
            is_open_hour: self.use_open_hour && is_us_market_open_hour_utc(utc),
            is_close_hour: self.use_open_hour && config::is_us_market_close_hour_utc(utc),
            in_reduce_lead: self.use_open_hour && config::in_reduce_lead(utc, self.cfg.quote.reduce_lead_minutes),
            pause_bid: self.local[0].0,
            pause_ask: self.local[1].0,
            lighter_pause_bid: self.momentum.pause_bid || self.momentum.cancel_bid,
            lighter_pause_ask: self.momentum.pause_ask || self.momentum.cancel_ask,
            lighter_extra_bid_edge_bps: self.momentum.extra_bid_edge_bps,
            lighter_extra_ask_edge_bps: self.momentum.extra_ask_edge_bps,
            basis_deadband_bps: self.cfg.risk.ref_basis_deadband_bps,
            basis_retreat_trigger_bps: self.cfg.risk.ref_basis_retreat_trigger_bps,
            basis_retreat_bps: self.cfg.risk.ref_basis_retreat_bps,
            has_resting_bid: ex.has_resting(Side::Buy),
            has_resting_ask: ex.has_resting(Side::Sell),
            local_extra_bid_edge_bps: self.local[0].1,
            local_extra_ask_edge_bps: self.local[1].1,
        };
        let (mut decision, next) = compute_quotes_with_defense(
            &tob,
            &self.basis,
            &inv,
            &self.rules,
            &self.hyst,
            &self.cfg.quote,
            i_cfg,
            mode,
            &defense,
            now,
        );

        if self.probe.mode.is_some() {
            self.probe.inspect(ex, now, Side::Buy, &mut decision.bid_action, &self.rules);
            self.probe.inspect(ex, now, Side::Sell, &mut decision.ask_action, &self.rules);
        }
        let allowed = if self.use_open_hour {
            self.budget.permit(now, &self.cfg.risk, ex, [&decision.bid_action, &decision.ask_action])
        } else {
            [true, true]
        };
        if self.probe.mode.is_some() {
            let resting = |side: Side| ex.orders.values()
                .filter(|o| o.live && o.side == side)
                .map(|o| o.px * side.sign()).reduce(f64::max).map(|p| p * side.sign());
            ex.log(json!({"ev":"quote_trace","ts_ns":now,"bid":tob.bid_px,"ask":tob.ask_px,
                "resting_bid":resting(Side::Buy),"resting_ask":resting(Side::Sell),
                "net_size":ex.portfolio.net_size,"reason":decision.reason,
                "bid_action":format!("{:?}",decision.bid_action),
                "ask_action":format!("{:?}",decision.ask_action),"allowed":allowed}));
        }
        if allowed[0] {
            self.apply_side(ex, now, Side::Buy, &decision.bid_action);
            self.hyst.last_bid_px = next.last_bid_px;
            self.hyst.last_bid_sz = next.last_bid_sz;
            self.hyst.last_bid_reduce_only = next.last_bid_reduce_only;
        }
        if allowed[1] {
            self.apply_side(ex, now, Side::Sell, &decision.ask_action);
            self.hyst.last_ask_px = next.last_ask_px;
            self.hyst.last_ask_sz = next.last_ask_sz;
            self.hyst.last_ask_reduce_only = next.last_ask_reduce_only;
        }
    }

    fn apply_side(&self, ex: &mut PaperExchange, now: u64, side: Side, act: &SideAction) {
        match act {
            SideAction::Keep => {}
            SideAction::CancelSide => {
                let ids: Vec<u64> = ex.active_orders(side).iter().map(|o| o.id).collect();
                for id in ids {
                    ex.cancel(now, id);
                }
            }
            SideAction::Replace(qs) => {
                // The shared quote engine already applied same-price hysteresis.
                // A live Replace cancels the entire side, including oversized orders.
                let ids: Vec<_> = ex.active_orders(side).iter().map(|o| o.id).collect();
                for id in ids {
                    ex.cancel(now, id);
                }
                let Some(mid) = ex.mid() else { return };
                let limit =
                    self.cfg.inventory.hard_cap_usd * self.cfg.inventory.hard_cap_buffer_ratio;
                // Pending cancels remain executable until their deadline.
                let mut projected = ex.portfolio.net_size * side.sign() * mid
                    + ex.orders
                        .values()
                        .filter(|o| o.side == side && !o.reduce_only)
                        .map(|o| o.remaining * o.px.max(mid))
                        .sum::<f64>();
                for q in qs {
                    if ex.orders.len() >= self.cfg.effective_max_open_orders() {
                        break;
                    }
                    if !q.reduce_only {
                        let cost = q.size * q.price.max(mid);
                        if projected + cost > limit {
                            continue;
                        }
                        projected += cost;
                    }
                    ex.submit(now, side, q.price, q.size, q.reduce_only);
                }
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    anyhow::ensure!(
        cli.probe.is_none() || (matches!(cli.mode, Mode::Replay) && !cli.approximate),
        "--probe requires dual-feed replay"
    );
    let mut cfg =
        AppConfig::load(&cli.config).with_context(|| format!("load {}", cli.config.display()))?;
    if let Some(s) = &cli.symbol {
        cfg.exchange.symbol = s.clone();
    }
    anyhow::ensure!(
        cli.requote_ms > 0
            && cli.requote_ms <= 60_000
            && cli.maker_fee_bps.is_finite()
            && cli.submit_latency_ms <= 60_000
            && cli.cancel_latency_ms <= 60_000
            && [cli.tick, cli.step, cli.min_notional]
                .iter()
                .all(|x| x.is_finite() && *x > 0.0),
        "invalid rules or timing"
    );
    anyhow::ensure!(
        !cli.bulk_only || matches!(cli.mode, Mode::Record),
        "--bulk-only is for recording; replay it with --approximate"
    );
    anyhow::ensure!(
        !cli.approximate || matches!(cli.mode, Mode::Replay | Mode::Live),
        "--approximate only applies to replay or live"
    );
    if matches!(cli.mode, Mode::Record) {
        return tape::record(&cli, &cfg).await;
    }
    if matches!(cli.mode, Mode::Replay) {
        let input = cli.tape.as_ref().context("--mode replay requires --tape")?;
        anyhow::ensure!(
            input.as_os_str() == "-" || input.is_file(),
            "replay file missing"
        );
    }
    let log = cli
        .log
        .clone()
        .unwrap_or_else(|| format!("logs/paper_bulk_{}.jsonl", now_ns()));
    eprintln!("paper log: {log}");
    let rules = MarketRules {
        tick_size: cli.tick,
        step_size: cli.step,
        min_notional: cli.min_notional,
    };

    let mut ex = PaperExchange::new(SimConfig {
        submit_latency_ms: cli.submit_latency_ms,
        cancel_latency_ms: cli.cancel_latency_ms,
        cancel_model: cli.cancel_model,
        maker_fee_bps: cli.maker_fee_bps,
        markout_secs: vec![1.0, 5.0, 30.0],
        log_path: Some(log.clone()),
    })?;
    ex.sweep_all = cli.sweep_all;
    let mut book = LocalOrderBook::new();
    let mut strat = Strategy {
        budget: budget::Budget::new(&cfg.risk),
        probe: probe::Probe::new(cli.probe),
        cfg: cfg.clone(),
        rules,
        hyst: HysteresisState::default(),
        last_quote_ns: 0,
        requote_ns: cli.requote_ms * 1_000_000,
        use_open_hour: !matches!(cli.mode, Mode::Synthetic),
        basis: Default::default(),
        momentum: Default::default(),
        flatten: false,
        local: [(false, 0.0); 2],
        cycles: 0,
        decisions_keep: 0,
    };

    if !matches!(cli.mode, Mode::Synthetic) {
        return tape::run(&cli, &mut strat, &mut ex).await;
    }
    let stop = tokio::signal::ctrl_c();
    tokio::pin!(stop);
    let mut synth = SynthMarket::new(
        cli.seed,
        cli.start_mid,
        cli.tick,
        cli.synth_lvl_ticks,
        cli.synth_mean_level,
    );
    let wall_start = Instant::now();
    let mut last_queue_wall = Instant::now();
    let mut sim_start_ns: Option<u64> = None;
    let mut last_status_ns = 0u64;
    let mut last_ts = 0u64;
    let mut steps = 0u64;
    let mut events_seen = 0u64;

    loop {
        let batch = synth.step();
        let ts_default = last_ts;
        for ev in &batch {
            events_seen += 1;
            last_ts = ev.ts_ns();
            match ev {
                MarketEvent::Book {
                    ts_ns,
                    snapshot,
                    bids,
                    asks,
                } => {
                    let payload = to_payload(*ts_ns, bids, asks);
                    let now = wall_start
                        + Duration::from_nanos(
                            ts_ns.saturating_sub(sim_start_ns.unwrap_or(*ts_ns)),
                        );
                    if *snapshot {
                        book.apply_snapshot(&payload, now);
                        ex.apply_snapshot(*ts_ns, bids, asks);
                    } else {
                        book.apply_delta(&payload, now);
                        ex.apply_delta(*ts_ns, bids, asks);
                    }
                }
                MarketEvent::Trade { ts_ns, px, sz } => ex.on_trade(*ts_ns, *px, *sz),
            }
        }
        let now = if batch.is_empty() {
            ts_default.max(last_ts)
        } else {
            last_ts
        };
        if now == 0 {
            continue;
        }
        let start = *sim_start_ns.get_or_insert(now);
        ex.step(now);
        if let Some(mid) = ex.mid() {
            ex.poll_markouts(now, mid);
        }
        strat.cycle(&mut ex, &book, now);
        for e in ex.drain_events() {
            if let SimEvent::Fill(f) = e {
                println!(
                    "[fill] {} {} @ {:.4} sz={:.5} wait={:.0}ms ahead0={:.3} | net={:.5} pnl={:.4}",
                    f.side.as_str(),
                    f.order_id,
                    f.px,
                    f.sz,
                    f.queue_wait_ns as f64 / 1e6,
                    f.initial_ahead,
                    ex.portfolio.net_size,
                    ex.portfolio.total_pnl(ex.mid().unwrap_or(f.px))
                );
            }
        }
        if now.saturating_sub(last_status_ns) >= cli.status_secs * 1_000_000_000 {
            last_status_ns = now;
            print!(
                "{}",
                ex.report(&format!("t+{}s", (now - start) / 1_000_000_000))
            );
        }
        if last_queue_wall.elapsed() >= Duration::from_millis(150) {
            last_queue_wall = Instant::now();
            println!("[queue] {}", ex.queue_snapshot_json());
        }
        if now.saturating_sub(start) >= cli.duration_secs * 1_000_000_000 {
            break;
        }
        if cli.speed > 0.0 {
            let target_s = (now.saturating_sub(start) as f64 / 1e9) / cli.speed;
            let elapsed_s = wall_start.elapsed().as_secs_f64();
            if target_s - elapsed_s >= 0.016 {
                tokio::time::sleep(Duration::from_secs_f64(target_s - elapsed_s)).await;
            }
        }
        steps += 1;
        if steps % 100 == 0 {
            tokio::select! {
                _ = &mut stop => break,
                _ = tokio::task::yield_now() => {}
            }
        }
    }

    ex.finish_log()?;
    println!("[queue] {}", ex.queue_snapshot_json());
    print!("{}", ex.report("FINAL"));
    println!(
        "strategy cycles={} events={} wall={:.1}s log={}",
        strat.cycles,
        events_seen,
        wall_start.elapsed().as_secs_f64(),
        log
    );
    Ok(())
}
