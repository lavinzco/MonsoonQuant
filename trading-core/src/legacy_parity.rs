//! Deterministic Legacy (`funding-arb-5ex`) vs New Core (`trading-core`) Parity & Diff Comparator.
//!
//! Feeds the exact same sequence of market snapshots (`BookSnapshot`, `FundingSnapshot`) and
//! account events (`FillRecord`, `FundingSettlement`, `TimerTick`) into BOTH:
//! 1. A faithful model of the legacy `funding-arb-5ex` decision & accounting rules
//!    (`funding-arb-5ex/src/strategy/scanner.rs` + `funding-arb-5ex/src/strategy/engine.rs`), and
//! 2. The new single-writer `trading-core` (`TradingEngine` + `FundingArbStrategy`).
//!
//! Produces a structured, per-event `LegacyVsCoreDiffReport` explaining EVERY divergence across:
//! - `CandidateFilter` (168h vs 24h amortization, Lighter passive-maker ban, Lighter 300ms taker
//!   latency cost, adverse entry basis charge, `$50` hardcoded floor vs per-leg `min_notional`)
//! - `OpenClose` (passive `CloseMaker` queue retention vs legacy timeout IOC escalation)
//! - `FundingTiming` (exchange-voucher `settle_ts_ms` historical allocation vs legacy hourly bucket)
//! - `OrderSizing` (exact `1e8` `common_step_lcm` + per-leg `min_notional` vs legacy `f64` floor)

use crate::engine::{EngineConfig, TradingEngine};
use crate::fixed::{Bps, Price, Qty, Usd};
use crate::model::{
    AssetCategory, BookSnapshot, CoreError, CoreEvent, FundingSnapshot, PairExecutionMode, Side,
    StrategyIntent, Venue,
};
use crate::sim::SimExchange;
use crate::storage::Storage;
use crate::strategies::funding_arb::{FundingArbConfig, FundingArbStrategy};
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

const HOURS_PER_YEAR: f64 = 8_760.0;
const LEGACY_HOLD_HOURS_FOR_NET_APR: f64 = 168.0;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiffCategory {
    CandidateFilter,
    OpenClose,
    FundingTiming,
    OrderSizing,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayDiffEntry {
    pub step_index: usize,
    pub ts_ms: i64,
    pub symbol: String,
    pub category: DiffCategory,
    pub legacy_decision: String,
    pub core_decision: String,
    pub explanation: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LegacyVsCoreDiffReport {
    pub events_replayed: usize,
    pub legacy_open_count: usize,
    pub core_open_count: usize,
    pub legacy_close_count: usize,
    pub core_close_count: usize,
    pub legacy_funding_events_applied: usize,
    pub core_funding_events_applied: usize,
    pub diffs: Vec<ReplayDiffEntry>,
}

impl LegacyVsCoreDiffReport {
    pub fn diffs_in(&self, cat: DiffCategory) -> Vec<&ReplayDiffEntry> {
        self.diffs.iter().filter(|d| d.category == cat).collect()
    }
}

#[derive(Debug, Clone)]
pub struct LegacyCandidateEval {
    pub symbol: String,
    pub long_venue: Venue,
    pub short_venue: Venue,
    pub maker_venue: Venue,
    pub taker_venue: Venue,
    pub rt_cost_bps: f64,
    pub net_apr_pct: f64,
    pub payback_hours: f64,
    pub order_qty: f64,
}

/// Faithful deterministic evaluator of the legacy `funding-arb-5ex` scanner & exit/funding rules
/// (mirrors `funding-arb-5ex/src/strategy/scanner.rs` & `engine.rs` without async I/O).
struct LegacyArb5ShadowModel {
    cfg: FundingArbConfig,
    books: FxHashMap<(Venue, String), BookSnapshot>,
    funding: FxHashMap<(Venue, String), FundingSnapshot>,
    persistence: FxHashMap<String, u32>,
    low_carry_ticks: FxHashMap<String, u32>,
    /// Open legacy pairs: pair_id -> (symbol, long_v, short_v, qty_f64, maker_close_started_ms, closed)
    open_pairs: FxHashMap<String, LegacyPairState>,
    last_paper_funding_hour: Option<i64>,
    funding_applied_count: usize,
    funding_total_usd: f64,
}

#[derive(Debug, Clone)]
struct LegacyPairState {
    symbol: String,
    long_v: Venue,
    short_v: Venue,
    maker_close_started_ms: Option<i64>,
    closed: bool,
}

impl LegacyArb5ShadowModel {
    fn new(cfg: FundingArbConfig) -> Self {
        Self {
            cfg,
            books: FxHashMap::default(),
            funding: FxHashMap::default(),
            persistence: FxHashMap::default(),
            low_carry_ticks: FxHashMap::default(),
            open_pairs: FxHashMap::default(),
            last_paper_funding_hour: None,
            funding_applied_count: 0,
            funding_total_usd: 0.0,
        }
    }

    fn on_book(&mut self, b: BookSnapshot) {
        self.books.insert((b.venue, b.symbol.clone()), b);
    }

    fn on_funding(&mut self, f: FundingSnapshot) {
        self.funding.insert((f.venue, f.symbol.clone()), f);
    }

    fn eval_best_candidate(&mut self, now_ms: i64) -> Option<LegacyCandidateEval> {
        let mut symbols: Vec<String> = self
            .books
            .keys()
            .map(|(_, s)| s.clone())
            .collect();
        symbols.sort();
        symbols.dedup();

        let mut best: Option<LegacyCandidateEval> = None;
        let mut passed_keys = rustc_hash::FxHashSet::default();

        for sym in &symbols {
            let mut active = Vec::new();
            for v in Venue::ALL {
                if !self.cfg.fees[v.idx()].enabled {
                    continue;
                }
                let Some(b) = self.books.get(&(v, sym.clone())) else {
                    continue;
                };
                let Some(f) = self.funding.get(&(v, sym.clone())) else {
                    continue;
                };
                if now_ms.saturating_sub(b.recv_ms) > 5_000
                    || now_ms.saturating_sub(f.recv_ms) > 30_000
                {
                    continue;
                }
                active.push((v, b, f));
            }
            for i in 0..active.len() {
                for j in (i + 1)..active.len() {
                    let (va, ba, fa) = active[i];
                    let (vb, bb, fb) = active[j];
                    let (Some(ma), Some(mb)) = (ba.mid(), bb.mid()) else {
                        continue;
                    };
                    let ma_f = ma.to_f64();
                    let mb_f = mb.to_f64();
                    if ma_f <= 0.0 || mb_f <= 0.0 {
                        continue;
                    }
                    let mid_dev_bps = ((ma_f / mb_f) - 1.0).abs() * 10_000.0;
                    if mid_dev_bps > self.cfg.max_mid_dev_bps.to_f64() {
                        continue;
                    }
                    let cat = if fa.category == AssetCategory::Rwa
                        || fb.category == AssetCategory::Rwa
                    {
                        AssetCategory::Rwa
                    } else {
                        AssetCategory::Crypto
                    };
                    let (lv, lb, lf, sv, sb, sf) = if fa.rate_1h <= fb.rate_1h {
                        (va, ba, fa, vb, bb, fb)
                    } else {
                        (vb, bb, fb, va, ba, fa)
                    };
                    let gross_spread_1h = (sf.rate_1h - lf.rate_1h).to_f64();
                    if gross_spread_1h <= 0.0 {
                        continue;
                    }
                    let l_liq = lb
                        .side_depth_usd(Side::Buy)
                        .min(lb.side_depth_usd(Side::Sell))
                        .to_f64();
                    let s_liq = sb
                        .side_depth_usd(Side::Buy)
                        .min(sb.side_depth_usd(Side::Sell))
                        .to_f64();
                    let bottleneck = l_liq.min(s_liq);
                    if bottleneck < self.cfg.min_bottleneck_top5_usd.to_f64() {
                        continue;
                    }
                    let rec_notional = self
                        .cfg
                        .target_pair_notional
                        .to_f64()
                        .min(self.cfg.max_slice_notional.to_f64());
                    if rec_notional < 50.0 {
                        continue;
                    }
                    let lf_sched = self.cfg.fees[lv.idx()];
                    let sf_sched = self.cfg.fees[sv.idx()];
                    let lm = lf_sched.maker_bps(cat).to_f64();
                    let lt = lf_sched.taker_bps(cat).to_f64();
                    let sm = sf_sched.maker_bps(cat).to_f64();
                    let st = sf_sched.taker_bps(cat).to_f64();

                    // Legacy `scanner.rs`: purely picks min fee without Lighter passive-maker ban,
                    // without Lighter 300ms taker latency bps, and without adverse entry basis!
                    let (maker_v, taker_v, entry_cost_bps) = match self.cfg.execution_mode {
                        PairExecutionMode::MakerTaker => {
                            let opt1 = lm + st;
                            let opt2 = sm + lt;
                            if opt1 <= opt2 {
                                (lv, sv, opt1)
                            } else {
                                (sv, lv, opt2)
                            }
                        }
                        PairExecutionMode::DualTaker => (lv, sv, lt + st),
                    };
                    let exit_cost_bps = lt + st;
                    let rt_cost_bps = entry_cost_bps + exit_cost_bps;
                    if rt_cost_bps > self.cfg.max_rt_cost_bps.to_f64() {
                        continue;
                    }
                    let spread_bps_h = gross_spread_1h * 10_000.0;
                    let payback_hours = rt_cost_bps / spread_bps_h;
                    let max_payback_h = self.cfg.effective_max_payback_seconds() as f64 / 3_600.0;
                    if max_payback_h > 0.0 && payback_hours > max_payback_h {
                        continue;
                    }
                    // Legacy uses 168h (7-day) amortization horizon!
                    let gross_apr = gross_spread_1h * HOURS_PER_YEAR * 100.0;
                    let drag =
                        (rt_cost_bps / 10_000.0) * (HOURS_PER_YEAR / LEGACY_HOLD_HOURS_FOR_NET_APR) * 100.0;
                    let net_apr = gross_apr - drag;
                    if net_apr < (self.cfg.min_net_apr_pct_x100 as f64 / 100.0) {
                        continue;
                    }

                    let pair_key = format!("{sym}:{lv}:{sv}");
                    if self.open_pairs.get(&pair_key).is_some_and(|p| !p.closed) {
                        continue;
                    }
                    passed_keys.insert(pair_key.clone());
                    let cnt = self.persistence.entry(pair_key).or_insert(0);
                    *cnt = cnt.saturating_add(1);
                    if *cnt < self.cfg.min_persistence_ticks {
                        continue;
                    }

                    // Legacy `f64` order sizing: floor(rec_notional / avg_mid, max(step_l, step_s))
                    let avg_mid = 0.5 * (lb.mid().unwrap().to_f64() + sb.mid().unwrap().to_f64());
                    let step = lf.step_size.to_f64().max(sf.step_size.to_f64()).max(1e-8);
                    let qty = ((rec_notional / avg_mid) / step).floor() * step;
                    if qty <= 0.0 {
                        continue;
                    }
                    let cand = LegacyCandidateEval {
                        symbol: sym.clone(),
                        long_venue: lv,
                        short_venue: sv,
                        maker_venue: maker_v,
                        taker_venue: taker_v,
                        rt_cost_bps,
                        net_apr_pct: net_apr,
                        payback_hours,
                        order_qty: qty,
                    };
                    if best
                        .as_ref()
                        .is_none_or(|b| cand.net_apr_pct > b.net_apr_pct)
                    {
                        best = Some(cand);
                    }
                }
            }
        }
        self.persistence.retain(|k, _| passed_keys.contains(k));
        best
    }
}

/// Replay an identical stream of `CoreEvent`s (books, funding, fills, settlements, timer ticks)
/// against BOTH the legacy `funding-arb-5ex` decision model and the new `trading-core` engine,
/// returning an itemized diff report explaining every behavioral divergence.
pub fn compare_legacy_vs_core_replay(
    strat_cfg: FundingArbConfig,
    engine_cfg: EngineConfig,
    events: &[CoreEvent],
    start_ms: i64,
    maker_exit_timeout_ms: i64,
) -> Result<LegacyVsCoreDiffReport, CoreError> {
    let mut legacy = LegacyArb5ShadowModel::new(strat_cfg.clone());

    let bulk = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35)));
    let lighter = Arc::new(SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO));
    let entropy = Arc::new(SimExchange::new(Venue::EntropyHl, Bps::ZERO, Bps::from_tenths(35)));
    let ondo = Arc::new(SimExchange::new(Venue::Ondo, Bps::ZERO, Bps::from_tenths(40)));
    bulk.set_auto_fill_maker(true);
    entropy.set_auto_fill_maker(true);
    ondo.set_auto_fill_maker(true);

    let mut cfg = engine_cfg;
    cfg.ems.maker_quote_timeout_ms = maker_exit_timeout_ms;
    cfg.ems.maker_exit_enabled = strat_cfg.maker_exit_enabled;
    cfg.risk.venue_capabilities = strat_cfg.venue_capabilities;
    cfg.ems.venue_capabilities = strat_cfg.venue_capabilities;

    let mut engine = TradingEngine::recover(
        cfg,
        Storage::open_in_memory()?,
        Box::new(FundingArbStrategy::new(strat_cfg.clone())),
        start_ms,
    )?;
    for gw in [
        bulk.clone() as Arc<dyn crate::model::VenueGateway>,
        lighter.clone(),
        entropy.clone(),
        ondo.clone(),
    ] {
        engine.register_gateway(gw)?;
    }

    let mut report = LegacyVsCoreDiffReport::default();
    let mut prev_core_closes: usize = 0;

    for (idx, ev) in events.iter().enumerate() {
        report.events_replayed += 1;
        match ev {
            CoreEvent::Book(b) => {
                legacy.on_book(b.clone());
                let sim_ex = match b.venue {
                    Venue::Bulk => Some(&bulk),
                    Venue::Lighter => Some(&lighter),
                    Venue::EntropyHl => Some(&entropy),
                    Venue::Ondo => Some(&ondo),
                    _ => None,
                };
                if let (Some(ex), Some(bid), Some(ask)) = (sim_ex, b.best_bid(), b.best_ask()) {
                    ex.set_book(&b.symbol, bid, ask, Qty::from_int(500).unwrap());
                }
                engine.on_event(ev.clone())?;
            }
            CoreEvent::Funding(f) => {
                legacy.on_funding(f.clone());
                engine.on_event(ev.clone())?;
            }
            CoreEvent::FundingSettlement(fs) => {
                let core_before = engine.ledger.funding_settlement_count();
                engine.on_event(ev.clone())?;
                let core_after = engine.ledger.funding_settlement_count();
                let core_applied = core_after > core_before;
                if core_applied {
                    report.core_funding_events_applied += 1;
                }
                // Legacy applied funding directly when pair existed without voucher/allocation history
                let pid = format!("{}:", fs.symbol);
                let legacy_has_pair = legacy
                    .open_pairs
                    .iter()
                    .any(|(k, p)| k.starts_with(&pid) && !p.closed);
                if legacy_has_pair {
                    legacy.funding_applied_count += 1;
                    legacy.funding_total_usd += fs.amount_usd.to_f64();
                    report.legacy_funding_events_applied += 1;
                } else if core_applied {
                    report.diffs.push(ReplayDiffEntry {
                        step_index: idx,
                        ts_ms: fs.settle_ts_ms,
                        symbol: fs.symbol.clone(),
                        category: DiffCategory::FundingTiming,
                        legacy_decision: "skipped_or_unattributed_no_open_legacy_pair".into(),
                        core_decision: format!(
                            "persisted_voucher_and_reconstructed_at_settle_ts={}",
                            fs.settle_ts_ms
                        ),
                        explanation: "New core persists raw exchange funding voucher and reconstructs historical leg exposure strictly at settle_ts_ms (supporting late-fill reallocation), whereas legacy only credited currently-open PairPositions.".into(),
                    });
                }
            }
            CoreEvent::TimerTick { now_ms } => {
                let now_ms = *now_ms;
                // Legacy paper hourly-bucket funding trigger check (compare timing vs voucher-based core!)
                let hour_bucket = now_ms.div_euclid(3_600_000);
                if let Some(prev_h) = legacy.last_paper_funding_hour {
                    if hour_bucket > prev_h
                        && legacy.open_pairs.values().any(|p| !p.closed)
                    {
                        let sym = legacy
                            .open_pairs
                            .values()
                            .find(|p| !p.closed)
                            .map(|p| p.symbol.clone())
                            .unwrap_or_default();
                        report.legacy_funding_events_applied += 1;
                        report.diffs.push(ReplayDiffEntry {
                            step_index: idx,
                            ts_ms: now_ms,
                            symbol: sym,
                            category: DiffCategory::FundingTiming,
                            legacy_decision: format!("synthetic_hourly_bucket_funding(hour={hour_bucket})"),
                            core_decision: "await_authoritative_exchange_funding_voucher".into(),
                            explanation: "Legacy paper engine synthesized funding on UTC hour boundary rollover (now_ms / 3_600_000); new core separates display-only predicted funding from authoritative settled FundingSettlement vouchers.".into(),
                        });
                    }
                }
                legacy.last_paper_funding_hour = Some(hour_bucket);

                // Run legacy exit & candidate evaluation
                let mut legacy_opened: Option<LegacyCandidateEval> = None;
                let mut legacy_closed_this_tick: Vec<(String, String)> = Vec::new();

                let open_keys: Vec<String> = legacy
                    .open_pairs
                    .iter()
                    .filter(|(_, p)| !p.closed)
                    .map(|(k, _)| k.clone())
                    .collect();
                for pid in open_keys {
                    let p = legacy.open_pairs[&pid].clone();
                    if let Some(started) = p.maker_close_started_ms {
                        if now_ms.saturating_sub(started) >= maker_exit_timeout_ms {
                            legacy.open_pairs.get_mut(&pid).unwrap().closed = true;
                            report.legacy_close_count += 1;
                            legacy_closed_this_tick.push((
                                p.symbol.clone(),
                                "legacy_maker_exit_timeout_escalated_to_ioc".into(),
                            ));
                            continue;
                        }
                    }
                    if let (Some(lf), Some(sf)) = (
                        legacy.funding.get(&(p.long_v, p.symbol.clone())),
                        legacy.funding.get(&(p.short_v, p.symbol.clone())),
                    ) {
                        let spread_apr_x100 =
                            ((sf.rate_1h - lf.rate_1h).to_f64() * HOURS_PER_YEAR * 100.0 * 100.0)
                                as i64;
                        if spread_apr_x100 < strat_cfg.exit_min_apr_pct_x100 {
                            let c = legacy.low_carry_ticks.entry(pid.clone()).or_insert(0);
                            *c += 1;
                            if *c >= strat_cfg.exit_confirm_ticks {
                                if strat_cfg.maker_exit_enabled {
                                    legacy
                                        .open_pairs
                                        .get_mut(&pid)
                                        .unwrap()
                                        .maker_close_started_ms
                                        .get_or_insert(now_ms);
                                } else {
                                    legacy.open_pairs.get_mut(&pid).unwrap().closed = true;
                                    report.legacy_close_count += 1;
                                    legacy_closed_this_tick.push((
                                        p.symbol.clone(),
                                        "legacy_immediate_ioc_close".into(),
                                    ));
                                }
                            }
                        } else {
                            legacy.low_carry_ticks.remove(&pid);
                        }
                    }
                }

                if let Some(cand) = legacy.eval_best_candidate(now_ms) {
                    let pid = format!("{}:{}:{}", cand.symbol, cand.long_venue, cand.short_venue);
                    legacy.open_pairs.insert(
                        pid,
                        LegacyPairState {
                            symbol: cand.symbol.clone(),
                            long_v: cand.long_venue,
                            short_v: cand.short_venue,
                            maker_close_started_ms: None,
                            closed: false,
                        },
                    );
                    report.legacy_open_count += 1;
                    legacy_opened = Some(cand);
                }

                // Run new trading-core tick
                engine.on_tick(now_ms)?;

                let new_core_opens: Vec<_> = engine
                    .oms
                    .positions()
                    .values()
                    .filter(|p| p.opened_ms == now_ms)
                    .cloned()
                    .collect();
                let core_closes_now = engine
                    .oms
                    .positions()
                    .values()
                    .filter(|p| p.is_confirmed_flat() && p.closed_ms.is_some())
                    .count();

                if !new_core_opens.is_empty() {
                    report.core_open_count += new_core_opens.len();
                }
                if core_closes_now > prev_core_closes {
                    report.core_close_count += core_closes_now - prev_core_closes;
                }

                // Compare candidate filter & order sizing!
                match (&legacy_opened, new_core_opens.first()) {
                    (Some(lc), None) => {
                        let mut reasons = Vec::new();
                        if lc.maker_venue == Venue::Lighter
                            && !strat_cfg
                                .venue_capabilities
                                .allows_passive_maker(Venue::Lighter)
                        {
                            reasons.push("Lighter passive maker disallowed by VenueCapabilityTable");
                        }
                        if strat_cfg.cost_amortization_hours < 168 {
                            reasons.push("24h cost amortization vs legacy 168h (7d) horizon");
                        }
                        if lc.taker_venue == Venue::Lighter
                            && strat_cfg.lighter_taker_latency_cost_bps.raw() > 0
                        {
                            reasons.push("Lighter 300ms taker latency cost bps included");
                        }
                        reasons.push("adverse entry basis / per-leg min_notional / risk gate");
                        report.diffs.push(ReplayDiffEntry {
                            step_index: idx,
                            ts_ms: now_ms,
                            symbol: lc.symbol.clone(),
                            category: DiffCategory::CandidateFilter,
                            legacy_decision: format!(
                                "OPEN {}:{} maker={} net_apr={:.1}% rt_cost={:.1}bps qty={:.4}",
                                lc.long_venue,
                                lc.short_venue,
                                lc.maker_venue,
                                lc.net_apr_pct,
                                lc.rt_cost_bps,
                                lc.order_qty
                            ),
                            core_decision: "FILTERED_OR_REJECTED".into(),
                            explanation: format!(
                                "Legacy accepted candidate while new core filtered it: {}",
                                reasons.join("; ")
                            ),
                        });
                    }
                    (None, Some(cp)) => {
                        report.diffs.push(ReplayDiffEntry {
                            step_index: idx,
                            ts_ms: now_ms,
                            symbol: cp.symbol.clone(),
                            category: DiffCategory::CandidateFilter,
                            legacy_decision: "NO_OPEN".into(),
                            core_decision: format!(
                                "OPEN {} qty={}",
                                cp.pair_id,
                                cp.long_qty.max(cp.short_qty)
                            ),
                            explanation: "New core opened where legacy skipped (e.g. legacy $50 hardcoded notional floor vs per-leg min_notional or distinct amortization horizon).".into(),
                        });
                    }
                    (Some(lc), Some(cp)) => {
                        // Compare maker venue selection!
                        let core_maker = cp.preferred_maker_venue;
                        if core_maker.is_some_and(|cm| cm != lc.maker_venue) {
                            report.diffs.push(ReplayDiffEntry {
                                step_index: idx,
                                ts_ms: now_ms,
                                symbol: lc.symbol.clone(),
                                category: DiffCategory::CandidateFilter,
                                legacy_decision: format!("maker_venue={}", lc.maker_venue),
                                core_decision: format!("maker_venue={}", core_maker.unwrap()),
                                explanation: "New core enforces VenueCapabilityTable (Playbook §2.1 forbids passive ALO maker on Lighter 300ms accounts), overriding legacy pure-fee maker choice.".into(),
                            });
                        }
                        // Compare order quantity!
                        let core_qty = engine
                            .oms
                            .orders()
                            .values()
                            .filter(|o| o.pair_id == cp.pair_id && o.created_ms == now_ms)
                            .map(|o| o.qty.to_f64())
                            .next()
                            .unwrap_or(cp.long_qty.max(cp.short_qty).to_f64());
                        if (lc.order_qty - core_qty).abs() > 1e-6 {
                            report.diffs.push(ReplayDiffEntry {
                                step_index: idx,
                                ts_ms: now_ms,
                                symbol: lc.symbol.clone(),
                                category: DiffCategory::OrderSizing,
                                legacy_decision: format!("qty={:.6}", lc.order_qty),
                                core_decision: format!("qty={:.6}", core_qty),
                                explanation: "New core uses exact 1e8 integer common_step_lcm & maker/taker order-price quantization rather than legacy f64 max(step) floor on average mid.".into(),
                            });
                        }
                    }
                    (None, None) => {}
                }

                // Compare close behavior (e.g., legacy maker exit timeout IOC vs new core passive queue retention!)
                for (sym, leg_close_reason) in legacy_closed_this_tick {
                    if core_closes_now == prev_core_closes {
                        report.diffs.push(ReplayDiffEntry {
                            step_index: idx,
                            ts_ms: now_ms,
                            symbol: sym,
                            category: DiffCategory::OpenClose,
                            legacy_decision: leg_close_reason,
                            core_decision: "passive_close_maker_kept_queued_until_settlement_reversal".into(),
                            explanation: "Legacy escalated CloseMaker to aggressive dual-IOC after maker_quote_timeout_ms; new core (aligned with origin/main 0adce7f) keeps passive CloseMaker queued unless carry turns negative inside the final 3-minute settlement window.".into(),
                        });
                    }
                }

                prev_core_closes = core_closes_now;
            }
            _ => {
                engine.on_event(ev.clone())?;
            }
        }
    }

    Ok(report)
}

/// Helper to build a minimal deterministic `BookSnapshot` for parity & replay tests.
pub fn mk_parity_book(
    venue: Venue,
    symbol: &str,
    bid: f64,
    ask: f64,
    depth_qty: f64,
    ts_ms: i64,
    seq: u64,
) -> BookSnapshot {
    BookSnapshot {
        venue,
        symbol: symbol.to_string(),
        bids: smallvec::smallvec![crate::model::BookLevel {
            price: Price::from_f64_lossy(bid).unwrap(),
            qty: Qty::from_f64_lossy(depth_qty).unwrap(),
        }],
        asks: smallvec::smallvec![crate::model::BookLevel {
            price: Price::from_f64_lossy(ask).unwrap(),
            qty: Qty::from_f64_lossy(depth_qty).unwrap(),
        }],
        recv_ms: ts_ms,
        seq,
    }
}

/// Helper to build a minimal deterministic `FundingSnapshot` for parity & replay tests.
#[allow(clippy::too_many_arguments)]
pub fn mk_parity_funding(
    venue: Venue,
    symbol: &str,
    rate_1h: f64,
    mark: f64,
    step_size: f64,
    min_notional: f64,
    ts_ms: i64,
    seq: u64,
) -> FundingSnapshot {
    FundingSnapshot {
        venue,
        symbol: symbol.to_string(),
        category: AssetCategory::Crypto,
        rate_1h: crate::fixed::Rate::from_f64_lossy(rate_1h).unwrap(),
        mark_px: Price::from_f64_lossy(mark).unwrap(),
        index_px: Price::from_f64_lossy(mark).unwrap(),
        tick_size: Price::from_f64_lossy(0.01).unwrap(),
        step_size: Qty::from_f64_lossy(step_size).unwrap(),
        min_qty: Qty::from_f64_lossy(step_size).unwrap(),
        min_notional: Usd::from_f64_lossy(min_notional).unwrap(),
        recv_ms: ts_ms,
        seq,
    }
}

/// Suppress unused imports if only `StrategyIntent` is referenced externally.
#[allow(dead_code)]
fn _intent_type_marker(_: &StrategyIntent) {}
