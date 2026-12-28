//! Independent Risk Management module: Risk Veto, Margin Guard, Same-Basis Stop-Loss Latch,
//! and Known-Leg / Missing-Valuation Risk Disposal.

use crate::fixed::Usd;
use crate::market::MarketState;
use crate::model::{Side, StrategyIntent, Venue};
use crate::oms::{PairPosition, PairState, SingleWriterOms};
use crate::storage::PersistedStopLoss;
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;

const ONE_HOUR_MS: i64 = 3_600_000;
const ONE_DAY_MS: i64 = 86_400_000;

/// O(1) amortized sliding-window maximum tracker.
#[derive(Debug, Clone, Default)]
struct RollingMaxDeque {
    window_ms: i64,
    deque: VecDeque<(i64, i128)>,
}

impl RollingMaxDeque {
    fn new(window_ms: i64) -> Self {
        Self {
            window_ms,
            deque: VecDeque::with_capacity(64),
        }
    }

    #[inline]
    fn push(&mut self, ts_ms: i64, val: i128) {
        let cutoff = ts_ms.saturating_sub(self.window_ms);
        while let Some(&(front_ts, _)) = self.deque.front() {
            if front_ts < cutoff {
                self.deque.pop_front();
            } else {
                break;
            }
        }
        while let Some(&(_, back_val)) = self.deque.back() {
            if back_val <= val {
                self.deque.pop_back();
            } else {
                break;
            }
        }
        self.deque.push_back((ts_ms, val));
    }

    #[inline]
    fn drawdown(&mut self, now_ms: i64, current: Usd) -> Usd {
        let cutoff = now_ms.saturating_sub(self.window_ms);
        while let Some(&(front_ts, _)) = self.deque.front() {
            if front_ts < cutoff {
                self.deque.pop_front();
            } else {
                break;
            }
        }
        let peak = self.deque.front().map(|&(_, v)| v.max(0)).unwrap_or(0);
        if peak > current.raw() {
            Usd::from_raw(peak - current.raw())
        } else {
            Usd::ZERO
        }
    }
}

#[derive(Debug, Clone)]
pub struct RiskConfig {
    pub max_pair_notional: Usd,
    pub max_venue_notional: Usd,
    pub max_gross_notional: Usd,
    pub max_concurrent_pairs: usize,
    pub max_unhedged_usd: Usd,
    pub hourly_stop_loss_usd: Usd,
    pub daily_stop_loss_usd: Usd,
    /// Independent known-leg loss threshold under missing valuation: triggers protective `ClosePair`
    /// on the pair without fabricating the missing leg's price.
    pub max_known_leg_loss_usd: Usd,
    /// Maximum duration a non-flat pair may remain missing valuation before protective `ClosePair`.
    pub missing_valuation_timeout_ms: i64,
    pub l1_min_free_margin_bps: i64,
    pub l2_equity_ratio_bps: i64,
    pub l3_equity_ratio_bps: i64,
}

impl Default for RiskConfig {
    fn default() -> Self {
        Self {
            max_pair_notional: Usd::from_dollars(2_000),
            max_venue_notional: Usd::from_dollars(4_000),
            max_gross_notional: Usd::from_dollars(8_000),
            max_concurrent_pairs: 4,
            max_unhedged_usd: Usd::from_dollars(500),
            hourly_stop_loss_usd: Usd::from_dollars(150),
            daily_stop_loss_usd: Usd::from_dollars(350),
            max_known_leg_loss_usd: Usd::from_dollars(150),
            missing_valuation_timeout_ms: 30_000,
            l1_min_free_margin_bps: 3_500,
            l2_equity_ratio_bps: 5_600,
            l3_equity_ratio_bps: 4_000,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MarginGuardLevel {
    Normal,
    L1RestrictOpen,
    L2Deleverage,
    L3EmergencyHalt,
}

#[derive(Debug, Clone)]
pub struct VenueMarginState {
    pub baseline_equity: Usd,
    pub equity: Usd,
    pub available_margin: Usd,
    pub level: MarginGuardLevel,
    pub updated_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RiskDecision {
    Allow,
    Veto(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RiskAction {
    CancelRiskOrders {
        venue: Option<Venue>,
        symbol: Option<String>,
        reason: String,
    },
    ClosePair {
        pair_id: String,
        urgent_ioc: bool,
        reason: String,
    },
    StopLossTripped {
        reason: String,
    },
}

/// Result of marking open positions without ever fabricating missing prices.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValuationSnapshot {
    /// Unrealized PnL summed strictly over pairs where ALL non-zero legs have real prices.
    pub fully_valued_unrealized_pnl: Usd,
    /// True ONLY when every single non-flat pair has complete, fresh, non-quarantined prices.
    pub all_positions_valued: bool,
    /// Pairs with at least one non-zero leg missing valuation.
    pub missing_valuation_pairs: Vec<String>,
    /// For partially-valued pairs where one leg is priced and showing unrealized loss (`< 0`),
    /// records `(pair_id, known_leg_unrealized_pnl)` for independent single-leg risk disposal.
    pub partial_known_leg_losses: Vec<(String, Usd)>,
}

/// Independent Risk Manager with O(1) amortized rolling peak tracking.
#[derive(Debug, Clone)]
pub struct RiskManager {
    pub cfg: RiskConfig,
    stop_loss: PersistedStopLoss,
    realized_1h: RollingMaxDeque,
    realized_24h: RollingMaxDeque,
    mtm_1h: RollingMaxDeque,
    mtm_24h: RollingMaxDeque,
    partial_floor_1h: RollingMaxDeque,
    partial_floor_24h: RollingMaxDeque,
    venue_margins: [Option<VenueMarginState>; 6],
    margin_baseline_dirty: bool,
    missing_valuation_since_ms: FxHashMap<String, i64>,
}

impl RiskManager {
    pub fn new(cfg: RiskConfig, recovered_stop_loss: Option<PersistedStopLoss>) -> Self {
        let stop_loss = recovered_stop_loss.unwrap_or_default();
        let mut realized_1h = RollingMaxDeque::new(ONE_HOUR_MS);
        let mut realized_24h = RollingMaxDeque::new(ONE_DAY_MS);
        let mut mtm_1h = RollingMaxDeque::new(ONE_HOUR_MS);
        let mut mtm_24h = RollingMaxDeque::new(ONE_DAY_MS);
        let mut partial_floor_1h = RollingMaxDeque::new(ONE_HOUR_MS);
        let mut partial_floor_24h = RollingMaxDeque::new(ONE_DAY_MS);

        for &(ts, v) in &stop_loss.realized_samples {
            realized_1h.push(ts, v);
            realized_24h.push(ts, v);
        }
        for &(ts, v) in &stop_loss.mtm_samples {
            mtm_1h.push(ts, v);
            mtm_24h.push(ts, v);
        }
        let floor_src = if !stop_loss.partial_floor_samples.is_empty() {
            &stop_loss.partial_floor_samples
        } else {
            &stop_loss.realized_samples
        };
        for &(ts, v) in floor_src {
            partial_floor_1h.push(ts, v);
            partial_floor_24h.push(ts, v);
        }

        Self {
            cfg,
            stop_loss,
            realized_1h,
            realized_24h,
            mtm_1h,
            mtm_24h,
            partial_floor_1h,
            partial_floor_24h,
            venue_margins: std::array::from_fn(|_| None),
            margin_baseline_dirty: false,
            missing_valuation_since_ms: FxHashMap::default(),
        }
    }

    #[inline]
    pub fn is_halted(&self) -> bool {
        self.stop_loss.latched
    }

    #[inline]
    pub fn latch_reason(&self) -> Option<&str> {
        self.stop_loss.latch_reason.as_deref()
    }

    #[inline]
    pub fn stop_loss_state(&self) -> &PersistedStopLoss {
        &self.stop_loss
    }

    pub fn update_venue_margin(
        &mut self,
        venue: Venue,
        equity: Usd,
        available_margin: Usd,
        now_ms: i64,
    ) -> MarginGuardLevel {
        let vi = venue.idx();
        let persisted_base = self.stop_loss.venue_baseline_equities[vi].map(Usd::from_raw);
        let prev_base = self.venue_margins[vi]
            .as_ref()
            .map(|m| m.baseline_equity)
            .or(persisted_base);
        let baseline = prev_base.map(|b| b.max(equity)).unwrap_or(equity);
        if self.stop_loss.venue_baseline_equities[vi] != Some(baseline.raw()) {
            self.stop_loss.venue_baseline_equities[vi] = Some(baseline.raw());
            self.margin_baseline_dirty = true;
        }

        let eq_ratio_bps = if baseline.is_positive() {
            (equity.raw().saturating_mul(10_000) / baseline.raw()) as i64
        } else {
            10_000
        };
        let free_ratio_bps = if equity.is_positive() {
            (available_margin.raw().saturating_mul(10_000) / equity.raw()) as i64
        } else {
            0
        };

        let level = if eq_ratio_bps < self.cfg.l3_equity_ratio_bps {
            MarginGuardLevel::L3EmergencyHalt
        } else if eq_ratio_bps < self.cfg.l2_equity_ratio_bps {
            MarginGuardLevel::L2Deleverage
        } else if free_ratio_bps < self.cfg.l1_min_free_margin_bps {
            MarginGuardLevel::L1RestrictOpen
        } else {
            MarginGuardLevel::Normal
        };

        self.venue_margins[vi] = Some(VenueMarginState {
            baseline_equity: baseline,
            equity,
            available_margin,
            level,
            updated_ms: now_ms,
        });
        level
    }

    /// Value all open positions strictly from fresh, non-quarantined quotes. NEVER fabricates prices!
    pub fn evaluate_valuations(
        positions: &FxHashMap<String, PairPosition>,
        market: &MarketState,
        now_ms: i64,
    ) -> ValuationSnapshot {
        let mut fully_valued_unrealized_pnl = Usd::ZERO;
        let mut missing_valuation_pairs = Vec::new();
        let mut partial_known_leg_losses = Vec::new();

        for pos in positions.values() {
            if pos.is_confirmed_flat() {
                continue;
            }
            let mut pair_unrealized = Usd::ZERO;
            let mut complete = true;
            let mut any_priced = false;

            if pos.long_qty.is_positive() {
                match market.valuation_price(pos.long_venue, &pos.symbol, now_ms) {
                    Some(px) => {
                        pair_unrealized += px.mul_qty(pos.long_qty) - pos.long_notional;
                        any_priced = true;
                    }
                    None => complete = false,
                }
            }
            if pos.short_qty.is_positive() {
                match market.valuation_price(pos.short_venue, &pos.symbol, now_ms) {
                    Some(px) => {
                        pair_unrealized += pos.short_notional - px.mul_qty(pos.short_qty);
                        any_priced = true;
                    }
                    None => complete = false,
                }
            }

            if complete {
                fully_valued_unrealized_pnl += pair_unrealized;
            } else {
                missing_valuation_pairs.push(pos.pair_id.clone());
                if any_priced && pair_unrealized.is_negative() {
                    partial_known_leg_losses.push((pos.pair_id.clone(), pair_unrealized));
                }
            }
        }

        ValuationSnapshot {
            fully_valued_unrealized_pnl,
            all_positions_valued: missing_valuation_pairs.is_empty(),
            missing_valuation_pairs,
            partial_known_leg_losses,
        }
    }

    #[inline]
    fn has_missing_valuation(
        positions: &FxHashMap<String, PairPosition>,
        market: &MarketState,
        now_ms: i64,
    ) -> bool {
        for pos in positions.values() {
            if pos.is_confirmed_flat() {
                continue;
            }
            if pos.long_qty.is_positive()
                && market
                    .valuation_price(pos.long_venue, &pos.symbol, now_ms)
                    .is_none()
            {
                return true;
            }
            if pos.short_qty.is_positive()
                && market
                    .valuation_price(pos.short_venue, &pos.symbol, now_ms)
                    .is_none()
            {
                return true;
            }
        }
        false
    }

    /// Compute current gross notional + per-venue notional including active in-flight entry orders!
    fn compute_committed_exposures(oms: &SingleWriterOms) -> (usize, Usd, [Usd; 6]) {
        let mut active_pairs = 0usize;
        let mut gross = Usd::ZERO;
        let mut by_venue = [Usd::ZERO; 6];

        for p in oms.positions().values() {
            if p.state == PairState::Flat {
                continue;
            }
            active_pairs += 1;
            gross += p.long_notional + p.short_notional;
            by_venue[p.long_venue.idx()] += p.long_notional;
            by_venue[p.short_venue.idx()] += p.short_notional;
        }

        // Reserve remaining notional of active risk-increasing entry orders so concurrent/inflight
        // resting quotes cannot exceed venue or gross limits!
        for cid in oms.active_order_ids() {
            let Some(ord) = oms.order(cid) else {
                continue;
            };
            if ord.status.is_active() && ord.role.is_risk_increasing() && !ord.reduce_only {
                let rem_notional = ord.price.mul_qty(ord.remaining_qty());
                gross += rem_notional;
                by_venue[ord.venue.idx()] += rem_notional;
                if let Some(p) = oms.position(&ord.pair_id) {
                    let other = if p.long_venue == ord.venue {
                        p.short_venue
                    } else {
                        p.long_venue
                    };
                    let reserved = ord
                        .price
                        .max(p.pending_hedge_limit_px.unwrap_or(ord.price))
                        .mul_qty(ord.remaining_qty());
                    by_venue[other.idx()] += reserved;
                    gross += reserved;
                }
            }
        }

        (active_pairs, gross, by_venue)
    }

    /// Evaluate a strategy intent against independent hard risk limits.
    pub fn check_intent(
        &self,
        intent: &StrategyIntent,
        oms: &SingleWriterOms,
        market: &MarketState,
        now_ms: i64,
    ) -> RiskDecision {
        if intent.is_risk_reducing() {
            return RiskDecision::Allow;
        }

        if self.stop_loss.latched {
            return RiskDecision::Veto(format!(
                "stop_loss_latched:{}",
                self.stop_loss.latch_reason.as_deref().unwrap_or("unknown")
            ));
        }

        if oms.has_reconcile_locks() {
            return RiskDecision::Veto("unreconciled_locks_active".into());
        }

        if Self::has_missing_valuation(oms.positions(), market, now_ms) {
            return RiskDecision::Veto("missing_valuation_on_open_positions".into());
        }

        match intent {
            StrategyIntent::OpenPair {
                pair_id,
                symbol,
                long_venue,
                short_venue,
                maker_venue,
                maker_side,
                taker_venue,
                taker_side,
                target_notional,
                qty,
                maker_limit_px,
                taker_limit_px,
                ..
            } => {
                // Structural & identity invariants (P0-4)
                if long_venue == short_venue {
                    return RiskDecision::Veto("invalid_same_long_short_venue".into());
                }
                if !qty.is_positive()
                    || !maker_limit_px.is_positive()
                    || !taker_limit_px.is_positive()
                {
                    return RiskDecision::Veto("invalid_zero_qty_or_price".into());
                }
                let legs_valid = (*maker_venue == *long_venue
                    && *taker_venue == *short_venue
                    && *maker_side == Side::Buy
                    && *taker_side == Side::Sell)
                    || (*maker_venue == *short_venue
                        && *taker_venue == *long_venue
                        && *maker_side == Side::Sell
                        && *taker_side == Side::Buy);
                if !legs_valid {
                    return RiskDecision::Veto("invalid_maker_taker_venue_side_mapping".into());
                }

                let b_long = match market.check_book_usable(*long_venue, symbol, now_ms) {
                    Ok(b) => b,
                    Err(r) => {
                        return RiskDecision::Veto(format!(
                            "long_book_unavailable_{long_venue}:{r:?}"
                        ))
                    }
                };
                let b_short = match market.check_book_usable(*short_venue, symbol, now_ms) {
                    Ok(b) => b,
                    Err(r) => {
                        return RiskDecision::Veto(format!(
                            "short_book_unavailable_{short_venue}:{r:?}"
                        ))
                    }
                };
                for v in [*long_venue, *short_venue] {
                    if let Some(ref m) = self.venue_margins[v.idx()] {
                        if m.level != MarginGuardLevel::Normal {
                            return RiskDecision::Veto(format!(
                                "venue_margin_guard_{:?}_{v}",
                                m.level
                            ));
                        }
                    }
                }
                if let Some(existing) = oms.position(pair_id) {
                    if existing.close_intent_active || existing.state != PairState::Flat {
                        return RiskDecision::Veto(format!(
                            "pair_already_active_or_closing:{pair_id}"
                        ));
                    }
                }

                // Independently compute conservative leg notional from live book & limit price!
                let live_long_px = b_long.mid().unwrap_or(*maker_limit_px);
                let live_short_px = b_short.mid().unwrap_or(*taker_limit_px);
                let computed_leg_notional = live_long_px
                    .mul_qty(*qty)
                    .max(live_short_px.mul_qty(*qty))
                    .max(maker_limit_px.mul_qty(*qty))
                    .max(taker_limit_px.mul_qty(*qty));
                let effective_notional = (*target_notional).max(computed_leg_notional);

                if effective_notional > self.cfg.max_pair_notional {
                    return RiskDecision::Veto("exceeds_max_pair_notional".into());
                }
                if computed_leg_notional > self.cfg.max_unhedged_usd {
                    return RiskDecision::Veto("exceeds_max_unhedged_usd".into());
                }

                let (active_pairs, gross, by_venue) = Self::compute_committed_exposures(oms);
                if active_pairs >= self.cfg.max_concurrent_pairs {
                    return RiskDecision::Veto("max_concurrent_pairs_reached".into());
                }
                if gross + (effective_notional + effective_notional) > self.cfg.max_gross_notional {
                    return RiskDecision::Veto("exceeds_max_gross_notional".into());
                }
                if by_venue[long_venue.idx()] + effective_notional > self.cfg.max_venue_notional {
                    return RiskDecision::Veto(format!("exceeds_max_venue_notional_{long_venue}"));
                }
                if by_venue[short_venue.idx()] + effective_notional > self.cfg.max_venue_notional {
                    return RiskDecision::Veto(format!("exceeds_max_venue_notional_{short_venue}"));
                }
                RiskDecision::Allow
            }
            StrategyIntent::ScaleIn {
                pair_id,
                venue,
                symbol,
                side,
                qty,
                limit_px,
                ..
            } => {
                if !qty.is_positive() || !limit_px.is_positive() {
                    return RiskDecision::Veto("scale_invalid_qty_or_price".into());
                }
                let Some(pos) = oms.position(pair_id) else {
                    return RiskDecision::Veto("scale_pair_not_found".into());
                };
                if pos.reduction_only
                    || pos.close_intent_active
                    || pos.state != PairState::PairedActive
                {
                    return RiskDecision::Veto("scale_pair_not_paired_active".into());
                }
                if symbol != &pos.symbol
                    || !((*venue == pos.long_venue && *side == Side::Buy)
                        || (*venue == pos.short_venue && *side == Side::Sell))
                    || !oms.active_orders_for_pair(pair_id).is_empty()
                {
                    return RiskDecision::Veto("scale_venue_not_in_pair".into());
                }
                // Check BOTH legs usable before scaling in!
                if let Err(r) = market.check_book_usable(pos.long_venue, symbol, now_ms) {
                    return RiskDecision::Veto(format!("scale_long_book_unavailable:{r:?}"));
                }
                if let Err(r) = market.check_book_usable(pos.short_venue, symbol, now_ms) {
                    return RiskDecision::Veto(format!("scale_short_book_unavailable:{r:?}"));
                }
                let live_px = market
                    .valuation_price(*venue, symbol, now_ms)
                    .unwrap_or(*limit_px);
                let mut add_notional = limit_px.mul_qty(*qty).max(live_px.mul_qty(*qty));
                for v in [pos.long_venue, pos.short_venue] {
                    if self.venue_margins[v.idx()]
                        .as_ref()
                        .is_some_and(|m| m.level != MarginGuardLevel::Normal)
                    {
                        return RiskDecision::Veto("scale_margin".into());
                    }
                    if let Some(px) = market.valuation_price(v, symbol, now_ms) {
                        add_notional = add_notional.max(px.mul_qty(*qty));
                    }
                }
                if add_notional > self.cfg.max_unhedged_usd {
                    return RiskDecision::Veto("scale_exceeds_max_unhedged_usd".into());
                }
                if pos.long_notional.max(pos.short_notional) + add_notional
                    > self.cfg.max_pair_notional
                {
                    return RiskDecision::Veto("scale_exceeds_max_pair_notional".into());
                }
                let (_active_pairs, gross, by_venue) = Self::compute_committed_exposures(oms);
                if gross + (add_notional + add_notional) > self.cfg.max_gross_notional {
                    return RiskDecision::Veto("scale_exceeds_max_gross_notional".into());
                }
                if by_venue[pos.long_venue.idx()] + add_notional > self.cfg.max_venue_notional {
                    return RiskDecision::Veto(format!(
                        "scale_exceeds_max_venue_notional_{}",
                        pos.long_venue
                    ));
                }
                if by_venue[pos.short_venue.idx()] + add_notional > self.cfg.max_venue_notional {
                    return RiskDecision::Veto(format!(
                        "scale_exceeds_max_venue_notional_{}",
                        pos.short_venue
                    ));
                }
                RiskDecision::Allow
            }
            _ => RiskDecision::Allow,
        }
    }

    /// Evaluate rolling same-basis stop-loss, known-leg missing-valuation risk disposal,
    /// two-leg feed usability for active entry orders, and reconcile locks.
    pub fn evaluate_tick(
        &mut self,
        realized_net_pnl: Usd,
        oms: &SingleWriterOms,
        market: &MarketState,
        now_ms: i64,
    ) -> (Vec<RiskAction>, bool) {
        let mut actions = Vec::new();
        let mut sl_dirty = self.margin_baseline_dirty;
        self.margin_baseline_dirty = false;

        let val = Self::evaluate_valuations(oms.positions(), market, now_ms);

        // Update missing-valuation timers cleanly (remove pairs that recovered valuation).
        if val.all_positions_valued {
            if !self.missing_valuation_since_ms.is_empty() {
                self.missing_valuation_since_ms.clear();
            }
        } else {
            self.missing_valuation_since_ms
                .retain(|pid, _| val.missing_valuation_pairs.iter().any(|m| m == pid));
            for pid in &val.missing_valuation_pairs {
                self.missing_valuation_since_ms
                    .entry(pid.clone())
                    .or_insert(now_ms);
            }
        }

        // 1. O(1) rolling RealizedOnly peak update + 1-second bucketed persistence!
        self.realized_1h.push(now_ms, realized_net_pnl.raw());
        self.realized_24h.push(now_ms, realized_net_pnl.raw());
        if Self::push_bucketed_sample(
            &mut self.stop_loss.realized_samples,
            now_ms,
            realized_net_pnl,
        ) {
            sl_dirty = true;
        }

        // 2. O(1) RealizedOnly rolling 1h & 24h peak-to-trough drawdown!
        let realized_dd_1h = self.realized_1h.drawdown(now_ms, realized_net_pnl);
        let realized_dd_24h = self.realized_24h.drawdown(now_ms, realized_net_pnl);

        let mut trip_reason: Option<String> = None;
        if realized_dd_1h >= self.cfg.hourly_stop_loss_usd {
            trip_reason = Some(format!(
                "hourly_realized_stop_loss:dd={realized_dd_1h} >= limit={}",
                self.cfg.hourly_stop_loss_usd
            ));
        } else if realized_dd_24h >= self.cfg.daily_stop_loss_usd {
            trip_reason = Some(format!(
                "daily_realized_stop_loss:dd={realized_dd_24h} >= limit={}",
                self.cfg.daily_stop_loss_usd
            ));
        }

        // 3. Same-basis Full MTM peak comparison ONLY when all open positions have real prices!
        // Also maintain `partial_floor` = `min(realized, mtm)` when fully valued (`realized` otherwise),
        // so hedged legs with positive realized PnL + offsetting unrealized loss never falsely inflate
        // partial-valuation drawdown when an unrelated symbol loses its book!
        let combined_valued = realized_net_pnl + val.fully_valued_unrealized_pnl;
        let partial_floor_val = Usd::from_raw(realized_net_pnl.raw().min(combined_valued.raw()));
        self.partial_floor_1h.push(now_ms, partial_floor_val.raw());
        self.partial_floor_24h.push(now_ms, partial_floor_val.raw());
        if Self::push_bucketed_sample(
            &mut self.stop_loss.partial_floor_samples,
            now_ms,
            partial_floor_val,
        ) {
            sl_dirty = true;
        }

        if val.all_positions_valued {
            self.mtm_1h.push(now_ms, combined_valued.raw());
            self.mtm_24h.push(now_ms, combined_valued.raw());
            if Self::push_bucketed_sample(&mut self.stop_loss.mtm_samples, now_ms, combined_valued)
            {
                sl_dirty = true;
            }
            let mtm_dd_1h = self.mtm_1h.drawdown(now_ms, combined_valued);
            let mtm_dd_24h = self.mtm_24h.drawdown(now_ms, combined_valued);

            if trip_reason.is_none() && mtm_dd_1h >= self.cfg.hourly_stop_loss_usd {
                trip_reason = Some(format!(
                    "hourly_mtm_stop_loss:dd={mtm_dd_1h} >= limit={}",
                    self.cfg.hourly_stop_loss_usd
                ));
            } else if trip_reason.is_none() && mtm_dd_24h >= self.cfg.daily_stop_loss_usd {
                trip_reason = Some(format!(
                    "daily_mtm_stop_loss:dd={mtm_dd_24h} >= limit={}",
                    self.cfg.daily_stop_loss_usd
                ));
            }
        } else {
            let conservative_dd_1h = self.partial_floor_1h.drawdown(now_ms, combined_valued);
            let conservative_dd_24h = self.partial_floor_24h.drawdown(now_ms, combined_valued);
            if trip_reason.is_none() && conservative_dd_1h >= self.cfg.hourly_stop_loss_usd {
                trip_reason = Some(format!(
                    "hourly_partial_valued_stop_loss:dd={conservative_dd_1h} >= limit={}",
                    self.cfg.hourly_stop_loss_usd
                ));
            } else if trip_reason.is_none() && conservative_dd_24h >= self.cfg.daily_stop_loss_usd {
                trip_reason = Some(format!(
                    "daily_partial_valued_stop_loss:dd={conservative_dd_24h} >= limit={}",
                    self.cfg.daily_stop_loss_usd
                ));
            }

            actions.push(RiskAction::CancelRiskOrders {
                venue: None,
                symbol: None,
                reason: format!("missing_valuation:{:?}", val.missing_valuation_pairs),
            });

            // CRITICAL P0-6: Independent single-leg risk disposal when a known leg alone breaches
            // `max_known_leg_loss_usd` OR when missing valuation exceeds `missing_valuation_timeout_ms`!
            // Does NOT fabricate missing leg price or falsely trip global StopLoss on profitable pairs!
            for (pid, known_loss) in &val.partial_known_leg_losses {
                if known_loss.abs() >= self.cfg.max_known_leg_loss_usd {
                    if let Some(pos) = oms.position(pid) {
                        if !pos.close_intent_active || !pos.close_urgent_ioc {
                            actions.push(RiskAction::ClosePair {
                                pair_id: pid.clone(),
                                urgent_ioc: true,
                                reason: format!(
                                    "known_leg_loss_under_missing_valuation:loss={known_loss}"
                                ),
                            });
                        }
                    }
                }
            }
            for pid in &val.missing_valuation_pairs {
                if let Some(&since) = self.missing_valuation_since_ms.get(pid) {
                    if now_ms.saturating_sub(since) >= self.cfg.missing_valuation_timeout_ms {
                        if let Some(pos) = oms.position(pid) {
                            if (!pos.close_intent_active || !pos.close_urgent_ioc)
                                && !actions.iter().any(|a| {
                                    matches!(a, RiskAction::ClosePair { pair_id, .. } if pair_id == pid)
                                })
                            {
                                actions.push(RiskAction::ClosePair {
                                    pair_id: pid.clone(),
                                    urgent_ioc: true,
                                    reason: format!(
                                        "missing_valuation_timeout:elapsed_ms={}",
                                        now_ms.saturating_sub(since)
                                    ),
                                });
                            }
                        }
                    }
                }
            }
        }

        // 4. Per-venue L3 emergency halt check
        for (vi, m_opt) in self.venue_margins.iter().enumerate() {
            if let Some(m) = m_opt {
                if m.level == MarginGuardLevel::L3EmergencyHalt && trip_reason.is_none() {
                    trip_reason =
                        Some(format!("venue_margin_l3_emergency_halt:{}", Venue::ALL[vi]));
                }
            }
        }

        // 5. Trip persistent StopLoss latch if breached!
        if let Some(reason) = trip_reason {
            if !self.stop_loss.latched {
                self.stop_loss.latched = true;
                self.stop_loss.latch_reason = Some(reason.clone());
                self.stop_loss.latched_ms = Some(now_ms);
                sl_dirty = true;
                actions.push(RiskAction::StopLossTripped {
                    reason: reason.clone(),
                });
            }
        }

        // 6. If StopLoss latched: cancel ALL non-reduce risk orders and force reduce_only close!
        if self.stop_loss.latched {
            let reason = self
                .stop_loss
                .latch_reason
                .clone()
                .unwrap_or_else(|| "stop_loss_latched".into());
            actions.push(RiskAction::CancelRiskOrders {
                venue: None,
                symbol: None,
                reason: reason.clone(),
            });
            for pos in oms.positions().values() {
                if !pos.is_confirmed_flat() && (!pos.close_intent_active || !pos.close_urgent_ioc) {
                    actions.push(RiskAction::ClosePair {
                        pair_id: pos.pair_id.clone(),
                        urgent_ioc: true,
                        reason: reason.clone(),
                    });
                }
            }
            return (actions, sl_dirty);
        }

        // 7. CRITICAL P0-3: Check BOTH the active risk order's venue AND its pair's hedge venue!
        // If EITHER leg's book is unavailable/disconnected/quarantined, immediately cancel the risk order!
        let mut seen_targets: Vec<(Venue, &str)> = Vec::new();
        for cid in oms.active_order_ids() {
            let Some(ord) = oms.order(cid) else {
                continue;
            };
            if !ord.status.is_active() || ord.reduce_only || !ord.role.is_risk_increasing() {
                continue;
            }
            let own_err = market
                .check_book_usable(ord.venue, &ord.symbol, now_ms)
                .err();
            let pair_other_err = oms.position(&ord.pair_id).and_then(|pos| {
                let other_v = if pos.long_venue == ord.venue {
                    pos.short_venue
                } else {
                    pos.long_venue
                };
                market.check_book_usable(other_v, &ord.symbol, now_ms).err()
            });
            if let Some(unavail) = own_err.or(pair_other_err) {
                let key = (ord.venue, ord.symbol.as_str());
                if !seen_targets.contains(&key) {
                    seen_targets.push(key);
                    actions.push(RiskAction::CancelRiskOrders {
                        venue: Some(ord.venue),
                        symbol: Some(ord.symbol.clone()),
                        reason: format!("pair_leg_book_unavailable:{unavail:?}"),
                    });
                }
            }
        }

        // 8. If OMS has hard reconcile locks, cancel all risk-increasing orders!
        if oms.requires_protective_cancel() {
            actions.push(RiskAction::CancelRiskOrders {
                venue: None,
                symbol: None,
                reason: "reconcile_locks_active".into(),
            });
        }

        (actions, sl_dirty)
    }

    #[inline]
    fn push_bucketed_sample(samples: &mut Vec<(i64, i128)>, now_ms: i64, val: Usd) -> bool {
        let bucket_sec = now_ms / 1_000;
        if let Some((last_ts, last_val)) = samples.last_mut() {
            if *last_ts / 1_000 == bucket_sec {
                if val.raw() > *last_val {
                    *last_val = val.raw();
                    *last_ts = now_ms;
                    return true;
                }
                return false;
            }
        }
        let cutoff = now_ms.saturating_sub(ONE_DAY_MS);
        if let Some(&(first_ts, _)) = samples.first() {
            if first_ts < cutoff {
                samples.retain(|(ts, _)| *ts >= cutoff);
            }
        }
        samples.push((now_ms, val.raw()));
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixed::{Bps, Price, Qty};
    use crate::market::MarketConfig;
    use crate::model::{AssetCategory, BookLevel, BookSnapshot};
    use crate::storage::Storage;
    use smallvec::smallvec;

    fn mk_book(venue: Venue, sym: &str, mid: f64, ts: i64) -> BookSnapshot {
        BookSnapshot {
            venue,
            symbol: sym.into(),
            bids: smallvec![BookLevel {
                price: Price::from_f64_lossy(mid - 0.01).unwrap(),
                qty: Qty::from_int(100).unwrap()
            }],
            asks: smallvec![BookLevel {
                price: Price::from_f64_lossy(mid + 0.01).unwrap(),
                qty: Qty::from_int(100).unwrap()
            }],
            recv_ms: ts,
            seq: 1,
        }
    }

    #[test]
    fn missing_valuation_does_not_fabricate_price_yet_preserves_hard_stop_loss_for_valued_and_realized(
    ) {
        let now_ms = 1_700_000_000_000i64;
        let mut risk = RiskManager::new(RiskConfig::default(), None);

        let mut pair_a = PairPosition::new(
            "pair-mon".into(),
            "MON".into(),
            AssetCategory::Crypto,
            Venue::Bulk,
            Venue::Lighter,
            Usd::from_dollars(500),
            Bps::ZERO,
            now_ms,
        );
        pair_a.long_qty = Qty::from_int(50).unwrap();
        pair_a.long_notional = Usd::from_dollars(500);
        pair_a.state = PairState::PairedActive;

        let mut pair_b = PairPosition::new(
            "pair-sol".into(),
            "SOL".into(),
            AssetCategory::Crypto,
            Venue::Bulk,
            Venue::Lighter,
            Usd::from_dollars(1000),
            Bps::ZERO,
            now_ms,
        );
        pair_b.long_qty = Qty::from_int(10).unwrap();
        pair_b.long_notional = Usd::from_dollars(2_000);
        pair_b.short_qty = Qty::from_int(10).unwrap();
        pair_b.short_notional = Usd::from_dollars(2_000);
        pair_b.state = PairState::PairedActive;

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("risk.db");
        {
            let mut st = Storage::open_file(&db).unwrap();
            let mut b = crate::storage::AtomicWriteBatch::default();
            b.positions.push(&pair_a);
            b.positions.push(&pair_b);
            st.commit_batch(&b).unwrap();
        }
        let oms = SingleWriterOms::recover(Storage::open_file(&db).unwrap(), now_ms).unwrap();

        let mut mkt = MarketState::new(MarketConfig::default());
        mkt.on_book(mk_book(Venue::Bulk, "SOL", 184.0, now_ms));
        mkt.on_book(mk_book(Venue::Lighter, "SOL", 200.0, now_ms));

        let val = RiskManager::evaluate_valuations(oms.positions(), &mkt, now_ms);
        assert!(!val.all_positions_valued);
        assert_eq!(val.missing_valuation_pairs, vec!["pair-mon".to_string()]);
        assert_eq!(val.fully_valued_unrealized_pnl, Usd::from_dollars(-160));

        let (actions, _) = risk.evaluate_tick(Usd::ZERO, &oms, &mkt, now_ms);
        assert!(risk.is_halted());
        assert!(actions
            .iter()
            .any(|a| matches!(a, RiskAction::StopLossTripped { .. })));
        assert!(risk.stop_loss_state().mtm_samples.is_empty());
    }
}
