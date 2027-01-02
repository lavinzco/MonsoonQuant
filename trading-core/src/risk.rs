//! Independent Risk Management module: Risk Veto, Margin Guard, Same-Basis Stop-Loss Latch,
//! and Known-Leg / Missing-Valuation Risk Disposal.

use crate::fixed::{Price, Usd};
use crate::market::MarketState;
use crate::model::{
    AccountKey, CoreError, PairExecutionMode, Side, StrategyIntent, Venue, VenueCapabilityTable,
};
use crate::oms::{PairPosition, PairState, SingleWriterOms};
use crate::storage::{PersistedStopLoss, PersistedValuedSnapshot};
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
        let peak = self.deque.front().map(|&(_, v)| v).unwrap_or(current.raw());
        if peak > current.raw() {
            Usd::from_raw(peak - current.raw())
        } else {
            Usd::ZERO
        }
    }

    /// Exact signed same-valuation-set peak-to-trough drawdown (does NOT clamp negative subset baselines up to 0).
    #[inline]
    fn drawdown_signed(&mut self, now_ms: i64, current: Usd) -> Usd {
        let cutoff = now_ms.saturating_sub(self.window_ms);
        while let Some(&(front_ts, _)) = self.deque.front() {
            if front_ts < cutoff {
                self.deque.pop_front();
            } else {
                break;
            }
        }
        let peak = self.deque.front().map(|&(_, v)| v).unwrap_or(current.raw());
        if peak > current.raw() {
            Usd::from_raw(peak - current.raw())
        } else {
            Usd::ZERO
        }
    }

    #[inline]
    fn clear(&mut self) {
        self.deque.clear();
    }
}

/// Per-account risk limits scoped strictly to `AccountKey = (environment, venue, account_id)`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AccountRiskLimit {
    pub max_account_notional: Usd,
    pub max_concurrent_pairs: Option<usize>,
    /// Optional cap on aggregate absolute net exposure (`sum_symbol |net_signed_notional|`) on this account.
    pub max_account_net_notional: Option<Usd>,
    /// Optional cap on aggregate in-flight risk-increasing order notional on this account.
    pub max_inflight_order_notional: Option<Usd>,
    /// Optional minimum free margin that must remain on this account after reserving incoming order notional.
    pub min_free_margin_after_order: Option<Usd>,
}

impl AccountRiskLimit {
    pub fn new(max_account_notional: Usd, max_concurrent_pairs: Option<usize>) -> Self {
        Self {
            max_account_notional,
            max_concurrent_pairs,
            max_account_net_notional: None,
            max_inflight_order_notional: None,
            min_free_margin_after_order: None,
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
    /// Maximum age (ms) of a venue's margin snapshot before new risk-increasing intents fail closed.
    pub max_margin_age_ms: i64,
    /// Config-driven per-venue account execution capabilities (e.g. Lighter 300ms passive maker restriction).
    pub venue_capabilities: VenueCapabilityTable,
    /// Optional explicit per-account risk limits keyed by `(environment, venue, account_id)`.
    pub account_limits: FxHashMap<AccountKey, AccountRiskLimit>,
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
            max_margin_age_ms: 60_000,
            venue_capabilities: VenueCapabilityTable::default(),
            account_limits: FxHashMap::default(),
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
    /// Sorted `(pair_id, unrealized_pnl)` for every fully-valued non-flat pair (exact valuation set identity).
    pub valued_pair_pnls: Vec<(String, Usd)>,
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
    partial_set_1h: RollingMaxDeque,
    partial_set_24h: RollingMaxDeque,
    venue_margins: [Option<VenueMarginState>; 6],
    account_margins: FxHashMap<AccountKey, VenueMarginState>,
    margin_baseline_dirty: bool,
    missing_valuation_since_ms: FxHashMap<String, i64>,
    last_valued_leg_prices: FxHashMap<(Venue, String), (i64, Price)>,
}

impl RiskManager {
    pub fn new(cfg: RiskConfig, recovered_stop_loss: Option<PersistedStopLoss>) -> Self {
        let stop_loss = recovered_stop_loss.unwrap_or_default();
        let mut realized_1h = RollingMaxDeque::new(ONE_HOUR_MS);
        let mut realized_24h = RollingMaxDeque::new(ONE_DAY_MS);
        let mut mtm_1h = RollingMaxDeque::new(ONE_HOUR_MS);
        let mut mtm_24h = RollingMaxDeque::new(ONE_DAY_MS);
        let mut partial_set_1h = RollingMaxDeque::new(ONE_HOUR_MS);
        let mut partial_set_24h = RollingMaxDeque::new(ONE_DAY_MS);

        for &(ts, v) in &stop_loss.realized_samples {
            realized_1h.push(ts, v);
            realized_24h.push(ts, v);
        }
        for &(ts, v) in &stop_loss.mtm_samples {
            mtm_1h.push(ts, v);
            mtm_24h.push(ts, v);
        }
        for &(ts, v) in &stop_loss.partial_set_samples_1h {
            partial_set_1h.push(ts, v);
        }
        for &(ts, v) in &stop_loss.partial_set_samples_24h {
            partial_set_24h.push(ts, v);
        }

        let mut last_valued_leg_prices = FxHashMap::default();
        if let Some(ref snap) = stop_loss.last_valued_snapshot {
            for (v, sym, ts, px_raw) in &snap.leg_prices {
                if let Some(px) = Price::from_raw(*px_raw).filter(|p| p.is_positive()) {
                    last_valued_leg_prices.insert((*v, sym.clone()), (*ts, px));
                }
            }
        }

        Self {
            cfg,
            stop_loss,
            realized_1h,
            realized_24h,
            mtm_1h,
            mtm_24h,
            partial_set_1h,
            partial_set_24h,
            venue_margins: std::array::from_fn(|_| None),
            account_margins: FxHashMap::default(),
            margin_baseline_dirty: false,
            missing_valuation_since_ms: FxHashMap::default(),
            last_valued_leg_prices,
        }
    }

    /// Seed the starting cumulative PnL of a brand-new engine session (when no prior stop-loss
    /// state was recovered and no open positions exist yet) so losses occurring before the first
    /// `on_tick` (e.g. a `FundingSettlement`) are measured against the session's initial PnL
    /// without ever clamping negative historical PnL up to 0.
    pub fn seed_initial_session_baseline(&mut self, initial_realized: Usd, now_ms: i64) {
        if !self.stop_loss.latched && self.stop_loss.realized_samples.is_empty() {
            Self::push_bucketed_sample(&mut self.stop_loss.realized_samples, now_ms, initial_realized);
            self.realized_1h.push(now_ms, initial_realized.raw());
            self.realized_24h.push(now_ms, initial_realized.raw());
            if self.stop_loss.mtm_samples.is_empty() {
                Self::push_bucketed_sample(&mut self.stop_loss.mtm_samples, now_ms, initial_realized);
                self.mtm_1h.push(now_ms, initial_realized.raw());
                self.mtm_24h.push(now_ms, initial_realized.raw());
            }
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

    #[inline]
    fn classify_margin_level(
        &self,
        baseline: Usd,
        equity: Usd,
        available_margin: Usd,
    ) -> MarginGuardLevel {
        if equity.is_negative() {
            return MarginGuardLevel::L3EmergencyHalt;
        }
        if baseline.is_positive() {
            let eq_ratio_bps = (equity.raw().saturating_mul(10_000) / baseline.raw()) as i64;
            if eq_ratio_bps < self.cfg.l3_equity_ratio_bps {
                return MarginGuardLevel::L3EmergencyHalt;
            }
            if eq_ratio_bps < self.cfg.l2_equity_ratio_bps {
                return MarginGuardLevel::L2Deleverage;
            }
        } else {
            // Unfunded zero-equity venue with no positive baseline: restrict opens without tripping L3
            return MarginGuardLevel::L1RestrictOpen;
        }
        let free_ratio_bps = if equity.is_positive() {
            (available_margin.raw().saturating_mul(10_000) / equity.raw()) as i64
        } else {
            0
        };
        if free_ratio_bps < self.cfg.l1_min_free_margin_bps {
            MarginGuardLevel::L1RestrictOpen
        } else {
            MarginGuardLevel::Normal
        }
    }

    /// Adjust a venue's margin baseline net of an explicit deposit (`delta_usd > 0`) or
    /// withdrawal / inter-venue collateral rebalance (`delta_usd < 0`) so routine collateral
    /// transfers do not falsely escalate L2/L3 margin guards regardless of whether the transfer is
    /// recorded before or after the corresponding account snapshot arrives.
    pub fn record_venue_collateral_transfer(&mut self, venue: Venue, delta_usd: Usd, now_ms: i64) {
        const RECENT_DELTA_MATCH_WINDOW_MS: i64 = 300_000;
        let d = delta_usd.raw();
        if d == 0 {
            return;
        }
        let vi = venue.idx();
        let persisted_base = self.stop_loss.venue_baseline_equities[vi];
        let mut cur_base = self.venue_margins[vi]
            .as_ref()
            .map(|m| m.baseline_equity.raw())
            .or(persisted_base)
            .unwrap_or(0);

        let recent_valid = self.stop_loss.venue_recent_delta_ts_ms[vi] > 0
            && now_ms >= self.stop_loss.venue_recent_delta_ts_ms[vi]
            && now_ms.saturating_sub(self.stop_loss.venue_recent_delta_ts_ms[vi])
                <= RECENT_DELTA_MATCH_WINDOW_MS;
        let recent = if recent_valid {
            self.stop_loss.venue_recent_unmatched_deltas[vi]
        } else {
            self.stop_loss.venue_recent_unmatched_deltas[vi] = 0;
            self.stop_loss.venue_recent_baseline_increases[vi] = 0;
            0
        };

        if d > 0 {
            // Deposit: first match any portion already observed by a recent snapshot rise so the
            // high-water mark is never double-counted; keep the remaining un-landed portion pending.
            let already_observed = if recent > 0 { d.min(recent) } else { 0 };
            if already_observed > 0 {
                self.stop_loss.venue_recent_unmatched_deltas[vi] = recent - already_observed;
                let already_in_base = already_observed
                    .min(self.stop_loss.venue_recent_baseline_increases[vi].max(0));
                self.stop_loss.venue_recent_baseline_increases[vi] =
                    (self.stop_loss.venue_recent_baseline_increases[vi] - already_in_base).max(0);
                // If the account was in drawdown when the deposit landed, lift baseline only by the
                // portion not already absorbed by `baseline.max(equity)`.
                let extra_base = already_observed - already_in_base;
                if extra_base > 0 {
                    cur_base = cur_base.saturating_add(extra_base).max(0);
                    self.stop_loss.venue_baseline_equities[vi] = Some(cur_base);
                }
            }
            let unlanded = d - already_observed;
            if unlanded > 0 {
                self.stop_loss.venue_pending_transfers[vi] =
                    self.stop_loss.venue_pending_transfers[vi].saturating_add(unlanded);
            }
        } else {
            // Withdrawal (`w = -d > 0`): match any drop already observed in a recent snapshot and
            // reduce baseline immediately; keep the remaining un-landed withdrawal pending so
            // pre-withdrawal snapshots cannot ratchet the baseline back up.
            let w = d.saturating_neg();
            let already_observed = if recent < 0 {
                w.min(recent.saturating_neg())
            } else {
                0
            };
            if already_observed > 0 {
                self.stop_loss.venue_recent_unmatched_deltas[vi] = recent + already_observed;
                cur_base = cur_base.saturating_sub(already_observed).max(0);
                self.stop_loss.venue_baseline_equities[vi] = Some(cur_base);
            }
            let unlanded = w - already_observed;
            if unlanded > 0 {
                self.stop_loss.venue_pending_transfers[vi] =
                    self.stop_loss.venue_pending_transfers[vi].saturating_sub(unlanded);
            }
        }

        self.margin_baseline_dirty = true;
        if let Some(mut m) = self.venue_margins[vi].take() {
            m.baseline_equity = Usd::from_raw(cur_base);
            m.level = self.classify_margin_level(m.baseline_equity, m.equity, m.available_margin);
            m.updated_ms = now_ms;
            self.venue_margins[vi] = Some(m);
        }
    }

    /// Explicitly set/reset a venue's persisted margin high-water baseline (operator rebaseline).
    pub fn rebaseline_venue_margin(
        &mut self,
        venue: Venue,
        new_baseline: Usd,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        if new_baseline.is_negative() {
            return Err(CoreError::InvariantViolation(format!(
                "venue {venue} margin baseline cannot be negative ({new_baseline})"
            )));
        }
        let vi = venue.idx();
        self.stop_loss.venue_baseline_equities[vi] = Some(new_baseline.raw());
        self.stop_loss.venue_pending_transfers[vi] = 0;
        self.stop_loss.venue_recent_unmatched_deltas[vi] = 0;
        self.stop_loss.venue_recent_baseline_increases[vi] = 0;
        self.stop_loss.venue_recent_delta_ts_ms[vi] = 0;
        self.margin_baseline_dirty = true;
        if let Some(mut m) = self.venue_margins[vi].take() {
            m.baseline_equity = new_baseline;
            m.level = self.classify_margin_level(new_baseline, m.equity, m.available_margin);
            m.updated_ms = now_ms;
            self.venue_margins[vi] = Some(m);
        }
        Ok(())
    }

    pub fn account_margin(&self, account: &AccountKey) -> Option<&VenueMarginState> {
        self.account_margins.get(account)
    }

    pub fn update_account_margin(
        &mut self,
        account: &AccountKey,
        equity: Usd,
        available_margin: Usd,
        now_ms: i64,
    ) -> MarginGuardLevel {
        let eq = equity.raw();
        let persisted_base = self
            .stop_loss
            .account_baseline_equities
            .iter()
            .find(|(k, _)| k == account)
            .map(|(_, v)| *v);
        let prev_base = self
            .account_margins
            .get(account)
            .map(|m| m.baseline_equity.raw())
            .or(persisted_base)
            .unwrap_or(eq);
        let base = prev_base.max(eq);
        if persisted_base != Some(base) {
            if let Some((_, v)) = self
                .stop_loss
                .account_baseline_equities
                .iter_mut()
                .find(|(k, _)| k == account)
            {
                *v = base;
            } else {
                self.stop_loss
                    .account_baseline_equities
                    .push((account.clone(), base));
            }
            self.margin_baseline_dirty = true;
        }
        let baseline = Usd::from_raw(base);
        let level = self.classify_margin_level(baseline, equity, available_margin);
        self.account_margins.insert(
            account.clone(),
            VenueMarginState {
                baseline_equity: baseline,
                equity,
                available_margin,
                level,
                updated_ms: now_ms,
            },
        );
        // Keep single-account venue margin synchronized when only one account is tracked on `venue`.
        let distinct_for_venue = self
            .account_margins
            .keys()
            .filter(|k| k.venue == account.venue)
            .count();
        if distinct_for_venue <= 1 {
            let _ = self.update_venue_margin(account.venue, equity, available_margin, now_ms);
        }
        level
    }

    pub fn update_venue_margin(
        &mut self,
        venue: Venue,
        equity: Usd,
        available_margin: Usd,
        now_ms: i64,
    ) -> MarginGuardLevel {
        const RECENT_DELTA_MATCH_WINDOW_MS: i64 = 300_000;
        let vi = venue.idx();
        let eq = equity.raw();
        let persisted_base = self.stop_loss.venue_baseline_equities[vi];
        let prev_base_opt = self.venue_margins[vi]
            .as_ref()
            .map(|m| m.baseline_equity.raw())
            .or(persisted_base);
        let prev_eq = self.stop_loss.venue_last_observed_equities[vi];

        let mut base = prev_base_opt.unwrap_or(eq);
        let mut pending = self.stop_loss.venue_pending_transfers[vi];
        let mut unmatched_delta = prev_eq.map(|pe| eq.saturating_sub(pe)).unwrap_or(0);

        if prev_eq.is_some() {
            if pending > 0 && unmatched_delta > 0 {
                // Pending deposit landed in this snapshot: shift baseline up by settled amount.
                let settled = pending.min(unmatched_delta);
                pending -= settled;
                unmatched_delta -= settled;
                base = base.saturating_add(settled).max(0);
            } else if pending < 0 && unmatched_delta < 0 {
                // Pending withdrawal landed in this snapshot: shift baseline down by settled amount.
                let settled = pending.saturating_neg().min(unmatched_delta.saturating_neg());
                pending += settled;
                unmatched_delta += settled;
                base = base.saturating_sub(settled).max(0);
            }
        }

        let base_before_hwm = base;
        base = base.max(eq);
        let hwm_increase = base.saturating_sub(base_before_hwm).max(0);

        if unmatched_delta != 0 {
            let within_window = self.stop_loss.venue_recent_delta_ts_ms[vi] > 0
                && now_ms >= self.stop_loss.venue_recent_delta_ts_ms[vi]
                && now_ms.saturating_sub(self.stop_loss.venue_recent_delta_ts_ms[vi])
                    <= RECENT_DELTA_MATCH_WINDOW_MS;
            if within_window {
                self.stop_loss.venue_recent_unmatched_deltas[vi] = self
                    .stop_loss
                    .venue_recent_unmatched_deltas[vi]
                    .saturating_add(unmatched_delta);
                self.stop_loss.venue_recent_baseline_increases[vi] = self
                    .stop_loss
                    .venue_recent_baseline_increases[vi]
                    .saturating_add(hwm_increase);
            } else {
                self.stop_loss.venue_recent_unmatched_deltas[vi] = unmatched_delta;
                self.stop_loss.venue_recent_baseline_increases[vi] = hwm_increase;
            }
            self.stop_loss.venue_recent_delta_ts_ms[vi] = now_ms;
            self.margin_baseline_dirty = true;
        }

        if self.stop_loss.venue_pending_transfers[vi] != pending {
            self.stop_loss.venue_pending_transfers[vi] = pending;
            self.margin_baseline_dirty = true;
        }
        if self.stop_loss.venue_last_observed_equities[vi] != Some(eq) {
            self.stop_loss.venue_last_observed_equities[vi] = Some(eq);
            self.margin_baseline_dirty = true;
        }
        if self.stop_loss.venue_baseline_equities[vi] != Some(base) {
            self.stop_loss.venue_baseline_equities[vi] = Some(base);
            self.margin_baseline_dirty = true;
        }

        let baseline = Usd::from_raw(base);
        let level = self.classify_margin_level(baseline, equity, available_margin);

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
        let mut valued_pair_pnls = Vec::new();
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
                match market
                    .valuation_price(pos.long_venue, &pos.symbol, now_ms)
                    .filter(|_| pos.long_notional.is_positive())
                {
                    Some(px) => {
                        pair_unrealized += px.mul_qty(pos.long_qty) - pos.long_notional;
                        any_priced = true;
                    }
                    None => complete = false,
                }
            }
            if pos.short_qty.is_positive() {
                match market
                    .valuation_price(pos.short_venue, &pos.symbol, now_ms)
                    .filter(|_| pos.short_notional.is_positive())
                {
                    Some(px) => {
                        pair_unrealized += pos.short_notional - px.mul_qty(pos.short_qty);
                        any_priced = true;
                    }
                    None => complete = false,
                }
            }

            if complete {
                fully_valued_unrealized_pnl += pair_unrealized;
                valued_pair_pnls.push((pos.pair_id.clone(), pair_unrealized));
            } else {
                missing_valuation_pairs.push(pos.pair_id.clone());
                if any_priced && pair_unrealized.is_negative() {
                    partial_known_leg_losses.push((pos.pair_id.clone(), pair_unrealized));
                }
            }
        }
        valued_pair_pnls.sort_by(|a, b| a.0.cmp(&b.0));
        missing_valuation_pairs.sort();

        ValuationSnapshot {
            fully_valued_unrealized_pnl,
            valued_pair_pnls,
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
        scoped_accounts: Option<&[&AccountKey]>,
    ) -> bool {
        for pos in positions.values() {
            if pos.is_confirmed_flat() {
                continue;
            }
            let check_long = scoped_accounts.is_none_or(|accts| {
                let la = pos.long_account_key();
                accts.iter().any(|a| **a == la)
            });
            let check_short = scoped_accounts.is_none_or(|accts| {
                let sa = pos.short_account_key();
                accts.iter().any(|a| **a == sa)
            });
            if check_long
                && pos.long_qty.is_positive()
                && (!pos.long_notional.is_positive()
                    || market
                        .valuation_price(pos.long_venue, &pos.symbol, now_ms)
                        .is_none())
            {
                return true;
            }
            if check_short
                && pos.short_qty.is_positive()
                && (!pos.short_notional.is_positive()
                    || market
                        .valuation_price(pos.short_venue, &pos.symbol, now_ms)
                        .is_none())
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
            // Reserve pending hedge notional on the hedge venue once an entry leg has filled but
            // the opposite hedge leg has not yet executed.
            if p.pending_hedge_qty.is_positive() {
                if let Some(hv) = p.pending_hedge_venue {
                    let pending_notional = if let Some(px) =
                        p.pending_hedge_limit_px.filter(|px| px.is_positive())
                    {
                        px.mul_qty(p.pending_hedge_qty)
                    } else if p.long_qty > p.short_qty && p.long_qty.is_positive() {
                        Usd::from_raw(
                            p.long_notional
                                .raw()
                                .saturating_mul(p.pending_hedge_qty.raw() as i128)
                                / (p.long_qty.raw() as i128),
                        )
                    } else if p.short_qty > p.long_qty && p.short_qty.is_positive() {
                        Usd::from_raw(
                            p.short_notional
                                .raw()
                                .saturating_mul(p.pending_hedge_qty.raw() as i128)
                                / (p.short_qty.raw() as i128),
                        )
                    } else {
                        Usd::ZERO
                    };
                    by_venue[hv.idx()] += pending_notional;
                    gross += pending_notional;
                }
            }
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

    /// Compute current committed gross notional, active pair count, inflight risk-increasing order
    /// notional, and per-(AccountKey, symbol) signed net notional across ALL strategies sharing an account.
    #[allow(clippy::type_complexity)]
    fn compute_committed_account_exposures(
        oms: &SingleWriterOms,
    ) -> (
        FxHashMap<AccountKey, Usd>,
        FxHashMap<AccountKey, usize>,
        FxHashMap<AccountKey, Usd>,
        FxHashMap<(AccountKey, String), Usd>,
    ) {
        let mut by_account: FxHashMap<AccountKey, Usd> = FxHashMap::default();
        let mut pairs_by_account: FxHashMap<AccountKey, usize> = FxHashMap::default();
        let mut inflight_by_account: FxHashMap<AccountKey, Usd> = FxHashMap::default();
        let mut net_by_acct_sym: FxHashMap<(AccountKey, String), Usd> = FxHashMap::default();

        for p in oms.positions().values() {
            if p.state == PairState::Flat {
                continue;
            }
            let long_acct = p.long_account_key();
            let short_acct = p.short_account_key();
            *by_account.entry(long_acct.clone()).or_insert(Usd::ZERO) += p.long_notional;
            *by_account.entry(short_acct.clone()).or_insert(Usd::ZERO) += p.short_notional;
            *net_by_acct_sym
                .entry((long_acct.clone(), p.symbol.clone()))
                .or_insert(Usd::ZERO) += p.long_notional;
            *net_by_acct_sym
                .entry((short_acct.clone(), p.symbol.clone()))
                .or_insert(Usd::ZERO) -= p.short_notional;
            *pairs_by_account.entry(long_acct.clone()).or_insert(0) += 1;
            if short_acct != long_acct {
                *pairs_by_account.entry(short_acct.clone()).or_insert(0) += 1;
            }
            if p.pending_hedge_qty.is_positive() {
                if let Some(hv) = p.pending_hedge_venue {
                    let hedge_acct = if hv == p.long_venue {
                        long_acct.clone()
                    } else {
                        short_acct.clone()
                    };
                    let pending_notional = if let Some(px) =
                        p.pending_hedge_limit_px.filter(|px| px.is_positive())
                    {
                        px.mul_qty(p.pending_hedge_qty)
                    } else if p.long_qty > p.short_qty && p.long_qty.is_positive() {
                        Usd::from_raw(
                            p.long_notional
                                .raw()
                                .saturating_mul(p.pending_hedge_qty.raw() as i128)
                                / (p.long_qty.raw() as i128),
                        )
                    } else if p.short_qty > p.long_qty && p.short_qty.is_positive() {
                        Usd::from_raw(
                            p.short_notional
                                .raw()
                                .saturating_mul(p.pending_hedge_qty.raw() as i128)
                                / (p.short_qty.raw() as i128),
                        )
                    } else {
                        Usd::ZERO
                    };
                    *by_account.entry(hedge_acct.clone()).or_insert(Usd::ZERO) += pending_notional;
                    if let Some(hs) = p.pending_hedge_side {
                        let signed = match hs {
                            Side::Buy => pending_notional,
                            Side::Sell => -pending_notional,
                        };
                        *net_by_acct_sym
                            .entry((hedge_acct, p.symbol.clone()))
                            .or_insert(Usd::ZERO) += signed;
                    }
                }
            }
        }
        for cid in oms.active_order_ids() {
            let Some(ord) = oms.order(cid) else {
                continue;
            };
            if ord.status.is_active() && ord.role.is_risk_increasing() && !ord.reduce_only {
                let ord_acct = ord.account_key();
                let rem_notional = ord.price.mul_qty(ord.remaining_qty());
                *by_account.entry(ord_acct.clone()).or_insert(Usd::ZERO) += rem_notional;
                *inflight_by_account
                    .entry(ord_acct.clone())
                    .or_insert(Usd::ZERO) += rem_notional;
                let signed = match ord.side {
                    Side::Buy => rem_notional,
                    Side::Sell => -rem_notional,
                };
                *net_by_acct_sym
                    .entry((ord_acct, ord.symbol.clone()))
                    .or_insert(Usd::ZERO) += signed;
                if let Some(p) = oms.position(&ord.pair_id) {
                    let other_acct = if p.long_venue == ord.venue {
                        p.short_account_key()
                    } else {
                        p.long_account_key()
                    };
                    let reserved = ord
                        .price
                        .max(p.pending_hedge_limit_px.unwrap_or(ord.price))
                        .mul_qty(ord.remaining_qty());
                    *by_account.entry(other_acct.clone()).or_insert(Usd::ZERO) += reserved;
                    let opp_signed = match ord.side {
                        Side::Buy => -reserved,
                        Side::Sell => reserved,
                    };
                    *net_by_acct_sym
                        .entry((other_acct, p.symbol.clone()))
                        .or_insert(Usd::ZERO) += opp_signed;
                }
            }
        }
        (
            by_account,
            pairs_by_account,
            inflight_by_account,
            net_by_acct_sym,
        )
    }

    fn aggregate_account_abs_net_notional(
        acct: &AccountKey,
        net_by_acct_sym: &FxHashMap<(AccountKey, String), Usd>,
        extra_sym: &str,
        extra_signed: Usd,
    ) -> Usd {
        let mut total = Usd::ZERO;
        let mut saw_extra = false;
        for ((a, sym), &signed) in net_by_acct_sym {
            if a != acct {
                continue;
            }
            if sym == extra_sym {
                total += (signed + extra_signed).abs();
                saw_extra = true;
            } else {
                total += signed.abs();
            }
        }
        if !saw_extra {
            total += extra_signed.abs();
        }
        total
    }

    /// Evaluate a strategy intent against independent hard risk limits, with optional explicit
    /// `(long_account, short_account)` scoping for multi-account isolation.
    pub fn check_intent_for_accounts(
        &self,
        intent: &StrategyIntent,
        long_account: Option<&AccountKey>,
        short_account: Option<&AccountKey>,
        oms: &SingleWriterOms,
        market: &MarketState,
        now_ms: i64,
    ) -> RiskDecision {
        if intent.is_risk_reducing() {
            return RiskDecision::Allow;
        }
        let accounts_to_check: Vec<&AccountKey> = [long_account, short_account]
            .into_iter()
            .flatten()
            .collect();
        for acct in &accounts_to_check {
            if oms.has_reconcile_locks_for_account(acct) {
                return RiskDecision::Veto(format!("account_reconcile_restricted:{acct}"));
            }
            if let Some(m) = self.account_margins.get(*acct) {
                if self.cfg.max_margin_age_ms > 0
                    && (now_ms < m.updated_ms
                        || now_ms.saturating_sub(m.updated_ms) > self.cfg.max_margin_age_ms)
                {
                    return RiskDecision::Veto(format!("account_margin_stale:{acct}"));
                }
                if m.level != MarginGuardLevel::Normal {
                    return RiskDecision::Veto(format!(
                        "account_margin_guard:{:?}:{acct}",
                        m.level
                    ));
                }
            } else if !self.account_margins.is_empty()
                && self
                    .account_margins
                    .keys()
                    .any(|k| k.venue == acct.venue)
            {
                return RiskDecision::Veto(format!("account_margin_missing:{acct}"));
            }
        }

        if let StrategyIntent::OpenPair {
            symbol,
            target_notional,
            qty,
            maker_limit_px,
            taker_limit_px,
            ..
        } = intent
        {
            if !accounts_to_check.is_empty() && !self.cfg.account_limits.is_empty() {
                let (by_account, pairs_by_account, inflight_by_account, net_by_acct_sym) =
                    Self::compute_committed_account_exposures(oms);
                let add_notional = (*target_notional)
                    .max(maker_limit_px.mul_qty(*qty))
                    .max(taker_limit_px.mul_qty(*qty));
                let leg_slots: [(Option<&AccountKey>, Usd); 2] =
                    [(long_account, add_notional), (short_account, -add_notional)];
                for (acct_opt, signed_leg) in leg_slots {
                    let Some(acct) = acct_opt else {
                        continue;
                    };
                    if let Some(lim) = self.cfg.account_limits.get(acct) {
                        let cur = by_account.get(acct).copied().unwrap_or(Usd::ZERO);
                        if lim.max_account_notional.is_positive()
                            && cur + add_notional > lim.max_account_notional
                        {
                            return RiskDecision::Veto(format!(
                                "exceeds_max_account_notional:{acct}"
                            ));
                        }
                        if let Some(max_pairs) = lim.max_concurrent_pairs {
                            let cur_pairs = pairs_by_account.get(acct).copied().unwrap_or(0);
                            if cur_pairs >= max_pairs {
                                return RiskDecision::Veto(format!(
                                    "exceeds_max_account_concurrent_pairs:{acct}"
                                ));
                            }
                        }
                        if let Some(max_inflight) = lim.max_inflight_order_notional {
                            let cur_inflight =
                                inflight_by_account.get(acct).copied().unwrap_or(Usd::ZERO);
                            if cur_inflight + add_notional > max_inflight {
                                return RiskDecision::Veto(format!(
                                    "exceeds_max_account_inflight_notional:{acct}"
                                ));
                            }
                        }
                        if let Some(max_net) = lim.max_account_net_notional {
                            let projected_net = Self::aggregate_account_abs_net_notional(
                                acct,
                                &net_by_acct_sym,
                                symbol,
                                signed_leg,
                            );
                            if projected_net > max_net {
                                return RiskDecision::Veto(format!(
                                    "exceeds_max_account_net_notional:{acct}"
                                ));
                            }
                        }
                        if let Some(min_free) = lim.min_free_margin_after_order {
                            if let Some(m) = self.account_margins.get(acct) {
                                let cur_inflight =
                                    inflight_by_account.get(acct).copied().unwrap_or(Usd::ZERO);
                                let projected_free =
                                    m.available_margin - cur_inflight - add_notional;
                                if projected_free < min_free {
                                    return RiskDecision::Veto(format!(
                                        "insufficient_account_free_margin:{acct}"
                                    ));
                                }
                            }
                        }
                    }
                }
            }
        }

        if let StrategyIntent::ScaleIn {
            symbol,
            venue,
            side,
            qty,
            limit_px,
            ..
        } = intent
        {
            if !accounts_to_check.is_empty() && !self.cfg.account_limits.is_empty() {
                let (by_account, _, inflight_by_account, net_by_acct_sym) =
                    Self::compute_committed_account_exposures(oms);
                let add_notional = limit_px.mul_qty(*qty);
                let maker_signed_add = match side {
                    Side::Buy => add_notional,
                    Side::Sell => -add_notional,
                };
                // R06: Apply `+add_notional` to the long leg account and `-add_notional` to the
                // short leg account (matching `OpenPair` leg_slots!) so the opposite hedge leg
                // net exposure is never inverted/underestimated!
                let mut leg_slots: Vec<(&AccountKey, Usd, bool)> = Vec::new();
                if let Some(la) = long_account {
                    leg_slots.push((la, add_notional, la.venue == *venue));
                }
                if let Some(sa) = short_account {
                    if long_account.is_none_or(|la| la != sa) {
                        leg_slots.push((sa, -add_notional, sa.venue == *venue));
                    }
                }
                if leg_slots.is_empty() {
                    for acct in &accounts_to_check {
                        leg_slots.push((*acct, maker_signed_add, acct.venue == *venue));
                    }
                }
                for (acct, leg_signed_add, is_maker_leg) in leg_slots {
                    if let Some(lim) = self.cfg.account_limits.get(acct) {
                        let cur = by_account.get(acct).copied().unwrap_or(Usd::ZERO);
                        if lim.max_account_notional.is_positive()
                            && cur + add_notional > lim.max_account_notional
                        {
                            return RiskDecision::Veto(format!(
                                "exceeds_max_account_notional:{acct}"
                            ));
                        }
                        if is_maker_leg {
                            if let Some(max_inflight) = lim.max_inflight_order_notional {
                                let cur_inflight =
                                    inflight_by_account.get(acct).copied().unwrap_or(Usd::ZERO);
                                if cur_inflight + add_notional > max_inflight {
                                    return RiskDecision::Veto(format!(
                                        "exceeds_max_account_inflight_notional:{acct}"
                                    ));
                                }
                            }
                        }
                        if let Some(max_net) = lim.max_account_net_notional {
                            let projected_net = Self::aggregate_account_abs_net_notional(
                                acct,
                                &net_by_acct_sym,
                                symbol,
                                leg_signed_add,
                            );
                            if projected_net > max_net {
                                return RiskDecision::Veto(format!(
                                    "exceeds_max_account_net_notional:{acct}"
                                ));
                            }
                        }
                        if let Some(min_free) = lim.min_free_margin_after_order {
                            if let Some(m) = self.account_margins.get(acct) {
                                let cur_inflight =
                                    inflight_by_account.get(acct).copied().unwrap_or(Usd::ZERO);
                                let projected_free =
                                    m.available_margin - cur_inflight - add_notional;
                                if projected_free < min_free {
                                    return RiskDecision::Veto(format!(
                                        "insufficient_account_free_margin:{acct}"
                                    ));
                                }
                            }
                        }
                    }
                }
            }
        }

        // For multi-account venues where the target account itself already passed its explicit
        // `account_margins` and account-scoped reconcile checks above, run the base checks without
        // letting a DIFFERENT account's venue margin or account-scoped reconcile lock block it.
        if !accounts_to_check.is_empty()
            && accounts_to_check
                .iter()
                .all(|a| self.account_margins.contains_key(*a))
        {
            let mut scoped = self.clone();
            for acct in &accounts_to_check {
                if let Some(m) = self.account_margins.get(*acct) {
                    scoped.venue_margins[acct.venue.idx()] = Some(m.clone());
                }
            }
            return scoped.check_intent_inner(
                intent,
                oms,
                market,
                now_ms,
                false,
                Some(&accounts_to_check),
            );
        }

        let scoped = if accounts_to_check.is_empty() {
            None
        } else {
            Some(accounts_to_check.as_slice())
        };
        self.check_intent_inner(intent, oms, market, now_ms, accounts_to_check.is_empty(), scoped)
    }

    /// Evaluate a strategy intent against independent hard risk limits.
    pub fn check_intent(
        &self,
        intent: &StrategyIntent,
        oms: &SingleWriterOms,
        market: &MarketState,
        now_ms: i64,
    ) -> RiskDecision {
        self.check_intent_inner(intent, oms, market, now_ms, true, None)
    }

    fn check_intent_inner(
        &self,
        intent: &StrategyIntent,
        oms: &SingleWriterOms,
        market: &MarketState,
        now_ms: i64,
        check_all_reconcile_locks: bool,
        scoped_accounts: Option<&[&AccountKey]>,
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

        let lock_blocks = if check_all_reconcile_locks {
            match intent {
                StrategyIntent::OpenPair { symbol, .. }
                | StrategyIntent::ScaleIn { symbol, .. } => oms.blocks_entry(symbol),
                _ => oms.has_reconcile_locks(),
            }
        } else {
            match intent {
                StrategyIntent::OpenPair { symbol, .. }
                | StrategyIntent::ScaleIn { symbol, .. } => oms.blocks_global_entry(symbol),
                _ => oms.has_global_reconcile_locks(),
            }
        };
        if lock_blocks {
            return RiskDecision::Veto("unreconciled_locks_active".into());
        }

        if Self::has_missing_valuation(oms.positions(), market, now_ms, scoped_accounts) {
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
                mode,
                target_notional,
                qty,
                maker_limit_px,
                taker_limit_px,
                ..
            } => {
                // Venue/account capability enforcement (e.g. Lighter 300ms passive maker restriction).
                match mode {
                    PairExecutionMode::MakerTaker => {
                        let maker_cap = self.cfg.venue_capabilities.get(*maker_venue);
                        if !maker_cap.allow_passive_maker {
                            return RiskDecision::Veto(format!(
                                "venue_capability_passive_maker_disallowed:{maker_venue}:latency_ms={}",
                                maker_cap.order_latency_ms
                            ));
                        }
                        if !self.cfg.venue_capabilities.allows_taker(*taker_venue) {
                            return RiskDecision::Veto(format!(
                                "venue_capability_taker_disallowed:{taker_venue}"
                            ));
                        }
                    }
                    PairExecutionMode::DualTaker => {
                        if !self.cfg.venue_capabilities.allows_taker(*maker_venue) {
                            return RiskDecision::Veto(format!(
                                "venue_capability_taker_disallowed:{maker_venue}"
                            ));
                        }
                        if !self.cfg.venue_capabilities.allows_taker(*taker_venue) {
                            return RiskDecision::Veto(format!(
                                "venue_capability_taker_disallowed:{taker_venue}"
                            ));
                        }
                    }
                }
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
                    match &self.venue_margins[v.idx()] {
                        None => {
                            return RiskDecision::Veto(format!("venue_margin_missing_{v}"));
                        }
                        Some(m) => {
                            if self.cfg.max_margin_age_ms > 0
                                && (now_ms < m.updated_ms
                                    || now_ms.saturating_sub(m.updated_ms)
                                        > self.cfg.max_margin_age_ms)
                            {
                                return RiskDecision::Veto(format!("venue_margin_stale_{v}"));
                            }
                            if m.level != MarginGuardLevel::Normal {
                                return RiskDecision::Veto(format!(
                                    "venue_margin_guard_{:?}_{v}",
                                    m.level
                                ));
                            }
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
                let cap = self.cfg.venue_capabilities.get(*venue);
                if !cap.allow_passive_maker {
                    return RiskDecision::Veto(format!(
                        "venue_capability_passive_maker_disallowed:{venue}:latency_ms={}",
                        cap.order_latency_ms
                    ));
                }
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
                let hedge_venue = if *venue == pos.long_venue {
                    pos.short_venue
                } else {
                    pos.long_venue
                };
                if !self.cfg.venue_capabilities.allows_taker(hedge_venue) {
                    return RiskDecision::Veto(format!(
                        "venue_capability_taker_disallowed:{hedge_venue}"
                    ));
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
                    match &self.venue_margins[v.idx()] {
                        None => {
                            return RiskDecision::Veto(format!("scale_venue_margin_missing_{v}"));
                        }
                        Some(m) => {
                            if self.cfg.max_margin_age_ms > 0
                                && (now_ms < m.updated_ms
                                    || now_ms.saturating_sub(m.updated_ms)
                                        > self.cfg.max_margin_age_ms)
                            {
                                return RiskDecision::Veto(format!("scale_venue_margin_stale_{v}"));
                            }
                            if m.level != MarginGuardLevel::Normal {
                                return RiskDecision::Veto("scale_margin".into());
                            }
                        }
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
        for pos in oms.positions().values() {
            if pos.is_confirmed_flat() {
                continue;
            }
            for v in [pos.long_venue, pos.short_venue] {
                if let Some(sample) = market.valuation_sample(v, &pos.symbol, now_ms) {
                    self.last_valued_leg_prices
                        .insert((v, pos.symbol.clone()), sample);
                }
            }
        }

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

        // 3. Same-Valuation-Set Stop-Loss comparison:
        //    - When ALL open positions have real prices: track Full MTM rolling peak-to-trough AND
        //      record the per-pair valuation vector so any future leg outage reconstructs the EXACT
        //      same valuation set peak without fabricating drawdown from a missing winning pair!
        //    - When some pair(s) lose valuation: compare `combined_valued` strictly against the peak
        //      of the SAME valued subset `V`, carrying over any pre-outage full-MTM drawdown so
        //      losing a winning pair NEVER causes false stop-loss while real losses on valued pairs
        //      ALWAYS trip hard stop-loss (including across crash/restart!).
        let combined_valued = realized_net_pnl + val.fully_valued_unrealized_pnl;

        if val.all_positions_valued {
            self.mtm_1h.push(now_ms, combined_valued.raw());
            self.mtm_24h.push(now_ms, combined_valued.raw());
            if Self::push_bucketed_sample(&mut self.stop_loss.mtm_samples, now_ms, combined_valued)
            {
                sl_dirty = true;
            }
            let mtm_dd_1h = self.mtm_1h.drawdown(now_ms, combined_valued);
            let mtm_dd_24h = self.mtm_24h.drawdown(now_ms, combined_valued);

            // Clear any prior partial valuation-set state once full valuation is restored.
            if !self.stop_loss.active_partial_set_key.is_empty()
                || !self.stop_loss.partial_set_samples_1h.is_empty()
            {
                self.stop_loss.active_partial_set_key.clear();
                self.stop_loss.partial_set_samples_1h.clear();
                self.stop_loss.partial_set_samples_24h.clear();
                self.partial_set_1h.clear();
                self.partial_set_24h.clear();
                sl_dirty = true;
            }

            let mut leg_prices: Vec<(Venue, String, i64, i64)> = self
                .last_valued_leg_prices
                .iter()
                .map(|((v, sym), (ts, px))| (*v, sym.clone(), *ts, px.raw()))
                .collect();
            leg_prices.sort_by(|a, b| (a.0, a.1.as_str()).cmp(&(b.0, b.1.as_str())));
            let next_snap = PersistedValuedSnapshot {
                ts_ms: now_ms,
                realized_raw: realized_net_pnl.raw(),
                all_mtm_raw: combined_valued.raw(),
                prior_mtm_dd_1h_raw: mtm_dd_1h.raw(),
                prior_mtm_dd_24h_raw: mtm_dd_24h.raw(),
                pair_unrealized: val
                    .valued_pair_pnls
                    .iter()
                    .map(|(pid, u)| (pid.clone(), u.raw()))
                    .collect(),
                leg_prices,
            };
            let should_persist_snap = match &self.stop_loss.last_valued_snapshot {
                None => true,
                Some(prev) => {
                    prev.pair_unrealized != next_snap.pair_unrealized
                        || prev.realized_raw != next_snap.realized_raw
                        || prev.ts_ms / 1_000 != now_ms / 1_000
                }
            };
            if should_persist_snap {
                self.stop_loss.last_valued_snapshot = Some(next_snap);
                sl_dirty = true;
            }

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
            let current_set_key: Vec<String> = val
                .valued_pair_pnls
                .iter()
                .map(|(pid, _)| pid.clone())
                .collect();

            // If we just transitioned into a new partial valuation set (or recovered without one),
            // seed the same-valuation-set peak tracker cleanly from the last wider valued snapshot!
            let set_changed = self.stop_loss.active_partial_set_key != current_set_key
                || self.stop_loss.partial_set_samples_1h.is_empty();
            if set_changed {
                self.partial_set_1h.clear();
                self.partial_set_24h.clear();
                self.stop_loss.partial_set_samples_1h.clear();
                self.stop_loss.partial_set_samples_24h.clear();
                self.stop_loss.active_partial_set_key = current_set_key.clone();

                // Check if any currently missing pair was previously valued in `last_valued_snapshot`.
                let seeded_from_prev =
                    self.stop_loss
                        .last_valued_snapshot
                        .as_ref()
                        .and_then(|prev| {
                            let missing_was_valued = val
                                .missing_valuation_pairs
                                .iter()
                                .any(|mp| prev.pair_unrealized.iter().any(|(pid, _)| pid == mp));
                            if !missing_was_valued {
                                return None;
                            }
                            let mut prev_subset_raw = prev.realized_raw;
                            for pid in &current_set_key {
                                if let Some((_, u_raw)) =
                                    prev.pair_unrealized.iter().find(|(p, _)| p == pid)
                                {
                                    prev_subset_raw = prev_subset_raw.saturating_add(*u_raw);
                                }
                            }
                            // Carry over exact pre-outage drawdown without attributing missing pair's gain as loss!
                            let seed_1h =
                                prev_subset_raw.saturating_add(prev.prior_mtm_dd_1h_raw.max(0));
                            let seed_24h =
                                prev_subset_raw.saturating_add(prev.prior_mtm_dd_24h_raw.max(0));
                            Some((prev.ts_ms, seed_1h, seed_24h))
                        });

                if let Some((seed_ts, seed_1h, seed_24h)) = seeded_from_prev {
                    if now_ms.saturating_sub(seed_ts) <= ONE_HOUR_MS {
                        self.partial_set_1h.push(seed_ts, seed_1h);
                        self.stop_loss
                            .partial_set_samples_1h
                            .push((seed_ts, seed_1h));
                    }
                    if now_ms.saturating_sub(seed_ts) <= ONE_DAY_MS {
                        self.partial_set_24h.push(seed_ts, seed_24h);
                        self.stop_loss
                            .partial_set_samples_24h
                            .push((seed_ts, seed_24h));
                    }
                } else {
                    // Missing pair was NEVER observed as valued -> baseline starts at current realized peak
                    // so real unrealized losses on valued pairs cannot be masked by an unpriced leg!
                    let base_1h = self
                        .realized_1h
                        .deque
                        .front()
                        .map(|&(_, v)| v)
                        .unwrap_or(realized_net_pnl.raw());
                    let base_24h = self
                        .realized_24h
                        .deque
                        .front()
                        .map(|&(_, v)| v)
                        .unwrap_or(realized_net_pnl.raw());
                    self.partial_set_1h.push(now_ms, base_1h);
                    self.partial_set_24h.push(now_ms, base_24h);
                    self.stop_loss
                        .partial_set_samples_1h
                        .push((now_ms, base_1h));
                    self.stop_loss
                        .partial_set_samples_24h
                        .push((now_ms, base_24h));
                }
                sl_dirty = true;
            }

            self.partial_set_1h.push(now_ms, combined_valued.raw());
            self.partial_set_24h.push(now_ms, combined_valued.raw());
            if Self::push_bucketed_sample(
                &mut self.stop_loss.partial_set_samples_1h,
                now_ms,
                combined_valued,
            ) {
                sl_dirty = true;
            }
            if Self::push_bucketed_sample(
                &mut self.stop_loss.partial_set_samples_24h,
                now_ms,
                combined_valued,
            ) {
                sl_dirty = true;
            }

            let same_set_dd_1h = self.partial_set_1h.drawdown_signed(now_ms, combined_valued);
            let same_set_dd_24h = self
                .partial_set_24h
                .drawdown_signed(now_ms, combined_valued);
            if trip_reason.is_none() && same_set_dd_1h >= self.cfg.hourly_stop_loss_usd {
                trip_reason = Some(format!(
                    "hourly_same_valuation_set_stop_loss:dd={same_set_dd_1h} >= limit={}",
                    self.cfg.hourly_stop_loss_usd
                ));
            } else if trip_reason.is_none() && same_set_dd_24h >= self.cfg.daily_stop_loss_usd {
                trip_reason = Some(format!(
                    "daily_same_valuation_set_stop_loss:dd={same_set_dd_24h} >= limit={}",
                    self.cfg.daily_stop_loss_usd
                ));
            }

            actions.push(RiskAction::CancelRiskOrders {
                venue: None,
                symbol: None,
                reason: format!("missing_valuation:{:?}", val.missing_valuation_pairs),
            });

            // CRITICAL P0-6: Independent single-leg risk disposal when a known leg breaches
            // `max_known_leg_loss_usd` OR when missing valuation exceeds `missing_valuation_timeout_ms`!
            // For a hedged two-legged pair whose unpriced leg had a fresh valuation within
            // `missing_valuation_timeout_ms`, account for the unpriced leg's last valued PnL so a
            // one-tick feed blip on the winning leg does NOT directionally liquidate a flat-PnL pair!
            for (pid, known_loss) in &val.partial_known_leg_losses {
                if known_loss.abs() >= self.cfg.max_known_leg_loss_usd {
                    if let Some(pos) = oms.position(pid) {
                        let effective_loss = if pos.long_qty.is_positive()
                            && pos.short_qty.is_positive()
                        {
                            let missing_leg = if market
                                .valuation_price(pos.long_venue, &pos.symbol, now_ms)
                                .is_none()
                            {
                                Some((pos.long_venue, Side::Buy, pos.long_qty, pos.long_notional))
                            } else if market
                                .valuation_price(pos.short_venue, &pos.symbol, now_ms)
                                .is_none()
                            {
                                Some((
                                    pos.short_venue,
                                    Side::Sell,
                                    pos.short_qty,
                                    pos.short_notional,
                                ))
                            } else {
                                None
                            };
                            if let Some((mv, mside, mqty, mnotional)) = missing_leg {
                                if let Some(&(last_ts, last_px)) = self
                                    .last_valued_leg_prices
                                    .get(&(mv, pos.symbol.clone()))
                                {
                                    if now_ms >= last_ts
                                        && now_ms.saturating_sub(last_ts)
                                            < self.cfg.missing_valuation_timeout_ms
                                    {
                                        let est_other_pnl = match mside {
                                            Side::Buy => last_px.mul_qty(mqty) - mnotional,
                                            Side::Sell => mnotional - last_px.mul_qty(mqty),
                                        };
                                        *known_loss + est_other_pnl
                                    } else {
                                        *known_loss
                                    }
                                } else {
                                    *known_loss
                                }
                            } else {
                                *known_loss
                            }
                        } else {
                            *known_loss
                        };

                        if effective_loss.is_negative()
                            && effective_loss.abs() >= self.cfg.max_known_leg_loss_usd
                            && (!pos.close_intent_active || !pos.close_urgent_ioc)
                        {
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
                            // Stale valuation alone must not escalate a paired maker exit.
                            let urgent = pos.long_qty.is_zero() || pos.short_qty.is_zero()
                                || self.stop_loss.latched;
                            if (!pos.close_intent_active || (urgent && !pos.close_urgent_ioc))
                                && !actions.iter().any(|a| {
                                    matches!(a, RiskAction::ClosePair { pair_id, .. } if pair_id == pid)
                                })
                            {
                                actions.push(RiskAction::ClosePair {
                                    pair_id: pid.clone(),
                                    urgent_ioc: urgent,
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

        // 6b. Per-venue L2 auto-deleverage: when a venue is in `L2Deleverage` (below
        // `l2_equity_ratio_bps` without tripping global L3 halt), proactively emit reduce-only
        // `ClosePair` actions for open non-flat pairs with a leg on that venue.
        for (vi, m_opt) in self.venue_margins.iter().enumerate() {
            if m_opt
                .as_ref()
                .is_some_and(|m| m.level == MarginGuardLevel::L2Deleverage)
            {
                let venue = Venue::ALL[vi];
                let mut pair_ids: Vec<&String> = oms
                    .positions()
                    .values()
                    .filter(|pos| {
                        !pos.is_confirmed_flat()
                            && !pos.close_intent_active
                            && (pos.long_venue == venue || pos.short_venue == venue)
                    })
                    .map(|pos| &pos.pair_id)
                    .collect();
                pair_ids.sort();
                for pid in pair_ids {
                    if !actions.iter().any(|a| {
                        matches!(a, RiskAction::ClosePair { pair_id, .. } if pair_id == pid)
                    }) {
                        actions.push(RiskAction::ClosePair {
                            pair_id: pid.clone(),
                            urgent_ioc: false,
                            reason: format!("venue_margin_l2_deleverage:{venue}"),
                        });
                    }
                }
            }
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
