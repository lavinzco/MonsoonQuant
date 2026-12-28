pub mod stop_loss;

use crate::config::RiskConfig;
use crate::marketdata::MarketState;
use crate::risk::stop_loss::StopLossGuard;
use crate::types::{Opportunity, PairPosition, PairState, Venue};
use anyhow::Result;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

#[derive(Debug, Clone)]
pub enum RiskDecision {
    Allow,
    Reject(String),
}

/// Granular, independently tracked reasons why new opens are paused (R3-01).
/// Resolving an order ONLY clears that order's pause reason — NEVER clears account-level
/// snapshot failures, position mismatches, or untracked open orders!
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum PauseReason {
    AccountSnapshotFailed(Venue),
    AccountPositionMismatch { venue: Venue, symbol: String },
    AccountUntrackedOpenOrder { venue: Venue, order_id: String },
    OrphanRecoveredOrder(String),
    PendingOrderUnconfirmed(String),
    PairReconcileRequired(String),
    UntrustedValuation { venue: Venue, symbol: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarginGuardLevel {
    Normal,
    /// L1 (Yellow): block new opens on this venue.
    L1RestrictOpen,
    /// L2 (Orange): auto-deleverage worst losing pair on this venue via concurrent dual-leg IOC.
    L2Deleverage,
    /// L3 (Red): emergency close ALL pairs on this venue via concurrent dual-leg IOC + halt.
    L3EmergencyCloseHalt,
}

#[derive(Debug, Clone)]
pub struct VenueMarginState {
    pub initial_equity_usd: f64,
    pub equity_usd: f64,
    pub available_margin_usd: f64,
    #[allow(dead_code)]
    pub venue_notional_usd: f64,
    #[allow(dead_code)]
    pub updated_ms: i64,
    pub level: MarginGuardLevel,
}

/// Independent hard risk engine.
/// Decouples opening permission (`halted` / `pause_reasons`) from residual position management (P0-6, R3-01).
pub struct RiskManager {
    pub cfg: RiskConfig,
    pub stop_loss: StopLossGuard,
    pub halted: bool,
    pub halt_reason: Option<String>,
    pub pause_reasons: HashSet<PauseReason>,
    pub venue_margins: HashMap<Venue, VenueMarginState>,
}

impl RiskManager {
    pub fn new(cfg: RiskConfig, stop_loss_path: PathBuf, now_secs: i64) -> Result<Self> {
        let stop_loss = StopLossGuard::load_or_init(
            stop_loss_path,
            cfg.hourly_stop_loss_usd,
            cfg.daily_stop_loss_usd,
            now_secs,
            cfg.total_capital_usd,
        )?;
        Ok(Self {
            cfg,
            stop_loss,
            halted: false,
            halt_reason: None,
            pause_reasons: HashSet::new(),
            venue_margins: HashMap::new(),
        })
    }

    /// Updates per-venue equity/margin state from a fresh account snapshot and evaluates L1/L2/L3 guard level.
    pub fn update_venue_margin(
        &mut self,
        venue: Venue,
        equity_usd: f64,
        available_margin_usd: f64,
        venue_notional_usd: f64,
        now_ms: i64,
    ) -> MarginGuardLevel {
        let prev_initial = self
            .venue_margins
            .get(&venue)
            .map(|m| m.initial_equity_usd)
            .filter(|v| *v > 0.0);
        let initial_equity_usd = prev_initial.unwrap_or_else(|| equity_usd.max(0.0));

        let level = if !self.cfg.venue_margin_guard_enabled {
            MarginGuardLevel::Normal
        } else {
            let free_ratio = if equity_usd > 1e-9 {
                available_margin_usd / equity_usd
            } else {
                0.0
            };
            let eq_ratio = if initial_equity_usd > 1e-9 {
                equity_usd / initial_equity_usd
            } else {
                1.0
            };
            let eff_lev = if equity_usd > 1e-9 {
                venue_notional_usd / equity_usd
            } else if venue_notional_usd > 1e-9 {
                f64::INFINITY
            } else {
                0.0
            };
            let has_pos = venue_notional_usd > 1e-6;

            if eq_ratio < self.cfg.l3_equity_ratio
                || (has_pos
                    && (free_ratio < self.cfg.l3_min_free_margin_ratio
                        || eff_lev > self.cfg.l3_max_effective_leverage))
            {
                MarginGuardLevel::L3EmergencyCloseHalt
            } else if eq_ratio < self.cfg.l2_equity_ratio
                || (has_pos
                    && (free_ratio < self.cfg.l2_min_free_margin_ratio
                        || eff_lev > self.cfg.l2_max_effective_leverage))
            {
                MarginGuardLevel::L2Deleverage
            } else if free_ratio < self.cfg.l1_min_free_margin_ratio
                || (has_pos && eff_lev > self.cfg.l1_max_effective_leverage)
            {
                MarginGuardLevel::L1RestrictOpen
            } else {
                MarginGuardLevel::Normal
            }
        };

        self.venue_margins.insert(
            venue,
            VenueMarginState {
                initial_equity_usd,
                equity_usd,
                available_margin_usd,
                venue_notional_usd,
                updated_ms: now_ms,
                level,
            },
        );
        level
    }

    /// Required free margin on each venue to safely open `notional_usd` at `pre_open_safe_leverage` with buffer.
    pub fn required_open_margin_usd(&self, notional_usd: f64) -> f64 {
        let safe_lev = self.cfg.pre_open_safe_leverage.max(1.0);
        let buf = self.cfg.pre_open_margin_buffer.max(1.0);
        (notional_usd / safe_lev) * buf
    }

    /// Maximum single-leg notional allowed by both venues' latest `available_margin_usd` snapshots.
    /// Returns `f64::INFINITY` if margin guard is disabled or neither venue has reported margin yet.
    pub fn max_open_notional_for_margin(&self, long_venue: Venue, short_venue: Venue) -> f64 {
        if !self.cfg.venue_margin_guard_enabled {
            return f64::INFINITY;
        }
        let safe_lev = self.cfg.pre_open_safe_leverage.max(1.0);
        let buf = self.cfg.pre_open_margin_buffer.max(1.0);
        let mut cap = f64::INFINITY;
        for v in [long_venue, short_venue] {
            if let Some(vm) = self.venue_margins.get(&v) {
                if vm.level != MarginGuardLevel::Normal {
                    return 0.0;
                }
                cap = cap.min((vm.available_margin_usd / buf) * safe_lev);
            }
        }
        cap.max(0.0)
    }

    pub fn update_equity(&mut self, now_secs: i64, equity_usd: f64) -> Result<Option<String>> {
        if let Some(reason) = self.stop_loss.update(now_secs, equity_usd)? {
            self.halted = true;
            self.halt_reason = Some(reason.clone());
            return Ok(Some(reason));
        }
        Ok(None)
    }

    pub fn check_determinable_equity(
        &mut self,
        now_secs: i64,
        equity_usd: f64,
        label: &str,
    ) -> Result<Option<String>> {
        if let Some(reason) = self
            .stop_loss
            .check_determinable_drawdown(now_secs, equity_usd, label)?
        {
            self.halted = true;
            self.halt_reason = Some(reason.clone());
            return Ok(Some(reason));
        }
        Ok(None)
    }

    pub fn add_pause_reason(&mut self, reason: PauseReason) {
        self.pause_reasons.insert(reason);
    }

    pub fn clear_order_pause_reasons(&mut self, client_order_id: &str) {
        self.pause_reasons
            .remove(&PauseReason::PendingOrderUnconfirmed(client_order_id.to_string()));
        self.pause_reasons
            .remove(&PauseReason::OrphanRecoveredOrder(client_order_id.to_string()));
    }

    pub fn clear_pair_reconcile_pause(&mut self, pair_id: &str) {
        self.pause_reasons
            .remove(&PauseReason::PairReconcileRequired(pair_id.to_string()));
    }

    /// Clears account-level pause reasons ONLY for `venue` (called ONLY after a fresh snapshot succeeds for that venue).
    pub fn clear_venue_account_pause_reasons(&mut self, venue: Venue) {
        self.pause_reasons.retain(|r| match r {
            PauseReason::AccountSnapshotFailed(v)
            | PauseReason::AccountPositionMismatch { venue: v, .. }
            | PauseReason::AccountUntrackedOpenOrder { venue: v, .. } => *v != venue,
            _ => true,
        });
    }

    pub fn has_account_pause_reasons(&self) -> bool {
        self.pause_reasons.iter().any(|r| {
            matches!(
                r,
                PauseReason::AccountSnapshotFailed(_)
                    | PauseReason::AccountPositionMismatch { .. }
                    | PauseReason::AccountUntrackedOpenOrder { .. }
            )
        })
    }

    /// Returns true if `venue` currently has any unresolved account-level discrepancy
    /// (failed snapshot, position mismatch, or untracked open order).
    /// Used to block risk-increasing actions targeting that venue while preserving safe cancels and reduce-only closes.
    pub fn is_venue_account_unreconciled(&self, venue: Venue) -> bool {
        self.pause_reasons.iter().any(|r| match r {
            PauseReason::AccountSnapshotFailed(v)
            | PauseReason::AccountPositionMismatch { venue: v, .. }
            | PauseReason::AccountUntrackedOpenOrder { venue: v, .. } => *v == venue,
            _ => false,
        })
    }

    /// Replaces the set of active `UntrustedValuation` pause reasons without touching other pause reasons.
    pub fn set_untrusted_valuations(&mut self, active: HashSet<(Venue, String)>) {
        self.pause_reasons
            .retain(|r| !matches!(r, PauseReason::UntrustedValuation { .. }));
        for (venue, symbol) in active {
            self.pause_reasons
                .insert(PauseReason::UntrustedValuation { venue, symbol });
        }
    }

    pub fn has_untrusted_valuations(&self) -> bool {
        self.pause_reasons
            .iter()
            .any(|r| matches!(r, PauseReason::UntrustedValuation { .. }))
    }

    pub fn new_opens_allowed(&self) -> bool {
        !self.halted && !self.stop_loss.is_tripped() && self.pause_reasons.is_empty()
    }

    /// Computes worst-case single-leg unhedged exposure across all existing positions
    /// PLUS all open/resting/ambiguous in-flight orders (P1-5).
    pub fn worst_case_unhedged_usd(
        &self,
        positions: &HashMap<String, PairPosition>,
        market: &MarketState,
    ) -> f64 {
        let mut total = 0.0;
        for p in positions.values().filter(|p| p.state != PairState::Flat) {
            let ref_mid = market
                .books
                .get(&(p.long_venue, p.symbol.clone()))
                .map(|b| b.mid)
                .unwrap_or_else(|| p.long_entry_px.max(p.short_entry_px));
            total += p.unhedged_notional_usd(ref_mid);
            if let Some(ref mk) = p.active_maker_order {
                if mk.status.is_open_or_ambiguous() {
                    let rem_qty = (mk.qty - mk.cum_filled_qty).max(0.0);
                    total += rem_qty * mk.price.max(ref_mid);
                }
            }
            for o in &p.pending_orders {
                if o.status.is_open_or_ambiguous() && !o.reduce_only {
                    let rem_qty = (o.qty - o.cum_filled_qty).max(0.0);
                    total += rem_qty * o.price.max(ref_mid);
                }
            }
        }
        total
    }

    pub fn remaining_unhedged_budget_usd(
        &self,
        positions: &HashMap<String, PairPosition>,
        market: &MarketState,
    ) -> f64 {
        (self.cfg.max_unhedged_usd - self.worst_case_unhedged_usd(positions, market)).max(0.0)
    }

    pub fn check_open(
        &self,
        opp: &Opportunity,
        positions: &HashMap<String, PairPosition>,
        market: &MarketState,
    ) -> RiskDecision {
        if !self.new_opens_allowed() {
            return RiskDecision::Reject(format!(
                "opens_blocked(halted={}, pause_reasons={:?}, halt_reason={:?})",
                self.halted || self.stop_loss.is_tripped(),
                self.pause_reasons,
                self.halt_reason
                    .as_deref()
                    .or_else(|| self.stop_loss.trip_reason())
            ));
        }
        if !market.is_venue_healthy(opp.long_venue) || !market.is_venue_healthy(opp.short_venue) {
            return RiskDecision::Reject("venue_feed_unhealthy".into());
        }
        for p in positions.values() {
            if p.state == PairState::ReconcileRequired {
                return RiskDecision::Reject(format!("reconcile_required_on_{}", p.pair_id));
            }
            if p.pending_orders.iter().any(|o| o.status.is_open_or_ambiguous()) {
                return RiskDecision::Reject(format!("unconfirmed_order_on_{}", p.pair_id));
            }
        }

        if self.remaining_unhedged_budget_usd(positions, market) <= 0.0 {
            return RiskDecision::Reject("unhedged_budget_exhausted".into());
        }

        let active_count = positions
            .values()
            .filter(|p| p.state != PairState::Flat)
            .count();
        if active_count >= self.cfg.max_concurrent_pairs {
            return RiskDecision::Reject(format!(
                "max_concurrent_pairs_reached ({active_count}/{})",
                self.cfg.max_concurrent_pairs
            ));
        }

        if opp.recommended_notional_usd > self.cfg.max_pair_notional_usd {
            return RiskDecision::Reject("pair_notional_exceeds_cap".into());
        }

        let mut gross = 0.0;
        let mut by_venue: HashMap<Venue, f64> = HashMap::new();
        for p in positions.values().filter(|p| p.state != PairState::Flat) {
            let l_notional = p.target_notional_usd.max(p.long_qty * p.long_entry_px);
            let s_notional = p.target_notional_usd.max(p.short_qty * p.short_entry_px);
            gross += l_notional + s_notional;
            *by_venue.entry(p.long_venue).or_insert(0.0) += l_notional;
            *by_venue.entry(p.short_venue).or_insert(0.0) += s_notional;
        }

        let add_gross = opp.recommended_notional_usd * 2.0;
        if gross + add_gross > self.cfg.max_gross_notional_usd {
            return RiskDecision::Reject(format!(
                "gross_notional_cap ({:.0} + {:.0} > {:.0})",
                gross, add_gross, self.cfg.max_gross_notional_usd
            ));
        }
        let long_v = by_venue.get(&opp.long_venue).copied().unwrap_or(0.0);
        if long_v + opp.recommended_notional_usd > self.cfg.max_venue_notional_usd {
            return RiskDecision::Reject(format!("venue_notional_cap_{}", opp.long_venue));
        }
        let short_v = by_venue.get(&opp.short_venue).copied().unwrap_or(0.0);
        if short_v + opp.recommended_notional_usd > self.cfg.max_venue_notional_usd {
            return RiskDecision::Reject(format!("venue_notional_cap_{}", opp.short_venue));
        }

        if self.cfg.venue_margin_guard_enabled {
            let req_margin = self.required_open_margin_usd(opp.recommended_notional_usd);
            for v in [opp.long_venue, opp.short_venue] {
                if let Some(vm) = self.venue_margins.get(&v) {
                    if vm.level != MarginGuardLevel::Normal {
                        return RiskDecision::Reject(format!(
                            "venue_margin_guard_{:?}_{}",
                            vm.level, v
                        ));
                    }
                    if vm.available_margin_usd + 1e-6 < req_margin {
                        return RiskDecision::Reject(format!(
                            "insufficient_available_margin_{} (avail={:.2} < req={:.2})",
                            v, vm.available_margin_usd, req_margin
                        ));
                    }
                }
            }
        }

        RiskDecision::Allow
    }

    /// Risk check for scaling into an ALREADY-OPEN `PairedActive` pair with an additional small Maker slice.
    /// Unlike `check_open`, does not count the existing pair as a new concurrent pair, and validates
    /// incremental notional + available margin for `add_notional_usd`.
    pub fn check_scale_in(
        &self,
        pos: &PairPosition,
        opp: &Opportunity,
        add_notional_usd: f64,
        positions: &HashMap<String, PairPosition>,
        market: &MarketState,
    ) -> RiskDecision {
        if !self.new_opens_allowed() {
            return RiskDecision::Reject(format!(
                "scale_in_blocked(halted={}, pause_reasons={:?})",
                self.halted || self.stop_loss.is_tripped(),
                self.pause_reasons
            ));
        }
        if add_notional_usd <= 0.0 {
            return RiskDecision::Reject("scale_in_non_positive_notional".into());
        }
        if !market.is_venue_healthy(opp.long_venue) || !market.is_venue_healthy(opp.short_venue) {
            return RiskDecision::Reject("venue_feed_unhealthy".into());
        }
        for p in positions.values() {
            if p.state == PairState::ReconcileRequired {
                return RiskDecision::Reject(format!("reconcile_required_on_{}", p.pair_id));
            }
            if p.pending_orders.iter().any(|o| o.status.is_open_or_ambiguous()) {
                return RiskDecision::Reject(format!("unconfirmed_order_on_{}", p.pair_id));
            }
        }
        if self.remaining_unhedged_budget_usd(positions, market) + 1e-6 < add_notional_usd {
            return RiskDecision::Reject("unhedged_budget_insufficient_for_slice".into());
        }

        let ref_mid = (opp.long_mid + opp.short_mid) * 0.5;
        let cur_pair_notional = pos.long_qty.max(pos.short_qty) * ref_mid;
        if cur_pair_notional + add_notional_usd > self.cfg.max_pair_notional_usd + 1e-6 {
            return RiskDecision::Reject("pair_notional_exceeds_cap".into());
        }

        let mut gross = 0.0;
        let mut by_venue: HashMap<Venue, f64> = HashMap::new();
        for p in positions.values().filter(|p| p.state != PairState::Flat) {
            let l_notional = p.target_notional_usd.max(p.long_qty * p.long_entry_px);
            let s_notional = p.target_notional_usd.max(p.short_qty * p.short_entry_px);
            gross += l_notional + s_notional;
            *by_venue.entry(p.long_venue).or_insert(0.0) += l_notional;
            *by_venue.entry(p.short_venue).or_insert(0.0) += s_notional;
        }

        let add_gross = add_notional_usd * 2.0;
        if gross + add_gross > self.cfg.max_gross_notional_usd + 1e-6 {
            return RiskDecision::Reject(format!(
                "gross_notional_cap ({:.0} + {:.0} > {:.0})",
                gross, add_gross, self.cfg.max_gross_notional_usd
            ));
        }
        let long_v = by_venue.get(&opp.long_venue).copied().unwrap_or(0.0);
        if long_v + add_notional_usd > self.cfg.max_venue_notional_usd + 1e-6 {
            return RiskDecision::Reject(format!("venue_notional_cap_{}", opp.long_venue));
        }
        let short_v = by_venue.get(&opp.short_venue).copied().unwrap_or(0.0);
        if short_v + add_notional_usd > self.cfg.max_venue_notional_usd + 1e-6 {
            return RiskDecision::Reject(format!("venue_notional_cap_{}", opp.short_venue));
        }

        if self.cfg.venue_margin_guard_enabled {
            let req_margin = self.required_open_margin_usd(add_notional_usd);
            for v in [opp.long_venue, opp.short_venue] {
                if let Some(vm) = self.venue_margins.get(&v) {
                    if vm.level != MarginGuardLevel::Normal {
                        return RiskDecision::Reject(format!(
                            "venue_margin_guard_{:?}_{}",
                            vm.level, v
                        ));
                    }
                    if vm.available_margin_usd + 1e-6 < req_margin {
                        return RiskDecision::Reject(format!(
                            "insufficient_available_margin_{} (avail={:.2} < req={:.2})",
                            v, vm.available_margin_usd, req_margin
                        ));
                    }
                }
            }
        }

        RiskDecision::Allow
    }

    pub fn check_basis_jump(&self, pos: &PairPosition, long_mid: f64, short_mid: f64) -> Option<f64> {
        if long_mid <= 0.0 || short_mid <= 0.0 {
            return None;
        }
        let cur_basis_bps = ((short_mid - long_mid) / long_mid) * 10_000.0;
        let jump = (cur_basis_bps - pos.entry_basis_bps).abs();
        if jump >= self.cfg.max_basis_jump_bps {
            Some(jump)
        } else {
            None
        }
    }
}
