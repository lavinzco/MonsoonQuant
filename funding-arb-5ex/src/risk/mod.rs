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
}

/// Independent hard risk engine.
/// Decouples opening permission (`halted` / `pause_reasons`) from residual position management (P0-6, R3-01).
pub struct RiskManager {
    pub cfg: RiskConfig,
    pub stop_loss: StopLossGuard,
    pub halted: bool,
    pub halt_reason: Option<String>,
    pub pause_reasons: HashSet<PauseReason>,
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
        })
    }

    pub fn update_equity(&mut self, now_secs: i64, equity_usd: f64) -> Result<Option<String>> {
        if let Some(reason) = self.stop_loss.update(now_secs, equity_usd)? {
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
