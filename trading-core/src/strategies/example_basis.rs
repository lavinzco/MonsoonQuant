//! Stage 6 Reference Example Strategy (`ReferenceExample`).
//!
//! Fixed per P1-11:
//! - Includes `evidence_bundle: None` and `EvidenceStatus::ReferenceExample` (rejected by
//!   `TradingEngine` in `MainnetLive` mode, allowed in `OfflineSim`/`Paper`/`Shadow`).
//! - Allows clean 2nd+ round re-entry once a prior position has confirmed `PairState::Flat`!

use crate::fixed::{Bps, Price, Qty, Usd};
use crate::model::{AssetCategory, PairExecutionMode, Side, StrategyIntent, Venue};
use crate::oms::PairState;
use crate::strategies::{EvidenceStatus, Strategy, StrategyContext, StrategyMetadata};

#[derive(Debug, Clone)]
pub struct BasisExampleConfig {
    pub symbol: String,
    pub venue_a: Venue,
    pub venue_b: Venue,
    pub entry_deviation_bps: Bps,
    pub exit_deviation_bps: Bps,
    pub max_hold_ms: i64,
    pub target_notional: Usd,
    pub taker_slippage_bps: Bps,
}

impl Default for BasisExampleConfig {
    fn default() -> Self {
        Self {
            symbol: "NVDA".into(),
            venue_a: Venue::Risex,
            venue_b: Venue::Arcus,
            entry_deviation_bps: Bps::from_int(25),
            exit_deviation_bps: Bps::from_int(6),
            max_hold_ms: 300_000,
            target_notional: Usd::from_dollars(100),
            taker_slippage_bps: Bps::from_int(15),
        }
    }
}

/// Offline reference example implementing `Strategy` strictly via the Adapter Contract.
pub struct BasisReversionExampleStrategy {
    pub cfg: BasisExampleConfig,
    anchor_basis_bps: Bps,
}

impl BasisReversionExampleStrategy {
    pub fn new(cfg: BasisExampleConfig, anchor_basis_bps: Bps) -> Self {
        Self {
            cfg,
            anchor_basis_bps,
        }
    }

    fn pair_id(&self) -> String {
        format!(
            "basis:{}:{}:{}",
            self.cfg.symbol, self.cfg.venue_a, self.cfg.venue_b
        )
    }
}

impl Strategy for BasisReversionExampleStrategy {
    fn metadata(&self) -> StrategyMetadata {
        StrategyMetadata {
            id: "basis_reversion_example",
            version: "0.2.0-example",
            evidence_status: EvidenceStatus::ReferenceExample,
            edge_hypothesis: "Reference contract example: dual-leg IOC basis reversion around causal anchor (NOT live-validated; requires >= 50 live positive Markout/PnL trades before mainnet graduation).",
            min_live_trades_required: 50,
            evidence_bundle: None,
        }
    }

    fn on_tick(&mut self, ctx: &StrategyContext<'_>, out_intents: &mut Vec<StrategyIntent>) {
        let Ok(book_a) =
            ctx.market
                .check_book_usable(self.cfg.venue_a, &self.cfg.symbol, ctx.now_ms)
        else {
            return;
        };
        let Ok(book_b) =
            ctx.market
                .check_book_usable(self.cfg.venue_b, &self.cfg.symbol, ctx.now_ms)
        else {
            return;
        };
        let (Some(mid_a), Some(mid_b)) = (book_a.mid(), book_b.mid()) else {
            return;
        };
        let Some(cur_basis) = mid_a.bps_diff_from(mid_b) else {
            return;
        };
        let dev = cur_basis - self.anchor_basis_bps;
        let pid = self.pair_id();

        if let Some(pos) = ctx.oms.position(&pid) {
            // Only block entry while position is non-flat or closing; once confirmed Flat, allow 2nd+ rounds!
            if pos.state != PairState::Flat || pos.close_intent_active {
                if pos.state == PairState::PairedActive && !pos.close_intent_active {
                    let held_ms = ctx.now_ms.saturating_sub(pos.opened_ms);
                    if dev.abs() <= self.cfg.exit_deviation_bps || held_ms >= self.cfg.max_hold_ms {
                        out_intents.push(StrategyIntent::ClosePair {
                            pair_id: pid,
                            urgent_ioc: true,
                            reason: format!(
                                "basis_reverted_or_timeout:dev={:.2}bp,held_ms={held_ms}",
                                dev.to_f64()
                            ),
                        });
                    }
                }
                return;
            }
        }

        if ctx.risk.is_halted() || ctx.oms.has_reconcile_locks() {
            return;
        }

        if dev.abs() >= self.cfg.entry_deviation_bps {
            let (long_venue, short_venue) = if dev.raw() > 0 {
                (self.cfg.venue_b, self.cfg.venue_a)
            } else {
                (self.cfg.venue_a, self.cfg.venue_b)
            };
            let step = Qty::common_step(
                ctx.market.step_size(long_venue, &self.cfg.symbol),
                ctx.market.step_size(short_venue, &self.cfg.symbol),
            );
            let ref_mid = Price::midpoint(mid_a, mid_b);
            let qty =
                Qty::from_notional_floor(self.cfg.target_notional, ref_mid).quantize_floor(step);
            if qty.is_zero() {
                return;
            }
            let (long_book, short_book) = if long_venue == self.cfg.venue_a {
                (book_a, book_b)
            } else {
                (book_b, book_a)
            };
            let (Some(long_ask), Some(short_bid)) = (long_book.best_ask(), short_book.best_bid())
            else {
                return;
            };
            let maker_limit_px = ctx.market.quantize_taker_limit_px(
                long_venue,
                &self.cfg.symbol,
                Side::Buy,
                long_ask,
                long_ask.shift_bps(self.cfg.taker_slippage_bps),
            );
            let taker_limit_px = ctx.market.quantize_taker_limit_px(
                short_venue,
                &self.cfg.symbol,
                Side::Sell,
                short_bid,
                short_bid.shift_bps(-self.cfg.taker_slippage_bps),
            );
            if !maker_limit_px.is_positive() || !taker_limit_px.is_positive() {
                return;
            }
            out_intents.push(StrategyIntent::OpenPair {
                pair_id: pid,
                symbol: self.cfg.symbol.clone(),
                category: AssetCategory::Rwa,
                long_venue,
                short_venue,
                maker_venue: long_venue,
                maker_side: Side::Buy,
                taker_venue: short_venue,
                taker_side: Side::Sell,
                mode: PairExecutionMode::DualTaker,
                qty,
                maker_limit_px,
                taker_limit_px,
                target_notional: ref_mid.mul_qty(qty),
                entry_basis_bps: cur_basis,
                reason: format!("basis_dev={:.2}bp", dev.to_f64()),
            });
        }
    }
}
