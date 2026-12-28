#![allow(dead_code)]

use crate::types::{ExecutionFill, FeeStatus, FundingSettlement, Side, Venue};
use std::collections::{HashMap, HashSet, VecDeque};

/// Optional scoping & mark-price parameters for historical dual-leg PnL reconciliation.
#[derive(Debug, Default, Clone)]
pub struct ReconcileScope {
    /// When set, restricts funding settlements to this `pair_id`.
    pub pair_id: Option<String>,
    /// When set, restricts execution fills to these `order_id`s.
    pub order_ids: Option<HashSet<String>>,
    /// When set, restricts execution fills strictly by `(venue, order_id)` (prevents cross-venue ID collisions).
    pub venue_order_ids: Option<HashSet<(Venue, String)>>,
    /// Inclusive lower bound (ms) on fill `executed_ts_ms` and funding `ts_ms`.
    pub start_ts_ms: Option<i64>,
    /// Inclusive upper bound (ms) on fill `executed_ts_ms` and funding `ts_ms`.
    pub end_ts_ms: Option<i64>,
    /// Optional mark price for remaining open inventory on `long_venue`.
    pub long_mark_px: Option<f64>,
    /// Optional mark price for remaining open inventory on `short_venue`.
    pub short_mark_px: Option<f64>,
}

#[derive(Debug, Default, Clone, PartialEq)]
pub struct LegReconcileSummary {
    pub venue: Option<Venue>,
    pub buy_qty: f64,
    pub buy_notional_usd: f64,
    pub buy_vwap: f64,
    pub sell_qty: f64,
    pub sell_notional_usd: f64,
    pub sell_vwap: f64,
    pub closed_qty: f64,
    pub net_open_qty: f64,
    /// FIFO realized trading PnL across closed lots (equal to `gross_trading_pnl_usd`).
    pub realized_trading_pnl_usd: f64,
    /// Alias preserved for backwards compatibility with callers reading `gross_trading_pnl_usd`.
    pub gross_trading_pnl_usd: f64,
    /// FIFO weighted-average cost basis of remaining open inventory (0.0 if flat).
    pub open_cost_basis_px: f64,
    /// Unrealized PnL on remaining open inventory when a valid mark price is provided.
    pub unrealized_pnl_usd: Option<f64>,
    pub reported_fee_usd: f64,
    pub reported_fee_fills: usize,
    pub confirmed_zero_fee_fills: usize,
    pub missing_fee_fills: usize,
}

#[derive(Debug, Default, Clone, PartialEq)]
pub struct DualLegPnlReport {
    pub symbol: String,
    pub long_leg: LegReconcileSummary,
    pub short_leg: LegReconcileSummary,
    pub unique_fills: usize,
    pub duplicate_fills_skipped: usize,
    pub fee_upgrades_applied: usize,
    pub fill_conflicts: usize,
    pub invalid_fills_skipped: usize,
    pub unknown_ts_fills_skipped: usize,
    pub unknown_ts_funding_skipped: usize,
    pub gross_trading_pnl_usd: f64,
    pub unrealized_pnl_usd: Option<f64>,
    pub total_reported_fee_usd: f64,
    pub total_missing_fee_fills: usize,
    pub total_confirmed_zero_fee_fills: usize,
    pub fees_complete: bool,
    pub funding_settlement_count: usize,
    pub duplicate_funding_skipped: usize,
    pub funding_pnl_usd: f64,
    /// Exact realized net PnL (`gross_trading_pnl_usd - total_reported_fee_usd + funding_pnl_usd`).
    /// Explicitly `None` whenever `fees_complete == false` so missing fees are never conflated with $0.
    pub net_pnl_usd: Option<f64>,
    /// Lower-bound/provisional realized net PnL excluding fills whose fee field was missing.
    pub known_net_pnl_ex_missing_fees_usd: f64,
    pub earliest_executed_ts_ms: Option<i64>,
    pub latest_executed_ts_ms: Option<i64>,
    pub earliest_backfilled_ts_ms: Option<i64>,
    pub latest_backfilled_ts_ms: Option<i64>,
    pub earliest_funding_settlement_ts_ms: Option<i64>,
    pub latest_funding_settlement_ts_ms: Option<i64>,
    pub earliest_funding_recorded_ts_ms: Option<i64>,
    pub latest_funding_recorded_ts_ms: Option<i64>,
}

/// Applies chronological FIFO lot matching for a single leg, cleanly separating realized PnL
/// on closed lots from the open inventory cost basis & unrealized PnL.
fn compute_leg_fifo(
    venue: Venue,
    fills: &[&ExecutionFill],
    mark_px: Option<f64>,
) -> LegReconcileSummary {
    let mut leg = LegReconcileSummary {
        venue: Some(venue),
        ..Default::default()
    };
    // Queue of open lots: (signed_qty, entry_px); all entries in queue always share the same sign.
    let mut lots: VecDeque<(f64, f64)> = VecDeque::new();

    for fill in fills {
        match fill.side {
            Side::Buy => {
                leg.buy_qty += fill.qty;
                leg.buy_notional_usd += fill.qty * fill.price;
            }
            Side::Sell => {
                leg.sell_qty += fill.qty;
                leg.sell_notional_usd += fill.qty * fill.price;
            }
        }
        match (fill.fee_status, fill.fee_usd) {
            (FeeStatus::Missing, _) | (_, None) => {
                leg.missing_fee_fills += 1;
            }
            (FeeStatus::ConfirmedZero, Some(_)) => {
                leg.confirmed_zero_fee_fills += 1;
            }
            (FeeStatus::Reported, Some(f)) => {
                leg.reported_fee_usd += f.abs();
                leg.reported_fee_fills += 1;
            }
        }

        let mut rem_signed = match fill.side {
            Side::Buy => fill.qty,
            Side::Sell => -fill.qty,
        };
        while rem_signed.abs() > 1e-12 {
            let Some(&(front_signed, front_px)) = lots.front() else {
                lots.push_back((rem_signed, fill.price));
                break;
            };
            if front_signed.signum() == rem_signed.signum() {
                lots.push_back((rem_signed, fill.price));
                break;
            }
            let matched = front_signed.abs().min(rem_signed.abs());
            if front_signed > 0.0 {
                // Closing a long lot with a Sell fill
                leg.realized_trading_pnl_usd += (fill.price - front_px) * matched;
            } else {
                // Closing a short lot with a Buy fill
                leg.realized_trading_pnl_usd += (front_px - fill.price) * matched;
            }
            leg.closed_qty += matched;
            let new_front = front_signed.abs() - matched;
            if new_front <= 1e-12 {
                lots.pop_front();
            } else if let Some(slot) = lots.front_mut() {
                slot.0 = front_signed.signum() * new_front;
            }
            let new_rem = rem_signed.abs() - matched;
            rem_signed = if new_rem <= 1e-12 {
                0.0
            } else {
                rem_signed.signum() * new_rem
            };
        }
    }

    leg.buy_vwap = if leg.buy_qty > 1e-12 {
        leg.buy_notional_usd / leg.buy_qty
    } else {
        0.0
    };
    leg.sell_vwap = if leg.sell_qty > 1e-12 {
        leg.sell_notional_usd / leg.sell_qty
    } else {
        0.0
    };
    leg.gross_trading_pnl_usd = leg.realized_trading_pnl_usd;

    let mut open_signed = 0.0;
    let mut open_abs_qty = 0.0;
    let mut open_notional = 0.0;
    for (sq, px) in &lots {
        open_signed += *sq;
        open_abs_qty += sq.abs();
        open_notional += sq.abs() * *px;
    }
    leg.net_open_qty = if open_signed.abs() <= 1e-12 {
        0.0
    } else {
        open_signed
    };
    leg.open_cost_basis_px = if open_abs_qty > 1e-12 {
        open_notional / open_abs_qty
    } else {
        0.0
    };
    leg.unrealized_pnl_usd = if leg.net_open_qty.abs() <= 1e-12 {
        Some(0.0)
    } else {
        mark_px
            .filter(|m| m.is_finite() && *m > 0.0)
            .map(|m| (m - leg.open_cost_basis_px) * leg.net_open_qty)
    };
    leg
}

/// Reconciles historical fills and funding settlements for a two-leg pair with optional
/// pair/order/time scoping and chronological FIFO lot accounting.
pub fn reconcile_pair_fills_and_pnl_scoped(
    symbol: &str,
    long_venue: Venue,
    short_venue: Venue,
    fills: &[ExecutionFill],
    funding_settlements: &[FundingSettlement],
    scope: &ReconcileScope,
) -> DualLegPnlReport {
    let mut report = DualLegPnlReport {
        symbol: symbol.to_string(),
        long_leg: LegReconcileSummary {
            venue: Some(long_venue),
            ..Default::default()
        },
        short_leg: LegReconcileSummary {
            venue: Some(short_venue),
            ..Default::default()
        },
        ..Default::default()
    };

    let mut deduped: HashMap<(Venue, String), ExecutionFill> = HashMap::new();
    for fill in fills {
        if fill.symbol != symbol {
            continue;
        }
        if fill.venue != long_venue && fill.venue != short_venue {
            continue;
        }
        if let Some(ref allow_oids) = scope.order_ids {
            if !allow_oids.contains(&fill.order_id) {
                continue;
            }
        }
        if let Some(ref allow_voids) = scope.venue_order_ids {
            if !allow_voids.contains(&(fill.venue, fill.order_id.clone())) {
                continue;
            }
        }
        let has_time_window = scope.start_ts_ms.is_some() || scope.end_ts_ms.is_some();
        if has_time_window && fill.executed_ts_ms <= 0 {
            report.unknown_ts_fills_skipped += 1;
            continue;
        }
        if let Some(start) = scope.start_ts_ms {
            if fill.executed_ts_ms < start {
                continue;
            }
        }
        if let Some(end) = scope.end_ts_ms {
            if fill.executed_ts_ms > end {
                continue;
            }
        }
        if fill.fill_id.trim().is_empty()
            || !fill.qty.is_finite()
            || fill.qty <= 0.0
            || !fill.price.is_finite()
            || fill.price <= 0.0
        {
            report.invalid_fills_skipped += 1;
            continue;
        }
        let key = (fill.venue, fill.fill_id.clone());
        match deduped.get_mut(&key) {
            None => {
                deduped.insert(key, fill.clone());
            }
            Some(existing) => {
                let core_same = existing.side == fill.side
                    && (existing.qty - fill.qty).abs() <= 1e-9
                    && (existing.price - fill.price).abs() <= 1e-9;
                if !core_same {
                    report.fill_conflicts += 1;
                    continue;
                }
                match (existing.fee_status, fill.fee_status) {
                    (FeeStatus::Missing, FeeStatus::Reported | FeeStatus::ConfirmedZero) => {
                        existing.fee_status = fill.fee_status;
                        existing.fee_usd = fill.fee_usd;
                        if fill.backfilled_ts_ms > 0 {
                            existing.backfilled_ts_ms = fill.backfilled_ts_ms;
                        }
                        report.fee_upgrades_applied += 1;
                    }
                    (_, FeeStatus::Missing) => {
                        report.duplicate_fills_skipped += 1;
                    }
                    (a, b) => {
                        let prev_f = existing.fee_usd.unwrap_or(0.0).abs();
                        let next_f = fill.fee_usd.unwrap_or(0.0).abs();
                        if a == b && (prev_f - next_f).abs() <= 1e-9 {
                            report.duplicate_fills_skipped += 1;
                        } else {
                            report.fill_conflicts += 1;
                        }
                    }
                }
            }
        }
    }

    let mut ordered_fills: Vec<ExecutionFill> = deduped.into_values().collect();
    ordered_fills.sort_by(|a, b| {
        a.executed_ts_ms
            .cmp(&b.executed_ts_ms)
            .then_with(|| a.venue.cmp(&b.venue))
            .then_with(|| a.fill_id.cmp(&b.fill_id))
    });

    let mut long_fills: Vec<&ExecutionFill> = Vec::new();
    let mut short_fills: Vec<&ExecutionFill> = Vec::new();
    for fill in &ordered_fills {
        report.unique_fills += 1;
        if fill.venue == long_venue {
            long_fills.push(fill);
        } else if fill.venue == short_venue {
            short_fills.push(fill);
        }
        if fill.executed_ts_ms > 0 {
            report.earliest_executed_ts_ms = Some(
                report
                    .earliest_executed_ts_ms
                    .map_or(fill.executed_ts_ms, |m| m.min(fill.executed_ts_ms)),
            );
            report.latest_executed_ts_ms = Some(
                report
                    .latest_executed_ts_ms
                    .map_or(fill.executed_ts_ms, |m| m.max(fill.executed_ts_ms)),
            );
        }
        if fill.backfilled_ts_ms > 0 {
            report.earliest_backfilled_ts_ms = Some(
                report
                    .earliest_backfilled_ts_ms
                    .map_or(fill.backfilled_ts_ms, |m| m.min(fill.backfilled_ts_ms)),
            );
            report.latest_backfilled_ts_ms = Some(
                report
                    .latest_backfilled_ts_ms
                    .map_or(fill.backfilled_ts_ms, |m| m.max(fill.backfilled_ts_ms)),
            );
        }
    }

    report.long_leg = compute_leg_fifo(long_venue, &long_fills, scope.long_mark_px);
    report.short_leg = compute_leg_fifo(short_venue, &short_fills, scope.short_mark_px);

    let mut seen_funding: HashSet<String> = HashSet::new();
    for fs in funding_settlements {
        if fs.symbol != symbol || (fs.venue != long_venue && fs.venue != short_venue) {
            continue;
        }
        if let Some(ref pid) = scope.pair_id {
            if fs.pair_id != *pid {
                continue;
            }
        }
        let has_time_window = scope.start_ts_ms.is_some() || scope.end_ts_ms.is_some();
        if has_time_window && fs.ts_ms <= 0 {
            report.unknown_ts_funding_skipped += 1;
            continue;
        }
        if let Some(start) = scope.start_ts_ms {
            if fs.ts_ms < start {
                continue;
            }
        }
        if let Some(end) = scope.end_ts_ms {
            if fs.ts_ms > end {
                continue;
            }
        }
        if !fs.amount_usd.is_finite() {
            continue;
        }
        if !seen_funding.insert(fs.settlement_id.clone()) {
            report.duplicate_funding_skipped += 1;
            continue;
        }
        report.funding_settlement_count += 1;
        report.funding_pnl_usd += fs.amount_usd;
        if fs.ts_ms > 0 {
            report.earliest_funding_settlement_ts_ms = Some(
                report
                    .earliest_funding_settlement_ts_ms
                    .map_or(fs.ts_ms, |m| m.min(fs.ts_ms)),
            );
            report.latest_funding_settlement_ts_ms = Some(
                report
                    .latest_funding_settlement_ts_ms
                    .map_or(fs.ts_ms, |m| m.max(fs.ts_ms)),
            );
        }
        if let Some(rec_ms) = fs.recorded_ms.filter(|t| *t > 0) {
            report.earliest_funding_recorded_ts_ms = Some(
                report
                    .earliest_funding_recorded_ts_ms
                    .map_or(rec_ms, |m| m.min(rec_ms)),
            );
            report.latest_funding_recorded_ts_ms = Some(
                report
                    .latest_funding_recorded_ts_ms
                    .map_or(rec_ms, |m| m.max(rec_ms)),
            );
        }
    }

    report.gross_trading_pnl_usd =
        report.long_leg.realized_trading_pnl_usd + report.short_leg.realized_trading_pnl_usd;
    report.unrealized_pnl_usd = match (
        report.long_leg.unrealized_pnl_usd,
        report.short_leg.unrealized_pnl_usd,
    ) {
        (Some(lu), Some(su)) => Some(lu + su),
        _ => None,
    };
    report.total_reported_fee_usd =
        report.long_leg.reported_fee_usd + report.short_leg.reported_fee_usd;
    report.total_missing_fee_fills =
        report.long_leg.missing_fee_fills + report.short_leg.missing_fee_fills;
    report.total_confirmed_zero_fee_fills =
        report.long_leg.confirmed_zero_fee_fills + report.short_leg.confirmed_zero_fee_fills;
    report.fees_complete = report.total_missing_fee_fills == 0;
    report.known_net_pnl_ex_missing_fees_usd =
        report.gross_trading_pnl_usd - report.total_reported_fee_usd + report.funding_pnl_usd;
    report.net_pnl_usd = if report.fees_complete {
        Some(report.known_net_pnl_ex_missing_fees_usd)
    } else {
        None
    };

    report
}

/// Convenience wrapper for unscoped dual-leg reconciliation (defaults to `ReconcileScope::default()`).
pub fn reconcile_pair_fills_and_pnl(
    symbol: &str,
    long_venue: Venue,
    short_venue: Venue,
    fills: &[ExecutionFill],
    funding_settlements: &[FundingSettlement],
) -> DualLegPnlReport {
    reconcile_pair_fills_and_pnl_scoped(
        symbol,
        long_venue,
        short_venue,
        fills,
        funding_settlements,
        &ReconcileScope::default(),
    )
}
