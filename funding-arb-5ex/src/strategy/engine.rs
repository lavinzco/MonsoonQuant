use crate::config::Arb5Config;
use crate::execution::funding::Payment;
use crate::execution::ExecutionRouter;
use crate::marketdata::MarketState;
use crate::risk::{MarginGuardLevel, PauseReason, RiskDecision, RiskManager};
use crate::storage::{ExecutionFillUpsertOutcome, LedgerStore};
use crate::strategy::scanner::OpportunityScanner;
use crate::types::{
    common_step_size, quantize_floor, quantize_price, AssetCategory, CancelRequest, ExecutionFill,
    ExecutionMode, FeeStatus, FundingSettlement, Opportunity, OrderAck, OrderQuery, OrderRequest,
    OrderRole, OrderStatus, OrderType, OrderUpdateEvent, PairPosition, PairState, Side,
    TrackedOrder, Venue, VenueSnapshot,
};
use anyhow::Result;
use std::collections::{HashMap, HashSet};
use tracing::{error, info, warn};
use uuid::Uuid;

const CANCEL_BACKOFF_BASE_MS: i64 = 1_000;
const CANCEL_NOT_FOUND_BACKOFF_BASE_MS: i64 = 2_000;
const CANCEL_BACKOFF_MAX_MS: i64 = 30_000;
const CANCEL_VERIFY_CONFIRMATIONS_REQUIRED: u32 = 2;
const EVENT_LOG_RATE_LIMIT_MS: i64 = 10_000;

fn is_cancel_not_found(reason: Option<&str>) -> bool {
    let Some(r) = reason else {
        return false;
    };
    let lc = r.to_ascii_lowercase();
    lc.contains("not found")
        || lc.contains("not_found")
        || lc.contains("unknown order")
        || lc.contains("does not exist")
        || lc.contains("already closed")
}

fn compute_cancel_backoff_ms(attempts: u32, not_found: bool) -> i64 {
    let base = if not_found {
        CANCEL_NOT_FOUND_BACKOFF_BASE_MS
    } else {
        CANCEL_BACKOFF_BASE_MS
    };
    let shift = attempts.saturating_sub(1).min(5);
    base.saturating_mul(1i64 << shift).min(CANCEL_BACKOFF_MAX_MS)
}

fn cid_index_from_exchange_id(exchange_order_id: &str) -> Option<&str> {
    let rest = exchange_order_id.strip_prefix("cid:")?;
    let idx = rest.split(':').next()?;
    (!idx.is_empty()).then_some(idx)
}

fn order_matches_snapshot_open_id(
    ord: &TrackedOrder,
    venue: Venue,
    oid: &str,
    snap: &VenueSnapshot,
) -> bool {
    if ord.venue != venue {
        return false;
    }
    if ord.exchange_order_id == oid {
        return true;
    }
    if let (Some(cidx), Some(snap_cidx)) = (
        cid_index_from_exchange_id(&ord.exchange_order_id),
        snap.open_order_client_ids.get(oid),
    ) {
        return cidx == snap_cidx;
    }
    false
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct FundingBatchReport {
    pub applied: usize,
    pub duplicates: usize,
    pub unmatched: usize,
    pub attribution_errors: usize,
}

#[derive(Debug, Default, Clone, PartialEq)]
pub struct ExecutionFillBatchReport {
    pub inserted: usize,
    pub fee_upgraded: usize,
    pub duplicates: usize,
    pub conflicts: usize,
    pub order_fees_backfilled: usize,
    pub fee_delta_usd: f64,
}

#[derive(Debug, Clone)]
pub struct EquityBreakdown {
    pub full_equity_usd: f64,
    pub confirmed_realized_equity_usd: f64,
    pub fully_valued_pairs_equity_usd: f64,
    pub untrusted_legs: HashSet<(Venue, String)>,
}

/// Core 5-exchange funding arbitrage engine hardened through Round 4 (`funding-arb-5ex-review-round4.md`):
/// - R4-01: Unified strict `(venue, symbol, client_order_id / exchange_order_id)` order matching + uniqueness check.
/// - R4-02: Receiptless pre-submit orders (`exchange_order_id == ""`) block opens on recovery and are actively queried by `client_order_id`.
/// - R4-03: Explicit hedge rejection immediately cancels remaining Maker quote; unhedged timeout runs independently of `PairState`.
/// - R4-04: Unified StopLoss policy across Maker and EntryTaker — NEVER sends non-reduce-only orders after StopLoss.
/// - R4-05: Strict book freshness (`fresh_book`) + venue health guard before hedge/close submission; defers stale hedge until fresh quotes arrive.
pub struct Arb5Engine {
    pub cfg: Arb5Config,
    pub scanner: OpportunityScanner,
    pub risk: RiskManager,
    pub router: ExecutionRouter,
    pub ledger: LedgerStore,
    pub positions: HashMap<String, PairPosition>,
    pub realized_pnl_usd: f64,
    unhedged_alerted_pairs: HashSet<String>,
    /// Persisted map of pairs whose hedge was deferred due to stale/missing book or disconnect-discovered fill (pair_id -> reason).
    stale_hedge_deferred: HashMap<String, String>,
    /// Cooldown map preventing immediate open->hedge-reject->flatten churn loops (R4-03).
    pair_cooldown_until_ms: HashMap<String, i64>,
    /// Last slice submission timestamp per pair key for small-slice Maker scale-in cooldown.
    pair_last_scale_in_ms: HashMap<String, i64>,
    /// Rate-limited periodic account snapshot re-check timestamp & interval (Round 4 static check).
    last_snapshot_reconcile_ms: i64,
    pub snapshot_reconcile_interval_ms: i64,
    /// Last UTC hour bucket (`now_ms / 3_600_000`) settled for simulated hourly funding in Paper mode.
    last_paper_funding_hour: Option<i64>,
    /// Rate-limiter map for repetitive risk/diagnostic events (key -> last_emitted_ms).
    event_rate_limit_ms: HashMap<String, i64>,
}

impl Arb5Engine {
    pub fn new(
        cfg: Arb5Config,
        risk: RiskManager,
        router: ExecutionRouter,
        ledger: LedgerStore,
    ) -> Self {
        Self {
            cfg,
            scanner: OpportunityScanner::new(),
            risk,
            router,
            ledger,
            positions: HashMap::new(),
            realized_pnl_usd: 0.0,
            unhedged_alerted_pairs: HashSet::new(),
            stale_hedge_deferred: HashMap::new(),
            pair_cooldown_until_ms: HashMap::new(),
            pair_last_scale_in_ms: HashMap::new(),
            last_snapshot_reconcile_ms: 0,
            snapshot_reconcile_interval_ms: 15_000,
            last_paper_funding_hour: None,
            event_rate_limit_ms: HashMap::new(),
        }
    }

    /// Returns true if a diagnostic/risk event for `key` should be emitted now (rate-limited by `interval_ms`).
    fn should_emit_rate_limited(&mut self, key: &str, now_ms: i64, interval_ms: i64) -> bool {
        if let Some(&last_ms) = self.event_rate_limit_ms.get(key) {
            if now_ms.saturating_sub(last_ms) < interval_ms {
                return false;
            }
        }
        self.event_rate_limit_ms.insert(key.to_string(), now_ms);
        true
    }

    /// Computes local signed position across all non-flat pairs for `(venue, symbol)`,
    /// substituting `override_pos` for its own `pair_id` when evaluating an in-flight working copy.
    fn local_signed_position_for(
        &self,
        venue: Venue,
        symbol: &str,
        override_pos: Option<&PairPosition>,
    ) -> f64 {
        let mut total = 0.0;
        let override_id = override_pos.map(|p| p.pair_id.as_str());
        for p in self.positions.values() {
            if override_id == Some(p.pair_id.as_str()) {
                continue;
            }
            if p.symbol == symbol && p.state != PairState::Flat {
                if p.long_venue == venue {
                    total += p.long_qty;
                }
                if p.short_venue == venue {
                    total -= p.short_qty;
                }
            }
        }
        if let Some(p) = override_pos {
            if p.symbol == symbol && p.state != PairState::Flat {
                if p.long_venue == venue {
                    total += p.long_qty;
                }
                if p.short_venue == venue {
                    total -= p.short_qty;
                }
            }
        }
        total
    }

    /// R4-01: Single canonical order-matching rule shared by BOTH pair lookup and inner order lookup.
    /// Requires matching `(venue, symbol)`. If BOTH sides provide `client_order_id`, rejects any conflict.
    /// Otherwise requires exact non-empty `exchange_order_id` match.
    fn order_matches_update(ord: &TrackedOrder, upd: &OrderUpdateEvent) -> bool {
        if ord.venue != upd.venue || ord.symbol != upd.symbol {
            return false;
        }
        if !ord.client_order_id.is_empty() && !upd.client_order_id.is_empty() {
            return ord.client_order_id == upd.client_order_id;
        }
        !ord.exchange_order_id.is_empty() && ord.exchange_order_id == upd.exchange_order_id
    }

    /// Clamps pure IEEE-754 floating-point dust (e.g. 1e-8 after subtraction) to 0.0
    /// without touching genuine sub-step residual positions (e.g. 0.1 with step=1.0).
    fn clamp_fp_dust(qty: f64, step: f64) -> f64 {
        let eps = (step.abs() * 1e-4).max(1e-7);
        if qty.abs() <= eps {
            0.0
        } else {
            qty
        }
    }

    /// Returns true if the pair has an unhedged quantity large enough to actually be hedged
    /// (i.e. >= 1 step on the lagging leg, or a completely single-legged position).
    /// Prevents sub-step fractional fill rounding dust (e.g. BULK 1.37928289 vs Lighter 1.3792
    /// with step=0.0001 -> diff 0.00008289) from triggering R4-03 emergency flattening.
    fn unhedged_is_hedgeable(pos: &PairPosition) -> bool {
        let diff = pos.unhedged_qty();
        if diff <= 1e-9 {
            return false;
        }
        if pos.long_qty <= 1e-9 || pos.short_qty <= 1e-9 {
            return true;
        }
        let lagging_step = if pos.long_qty > pos.short_qty {
            pos.short_step_size
        } else {
            pos.long_step_size
        };
        if lagging_step > 0.0 && lagging_step.is_finite() {
            diff >= lagging_step - 1e-12
        } else {
            diff > 1e-6
        }
    }

    /// Unified state machine transition rule (R2-03, R3-02, R4-02).
    fn recompute_pair_state(pos: &mut PairPosition, now_ms: i64) {
        pos.long_qty = Self::clamp_fp_dust(pos.long_qty, pos.long_step_size);
        pos.short_qty = Self::clamp_fp_dust(pos.short_qty, pos.short_step_size);
        // Normalize any fully-filled order that an exchange (e.g. BULK `working`/`partiallyFilled`)
        // reported as PartiallyFilled with cum_filled_qty == qty so it never blocks PairedActive.
        for o in &mut pos.pending_orders {
            if o.qty > 0.0
                && o.cum_filled_qty >= o.qty - 1e-9
                && o.status == OrderStatus::PartiallyFilled
            {
                o.status = OrderStatus::Filled;
            }
        }
        pos.pending_orders.retain(|o| !o.status.is_terminal());

        if pos
            .pending_orders
            .iter()
            .any(|o| matches!(o.status, OrderStatus::Unknown | OrderStatus::Submitted))
        {
            pos.state = PairState::ReconcileRequired;
            return;
        }
        if let Some(ref mk) = pos.active_maker_order {
            // R4-02: Receiptless or Unknown/Submitted active Maker MUST remain ReconcileRequired!
            if mk.exchange_order_id.is_empty()
                || matches!(mk.status, OrderStatus::Submitted | OrderStatus::Unknown)
            {
                pos.state = PairState::ReconcileRequired;
                return;
            }
            pos.state = if mk.role == OrderRole::CloseMaker {
                PairState::Closing
            } else {
                PairState::MakerResting
            };
            return;
        }
        if pos
            .pending_orders
            .iter()
            .any(|o| o.status.is_open_or_ambiguous() && o.reduce_only)
        {
            pos.state = PairState::Closing;
            return;
        }
        if pos
            .pending_orders
            .iter()
            .any(|o| o.status.is_open_or_ambiguous() && !o.reduce_only)
        {
            pos.state = PairState::HedgingTaker;
            if pos.unhedged_qty() > 1e-9 {
                pos.unhedged_since_ms.get_or_insert(now_ms);
            }
            return;
        }
        if pos.is_confirmed_flat() {
            pos.state = PairState::Flat;
            pos.unhedged_since_ms = None;
            return;
        }
        if pos.state == PairState::Closing {
            return;
        }
        if !Self::unhedged_is_hedgeable(pos) {
            pos.state = PairState::PairedActive;
            pos.unhedged_since_ms = None;
            let live_notional =
                (pos.long_qty * pos.long_entry_px).max(pos.short_qty * pos.short_entry_px);
            if live_notional > 0.0 {
                pos.target_notional_usd = live_notional;
            }
        } else {
            pos.state = PairState::HedgingTaker;
            pos.unhedged_since_ms.get_or_insert(now_ms);
        }
    }

    /// P1-4 + R2-04 + R3-01 + R4-02: Restores persisted positions, orphan tracked orders,
    /// deferred hedges, and any interrupted execution-fill fee backfills; pauses opens for ANY
    /// receiptless/unconfirmed Maker or pending order, and reconciles snapshots.
    pub async fn recover_from_storage(&mut self, now_ms: i64) -> Result<()> {
        let rec = self.ledger.load_state()?;
        self.positions = rec.positions;
        self.realized_pnl_usd = rec.realized_pnl_usd;
        self.stale_hedge_deferred = rec.deferred_hedges;

        // R2-04: Re-attach any non-terminal tracked_order not already attached to a loaded position
        for ord in rec.active_tracked_orders {
            let already_attached = self.positions.values().any(|p| {
                p.active_maker_order
                    .as_ref()
                    .map(|m| m.client_order_id == ord.client_order_id)
                    .unwrap_or(false)
                    || p.pending_orders
                        .iter()
                        .any(|po| po.client_order_id == ord.client_order_id)
            });
            if already_attached {
                continue;
            }

            self.risk
                .add_pause_reason(PauseReason::OrphanRecoveredOrder(ord.client_order_id.clone()));
            warn!(
                client_order_id = %ord.client_order_id,
                pair_id = %ord.pair_id,
                venue = %ord.venue,
                "R2-04: recovered orphan active tracked_order — re-attaching and pausing opens"
            );
            let _ = self.ledger.record_risk_event(
                now_ms,
                "STARTUP_ORPHAN_ORDER",
                &format!(
                    "cid={} pair={} venue={} status={:?}",
                    ord.client_order_id, ord.pair_id, ord.venue, ord.status
                ),
            );

            let mut pos = rec
                .positions_by_id
                .get(&ord.pair_id)
                .cloned()
                .unwrap_or_else(|| PairPosition {
                    pair_id: ord.pair_id.clone(),
                    symbol: ord.symbol.clone(),
                    category: AssetCategory::Unknown,
                    long_venue: ord.venue,
                    short_venue: ord.venue,
                    long_raw_symbol: ord.raw_symbol.clone(),
                    short_raw_symbol: ord.raw_symbol.clone(),
                    long_market_id: ord.market_id.clone(),
                    short_market_id: ord.market_id.clone(),
                    long_tick_size: ord.tick_size,
                    long_step_size: ord.step_size,
                    short_tick_size: ord.tick_size,
                    short_step_size: ord.step_size,
                    state: PairState::ReconcileRequired,
                    target_notional_usd: ord.qty * ord.price,
                    long_qty: 0.0,
                    short_qty: 0.0,
                    long_entry_px: ord.price,
                    short_entry_px: ord.price,
                    entry_basis_bps: 0.0,
                    opened_ms: ord.placed_ms,
                    updated_ms: now_ms,
                    accrued_funding_usd: 0.0,
                    realized_fees_usd: 0.0,
                    active_maker_order: None,
                    pending_orders: Vec::new(),
                    unhedged_since_ms: Some(now_ms),
                    low_carry_ticks: 0,
                });

            if matches!(ord.role, OrderRole::EntryMaker | OrderRole::CloseMaker)
                && pos.active_maker_order.is_none()
            {
                pos.active_maker_order = Some(ord);
            } else {
                pos.pending_orders.push(ord);
            }
            pos.state = PairState::ReconcileRequired;
            pos.updated_ms = now_ms;
            self.risk
                .add_pause_reason(PauseReason::PairReconcileRequired(pos.pair_id.clone()));
            let key = pos.pair_key();
            let _ = self.ledger.upsert_position(&pos);
            self.positions.insert(key, pos);
        }

        // Defense-in-depth: promote any legacy Maker order stranded in `pending_orders` back to
        // `active_maker_order`, pause opens for ANY receiptless/Submitted/Unknown order, and
        // ensure recovered unhedged non-Closing pairs without open/unknown hedge orders are queued
        // for deferred hedge convergence (never double-hedging when a hedge order is already in flight!).
        let keys: Vec<String> = self.positions.keys().cloned().collect();
        for key in keys {
            if let Some(pos) = self.positions.get_mut(&key) {
                let mut mutated = false;
                if pos.active_maker_order.is_none() {
                    if let Some(idx) = pos.pending_orders.iter().position(|o| {
                        matches!(o.role, OrderRole::EntryMaker | OrderRole::CloseMaker)
                            && o.status.is_open_or_ambiguous()
                    }) {
                        let mk = pos.pending_orders.remove(idx);
                        pos.active_maker_order = Some(mk);
                        mutated = true;
                    }
                }
                if let Some(ref mk) = pos.active_maker_order {
                    if mk.exchange_order_id.is_empty()
                        || matches!(mk.status, OrderStatus::Submitted | OrderStatus::Unknown)
                    {
                        pos.state = PairState::ReconcileRequired;
                        mutated = true;
                        self.risk.add_pause_reason(PauseReason::PendingOrderUnconfirmed(
                            mk.client_order_id.clone(),
                        ));
                        self.risk.add_pause_reason(PauseReason::PairReconcileRequired(
                            pos.pair_id.clone(),
                        ));
                    }
                }
                if pos.state == PairState::ReconcileRequired {
                    self.risk
                        .add_pause_reason(PauseReason::PairReconcileRequired(pos.pair_id.clone()));
                }
                for o in &pos.pending_orders {
                    if o.status.is_open_or_ambiguous() {
                        self.risk.add_pause_reason(PauseReason::PendingOrderUnconfirmed(
                            o.client_order_id.clone(),
                        ));
                    }
                }
                if pos.state != PairState::Closing
                    && pos.state != PairState::Flat
                    && Self::unhedged_is_hedgeable(pos)
                    && !Self::has_any_open_hedge_order(pos)
                {
                    let (h_venue, h_side) = if pos.long_qty > pos.short_qty {
                        (pos.short_venue, Side::Sell)
                    } else {
                        (pos.long_venue, Side::Buy)
                    };
                    if !Self::has_unknown_hedge_order(pos, h_venue, h_side)
                        && Self::in_flight_hedge_qty(pos, h_venue, h_side) <= 1e-12
                    {
                        self.stale_hedge_deferred
                            .entry(pos.pair_id.clone())
                            .or_insert_with(|| "recovered_unhedged".to_string());
                        pos.unhedged_since_ms.get_or_insert(now_ms);
                        mutated = true;
                    }
                }
                if mutated {
                    let snap = pos.clone();
                    let _ = self.ledger.upsert_position(&snap);
                }
            }
        }

        // Remove deferred_hedges entries for positions that are no longer active/unhedged.
        let valid_pair_ids: HashSet<String> = self
            .positions
            .values()
            .filter(|p| p.state != PairState::Flat && Self::unhedged_is_hedgeable(p))
            .map(|p| p.pair_id.clone())
            .collect();
        self.stale_hedge_deferred
            .retain(|pid, _| valid_pair_ids.contains(pid));

        // Converge any execution-fill fee backfills persisted before a crash that did not finish
        // updating `orders` / `positions` / `realized_pnl_usd`.
        let _ = self.reconcile_pending_execution_fill_fees(now_ms)?;

        self.reconcile_account_snapshots(now_ms).await;
        Ok(())
    }

    /// Queries all live venue account snapshots and updates ONLY account-level `PauseReason`s (R3-01).
    pub async fn reconcile_account_snapshots(&mut self, now_ms: i64) {
        self.last_snapshot_reconcile_ms = now_ms;
        let snapshots = self.router.query_all_snapshots().await;
        for (venue, res) in snapshots {
            match res {
                Ok(snap) => {
                    self.risk.clear_venue_account_pause_reasons(venue);

                    if let Some(equity) = snap.equity_usd {
                        let avail = snap.available_margin_usd.unwrap_or(equity);
                        let venue_notional: f64 = self
                            .positions
                            .values()
                            .filter(|p| p.state != PairState::Flat)
                            .map(|p| {
                                let mut n = 0.0;
                                if p.long_venue == venue {
                                    n += p.long_qty * p.long_entry_px;
                                }
                                if p.short_venue == venue {
                                    n += p.short_qty * p.short_entry_px;
                                }
                                n
                            })
                            .sum();
                        let level = self.risk.update_venue_margin(
                            venue,
                            equity,
                            avail,
                            venue_notional,
                            now_ms,
                        );
                        if level != MarginGuardLevel::Normal {
                            warn!(
                                %venue,
                                ?level,
                                equity,
                                avail,
                                venue_notional,
                                "per-venue margin guard elevated"
                            );
                        }
                    }

                    let mut all_syms: HashSet<String> = snap.positions.keys().cloned().collect();
                    for p in self.positions.values().filter(|p| p.state != PairState::Flat) {
                        if p.long_venue == venue || p.short_venue == venue {
                            all_syms.insert(p.symbol.clone());
                        }
                    }
                    for sym in all_syms {
                        let venue_signed = snap.positions.get(&sym).copied().unwrap_or(0.0);
                        let local_signed: f64 = self
                            .positions
                            .values()
                            .filter(|p| p.symbol == sym && p.state != PairState::Flat)
                            .map(|p| {
                                let mut s = 0.0;
                                if p.long_venue == venue {
                                    s += p.long_qty;
                                }
                                if p.short_venue == venue {
                                    s -= p.short_qty;
                                }
                                s
                            })
                            .sum();
                        if (venue_signed - local_signed).abs() > 1e-6 {
                            let rl_key = format!("reconcile_mismatch:{venue}:{sym}");
                            if self.should_emit_rate_limited(&rl_key, now_ms, EVENT_LOG_RATE_LIMIT_MS) {
                                warn!(
                                    %venue,
                                    %sym,
                                    venue_signed,
                                    local_signed,
                                    "bidirectional position mismatch — pausing new opens"
                                );
                                let _ = self.ledger.record_risk_event(
                                    now_ms,
                                    "STARTUP_RECONCILE_MISMATCH",
                                    &format!(
                                        "venue={venue} sym={sym} venue={venue_signed} local={local_signed}"
                                    ),
                                );
                            }
                            self.risk.add_pause_reason(PauseReason::AccountPositionMismatch {
                                venue,
                                symbol: sym,
                            });
                        }
                    }
                    for oid in &snap.open_order_ids {
                        let tracked = self.positions.values().any(|p| {
                            p.active_maker_order
                                .as_ref()
                                .map(|m| order_matches_snapshot_open_id(m, venue, oid, &snap))
                                .unwrap_or(false)
                                || p.pending_orders
                                    .iter()
                                    .any(|o| order_matches_snapshot_open_id(o, venue, oid, &snap))
                        });
                        if !tracked {
                            let rl_key = format!("untracked_open:{venue}:{oid}");
                            if self.should_emit_rate_limited(&rl_key, now_ms, EVENT_LOG_RATE_LIMIT_MS) {
                                warn!(
                                    %venue,
                                    oid = %oid,
                                    "untracked open order found on venue — pausing new opens"
                                );
                                let _ = self.ledger.record_risk_event(
                                    now_ms,
                                    "STARTUP_UNTRACKED_OPEN_ORDER",
                                    &format!("venue={venue} oid={oid}"),
                                );
                            }
                            self.risk.add_pause_reason(PauseReason::AccountUntrackedOpenOrder {
                                venue,
                                order_id: oid.clone(),
                            });
                        }
                    }
                }
                Err(e) => {
                    let rl_key = format!("snapshot_err:{venue}");
                    if self.should_emit_rate_limited(&rl_key, now_ms, EVENT_LOG_RATE_LIMIT_MS) {
                        warn!(%venue, error = %e, "account snapshot query failed — pausing new opens");
                        let _ = self.ledger.record_risk_event(
                            now_ms,
                            "STARTUP_SNAPSHOT_ERROR",
                            &format!("venue={venue} err={e}"),
                        );
                    }
                    self.risk
                        .add_pause_reason(PauseReason::AccountSnapshotFailed(venue));
                }
            }
        }
    }

    fn new_client_order_id(pair_id: &str, tag: &str) -> String {
        let short_pair = pair_id.trim_start_matches("arb5-");
        let uniq = &Uuid::new_v4().to_string()[..8];
        format!("arb5-{short_pair}-{tag}-{uniq}")
    }

    fn record_order_or_halt(&mut self, req: &OrderRequest, ack: &OrderAck, now_ms: i64) {
        if let Err(e) = self.ledger.record_order(req, ack) {
            error!(
                client_order_id = %req.client_order_id,
                venue = %req.venue,
                error = %e,
                "CRITICAL: SQLite record_order failed — halting new opens"
            );
            self.risk.halted = true;
            self.risk.halt_reason = Some(format!("ledger_record_order_error: {e}"));
            let _ = self
                .ledger
                .record_risk_event(now_ms, "LEDGER_PERSIST_ERROR", &e.to_string());
        }
    }

    fn persist_atomic_or_halt(
        &mut self,
        pos: &PairPosition,
        ord: Option<&TrackedOrder>,
        now_ms: i64,
    ) {
        if let Err(e) = self.ledger.save_state_and_deferred_atomic(
            pos,
            ord,
            self.realized_pnl_usd,
            &self.stale_hedge_deferred,
        ) {
            error!(
                pair_id = %pos.pair_id,
                error = %e,
                "CRITICAL: atomic SQLite persist failed — halting new opens"
            );
            self.risk.halted = true;
            self.risk.halt_reason = Some(format!("ledger_persist_error: {e}"));
            let _ = self
                .ledger
                .record_risk_event(now_ms, "LEDGER_PERSIST_ERROR", &e.to_string());
        }
    }

    pub fn apply_funding_settlement(&mut self, s: FundingSettlement) -> Result<bool> {
        let new_realized = self.realized_pnl_usd + s.amount_usd;
        let candidate_pos = self
            .positions
            .values()
            .find(|p| p.pair_id == s.pair_id)
            .cloned()
            .map(|mut p| {
                p.accrued_funding_usd += s.amount_usd;
                p.updated_ms = p.updated_ms.max(s.ts_ms);
                p
            });

        let applied = self.ledger.apply_funding_settlement_atomic(
            &s,
            new_realized,
            candidate_pos.as_ref(),
        )?;
        if !applied {
            return Ok(false);
        }
        self.realized_pnl_usd = new_realized;
        if let Some(updated) = candidate_pos {
            self.positions.insert(updated.pair_key(), updated);
        }
        Ok(true)
    }

    /// Processes a venue funding history batch row-by-row so a single unattributable
    /// payment (e.g. ambiguous allocation or future timestamp) cannot abort subsequent
    /// valid settlements in the same batch. Systemic ledger/SQLite write failures still
    /// abort immediately to avoid inconsistent state.
    pub fn ingest_funding_batch(
        &mut self,
        venue: Venue,
        since_ms: i64,
        rows: Vec<Payment>,
        now_ms: i64,
    ) -> Result<FundingBatchReport> {
        let candidates = self.ledger.settlement_candidates(since_ms)?;
        let mut report = FundingBatchReport::default();
        for row in rows {
            let row_id = row.id().to_owned();
            let row_market = row.market().to_owned();
            let row_ts = row.ts_ms();
            match row.attribute(venue, &candidates, now_ms) {
                Ok(Some(payment)) => match self.apply_funding_settlement(payment) {
                    Ok(true) => {
                        report.applied += 1;
                        info!(%venue, settlement_id = %row_id, "account funding settlement applied");
                    }
                    Ok(false) => {
                        report.duplicates += 1;
                    }
                    Err(err) => {
                        error!(
                            %venue,
                            settlement_id = %row_id,
                            market = %row_market,
                            ts_ms = row_ts,
                            %err,
                            "systemic ledger persistence failure while applying funding settlement; aborting batch"
                        );
                        let _ = self.ledger.record_risk_event(
                            now_ms,
                            "FUNDING_SETTLEMENT_ERROR",
                            &format!(
                                "venue={venue} settlement_id={row_id} market={row_market} ts_ms={row_ts} err={err}"
                            ),
                        );
                        return Err(err);
                    }
                },
                Ok(None) => {
                    report.unmatched += 1;
                }
                Err(err) => {
                    report.attribution_errors += 1;
                    warn!(
                        %venue,
                        settlement_id = %row_id,
                        market = %row_market,
                        ts_ms = row_ts,
                        %err,
                        "skipping unattributable funding row; continuing batch"
                    );
                    let _ = self.ledger.record_risk_event(
                        now_ms,
                        "FUNDING_ATTRIBUTION_ERROR",
                        &format!(
                            "venue={venue} settlement_id={row_id} market={row_market} ts_ms={row_ts} err={err}"
                        ),
                    );
                }
            }
        }
        Ok(report)
    }

    /// Reconciles persisted `execution_fills` against one strategy order (`orders`, in-memory
    /// `TrackedOrder`, `positions`, `realized_pnl_usd`) idempotently without double-counting or
    /// premature `Missing -> Reported` completion on non-terminal/partial orders.
    fn reconcile_order_execution_fills(
        &mut self,
        venue: Venue,
        oid: &str,
        now_ms: i64,
        report: &mut ExecutionFillBatchReport,
    ) -> Result<()> {
        let Some(order_rec) = self.ledger.find_order_by_exchange_id(venue, oid)? else {
            return Ok(());
        };
        let agg = self.ledger.aggregate_execution_fills_for_order(venue, oid)?;
        if agg.fill_count == 0 {
            return Ok(());
        }

        // Check in-memory TrackedOrder (if still active/pending) so live polling and backfill
        // share one authoritative accounted fee baseline regardless of arrival order!
        let mut live_ord_loc: Option<(String, bool, usize, f64, FeeStatus)> = None;
        for (k, p) in &self.positions {
            if let Some(ref mk) = p.active_maker_order {
                if mk.client_order_id == order_rec.client_order_id {
                    live_ord_loc = Some((k.clone(), true, 0, mk.cum_fee_usd, mk.fee_status));
                    break;
                }
            }
            if let Some((idx, po)) = p
                .pending_orders
                .iter()
                .enumerate()
                .find(|(_, o)| o.client_order_id == order_rec.client_order_id)
            {
                live_ord_loc = Some((k.clone(), false, idx, po.cum_fee_usd, po.fee_status));
                break;
            }
        }

        let is_order_terminal = matches!(
            order_rec.status.as_str(),
            "Filled" | "Cancelled" | "Rejected"
        );
        let qty_covered = is_order_terminal
            && order_rec.filled_qty > 1e-12
            && (agg.total_qty - order_rec.filled_qty).abs() <= 1e-6;
        let fills_complete = agg.missing_fee_fills == 0 && qty_covered;

        let accounted_fee = order_rec
            .fee_usd
            .max(0.0)
            .max(live_ord_loc.as_ref().map(|x| x.3.max(0.0)).unwrap_or(0.0));
        let effective_order_fee_status = match (
            order_rec.fee_status,
            live_ord_loc.as_ref().map(|x| x.4),
        ) {
            (FeeStatus::Missing, Some(FeeStatus::Missing)) | (FeeStatus::Missing, None) => {
                FeeStatus::Missing
            }
            (FeeStatus::Missing, Some(other)) => other,
            (other, _) => other,
        };

        if effective_order_fee_status != FeeStatus::Missing {
            // Order already had a non-missing fee; only apply positive incremental delta if the
            // order is NOT yet terminal/complete and fills grew beyond accounted_fee, or alert
            // when complete fills disagree with the recorded final fee.
            if !is_order_terminal && agg.reported_fee_usd > accounted_fee + 1e-9 {
                let delta_fee = agg.reported_fee_usd - accounted_fee;
                let new_order_fee = accounted_fee + delta_fee;
                let new_realized = self.realized_pnl_usd - delta_fee;
                let mut updated_pos_key: Option<String> = None;
                let mut updated_pos = order_rec
                    .pair_id
                    .as_deref()
                    .and_then(|pid| {
                        self.positions
                            .iter()
                            .find(|(_, p)| p.pair_id == pid)
                            .map(|(k, p)| (k.clone(), p.clone()))
                    })
                    .map(|(k, mut p)| {
                        p.realized_fees_usd += delta_fee;
                        p.updated_ms = p.updated_ms.max(now_ms);
                        updated_pos_key = Some(k);
                        p
                    });
                let mut updated_tracked: Option<TrackedOrder> = None;
                if let Some((ref k, is_mk, idx, _, _)) = live_ord_loc {
                    let target_pos = if updated_pos_key.as_deref() == Some(k.as_str()) {
                        updated_pos.as_mut()
                    } else {
                        updated_pos = self.positions.get(k).cloned();
                        updated_pos_key = Some(k.clone());
                        if let Some(ref mut p) = updated_pos {
                            p.realized_fees_usd += delta_fee;
                            p.updated_ms = p.updated_ms.max(now_ms);
                        }
                        updated_pos.as_mut()
                    };
                    if let Some(p) = target_pos {
                        let ord_ref = if is_mk {
                            p.active_maker_order.as_mut()
                        } else {
                            p.pending_orders.get_mut(idx)
                        };
                        if let Some(o) = ord_ref {
                            o.cum_fee_usd = o.cum_fee_usd.max(new_order_fee);
                            o.updated_ms = o.updated_ms.max(now_ms);
                            updated_tracked = Some(o.clone());
                        }
                    }
                }
                self.ledger.apply_order_fee_backfill_atomic(
                    &order_rec.client_order_id,
                    new_order_fee,
                    FeeStatus::Missing,
                    new_realized,
                    updated_pos.as_ref(),
                    updated_tracked.as_ref(),
                )?;
                self.realized_pnl_usd = new_realized;
                if let (Some(k), Some(p)) = (updated_pos_key, updated_pos) {
                    self.positions.insert(k, p);
                }
                report.order_fees_backfilled += 1;
                report.fee_delta_usd += delta_fee;
            } else if fills_complete && (agg.reported_fee_usd - accounted_fee).abs() > 1e-6 {
                report.conflicts += 1;
                warn!(
                    %venue,
                    order_id = %oid,
                    recorded_fee = accounted_fee,
                    fills_fee = agg.reported_fee_usd,
                    "order fee conflicts with complete execution fills"
                );
                let _ = self.ledger.record_risk_event(
                    now_ms,
                    "FILL_FEE_CONFLICT",
                    &format!(
                        "venue={venue} order_id={oid} order_fee={:.8} fills_fee={:.8}",
                        accounted_fee, agg.reported_fee_usd
                    ),
                );
            }
            return Ok(());
        }

        // Order previously had Missing fee: apply ONLY the incremental delta above accounted_fee,
        // and ONLY upgrade `fee_status` out of `Missing` once the order is terminal AND all filled
        // quantity is covered by non-missing fills!
        let delta_fee = (agg.reported_fee_usd - accounted_fee).max(0.0);
        let new_fee_status = if fills_complete {
            if agg.reported_fee_usd > 1e-12 || agg.reported_fee_fills > 0 {
                FeeStatus::Reported
            } else {
                FeeStatus::ConfirmedZero
            }
        } else {
            FeeStatus::Missing
        };
        if delta_fee <= 1e-12 && new_fee_status == order_rec.fee_status {
            return Ok(());
        }

        let new_order_fee = accounted_fee + delta_fee;
        let new_realized = self.realized_pnl_usd - delta_fee;
        let mut updated_pos_key: Option<String> = None;
        let mut updated_pos = order_rec
            .pair_id
            .as_deref()
            .and_then(|pid| {
                self.positions
                    .iter()
                    .find(|(_, p)| p.pair_id == pid)
                    .map(|(k, p)| (k.clone(), p.clone()))
            })
            .map(|(k, mut p)| {
                p.realized_fees_usd += delta_fee;
                p.updated_ms = p.updated_ms.max(now_ms);
                updated_pos_key = Some(k);
                p
            });
        let mut updated_tracked: Option<TrackedOrder> = None;
        if let Some((ref k, is_mk, idx, _, _)) = live_ord_loc {
            let target_pos = if updated_pos_key.as_deref() == Some(k.as_str()) {
                updated_pos.as_mut()
            } else {
                updated_pos = self.positions.get(k).cloned();
                updated_pos_key = Some(k.clone());
                if let Some(ref mut p) = updated_pos {
                    p.realized_fees_usd += delta_fee;
                    p.updated_ms = p.updated_ms.max(now_ms);
                }
                updated_pos.as_mut()
            };
            if let Some(p) = target_pos {
                let ord_ref = if is_mk {
                    p.active_maker_order.as_mut()
                } else {
                    p.pending_orders.get_mut(idx)
                };
                if let Some(o) = ord_ref {
                    o.cum_fee_usd = o.cum_fee_usd.max(new_order_fee);
                    if new_fee_status != FeeStatus::Missing {
                        o.fee_status = new_fee_status;
                    }
                    o.updated_ms = o.updated_ms.max(now_ms);
                    updated_tracked = Some(o.clone());
                }
            }
        }

        self.ledger.apply_order_fee_backfill_atomic(
            &order_rec.client_order_id,
            new_order_fee,
            new_fee_status,
            new_realized,
            updated_pos.as_ref(),
            updated_tracked.as_ref(),
        )?;
        self.realized_pnl_usd = new_realized;
        if let (Some(k), Some(p)) = (updated_pos_key, updated_pos) {
            self.positions.insert(k, p);
        }
        report.order_fees_backfilled += 1;
        report.fee_delta_usd += delta_fee;
        Ok(())
    }

    /// Reconciles all persisted `(venue, order_id)` fill sets against strategy orders on startup
    /// so a crash between `upsert_execution_fill_atomic` and `apply_order_fee_backfill_atomic`
    /// always converges cleanly without losing or double-deducting fees.
    pub fn reconcile_pending_execution_fill_fees(
        &mut self,
        now_ms: i64,
    ) -> Result<ExecutionFillBatchReport> {
        let mut report = ExecutionFillBatchReport::default();
        let pairs = self.ledger.list_execution_fill_orders()?;
        for (venue, oid) in pairs {
            self.reconcile_order_execution_fills(venue, &oid, now_ms, &mut report)?;
        }
        Ok(report)
    }

    /// Ingests live exchange execution fills deduplicated by `(venue, fill_id)`, upgrades any
    /// previously `Missing`-fee fills and strategy orders atomically into `realized_pnl_usd`,
    /// `positions`, and `orders`, and alerts on conflicting fill or fee values without silent overwrite.
    pub fn ingest_execution_fills(
        &mut self,
        venue: Venue,
        fills: Vec<ExecutionFill>,
        now_ms: i64,
    ) -> Result<ExecutionFillBatchReport> {
        let mut report = ExecutionFillBatchReport::default();
        let mut touched_order_ids: HashSet<String> = HashSet::new();
        let mut max_exec_ts_ms: i64 = 0;

        for fill in fills {
            if fill.venue != venue
                || fill.fill_id.trim().is_empty()
                || !fill.qty.is_finite()
                || fill.qty <= 0.0
                || !fill.price.is_finite()
                || fill.price <= 0.0
            {
                continue;
            }
            if fill.executed_ts_ms > max_exec_ts_ms {
                max_exec_ts_ms = fill.executed_ts_ms;
            }
            match self.ledger.upsert_execution_fill_atomic(&fill)? {
                ExecutionFillUpsertOutcome::Inserted => {
                    report.inserted += 1;
                    if !fill.order_id.trim().is_empty() {
                        touched_order_ids.insert(fill.order_id.clone());
                    }
                }
                ExecutionFillUpsertOutcome::FeeUpgraded { .. } => {
                    report.fee_upgraded += 1;
                    if !fill.order_id.trim().is_empty() {
                        touched_order_ids.insert(fill.order_id.clone());
                    }
                }
                ExecutionFillUpsertOutcome::DuplicateUnchanged => {
                    report.duplicates += 1;
                    // Also re-check order-level accounting on DuplicateUnchanged so crash recovery
                    // or late-created orders converge even when the fill row already existed!
                    if !fill.order_id.trim().is_empty() {
                        touched_order_ids.insert(fill.order_id.clone());
                    }
                }
                ExecutionFillUpsertOutcome::Conflict { reason } => {
                    report.conflicts += 1;
                    warn!(
                        %venue,
                        fill_id = %fill.fill_id,
                        order_id = %fill.order_id,
                        %reason,
                        "execution fill conflict detected — refusing silent overwrite"
                    );
                    let _ = self.ledger.record_risk_event(
                        now_ms,
                        "FILL_FEE_CONFLICT",
                        &format!(
                            "venue={venue} fill_id={} order_id={} {reason}",
                            fill.fill_id, fill.order_id
                        ),
                    );
                }
            }
        }

        let mut sorted_oids: Vec<String> = touched_order_ids.into_iter().collect();
        sorted_oids.sort();
        for oid in sorted_oids {
            self.reconcile_order_execution_fills(venue, &oid, now_ms, &mut report)?;
        }

        if max_exec_ts_ms > 0 {
            let _ = self.ledger.save_fill_watermark_ms(venue, max_exec_ts_ms);
        }

        Ok(report)
    }

    fn in_flight_hedge_qty(pos: &PairPosition, hedge_venue: Venue, hedge_side: Side) -> f64 {
        pos.pending_orders
            .iter()
            .filter(|o| {
                o.venue == hedge_venue
                    && o.side == hedge_side
                    && !o.reduce_only
                    && o.status.is_open_or_ambiguous()
            })
            .map(|o| (o.qty - o.cum_filled_qty).max(0.0))
            .sum()
    }

    fn has_unknown_hedge_order(pos: &PairPosition, hedge_venue: Venue, hedge_side: Side) -> bool {
        pos.pending_orders.iter().any(|o| {
            o.venue == hedge_venue
                && o.side == hedge_side
                && !o.reduce_only
                && matches!(o.status, OrderStatus::Unknown | OrderStatus::Submitted)
        })
    }

    fn has_any_open_hedge_order(pos: &PairPosition) -> bool {
        pos.pending_orders
            .iter()
            .any(|o| !o.reduce_only && o.role == OrderRole::HedgeTaker && o.status.is_open_or_ambiguous())
    }

    /// Detects out-of-order / regressive order snapshots (shrinking cumulative filled qty,
    /// shrinking non-missing cumulative fee, or terminal `Filled` with zero fill qty) that MUST
    /// NEVER be allowed to detach an active order or silently overwrite tracked state.
    fn detect_regressive_update(ord: &TrackedOrder, upd: &OrderUpdateEvent) -> Option<String> {
        if upd.cum_filled_qty + 1e-12 < ord.cum_filled_qty {
            return Some(format!(
                "regressive_filled_qty prev={:.8} incoming={:.8} status={:?}",
                ord.cum_filled_qty, upd.cum_filled_qty, upd.status
            ));
        }
        if upd.fee_status != FeeStatus::Missing
            && ord.fee_status != FeeStatus::Missing
            && upd.cum_fee_usd + 1e-9 < ord.cum_fee_usd
        {
            return Some(format!(
                "regressive_fee_usd prev={:.8} incoming={:.8} status={:?}",
                ord.cum_fee_usd, upd.cum_fee_usd, upd.status
            ));
        }
        if upd.status == OrderStatus::Filled && upd.cum_filled_qty <= 1e-12 && ord.qty > 1e-12 {
            return Some(format!(
                "terminal_filled_without_qty expected_qty={:.8} incoming_qty={:.8}",
                ord.qty, upd.cum_filled_qty
            ));
        }
        None
    }

    fn compute_incremental_fill(ord: &mut TrackedOrder, upd: &OrderUpdateEvent) -> (f64, f64, f64) {
        let prev_qty = ord.cum_filled_qty;
        let prev_notional = if ord.cum_filled_notional > 0.0 || prev_qty == 0.0 {
            ord.cum_filled_notional
        } else {
            prev_qty * ord.avg_fill_px
        };
        let new_cum_qty = upd.cum_filled_qty.min(ord.qty).max(prev_qty);
        let delta_qty = (new_cum_qty - prev_qty).max(0.0);
        let delta_fee = (upd.cum_fee_usd - ord.cum_fee_usd).max(0.0);
        ord.cum_fee_usd = upd.cum_fee_usd.max(ord.cum_fee_usd);
        if delta_qty > 1e-12 {
            // A newly discovered fill with omitted fee MUST degrade `ord.fee_status` to `Missing`
            // rather than retaining an earlier resting `ConfirmedZero`!
            if upd.fee_status == FeeStatus::Missing {
                ord.fee_status = FeeStatus::Missing;
            } else if ord.fee_status != FeeStatus::Missing || prev_qty <= 1e-12 {
                ord.fee_status =
                    if ord.cum_fee_usd > 1e-12 || upd.fee_status == FeeStatus::Reported {
                        FeeStatus::Reported
                    } else {
                        FeeStatus::ConfirmedZero
                    };
            }
        } else if upd.fee_status != FeeStatus::Missing {
            ord.fee_status = if ord.cum_fee_usd > 1e-12 || upd.fee_status == FeeStatus::Reported {
                FeeStatus::Reported
            } else {
                FeeStatus::ConfirmedZero
            };
        }

        if delta_qty > 1e-12 {
            let new_cum_notional = if upd.avg_fill_px > 0.0 {
                new_cum_qty * upd.avg_fill_px
            } else {
                prev_notional + delta_qty * ord.price
            };
            let delta_notional = (new_cum_notional - prev_notional).max(0.0);
            let inc_px = if delta_notional > 1e-12 {
                delta_notional / delta_qty
            } else if upd.avg_fill_px > 0.0 {
                upd.avg_fill_px
            } else {
                ord.price
            };
            ord.cum_filled_qty = new_cum_qty;
            ord.cum_filled_notional = new_cum_notional;
            ord.avg_fill_px = new_cum_notional / new_cum_qty;
            (delta_qty, inc_px, delta_fee)
        } else {
            (0.0, 0.0, delta_fee)
        }
    }

    /// Processes order updates idempotently using unified strict `(venue, symbol, cid/oid)` matching (R4-01)
    /// and unified StopLoss reduce-only policy (R4-04).
    pub async fn on_order_update(
        &mut self,
        upd: OrderUpdateEvent,
        state: &MarketState,
    ) -> Result<()> {
        // R4-01: Collect ALL matches across all positions using the SINGLE canonical matcher
        let mut matches: Vec<(String, bool, usize)> = Vec::new();
        for (k, p) in &self.positions {
            if let Some(ref mk) = p.active_maker_order {
                if Self::order_matches_update(mk, &upd) {
                    matches.push((k.clone(), true, 0));
                }
            }
            for (idx, po) in p.pending_orders.iter().enumerate() {
                if Self::order_matches_update(po, &upd) {
                    matches.push((k.clone(), false, idx));
                }
            }
        }

        if matches.is_empty() {
            return Ok(());
        }
        if matches.len() > 1 {
            error!(
                venue = %upd.venue,
                symbol = %upd.symbol,
                cid = %upd.client_order_id,
                oid = %upd.exchange_order_id,
                count = matches.len(),
                "R4-01: ambiguous order update matched multiple tracked orders — pausing opens and refusing write"
            );
            let _ = self.ledger.record_risk_event(
                upd.ts_ms,
                "AMBIGUOUS_ORDER_UPDATE",
                &format!(
                    "venue={} sym={} cid={} oid={} matches={}",
                    upd.venue, upd.symbol, upd.client_order_id, upd.exchange_order_id, matches.len()
                ),
            );
            self.risk.add_pause_reason(PauseReason::PendingOrderUnconfirmed(
                format!("{}:{}:{}", upd.venue, upd.symbol, upd.exchange_order_id),
            ));
            return Ok(());
        }

        let (key, is_maker, pending_idx) = matches.remove(0);
        let mut pos = self.positions.get(&key).cloned().unwrap();

        if is_maker {
            let mut mk = pos.active_maker_order.clone().unwrap();
            let mk_cid = mk.client_order_id.clone();
            if let Some(reg_reason) = Self::detect_regressive_update(&mk, &upd) {
                warn!(
                    pair_id = %pos.pair_id,
                    venue = %mk.venue,
                    cid = %mk.client_order_id,
                    oid = %mk.exchange_order_id,
                    reason = %reg_reason,
                    "stale or conflicting order update rejected; retaining active Maker in ReconcileRequired"
                );
                let rl_key = format!("stale_ord_upd:{}:{}", mk.client_order_id, reg_reason);
                if self.should_emit_rate_limited(&rl_key, upd.ts_ms, EVENT_LOG_RATE_LIMIT_MS) {
                    let _ = self.ledger.record_risk_event(
                        upd.ts_ms,
                        "STALE_OR_CONFLICTING_ORDER_UPDATE",
                        &format!(
                            "pair={} venue={} cid={} oid={} {reg_reason}",
                            pos.pair_id, mk.venue, mk.client_order_id, mk.exchange_order_id
                        ),
                    );
                }
                mk.cancel_verify_clean_count = 0;
                mk.updated_ms = upd.ts_ms;
                pos.active_maker_order = Some(mk.clone());
                pos.state = PairState::ReconcileRequired;
                self.risk
                    .add_pause_reason(PauseReason::PendingOrderUnconfirmed(mk_cid));
                self.risk
                    .add_pause_reason(PauseReason::PairReconcileRequired(pos.pair_id.clone()));
                self.positions.insert(key, pos.clone());
                self.persist_atomic_or_halt(&pos, Some(&mk), upd.ts_ms);
                return Ok(());
            }
            let (delta_fill, inc_px, delta_fee) = Self::compute_incremental_fill(&mut mk, &upd);
            if !upd.exchange_order_id.is_empty() {
                mk.exchange_order_id = upd.exchange_order_id.clone();
            }
            if !mk.status.is_terminal() {
                mk.status = upd.status;
                if upd.status != OrderStatus::Unknown {
                    mk.cancel_verify_clean_count = 0;
                }
            }
            mk.updated_ms = upd.ts_ms;

            if mk.role == OrderRole::CloseMaker {
                if delta_fill > 1e-12 {
                    self.apply_close_fill(
                        &mut pos, mk.venue, mk.side, delta_fill, inc_px, delta_fee,
                    );
                } else if delta_fee > 1e-12 {
                    pos.realized_fees_usd += delta_fee;
                    self.realized_pnl_usd -= delta_fee;
                }

                let opp_venue = if mk.venue == pos.long_venue {
                    pos.short_venue
                } else {
                    pos.long_venue
                };
                let opp_side = if opp_venue == pos.long_venue {
                    Side::Sell
                } else {
                    Side::Buy
                };
                let opp_rem = if opp_venue == pos.long_venue {
                    pos.long_qty
                } else {
                    pos.short_qty
                };
                // Reserve the outstanding remainder even when the IOC acknowledgement is lost.
                let reserved: f64 = pos.pending_orders.iter()
                    .filter(|o| o.reduce_only && o.venue == opp_venue && o.status.is_open_or_ambiguous())
                    .map(|o| (o.qty - o.cum_filled_qty).max(0.0)).sum();
                let maker_rem = if mk.venue == pos.long_venue { pos.long_qty } else { pos.short_qty };
                let to_close = ((mk.cum_filled_qty - mk.hedged_qty).min(opp_rem - maker_rem)
                    - reserved).max(0.0);

                if mk.status.is_terminal() {
                    self.risk.clear_order_pause_reasons(&mk.client_order_id);
                    pos.active_maker_order = None;
                } else {
                    if !mk.exchange_order_id.is_empty()
                        && !matches!(mk.status, OrderStatus::Submitted | OrderStatus::Unknown)
                    {
                        self.risk.clear_order_pause_reasons(&mk.client_order_id);
                    }
                    pos.active_maker_order = Some(mk.clone());
                }

                Self::recompute_pair_state(&mut pos, upd.ts_ms);
                if pos.state != PairState::ReconcileRequired {
                    self.risk.clear_pair_reconcile_pause(&pos.pair_id);
                }
                self.positions.insert(key.clone(), pos.clone());
                self.persist_atomic_or_halt(&pos, Some(&mk), upd.ts_ms);

                if to_close > 1e-9 {
                    let opp_before = if opp_venue == pos.long_venue {
                        pos.long_qty
                    } else {
                        pos.short_qty
                    };
                    let outcome = self
                        .close_leg_ioc(&mut pos, opp_venue, opp_side, to_close, state, upd.ts_ms)
                        .await;
                    let opp_after = if opp_venue == pos.long_venue {
                        pos.long_qty
                    } else {
                        pos.short_qty
                    };
                    let closed_delta = (opp_before - opp_after).max(0.0);
                    if closed_delta > 1e-12 {
                        if let Some(cur_mk) = pos.active_maker_order.as_mut() {
                            if cur_mk.client_order_id == mk_cid {
                                cur_mk.hedged_qty += closed_delta;
                                cur_mk.updated_ms = upd.ts_ms;
                            }
                        }
                    }
                    if matches!(outcome, LegCloseOutcome::Ambiguous(_)) {
                        pos.state = PairState::ReconcileRequired;
                        self.risk
                            .add_pause_reason(PauseReason::PairReconcileRequired(pos.pair_id.clone()));
                    } else {
                        Self::recompute_pair_state(&mut pos, upd.ts_ms);
                        if pos.state != PairState::ReconcileRequired {
                            self.risk.clear_pair_reconcile_pause(&pos.pair_id);
                        }
                    }
                    let live_mk = pos.active_maker_order.clone();
                    self.positions.insert(key, pos.clone());
                    self.persist_atomic_or_halt(&pos, live_mk.as_ref(), upd.ts_ms);
                }
                return Ok(());
            }

            if delta_fill > 1e-12 {
                self.apply_entry_fill(
                    &mut pos, mk.venue, mk.side, delta_fill, inc_px, delta_fee, upd.ts_ms,
                );
            } else if delta_fee > 1e-12 {
                pos.realized_fees_usd += delta_fee;
                self.realized_pnl_usd -= delta_fee;
            }

            let hedge_venue = if mk.venue == pos.long_venue {
                pos.short_venue
            } else {
                pos.long_venue
            };
            let hedge_side = if hedge_venue == pos.long_venue {
                Side::Buy
            } else {
                Side::Sell
            };

            let in_flight = Self::in_flight_hedge_qty(&pos, hedge_venue, hedge_side);
            let has_unknown_hedge = Self::has_unknown_hedge_order(&pos, hedge_venue, hedge_side);
            let to_hedge = (mk.cum_filled_qty - mk.hedged_qty - in_flight).max(0.0);

            // R4-02: If a receiptless Submitted order resolved to Resting with a real exchange_order_id, clear its unconfirmed pause!
            if mk.status.is_terminal() {
                self.risk.clear_order_pause_reasons(&mk.client_order_id);
                pos.active_maker_order = None;
            } else {
                if !mk.exchange_order_id.is_empty()
                    && !matches!(mk.status, OrderStatus::Submitted | OrderStatus::Unknown)
                {
                    self.risk.clear_order_pause_reasons(&mk.client_order_id);
                }
                pos.active_maker_order = Some(mk.clone());
            }

            Self::recompute_pair_state(&mut pos, upd.ts_ms);
            if pos.state != PairState::ReconcileRequired {
                self.risk.clear_pair_reconcile_pause(&pos.pair_id);
            }
            self.positions.insert(key.clone(), pos.clone());
            self.persist_atomic_or_halt(&pos, Some(&mk), upd.ts_ms);

            if to_hedge > 1e-9 && !has_unknown_hedge {
                // R4-04 + Unreconciled protection: NEVER submit a new non-reduce-only hedge order
                // after StopLoss OR when the target hedge venue is unreconciled!
                if self.risk.halted
                    || self.risk.stop_loss.is_tripped()
                    || self.risk.is_venue_account_unreconciled(hedge_venue)
                {
                    let evt_type = if self.risk.is_venue_account_unreconciled(hedge_venue)
                        && !self.risk.halted
                        && !self.risk.stop_loss.is_tripped()
                    {
                        "UNRECONCILED_VENUE_BLOCKED_HEDGE"
                    } else {
                        "STOP_LOSS_LATE_FILL_DIRECT_REDUCE"
                    };
                    let _ = self.ledger.record_risk_event(
                        upd.ts_ms,
                        evt_type,
                        &format!(
                            "pair={} maker_venue={} hedge_venue={} filled={}",
                            pos.pair_id, mk.venue, hedge_venue, mk.cum_filled_qty
                        ),
                    );
                    if pos.active_maker_order.is_some() {
                        self.request_cancel_maker(&mut pos, Some(state), upd.ts_ms).await;
                    }
                    if pos.active_maker_order.is_none() && !Self::has_any_open_hedge_order(&pos) {
                        pos.state = PairState::Closing;
                        self.close_pair_legs(&mut pos, state, upd.ts_ms).await?;
                    }
                } else {
                    let hedged_now = self
                        .execute_taker_leg(
                            &mut pos,
                            hedge_venue,
                            hedge_side,
                            to_hedge,
                            OrderRole::HedgeTaker,
                            state,
                            upd.ts_ms,
                        )
                        .await?;
                    // NEVER overwrite `pos.active_maker_order` with a stale outer `mk` copy:
                    // `execute_taker_leg` may have mutated `cancel_attempts`/`next_cancel_ms`
                    // or detached `active_maker_order` via `request_cancel_maker`.
                    if hedged_now > 1e-12 {
                        if let Some(cur_mk) = pos.active_maker_order.as_mut() {
                            if cur_mk.client_order_id == mk_cid {
                                cur_mk.hedged_qty += hedged_now;
                                cur_mk.updated_ms = upd.ts_ms;
                            }
                        }
                    }
                }
                Self::recompute_pair_state(&mut pos, upd.ts_ms);
                if pos.state != PairState::ReconcileRequired {
                    self.risk.clear_pair_reconcile_pause(&pos.pair_id);
                }
                let live_mk = pos.active_maker_order.clone();
                self.positions.insert(key, pos.clone());
                self.persist_atomic_or_halt(&pos, live_mk.as_ref(), upd.ts_ms);
            }
            return Ok(());
        }

        // Pending order update (`EntryTaker`, `HedgeTaker`, `CloseLeg`, or fallback `EntryMaker`)
        let mut ord = pos.pending_orders[pending_idx].clone();
        if let Some(reg_reason) = Self::detect_regressive_update(&ord, &upd) {
            warn!(
                pair_id = %pos.pair_id,
                venue = %ord.venue,
                cid = %ord.client_order_id,
                oid = %ord.exchange_order_id,
                reason = %reg_reason,
                "stale or conflicting pending order update rejected; retaining order in ReconcileRequired"
            );
            let rl_key = format!("stale_ord_upd:{}:{}", ord.client_order_id, reg_reason);
            if self.should_emit_rate_limited(&rl_key, upd.ts_ms, EVENT_LOG_RATE_LIMIT_MS) {
                let _ = self.ledger.record_risk_event(
                    upd.ts_ms,
                    "STALE_OR_CONFLICTING_ORDER_UPDATE",
                    &format!(
                        "pair={} venue={} cid={} oid={} {reg_reason}",
                        pos.pair_id, ord.venue, ord.client_order_id, ord.exchange_order_id
                    ),
                );
            }
            ord.cancel_verify_clean_count = 0;
            ord.updated_ms = upd.ts_ms;
            pos.pending_orders[pending_idx] = ord.clone();
            pos.state = PairState::ReconcileRequired;
            self.risk.add_pause_reason(PauseReason::PendingOrderUnconfirmed(
                ord.client_order_id.clone(),
            ));
            self.risk
                .add_pause_reason(PauseReason::PairReconcileRequired(pos.pair_id.clone()));
            self.positions.insert(key, pos.clone());
            self.persist_atomic_or_halt(&pos, Some(&ord), upd.ts_ms);
            return Ok(());
        }
        let (delta_fill, inc_px, delta_fee) = Self::compute_incremental_fill(&mut ord, &upd);
        if !upd.exchange_order_id.is_empty() {
            ord.exchange_order_id = upd.exchange_order_id.clone();
        }
        if !ord.status.is_terminal() {
            ord.status = upd.status;
        }
        ord.updated_ms = upd.ts_ms;

        if delta_fill > 1e-12 {
            if ord.reduce_only {
                self.apply_close_fill(&mut pos, ord.venue, ord.side, delta_fill, inc_px, delta_fee);
                if let Some(mk) = pos.active_maker_order.as_mut() {
                    if mk.role == OrderRole::CloseMaker && mk.venue != ord.venue {
                        mk.hedged_qty = (mk.hedged_qty + delta_fill).min(mk.cum_filled_qty);
                    }
                }
            } else {
                self.apply_entry_fill(
                    &mut pos, ord.venue, ord.side, delta_fill, inc_px, delta_fee, upd.ts_ms,
                );
                if ord.role == OrderRole::HedgeTaker {
                    if let Some(ref mut mk) = pos.active_maker_order {
                        mk.hedged_qty += delta_fill;
                    }
                }
            }
        } else if delta_fee > 1e-12 {
            pos.realized_fees_usd += delta_fee;
            self.realized_pnl_usd -= delta_fee;
        }

        if ord.status.is_terminal() {
            pos.pending_orders.remove(pending_idx);
            self.risk.clear_order_pause_reasons(&ord.client_order_id);
        } else {
            pos.pending_orders[pending_idx] = ord.clone();
        }

        let follow_up: Option<(Venue, Side, f64)> = if !ord.reduce_only {
            match ord.role {
                OrderRole::EntryTaker | OrderRole::EntryMaker => {
                    let hedge_venue = if ord.venue == pos.long_venue {
                        pos.short_venue
                    } else {
                        pos.long_venue
                    };
                    let hedge_side = if hedge_venue == pos.long_venue {
                        Side::Buy
                    } else {
                        Side::Sell
                    };
                    let filled_leg_qty = if ord.venue == pos.long_venue {
                        pos.long_qty
                    } else {
                        pos.short_qty
                    };
                    let opp_leg_qty = if hedge_venue == pos.long_venue {
                        pos.long_qty
                    } else {
                        pos.short_qty
                    };
                    let in_flight = Self::in_flight_hedge_qty(&pos, hedge_venue, hedge_side);
                    let has_unk = Self::has_unknown_hedge_order(&pos, hedge_venue, hedge_side);
                    let need = (filled_leg_qty - opp_leg_qty - in_flight).max(0.0);
                    if need > 1e-9 && !has_unk {
                        Some((hedge_venue, hedge_side, need))
                    } else {
                        None
                    }
                }
                OrderRole::HedgeTaker if ord.status.is_terminal() => {
                    let rem_unhedged = match ord.side {
                        Side::Sell => (pos.long_qty - pos.short_qty).max(0.0),
                        Side::Buy => (pos.short_qty - pos.long_qty).max(0.0),
                    };
                    let other_in_flight = Self::in_flight_hedge_qty(&pos, ord.venue, ord.side);
                    let has_unk = Self::has_unknown_hedge_order(&pos, ord.venue, ord.side);
                    let need = (rem_unhedged - other_in_flight).max(0.0);
                    if need > 1e-9 && !has_unk && ord.status != OrderStatus::Rejected {
                        Some((ord.venue, ord.side, need))
                    } else {
                        None
                    }
                }
                _ => None,
            }
        } else {
            None
        };

        Self::recompute_pair_state(&mut pos, upd.ts_ms);
        if pos.state != PairState::ReconcileRequired {
            self.risk.clear_pair_reconcile_pause(&pos.pair_id);
        }
        self.positions.insert(key.clone(), pos.clone());
        self.persist_atomic_or_halt(&pos, Some(&ord), upd.ts_ms);

        if let Some((target_venue, target_side, qty_needed)) = follow_up {
            // R4-04 + Unreconciled protection: reduce-only on filled leg instead of opening non-reduce-only Leg 2!
            if self.risk.halted
                || self.risk.stop_loss.is_tripped()
                || self.risk.is_venue_account_unreconciled(target_venue)
            {
                if self.risk.is_venue_account_unreconciled(target_venue) {
                    let _ = self.ledger.record_risk_event(
                        upd.ts_ms,
                        "UNRECONCILED_VENUE_BLOCKED_HEDGE",
                        &format!("pair={} target_venue={} qty={qty_needed}", pos.pair_id, target_venue),
                    );
                }
                pos.state = PairState::Closing;
                self.close_pair_legs(&mut pos, state, upd.ts_ms).await?;
            } else {
                let hedged = self
                    .execute_taker_leg(
                        &mut pos,
                        target_venue,
                        target_side,
                        qty_needed,
                        OrderRole::HedgeTaker,
                        state,
                        upd.ts_ms,
                    )
                    .await?;
                if let Some(ref mut mk) = pos.active_maker_order {
                    mk.hedged_qty += hedged;
                }
            }
            Self::recompute_pair_state(&mut pos, upd.ts_ms);
            if pos.state != PairState::ReconcileRequired {
                self.risk.clear_pair_reconcile_pause(&pos.pair_id);
            }
            self.positions.insert(key, pos.clone());
            self.persist_atomic_or_halt(&pos, None, upd.ts_ms);
        }

        Ok(())
    }

    pub async fn on_venue_disconnect(&mut self, venue: Option<Venue>, reason: &str, now_ms: i64) {
        if let Some(v) = venue {
            if !self.cfg.is_venue_enabled(v) || (self.router.is_live() && !self.router.has_venue(v)) {
                return;
            }
        }
        warn!(?venue, reason, "feed-disconnect circuit breaker triggered");
        let _ = self.ledger.record_risk_event(
            now_ms,
            "FEED_DISCONNECT",
            &format!("venue={venue:?} reason={reason}"),
        );

        let keys: Vec<String> = self.positions.keys().cloned().collect();
        for key in keys {
            let Some(mut pos) = self.positions.get(&key).cloned() else {
                continue;
            };
            if let Some(mk) = pos.active_maker_order.clone() {
                let affects_order = venue.is_none()
                    || venue == Some(mk.venue)
                    || (!mk.reduce_only
                        && (venue == Some(pos.long_venue) || venue == Some(pos.short_venue)));
                if affects_order {
                    self.request_cancel_maker(&mut pos, None, now_ms).await;
                    self.positions.insert(key, pos.clone());
                    self.persist_atomic_or_halt(&pos, None, now_ms);
                }
            }
        }
    }

    /// Immediately cancels any risk-bearing (`!reduce_only`) `EntryMaker` for pairs whose long or
    /// short leg matches `(venue, symbol)` when a symbol-level book invalidation arrives.
    pub async fn on_symbol_book_invalidated(
        &mut self,
        venue: Venue,
        symbol: &str,
        reason: &str,
        state: &MarketState,
        now_ms: i64,
    ) {
        let keys: Vec<String> = self.positions.keys().cloned().collect();
        for key in keys {
            let Some(mut pos) = self.positions.get(&key).cloned() else {
                continue;
            };
            if pos.symbol != symbol || (pos.long_venue != venue && pos.short_venue != venue) {
                continue;
            }
            if let Some(mk) = pos.active_maker_order.clone() {
                if !mk.reduce_only {
                    let rl_key = format!("sym_invalid_cancel:{}:{}:{}", pos.pair_id, venue, symbol);
                    if self.should_emit_rate_limited(&rl_key, now_ms, EVENT_LOG_RATE_LIMIT_MS) {
                        warn!(
                            pair_id = %pos.pair_id,
                            %venue,
                            %symbol,
                            %reason,
                            "symbol book invalidated; cancelling risk-bearing EntryMaker immediately"
                        );
                        let _ = self.ledger.record_risk_event(
                            now_ms,
                            "SYMBOL_BOOK_INVALIDATED_CANCEL",
                            &format!("pair={} venue={venue} sym={symbol} reason={reason}", pos.pair_id),
                        );
                    }
                    self.request_cancel_maker(&mut pos, Some(state), now_ms).await;
                    self.positions.insert(key, pos.clone());
                    self.persist_atomic_or_halt(&pos, None, now_ms);
                }
            }
        }
    }

    pub async fn shutdown(&mut self, now_ms: i64) {
        let mut owned = Vec::new();
        for p in self.positions.values() {
            if let Some(ref mk) = p.active_maker_order {
                if mk.strategy_owned && mk.status.is_open_or_ambiguous() {
                    owned.push(mk.clone());
                }
            }
            for o in &p.pending_orders {
                if o.strategy_owned && o.status.is_open_or_ambiguous() {
                    owned.push(o.clone());
                }
            }
        }
        let unconfirmed = self.router.cancel_strategy_orders(&owned).await;
        if !unconfirmed.is_empty() {
            let detail = format!("unconfirmed_shutdown_cancels={unconfirmed:?}");
            warn!(%detail, "some strategy orders could not be confirmed cancelled during shutdown");
            let _ = self
                .ledger
                .record_risk_event(now_ms, "SHUTDOWN_CANCEL_UNCONFIRMED", &detail);
        }
    }

    /// Accrues simulated hourly funding settlements in Paper mode whenever a UTC hour boundary crosses.
    fn accrue_paper_hourly_funding(&mut self, state: &MarketState, now_ms: i64) {
        if self.router.is_live() {
            return;
        }
        let cur_hour = now_ms / 3_600_000;
        let Some(prev_hour) = self.last_paper_funding_hour else {
            self.last_paper_funding_hour = Some(cur_hour);
            return;
        };
        if cur_hour <= prev_hour {
            return;
        }
        self.last_paper_funding_hour = Some(cur_hour);

        let active_pairs: Vec<PairPosition> = self
            .positions
            .values()
            .filter(|p| p.state == PairState::PairedActive && p.long_qty > 1e-9 && p.short_qty > 1e-9)
            .cloned()
            .collect();

        for pos in active_pairs {
            if let Some(lf) = state.fundings.get(&(pos.long_venue, pos.symbol.clone())) {
                let px = state
                    .books
                    .get(&(pos.long_venue, pos.symbol.clone()))
                    .map(|b| b.mid)
                    .filter(|p| *p > 0.0)
                    .unwrap_or(lf.mark_px);
                if px > 0.0 {
                    let amt = -pos.long_qty * px * lf.rate_1h_dec;
                    let _ = self.apply_funding_settlement(FundingSettlement {
                        settlement_id: format!("paper-{}-{}-{}", pos.pair_id, pos.long_venue, cur_hour),
                        pair_id: pos.pair_id.clone(),
                        venue: pos.long_venue,
                        symbol: pos.symbol.clone(),
                        amount_usd: amt,
                        ts_ms: now_ms,
                        recorded_ms: Some(now_ms),
                    });
                }
            }
            if let Some(sf) = state.fundings.get(&(pos.short_venue, pos.symbol.clone())) {
                let px = state
                    .books
                    .get(&(pos.short_venue, pos.symbol.clone()))
                    .map(|b| b.mid)
                    .filter(|p| *p > 0.0)
                    .unwrap_or(sf.mark_px);
                if px > 0.0 {
                    let amt = pos.short_qty * px * sf.rate_1h_dec;
                    let _ = self.apply_funding_settlement(FundingSettlement {
                        settlement_id: format!("paper-{}-{}-{}", pos.pair_id, pos.short_venue, cur_hour),
                        pair_id: pos.pair_id.clone(),
                        venue: pos.short_venue,
                        symbol: pos.symbol.clone(),
                        amount_usd: amt,
                        ts_ms: now_ms,
                        recorded_ms: Some(now_ms),
                    });
                }
            }
        }
    }

    /// Computes unrealized PnL (USD) of `pos` specifically on `venue` using live mark/mid price.
    fn leg_unrealized_pnl_on_venue(pos: &PairPosition, venue: Venue, state: &MarketState) -> f64 {
        let mut pnl = 0.0;
        if pos.long_venue == venue && pos.long_qty > 1e-9 {
            let mid = state
                .books
                .get(&(pos.long_venue, pos.symbol.clone()))
                .map(|b| b.mid)
                .filter(|p| *p > 0.0)
                .unwrap_or(pos.long_entry_px);
            pnl += (mid - pos.long_entry_px) * pos.long_qty;
        }
        if pos.short_venue == venue && pos.short_qty > 1e-9 {
            let mid = state
                .books
                .get(&(pos.short_venue, pos.symbol.clone()))
                .map(|b| b.mid)
                .filter(|p| *p > 0.0)
                .unwrap_or(pos.short_entry_px);
            pnl += (pos.short_entry_px - mid) * pos.short_qty;
        }
        pnl
    }

    /// Enforces per-venue L2 (auto-deleverage worst losing pair via concurrent dual-leg IOC)
    /// and L3 (emergency close ALL pairs on that venue via concurrent dual-leg IOC + halt).
    async fn enforce_venue_margin_guards(
        &mut self,
        state: &MarketState,
        now_ms: i64,
    ) -> Result<()> {
        let stressed: Vec<(Venue, MarginGuardLevel, f64, f64)> = self
            .risk
            .venue_margins
            .iter()
            .filter(|(_, vm)| {
                matches!(
                    vm.level,
                    MarginGuardLevel::L2Deleverage | MarginGuardLevel::L3EmergencyCloseHalt
                )
            })
            .map(|(v, vm)| (*v, vm.level, vm.equity_usd, vm.available_margin_usd))
            .collect();

        for (venue, level, equity, avail) in stressed {
            match level {
                MarginGuardLevel::L3EmergencyCloseHalt => {
                    let reason = format!(
                        "venue_margin_L3_{venue}(equity={equity:.2},avail={avail:.2})"
                    );
                    if !self.risk.halted {
                        self.risk.halted = true;
                        self.risk.halt_reason = Some(reason.clone());
                    }
                    error!(%venue, equity, avail, "VENUE MARGIN L3 RED — emergency concurrent close all pairs & halt");
                    let _ = self
                        .ledger
                        .record_risk_event(now_ms, "VENUE_MARGIN_L3_EMERGENCY", &reason);

                    let keys: Vec<String> = self
                        .positions
                        .iter()
                        .filter(|(_, p)| {
                            p.state != PairState::Flat
                                && (p.long_venue == venue || p.short_venue == venue)
                        })
                        .map(|(k, _)| k.clone())
                        .collect();
                    for key in keys {
                        let Some(mut pos) = self.positions.get(&key).cloned() else {
                            continue;
                        };
                        if pos.active_maker_order.is_some() {
                            self.request_cancel_maker(&mut pos, Some(state), now_ms).await;
                        }
                        if pos.active_maker_order.is_none() {
                            pos.state = PairState::Closing;
                            self.close_pair_legs(&mut pos, state, now_ms).await?;
                        }
                        Self::recompute_pair_state(&mut pos, now_ms);
                        self.positions.insert(key, pos.clone());
                        self.persist_atomic_or_halt(&pos, None, now_ms);
                    }
                }
                MarginGuardLevel::L2Deleverage => {
                    let already_closing = self.positions.values().any(|p| {
                        p.state == PairState::Closing
                            && (p.long_venue == venue || p.short_venue == venue)
                    });
                    if already_closing {
                        continue;
                    }
                    // Pick the PairedActive pair with the worst unrealized PnL on `venue`
                    // (tie-breaker: largest notional on `venue`).
                    let worst = self
                        .positions
                        .iter()
                        .filter(|(_, p)| {
                            p.state == PairState::PairedActive
                                && (p.long_venue == venue || p.short_venue == venue)
                        })
                        .map(|(k, p)| {
                            let pnl = Self::leg_unrealized_pnl_on_venue(p, venue, state);
                            let notional = if p.long_venue == venue {
                                p.long_qty * p.long_entry_px
                            } else {
                                p.short_qty * p.short_entry_px
                            };
                            (k.clone(), pnl, notional)
                        })
                        .min_by(|a, b| {
                            a.1.partial_cmp(&b.1)
                                .unwrap_or(std::cmp::Ordering::Equal)
                                .then_with(|| {
                                    b.2.partial_cmp(&a.2)
                                        .unwrap_or(std::cmp::Ordering::Equal)
                                })
                        });

                    if let Some((key, leg_pnl, _)) = worst {
                        if let Some(mut pos) = self.positions.get(&key).cloned() {
                            warn!(
                                %venue,
                                pair_id = %pos.pair_id,
                                symbol = %pos.symbol,
                                leg_pnl,
                                equity,
                                avail,
                                "VENUE MARGIN L2 ORANGE — auto-deleveraging worst losing pair via concurrent dual-leg IOC"
                            );
                            let _ = self.ledger.record_risk_event(
                                now_ms,
                                "VENUE_MARGIN_L2_DELEVERAGE",
                                &format!(
                                    "venue={venue} pair={} sym={} leg_pnl={leg_pnl:.2} equity={equity:.2} avail={avail:.2}",
                                    pos.pair_id, pos.symbol
                                ),
                            );
                            pos.state = PairState::Closing;
                            self.close_pair_legs(&mut pos, state, now_ms).await?;
                            Self::recompute_pair_state(&mut pos, now_ms);
                            self.positions.insert(key, pos.clone());
                            self.persist_atomic_or_halt(&pos, None, now_ms);
                        }
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Main periodic strategy evaluation tick.
    pub async fn on_tick(&mut self, state: &MarketState, now_ms: i64) -> Result<()> {
        self.router.on_market_tick(state);
        self.accrue_paper_hourly_funding(state, now_ms);

        let now_secs = now_ms / 1000;

        // 1. Mark-to-market equity & persistent rolling stop-loss check (with time-bounded valuation guard).
        // Missing valuation on one symbol MUST NEVER mask determinable hard stop-loss from realized
        // losses or fully-valued pairs, and MUST NEVER fabricate $0 unrealized for a missing leg of a
        // hedged pair!
        let eq = self.compute_equity_breakdown(state, now_ms);
        self.risk
            .set_untrusted_valuations(eq.untrusted_legs.clone());
        let mut stop_loss_trip_reason: Option<(String, f64)> = None;
        if !eq.untrusted_legs.is_empty() {
            let rl_key = "untrusted_valuation_alert";
            if self.should_emit_rate_limited(rl_key, now_ms, EVENT_LOG_RATE_LIMIT_MS) {
                warn!(
                    legs = ?eq.untrusted_legs,
                    "open position leg lacks fresh trusted valuation; pausing new opens and cancelling EntryMaker"
                );
                let _ = self.ledger.record_risk_event(
                    now_ms,
                    "UNTRUSTED_VALUATION",
                    &format!("legs={:?}", eq.untrusted_legs),
                );
            }
            if let Some(reason) = self.risk.check_determinable_equity(
                now_secs,
                eq.confirmed_realized_equity_usd,
                "confirmed_realized",
            )? {
                stop_loss_trip_reason = Some((reason, eq.confirmed_realized_equity_usd));
            } else if let Some(reason) = self.risk.check_determinable_equity(
                now_secs,
                eq.fully_valued_pairs_equity_usd,
                "fully_valued_pairs",
            )? {
                stop_loss_trip_reason = Some((reason, eq.fully_valued_pairs_equity_usd));
            }
        } else if let Some(reason) = self.risk.update_equity(now_secs, eq.full_equity_usd)? {
            stop_loss_trip_reason = Some((reason, eq.full_equity_usd));
        }

        if let Some((reason, equity)) = stop_loss_trip_reason {
            error!(
                reason,
                equity,
                "STOP LOSS TRIPPED — blocking all new opens and continuing residual risk management"
            );
            let _ = self
                .ledger
                .record_risk_event(now_ms, "STOP_LOSS_TRIPPED", &reason);
            self.on_venue_disconnect(None, &reason, now_ms).await;
        }

        // 2. Periodic account snapshot refresh:
        //    - When account-level pause is active (Round 4 static check), OR
        //    - When venue margin guard is enabled in live mode with active positions.
        let has_active_positions = self.positions.values().any(|p| p.state != PairState::Flat);
        let need_pause_recheck = self.risk.has_account_pause_reasons()
            && (now_ms - self.last_snapshot_reconcile_ms >= self.snapshot_reconcile_interval_ms);
        let need_margin_poll = self.cfg.risk.venue_margin_guard_enabled
            && self.router.is_live()
            && has_active_positions
            && (now_ms - self.last_snapshot_reconcile_ms >= self.cfg.risk.margin_poll_interval_ms);
        if need_pause_recheck || need_margin_poll {
            self.reconcile_account_snapshots(now_ms).await;
        }

        // 2.5. Enforce per-venue L2 (auto-deleverage worst losing pair) & L3 (emergency close all + halt)
        if self.cfg.risk.venue_margin_guard_enabled {
            self.enforce_venue_margin_guards(state, now_ms).await?;
        }

        // 3. ALWAYS manage existing positions
        self.manage_positions(state, now_ms).await?;

        // 4. Only scan & open new pairs if risk permits new opens
        if !self.risk.new_opens_allowed() {
            return Ok(());
        }

        let avail = self.router.available_venues();
        let opps = self.scanner.scan(&self.cfg, state, &avail, now_ms);
        for opp in opps {
            let key = opp.pair_key();
            if let Some(&until) = self.pair_cooldown_until_ms.get(&key) {
                if now_ms < until {
                    continue;
                }
            }
            let existing_snap = self.positions.get(&key).cloned();
            if let Some(existing) = existing_snap {
                if existing.state != PairState::Flat {
                    // Small-slice Maker scale-in for already-hedged `PairedActive` pairs
                    let last_slice_ms = self
                        .pair_last_scale_in_ms
                        .get(&key)
                        .copied()
                        .unwrap_or(existing.opened_ms);
                    if self.cfg.strategy.scale_in_enabled
                        && self.cfg.strategy.execution_mode == ExecutionMode::MakerTaker
                        && existing.state == PairState::PairedActive
                        && existing.active_maker_order.is_none()
                        && existing.pending_orders.is_empty()
                        && !Self::unhedged_is_hedgeable(&existing)
                        && (now_ms - last_slice_ms >= self.cfg.strategy.scale_in_cooldown_ms)
                    {
                        let ref_mid = (opp.long_mid + opp.short_mid) * 0.5;
                        let cur_notional = existing.long_qty.max(existing.short_qty) * ref_mid;
                        let pair_target = opp
                            .recommended_notional_usd
                            .min(self.cfg.risk.max_pair_notional_usd);
                        let remaining = pair_target - cur_notional;
                        let slice_cap = if self.cfg.strategy.maker_slice_notional_usd > 0.0 {
                            self.cfg.strategy.maker_slice_notional_usd
                        } else {
                            self.cfg.risk.max_unhedged_usd
                        };
                        let unhedged_budget =
                            self.risk.remaining_unhedged_budget_usd(&self.positions, state);
                        let margin_budget = self
                            .risk
                            .max_open_notional_for_margin(opp.long_venue, opp.short_venue);
                        let add_notional = remaining
                            .min(slice_cap)
                            .min(unhedged_budget)
                            .min(margin_budget);
                        if add_notional >= 10.0 {
                            match self.risk.check_scale_in(
                                &existing,
                                &opp,
                                add_notional,
                                &self.positions,
                                state,
                            ) {
                                RiskDecision::Allow => {
                                    self.scale_in_pair(&key, &opp, add_notional, state, now_ms)
                                        .await?;
                                }
                                RiskDecision::Reject(reason) => {
                                    tracing::debug!(pair = %key, %reason, "risk rejected scale-in slice");
                                }
                            }
                        }
                    }
                    continue;
                }
            }
            let mut open_opp = opp.clone();
            if self.cfg.strategy.scale_in_enabled
                && self.cfg.strategy.execution_mode == ExecutionMode::MakerTaker
                && self.cfg.strategy.maker_slice_notional_usd > 0.0
            {
                open_opp.recommended_notional_usd = open_opp
                    .recommended_notional_usd
                    .min(self.cfg.strategy.maker_slice_notional_usd);
            }
            match self.risk.check_open(&open_opp, &self.positions, state) {
                RiskDecision::Allow => {
                    self.open_pair(&open_opp, state, now_ms).await?;
                }
                RiskDecision::Reject(reason) => {
                    tracing::debug!(pair = %key, %reason, "risk rejected opportunity");
                    continue;
                }
            }
        }

        Ok(())
    }

    async fn open_pair(
        &mut self,
        opp: &Opportunity,
        state: &MarketState,
        now_ms: i64,
    ) -> Result<()> {
        if !self.router.has_venue(opp.long_venue) || !self.router.has_venue(opp.short_venue) {
            return Ok(());
        }

        let long_book = match state.fresh_book(
            opp.long_venue,
            &opp.symbol,
            now_ms,
            self.cfg.transport.stale_book_ms,
        ) {
            Some(b) => b,
            None => return Ok(()),
        };
        let short_book = match state.fresh_book(
            opp.short_venue,
            &opp.symbol,
            now_ms,
            self.cfg.transport.stale_book_ms,
        ) {
            Some(b) => b,
            None => return Ok(()),
        };
        let long_fund = state.fundings.get(&(opp.long_venue, opp.symbol.clone()));
        let short_fund = state.fundings.get(&(opp.short_venue, opp.symbol.clone()));

        let long_tick = long_fund.map(|f| f.tick_size).unwrap_or(0.0);
        let long_step = long_fund.map(|f| f.step_size).unwrap_or(0.0);
        let short_tick = short_fund.map(|f| f.tick_size).unwrap_or(0.0);
        let short_step = short_fund.map(|f| f.step_size).unwrap_or(0.0);
        let min_qty = long_fund
            .map(|f| f.min_qty)
            .unwrap_or(0.0)
            .max(short_fund.map(|f| f.min_qty).unwrap_or(0.0));
        let min_notional = long_fund
            .map(|f| f.min_notional)
            .unwrap_or(0.0)
            .max(short_fund.map(|f| f.min_notional).unwrap_or(0.0));

        let unhedged_budget = self.risk.remaining_unhedged_budget_usd(&self.positions, state);
        let margin_budget = self
            .risk
            .max_open_notional_for_margin(opp.long_venue, opp.short_venue);
        let capped_notional = opp
            .recommended_notional_usd
            .min(unhedged_budget)
            .min(margin_budget);
        let ref_mid = (opp.long_mid + opp.short_mid) * 0.5;
        let common_step = common_step_size(long_step, short_step);
        let qty = quantize_floor(capped_notional / ref_mid, common_step);
        let quantized_notional = qty * ref_mid;
        if qty <= 0.0
            || qty < min_qty
            || quantized_notional < min_notional.max(10.0)
            || quantized_notional > unhedged_budget + 1e-6
        {
            return Ok(());
        }

        let key = opp.pair_key();
        let entry_basis_bps = ((opp.short_mid - opp.long_mid) / opp.long_mid) * 10_000.0;
        let pair_id = format!("arb5-{}", &Uuid::new_v4().to_string()[..8]);

        let mut pos = PairPosition {
            pair_id: pair_id.clone(),
            symbol: opp.symbol.clone(),
            category: opp.category,
            long_venue: opp.long_venue,
            short_venue: opp.short_venue,
            long_raw_symbol: long_book.raw_symbol.clone(),
            short_raw_symbol: short_book.raw_symbol.clone(),
            long_market_id: long_book.market_id.clone(),
            short_market_id: short_book.market_id.clone(),
            long_tick_size: long_tick,
            long_step_size: long_step,
            short_tick_size: short_tick,
            short_step_size: short_step,
            state: match self.cfg.strategy.execution_mode {
                ExecutionMode::MakerTaker => PairState::MakerResting,
                ExecutionMode::DualTaker => PairState::HedgingTaker,
            },
            target_notional_usd: quantized_notional,
            long_qty: 0.0,
            short_qty: 0.0,
            long_entry_px: opp.long_mid,
            short_entry_px: opp.short_mid,
            entry_basis_bps,
            opened_ms: now_ms,
            updated_ms: now_ms,
            accrued_funding_usd: 0.0,
            realized_fees_usd: 0.0,
            active_maker_order: None,
            pending_orders: Vec::new(),
            unhedged_since_ms: None,
            low_carry_ticks: 0,
        };

        match self.cfg.strategy.execution_mode {
            ExecutionMode::MakerTaker => {
                let maker_book = if opp.maker_venue == opp.long_venue {
                    long_book
                } else {
                    short_book
                };
                let (m_tick, m_step) = if opp.maker_venue == opp.long_venue {
                    (long_tick, long_step)
                } else {
                    (short_tick, short_step)
                };
                let raw_px = match opp.maker_side {
                    Side::Buy => maker_book.best_bid().map(|b| b.0).unwrap_or(maker_book.mid),
                    Side::Sell => maker_book.best_ask().map(|a| a.0).unwrap_or(maker_book.mid),
                };
                let maker_px = quantize_price(raw_px, m_tick, opp.maker_side);
                let cid = Self::new_client_order_id(&pair_id, "mk");
                let req = OrderRequest {
                    client_order_id: cid.clone(),
                    venue: opp.maker_venue,
                    symbol: opp.symbol.clone(),
                    raw_symbol: maker_book.raw_symbol.clone(),
                    market_id: maker_book.market_id.clone(),
                    side: opp.maker_side,
                    order_type: OrderType::Alo,
                    price: maker_px,
                    qty,
                    reduce_only: false,
                    tick_size: m_tick,
                    step_size: m_step,
                };

                let mut tracked = TrackedOrder {
                    client_order_id: req.client_order_id.clone(),
                    exchange_order_id: String::new(),
                    pair_id: pos.pair_id.clone(),
                    venue: req.venue,
                    symbol: req.symbol.clone(),
                    raw_symbol: req.raw_symbol.clone(),
                    market_id: req.market_id.clone(),
                    side: req.side,
                    order_type: req.order_type,
                    role: OrderRole::EntryMaker,
                    price: req.price,
                    qty: req.qty,
                    reduce_only: false,
                    tick_size: req.tick_size,
                    step_size: req.step_size,
                    status: OrderStatus::Submitted,
                    cum_filled_qty: 0.0,
                    cum_filled_notional: 0.0,
                    hedged_qty: 0.0,
                    avg_fill_px: 0.0,
                    cum_fee_usd: 0.0,
                    fee_status: FeeStatus::Missing,
                    cancel_requested: false,
                    cancel_attempts: 0,
                    last_cancel_ms: 0,
                    next_cancel_ms: 0,
                    cancel_verify_clean_count: 0,
                    strategy_owned: true,
                    placed_ms: now_ms,
                    updated_ms: now_ms,
                };
                pos.active_maker_order = Some(tracked.clone());
                self.persist_atomic_or_halt(&pos, Some(&tracked), now_ms);
                if self.risk.halted {
                    return Ok(());
                }

                let ack = match self.router.place_order(&req, state).await {
                    Ok(a) => a,
                    Err(e) => {
                        warn!(pair_id = %pos.pair_id, error = %e, "maker order RPC error; retaining active_maker_order in ReconcileRequired");
                        tracked.status = OrderStatus::Unknown;
                        pos.active_maker_order = Some(tracked.clone());
                        pos.state = PairState::ReconcileRequired;
                        self.risk.add_pause_reason(PauseReason::PendingOrderUnconfirmed(
                            tracked.client_order_id.clone(),
                        ));
                        self.risk.add_pause_reason(PauseReason::PairReconcileRequired(
                            pos.pair_id.clone(),
                        ));
                        self.positions.insert(key, pos.clone());
                        self.persist_atomic_or_halt(&pos, Some(&tracked), now_ms);
                        return Ok(());
                    }
                };
                self.record_order_or_halt(&req, &ack, now_ms);

                tracked.exchange_order_id = ack.exchange_order_id.clone();
                tracked.status = ack.status;
                tracked.cum_filled_qty = ack.filled_qty;
                tracked.cum_filled_notional = ack.filled_qty * ack.avg_fill_px;
                tracked.avg_fill_px = ack.avg_fill_px;
                tracked.cum_fee_usd = ack.fee_usd;
                tracked.fee_status = ack.fee_status;
                tracked.updated_ms = now_ms;
                let tracked_cid = tracked.client_order_id.clone();

                match ack.status {
                    OrderStatus::Filled | OrderStatus::PartiallyFilled => {
                        self.apply_entry_fill(
                            &mut pos,
                            opp.maker_venue,
                            opp.maker_side,
                            ack.filled_qty,
                            ack.avg_fill_px,
                            ack.fee_usd,
                            now_ms,
                        );
                        pos.active_maker_order = if ack.status == OrderStatus::PartiallyFilled {
                            Some(tracked.clone())
                        } else {
                            None
                        };
                        pos.state = PairState::HedgingTaker;
                        pos.unhedged_since_ms = Some(now_ms);
                        self.positions.insert(key.clone(), pos.clone());
                        self.persist_atomic_or_halt(&pos, Some(&tracked), now_ms);

                        let hedged_now = self
                            .execute_taker_leg(
                                &mut pos,
                                opp.taker_venue,
                                opp.taker_side,
                                ack.filled_qty,
                                OrderRole::HedgeTaker,
                                state,
                                now_ms,
                            )
                            .await?;
                        if hedged_now > 1e-12 {
                            tracked.hedged_qty += hedged_now;
                            if let Some(cur_mk) = pos.active_maker_order.as_mut() {
                                if cur_mk.client_order_id == tracked_cid {
                                    cur_mk.hedged_qty += hedged_now;
                                    cur_mk.updated_ms = now_ms;
                                }
                            }
                        }
                        Self::recompute_pair_state(&mut pos, now_ms);
                        let persist_mk = if ack.status == OrderStatus::Filled {
                            Some(tracked.clone())
                        } else {
                            pos.active_maker_order.clone()
                        };
                        self.persist_atomic_or_halt(&pos, persist_mk.as_ref(), now_ms);
                    }
                    OrderStatus::Resting | OrderStatus::Submitted => {
                        pos.active_maker_order = Some(tracked.clone());
                        Self::recompute_pair_state(&mut pos, now_ms);
                        if pos.state == PairState::ReconcileRequired {
                            self.risk.add_pause_reason(PauseReason::PendingOrderUnconfirmed(
                                tracked.client_order_id.clone(),
                            ));
                            self.risk.add_pause_reason(PauseReason::PairReconcileRequired(
                                pos.pair_id.clone(),
                            ));
                        }
                        self.persist_atomic_or_halt(&pos, Some(&tracked), now_ms);
                    }
                    OrderStatus::Unknown => {
                        pos.active_maker_order = Some(tracked.clone());
                        pos.state = PairState::ReconcileRequired;
                        self.risk.add_pause_reason(PauseReason::PendingOrderUnconfirmed(
                            tracked.client_order_id.clone(),
                        ));
                        self.risk.add_pause_reason(PauseReason::PairReconcileRequired(
                            pos.pair_id.clone(),
                        ));
                        self.persist_atomic_or_halt(&pos, Some(&tracked), now_ms);
                    }
                    OrderStatus::Cancelled | OrderStatus::Rejected => {
                        pos.active_maker_order = None;
                        if ack.filled_qty > 1e-12 {
                            self.apply_entry_fill(
                                &mut pos,
                                opp.maker_venue,
                                opp.maker_side,
                                ack.filled_qty,
                                ack.avg_fill_px,
                                ack.fee_usd,
                                now_ms,
                            );
                            pos.state = PairState::HedgingTaker;
                            pos.unhedged_since_ms = Some(now_ms);
                            self.positions.insert(key.clone(), pos.clone());
                            self.persist_atomic_or_halt(&pos, Some(&tracked), now_ms);

                            if self.risk.halted
                                || self.risk.stop_loss.is_tripped()
                                || self.risk.is_venue_account_unreconciled(opp.taker_venue)
                            {
                                pos.state = PairState::Closing;
                                self.close_pair_legs(&mut pos, state, now_ms).await?;
                            } else {
                                let hedged_now = self
                                    .execute_taker_leg(
                                        &mut pos,
                                        opp.taker_venue,
                                        opp.taker_side,
                                        ack.filled_qty,
                                        OrderRole::HedgeTaker,
                                        state,
                                        now_ms,
                                    )
                                    .await?;
                                tracked.hedged_qty += hedged_now;
                            }
                            Self::recompute_pair_state(&mut pos, now_ms);
                            self.persist_atomic_or_halt(&pos, Some(&tracked), now_ms);
                        } else {
                            pos.state = PairState::Flat;
                            self.persist_atomic_or_halt(&pos, Some(&tracked), now_ms);
                        }
                    }
                }
            }
            ExecutionMode::DualTaker => {
                self.persist_atomic_or_halt(&pos, None, now_ms);
                if self.risk.halted {
                    return Ok(());
                }
                let leg1_filled = self
                    .execute_taker_leg(
                        &mut pos,
                        opp.long_venue,
                        Side::Buy,
                        qty,
                        OrderRole::EntryTaker,
                        state,
                        now_ms,
                    )
                    .await?;
                if pos.state != PairState::Flat || leg1_filled > 0.0 {
                    self.positions.insert(key.clone(), pos.clone());
                    self.persist_atomic_or_halt(&pos, None, now_ms);
                }
                if leg1_filled > 0.0 && pos.state != PairState::ReconcileRequired {
                    let _ = self
                        .execute_taker_leg(
                            &mut pos,
                            opp.short_venue,
                            Side::Sell,
                            leg1_filled,
                            OrderRole::HedgeTaker,
                            state,
                            now_ms,
                        )
                        .await?;
                }
                Self::recompute_pair_state(&mut pos, now_ms);
            }
        }

        if pos.state != PairState::Flat || !pos.is_confirmed_flat() {
            self.pair_last_scale_in_ms.insert(key.clone(), now_ms);
            info!(
                pair_id = %pos.pair_id,
                symbol = %pos.symbol,
                long = %pos.long_venue,
                short = %pos.short_venue,
                long_qty = pos.long_qty,
                short_qty = pos.short_qty,
                net_apr = format!("{:.1}%", opp.net_apr_pct),
                rt_bps = format!("{:.2}", opp.rt_cost_bps),
                state = ?pos.state,
                "opened/working arb5 pair"
            );
            self.positions.insert(key, pos.clone());
            self.persist_atomic_or_halt(&pos, None, now_ms);
        }
        Ok(())
    }

    /// Places a small passive ALO Maker slice to incrementally scale up an existing `PairedActive` pair.
    /// On fill, hedges only the new slice via `execute_taker_leg`; on cancel/reject, cleanly returns
    /// to `PairedActive` without disturbing existing hedged legs.
    async fn scale_in_pair(
        &mut self,
        key: &str,
        opp: &Opportunity,
        add_notional_usd: f64,
        state: &MarketState,
        now_ms: i64,
    ) -> Result<()> {
        if !self.router.has_venue(opp.long_venue) || !self.router.has_venue(opp.short_venue) {
            return Ok(());
        }
        let Some(mut pos) = self.positions.get(key).cloned() else {
            return Ok(());
        };
        if pos.state != PairState::PairedActive
            || pos.active_maker_order.is_some()
            || !pos.pending_orders.is_empty()
            || Self::unhedged_is_hedgeable(&pos)
        {
            return Ok(());
        }

        let long_book = match state.fresh_book(
            opp.long_venue,
            &opp.symbol,
            now_ms,
            self.cfg.transport.stale_book_ms,
        ) {
            Some(b) => b,
            None => return Ok(()),
        };
        let short_book = match state.fresh_book(
            opp.short_venue,
            &opp.symbol,
            now_ms,
            self.cfg.transport.stale_book_ms,
        ) {
            Some(b) => b,
            None => return Ok(()),
        };
        let long_fund = state.fundings.get(&(opp.long_venue, opp.symbol.clone()));
        let short_fund = state.fundings.get(&(opp.short_venue, opp.symbol.clone()));
        let min_qty = long_fund
            .map(|f| f.min_qty)
            .unwrap_or(0.0)
            .max(short_fund.map(|f| f.min_qty).unwrap_or(0.0));
        let min_notional = long_fund
            .map(|f| f.min_notional)
            .unwrap_or(0.0)
            .max(short_fund.map(|f| f.min_notional).unwrap_or(0.0));

        let unhedged_budget = self.risk.remaining_unhedged_budget_usd(&self.positions, state);
        let ref_mid = (opp.long_mid + opp.short_mid) * 0.5;
        let common_step = common_step_size(pos.long_step_size, pos.short_step_size);
        let qty = quantize_floor(add_notional_usd.min(unhedged_budget) / ref_mid, common_step);
        let quantized_notional = qty * ref_mid;
        if qty <= 0.0
            || qty < min_qty
            || quantized_notional < min_notional.max(10.0)
            || quantized_notional > unhedged_budget + 1e-6
        {
            return Ok(());
        }

        let maker_book = if opp.maker_venue == opp.long_venue {
            long_book
        } else {
            short_book
        };
        let (m_tick, m_step) = if opp.maker_venue == opp.long_venue {
            (pos.long_tick_size, pos.long_step_size)
        } else {
            (pos.short_tick_size, pos.short_step_size)
        };
        let raw_px = match opp.maker_side {
            Side::Buy => maker_book.best_bid().map(|b| b.0).unwrap_or(maker_book.mid),
            Side::Sell => maker_book.best_ask().map(|a| a.0).unwrap_or(maker_book.mid),
        };
        let maker_px = quantize_price(raw_px, m_tick, opp.maker_side);
        let cid = Self::new_client_order_id(&pos.pair_id, "smk");
        let req = OrderRequest {
            client_order_id: cid,
            venue: opp.maker_venue,
            symbol: opp.symbol.clone(),
            raw_symbol: maker_book.raw_symbol.clone(),
            market_id: maker_book.market_id.clone(),
            side: opp.maker_side,
            order_type: OrderType::Alo,
            price: maker_px,
            qty,
            reduce_only: false,
            tick_size: m_tick,
            step_size: m_step,
        };

        let mut tracked = TrackedOrder {
            client_order_id: req.client_order_id.clone(),
            exchange_order_id: String::new(),
            pair_id: pos.pair_id.clone(),
            venue: req.venue,
            symbol: req.symbol.clone(),
            raw_symbol: req.raw_symbol.clone(),
            market_id: req.market_id.clone(),
            side: req.side,
            order_type: req.order_type,
            role: OrderRole::EntryMaker,
            price: req.price,
            qty: req.qty,
            reduce_only: false,
            tick_size: req.tick_size,
            step_size: req.step_size,
            status: OrderStatus::Submitted,
            cum_filled_qty: 0.0,
            cum_filled_notional: 0.0,
            hedged_qty: 0.0,
            avg_fill_px: 0.0,
            cum_fee_usd: 0.0,
            fee_status: FeeStatus::Missing,
            cancel_requested: false,
            cancel_attempts: 0,
            last_cancel_ms: 0,
            next_cancel_ms: 0,
            cancel_verify_clean_count: 0,
            strategy_owned: true,
            placed_ms: now_ms,
            updated_ms: now_ms,
        };
        let cur_notional = pos.long_qty.max(pos.short_qty) * ref_mid;
        pos.target_notional_usd = cur_notional + quantized_notional;
        pos.active_maker_order = Some(tracked.clone());
        pos.state = PairState::MakerResting;
        pos.updated_ms = now_ms;
        self.positions.insert(key.to_string(), pos.clone());
        self.persist_atomic_or_halt(&pos, Some(&tracked), now_ms);
        if self.risk.halted {
            return Ok(());
        }

        let ack = match self.router.place_order(&req, state).await {
            Ok(a) => a,
            Err(e) => {
                warn!(pair_id = %pos.pair_id, error = %e, "scale-in maker order RPC error; retaining active_maker_order in ReconcileRequired");
                tracked.status = OrderStatus::Unknown;
                pos.active_maker_order = Some(tracked.clone());
                pos.state = PairState::ReconcileRequired;
                self.risk.add_pause_reason(PauseReason::PendingOrderUnconfirmed(
                    tracked.client_order_id.clone(),
                ));
                self.risk.add_pause_reason(PauseReason::PairReconcileRequired(
                    pos.pair_id.clone(),
                ));
                self.positions.insert(key.to_string(), pos.clone());
                self.persist_atomic_or_halt(&pos, Some(&tracked), now_ms);
                return Ok(());
            }
        };
        self.record_order_or_halt(&req, &ack, now_ms);

        tracked.exchange_order_id = ack.exchange_order_id.clone();
        tracked.status = ack.status;
        tracked.cum_filled_qty = ack.filled_qty;
        tracked.cum_filled_notional = ack.filled_qty * ack.avg_fill_px;
        tracked.avg_fill_px = ack.avg_fill_px;
        tracked.cum_fee_usd = ack.fee_usd;
        tracked.fee_status = ack.fee_status;
        tracked.updated_ms = now_ms;
        let tracked_cid = tracked.client_order_id.clone();

        match ack.status {
            OrderStatus::Filled | OrderStatus::PartiallyFilled => {
                self.apply_entry_fill(
                    &mut pos,
                    opp.maker_venue,
                    opp.maker_side,
                    ack.filled_qty,
                    ack.avg_fill_px,
                    ack.fee_usd,
                    now_ms,
                );
                pos.active_maker_order = if ack.status == OrderStatus::PartiallyFilled {
                    Some(tracked.clone())
                } else {
                    None
                };
                pos.state = PairState::HedgingTaker;
                pos.unhedged_since_ms = Some(now_ms);
                self.positions.insert(key.to_string(), pos.clone());
                self.persist_atomic_or_halt(&pos, Some(&tracked), now_ms);

                let hedged_now = self
                    .execute_taker_leg(
                        &mut pos,
                        opp.taker_venue,
                        opp.taker_side,
                        ack.filled_qty,
                        OrderRole::HedgeTaker,
                        state,
                        now_ms,
                    )
                    .await?;
                if hedged_now > 1e-12 {
                    tracked.hedged_qty += hedged_now;
                    if let Some(cur_mk) = pos.active_maker_order.as_mut() {
                        if cur_mk.client_order_id == tracked_cid {
                            cur_mk.hedged_qty += hedged_now;
                            cur_mk.updated_ms = now_ms;
                        }
                    }
                }
                Self::recompute_pair_state(&mut pos, now_ms);
                let persist_mk = if ack.status == OrderStatus::Filled {
                    Some(tracked.clone())
                } else {
                    pos.active_maker_order.clone()
                };
                self.positions.insert(key.to_string(), pos.clone());
                self.persist_atomic_or_halt(&pos, persist_mk.as_ref(), now_ms);
            }
            OrderStatus::Resting | OrderStatus::Submitted => {
                pos.active_maker_order = Some(tracked.clone());
                Self::recompute_pair_state(&mut pos, now_ms);
                if pos.state == PairState::ReconcileRequired {
                    self.risk.add_pause_reason(PauseReason::PendingOrderUnconfirmed(
                        tracked.client_order_id.clone(),
                    ));
                    self.risk.add_pause_reason(PauseReason::PairReconcileRequired(
                        pos.pair_id.clone(),
                    ));
                }
                self.positions.insert(key.to_string(), pos.clone());
                self.persist_atomic_or_halt(&pos, Some(&tracked), now_ms);
            }
            OrderStatus::Unknown => {
                pos.active_maker_order = Some(tracked.clone());
                pos.state = PairState::ReconcileRequired;
                self.risk.add_pause_reason(PauseReason::PendingOrderUnconfirmed(
                    tracked.client_order_id.clone(),
                ));
                self.risk.add_pause_reason(PauseReason::PairReconcileRequired(
                    pos.pair_id.clone(),
                ));
                self.positions.insert(key.to_string(), pos.clone());
                self.persist_atomic_or_halt(&pos, Some(&tracked), now_ms);
            }
            OrderStatus::Cancelled | OrderStatus::Rejected => {
                pos.active_maker_order = None;
                if ack.filled_qty > 1e-12 {
                    self.apply_entry_fill(
                        &mut pos,
                        opp.maker_venue,
                        opp.maker_side,
                        ack.filled_qty,
                        ack.avg_fill_px,
                        ack.fee_usd,
                        now_ms,
                    );
                    pos.state = PairState::HedgingTaker;
                    pos.unhedged_since_ms = Some(now_ms);
                    self.positions.insert(key.to_string(), pos.clone());
                    self.persist_atomic_or_halt(&pos, Some(&tracked), now_ms);

                    if self.risk.halted
                        || self.risk.stop_loss.is_tripped()
                        || self.risk.is_venue_account_unreconciled(opp.taker_venue)
                    {
                        pos.state = PairState::Closing;
                        self.close_pair_legs(&mut pos, state, now_ms).await?;
                    } else {
                        let hedged_now = self
                            .execute_taker_leg(
                                &mut pos,
                                opp.taker_venue,
                                opp.taker_side,
                                ack.filled_qty,
                                OrderRole::HedgeTaker,
                                state,
                                now_ms,
                            )
                            .await?;
                        tracked.hedged_qty += hedged_now;
                    }
                    Self::recompute_pair_state(&mut pos, now_ms);
                    self.positions.insert(key.to_string(), pos.clone());
                    self.persist_atomic_or_halt(&pos, Some(&tracked), now_ms);
                } else {
                    Self::recompute_pair_state(&mut pos, now_ms);
                    self.positions.insert(key.to_string(), pos.clone());
                    self.persist_atomic_or_halt(&pos, Some(&tracked), now_ms);
                }
            }
        }

        self.pair_last_scale_in_ms.insert(key.to_string(), now_ms);
        info!(
            pair_id = %pos.pair_id,
            symbol = %pos.symbol,
            slice_notional = format!("{quantized_notional:.1}"),
            long_qty = pos.long_qty,
            short_qty = pos.short_qty,
            state = ?pos.state,
            "submitted maker scale-in slice"
        );
        Ok(())
    }

    /// Executes an aggressive IOC leg (`EntryTaker` or `HedgeTaker`) with:
    /// - R4-05 strict `fresh_book` freshness & venue health check before submission
    /// - Pre-submit atomic SQLite persistence
    /// - R4-03 immediate Maker cancel on explicit hedge rejection!
    async fn execute_taker_leg(
        &mut self,
        pos: &mut PairPosition,
        venue: Venue,
        side: Side,
        qty: f64,
        role: OrderRole,
        state: &MarketState,
        now_ms: i64,
    ) -> Result<f64> {
        if qty <= 1e-12 {
            return Ok(0.0);
        }
        // Unreconciled protection: NEVER submit a non-reduce-only order to an unreconciled venue!
        if self.risk.is_venue_account_unreconciled(venue) {
            warn!(
                pair_id = %pos.pair_id,
                %venue,
                symbol = %pos.symbol,
                ?role,
                qty,
                "blocked non-reduce-only taker order because venue is unreconciled"
            );
            let _ = self.ledger.record_risk_event(
                now_ms,
                "UNRECONCILED_VENUE_BLOCKED_RISK_INCREASE",
                &format!("pair={} venue={} sym={} role={:?} qty={qty}", pos.pair_id, venue, pos.symbol, role),
            );
            pos.state = PairState::ReconcileRequired;
            self.risk
                .add_pause_reason(PauseReason::PairReconcileRequired(pos.pair_id.clone()));
            if pos
                .active_maker_order
                .as_ref()
                .map(|m| !m.reduce_only)
                .unwrap_or(false)
            {
                self.request_cancel_maker(pos, Some(state), now_ms).await;
            }
            return Ok(0.0);
        }
        // R4-05: Strict book freshness & venue health check! Never submit a hedge using stale quotes!
        let book = match state.fresh_book(
            venue,
            &pos.symbol,
            now_ms,
            self.cfg.transport.stale_book_ms,
        ) {
            Some(b) => b,
            None => {
                warn!(
                    pair_id = %pos.pair_id,
                    %venue,
                    symbol = %pos.symbol,
                    "R4-05: blocked taker submission because orderbook is stale or venue unhealthy"
                );
                let _ = self.ledger.record_risk_event(
                    now_ms,
                    "STALE_BOOK_HEDGE_BLOCKED",
                    &format!("pair={} venue={} sym={}", pos.pair_id, venue, pos.symbol),
                );
                if pos.unhedged_qty() > 1e-9 {
                    pos.unhedged_since_ms.get_or_insert(now_ms);
                }
                if role == OrderRole::HedgeTaker {
                    self.stale_hedge_deferred
                        .insert(pos.pair_id.clone(), "stale_book_hedge_blocked".into());
                }
                Self::recompute_pair_state(pos, now_ms);
                self.persist_atomic_or_halt(pos, None, now_ms);
                return Ok(0.0);
            }
        };
        let (tick, step, raw_sym, mid_str) = if venue == pos.long_venue {
            (
                pos.long_tick_size,
                pos.long_step_size,
                pos.long_raw_symbol.clone(),
                pos.long_market_id.clone(),
            )
        } else {
            (
                pos.short_tick_size,
                pos.short_step_size,
                pos.short_raw_symbol.clone(),
                pos.short_market_id.clone(),
            )
        };
        let slip_mult = self.cfg.strategy.taker_max_slippage_bps / 10_000.0;
        let raw_px = match side {
            Side::Buy => book.best_ask().map(|a| a.0).unwrap_or(book.mid) * (1.0 + slip_mult),
            Side::Sell => book.best_bid().map(|b| b.0).unwrap_or(book.mid) * (1.0 - slip_mult),
        };
        let limit_px = quantize_price(raw_px, tick, side);
        let q = quantize_floor(qty, step);
        if q <= 0.0 {
            return Ok(0.0);
        }

        let tag = match role {
            OrderRole::EntryTaker => "etk",
            _ => "htk",
        };
        let cid = Self::new_client_order_id(&pos.pair_id, tag);
        let req = OrderRequest {
            client_order_id: cid.clone(),
            venue,
            symbol: pos.symbol.clone(),
            raw_symbol: raw_sym,
            market_id: mid_str,
            side,
            order_type: OrderType::Ioc,
            price: limit_px,
            qty: q,
            reduce_only: false,
            tick_size: tick,
            step_size: step,
        };

        let mut tracked = TrackedOrder {
            client_order_id: req.client_order_id.clone(),
            exchange_order_id: String::new(),
            pair_id: pos.pair_id.clone(),
            venue,
            symbol: req.symbol.clone(),
            raw_symbol: req.raw_symbol.clone(),
            market_id: req.market_id.clone(),
            side,
            order_type: req.order_type,
            role,
            price: req.price,
            qty: req.qty,
            reduce_only: false,
            tick_size: req.tick_size,
            step_size: req.step_size,
            status: OrderStatus::Submitted,
            cum_filled_qty: 0.0,
            cum_filled_notional: 0.0,
            hedged_qty: 0.0,
            avg_fill_px: 0.0,
            cum_fee_usd: 0.0,
            fee_status: FeeStatus::Missing,
            cancel_requested: false,
            cancel_attempts: 0,
            last_cancel_ms: 0,
            next_cancel_ms: 0,
            cancel_verify_clean_count: 0,
            strategy_owned: true,
            placed_ms: now_ms,
            updated_ms: now_ms,
        };
        pos.pending_orders.push(tracked.clone());
        self.persist_atomic_or_halt(pos, Some(&tracked), now_ms);
        if self.risk.halted && role == OrderRole::EntryTaker {
            pos.pending_orders.retain(|o| o.client_order_id != cid);
            return Ok(0.0);
        }

        let ack = match self.router.place_order(&req, state).await {
            Ok(a) => a,
            Err(e) => {
                error!(
                    pair_id = %pos.pair_id,
                    %venue,
                    error = %e,
                    "taker RPC failed/timed out — marking Unknown and locking ReconcileRequired"
                );
                let _ = self.ledger.record_risk_event(
                    now_ms,
                    "TAKER_HEDGE_RPC_ERROR",
                    &format!(
                        "pair={} venue={} cid={} err={}",
                        pos.pair_id, venue, req.client_order_id, e
                    ),
                );
                tracked.status = OrderStatus::Unknown;
                tracked.updated_ms = now_ms;
                if let Some(slot) = pos.pending_orders.iter_mut().find(|o| o.client_order_id == cid)
                {
                    *slot = tracked.clone();
                }
                pos.state = PairState::ReconcileRequired;
                self.risk
                    .add_pause_reason(PauseReason::PendingOrderUnconfirmed(cid));
                self.risk
                    .add_pause_reason(PauseReason::PairReconcileRequired(pos.pair_id.clone()));
                self.persist_atomic_or_halt(pos, Some(&tracked), now_ms);
                return Ok(0.0);
            }
        };
        self.record_order_or_halt(&req, &ack, now_ms);

        tracked.exchange_order_id = ack.exchange_order_id.clone();
        tracked.status = ack.status;
        tracked.cum_filled_qty = ack.filled_qty;
        tracked.cum_filled_notional = ack.filled_qty * ack.avg_fill_px;
        tracked.avg_fill_px = ack.avg_fill_px;
        tracked.cum_fee_usd = ack.fee_usd;
        tracked.fee_status = ack.fee_status;
        tracked.updated_ms = now_ms;

        let filled = ack.filled_qty;
        if filled > 0.0 {
            self.apply_entry_fill(
                pos,
                venue,
                side,
                filled,
                ack.avg_fill_px,
                ack.fee_usd,
                now_ms,
            );
        }

        if ack.status.is_terminal() {
            pos.pending_orders.retain(|o| o.client_order_id != cid);
            self.risk.clear_order_pause_reasons(&cid);
            // R4-03: Explicit hedge rejection immediately stops resting Maker from expanding risk!
            if role == OrderRole::HedgeTaker && ack.status == OrderStatus::Rejected {
                warn!(
                    pair_id = %pos.pair_id,
                    %venue,
                    reason = ?ack.reason,
                    "R4-03: hedge explicitly rejected — cancelling resting Maker quote immediately"
                );
                let _ = self.ledger.record_risk_event(
                    now_ms,
                    "HEDGE_REJECTED",
                    &format!("pair={} venue={} reason={:?}", pos.pair_id, venue, ack.reason),
                );
                self.pair_cooldown_until_ms
                    .insert(pos.pair_key(), now_ms + 30_000);
                if pos.unhedged_qty() > 1e-9 {
                    pos.unhedged_since_ms.get_or_insert(now_ms);
                }
                if pos.active_maker_order.is_some() {
                    self.request_cancel_maker(pos, Some(state), now_ms).await;
                }
            }
        } else {
            if let Some(slot) = pos.pending_orders.iter_mut().find(|o| o.client_order_id == cid) {
                *slot = tracked.clone();
            }
            if matches!(ack.status, OrderStatus::Unknown | OrderStatus::Submitted) {
                self.risk
                    .add_pause_reason(PauseReason::PendingOrderUnconfirmed(cid));
                self.risk
                    .add_pause_reason(PauseReason::PairReconcileRequired(pos.pair_id.clone()));
            }
        }

        self.stale_hedge_deferred.remove(&pos.pair_id);
        Self::recompute_pair_state(pos, now_ms);
        self.persist_atomic_or_halt(pos, Some(&tracked), now_ms);
        Ok(filled)
    }

    /// Dispatches the opposite-leg hedge or reduce-only close after a fill delta is discovered
    /// during cancel confirmation or cancel-not-found verification, or defers it safely when no
    /// fresh `MarketState` is available (e.g. during feed disconnect).
    async fn handle_cancel_discovered_fill(
        &mut self,
        pos: &mut PairPosition,
        mk_role: OrderRole,
        mk_cid: &str,
        mk_venue: Venue,
        mk_cum_filled: f64,
        mk_hedged: f64,
        state: Option<&MarketState>,
        now_ms: i64,
    ) {
        if mk_role == OrderRole::CloseMaker {
            let opp_venue = if mk_venue == pos.long_venue {
                pos.short_venue
            } else {
                pos.long_venue
            };
            let opp_side = if opp_venue == pos.long_venue {
                Side::Sell
            } else {
                Side::Buy
            };
            let opp_rem = if opp_venue == pos.long_venue {
                pos.long_qty
            } else {
                pos.short_qty
            };
            let reserved: f64 = pos
                .pending_orders
                .iter()
                .filter(|o| o.reduce_only && o.venue == opp_venue && o.status.is_open_or_ambiguous())
                .map(|o| (o.qty - o.cum_filled_qty).max(0.0))
                .sum();
            let maker_rem = if mk_venue == pos.long_venue {
                pos.long_qty
            } else {
                pos.short_qty
            };
            let to_close = ((mk_cum_filled - mk_hedged).min(opp_rem - maker_rem) - reserved).max(0.0);
            if to_close <= 1e-9 {
                return;
            }
            if let Some(st) = state {
                let opp_before = opp_rem;
                let outcome = self
                    .close_leg_ioc(pos, opp_venue, opp_side, to_close, st, now_ms)
                    .await;
                let opp_after = if opp_venue == pos.long_venue {
                    pos.long_qty
                } else {
                    pos.short_qty
                };
                let closed_delta = (opp_before - opp_after).max(0.0);
                if closed_delta > 1e-12 {
                    if let Some(cur_mk) = pos.active_maker_order.as_mut() {
                        if cur_mk.client_order_id == mk_cid {
                            cur_mk.hedged_qty += closed_delta;
                            cur_mk.updated_ms = now_ms;
                        }
                    }
                }
                if matches!(outcome, LegCloseOutcome::Ambiguous(_)) {
                    pos.state = PairState::ReconcileRequired;
                    self.risk
                        .add_pause_reason(PauseReason::PairReconcileRequired(pos.pair_id.clone()));
                } else {
                    Self::recompute_pair_state(pos, now_ms);
                    if pos.state != PairState::ReconcileRequired {
                        self.risk.clear_pair_reconcile_pause(&pos.pair_id);
                    }
                }
                let live_mk = pos.active_maker_order.clone();
                self.persist_atomic_or_halt(pos, live_mk.as_ref(), now_ms);
            } else {
                pos.state = PairState::Closing;
                let live_mk = pos.active_maker_order.clone();
                self.persist_atomic_or_halt(pos, live_mk.as_ref(), now_ms);
            }
            return;
        }

        // EntryMaker fill discovered during cancel / cancel-verify: MUST hedge or defer!
        let hedge_venue = if mk_venue == pos.long_venue {
            pos.short_venue
        } else {
            pos.long_venue
        };
        let hedge_side = if hedge_venue == pos.long_venue {
            Side::Buy
        } else {
            Side::Sell
        };
        let in_flight = Self::in_flight_hedge_qty(pos, hedge_venue, hedge_side);
        let has_unknown_hedge = Self::has_unknown_hedge_order(pos, hedge_venue, hedge_side);
        let to_hedge = (mk_cum_filled - mk_hedged - in_flight).max(0.0);
        if to_hedge <= 1e-9 || has_unknown_hedge {
            return;
        }
        if pos.unhedged_qty() > 1e-9 {
            pos.unhedged_since_ms.get_or_insert(now_ms);
        }
        let Some(st) = state else {
            self.stale_hedge_deferred.insert(
                pos.pair_id.clone(),
                "cancel_discovered_fill_without_state".into(),
            );
            let live_mk = pos.active_maker_order.clone();
            self.persist_atomic_or_halt(pos, live_mk.as_ref(), now_ms);
            return;
        };

        if self.risk.halted
            || self.risk.stop_loss.is_tripped()
            || self.risk.is_venue_account_unreconciled(hedge_venue)
        {
            let evt_type = if self.risk.is_venue_account_unreconciled(hedge_venue)
                && !self.risk.halted
                && !self.risk.stop_loss.is_tripped()
            {
                "UNRECONCILED_VENUE_BLOCKED_HEDGE"
            } else {
                "STOP_LOSS_LATE_FILL_DIRECT_REDUCE"
            };
            let _ = self.ledger.record_risk_event(
                now_ms,
                evt_type,
                &format!(
                    "pair={} maker_venue={} hedge_venue={} filled={}",
                    pos.pair_id, mk_venue, hedge_venue, mk_cum_filled
                ),
            );
            if pos.active_maker_order.is_none() && !Self::has_any_open_hedge_order(pos) {
                pos.state = PairState::Closing;
                let _ = self.close_pair_legs(pos, st, now_ms).await;
            }
        } else if let Ok(hedged_now) = Box::pin(self.execute_taker_leg(
            pos,
            hedge_venue,
            hedge_side,
            to_hedge,
            OrderRole::HedgeTaker,
            st,
            now_ms,
        ))
        .await
        {
            if hedged_now > 1e-12 {
                if let Some(cur_mk) = pos.active_maker_order.as_mut() {
                    if cur_mk.client_order_id == mk_cid {
                        cur_mk.hedged_qty += hedged_now;
                        cur_mk.updated_ms = now_ms;
                    }
                }
            }
        }
        Self::recompute_pair_state(pos, now_ms);
        if pos.state != PairState::ReconcileRequired {
            self.risk.clear_pair_reconcile_pause(&pos.pair_id);
        }
        let live_mk = pos.active_maker_order.clone();
        self.persist_atomic_or_halt(pos, live_mk.as_ref(), now_ms);
    }

    async fn request_cancel_maker(
        &mut self,
        pos: &mut PairPosition,
        state: Option<&MarketState>,
        now_ms: i64,
    ) {
        let Some(mut mk) = pos.active_maker_order.clone() else {
            return;
        };
        // Rate-limit & exponential backoff: prevent cancel storms (e.g. repeated BULK HTTP 200 order not found)
        // and avoid colliding with STEP A ghost-order snapshot verification backoff on the same tick.
        if mk.next_cancel_ms > 0 && now_ms < mk.next_cancel_ms {
            return;
        }
        mk.cancel_requested = true;
        mk.cancel_attempts = mk.cancel_attempts.saturating_add(1);
        mk.last_cancel_ms = now_ms;
        mk.updated_ms = now_ms;
        if mk.exchange_order_id.is_empty() {
            mk.cancel_verify_clean_count = 0;
            mk.next_cancel_ms = now_ms + compute_cancel_backoff_ms(mk.cancel_attempts, false);
            pos.active_maker_order = Some(mk.clone());
            pos.state = PairState::ReconcileRequired;
            self.risk.add_pause_reason(PauseReason::PendingOrderUnconfirmed(
                mk.client_order_id.clone(),
            ));
            self.risk
                .add_pause_reason(PauseReason::PairReconcileRequired(pos.pair_id.clone()));
            self.persist_atomic_or_halt(pos, Some(&mk), now_ms);
            return;
        }
        let req = CancelRequest {
            venue: mk.venue,
            symbol: mk.symbol.clone(),
            raw_symbol: mk.raw_symbol.clone(),
            market_id: mk.market_id.clone(),
            client_order_id: mk.client_order_id.clone(),
            exchange_order_id: mk.exchange_order_id.clone(),
        };
        let unconfirmed_reason: Option<String> = match self.router.cancel_order(&req).await {
            Ok(ack) if ack.confirmed_cancelled => {
                let mut discovered_fill = false;
                if ack.cum_filled_qty.is_some()
                    || ack.terminal_status == Some(OrderStatus::Filled)
                {
                    let cum = ack.cum_filled_qty.unwrap_or(0.0);
                    let fee_st = if ack.fee_status != FeeStatus::Missing {
                        ack.fee_status
                    } else {
                        FeeStatus::from_optional_fee(ack.cum_fee_usd).1
                    };
                    let fee_val = ack.cum_fee_usd.map(f64::abs).unwrap_or(0.0);
                    let fake_upd = OrderUpdateEvent {
                        client_order_id: mk.client_order_id.clone(),
                        exchange_order_id: mk.exchange_order_id.clone(),
                        venue: mk.venue,
                        symbol: mk.symbol.clone(),
                        status: ack.terminal_status.unwrap_or(OrderStatus::Cancelled),
                        cum_filled_qty: cum,
                        avg_fill_px: ack.avg_fill_px.unwrap_or(mk.price),
                        cum_fee_usd: if fee_st == FeeStatus::Missing {
                            mk.cum_fee_usd
                        } else {
                            fee_val
                        },
                        fee_status: fee_st,
                        ts_ms: now_ms,
                        reason: ack.reason.clone(),
                    };
                    if let Some(reg_reason) = Self::detect_regressive_update(&mk, &fake_upd) {
                        warn!(
                            pair_id = %pos.pair_id,
                            venue = %mk.venue,
                            cid = %mk.client_order_id,
                            oid = %mk.exchange_order_id,
                            reason = %reg_reason,
                            "stale or conflicting cancel response rejected; retaining active Maker in ReconcileRequired"
                        );
                        let _ = self.ledger.record_risk_event(
                            now_ms,
                            "STALE_OR_CONFLICTING_ORDER_UPDATE",
                            &format!(
                                "pair={} venue={} cid={} oid={} source=cancel_ack {reg_reason}",
                                pos.pair_id, mk.venue, mk.client_order_id, mk.exchange_order_id
                            ),
                        );
                        mk.cancel_verify_clean_count = 0;
                        mk.next_cancel_ms = now_ms + compute_cancel_backoff_ms(mk.cancel_attempts, false);
                        pos.active_maker_order = Some(mk.clone());
                        pos.state = PairState::ReconcileRequired;
                        self.risk.add_pause_reason(PauseReason::PendingOrderUnconfirmed(
                            mk.client_order_id.clone(),
                        ));
                        self.risk.add_pause_reason(PauseReason::PairReconcileRequired(
                            pos.pair_id.clone(),
                        ));
                        self.persist_atomic_or_halt(pos, Some(&mk), now_ms);
                        return;
                    }
                    let (delta, inc_px, delta_fee) =
                        Self::compute_incremental_fill(&mut mk, &fake_upd);
                    if delta > 1e-12 {
                        discovered_fill = true;
                        if mk.role == OrderRole::CloseMaker {
                            self.apply_close_fill(pos, mk.venue, mk.side, delta, inc_px, delta_fee);
                        } else {
                            self.apply_entry_fill(
                                pos, mk.venue, mk.side, delta, inc_px, delta_fee, now_ms,
                            );
                        }
                    } else if delta_fee > 1e-12 {
                        pos.realized_fees_usd += delta_fee;
                        self.realized_pnl_usd -= delta_fee;
                    }
                }
                mk.status = ack.terminal_status.unwrap_or(OrderStatus::Cancelled);
                mk.cancel_verify_clean_count = 0;
                self.risk.clear_order_pause_reasons(&mk.client_order_id);
                pos.active_maker_order = None;
                Self::recompute_pair_state(pos, now_ms);
                if pos.state != PairState::ReconcileRequired {
                    self.risk.clear_pair_reconcile_pause(&pos.pair_id);
                }
                self.persist_atomic_or_halt(pos, Some(&mk), now_ms);
                if discovered_fill {
                    self.handle_cancel_discovered_fill(
                        pos,
                        mk.role,
                        &mk.client_order_id,
                        mk.venue,
                        mk.cum_filled_qty,
                        mk.hedged_qty,
                        state,
                        now_ms,
                    )
                    .await;
                }
                return;
            }
            Ok(ack) => Some(ack.reason.unwrap_or_else(|| "cancel_unconfirmed".into())),
            Err(e) => Some(format!("cancel_rpc_error: {e}")),
        };

        let reason_str = unconfirmed_reason.unwrap_or_else(|| "cancel_unconfirmed".into());
        let not_found = is_cancel_not_found(Some(&reason_str));
        let backoff_ms = compute_cancel_backoff_ms(mk.cancel_attempts, not_found);
        mk.next_cancel_ms = now_ms + backoff_ms;

        warn!(
            pair_id = %pos.pair_id,
            venue = %mk.venue,
            oid = %mk.exchange_order_id,
            attempt = mk.cancel_attempts,
            backoff_ms,
            not_found,
            reason = %reason_str,
            "cancel not confirmed; applying backoff and idempotent verification"
        );
        let rl_key = format!("cancel_unconfirmed:{}", mk.client_order_id);
        if self.should_emit_rate_limited(&rl_key, now_ms, EVENT_LOG_RATE_LIMIT_MS) {
            let _ = self.ledger.record_risk_event(
                now_ms,
                "CANCEL_UNCONFIRMED",
                &format!(
                    "pair={} venue={} cid={} oid={} attempt={} backoff_ms={} reason={}",
                    pos.pair_id, mk.venue, mk.client_order_id, mk.exchange_order_id, mk.cancel_attempts, backoff_ms, reason_str
                ),
            );
        }

        // Idempotent verification of order fills and live account position when cancel returned `not found`.
        // NEVER declare cancel succeeded solely from `not found`!
        if not_found {
            let q = OrderQuery {
                venue: mk.venue,
                symbol: mk.symbol.clone(),
                raw_symbol: mk.raw_symbol.clone(),
                market_id: mk.market_id.clone(),
                client_order_id: mk.client_order_id.clone(),
                exchange_order_id: mk.exchange_order_id.clone(),
                expected_qty: mk.qty,
            };
            match self.router.query_order(&q).await {
                Ok(qack) if qack.status != OrderStatus::Unknown => {
                    let upd = OrderUpdateEvent {
                        client_order_id: mk.client_order_id.clone(),
                        exchange_order_id: if qack.exchange_order_id.is_empty() {
                            mk.exchange_order_id.clone()
                        } else {
                            qack.exchange_order_id.clone()
                        },
                        venue: mk.venue,
                        symbol: mk.symbol.clone(),
                        status: qack.status,
                        cum_filled_qty: qack.filled_qty,
                        avg_fill_px: qack.avg_fill_px,
                        cum_fee_usd: qack.fee_usd,
                        fee_status: qack.fee_status,
                        ts_ms: now_ms,
                        reason: qack.reason.clone(),
                    };
                    if let Some(reg_reason) = Self::detect_regressive_update(&mk, &upd) {
                        warn!(
                            pair_id = %pos.pair_id,
                            venue = %mk.venue,
                            cid = %mk.client_order_id,
                            oid = %mk.exchange_order_id,
                            reason = %reg_reason,
                            "stale or conflicting query_order after cancel not_found rejected; retaining active Maker in ReconcileRequired"
                        );
                        let _ = self.ledger.record_risk_event(
                            now_ms,
                            "STALE_OR_CONFLICTING_ORDER_UPDATE",
                            &format!(
                                "pair={} venue={} cid={} oid={} source=cancel_verify_query {reg_reason}",
                                pos.pair_id, mk.venue, mk.client_order_id, mk.exchange_order_id
                            ),
                        );
                        mk.cancel_verify_clean_count = 0;
                        pos.active_maker_order = Some(mk.clone());
                        pos.state = PairState::ReconcileRequired;
                        self.risk.add_pause_reason(PauseReason::PendingOrderUnconfirmed(
                            mk.client_order_id.clone(),
                        ));
                        self.risk.add_pause_reason(PauseReason::PairReconcileRequired(
                            pos.pair_id.clone(),
                        ));
                        self.persist_atomic_or_halt(pos, Some(&mk), now_ms);
                        return;
                    }
                    let (delta, inc_px, delta_fee) = Self::compute_incremental_fill(&mut mk, &upd);
                    if delta > 1e-12 {
                        if mk.role == OrderRole::CloseMaker {
                            self.apply_close_fill(pos, mk.venue, mk.side, delta, inc_px, delta_fee);
                        } else {
                            self.apply_entry_fill(
                                pos, mk.venue, mk.side, delta, inc_px, delta_fee, now_ms,
                            );
                        }
                    } else if delta_fee > 1e-12 {
                        pos.realized_fees_usd += delta_fee;
                        self.realized_pnl_usd -= delta_fee;
                    }
                    mk.status = qack.status;
                    mk.cancel_verify_clean_count = 0;
                    if qack.status.is_terminal() {
                        self.risk.clear_order_pause_reasons(&mk.client_order_id);
                        pos.active_maker_order = None;
                        Self::recompute_pair_state(pos, now_ms);
                        if pos.state != PairState::ReconcileRequired {
                            self.risk.clear_pair_reconcile_pause(&pos.pair_id);
                        }
                    } else {
                        // Order is still live (Resting/PartiallyFilled): retain with backoff, never treat as cancelled.
                        pos.active_maker_order = Some(mk.clone());
                    }
                    self.persist_atomic_or_halt(pos, Some(&mk), now_ms);
                    if delta > 1e-12 {
                        self.handle_cancel_discovered_fill(
                            pos,
                            mk.role,
                            &mk.client_order_id,
                            mk.venue,
                            mk.cum_filled_qty,
                            mk.hedged_qty,
                            state,
                            now_ms,
                        )
                        .await;
                    }
                    return;
                }
                Err(query_err) => {
                    mk.cancel_verify_clean_count = 0;
                    warn!(
                        pair_id = %pos.pair_id,
                        venue = %mk.venue,
                        oid = %mk.exchange_order_id,
                        error = %query_err,
                        "order query failed after cancel not_found; resetting clean count and retaining order"
                    );
                    pos.active_maker_order = Some(mk.clone());
                    pos.state = PairState::ReconcileRequired;
                    self.risk.add_pause_reason(PauseReason::PendingOrderUnconfirmed(
                        mk.client_order_id.clone(),
                    ));
                    self.risk
                        .add_pause_reason(PauseReason::PairReconcileRequired(pos.pair_id.clone()));
                    self.persist_atomic_or_halt(pos, Some(&mk), now_ms);
                    return;
                }
                Ok(_) => {}
            }

            // `query_order` returned Unknown -> verify against live account snapshot (open orders + position).
            match self.router.query_account_snapshot(mk.venue).await {
                Ok(snap) => {
                    let still_open = snap
                        .open_order_ids
                        .iter()
                        .any(|oid| order_matches_snapshot_open_id(&mk, mk.venue, oid, &snap));
                    if still_open {
                        mk.cancel_verify_clean_count = 0;
                        pos.active_maker_order = Some(mk.clone());
                        self.persist_atomic_or_halt(pos, Some(&mk), now_ms);
                        return;
                    }
                    let venue_signed = snap.positions.get(&mk.symbol).copied().unwrap_or(0.0);
                    let local_signed =
                        self.local_signed_position_for(mk.venue, &mk.symbol, Some(pos));
                    if (venue_signed - local_signed).abs() > 1e-6 {
                        // Position disagrees -> likely filled while cancel said `not found`! NEVER declare cancelled!
                        mk.cancel_verify_clean_count = 0;
                        pos.active_maker_order = Some(mk.clone());
                        pos.state = PairState::ReconcileRequired;
                        self.risk.add_pause_reason(PauseReason::AccountPositionMismatch {
                            venue: mk.venue,
                            symbol: mk.symbol.clone(),
                        });
                        self.risk.add_pause_reason(PauseReason::PendingOrderUnconfirmed(
                            mk.client_order_id.clone(),
                        ));
                        self.risk
                            .add_pause_reason(PauseReason::PairReconcileRequired(pos.pair_id.clone()));
                        let mm_key = format!("cancel_pos_mismatch:{}", mk.client_order_id);
                        if self.should_emit_rate_limited(&mm_key, now_ms, EVENT_LOG_RATE_LIMIT_MS) {
                            error!(
                                pair_id = %pos.pair_id,
                                venue = %mk.venue,
                                symbol = %mk.symbol,
                                oid = %mk.exchange_order_id,
                                venue_signed,
                                local_signed,
                                "cancel returned not found BUT live venue position differs from local — refusing to mark cancelled"
                            );
                            let _ = self.ledger.record_risk_event(
                                now_ms,
                                "CANCEL_VERIFY_POSITION_MISMATCH",
                                &format!(
                                    "pair={} venue={} sym={} oid={} venue_pos={} local_pos={}",
                                    pos.pair_id, mk.venue, mk.symbol, mk.exchange_order_id, venue_signed, local_signed
                                ),
                            );
                        }
                        self.persist_atomic_or_halt(pos, Some(&mk), now_ms);
                        return;
                    }

                    // Order is absent from open_order_ids AND live position matches local tracked position.
                    // Require CANCEL_VERIFY_CONFIRMATIONS_REQUIRED consecutive clean verifications across
                    // backoff-spaced attempts before detaching so eventual-consistency lag never drops a fill.
                    mk.cancel_verify_clean_count = mk.cancel_verify_clean_count.saturating_add(1);
                    if mk.cancel_verify_clean_count >= CANCEL_VERIFY_CONFIRMATIONS_REQUIRED {
                        warn!(
                            pair_id = %pos.pair_id,
                            venue = %mk.venue,
                            oid = %mk.exchange_order_id,
                            confirmations = mk.cancel_verify_clean_count,
                            "unconfirmed cancel verified absent in openOrders with reconciled live position; resolving as Cancelled"
                        );
                        mk.status = OrderStatus::Cancelled;
                        self.risk.clear_order_pause_reasons(&mk.client_order_id);
                        pos.active_maker_order = None;
                        Self::recompute_pair_state(pos, now_ms);
                        if pos.state != PairState::ReconcileRequired {
                            self.risk.clear_pair_reconcile_pause(&pos.pair_id);
                        }
                        self.persist_atomic_or_halt(pos, Some(&mk), now_ms);
                        return;
                    }
                    // First clean verification: retain order in ReconcileRequired until second confirmation.
                    pos.active_maker_order = Some(mk.clone());
                    pos.state = PairState::ReconcileRequired;
                    self.risk.add_pause_reason(PauseReason::PendingOrderUnconfirmed(
                        mk.client_order_id.clone(),
                    ));
                    self.risk
                        .add_pause_reason(PauseReason::PairReconcileRequired(pos.pair_id.clone()));
                    self.persist_atomic_or_halt(pos, Some(&mk), now_ms);
                    return;
                }
                Err(snap_err) => {
                    mk.cancel_verify_clean_count = 0;
                    warn!(
                        pair_id = %pos.pair_id,
                        venue = %mk.venue,
                        oid = %mk.exchange_order_id,
                        error = %snap_err,
                        "account snapshot verification failed after cancel not_found; retaining order in ReconcileRequired"
                    );
                    pos.active_maker_order = Some(mk.clone());
                    pos.state = PairState::ReconcileRequired;
                    self.risk.add_pause_reason(PauseReason::PendingOrderUnconfirmed(
                        mk.client_order_id.clone(),
                    ));
                    self.risk
                        .add_pause_reason(PauseReason::PairReconcileRequired(pos.pair_id.clone()));
                    self.persist_atomic_or_halt(pos, Some(&mk), now_ms);
                    return;
                }
            }
        }

        // Non-not_found cancel error/pending: reset clean counter so stale clean counts cannot carry over.
        mk.cancel_verify_clean_count = 0;
        pos.active_maker_order = Some(mk.clone());
        self.persist_atomic_or_halt(pos, Some(&mk), now_ms);
    }

    async fn manage_positions(&mut self, state: &MarketState, now_ms: i64) -> Result<()> {
        let keys: Vec<String> = self.positions.keys().cloned().collect();
        for key in keys {
            let Some(initial_pos) = self.positions.get(&key).cloned() else {
                continue;
            };
            if initial_pos.state == PairState::Flat && initial_pos.is_confirmed_flat() {
                continue;
            }

            // =========================================================================
            // STEP A (R3-02, R4-02): Poll EVERY non-terminal order INDEPENDENT of `pos.state`
            // AND NEVER skip receiptless pre-submit orders (`exchange_order_id == ""`)!
            // =========================================================================
            let to_poll: Vec<TrackedOrder> = initial_pos
                .active_maker_order
                .iter()
                .chain(initial_pos.pending_orders.iter())
                .filter(|o| o.status.is_open_or_ambiguous())
                .cloned()
                .collect();

            for ord in to_poll {
                if ord.client_order_id.is_empty() && ord.exchange_order_id.is_empty() {
                    continue;
                }
                let q = OrderQuery {
                    venue: ord.venue,
                    symbol: ord.symbol.clone(),
                    raw_symbol: ord.raw_symbol.clone(),
                    market_id: ord.market_id.clone(),
                    client_order_id: ord.client_order_id.clone(),
                    exchange_order_id: ord.exchange_order_id.clone(),
                    expected_qty: ord.qty,
                };
                if let Ok(ack) = self.router.query_order(&q).await {
                    let has_new_info = ack.status != OrderStatus::Unknown
                        && (ack.status.is_terminal()
                            || ack.filled_qty > ord.cum_filled_qty + 1e-12
                            || ack.filled_qty + 1e-12 < ord.cum_filled_qty
                            || ack.fee_usd > ord.cum_fee_usd + 1e-12
                            || (ack.fee_status != FeeStatus::Missing
                                && ord.fee_status != FeeStatus::Missing
                                && ack.fee_usd + 1e-9 < ord.cum_fee_usd)
                            || ack.status != ord.status
                            || (!ack.exchange_order_id.is_empty()
                                && ack.exchange_order_id != ord.exchange_order_id));
                    if has_new_info {
                        self.on_order_update(
                            OrderUpdateEvent {
                                client_order_id: ord.client_order_id.clone(),
                                exchange_order_id: ack.exchange_order_id,
                                venue: ord.venue,
                                symbol: ord.symbol.clone(),
                                status: ack.status,
                                cum_filled_qty: ack.filled_qty,
                                avg_fill_px: ack.avg_fill_px,
                                cum_fee_usd: ack.fee_usd,
                                fee_status: ack.fee_status,
                                ts_ms: now_ms,
                                reason: ack.reason,
                            },
                            state,
                        )
                        .await?;
                    } else if ack.status != OrderStatus::Unknown && !ack.status.is_terminal() {
                        // Any live order evidence (even with unchanged status/qty) MUST immediately
                        // reset `cancel_verify_clean_count` so intermittent `Unknown` polls cannot
                        // accumulate clean confirmations across live sightings and detach a live order!
                        let mut updated_pair_and_ord: Option<(PairPosition, TrackedOrder)> = None;
                        if let Some(pos_mut) = self.positions.get_mut(&key) {
                            let mut changed_ord: Option<TrackedOrder> = None;
                            if let Some(ref mut mk) = pos_mut.active_maker_order {
                                if mk.client_order_id == ord.client_order_id
                                    && mk.cancel_verify_clean_count > 0
                                {
                                    mk.cancel_verify_clean_count = 0;
                                    mk.updated_ms = now_ms;
                                    changed_ord = Some(mk.clone());
                                }
                            }
                            if changed_ord.is_none() {
                                if let Some(po) = pos_mut
                                    .pending_orders
                                    .iter_mut()
                                    .find(|o| o.client_order_id == ord.client_order_id)
                                {
                                    if po.cancel_verify_clean_count > 0 {
                                        po.cancel_verify_clean_count = 0;
                                        po.updated_ms = now_ms;
                                        changed_ord = Some(po.clone());
                                    }
                                }
                            }
                            if let Some(ord_snap) = changed_ord {
                                updated_pair_and_ord = Some((pos_mut.clone(), ord_snap));
                            }
                        }
                        if let Some((pos_snap, ord_snap)) = updated_pair_and_ord {
                            self.persist_atomic_or_halt(&pos_snap, Some(&ord_snap), now_ms);
                        }
                    } else if ack.status == OrderStatus::Unknown
                        && ord.status == OrderStatus::Submitted
                        && ord.cum_filled_qty < 1e-12
                        && (ord.exchange_order_id.is_empty()
                            || ord.exchange_order_id.starts_with("cid:"))
                        && now_ms.saturating_sub(ord.placed_ms) >= 15_000
                        && now_ms >= ord.next_cancel_ms
                    {
                        // Self-heal unindexed ghost `Submitted` orders (e.g. Lighter ALO tx dropped by
                        // sequencer before getting an `order_index`): unified with the 2-consecutive
                        // clean-snapshot policy (open order absent + live position matches local).
                        let local_signed =
                            self.local_signed_position_for(ord.venue, &ord.symbol, None);
                        let mut ghost_ready_to_resolve = false;
                        let mut updated_pair_and_ord: Option<(PairPosition, TrackedOrder)> = None;
                        match self.router.query_account_snapshot(ord.venue).await {
                            Ok(snap) => {
                                let still_open = snap.open_order_ids.iter().any(|oid| {
                                    order_matches_snapshot_open_id(&ord, ord.venue, oid, &snap)
                                });
                                let venue_pos =
                                    snap.positions.get(&ord.symbol).copied().unwrap_or(0.0);
                                let clean = !still_open && (venue_pos - local_signed).abs() <= 1e-6;
                                if let Some(pos_mut) = self.positions.get_mut(&key) {
                                    let target = pos_mut
                                        .active_maker_order
                                        .as_mut()
                                        .filter(|m| m.client_order_id == ord.client_order_id)
                                        .or_else(|| {
                                            pos_mut
                                                .pending_orders
                                                .iter_mut()
                                                .find(|o| o.client_order_id == ord.client_order_id)
                                        });
                                    if let Some(t) = target {
                                        if clean {
                                            t.cancel_verify_clean_count =
                                                t.cancel_verify_clean_count.saturating_add(1);
                                            t.next_cancel_ms =
                                                now_ms + CANCEL_NOT_FOUND_BACKOFF_BASE_MS;
                                            t.updated_ms = now_ms;
                                            ghost_ready_to_resolve = t.cancel_verify_clean_count
                                                >= CANCEL_VERIFY_CONFIRMATIONS_REQUIRED;
                                        } else {
                                            t.cancel_verify_clean_count = 0;
                                            t.next_cancel_ms =
                                                now_ms + CANCEL_NOT_FOUND_BACKOFF_BASE_MS;
                                            t.updated_ms = now_ms;
                                        }
                                        let t_snap = t.clone();
                                        updated_pair_and_ord = Some((pos_mut.clone(), t_snap));
                                    }
                                }
                            }
                            Err(_) => {
                                if let Some(pos_mut) = self.positions.get_mut(&key) {
                                    let target = pos_mut
                                        .active_maker_order
                                        .as_mut()
                                        .filter(|m| m.client_order_id == ord.client_order_id)
                                        .or_else(|| {
                                            pos_mut
                                                .pending_orders
                                                .iter_mut()
                                                .find(|o| o.client_order_id == ord.client_order_id)
                                        });
                                    if let Some(t) = target {
                                        t.cancel_verify_clean_count = 0;
                                        t.next_cancel_ms =
                                            now_ms + CANCEL_NOT_FOUND_BACKOFF_BASE_MS;
                                        t.updated_ms = now_ms;
                                        let t_snap = t.clone();
                                        updated_pair_and_ord = Some((pos_mut.clone(), t_snap));
                                    }
                                }
                            }
                        }
                        if let Some((pos_snap, ord_snap)) = updated_pair_and_ord {
                            self.persist_atomic_or_halt(&pos_snap, Some(&ord_snap), now_ms);
                        }
                        if ghost_ready_to_resolve {
                            warn!(
                                pair_id = %initial_pos.pair_id,
                                venue = %ord.venue,
                                symbol = %ord.symbol,
                                cid = %ord.client_order_id,
                                oid = %ord.exchange_order_id,
                                age_ms = now_ms.saturating_sub(ord.placed_ms),
                                "ghost Submitted order confirmed absent across consecutive live account snapshots; resolving as Cancelled"
                            );
                            self.on_order_update(
                                OrderUpdateEvent {
                                    client_order_id: ord.client_order_id.clone(),
                                    exchange_order_id: ord.exchange_order_id.clone(),
                                    venue: ord.venue,
                                    symbol: ord.symbol.clone(),
                                    status: OrderStatus::Cancelled,
                                    cum_filled_qty: 0.0,
                                    avg_fill_px: 0.0,
                                    cum_fee_usd: 0.0,
                                    fee_status: FeeStatus::ConfirmedZero,
                                    ts_ms: now_ms,
                                    reason: Some(
                                        "confirmed_absent_by_consecutive_live_account_snapshots"
                                            .into(),
                                    ),
                                },
                                state,
                            )
                            .await?;
                        }
                    }
                }
            }

            // Self-heal any already-persisted pending order that is 100% filled (cum_filled_qty >= qty)
            // but was recorded as PartiallyFilled (e.g. BULK `working` with remainingSz == 0).
            if let Some(pos_mut) = self.positions.get_mut(&key) {
                let mut completed_orders: Vec<TrackedOrder> = Vec::new();
                for o in &mut pos_mut.pending_orders {
                    if o.qty > 0.0
                        && o.cum_filled_qty >= o.qty - 1e-9
                        && o.status == OrderStatus::PartiallyFilled
                    {
                        o.status = OrderStatus::Filled;
                        o.updated_ms = now_ms;
                        completed_orders.push(o.clone());
                    }
                }
                if !completed_orders.is_empty() {
                    let pos_snapshot = {
                        Self::recompute_pair_state(pos_mut, now_ms);
                        pos_mut.updated_ms = now_ms;
                        pos_mut.clone()
                    };
                    for ord in &completed_orders {
                        self.risk.clear_order_pause_reasons(&ord.client_order_id);
                        self.persist_atomic_or_halt(&pos_snapshot, Some(ord), now_ms);
                    }
                    if pos_snapshot.state != PairState::ReconcileRequired {
                        self.risk.clear_pair_reconcile_pause(&pos_snapshot.pair_id);
                    }
                }
            }

            // Reload position after polling updates
            let mut pos = match self.positions.get(&key).cloned() {
                Some(p) if p.state != PairState::Flat || !p.is_confirmed_flat() => p,
                _ => continue,
            };

            // =========================================================================
            // STEP B (R3-04): Independent Maker cancel deadline & drift guard
            // =========================================================================
            if let Some(mk) = pos.active_maker_order.clone() {
                let elapsed = now_ms - mk.placed_ms;
                let price_drifted = state
                    .fresh_book(
                        mk.venue,
                        &pos.symbol,
                        now_ms,
                        self.cfg.transport.stale_book_ms,
                    )
                    .map(|b| {
                        let ref_px = match mk.side {
                            Side::Buy => b.best_bid().map(|x| x.0).unwrap_or(b.mid),
                            Side::Sell => b.best_ask().map(|x| x.0).unwrap_or(b.mid),
                        };
                        ((ref_px - mk.price).abs() / mk.price) * 10_000.0
                            >= self.cfg.strategy.maker_requote_bps
                    })
                    .unwrap_or(false);
                let ttl = self.cfg.strategy.maker_quote_timeout_ms;
                // Only renew an untouched scale-in at the exact BBO. Revalidate
                // both legs every tick, without advancing scanner persistence.
                let renew = elapsed >= ttl && elapsed < ttl.saturating_mul(3)
                    && mk.role == OrderRole::EntryMaker && mk.status == OrderStatus::Resting
                    && mk.cum_filled_qty == 0.0 && !mk.cancel_requested
                    && pos.long_qty > 0.0 && pos.short_qty > 0.0
                    && !Self::unhedged_is_hedgeable(&pos) && pos.pending_orders.is_empty()
                    && self.risk.new_opens_allowed()
                    && state.fresh_book(mk.venue, &pos.symbol, now_ms, self.cfg.transport.stale_book_ms)
                        .and_then(|b| match mk.side { Side::Buy => b.best_bid(), Side::Sell => b.best_ask() })
                        .is_some_and(|(px, _)| (px - mk.price).abs() < 1e-10)
                    && self.scanner.clone().scan(&self.cfg, state, &self.router.available_venues(), now_ms)
                        .iter().any(|opp| opp.pair_key() == key && opp.maker_venue == mk.venue
                            && opp.maker_side == mk.side && matches!(self.risk.check_scale_in(
                                &pos, opp, mk.qty * mk.price, &self.positions, state), RiskDecision::Allow));
                let entry_blocked_by_unreconciled = !mk.reduce_only
                    && (self.risk.is_venue_account_unreconciled(pos.long_venue)
                        || self.risk.is_venue_account_unreconciled(pos.short_venue));
                let entry_blocked_by_untrusted_valuation =
                    !mk.reduce_only && self.risk.has_untrusted_valuations();
                let long_book_ok = state
                    .fresh_book(
                        pos.long_venue,
                        &pos.symbol,
                        now_ms,
                        self.cfg.transport.stale_book_ms,
                    )
                    .is_some();
                let short_book_ok = state
                    .fresh_book(
                        pos.short_venue,
                        &pos.symbol,
                        now_ms,
                        self.cfg.transport.stale_book_ms,
                    )
                    .is_some();
                let entry_book_unhealthy = !mk.reduce_only && (!long_book_ok || !short_book_ok);
                if (self.risk.halted
                    || entry_blocked_by_unreconciled
                    || entry_blocked_by_untrusted_valuation
                    || entry_book_unhealthy
                    || mk.cancel_requested
                    || (elapsed >= ttl && !renew)
                    || price_drifted)
                    && !mk.exchange_order_id.is_empty()
                {
                    self.request_cancel_maker(&mut pos, Some(state), now_ms).await;
                }
            }

            // =========================================================================
            // STEP B2 (R4-05): Retry a stale-deferred hedge ONCE when fresh book returns,
            // and unwind any deferred CloseMaker opposite-leg delta once fresh book returns.
            // =========================================================================
            if let Some(mk) = pos.active_maker_order.clone() {
                if mk.role == OrderRole::CloseMaker {
                    let opp_venue = if mk.venue == pos.long_venue {
                        pos.short_venue
                    } else {
                        pos.long_venue
                    };
                    let opp_side = if opp_venue == pos.long_venue {
                        Side::Sell
                    } else {
                        Side::Buy
                    };
                    let opp_rem = if opp_venue == pos.long_venue {
                        pos.long_qty
                    } else {
                        pos.short_qty
                    };
                    let reserved: f64 = pos
                        .pending_orders
                        .iter()
                        .filter(|o| {
                            o.reduce_only && o.venue == opp_venue && o.status.is_open_or_ambiguous()
                        })
                        .map(|o| (o.qty - o.cum_filled_qty).max(0.0))
                        .sum();
                    let maker_rem = if mk.venue == pos.long_venue {
                        pos.long_qty
                    } else {
                        pos.short_qty
                    };
                    let to_close =
                        ((mk.cum_filled_qty - mk.hedged_qty).min(opp_rem - maker_rem) - reserved)
                            .max(0.0);
                    if to_close > 1e-9
                        && state
                            .fresh_book(
                                opp_venue,
                                &pos.symbol,
                                now_ms,
                                self.cfg.transport.stale_book_ms,
                            )
                            .is_some()
                    {
                        let opp_before = opp_rem;
                        let outcome = self
                            .close_leg_ioc(&mut pos, opp_venue, opp_side, to_close, state, now_ms)
                            .await;
                        let opp_after = if opp_venue == pos.long_venue {
                            pos.long_qty
                        } else {
                            pos.short_qty
                        };
                        let closed_delta = (opp_before - opp_after).max(0.0);
                        if closed_delta > 1e-12 {
                            if let Some(cur_mk) = pos.active_maker_order.as_mut() {
                                if cur_mk.client_order_id == mk.client_order_id {
                                    cur_mk.hedged_qty += closed_delta;
                                    cur_mk.updated_ms = now_ms;
                                }
                            }
                        }
                        if matches!(outcome, LegCloseOutcome::Ambiguous(_)) {
                            pos.state = PairState::ReconcileRequired;
                            self.risk.add_pause_reason(PauseReason::PairReconcileRequired(
                                pos.pair_id.clone(),
                            ));
                        } else {
                            Self::recompute_pair_state(&mut pos, now_ms);
                        }
                    }
                }
            }

            if self.stale_hedge_deferred.contains_key(&pos.pair_id)
                && Self::unhedged_is_hedgeable(&pos)
                && !Self::has_any_open_hedge_order(&pos)
            {
                let (h_venue, h_side, raw_need) = if pos.long_qty > pos.short_qty {
                    (pos.short_venue, Side::Sell, pos.long_qty - pos.short_qty)
                } else {
                    (pos.long_venue, Side::Buy, pos.short_qty - pos.long_qty)
                };
                let in_flight = Self::in_flight_hedge_qty(&pos, h_venue, h_side);
                let has_unknown = Self::has_unknown_hedge_order(&pos, h_venue, h_side);
                let need = (raw_need - in_flight).max(0.0);
                if need > 1e-9 && !has_unknown {
                    if self.risk.halted
                        || self.risk.stop_loss.is_tripped()
                        || self.risk.is_venue_account_unreconciled(h_venue)
                    {
                        if self.risk.is_venue_account_unreconciled(h_venue)
                            && !self.risk.halted
                            && !self.risk.stop_loss.is_tripped()
                        {
                            let rl_key = format!("unrec_deferred_hedge:{}:{h_venue}", pos.pair_id);
                            if self.should_emit_rate_limited(&rl_key, now_ms, EVENT_LOG_RATE_LIMIT_MS) {
                                let _ = self.ledger.record_risk_event(
                                    now_ms,
                                    "UNRECONCILED_VENUE_BLOCKED_HEDGE",
                                    &format!("pair={} venue={} sym={} deferred_hedge_blocked", pos.pair_id, h_venue, pos.symbol),
                                );
                            }
                        }
                        if pos
                            .active_maker_order
                            .as_ref()
                            .map(|m| !m.reduce_only)
                            .unwrap_or(false)
                        {
                            self.request_cancel_maker(&mut pos, Some(state), now_ms).await;
                        }
                        if (self.risk.halted || self.risk.stop_loss.is_tripped())
                            && pos.active_maker_order.is_none()
                        {
                            self.stale_hedge_deferred.remove(&pos.pair_id);
                            pos.state = PairState::Closing;
                            self.close_pair_legs(&mut pos, state, now_ms).await?;
                        }
                    } else if state
                        .fresh_book(h_venue, &pos.symbol, now_ms, self.cfg.transport.stale_book_ms)
                        .is_some()
                    {
                        self.stale_hedge_deferred.remove(&pos.pair_id);
                        let hedged = self
                            .execute_taker_leg(
                                &mut pos,
                                h_venue,
                                h_side,
                                need,
                                OrderRole::HedgeTaker,
                                state,
                                now_ms,
                            )
                            .await?;
                        if hedged > 1e-12 {
                            if let Some(ref mut mk) = pos.active_maker_order {
                                mk.hedged_qty += hedged;
                                mk.updated_ms = now_ms;
                            }
                        }
                    }
                }
            }

            // =========================================================================
            // STEP C (R3-04, R4-03): Independent unhedged risk timer
            // Runs REGARDLESS of `pos.state` (MakerResting, HedgingTaker, ReconcileRequired)!
            // Ignores sub-step rounding dust (< 1 step on the lagging leg) when both legs are open.
            // =========================================================================
            if Self::unhedged_is_hedgeable(&pos) {
                let since = *pos.unhedged_since_ms.get_or_insert(now_ms);
                let unhedged_elapsed = now_ms - since;
                if unhedged_elapsed >= self.cfg.strategy.unhedged_timeout_ms {
                    if Self::has_any_open_hedge_order(&pos) {
                        if self.unhedged_alerted_pairs.insert(pos.pair_id.clone()) {
                            error!(
                                pair_id = %pos.pair_id,
                                unhedged_qty = pos.unhedged_qty(),
                                elapsed_ms = unhedged_elapsed,
                                "unhedged timeout breached while hedge order is unresolved; alerting without blind re-hedge"
                            );
                            let _ = self.ledger.record_risk_event(
                                now_ms,
                                "UNHEDGED_TIMEOUT_WHILE_RECONCILING",
                                &format!(
                                    "pair={} unhedged_qty={} elapsed_ms={}",
                                    pos.pair_id,
                                    pos.unhedged_qty(),
                                    unhedged_elapsed
                                ),
                            );
                        }
                    } else {
                        // R4-03: No open hedge order -> cancel any remaining Maker quote FIRST, then flatten!
                        if pos.active_maker_order.is_some() {
                            self.request_cancel_maker(&mut pos, Some(state), now_ms).await;
                        }
                        if self.unhedged_alerted_pairs.insert(pos.pair_id.clone()) {
                            error!(
                                pair_id = %pos.pair_id,
                                unhedged_qty = pos.unhedged_qty(),
                                "R4-03: unhedged timeout breached with no open hedge; emergency flattening"
                            );
                            let _ = self.ledger.record_risk_event(
                                now_ms,
                                "UNHEDGED_EMERGENCY_FLATTEN",
                                &format!("pair={} unhedged_qty={}", pos.pair_id, pos.unhedged_qty()),
                            );
                            self.pair_cooldown_until_ms
                                .insert(pos.pair_key(), now_ms + 30_000);
                        }
                        if pos.active_maker_order.is_none() {
                            self.stale_hedge_deferred.remove(&pos.pair_id);
                            self.close_pair_legs(&mut pos, state, now_ms).await?;
                            if !pos.is_confirmed_flat() && pos.state != PairState::Closing {
                                pos.state = PairState::ReconcileRequired;
                                self.risk.add_pause_reason(PauseReason::PairReconcileRequired(
                                    pos.pair_id.clone(),
                                ));
                            }
                        }
                    }
                }
            } else {
                self.unhedged_alerted_pairs.remove(&pos.pair_id);
                self.stale_hedge_deferred.remove(&pos.pair_id);
                if pos.state == PairState::HedgingTaker {
                    Self::recompute_pair_state(&mut pos, now_ms);
                }
            }

            // =========================================================================
            // STEP D: State-specific lifecycle transitions
            // =========================================================================
            match pos.state {
                PairState::HedgingTaker if self.risk.halted && !Self::has_any_open_hedge_order(&pos) => {
                    self.close_pair_legs(&mut pos, state, now_ms).await?;
                }
                PairState::PairedActive => {
                    let long_q = state.is_book_quarantined(pos.long_venue, &pos.symbol);
                    let short_q = state.is_book_quarantined(pos.short_venue, &pos.symbol);
                    if long_q || short_q {
                        let q_key = format!("book_anomaly:{}", pos.pair_id);
                        if self.should_emit_rate_limited(&q_key, now_ms, EVENT_LOG_RATE_LIMIT_MS) {
                            let lr = state.quarantine_reason(pos.long_venue, &pos.symbol).unwrap_or("ok");
                            let sr = state.quarantine_reason(pos.short_venue, &pos.symbol).unwrap_or("ok");
                            warn!(
                                pair_id = %pos.pair_id,
                                symbol = %pos.symbol,
                                long_venue = %pos.long_venue,
                                short_venue = %pos.short_venue,
                                long_quarantine = lr,
                                short_quarantine = sr,
                                "isolated anomalous orderbook; suppressing false BASIS_JUMP until recovery"
                            );
                            let _ = self.ledger.record_risk_event(
                                now_ms,
                                "BOOK_ANOMALY_ISOLATED",
                                &format!(
                                    "pair={} sym={} long={}({}) short={}({})",
                                    pos.pair_id, pos.symbol, pos.long_venue, lr, pos.short_venue, sr
                                ),
                            );
                        }
                    } else if let Some((lb, sb)) = state.fresh_book_pair(
                        pos.long_venue,
                        pos.short_venue,
                        &pos.symbol,
                        now_ms,
                        self.cfg.transport.stale_book_ms,
                        self.cfg.transport.stale_book_ms.min(2_000),
                    ) {
                        if let Some(jump) = self.risk.check_basis_jump(&pos, lb.mid, sb.mid) {
                            let bj_key = format!("basis_jump:{}", pos.pair_id);
                            if self.should_emit_rate_limited(&bj_key, now_ms, EVENT_LOG_RATE_LIMIT_MS) {
                                let skew_ms = lb.recv_ms - sb.recv_ms;
                                warn!(
                                    pair_id = %pos.pair_id,
                                    symbol = %pos.symbol,
                                    long_venue = %pos.long_venue,
                                    short_venue = %pos.short_venue,
                                    long_mid = lb.mid,
                                    short_mid = sb.mid,
                                    long_spread_bps = lb.spread_bps,
                                    short_spread_bps = sb.spread_bps,
                                    long_seq = lb.seq,
                                    short_seq = sb.seq,
                                    skew_ms,
                                    jump_bps = format!("{jump:.1}"),
                                    "basis jump alert"
                                );
                                let _ = self.ledger.record_risk_event(
                                    now_ms,
                                    "BASIS_JUMP",
                                    &format!(
                                        "pair={} sym={} long={}({:.6},seq={},spd={:.1}bp) short={}({:.6},seq={},spd={:.1}bp) skew_ms={} jump_bps={jump:.1}",
                                        pos.pair_id, pos.symbol,
                                        pos.long_venue, lb.mid, lb.seq, lb.spread_bps,
                                        pos.short_venue, sb.mid, sb.seq, sb.spread_bps,
                                        skew_ms
                                    ),
                                );
                            }
                        }
                    }

                    let mut should_close = self.risk.halted;
                    let mut fast_adverse_close = false;
                    if !should_close {
                        if let (Some(lf), Some(sf)) = (
                            state.fundings.get(&(pos.long_venue, pos.symbol.clone())),
                            state.fundings.get(&(pos.short_venue, pos.symbol.clone())),
                        ) {
                            let cur_apr_pct = (sf.rate_1h_dec - lf.rate_1h_dec) * 8760.0 * 100.0;
                            if cur_apr_pct < self.cfg.strategy.fast_exit_apr_pct {
                                pos.low_carry_ticks += 1;
                                let fast_ticks = self
                                    .cfg
                                    .strategy
                                    .fast_exit_confirm_ticks
                                    .min(self.cfg.strategy.exit_confirm_ticks);
                                if pos.low_carry_ticks >= fast_ticks {
                                    info!(
                                        pair_id = %pos.pair_id,
                                        cur_apr_pct = format!("{cur_apr_pct:.1}%"),
                                        "carry flipped strongly adverse; fast-closing pair"
                                    );
                                    should_close = true;
                                    fast_adverse_close = true;
                                }
                            } else if cur_apr_pct < self.cfg.strategy.exit_min_apr_pct {
                                pos.low_carry_ticks += 1;
                                if pos.low_carry_ticks >= self.cfg.strategy.exit_confirm_ticks {
                                    info!(
                                        pair_id = %pos.pair_id,
                                        cur_apr_pct = format!("{cur_apr_pct:.1}%"),
                                        "carry collapsed; closing pair"
                                    );
                                    should_close = true;
                                }
                            } else {
                                pos.low_carry_ticks = 0;
                            }
                        }
                    }

                    if should_close {
                        pos.state = PairState::Closing;
                        let try_maker_exit = !self.risk.halted
                            && !fast_adverse_close
                            && self.cfg.strategy.execution_mode == ExecutionMode::MakerTaker
                            && self.cfg.strategy.maker_exit_enabled
                            && pos.long_qty > 1e-9
                            && pos.short_qty > 1e-9;
                        if !try_maker_exit || !self.start_maker_exit(&mut pos, state, now_ms).await? {
                            self.close_pair_legs(&mut pos, state, now_ms).await?;
                        }
                    }
                }
                PairState::Closing => {
                    if pos.active_maker_order.is_none()
                        && !pos
                            .pending_orders
                            .iter()
                            .any(|o| o.reduce_only && o.status.is_open_or_ambiguous())
                    {
                        self.close_pair_legs(&mut pos, state, now_ms).await?;
                    }
                }
                _ => {}
            }

            pos.updated_ms = now_ms;
            self.positions.insert(key, pos.clone());
            self.persist_atomic_or_halt(&pos, None, now_ms);
        }
        Ok(())
    }

    /// Attempts to start a passive Maker-Taker exit (`reduce_only = true` ALO on the lower-fee leg).
    /// Returns `Ok(true)` if the Maker exit order was placed/handled, or `Ok(false)` to fall back to
    /// concurrent dual-leg IOC `close_pair_legs`.
    async fn start_maker_exit(
        &mut self,
        pos: &mut PairPosition,
        state: &MarketState,
        now_ms: i64,
    ) -> Result<bool> {
        let Some(long_book) = state.fresh_book(
            pos.long_venue,
            &pos.symbol,
            now_ms,
            self.cfg.transport.stale_book_ms,
        ) else {
            return Ok(false);
        };
        let Some(short_book) = state.fresh_book(
            pos.short_venue,
            &pos.symbol,
            now_ms,
            self.cfg.transport.stale_book_ms,
        ) else {
            return Ok(false);
        };

        let long_growth = state
            .fundings
            .get(&(pos.long_venue, pos.symbol.clone()))
            .map(|f| f.growth_mode)
            .unwrap_or(false);
        let short_growth = state
            .fundings
            .get(&(pos.short_venue, pos.symbol.clone()))
            .map(|f| f.growth_mode)
            .unwrap_or(false);
        let (long_m_fee, long_t_fee) = self.cfg.fee_bps(pos.long_venue, pos.category, long_growth);
        let (short_m_fee, short_t_fee) =
            self.cfg.fee_bps(pos.short_venue, pos.category, short_growth);

        // Pick lower total exit fee: Maker Sell on long_venue + Taker Buy on short_venue vs vice versa
        let exit_long_maker_cost = long_m_fee + short_t_fee;
        let exit_short_maker_cost = short_m_fee + long_t_fee;
        let (m_venue, m_side, m_qty_raw, m_tick, m_step, m_raw_sym, m_mid_str, m_book) =
            if exit_long_maker_cost <= exit_short_maker_cost {
                (
                    pos.long_venue,
                    Side::Sell,
                    pos.long_qty,
                    pos.long_tick_size,
                    pos.long_step_size,
                    pos.long_raw_symbol.clone(),
                    pos.long_market_id.clone(),
                    long_book,
                )
            } else {
                (
                    pos.short_venue,
                    Side::Buy,
                    pos.short_qty,
                    pos.short_tick_size,
                    pos.short_step_size,
                    pos.short_raw_symbol.clone(),
                    pos.short_market_id.clone(),
                    short_book,
                )
            };

        let qty = quantize_floor(m_qty_raw, m_step);
        if qty <= 0.0 {
            return Ok(false);
        }
        let raw_px = match m_side {
            Side::Sell => m_book.best_ask().map(|a| a.0).unwrap_or(m_book.mid),
            Side::Buy => m_book.best_bid().map(|b| b.0).unwrap_or(m_book.mid),
        };
        let px = quantize_price(raw_px, m_tick, m_side);
        let cid = Self::new_client_order_id(&pos.pair_id, "cmk");
        let req = OrderRequest {
            client_order_id: cid.clone(),
            venue: m_venue,
            symbol: pos.symbol.clone(),
            raw_symbol: m_raw_sym,
            market_id: m_mid_str,
            side: m_side,
            order_type: OrderType::Alo,
            price: px,
            qty,
            reduce_only: true,
            tick_size: m_tick,
            step_size: m_step,
        };
        let mut tracked = TrackedOrder {
            client_order_id: req.client_order_id.clone(),
            exchange_order_id: String::new(),
            pair_id: pos.pair_id.clone(),
            venue: m_venue,
            symbol: req.symbol.clone(),
            raw_symbol: req.raw_symbol.clone(),
            market_id: req.market_id.clone(),
            side: m_side,
            order_type: OrderType::Alo,
            role: OrderRole::CloseMaker,
            price: px,
            qty,
            reduce_only: true,
            tick_size: m_tick,
            step_size: m_step,
            status: OrderStatus::Submitted,
            cum_filled_qty: 0.0,
            cum_filled_notional: 0.0,
            hedged_qty: 0.0,
            avg_fill_px: 0.0,
            cum_fee_usd: 0.0,
            fee_status: FeeStatus::Missing,
            cancel_requested: false,
            cancel_attempts: 0,
            last_cancel_ms: 0,
            next_cancel_ms: 0,
            cancel_verify_clean_count: 0,
            strategy_owned: true,
            placed_ms: now_ms,
            updated_ms: now_ms,
        };
        pos.active_maker_order = Some(tracked.clone());
        self.persist_atomic_or_halt(pos, Some(&tracked), now_ms);

        let ack = match self.router.place_order(&req, state).await {
            Ok(a) => a,
            Err(e) => {
                warn!(pair_id = %pos.pair_id, venue = %m_venue, error = %e, "maker exit RPC failed; entering ReconcileRequired");
                tracked.status = OrderStatus::Unknown;
                tracked.updated_ms = now_ms;
                pos.active_maker_order = Some(tracked.clone());
                pos.state = PairState::ReconcileRequired;
                self.risk.add_pause_reason(PauseReason::PendingOrderUnconfirmed(cid));
                self.risk.add_pause_reason(PauseReason::PairReconcileRequired(pos.pair_id.clone()));
                self.persist_atomic_or_halt(pos, Some(&tracked), now_ms);
                return Ok(true);
            }
        };
        self.record_order_or_halt(&req, &ack, now_ms);

        tracked.exchange_order_id = ack.exchange_order_id.clone();
        tracked.status = ack.status;
        tracked.cum_filled_qty = ack.filled_qty;
        tracked.cum_filled_notional = ack.filled_qty * ack.avg_fill_px;
        tracked.avg_fill_px = ack.avg_fill_px;
        tracked.cum_fee_usd = ack.fee_usd;
        tracked.fee_status = ack.fee_status;
        tracked.updated_ms = now_ms;
        let tracked_cid = tracked.client_order_id.clone();

        if ack.status == OrderStatus::Rejected || (ack.status == OrderStatus::Cancelled && ack.filled_qty <= 1e-12) {
            pos.active_maker_order = None;
            self.persist_atomic_or_halt(pos, Some(&tracked), now_ms);
            return Ok(false);
        }

        if ack.status.is_terminal() {
            pos.active_maker_order = None;
        } else {
            pos.active_maker_order = Some(tracked.clone());
        }

        if ack.filled_qty > 1e-12 {
            self.apply_close_fill(pos, m_venue, m_side, ack.filled_qty, ack.avg_fill_px, ack.fee_usd);
            let opp_venue = if m_venue == pos.long_venue {
                pos.short_venue
            } else {
                pos.long_venue
            };
            let opp_side = if opp_venue == pos.long_venue {
                Side::Sell
            } else {
                Side::Buy
            };
            let opp_rem = if opp_venue == pos.long_venue {
                pos.long_qty
            } else {
                pos.short_qty
            };
            let to_close = ack.filled_qty.min(opp_rem);
            if to_close > 1e-9 {
                let opp_before = opp_rem;
                let _ = self
                    .close_leg_ioc(pos, opp_venue, opp_side, to_close, state, now_ms)
                    .await;
                let opp_after = if opp_venue == pos.long_venue {
                    pos.long_qty
                } else {
                    pos.short_qty
                };
                let closed_delta = (opp_before - opp_after).max(0.0);
                if closed_delta > 1e-12 {
                    tracked.hedged_qty += closed_delta;
                    if let Some(cur_mk) = pos.active_maker_order.as_mut() {
                        if cur_mk.client_order_id == tracked_cid {
                            cur_mk.hedged_qty += closed_delta;
                            cur_mk.updated_ms = now_ms;
                        }
                    }
                }
            }
        }

        Self::recompute_pair_state(pos, now_ms);
        let persist_mk = if ack.status.is_terminal() {
            Some(tracked.clone())
        } else {
            pos.active_maker_order.clone()
        };
        self.persist_atomic_or_halt(pos, persist_mk.as_ref(), now_ms);
        Ok(true)
    }

    async fn close_pair_legs(
        &mut self,
        pos: &mut PairPosition,
        state: &MarketState,
        now_ms: i64,
    ) -> Result<()> {
        // The L3 guard may run on every tick and from both venues.
        // Never issue another full close while an earlier order can still execute.
        if pos.active_maker_order.is_some()
            || pos.pending_orders.iter().any(|o| o.status.is_open_or_ambiguous())
        {
            Self::recompute_pair_state(pos, now_ms);
            return Ok(());
        }
        let mut had_ambiguous = false;
        let mut had_incomplete = false;

        // Phase 1: Prepare & atomically persist BOTH close orders BEFORE dispatching either RPC.
        let long_prep = if pos.long_qty > 1e-9 {
            let qty = pos.long_qty;
            match self.prepare_close_leg_ioc(pos, pos.long_venue, Side::Sell, qty, state, now_ms) {
                Ok(p) => Some(p),
                Err(reason) => {
                    had_incomplete = true;
                    warn!(pair_id = %pos.pair_id, venue = %pos.long_venue, %reason, remaining = pos.long_qty, "long leg close incomplete");
                    let _ = self.ledger.record_risk_event(
                        now_ms,
                        "CLOSE_LEG_INCOMPLETE",
                        &format!("pair={} venue={} rem={} reason={}", pos.pair_id, pos.long_venue, pos.long_qty, reason),
                    );
                    None
                }
            }
        } else {
            None
        };

        let short_prep = if pos.short_qty > 1e-9 {
            let qty = pos.short_qty;
            match self.prepare_close_leg_ioc(pos, pos.short_venue, Side::Buy, qty, state, now_ms) {
                Ok(p) => Some(p),
                Err(reason) => {
                    had_incomplete = true;
                    warn!(pair_id = %pos.pair_id, venue = %pos.short_venue, %reason, remaining = pos.short_qty, "short leg close incomplete");
                    let _ = self.ledger.record_risk_event(
                        now_ms,
                        "CLOSE_LEG_INCOMPLETE",
                        &format!("pair={} venue={} rem={} reason={}", pos.pair_id, pos.short_venue, pos.short_qty, reason),
                    );
                    None
                }
            }
        } else {
            None
        };

        // Phase 2: Dispatch BOTH legs CONCURRENTLY via `tokio::join!` to eliminate inter-leg drift.
        let (long_res, short_res) = match (&long_prep, &short_prep) {
            (Some(lp), Some(sp)) => {
                let (lr, sr) = tokio::join!(
                    self.router.place_order(&lp.req, state),
                    self.router.place_order(&sp.req, state),
                );
                (Some(lr), Some(sr))
            }
            (Some(lp), None) => (Some(self.router.place_order(&lp.req, state).await), None),
            (None, Some(sp)) => (None, Some(self.router.place_order(&sp.req, state).await)),
            (None, None) => (None, None),
        };

        // Phase 3: Finalize outcomes for each dispatched leg.
        if let (Some(lp), Some(lr)) = (long_prep, long_res) {
            match self.finalize_close_leg_ioc(pos, lp, lr, now_ms) {
                LegCloseOutcome::FullyClosed => {}
                LegCloseOutcome::Incomplete(reason) => {
                    had_incomplete = true;
                    warn!(pair_id = %pos.pair_id, venue = %pos.long_venue, %reason, remaining = pos.long_qty, "long leg close incomplete");
                    let _ = self.ledger.record_risk_event(
                        now_ms,
                        "CLOSE_LEG_INCOMPLETE",
                        &format!("pair={} venue={} rem={} reason={}", pos.pair_id, pos.long_venue, pos.long_qty, reason),
                    );
                }
                LegCloseOutcome::Ambiguous(reason) => {
                    had_ambiguous = true;
                    error!(pair_id = %pos.pair_id, venue = %pos.long_venue, %reason, "long leg close ambiguous; entering ReconcileRequired");
                    let _ = self.ledger.record_risk_event(
                        now_ms,
                        "CLOSE_LEG_AMBIGUOUS",
                        &format!("pair={} venue={} reason={}", pos.pair_id, pos.long_venue, reason),
                    );
                }
            }
        }

        if let (Some(sp), Some(sr)) = (short_prep, short_res) {
            match self.finalize_close_leg_ioc(pos, sp, sr, now_ms) {
                LegCloseOutcome::FullyClosed => {}
                LegCloseOutcome::Incomplete(reason) => {
                    had_incomplete = true;
                    warn!(pair_id = %pos.pair_id, venue = %pos.short_venue, %reason, remaining = pos.short_qty, "short leg close incomplete");
                    let _ = self.ledger.record_risk_event(
                        now_ms,
                        "CLOSE_LEG_INCOMPLETE",
                        &format!("pair={} venue={} rem={} reason={}", pos.pair_id, pos.short_venue, pos.short_qty, reason),
                    );
                }
                LegCloseOutcome::Ambiguous(reason) => {
                    had_ambiguous = true;
                    error!(pair_id = %pos.pair_id, venue = %pos.short_venue, %reason, "short leg close ambiguous; entering ReconcileRequired");
                    let _ = self.ledger.record_risk_event(
                        now_ms,
                        "CLOSE_LEG_AMBIGUOUS",
                        &format!("pair={} venue={} reason={}", pos.pair_id, pos.short_venue, reason),
                    );
                }
            }
        }

        if had_ambiguous {
            pos.state = PairState::ReconcileRequired;
            self.risk
                .add_pause_reason(PauseReason::PairReconcileRequired(pos.pair_id.clone()));
        } else if pos.is_confirmed_flat() {
            pos.state = PairState::Flat;
            self.risk.clear_pair_reconcile_pause(&pos.pair_id);
        } else if had_incomplete || pos.long_qty > 1e-9 || pos.short_qty > 1e-9 {
            pos.state = PairState::Closing;
        }
        Ok(())
    }

    fn prepare_close_leg_ioc(
        &mut self,
        pos: &mut PairPosition,
        venue: Venue,
        side: Side,
        qty: f64,
        state: &MarketState,
        now_ms: i64,
    ) -> std::result::Result<PreparedCloseLeg, String> {
        let close_max_age_ms = self.cfg.transport.stale_funding_ms.max(60_000);
        let ref_px = if let Some(book) = state.fresh_book(
            venue,
            &pos.symbol,
            now_ms,
            self.cfg.transport.stale_book_ms,
        ) {
            match side {
                Side::Buy => book.best_ask().map(|a| a.0).unwrap_or(book.mid),
                Side::Sell => book.best_bid().map(|b| b.0).unwrap_or(book.mid),
            }
        } else if let Some(book) = state.fresh_book(venue, &pos.symbol, now_ms, close_max_age_ms) {
            match side {
                Side::Buy => book.best_ask().map(|a| a.0).unwrap_or(book.mid),
                Side::Sell => book.best_bid().map(|b| b.0).unwrap_or(book.mid),
            }
        } else if let Some(fund) = state
            .fresh_funding(venue, &pos.symbol, now_ms, close_max_age_ms)
            .filter(|f| f.mark_px > 0.0)
        {
            fund.mark_px
        } else {
            return Err("missing_or_stale_orderbook".into());
        };
        let (tick, step, raw_sym, mid_str) = if venue == pos.long_venue {
            (
                pos.long_tick_size,
                pos.long_step_size,
                pos.long_raw_symbol.clone(),
                pos.long_market_id.clone(),
            )
        } else {
            (
                pos.short_tick_size,
                pos.short_step_size,
                pos.short_raw_symbol.clone(),
                pos.short_market_id.clone(),
            )
        };
        let slip = self.cfg.strategy.taker_max_slippage_bps / 10_000.0;
        let raw_px = match side {
            Side::Buy => ref_px * (1.0 + slip),
            Side::Sell => ref_px * (1.0 - slip),
        };
        let px = quantize_price(raw_px, tick, side);
        let mut q = quantize_floor(qty, step);
        if q <= 0.0 {
            if step > 0.0 && qty > 1e-9 {
                warn!(
                    pair_id = %pos.pair_id,
                    venue = %venue,
                    symbol = %pos.symbol,
                    residual_qty = qty,
                    step_size = step,
                    "close_leg_ioc: residual qty below step_size; submitting 1-step reduce_only close"
                );
                q = step;
            } else {
                return Err("qty_below_step_size".into());
            }
        }

        let cid = Self::new_client_order_id(&pos.pair_id, "cls");
        let req = OrderRequest {
            client_order_id: cid.clone(),
            venue,
            symbol: pos.symbol.clone(),
            raw_symbol: raw_sym,
            market_id: mid_str,
            side,
            order_type: OrderType::Ioc,
            price: px,
            qty: q,
            reduce_only: true,
            tick_size: tick,
            step_size: step,
        };

        let tracked = TrackedOrder {
            client_order_id: req.client_order_id.clone(),
            exchange_order_id: String::new(),
            pair_id: pos.pair_id.clone(),
            venue,
            symbol: req.symbol.clone(),
            raw_symbol: req.raw_symbol.clone(),
            market_id: req.market_id.clone(),
            side,
            order_type: req.order_type,
            role: OrderRole::CloseLeg,
            price: req.price,
            qty: req.qty,
            reduce_only: true,
            tick_size: req.tick_size,
            step_size: req.step_size,
            status: OrderStatus::Submitted,
            cum_filled_qty: 0.0,
            cum_filled_notional: 0.0,
            hedged_qty: 0.0,
            avg_fill_px: 0.0,
            cum_fee_usd: 0.0,
            fee_status: FeeStatus::Missing,
            cancel_requested: false,
            cancel_attempts: 0,
            last_cancel_ms: 0,
            next_cancel_ms: 0,
            cancel_verify_clean_count: 0,
            strategy_owned: true,
            placed_ms: now_ms,
            updated_ms: now_ms,
        };
        pos.pending_orders.push(tracked.clone());
        self.persist_atomic_or_halt(pos, Some(&tracked), now_ms);
        Ok(PreparedCloseLeg {
            req,
            tracked,
            orig_qty: qty,
        })
    }

    fn finalize_close_leg_ioc(
        &mut self,
        pos: &mut PairPosition,
        prep: PreparedCloseLeg,
        rpc_res: Result<crate::types::OrderAck>,
        now_ms: i64,
    ) -> LegCloseOutcome {
        let PreparedCloseLeg {
            req,
            mut tracked,
            orig_qty,
        } = prep;
        let cid = req.client_order_id.clone();
        let venue = req.venue;
        let side = req.side;
        let q = req.qty;

        let ack = match rpc_res {
            Ok(a) => a,
            Err(e) => {
                tracked.status = OrderStatus::Unknown;
                tracked.updated_ms = now_ms;
                if let Some(slot) = pos.pending_orders.iter_mut().find(|o| o.client_order_id == cid)
                {
                    *slot = tracked.clone();
                }
                self.risk
                    .add_pause_reason(PauseReason::PendingOrderUnconfirmed(cid));
                self.persist_atomic_or_halt(pos, Some(&tracked), now_ms);
                return LegCloseOutcome::Ambiguous(format!("close_rpc_err: {e}"));
            }
        };
        self.record_order_or_halt(&req, &ack, now_ms);

        tracked.exchange_order_id = ack.exchange_order_id.clone();
        tracked.status = ack.status;
        tracked.cum_filled_qty = ack.filled_qty;
        tracked.cum_filled_notional = ack.filled_qty * ack.avg_fill_px;
        tracked.avg_fill_px = ack.avg_fill_px;
        tracked.cum_fee_usd = ack.fee_usd;
        tracked.fee_status = ack.fee_status;
        tracked.updated_ms = now_ms;

        if ack.filled_qty > 0.0 {
            self.apply_close_fill(pos, venue, side, ack.filled_qty, ack.avg_fill_px, ack.fee_usd);
        }

        if ack.status.is_terminal() {
            pos.pending_orders.retain(|o| o.client_order_id != cid);
            self.risk.clear_order_pause_reasons(&cid);
        } else if let Some(slot) = pos.pending_orders.iter_mut().find(|o| o.client_order_id == cid) {
            *slot = tracked.clone();
        }
        self.persist_atomic_or_halt(pos, Some(&tracked), now_ms);

        let target_close = orig_qty.min(q);
        match ack.status {
            OrderStatus::Filled if ack.filled_qty >= target_close - 1e-9 => {
                LegCloseOutcome::FullyClosed
            }
            OrderStatus::Unknown | OrderStatus::Submitted => {
                self.risk
                    .add_pause_reason(PauseReason::PendingOrderUnconfirmed(cid));
                LegCloseOutcome::Ambiguous(format!("status={:?}", ack.status))
            }
            other => LegCloseOutcome::Incomplete(format!(
                "status={other:?} filled={} requested={q}",
                ack.filled_qty
            )),
        }
    }

    async fn close_leg_ioc(
        &mut self,
        pos: &mut PairPosition,
        venue: Venue,
        side: Side,
        qty: f64,
        state: &MarketState,
        now_ms: i64,
    ) -> LegCloseOutcome {
        let prep = match self.prepare_close_leg_ioc(pos, venue, side, qty, state, now_ms) {
            Ok(p) => p,
            Err(reason) => return LegCloseOutcome::Incomplete(reason),
        };
        let res = self.router.place_order(&prep.req, state).await;
        self.finalize_close_leg_ioc(pos, prep, res, now_ms)
    }

    fn apply_entry_fill(
        &mut self,
        pos: &mut PairPosition,
        venue: Venue,
        side: Side,
        qty: f64,
        px: f64,
        fee_usd: f64,
        now_ms: i64,
    ) {
        pos.realized_fees_usd += fee_usd;
        self.realized_pnl_usd -= fee_usd;
        pos.updated_ms = now_ms;
        if venue == pos.long_venue && side == Side::Buy {
            let new_qty = pos.long_qty + qty;
            if new_qty > 0.0 {
                pos.long_entry_px = (pos.long_entry_px * pos.long_qty + px * qty) / new_qty;
            }
            pos.long_qty = new_qty;
        } else if venue == pos.short_venue && side == Side::Sell {
            let new_qty = pos.short_qty + qty;
            if new_qty > 0.0 {
                pos.short_entry_px = (pos.short_entry_px * pos.short_qty + px * qty) / new_qty;
            }
            pos.short_qty = new_qty;
        }
        if pos.long_entry_px > 0.0 && pos.short_entry_px > 0.0 {
            pos.entry_basis_bps = (pos.short_entry_px / pos.long_entry_px - 1.0) * 10_000.0;
        }
    }

    fn apply_close_fill(
        &mut self,
        pos: &mut PairPosition,
        venue: Venue,
        side: Side,
        filled_qty: f64,
        avg_fill_px: f64,
        fee_usd: f64,
    ) {
        pos.realized_fees_usd += fee_usd;
        self.realized_pnl_usd -= fee_usd;
        if venue == pos.long_venue && side == Side::Sell {
            let pnl = (avg_fill_px - pos.long_entry_px) * filled_qty.min(pos.long_qty);
            self.realized_pnl_usd += pnl;
            pos.long_qty = Self::clamp_fp_dust((pos.long_qty - filled_qty).max(0.0), pos.long_step_size);
        } else if venue == pos.short_venue && side == Side::Buy {
            let pnl = (pos.short_entry_px - avg_fill_px) * filled_qty.min(pos.short_qty);
            self.realized_pnl_usd += pnl;
            pos.short_qty = Self::clamp_fp_dust((pos.short_qty - filled_qty).max(0.0), pos.short_step_size);
        }
    }

    pub fn compute_equity_breakdown(&self, state: &MarketState, now_ms: i64) -> EquityBreakdown {
        let mut total_unrealized = 0.0;
        let mut fully_valued_unrealized = 0.0;
        let mut untrusted = HashSet::new();
        let max_book_age = self.cfg.transport.stale_book_ms;
        let max_funding_age = self.cfg.transport.stale_funding_ms.max(60_000);
        for p in self.positions.values().filter(|p| p.state != PairState::Flat) {
            let mut pair_unrealized = 0.0;
            let mut pair_fully_valued = true;
            if p.long_qty > 1e-9 {
                if let Some(lm) = state.clean_mtm_price_at(
                    p.long_venue,
                    &p.symbol,
                    now_ms,
                    max_book_age,
                    max_funding_age,
                ) {
                    let u = (lm - p.long_entry_px) * p.long_qty;
                    total_unrealized += u;
                    pair_unrealized += u;
                } else {
                    untrusted.insert((p.long_venue, p.symbol.clone()));
                    pair_fully_valued = false;
                }
            }
            if p.short_qty > 1e-9 {
                if let Some(sm) = state.clean_mtm_price_at(
                    p.short_venue,
                    &p.symbol,
                    now_ms,
                    max_book_age,
                    max_funding_age,
                ) {
                    let u = (p.short_entry_px - sm) * p.short_qty;
                    total_unrealized += u;
                    pair_unrealized += u;
                } else {
                    untrusted.insert((p.short_venue, p.symbol.clone()));
                    pair_fully_valued = false;
                }
            }
            if pair_fully_valued {
                fully_valued_unrealized += pair_unrealized;
            }
        }
        let confirmed_realized = self.cfg.risk.total_capital_usd + self.realized_pnl_usd;
        EquityBreakdown {
            full_equity_usd: confirmed_realized + total_unrealized,
            confirmed_realized_equity_usd: confirmed_realized,
            fully_valued_pairs_equity_usd: confirmed_realized + fully_valued_unrealized,
            untrusted_legs: untrusted,
        }
    }

    #[allow(dead_code)]
    pub fn compute_equity_usd_checked(
        &self,
        state: &MarketState,
        now_ms: i64,
    ) -> (f64, HashSet<(Venue, String)>) {
        let eq = self.compute_equity_breakdown(state, now_ms);
        (eq.full_equity_usd, eq.untrusted_legs)
    }

    pub fn compute_equity_usd(&self, state: &MarketState) -> f64 {
        let mut unrealized = 0.0;
        for p in self.positions.values().filter(|p| p.state != PairState::Flat) {
            if let Some(lm) = state.clean_mtm_price(p.long_venue, &p.symbol) {
                unrealized += (lm - p.long_entry_px) * p.long_qty;
            }
            if let Some(sm) = state.clean_mtm_price(p.short_venue, &p.symbol) {
                unrealized += (p.short_entry_px - sm) * p.short_qty;
            }
        }
        self.cfg.risk.total_capital_usd + self.realized_pnl_usd + unrealized
    }
}

struct PreparedCloseLeg {
    req: OrderRequest,
    tracked: TrackedOrder,
    orig_qty: f64,
}

enum LegCloseOutcome {
    FullyClosed,
    Incomplete(String),
    Ambiguous(String),
}
