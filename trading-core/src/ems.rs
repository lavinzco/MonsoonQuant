//! Execution Management System (EMS).
//!
//! Hardened against all P0/P1 review findings:
//! - Hard reconcile locks (`AccountPositionMismatch`, `Overfill`, `OrderIdMismatch`, etc.)
//!   STRICTLY block automated non-reduce hedging (never double-hedges!).
//! - Exit-epoch late fills NEVER re-open opposite legs; disposed strictly via `reduce_only`.
//! - Pair-dependency risk cancel sweeps cancel resting entry quotes when EITHER leg disconnects.
//! - DualTaker respects Leg-1 `maker_limit_px` and Leg-2 `taker_limit_px` accurately.
//! - `ReduceLeg` executes targeted single-leg `reduce_only` reduction without collapsing whole pair.
//! - `maker_exit_enabled` wires passive ALO `CloseMaker` -> opposite IOC `CloseTaker` when non-urgent.
//! - Every confirmed execution fill & delayed fee upgrade is emitted into `pending_ledger_fills`
//!   for immediate unified Ledger ingestion.

use crate::fixed::{Bps, Price, Qty, SignedQty, Usd};
use crate::market::MarketState;
use crate::model::{
    is_canonical_id, validate_order_status_qty, validate_snapshot_observation, AccountKey,
    AccountSnapshot, CancelOrderReceipt, CancelOrderRequest, CoreError, FeeStatus, FillRecord,
    GatewayError, OrderQueryReceipt, OrderQueryRequest, OrderReport, OrderRole, OrderStatus,
    OrderType, PairExecutionMode, PlaceOrderRequest, ProtectiveReduceProof, Side, StrategyIntent,
    TimestampPrecision, TrackedOrder, Venue, VenueCapabilityTable, VenueGateway,
    DEFAULT_ACCOUNT_ENV, DEFAULT_ACCOUNT_ID,
};
use crate::oms::{OmsReportResult, PairPosition, PairState, SingleWriterOms};
use crate::storage::PersistedIntent;
use rustc_hash::FxHashMap;
use std::sync::Arc;

#[derive(Debug, Clone)]
pub struct EmsConfig {
    pub cancel_backoff_base_ms: i64,
    pub cancel_backoff_max_ms: i64,
    pub not_found_clean_rounds_required: u8,
    pub taker_max_slippage_bps: Bps,
    pub maker_quote_timeout_ms: i64,
    pub unhedged_timeout_ms: i64,
    /// Periodic summary interval (ms) for deduplicated `UNHEDGED_TIMEOUT_WHILE_RECONCILING` alerts.
    pub unhedged_reconcile_summary_interval_ms: i64,
    pub maker_exit_enabled: bool,
    pub hourly_settlement: [bool; 6],
    pub max_unhedged_usd: Usd,
    /// Config-driven per-venue account execution capabilities (e.g. Lighter 300ms passive maker restriction).
    pub venue_capabilities: VenueCapabilityTable,
}

impl Default for EmsConfig {
    fn default() -> Self {
        Self {
            cancel_backoff_base_ms: 500,
            cancel_backoff_max_ms: 16_000,
            not_found_clean_rounds_required: 2,
            taker_max_slippage_bps: Bps::from_int(20),
            maker_quote_timeout_ms: 8_000,
            unhedged_timeout_ms: 5_000,
            unhedged_reconcile_summary_interval_ms: 60_000,
            maker_exit_enabled: true,
            hourly_settlement: [false; 6],
            max_unhedged_usd: Usd::from_dollars(500),
            venue_capabilities: VenueCapabilityTable::default(),
        }
    }
}

/// Maximum freshness window (ms) for query_order and protective-reduce evidence (matches `cutover.rs`).
pub const MAX_ORDER_EVIDENCE_AGE_MS: i64 = 30_000;

/// Externally verified read-only independent account snapshot and coupling declaration injected
/// into `TradingEngine` / `Ems` to authorize constructing a `ProtectiveReduceProof` when a
/// risk-reducing order encounters a global uncertain-write fence lock.
///
/// Never used for risk-increasing orders and never relaxes standard `place_order`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtectiveReduceContext {
    pub independent_snapshot: AccountSnapshot,
    pub coupled_legs: Vec<(Venue, String)>,
    pub max_snapshot_age_ms: i64,
    pub reason: String,
}

#[derive(Debug, Clone)]
struct UnhedgedReconcileAlertState {
    pair_id: String,
    first_ts_ms: i64,
    last_emit_ts_ms: i64,
    repeat_count: u64,
    last_imbalance: Qty,
    last_reason: String,
}

/// Execution Management System coordinating gateways with single-writer OMS.
pub struct Ems {
    pub(crate) wall_clock: Option<Arc<dyn Fn() -> i64 + Send + Sync>>,
    pub held_symbols: std::collections::HashSet<String>,
    pub live_execution: bool,
    pub inventory_recovered_ms: Option<i64>,
    pub(crate) defer_hedges: bool,
    pub(crate) entry_risk: crate::risk::RiskManager,
    pub(crate) default_environment: String,
    pub(crate) current_run_id: String,
    pub cfg: EmsConfig,
    gateways: FxHashMap<Venue, Arc<dyn VenueGateway>>,
    account_gateways: FxHashMap<AccountKey, Arc<dyn VenueGateway>>,
    protective_reduce_contexts: FxHashMap<Venue, ProtectiveReduceContext>,
    venue_place_backoff_until_ms: FxHashMap<Venue, i64>,
    /// Shorter rate-limit backoff ceiling for protective orders (reduce-only exits & hedges) so a
    /// long venue `Retry-After` (up to 1h) never leaves a pair stranded naked on one leg.
    venue_reduce_backoff_until_ms: FxHashMap<Venue, i64>,
    pair_reject_backoff_until_ms: FxHashMap<(String, Venue), i64>,
    /// Execution fills & fee upgrades synthesized from confirmed order reports for immediate Ledger sync.
    pending_ledger_fills: Vec<FillRecord>,
    /// Trade-reconciled execution fill replacements `(account_key, client_order_id, exact_fills)` for Ledger FIFO repair.
    pending_ledger_replacements: Vec<(AccountKey, String, Vec<FillRecord>)>,
    /// Prevents accumulating two `not_found` clean rounds on the same order within the same timestamp.
    last_not_found_verify_ms: FxHashMap<String, i64>,
    /// Deduplication & periodic summary state for `UNHEDGED_TIMEOUT_WHILE_RECONCILING` keyed by pair generation.
    unhedged_reconcile_alerts: FxHashMap<String, UnhedgedReconcileAlertState>,
    /// Gateway/exchange order rejections queued for per-instance strategy callback delivery.
    pending_order_rejections: Vec<crate::strategies::StrategyRejection>,
}

impl Ems {
    pub fn new(cfg: EmsConfig) -> Self {
        Self {
            held_symbols: Default::default(),
            live_execution: false,
            inventory_recovered_ms: None,
            entry_risk: crate::risk::RiskManager::new(
                crate::risk::RiskConfig {
                    max_unhedged_usd: cfg.max_unhedged_usd,
                    venue_capabilities: cfg.venue_capabilities,
                    ..Default::default()
                },
                None,
            ),
            cfg,
            wall_clock: None,
            defer_hedges: false,
            default_environment: DEFAULT_ACCOUNT_ENV.to_string(),
            current_run_id: String::new(),
            gateways: FxHashMap::default(),
            account_gateways: FxHashMap::default(),
            protective_reduce_contexts: FxHashMap::default(),
            venue_place_backoff_until_ms: FxHashMap::default(),
            venue_reduce_backoff_until_ms: FxHashMap::default(),
            pair_reject_backoff_until_ms: FxHashMap::default(),
            pending_ledger_fills: Vec::with_capacity(16),
            pending_ledger_replacements: Vec::new(),
            last_not_found_verify_ms: FxHashMap::default(),
            unhedged_reconcile_alerts: FxHashMap::default(),
            pending_order_rejections: Vec::new(),
        }
    }

    pub fn drain_order_rejections(&mut self) -> Vec<crate::strategies::StrategyRejection> {
        std::mem::take(&mut self.pending_order_rejections)
    }

    /// Inject an externally verified independent read-only snapshot & coupling context for
    /// protective risk reduction on `ctx.independent_snapshot.venue`.
    pub fn set_protective_reduce_context(&mut self, ctx: ProtectiveReduceContext) {
        self.protective_reduce_contexts
            .insert(ctx.independent_snapshot.venue, ctx);
    }

    /// Clear any injected protective-reduce context for `venue` (fail-closed default).
    pub fn clear_protective_reduce_context(&mut self, venue: Venue) {
        self.protective_reduce_contexts.remove(&venue);
    }

    /// Clear all injected protective-reduce contexts.
    pub fn clear_all_protective_reduce_contexts(&mut self) {
        self.protective_reduce_contexts.clear();
    }

    // Bulk open orders can retain their creation time, slightly before the POST
    // acknowledgement. A duplicate is never new evidence for fills or cancels.
    fn duplicate_bulk_quote(o: &TrackedOrder, r: &OrderReport, now: i64) -> bool {
        o.venue == Venue::Bulk && r.venue == o.venue && o.order_type == OrderType::Alo
            && o.status == OrderStatus::Resting && r.status == o.status
            && o.client_order_id == r.client_order_id && is_canonical_id(&r.client_order_id)
            && o.exchange_order_id == r.exchange_order_id
            && r.exchange_order_id.as_deref().is_some_and(|id| is_canonical_id(id) && !id.starts_with("cid:"))
            && !o.cancel_requested && o.last_cancel_attempt_ms == 0 && o.cancel_attempts == 0
            && o.cum_filled_qty.is_zero() && r.cum_filled_qty.is_zero()
            && r.avg_fill_px == Price::ZERO && r.fee_status == o.fee_status && r.reason.is_none()
            && r.ts_ms > 0 && r.ts_ms >= o.created_ms && o.last_report_ts_ms <= now
            && (1..=25).contains(&o.last_report_ts_ms.saturating_sub(r.ts_ms))
            && now.saturating_sub(r.ts_ms) <= MAX_ORDER_EVIDENCE_AGE_MS
    }

    /// Validate identity, freshness, and temporal monotonicity of a `query_order` report.
    fn validate_query_report(
        ord: &TrackedOrder,
        report: &OrderReport,
        now_ms: i64,
    ) -> Result<(), String> {
        if report.venue != ord.venue {
            return Err(format!(
                "query_venue_mismatch:ord={}:report={}",
                ord.venue, report.venue
            ));
        }
        if !is_canonical_id(&report.client_order_id)
            || report.client_order_id != ord.client_order_id
        {
            return Err(format!(
                "query_cid_mismatch:ord={}:report={:?}",
                ord.client_order_id, report.client_order_id
            ));
        }
        if let Some(ref oid) = report.exchange_order_id {
            if !is_canonical_id(oid) {
                return Err(format!("query_non_canonical_oid:{oid:?}"));
            }
        }
        if let Some(ref ord_oid) = ord.exchange_order_id {
            if !ord_oid.trim().is_empty()
                && !ord_oid.starts_with("cid:")
                && report.exchange_order_id.as_deref() != Some(ord_oid.as_str())
            {
                return Err(format!(
                    "query_oid_mismatch:ord={ord_oid}:report={:?}",
                    report.exchange_order_id
                ));
            }
        }
        if report.ts_ms <= 0 {
            return Err(format!("query_invalid_ts:ts_ms={}", report.ts_ms));
        }
        if report.ts_ms > now_ms {
            return Err(format!(
                "query_future_ts:ts_ms={}:now_ms={now_ms}",
                report.ts_ms
            ));
        }
        if now_ms.saturating_sub(report.ts_ms) > MAX_ORDER_EVIDENCE_AGE_MS {
            return Err(format!(
                "query_stale_ts:ts_ms={}:now_ms={now_ms}:max_age_ms={MAX_ORDER_EVIDENCE_AGE_MS}",
                report.ts_ms
            ));
        }
        let same_second_coarse_verified = report.venue == Venue::Lighter
            && report.ts_precision == TimestampPrecision::Seconds
            && report.ts_ms > 0
            && report.ts_ms % 1_000 == 0
            && report.status != OrderStatus::Unknown
            && report
                .exchange_order_id
                .as_deref()
                .is_some_and(|oid| is_canonical_id(oid) && !oid.starts_with("cid:"));
        if report.ts_ms < ord.created_ms {
            let same_second_truncation = same_second_coarse_verified
                && report.ts_ms.div_euclid(1_000) == ord.created_ms.div_euclid(1_000);
            if !same_second_truncation {
                return Err(format!(
                    "query_predates_order_creation:ts_ms={}:created_ms={}",
                    report.ts_ms, ord.created_ms
                ));
            }
        }
        if ord.last_cancel_attempt_ms > 0 && report.ts_ms < ord.last_cancel_attempt_ms {
            return Err(format!(
                "query_predates_cancel_attempt:ts_ms={}:last_cancel_attempt_ms={}",
                report.ts_ms, ord.last_cancel_attempt_ms
            ));
        }
        if ord.last_report_ts_ms > 0 && report.ts_ms < ord.last_report_ts_ms {
            let same_second_progress = same_second_coarse_verified
                && report.ts_ms.div_euclid(1_000) == ord.last_report_ts_ms.div_euclid(1_000)
                && (ord.is_receiptless()
                    || report.cum_filled_qty > ord.cum_filled_qty
                    || (report.status.is_terminal() && !ord.status.is_terminal()));
            if !same_second_progress {
                return Err(format!(
                    "query_ts_regression:ts_ms={}:last_report_ts_ms={}",
                    report.ts_ms, ord.last_report_ts_ms
                ));
            }
        }
        Ok(())
    }

    /// Strictly construct a `ProtectiveReduceProof` from an explicit `ProtectiveReduceContext`,
    /// OMS active orders/pair coupling, and gateway capabilities. Fails closed with an explicit
    /// `PROTECTIVE_REDUCE_MANUAL_INTERVENTION_REQUIRED` / `PROTECTIVE_REDUCE_REJECTED` error on
    /// any missing, stale, mismatched, non-native, or over-sized evidence.
    fn build_protective_reduce_proof_from_context(
        oms: &SingleWriterOms,
        gw: &Arc<dyn VenueGateway>,
        req: &PlaceOrderRequest,
        ctx: &ProtectiveReduceContext,
        now_ms: i64,
    ) -> Result<ProtectiveReduceProof, String> {
        if !req.reduce_only || !req.role.requires_reduce_only() || !req.qty.is_positive() {
            return Err(
                "PROTECTIVE_REDUCE_REJECTED: request must be positive risk-reducing reduce_only"
                    .into(),
            );
        }
        if !gw.supports_native_reduce_only() {
            return Err(
                "PROTECTIVE_REDUCE_MANUAL_INTERVENTION_REQUIRED: gateway lacks native reduce_only guarantee"
                    .into(),
            );
        }
        let Some(gw_acct) = gw.account_id() else {
            return Err(
                "PROTECTIVE_REDUCE_MANUAL_INTERVENTION_REQUIRED: missing gateway account_id".into(),
            );
        };
        if !is_canonical_id(&gw_acct) {
            return Err("PROTECTIVE_REDUCE_REJECTED: non-canonical gateway account_id".into());
        }
        let snap = &ctx.independent_snapshot;
        if snap.venue != req.venue {
            return Err(format!(
                "PROTECTIVE_REDUCE_REJECTED: snapshot venue {} != request venue {}",
                snap.venue, req.venue
            ));
        }
        let snap_acct = snap.account_id.as_deref().unwrap_or("");
        if !is_canonical_id(snap_acct) || snap_acct != gw_acct {
            return Err(format!(
                "PROTECTIVE_REDUCE_REJECTED: snapshot account_id '{snap_acct}' != gateway account_id '{gw_acct}'"
            ));
        }
        if ctx.max_snapshot_age_ms <= 0 || ctx.max_snapshot_age_ms > MAX_ORDER_EVIDENCE_AGE_MS {
            return Err("PROTECTIVE_REDUCE_REJECTED: invalid max_snapshot_age_ms".into());
        }
        if snap.ts_ms <= 0
            || snap.ts_ms > now_ms
            || now_ms.saturating_sub(snap.ts_ms) > ctx.max_snapshot_age_ms
        {
            return Err(format!(
                "PROTECTIVE_REDUCE_REJECTED: stale_or_future_independent_snapshot:snap_ts={}:now={now_ms}:max_age={}",
                snap.ts_ms, ctx.max_snapshot_age_ms
            ));
        }
        if ctx.reason.trim().is_empty() {
            return Err("PROTECTIVE_REDUCE_REJECTED: missing audit reason".into());
        }
        let mut net_pos_opt: Option<SignedQty> = None;
        for (sym, sq) in &snap.positions {
            if !is_canonical_id(sym) {
                return Err(
                    "PROTECTIVE_REDUCE_REJECTED: non-canonical position symbol in snapshot".into(),
                );
            }
            if sym == &req.symbol {
                if net_pos_opt.is_some() {
                    return Err(
                        "PROTECTIVE_REDUCE_REJECTED: duplicate position entry for target symbol"
                            .into(),
                    );
                }
                net_pos_opt = Some(*sq);
            }
        }
        let Some(net_pos) = net_pos_opt.filter(|q| !q.is_zero()) else {
            return Err(format!(
                "PROTECTIVE_REDUCE_REJECTED: no independent non-zero position for {}:{}",
                req.venue, req.symbol
            ));
        };
        let dir_ok = (net_pos.raw() > 0 && req.side == Side::Sell)
            || (net_pos.raw() < 0 && req.side == Side::Buy);
        if !dir_ok {
            return Err(format!(
                "PROTECTIVE_REDUCE_REJECTED: wrong direction side={:?} for net_pos={net_pos}",
                req.side
            ));
        }

        let inflight_reduce_qty = oms.inflight_reduce_qty_for_venue_symbol(
            req.venue,
            &req.symbol,
            req.side,
            Some(&req.client_order_id),
        );
        let mut snap_open_same_side_raw: i64 = 0;
        for open in &snap.open_orders {
            if open.symbol == req.symbol && open.side == req.side {
                snap_open_same_side_raw =
                    snap_open_same_side_raw.saturating_add(open.remaining_qty.raw().max(0));
            }
        }
        let effective_inflight_raw = inflight_reduce_qty.raw().max(snap_open_same_side_raw);
        if req
            .qty
            .raw()
            .checked_add(effective_inflight_raw)
            .is_none_or(|tot| tot > net_pos.abs_qty().raw())
        {
            return Err(format!(
                "PROTECTIVE_REDUCE_REJECTED: qty({}) + inflight({}) exceeds independent net_pos({})",
                req.qty,
                Qty::from_raw(effective_inflight_raw).unwrap_or(Qty::ZERO),
                net_pos.abs_qty()
            ));
        }

        // Union explicitly declared coupled legs with any active/exposed opposite legs in OMS
        // so paired positions can NEVER hide a coupled uncertain leg.
        let mut coupled_legs = ctx.coupled_legs.clone();
        for pos in oms.positions().values() {
            if pos.symbol != req.symbol || pos.state == PairState::Flat {
                continue;
            }
            let other_opt = if pos.long_venue == req.venue && pos.short_venue != req.venue {
                let other_exposed = pos.short_qty.is_positive()
                    || oms
                        .active_orders_for_pair(&pos.pair_id)
                        .iter()
                        .any(|o| o.venue == pos.short_venue);
                if other_exposed {
                    Some((pos.short_venue, pos.symbol.clone()))
                } else {
                    None
                }
            } else if pos.short_venue == req.venue && pos.long_venue != req.venue {
                let other_exposed = pos.long_qty.is_positive()
                    || oms
                        .active_orders_for_pair(&pos.pair_id)
                        .iter()
                        .any(|o| o.venue == pos.long_venue);
                if other_exposed {
                    Some((pos.long_venue, pos.symbol.clone()))
                } else {
                    None
                }
            } else {
                None
            };
            if let Some(leg) = other_opt {
                if !coupled_legs.contains(&leg) {
                    coupled_legs.push(leg);
                }
            }
        }

        Ok(ProtectiveReduceProof {
            independent_snapshot: snap.clone(),
            inflight_reduce_qty,
            coupled_legs,
            max_snapshot_age_ms: ctx.max_snapshot_age_ms,
            reason: ctx.reason.clone(),
        })
    }

    /// Execute an explicit, end-to-end verified protective reduction order through
    /// `EMS -> VenueGateway::place_protective_reduce_order` (returning the client order ID on
    /// success or an explicit fail-closed error when proof/fence/gateway checks reject).
    #[allow(clippy::too_many_arguments)]
    pub fn execute_protective_reduce(
        &mut self,
        oms: &mut SingleWriterOms,
        market: &MarketState,
        pair_id: &str,
        venue: Venue,
        symbol: &str,
        side: Side,
        order_type: OrderType,
        role: OrderRole,
        reduce_only: bool,
        qty: Qty,
        limit_px: Price,
        ctx: Option<&ProtectiveReduceContext>,
        now_ms: i64,
    ) -> Result<String, CoreError> {
        if !reduce_only || !role.requires_reduce_only() {
            let reason = format!(
                "PROTECTIVE_REDUCE_REJECTED: invalid role={role:?} reduce_only={reduce_only}"
            );
            let _ = oms.storage_mut().record_risk_event(
                "PROTECTIVE_REDUCE_MANUAL_INTERVENTION_REQUIRED",
                &reason,
                now_ms,
            );
            return Err(CoreError::Gateway(GatewayError::BusinessError(reason)));
        }
        if !qty.is_positive() {
            return Err(CoreError::InvariantViolation(
                "protective reduce qty must be positive".into(),
            ));
        }
        let Some(pos) = oms.position(pair_id).cloned() else {
            return Err(CoreError::NotFound(format!("pair {pair_id}")));
        };
        if pos.symbol != symbol {
            return Err(CoreError::InvariantViolation(format!(
                "protective reduce symbol '{symbol}' does not match pair {pair_id} symbol '{}'",
                pos.symbol
            )));
        }
        let leg_qty = if venue == pos.long_venue && side == Side::Sell && pos.long_qty.is_positive()
        {
            pos.long_qty
        } else if venue == pos.short_venue && side == Side::Buy && pos.short_qty.is_positive() {
            pos.short_qty
        } else {
            return Err(CoreError::InvariantViolation(format!(
                "protective reduce {venue} {side:?} does not reduce an open leg of pair {pair_id}"
            )));
        };
        let inflight_pair = oms.inflight_reduce_qty(pair_id, venue, side);
        let max_reducible = leg_qty.saturating_sub(inflight_pair);
        if qty > max_reducible {
            return Err(CoreError::InvariantViolation(format!(
                "protective reduce qty {qty} exceeds pair {pair_id} reducible leg qty {max_reducible} (leg_qty={leg_qty} inflight={inflight_pair})"
            )));
        }
        let cap = self.cfg.venue_capabilities.get(venue);
        if order_type == OrderType::Alo && !cap.allow_passive_reduce_maker {
            return Err(CoreError::InvariantViolation(format!(
                "venue {venue} account capability disallows passive ALO protective reduce"
            )));
        }
        // Protective reduce-only IOC disposal is always permitted even on maker-only venues so
        // emergency exits and stop-loss closes never deadlock.
        let leg_acct = pos
            .account_for_venue(venue)
            .unwrap_or_else(|| self.default_account_for_venue(venue));
        let Some(gw) = self.resolve_gateway_for_account(&leg_acct).cloned() else {
            return Err(CoreError::NotFound(format!("gateway {leg_acct}")));
        };
        if !gw.ready() {
            return Err(CoreError::Gateway(GatewayError::BusinessError(format!(
                "PROTECTIVE_REDUCE_MANUAL_INTERVENTION_REQUIRED: gateway {leg_acct} not ready"
            ))));
        }

        let cid = oms.next_client_order_id("protred", now_ms);
        let mut req = PlaceOrderRequest {
            client_order_id: cid.clone(),
            venue,
            symbol: symbol.to_string(),
            side,
            order_type,
            role,
            price: limit_px,
            qty,
            reduce_only: true,
        };

        (req.price, req.qty) = gw.submission_terms(&req)?;
        let ctx_owned = ctx
            .cloned()
            .or_else(|| self.protective_reduce_contexts.get(&venue).cloned());
        let Some(ref active_ctx) = ctx_owned else {
            let reason =
                "PROTECTIVE_REDUCE_MANUAL_INTERVENTION_REQUIRED: missing verified independent snapshot context"
                    .to_string();
            let _ = oms.storage_mut().record_risk_event(
                "PROTECTIVE_REDUCE_MANUAL_INTERVENTION_REQUIRED",
                &reason,
                now_ms,
            );
            return Err(CoreError::Gateway(GatewayError::BusinessError(reason)));
        };

        let proof = match Self::build_protective_reduce_proof_from_context(
            oms, &gw, &req, active_ctx, now_ms,
        ) {
            Ok(p) => p,
            Err(reason) => {
                let _ = oms.storage_mut().record_risk_event(
                    "PROTECTIVE_REDUCE_MANUAL_INTERVENTION_REQUIRED",
                    &reason,
                    now_ms,
                );
                return Err(CoreError::Gateway(GatewayError::BusinessError(reason)));
            }
        };

        let ord = TrackedOrder::new_pending(
            cid.clone(),
            pair_id.to_string(),
            venue,
            symbol.to_string(),
            side,
            order_type,
            role,
            true,
            req.price,
            req.qty,
            now_ms,
        )?
        .with_ownership(
            pos.strategy_instance_id.clone(),
            if self.current_run_id.is_empty() {
                pos.run_id.clone()
            } else {
                self.current_run_id.clone()
            },
            pos.leg_id_for_venue(venue),
            &leg_acct,
            None,
        );
        oms.register_presubmit_order(None, ord, now_ms)?;
        gw.advance_sim_clock(now_ms);
        match gw.place_protective_reduce_order(&req, &proof) {
            Ok(receipt) => {
                let _ = oms.storage_mut().record_risk_event(
                    "PROTECTIVE_REDUCE_EXECUTED",
                    &format!(
                        "venue={} sym={} cid={} qty={} reason={}",
                        venue, symbol, cid, qty, proof.reason
                    ),
                    now_ms,
                );
                self.handle_place_receipt(oms, market, &req, receipt, true, now_ms)?;
                Ok(cid)
            }
            Err(e) => {
                let msg = e.to_string();
                let _ = oms.storage_mut().record_risk_event(
                    "PROTECTIVE_REDUCE_MANUAL_INTERVENTION_REQUIRED",
                    &format!("venue={} sym={} cid={} err={msg}", venue, symbol, cid),
                    now_ms,
                );
                match &e {
                    GatewayError::BusinessError(_) | GatewayError::RateLimited { .. } => {
                        let report = OrderReport {
                            venue: req.venue,
                            client_order_id: req.client_order_id.clone(),
                            exchange_order_id: None,
                            status: OrderStatus::Rejected,
                            cum_filled_qty: Qty::ZERO,
                            avg_fill_px: Price::ZERO,
                            fee_status: FeeStatus::ConfirmedZero,
                            ts_ms: now_ms,
                            ts_precision: Default::default(),
                            reason: Some(msg),
                        };
                        let _ = self.process_order_report(oms, market, &report, true, now_ms)?;
                    }
                    GatewayError::TimeoutUnknown(m)
                    | GatewayError::Transport(m)
                    | GatewayError::Malformed(m) => {
                        oms.mark_order_unknown(&req.client_order_id, m, now_ms)?;
                    }
                }
                Err(CoreError::Gateway(e))
            }
        }
    }

    // A venue can acknowledge the order after the tick that sent it. Never
    // extend this bound using an exchange timestamp or a guessed tolerance.
    fn response_ms(&self, request_ms: i64) -> i64 {
        self.wall_clock.as_ref().map_or(request_ms, |clock| clock().max(request_ms))
    }

    fn handle_place_receipt(
        &mut self,
        oms: &mut SingleWriterOms,
        market: &MarketState,
        req: &PlaceOrderRequest,
        receipt: crate::model::PlaceOrderReceipt,
        risk_halted: bool,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        let now_ms = self.response_ms(now_ms);
        let cid_ok =
            receipt.client_order_id == req.client_order_id && is_canonical_id(&receipt.client_order_id);
        let oid_ok = receipt
            .exchange_order_id
            .as_deref()
            .map_or(true, is_canonical_id);
        let receiptless = match receipt.exchange_order_id.as_deref() {
            Some(o) if is_canonical_id(o) && !o.starts_with("cid:") => false,
            _ => true,
        };
        let terminal_missing_oid = matches!(
            receipt.status,
            OrderStatus::Filled | OrderStatus::Cancelled | OrderStatus::Expired
        ) && receiptless;
        let ts_ok = receipt.ts_ms > 0
            && receipt.ts_ms <= now_ms
            && now_ms.saturating_sub(receipt.ts_ms) <= MAX_ORDER_EVIDENCE_AGE_MS;
        let basic_qty_ok = receipt.cum_filled_qty <= req.qty
            && !(receipt.status == OrderStatus::Filled && !receipt.cum_filled_qty.is_positive())
            && !(receipt.status == OrderStatus::Rejected && receipt.cum_filled_qty.is_positive())
            && (!receipt.cum_filled_qty.is_positive() || receipt.avg_fill_px.is_positive());
        if !cid_ok || !oid_ok || !ts_ok || !basic_qty_ok || terminal_missing_oid {
            oms.mark_order_unknown(
                &req.client_order_id,
                &format!(
                    "contradictory_or_foreign_place_receipt:req_cid={}:rcpt_cid={}:oid={:?}:status={:?}:filled={}:req_qty={}:ts={}:now={now_ms}",
                    req.client_order_id,
                    receipt.client_order_id,
                    receipt.exchange_order_id,
                    receipt.status,
                    receipt.cum_filled_qty,
                    req.qty,
                    receipt.ts_ms
                ),
                now_ms,
            )?;
            return Ok(());
        }
        // NOTE: If `receipt.status == OrderStatus::Filled` with `0 < cum_filled_qty < req.qty`
        // (or any other status/qty contradiction with credible fills), pass through
        // `process_order_report` -> `TrackedOrder::apply_report` so the credible fill increment
        // is safely booked, status is forced to non-terminal `Unknown`, remaining qty stays
        // tracked, and hard reconcile locks block new risk/hedging!
        let report = OrderReport {
            venue: req.venue,
            client_order_id: req.client_order_id.clone(),
            exchange_order_id: receipt.exchange_order_id,
            status: receipt.status,
            cum_filled_qty: receipt.cum_filled_qty,
            avg_fill_px: receipt.avg_fill_px,
            fee_status: receipt.fee_status,
            ts_ms: receipt.ts_ms.max(now_ms),
            ts_precision: Default::default(),
            reason: receipt.reason,
        };
        self.process_order_report(oms, market, &report, risk_halted, now_ms)?;
        Ok(())
    }

    #[inline]
    pub fn sync_risk(&mut self, risk: &crate::risk::RiskManager) {
        self.entry_risk = risk.clone();
        self.cfg.venue_capabilities = risk.cfg.venue_capabilities;
    }

    #[inline]
    pub fn default_account_for_venue(&self, venue: Venue) -> AccountKey {
        if let Some(gw) = self.gateways.get(&venue) {
            let acct_id = gw
                .account_id()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| DEFAULT_ACCOUNT_ID.to_string());
            let exact = AccountKey::normalized(&self.default_environment, venue, &acct_id);
            if self.account_gateways.contains_key(&exact) {
                return exact;
            }
        }
        let matching: Vec<&AccountKey> = self
            .account_gateways
            .keys()
            .filter(|k| k.venue == venue)
            .collect();
        if matching.len() == 1 {
            return matching[0].clone();
        }
        AccountKey::normalized(&self.default_environment, venue, DEFAULT_ACCOUNT_ID)
    }

    pub fn register_gateway_for_account(
        &mut self,
        account: AccountKey,
        gw: Arc<dyn VenueGateway>,
    ) -> Result<(), CoreError> {
        if !gw.is_simulated() {
            return Err(CoreError::InvariantViolation(format!(
                "refusing non-simulated gateway registration for account {account}"
            )));
        }
        if gw.venue() != account.venue {
            return Err(CoreError::InvariantViolation(format!(
                "gateway venue {} does not match AccountKey venue {}",
                gw.venue(),
                account.venue
            )));
        }
        self.gateways.entry(account.venue).or_insert_with(|| Arc::clone(&gw));
        self.account_gateways.insert(account, gw);
        Ok(())
    }

    pub fn register_gateway(&mut self, gw: Arc<dyn VenueGateway>) -> Result<(), CoreError> {
        if !gw.is_simulated() {
            return Err(CoreError::InvariantViolation(format!(
                "refusing non-simulated gateway registration for venue {}",
                gw.venue()
            )));
        }
        let acct_id = gw
            .account_id()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_ACCOUNT_ID.to_string());
        let account = AccountKey::normalized(&self.default_environment, gw.venue(), &acct_id);
        self.gateways.insert(gw.venue(), Arc::clone(&gw));
        self.account_gateways.insert(account, gw);
        Ok(())
    }

    /// Explicitly register a live non-simulated gateway wrapped in `FencedGateway<G>` after
    /// verifying dual-switch mainnet write authorization, active `TradingCore` lease epoch,
    /// and canonical account identity.
    pub fn register_live_fenced_gateway<G: VenueGateway + 'static>(
        &mut self,
        gw: Arc<crate::cutover::FencedGateway<G>>,
        auth: &crate::venue_write::MainnetWriteAuthorization,
    ) -> Result<(), CoreError> {
        if !auth.is_authorized() {
            return Err(CoreError::InvariantViolation(format!(
                "refusing live gateway registration for venue {}: dual-switch mainnet authorization required",
                gw.venue()
            )));
        }
        if gw.owner() != crate::cutover::WriterOwner::TradingCore {
            return Err(CoreError::InvariantViolation(format!(
                "refusing live gateway registration for venue {}: FencedGateway owner must be TradingCore (got {:?})",
                gw.venue(),
                gw.owner()
            )));
        }
        let claimed = gw.claimed_epoch();
        if claimed == 0 {
            return Err(CoreError::InvariantViolation(format!(
                "refusing live gateway registration for venue {}: claimed_epoch must be > 0",
                gw.venue()
            )));
        }
        let lease = gw.fence().current_lease()?;
        if lease.owner != crate::cutover::WriterOwner::TradingCore || lease.epoch != claimed {
            return Err(CoreError::InvariantViolation(format!(
                "refusing live gateway registration for venue {}: lease=({:?}, epoch={}) != claimed=(TradingCore, epoch={claimed})",
                gw.venue(),
                lease.owner,
                lease.epoch
            )));
        }
        let Some(acct_id) = gw.account_id().filter(|s| is_canonical_id(s)) else {
            return Err(CoreError::InvariantViolation(format!(
                "refusing live gateway registration for venue {}: missing or non-canonical account_id",
                gw.venue()
            )));
        };
        let account = AccountKey::new(self.default_environment.clone(), gw.venue(), acct_id)?;
        let gw_dyn: Arc<dyn VenueGateway> = gw;
        self.gateways.insert(account.venue, Arc::clone(&gw_dyn));
        self.account_gateways.insert(account, gw_dyn);
        Ok(())
    }

    /// Register a strictly read-only real-protocol gateway (physically blocks all writes) for
    /// live account/margin/fill reconciliation in Paper or Shadow observation modes.
    pub fn register_readonly_gateway(
        &mut self,
        gw: Arc<crate::readonly_reconcile::ReadOnlyVenueGateway>,
    ) -> Result<(), CoreError> {
        let Some(acct_id) = gw.account_id().filter(|s| {
            is_canonical_id(s) && !s.trim().eq_ignore_ascii_case(DEFAULT_ACCOUNT_ID)
        }) else {
            return Err(CoreError::InvariantViolation(format!(
                "refusing readonly gateway registration for venue {}: missing, default, or non-canonical account_id",
                gw.venue()
            )));
        };
        let account = AccountKey::new(self.default_environment.clone(), gw.venue(), acct_id)?;
        self.register_readonly_gateway_for_account(account, gw)
    }

    /// Register a strictly read-only gateway indexed by full `AccountKey` (supports multiple
    /// distinct accounts on the same venue without overwriting prior accounts).
    pub fn register_readonly_gateway_for_account(
        &mut self,
        account: AccountKey,
        gw: Arc<crate::readonly_reconcile::ReadOnlyVenueGateway>,
    ) -> Result<(), CoreError> {
        let Some(acct_id) = gw.account_id().filter(|s| {
            is_canonical_id(s) && !s.trim().eq_ignore_ascii_case(DEFAULT_ACCOUNT_ID)
        }) else {
            return Err(CoreError::InvariantViolation(format!(
                "refusing readonly gateway registration for {account}: missing, default, or non-canonical account_id"
            )));
        };
        let resolved = AccountKey::new(self.default_environment.clone(), gw.venue(), acct_id)?;
        if account != resolved {
            return Err(CoreError::InvariantViolation(format!(
                "conflicting readonly gateway account identity: expected={account} resolved={resolved}"
            )));
        }
        let gw_dyn: Arc<dyn VenueGateway> = gw;
        self.gateways
            .entry(account.venue)
            .or_insert_with(|| Arc::clone(&gw_dyn));
        self.account_gateways.insert(account, gw_dyn);
        Ok(())
    }

    fn executable(&self, p: &PairPosition, m: &MarketState, t: i64) -> bool {
        self.pair_ready(p)
            && [p.long_venue, p.short_venue]
                .iter()
                .all(|&v| m.check_book_usable(v, &p.symbol, t).is_ok())
    }
    fn passive_ready(&self, p: &PairPosition, m: &MarketState, t: i64) -> bool {
        self.executable(p, m, t)
            && [p.long_venue, p.short_venue]
                .iter()
                .all(|&v| m.funding_fresh(v, &p.symbol, t).is_some())
    }
    // A global latch or an urgent strategy reason is not evidence of a loss
    // on this leg. Reprice the specific leg at both sizing and submission.
    fn protective_leg(
        &self,
        p: &PairPosition,
        m: &MarketState,
        t: i64,
    ) -> Option<(Venue, Side, Qty)> {
        if !p.close_urgent_ioc {
            return None;
        }
        for (v, other, side, q, cost) in [
            (
                p.long_venue,
                p.short_venue,
                Side::Sell,
                p.long_qty,
                p.long_notional,
            ),
            (
                p.short_venue,
                p.long_venue,
                Side::Buy,
                p.short_qty,
                p.short_notional,
            ),
        ] {
            if q.is_zero()
                || !self.gateway(v).is_some_and(|g| g.ready())
                || m.valuation_price(other, &p.symbol, t).is_some()
            {
                continue;
            }
            let Some(px) = m
                .check_book_usable(v, &p.symbol, t)
                .ok()
                .and_then(|b| b.mid())
            else {
                continue;
            };
            let mark = px.mul_qty(q);
            let loss = if side == Side::Sell {
                cost - mark
            } else {
                mark - cost
            };
            if loss.is_positive() && loss >= self.entry_risk.cfg.max_known_leg_loss_usd {
                return Some((v, side, q));
            }
        }
        None
    }
    // Opposite entries can still consume the gap, even during cancellation.
    fn outage_budget(oms: &SingleWriterOms, p: &PairPosition, v: Venue, side: Side) -> Qty {
        let correct = (v == p.long_venue && side == Side::Sell && p.long_qty > p.short_qty)
            || (v == p.short_venue && side == Side::Buy && p.short_qty > p.long_qty);
        if !correct
            || oms
                .active_orders_for_pair(&p.pair_id)
                .iter()
                .any(|o| !o.reduce_only && o.venue != v)
        {
            return Qty::ZERO;
        }
        p.imbalance_qty()
            .saturating_sub(oms.inflight_reduce_qty(&p.pair_id, v, side))
    }
    fn pair_ready(&self, p: &PairPosition) -> bool {
        let long_acct = p.long_account_key();
        let short_acct = p.short_account_key();
        self.resolve_gateway_for_account(&long_acct)
            .is_some_and(|gw| gw.ready())
            && self
                .resolve_gateway_for_account(&short_acct)
                .is_some_and(|gw| gw.ready())
    }

    pub fn gateway(&self, venue: Venue) -> Option<&Arc<dyn VenueGateway>> {
        self.gateways.get(&venue)
    }

    pub fn gateway_for_account(&self, account: &AccountKey) -> Option<&Arc<dyn VenueGateway>> {
        self.account_gateways.get(account)
    }

    /// Resolve the gateway bound strictly to `account`. Falls back to the default venue gateway
    /// ONLY when `account` uses the legacy default sentinel (`account_id == "default"`) and no
    /// conflicting multi-account gateways exist for `account.venue`.
    pub fn resolve_gateway_for_account(
        &self,
        account: &AccountKey,
    ) -> Option<&Arc<dyn VenueGateway>> {
        if let Some(gw) = self.account_gateways.get(account) {
            return Some(gw);
        }
        if account.account_id == DEFAULT_ACCOUNT_ID {
            let for_venue: Vec<&Arc<dyn VenueGateway>> = self
                .account_gateways
                .iter()
                .filter(|(k, _)| k.venue == account.venue)
                .map(|(_, g)| g)
                .collect();
            if for_venue.len() == 1 {
                return Some(for_venue[0]);
            }
            return self.gateways.get(&account.venue);
        }
        None
    }

    pub fn gateways(&self) -> &FxHashMap<Venue, Arc<dyn VenueGateway>> {
        &self.gateways
    }

    pub fn account_gateways(&self) -> &FxHashMap<AccountKey, Arc<dyn VenueGateway>> {
        &self.account_gateways
    }

    /// Drain execution fills queued by confirmed order reports for immediate `Ledger` ingestion.
    pub fn drain_execution_fills(&mut self) -> Vec<FillRecord> {
        std::mem::take(&mut self.pending_ledger_fills)
    }

    /// Drain trade-reconciled execution replacement batches for immediate `Ledger` FIFO repair.
    pub fn drain_execution_replacements(&mut self) -> Vec<(AccountKey, String, Vec<FillRecord>)> {
        std::mem::take(&mut self.pending_ledger_replacements)
    }

    #[inline]
    fn compute_backoff_ms(&self, attempts: u32, hint_ms: Option<i64>) -> i64 {
        let exp = 1i64.checked_shl(attempts.min(10)).unwrap_or(1024);
        let calc = self.cfg.cancel_backoff_base_ms.saturating_mul(exp);
        let base = calc.min(self.cfg.cancel_backoff_max_ms);
        match hint_ms {
            Some(h) if h > base => h.min(self.cfg.cancel_backoff_max_ms),
            _ => base,
        }
    }

    #[inline]
    fn compute_place_backoff_ms(&self, attempts: u32, hint_ms: Option<i64>) -> i64 {
        const MAX_PLACE_RATE_LIMIT_BACKOFF_MS: i64 = 3_600_000;
        let exp = 1i64.checked_shl(attempts.min(10)).unwrap_or(1024);
        let calc = self.cfg.cancel_backoff_base_ms.saturating_mul(exp);
        let base = calc.min(self.cfg.cancel_backoff_max_ms);
        match hint_ms {
            Some(h) if h > base => h.min(MAX_PLACE_RATE_LIMIT_BACKOFF_MS),
            _ => base,
        }
    }

    #[inline]
    fn compute_reduce_backoff_ms(&self, attempts: u32, hint_ms: Option<i64>) -> i64 {
        const MAX_REDUCE_RATE_LIMIT_BACKOFF_MS: i64 = 2_000;
        let exp = 1i64.checked_shl(attempts.min(10)).unwrap_or(1024);
        let calc = self.cfg.cancel_backoff_base_ms.saturating_mul(exp);
        let base = calc.min(MAX_REDUCE_RATE_LIMIT_BACKOFF_MS);
        match hint_ms {
            Some(h) if h > base => h.min(MAX_REDUCE_RATE_LIMIT_BACKOFF_MS),
            _ => base,
        }
    }

    /// Execute a validated `OpenPair` intent (Maker-Taker or Dual-Taker) with explicit
    /// strategy instance ownership, run ID, and per-leg account bindings.
    #[allow(clippy::too_many_arguments)]
    pub fn execute_open_pair_owned(
        &mut self,
        oms: &mut SingleWriterOms,
        market: &MarketState,
        intent: StrategyIntent,
        strategy_instance_id: String,
        run_id: String,
        long_leg_id: String,
        long_account: AccountKey,
        short_leg_id: String,
        short_account: AccountKey,
        risk_halted: bool,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        if !matches!(
            self.entry_risk.check_intent_for_accounts(
                &intent,
                Some(&long_account),
                Some(&short_account),
                oms,
                market,
                now_ms
            ),
            crate::risk::RiskDecision::Allow
        ) {
            return Ok(());
        }
        let StrategyIntent::OpenPair {
            pair_id,
            symbol,
            category,
            long_venue,
            short_venue,
            maker_venue,
            maker_side,
            mode,
            qty,
            maker_limit_px,
            taker_limit_px,
            target_notional,
            entry_basis_bps,
            ..
        } = intent.clone()
        else {
            return Ok(());
        };

        if risk_halted || oms.blocks_entry(&symbol) {
            return Ok(());
        }
        if let Some(&until) = self.venue_place_backoff_until_ms.get(&maker_venue) {
            if now_ms < until {
                return Ok(());
            }
        }

        let (order_type, role) = match mode {
            PairExecutionMode::MakerTaker => (OrderType::Alo, OrderRole::EntryMaker),
            PairExecutionMode::DualTaker => (OrderType::Ioc, OrderRole::EntryTaker),
        };

        let mut pos = PairPosition::new(
            pair_id.clone(),
            symbol.clone(),
            category,
            long_venue,
            short_venue,
            target_notional,
            entry_basis_bps,
            now_ms,
        );
        pos.strategy_instance_id = strategy_instance_id.clone();
        pos.run_id = run_id.clone();
        pos.long_leg_id = long_leg_id.clone();
        pos.short_leg_id = short_leg_id.clone();
        pos.long_account = Some(long_account.clone());
        pos.short_account = Some(short_account.clone());
        pos.preferred_maker_venue = Some(maker_venue);
        pos.pending_hedge_limit_px = Some(taker_limit_px);

        let (maker_leg_id, maker_account) = if maker_venue == long_venue {
            (long_leg_id, long_account)
        } else {
            (short_leg_id, short_account)
        };

        let cid = oms.next_client_order_id("ord", now_ms);
        let intent_id = format!("open:{pair_id}:{cid}");
        let pi = PersistedIntent {
            intent_id: intent_id.clone(),
            pair_id: pair_id.clone(),
            strategy_instance_id: strategy_instance_id.clone(),
            run_id: run_id.clone(),
            leg_id: Some(maker_leg_id.clone()),
            environment: maker_account.environment.clone(),
            venue: Some(maker_venue),
            account_id: maker_account.account_id.clone(),
            client_order_id: Some(cid.clone()),
            intent,
            created_ms: now_ms,
        };
        let ord = TrackedOrder::new_pending(
            cid,
            pair_id,
            maker_venue,
            symbol,
            maker_side,
            order_type,
            role,
            false,
            maker_limit_px,
            qty,
            now_ms,
        )?
        .with_ownership(
            strategy_instance_id,
            run_id,
            maker_leg_id,
            &maker_account,
            Some(intent_id),
        );

        self.submit_tracked_order_with_intent(oms, market, Some(pos), ord, Some(pi), risk_halted, now_ms)
    }

    pub fn execute_open_pair(
        &mut self,
        oms: &mut SingleWriterOms,
        market: &MarketState,
        intent: StrategyIntent,
        risk_halted: bool,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        let StrategyIntent::OpenPair {
            ref pair_id,
            long_venue,
            short_venue,
            ..
        } = intent
        else {
            return Ok(());
        };
        let long_leg_id = format!("{pair_id}:long:{}", long_venue.as_str());
        let short_leg_id = format!("{pair_id}:short:{}", short_venue.as_str());
        let long_account = self.default_account_for_venue(long_venue);
        let short_account = self.default_account_for_venue(short_venue);
        let run_id = self.current_run_id.clone();
        self.execute_open_pair_owned(
            oms,
            market,
            intent,
            String::new(),
            run_id,
            long_leg_id,
            long_account,
            short_leg_id,
            short_account,
            risk_halted,
            now_ms,
        )
    }

    /// Execute a `ScaleIn` intent on an existing paired position.
    #[allow(clippy::too_many_arguments)]
    pub fn execute_scale_in(
        &mut self,
        oms: &mut SingleWriterOms,
        market: &MarketState,
        pair_id: String,
        venue: Venue,
        symbol: String,
        side: Side,
        qty: Qty,
        limit_px: Price,
        risk_halted: bool,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        if risk_halted || oms.blocks_entry(&symbol) {
            return Ok(());
        }
        let intent = StrategyIntent::ScaleIn {
            pair_id: pair_id.clone(),
            symbol: symbol.clone(),
            venue,
            side,
            qty,
            limit_px,
            reason: String::new(),
        };
        let pos_opt = oms.position(&pair_id).cloned();
        let long_acct = pos_opt.as_ref().map(PairPosition::long_account_key);
        let short_acct = pos_opt.as_ref().map(PairPosition::short_account_key);
        if !matches!(
            self.entry_risk.check_intent_for_accounts(
                &intent,
                long_acct.as_ref(),
                short_acct.as_ref(),
                oms,
                market,
                now_ms
            ),
            crate::risk::RiskDecision::Allow
        ) {
            return Ok(());
        }
        let (strat_id, run_id, leg_id, leg_acct) = match pos_opt {
            Some(ref p) => (
                p.strategy_instance_id.clone(),
                if self.current_run_id.is_empty() {
                    p.run_id.clone()
                } else {
                    self.current_run_id.clone()
                },
                p.leg_id_for_venue(venue),
                p.account_for_venue(venue)
                    .unwrap_or_else(|| self.default_account_for_venue(venue)),
            ),
            None => (
                String::new(),
                self.current_run_id.clone(),
                format!("{pair_id}:scale:{}", venue.as_str()),
                self.default_account_for_venue(venue),
            ),
        };
        let cid = oms.next_client_order_id("scale", now_ms);
        let intent_id = format!("scale:{pair_id}:{cid}");
        let pi = PersistedIntent {
            intent_id: intent_id.clone(),
            pair_id: pair_id.clone(),
            strategy_instance_id: strat_id.clone(),
            run_id: run_id.clone(),
            leg_id: Some(leg_id.clone()),
            environment: leg_acct.environment.clone(),
            venue: Some(venue),
            account_id: leg_acct.account_id.clone(),
            client_order_id: Some(cid.clone()),
            intent,
            created_ms: now_ms,
        };
        let ord = TrackedOrder::new_pending(
            cid,
            pair_id,
            venue,
            symbol,
            side,
            OrderType::Alo,
            OrderRole::EntryMaker,
            false,
            limit_px,
            qty,
            now_ms,
        )?
        .with_ownership(strat_id, run_id, leg_id, &leg_acct, Some(intent_id));
        self.submit_tracked_order_with_intent(oms, market, None, ord, Some(pi), risk_halted, now_ms)
    }

    /// Execute a targeted single-leg `reduce_only` reduction without collapsing the opposite leg (P1-9).
    #[allow(clippy::too_many_arguments)]
    pub fn execute_reduce_leg(
        &mut self,
        oms: &mut SingleWriterOms,
        market: &MarketState,
        pair_id: &str,
        venue: Venue,
        symbol: &str,
        side: Side,
        qty: Qty,
        urgent_ioc: bool,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        if qty.is_zero() {
            return Ok(());
        }
        let Some(pos) = oms.position(pair_id).cloned() else {
            return Err(CoreError::NotFound(format!("pair {pair_id}")));
        };

        if pos.symbol != symbol {
            return Err(CoreError::InvariantViolation(
                "wrong reduction symbol".into(),
            ));
        }
        let leg_qty = if venue == pos.long_venue && side == Side::Sell {
            pos.long_qty
        } else if venue == pos.short_venue && side == Side::Buy {
            pos.short_qty
        } else {
            return Err(CoreError::InvariantViolation(format!(
                "ReduceLeg {venue} {side:?} does not reduce pair {pair_id}"
            )));
        };

        let inflight = oms.inflight_reduce_qty(pair_id, venue, side);
        let max_reducible = leg_qty.saturating_sub(inflight);
        let target_qty = qty.min(max_reducible);
        if target_qty.is_zero() {
            return Ok(());
        }

        let Ok(book) = market.check_book_usable(venue, symbol, now_ms) else {
            return Ok(());
        };
        let submit_qty = match market.known_step_size(venue, symbol) {
            Some(step) if target_qty >= step => target_qty.quantize_floor(step).max(step),
            _ => target_qty,
        };

        // If passive ALO reduce is disallowed by venue account capability (e.g. Lighter 300ms),
        // automatically upgrade protective reduction to compliant IOC Taker so risk disposal stays live.
        let effective_urgent_ioc = urgent_ioc
            || !self
                .cfg
                .venue_capabilities
                .allows_passive_reduce_maker(venue);
        let (order_type, limit_px) = if effective_urgent_ioc {
            let px = match side {
                Side::Buy => match book.best_ask() {
                    Some(ask) => market.quantize_taker_limit_px(
                        venue,
                        symbol,
                        Side::Buy,
                        ask,
                        ask.shift_bps(self.cfg.taker_max_slippage_bps),
                    ),
                    None => return Ok(()),
                },
                Side::Sell => match book.best_bid() {
                    Some(bid) => market.quantize_taker_limit_px(
                        venue,
                        symbol,
                        Side::Sell,
                        bid,
                        bid.shift_bps(-self.cfg.taker_max_slippage_bps),
                    ),
                    None => return Ok(()),
                },
            };
            (OrderType::Ioc, px)
        } else {
            let px = match side {
                Side::Buy => match book.best_bid() {
                    Some(bid) => match market.known_tick_size(venue, symbol) {
                        Some(tick) => bid.quantize_floor(tick),
                        None => bid,
                    },
                    None => return Ok(()),
                },
                Side::Sell => match book.best_ask() {
                    Some(ask) => match market.known_tick_size(venue, symbol) {
                        Some(tick) => ask.quantize_ceil(tick),
                        None => ask,
                    },
                    None => return Ok(()),
                },
            };
            (OrderType::Alo, px)
        };

        let cid = oms.next_client_order_id("reduce", now_ms);
        let leg_id = pos.leg_id_for_venue(venue);
        let leg_acct = pos
            .account_for_venue(venue)
            .unwrap_or_else(|| self.default_account_for_venue(venue));
        let run_id = if self.current_run_id.is_empty() {
            pos.run_id.clone()
        } else {
            self.current_run_id.clone()
        };
        let intent_id = format!("reduce:{pair_id}:{cid}");
        let pi = PersistedIntent {
            intent_id: intent_id.clone(),
            pair_id: pair_id.to_string(),
            strategy_instance_id: pos.strategy_instance_id.clone(),
            run_id: run_id.clone(),
            leg_id: Some(leg_id.clone()),
            environment: leg_acct.environment.clone(),
            venue: Some(venue),
            account_id: leg_acct.account_id.clone(),
            client_order_id: Some(cid.clone()),
            intent: StrategyIntent::ReduceLeg {
                pair_id: pair_id.to_string(),
                venue,
                symbol: symbol.to_string(),
                side,
                qty: submit_qty,
                urgent_ioc: effective_urgent_ioc,
                reason: "reduce_leg".into(),
            },
            created_ms: now_ms,
        };
        let reduce_ord = TrackedOrder::new_pending(
            cid,
            pair_id.to_string(),
            venue,
            symbol.to_string(),
            side,
            order_type,
            OrderRole::ReduceOnly,
            true,
            limit_px,
            submit_qty,
            now_ms,
        )?
        .with_ownership(
            pos.strategy_instance_id.clone(),
            run_id,
            leg_id,
            &leg_acct,
            Some(intent_id),
        );
        self.submit_tracked_order_with_intent(oms, market, None, reduce_ord, Some(pi), true, now_ms)
    }

    /// Persist a close intent and initiate reduction immediately.
    pub fn execute_close_pair(
        &mut self,
        oms: &mut SingleWriterOms,
        market: &MarketState,
        pair_id: &str,
        urgent_ioc: bool,
        reason: String,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        oms.persist_close_intent(pair_id, urgent_ioc, reason.clone(), now_ms)?;
        let to_cancel: Vec<String> = oms
            .active_orders_for_pair(pair_id)
            .into_iter()
            .filter(|o| !o.reduce_only)
            .map(|o| o.client_order_id.clone())
            .collect();
        for cid in to_cancel {
            let _ = self.request_cancel(oms, market, &cid, &reason, true, now_ms)?;
        }
        self.drive_closing_pairs(oms, market, now_ms)
    }

    /// Cancel an existing order and submit a replacement preserving exact `strategy_instance_id`,
    /// `pair_id`, `leg_id`, and `AccountKey`, linking `replaced_from_client_order_id` and persisting
    /// the replacement intent + new `client_order_id` atomically BEFORE gateway submission.
    ///
    /// Returns `Ok(Some(new_cid))` when the replacement order was persisted and submitted, or
    /// `Ok(None)` if the old order is still non-terminal (`PendingCancel`/`Unknown`) and must
    /// finish cancelling before a replacement can be safely placed.
    #[allow(clippy::too_many_arguments)]
    pub fn replace_order(
        &mut self,
        oms: &mut SingleWriterOms,
        market: &MarketState,
        old_client_order_id: &str,
        new_price: Price,
        new_qty: Option<Qty>,
        reason: &str,
        risk_halted: bool,
        now_ms: i64,
    ) -> Result<Option<String>, CoreError> {
        let Some(old_ord) = oms.order(old_client_order_id).cloned() else {
            return Err(CoreError::NotFound(format!("order {old_client_order_id}")));
        };
        if old_ord.status.is_active() {
            let cancelled = self.request_cancel(
                oms,
                market,
                old_client_order_id,
                reason,
                risk_halted,
                now_ms,
            )?;
            if !cancelled {
                return Ok(None);
            }
        }
        let Some(old_after) = oms.order(old_client_order_id).cloned() else {
            return Ok(None);
        };
        if !old_after.status.is_terminal() {
            return Ok(None);
        }
        let remaining = new_qty.unwrap_or_else(|| old_after.remaining_qty());
        if remaining.is_zero() {
            return Ok(None);
        }

        let acct = old_after.account_key();
        let new_cid = oms.next_client_order_id("rep", now_ms);
        let run_id = if self.current_run_id.is_empty() {
            old_after.run_id.clone()
        } else {
            self.current_run_id.clone()
        };
        let intent_id = format!("replace:{}:{new_cid}", old_after.pair_id);
        let pi_intent = if old_after.reduce_only {
            StrategyIntent::ReduceLeg {
                pair_id: old_after.pair_id.clone(),
                venue: old_after.venue,
                symbol: old_after.symbol.clone(),
                side: old_after.side,
                qty: remaining,
                urgent_ioc: old_after.order_type == OrderType::Ioc,
                reason: format!("replace:{old_client_order_id}:{reason}"),
            }
        } else {
            StrategyIntent::ScaleIn {
                pair_id: old_after.pair_id.clone(),
                venue: old_after.venue,
                symbol: old_after.symbol.clone(),
                side: old_after.side,
                qty: remaining,
                limit_px: new_price,
                reason: format!("replace:{old_client_order_id}:{reason}"),
            }
        };
        let pi = PersistedIntent {
            intent_id: intent_id.clone(),
            pair_id: old_after.pair_id.clone(),
            strategy_instance_id: old_after.strategy_instance_id.clone(),
            run_id: run_id.clone(),
            leg_id: if old_after.leg_id.is_empty() {
                None
            } else {
                Some(old_after.leg_id.clone())
            },
            environment: acct.environment.clone(),
            venue: Some(old_after.venue),
            account_id: acct.account_id.clone(),
            client_order_id: Some(new_cid.clone()),
            intent: pi_intent,
            created_ms: now_ms,
        };
        let mut rep_ord = TrackedOrder::new_pending(
            new_cid.clone(),
            old_after.pair_id.clone(),
            old_after.venue,
            old_after.symbol.clone(),
            old_after.side,
            old_after.order_type,
            old_after.role,
            old_after.reduce_only,
            new_price,
            remaining,
            now_ms,
        )?
        .with_ownership(
            old_after.strategy_instance_id.clone(),
            run_id,
            old_after.leg_id.clone(),
            &acct,
            Some(intent_id),
        );
        rep_ord.replaced_from_client_order_id = Some(old_client_order_id.to_string());
        self.submit_tracked_order_with_intent(
            oms,
            market,
            None,
            rep_ord,
            Some(pi),
            risk_halted,
            now_ms,
        )?;
        Ok(Some(new_cid))
    }

    /// Submit an order via the crash-safe Pre-Submit -> Gateway -> Unified Report pipeline.
    pub fn submit_tracked_order(
        &mut self,
        oms: &mut SingleWriterOms,
        market: &MarketState,
        new_position: Option<PairPosition>,
        order: TrackedOrder,
        risk_halted: bool,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        self.submit_tracked_order_with_intent(
            oms,
            market,
            new_position,
            order,
            None,
            risk_halted,
            now_ms,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn submit_tracked_order_with_intent(
        &mut self,
        oms: &mut SingleWriterOms,
        market: &MarketState,
        new_position: Option<PairPosition>,
        order: TrackedOrder,
        intent: Option<PersistedIntent>,
        risk_halted: bool,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        // Hard venue/account capability enforcement at the execution boundary (cannot be bypassed).
        let cap = self.cfg.venue_capabilities.get(order.venue);
        if order.order_type == OrderType::Alo {
            let allowed = if order.reduce_only {
                cap.allow_passive_reduce_maker
            } else {
                cap.allow_passive_maker
            };
            if !allowed {
                let _ = oms.storage_mut().record_risk_event(
                    "VENUE_CAPABILITY_PASSIVE_MAKER_BLOCKED",
                    &format!(
                        "venue={} cid={} role={:?} latency_ms={}",
                        order.venue, order.client_order_id, order.role, cap.order_latency_ms
                    ),
                    now_ms,
                );
                return Err(CoreError::InvariantViolation(format!(
                    "venue {} account capability disallows passive ALO order (latency_ms={})",
                    order.venue, cap.order_latency_ms
                )));
            }
        } else if order.order_type == OrderType::Ioc && !order.reduce_only && !cap.allow_taker {
            return Err(CoreError::InvariantViolation(format!(
                "venue {} account capability disallows IOC taker order",
                order.venue
            )));
        }
        if let Some(p) = new_position
            .as_ref()
            .or_else(|| oms.position(&order.pair_id))
        {
            if order.reduce_only
                && order.order_type == OrderType::Alo
                && !self.passive_ready(p, market, now_ms)
            {
                return Ok(());
            }
            if !self.executable(p, market, now_ms)
                && (!order.reduce_only
                    || order.order_type != OrderType::Ioc
                    || market
                        .check_book_usable(order.venue, &p.symbol, now_ms)
                        .is_err()
                    || (order.qty > Self::outage_budget(oms, p, order.venue, order.side)
                        && !self
                            .protective_leg(p, market, now_ms)
                            .is_some_and(|(v, side, q)| {
                                v == order.venue
                                    && side == order.side
                                    && order.qty
                                        <= q.saturating_sub(
                                            oms.inflight_reduce_qty(&p.pair_id, v, side),
                                        )
                            })))
            {
                return Ok(());
            }
            if !order.reduce_only
                && [p.long_venue, p.short_venue].iter().any(|&v| {
                    market.check_book_usable(v, &p.symbol, now_ms).is_err()
                        || market.funding_fresh(v, &p.symbol, now_ms).is_none()
                })
            {
                return Ok(());
            }
        }
        let hard_locked = if order.role == OrderRole::HedgeTaker {
            oms.position(&order.pair_id).map_or_else(
                || oms.has_hard_reconcile_lock_for_venue_symbol(order.venue, &order.symbol),
                |p| oms.has_hard_reconcile_lock_for_pair(p),
            )
        } else {
            oms.has_hard_reconcile_locks()
        };
        if !order.reduce_only
            && (risk_halted
                || hard_locked
                || market
                    .check_book_usable(order.venue, &order.symbol, now_ms)
                    .is_err())
        {
            return Ok(());
        }
        // Suppress replacement churn after a short-lived unfilled maker.
        // Never throttle a hedge, a subsequent partial fill or a risk exit.
        if self.live_execution && order.role == OrderRole::EntryMaker
            && oms.orders().values().any(|old| {
                old.role == OrderRole::EntryMaker && old.symbol == order.symbol
                    && old.status.is_terminal() && old.cum_filled_qty.is_zero()
                    && short_quote_cooling(old.created_ms, old.updated_ms, now_ms)
            })
        {
            return Ok(());
        }
        // Never replay a stale close after the venue reports a position mismatch.
        if self.live_execution && order.reduce_only
            && oms.reconcile_locks().contains_key(&format!("pos_mismatch:{}:{}", order.venue, order.symbol))
        {
            return Ok(());
        }
        let is_protective = order.reduce_only || order.role == OrderRole::HedgeTaker;
        if is_protective {
            if let Some(&until) = self.venue_reduce_backoff_until_ms.get(&order.venue) {
                if now_ms < until {
                    let _ = oms.storage_mut().record_risk_event(
                        "PROTECTIVE_ORDER_DELAYED_BY_BACKOFF",
                        &format!(
                            "venue={} pair={} cid={} role={:?} until_ms={} now_ms={}",
                            order.venue,
                            order.pair_id,
                            order.client_order_id,
                            order.role,
                            until,
                            now_ms
                        ),
                        now_ms,
                    );
                    return Ok(());
                }
            }
        } else if let Some(&until) = self.venue_place_backoff_until_ms.get(&order.venue) {
            if now_ms < until {
                return Ok(());
            }
        }
        if let Some(&until) = self
            .pair_reject_backoff_until_ms
            .get(&(order.pair_id.clone(), order.venue))
        {
            if now_ms < until {
                return Ok(());
            }
        }
        let order_acct = order.account_key();
        let Some(gw) = self.resolve_gateway_for_account(&order_acct).cloned() else {
            return Err(CoreError::NotFound(format!("gateway {order_acct}")));
        };

        if !gw.ready() {
            return Ok(());
        }
        if self.live_execution && !order.reduce_only && gw.ordinary_write_blocked() {
            return Ok(());
        }
        let pair_id_for_backoff = order.pair_id.clone();
        let mut req = PlaceOrderRequest {
            client_order_id: order.client_order_id.clone(),
            venue: order.venue,
            symbol: order.symbol.clone(),
            side: order.side,
            order_type: order.order_type,
            role: order.role,
            price: order.price,
            qty: order.qty,
            reduce_only: order.reduce_only,
        };

        (req.price, req.qty) = gw.submission_terms(&req)?;
        let mut order = order;
        order.price = req.price;
        order.qty = req.qty;
        // 1. Pre-submit atomic WAL persist (position + intent + ownership + client_order_id) BEFORE touching network/gateway!
        oms.register_presubmit_order_with_intent(new_position, order, intent, now_ms)?;

        gw.advance_sim_clock(now_ms);
        // 2. Dispatch to gateway (standard `place_order` is NEVER relaxed!).
        let dispatch_res = match gw.place_order(&req) {
            Err(GatewayError::BusinessError(ref msg))
                if msg.contains("UNCERTAIN_WRITE_PENDING_OR_CANCEL_ONLY") =>
            {
                // P1 end-to-end protective reduce routing: ONLY for explicit risk-reducing orders
                // backed by a freshly verified external independent snapshot context!
                if req.reduce_only && req.role.requires_reduce_only() {
                    let mut proof_time = now_ms;
                    let ctx_opt = self
                        .protective_reduce_contexts
                        .get(&req.venue)
                        .cloned()
                        .or_else(|| {
                            if !self.live_execution || !gw.supports_native_reduce_only() {
                                return None;
                            }
                            let obs = gw.query_account_snapshot_observed(now_ms).ok()?;
                            validate_snapshot_observation(req.venue, &obs, 5000).ok()?;
                            proof_time = obs.response_ts_ms.max(now_ms);
                            Some(ProtectiveReduceContext {
                                independent_snapshot: obs.snapshot,
                                coupled_legs: Vec::new(),
                                max_snapshot_age_ms: 5000,
                                reason: "fresh authenticated account read after write fence".into(),
                            })
                        });
                    match ctx_opt {
                        Some(ref ctx) => {
                            match Self::build_protective_reduce_proof_from_context(
                                oms, &gw, &req, ctx, proof_time,
                            ) {
                                Ok(proof) => {
                                    gw.advance_sim_clock(now_ms);
                                    let res = gw.place_protective_reduce_order(&req, &proof);
                                    match &res {
                                        Ok(_) => {
                                            let _ = oms.storage_mut().record_risk_event(
                                                "PROTECTIVE_REDUCE_EXECUTED",
                                                &format!(
                                                    "venue={} sym={} cid={} qty={} reason={}",
                                                    req.venue,
                                                    req.symbol,
                                                    req.client_order_id,
                                                    req.qty,
                                                    proof.reason
                                                ),
                                                now_ms,
                                            );
                                        }
                                        Err(e) => {
                                            let _ = oms.storage_mut().record_risk_event(
                                                "PROTECTIVE_REDUCE_MANUAL_INTERVENTION_REQUIRED",
                                                &format!(
                                                    "venue={} sym={} cid={} err={e}",
                                                    req.venue, req.symbol, req.client_order_id
                                                ),
                                                now_ms,
                                            );
                                        }
                                    }
                                    res
                                }
                                Err(reason) => {
                                    let _ = oms.storage_mut().record_risk_event(
                                        "PROTECTIVE_REDUCE_MANUAL_INTERVENTION_REQUIRED",
                                        &format!(
                                            "venue={} sym={} cid={} err={reason}",
                                            req.venue, req.symbol, req.client_order_id
                                        ),
                                        now_ms,
                                    );
                                    Err(GatewayError::BusinessError(reason))
                                }
                            }
                        }
                        None => {
                            let reason = "PROTECTIVE_REDUCE_MANUAL_INTERVENTION_REQUIRED: missing verified independent snapshot context".to_string();
                            let _ = oms.storage_mut().record_risk_event(
                                "PROTECTIVE_REDUCE_MANUAL_INTERVENTION_REQUIRED",
                                &format!(
                                    "venue={} sym={} cid={} err={reason}",
                                    req.venue, req.symbol, req.client_order_id
                                ),
                                now_ms,
                            );
                            Err(GatewayError::BusinessError(reason))
                        }
                    }
                } else {
                    let _ = oms.storage_mut().record_risk_event(
                        "ORDER_BLOCKED_BY_UNCERTAIN_WRITE_FENCE",
                        &format!(
                            "venue={} sym={} cid={} role={:?} reduce_only={}",
                            req.venue, req.symbol, req.client_order_id, req.role, req.reduce_only
                        ),
                        now_ms,
                    );
                    Err(GatewayError::BusinessError(msg.clone()))
                }
            }
            other => other,
        };

        match dispatch_res {
            Ok(receipt) => {
                self.handle_place_receipt(oms, market, &req, receipt, risk_halted, now_ms)?;
            }
            Err(GatewayError::RateLimited {
                retry_after_ms,
                message,
            }) => {
                let wait = self.compute_place_backoff_ms(1, retry_after_ms);
                self.venue_place_backoff_until_ms
                    .insert(req.venue, now_ms.saturating_add(wait));
                let reduce_wait = self.compute_reduce_backoff_ms(1, retry_after_ms);
                self.venue_reduce_backoff_until_ms
                    .insert(req.venue, now_ms.saturating_add(reduce_wait));
                let report = OrderReport {
                    venue: req.venue,
                    client_order_id: req.client_order_id,
                    exchange_order_id: None,
                    status: OrderStatus::Rejected,
                    cum_filled_qty: Qty::ZERO,
                    avg_fill_px: Price::ZERO,
                    fee_status: FeeStatus::ConfirmedZero,
                    ts_ms: now_ms,
                    ts_precision: Default::default(),
                    reason: Some(message),
                };
                self.process_order_report(oms, market, &report, risk_halted, now_ms)?;
            }
            Err(GatewayError::BusinessError(msg)) => {
                let is_local_fence_reject = msg.contains("UNCERTAIN_WRITE_PENDING_OR_CANCEL_ONLY")
                    || msg.contains("WRITER_FENCE_REJECTED")
                    || msg.contains("PROTECTIVE_REDUCE_")
                    || msg.contains("DUPLICATE_WRITE_OP_REJECTED");
                let lower = msg.to_ascii_lowercase();
                if !is_local_fence_reject
                    && (lower.contains("timeout")
                        || lower.contains("unknown")
                        || lower.contains("pending"))
                {
                    oms.mark_order_unknown(&req.client_order_id, &msg, now_ms)?;
                } else {
                    let wait = if self.live_execution && msg == "ondo:post_only_has_match" {
                        5_000
                    } else if self.live_execution && req.reduce_only && is_local_fence_reject {
                        15_000
                    } else {
                        self.compute_backoff_ms(0, None)
                    };
                    self.pair_reject_backoff_until_ms.insert(
                        (pair_id_for_backoff, req.venue),
                        now_ms.saturating_add(wait),
                    );
                    let report = OrderReport {
                        venue: req.venue,
                        client_order_id: req.client_order_id,
                        exchange_order_id: None,
                        status: OrderStatus::Rejected,
                        cum_filled_qty: Qty::ZERO,
                        avg_fill_px: Price::ZERO,
                        fee_status: FeeStatus::ConfirmedZero,
                        ts_ms: now_ms,
                        ts_precision: Default::default(),
                        reason: Some(msg),
                    };
                    self.process_order_report(oms, market, &report, risk_halted, now_ms)?;
                }
            }
            Err(GatewayError::TimeoutUnknown(msg))
            | Err(GatewayError::Transport(msg))
            | Err(GatewayError::Malformed(msg)) => {
                oms.mark_order_unknown(&req.client_order_id, &msg, now_ms)?;
            }
        }
        Ok(())
    }

    /// Unified report entry point (Place ACK, Cancel ACK, Poll, WS push).
    pub fn process_order_report(
        &mut self,
        oms: &mut SingleWriterOms,
        market: &MarketState,
        report: &OrderReport,
        risk_halted: bool,
        now_ms: i64,
    ) -> Result<Option<OmsReportResult>, CoreError> {
        self.process_observation(oms, market, report, risk_halted, now_ms, None)
    }

    pub(crate) fn process_observation(
        &mut self,
        oms: &mut SingleWriterOms,
        market: &MarketState,
        report: &OrderReport,
        risk_halted: bool,
        now_ms: i64,
        observations: Option<(Vec<FillRecord>, String, bool)>,
    ) -> Result<Option<OmsReportResult>, CoreError> {
        let Some(res) = oms.apply_observation(report, now_ms, observations)? else {
            return Ok(None);
        };
        if res.outcome.newly_terminal || !res.outcome.still_active {
            self.last_not_found_verify_ms.remove(&res.client_order_id);
        }
        if let Some(ref repl) = res.replaced_executions {
            self.pending_ledger_replacements.push(repl.clone());
        } else if let Some(ref execution) = res.execution {
            self.pending_ledger_fills.push(execution.clone());
        }

        // If a HARD anomaly occurred (e.g. Overfill, OrderIdMismatch, FillQtyRegression,
        // ZeroQtyFilled, StatusQtyContradiction, or downgraded CONTRADICTORY_STATUS_QTY),
        // cancel any remaining risk-increasing orders on this pair and NEVER auto-hedge!
        let has_hard_anomaly = res
            .outcome
            .anomalies
            .iter()
            .any(|a| a.is_hard_reconcile_blocker())
            || (report.status == OrderStatus::Unknown
                && report
                    .reason
                    .as_deref()
                    .is_some_and(|r| r.starts_with("CONTRADICTORY_STATUS_QTY:")));
        if has_hard_anomaly {
            let to_cancel: Vec<String> = oms
                .active_orders_for_pair(&res.pair_id)
                .into_iter()
                .filter(|o| {
                    o.role.is_risk_increasing()
                        && !o.reduce_only
                        && o.client_order_id != res.client_order_id
                })
                .map(|o| o.client_order_id.clone())
                .collect();
            for cid in to_cancel {
                let _ = self.request_cancel(
                    oms,
                    market,
                    &cid,
                    "hard_order_anomaly_cancel_remainder",
                    risk_halted,
                    now_ms,
                )?;
            }
            return Ok(Some(res));
        }

        if report.status == OrderStatus::Rejected {
            if let Some(ord) = oms.order(&res.client_order_id) {
                let strat_id = if !ord.strategy_instance_id.trim().is_empty() {
                    ord.strategy_instance_id.clone()
                } else {
                    oms.position(&res.pair_id)
                        .map(|p| p.strategy_instance_id.clone())
                        .unwrap_or_default()
                };
                self.pending_order_rejections
                    .push(crate::strategies::StrategyRejection {
                        strategy_instance_id: strat_id,
                        pair_id: Some(res.pair_id.clone()),
                        symbol: Some(ord.symbol.clone()),
                        client_order_id: Some(res.client_order_id.clone()),
                        intent_kind: format!("{:?}", res.role),
                        stage: crate::strategies::StrategyRejectionStage::ExecutionRejected,
                        reason: report
                            .reason
                            .clone()
                            .unwrap_or_else(|| format!("exchange_rejected:{:?}", res.role)),
                        ts_ms: now_ms,
                    });
            }
        }

        // If HedgeTaker was explicitly rejected, log risk event and cancel any remaining EntryMaker.
        if res.role == OrderRole::HedgeTaker && report.status == OrderStatus::Rejected {
            let _ = oms.storage_mut().record_risk_event(
                "HEDGE_REJECTED",
                &format!("pair={} cid={}", res.pair_id, res.client_order_id),
                now_ms,
            );
            let makers: Vec<String> = oms
                .active_orders_for_pair(&res.pair_id)
                .into_iter()
                .filter(|o| o.role == OrderRole::EntryMaker)
                .map(|o| o.client_order_id.clone())
                .collect();
            for mk_cid in makers {
                let _ = self.request_cancel(
                    oms,
                    market,
                    &mk_cid,
                    "hedge_rejected_cancel_maker",
                    risk_halted,
                    now_ms,
                )?;
            }
        }

        // Whenever a confirmed fill increment occurred:
        if res.outcome.delta_fill_qty.is_positive() {
            if res.late_exit_fill {
                // CRITICAL P0-2: Late fill on an order superseded by close/exit -> ONLY reduce_only!
                self.drive_closing_pairs(oms, market, now_ms)?;
            } else if res.role.is_risk_increasing() {
                if risk_halted {
                    oms.persist_close_intent(
                        &res.pair_id,
                        true,
                        "stop_loss_late_fill_reduce_only".into(),
                        now_ms,
                    )?;
                    self.drive_closing_pairs(oms, market, now_ms)?;
                } else if !self.defer_hedges && res.pending_hedge_qty.is_positive() {
                    self.drive_pending_hedges(oms, market, risk_halted, now_ms)?;
                }
            } else if res.role == OrderRole::CloseMaker {
                self.drive_closing_pairs(oms, market, now_ms)?;
            }
        }

        Ok(Some(res))
    }

    /// Cancel an order with exponential backoff and strict `PendingCancel` / `NotFound` dual-source verification.
    pub fn request_cancel(
        &mut self,
        oms: &mut SingleWriterOms,
        market: &MarketState,
        client_order_id: &str,
        reason: &str,
        risk_halted: bool,
        now_ms: i64,
    ) -> Result<bool, CoreError> {
        let Some(ord) = oms.order(client_order_id).cloned() else {
            return Ok(false);
        };
        if ord.status.is_terminal() {
            return Ok(true);
        }
        if now_ms < ord.cancel_backoff_until_ms {
            return Ok(false);
        }
        let ord_acct = ord.account_key();
        let Some(gw) = self.resolve_gateway_for_account(&ord_acct).cloned() else {
            return Ok(false);
        };

        // A retry must be justified by an actual open remainder. Keep
        // polling for terminal evidence even when cancel writes are suppressed.
        if self.live_execution && ord.venue == Venue::Bulk && ord.cancel_attempts > 0 {
            let live = gw.query_account_snapshot_observed(now_ms).ok().is_some_and(|obs| {
                validate_snapshot_observation(ord.venue, &obs, 5000).is_ok()
                    && gw.account_id().is_some() && obs.snapshot.account_id == gw.account_id()
                    && obs.snapshot.open_orders.iter().any(|o| o.symbol == ord.symbol
                        && o.side == ord.side && o.remaining_qty.is_positive()
                        && ord.exchange_order_id.as_ref() == Some(&o.exchange_order_id))
            });
            if !live {
                oms.update_cancel_state(&ord.client_order_id, true, false, ord.cancel_attempts,
                    now_ms.saturating_add(15_000), ord.cancel_not_found_clean_rounds, now_ms)?;
                return Ok(false);
            }
        }

        let req = CancelOrderRequest {
            venue: ord.venue,
            symbol: ord.symbol.clone(),
            client_order_id: ord.client_order_id.clone(),
            exchange_order_id: ord.exchange_order_id.clone(),
        };

        if self.live_execution && ord.role == OrderRole::EntryMaker && ord.cancel_attempts == 0 {
            let _ = oms.storage_mut().record_risk_event(
                "ENTRY_MAKER_CANCEL",
                &format!("cid={} symbol={} reason={} age_ms={}", ord.client_order_id,
                    ord.symbol, reason, now_ms.saturating_sub(ord.created_ms)),
                now_ms,
            );
        }
        let next_attempts = ord.cancel_attempts.saturating_add(1);
        gw.advance_sim_clock(now_ms);
        let cancel_res = match gw.cancel_order(&req) {
            Err(GatewayError::BusinessError(ref msg))
                if msg.contains("CANCEL_RETRY_LIVE_EVIDENCE_STALE")
                    || msg.contains("CANCEL_RETRY_REQUIRES_FRESH_LIVE_ORDER_EVIDENCE") =>
            {
                // Emergency/retry cancel hit an expired send-time live observation: perform ONE
                // immediate fresh query_order refresh so urgent risk cancels are never stalled
                // indefinitely, while still strictly refusing blind re-cancels without fresh proof.
                let qreq = OrderQueryRequest {
                    venue: ord.venue,
                    symbol: ord.symbol.clone(),
                    client_order_id: ord.client_order_id.clone(),
                    exchange_order_id: ord.exchange_order_id.clone(),
                };
                gw.advance_sim_clock(now_ms);
                match gw.query_order(&qreq) {
                    Ok(OrderQueryReceipt::Found(report)) => {
                        let now_ms = self.response_ms(now_ms);
                        if let Err(err_reason) =
                            Self::validate_query_report(&ord, &report, now_ms)
                        {
                            let _ = oms.storage_mut().record_risk_event(
                                "QUERY_REPORT_REJECTED",
                                &format!(
                                    "ctx=cancel_refresh venue={} cid={} {}",
                                    ord.venue, ord.client_order_id, err_reason
                                ),
                                now_ms,
                            );
                            Err(GatewayError::Malformed(err_reason))
                        } else if report.status.is_terminal() {
                            if let Err(sq_err) = validate_order_status_qty(
                                report.status,
                                report.cum_filled_qty,
                                Some(ord.qty),
                                report.avg_fill_px,
                                report.exchange_order_id.as_deref(),
                                true,
                            ) {
                                // Still feed credible partial fill through OMS so StatusQtyContradiction
                                // preserves the increment and locks order as Unknown (NEVER terminal)!
                                let _ = oms.storage_mut().record_risk_event(
                                    "QUERY_REPORT_CONTRADICTION",
                                    &format!(
                                        "ctx=cancel_refresh venue={} cid={} {}",
                                        ord.venue, ord.client_order_id, sq_err
                                    ),
                                    now_ms,
                                );
                                let _ = self.process_order_report(
                                    oms,
                                    market,
                                    &report,
                                    risk_halted,
                                    now_ms,
                                )?;
                                return Ok(false);
                            }
                            let res = self.process_order_report(
                                oms,
                                market,
                                &report,
                                risk_halted,
                                now_ms,
                            )?;
                            let actually_terminal = res
                                .map(|r| {
                                    !r.outcome.still_active
                                        && !r
                                            .outcome
                                            .anomalies
                                            .iter()
                                            .any(|a| a.is_hard_reconcile_blocker())
                                })
                                .unwrap_or(false);
                            return Ok(actually_terminal);
                        } else if matches!(
                            report.status,
                            OrderStatus::Resting | OrderStatus::PartiallyFilled
                        ) {
                            if let Err(sq_err) = validate_order_status_qty(
                                report.status,
                                report.cum_filled_qty,
                                Some(ord.qty),
                                report.avg_fill_px,
                                report.exchange_order_id.as_deref(),
                                false,
                            ) {
                                let _ = self.process_order_report(
                                    oms,
                                    market,
                                    &report,
                                    risk_halted,
                                    now_ms,
                                )?;
                                Err(GatewayError::Malformed(sq_err))
                            } else {
                                self.process_order_report(
                                    oms,
                                    market,
                                    &report,
                                    risk_halted,
                                    now_ms,
                                )?;
                                gw.advance_sim_clock(now_ms);
                                gw.cancel_order(&req)
                            }
                        } else {
                            let _ = self.process_order_report(
                                oms,
                                market,
                                &report,
                                risk_halted,
                                now_ms,
                            )?;
                            Err(GatewayError::BusinessError(msg.clone()))
                        }
                    }
                    _ => Err(GatewayError::BusinessError(msg.clone())),
                }
            }
            other => other,
        };
        match cancel_res {
            Ok(receipt) => self.handle_cancel_receipt(
                oms,
                market,
                &ord,
                receipt,
                next_attempts,
                reason,
                risk_halted,
                now_ms,
            ),
            Err(GatewayError::RateLimited { retry_after_ms, .. }) => {
                let backoff =
                    now_ms.saturating_add(self.compute_backoff_ms(next_attempts, retry_after_ms));
                oms.update_cancel_state(
                    &ord.client_order_id,
                    true,
                    false,
                    next_attempts,
                    backoff,
                    0,
                    now_ms,
                )?;
                Ok(false)
            }
            Err(GatewayError::TimeoutUnknown(_))
            | Err(GatewayError::Transport(_))
            | Err(GatewayError::BusinessError(_))
            | Err(GatewayError::Malformed(_)) => {
                let backoff = now_ms.saturating_add(self.compute_backoff_ms(next_attempts, None));
                oms.update_cancel_state(
                    &ord.client_order_id,
                    true,
                    false,
                    next_attempts,
                    backoff,
                    0,
                    now_ms,
                )?;
                Ok(false)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn handle_cancel_receipt(
        &mut self,
        oms: &mut SingleWriterOms,
        market: &MarketState,
        ord: &TrackedOrder,
        receipt: CancelOrderReceipt,
        attempts: u32,
        reason: &str,
        risk_halted: bool,
        now_ms: i64,
    ) -> Result<bool, CoreError> {
        match receipt {
            CancelOrderReceipt::ConfirmedCancelled {
                cum_filled_qty,
                avg_fill_px,
                fee_status,
            } => {
                let final_qty = cum_filled_qty.unwrap_or(ord.cum_filled_qty);
                let final_px = avg_fill_px.unwrap_or(ord.price);
                let report = OrderReport {
                    venue: ord.venue,
                    client_order_id: ord.client_order_id.clone(),
                    exchange_order_id: ord.exchange_order_id.clone(),
                    status: OrderStatus::Cancelled,
                    cum_filled_qty: final_qty,
                    avg_fill_px: final_px,
                    fee_status,
                    ts_ms: now_ms,
                    ts_precision: Default::default(),
                    reason: Some(reason.to_string()),
                };
                let res = self.process_order_report(oms, market, &report, risk_halted, now_ms)?;
                let actually_terminal = res
                    .map(|r| {
                        !r.outcome.still_active
                            && !r
                                .outcome
                                .anomalies
                                .iter()
                                .any(|a| a.is_hard_reconcile_blocker())
                    })
                    .unwrap_or(false);
                Ok(actually_terminal)
            }
            CancelOrderReceipt::AlreadyFilled {
                cum_filled_qty,
                avg_fill_px,
                fee_status,
            } => {
                let report = OrderReport {
                    venue: ord.venue,
                    client_order_id: ord.client_order_id.clone(),
                    exchange_order_id: ord.exchange_order_id.clone(),
                    status: OrderStatus::Filled,
                    cum_filled_qty,
                    avg_fill_px,
                    fee_status,
                    ts_ms: now_ms,
                    ts_precision: Default::default(),
                    reason: Some("cancel_already_filled".into()),
                };
                let res = self.process_order_report(oms, market, &report, risk_halted, now_ms)?;
                let actually_terminal = res
                    .map(|r| {
                        !r.outcome.still_active
                            && !r
                                .outcome
                                .anomalies
                                .iter()
                                .any(|a| a.is_hard_reconcile_blocker())
                    })
                    .unwrap_or(false);
                Ok(actually_terminal)
            }
            CancelOrderReceipt::PendingCancel { .. } => {
                let backoff = now_ms.saturating_add(self.compute_backoff_ms(attempts, None));
                oms.update_cancel_state(
                    &ord.client_order_id,
                    true,
                    true,
                    attempts,
                    backoff,
                    0,
                    now_ms,
                )?;
                Ok(false)
            }
            CancelOrderReceipt::NotFound { .. } => {
                let backoff = now_ms.saturating_add(self.compute_backoff_ms(attempts, None));
                oms.update_cancel_state(
                    &ord.client_order_id,
                    true,
                    false,
                    attempts,
                    backoff,
                    ord.cancel_not_found_clean_rounds,
                    now_ms,
                )?;
                self.verify_not_found_dual_source(
                    oms,
                    market,
                    &ord.client_order_id,
                    risk_halted,
                    now_ms,
                )
            }
            CancelOrderReceipt::Rejected { .. } => {
                let backoff = now_ms.saturating_add(self.compute_backoff_ms(attempts, None));
                oms.update_cancel_state(
                    &ord.client_order_id,
                    true,
                    false,
                    attempts,
                    backoff,
                    0,
                    now_ms,
                )?;
                Ok(false)
            }
        }
    }

    pub fn verify_not_found_dual_source(
        &mut self,
        oms: &mut SingleWriterOms,
        market: &MarketState,
        client_order_id: &str,
        risk_halted: bool,
        now_ms: i64,
    ) -> Result<bool, CoreError> {
        let Some(ord) = oms.order(client_order_id).cloned() else {
            return Ok(false);
        };
        if ord.status.is_terminal() {
            return Ok(true);
        }
        // Prevent accumulating two clean rounds inside the same tick/timestamp!
        if self.last_not_found_verify_ms.get(client_order_id).copied() == Some(now_ms) {
            return Ok(false);
        }
        self.last_not_found_verify_ms
            .insert(client_order_id.to_string(), now_ms);

        let ord_acct = ord.account_key();
        let Some(gw) = self.resolve_gateway_for_account(&ord_acct).cloned() else {
            return Ok(false);
        };

        let qreq = OrderQueryRequest {
            venue: ord.venue,
            symbol: ord.symbol.clone(),
            client_order_id: ord.client_order_id.clone(),
            exchange_order_id: ord.exchange_order_id.clone(),
        };
        gw.advance_sim_clock(now_ms);
        match gw.query_order(&qreq) {
            Ok(OrderQueryReceipt::Found(report)) => {
                let now_ms = self.response_ms(now_ms);
                if let Err(err_reason) = Self::validate_query_report(&ord, &report, now_ms) {
                    let _ = oms.storage_mut().record_risk_event(
                        "QUERY_REPORT_REJECTED",
                        &format!(
                            "ctx=not_found_verify venue={} cid={} {}",
                            ord.venue, ord.client_order_id, err_reason
                        ),
                        now_ms,
                    );
                    oms.update_cancel_state(
                        &ord.client_order_id,
                        true,
                        false,
                        ord.cancel_attempts,
                        ord.cancel_backoff_until_ms,
                        0,
                        now_ms,
                    )?;
                    return Ok(false);
                }
                let is_live = report.status.is_active();
                let res = self.process_order_report(oms, market, &report, risk_halted, now_ms)?;
                if is_live {
                    oms.update_cancel_state(
                        &ord.client_order_id,
                        ord.cancel_requested,
                        report.status == OrderStatus::PendingCancel,
                        ord.cancel_attempts,
                        ord.cancel_backoff_until_ms,
                        0,
                        now_ms,
                    )?;
                    return Ok(false);
                }
                return Ok(res
                    .map(|r| {
                        !r.outcome.still_active
                            && !r
                                .outcome
                                .anomalies
                                .iter()
                                .any(|a| a.is_hard_reconcile_blocker())
                    })
                    .unwrap_or(false));
            }
            Ok(OrderQueryReceipt::Unknown(_)) | Err(_) => {
                oms.update_cancel_state(
                    &ord.client_order_id,
                    true,
                    false,
                    ord.cancel_attempts,
                    ord.cancel_backoff_until_ms,
                    0,
                    now_ms,
                )?;
                return Ok(false);
            }
            Ok(OrderQueryReceipt::NotFound) => {}
        }

        gw.advance_sim_clock(now_ms);
        let snap = match gw.query_account_snapshot_observed(now_ms) {
            Ok(obs) => match validate_snapshot_observation(ord.venue, &obs, 5_000) {
                Ok(()) => obs.snapshot,
                Err(clock_err) => {
                    oms.record_snapshot_failure(ord.venue, &clock_err, obs.response_ts_ms)?;
                    return Ok(false);
                }
            },
            Err(e) => {
                oms.record_snapshot_failure(ord.venue, &e.to_string(), now_ms)?;
                oms.update_cancel_state(
                    &ord.client_order_id,
                    true,
                    false,
                    ord.cancel_attempts,
                    ord.cancel_backoff_until_ms,
                    0,
                    now_ms,
                )?;
                return Ok(false);
            }
        };

        let seen_open = snap.open_orders.iter().any(|o| {
            o.client_order_id.as_deref() == Some(ord.client_order_id.as_str())
                || o.client_order_id
                    .as_deref()
                    .is_some_and(|c| oms.matches_lighter_client_order_index(&ord, c))
                || ord
                    .exchange_order_id
                    .as_deref()
                    .map(|oid| !oid.trim().is_empty() && oid == o.exchange_order_id)
                    .unwrap_or(false)
        });
        if seen_open {
            oms.update_cancel_state(
                &ord.client_order_id,
                true,
                false,
                ord.cancel_attempts,
                ord.cancel_backoff_until_ms,
                0,
                now_ms,
            )?;
            return Ok(false);
        }

        let mut expected_sym_pos = SignedQty::ZERO;
        for pos in oms.positions().values() {
            if pos.symbol == ord.symbol {
                if pos.long_venue == ord.venue && pos.long_account_key() == ord_acct {
                    expected_sym_pos = expected_sym_pos + pos.long_qty.to_signed();
                }
                if pos.short_venue == ord.venue && pos.short_account_key() == ord_acct {
                    expected_sym_pos = expected_sym_pos - pos.short_qty.to_signed();
                }
            }
        }
        let actual_sym_pos = snap
            .positions
            .iter()
            .find(|(s, _)| s == &ord.symbol)
            .map(|(_, q)| *q)
            .unwrap_or(SignedQty::ZERO);

        if actual_sym_pos != expected_sym_pos {
            oms.reconcile_venue_snapshot_for_account(&ord_acct, &snap, now_ms)?;
            oms.update_cancel_state(
                &ord.client_order_id,
                true,
                false,
                ord.cancel_attempts,
                ord.cancel_backoff_until_ms,
                0,
                now_ms,
            )?;
            return Ok(false);
        }

        let new_clean_rounds = ord.cancel_not_found_clean_rounds.saturating_add(1);
        if new_clean_rounds >= self.cfg.not_found_clean_rounds_required {
            let report = OrderReport {
                venue: ord.venue,
                client_order_id: ord.client_order_id.clone(),
                exchange_order_id: ord.exchange_order_id.clone(),
                status: OrderStatus::Cancelled,
                cum_filled_qty: ord.cum_filled_qty,
                avg_fill_px: ord.price,
                fee_status: ord.fee_status,
                ts_ms: now_ms,
                ts_precision: Default::default(),
                reason: Some("not_found_dual_source_verified".into()),
            };
            self.process_order_report(oms, market, &report, risk_halted, now_ms)?;
            Ok(true)
        } else {
            oms.update_cancel_state(
                &ord.client_order_id,
                true,
                false,
                ord.cancel_attempts,
                ord.cancel_backoff_until_ms,
                new_clean_rounds,
                now_ms,
            )?;
            Ok(false)
        }
    }

    /// Actively poll all non-terminal orders and enforce timeouts / pending cancel retries.
    pub fn poll_active_orders(
        &mut self,
        oms: &mut SingleWriterOms,
        market: &MarketState,
        risk_halted: bool,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        let active_cids: Vec<String> = oms
            .active_orders()
            .into_iter()
            .map(|o| o.client_order_id.clone())
            .collect();

        for cid in active_cids {
            let Some(ord) = oms.order(&cid).cloned() else {
                continue;
            };
            if ord.status.is_terminal() {
                continue;
            }
            let ord_acct = ord.account_key();
            let Some(gw) = self.resolve_gateway_for_account(&ord_acct).cloned() else {
                continue;
            };

            let qreq = OrderQueryRequest {
                venue: ord.venue,
                symbol: ord.symbol.clone(),
                client_order_id: ord.client_order_id.clone(),
                exchange_order_id: ord.exchange_order_id.clone(),
            };

            let mut ran_not_found_verify = false;
            gw.advance_sim_clock(now_ms);
            match gw.query_order(&qreq) {
                Ok(OrderQueryReceipt::Found(report)) => {
                    let now_ms = self.response_ms(now_ms);
                    // History reports the original cancellation event time. A fresh account
                    // read can corroborate a terminal remainder, never a new execution.
                    let mut report = report;
                    if self.live_execution
                        && ord.venue == Venue::Bulk
                        && ord.cancel_requested
                        && report.status == OrderStatus::Cancelled
                        && report.ts_ms >= ord.created_ms
                        && report.ts_ms <= now_ms
                        && ord.exchange_order_id.is_some()
                        && report.exchange_order_id == ord.exchange_order_id
                        && report.cum_filled_qty == ord.cum_filled_qty
                        && ord.cum_filled_qty.is_positive()
                        && report.avg_fill_px == ord.last_reported_avg_px
                        && Self::validate_query_report(&ord, &report, now_ms).is_err()
                    {
                        if let Ok(obs) = gw.query_account_snapshot_observed(now_ms) {
                            if validate_snapshot_observation(ord.venue, &obs, 5000).is_ok()
                                && gw.account_id().is_some()
                                && obs.snapshot.account_id == gw.account_id()
                                && obs
                                    .snapshot
                                    .open_orders
                                    .iter()
                                    .all(|o| o.symbol != ord.symbol)
                                && oms.reconcile_venue_snapshot_for_account(
                                    &ord_acct,
                                    &obs.snapshot,
                                    obs.response_ts_ms,
                                )?
                            {
                                report.ts_ms = now_ms;
                            }
                        }
                    }
                    if Self::duplicate_bulk_quote(&ord, &report, now_ms) {
                        // Leave timers and the rest of the polling cycle untouched.
                    } else if let Err(err_reason) = Self::validate_query_report(&ord, &report, now_ms) {
                        let _ = oms.storage_mut().record_risk_event(
                            "QUERY_REPORT_REJECTED",
                            &format!(
                                "ctx=poll_active venue={} cid={} {}",
                                ord.venue, ord.client_order_id, err_reason
                            ),
                            now_ms,
                        );
                    } else {
                        self.process_order_report(oms, market, &report, risk_halted, now_ms)?;
                    }
                }
                Ok(OrderQueryReceipt::NotFound) => {
                    if ord.cancel_requested || ord.is_receiptless() || ord.status.is_uncertain() {
                        ran_not_found_verify = true;
                        let _ = self.verify_not_found_dual_source(
                            oms,
                            market,
                            &cid,
                            risk_halted,
                            now_ms,
                        )?;
                    }
                }
                Ok(OrderQueryReceipt::Unknown(_)) | Err(_) => {
                    if ord.cancel_not_found_clean_rounds > 0 {
                        let _ = oms.update_cancel_state(
                            &cid,
                            ord.cancel_requested,
                            ord.status == OrderStatus::PendingCancel,
                            ord.cancel_attempts,
                            ord.cancel_backoff_until_ms,
                            0,
                            now_ms,
                        );
                    }
                }
            }

            if ran_not_found_verify {
                continue;
            }

            let Some(ord_after) = oms.order(&cid).cloned() else {
                continue;
            };
            if ord_after.status.is_terminal() {
                continue;
            }

            if ord_after.role == OrderRole::CloseMaker && !ord_after.cancel_requested {
                let age = now_ms.saturating_sub(ord_after.created_ms);
                let touch = market.check_book_usable(ord_after.venue, &ord_after.symbol, now_ms)
                    .ok().and_then(|b| if ord_after.side == Side::Buy { b.best_bid() } else { b.best_ask() });
                if touch.is_some_and(|px| reprice_close(age, px, ord_after.price)) {
                    self.request_cancel(oms, market, &cid, "maker_exit_reprice", true, now_ms)?;
                }
                continue;
            }
            // Preserve queue priority at the touch, with a finite stale quote bound.
            let age = now_ms.saturating_sub(ord_after.created_ms);
            let moved = || {
                market
                    .check_book_usable(ord_after.venue, &ord_after.symbol, now_ms)
                    .ok()
                    .and_then(|b| {
                        if ord_after.side == Side::Buy {
                            b.best_bid()
                        } else {
                            b.best_ask()
                        }
                    })
                    .and_then(|px| px.bps_diff_from(ord_after.price))
                    .is_none_or(|d| d.abs() >= Bps::from_int(3))
            };
            let timed_out_maker = ord_after.role == OrderRole::EntryMaker
                && age >= self.cfg.maker_quote_timeout_ms
                && (!self.live_execution || age >= 120_000 || (age >= 30_000 && moved()));

            if ord_after.cancel_requested || timed_out_maker {
                let reason = if timed_out_maker {
                    "maker_quote_timeout"
                } else {
                    "retry_pending_cancel"
                };
                let _ = self.request_cancel(oms, market, &cid, reason, risk_halted, now_ms)?;
            }
        }
        Ok(())
    }

    fn carryable(p: &PairPosition, m: &MarketState, now: i64) -> bool {
        let q = p.imbalance_qty();
        if !q.is_positive()
            || p.pending_hedge_qty != q
            || p.close_intent_active
            || p.reduction_only
            || p.state == PairState::ReconcileRequired
            || q.raw() as i128 * 10 > p.long_qty.min(p.short_qty).raw() as i128
        {
            return false;
        }
        let Some(v) = p.pending_hedge_venue else {
            return false;
        };
        let Some(step) = m.known_step_size(v, &p.symbol).filter(|s| s.is_positive()) else {
            return false;
        };
        let Some(px) = m
            .book_raw(v, &p.symbol)
            .and_then(|b| b.mid())
            .filter(|x| x.is_positive())
        else {
            return false;
        };
        let units = q.quantize_floor(step);
        let mark = m.valuation_price(v, &p.symbol, now).unwrap_or(px).max(px);
        mark.mul_qty(q) <= Usd::from_dollars(6)
            && (units.is_zero()
                || m.known_min_qty(v, &p.symbol).is_some_and(|x| units < x)
                || m.known_min_notional(v, &p.symbol)
                    .is_some_and(|x| px.mul_qty(units) < x))
    }

    /// Drive incremental hedging for any pair with `pending_hedge_qty > 0`.
    ///
    /// Hard safety gates (P0-1, P0-4, P1-9):
    /// - NEVER hedges when `oms.has_hard_reconcile_locks()` is true (e.g. `AccountPositionMismatch`,
    ///   `OrderAnomaly`, `UntrackedOpenOrder`, `SnapshotFailed`, `UnknownOrder`)!
    /// - NEVER double-hedges if an active/unknown hedge order is already in flight!
    /// - NEVER opens a new risk leg when `risk_halted` — converts to `reduce_only` close!
    /// - NEVER sends a hedge on a stale/disconnected/quarantined book!
    /// - Respects strategy `pending_hedge_limit_px` and `cfg.max_unhedged_usd` cap!
    pub fn drive_pending_hedges(
        &mut self,
        oms: &mut SingleWriterOms,
        market: &MarketState,
        risk_halted: bool,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        let pair_ids: Vec<String> = oms
            .positions()
            .values()
            .filter(|p| p.pending_hedge_qty.is_positive() && !p.close_intent_active)
            .map(|p| p.pair_id.clone())
            .collect();

        for pid in pair_ids {
            let Some(pos) = oms.position(&pid).cloned() else {
                continue;
            };
            if pos.pending_hedge_qty.is_zero() || pos.close_intent_active {
                continue;
            }

            if oms.active_orders_for_pair(&pid).iter().any(|o| o.reduce_only) {
                continue;
            }
            if !self.pair_ready(&pos) {
                continue;
            }
            // Guard 1 (Phase 3): Compute exact hedge shortfall from confirmed cumulative fills,
            // confirmed hedged qty, and ALL unconfirmed in-flight hedge orders (`Unknown`,
            // `PendingSubmit`, `Submitted`, `Resting`, `PartiallyFilled`, `PendingCancel`).
            let Some(shortfall) = oms.compute_net_hedge_shortfall(&pid) else {
                continue;
            };
            if shortfall.net_uncovered_qty.is_zero() || oms.has_inflight_hedge(&pid) {
                if shortfall.has_unknown_inflight_hedge {
                    let _ = oms.storage_mut().record_risk_event(
                        "HEDGE_DEFERRED_UNKNOWN_INFLIGHT",
                        &format!(
                            "pair={} confirmed_leading={} confirmed_hedged={} inflight_unconfirmed={} net_uncovered={}",
                            pid,
                            shortfall.confirmed_leading_qty,
                            shortfall.confirmed_hedged_qty,
                            shortfall.inflight_unconfirmed_hedge_qty,
                            shortfall.net_uncovered_qty
                        ),
                        now_ms,
                    );
                }
                continue;
            }

            // Guard 2: Risk halted -> convert to reduce_only close instead of opening hedge leg!
            if risk_halted {
                oms.persist_close_intent(&pid, true, "risk_halted_reduce_unhedged".into(), now_ms)?;
                continue;
            }

            // Guard 3 (CRITICAL P0-1): Hard reconcile locks concerning THIS pair's venues & symbol
            // MUST block automated non-reduce hedging until snapshot reconciliation clears them,
            // while locks on unrelated venues/symbols must NOT leave healthy pairs naked.
            if oms.has_hard_reconcile_lock_for_pair(&pos) {
                let _ = oms.storage_mut().record_risk_event(
                    "HEDGE_BLOCKED_BY_RECONCILE_LOCK",
                    &format!("pair={} pending_qty={}", pid, pos.pending_hedge_qty),
                    now_ms,
                );
                continue;
            }

            let (Some(hedge_venue), Some(hedge_side)) =
                (pos.pending_hedge_venue, pos.pending_hedge_side)
            else {
                continue;
            };

            if Self::carryable(&pos, market, now_ms) {
                oms.carry_hedge_dust(&pid, now_ms)?;
                continue;
            }
            let hedge_acct = pos
                .account_for_venue(hedge_venue)
                .unwrap_or_else(|| self.default_account_for_venue(hedge_venue));
            let Some(hedge_gw) = self.resolve_gateway_for_account(&hedge_acct).cloned() else {
                continue;
            };
            if !hedge_gw.ready() || (self.live_execution && hedge_gw.ordinary_write_blocked()) {
                continue;
            }
            if [pos.long_venue, pos.short_venue]
                .iter()
                .any(|v| market.check_book_usable(*v, &pos.symbol, now_ms).is_err())
            {
                continue;
            }
            // Guard 3b (CRITICAL P0): Before dispatching any non-reduce hedge on `hedge_venue`,
            // verify the hedge venue's live account snapshot (positions + open orders). If there is
            // any discrepancy (e.g. already externally hedged/closed) or snapshot error, lock OMS
            // immediately and NEVER double-sell / over-hedge!
            hedge_gw.advance_sim_clock(now_ms);
            match hedge_gw.query_account_snapshot_observed(now_ms) {
                Ok(obs) => {
                    let clock_ok = validate_snapshot_observation(hedge_venue, &obs, 5_000);
                    let acct_ok = hedge_gw.account_id().is_none_or(|exp| {
                        obs.snapshot.account_id.as_deref() == Some(exp.as_str())
                    });
                    if clock_ok.is_ok() && acct_ok {
                        let clean = oms.reconcile_venue_snapshot_for_account(
                            &hedge_acct,
                            &obs.snapshot,
                            obs.response_ts_ms,
                        )?;
                        if !clean || oms.has_hard_reconcile_lock_for_pair(&pos) {
                            let _ = oms.storage_mut().record_risk_event(
                                "HEDGE_BLOCKED_BY_PRE_HEDGE_RECONCILE",
                                &format!(
                                    "pair={} venue={} pending_qty={}",
                                    pid, hedge_venue, pos.pending_hedge_qty
                                ),
                                obs.response_ts_ms,
                            );
                            continue;
                        }
                    } else {
                        let detail = match clock_ok {
                            Err(err) => format!("pre-hedge {err}"),
                            Ok(()) => "mismatched-account pre-hedge snapshot".into(),
                        };
                        oms.record_snapshot_failure(hedge_venue, &detail, obs.response_ts_ms)?;
                        continue;
                    }
                }
                Err(e) => {
                    oms.record_snapshot_failure(
                        hedge_venue,
                        &format!("pre-hedge snapshot failed: {e}"),
                        now_ms,
                    )?;
                    continue;
                }
            }
            // Guard 4: Require fresh, connected, non-quarantined book on hedge venue!
            let Ok(book) = market.check_book_usable(hedge_venue, &pos.symbol, now_ms) else {
                let _ = oms.storage_mut().record_risk_event(
                    "STALE_OR_DISCONNECTED_BOOK_HEDGE_DEFERRED",
                    &format!(
                        "pair={} venue={} sym={} pending_qty={}",
                        pid, hedge_venue, pos.symbol, pos.pending_hedge_qty
                    ),
                    now_ms,
                );
                continue;
            };

            // Quantize exact uncovered hedge quantity (`confirmed_leading - confirmed_hedged - inflight_unconfirmed`)
            // to hedge venue's step_size (handles sub-step partial Maker fills!).
            let mut hedge_qty = shortfall.net_uncovered_qty.min(pos.pending_hedge_qty);
            if let Some(step) = market.known_step_size(hedge_venue, &pos.symbol) {
                hedge_qty = hedge_qty.quantize_floor(step);
            }
            let min_qty = market
                .known_min_qty(hedge_venue, &pos.symbol)
                .unwrap_or(Qty::ZERO);
            if hedge_qty.is_zero() || hedge_qty < min_qty {
                let _ = oms.storage_mut().record_risk_event(
                    "HEDGE_SUB_STEP_OR_MIN_QTY_DEFERRED",
                    &format!(
                        "pair={} venue={} pending={} quantized={} min_qty={}",
                        pid, hedge_venue, pos.pending_hedge_qty, hedge_qty, min_qty
                    ),
                    now_ms,
                );
                self.try_trim_unhedgeable_residual(oms, market, &pos, now_ms)?;
                continue;
            }

            let (ref_bbo, raw_slip_px) = match hedge_side {
                Side::Buy => match book.best_ask() {
                    Some(ask) => (ask, ask.shift_bps(self.cfg.taker_max_slippage_bps)),
                    None => continue,
                },
                Side::Sell => match book.best_bid() {
                    Some(bid) => (bid, bid.shift_bps(-self.cfg.taker_max_slippage_bps)),
                    None => continue,
                },
            };
            let slip_limit_px = market.quantize_taker_limit_px(
                hedge_venue,
                &pos.symbol,
                hedge_side,
                ref_bbo,
                raw_slip_px,
            );

            // Honor strategy's `pending_hedge_limit_px` if stricter than default slippage cap!
            let raw_limit_px = match pos.pending_hedge_limit_px {
                Some(strat_px) if strat_px.is_positive() => match hedge_side {
                    Side::Buy => strat_px.min(slip_limit_px),
                    Side::Sell => strat_px.max(slip_limit_px),
                },
                _ => slip_limit_px,
            };
            let limit_px = match market.known_tick_size(hedge_venue, &pos.symbol) {
                Some(tick) => match hedge_side {
                    Side::Buy => raw_limit_px.quantize_floor(tick),
                    Side::Sell => raw_limit_px.quantize_ceil(tick),
                },
                None => raw_limit_px,
            };
            if !limit_px.is_positive() {
                continue;
            }

            if let Some(min_not) = market.known_min_notional(hedge_venue, &pos.symbol) {
                let est_notional = book.mid().unwrap_or(limit_px).mul_qty(hedge_qty);
                if est_notional < min_not {
                    let _ = oms.storage_mut().record_risk_event(
                        "HEDGE_BELOW_MIN_NOTIONAL_DEFERRED",
                        &format!(
                            "pair={} venue={} notional={} min_notional={}",
                            pid, hedge_venue, est_notional, min_not
                        ),
                        now_ms,
                    );
                    self.try_trim_unhedgeable_residual(oms, market, &pos, now_ms)?;
                    continue;
                }
            }

            // Guard 5: Telemetry warning if confirmed filled leg's notional drifted above `max_unhedged_usd`,
            // but NEVER refuse to hedge an already-filled confirmed leg (refusing preserves naked risk!).
            let hedge_notional = limit_px
                .max(book.mid().unwrap_or(limit_px))
                .mul_qty(hedge_qty);
            if hedge_notional > self.cfg.max_unhedged_usd {
                let _ = oms.storage_mut().record_risk_event(
                    "HEDGE_NOTIONAL_EXCEEDS_CAP",
                    &format!(
                        "pair={} notional={} cap={} action=hedging_confirmed_exposure",
                        pid, hedge_notional, self.cfg.max_unhedged_usd
                    ),
                    now_ms,
                );
            }

            let cid = oms.next_client_order_id("hedge", now_ms);
            let hedge_leg_id = pos.leg_id_for_venue(hedge_venue);
            let run_id = if self.current_run_id.is_empty() {
                pos.run_id.clone()
            } else {
                self.current_run_id.clone()
            };
            let hedge_ord = TrackedOrder::new_pending(
                cid,
                pid.clone(),
                hedge_venue,
                pos.symbol.clone(),
                hedge_side,
                OrderType::Ioc,
                OrderRole::HedgeTaker,
                false,
                limit_px,
                hedge_qty,
                now_ms,
            )?
            .with_ownership(
                pos.strategy_instance_id.clone(),
                run_id,
                hedge_leg_id,
                &hedge_acct,
                None,
            );

            self.submit_tracked_order(oms, market, None, hedge_ord, risk_halted, now_ms)?;
        }
        Ok(())
    }

    /// When a partial fill leaves a residual smaller than the hedge venue's `step_size` / `min_qty`
    /// or `min_notional`, trim ONLY that unhedgeable residual reduce-only on the exposed venue so
    /// the hedged portion stays intact instead of being flattened by `unhedged_timeout_ms`.
    fn try_trim_unhedgeable_residual(
        &mut self,
        oms: &mut SingleWriterOms,
        market: &MarketState,
        pos: &PairPosition,
        now_ms: i64,
    ) -> Result<bool, CoreError> {
        let (exposed_venue, reduce_side) = if pos.long_qty > pos.short_qty {
            (pos.long_venue, Side::Sell)
        } else if pos.short_qty > pos.long_qty {
            (pos.short_venue, Side::Buy)
        } else {
            return Ok(false);
        };
        if oms.has_hard_reconcile_lock_for_venue_symbol(exposed_venue, &pos.symbol) {
            return Ok(false);
        }
        // If an EntryMaker is still resting on this pair, wait briefly (up to half of
        // `unhedged_timeout_ms`) for follow-up partial fills to accumulate into a full hedge step
        // before trimming the sub-step residual on the exposed venue.
        let has_active_entry_maker = oms
            .active_orders_for_pair(&pos.pair_id)
            .iter()
            .any(|o| !o.reduce_only && o.role == OrderRole::EntryMaker);
        if has_active_entry_maker {
            let elapsed = pos
                .unhedged_since_ms
                .map(|since| now_ms.saturating_sub(since))
                .unwrap_or(0);
            if elapsed < self.cfg.unhedged_timeout_ms / 2 {
                return Ok(false);
            }
        }
        let exposed_acct = pos
            .account_for_venue(exposed_venue)
            .unwrap_or_else(|| self.default_account_for_venue(exposed_venue));
        if !self
            .resolve_gateway_for_account(&exposed_acct)
            .is_some_and(|g| g.ready())
        {
            return Ok(false);
        }
        let inflight = oms.inflight_reduce_qty(&pos.pair_id, exposed_venue, reduce_side);
        let remaining = pos.pending_hedge_qty.saturating_sub(inflight);
        if remaining.is_zero() {
            return Ok(false);
        }
        let Ok(book) = market.check_book_usable(exposed_venue, &pos.symbol, now_ms) else {
            return Ok(false);
        };
        let mut trim_qty = remaining;
        if let Some(step) = market.known_step_size(exposed_venue, &pos.symbol) {
            trim_qty = trim_qty.quantize_floor(step);
        }
        let min_qty = market
            .known_min_qty(exposed_venue, &pos.symbol)
            .unwrap_or(Qty::ZERO);
        if trim_qty.is_zero() || trim_qty < min_qty {
            return Ok(false);
        }
        let limit_px = match reduce_side {
            Side::Buy => match book.best_ask() {
                Some(ask) => market.quantize_taker_limit_px(
                    exposed_venue,
                    &pos.symbol,
                    Side::Buy,
                    ask,
                    ask.shift_bps(self.cfg.taker_max_slippage_bps),
                ),
                None => return Ok(false),
            },
            Side::Sell => match book.best_bid() {
                Some(bid) => market.quantize_taker_limit_px(
                    exposed_venue,
                    &pos.symbol,
                    Side::Sell,
                    bid,
                    bid.shift_bps(-self.cfg.taker_max_slippage_bps),
                ),
                None => return Ok(false),
            },
        };
        if !limit_px.is_positive() {
            return Ok(false);
        }
        if let Some(min_not) = market.known_min_notional(exposed_venue, &pos.symbol) {
            let est_notional = book.mid().unwrap_or(limit_px).mul_qty(trim_qty);
            if est_notional < min_not {
                return Ok(false);
            }
        }
        let cid = oms.next_client_order_id("trim", now_ms);
        let run_id = if self.current_run_id.is_empty() {
            pos.run_id.clone()
        } else {
            self.current_run_id.clone()
        };
        let trim_ord = TrackedOrder::new_pending(
            cid,
            pos.pair_id.clone(),
            exposed_venue,
            pos.symbol.clone(),
            reduce_side,
            OrderType::Ioc,
            OrderRole::ReduceOnly,
            true,
            limit_px,
            trim_qty,
            now_ms,
        )?
        .with_ownership(
            pos.strategy_instance_id.clone(),
            run_id,
            pos.leg_id_for_venue(exposed_venue),
            &exposed_acct,
            None,
        );
        let id = trim_ord.client_order_id.clone();
        self.submit_tracked_order(oms, market, None, trim_ord, true, now_ms)?;
        let Some(order) = oms.order(&id) else {
            return Ok(false);
        };
        let filled = order.cum_filled_qty;
        if filled.is_zero() {
            return Ok(order.status.is_active());
        }
        let _ = oms.storage_mut().record_risk_event(
            "HEDGE_UNHEDGEABLE_RESIDUAL_TRIMMED",
            &format!("pair={} venue={} side={:?} trim_qty={}", pos.pair_id, exposed_venue, reduce_side, filled),
            now_ms,
        );
        Ok(true)
    }

    /// Drive `reduce_only` closing orders for all pairs with `close_intent_active == true`.
    // Only change the current decision. Persisting an escalation would make it
    // survive a funding recovery or the end of the settlement window.
    fn exit_decision(&self, mut p: PairPosition, m: &MarketState, now: i64) -> PairPosition {
        if self.cfg.maker_exit_enabled && !p.close_urgent_ioc
            && self.cfg.hourly_settlement[p.long_venue.idx()]
            && self.cfg.hourly_settlement[p.short_venue.idx()]
            && in_settlement_window(now)
        {
            if let (Some(long), Some(short)) = (
                m.funding_fresh(p.long_venue, &p.symbol, now),
                m.funding_fresh(p.short_venue, &p.symbol, now),
            ) {
                p.close_urgent_ioc = short.rate_1h.raw() < long.rate_1h.raw();
            }
        }
        p
    }

    /// Supports both urgent concurrent IOC `CloseTaker` and passive `CloseMaker` (when `maker_exit_enabled` and non-urgent).
    pub fn drive_closing_pairs(
        &mut self,
        oms: &mut SingleWriterOms,
        market: &MarketState,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        let closing_ids: Vec<String> = oms
            .positions()
            .values()
            .filter(|p| p.close_intent_active && !p.is_confirmed_flat())
            .map(|p| p.pair_id.clone())
            .collect();

        let mut first_err: Option<CoreError> = None;
        for pid in closing_ids {
            let Some(pos) = oms.position(&pid).cloned().map(|p| self.exit_decision(p, market, now_ms)) else {
                continue;
            };

            // 1. Cancel any active non-reduce orders for this closing pair.
            let non_reduce: Vec<String> = oms
                .active_orders_for_pair(&pid)
                .into_iter()
                .filter(|o| !o.reduce_only)
                .map(|o| o.client_order_id.clone())
                .collect();
            for cid in non_reduce {
                if let Err(e) = self.request_cancel(
                    oms,
                    market,
                    &cid,
                    "closing_pair_cancel_risk_order",
                    true,
                    now_ms,
                ) {
                    first_err.get_or_insert(e);
                }
            }

            // Emergency takeover must wait for terminal cancel evidence. A cancel may itself
            // deliver fills and recursively drain the residual, so reload before sizing.
            if pos.close_urgent_ioc || !self.passive_ready(&pos, market, now_ms) {
                let makers: Vec<_> = oms
                    .active_orders_for_pair(&pid)
                    .into_iter()
                    .filter(|o| o.reduce_only && o.order_type == OrderType::Alo)
                    .map(|o| o.client_order_id.clone())
                    .collect();
                for cid in makers {
                    if let Err(e) = self.request_cancel(
                        oms,
                        market,
                        &cid,
                        "urgent_exit_takeover",
                        true,
                        now_ms,
                    ) {
                        first_err.get_or_insert(e);
                    }
                }
            }
            let Some(pos) = oms.position(&pid).cloned().map(|p| self.exit_decision(p, market, now_ms)) else {
                continue;
            };
            if !pos.close_intent_active {
                continue;
            }
            if pos.close_urgent_ioc
                && oms
                    .active_orders_for_pair(&pid)
                    .iter()
                    .any(|o| o.reduce_only && o.order_type == OrderType::Alo)
            {
                continue;
            }
            if !self.executable(&pos, market, now_ms)
                || (!pos.close_urgent_ioc && !self.passive_ready(&pos, market, now_ms))
            {
                if let Some((v, side, qty)) = self.protective_leg(&pos, market, now_ms) {
                    if let Err(e) = self.execute_reduce_leg(
                        oms,
                        market,
                        &pid,
                        v,
                        &pos.symbol,
                        side,
                        qty,
                        true,
                        now_ms,
                    ) {
                        first_err.get_or_insert(e);
                    }
                    continue;
                }
                let (v, side) = if pos.long_qty > pos.short_qty {
                    (pos.long_venue, Side::Sell)
                } else {
                    (pos.short_venue, Side::Buy)
                };
                if !self.gateway(v).is_some_and(|g| g.ready()) {
                    continue;
                }
                let qty = Self::outage_budget(oms, &pos, v, side);
                if let Err(e) = self.execute_reduce_leg(
                    oms,
                    market,
                    &pid,
                    v,
                    &pos.symbol,
                    side,
                    qty,
                    true,
                    now_ms,
                ) {
                    first_err.get_or_insert(e);
                }
                continue;
            }
            // A partial passive execution authorizes only the confirmed net difference.
            if !pos.close_urgent_ioc && self.cfg.maker_exit_enabled && pos.long_qty != pos.short_qty
            {
                let (venue, side) = if pos.long_qty > pos.short_qty {
                    (pos.long_venue, Side::Sell)
                } else {
                    (pos.short_venue, Side::Buy)
                };
                let gap = pos
                    .imbalance_qty()
                    .saturating_sub(oms.inflight_reduce_qty(&pid, venue, side));
                if let Err(e) = self.execute_reduce_leg(
                    oms,
                    market,
                    &pid,
                    venue,
                    &pos.symbol,
                    side,
                    gap,
                    true,
                    now_ms,
                ) {
                    first_err.get_or_insert(e);
                }
                continue;
            }
            // 2. Passive Maker-Taker exit path when non-urgent & `maker_exit_enabled` & paired!
            // Strictly driven by `venue_capabilities.allows_passive_reduce_maker(v)` (e.g. avoids
            // passive ALO Maker quotes on Lighter 300ms accounts and waits if neither allows).
            if !pos.close_urgent_ioc
                && self.cfg.maker_exit_enabled
                && pos.long_qty.is_positive()
                && pos.short_qty.is_positive()
                && pos.long_qty == pos.short_qty
            {
                let inflight_long = oms.inflight_reduce_qty(&pid, pos.long_venue, Side::Sell);
                let inflight_short = oms.inflight_reduce_qty(&pid, pos.short_venue, Side::Buy);
                if inflight_long.is_zero() && inflight_short.is_zero() {
                    let close_maker_venue_opt = pos
                        .preferred_maker_venue
                        .filter(|&v| {
                            (v == pos.long_venue || v == pos.short_venue)
                                && self.cfg.venue_capabilities.allows_passive_reduce_maker(v)
                        })
                        .or_else(|| {
                            if self
                                .cfg
                                .venue_capabilities
                                .allows_passive_reduce_maker(pos.long_venue)
                            {
                                Some(pos.long_venue)
                            } else if self
                                .cfg
                                .venue_capabilities
                                .allows_passive_reduce_maker(pos.short_venue)
                            {
                                Some(pos.short_venue)
                            } else {
                                None
                            }
                        });
                    if let Some(close_maker_venue) = close_maker_venue_opt {
                        let (close_side, leg_qty) = if close_maker_venue == pos.long_venue {
                            (Side::Sell, pos.long_qty)
                        } else {
                            (Side::Buy, pos.short_qty)
                        };
                        if let Ok(book) =
                            market.check_book_usable(close_maker_venue, &pos.symbol, now_ms)
                        {
                            let quote_px = match close_side {
                                Side::Sell => book.best_ask().map(|ask| {
                                    match market.known_tick_size(close_maker_venue, &pos.symbol) {
                                        Some(tick) => ask.quantize_ceil(tick),
                                        None => ask,
                                    }
                                }),
                                Side::Buy => book.best_bid().map(|bid| {
                                    match market.known_tick_size(close_maker_venue, &pos.symbol) {
                                        Some(tick) => bid.quantize_floor(tick),
                                        None => bid,
                                    }
                                }),
                            };
                            if let Some(px) = quote_px.filter(|p| p.is_positive()) {
                                let submit_qty =
                                    match market.known_step_size(close_maker_venue, &pos.symbol) {
                                        Some(step) if leg_qty >= step => {
                                            leg_qty.quantize_floor(step).max(step)
                                        }
                                        _ => leg_qty,
                                    };
                                let cid = oms.next_client_order_id("closemk", now_ms);
                                let close_acct = pos
                                    .account_for_venue(close_maker_venue)
                                    .unwrap_or_else(|| self.default_account_for_venue(close_maker_venue));
                                let run_id = if self.current_run_id.is_empty() {
                                    pos.run_id.clone()
                                } else {
                                    self.current_run_id.clone()
                                };
                                match TrackedOrder::new_pending(
                                    cid,
                                    pid.clone(),
                                    close_maker_venue,
                                    pos.symbol.clone(),
                                    close_side,
                                    OrderType::Alo,
                                    OrderRole::CloseMaker,
                                    true,
                                    px,
                                    submit_qty,
                                    now_ms,
                                ) {
                                    Ok(mk_close) => {
                                        let mk_close = mk_close.with_ownership(
                                            pos.strategy_instance_id.clone(),
                                            run_id,
                                            pos.leg_id_for_venue(close_maker_venue),
                                            &close_acct,
                                            None,
                                        );
                                        if let Err(e) = self.submit_tracked_order(
                                            oms, market, None, mk_close, true, now_ms,
                                        ) {
                                            first_err.get_or_insert(e);
                                        }
                                    }
                                    Err(e) => {
                                        first_err.get_or_insert(e);
                                    }
                                }
                            }
                        }
                        continue;
                    }
                } else {
                    continue;
                }
            }

            // Never cross both legs just because no venue accepts passive quotes.
            if !pos.close_urgent_ioc && self.cfg.maker_exit_enabled
                && pos.long_qty.is_positive() && pos.short_qty.is_positive()
            {
                continue;
            }

            // 3. Urgent IOC or imbalanced residual close: reduce each non-zero leg via reduce_only IOC!
            // If BOTH legs are open and either venue is currently in short protective rate-limit
            // backoff, defer both legs together so we do not intentionally close one leg into a
            // naked position while waiting for the other venue's backoff to expire.
            if pos.long_qty.is_positive() && pos.short_qty.is_positive() {
                let any_leg_backed_off = [pos.long_venue, pos.short_venue].iter().any(|v| {
                    self.venue_reduce_backoff_until_ms
                        .get(v)
                        .is_some_and(|&until| now_ms < until)
                });
                if any_leg_backed_off {
                    let _ = oms.storage_mut().record_risk_event(
                        "PROTECTIVE_ORDER_DELAYED_BY_BACKOFF",
                        &format!(
                            "pair={} reason=defer_both_legs_during_reduce_backoff now_ms={}",
                            pid, now_ms
                        ),
                        now_ms,
                    );
                    continue;
                }
            }
            for (venue, side, leg_qty) in [
                (pos.long_venue, Side::Sell, pos.long_qty),
                (pos.short_venue, Side::Buy, pos.short_qty),
            ] {
                if leg_qty.is_zero() {
                    continue;
                }
                let inflight = oms.inflight_reduce_qty(&pid, venue, side);
                let remaining_to_close = leg_qty.saturating_sub(inflight);
                if remaining_to_close.is_zero() {
                    continue;
                }

                let Ok(book) = market.check_book_usable(venue, &pos.symbol, now_ms) else {
                    continue;
                };

                let submit_qty = match market.known_step_size(venue, &pos.symbol) {
                    Some(step) if remaining_to_close >= step => {
                        remaining_to_close.quantize_floor(step).max(step)
                    }
                    _ => remaining_to_close,
                };

                let limit_px = match side {
                    Side::Buy => match book.best_ask() {
                        Some(ask) => market.quantize_taker_limit_px(
                            venue,
                            &pos.symbol,
                            Side::Buy,
                            ask,
                            ask.shift_bps(self.cfg.taker_max_slippage_bps),
                        ),
                        None => continue,
                    },
                    Side::Sell => match book.best_bid() {
                        Some(bid) => market.quantize_taker_limit_px(
                            venue,
                            &pos.symbol,
                            Side::Sell,
                            bid,
                            bid.shift_bps(-self.cfg.taker_max_slippage_bps),
                        ),
                        None => continue,
                    },
                };

                let cid = oms.next_client_order_id("close", now_ms);
                let close_acct = pos
                    .account_for_venue(venue)
                    .unwrap_or_else(|| self.default_account_for_venue(venue));
                let run_id = if self.current_run_id.is_empty() {
                    pos.run_id.clone()
                } else {
                    self.current_run_id.clone()
                };
                let close_ord = match TrackedOrder::new_pending(
                    cid,
                    pid.clone(),
                    venue,
                    pos.symbol.clone(),
                    side,
                    OrderType::Ioc,
                    OrderRole::CloseTaker,
                    true,
                    limit_px,
                    submit_qty,
                    now_ms,
                ) {
                    Ok(o) => o.with_ownership(
                        pos.strategy_instance_id.clone(),
                        run_id,
                        pos.leg_id_for_venue(venue),
                        &close_acct,
                        None,
                    ),
                    Err(e) => {
                        first_err.get_or_insert(e);
                        continue;
                    }
                };
                if let Err(e) =
                    self.submit_tracked_order(oms, market, None, close_ord, true, now_ms)
                {
                    first_err.get_or_insert(e);
                    continue;
                }
            }
        }
        first_err.map_or(Ok(()), Err)
    }

    /// Cancel ALL active risk-increasing (`!reduce_only && role.is_risk_increasing()`) orders
    /// where EITHER the order's own venue OR its pair's hedge venue matches `venue_filter` (P0-3)!
    /// Resting reductions also carry pair risk when the other leg is unavailable.
    #[allow(clippy::too_many_arguments)]
    pub fn cancel_risk_orders(
        &mut self,
        oms: &mut SingleWriterOms,
        market: &MarketState,
        venue_filter: Option<Venue>,
        symbol_filter: Option<&str>,
        reason: &str,
        risk_halted: bool,
        now_ms: i64,
    ) -> Result<usize, CoreError> {
        let targets: Vec<String> = oms
            .active_orders()
            .into_iter()
            .filter(|o| {
                (!o.reduce_only && o.role.is_risk_increasing())
                    || (o.reduce_only
                        && o.order_type == OrderType::Alo
                        && oms
                            .position(&o.pair_id)
                            .is_some_and(|p| !self.passive_ready(p, market, now_ms)))
            })
            .filter(|o| match venue_filter {
                None => true,
                Some(v) => {
                    o.venue == v
                        || oms
                            .position(&o.pair_id)
                            .map(|p| p.long_venue == v || p.short_venue == v)
                            .unwrap_or(false)
                }
            })
            .filter(|o| symbol_filter.map(|s| o.symbol == s).unwrap_or(true))
            .map(|o| o.client_order_id.clone())
            .collect();

        let count = targets.len();
        let mut first_error = None;
        for cid in targets {
            if let Err(e) = self.request_cancel(oms, market, &cid, reason, risk_halted, now_ms) {
                first_error.get_or_insert(e);
            }
        }
        first_error.map_or(Ok(count), Err)
    }

    /// R05: Cancel ONLY resting non-reduce risk-increasing orders matching optional
    /// `(strategy_filter, account_filter)` scope so operator `SetReduceOnly` NEVER touches
    /// unrelated strategies or other accounts on the same venue!
    #[allow(clippy::too_many_arguments)]
    pub fn cancel_risk_orders_scoped(
        &mut self,
        oms: &mut SingleWriterOms,
        market: &MarketState,
        strategy_filter: Option<&str>,
        account_filter: Option<&AccountKey>,
        reason: &str,
        risk_halted: bool,
        now_ms: i64,
    ) -> Result<usize, CoreError> {
        let targets: Vec<String> = oms
            .active_orders()
            .into_iter()
            .filter(|o| !o.reduce_only && o.role.is_risk_increasing())
            .filter(|o| match strategy_filter {
                None => true,
                Some(sid) => o.strategy_instance_id == sid,
            })
            .filter(|o| match account_filter {
                None => true,
                Some(acct) => o.account_key() == *acct,
            })
            .map(|o| o.client_order_id.clone())
            .collect();

        let count = targets.len();
        let mut first_error = None;
        for cid in targets {
            if let Err(e) = self.request_cancel(oms, market, &cid, reason, risk_halted, now_ms) {
                first_error.get_or_insert(e);
            }
        }
        first_error.map_or(Ok(count), Err)
    }

    /// Check unhedged timeout alerts / emergency flatten for pairs stuck unhedged.
    ///
    /// Executes risk checks on EVERY tick while deduplicating `UNHEDGED_TIMEOUT_WHILE_RECONCILING`
    /// events by pair generation and reason (emitting first event, immediate state/risk changes,
    /// periodic summaries with duration + repeat_count, and explicit recovery events).
    pub fn check_unhedged_timeouts(
        &mut self,
        oms: &mut SingleWriterOms,
        market: &MarketState,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        let pairs: Vec<PairPosition> = oms
            .positions()
            .values()
            .filter(|p| p.imbalance_qty().is_positive() && p.unhedged_since_ms.is_some())
            .cloned()
            .collect();

        let mut active_reconciling_gens: rustc_hash::FxHashSet<String> =
            rustc_hash::FxHashSet::default();
        let summary_interval = self.cfg.unhedged_reconcile_summary_interval_ms.max(1_000);
        let mut first_err: Option<CoreError> = None;

        for pos in pairs {
            if !oms.has_inflight_hedge(&pos.pair_id)
                && !oms.has_hard_reconcile_lock_for_pair(&pos)
                && Self::carryable(&pos, market, now_ms)
            {
                oms.carry_hedge_dust(&pos.pair_id, now_ms)?;
                continue;
            }
            let since = pos.unhedged_since_ms.unwrap();
            if now_ms.saturating_sub(since) < self.cfg.unhedged_timeout_ms {
                continue;
            }
            let exposed_venue = if pos.long_qty > pos.short_qty {
                pos.long_venue
            } else {
                pos.short_venue
            };
            let is_reconcile_state = pos.state == PairState::ReconcileRequired;
            let has_inflight = oms.has_inflight_hedge(&pos.pair_id);
            let has_hard_lock =
                oms.has_hard_reconcile_lock_for_venue_symbol(exposed_venue, &pos.symbol);

            if is_reconcile_state || has_inflight || has_hard_lock {
                let gen_key = if !pos.economic_id.is_empty() {
                    pos.economic_id.clone()
                } else {
                    format!("{}:{}", pos.pair_id, pos.exit_epoch)
                };
                active_reconciling_gens.insert(gen_key.clone());

                let mut reasons = Vec::with_capacity(3);
                if is_reconcile_state {
                    reasons.push("pair_reconcile_required");
                }
                if has_inflight {
                    reasons.push("inflight_hedge");
                }
                if has_hard_lock {
                    reasons.push("hard_reconcile_lock");
                }
                let reason = reasons.join("+");
                let imbalance = pos.imbalance_qty();

                match self.unhedged_reconcile_alerts.get_mut(&gen_key) {
                    None => {
                        let _ = oms.storage_mut().record_risk_event(
                            "UNHEDGED_TIMEOUT_WHILE_RECONCILING",
                            &format!(
                                "pair={} generation={} reason={} imbalance={} repeat_count=1 duration_ms=0",
                                pos.pair_id, gen_key, reason, imbalance
                            ),
                            now_ms,
                        );
                        self.unhedged_reconcile_alerts.insert(
                            gen_key,
                            UnhedgedReconcileAlertState {
                                pair_id: pos.pair_id.clone(),
                                first_ts_ms: now_ms,
                                last_emit_ts_ms: now_ms,
                                repeat_count: 1,
                                last_imbalance: imbalance,
                                last_reason: reason,
                            },
                        );
                    }
                    Some(st) => {
                        st.repeat_count = st.repeat_count.saturating_add(1);
                        let duration_ms = now_ms.saturating_sub(st.first_ts_ms);
                        let risk_or_state_changed =
                            imbalance != st.last_imbalance || reason != st.last_reason;
                        if risk_or_state_changed {
                            let _ = oms.storage_mut().record_risk_event(
                                "UNHEDGED_TIMEOUT_WHILE_RECONCILING",
                                &format!(
                                    "pair={} generation={} change=risk_or_state reason={} prev_reason={} imbalance={} prev_imbalance={} repeat_count={} duration_ms={}",
                                    pos.pair_id,
                                    gen_key,
                                    reason,
                                    st.last_reason,
                                    imbalance,
                                    st.last_imbalance,
                                    st.repeat_count,
                                    duration_ms
                                ),
                                now_ms,
                            );
                            st.last_emit_ts_ms = now_ms;
                            st.last_imbalance = imbalance;
                            st.last_reason = reason;
                        } else if now_ms.saturating_sub(st.last_emit_ts_ms) >= summary_interval {
                            let _ = oms.storage_mut().record_risk_event(
                                "UNHEDGED_TIMEOUT_WHILE_RECONCILING_SUMMARY",
                                &format!(
                                    "pair={} generation={} reason={} imbalance={} repeat_count={} duration_ms={}",
                                    pos.pair_id,
                                    gen_key,
                                    reason,
                                    imbalance,
                                    st.repeat_count,
                                    duration_ms
                                ),
                                now_ms,
                            );
                            st.last_emit_ts_ms = now_ms;
                        }
                    }
                }
            } else {
                // Preserve matched inventory after a failed scale-in. Stop adding
                // exposure, then reduce only the excess once the maker is terminal.
                if (self.live_execution || self.inventory_recovered_ms.is_some()) && pos.long_qty.is_positive() && pos.short_qty.is_positive()
                    && !pos.close_intent_active && !pos.reduction_only
                    && pos.pending_hedge_qty == pos.imbalance_qty()
                {
                    let active = oms.active_orders_for_pair(&pos.pair_id);
                    if !active.is_empty() {
                        let makers: Vec<_> = active.into_iter()
                            .filter(|o| o.role == OrderRole::EntryMaker)
                            .map(|o| o.client_order_id.clone()).collect();
                        for id in makers {
                            self.request_cancel(oms, market, &id, "stop_unhedged_scale", false, now_ms)?;
                        }
                        continue;
                    }
                    // An old imbalance may already be past timeout before the
                    // first snapshot. Allow the normal hedge path to run first.
                    if self.inventory_recovered_ms.is_some_and(|start|
                        since < start && now_ms.saturating_sub(start) < 15_000) {
                        continue;
                    }
                    if !oms.has_hard_reconcile_lock_for_pair(&pos) {
                        self.try_trim_unhedgeable_residual(oms, market, &pos, now_ms)?;
                    }
                    continue;
                }
                let _ = oms.storage_mut().record_risk_event(
                    "UNHEDGED_EMERGENCY_FLATTEN",
                    &format!("pair={} imbalance={}", pos.pair_id, pos.imbalance_qty()),
                    now_ms,
                );
                if let Err(e) = self.execute_close_pair(
                    oms,
                    market,
                    &pos.pair_id,
                    true,
                    "unhedged_emergency_flatten".into(),
                    now_ms,
                ) {
                    first_err.get_or_insert(e);
                }
            }
        }

        let recovered_keys: Vec<String> = self
            .unhedged_reconcile_alerts
            .keys()
            .filter(|k| !active_reconciling_gens.contains(*k))
            .cloned()
            .collect();
        for gen_key in recovered_keys {
            if let Some(st) = self.unhedged_reconcile_alerts.remove(&gen_key) {
                let duration_ms = now_ms.saturating_sub(st.first_ts_ms);
                let _ = oms.storage_mut().record_risk_event(
                    "UNHEDGED_TIMEOUT_WHILE_RECONCILING_RECOVERED",
                    &format!(
                        "pair={} generation={} last_reason={} last_imbalance={} repeat_count={} duration_ms={}",
                        st.pair_id,
                        gen_key,
                        st.last_reason,
                        st.last_imbalance,
                        st.repeat_count,
                        duration_ms
                    ),
                    now_ms,
                );
            }
        }

        first_err.map_or(Ok(()), Err)
    }

    pub fn reconcile_all_snapshots(
        &mut self,
        oms: &mut SingleWriterOms,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        let accounts: Vec<AccountKey> = self.account_gateways.keys().cloned().collect();
        for acct in accounts {
            let gw = Arc::clone(&self.account_gateways[&acct]);
            match gw.query_account_snapshot() {
                Ok(snap) => {
                    oms.reconcile_venue_snapshot_for_account(&acct, &snap, now_ms)?;
                }
                Err(e) => {
                    oms.record_snapshot_failure(acct.venue, &e.to_string(), now_ms)?;
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::market::MarketConfig;
    use crate::model::{AssetCategory, BookLevel, BookSnapshot};
    use crate::sim::{CancelFault, PlaceFault, SimExchange};
    use crate::storage::Storage;
    use smallvec::smallvec;

    #[test]
    fn bulk_response_is_bounded_by_receive_time_not_tick_start() {
        let tick = 1_798_607_879_350;
        let mut ems = Ems::new(EmsConfig::default());
        assert_eq!(ems.response_ms(tick), tick);
        ems.wall_clock = Some(Arc::new(move || tick + 380));
        let ord = TrackedOrder::new_pending(
            "close-test".into(), "p".into(), Venue::Bulk, "NEAR".into(), Side::Sell,
            OrderType::Alo, OrderRole::CloseMaker, true, Price::from_int(2).unwrap(),
            Qty::from_int(110).unwrap(), tick,
        ).unwrap();
        let mut report = OrderReport {
            venue: Venue::Bulk, client_order_id: "close-test".into(),
            exchange_order_id: Some("real-oid".into()), status: OrderStatus::Resting,
            cum_filled_qty: Qty::ZERO, avg_fill_px: Price::ZERO, fee_status: FeeStatus::Missing,
            ts_ms: tick + 368, ts_precision: Default::default(), reason: None,
        };
        assert!(Ems::validate_query_report(&ord, &report, ems.response_ms(tick)).is_ok());
        report.ts_ms = tick + 381;
        assert!(Ems::validate_query_report(&ord, &report, ems.response_ms(tick)).is_err());
    }

    fn seed_rate(mkt: &mut MarketState, venue: Venue, recv_ms: i64) {
        mkt.on_funding(crate::model::FundingSnapshot {
            venue,
            symbol: "SOL".into(),
            category: AssetCategory::Crypto,
            rate_1h: crate::fixed::Rate::ZERO,
            mark_px: Price::from_int(185).unwrap(),
            index_px: Price::from_int(185).unwrap(),
            tick_size: Price::from_f64_lossy(0.01).unwrap(),
            step_size: Qty::from_f64_lossy(0.1).unwrap(),
            min_qty: Qty::from_f64_lossy(0.1).unwrap(),
            min_notional: Usd::from_dollars(10),
            recv_ms,
            seq: 1,
        });
    }
    #[test]
    fn paired_exit_rechecks_reversal_freshness_and_hard_stop() {
        let now = 3_420_000;
        let mut m = setup_market(now - 1);
        let mut e = Ems::new(EmsConfig::default());
        let mut p = PairPosition::new("pair".into(), "SOL".into(), AssetCategory::Crypto,
            Venue::Bulk, Venue::Lighter, Usd::from_dollars(100), Bps::ZERO, now - 1);
        let mut f = m.funding_fresh(Venue::Lighter, "SOL", now).unwrap().clone();
        f.rate_1h = crate::fixed::Rate::from_raw(-10);
        f.seq += 1;
        m.on_funding(f.clone());
        assert!(!e.exit_decision(p.clone(), &m, now).close_urgent_ioc);
        e.cfg.hourly_settlement = [true; 6];
        assert!(!e.exit_decision(p.clone(), &m, now - 1).close_urgent_ioc);
        assert!(e.exit_decision(p.clone(), &m, now).close_urgent_ioc);
        assert!(!e.exit_decision(p.clone(), &m, now + 100_000).close_urgent_ioc);
        f.seq += 1;
        f.recv_ms = now;
        f.rate_1h = crate::fixed::Rate::ZERO;
        m.on_funding(f);
        assert!(!e.exit_decision(p.clone(), &m, now).close_urgent_ioc);
        p.close_urgent_ioc = true;
        assert!(e.exit_decision(p, &m, now + 180_000).close_urgent_ioc);
    }

    fn setup_market(now_ms: i64) -> MarketState {
        let mut mkt = MarketState::new(MarketConfig::default());
        for v in [Venue::Bulk, Venue::Lighter] {
            seed_rate(&mut mkt, v, now_ms);
            mkt.on_book(BookSnapshot {
                venue: v,
                symbol: "SOL".into(),
                bids: smallvec![BookLevel {
                    price: Price::from_f64_lossy(184.95).unwrap(),
                    qty: Qty::from_int(100).unwrap()
                }],
                asks: smallvec![BookLevel {
                    price: Price::from_f64_lossy(185.05).unwrap(),
                    qty: Qty::from_int(100).unwrap()
                }],
                recv_ms: now_ms,
                seq: 1,
            });
        }
        mkt
    }

    #[test]
    fn not_found_cancel_requires_dual_source_and_live_evidence_resets_clean_counter() {
        let now_ms = 1_700_000_000_000i64;
        let bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
        let lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
        for ex in [&bulk, &lighter] {
            ex.set_book(
                "SOL",
                Price::from_f64_lossy(184.95).unwrap(),
                Price::from_f64_lossy(185.05).unwrap(),
                Qty::from_int(100).unwrap(),
            );
        }

        let mut ems = Ems::new(EmsConfig::default());
        for v in [Venue::Bulk, Venue::Lighter] {
            ems.entry_risk.update_venue_margin(
                v,
                Usd::from_dollars(10_000),
                Usd::from_dollars(8_000),
                now_ms,
            );
        }
        ems.register_gateway(Arc::new(bulk.clone())).unwrap();
        ems.register_gateway(Arc::new(lighter.clone())).unwrap();

        let mut oms = SingleWriterOms::recover(Storage::open_in_memory().unwrap(), now_ms).unwrap();
        let mkt = setup_market(now_ms);

        ems.execute_open_pair(
            &mut oms,
            &mkt,
            StrategyIntent::OpenPair {
                pair_id: "p1".into(),
                symbol: "SOL".into(),
                category: AssetCategory::Crypto,
                long_venue: Venue::Bulk,
                short_venue: Venue::Lighter,
                maker_venue: Venue::Bulk,
                maker_side: Side::Buy,
                taker_venue: Venue::Lighter,
                taker_side: Side::Sell,
                mode: PairExecutionMode::MakerTaker,
                qty: Qty::from_int(1).unwrap(),
                maker_limit_px: Price::from_f64_lossy(184.95).unwrap(),
                taker_limit_px: Price::from_f64_lossy(184.90).unwrap(),
                target_notional: Usd::from_dollars(185),
                entry_basis_bps: Bps::ZERO,
                reason: "test".into(),
            },
            false,
            now_ms,
        )
        .unwrap();

        let cid = oms.active_orders()[0].client_order_id.clone();

        bulk.with_faults(|f| f.push_cancel(CancelFault::NotFoundWhileLive));
        let cancelled = ems
            .request_cancel(&mut oms, &mkt, &cid, "test_cancel", false, now_ms + 100)
            .unwrap();
        assert!(!cancelled);
        let ord = oms.order(&cid).unwrap();
        assert!(ord.status.is_active());
        assert_eq!(ord.cancel_not_found_clean_rounds, 0);

        bulk.with_faults(|f| f.push_cancel(CancelFault::PendingCancel));
        let cancelled2 = ems
            .request_cancel(&mut oms, &mkt, &cid, "retry", false, now_ms + 2_000)
            .unwrap();
        assert!(!cancelled2);
        assert_eq!(oms.order(&cid).unwrap().status, OrderStatus::PendingCancel);
    }

    #[test]
    fn carry_dust_requires_two_legs_and_bounded_untradeable_gap() {
        let now = 1700000000000;
        let m = setup_market(now);
        let mut p = PairPosition::new(
            "dust".into(),
            "SOL".into(),
            AssetCategory::Crypto,
            Venue::Bulk,
            Venue::Lighter,
            Usd::from_dollars(250),
            Bps::ZERO,
            now,
        );
        for (a, b, ok) in [
            (18461274, 18400000, true),
            (61274, 0, false),
            (110000000, 100000000, false),
            (109000000, 100000000, false),
            (100000000, 100000000, false),
            (18400000, 18461274, true),
        ] {
            p.long_qty = Qty::from_raw(a).unwrap();
            p.short_qty = Qty::from_raw(b).unwrap();
            p.recompute_pending_hedge();
            assert_eq!(Ems::carryable(&p, &m, now), ok);
        }
    }
    #[test]
    fn live_timeout_reduces_only_incremental_exposure() {
        let now_ms = 1_700_000_000_000i64;
        let bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
        let lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
        for ex in [&bulk, &lighter] {
            ex.set_book(
                "SOL",
                Price::from_f64_lossy(184.95).unwrap(),
                Price::from_f64_lossy(185.05).unwrap(),
                Qty::from_int(100).unwrap(),
            );
        }

        let mut ems = Ems::new(EmsConfig::default());
        for v in [Venue::Bulk, Venue::Lighter] {
            ems.entry_risk.update_venue_margin(
                v,
                Usd::from_dollars(10_000),
                Usd::from_dollars(8_000),
                now_ms,
            );
        }
        ems.register_gateway(Arc::new(bulk.clone())).unwrap();
        ems.register_gateway(Arc::new(lighter.clone())).unwrap();

        ems.live_execution = true;
        let mut p = PairPosition::new("excess".into(), "SOL".into(), AssetCategory::Crypto,
            Venue::Bulk, Venue::Lighter, Usd::from_dollars(370), Bps::ZERO, now_ms - 10000);
        p.long_qty = Qty::from_int(2).unwrap();
        p.short_qty = Qty::from_int(1).unwrap();
        p.long_notional = Usd::from_dollars(370);
        p.short_notional = Usd::from_dollars(185);
        p.state = PairState::Hedging;
        p.unhedged_since_ms = Some(now_ms - 6000);
        p.recompute_pending_hedge();
        bulk.set_position("SOL", p.long_qty.to_signed());
        lighter.set_position("SOL", -p.short_qty.to_signed());
        let mut st = Storage::open_in_memory().unwrap();
        let mut batch = crate::storage::AtomicWriteBatch::default();
        batch.positions.push(&p);
        st.commit_batch(&batch).unwrap();
        let mut oms = SingleWriterOms::recover(st, now_ms).unwrap();
        ems.check_unhedged_timeouts(&mut oms, &setup_market(now_ms), now_ms).unwrap();
        let sent = bulk.placed_requests();
        assert_eq!(sent.len(), 1);
        assert!(sent[0].reduce_only);
        assert_eq!(sent[0].qty, Qty::from_int(1).unwrap());
        assert!(lighter.placed_requests().is_empty());
        assert!(!oms.position("excess").unwrap().close_intent_active);
    }

    #[test]
    fn incremental_fill_during_cancel_drives_exact_hedge_and_recovers_after_disconnect() {
        let now_ms = 1_700_000_000_000i64;
        let bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
        let lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
        for ex in [&bulk, &lighter] {
            ex.set_book(
                "SOL",
                Price::from_f64_lossy(184.95).unwrap(),
                Price::from_f64_lossy(185.05).unwrap(),
                Qty::from_int(100).unwrap(),
            );
        }

        let mut ems = Ems::new(EmsConfig::default());
        for v in [Venue::Bulk, Venue::Lighter] {
            ems.entry_risk.update_venue_margin(
                v,
                Usd::from_dollars(10_000),
                Usd::from_dollars(8_000),
                now_ms,
            );
        }
        ems.register_gateway(Arc::new(bulk.clone())).unwrap();
        ems.register_gateway(Arc::new(lighter.clone())).unwrap();

        let mut oms = SingleWriterOms::recover(Storage::open_in_memory().unwrap(), now_ms).unwrap();
        let mut mkt = setup_market(now_ms);

        ems.execute_open_pair(
            &mut oms,
            &mkt,
            StrategyIntent::OpenPair {
                pair_id: "p2".into(),
                symbol: "SOL".into(),
                category: AssetCategory::Crypto,
                long_venue: Venue::Bulk,
                short_venue: Venue::Lighter,
                maker_venue: Venue::Bulk,
                maker_side: Side::Buy,
                taker_venue: Venue::Lighter,
                taker_side: Side::Sell,
                mode: PairExecutionMode::MakerTaker,
                qty: Qty::from_int(2).unwrap(),
                maker_limit_px: Price::from_f64_lossy(184.95).unwrap(),
                taker_limit_px: Price::from_f64_lossy(184.90).unwrap(),
                target_notional: Usd::from_dollars(370),
                entry_basis_bps: Bps::ZERO,
                reason: "test".into(),
            },
            false,
            now_ms,
        )
        .unwrap();
        let cid = oms.active_orders()[0].client_order_id.clone();

        mkt.on_venue_disconnect(Venue::Lighter);
        bulk.with_faults(|f| {
            f.push_cancel(CancelFault::RaceFill {
                fill_qty: Qty::from_f64_lossy(0.7).unwrap(),
                fill_px: Price::from_f64_lossy(184.95).unwrap(),
            })
        });
        ems.request_cancel(
            &mut oms,
            &mkt,
            &cid,
            "disconnect_cancel",
            false,
            now_ms + 200,
        )
        .unwrap();

        assert_eq!(lighter.placed_requests().len(), 0);
        let pos = oms.position("p2").unwrap();
        assert_eq!(pos.long_qty, Qty::from_f64_lossy(0.7).unwrap());
        assert_eq!(pos.pending_hedge_qty, Qty::from_f64_lossy(0.7).unwrap());

        mkt.on_book(BookSnapshot {
            venue: Venue::Lighter,
            symbol: "SOL".into(),
            bids: smallvec![BookLevel {
                price: Price::from_f64_lossy(184.95).unwrap(),
                qty: Qty::from_int(100).unwrap()
            }],
            asks: smallvec![BookLevel {
                price: Price::from_f64_lossy(185.05).unwrap(),
                qty: Qty::from_int(100).unwrap()
            }],
            recv_ms: now_ms + 1_000,
            seq: 2,
        });
        seed_rate(&mut mkt, Venue::Lighter, now_ms + 1000);
        ems.drive_pending_hedges(&mut oms, &mkt, false, now_ms + 1_000)
            .unwrap();
        assert_eq!(lighter.placed_requests().len(), 1);
        assert_eq!(
            lighter.placed_requests()[0].qty,
            Qty::from_f64_lossy(0.7).unwrap()
        );
        let pos_done = oms.position("p2").unwrap();
        assert_eq!(pos_done.state, PairState::PairedActive);
        assert_eq!(pos_done.short_qty, Qty::from_f64_lossy(0.7).unwrap());
        assert!(pos_done.pending_hedge_qty.is_zero());
    }

    #[test]
    fn timeout_landed_place_marks_unknown_and_poll_discovers_fill_and_hedges() {
        let now_ms = 1_700_000_000_000i64;
        let bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
        let lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
        for ex in [&bulk, &lighter] {
            ex.set_book(
                "SOL",
                Price::from_f64_lossy(184.95).unwrap(),
                Price::from_f64_lossy(185.05).unwrap(),
                Qty::from_int(100).unwrap(),
            );
        }
        bulk.set_auto_fill_maker(true);
        bulk.with_faults(|f| f.push_place(PlaceFault::TimeoutLanded));

        let mut ems = Ems::new(EmsConfig::default());
        for v in [Venue::Bulk, Venue::Lighter] {
            ems.entry_risk.update_venue_margin(
                v,
                Usd::from_dollars(10_000),
                Usd::from_dollars(8_000),
                now_ms,
            );
        }
        ems.register_gateway(Arc::new(bulk.clone())).unwrap();
        ems.register_gateway(Arc::new(lighter.clone())).unwrap();

        let mut oms = SingleWriterOms::recover(Storage::open_in_memory().unwrap(), now_ms).unwrap();
        let mkt = setup_market(now_ms);

        ems.execute_open_pair(
            &mut oms,
            &mkt,
            StrategyIntent::OpenPair {
                pair_id: "p3".into(),
                symbol: "SOL".into(),
                category: AssetCategory::Crypto,
                long_venue: Venue::Bulk,
                short_venue: Venue::Lighter,
                maker_venue: Venue::Bulk,
                maker_side: Side::Buy,
                taker_venue: Venue::Lighter,
                taker_side: Side::Sell,
                mode: PairExecutionMode::MakerTaker,
                qty: Qty::from_int(1).unwrap(),
                maker_limit_px: Price::from_f64_lossy(184.95).unwrap(),
                taker_limit_px: Price::from_f64_lossy(184.90).unwrap(),
                target_notional: Usd::from_dollars(185),
                entry_basis_bps: Bps::ZERO,
                reason: "test".into(),
            },
            false,
            now_ms,
        )
        .unwrap();

        assert!(oms.has_reconcile_locks());
        assert_eq!(
            oms.position("p3").unwrap().state,
            PairState::ReconcileRequired
        );

        ems.poll_active_orders(&mut oms, &mkt, false, now_ms + 1_000)
            .unwrap();
        assert!(!oms.has_reconcile_locks());
        let p = oms.position("p3").unwrap();
        assert_eq!(p.state, PairState::PairedActive);
        assert_eq!(p.long_qty, Qty::from_int(1).unwrap());
        assert_eq!(p.short_qty, Qty::from_int(1).unwrap());
    }
}


fn short_quote_cooling(created: i64, ended: i64, now: i64) -> bool {
    ended.saturating_sub(created) < 30_000 && now.saturating_sub(ended) < 60_000
}

#[test]
fn short_quote_cooldown_is_bounded() {
    assert!(short_quote_cooling(1000, 3000, 62999));
    assert!(!short_quote_cooling(1000, 3000, 63000));
    assert!(!short_quote_cooling(1000, 31000, 31001));
}

#[test]
fn bulk_quote_replay_does_not_hide_progress_or_cancel_evidence() {
    let mut o = TrackedOrder::new_pending("cid1".into(), "pair".into(), Venue::Bulk,
        "MU".into(), Side::Buy, OrderType::Alo, OrderRole::EntryMaker, false,
        Price::from_int(100).unwrap(), Qty::from_int(2).unwrap(), 900).unwrap();
    o.status = OrderStatus::Resting;
    o.exchange_order_id = Some("oid".into());
    o.last_report_ts_ms = 1012;
    let mut r = OrderReport { venue: o.venue, client_order_id: o.client_order_id.clone(),
        exchange_order_id: o.exchange_order_id.clone(), status: o.status,
        cum_filled_qty: Qty::ZERO, avg_fill_px: Price::ZERO, fee_status: o.fee_status,
        ts_ms: 1000, ts_precision: Default::default(), reason: None };
    assert!(Ems::duplicate_bulk_quote(&o, &r, 1100));
    assert!(Ems::validate_query_report(&o, &r, 1100).is_err());
    r.ts_ms = 980;
    assert!(!Ems::duplicate_bulk_quote(&o, &r, 1100));
    r.ts_ms = 1000;
    r.status = OrderStatus::Cancelled;
    assert!(!Ems::duplicate_bulk_quote(&o, &r, 1100));
    r.status = o.status;
    r.cum_filled_qty = Qty::from_int(1).unwrap();
    assert!(!Ems::duplicate_bulk_quote(&o, &r, 1100));
    r.cum_filled_qty = Qty::ZERO;
    o.cancel_requested = true;
    assert!(!Ems::duplicate_bulk_quote(&o, &r, 1100));
    o.cancel_requested = false;
    r.exchange_order_id = Some("other".into());
    assert!(!Ems::duplicate_bulk_quote(&o, &r, 1100));
}


fn in_settlement_window(now: i64) -> bool {
    now > 0 && now.rem_euclid(3_600_000) >= 3_420_000
}

fn reprice_close(age: i64, touch: Price, quote: Price) -> bool {
    touch != quote && (age >= 120_000 || (age >= 30_000
        && touch.bps_diff_from(quote).is_some_and(|d| d.abs() >= Bps::from_int(3))))
}

#[test]
fn maker_exit_waits_and_reprices_only_on_drift() {
    let p = Price::from_int(100).unwrap();
    let moved = Price::from_int(101).unwrap();
    assert!(!reprice_close(8_000, moved, p));
    assert!(!reprice_close(29_999, moved, p));
    assert!(reprice_close(30_000, moved, p));
    assert!(!reprice_close(600_000, p, p));
    assert!(reprice_close(120_000, Price::from_raw(p.raw()+1).unwrap(), p));
    assert!(!in_settlement_window(3_419_999));
    assert!(in_settlement_window(3_420_000));
    assert!(in_settlement_window(3_599_999));
    assert!(!in_settlement_window(3_600_000));
}
