//! Independent Ledger module: idempotent `(environment, venue, account_id, fill_id)` deduplication,
//! deterministic timestamp-ordered FIFO PnL per account, 3-state `FeeStatus` backfill/conflict
//! handling, late order attribution, and commit-before-publish account-scoped watermark safety.

use crate::fixed::{Fee, Price, Qty, Rate, SignedQty, Usd};
use crate::model::{
    default_account_env, default_account_id, normalize_currency, AccountCashflowEvent,
    AccountCashflowKind, AccountKey, AccountLedgerEntry, CoreError, CostBasisMethod, FeeStatus,
    FillAttribution, FillPage, FillRecord, FundingAllocationRecord, FundingAllocationRevision,
    FundingLegAllocation, FundingLegDelta, FundingSettlement, FundingVoucher,
    PendingFundingReallocation, Side, StrategySubLedgerEntry, TrackedOrder, Venue,
    VenueFundingRule, VenueFundingSettlementMode, DEFAULT_ACCOUNT_ENV, DEFAULT_ACCOUNT_ID,
    DEFAULT_CURRENCY, FUNDING_ALLOCATION_RULE_VERSION,
};
use crate::oms::PairPosition;
use crate::storage::{AtomicWriteBatch, RecoveredStorageState, Storage, VenueWatermark};
use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};

#[derive(Debug, Clone, PartialEq, Eq)]
struct FifoLot {
    side: Side,
    qty: Qty,
    price: Price,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeeConflictRecord {
    #[serde(default = "default_account_env")]
    pub environment: String,
    pub venue: Venue,
    #[serde(default = "default_account_id")]
    pub account_id: String,
    pub fill_id: String,
    pub prev_fee: FeeStatus,
    pub incoming_fee: FeeStatus,
    pub ts_ms: i64,
}

impl FeeConflictRecord {
    #[inline]
    pub fn account_key(&self) -> AccountKey {
        AccountKey::normalized(&self.environment, self.venue, &self.account_id)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairPnlSummary {
    pub gross_trade_pnl: Usd,
    pub total_fees: Fee,
    pub total_funding: Usd,
}

impl PairPnlSummary {
    #[inline]
    pub const fn net_pnl(&self) -> Usd {
        Usd::from_raw(
            self.gross_trade_pnl
                .raw()
                .saturating_sub(self.total_fees.raw())
                .saturating_add(self.total_funding.raw()),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FillIngestResult {
    pub is_new_fill: bool,
    pub realized_trade_pnl_delta: Usd,
    pub fee_delta: Fee,
    pub fee_conflict: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FillPageIngestOutcome {
    pub complete: bool,
    pub new_fills: usize,
    pub fee_backfills: usize,
    pub fee_conflicts: usize,
    pub invalid_records: usize,
    pub watermark_advanced: bool,
}

/// Explicit window-scoped PnL decomposition separating window realized trade PnL,
/// end-vs-start unrealized PnL change, funding settlements, and fees (with missing-fee status).
///
/// Historical cumulative realized trade PnL settled before `window_start_ms` is strictly excluded.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WindowPnlReport {
    pub window_start_ms: i64,
    pub window_end_ms: i64,
    pub window_realized_trade_pnl: Usd,
    pub start_unrealized_pnl: Usd,
    pub end_unrealized_pnl: Usd,
    pub unrealized_pnl_delta: Usd,
    pub window_funding_usd: Usd,
    pub window_fees_usd: Fee,
    pub window_fill_count: usize,
    pub missing_fee_fill_count: usize,
    pub fee_verification_pending: bool,
    pub net_window_pnl: Usd,
}

/// Multi-currency account general ledger summary strictly scoped to `(AccountKey, currency)`.
/// Predicted funding is NEVER mixed into this settled summary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountCurrencySummary {
    pub account: AccountKey,
    pub currency: String,
    pub realized_trade_pnl: Usd,
    pub actual_fees_paid: Fee,
    pub settled_funding: Usd,
    pub rebates: Usd,
    pub transfers: Usd,
    pub adjustments: Usd,
    pub net_ledger_delta: Usd,
    pub fill_count: usize,
    pub funding_count: usize,
    pub cashflow_count: usize,
}

/// Separate non-settled predicted funding estimate (never mixed into settled general ledger).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PredictedFundingEstimate {
    pub account: AccountKey,
    pub symbol: String,
    pub currency: String,
    pub strategy_instance_id: Option<String>,
    pub pair_id: Option<String>,
    pub leg_id: Option<String>,
    pub position_qty: SignedQty,
    pub mark_px: Price,
    pub rate_1h: Rate,
    pub interval_hours: u32,
    pub estimated_next_funding_usd: Usd,
    pub valuation_ts_ms: i64,
}

/// Full general-ledger view separating settled multi-currency totals from predicted funding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountGeneralLedgerView {
    pub account: AccountKey,
    pub settled_by_currency: Vec<AccountCurrencySummary>,
    pub predicted_funding: Vec<PredictedFundingEstimate>,
}

/// Strategy sub-ledger state at leg granularity `(strategy_instance_id, pair_id, leg_id)` with
/// explicit cost-basis method and strict separation of realized vs same-timestamp unrealized PnL.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrategyLegSubLedger {
    pub strategy_instance_id: String,
    pub pair_id: String,
    pub leg_id: String,
    pub account: AccountKey,
    pub symbol: String,
    pub currency: String,
    pub cost_basis_method: CostBasisMethod,
    pub realized_trade_pnl: Usd,
    pub actual_fees_paid: Fee,
    pub settled_funding: Usd,
    pub rebates: Usd,
    pub adjustments: Usd,
    pub realized_net_pnl: Usd,
    pub open_qty: SignedQty,
    pub open_cost_basis: Usd,
    pub valuation_ts_ms: i64,
    pub mark_price: Option<Price>,
    pub unrealized_pnl: Option<Usd>,
}

/// Strategy sub-ledger aggregated by `(strategy_instance_id, pair_id)` at one valuation timestamp.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrategyPairSubLedger {
    pub strategy_instance_id: String,
    pub pair_id: String,
    pub symbol: String,
    pub cost_basis_method: CostBasisMethod,
    pub realized_trade_pnl: Usd,
    pub actual_fees_paid: Fee,
    pub settled_funding: Usd,
    pub rebates: Usd,
    pub adjustments: Usd,
    pub realized_net_pnl: Usd,
    pub valuation_ts_ms: i64,
    pub all_legs_valued: bool,
    pub unrealized_pnl: Option<Usd>,
    pub legs: Vec<StrategyLegSubLedger>,
}

/// Strategy sub-ledger aggregated by `strategy_instance_id` at one valuation timestamp.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrategyInstanceSubLedger {
    pub strategy_instance_id: String,
    pub cost_basis_method: CostBasisMethod,
    pub realized_trade_pnl: Usd,
    pub actual_fees_paid: Fee,
    pub settled_funding: Usd,
    pub rebates: Usd,
    pub adjustments: Usd,
    pub realized_net_pnl: Usd,
    pub valuation_ts_ms: i64,
    pub all_legs_valued: bool,
    pub unrealized_pnl: Option<Usd>,
    pub legs: Vec<StrategyLegSubLedger>,
}

/// Input leg position at a funding settlement timestamp (for explicit or reconstructed allocation).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LegPositionAtSettle {
    pub strategy_instance_id: String,
    pub pair_id: String,
    pub leg_id: String,
    pub signed_qty: SignedQty,
}

/// Staged pre-commit representation of a fill update so DB commit happens strictly BEFORE memory publish.
struct StagedFill {
    record: FillRecord,
    mutated: bool,
    fee_conflict: bool,
}

/// Independent Ledger Engine scoped strictly by `AccountKey = (environment, venue, account_id)`.
pub struct Ledger {
    /// Per-account deduplication maps keyed by `fill_id`.
    fills: FxHashMap<AccountKey, FxHashMap<String, FillRecord>>,
    total_fill_count: usize,
    /// Per-account secondary index `exchange_order_id -> Vec<fill_id>` for late order attribution.
    oid_fills_index: FxHashMap<AccountKey, FxHashMap<String, Vec<String>>>,
    /// Deduplicated funding settlements keyed by `settlement_id` per account.
    funding_ids: FxHashMap<AccountKey, FxHashSet<String>>,
    /// Stored deduplicated funding settlement records per account.
    funding_settlements: FxHashMap<AccountKey, FxHashMap<String, FundingSettlement>>,
    /// Per-account funding settlement backfill watermarks.
    funding_watermarks: FxHashMap<AccountKey, VenueWatermark>,
    /// Per-account per-symbol FIFO inventory queue.
    fifo_lots: FxHashMap<AccountKey, FxHashMap<String, VecDeque<FifoLot>>>,
    /// Per-account per-symbol realized trade PnL.
    symbol_realized_pnl: FxHashMap<AccountKey, FxHashMap<String, Usd>>,
    /// Last applied FIFO `(settle_ts_ms, fill_id)` per `(account_key, symbol)`.
    last_fifo_order: FxHashMap<AccountKey, FxHashMap<String, (i64, String)>>,
    /// Per-account fill pagination watermarks.
    watermarks: FxHashMap<AccountKey, VenueWatermark>,
    /// Per-pair PnL summaries.
    pair_pnls: FxHashMap<String, PairPnlSummary>,
    /// Global realized totals.
    realized_trade_pnl: Usd,
    pending: FxHashMap<AccountKey, FxHashMap<String, FillRecord>>,
    total_fees: Fee,
    total_funding: Usd,
    /// Recorded fee conflicts for audit.
    fee_conflicts: Vec<FeeConflictRecord>,
    /// Explicit `(strategy_instance_id, pair_id, leg_id, currency)` attribution per `(AccountKey, fill_id)`.
    fill_attributions: FxHashMap<(AccountKey, String), FillAttribution>,
    /// Raw non-trade cashflows (`Rebate`, `Transfer`, `Adjustment`) deduplicated per `(AccountKey, event_id)`.
    account_cashflows: FxHashMap<AccountKey, FxHashMap<String, AccountCashflowEvent>>,
    /// Immutable account general-ledger entries persisted per `(AccountKey, entry_id)`.
    account_ledger_entries: FxHashMap<AccountKey, FxHashMap<String, AccountLedgerEntry>>,
    /// Immutable strategy sub-ledger entries persisted per `(AccountKey, entry_id)`.
    strategy_subledger_entries: FxHashMap<AccountKey, FxHashMap<String, StrategySubLedgerEntry>>,
    /// Auditable funding voucher + allocation records keyed by `(AccountKey, settlement_id)`.
    funding_allocations: FxHashMap<AccountKey, FxHashMap<String, FundingAllocationRecord>>,
    /// Immutable audit log of funding allocation revisions.
    funding_allocation_revisions: Vec<FundingAllocationRevision>,
    /// Per-venue funding settlement & boundary-fill rules.
    venue_funding_rules: [VenueFundingRule; 6],
    /// Shared-account strategy sub-ledger cost-basis accounting method.
    cost_basis_method: CostBasisMethod,
}

impl Ledger {
    pub fn new() -> Self {
        Self {
            fills: FxHashMap::default(),
            total_fill_count: 0,
            oid_fills_index: FxHashMap::default(),
            funding_ids: FxHashMap::default(),
            funding_settlements: FxHashMap::default(),
            funding_watermarks: FxHashMap::default(),
            fifo_lots: FxHashMap::default(),
            symbol_realized_pnl: FxHashMap::default(),
            last_fifo_order: FxHashMap::default(),
            watermarks: FxHashMap::default(),
            pair_pnls: FxHashMap::default(),
            realized_trade_pnl: Usd::ZERO,
            pending: FxHashMap::default(),
            total_fees: Usd::ZERO,
            total_funding: Usd::ZERO,
            fee_conflicts: Vec::new(),
            fill_attributions: FxHashMap::default(),
            account_cashflows: FxHashMap::default(),
            account_ledger_entries: FxHashMap::default(),
            strategy_subledger_entries: FxHashMap::default(),
            funding_allocations: FxHashMap::default(),
            funding_allocation_revisions: Vec::new(),
            venue_funding_rules: std::array::from_fn(|i| {
                VenueFundingRule::default_for_venue(Venue::ALL[i])
            }),
            cost_basis_method: CostBasisMethod::FifoPerLeg,
        }
    }

    pub fn rebuild_from_storage(recovered: &RecoveredStorageState) -> Self {
        let mut ledger = Self::new();
        for wm in &recovered.watermarks {
            ledger.watermarks.insert(wm.account_key(), wm.clone());
        }
        for fwm in &recovered.funding_watermarks {
            ledger
                .funding_watermarks
                .insert(fwm.account_key(), fwm.clone());
        }
        for (acct, fid, attr) in &recovered.fill_attributions {
            ledger
                .fill_attributions
                .insert((acct.clone(), fid.clone()), attr.clone());
        }
        // Derive fallback fill attributions from recovered orders & positions if not explicitly stored.
        let mut ord_by_cid: FxHashMap<&str, &TrackedOrder> = FxHashMap::default();
        for ord in &recovered.orders {
            ord_by_cid.insert(ord.client_order_id.as_str(), ord);
        }
        let mut pos_by_pair: FxHashMap<&str, &PairPosition> = FxHashMap::default();
        for pos in &recovered.positions {
            pos_by_pair.insert(pos.economic_id.as_str(), pos);
            pos_by_pair.insert(pos.pair_id.as_str(), pos);
        }
        let locks: FxHashSet<_> = recovered
            .reconcile_locks
            .iter()
            .map(|(key, _)| key.as_str())
            .collect();
        for fill in &recovered.fills {
            let mut fill = fill.clone();
            fill.normalize_ids();
            let acct = fill.account_key();
            if !ledger
                .fill_attributions
                .contains_key(&(acct.clone(), fill.fill_id.clone()))
            {
                if let Some(attr) = Self::infer_fill_attribution(&fill, &ord_by_cid, &pos_by_pair) {
                    ledger
                        .fill_attributions
                        .insert((acct.clone(), fill.fill_id.clone()), attr);
                }
            }
            if !fill.fill_id.starts_with("exec:")
                && (locks.contains(
                    crate::oms::SingleWriterOms::pending_key_for_account(&acct, &fill.fill_id)
                        .as_str(),
                ) || locks.contains(
                    crate::oms::SingleWriterOms::pending_key(fill.venue, &fill.fill_id).as_str(),
                ))
            {
                ledger.publish_pending(fill);
                continue;
            }
            if Self::is_valid_fill_record(&fill) {
                ledger.apply_fill_in_memory(fill);
            }
        }
        for alloc in &recovered.funding_allocations {
            ledger
                .funding_allocations
                .entry(alloc.account_key())
                .or_default()
                .insert(alloc.settlement_id.clone(), alloc.clone());
        }
        ledger.funding_allocation_revisions = recovered.funding_allocation_revisions.clone();
        for fs in &recovered.funding_settlements {
            let mut checked = fs.clone();
            checked.normalize_ids();
            let acct = checked.account_key();
            let has_persisted_alloc = ledger
                .funding_allocations
                .get(&acct)
                .is_some_and(|m| m.contains_key(&checked.settlement_id));
            if !has_persisted_alloc && !recovered.positions.is_empty() {
                checked.pair_id =
                    crate::oms::SingleWriterOms::funding_owner(recovered.positions.iter(), &checked);
            }
            ledger.apply_funding_in_memory(&checked);
        }
        for cf in &recovered.account_cashflows {
            ledger
                .account_cashflows
                .entry(cf.account_key())
                .or_default()
                .insert(cf.event_id.clone(), cf.clone());
        }
        for entry in &recovered.account_ledger_entries {
            ledger
                .account_ledger_entries
                .entry(entry.account_key())
                .or_default()
                .insert(entry.entry_id.clone(), entry.clone());
        }
        for sub in &recovered.strategy_subledger_entries {
            ledger
                .strategy_subledger_entries
                .entry(sub.account_key())
                .or_default()
                .insert(sub.entry_id.clone(), sub.clone());
        }
        ledger
    }

    #[inline]
    pub const fn cost_basis_method(&self) -> CostBasisMethod {
        self.cost_basis_method
    }

    #[inline]
    pub fn set_cost_basis_method(&mut self, method: CostBasisMethod) {
        self.cost_basis_method = method;
    }

    #[inline]
    pub const fn venue_funding_rule(&self, venue: Venue) -> VenueFundingRule {
        self.venue_funding_rules[venue.idx()]
    }

    #[inline]
    pub fn set_venue_funding_rule(&mut self, rule: VenueFundingRule) {
        self.venue_funding_rules[rule.venue.idx()] = rule;
    }

    pub fn fill_attribution(&self, acct: &AccountKey, fill_id: &str) -> Option<&FillAttribution> {
        self.fill_attributions
            .get(&(acct.clone(), fill_id.to_string()))
    }

    pub fn set_fill_attribution_in_memory(
        &mut self,
        acct: &AccountKey,
        fill_id: &str,
        mut attr: FillAttribution,
    ) {
        attr.currency = normalize_currency(&attr.currency);
        self.fill_attributions
            .insert((acct.clone(), fill_id.to_string()), attr);
    }

    fn infer_fill_attribution(
        fill: &FillRecord,
        ord_by_cid: &FxHashMap<&str, &TrackedOrder>,
        pos_by_pair: &FxHashMap<&str, &PairPosition>,
    ) -> Option<FillAttribution> {
        if let Some(cid) = fill.client_order_id.as_deref() {
            if let Some(ord) = ord_by_cid.get(cid) {
                let strat = if !ord.strategy_instance_id.trim().is_empty() {
                    ord.strategy_instance_id.clone()
                } else {
                    pos_by_pair
                        .get(ord.pair_id.as_str())
                        .map(|p| p.strategy_instance_id.clone())
                        .unwrap_or_default()
                };
                let leg = if !ord.leg_id.trim().is_empty() {
                    ord.leg_id.clone()
                } else {
                    pos_by_pair
                        .get(ord.pair_id.as_str())
                        .map(|p| p.leg_id_for_venue(ord.venue))
                        .unwrap_or_else(|| format!("{}:{}", ord.pair_id, ord.venue.as_str()))
                };
                let pair_id = pos_by_pair
                    .get(ord.pair_id.as_str())
                    .map(|p| p.economic_id.clone())
                    .unwrap_or_else(|| ord.pair_id.clone());
                return Some(FillAttribution {
                    strategy_instance_id: strat,
                    pair_id,
                    leg_id: leg,
                    currency: DEFAULT_CURRENCY.to_string(),
                });
            }
        }
        if let Some(pid) = fill.pair_id.as_deref() {
            if let Some(pos) = pos_by_pair.get(pid) {
                return Some(FillAttribution {
                    strategy_instance_id: pos.strategy_instance_id.clone(),
                    pair_id: pos.economic_id.clone(),
                    leg_id: pos.leg_id_for_venue(fill.venue),
                    currency: DEFAULT_CURRENCY.to_string(),
                });
            }
            return Some(FillAttribution {
                strategy_instance_id: String::new(),
                pair_id: pid.to_string(),
                leg_id: format!("{pid}:{}", fill.venue.as_str()),
                currency: DEFAULT_CURRENCY.to_string(),
            });
        }
        None
    }

    #[inline]
    pub const fn realized_trade_pnl(&self) -> Usd {
        self.realized_trade_pnl
    }

    #[inline]
    pub const fn total_fees(&self) -> Fee {
        self.total_fees
    }

    #[inline]
    pub const fn total_funding(&self) -> Usd {
        self.total_funding
    }

    #[inline]
    pub const fn realized_net_pnl(&self) -> Usd {
        Usd::from_raw(
            self.realized_trade_pnl
                .raw()
                .saturating_sub(self.total_fees.raw())
                .saturating_add(self.total_funding.raw()),
        )
    }

    #[inline]
    pub const fn fill_count(&self) -> usize {
        self.total_fill_count
    }

    /// Recompute exact 3-state `FeeStatus` counts `(missing, confirmed_zero, reported)` directly
    /// from the final authoritative deduplicated fills in memory.
    pub fn fee_status_counts(&self) -> (usize, usize, usize) {
        let mut missing = 0usize;
        let mut confirmed_zero = 0usize;
        let mut reported = 0usize;
        for acct_map in self.fills.values() {
            for rec in acct_map.values() {
                match rec.fee_status {
                    FeeStatus::Missing => missing += 1,
                    FeeStatus::ConfirmedZero => confirmed_zero += 1,
                    FeeStatus::Reported(_) => reported += 1,
                }
            }
        }
        (missing, confirmed_zero, reported)
    }

    /// Atomically replace all prior OMS execution fills (`oms_exec`) for exact `(account, client_order_id)`
    /// with exact trade-reconciled execution fills, recomputing BOTH already-closed FIFO realized PnL
    /// AND remaining open lot cost basis deterministically.
    pub(crate) fn replace_order_execution_fills(
        &mut self,
        acct: &AccountKey,
        client_order_id: &str,
        new_fills: Vec<FillRecord>,
    ) {
        let old_keys: Vec<String> = self
            .fills
            .get(acct)
            .map(|m| {
                m.iter()
                    .filter(|(k, rec)| {
                        k.starts_with("exec:")
                            && rec.client_order_id.as_deref() == Some(client_order_id)
                    })
                    .map(|(k, _)| k.clone())
                    .collect()
            })
            .unwrap_or_default();

        let mut affected_symbols: FxHashSet<String> = FxHashSet::default();
        for k in old_keys {
            if let Some(old_rec) = self.fills.get_mut(acct).and_then(|m| m.remove(&k)) {
                self.total_fill_count = self.total_fill_count.saturating_sub(1);
                let old_fee = old_rec.fee_status.fee_usd_or_zero();
                if !old_fee.is_zero() {
                    self.total_fees -= old_fee;
                }
                if let Some(ref oid) = old_rec.exchange_order_id {
                    if let Some(oid_map) = self.oid_fills_index.get_mut(acct) {
                        if let Some(list) = oid_map.get_mut(oid) {
                            list.retain(|fid| fid != &k);
                            if list.is_empty() {
                                oid_map.remove(oid);
                            }
                        }
                    }
                }
                self.fee_conflicts
                    .retain(|c| !(c.account_key() == *acct && c.fill_id == k));
                affected_symbols.insert(old_rec.symbol);
            }
        }

        for mut nf in new_fills {
            nf.environment = acct.environment.clone();
            nf.venue = acct.venue;
            nf.account_id = acct.account_id.clone();
            affected_symbols.insert(nf.symbol.clone());
            self.apply_fill_in_memory(nf);
        }

        for sym in affected_symbols {
            self.recompute_fifo_for_account_symbol(acct, &sym);
        }
        self.recompute_all_pair_summaries();
    }

    #[inline]
    pub(crate) fn publish_pending(&mut self, mut f: FillRecord) {
        f.normalize_ids();
        let acct = f.account_key();
        self.pending
            .entry(acct)
            .or_default()
            .insert(f.fill_id.clone(), f);
    }

    pub(crate) fn take_pending_for_account(
        &mut self,
        acct: &AccountKey,
        id: &str,
    ) -> Option<FillRecord> {
        self.pending.get_mut(acct).and_then(|m| m.remove(id))
    }

    pub(crate) fn take_pending(&mut self, v: Venue, id: &str) -> Option<FillRecord> {
        let default_key = AccountKey::legacy_default(v);
        if let Some(found) = self.take_pending_for_account(&default_key, id) {
            return Some(found);
        }
        let matching_key = self
            .pending
            .iter()
            .find(|(k, m)| k.venue == v && m.contains_key(id))
            .map(|(k, _)| k.clone());
        matching_key.and_then(|k| self.pending.get_mut(&k).and_then(|m| m.remove(id)))
    }

    /// Remove a previously held raw/pending fill in memory (when superseded by an OMS execution lot)
    /// without reloading all SQLite tables.
    pub(crate) fn discard_raw_or_pending(&mut self, acct: &AccountKey, id: &str) {
        if let Some(pm) = self.pending.get_mut(acct) {
            pm.remove(id);
        }
        if let Some(old_rec) = self.fills.get_mut(acct).and_then(|m| m.remove(id)) {
            self.total_fill_count = self.total_fill_count.saturating_sub(1);
            let old_fee = old_rec.fee_status.fee_usd_or_zero();
            if !old_fee.is_zero() {
                self.total_fees -= old_fee;
            }
            if let Some(ref oid) = old_rec.exchange_order_id {
                if let Some(oid_map) = self.oid_fills_index.get_mut(acct) {
                    if let Some(list) = oid_map.get_mut(oid) {
                        list.retain(|fid| fid != id);
                        if list.is_empty() {
                            oid_map.remove(oid);
                        }
                    }
                }
            }
            self.fee_conflicts
                .retain(|c| !(c.account_key() == *acct && c.fill_id == id));
            self.recompute_fifo_for_account_symbol(acct, &old_rec.symbol);
            self.recompute_all_pair_summaries();
        }
    }
    pub(crate) fn pending_fills(&self) -> impl Iterator<Item = &FillRecord> {
        self.pending.values().flat_map(|m| m.values())
    }

    pub(crate) fn is_pending_for_account(&self, acct: &AccountKey, id: &str) -> bool {
        self.pending
            .get(acct)
            .is_some_and(|m| m.contains_key(id))
    }

    pub(crate) fn venue_pending(&self, v: Venue) -> bool {
        self.pending
            .iter()
            .any(|(k, m)| k.venue == v && !m.is_empty())
    }

    pub fn pending_count(&self) -> usize {
        self.pending.values().map(|x| x.len()).sum()
    }

    pub(crate) fn account_pending(&self, acct: &AccountKey) -> bool {
        self.pending.get(acct).is_some_and(|m| !m.is_empty())
    }

    pub fn get_fill_for_account(&self, acct: &AccountKey, fill_id: &str) -> Option<&FillRecord> {
        self.fills
            .get(acct)
            .and_then(|m| m.get(fill_id))
            .or_else(|| self.pending.get(acct).and_then(|m| m.get(fill_id)))
    }

    /// Single-account convenience lookup: checks legacy default key first, then unique match on `venue`.
    pub fn get_fill(&self, venue: Venue, fill_id: &str) -> Option<&FillRecord> {
        let def = AccountKey::legacy_default(venue);
        if let Some(rec) = self.get_fill_for_account(&def, fill_id) {
            return Some(rec);
        }
        let mut found: Option<&FillRecord> = None;
        for (k, m) in &self.fills {
            if k.venue == venue {
                if let Some(r) = m.get(fill_id) {
                    if found.is_some() {
                        return None;
                    }
                    found = Some(r);
                }
            }
        }
        if found.is_some() {
            return found;
        }
        for (k, m) in &self.pending {
            if k.venue == venue {
                if let Some(r) = m.get(fill_id) {
                    if found.is_some() {
                        return None;
                    }
                    found = Some(r);
                }
            }
        }
        found
    }

    pub fn fills_for_account(&self, acct: &AccountKey) -> Vec<&FillRecord> {
        let mut out: Vec<&FillRecord> = self
            .fills
            .get(acct)
            .map(|m| m.values().collect())
            .unwrap_or_default();
        out.sort_by(|a, b| {
            (a.settle_ts_ms, a.fill_id.as_str()).cmp(&(b.settle_ts_ms, b.fill_id.as_str()))
        });
        out
    }

    pub fn fills(&self) -> Vec<&FillRecord> {
        let mut out: Vec<&FillRecord> = self.fills.values().flat_map(|m| m.values()).collect();
        out.sort_by(|a, b| {
            (
                a.environment.as_str(),
                a.venue,
                a.account_id.as_str(),
                a.settle_ts_ms,
                a.fill_id.as_str(),
            )
                .cmp(&(
                    b.environment.as_str(),
                    b.venue,
                    b.account_id.as_str(),
                    b.settle_ts_ms,
                    b.fill_id.as_str(),
                ))
        });
        out
    }

    #[inline]
    pub fn watermark_for_account(&self, acct: &AccountKey) -> Option<&VenueWatermark> {
        self.watermarks.get(acct)
    }

    pub fn watermark(&self, venue: Venue) -> Option<&VenueWatermark> {
        let def = AccountKey::legacy_default(venue);
        if let Some(w) = self.watermarks.get(&def) {
            return Some(w);
        }
        let mut iter = self.watermarks.iter().filter(|(k, _)| k.venue == venue);
        let first = iter.next().map(|(_, w)| w)?;
        if iter.next().is_some() {
            return None;
        }
        Some(first)
    }

    #[inline]
    pub fn funding_watermark_for_account(&self, acct: &AccountKey) -> Option<&VenueWatermark> {
        self.funding_watermarks.get(acct)
    }

    pub fn funding_watermark(&self, venue: Venue) -> Option<&VenueWatermark> {
        let def = AccountKey::legacy_default(venue);
        if let Some(w) = self.funding_watermarks.get(&def) {
            return Some(w);
        }
        let mut iter = self
            .funding_watermarks
            .iter()
            .filter(|(k, _)| k.venue == venue);
        let first = iter.next().map(|(_, w)| w)?;
        if iter.next().is_some() {
            return None;
        }
        Some(first)
    }

    pub fn set_funding_watermark(
        &mut self,
        storage: &mut Storage,
        wm: VenueWatermark,
    ) -> Result<(), CoreError> {
        let batch = AtomicWriteBatch {
            funding_watermark: Some(&wm),
            ..Default::default()
        };
        storage.commit_batch(&batch)?;
        self.publish_funding_watermark(wm);
        Ok(())
    }

    pub(crate) fn publish_funding_watermark(&mut self, wm: VenueWatermark) {
        self.funding_watermarks.insert(wm.account_key(), wm);
    }

    pub fn funding_settlements_for_account(&self, acct: &AccountKey) -> Vec<&FundingSettlement> {
        let mut out: Vec<&FundingSettlement> = self
            .funding_settlements
            .get(acct)
            .map(|m| m.values().collect())
            .unwrap_or_default();
        out.sort_by(|a, b| {
            (a.settle_ts_ms, a.settlement_id.as_str())
                .cmp(&(b.settle_ts_ms, b.settlement_id.as_str()))
        });
        out
    }

    #[inline]
    pub fn funding_settlement_count(&self) -> usize {
        self.funding_settlements.values().map(|m| m.len()).sum()
    }

    pub fn funding_settlements(&self) -> Vec<&FundingSettlement> {
        let mut out: Vec<&FundingSettlement> = self
            .funding_settlements
            .values()
            .flat_map(|m| m.values())
            .collect();
        out.sort_by(|a, b| {
            (
                a.environment.as_str(),
                a.venue,
                a.account_id.as_str(),
                a.settle_ts_ms,
                a.settlement_id.as_str(),
            )
                .cmp(&(
                    b.environment.as_str(),
                    b.venue,
                    b.account_id.as_str(),
                    b.settle_ts_ms,
                    b.settlement_id.as_str(),
                ))
        });
        out
    }

    /// Compute an exact, non-overlapping PnL report strictly scoped to `[window_start_ms, window_end_ms]`.
    pub fn window_pnl_report(
        &self,
        window_start_ms: i64,
        window_end_ms: i64,
        start_unrealized_pnl: Usd,
        end_unrealized_pnl: Usd,
    ) -> WindowPnlReport {
        let mut window_realized_trade_pnl = Usd::ZERO;
        let mut window_fees_usd = Usd::ZERO;
        let mut window_fill_count = 0usize;
        let mut missing_fee_fill_count = 0usize;

        for acct_fills in self.fills.values() {
            let mut by_sym: FxHashMap<&str, Vec<&FillRecord>> = FxHashMap::default();
            for rec in acct_fills.values() {
                if rec.settle_ts_ms <= window_end_ms {
                    by_sym.entry(rec.symbol.as_str()).or_default().push(rec);
                }
            }
            for mut sym_fills in by_sym.into_values() {
                sym_fills.sort_by(|a, b| {
                    (a.settle_ts_ms, a.fill_id.as_str()).cmp(&(b.settle_ts_ms, b.fill_id.as_str()))
                });
                let mut lots: VecDeque<FifoLot> = VecDeque::new();
                for rec in sym_fills {
                    let mut remaining = rec.qty;
                    let mut realized_step = Usd::ZERO;
                    while remaining.is_positive() {
                        let Some(front) = lots.front_mut() else {
                            break;
                        };
                        if front.side == rec.side {
                            break;
                        }
                        let matched = remaining.min(front.qty);
                        let diff_raw = match front.side {
                            Side::Buy => rec.price.raw() - front.price.raw(),
                            Side::Sell => front.price.raw() - rec.price.raw(),
                        };
                        let pnl_raw = (diff_raw as i128 * matched.raw() as i128)
                            / crate::fixed::SCALE_I128;
                        realized_step += Usd::from_raw(pnl_raw);
                        front.qty = front.qty.saturating_sub(matched);
                        remaining = remaining.saturating_sub(matched);
                        if front.qty.is_zero() {
                            lots.pop_front();
                        }
                    }
                    if remaining.is_positive() {
                        lots.push_back(FifoLot {
                            side: rec.side,
                            qty: remaining,
                            price: rec.price,
                        });
                    }
                    if rec.settle_ts_ms >= window_start_ms && rec.settle_ts_ms <= window_end_ms {
                        window_realized_trade_pnl += realized_step;
                        window_fill_count += 1;
                        match rec.fee_status {
                            FeeStatus::Missing => missing_fee_fill_count += 1,
                            FeeStatus::ConfirmedZero => {}
                            FeeStatus::Reported(f) => window_fees_usd += f,
                        }
                    }
                }
            }
        }

        let mut window_funding_usd = Usd::ZERO;
        for acct_fs in self.funding_settlements.values() {
            for fs in acct_fs.values() {
                if fs.settle_ts_ms >= window_start_ms && fs.settle_ts_ms <= window_end_ms {
                    window_funding_usd += fs.amount_usd;
                }
            }
        }

        let unrealized_pnl_delta = end_unrealized_pnl - start_unrealized_pnl;
        let net_window_pnl = Usd::from_raw(
            window_realized_trade_pnl
                .raw()
                .saturating_add(unrealized_pnl_delta.raw())
                .saturating_add(window_funding_usd.raw())
                .saturating_sub(window_fees_usd.raw()),
        );
        WindowPnlReport {
            window_start_ms,
            window_end_ms,
            window_realized_trade_pnl,
            start_unrealized_pnl,
            end_unrealized_pnl,
            unrealized_pnl_delta,
            window_funding_usd,
            window_fees_usd,
            window_fill_count,
            missing_fee_fill_count,
            fee_verification_pending: missing_fee_fill_count > 0,
            net_window_pnl,
        }
    }

    #[inline]
    pub fn pair_pnl(&self, pair_id: &str) -> Option<&PairPnlSummary> {
        self.pair_pnls.get(pair_id)
    }

    #[inline]
    pub fn fee_conflicts(&self) -> &[FeeConflictRecord] {
        &self.fee_conflicts
    }

    #[inline]
    pub fn has_funding_settlement_for_account(
        &self,
        acct: &AccountKey,
        settlement_id: &str,
    ) -> bool {
        self.funding_ids
            .get(acct)
            .is_some_and(|set| set.contains(settlement_id))
    }

    pub fn has_funding_settlement(&self, venue: Venue, settlement_id: &str) -> bool {
        let def = AccountKey::legacy_default(venue);
        if self.has_funding_settlement_for_account(&def, settlement_id) {
            return true;
        }
        self.funding_ids
            .iter()
            .any(|(k, set)| k.venue == venue && set.contains(settlement_id))
    }

    #[inline]
    pub fn is_valid_fill_record(fill: &FillRecord) -> bool {
        !fill.fill_id.trim().is_empty()
            && !fill.symbol.trim().is_empty()
            && fill.qty.is_positive()
            && fill.price.is_positive()
            && fill.settle_ts_ms > 0
    }

    #[inline]
    pub fn is_valid_funding_settlement(fs: &FundingSettlement) -> bool {
        !fs.settlement_id.trim().is_empty()
            && !fs.symbol.trim().is_empty()
            && fs.settle_ts_ms > 0
    }

    #[inline]
    fn has_recorded_fee_conflict(
        &self,
        acct: &AccountKey,
        fill_id: &str,
        prev_fee: FeeStatus,
        incoming_fee: FeeStatus,
    ) -> bool {
        let norm = |f: FeeStatus| match f {
            FeeStatus::Reported(v) if v.is_zero() => FeeStatus::ConfirmedZero,
            other => other,
        };
        let prev_n = norm(prev_fee);
        let inc_n = norm(incoming_fee);
        self.fee_conflicts.iter().any(|c| {
            c.account_key() == *acct
                && c.fill_id == fill_id
                && norm(c.prev_fee) == prev_n
                && norm(c.incoming_fee) == inc_n
        })
    }

    /// Operator resolution for an external fill fee conflict scoped to `acct`.
    pub fn resolve_fee_conflict_for_account(
        &mut self,
        storage: &mut Storage,
        acct: &AccountKey,
        fill_id: &str,
        accepted_fee: FeeStatus,
        now_ms: i64,
    ) -> Result<bool, CoreError> {
        let Some(orig) = self
            .fills
            .get(acct)
            .and_then(|m| m.get(fill_id))
            .cloned()
        else {
            return Ok(false);
        };
        let norm_fee = match accepted_fee {
            FeeStatus::Reported(v) if v.is_zero() => FeeStatus::ConfirmedZero,
            other => other,
        };
        let mut updated = orig.clone();
        updated.fee_status = norm_fee;
        updated.backfill_ts_ms = updated.backfill_ts_ms.max(now_ms);
        let mut batch = AtomicWriteBatch::default();
        batch.fills.push(&updated);
        let detail = format!("{acct}:{fill_id} accepted_fee={norm_fee:?}");
        batch
            .risk_events
            .push(("LEDGER_FEE_CONFLICT_RESOLVED", detail.as_str(), now_ms));
        storage.commit_batch(&batch)?;

        let old_fee = orig.fee_status.fee_usd_or_zero();
        let new_fee = updated.fee_status.fee_usd_or_zero();
        self.total_fees += new_fee - old_fee;
        self.fills
            .entry(acct.clone())
            .or_default()
            .insert(fill_id.to_string(), updated);
        self.fee_conflicts
            .retain(|c| !(c.account_key() == *acct && c.fill_id == fill_id));
        self.recompute_all_pair_summaries();
        Ok(true)
    }

    pub fn resolve_fee_conflict(
        &mut self,
        storage: &mut Storage,
        venue: Venue,
        fill_id: &str,
        accepted_fee: FeeStatus,
        now_ms: i64,
    ) -> Result<bool, CoreError> {
        let def = AccountKey::legacy_default(venue);
        if self.fills.get(&def).is_some_and(|m| m.contains_key(fill_id)) {
            return self.resolve_fee_conflict_for_account(
                storage,
                &def,
                fill_id,
                accepted_fee,
                now_ms,
            );
        }
        let matching: Vec<AccountKey> = self
            .fills
            .iter()
            .filter(|(k, m)| k.venue == venue && m.contains_key(fill_id))
            .map(|(k, _)| k.clone())
            .collect();
        if matching.len() == 1 {
            self.resolve_fee_conflict_for_account(
                storage,
                &matching[0],
                fill_id,
                accepted_fee,
                now_ms,
            )
        } else {
            Ok(false)
        }
    }

    /// Stage a single fill against current in-memory state WITHOUT mutating memory.
    fn stage_fill(existing: Option<&FillRecord>, mut incoming: FillRecord) -> StagedFill {
        if let FeeStatus::Reported(v) = incoming.fee_status {
            if v.is_zero() {
                incoming.fee_status = FeeStatus::ConfirmedZero;
            }
        }
        match existing {
            None => StagedFill {
                record: incoming,
                mutated: true,
                fee_conflict: false,
            },
            Some(prev) => {
                let mut merged = prev.clone();
                let (merged_fee, _fee_delta, fee_conflict) =
                    Self::merge_fill_fee(prev.fee_status, incoming.fee_status);
                let mut mutated = merged_fee != prev.fee_status || fee_conflict;
                merged.fee_status = merged_fee;

                if merged.client_order_id.is_none() && incoming.client_order_id.is_some() {
                    merged.client_order_id = incoming.client_order_id;
                    mutated = true;
                }
                if merged.exchange_order_id.is_none() && incoming.exchange_order_id.is_some() {
                    merged.exchange_order_id = incoming.exchange_order_id;
                    mutated = true;
                }
                if merged.pair_id.is_none() && incoming.pair_id.is_some() {
                    merged.pair_id = incoming.pair_id;
                    mutated = true;
                }
                if incoming.backfill_ts_ms > merged.backfill_ts_ms && mutated {
                    merged.backfill_ts_ms = incoming.backfill_ts_ms;
                }
                StagedFill {
                    record: merged,
                    mutated,
                    fee_conflict,
                }
            }
        }
    }

    pub(crate) fn publish_execution(&mut self, f: FillRecord) {
        self.apply_fill_in_memory(f);
    }

    pub(crate) fn compatible(a: &FillRecord, b: &FillRecord) -> bool {
        let aa = a.account_key();
        let ba = b.account_key();
        let acct_ok = aa == ba
            || (a.venue == b.venue
                && (aa == AccountKey::legacy_default(a.venue)
                    || ba == AccountKey::legacy_default(b.venue)));
        acct_ok
            && a.symbol == b.symbol
            && a.side == b.side
            && a.qty == b.qty
            && a.price == b.price
            && [
                (&a.client_order_id, &b.client_order_id),
                (&a.exchange_order_id, &b.exchange_order_id),
                (&a.pair_id, &b.pair_id),
            ]
            .iter()
            .all(|(x, y)| x.is_none() || y.is_none() || x == y)
    }

    /// Validate, commit atomically to SQLite FIRST, and ONLY then publish into memory!
    pub fn ingest_fill(
        &mut self,
        storage: &mut Storage,
        fill: FillRecord,
    ) -> Result<FillIngestResult, CoreError> {
        let mut fill = fill;
        fill.normalize_ids();
        if !Self::is_valid_fill_record(&fill) {
            return Err(CoreError::InvariantViolation(format!(
                "invalid fill record: id='{}' sym='{}' qty={} px={} settle_ts={}",
                fill.fill_id, fill.symbol, fill.qty, fill.price, fill.settle_ts_ms
            )));
        }

        let acct = fill.account_key();
        if self
            .get_fill_for_account(&acct, &fill.fill_id)
            .is_some_and(|prev| !Self::compatible(prev, &fill))
        {
            return Err(CoreError::InvariantViolation(
                "conflicting fill identity".into(),
            ));
        }
        let existing = self.fills.get(&acct).and_then(|m| m.get(fill.fill_id.as_str()));
        let staged = Self::stage_fill(existing, fill.clone());

        if staged.mutated {
            let pending_realloc = if self.has_funding_settlement_after(
                &acct,
                &staged.record.symbol,
                staged.record.settle_ts_ms,
            ) {
                Some(PendingFundingReallocation {
                    environment: acct.environment.clone(),
                    venue: acct.venue,
                    account_id: acct.account_id.clone(),
                    symbol: staged.record.symbol.clone(),
                    min_affected_ts_ms: staged.record.settle_ts_ms,
                    reason: format!("late_fill_or_update:{}", staged.record.fill_id),
                    created_ms: staged.record.backfill_ts_ms.max(staged.record.settle_ts_ms),
                })
            } else {
                None
            };
            let mut batch = AtomicWriteBatch::default();
            batch.fills.push(&staged.record);
            if let Some(ref task) = pending_realloc {
                batch.upsert_pending_funding_reallocations.push(task);
            }
            if staged.fee_conflict {
                batch.risk_events.push((
                    "LEDGER_FEE_CONFLICT",
                    staged.record.fill_id.as_str(),
                    staged.record.backfill_ts_ms,
                ));
            }
            // Commit to SQLite BEFORE publishing in memory!
            storage.commit_batch(&batch)?;
        }

        let (res, _) = self.apply_fill_in_memory(fill);
        Ok(res)
    }

    /// Commit-before-publish paginated fill ingestion strictly scoped to `acct`.
    pub fn ingest_fills_page_for_account(
        &mut self,
        storage: &mut Storage,
        acct: &AccountKey,
        page: FillPage,
        now_ms: i64,
    ) -> Result<FillPageIngestOutcome, CoreError> {
        let mut invalid_records = 0usize;
        let mut max_settle_ts = self
            .watermarks
            .get(acct)
            .map(|w| w.last_settle_ts_ms)
            .unwrap_or(0);

        let mut staged_map: FxHashMap<String, StagedFill> = FxHashMap::default();
        let mut valid_inputs: Vec<FillRecord> = Vec::with_capacity(page.fills.len());
        let mut new_fee_conflict_ids: Vec<String> = Vec::new();
        let mut newly_quarantined_invalid: Vec<(String, String)> = Vec::new();

        for mut rec in page.fills {
            let explicit_env_conflict = !rec.environment.trim().is_empty()
                && rec.environment != DEFAULT_ACCOUNT_ENV
                && rec.environment != acct.environment;
            let explicit_acct_conflict = !rec.account_id.trim().is_empty()
                && rec.account_id != DEFAULT_ACCOUNT_ID
                && rec.account_id != acct.account_id;
            if rec.venue != acct.venue
                || explicit_env_conflict
                || explicit_acct_conflict
                || !Self::is_valid_fill_record(&rec)
            {
                if !rec.fill_id.trim().is_empty()
                    && storage.is_quarantined_invalid_fill_resolved_for_account(acct, &rec.fill_id)?
                {
                    continue;
                }
                invalid_records += 1;
                if !rec.fill_id.trim().is_empty() {
                    newly_quarantined_invalid.push((
                        rec.fill_id.clone(),
                        format!(
                            "invalid_fill_record:acct={acct}:venue={}:sym={}:qty={}:px={}:ts={}",
                            rec.venue, rec.symbol, rec.qty, rec.price, rec.settle_ts_ms
                        ),
                    ));
                }
                continue;
            }
            rec.environment = acct.environment.clone();
            rec.account_id = acct.account_id.clone();
            rec.normalize_ids();
            if rec.backfill_ts_ms == 0 {
                rec.backfill_ts_ms = now_ms;
            }
            max_settle_ts = max_settle_ts.max(rec.settle_ts_ms);
            let prev = staged_map
                .get(rec.fill_id.as_str())
                .map(|s| &s.record)
                .or_else(|| self.fills.get(acct).and_then(|m| m.get(rec.fill_id.as_str())));
            if prev.is_some_and(|p| !Self::compatible(p, &rec)) {
                if storage.is_quarantined_invalid_fill_resolved_for_account(acct, &rec.fill_id)? {
                    continue;
                }
                invalid_records += 1;
                newly_quarantined_invalid.push((
                    rec.fill_id.clone(),
                    format!("incompatible_duplicate_fill:{acct}:{}", rec.fill_id),
                ));
                continue;
            }
            let prev_fee_before = prev.map(|p| p.fee_status);
            let mut st = Self::stage_fill(prev, rec.clone());
            if st.fee_conflict {
                let already = prev_fee_before.is_some_and(|pf| {
                    self.has_recorded_fee_conflict(acct, &rec.fill_id, pf, rec.fee_status)
                });
                if already {
                    st.fee_conflict = false;
                    if prev.is_some_and(|p| st.record.fee_status == p.fee_status) {
                        st.mutated = false;
                    }
                } else if !new_fee_conflict_ids.iter().any(|id| id == &rec.fill_id) {
                    new_fee_conflict_ids.push(rec.fill_id.clone());
                }
            }
            if let Some(earlier) = staged_map.get(&rec.fill_id) {
                st.mutated |= earlier.mutated;
                st.fee_conflict |= earlier.fee_conflict;
            }
            staged_map.insert(rec.fill_id.clone(), st);
            valid_inputs.push(rec);
        }

        for (fid, reason) in &newly_quarantined_invalid {
            storage.upsert_quarantined_invalid_fill_for_account(acct, fid, reason, now_ms)?;
        }

        let scan_cursor = storage.scan_cursor_for_account(acct)?;
        let pending = self.account_pending(acct);
        let valid = !page.has_missing_fields
            && invalid_records == 0
            && !staged_map.values().any(|s| s.fee_conflict);
        let cursor_ok = match page.next_cursor.as_deref() {
            Some(token) if !token.trim().is_empty() => !storage.seen_cursor_for_account(acct, token)?,
            _ => false,
        };
        let scanning = pending || scan_cursor.is_some();
        let scan_step = if !scanning {
            None
        } else if !pending {
            Some(None)
        } else if !valid {
            None
        } else if cursor_ok && page.has_more {
            let token = page.next_cursor.as_deref().unwrap();
            if !storage.scanned_for_account(acct, token)? {
                Some(Some(token.to_owned()))
            } else {
                Some(None)
            }
        } else {
            Some(None)
        };
        let all_already_ingested = staged_map.values().all(|s| !s.mutated);
        let same_cursor = page.next_cursor.is_some()
            && self
                .watermarks
                .get(acct)
                .is_some_and(|w| w.cursor == page.next_cursor);
        let terminal_none_cursor = !page.has_more && page.next_cursor.is_none();
        let can_advance_watermark = !scanning && valid && cursor_ok;
        let watermark_actually_progressed = can_advance_watermark;
        let complete = !scanning
            && !page.has_more
            && valid
            && (cursor_ok || terminal_none_cursor || (all_already_ingested && same_cursor));
        let new_wm = if watermark_actually_progressed {
            Some(VenueWatermark::for_account(
                acct,
                page.next_cursor,
                max_settle_ts,
                now_ms,
            ))
        } else {
            None
        };

        let mutated_records: Vec<&FillRecord> = staged_map
            .values()
            .filter(|s| s.mutated)
            .map(|s| &s.record)
            .collect();

        let mut batch = AtomicWriteBatch::default();
        let mut pending_reallocs: Vec<PendingFundingReallocation> = Vec::new();
        for rec in &mutated_records {
            if self.has_funding_settlement_after(acct, &rec.symbol, rec.settle_ts_ms) {
                pending_reallocs.push(PendingFundingReallocation {
                    environment: acct.environment.clone(),
                    venue: acct.venue,
                    account_id: acct.account_id.clone(),
                    symbol: rec.symbol.clone(),
                    min_affected_ts_ms: rec.settle_ts_ms,
                    reason: format!("late_backfill_fill:{}", rec.fill_id),
                    created_ms: now_ms.max(rec.settle_ts_ms),
                });
            }
        }
        if !complete || storage.history_incomplete_for_account(acct)? {
            batch.history_state = Some((acct.clone(), !complete));
        }
        if let Some(ref step) = scan_step {
            batch.scan_step = Some((acct.clone(), step.as_deref()));
        }
        for rec in &mutated_records {
            batch.fills.push(rec);
        }
        for task in &pending_reallocs {
            batch.upsert_pending_funding_reallocations.push(task);
        }
        if let Some(ref wm) = new_wm {
            batch.watermark = Some(wm);
        }
        for st in staged_map.values().filter(|s| s.fee_conflict) {
            batch
                .risk_events
                .push(("LEDGER_FEE_CONFLICT", &st.record.fill_id, now_ms));
        }
        let scope_label = acct.storage_scope();
        if !can_advance_watermark
            && (page.has_missing_fields || invalid_records > 0 || page.has_more)
        {
            batch
                .risk_events
                .push(("WATERMARK_HELD_INCOMPLETE_PAGE", scope_label.as_str(), now_ms));
        }
        if batch.history_state.is_some()
            || batch.scan_step.is_some()
            || !batch.fills.is_empty()
            || batch.watermark.is_some()
            || !batch.risk_events.is_empty()
        {
            storage.commit_batch(&batch)?;
        }

        let mut new_fills = 0usize;
        let mut fee_backfills = 0usize;
        let mut fee_conflicts = 0usize;
        for rec in valid_inputs {
            let is_new_conflict = new_fee_conflict_ids.iter().any(|id| id == &rec.fill_id);
            let (r, _) = self.apply_fill_in_memory(rec);
            if r.is_new_fill {
                new_fills += 1;
            } else if !r.fee_delta.is_zero() {
                fee_backfills += 1;
            }
            if r.fee_conflict && is_new_conflict {
                fee_conflicts += 1;
            }
        }
        if let Some(wm) = new_wm {
            self.watermarks.insert(acct.clone(), wm);
        }

        Ok(FillPageIngestOutcome {
            complete,
            new_fills,
            fee_backfills,
            fee_conflicts,
            invalid_records,
            watermark_advanced: watermark_actually_progressed,
        })
    }

    pub fn ingest_fills_page(
        &mut self,
        storage: &mut Storage,
        venue: Venue,
        page: FillPage,
        now_ms: i64,
    ) -> Result<FillPageIngestOutcome, CoreError> {
        self.ingest_fills_page_for_account(storage, &AccountKey::legacy_default(venue), page, now_ms)
    }

    /// Late order attribution scoped to `acct`.
    #[allow(clippy::too_many_arguments)]
    pub fn bind_late_order_attribution_for_account(
        &mut self,
        storage: &mut Storage,
        acct: &AccountKey,
        exchange_order_id: &str,
        client_order_id: &str,
        pair_id: &str,
        optional_fee_backfill: FeeStatus,
        now_ms: i64,
    ) -> Result<usize, CoreError> {
        if exchange_order_id.trim().is_empty()
            || client_order_id.trim().is_empty()
            || pair_id.trim().is_empty()
        {
            return Err(CoreError::InvariantViolation("blank attribution ID".into()));
        }
        let Some(fill_ids) = self
            .oid_fills_index
            .get(acct)
            .and_then(|m| m.get(exchange_order_id))
            .cloned()
        else {
            return Ok(0);
        };

        let single_fill = fill_ids.len() == 1;
        let mut staged_updates: Vec<(String, FillRecord, Fee, Option<FeeConflictRecord>)> =
            Vec::new();
        let mut affected_symbols: FxHashSet<String> = FxHashSet::default();

        for fid in &fill_ids {
            let Some(orig) = self.fills.get(acct).and_then(|m| m.get(fid.as_str())) else {
                continue;
            };
            if orig.pair_id.as_deref().is_some_and(|p| p != pair_id)
                || orig
                    .client_order_id
                    .as_deref()
                    .is_some_and(|c| c != client_order_id)
            {
                return Err(CoreError::InvariantViolation(
                    "conflicting late attribution".into(),
                ));
            }
            let mut rec = orig.clone();
            let mut changed = false;
            let mut fee_delta = Usd::ZERO;
            let mut conflict_rec = None;

            if rec.pair_id.is_none() {
                rec.pair_id = Some(pair_id.to_string());
                changed = true;
            }
            if rec.client_order_id.is_none() {
                rec.client_order_id = Some(client_order_id.to_string());
                changed = true;
            }

            if single_fill && optional_fee_backfill != FeeStatus::Missing {
                let prev = rec.fee_status;
                let (merged, delta, conflict) = Self::merge_fill_fee(prev, optional_fee_backfill);
                if merged != prev || conflict {
                    rec.fee_status = merged;
                    rec.backfill_ts_ms = now_ms;
                    fee_delta = delta;
                    if conflict {
                        conflict_rec = Some(FeeConflictRecord {
                            environment: acct.environment.clone(),
                            venue: acct.venue,
                            account_id: acct.account_id.clone(),
                            fill_id: rec.fill_id.clone(),
                            prev_fee: prev,
                            incoming_fee: optional_fee_backfill,
                            ts_ms: now_ms,
                        });
                    }
                    changed = true;
                }
            }

            if changed {
                affected_symbols.insert(rec.symbol.clone());
                staged_updates.push((fid.clone(), rec, fee_delta, conflict_rec));
            }
        }

        if !staged_updates.is_empty() {
            let mut pending_reallocs: Vec<PendingFundingReallocation> = Vec::new();
            for (_, rec, _, _) in &staged_updates {
                if self.has_funding_settlement_after(acct, &rec.symbol, rec.settle_ts_ms) {
                    pending_reallocs.push(PendingFundingReallocation {
                        environment: acct.environment.clone(),
                        venue: acct.venue,
                        account_id: acct.account_id.clone(),
                        symbol: rec.symbol.clone(),
                        min_affected_ts_ms: rec.settle_ts_ms,
                        reason: format!("late_order_attribution:{}", rec.fill_id),
                        created_ms: now_ms.max(rec.settle_ts_ms),
                    });
                }
            }
            let mut batch = AtomicWriteBatch::default();
            for (_, rec, _, _) in &staged_updates {
                batch.fills.push(rec);
            }
            for task in &pending_reallocs {
                batch.upsert_pending_funding_reallocations.push(task);
            }
            storage.commit_batch(&batch)?;

            for (fid, rec, fee_delta, conflict_rec) in staged_updates {
                self.fills
                    .entry(acct.clone())
                    .or_default()
                    .insert(fid, rec);
                if !fee_delta.is_zero() {
                    self.total_fees += fee_delta;
                }
                if let Some(c) = conflict_rec {
                    self.fee_conflicts.push(c);
                }
            }
            for sym in affected_symbols {
                self.recompute_fifo_for_account_symbol(acct, &sym);
            }
            self.recompute_all_pair_summaries();
        }

        Ok(fill_ids.len())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn bind_late_order_attribution(
        &mut self,
        storage: &mut Storage,
        venue: Venue,
        exchange_order_id: &str,
        client_order_id: &str,
        pair_id: &str,
        optional_fee_backfill: FeeStatus,
        now_ms: i64,
    ) -> Result<usize, CoreError> {
        let def = AccountKey::legacy_default(venue);
        if self
            .oid_fills_index
            .get(&def)
            .is_some_and(|m| m.contains_key(exchange_order_id))
        {
            return self.bind_late_order_attribution_for_account(
                storage,
                &def,
                exchange_order_id,
                client_order_id,
                pair_id,
                optional_fee_backfill,
                now_ms,
            );
        }
        let matching: Vec<AccountKey> = self
            .oid_fills_index
            .iter()
            .filter(|(k, m)| k.venue == venue && m.contains_key(exchange_order_id))
            .map(|(k, _)| k.clone())
            .collect();
        if matching.len() == 1 {
            return self.bind_late_order_attribution_for_account(
                storage,
                &matching[0],
                exchange_order_id,
                client_order_id,
                pair_id,
                optional_fee_backfill,
                now_ms,
            );
        }
        self.bind_late_order_attribution_for_account(
            storage,
            &def,
            exchange_order_id,
            client_order_id,
            pair_id,
            optional_fee_backfill,
            now_ms,
        )
    }

    /// Ingest a deduplicated funding settlement scoped by `(environment, venue, account_id, settlement_id)`.
    pub fn ingest_funding_settlement(
        &mut self,
        storage: &mut Storage,
        mut fs: FundingSettlement,
    ) -> Result<bool, CoreError> {
        fs.normalize_ids();
        if !Self::is_valid_funding_settlement(&fs) {
            return Err(CoreError::InvariantViolation(format!(
                "invalid funding settlement: id='{}' sym='{}' settle_ts={}",
                fs.settlement_id, fs.symbol, fs.settle_ts_ms
            )));
        }
        let acct = fs.account_key();
        if self.has_funding_settlement_for_account(&acct, &fs.settlement_id) {
            return Ok(false);
        }
        let mut batch = AtomicWriteBatch::default();
        batch.funding_settlements.push(&fs);
        storage.commit_batch(&batch)?;
        self.apply_funding_in_memory(&fs);
        Ok(true)
    }

    /// Publish an already-committed `FundingSettlement` into in-memory ledger state.
    pub fn publish_committed_funding_settlement(&mut self, fs: &FundingSettlement) -> bool {
        let mut fs = fs.clone();
        fs.normalize_ids();
        let acct = fs.account_key();
        if self.has_funding_settlement_for_account(&acct, &fs.settlement_id) {
            return false;
        }
        self.apply_funding_in_memory(&fs);
        true
    }

    fn apply_funding_in_memory(&mut self, fs: &FundingSettlement) {
        let acct = fs.account_key();
        if !self
            .funding_ids
            .entry(acct.clone())
            .or_default()
            .insert(fs.settlement_id.clone())
        {
            return;
        }
        self.funding_settlements
            .entry(acct.clone())
            .or_default()
            .insert(fs.settlement_id.clone(), fs.clone());
        self.total_funding += fs.amount_usd;
        if let Some(alloc) = self
            .funding_allocations
            .get(&acct)
            .and_then(|m| m.get(&fs.settlement_id))
            .cloned()
        {
            for leg_alloc in &alloc.allocations {
                if !leg_alloc.pair_id.trim().is_empty() {
                    self.pair_pnls
                        .entry(leg_alloc.pair_id.clone())
                        .or_default()
                        .total_funding += leg_alloc.amount_usd;
                }
            }
        } else if let Some(ref pid) = fs.pair_id {
            self.pair_pnls.entry(pid.clone()).or_default().total_funding += fs.amount_usd;
        }
    }

    /// Publish an already-committed funding settlement alongside its auditable allocation record,
    /// account general-ledger entry, and strategy sub-ledger entries into memory idempotently.
    pub fn publish_committed_funding_allocation(
        &mut self,
        fs: &FundingSettlement,
        alloc: FundingAllocationRecord,
        ledger_entry: AccountLedgerEntry,
        sub_entries: Vec<StrategySubLedgerEntry>,
    ) -> bool {
        let mut fs = fs.clone();
        fs.normalize_ids();
        let acct = fs.account_key();
        if self.has_funding_settlement_for_account(&acct, &fs.settlement_id) {
            return false;
        }
        self.funding_allocations
            .entry(acct.clone())
            .or_default()
            .insert(alloc.settlement_id.clone(), alloc);
        self.account_ledger_entries
            .entry(acct.clone())
            .or_default()
            .insert(ledger_entry.entry_id.clone(), ledger_entry);
        let sub_map = self.strategy_subledger_entries.entry(acct).or_default();
        for se in sub_entries {
            sub_map.insert(se.entry_id.clone(), se);
        }
        self.apply_funding_in_memory(&fs);
        true
    }

    /// Ingest a fill with explicit `(strategy_instance_id, pair_id, leg_id, currency)` attribution,
    /// atomically committing raw fill, attribution, general-ledger fee posting, and sub-ledger fee posting.
    pub fn ingest_fill_with_attribution(
        &mut self,
        storage: &mut Storage,
        mut fill: FillRecord,
        mut attr: FillAttribution,
    ) -> Result<FillIngestResult, CoreError> {
        fill.normalize_ids();
        attr.currency = normalize_currency(&attr.currency);
        if fill.pair_id.is_none() && !attr.pair_id.trim().is_empty() {
            fill.pair_id = Some(attr.pair_id.clone());
        }
        if !Self::is_valid_fill_record(&fill) {
            return Err(CoreError::InvariantViolation(format!(
                "invalid fill record: id='{}' sym='{}' qty={} px={} settle_ts={}",
                fill.fill_id, fill.symbol, fill.qty, fill.price, fill.settle_ts_ms
            )));
        }
        let acct = fill.account_key();
        if self
            .get_fill_for_account(&acct, &fill.fill_id)
            .is_some_and(|prev| !Self::compatible(prev, &fill))
        {
            return Err(CoreError::InvariantViolation(
                "conflicting fill identity".into(),
            ));
        }
        let existing = self.fills.get(&acct).and_then(|m| m.get(fill.fill_id.as_str()));
        let staged = Self::stage_fill(existing, fill.clone());
        let attr_changed = self
            .fill_attributions
            .get(&(acct.clone(), fill.fill_id.clone()))
            != Some(&attr);

        let fee_paid = staged.record.fee_status.fee_usd_or_zero();
        let fee_ledger_entry = if !fee_paid.is_zero() {
            Some(AccountLedgerEntry {
                entry_id: format!("fill:{}:fee", staged.record.fill_id),
                environment: acct.environment.clone(),
                venue: acct.venue,
                account_id: acct.account_id.clone(),
                event_type: AccountCashflowKind::Fee,
                source_event_id: staged.record.fill_id.clone(),
                currency: attr.currency.clone(),
                amount: -fee_paid,
                symbol: Some(staged.record.symbol.clone()),
                event_ts_ms: staged.record.settle_ts_ms,
                posted_ms: staged.record.backfill_ts_ms.max(staged.record.settle_ts_ms),
                raw_voucher_json: None,
            })
        } else {
            None
        };
        let fee_sub_entry = if !fee_paid.is_zero()
            && !attr.strategy_instance_id.trim().is_empty()
            && !attr.pair_id.trim().is_empty()
            && !attr.leg_id.trim().is_empty()
        {
            Some(StrategySubLedgerEntry {
                entry_id: format!(
                    "fill:{}:fee:{}:{}:{}",
                    staged.record.fill_id, attr.strategy_instance_id, attr.pair_id, attr.leg_id
                ),
                environment: acct.environment.clone(),
                venue: acct.venue,
                account_id: acct.account_id.clone(),
                source_event_type: AccountCashflowKind::Fee,
                source_event_id: staged.record.fill_id.clone(),
                strategy_instance_id: attr.strategy_instance_id.clone(),
                pair_id: attr.pair_id.clone(),
                leg_id: attr.leg_id.clone(),
                symbol: staged.record.symbol.clone(),
                currency: attr.currency.clone(),
                amount: -fee_paid,
                event_ts_ms: staged.record.settle_ts_ms,
                rule_version: self.cost_basis_method.as_str().to_string(),
                basis_json: serde_json::json!({
                    "fill_id": staged.record.fill_id,
                    "cost_basis_method": self.cost_basis_method.as_str(),
                })
                .to_string(),
            })
        } else {
            None
        };

        if staged.mutated || attr_changed {
            let pending_realloc = if self.has_funding_settlement_after(
                &acct,
                &staged.record.symbol,
                staged.record.settle_ts_ms,
            ) {
                Some(PendingFundingReallocation {
                    environment: acct.environment.clone(),
                    venue: acct.venue,
                    account_id: acct.account_id.clone(),
                    symbol: staged.record.symbol.clone(),
                    min_affected_ts_ms: staged.record.settle_ts_ms,
                    reason: if staged.mutated {
                        format!("late_fill_with_attribution:{}", staged.record.fill_id)
                    } else {
                        format!("fill_attribution_updated:{}", staged.record.fill_id)
                    },
                    created_ms: staged.record.backfill_ts_ms.max(staged.record.settle_ts_ms),
                })
            } else {
                None
            };
            let mut batch = AtomicWriteBatch::default();
            if staged.mutated {
                batch.fills.push(&staged.record);
            }
            if attr_changed {
                batch
                    .fill_attributions
                    .push((acct.clone(), staged.record.fill_id.as_str(), &attr));
            }
            if let Some(ref le) = fee_ledger_entry {
                batch.account_ledger_entries.push(le);
            }
            if let Some(ref se) = fee_sub_entry {
                batch.strategy_subledger_entries.push(se);
            }
            if let Some(ref task) = pending_realloc {
                batch.upsert_pending_funding_reallocations.push(task);
            }
            if staged.fee_conflict {
                batch.risk_events.push((
                    "LEDGER_FEE_CONFLICT",
                    staged.record.fill_id.as_str(),
                    staged.record.backfill_ts_ms,
                ));
            }
            storage.commit_batch(&batch)?;
        }

        self.fill_attributions
            .insert((acct.clone(), fill.fill_id.clone()), attr);
        if let Some(le) = fee_ledger_entry {
            self.account_ledger_entries
                .entry(acct.clone())
                .or_default()
                .insert(le.entry_id.clone(), le);
        }
        if let Some(se) = fee_sub_entry {
            self.strategy_subledger_entries
                .entry(acct)
                .or_default()
                .insert(se.entry_id.clone(), se);
        }
        let (res, _) = self.apply_fill_in_memory(fill);
        Ok(res)
    }

    /// Idempotently ingest a raw account cashflow event (Rebate, Transfer, Adjustment, etc.),
    /// atomically committing raw cashflow, general-ledger entry, and optional sub-ledger/unattributed row.
    pub fn ingest_account_cashflow(
        &mut self,
        storage: &mut Storage,
        mut cf: AccountCashflowEvent,
        now_ms: i64,
    ) -> Result<bool, CoreError> {
        cf.normalize_ids();
        if cf.event_id.trim().is_empty() || cf.ts_ms <= 0 {
            return Err(CoreError::InvariantViolation(format!(
                "invalid account cashflow event: id='{}' ts_ms={}",
                cf.event_id, cf.ts_ms
            )));
        }
        if cf.ingested_ms <= 0 {
            cf.ingested_ms = now_ms.max(cf.ts_ms);
        }
        let acct = cf.account_key();
        if self
            .account_cashflows
            .get(&acct)
            .is_some_and(|m| m.contains_key(&cf.event_id))
        {
            return Ok(false);
        }
        let voucher_json = cf
            .raw_voucher_json
            .clone()
            .unwrap_or_else(|| serde_json::to_string(&cf).unwrap_or_default());
        let ledger_entry = AccountLedgerEntry {
            entry_id: format!("cashflow:{}", cf.event_id),
            environment: acct.environment.clone(),
            venue: acct.venue,
            account_id: acct.account_id.clone(),
            event_type: cf.kind,
            source_event_id: cf.event_id.clone(),
            currency: cf.currency.clone(),
            amount: cf.amount,
            symbol: cf.symbol.clone(),
            event_ts_ms: cf.ts_ms,
            posted_ms: cf.ingested_ms,
            raw_voucher_json: Some(voucher_json.clone()),
        };

        let sub_entry = match (
            cf.strategy_instance_id.as_deref(),
            cf.pair_id.as_deref(),
            cf.leg_id.as_deref(),
        ) {
            (Some(strat), Some(pair), Some(leg)) => Some(StrategySubLedgerEntry {
                entry_id: format!("cashflow:{}:{strat}:{pair}:{leg}", cf.event_id),
                environment: acct.environment.clone(),
                venue: acct.venue,
                account_id: acct.account_id.clone(),
                source_event_type: cf.kind,
                source_event_id: cf.event_id.clone(),
                strategy_instance_id: strat.to_string(),
                pair_id: pair.to_string(),
                leg_id: leg.to_string(),
                symbol: cf.symbol.clone().unwrap_or_default(),
                currency: cf.currency.clone(),
                amount: cf.amount,
                event_ts_ms: cf.ts_ms,
                rule_version: "direct_cashflow_v1".to_string(),
                basis_json: serde_json::json!({
                    "kind": cf.kind.as_str(),
                    "event_id": cf.event_id,
                    "related_fill_id": cf.related_fill_id,
                })
                .to_string(),
            }),
            _ => None,
        };

        let mut batch = AtomicWriteBatch::default();
        batch.account_cashflows.push(&cf);
        batch.account_ledger_entries.push(&ledger_entry);
        if let Some(ref se) = sub_entry {
            batch.strategy_subledger_entries.push(se);
        } else if matches!(
            cf.kind,
            AccountCashflowKind::Rebate | AccountCashflowKind::Adjustment
        ) && !cf.amount.is_zero()
        {
            batch.upsert_unattributed.push((
                cf.kind.as_str(),
                acct.clone(),
                cf.event_id.as_str(),
                "unattributed_account_cashflow",
                voucher_json.as_str(),
                cf.ingested_ms,
            ));
        }
        storage.commit_batch(&batch)?;

        self.account_cashflows
            .entry(acct.clone())
            .or_default()
            .insert(cf.event_id.clone(), cf);
        self.account_ledger_entries
            .entry(acct.clone())
            .or_default()
            .insert(ledger_entry.entry_id.clone(), ledger_entry);
        if let Some(se) = sub_entry {
            self.strategy_subledger_entries
                .entry(acct)
                .or_default()
                .insert(se.entry_id.clone(), se);
        }
        Ok(true)
    }

    pub fn account_cashflows_for_account(&self, acct: &AccountKey) -> Vec<&AccountCashflowEvent> {
        let mut out: Vec<&AccountCashflowEvent> = self
            .account_cashflows
            .get(acct)
            .map(|m| m.values().collect())
            .unwrap_or_default();
        out.sort_by(|a, b| (a.ts_ms, a.event_id.as_str()).cmp(&(b.ts_ms, b.event_id.as_str())));
        out
    }

    pub fn account_ledger_entries_for_account(
        &self,
        acct: &AccountKey,
    ) -> Vec<&AccountLedgerEntry> {
        let mut out: Vec<&AccountLedgerEntry> = self
            .account_ledger_entries
            .get(acct)
            .map(|m| m.values().collect())
            .unwrap_or_default();
        out.sort_by(|a, b| {
            (a.event_ts_ms, a.entry_id.as_str()).cmp(&(b.event_ts_ms, b.entry_id.as_str()))
        });
        out
    }

    pub fn funding_allocation_for_account(
        &self,
        acct: &AccountKey,
        settlement_id: &str,
    ) -> Option<&FundingAllocationRecord> {
        self.funding_allocations
            .get(acct)
            .and_then(|m| m.get(settlement_id))
    }

    pub fn funding_allocations_for_account(
        &self,
        acct: &AccountKey,
    ) -> Vec<&FundingAllocationRecord> {
        let mut out: Vec<&FundingAllocationRecord> = self
            .funding_allocations
            .get(acct)
            .map(|m| m.values().collect())
            .unwrap_or_default();
        out.sort_by(|a, b| {
            (a.settle_ts_ms, a.settlement_id.as_str())
                .cmp(&(b.settle_ts_ms, b.settlement_id.as_str()))
        });
        out
    }

    /// Reconstruct exact signed strategy leg positions on `(acct, symbol)` at `settle_ts_ms`
    /// using fill history (respecting `rule.include_same_ms_fills`) with fallback to active
    /// `PairPosition` legs that have no backing fills (e.g. seeded/cutover positions).
    pub fn reconstruct_leg_positions_at_settle(
        &self,
        acct: &AccountKey,
        symbol: &str,
        settle_ts_ms: i64,
        rule: VenueFundingRule,
        positions: &FxHashMap<String, PairPosition>,
        orders: &FxHashMap<String, TrackedOrder>,
    ) -> Vec<LegPositionAtSettle> {
        let mut ord_by_cid: FxHashMap<&str, &TrackedOrder> = FxHashMap::default();
        for o in orders.values() {
            ord_by_cid.insert(o.client_order_id.as_str(), o);
        }
        let mut pos_by_econ: FxHashMap<&str, &PairPosition> = FxHashMap::default();
        let mut pos_by_pair: FxHashMap<&str, &PairPosition> = FxHashMap::default();
        for p in positions.values() {
            pos_by_econ.insert(p.economic_id.as_str(), p);
            pos_by_pair.insert(p.economic_id.as_str(), p);
            pos_by_pair.entry(p.pair_id.as_str()).or_insert(p);
        }

        let mut leg_qty: BTreeMap<(String, String, String), i64> = BTreeMap::new();
        let mut legs_with_any_fills: FxHashSet<(String, String)> = FxHashSet::default();

        if let Some(acct_fills) = self.fills.get(acct) {
            let mut recs: Vec<&FillRecord> = acct_fills
                .values()
                .filter(|f| f.symbol == symbol)
                .collect();
            recs.sort_by(|a, b| {
                (a.settle_ts_ms, a.fill_id.as_str()).cmp(&(b.settle_ts_ms, b.fill_id.as_str()))
            });
            for f in recs {
                let attr_opt = self
                    .fill_attributions
                    .get(&(acct.clone(), f.fill_id.clone()))
                    .cloned()
                    .or_else(|| Self::infer_fill_attribution(f, &ord_by_cid, &pos_by_pair));
                let Some(attr) = attr_opt else {
                    continue;
                };
                if attr.pair_id.trim().is_empty() {
                    continue;
                }
                let leg_id = if attr.leg_id.trim().is_empty() {
                    format!("{}:{}", attr.pair_id, f.venue.as_str())
                } else {
                    attr.leg_id.clone()
                };
                legs_with_any_fills.insert((attr.pair_id.clone(), leg_id.clone()));

                // If this fill belongs to a tracked PairPosition, enforce its exact exposure window
                // (prevents attributing funding outside [opened_ms, closed_ms) or to unfilled legs).
                if let Some(pos) = pos_by_econ.get(attr.pair_id.as_str()) {
                    if !crate::oms::SingleWriterOms::position_has_leg_exposure_at(
                        pos,
                        acct.venue,
                        settle_ts_ms,
                    ) {
                        continue;
                    }
                }

                let before_cutoff = if rule.include_same_ms_fills {
                    f.settle_ts_ms <= settle_ts_ms
                } else {
                    f.settle_ts_ms < settle_ts_ms
                };
                if !before_cutoff {
                    continue;
                }
                let signed_delta = match f.side {
                    Side::Buy => f.qty.raw(),
                    Side::Sell => -f.qty.raw(),
                };
                let key = (attr.strategy_instance_id, attr.pair_id, leg_id);
                *leg_qty.entry(key).or_insert(0) += signed_delta;
            }
        }

        // Fallback for open seeded/cutover positions with no fill rows recorded yet.
        let default_acct = AccountKey::legacy_default(acct.venue);
        for p in positions.values() {
            if p.symbol != symbol
                || p.opened_ms > settle_ts_ms
                || !crate::oms::SingleWriterOms::position_has_leg_exposure_at(
                    p,
                    acct.venue,
                    settle_ts_ms,
                )
            {
                continue;
            }
            if p.closed_ms.is_some_and(|end| settle_ts_ms >= end) {
                continue;
            }
            let check_leg = |leg_venue: Venue,
                             bound: &Option<AccountKey>,
                             leg_id: String,
                             signed_raw: i64,
                             leg_qty_map: &mut BTreeMap<(String, String, String), i64>| {
                if leg_venue != acct.venue || signed_raw == 0 {
                    return;
                }
                let acct_matches = match bound {
                    Some(b) => b == acct || *b == default_acct || *acct == default_acct,
                    None => true,
                };
                if !acct_matches {
                    return;
                }
                if legs_with_any_fills.contains(&(p.economic_id.clone(), leg_id.clone())) {
                    return;
                }
                let key = (p.strategy_instance_id.clone(), p.economic_id.clone(), leg_id);
                *leg_qty_map.entry(key).or_insert(0) += signed_raw;
            };
            if p.long_qty.is_positive() {
                check_leg(
                    p.long_venue,
                    &p.long_account,
                    p.leg_id_for_venue(p.long_venue),
                    p.long_qty.raw(),
                    &mut leg_qty,
                );
            }
            if p.short_qty.is_positive() {
                check_leg(
                    p.short_venue,
                    &p.short_account,
                    p.leg_id_for_venue(p.short_venue),
                    -p.short_qty.raw(),
                    &mut leg_qty,
                );
            }
        }

        leg_qty
            .into_iter()
            .filter(|(_, raw)| *raw != 0)
            .map(|((strat, pair_id, leg_id), raw)| LegPositionAtSettle {
                strategy_instance_id: strat,
                pair_id,
                leg_id,
                signed_qty: SignedQty::from_raw(raw),
            })
            .collect()
    }

    /// Deterministically compute a conserving `FundingAllocationRecord` plus its corresponding
    /// `AccountLedgerEntry` and `StrategySubLedgerEntry` postings.
    ///
    /// Guarantees `sum(allocations) + unattributed_amount_usd == fs.amount_usd` for all cases:
    /// same-direction multi-strategy positions, opposing positions on a netted account,
    /// pre/post-settlement adjustments, external unattributed positions, and rounding residuals.
    #[allow(clippy::too_many_arguments)]
    pub fn compute_funding_allocation(
        fs: &FundingSettlement,
        voucher: Option<&FundingVoucher>,
        rule: VenueFundingRule,
        legs_at_settle: &[LegPositionAtSettle],
        allocated_ms: i64,
    ) -> Result<
        (
            FundingAllocationRecord,
            AccountLedgerEntry,
            Vec<StrategySubLedgerEntry>,
        ),
        CoreError,
    > {
        let acct = fs.account_key();
        let currency = voucher
            .map(|v| normalize_currency(&v.currency))
            .unwrap_or_else(|| DEFAULT_CURRENCY.to_string());
        let raw_voucher_json = voucher
            .map(|v| v.raw_voucher_json.clone())
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| serde_json::to_string(fs).unwrap_or_default());
        let exchange_position_qty = voucher.and_then(|v| v.exchange_position_qty);
        let funding_rate = voucher.and_then(|v| v.funding_rate);

        // Filter out zero-qty legs; if `fs.pair_id` is explicitly specified, restrict strictly to
        // legs matching that exact `pair_id` (if none match, route to unattributed rather than
        // misattributing to an unrelated pair!).
        let mut active_legs: Vec<LegPositionAtSettle> = legs_at_settle
            .iter()
            .filter(|l| !l.signed_qty.is_zero())
            .cloned()
            .collect();
        if let Some(ref explicit_pair) = fs.pair_id {
            active_legs.retain(|l| l.pair_id == *explicit_pair);
        }
        active_legs.sort_by(|a, b| {
            (
                a.strategy_instance_id.as_str(),
                a.pair_id.as_str(),
                a.leg_id.as_str(),
            )
                .cmp(&(
                    b.strategy_instance_id.as_str(),
                    b.pair_id.as_str(),
                    b.leg_id.as_str(),
                ))
        });

        let net_attributed_raw: i128 = active_legs.iter().map(|l| l.signed_qty.raw() as i128).sum();
        let net_attributed_qty = SignedQty::from_raw(
            net_attributed_raw.clamp(i64::MIN as i128, i64::MAX as i128) as i64,
        );
        let raw_amount = fs.amount_usd.raw();

        #[derive(Clone)]
        enum BucketKind {
            Strategy(LegPositionAtSettle),
            UnattributedExternal,
        }
        struct Bucket {
            kind: BucketKind,
            weight: i128,
            base_amount: i128,
            rem: i128,
            rounding_adj: i128,
        }

        let mut allocations: Vec<FundingLegAllocation> = Vec::new();
        let mut unattributed_raw: i128 = 0;
        let mut rounding_residual_raw: i128 = 0;

        if active_legs.is_empty() {
            unattributed_raw = raw_amount;
        } else {
            let denom_and_buckets: Option<(i128, Vec<Bucket>)> = match rule.mode {
                VenueFundingSettlementMode::NettedAccount => {
                    let mut buckets: Vec<Bucket> = active_legs
                        .iter()
                        .map(|l| Bucket {
                            kind: BucketKind::Strategy(l.clone()),
                            weight: l.signed_qty.raw() as i128,
                            base_amount: 0,
                            rem: 0,
                            rounding_adj: 0,
                        })
                        .collect();
                    let denom = if let Some(ex_qty) = exchange_position_qty {
                        let ex_raw = ex_qty.raw() as i128;
                        if ex_raw == 0 {
                            0
                        } else {
                            let ext_raw = ex_raw - net_attributed_raw;
                            if ext_raw != 0 {
                                buckets.push(Bucket {
                                    kind: BucketKind::UnattributedExternal,
                                    weight: ext_raw,
                                    base_amount: 0,
                                    rem: 0,
                                    rounding_adj: 0,
                                });
                            }
                            ex_raw
                        }
                    } else {
                        net_attributed_raw
                    };
                    if denom == 0 {
                        None
                    } else {
                        Some((denom, buckets))
                    }
                }
                VenueFundingSettlementMode::HedgeModeSeparate => {
                    // In hedge mode, if an exchange-reported side is given, filter to that sign;
                    // otherwise require all active legs to share the same sign so mixed-side settlements
                    // cannot be misallocated across separate long/short books.
                    let target_sign = exchange_position_qty
                        .map(|q| q.raw().signum())
                        .filter(|&s| s != 0);
                    let filtered: Vec<LegPositionAtSettle> = match target_sign {
                        Some(sig) => active_legs
                            .iter()
                            .filter(|l| l.signed_qty.raw().signum() == sig)
                            .cloned()
                            .collect(),
                        None => {
                            let all_pos = active_legs.iter().all(|l| l.signed_qty.raw() > 0);
                            let all_neg = active_legs.iter().all(|l| l.signed_qty.raw() < 0);
                            if all_pos || all_neg {
                                active_legs.clone()
                            } else {
                                Vec::new()
                            }
                        }
                    };
                    let sum_w: i128 = filtered.iter().map(|l| l.signed_qty.raw() as i128).sum();
                    if filtered.is_empty() || sum_w == 0 {
                        None
                    } else {
                        let mut buckets: Vec<Bucket> = filtered
                            .into_iter()
                            .map(|l| Bucket {
                                kind: BucketKind::Strategy(l.clone()),
                                weight: l.signed_qty.raw() as i128,
                                base_amount: 0,
                                rem: 0,
                                rounding_adj: 0,
                            })
                            .collect();
                        let denom = if let Some(ex_qty) = exchange_position_qty {
                            let ex_raw = ex_qty.raw() as i128;
                            let ext_raw = ex_raw - sum_w;
                            if ext_raw != 0 {
                                buckets.push(Bucket {
                                    kind: BucketKind::UnattributedExternal,
                                    weight: ext_raw,
                                    base_amount: 0,
                                    rem: 0,
                                    rounding_adj: 0,
                                });
                            }
                            ex_raw
                        } else {
                            sum_w
                        };
                        if denom == 0 {
                            None
                        } else {
                            Some((denom, buckets))
                        }
                    }
                }
            };

            match denom_and_buckets {
                None => {
                    if raw_amount == 0 {
                        for leg in &active_legs {
                            allocations.push(FundingLegAllocation {
                                strategy_instance_id: leg.strategy_instance_id.clone(),
                                pair_id: leg.pair_id.clone(),
                                leg_id: leg.leg_id.clone(),
                                position_qty_at_settle: leg.signed_qty,
                                weight_numerator: leg.signed_qty.raw() as i128,
                                weight_denominator: 0,
                                amount_usd: Usd::ZERO,
                                rounding_adjustment_raw: 0,
                            });
                        }
                        unattributed_raw = 0;
                    } else {
                        unattributed_raw = raw_amount;
                    }
                }
                Some((denom, mut buckets)) => {
                    let mut sum_base: i128 = 0;
                    for b in &mut buckets {
                        let num = raw_amount.checked_mul(b.weight).ok_or_else(|| {
                            CoreError::InvariantViolation(
                                "funding allocation i128 overflow".into(),
                            )
                        })?;
                        b.base_amount = num / denom;
                        b.rem = num % denom;
                        sum_base = sum_base.saturating_add(b.base_amount);
                    }
                    let residual = raw_amount - sum_base;
                    rounding_residual_raw = residual;
                    if residual != 0 {
                        let step = residual.signum();
                        let denom_sign = denom.signum();
                        let mut order: Vec<usize> = (0..buckets.len()).collect();
                        order.sort_by(|&i, &j| {
                            let bi = &buckets[i];
                            let bj = &buckets[j];
                            let frac_i = bi.rem.saturating_mul(denom_sign).saturating_mul(step);
                            let frac_j = bj.rem.saturating_mul(denom_sign).saturating_mul(step);
                            frac_j
                                .cmp(&frac_i)
                                .then_with(|| bj.weight.abs().cmp(&bi.weight.abs()))
                                .then_with(|| {
                                    fn key_of<'a>(k: &'a BucketKind) -> (u8, &'a str, &'a str, &'a str) {
                                        match k {
                                            BucketKind::Strategy(l) => (
                                                0u8,
                                                l.strategy_instance_id.as_str(),
                                                l.pair_id.as_str(),
                                                l.leg_id.as_str(),
                                            ),
                                            BucketKind::UnattributedExternal => (1u8, "", "", ""),
                                        }
                                    }
                                    key_of(&bi.kind).cmp(&key_of(&bj.kind))
                                })
                        });
                        let mut remaining = residual.unsigned_abs();
                        let n = order.len();
                        let mut idx = 0usize;
                        while remaining > 0 {
                            let bi = order[idx % n];
                            buckets[bi].rounding_adj += step;
                            remaining -= 1;
                            idx += 1;
                        }
                    }

                    for b in buckets {
                        let total_b = b.base_amount + b.rounding_adj;
                        match b.kind {
                            BucketKind::Strategy(leg) => {
                                allocations.push(FundingLegAllocation {
                                    strategy_instance_id: leg.strategy_instance_id,
                                    pair_id: leg.pair_id,
                                    leg_id: leg.leg_id,
                                    position_qty_at_settle: leg.signed_qty,
                                    weight_numerator: b.weight,
                                    weight_denominator: denom,
                                    amount_usd: Usd::from_raw(total_b),
                                    rounding_adjustment_raw: b.rounding_adj,
                                });
                            }
                            BucketKind::UnattributedExternal => {
                                unattributed_raw += total_b;
                            }
                        }
                    }
                }
            }
        }

        let record = FundingAllocationRecord {
            environment: acct.environment.clone(),
            venue: acct.venue,
            account_id: acct.account_id.clone(),
            settlement_id: fs.settlement_id.clone(),
            symbol: fs.symbol.clone(),
            currency: currency.clone(),
            settle_ts_ms: fs.settle_ts_ms,
            raw_amount_usd: fs.amount_usd,
            unattributed_amount_usd: Usd::from_raw(unattributed_raw),
            rule_version: FUNDING_ALLOCATION_RULE_VERSION.to_string(),
            settlement_mode: rule.mode,
            include_same_ms_fills: rule.include_same_ms_fills,
            net_attributed_qty,
            exchange_position_qty,
            funding_rate,
            rounding_residual_raw,
            raw_voucher_json: raw_voucher_json.clone(),
            allocations,
            allocated_ms,
            revision: 1,
            revision_reason: "initial_settlement".to_string(),
        };

        if !record.conserves_exact_amount() {
            return Err(CoreError::InvariantViolation(format!(
                "funding allocation conservation failed for {}:{}",
                acct, fs.settlement_id
            )));
        }

        let ledger_entry = AccountLedgerEntry {
            entry_id: format!("funding:{}", fs.settlement_id),
            environment: acct.environment.clone(),
            venue: acct.venue,
            account_id: acct.account_id.clone(),
            event_type: AccountCashflowKind::FundingSettlement,
            source_event_id: fs.settlement_id.clone(),
            currency: currency.clone(),
            amount: fs.amount_usd,
            symbol: Some(fs.symbol.clone()),
            event_ts_ms: fs.settle_ts_ms,
            posted_ms: allocated_ms,
            raw_voucher_json: Some(raw_voucher_json),
        };

        let mut sub_entries = Vec::with_capacity(record.allocations.len());
        for a in &record.allocations {
            sub_entries.push(StrategySubLedgerEntry {
                entry_id: format!(
                    "funding:{}:{}:{}:{}",
                    fs.settlement_id, a.strategy_instance_id, a.pair_id, a.leg_id
                ),
                environment: acct.environment.clone(),
                venue: acct.venue,
                account_id: acct.account_id.clone(),
                source_event_type: AccountCashflowKind::FundingSettlement,
                source_event_id: fs.settlement_id.clone(),
                strategy_instance_id: a.strategy_instance_id.clone(),
                pair_id: a.pair_id.clone(),
                leg_id: a.leg_id.clone(),
                symbol: fs.symbol.clone(),
                currency: currency.clone(),
                amount: a.amount_usd,
                event_ts_ms: fs.settle_ts_ms,
                rule_version: record.rule_version.clone(),
                basis_json: serde_json::json!({
                    "position_qty_at_settle": a.position_qty_at_settle.raw(),
                    "weight_numerator": a.weight_numerator,
                    "weight_denominator": a.weight_denominator,
                    "rounding_adjustment_raw": a.rounding_adjustment_raw,
                    "settlement_mode": record.settlement_mode.as_str(),
                    "include_same_ms_fills": record.include_same_ms_fills,
                })
                .to_string(),
            });
        }

        Ok((record, ledger_entry, sub_entries))
    }

    /// True if any persisted funding settlement on `(acct, symbol)` settled after `fill_ts_ms`
    /// (or at `fill_ts_ms` when `rule.include_same_ms_fills == true`).
    pub fn has_funding_settlement_after(
        &self,
        acct: &AccountKey,
        symbol: &str,
        fill_ts_ms: i64,
    ) -> bool {
        let rule = self.venue_funding_rule(acct.venue);
        self.funding_settlements.get(acct).is_some_and(|m| {
            m.values().any(|fs| {
                fs.symbol == symbol
                    && if rule.include_same_ms_fills {
                        fs.settle_ts_ms >= fill_ts_ms
                    } else {
                        fs.settle_ts_ms > fill_ts_ms
                    }
            })
        })
    }

    pub fn funding_allocation_revisions(&self) -> &[FundingAllocationRevision] {
        &self.funding_allocation_revisions
    }

    /// Update fill attribution for an already-ingested fill atomically and enqueue funding
    /// reallocation if any prior funding settlement on `(acct, symbol)` is affected.
    pub fn update_fill_attribution(
        &mut self,
        storage: &mut Storage,
        acct: &AccountKey,
        fill_id: &str,
        mut new_attr: FillAttribution,
        now_ms: i64,
    ) -> Result<bool, CoreError> {
        let Some(existing_fill) = self.fills.get(acct).and_then(|m| m.get(fill_id)).cloned() else {
            return Ok(false);
        };
        new_attr.currency = normalize_currency(&new_attr.currency);
        let prev_attr = self
            .fill_attributions
            .get(&(acct.clone(), fill_id.to_string()));
        if prev_attr == Some(&new_attr) {
            return Ok(false);
        }
        let mut updated_fill = existing_fill.clone();
        if !new_attr.pair_id.trim().is_empty() {
            updated_fill.pair_id = Some(new_attr.pair_id.clone());
        }
        let pending_realloc = if self.has_funding_settlement_after(
            acct,
            &existing_fill.symbol,
            existing_fill.settle_ts_ms,
        ) {
            Some(PendingFundingReallocation {
                environment: acct.environment.clone(),
                venue: acct.venue,
                account_id: acct.account_id.clone(),
                symbol: existing_fill.symbol.clone(),
                min_affected_ts_ms: existing_fill.settle_ts_ms,
                reason: format!("fill_attribution_corrected:{fill_id}"),
                created_ms: now_ms.max(existing_fill.settle_ts_ms),
            })
        } else {
            None
        };
        let mut batch = AtomicWriteBatch::default();
        batch.fills.push(&updated_fill);
        batch
            .fill_attributions
            .push((acct.clone(), fill_id, &new_attr));
        if let Some(ref task) = pending_realloc {
            batch.upsert_pending_funding_reallocations.push(task);
        }
        storage.commit_batch(&batch)?;

        self.fill_attributions
            .insert((acct.clone(), fill_id.to_string()), new_attr);
        self.fills
            .entry(acct.clone())
            .or_default()
            .insert(fill_id.to_string(), updated_fill);
        self.recompute_all_pair_summaries();
        Ok(true)
    }

    /// Compare a newly computed allocation against the previous persisted allocation.
    /// Returns `None` when allocation amounts and unattributed balance are unchanged (idempotent);
    /// otherwise increments `next.revision`, records `next.revision_reason`, and returns the exact
    /// auditable `FundingAllocationRevision` diff.
    pub fn compute_funding_reallocation_diff(
        prev: &FundingAllocationRecord,
        next: &mut FundingAllocationRecord,
        reason: &str,
        revised_ms: i64,
    ) -> Option<FundingAllocationRevision> {
        let mut prev_by_leg: BTreeMap<(String, String, String), Usd> = BTreeMap::new();
        for a in &prev.allocations {
            let k = (
                a.strategy_instance_id.clone(),
                a.pair_id.clone(),
                a.leg_id.clone(),
            );
            *prev_by_leg.entry(k).or_insert(Usd::ZERO) += a.amount_usd;
        }
        let mut next_by_leg: BTreeMap<(String, String, String), Usd> = BTreeMap::new();
        for a in &next.allocations {
            let k = (
                a.strategy_instance_id.clone(),
                a.pair_id.clone(),
                a.leg_id.clone(),
            );
            *next_by_leg.entry(k).or_insert(Usd::ZERO) += a.amount_usd;
        }

        if prev_by_leg == next_by_leg
            && prev.unattributed_amount_usd == next.unattributed_amount_usd
        {
            return None;
        }

        let mut all_keys: std::collections::BTreeSet<(String, String, String)> =
            std::collections::BTreeSet::new();
        for k in prev_by_leg.keys().chain(next_by_leg.keys()) {
            all_keys.insert(k.clone());
        }
        let mut leg_deltas = Vec::new();
        for (strat, pair_id, leg_id) in all_keys {
            let k = (strat.clone(), pair_id.clone(), leg_id.clone());
            let prev_amt = prev_by_leg.get(&k).copied().unwrap_or(Usd::ZERO);
            let new_amt = next_by_leg.get(&k).copied().unwrap_or(Usd::ZERO);
            let delta = new_amt - prev_amt;
            if !delta.is_zero() {
                leg_deltas.push(FundingLegDelta {
                    strategy_instance_id: strat,
                    pair_id,
                    leg_id,
                    prev_amount_usd: prev_amt,
                    new_amount_usd: new_amt,
                    delta_usd: delta,
                });
            }
        }

        let new_rev = prev.revision.max(1).saturating_add(1);
        next.revision = new_rev;
        next.revision_reason = reason.to_string();

        let basis_json = serde_json::json!({
            "settlement_mode": next.settlement_mode.as_str(),
            "include_same_ms_fills": next.include_same_ms_fills,
            "net_attributed_qty": next.net_attributed_qty.raw(),
            "exchange_position_qty": next.exchange_position_qty.map(|q| q.raw()),
            "rounding_residual_raw": next.rounding_residual_raw,
        })
        .to_string();

        Some(FundingAllocationRevision {
            environment: next.environment.clone(),
            venue: next.venue,
            account_id: next.account_id.clone(),
            settlement_id: next.settlement_id.clone(),
            symbol: next.symbol.clone(),
            currency: next.currency.clone(),
            settle_ts_ms: next.settle_ts_ms,
            revision: new_rev,
            reason: reason.to_string(),
            rule_version: next.rule_version.clone(),
            basis_json,
            prev_unattributed_usd: prev.unattributed_amount_usd,
            new_unattributed_usd: next.unattributed_amount_usd,
            leg_deltas,
            revised_ms,
        })
    }

    /// Publish an already-committed funding allocation revision into in-memory sub-ledger state.
    /// NEVER modifies `total_funding` or account general-ledger revenue!
    pub fn publish_funding_reallocation(
        &mut self,
        alloc: FundingAllocationRecord,
        new_sub_entries: Vec<StrategySubLedgerEntry>,
        revision: FundingAllocationRevision,
    ) {
        let acct = alloc.account_key();
        let sid = alloc.settlement_id.clone();
        self.funding_allocations
            .entry(acct.clone())
            .or_default()
            .insert(sid.clone(), alloc);
        let sub_map = self.strategy_subledger_entries.entry(acct).or_default();
        sub_map.retain(|_, se| {
            !(se.source_event_type == AccountCashflowKind::FundingSettlement
                && se.source_event_id == sid)
        });
        for se in new_sub_entries {
            sub_map.insert(se.entry_id.clone(), se);
        }
        for delta in &revision.leg_deltas {
            if !delta.pair_id.trim().is_empty() {
                self.pair_pnls
                    .entry(delta.pair_id.clone())
                    .or_default()
                    .total_funding += delta.delta_usd;
            }
        }
        self.funding_allocation_revisions.push(revision);
    }

    /// Compute multi-currency settled account general ledger summaries for `acct`
    /// (never mixes predicted funding into settled totals).
    pub fn account_currency_summaries(&self, acct: &AccountKey) -> Vec<AccountCurrencySummary> {
        let mut by_cur: BTreeMap<String, AccountCurrencySummary> = BTreeMap::new();
        let get_cur = |cur: &str| -> String { normalize_currency(cur) };

        // 1. Replay fills on `acct` per `(currency, symbol)` in deterministic FIFO order.
        if let Some(acct_fills) = self.fills.get(acct) {
            let mut by_cur_sym: BTreeMap<(String, String), Vec<&FillRecord>> = BTreeMap::new();
            for rec in acct_fills.values() {
                let cur = self
                    .fill_attributions
                    .get(&(acct.clone(), rec.fill_id.clone()))
                    .map(|a| get_cur(&a.currency))
                    .unwrap_or_else(|| DEFAULT_CURRENCY.to_string());
                by_cur_sym
                    .entry((cur, rec.symbol.clone()))
                    .or_default()
                    .push(rec);
            }
            for ((cur, _sym), mut recs) in by_cur_sym {
                recs.sort_by(|a, b| {
                    (a.settle_ts_ms, a.fill_id.as_str()).cmp(&(b.settle_ts_ms, b.fill_id.as_str()))
                });
                let mut q: VecDeque<FifoLot> = VecDeque::new();
                let mut realized = Usd::ZERO;
                let mut fees = Usd::ZERO;
                let count = recs.len();
                for rec in recs {
                    let mut rem = rec.qty;
                    while rem.is_positive() {
                        let Some(front) = q.front_mut() else {
                            break;
                        };
                        if front.side == rec.side {
                            break;
                        }
                        let m = rem.min(front.qty);
                        realized += match front.side {
                            Side::Buy => rec.price.mul_qty(m) - front.price.mul_qty(m),
                            Side::Sell => front.price.mul_qty(m) - rec.price.mul_qty(m),
                        };
                        front.qty = front.qty.saturating_sub(m);
                        rem = rem.saturating_sub(m);
                        if front.qty.is_zero() {
                            q.pop_front();
                        }
                    }
                    if rem.is_positive() {
                        q.push_back(FifoLot {
                            side: rec.side,
                            qty: rem,
                            price: rec.price,
                        });
                    }
                    fees += rec.fee_status.fee_usd_or_zero();
                }
                let summary = by_cur.entry(cur.clone()).or_insert_with(|| {
                    AccountCurrencySummary {
                        account: acct.clone(),
                        currency: cur,
                        realized_trade_pnl: Usd::ZERO,
                        actual_fees_paid: Usd::ZERO,
                        settled_funding: Usd::ZERO,
                        rebates: Usd::ZERO,
                        transfers: Usd::ZERO,
                        adjustments: Usd::ZERO,
                        net_ledger_delta: Usd::ZERO,
                        fill_count: 0,
                        funding_count: 0,
                        cashflow_count: 0,
                    }
                });
                summary.realized_trade_pnl += realized;
                summary.actual_fees_paid += fees;
                summary.fill_count += count;
            }
        }

        // 2. Settled funding settlements on `acct` grouped by currency (from voucher/allocation).
        if let Some(acct_fs) = self.funding_settlements.get(acct) {
            for fs in acct_fs.values() {
                let cur = self
                    .funding_allocations
                    .get(acct)
                    .and_then(|m| m.get(&fs.settlement_id))
                    .map(|a| get_cur(&a.currency))
                    .unwrap_or_else(|| DEFAULT_CURRENCY.to_string());
                let summary = by_cur.entry(cur.clone()).or_insert_with(|| {
                    AccountCurrencySummary {
                        account: acct.clone(),
                        currency: cur,
                        realized_trade_pnl: Usd::ZERO,
                        actual_fees_paid: Usd::ZERO,
                        settled_funding: Usd::ZERO,
                        rebates: Usd::ZERO,
                        transfers: Usd::ZERO,
                        adjustments: Usd::ZERO,
                        net_ledger_delta: Usd::ZERO,
                        fill_count: 0,
                        funding_count: 0,
                        cashflow_count: 0,
                    }
                });
                summary.settled_funding += fs.amount_usd;
                summary.funding_count += 1;
            }
        }

        // 3. Raw rebates, transfers, adjustments on `acct` grouped by currency.
        if let Some(cfs) = self.account_cashflows.get(acct) {
            for cf in cfs.values() {
                let cur = get_cur(&cf.currency);
                let summary = by_cur.entry(cur.clone()).or_insert_with(|| {
                    AccountCurrencySummary {
                        account: acct.clone(),
                        currency: cur,
                        realized_trade_pnl: Usd::ZERO,
                        actual_fees_paid: Usd::ZERO,
                        settled_funding: Usd::ZERO,
                        rebates: Usd::ZERO,
                        transfers: Usd::ZERO,
                        adjustments: Usd::ZERO,
                        net_ledger_delta: Usd::ZERO,
                        fill_count: 0,
                        funding_count: 0,
                        cashflow_count: 0,
                    }
                });
                match cf.kind {
                    AccountCashflowKind::Rebate => summary.rebates += cf.amount,
                    AccountCashflowKind::Transfer => summary.transfers += cf.amount,
                    AccountCashflowKind::Adjustment => summary.adjustments += cf.amount,
                    AccountCashflowKind::FundingSettlement => summary.settled_funding += cf.amount,
                    AccountCashflowKind::Fee => summary.actual_fees_paid -= cf.amount,
                    AccountCashflowKind::TradeFill => summary.realized_trade_pnl += cf.amount,
                }
                summary.cashflow_count += 1;
            }
        }

        for s in by_cur.values_mut() {
            s.net_ledger_delta = Usd::from_raw(
                s.realized_trade_pnl
                    .raw()
                    .saturating_sub(s.actual_fees_paid.raw())
                    .saturating_add(s.settled_funding.raw())
                    .saturating_add(s.rebates.raw())
                    .saturating_add(s.transfers.raw())
                    .saturating_add(s.adjustments.raw()),
            );
        }

        by_cur.into_values().collect()
    }

    /// Compute the net realized/cashflow ledger delta for `(acct, currency)` strictly AFTER
    /// `cutoff_ts_ms` (`ts_ms > cutoff_ts_ms`).
    ///
    /// Replays FIFO cost basis across all historical fills on `(acct, currency, symbol)` so
    /// post-cutoff closing fills realize exact PnL against pre-cutoff opening lots, while never
    /// double-counting fills, fees, funding, or cashflows already baked into the balance baseline
    /// at `cutoff_ts_ms`.
    pub fn account_currency_delta_since(
        &self,
        acct: &AccountKey,
        currency: &str,
        cutoff_ts_ms: i64,
    ) -> Usd {
        let target_cur = normalize_currency(currency);
        let get_cur = |c: &str| normalize_currency(c);

        let mut realized_post = Usd::ZERO;
        let mut fees_post = Usd::ZERO;

        if let Some(acct_fills) = self.fills.get(acct) {
            let mut by_sym: BTreeMap<String, Vec<&FillRecord>> = BTreeMap::new();
            for rec in acct_fills.values() {
                let cur = self
                    .fill_attributions
                    .get(&(acct.clone(), rec.fill_id.clone()))
                    .map(|a| get_cur(&a.currency))
                    .unwrap_or_else(|| DEFAULT_CURRENCY.to_string());
                if cur == target_cur {
                    by_sym.entry(rec.symbol.clone()).or_default().push(rec);
                }
            }
            for (_sym, mut recs) in by_sym {
                recs.sort_by(|a, b| {
                    (a.settle_ts_ms, a.fill_id.as_str()).cmp(&(b.settle_ts_ms, b.fill_id.as_str()))
                });
                let mut q: VecDeque<FifoLot> = VecDeque::new();
                for rec in recs {
                    let is_post = rec.settle_ts_ms > cutoff_ts_ms;
                    let mut rem = rec.qty;
                    while rem.is_positive() {
                        let Some(front) = q.front_mut() else {
                            break;
                        };
                        if front.side == rec.side {
                            break;
                        }
                        let m = rem.min(front.qty);
                        if is_post {
                            realized_post += match front.side {
                                Side::Buy => rec.price.mul_qty(m) - front.price.mul_qty(m),
                                Side::Sell => front.price.mul_qty(m) - rec.price.mul_qty(m),
                            };
                        }
                        front.qty = front.qty.saturating_sub(m);
                        rem = rem.saturating_sub(m);
                        if front.qty.is_zero() {
                            q.pop_front();
                        }
                    }
                    if rem.is_positive() {
                        q.push_back(FifoLot {
                            side: rec.side,
                            qty: rem,
                            price: rec.price,
                        });
                    }
                    if is_post {
                        fees_post += rec.fee_status.fee_usd_or_zero();
                    }
                }
            }
        }

        let mut settled_funding_post = Usd::ZERO;
        if let Some(acct_fs) = self.funding_settlements.get(acct) {
            for fs in acct_fs.values() {
                if fs.settle_ts_ms <= cutoff_ts_ms {
                    continue;
                }
                let cur = self
                    .funding_allocations
                    .get(acct)
                    .and_then(|m| m.get(&fs.settlement_id))
                    .map(|a| get_cur(&a.currency))
                    .unwrap_or_else(|| DEFAULT_CURRENCY.to_string());
                if cur == target_cur {
                    settled_funding_post += fs.amount_usd;
                }
            }
        }

        let mut rebates_post = Usd::ZERO;
        let mut transfers_post = Usd::ZERO;
        let mut adjustments_post = Usd::ZERO;
        if let Some(cfs) = self.account_cashflows.get(acct) {
            for cf in cfs.values() {
                if cf.ts_ms <= cutoff_ts_ms {
                    continue;
                }
                if get_cur(&cf.currency) != target_cur {
                    continue;
                }
                match cf.kind {
                    AccountCashflowKind::Rebate => rebates_post += cf.amount,
                    AccountCashflowKind::Transfer => transfers_post += cf.amount,
                    AccountCashflowKind::Adjustment => adjustments_post += cf.amount,
                    AccountCashflowKind::FundingSettlement => settled_funding_post += cf.amount,
                    AccountCashflowKind::Fee => fees_post -= cf.amount,
                    AccountCashflowKind::TradeFill => realized_post += cf.amount,
                }
            }
        }

        Usd::from_raw(
            realized_post
                .raw()
                .saturating_sub(fees_post.raw())
                .saturating_add(settled_funding_post.raw())
                .saturating_add(rebates_post.raw())
                .saturating_add(transfers_post.raw())
                .saturating_add(adjustments_post.raw()),
        )
    }

    /// Compute separate predicted next-settlement funding estimates for an account's open positions.
    /// These estimates are strictly display-only and NEVER modify settled general-ledger totals.
    pub fn predict_funding_for_account(
        &self,
        acct: &AccountKey,
        positions: &FxHashMap<String, PairPosition>,
        market: &crate::market::MarketState,
        valuation_ts_ms: i64,
        currency: &str,
    ) -> Vec<PredictedFundingEstimate> {
        let cur = normalize_currency(currency);
        let rule = self.venue_funding_rule(acct.venue);
        let default_acct = AccountKey::legacy_default(acct.venue);
        let mut out = Vec::new();
        for p in positions.values() {
            if p.is_confirmed_flat() {
                continue;
            }
            let mut push_leg = |leg_venue: Venue,
                                bound: &Option<AccountKey>,
                                leg_id: String,
                                signed_qty: SignedQty| {
                if leg_venue != acct.venue || signed_qty.is_zero() {
                    return;
                }
                let matches = match bound {
                    Some(b) => b == acct || *b == default_acct || *acct == default_acct,
                    None => true,
                };
                if !matches {
                    return;
                }
                let Some(fund) = market.funding_fresh(acct.venue, &p.symbol, valuation_ts_ms) else {
                    return;
                };
                let mark_px = if fund.mark_px.is_positive() {
                    fund.mark_px
                } else if let Some(vpx) = market.valuation_price(acct.venue, &p.symbol, valuation_ts_ms) {
                    vpx
                } else {
                    return;
                };
                // Long pays positive funding rate (`-qty * mark * rate * hours`), short receives (`+`).
                let abs_qty = Qty::from_raw(signed_qty.raw().abs()).unwrap_or(Qty::ZERO);
                let notional_raw = mark_px.mul_qty(abs_qty).raw();
                let signed_notional = if signed_qty.raw() > 0 {
                    notional_raw
                } else {
                    -notional_raw
                };
                let est_raw = -(signed_notional
                    .saturating_mul(fund.rate_1h.raw() as i128)
                    .saturating_mul(rule.interval_hours as i128)
                    / crate::fixed::SCALE_I128);
                out.push(PredictedFundingEstimate {
                    account: acct.clone(),
                    symbol: p.symbol.clone(),
                    currency: cur.clone(),
                    strategy_instance_id: if p.strategy_instance_id.is_empty() {
                        None
                    } else {
                        Some(p.strategy_instance_id.clone())
                    },
                    pair_id: Some(p.economic_id.clone()),
                    leg_id: Some(leg_id),
                    position_qty: signed_qty,
                    mark_px,
                    rate_1h: fund.rate_1h,
                    interval_hours: rule.interval_hours,
                    estimated_next_funding_usd: Usd::from_raw(est_raw),
                    valuation_ts_ms,
                });
            };
            if p.long_qty.is_positive() {
                push_leg(
                    p.long_venue,
                    &p.long_account,
                    p.leg_id_for_venue(p.long_venue),
                    p.long_qty.to_signed(),
                );
            }
            if p.short_qty.is_positive() {
                push_leg(
                    p.short_venue,
                    &p.short_account,
                    p.leg_id_for_venue(p.short_venue),
                    -p.short_qty.to_signed(),
                );
            }
        }
        out.sort_by(|a, b| {
            (
                a.symbol.as_str(),
                a.pair_id.as_deref().unwrap_or(""),
                a.leg_id.as_deref().unwrap_or(""),
            )
                .cmp(&(
                    b.symbol.as_str(),
                    b.pair_id.as_deref().unwrap_or(""),
                    b.leg_id.as_deref().unwrap_or(""),
                ))
        });
        out
    }

    pub fn account_general_ledger_view(
        &self,
        acct: &AccountKey,
        positions: &FxHashMap<String, PairPosition>,
        market: &crate::market::MarketState,
        valuation_ts_ms: i64,
        default_currency: &str,
    ) -> AccountGeneralLedgerView {
        AccountGeneralLedgerView {
            account: acct.clone(),
            settled_by_currency: self.account_currency_summaries(acct),
            predicted_funding: self.predict_funding_for_account(
                acct,
                positions,
                market,
                valuation_ts_ms,
                default_currency,
            ),
        }
    }

    /// Compute strategy sub-ledgers at leg granularity `(strategy_instance_id, pair_id, leg_id)`
    /// using the configured `CostBasisMethod`, separating realized PnL from same-timestamp
    /// unrealized PnL (never fabricating missing mark prices).
    pub fn strategy_leg_subledgers(
        &self,
        positions: &FxHashMap<String, PairPosition>,
        orders: &FxHashMap<String, TrackedOrder>,
        valuation_ts_ms: i64,
        mark_prices: &FxHashMap<(Venue, String), Price>,
    ) -> Vec<StrategyLegSubLedger> {
        let mut ord_by_cid: FxHashMap<&str, &TrackedOrder> = FxHashMap::default();
        for o in orders.values() {
            ord_by_cid.insert(o.client_order_id.as_str(), o);
        }
        let mut pos_by_pair: FxHashMap<&str, &PairPosition> = FxHashMap::default();
        for p in positions.values() {
            pos_by_pair.insert(p.economic_id.as_str(), p);
            pos_by_pair.insert(p.pair_id.as_str(), p);
        }

        // Canonical sub-ledger leg key:
        // (strategy_instance_id, pair_id, leg_id, AccountKey, symbol, currency)
        type LegKey = (String, String, String, AccountKey, String, String);
        let mut fills_by_leg: BTreeMap<LegKey, Vec<&FillRecord>> = BTreeMap::new();
        for (acct, acct_fills) in &self.fills {
            for rec in acct_fills.values() {
                let Some(attr) = self
                    .fill_attributions
                    .get(&(acct.clone(), rec.fill_id.clone()))
                    .cloned()
                    .or_else(|| Self::infer_fill_attribution(rec, &ord_by_cid, &pos_by_pair))
                else {
                    continue;
                };
                if attr.pair_id.trim().is_empty() && attr.strategy_instance_id.trim().is_empty() {
                    continue;
                }
                let leg_id = if attr.leg_id.trim().is_empty() {
                    format!("{}:{}", attr.pair_id, rec.venue.as_str())
                } else {
                    attr.leg_id.clone()
                };
                let cur = normalize_currency(&attr.currency);
                fills_by_leg
                    .entry((
                        attr.strategy_instance_id,
                        attr.pair_id,
                        leg_id,
                        acct.clone(),
                        rec.symbol.clone(),
                        cur,
                    ))
                    .or_default()
                    .push(rec);
            }
        }

        let mut funding_by_leg: BTreeMap<LegKey, Usd> = BTreeMap::new();
        for (acct, alloc_map) in &self.funding_allocations {
            for alloc in alloc_map.values() {
                let cur = normalize_currency(&alloc.currency);
                for a in &alloc.allocations {
                    let key = (
                        a.strategy_instance_id.clone(),
                        a.pair_id.clone(),
                        a.leg_id.clone(),
                        acct.clone(),
                        alloc.symbol.clone(),
                        cur.clone(),
                    );
                    *funding_by_leg.entry(key).or_insert(Usd::ZERO) += a.amount_usd;
                }
            }
        }
        // Fallback for legacy funding settlements without persisted `funding_allocations`.
        for (acct, fs_map) in &self.funding_settlements {
            for fs in fs_map.values() {
                if self
                    .funding_allocations
                    .get(acct)
                    .is_some_and(|m| m.contains_key(&fs.settlement_id))
                {
                    continue;
                }
                if let Some(ref pid) = fs.pair_id {
                    let (strat, leg_id) = pos_by_pair
                        .get(pid.as_str())
                        .map(|p| (p.strategy_instance_id.clone(), p.leg_id_for_venue(fs.venue)))
                        .unwrap_or_else(|| {
                            (String::new(), format!("{pid}:{}", fs.venue.as_str()))
                        });
                    let key = (
                        strat,
                        pid.clone(),
                        leg_id,
                        acct.clone(),
                        fs.symbol.clone(),
                        DEFAULT_CURRENCY.to_string(),
                    );
                    *funding_by_leg.entry(key).or_insert(Usd::ZERO) += fs.amount_usd;
                }
            }
        }

        let mut rebates_by_leg: BTreeMap<LegKey, Usd> = BTreeMap::new();
        let mut adj_by_leg: BTreeMap<LegKey, Usd> = BTreeMap::new();
        for (acct, sub_map) in &self.strategy_subledger_entries {
            for se in sub_map.values() {
                let key = (
                    se.strategy_instance_id.clone(),
                    se.pair_id.clone(),
                    se.leg_id.clone(),
                    acct.clone(),
                    se.symbol.clone(),
                    normalize_currency(&se.currency),
                );
                match se.source_event_type {
                    AccountCashflowKind::Rebate => {
                        *rebates_by_leg.entry(key).or_insert(Usd::ZERO) += se.amount;
                    }
                    AccountCashflowKind::Adjustment => {
                        *adj_by_leg.entry(key).or_insert(Usd::ZERO) += se.amount;
                    }
                    _ => {}
                }
            }
        }

        let mut all_keys: std::collections::BTreeSet<LegKey> = std::collections::BTreeSet::new();
        for k in fills_by_leg
            .keys()
            .chain(funding_by_leg.keys())
            .chain(rebates_by_leg.keys())
            .chain(adj_by_leg.keys())
        {
            all_keys.insert(k.clone());
        }

        let mut out = Vec::with_capacity(all_keys.len());
        for key in all_keys {
            let (strat, pair_id, leg_id, acct, symbol, currency) = key.clone();
            let mut realized_trade_pnl = Usd::ZERO;
            let mut actual_fees_paid = Usd::ZERO;
            let mut open_signed_raw: i64 = 0;
            let mut open_cost_basis = Usd::ZERO;

            if let Some(mut recs) = fills_by_leg.remove(&key) {
                recs.sort_by(|a, b| {
                    (a.settle_ts_ms, a.fill_id.as_str()).cmp(&(b.settle_ts_ms, b.fill_id.as_str()))
                });
                match self.cost_basis_method {
                    CostBasisMethod::FifoPerLeg => {
                        let mut q: VecDeque<FifoLot> = VecDeque::new();
                        for rec in recs {
                            let mut rem = rec.qty;
                            while rem.is_positive() {
                                let Some(front) = q.front_mut() else {
                                    break;
                                };
                                if front.side == rec.side {
                                    break;
                                }
                                let m = rem.min(front.qty);
                                realized_trade_pnl += match front.side {
                                    Side::Buy => rec.price.mul_qty(m) - front.price.mul_qty(m),
                                    Side::Sell => front.price.mul_qty(m) - rec.price.mul_qty(m),
                                };
                                front.qty = front.qty.saturating_sub(m);
                                rem = rem.saturating_sub(m);
                                if front.qty.is_zero() {
                                    q.pop_front();
                                }
                            }
                            if rem.is_positive() {
                                q.push_back(FifoLot {
                                    side: rec.side,
                                    qty: rem,
                                    price: rec.price,
                                });
                            }
                            actual_fees_paid += rec.fee_status.fee_usd_or_zero();
                        }
                        for lot in q {
                            let sign = match lot.side {
                                Side::Buy => 1i64,
                                Side::Sell => -1i64,
                            };
                            open_signed_raw =
                                open_signed_raw.saturating_add(sign.saturating_mul(lot.qty.raw()));
                            open_cost_basis += lot.price.mul_qty(lot.qty);
                        }
                    }
                    CostBasisMethod::WeightedAveragePerLeg => {
                        let mut pos_raw: i64 = 0;
                        let mut cost_raw: i128 = 0;
                        for rec in recs {
                            let fill_raw = rec.qty.raw();
                            let fill_notional = rec.price.mul_qty(rec.qty).raw();
                            let fill_sign = match rec.side {
                                Side::Buy => 1i64,
                                Side::Sell => -1i64,
                            };
                            if pos_raw == 0 || pos_raw.signum() == fill_sign {
                                pos_raw =
                                    pos_raw.saturating_add(fill_sign.saturating_mul(fill_raw));
                                cost_raw = cost_raw.saturating_add(fill_notional);
                            } else {
                                let abs_pos = pos_raw.abs();
                                let matched = abs_pos.min(fill_raw);
                                let closed_cost = cost_raw.saturating_mul(matched as i128)
                                    / (abs_pos as i128);
                                let matched_notional = rec
                                    .price
                                    .mul_qty(Qty::from_raw(matched).unwrap_or(Qty::ZERO))
                                    .raw();
                                let pnl_step = if pos_raw > 0 {
                                    matched_notional - closed_cost
                                } else {
                                    closed_cost - matched_notional
                                };
                                realized_trade_pnl += Usd::from_raw(pnl_step);
                                cost_raw = cost_raw.saturating_sub(closed_cost);
                                let rem_fill = fill_raw - matched;
                                if rem_fill > 0 {
                                    pos_raw = fill_sign.saturating_mul(rem_fill);
                                    cost_raw = rec
                                        .price
                                        .mul_qty(Qty::from_raw(rem_fill).unwrap_or(Qty::ZERO))
                                        .raw();
                                } else {
                                    pos_raw = pos_raw.signum().saturating_mul(abs_pos - matched);
                                    if pos_raw == 0 {
                                        cost_raw = 0;
                                    }
                                }
                            }
                            actual_fees_paid += rec.fee_status.fee_usd_or_zero();
                        }
                        open_signed_raw = pos_raw;
                        open_cost_basis = Usd::from_raw(cost_raw);
                    }
                }
            }

            let settled_funding = funding_by_leg.get(&key).copied().unwrap_or(Usd::ZERO);
            let rebates = rebates_by_leg.get(&key).copied().unwrap_or(Usd::ZERO);
            let adjustments = adj_by_leg.get(&key).copied().unwrap_or(Usd::ZERO);
            let realized_net_pnl = Usd::from_raw(
                realized_trade_pnl
                    .raw()
                    .saturating_sub(actual_fees_paid.raw())
                    .saturating_add(settled_funding.raw())
                    .saturating_add(rebates.raw())
                    .saturating_add(adjustments.raw()),
            );

            let mark_price = mark_prices
                .get(&(acct.venue, symbol.clone()))
                .copied()
                .filter(|p| p.is_positive());
            let unrealized_pnl = if open_signed_raw == 0 {
                Some(Usd::ZERO)
            } else {
                mark_price.map(|px| {
                    let abs_qty = Qty::from_raw(open_signed_raw.abs()).unwrap_or(Qty::ZERO);
                    let mkt_val = px.mul_qty(abs_qty);
                    if open_signed_raw > 0 {
                        mkt_val - open_cost_basis
                    } else {
                        open_cost_basis - mkt_val
                    }
                })
            };

            out.push(StrategyLegSubLedger {
                strategy_instance_id: strat,
                pair_id,
                leg_id,
                account: acct,
                symbol,
                currency,
                cost_basis_method: self.cost_basis_method,
                realized_trade_pnl,
                actual_fees_paid,
                settled_funding,
                rebates,
                adjustments,
                realized_net_pnl,
                open_qty: SignedQty::from_raw(open_signed_raw),
                open_cost_basis,
                valuation_ts_ms,
                mark_price,
                unrealized_pnl,
            });
        }
        out
    }

    pub fn strategy_pair_subledger(
        &self,
        strategy_instance_id: &str,
        pair_id: &str,
        positions: &FxHashMap<String, PairPosition>,
        orders: &FxHashMap<String, TrackedOrder>,
        valuation_ts_ms: i64,
        mark_prices: &FxHashMap<(Venue, String), Price>,
    ) -> Option<StrategyPairSubLedger> {
        let legs: Vec<StrategyLegSubLedger> = self
            .strategy_leg_subledgers(positions, orders, valuation_ts_ms, mark_prices)
            .into_iter()
            .filter(|l| l.strategy_instance_id == strategy_instance_id && l.pair_id == pair_id)
            .collect();
        if legs.is_empty() {
            return None;
        }
        let symbol = legs[0].symbol.clone();
        let mut realized_trade_pnl = Usd::ZERO;
        let mut actual_fees_paid = Usd::ZERO;
        let mut settled_funding = Usd::ZERO;
        let mut rebates = Usd::ZERO;
        let mut adjustments = Usd::ZERO;
        let mut all_legs_valued = true;
        let mut unrealized_sum = Usd::ZERO;
        for l in &legs {
            realized_trade_pnl += l.realized_trade_pnl;
            actual_fees_paid += l.actual_fees_paid;
            settled_funding += l.settled_funding;
            rebates += l.rebates;
            adjustments += l.adjustments;
            match l.unrealized_pnl {
                Some(u) => unrealized_sum += u,
                None => all_legs_valued = false,
            }
        }
        let realized_net_pnl = Usd::from_raw(
            realized_trade_pnl
                .raw()
                .saturating_sub(actual_fees_paid.raw())
                .saturating_add(settled_funding.raw())
                .saturating_add(rebates.raw())
                .saturating_add(adjustments.raw()),
        );
        Some(StrategyPairSubLedger {
            strategy_instance_id: strategy_instance_id.to_string(),
            pair_id: pair_id.to_string(),
            symbol,
            cost_basis_method: self.cost_basis_method,
            realized_trade_pnl,
            actual_fees_paid,
            settled_funding,
            rebates,
            adjustments,
            realized_net_pnl,
            valuation_ts_ms,
            all_legs_valued,
            unrealized_pnl: if all_legs_valued {
                Some(unrealized_sum)
            } else {
                None
            },
            legs,
        })
    }

    pub fn strategy_instance_subledger(
        &self,
        strategy_instance_id: &str,
        positions: &FxHashMap<String, PairPosition>,
        orders: &FxHashMap<String, TrackedOrder>,
        valuation_ts_ms: i64,
        mark_prices: &FxHashMap<(Venue, String), Price>,
    ) -> StrategyInstanceSubLedger {
        let legs: Vec<StrategyLegSubLedger> = self
            .strategy_leg_subledgers(positions, orders, valuation_ts_ms, mark_prices)
            .into_iter()
            .filter(|l| l.strategy_instance_id == strategy_instance_id)
            .collect();
        let mut realized_trade_pnl = Usd::ZERO;
        let mut actual_fees_paid = Usd::ZERO;
        let mut settled_funding = Usd::ZERO;
        let mut rebates = Usd::ZERO;
        let mut adjustments = Usd::ZERO;
        let mut all_legs_valued = true;
        let mut unrealized_sum = Usd::ZERO;
        for l in &legs {
            realized_trade_pnl += l.realized_trade_pnl;
            actual_fees_paid += l.actual_fees_paid;
            settled_funding += l.settled_funding;
            rebates += l.rebates;
            adjustments += l.adjustments;
            match l.unrealized_pnl {
                Some(u) => unrealized_sum += u,
                None => all_legs_valued = false,
            }
        }
        let realized_net_pnl = Usd::from_raw(
            realized_trade_pnl
                .raw()
                .saturating_sub(actual_fees_paid.raw())
                .saturating_add(settled_funding.raw())
                .saturating_add(rebates.raw())
                .saturating_add(adjustments.raw()),
        );
        StrategyInstanceSubLedger {
            strategy_instance_id: strategy_instance_id.to_string(),
            cost_basis_method: self.cost_basis_method,
            realized_trade_pnl,
            actual_fees_paid,
            settled_funding,
            rebates,
            adjustments,
            realized_net_pnl,
            valuation_ts_ms,
            all_legs_valued,
            unrealized_pnl: if all_legs_valued {
                Some(unrealized_sum)
            } else {
                None
            },
            legs,
        }
    }

    #[inline]
    pub(crate) fn merge_fill_fee(prev: FeeStatus, incoming: FeeStatus) -> (FeeStatus, Fee, bool) {
        let norm = |f: FeeStatus| match f {
            FeeStatus::Reported(v) if v.is_zero() => FeeStatus::ConfirmedZero,
            other => other,
        };
        let prev = norm(prev);
        let incoming = norm(incoming);
        match (prev, incoming) {
            (p, FeeStatus::Missing) => (p, Usd::ZERO, false),
            (FeeStatus::Missing, FeeStatus::ConfirmedZero) => {
                (FeeStatus::ConfirmedZero, Usd::ZERO, false)
            }
            (FeeStatus::Missing, FeeStatus::Reported(v)) => (FeeStatus::Reported(v), v, false),
            (FeeStatus::ConfirmedZero, FeeStatus::ConfirmedZero) => {
                (FeeStatus::ConfirmedZero, Usd::ZERO, false)
            }
            (FeeStatus::ConfirmedZero, FeeStatus::Reported(v)) => {
                (FeeStatus::Reported(v), v, true)
            }
            (FeeStatus::Reported(old), FeeStatus::ConfirmedZero) => {
                (FeeStatus::Reported(old), Usd::ZERO, true)
            }
            (FeeStatus::Reported(old), FeeStatus::Reported(new)) => {
                if old == new {
                    (FeeStatus::Reported(old), Usd::ZERO, false)
                } else {
                    let kept = if new > old { new } else { old };
                    let delta = kept - old;
                    (FeeStatus::Reported(kept), delta, true)
                }
            }
        }
    }

    /// Returns `(FillIngestResult, mutated)`.
    fn apply_fill_in_memory(&mut self, mut fill: FillRecord) -> (FillIngestResult, bool) {
        fill.normalize_ids();
        if let FeeStatus::Reported(v) = fill.fee_status {
            if v.is_zero() {
                fill.fee_status = FeeStatus::ConfirmedZero;
            }
        }
        let acct = fill.account_key();

        if let Some(existing) = self
            .fills
            .get_mut(&acct)
            .and_then(|m| m.get_mut(fill.fill_id.as_str()))
        {
            let prev_fee = existing.fee_status;
            let (merged_fee, fee_delta, fee_conflict) =
                Self::merge_fill_fee(prev_fee, fill.fee_status);

            let mut mutated = merged_fee != prev_fee || fee_conflict;
            existing.fee_status = merged_fee;

            if existing.client_order_id.is_none() && fill.client_order_id.is_some() {
                existing.client_order_id = fill.client_order_id.clone();
                mutated = true;
            }
            let mut newly_indexed_oid: Option<String> = None;
            if existing.exchange_order_id.is_none() {
                if let Some(ref oid) = fill.exchange_order_id {
                    if !oid.trim().is_empty() {
                        existing.exchange_order_id = Some(oid.clone());
                        newly_indexed_oid = Some(oid.clone());
                        mutated = true;
                    }
                }
            }
            let mut newly_bound_pair = false;
            if existing.pair_id.is_none() && fill.pair_id.is_some() {
                existing.pair_id = fill.pair_id.clone();
                newly_bound_pair = true;
                mutated = true;
            }
            if fill.backfill_ts_ms > existing.backfill_ts_ms && mutated {
                existing.backfill_ts_ms = fill.backfill_ts_ms;
            }

            let fid_clone = existing.fill_id.clone();
            let sym_clone = existing.symbol.clone();
            let pid_opt = existing.pair_id.clone();

            if let Some(oid) = newly_indexed_oid {
                let entry = self
                    .oid_fills_index
                    .entry(acct.clone())
                    .or_default()
                    .entry(oid)
                    .or_default();
                if !entry.iter().any(|x| x == &fid_clone) {
                    entry.push(fid_clone);
                }
            }

            if !fee_delta.is_zero() {
                self.total_fees += fee_delta;
                if let Some(ref pid) = pid_opt {
                    if !newly_bound_pair {
                        self.pair_pnls.entry(pid.clone()).or_default().total_fees += fee_delta;
                    }
                }
            }
            if newly_bound_pair {
                self.recompute_fifo_for_account_symbol(&acct, &sym_clone);
                self.recompute_all_pair_summaries();
            }
            if fee_conflict {
                let already = self.has_recorded_fee_conflict(
                    &acct,
                    &fill.fill_id,
                    prev_fee,
                    fill.fee_status,
                );
                if !already {
                    self.fee_conflicts.push(FeeConflictRecord {
                        environment: acct.environment.clone(),
                        venue: acct.venue,
                        account_id: acct.account_id.clone(),
                        fill_id: fill.fill_id.clone(),
                        prev_fee,
                        incoming_fee: fill.fee_status,
                        ts_ms: fill.backfill_ts_ms,
                    });
                }
            }

            return (
                FillIngestResult {
                    is_new_fill: false,
                    realized_trade_pnl_delta: Usd::ZERO,
                    fee_delta,
                    fee_conflict,
                },
                mutated,
            );
        }

        let sym = fill.symbol.clone();
        let fid = fill.fill_id.clone();
        let settle_ts = fill.settle_ts_ms;
        let side = fill.side;
        let qty = fill.qty;
        let price = fill.price;
        let pair_id_opt = fill.pair_id.clone();
        let fee_delta = fill.fee_status.fee_usd_or_zero();

        if let Some(ref oid) = fill.exchange_order_id {
            if !oid.trim().is_empty() {
                let entry = self
                    .oid_fills_index
                    .entry(acct.clone())
                    .or_default()
                    .entry(oid.clone())
                    .or_default();
                if !entry.iter().any(|x| x == &fid) {
                    entry.push(fid.clone());
                }
            }
        }

        let in_order = match self
            .last_fifo_order
            .get(&acct)
            .and_then(|m| m.get(sym.as_str()))
        {
            None => true,
            Some((last_ts, last_fid)) => {
                settle_ts > *last_ts
                    || (settle_ts == *last_ts && fid.as_str() >= last_fid.as_str())
            }
        };

        self.fills
            .entry(acct.clone())
            .or_default()
            .insert(fid.clone(), fill);
        self.total_fill_count += 1;

        let realized_delta = if in_order {
            let d = self.apply_fifo_step(&acct, &sym, side, qty, price);
            self.realized_trade_pnl += d;
            *self
                .symbol_realized_pnl
                .entry(acct.clone())
                .or_default()
                .entry(sym.clone())
                .or_insert(Usd::ZERO) += d;
            self.last_fifo_order
                .entry(acct.clone())
                .or_default()
                .insert(sym.clone(), (settle_ts, fid));
            if let Some(ref pid) = pair_id_opt {
                let entry = self.pair_pnls.entry(pid.clone()).or_default();
                entry.gross_trade_pnl += d;
                entry.total_fees += fee_delta;
            }
            d
        } else {
            let prev_total = self.realized_trade_pnl;
            self.recompute_fifo_for_account_symbol(&acct, &sym);
            self.recompute_all_pair_summaries();
            self.realized_trade_pnl - prev_total
        };

        if !fee_delta.is_zero() {
            self.total_fees += fee_delta;
        }

        (
            FillIngestResult {
                is_new_fill: true,
                realized_trade_pnl_delta: realized_delta,
                fee_delta,
                fee_conflict: false,
            },
            true,
        )
    }

    fn apply_fifo_step(
        &mut self,
        acct: &AccountKey,
        symbol: &str,
        side: Side,
        qty: Qty,
        price: Price,
    ) -> Usd {
        let queue = self
            .fifo_lots
            .entry(acct.clone())
            .or_default()
            .entry(symbol.to_string())
            .or_default();
        let mut remaining = qty;
        let mut realized = Usd::ZERO;

        while remaining.is_positive() {
            let Some(front) = queue.front_mut() else {
                break;
            };
            if front.side == side {
                break;
            }
            let matched = remaining.min(front.qty);
            let pnl = match front.side {
                Side::Buy => price.mul_qty(matched) - front.price.mul_qty(matched),
                Side::Sell => front.price.mul_qty(matched) - price.mul_qty(matched),
            };
            realized += pnl;
            front.qty = front.qty.saturating_sub(matched);
            remaining = remaining.saturating_sub(matched);
            if front.qty.is_zero() {
                queue.pop_front();
            }
        }

        if remaining.is_positive() {
            queue.push_back(FifoLot {
                side,
                qty: remaining,
                price,
            });
        }

        realized
    }

    /// Deterministically recompute FIFO lots and realized trade PnL for `(acct, symbol)`
    /// strictly ordered by `(settle_ts_ms ASC, fill_id ASC)`.
    fn recompute_fifo_for_account_symbol(&mut self, acct: &AccountKey, symbol: &str) {
        let mut sym_fills: Vec<(i64, String, Side, Qty, Price)> = self
            .fills
            .get(acct)
            .map(|m| {
                m.values()
                    .filter(|f| f.symbol == symbol)
                    .map(|f| (f.settle_ts_ms, f.fill_id.clone(), f.side, f.qty, f.price))
                    .collect()
            })
            .unwrap_or_default();
        sym_fills.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));

        let old_sym_pnl = self
            .symbol_realized_pnl
            .get(acct)
            .and_then(|m| m.get(symbol))
            .copied()
            .unwrap_or(Usd::ZERO);
        if let Some(m) = self.fifo_lots.get_mut(acct) {
            m.remove(symbol);
        }

        let mut new_sym_pnl = Usd::ZERO;
        let mut last_ord: Option<(i64, String)> = None;
        for (ts, fid, side, qty, price) in sym_fills {
            new_sym_pnl += self.apply_fifo_step(acct, symbol, side, qty, price);
            last_ord = Some((ts, fid));
        }

        self.symbol_realized_pnl
            .entry(acct.clone())
            .or_default()
            .insert(symbol.to_string(), new_sym_pnl);
        if let Some(lo) = last_ord {
            self.last_fifo_order
                .entry(acct.clone())
                .or_default()
                .insert(symbol.to_string(), lo);
        }
        self.realized_trade_pnl = self.realized_trade_pnl - old_sym_pnl + new_sym_pnl;
    }

    /// Deterministically rebuild per-pair `gross_trade_pnl` and `total_fees` while preserving `total_funding`.
    fn recompute_all_pair_summaries(&mut self) {
        let saved_funding: FxHashMap<String, Usd> = self
            .pair_pnls
            .iter()
            .filter(|(_, s)| !s.total_funding.is_zero())
            .map(|(k, s)| (k.clone(), s.total_funding))
            .collect();
        self.pair_pnls.clear();
        for (pid, f) in saved_funding {
            self.pair_pnls.entry(pid).or_default().total_funding = f;
        }

        for acct_fills in self.fills.values() {
            let mut by_sym: FxHashMap<&str, Vec<&FillRecord>> = FxHashMap::default();
            for rec in acct_fills.values() {
                by_sym.entry(rec.symbol.as_str()).or_default().push(rec);
            }
            for (_sym, mut recs) in by_sym {
                recs.sort_by(|a, b| {
                    a.settle_ts_ms
                        .cmp(&b.settle_ts_ms)
                        .then_with(|| a.fill_id.cmp(&b.fill_id))
                });
                let mut q: VecDeque<FifoLot> = VecDeque::new();
                for rec in recs {
                    let mut rem = rec.qty;
                    let mut pnl = Usd::ZERO;
                    while rem.is_positive() {
                        let Some(front) = q.front_mut() else {
                            break;
                        };
                        if front.side == rec.side {
                            break;
                        }
                        let m = rem.min(front.qty);
                        pnl += match front.side {
                            Side::Buy => rec.price.mul_qty(m) - front.price.mul_qty(m),
                            Side::Sell => front.price.mul_qty(m) - rec.price.mul_qty(m),
                        };
                        front.qty = front.qty.saturating_sub(m);
                        rem = rem.saturating_sub(m);
                        if front.qty.is_zero() {
                            q.pop_front();
                        }
                    }
                    if rem.is_positive() {
                        q.push_back(FifoLot {
                            side: rec.side,
                            qty: rem,
                            price: rec.price,
                        });
                    }
                    if let Some(ref pid) = rec.pair_id {
                        let entry = self.pair_pnls.entry(pid.clone()).or_default();
                        entry.gross_trade_pnl += pnl;
                        entry.total_fees += rec.fee_status.fee_usd_or_zero();
                    }
                }
            }
        }
    }
}

impl Default for Ledger {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[allow(clippy::too_many_arguments)]
    fn mk_fill(
        venue: Venue,
        fill_id: &str,
        side: Side,
        qty: f64,
        px: f64,
        fee: FeeStatus,
        settle_ts: i64,
        backfill_ts: i64,
    ) -> FillRecord {
        FillRecord {
            environment: DEFAULT_ACCOUNT_ENV.to_string(),
            venue,
            account_id: DEFAULT_ACCOUNT_ID.to_string(),
            fill_id: fill_id.into(),
            client_order_id: Some("cid-1".into()),
            exchange_order_id: Some("oid-1".into()),
            pair_id: Some("pair-1".into()),
            symbol: "CL".into(),
            side,
            qty: Qty::from_f64_lossy(qty).unwrap(),
            price: Price::from_f64_lossy(px).unwrap(),
            fee_status: fee,
            settle_ts_ms: settle_ts,
            backfill_ts_ms: backfill_ts,
        }
    }

    #[test]
    fn ledger_fifo_dedup_fee_backfill_and_crash_replay_interleaving() {
        let dir = tempdir().unwrap();
        let db = dir.path().join("ledger.db");
        let mut storage = Storage::open_file(&db).unwrap();
        let mut ledger = Ledger::new();

        let r1 = ledger
            .ingest_fill(
                &mut storage,
                mk_fill(
                    Venue::Bulk,
                    "f-1",
                    Side::Buy,
                    10.0,
                    70.0,
                    FeeStatus::Missing,
                    1_000,
                    1_005,
                ),
            )
            .unwrap();
        assert!(r1.is_new_fill);
        assert_eq!(ledger.total_fees(), Usd::ZERO);

        let r1_bf = ledger
            .ingest_fill(
                &mut storage,
                mk_fill(
                    Venue::Bulk,
                    "f-1",
                    Side::Buy,
                    10.0,
                    70.0,
                    FeeStatus::Reported(Usd::from_cents(50)),
                    1_000,
                    5_000,
                ),
            )
            .unwrap();
        assert!(!r1_bf.is_new_fill);
        assert_eq!(r1_bf.fee_delta, Usd::from_cents(50));
        assert_eq!(ledger.total_fees(), Usd::from_cents(50));
        let stored_f1 = ledger.get_fill(Venue::Bulk, "f-1").unwrap();
        assert_eq!(stored_f1.settle_ts_ms, 1_000);
        assert_eq!(stored_f1.backfill_ts_ms, 5_000);

        ledger
            .ingest_fill(
                &mut storage,
                mk_fill(
                    Venue::Bulk,
                    "f-2",
                    Side::Sell,
                    10.0,
                    72.0,
                    FeeStatus::Reported(Usd::from_cents(70)),
                    2_000,
                    2_010,
                ),
            )
            .unwrap();
        assert_eq!(ledger.realized_trade_pnl(), Usd::from_dollars(20));
        assert_eq!(ledger.total_fees(), Usd::from_cents(120));
        assert_eq!(ledger.realized_net_pnl(), Usd::from_cents(1880));

        drop(ledger);
        let recovered = storage.load_all().unwrap();
        let mut ledger2 = Ledger::rebuild_from_storage(&recovered);
        assert_eq!(ledger2.realized_net_pnl(), Usd::from_cents(1880));

        ledger2
            .ingest_fill(
                &mut storage,
                mk_fill(
                    Venue::Bulk,
                    "f-1",
                    Side::Buy,
                    10.0,
                    70.0,
                    FeeStatus::Reported(Usd::from_cents(50)),
                    1_000,
                    9_000,
                ),
            )
            .unwrap();
        assert_eq!(ledger2.total_fees(), Usd::from_cents(120));
        assert_eq!(ledger2.realized_net_pnl(), Usd::from_cents(1880));
    }

    #[test]
    fn incomplete_page_never_advances_watermark_and_late_attribution_backfills_idempotently() {
        let mut storage = Storage::open_in_memory().unwrap();
        let mut ledger = Ledger::new();

        let bad_page = FillPage {
            has_more: false,
            fills: vec![FillRecord {
                environment: DEFAULT_ACCOUNT_ENV.to_string(),
                venue: Venue::Bulk,
                account_id: DEFAULT_ACCOUNT_ID.to_string(),
                fill_id: "f-late".into(),
                client_order_id: None,
                exchange_order_id: Some("oid-late".into()),
                pair_id: None,
                symbol: "CL".into(),
                side: Side::Buy,
                qty: Qty::from_int(2).unwrap(),
                price: Price::from_int(70).unwrap(),
                fee_status: FeeStatus::Missing,
                settle_ts_ms: 10_000,
                backfill_ts_ms: 10_500,
            }],
            next_cursor: Some("cursor-2".into()),
            has_missing_fields: true,
        };
        let out = ledger
            .ingest_fills_page(&mut storage, Venue::Bulk, bad_page, 10_500)
            .unwrap();
        assert!(!out.watermark_advanced);
        assert!(ledger.watermark(Venue::Bulk).is_none());

        let n = ledger
            .bind_late_order_attribution(
                &mut storage,
                Venue::Bulk,
                "oid-late",
                "cid-late",
                "pair-late",
                FeeStatus::Reported(Usd::from_cents(35)),
                11_000,
            )
            .unwrap();
        assert_eq!(n, 1);
        assert_eq!(ledger.total_fees(), Usd::from_cents(35));
        assert_eq!(
            ledger.pair_pnl("pair-late").unwrap().total_fees,
            Usd::from_cents(35)
        );

        ledger
            .bind_late_order_attribution(
                &mut storage,
                Venue::Bulk,
                "oid-late",
                "cid-late",
                "pair-late",
                FeeStatus::Reported(Usd::from_cents(35)),
                12_000,
            )
            .unwrap();
        assert_eq!(ledger.total_fees(), Usd::from_cents(35));
        assert_eq!(
            ledger.pair_pnl("pair-late").unwrap().total_fees,
            Usd::from_cents(35)
        );
    }
}
