//! Single-Writer Order Management System (OMS).
//!
//! All mutations to positions, live orders, persistent close/reduce intents, pending hedge deltas,
//! and reconcile locks pass serially through `SingleWriterOms`, committing atomically to SQLite WAL
//! BEFORE updating in-memory state. This eliminates multi-copy overwrites (e.g. stale `mk` clones
//! overwriting cancel backoff or incremental fill progress) and guarantees deterministic recovery.

use crate::fixed::{Bps, Price, Qty, SignedQty, Usd};
use crate::model::{
    is_canonical_id, AccountKey, AccountLedgerEntry, AccountReconcileReport, AccountSnapshot,
    AssetCategory, CoreError, FeeStatus, FillAttribution, FillRecord, FundingAllocationRecord,
    FundingAllocationRevision, FundingSettlement, OrderApplyOutcome, OrderReport, OrderRole,
    OrderStatus, Side, StrategyIntent, StrategySubLedgerEntry, TimestampPrecision, TrackedOrder,
    Venue, DEFAULT_ACCOUNT_ENV, DEFAULT_ACCOUNT_ID, DEFAULT_CURRENCY,
};
use crate::storage::{
    AtomicWriteBatch, FundingScanProgress, PersistedIntent, PersistedStopLoss, Storage,
    VenueWatermark,
};
use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize};

/// Lifecycle state of a dual-leg pair position.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PairState {
    Flat,
    MakerResting,
    Hedging,
    PairedActive,
    Closing,
    ReconcileRequired,
}

/// Deterministic hedge quantity breakdown separating confirmed fills, confirmed hedges,
/// and unconfirmed in-flight hedge orders (`Unknown` / `Submitted` / `Resting` / `PartiallyFilled`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HedgeShortfallBreakdown {
    pub hedge_venue: Venue,
    pub hedge_side: Side,
    pub confirmed_leading_qty: Qty,
    pub confirmed_hedged_qty: Qty,
    pub inflight_unconfirmed_hedge_qty: Qty,
    pub has_unknown_inflight_hedge: bool,
    pub net_uncovered_qty: Qty,
}

/// Canonical pair position managed exclusively by `SingleWriterOms`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairPosition {
    /// Immutable ledger identity across archival and reuse of the strategy name.
    #[serde(default)]
    pub economic_id: String,
    #[serde(default)]
    pub strategy_pair: String,
    #[serde(default)]
    pub strategy_instance_id: String,
    #[serde(default)]
    pub run_id: String,
    #[serde(default)]
    pub long_leg_id: String,
    #[serde(default)]
    pub short_leg_id: String,
    #[serde(default)]
    pub long_account: Option<AccountKey>,
    #[serde(default)]
    pub short_account: Option<AccountKey>,
    #[serde(default)]
    pub reduction_only: bool,
    pub pair_id: String,
    pub symbol: String,
    pub category: AssetCategory,
    pub long_venue: Venue,
    pub short_venue: Venue,
    /// Strategy-selected passive Maker leg (avoids 300ms-delayed venues & minimizes fee asymmetry on ScaleIn / CloseMaker).
    #[serde(default)]
    pub preferred_maker_venue: Option<Venue>,
    pub state: PairState,
    pub target_notional: Usd,
    pub entry_basis_bps: Bps,
    pub long_qty: Qty,
    pub long_notional: Usd,
    pub short_qty: Qty,
    pub short_notional: Usd,
    /// Persistent close/reduce intent flag — survives restart so a closing pair NEVER re-opens!
    pub close_intent_active: bool,
    pub close_urgent_ioc: bool,
    pub close_reason: Option<String>,
    /// Monotonic exit generation incremented on every close/exit intent so late fills on prior-epoch
    /// orders can NEVER be mistaken for new entries or trigger non-reduce hedging!
    #[serde(default)]
    pub exit_epoch: u64,
    /// Explicit persisted pending hedge shortfall (non-zero when entry fill exceeded hedged qty).
    pub pending_hedge_qty: Qty,
    pub pending_hedge_venue: Option<Venue>,
    pub pending_hedge_side: Option<Side>,
    /// Optional strategy-supplied limit price for the hedge leg (used by DualTaker/OpenPair).
    #[serde(default)]
    pub pending_hedge_limit_px: Option<Price>,
    pub unhedged_since_ms: Option<i64>,
    pub accrued_funding_usd: Usd,
    pub realized_fees_usd: Usd,
    #[serde(default)]
    pub closed_ms: Option<i64>,
    /// Per-venue confirmed exposure intervals, indexed long then short.
    #[serde(default)]
    exposure_windows: [Vec<(i64, Option<i64>)>; 2],
    pub opened_ms: i64,
    pub updated_ms: i64,
}

impl PairPosition {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        pair_id: String,
        symbol: String,
        category: AssetCategory,
        long_venue: Venue,
        short_venue: Venue,
        target_notional: Usd,
        entry_basis_bps: Bps,
        now_ms: i64,
    ) -> Self {
        let long_leg_id = format!("{pair_id}:long:{}", long_venue.as_str());
        let short_leg_id = format!("{pair_id}:short:{}", short_venue.as_str());
        Self {
            economic_id: pair_id.clone(),
            strategy_pair: pair_id.clone(),
            strategy_instance_id: String::new(),
            run_id: String::new(),
            long_leg_id,
            short_leg_id,
            long_account: None,
            short_account: None,
            pair_id,
            symbol,
            category,
            long_venue,
            short_venue,
            preferred_maker_venue: None,
            state: PairState::MakerResting,
            target_notional,
            entry_basis_bps,
            long_qty: Qty::ZERO,
            long_notional: Usd::ZERO,
            short_qty: Qty::ZERO,
            short_notional: Usd::ZERO,
            reduction_only: false,
            close_intent_active: false,
            close_urgent_ioc: false,
            close_reason: None,
            exit_epoch: 0,
            pending_hedge_qty: Qty::ZERO,
            pending_hedge_venue: None,
            pending_hedge_side: None,
            pending_hedge_limit_px: None,
            unhedged_since_ms: None,
            accrued_funding_usd: Usd::ZERO,
            realized_fees_usd: Usd::ZERO,
            closed_ms: None,
            exposure_windows: Default::default(),
            opened_ms: now_ms,
            updated_ms: now_ms,
        }
    }

    #[inline]
    pub fn long_account_key(&self) -> AccountKey {
        self.long_account
            .clone()
            .unwrap_or_else(|| AccountKey::legacy_default(self.long_venue))
    }

    #[inline]
    pub fn short_account_key(&self) -> AccountKey {
        self.short_account
            .clone()
            .unwrap_or_else(|| AccountKey::legacy_default(self.short_venue))
    }

    #[inline]
    pub fn account_for_leg(&self, venue: Venue, is_long_leg: bool) -> AccountKey {
        if is_long_leg {
            self.long_account
                .clone()
                .unwrap_or_else(|| AccountKey::legacy_default(venue))
        } else {
            self.short_account
                .clone()
                .unwrap_or_else(|| AccountKey::legacy_default(venue))
        }
    }

    #[inline]
    pub fn account_for_venue(&self, venue: Venue) -> Option<AccountKey> {
        if venue == self.long_venue {
            Some(self.long_account_key())
        } else if venue == self.short_venue {
            Some(self.short_account_key())
        } else {
            None
        }
    }

    #[inline]
    pub fn leg_id_for_venue(&self, venue: Venue) -> String {
        if venue == self.long_venue {
            if self.long_leg_id.is_empty() {
                format!("{}:long:{}", self.pair_id, self.long_venue.as_str())
            } else {
                self.long_leg_id.clone()
            }
        } else if self.short_leg_id.is_empty() {
            format!("{}:short:{}", self.pair_id, self.short_venue.as_str())
        } else {
            self.short_leg_id.clone()
        }
    }

    #[inline]
    pub const fn is_confirmed_flat(&self) -> bool {
        self.long_qty.is_zero() && self.short_qty.is_zero()
    }

    #[inline]
    pub const fn long_entry_px(&self) -> Option<Price> {
        self.long_notional.div_qty_to_price(self.long_qty)
    }

    #[inline]
    pub const fn short_entry_px(&self) -> Option<Price> {
        self.short_notional.div_qty_to_price(self.short_qty)
    }

    /// Net imbalance `|long_qty - short_qty|`.
    #[inline]
    pub const fn imbalance_qty(&self) -> Qty {
        if self.long_qty.raw() >= self.short_qty.raw() {
            self.long_qty.saturating_sub(self.short_qty)
        } else {
            self.short_qty.saturating_sub(self.long_qty)
        }
    }

    /// Apply a confirmed fill increment to the matching leg.
    pub fn apply_leg_fill(&mut self, venue: Venue, side: Side, delta_qty: Qty, fill_px: Price) {
        if delta_qty.is_zero() {
            return;
        }
        let delta_notional = fill_px.mul_qty(delta_qty);
        if venue == self.long_venue {
            match side {
                Side::Buy => {
                    self.long_qty = self.long_qty.saturating_add(delta_qty);
                    self.long_notional += delta_notional;
                }
                Side::Sell => {
                    // Reducing long leg proportionally reduces remaining cost basis.
                    let reduce = delta_qty.min(self.long_qty);
                    let prev_qty = self.long_qty;
                    self.long_qty = self.long_qty.saturating_sub(reduce);
                    if self.long_qty.is_zero() {
                        self.long_notional = Usd::ZERO;
                    } else if prev_qty.is_positive() {
                        let remaining_notional = self
                            .long_notional
                            .raw()
                            .saturating_mul(self.long_qty.raw() as i128)
                            / (prev_qty.raw() as i128);
                        self.long_notional = Usd::from_raw(remaining_notional);
                    }
                }
            }
        } else if venue == self.short_venue {
            match side {
                Side::Sell => {
                    self.short_qty = self.short_qty.saturating_add(delta_qty);
                    self.short_notional += delta_notional;
                }
                Side::Buy => {
                    let reduce = delta_qty.min(self.short_qty);
                    let prev_qty = self.short_qty;
                    self.short_qty = self.short_qty.saturating_sub(reduce);
                    if self.short_qty.is_zero() {
                        self.short_notional = Usd::ZERO;
                    } else if prev_qty.is_positive() {
                        let remaining_notional = self
                            .short_notional
                            .raw()
                            .saturating_mul(self.short_qty.raw() as i128)
                            / (prev_qty.raw() as i128);
                        self.short_notional = Usd::from_raw(remaining_notional);
                    }
                }
            }
        }
    }

    /// Recompute exact pending hedge shortfall for an active opening/hedging pair.
    pub fn recompute_pending_hedge(&mut self) {
        if self.close_intent_active || self.reduction_only {
            // In closing mode, we never open a new hedge leg — we only reduce existing legs.
            self.pending_hedge_qty = Qty::ZERO;
            self.pending_hedge_venue = None;
            self.pending_hedge_side = None;
            return;
        }
        if self.long_qty > self.short_qty {
            self.pending_hedge_qty = self.long_qty.saturating_sub(self.short_qty);
            self.pending_hedge_venue = Some(self.short_venue);
            self.pending_hedge_side = Some(Side::Sell);
        } else if self.short_qty > self.long_qty {
            self.pending_hedge_qty = self.short_qty.saturating_sub(self.long_qty);
            self.pending_hedge_venue = Some(self.long_venue);
            self.pending_hedge_side = Some(Side::Buy);
        } else {
            self.pending_hedge_qty = Qty::ZERO;
            self.pending_hedge_venue = None;
            self.pending_hedge_side = None;
        }
    }
}

/// Strongly-typed reconcile lock keys so resolving one order NEVER clears an unrelated discrepancy.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ReconcileLockKey {
    ReceiptlessOrder {
        venue: Venue,
        client_order_id: String,
    },
    UnknownOrder {
        venue: Venue,
        client_order_id: String,
    },
    OrderAnomaly {
        venue: Venue,
        client_order_id: String,
    },
    /// Non-blocking fee conflict lock: blocks new strategy opens, does NOT block hedging of confirmed fills.
    OrderFeeConflict {
        venue: Venue,
        client_order_id: String,
    },
    AccountPositionMismatch {
        venue: Venue,
        symbol: String,
    },
    UntrackedOpenOrder {
        venue: Venue,
        exchange_order_id: String,
    },
    SnapshotFailed {
        venue: Venue,
    },
    DbWriteFailure {
        context: String,
    },
    OrphanOrder {
        venue: Venue,
        client_order_id: String,
    },
    AccountPositionMismatchScoped {
        account: AccountKey,
        symbol: String,
    },
    AccountBalanceMismatch {
        account: AccountKey,
        currency: String,
    },
    AccountUntrackedOrderScoped {
        account: AccountKey,
        exchange_order_id: String,
    },
    AccountCashflowMismatch {
        account: AccountKey,
        detail_id: String,
    },
    AccountSnapshotFailedScoped {
        account: AccountKey,
    },
}

impl ReconcileLockKey {
    pub fn as_storage_key(&self) -> String {
        match self {
            ReconcileLockKey::ReceiptlessOrder {
                venue,
                client_order_id,
            } => format!("receiptless:{venue}:{client_order_id}"),
            ReconcileLockKey::UnknownOrder {
                venue,
                client_order_id,
            } => format!("unknown:{venue}:{client_order_id}"),
            ReconcileLockKey::OrderAnomaly {
                venue,
                client_order_id,
            } => format!("anomaly:{venue}:{client_order_id}"),
            ReconcileLockKey::OrderFeeConflict {
                venue,
                client_order_id,
            } => format!("fee_conflict:{venue}:{client_order_id}"),
            ReconcileLockKey::AccountPositionMismatch { venue, symbol } => {
                format!("pos_mismatch:{venue}:{symbol}")
            }
            ReconcileLockKey::UntrackedOpenOrder {
                venue,
                exchange_order_id,
            } => format!("untracked_order:{venue}:{exchange_order_id}"),
            ReconcileLockKey::SnapshotFailed { venue } => format!("snapshot_failed:{venue}"),
            ReconcileLockKey::DbWriteFailure { context } => format!("db_write_failure:{context}"),
            ReconcileLockKey::OrphanOrder {
                venue,
                client_order_id,
            } => format!("orphan_order:{venue}:{client_order_id}"),
            ReconcileLockKey::AccountPositionMismatchScoped { account, symbol } => format!(
                "acct_pos_mismatch|{}|{}|{}|{symbol}",
                account.environment, account.venue, account.account_id
            ),
            ReconcileLockKey::AccountBalanceMismatch { account, currency } => format!(
                "acct_balance_mismatch|{}|{}|{}|{currency}",
                account.environment, account.venue, account.account_id
            ),
            ReconcileLockKey::AccountUntrackedOrderScoped {
                account,
                exchange_order_id,
            } => format!(
                "acct_untracked_order|{}|{}|{}|{exchange_order_id}",
                account.environment, account.venue, account.account_id
            ),
            ReconcileLockKey::AccountCashflowMismatch { account, detail_id } => format!(
                "acct_cashflow_mismatch|{}|{}|{}|{detail_id}",
                account.environment, account.venue, account.account_id
            ),
            ReconcileLockKey::AccountSnapshotFailedScoped { account } => format!(
                "acct_snapshot_failed|{}|{}|{}",
                account.environment, account.venue, account.account_id
            ),
        }
    }

    pub fn parse_account_scoped_key(key: &str) -> Option<AccountKey> {
        let mut parts = key.split('|');
        let kind = parts.next()?;
        if !matches!(
            kind,
            "acct_pos_mismatch"
                | "acct_balance_mismatch"
                | "acct_untracked_order"
                | "acct_cashflow_mismatch"
                | "acct_snapshot_failed"
        ) {
            return None;
        }
        let env = parts.next()?;
        let v_str = parts.next()?;
        let acct_id = parts.next()?;
        let venue = Venue::from_str_opt(v_str)?;
        Some(AccountKey::normalized(env, venue, acct_id))
    }
}

/// Outcome returned when `SingleWriterOms` applies an order report.
#[derive(Debug, Clone)]
pub struct OmsReportResult {
    pub execution: Option<FillRecord>,
    /// When exact individual trade observations reconcile a VWAP-estimated order cost basis,
    /// carries `(account_key, client_order_id, replacement_fills)` to atomically update Ledger FIFO!
    pub replaced_executions: Option<(AccountKey, String, Vec<FillRecord>)>,
    pub client_order_id: String,
    pub pair_id: String,
    pub venue: Venue,
    pub symbol: String,
    pub side: Side,
    pub exchange_order_id: Option<String>,
    pub role: OrderRole,
    pub fee_status: crate::model::FeeStatus,
    pub cum_filled_qty: Qty,
    pub outcome: OrderApplyOutcome,
    /// Newly added pending hedge quantity (if this was a live non-exit entry fill).
    pub pending_hedge_qty: Qty,
    /// True if this fill arrived late on an order superseded by a close/exit epoch -> MUST ONLY reduce risk!
    pub late_exit_fill: bool,
}

/// Structured result of resolving a venue order identifier (`client_order_id`, Lighter numeric
/// `client_order_index`, and/or `exchange_order_id`) against tracked OMS orders.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrderIdentityResolution {
    Resolved(String),
    NotFound,
    Ambiguous {
        reason: String,
        candidates: Vec<String>,
    },
}

/// Single-writer Order Management System.
pub struct SingleWriterOms {
    storage: Storage,
    positions: FxHashMap<String, PairPosition>,
    orders: FxHashMap<String, TrackedOrder>,
    /// O(1) active order set avoiding O(total_historical_orders) scans on hot ticks.
    active_order_ids: FxHashSet<String>,
    /// O(1) set of terminal filled orders still awaiting complete fee confirmation.
    incomplete_fee_order_ids: FxHashSet<String>,
    /// Secondary index: `(account_key, exchange_order_id) -> Vec<client_order_id>` detecting collisions!
    oid_index: FxHashMap<(AccountKey, String), Vec<String>>,
    /// Secondary index for Lighter numeric `client_order_index -> Vec<client_order_id>` detecting collisions!
    lighter_cidx_index: FxHashMap<(AccountKey, String), Vec<String>>,
    trade_index: FxHashMap<AccountKey, FxHashMap<String, String>>,
    /// Deduplication set of committed funding settlement IDs per account (prevents double-credit on position).
    funding_ids: FxHashMap<AccountKey, FxHashSet<String>>,
    persistent_intents: FxHashMap<String, PersistedIntent>,
    reconcile_locks: FxHashMap<String, String>,
    seq_counter: u64,
}

impl SingleWriterOms {
    /// Open or recover a `SingleWriterOms` deterministically from SQLite WAL storage.
    pub fn recover(storage: Storage, now_ms: i64) -> Result<Self, CoreError> {
        let loaded = storage.load_all()?;
        let mut positions = FxHashMap::default();
        for mut pos in loaded.positions {
            if pos.economic_id.is_empty() {
                pos.economic_id = pos.pair_id.clone();
                pos.strategy_pair = pos.pair_id.clone();
            }
            positions.insert(pos.pair_id.clone(), pos);
        }

        let mut orders = FxHashMap::default();
        let mut active_order_ids = FxHashSet::default();
        let mut incomplete_fee_order_ids = FxHashSet::default();
        let mut oid_index: FxHashMap<(AccountKey, String), Vec<String>> = FxHashMap::default();
        let mut lighter_cidx_index: FxHashMap<(AccountKey, String), Vec<String>> =
            FxHashMap::default();
        let mut trade_index: FxHashMap<AccountKey, FxHashMap<String, String>> =
            FxHashMap::default();
        let mut funding_ids: FxHashMap<AccountKey, FxHashSet<String>> = FxHashMap::default();
        for fs in &loaded.funding_settlements {
            funding_ids
                .entry(fs.account_key())
                .or_default()
                .insert(fs.settlement_id.clone());
        }
        for ord in loaded.orders {
            let ord_acct = ord.account_key();
            for t in &ord.trade_observations {
                let t_acct = if t.account_id.trim().is_empty() || t.account_id == DEFAULT_ACCOUNT_ID
                {
                    ord_acct.clone()
                } else {
                    t.account_key()
                };
                if trade_index
                    .entry(t_acct)
                    .or_default()
                    .insert(t.fill_id.clone(), ord.client_order_id.clone())
                    .is_some()
                {
                    return Err(CoreError::InvariantViolation(
                        "duplicate trade identity on recovery".into(),
                    ));
                }
            }
            if let Some(ref oid) = ord.exchange_order_id {
                if !oid.trim().is_empty() {
                    let list = oid_index.entry((ord_acct.clone(), oid.clone())).or_default();
                    if !list.contains(&ord.client_order_id) {
                        list.push(ord.client_order_id.clone());
                    }
                }
            }
            if ord.venue == Venue::Lighter {
                for cidx in Self::lighter_client_order_indices(&ord) {
                    let list = lighter_cidx_index
                        .entry((ord_acct.clone(), cidx))
                        .or_default();
                    if !list.contains(&ord.client_order_id) {
                        list.push(ord.client_order_id.clone());
                    }
                }
            }
            if ord.status.is_active() {
                active_order_ids.insert(ord.client_order_id.clone());
            } else if ord.cum_filled_qty.is_positive() && !ord.fee_complete {
                incomplete_fee_order_ids.insert(ord.client_order_id.clone());
            }
            orders.insert(ord.client_order_id.clone(), ord);
        }

        let mut persistent_intents = FxHashMap::default();
        for pi in loaded.intents {
            persistent_intents.insert(pi.intent_id.clone(), pi);
        }

        let mut reconcile_locks = FxHashMap::default();
        for (k, v) in loaded.reconcile_locks {
            reconcile_locks.insert(k, v);
        }

        let seq_counter = orders.len() as u64 + 1;
        let mut oms = Self {
            storage,
            positions,
            orders,
            active_order_ids,
            incomplete_fee_order_ids,
            oid_index,
            lighter_cidx_index,
            trade_index,
            funding_ids,
            persistent_intents,
            reconcile_locks,
            seq_counter,
        };

        oms.enforce_recovery_invariants(now_ms)?;
        Ok(oms)
    }

    /// Enforce deterministic post-crash recovery invariants:
    /// 1. Pending close/reduce intents keep `close_intent_active = true` and NEVER re-open.
    /// 2. Any receiptless / `PendingSubmit` / `Submitted` / `Unknown` active order locks reconcile.
    /// 3. Orphan active orders whose position was saved `Flat` re-attach as `ReconcileRequired`.
    /// 4. Pending hedge deltas are recomputed accurately; in-flight hedges prevent double-hedging.
    fn enforce_recovery_invariants(&mut self, now_ms: i64) -> Result<(), CoreError> {
        let mut modified_positions: Vec<String> = Vec::new();
        let mut new_locks: Vec<(String, String)> = Vec::new();

        // 1. Re-apply any persisted pair-level ClosePair/ReduceLeg intents to positions
        //    (per-order pre-submit audit intents carry `client_order_id.is_some()` and do not
        //    escalate pair-level `close_urgent_ioc`).
        for pi in self.persistent_intents.values() {
            if pi.client_order_id.is_some() {
                continue;
            }
            match &pi.intent {
                StrategyIntent::ClosePair {
                    pair_id,
                    urgent_ioc,
                    reason,
                } => {
                    if let Some(pos) = self.positions.get_mut(pair_id) {
                        pos.close_intent_active = true;
                        pos.close_urgent_ioc |= *urgent_ioc;
                        if pos.close_reason.is_none() {
                            pos.close_reason = Some(reason.clone());
                        }
                        if !pos.is_confirmed_flat() && pos.state != PairState::ReconcileRequired {
                            pos.state = PairState::Closing;
                        }
                        pos.recompute_pending_hedge();
                        pos.updated_ms = now_ms;
                        modified_positions.push(pair_id.clone());
                    }
                }
                StrategyIntent::ReduceLeg {
                    pair_id,
                    urgent_ioc,
                    reason,
                    ..
                } => {
                    if let Some(pos) = self.positions.get_mut(pair_id) {
                        pos.close_intent_active = true;
                        pos.close_urgent_ioc |= *urgent_ioc;
                        if pos.close_reason.is_none() {
                            pos.close_reason = Some(reason.clone());
                        }
                        if !pos.is_confirmed_flat() && pos.state != PairState::ReconcileRequired {
                            pos.state = PairState::Closing;
                        }
                        pos.recompute_pending_hedge();
                        pos.updated_ms = now_ms;
                        modified_positions.push(pair_id.clone());
                    }
                }
                _ => {}
            }
        }

        // 2. Inspect all active orders for uncertain/receiptless/orphan state.
        let active_order_ids: Vec<String> = self
            .orders
            .values()
            .filter(|o| o.status.is_active())
            .map(|o| o.client_order_id.clone())
            .collect();

        for cid in active_order_ids {
            let ord = self.orders[&cid].clone();
            if ord.is_receiptless() || ord.status.is_uncertain() {
                let lock = if ord.is_receiptless() {
                    ReconcileLockKey::ReceiptlessOrder {
                        venue: ord.venue,
                        client_order_id: ord.client_order_id.clone(),
                    }
                } else {
                    ReconcileLockKey::UnknownOrder {
                        venue: ord.venue,
                        client_order_id: ord.client_order_id.clone(),
                    }
                };
                new_locks.push((
                    lock.as_storage_key(),
                    format!(
                        "recovered uncertain order {} status={:?} oid={:?}",
                        ord.client_order_id, ord.status, ord.exchange_order_id
                    ),
                ));
            }

            match self.positions.get_mut(&ord.pair_id) {
                Some(pos) => {
                    if pos.state == PairState::Flat {
                        // Orphan active order on a Flat position!
                        pos.state = PairState::ReconcileRequired;
                        pos.updated_ms = now_ms;
                        modified_positions.push(pos.pair_id.clone());
                        let lock = ReconcileLockKey::OrphanOrder {
                            venue: ord.venue,
                            client_order_id: ord.client_order_id.clone(),
                        };
                        new_locks.push((
                            lock.as_storage_key(),
                            format!(
                                "orphan active order {} on flat position {}",
                                ord.client_order_id, ord.pair_id
                            ),
                        ));
                    } else if ord.status.is_uncertain() || ord.is_receiptless() {
                        pos.state = PairState::ReconcileRequired;
                        pos.updated_ms = now_ms;
                        modified_positions.push(pos.pair_id.clone());
                    }
                }
                None => {
                    // Active order with no position row at all: synthesize ReconcileRequired position!
                    let mut synth = PairPosition::new(
                        ord.pair_id.clone(),
                        ord.symbol.clone(),
                        AssetCategory::Unknown,
                        ord.venue,
                        ord.venue,
                        ord.price.mul_qty(ord.qty),
                        Bps::ZERO,
                        now_ms,
                    );
                    synth.state = PairState::ReconcileRequired;
                    if ord.role.requires_reduce_only() {
                        synth.close_intent_active = true;
                    }
                    self.positions.insert(synth.pair_id.clone(), synth);
                    modified_positions.push(ord.pair_id.clone());
                    let lock = ReconcileLockKey::OrphanOrder {
                        venue: ord.venue,
                        client_order_id: ord.client_order_id.clone(),
                    };
                    new_locks.push((
                        lock.as_storage_key(),
                        format!(
                            "orphan active order {} missing position {}",
                            ord.client_order_id, ord.pair_id
                        ),
                    ));
                }
            }
        }

        // 3. Recompute pending hedge shortfall on all non-flat positions, and clear any stale
        //    `close_intent_active` on confirmed-flat pairs that have zero active orders.
        let mut stale_close_intents_to_delete: Vec<String> = Vec::new();
        for pos in self.positions.values_mut() {
            if !pos.is_confirmed_flat() {
                pos.recompute_pending_hedge();
                if pos.pending_hedge_qty.is_positive() && pos.unhedged_since_ms.is_none() {
                    pos.unhedged_since_ms = Some(now_ms);
                }
                if pos.close_intent_active && pos.state != PairState::ReconcileRequired {
                    pos.state = PairState::Closing;
                }
                modified_positions.push(pos.pair_id.clone());
            } else if pos.close_intent_active && pos.state != PairState::ReconcileRequired {
                let has_active = self.active_order_ids.iter().any(|cid| {
                    self.orders
                        .get(cid)
                        .is_some_and(|o| o.pair_id == pos.pair_id && o.status.is_active())
                });
                if !has_active {
                    pos.close_intent_active = false;
                    pos.state = PairState::Flat;
                    stale_close_intents_to_delete.push(format!("close:{}", pos.pair_id));
                    modified_positions.push(pos.pair_id.clone());
                }
            }
        }

        modified_positions.sort();
        modified_positions.dedup();

        if !modified_positions.is_empty()
            || !new_locks.is_empty()
            || !stale_close_intents_to_delete.is_empty()
        {
            for (k, v) in &new_locks {
                self.reconcile_locks.insert(k.clone(), v.clone());
            }
            for ik in &stale_close_intents_to_delete {
                self.persistent_intents.remove(ik);
            }
            let mut batch = AtomicWriteBatch::default();
            for pid in &modified_positions {
                if let Some(p) = self.positions.get(pid) {
                    batch.positions.push(p);
                }
            }
            for (k, v) in &new_locks {
                batch.upsert_locks.push((k.as_str(), v.as_str(), now_ms));
            }
            for ik in &stale_close_intents_to_delete {
                batch.delete_intent_ids.push(ik.as_str());
            }
            self.storage.commit_batch(&batch)?;
        }

        Ok(())
    }

    #[inline]
    pub fn storage(&self) -> &Storage {
        &self.storage
    }

    #[inline]
    pub fn storage_mut(&mut self) -> &mut Storage {
        &mut self.storage
    }

    #[inline]
    pub fn next_client_order_id(&mut self, prefix: &str, now_ms: i64) -> String {
        self.seq_counter += 1;
        format!("{prefix}-{now_ms}-{}", self.seq_counter)
    }

    #[inline]
    pub fn positions(&self) -> &FxHashMap<String, PairPosition> {
        &self.positions
    }

    #[inline]
    pub fn position(&self, pair_id: &str) -> Option<&PairPosition> {
        self.positions.get(pair_id)
    }

    #[inline]
    pub fn orders(&self) -> &FxHashMap<String, TrackedOrder> {
        &self.orders
    }

    #[inline]
    pub(crate) fn trade_owner_for_account(&self, acct: &AccountKey, id: &str) -> Option<&String> {
        self.trade_index.get(acct).and_then(|m| m.get(id))
    }

    #[inline]
    pub(crate) fn trade_owner(&self, venue: Venue, id: &str) -> Option<&String> {
        let def = AccountKey::legacy_default(venue);
        if let Some(cid) = self.trade_owner_for_account(&def, id) {
            return Some(cid);
        }
        let mut iter = self
            .trade_index
            .iter()
            .filter(|(k, _)| k.venue == venue)
            .filter_map(|(_, m)| m.get(id));
        let first = iter.next()?;
        if iter.next().is_some() {
            return None;
        }
        Some(first)
    }

    pub fn order(&self, client_order_id: &str) -> Option<&TrackedOrder> {
        self.orders.get(client_order_id)
    }

    /// Extract all deterministic Lighter numeric `client_order_index` keys associated with an order
    /// (both from `cid:<index>[:<tx_hash>]` and from `derive_lighter_client_order_index(cid)`).
    pub(crate) fn lighter_client_order_indices(ord: &TrackedOrder) -> Vec<String> {
        if ord.venue != Venue::Lighter {
            return Vec::new();
        }
        let mut out = Vec::with_capacity(2);
        let derived =
            crate::venue_write::derive_lighter_client_order_index(&ord.client_order_id).to_string();
        out.push(derived);
        if let Some(cidx) = ord
            .exchange_order_id
            .as_deref()
            .and_then(|e| e.strip_prefix("cid:"))
            .and_then(|rest| rest.split(':').next())
            .map(str::trim)
            .filter(|s| !s.is_empty() && s.chars().all(|c| c.is_ascii_digit()))
        {
            if !out.iter().any(|x| x == cidx) {
                out.push(cidx.to_string());
            }
        }
        out
    }

    /// True if `raw_cid` matches the Lighter numeric `client_order_index` of `ord`.
    pub fn matches_lighter_client_order_index(&self, ord: &TrackedOrder, raw_cid: &str) -> bool {
        let trimmed = raw_cid.trim();
        if ord.venue != Venue::Lighter || trimmed.is_empty() {
            return false;
        }
        Self::lighter_client_order_indices(ord)
            .iter()
            .any(|idx| idx == trimmed)
    }

    fn index_order_identifiers(&mut self, ord: &TrackedOrder) {
        let acct = ord.account_key();
        if let Some(ref oid) = ord.exchange_order_id {
            if !oid.trim().is_empty() {
                let list = self
                    .oid_index
                    .entry((acct.clone(), oid.clone()))
                    .or_default();
                if !list.contains(&ord.client_order_id) {
                    list.push(ord.client_order_id.clone());
                }
            }
        }
        if ord.venue == Venue::Lighter {
            for cidx in Self::lighter_client_order_indices(ord) {
                let list = self
                    .lighter_cidx_index
                    .entry((acct.clone(), cidx))
                    .or_default();
                if !list.contains(&ord.client_order_id) {
                    list.push(ord.client_order_id.clone());
                }
            }
        }
    }

    fn oid_candidates(&self, venue: Venue, account: Option<&AccountKey>, oid: &str) -> Vec<String> {
        if let Some(acct) = account {
            if !acct.is_legacy_default() {
                return self
                    .oid_index
                    .get(&(acct.clone(), oid.to_string()))
                    .cloned()
                    .unwrap_or_default();
            }
            return self
                .oid_index
                .get(&(acct.clone(), oid.to_string()))
                .cloned()
                .unwrap_or_default();
        }
        let mut out = Vec::new();
        for ((k, k_oid), list) in &self.oid_index {
            if k.venue == venue && k_oid == oid {
                for c in list {
                    if !out.contains(c) {
                        out.push(c.clone());
                    }
                }
            }
        }
        out
    }

    fn lighter_cidx_candidates(
        &self,
        account: Option<&AccountKey>,
        cidx: &str,
    ) -> Vec<String> {
        if let Some(acct) = account {
            return self
                .lighter_cidx_index
                .get(&(acct.clone(), cidx.to_string()))
                .cloned()
                .unwrap_or_default();
        }
        let mut out = Vec::new();
        for ((_, k_cidx), list) in &self.lighter_cidx_index {
            if k_cidx == cidx {
                for c in list {
                    if !out.contains(c) {
                        out.push(c.clone());
                    }
                }
            }
        }
        out
    }

    /// Strictly resolve order identity across canonical `client_order_id`, `exchange_order_id`,
    /// and Lighter numeric `client_order_index`, detecting collisions and cross-identifier conflicts.
    pub fn resolve_order_identity(
        &self,
        venue: Venue,
        symbol: Option<&str>,
        side: Option<Side>,
        client_order_id: Option<&str>,
        exchange_order_id: Option<&str>,
    ) -> OrderIdentityResolution {
        self.resolve_order_identity_scoped(
            venue,
            None,
            symbol,
            side,
            client_order_id,
            exchange_order_id,
        )
    }

    pub fn resolve_order_identity_scoped(
        &self,
        venue: Venue,
        account: Option<&AccountKey>,
        symbol: Option<&str>,
        side: Option<Side>,
        client_order_id: Option<&str>,
        exchange_order_id: Option<&str>,
    ) -> OrderIdentityResolution {
        let cid_trim = client_order_id.map(str::trim).filter(|s| !s.is_empty());
        let oid_trim = exchange_order_id.map(str::trim).filter(|s| !s.is_empty());

        let direct_cid = cid_trim.and_then(|c| {
            self.orders
                .get(c)
                .filter(|o| {
                    o.venue == venue
                        && account.is_none_or(|a| {
                            let oa = o.account_key();
                            if !a.is_legacy_default() {
                                oa == *a
                            } else {
                                oa == *a || oa.is_legacy_default()
                            }
                        })
                })
                .map(|_| c.to_string())
        });

        let oid_list = oid_trim
            .map(|oid| self.oid_candidates(venue, account, oid))
            .unwrap_or_default();
        let oid_resolved: Option<String> = match oid_list.len() {
            0 => None,
            1 => Some(oid_list[0].clone()),
            _ => {
                return OrderIdentityResolution::Ambiguous {
                    reason: format!(
                        "exchange_order_id_collision:venue={venue}:oid={}:candidates={:?}",
                        oid_trim.unwrap_or(""),
                        oid_list
                    ),
                    candidates: oid_list,
                };
            }
        };

        if let (Some(ref d), Some(ref o)) = (&direct_cid, &oid_resolved) {
            if d != o {
                return OrderIdentityResolution::Ambiguous {
                    reason: format!(
                        "cid_oid_conflict:venue={venue}:cid={d}:oid_owner={o}:oid={}",
                        oid_trim.unwrap_or("")
                    ),
                    candidates: vec![d.clone(), o.clone()],
                };
            }
        }

        let lighter_cidx_resolved: Option<String> = if venue == Venue::Lighter && direct_cid.is_none()
        {
            if let Some(cidx) = cid_trim.filter(|s| s.chars().all(|c| c.is_ascii_digit())) {
                let list = self.lighter_cidx_candidates(account, cidx);
                match list.len() {
                    0 => None,
                    1 => Some(list[0].clone()),
                    _ => {
                        if let Some(ref oid_owner) = oid_resolved {
                            if list.contains(oid_owner) {
                                Some(oid_owner.clone())
                            } else {
                                return OrderIdentityResolution::Ambiguous {
                                    reason: format!(
                                        "lighter_cidx_oid_conflict:cidx={cidx}:oid_owner={oid_owner}:cidx_candidates={list:?}"
                                    ),
                                    candidates: list,
                                };
                            }
                        } else {
                            return OrderIdentityResolution::Ambiguous {
                                reason: format!(
                                    "lighter_client_order_index_collision:cidx={cidx}:candidates={list:?}"
                                ),
                                candidates: list,
                            };
                        }
                    }
                }
            } else {
                None
            }
        } else {
            None
        };

        if let (Some(ref l), Some(ref o)) = (&lighter_cidx_resolved, &oid_resolved) {
            if l != o {
                return OrderIdentityResolution::Ambiguous {
                    reason: format!(
                        "lighter_cidx_oid_conflict:venue={venue}:cidx_owner={l}:oid_owner={o}"
                    ),
                    candidates: vec![l.clone(), o.clone()],
                };
            }
        }

        let resolved = direct_cid.or(oid_resolved).or(lighter_cidx_resolved);
        if let Some(ref cid) = resolved {
            if let Some(ord) = self.orders.get(cid) {
                if let Some(sym) = symbol {
                    if ord.symbol != sym {
                        return OrderIdentityResolution::Ambiguous {
                            reason: format!(
                                "order_symbol_conflict:cid={cid}:ord_sym={}:got_sym={sym}",
                                ord.symbol
                            ),
                            candidates: vec![cid.clone()],
                        };
                    }
                }
                if let Some(sd) = side {
                    if ord.side != sd {
                        return OrderIdentityResolution::Ambiguous {
                            reason: format!(
                                "order_side_conflict:cid={cid}:ord_side={:?}:got_side={sd:?}",
                                ord.side
                            ),
                            candidates: vec![cid.clone()],
                        };
                    }
                }
                if let (Some(oid), Some(ref ord_oid)) = (oid_trim, &ord.exchange_order_id) {
                    if !ord.is_receiptless() && !ord_oid.trim().is_empty() && ord_oid != oid {
                        return OrderIdentityResolution::Ambiguous {
                            reason: format!(
                                "order_oid_conflict:cid={cid}:ord_oid={ord_oid}:got_oid={oid}"
                            ),
                            candidates: vec![cid.clone()],
                        };
                    }
                }
            }
            OrderIdentityResolution::Resolved(cid.clone())
        } else {
            OrderIdentityResolution::NotFound
        }
    }

    /// Resolve order by `(venue, client_order_id)`, `(venue, exchange_order_id)`, or Lighter numeric
    /// `client_order_index` safely. Returns `None` on missing or ambiguous/colliding identifiers.
    pub fn resolve_client_order_id(
        &self,
        venue: Venue,
        client_order_id: &str,
        exchange_order_id: Option<&str>,
    ) -> Option<String> {
        match self.resolve_order_identity(
            venue,
            None,
            None,
            Some(client_order_id),
            exchange_order_id,
        ) {
            OrderIdentityResolution::Resolved(cid) => Some(cid),
            OrderIdentityResolution::NotFound | OrderIdentityResolution::Ambiguous { .. } => None,
        }
    }

    #[inline]
    fn upsert_order_in_memory(&mut self, ord: TrackedOrder) {
        let cid = ord.client_order_id.clone();
        if ord.status.is_active() {
            self.active_order_ids.insert(cid.clone());
            self.incomplete_fee_order_ids.remove(&cid);
        } else {
            self.active_order_ids.remove(&cid);
            if ord.cum_filled_qty.is_positive() && !ord.fee_complete {
                self.incomplete_fee_order_ids.insert(cid.clone());
            } else {
                self.incomplete_fee_order_ids.remove(&cid);
            }
        }
        self.orders.insert(cid, ord);
    }

    #[inline]
    pub fn active_order_ids(&self) -> &FxHashSet<String> {
        &self.active_order_ids
    }

    #[inline]
    pub fn has_incomplete_terminal_order_fees(&self) -> bool {
        !self.incomplete_fee_order_ids.is_empty()
    }

    pub fn active_orders(&self) -> Vec<&TrackedOrder> {
        self.active_order_ids
            .iter()
            .filter_map(|cid| self.orders.get(cid))
            .filter(|o| o.status.is_active())
            .collect()
    }

    pub fn active_orders_for_pair(&self, pair_id: &str) -> Vec<&TrackedOrder> {
        self.active_order_ids
            .iter()
            .filter_map(|cid| self.orders.get(cid))
            .filter(|o| o.pair_id == pair_id && o.status.is_active())
            .collect()
    }

    pub(crate) fn carry_hedge_dust(&mut self, id: &str, now: i64) -> Result<(), CoreError> {
        let mut p = self.positions[id].clone();
        let resting = self
            .active_orders_for_pair(id)
            .iter()
            .any(|o| o.role == OrderRole::EntryMaker);
        let state = if resting {
            PairState::MakerResting
        } else {
            PairState::PairedActive
        };
        if p.state == state && p.unhedged_since_ms.is_none() {
            return Ok(());
        }
        // Preserve actual quantities AND pending risk. The next execution recomputes
        // the cumulative gap and starts a new timer for an actionable hedge.
        p.state = state;
        p.unhedged_since_ms = None;
        if !resting {
            p.pending_hedge_limit_px = None;
        }
        p.updated_ms = now;
        let mut batch = AtomicWriteBatch::default();
        batch.positions.push(&p);
        self.storage.commit_batch(&batch)?;
        self.positions.insert(id.to_owned(), p);
        Ok(())
    }

    /// True if there is ANY active (including `PendingSubmit`/`Submitted`/`Unknown`) hedge order for this pair.
    /// Prevents double-hedging across ticks or restarts!
    pub fn has_inflight_hedge(&self, pair_id: &str) -> bool {
        self.active_order_ids.iter().any(|cid| {
            self.orders.get(cid).is_some_and(|o| {
                o.pair_id == pair_id && o.role == OrderRole::HedgeTaker && o.status.is_active()
            })
        })
    }

    /// True if there is any active hedge order for `pair_id` whose exchange fate is `Unknown`
    /// (e.g. timed-out place/query requiring query-first or restart reconciliation).
    pub fn has_unknown_inflight_hedge(&self, pair_id: &str) -> bool {
        self.active_order_ids.iter().any(|cid| {
            self.orders.get(cid).is_some_and(|o| {
                o.pair_id == pair_id
                    && o.role == OrderRole::HedgeTaker
                    && matches!(o.status, OrderStatus::Unknown | OrderStatus::PendingSubmit)
            })
        })
    }

    /// Total remaining unconfirmed quantity across ALL active `HedgeTaker` orders on
    /// `(pair_id, venue, side)`, including `PendingSubmit`, `Submitted`, `Resting`,
    /// `PartiallyFilled`, `PendingCancel`, and `Unknown`.
    pub fn inflight_hedge_qty(&self, pair_id: &str, venue: Venue, side: Side) -> Qty {
        let mut total = Qty::ZERO;
        for cid in &self.active_order_ids {
            if let Some(o) = self.orders.get(cid) {
                if o.pair_id == pair_id
                    && o.venue == venue
                    && o.side == side
                    && o.role == OrderRole::HedgeTaker
                    && o.status.is_active()
                {
                    total = total.saturating_add(o.remaining_qty());
                }
            }
        }
        total
    }

    /// Exact dual-leg hedge shortfall decomposition for `pair_id`:
    /// `net_uncovered_qty = (confirmed_leading_qty - confirmed_hedged_qty) - inflight_unconfirmed_hedge_qty`.
    ///
    /// Guarantees an unknown or in-flight hedge order (e.g. first 0.5 hedge in `Unknown` state
    /// while Maker cumulative fills grow from 0.5 -> 1.0) is NEVER double-covered.
    pub fn compute_net_hedge_shortfall(&self, pair_id: &str) -> Option<HedgeShortfallBreakdown> {
        let pos = self.positions.get(pair_id)?;
        let (hedge_venue, hedge_side, confirmed_leading_qty, confirmed_hedged_qty) =
            if pos.long_qty > pos.short_qty {
                (pos.short_venue, Side::Sell, pos.long_qty, pos.short_qty)
            } else if pos.short_qty > pos.long_qty {
                (pos.long_venue, Side::Buy, pos.short_qty, pos.long_qty)
            } else {
                return None;
            };
        let raw_gap = confirmed_leading_qty.saturating_sub(confirmed_hedged_qty);
        let inflight_unconfirmed_hedge_qty =
            self.inflight_hedge_qty(pair_id, hedge_venue, hedge_side);
        let has_unknown_inflight_hedge = self.has_unknown_inflight_hedge(pair_id);
        let net_uncovered_qty = raw_gap.saturating_sub(inflight_unconfirmed_hedge_qty);
        Some(HedgeShortfallBreakdown {
            hedge_venue,
            hedge_side,
            confirmed_leading_qty,
            confirmed_hedged_qty,
            inflight_unconfirmed_hedge_qty,
            has_unknown_inflight_hedge,
            net_uncovered_qty,
        })
    }

    /// Sum of remaining quantities of active reduce/close orders on `(pair_id, venue, side)`.
    pub fn inflight_reduce_qty(&self, pair_id: &str, venue: Venue, side: Side) -> Qty {
        let mut total = Qty::ZERO;
        for cid in &self.active_order_ids {
            if let Some(o) = self.orders.get(cid) {
                if o.pair_id == pair_id
                    && o.venue == venue
                    && o.side == side
                    && o.reduce_only
                    && o.status.is_active()
                {
                    total = total.saturating_add(o.remaining_qty());
                }
            }
        }
        total
    }

    /// Sum of remaining quantities of ALL active reduce/close orders on `(venue, symbol, side)`
    /// across ALL pairs, optionally excluding `exclude_cid` (e.g. the just-presubmitted order).
    pub fn inflight_reduce_qty_for_venue_symbol(
        &self,
        venue: Venue,
        symbol: &str,
        side: Side,
        exclude_cid: Option<&str>,
    ) -> Qty {
        let mut total = Qty::ZERO;
        for cid in &self.active_order_ids {
            if exclude_cid.is_some_and(|ex| ex == cid.as_str()) {
                continue;
            }
            if let Some(o) = self.orders.get(cid) {
                if o.venue == venue
                    && o.symbol == symbol
                    && o.side == side
                    && o.reduce_only
                    && o.status.is_active()
                {
                    total = total.saturating_add(o.remaining_qty());
                }
            }
        }
        total
    }

    #[inline]
    pub fn has_reconcile_locks(&self) -> bool {
        !self.reconcile_locks.is_empty()
    }

    /// True if any non-account-scoped (global or legacy venue-wide) reconcile lock is active.
    pub fn has_global_reconcile_locks(&self) -> bool {
        self.reconcile_locks
            .keys()
            .any(|k| ReconcileLockKey::parse_account_scoped_key(k).is_none())
    }

    /// True if any global reconcile lock OR any account-scoped lock targeting `acct` is active.
    /// Account-scoped discrepancies on a different account NEVER restrict `acct`!
    pub fn has_reconcile_locks_for_account(&self, acct: &AccountKey) -> bool {
        self.reconcile_locks.keys().any(|k| match ReconcileLockKey::parse_account_scoped_key(k) {
            Some(lock_acct) => lock_acct == *acct,
            None => true,
        })
    }

    fn is_nonblocking_bulk_flat_exit_lock(&self, key: &str, detail: &str, symbol: &str) -> bool {
        let Some(affected) = key.strip_prefix("pos_mismatch:bulk:") else {
            return false;
        };
        if affected == symbol || !detail.ends_with(", actual=0") {
            return false;
        }
        self.active_orders().iter().any(|o| {
            o.venue == Venue::Bulk
                && o.symbol == affected
                && o.reduce_only
                && o.order_type == crate::model::OrderType::Ioc
                && o.status == OrderStatus::Resting
                && o.cum_filled_qty.is_zero()
                && self.positions.get(&o.pair_id).is_some_and(|p| {
                    p.close_intent_active
                        && p.symbol == affected
                        && ((p.long_venue == Venue::Bulk
                            && p.long_qty == o.qty
                            && p.short_qty.is_zero())
                            || (p.short_venue == Venue::Bulk
                                && p.short_qty == o.qty
                                && p.long_qty.is_zero()))
                })
        })
    }

    // A zero venue balance with an unresolved reduce-only exit still consumes
    // the full ledger budget. Keep that symbol blocked. All other locks stay global.
    pub fn blocks_entry(&self, symbol: &str) -> bool {
        self.reconcile_locks
            .iter()
            .any(|(key, detail)| !self.is_nonblocking_bulk_flat_exit_lock(key, detail, symbol))
    }

    /// Account-isolated variant of `blocks_entry`: ignores account-scoped (`acct_*|...`) locks
    /// belonging to unrelated accounts while preserving Bulk flat-exit isolation for global locks.
    pub fn blocks_global_entry(&self, symbol: &str) -> bool {
        self.reconcile_locks.iter().any(|(key, detail)| {
            ReconcileLockKey::parse_account_scoped_key(key).is_none()
                && !self.is_nonblocking_bulk_flat_exit_lock(key, detail, symbol)
        })
    }

    /// True if any reconcile lock affects `venue` (or is a global `db_write_failure:` lock).
    pub fn has_reconcile_lock_for_venue(&self, venue: Venue) -> bool {
        let v_str = venue.as_str();
        self.reconcile_locks.keys().any(|k| {
            if let Some(lock_acct) = ReconcileLockKey::parse_account_scoped_key(k) {
                return lock_acct.venue == venue;
            }
            if k.starts_with("db_write_failure:") {
                return true;
            }
            if let Some(rest) = k.strip_prefix("snapshot_failed:") {
                return rest == v_str;
            }
            for prefix in [
                "pos_mismatch:",
                "untracked_order:",
                "receiptless:",
                "unknown:",
                "anomaly:",
                "orphan_order:",
                "zero_filled:",
                "status_qty_contradiction:",
                "identity:",
                "identity_conflict:",
                "invalid_fill:",
                "fee_conflict:pending:",
                "fee_conflict:disputed:",
                "fee_conflict:",
            ] {
                if let Some(rest) = k.strip_prefix(prefix) {
                    return rest.split(':').next() == Some(v_str);
                }
            }
            false
        })
    }

    /// True if ANY hard reconcile lock exists (everything except `fee_conflict:*`).
    /// Hard locks strictly block automated non-reduce hedging as well as new opens!
    #[inline]
    pub fn requires_protective_cancel(&self) -> bool {
        self.reconcile_locks.keys().any(|k| {
            ReconcileLockKey::parse_account_scoped_key(k).is_none()
                && !["receiptless:", "unknown:", "fee_conflict:"]
                    .iter()
                    .any(|prefix| k.starts_with(prefix))
        })
    }

    pub fn has_hard_reconcile_locks(&self) -> bool {
        self.reconcile_locks
            .keys()
            .any(|k| !k.starts_with("fee_conflict:"))
    }

    /// Scoped hard reconcile lock check for a specific `(venue, symbol)` pair so an unrelated
    /// venue's snapshot/position mismatch never leaves a filled leg on healthy venues naked.
    pub fn has_hard_reconcile_lock_for_venue_symbol(&self, venue: Venue, symbol: &str) -> bool {
        let v_str = venue.as_str();
        self.reconcile_locks.iter().any(|(k, detail)| {
            if k.starts_with("fee_conflict:") {
                return false;
            }
            if k.starts_with("db_write_failure:") {
                return true;
            }
            if let Some(rest) = k.strip_prefix("snapshot_failed:") {
                return rest == v_str;
            }
            if let Some(rest) = k.strip_prefix("pos_mismatch:") {
                return rest
                    .split_once(':')
                    .is_some_and(|(v, sym)| v == v_str && sym == symbol);
            }
            if let Some(rest) = k.strip_prefix("untracked_order:") {
                return rest.split_once(':').is_some_and(|(v, _)| v == v_str);
            }
            for prefix in [
                "receiptless:",
                "unknown:",
                "anomaly:",
                "orphan_order:",
                "zero_filled:",
                "status_qty_contradiction:",
                "identity:",
                "identity_conflict:",
            ] {
                if let Some(rest) = k.strip_prefix(prefix) {
                    if let Some((v, cid)) = rest.split_once(':') {
                        if v != v_str {
                            return false;
                        }
                        if let Some(ord) = self.orders.get(cid) {
                            return ord.symbol == symbol;
                        }
                        // For identity locks keyed by a mismatched incoming CID, check detail for expected_cid.
                        if let Some(exp_cid) = detail
                            .split("expected_cid=")
                            .nth(1)
                            .and_then(|s| s.split_whitespace().next())
                        {
                            if let Some(ord) = self.orders.get(exp_cid) {
                                return ord.symbol == symbol;
                            }
                        }
                        return true;
                    }
                }
            }
            // Unknown hard lock class -> fail closed
            true
        })
    }

    /// Scoped hard reconcile lock check for a specific `PairPosition` (checks both legs' venues & symbol).
    pub fn has_hard_reconcile_lock_for_pair(&self, pos: &PairPosition) -> bool {
        self.has_hard_reconcile_lock_for_venue_symbol(pos.long_venue, &pos.symbol)
            || self.has_hard_reconcile_lock_for_venue_symbol(pos.short_venue, &pos.symbol)
    }

    /// Audited operator resolution for any persisted reconcile lock (`identity:*`, `anomaly:*`,
    /// `fee_conflict:disputed:*`, etc.), atomically deleting the lock and restoring pair state
    /// if no remaining locks or uncertain orders affect it.
    pub fn resolve_reconcile_lock(
        &mut self,
        lock_key: &str,
        operator_reason: &str,
        now_ms: i64,
    ) -> Result<bool, CoreError> {
        if !self.reconcile_locks.contains_key(lock_key) {
            return Ok(false);
        }
        let detail = format!("lock={lock_key} reason={operator_reason}");
        let mut updated_positions: Vec<PairPosition> = Vec::new();
        {
            let mut batch = AtomicWriteBatch::default();
            batch.delete_locks.push(lock_key);
            batch
                .risk_events
                .push(("RECONCILE_LOCK_RESOLVED", detail.as_str(), now_ms));
            self.storage.commit_batch(&batch)?;
        }
        self.reconcile_locks.remove(lock_key);

        for pos in self.positions.values() {
            if pos.state != PairState::ReconcileRequired {
                continue;
            }
            let any_uncertain = self.active_order_ids.iter().any(|ocid| {
                self.orders.get(ocid).is_some_and(|o| {
                    o.pair_id == pos.pair_id
                        && o.status.is_active()
                        && (o.status.is_uncertain() || o.is_receiptless())
                })
            });
            if !any_uncertain && !self.has_hard_reconcile_lock_for_pair(pos) {
                let mut p = pos.clone();
                let any_active = self.active_order_ids.iter().any(|ocid| {
                    self.orders
                        .get(ocid)
                        .is_some_and(|o| o.pair_id == p.pair_id && o.status.is_active())
                });
                p.recompute_pending_hedge();
                p.state = if p.is_confirmed_flat() && !any_active {
                    p.close_intent_active = false;
                    PairState::Flat
                } else if p.close_intent_active {
                    PairState::Closing
                } else if p.pending_hedge_qty.is_positive() {
                    PairState::Hedging
                } else if p.long_qty.is_positive() && p.long_qty == p.short_qty {
                    PairState::PairedActive
                } else {
                    PairState::MakerResting
                };
                p.updated_ms = now_ms;
                updated_positions.push(p);
            }
        }
        if !updated_positions.is_empty() {
            let mut batch = AtomicWriteBatch::default();
            for p in &updated_positions {
                batch.positions.push(p);
            }
            self.storage.commit_batch(&batch)?;
            for p in updated_positions {
                self.positions.insert(p.pair_id.clone(), p);
            }
        }
        Ok(true)
    }

    #[inline]
    pub fn reconcile_locks(&self) -> &FxHashMap<String, String> {
        &self.reconcile_locks
    }

    #[inline]
    pub fn persistent_intents(&self) -> &FxHashMap<String, PersistedIntent> {
        &self.persistent_intents
    }

    /// Atomically create/update a pair position and persist an order BEFORE submitting to gateway.
    ///
    /// If DB commit fails, in-memory state is NOT mutated (zero divergence) and a `DbWriteFailure`
    /// reconcile lock is recorded in memory.
    pub fn register_presubmit_order(
        &mut self,
        position: Option<PairPosition>,
        order: TrackedOrder,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        self.register_presubmit_order_with_intent(position, order, None, now_ms)
    }

    /// Atomically create/update a pair position, persist the originating intent & ownership
    /// metadata, and persist the `PendingSubmit` order (with `client_order_id`) BEFORE gateway submit.
    pub fn register_presubmit_order_with_intent(
        &mut self,
        position: Option<PairPosition>,
        mut order: TrackedOrder,
        intent: Option<PersistedIntent>,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        order.normalize_ids()?;
        if self.orders.contains_key(&order.client_order_id)
            || (position.is_some()
                && self.positions.get(&order.pair_id).is_some_and(|p| {
                    p.state != PairState::Flat || p.close_intent_active || !p.is_confirmed_flat()
                }))
        {
            return Err(CoreError::InvariantViolation(
                "duplicate CID or active pair".into(),
            ));
        }
        if let Some(target_pos) = position
            .as_ref()
            .or_else(|| self.positions.get(&order.pair_id))
        {
            if order.symbol != target_pos.symbol {
                return Err(CoreError::InvariantViolation(format!(
                    "order {} symbol '{}' mismatches pair {} symbol '{}'",
                    order.client_order_id, order.symbol, target_pos.pair_id, target_pos.symbol
                )));
            }
            if order.venue != target_pos.long_venue && order.venue != target_pos.short_venue {
                return Err(CoreError::InvariantViolation(format!(
                    "order {} venue {} does not belong to pair {} ({}/{})",
                    order.client_order_id,
                    order.venue,
                    target_pos.pair_id,
                    target_pos.long_venue,
                    target_pos.short_venue
                )));
            }
            if order.reduce_only
                && !((order.venue == target_pos.long_venue && order.side == crate::model::Side::Sell)
                    || (order.venue == target_pos.short_venue
                        && order.side == crate::model::Side::Buy))
            {
                return Err(CoreError::InvariantViolation(format!(
                    "reduce_only order {} ({} {:?}) does not reduce pair {}",
                    order.client_order_id, order.venue, order.side, target_pos.pair_id
                )));
            }
        }
        // Invariant: NEVER open a non-reduce order on a pair with an active close intent!
        if !order.reduce_only {
            let existing_closing = position
                .as_ref()
                .map(|p| p.close_intent_active)
                .or_else(|| {
                    self.positions
                        .get(&order.pair_id)
                        .map(|p| p.close_intent_active)
                })
                .unwrap_or(false);
            if existing_closing {
                return Err(CoreError::InvariantViolation(format!(
                    "cannot submit non-reduce order {} on closing pair {}",
                    order.client_order_id, order.pair_id
                )));
            }
        }

        // Stamp current pair exit_epoch onto the order so future close intents isolate prior-epoch CIDs!
        let current_epoch = position
            .as_ref()
            .map(|p| p.exit_epoch)
            .or_else(|| self.positions.get(&order.pair_id).map(|p| p.exit_epoch))
            .unwrap_or(0);
        order.order_epoch = current_epoch;

        // Retire old CIDs together with their flat position. Reports for the old generation
        // can then drain only that generation, even when the symbol/venues are reused.
        let mut retired = None;
        let mut retired_orders = Vec::new();
        if let Some(prev) = position
            .as_ref()
            .and_then(|p| self.positions.get(&p.pair_id))
        {
            let mut archived = prev.clone();
            archived.pair_id = format!("retired:{}:{}", prev.exit_epoch, prev.pair_id);
            if self.positions.contains_key(&archived.pair_id) {
                return Err(CoreError::InvariantViolation("duplicate generation".into()));
            }
            for o in self.orders.values().filter(|o| o.pair_id == prev.pair_id) {
                if o.status.is_active() {
                    return Err(CoreError::InvariantViolation(
                        "old generation still active".into(),
                    ));
                }
                let mut old = o.clone();
                old.pair_id = archived.pair_id.clone();
                old.cancelled_for_exit = true;
                retired_orders.push(old);
            }
            retired = Some(archived);
        }
        // If re-opening an existing Flat pair_id, preserve its monotonic `exit_epoch`!
        let position = position.map(|mut p| {
            if let Some(prev) = self.positions.get(&p.pair_id) {
                p.exit_epoch = p.exit_epoch.max(prev.exit_epoch.saturating_add(1));
                p.economic_id = format!("generation:{}:{}", p.exit_epoch, p.pair_id);
                order.order_epoch = p.exit_epoch;
            }
            p
        });

        // If scaling into an existing balanced position that still carries a stale opening
        // `pending_hedge_limit_px` (e.g. recovered from older state), clear it atomically so the
        // new scale-in hedge is bounded by live book + EMS slippage cap instead of the old price.
        let mut scale_in_cleared_pos: Option<PairPosition> = None;
        if position.is_none()
            && !order.reduce_only
            && order.role == crate::model::OrderRole::EntryMaker
        {
            if let Some(existing) = self.positions.get(&order.pair_id) {
                if existing.pending_hedge_qty.is_zero()
                    && existing.pending_hedge_limit_px.is_some()
                {
                    let mut updated = existing.clone();
                    updated.pending_hedge_limit_px = None;
                    updated.updated_ms = now_ms;
                    scale_in_cleared_pos = Some(updated);
                }
            }
        }

        let mut batch = AtomicWriteBatch::default();
        if let Some(ref pos) = position {
            batch.positions.push(pos);
        } else if let Some(ref pos) = scale_in_cleared_pos {
            batch.positions.push(pos);
        }
        if let Some(ref pi) = intent {
            batch.upsert_intents.push(pi);
        }
        batch.orders.push(&order);
        batch.orders.extend(retired_orders.iter());
        batch.positions.extend(retired.iter());

        if let Err(e) = self.storage.commit_batch(&batch) {
            let lock = ReconcileLockKey::DbWriteFailure {
                context: format!("presubmit:{}", order.client_order_id),
            };
            self.reconcile_locks
                .insert(lock.as_storage_key(), format!("db commit failed: {e}"));
            return Err(e);
        }

        if let Some(p) = retired {
            self.positions.insert(p.pair_id.clone(), p);
        }
        for o in retired_orders {
            self.upsert_order_in_memory(o);
        }
        if let Some(pos) = position {
            self.positions.insert(pos.pair_id.clone(), pos);
        } else if let Some(pos) = scale_in_cleared_pos {
            self.positions.insert(pos.pair_id.clone(), pos);
        }
        if let Some(pi) = intent {
            self.persistent_intents.insert(pi.intent_id.clone(), pi);
        }
        self.index_order_identifiers(&order);
        self.upsert_order_in_memory(order);
        let _ = now_ms;
        Ok(())
    }

    /// Atomically persist a close/reduce intent on a pair BEFORE sending cancel/close orders.
    /// Guarantees that a crash after this call will NEVER re-open the pair.
    pub fn persist_close_intent(
        &mut self,
        pair_id: &str,
        urgent_ioc: bool,
        reason: String,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        let mut pos = self
            .positions
            .get(pair_id)
            .cloned()
            .ok_or_else(|| CoreError::NotFound(format!("pair {pair_id}")))?;

        let has_active_orders = self.active_order_ids.iter().any(|cid| {
            self.orders
                .get(cid)
                .is_some_and(|o| o.pair_id == pair_id && o.status.is_active())
        });
        if pos.is_confirmed_flat()
            && !has_active_orders
            && pos.state != PairState::ReconcileRequired
        {
            let intent_key = format!("close:{pair_id}");
            if pos.close_intent_active || self.persistent_intents.contains_key(&intent_key) {
                pos.close_intent_active = false;
                pos.state = PairState::Flat;
                pos.updated_ms = now_ms;
                let mut batch = AtomicWriteBatch::default();
                batch.positions.push(&pos);
                batch.delete_intent_ids.push(intent_key.as_str());
                if let Err(e) = self.storage.commit_batch(&batch) {
                    let lock = ReconcileLockKey::DbWriteFailure {
                        context: format!("close_intent_clear:{pair_id}"),
                    };
                    self.reconcile_locks
                        .insert(lock.as_storage_key(), format!("db commit failed: {e}"));
                    return Err(e);
                }
                self.positions.insert(pair_id.to_string(), pos);
                self.persistent_intents.remove(&intent_key);
            }
            return Ok(());
        }

        pos.close_intent_active = true;
        pos.close_urgent_ioc |= urgent_ioc;
        pos.close_reason = Some(reason.clone());
        pos.exit_epoch = pos.exit_epoch.saturating_add(1);
        pos.recompute_pending_hedge();
        if !pos.is_confirmed_flat() && pos.state != PairState::ReconcileRequired {
            pos.state = PairState::Closing;
        }
        pos.updated_ms = now_ms;

        // Stamp `cancelled_for_exit = true` on EVERY existing non-reduce order belonging to this pair!
        let mut exit_marked_orders: Vec<TrackedOrder> = Vec::new();
        for ord in self.orders.values() {
            if ord.pair_id == pair_id && !ord.reduce_only && !ord.cancelled_for_exit {
                let mut cloned = ord.clone();
                cloned.cancelled_for_exit = true;
                cloned.updated_ms = now_ms;
                exit_marked_orders.push(cloned);
            }
        }

        let pi = PersistedIntent {
            intent_id: format!("close:{pair_id}"),
            pair_id: pair_id.to_string(),
            strategy_instance_id: pos.strategy_instance_id.clone(),
            run_id: pos.run_id.clone(),
            leg_id: None,
            environment: pos
                .long_account
                .as_ref()
                .map(|a| a.environment.clone())
                .unwrap_or_else(|| DEFAULT_ACCOUNT_ENV.to_string()),
            venue: Some(pos.long_venue),
            account_id: pos
                .long_account
                .as_ref()
                .map(|a| a.account_id.clone())
                .unwrap_or_else(|| DEFAULT_ACCOUNT_ID.to_string()),
            client_order_id: None,
            intent: StrategyIntent::ClosePair {
                pair_id: pair_id.to_string(),
                urgent_ioc: pos.close_urgent_ioc,
                reason,
            },
            created_ms: now_ms,
        };

        let mut batch = AtomicWriteBatch::default();
        batch.positions.push(&pos);
        for o in &exit_marked_orders {
            batch.orders.push(o);
        }
        batch.upsert_intents.push(&pi);

        if let Err(e) = self.storage.commit_batch(&batch) {
            let lock = ReconcileLockKey::DbWriteFailure {
                context: format!("close_intent:{pair_id}"),
            };
            self.reconcile_locks
                .insert(lock.as_storage_key(), format!("db commit failed: {e}"));
            return Err(e);
        }

        self.positions.insert(pair_id.to_string(), pos);
        for o in exit_marked_orders {
            self.upsert_order_in_memory(o);
        }
        self.persistent_intents.insert(pi.intent_id.clone(), pi);
        Ok(())
    }

    /// Mark an order as `Unknown` (e.g., after RPC timeout/transport error) and lock reconcile atomically.
    pub fn mark_order_unknown(
        &mut self,
        client_order_id: &str,
        reason: &str,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        let mut ord = self
            .orders
            .get(client_order_id)
            .cloned()
            .ok_or_else(|| CoreError::NotFound(format!("order {client_order_id}")))?;

        if ord.status.is_terminal() {
            return Ok(());
        }
        ord.status = OrderStatus::Unknown;
        ord.updated_ms = now_ms;

        let mut pos = self.positions.get(&ord.pair_id).cloned();
        if let Some(ref mut p) = pos {
            p.state = PairState::ReconcileRequired;
            p.updated_ms = now_ms;
        }

        let lock_key = ReconcileLockKey::UnknownOrder {
            venue: ord.venue,
            client_order_id: ord.client_order_id.clone(),
        }
        .as_storage_key();
        let lock_reason = format!("order {} unknown: {reason}", ord.client_order_id);

        let mut batch = AtomicWriteBatch::default();
        batch.orders.push(&ord);
        if let Some(ref p) = pos {
            batch.positions.push(p);
        }
        batch
            .upsert_locks
            .push((lock_key.as_str(), lock_reason.as_str(), now_ms));
        batch
            .risk_events
            .push(("ORDER_UNKNOWN", lock_reason.as_str(), now_ms));

        self.storage.commit_batch(&batch)?;

        self.upsert_order_in_memory(ord);
        if let Some(p) = pos {
            self.positions.insert(p.pair_id.clone(), p);
        }
        self.reconcile_locks.insert(lock_key, lock_reason);
        Ok(())
    }

    /// Single-writer unified order report application (Place ACK, Cancel ACK, Poll, WS push).
    ///
    /// Atomically persists order update + leg fill + pending hedge delta + hedged progress + reconcile locks.
    pub fn apply_order_report(
        &mut self,
        report: &OrderReport,
        now_ms: i64,
    ) -> Result<Option<OmsReportResult>, CoreError> {
        self.apply_observation(report, now_ms, None)
    }

    pub(crate) fn apply_observation(
        &mut self,
        report: &OrderReport,
        now_ms: i64,
        observations: Option<(Vec<FillRecord>, String, bool)>,
    ) -> Result<Option<OmsReportResult>, CoreError> {
        let cid_non_canonical = !report.client_order_id.trim().is_empty()
            && !is_canonical_id(&report.client_order_id);
        let oid_non_canonical = report
            .exchange_order_id
            .as_deref()
            .is_some_and(|oid| !oid.trim().is_empty() && !is_canonical_id(oid));
        let direct_acct = self
            .orders
            .get(&report.client_order_id)
            .filter(|o| o.venue == report.venue)
            .map(TrackedOrder::account_key);
        let by_oid = report
            .exchange_order_id
            .as_ref()
            .map(|oid| self.oid_candidates(report.venue, direct_acct.as_ref(), oid))
            .filter(|list| !list.is_empty());
        let oid_collision = by_oid.as_ref().is_some_and(|list| list.len() > 1);
        let oid_owner_single = by_oid
            .as_ref()
            .filter(|list| list.len() == 1)
            .and_then(|list| list.first());
        if cid_non_canonical
            || oid_non_canonical
            || oid_collision
            || (!report.client_order_id.trim().is_empty()
                && oid_owner_single.is_some_and(|id| id != &report.client_order_id))
            || self
                .orders
                .get(&report.client_order_id)
                .is_some_and(|o| o.venue != report.venue)
        {
            let key = format!("identity:{}:{}", report.venue, report.client_order_id);
            let detail = match (oid_owner_single, report.exchange_order_id.as_deref()) {
                (Some(expected_cid), Some(oid)) => format!(
                    "contradictory order identity: expected_cid={expected_cid} oid={oid}"
                ),
                (Some(expected_cid), None) => {
                    format!("contradictory order identity: expected_cid={expected_cid}")
                }
                (None, Some(oid)) if oid_collision => {
                    format!("exchange_order_id collision: oid={oid} owners={by_oid:?}")
                }
                (None, Some(oid)) => format!("contradictory order identity: oid={oid}"),
                (None, None) => "contradictory order identity".into(),
            };
            let mut batch = AtomicWriteBatch::default();
            batch
                .upsert_locks
                .push((&key, detail.as_str(), now_ms));
            self.storage.commit_batch(&batch)?;
            self.reconcile_locks.insert(key, detail);
            return Ok(None);
        }
        let cid = if !report.client_order_id.trim().is_empty()
            && self
                .orders
                .get(&report.client_order_id)
                .is_some_and(|o| o.venue == report.venue)
        {
            report.client_order_id.clone()
        } else {
            match self.resolve_client_order_id(
                report.venue,
                &report.client_order_id,
                report.exchange_order_id.as_deref(),
            ) {
                Some(c) => c,
                None => return Ok(None),
            }
        };

        let mut ord = self.orders[&cid].clone();

        // P0-1 unified temporal & staleness defense across ALL non-trade report channels
        // (Place ACK, Cancel ACK, query_order, WS OrderUpdate):
        // Never allow stale, pre-creation, pre-cancel-attempt, or timestamp-regressing reports
        // to close a live order or clobber newer state!
        let mut effective_report = report.clone();
        if observations.is_none() {
            let same_second_coarse_verified = report.venue == Venue::Lighter
                && report.ts_precision == TimestampPrecision::Seconds
                && report.ts_ms > 0
                && report.ts_ms % 1_000 == 0
                && report.venue == ord.venue
                && is_canonical_id(&report.client_order_id)
                && report.client_order_id == ord.client_order_id
                && report.status != OrderStatus::Unknown
                && report
                    .exchange_order_id
                    .as_deref()
                    .is_some_and(|oid| is_canonical_id(oid) && !oid.starts_with("cid:"))
                && ord
                    .exchange_order_id
                    .as_deref()
                    .filter(|oid| !oid.trim().is_empty() && !oid.starts_with("cid:"))
                    .is_none_or(|ord_oid| report.exchange_order_id.as_deref() == Some(ord_oid));
            let created_predates = report.ts_ms < ord.created_ms
                && !(same_second_coarse_verified
                    && report.ts_ms.div_euclid(1_000) == ord.created_ms.div_euclid(1_000));
            let report_ts_regresses = ord.last_report_ts_ms > 0
                && report.ts_ms < ord.last_report_ts_ms
                && !(same_second_coarse_verified
                    && report.ts_ms.div_euclid(1_000) == ord.last_report_ts_ms.div_euclid(1_000)
                    && (ord.is_receiptless()
                        || report.cum_filled_qty > ord.cum_filled_qty
                        || (report.status.is_terminal() && !ord.status.is_terminal())));
            let stale_reason = if report.ts_ms <= 0 {
                Some(format!("invalid_report_ts:ts_ms={}", report.ts_ms))
            } else if created_predates {
                Some(format!(
                    "report_predates_order_creation:ts_ms={}:created_ms={}",
                    report.ts_ms, ord.created_ms
                ))
            } else if ord.last_cancel_attempt_ms > 0 && report.ts_ms < ord.last_cancel_attempt_ms {
                Some(format!(
                    "report_predates_cancel_attempt:ts_ms={}:last_cancel_attempt_ms={}",
                    report.ts_ms, ord.last_cancel_attempt_ms
                ))
            } else if report_ts_regresses {
                Some(format!(
                    "report_ts_regression:ts_ms={}:last_report_ts_ms={}",
                    report.ts_ms, ord.last_report_ts_ms
                ))
            } else {
                None
            };
            if let Some(reason) = stale_reason {
                if report.ts_ms > 0
                    && !created_predates
                    && report.cum_filled_qty > ord.cum_filled_qty
                {
                    // Monotonic cumulative fill evidence (e.g. fill-during-cancel race stamped at T
                    // arriving after cancel attempt at T+d): book the fill increment while guarding
                    // against premature terminal status closure or status regression on remaining qty!
                    if report.cum_filled_qty < ord.qty {
                        effective_report.status = if ord.status.is_terminal() {
                            ord.status
                        } else if report.status == OrderStatus::Filled {
                            // Keep contradictory Filled (< qty) so apply_report flags StatusQtyContradiction -> Unknown
                            OrderStatus::Filled
                        } else if ord.status == OrderStatus::PendingCancel {
                            OrderStatus::PendingCancel
                        } else if ord.status == OrderStatus::Unknown {
                            OrderStatus::Unknown
                        } else {
                            OrderStatus::PartiallyFilled
                        };
                    } else if report.cum_filled_qty == ord.qty
                        && ord.status.is_terminal()
                        && report.status == OrderStatus::Filled
                    {
                        effective_report.status = ord.status;
                    }
                    let detail = format!(
                        "venue={} cid={} status={:?}->effective={:?} cum_filled={} {}",
                        report.venue,
                        cid,
                        report.status,
                        effective_report.status,
                        report.cum_filled_qty,
                        reason
                    );
                    let _ = self.storage.record_risk_event(
                        "STALE_ORDER_REPORT_FILL_ACCEPTED",
                        &detail,
                        now_ms,
                    );
                } else {
                    let detail = format!(
                        "venue={} cid={} status={:?} {}",
                        report.venue, cid, report.status, reason
                    );
                    let _ = self
                        .storage
                        .record_risk_event("STALE_ORDER_REPORT_REJECTED", &detail, now_ms);
                    return Ok(None);
                }
            }
        }
        let report = &effective_report;

        let observed = observations.map(|(trades, id, replace)| {
            ord.trade_observations = trades;
            (id, replace)
        });
        let was_terminal_before = ord.status.is_terminal();
        let outcome = ord.apply_report(report);
        if observed.is_none()
            && !outcome
                .anomalies
                .iter()
                .any(|a| matches!(a, crate::model::OrderUpdateAnomaly::OrderIdMismatch { .. }))
        {
            let bounded_report_ts = if now_ms > 0 {
                report.ts_ms.min(now_ms.saturating_add(30_000))
            } else {
                report.ts_ms
            };
            ord.last_report_ts_ms = ord.last_report_ts_ms.max(bounded_report_ts);
        }
        // Strictly separate quantity accounting from trade-level cost & FIFO lot reconstruction:
        // once individual trade observations cover `cum_filled_qty`, idempotently replace any
        // VWAP-rounded/aggregated execution lots with exact per-trade lots (EVEN when total
        // notional delta == 0, so FIFO realized PnL, remaining lot cost, and per-trade fees stay exact!).
        let has_hard_anomaly_early = outcome
            .anomalies
            .iter()
            .any(|a| a.is_hard_reconcile_blocker());
        let (trades_complete, trade_cost_adjustment) =
            if !ord.trade_observations.is_empty() && !has_hard_anomaly_early {
                ord.reconcile_confirmed_trade_cost_detailed()
            } else {
                (false, None)
            };

        let mut pos = self.positions.get(&ord.pair_id).cloned();
        let mut new_locks: Vec<(String, String)> = Vec::new();
        let mut del_locks: Vec<String> = Vec::new();
        let mut upsert_intents: Vec<PersistedIntent> = Vec::new();
        let mut del_intents: Vec<String> = Vec::new();
        let mut risk_events: Vec<(String, String)> = Vec::new();

        // Distinguish hard anomalies (block hedging & require reconciliation) vs fee-only conflicts!
        let has_contradictory_unknown_tag = report.status == OrderStatus::Unknown
            && report
                .reason
                .as_deref()
                .is_some_and(|r| r.starts_with("CONTRADICTORY_STATUS_QTY:"));
        let has_hard_anomaly = outcome
            .anomalies
            .iter()
            .any(|a| a.is_hard_reconcile_blocker())
            || has_contradictory_unknown_tag;
        let has_fee_conflict = outcome
            .anomalies
            .iter()
            .any(|a| matches!(a, crate::model::OrderUpdateAnomaly::FeeConflict { .. }));

        if has_hard_anomaly {
            let lk = ReconcileLockKey::OrderAnomaly {
                venue: ord.venue,
                client_order_id: ord.client_order_id.clone(),
            }
            .as_storage_key();
            let lk = if matches!(
                outcome.anomalies.as_slice(),
                [crate::model::OrderUpdateAnomaly::ZeroQtyFilled]
            ) {
                format!("zero_filled:{}:{}", ord.venue, ord.client_order_id)
            } else if has_contradictory_unknown_tag
                || matches!(
                    outcome.anomalies.as_slice(),
                    [crate::model::OrderUpdateAnomaly::StatusQtyContradiction { .. }]
                )
            {
                format!(
                    "status_qty_contradiction:{}:{}",
                    ord.venue, ord.client_order_id
                )
            } else {
                lk
            };
            let detail = if has_contradictory_unknown_tag && outcome.anomalies.is_empty() {
                format!(
                    "order {} contradictory status/qty: {}",
                    ord.client_order_id,
                    report.reason.as_deref().unwrap_or("CONTRADICTORY_STATUS_QTY")
                )
            } else {
                format!(
                    "order {} hard anomalies: {:?}",
                    ord.client_order_id, outcome.anomalies
                )
            };
            new_locks.push((lk, detail.clone()));
            risk_events.push(("ORDER_UPDATE_ANOMALY".into(), detail));
        } else if has_fee_conflict {
            let lk = ReconcileLockKey::OrderFeeConflict {
                venue: ord.venue,
                client_order_id: ord.client_order_id.clone(),
            }
            .as_storage_key();
            let detail = format!(
                "order {} fee conflict: {:?}",
                ord.client_order_id, outcome.anomalies
            );
            new_locks.push((lk, detail.clone()));
            risk_events.push(("ORDER_FEE_CONFLICT".into(), detail));
        }

        // A subsequent clean real-OID observation can resolve a zero-fill or status/qty contradiction.
        let zero_key = format!("zero_filled:{}:{}", ord.venue, ord.client_order_id);
        let sq_key = format!(
            "status_qty_contradiction:{}:{}",
            ord.venue, ord.client_order_id
        );
        if !has_hard_anomaly && !ord.is_receiptless() && !ord.status.is_uncertain() {
            if self.reconcile_locks.contains_key(&zero_key) {
                del_locks.push(zero_key);
            }
            if self.reconcile_locks.contains_key(&sq_key) {
                del_locks.push(sq_key);
            }
            // Clear any prior `identity:<venue>:*` lock bound to this order once a consistent
            // canonical report for the same `(venue, cid, oid)` confirms identity!
            let id_prefix = format!("identity:{}:", ord.venue);
            let cid_marker = format!("expected_cid={}", ord.client_order_id);
            let oid_marker = ord
                .exchange_order_id
                .as_deref()
                .map(|o| format!("oid={o}"));
            for (k, v) in &self.reconcile_locks {
                if k.starts_with(&id_prefix)
                    && (v.contains(&cid_marker)
                        || oid_marker.as_deref().is_some_and(|m| v.contains(m)))
                {
                    del_locks.push(k.clone());
                }
            }
        }
        // Handle receiptless / uncertain order locks.
        // CRITICAL: When a venue position mismatch or snapshot failure lock is already active for
        // `(ord.venue, ord.symbol)`, defer releasing `receiptless:<venue>:<cid>` until a fresh
        // account snapshot confirms consistency (`reconcile_venue_snapshot`).
        let venue_symbol_has_snapshot_lock = self.reconcile_locks.contains_key(
            &ReconcileLockKey::AccountPositionMismatch {
                venue: ord.venue,
                symbol: ord.symbol.clone(),
            }
            .as_storage_key(),
        ) || self.reconcile_locks.contains_key(
            &ReconcileLockKey::SnapshotFailed { venue: ord.venue }.as_storage_key(),
        );
        if ord.status.is_terminal() && !has_hard_anomaly {
            if !venue_symbol_has_snapshot_lock {
                del_locks.push(
                    ReconcileLockKey::ReceiptlessOrder {
                        venue: ord.venue,
                        client_order_id: ord.client_order_id.clone(),
                    }
                    .as_storage_key(),
                );
            }
            del_locks.push(
                ReconcileLockKey::UnknownOrder {
                    venue: ord.venue,
                    client_order_id: ord.client_order_id.clone(),
                }
                .as_storage_key(),
            );
            del_locks.push(
                ReconcileLockKey::OrphanOrder {
                    venue: ord.venue,
                    client_order_id: ord.client_order_id.clone(),
                }
                .as_storage_key(),
            );
        } else if !ord.is_receiptless() && !ord.status.is_uncertain() && !has_hard_anomaly {
            if !venue_symbol_has_snapshot_lock {
                del_locks.push(
                    ReconcileLockKey::ReceiptlessOrder {
                        venue: ord.venue,
                        client_order_id: ord.client_order_id.clone(),
                    }
                    .as_storage_key(),
                );
            }
            del_locks.push(
                ReconcileLockKey::UnknownOrder {
                    venue: ord.venue,
                    client_order_id: ord.client_order_id.clone(),
                }
                .as_storage_key(),
            );
        } else if ord.is_receiptless() || ord.status.is_uncertain() {
            let lk = if ord.is_receiptless() {
                ReconcileLockKey::ReceiptlessOrder {
                    venue: ord.venue,
                    client_order_id: ord.client_order_id.clone(),
                }
            } else {
                ReconcileLockKey::UnknownOrder {
                    venue: ord.venue,
                    client_order_id: ord.client_order_id.clone(),
                }
            };
            new_locks.push((
                lk.as_storage_key(),
                format!(
                    "order {} uncertain status={:?} oid={:?}",
                    ord.client_order_id, ord.status, ord.exchange_order_id
                ),
            ));
        }

        // Apply leg fill & fee increment atomically to position!
        let mut pending_hedge_qty = Qty::ZERO;
        let mut late_exit_fill = false;
        if let Some(ref mut p) = pos {
            if ord.reduce_only
                && outcome.delta_fill_qty.is_positive()
                && !ord.client_order_id.starts_with("trim-")
            {
                p.reduction_only = true;
            }
            let order_superseded_by_exit = ord.cancelled_for_exit
                || ord.order_epoch < p.exit_epoch
                || (was_terminal_before && !ord.reduce_only);

            if outcome.delta_fill_qty.is_positive() {
                p.apply_leg_fill(
                    ord.venue,
                    ord.side,
                    outcome.delta_fill_qty,
                    outcome.delta_fill_px,
                );
                let leg = usize::from(ord.venue == p.short_venue);
                let exposed = if leg == 0 { p.long_qty } else { p.short_qty };
                let windows = &mut p.exposure_windows[leg];
                let when = report.ts_ms.max(p.opened_ms).min(now_ms);
                if let Some((start, end)) = windows.last_mut().filter(|(_, end)| end.is_none()) {
                    if exposed.is_zero() {
                        *end = Some(when.max(*start));
                    }
                } else if exposed.is_positive() {
                    windows.push((when, None));
                }
                if order_superseded_by_exit && !ord.reduce_only {
                    // CRITICAL P0-2: Late fill on an order cancelled/superseded by exit MUST ONLY reduce risk!
                    late_exit_fill = true;
                    p.close_intent_active = true;
                    p.close_urgent_ioc = true;
                    p.close_reason = Some("late_fill_after_exit_reduce_only".into());
                    upsert_intents.push(PersistedIntent {
                        intent_id: format!("close:{}", p.pair_id),
                        pair_id: p.pair_id.clone(),
                        strategy_instance_id: p.strategy_instance_id.clone(),
                        run_id: p.run_id.clone(),
                        leg_id: Some(ord.leg_id.clone()),
                        environment: ord.environment.clone(),
                        venue: Some(ord.venue),
                        account_id: ord.account_id.clone(),
                        client_order_id: Some(ord.client_order_id.clone()),
                        intent: StrategyIntent::ClosePair {
                            pair_id: p.pair_id.clone(),
                            urgent_ioc: true,
                            reason: "late_fill_after_exit_reduce_only".into(),
                        },
                        created_ms: now_ms,
                    });
                    risk_events.push((
                        "LATE_FILL_AFTER_EXIT".into(),
                        format!(
                            "pair={} cid={} delta={}",
                            p.pair_id, ord.client_order_id, outcome.delta_fill_qty
                        ),
                    ));
                }
            }
            if !outcome.delta_fee.is_zero() {
                p.realized_fees_usd += outcome.delta_fee;
            }
            // Keep OMS open-leg cost basis 100% unified with Ledger FIFO remaining open lots
            // (both when complete per-trade breakdown arrives before/after partial close AND when
            // a reduce_only close consumes older opening lots in FIFO order!).
            let should_sync_fifo_cost = trades_complete
                || trade_cost_adjustment.is_some()
                || (ord.reduce_only && outcome.delta_fill_qty.is_positive());
            if should_sync_fifo_cost {
                Self::recompute_pair_open_leg_fifo_notional(&self.orders, p, &ord);
            }
            p.recompute_pending_hedge();
            pending_hedge_qty = p.pending_hedge_qty;

            if p.imbalance_qty().is_positive() {
                if p.unhedged_since_ms.is_none() {
                    p.unhedged_since_ms = Some(now_ms);
                }
            } else {
                p.unhedged_since_ms = None;
            }

            // Recompute pair state cleanly using single-writer view (with updated `ord`).
            let has_other_active = self.active_order_ids.iter().any(|ocid| {
                ocid != &ord.client_order_id
                    && self
                        .orders
                        .get(ocid)
                        .is_some_and(|o| o.pair_id == p.pair_id && o.status.is_active())
            });
            let any_active = ord.status.is_active() || has_other_active;
            let any_uncertain = (ord.status.is_active()
                && (ord.status.is_uncertain() || ord.is_receiptless()))
                || self.active_order_ids.iter().any(|ocid| {
                    ocid != &ord.client_order_id
                        && self.orders.get(ocid).is_some_and(|o| {
                            o.pair_id == p.pair_id
                                && o.status.is_active()
                                && (o.status.is_uncertain() || o.is_receiptless())
                        })
                });

            if has_hard_anomaly || any_uncertain {
                p.state = PairState::ReconcileRequired;
            } else if p.is_confirmed_flat() && !any_active {
                p.closed_ms.get_or_insert(now_ms);
                p.state = PairState::Flat;
                p.close_intent_active = false;
                // Preserve takeover evidence until this generation is retired.
                p.pending_hedge_qty = Qty::ZERO;
                p.pending_hedge_limit_px = None;
                p.unhedged_since_ms = None;
                del_intents.push(format!("close:{}", p.pair_id));
            } else if p.close_intent_active {
                p.state = PairState::Closing;
            } else if p.pending_hedge_qty.is_positive() {
                p.state = PairState::Hedging;
            } else if p.long_qty.is_positive() && p.long_qty == p.short_qty {
                // Opening/scale-in hedge is complete: clear any prior entry hedge limit so future
                // ScaleIn hedges use live book pricing + EMS slippage cap instead of a stale limit!
                p.pending_hedge_limit_px = None;
                let has_active_maker = (ord.role == OrderRole::EntryMaker
                    && ord.status.is_active())
                    || self.active_order_ids.iter().any(|ocid| {
                        ocid != &ord.client_order_id
                            && self.orders.get(ocid).is_some_and(|o| {
                                o.pair_id == p.pair_id
                                    && o.role == OrderRole::EntryMaker
                                    && o.status.is_active()
                            })
                    });
                p.state = if has_active_maker {
                    PairState::MakerResting
                } else {
                    PairState::PairedActive
                };
            } else if any_active {
                p.state = PairState::MakerResting;
            }
            p.updated_ms = now_ms;
        }

        let ord_acct = ord.account_key();
        // The execution delta, order, position and hedge allocation share one WAL transaction.
        let execution = if outcome.delta_fill_qty.is_positive() {
            Some(FillRecord {
                environment: ord_acct.environment.clone(),
                venue: ord.venue,
                account_id: ord_acct.account_id.clone(),
                fill_id: format!("exec:{}:{}", cid, ord.cum_filled_qty.raw()),
                client_order_id: Some(cid.clone()),
                exchange_order_id: ord.exchange_order_id.clone(),
                pair_id: Some(
                    pos.as_ref()
                        .map(|p| p.economic_id.clone())
                        .unwrap_or_else(|| ord.pair_id.clone()),
                ),
                symbol: ord.symbol.clone(),
                side: ord.side,
                qty: outcome.delta_fill_qty,
                price: outcome.delta_fill_px,
                fee_status: if !outcome.delta_fee.is_zero() {
                    FeeStatus::Reported(outcome.delta_fee)
                } else if report.fee_status.is_known() && !has_fee_conflict {
                    FeeStatus::ConfirmedZero
                } else {
                    FeeStatus::Missing
                },
                settle_ts_ms: report.ts_ms.max(1),
                backfill_ts_ms: now_ms.max(1),
            })
        } else if !outcome.delta_fee.is_zero()
            || (report.fee_status.is_known()
                && !has_hard_anomaly
                && !has_fee_conflict
                && ord
                    .last_execution
                    .as_ref()
                    .is_some_and(|x| !x.fee_status.is_known()))
        {
            ord.last_execution.clone().map(|mut f| {
                let amount = f.fee_status.fee_usd_or_zero() + outcome.delta_fee;
                f.fee_status = if amount.is_zero() {
                    FeeStatus::ConfirmedZero
                } else {
                    FeeStatus::Reported(amount)
                };
                f.backfill_ts_ms = now_ms;
                f
            })
        } else {
            None
        };
        if let Some(ref f) = execution {
            ord.last_execution = Some(f.clone());
        }
        let mut remaining = if ord.role == OrderRole::HedgeTaker {
            outcome.delta_fill_qty
        } else {
            Qty::ZERO
        };
        let mut allocations = Vec::new();
        if remaining.is_positive() {
            let mut entries: Vec<_> = self
                .orders
                .values()
                .filter(|o| {
                    o.pair_id == ord.pair_id
                        && o.order_epoch == ord.order_epoch
                        && matches!(o.role, OrderRole::EntryMaker | OrderRole::EntryTaker)
                })
                .collect();
            entries.sort_by_key(|o| (o.created_ms, &o.client_order_id));
            for entry in entries {
                let amount = remaining.min(entry.unhedged_filled_qty());
                if amount.is_positive() {
                    let mut updated = entry.clone();
                    updated.hedged_qty = updated.hedged_qty.saturating_add(amount);
                    allocations.push(updated);
                    remaining = remaining.saturating_sub(amount);
                }
                if remaining.is_zero() {
                    break;
                }
            }
        }
        // Whenever confirmed individual trade observations cover `cum_filled_qty` (EVEN when total
        // notional delta == 0 or when a late per-trade fee arrives!), atomically rebuild the order's
        // exact per-trade execution lots (`fill_source = 'oms_exec'`) using exact `(venue, cid)`
        // deletion — never double-counting already-reported per-trade fees and always rebuilding FIFO!
        let replaced_executions_vec: Option<Vec<FillRecord>> = if trades_complete
            && !ord.trade_observations.is_empty()
            && !has_hard_anomaly
            && !has_fee_conflict
        {
            let econ_pair_id = pos
                .as_ref()
                .map(|p| p.economic_id.clone())
                .unwrap_or_else(|| ord.pair_id.clone());
            let mut sorted_trades = ord.trade_observations.clone();
            sorted_trades
                .sort_by(|a, b| (a.settle_ts_ms, &a.fill_id).cmp(&(b.settle_ts_ms, &b.fill_id)));

            // Compute residual order-level fee ONLY for trades whose individual fee is still Missing,
            // so late per-trade fee arrivals NEVER double-count fees already present on earlier trades!
            let all_trade_fees_known = sorted_trades.iter().all(|t| t.fee_status.is_known());
            let mut known_trade_fee_sum = Usd::ZERO;
            let mut last_missing_idx: Option<usize> = None;
            for (idx, t) in sorted_trades.iter().enumerate() {
                if t.fee_status.is_known() {
                    known_trade_fee_sum += t.fee_status.fee_usd_or_zero();
                } else {
                    last_missing_idx = Some(idx);
                }
            }
            let residual_order_fee: Option<FeeStatus> =
                if !all_trade_fees_known && ord.fee_status.is_known() && !has_fee_conflict {
                    let rem = ord.fee_status.fee_usd_or_zero() - known_trade_fee_sum;
                    if rem.raw() >= 0 {
                        Some(if rem.is_zero() {
                            FeeStatus::ConfirmedZero
                        } else {
                            FeeStatus::Reported(rem)
                        })
                    } else {
                        None
                    }
                } else {
                    None
                };

            let mut out = Vec::with_capacity(sorted_trades.len());
            for (idx, t) in sorted_trades.into_iter().enumerate() {
                let fee_st = if all_trade_fees_known || t.fee_status.is_known() {
                    t.fee_status
                } else if Some(idx) == last_missing_idx {
                    residual_order_fee.unwrap_or(FeeStatus::Missing)
                } else {
                    FeeStatus::Missing
                };
                out.push(FillRecord {
                    environment: ord_acct.environment.clone(),
                    venue: ord.venue,
                    account_id: ord_acct.account_id.clone(),
                    fill_id: format!("exec:{cid}:trade:{}", t.fill_id),
                    client_order_id: Some(cid.clone()),
                    exchange_order_id: ord.exchange_order_id.clone().or(t.exchange_order_id),
                    pair_id: Some(econ_pair_id.clone()),
                    symbol: ord.symbol.clone(),
                    side: ord.side,
                    qty: t.qty,
                    price: t.price,
                    fee_status: fee_st,
                    settle_ts_ms: t.settle_ts_ms.max(1),
                    backfill_ts_ms: now_ms.max(1),
                });
            }
            if let Some(last) = out.last() {
                ord.last_execution = Some(last.clone());
            }
            Some(out)
        } else {
            None
        };

        let mut batch = AtomicWriteBatch::default();
        batch.orders.extend(allocations.iter());
        if has_hard_anomaly && observed.is_some() {
            ord.trade_observations = self.orders[&cid].trade_observations.clone();
        } else if let Some((id, true)) = &observed {
            batch.replace_raw.push((ord_acct.clone(), id.as_str()));
            del_locks.push(Self::pending_key_for_account(&ord_acct, id));
            del_locks.push(Self::pending_key(ord.venue, id));
        }
        let exec_attr = FillAttribution {
            strategy_instance_id: if !ord.strategy_instance_id.trim().is_empty() {
                ord.strategy_instance_id.clone()
            } else {
                pos.as_ref()
                    .map(|p| p.strategy_instance_id.clone())
                    .unwrap_or_default()
            },
            pair_id: pos
                .as_ref()
                .map(|p| p.economic_id.clone())
                .unwrap_or_else(|| ord.pair_id.clone()),
            leg_id: if !ord.leg_id.trim().is_empty() {
                ord.leg_id.clone()
            } else {
                pos.as_ref()
                    .map(|p| p.leg_id_for_venue(ord.venue))
                    .unwrap_or_else(|| format!("{}:{}", ord.pair_id, ord.venue.as_str()))
            },
            currency: DEFAULT_CURRENCY.to_string(),
        };
        if let Some(ref repl) = replaced_executions_vec {
            batch
                .replace_order_exec_fills
                .push((ord_acct.clone(), cid.as_str()));
            for f in repl {
                batch.fills.push(f);
                batch
                    .fill_attributions
                    .push((ord_acct.clone(), f.fill_id.as_str(), &exec_attr));
            }
        } else if let Some(ref f) = execution {
            batch.fills.push(f);
            batch
                .fill_attributions
                .push((ord_acct.clone(), f.fill_id.as_str(), &exec_attr));
        }
        batch.orders.push(&ord);
        if let Some(ref p) = pos {
            batch.positions.push(p);
        }
        for pi in &upsert_intents {
            batch.upsert_intents.push(pi);
        }
        for (k, v) in &new_locks {
            batch.upsert_locks.push((k.as_str(), v.as_str(), now_ms));
        }
        for k in &del_locks {
            batch.delete_locks.push(k.as_str());
        }
        for id in &del_intents {
            batch.delete_intent_ids.push(id.as_str());
        }
        for (et, dt) in &risk_events {
            batch.risk_events.push((et.as_str(), dt.as_str(), now_ms));
        }

        if let Err(e) = self.storage.commit_batch(&batch) {
            let lock = ReconcileLockKey::DbWriteFailure {
                context: format!("apply_report:{}", ord.client_order_id),
            };
            self.reconcile_locks
                .insert(lock.as_storage_key(), format!("db commit failed: {e}"));
            return Err(e);
        }

        if !has_hard_anomaly {
            if let Some((id, _)) = observed {
                self.trade_index
                    .entry(ord_acct.clone())
                    .or_default()
                    .insert(id, cid.clone());
            }
        }
        for entry in allocations {
            self.upsert_order_in_memory(entry);
        }
        // Commit succeeded -> update single-writer in-memory state!
        self.index_order_identifiers(&ord);
        let role = ord.role;
        let pair_id = ord.pair_id.clone();
        let venue = ord.venue;
        let symbol = ord.symbol.clone();
        let side = ord.side;
        let exchange_order_id = ord.exchange_order_id.clone();
        let fee_status = ord.fee_status;
        let cum_filled_qty = ord.cum_filled_qty;
        self.upsert_order_in_memory(ord);
        if let Some(p) = pos {
            self.positions.insert(p.pair_id.clone(), p);
        }
        for k in del_locks {
            self.reconcile_locks.remove(&k);
        }
        for (k, v) in new_locks {
            self.reconcile_locks.insert(k, v);
        }
        for id in del_intents {
            self.persistent_intents.remove(&id);
        }
        for pi in upsert_intents {
            self.persistent_intents.insert(pi.intent_id.clone(), pi);
        }

        let replaced_executions = replaced_executions_vec.map(|v| (ord_acct, cid.clone(), v));
        let execution_out = if replaced_executions.is_some() {
            None
        } else {
            execution
        };
        Ok(Some(OmsReportResult {
            execution: execution_out,
            replaced_executions,
            client_order_id: cid,
            pair_id,
            venue,
            symbol,
            side,
            exchange_order_id,
            role,
            fee_status,
            cum_filled_qty,
            outcome,
            pending_hedge_qty,
            late_exit_fill,
        }))
    }

    /// Recompute a pair's open-leg cost basis (`long_notional` / `short_notional`) strictly using
    /// FIFO consumption of opening lots (matching `Ledger::recompute_fifo_for_venue_symbol` 1:1),
    /// so OMS risk valuation and Ledger FIFO realized PnL stay permanently unified regardless of
    /// whether trade breakdowns arrive before or after partial closes.
    fn recompute_pair_open_leg_fifo_notional(
        existing_orders: &FxHashMap<String, TrackedOrder>,
        p: &mut PairPosition,
        updated_ord: &TrackedOrder,
    ) {
        for is_long in [true, false] {
            let (target_venue, target_side, open_qty) = if is_long {
                (p.long_venue, Side::Buy, p.long_qty)
            } else {
                (p.short_venue, Side::Sell, p.short_qty)
            };
            if open_qty.is_zero() {
                continue;
            }

            // Collect all opening lots for this leg in the current pair generation.
            let mut lots: Vec<(i64, String, Qty, crate::fixed::Price, Usd)> = Vec::new();
            let mut push_order_lots = |o: &TrackedOrder| {
                if o.reduce_only
                    || o.pair_id != p.pair_id
                    || o.venue != target_venue
                    || o.side != target_side
                    || o.cum_filled_qty.is_zero()
                    || o.created_ms < p.opened_ms
                {
                    return;
                }
                let mut t_qty = Qty::ZERO;
                for t in &o.trade_observations {
                    t_qty = t_qty.saturating_add(t.qty);
                }
                if !o.trade_observations.is_empty() && t_qty == o.cum_filled_qty {
                    for t in &o.trade_observations {
                        lots.push((
                            t.settle_ts_ms.max(1),
                            format!("exec:{}:trade:{}", o.client_order_id, t.fill_id),
                            t.qty,
                            t.price,
                            t.price.mul_qty(t.qty),
                        ));
                    }
                } else {
                    let avg_px = o
                        .cum_filled_notional
                        .div_qty_to_price(o.cum_filled_qty)
                        .unwrap_or(o.price);
                    lots.push((
                        o.updated_ms.max(1),
                        format!("exec:{}:{}", o.client_order_id, o.cum_filled_qty.raw()),
                        o.cum_filled_qty,
                        avg_px,
                        o.cum_filled_notional,
                    ));
                }
            };

            let mut seen_updated = false;
            for o in existing_orders.values() {
                if o.client_order_id == updated_ord.client_order_id {
                    push_order_lots(updated_ord);
                    seen_updated = true;
                } else {
                    push_order_lots(o);
                }
            }
            if !seen_updated {
                push_order_lots(updated_ord);
            }

            if lots.is_empty() {
                continue;
            }
            lots.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
            let mut total_opened = Qty::ZERO;
            for l in &lots {
                total_opened = total_opened.saturating_add(l.2);
            }
            if total_opened < open_qty {
                // External/seeded position not fully backed by local opening orders: keep existing basis.
                continue;
            }

            let mut to_consume = total_opened.saturating_sub(open_qty);
            let mut remaining_notional = Usd::ZERO;
            for (_, _, l_qty, l_px, l_notional) in lots {
                if to_consume >= l_qty {
                    to_consume = to_consume.saturating_sub(l_qty);
                    continue;
                }
                let rem_qty = l_qty.saturating_sub(to_consume);
                to_consume = Qty::ZERO;
                if rem_qty == l_qty {
                    remaining_notional += l_notional;
                } else {
                    remaining_notional += l_px.mul_qty(rem_qty);
                }
            }

            if remaining_notional.is_positive() {
                if is_long {
                    p.long_notional = remaining_notional;
                } else {
                    p.short_notional = remaining_notional;
                }
            }
        }
    }

    /// Update cancel tracking state (backoff, attempts, `PendingCancel`, `not_found` clean rounds)
    /// strictly via single-writer atomic commit so no clone can ever clobber backoff/fill state!
    #[allow(clippy::too_many_arguments)]
    pub fn update_cancel_state(
        &mut self,
        client_order_id: &str,
        cancel_requested: bool,
        mark_pending_cancel: bool,
        attempts: u32,
        backoff_until_ms: i64,
        clean_rounds: u8,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        let mut ord = self
            .orders
            .get(client_order_id)
            .cloned()
            .ok_or_else(|| CoreError::NotFound(format!("order {client_order_id}")))?;

        if ord.status.is_terminal() {
            return Ok(());
        }
        ord.cancel_requested = cancel_requested;
        if mark_pending_cancel {
            ord.status = OrderStatus::PendingCancel;
        }
        if attempts > ord.cancel_attempts {
            ord.last_cancel_attempt_ms = ord.last_cancel_attempt_ms.max(now_ms);
        }
        ord.cancel_attempts = attempts;
        ord.cancel_backoff_until_ms = backoff_until_ms;
        ord.cancel_not_found_clean_rounds = clean_rounds;
        ord.updated_ms = now_ms;

        let mut batch = AtomicWriteBatch::default();
        batch.orders.push(&ord);
        self.storage.commit_batch(&batch)?;
        self.upsert_order_in_memory(ord);
        Ok(())
    }

    /// Reconcile a live venue `AccountSnapshot` bidirectionally against OMS state.
    ///
    /// Detects:
    /// - Venue positions that do not match local OMS sum by symbol
    /// - Untracked live open orders on venue
    ///
    /// Clears account-level locks for this venue ONLY when the snapshot is completely clean!
    pub fn reconcile_venue_snapshot(
        &mut self,
        snapshot: &AccountSnapshot,
        now_ms: i64,
    ) -> Result<bool, CoreError> {
        self.reconcile_venue_snapshot_scoped(None, snapshot, now_ms)
    }

    pub fn reconcile_venue_snapshot_for_account(
        &mut self,
        account: &AccountKey,
        snapshot: &AccountSnapshot,
        now_ms: i64,
    ) -> Result<bool, CoreError> {
        self.reconcile_venue_snapshot_scoped(Some(account), snapshot, now_ms)
    }

    fn reconcile_venue_snapshot_scoped(
        &mut self,
        account: Option<&AccountKey>,
        snapshot: &AccountSnapshot,
        now_ms: i64,
    ) -> Result<bool, CoreError> {
        let venue = snapshot.venue;
        let matches_account = |opt_acct: &Option<AccountKey>, leg_venue: Venue| -> bool {
            if leg_venue != venue {
                return false;
            }
            match account {
                None => true,
                Some(target) => match opt_acct {
                    Some(bound) => {
                        bound == target || *bound == AccountKey::legacy_default(venue)
                    }
                    None => true,
                },
            }
        };
        let mut expected_by_sym: FxHashMap<String, SignedQty> = FxHashMap::default();
        for pos in self.positions.values() {
            if matches_account(&pos.long_account, pos.long_venue) && pos.long_qty.is_positive() {
                *expected_by_sym
                    .entry(pos.symbol.clone())
                    .or_insert(SignedQty::ZERO) = expected_by_sym
                    .get(&pos.symbol)
                    .copied()
                    .unwrap_or(SignedQty::ZERO)
                    + pos.long_qty.to_signed();
            }
            if matches_account(&pos.short_account, pos.short_venue) && pos.short_qty.is_positive() {
                *expected_by_sym
                    .entry(pos.symbol.clone())
                    .or_insert(SignedQty::ZERO) = expected_by_sym
                    .get(&pos.symbol)
                    .copied()
                    .unwrap_or(SignedQty::ZERO)
                    - pos.short_qty.to_signed();
            }
        }

        let mut actual_by_sym: FxHashMap<String, SignedQty> = FxHashMap::default();
        for (sym, q) in &snapshot.positions {
            if !q.is_zero() {
                actual_by_sym.insert(sym.clone(), *q);
            }
        }

        // Collect all symbols appearing on either side.
        let mut all_syms: Vec<String> = expected_by_sym
            .keys()
            .chain(actual_by_sym.keys())
            .cloned()
            .collect();
        all_syms.sort();
        all_syms.dedup();

        let mut new_locks: Vec<(String, String)> = Vec::new();
        let mut del_locks: Vec<String> = Vec::new();

        // Snapshot succeeded -> clear SnapshotFailed lock for this venue.
        del_locks.push(ReconcileLockKey::SnapshotFailed { venue }.as_storage_key());

        for sym in all_syms {
            let exp = expected_by_sym
                .get(&sym)
                .copied()
                .unwrap_or(SignedQty::ZERO);
            let act = actual_by_sym.get(&sym).copied().unwrap_or(SignedQty::ZERO);
            let lk = ReconcileLockKey::AccountPositionMismatch {
                venue,
                symbol: sym.clone(),
            }
            .as_storage_key();
            if exp != act {
                new_locks.push((
                    lk,
                    format!("position mismatch on {venue} {sym}: expected={exp}, actual={act}"),
                ));
            } else {
                del_locks.push(lk);
            }
        }

        // Clear any stale AccountPositionMismatch locks on this venue for symbols now absent & flat.
        let prefix_pos = format!("pos_mismatch:{venue}:");
        for existing_k in self.reconcile_locks.keys() {
            if existing_k.starts_with(&prefix_pos)
                && !new_locks.iter().any(|(nk, _)| nk == existing_k)
            {
                del_locks.push(existing_k.clone());
            }
        }

        // Check untracked open orders on this venue/account.
        let mut seen_untracked: Vec<String> = Vec::new();
        for open in &snapshot.open_orders {
            let tracked = match self.resolve_order_identity_scoped(
                venue,
                account,
                None,
                None,
                open.client_order_id.as_deref(),
                Some(&open.exchange_order_id),
            ) {
                OrderIdentityResolution::Resolved(cid) => self
                    .orders
                    .get(&cid)
                    .map(|o| o.status.is_active())
                    .unwrap_or(false),
                _ => false,
            };
            if !tracked {
                let lk = ReconcileLockKey::UntrackedOpenOrder {
                    venue,
                    exchange_order_id: open.exchange_order_id.clone(),
                }
                .as_storage_key();
                seen_untracked.push(lk.clone());
                new_locks.push((
                    lk,
                    format!(
                        "untracked open order {} on {venue} sym={}",
                        open.exchange_order_id, open.symbol
                    ),
                ));
            }
        }

        let prefix_ord = format!("untracked_order:{venue}:");
        for existing_k in self.reconcile_locks.keys() {
            if existing_k.starts_with(&prefix_ord) && !seen_untracked.contains(existing_k) {
                del_locks.push(existing_k.clone());
            }
        }

        // Clear deferred `receiptless:<venue>:<cid>` locks ONLY when the order is confirmed
        // terminal (with real exchange_order_id), no hard order anomaly exists, and this fresh
        // account snapshot has zero position mismatch for `(venue, ord.symbol)` and zero untracked
        // open orders on `venue`.
        let receiptless_prefix = format!("receiptless:{venue}:");
        for existing_k in self.reconcile_locks.keys() {
            if let Some(cid) = existing_k.strip_prefix(&receiptless_prefix) {
                if let Some(ord) = self.orders.get(cid) {
                    let sym_mismatch_key = ReconcileLockKey::AccountPositionMismatch {
                        venue,
                        symbol: ord.symbol.clone(),
                    }
                    .as_storage_key();
                    let sym_clean = !new_locks.iter().any(|(nk, _)| nk == &sym_mismatch_key);
                    let no_untracked_for_venue = seen_untracked.is_empty();
                    let has_order_anomaly = self.reconcile_locks.contains_key(
                        &ReconcileLockKey::OrderAnomaly {
                            venue,
                            client_order_id: cid.to_string(),
                        }
                        .as_storage_key(),
                    );
                    if ord.status.is_terminal()
                        && !ord.is_receiptless()
                        && !has_order_anomaly
                        && sym_clean
                        && no_untracked_for_venue
                    {
                        del_locks.push(existing_k.clone());
                    }
                }
            }
        }

        // Compute post-lock-update pair state transitions for pairs that were stuck in
        // `ReconcileRequired` on `venue` once all uncertain orders & hard locks are gone.
        let mut simulated_locks = self.reconcile_locks.clone();
        for k in &del_locks {
            simulated_locks.remove(k);
        }
        for (k, v) in &new_locks {
            simulated_locks.insert(k.clone(), v.clone());
        }
        let mut recovered_positions: Vec<PairPosition> = Vec::new();
        for pos in self.positions.values() {
            if pos.state != PairState::ReconcileRequired
                || (pos.long_venue != venue && pos.short_venue != venue)
            {
                continue;
            }
            let any_uncertain = self.active_order_ids.iter().any(|ocid| {
                self.orders.get(ocid).is_some_and(|o| {
                    o.pair_id == pos.pair_id
                        && o.status.is_active()
                        && (o.status.is_uncertain() || o.is_receiptless())
                })
            });
            let pair_has_hard_lock = simulated_locks.keys().any(|k| {
                if k.starts_with("fee_conflict:") {
                    return false;
                }
                if k.starts_with("db_write_failure:") {
                    return true;
                }
                let snap_long = ReconcileLockKey::SnapshotFailed {
                    venue: pos.long_venue,
                }
                .as_storage_key();
                let snap_short = ReconcileLockKey::SnapshotFailed {
                    venue: pos.short_venue,
                }
                .as_storage_key();
                let mm_long = ReconcileLockKey::AccountPositionMismatch {
                    venue: pos.long_venue,
                    symbol: pos.symbol.clone(),
                }
                .as_storage_key();
                let mm_short = ReconcileLockKey::AccountPositionMismatch {
                    venue: pos.short_venue,
                    symbol: pos.symbol.clone(),
                }
                .as_storage_key();
                if k == &snap_long || k == &snap_short || k == &mm_long || k == &mm_short {
                    return true;
                }
                if let Some(rest) = k
                    .strip_prefix("receiptless:")
                    .or_else(|| k.strip_prefix("unknown:"))
                    .or_else(|| k.strip_prefix("anomaly:"))
                    .or_else(|| k.strip_prefix("orphan_order:"))
                    .or_else(|| k.strip_prefix("zero_filled:"))
                    .or_else(|| k.strip_prefix("status_qty_contradiction:"))
                {
                    if let Some((_, cid)) = rest.split_once(':') {
                        if let Some(o) = self.orders.get(cid) {
                            return o.pair_id == pos.pair_id;
                        }
                    }
                }
                k.starts_with(&format!("untracked_order:{}:", pos.long_venue))
                    || k.starts_with(&format!("untracked_order:{}:", pos.short_venue))
                    || k.starts_with(&format!("identity:{}:", pos.long_venue))
                    || k.starts_with(&format!("identity:{}:", pos.short_venue))
                    || k.starts_with(&format!("identity_conflict:{}:", pos.long_venue))
                    || k.starts_with(&format!("identity_conflict:{}:", pos.short_venue))
            });
            if !any_uncertain && !pair_has_hard_lock {
                let mut p = pos.clone();
                let any_active = self.active_order_ids.iter().any(|ocid| {
                    self.orders
                        .get(ocid)
                        .is_some_and(|o| o.pair_id == p.pair_id && o.status.is_active())
                });
                p.recompute_pending_hedge();
                p.state = if p.is_confirmed_flat() && !any_active {
                    p.close_intent_active = false;
                    PairState::Flat
                } else if p.close_intent_active {
                    PairState::Closing
                } else if p.pending_hedge_qty.is_positive() {
                    PairState::Hedging
                } else if p.long_qty.is_positive() && p.long_qty == p.short_qty {
                    PairState::PairedActive
                } else {
                    PairState::MakerResting
                };
                p.updated_ms = now_ms;
                recovered_positions.push(p);
            }
        }

        let is_clean = new_locks.is_empty();
        let mut batch = AtomicWriteBatch::default();
        for k in &del_locks {
            batch.delete_locks.push(k.as_str());
        }
        for (k, v) in &new_locks {
            batch.upsert_locks.push((k.as_str(), v.as_str(), now_ms));
        }
        for p in &recovered_positions {
            batch.positions.push(p);
        }
        self.storage.commit_batch(&batch)?;

        for k in del_locks {
            self.reconcile_locks.remove(&k);
        }
        for (k, v) in new_locks {
            self.reconcile_locks.insert(k, v);
        }
        for p in recovered_positions {
            self.positions.insert(p.pair_id.clone(), p);
        }
        Ok(is_clean)
    }

    pub fn record_snapshot_failure(
        &mut self,
        venue: Venue,
        err_msg: &str,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        let lk = ReconcileLockKey::SnapshotFailed { venue }.as_storage_key();
        let detail = format!("snapshot failed on {venue}: {err_msg}");
        let mut batch = AtomicWriteBatch::default();
        batch
            .upsert_locks
            .push((lk.as_str(), detail.as_str(), now_ms));
        batch
            .risk_events
            .push(("SNAPSHOT_FAILED", detail.as_str(), now_ms));
        self.storage.commit_batch(&batch)?;
        self.reconcile_locks.insert(lk, detail);
        Ok(())
    }

    pub fn persist_stop_loss(&mut self, sl: &PersistedStopLoss) -> Result<(), CoreError> {
        let batch = AtomicWriteBatch {
            stop_loss: Some(sl),
            ..Default::default()
        };
        self.storage.commit_batch(&batch)
    }

    pub fn persist_watermark(&mut self, wm: &VenueWatermark) -> Result<(), CoreError> {
        let batch = AtomicWriteBatch {
            watermark: Some(wm),
            ..Default::default()
        };
        self.storage.commit_batch(&batch)
    }

    pub fn credit_funding_to_pair(
        &mut self,
        pair_id: &str,
        amount: Usd,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        if let Some(mut pos) = self.positions.get(pair_id).cloned() {
            pos.accrued_funding_usd += amount;
            pos.updated_ms = now_ms;
            let mut batch = AtomicWriteBatch::default();
            batch.positions.push(&pos);
            self.storage.commit_batch(&batch)?;
            self.positions.insert(pair_id.to_string(), pos);
        }
        Ok(())
    }

    pub(crate) fn position_has_leg_exposure_at(
        p: &PairPosition,
        venue: Venue,
        settle_ts_ms: i64,
    ) -> bool {
        let leg = usize::from(venue == p.short_venue);
        let windows = &p.exposure_windows[leg];
        if !windows.is_empty() {
            windows
                .iter()
                .any(|(start, end)| *start <= settle_ts_ms && end.is_none_or(|t| settle_ts_ms < t))
        } else {
            // Seeded/recovered pre-existing positions without recorded exposure_windows still
            // receive funding for legs that hold live open quantity while the pair is open.
            let has_open_leg = if leg == 0 {
                p.long_qty.is_positive()
            } else {
                p.short_qty.is_positive()
            };
            has_open_leg
                && p.opened_ms <= settle_ts_ms
                && p.closed_ms
                    .map_or(p.state != PairState::Flat, |end| settle_ts_ms < end)
        }
    }

    fn position_matches_funding_account(
        p: &PairPosition,
        fs: &crate::model::FundingSettlement,
    ) -> bool {
        let fs_acct = fs.account_key();
        let leg_matches = |leg_v: Venue, bound: &Option<AccountKey>| -> bool {
            if leg_v != fs.venue {
                return false;
            }
            match bound {
                Some(b) => b == &fs_acct || fs_acct == AccountKey::legacy_default(fs.venue),
                None => true,
            }
        };
        leg_matches(p.long_venue, &p.long_account) || leg_matches(p.short_venue, &p.short_account)
    }

    pub(crate) fn funding_owner<'a>(
        positions: impl Iterator<Item = &'a PairPosition>,
        fs: &crate::model::FundingSettlement,
    ) -> Option<String> {
        let name = fs.pair_id.as_deref()?;
        let mut candidates = positions.filter(|p| {
            (p.strategy_pair == name || p.economic_id == name)
                && p.symbol == fs.symbol
                && Self::position_matches_funding_account(p, fs)
                && Self::position_has_leg_exposure_at(p, fs.venue, fs.settle_ts_ms)
                && p.opened_ms <= fs.settle_ts_ms
                && p.closed_ms
                    .map_or(p.state != PairState::Flat, |end| fs.settle_ts_ms < end)
        });
        let owner = candidates.next()?;
        if candidates.next().is_some() {
            return None;
        }
        Some(owner.economic_id.clone())
    }

    /// Attribute an exchange-originated untagged (`pair_id == None`) funding settlement when
    /// uniquely one `PairPosition` held confirmed exposure on `(account, symbol)` at `settle_ts_ms`.
    pub(crate) fn funding_owner_untagged<'a>(
        positions: impl Iterator<Item = &'a PairPosition>,
        fs: &crate::model::FundingSettlement,
    ) -> Option<String> {
        let mut candidates = positions.filter(|p| {
            p.symbol == fs.symbol
                && Self::position_matches_funding_account(p, fs)
                && Self::position_has_leg_exposure_at(p, fs.venue, fs.settle_ts_ms)
                && p.opened_ms <= fs.settle_ts_ms
                && p.closed_ms
                    .map_or(p.state != PairState::Flat, |end| fs.settle_ts_ms < end)
        });
        let owner = candidates.next()?;
        if candidates.next().is_some() {
            return None;
        }
        Some(owner.economic_id.clone())
    }

    pub(crate) fn pending_key(v: Venue, id: &str) -> String {
        format!("fee_conflict:pending:{v}:{id}")
    }

    pub(crate) fn pending_key_for_account(acct: &AccountKey, id: &str) -> String {
        if acct.environment == DEFAULT_ACCOUNT_ENV && acct.account_id == DEFAULT_ACCOUNT_ID {
            Self::pending_key(acct.venue, id)
        } else {
            format!("fee_conflict:pending:{}:{id}", acct.storage_scope())
        }
    }
    pub(crate) fn dispute_trade(
        &mut self,
        f: &crate::model::FillRecord,
        now: i64,
    ) -> Result<(), CoreError> {
        let key = format!("fee_conflict:disputed:{}:{}", f.venue, f.fill_id);
        let detail = format!("{f:?}");
        let mut batch = AtomicWriteBatch::default();
        batch.upsert_locks.push((&key, &detail, now));
        batch.risk_events.push(("DISPUTED_TRADE", &detail, now));
        self.storage.commit_batch(&batch)?;
        self.reconcile_locks.insert(key, detail);
        Ok(())
    }

    pub(crate) fn dispute_trade_with_reason(
        &mut self,
        f: &crate::model::FillRecord,
        reason: &str,
        now: i64,
    ) -> Result<(), CoreError> {
        let key = format!("identity_conflict:{}:{}", f.venue, f.fill_id);
        let detail = format!("reason={reason} fill={f:?}");
        let mut batch = AtomicWriteBatch::default();
        batch.upsert_locks.push((&key, &detail, now));
        batch
            .risk_events
            .push(("TRADE_IDENTITY_CONFLICT", &detail, now));
        self.storage.commit_batch(&batch)?;
        self.reconcile_locks.insert(key, detail);
        Ok(())
    }
    pub(crate) fn hold_trade(
        &mut self,
        f: &crate::model::FillRecord,
        now: i64,
    ) -> Result<(), CoreError> {
        let acct = f.account_key();
        let key = Self::pending_key_for_account(&acct, &f.fill_id);
        let reason = "awaiting trade identity or fee verification";
        let mut batch = AtomicWriteBatch::default();
        batch.fills.push(f);
        batch.upsert_locks.push((&key, reason, now));
        self.storage.commit_batch(&batch)?;
        self.reconcile_locks.insert(key, reason.into());
        Ok(())
    }

    pub(crate) fn release_pending_trade_for_account(
        &mut self,
        acct: &AccountKey,
        fill_id: &str,
        keep_fill: Option<&crate::model::FillRecord>,
        now: i64,
    ) -> Result<(), CoreError> {
        let key = Self::pending_key_for_account(acct, fill_id);
        let legacy_key = Self::pending_key(acct.venue, fill_id);
        let mut batch = AtomicWriteBatch::default();
        batch.delete_locks.push(&key);
        if legacy_key != key {
            batch.delete_locks.push(&legacy_key);
        }
        if let Some(f) = keep_fill {
            batch.fills.push(f);
        } else {
            batch.replace_raw.push((acct.clone(), fill_id));
        }
        batch
            .risk_events
            .push(("EXTERNAL_PENDING_TRADE_RESOLVED", fill_id, now));
        self.storage.commit_batch(&batch)?;
        self.reconcile_locks.remove(&key);
        self.reconcile_locks.remove(&legacy_key);
        Ok(())
    }

    #[allow(dead_code)]
    pub(crate) fn release_pending_trade(
        &mut self,
        venue: Venue,
        fill_id: &str,
        keep_fill: Option<&crate::model::FillRecord>,
        now: i64,
    ) -> Result<(), CoreError> {
        let acct = keep_fill
            .map(FillRecord::account_key)
            .unwrap_or_else(|| AccountKey::legacy_default(venue));
        self.release_pending_trade_for_account(&acct, fill_id, keep_fill, now)
    }

    /// Atomically commit a batch of allocated funding settlements together with their raw vouchers,
    /// allocation records, account general-ledger entries, strategy sub-ledger entries, updated
    /// `PairPosition` funding accruals, pending unattributed records, and optional backfill watermark
    /// / continuation cursor in ONE SQLite IMMEDIATE transaction!
    #[allow(clippy::type_complexity)]
    pub fn commit_funding_page_allocated_atomic(
        &mut self,
        items: &[(
            FundingSettlement,
            FundingAllocationRecord,
            AccountLedgerEntry,
            Vec<StrategySubLedgerEntry>,
        )],
        funding_watermark: Option<&VenueWatermark>,
        funding_scan_step: Option<(AccountKey, Option<&FundingScanProgress>)>,
        now_ms: i64,
    ) -> Result<usize, CoreError> {
        let mut to_commit_indices: Vec<usize> = Vec::with_capacity(items.len());
        let mut seen_in_batch: FxHashSet<(AccountKey, String)> = FxHashSet::default();
        let mut updated_positions: FxHashMap<String, PairPosition> = FxHashMap::default();
        let mut unattr_payloads: Vec<(AccountKey, String, String, i64)> = Vec::new();
        let mut risk_details: Vec<String> = Vec::new();

        for (idx, (fs, alloc, _le, _subs)) in items.iter().enumerate() {
            if !crate::ledger::Ledger::is_valid_funding_settlement(fs) {
                return Err(CoreError::InvariantViolation(format!(
                    "invalid funding settlement: id='{}' sym='{}' settle_ts={}",
                    fs.settlement_id, fs.symbol, fs.settle_ts_ms
                )));
            }
            if !alloc.conserves_exact_amount() {
                return Err(CoreError::InvariantViolation(format!(
                    "non-conserving funding allocation for {}:{}",
                    fs.account_key(),
                    fs.settlement_id
                )));
            }
            let acct = fs.account_key();
            if self
                .funding_ids
                .get(&acct)
                .is_some_and(|set| set.contains(fs.settlement_id.as_str()))
                || !seen_in_batch.insert((acct.clone(), fs.settlement_id.clone()))
            {
                continue;
            }
            to_commit_indices.push(idx);

            for leg_alloc in &alloc.allocations {
                if leg_alloc.pair_id.trim().is_empty() {
                    continue;
                }
                if let Some(pos_key) = self
                    .positions
                    .values()
                    .find(|p| p.economic_id == leg_alloc.pair_id)
                    .map(|p| p.pair_id.clone())
                {
                    let entry = updated_positions
                        .entry(pos_key.clone())
                        .or_insert_with(|| self.positions[&pos_key].clone());
                    entry.accrued_funding_usd += leg_alloc.amount_usd;
                    entry.updated_ms = now_ms;
                }
            }

            if !alloc.unattributed_amount_usd.is_zero() {
                let raw_json = serde_json::to_string(alloc).unwrap_or_default();
                unattr_payloads.push((
                    acct,
                    fs.settlement_id.clone(),
                    raw_json,
                    now_ms.max(fs.settle_ts_ms),
                ));
                risk_details.push(format!(
                    "settlement={} unattributed={} raw={}",
                    fs.settlement_id, alloc.unattributed_amount_usd, alloc.raw_amount_usd
                ));
            }
        }

        let pos_vec: Vec<PairPosition> = updated_positions.into_values().collect();
        let mut batch = AtomicWriteBatch {
            funding_watermark,
            funding_scan_step,
            ..Default::default()
        };
        for &idx in &to_commit_indices {
            let (fs, alloc, le, subs) = &items[idx];
            batch.funding_settlements.push(fs);
            batch.funding_allocations.push(alloc);
            batch.account_ledger_entries.push(le);
            for se in subs {
                batch.strategy_subledger_entries.push(se);
            }
        }
        for p in &pos_vec {
            batch.positions.push(p);
        }
        for (acct, sid, raw_json, ts) in &unattr_payloads {
            batch.upsert_unattributed.push((
                "funding_allocation",
                acct.clone(),
                sid.as_str(),
                "unattributed_funding_remainder",
                raw_json.as_str(),
                *ts,
            ));
        }
        for d in &risk_details {
            batch.risk_events.push(("UNATTRIBUTED_FUNDING", d.as_str(), now_ms));
        }

        if !batch.funding_settlements.is_empty()
            || batch.funding_watermark.is_some()
            || batch.funding_scan_step.is_some()
        {
            self.storage.commit_batch(&batch)?;
        }

        for &idx in &to_commit_indices {
            let fs = &items[idx].0;
            self.funding_ids
                .entry(fs.account_key())
                .or_default()
                .insert(fs.settlement_id.clone());
        }
        for p in pos_vec {
            self.positions.insert(p.pair_id.clone(), p);
        }
        Ok(to_commit_indices.len())
    }

    /// Atomically commit revised funding allocations, revision audit rows, replacement strategy
    /// sub-ledger entries, exact delta updates to `PairPosition::accrued_funding_usd`, unattributed
    /// record updates/resolutions, and deletion of processed pending reallocation tasks in ONE
    /// SQLite IMMEDIATE transaction. Never modifies general-ledger revenue or raw funding vouchers!
    #[allow(clippy::type_complexity)]
    pub fn commit_funding_reallocations_atomic(
        &mut self,
        revisions: &[(
            FundingAllocationRecord,
            FundingAllocationRevision,
            Vec<StrategySubLedgerEntry>,
        )],
        clear_pending_tasks: &[(AccountKey, String)],
        now_ms: i64,
    ) -> Result<(), CoreError> {
        let mut updated_positions: FxHashMap<String, PairPosition> = FxHashMap::default();
        let mut unattr_upserts: Vec<(AccountKey, String, String, i64)> = Vec::new();
        let mut unattr_resolves: Vec<(AccountKey, String, String, i64)> = Vec::new();

        for (alloc, rev, _subs) in revisions {
            if !alloc.conserves_exact_amount() {
                return Err(CoreError::InvariantViolation(format!(
                    "non-conserving revised funding allocation for {}:{}",
                    alloc.account_key(),
                    alloc.settlement_id
                )));
            }
            for delta in &rev.leg_deltas {
                if delta.pair_id.trim().is_empty() || delta.delta_usd.is_zero() {
                    continue;
                }
                if let Some(pos_key) = self
                    .positions
                    .values()
                    .find(|p| p.economic_id == delta.pair_id)
                    .map(|p| p.pair_id.clone())
                {
                    let entry = updated_positions
                        .entry(pos_key.clone())
                        .or_insert_with(|| self.positions[&pos_key].clone());
                    entry.accrued_funding_usd += delta.delta_usd;
                    entry.updated_ms = now_ms;
                }
            }
            let acct = alloc.account_key();
            if alloc.unattributed_amount_usd.is_zero() {
                unattr_resolves.push((
                    acct,
                    alloc.settlement_id.clone(),
                    format!("funding_reallocation_rev_{}", rev.revision),
                    now_ms,
                ));
            } else {
                let raw_json = serde_json::to_string(alloc).unwrap_or_default();
                unattr_upserts.push((
                    acct,
                    alloc.settlement_id.clone(),
                    raw_json,
                    now_ms.max(alloc.settle_ts_ms),
                ));
            }
        }

        let pos_vec: Vec<PairPosition> = updated_positions.into_values().collect();
        let mut batch = AtomicWriteBatch::default();
        for (alloc, rev, subs) in revisions {
            let acct = alloc.account_key();
            batch.funding_allocations.push(alloc);
            batch.funding_allocation_revisions.push(rev);
            batch
                .replace_funding_subledger_sources
                .push((acct, alloc.settlement_id.as_str()));
            for se in subs {
                batch.strategy_subledger_entries.push(se);
            }
        }
        for p in &pos_vec {
            batch.positions.push(p);
        }
        for (acct, sid, raw_json, ts) in &unattr_upserts {
            batch.upsert_unattributed.push((
                "funding_allocation",
                acct.clone(),
                sid.as_str(),
                "unattributed_funding_remainder",
                raw_json.as_str(),
                *ts,
            ));
        }
        for (acct, sid, resolved_by, ts) in &unattr_resolves {
            batch.resolve_unattributed_keys.push((
                "funding_allocation",
                acct.clone(),
                sid.as_str(),
                resolved_by.as_str(),
                *ts,
            ));
        }
        for (acct, sym) in clear_pending_tasks {
            batch
                .delete_pending_funding_reallocations
                .push((acct.clone(), sym.as_str()));
        }

        if !revisions.is_empty() || !clear_pending_tasks.is_empty() {
            self.storage.commit_batch(&batch)?;
        }
        for p in pos_vec {
            self.positions.insert(p.pair_id.clone(), p);
        }
        Ok(())
    }

    /// Atomically persist an `AccountReconcileReport` and synchronize account-scoped reconcile
    /// locks (`acct_*|...`) for `report.account` so unexplained discrepancies restrict ONLY the
    /// affected account's new risk while leaving unrelated accounts and cancel/reduce paths open.
    pub fn apply_account_reconcile_report(
        &mut self,
        report: &AccountReconcileReport,
        upsert_scoped_locks: &[(String, String)],
        now_ms: i64,
    ) -> Result<(), CoreError> {
        let acct = &report.account;
        let mut del_locks: Vec<String> = Vec::new();
        for existing_k in self.reconcile_locks.keys() {
            if ReconcileLockKey::parse_account_scoped_key(existing_k)
                .is_some_and(|lock_acct| lock_acct == *acct)
                && !upsert_scoped_locks.iter().any(|(nk, _)| nk == existing_k)
            {
                del_locks.push(existing_k.clone());
            }
        }

        let mut batch = AtomicWriteBatch::default();
        batch.account_reconcile_reports.push(report);
        for k in &del_locks {
            batch.delete_locks.push(k.as_str());
        }
        for (k, v) in upsert_scoped_locks {
            batch.upsert_locks.push((k.as_str(), v.as_str(), now_ms));
        }
        self.storage.commit_batch(&batch)?;

        for k in del_locks {
            self.reconcile_locks.remove(&k);
        }
        for (k, v) in upsert_scoped_locks {
            self.reconcile_locks.insert(k.clone(), v.clone());
        }
        Ok(())
    }

    /// Atomically commit a `FundingSettlement` row AND credit `PairPosition::accrued_funding_usd`
    /// in a SINGLE SQLite transaction so a crash can NEVER split ledger vs position funding!
    /// Idempotent by `(environment, venue, account_id, settlement_id)`: duplicate commits never double-credit positions.
    pub fn commit_funding_settlement_atomic(
        &mut self,
        fs: &crate::model::FundingSettlement,
        now_ms: i64,
    ) -> Result<Option<String>, CoreError> {
        let mut normalized = fs.clone();
        normalized.normalize_ids();
        if !crate::ledger::Ledger::is_valid_funding_settlement(&normalized) {
            return Err(CoreError::InvariantViolation(format!(
                "invalid funding settlement: id='{}' sym='{}' settle_ts={}",
                normalized.settlement_id, normalized.symbol, normalized.settle_ts_ms
            )));
        }
        let acct = normalized.account_key();
        let already_committed = self
            .funding_ids
            .get(&acct)
            .is_some_and(|set| set.contains(normalized.settlement_id.as_str()))
            || (acct == AccountKey::legacy_default(normalized.venue)
                && self
                    .funding_ids
                    .iter()
                    .filter(|(k, _)| k.venue == normalized.venue)
                    .count()
                    == 1
                && self
                    .funding_ids
                    .iter()
                    .any(|(k, set)| {
                        k.venue == normalized.venue
                            && set.contains(normalized.settlement_id.as_str())
                    }));
        if already_committed {
            return Ok(normalized.pair_id.clone());
        }
        let had_explicit_pair_tag = normalized.pair_id.is_some();
        normalized.pair_id = if had_explicit_pair_tag {
            Self::funding_owner(self.positions.values(), &normalized)
        } else {
            Self::funding_owner_untagged(self.positions.values(), &normalized)
        };
        let unmatched = normalized.pair_id.is_none() && had_explicit_pair_tag;
        let detail = format!("{fs:?}");
        let fs = &normalized;
        let mut updated_pos = fs.pair_id.as_deref().and_then(|pid| {
            self.positions
                .values()
                .find(|p| p.economic_id == pid)
                .cloned()
                .map(|mut p| {
                    p.accrued_funding_usd += fs.amount_usd;
                    p.updated_ms = now_ms;
                    p
                })
        });

        let mut batch = AtomicWriteBatch::default();
        if unmatched {
            batch
                .risk_events
                .push(("UNATTRIBUTED_FUNDING", &detail, now_ms));
        }
        batch.funding_settlements.push(fs);
        if let Some(ref p) = updated_pos {
            batch.positions.push(p);
        }
        self.storage.commit_batch(&batch)?;

        self.funding_ids
            .entry(acct)
            .or_default()
            .insert(fs.settlement_id.clone());
        if let Some(p) = updated_pos.take() {
            self.positions.insert(p.pair_id.clone(), p);
        }
        Ok(normalized.pair_id)
    }

    /// Deterministically reconcile `PairPosition::accrued_funding_usd` from authoritative
    /// `Ledger` funding totals on startup recovery (heals any historical split-transaction crash).
    pub fn reconcile_funding_from_ledger(
        &mut self,
        ledger: &crate::ledger::Ledger,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        let mut updated: Vec<PairPosition> = Vec::new();
        for pos in self.positions.values() {
            if let Some(summary) = ledger.pair_pnl(&pos.economic_id) {
                if pos.accrued_funding_usd != summary.total_funding {
                    let mut p = pos.clone();
                    p.accrued_funding_usd = summary.total_funding;
                    p.updated_ms = now_ms;
                    updated.push(p);
                }
            }
        }
        if !updated.is_empty() {
            let mut batch = AtomicWriteBatch::default();
            for p in &updated {
                batch.positions.push(p);
            }
            self.storage.commit_batch(&batch)?;
            for p in updated {
                self.positions.insert(p.pair_id.clone(), p);
            }
        }
        Ok(())
    }

    /// Record a DB write failure reconcile lock directly in memory when storage commit fails.
    pub fn add_in_memory_db_lock(&mut self, context: &str, detail: String) {
        let lk = ReconcileLockKey::DbWriteFailure {
            context: context.to_string(),
        }
        .as_storage_key();
        self.reconcile_locks.insert(lk, detail);
    }
}
