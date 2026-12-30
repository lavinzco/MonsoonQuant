//! Independent Ledger module: idempotent `(environment, venue, account_id, fill_id)` deduplication,
//! deterministic timestamp-ordered FIFO PnL per account, 3-state `FeeStatus` backfill/conflict
//! handling, late order attribution, and commit-before-publish account-scoped watermark safety.

use crate::fixed::{Fee, Price, Qty, Usd};
use crate::model::{
    default_account_env, default_account_id, AccountKey, CoreError, FeeStatus, FillPage,
    FillRecord, FundingSettlement, Side, Venue, DEFAULT_ACCOUNT_ENV, DEFAULT_ACCOUNT_ID,
};
use crate::storage::{AtomicWriteBatch, RecoveredStorageState, Storage, VenueWatermark};
use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;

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
        let locks: FxHashSet<_> = recovered
            .reconcile_locks
            .iter()
            .map(|(key, _)| key.as_str())
            .collect();
        for fill in &recovered.fills {
            let mut fill = fill.clone();
            fill.normalize_ids();
            let acct = fill.account_key();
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
        for fs in &recovered.funding_settlements {
            let mut checked = fs.clone();
            checked.normalize_ids();
            if !recovered.positions.is_empty() {
                checked.pair_id =
                    crate::oms::SingleWriterOms::funding_owner(recovered.positions.iter(), &checked);
            }
            ledger.apply_funding_in_memory(&checked);
        }
        ledger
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

    pub(crate) fn is_pending_for_account(&self, acct: &AccountKey, id: &str) -> bool {
        self.pending
            .get(acct)
            .is_some_and(|m| m.contains_key(id))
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
            let mut batch = AtomicWriteBatch::default();
            batch.fills.push(&staged.record);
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
        if !complete || storage.history_incomplete_for_account(acct)? {
            batch.history_state = Some((acct.clone(), !complete));
        }
        if let Some(ref step) = scan_step {
            batch.scan_step = Some((acct.clone(), step.as_deref()));
        }
        for rec in &mutated_records {
            batch.fills.push(rec);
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
            let mut batch = AtomicWriteBatch::default();
            for (_, rec, _, _) in &staged_updates {
                batch.fills.push(rec);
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
            .entry(acct)
            .or_default()
            .insert(fs.settlement_id.clone(), fs.clone());
        self.total_funding += fs.amount_usd;
        if let Some(ref pid) = fs.pair_id {
            self.pair_pnls.entry(pid.clone()).or_default().total_funding += fs.amount_usd;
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
