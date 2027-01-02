//! Independent Ledger module: idempotent `(venue, fill_id)` deduplication, deterministic
//! timestamp-ordered FIFO PnL, 3-state `FeeStatus` backfill/conflict handling, late order
//! attribution, and commit-before-publish watermark safety.

use crate::fixed::{Fee, Price, Qty, Usd};
use crate::model::{CoreError, FeeStatus, FillPage, FillRecord, FundingSettlement, Side, Venue};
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
    pub venue: Venue,
    pub fill_id: String,
    pub prev_fee: FeeStatus,
    pub incoming_fee: FeeStatus,
    pub ts_ms: i64,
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

/// Independent Ledger Engine.
pub struct Ledger {
    /// Per-venue deduplication maps keyed by `fill_id` (zero-allocation `&str` lookup).
    fills: [FxHashMap<String, FillRecord>; 6],
    total_fill_count: usize,
    /// Per-venue secondary index `exchange_order_id -> Vec<fill_id>` for late order attribution.
    oid_fills_index: [FxHashMap<String, Vec<String>>; 6],
    /// Deduplicated funding settlements keyed by `settlement_id` per venue.
    funding_ids: [FxHashSet<String>; 6],
    /// Stored deduplicated funding settlement records per venue (for window PnL decomposition).
    funding_settlements: [FxHashMap<String, FundingSettlement>; 6],
    /// Per-venue funding settlement backfill watermarks.
    funding_watermarks: [Option<VenueWatermark>; 6],
    /// Per-venue per-symbol FIFO inventory queue.
    fifo_lots: [FxHashMap<String, VecDeque<FifoLot>>; 6],
    /// Per-venue per-symbol realized trade PnL (enables exact single-symbol recompute on out-of-order fills).
    symbol_realized_pnl: [FxHashMap<String, Usd>; 6],
    /// Last applied FIFO `(settle_ts_ms, fill_id)` per `(venue, symbol)` for fast-path ordering check.
    last_fifo_order: [FxHashMap<String, (i64, String)>; 6],
    /// Per-venue pagination watermarks.
    watermarks: [Option<VenueWatermark>; 6],
    /// Per-pair PnL summaries.
    pair_pnls: FxHashMap<String, PairPnlSummary>,
    /// Global realized totals.
    realized_trade_pnl: Usd,
    pending: [FxHashMap<String, FillRecord>; 6],
    total_fees: Fee,
    total_funding: Usd,
    /// Recorded fee conflicts for audit.
    fee_conflicts: Vec<FeeConflictRecord>,
}

impl Ledger {
    pub fn new() -> Self {
        Self {
            fills: std::array::from_fn(|_| FxHashMap::default()),
            total_fill_count: 0,
            oid_fills_index: std::array::from_fn(|_| FxHashMap::default()),
            funding_ids: std::array::from_fn(|_| FxHashSet::default()),
            funding_settlements: std::array::from_fn(|_| FxHashMap::default()),
            funding_watermarks: std::array::from_fn(|_| None),
            fifo_lots: std::array::from_fn(|_| FxHashMap::default()),
            symbol_realized_pnl: std::array::from_fn(|_| FxHashMap::default()),
            last_fifo_order: std::array::from_fn(|_| FxHashMap::default()),
            watermarks: std::array::from_fn(|_| None),
            pair_pnls: FxHashMap::default(),
            realized_trade_pnl: Usd::ZERO,
            pending: Default::default(),
            total_fees: Usd::ZERO,
            total_funding: Usd::ZERO,
            fee_conflicts: Vec::new(),
        }
    }

    pub fn rebuild_from_storage(recovered: &RecoveredStorageState) -> Self {
        let mut ledger = Self::new();
        for wm in &recovered.watermarks {
            ledger.watermarks[wm.venue.idx()] = Some(wm.clone());
        }
        for fwm in &recovered.funding_watermarks {
            ledger.funding_watermarks[fwm.venue.idx()] = Some(fwm.clone());
        }
        let locks: FxHashSet<_> = recovered
            .reconcile_locks
            .iter()
            .map(|(key, _)| key.as_str())
            .collect();
        for fill in &recovered.fills {
            let mut fill = fill.clone();
            fill.normalize_ids();
            if !fill.fill_id.starts_with("exec:")
                && locks.contains(
                    crate::oms::SingleWriterOms::pending_key(fill.venue, &fill.fill_id).as_str(),
                )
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
            if !recovered.positions.is_empty() {
                checked.pair_id =
                    crate::oms::SingleWriterOms::funding_owner(recovered.positions.iter(), fs);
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
    /// from the final authoritative deduplicated fills in memory (never stale after fee upgrades!).
    pub fn fee_status_counts(&self) -> (usize, usize, usize) {
        let mut missing = 0usize;
        let mut confirmed_zero = 0usize;
        let mut reported = 0usize;
        for venue_map in &self.fills {
            for rec in venue_map.values() {
                match rec.fee_status {
                    FeeStatus::Missing => missing += 1,
                    FeeStatus::ConfirmedZero => confirmed_zero += 1,
                    FeeStatus::Reported(_) => reported += 1,
                }
            }
        }
        (missing, confirmed_zero, reported)
    }

    /// Atomically replace all prior OMS execution fills (`oms_exec`) for exact `(venue, client_order_id)`
    /// with exact trade-reconciled execution fills, recomputing BOTH already-closed FIFO realized PnL
    /// AND remaining open lot cost basis deterministically. Uses exact `client_order_id` equality
    /// (never substring/wildcard prefix matching!).
    pub(crate) fn replace_order_execution_fills(
        &mut self,
        venue: Venue,
        client_order_id: &str,
        new_fills: Vec<FillRecord>,
    ) {
        let vi = venue.idx();
        let old_keys: Vec<String> = self.fills[vi]
            .iter()
            .filter(|(k, rec)| {
                k.starts_with("exec:") && rec.client_order_id.as_deref() == Some(client_order_id)
            })
            .map(|(k, _)| k.clone())
            .collect();

        let mut affected_symbols: FxHashSet<String> = FxHashSet::default();
        for k in old_keys {
            if let Some(old_rec) = self.fills[vi].remove(&k) {
                self.total_fill_count = self.total_fill_count.saturating_sub(1);
                let old_fee = old_rec.fee_status.fee_usd_or_zero();
                if !old_fee.is_zero() {
                    self.total_fees -= old_fee;
                }
                if let Some(ref oid) = old_rec.exchange_order_id {
                    if let Some(list) = self.oid_fills_index[vi].get_mut(oid) {
                        list.retain(|fid| fid != &k);
                        if list.is_empty() {
                            self.oid_fills_index[vi].remove(oid);
                        }
                    }
                }
                self.fee_conflicts
                    .retain(|c| !(c.venue == venue && c.fill_id == k));
                affected_symbols.insert(old_rec.symbol);
            }
        }

        for nf in new_fills {
            affected_symbols.insert(nf.symbol.clone());
            self.apply_fill_in_memory(nf);
        }

        for sym in affected_symbols {
            self.recompute_fifo_for_venue_symbol(venue, &sym);
        }
        self.recompute_all_pair_summaries();
    }

    #[inline]
    pub(crate) fn publish_pending(&mut self, mut f: FillRecord) {
        f.normalize_ids();
        self.pending[f.venue.idx()].insert(f.fill_id.clone(), f);
    }
    pub(crate) fn take_pending(&mut self, v: Venue, id: &str) -> Option<FillRecord> {
        self.pending[v.idx()].remove(id)
    }
    /// Remove a previously held raw/pending fill in memory (when superseded by an OMS execution lot)
    /// without reloading all SQLite tables.
    pub(crate) fn discard_raw_or_pending(&mut self, v: Venue, id: &str) {
        let vi = v.idx();
        self.pending[vi].remove(id);
        if let Some(old_rec) = self.fills[vi].remove(id) {
            self.total_fill_count = self.total_fill_count.saturating_sub(1);
            let old_fee = old_rec.fee_status.fee_usd_or_zero();
            if !old_fee.is_zero() {
                self.total_fees -= old_fee;
            }
            if let Some(ref oid) = old_rec.exchange_order_id {
                if let Some(list) = self.oid_fills_index[vi].get_mut(oid) {
                    list.retain(|fid| fid != id);
                    if list.is_empty() {
                        self.oid_fills_index[vi].remove(oid);
                    }
                }
            }
            self.fee_conflicts
                .retain(|c| !(c.venue == v && c.fill_id == id));
            self.recompute_fifo_for_venue_symbol(v, &old_rec.symbol);
            self.recompute_all_pair_summaries();
        }
    }
    pub(crate) fn pending_fills(&self) -> impl Iterator<Item = &FillRecord> {
        self.pending.iter().flat_map(|m| m.values())
    }

    pub(crate) fn is_pending(&self, v: Venue, id: &str) -> bool {
        self.pending[v.idx()].contains_key(id)
    }
    pub fn pending_count(&self) -> usize {
        self.pending.iter().map(|x| x.len()).sum()
    }
    pub(crate) fn venue_pending(&self, v: Venue) -> bool {
        !self.pending[v.idx()].is_empty()
    }
    pub fn get_fill(&self, venue: Venue, fill_id: &str) -> Option<&FillRecord> {
        self.fills[venue.idx()]
            .get(fill_id)
            .or_else(|| self.pending[venue.idx()].get(fill_id))
    }

    pub fn fills(&self) -> Vec<&FillRecord> {
        let mut out: Vec<&FillRecord> = self.fills.iter().flat_map(|m| m.values()).collect();
        out.sort_by(|a, b| {
            (a.venue, a.settle_ts_ms, a.fill_id.as_str()).cmp(&(
                b.venue,
                b.settle_ts_ms,
                b.fill_id.as_str(),
            ))
        });
        out
    }

    #[inline]
    pub fn watermark(&self, venue: Venue) -> Option<&VenueWatermark> {
        self.watermarks[venue.idx()].as_ref()
    }

    #[inline]
    pub fn funding_watermark(&self, venue: Venue) -> Option<&VenueWatermark> {
        self.funding_watermarks[venue.idx()].as_ref()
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
        let vi = wm.venue.idx();
        self.funding_watermarks[vi] = Some(wm);
    }

    pub fn funding_settlements(&self) -> Vec<&FundingSettlement> {
        let mut out: Vec<&FundingSettlement> = self
            .funding_settlements
            .iter()
            .flat_map(|m| m.values())
            .collect();
        out.sort_by(|a, b| {
            (a.venue, a.settle_ts_ms, a.settlement_id.as_str()).cmp(&(
                b.venue,
                b.settle_ts_ms,
                b.settlement_id.as_str(),
            ))
        });
        out
    }

    /// Compute an exact, non-overlapping PnL report strictly scoped to `[window_start_ms, window_end_ms]`.
    ///
    /// - Replays full FIFO lots chronologically so positions carried into the window keep exact
    ///   entry basis, while accumulating `window_realized_trade_pnl` ONLY from fills settled inside
    ///   `[window_start_ms, window_end_ms]` (historical cumulative realized PnL is strictly excluded).
    /// - Computes `unrealized_pnl_delta = end_unrealized_pnl - start_unrealized_pnl`.
    /// - Sums deduplicated funding settlements inside `[window_start_ms, window_end_ms]`.
    /// - Sums deduplicated fees inside `[window_start_ms, window_end_ms]` once and flags
    ///   `fee_verification_pending = true` if any fill in the window has `FeeStatus::Missing`.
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

        for vi in 0..6 {
            let mut by_sym: FxHashMap<&str, Vec<&FillRecord>> = FxHashMap::default();
            for rec in self.fills[vi].values() {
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
        for vi in 0..6 {
            for fs in self.funding_settlements[vi].values() {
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
    pub fn has_funding_settlement(&self, venue: Venue, settlement_id: &str) -> bool {
        self.funding_ids[venue.idx()].contains(settlement_id)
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
        venue: Venue,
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
            c.venue == venue
                && c.fill_id == fill_id
                && norm(c.prev_fee) == prev_n
                && norm(c.incoming_fee) == inc_n
        })
    }

    /// Operator resolution for an external fill fee conflict: commits the accepted fee to SQLite,
    /// updates in-memory totals/summaries, and removes prior conflict records for `(venue, fill_id)`.
    pub fn resolve_fee_conflict(
        &mut self,
        storage: &mut Storage,
        venue: Venue,
        fill_id: &str,
        accepted_fee: FeeStatus,
        now_ms: i64,
    ) -> Result<bool, CoreError> {
        let vi = venue.idx();
        let Some(orig) = self.fills[vi].get(fill_id).cloned() else {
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
        let detail = format!("{venue}:{fill_id} accepted_fee={norm_fee:?}");
        batch
            .risk_events
            .push(("LEDGER_FEE_CONFLICT_RESOLVED", detail.as_str(), now_ms));
        storage.commit_batch(&batch)?;

        let old_fee = orig.fee_status.fee_usd_or_zero();
        let new_fee = updated.fee_status.fee_usd_or_zero();
        self.total_fees += new_fee - old_fee;
        self.fills[vi].insert(fill_id.to_string(), updated);
        self.fee_conflicts
            .retain(|c| !(c.venue == venue && c.fill_id == fill_id));
        self.recompute_all_pair_summaries();
        Ok(true)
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
        a.symbol == b.symbol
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

        let vi = fill.venue.idx();
        if self
            .get_fill(fill.venue, &fill.fill_id)
            .is_some_and(|prev| !Self::compatible(prev, &fill))
        {
            return Err(CoreError::InvariantViolation(
                "conflicting fill identity".into(),
            ));
        }
        let staged = Self::stage_fill(self.fills[vi].get(fill.fill_id.as_str()), fill.clone());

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
            // CRITICAL P1-7: Commit to SQLite BEFORE publishing in memory!
            storage.commit_batch(&batch)?;
        }

        let (res, _) = self.apply_fill_in_memory(fill);
        Ok(res)
    }

    /// Commit-before-publish paginated fill ingestion with strict watermark & cursor safety.
    pub fn ingest_fills_page(
        &mut self,
        storage: &mut Storage,
        venue: Venue,
        page: FillPage,
        now_ms: i64,
    ) -> Result<FillPageIngestOutcome, CoreError> {
        let vi = venue.idx();
        let mut invalid_records = 0usize;
        let mut max_settle_ts = self.watermarks[vi]
            .as_ref()
            .map(|w| w.last_settle_ts_ms)
            .unwrap_or(0);

        // Stage all valid fills WITHOUT mutating `self` first (handles intra-page duplicates cleanly too).
        let mut staged_map: FxHashMap<String, StagedFill> = FxHashMap::default();
        let mut valid_inputs: Vec<FillRecord> = Vec::with_capacity(page.fills.len());
        let mut new_fee_conflict_ids: Vec<String> = Vec::new();
        let mut newly_quarantined_invalid: Vec<(String, String)> = Vec::new();

        for mut rec in page.fills {
            rec.normalize_ids();
            if rec.venue != venue || !Self::is_valid_fill_record(&rec) {
                if !rec.fill_id.trim().is_empty()
                    && storage.is_quarantined_invalid_fill_resolved(venue, &rec.fill_id)?
                {
                    continue;
                }
                invalid_records += 1;
                if !rec.fill_id.trim().is_empty() {
                    newly_quarantined_invalid.push((
                        rec.fill_id.clone(),
                        format!(
                            "invalid_fill_record:venue={}:sym={}:qty={}:px={}:ts={}",
                            rec.venue, rec.symbol, rec.qty, rec.price, rec.settle_ts_ms
                        ),
                    ));
                }
                continue;
            }
            if rec.backfill_ts_ms == 0 {
                rec.backfill_ts_ms = now_ms;
            }
            max_settle_ts = max_settle_ts.max(rec.settle_ts_ms);
            let prev = staged_map
                .get(rec.fill_id.as_str())
                .map(|s| &s.record)
                .or_else(|| self.fills[vi].get(rec.fill_id.as_str()));
            if prev.is_some_and(|p| !Self::compatible(p, &rec)) {
                if storage.is_quarantined_invalid_fill_resolved(venue, &rec.fill_id)? {
                    continue;
                }
                invalid_records += 1;
                newly_quarantined_invalid.push((
                    rec.fill_id.clone(),
                    format!("incompatible_duplicate_fill:{venue}:{}", rec.fill_id),
                ));
                continue;
            }
            let prev_fee_before = prev.map(|p| p.fee_status);
            let mut st = Self::stage_fill(prev, rec.clone());
            if st.fee_conflict {
                let already = prev_fee_before.is_some_and(|pf| {
                    self.has_recorded_fee_conflict(venue, &rec.fill_id, pf, rec.fee_status)
                });
                if already {
                    // Exact same conflict was already conservatively recorded on a prior poll:
                    // do not duplicate conflict records or hold the watermark indefinitely.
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
            storage.upsert_quarantined_invalid_fill(venue, fid, reason, now_ms)?;
        }

        let scan_cursor = storage.scan_cursor(venue)?;
        let pending = self.venue_pending(venue);
        let valid = !page.has_missing_fields
            && invalid_records == 0
            && !staged_map.values().any(|s| s.fee_conflict);
        let cursor_ok = match page.next_cursor.as_deref() {
            Some(token) if !token.trim().is_empty() => !storage.seen_cursor(venue, token)?,
            _ => false,
        };
        // A scan is evidence gathering only. Once ownership is established,
        // replay from the confirmed boundary before committing any new prefix.
        let scanning = pending || scan_cursor.is_some();
        let scan_step = if !scanning {
            None
        } else if !pending {
            // Pending trades on this venue are resolved: clear scan cursor and replay from watermark.
            Some(None)
        } else if !valid {
            // Malformed/invalid/conflicting page mid-scan: hold existing scan_cursor to retry in place.
            None
        } else if cursor_ok && page.has_more {
            let token = page.next_cursor.as_deref().unwrap();
            if !storage.scanned(venue, token)? {
                Some(Some(token.to_owned()))
            } else {
                // Cursor cycle during scan: reset scan cursor cleanly so next round restarts from watermark.
                Some(None)
            }
        } else {
            // Reached end of feed without resolving pending trades: clear scan cursor for next round.
            Some(None)
        };
        let all_already_ingested = staged_map.values().all(|s| !s.mutated);
        let same_cursor = page.next_cursor.is_some()
            && self.watermarks[vi]
                .as_ref()
                .is_some_and(|w| w.cursor == page.next_cursor);
        let terminal_none_cursor = !page.has_more && page.next_cursor.is_none();
        let can_advance_watermark = !scanning && valid && cursor_ok;
        let watermark_actually_progressed = can_advance_watermark;
        let complete = !scanning
            && !page.has_more
            && valid
            && (cursor_ok || terminal_none_cursor || (all_already_ingested && same_cursor));
        let new_wm = if watermark_actually_progressed {
            Some(VenueWatermark {
                venue,
                cursor: page.next_cursor,
                last_settle_ts_ms: max_settle_ts,
                updated_ms: now_ms,
            })
        } else {
            None
        };

        let mutated_records: Vec<&FillRecord> = staged_map
            .values()
            .filter(|s| s.mutated)
            .map(|s| &s.record)
            .collect();

        // CRITICAL P1-7: Commit fills + watermark atomically to SQLite BEFORE touching in-memory maps!
        let mut batch = AtomicWriteBatch::default();
        if !complete || storage.history_incomplete(venue)? {
            batch.history_state = Some((venue, !complete));
        }
        if let Some(ref step) = scan_step {
            batch.scan_step = Some((venue, step.as_deref()));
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
        if !can_advance_watermark
            && (page.has_missing_fields || invalid_records > 0 || page.has_more)
        {
            batch
                .risk_events
                .push(("WATERMARK_HELD_INCOMPLETE_PAGE", venue.as_str(), now_ms));
        }
        if batch.history_state.is_some()
            || batch.scan_step.is_some()
            || !batch.fills.is_empty()
            || batch.watermark.is_some()
            || !batch.risk_events.is_empty()
        {
            storage.commit_batch(&batch)?;
        }

        // DB commit succeeded -> NOW publish all staged fills & watermark into memory!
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
            self.watermarks[vi] = Some(wm);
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

    /// Late order attribution: idempotently bind fills sharing `(venue, exchange_order_id)` to
    /// `(client_order_id, pair_id)`, commit BEFORE publishing, and recompute per-pair gross PnL + fees!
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
        let vi = venue.idx();
        if exchange_order_id.trim().is_empty()
            || client_order_id.trim().is_empty()
            || pair_id.trim().is_empty()
        {
            return Err(CoreError::InvariantViolation("blank attribution ID".into()));
        }
        let Some(fill_ids) = self.oid_fills_index[vi].get(exchange_order_id).cloned() else {
            return Ok(0);
        };

        let single_fill = fill_ids.len() == 1;
        let mut staged_updates: Vec<(String, FillRecord, Fee, Option<FeeConflictRecord>)> =
            Vec::new();
        let mut affected_symbols: FxHashSet<String> = FxHashSet::default();

        for fid in &fill_ids {
            let Some(orig) = self.fills[vi].get(fid.as_str()) else {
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
                            venue,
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
            // Commit BEFORE mutating memory!
            storage.commit_batch(&batch)?;

            for (fid, rec, fee_delta, conflict_rec) in staged_updates {
                self.fills[vi].insert(fid, rec);
                if !fee_delta.is_zero() {
                    self.total_fees += fee_delta;
                }
                if let Some(c) = conflict_rec {
                    self.fee_conflicts.push(c);
                }
            }
            // Recompute per-pair gross trade PnL & fees deterministically across affected symbols!
            for sym in affected_symbols {
                self.recompute_fifo_for_venue_symbol(venue, &sym);
            }
            self.recompute_all_pair_summaries();
        }

        Ok(fill_ids.len())
    }

    /// Ingest a deduplicated funding settlement and commit atomically.
    pub fn ingest_funding_settlement(
        &mut self,
        storage: &mut Storage,
        fs: FundingSettlement,
    ) -> Result<bool, CoreError> {
        if !Self::is_valid_funding_settlement(&fs) {
            return Err(CoreError::InvariantViolation(format!(
                "invalid funding settlement: id='{}' sym='{}' settle_ts={}",
                fs.settlement_id, fs.symbol, fs.settle_ts_ms
            )));
        }
        let vi = fs.venue.idx();
        if self.funding_ids[vi].contains(fs.settlement_id.as_str()) {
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
        let vi = fs.venue.idx();
        if self.funding_ids[vi].contains(fs.settlement_id.as_str()) {
            return false;
        }
        self.apply_funding_in_memory(fs);
        true
    }

    fn apply_funding_in_memory(&mut self, fs: &FundingSettlement) {
        let vi = fs.venue.idx();
        if !self.funding_ids[vi].insert(fs.settlement_id.clone()) {
            return;
        }
        self.funding_settlements[vi].insert(fs.settlement_id.clone(), fs.clone());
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
        let vi = fill.venue.idx();

        if let Some(existing) = self.fills[vi].get_mut(fill.fill_id.as_str()) {
            let prev_fee = existing.fee_status;
            let (merged_fee, fee_delta, fee_conflict) =
                Self::merge_fill_fee(prev_fee, fill.fee_status);

            let mut mutated = merged_fee != prev_fee || fee_conflict;
            existing.fee_status = merged_fee;

            if existing.client_order_id.is_none() && fill.client_order_id.is_some() {
                existing.client_order_id = fill.client_order_id.clone();
                mutated = true;
            }
            // CRITICAL P1-8: Maintain `oid_fills_index` when `exchange_order_id` arrives late!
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
                let entry = self.oid_fills_index[vi].entry(oid).or_default();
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
                self.recompute_fifo_for_venue_symbol(fill.venue, &sym_clone);
                self.recompute_all_pair_summaries();
            }
            if fee_conflict {
                let already = self.has_recorded_fee_conflict(
                    fill.venue,
                    &fill.fill_id,
                    prev_fee,
                    fill.fee_status,
                );
                if !already {
                    self.fee_conflicts.push(FeeConflictRecord {
                        venue: fill.venue,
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

        if let FeeStatus::Reported(v) = fill.fee_status {
            if v.is_zero() {
                fill.fee_status = FeeStatus::ConfirmedZero;
            }
        }

        let venue = fill.venue;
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
                let entry = self.oid_fills_index[vi].entry(oid.clone()).or_default();
                if !entry.iter().any(|x| x == &fid) {
                    entry.push(fid.clone());
                }
            }
        }

        // Check whether this fill arrives in chronological `(settle_ts_ms, fill_id)` order!
        let in_order = match self.last_fifo_order[vi].get(sym.as_str()) {
            None => true,
            Some((last_ts, last_fid)) => {
                settle_ts > *last_ts || (settle_ts == *last_ts && fid.as_str() >= last_fid.as_str())
            }
        };

        self.fills[vi].insert(fid.clone(), fill);
        self.total_fill_count += 1;

        let realized_delta = if in_order {
            let d = self.apply_fifo_step(venue, &sym, side, qty, price);
            self.realized_trade_pnl += d;
            *self.symbol_realized_pnl[vi]
                .entry(sym.clone())
                .or_insert(Usd::ZERO) += d;
            self.last_fifo_order[vi].insert(sym.clone(), (settle_ts, fid));
            if let Some(ref pid) = pair_id_opt {
                let entry = self.pair_pnls.entry(pid.clone()).or_default();
                entry.gross_trade_pnl += d;
                entry.total_fees += fee_delta;
            }
            d
        } else {
            // CRITICAL P1-8: Out-of-order fill arrived -> deterministically rebuild FIFO sorted by
            // `(settle_ts_ms ASC, fill_id ASC)` so live PnL ALWAYS converges with post-restart rebuild!
            let prev_total = self.realized_trade_pnl;
            self.recompute_fifo_for_venue_symbol(venue, &sym);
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
        venue: Venue,
        symbol: &str,
        side: Side,
        qty: Qty,
        price: Price,
    ) -> Usd {
        let vi = venue.idx();
        let queue = if let Some(q) = self.fifo_lots[vi].get_mut(symbol) {
            q
        } else {
            self.fifo_lots[vi].entry(symbol.to_string()).or_default()
        };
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

    /// Deterministically recompute FIFO lots and realized trade PnL for `(venue, symbol)`
    /// strictly ordered by `(settle_ts_ms ASC, fill_id ASC)` matching SQLite recovery order!
    fn recompute_fifo_for_venue_symbol(&mut self, venue: Venue, symbol: &str) {
        let vi = venue.idx();
        let mut sym_fills: Vec<(i64, String, Side, Qty, Price)> = self.fills[vi]
            .values()
            .filter(|f| f.symbol == symbol)
            .map(|f| (f.settle_ts_ms, f.fill_id.clone(), f.side, f.qty, f.price))
            .collect();
        sym_fills.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));

        let old_sym_pnl = self.symbol_realized_pnl[vi]
            .get(symbol)
            .copied()
            .unwrap_or(Usd::ZERO);
        self.fifo_lots[vi].remove(symbol);

        let mut new_sym_pnl = Usd::ZERO;
        let mut last_ord: Option<(i64, String)> = None;
        for (ts, fid, side, qty, price) in sym_fills {
            new_sym_pnl += self.apply_fifo_step(venue, symbol, side, qty, price);
            last_ord = Some((ts, fid));
        }

        self.symbol_realized_pnl[vi].insert(symbol.to_string(), new_sym_pnl);
        if let Some(lo) = last_ord {
            self.last_fifo_order[vi].insert(symbol.to_string(), lo);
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

        for vi in 0..6 {
            let mut by_sym: FxHashMap<&str, Vec<&FillRecord>> = FxHashMap::default();
            for rec in self.fills[vi].values() {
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
            venue,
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
                venue: Venue::Bulk,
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
