//! Market state, per-symbol / per-venue feed disconnect tracking, and abnormal book quarantine.
//!
//! Optimized for HFT hot paths:
//! - Per-venue fixed-size `[FxHashMap<String, T>; 6]` arrays indexed by `venue.idx()` eliminate
//!   heap `String` allocations on every `&str` symbol lookup.
//! - `[bool; 6]` stack flags for venue disconnects eliminate hash lookups.
//! - Cached `known_symbols` list eliminates per-tick symbol discovery/sorting in strategies.

use crate::fixed::{Bps, Price, Qty, Usd};
use crate::model::{BookSnapshot, FundingSnapshot, Side, Venue};
use rustc_hash::{FxHashMap, FxHashSet};

/// Configuration for market freshness and anomaly quarantine.
#[derive(Debug, Clone)]
pub struct MarketConfig {
    pub stale_book_ms: i64,
    pub stale_funding_ms: i64,
    /// Single-tick mid jump threshold triggering immediate anomaly quarantine (e.g. 150 bps).
    pub max_tick_jump_bps: Bps,
    /// Maximum allowed divergence between book mid and fresh `mark_px` (e.g. 100 bps).
    pub max_mark_divergence_bps: Bps,
    /// Consecutive healthy ticks aligned with fresh `mark_px` required before lifting quarantine.
    pub unquarantine_confirm_ticks: u32,
}

impl Default for MarketConfig {
    fn default() -> Self {
        Self {
            stale_book_ms: 5_000,
            stale_funding_ms: 60_000,
            max_tick_jump_bps: Bps::from_int(150),
            max_mark_divergence_bps: Bps::from_int(100),
            unquarantine_confirm_ticks: 2,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuarantineRecord {
    pub reason: String,
    pub quarantined_ms: i64,
    pub healthy_ticks: u32,
    pub awaiting_mark_ticks: u32,
}

/// Reason why a `(venue, symbol)` book cannot currently be used.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BookUnavailableReason {
    VenueDisconnected,
    SymbolDisconnected,
    MissingBook,
    StaleBook,
    Quarantined(String),
}

/// Deterministic single-writer market data store with zero-allocation hot-path lookups.
#[derive(Debug, Clone)]
pub struct MarketState {
    pub cfg: MarketConfig,
    books: [FxHashMap<String, BookSnapshot>; 6],
    fundings: [FxHashMap<String, FundingSnapshot>; 6],
    disconnected_venues: [bool; 6],
    venue_cutoff: [i64; 6],
    symbol_cutoff: [FxHashMap<String, i64>; 6],
    disconnected_symbols: [FxHashSet<String>; 6],
    quarantined: [FxHashMap<String, QuarantineRecord>; 6],
    known_symbols: Vec<String>,
    known_symbol_set: FxHashSet<String>,
}

impl MarketState {
    pub fn new(cfg: MarketConfig) -> Self {
        Self {
            cfg,
            books: std::array::from_fn(|_| FxHashMap::default()),
            fundings: std::array::from_fn(|_| FxHashMap::default()),
            disconnected_venues: [false; 6],
            venue_cutoff: [0; 6],
            symbol_cutoff: std::array::from_fn(|_| FxHashMap::default()),
            disconnected_symbols: std::array::from_fn(|_| FxHashSet::default()),
            quarantined: std::array::from_fn(|_| FxHashMap::default()),
            known_symbols: Vec::with_capacity(64),
            known_symbol_set: FxHashSet::default(),
        }
    }

    #[inline]
    pub fn disconnect_at(&mut self, venue: Venue, symbol: Option<&str>, ts_ms: i64) {
        let vi = venue.idx();
        if let Some(sym) = symbol {
            let t = self.symbol_cutoff[vi].entry(sym.to_owned()).or_default();
            *t = (*t).max(ts_ms);
            self.on_symbol_disconnect(venue, sym);
        } else {
            self.venue_cutoff[vi] = self.venue_cutoff[vi].max(ts_ms);
            self.on_venue_disconnect(venue);
        }
    }
    pub fn known_symbols(&self) -> &[String] {
        &self.known_symbols
    }

    /// Ingest a book update, enforcing sequence monotonicity, clearing symbol disconnect if fresh,
    /// and running anomaly/mark divergence checks.
    /// Returns `Some(reason)` if this update triggered or kept an anomaly quarantine.
    pub fn on_book(&mut self, book: BookSnapshot) -> Option<String> {
        let vi = book.venue.idx();
        let sym = book.symbol.as_str();

        if book.recv_ms <= self.venue_cutoff[vi].max(*self.symbol_cutoff[vi].get(sym).unwrap_or(&0))
        {
            return None;
        }
        // Sequence regression guard: ignore stale out-of-order packets with strictly older seq!
        if let Some(prev) = self.books[vi].get(sym) {
            if book.recv_ms < prev.recv_ms || (prev.seq > 0 && book.seq <= prev.seq) {
                return self.quarantined[vi].get(sym).map(|q| q.reason.clone());
            }
        }

        self.disconnected_venues[vi] = false;
        if !self.disconnected_symbols[vi].is_empty() {
            self.disconnected_symbols[vi].remove(sym);
        }
        if !self.known_symbol_set.contains(sym) {
            self.known_symbol_set.insert(book.symbol.clone());
            self.known_symbols.push(book.symbol.clone());
            self.known_symbols.sort();
        }

        let new_mid = book.mid();
        let prev_fresh_mid = self.books[vi].get(sym).and_then(|b| {
            if book.recv_ms.saturating_sub(b.recv_ms) <= self.cfg.stale_book_ms {
                b.mid()
            } else {
                None
            }
        });

        // Check fresh mark_px divergence if available (zero heap allocation!).
        let max_funding_age = self.cfg.stale_funding_ms.max(0) as u64;
        let fresh_mark = self.fundings[vi].get(sym).and_then(|f| {
            if f.mark_px.is_positive() && book.recv_ms.abs_diff(f.recv_ms) <= max_funding_age {
                Some(f.mark_px)
            } else {
                None
            }
        });

        let mut anomaly_reason: Option<String> = None;

        if let Some(mid) = new_mid {
            if let Some(prev) = prev_fresh_mid {
                if let Some(jump) = mid.bps_diff_from(prev) {
                    if jump.abs() >= self.cfg.max_tick_jump_bps {
                        anomaly_reason =
                            Some(format!("BASIS_JUMP:tick_jump_bps={:.2}", jump.to_f64()));
                    }
                }
            }
            if anomaly_reason.is_none() {
                if let Some(mark) = fresh_mark {
                    if let Some(div) = mid.bps_diff_from(mark) {
                        if div.abs() >= self.cfg.max_mark_divergence_bps {
                            anomaly_reason = Some(format!(
                                "MARK_DIVERGENCE:book_vs_mark_bps={:.2}",
                                div.to_f64()
                            ));
                        }
                    }
                }
            }
        } else {
            anomaly_reason = Some("INVALID_OR_CROSSED_BOOK".into());
        }

        let result_reason = if let Some(reason) = anomaly_reason {
            self.quarantined[vi].insert(
                book.symbol.clone(),
                QuarantineRecord {
                    reason: reason.clone(),
                    quarantined_ms: book.recv_ms,
                    healthy_ticks: 0,
                    awaiting_mark_ticks: 0,
                },
            );
            Some(reason)
        } else if !self.quarantined[vi].is_empty() {
            if let Some(qrec) = self.quarantined[vi].get_mut(sym) {
                // CRITICAL: Require a fresh `mark_px` confirming convergence before lifting quarantine!
                // Never unquarantine blindly without fresh `mark_px`.
                match (new_mid, fresh_mark) {
                    (Some(mid), Some(mark))
                        if mid
                            .bps_diff_from(mark)
                            .map(|d| d.abs() < self.cfg.max_mark_divergence_bps)
                            .unwrap_or(false) =>
                    {
                        qrec.healthy_ticks = qrec
                            .healthy_ticks
                            .saturating_add(qrec.awaiting_mark_ticks)
                            .saturating_add(1);
                        qrec.awaiting_mark_ticks = 0;
                        if qrec.healthy_ticks >= self.cfg.unquarantine_confirm_ticks {
                            self.quarantined[vi].remove(sym);
                            None
                        } else {
                            Some(qrec.reason.clone())
                        }
                    }
                    (Some(_), None) => {
                        qrec.awaiting_mark_ticks = qrec.awaiting_mark_ticks.saturating_add(1);
                        Some(qrec.reason.clone())
                    }
                    _ => {
                        qrec.healthy_ticks = 0;
                        qrec.awaiting_mark_ticks = 0;
                        Some(qrec.reason.clone())
                    }
                }
            } else {
                None
            }
        } else {
            None
        };

        // If the book itself is structurally invalid (empty side / zero qty / crossed), evict any
        // cached dirty book immediately while keeping quarantine active until clean snapshots arrive.
        if new_mid.is_none() {
            self.books[vi].remove(sym);
            return result_reason;
        }

        // Update in place if symbol already exists to avoid reallocating key String!
        if let Some(existing) = self.books[vi].get_mut(sym) {
            *existing = book;
        } else {
            let key = book.symbol.clone();
            self.books[vi].insert(key, book);
        }
        result_reason
    }

    /// Ingest a funding/mark update, enforcing sequence monotonicity and re-checking book vs fresh `mark_px`.
    pub fn on_funding(&mut self, funding: FundingSnapshot) -> Option<String> {
        let vi = funding.venue.idx();
        if funding.recv_ms
            <= self.venue_cutoff[vi].max(*self.symbol_cutoff[vi].get(&funding.symbol).unwrap_or(&0))
        {
            return None;
        }
        if let Some(prev) = self.fundings[vi].get(funding.symbol.as_str()) {
            if funding.recv_ms < prev.recv_ms || (prev.seq > 0 && funding.seq <= prev.seq) {
                return self.quarantined[vi]
                    .get(funding.symbol.as_str())
                    .map(|q| q.reason.clone());
            }
        }
        let mark_px = funding.mark_px;
        let recv_ms = funding.recv_ms;

        if !self.known_symbol_set.contains(funding.symbol.as_str()) {
            self.known_symbol_set.insert(funding.symbol.clone());
            self.known_symbols.push(funding.symbol.clone());
            self.known_symbols.sort();
        }

        let sym_key = funding.symbol.clone();
        if let Some(existing) = self.fundings[vi].get_mut(funding.symbol.as_str()) {
            *existing = funding;
        } else {
            self.fundings[vi].insert(sym_key.clone(), funding);
        }

        if mark_px.is_positive() {
            if let Some(book) = self.books[vi].get(sym_key.as_str()) {
                let book_fresh =
                    recv_ms.abs_diff(book.recv_ms) <= self.cfg.stale_book_ms.max(0) as u64;
                if book_fresh {
                    if let Some(book_mid) = book.mid() {
                        if let Some(div) = book_mid.bps_diff_from(mark_px) {
                            if div.abs() >= self.cfg.max_mark_divergence_bps {
                                let reason =
                                    format!("MARK_DIVERGENCE:book_vs_mark_bps={:.2}", div.to_f64());
                                self.quarantined[vi].insert(
                                    sym_key,
                                    QuarantineRecord {
                                        reason: reason.clone(),
                                        quarantined_ms: recv_ms,
                                        healthy_ticks: 0,
                                        awaiting_mark_ticks: 0,
                                    },
                                );
                                return Some(reason);
                            } else if let Some(qrec) =
                                self.quarantined[vi].get_mut(sym_key.as_str())
                            {
                                if qrec.awaiting_mark_ticks > 0 {
                                    qrec.healthy_ticks =
                                        qrec.healthy_ticks.saturating_add(qrec.awaiting_mark_ticks);
                                    qrec.awaiting_mark_ticks = 0;
                                    if qrec.healthy_ticks >= self.cfg.unquarantine_confirm_ticks {
                                        self.quarantined[vi].remove(sym_key.as_str());
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        None
    }

    /// Reset upstream gateway sequence watermarks across all venues upon UDS/TCP gateway restart.
    /// Evicts cached books/fundings so a restarted gateway beginning at `seq = 1` is accepted cleanly
    /// without reusing stale pre-restart quotes.
    pub fn on_gateway_epoch_reset(&mut self, ts_ms: i64) {
        for v in Venue::ALL {
            self.disconnect_at(v, None, ts_ms);
        }
    }

    /// Venue disconnect: mark venue disconnected AND clear all cached books/fundings on this venue
    /// so reconnecting or receiving a single symbol update can NEVER reuse stale pre-disconnect caches!
    #[inline]
    pub fn on_venue_disconnect(&mut self, venue: Venue) {
        let vi = venue.idx();
        self.disconnected_venues[vi] = true;
        self.books[vi].clear();
        self.fundings[vi].clear();
    }

    #[inline]
    pub fn on_venue_reconnect(&mut self, venue: Venue) {
        self.disconnected_venues[venue.idx()] = false;
    }

    /// Symbol disconnect / bad-book invalidation: isolate target symbol, evict its dirty cached
    /// book & funding (resetting seq watermark so fresh resubscribed snapshots recover cleanly),
    /// while preserving any active anomaly quarantine (resetting confirmation counters to 0) so
    /// a flapping feed can NEVER exit quarantine without fresh mark-price confirmation!
    #[inline]
    pub fn on_symbol_disconnect(&mut self, venue: Venue, symbol: &str) {
        let vi = venue.idx();
        self.disconnected_symbols[vi].insert(symbol.to_string());
        self.books[vi].remove(symbol);
        self.fundings[vi].remove(symbol);
        if let Some(qrec) = self.quarantined[vi].get_mut(symbol) {
            qrec.healthy_ticks = 0;
            qrec.awaiting_mark_ticks = 0;
        }
    }

    #[inline]
    pub fn is_venue_disconnected(&self, venue: Venue) -> bool {
        self.disconnected_venues[venue.idx()]
    }

    #[inline]
    pub fn is_symbol_disconnected(&self, venue: Venue, symbol: &str) -> bool {
        let vi = venue.idx();
        self.disconnected_venues[vi]
            || (!self.disconnected_symbols[vi].is_empty()
                && self.disconnected_symbols[vi].contains(symbol))
    }

    #[inline]
    pub fn is_quarantined(&self, venue: Venue, symbol: &str) -> bool {
        let vi = venue.idx();
        !self.quarantined[vi].is_empty() && self.quarantined[vi].contains_key(symbol)
    }

    #[inline]
    pub fn quarantine_reason(&self, venue: Venue, symbol: &str) -> Option<&str> {
        self.quarantined[venue.idx()]
            .get(symbol)
            .map(|q| q.reason.as_str())
    }

    /// Zero-allocation hot-path book usability check.
    #[inline]
    pub fn check_book_usable(
        &self,
        venue: Venue,
        symbol: &str,
        now_ms: i64,
    ) -> Result<&BookSnapshot, BookUnavailableReason> {
        let vi = venue.idx();
        if self.disconnected_venues[vi] {
            return Err(BookUnavailableReason::VenueDisconnected);
        }
        if !self.disconnected_symbols[vi].is_empty()
            && self.disconnected_symbols[vi].contains(symbol)
        {
            return Err(BookUnavailableReason::SymbolDisconnected);
        }
        if !self.quarantined[vi].is_empty() {
            if let Some(q) = self.quarantined[vi].get(symbol) {
                return Err(BookUnavailableReason::Quarantined(q.reason.clone()));
            }
        }
        let book = self.books[vi]
            .get(symbol)
            .ok_or(BookUnavailableReason::MissingBook)?;
        if now_ms < book.recv_ms || now_ms.saturating_sub(book.recv_ms) > self.cfg.stale_book_ms {
            return Err(BookUnavailableReason::StaleBook);
        }
        Ok(book)
    }

    /// Strict zero-allocation valuation price for Risk/PnL mark-to-market.
    /// Returns `None` if disconnected, stale, or quarantined (NEVER fabricates a price!).
    #[inline]
    pub fn valuation_price(&self, venue: Venue, symbol: &str, now_ms: i64) -> Option<Price> {
        self.valuation_sample(venue, symbol, now_ms).map(|(_, px)| px)
    }

    pub(crate) fn valuation_sample(
        &self, venue: Venue, symbol: &str, now_ms: i64,
    ) -> Option<(i64, Price)> {
        if let Ok(book) = self.check_book_usable(venue, symbol, now_ms) {
            return book.mid().map(|px| (book.recv_ms, px));
        }
        if !self.is_symbol_disconnected(venue, symbol) && !self.is_quarantined(venue, symbol) {
            if let Some(f) = self.fundings[venue.idx()].get(symbol) {
                if f.mark_px.is_positive()
                    && f.recv_ms <= now_ms
                    && now_ms.saturating_sub(f.recv_ms) <= self.cfg.stale_funding_ms
                {
                    return Some((f.recv_ms, f.mark_px));
                }
            }
        }
        None
    }

    #[inline]
    pub fn funding(&self, venue: Venue, symbol: &str) -> Option<&FundingSnapshot> {
        self.fundings[venue.idx()].get(symbol)
    }

    /// Freshness-enforced funding lookup (`now_ms - recv_ms <= stale_funding_ms`).
    #[inline]
    pub fn funding_fresh(
        &self,
        venue: Venue,
        symbol: &str,
        now_ms: i64,
    ) -> Option<&FundingSnapshot> {
        let vi = venue.idx();
        if self.disconnected_venues[vi]
            || (!self.disconnected_symbols[vi].is_empty()
                && self.disconnected_symbols[vi].contains(symbol))
        {
            return None;
        }
        let f = self.fundings[vi].get(symbol)?;
        if now_ms < f.recv_ms || now_ms.saturating_sub(f.recv_ms) > self.cfg.stale_funding_ms {
            return None;
        }
        Some(f)
    }

    #[inline]
    pub fn book_raw(&self, venue: Venue, symbol: &str) -> Option<&BookSnapshot> {
        self.books[venue.idx()].get(symbol)
    }

    /// Exact venue step size ONLY when explicitly provided by contract metadata (never fabricates).
    #[inline]
    pub fn known_step_size(&self, venue: Venue, symbol: &str) -> Option<Qty> {
        self.fundings[venue.idx()]
            .get(symbol)
            .map(|f| f.step_size)
            .filter(|q| q.is_positive())
    }

    /// Exact venue tick size ONLY when explicitly provided by contract metadata (never fabricates).
    #[inline]
    pub fn known_tick_size(&self, venue: Venue, symbol: &str) -> Option<Price> {
        self.fundings[venue.idx()]
            .get(symbol)
            .map(|f| f.tick_size)
            .filter(|p| p.is_positive())
    }

    #[inline]
    pub fn known_min_qty(&self, venue: Venue, symbol: &str) -> Option<Qty> {
        self.fundings[venue.idx()]
            .get(symbol)
            .map(|f| f.min_qty)
            .filter(|q| q.is_positive())
    }

    #[inline]
    pub fn known_min_notional(&self, venue: Venue, symbol: &str) -> Option<Usd> {
        self.fundings[venue.idx()]
            .get(symbol)
            .map(|f| f.min_notional)
            .filter(|n| n.is_positive())
    }

    /// Quantize a slippage-shifted Taker limit price onto the venue's tick grid (when known)
    /// without exceeding the slippage cap while staying marketable at `ref_bbo`.
    #[inline]
    pub fn quantize_taker_limit_px(
        &self,
        venue: Venue,
        symbol: &str,
        side: Side,
        ref_bbo: Price,
        raw_limit: Price,
    ) -> Price {
        let Some(tick) = self.known_tick_size(venue, symbol) else {
            return raw_limit;
        };
        match side {
            Side::Buy => raw_limit
                .quantize_floor(tick)
                .max(ref_bbo.quantize_ceil(tick)),
            Side::Sell => raw_limit
                .quantize_ceil(tick)
                .min(ref_bbo.quantize_floor(tick)),
        }
    }

    #[inline]
    pub fn step_size(&self, venue: Venue, symbol: &str) -> Qty {
        self.known_step_size(venue, symbol)
            .unwrap_or_else(|| Qty::from_f64_lossy(0.01).unwrap())
    }

    #[inline]
    pub fn tick_size(&self, venue: Venue, symbol: &str) -> Price {
        self.known_tick_size(venue, symbol)
            .unwrap_or_else(|| Price::from_f64_lossy(0.01).unwrap())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixed::Rate;
    use crate::model::{AssetCategory, BookLevel};
    use smallvec::smallvec;

    fn mk_book(venue: Venue, sym: &str, mid: f64, ts: i64, seq: u64) -> BookSnapshot {
        BookSnapshot {
            venue,
            symbol: sym.into(),
            bids: smallvec![BookLevel {
                price: Price::from_f64_lossy(mid - 0.01).unwrap(),
                qty: Qty::from_int(100).unwrap()
            }],
            asks: smallvec![BookLevel {
                price: Price::from_f64_lossy(mid + 0.01).unwrap(),
                qty: Qty::from_int(100).unwrap()
            }],
            recv_ms: ts,
            seq,
        }
    }

    fn mk_funding(venue: Venue, sym: &str, mark: f64, ts: i64) -> FundingSnapshot {
        FundingSnapshot {
            venue,
            symbol: sym.into(),
            category: AssetCategory::Crypto,
            rate_1h: Rate::ZERO,
            mark_px: Price::from_f64_lossy(mark).unwrap(),
            index_px: Price::from_f64_lossy(mark).unwrap(),
            tick_size: Price::from_f64_lossy(0.01).unwrap(),
            step_size: Qty::from_f64_lossy(0.1).unwrap(),
            min_qty: Qty::from_f64_lossy(0.1).unwrap(),
            min_notional: crate::fixed::Usd::from_dollars(10),
            recv_ms: ts,
            seq: 1,
        }
    }

    #[test]
    fn abnormal_jump_quarantines_and_never_unquarantines_while_diverging_from_fresh_mark() {
        let mut mkt = MarketState::new(MarketConfig::default());
        let t0 = 1_700_000_000_000i64;
        mkt.on_funding(mk_funding(Venue::Bulk, "MON", 10.0, t0));
        assert!(mkt
            .on_book(mk_book(Venue::Bulk, "MON", 10.0, t0, 1))
            .is_none());
        assert!(mkt.check_book_usable(Venue::Bulk, "MON", t0).is_ok());

        let q = mkt.on_book(mk_book(Venue::Bulk, "MON", 10.50, t0 + 100, 2));
        assert!(q.is_some());
        assert!(mkt.is_quarantined(Venue::Bulk, "MON"));
        assert!(mkt.valuation_price(Venue::Bulk, "MON", t0 + 100).is_none());

        for i in 1..=5 {
            mkt.on_funding(mk_funding(Venue::Bulk, "MON", 10.0, t0 + 100 + i * 200));
            let res = mkt.on_book(mk_book(
                Venue::Bulk,
                "MON",
                10.50,
                t0 + 100 + i * 200,
                2 + i as u64,
            ));
            assert!(res.is_some());
            assert!(mkt.is_quarantined(Venue::Bulk, "MON"));
        }

        mkt.on_book(mk_book(Venue::Bulk, "MON", 10.02, t0 + 2_000, 10));
        mkt.on_book(mk_book(Venue::Bulk, "MON", 10.02, t0 + 2_200, 11));
        assert!(mkt.is_quarantined(Venue::Bulk, "MON"));
        mkt.on_book(mk_book(Venue::Bulk, "MON", 10.01, t0 + 2_400, 12));
        assert!(!mkt.is_quarantined(Venue::Bulk, "MON"));
        assert!(mkt
            .check_book_usable(Venue::Bulk, "MON", t0 + 2_400)
            .is_ok());
    }

    #[test]
    fn symbol_disconnect_isolates_only_target_symbol() {
        let mut mkt = MarketState::new(MarketConfig::default());
        let t0 = 1_700_000_000_000i64;
        mkt.on_book(mk_book(Venue::Bulk, "SOL", 185.0, t0, 1));
        mkt.on_book(mk_book(Venue::Bulk, "BTC", 100_000.0, t0, 2));

        mkt.on_symbol_disconnect(Venue::Bulk, "SOL");
        assert!(matches!(
            mkt.check_book_usable(Venue::Bulk, "SOL", t0 + 100),
            Err(BookUnavailableReason::SymbolDisconnected)
        ));
        assert!(mkt.check_book_usable(Venue::Bulk, "BTC", t0 + 100).is_ok());
    }
}
