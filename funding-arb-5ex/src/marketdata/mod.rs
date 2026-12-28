pub mod uds_client;

use crate::types::{AssetCategory, BookSnapshot, FundingQuote, Venue};
use serde::Deserialize;
use std::collections::{HashMap, HashSet};

/// Single-tick jump (bps) vs prior clean mid or fresh mark_px that triggers anomaly quarantine
/// unless corroborated by a peer venue or fresh mark price.
pub const DEFAULT_ANOMALY_JUMP_BPS: f64 = 500.0;
/// Maximum allowed top-of-book spread (bps) before treating a book update as corrupted/illiquid anomaly.
pub const DEFAULT_ANOMALY_MAX_SPREAD_BPS: f64 = 500.0;
/// Consecutive consistent clean updates required to automatically recover from quarantine
/// when the feed did not perform a full disconnect/resubscribe rebuild.
pub const ANOMALY_RECOVERY_TICKS: u32 = 2;

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type")]
pub enum WireEvent {
    #[serde(rename = "arb5_book")]
    Book {
        venue: String,
        symbol: String,
        raw_symbol: String,
        #[serde(default)]
        market_id: String,
        bids: Vec<[f64; 2]>,
        asks: Vec<[f64; 2]>,
        mid: f64,
        spread_bps: f64,
        recv_ms: i64,
        seq: u64,
    },
    #[serde(rename = "arb5_funding")]
    Funding {
        venue: String,
        symbol: String,
        raw_symbol: String,
        #[serde(default)]
        market_id: String,
        #[serde(default)]
        category: String,
        rate_1h_dec: f64,
        mark_px: f64,
        index_px: f64,
        funding_interval_h: f64,
        #[serde(default)]
        next_funding_ms: i64,
        #[serde(default)]
        tick_size: f64,
        #[serde(default)]
        step_size: f64,
        #[serde(default)]
        min_qty: f64,
        #[serde(default)]
        min_notional: f64,
        #[serde(default)]
        growth_mode: bool,
        recv_ms: i64,
        seq: u64,
    },
    #[serde(rename = "feed_status")]
    FeedStatus {
        venue: String,
        connected: bool,
        #[serde(default)]
        symbol: Option<String>,
        #[serde(default)]
        reason: String,
        #[serde(default)]
        #[allow(dead_code)]
        ws_recv_ms: i64,
    },
    #[serde(rename = "funding_settlement")]
    FundingSettlement {
        settlement_id: String,
        pair_id: String,
        venue: String,
        symbol: String,
        amount_usd: f64,
        ts_ms: i64,
    },
}

/// Per-(venue, symbol) book integrity, sequence monotonicity, and anomaly quarantine state.
#[derive(Debug, Clone, Default)]
pub struct BookGuardState {
    pub last_seq: u64,
    pub last_recv_ms: i64,
    pub last_clean_mid: f64,
    pub last_clean_recv_ms: i64,
    pub quarantined: bool,
    pub quarantine_reason: Option<String>,
    pub quarantined_since_ms: i64,
    pub last_anomalous_mid: f64,
    pub clean_recovery_streak: u32,
    pub recovery_candidate_mid: f64,
}

/// Live in-memory market state across all exchanges and dynamically discovered symbols.
#[derive(Debug, Default)]
pub struct MarketState {
    pub venue_connected: HashMap<Venue, bool>,
    pub books: HashMap<(Venue, String), BookSnapshot>,
    pub fundings: HashMap<(Venue, String), FundingQuote>,
    pub symbols: HashSet<String>,
    pub transport_connected: bool,
    pub book_guards: HashMap<(Venue, String), BookGuardState>,
}

fn rel_bps(a: f64, b: f64) -> f64 {
    if a <= 0.0 || b <= 0.0 || !a.is_finite() || !b.is_finite() {
        return f64::INFINITY;
    }
    ((a / b) - 1.0).abs() * 10_000.0
}

fn validate_book_levels(bids: &[[f64; 2]], asks: &[[f64; 2]], mid: f64, spread_bps: f64) -> Option<&'static str> {
    if bids.is_empty() || asks.is_empty() {
        return Some("empty_side");
    }
    if !mid.is_finite() || mid <= 0.0 || !spread_bps.is_finite() || spread_bps < 0.0 {
        return Some("non_finite_or_non_positive_mid");
    }
    let bb = bids[0][0];
    let bb_sz = bids[0][1];
    let ba = asks[0][0];
    let ba_sz = asks[0][1];
    if !bb.is_finite() || !ba.is_finite() || !bb_sz.is_finite() || !ba_sz.is_finite() {
        return Some("non_finite_bbo");
    }
    if bb <= 0.0 || ba <= 0.0 || bb_sz <= 0.0 || ba_sz <= 0.0 {
        return Some("non_positive_bbo_price_or_size");
    }
    if ba < bb {
        return Some("crossed_book");
    }
    for w in bids.windows(2) {
        if w[1][0] > w[0][0] + 1e-12 || w[1][0] <= 0.0 || w[1][1] <= 0.0 {
            return Some("unsorted_or_invalid_bids");
        }
    }
    for w in asks.windows(2) {
        if w[1][0] + 1e-12 < w[0][0] || w[1][0] <= 0.0 || w[1][1] <= 0.0 {
            return Some("unsorted_or_invalid_asks");
        }
    }
    let expected_mid = 0.5 * (bb + ba);
    if rel_bps(mid, expected_mid) > 10.0 {
        return Some("mid_mismatch_with_bbo");
    }
    None
}

impl MarketState {
    pub fn apply_event(&mut self, ev: WireEvent) -> Option<Venue> {
        match ev {
            WireEvent::FeedStatus {
                venue,
                connected,
                symbol,
                reason,
                ..
            } => {
                let v = Venue::from_str_opt(&venue)?;
                if let Some(sym) = symbol.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                    // Symbol-level invalidation (e.g. Lighter nonce_gap_resub / book_invalid / empty_side):
                    // drop ONLY this symbol's book and reset its guard so fresh snapshot rebuilds cleanly.
                    let key = (v, sym.to_string());
                    self.books.remove(&key);
                    self.book_guards.remove(&key);
                    if !connected {
                        self.venue_connected.insert(v, false);
                        self.clear_venue(v);
                        return Some(v);
                    }
                    let _ = reason;
                    return None;
                }
                self.venue_connected.insert(v, connected);
                if !connected {
                    self.clear_venue(v);
                    return Some(v);
                }
                None
            }
            WireEvent::Book {
                venue,
                symbol,
                raw_symbol,
                market_id,
                bids,
                asks,
                mid,
                spread_bps,
                recv_ms,
                seq,
            } => {
                let v = Venue::from_str_opt(&venue)?;
                self.venue_connected.entry(v).or_insert(true);
                self.symbols.insert(symbol.clone());
                let key = (v, symbol.clone());

                // 1. Validate book integrity (non-empty, positive finite prices/sizes, uncrossed, consistent mid).
                if let Some(bad_reason) = validate_book_levels(&bids, &asks, mid, spread_bps) {
                    self.books.remove(&key);
                    let g = self.book_guards.entry(key).or_default();
                    g.quarantined = true;
                    g.quarantine_reason = Some(bad_reason.to_string());
                    g.quarantined_since_ms = recv_ms;
                    g.last_anomalous_mid = mid;
                    g.clean_recovery_streak = 0;
                    return None;
                }

                // 2. Enforce monotonic seq & non-regressive recv_ms within the same connection epoch.
                // (Disconnect / symbol resubscribe clears `book_guards`, allowing seq to restart cleanly.)
                if let Some(prev) = self.book_guards.get(&key) {
                    if prev.last_seq > 0 && seq > 0 && seq <= prev.last_seq {
                        return None;
                    }
                    if prev.last_recv_ms > 0 && recv_ms < prev.last_recv_ms {
                        return None;
                    }
                }

                // Gather corroborating reference prices (fresh mark_px on same venue + deterministic median peer mid).
                let mark_ref = self
                    .fundings
                    .get(&key)
                    .filter(|f| f.mark_px > 0.0 && f.mark_px.is_finite() && (recv_ms - f.recv_ms).abs() <= 60_000)
                    .map(|f| f.mark_px);
                let mut peer_mids: Vec<f64> = self
                    .books
                    .iter()
                    .filter(|((pv, ps), pb)| {
                        *pv != v
                            && ps == &symbol
                            && pb.mid > 0.0
                            && pb.mid.is_finite()
                            && (recv_ms - pb.recv_ms).abs() <= 5_000
                            && !self.is_book_quarantined(*pv, &symbol)
                    })
                    .map(|(_, pb)| pb.mid)
                    .collect();
                peer_mids.sort_by(|a, b| a.total_cmp(b));
                let peer_mid = if peer_mids.is_empty() {
                    None
                } else {
                    let mid_idx = peer_mids.len() / 2;
                    if peer_mids.len() % 2 == 1 {
                        Some(peer_mids[mid_idx])
                    } else {
                        Some(0.5 * (peer_mids[mid_idx - 1] + peer_mids[mid_idx]))
                    }
                };

                let g = self.book_guards.entry(key.clone()).or_default();
                let spread_anomalous = spread_bps > DEFAULT_ANOMALY_MAX_SPREAD_BPS;

                // Determine whether this tick is an uncorroborated single-venue anomaly spike.
                let prev_mid_jump = g.last_clean_mid > 0.0
                    && rel_bps(mid, g.last_clean_mid) > DEFAULT_ANOMALY_JUMP_BPS;
                let mark_corroborates = mark_ref
                    .map(|m| rel_bps(mid, m) <= DEFAULT_ANOMALY_JUMP_BPS)
                    .unwrap_or(false);
                let peer_corroborates = peer_mid
                    .map(|p| rel_bps(mid, p) <= DEFAULT_ANOMALY_JUMP_BPS)
                    .unwrap_or(false);
                let diverges_from_peer_or_mark = mark_ref
                    .map(|m| rel_bps(mid, m) > DEFAULT_ANOMALY_JUMP_BPS)
                    .unwrap_or(false)
                    || peer_mid
                        .map(|p| rel_bps(mid, p) > DEFAULT_ANOMALY_JUMP_BPS)
                        .unwrap_or(false);
                // NEVER allow an absent peer to override a fresh disagreeing mark_px!
                // Regime-shift recovery requires positive external corroboration from fresh mark_px or
                // healthy peer median, OR complete absence of both external references.
                let regime_shift_corroborated =
                    mark_corroborates || peer_corroborates || (mark_ref.is_none() && peer_mid.is_none());

                let is_spike_anomaly = spread_anomalous
                    || (prev_mid_jump && !mark_corroborates && !peer_corroborates)
                    || (g.last_clean_mid <= 0.0 && diverges_from_peer_or_mark && !mark_corroborates && !peer_corroborates);

                if seq > 0 {
                    g.last_seq = seq;
                }
                g.last_recv_ms = recv_ms;

                if g.quarantined {
                    if is_spike_anomaly {
                        // Still anomalous: only allow regime-shift recovery when corroborated by
                        // fresh mark_px or healthy peer median (never uncorroborated while mark_px disagrees).
                        if !spread_anomalous
                            && regime_shift_corroborated
                            && g.recovery_candidate_mid > 0.0
                            && rel_bps(mid, g.recovery_candidate_mid) <= 100.0
                        {
                            g.clean_recovery_streak += 1;
                        } else if !spread_anomalous && regime_shift_corroborated {
                            g.recovery_candidate_mid = mid;
                            g.clean_recovery_streak = 1;
                        } else {
                            g.recovery_candidate_mid = 0.0;
                            g.clean_recovery_streak = 0;
                        }
                        g.last_anomalous_mid = mid;
                        if g.clean_recovery_streak < ANOMALY_RECOVERY_TICKS {
                            self.books.remove(&key);
                            return None;
                        }
                        // Confirmed recovery after consecutive externally-corroborated ticks
                        g.quarantined = false;
                        g.quarantine_reason = None;
                        g.clean_recovery_streak = 0;
                        g.recovery_candidate_mid = 0.0;
                    } else {
                        // Returned inside normal band: require ANOMALY_RECOVERY_TICKS clean ticks to unquarantine.
                        if g.recovery_candidate_mid > 0.0
                            && rel_bps(mid, g.recovery_candidate_mid) <= 100.0
                        {
                            g.clean_recovery_streak += 1;
                        } else {
                            g.recovery_candidate_mid = mid;
                            g.clean_recovery_streak = 1;
                        }
                        if g.clean_recovery_streak < ANOMALY_RECOVERY_TICKS {
                            self.books.remove(&key);
                            return None;
                        }
                        g.quarantined = false;
                        g.quarantine_reason = None;
                        g.clean_recovery_streak = 0;
                        g.recovery_candidate_mid = 0.0;
                    }
                } else if is_spike_anomaly {
                    g.quarantined = true;
                    g.quarantine_reason = Some(if spread_anomalous {
                        format!("abnormal_spread_{spread_bps:.1}bps")
                    } else {
                        let ref_px = if g.last_clean_mid > 0.0 {
                            g.last_clean_mid
                        } else {
                            peer_mid.or(mark_ref).unwrap_or(mid)
                        };
                        format!(
                            "price_jump_{:.1}bps(mid={mid:.6},ref={ref_px:.6})",
                            rel_bps(mid, ref_px)
                        )
                    });
                    g.quarantined_since_ms = recv_ms;
                    g.last_anomalous_mid = mid;
                    g.clean_recovery_streak = 0;
                    g.recovery_candidate_mid = 0.0;
                    self.books.remove(&key);
                    return None;
                }

                g.last_clean_mid = mid;
                g.last_clean_recv_ms = recv_ms;
                self.books.insert(
                    key,
                    BookSnapshot {
                        venue: v,
                        symbol,
                        raw_symbol,
                        market_id,
                        bids,
                        asks,
                        mid,
                        spread_bps,
                        recv_ms,
                        seq,
                    },
                );
                None
            }
            WireEvent::FundingSettlement { .. } => None,
            WireEvent::Funding {
                venue,
                symbol,
                raw_symbol,
                market_id,
                category,
                rate_1h_dec,
                mark_px,
                index_px,
                funding_interval_h,
                next_funding_ms,
                tick_size,
                step_size,
                min_qty,
                min_notional,
                growth_mode,
                recv_ms,
                seq,
            } => {
                let v = Venue::from_str_opt(&venue)?;
                self.venue_connected.entry(v).or_insert(true);
                self.symbols.insert(symbol.clone());
                self.fundings.insert(
                    (v, symbol.clone()),
                    FundingQuote {
                        venue: v,
                        symbol,
                        raw_symbol,
                        market_id,
                        category: AssetCategory::from_str_lossy(&category),
                        rate_1h_dec,
                        mark_px,
                        index_px,
                        funding_interval_h,
                        next_funding_ms,
                        tick_size,
                        step_size,
                        min_qty,
                        min_notional,
                        growth_mode,
                        recv_ms,
                        seq,
                    },
                );
                None
            }
        }
    }

    pub fn clear_venue(&mut self, venue: Venue) {
        self.books.retain(|(v, _), _| *v != venue);
        self.fundings.retain(|(v, _), _| *v != venue);
        self.book_guards.retain(|(v, _), _| *v != venue);
    }

    pub fn clear_all(&mut self) {
        self.transport_connected = false;
        self.venue_connected.clear();
        self.books.clear();
        self.fundings.clear();
        self.book_guards.clear();
    }

    pub fn is_venue_healthy(&self, venue: Venue) -> bool {
        self.transport_connected && *self.venue_connected.get(&venue).unwrap_or(&false)
    }

    pub fn is_book_quarantined(&self, venue: Venue, symbol: &str) -> bool {
        self.book_guards
            .get(&(venue, symbol.to_string()))
            .map(|g| g.quarantined)
            .unwrap_or(false)
    }

    pub fn quarantine_reason(&self, venue: Venue, symbol: &str) -> Option<&str> {
        self.book_guards
            .get(&(venue, symbol.to_string()))
            .filter(|g| g.quarantined)
            .and_then(|g| g.quarantine_reason.as_deref())
    }

    pub fn fresh_book(&self, venue: Venue, symbol: &str, now_ms: i64, max_age_ms: i64) -> Option<&BookSnapshot> {
        if !self.is_venue_healthy(venue) || self.is_book_quarantined(venue, symbol) {
            return None;
        }
        let b = self.books.get(&(venue, symbol.to_string()))?;
        if now_ms - b.recv_ms > max_age_ms {
            return None;
        }
        Some(b)
    }

    /// Returns both venues' books ONLY if both are healthy, non-quarantined, fresh within `max_age_ms`,
    /// AND synchronized within `max_skew_ms` of each other.
    pub fn fresh_book_pair(
        &self,
        v1: Venue,
        v2: Venue,
        symbol: &str,
        now_ms: i64,
        max_age_ms: i64,
        max_skew_ms: i64,
    ) -> Option<(&BookSnapshot, &BookSnapshot)> {
        let b1 = self.fresh_book(v1, symbol, now_ms, max_age_ms)?;
        let b2 = self.fresh_book(v2, symbol, now_ms, max_age_ms)?;
        if (b1.recv_ms - b2.recv_ms).abs() > max_skew_ms {
            return None;
        }
        Some((b1, b2))
    }

    /// Returns a time-bounded, non-anomalous valuation price for MtM equity calculation:
    /// 1) Fresh, non-quarantined live orderbook mid (within `max_book_age_ms`)
    /// 2) Fresh funding `mark_px` (within `max_funding_age_ms`)
    /// 3) Recently observed `last_clean_mid` (within `max_funding_age_ms`)
    /// Returns `None` if all valuation sources are missing or stale so persistent anomalies
    /// cannot mask unbounded PnL drift forever.
    pub fn clean_mtm_price_at(
        &self,
        venue: Venue,
        symbol: &str,
        now_ms: i64,
        max_book_age_ms: i64,
        max_funding_age_ms: i64,
    ) -> Option<f64> {
        if !self.is_book_quarantined(venue, symbol) {
            if let Some(b) = self.books.get(&(venue, symbol.to_string())) {
                if b.mid > 0.0
                    && b.mid.is_finite()
                    && (now_ms <= 0 || now_ms.saturating_sub(b.recv_ms) <= max_book_age_ms)
                {
                    return Some(b.mid);
                }
            }
        }
        if let Some(f) = self.fundings.get(&(venue, symbol.to_string())) {
            if f.mark_px > 0.0
                && f.mark_px.is_finite()
                && (now_ms <= 0 || now_ms.saturating_sub(f.recv_ms) <= max_funding_age_ms)
            {
                return Some(f.mark_px);
            }
        }
        if let Some(g) = self.book_guards.get(&(venue, symbol.to_string())) {
            if g.last_clean_mid > 0.0
                && g.last_clean_mid.is_finite()
                && g.last_clean_recv_ms > 0
                && (now_ms <= 0 || now_ms.saturating_sub(g.last_clean_recv_ms) <= max_funding_age_ms)
            {
                return Some(g.last_clean_mid);
            }
        }
        None
    }

    /// Returns the best non-anomalous mark/mid price for MtM equity calculation (unbounded wrapper
    /// for summary logging when `now_ms` is not supplied).
    pub fn clean_mtm_price(&self, venue: Venue, symbol: &str) -> Option<f64> {
        self.clean_mtm_price_at(venue, symbol, 0, i64::MAX, i64::MAX)
    }

    pub fn fresh_funding(&self, venue: Venue, symbol: &str, now_ms: i64, max_age_ms: i64) -> Option<&FundingQuote> {
        if !self.is_venue_healthy(venue) {
            return None;
        }
        let f = self.fundings.get(&(venue, symbol.to_string()))?;
        if now_ms - f.recv_ms > max_age_ms {
            return None;
        }
        Some(f)
    }
}
