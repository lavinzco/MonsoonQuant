pub mod uds_client;

use crate::types::{AssetCategory, BookSnapshot, FundingQuote, Venue};
use serde::Deserialize;
use std::collections::{HashMap, HashSet};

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
        #[allow(dead_code)]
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

/// Live in-memory market state across all 5 exchanges and all dynamically discovered symbols.
#[derive(Debug, Default)]
pub struct MarketState {
    pub venue_connected: HashMap<Venue, bool>,
    pub books: HashMap<(Venue, String), BookSnapshot>,
    pub fundings: HashMap<(Venue, String), FundingQuote>,
    pub symbols: HashSet<String>,
    pub transport_connected: bool,
}

impl MarketState {
    pub fn apply_event(&mut self, ev: WireEvent) -> Option<Venue> {
        match ev {
            WireEvent::FeedStatus {
                venue, connected, ..
            } => {
                let v = Venue::from_str_opt(&venue)?;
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
                self.books.insert(
                    (v, symbol.clone()),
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
    }

    pub fn clear_all(&mut self) {
        self.transport_connected = false;
        self.venue_connected.clear();
        self.books.clear();
        self.fundings.clear();
    }

    pub fn is_venue_healthy(&self, venue: Venue) -> bool {
        self.transport_connected && *self.venue_connected.get(&venue).unwrap_or(&false)
    }

    pub fn fresh_book(&self, venue: Venue, symbol: &str, now_ms: i64, max_age_ms: i64) -> Option<&BookSnapshot> {
        if !self.is_venue_healthy(venue) {
            return None;
        }
        let b = self.books.get(&(venue, symbol.to_string()))?;
        if now_ms - b.recv_ms > max_age_ms {
            return None;
        }
        Some(b)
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
