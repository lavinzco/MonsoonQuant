use crate::config::Arb5Config;
use crate::marketdata::MarketState;
use crate::types::{AssetCategory, ExecutionMode, Opportunity, Side, Venue};
use chrono::{Datelike, DateTime, Timelike, Utc, Weekday};
use std::collections::{HashMap, HashSet};

const HOURS_PER_YEAR: f64 = 8_760.0;
const DEFAULT_HOLD_HOURS_FOR_NET_APR: f64 = 168.0; // 7-day amortization horizon

/// Symbol-unrestricted cross-venue funding-rate & liquidity scanner.
/// - Scans ONLY the intersection of enabled, healthy, and executor-backed venues (P1-2).
/// - Computes entry and exit costs separately (P2-2): entry uses Maker+Taker (or DualTaker),
///   exit conservatively assumes BOTH legs cross as Taker with directional exit slippage.
#[derive(Clone)]
pub struct OpportunityScanner {
    persistence: HashMap<String, u32>,
}

impl OpportunityScanner {
    pub fn new() -> Self {
        Self {
            persistence: HashMap::new(),
        }
    }

    pub fn scan(
        &mut self,
        cfg: &Arb5Config,
        state: &MarketState,
        available_venues: &HashSet<Venue>,
        now_ms: i64,
    ) -> Vec<Opportunity> {
        let allow: HashSet<String> = cfg
            .strategy
            .symbol_allowlist
            .iter()
            .map(|s| s.to_ascii_uppercase())
            .collect();
        let block: HashSet<String> = cfg
            .strategy
            .symbol_blocklist
            .iter()
            .map(|s| s.to_ascii_uppercase())
            .collect();

        let is_rth = is_us_rth(now_ms);
        let mut passed_keys = HashSet::new();
        let mut results = Vec::new();

        for sym in &state.symbols {
            if !allow.is_empty() && !allow.contains(sym) {
                continue;
            }
            if block.contains(sym) {
                continue;
            }

            // P1-2: Intersection of enabled, healthy, fresh AND executor-backed venues
            let mut active_venues = Vec::new();
            for v in Venue::ALL {
                if !cfg.is_venue_enabled(v) || !available_venues.contains(&v) {
                    continue;
                }
                let book = match state.fresh_book(v, sym, now_ms, cfg.transport.stale_book_ms) {
                    Some(b) => b,
                    None => continue,
                };
                let fund = match state.fresh_funding(v, sym, now_ms, cfg.transport.stale_funding_ms)
                {
                    Some(f) => f,
                    None => continue,
                };
                active_venues.push((v, book, fund));
            }
            if active_venues.len() < 2 {
                continue;
            }

            for i in 0..active_venues.len() {
                for j in (i + 1)..active_venues.len() {
                    let (v_a, book_a, fund_a) = active_venues[i];
                    let (v_b, book_b, fund_b) = active_venues[j];

                    if book_a.mid <= 0.0 || book_b.mid <= 0.0 {
                        continue;
                    }
                    let mid_dev_bps = ((book_a.mid / book_b.mid) - 1.0).abs() * 10_000.0;
                    if mid_dev_bps > cfg.strategy.max_mid_dev_bps {
                        continue;
                    }

                    let category = if fund_a.category == AssetCategory::Rwa
                        || fund_b.category == AssetCategory::Rwa
                    {
                        AssetCategory::Rwa
                    } else {
                        AssetCategory::Crypto
                    };

                    if category == AssetCategory::Rwa && cfg.strategy.rwa_rth_only && !is_rth {
                        continue;
                    }

                    let (long_v, long_book, long_fund, short_v, short_book, short_fund) =
                        if fund_a.rate_1h_dec <= fund_b.rate_1h_dec {
                            (v_a, book_a, fund_a, v_b, book_b, fund_b)
                        } else {
                            (v_b, book_b, fund_b, v_a, book_a, fund_a)
                        };

                    let gross_spread_1h = short_fund.rate_1h_dec - long_fund.rate_1h_dec;
                    if gross_spread_1h <= 0.0 {
                        continue;
                    }

                    let long_liq = long_book.ask_depth_usd().min(long_book.bid_depth_usd());
                    let short_liq = short_book.bid_depth_usd().min(short_book.ask_depth_usd());
                    let bottleneck_top5_usd = long_liq.min(short_liq);
                    if bottleneck_top5_usd < cfg.strategy.min_bottleneck_top5_usd {
                        continue;
                    }

                    let recommended_notional_usd = cfg
                        .risk
                        .target_pair_notional_usd
                        .min(bottleneck_top5_usd * cfg.risk.liquidity_fraction)
                        .min(cfg.risk.max_pair_notional_usd);
                    if recommended_notional_usd < 50.0 {
                        continue;
                    }

                    // P2-2: Separately compute ENTRY fees+slippage and EXIT fees+slippage!
                    let (long_m_fee, long_t_fee) =
                        cfg.fee_bps(long_v, category, long_fund.growth_mode);
                    let (short_m_fee, short_t_fee) =
                        cfg.fee_bps(short_v, category, short_fund.growth_mode);

                    // Entry directional slippage: Buy on long_venue, Sell on short_venue
                    let long_entry_buy_slip = match long_book
                        .taker_vwap_slippage_bps(Side::Buy, recommended_notional_usd)
                    {
                        Some((_, s)) => s,
                        None => continue,
                    };
                    let short_entry_sell_slip = match short_book
                        .taker_vwap_slippage_bps(Side::Sell, recommended_notional_usd)
                    {
                        Some((_, s)) => s,
                        None => continue,
                    };

                    // Exit directional slippage: Sell on long_venue, Buy on short_venue (both Taker)
                    let long_exit_sell_slip = match long_book
                        .taker_vwap_slippage_bps(Side::Sell, recommended_notional_usd)
                    {
                        Some((_, s)) => s,
                        None => continue,
                    };
                    let short_exit_buy_slip = match short_book
                        .taker_vwap_slippage_bps(Side::Buy, recommended_notional_usd)
                    {
                        Some((_, s)) => s,
                        None => continue,
                    };

                    let (maker_venue, maker_side, taker_venue, taker_side, entry_cost_bps) =
                        match cfg.strategy.execution_mode {
                            ExecutionMode::MakerTaker => {
                                let opt1 = long_m_fee + short_t_fee + short_entry_sell_slip;
                                let opt2 = short_m_fee + long_t_fee + long_entry_buy_slip;
                                if opt1 <= opt2 {
                                    (long_v, Side::Buy, short_v, Side::Sell, opt1)
                                } else {
                                    (short_v, Side::Sell, long_v, Side::Buy, opt2)
                                }
                            }
                            ExecutionMode::DualTaker => {
                                let both = long_t_fee
                                    + short_t_fee
                                    + long_entry_buy_slip
                                    + short_entry_sell_slip;
                                (long_v, Side::Buy, short_v, Side::Sell, both)
                            }
                        };

                    // Exit assumes both legs close aggressively as Taker
                    let exit_cost_bps =
                        long_t_fee + short_t_fee + long_exit_sell_slip + short_exit_buy_slip;
                    let rt_cost_bps = entry_cost_bps + exit_cost_bps;

                    if rt_cost_bps > cfg.strategy.max_rt_cost_bps {
                        continue;
                    }

                    let spread_bps_per_h = gross_spread_1h * 10_000.0;
                    let payback_hours = if spread_bps_per_h > 0.0 {
                        rt_cost_bps / spread_bps_per_h
                    } else {
                        f64::INFINITY
                    };
                    if payback_hours > cfg.strategy.max_payback_hours {
                        continue;
                    }

                    let gross_apr_pct = gross_spread_1h * HOURS_PER_YEAR * 100.0;
                    let cost_apr_drag_pct = (rt_cost_bps / 10_000.0)
                        * (HOURS_PER_YEAR / DEFAULT_HOLD_HOURS_FOR_NET_APR)
                        * 100.0;
                    let net_apr_pct = gross_apr_pct - cost_apr_drag_pct;
                    if net_apr_pct < cfg.strategy.min_net_apr_pct {
                        continue;
                    }

                    let opp = Opportunity {
                        symbol: sym.clone(),
                        category,
                        long_venue: long_v,
                        short_venue: short_v,
                        maker_venue,
                        maker_side,
                        taker_venue,
                        taker_side,
                        long_rate_1h: long_fund.rate_1h_dec,
                        short_rate_1h: short_fund.rate_1h_dec,
                        gross_spread_1h,
                        gross_apr_pct,
                        entry_cost_bps,
                        exit_cost_bps,
                        rt_cost_bps,
                        payback_hours,
                        net_apr_pct,
                        bottleneck_top5_usd,
                        recommended_notional_usd,
                        mid_dev_bps,
                        long_mid: long_book.mid,
                        short_mid: short_book.mid,
                        detected_ms: now_ms,
                    };

                    let key = opp.pair_key();
                    passed_keys.insert(key.clone());
                    let cnt = self.persistence.entry(key).or_insert(0);
                    *cnt = cnt.saturating_add(1);
                    if *cnt >= cfg.strategy.min_persistence_ticks {
                        results.push(opp);
                    }
                }
            }
        }

        self.persistence.retain(|k, _| passed_keys.contains(k));

        results.sort_by(|a, b| {
            b.net_apr_pct
                .partial_cmp(&a.net_apr_pct)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        results
    }
}

pub fn is_us_rth(now_ms: i64) -> bool {
    let dt: DateTime<Utc> = match DateTime::from_timestamp_millis(now_ms) {
        Some(d) => d,
        None => return false,
    };
    match dt.weekday() {
        Weekday::Sat | Weekday::Sun => return false,
        _ => {}
    }
    let mins = dt.hour() * 60 + dt.minute();
    (13 * 60 + 30..=20 * 60).contains(&mins)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Arb5Config;
    use crate::marketdata::WireEvent;
    use std::path::Path;

    fn sample_cfg() -> Arb5Config {
        let mut cfg = Arb5Config::load(Path::new("../config/arb5_funding.toml")).unwrap();
        for v in cfg.venues.values_mut() {
            v.enabled = true;
        }
        cfg.strategy.min_persistence_ticks = 1;
        cfg.strategy.rwa_rth_only = false;
        cfg
    }

    #[test]
    fn test_p2_2_cost_regression_bulk_maker_arcus_taker() {
        // Exact cost regression sample from funding-arb-5ex-review.md:
        // Crypto: BULK Maker (0) + ARCUS Taker (4.5) entry = 4.5 bps
        // Exit: BULK Taker (3.5) + ARCUS Taker (4.5) = 8.0 bps
        // Total RT = 12.5 bps; at 1 bp/h (0.0001) spread => payback = 12.5 hours!
        let mut cfg = sample_cfg();
        cfg.strategy.min_net_apr_pct = 0.0;
        let mut st = MarketState::default();
        st.transport_connected = true;
        let now = 1_700_000_000_000i64;

        // Zero-spread synthetic books so slippage = 0 bps, isolating pure fee math
        for (venue, rate) in [("bulk", 0.0000), ("arcus", 0.0001)] {
            st.apply_event(WireEvent::Book {
                venue: venue.into(),
                symbol: "BTC".into(),
                raw_symbol: "BTC-USD".into(),
                market_id: "BTC-USD".into(),
                bids: vec![[100_000.0, 1.0]],
                asks: vec![[100_000.0, 1.0]],
                mid: 100_000.0,
                spread_bps: 0.0,
                recv_ms: now,
                seq: 1,
            });
            st.apply_event(WireEvent::Funding {
                venue: venue.into(),
                symbol: "BTC".into(),
                raw_symbol: "BTC-USD".into(),
                market_id: "BTC-USD".into(),
                category: "crypto".into(),
                rate_1h_dec: rate,
                mark_px: 100_000.0,
                index_px: 100_000.0,
                funding_interval_h: 1.0,
                next_funding_ms: 0,
                tick_size: 0.1,
                step_size: 0.001,
                min_qty: 0.001,
                min_notional: 10.0,
                growth_mode: false,
                recv_ms: now,
                seq: 2,
            });
        }

        let avail: HashSet<Venue> = [Venue::Bulk, Venue::Arcus].into_iter().collect();
        let mut scanner = OpportunityScanner::new();
        let opps = scanner.scan(&cfg, &st, &avail, now);
        assert_eq!(opps.len(), 1);
        let o = &opps[0];
        assert!((o.entry_cost_bps - 4.5).abs() < 1e-6, "entry={}", o.entry_cost_bps);
        assert!((o.exit_cost_bps - 8.0).abs() < 1e-6, "exit={}", o.exit_cost_bps);
        assert!((o.rt_cost_bps - 12.5).abs() < 1e-6, "rt={}", o.rt_cost_bps);
        assert!((o.payback_hours - 12.5).abs() < 1e-6, "payback={}", o.payback_hours);
    }

    #[test]
    fn test_p1_2_scanner_respects_available_executor_intersection() {
        let cfg = sample_cfg();
        let mut st = MarketState::default();
        st.transport_connected = true;
        let now = 1_700_000_000_000i64;

        for (venue, rate) in [("bulk", 0.00020), ("arcus", 0.00005), ("lighter", 0.00000)] {
            st.apply_event(WireEvent::Book {
                venue: venue.into(),
                symbol: "BTC".into(),
                raw_symbol: "BTC-USD".into(),
                market_id: "1".into(),
                bids: vec![[95000.0, 1.0]],
                asks: vec![[95005.0, 1.0]],
                mid: 95002.5,
                spread_bps: 0.5,
                recv_ms: now,
                seq: 1,
            });
            st.apply_event(WireEvent::Funding {
                venue: venue.into(),
                symbol: "BTC".into(),
                raw_symbol: "BTC-USD".into(),
                market_id: "1".into(),
                category: "crypto".into(),
                rate_1h_dec: rate,
                mark_px: 95002.5,
                index_px: 95000.0,
                funding_interval_h: 1.0,
                next_funding_ms: 0,
                tick_size: 0.1,
                step_size: 0.001,
                min_qty: 0.001,
                min_notional: 10.0,
                growth_mode: false,
                recv_ms: now,
                seq: 2,
            });
        }

        // Only BULK and ARCUS have executors configured — LIGHTER must NEVER be selected even though its spread is highest!
        let avail: HashSet<Venue> = [Venue::Bulk, Venue::Arcus].into_iter().collect();
        let mut scanner = OpportunityScanner::new();
        let opps = scanner.scan(&cfg, &st, &avail, now);
        assert_eq!(opps.len(), 1);
        assert_eq!(opps[0].long_venue, Venue::Arcus);
        assert_eq!(opps[0].short_venue, Venue::Bulk);
    }
}
