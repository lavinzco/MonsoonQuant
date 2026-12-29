//! Standardized Offline Historical Replay Loader & Data-Gap Audit.
//!
//! Strictly distinguishes:
//! - **Synthetic scenario tests** (`tests/funding_arb_replay.rs`): handcrafted unit/integration scenarios.
//! - **Real historical stream replay** (`load_arb5_ndjson_events`, `load_bulk_audit_funding_csv`):
//!   parses normalized `proto/arb5_market_feed.schema.json` NDJSON streams and real local `audit/`
//!   CSV files, explicitly reporting any missing historical data gaps (`HistoricalDataGapReport`)
//!   rather than pretending synthetic fixtures are historical live comparisons.

use crate::fixed::{Price, Qty, Rate, Usd};
use crate::model::{
    AssetCategory, BookLevel, BookSnapshot, CoreError, CoreEvent, FundingSnapshot, Venue,
    INLINE_BOOK_LEVELS,
};
use serde::Deserialize;
use smallvec::SmallVec;
use std::io::BufRead;
use std::path::Path;

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Arb5WireLine {
    Arb5Book {
        venue: String,
        symbol: String,
        bids: Vec<[f64; 2]>,
        asks: Vec<[f64; 2]>,
        recv_ms: i64,
        seq: u64,
    },
    Arb5Funding {
        venue: String,
        symbol: String,
        #[serde(default)]
        category: String,
        rate_1h_dec: f64,
        mark_px: f64,
        #[serde(default)]
        index_px: f64,
        #[serde(default)]
        tick_size: f64,
        #[serde(default)]
        step_size: f64,
        #[serde(default)]
        min_qty: f64,
        #[serde(default)]
        min_notional: f64,
        recv_ms: i64,
        seq: u64,
    },
    FeedStatus {
        venue: String,
        connected: bool,
        #[serde(default)]
        symbol: Option<String>,
        #[serde(default)]
        reason: String,
        ws_recv_ms: i64,
    },
}

/// Returns true ONLY for explicit healthy connection status reasons when a symbol is present.
/// Go `arb5-gateway` emits `connected: true` with non-empty `symbol` for symbol-level book
/// invalidations (`book_invalid_or_crossed`, `book_empty_side`, `book_non_finite`, `book_invalid`,
/// `nonce_gap_resub`, `snapshot_missing_nonce`, `sequence_gap_resub`, `book_delta_rejected`, etc.).
fn is_healthy_symbol_status_reason(reason: &str) -> bool {
    matches!(
        reason.trim().to_ascii_lowercase().as_str(),
        "" | "ok" | "healthy" | "recovered" | "book_recovered"
    )
}

/// Summary of loaded historical stream events.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReplayLoadSummary {
    pub book_events: usize,
    pub funding_events: usize,
    pub status_events: usize,
    pub skipped_lines: usize,
}

/// Explicit inventory of local historical data vs missing artifacts required for true historical parity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoricalDataGapReport {
    pub bulk_us500_funding_rows: usize,
    pub bulk_skhynix_funding_rows: usize,
    pub has_arb5_ndjson_recording: bool,
    pub has_private_account_fill_logs: bool,
    pub missing_gaps: Vec<String>,
}

/// Load a standard `proto/arb5_market_feed.schema.json` NDJSON recording into `Vec<CoreEvent>`.
pub fn load_arb5_ndjson_events<R: BufRead>(
    reader: R,
) -> Result<(Vec<CoreEvent>, ReplayLoadSummary), CoreError> {
    let mut events = Vec::new();
    let mut summary = ReplayLoadSummary::default();

    for line_res in reader.lines() {
        let line = line_res.map_err(|e| CoreError::Storage(format!("read ndjson: {e}")))?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let parsed: Arb5WireLine = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(_) => {
                summary.skipped_lines += 1;
                continue;
            }
        };
        match parsed {
            Arb5WireLine::Arb5Book {
                venue,
                symbol,
                bids,
                asks,
                recv_ms,
                seq,
            } => {
                let Some(v) = Venue::from_str_opt(&venue) else {
                    summary.skipped_lines += 1;
                    continue;
                };
                if recv_ms <= 0 || symbol.trim().is_empty() {
                    summary.skipped_lines += 1;
                    continue;
                }
                if bids
                    .iter()
                    .chain(&asks)
                    .any(|[px, q]| !px.is_finite() || !q.is_finite() || *px < 0.0 || *q < 0.0)
                {
                    summary.skipped_lines += 1;
                    continue;
                }
                let mut b_lvls: SmallVec<[BookLevel; INLINE_BOOK_LEVELS]> = SmallVec::new();
                for [px, q] in bids.into_iter() {
                    if b_lvls.len() >= INLINE_BOOK_LEVELS {
                        break;
                    }
                    if let (Some(price), Some(qty)) =
                        (Price::from_f64_lossy(px), Qty::from_f64_lossy(q))
                    {
                        if price.is_positive() && qty.is_positive() {
                            b_lvls.push(BookLevel { price, qty });
                        }
                    }
                }
                let mut a_lvls: SmallVec<[BookLevel; INLINE_BOOK_LEVELS]> = SmallVec::new();
                for [px, q] in asks.into_iter() {
                    if a_lvls.len() >= INLINE_BOOK_LEVELS {
                        break;
                    }
                    if let (Some(price), Some(qty)) =
                        (Price::from_f64_lossy(px), Qty::from_f64_lossy(q))
                    {
                        if price.is_positive() && qty.is_positive() {
                            a_lvls.push(BookLevel { price, qty });
                        }
                    }
                }
                events.push(CoreEvent::Book(BookSnapshot {
                    venue: v,
                    symbol,
                    bids: b_lvls,
                    asks: a_lvls,
                    recv_ms,
                    seq,
                }));
                summary.book_events += 1;
            }
            Arb5WireLine::Arb5Funding {
                venue,
                symbol,
                category,
                rate_1h_dec,
                mark_px,
                index_px,
                tick_size,
                step_size,
                min_qty,
                min_notional,
                recv_ms,
                seq,
            } => {
                let Some(v) = Venue::from_str_opt(&venue) else {
                    summary.skipped_lines += 1;
                    continue;
                };
                let cat = match category.trim().to_ascii_lowercase().as_str() {
                    "rwa" => AssetCategory::Rwa,
                    "crypto" => AssetCategory::Crypto,
                    _ => AssetCategory::Unknown,
                };
                let Some(rate_1h) = Rate::from_f64_lossy(rate_1h_dec) else {
                    summary.skipped_lines += 1;
                    continue;
                };
                let Some(mark) = Price::from_f64_lossy(mark_px) else {
                    summary.skipped_lines += 1;
                    continue;
                };
                if recv_ms <= 0 || symbol.trim().is_empty() || !mark.is_positive() {
                    summary.skipped_lines += 1;
                    continue;
                }
                let index = Price::from_f64_lossy(index_px)
                    .filter(|p| p.is_positive())
                    .unwrap_or(mark);
                let tick = Price::from_f64_lossy(tick_size).unwrap_or(Price::ZERO);
                let step = Qty::from_f64_lossy(step_size).unwrap_or(Qty::ZERO);
                let min_q = Qty::from_f64_lossy(min_qty).unwrap_or(Qty::ZERO);
                let min_not = Usd::from_f64_lossy(min_notional)
                    .filter(|n| !n.is_negative())
                    .unwrap_or(Usd::ZERO);
                events.push(CoreEvent::Funding(FundingSnapshot {
                    venue: v,
                    symbol,
                    category: cat,
                    rate_1h,
                    mark_px: mark,
                    index_px: index,
                    tick_size: tick,
                    step_size: step,
                    min_qty: min_q,
                    min_notional: min_not,
                    recv_ms,
                    seq,
                }));
                summary.funding_events += 1;
            }
            Arb5WireLine::FeedStatus {
                venue,
                connected,
                symbol,
                reason,
                ws_recv_ms,
            } => {
                let Some(v) = Venue::from_str_opt(&venue) else {
                    summary.skipped_lines += 1;
                    continue;
                };
                if let Some(sym) = symbol.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                    if !connected || !is_healthy_symbol_status_reason(&reason) {
                        events.push(CoreEvent::SymbolFeedDisconnected {
                            venue: v,
                            symbol: sym.to_string(),
                            reason,
                            ts_ms: ws_recv_ms,
                        });
                    }
                    // If a symbol-level status carries `connected: false`, also disconnect venue only when
                    // no symbol-only invalidation is intended; Go always sets `symbol: ""` for venue disconnects.
                } else if connected {
                    events.push(CoreEvent::VenueFeedReconnected {
                        venue: v,
                        ts_ms: ws_recv_ms,
                    });
                } else {
                    events.push(CoreEvent::VenueFeedDisconnected {
                        venue: v,
                        reason,
                        ts_ms: ws_recv_ms,
                    });
                }
                summary.status_events += 1;
            }
        }
    }

    Ok((events, summary))
}

/// Load real local `audit/20261213/bulk_*.csv` historical funding rate observations (read-only).
pub fn load_bulk_audit_funding_csv(
    csv_path: &Path,
    symbol: &str,
    category: AssetCategory,
) -> Result<Vec<FundingSnapshot>, CoreError> {
    let text = std::fs::read_to_string(csv_path)
        .map_err(|e| CoreError::Storage(format!("read {}: {e}", csv_path.display())))?;
    let mut out = Vec::new();
    let mut lines = text.lines();
    if lines.next() != Some(r#""observedAt","fundingRate","openInterest""#) {
        return Err(CoreError::InvariantViolation(
            "unexpected Bulk CSV header".into(),
        ));
    }
    for (idx, line) in lines.enumerate() {
        let invalid = || CoreError::InvariantViolation(format!("invalid Bulk CSV row {}", idx + 2));
        let mut cols = line.split(',').map(|s| s.trim_matches('"'));
        let ts_ms = utc_millis(cols.next().ok_or_else(invalid)?).ok_or_else(invalid)?;
        let rate_1h = cols
            .next()
            .and_then(|s| s.parse().ok())
            .and_then(Rate::from_f64_lossy)
            .ok_or_else(invalid)?;
        if cols.next().is_none() || cols.next().is_some() {
            return Err(invalid());
        }
        out.push(FundingSnapshot {
            venue: Venue::Bulk,
            symbol: symbol.to_owned(),
            category,
            rate_1h,
            // Research observations do not contain tradable metadata.
            mark_px: Price::ZERO,
            index_px: Price::ZERO,
            tick_size: Price::ZERO,
            step_size: Qty::ZERO,
            min_qty: Qty::ZERO,
            min_notional: Usd::ZERO,
            recv_ms: ts_ms,
            seq: (idx + 1) as u64,
        });
    }
    Ok(out)
}

/// Parse the audit export's UTC timestamp, truncating sub-millisecond precision.
fn utc_millis(raw: &str) -> Option<i64> {
    let (whole, frac) = raw.strip_suffix('Z')?.split_once('.')?;
    let (date, time) = whole.split_once('T')?;
    let parse = |s: &str, sep: char| {
        s.split(sep)
            .map(str::parse::<i64>)
            .collect::<Result<Vec<_>, _>>()
            .ok()
    };
    let [y, m, d]: [i64; 3] = parse(date, '-')?.try_into().ok()?;
    let [h, min, sec]: [i64; 3] = parse(time, ':')?.try_into().ok()?;
    if !(1970..=9999).contains(&y)
        || !(1..=12).contains(&m)
        || !(0..24).contains(&h)
        || !(0..60).contains(&min)
        || !(0..60).contains(&sec)
        || !frac.bytes().all(|x| x.is_ascii_digit())
    {
        return None;
    }
    let leap = |yr| yr % 4 == 0 && (yr % 100 != 0 || yr % 400 == 0);
    let months = [
        31,
        if leap(y) { 29 } else { 28 },
        31,
        30,
        31,
        30,
        31,
        31,
        30,
        31,
        30,
        31,
    ];
    if !(1..=months[m as usize - 1]).contains(&d) {
        return None;
    }
    let days = (1970..y)
        .map(|yr| if leap(yr) { 366 } else { 365 })
        .sum::<i64>()
        + months[..m as usize - 1].iter().sum::<i64>()
        + d
        - 1;
    Some((((days * 24 + h) * 60 + min) * 60 + sec) * 1000 + frac.get(..3)?.parse::<i64>().ok()?)
}

/// Audit local repository `audit/` directory and honestly report what real historical data exists
/// versus what is missing for full production-parity historical comparison.
pub fn inspect_local_audit_historical_data(audit_dir: &Path) -> HistoricalDataGapReport {
    let bulk_us500 = audit_dir.join("20261213").join("bulk_US500.csv");
    let bulk_skhynix = audit_dir.join("20261213").join("bulk_SKHYNIX.csv");

    let bulk_us500_rows = if bulk_us500.exists() {
        load_bulk_audit_funding_csv(&bulk_us500, "US500", AssetCategory::Rwa)
            .map(|v| v.len())
            .unwrap_or(0)
    } else {
        0
    };
    let bulk_skhynix_rows = if bulk_skhynix.exists() {
        load_bulk_audit_funding_csv(&bulk_skhynix, "SKHYNIX", AssetCategory::Rwa)
            .map(|v| v.len())
            .unwrap_or(0)
    } else {
        0
    };

    let has_arb5_ndjson = audit_dir.join("arb5_feed.ndjson").exists();
    let has_private_fills = audit_dir.join("live_fills.jsonl").exists();

    let mut missing_gaps = Vec::new();
    if !has_arb5_ndjson {
        missing_gaps.push(
            "Missing recorded multi-venue L2 orderbook + funding NDJSON stream (proto/arb5_market_feed.schema.json) across Bulk/Lighter/EntropyHl/Ondo".into(),
        );
    }
    if !has_private_fills {
        missing_gaps.push(
            "Missing verified private account fills, actual fee tiers, and realized funding settlement logs (audit/20261213 explicitly contains public research snapshots only)".into(),
        );
    }

    HistoricalDataGapReport {
        bulk_us500_funding_rows: bulk_us500_rows,
        bulk_skhynix_funding_rows: bulk_skhynix_rows,
        has_arb5_ndjson_recording: has_arb5_ndjson,
        has_private_account_fill_logs: has_private_fills,
        missing_gaps,
    }
}
