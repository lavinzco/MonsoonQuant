use crate::types::{FundingSettlement, PairPosition, PairState, Venue};
use anyhow::{anyhow, ensure, Result};
use serde_json::Value;

pub fn supported(v: Venue) -> bool {
    matches!(v, Venue::Bulk | Venue::Lighter | Venue::EntropyHl)
}

#[derive(Debug)]
pub struct Payment {
    id: String,
    market: String,
    ts_ms: i64,
    amount: f64,
}

impl Payment {
    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn market(&self) -> &str {
        &self.market
    }

    pub fn ts_ms(&self) -> i64 {
        self.ts_ms
    }
}

/// Slack below `since_ms` before terminating reverse-chronological pagination,
/// tolerating minor cross-market timestamp jitter near the boundary.
pub const PAGINATION_CUTOFF_SLACK_MS: i64 = 300_000;

#[derive(Debug)]
pub struct ParsedPage {
    pub payments: Vec<Payment>,
    pub raw_count: usize,
    pub oldest_ts_ms: Option<i64>,
    pub newest_ts_ms: Option<i64>,
}

/// Returns true when reverse-chronological pagination has no more pages relevant to `since_ms`.
pub fn should_stop_reverse_pagination(
    page: &ParsedPage,
    since_ms: i64,
    next_cursor: &str,
) -> bool {
    if next_cursor.trim().is_empty() || page.raw_count == 0 {
        return true;
    }
    if let Some(newest) = page.newest_ts_ms {
        if newest < since_ms {
            return true;
        }
    }
    if let Some(oldest) = page.oldest_ts_ms {
        if oldest < since_ms.saturating_sub(PAGINATION_CUTOFF_SLACK_MS) {
            return true;
        }
    }
    false
}

fn scalar(v: &Value) -> Result<String> {
    match v {
        Value::String(s) if !s.trim().is_empty() => Ok(s.clone()),
        Value::Number(n) => Ok(n.to_string()),
        _ => Err(anyhow!("missing settlement field")),
    }
}

pub fn parse(venue: Venue, raw: &Value, since: i64) -> Result<Vec<Payment>> {
    Ok(parse_page(venue, raw, since)?.payments)
}

pub fn parse_page(venue: Venue, raw: &Value, since: i64) -> Result<ParsedPage> {
    let list = match venue {
        Venue::Bulk => &raw["data"],
        Venue::Lighter => &raw["position_fundings"],
        Venue::EntropyHl => raw,
        _ => return Err(anyhow!("unsupported settlement source")),
    };
    let mut payments = Vec::new();
    let mut raw_count = 0usize;
    let mut oldest_ts_ms: Option<i64> = None;
    let mut newest_ts_ms: Option<i64> = None;
    for r in list
        .as_array()
        .ok_or_else(|| anyhow!("missing funding rows"))?
    {
        raw_count += 1;
        let time = if venue == Venue::EntropyHl {
            &r["time"]
        } else {
            &r["timestamp"]
        };
        let t = scalar(time)?.parse::<i64>()?;
        let ts_ms = match t {
            1_000_000_000..=9_999_999_999 => t * 1000,
            1_000_000_000_000..=9_999_999_999_999 => t,
            1_000_000_000_000_000..=9_999_999_999_999_999 => t / 1000,
            1_000_000_000_000_000_000..=i64::MAX => t / 1_000_000,
            _ => return Err(anyhow!("invalid funding timestamp")),
        };
        oldest_ts_ms = Some(oldest_ts_ms.map_or(ts_ms, |m| m.min(ts_ms)));
        newest_ts_ms = Some(newest_ts_ms.map_or(ts_ms, |m| m.max(ts_ms)));
        if ts_ms < since {
            continue;
        }
        let (market, amount, key) = match venue {
            Venue::Bulk => (scalar(&r["symbol"])?, &r["payment"], t.to_string()),
            Venue::Lighter => (
                scalar(&r["market_id"])?,
                &r["change"],
                scalar(&r["funding_id"])?,
            ),
            Venue::EntropyHl => (
                scalar(&r["delta"]["coin"])?,
                &r["delta"]["usdc"],
                t.to_string(),
            ),
            _ => unreachable!(),
        };
        let amount: f64 = scalar(amount)?.parse()?;
        ensure!(amount.is_finite(), "non-finite funding");
        let id = format!("account:{venue}:{market}:{key}");
        payments.push(Payment {
            id,
            market,
            ts_ms,
            amount,
        });
    }
    Ok(ParsedPage {
        payments,
        raw_count,
        oldest_ts_ms,
        newest_ts_ms,
    })
}

impl Payment {
    pub fn attribute(
        self,
        venue: Venue,
        positions: &[PairPosition],
        now: i64,
    ) -> Result<Option<FundingSettlement>> {
        ensure!(self.ts_ms <= now, "future funding");
        let mut matches = positions.iter().filter(|p| {
            if p.opened_ms <= 0
                || self.ts_ms < p.opened_ms
                || (p.state == PairState::Flat && self.ts_ms > p.updated_ms)
            {
                return false;
            }
            let (raw, market) = if p.long_venue == venue {
                (&p.long_raw_symbol, &p.long_market_id)
            } else if p.short_venue == venue {
                (&p.short_raw_symbol, &p.short_market_id)
            } else {
                return false;
            };
            match venue {
                Venue::Lighter => market == &self.market,
                Venue::Bulk => raw == &self.market || raw == &format!("{}-USD", self.market),
                _ => raw == &self.market,
            }
        });
        let Some(p) = matches.next() else {
            return Ok(None);
        };
        ensure!(matches.next().is_none(), "ambiguous funding allocation");
        Ok(Some(FundingSettlement {
            settlement_id: self.id,
            pair_id: p.pair_id.clone(),
            symbol: p.symbol.clone(),
            venue,
            amount_usd: self.amount,
            ts_ms: self.ts_ms,
            recorded_ms: Some(now),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn signed_account_payments_and_units() {
        for (venue, raw) in [
            (
                Venue::Bulk,
                json!({"data":[{"timestamp":1700000000000000000_i64,"symbol":"ANT-USD","payment":"-0.25"}]}),
            ),
            (
                Venue::Lighter,
                json!({"position_fundings":[{"timestamp":1700000000,"market_id":10902,"funding_id":15,"change":-0.25}]}),
            ),
            (
                Venue::EntropyHl,
                json!([{"time":1700000000000_i64,"delta":{"coin":"io:ANT","usdc":"-0.25"}}]),
            ),
        ] {
            let rows = parse(venue, &raw, 0).unwrap();
            assert_eq!(rows[0].amount, -0.25);
            assert_eq!(rows[0].ts_ms, 1700000000000);
            assert!(parse(venue, &raw, 1700000000001).unwrap().is_empty());
            assert!(parse(venue, &json!({}), 0).is_err());
        }
    }

    #[test]
    fn reverse_pagination_stops_past_since_cutoff() {
        let since_ms = 1_700_000_000_000_i64;
        // Page still completely inside window -> keep paginating while next_cursor is non-empty
        let in_window = json!({
            "position_fundings": [
                {"timestamp": 1_700_003_600, "market_id": 1, "funding_id": 10, "change": 0.5},
                {"timestamp": 1_700_000_000, "market_id": 1, "funding_id": 9, "change": 0.4}
            ]
        });
        let p_in = parse_page(Venue::Lighter, &in_window, since_ms).unwrap();
        assert_eq!(p_in.payments.len(), 2);
        assert!(!should_stop_reverse_pagination(&p_in, since_ms, "cursor_2"));
        assert!(should_stop_reverse_pagination(&p_in, since_ms, ""));

        // Page crosses well past since_ms (>5m older) -> must stop even with next_cursor present
        let crossed = json!({
            "position_fundings": [
                {"timestamp": 1_700_000_100, "market_id": 1, "funding_id": 8, "change": 0.3},
                {"timestamp": 1_699_990_000, "market_id": 1, "funding_id": 7, "change": 0.2}
            ]
        });
        let p_cross = parse_page(Venue::Lighter, &crossed, since_ms).unwrap();
        assert_eq!(p_cross.payments.len(), 1);
        assert!(should_stop_reverse_pagination(&p_cross, since_ms, "cursor_3"));

        // Page entirely older than since_ms -> must stop immediately even with next_cursor present
        let older_only = json!({
            "position_fundings": [
                {"timestamp": 1_699_999_900, "market_id": 1, "funding_id": 6, "change": 0.1}
            ]
        });
        let p_old = parse_page(Venue::Lighter, &older_only, since_ms).unwrap();
        assert!(p_old.payments.is_empty());
        assert_eq!(p_old.raw_count, 1);
        assert!(should_stop_reverse_pagination(&p_old, since_ms, "cursor_4"));

        // Page only 10s past since_ms (inside 5m jitter slack) -> fetch 1 more page to avoid boundary miss
        let near_edge = json!({
            "position_fundings": [
                {"timestamp": 1_700_000_100, "market_id": 1, "funding_id": 5, "change": 0.3},
                {"timestamp": 1_699_999_990, "market_id": 1, "funding_id": 4, "change": 0.2}
            ]
        });
        let p_near = parse_page(Venue::Lighter, &near_edge, since_ms).unwrap();
        assert_eq!(p_near.payments.len(), 1);
        assert!(!should_stop_reverse_pagination(&p_near, since_ms, "cursor_5"));

        // Empty raw page -> stop immediately
        let empty = json!({"position_fundings": []});
        let p_empty = parse_page(Venue::Lighter, &empty, since_ms).unwrap();
        assert!(should_stop_reverse_pagination(&p_empty, since_ms, "cursor_6"));
    }
}
