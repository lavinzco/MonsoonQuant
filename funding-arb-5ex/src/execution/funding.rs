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

fn scalar(v: &Value) -> Result<String> {
    match v {
        Value::String(s) if !s.trim().is_empty() => Ok(s.clone()),
        Value::Number(n) => Ok(n.to_string()),
        _ => Err(anyhow!("missing settlement field")),
    }
}

pub fn parse(venue: Venue, raw: &Value, since: i64) -> Result<Vec<Payment>> {
    let list = match venue {
        Venue::Bulk => &raw["data"],
        Venue::Lighter => &raw["position_fundings"],
        Venue::EntropyHl => raw,
        _ => return Err(anyhow!("unsupported settlement source")),
    };
    let mut payments = Vec::new();
    for r in list
        .as_array()
        .ok_or_else(|| anyhow!("missing funding rows"))?
    {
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
    Ok(payments)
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
}
