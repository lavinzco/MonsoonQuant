use rust_decimal::Decimal;
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};

#[derive(Default, Debug)]
pub struct PositionAudit {
    pub exchange: Decimal,
    pub ledger: Decimal,
    pub since: Option<u64>,
    pub last_fill: Option<(String, String)>,
    pub mismatches: u64,
}

impl PositionAudit {
    pub fn seed(&mut self) {
        self.ledger = self.exchange;
        self.since = None;
        self.last_fill = None;
    }

    pub fn compare(&mut self, now: u64) {
        if self.ledger == self.exchange {
            self.since = None;
        } else if self.since.is_none() {
            self.since = Some(now);
            self.mismatches += 1;
        }
    }

    pub fn snapshot(&self, estimated: Decimal) -> Value {
        json!({"exchange_qty":self.exchange,"ledger_qty":self.ledger,
            "estimated_qty":estimated,"delta":self.ledger-self.exchange,
            "mismatch_since_ms":self.since,"mismatch_episodes":self.mismatches,
            "last_order_trade":self.last_fill})
    }
}

#[derive(Debug, Default)]
pub struct OrderStats {
    pub sent: u64,
    pub filled_orders: u64,
    pub fills: u64,
    pub cancel_pending_fills: u64,
    pub unknown_age_fills: u64,
    pub cancel_retries: u64,
    pub unconfirmed: u64,
    pub terminal: u64,
    pub cancel_requests: u64,
    pub early_cancels: u64,
    reasons: HashMap<&'static str, u64>,
    outcomes: HashMap<String, u64>,
    ages: VecDeque<u64>,
    sum_ms: u128,
}

impl OrderStats {
    pub fn cancel(&mut self, reason: &'static str, age: u64) {
        self.cancel_requests += 1;
        self.early_cancels += u64::from(age < 100);
        *self.reasons.entry(reason).or_default() += 1;
    }

    pub fn finish(&mut self, status: &str, age: u64) {
        self.terminal += 1;
        self.sum_ms += age as u128;
        *self.outcomes.entry(status.to_owned()).or_default() += 1;
        if self.ages.len() == 1000 {
            self.ages.pop_front();
        }
        self.ages.push_back(age);
    }

    pub fn summary(&self) -> Value {
        let mut ages: Vec<_> = self.ages.iter().copied().collect();
        ages.sort_unstable();
        let pct = |p: usize| {
            ages.get((ages.len() * p).div_ceil(100).saturating_sub(1))
                .copied()
        };
        let ratio = |n: u64, d: u64| (d > 0).then(|| n as f64 / d as f64);
        json!({"sent":self.sent,"terminal":self.terminal,"terminal_status":self.outcomes,
            "unconfirmed":self.unconfirmed,"filled_orders":self.filled_orders,
            "order_fill_rate":ratio(self.filled_orders,self.sent),
            "fills":self.fills,"cancel_pending_fills":self.cancel_pending_fills,
            "unknown_age_fills":self.unknown_age_fills,
            "cancel_pending_fill_rate":ratio(self.cancel_pending_fills,self.fills-self.unknown_age_fills),
            "cancel_requests":self.cancel_requests,"cancel_retries":self.cancel_retries,
            "cancel_reasons":self.reasons,"cancel_under_100ms":self.early_cancels,
            "cancel_under_100ms_per_order":ratio(self.early_cancels,self.sent),
            "lifetime_mean_ms":(self.terminal>0).then(|| self.sum_ms as f64/self.terminal as f64),
            "lifetime_window":ages.len(),"lifetime_p50_ms":pct(50),"lifetime_p95_ms":pct(95)})
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn lifetime_counts_and_window() {
        let mut stats = OrderStats {
            sent: 1001,
            ..Default::default()
        };
        for age in 0..=1000 {
            stats.finish("CANCELLED", age);
            stats.cancel("replace", age);
        }
        let s = stats.summary();
        assert_eq!(s["lifetime_p50_ms"], 500);
        assert_eq!(s["lifetime_p95_ms"], 950);
        assert_eq!(s["cancel_under_100ms"], 100);
        assert_eq!(s["cancel_reasons"]["replace"], 1001);
    }
}
