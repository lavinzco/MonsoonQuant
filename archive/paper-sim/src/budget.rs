//! Replay-clock action budgets. Risk cancels debit reserve but never wait for it.
use super::{PaperExchange, Side, SideAction};
use crate::config::RiskConfig;

pub struct Budget {
    quote: f64,
    reserve: f64,
    last: Option<u64>,
    pub throttled: u64,
}

impl Budget {
    pub fn new(r: &RiskConfig) -> Self {
        Self {
            quote: r.quote_burst,
            reserve: r.cancel_reserve_burst,
            last: None,
            throttled: 0,
        }
    }
    fn refill(&mut self, now: u64, r: &RiskConfig) {
        let elapsed = now.saturating_sub(self.last.replace(now).unwrap_or(now)) as f64 / 1e9;
        self.quote = (self.quote + elapsed * r.quote_actions_per_sec).min(r.quote_burst);
        self.reserve =
            (self.reserve + elapsed * r.cancel_reserve_actions_per_sec).min(r.cancel_reserve_burst);
    }
    pub fn emergency(&mut self, now: u64, r: &RiskConfig, count: usize) {
        self.refill(now, r);
        if self.reserve >= count as f64 {
            self.reserve -= count as f64;
        }
    }
    pub fn permit(
        &mut self,
        now: u64,
        r: &RiskConfig,
        ex: &PaperExchange,
        actions: [&SideAction; 2],
    ) -> [bool; 2] {
        self.refill(now, r);
        let mut cost = [0.; 2];
        let mut priority = [(0, 0.); 2];
        for (idx, side) in [Side::Buy, Side::Sell].into_iter().enumerate() {
            let old = ex.active_orders(side);
            if matches!(actions[idx], SideAction::Keep) {
                continue;
            }
            cost[idx] = old.len() as f64;
            if let SideAction::Replace(q) = actions[idx] {
                cost[idx] += q.len() as f64;
                if let Some(first) = q.first() {
                    let sign = side.sign();
                    let best = old.iter().map(|o| sign * o.px).reduce(f64::max);
                    let top = if idx == 0 {
                        ex.best_bid()
                    } else {
                        ex.best_ask()
                    };
                    let retreat = best
                        .zip(top)
                        .is_some_and(|(b, (px, _))| b > sign * px && b > sign * first.price);
                    let tier = if retreat {
                        3
                    } else if best.is_none() || sign * ex.portfolio.net_size < -1e-12 {
                        2
                    } else {
                        1
                    };
                    priority[idx] = (
                        tier,
                        best.map_or(f64::INFINITY, |b| (b - sign * first.price).abs()),
                    );
                }
            }
        }
        self.allocate(cost, priority)
    }
    fn allocate(&mut self, cost: [f64; 2], priority: [(u8, f64); 2]) -> [bool; 2] {
        let total = cost[0] + cost[1];
        let has_quotes = priority.iter().any(|p| p.0 > 0);
        let pool = if has_quotes {
            &mut self.quote
        } else {
            &mut self.reserve
        };
        if *pool >= total {
            *pool -= total;
            return [true, true];
        }
        self.throttled += 1;
        if !has_quotes {
            return [false, false];
        }
        let mut ok = [false; 2];
        let first = usize::from(priority[1] > priority[0]);
        for i in [first, 1 - first] {
            let pool = if priority[i].0 == 0 {
                &mut self.reserve
            } else {
                &mut self.quote
            };
            if *pool >= cost[i] {
                *pool -= cost[i];
                ok[i] = true;
            }
        }
        ok
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn constrained_budget_prioritizes_exposure_and_reserves_cancels() {
        let mut b = Budget {
            quote: 2.,
            reserve: 1.,
            last: None,
            throttled: 0,
        };
        assert_eq!(b.allocate([2., 2.], [(1, 5.), (3, 1.)]), [false, true]);
        assert_eq!(b.allocate([1., 1.], [(0, 0.), (1, 1.)]), [true, false]);
        assert_eq!(b.allocate([1., 1.], [(0, 0.), (0, 0.)]), [false, false]);
        assert_eq!(b.throttled, 3);
    }
}
