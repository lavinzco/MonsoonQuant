//! Optional offline diagnostics for the BULK replay. Never loaded by the live bot.
use super::{json, MarketRules, PaperExchange, Side, SideAction, ValueEnum};
use std::collections::VecDeque;

#[derive(Clone, Copy, Debug, ValueEnum, PartialEq)]
pub enum Mode {
    Shadow,
    Basis,
    Gap,
    Aged,
    NoFlip,
    Combined,
}

#[derive(Default)]
pub struct Probe {
    pub mode: Option<Mode>,
    history: VecDeque<(u64, f64)>,
    residual: Option<f64>,
}

const SECOND: u64 = 1_000_000_000;

impl Probe {
    pub fn new(mode: Option<Mode>) -> Self {
        Self {
            mode,
            ..Default::default()
        }
    }

    // Equally spaced replay ticks. Exclude the current observation from the mean.
    pub fn sample(&mut self, now: u64, pair: Option<(f64, f64)>) {
        self.residual = None;
        let Some((mid, reference)) = pair else {
            self.history.clear();
            return;
        };
        let basis = reference - mid;
        if self
            .history
            .front()
            .is_some_and(|x| now - x.0 >= 30 * SECOND)
        {
            let mean = self.history.iter().map(|x| x.1).sum::<f64>() / self.history.len() as f64;
            self.residual = Some((mean - basis) * 10000.0 / mid);
            self.history.pop_front();
        }
        self.history.push_back((now, basis));
    }

    pub fn inspect(
        &self,
        ex: &mut PaperExchange,
        now: u64,
        side: Side,
        action: &mut SideAction,
        rules: &MarketRules,
    ) {
        let (Some(mode), Some(mid)) = (self.mode, ex.mid()) else {
            return;
        };
        let residual = self.residual.map(|v| v * side.sign());
        let gap = ex.level_gap(side).map(|g| g * 10000.0 / mid);
        let basis_risk = residual.is_some_and(|v| v >= 0.5);
        let gap_risk = gap.is_some_and(|v| v >= 0.5);
        let close = (-ex.portfolio.net_size * side.sign()).max(0.);
        let mut aged = false;
        let mut events = vec![];
        let mut flip = false;
        for o in ex.active_orders(side) {
            if !o.live {
                continue;
            }
            let age = now - o.active_at_ns;
            let opens = !o.reduce_only && o.remaining > close + rules.step_size * 0.5;
            aged |= opens && age >= 5 * SECOND;
            flip |= opens && close >= rules.step_size;
            events.push(
                json!({"ev":"probe","ts_ns":now,"id":o.id,"side":side.as_str(),
                "age_ms":age/1_000_000,"basis_bps":residual,"gap_bps":gap,
                "ahead":o.ahead,"initial_ahead":o.initial_ahead,"opens":opens,
                "closing_capacity":close,"remaining":o.remaining,"mid":mid,
                "keep":matches!(action,SideAction::Keep)}),
            );
        }
        for row in events {
            ex.log(row);
        }
        let block = match mode {
            Mode::Basis => basis_risk,
            Mode::Gap => gap_risk,
            Mode::Aged => aged,
            Mode::Combined => basis_risk || gap_risk || aged,
            _ => false,
        };
        let cap = matches!(mode, Mode::NoFlip | Mode::Combined) && close >= rules.step_size;
        // Preserve the baseline's pure exits. A Keep with excess opening size must
        // be cancelled first, then the engine can quote the exit on the next tick.
        match action {
            SideAction::Keep
                if (block
                    && ex.active_orders(side).iter().any(|o| {
                        !o.reduce_only && o.remaining > close + rules.step_size * 0.5
                    }))
                    || (cap && flip) =>
            {
                *action = SideAction::CancelSide;
            }
            SideAction::Replace(qs) if block || cap => {
                let mut left = close;
                qs.retain_mut(|q| {
                    if q.reduce_only {
                        left = (left - q.size).max(0.);
                        return true;
                    }
                    if cap || q.size > left + rules.step_size * 0.5 {
                        q.size = q
                            .size
                            .min(((left / rules.step_size) + 1e-8).floor() * rules.step_size);
                        if q.size * q.price < rules.min_notional {
                            return false;
                        }
                        q.reduce_only = true;
                    }
                    left = (left - q.size).max(0.);
                    true
                });
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::strategy::quote_engine::DesiredQuote;

    fn experiment(mode: Mode, net: f64, side: Side, residual: f64) -> Vec<DesiredQuote> {
        let mut ex = PaperExchange::new(Default::default()).unwrap();
        ex.apply_snapshot(0, &[(100., 2.), (99., 1.)], &[(101., 1.), (103., 2.)]);
        assert_eq!(ex.level_gap(Side::Buy), Some(1.));
        assert_eq!(ex.level_gap(Side::Sell), Some(2.));
        ex.portfolio.net_size = net;
        let mut probe = Probe::new(Some(mode));
        probe.residual = Some(residual);
        let rules = MarketRules {
            tick_size: 1.,
            step_size: 0.01,
            min_notional: 50.,
        };
        let mut action = SideAction::Replace(vec![DesiredQuote {
            is_buy: side == Side::Buy,
            price: 100.,
            size: 2.,
            reduce_only: false,
        }]);
        probe.inspect(&mut ex, 0, side, &mut action, &rules);
        let SideAction::Replace(quotes) = action else {
            panic!()
        };
        quotes
    }

    #[test]
    fn shadow_is_passive_and_basis_is_directional() {
        assert_eq!(experiment(Mode::Shadow, 0., Side::Buy, 1.)[0].size, 2.);
        assert!(experiment(Mode::Basis, 0., Side::Buy, 1.).is_empty());
        assert_eq!(experiment(Mode::Basis, 0., Side::Sell, 1.).len(), 1);
        assert!(experiment(Mode::Basis, 0., Side::Sell, -1.).is_empty());
    }

    #[test]
    fn cap_respects_minimum_and_preserves_exit() {
        let exit = experiment(Mode::NoFlip, -1.2, Side::Buy, 0.);
        assert!(exit[0].reduce_only);
        assert_eq!(exit[0].size, 1.2);
        assert!(experiment(Mode::NoFlip, 0.2, Side::Sell, 0.).is_empty());
        assert_eq!(experiment(Mode::Gap, 1., Side::Sell, 0.)[0].size, 1.);
    }
    #[test]
    fn causal_mean_and_gap_reset() {
        let mut p = Probe::default();
        for i in 0..30 {
            p.sample(i * SECOND, Some((10000., 10002.)));
            assert!(p.residual.is_none());
        }
        p.sample(30 * SECOND, Some((10000., 10001.)));
        assert_eq!(p.residual, Some(1.));
        p.sample(31 * SECOND, None);
        p.sample(32 * SECOND, Some((10000., 10001.)));
        assert!(p.residual.is_none());
    }
}
