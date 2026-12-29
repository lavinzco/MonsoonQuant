//! Funding Arbitrage Strategy migrated cleanly onto `trading-core` fixed-point & intent interfaces.
//!
//! Hardened per P1-10 & P1-11:
//! - Enforces fresh funding (`ctx.market.funding_fresh`) on both entries and exits (never opens on stale funding!).
//! - Resets persistence counter whenever a candidate pair fails filters.
//! - Accounts for top-5 depth, VWAP slippage, Lighter 300ms taker latency cost, `min_notional`,
//!   `max_payback_hours`, RWA RTH gate (Mon-Fri 13:30-20:00 UTC), fast adverse exit, and `ScaleIn`.
//! - Includes `production_aligned()` defaults matching `config/arb5_funding.toml` and an offline
//!   `from_arb5_toml_str()` loader.
//! - Default `EvidenceStatus` is `ObservationOnly` (requires >= 50 verified positive live trades
//!   via `VerifiedEvidenceBundle` before `TradingEngine` allows `MainnetLive`).

use crate::fixed::{Bps, Price, Qty, Rate, Usd};
use crate::model::{
    AssetCategory, PairExecutionMode, Side, StrategyIntent, Venue, VenueCapabilityTable,
};
use crate::oms::PairState;
use crate::strategies::{
    EvidenceStatus, Strategy, StrategyContext, StrategyMetadata, VerifiedEvidenceBundle,
};
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

#[derive(Debug, Clone, Copy)]
pub struct VenueFeeSchedule {
    pub enabled: bool,
    pub maker_fee_bps_crypto: Bps,
    pub taker_fee_bps_crypto: Bps,
    pub maker_fee_bps_rwa: Bps,
    pub taker_fee_bps_rwa: Bps,
}

impl VenueFeeSchedule {
    #[inline]
    pub const fn maker_bps(&self, cat: AssetCategory) -> Bps {
        match cat {
            AssetCategory::Rwa => self.maker_fee_bps_rwa,
            _ => self.maker_fee_bps_crypto,
        }
    }

    #[inline]
    pub const fn taker_bps(&self, cat: AssetCategory) -> Bps {
        match cat {
            AssetCategory::Rwa => self.taker_fee_bps_rwa,
            _ => self.taker_fee_bps_crypto,
        }
    }
}

#[derive(Debug, Clone)]
pub struct FundingArbConfig {
    pub execution_mode: PairExecutionMode,
    pub min_net_apr_pct_x100: i64,
    pub max_payback_hours: i64,
    /// Holding horizon (hours) over which round-trip entry/exit costs are amortized into `net_apr` (default 24h).
    pub cost_amortization_hours: i64,
    pub exit_min_apr_pct_x100: i64,
    pub exit_confirm_ticks: u32,
    pub fast_exit_apr_pct_x100: i64,
    pub fast_exit_confirm_ticks: u32,
    pub min_persistence_ticks: u32,
    pub max_mid_dev_bps: Bps,
    pub max_rt_cost_bps: Bps,
    pub min_bottleneck_top5_usd: Usd,
    pub target_pair_notional: Usd,
    pub max_slice_notional: Usd,
    pub max_basis_jump_bps: Bps,
    pub taker_slippage_bps: Bps,
    /// Extra adverse slippage modeled when Lighter 0-fee 300ms-delay account is used as Taker leg.
    pub lighter_taker_latency_cost_bps: Bps,
    pub rwa_rth_only: bool,
    pub maker_exit_enabled: bool,
    pub scale_in_enabled: bool,
    pub scale_in_cooldown_ms: i64,
    pub fees: [VenueFeeSchedule; 6],
    /// Config-driven per-venue account execution capabilities (e.g. Lighter 300ms passive maker restriction).
    pub venue_capabilities: VenueCapabilityTable,
    /// Deferred fail-closed validation error populated if infallible TOML parsing encountered an error.
    pub config_validation_error: Option<String>,
}

impl FundingArbConfig {
    /// Production-aligned configuration matching `config/arb5_funding.toml`.
    pub fn production_aligned() -> Self {
        let mut cfg = Self::synthetic_fixture();
        cfg.max_rt_cost_bps = Bps::from_int(25);
        cfg.min_persistence_ticks = 30;
        cfg.exit_confirm_ticks = 300;
        cfg.fast_exit_apr_pct_x100 = -2_000;
        cfg.fast_exit_confirm_ticks = 60;
        cfg.min_bottleneck_top5_usd = Usd::from_dollars(5_000);
        cfg.target_pair_notional = Usd::from_dollars(1_000);
        cfg.max_slice_notional = Usd::from_dollars(250);
        cfg.rwa_rth_only = true;
        cfg.maker_exit_enabled = true;
        cfg.scale_in_enabled = true;
        cfg.scale_in_cooldown_ms = 5_000;
        cfg
    }

    /// Fallible, strictly validated parser for `config/arb5_funding.toml`.
    pub fn try_from_arb5_toml_str(toml_text: &str) -> Result<Self, crate::model::CoreError> {
        let mut cfg = Self::production_aligned();
        let mut section = String::new();
        for raw_line in toml_text.lines() {
            let line = raw_line.split('#').next().unwrap_or("").trim();
            if line.is_empty() {
                continue;
            }
            if line.starts_with('[') && line.ends_with(']') {
                section = line[1..line.len() - 1].trim().to_string();
                continue;
            }
            let Some((k, v)) = line.split_once('=') else {
                continue;
            };
            let key = k.trim();
            let val = v.trim().trim_matches('"');
            if section == "strategy" {
                match key {
                    "execution_mode" => {
                        cfg.execution_mode = if val == "dual_taker" {
                            PairExecutionMode::DualTaker
                        } else {
                            PairExecutionMode::MakerTaker
                        };
                    }
                    "min_net_apr_pct" => {
                        if let Ok(f) = val.parse::<f64>() {
                            cfg.min_net_apr_pct_x100 = (f * 100.0).round() as i64;
                        }
                    }
                    "max_payback_hours" => {
                        if let Ok(f) = val.parse::<f64>() {
                            cfg.max_payback_hours = f.round() as i64;
                        }
                    }
                    "min_bottleneck_top5_usd" => {
                        if let Ok(f) = val.parse::<f64>() {
                            if let Some(u) = Usd::from_f64_lossy(f) {
                                cfg.min_bottleneck_top5_usd = u;
                            }
                        }
                    }
                    "max_rt_cost_bps" => {
                        if let Ok(f) = val.parse::<f64>() {
                            if let Some(b) = Bps::from_f64_lossy(f) {
                                cfg.max_rt_cost_bps = b;
                            }
                        }
                    }
                    "max_mid_dev_bps" => {
                        if let Ok(f) = val.parse::<f64>() {
                            if let Some(b) = Bps::from_f64_lossy(f) {
                                cfg.max_mid_dev_bps = b;
                            }
                        }
                    }
                    "min_persistence_ticks" => {
                        if let Ok(u) = val.parse::<u32>() {
                            cfg.min_persistence_ticks = u;
                        }
                    }
                    "exit_min_apr_pct" => {
                        if let Ok(f) = val.parse::<f64>() {
                            cfg.exit_min_apr_pct_x100 = (f * 100.0).round() as i64;
                        }
                    }
                    "exit_confirm_ticks" => {
                        if let Ok(u) = val.parse::<u32>() {
                            cfg.exit_confirm_ticks = u;
                        }
                    }
                    "fast_exit_apr_pct" => {
                        if let Ok(f) = val.parse::<f64>() {
                            cfg.fast_exit_apr_pct_x100 = (f * 100.0).round() as i64;
                        }
                    }
                    "fast_exit_confirm_ticks" => {
                        if let Ok(u) = val.parse::<u32>() {
                            cfg.fast_exit_confirm_ticks = u;
                        }
                    }
                    "rwa_rth_only" => {
                        cfg.rwa_rth_only = val == "true";
                    }
                    "maker_exit_enabled" => cfg.maker_exit_enabled = val == "true",
                    "scale_in_enabled" => {
                        cfg.scale_in_enabled = val == "true";
                    }
                    "maker_slice_notional_usd" => {
                        if let Ok(f) = val.parse::<f64>() {
                            if let Some(u) = Usd::from_f64_lossy(f) {
                                cfg.max_slice_notional = u;
                            }
                        }
                    }
                    "scale_in_cooldown_ms" => {
                        if let Ok(ms) = val.parse::<i64>() {
                            cfg.scale_in_cooldown_ms = ms;
                        }
                    }
                    "taker_max_slippage_bps" => {
                        if let Ok(f) = val.parse::<f64>() {
                            if let Some(b) = Bps::from_f64_lossy(f) {
                                cfg.taker_slippage_bps = b;
                            }
                        }
                    }
                    _ => {}
                }
            } else if section == "risk" {
                match key {
                    "target_pair_notional_usd" => {
                        if let Ok(f) = val.parse::<f64>() {
                            if let Some(u) = Usd::from_f64_lossy(f) {
                                cfg.target_pair_notional = u;
                            }
                        }
                    }
                    "max_basis_jump_bps" => {
                        if let Ok(f) = val.parse::<f64>() {
                            if let Some(b) = Bps::from_f64_lossy(f) {
                                cfg.max_basis_jump_bps = b;
                            }
                        }
                    }
                    _ => {}
                }
            } else if let Some(v_name) = section.strip_prefix("venues.") {
                if let Some(v) = Venue::from_str_opt(v_name) {
                    let sched = &mut cfg.fees[v.idx()];
                    match key {
                        "enabled" => sched.enabled = val == "true",
                        "maker_fee_bps_crypto" => {
                            if let Ok(f) = val.parse::<f64>() {
                                if let Some(b) = Bps::from_f64_lossy(f) {
                                    sched.maker_fee_bps_crypto = b;
                                }
                            }
                        }
                        "taker_fee_bps_crypto" => {
                            if let Ok(f) = val.parse::<f64>() {
                                if let Some(b) = Bps::from_f64_lossy(f) {
                                    sched.taker_fee_bps_crypto = b;
                                }
                            }
                        }
                        "maker_fee_bps_rwa" => {
                            if let Ok(f) = val.parse::<f64>() {
                                if let Some(b) = Bps::from_f64_lossy(f) {
                                    sched.maker_fee_bps_rwa = b;
                                }
                            }
                        }
                        "taker_fee_bps_rwa" => {
                            if let Ok(f) = val.parse::<f64>() {
                                if let Some(b) = Bps::from_f64_lossy(f) {
                                    sched.taker_fee_bps_rwa = b;
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
        cfg.venue_capabilities =
            crate::protocol_adapters::parse_venue_capabilities_from_toml_checked(toml_text)?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Validate strategy configuration invariants (including capability table vs enabled venues).
    pub fn validate(&self) -> Result<(), crate::model::CoreError> {
        if let Some(ref err) = self.config_validation_error {
            return Err(crate::model::CoreError::InvariantViolation(format!(
                "invalid FundingArbConfig: {err}"
            )));
        }
        let enabled: Vec<Venue> = Venue::ALL
            .iter()
            .copied()
            .filter(|v| self.fees[v.idx()].enabled)
            .collect();
        self.venue_capabilities.validate_for_venues(&enabled)?;
        Ok(())
    }

    /// Infallible convenience wrapper that fails CLOSED (`VenueCapabilityTable::deny_all()` +
    /// `config_validation_error`) on any invalid/contradictory TOML rather than silently allowing execution.
    pub fn from_arb5_toml_str(toml_text: &str) -> Self {
        match Self::try_from_arb5_toml_str(toml_text) {
            Ok(cfg) => cfg,
            Err(e) => {
                let mut cfg = Self::production_aligned();
                cfg.venue_capabilities = VenueCapabilityTable::deny_all();
                cfg.config_validation_error = Some(e.to_string());
                cfg
            }
        }
    }
}

impl Default for FundingArbConfig {
    fn default() -> Self {
        Self::production_aligned()
    }
}
impl FundingArbConfig {
    /// Accelerated synthetic timing. Preserve the same cost ceiling as the default.
    pub fn synthetic_fixture() -> Self {
        let mut fees = [VenueFeeSchedule {
            enabled: false,
            maker_fee_bps_crypto: Bps::ZERO,
            taker_fee_bps_crypto: Bps::from_tenths(35),
            maker_fee_bps_rwa: Bps::ZERO,
            taker_fee_bps_rwa: Bps::from_tenths(15),
        }; 6];
        fees[Venue::Bulk.idx()] = VenueFeeSchedule {
            enabled: true,
            maker_fee_bps_crypto: Bps::ZERO,
            taker_fee_bps_crypto: Bps::from_tenths(35),
            maker_fee_bps_rwa: Bps::ZERO,
            taker_fee_bps_rwa: Bps::from_tenths(15),
        };
        fees[Venue::Lighter.idx()] = VenueFeeSchedule {
            enabled: true,
            maker_fee_bps_crypto: Bps::ZERO,
            taker_fee_bps_crypto: Bps::ZERO,
            maker_fee_bps_rwa: Bps::ZERO,
            taker_fee_bps_rwa: Bps::ZERO,
        };
        fees[Venue::EntropyHl.idx()] = VenueFeeSchedule {
            enabled: true,
            maker_fee_bps_crypto: Bps::from_tenths(3),
            taker_fee_bps_crypto: Bps::from_tenths(9),
            maker_fee_bps_rwa: Bps::from_tenths(3),
            taker_fee_bps_rwa: Bps::from_tenths(9),
        };
        fees[Venue::Ondo.idx()] = VenueFeeSchedule {
            enabled: true,
            maker_fee_bps_crypto: Bps::from_int(2),
            taker_fee_bps_crypto: Bps::from_int(5),
            maker_fee_bps_rwa: Bps::from_int(2),
            taker_fee_bps_rwa: Bps::from_int(5),
        };

        Self {
            execution_mode: PairExecutionMode::MakerTaker,
            min_net_apr_pct_x100: 2_000,
            max_payback_hours: 24,
            cost_amortization_hours: 24,
            exit_min_apr_pct_x100: 500,
            exit_confirm_ticks: 2,
            fast_exit_apr_pct_x100: -2_000,
            fast_exit_confirm_ticks: 2,
            min_persistence_ticks: 1,
            max_mid_dev_bps: Bps::from_int(25),
            max_rt_cost_bps: Bps::from_int(25),
            min_bottleneck_top5_usd: Usd::from_dollars(1_000),
            target_pair_notional: Usd::from_dollars(500),
            max_slice_notional: Usd::from_dollars(500),
            max_basis_jump_bps: Bps::from_int(150),
            taker_slippage_bps: Bps::from_int(20),
            lighter_taker_latency_cost_bps: Bps::from_int(3),
            rwa_rth_only: false,
            maker_exit_enabled: false,
            scale_in_enabled: false,
            scale_in_cooldown_ms: 5_000,
            fees,
            venue_capabilities: VenueCapabilityTable::default(),
            config_validation_error: None,
        }
    }
}

/// US equity RTH UTC check (Mon-Fri 13:30 - 20:00 UTC, pure integer arithmetic).
#[inline]
pub fn is_us_rth_utc(now_ms: i64) -> bool {
    let secs = now_ms.div_euclid(1_000);
    let days_since_epoch = secs.div_euclid(86_400);
    // 1970-01-01 was Thursday (day 3 where Mon=0..Sun=6)
    let weekday = (days_since_epoch + 3).rem_euclid(7);
    if weekday >= 5 {
        return false; // Sat / Sun
    }
    let sec_of_day = secs.rem_euclid(86_400);
    // 13:30 UTC = 48_600s, 20:00 UTC = 72_000s
    (48_600..72_000).contains(&sec_of_day)
}

#[derive(Clone, Copy)]
struct BestCandidate {
    sym_idx: usize,
    category: AssetCategory,
    long_venue: Venue,
    short_venue: Venue,
    maker_venue: Venue,
    maker_side: Side,
    taker_venue: Venue,
    taker_side: Side,
    qty: Qty,
    maker_limit_px: Price,
    taker_limit_px: Price,
    target_notional: Usd,
    basis_bps: Bps,
    net_apr_x100: i64,
}

/// Cross-venue Funding Arbitrage Strategy.
pub struct FundingArbStrategy {
    pub cfg: FundingArbConfig,
    enabled_venues: SmallVec<[Venue; 6]>,
    persistence_counts: [FxHashMap<String, u32>; 36],
    low_carry_counts: FxHashMap<String, u32>,
    fast_exit_counts: FxHashMap<String, u32>,
    last_scale_in_ms: FxHashMap<String, i64>,
    evidence_bundle: Option<VerifiedEvidenceBundle>,
}

impl FundingArbStrategy {
    pub fn new(cfg: FundingArbConfig) -> Self {
        let mut enabled_venues = SmallVec::new();
        for &v in &Venue::ALL {
            if cfg.fees[v.idx()].enabled {
                enabled_venues.push(v);
            }
        }
        Self {
            cfg,
            enabled_venues,
            persistence_counts: std::array::from_fn(|_| FxHashMap::default()),
            low_carry_counts: FxHashMap::default(),
            fast_exit_counts: FxHashMap::default(),
            last_scale_in_ms: FxHashMap::default(),
            evidence_bundle: None,
        }
    }

    /// Attach candidate metrics for review. A strategy cannot certify its own live eligibility.
    pub fn with_verified_evidence(cfg: FundingArbConfig, bundle: VerifiedEvidenceBundle) -> Self {
        let mut s = Self::new(cfg);
        s.evidence_bundle = Some(bundle);
        s
    }

    #[inline]
    fn pair_id(symbol: &str, long_v: Venue, short_v: Venue) -> String {
        format!("{symbol}:{long_v}:{short_v}")
    }

    /// Select Maker & Taker legs respecting fee asymmetry AND Playbook §2.1 Lighter 300ms passive-making ban.
    #[inline]
    fn select_maker_taker_legs(
        &self,
        v_long: Venue,
        v_short: Venue,
        cat: AssetCategory,
    ) -> (Venue, Side, Venue, Side, Bps) {
        let fee_l = self.cfg.fees[v_long.idx()];
        let fee_s = self.cfg.fees[v_short.idx()];
        let cost_long_maker = fee_l.maker_bps(cat) + fee_s.taker_bps(cat);
        let cost_short_maker = fee_s.maker_bps(cat) + fee_l.taker_bps(cat);

        // Config-driven capability check (Playbook §2.1: never rest passive ALO Maker quotes on
        // venues whose account capability disallows passive making, e.g. Lighter 300ms Standard).
        let long_can_make = self.cfg.venue_capabilities.allows_passive_maker(v_long);
        let short_can_make = self.cfg.venue_capabilities.allows_passive_maker(v_short);
        let force_short_maker = self.cfg.execution_mode == PairExecutionMode::MakerTaker
            && !long_can_make
            && short_can_make;
        let force_long_maker = self.cfg.execution_mode == PairExecutionMode::MakerTaker
            && !short_can_make
            && long_can_make;

        let (maker_venue, maker_side, taker_venue, taker_side, mut entry_cost_bps) =
            if force_short_maker {
                (v_short, Side::Sell, v_long, Side::Buy, cost_short_maker)
            } else if force_long_maker || cost_long_maker <= cost_short_maker {
                (v_long, Side::Buy, v_short, Side::Sell, cost_long_maker)
            } else {
                (v_short, Side::Sell, v_long, Side::Buy, cost_short_maker)
            };

        if self.cfg.execution_mode == PairExecutionMode::DualTaker {
            entry_cost_bps = fee_l.taker_bps(cat) + fee_s.taker_bps(cat);
        }
        if taker_venue == Venue::Lighter
            || (self.cfg.execution_mode == PairExecutionMode::DualTaker
                && maker_venue == Venue::Lighter)
        {
            entry_cost_bps = entry_cost_bps + self.cfg.lighter_taker_latency_cost_bps;
        }
        (
            maker_venue,
            maker_side,
            taker_venue,
            taker_side,
            entry_cost_bps,
        )
    }

    #[inline]
    fn amortize_rt_cost_apr_x100(&self, rt_cost_bps: Bps) -> i64 {
        let horizon_h = self.cfg.cost_amortization_hours.max(1) as i128;
        // rt_cost_bps.raw() is in 1e-4 bp (1 bp = 10_000 = 0.01% = 1 x100 unit).
        // Annualized over (8760 / horizon_h) turns per year:
        ((rt_cost_bps.raw() as i128).saturating_mul(8_760) / (10_000i128.saturating_mul(horizon_h)))
            as i64
    }

    fn evaluate_exits_and_scale_in(
        &mut self,
        ctx: &StrategyContext<'_>,
        out_intents: &mut Vec<StrategyIntent>,
    ) {
        if ctx.oms.positions().is_empty() {
            return;
        }
        for pos in ctx.oms.positions().values() {
            if pos.state != PairState::PairedActive || pos.close_intent_active {
                continue;
            }
            if ctx
                .market
                .funding_fresh(pos.long_venue, &pos.symbol, ctx.now_ms)
                .is_none()
                || ctx
                    .market
                    .funding_fresh(pos.short_venue, &pos.symbol, ctx.now_ms)
                    .is_none()
            {
                self.fast_exit_counts.remove(&pos.pair_id);
                self.low_carry_counts.remove(&pos.pair_id);
                continue;
            }
            let Some(f_long) = ctx
                .market
                .funding_fresh(pos.long_venue, &pos.symbol, ctx.now_ms)
            else {
                continue;
            };
            let Some(f_short) = ctx
                .market
                .funding_fresh(pos.short_venue, &pos.symbol, ctx.now_ms)
            else {
                continue;
            };

            let spread_1h: Rate = f_short.rate_1h - f_long.rate_1h;
            let gross_apr_x100 = spread_1h.apr_pct_x100();

            // Fast adverse exit check
            if gross_apr_x100 <= self.cfg.fast_exit_apr_pct_x100 {
                let fc = self
                    .fast_exit_counts
                    .entry(pos.pair_id.clone())
                    .or_insert(0);
                *fc += 1;
                if *fc >= self.cfg.fast_exit_confirm_ticks {
                    out_intents.push(StrategyIntent::ClosePair {
                        pair_id: pos.pair_id.clone(),
                        urgent_ioc: true,
                        reason: format!("fast_adverse_carry_apr_x100={gross_apr_x100}"),
                    });
                    *fc = 0;
                    continue;
                }
            } else if !self.fast_exit_counts.is_empty() {
                self.fast_exit_counts.remove(&pos.pair_id);
            }

            // Normal carry-decay exit check
            if gross_apr_x100 < self.cfg.exit_min_apr_pct_x100 {
                let cnt = self
                    .low_carry_counts
                    .entry(pos.pair_id.clone())
                    .or_insert(0);
                *cnt += 1;
                if *cnt >= self.cfg.exit_confirm_ticks {
                    out_intents.push(StrategyIntent::ClosePair {
                        pair_id: pos.pair_id.clone(),
                        urgent_ioc: !self.cfg.maker_exit_enabled,
                        reason: format!("carry_decay_apr_x100={gross_apr_x100}"),
                    });
                    *cnt = 0;
                    continue;
                }
            } else if !self.low_carry_counts.is_empty() {
                self.low_carry_counts.remove(&pos.pair_id);
            }

            // Basis jump exit ONLY when both books are fresh & non-quarantined
            let Ok(bl) = ctx
                .market
                .check_book_usable(pos.long_venue, &pos.symbol, ctx.now_ms)
            else {
                continue;
            };
            let Ok(bs) = ctx
                .market
                .check_book_usable(pos.short_venue, &pos.symbol, ctx.now_ms)
            else {
                continue;
            };
            if let (Some(ml), Some(ms)) = (bl.mid(), bs.mid()) {
                if let Some(cur_basis) = ms.bps_diff_from(ml) {
                    if (cur_basis - pos.entry_basis_bps).abs() >= self.cfg.max_basis_jump_bps {
                        out_intents.push(StrategyIntent::ClosePair {
                            pair_id: pos.pair_id.clone(),
                            urgent_ioc: true,
                            reason: format!("basis_jump_exit:cur_bps={:.2}", cur_basis.to_f64()),
                        });
                        continue;
                    }
                }

                // Scale-in slice emission when carry remains strong & pair is below target_pair_notional!
                if self.cfg.scale_in_enabled
                    && !pos.reduction_only
                    && (pos.category != AssetCategory::Rwa
                        || !self.cfg.rwa_rth_only
                        || is_us_rth_utc(ctx.now_ms))
                    && f_long.step_size.is_positive()
                    && f_short.step_size.is_positive()
                    && bl.side_depth_usd(Side::Buy) >= self.cfg.min_bottleneck_top5_usd
                    && bs.side_depth_usd(Side::Sell) >= self.cfg.min_bottleneck_top5_usd
                    && !ctx.risk.is_halted()
                    && !ctx.oms.has_reconcile_locks()
                    && gross_apr_x100 >= self.cfg.min_net_apr_pct_x100
                    && ctx.oms.active_orders_for_pair(&pos.pair_id).is_empty()
                {
                    let basis_ok = ms
                        .bps_diff_from(ml)
                        .is_some_and(|b| b.abs() <= self.cfg.max_mid_dev_bps);
                    let last_si = self
                        .last_scale_in_ms
                        .get(&pos.pair_id)
                        .copied()
                        .unwrap_or(0);
                    let cur_notional = pos.long_notional.max(pos.short_notional);
                    let remaining_notional =
                        self.cfg.target_pair_notional.saturating_sub(cur_notional);
                    if basis_ok
                        && ctx.now_ms.saturating_sub(last_si) >= self.cfg.scale_in_cooldown_ms
                        && remaining_notional >= f_long.min_notional.max(f_short.min_notional)
                    {
                        let add_notional = remaining_notional.min(self.cfg.max_slice_notional);
                        let common_step = Qty::common_step(f_long.step_size, f_short.step_size);
                        let ref_mid = Price::midpoint(ml, ms);
                        let qty = Qty::from_notional_floor(add_notional, ref_mid)
                            .quantize_floor(common_step);
                        if qty >= f_long.min_qty
                            && qty >= f_short.min_qty
                            && qty.is_positive()
                            && ml.mul_qty(qty) >= f_long.min_notional
                            && ms.mul_qty(qty) >= f_short.min_notional
                        {
                            let (
                                default_mk,
                                default_mk_side,
                                default_tk,
                                default_tk_side,
                                entry_cost_bps,
                            ) = self.select_maker_taker_legs(
                                pos.long_venue,
                                pos.short_venue,
                                pos.category,
                            );
                            let maker_venue = pos
                                .preferred_maker_venue
                                .filter(|&v| {
                                    (v == pos.long_venue || v == pos.short_venue)
                                        && self.cfg.venue_capabilities.allows_passive_maker(v)
                                })
                                .unwrap_or(default_mk);
                            let (maker_side, taker_venue, taker_side) =
                                if maker_venue == pos.long_venue {
                                    (Side::Buy, pos.short_venue, Side::Sell)
                                } else {
                                    (Side::Sell, pos.long_venue, Side::Buy)
                                };
                            if !self
                                .cfg
                                .venue_capabilities
                                .allows_passive_maker(maker_venue)
                                || !self.cfg.venue_capabilities.allows_taker(taker_venue)
                            {
                                continue;
                            }
                            let _ = (default_mk_side, default_tk, default_tk_side);
                            let taker_book = if taker_venue == pos.long_venue {
                                &bl
                            } else {
                                &bs
                            };
                            let taker_mid = if taker_venue == pos.long_venue {
                                ml
                            } else {
                                ms
                            };
                            let fee_l = self.cfg.fees[pos.long_venue.idx()];
                            let fee_s = self.cfg.fees[pos.short_venue.idx()];
                            let exit_cost_bps =
                                fee_l.taker_bps(pos.category) + fee_s.taker_bps(pos.category);
                            let slip_ok = (|| -> Option<Bps> {
                                let entry_slip = taker_book
                                    .vwap_for_qty(taker_side, qty)?
                                    .bps_diff_from(taker_mid)?
                                    .abs();
                                let l_exit =
                                    bl.vwap_for_qty(Side::Sell, qty)?.bps_diff_from(ml)?.abs();
                                let s_exit =
                                    bs.vwap_for_qty(Side::Buy, qty)?.bps_diff_from(ms)?.abs();
                                let mut s = entry_slip + l_exit + s_exit;
                                if [pos.long_venue, pos.short_venue].contains(&Venue::Lighter) {
                                    s = s + self.cfg.lighter_taker_latency_cost_bps;
                                }
                                Some(entry_cost_bps + exit_cost_bps + s)
                            })();
                            let spread_1h_bps = spread_1h.to_bps();
                            let economics_ok = slip_ok.is_some_and(|rt_cost_bps| {
                                rt_cost_bps <= self.cfg.max_rt_cost_bps
                                    && spread_1h_bps.raw() > 0
                                    && (self.cfg.max_payback_hours <= 0
                                        || (rt_cost_bps.raw() as i128)
                                            <= (spread_1h_bps.raw() as i128)
                                                .saturating_mul(self.cfg.max_payback_hours as i128))
                                    && gross_apr_x100
                                        .saturating_sub(self.amortize_rt_cost_apr_x100(rt_cost_bps))
                                        >= self.cfg.min_net_apr_pct_x100
                            });
                            if economics_ok {
                                let quote_px = match maker_side {
                                    Side::Buy => bl.best_bid().map(|bid| {
                                        match ctx.market.known_tick_size(maker_venue, &pos.symbol) {
                                            Some(tick) => bid.quantize_floor(tick),
                                            None => bid,
                                        }
                                    }),
                                    Side::Sell => bs.best_ask().map(|ask| {
                                        match ctx.market.known_tick_size(maker_venue, &pos.symbol) {
                                            Some(tick) => ask.quantize_ceil(tick),
                                            None => ask,
                                        }
                                    }),
                                };
                                if let Some(limit_px) = quote_px.filter(|p| p.is_positive()) {
                                    self.last_scale_in_ms
                                        .insert(pos.pair_id.clone(), ctx.now_ms);
                                    out_intents.push(StrategyIntent::ScaleIn {
                                        pair_id: pos.pair_id.clone(),
                                        venue: maker_venue,
                                        symbol: pos.symbol.clone(),
                                        side: maker_side,
                                        qty,
                                        limit_px,
                                        reason: format!("scale_in_gross_apr_x100={gross_apr_x100}"),
                                    });
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    fn evaluate_entries(
        &mut self,
        ctx: &StrategyContext<'_>,
        out_intents: &mut Vec<StrategyIntent>,
    ) {
        if ctx.risk.is_halted() || ctx.oms.has_reconcile_locks() {
            for counts in &mut self.persistence_counts {
                counts.clear();
            }
            return;
        }

        let symbols = ctx.market.known_symbols();
        let has_positions = !ctx.oms.positions().is_empty();
        let slice_notional = self
            .cfg
            .target_pair_notional
            .min(self.cfg.max_slice_notional);

        let mut best: Option<BestCandidate> = None;
        // Track which `(slot, sym)` passed pre-persistence filters this tick so failed pairs reset to 0!
        let track_persistence = self.cfg.min_persistence_ticks > 1;
        let mut passed_this_tick: FxHashSet<(usize, usize)> = FxHashSet::default();

        for (sym_idx, sym) in symbols.iter().enumerate() {
            let sym_str = sym.as_str();
            if has_positions
                && ctx.oms.positions().values().any(|p| {
                    p.symbol == sym_str && (p.state != PairState::Flat || p.close_intent_active)
                })
            {
                continue;
            }

            type CandidateLeg<'a> = (
                Venue,
                &'a crate::model::BookSnapshot,
                &'a crate::model::FundingSnapshot,
                Price,
                Usd,
                Usd,
            );
            let mut legs: SmallVec<[CandidateLeg<'_>; 6]> = SmallVec::new();

            for &v in &self.enabled_venues {
                if let Ok(b) = ctx.market.check_book_usable(v, sym_str, ctx.now_ms) {
                    // CRITICAL P1-10: Require FRESH funding (`now_ms - recv_ms <= stale_funding_ms`)!
                    if let Some(f) = ctx.market.funding_fresh(v, sym_str, ctx.now_ms) {
                        if let Some(mid) = b.mid() {
                            legs.push((
                                v,
                                b,
                                f,
                                mid,
                                b.side_depth_usd(Side::Buy),
                                b.side_depth_usd(Side::Sell),
                            ));
                        }
                    }
                }
            }

            if legs.len() < 2 {
                continue;
            }

            for i in 0..legs.len() {
                let (v_long, b_long, f_long, mid_long, depth_long, _) = legs[i];
                if depth_long < self.cfg.min_bottleneck_top5_usd || !f_long.step_size.is_positive()
                {
                    continue;
                }
                let cat = f_long.category;
                if cat == AssetCategory::Rwa && self.cfg.rwa_rth_only && !is_us_rth_utc(ctx.now_ms)
                {
                    continue;
                }
                let fee_l = self.cfg.fees[v_long.idx()];

                for j in 0..legs.len() {
                    if i == j {
                        continue;
                    }
                    let (v_short, b_short, f_short, mid_short, _, depth_short) = legs[j];
                    if cat == AssetCategory::Unknown
                        || f_short.category != cat
                        || depth_short < self.cfg.min_bottleneck_top5_usd
                        || !f_short.step_size.is_positive()
                    {
                        continue;
                    }

                    let spread_1h = f_short.rate_1h - f_long.rate_1h;
                    let gross_apr_x100 = spread_1h.apr_pct_x100();
                    if gross_apr_x100 < self.cfg.min_net_apr_pct_x100 {
                        continue;
                    }

                    let Some(basis_bps) = mid_short.bps_diff_from(mid_long) else {
                        continue;
                    };
                    if basis_bps.abs() > self.cfg.max_mid_dev_bps {
                        continue;
                    }

                    let fee_s = self.cfg.fees[v_short.idx()];
                    let (maker_venue, maker_side, taker_venue, taker_side, entry_cost_bps) =
                        self.select_maker_taker_legs(v_long, v_short, cat);
                    // Strictly honor VenueCapabilityTable in Strategy layer (consistent with Risk & EMS):
                    let legs_capable = match self.cfg.execution_mode {
                        PairExecutionMode::MakerTaker => {
                            self.cfg
                                .venue_capabilities
                                .allows_passive_maker(maker_venue)
                                && self.cfg.venue_capabilities.allows_taker(taker_venue)
                        }
                        PairExecutionMode::DualTaker => {
                            self.cfg.venue_capabilities.allows_taker(v_long)
                                && self.cfg.venue_capabilities.allows_taker(v_short)
                        }
                    };
                    if !legs_capable {
                        continue;
                    }

                    let common_step = Qty::common_step(f_long.step_size, f_short.step_size);
                    let ref_mid = Price::midpoint(mid_long, mid_short);
                    let qty = Qty::from_notional_floor(slice_notional, ref_mid)
                        .quantize_floor(common_step);
                    if qty < f_long.min_qty || qty < f_short.min_qty || qty.is_zero() {
                        continue;
                    }
                    let actual_notional = ref_mid.mul_qty(qty);
                    if actual_notional < f_long.min_notional
                        || actual_notional < f_short.min_notional
                    {
                        continue;
                    }

                    // Estimate VWAP entry slippage on taker leg from L2 book!
                    let (maker_book, taker_book) = if maker_venue == v_long {
                        (b_long, b_short)
                    } else {
                        (b_short, b_long)
                    };
                    let taker_mid = if taker_venue == v_long {
                        mid_long
                    } else {
                        mid_short
                    };
                    let vwap_slip_bps = match taker_book.vwap_for_qty(taker_side, qty) {
                        Some(vwap) => vwap
                            .bps_diff_from(taker_mid)
                            .map(|d| d.abs())
                            .unwrap_or(Bps::ZERO),
                        None => continue, // Insufficient L2 depth for slice qty!
                    };

                    let exit_cost_bps = fee_l.taker_bps(cat) + fee_s.taker_bps(cat);
                    let mut slippage = vwap_slip_bps;
                    let slip = |book: &crate::model::BookSnapshot, side, mid| {
                        book.vwap_for_qty(side, qty)?
                            .bps_diff_from(mid)
                            .map(|d| d.abs())
                    };
                    let Some(long_exit) = slip(b_long, Side::Sell, mid_long) else {
                        continue;
                    };
                    let Some(short_exit) = slip(b_short, Side::Buy, mid_short) else {
                        continue;
                    };
                    slippage = slippage + long_exit + short_exit;
                    if self.cfg.execution_mode == PairExecutionMode::DualTaker {
                        let Some(first) = slip(
                            maker_book,
                            maker_side,
                            if maker_venue == v_long {
                                mid_long
                            } else {
                                mid_short
                            },
                        ) else {
                            continue;
                        };
                        slippage = slippage + first;
                    }
                    if [v_long, v_short].contains(&Venue::Lighter) {
                        slippage = slippage + self.cfg.lighter_taker_latency_cost_bps;
                    }
                    let rt_cost_bps = entry_cost_bps + exit_cost_bps + slippage;
                    if rt_cost_bps > self.cfg.max_rt_cost_bps {
                        continue;
                    }

                    // Payback hours check: rt_cost_bps / spread_1h_bps <= max_payback_hours
                    let spread_1h_bps = spread_1h.to_bps();
                    if spread_1h_bps.raw() <= 0 {
                        continue;
                    }
                    if self.cfg.max_payback_hours > 0
                        && (rt_cost_bps.raw() as i128)
                            > (spread_1h_bps.raw() as i128)
                                .saturating_mul(self.cfg.max_payback_hours as i128)
                    {
                        continue;
                    }

                    let rt_cost_apr_x100 = self.amortize_rt_cost_apr_x100(rt_cost_bps);
                    let net_apr_x100 = gross_apr_x100.saturating_sub(rt_cost_apr_x100);
                    if net_apr_x100 < self.cfg.min_net_apr_pct_x100 {
                        continue;
                    }

                    let slot = v_long.idx() * 6 + v_short.idx();
                    if track_persistence {
                        passed_this_tick.insert((slot, sym_idx));
                        let pcount = if let Some(c) = self.persistence_counts[slot].get_mut(sym_str)
                        {
                            *c += 1;
                            *c
                        } else {
                            self.persistence_counts[slot].insert(sym.clone(), 1);
                            1
                        };
                        if pcount < self.cfg.min_persistence_ticks {
                            continue;
                        }
                    }

                    if let Some(ref b) = best {
                        if net_apr_x100 <= b.net_apr_x100 {
                            continue;
                        }
                    }

                    let maker_limit_px = match self.cfg.execution_mode {
                        PairExecutionMode::MakerTaker => match maker_side {
                            Side::Buy => match maker_book.best_bid() {
                                Some(p) => match ctx.market.known_tick_size(maker_venue, sym_str) {
                                    Some(tick) => p.quantize_floor(tick),
                                    None => p,
                                },
                                None => continue,
                            },
                            Side::Sell => match maker_book.best_ask() {
                                Some(p) => match ctx.market.known_tick_size(maker_venue, sym_str) {
                                    Some(tick) => p.quantize_ceil(tick),
                                    None => p,
                                },
                                None => continue,
                            },
                        },
                        PairExecutionMode::DualTaker => match maker_side {
                            Side::Buy => match maker_book.best_ask() {
                                Some(p) => ctx.market.quantize_taker_limit_px(
                                    maker_venue,
                                    sym_str,
                                    Side::Buy,
                                    p,
                                    p.shift_bps(self.cfg.taker_slippage_bps),
                                ),
                                None => continue,
                            },
                            Side::Sell => match maker_book.best_bid() {
                                Some(p) => ctx.market.quantize_taker_limit_px(
                                    maker_venue,
                                    sym_str,
                                    Side::Sell,
                                    p,
                                    p.shift_bps(-self.cfg.taker_slippage_bps),
                                ),
                                None => continue,
                            },
                        },
                    };
                    let taker_limit_px = match taker_side {
                        Side::Buy => match taker_book.best_ask() {
                            Some(p) => ctx.market.quantize_taker_limit_px(
                                taker_venue,
                                sym_str,
                                Side::Buy,
                                p,
                                p.shift_bps(self.cfg.taker_slippage_bps),
                            ),
                            None => continue,
                        },
                        Side::Sell => match taker_book.best_bid() {
                            Some(p) => ctx.market.quantize_taker_limit_px(
                                taker_venue,
                                sym_str,
                                Side::Sell,
                                p,
                                p.shift_bps(-self.cfg.taker_slippage_bps),
                            ),
                            None => continue,
                        },
                    };
                    if !maker_limit_px.is_positive() || !taker_limit_px.is_positive() {
                        continue;
                    }

                    best = Some(BestCandidate {
                        sym_idx,
                        category: cat,
                        long_venue: v_long,
                        short_venue: v_short,
                        maker_venue,
                        maker_side,
                        taker_venue,
                        taker_side,
                        qty,
                        maker_limit_px,
                        taker_limit_px,
                        target_notional: actual_notional,
                        basis_bps,
                        net_apr_x100,
                    });
                }
            }
        }

        // CRITICAL P1-10: Reset persistence counter for any pair that did NOT pass this tick!
        if track_persistence {
            for (slot, map) in self.persistence_counts.iter_mut().enumerate() {
                if map.is_empty() {
                    continue;
                }
                map.retain(|sym, _| {
                    symbols
                        .iter()
                        .position(|s| s == sym)
                        .map(|si| passed_this_tick.contains(&(slot, si)))
                        .unwrap_or(false)
                });
            }
        }

        if let Some(c) = best {
            let sym = &symbols[c.sym_idx];
            out_intents.push(StrategyIntent::OpenPair {
                pair_id: Self::pair_id(sym, c.long_venue, c.short_venue),
                symbol: sym.clone(),
                category: c.category,
                long_venue: c.long_venue,
                short_venue: c.short_venue,
                maker_venue: c.maker_venue,
                maker_side: c.maker_side,
                taker_venue: c.taker_venue,
                taker_side: c.taker_side,
                mode: self.cfg.execution_mode,
                qty: c.qty,
                maker_limit_px: c.maker_limit_px,
                taker_limit_px: c.taker_limit_px,
                target_notional: c.target_notional,
                entry_basis_bps: c.basis_bps,
                reason: format!("funding_arb_net_apr_x100={}", c.net_apr_x100),
            });
        }
    }
}

impl Strategy for FundingArbStrategy {
    fn metadata(&self) -> StrategyMetadata {
        StrategyMetadata {
            id: "funding_arb",
            version: "2.1.0",
            // CRITICAL P1-11: Default to `ObservationOnly` until an audited `VerifiedEvidenceBundle`
            // with >= 50 live positive trades, markout, and net PnL is attached!
            evidence_status: EvidenceStatus::ObservationOnly,
            edge_hypothesis: "Delta-neutral cross-venue perpetual funding carry between asymmetric-fee venues capturing persistent positive funding spreads exceeding round-trip fees, VWAP slippage, and Lighter 300ms latency cost.",
            min_live_trades_required: 50,
            evidence_bundle: self.evidence_bundle.clone(),
        }
    }

    fn on_tick(&mut self, ctx: &StrategyContext<'_>, out_intents: &mut Vec<StrategyIntent>) {
        if self.cfg.validate().is_err() {
            return;
        }
        self.evaluate_exits_and_scale_in(ctx, out_intents);
        self.evaluate_entries(ctx, out_intents);
    }

    fn reset(&mut self) {
        for m in &mut self.persistence_counts {
            m.clear();
        }
        self.low_carry_counts.clear();
        self.fast_exit_counts.clear();
        self.last_scale_in_ms.clear();
    }

    fn venue_capabilities(&self) -> Option<VenueCapabilityTable> {
        Some(self.cfg.venue_capabilities)
    }

    fn configured_venues(&self) -> Vec<Venue> {
        self.enabled_venues.iter().copied().collect()
    }

    fn config_validation_error(&self) -> Option<&str> {
        self.cfg.config_validation_error.as_deref()
    }
}
