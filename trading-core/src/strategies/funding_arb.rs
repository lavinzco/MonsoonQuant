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
    EvidenceStatus, Strategy, StrategyContext, StrategyMetadata, StrategyRejection,
    VerifiedEvidenceBundle,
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
    /// Sub-hour fractional payback precision parsed from TOML (in seconds) when `max_payback_hours`
    /// was specified as a floating-point duration (e.g. `0.4` hours = `1440` seconds).
    pub max_payback_seconds_override: Option<i64>,
    /// Maximum duration (ms) an open `PairedActive` pair may run with a stale funding feed before
    /// emitting a protective `ClosePair` (`<= 0` disables timeout exit).
    pub max_open_pair_stale_funding_ms: i64,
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

    /// Effective payback limit in seconds, preserving exact fractional hours parsed from TOML
    /// while honoring direct struct mutations to `max_payback_hours`.
    #[inline]
    pub fn effective_max_payback_seconds(&self) -> i64 {
        if let Some(secs) = self.max_payback_seconds_override {
            let ceil_h = ((secs + 3_599) / 3_600).max(1);
            if self.max_payback_hours == ceil_h {
                return secs;
            }
        }
        if self.max_payback_hours <= 0 {
            0
        } else {
            self.max_payback_hours.saturating_mul(3_600)
        }
    }

    /// Fallible, strictly validated parser for `config/arb5_funding.toml`.
    pub fn try_from_arb5_toml_str(toml_text: &str) -> Result<Self, crate::model::CoreError> {
        use crate::model::CoreError;
        fn parse_bool(sec: &str, key: &str, val: &str) -> Result<bool, CoreError> {
            match val {
                "true" => Ok(true),
                "false" => Ok(false),
                other => Err(CoreError::InvariantViolation(format!(
                    "invalid boolean for [{sec}].{key}: '{other}'"
                ))),
            }
        }
        fn parse_finite_f64(sec: &str, key: &str, val: &str) -> Result<f64, CoreError> {
            let f = val.parse::<f64>().map_err(|_| {
                CoreError::InvariantViolation(format!(
                    "invalid number for [{sec}].{key}: '{val}'"
                ))
            })?;
            if !f.is_finite() {
                return Err(CoreError::InvariantViolation(format!(
                    "non-finite number for [{sec}].{key}: '{val}'"
                )));
            }
            Ok(f)
        }
        fn parse_pos_u32(sec: &str, key: &str, val: &str) -> Result<u32, CoreError> {
            let u = val.parse::<u32>().map_err(|_| {
                CoreError::InvariantViolation(format!(
                    "invalid positive integer for [{sec}].{key}: '{val}'"
                ))
            })?;
            if u == 0 {
                return Err(CoreError::InvariantViolation(format!(
                    "[{sec}].{key} must be >= 1, got 0"
                )));
            }
            Ok(u)
        }
        fn parse_non_neg_i64(sec: &str, key: &str, val: &str) -> Result<i64, CoreError> {
            let n = val.parse::<i64>().map_err(|_| {
                CoreError::InvariantViolation(format!(
                    "invalid integer for [{sec}].{key}: '{val}'"
                ))
            })?;
            if n < 0 {
                return Err(CoreError::InvariantViolation(format!(
                    "[{sec}].{key} must be >= 0, got {n}"
                )));
            }
            Ok(n)
        }
        fn parse_pos_usd(sec: &str, key: &str, val: &str) -> Result<Usd, CoreError> {
            let f = parse_finite_f64(sec, key, val)?;
            if f <= 0.0 {
                return Err(CoreError::InvariantViolation(format!(
                    "[{sec}].{key} must be > 0, got {f}"
                )));
            }
            Usd::from_f64_lossy(f)
                .filter(|u| u.is_positive())
                .ok_or_else(|| {
                    CoreError::InvariantViolation(format!(
                        "out-of-range USD for [{sec}].{key}: '{val}'"
                    ))
                })
        }
        fn parse_non_neg_usd(sec: &str, key: &str, val: &str) -> Result<Usd, CoreError> {
            let f = parse_finite_f64(sec, key, val)?;
            if f < 0.0 {
                return Err(CoreError::InvariantViolation(format!(
                    "[{sec}].{key} must be >= 0, got {f}"
                )));
            }
            Usd::from_f64_lossy(f).ok_or_else(|| {
                CoreError::InvariantViolation(format!(
                    "out-of-range USD for [{sec}].{key}: '{val}'"
                ))
            })
        }
        fn parse_signed_bps(sec: &str, key: &str, val: &str) -> Result<Bps, CoreError> {
            let f = parse_finite_f64(sec, key, val)?;
            Bps::from_f64_lossy(f).ok_or_else(|| {
                CoreError::InvariantViolation(format!(
                    "out-of-range bps for [{sec}].{key}: '{val}'"
                ))
            })
        }
        fn parse_non_neg_bps(sec: &str, key: &str, val: &str) -> Result<Bps, CoreError> {
            let f = parse_finite_f64(sec, key, val)?;
            if f < 0.0 {
                return Err(CoreError::InvariantViolation(format!(
                    "[{sec}].{key} must be >= 0, got {f}"
                )));
            }
            Bps::from_f64_lossy(f).ok_or_else(|| {
                CoreError::InvariantViolation(format!(
                    "out-of-range bps for [{sec}].{key}: '{val}'"
                ))
            })
        }
        fn parse_pos_bps(sec: &str, key: &str, val: &str) -> Result<Bps, CoreError> {
            let f = parse_finite_f64(sec, key, val)?;
            if f <= 0.0 {
                return Err(CoreError::InvariantViolation(format!(
                    "[{sec}].{key} must be > 0, got {f}"
                )));
            }
            Bps::from_f64_lossy(f)
                .filter(|b| b.raw() > 0)
                .ok_or_else(|| {
                    CoreError::InvariantViolation(format!(
                        "out-of-range bps for [{sec}].{key}: '{val}'"
                    ))
                })
        }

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
                        cfg.execution_mode = match val {
                            "dual_taker" => PairExecutionMode::DualTaker,
                            "maker_taker" => PairExecutionMode::MakerTaker,
                            other => {
                                return Err(CoreError::InvariantViolation(format!(
                                    "invalid [strategy].execution_mode: '{other}'"
                                )));
                            }
                        };
                    }
                    "min_net_apr_pct" => {
                        let f = parse_finite_f64("strategy", key, val)?;
                        cfg.min_net_apr_pct_x100 = (f * 100.0).round() as i64;
                    }
                    "max_payback_hours" => {
                        let f = parse_finite_f64("strategy", key, val)?;
                        if f <= 0.0 {
                            return Err(CoreError::InvariantViolation(format!(
                                "[strategy].max_payback_hours must be > 0, got {f}"
                            )));
                        }
                        let secs = (f * 3_600.0).round() as i64;
                        if secs <= 0 {
                            return Err(CoreError::InvariantViolation(format!(
                                "[strategy].max_payback_hours too small: {f}"
                            )));
                        }
                        cfg.max_payback_hours = (f.ceil() as i64).max(1);
                        cfg.max_payback_seconds_override = Some(secs);
                    }
                    "min_bottleneck_top5_usd" => {
                        cfg.min_bottleneck_top5_usd = parse_non_neg_usd("strategy", key, val)?;
                    }
                    "max_rt_cost_bps" => {
                        cfg.max_rt_cost_bps = parse_non_neg_bps("strategy", key, val)?;
                    }
                    "max_mid_dev_bps" => {
                        cfg.max_mid_dev_bps = parse_non_neg_bps("strategy", key, val)?;
                    }
                    "min_persistence_ticks" => {
                        cfg.min_persistence_ticks = parse_pos_u32("strategy", key, val)?;
                    }
                    "exit_min_apr_pct" => {
                        let f = parse_finite_f64("strategy", key, val)?;
                        cfg.exit_min_apr_pct_x100 = (f * 100.0).round() as i64;
                    }
                    "exit_confirm_ticks" => {
                        cfg.exit_confirm_ticks = parse_pos_u32("strategy", key, val)?;
                    }
                    "fast_exit_apr_pct" => {
                        let f = parse_finite_f64("strategy", key, val)?;
                        cfg.fast_exit_apr_pct_x100 = (f * 100.0).round() as i64;
                    }
                    "fast_exit_confirm_ticks" => {
                        cfg.fast_exit_confirm_ticks = parse_pos_u32("strategy", key, val)?;
                    }
                    "rwa_rth_only" => {
                        cfg.rwa_rth_only = parse_bool("strategy", key, val)?;
                    }
                    "maker_exit_enabled" => {
                        cfg.maker_exit_enabled = parse_bool("strategy", key, val)?;
                    }
                    "scale_in_enabled" => {
                        cfg.scale_in_enabled = parse_bool("strategy", key, val)?;
                    }
                    "maker_slice_notional_usd" => {
                        cfg.max_slice_notional = parse_pos_usd("strategy", key, val)?;
                    }
                    "scale_in_cooldown_ms" => {
                        cfg.scale_in_cooldown_ms = parse_non_neg_i64("strategy", key, val)?;
                    }
                    "taker_max_slippage_bps" => {
                        cfg.taker_slippage_bps = parse_non_neg_bps("strategy", key, val)?;
                    }
                    _ => {}
                }
            } else if section == "risk" {
                match key {
                    "target_pair_notional_usd" => {
                        cfg.target_pair_notional = parse_pos_usd("risk", key, val)?;
                    }
                    "max_basis_jump_bps" => {
                        cfg.max_basis_jump_bps = parse_pos_bps("risk", key, val)?;
                    }
                    _ => {}
                }
            } else if let Some(v_name) = section.strip_prefix("venues.") {
                if let Some(v) = Venue::from_str_opt(v_name) {
                    let sched = &mut cfg.fees[v.idx()];
                    match key {
                        "enabled" => sched.enabled = parse_bool(&section, key, val)?,
                        "maker_fee_bps_crypto" => {
                            sched.maker_fee_bps_crypto = parse_signed_bps(&section, key, val)?;
                        }
                        "taker_fee_bps_crypto" => {
                            sched.taker_fee_bps_crypto = parse_non_neg_bps(&section, key, val)?;
                        }
                        "maker_fee_bps_rwa" => {
                            sched.maker_fee_bps_rwa = parse_signed_bps(&section, key, val)?;
                        }
                        "taker_fee_bps_rwa" => {
                            sched.taker_fee_bps_rwa = parse_non_neg_bps(&section, key, val)?;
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
        if self.max_payback_hours < 0 {
            return Err(crate::model::CoreError::InvariantViolation(format!(
                "FundingArbConfig max_payback_hours cannot be negative ({})",
                self.max_payback_hours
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
            max_payback_seconds_override: None,
            max_open_pair_stale_funding_ms: 300_000,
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

/// Convert days since Unix epoch (1970-01-01) to Gregorian `(year, month 1..=12, day 1..=31)`.
#[inline]
fn civil_from_days(days_since_epoch: i64) -> (i32, u32, u32) {
    let z = days_since_epoch + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u32;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = (y + i64::from(m <= 2)) as i32;
    (year, m, d)
}

/// Convert Gregorian `(year, month 1..=12, day 1..=31)` to days since Unix epoch (1970-01-01).
#[inline]
fn days_from_civil(year: i32, month: u32, day: u32) -> i64 {
    let y = i64::from(year) - i64::from(month <= 2);
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u32;
    let mp = if month > 2 { month - 3 } else { month + 9 };
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + (doe as i64) - 719_468
}

/// Weekday `0..=6` (`Mon=0 .. Sun=6`) for a Gregorian civil date.
#[inline]
fn weekday_mon0(year: i32, month: u32, day: u32) -> u32 {
    (days_from_civil(year, month, day) + 3).rem_euclid(7) as u32
}

/// Day-of-month (`1..=31`) of the `nth` (1-indexed) occurrence of `target_weekday_mon0` in `(year, month)`.
#[inline]
fn nth_weekday_of_month(year: i32, month: u32, target_weekday_mon0: u32, nth: u32) -> u32 {
    let first_wd = weekday_mon0(year, month, 1);
    let offset = (target_weekday_mon0 + 7 - first_wd) % 7;
    1 + offset + 7 * (nth - 1)
}

/// Gregorian Easter Sunday `(month, day)` via the exact Anonymous Gregorian algorithm.
#[inline]
fn easter_sunday_md(year: i32) -> (u32, u32) {
    let a = year.rem_euclid(19);
    let b = year / 100;
    let c = year.rem_euclid(100);
    let d = b / 4;
    let e = b.rem_euclid(4);
    let f = (b + 8) / 25;
    let g = (b - f + 1) / 3;
    let h = (19 * a + b - d - g + 15).rem_euclid(30);
    let i = c / 4;
    let k = c.rem_euclid(4);
    let l = (32 + 2 * e + 2 * i - h - k).rem_euclid(7);
    let m = (a + 11 * h + 22 * l) / 451;
    let month = ((h + l - 7 * m + 114) / 31) as u32;
    let day = ((h + l - 7 * m + 114).rem_euclid(31) + 1) as u32;
    (month, day)
}

/// Check if a weekday `(year, month, day)` (`Mon..Fri`) is an observed NYSE full-day holiday.
#[inline]
fn is_nyse_holiday(year: i32, month: u32, day: u32) -> bool {
    // Helper for fixed-date holidays observed on Fri if Sat, Mon if Sun.
    let matches_observed = |h_year: i32, h_month: u32, h_day: u32| -> bool {
        let wd = weekday_mon0(h_year, h_month, h_day);
        let obs_days = match wd {
            5 => days_from_civil(h_year, h_month, h_day) - 1, // Saturday -> preceding Friday
            6 => days_from_civil(h_year, h_month, h_day) + 1, // Sunday -> following Monday
            _ => days_from_civil(h_year, h_month, h_day),
        };
        days_from_civil(year, month, day) == obs_days
    };

    // 1. New Year's Day (Jan 1; per NYSE Rule 7.2, observed on Mon Jan 2 if Jan 1 is Sunday,
    //    NEVER on preceding Fri Dec 31 when Jan 1 is Saturday).
    let jan1_wd = weekday_mon0(year, 1, 1);
    if (month == 1 && day == 1 && jan1_wd < 5) || (month == 1 && day == 2 && jan1_wd == 6) {
        return true;
    }
    // 2. Martin Luther King, Jr. Day (3rd Monday of January, >= 1998)
    if year >= 1998 && month == 1 && day == nth_weekday_of_month(year, 1, 0, 3) {
        return true;
    }
    // 3. Washington's Birthday / Presidents' Day (3rd Monday of February)
    if month == 2 && day == nth_weekday_of_month(year, 2, 0, 3) {
        return true;
    }
    // 4. Good Friday (2 days before Easter Sunday)
    let (em, ed) = easter_sunday_md(year);
    if days_from_civil(year, month, day) == days_from_civil(year, em, ed) - 2 {
        return true;
    }
    // 5. Memorial Day (last Monday of May)
    if month == 5 {
        let last_may_wd = weekday_mon0(year, 5, 31);
        let last_mon = 31 - last_may_wd; // Mon=0 -> 31, Tue=1 -> 30, ..., Sun=6 -> 25
        if day == last_mon {
            return true;
        }
    }
    // 6. Juneteenth National Independence Day (June 19, >= 2022)
    if year >= 2022 && matches_observed(year, 6, 19) {
        return true;
    }
    // 7. Independence Day (July 4)
    if matches_observed(year, 7, 4) {
        return true;
    }
    // 8. Labor Day (1st Monday of September)
    if month == 9 && day == nth_weekday_of_month(year, 9, 0, 1) {
        return true;
    }
    // 9. Thanksgiving Day (4th Thursday of November; Thu=3)
    if month == 11 && day == nth_weekday_of_month(year, 11, 3, 4) {
        return true;
    }
    // 10. Christmas Day (December 25)
    if matches_observed(year, 12, 25) {
        return true;
    }
    false
}

/// US Eastern Daylight Saving Time check at exact UTC timestamp:
/// 2nd Sunday of March 07:00 UTC (02:00 EST) to 1st Sunday of November 06:00 UTC (02:00 EDT).
#[inline]
fn is_us_eastern_dst_utc(year: i32, month: u32, day: u32, sec_of_day_utc: i64) -> bool {
    match month {
        1 | 2 | 12 => false,
        4..=10 => true,
        3 => {
            let dst_start_day = nth_weekday_of_month(year, 3, 6, 2); // 2nd Sunday (Sun=6)
            if day < dst_start_day {
                false
            } else if day > dst_start_day {
                true
            } else {
                sec_of_day_utc >= 7 * 3_600
            }
        }
        11 => {
            let dst_end_day = nth_weekday_of_month(year, 11, 6, 1); // 1st Sunday (Sun=6)
            if day < dst_end_day {
                true
            } else if day > dst_end_day {
                false
            } else {
                sec_of_day_utc < 6 * 3_600
            }
        }
        _ => false,
    }
}

/// Check if a non-holiday weekday `(year, month, day)` is an NYSE 13:00 ET early-close day:
/// - Day after Thanksgiving (Friday after 4th Thursday of November)
/// - Christmas Eve (December 24, when weekday and not already the observed Christmas full-day holiday)
/// - Independence Day Eve (July 3, when weekday and not already the observed July 4 full-day holiday)
#[inline]
fn is_nyse_early_close(year: i32, month: u32, day: u32) -> bool {
    // Day after Thanksgiving (Friday after 4th Thursday of November; Thu=3)
    if month == 11 && day == nth_weekday_of_month(year, 11, 3, 4) + 1 {
        return true;
    }
    // Weekday December 24 (full-day Dec 25 observed holiday when Dec 25 is Saturday is already
    // filtered out by `is_nyse_holiday` before this helper is consulted).
    if month == 12 && day == 24 {
        return true;
    }
    // Weekday July 3 (full-day July 4 observed holiday when July 4 is Saturday is already
    // filtered out by `is_nyse_holiday` before this helper is consulted).
    if month == 7 && day == 3 {
        return true;
    }
    false
}

/// US equity RTH UTC check (09:30 - 16:00 America/New_York, or 09:30 - 13:00 on NYSE early-close
/// days: 13:30-20:00/17:00 UTC in EDT, 14:30-21:00/18:00 UTC in EST, excluding weekends & holidays).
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
    let (year, month, day) = civil_from_days(days_since_epoch);
    if is_nyse_holiday(year, month, day) {
        return false;
    }
    let early_close = is_nyse_early_close(year, month, day);
    if is_us_eastern_dst_utc(year, month, day, sec_of_day) {
        // EDT (UTC-4): 09:30-16:00 ET = 13:30-20:00 UTC (48_600..72_000); 13:00 ET = 17:00 UTC (61_200)
        let end_sec = if early_close { 61_200 } else { 72_000 };
        (48_600..end_sec).contains(&sec_of_day)
    } else {
        // EST (UTC-5): 09:30-16:00 ET = 14:30-21:00 UTC (52_200..75_600); 13:00 ET = 18:00 UTC (64_800)
        let end_sec = if early_close { 64_800 } else { 75_600 };
        (52_200..end_sec).contains(&sec_of_day)
    }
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

/// Tracks a persistence/confirmation count alongside the last counted `(recv_ms, seq)` stamp of
/// BOTH funding legs so a single cached/frozen funding snapshot can never satisfy multi-tick
/// persistence or exit confirmation on its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FundingConfirmCounter {
    count: u32,
    long_stamp: (i64, u64),
    short_stamp: (i64, u64),
}

impl FundingConfirmCounter {
    #[inline]
    fn new(long_stamp: (i64, u64), short_stamp: (i64, u64)) -> Self {
        Self {
            count: 1,
            long_stamp,
            short_stamp,
        }
    }

    /// Increment only when BOTH legs have delivered a newer `(recv_ms, seq)` snapshot since the
    /// last counted observation.
    #[inline]
    fn observe(&mut self, long_stamp: (i64, u64), short_stamp: (i64, u64)) -> u32 {
        if long_stamp != self.long_stamp && short_stamp != self.short_stamp {
            self.count = self.count.saturating_add(1);
            self.long_stamp = long_stamp;
            self.short_stamp = short_stamp;
        }
        self.count
    }
}

/// Cross-venue Funding Arbitrage Strategy.
pub struct FundingArbStrategy {
    pub cfg: FundingArbConfig,
    instance_id: Option<String>,
    enabled_venues: SmallVec<[Venue; 6]>,
    persistence_counts: [FxHashMap<String, FundingConfirmCounter>; 36],
    low_carry_counts: FxHashMap<String, FundingConfirmCounter>,
    fast_exit_counts: FxHashMap<String, FundingConfirmCounter>,
    stale_funding_since_ms: FxHashMap<String, i64>,
    last_scale_in_ms: FxHashMap<String, i64>,
    evidence_bundle: Option<VerifiedEvidenceBundle>,
    rejections: Vec<StrategyRejection>,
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
            instance_id: None,
            enabled_venues,
            persistence_counts: std::array::from_fn(|_| FxHashMap::default()),
            low_carry_counts: FxHashMap::default(),
            fast_exit_counts: FxHashMap::default(),
            stale_funding_since_ms: FxHashMap::default(),
            last_scale_in_ms: FxHashMap::default(),
            evidence_bundle: None,
            rejections: Vec::new(),
        }
    }

    /// Assign a stable logical `strategy_instance_id` for multi-instance deployment.
    pub fn with_instance_id(mut self, instance_id: impl Into<String>) -> Self {
        let id = instance_id.into();
        if !id.trim().is_empty() {
            self.instance_id = Some(id);
        }
        self
    }

    /// Inspect rejections routed back to this strategy instance by `TradingEngine`.
    pub fn rejections(&self) -> &[StrategyRejection] {
        &self.rejections
    }

    pub fn drain_rejections(&mut self) -> Vec<StrategyRejection> {
        std::mem::take(&mut self.rejections)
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
                self.stale_funding_since_ms.remove(&pos.pair_id);
                self.fast_exit_counts.remove(&pos.pair_id);
                self.low_carry_counts.remove(&pos.pair_id);
                continue;
            }

            // 1. Price-based basis-jump exit MUST run independently of funding freshness so a stalled
            //    funding channel can NEVER disable cross-venue basis divergence protection!
            let usable_books = match (
                ctx.market
                    .check_book_usable(pos.long_venue, &pos.symbol, ctx.now_ms),
                ctx.market
                    .check_book_usable(pos.short_venue, &pos.symbol, ctx.now_ms),
            ) {
                (Ok(bl), Ok(bs)) => Some((bl, bs)),
                _ => None,
            };
            if let Some((bl, bs)) = usable_books {
                if let (Some(ml), Some(ms)) = (bl.mid(), bs.mid()) {
                    if let Some(cur_basis) = ms.bps_diff_from(ml) {
                        if (cur_basis - pos.entry_basis_bps).abs() >= self.cfg.max_basis_jump_bps {
                            out_intents.push(StrategyIntent::ClosePair {
                                pair_id: pos.pair_id.clone(),
                                urgent_ioc: !self.cfg.maker_exit_enabled,
                                reason: format!("basis_jump_exit:cur_bps={:.2}", cur_basis.to_f64()),
                            });
                            continue;
                        }
                    }
                }
            }

            let f_long_opt = ctx
                .market
                .funding_fresh(pos.long_venue, &pos.symbol, ctx.now_ms);
            let f_short_opt = ctx
                .market
                .funding_fresh(pos.short_venue, &pos.symbol, ctx.now_ms);
            let (Some(f_long), Some(f_short)) = (f_long_opt, f_short_opt) else {
                // Pause (do NOT reset) `fast_exit_counts` / `low_carry_counts` across brief
                // funding gaps so intermittent staleness cannot permanently defeat carry-decay exits.
                let since = *self
                    .stale_funding_since_ms
                    .entry(pos.pair_id.clone())
                    .or_insert(ctx.now_ms);
                if self.cfg.max_open_pair_stale_funding_ms > 0
                    && ctx.now_ms.saturating_sub(since) >= self.cfg.max_open_pair_stale_funding_ms
                {
                    out_intents.push(StrategyIntent::ClosePair {
                        pair_id: pos.pair_id.clone(),
                        urgent_ioc: !self.cfg.maker_exit_enabled,
                        reason: format!(
                            "stale_funding_exit:elapsed_ms={}",
                            ctx.now_ms.saturating_sub(since)
                        ),
                    });
                }
                continue;
            };
            self.stale_funding_since_ms.remove(&pos.pair_id);

            let long_stamp = (f_long.recv_ms, f_long.seq);
            let short_stamp = (f_short.recv_ms, f_short.seq);
            let spread_1h: Rate = f_short.rate_1h - f_long.rate_1h;
            let gross_apr_x100 = spread_1h.apr_pct_x100();

            // Fast adverse exit check (requires distinct fresh funding snapshots on both legs)
            if gross_apr_x100 <= self.cfg.fast_exit_apr_pct_x100 {
                let fc = if let Some(entry) = self.fast_exit_counts.get_mut(&pos.pair_id) {
                    entry.observe(long_stamp, short_stamp)
                } else {
                    self.fast_exit_counts.insert(
                        pos.pair_id.clone(),
                        FundingConfirmCounter::new(long_stamp, short_stamp),
                    );
                    1
                };
                if fc >= self.cfg.fast_exit_confirm_ticks {
                    out_intents.push(StrategyIntent::ClosePair {
                        pair_id: pos.pair_id.clone(),
                        urgent_ioc: !self.cfg.maker_exit_enabled,
                        reason: format!("fast_adverse_carry_apr_x100={gross_apr_x100}"),
                    });
                    self.fast_exit_counts.remove(&pos.pair_id);
                    continue;
                }
            } else if !self.fast_exit_counts.is_empty() {
                self.fast_exit_counts.remove(&pos.pair_id);
            }

            // Normal carry-decay exit check (requires distinct fresh funding snapshots on both legs)
            if gross_apr_x100 < self.cfg.exit_min_apr_pct_x100 {
                let cnt = if let Some(entry) = self.low_carry_counts.get_mut(&pos.pair_id) {
                    entry.observe(long_stamp, short_stamp)
                } else {
                    self.low_carry_counts.insert(
                        pos.pair_id.clone(),
                        FundingConfirmCounter::new(long_stamp, short_stamp),
                    );
                    1
                };
                if cnt >= self.cfg.exit_confirm_ticks {
                    out_intents.push(StrategyIntent::ClosePair {
                        pair_id: pos.pair_id.clone(),
                        urgent_ioc: !self.cfg.maker_exit_enabled,
                        reason: format!("carry_decay_apr_x100={gross_apr_x100}"),
                    });
                    self.low_carry_counts.remove(&pos.pair_id);
                    continue;
                }
            } else if !self.low_carry_counts.is_empty() {
                self.low_carry_counts.remove(&pos.pair_id);
            }

            let Some((bl, bs)) = usable_books else {
                continue;
            };
            if let (Some(ml), Some(ms)) = (bl.mid(), bs.mid()) {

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
                    && !ctx.oms.blocks_entry(&pos.symbol)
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
                        let total_left = self.cfg.target_pair_notional.min(ctx.risk.cfg.max_pair_notional)
                            .saturating_sub(cur_notional);
                        let add_notional = reserve_final_slice(total_left, remaining_notional.min(self.cfg.max_slice_notional),
                            f_long.min_notional.max(f_short.min_notional));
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
                            let adverse_basis_bps = ms
                                .bps_diff_from(ml)
                                .map(|b| if b.raw() < 0 { -b } else { Bps::ZERO })
                                .unwrap_or(Bps::ZERO);
                            let payback_secs = self.cfg.effective_max_payback_seconds();
                            let spread_1h_bps = spread_1h.to_bps();
                            let economics_ok = slip_ok.is_some_and(|base_rt_cost_bps| {
                                let rt_cost_bps = base_rt_cost_bps + adverse_basis_bps;
                                rt_cost_bps <= self.cfg.max_rt_cost_bps
                                    && spread_1h_bps.raw() > 0
                                    && (payback_secs <= 0
                                        || (rt_cost_bps.raw() as i128).saturating_mul(3_600)
                                            <= (spread_1h_bps.raw() as i128)
                                                .saturating_mul(payback_secs as i128))
                                    && gross_apr_x100
                                        .saturating_sub(self.amortize_rt_cost_apr_x100(rt_cost_bps))
                                        >= self.cfg.min_net_apr_pct_x100
                            });
                            if economics_ok {
                                let f_maker = if maker_venue == pos.long_venue {
                                    f_long
                                } else {
                                    f_short
                                };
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
                                if let Some(limit_px) = quote_px
                                    .filter(|p| p.is_positive() && p.mul_qty(qty) >= f_maker.min_notional)
                                {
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
        if ctx.risk.is_halted() {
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
            if ctx.oms.blocks_entry(sym_str) { continue; }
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

                    let (maker_book, taker_book) = if maker_venue == v_long {
                        (b_long, b_short)
                    } else {
                        (b_short, b_long)
                    };
                    let (f_maker, f_taker) = if maker_venue == v_long {
                        (f_long, f_short)
                    } else {
                        (f_short, f_long)
                    };
                    let taker_mid = if taker_venue == v_long {
                        mid_long
                    } else {
                        mid_short
                    };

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

                    // Enforce each venue's `min_notional` against BOTH its own mid AND its actual
                    // submitted order price (never rely solely on blended `ref_mid * qty`!).
                    let actual_notional = ref_mid.mul_qty(qty);
                    if mid_long.mul_qty(qty) < f_long.min_notional
                        || mid_short.mul_qty(qty) < f_short.min_notional
                        || maker_limit_px.mul_qty(qty) < f_maker.min_notional
                        || taker_mid.min(taker_limit_px).mul_qty(qty) < f_taker.min_notional
                    {
                        continue;
                    }

                    // Estimate VWAP entry slippage on taker leg from L2 book!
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
                    // Charge adverse signed entry basis (`max(0, -basis_bps)`, i.e. buying dearer
                    // long venue and shorting cheaper short venue) into round-trip cost, payback, and net APR!
                    let adverse_basis_bps = if basis_bps.raw() < 0 {
                        -basis_bps
                    } else {
                        Bps::ZERO
                    };
                    let rt_cost_bps = entry_cost_bps + exit_cost_bps + slippage + adverse_basis_bps;
                    if rt_cost_bps > self.cfg.max_rt_cost_bps {
                        continue;
                    }

                    // Payback check: rt_cost_bps / spread_1h_bps <= effective_max_payback_hours
                    let spread_1h_bps = spread_1h.to_bps();
                    if spread_1h_bps.raw() <= 0 {
                        continue;
                    }
                    let payback_secs = self.cfg.effective_max_payback_seconds();
                    if payback_secs > 0
                        && (rt_cost_bps.raw() as i128).saturating_mul(3_600)
                            > (spread_1h_bps.raw() as i128).saturating_mul(payback_secs as i128)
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
                        let long_stamp = (f_long.recv_ms, f_long.seq);
                        let short_stamp = (f_short.recv_ms, f_short.seq);
                        passed_this_tick.insert((slot, sym_idx));
                        let pcount = if let Some(c) = self.persistence_counts[slot].get_mut(sym_str)
                        {
                            c.observe(long_stamp, short_stamp)
                        } else {
                            self.persistence_counts[slot].insert(
                                sym.clone(),
                                FundingConfirmCounter::new(long_stamp, short_stamp),
                            );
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

    fn strategy_instance_id(&self) -> String {
        self.instance_id
            .clone()
            .unwrap_or_else(|| self.metadata().id.to_string())
    }

    fn on_tick(&mut self, ctx: &StrategyContext<'_>, out_intents: &mut Vec<StrategyIntent>) {
        if self.cfg.validate().is_err() {
            return;
        }
        self.evaluate_exits_and_scale_in(ctx, out_intents);
        self.evaluate_entries(ctx, out_intents);
    }

    fn on_intent_rejected(&mut self, rejection: &StrategyRejection) {
        self.rejections.push(rejection.clone());
    }

    fn reset(&mut self) {
        for m in &mut self.persistence_counts {
            m.clear();
        }
        self.low_carry_counts.clear();
        self.fast_exit_counts.clear();
        self.stale_funding_since_ms.clear();
        self.last_scale_in_ms.clear();
        self.rejections.clear();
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


// Leave a tradable final slice when the excess over a full slice is too
// small for either venue. Never exceed the slice limit or the pair budget.
fn reserve_final_slice(left: Usd, cap: Usd, minimum: Usd) -> Usd {
    let next = left.min(cap);
    let tail = left.saturating_sub(next);
    let reserve = minimum + Usd::from_dollars(1);
    if tail > Usd::ZERO && tail < reserve && left >= reserve + reserve {
        return left.saturating_sub(reserve).min(next);
    }
    next
}

#[test]
fn brent_top_up_does_not_leave_an_eight_dollar_tail() {
    let u = Usd::from_dollars;
    for (left, expected) in [(508,250),(258,207),(51,51),(250,250),(400,250)] {
        assert_eq!(reserve_final_slice(u(left),u(250),u(50)), u(expected));
    }
}
