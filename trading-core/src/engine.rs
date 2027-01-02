//! Unified Single-Writer Core Trading Engine.
//!
//! Coordinates `MarketState`, `SingleWriterOms`, `RiskManager`, `Ledger`, `Ems`, and any `Strategy`
//! implementing the Strategy Adapter Contract inside one deterministic single-writer event loop:
//! - Enforces `check_execution_env_gate` at startup AND before executing risk-increasing intents.
//! - Evaluates Risk BEFORE polling/hedging so pre-existing losses latch StopLoss before any new hedge.
//! - Synchronizes confirmed execution fills from `Ems` into `Ledger` immediately.
//! - Commits `FundingSettlement` + `PairPosition::accrued_funding_usd` in ONE SQLite transaction
//!   and reconciles funding on startup recovery.
//! - Executes protective `CancelRiskOrders`/`ClosePair` even if stop-loss persistence fails.

use crate::ems::{Ems, EmsConfig, ProtectiveReduceContext};
use crate::fixed::{Price, Qty, Usd};
use crate::ledger::{FillPageIngestOutcome, Ledger};
use crate::market::{MarketConfig, MarketState};
use crate::model::{
    validate_snapshot_observation, CoreError, CoreEvent, FeeStatus, FillRecord, GatewayError,
    OrderReport, OrderRole, OrderStatus, OrderType, Side, SnapshotTiming, StrategyIntent,
    TimestampPrecision, Venue, VenueGateway,
};
use crate::oms::SingleWriterOms;
use crate::risk::{RiskAction, RiskConfig, RiskDecision, RiskManager};
use crate::storage::Storage;
use crate::strategies::{
    check_execution_env_gate, ExecutionEnvironment, Strategy, StrategyContext,
};
use std::sync::Arc;

/// Configuration bundle for `TradingEngine`.
#[derive(Debug, Clone, Default)]
pub struct EngineConfig {
    pub execution_env: ExecutionEnvironment,
    pub market: MarketConfig,
    pub ems: EmsConfig,
    pub risk: RiskConfig,
    /// Trusted enabled venues parsed from configuration (used for capability validation & cutover coverage).
    pub configured_venues: Vec<Venue>,
    /// Deferred fail-closed validation error if infallible TOML parsing encountered an error.
    pub config_validation_error: Option<String>,
    /// Minimum interval between active-order query polls (`0` = every tick, e.g. for deterministic sim).
    pub order_poll_interval_ms: i64,
    /// Minimum interval between fill-history pagination polls when history is complete (`0` = every tick).
    pub fills_backfill_interval_ms: i64,
    /// Minimum interval between full-account snapshot reconciliations when clean (`0` = every tick).
    pub snapshot_reconcile_interval_ms: i64,
    /// Minimum interval between account funding settlement polls (`0` = every tick).
    pub funding_backfill_interval_ms: i64,
}

impl EngineConfig {
    /// Production-aligned intervals preventing REST polling storms while bypassing throttles on locks/gaps.
    pub fn production_aligned() -> Self {
        Self {
            execution_env: ExecutionEnvironment::OfflineSim,
            market: MarketConfig::default(),
            ems: EmsConfig::default(),
            risk: RiskConfig::default(),
            configured_venues: Vec::new(),
            config_validation_error: None,
            order_poll_interval_ms: 1_000,
            fills_backfill_interval_ms: 2_000,
            snapshot_reconcile_interval_ms: 15_000,
            funding_backfill_interval_ms: 60_000,
        }
    }

    /// Validate all engine, risk, EMS, and capability invariants (fail-closed on any direct bypass).
    pub fn validate(&self) -> Result<(), CoreError> {
        if let Some(ref err) = self.config_validation_error {
            return Err(CoreError::InvariantViolation(format!(
                "invalid EngineConfig: {err}"
            )));
        }
        if self.risk.venue_capabilities != self.ems.venue_capabilities {
            return Err(CoreError::InvariantViolation(
                "EngineConfig capability mismatch: risk.venue_capabilities != ems.venue_capabilities"
                    .into(),
            ));
        }
        if !self.risk.hourly_stop_loss_usd.is_positive()
            || !self.risk.daily_stop_loss_usd.is_positive()
            || !self.risk.max_unhedged_usd.is_positive()
        {
            return Err(CoreError::InvariantViolation(
                "EngineConfig risk thresholds (hourly_stop_loss_usd, daily_stop_loss_usd, max_unhedged_usd) must be strictly positive"
                    .into(),
            ));
        }
        if !(0..=10_000).contains(&self.risk.l1_min_free_margin_bps)
            || !(0..=10_000).contains(&self.risk.l2_equity_ratio_bps)
            || !(0..=10_000).contains(&self.risk.l3_equity_ratio_bps)
        {
            return Err(CoreError::InvariantViolation(format!(
                "EngineConfig margin ratios must be within [0, 10000] bps (got l1={}, l2={}, l3={})",
                self.risk.l1_min_free_margin_bps,
                self.risk.l2_equity_ratio_bps,
                self.risk.l3_equity_ratio_bps
            )));
        }
        if self.risk.l3_equity_ratio_bps > self.risk.l2_equity_ratio_bps {
            return Err(CoreError::InvariantViolation(format!(
                "EngineConfig l3_equity_ratio_bps ({}) must be <= l2_equity_ratio_bps ({})",
                self.risk.l3_equity_ratio_bps, self.risk.l2_equity_ratio_bps
            )));
        }
        self.risk
            .venue_capabilities
            .validate_for_venues(&self.configured_venues)?;
        Ok(())
    }

    /// Fallible, strictly validated parser for `config/arb5_funding.toml`.
    pub fn try_from_arb5_toml_str(toml_text: &str) -> Result<Self, CoreError> {
        fn parse_bool(sec: &str, key: &str, val: &str) -> Result<bool, CoreError> {
            match val {
                "true" => Ok(true),
                "false" => Ok(false),
                other => Err(CoreError::InvariantViolation(format!(
                    "invalid boolean for [{sec}].{key}: '{other}'"
                ))),
            }
        }
        fn parse_pos_i64(sec: &str, key: &str, val: &str) -> Result<i64, CoreError> {
            let n = val.parse::<i64>().map_err(|_| {
                CoreError::InvariantViolation(format!(
                    "invalid integer for [{sec}].{key}: '{val}'"
                ))
            })?;
            if n <= 0 {
                return Err(CoreError::InvariantViolation(format!(
                    "[{sec}].{key} must be > 0, got {n}"
                )));
            }
            Ok(n)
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
        fn parse_pos_usize(sec: &str, key: &str, val: &str) -> Result<usize, CoreError> {
            let n = val.parse::<usize>().map_err(|_| {
                CoreError::InvariantViolation(format!(
                    "invalid positive integer for [{sec}].{key}: '{val}'"
                ))
            })?;
            if n == 0 {
                return Err(CoreError::InvariantViolation(format!(
                    "[{sec}].{key} must be > 0, got 0"
                )));
            }
            Ok(n)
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
                        "out-of-range USD value for [{sec}].{key}: '{val}'"
                    ))
                })
        }
        fn parse_non_neg_bps(sec: &str, key: &str, val: &str) -> Result<crate::fixed::Bps, CoreError> {
            let f = parse_finite_f64(sec, key, val)?;
            if f < 0.0 {
                return Err(CoreError::InvariantViolation(format!(
                    "[{sec}].{key} must be >= 0, got {f}"
                )));
            }
            crate::fixed::Bps::from_f64_lossy(f).ok_or_else(|| {
                CoreError::InvariantViolation(format!(
                    "out-of-range bps value for [{sec}].{key}: '{val}'"
                ))
            })
        }
        fn parse_pos_bps(sec: &str, key: &str, val: &str) -> Result<crate::fixed::Bps, CoreError> {
            let f = parse_finite_f64(sec, key, val)?;
            if f <= 0.0 {
                return Err(CoreError::InvariantViolation(format!(
                    "[{sec}].{key} must be > 0, got {f}"
                )));
            }
            crate::fixed::Bps::from_f64_lossy(f)
                .filter(|b| b.raw() > 0)
                .ok_or_else(|| {
                    CoreError::InvariantViolation(format!(
                        "out-of-range bps value for [{sec}].{key}: '{val}'"
                    ))
                })
        }
        fn parse_unit_ratio_bps(sec: &str, key: &str, val: &str) -> Result<i64, CoreError> {
            let f = parse_finite_f64(sec, key, val)?;
            if !(0.0..=1.0).contains(&f) {
                return Err(CoreError::InvariantViolation(format!(
                    "[{sec}].{key} ratio must be in [0.0, 1.0], got {f}"
                )));
            }
            Ok((f * 10_000.0).round() as i64)
        }

        let mut cfg = Self::production_aligned();
        let mut section = String::new();
        let mut enabled = [false; 6];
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
            if let Some(v_name) = section.strip_prefix("venues.") {
                let Some(venue) = Venue::from_str_opt(v_name) else {
                    return Err(CoreError::InvariantViolation(format!(
                        "unknown venue section '[venues.{v_name}]'"
                    )));
                };
                match key {
                    "enabled" => {
                        enabled[venue.idx()] = parse_bool(&section, key, val)?;
                    }
                    "rest_url" | "ws_url" | "hip3_dex" | "account_tier" => {}
                    "chain_id" | "order_latency_ms" => {
                        let _ = parse_non_neg_i64(&section, key, val)?;
                    }
                    "funding_interval_h" => {
                        let f = parse_finite_f64(&section, key, val)?;
                        cfg.ems.hourly_settlement[venue.idx()] = f == 1.0;
                        if f <= 0.0 {
                            return Err(CoreError::InvariantViolation(format!(
                                "[{section}].{key} must be > 0, got {f}"
                            )));
                        }
                    }
                    "maker_fee_bps_crypto"
                    | "taker_fee_bps_crypto"
                    | "maker_fee_bps_rwa"
                    | "taker_fee_bps_rwa" => {
                        let _ = parse_finite_f64(&section, key, val)?;
                    }
                    "allow_passive_maker"
                    | "allow_passive_reduce_maker"
                    | "allow_taker" => {
                        let _ = parse_bool(&section, key, val)?;
                    }
                    other => {
                        return Err(CoreError::InvariantViolation(format!(
                            "unknown key '[{section}].{other}'"
                        )));
                    }
                }
                continue;
            }
            match section.as_str() {
                "transport" => match key {
                    "stale_book_ms" => {
                        cfg.market.stale_book_ms = parse_pos_i64("transport", key, val)?;
                    }
                    "stale_funding_ms" => {
                        cfg.market.stale_funding_ms = parse_pos_i64("transport", key, val)?;
                    }
                    "uds_path" | "tcp_addr" => {}
                    "book_levels" | "discovery_interval_secs" | "min_overlap_venues" => {
                        let _ = parse_pos_i64("transport", key, val)?;
                    }
                    other => {
                        return Err(CoreError::InvariantViolation(format!(
                            "unknown key '[transport].{other}'"
                        )));
                    }
                },
                "strategy" => match key {
                    "maker_quote_timeout_ms" => {
                        cfg.ems.maker_quote_timeout_ms = parse_pos_i64("strategy", key, val)?;
                    }
                    "taker_max_slippage_bps" => {
                        cfg.ems.taker_max_slippage_bps = parse_non_neg_bps("strategy", key, val)?;
                    }
                    "unhedged_timeout_ms" => {
                        cfg.ems.unhedged_timeout_ms = parse_pos_i64("strategy", key, val)?;
                    }
                    "maker_exit_enabled" => {
                        cfg.ems.maker_exit_enabled = parse_bool("strategy", key, val)?;
                    }
                    "eval_interval_ms" => {
                        cfg.order_poll_interval_ms = parse_non_neg_i64("strategy", key, val)?;
                    }
                    "execution_mode" => {
                        if val != "maker_taker" && val != "dual_taker" {
                            return Err(CoreError::InvariantViolation(format!(
                                "invalid [strategy].execution_mode: '{val}'"
                            )));
                        }
                    }
                    "symbol_allowlist" | "symbol_blocklist" => {}
                    "min_net_apr_pct"
                    | "exit_min_apr_pct"
                    | "fast_exit_apr_pct"
                    | "rotation_min_gain_apr_pct" => {
                        let _ = parse_finite_f64("strategy", key, val)?;
                    }
                    "max_payback_hours"
                    | "maker_slice_notional_usd"
                    | "maker_requote_bps" => {
                        let f = parse_finite_f64("strategy", key, val)?;
                        if f <= 0.0 {
                            return Err(CoreError::InvariantViolation(format!(
                                "[strategy].{key} must be > 0, got {f}"
                            )));
                        }
                    }
                    "min_bottleneck_top5_usd" | "max_rt_cost_bps" | "max_mid_dev_bps" => {
                        let f = parse_finite_f64("strategy", key, val)?;
                        if f < 0.0 {
                            return Err(CoreError::InvariantViolation(format!(
                                "[strategy].{key} must be >= 0, got {f}"
                            )));
                        }
                    }
                    "min_persistence_ticks"
                    | "exit_confirm_ticks"
                    | "fast_exit_confirm_ticks" => {
                        let _ = parse_pos_i64("strategy", key, val)?;
                    }
                    "scale_in_cooldown_ms" => {
                        let _ = parse_non_neg_i64("strategy", key, val)?;
                    }
                    "scale_in_enabled" | "enable_rotation" | "rwa_rth_only" => {
                        let _ = parse_bool("strategy", key, val)?;
                    }
                    other => {
                        return Err(CoreError::InvariantViolation(format!(
                            "unknown key '[strategy].{other}'"
                        )));
                    }
                },
                "risk" => match key {
                    "max_pair_notional_usd" => {
                        cfg.risk.max_pair_notional = parse_pos_usd("risk", key, val)?;
                    }
                    "max_venue_notional_usd" => {
                        cfg.risk.max_venue_notional = parse_pos_usd("risk", key, val)?;
                    }
                    "max_gross_notional_usd" => {
                        cfg.risk.max_gross_notional = parse_pos_usd("risk", key, val)?;
                    }
                    "max_concurrent_pairs" => {
                        cfg.risk.max_concurrent_pairs = parse_pos_usize("risk", key, val)?;
                    }
                    "max_unhedged_usd" => {
                        let u = parse_pos_usd("risk", key, val)?;
                        cfg.risk.max_unhedged_usd = u;
                        cfg.ems.max_unhedged_usd = u;
                    }
                    "hourly_stop_loss_usd" => {
                        cfg.risk.hourly_stop_loss_usd = parse_pos_usd("risk", key, val)?;
                    }
                    "daily_stop_loss_usd" => {
                        cfg.risk.daily_stop_loss_usd = parse_pos_usd("risk", key, val)?;
                    }
                    "max_basis_jump_bps" => {
                        cfg.market.max_tick_jump_bps = parse_pos_bps("risk", key, val)?;
                    }
                    "l1_min_free_margin_ratio" => {
                        cfg.risk.l1_min_free_margin_bps = parse_unit_ratio_bps("risk", key, val)?;
                    }
                    "l2_equity_ratio" => {
                        cfg.risk.l2_equity_ratio_bps = parse_unit_ratio_bps("risk", key, val)?;
                    }
                    "l3_equity_ratio" => {
                        cfg.risk.l3_equity_ratio_bps = parse_unit_ratio_bps("risk", key, val)?;
                    }
                    "margin_poll_interval_ms" => {
                        cfg.snapshot_reconcile_interval_ms = parse_non_neg_i64("risk", key, val)?;
                    }
                    "total_capital_usd" | "target_pair_notional_usd" => {
                        let _ = parse_pos_usd("risk", key, val)?;
                    }
                    "liquidity_fraction"
                    | "l2_min_free_margin_ratio"
                    | "l3_min_free_margin_ratio" => {
                        let _ = parse_unit_ratio_bps("risk", key, val)?;
                    }
                    "pre_open_safe_leverage"
                    | "pre_open_margin_buffer"
                    | "l1_max_effective_leverage"
                    | "l2_max_effective_leverage"
                    | "l3_max_effective_leverage" => {
                        let f = parse_finite_f64("risk", key, val)?;
                        if f <= 0.0 {
                            return Err(CoreError::InvariantViolation(format!(
                                "[risk].{key} must be > 0, got {f}"
                            )));
                        }
                    }
                    "venue_margin_guard_enabled" => {
                        let enabled_guard = parse_bool("risk", key, val)?;
                        if !enabled_guard {
                            return Err(CoreError::InvariantViolation(
                                "[risk].venue_margin_guard_enabled cannot be disabled in trading-core"
                                    .into(),
                            ));
                        }
                    }
                    other => {
                        return Err(CoreError::InvariantViolation(format!(
                            "unknown key '[risk].{other}'"
                        )));
                    }
                },
                "storage" => match key {
                    "data_dir" | "sqlite_filename" | "jsonl_filename" | "stop_loss_prefix" => {}
                    other => {
                        return Err(CoreError::InvariantViolation(format!(
                            "unknown key '[storage].{other}'"
                        )));
                    }
                },
                other_sec => {
                    return Err(CoreError::InvariantViolation(format!(
                        "unknown config section '[{other_sec}]'"
                    )));
                }
            }
        }
        let caps = crate::protocol_adapters::parse_venue_capabilities_from_toml_checked(toml_text)?;
        cfg.configured_venues = Venue::ALL
            .iter()
            .copied()
            .filter(|v| enabled[v.idx()])
            .collect();
        cfg.risk.venue_capabilities = caps;
        cfg.ems.venue_capabilities = caps;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Infallible convenience parser that fails CLOSED (`VenueCapabilityTable::deny_all()` +
    /// `config_validation_error`) on any malformed or contradictory TOML!
    pub fn from_arb5_toml_str(toml_text: &str) -> Self {
        match Self::try_from_arb5_toml_str(toml_text) {
            Ok(cfg) => cfg,
            Err(e) => {
                let mut cfg = Self::production_aligned();
                cfg.risk.venue_capabilities = crate::model::VenueCapabilityTable::deny_all();
                cfg.ems.venue_capabilities = crate::model::VenueCapabilityTable::deny_all();
                cfg.config_validation_error = Some(e.to_string());
                cfg
            }
        }
    }
}

/// Deterministic single-writer core engine.
pub struct TradingEngine {
    execution_env: ExecutionEnvironment,
    order_poll_interval_ms: i64,
    fills_backfill_interval_ms: i64,
    snapshot_reconcile_interval_ms: i64,
    funding_backfill_interval_ms: i64,
    last_order_poll_ms: Option<i64>,
    last_fills_backfill_ms: [Option<i64>; 6],
    last_snapshot_reconcile_ms: [Option<i64>; 6],
    last_funding_backfill_ms: [Option<i64>; 6],
    venue_fills_backoff_until_ms: [i64; 6],
    venue_snapshot_backoff_until_ms: [i64; 6],
    venue_funding_backoff_until_ms: [i64; 6],
    venue_fills_failures: [u32; 6],
    venue_snapshot_failures: [u32; 6],
    venue_funding_failures: [u32; 6],
    last_snapshot_timing: [Option<SnapshotTiming>; 6],
    wall_clock: Option<Arc<dyn Fn() -> i64 + Send + Sync>>,
    clock_ms: i64,
    incomplete_history: [bool; 6],
    /// Per-venue clean account-snapshot reconciliation status since startup or last disconnect/reconnect.
    venue_reconciled: [bool; 6],
    /// True after restart with persisted state until a full clean `reconcile_snapshots` completes.
    startup_reconcile_barrier: bool,
    /// Per-venue barrier raised on disconnect/reconnect until clean account snapshot reconciliation completes.
    venue_reconnect_barrier: [bool; 6],
    /// Trusted enabled venues from EngineConfig + Strategy (used by Cutover full-venue coverage union).
    configured_venues: Vec<Venue>,
    pub market: MarketState,
    pub oms: SingleWriterOms,
    pub risk: RiskManager,
    pub ledger: Ledger,
    pub ems: Ems,
    strategy: Box<dyn Strategy>,
    intent_buf: Vec<StrategyIntent>,
}

impl TradingEngine {
    /// Open or deterministically recover a `TradingEngine` from SQLite WAL storage.
    ///
    /// Enforces `check_execution_env_gate` immediately on startup (refuses `MainnetLive`
    /// without `confirm_mainnet == true` or for `ReferenceExample` strategies).
    pub fn recover(
        cfg: EngineConfig,
        storage: Storage,
        strategy: Box<dyn Strategy>,
        now_ms: i64,
    ) -> Result<Self, CoreError> {
        cfg.validate()?;
        if let Some(err) = strategy.config_validation_error() {
            return Err(CoreError::InvariantViolation(format!(
                "invalid Strategy config: {err}"
            )));
        }
        if let Some(strat_caps) = strategy.venue_capabilities() {
            if strat_caps != cfg.risk.venue_capabilities {
                return Err(CoreError::InvariantViolation(
                    "capability table mismatch between Strategy and EngineConfig (Risk/EMS)".into(),
                ));
            }
        }
        let mut configured_venues = cfg.configured_venues.clone();
        for v in strategy.configured_venues() {
            if !configured_venues.contains(&v) {
                configured_venues.push(v);
            }
        }
        configured_venues.sort();
        configured_venues.dedup();
        cfg.risk
            .venue_capabilities
            .validate_for_venues(&configured_venues)?;

        let meta = strategy.metadata();
        check_execution_env_gate(&meta, cfg.execution_env)
            .map_err(CoreError::InvariantViolation)?;

        let loaded = storage.load_all()?;
        let mut incomplete_history = [false; 6];
        for v in Venue::ALL {
            incomplete_history[v.idx()] = storage.history_incomplete(v)?;
        }
        let startup_reconcile_barrier = !loaded.positions.is_empty()
            || !loaded.orders.is_empty()
            || !loaded.reconcile_locks.is_empty();
        let has_recovered_stop_loss = loaded.stop_loss.is_some();
        let has_persisted_positions = !loaded.positions.is_empty();
        let ledger = Ledger::rebuild_from_storage(&loaded);
        let mut risk = RiskManager::new(cfg.risk.clone(), loaded.stop_loss);
        let mut oms = SingleWriterOms::recover(storage, now_ms)?;
        if !has_recovered_stop_loss && !has_persisted_positions {
            risk.seed_initial_session_baseline(ledger.realized_net_pnl(), now_ms);
            oms.persist_stop_loss(risk.stop_loss_state())?;
        }
        // Deterministically heal any split-transaction funding crash from authoritative Ledger!
        oms.reconcile_funding_from_ledger(&ledger, now_ms)?;
        let market = MarketState::new(cfg.market);
        let mut ems_cfg = cfg.ems;
        ems_cfg.max_unhedged_usd = cfg.risk.max_unhedged_usd;
        ems_cfg.venue_capabilities = cfg.risk.venue_capabilities;
        let mut ems = Ems::new(ems_cfg);
        ems.entry_risk = risk.clone();

        let mut engine = Self {
            execution_env: cfg.execution_env,
            order_poll_interval_ms: cfg.order_poll_interval_ms,
            fills_backfill_interval_ms: cfg.fills_backfill_interval_ms,
            snapshot_reconcile_interval_ms: cfg.snapshot_reconcile_interval_ms,
            funding_backfill_interval_ms: cfg.funding_backfill_interval_ms,
            last_order_poll_ms: None,
            last_fills_backfill_ms: [None; 6],
            last_snapshot_reconcile_ms: [None; 6],
            last_funding_backfill_ms: [None; 6],
            venue_fills_backoff_until_ms: [0; 6],
            venue_snapshot_backoff_until_ms: [0; 6],
            venue_funding_backoff_until_ms: [0; 6],
            venue_fills_failures: [0; 6],
            venue_snapshot_failures: [0; 6],
            venue_funding_failures: [0; 6],
            last_snapshot_timing: [None; 6],
            wall_clock: None,
            clock_ms: now_ms,
            incomplete_history,
            venue_reconciled: [false; 6],
            startup_reconcile_barrier,
            venue_reconnect_barrier: [false; 6],
            configured_venues,
            market,
            oms,
            risk,
            ledger,
            ems,
            strategy,
            intent_buf: Vec::with_capacity(16),
        };
        // Idempotently repair any already-ingested unowned raw fills that verifiably belong to
        // tracked OMS orders (e.g., Lighter numeric `client_order_index` fills persisted before
        // order-ID mapping existed), without issuing any orders/cancels or double-counting fills.
        engine.reconcile_unowned_ledger_fills(now_ms)?;
        Ok(engine)
    }

    /// Attach a live wall-clock provider (used by `live_runner` so snapshot requests issued after
    /// slow earlier steps in a tick measure request/response time accurately instead of tick start).
    pub fn with_wall_clock(mut self, clock: Arc<dyn Fn() -> i64 + Send + Sync>) -> Self {
        self.wall_clock = Some(clock);
        self
    }

    #[inline]
    fn current_local_ms(&self, floor_ms: i64) -> i64 {
        let base = self.clock_ms.max(floor_ms);
        match self.wall_clock.as_ref() {
            Some(clk) => (clk)().max(base),
            None => base,
        }
    }

    /// Return the latest separated `(request_ts_ms, response_ts_ms, exchange_ts_ms)` observed for `venue`.
    pub fn last_snapshot_timing(&self, venue: Venue) -> Option<SnapshotTiming> {
        self.last_snapshot_timing[venue.idx()]
    }

    /// Compute an exact, non-overlapping PnL decomposition strictly for `[window_start_ms, window_end_ms]`.
    pub fn window_pnl_report(
        &self,
        window_start_ms: i64,
        window_end_ms: i64,
        start_unrealized_pnl: Usd,
        end_unrealized_pnl: Usd,
    ) -> crate::ledger::WindowPnlReport {
        self.ledger.window_pnl_report(
            window_start_ms,
            window_end_ms,
            start_unrealized_pnl,
            end_unrealized_pnl,
        )
    }

    fn compute_venue_endpoint_backoff_ms(
        venue: Venue,
        channel_tag: u8,
        attempts: u32,
        now_ms: i64,
        retry_after_ms: Option<i64>,
    ) -> i64 {
        const BASE_MS: i64 = 2_000;
        const MAX_MS: i64 = 60_000;
        let exp = 1i64.checked_shl(attempts.saturating_sub(1).min(5)).unwrap_or(32);
        let exp_wait = BASE_MS.saturating_mul(exp).min(MAX_MS);
        let honored = match retry_after_ms {
            Some(h) if h > exp_wait => h.min(MAX_MS),
            _ => exp_wait,
        };
        let mut h: u64 = 0xcbf29ce484222325;
        for b in [venue.idx() as u8, channel_tag, (attempts & 0xff) as u8]
            .into_iter()
            .chain(now_ms.to_le_bytes())
        {
            h ^= b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
        let max_jitter = (honored / 4).max(1) as u64;
        let jitter = (h % (max_jitter + 1)) as i64;
        now_ms.saturating_add(honored.saturating_add(jitter).min(MAX_MS))
    }

    fn is_backoff_worthy_error(err: &GatewayError) -> (bool, Option<i64>) {
        match err {
            GatewayError::RateLimited { retry_after_ms, .. } => (true, *retry_after_ms),
            GatewayError::Transport(msg) if msg.contains("http=405") || msg.contains("http=429") => {
                (true, None)
            }
            _ => (false, None),
        }
    }

    pub fn register_gateway(&mut self, gw: Arc<dyn VenueGateway>) -> Result<(), CoreError> {
        if let Err(reason) =
            check_execution_env_gate(&self.strategy.metadata(), self.execution_env)
        {
            let _ = self.oms.storage_mut().record_risk_event(
                "GATEWAY_REGISTRATION_REJECTED",
                &format!("venue={} env_gate_failed: {reason}", gw.venue()),
                self.clock_ms,
            );
            return Err(CoreError::InvariantViolation(reason));
        }
        if !gw.is_simulated() {
            let msg = format!(
                "refusing non-simulated gateway registration for venue {}",
                gw.venue()
            );
            let _ = self.oms.storage_mut().record_risk_event(
                "GATEWAY_REGISTRATION_REJECTED",
                &msg,
                self.clock_ms,
            );
            return Err(CoreError::InvariantViolation(msg));
        }
        let v = gw.venue();
        self.venue_reconciled[v.idx()] = false;
        self.ems.register_gateway(gw)
    }

    /// Explicitly register a live non-simulated gateway wrapped in `FencedGateway<G>`.
    /// Enforces all 3 fail-closed safety gates:
    /// 1. `ExecutionEnvironment::MainnetLive { confirm_mainnet: true }` (and non-example strategy)
    /// 2. Dual-switch `MainnetWriteAuthorization::is_authorized()`
    /// 3. Active `CutoverCoordinator` `WriterOwner::TradingCore` lease & canonical account identity.
    pub fn register_live_fenced_gateway<G: VenueGateway + 'static>(
        &mut self,
        gw: Arc<crate::cutover::FencedGateway<G>>,
        auth: &crate::venue_write::MainnetWriteAuthorization,
    ) -> Result<(), CoreError> {
        let v = gw.venue();
        if !matches!(
            self.execution_env,
            ExecutionEnvironment::MainnetLive {
                confirm_mainnet: true
            }
        ) {
            let msg = format!(
                "refusing live gateway registration for venue {v}: engine execution_env must be MainnetLive(confirm_mainnet=true), got {:?}",
                self.execution_env
            );
            let _ = self.oms.storage_mut().record_risk_event(
                "LIVE_GATEWAY_REGISTRATION_REJECTED",
                &msg,
                self.clock_ms,
            );
            return Err(CoreError::InvariantViolation(msg));
        }
        if !auth.is_authorized() {
            let msg = format!(
                "refusing live gateway registration for venue {v}: dual-switch MainnetWriteAuthorization not satisfied"
            );
            let _ = self.oms.storage_mut().record_risk_event(
                "LIVE_GATEWAY_REGISTRATION_REJECTED",
                &msg,
                self.clock_ms,
            );
            return Err(CoreError::InvariantViolation(msg));
        }
        if let Err(reason) =
            check_execution_env_gate(&self.strategy.metadata(), self.execution_env)
        {
            let _ = self.oms.storage_mut().record_risk_event(
                "LIVE_GATEWAY_REGISTRATION_REJECTED",
                &format!("venue={v} env_gate_failed: {reason}"),
                self.clock_ms,
            );
            return Err(CoreError::InvariantViolation(reason));
        }
        let acct = gw.account_id().unwrap_or_default();
        let epoch = gw.claimed_epoch();
        self.ems.register_live_fenced_gateway(gw, auth)?;
        self.venue_reconciled[v.idx()] = false;
        let _ = self.oms.storage_mut().record_risk_event(
            "LIVE_GATEWAY_REGISTERED",
            &format!("venue={v} account={acct} epoch={epoch}"),
            self.clock_ms,
        );
        Ok(())
    }

    /// Register a strictly read-only real-protocol gateway (writes physically forbidden) for
    /// Paper / Shadow live reconciliation without enabling order placement.
    pub fn register_readonly_gateway(
        &mut self,
        gw: Arc<crate::readonly_reconcile::ReadOnlyVenueGateway>,
    ) -> Result<(), CoreError> {
        let v = gw.venue();
        if self.execution_env.is_mainnet_live() {
            return Err(CoreError::InvariantViolation(format!(
                "refusing readonly gateway registration for venue {v} in MainnetLive mode; use register_live_fenced_gateway"
            )));
        }
        let acct = gw.account_id().unwrap_or_default();
        self.ems.register_readonly_gateway(gw)?;
        self.venue_reconciled[v.idx()] = false;
        let _ = self.oms.storage_mut().record_risk_event(
            "READONLY_GATEWAY_REGISTERED",
            &format!("venue={v} account={acct}"),
            self.clock_ms,
        );
        Ok(())
    }

    #[inline]
    fn referenced_exposure_venues(&self) -> [bool; 6] {
        let mut req = [false; 6];
        for pos in self.oms.positions().values() {
            if !pos.is_confirmed_flat() || pos.state != crate::oms::PairState::Flat {
                req[pos.long_venue.idx()] = true;
                req[pos.short_venue.idx()] = true;
            }
        }
        for cid in self.oms.active_order_ids() {
            if let Some(ord) = self.oms.order(cid) {
                req[ord.venue.idx()] = true;
            }
        }
        req
    }

    #[inline]
    pub fn configured_venues(&self) -> &[Venue] {
        &self.configured_venues
    }

    #[inline]
    pub fn is_venue_reconciled(&self, venue: Venue) -> bool {
        self.venue_reconciled[venue.idx()] && !self.venue_reconnect_barrier[venue.idx()]
    }

    #[inline]
    pub fn has_reconcile_barrier(&self) -> bool {
        let ref_venues = self.referenced_exposure_venues();
        self.startup_reconcile_barrier
            || self
                .ems
                .gateways()
                .keys()
                .any(|&v| !self.venue_reconciled[v.idx()] || self.venue_reconnect_barrier[v.idx()])
            || Venue::ALL.iter().copied().any(|v| {
                ref_venues[v.idx()]
                    && (self.ems.gateway(v).is_none()
                        || !self.venue_reconciled[v.idx()]
                        || self.venue_reconnect_barrier[v.idx()])
            })
    }

    pub fn strategy_metadata(&self) -> crate::strategies::StrategyMetadata {
        self.strategy.metadata()
    }

    /// Inject an externally verified independent read-only snapshot & coupling declaration so
    /// protective risk-reducing orders routed through `TradingEngine -> Ems -> FencedGateway`
    /// can construct a strict `ProtectiveReduceProof` without ever relaxing normal `place_order`.
    pub fn set_protective_reduce_context(&mut self, ctx: ProtectiveReduceContext) {
        self.ems.set_protective_reduce_context(ctx);
    }

    /// Clear any injected protective-reduce context for `venue` (fail-closed default).
    pub fn clear_protective_reduce_context(&mut self, venue: Venue) {
        self.ems.clear_protective_reduce_context(venue);
    }

    /// Record an explicit collateral deposit (`delta_usd > 0`) or withdrawal / rebalance
    /// (`delta_usd < 0`) on `venue`, persisting the adjusted margin baseline atomically.
    pub fn record_venue_collateral_transfer(
        &mut self,
        venue: Venue,
        delta_usd: Usd,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        self.clock_ms = self.clock_ms.max(now_ms);
        let now_ms = self.clock_ms;
        self.risk
            .record_venue_collateral_transfer(venue, delta_usd, now_ms);
        self.ems.sync_risk(&self.risk);
        let _ = self.oms.storage_mut().record_risk_event(
            "VENUE_COLLATERAL_TRANSFER",
            &format!("venue={venue} delta_usd={delta_usd}"),
            now_ms,
        );
        self.oms.persist_stop_loss(self.risk.stop_loss_state())
    }

    /// Explicitly rebaseline a venue's margin guard high-water mark (persisted immediately).
    pub fn rebaseline_venue_margin(
        &mut self,
        venue: Venue,
        new_baseline: Usd,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        self.clock_ms = self.clock_ms.max(now_ms);
        let now_ms = self.clock_ms;
        self.risk
            .rebaseline_venue_margin(venue, new_baseline, now_ms)?;
        self.ems.sync_risk(&self.risk);
        let _ = self.oms.storage_mut().record_risk_event(
            "VENUE_MARGIN_REBASELINED",
            &format!("venue={venue} new_baseline={new_baseline}"),
            now_ms,
        );
        self.oms.persist_stop_loss(self.risk.stop_loss_state())
    }

    /// Execute an explicit protective reduction order end-to-end through
    /// `TradingEngine -> Ems -> VenueGateway::place_protective_reduce_order`, flushing any
    /// confirmed execution fills into `Ledger` immediately.
    #[allow(clippy::too_many_arguments)]
    pub fn execute_protective_reduce(
        &mut self,
        pair_id: &str,
        venue: Venue,
        symbol: &str,
        side: Side,
        order_type: OrderType,
        role: OrderRole,
        reduce_only: bool,
        qty: Qty,
        limit_px: Price,
        ctx: Option<&ProtectiveReduceContext>,
        now_ms: i64,
    ) -> Result<String, CoreError> {
        self.clock_ms = self.clock_ms.max(now_ms);
        let now_ms = self.clock_ms;
        let res = self.ems.execute_protective_reduce(
            &mut self.oms,
            &self.market,
            pair_id,
            venue,
            symbol,
            side,
            order_type,
            role,
            reduce_only,
            qty,
            limit_px,
            ctx,
            now_ms,
        );
        self.flush_execution_fills()?;
        res
    }

    /// Flush any newly confirmed execution fills & trade-reconciled cost replacements from EMS into `Ledger`.
    pub fn flush_execution_fills(&mut self) -> Result<(), CoreError> {
        let replacements = self.ems.drain_execution_replacements();
        for (venue, cid, exact_fills) in replacements {
            self.ledger
                .replace_order_execution_fills(venue, &cid, exact_fills);
        }
        let fills = self.ems.drain_execution_fills();
        for fill in fills {
            self.ledger.publish_execution(fill);
        }
        Ok(())
    }

    /// Aggregate unique venue trades into a cumulative order observation. Persist trade IDs
    /// alongside the order so a replay after a crash cannot create a second execution lot.
    fn observe_trade(&mut self, fill: &FillRecord, now: i64) -> Result<bool, CoreError> {
        let mut fill = fill.clone();
        fill.normalize_ids();
        let result = self.merge_trade(&fill, now);
        if matches!(result, Err(CoreError::InvariantViolation(_)))
            && Ledger::is_valid_fill_record(&fill)
        {
            self.oms.dispute_trade(&fill, now)?;
        }
        result
    }
    /// Idempotently scan already-ingested raw unowned fills (`pair_id == None`, non-`exec:`) in
    /// `Ledger` and attribute any fill whose verified order identifiers unambiguously resolve to a
    /// tracked OMS order. Ambiguous/colliding fills keep reconcile locks held and record the reason.
    ///
    /// Safe to invoke repeatedly (e.g. on startup recovery or replay): produces zero orders/cancels
    /// and never double-counts economic fills or fees.
    pub fn reconcile_unowned_ledger_fills(&mut self, now_ms: i64) -> Result<usize, CoreError> {
        let mut candidates: Vec<FillRecord> = self
            .ledger
            .fills()
            .into_iter()
            .chain(self.ledger.pending_fills())
            .filter(|f| {
                !f.fill_id.starts_with("exec:")
                    && f.pair_id.is_none()
                    && self.oms.trade_owner(f.venue, &f.fill_id).is_none()
                    && Ledger::is_valid_fill_record(f)
            })
            .cloned()
            .collect();

        // Replay partial fills before later reductions so exposure windows end at the final fill.
        candidates.sort_by(|a, b| {
            a.settle_ts_ms.cmp(&b.settle_ts_ms)
                .then_with(|| a.fill_id.cmp(&b.fill_id))
        });
        let prev_defer = self.ems.defer_hedges;
        self.ems.defer_hedges = true;
        let mut repaired = 0usize;
        for fill in candidates {
            match self.oms.resolve_order_identity(
                fill.venue,
                Some(&fill.symbol),
                Some(fill.side),
                fill.client_order_id.as_deref(),
                fill.exchange_order_id.as_deref(),
            ) {
                crate::oms::OrderIdentityResolution::NotFound => continue,
                crate::oms::OrderIdentityResolution::Resolved(ref cid) => {
                    if let Some(ord) = self.oms.order(cid) {
                        if ord.created_ms > 0 && fill.settle_ts_ms < ord.created_ms {
                            let reason = format!(
                                "historical_fill_predates_order_creation:venue={}:fill_id={}:cid={cid}:settle_ts_ms={}:created_ms={}",
                                fill.venue, fill.fill_id, fill.settle_ts_ms, ord.created_ms
                            );
                            let _ = self.oms.storage_mut().record_risk_event(
                                "UNOWNED_FILL_PREDATES_ORDER_CREATION",
                                &reason,
                                now_ms,
                            );
                            continue;
                        }
                    }
                    match self.observe_trade(&fill, now_ms) {
                        Ok(true) => repaired += 1,
                        Ok(false) => {}
                        Err(CoreError::InvariantViolation(_)) => {
                            self.incomplete_history[fill.venue.idx()] = true;
                        }
                        Err(other) => {
                            self.ems.defer_hedges = prev_defer;
                            return Err(other);
                        }
                    }
                }
                crate::oms::OrderIdentityResolution::Ambiguous { reason, .. } => {
                    let _ = self.oms.dispute_trade_with_reason(&fill, &reason, now_ms)?;
                    self.incomplete_history[fill.venue.idx()] = true;
                }
            }
        }
        self.ems.defer_hedges = prev_defer;
        Ok(repaired)
    }

    fn merge_trade(&mut self, fill: &FillRecord, now: i64) -> Result<bool, CoreError> {
        if !Ledger::is_valid_fill_record(fill) || fill.fill_id.starts_with("exec:") {
            return Err(CoreError::InvariantViolation("invalid trade".into()));
        }
        let known = self.oms.trade_owner(fill.venue, &fill.fill_id);
        let resolved = match self.oms.resolve_order_identity(
            fill.venue,
            Some(&fill.symbol),
            Some(fill.side),
            fill.client_order_id.as_deref(),
            fill.exchange_order_id.as_deref(),
        ) {
            crate::oms::OrderIdentityResolution::Resolved(cid) => Some(cid),
            crate::oms::OrderIdentityResolution::NotFound => None,
            crate::oms::OrderIdentityResolution::Ambiguous { reason, .. } => {
                self.oms.dispute_trade_with_reason(fill, &reason, now)?;
                return Err(CoreError::InvariantViolation(reason));
            }
        };
        if known.is_some_and(|o| resolved.as_ref().is_some_and(|id| id != o)) {
            return Err(CoreError::InvariantViolation(
                "trade ID reused across orders".into(),
            ));
        }
        let Some(cid) = resolved.or_else(|| known.cloned()) else {
            // Do not guess identity by price or quantity. An anonymous trade
            // can precede or follow the cumulative execution observation.
            // CRITICAL: Exclude 0-fill `Rejected` orders (e.g. local Post-Only ALO rejects or 429
            // pre-submit rejects that never received an exchange_order_id) so they NEVER falsely
            // trap external/historical trades carrying real foreign exchange_order_ids into `pending`!
            if self.ledger.is_pending(fill.venue, &fill.fill_id)
                || (self.ledger.get_fill(fill.venue, &fill.fill_id).is_none()
                    && self.oms.orders().values().any(|o| {
                        !(o.status == OrderStatus::Rejected && o.cum_filled_qty.is_zero())
                            && o.venue == fill.venue
                            && o.symbol == fill.symbol
                            && o.side == fill.side
                            && fill.client_order_id.as_ref().is_none_or(|id| {
                                id == &o.client_order_id
                                    || self.oms.matches_lighter_client_order_index(o, id)
                            })
                            && (fill.exchange_order_id.is_none()
                                || o.is_receiptless()
                                || o.exchange_order_id == fill.exchange_order_id)
                    }))
            {
                let mut pending = fill.clone();
                if let Some(prev) = self.ledger.get_fill(fill.venue, &fill.fill_id) {
                    let (fee, _, conflict) =
                        Ledger::merge_fill_fee(prev.fee_status, fill.fee_status);
                    if conflict || !Ledger::compatible(prev, fill) {
                        return Err(CoreError::InvariantViolation(
                            "pending trade conflict".into(),
                        ));
                    }
                    pending.fee_status = fee;
                    if pending.client_order_id.is_none() {
                        pending.client_order_id = prev.client_order_id.clone();
                    }
                    if pending.exchange_order_id.is_none() {
                        pending.exchange_order_id = prev.exchange_order_id.clone();
                    }
                    if pending.pair_id.is_none() {
                        pending.pair_id = prev.pair_id.clone();
                    }
                    pending.backfill_ts_ms = pending.backfill_ts_ms.max(prev.backfill_ts_ms);
                }
                self.oms.hold_trade(&pending, now)?;
                self.ledger.publish_pending(pending);
                // The persisted lock vetoes opens immediately. Poll and cancel
                // outstanding quotes at the next tick if history remains incomplete.
                return Ok(true);
            }
            return Ok(false);
        };
        let o = self.oms.order(&cid).unwrap();
        let ord_venue = o.venue;
        let raw = self.ledger.get_fill(fill.venue, &fill.fill_id);
        let merge_raw = raw.is_some();
        let mut normalized = fill.clone();
        if let Some(prev) = raw {
            if !Ledger::compatible(prev, fill) {
                return Err(CoreError::InvariantViolation(
                    "unmatched trade changed".into(),
                ));
            }
            let (fee, _, conflict) = Ledger::merge_fill_fee(prev.fee_status, fill.fee_status);
            if conflict {
                return Err(CoreError::InvariantViolation(
                    "conflicting orphan fee".into(),
                ));
            }
            normalized.fee_status = fee;
        }
        let fill = &normalized;
        let cid_matches = fill.client_order_id.as_ref().is_none_or(|x| {
            x == &cid || self.oms.matches_lighter_client_order_index(o, x)
        });
        let matched_via_lighter_numeric_cidx = o.venue == Venue::Lighter
            && fill
                .client_order_id
                .as_deref()
                .is_some_and(|x| x != cid.as_str() && self.oms.matches_lighter_client_order_index(o, x));
        if (merge_raw || matched_via_lighter_numeric_cidx)
            && o.created_ms > 0
            && fill.settle_ts_ms < o.created_ms
        {
            return Err(CoreError::InvariantViolation(format!(
                "trade_predates_order_creation:venue={}:fill_id={}:cid={cid}:settle_ts_ms={}:created_ms={}",
                fill.venue, fill.fill_id, fill.settle_ts_ms, o.created_ms
            )));
        }
        if o.symbol != fill.symbol
            || o.side != fill.side
            || !cid_matches
            || fill.pair_id.as_ref().is_some_and(|x| {
                x != &o.pair_id
                    && !self
                        .oms
                        .position(&o.pair_id)
                        .is_some_and(|p| x == &p.strategy_pair || x == &p.economic_id)
            })
            || (!o.is_receiptless()
                && fill.exchange_order_id.is_some()
                && fill.exchange_order_id != o.exchange_order_id)
        {
            return Err(CoreError::InvariantViolation(
                "trade/order identity conflict".into(),
            ));
        }
        let mut trades = o.trade_observations.clone();
        if let Some(prev) = trades.iter_mut().find(|x| x.fill_id == fill.fill_id) {
            if !Ledger::compatible(prev, fill) {
                return Err(CoreError::InvariantViolation(
                    "trade identity changed".into(),
                ));
            }
            let (fee, _, conflict) = Ledger::merge_fill_fee(prev.fee_status, fill.fee_status);
            if conflict {
                return Err(CoreError::InvariantViolation("trade fee conflict".into()));
            }
            if prev.fee_status == fee {
                return Ok(true);
            }
            prev.fee_status = fee;
        } else {
            trades.push(fill.clone());
        }
        let mut qty = Qty::ZERO;
        let mut notional = Usd::ZERO;
        let mut fees = Usd::ZERO;
        for t in &trades {
            qty = qty.saturating_add(t.qty);
            notional += t.price.mul_qty(t.qty);
            fees += t.fee_status.fee_usd_or_zero();
        }
        let fee_status =
            if qty < o.cum_filled_qty || trades.iter().any(|t| !t.fee_status.is_known()) {
                FeeStatus::Missing
            } else if fees.is_zero() {
                FeeStatus::ConfirmedZero
            } else {
                FeeStatus::Reported(fees)
            };
        let report = OrderReport {
            venue: o.venue,
            client_order_id: cid.clone(),
            exchange_order_id: fill.exchange_order_id.clone(),
            status: if o.status.is_terminal() {
                o.status
            } else if qty == o.qty {
                OrderStatus::Filled
            } else if qty > o.cum_filled_qty {
                OrderStatus::PartiallyFilled
            } else {
                o.status
            },
            cum_filled_qty: qty.max(o.cum_filled_qty),
            avg_fill_px: notional
                .div_qty_to_price(qty)
                .ok_or_else(|| CoreError::InvariantViolation("invalid trade price".into()))?,
            fee_status,
            ts_ms: fill.settle_ts_ms,
            ts_precision: TimestampPrecision::Milliseconds,
            reason: None,
        };
        let result = self.ems.process_observation(
            &mut self.oms,
            &self.market,
            &report,
            self.risk.is_halted(),
            now,
            Some((trades, fill.fill_id.clone(), merge_raw)),
        )?;
        self.flush_execution_fills()?;
        if merge_raw {
            self.ledger.discard_raw_or_pending(ord_venue, &fill.fill_id);
        }
        if result.is_some_and(|r| !r.outcome.anomalies.is_empty()) {
            return Err(CoreError::InvariantViolation(
                "trade needs reconciliation".into(),
            ));
        }
        Ok(true)
    }

    /// Deterministically resolve a held external pending trade once operator/reconciler confirms
    /// it does not belong to any local order (either booking it as an external Ledger fill or discarding it).
    pub fn resolve_external_pending_trade(
        &mut self,
        venue: Venue,
        fill_id: &str,
        book_into_ledger: bool,
        now_ms: i64,
    ) -> Result<bool, CoreError> {
        self.clock_ms = self.clock_ms.max(now_ms);
        let now_ms = self.clock_ms;
        let Some(pending_fill) = self.ledger.take_pending(venue, fill_id) else {
            return Ok(false);
        };
        let keep_ref = if book_into_ledger {
            Some(&pending_fill)
        } else {
            None
        };
        if let Err(e) = self
            .oms
            .release_pending_trade(venue, fill_id, keep_ref, now_ms)
        {
            self.ledger.publish_pending(pending_fill);
            return Err(e);
        }
        if book_into_ledger {
            self.ledger.publish_execution(pending_fill);
        }
        Ok(true)
    }

    fn guarded_hedges(&mut self, now: i64) -> Result<(), CoreError> {
        self.flush_execution_fills()?;
        self.evaluate_and_apply_risk(now)?;
        self.cancel_unavailable_pairs(now)?;
        if self.incomplete_history.contains(&true) {
            return Ok(());
        }
        // Startup & Reconnect Reconciliation Gate: block automated new-risk hedging before
        // trusted account open-order & position reconciliation completes!
        if self.startup_reconcile_barrier {
            let _ = self.oms.storage_mut().record_risk_event(
                "HEDGE_BLOCKED_STARTUP_RECONCILE_BARRIER",
                "awaiting initial post-restart account reconciliation",
                now,
            );
            return Ok(());
        }
        let reconnect_blocked = self.oms.positions().values().any(|p| {
            p.pending_hedge_qty.is_positive()
                && !p.close_intent_active
                && (self.venue_reconnect_barrier[p.long_venue.idx()]
                    || self.venue_reconnect_barrier[p.short_venue.idx()])
        });
        if reconnect_blocked {
            let _ = self.oms.storage_mut().record_risk_event(
                "HEDGE_BLOCKED_RECONNECT_RECONCILE_BARRIER",
                "awaiting post-reconnect account reconciliation",
                now,
            );
            return Ok(());
        }
        self.ems
            .drive_pending_hedges(&mut self.oms, &self.market, self.risk.is_halted(), now)?;
        self.flush_execution_fills()
    }

    /// Evaluate independent Risk actions and ALWAYS execute protective cancels/closes even if
    /// stop-loss DB persistence fails (P0-6)!
    fn evaluate_and_apply_risk(&mut self, now_ms: i64) -> Result<(), CoreError> {
        let (actions, sl_dirty) = self.risk.evaluate_tick(
            self.ledger.realized_net_pnl(),
            &self.oms,
            &self.market,
            now_ms,
        );
        self.ems.sync_risk(&self.risk);

        let mut persist_err: Option<CoreError> = None;
        if sl_dirty {
            if let Err(e) = self.oms.persist_stop_loss(self.risk.stop_loss_state()) {
                self.oms
                    .add_in_memory_db_lock("persist_stop_loss", format!("db write failed: {e}"));
                persist_err = Some(e);
            }
        }

        for action in actions {
            match action {
                RiskAction::StopLossTripped { reason } => {
                    let _ = self.oms.storage_mut().record_risk_event(
                        "STOP_LOSS_TRIPPED",
                        &reason,
                        now_ms,
                    );
                }
                RiskAction::CancelRiskOrders {
                    venue,
                    symbol,
                    reason,
                } => {
                    if let Err(err) = self.ems.cancel_risk_orders(
                        &mut self.oms,
                        &self.market,
                        venue,
                        symbol.as_deref(),
                        &reason,
                        self.risk.is_halted(),
                        now_ms,
                    ) {
                        persist_err.get_or_insert(err);
                    }
                }
                RiskAction::ClosePair {
                    pair_id,
                    urgent_ioc,
                    reason,
                } => {
                    if let Err(err) = self.ems.execute_close_pair(
                        &mut self.oms,
                        &self.market,
                        &pair_id,
                        urgent_ioc,
                        reason,
                        now_ms,
                    ) {
                        persist_err.get_or_insert(err);
                    }
                }
            }
        }
        self.flush_execution_fills()?;

        if let Some(err) = persist_err {
            // Preserve the original failure for the caller, but retry a transient latch write
            // after protective actions to avoid losing the stop across immediate restart.
            if self.risk.is_halted() {
                self.oms.persist_stop_loss(self.risk.stop_loss_state())?;
            }
            return Err(err);
        }
        Ok(())
    }

    /// Supply the local receive time for asynchronous private events. Exchange
    /// timestamps describe evidence and must never age unrelated market data.
    pub fn on_event_at(&mut self, event: CoreEvent, recv_ms: i64) -> Result<(), CoreError> {
        self.clock_ms = self.clock_ms.max(recv_ms);
        self.on_event(event)
    }

    /// Explicitly resolve an audited reconcile lock (`identity:*`, `anomaly:*`, `fee_conflict:disputed:*`, etc.).
    pub fn resolve_reconcile_lock(
        &mut self,
        lock_key: &str,
        operator_reason: &str,
        now_ms: i64,
    ) -> Result<bool, CoreError> {
        self.clock_ms = self.clock_ms.max(now_ms);
        let now_ms = self.clock_ms;
        self.oms
            .resolve_reconcile_lock(lock_key, operator_reason, now_ms)
    }

    /// Operator resolution for an external fill fee conflict in `Ledger`.
    pub fn resolve_ledger_fee_conflict(
        &mut self,
        venue: Venue,
        fill_id: &str,
        accepted_fee: FeeStatus,
        now_ms: i64,
    ) -> Result<bool, CoreError> {
        self.clock_ms = self.clock_ms.max(now_ms);
        let now_ms = self.clock_ms;
        self.ledger
            .resolve_fee_conflict(self.oms.storage_mut(), venue, fill_id, accepted_fee, now_ms)
    }

    /// Operator resolution for a permanently invalid venue fill row quarantined during backfill,
    /// allowing subsequent fill-history pagination to skip the row and advance the watermark.
    pub fn resolve_quarantined_invalid_fill(
        &mut self,
        venue: Venue,
        fill_id: &str,
        operator_reason: &str,
        now_ms: i64,
    ) -> Result<bool, CoreError> {
        self.clock_ms = self.clock_ms.max(now_ms);
        let now_ms = self.clock_ms;
        let lock_key = format!("invalid_fill:{venue}:{}", fill_id.trim());
        let _ = self
            .oms
            .resolve_reconcile_lock(&lock_key, operator_reason, now_ms)?;
        self.oms.storage_mut().resolve_quarantined_invalid_fill(
            venue,
            fill_id,
            operator_reason,
            now_ms,
        )
    }

    /// Single-writer deterministic event ingestion at the current logical time.
    pub fn on_event(&mut self, event: CoreEvent) -> Result<(), CoreError> {
        self.ems.defer_hedges = true;
        // Only advance `clock_ms` arbitrarily on `TimerTick`; bound non-tick local feed events
        // against future clock jumps so one future-stamped frame can never poison `clock_ms`!
        let max_event_advance_ms = self.market.cfg.stale_book_ms.max(5_000);
        match &event {
            CoreEvent::TimerTick { now_ms } => {
                self.clock_ms = self.clock_ms.max(*now_ms);
            }
            CoreEvent::Book(x) => {
                if x.recv_ms <= self.clock_ms.saturating_add(max_event_advance_ms) {
                    self.clock_ms = self.clock_ms.max(x.recv_ms);
                }
            }
            CoreEvent::Funding(x) => {
                if x.recv_ms <= self.clock_ms.saturating_add(max_event_advance_ms) {
                    self.clock_ms = self.clock_ms.max(x.recv_ms);
                }
            }
            CoreEvent::VenueFeedReconnected { ts_ms, .. }
            | CoreEvent::SymbolFeedDisconnected { ts_ms, .. }
            | CoreEvent::VenueFeedDisconnected { ts_ms, .. }
            | CoreEvent::CancelReceipt { ts_ms, .. } => {
                if *ts_ms <= self.clock_ms.saturating_add(max_event_advance_ms) {
                    self.clock_ms = self.clock_ms.max(*ts_ms);
                }
            }
            CoreEvent::OrderUpdate(_)
            | CoreEvent::FundingSettlement(_)
            | CoreEvent::TradeFill(_) => {}
        }
        let result = self.handle_event(event);
        self.ems.defer_hedges = false;
        result
    }
    fn handle_event(&mut self, event: CoreEvent) -> Result<(), CoreError> {
        match event {
            CoreEvent::Book(book) => {
                let venue = book.venue;
                let symbol = book.symbol.clone();
                let ts_ms = book.recv_ms;
                if let Some(reason) = self.market.on_book(book) {
                    let _ = self.oms.storage_mut().record_risk_event(
                        "BOOK_ANOMALY_QUARANTINED",
                        &format!("{venue}:{symbol} {reason}"),
                        ts_ms,
                    );
                    self.ems.cancel_risk_orders(
                        &mut self.oms,
                        &self.market,
                        Some(venue),
                        Some(&symbol),
                        &reason,
                        self.risk.is_halted(),
                        ts_ms,
                    )?;
                    self.flush_execution_fills()?;
                }
            }
            CoreEvent::Funding(funding) => {
                let venue = funding.venue;
                let symbol = funding.symbol.clone();
                let ts_ms = funding.recv_ms;
                if let Some(reason) = self.market.on_funding(funding) {
                    let _ = self.oms.storage_mut().record_risk_event(
                        "MARK_DIVERGENCE_QUARANTINED",
                        &format!("{venue}:{symbol} {reason}"),
                        ts_ms,
                    );
                    self.ems.cancel_risk_orders(
                        &mut self.oms,
                        &self.market,
                        Some(venue),
                        Some(&symbol),
                        &reason,
                        self.risk.is_halted(),
                        ts_ms,
                    )?;
                    self.flush_execution_fills()?;
                }
            }
            CoreEvent::SymbolFeedDisconnected {
                venue,
                symbol,
                reason,
                ts_ms,
            } => {
                self.market.disconnect_at(venue, Some(&symbol), ts_ms);
                let _ = self.oms.storage_mut().record_risk_event(
                    "SYMBOL_FEED_DISCONNECTED",
                    &format!("{venue}:{symbol} {reason}"),
                    ts_ms,
                );
                self.ems.cancel_risk_orders(
                    &mut self.oms,
                    &self.market,
                    Some(venue),
                    Some(&symbol),
                    &reason,
                    self.risk.is_halted(),
                    ts_ms,
                )?;
                self.flush_execution_fills()?;
            }
            CoreEvent::VenueFeedDisconnected {
                venue,
                reason,
                ts_ms,
            } => {
                self.venue_reconciled[venue.idx()] = false;
                self.venue_reconnect_barrier[venue.idx()] = true;
                self.market.disconnect_at(venue, None, ts_ms);
                let _ = self.oms.storage_mut().record_risk_event(
                    "VENUE_FEED_DISCONNECTED",
                    &format!("{venue} {reason}"),
                    ts_ms,
                );
                // Cancels risk orders on `venue` AND risk orders on opposite venues whose pair depends on `venue`!
                self.ems.cancel_risk_orders(
                    &mut self.oms,
                    &self.market,
                    Some(venue),
                    None,
                    &reason,
                    self.risk.is_halted(),
                    ts_ms,
                )?;
                self.flush_execution_fills()?;
            }
            CoreEvent::VenueFeedReconnected { venue, .. } => {
                self.venue_reconciled[venue.idx()] = false;
                self.venue_reconnect_barrier[venue.idx()] = true;
                self.market.on_venue_reconnect(venue);
            }
            CoreEvent::OrderUpdate(report) => {
                let ts_ms = self.clock_ms;
                self.ems.process_order_report(
                    &mut self.oms,
                    &self.market,
                    &report,
                    self.risk.is_halted(),
                    ts_ms,
                )?;
                self.guarded_hedges(ts_ms)?;
            }
            CoreEvent::CancelReceipt {
                client_order_id,
                receipt,
                ts_ms: _,
                venue,
            } => {
                if let Some(ord) = self.oms.order(&client_order_id).cloned() {
                    if ord.venue != venue {
                        return Err(CoreError::InvariantViolation("wrong cancel venue".into()));
                    }
                    let ts_ms = self.clock_ms;
                    let attempts = ord.cancel_attempts.saturating_add(1);
                    self.ems.handle_cancel_receipt(
                        &mut self.oms,
                        &self.market,
                        &ord,
                        receipt,
                        attempts,
                        "async_cancel_receipt",
                        self.risk.is_halted(),
                        ts_ms,
                    )?;
                    self.guarded_hedges(ts_ms)?;
                }
            }
            CoreEvent::TradeFill(mut fill) => {
                fill.normalize_ids();
                let now = self.clock_ms;
                if self.observe_trade(&fill, now)? {
                    self.guarded_hedges(now)?;
                } else {
                    self.ledger.ingest_fill(self.oms.storage_mut(), fill)?;
                }
            }
            CoreEvent::FundingSettlement(mut fs) => {
                if !Ledger::is_valid_funding_settlement(&fs) {
                    let detail = format!(
                        "venue={} id='{}' sym='{}' amount={} settle_ts={}",
                        fs.venue, fs.settlement_id, fs.symbol, fs.amount_usd, fs.settle_ts_ms
                    );
                    let _ = self.oms.storage_mut().record_risk_event(
                        "INVALID_FUNDING_SETTLEMENT_REJECTED",
                        &detail,
                        self.clock_ms,
                    );
                    return Err(CoreError::InvariantViolation(format!(
                        "invalid funding settlement: {detail}"
                    )));
                }
                // CRITICAL P0-5: Commit funding settlement + position accrued_funding in ONE SQLite transaction!
                if !self
                    .ledger
                    .has_funding_settlement(fs.venue, &fs.settlement_id)
                {
                    fs.pair_id = self
                        .oms
                        .commit_funding_settlement_atomic(&fs, self.clock_ms)?;
                    self.ledger.publish_committed_funding_settlement(&fs);
                }
            }
            CoreEvent::TimerTick { now_ms } => {
                self.on_tick(now_ms)?;
            }
        }
        Ok(())
    }

    /// Deterministic single-writer tick orchestration.
    pub fn on_tick(&mut self, now_ms: i64) -> Result<(), CoreError> {
        self.ems.defer_hedges = true;
        self.clock_ms = self.clock_ms.max(now_ms);
        let now_ms = self.clock_ms;
        let result = self.handle_tick(now_ms);
        if result.is_err() {
            // Keep protecting outstanding quotes even if database or page validation fails.
            let _ = self.ems.cancel_risk_orders(
                &mut self.oms,
                &self.market,
                None,
                None,
                "tick_error",
                self.risk.is_halted(),
                now_ms,
            );
            self.flush_execution_fills()?;
        }
        self.ems.defer_hedges = false;
        result
    }
    fn cancel_unavailable_pairs(&mut self, now_ms: i64) -> Result<(), CoreError> {
        let unavailable: Vec<_> = self
            .oms
            .positions()
            .values()
            .filter(|p| {
                p.state != crate::oms::PairState::Flat
                    && [p.long_venue, p.short_venue].iter().any(|&v| {
                        !self.ems.gateway(v).is_some_and(|gw| gw.ready())
                            || self.market.check_book_usable(v, &p.symbol, now_ms).is_err()
                            || self.market.funding_fresh(v, &p.symbol, now_ms).is_none()
                    })
            })
            .map(|p| (p.long_venue, p.symbol.clone()))
            .collect();
        for (venue, sym) in unavailable {
            self.ems.cancel_risk_orders(
                &mut self.oms,
                &self.market,
                Some(venue),
                Some(&sym),
                "pair_unavailable",
                self.risk.is_halted(),
                now_ms,
            )?;
        }
        self.flush_execution_fills()
    }
    fn handle_tick(&mut self, now_ms: i64) -> Result<(), CoreError> {
        self.flush_execution_fills()?;
        // 0. CRITICAL P0-1: Evaluate Risk FIRST so pre-existing realized losses (e.g. funding settlement)
        // latch StopLoss BEFORE polling discovers fills and attempts non-reduce hedging!
        self.evaluate_and_apply_risk(now_ms)?;

        self.cancel_unavailable_pairs(now_ms)?;
        // 1. Poll active/unknown/pending-cancel orders & enforce timeouts (respecting poll interval unless locked).
        let should_poll_orders = !self.oms.active_order_ids().is_empty()
            && (self.order_poll_interval_ms <= 0
                || self.oms.has_reconcile_locks()
                || self
                    .last_order_poll_ms
                    .is_none_or(|last| now_ms.saturating_sub(last) >= self.order_poll_interval_ms));
        if should_poll_orders {
            self.last_order_poll_ms = Some(now_ms);
            self.ems.poll_active_orders(
                &mut self.oms,
                &self.market,
                self.risk.is_halted(),
                now_ms,
            )?;
            self.flush_execution_fills()?;
        }

        let mut history_ready = true;
        for venue in Venue::ALL {
            if self.ems.gateway(venue).is_none() {
                continue;
            }
            let vi = venue.idx();
            let venue_due = self.fills_backfill_interval_ms <= 0
                || self.incomplete_history[vi]
                || self.ledger.venue_pending(venue)
                || self.oms.has_incomplete_terminal_order_fees()
                || self.last_fills_backfill_ms[vi].is_none_or(|last| {
                    now_ms.saturating_sub(last) >= self.fills_backfill_interval_ms
                });
            // Avoid repeated idle Lighter history scans. Active orders and
            // incomplete fills retain the normal fast path.
            let idle_lighter = self.ems.live_execution && venue == Venue::Lighter
                && !self.incomplete_history[vi] && !self.ledger.venue_pending(venue)
                && !self.oms.has_incomplete_terminal_order_fees()
                && !self.oms.active_orders().iter().any(|o| o.venue == venue)
                && self.last_fills_backfill_ms[vi].is_some_and(|t| now_ms.saturating_sub(t) < 10_000);
            if venue_due && !idle_lighter && now_ms >= self.venue_fills_backoff_until_ms[vi] {
                self.last_fills_backfill_ms[vi] = Some(now_ms);
                if !self
                    .backfill_fills_page(venue, 256, now_ms)?
                    .is_some_and(|page| page.complete)
                {
                    history_ready = false;
                }
            }
            if self.incomplete_history[vi] {
                history_ready = false;
            }
        }

        // Per-venue snapshot reconciliation: one venue's lock or 405/429 backoff NEVER forces
        // unrelated healthy venues into 1s polling storms or blocks their reconciliation!
        let mut any_snapshot_attempted = false;
        let registered_venues: Vec<Venue> = self.ems.gateways().keys().copied().collect();
        for venue in registered_venues {
            let vi = venue.idx();
            let venue_needs_reconcile = self.snapshot_reconcile_interval_ms <= 0
                || (self.startup_reconcile_barrier && !self.venue_reconciled[vi])
                || self.venue_reconnect_barrier[vi]
                || self.oms.has_reconcile_lock_for_venue(venue)
                || self.last_snapshot_reconcile_ms[vi].is_none_or(|last| {
                    now_ms.saturating_sub(last) >= self.snapshot_reconcile_interval_ms
                });
            if venue_needs_reconcile && now_ms >= self.venue_snapshot_backoff_until_ms[vi] {
                self.last_snapshot_reconcile_ms[vi] = Some(now_ms);
                self.reconcile_single_venue_snapshot(venue, now_ms)?;
                any_snapshot_attempted = true;
            }
        }
        if any_snapshot_attempted {
            self.refresh_startup_reconcile_barrier(now_ms);
        }

        // Per-venue funding settlement backfill (idempotent by `(venue, settlement_id)`).
        for venue in Venue::ALL {
            if self.ems.gateway(venue).is_none() {
                continue;
            }
            let vi = venue.idx();
            let has_resume = self.oms.storage().funding_scan_progress(venue)?.is_some();
            let funding_due = self.funding_backfill_interval_ms <= 0
                || has_resume
                || self.last_funding_backfill_ms[vi].is_none_or(|last| {
                    now_ms.saturating_sub(last) >= self.funding_backfill_interval_ms
                });
            if funding_due && now_ms >= self.venue_funding_backoff_until_ms[vi] {
                self.last_funding_backfill_ms[vi] = Some(now_ms);
                let _ = self.backfill_funding_settlements(venue, 100, now_ms)?;
            }
        }
        if !history_ready || self.ledger.pending_count() != 0 {
            self.ems.cancel_risk_orders(
                &mut self.oms,
                &self.market,
                None,
                None,
                "incomplete execution history",
                self.risk.is_halted(),
                now_ms,
            )?;
            self.flush_execution_fills()?;
        }
        // 2. Re-evaluate Risk after polling (captures newly discovered fills/fees/anomalies BEFORE hedging!).
        self.evaluate_and_apply_risk(now_ms)?;

        if history_ready && !self.startup_reconcile_barrier {
            // 3. Drive pending incremental hedges (respecting hard reconcile locks, reconnect barrier, disconnects, and StopLoss).
            let any_reconnect_barrier = self.oms.positions().values().any(|p| {
                p.pending_hedge_qty.is_positive()
                    && !p.close_intent_active
                    && (self.venue_reconnect_barrier[p.long_venue.idx()]
                        || self.venue_reconnect_barrier[p.short_venue.idx()])
            });
            if !any_reconnect_barrier {
                self.ems.drive_pending_hedges(
                    &mut self.oms,
                    &self.market,
                    self.risk.is_halted(),
                    now_ms,
                )?;
                self.flush_execution_fills()?;
            }
        }
        // 4. Enforce unhedged timeouts / emergency flatten.
        self.ems
            .check_unhedged_timeouts(&mut self.oms, &self.market, now_ms)?;
        self.flush_execution_fills()?;

        // Track symbols currently in closing state so a pair closing on this tick never immediately re-opens!
        let closing_symbols_this_tick: Vec<String> = self
            .oms
            .positions()
            .values()
            .filter(|p| p.close_intent_active)
            .map(|p| p.symbol.clone())
            .collect();

        // 5. Drive any active reduce-only closing pairs (even when halted or unreconciled!).
        self.ems
            .drive_closing_pairs(&mut self.oms, &self.market, now_ms)?;
        self.flush_execution_fills()?;

        // 6. Invoke strategy via read-only StrategyContext -> graduation gate -> Risk veto -> EMS!
        self.intent_buf.clear();
        {
            let ctx = StrategyContext {
                now_ms,
                market: &self.market,
                oms: &self.oms,
                ledger: &self.ledger,
                risk: &self.risk,
            };
            self.strategy.on_tick(&ctx, &mut self.intent_buf);
        }

        let intents: Vec<StrategyIntent> = self.intent_buf.drain(..).collect();
        let strategy_gate_ok =
            check_execution_env_gate(&self.strategy.metadata(), self.execution_env).is_ok();

        for intent in intents {
            // Operator-managed inventory: block ordinary strategy decisions only.
            // Account stop-loss and mandatory risk actions run separately.
            if self.ems.live_execution && match &intent {
                StrategyIntent::ScaleIn {..} => false,
                StrategyIntent::OpenPair {symbol,..}
                | StrategyIntent::ReduceLeg {symbol,..} => self.ems.held_symbols.contains(symbol),
                StrategyIntent::ClosePair {pair_id,..} => self.oms.position(pair_id)
                    .is_some_and(|p| self.ems.held_symbols.contains(&p.symbol)),
                StrategyIntent::CancelOrder {..} => false,
            } {continue;}
            if let StrategyIntent::OpenPair {
                long_venue,
                short_venue,
                symbol,
                ..
            } = &intent
            {
                if [*long_venue, *short_venue].iter().any(|&v| {
                    !self.ems.gateway(v).is_some_and(|gw| gw.ready())
                        || !self.is_venue_reconciled(v)
                        || self.market.funding_fresh(v, symbol, now_ms).is_none()
                }) {
                    continue;
                }
            }
            if let StrategyIntent::ScaleIn { pair_id, .. } = &intent {
                let pair_reconciled = self.oms.position(pair_id).is_some_and(|p| {
                    self.is_venue_reconciled(p.long_venue)
                        && self.is_venue_reconciled(p.short_venue)
                });
                if !pair_reconciled {
                    continue;
                }
            }
            if !intent.is_risk_reducing() && self.oms.has_incomplete_terminal_order_fees() {
                continue;
            }
            if !intent.is_risk_reducing()
                && (!strategy_gate_ok || !history_ready || self.startup_reconcile_barrier)
            {
                continue;
            }
            if let StrategyIntent::OpenPair { ref symbol, .. }
            | StrategyIntent::ScaleIn { ref symbol, .. } = intent
            {
                if closing_symbols_this_tick.iter().any(|s| s == symbol) {
                    continue;
                }
            }
            match self
                .risk
                .check_intent(&intent, &self.oms, &self.market, now_ms)
            {
                RiskDecision::Veto(_reason) => {
                    continue;
                }
                RiskDecision::Allow => match intent {
                    StrategyIntent::OpenPair { .. } => {
                        self.ems.execute_open_pair(
                            &mut self.oms,
                            &self.market,
                            intent,
                            self.risk.is_halted(),
                            now_ms,
                        )?;
                    }
                    StrategyIntent::ScaleIn {
                        pair_id,
                        venue,
                        symbol,
                        side,
                        qty,
                        limit_px,
                        ..
                    } => {
                        self.ems.execute_scale_in(
                            &mut self.oms,
                            &self.market,
                            pair_id,
                            venue,
                            symbol,
                            side,
                            qty,
                            limit_px,
                            self.risk.is_halted(),
                            now_ms,
                        )?;
                    }
                    StrategyIntent::ClosePair {
                        pair_id,
                        urgent_ioc,
                        reason,
                    } => {
                        match self.ems.execute_close_pair(
                            &mut self.oms,
                            &self.market,
                            &pair_id,
                            urgent_ioc,
                            reason,
                            now_ms,
                        ) {
                            Ok(()) => {}
                            Err(
                                CoreError::NotFound(msg) | CoreError::InvariantViolation(msg),
                            ) => {
                                let _ = self.oms.storage_mut().record_risk_event(
                                    "STRATEGY_INTENT_REJECTED",
                                    &format!("ClosePair pair_id={pair_id}: {msg}"),
                                    now_ms,
                                );
                                continue;
                            }
                            Err(other) => return Err(other),
                        }
                    }
                    StrategyIntent::ReduceLeg {
                        pair_id,
                        venue,
                        symbol,
                        side,
                        qty,
                        urgent_ioc,
                        ..
                    } => {
                        match self.ems.execute_reduce_leg(
                            &mut self.oms,
                            &self.market,
                            &pair_id,
                            venue,
                            &symbol,
                            side,
                            qty,
                            urgent_ioc,
                            now_ms,
                        ) {
                            Ok(()) => {}
                            Err(
                                CoreError::NotFound(msg) | CoreError::InvariantViolation(msg),
                            ) => {
                                let _ = self.oms.storage_mut().record_risk_event(
                                    "STRATEGY_INTENT_REJECTED",
                                    &format!("ReduceLeg pair_id={pair_id}: {msg}"),
                                    now_ms,
                                );
                                continue;
                            }
                            Err(other) => return Err(other),
                        }
                    }
                    StrategyIntent::CancelOrder {
                        client_order_id,
                        reason,
                        ..
                    } => {
                        match self.ems.request_cancel(
                            &mut self.oms,
                            &self.market,
                            &client_order_id,
                            &reason,
                            self.risk.is_halted(),
                            now_ms,
                        ) {
                            Ok(_) => {}
                            Err(
                                CoreError::NotFound(msg) | CoreError::InvariantViolation(msg),
                            ) => {
                                let _ = self.oms.storage_mut().record_risk_event(
                                    "STRATEGY_INTENT_REJECTED",
                                    &format!("CancelOrder cid={client_order_id}: {msg}"),
                                    now_ms,
                                );
                                continue;
                            }
                            Err(other) => return Err(other),
                        }
                    }
                },
            }
            if history_ready {
                self.guarded_hedges(now_ms)?;
            }
        }
        self.flush_execution_fills()?;

        Ok(())
    }

    fn reconcile_single_venue_snapshot(
        &mut self,
        venue: Venue,
        now_ms: i64,
    ) -> Result<bool, CoreError> {
        let Some(gw) = self.ems.gateway(venue).cloned() else {
            return Ok(false);
        };
        let vi = venue.idx();
        let req_ts = self.current_local_ms(now_ms);
        gw.advance_sim_clock(req_ts);
        match gw.query_account_snapshot_observed(req_ts) {
            Ok(obs) => {
                self.last_snapshot_timing[vi] = Some(obs.timing());
                // Advance engine local clock ONLY from local response receipt time, NEVER exchange time!
                self.clock_ms = self.clock_ms.max(obs.response_ts_ms);
                let check_now = self.clock_ms;
                self.venue_snapshot_failures[vi] = 0;
                self.venue_snapshot_backoff_until_ms[vi] = 0;

                if let Err(clock_err) = validate_snapshot_observation(venue, &obs, 5_000) {
                    self.venue_reconciled[vi] = false;
                    self.oms
                        .record_snapshot_failure(venue, &clock_err, check_now)?;
                    return Ok(false);
                }
                let snap = obs.snapshot;
                if gw.account_id().is_some()
                    && snap.account_id.as_deref() != gw.account_id().as_deref()
                {
                    self.venue_reconciled[vi] = false;
                    self.oms.record_snapshot_failure(
                        venue,
                        &format!(
                            "snapshot account_id mismatch: got={:?} expected={:?}",
                            snap.account_id,
                            gw.account_id()
                        ),
                        check_now,
                    )?;
                    return Ok(false);
                }
                let (Some(eq), Some(free)) = (snap.equity_usd, snap.available_margin_usd) else {
                    self.venue_reconciled[vi] = false;
                    self.oms.record_snapshot_failure(
                        venue,
                        "snapshot missing equity_usd or available_margin_usd",
                        check_now,
                    )?;
                    return Ok(false);
                };
                self.risk.update_venue_margin(venue, eq, free, snap.ts_ms);
                self.ems.sync_risk(&self.risk);
                let clean = self.oms.reconcile_venue_snapshot(&snap, check_now)?;
                self.venue_reconciled[vi] = clean;
                if clean {
                    self.venue_reconnect_barrier[vi] = false;
                }
                Ok(clean)
            }
            Err(e) => {
                self.venue_reconciled[vi] = false;
                let check_now = self.current_local_ms(now_ms);
                self.clock_ms = self.clock_ms.max(check_now);
                let (should_backoff, retry_after_ms) = Self::is_backoff_worthy_error(&e);
                if should_backoff {
                    self.venue_snapshot_failures[vi] =
                        self.venue_snapshot_failures[vi].saturating_add(1);
                    self.venue_snapshot_backoff_until_ms[vi] =
                        Self::compute_venue_endpoint_backoff_ms(
                            venue,
                            1,
                            self.venue_snapshot_failures[vi],
                            check_now,
                            retry_after_ms,
                        );
                }
                self.oms
                    .record_snapshot_failure(venue, &e.to_string(), check_now)?;
                Ok(false)
            }
        }
    }

    fn refresh_startup_reconcile_barrier(&mut self, now_ms: i64) {
        let venues: Vec<Venue> = self.ems.gateways().keys().copied().collect();
        let mut all_clean = !venues.is_empty()
            && venues
                .iter()
                .all(|v| self.venue_reconciled[v.idx()]);
        let ref_venues = self.referenced_exposure_venues();
        for v in Venue::ALL {
            if ref_venues[v.idx()] && self.ems.gateway(v).is_none() {
                self.venue_reconciled[v.idx()] = false;
                all_clean = false;
                let _ = self.oms.storage_mut().record_risk_event(
                    "STARTUP_RECONCILE_MISSING_GATEWAY",
                    &format!("venue {v} holds persisted position/active order without registered gateway"),
                    now_ms,
                );
            }
        }
        if all_clean && !self.oms.has_hard_reconcile_locks() {
            self.startup_reconcile_barrier = false;
        }
    }

    pub fn reconcile_snapshots(&mut self, now_ms: i64) -> Result<(), CoreError> {
        self.clock_ms = self.clock_ms.max(now_ms);
        let now_ms = self.clock_ms;
        let venues: Vec<Venue> = self.ems.gateways().keys().copied().collect();
        for venue in venues {
            self.last_snapshot_reconcile_ms[venue.idx()] = Some(now_ms);
            let _ = self.reconcile_single_venue_snapshot(venue, now_ms)?;
        }
        self.refresh_startup_reconcile_barrier(self.clock_ms);
        Ok(())
    }

    /// Fetch and atomically ingest paginated funding settlements for `venue`, persisting a
    /// per-venue funding watermark and overlapping 5 minutes on restart/disconnect so no boundary
    /// settlement is ever skipped while `(venue, settlement_id)` deduplication guarantees once-only
    /// booking in OMS and Ledger.
    pub fn backfill_funding_settlements(
        &mut self,
        venue: Venue,
        limit: usize,
        now_ms: i64,
    ) -> Result<usize, CoreError> {
        self.clock_ms = self.clock_ms.max(now_ms);
        let now_ms = self.clock_ms;
        let Some(gw) = self.ems.gateway(venue).cloned() else {
            return Ok(0);
        };
        let vi = venue.idx();
        let prev_wm = self.ledger.funding_watermark(venue).cloned();
        let prev_scan = self.oms.storage().funding_scan_progress(venue)?;
        let since_ms = prev_scan
            .as_ref()
            .map(|s| s.since_ms)
            .unwrap_or_else(|| {
                prev_wm
                    .as_ref()
                    .map(|w| {
                        w.last_settle_ts_ms
                            .saturating_sub(
                                crate::readonly_reconcile::FUNDING_PAGINATION_CUTOFF_SLACK_MS,
                            )
                            .max(0)
                    })
                    .unwrap_or_else(|| {
                        self.oms
                            .positions()
                            .values()
                            .filter(|p| p.long_venue == venue || p.short_venue == venue)
                            .map(|p| p.opened_ms)
                            .min()
                            .unwrap_or(0)
                            .max(0)
                    })
            });

        let mut cursor: Option<String> = prev_scan.as_ref().map(|s| s.resume_cursor.clone());
        let mut seen_cursors: rustc_hash::FxHashSet<String> = rustc_hash::FxHashSet::default();
        if let Some(ref c) = cursor {
            seen_cursors.insert(c.clone());
        }
        let mut ingested = 0usize;
        let mut max_settle_ts = prev_wm
            .as_ref()
            .map(|w| w.last_settle_ts_ms)
            .unwrap_or(0)
            .max(
                prev_scan
                    .as_ref()
                    .map(|s| s.pending_max_settle_ts_ms)
                    .unwrap_or(0),
            );
        let mut final_cursor = prev_wm.and_then(|w| w.cursor);

        let mut pagination_complete = false;
        for _ in 0..32 {
            gw.advance_sim_clock(now_ms);
            let page = match gw.fetch_funding_settlements_page(since_ms, cursor.as_deref(), limit) {
                Ok(p) => {
                    self.venue_funding_failures[vi] = 0;
                    self.venue_funding_backoff_until_ms[vi] = 0;
                    p
                }
                Err(e) => {
                    let (should_backoff, retry_after_ms) = Self::is_backoff_worthy_error(&e);
                    if should_backoff {
                        self.venue_funding_failures[vi] =
                            self.venue_funding_failures[vi].saturating_add(1);
                        self.venue_funding_backoff_until_ms[vi] =
                            Self::compute_venue_endpoint_backoff_ms(
                                venue,
                                2,
                                self.venue_funding_failures[vi],
                                now_ms,
                                retry_after_ms,
                            );
                    }
                    if let Some(ref resume_c) = cursor {
                        let prog = crate::storage::FundingScanProgress {
                            venue,
                            resume_cursor: resume_c.clone(),
                            since_ms,
                            pending_max_settle_ts_ms: max_settle_ts,
                            updated_ms: now_ms,
                        };
                        let batch = crate::storage::AtomicWriteBatch {
                            funding_scan_step: Some((venue, Some(&prog))),
                            ..Default::default()
                        };
                        let _ = self.oms.storage_mut().commit_batch(&batch);
                    }
                    let _ = self.oms.storage_mut().record_risk_event(
                        "FUNDING_BACKFILL_ERROR",
                        &format!("{venue}: {e}"),
                        now_ms,
                    );
                    return Ok(ingested);
                }
            };
            if page.has_missing_fields {
                if let Some(ref resume_c) = cursor {
                    let prog = crate::storage::FundingScanProgress {
                        venue,
                        resume_cursor: resume_c.clone(),
                        since_ms,
                        pending_max_settle_ts_ms: max_settle_ts,
                        updated_ms: now_ms,
                    };
                    let batch = crate::storage::AtomicWriteBatch {
                        funding_scan_step: Some((venue, Some(&prog))),
                        ..Default::default()
                    };
                    let _ = self.oms.storage_mut().commit_batch(&batch);
                }
                let _ = self.oms.storage_mut().record_risk_event(
                    "FUNDING_BACKFILL_MISSING_FIELDS",
                    &format!("{venue}: funding page flagged has_missing_fields"),
                    now_ms,
                );
                return Ok(ingested);
            }
            for mut fs in page.settlements {
                if fs.venue != venue || !Ledger::is_valid_funding_settlement(&fs) {
                    continue;
                }
                max_settle_ts = max_settle_ts.max(fs.settle_ts_ms);
                if !self
                    .ledger
                    .has_funding_settlement(fs.venue, &fs.settlement_id)
                {
                    fs.pair_id = self.oms.commit_funding_settlement_atomic(&fs, now_ms)?;
                    if self.ledger.publish_committed_funding_settlement(&fs) {
                        ingested += 1;
                    }
                }
            }
            if let Some(ref nc) = page.next_cursor {
                final_cursor = Some(nc.clone());
            }
            if !page.has_more {
                pagination_complete = true;
                break;
            }
            let Some(next) = page.next_cursor.filter(|s| !s.trim().is_empty()) else {
                let batch = crate::storage::AtomicWriteBatch {
                    funding_scan_step: Some((venue, None)),
                    ..Default::default()
                };
                let _ = self.oms.storage_mut().commit_batch(&batch);
                let _ = self.oms.storage_mut().record_risk_event(
                    "FUNDING_BACKFILL_BROKEN_CURSOR",
                    &format!("{venue}: has_more=true without next_cursor"),
                    now_ms,
                );
                return Ok(ingested);
            };
            if !seen_cursors.insert(next.clone()) {
                let batch = crate::storage::AtomicWriteBatch {
                    funding_scan_step: Some((venue, None)),
                    ..Default::default()
                };
                let _ = self.oms.storage_mut().commit_batch(&batch);
                let _ = self.oms.storage_mut().record_risk_event(
                    "FUNDING_BACKFILL_CURSOR_LOOP",
                    &format!("{venue}: cursor loop at '{next}'"),
                    now_ms,
                );
                return Ok(ingested);
            }
            cursor = Some(next);
        }

        if !pagination_complete {
            if let Some(resume_cursor) = cursor {
                let prog = crate::storage::FundingScanProgress {
                    venue,
                    resume_cursor,
                    since_ms,
                    pending_max_settle_ts_ms: max_settle_ts,
                    updated_ms: now_ms,
                };
                let detail = format!(
                    "{venue}: funding backfill reached max_pages=32 with has_more=true; resume_cursor={} watermark held",
                    prog.resume_cursor
                );
                let mut batch = crate::storage::AtomicWriteBatch {
                    funding_scan_step: Some((venue, Some(&prog))),
                    ..Default::default()
                };
                batch
                    .risk_events
                    .push(("FUNDING_BACKFILL_PAGINATION_INCOMPLETE", &detail, now_ms));
                self.oms.storage_mut().commit_batch(&batch)?;
            } else {
                let _ = self.oms.storage_mut().record_risk_event(
                    "FUNDING_BACKFILL_PAGINATION_INCOMPLETE",
                    &format!("{venue}: funding backfill reached max_pages=32 with has_more=true; watermark held"),
                    now_ms,
                );
            }
            return Ok(ingested);
        }

        if max_settle_ts > 0 {
            let wm = crate::storage::VenueWatermark {
                venue,
                cursor: final_cursor,
                last_settle_ts_ms: max_settle_ts,
                updated_ms: now_ms,
            };
            let batch = crate::storage::AtomicWriteBatch {
                funding_watermark: Some(&wm),
                funding_scan_step: Some((venue, None)),
                ..Default::default()
            };
            self.oms.storage_mut().commit_batch(&batch)?;
            self.ledger.publish_funding_watermark(wm);
        } else if prev_scan.is_some() {
            let batch = crate::storage::AtomicWriteBatch {
                funding_scan_step: Some((venue, None)),
                ..Default::default()
            };
            self.oms.storage_mut().commit_batch(&batch)?;
        }
        Ok(ingested)
    }

    pub fn backfill_fills_page(
        &mut self,
        venue: Venue,
        limit: usize,
        now_ms: i64,
    ) -> Result<Option<FillPageIngestOutcome>, CoreError> {
        self.clock_ms = self.clock_ms.max(now_ms);
        let now_ms = self.clock_ms;
        if self.ems.gateway(venue).is_none() {
            return Ok(None);
        }
        let nested = self.ems.defer_hedges;
        self.ems.defer_hedges = true;
        self.incomplete_history[venue.idx()] = true;
        let result = self.ingest_history(venue, limit, now_ms);
        self.ems.defer_hedges = nested;
        if matches!(&result,Ok(Some(page)) if page.complete) {
            self.incomplete_history[venue.idx()] = false;
            if !nested {
                self.guarded_hedges(now_ms)?;
            }
        }
        if !nested && self.incomplete_history[venue.idx()] {
            self.evaluate_and_apply_risk(now_ms)?;
        }
        result
    }

    fn ingest_history(
        &mut self,
        venue: Venue,
        limit: usize,
        now_ms: i64,
    ) -> Result<Option<FillPageIngestOutcome>, CoreError> {
        let Some(gw) = self.ems.gateway(venue).cloned() else {
            return Ok(None);
        };
        let mut total = FillPageIngestOutcome {
            complete: false,
            new_fills: 0,
            fee_backfills: 0,
            fee_conflicts: 0,
            invalid_records: 0,
            watermark_advanced: false,
        };
        for _ in 0..64 {
            let scan = self.oms.storage().scan_cursor(venue)?;
            let cursor = scan
                .clone()
                .or_else(|| self.ledger.watermark(venue).and_then(|w| w.cursor.clone()));
            let mut page = match gw.fetch_fills_page(cursor.as_deref(), limit) {
                Ok(p) => {
                    self.venue_fills_failures[venue.idx()] = 0;
                    self.venue_fills_backoff_until_ms[venue.idx()] = 0;
                    p
                }
                Err(e) => {
                    let (should_backoff, retry_after_ms) = Self::is_backoff_worthy_error(&e);
                    if should_backoff {
                        let vi = venue.idx();
                        self.venue_fills_failures[vi] =
                            self.venue_fills_failures[vi].saturating_add(1);
                        self.venue_fills_backoff_until_ms[vi] =
                            Self::compute_venue_endpoint_backoff_ms(
                                venue,
                                0,
                                self.venue_fills_failures[vi],
                                now_ms,
                                retry_after_ms,
                            );
                    }
                    self.oms.storage_mut().record_risk_event(
                        "BACKFILL_PAGE_ERROR_WATERMARK_HELD",
                        &format!("{venue}: {e}"),
                        now_ms,
                    )?;
                    return Ok(None);
                }
            };
            let more = page.has_more();
            if more && page.fills.is_empty() {
                page.has_missing_fields = true;
            }
            // Tracked observations commit with OMS first. No cursor can cross a failed order
            // transaction. Retrying the same page reuses persisted venue trade IDs.
            let mut external = Vec::new();
            // Within one page, process the best identified version before anonymous duplicates.
            for f in &mut page.fills {
                f.normalize_ids();
            }
            page.fills.sort_by_key(|f| {
                self.oms
                    .resolve_client_order_id(
                        f.venue,
                        f.client_order_id.as_deref().unwrap_or(""),
                        f.exchange_order_id.as_deref(),
                    )
                    .is_none()
            });
            let mut disputed_tracked = 0usize;
            for f in page.fills {
                if f.venue != venue || !Ledger::is_valid_fill_record(&f) {
                    external.push(f);
                    continue;
                }
                match self.observe_trade(&f, now_ms) {
                    Ok(true) => {}
                    Ok(false) => external.push(f),
                    Err(CoreError::InvariantViolation(_)) => {
                        // `observe_trade` has already recorded the `fee_conflict:disputed:*` lock
                        // and `DISPUTED_TRADE` risk event. Keep history incomplete (blocking new risk)
                        // WITHOUT aborting `handle_tick` before hedging/flatten/closing/strategy steps!
                        disputed_tracked += 1;
                    }
                    Err(other) => return Err(other),
                }
            }
            if disputed_tracked > 0 {
                page.has_missing_fields = true;
            }
            let malformed = page.has_missing_fields;
            page.fills = external;
            let out = self
                .ledger
                .ingest_fills_page(self.oms.storage_mut(), venue, page, now_ms)?;
            total.complete = out.complete && disputed_tracked == 0;
            total.new_fills += out.new_fills;
            total.fee_backfills += out.fee_backfills;
            total.fee_conflicts += out.fee_conflicts;
            total.invalid_records += out.invalid_records + disputed_tracked;
            total.watermark_advanced |= out.watermark_advanced;
            if !malformed
                && disputed_tracked == 0
                && out.invalid_records == 0
                && out.fee_conflicts == 0
            {
                if self.ledger.venue_pending(venue)
                    && self.oms.storage().scan_cursor(venue)?.is_some()
                {
                    continue;
                }
                if scan.is_some() && !self.ledger.venue_pending(venue) {
                    continue;
                }
            }
            if !more || !out.watermark_advanced {
                break;
            }
        }
        Ok(Some(total))
    }
}
