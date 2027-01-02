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
use crate::fixed::{Price, Qty, SignedQty, Usd};
use crate::ledger::{
    AccountGeneralLedgerView, FillPageIngestOutcome, Ledger, StrategyInstanceSubLedger,
    StrategyLegSubLedger, StrategyPairSubLedger,
};
use crate::market::{MarketConfig, MarketState};
use crate::model::{
    normalize_currency, validate_snapshot_observation, AccountAuthorizationPolicy,
    AccountBalanceBaseline, AccountDiscrepancy, AccountKey, AccountReconcileReport, BalanceBasis,
    BalanceReconcileScope, BalanceReconcileStatus, CoreError, CoreEvent, FeeStatus,
    FillAttribution, FillRecord, FundingAllocationRecord, FundingAllocationRevision,
    FundingRepairReport, FundingSettlement, FundingVoucher, GatewayError, OperatorControlAction,
    OperatorControlPolicy, OperatorControlReceipt, OperatorControlRequest, OperatorControlState,
    OperatorControlStatus, OrderReport, OrderRole, OrderStatus, OrderType, Side, SnapshotTiming,
    StrategyIntent, StrategyRequest, TimestampPrecision, Venue, VenueGateway, DEFAULT_ACCOUNT_ENV,
    DEFAULT_ACCOUNT_ID, DEFAULT_CURRENCY,
};
use crate::oms::{ReconcileLockKey, SingleWriterOms};
use crate::risk::{RiskAction, RiskConfig, RiskDecision, RiskManager};
use crate::storage::{AtomicWriteBatch, Storage};
use crate::strategies::{
    check_execution_env_gate, ExecutionEnvironment, Strategy, StrategyContext, StrategyMetadata,
    StrategyRejection, StrategyRejectionStage,
};
use rustc_hash::FxHashMap;
use std::sync::Arc;

/// Configuration bundle for `TradingEngine`.
#[derive(Debug, Clone, Default)]
pub struct EngineConfig {
    pub execution_env: ExecutionEnvironment,
    /// Optional override for the stable strategy instance ID (defaults to `strategy.strategy_instance_id()`).
    pub strategy_instance_id: Option<String>,
    /// Optional explicit run ID for this launch (if `None`, a unique run ID is minted and persisted in `engine_runs`).
    pub run_id: Option<String>,
    /// Core-enforced strategy-to-account authorization policy.
    pub account_authorizations: AccountAuthorizationPolicy,
    /// Core-enforced operator control authorization policy (fail-closed if empty).
    pub operator_control_policy: OperatorControlPolicy,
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
    /// When true (default in `production_aligned` / `try_from_arb5_toml_str`), missing balance
    /// baselines fail closed as `MissingBalanceBaseline` / `BalanceReconcileStatus::Incomplete`
    /// instead of silently skipping balance reconciliation.
    pub enforce_balance_reconciliation: bool,
}

impl EngineConfig {
    /// Production-aligned intervals preventing REST polling storms while bypassing throttles on locks/gaps.
    pub fn production_aligned() -> Self {
        Self {
            execution_env: ExecutionEnvironment::OfflineSim,
            strategy_instance_id: None,
            run_id: None,
            account_authorizations: AccountAuthorizationPolicy::default(),
            operator_control_policy: OperatorControlPolicy::default(),
            market: MarketConfig::default(),
            ems: EmsConfig::default(),
            risk: RiskConfig::default(),
            configured_venues: Vec::new(),
            config_validation_error: None,
            order_poll_interval_ms: 1_000,
            fills_backfill_interval_ms: 2_000,
            snapshot_reconcile_interval_ms: 15_000,
            funding_backfill_interval_ms: 60_000,
            enforce_balance_reconciliation: false,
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
    strategy_instance_id: String,
    run_id: String,
    account_authorizations: AccountAuthorizationPolicy,
    operator_control_policy: OperatorControlPolicy,
    operator_control_state: OperatorControlState,
    operator_control_receipts: FxHashMap<String, OperatorControlReceipt>,
    order_poll_interval_ms: i64,
    fills_backfill_interval_ms: i64,
    snapshot_reconcile_interval_ms: i64,
    funding_backfill_interval_ms: i64,
    last_order_poll_ms: Option<i64>,
    last_fills_backfill_ms: [Option<i64>; 6],
    last_snapshot_reconcile_ms: [Option<i64>; 6],
    last_funding_backfill_ms: [Option<i64>; 6],
    last_account_fills_backfill_ms: FxHashMap<AccountKey, i64>,
    last_account_snapshot_reconcile_ms: FxHashMap<AccountKey, i64>,
    last_account_funding_backfill_ms: FxHashMap<AccountKey, i64>,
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
    incomplete_account_history: FxHashMap<AccountKey, bool>,
    /// Per-venue clean account-snapshot reconciliation status since startup or last disconnect/reconnect.
    venue_reconciled: [bool; 6],
    account_reconciled: FxHashMap<AccountKey, bool>,
    /// Enforce fail-closed balance reconciliation (including `MissingBalanceBaseline` detection).
    enforce_balance_reconciliation: bool,
    /// Persisted trusted opening balance baselines `(AccountKey, currency) -> AccountBalanceBaseline`.
    account_balance_baselines: FxHashMap<(AccountKey, String), AccountBalanceBaseline>,
    /// Tolerance for expected-vs-actual account balance reconciliation (default `$0.01`).
    balance_reconcile_tolerance: Usd,
    /// Latest persisted account reconciliation report per `AccountKey`.
    account_reconcile_reports: FxHashMap<AccountKey, AccountReconcileReport>,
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
    /// Registered strategy instances indexed in deterministic dispatch order.
    strategies: Vec<(String, Box<dyn Strategy>)>,
    /// Bounded audit trail of recent strategy intent/order rejections.
    recent_strategy_rejections: Vec<StrategyRejection>,
    request_buf: Vec<StrategyRequest>,
}

impl TradingEngine {
    /// Open or deterministically recover a `TradingEngine` from SQLite WAL storage with a single
    /// strategy instance (convenience wrapper over `recover_multi`).
    ///
    /// Enforces `check_execution_env_gate` immediately on startup (refuses `MainnetLive`
    /// without `confirm_mainnet == true` or for `ReferenceExample` strategies).
    pub fn recover(
        cfg: EngineConfig,
        storage: Storage,
        strategy: Box<dyn Strategy>,
        now_ms: i64,
    ) -> Result<Self, CoreError> {
        Self::recover_multi(cfg, storage, vec![strategy], now_ms)
    }

    /// Open or deterministically recover a `TradingEngine` with one or more strategy instances
    /// sharing the same single-writer core, risk manager, ledger, and accounts.
    pub fn recover_multi(
        cfg: EngineConfig,
        storage: Storage,
        strategies_in: Vec<Box<dyn Strategy>>,
        now_ms: i64,
    ) -> Result<Self, CoreError> {
        cfg.validate()?;
        if strategies_in.is_empty() {
            return Err(CoreError::InvariantViolation(
                "TradingEngine requires at least one registered strategy instance".into(),
            ));
        }

        let mut configured_venues = cfg.configured_venues.clone();
        let mut strategies: Vec<(String, Box<dyn Strategy>)> =
            Vec::with_capacity(strategies_in.len());
        let mut seen_ids = rustc_hash::FxHashSet::default();
        let single_override = if strategies_in.len() == 1 {
            cfg.strategy_instance_id
                .clone()
                .filter(|s| !s.trim().is_empty())
        } else {
            None
        };

        for strategy in strategies_in {
            if let Some(err) = strategy.config_validation_error() {
                return Err(CoreError::InvariantViolation(format!(
                    "invalid Strategy config: {err}"
                )));
            }
            if let Some(strat_caps) = strategy.venue_capabilities() {
                if strat_caps != cfg.risk.venue_capabilities {
                    return Err(CoreError::InvariantViolation(
                        "capability table mismatch between Strategy and EngineConfig (Risk/EMS)"
                            .into(),
                    ));
                }
            }
            for v in strategy.configured_venues() {
                if !configured_venues.contains(&v) {
                    configured_venues.push(v);
                }
            }
            let meta = strategy.metadata();
            check_execution_env_gate(&meta, cfg.execution_env)
                .map_err(CoreError::InvariantViolation)?;
            let inst_id = single_override
                .clone()
                .unwrap_or_else(|| strategy.strategy_instance_id());
            if inst_id.trim().is_empty() {
                return Err(CoreError::InvariantViolation(
                    "strategy_instance_id must be non-empty".into(),
                ));
            }
            if !seen_ids.insert(inst_id.clone()) {
                return Err(CoreError::InvariantViolation(format!(
                    "duplicate strategy_instance_id '{inst_id}'"
                )));
            }
            strategies.push((inst_id, strategy));
        }
        configured_venues.sort();
        configured_venues.dedup();
        cfg.risk
            .venue_capabilities
            .validate_for_venues(&configured_venues)?;

        let strategy_instance_id = cfg
            .strategy_instance_id
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| strategies[0].0.clone());
        let env_slug = cfg.execution_env.account_env_slug();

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
        let mut account_reconcile_reports = FxHashMap::default();
        for rep in &loaded.account_reconcile_reports {
            account_reconcile_reports.insert(rep.account.clone(), rep.clone());
        }
        let mut account_balance_baselines = FxHashMap::default();
        for bl in &loaded.account_balance_baselines {
            account_balance_baselines.insert(
                (bl.account.clone(), normalize_currency(&bl.currency)),
                bl.clone(),
            );
        }
        let mut operator_control_receipts = FxHashMap::default();
        for rec in &loaded.operator_control_receipts {
            operator_control_receipts.insert(rec.request_id.clone(), rec.clone());
        }
        let operator_control_state = loaded.operator_control_state.clone().unwrap_or_default();
        let ledger = Ledger::rebuild_from_storage(&loaded);
        let mut risk = RiskManager::new(cfg.risk.clone(), loaded.stop_loss);
        let mut oms = SingleWriterOms::recover(storage, now_ms)?;
        let run_rec = oms.storage_mut().register_engine_run(
            &strategy_instance_id,
            env_slug,
            cfg.run_id.as_deref(),
            now_ms,
        )?;
        let run_id = run_rec.run_id;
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
        ems.default_environment = env_slug.to_string();
        ems.current_run_id = run_id.clone();
        ems.entry_risk = risk.clone();

        let mut engine = Self {
            execution_env: cfg.execution_env,
            strategy_instance_id,
            run_id,
            account_authorizations: cfg.account_authorizations,
            operator_control_policy: cfg.operator_control_policy,
            operator_control_state,
            operator_control_receipts,
            order_poll_interval_ms: cfg.order_poll_interval_ms,
            fills_backfill_interval_ms: cfg.fills_backfill_interval_ms,
            snapshot_reconcile_interval_ms: cfg.snapshot_reconcile_interval_ms,
            funding_backfill_interval_ms: cfg.funding_backfill_interval_ms,
            last_order_poll_ms: None,
            last_fills_backfill_ms: [None; 6],
            last_snapshot_reconcile_ms: [None; 6],
            last_funding_backfill_ms: [None; 6],
            last_account_fills_backfill_ms: FxHashMap::default(),
            last_account_snapshot_reconcile_ms: FxHashMap::default(),
            last_account_funding_backfill_ms: FxHashMap::default(),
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
            incomplete_account_history: FxHashMap::default(),
            venue_reconciled: [false; 6],
            account_reconciled: FxHashMap::default(),
            enforce_balance_reconciliation: cfg.enforce_balance_reconciliation
                || matches!(
                    cfg.execution_env,
                    ExecutionEnvironment::Paper | ExecutionEnvironment::MainnetLive { .. }
                ),
            account_balance_baselines,
            balance_reconcile_tolerance: Usd::from_cents(1),
            account_reconcile_reports,
            startup_reconcile_barrier,
            venue_reconnect_barrier: [false; 6],
            configured_venues,
            market,
            oms,
            risk,
            ledger,
            ems,
            strategies,
            recent_strategy_rejections: Vec::new(),
            request_buf: Vec::with_capacity(16),
        };
        // Idempotently repair any already-ingested unowned raw fills that verifiably belong to
        // tracked OMS orders (e.g., Lighter numeric `client_order_index` fills persisted before
        // order-ID mapping existed), without issuing any orders/cancels or double-counting fills.
        engine.reconcile_unowned_ledger_fills(now_ms)?;
        // R02: Resume and complete any persisted pending funding reallocation tasks on startup!
        let _ = engine.process_pending_funding_reallocations(now_ms)?;
        Ok(engine)
    }

    /// Attach a live wall-clock provider (used by `live_runner` so snapshot requests issued after
    /// slow earlier steps in a tick measure request/response time accurately instead of tick start).
    pub fn with_wall_clock(mut self, clock: Arc<dyn Fn() -> i64 + Send + Sync>) -> Self {
        self.ems.wall_clock = Some(clock.clone());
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

    #[inline]
    pub fn strategy_instance_id(&self) -> &str {
        &self.strategy_instance_id
    }

    #[inline]
    pub fn run_id(&self) -> &str {
        &self.run_id
    }

    #[inline]
    pub const fn account_env_slug(&self) -> &'static str {
        self.execution_env.account_env_slug()
    }

    pub fn authorize_strategy_account(
        &mut self,
        strategy_instance_id: impl Into<String>,
        account: AccountKey,
    ) {
        self.account_authorizations
            .authorize(strategy_instance_id, account);
    }

    fn check_all_strategies_env_gate(&self) -> Result<(), String> {
        for (_, strat) in &self.strategies {
            check_execution_env_gate(&strat.metadata(), self.execution_env)?;
        }
        Ok(())
    }

    pub fn register_gateway_for_account(
        &mut self,
        account: AccountKey,
        gw: Arc<dyn VenueGateway>,
    ) -> Result<(), CoreError> {
        if let Err(reason) = self.check_all_strategies_env_gate() {
            let _ = self.oms.storage_mut().record_risk_event(
                "GATEWAY_REGISTRATION_REJECTED",
                &format!("account={account} env_gate_failed: {reason}"),
                self.clock_ms,
            );
            return Err(CoreError::InvariantViolation(reason));
        }
        if !gw.is_simulated() {
            let msg = format!("refusing non-simulated gateway registration for account {account}");
            let _ = self.oms.storage_mut().record_risk_event(
                "GATEWAY_REGISTRATION_REJECTED",
                &msg,
                self.clock_ms,
            );
            return Err(CoreError::InvariantViolation(msg));
        }
        self.venue_reconciled[account.venue.idx()] = false;
        self.account_reconciled.insert(account.clone(), false);
        let inc = self.oms.storage().history_incomplete_for_account(&account)?;
        self.incomplete_account_history.insert(account.clone(), inc);
        self.ems.register_gateway_for_account(account, gw)
    }

    pub fn register_gateway(&mut self, gw: Arc<dyn VenueGateway>) -> Result<(), CoreError> {
        if let Err(reason) = self.check_all_strategies_env_gate() {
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
        let acct_id = gw
            .account_id()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_ACCOUNT_ID.to_string());
        let account = AccountKey::normalized(self.account_env_slug(), v, &acct_id);
        self.venue_reconciled[v.idx()] = false;
        self.account_reconciled.insert(account.clone(), false);
        let inc = self.oms.storage().history_incomplete_for_account(&account)?;
        self.incomplete_account_history.insert(account, inc);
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
        if let Err(reason) = self.check_all_strategies_env_gate() {
            let _ = self.oms.storage_mut().record_risk_event(
                "LIVE_GATEWAY_REGISTRATION_REJECTED",
                &format!("venue={v} env_gate_failed: {reason}"),
                self.clock_ms,
            );
            return Err(CoreError::InvariantViolation(reason));
        }
        let acct = gw.account_id().unwrap_or_default();
        let epoch = gw.claimed_epoch();
        let account_key = AccountKey::normalized(self.account_env_slug(), v, &acct);
        self.ems.register_live_fenced_gateway(gw, auth)?;
        self.venue_reconciled[v.idx()] = false;
        self.account_reconciled.insert(account_key, false);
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
        let account_key =
            crate::bootstrap::resolve_gateway_account_key(self.execution_env, gw.as_ref())?;
        self.register_readonly_gateway_for_account(account_key, gw)
    }

    /// Register a strictly read-only real-protocol gateway under an explicit verified `AccountKey`,
    /// supporting multiple accounts on the same venue.
    pub fn register_readonly_gateway_for_account(
        &mut self,
        account_key: AccountKey,
        gw: Arc<crate::readonly_reconcile::ReadOnlyVenueGateway>,
    ) -> Result<(), CoreError> {
        let v = gw.venue();
        if self.execution_env.is_mainnet_live() {
            return Err(CoreError::InvariantViolation(format!(
                "refusing readonly gateway registration for {account_key} in MainnetLive mode; use register_live_fenced_gateway"
            )));
        }
        crate::bootstrap::validate_gateway_account_identity(
            &account_key,
            self.execution_env,
            gw.as_ref(),
        )?;
        self.ems
            .register_readonly_gateway_for_account(account_key.clone(), gw)?;
        self.venue_reconciled[v.idx()] = false;
        self.account_reconciled.insert(account_key.clone(), false);
        let _ = self.oms.storage_mut().record_risk_event(
            "READONLY_GATEWAY_REGISTERED",
            &format!("account={account_key}"),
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

    /// Dynamically register an additional strategy instance on a running engine (enforces
    /// unique `strategy_instance_id`, capability parity, and environment graduation gate).
    pub fn register_strategy(&mut self, strategy: Box<dyn Strategy>) -> Result<String, CoreError> {
        if let Some(err) = strategy.config_validation_error() {
            return Err(CoreError::InvariantViolation(format!(
                "invalid Strategy config: {err}"
            )));
        }
        if let Some(strat_caps) = strategy.venue_capabilities() {
            if strat_caps != self.risk.cfg.venue_capabilities {
                return Err(CoreError::InvariantViolation(
                    "capability table mismatch between Strategy and EngineConfig (Risk/EMS)".into(),
                ));
            }
        }
        check_execution_env_gate(&strategy.metadata(), self.execution_env)
            .map_err(CoreError::InvariantViolation)?;
        let inst_id = strategy.strategy_instance_id();
        if inst_id.trim().is_empty() {
            return Err(CoreError::InvariantViolation(
                "strategy_instance_id must be non-empty".into(),
            ));
        }
        if self.strategies.iter().any(|(id, _)| id == &inst_id) {
            return Err(CoreError::InvariantViolation(format!(
                "duplicate strategy_instance_id '{inst_id}'"
            )));
        }
        for v in strategy.configured_venues() {
            if !self.configured_venues.contains(&v) {
                self.configured_venues.push(v);
            }
        }
        self.configured_venues.sort();
        self.configured_venues.dedup();
        self.risk
            .cfg
            .venue_capabilities
            .validate_for_venues(&self.configured_venues)?;
        self.strategies.push((inst_id.clone(), strategy));
        Ok(inst_id)
    }

    pub fn strategy_instance_ids(&self) -> Vec<&str> {
        self.strategies.iter().map(|(id, _)| id.as_str()).collect()
    }

    pub fn recent_strategy_rejections(&self) -> &[StrategyRejection] {
        &self.recent_strategy_rejections
    }

    pub fn drain_strategy_rejections(&mut self) -> Vec<StrategyRejection> {
        std::mem::take(&mut self.recent_strategy_rejections)
    }

    fn deliver_strategy_rejection(&mut self, rejection: StrategyRejection) {
        if let Some((_, strat)) = self
            .strategies
            .iter_mut()
            .find(|(id, _)| id == &rejection.strategy_instance_id)
        {
            strat.on_intent_rejected(&rejection);
        } else if self.strategies.len() == 1 && rejection.strategy_instance_id.trim().is_empty() {
            self.strategies[0].1.on_intent_rejected(&rejection);
        }
        self.recent_strategy_rejections.push(rejection);
        if self.recent_strategy_rejections.len() > 256 {
            let excess = self.recent_strategy_rejections.len() - 256;
            self.recent_strategy_rejections.drain(0..excess);
        }
    }

    pub fn strategy_metadata(&self) -> StrategyMetadata {
        self.strategies[0].1.metadata()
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

    /// Cancel an active order and submit a replacement preserving original `strategy_instance_id`,
    /// `pair_id`, `leg_id`, and `AccountKey`, flushing any confirmed execution fills to `Ledger`.
    pub fn replace_order(
        &mut self,
        old_client_order_id: &str,
        new_price: Price,
        new_qty: Option<Qty>,
        reason: &str,
        now_ms: i64,
    ) -> Result<Option<String>, CoreError> {
        self.clock_ms = self.clock_ms.max(now_ms);
        let now_ms = self.clock_ms;
        let res = self.ems.replace_order(
            &mut self.oms,
            &self.market,
            old_client_order_id,
            new_price,
            new_qty,
            reason,
            self.risk.is_halted(),
            now_ms,
        );
        self.flush_execution_fills()?;
        res
    }

    /// Flush any newly confirmed execution fills & trade-reconciled cost replacements from EMS into `Ledger`.
    pub fn flush_execution_fills(&mut self) -> Result<(), CoreError> {
        let mut affected: Vec<(AccountKey, String, i64)> = Vec::new();
        let replacements = self.ems.drain_execution_replacements();
        for (acct, cid, exact_fills) in replacements {
            let attr = self.derive_fill_attribution_for_order(&cid);
            for f in &exact_fills {
                if let Some(ref a) = attr {
                    self.ledger
                        .set_fill_attribution_in_memory(&acct, &f.fill_id, a.clone());
                }
                if self
                    .ledger
                    .has_funding_settlement_after(&acct, &f.symbol, f.settle_ts_ms)
                {
                    affected.push((acct.clone(), f.symbol.clone(), f.settle_ts_ms));
                }
            }
            self.ledger
                .replace_order_execution_fills(&acct, &cid, exact_fills);
        }
        let fills = self.ems.drain_execution_fills();
        for fill in fills {
            let acct = fill.account_key();
            if self
                .ledger
                .has_funding_settlement_after(&acct, &fill.symbol, fill.settle_ts_ms)
            {
                affected.push((acct.clone(), fill.symbol.clone(), fill.settle_ts_ms));
            }
            if let Some(ref cid) = fill.client_order_id {
                if let Some(attr) = self.derive_fill_attribution_for_order(cid) {
                    self.ledger
                        .set_fill_attribution_in_memory(&acct, &fill.fill_id, attr);
                }
            }
            self.ledger.publish_execution(fill);
        }
        let order_rejections = self.ems.drain_order_rejections();
        for mut rej in order_rejections {
            if rej.strategy_instance_id.trim().is_empty() {
                rej.strategy_instance_id = self.strategy_instance_id.clone();
            }
            self.deliver_strategy_rejection(rej);
        }
        if !affected.is_empty() {
            let now = self.clock_ms;
            for (acct, sym, min_ts) in affected {
                let _ = self.reallocate_funding_for_account_symbol(
                    &acct,
                    &sym,
                    min_ts,
                    "late_execution_fill_reallocation",
                    now,
                )?;
            }
        }
        Ok(())
    }

    /// Recompute affected historical funding allocations on `(acct, symbol)` for settlements
    /// occurring after `min_affected_ts_ms` (or `>=` when venue rule includes same-ms fills),
    /// using historical leg positions reconstructed strictly at each settlement's `settle_ts_ms`.
    pub fn reallocate_funding_for_account_symbol(
        &mut self,
        acct: &AccountKey,
        symbol: &str,
        min_affected_ts_ms: i64,
        reason: &str,
        now_ms: i64,
    ) -> Result<Vec<FundingAllocationRevision>, CoreError> {
        let rule = self.ledger.venue_funding_rule(acct.venue);
        let candidate_settlements: Vec<FundingSettlement> = self
            .ledger
            .funding_settlements_for_account(acct)
            .into_iter()
            .filter(|fs| {
                fs.symbol == symbol
                    && if rule.include_same_ms_fills {
                        fs.settle_ts_ms >= min_affected_ts_ms
                    } else {
                        fs.settle_ts_ms > min_affected_ts_ms
                    }
            })
            .cloned()
            .collect();

        let mut to_commit = Vec::new();
        for fs in candidate_settlements {
            let prev_alloc = match self
                .ledger
                .funding_allocation_for_account(acct, &fs.settlement_id)
                .cloned()
            {
                Some(a) => a,
                None => FundingAllocationRecord {
                    environment: acct.environment.clone(),
                    venue: acct.venue,
                    account_id: acct.account_id.clone(),
                    settlement_id: fs.settlement_id.clone(),
                    symbol: fs.symbol.clone(),
                    currency: DEFAULT_CURRENCY.to_string(),
                    settle_ts_ms: fs.settle_ts_ms,
                    raw_amount_usd: fs.amount_usd,
                    unattributed_amount_usd: if fs.pair_id.is_none() {
                        fs.amount_usd
                    } else {
                        Usd::ZERO
                    },
                    rule_version: crate::model::FUNDING_ALLOCATION_RULE_VERSION.to_string(),
                    settlement_mode: rule.mode,
                    include_same_ms_fills: rule.include_same_ms_fills,
                    net_attributed_qty: SignedQty::ZERO,
                    exchange_position_qty: None,
                    funding_rate: None,
                    rounding_residual_raw: 0,
                    raw_voucher_json: serde_json::to_string(&fs).unwrap_or_default(),
                    allocations: Vec::new(),
                    allocated_ms: fs.settle_ts_ms,
                    revision: 1,
                    revision_reason: "legacy_synthesized".to_string(),
                },
            };
            let voucher = FundingVoucher {
                settlement_id: fs.settlement_id.clone(),
                currency: prev_alloc.currency.clone(),
                funding_rate: prev_alloc.funding_rate,
                exchange_position_qty: prev_alloc.exchange_position_qty,
                raw_voucher_json: prev_alloc.raw_voucher_json.clone(),
            };
            let legs = self.ledger.reconstruct_leg_positions_at_settle(
                acct,
                &fs.symbol,
                fs.settle_ts_ms,
                rule,
                self.oms.positions(),
                self.oms.orders(),
            );
            // Re-evaluate against historical positions at `settle_ts_ms` (never relying on current qty)
            let mut fs_eval = fs.clone();
            if fs_eval.pair_id.is_some()
                && !legs
                    .iter()
                    .any(|l| fs_eval.pair_id.as_deref() == Some(l.pair_id.as_str()))
            {
                fs_eval.pair_id = None;
            }
            let (mut new_alloc, _le, new_subs) = Ledger::compute_funding_allocation(
                &fs_eval,
                Some(&voucher),
                rule,
                &legs,
                now_ms,
            )?;
            if let Some(rev) = Ledger::compute_funding_reallocation_diff(
                &prev_alloc,
                &mut new_alloc,
                reason,
                now_ms,
            ) {
                to_commit.push((new_alloc, rev, new_subs));
            }
        }

        if to_commit.is_empty() {
            return Ok(Vec::new());
        }

        self.oms
            .commit_funding_reallocations_atomic(&to_commit, &[], now_ms)?;
        let mut out = Vec::with_capacity(to_commit.len());
        for (alloc, rev, subs) in to_commit {
            out.push(rev.clone());
            self.ledger.publish_funding_reallocation(alloc, subs, rev);
        }
        Ok(out)
    }

    /// Execute and clear all durable `pending_funding_reallocations` tasks persisted in SQLite.
    /// Idempotent across crashes and restarts; never alters general-ledger settled revenue.
    pub fn process_pending_funding_reallocations(
        &mut self,
        now_ms: i64,
    ) -> Result<Vec<FundingAllocationRevision>, CoreError> {
        let tasks = self.oms.storage().pending_funding_reallocations()?;
        if tasks.is_empty() {
            return Ok(Vec::new());
        }
        let mut all_revisions = Vec::new();
        for task in tasks {
            let acct = task.account_key();
            let rule = self.ledger.venue_funding_rule(acct.venue);
            let candidate_settlements: Vec<FundingSettlement> = self
                .ledger
                .funding_settlements_for_account(&acct)
                .into_iter()
                .filter(|fs| {
                    fs.symbol == task.symbol
                        && if rule.include_same_ms_fills {
                            fs.settle_ts_ms >= task.min_affected_ts_ms
                        } else {
                            fs.settle_ts_ms > task.min_affected_ts_ms
                        }
                })
                .cloned()
                .collect();

            let mut to_commit = Vec::new();
            for fs in candidate_settlements {
                let Some(prev_alloc) = self
                    .ledger
                    .funding_allocation_for_account(&acct, &fs.settlement_id)
                    .cloned()
                else {
                    continue;
                };
                let voucher = FundingVoucher {
                    settlement_id: fs.settlement_id.clone(),
                    currency: prev_alloc.currency.clone(),
                    funding_rate: prev_alloc.funding_rate,
                    exchange_position_qty: prev_alloc.exchange_position_qty,
                    raw_voucher_json: prev_alloc.raw_voucher_json.clone(),
                };
                let legs = self.ledger.reconstruct_leg_positions_at_settle(
                    &acct,
                    &fs.symbol,
                    fs.settle_ts_ms,
                    rule,
                    self.oms.positions(),
                    self.oms.orders(),
                );
                let mut fs_eval = fs.clone();
                if fs_eval.pair_id.is_some()
                    && !legs
                        .iter()
                        .any(|l| fs_eval.pair_id.as_deref() == Some(l.pair_id.as_str()))
                {
                    fs_eval.pair_id = None;
                }
                let (mut new_alloc, _le, new_subs) = Ledger::compute_funding_allocation(
                    &fs_eval,
                    Some(&voucher),
                    rule,
                    &legs,
                    now_ms,
                )?;
                if let Some(rev) = Ledger::compute_funding_reallocation_diff(
                    &prev_alloc,
                    &mut new_alloc,
                    &task.reason,
                    now_ms,
                ) {
                    to_commit.push((new_alloc, rev, new_subs));
                }
            }
            let clear = [(acct.clone(), task.symbol.clone())];
            self.oms
                .commit_funding_reallocations_atomic(&to_commit, &clear, now_ms)?;
            for (alloc, rev, subs) in to_commit {
                all_revisions.push(rev.clone());
                self.ledger.publish_funding_reallocation(alloc, subs, rev);
            }
        }
        Ok(all_revisions)
    }

    /// Offline copy-safe audit and repair entrypoint for historical funding allocations.
    /// Copies `source_db` via `IsolatedSqliteSnapshot` (leaving `source_db` byte-for-byte
    /// untouched), recomputes every historical funding allocation against exact settlement-time
    /// positions, commits revisions atomically to `target_copy_db`, and returns before/after diffs.
    pub fn repair_funding_allocations_on_copy(
        source_db: &std::path::Path,
        target_copy_db: &std::path::Path,
        now_ms: i64,
    ) -> Result<FundingRepairReport, CoreError> {
        let mut guard = crate::path_guard::OutputPathGuard::new();
        guard.protect_readonly_sqlite(source_db)?;
        guard.prepare_exclusive_sqlite_path(target_copy_db, "funding_repair_copy")?;
        let snap = crate::path_guard::IsolatedSqliteSnapshot::from_readonly_source(source_db)?;
        std::fs::copy(snap.path(), target_copy_db).map_err(|e| {
            CoreError::Storage(format!(
                "copy isolated snapshot to {}: {e}",
                target_copy_db.display()
            ))
        })?;

        let storage = Storage::open_file(target_copy_db)?;
        let loaded = storage.load_all()?;
        let mut ledger = Ledger::rebuild_from_storage(&loaded);
        let mut oms = SingleWriterOms::recover(storage, now_ms)?;

        let all_settlements: Vec<FundingSettlement> =
            ledger.funding_settlements().into_iter().cloned().collect();
        let mut total_raw = Usd::ZERO;
        let mut total_unattr_before = Usd::ZERO;
        let mut total_unattr_after = Usd::ZERO;
        let mut to_commit = Vec::new();

        for fs in &all_settlements {
            let acct = fs.account_key();
            let rule = ledger.venue_funding_rule(acct.venue);
            total_raw += fs.amount_usd;

            let prev_alloc = ledger
                .funding_allocation_for_account(&acct, &fs.settlement_id)
                .cloned()
                .unwrap_or_else(|| FundingAllocationRecord {
                    environment: acct.environment.clone(),
                    venue: acct.venue,
                    account_id: acct.account_id.clone(),
                    settlement_id: fs.settlement_id.clone(),
                    symbol: fs.symbol.clone(),
                    currency: DEFAULT_CURRENCY.to_string(),
                    settle_ts_ms: fs.settle_ts_ms,
                    raw_amount_usd: fs.amount_usd,
                    unattributed_amount_usd: if fs.pair_id.is_none() {
                        fs.amount_usd
                    } else {
                        Usd::ZERO
                    },
                    rule_version: crate::model::FUNDING_ALLOCATION_RULE_VERSION.to_string(),
                    settlement_mode: rule.mode,
                    include_same_ms_fills: rule.include_same_ms_fills,
                    net_attributed_qty: SignedQty::ZERO,
                    exchange_position_qty: None,
                    funding_rate: None,
                    rounding_residual_raw: 0,
                    raw_voucher_json: serde_json::to_string(fs).unwrap_or_default(),
                    allocations: Vec::new(),
                    allocated_ms: fs.settle_ts_ms,
                    revision: 1,
                    revision_reason: "legacy_pre_repair".to_string(),
                });
            total_unattr_before += prev_alloc.unattributed_amount_usd;

            let voucher = FundingVoucher {
                settlement_id: fs.settlement_id.clone(),
                currency: prev_alloc.currency.clone(),
                funding_rate: prev_alloc.funding_rate,
                exchange_position_qty: prev_alloc.exchange_position_qty,
                raw_voucher_json: prev_alloc.raw_voucher_json.clone(),
            };
            let legs = ledger.reconstruct_leg_positions_at_settle(
                &acct,
                &fs.symbol,
                fs.settle_ts_ms,
                rule,
                oms.positions(),
                oms.orders(),
            );
            let mut fs_eval = fs.clone();
            if fs_eval.pair_id.is_some()
                && !legs
                    .iter()
                    .any(|l| fs_eval.pair_id.as_deref() == Some(l.pair_id.as_str()))
            {
                fs_eval.pair_id = None;
            }
            let (mut new_alloc, _le, new_subs) = Ledger::compute_funding_allocation(
                &fs_eval,
                Some(&voucher),
                rule,
                &legs,
                now_ms,
            )?;
            total_unattr_after += new_alloc.unattributed_amount_usd;

            if let Some(rev) = Ledger::compute_funding_reallocation_diff(
                &prev_alloc,
                &mut new_alloc,
                "offline_repair_reallocation",
                now_ms,
            ) {
                to_commit.push((new_alloc, rev, new_subs));
            }
        }

        let pending_tasks: Vec<(AccountKey, String)> = oms
            .storage()
            .pending_funding_reallocations()?
            .into_iter()
            .map(|t| (t.account_key(), t.symbol))
            .collect();
        oms.commit_funding_reallocations_atomic(&to_commit, &pending_tasks, now_ms)?;
        let mut revisions = Vec::with_capacity(to_commit.len());
        for (alloc, rev, subs) in to_commit {
            revisions.push(rev.clone());
            ledger.publish_funding_reallocation(alloc, subs, rev);
        }

        Ok(FundingRepairReport {
            total_settlements_checked: all_settlements.len(),
            settlements_revised: revisions.len(),
            total_raw_funding_usd: total_raw,
            total_unattributed_before_usd: total_unattr_before,
            total_unattributed_after_usd: total_unattr_after,
            revisions,
        })
    }

    fn derive_fill_attribution_for_order(&self, cid: &str) -> Option<FillAttribution> {
        let ord = self.oms.order(cid)?;
        let pos = self.oms.position(&ord.pair_id);
        let strategy_instance_id = if !ord.strategy_instance_id.trim().is_empty() {
            ord.strategy_instance_id.clone()
        } else {
            pos.map(|p| p.strategy_instance_id.clone())
                .unwrap_or_default()
        };
        let pair_id = pos
            .map(|p| p.economic_id.clone())
            .unwrap_or_else(|| ord.pair_id.clone());
        let leg_id = if !ord.leg_id.trim().is_empty() {
            ord.leg_id.clone()
        } else {
            pos.map(|p| p.leg_id_for_venue(ord.venue))
                .unwrap_or_else(|| format!("{pair_id}:{}", ord.venue.as_str()))
        };
        Some(FillAttribution {
            strategy_instance_id,
            pair_id,
            leg_id,
            currency: DEFAULT_CURRENCY.to_string(),
        })
    }

    /// Persist and configure an explicit trusted opening balance baseline for `(acct, currency)`.
    pub fn set_account_balance_baseline(
        &mut self,
        mut baseline: AccountBalanceBaseline,
    ) -> Result<(), CoreError> {
        baseline.currency = normalize_currency(&baseline.currency);
        let mut batch = AtomicWriteBatch::default();
        batch.account_balance_baselines.push(&baseline);
        self.oms.storage_mut().commit_batch(&batch)?;
        self.account_balance_baselines.insert(
            (baseline.account.clone(), baseline.currency.clone()),
            baseline,
        );
        Ok(())
    }

    /// Configure and persist an expected opening balance for `(acct, currency)` to enable
    /// balance reconciliation across restarts (`cutoff_ts_ms = 0` so all ledger events count).
    pub fn set_account_initial_balance(&mut self, acct: AccountKey, currency: &str, amount: Usd) {
        let cur = normalize_currency(currency);
        let (basis, scope) = self
            .ems
            .resolve_gateway_for_account(&acct)
            .map(|gw| (gw.balance_basis(), gw.balance_reconcile_scope()))
            .unwrap_or((
                BalanceBasis::EquityWithUnrealized,
                BalanceReconcileScope::TotalEquityOnly,
            ));
        let bl = AccountBalanceBaseline {
            account: acct.clone(),
            currency: cur.clone(),
            baseline_balance: amount,
            basis,
            scope,
            baseline_ts_ms: self.clock_ms,
            cutoff_ts_ms: 0,
            baseline_unrealized_pnl: Usd::ZERO,
            source: "manual_initial_balance".to_string(),
        };
        let _ = self.set_account_balance_baseline(bl);
    }

    /// Capture and persist initial opening balance baselines for `acct` from its registered
    /// gateway ONLY if no baseline has been persisted yet for `acct`.
    /// Never overwrites an existing persisted baseline across restarts!
    pub fn bootstrap_account_balance_baselines_from_gateway(
        &mut self,
        acct: &AccountKey,
        now_ms: i64,
    ) -> Result<bool, CoreError> {
        if self
            .account_balance_baselines
            .keys()
            .any(|(a, _)| a == acct)
        {
            return Ok(false);
        }
        let Some(gw) = self.ems.resolve_gateway_for_account(acct).cloned() else {
            return Err(CoreError::NotFound(format!(
                "no gateway registered for account {acct}"
            )));
        };
        self.clock_ms = self.clock_ms.max(now_ms);
        let req_ts = self.current_local_ms(self.clock_ms);
        gw.advance_sim_clock(req_ts);
        let snap = gw.query_account_snapshot()?;
        let eq = snap.equity_usd.ok_or_else(|| {
            CoreError::InvariantViolation(format!(
                "cannot bootstrap balance baseline for {acct}: snapshot missing equity_usd"
            ))
        })?;
        let basis = gw.balance_basis();
        let scope = gw.balance_reconcile_scope();
        let gw_balances = gw.query_account_balances()?;
        let mut to_persist: Vec<(String, Usd)> = Vec::new();
        match scope {
            BalanceReconcileScope::PerCurrencyBalances => {
                if gw_balances.is_empty() {
                    return Err(CoreError::InvariantViolation(format!(
                        "cannot bootstrap PerCurrencyBalances baseline for {acct}: gateway returned empty balance list"
                    )));
                }
                for (cur, bal) in gw_balances {
                    to_persist.push((normalize_currency(&cur), bal));
                }
            }
            BalanceReconcileScope::TotalEquityOnly => {
                if gw_balances.is_empty() {
                    to_persist.push((DEFAULT_CURRENCY.to_string(), eq));
                } else {
                    for (cur, bal) in gw_balances {
                        to_persist.push((normalize_currency(&cur), bal));
                    }
                }
            }
        }
        let cutoff_ts_ms = snap.ts_ms.max(self.clock_ms);
        let marks = self.collect_mark_prices_at(cutoff_ts_ms);
        let sub_legs = self.ledger.strategy_leg_subledgers(
            self.oms.positions(),
            self.oms.orders(),
            cutoff_ts_ms,
            &marks,
        );
        let mut unreal_by_cur: FxHashMap<String, Usd> = FxHashMap::default();
        if basis == BalanceBasis::EquityWithUnrealized {
            for leg in &sub_legs {
                if leg.account != *acct || leg.open_qty.is_zero() {
                    continue;
                }
                if let Some(u) = leg.unrealized_pnl {
                    *unreal_by_cur.entry(leg.currency.clone()).or_insert(Usd::ZERO) += u;
                }
            }
        }
        let baselines: Vec<AccountBalanceBaseline> = to_persist
            .into_iter()
            .map(|(cur, bal)| AccountBalanceBaseline {
                account: acct.clone(),
                currency: cur.clone(),
                baseline_balance: bal,
                basis,
                scope,
                baseline_ts_ms: snap.ts_ms.max(self.clock_ms),
                cutoff_ts_ms,
                baseline_unrealized_pnl: unreal_by_cur.get(&cur).copied().unwrap_or(Usd::ZERO),
                source: "gateway_bootstrap".to_string(),
            })
            .collect();
        let mut batch = AtomicWriteBatch::default();
        for bl in &baselines {
            batch.account_balance_baselines.push(bl);
        }
        self.oms.storage_mut().commit_batch(&batch)?;
        for bl in baselines {
            self.account_balance_baselines
                .insert((bl.account.clone(), bl.currency.clone()), bl);
        }
        Ok(true)
    }

    pub fn account_balance_baseline(
        &self,
        acct: &AccountKey,
        currency: &str,
    ) -> Option<&AccountBalanceBaseline> {
        self.account_balance_baselines
            .get(&(acct.clone(), normalize_currency(currency)))
    }

    pub fn set_balance_reconcile_tolerance(&mut self, tolerance: Usd) {
        self.balance_reconcile_tolerance = tolerance;
    }

    pub fn account_reconcile_report(&self, acct: &AccountKey) -> Option<&AccountReconcileReport> {
        self.account_reconcile_reports.get(acct)
    }

    /// Return multi-currency settled account general ledger + separate predicted funding estimates.
    pub fn account_general_ledger_view(
        &self,
        acct: &AccountKey,
        valuation_ts_ms: i64,
        default_currency: &str,
    ) -> AccountGeneralLedgerView {
        self.ledger.account_general_ledger_view(
            acct,
            self.oms.positions(),
            &self.market,
            valuation_ts_ms,
            default_currency,
        )
    }

    fn collect_mark_prices_at(&self, valuation_ts_ms: i64) -> FxHashMap<(Venue, String), Price> {
        let mut marks = FxHashMap::default();
        for p in self.oms.positions().values() {
            for v in [p.long_venue, p.short_venue] {
                if let Some(px) = self.market.valuation_price(v, &p.symbol, valuation_ts_ms) {
                    marks.insert((v, p.symbol.clone()), px);
                }
            }
        }
        for f in self.ledger.fills() {
            let key = (f.venue, f.symbol.clone());
            marks.entry(key).or_insert_with(|| {
                self.market
                    .valuation_price(f.venue, &f.symbol, valuation_ts_ms)
                    .unwrap_or(Price::ZERO)
            });
        }
        marks.retain(|_, px| px.is_positive());
        marks
    }

    pub fn strategy_leg_subledgers(&self, valuation_ts_ms: i64) -> Vec<StrategyLegSubLedger> {
        let marks = self.collect_mark_prices_at(valuation_ts_ms);
        self.ledger.strategy_leg_subledgers(
            self.oms.positions(),
            self.oms.orders(),
            valuation_ts_ms,
            &marks,
        )
    }

    pub fn strategy_pair_subledger(
        &self,
        strategy_instance_id: &str,
        pair_id: &str,
        valuation_ts_ms: i64,
    ) -> Option<StrategyPairSubLedger> {
        let marks = self.collect_mark_prices_at(valuation_ts_ms);
        self.ledger.strategy_pair_subledger(
            strategy_instance_id,
            pair_id,
            self.oms.positions(),
            self.oms.orders(),
            valuation_ts_ms,
            &marks,
        )
    }

    pub fn strategy_instance_subledger(
        &self,
        strategy_instance_id: &str,
        valuation_ts_ms: i64,
    ) -> StrategyInstanceSubLedger {
        let marks = self.collect_mark_prices_at(valuation_ts_ms);
        self.ledger.strategy_instance_subledger(
            strategy_instance_id,
            self.oms.positions(),
            self.oms.orders(),
            valuation_ts_ms,
            &marks,
        )
    }

    /// Ingest a single funding settlement with an optional raw exchange voucher, allocating
    /// deterministically across all active strategy legs at `fs.settle_ts_ms` and committing
    /// raw event, allocation, general-ledger entry, sub-ledger entries, and positions atomically.
    pub fn ingest_funding_settlement_with_voucher(
        &mut self,
        mut fs: FundingSettlement,
        voucher: Option<FundingVoucher>,
        now_ms: i64,
    ) -> Result<bool, CoreError> {
        self.flush_execution_fills()?;
        self.clock_ms = self.clock_ms.max(now_ms);
        let now_ms = self.clock_ms;
        let was_legacy_default = (fs.environment.trim().is_empty()
            || fs.environment == DEFAULT_ACCOUNT_ENV)
            && (fs.account_id.trim().is_empty() || fs.account_id == DEFAULT_ACCOUNT_ID);
        if !(was_legacy_default
            && self.ledger.has_funding_settlement_for_account(
                &AccountKey::legacy_default(fs.venue),
                &fs.settlement_id,
            ))
        {
            self.normalize_incoming_account(&mut fs.environment, fs.venue, &mut fs.account_id);
        }
        fs.normalize_ids();
        if !Ledger::is_valid_funding_settlement(&fs) {
            let detail = format!(
                "venue={} id='{}' sym='{}' amount={} settle_ts={}",
                fs.venue, fs.settlement_id, fs.symbol, fs.amount_usd, fs.settle_ts_ms
            );
            let _ = self.oms.storage_mut().record_risk_event(
                "INVALID_FUNDING_SETTLEMENT_REJECTED",
                &detail,
                now_ms,
            );
            return Err(CoreError::InvariantViolation(format!(
                "invalid funding settlement: {detail}"
            )));
        }
        let fs_acct = fs.account_key();
        if self
            .ledger
            .has_funding_settlement_for_account(&fs_acct, &fs.settlement_id)
        {
            return Ok(false);
        }
        let rule = self.ledger.venue_funding_rule(fs.venue);
        // Resolve strategy-level `fs.pair_id` to exact active economic generation when explicitly tagged.
        if fs.pair_id.is_some() {
            let resolved_owner =
                SingleWriterOms::funding_owner(self.oms.positions().values(), &fs);
            if let Some(econ_id) = resolved_owner {
                fs.pair_id = Some(econ_id);
            } else {
                // Explicit pair tag did not match any eligible generation with confirmed leg exposure
                // at `settle_ts_ms`: leave unattributed (fail-closed) and clear persisted `pair_id`.
                let empty_legs: Vec<crate::ledger::LegPositionAtSettle> = Vec::new();
                fs.pair_id = None;
                let (alloc, ledger_entry, sub_entries) = Ledger::compute_funding_allocation(
                    &fs,
                    voucher.as_ref(),
                    rule,
                    &empty_legs,
                    now_ms,
                )?;
                let item = [(fs.clone(), alloc.clone(), ledger_entry.clone(), sub_entries.clone())];
                let committed = self
                    .oms
                    .commit_funding_page_allocated_atomic(&item, None, None, now_ms)?;
                if committed > 0 {
                    self.ledger
                        .publish_committed_funding_allocation(&fs, alloc, ledger_entry, sub_entries);
                    return Ok(true);
                }
                return Ok(false);
            }
        }
        let legs = self.ledger.reconstruct_leg_positions_at_settle(
            &fs_acct,
            &fs.symbol,
            fs.settle_ts_ms,
            rule,
            self.oms.positions(),
            self.oms.orders(),
        );
        let (alloc, ledger_entry, sub_entries) = Ledger::compute_funding_allocation(
            &fs,
            voucher.as_ref(),
            rule,
            &legs,
            now_ms,
        )?;
        if alloc.allocations.len() == 1 && alloc.unattributed_amount_usd.is_zero() {
            fs.pair_id = Some(alloc.allocations[0].pair_id.clone());
        } else {
            fs.pair_id = None;
        }
        let item = [(fs.clone(), alloc.clone(), ledger_entry.clone(), sub_entries.clone())];
        let committed = self
            .oms
            .commit_funding_page_allocated_atomic(&item, None, None, now_ms)?;
        if committed > 0 {
            self.ledger
                .publish_committed_funding_allocation(&fs, alloc, ledger_entry, sub_entries);
            Ok(true)
        } else {
            Ok(false)
        }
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
                let acct = f.account_key();
                let owned = if !acct.is_legacy_default() {
                    self.oms.trade_owner_for_account(&acct, &f.fill_id).is_some()
                } else {
                    self.oms.trade_owner(f.venue, &f.fill_id).is_some()
                };
                !f.fill_id.starts_with("exec:")
                    && f.pair_id.is_none()
                    && !owned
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
            let fill_acct = fill.account_key();
            let acct_scope = if fill_acct.is_legacy_default() {
                None
            } else {
                Some(&fill_acct)
            };
            match self.oms.resolve_order_identity_scoped(
                fill.venue,
                acct_scope,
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
        let fill_acct = fill.account_key();
        let is_explicit_acct = !fill_acct.is_legacy_default();
        // R01: When the account is known, NEVER fall back to venue-wide `trade_owner` lookup!
        let known = if is_explicit_acct {
            self.oms.trade_owner_for_account(&fill_acct, &fill.fill_id)
        } else {
            self.oms
                .trade_owner_for_account(&fill_acct, &fill.fill_id)
                .or_else(|| self.oms.trade_owner(fill.venue, &fill.fill_id))
        };
        let explicit_acct_opt = if is_explicit_acct {
            Some(&fill_acct)
        } else {
            None
        };
        let resolved = match self.oms.resolve_order_identity_scoped(
            fill.venue,
            explicit_acct_opt,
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
            if self.ledger.is_pending_for_account(&fill_acct, &fill.fill_id)
                || (self
                    .ledger
                    .get_fill_for_account(&fill_acct, &fill.fill_id)
                    .is_none()
                    && self.oms.orders().values().any(|o| {
                        !(o.status == OrderStatus::Rejected && o.cum_filled_qty.is_zero())
                            && o.venue == fill.venue
                            && explicit_acct_opt.is_none_or(|a| {
                                o.account_key() == *a
                                    || (o.account_key().is_legacy_default()
                                        && fill.client_order_id.is_none()
                                        && fill.exchange_order_id.is_none())
                            })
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
                if let Some(prev) = self.ledger.get_fill_for_account(&fill_acct, &fill.fill_id) {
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
                return Ok(true);
            }
            return Ok(false);
        };
        let o = self.oms.order(&cid).unwrap();
        let ord_acct = o.account_key();
        // R01: Final write verification before binding trade to order!
        if is_explicit_acct && ord_acct != fill_acct {
            return Err(CoreError::InvariantViolation(format!(
                "cross_account_trade_binding_forbidden:fill_acct={fill_acct}:order_acct={ord_acct}:cid={cid}:fill_id={}",
                fill.fill_id
            )));
        }
        let raw = if is_explicit_acct {
            self.ledger.get_fill_for_account(&fill_acct, &fill.fill_id)
        } else {
            self.ledger
                .get_fill_for_account(&fill_acct, &fill.fill_id)
                .or_else(|| self.ledger.get_fill_for_account(&ord_acct, &fill.fill_id))
        };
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
            self.ledger.discard_raw_or_pending(&fill_acct, &fill.fill_id);
            if ord_acct != fill_acct {
                self.ledger.discard_raw_or_pending(&ord_acct, &fill.fill_id);
            }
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
        let def_acct = self.ems.default_account_for_venue(venue);
        let Some(pending_fill) = self
            .ledger
            .take_pending_for_account(&def_acct, fill_id)
            .or_else(|| self.ledger.take_pending(venue, fill_id))
        else {
            return Ok(false);
        };
        let pending_acct = pending_fill.account_key();
        let keep_ref = if book_into_ledger {
            Some(&pending_fill)
        } else {
            None
        };
        if let Err(e) =
            self.oms
                .release_pending_trade_for_account(&pending_acct, fill_id, keep_ref, now_ms)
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

    /// Active persisted operator control flags (`pause_open`, `reduce_only`).
    #[inline]
    pub fn operator_control_state(&self) -> &OperatorControlState {
        &self.operator_control_state
    }

    /// Look up a persisted operator control receipt by `request_id`.
    #[inline]
    pub fn operator_control_receipt(&self, request_id: &str) -> Option<&OperatorControlReceipt> {
        self.operator_control_receipts.get(request_id)
    }

    /// Return all persisted operator control receipts ordered by `accepted_ms` ascending.
    pub fn list_operator_control_receipts(&self) -> Vec<OperatorControlReceipt> {
        let mut list: Vec<OperatorControlReceipt> =
            self.operator_control_receipts.values().cloned().collect();
        list.sort_by(|a, b| {
            a.accepted_ms
                .cmp(&b.accepted_ms)
                .then_with(|| a.request_id.cmp(&b.request_id))
        });
        list
    }

    /// Validate, persist, and execute a controlled operator action (`pause_open`, `reduce_only`,
    /// `exit_pair`).
    pub fn submit_operator_control(
        &mut self,
        req: OperatorControlRequest,
        now_ms: i64,
    ) -> Result<OperatorControlReceipt, CoreError> {
        self.clock_ms = self.clock_ms.max(now_ms);
        let now_ms = self.clock_ms;

        let req_id = req.request_id.trim().to_string();
        if req_id.is_empty() {
            return Err(CoreError::InvariantViolation(
                "operator control request_id must be non-empty".into(),
            ));
        }
        // 1. Strict idempotency: duplicate clicks / retries NEVER re-execute!
        if let Some(existing) = self.operator_control_receipts.get(&req_id) {
            let mut dup = existing.clone();
            dup.duplicate_of_existing = true;
            return Ok(dup);
        }

        let operator = req.operator.trim().to_string();
        let reason = req.reason.trim().to_string();
        if operator.is_empty() || reason.is_empty() {
            let failed = OperatorControlReceipt {
                request_id: req_id.clone(),
                operator,
                action: req.action.clone(),
                status: OperatorControlStatus::Failed,
                reason,
                detail: "invalid_request: operator and reason must be non-empty".into(),
                duplicate_of_existing: false,
                accepted_ms: now_ms,
                updated_ms: now_ms,
            };
            self.persist_operator_control_update(&failed, false, now_ms)?;
            return Ok(failed);
        }

        // 2. Resolve target strategy & accounts for authorization check
        let env_slug = self.execution_env.account_env_slug();
        let (target_strat, target_accts): (Option<String>, Vec<AccountKey>) = match &req.action {
            OperatorControlAction::PauseOpen {
                strategy_instance_id,
                account,
            }
            | OperatorControlAction::ResumeOpen {
                strategy_instance_id,
                account,
            }
            | OperatorControlAction::SetReduceOnly {
                strategy_instance_id,
                account,
            }
            | OperatorControlAction::ClearReduceOnly {
                strategy_instance_id,
                account,
            } => (
                strategy_instance_id.clone(),
                account.iter().cloned().collect(),
            ),
            OperatorControlAction::ExitPair { pair_id, .. } => {
                if let Some(pos) = self.oms.position(pair_id) {
                    let mut accts = Vec::new();
                    if let Some(la) = pos.account_for_venue(pos.long_venue) {
                        accts.push(la);
                    }
                    if let Some(sa) = pos.account_for_venue(pos.short_venue) {
                        if !accts.contains(&sa) {
                            accts.push(sa);
                        }
                    }
                    let strat = if pos.strategy_instance_id.trim().is_empty() {
                        None
                    } else {
                        Some(pos.strategy_instance_id.clone())
                    };
                    (strat, accts)
                } else {
                    (None, Vec::new())
                }
            }
        };

        if let Err(auth_err) = self.operator_control_policy.check_request(
            &req,
            env_slug,
            target_strat.as_deref(),
            &target_accts,
        ) {
            let failed = OperatorControlReceipt {
                request_id: req_id.clone(),
                operator,
                action: req.action.clone(),
                status: OperatorControlStatus::Failed,
                reason,
                detail: format!("unauthorized_operator_control:{auth_err}"),
                duplicate_of_existing: false,
                accepted_ms: now_ms,
                updated_ms: now_ms,
            };
            self.persist_operator_control_update(&failed, false, now_ms)?;
            return Ok(failed);
        }

        // 3. Persist initial `Accepted` receipt BEFORE side effects
        let mut receipt = OperatorControlReceipt {
            request_id: req_id.clone(),
            operator: operator.clone(),
            action: req.action.clone(),
            status: OperatorControlStatus::Accepted,
            reason: reason.clone(),
            detail: "accepted_by_core".into(),
            duplicate_of_existing: false,
            accepted_ms: now_ms,
            updated_ms: now_ms,
        };
        self.persist_operator_control_update(&receipt, false, now_ms)?;

        // 4. Execute controlled action
        match &req.action {
            OperatorControlAction::PauseOpen {
                strategy_instance_id,
                account,
            } => {
                match (strategy_instance_id, account) {
                    (None, None) => self.operator_control_state.open_paused_global = true,
                    (Some(sid), None) => {
                        if !self
                            .operator_control_state
                            .paused_strategies
                            .iter()
                            .any(|s| s == sid)
                        {
                            self.operator_control_state
                                .paused_strategies
                                .push(sid.clone());
                        }
                    }
                    (None, Some(acct)) => {
                        if !self
                            .operator_control_state
                            .paused_accounts
                            .iter()
                            .any(|a| a == acct)
                        {
                            self.operator_control_state
                                .paused_accounts
                                .push(acct.clone());
                        }
                    }
                    (Some(sid), Some(acct)) => {
                        if !self
                            .operator_control_state
                            .paused_strategy_accounts
                            .iter()
                            .any(|(s, a)| s == sid && a == acct)
                        {
                            self.operator_control_state
                                .paused_strategy_accounts
                                .push((sid.clone(), acct.clone()));
                        }
                    }
                }
                self.operator_control_state.updated_ms = now_ms;
                receipt.status = OperatorControlStatus::Succeeded;
                receipt.detail = "open_paused".into();
                receipt.updated_ms = now_ms;
                self.persist_operator_control_update(&receipt, true, now_ms)?;
            }
            OperatorControlAction::ResumeOpen {
                strategy_instance_id,
                account,
            } => {
                match (strategy_instance_id, account) {
                    (None, None) => {
                        self.operator_control_state.open_paused_global = false;
                        self.operator_control_state.paused_strategies.clear();
                        self.operator_control_state.paused_accounts.clear();
                        self.operator_control_state.paused_strategy_accounts.clear();
                    }
                    (Some(sid), None) => {
                        self.operator_control_state
                            .paused_strategies
                            .retain(|s| s != sid);
                        self.operator_control_state
                            .paused_strategy_accounts
                            .retain(|(s, _)| s != sid);
                    }
                    (None, Some(acct)) => {
                        self.operator_control_state
                            .paused_accounts
                            .retain(|a| a != acct);
                        self.operator_control_state
                            .paused_strategy_accounts
                            .retain(|(_, a)| a != acct);
                    }
                    (Some(sid), Some(acct)) => {
                        self.operator_control_state
                            .paused_strategy_accounts
                            .retain(|(s, a)| !(s == sid && a == acct));
                    }
                }
                self.operator_control_state.updated_ms = now_ms;
                receipt.status = OperatorControlStatus::Succeeded;
                receipt.detail = "open_resumed".into();
                receipt.updated_ms = now_ms;
                self.persist_operator_control_update(&receipt, true, now_ms)?;
            }
            OperatorControlAction::SetReduceOnly {
                strategy_instance_id,
                account,
            } => {
                match (strategy_instance_id, account) {
                    (None, None) => self.operator_control_state.reduce_only_global = true,
                    (Some(sid), None) => {
                        if !self
                            .operator_control_state
                            .reduce_only_strategies
                            .iter()
                            .any(|s| s == sid)
                        {
                            self.operator_control_state
                                .reduce_only_strategies
                                .push(sid.clone());
                        }
                    }
                    (None, Some(acct)) => {
                        if !self
                            .operator_control_state
                            .reduce_only_accounts
                            .iter()
                            .any(|a| a == acct)
                        {
                            self.operator_control_state
                                .reduce_only_accounts
                                .push(acct.clone());
                        }
                    }
                    (Some(sid), Some(acct)) => {
                        if !self
                            .operator_control_state
                            .reduce_only_strategy_accounts
                            .iter()
                            .any(|(s, a)| s == sid && a == acct)
                        {
                            self.operator_control_state
                                .reduce_only_strategy_accounts
                                .push((sid.clone(), acct.clone()));
                        }
                    }
                }
                self.operator_control_state.updated_ms = now_ms;
                // R05: Cancel ONLY resting risk-increasing orders strictly matching scope!
                match self.ems.cancel_risk_orders_scoped(
                    &mut self.oms,
                    &self.market,
                    strategy_instance_id.as_deref(),
                    account.as_ref(),
                    &format!("operator_reduce_only:{req_id}:{reason}"),
                    self.risk.is_halted(),
                    now_ms,
                ) {
                    Ok(cancelled) => {
                        let _ = self.flush_execution_fills();
                        receipt.status = OperatorControlStatus::Succeeded;
                        receipt.detail = format!(
                            "reduce_only_enabled_and_risk_orders_cancelled:count={cancelled}"
                        );
                    }
                    Err(e) => {
                        receipt.status = OperatorControlStatus::Unknown;
                        receipt.detail = format!("reduce_only_enabled_cancel_uncertain:{e}");
                    }
                }
                receipt.updated_ms = now_ms;
                self.persist_operator_control_update(&receipt, true, now_ms)?;
            }
            OperatorControlAction::ClearReduceOnly {
                strategy_instance_id,
                account,
            } => {
                match (strategy_instance_id, account) {
                    (None, None) => {
                        self.operator_control_state.reduce_only_global = false;
                        self.operator_control_state.reduce_only_strategies.clear();
                        self.operator_control_state.reduce_only_accounts.clear();
                        self.operator_control_state
                            .reduce_only_strategy_accounts
                            .clear();
                    }
                    (Some(sid), None) => {
                        self.operator_control_state
                            .reduce_only_strategies
                            .retain(|s| s != sid);
                        self.operator_control_state
                            .reduce_only_strategy_accounts
                            .retain(|(s, _)| s != sid);
                    }
                    (None, Some(acct)) => {
                        self.operator_control_state
                            .reduce_only_accounts
                            .retain(|a| a != acct);
                        self.operator_control_state
                            .reduce_only_strategy_accounts
                            .retain(|(_, a)| a != acct);
                    }
                    (Some(sid), Some(acct)) => {
                        self.operator_control_state
                            .reduce_only_strategy_accounts
                            .retain(|(s, a)| !(s == sid && a == acct));
                    }
                }
                self.operator_control_state.updated_ms = now_ms;
                receipt.status = OperatorControlStatus::Succeeded;
                receipt.detail = "reduce_only_cleared".into();
                receipt.updated_ms = now_ms;
                self.persist_operator_control_update(&receipt, true, now_ms)?;
            }
            OperatorControlAction::ExitPair {
                pair_id,
                urgent_ioc,
            } => {
                let Some(pos_before) = self.oms.position(pair_id).cloned() else {
                    receipt.status = OperatorControlStatus::Failed;
                    receipt.detail = format!("pair_not_found:{pair_id}");
                    receipt.updated_ms = now_ms;
                    self.persist_operator_control_update(&receipt, false, now_ms)?;
                    return Ok(receipt);
                };
                if pos_before.is_confirmed_flat() {
                    receipt.status = OperatorControlStatus::Succeeded;
                    receipt.detail = format!("pair_already_flat:{pair_id}");
                    receipt.updated_ms = now_ms;
                    self.persist_operator_control_update(&receipt, false, now_ms)?;
                    return Ok(receipt);
                }
                receipt.status = OperatorControlStatus::Executing;
                receipt.detail = format!("closing_pair:{pair_id}");
                receipt.updated_ms = now_ms;
                self.persist_operator_control_update(&receipt, false, now_ms)?;

                match self.ems.execute_close_pair(
                    &mut self.oms,
                    &self.market,
                    pair_id,
                    *urgent_ioc,
                    format!("operator_exit:{req_id}:{reason}"),
                    now_ms,
                ) {
                    Ok(()) => {
                        let _ = self.flush_execution_fills();
                        self.evaluate_exit_pair_receipt_status(&mut receipt, pair_id, now_ms);
                    }
                    Err(CoreError::Gateway(
                        GatewayError::TimeoutUnknown(m) | GatewayError::Transport(m),
                    )) => {
                        receipt.status = OperatorControlStatus::Unknown;
                        receipt.detail = format!("exit_pair_status_unknown:{m}");
                        receipt.updated_ms = now_ms;
                    }
                    Err(e) => {
                        receipt.status = OperatorControlStatus::Failed;
                        receipt.detail = format!("exit_pair_failed:{e}");
                        receipt.updated_ms = now_ms;
                    }
                }
                self.persist_operator_control_update(&receipt, false, now_ms)?;
            }
        }
        Ok(receipt)
    }

    fn evaluate_exit_pair_receipt_status(
        &self,
        receipt: &mut OperatorControlReceipt,
        pair_id: &str,
        now_ms: i64,
    ) {
        let Some(pos) = self.oms.position(pair_id) else {
            receipt.status = OperatorControlStatus::Succeeded;
            receipt.detail = format!("pair_closed:{pair_id}");
            receipt.updated_ms = now_ms;
            return;
        };
        if pos.is_confirmed_flat() {
            receipt.status = OperatorControlStatus::Succeeded;
            receipt.detail = format!("pair_confirmed_flat:{pair_id}");
            receipt.updated_ms = now_ms;
            return;
        }
        let has_unknown = self
            .oms
            .active_orders_for_pair(pair_id)
            .iter()
            .any(|o| matches!(o.status, OrderStatus::Unknown | OrderStatus::PendingSubmit));
        if has_unknown {
            receipt.status = OperatorControlStatus::Unknown;
            receipt.detail = format!("pair_exit_order_status_unknown:{pair_id}");
            receipt.updated_ms = now_ms;
        } else {
            receipt.status = OperatorControlStatus::Executing;
            receipt.detail = format!(
                "pair_exit_in_progress:long={}:short={}",
                pos.long_qty, pos.short_qty
            );
            receipt.updated_ms = now_ms;
        }
    }

    fn persist_operator_control_update(
        &mut self,
        receipt: &OperatorControlReceipt,
        include_state: bool,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        let detail = format!(
            "req={} op={} action={} status={} detail={}",
            receipt.request_id,
            receipt.operator,
            receipt.action.action_name(),
            receipt.status.as_str(),
            receipt.detail
        );
        let mut batch = AtomicWriteBatch::default();
        batch.operator_control_receipts.push(receipt);
        if include_state {
            batch.operator_control_state = Some(&self.operator_control_state);
        }
        batch
            .risk_events
            .push(("OPERATOR_CONTROL", &detail, now_ms));
        self.oms.storage_mut().commit_batch(&batch)?;
        self.operator_control_receipts
            .insert(receipt.request_id.clone(), receipt.clone());
        Ok(())
    }

    /// Refresh any `Executing` or `Unknown` `ExitPair` control receipts after fills/polling.
    pub fn refresh_operator_controls(&mut self, now_ms: i64) -> Result<(), CoreError> {
        let pending_ids: Vec<(String, String)> = self
            .operator_control_receipts
            .values()
            .filter(|r| {
                matches!(
                    r.status,
                    OperatorControlStatus::Executing | OperatorControlStatus::Unknown
                )
            })
            .filter_map(|r| match &r.action {
                OperatorControlAction::ExitPair { pair_id, .. } => {
                    Some((r.request_id.clone(), pair_id.clone()))
                }
                _ => None,
            })
            .collect();
        for (req_id, pair_id) in pending_ids {
            let mut rec = self.operator_control_receipts[&req_id].clone();
            let prev_status = rec.status;
            self.evaluate_exit_pair_receipt_status(&mut rec, &pair_id, now_ms);
            if rec.status != prev_status {
                self.persist_operator_control_update(&rec, false, now_ms)?;
            }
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

    fn normalize_incoming_account(&self, env: &mut String, venue: Venue, acct: &mut String) {
        let def = self.ems.default_account_for_venue(venue);
        if env.trim().is_empty() || env == DEFAULT_ACCOUNT_ENV {
            *env = def.environment;
        }
        if acct.trim().is_empty() || acct == DEFAULT_ACCOUNT_ID {
            *acct = def.account_id;
        }
    }

    /// Operator resolution for an external fill fee conflict in `Ledger`.
    pub fn resolve_ledger_fee_conflict(
        &mut self,
        venue: Venue,
        fill_id: &str,
        accepted_fee: FeeStatus,
        now_ms: i64,
    ) -> Result<bool, CoreError> {
        let acct = self.ems.default_account_for_venue(venue);
        self.resolve_ledger_fee_conflict_for_account(&acct, fill_id, accepted_fee, now_ms)
    }

    pub fn resolve_ledger_fee_conflict_for_account(
        &mut self,
        acct: &AccountKey,
        fill_id: &str,
        accepted_fee: FeeStatus,
        now_ms: i64,
    ) -> Result<bool, CoreError> {
        self.clock_ms = self.clock_ms.max(now_ms);
        let now_ms = self.clock_ms;
        if self.ledger.resolve_fee_conflict_for_account(
            self.oms.storage_mut(),
            acct,
            fill_id,
            accepted_fee,
            now_ms,
        )? {
            return Ok(true);
        }
        self.ledger
            .resolve_fee_conflict(self.oms.storage_mut(), acct.venue, fill_id, accepted_fee, now_ms)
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
        let acct = self.ems.default_account_for_venue(venue);
        self.resolve_quarantined_invalid_fill_for_account(&acct, fill_id, operator_reason, now_ms)
    }

    pub fn resolve_quarantined_invalid_fill_for_account(
        &mut self,
        acct: &AccountKey,
        fill_id: &str,
        operator_reason: &str,
        now_ms: i64,
    ) -> Result<bool, CoreError> {
        self.clock_ms = self.clock_ms.max(now_ms);
        let now_ms = self.clock_ms;
        let lock_key = format!("invalid_fill:{}:{}", acct.venue, fill_id.trim());
        let _ = self
            .oms
            .resolve_reconcile_lock(&lock_key, operator_reason, now_ms)?;
        self.oms
            .storage_mut()
            .resolve_quarantined_invalid_fill_for_account(acct, fill_id, operator_reason, now_ms)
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
            | CoreEvent::TradeFill(_)
            | CoreEvent::AccountCashflow(_) => {}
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
                let was_legacy_default = (fill.environment.trim().is_empty()
                    || fill.environment == DEFAULT_ACCOUNT_ENV)
                    && (fill.account_id.trim().is_empty() || fill.account_id == DEFAULT_ACCOUNT_ID);
                let existing_legacy = was_legacy_default
                    && (self
                        .ledger
                        .get_fill_for_account(
                            &AccountKey::legacy_default(fill.venue),
                            &fill.fill_id,
                        )
                        .is_some()
                        || self
                            .oms
                            .trade_owner_for_account(
                                &AccountKey::legacy_default(fill.venue),
                                &fill.fill_id,
                            )
                            .is_some());
                if !existing_legacy {
                    self.normalize_incoming_account(
                        &mut fill.environment,
                        fill.venue,
                        &mut fill.account_id,
                    );
                }
                fill.normalize_ids();
                let now = self.clock_ms;
                if self.observe_trade(&fill, now)? {
                    self.guarded_hedges(now)?;
                } else {
                    let unprovable = fill.pair_id.is_none()
                        && fill.client_order_id.is_none()
                        && fill.exchange_order_id.is_none();
                    let raw_json = if unprovable {
                        Some(serde_json::to_string(&fill).unwrap_or_default())
                    } else {
                        None
                    };
                    let fill_acct = fill.account_key();
                    let fid = fill.fill_id.clone();
                    self.ledger.ingest_fill(self.oms.storage_mut(), fill)?;
                    if let Some(raw_j) = raw_json {
                        let mut batch = crate::storage::AtomicWriteBatch::default();
                        batch.upsert_unattributed.push((
                            "trade_fill",
                            fill_acct,
                            fid.as_str(),
                            "unprovable_trade_fill_missing_order_ids",
                            raw_j.as_str(),
                            now,
                        ));
                        self.oms.storage_mut().commit_batch(&batch)?;
                    }
                }
                let _ = self.process_pending_funding_reallocations(now)?;
            }
            CoreEvent::FundingSettlement(fs) => {
                let now = self.clock_ms;
                let _ = self.ingest_funding_settlement_with_voucher(fs, None, now)?;
            }
            CoreEvent::AccountCashflow(mut cf) => {
                self.normalize_incoming_account(&mut cf.environment, cf.venue, &mut cf.account_id);
                let now = self.clock_ms;
                let _ = self
                    .ledger
                    .ingest_account_cashflow(self.oms.storage_mut(), cf, now)?;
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
        let _ = self.process_pending_funding_reallocations(now_ms)?;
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
        let registered_accounts: Vec<AccountKey> = {
            let mut list: Vec<AccountKey> = self.ems.account_gateways().keys().cloned().collect();
            list.sort();
            list
        };
        for acct in &registered_accounts {
            let venue = acct.venue;
            let vi = venue.idx();
            let acct_incomplete = self
                .incomplete_account_history
                .get(acct)
                .copied()
                .unwrap_or(self.incomplete_history[vi]);
            let last_bf = self.last_account_fills_backfill_ms.get(acct).copied();
            let venue_due = self.fills_backfill_interval_ms <= 0
                || acct_incomplete
                || self.ledger.account_pending(acct)
                || self.oms.has_incomplete_terminal_order_fees()
                || last_bf.is_none_or(|last| {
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
                self.last_account_fills_backfill_ms
                    .insert(acct.clone(), now_ms);
                if !self
                    .backfill_fills_page_for_account(acct, 256, now_ms)?
                    .is_some_and(|page| page.complete)
                {
                    history_ready = false;
                }
            }
            if self
                .incomplete_account_history
                .get(acct)
                .copied()
                .unwrap_or(false)
            {
                history_ready = false;
            }
        }

        // Per-account snapshot reconciliation.
        let mut any_snapshot_attempted = false;
        for acct in &registered_accounts {
            let venue = acct.venue;
            let vi = venue.idx();
            let is_rec = self
                .account_reconciled
                .get(acct)
                .copied()
                .unwrap_or(false);
            let last_rec = self.last_account_snapshot_reconcile_ms.get(acct).copied();
            let venue_needs_reconcile = self.snapshot_reconcile_interval_ms <= 0
                || (self.startup_reconcile_barrier && !is_rec)
                || self.venue_reconnect_barrier[vi]
                || self.oms.has_reconcile_lock_for_venue(venue)
                || last_rec.is_none_or(|last| {
                    now_ms.saturating_sub(last) >= self.snapshot_reconcile_interval_ms
                });
            if venue_needs_reconcile && now_ms >= self.venue_snapshot_backoff_until_ms[vi] {
                self.last_snapshot_reconcile_ms[vi] = Some(now_ms);
                self.last_account_snapshot_reconcile_ms
                    .insert(acct.clone(), now_ms);
                self.reconcile_account_snapshot(acct, now_ms)?;
                any_snapshot_attempted = true;
            }
        }
        if any_snapshot_attempted {
            self.refresh_startup_reconcile_barrier(now_ms);
        }

        // Per-account funding settlement backfill (idempotent by `(environment, venue, account_id, settlement_id)`).
        for acct in &registered_accounts {
            let venue = acct.venue;
            let vi = venue.idx();
            let has_resume = self
                .oms
                .storage()
                .funding_scan_progress_for_account(acct)?
                .is_some();
            let last_f = self.last_account_funding_backfill_ms.get(acct).copied();
            let funding_due = self.funding_backfill_interval_ms <= 0
                || has_resume
                || last_f.is_none_or(|last| {
                    now_ms.saturating_sub(last) >= self.funding_backfill_interval_ms
                });
            if funding_due && now_ms >= self.venue_funding_backoff_until_ms[vi] {
                self.last_funding_backfill_ms[vi] = Some(now_ms);
                self.last_account_funding_backfill_ms
                    .insert(acct.clone(), now_ms);
                let _ = self.backfill_funding_settlements_for_account(acct, 100, now_ms)?;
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
        self.refresh_operator_controls(now_ms)?;

        // 6. Invoke each registered strategy instance via read-only StrategyContext -> graduation
        //    gate -> Account Authorization -> shared-account Risk veto -> EMS, routing every
        //    rejection reason strictly back to the originating strategy instance!
        let mut dispatched: Vec<(String, bool, StrategyRequest)> = Vec::new();
        {
            let ctx = StrategyContext {
                now_ms,
                market: &self.market,
                oms: &self.oms,
                ledger: &self.ledger,
                risk: &self.risk,
            };
            for (inst_id, strat) in &mut self.strategies {
                self.request_buf.clear();
                strat.on_tick_requests(&ctx, &mut self.request_buf);
                let gate_ok = check_execution_env_gate(&strat.metadata(), self.execution_env).is_ok();
                for req in self.request_buf.drain(..) {
                    dispatched.push((inst_id.clone(), gate_ok, req));
                }
            }
        }

        fn intent_meta(intent: &StrategyIntent) -> (Option<String>, Option<String>, &'static str) {
            match intent {
                StrategyIntent::OpenPair {
                    pair_id, symbol, ..
                } => (Some(pair_id.clone()), Some(symbol.clone()), "open_pair"),
                StrategyIntent::ScaleIn {
                    pair_id, symbol, ..
                } => (Some(pair_id.clone()), Some(symbol.clone()), "scale_in"),
                StrategyIntent::ClosePair { pair_id, .. } => {
                    (Some(pair_id.clone()), None, "close_pair")
                }
                StrategyIntent::ReduceLeg {
                    pair_id, symbol, ..
                } => (Some(pair_id.clone()), Some(symbol.clone()), "reduce_leg"),
                StrategyIntent::CancelOrder { .. } => (None, None, "cancel_order"),
            }
        }

        for (origin_inst_id, strategy_gate_ok, req) in dispatched {
            let strat_id = if req.strategy_instance_id.trim().is_empty() {
                origin_inst_id.clone()
            } else {
                req.strategy_instance_id.clone()
            };
            let (rej_pair_id, rej_symbol, rej_kind) = intent_meta(&req.intent);
            if self.strategies.len() > 1 && strat_id != origin_inst_id {
                let reason = format!(
                    "strategy_instance_id_spoofed:origin={origin_inst_id}:claimed={strat_id}"
                );
                let _ = self.oms.storage_mut().record_risk_event(
                    "STRATEGY_INTENT_REJECTED",
                    &reason,
                    now_ms,
                );
                self.deliver_strategy_rejection(StrategyRejection {
                    strategy_instance_id: origin_inst_id,
                    pair_id: rej_pair_id,
                    symbol: rej_symbol,
                    client_order_id: None,
                    intent_kind: rej_kind.to_string(),
                    stage: StrategyRejectionStage::AccountUnauthorized,
                    reason,
                    ts_ms: now_ms,
                });
                continue;
            }
            let intent = req.intent;

            // Operator-managed inventory: block ordinary strategy decisions only.
            // Account stop-loss and mandatory risk actions run separately.
            if self.ems.live_execution
                && match &intent {
                    StrategyIntent::ScaleIn { .. } => false,
                    StrategyIntent::OpenPair { symbol, .. }
                    | StrategyIntent::ReduceLeg { symbol, .. } => {
                        self.ems.held_symbols.contains(symbol)
                    }
                    StrategyIntent::ClosePair { pair_id, .. } => self
                        .oms
                        .position(pair_id)
                        .is_some_and(|p| self.ems.held_symbols.contains(&p.symbol)),
                    StrategyIntent::CancelOrder { .. } => false,
                }
            {
                self.deliver_strategy_rejection(StrategyRejection {
                    strategy_instance_id: origin_inst_id,
                    pair_id: rej_pair_id,
                    symbol: rej_symbol,
                    client_order_id: None,
                    intent_kind: rej_kind.to_string(),
                    stage: StrategyRejectionStage::OperatorHeld,
                    reason: "operator_held_symbol".into(),
                    ts_ms: now_ms,
                });
                continue;
            }

            // Resolve per-leg accounts & verify strategy account authorization BEFORE risk/EMS!
            let mut resolved_open_legs: Option<(String, AccountKey, String, AccountKey)> = None;
            let mut risk_long_acct: Option<AccountKey> = None;
            let mut risk_short_acct: Option<AccountKey> = None;
            if let StrategyIntent::OpenPair {
                ref pair_id,
                long_venue,
                short_venue,
                ref symbol,
                ..
            } = intent
            {
                let (long_leg_id, long_acct, short_leg_id, short_acct) =
                    if let Some(ref bindings) = req.leg_bindings {
                        if let Err(err) = bindings.validate(long_venue, short_venue) {
                            let reason = format!("OpenPair pair_id={pair_id}: {err}");
                            let _ = self.oms.storage_mut().record_risk_event(
                                "STRATEGY_INTENT_REJECTED",
                                &reason,
                                now_ms,
                            );
                            self.deliver_strategy_rejection(StrategyRejection {
                                strategy_instance_id: origin_inst_id,
                                pair_id: rej_pair_id,
                                symbol: rej_symbol,
                                client_order_id: None,
                                intent_kind: rej_kind.to_string(),
                                stage: StrategyRejectionStage::LegBindingInvalid,
                                reason,
                                ts_ms: now_ms,
                            });
                            continue;
                        }
                        (
                            bindings.long_leg_id.clone(),
                            bindings.long_account.clone(),
                            bindings.short_leg_id.clone(),
                            bindings.short_account.clone(),
                        )
                    } else {
                        (
                            format!("{pair_id}:long:{}", long_venue.as_str()),
                            self.ems.default_account_for_venue(long_venue),
                            format!("{pair_id}:short:{}", short_venue.as_str()),
                            self.ems.default_account_for_venue(short_venue),
                        )
                    };

                let mut unauthorized_reason: Option<String> = None;
                for acct in [&long_acct, &short_acct] {
                    if !self.account_authorizations.is_authorized(&strat_id, acct) {
                        let reason = format!(
                            "strategy_instance_id={strat_id} pair_id={pair_id} unauthorized_account={acct}"
                        );
                        let _ = self.oms.storage_mut().record_risk_event(
                            "STRATEGY_ACCOUNT_UNAUTHORIZED",
                            &reason,
                            now_ms,
                        );
                        unauthorized_reason = Some(reason);
                        break;
                    }
                }
                if let Some(reason) = unauthorized_reason {
                    self.deliver_strategy_rejection(StrategyRejection {
                        strategy_instance_id: origin_inst_id,
                        pair_id: rej_pair_id,
                        symbol: rej_symbol,
                        client_order_id: None,
                        intent_kind: rej_kind.to_string(),
                        stage: StrategyRejectionStage::AccountUnauthorized,
                        reason,
                        ts_ms: now_ms,
                    });
                    continue;
                }
                if let Some(ctrl_reason) = self
                    .operator_control_state
                    .is_open_blocked(&strat_id, &[long_acct.clone(), short_acct.clone()])
                {
                    let _ = self.oms.storage_mut().record_risk_event(
                        "OPERATOR_CONTROL_OPEN_BLOCKED",
                        &format!("strat={strat_id} pair={pair_id} reason={ctrl_reason}"),
                        now_ms,
                    );
                    self.deliver_strategy_rejection(StrategyRejection {
                        strategy_instance_id: origin_inst_id,
                        pair_id: rej_pair_id,
                        symbol: rej_symbol,
                        client_order_id: None,
                        intent_kind: rej_kind.to_string(),
                        stage: StrategyRejectionStage::OperatorHeld,
                        reason: ctrl_reason,
                        ts_ms: now_ms,
                    });
                    continue;
                }

                let mut not_ready_reason: Option<String> = None;
                for acct in [&long_acct, &short_acct] {
                    if !self
                        .ems
                        .resolve_gateway_for_account(acct)
                        .is_some_and(|gw| gw.ready())
                    {
                        not_ready_reason = Some(format!("gateway_not_ready:{acct}"));
                        break;
                    }
                    if !self
                        .account_reconciled
                        .get(acct)
                        .copied()
                        .unwrap_or_else(|| self.is_venue_reconciled(acct.venue))
                    {
                        not_ready_reason = Some(format!("account_not_reconciled:{acct}"));
                        break;
                    }
                    if self.market.funding_fresh(acct.venue, symbol, now_ms).is_none() {
                        not_ready_reason = Some(format!("stale_or_missing_funding:{}:{symbol}", acct.venue));
                        break;
                    }
                }
                if let Some(reason) = not_ready_reason {
                    self.deliver_strategy_rejection(StrategyRejection {
                        strategy_instance_id: origin_inst_id,
                        pair_id: rej_pair_id,
                        symbol: rej_symbol,
                        client_order_id: None,
                        intent_kind: rej_kind.to_string(),
                        stage: StrategyRejectionStage::MarketOrGatewayNotReady,
                        reason,
                        ts_ms: now_ms,
                    });
                    continue;
                }
                risk_long_acct = Some(long_acct.clone());
                risk_short_acct = Some(short_acct.clone());
                resolved_open_legs = Some((long_leg_id, long_acct, short_leg_id, short_acct));
            }
            if let StrategyIntent::ScaleIn {
                ref pair_id, venue, ..
            } = intent
            {
                let target_acct = req.target_account.clone().or_else(|| {
                    self.oms
                        .position(pair_id)
                        .and_then(|p| p.account_for_venue(venue))
                });
                if let Some(ref acct) = target_acct {
                    if !self.account_authorizations.is_authorized(&strat_id, acct) {
                        let reason = format!(
                            "strategy_instance_id={strat_id} pair_id={pair_id} unauthorized_account={acct}"
                        );
                        let _ = self.oms.storage_mut().record_risk_event(
                            "STRATEGY_ACCOUNT_UNAUTHORIZED",
                            &reason,
                            now_ms,
                        );
                        self.deliver_strategy_rejection(StrategyRejection {
                            strategy_instance_id: origin_inst_id,
                            pair_id: rej_pair_id,
                            symbol: rej_symbol,
                            client_order_id: None,
                            intent_kind: rej_kind.to_string(),
                            stage: StrategyRejectionStage::AccountUnauthorized,
                            reason,
                            ts_ms: now_ms,
                        });
                        continue;
                    }
                }
                let pair_reconciled = self.oms.position(pair_id).is_some_and(|p| {
                    let la = p.long_account_key();
                    let sa = p.short_account_key();
                    self.account_reconciled
                        .get(&la)
                        .copied()
                        .unwrap_or_else(|| self.is_venue_reconciled(p.long_venue))
                        && self
                            .account_reconciled
                            .get(&sa)
                            .copied()
                            .unwrap_or_else(|| self.is_venue_reconciled(p.short_venue))
                });
                if !pair_reconciled {
                    self.deliver_strategy_rejection(StrategyRejection {
                        strategy_instance_id: origin_inst_id,
                        pair_id: rej_pair_id,
                        symbol: rej_symbol,
                        client_order_id: None,
                        intent_kind: rej_kind.to_string(),
                        stage: StrategyRejectionStage::ReconcileOrFeeBarrier,
                        reason: format!("pair_not_reconciled:{pair_id}"),
                        ts_ms: now_ms,
                    });
                    continue;
                }
                if let Some(p) = self.oms.position(pair_id) {
                    let la = p.long_account_key();
                    let sa = p.short_account_key();
                    let mut scale_accts = vec![la.clone(), sa.clone()];
                    if let Some(ref ta) = target_acct {
                        if !scale_accts.contains(ta) {
                            scale_accts.push(ta.clone());
                        }
                    }
                    if let Some(ctrl_reason) = self
                        .operator_control_state
                        .is_open_blocked(&strat_id, &scale_accts)
                    {
                        let _ = self.oms.storage_mut().record_risk_event(
                            "OPERATOR_CONTROL_OPEN_BLOCKED",
                            &format!("strat={strat_id} pair={pair_id} scale_in reason={ctrl_reason}"),
                            now_ms,
                        );
                        self.deliver_strategy_rejection(StrategyRejection {
                            strategy_instance_id: origin_inst_id,
                            pair_id: rej_pair_id,
                            symbol: rej_symbol,
                            client_order_id: None,
                            intent_kind: rej_kind.to_string(),
                            stage: StrategyRejectionStage::OperatorHeld,
                            reason: ctrl_reason,
                            ts_ms: now_ms,
                        });
                        continue;
                    }
                    risk_long_acct = Some(la);
                    risk_short_acct = Some(sa);
                }
            }
            if !intent.is_risk_reducing() && self.oms.has_incomplete_terminal_order_fees() {
                self.deliver_strategy_rejection(StrategyRejection {
                    strategy_instance_id: origin_inst_id,
                    pair_id: rej_pair_id,
                    symbol: rej_symbol,
                    client_order_id: None,
                    intent_kind: rej_kind.to_string(),
                    stage: StrategyRejectionStage::ReconcileOrFeeBarrier,
                    reason: "incomplete_terminal_order_fees".into(),
                    ts_ms: now_ms,
                });
                continue;
            }
            if !intent.is_risk_reducing()
                && (!strategy_gate_ok || !history_ready || self.startup_reconcile_barrier)
            {
                let (stage, reason) = if !strategy_gate_ok {
                    (
                        StrategyRejectionStage::EnvironmentGate,
                        "strategy_execution_env_gate_blocked".to_string(),
                    )
                } else if !history_ready {
                    (
                        StrategyRejectionStage::ReconcileOrFeeBarrier,
                        "history_incomplete".to_string(),
                    )
                } else {
                    (
                        StrategyRejectionStage::ReconcileOrFeeBarrier,
                        "startup_reconcile_barrier_active".to_string(),
                    )
                };
                self.deliver_strategy_rejection(StrategyRejection {
                    strategy_instance_id: origin_inst_id,
                    pair_id: rej_pair_id,
                    symbol: rej_symbol,
                    client_order_id: None,
                    intent_kind: rej_kind.to_string(),
                    stage,
                    reason,
                    ts_ms: now_ms,
                });
                continue;
            }
            if let StrategyIntent::OpenPair { ref symbol, .. }
            | StrategyIntent::ScaleIn { ref symbol, .. } = intent
            {
                if closing_symbols_this_tick.iter().any(|s| s == symbol) {
                    self.deliver_strategy_rejection(StrategyRejection {
                        strategy_instance_id: origin_inst_id,
                        pair_id: rej_pair_id,
                        symbol: rej_symbol,
                        client_order_id: None,
                        intent_kind: rej_kind.to_string(),
                        stage: StrategyRejectionStage::RiskVeto,
                        reason: format!("symbol_closing_this_tick:{symbol}"),
                        ts_ms: now_ms,
                    });
                    continue;
                }
            }
            match self.risk.check_intent_for_accounts(
                &intent,
                risk_long_acct.as_ref(),
                risk_short_acct.as_ref(),
                &self.oms,
                &self.market,
                now_ms,
            ) {
                RiskDecision::Veto(reason) => {
                    self.deliver_strategy_rejection(StrategyRejection {
                        strategy_instance_id: origin_inst_id,
                        pair_id: rej_pair_id,
                        symbol: rej_symbol,
                        client_order_id: None,
                        intent_kind: rej_kind.to_string(),
                        stage: StrategyRejectionStage::RiskVeto,
                        reason,
                        ts_ms: now_ms,
                    });
                    continue;
                }
                RiskDecision::Allow => match intent {
                    StrategyIntent::OpenPair { .. } => {
                        let (long_leg_id, long_acct, short_leg_id, short_acct) =
                            resolved_open_legs.unwrap();
                        if let Err(err) = self.ems.execute_open_pair_owned(
                            &mut self.oms,
                            &self.market,
                            intent,
                            strat_id,
                            self.run_id.clone(),
                            long_leg_id,
                            long_acct,
                            short_leg_id,
                            short_acct,
                            self.risk.is_halted(),
                            now_ms,
                        ) {
                            match err {
                                CoreError::NotFound(msg) | CoreError::InvariantViolation(msg) => {
                                    let _ = self.oms.storage_mut().record_risk_event(
                                        "STRATEGY_INTENT_REJECTED",
                                        &format!("OpenPair: {msg}"),
                                        now_ms,
                                    );
                                    self.deliver_strategy_rejection(StrategyRejection {
                                        strategy_instance_id: origin_inst_id,
                                        pair_id: rej_pair_id,
                                        symbol: rej_symbol,
                                        client_order_id: None,
                                        intent_kind: rej_kind.to_string(),
                                        stage: StrategyRejectionStage::ExecutionInvalid,
                                        reason: msg,
                                        ts_ms: now_ms,
                                    });
                                    continue;
                                }
                                other => return Err(other),
                            }
                        }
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
                        if let Err(err) = self.ems.execute_scale_in(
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
                        ) {
                            match err {
                                CoreError::NotFound(msg) | CoreError::InvariantViolation(msg) => {
                                    let _ = self.oms.storage_mut().record_risk_event(
                                        "STRATEGY_INTENT_REJECTED",
                                        &format!("ScaleIn: {msg}"),
                                        now_ms,
                                    );
                                    self.deliver_strategy_rejection(StrategyRejection {
                                        strategy_instance_id: origin_inst_id,
                                        pair_id: rej_pair_id,
                                        symbol: rej_symbol,
                                        client_order_id: None,
                                        intent_kind: rej_kind.to_string(),
                                        stage: StrategyRejectionStage::ExecutionInvalid,
                                        reason: msg,
                                        ts_ms: now_ms,
                                    });
                                    continue;
                                }
                                other => return Err(other),
                            }
                        }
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
                                self.deliver_strategy_rejection(StrategyRejection {
                                    strategy_instance_id: origin_inst_id,
                                    pair_id: rej_pair_id,
                                    symbol: rej_symbol,
                                    client_order_id: None,
                                    intent_kind: rej_kind.to_string(),
                                    stage: StrategyRejectionStage::ExecutionInvalid,
                                    reason: msg,
                                    ts_ms: now_ms,
                                });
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
                                self.deliver_strategy_rejection(StrategyRejection {
                                    strategy_instance_id: origin_inst_id,
                                    pair_id: rej_pair_id,
                                    symbol: rej_symbol,
                                    client_order_id: None,
                                    intent_kind: rej_kind.to_string(),
                                    stage: StrategyRejectionStage::ExecutionInvalid,
                                    reason: msg,
                                    ts_ms: now_ms,
                                });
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
                                self.deliver_strategy_rejection(StrategyRejection {
                                    strategy_instance_id: origin_inst_id,
                                    pair_id: rej_pair_id,
                                    symbol: rej_symbol,
                                    client_order_id: Some(client_order_id),
                                    intent_kind: rej_kind.to_string(),
                                    stage: StrategyRejectionStage::ExecutionInvalid,
                                    reason: msg,
                                    ts_ms: now_ms,
                                });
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
            self.flush_execution_fills()?;
        }
        self.flush_execution_fills()?;

        Ok(())
    }

    pub fn reconcile_account_snapshot(
        &mut self,
        acct: &AccountKey,
        now_ms: i64,
    ) -> Result<bool, CoreError> {
        let Some(gw) = self.ems.resolve_gateway_for_account(acct).cloned() else {
            return Ok(false);
        };
        let venue = acct.venue;
        let vi = venue.idx();
        let multi_account_for_venue = self
            .ems
            .account_gateways()
            .keys()
            .filter(|k| k.venue == venue)
            .count()
            > 1;
        let balance_basis = gw.balance_basis();
        let balance_scope = gw.balance_reconcile_scope();
        let req_ts = self.current_local_ms(now_ms);
        gw.advance_sim_clock(req_ts);
        match gw.query_account_snapshot_observed(req_ts) {
            Ok(obs) => {
                self.last_snapshot_timing[vi] = Some(obs.timing());
                self.clock_ms = self.clock_ms.max(obs.response_ts_ms);
                let check_now = self.clock_ms;
                self.venue_snapshot_failures[vi] = 0;
                self.venue_snapshot_backoff_until_ms[vi] = 0;

                if let Err(clock_err) = validate_snapshot_observation(venue, &obs, 5_000) {
                    self.venue_reconciled[vi] = false;
                    self.account_reconciled.insert(acct.clone(), false);
                    let rep = AccountReconcileReport {
                        account: acct.clone(),
                        checked_ms: check_now,
                        is_clean: false,
                        new_risk_restricted: true,
                        cancel_and_reduce_allowed: true,
                        balance_status: BalanceReconcileStatus::Incomplete {
                            reason: format!("snapshot_clock_error: {clock_err}"),
                        },
                        balance_basis,
                        balance_scope,
                        discrepancies: vec![AccountDiscrepancy::SnapshotUnavailable {
                            reason: clock_err.clone(),
                        }],
                    };
                    if multi_account_for_venue {
                        let lk = ReconcileLockKey::AccountSnapshotFailedScoped {
                            account: acct.clone(),
                        }
                        .as_storage_key();
                        self.oms
                            .apply_account_reconcile_report(&rep, &[(lk, clock_err)], check_now)?;
                    } else {
                        self.oms
                            .record_snapshot_failure(venue, &clock_err, check_now)?;
                        self.oms
                            .apply_account_reconcile_report(&rep, &[], check_now)?;
                    }
                    self.account_reconcile_reports.insert(acct.clone(), rep);
                    return Ok(false);
                }
                let snap = obs.snapshot;
                if gw.account_id().is_some()
                    && snap.account_id.as_deref() != gw.account_id().as_deref()
                {
                    let reason = format!(
                        "snapshot account_id mismatch: got={:?} expected={:?}",
                        snap.account_id,
                        gw.account_id()
                    );
                    self.venue_reconciled[vi] = false;
                    self.account_reconciled.insert(acct.clone(), false);
                    let rep = AccountReconcileReport {
                        account: acct.clone(),
                        checked_ms: check_now,
                        is_clean: false,
                        new_risk_restricted: true,
                        cancel_and_reduce_allowed: true,
                        balance_status: BalanceReconcileStatus::Incomplete {
                            reason: reason.clone(),
                        },
                        balance_basis,
                        balance_scope,
                        discrepancies: vec![AccountDiscrepancy::SnapshotUnavailable {
                            reason: reason.clone(),
                        }],
                    };
                    if multi_account_for_venue {
                        let lk = ReconcileLockKey::AccountSnapshotFailedScoped {
                            account: acct.clone(),
                        }
                        .as_storage_key();
                        self.oms
                            .apply_account_reconcile_report(&rep, &[(lk, reason)], check_now)?;
                    } else {
                        self.oms
                            .record_snapshot_failure(venue, &reason, check_now)?;
                        self.oms
                            .apply_account_reconcile_report(&rep, &[], check_now)?;
                    }
                    self.account_reconcile_reports.insert(acct.clone(), rep);
                    return Ok(false);
                }
                let (Some(eq), Some(free)) = (snap.equity_usd, snap.available_margin_usd) else {
                    let reason = "snapshot missing equity_usd or available_margin_usd".to_string();
                    self.venue_reconciled[vi] = false;
                    self.account_reconciled.insert(acct.clone(), false);
                    let rep = AccountReconcileReport {
                        account: acct.clone(),
                        checked_ms: check_now,
                        is_clean: false,
                        new_risk_restricted: true,
                        cancel_and_reduce_allowed: true,
                        balance_status: BalanceReconcileStatus::Incomplete {
                            reason: reason.clone(),
                        },
                        balance_basis,
                        balance_scope,
                        discrepancies: vec![AccountDiscrepancy::SnapshotUnavailable {
                            reason: reason.clone(),
                        }],
                    };
                    if multi_account_for_venue {
                        let lk = ReconcileLockKey::AccountSnapshotFailedScoped {
                            account: acct.clone(),
                        }
                        .as_storage_key();
                        self.oms
                            .apply_account_reconcile_report(&rep, &[(lk, reason)], check_now)?;
                    } else {
                        self.oms
                            .record_snapshot_failure(venue, &reason, check_now)?;
                        self.oms
                            .apply_account_reconcile_report(&rep, &[], check_now)?;
                    }
                    self.account_reconcile_reports.insert(acct.clone(), rep);
                    return Ok(false);
                };
                self.risk.update_account_margin(acct, eq, free, snap.ts_ms);
                self.ems.sync_risk(&self.risk);

                // 4-dimension account reconciliation: positions, balances, open orders, cashflows.
                let mut discrepancies: Vec<AccountDiscrepancy> = Vec::new();
                let mut scoped_locks: Vec<(String, String)> = Vec::new();

                // (1) Positions & (3) Open orders
                let pos_and_orders_clean = if multi_account_for_venue {
                    let mut expected_by_sym: FxHashMap<String, SignedQty> = FxHashMap::default();
                    for pos in self.oms.positions().values() {
                        if pos.long_venue == venue
                            && pos.long_account.as_ref() == Some(acct)
                            && pos.long_qty.is_positive()
                        {
                            *expected_by_sym
                                .entry(pos.symbol.clone())
                                .or_insert(SignedQty::ZERO) = expected_by_sym
                                .get(&pos.symbol)
                                .copied()
                                .unwrap_or(SignedQty::ZERO)
                                + pos.long_qty.to_signed();
                        }
                        if pos.short_venue == venue
                            && pos.short_account.as_ref() == Some(acct)
                            && pos.short_qty.is_positive()
                        {
                            *expected_by_sym
                                .entry(pos.symbol.clone())
                                .or_insert(SignedQty::ZERO) = expected_by_sym
                                .get(&pos.symbol)
                                .copied()
                                .unwrap_or(SignedQty::ZERO)
                                - pos.short_qty.to_signed();
                        }
                    }
                    let mut actual_by_sym: FxHashMap<String, SignedQty> = FxHashMap::default();
                    for (sym, q) in &snap.positions {
                        if !q.is_zero() {
                            actual_by_sym.insert(sym.clone(), *q);
                        }
                    }
                    let mut all_syms: Vec<String> = expected_by_sym
                        .keys()
                        .chain(actual_by_sym.keys())
                        .cloned()
                        .collect();
                    all_syms.sort();
                    all_syms.dedup();
                    for sym in all_syms {
                        let exp = expected_by_sym
                            .get(&sym)
                            .copied()
                            .unwrap_or(SignedQty::ZERO);
                        let act = actual_by_sym.get(&sym).copied().unwrap_or(SignedQty::ZERO);
                        if exp != act {
                            discrepancies.push(AccountDiscrepancy::PositionMismatch {
                                symbol: sym.clone(),
                                expected_qty: exp,
                                actual_qty: act,
                            });
                            let lk = ReconcileLockKey::AccountPositionMismatchScoped {
                                account: acct.clone(),
                                symbol: sym.clone(),
                            }
                            .as_storage_key();
                            scoped_locks.push((
                                lk,
                                format!(
                                    "account position mismatch {acct} {sym}: expected={exp}, actual={act}"
                                ),
                            ));
                        }
                    }
                    for open in &snap.open_orders {
                        let tracked = match self.oms.resolve_order_identity_scoped(
                            venue,
                            Some(acct),
                            None,
                            None,
                            open.client_order_id.as_deref(),
                            Some(&open.exchange_order_id),
                        ) {
                            crate::oms::OrderIdentityResolution::Resolved(cid) => self
                                .oms
                                .order(&cid)
                                .is_some_and(|o| o.status.is_active() && o.account_key() == *acct),
                            _ => false,
                        };
                        if !tracked {
                            discrepancies.push(AccountDiscrepancy::UntrackedOpenOrder {
                                exchange_order_id: open.exchange_order_id.clone(),
                                symbol: open.symbol.clone(),
                            });
                            let lk = ReconcileLockKey::AccountUntrackedOrderScoped {
                                account: acct.clone(),
                                exchange_order_id: open.exchange_order_id.clone(),
                            }
                            .as_storage_key();
                            scoped_locks.push((
                                lk,
                                format!(
                                    "account untracked open order {acct} oid={} sym={}",
                                    open.exchange_order_id, open.symbol
                                ),
                            ));
                        }
                    }
                    discrepancies.is_empty()
                } else {
                    let clean_v = self
                        .oms
                        .reconcile_venue_snapshot_for_account(acct, &snap, check_now)?;
                    if !clean_v {
                        for (lk, reason) in self.oms.reconcile_locks() {
                            if let Some(sym) =
                                lk.strip_prefix(&format!("pos_mismatch:{venue}:"))
                            {
                                discrepancies.push(AccountDiscrepancy::PositionMismatch {
                                    symbol: sym.to_string(),
                                    expected_qty: SignedQty::ZERO,
                                    actual_qty: SignedQty::ZERO,
                                });
                            } else if let Some(oid) =
                                lk.strip_prefix(&format!("untracked_order:{venue}:"))
                            {
                                discrepancies.push(AccountDiscrepancy::UntrackedOpenOrder {
                                    exchange_order_id: oid.to_string(),
                                    symbol: reason.clone(),
                                });
                            }
                        }
                    }
                    clean_v
                };

                // (2) Per-currency / total-equity balance reconciliation against persisted baselines.
                // Never swallows query errors, missing baselines, missing currencies, or missing valuations.
                let mut acct_baselines: Vec<AccountBalanceBaseline> = self
                    .account_balance_baselines
                    .iter()
                    .filter(|((a, _), _)| a == acct)
                    .map(|(_, bl)| bl.clone())
                    .collect();
                acct_baselines.sort_by(|a, b| a.currency.cmp(&b.currency));
                let run_balance_reconcile =
                    self.enforce_balance_reconciliation || !acct_baselines.is_empty();
                let mut balance_status = BalanceReconcileStatus::NotConfigured;
                if run_balance_reconcile {
                    if acct_baselines.is_empty() {
                        let reason = format!("missing_balance_baseline:{acct}");
                        balance_status = BalanceReconcileStatus::Incomplete {
                            reason: reason.clone(),
                        };
                        discrepancies.push(AccountDiscrepancy::MissingBalanceBaseline);
                        let lk = ReconcileLockKey::AccountBalanceMismatch {
                            account: acct.clone(),
                            currency: "__MISSING_BASELINE__".to_string(),
                        }
                        .as_storage_key();
                        scoped_locks.push((lk, reason));
                    } else {
                        match gw.query_account_balances() {
                            Err(bal_err) => {
                                let err_str = bal_err.to_string();
                                balance_status = BalanceReconcileStatus::Incomplete {
                                    reason: format!("balance_query_failed: {err_str}"),
                                };
                                discrepancies.push(AccountDiscrepancy::BalanceQueryFailed {
                                    reason: err_str.clone(),
                                });
                                let lk = ReconcileLockKey::AccountBalanceMismatch {
                                    account: acct.clone(),
                                    currency: "__QUERY_FAILED__".to_string(),
                                }
                                .as_storage_key();
                                scoped_locks.push((
                                    lk,
                                    format!("account balance query failed {acct}: {err_str}"),
                                ));
                            }
                            Ok(gw_balances) => {
                                let mut actual_bal_map: FxHashMap<String, Usd> =
                                    FxHashMap::default();
                                match balance_scope {
                                    BalanceReconcileScope::PerCurrencyBalances => {
                                        for (cur, bal) in gw_balances {
                                            actual_bal_map.insert(normalize_currency(&cur), bal);
                                        }
                                    }
                                    BalanceReconcileScope::TotalEquityOnly => {
                                        if gw_balances.is_empty() {
                                            actual_bal_map
                                                .insert(DEFAULT_CURRENCY.to_string(), eq);
                                        } else {
                                            for (cur, bal) in gw_balances {
                                                actual_bal_map
                                                    .insert(normalize_currency(&cur), bal);
                                            }
                                        }
                                    }
                                }

                                let marks = self.collect_mark_prices_at(check_now);
                                let sub_legs = self.ledger.strategy_leg_subledgers(
                                    self.oms.positions(),
                                    self.oms.orders(),
                                    check_now,
                                    &marks,
                                );
                                let mut unreal_by_cur: FxHashMap<String, Option<Usd>> =
                                    FxHashMap::default();
                                for leg in &sub_legs {
                                    if leg.account != *acct || leg.open_qty.is_zero() {
                                        continue;
                                    }
                                    let entry = unreal_by_cur
                                        .entry(leg.currency.clone())
                                        .or_insert(Some(Usd::ZERO));
                                    match (*entry, leg.unrealized_pnl) {
                                        (Some(acc), Some(u)) => *entry = Some(acc + u),
                                        _ => *entry = None,
                                    }
                                }
                                // Also guard against any open OMS leg on `acct` whose symbol lacks
                                // a fresh mark price (even before sub-ledger attribution exists).
                                for pos in self.oms.positions().values() {
                                    if pos.is_confirmed_flat() {
                                        continue;
                                    }
                                    let has_open_leg = (pos.long_venue == acct.venue
                                        && pos.long_account_key() == *acct
                                        && pos.long_qty.is_positive())
                                        || (pos.short_venue == acct.venue
                                            && pos.short_account_key() == *acct
                                            && pos.short_qty.is_positive());
                                    if has_open_leg
                                        && !marks.contains_key(&(acct.venue, pos.symbol.clone()))
                                    {
                                        unreal_by_cur
                                            .insert(DEFAULT_CURRENCY.to_string(), None);
                                    }
                                }

                                let mut incomplete_reasons: Vec<String> = Vec::new();
                                let mut has_mismatch = false;

                                for bl in acct_baselines {
                                    let cur = normalize_currency(&bl.currency);
                                    let Some(actual_bal) = actual_bal_map.get(&cur).copied() else {
                                        let r = format!("missing_currency:{cur}");
                                        incomplete_reasons.push(r.clone());
                                        discrepancies.push(
                                            AccountDiscrepancy::MissingCurrencyBalance {
                                                currency: cur.clone(),
                                            },
                                        );
                                        let lk = ReconcileLockKey::AccountBalanceMismatch {
                                            account: acct.clone(),
                                            currency: cur.clone(),
                                        }
                                        .as_storage_key();
                                        scoped_locks.push((
                                            lk,
                                            format!(
                                                "missing currency balance {acct} {cur} (scope={balance_scope:?})"
                                            ),
                                        ));
                                        continue;
                                    };

                                    if bl.basis != balance_basis
                                        && bl.source != "manual_initial_balance"
                                    {
                                        let r = format!(
                                            "balance_basis_mismatch:{cur}:baseline={:?}:gateway={:?}",
                                            bl.basis, balance_basis
                                        );
                                        incomplete_reasons.push(r.clone());
                                        discrepancies.push(
                                            AccountDiscrepancy::BalanceQueryFailed {
                                                reason: r.clone(),
                                            },
                                        );
                                        let lk = ReconcileLockKey::AccountBalanceMismatch {
                                            account: acct.clone(),
                                            currency: cur.clone(),
                                        }
                                        .as_storage_key();
                                        scoped_locks.push((lk, r));
                                        continue;
                                    }

                                    let post_cutoff_delta = self
                                        .ledger
                                        .account_currency_delta_since(acct, &cur, bl.cutoff_ts_ms);
                                    let expected_bal = match balance_basis {
                                        BalanceBasis::WalletBalanceRealizedOnly => {
                                            bl.baseline_balance + post_cutoff_delta
                                        }
                                        BalanceBasis::EquityWithUnrealized => {
                                            let Some(unreal) = unreal_by_cur
                                                .get(&cur)
                                                .copied()
                                                .unwrap_or(Some(Usd::ZERO))
                                            else {
                                                let r = format!("missing_valuation:{cur}");
                                                incomplete_reasons.push(r.clone());
                                                discrepancies.push(
                                                    AccountDiscrepancy::MissingValuationForBalance {
                                                        currency: cur.clone(),
                                                    },
                                                );
                                                let lk = ReconcileLockKey::AccountBalanceMismatch {
                                                    account: acct.clone(),
                                                    currency: cur.clone(),
                                                }
                                                .as_storage_key();
                                                scoped_locks.push((
                                                    lk,
                                                    format!(
                                                        "missing valuation for balance reconcile {acct} {cur}"
                                                    ),
                                                ));
                                                continue;
                                            };
                                            bl.baseline_balance
                                                + post_cutoff_delta
                                                + (unreal - bl.baseline_unrealized_pnl)
                                        }
                                    };
                                    let diff = actual_bal - expected_bal;
                                    if diff.abs() > self.balance_reconcile_tolerance {
                                        has_mismatch = true;
                                        discrepancies.push(AccountDiscrepancy::BalanceMismatch {
                                            currency: cur.clone(),
                                            expected_balance: expected_bal,
                                            actual_balance: actual_bal,
                                            diff,
                                        });
                                        let lk = ReconcileLockKey::AccountBalanceMismatch {
                                            account: acct.clone(),
                                            currency: cur.clone(),
                                        }
                                        .as_storage_key();
                                        scoped_locks.push((
                                            lk,
                                            format!(
                                                "account balance mismatch {acct} {cur}: expected={expected_bal} actual={actual_bal} diff={diff} basis={balance_basis:?} scope={balance_scope:?}"
                                            ),
                                        ));
                                    }
                                }

                                balance_status = if !incomplete_reasons.is_empty() {
                                    BalanceReconcileStatus::Incomplete {
                                        reason: incomplete_reasons.join("; "),
                                    }
                                } else if has_mismatch {
                                    BalanceReconcileStatus::Mismatch
                                } else {
                                    BalanceReconcileStatus::Verified
                                };
                            }
                        }
                    }
                }

                // (4) Cashflow & fee conflict stream discrepancies on `acct`
                for fc in self.ledger.fee_conflicts() {
                    if fc.account_key() == *acct {
                        discrepancies.push(AccountDiscrepancy::CashflowDiscrepancy {
                            detail_id: fc.fill_id.clone(),
                            reason: format!(
                                "fee_conflict prev={:?} incoming={:?}",
                                fc.prev_fee, fc.incoming_fee
                            ),
                        });
                        if multi_account_for_venue {
                            let lk = ReconcileLockKey::AccountCashflowMismatch {
                                account: acct.clone(),
                                detail_id: format!("fee_conflict:{}", fc.fill_id),
                            }
                            .as_storage_key();
                            scoped_locks.push((
                                lk,
                                format!("account fee conflict {acct} fill={}", fc.fill_id),
                            ));
                        }
                    }
                }

                // R07: Any discrepancy (including single-account fee_conflict) MUST mark
                // `report.is_clean = false` & `report.new_risk_restricted = true`.
                let snapshot_synced = pos_and_orders_clean && scoped_locks.is_empty();
                let clean = snapshot_synced && discrepancies.is_empty();
                let report = AccountReconcileReport {
                    account: acct.clone(),
                    checked_ms: check_now,
                    is_clean: clean,
                    new_risk_restricted: !clean,
                    cancel_and_reduce_allowed: true,
                    balance_status,
                    balance_basis,
                    balance_scope,
                    discrepancies,
                };
                self.oms
                    .apply_account_reconcile_report(&report, &scoped_locks, check_now)?;
                self.account_reconcile_reports.insert(acct.clone(), report);

                self.account_reconciled.insert(acct.clone(), snapshot_synced);
                let all_venue_accts_clean = self
                    .ems
                    .account_gateways()
                    .keys()
                    .filter(|k| k.venue == venue)
                    .all(|k| self.account_reconciled.get(k).copied().unwrap_or(false));
                self.venue_reconciled[vi] = all_venue_accts_clean;
                if all_venue_accts_clean {
                    self.venue_reconnect_barrier[vi] = false;
                }
                Ok(clean)
            }
            Err(e) => {
                self.venue_reconciled[vi] = false;
                self.account_reconciled.insert(acct.clone(), false);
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
                let rep = AccountReconcileReport {
                    account: acct.clone(),
                    checked_ms: check_now,
                    is_clean: false,
                    new_risk_restricted: true,
                    cancel_and_reduce_allowed: true,
                    balance_status: BalanceReconcileStatus::Incomplete {
                        reason: format!("snapshot_query_failed: {e}"),
                    },
                    balance_basis,
                    balance_scope,
                    discrepancies: vec![AccountDiscrepancy::SnapshotUnavailable {
                        reason: e.to_string(),
                    }],
                };
                if multi_account_for_venue {
                    let lk = ReconcileLockKey::AccountSnapshotFailedScoped {
                        account: acct.clone(),
                    }
                    .as_storage_key();
                    self.oms.apply_account_reconcile_report(
                        &rep,
                        &[(lk, format!("snapshot failed on {acct}: {e}"))],
                        check_now,
                    )?;
                } else {
                    self.oms
                        .record_snapshot_failure(venue, &e.to_string(), check_now)?;
                    self.oms
                        .apply_account_reconcile_report(&rep, &[], check_now)?;
                }
                self.account_reconcile_reports.insert(acct.clone(), rep);
                Ok(false)
            }
        }
    }

    fn refresh_startup_reconcile_barrier(&mut self, now_ms: i64) {
        let accounts: Vec<AccountKey> = self.ems.account_gateways().keys().cloned().collect();
        let mut all_clean = !accounts.is_empty()
            && accounts
                .iter()
                .all(|a| self.account_reconciled.get(a).copied().unwrap_or(false));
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
        let accounts: Vec<AccountKey> = {
            let mut list: Vec<AccountKey> = self.ems.account_gateways().keys().cloned().collect();
            list.sort();
            list
        };
        for acct in accounts {
            self.last_snapshot_reconcile_ms[acct.venue.idx()] = Some(now_ms);
            self.last_account_snapshot_reconcile_ms
                .insert(acct.clone(), now_ms);
            let _ = self.reconcile_account_snapshot(&acct, now_ms)?;
        }
        self.refresh_startup_reconcile_barrier(self.clock_ms);
        Ok(())
    }

    pub fn backfill_funding_settlements(
        &mut self,
        venue: Venue,
        limit: usize,
        now_ms: i64,
    ) -> Result<usize, CoreError> {
        let acct = self.ems.default_account_for_venue(venue);
        self.backfill_funding_settlements_for_account(&acct, limit, now_ms)
    }

    /// Fetch and atomically ingest paginated funding settlements scoped strictly to `acct`.
    pub fn backfill_funding_settlements_for_account(
        &mut self,
        acct: &AccountKey,
        limit: usize,
        now_ms: i64,
    ) -> Result<usize, CoreError> {
        self.clock_ms = self.clock_ms.max(now_ms);
        let now_ms = self.clock_ms;
        // R02: Execute any queued late-fill/attribution funding reallocations first so re-pulling
        // funding always converges strategy sub-ledgers without duplicating general-ledger revenue!
        let _ = self.process_pending_funding_reallocations(now_ms)?;
        let Some(gw) = self.ems.resolve_gateway_for_account(acct).cloned() else {
            return Ok(0);
        };
        let venue = acct.venue;
        let vi = venue.idx();
        let prev_wm = self.ledger.funding_watermark_for_account(acct).cloned();
        let prev_scan = self
            .oms
            .storage()
            .funding_scan_progress_for_account(acct)?;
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
                            environment: acct.environment.clone(),
                            venue,
                            account_id: acct.account_id.clone(),
                            resume_cursor: resume_c.clone(),
                            since_ms,
                            pending_max_settle_ts_ms: max_settle_ts,
                            updated_ms: now_ms,
                        };
                        let batch = crate::storage::AtomicWriteBatch {
                            funding_scan_step: Some((acct.clone(), Some(&prog))),
                            ..Default::default()
                        };
                        let _ = self.oms.storage_mut().commit_batch(&batch);
                    }
                    let _ = self.oms.storage_mut().record_risk_event(
                        "FUNDING_BACKFILL_ERROR",
                        &format!("{acct}: {e}"),
                        now_ms,
                    );
                    return Ok(ingested);
                }
            };
            if page.has_missing_fields {
                if let Some(ref resume_c) = cursor {
                    let prog = crate::storage::FundingScanProgress {
                        environment: acct.environment.clone(),
                        venue,
                        account_id: acct.account_id.clone(),
                        resume_cursor: resume_c.clone(),
                        since_ms,
                        pending_max_settle_ts_ms: max_settle_ts,
                        updated_ms: now_ms,
                    };
                    let batch = crate::storage::AtomicWriteBatch {
                        funding_scan_step: Some((acct.clone(), Some(&prog))),
                        ..Default::default()
                    };
                    let _ = self.oms.storage_mut().commit_batch(&batch);
                }
                let _ = self.oms.storage_mut().record_risk_event(
                    "FUNDING_BACKFILL_MISSING_FIELDS",
                    &format!("{acct}: funding page flagged has_missing_fields"),
                    now_ms,
                );
                return Ok(ingested);
            }
            let voucher_map: FxHashMap<String, FundingVoucher> = page
                .vouchers
                .into_iter()
                .map(|v| (v.settlement_id.clone(), v))
                .collect();
            let rule = self.ledger.venue_funding_rule(venue);
            let mut page_items = Vec::new();
            let mut seen_in_page: rustc_hash::FxHashSet<String> = rustc_hash::FxHashSet::default();
            for mut fs in page.settlements {
                if fs.venue != venue || !Ledger::is_valid_funding_settlement(&fs) {
                    continue;
                }
                fs.environment = acct.environment.clone();
                fs.account_id = acct.account_id.clone();
                fs.normalize_ids();
                max_settle_ts = max_settle_ts.max(fs.settle_ts_ms);
                if !self
                    .ledger
                    .has_funding_settlement_for_account(acct, &fs.settlement_id)
                    && seen_in_page.insert(fs.settlement_id.clone())
                {
                    if fs.pair_id.is_some() {
                        if let Some(econ_id) =
                            SingleWriterOms::funding_owner(self.oms.positions().values(), &fs)
                        {
                            fs.pair_id = Some(econ_id);
                        } else {
                            fs.pair_id = None;
                            let empty_legs: Vec<crate::ledger::LegPositionAtSettle> = Vec::new();
                            let voucher = voucher_map.get(&fs.settlement_id);
                            let (alloc, le, subs) = Ledger::compute_funding_allocation(
                                &fs,
                                voucher,
                                rule,
                                &empty_legs,
                                now_ms,
                            )?;
                            page_items.push((fs, alloc, le, subs));
                            continue;
                        }
                    }
                    let legs = self.ledger.reconstruct_leg_positions_at_settle(
                        acct,
                        &fs.symbol,
                        fs.settle_ts_ms,
                        rule,
                        self.oms.positions(),
                        self.oms.orders(),
                    );
                    let voucher = voucher_map.get(&fs.settlement_id);
                    let (alloc, le, subs) =
                        Ledger::compute_funding_allocation(&fs, voucher, rule, &legs, now_ms)?;
                    if alloc.allocations.len() == 1 && alloc.unattributed_amount_usd.is_zero() {
                        fs.pair_id = Some(alloc.allocations[0].pair_id.clone());
                    } else {
                        fs.pair_id = None;
                    }
                    page_items.push((fs, alloc, le, subs));
                }
            }
            if let Some(ref nc) = page.next_cursor {
                final_cursor = Some(nc.clone());
            }
            if !page.has_more {
                // Commit raw settlements, allocations, ledger/sub-ledger entries, positions, AND
                // final funding watermark + scan-clear in ONE atomic SQLite transaction!
                let final_wm = if max_settle_ts > 0 {
                    Some(crate::storage::VenueWatermark::for_account(
                        acct,
                        final_cursor.clone(),
                        max_settle_ts,
                        now_ms,
                    ))
                } else {
                    None
                };
                let clear_scan = if final_wm.is_some() || prev_scan.is_some() {
                    Some((acct.clone(), None))
                } else {
                    None
                };
                let committed = self.oms.commit_funding_page_allocated_atomic(
                    &page_items,
                    final_wm.as_ref(),
                    clear_scan,
                    now_ms,
                )?;
                for (fs, alloc, le, subs) in page_items {
                    if self
                        .ledger
                        .publish_committed_funding_allocation(&fs, alloc, le, subs)
                    {
                        ingested += 1;
                    }
                }
                let _ = committed;
                if let Some(wm) = final_wm {
                    self.ledger.publish_funding_watermark(wm);
                }
                pagination_complete = true;
                break;
            }
            let Some(next) = page.next_cursor.filter(|s| !s.trim().is_empty()) else {
                let batch = crate::storage::AtomicWriteBatch {
                    funding_scan_step: Some((acct.clone(), None)),
                    ..Default::default()
                };
                let _ = self.oms.storage_mut().commit_batch(&batch);
                let _ = self.oms.storage_mut().record_risk_event(
                    "FUNDING_BACKFILL_BROKEN_CURSOR",
                    &format!("{acct}: has_more=true without next_cursor"),
                    now_ms,
                );
                return Ok(ingested);
            };
            if !seen_cursors.insert(next.clone()) {
                let batch = crate::storage::AtomicWriteBatch {
                    funding_scan_step: Some((acct.clone(), None)),
                    ..Default::default()
                };
                let _ = self.oms.storage_mut().commit_batch(&batch);
                let _ = self.oms.storage_mut().record_risk_event(
                    "FUNDING_BACKFILL_CURSOR_LOOP",
                    &format!("{acct}: cursor loop at '{next}'"),
                    now_ms,
                );
                return Ok(ingested);
            }
            // Commit this intermediate page's settlements + entries + continuation cursor atomically!
            let prog = crate::storage::FundingScanProgress {
                environment: acct.environment.clone(),
                venue,
                account_id: acct.account_id.clone(),
                resume_cursor: next.clone(),
                since_ms,
                pending_max_settle_ts_ms: max_settle_ts,
                updated_ms: now_ms,
            };
            let _ = self.oms.commit_funding_page_allocated_atomic(
                &page_items,
                None,
                Some((acct.clone(), Some(&prog))),
                now_ms,
            )?;
            for (fs, alloc, le, subs) in page_items {
                if self
                    .ledger
                    .publish_committed_funding_allocation(&fs, alloc, le, subs)
                {
                    ingested += 1;
                }
            }
            cursor = Some(next);
        }

        if !pagination_complete {
            if let Some(resume_cursor) = cursor {
                let prog = crate::storage::FundingScanProgress {
                    environment: acct.environment.clone(),
                    venue,
                    account_id: acct.account_id.clone(),
                    resume_cursor,
                    since_ms,
                    pending_max_settle_ts_ms: max_settle_ts,
                    updated_ms: now_ms,
                };
                let detail = format!(
                    "{acct}: funding backfill reached max_pages=32 with has_more=true; resume_cursor={} watermark held",
                    prog.resume_cursor
                );
                let mut batch = crate::storage::AtomicWriteBatch {
                    funding_scan_step: Some((acct.clone(), Some(&prog))),
                    ..Default::default()
                };
                batch
                    .risk_events
                    .push(("FUNDING_BACKFILL_PAGINATION_INCOMPLETE", &detail, now_ms));
                self.oms.storage_mut().commit_batch(&batch)?;
            } else {
                let _ = self.oms.storage_mut().record_risk_event(
                    "FUNDING_BACKFILL_PAGINATION_INCOMPLETE",
                    &format!("{acct}: funding backfill reached max_pages=32 with has_more=true; watermark held"),
                    now_ms,
                );
            }
            return Ok(ingested);
        }

        Ok(ingested)
    }

    pub fn backfill_fills_page(
        &mut self,
        venue: Venue,
        limit: usize,
        now_ms: i64,
    ) -> Result<Option<FillPageIngestOutcome>, CoreError> {
        let acct = self.ems.default_account_for_venue(venue);
        self.backfill_fills_page_for_account(&acct, limit, now_ms)
    }

    pub fn backfill_fills_page_for_account(
        &mut self,
        acct: &AccountKey,
        limit: usize,
        now_ms: i64,
    ) -> Result<Option<FillPageIngestOutcome>, CoreError> {
        self.clock_ms = self.clock_ms.max(now_ms);
        let now_ms = self.clock_ms;
        if self.ems.resolve_gateway_for_account(acct).is_none() {
            return Ok(None);
        }
        let venue = acct.venue;
        let nested = self.ems.defer_hedges;
        self.ems.defer_hedges = true;
        self.incomplete_history[venue.idx()] = true;
        self.incomplete_account_history.insert(acct.clone(), true);
        let result = self.ingest_history_for_account(acct, limit, now_ms);
        self.ems.defer_hedges = nested;
        let _ = self.process_pending_funding_reallocations(now_ms)?;
        if matches!(&result, Ok(Some(page)) if page.complete) {
            self.incomplete_account_history.insert(acct.clone(), false);
            let any_venue_incomplete = self
                .incomplete_account_history
                .iter()
                .any(|(k, &inc)| k.venue == venue && inc);
            self.incomplete_history[venue.idx()] = any_venue_incomplete;
            if !nested {
                self.guarded_hedges(now_ms)?;
            }
        }
        if !nested && self.incomplete_history[venue.idx()] {
            self.evaluate_and_apply_risk(now_ms)?;
        }
        result
    }

    fn ingest_history_for_account(
        &mut self,
        acct: &AccountKey,
        limit: usize,
        now_ms: i64,
    ) -> Result<Option<FillPageIngestOutcome>, CoreError> {
        let Some(gw) = self.ems.resolve_gateway_for_account(acct).cloned() else {
            return Ok(None);
        };
        let venue = acct.venue;
        let mut total = FillPageIngestOutcome {
            complete: false,
            new_fills: 0,
            fee_backfills: 0,
            fee_conflicts: 0,
            invalid_records: 0,
            watermark_advanced: false,
        };
        for _ in 0..64 {
            let scan = self.oms.storage().scan_cursor_for_account(acct)?;
            let cursor = scan.clone().or_else(|| {
                self.ledger
                    .watermark_for_account(acct)
                    .and_then(|w| w.cursor.clone())
            });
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
                        &format!("{acct}: {e}"),
                        now_ms,
                    )?;
                    return Ok(None);
                }
            };
            let more = page.has_more();
            if more && page.fills.is_empty() {
                page.has_missing_fields = true;
            }
            let mut external = Vec::new();
            for f in &mut page.fills {
                f.environment = acct.environment.clone();
                f.account_id = acct.account_id.clone();
                f.normalize_ids();
            }
            page.fills.sort_by_key(|f| {
                let acct_scope = if acct.is_legacy_default() {
                    None
                } else {
                    Some(acct)
                };
                !matches!(
                    self.oms.resolve_order_identity_scoped(
                        f.venue,
                        acct_scope,
                        Some(&f.symbol),
                        Some(f.side),
                        f.client_order_id.as_deref(),
                        f.exchange_order_id.as_deref(),
                    ),
                    crate::oms::OrderIdentityResolution::Resolved(_)
                )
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
            let out = self.ledger.ingest_fills_page_for_account(
                self.oms.storage_mut(),
                acct,
                page,
                now_ms,
            )?;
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
                if self.ledger.account_pending(acct)
                    && self.oms.storage().scan_cursor_for_account(acct)?.is_some()
                {
                    continue;
                }
                if scan.is_some() && !self.ledger.account_pending(acct) {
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
