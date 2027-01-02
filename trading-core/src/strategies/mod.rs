//! Strategy Adapter Contract & Production Graduation Gate (Stage 5 & Stage 6).
//!
//! Enforces the MonsoonQuant HFT Playbook discipline:
//! - Strategies ONLY observe read-only `StrategyContext` and emit declarative `StrategyIntent`s.
//! - Every strategy declares its `EvidenceStatus` and optional `VerifiedEvidenceBundle`.
//! - `TradingEngine` enforces `check_execution_env_gate` at startup AND before executing
//!   risk-increasing intents: `MainnetLive` requires explicit `confirm_mainnet: true` and
//!   rejects `EvidenceStatus::ReferenceExample` demo strategies.

pub mod example_basis;
pub mod funding_arb;

use crate::ledger::Ledger;
use crate::market::MarketState;
use crate::model::StrategyIntent;
use crate::oms::SingleWriterOms;
use crate::risk::RiskManager;
use serde::{Deserialize, Serialize};

/// Runtime execution environment enforcing strict separation of offline/paper/shadow vs mainnet live.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "env", rename_all = "snake_case")]
pub enum ExecutionEnvironment {
    /// Pure offline simulation / replay / tests.
    #[default]
    OfflineSim,
    /// Paper trading against live public feeds (no exchange write access).
    Paper,
    /// Shadow observation mode (read-only / simulated fills).
    Shadow,
    /// Production mainnet execution requiring explicit dual-switch confirmation.
    MainnetLive { confirm_mainnet: bool },
}

impl ExecutionEnvironment {
    #[inline]
    pub const fn is_mainnet_live(self) -> bool {
        matches!(self, ExecutionEnvironment::MainnetLive { .. })
    }

    /// Canonical non-empty environment identifier used in `AccountKey`.
    #[inline]
    pub const fn account_env_slug(self) -> &'static str {
        match self {
            ExecutionEnvironment::OfflineSim => "offline_sim",
            ExecutionEnvironment::Paper => "paper",
            ExecutionEnvironment::Shadow => "shadow",
            ExecutionEnvironment::MainnetLive { .. } => "mainnet_live",
        }
    }
}

/// Verified statistical & live trading evidence required to graduate a strategy into `MainnetLive`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerifiedEvidenceBundle {
    pub live_trade_count: u32,
    /// Trade-weighted net markout in tenths of a basis point (must be strictly > 0).
    pub net_markout_bps_x10: i64,
    /// Realized net PnL in USD cents after actual fees (must be strictly > 0).
    pub realized_net_pnl_cents: i64,
    /// Reference to the audited live fills / ledger artifact (must be non-empty).
    pub audit_artifact_ref: String,
}

impl VerifiedEvidenceBundle {
    pub fn meets_playbook_threshold(&self, min_live_trades: u32) -> bool {
        let required = min_live_trades.max(50);
        self.live_trade_count >= required
            && self.net_markout_bps_x10 > 0
            && self.realized_net_pnl_cents > 0
            && !self.audit_artifact_ref.trim().is_empty()
    }
}

/// Evidence gate level aligned with `monsoonquant-hft-playbook`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EvidenceStatus {
    /// Production-graduated strategy backed by a verified `VerifiedEvidenceBundle` (>= 50 positive live trades).
    LiveValidated,
    /// 0->1 observation / pre-graduation strategy; permitted ONLY in OfflineSim / Paper / Shadow.
    ObservationOnly,
    /// Offline reference example verifying the Strategy Adapter Contract.
    ReferenceExample,
}

/// Strategy metadata & edge declaration required by the Strategy Adapter Contract.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrategyMetadata {
    pub id: &'static str,
    pub version: &'static str,
    pub evidence_status: EvidenceStatus,
    /// Playbook Edge Gate: "Who is my counterparty and why are they paying me?"
    pub edge_hypothesis: &'static str,
    /// Minimum live positive trades required before mainnet graduation (playbook floor = 50).
    pub min_live_trades_required: u32,
    /// Verified live evidence bundle (MUST be `Some` and pass thresholds for `MainnetLive`).
    pub evidence_bundle: Option<VerifiedEvidenceBundle>,
}

/// Read-only view provided to strategies on each deterministic tick.
pub struct StrategyContext<'a> {
    pub now_ms: i64,
    pub market: &'a MarketState,
    pub oms: &'a SingleWriterOms,
    pub ledger: &'a Ledger,
    pub risk: &'a RiskManager,
}

/// Stage at which a strategy intent or order was rejected by the trading core or exchange.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StrategyRejectionStage {
    LegBindingInvalid,
    AccountUnauthorized,
    MarketOrGatewayNotReady,
    ReconcileOrFeeBarrier,
    EnvironmentGate,
    OperatorHeld,
    RiskVeto,
    ExecutionRejected,
    ExecutionInvalid,
}

/// Structured rejection feedback routed strictly back to the originating strategy instance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrategyRejection {
    pub strategy_instance_id: String,
    pub pair_id: Option<String>,
    pub symbol: Option<String>,
    pub client_order_id: Option<String>,
    pub intent_kind: String,
    pub stage: StrategyRejectionStage,
    pub reason: String,
    pub ts_ms: i64,
}

/// Core Strategy Adapter Contract.
pub trait Strategy: Send {
    fn metadata(&self) -> StrategyMetadata;

    /// Stable logical strategy instance identifier preserved across restarts.
    /// Defaults to `self.metadata().id` for single-instance strategies.
    fn strategy_instance_id(&self) -> String {
        self.metadata().id.to_string()
    }

    /// Evaluate current read-only state and emit zero or more declarative intents.
    fn on_tick(&mut self, ctx: &StrategyContext<'_>, out_intents: &mut Vec<StrategyIntent>);

    /// Evaluate current read-only state and emit strategy requests carrying stable
    /// `strategy_instance_id` and optional per-leg account/leg bindings validated by core.
    fn on_tick_requests(
        &mut self,
        ctx: &StrategyContext<'_>,
        out_requests: &mut Vec<crate::model::StrategyRequest>,
    ) {
        let mut raw = Vec::new();
        self.on_tick(ctx, &mut raw);
        let inst_id = self.strategy_instance_id();
        for intent in raw {
            out_requests.push(crate::model::StrategyRequest::from_intent(
                inst_id.clone(),
                intent,
            ));
        }
    }

    /// Callback invoked by `TradingEngine` ONLY on the originating strategy instance whenever
    /// one of its intents or submitted orders is rejected by authorization, risk, barrier, or venue.
    fn on_intent_rejected(&mut self, _rejection: &StrategyRejection) {}

    /// Optional reset hook for deterministic replay harnesses.
    fn reset(&mut self) {}

    /// Optional strategy-level capability table for cross-layer consistency verification at engine startup.
    fn venue_capabilities(&self) -> Option<crate::model::VenueCapabilityTable> {
        None
    }

    /// Optional strategy-level enabled venue set (used by Cutover complete-venue coverage union).
    fn configured_venues(&self) -> Vec<crate::model::Venue> {
        Vec::new()
    }

    /// Optional deferred config validation error (e.g. from infallible TOML constructor).
    fn config_validation_error(&self) -> Option<&str> {
        None
    }
}

/// Enforce production graduation gate for a boolean `mainnet_live` flag (helper compatibility).
pub fn check_production_graduation_gate(
    meta: &StrategyMetadata,
    mainnet_live: bool,
) -> Result<(), String> {
    let env = if mainnet_live {
        ExecutionEnvironment::MainnetLive {
            confirm_mainnet: true,
        }
    } else {
        ExecutionEnvironment::OfflineSim
    };
    check_execution_env_gate(meta, env)
}

/// Enforce full runtime execution environment gate (dual-switch confirmation + non-example strategy).
pub fn check_execution_env_gate(
    meta: &StrategyMetadata,
    env: ExecutionEnvironment,
) -> Result<(), String> {
    match env {
        ExecutionEnvironment::OfflineSim
        | ExecutionEnvironment::Paper
        | ExecutionEnvironment::Shadow => Ok(()),
        ExecutionEnvironment::MainnetLive { confirm_mainnet } => {
            if !confirm_mainnet {
                return Err(format!(
                    "mainnet dual-switch rejected for strategy '{}': confirm_mainnet must be true",
                    meta.id
                ));
            }
            if meta.evidence_status == EvidenceStatus::ReferenceExample {
                return Err(format!(
                    "strategy '{}' is a ReferenceExample and cannot run in MainnetLive",
                    meta.id
                ));
            }
            Ok(())
        }
    }
}
