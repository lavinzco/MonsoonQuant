use crate::types::{AssetCategory, ExecutionMode, Venue};
use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::Path;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Arb5Config {
    pub transport: TransportConfig,
    pub venues: HashMap<String, VenueConfig>,
    pub strategy: StrategyConfig,
    pub risk: RiskConfig,
    pub storage: StorageConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransportConfig {
    pub uds_path: String,
    #[serde(default)]
    pub tcp_addr: String,
    #[serde(default = "default_book_levels")]
    pub book_levels: usize,
    #[serde(default = "default_stale_book_ms")]
    pub stale_book_ms: i64,
    #[serde(default = "default_stale_funding_ms")]
    pub stale_funding_ms: i64,
}

fn default_book_levels() -> usize {
    5
}
fn default_stale_book_ms() -> i64 {
    5_000
}
fn default_stale_funding_ms() -> i64 {
    60_000
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VenueConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    pub rest_url: String,
    pub ws_url: String,
    #[serde(default)]
    pub hip3_dex: Option<String>,
    #[serde(default)]
    pub chain_id: Option<u64>,
    pub maker_fee_bps_crypto: f64,
    pub taker_fee_bps_crypto: f64,
    pub maker_fee_bps_rwa: f64,
    pub taker_fee_bps_rwa: f64,
    #[serde(default = "default_one")]
    pub funding_interval_h: f64,
}

fn default_true() -> bool {
    true
}
fn default_one() -> f64 {
    1.0
}
fn default_fast_exit_apr_pct() -> f64 {
    -20.0
}
fn default_fast_exit_confirm_ticks() -> u32 {
    60
}
fn default_pre_open_safe_leverage() -> f64 {
    4.0
}
fn default_pre_open_margin_buffer() -> f64 {
    1.3
}
fn default_l1_min_free_margin_ratio() -> f64 {
    0.35
}
fn default_l1_max_effective_leverage() -> f64 {
    4.2
}
fn default_l2_equity_ratio() -> f64 {
    0.56
}
fn default_l2_min_free_margin_ratio() -> f64 {
    0.20
}
fn default_l2_max_effective_leverage() -> f64 {
    6.0
}
fn default_l3_equity_ratio() -> f64 {
    0.40
}
fn default_l3_min_free_margin_ratio() -> f64 {
    0.10
}
fn default_l3_max_effective_leverage() -> f64 {
    8.0
}
fn default_margin_poll_interval_ms() -> i64 {
    15_000
}
fn default_maker_slice_notional_usd() -> f64 {
    250.0
}
fn default_scale_in_cooldown_ms() -> i64 {
    5_000
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrategyConfig {
    pub execution_mode: ExecutionMode,
    #[serde(default)]
    pub symbol_allowlist: Vec<String>,
    #[serde(default)]
    pub symbol_blocklist: Vec<String>,
    pub min_net_apr_pct: f64,
    pub max_payback_hours: f64,
    pub min_bottleneck_top5_usd: f64,
    pub max_rt_cost_bps: f64,
    pub max_mid_dev_bps: f64,
    pub min_persistence_ticks: u32,
    /// Exit hysteresis: close if current net carry drops below exit_min_apr_pct for exit_confirm_ticks
    pub exit_min_apr_pct: f64,
    pub exit_confirm_ticks: u32,
    /// Faster exit threshold when carry flips strongly negative (default -20% APR for 60 ticks).
    #[serde(default = "default_fast_exit_apr_pct")]
    pub fast_exit_apr_pct: f64,
    #[serde(default = "default_fast_exit_confirm_ticks")]
    pub fast_exit_confirm_ticks: u32,
    /// Use Maker-Taker passive exit on normal carry decay before falling back to concurrent IOC (default true).
    #[serde(default = "default_true")]
    pub maker_exit_enabled: bool,
    /// Enable small-slice Maker scale-in on `PairedActive` pairs until reaching `target_pair_notional_usd`.
    #[serde(default = "default_true")]
    pub scale_in_enabled: bool,
    /// Maximum USD notional per individual Maker entry slice (default 250.0; <= 0 falls back to max_unhedged_usd).
    #[serde(default = "default_maker_slice_notional_usd")]
    pub maker_slice_notional_usd: f64,
    /// Minimum cooldown (ms) between consecutive scale-in slices on the same pair (default 5000ms).
    #[serde(default = "default_scale_in_cooldown_ms")]
    pub scale_in_cooldown_ms: i64,
    /// Optional portfolio rotation threshold (currently disabled unless `enable_rotation = true`; P2-2).
    #[serde(default)]
    pub enable_rotation: bool,
    pub rotation_min_gain_apr_pct: f64,
    #[serde(default = "default_true")]
    pub rwa_rth_only: bool,
    pub maker_quote_timeout_ms: i64,
    pub maker_requote_bps: f64,
    pub taker_max_slippage_bps: f64,
    pub unhedged_timeout_ms: i64,
    pub eval_interval_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RiskConfig {
    pub total_capital_usd: f64,
    pub target_pair_notional_usd: f64,
    pub liquidity_fraction: f64,
    pub max_pair_notional_usd: f64,
    pub max_venue_notional_usd: f64,
    pub max_gross_notional_usd: f64,
    pub max_concurrent_pairs: usize,
    pub max_unhedged_usd: f64,
    pub hourly_stop_loss_usd: f64,
    pub daily_stop_loss_usd: f64,
    pub max_basis_jump_bps: f64,
    /// Enable per-venue margin guard (L1 restrict-open, L2 auto-deleverage, L3 emergency close + halt)
    /// and pre-open dual-venue available-margin gate.
    #[serde(default = "default_true")]
    pub venue_margin_guard_enabled: bool,
    /// Safe leverage divisor used for pre-open required margin check (default 4.0x for 5x accounts).
    #[serde(default = "default_pre_open_safe_leverage")]
    pub pre_open_safe_leverage: f64,
    /// Safety buffer multiplier on pre-open required margin (default 1.3x).
    #[serde(default = "default_pre_open_margin_buffer")]
    pub pre_open_margin_buffer: f64,
    /// L1 (Yellow): block new opens on a venue when free_margin/equity < ratio or effective leverage > max.
    #[serde(default = "default_l1_min_free_margin_ratio")]
    pub l1_min_free_margin_ratio: f64,
    #[serde(default = "default_l1_max_effective_leverage")]
    pub l1_max_effective_leverage: f64,
    /// L2 (Orange): auto-deleverage worst losing pair on a venue via concurrent dual-leg IOC.
    #[serde(default = "default_l2_equity_ratio")]
    pub l2_equity_ratio: f64,
    #[serde(default = "default_l2_min_free_margin_ratio")]
    pub l2_min_free_margin_ratio: f64,
    #[serde(default = "default_l2_max_effective_leverage")]
    pub l2_max_effective_leverage: f64,
    /// L3 (Red): emergency close ALL pairs on a venue via concurrent dual-leg IOC + halt.
    #[serde(default = "default_l3_equity_ratio")]
    pub l3_equity_ratio: f64,
    #[serde(default = "default_l3_min_free_margin_ratio")]
    pub l3_min_free_margin_ratio: f64,
    #[serde(default = "default_l3_max_effective_leverage")]
    pub l3_max_effective_leverage: f64,
    /// Periodic live account snapshot refresh interval (ms) while positions are open.
    #[serde(default = "default_margin_poll_interval_ms")]
    pub margin_poll_interval_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageConfig {
    pub data_dir: String,
    pub sqlite_filename: String,
    pub jsonl_filename: String,
    pub stop_loss_prefix: String,
}

impl Arb5Config {
    pub fn load(path: &Path) -> Result<Self> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("read config file {}", path.display()))?;
        let cfg: Self = toml::from_str(&raw)
            .with_context(|| format!("parse TOML config {}", path.display()))?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<()> {
        if self.risk.total_capital_usd <= 0.0 {
            bail!("risk.total_capital_usd must be > 0");
        }
        if self.risk.max_pair_notional_usd <= 0.0 || self.risk.max_gross_notional_usd <= 0.0 {
            bail!("risk notional caps must be > 0");
        }
        if self.risk.hourly_stop_loss_usd <= 0.0 || self.risk.daily_stop_loss_usd <= 0.0 {
            bail!("stop loss thresholds must be > 0");
        }
        if self.strategy.max_mid_dev_bps <= 0.0 || self.strategy.max_mid_dev_bps > 500.0 {
            bail!("strategy.max_mid_dev_bps must be in (0, 500]");
        }
        Ok(())
    }

    pub fn venue_cfg(&self, venue: Venue) -> Option<&VenueConfig> {
        self.venues.get(venue.as_str())
    }

    pub fn is_venue_enabled(&self, venue: Venue) -> bool {
        self.venue_cfg(venue).map(|v| v.enabled).unwrap_or(false)
    }

    /// Returns `(maker_fee_bps, taker_fee_bps)` for a given venue, asset category, and Entropy growth mode flag.
    pub fn fee_bps(&self, venue: Venue, cat: AssetCategory, growth_mode: bool) -> (f64, f64) {
        if venue == Venue::EntropyHl && !growth_mode {
            // Non-growth-mode (pre-listing/private HIP-3) carries 3.0 / 9.0 bps
            return (3.0, 9.0);
        }
        if let Some(vc) = self.venue_cfg(venue) {
            match cat {
                AssetCategory::Rwa => (vc.maker_fee_bps_rwa, vc.taker_fee_bps_rwa),
                AssetCategory::Crypto | AssetCategory::Unknown => {
                    (vc.maker_fee_bps_crypto, vc.taker_fee_bps_crypto)
                }
            }
        } else {
            (1.0, 5.0)
        }
    }

    /// Detects whether any enabled venue URL points to a production mainnet host.
    pub fn targets_mainnet_endpoints(&self) -> bool {
        self.venues.values().filter(|v| v.enabled).any(|v| {
            let u = format!("{} {}", v.rest_url, v.ws_url).to_ascii_lowercase();
            u.contains("mainnet")
                || u.contains("api.hyperliquid.xyz")
                || u.contains("api.arcus.xyz")
                || u.contains("api.rise.trade")
                || u.contains("ws.rise.trade")
                || u.contains("api.ondoperps.xyz")
        })
    }
}

/// Safety gate: enforces MonsoonQuant's dual-switch rule for mainnet live trading.
pub fn enforce_mainnet_safety_gate(
    cfg: &Arb5Config,
    env_name: &str,
    live_mode: bool,
    confirm_mainnet: bool,
) -> Result<()> {
    if !live_mode {
        return Ok(());
    }
    let is_mainnet = env_name.eq_ignore_ascii_case("mainnet") || cfg.targets_mainnet_endpoints();
    if is_mainnet && !confirm_mainnet {
        bail!(
            "SAFETY GATE BLOCKED: live execution against mainnet endpoints requires BOTH `--env mainnet` AND `--confirm-mainnet`"
        );
    }
    if is_mainnet && !env_name.eq_ignore_ascii_case("mainnet") {
        bail!(
            "SAFETY GATE BLOCKED: config targets mainnet URLs while --env={env_name}; pass `--env mainnet --confirm-mainnet`"
        );
    }
    Ok(())
}

/// Environment-loaded credentials for live execution. Never serialized or logged.
#[derive(Default, Clone)]
pub struct LiveCredentials {
    pub bulk_private_key: Option<String>,
    pub bulk_account_pubkey: Option<String>,
    pub arcus_api_key: Option<String>,
    pub arcus_private_key_hex: Option<String>,
    pub arcus_account_id: Option<String>,
    pub lighter_signer_lib_path: Option<String>,
    pub lighter_api_private_key_hex: Option<String>,
    pub lighter_account_index: i64,
    pub lighter_api_key_index: i32,
    pub lighter_chain_id: i32,
    pub entropy_eth_private_key_hex: Option<String>,
    pub entropy_user_address: Option<String>,
    pub entropy_vault_address: Option<String>,
    pub risex_eth_private_key_hex: Option<String>,
    pub risex_account_address: Option<String>,
    pub risex_target_address: Option<String>,
    pub risex_verifying_contract: Option<String>,
    pub ondo_api_key_id: Option<String>,
    pub ondo_api_secret: Option<String>,
}

impl std::fmt::Debug for LiveCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LiveCredentials")
            .field("bulk", &self.bulk_private_key.as_ref().map(|_| "[REDACTED]"))
            .field("arcus", &self.arcus_private_key_hex.as_ref().map(|_| "[REDACTED]"))
            .field("lighter", &self.lighter_api_private_key_hex.as_ref().map(|_| "[REDACTED]"))
            .field("entropy", &self.entropy_eth_private_key_hex.as_ref().map(|_| "[REDACTED]"))
            .field("risex", &self.risex_eth_private_key_hex.as_ref().map(|_| "[REDACTED]"))
            .field("ondo", &self.ondo_api_secret.as_ref().map(|_| "[REDACTED]"))
            .finish()
    }
}

impl LiveCredentials {
    pub fn from_env() -> Self {
        let non_empty = |k: &str| {
            std::env::var(k)
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        };
        Self {
            bulk_private_key: non_empty("BULK_PRIVATE_KEY"),
            bulk_account_pubkey: non_empty("BULK_ACCOUNT_PUBKEY"),
            arcus_api_key: non_empty("ARCUS_API_KEY"),
            arcus_private_key_hex: non_empty("ARCUS_PRIVATE_KEY_HEX"),
            arcus_account_id: non_empty("ARCUS_ACCOUNT_ID"),
            lighter_signer_lib_path: non_empty("LIGHTER_SIGNER_LIB_PATH"),
            lighter_api_private_key_hex: non_empty("LIGHTER_API_PRIVATE_KEY_HEX"),
            lighter_account_index: non_empty("LIGHTER_ACCOUNT_INDEX")
                .and_then(|v| v.parse().ok())
                .unwrap_or(0),
            lighter_api_key_index: non_empty("LIGHTER_API_KEY_INDEX")
                .and_then(|v| v.parse().ok())
                .unwrap_or(0),
            lighter_chain_id: non_empty("LIGHTER_CHAIN_ID")
                .and_then(|v| v.parse().ok())
                .unwrap_or(304),
            entropy_eth_private_key_hex: non_empty("ENTROPY_ETH_PRIVATE_KEY_HEX"),
            entropy_user_address: non_empty("ENTROPY_USER_ADDRESS"),
            entropy_vault_address: non_empty("ENTROPY_VAULT_ADDRESS"),
            risex_eth_private_key_hex: non_empty("RISEX_ETH_PRIVATE_KEY_HEX"),
            risex_account_address: non_empty("RISEX_ACCOUNT_ADDRESS"),
            risex_target_address: non_empty("RISEX_TARGET_ADDRESS"),
            risex_verifying_contract: non_empty("RISEX_VERIFYING_CONTRACT"),
            ondo_api_key_id: non_empty("ONDO_API_KEY_ID"),
            ondo_api_secret: non_empty("ONDO_API_SECRET"),
        }
    }
}
