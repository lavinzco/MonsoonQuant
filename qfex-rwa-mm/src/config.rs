use anyhow::{bail, Context, Result};
use clap::ValueEnum;
use rust_decimal::Decimal;
use serde::Deserialize;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum NetworkEnv {
    Uat,
    Mainnet,
}

impl NetworkEnv {
    pub fn as_str(&self) -> &'static str {
        match self {
            NetworkEnv::Uat => "uat",
            NetworkEnv::Mainnet => "mainnet",
        }
    }

    pub fn rest_base(&self) -> String {
        if let Ok(override_url) = std::env::var("QFEX_REST_URL") {
            let trimmed = override_url.trim().trim_end_matches('/');
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
        match self {
            NetworkEnv::Uat => "https://api.qfex.io".to_string(),
            NetworkEnv::Mainnet => "https://api.qfex.com".to_string(),
        }
    }

    pub fn mds_ws_url(&self) -> String {
        if let Ok(override_url) = std::env::var("QFEX_MDS_WS_URL") {
            let trimmed = override_url.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
        match self {
            NetworkEnv::Uat => "wss://mds.qfex.io".to_string(),
            NetworkEnv::Mainnet => "wss://mds.qfex.com".to_string(),
        }
    }

    pub fn trade_ws_url(&self) -> String {
        if let Ok(override_url) = std::env::var("QFEX_TRADE_WS_URL") {
            let trimmed = override_url.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
        match self {
            NetworkEnv::Uat => "wss://trade.qfex.io/".to_string(),
            NetworkEnv::Mainnet => "wss://trade.qfex.com/".to_string(),
        }
    }

    /// 根据实际解析出的端点 URL 判定有效环境：防止 QFEX_TRADE_WS_URL 指向 qfex.com 主网却被 --env uat 绕过双开关。
    pub fn effective_env(&self) -> NetworkEnv {
        let urls = [self.trade_ws_url(), self.rest_base(), self.mds_ws_url()];
        if urls.iter().any(|u| u.to_ascii_lowercase().contains("qfex.com")) {
            NetworkEnv::Mainnet
        } else {
            *self
        }
    }
}

#[derive(Clone)]
pub struct Credentials {
    pub api_key: String,
    pub api_secret: String,
}

impl Credentials {
    pub fn try_from_env() -> Option<Self> {
        let api_key = std::env::var("QFEX_API_KEY").ok()?.trim().to_string();
        let api_secret = std::env::var("QFEX_API_SECRET").ok()?.trim().to_string();
        if api_key.is_empty() || api_secret.is_empty() {
            return None;
        }
        Some(Self {
            api_key,
            api_secret,
        })
    }

    pub fn require_from_env() -> Result<Self> {
        Self::try_from_env().ok_or_else(|| {
            anyhow::anyhow!(
                "missing QFEX_API_KEY or QFEX_API_SECRET in environment (never hardcode credentials)"
            )
        })
    }

    /// 脱敏展示公钥前缀与末尾，严禁输出完整公钥或密钥。
    pub fn masked_key(&self) -> String {
        let chars: Vec<char> = self.api_key.chars().collect();
        if chars.len() <= 10 {
            return format!("***(len={})", chars.len());
        }
        let prefix: String = chars.iter().take(6).collect();
        let suffix: String = chars.iter().skip(chars.len() - 4).collect();
        format!("{prefix}***{suffix}")
    }
}

impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Credentials")
            .field("api_key", &self.masked_key())
            .field("api_secret", &"[REDACTED]")
            .finish()
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct ProbeConfig {
    pub schema_log_path: PathBuf,
    pub far_bid_ratio: Decimal,
    pub target_notional_usd: Decimal,
    pub round_interval_ms: u64,
    pub ws_timeout_ms: u64,
    #[serde(default = "default_true")]
    pub enable_cancel_on_disconnect: bool,
}

impl Default for ProbeConfig {
    fn default() -> Self {
        Self {
            schema_log_path: PathBuf::from("logs/qfex_stage1_schema.jsonl"),
            far_bid_ratio: Decimal::new(94, 2),
            target_notional_usd: Decimal::from(15),
            round_interval_ms: 350,
            ws_timeout_ms: 5000,
            enable_cancel_on_disconnect: true,
        }
    }
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Deserialize)]
pub struct TargetMarketConfig {
    pub symbol: String,
    pub lighter_market_id: Option<u32>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct MarketDataConfig {
    #[serde(default = "default_uds_path")]
    pub uds_path: PathBuf,
    #[serde(default)]
    pub use_external_gateway: bool,
    #[serde(default = "default_publish_depth_levels")]
    #[allow(dead_code)]
    pub publish_depth_levels: usize,
    #[serde(default)]
    #[allow(dead_code)]
    pub qfex_mds_ws_url: Option<String>,
    #[serde(default)]
    #[allow(dead_code)]
    pub lighter_rest_details_url: Option<String>,
    #[serde(default)]
    #[allow(dead_code)]
    pub lighter_ws_url: Option<String>,
    #[serde(default)]
    #[allow(dead_code)]
    pub tape_output_path: Option<String>,
}

impl Default for MarketDataConfig {
    fn default() -> Self {
        Self {
            uds_path: default_uds_path(),
            use_external_gateway: false,
            publish_depth_levels: default_publish_depth_levels(),
            qfex_mds_ws_url: None,
            lighter_rest_details_url: None,
            lighter_ws_url: None,
            tape_output_path: None,
        }
    }
}

fn default_uds_path() -> PathBuf {
    if let Ok(p) = std::env::var("FHFT_UDS_PATH") {
        let trimmed = p.trim();
        if !trimmed.is_empty() {
            return PathBuf::from(trimmed);
        }
    }
    PathBuf::from("/tmp/fhft_qfex_md.sock")
}

fn default_publish_depth_levels() -> usize {
    5
}

fn default_sqlite_db_name() -> String {
    "qfex_trading.db".to_string()
}

#[derive(Debug, Clone, Deserialize)]
pub struct RuntimeConfig {
    pub log_dir: PathBuf,
    #[serde(default = "default_sqlite_db_name")]
    pub sqlite_db_name: String,
    pub reconcile_interval_secs: u64,
    pub summary_interval_secs: u64,
    pub pending_order_timeout_ms: u64,
}

impl RuntimeConfig {
    /// 按环境/模式隔离 SQLite 数据库文件名（例如 `qfex_trading.db` -> `qfex_trading_mainnet.db` / `qfex_trading_paper.db`），
    /// 防止 paper / uat / mainnet 写入同一库导致复盘串数。
    pub fn sqlite_db_path(&self, env_label: &str) -> PathBuf {
        let name = self.sqlite_db_name.trim();
        let suffix = format!("_{env_label}");
        let isolated = if let Some(stem) = name.strip_suffix(".db") {
            if stem.ends_with(&suffix) {
                name.to_string()
            } else {
                format!("{stem}{suffix}.db")
            }
        } else if name.ends_with(&suffix) {
            name.to_string()
        } else {
            format!("{name}{suffix}")
        };
        self.log_dir.join(isolated)
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct RiskConfig {
    pub total_capital_usd: Decimal,
    pub max_combined_notional_usd: Decimal,
    pub hourly_stop_loss_usd: Decimal,
    pub daily_stop_loss_usd: Decimal,
    pub qfex_bbo_max_age_ms: u64,
    #[serde(default = "default_true")]
    pub outside_rth_reduce_only: bool,
    #[serde(default)]
    pub require_lighter_online: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[allow(dead_code)]
pub struct LighterFilterConfig {
    /// 单标的盘口安静上限（兼容旧配置，默认用于日志观测；真正断流由 max_ws_age_ms 判定）
    pub max_age_ms: u64,
    /// 整条 Lighter WS 连接无任何消息/心跳的断流阈值（ms，默认 5000ms）
    #[serde(default = "default_lighter_max_ws_age_ms")]
    pub max_ws_age_ms: u64,
    pub max_spread_bps: Decimal,
    pub max_abs_ret_150ms_bps: Decimal,
}

fn default_lighter_max_ws_age_ms() -> u64 {
    5_000
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PilotRule {
    Imbalance,
    Thin,
    Wide,
}

impl PilotRule {
    pub fn accepts(self, price: Decimal, own: Decimal, opposite: Decimal, spread: Decimal) -> bool {
        if price <= Decimal::ZERO || own <= Decimal::ZERO || opposite <= Decimal::ZERO {
            return false;
        }
        match self {
            Self::Imbalance => own >= Decimal::TWO * opposite,
            Self::Thin => own * price < Decimal::from(100),
            Self::Wide => spread >= Decimal::from(3),
        }
    }

    // One-time authorization. UTC 2026-12-21, never repeat on subsequent sessions.
    pub const OPEN: u64 = 1_797_863_400_000;
    pub const REDUCE: u64 = 1_797_886_200_000;
    pub const STOP: u64 = 1_797_886_800_000;
    pub fn allowed(now: u64, reduce: bool) -> bool {
        let cutoff = if reduce { Self::STOP - 5000 } else { Self::REDUCE };
        (Self::OPEN..cutoff).contains(&now)
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct LiveMarketConfig {
    pub symbol: String,
    #[serde(default)]
    pub pilot: Option<PilotRule>,
    pub lighter_market_id: u64,
    // The dated config uses this alias so legacy executables fail to parse it.
    #[serde(alias = "pilot_order_usd")]
    pub order_notional_usd: Decimal,
    pub max_net_inventory_usd: Decimal,
    pub soft_skew_usd: Decimal,
    pub one_side_halt_usd: Decimal,
    pub min_open_spread_bps: Decimal,
    pub max_abnormal_spread_bps: Decimal,
    pub lighter_jump_cancel_bps: Decimal,
    pub lighter_jump_cooldown_ms: u64,
    pub basis_ema_window_secs: u64,
    pub basis_defend_bps: Decimal,
    pub min_requote_ms: u64,
    pub inventory_aging_secs: u64,
    #[serde(default)]
    pub allow_pennying: bool,
    #[serde(default)]
    pub reduce_only: bool,
    /// 可选分标的 Lighter 最大允许点差（bps）；未配置时回退至 [lighter_filter].max_spread_bps
    #[serde(default)]
    pub lighter_max_spread_bps: Option<Decimal>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct AppConfig {
    #[serde(skip)]
    pub config_hash: String,
    #[serde(default)]
    pub marketdata: MarketDataConfig,
    #[serde(default)]
    pub probe: ProbeConfig,
    #[serde(default)]
    pub markets: Vec<TargetMarketConfig>,
    pub runtime: Option<RuntimeConfig>,
    pub risk: Option<RiskConfig>,
    pub lighter_filter: Option<LighterFilterConfig>,
    #[serde(default)]
    pub live_markets: Vec<LiveMarketConfig>,
}

impl AppConfig {
    pub fn load(path: &Path) -> Result<Self> {
        let raw = fs::read_to_string(path)
            .with_context(|| format!("failed to read config file {}", path.display()))?;
        let mut cfg: Self = toml::from_str(&raw)
            .with_context(|| format!("failed to parse TOML config {}", path.display()))?;
        use sha2::{Digest, Sha256};
        cfg.config_hash = hex::encode(Sha256::digest(raw.as_bytes()));
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<()> {
        if self.probe.far_bid_ratio <= Decimal::ZERO || self.probe.far_bid_ratio >= Decimal::ONE {
            bail!(
                "probe.far_bid_ratio must be in (0, 1) to stay safely below best bid, got {}",
                self.probe.far_bid_ratio
            );
        }
        if self.probe.target_notional_usd <= Decimal::ZERO {
            bail!(
                "probe.target_notional_usd must be positive, got {}",
                self.probe.target_notional_usd
            );
        }
        if self.probe.ws_timeout_ms < 500 {
            bail!(
                "probe.ws_timeout_ms too small (<500ms): {}",
                self.probe.ws_timeout_ms
            );
        }
        Ok(())
    }

    pub fn require_live_sections(
        &self,
    ) -> Result<(&RuntimeConfig, &RiskConfig, &LighterFilterConfig, &[LiveMarketConfig])> {
        let runtime = self
            .runtime
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("missing [runtime] section in live config"))?;
        let risk = self
            .risk
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("missing [risk] section in live config"))?;
        let filter = self
            .lighter_filter
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("missing [lighter_filter] section in live config"))?;
        if self.live_markets.is_empty() {
            bail!("live config must define at least one [[live_markets]] entry");
        }
        if risk.hourly_stop_loss_usd <= Decimal::ZERO || risk.daily_stop_loss_usd <= Decimal::ZERO {
            bail!("stop loss thresholds must be positive");
        }
        if runtime.pending_order_timeout_ms == 0 || risk.max_combined_notional_usd <= Decimal::ZERO {
            bail!("pending timeout and combined notional limit must be positive");
        }
        let mut symbols = std::collections::HashSet::new();
        for market in &self.live_markets {
            if market.symbol.trim().is_empty() || !symbols.insert(market.symbol.to_ascii_uppercase()) {
                bail!("empty or duplicate live symbol: {}", market.symbol);
            }
            if market.order_notional_usd <= Decimal::ZERO || market.max_net_inventory_usd <= Decimal::ZERO {
                bail!("order and inventory limits must be positive for {}", market.symbol);
            }
        }
        if self.live_markets.iter().any(|m| m.pilot.is_some()) {
            use PilotRule::*;
            let expected = [
                ("CBRS-USD", 175, Imbalance), ("MU-USD", 164, Thin),
                ("INTC-USD", 137, Wide), ("GOOGL-USD", 116, Imbalance),
                ("NBIS-USD", 189, Thin),
            ];
            if self.live_markets.len() != expected.len()
                || risk.max_combined_notional_usd > Decimal::from(75)
                || risk.hourly_stop_loss_usd > Decimal::from(6)
                || risk.daily_stop_loss_usd > Decimal::from(12)
                || !risk.outside_rth_reduce_only || !risk.require_lighter_online
                || !self.marketdata.use_external_gateway {
                bail!("invalid pilot scope or risk limits");
            }
            for m in &self.live_markets {
                if !expected.iter().any(|&(s,id,r)| m.symbol == s
                    && m.lighter_market_id == id && m.pilot == Some(r))
                    || m.allow_pennying || m.order_notional_usd > Decimal::from(15)
                    || m.max_net_inventory_usd > Decimal::from(15) {
                    bail!("invalid pilot market {}", m.symbol);
                }
            }
        }
        Ok((runtime, risk, filter, &self.live_markets))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    #[test]
    fn credentials_debug_redacts_secret() {
        let creds = Credentials {
            api_key: "qfex_pub_1234567890abcd".to_string(),
            api_secret: "qfex_secret_super_sensitive_value".to_string(),
        };
        let dbg = format!("{creds:?}");
        assert!(!dbg.contains("super_sensitive_value"));
        assert!(!dbg.contains("1234567890"));
        assert!(dbg.contains("[REDACTED]"));
        assert_eq!(creds.masked_key(), "qfex_p***abcd");
    }

    #[test]
    fn config_validation_rejects_unsafe_bid_ratio() {
        let cfg = AppConfig {
            config_hash: String::new(),
            marketdata: MarketDataConfig::default(),
            probe: ProbeConfig {
                schema_log_path: PathBuf::from("logs/test.jsonl"),
                far_bid_ratio: Decimal::from_str("1.01").unwrap(),
                target_notional_usd: Decimal::from_str("15").unwrap(),
                round_interval_ms: 350,
                ws_timeout_ms: 5000,
                enable_cancel_on_disconnect: true,
            },
            markets: vec![],
            runtime: None,
            risk: None,
            lighter_filter: None,
            live_markets: vec![],
        };
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn loads_stage1_and_sandbox_100u_configs() {
        let p1 = AppConfig::load(Path::new("config/stage1_probe.toml")).unwrap();
        assert!(!p1.markets.is_empty());
        let mut p2 = AppConfig::load(Path::new("config/sandbox_100u.toml")).unwrap();
        let (_, risk, _, live_mkts) = p2.require_live_sections().unwrap();
        assert_eq!(risk.total_capital_usd, Decimal::from(100));
        assert_eq!(risk.hourly_stop_loss_usd, Decimal::from_str("2.5").unwrap());
        assert_eq!(risk.daily_stop_loss_usd, Decimal::from_str("5.0").unwrap());
        assert!(risk.outside_rth_reduce_only);
        assert_eq!(live_mkts.len(), 2);
        assert_eq!(live_mkts[0].symbol, "MSTR-USD");
        assert_eq!(live_mkts[1].symbol, "NBIS-USD");
        p2.live_markets[1].symbol = "mstr-usd".into();
        assert!(p2.require_live_sections().is_err());

        let p3 = AppConfig::load(Path::new("config/live_300u.toml")).unwrap();
        let (_, risk3, _, live_mkts3) = p3.require_live_sections().unwrap();
        assert_eq!(risk3.total_capital_usd, Decimal::from(300));
        assert_eq!(live_mkts3.len(), 3);
        for path in ["config/live_300u.toml", "../config/qfex_300u.toml"] {
            let cfg = AppConfig::load(Path::new(path)).unwrap();
            let (_, _, _, markets) = cfg.require_live_sections().unwrap();
            assert_eq!(markets.len(), 3);
            assert!(markets.iter().all(|m| m.reduce_only));
        }
        assert_eq!(live_mkts3[0].symbol, "NBIS-USD");
        assert_eq!(live_mkts3[1].symbol, "AMD-USD");
        assert_eq!(live_mkts3[2].symbol, "SILVER-USD");
    }

    #[test]
    fn sqlite_db_path_isolates_by_environment() {
        let rt = RuntimeConfig {
            log_dir: PathBuf::from("data/qfex"),
            sqlite_db_name: "qfex_trading.db".to_string(),
            reconcile_interval_secs: 15,
            summary_interval_secs: 60,
            pending_order_timeout_ms: 5000,
        };
        assert_eq!(
            rt.sqlite_db_path("mainnet"),
            PathBuf::from("data/qfex/qfex_trading_mainnet.db")
        );
        assert_eq!(
            rt.sqlite_db_path("paper"),
            PathBuf::from("data/qfex/qfex_trading_paper.db")
        );
        let rt_explicit = RuntimeConfig {
            sqlite_db_name: "custom_uat.db".to_string(),
            ..rt
        };
        assert_eq!(
            rt_explicit.sqlite_db_path("uat"),
            PathBuf::from("data/qfex/custom_uat.db")
        );
    }
}
