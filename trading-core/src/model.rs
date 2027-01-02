//! Unified domain model: fixed-point order model, strict terminal state machine,
//! explicit 3-state `FeeStatus`, unified events, persistent strategy intents, and gateway/module traits.

use crate::fixed::{Bps, Fee, Price, Qty, Rate, SignedQty, Usd};
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use std::fmt;
use thiserror::Error;

/// Maximum top-of-book levels kept inline on the stack (zero heap allocation in hot path).
pub const INLINE_BOOK_LEVELS: usize = 5;

/// Supported venues (plus deterministic simulation venues).
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum Venue {
    #[default]
    Bulk,
    Lighter,
    EntropyHl,
    Ondo,
    Arcus,
    Risex,
}

impl Venue {
    pub const ALL: [Venue; 6] = [
        Venue::Bulk,
        Venue::Lighter,
        Venue::EntropyHl,
        Venue::Ondo,
        Venue::Arcus,
        Venue::Risex,
    ];

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Venue::Bulk => "bulk",
            Venue::Lighter => "lighter",
            Venue::EntropyHl => "entropy_hl",
            Venue::Ondo => "ondo",
            Venue::Arcus => "arcus",
            Venue::Risex => "risex",
        }
    }

    #[inline]
    pub const fn idx(self) -> usize {
        match self {
            Venue::Bulk => 0,
            Venue::Lighter => 1,
            Venue::EntropyHl => 2,
            Venue::Ondo => 3,
            Venue::Arcus => 4,
            Venue::Risex => 5,
        }
    }

    pub fn from_str_opt(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "bulk" => Some(Venue::Bulk),
            "lighter" => Some(Venue::Lighter),
            "entropy_hl" | "entropy" | "io" => Some(Venue::EntropyHl),
            "ondo" | "ondo_perps" | "ondoperps" => Some(Venue::Ondo),
            "arcus" => Some(Venue::Arcus),
            "risex" | "rise" => Some(Venue::Risex),
            _ => None,
        }
    }
}

/// Config-driven per-venue account execution capability and physical latency profile.
///
/// Enforces venue physical constraints (such as Lighter Standard 0-fee 300ms order/cancel delay
/// where passive ALO Maker quoting suffers severe adverse selection) uniformly across Strategy,
/// Risk, and EMS without hardcoded bypasses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct VenueAccountCapability {
    /// Whether passive post-only ALO Maker orders are allowed for risk-increasing entries/scale-ins.
    pub allow_passive_maker: bool,
    /// Whether passive post-only ALO Maker orders are allowed for reduce-only exits.
    pub allow_passive_reduce_maker: bool,
    /// Whether marketable IOC Taker orders are allowed on this account.
    pub allow_taker: bool,
    /// Fixed exchange-imposed order/cancel latency in milliseconds (e.g. 300ms on Lighter Standard).
    pub order_latency_ms: u32,
}

impl VenueAccountCapability {
    pub const fn standard_low_latency() -> Self {
        Self {
            allow_passive_maker: true,
            allow_passive_reduce_maker: true,
            allow_taker: true,
            order_latency_ms: 0,
        }
    }

    /// Lighter Standard 0-fee account profile: fixed 300ms order/cancel delay -> passive ALO banned,
    /// compliant IOC Taker path preserved (Playbook §2.1).
    pub const fn delayed_300ms_taker_only() -> Self {
        Self {
            allow_passive_maker: false,
            allow_passive_reduce_maker: false,
            allow_taker: true,
            order_latency_ms: 300,
        }
    }

    /// Fail-closed capability profile disallowing all execution (used when config parsing fails).
    pub const fn deny_all() -> Self {
        Self {
            allow_passive_maker: false,
            allow_passive_reduce_maker: false,
            allow_taker: false,
            order_latency_ms: 0,
        }
    }
}

/// Per-venue account capability table indexed by `Venue::idx()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct VenueCapabilityTable {
    entries: [VenueAccountCapability; 6],
}

impl Default for VenueCapabilityTable {
    fn default() -> Self {
        let mut entries = [VenueAccountCapability::standard_low_latency(); 6];
        // Playbook §2.1 default: Lighter Standard 0-fee account has 300ms fixed order/cancel latency.
        entries[Venue::Lighter.idx()] = VenueAccountCapability::delayed_300ms_taker_only();
        Self { entries }
    }
}

impl VenueCapabilityTable {
    /// Fail-closed table denying both passive maker and taker on all venues.
    pub const fn deny_all() -> Self {
        Self {
            entries: [VenueAccountCapability::deny_all(); 6],
        }
    }

    /// Validate physical latency safety and enabled-venue execution feasibility across all venues.
    pub fn validate_for_venues(&self, enabled_venues: &[Venue]) -> Result<(), CoreError> {
        for v in Venue::ALL {
            let cap = self.get(v);
            if cap.order_latency_ms >= 300
                && (cap.allow_passive_maker || cap.allow_passive_reduce_maker)
            {
                return Err(CoreError::InvariantViolation(format!(
                    "unsafe capability config: venue {v} has order_latency_ms={} >= 300ms with passive maker enabled",
                    cap.order_latency_ms
                )));
            }
        }
        for &v in enabled_venues {
            let cap = self.get(v);
            if !cap.allow_passive_maker && !cap.allow_taker {
                return Err(CoreError::InvariantViolation(format!(
                    "contradictory capability config: venue {v} is enabled but disallows both passive maker and taker"
                )));
            }
        }
        Ok(())
    }
    #[inline]
    pub const fn get(&self, venue: Venue) -> VenueAccountCapability {
        self.entries[venue.idx()]
    }

    #[inline]
    pub fn set(&mut self, venue: Venue, cap: VenueAccountCapability) {
        self.entries[venue.idx()] = cap;
    }

    #[inline]
    pub const fn allows_passive_maker(&self, venue: Venue) -> bool {
        self.entries[venue.idx()].allow_passive_maker
    }

    #[inline]
    pub const fn allows_passive_reduce_maker(&self, venue: Venue) -> bool {
        self.entries[venue.idx()].allow_passive_reduce_maker
    }

    #[inline]
    pub const fn allows_taker(&self, venue: Venue) -> bool {
        self.entries[venue.idx()].allow_taker
    }
}

impl fmt::Display for Venue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Default account environment slug used when legacy callers omit an explicit environment.
pub const DEFAULT_ACCOUNT_ENV: &str = "default";
/// Default account identifier used when a single-account gateway omits `account_id`.
pub const DEFAULT_ACCOUNT_ID: &str = "default";
/// Canonical separator incorporating subaccount identity into `AccountKey::account_id`.
pub const SUBACCOUNT_SEPARATOR: &str = "/sub:";
/// Default settlement/reporting currency when a venue payload omits an explicit asset code.
pub const DEFAULT_CURRENCY: &str = "USD";
/// Version identifier for deterministic funding allocation & remainder rules.
pub const FUNDING_ALLOCATION_RULE_VERSION: &str = "funding_alloc_v1";

#[inline]
pub(crate) fn default_account_env() -> String {
    DEFAULT_ACCOUNT_ENV.to_string()
}

#[inline]
pub(crate) fn default_account_id() -> String {
    DEFAULT_ACCOUNT_ID.to_string()
}

#[inline]
pub(crate) fn default_currency() -> String {
    DEFAULT_CURRENCY.to_string()
}

#[inline]
pub(crate) fn default_allocation_revision() -> u32 {
    1
}

/// Normalize an asset/currency code (trimmed uppercase; defaults to `"USD"` if empty).
#[inline]
pub fn normalize_currency(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        DEFAULT_CURRENCY.to_string()
    } else {
        trimmed.to_ascii_uppercase()
    }
}

/// Canonical account identity `(environment, venue, account_id)`.
///
/// Subaccounts are canonically incorporated into `account_id` via [`AccountKey::with_subaccount`]
/// (format: `<parent_account>/sub:<subaccount>`), guaranteeing distinct non-null SQLite primary
/// keys and uniform scoping across gateway routing, risk limits, fill/funding deduplication, and
/// backfill cursors.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize)]
pub struct AccountKey {
    pub environment: String,
    pub venue: Venue,
    pub account_id: String,
}

impl<'de> serde::Deserialize<'de> for AccountKey {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum AccountKeyWire {
            Canonical(String),
            Struct {
                #[serde(default = "default_account_env")]
                environment: String,
                venue: Venue,
                #[serde(default = "default_account_id")]
                account_id: String,
            },
        }
        match AccountKeyWire::deserialize(deserializer)? {
            AccountKeyWire::Canonical(raw) => {
                let mut parts = raw.trim().splitn(3, ':');
                let env = parts
                    .next()
                    .ok_or_else(|| serde::de::Error::custom(format!("invalid AccountKey '{raw}'")))?;
                let ven_str = parts
                    .next()
                    .ok_or_else(|| serde::de::Error::custom(format!("invalid AccountKey '{raw}'")))?;
                let aid = parts
                    .next()
                    .ok_or_else(|| serde::de::Error::custom(format!("invalid AccountKey '{raw}'")))?;
                let venue = Venue::from_str_opt(ven_str).ok_or_else(|| {
                    serde::de::Error::custom(format!("unknown venue '{ven_str}' in AccountKey '{raw}'"))
                })?;
                Ok(AccountKey::normalized(env, venue, aid))
            }
            AccountKeyWire::Struct {
                environment,
                venue,
                account_id,
            } => Ok(AccountKey::normalized(&environment, venue, &account_id)),
        }
    }
}

impl AccountKey {
    /// Construct a strictly validated `AccountKey`.
    pub fn new(
        environment: impl Into<String>,
        venue: Venue,
        account_id: impl Into<String>,
    ) -> Result<Self, CoreError> {
        let environment = environment.into();
        let account_id = account_id.into();
        if !is_canonical_id(&environment) {
            return Err(CoreError::InvariantViolation(format!(
                "invalid AccountKey environment: {environment:?}"
            )));
        }
        if !is_canonical_id(&account_id) {
            return Err(CoreError::InvariantViolation(format!(
                "invalid AccountKey account_id: {account_id:?}"
            )));
        }
        Ok(Self {
            environment,
            venue,
            account_id,
        })
    }

    /// Construct a strictly validated `AccountKey` incorporating a subaccount identifier.
    pub fn with_subaccount(
        environment: impl Into<String>,
        venue: Venue,
        parent_account_id: impl AsRef<str>,
        subaccount_id: impl AsRef<str>,
    ) -> Result<Self, CoreError> {
        let parent = parent_account_id.as_ref();
        let sub = subaccount_id.as_ref();
        if !is_canonical_id(parent) || parent.contains(SUBACCOUNT_SEPARATOR) {
            return Err(CoreError::InvariantViolation(format!(
                "invalid parent account_id: {parent:?}"
            )));
        }
        if !is_canonical_id(sub) || sub.contains(SUBACCOUNT_SEPARATOR) {
            return Err(CoreError::InvariantViolation(format!(
                "invalid subaccount_id: {sub:?}"
            )));
        }
        let composite = format!("{parent}{SUBACCOUNT_SEPARATOR}{sub}");
        Self::new(environment, venue, composite)
    }

    /// Legacy/default account key for single-account callers that do not specify an account.
    #[inline]
    pub fn legacy_default(venue: Venue) -> Self {
        Self {
            environment: DEFAULT_ACCOUNT_ENV.to_string(),
            venue,
            account_id: DEFAULT_ACCOUNT_ID.to_string(),
        }
    }

    #[inline]
    pub fn is_legacy_default(&self) -> bool {
        self.account_id == DEFAULT_ACCOUNT_ID
    }

    /// Normalize potentially blank `environment` / `account_id` strings into a canonical `AccountKey`.
    #[inline]
    pub fn normalized(environment: &str, venue: Venue, account_id: &str) -> Self {
        let env = environment.trim();
        let acct = account_id.trim();
        Self {
            environment: if env.is_empty() {
                DEFAULT_ACCOUNT_ENV.to_string()
            } else {
                env.to_string()
            },
            venue,
            account_id: if acct.is_empty() {
                DEFAULT_ACCOUNT_ID.to_string()
            } else {
                acct.to_string()
            },
        }
    }

    #[inline]
    pub fn parent_account_id(&self) -> &str {
        self.account_id
            .split_once(SUBACCOUNT_SEPARATOR)
            .map(|(p, _)| p)
            .unwrap_or(self.account_id.as_str())
    }

    #[inline]
    pub fn subaccount_id(&self) -> Option<&str> {
        self.account_id
            .split_once(SUBACCOUNT_SEPARATOR)
            .map(|(_, s)| s)
    }

    #[inline]
    pub fn storage_scope(&self) -> String {
        format!("{}:{}:{}", self.environment, self.venue, self.account_id)
    }
}

impl fmt::Display for AccountKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}:{}", self.environment, self.venue, self.account_id)
    }
}

/// Explicit per-leg execution account bindings under a `pair_id`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairLegBindings {
    pub strategy_instance_id: String,
    pub pair_id: String,
    pub long_leg_id: String,
    pub long_account: AccountKey,
    pub short_leg_id: String,
    pub short_account: AccountKey,
}

impl PairLegBindings {
    pub fn validate(&self, long_venue: Venue, short_venue: Venue) -> Result<(), CoreError> {
        if !is_canonical_id(&self.strategy_instance_id) {
            return Err(CoreError::InvariantViolation(format!(
                "invalid strategy_instance_id: {:?}",
                self.strategy_instance_id
            )));
        }
        if !is_canonical_id(&self.pair_id) {
            return Err(CoreError::InvariantViolation(format!(
                "invalid pair_id: {:?}",
                self.pair_id
            )));
        }
        if !is_canonical_id(&self.long_leg_id) || !is_canonical_id(&self.short_leg_id) {
            return Err(CoreError::InvariantViolation(
                "long_leg_id and short_leg_id must be canonical IDs".into(),
            ));
        }
        if self.long_leg_id == self.short_leg_id {
            return Err(CoreError::InvariantViolation(format!(
                "long_leg_id and short_leg_id must be distinct for pair {}",
                self.pair_id
            )));
        }
        if self.long_account.venue != long_venue {
            return Err(CoreError::InvariantViolation(format!(
                "long_account venue {} does not match pair long_venue {}",
                self.long_account.venue, long_venue
            )));
        }
        if self.short_account.venue != short_venue {
            return Err(CoreError::InvariantViolation(format!(
                "short_account venue {} does not match pair short_venue {}",
                self.short_account.venue, short_venue
            )));
        }
        Ok(())
    }
}

/// Core-enforced authorization policy mapping `strategy_instance_id -> allowed AccountKeys`.
///
/// When `enforced == false` and no explicit rules exist (default for single-strategy legacy tests),
/// registered default accounts remain usable; as soon as any authorization rule is configured or
/// `strict()` is used, every strategy request MUST match an authorized `(strategy_instance_id, AccountKey)`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountAuthorizationPolicy {
    pub enforced: bool,
    pub grants: std::collections::BTreeMap<String, std::collections::BTreeSet<AccountKey>>,
}

impl AccountAuthorizationPolicy {
    pub fn strict() -> Self {
        Self {
            enforced: true,
            grants: std::collections::BTreeMap::new(),
        }
    }

    pub fn authorize(&mut self, strategy_instance_id: impl Into<String>, account: AccountKey) {
        self.enforced = true;
        self.grants
            .entry(strategy_instance_id.into())
            .or_default()
            .insert(account);
    }

    pub fn revoke(&mut self, strategy_instance_id: &str, account: &AccountKey) {
        if let Some(set) = self.grants.get_mut(strategy_instance_id) {
            set.remove(account);
        }
    }

    pub fn is_authorized(&self, strategy_instance_id: &str, account: &AccountKey) -> bool {
        if !self.enforced {
            return true;
        }
        self.grants
            .get(strategy_instance_id)
            .is_some_and(|set| set.contains(account))
    }

    pub fn authorized_accounts_for_venue(
        &self,
        strategy_instance_id: &str,
        venue: Venue,
    ) -> Vec<AccountKey> {
        self.grants
            .get(strategy_instance_id)
            .map(|set| set.iter().filter(|k| k.venue == venue).cloned().collect())
            .unwrap_or_default()
    }
}

/// Strategy-emitted trading request carrying stable `strategy_instance_id` and optional
/// per-leg/per-account bindings to be validated by core before persisting and executing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrategyRequest {
    pub strategy_instance_id: String,
    pub intent: StrategyIntent,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub leg_bindings: Option<PairLegBindings>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_leg_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_account: Option<AccountKey>,
}

impl StrategyRequest {
    pub fn from_intent(strategy_instance_id: impl Into<String>, intent: StrategyIntent) -> Self {
        Self {
            strategy_instance_id: strategy_instance_id.into(),
            intent,
            leg_bindings: None,
            target_leg_id: None,
            target_account: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AssetCategory {
    Crypto,
    Rwa,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Side {
    Buy,
    Sell,
}

impl Side {
    #[inline]
    pub const fn opposite(self) -> Self {
        match self {
            Side::Buy => Side::Sell,
            Side::Sell => Side::Buy,
        }
    }

    #[inline]
    pub const fn sign(self) -> i64 {
        match self {
            Side::Buy => 1,
            Side::Sell => -1,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum OrderType {
    /// Post-Only Add-Liquidity-Only Maker order.
    Alo,
    /// Immediate-Or-Cancel Taker order.
    Ioc,
    /// Good-Til-Cancelled limit order.
    Gtc,
}

/// Functional role of an order within a strategy/execution lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderRole {
    EntryMaker,
    EntryTaker,
    HedgeTaker,
    CloseMaker,
    CloseTaker,
    ReduceOnly,
}

impl OrderRole {
    /// Roles that MUST ALWAYS enforce `reduce_only == true`.
    #[inline]
    pub const fn requires_reduce_only(self) -> bool {
        matches!(
            self,
            OrderRole::CloseMaker | OrderRole::CloseTaker | OrderRole::ReduceOnly
        )
    }

    /// True if the order can add new directional/notional risk.
    #[inline]
    pub const fn is_risk_increasing(self) -> bool {
        matches!(self, OrderRole::EntryMaker | OrderRole::EntryTaker)
    }

    #[inline]
    pub const fn is_maker(self) -> bool {
        matches!(self, OrderRole::EntryMaker | OrderRole::CloseMaker)
    }
}

/// Explicit three-state fee status propagated end-to-end across OMS, EMS, and Ledger.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(tag = "kind", content = "fee_raw", rename_all = "snake_case")]
pub enum FeeStatus {
    /// Fee has not yet been reported by the exchange or backfill.
    Missing,
    /// Fee was explicitly confirmed to be zero (e.g. 0-fee venue or confirmed zero in fill).
    ConfirmedZero,
    /// Fee was explicitly reported with a fixed-point USD amount (positive = paid, negative = rebate).
    Reported(Fee),
}

impl<'de> Deserialize<'de> for FeeStatus {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct FeeStatusWire {
            kind: String,
            #[serde(default)]
            fee_raw: Option<Fee>,
        }
        let wire = FeeStatusWire::deserialize(deserializer)?;
        match wire.kind.as_str() {
            "missing" => {
                if wire.fee_raw.is_some() {
                    return Err(serde::de::Error::custom(
                        "FeeStatus::Missing must not carry fee_raw",
                    ));
                }
                Ok(FeeStatus::Missing)
            }
            "confirmed_zero" => {
                if wire.fee_raw.is_some() {
                    return Err(serde::de::Error::custom(
                        "FeeStatus::ConfirmedZero must not carry fee_raw",
                    ));
                }
                Ok(FeeStatus::ConfirmedZero)
            }
            "reported" => {
                let fee = wire.fee_raw.ok_or_else(|| {
                    serde::de::Error::missing_field("fee_raw")
                })?;
                Ok(FeeStatus::Reported(fee))
            }
            other => Err(serde::de::Error::unknown_variant(
                other,
                &["missing", "confirmed_zero", "reported"],
            )),
        }
    }
}

impl FeeStatus {
    #[inline]
    pub const fn fee_usd_or_zero(self) -> Fee {
        match self {
            FeeStatus::Missing | FeeStatus::ConfirmedZero => Usd::ZERO,
            FeeStatus::Reported(v) => v,
        }
    }

    #[inline]
    pub const fn is_known(self) -> bool {
        !matches!(self, FeeStatus::Missing)
    }

    /// Merge an incoming cumulative fee status with an existing cumulative fee status.
    ///
    /// Returns `(merged_status, delta_fee_to_book, conflict_detected)`.
    /// CRITICAL: Even when a conflict is detected (e.g., fee regression or `ConfirmedZero` vs non-zero),
    /// callers MUST NOT swallow new fill quantities or skip hedge/risk handling!
    pub fn merge_cumulative(self, incoming: FeeStatus) -> (FeeStatus, Fee, bool) {
        match (self, incoming) {
            // Nothing new reported: keep existing without conflict.
            (cur, FeeStatus::Missing) => (cur, Usd::ZERO, false),
            // Transition from Missing -> known
            (FeeStatus::Missing, FeeStatus::ConfirmedZero) => {
                (FeeStatus::ConfirmedZero, Usd::ZERO, false)
            }
            (FeeStatus::Missing, FeeStatus::Reported(v)) => {
                if v.is_zero() {
                    (FeeStatus::ConfirmedZero, Usd::ZERO, false)
                } else {
                    (FeeStatus::Reported(v), v, false)
                }
            }
            // ConfirmedZero receiving another ConfirmedZero or Reported(0)
            (FeeStatus::ConfirmedZero, FeeStatus::ConfirmedZero) => {
                (FeeStatus::ConfirmedZero, Usd::ZERO, false)
            }
            (FeeStatus::ConfirmedZero, FeeStatus::Reported(v)) => {
                if v.is_zero() {
                    (FeeStatus::ConfirmedZero, Usd::ZERO, false)
                } else {
                    // Conflict: previously confirmed zero, now non-zero reported.
                    // Accept updated fee for safety (do not understate cost), but flag conflict!
                    (FeeStatus::Reported(v), v, true)
                }
            }
            // Reported(old) receiving ConfirmedZero -> regression/conflict! Keep old fee.
            (FeeStatus::Reported(old), FeeStatus::ConfirmedZero) => {
                if old.is_zero() {
                    (FeeStatus::ConfirmedZero, Usd::ZERO, false)
                } else {
                    (FeeStatus::Reported(old), Usd::ZERO, true)
                }
            }
            // Reported(old) receiving Reported(new)
            (FeeStatus::Reported(old), FeeStatus::Reported(new)) => {
                if old.is_zero() && new.is_zero() {
                    (FeeStatus::ConfirmedZero, Usd::ZERO, false)
                } else if old.is_zero() {
                    (FeeStatus::Reported(new), new, true)
                } else if new.is_zero() {
                    // Regression back to zero from non-zero cumulative fee or rebate
                    (FeeStatus::Reported(old), Usd::ZERO, true)
                } else if new == old {
                    (FeeStatus::Reported(old), Usd::ZERO, false)
                } else if (old.is_positive() && new > old) || (old.is_negative() && new < old) {
                    // Monotonic movement away from zero in the same sign:
                    // positive cumulative fee growth OR negative cumulative maker rebate growth!
                    (FeeStatus::Reported(new), new - old, false)
                } else {
                    // Move back toward zero or sign flip: keep prior cumulative value, book 0 delta, flag conflict!
                    (FeeStatus::Reported(old), Usd::ZERO, true)
                }
            }
        }
    }
}

/// Strict order lifecycle state machine.
///
/// Only the explicit whitelist `{Filled, Cancelled, Rejected, Expired}` is terminal.
/// Non-terminal states (`PendingSubmit`, `Submitted`, `Resting`, `PartiallyFilled`,
/// `PendingCancel`, `Unknown`) MUST NEVER be treated as cancelled or removed from active tracking.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderStatus {
    /// Persisted locally before sending to gateway (crash-safe pre-submit).
    PendingSubmit,
    /// Sent to gateway; awaiting resting/fill/terminal acknowledgement.
    Submitted,
    /// Confirmed live on the exchange orderbook with zero fills so far.
    Resting,
    /// Confirmed live with `0 < cum_filled_qty < qty`.
    PartiallyFilled,
    /// Cancel was requested/accepted by exchange as pending (NON-TERMINAL!).
    PendingCancel,
    /// RPC timeout / error / unconfirmed status; fate must be reconciled before assuming dead.
    Unknown,
    /// Strictly terminal: completely filled.
    Filled,
    /// Strictly terminal: confirmed cancelled by exchange (may have partial fills).
    Cancelled,
    /// Strictly terminal: explicitly rejected by exchange (0 fill).
    Rejected,
    /// Strictly terminal: expired (e.g., IOC unfilled remainder or post-only reject/expire).
    Expired,
}

impl OrderStatus {
    /// Strict terminal whitelist. `PendingCancel` and `Unknown` are NEVER terminal.
    #[inline]
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            OrderStatus::Filled
                | OrderStatus::Cancelled
                | OrderStatus::Rejected
                | OrderStatus::Expired
        )
    }

    #[inline]
    pub const fn is_active(self) -> bool {
        !self.is_terminal()
    }

    #[inline]
    pub const fn is_uncertain(self) -> bool {
        matches!(
            self,
            OrderStatus::PendingSubmit | OrderStatus::Submitted | OrderStatus::Unknown
        )
    }
}

/// Strict canonical identifier check: non-empty, <=256 bytes, no leading/trailing whitespace,
/// and no ASCII/Unicode control characters.
#[inline]
pub fn is_canonical_id(s: &str) -> bool {
    !s.is_empty() && s.len() <= 256 && s.trim() == s && !s.chars().any(char::is_control)
}

/// Unified business invariant validator for `(status, cum_filled_qty, order_qty, avg_fill_px, oid)`.
///
/// Enforced consistently across `model.rs`, `cutover.rs`, `ems.rs`, `oms.rs`, and `engine.rs`:
/// - `Filled`: `cum_filled_qty > 0`, `avg_fill_px > 0`, real non-`cid:` OID (when required),
///   and if `order_qty` is known: `cum_filled_qty == order_qty`.
/// - `PartiallyFilled`: `cum_filled_qty > 0`, `avg_fill_px > 0`, and if `order_qty` is known:
///   `cum_filled_qty < order_qty`.
/// - `Resting` / `PendingSubmit` / `Submitted` / `Rejected`: `cum_filled_qty == 0`.
/// - `Cancelled` / `Expired`: if `cum_filled_qty > 0` then `avg_fill_px > 0`, real non-`cid:` OID
///   (when required), and if `order_qty` is known: `cum_filled_qty < order_qty`.
/// - `PendingCancel`: if `cum_filled_qty > 0` then `avg_fill_px > 0`, and if `order_qty` is known:
///   `cum_filled_qty < order_qty`.
/// - `Unknown`: if `cum_filled_qty > 0` then `avg_fill_px > 0`, and if `order_qty` is known:
///   `cum_filled_qty <= order_qty`.
pub fn validate_order_status_qty(
    status: OrderStatus,
    cum_filled_qty: Qty,
    order_qty: Option<Qty>,
    avg_fill_px: Price,
    exchange_order_id: Option<&str>,
    require_real_oid_on_terminal: bool,
) -> Result<(), String> {
    if let Some(oid) = exchange_order_id {
        if !is_canonical_id(oid) {
            return Err(format!("non_canonical_exchange_order_id:{oid:?}"));
        }
    }
    if let Some(q) = order_qty {
        if !q.is_positive() {
            return Err(format!("invalid_order_qty:{q}"));
        }
        if cum_filled_qty > q {
            return Err(format!("overfill:cum={cum_filled_qty}:qty={q}"));
        }
    }
    if cum_filled_qty.is_positive() && !avg_fill_px.is_positive() {
        return Err(format!(
            "positive_fill_without_positive_price:status={status:?}:cum={cum_filled_qty}:px={avg_fill_px}"
        ));
    }
    let has_real_oid = exchange_order_id
        .is_some_and(|oid| is_canonical_id(oid) && !oid.starts_with("cid:"));
    match status {
        OrderStatus::Filled => {
            if !cum_filled_qty.is_positive() {
                return Err("zero_qty_filled".into());
            }
            if require_real_oid_on_terminal && !has_real_oid {
                return Err(format!(
                    "terminal_filled_without_real_oid:oid={exchange_order_id:?}"
                ));
            }
            if let Some(q) = order_qty {
                if cum_filled_qty != q {
                    return Err(format!(
                        "filled_qty_mismatch:cum={cum_filled_qty}:order_qty={q}"
                    ));
                }
            }
        }
        OrderStatus::PartiallyFilled => {
            if !cum_filled_qty.is_positive() {
                return Err("partially_filled_with_zero_qty".into());
            }
            if let Some(q) = order_qty {
                if cum_filled_qty >= q {
                    return Err(format!(
                        "partially_filled_not_strictly_below_qty:cum={cum_filled_qty}:order_qty={q}"
                    ));
                }
            }
        }
        OrderStatus::Resting
        | OrderStatus::PendingSubmit
        | OrderStatus::Submitted
        | OrderStatus::Rejected => {
            if cum_filled_qty.is_positive() {
                return Err(format!(
                    "non_fill_status_with_positive_qty:status={status:?}:cum={cum_filled_qty}"
                ));
            }
        }
        OrderStatus::Cancelled | OrderStatus::Expired => {
            if require_real_oid_on_terminal && !has_real_oid {
                return Err(format!(
                    "terminal_{status:?}_without_real_oid:oid={exchange_order_id:?}"
                ));
            }
            if let Some(q) = order_qty {
                if cum_filled_qty >= q {
                    return Err(format!(
                        "cancelled_or_expired_with_full_fill:status={status:?}:cum={cum_filled_qty}:order_qty={q}"
                    ));
                }
            }
        }
        OrderStatus::PendingCancel => {
            if let Some(q) = order_qty {
                if cum_filled_qty >= q {
                    return Err(format!(
                        "pending_cancel_with_full_fill:cum={cum_filled_qty}:order_qty={q}"
                    ));
                }
            }
        }
        OrderStatus::Unknown => {}
    }
    Ok(())
}

/// Anomalies intercepted by the order state machine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum OrderUpdateAnomaly {
    InvalidExecutionPrice,
    /// Reported cumulative filled quantity was strictly less than previously confirmed quantity.
    FillQtyRegression {
        prev: Qty,
        reported: Qty,
    },
    /// Reported cumulative filled quantity exceeded the order's original quantity.
    Overfill {
        order_qty: Qty,
        reported: Qty,
    },
    /// Reported exchange_order_id conflicted with an already-bound real exchange_order_id.
    OrderIdMismatch {
        expected: String,
        reported: String,
    },
    /// Reported `Filled` status while cumulative filled quantity is zero.
    ZeroQtyFilled,
    /// Reported business status contradicted cumulative filled quantity vs effective order quantity
    /// (e.g. `Filled` with `0 < cum_filled_qty < order_qty`, `PartiallyFilled` with `0` or full qty,
    /// `Resting`/`Rejected` with `cum > 0`, or `Cancelled`/`Expired` with `cum == order_qty`).
    StatusQtyContradiction {
        status: OrderStatus,
        cum_filled_qty: Qty,
        order_qty: Qty,
    },
    /// Out-of-order transition attempting to move a terminal order back to a non-terminal or conflicting terminal state.
    TerminalRollback {
        current: OrderStatus,
        reported: OrderStatus,
    },
    /// Cumulative fee status regressed or contradicted an earlier confirmed status.
    FeeConflict {
        prev: FeeStatus,
        reported: FeeStatus,
    },
}

impl OrderUpdateAnomaly {
    /// Hard anomalies block automated hedging and require immediate reconciliation.
    /// `FeeConflict` alone must NOT swallow confirmed incremental fills or block risk hedging.
    #[inline]
    pub const fn is_hard_reconcile_blocker(&self) -> bool {
        !matches!(self, OrderUpdateAnomaly::FeeConflict { .. })
    }
}

/// Original unit/precision of an exchange-reported timestamp prior to ms normalization.
/// Preserved explicitly on `OrderReport` so an exact millisecond timestamp landing on `.000`
/// is never mistaken for a second-truncated timestamp.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TimestampPrecision {
    #[default]
    Milliseconds,
    Seconds,
}

/// Unified order report ingested from Place ACK, Cancel ACK, `query_order`, or WS push.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderReport {
    pub venue: Venue,
    pub client_order_id: String,
    pub exchange_order_id: Option<String>,
    pub status: OrderStatus,
    pub cum_filled_qty: Qty,
    pub avg_fill_px: Price,
    pub fee_status: FeeStatus,
    pub ts_ms: i64,
    #[serde(default)]
    pub ts_precision: TimestampPrecision,
    pub reason: Option<String>,
}

/// Outcome of applying an `OrderReport` to a `TrackedOrder`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderApplyOutcome {
    /// Positive newly discovered filled quantity (`>= 0`).
    pub delta_fill_qty: Qty,
    /// Derived incremental execution price for `delta_fill_qty`.
    pub delta_fill_px: Price,
    /// Incremental fee to book into ledger (exact delta).
    pub delta_fee: Fee,
    /// True if order transitioned into a confirmed terminal state on this update.
    pub newly_terminal: bool,
    /// True if order remains active (non-terminal OR anomaly prevented closing).
    pub still_active: bool,
    /// Any anomalies intercepted (if non-empty, caller MUST raise a reconcile lock).
    pub anomalies: SmallVec<[OrderUpdateAnomaly; 2]>,
}

/// Canonical single-writer tracked order record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrackedOrder {
    /// Venue trade IDs are observations of cumulative order progress, not extra ledger lots.
    #[serde(default)]
    pub trade_observations: Vec<FillRecord>,
    #[serde(default)]
    pub last_execution: Option<FillRecord>,
    pub client_order_id: String,
    /// `None` if pre-submit or receiptless RPC failure; may start with `"cid:"` for receiptless venue tx.
    pub exchange_order_id: Option<String>,
    pub pair_id: String,
    /// Stable strategy instance identifier owning this order (preserved across restarts & cancel-replace).
    #[serde(default)]
    pub strategy_instance_id: String,
    /// Unique launch/run identifier of the engine boot that created this order.
    #[serde(default)]
    pub run_id: String,
    /// Canonical leg identifier within `pair_id` (preserved across cancel-replace).
    #[serde(default)]
    pub leg_id: String,
    /// Execution environment slug scoping this order's execution account.
    #[serde(default = "default_account_env")]
    pub environment: String,
    /// Canonical account identifier (incorporating subaccount when present).
    #[serde(default = "default_account_id")]
    pub account_id: String,
    /// Persisted intent identifier created atomically before order submission.
    #[serde(default)]
    pub intent_id: Option<String>,
    /// Original `client_order_id` if this order was created by cancel-and-replace.
    #[serde(default)]
    pub replaced_from_client_order_id: Option<String>,
    pub venue: Venue,
    pub symbol: String,
    pub side: Side,
    pub order_type: OrderType,
    pub role: OrderRole,
    pub reduce_only: bool,
    pub price: Price,
    pub qty: Qty,
    pub status: OrderStatus,
    pub cum_filled_qty: Qty,
    pub cum_filled_notional: Usd,
    /// Last exchange-reported cumulative VWAP average fill price (tracked separately from booked cost basis).
    #[serde(default)]
    pub last_reported_avg_px: Price,
    /// Cumulative fill quantity confirmed by exact individual trade observations (`trade_observations`).
    #[serde(default)]
    pub confirmed_trade_qty: Qty,
    /// Exact cumulative notional confirmed by `trade_observations` (strictly separated from estimated VWAP cost).
    #[serde(default)]
    pub confirmed_trade_notional: Usd,
    /// True while booked cost basis relies on rounded cumulative `avg_fill_px` reports awaiting trade confirmation.
    #[serde(default)]
    pub cost_estimated: bool,
    pub hedged_qty: Qty,
    pub fee_status: FeeStatus,
    /// Cumulative filled quantity explicitly covered by a known fee status (`ConfirmedZero` / `Reported`).
    #[serde(default)]
    pub fee_covered_qty: Qty,
    /// True ONLY when terminal AND `fee_status.is_known()` AND `fee_covered_qty >= cum_filled_qty`.
    pub fee_complete: bool,
    /// Pair exit generation at order creation (isolates old CIDs from re-opened pairs).
    #[serde(default)]
    pub order_epoch: u64,
    /// True once a pair-level close/exit intent cancelled or superseded this order; any late fill MUST ONLY reduce risk!
    #[serde(default)]
    pub cancelled_for_exit: bool,
    pub cancel_requested: bool,
    /// Consecutive clean dual-source verification rounds after `not_found` (reset to 0 on ANY live evidence!).
    pub cancel_not_found_clean_rounds: u8,
    pub cancel_attempts: u32,
    pub cancel_backoff_until_ms: i64,
    /// Latest timestamp of an accepted non-trade order report (`OrderReport.ts_ms`) for monotonic staleness defense.
    #[serde(default)]
    pub last_report_ts_ms: i64,
    /// Latest timestamp of a dispatched cancel attempt (rejects pre-attempt stale query/push evidence).
    #[serde(default)]
    pub last_cancel_attempt_ms: i64,
    pub created_ms: i64,
    pub updated_ms: i64,
}

impl TrackedOrder {
    /// Construct a new pre-submit order enforcing role/reduce_only invariants.
    #[allow(clippy::too_many_arguments)]
    pub fn new_pending(
        client_order_id: String,
        pair_id: String,
        venue: Venue,
        symbol: String,
        side: Side,
        order_type: OrderType,
        role: OrderRole,
        reduce_only: bool,
        price: Price,
        qty: Qty,
        now_ms: i64,
    ) -> Result<Self, CoreError> {
        if role.requires_reduce_only() && !reduce_only {
            return Err(CoreError::InvariantViolation(format!(
                "order role {role:?} requires reduce_only=true"
            )));
        }
        if qty.is_zero() {
            return Err(CoreError::InvariantViolation(
                "order qty must be strictly positive".into(),
            ));
        }
        if !price.is_positive()
            || client_order_id.trim().is_empty()
            || pair_id.trim().is_empty()
            || symbol.trim().is_empty()
            || role.requires_reduce_only() != reduce_only
        {
            return Err(CoreError::InvariantViolation(
                "invalid order identity, limit or role".into(),
            ));
        }
        Ok(Self {
            last_execution: None,
            trade_observations: Vec::new(),
            client_order_id,
            exchange_order_id: None,
            pair_id,
            strategy_instance_id: String::new(),
            run_id: String::new(),
            leg_id: String::new(),
            environment: DEFAULT_ACCOUNT_ENV.to_string(),
            account_id: DEFAULT_ACCOUNT_ID.to_string(),
            intent_id: None,
            replaced_from_client_order_id: None,
            venue,
            symbol,
            side,
            order_type,
            role,
            reduce_only,
            price,
            qty,
            status: OrderStatus::PendingSubmit,
            cum_filled_qty: Qty::ZERO,
            cum_filled_notional: Usd::ZERO,
            last_reported_avg_px: Price::ZERO,
            confirmed_trade_qty: Qty::ZERO,
            confirmed_trade_notional: Usd::ZERO,
            cost_estimated: false,
            hedged_qty: Qty::ZERO,
            fee_status: FeeStatus::Missing,
            fee_covered_qty: Qty::ZERO,
            fee_complete: false,
            order_epoch: 0,
            cancelled_for_exit: false,
            cancel_requested: false,
            cancel_not_found_clean_rounds: 0,
            cancel_attempts: 0,
            cancel_backoff_until_ms: 0,
            last_report_ts_ms: 0,
            last_cancel_attempt_ms: 0,
            created_ms: now_ms,
            updated_ms: now_ms,
        })
    }

    #[inline]
    pub fn account_key(&self) -> AccountKey {
        AccountKey::normalized(&self.environment, self.venue, &self.account_id)
    }

    pub fn with_ownership(
        mut self,
        strategy_instance_id: impl Into<String>,
        run_id: impl Into<String>,
        leg_id: impl Into<String>,
        account_key: &AccountKey,
        intent_id: Option<String>,
    ) -> Self {
        self.strategy_instance_id = strategy_instance_id.into();
        self.run_id = run_id.into();
        self.leg_id = leg_id.into();
        self.environment = account_key.environment.clone();
        self.account_id = account_key.account_id.clone();
        self.intent_id = intent_id;
        self
    }

    #[inline]
    pub const fn remaining_qty(&self) -> Qty {
        self.qty.saturating_sub(self.cum_filled_qty)
    }

    #[inline]
    pub const fn unhedged_filled_qty(&self) -> Qty {
        self.cum_filled_qty.saturating_sub(self.hedged_qty)
    }

    #[inline]
    pub fn is_receiptless(&self) -> bool {
        match &self.exchange_order_id {
            None => true,
            Some(id) => id.trim().is_empty() || id.starts_with("cid:"),
        }
    }

    /// Infer conservative reporting price quantum (in `Price` raw 1e-8 units) from reported prices
    /// and order limit, accounting for both coarse decimal tick rounding and 5-significant-figure formatting.
    fn infer_reporting_quantum(prev_px: Price, new_px: Price, limit_px: Price) -> i64 {
        const DECIMAL_STEPS: [i64; 9] = [
            100_000_000, // 1.0
            10_000_000,  // 0.1
            1_000_000,   // 0.01
            100_000,     // 0.001
            10_000,      // 0.0001
            1_000,       // 0.00001
            100,         // 0.000001
            10,          // 0.0000001
            1,           // 0.00000001
        ];
        // Cap decimal quantum at 2% of `new_px` so e.g. `$1.00` never gets a `$1.00` quantum.
        let max_quantum = (new_px.raw() / 50).max(1);
        let mut decimal_q = 1i64;
        for &step in &DECIMAL_STEPS {
            if step > max_quantum {
                continue;
            }
            let prev_ok = !prev_px.is_positive() || prev_px.raw() % step == 0;
            let new_ok = new_px.raw() % step == 0;
            let lim_ok = !limit_px.is_positive() || limit_px.raw() % step == 0;
            if prev_ok && new_ok && lim_ok {
                decimal_q = step;
                break;
            }
        }
        // Also cover 5-sig-fig exchange formatting (e.g. 100.04 -> quantum 0.01) + 2.5bp VWAP drift.
        let mut sig5_q = 1i64;
        let mut threshold = 10_000i64;
        while threshold <= new_px.raw() && sig5_q < max_quantum {
            sig5_q = sig5_q.saturating_mul(10);
            if let Some(next) = threshold.checked_mul(10) {
                threshold = next;
            } else {
                break;
            }
        }
        let bps_tol = (new_px.raw() / 4_000).max(1); // 2.5 bps
        decimal_q.max(sig5_q).max(bps_tol).min(max_quantum)
    }

    /// Idempotently reconcile booked order cost basis from exact individual `trade_observations`
    /// once they cover `cum_filled_qty`. Strictly separates quantity accounting from cost correction
    /// (never mutates `cum_filled_qty`). Returns `Some(notional_delta)` if cost basis was corrected.
    pub fn reconcile_confirmed_trade_cost(&mut self) -> Option<Usd> {
        self.reconcile_confirmed_trade_cost_detailed().1
    }

    /// Detailed variant returning `(trades_complete, Option<notional_delta>)` where `trades_complete`
    /// is `true` whenever confirmed per-trade fills cover `cum_filled_qty` — EVEN when
    /// `notional_delta == 0` — so FIFO lot reconstruction and per-trade fee updates always run.
    pub fn reconcile_confirmed_trade_cost_detailed(&mut self) -> (bool, Option<Usd>) {
        if self.trade_observations.is_empty() || self.cum_filled_qty.is_zero() {
            return (false, None);
        }
        let mut t_qty = Qty::ZERO;
        let mut t_notional = Usd::ZERO;
        for t in &self.trade_observations {
            t_qty = t_qty.saturating_add(t.qty);
            t_notional += t.price.mul_qty(t.qty);
        }
        self.confirmed_trade_qty = t_qty;
        self.confirmed_trade_notional = t_notional;
        if t_qty == self.cum_filled_qty {
            let delta = t_notional - self.cum_filled_notional;
            self.cum_filled_notional = t_notional;
            self.cost_estimated = false;
            let delta_opt = if delta.is_zero() { None } else { Some(delta) };
            return (true, delta_opt);
        }
        (false, None)
    }

    /// Unified strict state-machine transition for Place ACK, Cancel ACK, Poll, and WS updates.
    pub fn apply_report(&mut self, report: &OrderReport) -> OrderApplyOutcome {
        let mut anomalies: SmallVec<[OrderUpdateAnomaly; 2]> = SmallVec::new();
        let was_terminal = self.status.is_terminal();

        // 0. Identity check: if already bound to a real non-cid OID, reject conflicting real OID!
        if let Some(ref incoming_oid) = report.exchange_order_id {
            if !incoming_oid.trim().is_empty() && !incoming_oid.starts_with("cid:") {
                if let Some(ref existing_oid) = self.exchange_order_id {
                    if !existing_oid.trim().is_empty()
                        && !existing_oid.starts_with("cid:")
                        && existing_oid != incoming_oid
                    {
                        anomalies.push(OrderUpdateAnomaly::OrderIdMismatch {
                            expected: existing_oid.clone(),
                            reported: incoming_oid.clone(),
                        });
                        return OrderApplyOutcome {
                            delta_fill_qty: Qty::ZERO,
                            delta_fill_px: self.price,
                            delta_fee: Usd::ZERO,
                            newly_terminal: false,
                            still_active: self.status.is_active(),
                            anomalies,
                        };
                    }
                }
            }
        }

        // Bind real exchange_order_id when discovered (upgrade from None or cid:).
        if let Some(ref oid) = report.exchange_order_id {
            if !oid.trim().is_empty() {
                let should_upgrade = match &self.exchange_order_id {
                    None => true,
                    Some(cur) => {
                        cur.trim().is_empty()
                            || (cur.starts_with("cid:") && !oid.starts_with("cid:"))
                    }
                };
                if should_upgrade {
                    self.exchange_order_id = Some(oid.clone());
                }
            }
        }

        // 1. Check fill quantity bounds & monotonicity (never accept regressing or overfilling reports).
        let mut delta_fill_qty = Qty::ZERO;
        let mut delta_fill_px = self.price;
        let mut fill_invalid = false;

        if report.cum_filled_qty > self.qty {
            fill_invalid = true;
            anomalies.push(OrderUpdateAnomaly::Overfill {
                order_qty: self.qty,
                reported: report.cum_filled_qty,
            });
        } else if report.cum_filled_qty < self.cum_filled_qty {
            fill_invalid = true;
            anomalies.push(OrderUpdateAnomaly::FillQtyRegression {
                prev: self.cum_filled_qty,
                reported: report.cum_filled_qty,
            });
        } else if report.cum_filled_qty > self.cum_filled_qty {
            if !report.avg_fill_px.is_positive() {
                anomalies.push(OrderUpdateAnomaly::InvalidExecutionPrice);
                return OrderApplyOutcome {
                    delta_fill_qty: Qty::ZERO,
                    delta_fill_px: self.price,
                    delta_fee: Usd::ZERO,
                    newly_terminal: false,
                    still_active: self.status.is_active(),
                    anomalies,
                };
            }
            delta_fill_qty = report.cum_filled_qty.saturating_sub(self.cum_filled_qty);
            let prev_qty = self.cum_filled_qty;
            let new_qty = report.cum_filled_qty;
            let effective_avg_px = report.avg_fill_px;
            let prev_avg_px = if self.last_reported_avg_px.is_positive() {
                self.last_reported_avg_px
            } else {
                self.cum_filled_notional
                    .div_qty_to_price(prev_qty)
                    .unwrap_or(effective_avg_px)
            };

            // Derive conservative price-reporting quantum covering both positive & negative rounding/truncation.
            let eps_raw = Self::infer_reporting_quantum(prev_avg_px, effective_avg_px, self.price);
            let eps_px = Price::from_raw(eps_raw).unwrap_or(Price::ZERO);

            // Check directional limit bound on reported cumulative `avg_fill_px` (Buy <= limit + eps, Sell >= limit - eps).
            let avg_violates_limit = match self.side {
                Side::Buy => effective_avg_px.raw() > self.price.raw().saturating_add(eps_raw),
                Side::Sell => effective_avg_px.raw().saturating_add(eps_raw) < self.price.raw(),
            };
            if avg_violates_limit {
                anomalies.push(OrderUpdateAnomaly::InvalidExecutionPrice);
                return OrderApplyOutcome {
                    delta_fill_qty: Qty::ZERO,
                    delta_fill_px: self.price,
                    delta_fee: Usd::ZERO,
                    newly_terminal: false,
                    still_active: self.status.is_active(),
                    anomalies,
                };
            }

            // Compute exact feasible cumulative notional intervals [N_1_min, N_1_max] and [N_2_min, N_2_max]
            // under directional limit bounds + reporting quantum, then intersect [N_2 - N_1] with valid
            // incremental execution notional for `delta_fill_qty`.
            let (n1_min, n1_max) = if prev_qty.is_zero() {
                (Usd::ZERO, Usd::ZERO)
            } else {
                let p1_lo = match self.side {
                    Side::Buy => Price::from_raw(prev_avg_px.raw().saturating_sub(eps_raw).max(1))
                        .unwrap_or(Price::ZERO),
                    Side::Sell => Price::from_raw(
                        prev_avg_px
                            .raw()
                            .saturating_sub(eps_raw)
                            .max(self.price.raw()),
                    )
                    .unwrap_or(self.price),
                };
                let p1_hi = match self.side {
                    Side::Buy => Price::from_raw(
                        prev_avg_px
                            .raw()
                            .saturating_add(eps_raw)
                            .min(self.price.raw()),
                    )
                    .unwrap_or(self.price),
                    Side::Sell => Price::from_raw(prev_avg_px.raw().saturating_add(eps_raw))
                        .unwrap_or(prev_avg_px),
                };
                let (lo_px, hi_px) = if p1_lo <= p1_hi {
                    (p1_lo, p1_hi)
                } else {
                    (p1_hi, p1_lo)
                };
                (lo_px.mul_qty(prev_qty), hi_px.mul_qty(prev_qty))
            };

            let p2_lo = match self.side {
                Side::Buy => Price::from_raw(effective_avg_px.raw().saturating_sub(eps_raw).max(1))
                    .unwrap_or(Price::ZERO),
                Side::Sell => Price::from_raw(
                    effective_avg_px
                        .raw()
                        .saturating_sub(eps_raw)
                        .max(self.price.raw()),
                )
                .unwrap_or(self.price),
            };
            let p2_hi = match self.side {
                Side::Buy => Price::from_raw(
                    effective_avg_px
                        .raw()
                        .saturating_add(eps_raw)
                        .min(self.price.raw()),
                )
                .unwrap_or(self.price),
                Side::Sell => Price::from_raw(effective_avg_px.raw().saturating_add(eps_raw))
                    .unwrap_or(effective_avg_px),
            };
            let (p2_lo, p2_hi) = if p2_lo <= p2_hi {
                (p2_lo, p2_hi)
            } else {
                (p2_hi, p2_lo)
            };
            let n2_min = p2_lo.mul_qty(new_qty);
            let n2_max = p2_hi.mul_qty(new_qty);

            // Feasible incremental notional interval: [n2_min - n1_max, n2_max - n1_min].
            let dn_lo = n2_min - n1_max;
            let dn_hi = n2_max - n1_min;

            // Valid incremental notional under order limit price:
            // Buy: (0, delta_qty * limit_px]; Sell: [delta_qty * limit_px, +inf).
            let limit_delta_notional = self.price.mul_qty(delta_fill_qty);
            let feasible = match self.side {
                Side::Buy => dn_hi.raw() > 0 && dn_lo <= limit_delta_notional,
                Side::Sell => dn_hi >= limit_delta_notional,
            };
            if !feasible {
                anomalies.push(OrderUpdateAnomaly::InvalidExecutionPrice);
                return OrderApplyOutcome {
                    delta_fill_qty: Qty::ZERO,
                    delta_fill_px: self.price,
                    delta_fee: Usd::ZERO,
                    newly_terminal: false,
                    still_active: self.status.is_active(),
                    anomalies,
                };
            }

            // Compute unbiased, limit-respecting incremental execution price.
            // Never let tiny-delta VWAP rounding noise invent out-of-limit or negative fill prices!
            let raw_prev_notional = if prev_qty.is_zero() {
                Usd::ZERO
            } else {
                prev_avg_px.mul_qty(prev_qty)
            };
            let raw_cum_notional = effective_avg_px.mul_qty(new_qty);
            let clamped_avg = match self.side {
                Side::Buy => effective_avg_px.min(self.price),
                Side::Sell => effective_avg_px.max(self.price),
            };

            let mut used_estimate = !prev_qty.is_zero();
            let derived_px = if prev_qty.is_zero() {
                used_estimate = false;
                clamped_avg
            } else if raw_cum_notional > raw_prev_notional {
                let raw_delta_notional = raw_cum_notional - raw_prev_notional;
                match raw_delta_notional.div_qty_to_price(delta_fill_qty) {
                    Some(px) if px.is_positive() => {
                        let within_limit = match self.side {
                            Side::Buy => px <= self.price,
                            Side::Sell => px >= self.price,
                        };
                        // Also guard against positive/negative VWAP rounding amplification when
                        // `new_qty * eps / delta_qty` dominates `delta_px` (e.g. 1000@100 -> 1000.1@100.01).
                        let rounding_noise_px = eps_px
                            .mul_qty(new_qty)
                            .div_qty_to_price(delta_fill_qty)
                            .unwrap_or(Price::ZERO);
                        let amplification_excessive =
                            rounding_noise_px.raw() > effective_avg_px.raw() / 20;
                        if within_limit && !amplification_excessive {
                            px
                        } else {
                            used_estimate = true;
                            clamped_avg
                        }
                    }
                    _ => {
                        used_estimate = true;
                        clamped_avg
                    }
                }
            } else {
                // Negative or zero raw VWAP delta within rounding interval (e.g. coarse tick rounding):
                // preserve exact delta_fill_qty and use limit-respecting reported avg price!
                used_estimate = true;
                clamped_avg
            };

            delta_fill_px = derived_px;
            self.cum_filled_qty = new_qty;
            self.last_reported_avg_px = effective_avg_px;
            // Book exact sum of incremental execution lots so order & position notionals never drift;
            // individual trade observations will idempotently reconcile exact cost when available.
            self.cum_filled_notional += delta_fill_px.mul_qty(delta_fill_qty);
            if used_estimate || self.confirmed_trade_qty < self.cum_filled_qty {
                self.cost_estimated = true;
            }
            // Live fill evidence immediately resets not_found clean rounds!
            self.cancel_not_found_clean_rounds = 0;
        }

        // 2. Merge fee status (CRITICAL: fee conflict MUST NOT swallow delta_fill_qty!).
        // Only apply fee updates if fill itself was not rejected as invalid/overfill.
        let mut delta_fee = Usd::ZERO;
        if !fill_invalid {
            let prev_fee = self.fee_status;
            // A second source covering exactly the same executions is not
            // an incremental bill. Keep the confirmed amount until reconciled.
            let (merged_fee, df, fee_conflict) = if self.fee_covered_qty == self.cum_filled_qty
                && prev_fee.is_known()
                && report.fee_status.is_known()
                && prev_fee.fee_usd_or_zero() != report.fee_status.fee_usd_or_zero()
            {
                (prev_fee, Usd::ZERO, true)
            } else if self.fee_covered_qty < self.cum_filled_qty
                && prev_fee == FeeStatus::ConfirmedZero
            {
                FeeStatus::Missing.merge_cumulative(report.fee_status)
            } else {
                prev_fee.merge_cumulative(report.fee_status)
            };
            self.fee_status = merged_fee;
            delta_fee = df;
            if report.fee_status.is_known() && !fee_conflict {
                self.fee_covered_qty = self.fee_covered_qty.max(self.cum_filled_qty);
            }
            if fee_conflict {
                anomalies.push(OrderUpdateAnomaly::FeeConflict {
                    prev: prev_fee,
                    reported: report.fee_status,
                });
            }
        }

        // 3. Intercept zero-qty Filled AND unified business status/qty contradictions!
        //    CRITICAL P0-2: If an order of qty 1.0 reports `Filled` with `0 < cum_filled_qty < 1.0`,
        //    Step 1 above ALREADY safely booked the credible partial increment (`delta_fill_qty`)
        //    idempotently; here we MUST refuse terminal `Filled`, record `StatusQtyContradiction`,
        //    and transition the live order to `OrderStatus::Unknown` so remaining_qty stays tracked!
        let zero_qty_filled = report.status == OrderStatus::Filled && self.cum_filled_qty.is_zero();
        if zero_qty_filled {
            anomalies.push(OrderUpdateAnomaly::ZeroQtyFilled);
        }

        let status_qty_contradiction = if !was_terminal && !fill_invalid && !zero_qty_filled {
            match report.status {
                OrderStatus::Filled => self.cum_filled_qty != self.qty,
                OrderStatus::PartiallyFilled => {
                    self.cum_filled_qty.is_zero() || self.cum_filled_qty >= self.qty
                }
                OrderStatus::Resting
                | OrderStatus::PendingSubmit
                | OrderStatus::Submitted
                | OrderStatus::Rejected => self.cum_filled_qty.is_positive(),
                OrderStatus::Cancelled | OrderStatus::Expired | OrderStatus::PendingCancel => {
                    self.cum_filled_qty >= self.qty
                }
                OrderStatus::Unknown => false,
            }
        } else {
            false
        };
        if status_qty_contradiction {
            anomalies.push(OrderUpdateAnomaly::StatusQtyContradiction {
                status: report.status,
                cum_filled_qty: self.cum_filled_qty,
                order_qty: self.qty,
            });
        }

        // 4. Intercept terminal rollback / conflicting terminal status.
        let terminal_rollback = if was_terminal {
            report.status != self.status
        } else {
            false
        };
        if terminal_rollback {
            anomalies.push(OrderUpdateAnomaly::TerminalRollback {
                current: self.status,
                reported: report.status,
            });
        }

        // 5. Reset not_found clean counter on ANY valid live-order evidence.
        if !status_qty_contradiction
            && matches!(
                report.status,
                OrderStatus::Resting | OrderStatus::PartiallyFilled | OrderStatus::PendingCancel
            )
        {
            self.cancel_not_found_clean_rounds = 0;
        }

        // 6. Advance order status ONLY if safe (block closing on fill regression/overfill,
        //    zero-qty Filled, or status/qty contradiction; contradictory partial/full reports
        //    force non-terminal `OrderStatus::Unknown` so remaining exposure stays tracked!).
        if !was_terminal && !fill_invalid && !zero_qty_filled {
            if status_qty_contradiction {
                self.status = OrderStatus::Unknown;
            } else {
                let allow_status_transition = !matches!(
                    (self.status, report.status),
                    (OrderStatus::PendingCancel, OrderStatus::Submitted)
                        | (_, OrderStatus::PendingSubmit)
                );
                if allow_status_transition {
                    self.status = report.status;
                }
            }
        }

        // Fee is complete ONLY when terminal AND fee is known AND full filled qty is fee-covered!
        self.fee_complete = self.status.is_terminal()
            && self.fee_status.is_known()
            && self.fee_covered_qty >= self.cum_filled_qty;

        if report.ts_ms > self.updated_ms {
            self.updated_ms = report.ts_ms;
        }

        let newly_terminal = !was_terminal && self.status.is_terminal();
        let still_active = self.status.is_active();

        OrderApplyOutcome {
            delta_fill_qty,
            delta_fill_px,
            delta_fee,
            newly_terminal,
            still_active,
            anomalies,
        }
    }
}

/// Top-of-book L2 level.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookLevel {
    pub price: Price,
    pub qty: Qty,
}

/// Fixed-point L2 book snapshot with inline stack-allocated levels.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookSnapshot {
    pub venue: Venue,
    pub symbol: String,
    pub bids: SmallVec<[BookLevel; INLINE_BOOK_LEVELS]>,
    pub asks: SmallVec<[BookLevel; INLINE_BOOK_LEVELS]>,
    pub recv_ms: i64,
    pub seq: u64,
}

impl BookSnapshot {
    #[inline]
    pub fn best_bid(&self) -> Option<Price> {
        self.bids
            .first()
            .filter(|l| l.qty.is_positive())
            .map(|l| l.price)
            .filter(|p| p.is_positive())
    }

    #[inline]
    pub fn best_ask(&self) -> Option<Price> {
        self.asks
            .first()
            .filter(|l| l.qty.is_positive())
            .map(|l| l.price)
            .filter(|p| p.is_positive())
    }

    #[inline]
    pub fn mid(&self) -> Option<Price> {
        let bid = self.best_bid()?;
        let ask = self.best_ask()?;
        if ask < bid {
            return None;
        }
        Some(Price::midpoint(bid, ask))
    }

    #[inline]
    pub fn spread_bps(&self) -> Option<Bps> {
        let bid = self.best_bid()?;
        let ask = self.best_ask()?;
        let mid = self.mid()?;
        let diff = ask.bps_diff_from(bid)?;
        // exact spread vs mid
        let _ = mid;
        Some(diff)
    }

    /// Top-5 USD liquidity sum on the bid or ask side (capped strictly to `INLINE_BOOK_LEVELS`).
    pub fn side_depth_usd(&self, side: Side) -> Usd {
        let levels = match side {
            Side::Buy => &self.asks,
            Side::Sell => &self.bids,
        };
        let mut total = Usd::ZERO;
        for lvl in levels.iter().take(INLINE_BOOK_LEVELS) {
            total += lvl.price.mul_qty(lvl.qty);
        }
        total
    }

    /// Estimate VWAP price for taking `qty` on the given `side` (`Buy` walks asks, `Sell` walks bids).
    pub fn vwap_for_qty(&self, side: Side, qty: Qty) -> Option<Price> {
        if qty.is_zero() {
            return None;
        }
        let levels = match side {
            Side::Buy => &self.asks,
            Side::Sell => &self.bids,
        };
        let mut remaining = qty;
        let mut notional = Usd::ZERO;
        for lvl in levels {
            let take = remaining.min(lvl.qty);
            notional += lvl.price.mul_qty(take);
            remaining = remaining.saturating_sub(take);
            if remaining.is_zero() {
                break;
            }
        }
        if !remaining.is_zero() {
            return None;
        }
        notional.div_qty_to_price(qty)
    }
}

/// Funding rate, mark/index price, and contract metadata snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FundingSnapshot {
    pub venue: Venue,
    pub symbol: String,
    pub category: AssetCategory,
    pub rate_1h: Rate,
    pub mark_px: Price,
    pub index_px: Price,
    pub tick_size: Price,
    pub step_size: Qty,
    pub min_qty: Qty,
    pub min_notional: Usd,
    pub recv_ms: i64,
    pub seq: u64,
}

/// Individual trade fill record for Ledger deduplication & FIFO PnL.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FillRecord {
    #[serde(default = "default_account_env")]
    pub environment: String,
    pub venue: Venue,
    #[serde(default = "default_account_id")]
    pub account_id: String,
    pub fill_id: String,
    pub client_order_id: Option<String>,
    pub exchange_order_id: Option<String>,
    pub pair_id: Option<String>,
    pub symbol: String,
    pub side: Side,
    pub qty: Qty,
    pub price: Price,
    pub fee_status: FeeStatus,
    /// Exchange settlement / execution timestamp.
    pub settle_ts_ms: i64,
    /// Local ingestion / backfill timestamp (strictly separated from `settle_ts_ms`).
    pub backfill_ts_ms: i64,
}

pub(crate) fn normalize_id(id: &mut Option<String>) {
    if id.as_ref().is_some_and(|x| x.trim().is_empty()) {
        *id = None;
    }
}
impl FillRecord {
    #[inline]
    pub fn account_key(&self) -> AccountKey {
        AccountKey::normalized(&self.environment, self.venue, &self.account_id)
    }

    pub fn with_account(mut self, account: &AccountKey) -> Self {
        self.environment = account.environment.clone();
        self.venue = account.venue;
        self.account_id = account.account_id.clone();
        self
    }

    pub(crate) fn normalize_ids(&mut self) {
        if self.environment.trim().is_empty() {
            self.environment = DEFAULT_ACCOUNT_ENV.to_string();
        }
        if self.account_id.trim().is_empty() {
            self.account_id = DEFAULT_ACCOUNT_ID.to_string();
        }
        normalize_id(&mut self.client_order_id);
        normalize_id(&mut self.exchange_order_id);
        normalize_id(&mut self.pair_id);
    }
}
impl TrackedOrder {
    pub(crate) fn normalize_ids(&mut self) -> Result<(), CoreError> {
        if self.client_order_id.trim().is_empty() {
            return Err(CoreError::InvariantViolation("blank order CID".into()));
        }
        if self.environment.trim().is_empty() {
            self.environment = DEFAULT_ACCOUNT_ENV.to_string();
        }
        if self.account_id.trim().is_empty() {
            self.account_id = DEFAULT_ACCOUNT_ID.to_string();
        }
        normalize_id(&mut self.exchange_order_id);
        normalize_id(&mut self.intent_id);
        normalize_id(&mut self.replaced_from_client_order_id);
        for f in self
            .trade_observations
            .iter_mut()
            .chain(self.last_execution.iter_mut())
        {
            f.normalize_ids();
        }
        Ok(())
    }
}
/// Paginated fills response from `VenueGateway::fetch_fills_page`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FillPage {
    /// Explicit continuation proof. Even terminal pages carry a durable resume token.
    pub has_more: bool,
    pub fills: Vec<FillRecord>,
    pub next_cursor: Option<String>,
    /// True if exchange omitted required fields or returned a truncated/malformed record.
    pub has_missing_fields: bool,
}

impl FillPage {
    #[inline]
    pub fn has_more(&self) -> bool {
        self.has_more
    }
}

/// Paginated funding settlements response from `VenueGateway::fetch_funding_settlements_page`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FundingSettlementPage {
    pub has_more: bool,
    pub settlements: Vec<FundingSettlement>,
    pub next_cursor: Option<String>,
    pub has_missing_fields: bool,
    /// Optional raw exchange vouchers paired with `settlements` by `settlement_id`.
    #[serde(default)]
    pub vouchers: Vec<FundingVoucher>,
}

/// Separate request, response, and exchange clock timestamps for an observed account snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotTiming {
    pub request_ts_ms: i64,
    pub response_ts_ms: i64,
    pub exchange_ts_ms: i64,
}

/// Live account snapshot paired with explicit local request/response and exchange timestamps.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotObservation {
    pub snapshot: AccountSnapshot,
    pub request_ts_ms: i64,
    pub response_ts_ms: i64,
    pub exchange_ts_ms: i64,
}

impl SnapshotObservation {
    #[inline]
    pub const fn timing(&self) -> SnapshotTiming {
        SnapshotTiming {
            request_ts_ms: self.request_ts_ms,
            response_ts_ms: self.response_ts_ms,
            exchange_ts_ms: self.exchange_ts_ms,
        }
    }
}

/// Validate a `SnapshotObservation` using separated request, response, and exchange timestamps.
///
/// - Normal slow network responses (`request_ts_ms <= exchange_ts_ms <= response_ts_ms` with
///   `response_ts_ms - exchange_ts_ms <= max_age_ms`) are accepted instead of falsely rejected
///   against the earlier tick-start clock.
/// - Genuinely stale snapshots (`response_ts_ms - exchange_ts_ms > max_age_ms`) are rejected.
/// - Future exchange clock skew (`exchange_ts_ms > response_ts_ms`) is rejected fail-closed.
pub fn validate_snapshot_observation(
    expected_venue: Venue,
    obs: &SnapshotObservation,
    max_age_ms: i64,
) -> Result<(), String> {
    if obs.snapshot.venue != expected_venue {
        return Err(format!(
            "stale snapshot venue_mismatch:expected={expected_venue}:got={}",
            obs.snapshot.venue
        ));
    }
    if obs.exchange_ts_ms <= 0 || obs.response_ts_ms < obs.request_ts_ms {
        return Err(format!(
            "stale snapshot invalid_clock:req_ts={}:resp_ts={}:exch_ts={}",
            obs.request_ts_ms, obs.response_ts_ms, obs.exchange_ts_ms
        ));
    }
    if obs.exchange_ts_ms > obs.response_ts_ms {
        return Err(format!(
            "future_snapshot_clock_skew:stale snapshot:req_ts={}:resp_ts={}:exch_ts={}",
            obs.request_ts_ms, obs.response_ts_ms, obs.exchange_ts_ms
        ));
    }
    let age_ms = obs.response_ts_ms.saturating_sub(obs.exchange_ts_ms);
    if age_ms > max_age_ms {
        return Err(format!(
            "stale snapshot:req_ts={}:resp_ts={}:exch_ts={}:age_ms={age_ms}:max_age_ms={max_age_ms}",
            obs.request_ts_ms, obs.response_ts_ms, obs.exchange_ts_ms
        ));
    }
    Ok(())
}

/// Funding settlement event for exact deduplicated cashflow accounting.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FundingSettlement {
    #[serde(default = "default_account_env")]
    pub environment: String,
    pub venue: Venue,
    #[serde(default = "default_account_id")]
    pub account_id: String,
    pub settlement_id: String,
    pub pair_id: Option<String>,
    pub symbol: String,
    pub amount_usd: Usd,
    pub settle_ts_ms: i64,
}

impl FundingSettlement {
    #[inline]
    pub fn account_key(&self) -> AccountKey {
        AccountKey::normalized(&self.environment, self.venue, &self.account_id)
    }

    pub fn with_account(mut self, account: &AccountKey) -> Self {
        self.environment = account.environment.clone();
        self.venue = account.venue;
        self.account_id = account.account_id.clone();
        self
    }

    pub(crate) fn normalize_ids(&mut self) {
        if self.environment.trim().is_empty() {
            self.environment = DEFAULT_ACCOUNT_ENV.to_string();
        }
        if self.account_id.trim().is_empty() {
            self.account_id = DEFAULT_ACCOUNT_ID.to_string();
        }
        normalize_id(&mut self.pair_id);
    }
}

/// Account general-ledger cashflow & journal event classification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccountCashflowKind {
    TradeFill,
    Fee,
    FundingSettlement,
    Rebate,
    Transfer,
    Adjustment,
}

impl AccountCashflowKind {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            AccountCashflowKind::TradeFill => "trade_fill",
            AccountCashflowKind::Fee => "fee",
            AccountCashflowKind::FundingSettlement => "funding_settlement",
            AccountCashflowKind::Rebate => "rebate",
            AccountCashflowKind::Transfer => "transfer",
            AccountCashflowKind::Adjustment => "adjustment",
        }
    }

    pub fn from_str_opt(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "trade_fill" => Some(AccountCashflowKind::TradeFill),
            "fee" => Some(AccountCashflowKind::Fee),
            "funding_settlement" => Some(AccountCashflowKind::FundingSettlement),
            "rebate" => Some(AccountCashflowKind::Rebate),
            "transfer" => Some(AccountCashflowKind::Transfer),
            "adjustment" => Some(AccountCashflowKind::Adjustment),
            _ => None,
        }
    }
}

/// Raw exchange-level account cashflow event (rebate, transfer, adjustment, etc.) scoped by
/// `AccountKey` and `currency`, preserving its original exchange voucher payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountCashflowEvent {
    #[serde(default = "default_account_env")]
    pub environment: String,
    pub venue: Venue,
    #[serde(default = "default_account_id")]
    pub account_id: String,
    pub event_id: String,
    pub kind: AccountCashflowKind,
    #[serde(default = "default_currency")]
    pub currency: String,
    /// Signed cashflow amount in `currency` (`> 0` inflow/credit, `< 0` outflow/debit).
    pub amount: Usd,
    #[serde(default)]
    pub symbol: Option<String>,
    #[serde(default)]
    pub related_fill_id: Option<String>,
    #[serde(default)]
    pub related_order_id: Option<String>,
    #[serde(default)]
    pub strategy_instance_id: Option<String>,
    #[serde(default)]
    pub pair_id: Option<String>,
    #[serde(default)]
    pub leg_id: Option<String>,
    pub ts_ms: i64,
    #[serde(default)]
    pub ingested_ms: i64,
    #[serde(default)]
    pub raw_voucher_json: Option<String>,
    #[serde(default)]
    pub note: Option<String>,
}

impl AccountCashflowEvent {
    #[inline]
    pub fn account_key(&self) -> AccountKey {
        AccountKey::normalized(&self.environment, self.venue, &self.account_id)
    }

    pub fn with_account(mut self, account: &AccountKey) -> Self {
        self.environment = account.environment.clone();
        self.venue = account.venue;
        self.account_id = account.account_id.clone();
        self
    }

    pub fn normalize_ids(&mut self) {
        if self.environment.trim().is_empty() {
            self.environment = DEFAULT_ACCOUNT_ENV.to_string();
        }
        if self.account_id.trim().is_empty() {
            self.account_id = DEFAULT_ACCOUNT_ID.to_string();
        }
        self.currency = normalize_currency(&self.currency);
        normalize_id(&mut self.symbol);
        normalize_id(&mut self.related_fill_id);
        normalize_id(&mut self.related_order_id);
        normalize_id(&mut self.strategy_instance_id);
        normalize_id(&mut self.pair_id);
        normalize_id(&mut self.leg_id);
        normalize_id(&mut self.raw_voucher_json);
        normalize_id(&mut self.note);
    }
}

/// Immutable account general-ledger posting row persisted atomically alongside raw events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountLedgerEntry {
    pub entry_id: String,
    #[serde(default = "default_account_env")]
    pub environment: String,
    pub venue: Venue,
    #[serde(default = "default_account_id")]
    pub account_id: String,
    pub event_type: AccountCashflowKind,
    pub source_event_id: String,
    #[serde(default = "default_currency")]
    pub currency: String,
    /// Signed posting in `currency` (trade PnL, negative fee paid, positive/negative funding, rebate, transfer, adjustment).
    pub amount: Usd,
    #[serde(default)]
    pub symbol: Option<String>,
    pub event_ts_ms: i64,
    pub posted_ms: i64,
    #[serde(default)]
    pub raw_voucher_json: Option<String>,
}

impl AccountLedgerEntry {
    #[inline]
    pub fn account_key(&self) -> AccountKey {
        AccountKey::normalized(&self.environment, self.venue, &self.account_id)
    }
}

/// Explicit attribution metadata attaching a fill to `(strategy_instance_id, pair_id, leg_id, currency)`
/// for shared-account strategy sub-ledger accounting.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FillAttribution {
    #[serde(default)]
    pub strategy_instance_id: String,
    #[serde(default)]
    pub pair_id: String,
    #[serde(default)]
    pub leg_id: String,
    #[serde(default = "default_currency")]
    pub currency: String,
}

impl Default for FillAttribution {
    fn default() -> Self {
        Self {
            strategy_instance_id: String::new(),
            pair_id: String::new(),
            leg_id: String::new(),
            currency: DEFAULT_CURRENCY.to_string(),
        }
    }
}

/// Explicit cost-basis accounting method for shared-account strategy sub-ledgers.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CostBasisMethod {
    /// Deterministic timestamp-ordered FIFO lot queue isolated per `(strategy_instance_id, pair_id, leg_id, account, symbol)`.
    #[default]
    FifoPerLeg,
    /// Moving weighted-average cost isolated per `(strategy_instance_id, pair_id, leg_id, account, symbol)`.
    WeightedAveragePerLeg,
}

impl CostBasisMethod {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            CostBasisMethod::FifoPerLeg => "fifo_per_leg",
            CostBasisMethod::WeightedAveragePerLeg => "weighted_average_per_leg",
        }
    }
}

/// Immutable strategy sub-ledger posting row attributed to `(strategy_instance_id, pair_id, leg_id)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrategySubLedgerEntry {
    pub entry_id: String,
    #[serde(default = "default_account_env")]
    pub environment: String,
    pub venue: Venue,
    #[serde(default = "default_account_id")]
    pub account_id: String,
    pub source_event_type: AccountCashflowKind,
    pub source_event_id: String,
    pub strategy_instance_id: String,
    pub pair_id: String,
    pub leg_id: String,
    pub symbol: String,
    #[serde(default = "default_currency")]
    pub currency: String,
    /// Signed PnL/cashflow contribution in `currency`.
    pub amount: Usd,
    pub event_ts_ms: i64,
    pub rule_version: String,
    pub basis_json: String,
}

impl StrategySubLedgerEntry {
    #[inline]
    pub fn account_key(&self) -> AccountKey {
        AccountKey::normalized(&self.environment, self.venue, &self.account_id)
    }
}

/// Raw funding settlement voucher captured from the exchange response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FundingVoucher {
    pub settlement_id: String,
    #[serde(default = "default_currency")]
    pub currency: String,
    #[serde(default)]
    pub funding_rate: Option<Rate>,
    #[serde(default)]
    pub exchange_position_qty: Option<SignedQty>,
    pub raw_voucher_json: String,
}

/// Exchange funding settlement accounting mode.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VenueFundingSettlementMode {
    /// Netted margin account: exchange settles funding on net signed position for `(account, symbol)`.
    #[default]
    NettedAccount,
    /// Hedge mode: exchange settles long and short positions independently.
    HedgeModeSeparate,
}

impl VenueFundingSettlementMode {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            VenueFundingSettlementMode::NettedAccount => "netted_account",
            VenueFundingSettlementMode::HedgeModeSeparate => "hedge_mode_separate",
        }
    }
}

/// Venue-specific funding settlement timing & position-netting rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct VenueFundingRule {
    pub venue: Venue,
    pub mode: VenueFundingSettlementMode,
    /// Whether fills at the exact settlement millisecond (`fill.settle_ts_ms == funding.settle_ts_ms`)
    /// count toward the settlement-point position (default `false`: strictly `< settle_ts_ms`).
    pub include_same_ms_fills: bool,
    pub interval_hours: u32,
}

impl VenueFundingRule {
    pub const fn default_for_venue(venue: Venue) -> Self {
        Self {
            venue,
            mode: VenueFundingSettlementMode::NettedAccount,
            include_same_ms_fills: false,
            interval_hours: 1,
        }
    }
}

/// Single strategy/pair/leg slice within a `FundingAllocationRecord`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FundingLegAllocation {
    pub strategy_instance_id: String,
    pub pair_id: String,
    pub leg_id: String,
    pub position_qty_at_settle: SignedQty,
    pub weight_numerator: i128,
    pub weight_denominator: i128,
    pub amount_usd: Usd,
    pub rounding_adjustment_raw: i128,
}

/// Complete auditable funding settlement allocation record preserving the original voucher,
/// settlement timestamp, rule version, leg shares, rounding residual, and unattributed remainder.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FundingAllocationRecord {
    #[serde(default = "default_account_env")]
    pub environment: String,
    pub venue: Venue,
    #[serde(default = "default_account_id")]
    pub account_id: String,
    pub settlement_id: String,
    pub symbol: String,
    #[serde(default = "default_currency")]
    pub currency: String,
    pub settle_ts_ms: i64,
    pub raw_amount_usd: Usd,
    pub unattributed_amount_usd: Usd,
    pub rule_version: String,
    pub settlement_mode: VenueFundingSettlementMode,
    pub include_same_ms_fills: bool,
    pub net_attributed_qty: SignedQty,
    #[serde(default)]
    pub exchange_position_qty: Option<SignedQty>,
    #[serde(default)]
    pub funding_rate: Option<Rate>,
    pub rounding_residual_raw: i128,
    pub raw_voucher_json: String,
    pub allocations: Vec<FundingLegAllocation>,
    pub allocated_ms: i64,
    /// Monotonic revision counter (`1` = initial settlement allocation, `2+` = revised after late fill/attribution).
    #[serde(default = "default_allocation_revision")]
    pub revision: u32,
    #[serde(default)]
    pub revision_reason: String,
}

/// Per-leg before/after diff produced when a funding allocation is revised.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FundingLegDelta {
    pub strategy_instance_id: String,
    pub pair_id: String,
    pub leg_id: String,
    pub prev_amount_usd: Usd,
    pub new_amount_usd: Usd,
    pub delta_usd: Usd,
}

/// Immutable audit record of a funding allocation revision (preserving rule version, calculation
/// basis, revision reason, and exact before/after diffs while original raw voucher stays unique).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FundingAllocationRevision {
    #[serde(default = "default_account_env")]
    pub environment: String,
    pub venue: Venue,
    #[serde(default = "default_account_id")]
    pub account_id: String,
    pub settlement_id: String,
    pub symbol: String,
    #[serde(default = "default_currency")]
    pub currency: String,
    pub settle_ts_ms: i64,
    pub revision: u32,
    pub reason: String,
    pub rule_version: String,
    pub basis_json: String,
    pub prev_unattributed_usd: Usd,
    pub new_unattributed_usd: Usd,
    pub leg_deltas: Vec<FundingLegDelta>,
    pub revised_ms: i64,
}

impl FundingAllocationRevision {
    #[inline]
    pub fn account_key(&self) -> AccountKey {
        AccountKey::normalized(&self.environment, self.venue, &self.account_id)
    }
}

/// Durable pending task queued atomically whenever a late fill, attribution update, or fill
/// correction affects prior funding settlements on `(account, symbol)`. Resumed automatically on restart.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingFundingReallocation {
    #[serde(default = "default_account_env")]
    pub environment: String,
    pub venue: Venue,
    #[serde(default = "default_account_id")]
    pub account_id: String,
    pub symbol: String,
    pub min_affected_ts_ms: i64,
    pub reason: String,
    pub created_ms: i64,
}

impl PendingFundingReallocation {
    #[inline]
    pub fn account_key(&self) -> AccountKey {
        AccountKey::normalized(&self.environment, self.venue, &self.account_id)
    }
}

/// Summary report returned by offline historical funding allocation audit & repair on a DB copy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FundingRepairReport {
    pub total_settlements_checked: usize,
    pub settlements_revised: usize,
    pub total_raw_funding_usd: Usd,
    pub total_unattributed_before_usd: Usd,
    pub total_unattributed_after_usd: Usd,
    pub revisions: Vec<FundingAllocationRevision>,
}

impl FundingAllocationRecord {
    #[inline]
    pub fn account_key(&self) -> AccountKey {
        AccountKey::normalized(&self.environment, self.venue, &self.account_id)
    }

    /// Strict conservation invariant: `sum(allocations) + unattributed_amount_usd == raw_amount_usd`.
    #[inline]
    pub fn conserves_exact_amount(&self) -> bool {
        let alloc_sum: i128 = self.allocations.iter().map(|a| a.amount_usd.raw()).sum();
        alloc_sum.saturating_add(self.unattributed_amount_usd.raw()) == self.raw_amount_usd.raw()
    }
}

/// Whether a venue gateway reports total equity (including unrealized PnL) or realized wallet balance.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BalanceBasis {
    /// Total account equity (wallet balance + unrealized PnL).
    #[default]
    EquityWithUnrealized,
    /// Realized wallet/collateral balance excluding unrealized PnL.
    WalletBalanceRealizedOnly,
}

/// Scope of balance figures returned by a venue gateway.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BalanceReconcileScope {
    /// Gateway only provides aggregate account equity (`AccountSnapshot::equity_usd`).
    #[default]
    TotalEquityOnly,
    /// Gateway provides per-currency balance breakdown via `query_account_balances`.
    PerCurrencyBalances,
}

/// Explicit outcome of per-account balance reconciliation (distinguishing verified vs incomplete vs mismatch).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum BalanceReconcileStatus {
    #[default]
    NotConfigured,
    Verified,
    Incomplete {
        reason: String,
    },
    Mismatch,
}

/// Persisted trusted opening balance baseline per `(AccountKey, currency)` with exact cutoff time.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountBalanceBaseline {
    pub account: AccountKey,
    #[serde(default = "default_currency")]
    pub currency: String,
    pub baseline_balance: Usd,
    #[serde(default)]
    pub basis: BalanceBasis,
    #[serde(default)]
    pub scope: BalanceReconcileScope,
    pub baseline_ts_ms: i64,
    /// Only ledger events strictly after `cutoff_ts_ms` are added onto `baseline_balance`.
    pub cutoff_ts_ms: i64,
    /// Unrealized PnL already reflected in `baseline_balance` at `baseline_ts_ms` (for `EquityWithUnrealized`).
    #[serde(default)]
    pub baseline_unrealized_pnl: Usd,
    pub source: String,
}

/// Account-scoped reconciliation discrepancy across positions, balances, open orders, and cashflows.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AccountDiscrepancy {
    PositionMismatch {
        symbol: String,
        expected_qty: SignedQty,
        actual_qty: SignedQty,
    },
    BalanceMismatch {
        currency: String,
        #[serde(with = "usd_tagged_serde")]
        expected_balance: Usd,
        #[serde(with = "usd_tagged_serde")]
        actual_balance: Usd,
        #[serde(with = "usd_tagged_serde")]
        diff: Usd,
    },
    BalanceQueryFailed {
        reason: String,
    },
    MissingBalanceBaseline,
    MissingCurrencyBalance {
        currency: String,
    },
    MissingValuationForBalance {
        currency: String,
    },
    UntrackedOpenOrder {
        exchange_order_id: String,
        symbol: String,
    },
    CashflowDiscrepancy {
        detail_id: String,
        reason: String,
    },
    SnapshotUnavailable {
        reason: String,
    },
}

/// Per-account reconciliation result persisted for audit and console visibility.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountReconcileReport {
    pub account: AccountKey,
    pub checked_ms: i64,
    pub is_clean: bool,
    pub new_risk_restricted: bool,
    pub cancel_and_reduce_allowed: bool,
    #[serde(default)]
    pub balance_status: BalanceReconcileStatus,
    #[serde(default)]
    pub balance_basis: BalanceBasis,
    #[serde(default)]
    pub balance_scope: BalanceReconcileScope,
    pub discrepancies: Vec<AccountDiscrepancy>,
}

/// Unified event stream entering the single-writer core.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CoreEvent {
    Book(BookSnapshot),
    Funding(FundingSnapshot),
    SymbolFeedDisconnected {
        venue: Venue,
        symbol: String,
        reason: String,
        ts_ms: i64,
    },
    VenueFeedDisconnected {
        venue: Venue,
        reason: String,
        ts_ms: i64,
    },
    VenueFeedReconnected {
        venue: Venue,
        ts_ms: i64,
    },
    OrderUpdate(OrderReport),
    CancelReceipt {
        venue: Venue,
        client_order_id: String,
        receipt: CancelOrderReceipt,
        ts_ms: i64,
    },
    TradeFill(FillRecord),
    FundingSettlement(FundingSettlement),
    AccountCashflow(AccountCashflowEvent),
    TimerTick {
        now_ms: i64,
    },
}

/// Strategy execution mode for a paired open intent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PairExecutionMode {
    MakerTaker,
    DualTaker,
}

mod usd_tagged_serde {
    use crate::fixed::Usd;
    use serde::de::{self, Visitor};
    use serde::{Deserializer, Serializer};
    use std::fmt;

    pub fn serialize<S: Serializer>(val: &Usd, serializer: S) -> Result<S::Ok, S::Error> {
        let raw = val.raw();
        if let Ok(v) = i64::try_from(raw) {
            serializer.serialize_i64(v)
        } else {
            serializer.serialize_str(&raw.to_string())
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Usd, D::Error> {
        struct UsdVisitor;
        impl<'de> Visitor<'de> for UsdVisitor {
            type Value = Usd;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an integer or string representing fixed-point Usd raw value")
            }
            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Usd, E> {
                Ok(Usd::from_raw(v as i128))
            }
            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Usd, E> {
                Ok(Usd::from_raw(v as i128))
            }
            fn visit_i128<E: de::Error>(self, v: i128) -> Result<Usd, E> {
                Ok(Usd::from_raw(v))
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Usd, E> {
                v.parse::<i128>()
                    .map(Usd::from_raw)
                    .map_err(|e| E::custom(format!("invalid Usd raw string '{v}': {e}")))
            }
        }
        deserializer.deserialize_any(UsdVisitor)
    }
}

/// Persistent strategy intents emitted by strategies and routed through Risk + OMS + EMS.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum StrategyIntent {
    OpenPair {
        pair_id: String,
        symbol: String,
        category: AssetCategory,
        long_venue: Venue,
        short_venue: Venue,
        maker_venue: Venue,
        maker_side: Side,
        taker_venue: Venue,
        taker_side: Side,
        mode: PairExecutionMode,
        qty: Qty,
        maker_limit_px: Price,
        taker_limit_px: Price,
        #[serde(with = "usd_tagged_serde")]
        target_notional: Usd,
        entry_basis_bps: Bps,
        reason: String,
    },
    ScaleIn {
        pair_id: String,
        venue: Venue,
        symbol: String,
        side: Side,
        qty: Qty,
        limit_px: Price,
        reason: String,
    },
    ClosePair {
        pair_id: String,
        urgent_ioc: bool,
        reason: String,
    },
    ReduceLeg {
        pair_id: String,
        venue: Venue,
        symbol: String,
        side: Side,
        qty: Qty,
        urgent_ioc: bool,
        reason: String,
    },
    CancelOrder {
        venue: Venue,
        client_order_id: String,
        reason: String,
    },
}

impl StrategyIntent {
    #[inline]
    pub const fn is_risk_reducing(&self) -> bool {
        matches!(
            self,
            StrategyIntent::ClosePair { .. }
                | StrategyIntent::ReduceLeg { .. }
                | StrategyIntent::CancelOrder { .. }
        )
    }
}

/// Request sent to `VenueGateway::place_order`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlaceOrderRequest {
    pub client_order_id: String,
    pub venue: Venue,
    pub symbol: String,
    pub side: Side,
    pub order_type: OrderType,
    pub role: OrderRole,
    pub price: Price,
    pub qty: Qty,
    pub reduce_only: bool,
}

/// Receipt returned by `VenueGateway::place_order`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlaceOrderReceipt {
    pub client_order_id: String,
    pub exchange_order_id: Option<String>,
    pub status: OrderStatus,
    pub cum_filled_qty: Qty,
    pub avg_fill_px: Price,
    pub fee_status: FeeStatus,
    pub ts_ms: i64,
    pub reason: Option<String>,
}

/// Request sent to `VenueGateway::cancel_order`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CancelOrderRequest {
    pub venue: Venue,
    pub symbol: String,
    pub client_order_id: String,
    pub exchange_order_id: Option<String>,
}

/// Strict terminal whitelist semantics for cancel receipts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CancelOrderReceipt {
    /// Exchange explicitly confirmed terminal cancellation (optionally reporting final fills).
    ConfirmedCancelled {
        cum_filled_qty: Option<Qty>,
        avg_fill_px: Option<Price>,
        fee_status: FeeStatus,
    },
    /// Order was already completely filled before cancel arrived.
    AlreadyFilled {
        cum_filled_qty: Qty,
        avg_fill_px: Price,
        fee_status: FeeStatus,
    },
    /// Exchange accepted cancel request asynchronously; order is STILL LIVE / NON-TERMINAL!
    PendingCancel { reason: Option<String> },
    /// Order not found in cancel endpoint; MUST undergo dual-source verification (query + clean snapshots)!
    NotFound { reason: Option<String> },
    /// Cancel explicitly rejected (e.g. invalid state / business error on HTTP 200).
    Rejected { reason: String },
}

impl CancelOrderReceipt {
    /// Strict whitelist: ONLY `ConfirmedCancelled` confirms cancellation.
    #[inline]
    pub const fn is_confirmed_cancelled(&self) -> bool {
        matches!(self, CancelOrderReceipt::ConfirmedCancelled { .. })
    }
}

/// Request sent to `VenueGateway::query_order`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderQueryRequest {
    pub venue: Venue,
    pub symbol: String,
    pub client_order_id: String,
    pub exchange_order_id: Option<String>,
}

/// Receipt returned by `VenueGateway::query_order`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum OrderQueryReceipt {
    Found(OrderReport),
    /// Order was not found in active or inactive query results (still requires snapshot verification!).
    NotFound,
    /// Query succeeded with ambiguous/unparseable exchange state.
    Unknown(String),
}

/// Live exchange account snapshot used for bidirectional reconciliation and margin guards.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountSnapshot {
    pub venue: Venue,
    /// Optional authoritative account identity / fingerprint bound to this venue snapshot.
    #[serde(default)]
    pub account_id: Option<String>,
    /// Net signed positions by symbol (`+` long, `-` short).
    pub positions: Vec<(String, SignedQty)>,
    /// Live open order exchange IDs and optional client order IDs.
    pub open_orders: Vec<SnapshotOpenOrder>,
    pub equity_usd: Option<Usd>,
    pub available_margin_usd: Option<Usd>,
    pub ts_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotOpenOrder {
    pub exchange_order_id: String,
    pub client_order_id: Option<String>,
    pub symbol: String,
    pub side: Side,
    pub remaining_qty: Qty,
}

/// Strict independent proof required to authorize a protective risk-reducing order while an
/// unrelated venue/leg has a pending uncertain write. Bare `req.reduce_only == true` is NEVER
/// sufficient on its own.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProtectiveReduceProof {
    /// Fresh independent account snapshot for the target venue (bound to gateway `account_id`).
    pub independent_snapshot: AccountSnapshot,
    /// Quantity of any already in-flight reduce-only orders on this `(venue, symbol, side)`.
    pub inflight_reduce_qty: Qty,
    /// Paired/coupled `(venue, symbol)` legs that depend on this position (if any pending uncertain
    /// write or in-flight place touches the target venue or any coupled leg, reduction is refused).
    pub coupled_legs: Vec<(Venue, String)>,
    /// Maximum allowed snapshot age in ms (strictly capped by `MAX_INFLIGHT_RECONCILE_EVIDENCE_AGE_MS`).
    pub max_snapshot_age_ms: i64,
    /// Non-empty audit reason.
    pub reason: String,
}

/// Gateway errors distinguishing transport/RPC timeouts, rate limits, and business errors.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum GatewayError {
    #[error("rpc timeout / receipt unknown: {0}")]
    TimeoutUnknown(String),
    #[error("rate limited (retry_after_ms={retry_after_ms:?}): {message}")]
    RateLimited {
        retry_after_ms: Option<i64>,
        message: String,
    },
    #[error("transport/rpc error: {0}")]
    Transport(String),
    #[error("http 200 business error: {0}")]
    BusinessError(String),
    #[error("malformed response: {0}")]
    Malformed(String),
}

/// Unified venue gateway boundary trait.
///
/// Synchronous by design for deterministic single-writer execution, replay, and simulation.
/// Live deployments bridge async HTTP/WS I/O behind this trait or via an actor boundary.
pub trait VenueGateway: Send + Sync {
    /// Preflight only. The atomic write fence remains authoritative.
    fn ordinary_write_blocked(&self) -> bool { false }
    /// Unknown gateway types are never authorized for offline execution.
    fn is_simulated(&self) -> bool {
        false
    }
    /// Both execution legs must be available before dispatch. Cancels remain usable.
    fn ready(&self) -> bool {
        false
    }
    /// True ONLY if this gateway/venue enforces native exchange-level `reduce_only` clipping and
    /// position-reversal prevention. Defaults to `false` (fail-closed for unknown gateways).
    fn supports_native_reduce_only(&self) -> bool {
        false
    }
    fn advance_sim_clock(&self, _now_ms: i64) {}
    fn venue(&self) -> Venue;
    /// Optional authoritative account identity / fingerprint configured for this gateway.
    fn account_id(&self) -> Option<String> {
        None
    }

    /// Idempotent wire terms, before OMS persistence and write fencing.
    fn submission_terms(&self, req: &PlaceOrderRequest) -> Result<(crate::fixed::Price, Qty), GatewayError> {
        Ok((req.price, req.qty))
    }

    fn place_order(&self, req: &PlaceOrderRequest) -> Result<PlaceOrderReceipt, GatewayError>;

    /// Explicitly verified protective risk-reducing order submission.
    ///
    /// Default implementation FAILS CLOSED (`PROTECTIVE_REDUCE_MANUAL_INTERVENTION_REQUIRED`)
    /// so bare gateways can never bypass independent proof & native `reduce_only` verification.
    fn place_protective_reduce_order(
        &self,
        _req: &PlaceOrderRequest,
        _proof: &ProtectiveReduceProof,
    ) -> Result<PlaceOrderReceipt, GatewayError> {
        Err(GatewayError::BusinessError(
            "PROTECTIVE_REDUCE_MANUAL_INTERVENTION_REQUIRED: gateway does not support verified protective reduce"
                .into(),
        ))
    }

    fn cancel_order(&self, req: &CancelOrderRequest) -> Result<CancelOrderReceipt, GatewayError>;

    fn query_order(&self, req: &OrderQueryRequest) -> Result<OrderQueryReceipt, GatewayError>;

    fn query_account_snapshot(&self) -> Result<AccountSnapshot, GatewayError>;

    /// Query account snapshot while capturing explicit local request/response and exchange timestamps.
    fn query_account_snapshot_observed(
        &self,
        request_ts_ms: i64,
    ) -> Result<SnapshotObservation, GatewayError> {
        let snapshot = self.query_account_snapshot()?;
        let exchange_ts_ms = snapshot.ts_ms;
        Ok(SnapshotObservation {
            snapshot,
            request_ts_ms,
            response_ts_ms: request_ts_ms,
            exchange_ts_ms,
        })
    }

    fn fetch_fills_page(
        &self,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<FillPage, GatewayError>;

    /// Fetch a page of account funding settlements since `since_ms` (default: empty/unsupported).
    fn fetch_funding_settlements_page(
        &self,
        _since_ms: i64,
        _cursor: Option<&str>,
        _limit: usize,
    ) -> Result<FundingSettlementPage, GatewayError> {
        Ok(FundingSettlementPage::default())
    }

    /// Optional per-currency account balance breakdown `(currency, balance)`.
    /// Returns empty when the gateway only reports aggregate `AccountSnapshot::equity_usd`.
    fn query_account_balances(&self) -> Result<Vec<(String, Usd)>, GatewayError> {
        Ok(Vec::new())
    }

    /// Whether this gateway's balance/equity figures include unrealized PnL or represent wallet balance only.
    fn balance_basis(&self) -> BalanceBasis {
        BalanceBasis::EquityWithUnrealized
    }

    /// Whether this gateway supports per-currency balances or aggregate total equity only.
    fn balance_reconcile_scope(&self) -> BalanceReconcileScope {
        BalanceReconcileScope::TotalEquityOnly
    }
}

/// Controlled operator action submitted from console/CLI to Rust core.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum OperatorControlAction {
    /// Pause opening new risk positions (global, per-strategy, per-account, or `(strategy, account)`).
    PauseOpen {
        #[serde(default)]
        strategy_instance_id: Option<String>,
        #[serde(default)]
        account: Option<AccountKey>,
    },
    /// Clear a previously applied `PauseOpen` gate (never resets a latched hard stop-loss).
    ResumeOpen {
        #[serde(default)]
        strategy_instance_id: Option<String>,
        #[serde(default)]
        account: Option<AccountKey>,
    },
    /// Force reduce-only mode: cancel resting non-reduce entry orders in scope and allow only risk reduction.
    SetReduceOnly {
        #[serde(default)]
        strategy_instance_id: Option<String>,
        #[serde(default)]
        account: Option<AccountKey>,
    },
    /// Clear a previously applied `SetReduceOnly` gate (never resets a latched hard stop-loss).
    ClearReduceOnly {
        #[serde(default)]
        strategy_instance_id: Option<String>,
        #[serde(default)]
        account: Option<AccountKey>,
    },
    /// Exit a specific arbitrage pair (`pair_id`).
    ExitPair {
        pair_id: String,
        #[serde(default)]
        urgent_ioc: bool,
    },
}

impl OperatorControlAction {
    pub const fn action_name(&self) -> &'static str {
        match self {
            OperatorControlAction::PauseOpen { .. } => "pause_open",
            OperatorControlAction::ResumeOpen { .. } => "resume_open",
            OperatorControlAction::SetReduceOnly { .. } => "reduce_only",
            OperatorControlAction::ClearReduceOnly { .. } => "clear_reduce_only",
            OperatorControlAction::ExitPair { .. } => "exit_pair",
        }
    }
}

/// Five-state operator control execution lifecycle surfaced to Console API and React UI.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperatorControlStatus {
    Accepted,
    Executing,
    Succeeded,
    Failed,
    Unknown,
}

impl OperatorControlStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            OperatorControlStatus::Accepted => "accepted",
            OperatorControlStatus::Executing => "executing",
            OperatorControlStatus::Succeeded => "succeeded",
            OperatorControlStatus::Failed => "failed",
            OperatorControlStatus::Unknown => "unknown",
        }
    }
}

/// Explicit permission scope attached to an operator or control request.
/// Empty allow-lists fail closed; `"*"` explicitly grants wildcard access for that dimension.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperatorControlScope {
    #[serde(default)]
    pub allowed_actions: Vec<String>,
    #[serde(default)]
    pub allowed_environments: Vec<String>,
    #[serde(default)]
    pub allowed_strategies: Vec<String>,
    #[serde(default)]
    pub allowed_accounts: Vec<AccountKey>,
    #[serde(default)]
    pub allow_all_accounts: bool,
}

impl OperatorControlScope {
    pub fn permits_action(&self, action: &str) -> bool {
        self.allowed_actions
            .iter()
            .any(|a| a == "*" || a.eq_ignore_ascii_case(action))
    }

    pub fn permits_environment(&self, env: &str) -> bool {
        self.allowed_environments
            .iter()
            .any(|e| e == "*" || e.eq_ignore_ascii_case(env))
    }

    pub fn permits_strategy(&self, strat_id: Option<&str>) -> bool {
        match strat_id {
            None => self.allowed_strategies.iter().any(|s| s == "*"),
            Some(id) => self
                .allowed_strategies
                .iter()
                .any(|s| s == "*" || s == id),
        }
    }

    pub fn permits_account(&self, acct: Option<&AccountKey>) -> bool {
        if self.allow_all_accounts {
            return true;
        }
        match acct {
            None => false,
            Some(a) => self.allowed_accounts.iter().any(|k| k == a),
        }
    }
}

/// Core-enforced operator authorization policy mapping `operator_id -> OperatorControlScope`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperatorControlPolicy {
    pub grants: rustc_hash::FxHashMap<String, OperatorControlScope>,
}

impl OperatorControlPolicy {
    pub fn grant(&mut self, operator: impl Into<String>, scope: OperatorControlScope) {
        self.grants.insert(operator.into(), scope);
    }

    /// Validate that BOTH the configured policy grant for `req.operator` AND `req.scope`
    /// authorize the requested action, environment, strategy, and target accounts.
    pub fn check_request(
        &self,
        req: &OperatorControlRequest,
        env_slug: &str,
        target_strategy: Option<&str>,
        target_accounts: &[AccountKey],
    ) -> Result<(), String> {
        let op = req.operator.trim();
        if op.is_empty() {
            return Err("missing_operator".into());
        }
        let Some(policy_scope) = self.grants.get(op) else {
            return Err(format!("unknown_operator:{op}"));
        };
        let act = req.action.action_name();
        for (label, sc) in [("policy", policy_scope), ("request_scope", &req.scope)] {
            if !sc.permits_action(act) {
                return Err(format!("{label}_denies_action:{act}"));
            }
            if !sc.permits_environment(env_slug) {
                return Err(format!("{label}_denies_environment:{env_slug}"));
            }
            if !sc.permits_strategy(target_strategy) {
                return Err(format!(
                    "{label}_denies_strategy:{}",
                    target_strategy.unwrap_or("*")
                ));
            }
            if target_accounts.is_empty() {
                if !sc.permits_account(None) {
                    return Err(format!("{label}_denies_global_account_scope"));
                }
            } else {
                for acct in target_accounts {
                    if !sc.permits_account(Some(acct)) {
                        return Err(format!("{label}_denies_account:{acct}"));
                    }
                }
            }
        }
        Ok(())
    }
}

/// Controlled operator request validated and executed by Rust `TradingEngine`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperatorControlRequest {
    pub request_id: String,
    pub operator: String,
    pub scope: OperatorControlScope,
    pub action: OperatorControlAction,
    pub reason: String,
    pub requested_ms: i64,
}

/// Durable execution receipt for an `OperatorControlRequest` (keyed by `request_id`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperatorControlReceipt {
    pub request_id: String,
    pub operator: String,
    pub action: OperatorControlAction,
    pub status: OperatorControlStatus,
    pub reason: String,
    pub detail: String,
    #[serde(default)]
    pub duplicate_of_existing: bool,
    pub accepted_ms: i64,
    pub updated_ms: i64,
}

/// Persisted active operator control flags surviving restarts.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperatorControlState {
    pub open_paused_global: bool,
    pub paused_strategies: Vec<String>,
    pub paused_accounts: Vec<AccountKey>,
    #[serde(default)]
    pub paused_strategy_accounts: Vec<(String, AccountKey)>,
    pub reduce_only_global: bool,
    pub reduce_only_strategies: Vec<String>,
    pub reduce_only_accounts: Vec<AccountKey>,
    #[serde(default)]
    pub reduce_only_strategy_accounts: Vec<(String, AccountKey)>,
    pub updated_ms: i64,
}

impl OperatorControlState {
    pub fn is_open_blocked(&self, strategy_id: &str, accounts: &[AccountKey]) -> Option<String> {
        if self.reduce_only_global {
            return Some("operator_reduce_only_global".into());
        }
        if self.open_paused_global {
            return Some("operator_open_paused_global".into());
        }
        if self.reduce_only_strategies.iter().any(|s| s == strategy_id) {
            return Some(format!("operator_reduce_only_strategy:{strategy_id}"));
        }
        if self.paused_strategies.iter().any(|s| s == strategy_id) {
            return Some(format!("operator_open_paused_strategy:{strategy_id}"));
        }
        for a in accounts {
            if self
                .reduce_only_strategy_accounts
                .iter()
                .any(|(s, x)| s == strategy_id && x == a)
            {
                return Some(format!(
                    "operator_reduce_only_strategy_account:{strategy_id}:{a}"
                ));
            }
            if self
                .paused_strategy_accounts
                .iter()
                .any(|(s, x)| s == strategy_id && x == a)
            {
                return Some(format!(
                    "operator_open_paused_strategy_account:{strategy_id}:{a}"
                ));
            }
            if self.reduce_only_accounts.iter().any(|x| x == a) {
                return Some(format!("operator_reduce_only_account:{a}"));
            }
            if self.paused_accounts.iter().any(|x| x == a) {
                return Some(format!("operator_open_paused_account:{a}"));
            }
        }
        None
    }
}

/// Unified error type for `trading-core`.
#[derive(Debug, Error)]
pub enum CoreError {
    #[error("invariant violation: {0}")]
    InvariantViolation(String),
    #[error("storage error: {0}")]
    Storage(String),
    #[error("gateway error: {0}")]
    Gateway(#[from] GatewayError),
    #[error("not found: {0}")]
    NotFound(String),
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_order(role: OrderRole, reduce_only: bool) -> TrackedOrder {
        TrackedOrder::new_pending(
            "cid-1".into(),
            "pair-1".into(),
            Venue::Bulk,
            "SOL".into(),
            Side::Buy,
            OrderType::Alo,
            role,
            reduce_only,
            Price::from_f64_lossy(185.0).unwrap(),
            Qty::from_int(1).unwrap(),
            1_000,
        )
        .unwrap()
    }

    #[test]
    fn reduce_only_role_invariant_enforced() {
        for role in [
            OrderRole::CloseMaker,
            OrderRole::CloseTaker,
            OrderRole::ReduceOnly,
        ] {
            let err = TrackedOrder::new_pending(
                "cid-bad".into(),
                "pair-1".into(),
                Venue::Bulk,
                "SOL".into(),
                Side::Sell,
                OrderType::Ioc,
                role,
                false,
                Price::from_int(100).unwrap(),
                Qty::from_int(1).unwrap(),
                1_000,
            );
            assert!(err.is_err(), "role {role:?} MUST reject reduce_only=false");
        }
    }

    #[test]
    fn terminal_whitelist_rejects_pending_cancel_and_unknown() {
        assert!(!OrderStatus::PendingSubmit.is_terminal());
        assert!(!OrderStatus::Submitted.is_terminal());
        assert!(!OrderStatus::Resting.is_terminal());
        assert!(!OrderStatus::PartiallyFilled.is_terminal());
        assert!(!OrderStatus::PendingCancel.is_terminal());
        assert!(!OrderStatus::Unknown.is_terminal());
        assert!(OrderStatus::Filled.is_terminal());
        assert!(OrderStatus::Cancelled.is_terminal());
        assert!(OrderStatus::Rejected.is_terminal());
        assert!(OrderStatus::Expired.is_terminal());
    }

    #[test]
    fn state_machine_intercepts_regressions_zero_qty_filled_and_preserves_new_fills_on_fee_conflict(
    ) {
        let mut ord = mk_order(OrderRole::EntryMaker, false);
        ord.status = OrderStatus::Resting;

        // 1. Zero-qty Filled MUST be intercepted and leave order active
        let zero_fill = ord.apply_report(&OrderReport {
            venue: Venue::Bulk,
            client_order_id: "cid-1".into(),
            exchange_order_id: Some("oid-1".into()),
            status: OrderStatus::Filled,
            cum_filled_qty: Qty::ZERO,
            avg_fill_px: Price::ZERO,
            fee_status: FeeStatus::Missing,
            ts_ms: 1_100,
            ts_precision: Default::default(),
            reason: None,
        });
        assert!(zero_fill.still_active);
        assert!(zero_fill
            .anomalies
            .contains(&OrderUpdateAnomaly::ZeroQtyFilled));
        assert_eq!(ord.status, OrderStatus::Resting);

        // 2. Partial fill 0.4 with Reported($0.10) fee
        let pf = ord.apply_report(&OrderReport {
            venue: Venue::Bulk,
            client_order_id: "cid-1".into(),
            exchange_order_id: Some("oid-1".into()),
            status: OrderStatus::PartiallyFilled,
            cum_filled_qty: Qty::from_f64_lossy(0.4).unwrap(),
            avg_fill_px: Price::from_f64_lossy(185.0).unwrap(),
            fee_status: FeeStatus::Reported(Usd::from_cents(10)),
            ts_ms: 1_200,
            ts_precision: Default::default(),
            reason: None,
        });
        assert_eq!(pf.delta_fill_qty, Qty::from_f64_lossy(0.4).unwrap());
        assert_eq!(pf.delta_fee, Usd::from_cents(10));
        assert!(!ord.fee_complete, "partial fill must not mark fee_complete");

        // 3. Regressing fill qty (0.2 < 0.4) with Cancelled -> MUST NOT close order!
        let reg = ord.apply_report(&OrderReport {
            venue: Venue::Bulk,
            client_order_id: "cid-1".into(),
            exchange_order_id: Some("oid-1".into()),
            status: OrderStatus::Cancelled,
            cum_filled_qty: Qty::from_f64_lossy(0.2).unwrap(),
            avg_fill_px: Price::from_f64_lossy(185.0).unwrap(),
            fee_status: FeeStatus::Reported(Usd::from_cents(10)),
            ts_ms: 1_300,
            ts_precision: Default::default(),
            reason: None,
        });
        assert!(reg.still_active);
        assert!(matches!(
            reg.anomalies.first(),
            Some(OrderUpdateAnomaly::FillQtyRegression { .. })
        ));
        assert_eq!(ord.cum_filled_qty, Qty::from_f64_lossy(0.4).unwrap());

        // 4. New fill arrives (0.7) WITH conflicting regressing fee ($0.05 < $0.10):
        // MUST STILL report delta_fill_qty = 0.3 while flagging FeeConflict!
        let fee_conf = ord.apply_report(&OrderReport {
            venue: Venue::Bulk,
            client_order_id: "cid-1".into(),
            exchange_order_id: Some("oid-1".into()),
            status: OrderStatus::PartiallyFilled,
            cum_filled_qty: Qty::from_f64_lossy(0.7).unwrap(),
            avg_fill_px: Price::from_f64_lossy(185.0).unwrap(),
            fee_status: FeeStatus::Reported(Usd::from_cents(5)),
            ts_ms: 1_400,
            ts_precision: Default::default(),
            reason: None,
        });
        assert_eq!(fee_conf.delta_fill_qty, Qty::from_f64_lossy(0.3).unwrap());
        assert_eq!(fee_conf.delta_fee, Usd::ZERO);
        assert!(matches!(
            fee_conf.anomalies.first(),
            Some(OrderUpdateAnomaly::FeeConflict { .. })
        ));

        // 5. Complete fill 1.0 -> terminal Filled; subsequent out-of-order Resting -> TerminalRollback
        let done = ord.apply_report(&OrderReport {
            venue: Venue::Bulk,
            client_order_id: "cid-1".into(),
            exchange_order_id: Some("oid-1".into()),
            status: OrderStatus::Filled,
            cum_filled_qty: Qty::from_int(1).unwrap(),
            avg_fill_px: Price::from_f64_lossy(185.0).unwrap(),
            fee_status: FeeStatus::Reported(Usd::from_cents(25)),
            ts_ms: 1_500,
            ts_precision: Default::default(),
            reason: None,
        });
        assert!(done.newly_terminal);
        assert!(!done.still_active);
        assert!(ord.fee_complete);

        let rollback = ord.apply_report(&OrderReport {
            venue: Venue::Bulk,
            client_order_id: "cid-1".into(),
            exchange_order_id: Some("oid-1".into()),
            status: OrderStatus::Resting,
            cum_filled_qty: Qty::from_int(1).unwrap(),
            avg_fill_px: Price::from_f64_lossy(185.0).unwrap(),
            fee_status: FeeStatus::Reported(Usd::from_cents(25)),
            ts_ms: 1_600,
            ts_precision: Default::default(),
            reason: None,
        });
        assert!(matches!(
            rollback.anomalies.first(),
            Some(OrderUpdateAnomaly::TerminalRollback { .. })
        ));
        assert_eq!(ord.status, OrderStatus::Filled);
    }
}
