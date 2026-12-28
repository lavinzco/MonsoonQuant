use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt;

/// The 5 exchanges participating in the funding-rate arbitrage engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Venue {
    Bulk,
    Arcus,
    Lighter,
    EntropyHl,
    Risex,
    Ondo,
}

impl Venue {
    pub const ALL: [Venue; 6] = [
        Venue::Bulk,
        Venue::Arcus,
        Venue::Lighter,
        Venue::EntropyHl,
        Venue::Risex,
        Venue::Ondo,
    ];

    pub fn as_str(&self) -> &'static str {
        match self {
            Venue::Bulk => "bulk",
            Venue::Arcus => "arcus",
            Venue::Lighter => "lighter",
            Venue::EntropyHl => "entropy_hl",
            Venue::Risex => "risex",
            Venue::Ondo => "ondo",
        }
    }

    pub fn from_str_opt(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "bulk" => Some(Venue::Bulk),
            "arcus" => Some(Venue::Arcus),
            "lighter" => Some(Venue::Lighter),
            "entropy_hl" | "entropy" | "io" => Some(Venue::EntropyHl),
            "risex" | "rise" => Some(Venue::Risex),
            "ondo" | "ondo_perps" | "ondoperps" => Some(Venue::Ondo),
            _ => None,
        }
    }
}

impl fmt::Display for Venue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AssetCategory {
    Crypto,
    Rwa,
    Unknown,
}

impl AssetCategory {
    pub fn from_str_lossy(s: &str) -> Self {
        match s.trim().to_ascii_lowercase().as_str() {
            "rwa" | "equity" | "stock" | "commodity" | "fx" => AssetCategory::Rwa,
            "crypto" => AssetCategory::Crypto,
            _ => AssetCategory::Unknown,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Side {
    Buy,
    Sell,
}

impl Side {
    #[allow(dead_code)]
    pub fn opposite(&self) -> Side {
        match self {
            Side::Buy => Side::Sell,
            Side::Sell => Side::Buy,
        }
    }
}

impl fmt::Display for Side {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Side::Buy => f.write_str("buy"),
            Side::Sell => f.write_str("sell"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum OrderType {
    /// Add-Liquidity-Only (Post-Only Maker)
    Alo,
    /// Immediate-Or-Cancel (Taker)
    Ioc,
    /// Good-Til-Cancelled
    Gtc,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionMode {
    MakerTaker,
    DualTaker,
}

/// Top-N L2 book snapshot for a single (venue, symbol).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BookSnapshot {
    pub venue: Venue,
    pub symbol: String,
    pub raw_symbol: String,
    pub market_id: String,
    /// Descending [price, size]
    pub bids: Vec<[f64; 2]>,
    /// Ascending [price, size]
    pub asks: Vec<[f64; 2]>,
    pub mid: f64,
    pub spread_bps: f64,
    pub recv_ms: i64,
    pub seq: u64,
}

impl BookSnapshot {
    pub fn best_bid(&self) -> Option<(f64, f64)> {
        self.bids.first().map(|l| (l[0], l[1]))
    }

    pub fn best_ask(&self) -> Option<(f64, f64)> {
        self.asks.first().map(|l| (l[0], l[1]))
    }

    pub fn bid_depth_usd(&self) -> f64 {
        self.bids.iter().take(5).map(|l| l[0] * l[1]).sum()
    }

    pub fn ask_depth_usd(&self) -> f64 {
        self.asks.iter().take(5).map(|l| l[0] * l[1]).sum()
    }

    #[allow(dead_code)]
    pub fn min_top5_usd(&self) -> f64 {
        self.bid_depth_usd().min(self.ask_depth_usd())
    }

    /// Computes VWAP fill price and slippage (in bps vs mid) to execute `notional_usd`
    /// as a Taker on `side` (Buy sweeps asks; Sell sweeps bids).
    pub fn taker_vwap_slippage_bps(&self, side: Side, notional_usd: f64) -> Option<(f64, f64)> {
        if notional_usd <= 0.0 || self.mid <= 0.0 {
            return None;
        }
        let levels = match side {
            Side::Buy => &self.asks,
            Side::Sell => &self.bids,
        };
        let mut remaining_usd = notional_usd;
        let mut total_qty = 0.0;
        let mut total_usd = 0.0;

        for lvl in levels {
            let px = lvl[0];
            let sz = lvl[1];
            if px <= 0.0 || sz <= 0.0 {
                continue;
            }
            let lvl_usd = px * sz;
            let take_usd = remaining_usd.min(lvl_usd);
            let take_qty = take_usd / px;
            total_qty += take_qty;
            total_usd += take_usd;
            remaining_usd -= take_usd;
            if remaining_usd <= 1e-6 {
                break;
            }
        }
        if remaining_usd > 1e-3 || total_qty <= 0.0 {
            return None;
        }
        let vwap = total_usd / total_qty;
        let slip_bps = match side {
            Side::Buy => ((vwap - self.mid) / self.mid) * 10_000.0,
            Side::Sell => ((self.mid - vwap) / self.mid) * 10_000.0,
        };
        Some((vwap, slip_bps.max(0.0)))
    }

    /// Simulates an IOC fill bounded by `limit_px`, consuming only available depth within limit.
    /// Returns `(filled_qty, avg_fill_px)`.
    pub fn simulate_ioc_fill(&self, side: Side, qty: f64, limit_px: f64) -> (f64, f64) {
        if qty <= 0.0 || limit_px <= 0.0 {
            return (0.0, 0.0);
        }
        let levels = match side {
            Side::Buy => &self.asks,
            Side::Sell => &self.bids,
        };
        let mut rem = qty;
        let mut filled = 0.0;
        let mut notional = 0.0;
        for lvl in levels {
            let px = lvl[0];
            let sz = lvl[1];
            if px <= 0.0 || sz <= 0.0 {
                continue;
            }
            let marketable = match side {
                Side::Buy => px <= limit_px + 1e-12,
                Side::Sell => px >= limit_px - 1e-12,
            };
            if !marketable {
                break;
            }
            let take = rem.min(sz);
            filled += take;
            notional += take * px;
            rem -= take;
            if rem <= 1e-12 {
                break;
            }
        }
        if filled > 0.0 {
            (filled, notional / filled)
        } else {
            (0.0, 0.0)
        }
    }
}

/// Normalized hourly funding rate and contract metadata for a (venue, symbol).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FundingQuote {
    pub venue: Venue,
    pub symbol: String,
    pub raw_symbol: String,
    pub market_id: String,
    pub category: AssetCategory,
    /// Normalized 1-hour funding rate in decimal (e.g. 0.0001 = 1 bp/h = 87.6% APR).
    pub rate_1h_dec: f64,
    pub mark_px: f64,
    pub index_px: f64,
    pub funding_interval_h: f64,
    pub next_funding_ms: i64,
    pub tick_size: f64,
    pub step_size: f64,
    pub min_qty: f64,
    pub min_notional: f64,
    pub growth_mode: bool,
    pub recv_ms: i64,
    pub seq: u64,
}

/// Identified cross-venue funding arbitrage opportunity.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Opportunity {
    pub symbol: String,
    pub category: AssetCategory,
    pub long_venue: Venue,
    pub short_venue: Venue,
    pub maker_venue: Venue,
    pub maker_side: Side,
    pub taker_venue: Venue,
    pub taker_side: Side,
    pub long_rate_1h: f64,
    pub short_rate_1h: f64,
    pub gross_spread_1h: f64,
    pub gross_apr_pct: f64,
    /// Entry one-way cost in bps (entry fees + entry directional slippage).
    pub entry_cost_bps: f64,
    /// Exit one-way cost in bps (both legs taker fees + exit directional slippage).
    pub exit_cost_bps: f64,
    /// Total round-trip cost in bps = entry_cost_bps + exit_cost_bps.
    pub rt_cost_bps: f64,
    pub payback_hours: f64,
    pub net_apr_pct: f64,
    pub bottleneck_top5_usd: f64,
    pub recommended_notional_usd: f64,
    pub mid_dev_bps: f64,
    pub long_mid: f64,
    pub short_mid: f64,
    pub detected_ms: i64,
}

impl Opportunity {
    pub fn pair_key(&self) -> String {
        format!("{}:{}:{}", self.symbol, self.long_venue, self.short_venue)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PairState {
    Flat,
    MakerResting,
    HedgingTaker,
    PairedActive,
    Closing,
    ReconcileRequired,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderStatus {
    /// Submitted to exchange; fill status not yet confirmed (e.g., Lighter sendTx accepted).
    Submitted,
    /// Confirmed resting on orderbook.
    Resting,
    /// Partially filled; remaining quantity may still be resting.
    PartiallyFilled,
    /// Terminal: fully filled.
    Filled,
    /// Terminal: cancelled (with optional partial fill before cancel).
    Cancelled,
    /// Terminal: rejected before entering book.
    Rejected,
    /// Ambiguous: timeout, transport error, or malformed response; requires reconciliation before retry.
    Unknown,
}

impl OrderStatus {
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            OrderStatus::Filled | OrderStatus::Cancelled | OrderStatus::Rejected
        )
    }

    pub fn is_open_or_ambiguous(&self) -> bool {
        !self.is_terminal()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderRole {
    EntryMaker,
    EntryTaker,
    HedgeTaker,
    CloseMaker,
    CloseLeg,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FeeStatus {
    /// Exchange response omitted the fee field; zero amount MUST NOT be treated as confirmed zero fee.
    #[default]
    Missing,
    /// Exchange explicitly reported a 0.0 fee (or verified zero-fee tier).
    ConfirmedZero,
    /// Exchange explicitly reported a non-zero fee amount.
    Reported,
}

impl FeeStatus {
    /// Classifies an optional exchange-reported fee into `(fee_usd, FeeStatus)`.
    pub fn from_optional_fee(opt: Option<f64>) -> (f64, Self) {
        match opt {
            Some(v) if v.is_finite() => {
                let a = v.abs();
                if a > 1e-12 {
                    (a, FeeStatus::Reported)
                } else {
                    (0.0, FeeStatus::ConfirmedZero)
                }
            }
            _ => (0.0, FeeStatus::Missing),
        }
    }
}

/// Persistent tracked order for P0-1/2/3/4, P1-3/4/6, P2-4.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TrackedOrder {
    pub client_order_id: String,
    pub exchange_order_id: String,
    pub pair_id: String,
    pub venue: Venue,
    pub symbol: String,
    pub raw_symbol: String,
    pub market_id: String,
    pub side: Side,
    pub order_type: OrderType,
    pub role: OrderRole,
    pub price: f64,
    pub qty: f64,
    pub reduce_only: bool,
    pub tick_size: f64,
    pub step_size: f64,
    pub status: OrderStatus,
    pub cum_filled_qty: f64,
    /// Cumulative filled quote notional (USD) for exact incremental VWAP calculation (R3-05).
    #[serde(default)]
    pub cum_filled_notional: f64,
    pub hedged_qty: f64,
    pub avg_fill_px: f64,
    pub cum_fee_usd: f64,
    #[serde(default)]
    pub fee_status: FeeStatus,
    pub cancel_requested: bool,
    /// Number of cancel RPC attempts made for this order (for exponential backoff & storm prevention).
    #[serde(default)]
    pub cancel_attempts: u32,
    /// Timestamp (ms) of the most recent cancel attempt.
    #[serde(default)]
    pub last_cancel_ms: i64,
    /// Earliest timestamp (ms) at which another cancel attempt is allowed.
    #[serde(default)]
    pub next_cancel_ms: i64,
    /// Count of consecutive clean (not-open + position-matched) verifications after cancel `not found`.
    #[serde(default)]
    pub cancel_verify_clean_count: u32,
    pub strategy_owned: bool,
    pub placed_ms: i64,
    pub updated_ms: i64,
}

/// Private order update event (from exchange WS or REST reconciliation query).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderUpdateEvent {
    pub client_order_id: String,
    pub exchange_order_id: String,
    pub venue: Venue,
    pub symbol: String,
    pub status: OrderStatus,
    /// Cumulative filled quantity for this order (idempotent).
    pub cum_filled_qty: f64,
    pub avg_fill_px: f64,
    /// Cumulative fee in USD for this order (idempotent).
    pub cum_fee_usd: f64,
    #[serde(default)]
    pub fee_status: FeeStatus,
    pub ts_ms: i64,
    pub reason: Option<String>,
}

/// Idempotent funding settlement record (P2-1).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FundingSettlement {
    pub settlement_id: String,
    pub pair_id: String,
    pub venue: Venue,
    pub symbol: String,
    /// Positive = received funding; negative = paid funding.
    pub amount_usd: f64,
    /// Exchange settlement timestamp (ms).
    pub ts_ms: i64,
    /// Local backfill/ingestion timestamp (ms), distinct from exchange settlement time `ts_ms`.
    #[serde(default)]
    pub recorded_ms: Option<i64>,
}

/// Individual execution fill record for deduplicated historical reconciliation & dual-leg PnL audit.
#[allow(dead_code)]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecutionFill {
    pub fill_id: String,
    pub venue: Venue,
    pub symbol: String,
    pub order_id: String,
    pub side: Side,
    pub qty: f64,
    pub price: f64,
    /// Explicit `None` when exchange omitted the fee field; `Some(0.0)` only when confirmed zero.
    pub fee_usd: Option<f64>,
    pub fee_status: FeeStatus,
    /// Exchange execution / settlement timestamp (ms).
    pub executed_ts_ms: i64,
    /// Local ingestion / backfill timestamp (ms).
    pub backfilled_ts_ms: i64,
}

/// Active hedged (or transitioning) two-leg funding arbitrage position.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PairPosition {
    pub pair_id: String,
    pub symbol: String,
    pub category: AssetCategory,
    pub long_venue: Venue,
    pub short_venue: Venue,
    pub long_raw_symbol: String,
    pub short_raw_symbol: String,
    pub long_market_id: String,
    pub short_market_id: String,
    pub long_tick_size: f64,
    pub long_step_size: f64,
    pub short_tick_size: f64,
    pub short_step_size: f64,
    pub state: PairState,
    pub target_notional_usd: f64,
    pub long_qty: f64,
    pub short_qty: f64,
    pub long_entry_px: f64,
    pub short_entry_px: f64,
    pub entry_basis_bps: f64,
    pub opened_ms: i64,
    pub updated_ms: i64,
    pub accrued_funding_usd: f64,
    pub realized_fees_usd: f64,
    pub active_maker_order: Option<TrackedOrder>,
    pub pending_orders: Vec<TrackedOrder>,
    pub unhedged_since_ms: Option<i64>,
    pub low_carry_ticks: u32,
}

impl PairPosition {
    pub fn pair_key(&self) -> String {
        format!("{}:{}:{}", self.symbol, self.long_venue, self.short_venue)
    }

    pub fn unhedged_qty(&self) -> f64 {
        (self.long_qty - self.short_qty).abs()
    }

    pub fn unhedged_notional_usd(&self, ref_mid: f64) -> f64 {
        self.unhedged_qty() * ref_mid
    }

    pub fn has_open_or_ambiguous_orders(&self) -> bool {
        if let Some(ref mk) = self.active_maker_order {
            if mk.status.is_open_or_ambiguous() {
                return true;
            }
        }
        self.pending_orders
            .iter()
            .any(|o| o.status.is_open_or_ambiguous())
    }

    pub fn is_confirmed_flat(&self) -> bool {
        self.long_qty.abs() < 1e-9
            && self.short_qty.abs() < 1e-9
            && !self.has_open_or_ambiguous_orders()
    }

    #[allow(dead_code)]
    pub fn gross_notional_usd(&self, long_mid: f64, short_mid: f64) -> f64 {
        self.long_qty * long_mid + self.short_qty * short_mid
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderRequest {
    pub client_order_id: String,
    pub venue: Venue,
    pub symbol: String,
    pub raw_symbol: String,
    pub market_id: String,
    pub side: Side,
    pub order_type: OrderType,
    pub price: f64,
    pub qty: f64,
    pub reduce_only: bool,
    pub tick_size: f64,
    pub step_size: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderAck {
    pub client_order_id: String,
    pub exchange_order_id: String,
    pub venue: Venue,
    pub symbol: String,
    pub side: Side,
    pub status: OrderStatus,
    pub filled_qty: f64,
    pub avg_fill_px: f64,
    pub fee_usd: f64,
    #[serde(default)]
    pub fee_status: FeeStatus,
    pub reason: Option<String>,
    pub ts_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CancelRequest {
    pub venue: Venue,
    pub symbol: String,
    pub raw_symbol: String,
    pub market_id: String,
    pub client_order_id: String,
    pub exchange_order_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CancelAck {
    pub confirmed_cancelled: bool,
    /// Optional terminal order state if the exchange returned fill/cancel info atomically.
    pub terminal_status: Option<OrderStatus>,
    pub cum_filled_qty: Option<f64>,
    pub avg_fill_px: Option<f64>,
    pub cum_fee_usd: Option<f64>,
    #[serde(default)]
    pub fee_status: FeeStatus,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderQuery {
    pub venue: Venue,
    pub symbol: String,
    pub raw_symbol: String,
    pub market_id: String,
    pub client_order_id: String,
    pub exchange_order_id: String,
    /// Original order quantity so query handlers (e.g. RISEx) can distinguish Filled vs PartiallyFilled.
    #[serde(default)]
    pub expected_qty: f64,
}

/// Account snapshot for startup reconciliation and per-venue margin risk guards (P1-4).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct VenueSnapshot {
    pub venue: Option<Venue>,
    /// Signed position by canonical symbol (+long, -short).
    pub positions: HashMap<String, f64>,
    /// Open order IDs currently resting on the venue.
    pub open_order_ids: Vec<String>,
    /// Optional mapping from exchange `order_id` -> `client_order_index` / `client_order_id`
    /// so pending `cid:` orders (e.g. Lighter) reconcile cleanly without false untracked alerts.
    #[serde(default)]
    pub open_order_client_ids: HashMap<String, String>,
    /// Total account equity in USD (collateral + unrealized PnL), if reported by the venue.
    #[serde(default)]
    pub equity_usd: Option<f64>,
    /// Free / available margin in USD for opening new positions, if reported by the venue.
    #[serde(default)]
    pub available_margin_usd: Option<f64>,
}

/// Quantizes `value` down to a multiple of `step` (if `step > 0`).
pub fn quantize_floor(value: f64, step: f64) -> f64 {
    if step <= 0.0 || !step.is_finite() || !value.is_finite() {
        return value;
    }
    ((value / step) + 1e-12).floor() * step
}

/// Quantizes `price` to nearest `tick` (or floor for buy / ceil for sell if needed).
pub fn quantize_price(price: f64, tick: f64, side: Side) -> f64 {
    if tick <= 0.0 || !tick.is_finite() || !price.is_finite() {
        return price;
    }
    match side {
        Side::Buy => ((price / tick) + 1e-12).floor() * tick,
        Side::Sell => ((price / tick) - 1e-12).ceil() * tick,
    }
}

fn gcd_u128(mut a: u128, mut b: u128) -> u128 {
    while b != 0 {
        let t = a % b;
        a = b;
        b = t;
    }
    a
}

/// Computes the exact least common multiple (LCM) step size across two legs (P1-5)
/// using 1e8 fixed-point integer arithmetic so e.g. `common_step_size(0.02, 0.03) == 0.06`.
pub fn common_step_size(step_a: f64, step_b: f64) -> f64 {
    const SCALE: f64 = 1e8;
    match (step_a > 0.0 && step_a.is_finite(), step_b > 0.0 && step_b.is_finite()) {
        (true, true) => {
            let a = (step_a * SCALE).round() as u128;
            let b = (step_b * SCALE).round() as u128;
            if a == 0 || b == 0 {
                return step_a.max(step_b);
            }
            let g = gcd_u128(a, b);
            let lcm = (a / g).saturating_mul(b);
            (lcm as f64) / SCALE
        }
        (true, false) => step_a,
        (false, true) => step_b,
        (false, false) => 0.0,
    }
}
