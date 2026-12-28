pub mod arcus;
pub mod bulk;
pub mod entropy;
pub mod funding;
pub mod lighter;
pub mod ondo;
pub mod reconcile;
pub mod risex;

use crate::config::{Arb5Config, LiveCredentials};
use crate::marketdata::MarketState;
use crate::types::{
    AssetCategory, CancelAck, CancelRequest, ExecutionFill, FeeStatus, OrderAck, OrderQuery,
    OrderRequest, OrderStatus, OrderType, TrackedOrder, Venue, VenueSnapshot,
};
use anyhow::{bail, Result};
use async_trait::async_trait;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use tracing::{info, warn};
use uuid::Uuid;

/// Normalizes venue-specific raw market symbols (e.g. `BTC-USD`, `io:NVDA`, `XAU-USD`, `WTI-PERP`)
/// into the canonical base symbol used by `arb5-gateway` and the strategy ledger.
pub fn normalize_symbol(raw: &str) -> String {
    let mut s = raw.trim().to_ascii_uppercase();
    if let Some((_, rhs)) = s.split_once(':') {
        s = rhs.to_string();
    }
    if let Some(stripped) = s.strip_suffix(".P") {
        s = stripped.to_string();
    }
    if let Some((lhs, _)) = s.split_once('/') {
        s = lhs.to_string();
    }
    for suf in [
        "-USDC-PERP",
        "-USDT-PERP",
        "-USD-PERP",
        "-PERP",
        "_PERP",
        "-USDC",
        "-USDT",
        "-USD",
        "PERP",
        "USDC",
        "USDT",
    ] {
        if s.len() > suf.len() && s.ends_with(suf) {
            s.truncate(s.len() - suf.len());
            break;
        }
    }
    if s.len() > 3 && s.ends_with("USD") && s != "EURUSD" && s != "GBPUSD" && s != "AUDUSD" && s != "NZDUSD" {
        s.truncate(s.len() - 3);
    }
    let s = s.trim_end_matches(['-', '_']);
    match s {
        "XAU" => "GOLD".to_string(),
        "XAG" => "SILVER".to_string(),
        "WTI" => "CL".to_string(),
        "BRENTOIL" => "BRENT".to_string(),
        "SPACEX" => "SPCX".to_string(),
        other => other.to_string(),
    }
}

#[async_trait]
pub trait VenueExecutor: Send + Sync {
    #[allow(dead_code)]
    fn venue(&self) -> Venue;
    async fn place_order(&self, req: &OrderRequest) -> Result<OrderAck>;
    async fn cancel_order(&self, req: &CancelRequest) -> Result<CancelAck>;
    async fn query_order(&self, req: &OrderQuery) -> Result<OrderAck>;
    async fn query_account_snapshot(&self) -> Result<VenueSnapshot>;
    async fn funding_history(&self, _since_ms: i64) -> Result<Vec<funding::Payment>> {
        bail!("account funding unavailable")
    }
    async fn execution_fills_history(&self, _since_ms: i64) -> Result<Vec<ExecutionFill>> {
        bail!("execution fills history unavailable")
    }
}

#[derive(Debug, Clone)]
struct PaperRestingOrder {
    req: OrderRequest,
    filled_qty: f64,
    avg_fill_px: f64,
    fee_usd: f64,
    status: OrderStatus,
}

/// Deterministic paper-trading matching engine (P2-3):
/// - `OrderType::Alo` rests on the book (`OrderStatus::Resting`, `filled_qty = 0.0`) until
///   matched by `on_market_tick` when market price touches/crosses the resting quote (or `auto_fill_maker`).
/// - `OrderType::Ioc` only fills against actual top-N book liquidity within the limit price.
/// - Tracks resting paper orders so `cancel_order` respects strategy ownership & cancel races.
pub struct PaperMatchEngine {
    pub auto_fill_maker: bool,
    resting_orders: Mutex<HashMap<String, PaperRestingOrder>>,
}

impl Default for PaperMatchEngine {
    fn default() -> Self {
        Self {
            auto_fill_maker: false,
            resting_orders: Mutex::new(HashMap::new()),
        }
    }
}

impl PaperMatchEngine {
    /// Drives resting paper ALO orders against live book updates (P2-3):
    /// - Buy ALO fills when best_ask <= resting price (or mid crosses <= resting price)
    /// - Sell ALO fills when best_bid >= resting price (or mid crosses >= resting price)
    pub fn on_market_tick(&self, cfg: &Arb5Config, state: &MarketState) {
        let mut guard = self.resting_orders.lock().unwrap();
        for ord in guard.values_mut() {
            if ord.status.is_terminal() {
                continue;
            }
            let Some(book) = state.books.get(&(ord.req.venue, ord.req.symbol.clone())) else {
                continue;
            };
            let fund = state.fundings.get(&(ord.req.venue, ord.req.symbol.clone()));
            let cat = fund.map(|f| f.category).unwrap_or(AssetCategory::Crypto);
            let growth = fund.map(|f| f.growth_mode).unwrap_or(false);
            let (maker_bps, _) = cfg.fee_bps(ord.req.venue, cat, growth);

            let touched_avail = match ord.req.side {
                crate::types::Side::Buy => book
                    .best_ask()
                    .and_then(|(ask_px, ask_sz)| {
                        if ask_px <= ord.req.price + 1e-12 {
                            Some(ask_sz)
                        } else {
                            None
                        }
                    }),
                crate::types::Side::Sell => book
                    .best_bid()
                    .and_then(|(bid_px, bid_sz)| {
                        if bid_px >= ord.req.price - 1e-12 {
                            Some(bid_sz)
                        } else {
                            None
                        }
                    }),
            };
            if let Some(avail_sz) = touched_avail {
                let rem = (ord.req.qty - ord.filled_qty).max(0.0);
                let fill_delta = rem.min(avail_sz);
                if fill_delta > 1e-12 {
                    ord.filled_qty += fill_delta;
                    ord.avg_fill_px = ord.req.price;
                    ord.fee_usd += (fill_delta * ord.req.price) * (maker_bps / 10_000.0);
                    if ord.filled_qty >= ord.req.qty - 1e-9 {
                        ord.status = OrderStatus::Filled;
                    } else {
                        ord.status = OrderStatus::PartiallyFilled;
                    }
                }
            }
        }
    }
}

/// Routes orders either to `PaperMatchEngine` (default) or to live/custom `VenueExecutor`s.
pub struct ExecutionRouter {
    live: bool,
    cfg: Arb5Config,
    executors: HashMap<Venue, Arc<dyn VenueExecutor>>,
    pub paper: PaperMatchEngine,
}

impl ExecutionRouter {
    pub fn is_live(&self) -> bool {
        self.live
    }

    pub fn new_paper(cfg: Arb5Config) -> Self {
        Self {
            live: false,
            cfg,
            executors: HashMap::new(),
            paper: PaperMatchEngine::default(),
        }
    }

    #[cfg(test)]
    pub fn new_with_custom_executors(
        cfg: Arb5Config,
        executors: HashMap<Venue, Arc<dyn VenueExecutor>>,
    ) -> Self {
        Self {
            live: true,
            cfg,
            executors,
            paper: PaperMatchEngine::default(),
        }
    }

    pub fn new_live(cfg: Arb5Config, creds: &LiveCredentials) -> Result<Self> {
        let mut executors: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();

        if let (Some(vc), Some(pk)) = (cfg.venue_cfg(Venue::Bulk), creds.bulk_private_key.as_deref())
        {
            if vc.enabled {
                let ex = bulk::BulkExecutor::new_with_account(
                    &vc.rest_url,
                    pk,
                    creds.bulk_account_pubkey.as_deref(),
                )?;
                executors.insert(Venue::Bulk, Arc::new(ex));
                info!("initialized live BULK executor (bulk-keychain Ed25519)");
            }
        }
        if let (Some(vc), Some(api_key), Some(pk_hex)) = (
            cfg.venue_cfg(Venue::Arcus),
            creds.arcus_api_key.as_deref(),
            creds.arcus_private_key_hex.as_deref(),
        ) {
            if vc.enabled {
                let ex = arcus::ArcusExecutor::new(
                    &vc.rest_url,
                    api_key,
                    pk_hex,
                    creds.arcus_account_id.as_deref(),
                )?;
                executors.insert(Venue::Arcus, Arc::new(ex));
                info!("initialized live ARCUS executor (Ed25519 Scheme 1&2)");
            }
        }
        if let (Some(vc), Some(lib_path), Some(pk_hex)) = (
            cfg.venue_cfg(Venue::Lighter),
            creds.lighter_signer_lib_path.as_deref(),
            creds.lighter_api_private_key_hex.as_deref(),
        ) {
            if vc.enabled {
                match lighter::LighterExecutor::new(
                    &vc.rest_url,
                    lib_path,
                    pk_hex,
                    creds.lighter_chain_id,
                    creds.lighter_api_key_index,
                    creds.lighter_account_index,
                ) {
                    Ok(ex) => {
                        executors.insert(Venue::Lighter, Arc::new(ex));
                        info!("initialized live LIGHTER executor (ABI-verified C-ABI FFI)");
                    }
                    Err(e) => {
                        warn!(error = %e, "LIGHTER executor disabled due to ABI/init failure");
                    }
                }
            }
        }
        if let (Some(vc), Some(pk_hex)) = (
            cfg.venue_cfg(Venue::EntropyHl),
            creds.entropy_eth_private_key_hex.as_deref(),
        ) {
            if vc.enabled {
                let ex = entropy::EntropyExecutor::new_with_dex(
                    &vc.rest_url,
                    pk_hex,
                    creds.entropy_user_address.as_deref(),
                    creds.entropy_vault_address.as_deref(),
                    vc.hip3_dex.as_deref(),
                )?;
                executors.insert(Venue::EntropyHl, Arc::new(ex));
                info!(
                    hip3_dex = vc.hip3_dex.as_deref().unwrap_or("io"),
                    "initialized live ENTROPY (Hyperliquid HIP-3) executor (EIP-712 L1)"
                );
            }
        }
        if let (Some(vc), Some(pk_hex)) = (
            cfg.venue_cfg(Venue::Risex),
            creds.risex_eth_private_key_hex.as_deref(),
        ) {
            if vc.enabled {
                let ex = risex::RisexExecutor::new(
                    &vc.rest_url,
                    pk_hex,
                    creds.risex_account_address.as_deref(),
                    creds.risex_target_address.as_deref(),
                    creds.risex_verifying_contract.as_deref(),
                    vc.chain_id.unwrap_or(4153),
                )?;
                executors.insert(Venue::Risex, Arc::new(ex));
                info!("initialized live RISEX executor (V3 Permit EIP-712)");
            }
        }
        if let (Some(vc), Some(key_id), Some(secret)) = (
            cfg.venue_cfg(Venue::Ondo),
            creds.ondo_api_key_id.as_deref(),
            creds.ondo_api_secret.as_deref(),
        ) {
            if vc.enabled {
                let ex = ondo::OndoExecutor::new(&vc.rest_url, key_id, secret)?;
                executors.insert(Venue::Ondo, Arc::new(ex));
                info!("initialized live ONDO PERPS executor (HMAC-SHA256)");
            }
        }

        if executors.len() < 2 {
            bail!(
                "live mode requires verified executors for at least 2 enabled exchanges (initialized {})",
                executors.len()
            );
        }

        Ok(Self {
            live: true,
            cfg,
            executors,
            paper: PaperMatchEngine::default(),
        })
    }

    /// Returns the exact set of venues that are BOTH enabled in config AND backed by an available executor (P1-2).
    pub fn available_venues(&self) -> HashSet<Venue> {
        if self.live {
            self.executors
                .keys()
                .copied()
                .filter(|v| self.cfg.is_venue_enabled(*v))
                .collect()
        } else {
            Venue::ALL
                .into_iter()
                .filter(|v| self.cfg.is_venue_enabled(*v))
                .collect()
        }
    }

    pub fn funding_sources(&self) -> Vec<(Venue, Arc<dyn VenueExecutor>)> {
        self.executors.iter().filter(|(v, _)| funding::supported(**v) && self.cfg.is_venue_enabled(**v))
            .map(|(&v, ex)| (v, ex.clone())).collect()
    }

    pub fn fill_history_sources(&self) -> Vec<(Venue, Arc<dyn VenueExecutor>)> {
        self.executors
            .iter()
            .filter(|(v, _)| matches!(**v, Venue::Bulk) && self.cfg.is_venue_enabled(**v))
            .map(|(&v, ex)| (v, ex.clone()))
            .collect()
    }

    pub fn has_venue(&self, venue: Venue) -> bool {
        self.available_venues().contains(&venue)
    }

    pub fn on_market_tick(&self, state: &MarketState) {
        if !self.live {
            self.paper.on_market_tick(&self.cfg, state);
        }
    }

    pub async fn place_order(&self, req: &OrderRequest, state: &MarketState) -> Result<OrderAck> {
        if !self.live {
            return Ok(self.simulate_paper_order(req, state));
        }
        let ex = self
            .executors
            .get(&req.venue)
            .ok_or_else(|| anyhow::anyhow!("no live executor configured for venue {}", req.venue))?;
        ex.place_order(req).await
    }

    pub async fn cancel_order(&self, req: &CancelRequest) -> Result<CancelAck> {
        if !self.live {
            let mut guard = self.paper.resting_orders.lock().unwrap();
            let removed = guard.remove(&req.exchange_order_id);
            let (_, fee_status) = FeeStatus::from_optional_fee(removed.as_ref().map(|o| o.fee_usd));
            return Ok(CancelAck {
                confirmed_cancelled: true,
                terminal_status: Some(
                    removed
                        .as_ref()
                        .filter(|o| o.status == OrderStatus::Filled)
                        .map(|_| OrderStatus::Filled)
                        .unwrap_or(OrderStatus::Cancelled),
                ),
                cum_filled_qty: removed.as_ref().map(|o| o.filled_qty),
                avg_fill_px: removed.as_ref().map(|o| o.avg_fill_px),
                cum_fee_usd: removed.as_ref().map(|o| o.fee_usd),
                fee_status,
                reason: if removed.is_some() {
                    None
                } else {
                    Some("already_closed_in_paper".into())
                },
            });
        }
        let ex = self
            .executors
            .get(&req.venue)
            .ok_or_else(|| anyhow::anyhow!("no live executor configured for venue {}", req.venue))?;
        ex.cancel_order(req).await
    }

    pub async fn query_order(&self, req: &OrderQuery) -> Result<OrderAck> {
        if !self.live {
            let guard = self.paper.resting_orders.lock().unwrap();
            let now_ms = chrono::Utc::now().timestamp_millis();
            if let Some(o) = guard.get(&req.exchange_order_id) {
                let (_, fee_status) = FeeStatus::from_optional_fee(Some(o.fee_usd));
                return Ok(OrderAck {
                    client_order_id: o.req.client_order_id.clone(),
                    exchange_order_id: req.exchange_order_id.clone(),
                    venue: o.req.venue,
                    symbol: o.req.symbol.clone(),
                    side: o.req.side,
                    status: o.status,
                    filled_qty: o.filled_qty,
                    avg_fill_px: o.avg_fill_px,
                    fee_usd: o.fee_usd,
                    fee_status,
                    reason: None,
                    ts_ms: now_ms,
                });
            }
            return Ok(OrderAck {
                client_order_id: req.client_order_id.clone(),
                exchange_order_id: req.exchange_order_id.clone(),
                venue: req.venue,
                symbol: req.symbol.clone(),
                side: crate::types::Side::Buy,
                status: OrderStatus::Cancelled,
                filled_qty: 0.0,
                avg_fill_px: 0.0,
                fee_usd: 0.0,
                fee_status: FeeStatus::ConfirmedZero,
                reason: Some("not_resting_in_paper".into()),
                ts_ms: now_ms,
            });
        }
        let ex = self
            .executors
            .get(&req.venue)
            .ok_or_else(|| anyhow::anyhow!("no live executor configured for venue {}", req.venue))?;
        ex.query_order(req).await
    }

    pub async fn query_account_snapshot(&self, venue: Venue) -> Result<VenueSnapshot> {
        if !self.live {
            return Ok(VenueSnapshot {
                venue: Some(venue),
                ..Default::default()
            });
        }
        let ex = self
            .executors
            .get(&venue)
            .ok_or_else(|| anyhow::anyhow!("no live executor for {venue}"))?;
        ex.query_account_snapshot().await
    }

    pub async fn query_all_snapshots(&self) -> HashMap<Venue, Result<VenueSnapshot>> {
        let mut out = HashMap::new();
        if !self.live {
            return out;
        }
        for (&v, ex) in &self.executors {
            out.insert(v, ex.query_account_snapshot().await);
        }
        out
    }

    /// Cancels ONLY orders owned by this strategy (`strategy_owned == true`) on shutdown (P1-6).
    /// Never issues account-wide `cancel_all` so co-located strategies on shared accounts remain untouched.
    /// Returns the list of orders whose cancellation could NOT be confirmed.
    pub async fn cancel_strategy_orders(&self, orders: &[TrackedOrder]) -> Vec<(String, String)> {
        let mut unconfirmed = Vec::new();
        for ord in orders {
            if !ord.strategy_owned || ord.status.is_terminal() {
                continue;
            }
            if ord.exchange_order_id.is_empty() {
                warn!(
                    client_order_id = %ord.client_order_id,
                    venue = %ord.venue,
                    "cannot cancel strategy order without exchange_order_id; retaining for reconciliation"
                );
                unconfirmed.push((
                    ord.client_order_id.clone(),
                    "missing_exchange_order_id".to_string(),
                ));
                continue;
            }
            let req = CancelRequest {
                venue: ord.venue,
                symbol: ord.symbol.clone(),
                raw_symbol: ord.raw_symbol.clone(),
                market_id: ord.market_id.clone(),
                client_order_id: ord.client_order_id.clone(),
                exchange_order_id: ord.exchange_order_id.clone(),
            };
            match self.cancel_order(&req).await {
                Ok(ack) if ack.confirmed_cancelled => {
                    info!(
                        client_order_id = %ord.client_order_id,
                        exchange_order_id = %ord.exchange_order_id,
                        venue = %ord.venue,
                        "cancelled strategy-owned order on shutdown"
                    );
                }
                Ok(ack) => {
                    let reason = ack.reason.unwrap_or_else(|| "cancel_unconfirmed".into());
                    warn!(
                        client_order_id = %ord.client_order_id,
                        venue = %ord.venue,
                        %reason,
                        "shutdown cancel NOT confirmed; keeping tracked"
                    );
                    unconfirmed.push((ord.client_order_id.clone(), reason));
                }
                Err(e) => {
                    warn!(
                        client_order_id = %ord.client_order_id,
                        venue = %ord.venue,
                        error = %e,
                        "shutdown cancel RPC failed; keeping tracked"
                    );
                    unconfirmed.push((ord.client_order_id.clone(), e.to_string()));
                }
            }
        }
        unconfirmed
    }

    /// Realistic L2 orderbook paper simulator (P2-3).
    fn simulate_paper_order(&self, req: &OrderRequest, state: &MarketState) -> OrderAck {
        let now_ms = chrono::Utc::now().timestamp_millis();
        let book = match state.books.get(&(req.venue, req.symbol.clone())) {
            Some(b) => b,
            None => {
                return OrderAck {
                    client_order_id: req.client_order_id.clone(),
                    exchange_order_id: format!("paper-rej-{}", &Uuid::new_v4().to_string()[..8]),
                    venue: req.venue,
                    symbol: req.symbol.clone(),
                    side: req.side,
                    status: OrderStatus::Rejected,
                    filled_qty: 0.0,
                    avg_fill_px: 0.0,
                    fee_usd: 0.0,
                    fee_status: FeeStatus::ConfirmedZero,
                    reason: Some("no_book".into()),
                    ts_ms: now_ms,
                };
            }
        };

        let fund = state.fundings.get(&(req.venue, req.symbol.clone()));
        let cat = fund.map(|f| f.category).unwrap_or(AssetCategory::Crypto);
        let growth = fund.map(|f| f.growth_mode).unwrap_or(false);
        let (maker_bps, taker_bps) = self.cfg.fee_bps(req.venue, cat, growth);

        match req.order_type {
            OrderType::Alo => {
                // Reject ALO if it would cross the spread
                let would_cross = match req.side {
                    crate::types::Side::Buy => book
                        .best_ask()
                        .map(|(ask, _)| req.price >= ask)
                        .unwrap_or(false),
                    crate::types::Side::Sell => book
                        .best_bid()
                        .map(|(bid, _)| req.price <= bid)
                        .unwrap_or(false),
                };
                if would_cross {
                    return OrderAck {
                        client_order_id: req.client_order_id.clone(),
                        exchange_order_id: String::new(),
                        venue: req.venue,
                        symbol: req.symbol.clone(),
                        side: req.side,
                        status: OrderStatus::Rejected,
                        filled_qty: 0.0,
                        avg_fill_px: 0.0,
                        fee_usd: 0.0,
                        fee_status: FeeStatus::ConfirmedZero,
                        reason: Some("alo_would_cross".into()),
                        ts_ms: now_ms,
                    };
                }
                let oid = format!("paper-mk-{}", &Uuid::new_v4().to_string()[..8]);
                if self.paper.auto_fill_maker {
                    let fee_usd = (req.price * req.qty) * (maker_bps / 10_000.0);
                    let (_, fee_status) = FeeStatus::from_optional_fee(Some(fee_usd));
                    OrderAck {
                        client_order_id: req.client_order_id.clone(),
                        exchange_order_id: oid,
                        venue: req.venue,
                        symbol: req.symbol.clone(),
                        side: req.side,
                        status: OrderStatus::Filled,
                        filled_qty: req.qty,
                        avg_fill_px: req.price,
                        fee_usd,
                        fee_status,
                        reason: None,
                        ts_ms: now_ms,
                    }
                } else {
                    // Realistic default: Maker rests in queue with 0 immediate fill (P2-3)
                    self.paper.resting_orders.lock().unwrap().insert(
                        oid.clone(),
                        PaperRestingOrder {
                            req: req.clone(),
                            filled_qty: 0.0,
                            avg_fill_px: 0.0,
                            fee_usd: 0.0,
                            status: OrderStatus::Resting,
                        },
                    );
                    OrderAck {
                        client_order_id: req.client_order_id.clone(),
                        exchange_order_id: oid,
                        venue: req.venue,
                        symbol: req.symbol.clone(),
                        side: req.side,
                        status: OrderStatus::Resting,
                        filled_qty: 0.0,
                        avg_fill_px: 0.0,
                        fee_usd: 0.0,
                        fee_status: FeeStatus::ConfirmedZero,
                        reason: None,
                        ts_ms: now_ms,
                    }
                }
            }
            OrderType::Ioc | OrderType::Gtc => {
                // Consume ONLY available book depth within limit price (P2-3)
                let (filled_qty, avg_px) = book.simulate_ioc_fill(req.side, req.qty, req.price);
                let fee_usd = if filled_qty > 0.0 {
                    (avg_px * filled_qty) * (taker_bps / 10_000.0)
                } else {
                    0.0
                };
                let (_, fee_status) = FeeStatus::from_optional_fee(Some(fee_usd));
                let status = if filled_qty >= req.qty - 1e-9 {
                    OrderStatus::Filled
                } else if filled_qty > 0.0 {
                    // IOC cancels unfilled remainder; report PartiallyFilled so engine knows exact fill
                    OrderStatus::PartiallyFilled
                } else {
                    OrderStatus::Cancelled
                };
                OrderAck {
                    client_order_id: req.client_order_id.clone(),
                    exchange_order_id: format!("paper-tk-{}", &Uuid::new_v4().to_string()[..8]),
                    venue: req.venue,
                    symbol: req.symbol.clone(),
                    side: req.side,
                    status,
                    filled_qty,
                    avg_fill_px: avg_px,
                    fee_usd,
                    fee_status,
                    reason: if filled_qty < req.qty - 1e-9 {
                        Some("insufficient_depth_within_limit".into())
                    } else {
                        None
                    },
                    ts_ms: now_ms,
                }
            }
        }
    }
}
