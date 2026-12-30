//! High-fidelity offline `SimExchange` and programmable `FaultInjector`.
//!
//! Implements `VenueGateway` deterministically with realistic orderbook matching,
//! resting Maker/IOC execution, paginated fill history, account snapshots, and
//! fine-grained fault injection covering all RPC/cancel/out-of-order/pagination failure modes.

use crate::fixed::{Bps, Price, Qty, SignedQty, Usd};
use crate::model::{
    normalize_currency, AccountSnapshot, BalanceBasis, BalanceReconcileScope, CancelOrderReceipt,
    CancelOrderRequest, FeeStatus, FillPage, FillRecord, FundingSettlement, FundingSettlementPage,
    FundingVoucher, GatewayError, OrderQueryReceipt, OrderQueryRequest, OrderReport, OrderStatus,
    OrderType, PlaceOrderReceipt, PlaceOrderRequest, Side, SnapshotOpenOrder, Venue, VenueGateway,
    DEFAULT_ACCOUNT_ENV, DEFAULT_ACCOUNT_ID,
};
use rustc_hash::FxHashMap;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

/// Programmable fault injected on `place_order`.
#[derive(Debug, Clone)]
pub enum PlaceFault {
    /// Order DOES land on the exchange (resting or filling), but RPC returns `TimeoutUnknown`.
    TimeoutLanded,
    /// Order NEVER reaches the exchange, RPC returns `TimeoutUnknown`.
    TimeoutDropped,
    /// Order lands and returns `Submitted` with a receiptless `"cid:<seq>"` exchange order ID.
    ReceiptlessCid,
    /// Exchange returns HTTP 200 business error (order not placed).
    Http200BusinessError(String),
    /// Rate limit error with retry_after_ms.
    RateLimited(i64),
    /// Override exact receipt status (e.g. `Rejected`, `Submitted`).
    ForceStatus(OrderStatus),
}

/// Programmable fault injected on `cancel_order`.
#[derive(Debug, Clone)]
pub enum CancelFault {
    /// Return non-terminal `PendingCancel` (order stays live on exchange!).
    PendingCancel,
    /// Return `NotFound` even though order is STILL live on exchange!
    NotFoundWhileLive,
    /// Order fills `qty` at `price` right during cancel, and cancel returns `NotFound`!
    NotFoundAfterFill { fill_qty: Qty, fill_px: Price },
    /// Order fills `fill_qty` during cancel race, then remaining quantity cancels (or full fills).
    RaceFill { fill_qty: Qty, fill_px: Price },
    /// Return rate limit error.
    RateLimited(i64),
    /// Return HTTP 200 business error / rejected cancel.
    BusinessReject(String),
}

/// Programmable fault injected on `query_order`.
#[derive(Debug, Clone)]
pub enum QueryFault {
    /// Return an exact crafted `OrderQueryReceipt` (e.g. regressing fill, zero-qty Filled, fee conflict).
    Override(OrderQueryReceipt),
    /// Return transport error.
    TransportError(String),
}

/// Programmable fault injected on `query_account_snapshot`.
#[derive(Debug, Clone)]
pub enum SnapshotFault {
    Fail(String),
    ExtraPosition { symbol: String, qty: SignedQty },
    ForeignOpenOrder(SnapshotOpenOrder),
}

/// Programmable fault injected on `fetch_fills_page`.
#[derive(Debug, Clone)]
pub enum FillPageFault {
    Error(String),
    MissingFields,
}

/// Queue-based programmable fault injector attached to a `SimExchange`.
#[derive(Debug, Default)]
pub struct FaultInjector {
    place_faults: VecDeque<PlaceFault>,
    cancel_faults: VecDeque<CancelFault>,
    query_faults: VecDeque<QueryFault>,
    snapshot_faults: VecDeque<SnapshotFault>,
    fill_page_faults: VecDeque<FillPageFault>,
    pub force_oid: Option<String>,
    pub omit_fee_on_ack: bool,
}

impl FaultInjector {
    pub fn push_place(&mut self, f: PlaceFault) {
        self.place_faults.push_back(f);
    }

    pub fn push_cancel(&mut self, f: CancelFault) {
        self.cancel_faults.push_back(f);
    }

    pub fn push_query(&mut self, f: QueryFault) {
        self.query_faults.push_back(f);
    }

    pub fn push_snapshot(&mut self, f: SnapshotFault) {
        self.snapshot_faults.push_back(f);
    }

    pub fn push_fill_page(&mut self, f: FillPageFault) {
        self.fill_page_faults.push_back(f);
    }
}

#[derive(Debug, Clone)]
struct SimOrder {
    client_order_id: String,
    exchange_order_id: String,
    symbol: String,
    side: Side,
    reduce_only: bool,
    price: Price,
    qty: Qty,
    status: OrderStatus,
    cum_filled_qty: Qty,
    cum_filled_notional: Usd,
    fee_status: FeeStatus,
    updated_ms: i64,
}

impl SimOrder {
    fn avg_px(&self) -> Price {
        self.cum_filled_notional
            .div_qty_to_price(self.cum_filled_qty)
            .unwrap_or(Price::ZERO)
    }

    fn to_report(&self, venue: Venue) -> OrderReport {
        OrderReport {
            venue,
            client_order_id: self.client_order_id.clone(),
            exchange_order_id: Some(self.exchange_order_id.clone()),
            status: self.status,
            cum_filled_qty: self.cum_filled_qty,
            avg_fill_px: self.avg_px(),
            fee_status: self.fee_status,
            ts_ms: self.updated_ms,
            ts_precision: Default::default(),
            reason: None,
        }
    }
}

#[derive(Debug)]
struct SimBook {
    best_bid: Price,
    best_ask: Price,
    depth_qty: Qty,
}

#[derive(Debug)]
struct SimState {
    ready: bool,
    native_reduce_only: bool,
    venue: Venue,
    account_id: Option<String>,
    maker_fee_bps: Bps,
    taker_fee_bps: Bps,
    auto_fill_maker: bool,
    now_ms: i64,
    next_oid: u64,
    next_fill_id: u64,
    books: FxHashMap<String, SimBook>,
    orders: FxHashMap<String, SimOrder>,
    oid_to_cid: FxHashMap<String, String>,
    positions: FxHashMap<String, SignedQty>,
    fills: Vec<FillRecord>,
    funding_settlements: Vec<FundingSettlement>,
    funding_vouchers: FxHashMap<String, FundingVoucher>,
    currency_balances: FxHashMap<String, Usd>,
    balance_basis: BalanceBasis,
    balance_scope: BalanceReconcileScope,
    balance_query_faults: VecDeque<GatewayError>,
    equity_usd: Usd,
    available_margin_usd: Usd,
    placed_requests: Vec<PlaceOrderRequest>,
    cancel_requests: Vec<CancelOrderRequest>,
    faults: FaultInjector,
}

impl SimState {
    fn compute_fee(&self, notional: Usd, is_maker: bool) -> FeeStatus {
        let bps = if is_maker {
            self.maker_fee_bps
        } else {
            self.taker_fee_bps
        };
        if bps == Bps::ZERO {
            FeeStatus::ConfirmedZero
        } else {
            FeeStatus::Reported(notional.mul_bps(bps))
        }
    }

    fn apply_fill(&mut self, cid: &str, fill_qty: Qty, fill_px: Price, is_maker: bool) {
        if fill_qty.is_zero() {
            return;
        }
        let now_ms = self.now_ms;
        let venue = self.venue;

        self.next_fill_id += 1;
        let fill_id = format!("{}-fill-{}", venue.as_str(), self.next_fill_id);

        let Some((ord_symbol, ord_side, ord_reduce_only, ord_rem)) =
            self.orders.get(cid).map(|o| {
                (
                    o.symbol.clone(),
                    o.side,
                    o.reduce_only,
                    o.qty.saturating_sub(o.cum_filled_qty),
                )
            })
        else {
            return;
        };

        // CRITICAL P1-9: Enforce match-time `reduce_only` clipping so two concurrent resting
        // reduce_only orders can NEVER reverse a position across zero!
        let mut actual_qty = fill_qty.min(ord_rem);
        if ord_reduce_only {
            let cur_pos = self
                .positions
                .get(&ord_symbol)
                .copied()
                .unwrap_or(SignedQty::ZERO);
            let reducible = match ord_side {
                Side::Sell if cur_pos.raw() > 0 => cur_pos.abs_qty(),
                Side::Buy if cur_pos.raw() < 0 => cur_pos.abs_qty(),
                _ => Qty::ZERO,
            };
            actual_qty = actual_qty.min(reducible);
            if actual_qty.is_zero() {
                if let Some(ord) = self.orders.get_mut(cid) {
                    if ord.status.is_active() {
                        ord.status = OrderStatus::Cancelled;
                        ord.updated_ms = now_ms;
                    }
                }
                return;
            }
        }
        if actual_qty.is_zero() {
            return;
        }

        let actual_notional = fill_px.mul_qty(actual_qty);
        let actual_fee = self.compute_fee(actual_notional, is_maker);
        let fill_fee = actual_fee;

        if let Some(ord) = self.orders.get_mut(cid) {
            ord.cum_filled_qty = ord.cum_filled_qty.saturating_add(actual_qty);
            ord.cum_filled_notional += actual_notional;
            let new_cum_fee = match (ord.fee_status, fill_fee) {
                (FeeStatus::Missing, f) => f,
                (FeeStatus::ConfirmedZero, FeeStatus::ConfirmedZero) => FeeStatus::ConfirmedZero,
                (FeeStatus::ConfirmedZero, FeeStatus::Reported(v)) => FeeStatus::Reported(v),
                (FeeStatus::Reported(a), FeeStatus::Reported(b)) => FeeStatus::Reported(a + b),
                (cur, _) => cur,
            };
            ord.fee_status = new_cum_fee;
            ord.updated_ms = now_ms;
            if ord.cum_filled_qty >= ord.qty || (ord_reduce_only && actual_qty < fill_qty) {
                ord.status = if ord.cum_filled_qty >= ord.qty {
                    OrderStatus::Filled
                } else {
                    OrderStatus::Cancelled
                };
            } else {
                ord.status = OrderStatus::PartiallyFilled;
            }

            let signed_delta = match ord.side {
                Side::Buy => actual_qty.to_signed(),
                Side::Sell => -actual_qty.to_signed(),
            };
            let pos = self
                .positions
                .entry(ord.symbol.clone())
                .or_insert(SignedQty::ZERO);
            *pos = *pos + signed_delta;

            self.fills.push(FillRecord {
                environment: DEFAULT_ACCOUNT_ENV.to_string(),
                venue,
                account_id: self
                    .account_id
                    .clone()
                    .unwrap_or_else(|| DEFAULT_ACCOUNT_ID.to_string()),
                fill_id,
                client_order_id: Some(ord.client_order_id.clone()),
                exchange_order_id: Some(ord.exchange_order_id.clone()),
                pair_id: None,
                symbol: ord.symbol.clone(),
                side: ord.side,
                qty: actual_qty,
                price: fill_px,
                fee_status: actual_fee,
                settle_ts_ms: now_ms,
                backfill_ts_ms: now_ms,
            });
        }
    }
}

/// Thread-safe handle to a deterministic offline simulated exchange.
#[derive(Clone)]
pub struct SimExchange {
    inner: Arc<Mutex<SimState>>,
}

impl SimExchange {
    pub fn new(venue: Venue, maker_fee_bps: Bps, taker_fee_bps: Bps) -> Self {
        Self {
            inner: Arc::new(Mutex::new(SimState {
                ready: true,
                native_reduce_only: true,
                venue,
                account_id: Some(format!("sim:{}", venue.as_str())),
                maker_fee_bps,
                taker_fee_bps,
                auto_fill_maker: false,
                now_ms: 1_700_000_000_000,
                next_oid: 1000,
                next_fill_id: 0,
                books: FxHashMap::default(),
                orders: FxHashMap::default(),
                oid_to_cid: FxHashMap::default(),
                positions: FxHashMap::default(),
                fills: Vec::new(),
                funding_settlements: Vec::new(),
                funding_vouchers: FxHashMap::default(),
                currency_balances: FxHashMap::default(),
                balance_basis: BalanceBasis::EquityWithUnrealized,
                balance_scope: BalanceReconcileScope::TotalEquityOnly,
                balance_query_faults: VecDeque::new(),
                equity_usd: Usd::from_dollars(10_000),
                available_margin_usd: Usd::from_dollars(8_000),
                placed_requests: Vec::new(),
                cancel_requests: Vec::new(),
                faults: FaultInjector::default(),
            })),
        }
    }

    pub fn set_time(&self, now_ms: i64) {
        self.inner.lock().unwrap().now_ms = now_ms;
    }

    pub fn set_ready(&self, ready: bool) {
        self.inner.lock().unwrap().ready = ready;
    }

    pub fn set_native_reduce_only(&self, supported: bool) {
        self.inner.lock().unwrap().native_reduce_only = supported;
    }

    pub fn set_account_id(&self, account_id: Option<impl Into<String>>) {
        self.inner.lock().unwrap().account_id = account_id.map(Into::into);
    }

    pub fn push_funding_settlement(&self, fs: FundingSettlement) {
        self.inner.lock().unwrap().funding_settlements.push(fs);
    }

    pub fn push_funding_settlement_with_voucher(
        &self,
        fs: FundingSettlement,
        voucher: FundingVoucher,
    ) {
        let mut st = self.inner.lock().unwrap();
        st.funding_vouchers
            .insert(fs.settlement_id.clone(), voucher);
        st.funding_settlements.push(fs);
    }

    pub fn set_currency_balance(&self, currency: &str, amount: Usd) {
        let mut st = self.inner.lock().unwrap();
        st.currency_balances
            .insert(normalize_currency(currency), amount);
        st.balance_scope = BalanceReconcileScope::PerCurrencyBalances;
    }

    pub fn remove_currency_balance(&self, currency: &str) {
        let mut st = self.inner.lock().unwrap();
        st.currency_balances.remove(&normalize_currency(currency));
    }

    pub fn set_balance_basis(&self, basis: BalanceBasis) {
        self.inner.lock().unwrap().balance_basis = basis;
    }

    pub fn set_balance_scope(&self, scope: BalanceReconcileScope) {
        self.inner.lock().unwrap().balance_scope = scope;
    }

    pub fn push_balance_query_fault(&self, err: GatewayError) {
        self.inner.lock().unwrap().balance_query_faults.push_back(err);
    }
    pub fn set_auto_fill_maker(&self, auto: bool) {
        self.inner.lock().unwrap().auto_fill_maker = auto;
    }

    pub fn set_book(&self, symbol: &str, best_bid: Price, best_ask: Price, depth_qty: Qty) {
        self.inner.lock().unwrap().books.insert(
            symbol.to_string(),
            SimBook {
                best_bid,
                best_ask,
                depth_qty,
            },
        );
    }

    pub fn set_margin(&self, equity_usd: Usd, available_margin_usd: Usd) {
        let mut st = self.inner.lock().unwrap();
        st.equity_usd = equity_usd;
        st.available_margin_usd = available_margin_usd;
    }

    pub fn set_position(&self, symbol: &str, qty: SignedQty) {
        self.inner
            .lock()
            .unwrap()
            .positions
            .insert(symbol.to_string(), qty);
    }

    pub fn with_faults<F: FnOnce(&mut FaultInjector)>(&self, f: F) {
        let mut st = self.inner.lock().unwrap();
        f(&mut st.faults);
    }

    /// Manually fill a resting order (partial or full) to test incremental fills & cancel races.
    pub fn trigger_fill(
        &self,
        client_order_id: &str,
        fill_qty: Qty,
        fill_px: Price,
        is_maker: bool,
    ) {
        let mut st = self.inner.lock().unwrap();
        st.apply_fill(client_order_id, fill_qty, fill_px, is_maker);
    }

    /// Naturally match resting Maker orders when market touches or crosses their limit price.
    pub fn match_resting_against_market(&self, symbol: &str, best_bid: Price, best_ask: Price) {
        let mut st = self.inner.lock().unwrap();
        let candidates: Vec<(String, Qty, Price)> = st
            .orders
            .values()
            .filter(|o| o.symbol == symbol && o.status.is_active())
            .filter_map(|o| {
                let touched = match o.side {
                    Side::Buy => best_ask.is_positive() && best_ask <= o.price,
                    Side::Sell => best_bid.is_positive() && best_bid >= o.price,
                };
                if touched {
                    Some((
                        o.client_order_id.clone(),
                        o.qty.saturating_sub(o.cum_filled_qty),
                        o.price,
                    ))
                } else {
                    None
                }
            })
            .collect();
        for (cid, rem, px) in candidates {
            st.apply_fill(&cid, rem, px, true);
        }
    }

    pub fn push_external_fill(&self, fill: FillRecord) {
        self.inner.lock().unwrap().fills.push(fill);
    }

    pub fn placed_requests(&self) -> Vec<PlaceOrderRequest> {
        self.inner.lock().unwrap().placed_requests.clone()
    }

    pub fn cancel_requests(&self) -> Vec<CancelOrderRequest> {
        self.inner.lock().unwrap().cancel_requests.clone()
    }

    pub fn position(&self, symbol: &str) -> SignedQty {
        self.inner
            .lock()
            .unwrap()
            .positions
            .get(symbol)
            .copied()
            .unwrap_or(SignedQty::ZERO)
    }

    pub fn open_order_count(&self) -> usize {
        self.inner
            .lock()
            .unwrap()
            .orders
            .values()
            .filter(|o| o.status.is_active())
            .count()
    }
}

impl VenueGateway for SimExchange {
    fn ready(&self) -> bool {
        self.inner.lock().unwrap().ready
    }
    fn supports_native_reduce_only(&self) -> bool {
        self.inner.lock().unwrap().native_reduce_only
    }
    fn is_simulated(&self) -> bool {
        true
    }
    fn advance_sim_clock(&self, now_ms: i64) {
        self.set_time(now_ms);
    }
    fn venue(&self) -> Venue {
        self.inner.lock().unwrap().venue
    }

    fn account_id(&self) -> Option<String> {
        self.inner.lock().unwrap().account_id.clone()
    }

    fn place_order(&self, req: &PlaceOrderRequest) -> Result<PlaceOrderReceipt, GatewayError> {
        let mut st = self.inner.lock().unwrap();
        st.placed_requests.push(req.clone());

        let fault = st.faults.place_faults.pop_front();
        match &fault {
            Some(PlaceFault::TimeoutDropped) => {
                return Err(GatewayError::TimeoutUnknown(
                    "injected_place_timeout_dropped".into(),
                ));
            }
            Some(PlaceFault::Http200BusinessError(msg)) => {
                return Err(GatewayError::BusinessError(msg.clone()));
            }
            Some(PlaceFault::RateLimited(ms)) => {
                return Err(GatewayError::RateLimited {
                    retry_after_ms: Some(*ms),
                    message: "injected_place_rate_limit".into(),
                });
            }
            _ => {}
        }

        // Idempotent duplicate client_order_id handling
        if let Some(existing) = st.orders.get(&req.client_order_id).cloned() {
            return Ok(PlaceOrderReceipt {
                client_order_id: existing.client_order_id.clone(),
                exchange_order_id: Some(existing.exchange_order_id.clone()),
                status: existing.status,
                cum_filled_qty: existing.cum_filled_qty,
                avg_fill_px: existing.avg_px(),
                fee_status: if st.faults.omit_fee_on_ack {
                    FeeStatus::Missing
                } else {
                    existing.fee_status
                },
                ts_ms: existing.updated_ms,
                reason: None,
            });
        }

        st.next_oid += 1;
        let oid = st
            .faults
            .force_oid
            .clone()
            .unwrap_or_else(|| format!("{}-oid-{}", st.venue.as_str(), st.next_oid));

        // Enforce reduce_only clipping against current exchange position
        let effective_qty = if req.reduce_only {
            let cur = st
                .positions
                .get(&req.symbol)
                .copied()
                .unwrap_or(SignedQty::ZERO);
            let reducible = match req.side {
                Side::Sell if cur.raw() > 0 => cur.abs_qty(),
                Side::Buy if cur.raw() < 0 => cur.abs_qty(),
                _ => Qty::ZERO,
            };
            req.qty.min(reducible)
        } else {
            req.qty
        };

        let mut ord = SimOrder {
            client_order_id: req.client_order_id.clone(),
            exchange_order_id: oid.clone(),
            symbol: req.symbol.clone(),
            side: req.side,
            reduce_only: req.reduce_only,
            price: req.price,
            qty: req.qty,
            status: OrderStatus::Resting,
            cum_filled_qty: Qty::ZERO,
            cum_filled_notional: Usd::ZERO,
            fee_status: FeeStatus::Missing,
            updated_ms: st.now_ms,
        };

        if let Some(PlaceFault::ForceStatus(forced)) = fault {
            ord.status = forced;
            st.oid_to_cid
                .insert(oid.clone(), req.client_order_id.clone());
            st.orders.insert(req.client_order_id.clone(), ord.clone());
            return Ok(PlaceOrderReceipt {
                client_order_id: ord.client_order_id,
                exchange_order_id: Some(ord.exchange_order_id),
                status: ord.status,
                cum_filled_qty: Qty::ZERO,
                avg_fill_px: Price::ZERO,
                fee_status: FeeStatus::Missing,
                ts_ms: ord.updated_ms,
                reason: Some("forced_status".into()),
            });
        }

        if req.reduce_only && effective_qty.is_zero() {
            ord.status = OrderStatus::Rejected;
            st.oid_to_cid
                .insert(oid.clone(), req.client_order_id.clone());
            st.orders.insert(req.client_order_id.clone(), ord.clone());
            return Ok(PlaceOrderReceipt {
                client_order_id: ord.client_order_id,
                exchange_order_id: Some(ord.exchange_order_id),
                status: OrderStatus::Rejected,
                cum_filled_qty: Qty::ZERO,
                avg_fill_px: Price::ZERO,
                fee_status: FeeStatus::ConfirmedZero,
                ts_ms: ord.updated_ms,
                reason: Some("reduce_only_zero_position".into()),
            });
        }

        st.oid_to_cid
            .insert(oid.clone(), req.client_order_id.clone());
        st.orders.insert(req.client_order_id.clone(), ord);

        // Execute IOC or auto-fill Maker
        match req.order_type {
            OrderType::Ioc => {
                let fill_info = st.books.get(&req.symbol).and_then(|bk| {
                    let (mkt_px, ok) = match req.side {
                        Side::Buy => (
                            bk.best_ask,
                            bk.best_ask.is_positive() && req.price >= bk.best_ask,
                        ),
                        Side::Sell => (
                            bk.best_bid,
                            bk.best_bid.is_positive() && req.price <= bk.best_bid,
                        ),
                    };
                    if ok {
                        Some((effective_qty.min(bk.depth_qty), mkt_px))
                    } else {
                        None
                    }
                });
                if let Some((fq, fpx)) = fill_info {
                    st.apply_fill(&req.client_order_id, fq, fpx, false);
                }
                if let Some(o) = st.orders.get_mut(&req.client_order_id) {
                    if o.cum_filled_qty >= o.qty && o.qty.is_positive() {
                        o.status = OrderStatus::Filled;
                    } else if o.cum_filled_qty.is_positive() {
                        // Partial IOC or reduce_only-clipped remainder expires/cancels immediately.
                        o.status = OrderStatus::Cancelled;
                    } else {
                        o.status = OrderStatus::Expired;
                    }
                }
            }
            OrderType::Alo | OrderType::Gtc => {
                if st.auto_fill_maker {
                    st.apply_fill(&req.client_order_id, effective_qty, req.price, true);
                }
            }
        }

        if matches!(fault, Some(PlaceFault::TimeoutLanded)) {
            return Err(GatewayError::TimeoutUnknown(
                "injected_place_timeout_landed".into(),
            ));
        }

        let final_ord = st.orders[&req.client_order_id].clone();
        if matches!(fault, Some(PlaceFault::ReceiptlessCid)) {
            let cid_oid = format!("cid:{}:0xsim", st.next_oid);
            return Ok(PlaceOrderReceipt {
                client_order_id: final_ord.client_order_id,
                exchange_order_id: Some(cid_oid),
                status: OrderStatus::Submitted,
                cum_filled_qty: Qty::ZERO,
                avg_fill_px: Price::ZERO,
                fee_status: FeeStatus::Missing,
                ts_ms: final_ord.updated_ms,
                reason: Some("receiptless_cid_tx".into()),
            });
        }

        Ok(PlaceOrderReceipt {
            client_order_id: final_ord.client_order_id.clone(),
            exchange_order_id: Some(final_ord.exchange_order_id.clone()),
            status: final_ord.status,
            cum_filled_qty: final_ord.cum_filled_qty,
            avg_fill_px: final_ord.avg_px(),
            fee_status: if st.faults.omit_fee_on_ack {
                FeeStatus::Missing
            } else {
                final_ord.fee_status
            },
            ts_ms: final_ord.updated_ms,
            reason: None,
        })
    }

    fn cancel_order(&self, req: &CancelOrderRequest) -> Result<CancelOrderReceipt, GatewayError> {
        let mut st = self.inner.lock().unwrap();
        st.cancel_requests.push(req.clone());

        let fault = st.faults.cancel_faults.pop_front();
        match fault {
            Some(CancelFault::PendingCancel) => {
                return Ok(CancelOrderReceipt::PendingCancel {
                    reason: Some("injected_pending_cancel".into()),
                });
            }
            Some(CancelFault::NotFoundWhileLive) => {
                return Ok(CancelOrderReceipt::NotFound {
                    reason: Some("injected_not_found_while_live".into()),
                });
            }
            Some(CancelFault::NotFoundAfterFill { fill_qty, fill_px }) => {
                st.apply_fill(&req.client_order_id, fill_qty, fill_px, true);
                if let Some(o) = st.orders.get_mut(&req.client_order_id) {
                    if o.status.is_active() {
                        o.status = OrderStatus::Cancelled;
                    }
                }
                return Ok(CancelOrderReceipt::NotFound {
                    reason: Some("injected_not_found_after_fill".into()),
                });
            }
            Some(CancelFault::RaceFill { fill_qty, fill_px }) => {
                st.apply_fill(&req.client_order_id, fill_qty, fill_px, true);
                if let Some(o) = st.orders.get_mut(&req.client_order_id) {
                    if o.cum_filled_qty >= o.qty {
                        o.status = OrderStatus::Filled;
                        return Ok(CancelOrderReceipt::AlreadyFilled {
                            cum_filled_qty: o.cum_filled_qty,
                            avg_fill_px: o.avg_px(),
                            fee_status: o.fee_status,
                        });
                    } else {
                        o.status = OrderStatus::Cancelled;
                        return Ok(CancelOrderReceipt::ConfirmedCancelled {
                            cum_filled_qty: Some(o.cum_filled_qty),
                            avg_fill_px: Some(o.avg_px()),
                            fee_status: o.fee_status,
                        });
                    }
                }
            }
            Some(CancelFault::RateLimited(ms)) => {
                return Err(GatewayError::RateLimited {
                    retry_after_ms: Some(ms),
                    message: "injected_cancel_rate_limit".into(),
                });
            }
            Some(CancelFault::BusinessReject(msg)) => {
                return Ok(CancelOrderReceipt::Rejected { reason: msg });
            }
            None => {}
        }

        let cid = if st.orders.contains_key(&req.client_order_id) {
            Some(req.client_order_id.clone())
        } else {
            req.exchange_order_id
                .as_ref()
                .and_then(|oid| st.oid_to_cid.get(oid).cloned())
        };

        let Some(cid) = cid else {
            return Ok(CancelOrderReceipt::NotFound {
                reason: Some("unknown_order".into()),
            });
        };

        let now_ms = st.now_ms;
        let ord = st.orders.get_mut(&cid).unwrap();
        match ord.status {
            OrderStatus::Filled => Ok(CancelOrderReceipt::AlreadyFilled {
                cum_filled_qty: ord.cum_filled_qty,
                avg_fill_px: ord.avg_px(),
                fee_status: ord.fee_status,
            }),
            OrderStatus::Cancelled | OrderStatus::Expired | OrderStatus::Rejected => {
                Ok(CancelOrderReceipt::ConfirmedCancelled {
                    cum_filled_qty: Some(ord.cum_filled_qty),
                    avg_fill_px: if ord.cum_filled_qty.is_positive() {
                        Some(ord.avg_px())
                    } else {
                        None
                    },
                    fee_status: ord.fee_status,
                })
            }
            _ => {
                ord.status = OrderStatus::Cancelled;
                ord.updated_ms = now_ms;
                Ok(CancelOrderReceipt::ConfirmedCancelled {
                    cum_filled_qty: Some(ord.cum_filled_qty),
                    avg_fill_px: if ord.cum_filled_qty.is_positive() {
                        Some(ord.avg_px())
                    } else {
                        None
                    },
                    fee_status: ord.fee_status,
                })
            }
        }
    }

    fn query_order(&self, req: &OrderQueryRequest) -> Result<OrderQueryReceipt, GatewayError> {
        let mut st = self.inner.lock().unwrap();
        if let Some(fault) = st.faults.query_faults.pop_front() {
            match fault {
                QueryFault::Override(receipt) => return Ok(receipt),
                QueryFault::TransportError(msg) => return Err(GatewayError::Transport(msg)),
            }
        }

        let cid = if st.orders.contains_key(&req.client_order_id) {
            Some(req.client_order_id.clone())
        } else {
            req.exchange_order_id
                .as_ref()
                .and_then(|oid| st.oid_to_cid.get(oid).cloned())
        };

        match cid.and_then(|c| st.orders.get(&c)) {
            Some(ord) => {
                // This is a fresh query observation, even if the order hasn't changed.
                let mut report = ord.to_report(st.venue);
                report.ts_ms = st.now_ms;
                Ok(OrderQueryReceipt::Found(report))
            }
            None => Ok(OrderQueryReceipt::NotFound),
        }
    }

    fn query_account_snapshot(&self) -> Result<AccountSnapshot, GatewayError> {
        let mut st = self.inner.lock().unwrap();
        let fault = st.faults.snapshot_faults.pop_front();
        if let Some(SnapshotFault::Fail(msg)) = fault {
            return Err(GatewayError::Transport(msg));
        }

        let mut positions: Vec<(String, SignedQty)> = st
            .positions
            .iter()
            .filter(|(_, q)| !q.is_zero())
            .map(|(s, q)| (s.clone(), *q))
            .collect();

        let mut open_orders: Vec<SnapshotOpenOrder> = st
            .orders
            .values()
            .filter(|o| o.status.is_active())
            .map(|o| SnapshotOpenOrder {
                exchange_order_id: o.exchange_order_id.clone(),
                client_order_id: Some(o.client_order_id.clone()),
                symbol: o.symbol.clone(),
                side: o.side,
                remaining_qty: o.qty.saturating_sub(o.cum_filled_qty),
            })
            .collect();

        match fault {
            Some(SnapshotFault::ExtraPosition { symbol, qty }) => {
                positions.push((symbol, qty));
            }
            Some(SnapshotFault::ForeignOpenOrder(ord)) => {
                open_orders.push(ord);
            }
            _ => {}
        }

        Ok(AccountSnapshot {
            venue: st.venue,
            account_id: st.account_id.clone(),
            positions,
            open_orders,
            equity_usd: Some(st.equity_usd),
            available_margin_usd: Some(st.available_margin_usd),
            ts_ms: st.now_ms,
        })
    }

    fn fetch_fills_page(
        &self,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<FillPage, GatewayError> {
        let mut st = self.inner.lock().unwrap();
        let fault = st.faults.fill_page_faults.pop_front();
        if let Some(FillPageFault::Error(msg)) = fault {
            return Err(GatewayError::Transport(msg));
        }

        let start: usize = cursor
            .unwrap_or("0")
            .parse()
            .map_err(|_| GatewayError::Malformed("invalid cursor".into()))?;
        let limit = limit.max(1);
        let total = st.fills.len();
        if start > total {
            return Err(GatewayError::Malformed("cursor beyond history".into()));
        }
        let end = start.saturating_add(limit).min(total);
        let fills = if start < total {
            st.fills[start..end].to_vec()
        } else {
            Vec::new()
        };
        let next_cursor = Some(end.to_string());

        Ok(FillPage {
            has_more: end < total,
            fills,
            next_cursor,
            has_missing_fields: matches!(fault, Some(FillPageFault::MissingFields)),
        })
    }

    fn fetch_funding_settlements_page(
        &self,
        since_ms: i64,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<FundingSettlementPage, GatewayError> {
        let st = self.inner.lock().unwrap();
        let filtered: Vec<FundingSettlement> = st
            .funding_settlements
            .iter()
            .filter(|f| f.settle_ts_ms >= since_ms)
            .cloned()
            .collect();
        let start: usize = cursor
            .unwrap_or("0")
            .parse()
            .map_err(|_| GatewayError::Malformed("invalid funding cursor".into()))?;
        let limit = limit.max(1);
        let total = filtered.len();
        if start > total {
            return Err(GatewayError::Malformed("funding cursor beyond history".into()));
        }
        let end = start.saturating_add(limit).min(total);
        let settlements = if start < total {
            filtered[start..end].to_vec()
        } else {
            Vec::new()
        };
        let vouchers: Vec<FundingVoucher> = settlements
            .iter()
            .filter_map(|s| st.funding_vouchers.get(&s.settlement_id).cloned())
            .collect();
        Ok(FundingSettlementPage {
            has_more: end < total,
            settlements,
            next_cursor: Some(end.to_string()),
            has_missing_fields: false,
            vouchers,
        })
    }

    fn query_account_balances(&self) -> Result<Vec<(String, Usd)>, GatewayError> {
        let mut st = self.inner.lock().unwrap();
        if let Some(err) = st.balance_query_faults.pop_front() {
            return Err(err);
        }
        let mut out: Vec<(String, Usd)> = st
            .currency_balances
            .iter()
            .map(|(k, v)| (k.clone(), *v))
            .collect();
        out.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(out)
    }

    fn balance_basis(&self) -> BalanceBasis {
        self.inner.lock().unwrap().balance_basis
    }

    fn balance_reconcile_scope(&self) -> BalanceReconcileScope {
        self.inner.lock().unwrap().balance_scope
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::oms::{PairPosition, PairState, SingleWriterOms};
    use crate::storage::Storage;
    use tempfile::tempdir;

    #[test]
    fn single_writer_oms_crash_recovery_preserves_close_intent_and_pending_hedge() {
        let dir = tempdir().unwrap();
        let db = dir.path().join("oms.db");
        let now_ms = 1_700_000_000_000i64;

        // Session 1: Open pair, fill Maker 0.6 SOL, submit Unknown hedge, persist close intent, crash!
        {
            let storage = Storage::open_file(&db).unwrap();
            let mut oms = SingleWriterOms::recover(storage, now_ms).unwrap();

            let pos = PairPosition::new(
                "pair-sol-1".into(),
                "SOL".into(),
                crate::model::AssetCategory::Crypto,
                Venue::Bulk,
                Venue::Lighter,
                Usd::from_dollars(185),
                Bps::ZERO,
                now_ms,
            );
            let mk = crate::model::TrackedOrder::new_pending(
                "cid-mk-1".into(),
                "pair-sol-1".into(),
                Venue::Bulk,
                "SOL".into(),
                Side::Buy,
                OrderType::Alo,
                crate::model::OrderRole::EntryMaker,
                false,
                Price::from_f64_lossy(185.0).unwrap(),
                Qty::from_int(1).unwrap(),
                now_ms,
            )
            .unwrap();
            oms.register_presubmit_order(Some(pos), mk, now_ms).unwrap();

            // Partial fill 0.6 SOL
            oms.apply_order_report(
                &OrderReport {
                    venue: Venue::Bulk,
                    client_order_id: "cid-mk-1".into(),
                    exchange_order_id: Some("bulk-oid-1".into()),
                    status: OrderStatus::PartiallyFilled,
                    cum_filled_qty: Qty::from_f64_lossy(0.6).unwrap(),
                    avg_fill_px: Price::from_f64_lossy(185.0).unwrap(),
                    fee_status: FeeStatus::ConfirmedZero,
                    ts_ms: now_ms + 100,
                    ts_precision: Default::default(),
                    reason: None,
                },
                now_ms + 100,
            )
            .unwrap();

            // Pre-submit hedge order then mark Unknown (RPC timeout)
            let hedge = crate::model::TrackedOrder::new_pending(
                "cid-hg-1".into(),
                "pair-sol-1".into(),
                Venue::Lighter,
                "SOL".into(),
                Side::Sell,
                OrderType::Ioc,
                crate::model::OrderRole::HedgeTaker,
                false,
                Price::from_f64_lossy(184.9).unwrap(),
                Qty::from_f64_lossy(0.6).unwrap(),
                now_ms + 150,
            )
            .unwrap();
            oms.register_presubmit_order(None, hedge, now_ms + 150)
                .unwrap();
            oms.mark_order_unknown("cid-hg-1", "rpc_timeout", now_ms + 200)
                .unwrap();

            // Crash! Drop oms without clean shutdown.
        }

        // Session 2: Recover from SQLite WAL
        {
            let storage = Storage::open_file(&db).unwrap();
            let oms = SingleWriterOms::recover(storage, now_ms + 5_000).unwrap();
            let pos = oms.position("pair-sol-1").unwrap();
            assert_eq!(pos.state, PairState::ReconcileRequired);
            assert_eq!(pos.long_qty, Qty::from_f64_lossy(0.6).unwrap());
            assert_eq!(pos.pending_hedge_qty, Qty::from_f64_lossy(0.6).unwrap());
            assert!(oms.has_inflight_hedge("pair-sol-1"));
            assert!(oms.has_reconcile_locks());
        }

        // Session 3: Persist close intent -> restart -> MUST refuse any non-reduce order!
        {
            let storage = Storage::open_file(&db).unwrap();
            let mut oms = SingleWriterOms::recover(storage, now_ms + 6_000).unwrap();
            oms.persist_close_intent("pair-sol-1", true, "risk_exit".into(), now_ms + 6_100)
                .unwrap();
        }
        {
            let storage = Storage::open_file(&db).unwrap();
            let mut oms = SingleWriterOms::recover(storage, now_ms + 7_000).unwrap();
            let pos = oms.position("pair-sol-1").unwrap();
            assert!(pos.close_intent_active);
            let bad_reopen = crate::model::TrackedOrder::new_pending(
                "cid-reopen".into(),
                "pair-sol-1".into(),
                Venue::Bulk,
                "SOL".into(),
                Side::Buy,
                OrderType::Alo,
                crate::model::OrderRole::EntryMaker,
                false,
                Price::from_f64_lossy(185.0).unwrap(),
                Qty::from_int(1).unwrap(),
                now_ms + 7_100,
            )
            .unwrap();
            assert!(
                oms.register_presubmit_order(None, bad_reopen, now_ms + 7_100)
                    .is_err(),
                "closing pair after restart MUST reject any non-reduce order!"
            );
        }
    }

    #[test]
    fn db_write_failure_rolls_back_in_memory_and_locks_reconcile() {
        let dir = tempdir().unwrap();
        let db = dir.path().join("dbfail.db");
        let storage = Storage::open_file(&db).unwrap();
        let hook = storage.fault_hook();
        let now_ms = 1_700_000_000_000i64;
        let mut oms = SingleWriterOms::recover(storage, now_ms).unwrap();

        hook.fail_next(1);
        let pos = PairPosition::new(
            "pair-fail".into(),
            "BTC".into(),
            crate::model::AssetCategory::Crypto,
            Venue::Bulk,
            Venue::Lighter,
            Usd::from_dollars(1000),
            Bps::ZERO,
            now_ms,
        );
        let ord = crate::model::TrackedOrder::new_pending(
            "cid-fail".into(),
            "pair-fail".into(),
            Venue::Bulk,
            "BTC".into(),
            Side::Buy,
            OrderType::Alo,
            crate::model::OrderRole::EntryMaker,
            false,
            Price::from_int(100_000).unwrap(),
            Qty::from_f64_lossy(0.01).unwrap(),
            now_ms,
        )
        .unwrap();
        assert!(oms
            .register_presubmit_order(Some(pos), ord, now_ms)
            .is_err());
        assert!(oms.position("pair-fail").is_none());
        assert!(oms.order("cid-fail").is_none());
        assert!(oms.has_reconcile_locks());
    }

    #[test]
    fn sim_exchange_fault_injection_matrix() {
        let ex = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
        ex.set_book(
            "SOL",
            Price::from_f64_lossy(184.95).unwrap(),
            Price::from_f64_lossy(185.05).unwrap(),
            Qty::from_int(100).unwrap(),
        );

        // 1. TimeoutLanded -> returns TimeoutUnknown, yet order IS resting on exchange!
        ex.with_faults(|f| f.push_place(PlaceFault::TimeoutLanded));
        let req = PlaceOrderRequest {
            client_order_id: "cid-1".into(),
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            side: Side::Buy,
            order_type: OrderType::Alo,
            role: crate::model::OrderRole::EntryMaker,
            price: Price::from_f64_lossy(184.95).unwrap(),
            qty: Qty::from_int(2).unwrap(),
            reduce_only: false,
        };
        assert!(matches!(
            ex.place_order(&req),
            Err(GatewayError::TimeoutUnknown(_))
        ));
        assert_eq!(ex.open_order_count(), 1);

        // 2. Cancel returns PendingCancel -> still live!
        ex.with_faults(|f| f.push_cancel(CancelFault::PendingCancel));
        let c_req = CancelOrderRequest {
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            client_order_id: "cid-1".into(),
            exchange_order_id: None,
        };
        assert!(matches!(
            ex.cancel_order(&c_req).unwrap(),
            CancelOrderReceipt::PendingCancel { .. }
        ));
        assert_eq!(ex.open_order_count(), 1);

        // 3. Cancel returns RaceFill (0.5 filled, remainder cancelled)
        ex.with_faults(|f| {
            f.push_cancel(CancelFault::RaceFill {
                fill_qty: Qty::from_f64_lossy(0.5).unwrap(),
                fill_px: Price::from_f64_lossy(184.95).unwrap(),
            })
        });
        let c_res = ex.cancel_order(&c_req).unwrap();
        match c_res {
            CancelOrderReceipt::ConfirmedCancelled { cum_filled_qty, .. } => {
                assert_eq!(cum_filled_qty, Some(Qty::from_f64_lossy(0.5).unwrap()));
            }
            other => panic!("expected ConfirmedCancelled with partial fill, got {other:?}"),
        }
        assert_eq!(
            ex.position("SOL"),
            Qty::from_f64_lossy(0.5).unwrap().to_signed()
        );
    }
}
