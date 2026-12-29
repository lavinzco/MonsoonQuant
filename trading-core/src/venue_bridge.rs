//! Offline ARB5 account and execution bridge. No sockets, credentials or signing.
//! The account channel cannot supply simulated write receipts. Those must be
//! separately bound to exact requests at construction by the test harness.
use crate::{
    engine::TradingEngine, fixed::*, ledger::Ledger, model::*,
    protocol_adapters::quantize_sig_figs_price,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashSet, VecDeque},
    sync::{
        atomic::{AtomicBool, AtomicI64, Ordering::SeqCst},
        Arc, Mutex,
    },
};

pub const ENABLED: [Venue; 4] = [Venue::Bulk, Venue::Lighter, Venue::EntropyHl, Venue::Ondo];
const TTL: i64 = 5000;

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AccountFrame {
    pub snapshot: AccountSnapshot,
    pub reports: Vec<OrderReport>,
    pub funding: Vec<FundingSettlement>,
    pub pages: Vec<History>,
}
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct History {
    pub after: Option<String>,
    pub page: FillPage,
}
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AccountBatch {
    pub version: u8,
    pub epoch: u64,
    pub seq: u64,
    pub accounts: [AccountFrame; 4],
}

/// Exact request matching also binds side, size, price and reduce-only.
/// Capture submission only for Lighter. Its sendTx ACK is never a fill.
pub enum Fixture {
    Place(PlaceOrderRequest, PlaceOrderReceipt),
    Cancel(CancelOrderRequest, CancelOrderReceipt),
    Lost,
}

fn valid(s: &str) -> bool {
    !s.is_empty() && s.len() <= 256 && s.trim() == s && !s.chars().any(char::is_control)
}
fn fresh(t: i64, now: i64) -> bool {
    t > 0 && (0..=TTL).contains(&now.saturating_sub(t))
}
fn malformed() -> CoreError {
    CoreError::InvariantViolation("incomplete or mismatched offline account batch".into())
}

impl AccountFrame {
    fn check(&self, v: Venue, id: &str, now: i64) -> bool {
        let s = &self.snapshot;
        let mut symbols = HashSet::new();
        let mut orders = HashSet::new();
        let mut clients = HashSet::new();
        let mut reports = HashSet::new();
        if s.venue != v
            || s.account_id.as_deref() != Some(id)
            || !fresh(s.ts_ms, now)
            || s.equity_usd.is_none()
            || s.available_margin_usd.is_none()
            || !s
                .positions
                .iter()
                .all(|(sym, _)| valid(sym) && symbols.insert(sym))
            || !s.open_orders.iter().all(|o| {
                valid(&o.symbol)
                    && valid(&o.exchange_order_id)
                    && orders.insert(&o.exchange_order_id)
                    && o.client_order_id
                        .as_ref()
                        .is_none_or(|c| valid(c) && clients.insert(c))
                    && o.remaining_qty.is_positive()
            })
            || !self.reports.iter().all(|r| {
                r.venue == v
                    && valid(&r.client_order_id)
                    && reports.insert(&r.client_order_id)
                    && r.exchange_order_id.as_deref().is_none_or(valid)
                    && r.ts_ms > 0
                    && r.ts_ms <= s.ts_ms
                    && r.cum_filled_qty.is_positive() == r.avg_fill_px.is_positive()
                    && (!matches!(r.status, OrderStatus::Filled | OrderStatus::PartiallyFilled)
                        || r.cum_filled_qty.is_positive())
            })
            || !self.funding.iter().all(|f| {
                f.venue == v
                    && valid(&f.symbol)
                    && valid(&f.settlement_id)
                    && f.settle_ts_ms > 0
                    && f.settle_ts_ms <= s.ts_ms
            })
            || !(1..=64).contains(&self.pages.len())
        {
            return false;
        }
        let mut tokens = HashSet::new();
        let mut after = self.pages[0].after.as_deref();
        if let Some(a) = after {
            if !valid(a) {
                return false;
            }
            tokens.insert(a);
        }
        for (i, h) in self.pages.iter().enumerate() {
            let p = &h.page;
            let Some(next) = p.next_cursor.as_deref() else {
                return false;
            };
            if after != h.after.as_deref()
                || !valid(next)
                || (!tokens.insert(next)
                    && (p.has_more || Some(next) != after || !p.fills.is_empty()))
                || p.has_missing_fields
                || p.has_more != (i + 1 < self.pages.len())
                || (p.has_more && p.fills.is_empty())
                || p.fills.len() > 256
                || !p.fills.iter().all(|f| {
                    f.venue == v
                        && Ledger::is_valid_fill_record(f)
                        && valid(&f.fill_id)
                        && valid(&f.symbol)
                        && f.settle_ts_ms <= s.ts_ms
                        && f.backfill_ts_ms >= f.settle_ts_ms
                        && f.backfill_ts_ms <= now
                })
            {
                return false;
            }
            after = Some(next);
        }
        true
    }
}

#[derive(Default)]
struct Fence {
    healthy: AtomicBool,
    unknown: AtomicBool,
    clock: AtomicI64,
}
struct Gateway {
    venue: Venue,
    id: String,
    fence: Arc<Fence>,
    frame: Mutex<Option<AccountFrame>>,
    script: Mutex<VecDeque<Fixture>>,
    attempted: Mutex<HashSet<String>>,
}
impl Gateway {
    fn uncertain<T>(&self) -> Result<T, GatewayError> {
        self.fence.unknown.store(true, SeqCst);
        Err(GatewayError::TimeoutUnknown(
            "unconfirmed offline write".into(),
        ))
    }
    fn read<T>(&self, f: impl FnOnce(&AccountFrame) -> Option<T>) -> Result<T, GatewayError> {
        if let Ok(g) = self.frame.lock() {
            if let Some(a) = g
                .as_ref()
                .filter(|a| fresh(a.snapshot.ts_ms, self.fence.clock.load(SeqCst)))
            {
                if let Some(out) = f(a) {
                    return Ok(out);
                }
            }
        }
        self.fence.healthy.store(false, SeqCst);
        Err(GatewayError::Transport(
            "account evidence unavailable".into(),
        ))
    }
    fn take(&self) -> Option<Fixture> {
        self.script.lock().ok()?.pop_front()
    }
}
impl VenueGateway for Gateway {
    fn is_simulated(&self) -> bool {
        true
    }
    fn venue(&self) -> Venue {
        self.venue
    }
    fn account_id(&self) -> Option<String> {
        Some(self.id.clone())
    }
    fn advance_sim_clock(&self, t: i64) {
        self.fence.clock.fetch_max(t, SeqCst);
    }
    fn ready(&self) -> bool {
        self.fence.healthy.load(SeqCst)
            && !self.fence.unknown.load(SeqCst)
            && self.read(|_| Some(())).is_ok()
    }
    fn place_order(&self, r: &PlaceOrderRequest) -> Result<PlaceOrderReceipt, GatewayError> {
        if !self.ready()
            || r.venue != self.venue
            || !valid(&r.client_order_id)
            || !valid(&r.symbol)
            || !r.qty.is_positive()
            || !r.price.is_positive()
            || (r.role.requires_reduce_only() && !r.reduce_only)
            || (r.venue == Venue::EntropyHl
                && quantize_sig_figs_price(r.price, 5, 6, r.side) != r.price)
            || !self
                .attempted
                .lock()
                .is_ok_and(|mut ids| ids.insert(r.client_order_id.clone()))
        {
            return self.uncertain();
        }
        let Some(Fixture::Place(expected, ack)) = self.take() else {
            return self.uncertain();
        };
        if expected != *r
            || ack.client_order_id != r.client_order_id
            || ack.exchange_order_id.as_deref().is_some_and(|s| !valid(s))
            || !fresh(ack.ts_ms, self.fence.clock.load(SeqCst))
            || ack.cum_filled_qty > r.qty
            || ack.cum_filled_qty.is_positive() != ack.avg_fill_px.is_positive()
            || (r.venue == Venue::Lighter
                && !matches!(ack.status, OrderStatus::Submitted | OrderStatus::Rejected))
            || !match ack.status {
                OrderStatus::Submitted | OrderStatus::Resting | OrderStatus::Rejected => {
                    !ack.cum_filled_qty.is_positive()
                }
                OrderStatus::Filled => ack.cum_filled_qty == r.qty,
                OrderStatus::PartiallyFilled => {
                    ack.cum_filled_qty.is_positive() && ack.cum_filled_qty < r.qty
                }
                _ => false,
            }
        {
            return self.uncertain();
        }
        Ok(ack)
    }
    fn cancel_order(&self, r: &CancelOrderRequest) -> Result<CancelOrderReceipt, GatewayError> {
        // Cancels stay available during outages, but never infer terminality from transport success.
        if r.venue != self.venue
            || !valid(&r.client_order_id)
            || !valid(&r.symbol)
            || r.exchange_order_id.as_deref().is_some_and(|s| !valid(s))
        {
            return self.uncertain();
        }
        match self.take() {
            Some(Fixture::Cancel(expected, ack)) if expected == *r => {
                match &ack {
                    CancelOrderReceipt::AlreadyFilled {
                        cum_filled_qty,
                        avg_fill_px,
                        ..
                    } if !cum_filled_qty.is_positive() || !avg_fill_px.is_positive() => {
                        return self.uncertain()
                    }
                    CancelOrderReceipt::ConfirmedCancelled {
                        cum_filled_qty,
                        avg_fill_px,
                        ..
                    } if cum_filled_qty.is_some_and(Qty::is_positive)
                        != avg_fill_px.is_some_and(Price::is_positive) =>
                    {
                        return self.uncertain()
                    }
                    _ => {}
                }
                Ok(ack)
            }
            _ => self.uncertain(),
        }
    }
    fn query_order(&self, r: &OrderQueryRequest) -> Result<OrderQueryReceipt, GatewayError> {
        self.read(|a| {
            if r.venue != self.venue || !valid(&r.client_order_id) || !valid(&r.symbol) {
                return None;
            }
            Some(
                a.reports
                    .iter()
                    .find(|x| {
                        x.client_order_id == r.client_order_id
                            && (r.exchange_order_id.is_none()
                                || x.exchange_order_id == r.exchange_order_id)
                    })
                    .cloned()
                    .map(OrderQueryReceipt::Found)
                    .unwrap_or_else(|| {
                        OrderQueryReceipt::Unknown("no positive order evidence".into())
                    }),
            )
        })
    }
    fn query_account_snapshot(&self) -> Result<AccountSnapshot, GatewayError> {
        self.read(|a| Some(a.snapshot.clone()))
    }
    fn fetch_fills_page(&self, c: Option<&str>, limit: usize) -> Result<FillPage, GatewayError> {
        self.read(|a| {
            if limit == 0 {
                return None;
            }
            if let Some(h) = a.pages.iter().find(|h| h.after.as_deref() == c) {
                return (h.page.fills.len() <= limit).then(|| h.page.clone());
            }
            // A repeated poll at the confirmed boundary of the same fresh capture.
            let last = &a.pages.last()?.page;
            (c == last.next_cursor.as_deref()).then(|| FillPage {
                fills: vec![],
                ..last.clone()
            })
        })
    }
}

/// Single-writer driver. A session starts with sequence 1 and a full capture.
/// After any fault a higher epoch must replay from the persisted P0 boundary.
pub struct AccountBridge {
    gateways: [Arc<Gateway>; 4],
    fence: Arc<Fence>,
    epoch: u64,
    seq: u64,
}
impl AccountBridge {
    pub fn attach(
        engine: &mut TradingEngine,
        ids: [String; 4],
        scripts: [VecDeque<Fixture>; 4],
    ) -> Result<Self, CoreError> {
        if engine.configured_venues() != ENABLED
            || !engine.ems.gateways().is_empty()
            || !ids.iter().all(|s| valid(s))
        {
            return Err(malformed());
        }
        let fence = Arc::new(Fence::default());
        let mut scripts = scripts.into_iter();
        let gateways = std::array::from_fn(|i| {
            Arc::new(Gateway {
                venue: ENABLED[i],
                id: ids[i].clone(),
                fence: fence.clone(),
                frame: Mutex::new(None),
                script: Mutex::new(scripts.next().unwrap()),
                attempted: Mutex::default(),
            })
        });
        for gateway in &gateways {
            engine.register_gateway(gateway.clone())?;
        }
        if engine.ems.gateways().len() != 4 {
            return Err(malformed());
        }
        Ok(Self {
            gateways,
            fence,
            epoch: 0,
            seq: 0,
        })
    }
    /// EOF, transport loss or idle timeout. Close all lanes before attempting any cancel.
    pub fn disconnect(&mut self, e: &mut TradingEngine, now: i64) -> Result<(), CoreError> {
        self.fence.healthy.store(false, SeqCst);
        self.seq = 0;
        for g in &self.gateways {
            *g.frame.lock().unwrap_or_else(|p| p.into_inner()) = None;
        }
        let mut result = Ok(());
        for venue in ENABLED {
            if let Err(err) = e.on_event(CoreEvent::VenueFeedDisconnected {
                venue,
                ts_ms: now,
                reason: "account channel lost".into(),
            }) {
                result = Err(err)
            }
        }
        result
    }
    pub fn ingest(
        &mut self,
        e: &mut TradingEngine,
        line: &[u8],
        now: i64,
    ) -> Result<(), CoreError> {
        if let Err(err) = self.apply(e, line, now) {
            self.disconnect(e, now)?;
            return Err(err);
        }
        Ok(())
    }
    fn apply(&mut self, e: &mut TradingEngine, line: &[u8], now: i64) -> Result<(), CoreError> {
        let was_up = self.fence.healthy.swap(false, SeqCst);
        if line.len() > 8 * 1024 * 1024 || now < self.fence.clock.fetch_max(now, SeqCst) {
            return Err(malformed());
        }
        let b: AccountBatch = serde_json::from_slice(line).map_err(|_| malformed())?;
        let reconnect = b.epoch > self.epoch && b.seq == 1;
        if b.version != 1
            || !(reconnect
                || (was_up
                    && self.seq > 0
                    && b.epoch == self.epoch
                    && self.seq.checked_add(1) == Some(b.seq)))
        {
            return Err(malformed());
        }
        for (a, g) in b.accounts.iter().zip(&self.gateways) {
            let v = g.venue;
            let gw: Arc<dyn VenueGateway> = g.clone();
            if !e.ems.gateway(v).is_some_and(|x| Arc::ptr_eq(x, &gw))
                || !a.check(v, &g.id, now)
                || a.pages[0].after.as_ref()
                    != e.ledger.watermark(v).and_then(|w| w.cursor.as_ref())
                || g.frame
                    .lock()
                    .map_err(|_| malformed())?
                    .as_ref()
                    .is_some_and(|prev| a.snapshot.ts_ms < prev.snapshot.ts_ms)
            {
                return Err(malformed());
            }
        }
        if reconnect && self.seq != 0 {
            self.disconnect(e, now)?
        }
        self.epoch = b.epoch;
        for (a, g) in b.accounts.iter().zip(&self.gateways) {
            *g.frame.lock().map_err(|_| malformed())? = Some(a.clone());
        }
        if reconnect {
            for venue in ENABLED {
                e.on_event(CoreEvent::VenueFeedReconnected { venue, ts_ms: now })?
            }
        }
        for a in b.accounts {
            let v = a.snapshot.venue;
            for r in a.reports {
                if !e
                    .oms
                    .order(&r.client_order_id)
                    .is_some_and(|o| o.venue == v)
                {
                    return Err(malformed());
                }
                e.on_event_at(CoreEvent::OrderUpdate(r), now)?;
            }
            for f in a.funding {
                e.on_event_at(CoreEvent::FundingSettlement(f), now)?
            }
            if !e
                .backfill_fills_page(v, 256, now)?
                .is_some_and(|p| p.complete && p.invalid_records == 0 && p.fee_conflicts == 0)
            {
                return Err(malformed());
            }
        }
        e.reconcile_snapshots(now)?;
        if e.has_reconcile_barrier()
            || e.oms.has_reconcile_locks()
            || e.ledger.pending_count() != 0
            || e.risk.is_halted()
            || self.fence.unknown.load(SeqCst)
            || self
                .gateways
                .iter()
                .any(|g| g.query_account_snapshot().is_err())
        {
            return Err(malformed());
        }
        self.seq = b.seq;
        self.fence.healthy.store(true, SeqCst);
        Ok(())
    }
}
impl Drop for AccountBridge {
    fn drop(&mut self) {
        self.fence.healthy.store(false, SeqCst)
    }
}
