//! Read-Only Shadow Runner, Legacy Config/SQLite Compatibility Checker, Strict NDJSON Stream
//! Loader, and Same-Stream New-vs-Legacy Diff Report Generator.
//!
//! Hard Safety Invariants:
//! - `ReadOnlyShadowGateway` physically blocks `place_order` and `cancel_order` and counts every
//!   attempted write call (`write_calls == 0` is strictly enforced).
//! - `ShadowRunner` runs `TradingEngine` strictly under `ExecutionEnvironment::Shadow` with an
//!   isolated SQLite WAL database (verified via `OutputPathGuard`, never aliasing legacy DBs).
//! - `inspect_legacy_arb5_sqlite_readonly` and `legacy_summary_from_sqlite_readonly` open legacy
//!   `funding-arb-5ex` SQLite databases strictly with `SQLITE_OPEN_READ_ONLY` + `PRAGMA query_only = ON`.
//! - `FeeStatus` counts are dynamically recomputed from the authoritative deduplicated `Ledger`
//!   (never stale after `Missing -> Reported` upgrades).
//! - Non-drill CLI comparison NEVER fabricates an empty default legacy baseline and NEVER self-copies
//!   new-side summaries as legacy output; missing or malformed inputs fail closed!

use crate::engine::{EngineConfig, TradingEngine};
use crate::fixed::{Bps, Price, Qty, SignedQty, Usd};
use crate::model::{
    AccountSnapshot, AssetCategory, CancelOrderReceipt, CancelOrderRequest, CoreError, CoreEvent,
    FeeStatus, FillPage, FillRecord, FundingSettlement, GatewayError, OrderQueryReceipt,
    OrderQueryRequest, OrderReport, OrderRole, OrderStatus, OrderType, PlaceOrderReceipt,
    PlaceOrderRequest, Side, StrategyIntent, TrackedOrder, Venue, VenueGateway,
};
use crate::oms::{PairPosition, PairState};
use crate::path_guard::{sha256_hex, IsolatedSqliteSnapshot, OutputPathGuard};
use crate::protocol_adapters::{
    normalize_symbol, parse_venue_capabilities_from_toml,
    parse_venue_capabilities_from_toml_checked,
};
use crate::replay::{load_arb5_ndjson_events, ReplayLoadSummary};
use crate::risk::{RiskDecision, RiskManager};
use crate::storage::{AtomicWriteBatch, PersistedStopLoss, Storage};
use crate::strategies::funding_arb::{FundingArbConfig, FundingArbStrategy};
use crate::strategies::{ExecutionEnvironment, Strategy, StrategyContext};
use rusqlite::{Connection, OpenFlags};
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use std::io::BufRead;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// Read-only gateway wrapper that physically blocks ALL order writes (`place_order` / `cancel_order`)
/// while permitting read-only queries (`query_order`, `query_account_snapshot`, `fetch_fills_page`).
pub struct ReadOnlyShadowGateway<G: VenueGateway> {
    inner: G,
    write_calls: AtomicUsize,
    read_calls: AtomicUsize,
}

impl<G: VenueGateway> ReadOnlyShadowGateway<G> {
    pub fn new(inner: G) -> Self {
        Self {
            inner,
            write_calls: AtomicUsize::new(0),
            read_calls: AtomicUsize::new(0),
        }
    }

    pub fn inner(&self) -> &G {
        &self.inner
    }

    /// Total write attempts (`place_order` + `cancel_order`). MUST remain `0` in Shadow Mode!
    #[inline]
    pub fn write_calls(&self) -> usize {
        self.write_calls.load(Ordering::SeqCst)
    }

    #[inline]
    pub fn read_calls(&self) -> usize {
        self.read_calls.load(Ordering::SeqCst)
    }
}

impl<G: VenueGateway> VenueGateway for ReadOnlyShadowGateway<G> {
    fn is_simulated(&self) -> bool {
        self.inner.is_simulated()
    }

    fn ready(&self) -> bool {
        self.inner.ready()
    }

    fn advance_sim_clock(&self, now_ms: i64) {
        self.inner.advance_sim_clock(now_ms);
    }

    fn venue(&self) -> Venue {
        self.inner.venue()
    }

    fn account_id(&self) -> Option<String> {
        self.inner.account_id()
    }

    fn place_order(&self, req: &PlaceOrderRequest) -> Result<PlaceOrderReceipt, GatewayError> {
        self.write_calls.fetch_add(1, Ordering::SeqCst);
        Err(GatewayError::BusinessError(format!(
            "SHADOW_READ_ONLY_WRITE_BLOCKED: place_order {} on {} forbidden in shadow mode",
            req.client_order_id, req.venue
        )))
    }

    fn cancel_order(&self, req: &CancelOrderRequest) -> Result<CancelOrderReceipt, GatewayError> {
        self.write_calls.fetch_add(1, Ordering::SeqCst);
        Err(GatewayError::BusinessError(format!(
            "SHADOW_READ_ONLY_WRITE_BLOCKED: cancel_order {} on {} forbidden in shadow mode",
            req.client_order_id, req.venue
        )))
    }

    fn query_order(&self, req: &OrderQueryRequest) -> Result<OrderQueryReceipt, GatewayError> {
        self.read_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.query_order(req)
    }

    fn query_account_snapshot(&self) -> Result<AccountSnapshot, GatewayError> {
        self.read_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.query_account_snapshot()
    }

    fn fetch_fills_page(
        &self,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<FillPage, GatewayError> {
        self.read_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.fetch_fills_page(cursor, limit)
    }
}

/// Strategy intent paired with its independent Risk decision observed in Shadow Mode.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShadowIntentDecision {
    pub ts_ms: i64,
    pub kind: String,
    pub pair_id: String,
    pub symbol: String,
    pub long_venue: Option<Venue>,
    pub short_venue: Option<Venue>,
    pub qty_raw: Option<i64>,
    pub risk_allowed: bool,
    pub risk_veto_reason: Option<String>,
}

/// Summarized per-tick or end-of-stream state snapshot from `ShadowRunner` or independent legacy source.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EngineStreamSummary {
    pub last_ts_ms: i64,
    pub intents: Vec<ShadowIntentDecision>,
    /// Net signed positions by `(venue, symbol)` in `SignedQty::raw()`.
    pub net_positions: Vec<(Venue, String, i64)>,
    pub gross_trade_pnl_raw: i128,
    pub total_fees_raw: i128,
    pub total_funding_raw: i128,
    pub realized_net_pnl_raw: i128,
    pub unrealized_pnl_raw: Option<i128>,
    pub fee_missing_count: usize,
    pub fee_confirmed_zero_count: usize,
    pub fee_reported_count: usize,
    pub risk_halted: bool,
    pub risk_latch_reason: Option<String>,
    pub active_reconcile_locks: Vec<String>,
    pub protective_cancel_events: usize,
    pub gateway_write_calls: usize,
    /// Provenance: authoritative account identity / ledger_identity bound to this run.
    #[serde(default)]
    pub account_identity: Option<String>,
    /// Provenance: first event timestamp observed in the input stream.
    #[serde(default)]
    pub stream_first_ts_ms: Option<i64>,
    /// Provenance: last event timestamp observed in the input stream.
    #[serde(default)]
    pub stream_last_ts_ms: Option<i64>,
    /// Provenance: SHA-256 hex digest of the exact input stream bytes.
    #[serde(default)]
    pub stream_sha256_hex: Option<String>,
    /// Provenance: SHA-256 hex digest of the exact config bytes.
    #[serde(default)]
    pub config_sha256_hex: Option<String>,
    /// Provenance: initial state fingerprint (content-bound hash of initial DB + active orders +
    /// opening ledger PnL + stop-loss JSON, or `clean_start`).
    #[serde(default)]
    pub initial_state_identity: Option<String>,
    /// Optional explicit per-venue account identity mapping `(venue, account_id)`.
    #[serde(default)]
    pub venue_account_identities: Vec<(Venue, String)>,
    /// Fields that cannot be observed from this baseline source (e.g. raw legacy SQLite without trajectory).
    #[serde(default)]
    pub unobservable_fields: Vec<String>,
}

impl EngineStreamSummary {
    /// Validate internal mathematical & state consistency of a stream summary (rejects contradictory
    /// PnL equations, inverted stream windows, duplicate position keys, or contradictory halt state).
    pub fn validate_internal_consistency(&self) -> Result<(), CoreError> {
        let expected_net = self
            .gross_trade_pnl_raw
            .saturating_sub(self.total_fees_raw)
            .saturating_add(self.total_funding_raw);
        if self.realized_net_pnl_raw != expected_net {
            return Err(CoreError::InvariantViolation(format!(
                "SHADOW_CONTRADICTORY_INPUT: EngineStreamSummary realized_net_pnl_raw ({}) != gross ({}) - fees ({}) + funding ({}) = {expected_net}",
                self.realized_net_pnl_raw,
                self.gross_trade_pnl_raw,
                self.total_fees_raw,
                self.total_funding_raw
            )));
        }
        if !self.risk_halted
            && self
                .risk_latch_reason
                .as_deref()
                .map(str::trim)
                .is_some_and(|s| !s.is_empty())
        {
            return Err(CoreError::InvariantViolation(format!(
                "SHADOW_CONTRADICTORY_INPUT: EngineStreamSummary risk_halted=false but risk_latch_reason={:?}",
                self.risk_latch_reason
            )));
        }
        if let (Some(a), Some(b)) = (self.stream_first_ts_ms, self.stream_last_ts_ms) {
            if a <= 0 || b <= 0 || a > b {
                return Err(CoreError::InvariantViolation(format!(
                    "SHADOW_CONTRADICTORY_INPUT: EngineStreamSummary invalid stream time window ({a}, {b})"
                )));
            }
        }
        let mut seen_pos: rustc_hash::FxHashSet<(Venue, String)> = rustc_hash::FxHashSet::default();
        for (v, sym, _) in &self.net_positions {
            if !seen_pos.insert((*v, sym.clone())) {
                return Err(CoreError::InvariantViolation(format!(
                    "SHADOW_CONTRADICTORY_INPUT: duplicate net_positions entry for ({v}, {sym})"
                )));
            }
        }
        Ok(())
    }
}

/// Initial observed position cost basis seeded into Shadow Runner (for valuation parity with legacy).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShadowObservedLegBasis {
    pub venue: Venue,
    pub symbol: String,
    pub signed_qty: SignedQty,
    pub entry_px: Price,
}

/// Read-only Shadow Runner executing `trading-core` in isolated `ExecutionEnvironment::Shadow`
/// with zero physical write calls to any gateway.
pub struct ShadowRunner {
    engine: TradingEngine,
    observer_strategy: Box<dyn Strategy>,
    shadow_gateways: FxHashMap<Venue, Arc<dyn ShadowWriteCounter>>,
    observed_intents: Vec<ShadowIntentDecision>,
    observed_orders: FxHashMap<(Venue, String), OrderReport>,
    protective_cancel_events: usize,
    observed_snapshots: FxHashMap<Venue, AccountSnapshot>,
    venue_snapshot_watermark_ts: FxHashMap<Venue, i64>,
    venue_snapshot_same_ms_included: FxHashMap<Venue, Option<Vec<String>>>,
    observed_fills_since_start: Vec<FillRecord>,
    observed_leg_basis: FxHashMap<(Venue, String), (SignedQty, Option<Price>)>,
    observed_venue_accounts: FxHashMap<Venue, String>,
    opening_realized_pnl_offset_raw: i128,
    unobservable_fields: Vec<String>,
    last_ts_ms: i64,
    account_identity: Option<String>,
    stream_first_ts_ms: Option<i64>,
    stream_last_ts_ms: Option<i64>,
    stream_sha256_hex: Option<String>,
    config_sha256_hex: Option<String>,
    initial_state_identity: Option<String>,
}

/// Internal read-only write-count inspection trait for registered shadow gateways.
pub trait ShadowWriteCounter: Send + Sync {
    fn write_calls(&self) -> usize;
    fn read_calls(&self) -> usize;
    fn query_snapshot(&self, now_ms: i64) -> Result<AccountSnapshot, GatewayError>;
}

impl<G: VenueGateway + 'static> ShadowWriteCounter for ReadOnlyShadowGateway<G> {
    fn write_calls(&self) -> usize {
        ReadOnlyShadowGateway::write_calls(self)
    }

    fn read_calls(&self) -> usize {
        ReadOnlyShadowGateway::read_calls(self)
    }

    fn query_snapshot(&self, now_ms: i64) -> Result<AccountSnapshot, GatewayError> {
        self.advance_sim_clock(now_ms);
        self.query_account_snapshot()
    }
}

struct ShadowNoopStrategy;
impl Strategy for ShadowNoopStrategy {
    fn metadata(&self) -> crate::strategies::StrategyMetadata {
        crate::strategies::StrategyMetadata {
            id: "shadow_core_noop",
            version: "1.0.0",
            evidence_status: crate::strategies::EvidenceStatus::ObservationOnly,
            edge_hypothesis: "read-only shadow host (no write dispatch)",
            min_live_trades_required: 50,
            evidence_bundle: None,
        }
    }
    fn on_tick(&mut self, _ctx: &StrategyContext<'_>, _out: &mut Vec<StrategyIntent>) {}
}

impl ShadowRunner {
    /// Construct an isolated read-only Shadow Runner using a separate SQLite storage path.
    pub fn open(
        mut cfg: EngineConfig,
        shadow_storage: Storage,
        observer_strategy: Box<dyn Strategy>,
        now_ms: i64,
    ) -> Result<Self, CoreError> {
        cfg.execution_env = ExecutionEnvironment::Shadow;
        let engine =
            TradingEngine::recover(cfg, shadow_storage, Box::new(ShadowNoopStrategy), now_ms)?;
        Ok(Self {
            engine,
            observer_strategy,
            shadow_gateways: FxHashMap::default(),
            observed_intents: Vec::new(),
            observed_orders: FxHashMap::default(),
            protective_cancel_events: 0,
            observed_snapshots: FxHashMap::default(),
            venue_snapshot_watermark_ts: FxHashMap::default(),
            venue_snapshot_same_ms_included: FxHashMap::default(),
            observed_fills_since_start: Vec::new(),
            observed_leg_basis: FxHashMap::default(),
            observed_venue_accounts: FxHashMap::default(),
            opening_realized_pnl_offset_raw: 0,
            unobservable_fields: Vec::new(),
            last_ts_ms: now_ms,
            account_identity: None,
            stream_first_ts_ms: None,
            stream_last_ts_ms: None,
            stream_sha256_hex: None,
            config_sha256_hex: None,
            initial_state_identity: None,
        })
    }

    /// Open a `ShadowRunner` hydrated with REAL OMS positions, active tracked orders, Ledger
    /// fills/funding + opening realized PnL baseline, and StopLoss state recovered from an
    /// isolated initial legacy SQLite snapshot (and optional legacy stop-loss JSON).
    /// Any state element that cannot be reconstructed from the legacy DB is explicitly recorded
    /// in `unobservable_fields` so the diff report NEVER claims false comparability!
    pub fn open_with_initial_legacy_state(
        cfg: EngineConfig,
        mut shadow_storage: Storage,
        observer_strategy: Box<dyn Strategy>,
        initial_report: &LegacySqliteCompatReport,
        legacy_stop_loss: Option<PersistedStopLoss>,
        now_ms: i64,
    ) -> Result<Self, CoreError> {
        let mut positions: Vec<PairPosition> = Vec::new();
        for p in &initial_report.non_flat_positions {
            let lq = Qty::from_raw(p.long_qty_raw.max(0)).unwrap_or(Qty::ZERO);
            let sq = Qty::from_raw(p.short_qty_raw.max(0)).unwrap_or(Qty::ZERO);
            let lpx = Price::from_raw(p.long_entry_px_raw.max(0)).unwrap_or(Price::ZERO);
            let spx = Price::from_raw(p.short_entry_px_raw.max(0)).unwrap_or(Price::ZERO);
            let mut pos = PairPosition::new(
                p.pair_id.clone(),
                p.symbol.clone(),
                AssetCategory::Crypto,
                p.long_venue,
                p.short_venue,
                lpx.mul_qty(lq).max(spx.mul_qty(sq)),
                Bps::ZERO,
                initial_report.max_state_ts_ms.unwrap_or(now_ms).min(now_ms),
            );
            pos.long_qty = lq;
            pos.long_notional = lpx.mul_qty(lq);
            pos.short_qty = sq;
            pos.short_notional = spx.mul_qty(sq);
            pos.accrued_funding_usd = Usd::from_raw(p.accrued_funding_raw);
            pos.realized_fees_usd = Usd::from_raw(p.realized_fees_raw);
            pos.state = if lq.is_positive() && lq == sq {
                PairState::PairedActive
            } else if lq.is_positive() || sq.is_positive() {
                PairState::Hedging
            } else {
                PairState::Flat
            };
            pos.updated_ms = now_ms;
            positions.push(pos);
        }

        let mut imported_orders: Vec<TrackedOrder> = Vec::new();
        let mut unrecoverable_active_orders = 0usize;
        for row in &initial_report.active_tracked_orders {
            if let Some(ref ord) = row.reconstructed {
                imported_orders.push(ord.clone());
            } else {
                unrecoverable_active_orders += 1;
            }
        }

        let effective_sl = legacy_stop_loss.or_else(|| {
            if initial_report.stop_loss_risk_events_count > 0 {
                Some(PersistedStopLoss {
                    latched: true,
                    latch_reason: initial_report.latest_stop_loss_detail.clone(),
                    latched_ms: initial_report.max_state_ts_ms.or(Some(now_ms)),
                    ..PersistedStopLoss::default()
                })
            } else {
                None
            }
        });

        let mut batch = AtomicWriteBatch::default();
        for pos in &positions {
            batch.positions.push(pos);
        }
        for ord in &imported_orders {
            batch.orders.push(ord);
        }
        for f in &initial_report.initial_fills {
            batch.fills.push(f);
        }
        for fs in &initial_report.initial_funding_settlements {
            batch.funding_settlements.push(fs);
        }
        batch.stop_loss = effective_sl.as_ref();
        shadow_storage.commit_batch(&batch)?;

        let mut runner = Self::open(cfg, shadow_storage, observer_strategy, now_ms)?;
        let rebuilt_net_raw = runner.engine.ledger.realized_net_pnl().raw();
        let opening_offset_raw = initial_report
            .realized_pnl_raw
            .saturating_sub(rebuilt_net_raw);
        if opening_offset_raw != 0 {
            runner.opening_realized_pnl_offset_raw = opening_offset_raw;
            runner
                .unobservable_fields
                .push("initial_ledger_history_unreconstructable".into());
        }
        if !initial_report.non_flat_positions.is_empty() && initial_report.initial_fills.is_empty()
        {
            runner
                .unobservable_fields
                .push("initial_position_fill_history_missing".into());
        }
        if unrecoverable_active_orders > 0 {
            runner
                .unobservable_fields
                .push("initial_active_orders_unreconstructable".into());
        }

        let mut basis = Vec::new();
        for p in &initial_report.non_flat_positions {
            if p.long_qty_raw > 0 {
                basis.push(ShadowObservedLegBasis {
                    venue: p.long_venue,
                    symbol: p.symbol.clone(),
                    signed_qty: SignedQty::from_raw(p.long_qty_raw),
                    entry_px: Price::from_raw(p.long_entry_px_raw).unwrap_or(Price::ZERO),
                });
            }
            if p.short_qty_raw > 0 {
                basis.push(ShadowObservedLegBasis {
                    venue: p.short_venue,
                    symbol: p.symbol.clone(),
                    signed_qty: SignedQty::from_raw(-p.short_qty_raw),
                    entry_px: Price::from_raw(p.short_entry_px_raw).unwrap_or(Price::ZERO),
                });
            }
        }
        runner.seed_observed_positions(basis);
        Ok(runner)
    }

    /// Attach verifiable run provenance metadata (account identity, stream/config hashes, initial state).
    pub fn set_provenance(
        &mut self,
        account_identity: Option<String>,
        stream_first_ts_ms: Option<i64>,
        stream_last_ts_ms: Option<i64>,
        stream_sha256_hex: Option<String>,
        config_sha256_hex: Option<String>,
        initial_state_identity: Option<String>,
    ) {
        self.account_identity = account_identity;
        self.stream_first_ts_ms = stream_first_ts_ms;
        self.stream_last_ts_ms = stream_last_ts_ms;
        self.stream_sha256_hex = stream_sha256_hex;
        self.config_sha256_hex = config_sha256_hex;
        self.initial_state_identity = initial_state_identity;
    }

    /// Seed initial observed leg positions/cost basis (read-only mirror of initial account state)
    /// so shadow unrealized PnL marks real positions against live market prices. A zero `entry_px`
    /// is preserved honestly as `None` (unknown cost basis) rather than fabricating `$0` cost!
    pub fn seed_observed_positions(&mut self, legs: Vec<ShadowObservedLegBasis>) {
        for leg in legs {
            if !leg.signed_qty.is_zero() {
                let cost_opt = if leg.entry_px.is_positive() {
                    Some(leg.entry_px)
                } else {
                    None
                };
                self.observed_leg_basis
                    .insert((leg.venue, leg.symbol), (leg.signed_qty, cost_opt));
            }
        }
    }

    /// Register a `ReadOnlyShadowGateway` (physically rejects all writes; counts `write_calls`).
    pub fn register_readonly_gateway<G: VenueGateway + 'static>(
        &mut self,
        gw: Arc<ReadOnlyShadowGateway<G>>,
    ) -> Result<(), CoreError> {
        let venue = gw.venue();
        self.engine.register_gateway(gw.clone())?;
        self.shadow_gateways.insert(venue, gw);
        Ok(())
    }

    /// Total write calls attempted across ALL registered shadow gateways (invariant: MUST == 0).
    pub fn total_write_calls(&self) -> usize {
        self.shadow_gateways.values().map(|g| g.write_calls()).sum()
    }

    pub fn total_read_calls(&self) -> usize {
        self.shadow_gateways.values().map(|g| g.read_calls()).sum()
    }

    pub fn engine(&self) -> &TradingEngine {
        &self.engine
    }

    pub fn observed_order_count(&self) -> usize {
        self.observed_orders.len()
    }

    fn push_unobservable(&mut self, tag: String) {
        if !self.unobservable_fields.contains(&tag) {
            self.unobservable_fields.push(tag);
        }
    }

    fn apply_fill_to_observed_leg_basis(&mut self, f: &FillRecord) {
        let key = (f.venue, f.symbol.clone());
        let delta_signed = match f.side {
            Side::Buy => f.qty.to_signed(),
            Side::Sell => -f.qty.to_signed(),
        };
        let (prev_q, prev_px_opt) = self
            .observed_leg_basis
            .get(&key)
            .copied()
            .unwrap_or((SignedQty::ZERO, None));
        let next_q = prev_q + delta_signed;
        if next_q.is_zero() {
            self.observed_leg_basis.remove(&key);
        } else {
            let next_px_opt =
                if prev_q.is_zero() || (prev_q.raw().signum() != next_q.raw().signum()) {
                    Some(f.price)
                } else if prev_q.raw().signum() == delta_signed.raw().signum() {
                    prev_px_opt.and_then(|prev_px| {
                        let old_not = prev_px.mul_qty(prev_q.abs_qty());
                        let add_not = f.price.mul_qty(f.qty);
                        (old_not + add_not).div_qty_to_price(next_q.abs_qty())
                    })
                } else {
                    prev_px_opt
                };
            self.observed_leg_basis.insert(key, (next_q, next_px_opt));
        }
    }

    /// Feed a market, private order/fill, funding settlement, or feed status event into Shadow Mode.
    /// Never sends any order placement or cancellation to any gateway!
    pub fn ingest_event(&mut self, event: CoreEvent) -> Result<(), CoreError> {
        match &event {
            CoreEvent::Book(b) => {
                self.last_ts_ms = self.last_ts_ms.max(b.recv_ms);
                if self.engine.market.on_book(b.clone()).is_some() {
                    self.protective_cancel_events += 1;
                }
            }
            CoreEvent::Funding(f) => {
                self.last_ts_ms = self.last_ts_ms.max(f.recv_ms);
                if self.engine.market.on_funding(f.clone()).is_some() {
                    self.protective_cancel_events += 1;
                }
            }
            CoreEvent::SymbolFeedDisconnected {
                venue,
                symbol,
                ts_ms,
                ..
            } => {
                self.last_ts_ms = self.last_ts_ms.max(*ts_ms);
                self.engine
                    .market
                    .disconnect_at(*venue, Some(symbol), *ts_ms);
                self.protective_cancel_events += 1;
            }
            CoreEvent::VenueFeedDisconnected { venue, ts_ms, .. } => {
                self.last_ts_ms = self.last_ts_ms.max(*ts_ms);
                self.engine.market.disconnect_at(*venue, None, *ts_ms);
                self.protective_cancel_events += 1;
            }
            CoreEvent::VenueFeedReconnected { venue, ts_ms } => {
                self.last_ts_ms = self.last_ts_ms.max(*ts_ms);
                self.engine.market.on_venue_reconnect(*venue);
            }
            CoreEvent::TradeFill(fill) => {
                self.last_ts_ms = self
                    .last_ts_ms
                    .max(fill.settle_ts_ms.max(fill.backfill_ts_ms));
                let mut f = fill.clone();
                if f.backfill_ts_ms == 0 {
                    f.backfill_ts_ms = self.last_ts_ms.max(1);
                }
                let res = self
                    .engine
                    .ledger
                    .ingest_fill(self.engine.oms.storage_mut(), f.clone())?;
                // Apply fill to observed position basis ONLY when causally ordered after the latest
                // authoritative AccountSnapshot watermark for this venue:
                // - `settle_ts_ms > wm_ts`: definitely after snapshot -> apply!
                // - `settle_ts_ms < wm_ts`: definitely before snapshot -> already reflected!
                // - `settle_ts_ms == wm_ts`: check explicit `included_same_ms_fill_ids` boundary;
                //   if absent, DO NOT silently guess — record explicit causal ambiguity so the
                //   report MUST mark `comparable = false`!
                if res.is_new_fill {
                    match self.venue_snapshot_watermark_ts.get(&f.venue).copied() {
                        None => self.apply_fill_to_observed_leg_basis(&f),
                        Some(wm_ts) if f.settle_ts_ms > wm_ts => {
                            self.apply_fill_to_observed_leg_basis(&f);
                        }
                        Some(wm_ts) if f.settle_ts_ms == wm_ts => {
                            let explicit_included = self
                                .venue_snapshot_same_ms_included
                                .get(&f.venue)
                                .and_then(|o| o.as_ref());
                            match explicit_included {
                                Some(ids) => {
                                    if !ids.iter().any(|id| id == &f.fill_id) {
                                        self.apply_fill_to_observed_leg_basis(&f);
                                    }
                                }
                                None => {
                                    self.push_unobservable(format!(
                                        "same_ms_fill_snapshot_ambiguity:{}:{}@{}",
                                        f.venue, f.fill_id, f.settle_ts_ms
                                    ));
                                    self.push_unobservable(
                                        "same_ms_fill_snapshot_ambiguity".into(),
                                    );
                                }
                            }
                        }
                        Some(_) => {}
                    }
                    self.observed_fills_since_start.push(f);
                }
            }
            CoreEvent::FundingSettlement(fs) => {
                self.last_ts_ms = self.last_ts_ms.max(fs.settle_ts_ms);
                self.engine
                    .ledger
                    .ingest_funding_settlement(self.engine.oms.storage_mut(), fs.clone())?;
            }
            CoreEvent::AccountCashflow(cf) => {
                self.last_ts_ms = self.last_ts_ms.max(cf.ts_ms);
                let _ = self.engine.ledger.ingest_account_cashflow(
                    self.engine.oms.storage_mut(),
                    cf.clone(),
                    self.last_ts_ms,
                )?;
            }
            CoreEvent::OrderUpdate(report) => {
                self.last_ts_ms = self.last_ts_ms.max(report.ts_ms);
                self.observed_orders.insert(
                    (report.venue, report.client_order_id.clone()),
                    report.clone(),
                );
            }
            CoreEvent::CancelReceipt { ts_ms, .. } => {
                self.last_ts_ms = self.last_ts_ms.max(*ts_ms);
            }
            CoreEvent::TimerTick { now_ms } => {
                self.on_tick(*now_ms)?;
            }
        }
        Ok(())
    }

    /// Observe an external read-only account snapshot (without explicit same-ms fill boundary).
    pub fn ingest_account_snapshot(&mut self, snap: AccountSnapshot) {
        self.ingest_account_snapshot_with_watermark(snap, None);
    }

    /// Observe an external read-only account snapshot with an optional explicit same-millisecond
    /// included fill ID list (`Some(ids)` proves exact causal inclusion/exclusion for fills at
    /// `settle_ts_ms == snap.ts_ms`; `None` flags any same-ms fill as causally ambiguous!).
    /// Never fabricates `$0` or mark-price entry cost for unknown snapshot positions!
    pub fn ingest_account_snapshot_with_watermark(
        &mut self,
        snap: AccountSnapshot,
        included_same_ms_fill_ids: Option<Vec<String>>,
    ) {
        self.last_ts_ms = self.last_ts_ms.max(snap.ts_ms);
        if let Some(prev_ts) = self.venue_snapshot_watermark_ts.get(&snap.venue).copied() {
            if snap.ts_ms < prev_ts {
                return;
            }
        }
        if let Some(ref acct) = snap.account_id {
            let trimmed = acct.trim();
            if !trimmed.is_empty() {
                self.observed_venue_accounts
                    .insert(snap.venue, trimmed.to_string());
            }
        }
        if let (Some(eq), Some(free)) = (snap.equity_usd, snap.available_margin_usd) {
            self.engine
                .risk
                .update_venue_margin(snap.venue, eq, free, snap.ts_ms);
        }

        // Matching net quantities cannot prove unchanged lots (close/reopen is invisible).
        self.observed_leg_basis.retain(|(v, _), _| *v != snap.venue);
        for (sym, q) in &snap.positions {
            if !q.is_zero() {
                self.observed_leg_basis
                    .insert((snap.venue, sym.clone()), (*q, None));
            }
        }
        self.venue_snapshot_watermark_ts
            .insert(snap.venue, snap.ts_ms);
        self.venue_snapshot_same_ms_included
            .insert(snap.venue, included_same_ms_fill_ids.clone());

        // Re-apply ONLY fills causally after this snapshot watermark; flag same-ms fills without boundary!
        let venue_fills: Vec<FillRecord> = self
            .observed_fills_since_start
            .iter()
            .filter(|f| f.venue == snap.venue && f.settle_ts_ms >= snap.ts_ms)
            .cloned()
            .collect();
        for f in &venue_fills {
            if f.settle_ts_ms > snap.ts_ms {
                self.apply_fill_to_observed_leg_basis(f);
            } else if f.settle_ts_ms == snap.ts_ms {
                match included_same_ms_fill_ids.as_ref() {
                    Some(ids) => {
                        if !ids.iter().any(|id| id == &f.fill_id) {
                            self.apply_fill_to_observed_leg_basis(f);
                        }
                    }
                    None => {
                        self.push_unobservable(format!(
                            "same_ms_fill_snapshot_ambiguity:{}:{}@{}",
                            f.venue, f.fill_id, f.settle_ts_ms
                        ));
                        self.push_unobservable("same_ms_fill_snapshot_ambiguity".into());
                    }
                }
            }
        }
        self.observed_snapshots.insert(snap.venue, snap);
    }

    /// Run one deterministic read-only shadow tick.
    pub fn on_tick(&mut self, now_ms: i64) -> Result<Vec<ShadowIntentDecision>, CoreError> {
        self.last_ts_ms = self.last_ts_ms.max(now_ms);
        let venues: Vec<Venue> = self.shadow_gateways.keys().copied().collect();
        for v in venues {
            if let Ok(snap) = self.shadow_gateways[&v].query_snapshot(now_ms) {
                self.ingest_account_snapshot(snap);
            }
        }

        let effective_realized = Usd::from_raw(
            self.engine
                .ledger
                .realized_net_pnl()
                .raw()
                .saturating_add(self.opening_realized_pnl_offset_raw),
        );
        let (actions, sl_dirty) = self.engine.risk.evaluate_tick(
            effective_realized,
            &self.engine.oms,
            &self.engine.market,
            now_ms,
        );
        if sl_dirty {
            self.engine
                .oms
                .persist_stop_loss(self.engine.risk.stop_loss_state())?;
        }
        for act in &actions {
            if matches!(act, crate::risk::RiskAction::CancelRiskOrders { .. }) {
                self.protective_cancel_events += 1;
            }
        }

        let mut raw_intents = Vec::new();
        {
            let ctx = StrategyContext {
                now_ms,
                market: &self.engine.market,
                oms: &self.engine.oms,
                ledger: &self.engine.ledger,
                risk: &self.engine.risk,
            };
            self.observer_strategy.on_tick(&ctx, &mut raw_intents);
        }

        let mut tick_decisions = Vec::new();
        for intent in raw_intents {
            let decision = self.engine.risk.check_intent(
                &intent,
                &self.engine.oms,
                &self.engine.market,
                now_ms,
            );
            let (risk_allowed, risk_veto_reason) = match decision {
                RiskDecision::Allow => (true, None),
                RiskDecision::Veto(r) => (false, Some(r)),
            };
            let rec = match &intent {
                StrategyIntent::OpenPair {
                    pair_id,
                    symbol,
                    long_venue,
                    short_venue,
                    qty,
                    ..
                } => ShadowIntentDecision {
                    ts_ms: now_ms,
                    kind: "open_pair".into(),
                    pair_id: pair_id.clone(),
                    symbol: symbol.clone(),
                    long_venue: Some(*long_venue),
                    short_venue: Some(*short_venue),
                    qty_raw: Some(qty.raw()),
                    risk_allowed,
                    risk_veto_reason,
                },
                StrategyIntent::ScaleIn {
                    pair_id,
                    symbol,
                    venue,
                    qty,
                    ..
                } => ShadowIntentDecision {
                    ts_ms: now_ms,
                    kind: "scale_in".into(),
                    pair_id: pair_id.clone(),
                    symbol: symbol.clone(),
                    long_venue: Some(*venue),
                    short_venue: None,
                    qty_raw: Some(qty.raw()),
                    risk_allowed,
                    risk_veto_reason,
                },
                StrategyIntent::ClosePair { pair_id, .. } => ShadowIntentDecision {
                    ts_ms: now_ms,
                    kind: "close_pair".into(),
                    pair_id: pair_id.clone(),
                    symbol: self
                        .engine
                        .oms
                        .position(pair_id)
                        .map(|p| p.symbol.clone())
                        .unwrap_or_default(),
                    long_venue: None,
                    short_venue: None,
                    qty_raw: None,
                    risk_allowed,
                    risk_veto_reason,
                },
                StrategyIntent::ReduceLeg {
                    pair_id,
                    venue,
                    symbol,
                    qty,
                    ..
                } => ShadowIntentDecision {
                    ts_ms: now_ms,
                    kind: "reduce_leg".into(),
                    pair_id: pair_id.clone(),
                    symbol: symbol.clone(),
                    long_venue: Some(*venue),
                    short_venue: None,
                    qty_raw: Some(qty.raw()),
                    risk_allowed,
                    risk_veto_reason,
                },
                StrategyIntent::CancelOrder {
                    venue,
                    client_order_id,
                    ..
                } => ShadowIntentDecision {
                    ts_ms: now_ms,
                    kind: "cancel_order".into(),
                    pair_id: client_order_id.clone(),
                    symbol: String::new(),
                    long_venue: Some(*venue),
                    short_venue: None,
                    qty_raw: None,
                    risk_allowed,
                    risk_veto_reason,
                },
            };
            self.observed_intents.push(rec.clone());
            tick_decisions.push(rec);
        }

        if self.total_write_calls() != 0 {
            return Err(CoreError::InvariantViolation(format!(
                "SHADOW ZERO-WRITE INVARIANT VIOLATED: write_calls={}",
                self.total_write_calls()
            )));
        }

        Ok(tick_decisions)
    }

    /// Produce a complete summary of the shadow run with watermark-accurate positions (snapshot
    /// watermark + subsequent fills), opening ledger PnL continuity, dynamically recomputed
    /// `FeeStatus` counts, and valuation-marked unrealized PnL.
    pub fn summary(&self) -> EngineStreamSummary {
        let mut net_positions: Vec<(Venue, String, i64)> = self
            .observed_leg_basis
            .iter()
            .filter(|(_, (q, _))| !q.is_zero())
            .map(|((v, s), (q, _))| (*v, s.clone(), q.raw()))
            .collect();
        net_positions.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));

        let mut unobservable_fields = self.unobservable_fields.clone();
        let mut push_unobs = |tag: String| {
            if !unobservable_fields.contains(&tag) {
                unobservable_fields.push(tag);
            }
        };

        let val = RiskManager::evaluate_valuations(
            self.engine.oms.positions(),
            &self.engine.market,
            self.last_ts_ms,
        );
        // Never silently fabricate 0 or bogus unrealized PnL when cost basis or market quote is missing!
        // The hydrated OMS is an opening snapshot. Once observations arrive it no longer
        // represents current inventory, so value the observed legs exclusively.
        let mut unrealized = Usd::ZERO;
        if !self.engine.oms.positions().is_empty()
            && self.observed_snapshots.is_empty()
            && self.observed_fills_since_start.is_empty()
        {
            unrealized = val.fully_valued_unrealized_pnl;
            if !val.missing_valuation_pairs.is_empty() {
                let mut pairs = val.missing_valuation_pairs.clone();
                pairs.sort();
                for pid in pairs {
                    push_unobs(format!("missing_market_valuation:{pid}"));
                }
                push_unobs("unrealized_pnl_unobservable".into());
            }
            let mut missing_cost_pairs: Vec<String> = self
                .engine
                .oms
                .positions()
                .values()
                .filter(|p| {
                    (p.long_qty.is_positive() && !p.long_notional.is_positive())
                        || (p.short_qty.is_positive() && !p.short_notional.is_positive())
                })
                .map(|p| p.pair_id.clone())
                .collect();
            missing_cost_pairs.sort();
            if !missing_cost_pairs.is_empty() {
                for pid in missing_cost_pairs {
                    push_unobs(format!("missing_entry_cost_basis:{pid}"));
                }
                push_unobs("unrealized_pnl_unobservable".into());
            }
        } else {
            let mut sorted_legs: Vec<((Venue, String), (SignedQty, Option<Price>))> = self
                .observed_leg_basis
                .iter()
                .filter(|(_, (sq, _))| !sq.is_zero())
                .map(|((v, s), val)| ((*v, s.clone()), *val))
                .collect();
            sorted_legs.sort_by(|a, b| a.0.cmp(&b.0));

            for ((v, sym), (sq, entry_px_opt)) in sorted_legs {
                let cost_opt = entry_px_opt.filter(|p| p.is_positive());
                let mark_opt = self
                    .engine
                    .market
                    .valuation_price(v, &sym, self.last_ts_ms)
                    .filter(|p| p.is_positive());
                if cost_opt.is_none() {
                    push_unobs(format!("missing_entry_cost_basis:{v}:{sym}"));
                    push_unobs("unrealized_pnl_unobservable".into());
                }
                if mark_opt.is_none() {
                    push_unobs(format!("missing_market_valuation:{v}:{sym}"));
                    push_unobs("unrealized_pnl_unobservable".into());
                }
                if let (Some(entry_px), Some(mark_px)) = (cost_opt, mark_opt) {
                    let abs_q = sq.abs_qty();
                    if sq.raw() > 0 {
                        unrealized += mark_px.mul_qty(abs_q) - entry_px.mul_qty(abs_q);
                    } else if sq.raw() < 0 {
                        unrealized += entry_px.mul_qty(abs_q) - mark_px.mul_qty(abs_q);
                    }
                }
            }
        }

        let mut locks: Vec<String> = self.engine.oms.reconcile_locks().keys().cloned().collect();
        locks.sort();

        // Dynamically recompute FeeStatus counts from final deduplicated Ledger fills (fixes cost.rs::fees!)
        let (fee_missing_count, fee_confirmed_zero_count, fee_reported_count) =
            self.engine.ledger.fee_status_counts();

        let mut venue_account_identities: Vec<(Venue, String)> = self
            .observed_venue_accounts
            .iter()
            .map(|(v, a)| (*v, a.clone()))
            .collect();
        venue_account_identities.sort_by_key(|(v, _)| *v);

        let gross_trade_pnl_raw = self
            .engine
            .ledger
            .realized_trade_pnl()
            .raw()
            .saturating_add(self.opening_realized_pnl_offset_raw);
        let realized_net_pnl_raw = self
            .engine
            .ledger
            .realized_net_pnl()
            .raw()
            .saturating_add(self.opening_realized_pnl_offset_raw);

        EngineStreamSummary {
            last_ts_ms: self.last_ts_ms,
            intents: self.observed_intents.clone(),
            net_positions,
            gross_trade_pnl_raw,
            total_fees_raw: self.engine.ledger.total_fees().raw(),
            total_funding_raw: self.engine.ledger.total_funding().raw(),
            realized_net_pnl_raw,
            unrealized_pnl_raw: (!unobservable_fields.iter().any(|u| {
                matches!(
                    u.as_str(),
                    "unrealized_pnl_unobservable" | "same_ms_fill_snapshot_ambiguity"
                )
            }))
            .then_some(unrealized.raw()),
            fee_missing_count,
            fee_confirmed_zero_count,
            fee_reported_count,
            risk_halted: self.engine.risk.is_halted(),
            risk_latch_reason: self.engine.risk.latch_reason().map(str::to_string),
            active_reconcile_locks: locks,
            protective_cancel_events: self.protective_cancel_events,
            gateway_write_calls: self.total_write_calls(),
            account_identity: self.account_identity.clone(),
            stream_first_ts_ms: self.stream_first_ts_ms,
            stream_last_ts_ms: self.stream_last_ts_ms,
            stream_sha256_hex: self.stream_sha256_hex.clone(),
            config_sha256_hex: self.config_sha256_hex.clone(),
            initial_state_identity: self.initial_state_identity.clone(),
            venue_account_identities,
            unobservable_fields,
        }
    }
}

/// Chronologically ordered item in a strict shadow NDJSON stream (preserves exact ordering of
/// market/private events AND account snapshots without look-ahead bias!).
#[derive(Debug, Clone)]
pub enum ShadowStreamItem {
    Event(CoreEvent),
    AccountSnapshot(AccountSnapshot, Option<Vec<String>>),
}

impl ShadowStreamItem {
    pub fn timestamp_ms(&self) -> i64 {
        match self {
            ShadowStreamItem::Event(e) => match e {
                CoreEvent::Book(b) => b.recv_ms,
                CoreEvent::Funding(f) => f.recv_ms,
                CoreEvent::SymbolFeedDisconnected { ts_ms, .. }
                | CoreEvent::VenueFeedDisconnected { ts_ms, .. }
                | CoreEvent::VenueFeedReconnected { ts_ms, .. }
                | CoreEvent::CancelReceipt { ts_ms, .. }
                | CoreEvent::TimerTick { now_ms: ts_ms } => *ts_ms,
                CoreEvent::TradeFill(f) => f.settle_ts_ms,
                CoreEvent::FundingSettlement(fs) => fs.settle_ts_ms,
                CoreEvent::AccountCashflow(cf) => cf.ts_ms,
                CoreEvent::OrderUpdate(r) => r.ts_ms,
            },
            ShadowStreamItem::AccountSnapshot(s, _) => s.ts_ms,
        }
    }
}

/// Strict chronologically-ordered shadow NDJSON parser (preserves exact interleaving of events
/// and `account_snapshot` records; fails closed on ANY malformed/unknown line or 0 items!).
pub fn load_shadow_ndjson_strict_ordered<R: BufRead>(
    reader: R,
) -> Result<(Vec<ShadowStreamItem>, ReplayLoadSummary), CoreError> {
    let mut items = Vec::new();
    let mut summary = ReplayLoadSummary::default();

    for (line_no, line_res) in reader.lines().enumerate() {
        let line = line_res.map_err(|e| CoreError::Storage(format!("read ndjson: {e}")))?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let val: serde_json::Value = serde_json::from_str(trimmed).map_err(|e| {
            CoreError::InvariantViolation(format!(
                "NDJSON parse error at line {}: {e}",
                line_no + 1
            ))
        })?;
        let typ = val
            .get("type")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| {
                CoreError::InvariantViolation(format!(
                    "NDJSON line {} missing string `type` field",
                    line_no + 1
                ))
            })?;

        match typ {
            "arb5_book" | "arb5_funding" | "feed_status" => {
                let (evs, s) = load_arb5_ndjson_events(std::io::Cursor::new(trimmed))?;
                if s.skipped_lines > 0 || evs.is_empty() {
                    return Err(CoreError::InvariantViolation(format!(
                        "NDJSON line {} rejected by arb5 wire contract (type={typ})",
                        line_no + 1
                    )));
                }
                summary.book_events += s.book_events;
                summary.funding_events += s.funding_events;
                summary.status_events += s.status_events;
                for ev in evs {
                    items.push(ShadowStreamItem::Event(ev));
                }
            }
            "trade_fill" => {
                let venue_s = val
                    .get("venue")
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| {
                        CoreError::InvariantViolation(format!(
                            "line {}: trade_fill missing `venue`",
                            line_no + 1
                        ))
                    })?;
                let venue = Venue::from_str_opt(venue_s).ok_or_else(|| {
                    CoreError::InvariantViolation(format!(
                        "line {}: unknown venue '{venue_s}'",
                        line_no + 1
                    ))
                })?;
                let fill_id = val
                    .get("fill_id")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        CoreError::InvariantViolation(format!(
                            "line {}: trade_fill missing `fill_id`",
                            line_no + 1
                        ))
                    })?
                    .to_string();
                let sym = val
                    .get("symbol")
                    .and_then(serde_json::Value::as_str)
                    .map(normalize_symbol)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        CoreError::InvariantViolation(format!(
                            "line {}: trade_fill missing `symbol`",
                            line_no + 1
                        ))
                    })?;
                let side = match val.get("side").and_then(serde_json::Value::as_str) {
                    Some("buy" | "Buy" | "BUY") => Side::Buy,
                    Some("sell" | "Sell" | "SELL") => Side::Sell,
                    _ => {
                        return Err(CoreError::InvariantViolation(format!(
                            "line {}: trade_fill missing/invalid `side`",
                            line_no + 1
                        )));
                    }
                };
                let qty = val
                    .get("qty")
                    .and_then(serde_json::Value::as_f64)
                    .and_then(Qty::from_f64_lossy)
                    .filter(|q| q.is_positive())
                    .ok_or_else(|| {
                        CoreError::InvariantViolation(format!(
                            "line {}: trade_fill missing/invalid `qty`",
                            line_no + 1
                        ))
                    })?;
                let price = val
                    .get("price")
                    .and_then(serde_json::Value::as_f64)
                    .and_then(Price::from_f64_lossy)
                    .filter(|p| p.is_positive())
                    .ok_or_else(|| {
                        CoreError::InvariantViolation(format!(
                            "line {}: trade_fill missing/invalid `price`",
                            line_no + 1
                        ))
                    })?;
                let settle_ts_ms = val
                    .get("settle_ts_ms")
                    .and_then(serde_json::Value::as_i64)
                    .filter(|&t| t > 0)
                    .ok_or_else(|| {
                        CoreError::InvariantViolation(format!(
                            "line {}: trade_fill missing positive `settle_ts_ms`",
                            line_no + 1
                        ))
                    })?;
                let fee_status = match val.get("fee_status").and_then(serde_json::Value::as_str) {
                    Some("confirmed_zero") => FeeStatus::ConfirmedZero,
                    Some("reported") => {
                        let usd = val
                            .get("fee_usd")
                            .and_then(serde_json::Value::as_f64)
                            .and_then(Usd::from_f64_lossy)
                            .ok_or_else(|| {
                                CoreError::InvariantViolation(format!(
                                    "line {}: reported fee_status requires numeric `fee_usd`",
                                    line_no + 1
                                ))
                            })?;
                        FeeStatus::Reported(usd)
                    }
                    Some("missing") | None => FeeStatus::Missing,
                    Some(other) => {
                        return Err(CoreError::InvariantViolation(format!(
                            "line {}: unknown fee_status '{other}'",
                            line_no + 1
                        )));
                    }
                };
                items.push(ShadowStreamItem::Event(CoreEvent::TradeFill(FillRecord {
                    environment: val
                        .get("environment")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or(crate::model::DEFAULT_ACCOUNT_ENV)
                        .to_string(),
                    venue,
                    account_id: val
                        .get("account_id")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or(crate::model::DEFAULT_ACCOUNT_ID)
                        .to_string(),
                    fill_id,
                    client_order_id: val
                        .get("client_order_id")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_string),
                    exchange_order_id: val
                        .get("exchange_order_id")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_string),
                    pair_id: val
                        .get("pair_id")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_string),
                    symbol: sym,
                    side,
                    qty,
                    price,
                    fee_status,
                    settle_ts_ms,
                    backfill_ts_ms: val
                        .get("backfill_ts_ms")
                        .and_then(serde_json::Value::as_i64)
                        .unwrap_or(settle_ts_ms),
                })));
            }
            "funding_settlement" => {
                let venue_s = val
                    .get("venue")
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| {
                        CoreError::InvariantViolation(format!(
                            "line {}: funding_settlement missing `venue`",
                            line_no + 1
                        ))
                    })?;
                let venue = Venue::from_str_opt(venue_s).ok_or_else(|| {
                    CoreError::InvariantViolation(format!(
                        "line {}: unknown venue '{venue_s}'",
                        line_no + 1
                    ))
                })?;
                let settlement_id = val
                    .get("settlement_id")
                    .and_then(serde_json::Value::as_str)
                    .filter(|s| !s.trim().is_empty())
                    .ok_or_else(|| {
                        CoreError::InvariantViolation(format!(
                            "line {}: funding_settlement missing `settlement_id`",
                            line_no + 1
                        ))
                    })?
                    .to_string();
                let symbol = val
                    .get("symbol")
                    .and_then(serde_json::Value::as_str)
                    .map(normalize_symbol)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        CoreError::InvariantViolation(format!(
                            "line {}: funding_settlement missing `symbol`",
                            line_no + 1
                        ))
                    })?;
                let amount_usd = val
                    .get("amount_usd")
                    .and_then(serde_json::Value::as_f64)
                    .and_then(Usd::from_f64_lossy)
                    .ok_or_else(|| {
                        CoreError::InvariantViolation(format!(
                            "line {}: funding_settlement missing `amount_usd`",
                            line_no + 1
                        ))
                    })?;
                let settle_ts_ms = val
                    .get("settle_ts_ms")
                    .or_else(|| val.get("ts_ms"))
                    .and_then(serde_json::Value::as_i64)
                    .filter(|&t| t > 0)
                    .ok_or_else(|| {
                        CoreError::InvariantViolation(format!(
                            "line {}: funding_settlement missing positive timestamp",
                            line_no + 1
                        ))
                    })?;
                items.push(ShadowStreamItem::Event(CoreEvent::FundingSettlement(
                    FundingSettlement {
                        environment: val
                            .get("environment")
                            .and_then(serde_json::Value::as_str)
                            .unwrap_or(crate::model::DEFAULT_ACCOUNT_ENV)
                            .to_string(),
                        venue,
                        account_id: val
                            .get("account_id")
                            .and_then(serde_json::Value::as_str)
                            .unwrap_or(crate::model::DEFAULT_ACCOUNT_ID)
                            .to_string(),
                        settlement_id,
                        pair_id: val
                            .get("pair_id")
                            .and_then(serde_json::Value::as_str)
                            .map(str::to_string),
                        symbol,
                        amount_usd,
                        settle_ts_ms,
                    },
                )));
            }
            "order_update" => {
                let report: OrderReport = serde_json::from_value(
                    val.get("report").cloned().unwrap_or_else(|| val.clone()),
                )
                .map_err(|e| {
                    CoreError::InvariantViolation(format!(
                        "line {}: invalid order_update payload: {e}",
                        line_no + 1
                    ))
                })?;
                items.push(ShadowStreamItem::Event(CoreEvent::OrderUpdate(report)));
            }
            "account_snapshot" => {
                let snap: AccountSnapshot = serde_json::from_value(
                    val.get("snapshot").cloned().unwrap_or_else(|| val.clone()),
                )
                .map_err(|e| {
                    CoreError::InvariantViolation(format!(
                        "line {}: invalid account_snapshot payload: {e}",
                        line_no + 1
                    ))
                })?;
                let included_same_ms_fill_ids = match val.get("included_same_ms_fill_ids") {
                    None | Some(serde_json::Value::Null) => None,
                    Some(serde_json::Value::Array(arr)) => {
                        let mut ids = Vec::with_capacity(arr.len());
                        for item in arr {
                            let s = item.as_str().map(str::trim).filter(|s| !s.is_empty()).ok_or_else(
                                || {
                                    CoreError::InvariantViolation(format!(
                                        "line {}: included_same_ms_fill_ids must contain non-empty strings",
                                        line_no + 1
                                    ))
                                },
                            )?;
                            if item.as_str() != Some(s) || ids.iter().any(|id| id == s) {
                                return Err(CoreError::InvariantViolation(format!(
                                    "line {}: noncanonical or duplicate same-ms fill ID",
                                    line_no + 1
                                )));
                            }
                            ids.push(s.to_string());
                        }
                        Some(ids)
                    }
                    Some(_) => {
                        return Err(CoreError::InvariantViolation(format!(
                            "line {}: included_same_ms_fill_ids must be an array of strings",
                            line_no + 1
                        )));
                    }
                };
                items.push(ShadowStreamItem::AccountSnapshot(
                    snap,
                    included_same_ms_fill_ids,
                ));
            }
            other => {
                return Err(CoreError::InvariantViolation(format!(
                    "NDJSON line {} unsupported event type '{other}'",
                    line_no + 1
                )));
            }
        }
    }

    if items.is_empty() {
        return Err(CoreError::InvariantViolation(
            "shadow NDJSON stream contains 0 valid events".into(),
        ));
    }

    Ok((items, summary))
}

/// Backwards-compatible wrapper returning separated `(events, snapshots, summary)` from the strict parser.
pub fn load_shadow_ndjson_strict<R: BufRead>(
    reader: R,
) -> Result<(Vec<CoreEvent>, Vec<AccountSnapshot>, ReplayLoadSummary), CoreError> {
    let (items, summary) = load_shadow_ndjson_strict_ordered(reader)?;
    let mut events = Vec::new();
    let mut snapshots = Vec::new();
    for item in items {
        match item {
            ShadowStreamItem::Event(e) => events.push(e),
            ShadowStreamItem::AccountSnapshot(s, _) => snapshots.push(s),
        }
    }
    Ok((events, snapshots, summary))
}

/// Compatibility report for legacy `config/arb5_funding.toml` against `trading-core`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LegacyConfigCompatReport {
    pub mapped_keys: Vec<String>,
    pub legacy_only_unmapped_keys: Vec<String>,
    pub unknown_keys: Vec<String>,
    pub missing_required_keys: Vec<String>,
    pub enabled_venues: Vec<Venue>,
    pub lighter_passive_maker_allowed: bool,
    pub hourly_stop_loss_raw: i128,
    pub daily_stop_loss_raw: i128,
}

/// Read-only compatibility inspector for legacy `config/arb5_funding.toml`.
pub fn check_legacy_arb5_toml_compat(toml_text: &str) -> LegacyConfigCompatReport {
    const MAPPED: &[&str] = &[
        "transport.stale_book_ms",
        "transport.stale_funding_ms",
        "strategy.execution_mode",
        "strategy.min_net_apr_pct",
        "strategy.max_payback_hours",
        "strategy.min_bottleneck_top5_usd",
        "strategy.max_rt_cost_bps",
        "strategy.max_mid_dev_bps",
        "strategy.min_persistence_ticks",
        "strategy.exit_min_apr_pct",
        "strategy.exit_confirm_ticks",
        "strategy.fast_exit_apr_pct",
        "strategy.fast_exit_confirm_ticks",
        "strategy.rwa_rth_only",
        "strategy.maker_exit_enabled",
        "strategy.scale_in_enabled",
        "strategy.maker_slice_notional_usd",
        "strategy.scale_in_cooldown_ms",
        "strategy.maker_quote_timeout_ms",
        "strategy.taker_max_slippage_bps",
        "strategy.unhedged_timeout_ms",
        "strategy.eval_interval_ms",
        "risk.target_pair_notional_usd",
        "risk.max_pair_notional_usd",
        "risk.max_venue_notional_usd",
        "risk.max_gross_notional_usd",
        "risk.max_concurrent_pairs",
        "risk.max_unhedged_usd",
        "risk.hourly_stop_loss_usd",
        "risk.daily_stop_loss_usd",
        "risk.max_basis_jump_bps",
        "risk.l1_min_free_margin_ratio",
        "risk.l2_equity_ratio",
        "risk.l3_equity_ratio",
        "risk.margin_poll_interval_ms",
    ];
    const LEGACY_ONLY_KNOWN: &[&str] = &[
        "transport.uds_path",
        "transport.tcp_addr",
        "transport.book_levels",
        "transport.discovery_interval_secs",
        "transport.min_overlap_venues",
        "strategy.symbol_allowlist",
        "strategy.symbol_blocklist",
        "strategy.enable_rotation",
        "strategy.rotation_min_gain_apr_pct",
        "strategy.maker_requote_bps",
        "risk.total_capital_usd",
        "risk.liquidity_fraction",
        "risk.venue_margin_guard_enabled",
        "risk.pre_open_safe_leverage",
        "risk.pre_open_margin_buffer",
        "risk.l1_max_effective_leverage",
        "risk.l2_min_free_margin_ratio",
        "risk.l2_max_effective_leverage",
        "risk.l3_min_free_margin_ratio",
        "risk.l3_max_effective_leverage",
        "storage.data_dir",
        "storage.sqlite_filename",
        "storage.jsonl_filename",
        "storage.stop_loss_prefix",
    ];
    const VENUE_MAPPED: &[&str] = &[
        "enabled",
        "maker_fee_bps_crypto",
        "taker_fee_bps_crypto",
        "maker_fee_bps_rwa",
        "taker_fee_bps_rwa",
        "account_tier",
        "allow_passive_maker",
        "allow_passive_reduce_maker",
        "allow_taker",
        "order_latency_ms",
    ];
    const VENUE_LEGACY_ONLY: &[&str] = &[
        "rest_url",
        "ws_url",
        "hip3_dex",
        "chain_id",
        "funding_interval_h",
    ];
    const REQUIRED: &[&str] = &[
        "transport.stale_book_ms",
        "transport.stale_funding_ms",
        "strategy.execution_mode",
        "strategy.min_net_apr_pct",
        "risk.max_pair_notional_usd",
        "risk.max_gross_notional_usd",
        "risk.hourly_stop_loss_usd",
        "risk.daily_stop_loss_usd",
    ];

    let mut mapped_keys = Vec::new();
    let mut legacy_only_unmapped_keys = Vec::new();
    let mut unknown_keys = Vec::new();
    let mut seen_keys = rustc_hash::FxHashSet::default();

    let mut section = String::new();
    for raw_line in toml_text.lines() {
        let line = raw_line.split('#').next().unwrap_or("").trim();
        if line.is_empty() {
            continue;
        }
        if line.starts_with('[') && line.ends_with(']') {
            section = line[1..line.len() - 1].trim().to_string();
            continue;
        }
        let Some((k, _)) = line.split_once('=') else {
            continue;
        };
        let key = k.trim();
        let full = if section.is_empty() {
            key.to_string()
        } else {
            format!("{section}.{key}")
        };
        seen_keys.insert(full.clone());

        if let Some(v_name) = section.strip_prefix("venues.") {
            if Venue::from_str_opt(v_name).is_some() {
                if VENUE_MAPPED.contains(&key) {
                    mapped_keys.push(full);
                } else if VENUE_LEGACY_ONLY.contains(&key) {
                    legacy_only_unmapped_keys.push(full);
                } else {
                    unknown_keys.push(full);
                }
            } else {
                unknown_keys.push(full);
            }
        } else if MAPPED.contains(&full.as_str()) {
            mapped_keys.push(full);
        } else if LEGACY_ONLY_KNOWN.contains(&full.as_str()) {
            legacy_only_unmapped_keys.push(full);
        } else {
            unknown_keys.push(full);
        }
    }

    let missing_required_keys: Vec<String> = REQUIRED
        .iter()
        .filter(|&&req| !seen_keys.contains(req))
        .map(|s| (*s).to_string())
        .collect();

    let eng_cfg = EngineConfig::from_arb5_toml_str(toml_text);
    let strat_cfg = FundingArbConfig::from_arb5_toml_str(toml_text);
    let caps = parse_venue_capabilities_from_toml(toml_text);
    let enabled_venues: Vec<Venue> = Venue::ALL
        .iter()
        .copied()
        .filter(|v| strat_cfg.fees[v.idx()].enabled)
        .collect();

    LegacyConfigCompatReport {
        mapped_keys,
        legacy_only_unmapped_keys,
        unknown_keys,
        missing_required_keys,
        enabled_venues,
        lighter_passive_maker_allowed: caps.allows_passive_maker(Venue::Lighter),
        hourly_stop_loss_raw: eng_cfg.risk.hourly_stop_loss_usd.raw(),
        daily_stop_loss_raw: eng_cfg.risk.daily_stop_loss_usd.raw(),
    }
}

/// Read-only imported position row from legacy `funding-arb-5ex` SQLite `positions` table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LegacyPositionRow {
    pub pair_id: String,
    pub symbol: String,
    pub long_venue: Venue,
    pub short_venue: Venue,
    pub state: String,
    pub long_qty_raw: i64,
    pub short_qty_raw: i64,
    pub long_entry_px_raw: i64,
    pub short_entry_px_raw: i64,
    pub accrued_funding_raw: i128,
    pub realized_fees_raw: i128,
}

/// Read-only imported active tracked order from legacy `funding-arb-5ex` SQLite `tracked_orders` table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LegacyActiveOrderRow {
    pub client_order_id: String,
    pub pair_id: String,
    pub venue: Venue,
    pub status: String,
    pub payload_json: String,
    pub updated_ms: i64,
    #[serde(default)]
    pub reconstructed: Option<TrackedOrder>,
}

/// Read-only verified metadata & recovered state from legacy Rust `funding-arb-5ex` stop-loss JSON.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LegacyStopLossReport {
    pub path: String,
    pub file_sha256_hex: String,
    pub tripped: bool,
    pub trip_reason: Option<String>,
    pub tripped_at_ms: Option<i64>,
    pub last_ts_ms: i64,
    pub sample_count: usize,
    pub persisted: PersistedStopLoss,
}

/// Read-only compatibility & structural integrity report for a legacy `funding-arb-5ex` SQLite DB.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LegacySqliteCompatReport {
    pub db_path: String,
    pub ledger_identity: Option<String>,
    pub realized_pnl_raw: i128,
    pub required_tables_present: Vec<String>,
    pub missing_tables: Vec<String>,
    pub schema_warnings: Vec<String>,
    pub positions_total: usize,
    pub non_flat_positions: Vec<LegacyPositionRow>,
    pub orders_total: usize,
    pub orders_missing_fee_count: usize,
    pub active_tracked_orders_count: usize,
    #[serde(default)]
    pub active_tracked_orders: Vec<LegacyActiveOrderRow>,
    pub funding_settlements_count: usize,
    pub funding_settlements_sum_raw: i128,
    pub execution_fills_count: usize,
    pub execution_fills_fee_sum_raw: i128,
    pub execution_fills_fee_missing_count: usize,
    pub execution_fills_fee_confirmed_zero_count: usize,
    pub execution_fills_fee_reported_count: usize,
    pub stop_loss_risk_events_count: usize,
    pub latest_stop_loss_detail: Option<String>,
    pub protective_cancel_risk_events_count: usize,
    /// Maximum state timestamp observed across all tables (for causal initial-state verification).
    #[serde(default)]
    pub max_state_ts_ms: Option<i64>,
    /// SHA-256 hex digest of the consistent materialized SQLite snapshot bytes.
    #[serde(default)]
    pub source_sha256_hex: String,
    /// Content-bound SHA-256 hex digest over ALL logical business state (positions, active orders,
    /// fills, funding, opening realized_pnl_usd, and stop-loss risk events; invariant across physical
    /// WAL checkpoints!).
    #[serde(default)]
    pub logical_state_sha256_hex: String,
    /// Full historical execution fills extracted for real Ledger recovery from initial legacy DB.
    #[serde(default)]
    pub initial_fills: Vec<FillRecord>,
    /// Full historical funding settlements extracted for real Ledger recovery from initial legacy DB.
    #[serde(default)]
    pub initial_funding_settlements: Vec<FundingSettlement>,
}

/// Compute a cryptographic content-bound `initial_state_identity` binding initial DB logical
/// content (positions, active orders, opening ledger realized PnL, fills/funding, risk events)
/// AND optional legacy stop-loss JSON file identity!
pub fn compute_initial_state_identity(
    initial_report: Option<&LegacySqliteCompatReport>,
    stop_loss_report: Option<&LegacyStopLossReport>,
) -> String {
    match (initial_report, stop_loss_report) {
        (Some(rep), Some(sl)) => format!(
            "initial_db:{}@{}:sha256:{}:sl_sha256:{}",
            rep.ledger_identity.as_deref().unwrap_or("unknown"),
            rep.max_state_ts_ms.unwrap_or(0),
            rep.logical_state_sha256_hex,
            sl.file_sha256_hex
        ),
        (Some(rep), None) => format!(
            "initial_db:{}@{}:sha256:{}",
            rep.ledger_identity.as_deref().unwrap_or("unknown"),
            rep.max_state_ts_ms.unwrap_or(0),
            rep.logical_state_sha256_hex
        ),
        (None, Some(sl)) => format!("clean_start:sl_sha256:{}", sl.file_sha256_hex),
        (None, None) => "clean_start".to_string(),
    }
}

/// Strictly parse & validate a legacy Rust `funding-arb-5ex/src/risk/stop_loss.rs` JSON state file,
/// returning file SHA-256, timestamp metadata, and `PersistedStopLoss` (rejects contradictory or
/// malformed stop-loss states).
pub fn load_legacy_stop_loss_report(path: &Path) -> Result<LegacyStopLossReport, CoreError> {
    #[derive(Deserialize)]
    struct LegacyEquitySample {
        ts_secs: i64,
        equity_usd: f64,
    }
    #[derive(Deserialize)]
    struct LegacyStopLossState {
        tripped: bool,
        trip_reason: Option<String>,
        tripped_at_secs: Option<i64>,
        last_ts_secs: i64,
        #[serde(default)]
        samples: Vec<LegacyEquitySample>,
    }
    let raw_bytes = std::fs::read(path).map_err(|e| {
        CoreError::Storage(format!(
            "read legacy stop-loss json {}: {e}",
            path.display()
        ))
    })?;
    let file_sha256_hex = sha256_hex(&raw_bytes);
    let raw = std::str::from_utf8(&raw_bytes).map_err(|e| {
        CoreError::InvariantViolation(format!(
            "legacy stop-loss JSON {} is not valid UTF-8: {e}",
            path.display()
        ))
    })?;
    let st: LegacyStopLossState = serde_json::from_str(raw).map_err(|e| {
        CoreError::InvariantViolation(format!(
            "corrupted legacy stop-loss JSON {}: {e}",
            path.display()
        ))
    })?;

    if st.last_ts_secs <= 0 {
        return Err(CoreError::InvariantViolation(format!(
            "SHADOW_CONTRADICTORY_INPUT: legacy stop-loss JSON {} has non-positive last_ts_secs={}",
            path.display(),
            st.last_ts_secs
        )));
    }
    let trip_reason = st
        .trip_reason
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    if st.tripped {
        if trip_reason.is_none() {
            return Err(CoreError::InvariantViolation(format!(
                "SHADOW_CONTRADICTORY_INPUT: legacy stop-loss JSON {} has tripped=true without trip_reason",
                path.display()
            )));
        }
        match st.tripped_at_secs {
            Some(ts) if ts > 0 && ts <= st.last_ts_secs => {}
            other => {
                return Err(CoreError::InvariantViolation(format!(
                    "SHADOW_CONTRADICTORY_INPUT: legacy stop-loss JSON {} has tripped=true with invalid tripped_at_secs={other:?} (last_ts_secs={})",
                    path.display(),
                    st.last_ts_secs
                )));
            }
        }
    } else if trip_reason.is_some() || st.tripped_at_secs.is_some() {
        return Err(CoreError::InvariantViolation(format!(
            "SHADOW_CONTRADICTORY_INPUT: legacy stop-loss JSON {} has tripped=false but trip_reason/tripped_at_secs set",
            path.display()
        )));
    }

    let mut mtm_samples: Vec<(i64, i128)> = Vec::with_capacity(st.samples.len());
    for s in &st.samples {
        if s.ts_secs <= 0 || s.ts_secs > st.last_ts_secs || !s.equity_usd.is_finite() {
            return Err(CoreError::InvariantViolation(format!(
                "SHADOW_CONTRADICTORY_INPUT: legacy stop-loss JSON {} contains invalid equity sample (ts_secs={}, equity_usd={})",
                path.display(),
                s.ts_secs,
                s.equity_usd
            )));
        }
        let u = Usd::from_f64_lossy(s.equity_usd).ok_or_else(|| {
            CoreError::InvariantViolation(format!(
                "SHADOW_CONTRADICTORY_INPUT: legacy stop-loss JSON {} equity sample out of range ({})",
                path.display(),
                s.equity_usd
            ))
        })?;
        mtm_samples.push((s.ts_secs.saturating_mul(1_000), u.raw()));
    }

    let tripped_at_ms = st.tripped_at_secs.map(|s| s.saturating_mul(1_000));
    let last_ts_ms = st.last_ts_secs.saturating_mul(1_000);
    let sample_count = mtm_samples.len();
    let persisted = PersistedStopLoss {
        latched: st.tripped,
        latch_reason: trip_reason.clone(),
        latched_ms: tripped_at_ms,
        realized_samples: mtm_samples.clone(),
        mtm_samples,
        ..PersistedStopLoss::default()
    };
    Ok(LegacyStopLossReport {
        path: path.display().to_string(),
        file_sha256_hex,
        tripped: st.tripped,
        trip_reason,
        tripped_at_ms,
        last_ts_ms,
        sample_count,
        persisted,
    })
}

/// Read-only parser for legacy Rust `funding-arb-5ex/src/risk/stop_loss.rs` JSON state file.
pub fn load_legacy_stop_loss_json(path: &Path) -> Result<PersistedStopLoss, CoreError> {
    load_legacy_stop_loss_report(path).map(|r| r.persisted)
}

fn parse_legacy_order_status(s: &str) -> Option<OrderStatus> {
    match s.trim().to_ascii_lowercase().as_str() {
        "pendingsubmit" | "pending_submit" => Some(OrderStatus::PendingSubmit),
        "resting" | "open" | "live" => Some(OrderStatus::Resting),
        "partiallyfilled" | "partially_filled" => Some(OrderStatus::PartiallyFilled),
        "pendingcancel" | "pending_cancel" => Some(OrderStatus::PendingCancel),
        "filled" => Some(OrderStatus::Filled),
        "cancelled" | "canceled" => Some(OrderStatus::Cancelled),
        "rejected" => Some(OrderStatus::Rejected),
        "expired" => Some(OrderStatus::Expired),
        "unknown" => Some(OrderStatus::Unknown),
        _ => None,
    }
}

fn parse_legacy_order_type(s: &str) -> Option<OrderType> {
    match s.trim().to_ascii_lowercase().as_str() {
        "alo" | "postonly" | "post_only" => Some(OrderType::Alo),
        "ioc" => Some(OrderType::Ioc),
        "gtc" => Some(OrderType::Gtc),
        _ => None,
    }
}

fn parse_legacy_order_role(s: &str) -> OrderRole {
    match s.trim().to_ascii_lowercase().as_str() {
        "entrymaker" | "entry_maker" => OrderRole::EntryMaker,
        "entrytaker" | "entry_taker" => OrderRole::EntryTaker,
        "hedge" | "hedgetaker" | "hedge_taker" => OrderRole::HedgeTaker,
        "exitmaker" | "exit_maker" | "closemaker" | "close_maker" => OrderRole::CloseMaker,
        "exittaker" | "exit_taker" | "closetaker" | "close_taker" => OrderRole::CloseTaker,
        "emergencyclose" | "emergency_close" | "reduceonly" | "reduce_only" => {
            OrderRole::ReduceOnly
        }
        _ => OrderRole::EntryMaker,
    }
}

fn try_reconstruct_legacy_tracked_order(
    conn: &Connection,
    has_orders_table: bool,
    cid: &str,
    pair_id: &str,
    venue: Venue,
    status_str: &str,
    payload_json: &str,
    updated_ms: i64,
) -> Option<TrackedOrder> {
    let status = parse_legacy_order_status(status_str)?;
    let val = serde_json::from_str::<serde_json::Value>(payload_json).ok();

    let mut symbol = val
        .as_ref()
        .and_then(|v| v.get("symbol"))
        .and_then(serde_json::Value::as_str)
        .map(normalize_symbol)
        .filter(|s| !s.is_empty());
    let mut side = val
        .as_ref()
        .and_then(|v| v.get("side"))
        .and_then(serde_json::Value::as_str)
        .and_then(|s| match s.trim().to_ascii_lowercase().as_str() {
            "buy" => Some(Side::Buy),
            "sell" => Some(Side::Sell),
            _ => None,
        });
    let mut order_type = val
        .as_ref()
        .and_then(|v| v.get("order_type"))
        .and_then(serde_json::Value::as_str)
        .and_then(parse_legacy_order_type);
    let role = val
        .as_ref()
        .and_then(|v| v.get("role"))
        .and_then(serde_json::Value::as_str)
        .map(parse_legacy_order_role)
        .unwrap_or(OrderRole::EntryMaker);
    let reduce_only = val
        .as_ref()
        .and_then(|v| v.get("reduce_only"))
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    let mut price = val
        .as_ref()
        .and_then(|v| v.get("price"))
        .and_then(serde_json::Value::as_f64)
        .and_then(Price::from_f64_lossy)
        .filter(|p| p.is_positive());
    let mut qty = val
        .as_ref()
        .and_then(|v| v.get("qty"))
        .and_then(serde_json::Value::as_f64)
        .and_then(Qty::from_f64_lossy)
        .filter(|q| q.is_positive());
    let mut exchange_order_id = val
        .as_ref()
        .and_then(|v| v.get("exchange_order_id"))
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let mut cum_filled_qty = val
        .as_ref()
        .and_then(|v| v.get("cum_filled_qty"))
        .and_then(serde_json::Value::as_f64)
        .and_then(Qty::from_f64_lossy)
        .unwrap_or(Qty::ZERO);

    // Fallback to matching row in `orders` table when `payload_json` is minimal.
    if (symbol.is_none()
        || side.is_none()
        || order_type.is_none()
        || price.is_none()
        || qty.is_none())
        && has_orders_table
    {
        if let Ok((oid, sym, side_s, ot_s, px_f, qty_f, filled_f)) = conn.query_row(
            "SELECT exchange_order_id, symbol, side, order_type, price, qty, filled_qty FROM orders WHERE client_order_id = ?1",
            [cid],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, f64>(4)?,
                    r.get::<_, f64>(5)?,
                    r.get::<_, f64>(6)?,
                ))
            },
        ) {
            if symbol.is_none() {
                let norm = normalize_symbol(&sym);
                if !norm.is_empty() {
                    symbol = Some(norm);
                }
            }
            if side.is_none() {
                side = match side_s.trim().to_ascii_lowercase().as_str() {
                    "buy" => Some(Side::Buy),
                    "sell" => Some(Side::Sell),
                    _ => None,
                };
            }
            if order_type.is_none() {
                order_type = parse_legacy_order_type(&ot_s);
            }
            if price.is_none() {
                price = Price::from_f64_lossy(px_f).filter(|p| p.is_positive());
            }
            if qty.is_none() {
                qty = Qty::from_f64_lossy(qty_f).filter(|q| q.is_positive());
            }
            if exchange_order_id.is_none() && !oid.trim().is_empty() {
                exchange_order_id = Some(oid);
            }
            if cum_filled_qty.is_zero() && filled_f > 0.0 {
                if let Some(fq) = Qty::from_f64_lossy(filled_f) {
                    cum_filled_qty = fq;
                }
            }
        }
    }

    let mut ord = TrackedOrder::new_pending(
        cid.to_string(),
        pair_id.to_string(),
        venue,
        symbol?,
        side?,
        order_type?,
        role,
        reduce_only,
        price?,
        qty?,
        updated_ms.max(1),
    )
    .ok()?;
    ord.exchange_order_id = exchange_order_id;
    ord.status = status;
    ord.cum_filled_qty = cum_filled_qty.min(ord.qty);
    ord.updated_ms = updated_ms.max(1);
    Some(ord)
}

/// Inspect a legacy `funding-arb-5ex` SQLite database strictly via an **isolated temporary copy**
/// (`IsolatedSqliteSnapshot::from_readonly_source`), so SQLite NEVER opens `db_path` directly and
/// NEVER creates `-wal` or `-shm` sidecar files in the source directory!
pub fn inspect_legacy_arb5_sqlite_readonly(
    db_path: &Path,
) -> Result<LegacySqliteCompatReport, CoreError> {
    let isolated = IsolatedSqliteSnapshot::from_readonly_source(db_path)?;
    let source_sha256_hex = isolated.source_sha256_hex().to_string();
    let conn = Connection::open_with_flags(
        isolated.path(),
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|e| {
        CoreError::Storage(format!(
            "open isolated copy of legacy db {}: {e}",
            db_path.display()
        ))
    })?;
    conn.execute_batch("PRAGMA query_only = ON;")
        .map_err(|e| CoreError::Storage(format!("set query_only on isolated legacy db: {e}")))?;

    const EXPECTED_TABLES: &[&str] = &[
        "positions",
        "orders",
        "tracked_orders",
        "funding_settlements",
        "execution_fills",
        "engine_meta",
        "risk_events",
    ];
    let mut existing_tables = rustc_hash::FxHashSet::default();
    {
        let mut stmt = conn
            .prepare("SELECT name FROM sqlite_master WHERE type = 'table'")
            .map_err(|e| CoreError::Storage(format!("list legacy tables: {e}")))?;
        let rows = stmt
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(|e| CoreError::Storage(format!("query legacy tables: {e}")))?;
        for r in rows {
            existing_tables.insert(r.map_err(|e| CoreError::Storage(e.to_string()))?);
        }
    }

    let mut required_tables_present = Vec::new();
    let mut missing_tables = Vec::new();
    for &t in EXPECTED_TABLES {
        if existing_tables.contains(t) {
            required_tables_present.push(t.to_string());
        } else {
            missing_tables.push(t.to_string());
        }
    }

    let mut schema_warnings = Vec::new();
    let mut ledger_identity = None;
    let mut realized_pnl_raw = 0i128;
    if existing_tables.contains("engine_meta") {
        let mut stmt = conn
            .prepare("SELECT key, value FROM engine_meta")
            .map_err(|e| CoreError::Storage(e.to_string()))?;
        let rows = stmt
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
            .map_err(|e| CoreError::Storage(e.to_string()))?;
        for r in rows {
            let (k, v) = r.map_err(|e| CoreError::Storage(e.to_string()))?;
            if k == "ledger_identity" {
                ledger_identity = Some(v);
            } else if k == "realized_pnl_usd" {
                if let Ok(f) = v.parse::<f64>() {
                    realized_pnl_raw = Usd::from_f64_lossy(f).unwrap_or(Usd::ZERO).raw();
                } else {
                    schema_warnings.push(format!("unparseable engine_meta.realized_pnl_usd={v}"));
                }
            }
        }
    }

    let mut positions_total = 0usize;
    let mut non_flat_positions = Vec::new();
    if existing_tables.contains("positions") {
        let mut stmt = conn
            .prepare(
                "SELECT pair_id, symbol, long_venue, short_venue, state, long_qty, short_qty, long_entry_px, short_entry_px, accrued_funding_usd, realized_fees_usd FROM positions ORDER BY pair_id ASC",
            )
            .map_err(|e| CoreError::Storage(format!("query legacy positions: {e}")))?;
        let rows = stmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, f64>(5)?,
                    r.get::<_, f64>(6)?,
                    r.get::<_, f64>(7)?,
                    r.get::<_, f64>(8)?,
                    r.get::<_, f64>(9)?,
                    r.get::<_, f64>(10)?,
                ))
            })
            .map_err(|e| CoreError::Storage(e.to_string()))?;
        for r in rows {
            let (pid, sym, lv, sv, state, lq, sq, lpx, spx, fund, fees) =
                r.map_err(|e| CoreError::Storage(e.to_string()))?;
            positions_total += 1;
            let (Some(long_venue), Some(short_venue)) =
                (Venue::from_str_opt(&lv), Venue::from_str_opt(&sv))
            else {
                schema_warnings.push(format!("position {pid} has unknown venue ({lv}, {sv})"));
                continue;
            };
            if state != "Flat" || lq.abs() > 1e-12 || sq.abs() > 1e-12 {
                non_flat_positions.push(LegacyPositionRow {
                    pair_id: pid,
                    symbol: sym,
                    long_venue,
                    short_venue,
                    state,
                    long_qty_raw: Qty::from_f64_lossy(lq.abs()).unwrap_or(Qty::ZERO).raw(),
                    short_qty_raw: Qty::from_f64_lossy(sq.abs()).unwrap_or(Qty::ZERO).raw(),
                    long_entry_px_raw: Price::from_f64_lossy(lpx.abs())
                        .unwrap_or(Price::ZERO)
                        .raw(),
                    short_entry_px_raw: Price::from_f64_lossy(spx.abs())
                        .unwrap_or(Price::ZERO)
                        .raw(),
                    accrued_funding_raw: Usd::from_f64_lossy(fund).unwrap_or(Usd::ZERO).raw(),
                    realized_fees_raw: Usd::from_f64_lossy(fees).unwrap_or(Usd::ZERO).raw(),
                });
            }
        }
    }

    let mut orders_total = 0usize;
    let mut orders_missing_fee_count = 0usize;
    if existing_tables.contains("orders") {
        orders_total = conn
            .query_row("SELECT COUNT(*) FROM orders", [], |r| r.get::<_, i64>(0))
            .unwrap_or(0) as usize;
        let has_fee_status = conn
            .prepare("PRAGMA table_info(orders)")
            .ok()
            .and_then(|mut s| {
                s.query_map([], |r| r.get::<_, String>(1))
                    .ok()
                    .map(|it| it.flatten().any(|c| c == "fee_status"))
            })
            .unwrap_or(false);
        if has_fee_status {
            orders_missing_fee_count = conn
                .query_row(
                    "SELECT COUNT(*) FROM orders WHERE fee_status = 'missing'",
                    [],
                    |r| r.get::<_, i64>(0),
                )
                .unwrap_or(0) as usize;
        } else {
            schema_warnings.push(
                "legacy orders table missing fee_status column (pre-migration schema)".into(),
            );
        }
    }

    let mut active_tracked_orders = Vec::new();
    let active_tracked_orders_count = if existing_tables.contains("tracked_orders") {
        let mut stmt = conn
            .prepare(
                "SELECT client_order_id, pair_id, venue, status, payload_json, updated_ms
                 FROM tracked_orders
                 WHERE status NOT IN ('Filled', 'Cancelled', 'Rejected')
                 ORDER BY client_order_id ASC",
            )
            .map_err(|e| CoreError::Storage(format!("query legacy tracked_orders: {e}")))?;
        let rows = stmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, i64>(5)?,
                ))
            })
            .map_err(|e| CoreError::Storage(e.to_string()))?;
        let has_orders = existing_tables.contains("orders");
        for r in rows {
            let (cid, pid, v_s, st_s, payload_json, upd_ms) =
                r.map_err(|e| CoreError::Storage(e.to_string()))?;
            let Some(venue) = Venue::from_str_opt(&v_s) else {
                schema_warnings.push(format!("tracked_order {cid} has unknown venue '{v_s}'"));
                continue;
            };
            let reconstructed = try_reconstruct_legacy_tracked_order(
                &conn,
                has_orders,
                &cid,
                &pid,
                venue,
                &st_s,
                &payload_json,
                upd_ms,
            );
            active_tracked_orders.push(LegacyActiveOrderRow {
                client_order_id: cid,
                pair_id: pid,
                venue,
                status: st_s,
                payload_json,
                updated_ms: upd_ms,
                reconstructed,
            });
        }
        active_tracked_orders.len()
    } else {
        0
    };

    let mut funding_settlements_count = 0usize;
    let mut funding_settlements_sum_raw = 0i128;
    let mut initial_funding_settlements = Vec::new();
    let mut max_state_ts_ms: Option<i64> = None;
    let mut bump_ts = |ts: i64| {
        if ts > 0 {
            max_state_ts_ms = Some(max_state_ts_ms.map_or(ts, |m| m.max(ts)));
        }
    };
    let query_max_col = |table: &str, col: &str| -> Option<i64> {
        let sql = format!("SELECT MAX({col}) FROM {table}");
        conn.query_row(&sql, [], |r| r.get::<_, Option<i64>>(0))
            .ok()
            .flatten()
    };
    if existing_tables.contains("positions") {
        if let Some(t) = query_max_col("positions", "updated_ms") {
            bump_ts(t);
        }
    }
    if existing_tables.contains("orders") {
        if let Some(t) = query_max_col("orders", "ts_ms") {
            bump_ts(t);
        }
    }
    if existing_tables.contains("tracked_orders") {
        if let Some(t) = query_max_col("tracked_orders", "updated_ms") {
            bump_ts(t);
        }
    }
    if existing_tables.contains("risk_events") {
        if let Some(t) = query_max_col("risk_events", "ts_ms") {
            bump_ts(t);
        }
    }

    if existing_tables.contains("funding_settlements") {
        if let Some(t) = query_max_col("funding_settlements", "ts_ms") {
            bump_ts(t);
        }
        let has_pair_id = conn
            .prepare("PRAGMA table_info(funding_settlements)")
            .ok()
            .and_then(|mut s| {
                s.query_map([], |r| r.get::<_, String>(1))
                    .ok()
                    .map(|it| it.flatten().any(|c| c == "pair_id"))
            })
            .unwrap_or(false);
        let sql = if has_pair_id {
            "SELECT settlement_id, pair_id, venue, symbol, amount_usd, ts_ms FROM funding_settlements"
        } else {
            "SELECT settlement_id, NULL, venue, symbol, amount_usd, ts_ms FROM funding_settlements"
        };
        let mut stmt = conn
            .prepare(sql)
            .map_err(|e| CoreError::Storage(e.to_string()))?;
        let rows = stmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, f64>(4)?,
                    r.get::<_, i64>(5)?,
                ))
            })
            .map_err(|e| CoreError::Storage(e.to_string()))?;
        for r in rows {
            let (sid, pid, v_s, sym, amt, ts_ms) =
                r.map_err(|e| CoreError::Storage(e.to_string()))?;
            funding_settlements_count += 1;
            let amt_usd = Usd::from_f64_lossy(amt).unwrap_or(Usd::ZERO);
            funding_settlements_sum_raw += amt_usd.raw();
            bump_ts(ts_ms);
            if let Some(v) = Venue::from_str_opt(&v_s) {
                initial_funding_settlements.push(FundingSettlement {
                    environment: crate::model::DEFAULT_ACCOUNT_ENV.to_string(),
                    venue: v,
                    account_id: crate::model::DEFAULT_ACCOUNT_ID.to_string(),
                    settlement_id: sid,
                    pair_id: pid.filter(|s| !s.trim().is_empty()),
                    symbol: normalize_symbol(&sym),
                    amount_usd: amt_usd,
                    settle_ts_ms: ts_ms.max(1),
                });
            }
        }
    }

    let mut execution_fills_count = 0usize;
    let mut execution_fills_fee_sum_raw = 0i128;
    let mut execution_fills_fee_missing_count = 0usize;
    let mut execution_fills_fee_confirmed_zero_count = 0usize;
    let mut execution_fills_fee_reported_count = 0usize;
    let mut initial_fills = Vec::new();
    if existing_tables.contains("execution_fills") {
        let mut ef_cols = rustc_hash::FxHashSet::default();
        if let Ok(mut s) = conn.prepare("PRAGMA table_info(execution_fills)") {
            if let Ok(it) = s.query_map([], |r| r.get::<_, String>(1)) {
                for c in it.flatten() {
                    ef_cols.insert(c);
                }
            }
        }
        let ts_col = if ef_cols.contains("executed_ts_ms") {
            "executed_ts_ms"
        } else {
            "ts_ms"
        };
        let bf_col = if ef_cols.contains("backfilled_ts_ms") {
            "backfilled_ts_ms"
        } else {
            ts_col
        };
        let oid_col = if ef_cols.contains("order_id") {
            "order_id"
        } else {
            "NULL"
        };
        if let Some(t) = query_max_col("execution_fills", ts_col) {
            bump_ts(t);
        }
        let sql = format!(
            "SELECT venue, fill_id, symbol, {oid_col}, side, qty, price, fee_usd, fee_status, {ts_col}, {bf_col} FROM execution_fills"
        );
        let mut stmt = conn
            .prepare(&sql)
            .map_err(|e| CoreError::Storage(e.to_string()))?;
        let rows = stmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, Option<String>>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, f64>(5)?,
                    r.get::<_, f64>(6)?,
                    r.get::<_, Option<f64>>(7)?,
                    r.get::<_, String>(8)?,
                    r.get::<_, i64>(9)?,
                    r.get::<_, i64>(10)?,
                ))
            })
            .map_err(|e| CoreError::Storage(e.to_string()))?;
        for r in rows {
            let (v_s, fid, sym, oid_opt, side_s, qty_f, px_f, fee_opt, status_s, ts_ms, bf_ms) =
                r.map_err(|e| CoreError::Storage(e.to_string()))?;
            execution_fills_count += 1;
            bump_ts(ts_ms);
            let fee_status = match status_s.trim().to_ascii_lowercase().as_str() {
                "reported" => match fee_opt.and_then(Usd::from_f64_lossy) {
                    Some(u) => {
                        execution_fills_fee_reported_count += 1;
                        execution_fills_fee_sum_raw += u.raw();
                        FeeStatus::Reported(u)
                    }
                    None => {
                        execution_fills_fee_missing_count += 1;
                        FeeStatus::Missing
                    }
                },
                "confirmed_zero" => {
                    execution_fills_fee_confirmed_zero_count += 1;
                    FeeStatus::ConfirmedZero
                }
                _ => {
                    execution_fills_fee_missing_count += 1;
                    FeeStatus::Missing
                }
            };
            if let (Some(venue), Some(qty), Some(price)) = (
                Venue::from_str_opt(&v_s),
                Qty::from_f64_lossy(qty_f.abs()).filter(|q| q.is_positive()),
                Price::from_f64_lossy(px_f.abs()).filter(|p| p.is_positive()),
            ) {
                let side = match side_s.trim().to_ascii_lowercase().as_str() {
                    "buy" => Side::Buy,
                    _ => Side::Sell,
                };
                initial_fills.push(FillRecord {
                    environment: crate::model::DEFAULT_ACCOUNT_ENV.to_string(),
                    venue,
                    account_id: crate::model::DEFAULT_ACCOUNT_ID.to_string(),
                    fill_id: fid,
                    client_order_id: None,
                    exchange_order_id: oid_opt.filter(|s| !s.trim().is_empty()),
                    pair_id: None,
                    symbol: normalize_symbol(&sym),
                    side,
                    qty,
                    price,
                    fee_status,
                    settle_ts_ms: ts_ms.max(1),
                    backfill_ts_ms: bf_ms.max(ts_ms.max(1)),
                });
            }
        }
    }

    let mut stop_loss_risk_events_count = 0usize;
    let mut latest_stop_loss_detail = None;
    let mut protective_cancel_risk_events_count = 0usize;
    if existing_tables.contains("risk_events") {
        let mut stmt = conn
            .prepare("SELECT event_type, detail FROM risk_events ORDER BY id ASC")
            .map_err(|e| CoreError::Storage(e.to_string()))?;
        let rows = stmt
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
            .map_err(|e| CoreError::Storage(e.to_string()))?;
        for r in rows {
            let (et, dt) = r.map_err(|e| CoreError::Storage(e.to_string()))?;
            let upper = et.to_ascii_uppercase();
            if upper.contains("STOP_LOSS") || upper.contains("EMERGENCY_HALT") {
                stop_loss_risk_events_count += 1;
                latest_stop_loss_detail = Some(format!("{et}:{dt}"));
            }
            if upper.contains("CANCEL")
                || upper.contains("DISCONNECT")
                || upper.contains("QUARANTINE")
            {
                protective_cancel_risk_events_count += 1;
            }
        }
    }

    initial_fills.sort_by(|a, b| (a.venue, &a.fill_id).cmp(&(b.venue, &b.fill_id)));
    initial_funding_settlements
        .sort_by(|a, b| (a.venue, &a.settlement_id).cmp(&(b.venue, &b.settlement_id)));

    let canonical_logical_json = serde_json::json!({
        "ledger_identity": &ledger_identity,
        "realized_pnl_raw": realized_pnl_raw,
        "max_state_ts_ms": max_state_ts_ms,
        "positions": &non_flat_positions,
        "active_tracked_orders": &active_tracked_orders,
        "orders_total": orders_total,
        "orders_missing_fee_count": orders_missing_fee_count,
        "funding_settlements": &initial_funding_settlements,
        "execution_fills": &initial_fills,
        "stop_loss_risk_events_count": stop_loss_risk_events_count,
        "latest_stop_loss_detail": &latest_stop_loss_detail,
        "protective_cancel_risk_events_count": protective_cancel_risk_events_count,
    })
    .to_string();
    let logical_state_sha256_hex = sha256_hex(canonical_logical_json.as_bytes());

    Ok(LegacySqliteCompatReport {
        db_path: db_path.display().to_string(),
        ledger_identity,
        realized_pnl_raw,
        required_tables_present,
        missing_tables,
        schema_warnings,
        positions_total,
        non_flat_positions,
        orders_total,
        orders_missing_fee_count,
        active_tracked_orders_count,
        active_tracked_orders,
        funding_settlements_count,
        funding_settlements_sum_raw,
        execution_fills_count,
        execution_fills_fee_sum_raw,
        execution_fills_fee_missing_count,
        execution_fills_fee_confirmed_zero_count,
        execution_fills_fee_reported_count,
        stop_loss_risk_events_count,
        latest_stop_loss_detail,
        protective_cancel_risk_events_count,
        max_state_ts_ms,
        source_sha256_hex,
        logical_state_sha256_hex,
        initial_fills,
        initial_funding_settlements,
    })
}

/// Strictly inspect a legacy `funding-arb-5ex` SQLite database and synthesize an authoritative
/// `EngineStreamSummary` directly from its persisted rows (refuses incomplete/empty schemas!).
pub fn legacy_summary_from_sqlite_readonly(
    db_path: &Path,
) -> Result<(LegacySqliteCompatReport, EngineStreamSummary), CoreError> {
    let report = inspect_legacy_arb5_sqlite_readonly(db_path)?;
    if !report.missing_tables.is_empty() {
        return Err(CoreError::InvariantViolation(format!(
            "legacy SQLite '{}' is incomplete/incompatible (missing tables: {:?})",
            db_path.display(),
            report.missing_tables
        )));
    }

    let mut pos_map: FxHashMap<(Venue, String), i64> = FxHashMap::default();
    let mut pos_fees_raw = 0i128;
    for p in &report.non_flat_positions {
        if p.long_qty_raw > 0 {
            *pos_map.entry((p.long_venue, p.symbol.clone())).or_insert(0) += p.long_qty_raw;
        }
        if p.short_qty_raw > 0 {
            *pos_map
                .entry((p.short_venue, p.symbol.clone()))
                .or_insert(0) -= p.short_qty_raw;
        }
        pos_fees_raw += p.realized_fees_raw;
    }
    let mut net_positions: Vec<(Venue, String, i64)> = pos_map
        .into_iter()
        .filter(|(_, q)| *q != 0)
        .map(|((v, s), q)| (v, s, q))
        .collect();
    net_positions.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));

    let total_fees_raw = if report.execution_fills_fee_sum_raw > 0 {
        report.execution_fills_fee_sum_raw.max(pos_fees_raw)
    } else {
        pos_fees_raw
    };
    let gross_trade_pnl_raw = report
        .realized_pnl_raw
        .saturating_add(total_fees_raw)
        .saturating_sub(report.funding_settlements_sum_raw);

    let summary = EngineStreamSummary {
        last_ts_ms: report.max_state_ts_ms.unwrap_or(0),
        intents: Vec::new(),
        net_positions,
        gross_trade_pnl_raw,
        total_fees_raw,
        total_funding_raw: report.funding_settlements_sum_raw,
        realized_net_pnl_raw: report.realized_pnl_raw,
        unrealized_pnl_raw: None,
        fee_missing_count: report.execution_fills_fee_missing_count,
        fee_confirmed_zero_count: report.execution_fills_fee_confirmed_zero_count,
        fee_reported_count: report.execution_fills_fee_reported_count,
        risk_halted: report.stop_loss_risk_events_count > 0,
        risk_latch_reason: report.latest_stop_loss_detail.clone(),
        active_reconcile_locks: Vec::new(),
        protective_cancel_events: report.protective_cancel_risk_events_count,
        gateway_write_calls: 0,
        account_identity: report.ledger_identity.clone(),
        stream_first_ts_ms: None,
        stream_last_ts_ms: report.max_state_ts_ms,
        stream_sha256_hex: None,
        config_sha256_hex: None,
        initial_state_identity: None,
        venue_account_identities: Vec::new(),
        unobservable_fields: vec![
            "legacy_intents".into(),
            "legacy_unrealized_pnl".into(),
            "legacy_reconcile_locks".into(),
            "legacy_stream_provenance".into(),
        ],
    };

    Ok((report, summary))
}

/// Parse an explicit independent legacy stream observation summary JSON (`--legacy-summary`).
pub fn load_legacy_summary_json(path: &Path) -> Result<EngineStreamSummary, CoreError> {
    let raw = std::fs::read_to_string(path)
        .map_err(|e| CoreError::Storage(format!("read legacy summary {}: {e}", path.display())))?;
    serde_json::from_str(&raw).map_err(|e| {
        CoreError::InvariantViolation(format!(
            "invalid legacy summary JSON {}: {e}",
            path.display()
        ))
    })
}

/// Structured side-by-side comparison report between `trading-core` Shadow and independent legacy output.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShadowDiffReport {
    pub stream_provenance: String,
    pub legacy_baseline_source: String,
    /// True ONLY when BOTH sides prove same account identity, same stream/config provenance,
    /// same initial state, AND zero unobservable fields (prevents false "parity" claims!).
    pub comparable: bool,
    pub incomparable_reasons: Vec<String>,
    pub unobservable_fields: Vec<String>,
    pub account_identity_match: bool,
    pub stream_provenance_match: bool,
    pub config_provenance_match: bool,
    pub initial_state_match: bool,
    pub mainnet_cutover_authorized: bool,
    pub shadow_gateway_write_calls: usize,
    pub intent_matched_count: usize,
    pub intent_new_only: Vec<ShadowIntentDecision>,
    pub intent_legacy_only: Vec<ShadowIntentDecision>,
    pub position_diffs: Vec<PositionDiffRow>,
    pub fee_total_delta_raw: i128,
    pub fee_status_parity: bool,
    pub pnl_diff: PnlDiffSummary,
    pub risk_parity: RiskDiffSummary,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PositionDiffRow {
    pub venue: Venue,
    pub symbol: String,
    pub new_qty_raw: i64,
    pub legacy_qty_raw: i64,
    pub delta_qty_raw: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PnlDiffSummary {
    pub gross_trade_delta_raw: i128,
    pub realized_net_delta_raw: i128,
    pub unrealized_delta_raw: Option<i128>,
    pub funding_delta_raw: i128,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RiskDiffSummary {
    pub new_halted: bool,
    pub legacy_halted: bool,
    pub halt_parity: bool,
    pub new_locks: Vec<String>,
    pub legacy_locks: Vec<String>,
    pub new_protective_cancels: usize,
    pub legacy_protective_cancels: usize,
}

/// Compare `trading-core` shadow output against an independent legacy observation on the same stream.
pub fn compare_shadow_vs_legacy(
    stream_provenance: impl Into<String>,
    legacy_baseline_source: impl Into<String>,
    new_summary: &EngineStreamSummary,
    legacy_summary: &EngineStreamSummary,
) -> ShadowDiffReport {
    let mut intent_matched_count = 0usize;
    let mut intent_new_only = Vec::new();
    let mut matched_legacy_indices = vec![false; legacy_summary.intents.len()];

    for ni in &new_summary.intents {
        if let Some((idx, _)) = legacy_summary.intents.iter().enumerate().find(|(idx, li)| {
            !matched_legacy_indices[*idx]
                && li.kind == ni.kind
                && li.pair_id == ni.pair_id
                && li.symbol == ni.symbol
                && li.long_venue == ni.long_venue
                && li.short_venue == ni.short_venue
                && li.qty_raw == ni.qty_raw
                && li.risk_allowed == ni.risk_allowed
        }) {
            matched_legacy_indices[idx] = true;
            intent_matched_count += 1;
        } else {
            intent_new_only.push(ni.clone());
        }
    }
    let intent_legacy_only: Vec<ShadowIntentDecision> = legacy_summary
        .intents
        .iter()
        .enumerate()
        .filter(|(idx, _)| !matched_legacy_indices[*idx])
        .map(|(_, li)| li.clone())
        .collect();

    let mut pos_map: FxHashMap<(Venue, String), (i64, i64)> = FxHashMap::default();
    for &(v, ref s, q) in &new_summary.net_positions {
        pos_map.entry((v, s.clone())).or_default().0 = q;
    }
    for &(v, ref s, q) in &legacy_summary.net_positions {
        pos_map.entry((v, s.clone())).or_default().1 = q;
    }
    let mut position_diffs: Vec<PositionDiffRow> = pos_map
        .into_iter()
        .map(|((venue, symbol), (nq, lq))| PositionDiffRow {
            venue,
            symbol,
            new_qty_raw: nq,
            legacy_qty_raw: lq,
            delta_qty_raw: nq.saturating_sub(lq),
        })
        .collect();
    position_diffs.sort_by(|a, b| (a.venue, &a.symbol).cmp(&(b.venue, &b.symbol)));

    let fee_status_parity = new_summary.fee_missing_count == legacy_summary.fee_missing_count
        && new_summary.fee_confirmed_zero_count == legacy_summary.fee_confirmed_zero_count
        && new_summary.fee_reported_count == legacy_summary.fee_reported_count;

    // Provenance & same-origin verification (account, stream, config, initial state, unobservables)
    let mut incomparable_reasons = Vec::new();
    let norm_opt = |o: &Option<String>| {
        o.as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };
    let new_acct = norm_opt(&new_summary.account_identity);
    let leg_acct = norm_opt(&legacy_summary.account_identity);
    let account_identity_match = match (&new_acct, &leg_acct) {
        (Some(a), Some(b)) if a == b => true,
        (None, _) | (_, None) => {
            incomparable_reasons.push("missing_account_identity".into());
            false
        }
        (Some(a), Some(b)) => {
            incomparable_reasons.push(format!("account_identity_mismatch:new={a}:legacy={b}"));
            false
        }
    };

    let new_stream_hash = norm_opt(&new_summary.stream_sha256_hex);
    let leg_stream_hash = norm_opt(&legacy_summary.stream_sha256_hex);
    let stream_provenance_match = match (&new_stream_hash, &leg_stream_hash) {
        (Some(a), Some(b)) if a == b => {
            if new_summary.stream_first_ts_ms == legacy_summary.stream_first_ts_ms
                && new_summary.stream_last_ts_ms == legacy_summary.stream_last_ts_ms
            {
                true
            } else {
                incomparable_reasons.push(format!(
                    "stream_time_window_mismatch:new=({:?},{:?}):legacy=({:?},{:?})",
                    new_summary.stream_first_ts_ms,
                    new_summary.stream_last_ts_ms,
                    legacy_summary.stream_first_ts_ms,
                    legacy_summary.stream_last_ts_ms
                ));
                false
            }
        }
        (None, _) | (_, None) => {
            incomparable_reasons.push("missing_stream_sha256_provenance".into());
            false
        }
        (Some(a), Some(b)) => {
            incomparable_reasons.push(format!("stream_sha256_mismatch:new={a}:legacy={b}"));
            false
        }
    };

    let new_cfg_hash = norm_opt(&new_summary.config_sha256_hex);
    let leg_cfg_hash = norm_opt(&legacy_summary.config_sha256_hex);
    let config_provenance_match = match (&new_cfg_hash, &leg_cfg_hash) {
        (Some(a), Some(b)) if a == b => true,
        (None, _) | (_, None) => {
            incomparable_reasons.push("missing_config_sha256_provenance".into());
            false
        }
        (Some(a), Some(b)) => {
            incomparable_reasons.push(format!("config_sha256_mismatch:new={a}:legacy={b}"));
            false
        }
    };

    let new_init = norm_opt(&new_summary.initial_state_identity);
    let leg_init = norm_opt(&legacy_summary.initial_state_identity);
    let initial_state_match = match (&new_init, &leg_init) {
        (Some(a), Some(b)) if a == b => true,
        (None, _) | (_, None) => {
            incomparable_reasons.push("missing_initial_state_provenance".into());
            false
        }
        (Some(a), Some(b)) => {
            incomparable_reasons.push(format!("initial_state_mismatch:new={a}:legacy={b}"));
            false
        }
    };

    let mut unobservable_fields = new_summary.unobservable_fields.clone();
    for f in &legacy_summary.unobservable_fields {
        if !unobservable_fields.contains(f) {
            unobservable_fields.push(f.clone());
        }
    }
    let unrealized_delta_raw = new_summary
        .unrealized_pnl_raw
        .zip(legacy_summary.unrealized_pnl_raw)
        .filter(|_| {
            !unobservable_fields.iter().any(|u| {
                u.contains("unrealized")
                    || u.starts_with("missing_market_valuation")
                    || u.starts_with("missing_entry_cost_basis")
                    || u.starts_with("same_ms_fill_snapshot_ambiguity")
            })
        })
        .and_then(|(n, l)| n.checked_sub(l));
    if unrealized_delta_raw.is_none() {
        incomparable_reasons.push("unrealized_delta_unavailable".into());
    }
    let comparable = incomparable_reasons.is_empty() && unobservable_fields.is_empty();

    ShadowDiffReport {
        stream_provenance: stream_provenance.into(),
        legacy_baseline_source: legacy_baseline_source.into(),
        comparable,
        incomparable_reasons,
        unobservable_fields,
        account_identity_match,
        stream_provenance_match,
        config_provenance_match,
        initial_state_match,
        mainnet_cutover_authorized: false,
        shadow_gateway_write_calls: new_summary.gateway_write_calls,
        intent_matched_count,
        intent_new_only,
        intent_legacy_only,
        position_diffs,
        fee_total_delta_raw: new_summary
            .total_fees_raw
            .saturating_sub(legacy_summary.total_fees_raw),
        fee_status_parity,
        pnl_diff: PnlDiffSummary {
            gross_trade_delta_raw: new_summary
                .gross_trade_pnl_raw
                .saturating_sub(legacy_summary.gross_trade_pnl_raw),
            realized_net_delta_raw: new_summary
                .realized_net_pnl_raw
                .saturating_sub(legacy_summary.realized_net_pnl_raw),
            unrealized_delta_raw,
            funding_delta_raw: new_summary
                .total_funding_raw
                .saturating_sub(legacy_summary.total_funding_raw),
        },
        risk_parity: RiskDiffSummary {
            new_halted: new_summary.risk_halted,
            legacy_halted: legacy_summary.risk_halted,
            halt_parity: new_summary.risk_halted == legacy_summary.risk_halted,
            new_locks: new_summary.active_reconcile_locks.clone(),
            legacy_locks: legacy_summary.active_reconcile_locks.clone(),
            new_protective_cancels: new_summary.protective_cancel_events,
            legacy_protective_cancels: legacy_summary.protective_cancel_events,
        },
    }
}

impl ShadowDiffReport {
    pub fn to_json_pretty(&self) -> Result<String, CoreError> {
        serde_json::to_string_pretty(self)
            .map_err(|e| CoreError::Storage(format!("serialize shadow diff json: {e}")))
    }

    pub fn to_markdown(&self) -> String {
        let mut md = String::new();
        md.push_str("# Shadow Diff Report (trading-core vs legacy)\n\n");
        md.push_str(&format!(
            "- **Stream Provenance**: `{}`\n",
            self.stream_provenance
        ));
        md.push_str(&format!(
            "- **Legacy Baseline Source**: `{}`\n",
            self.legacy_baseline_source
        ));
        md.push_str(&format!(
            "- **Shadow Gateway Write Calls**: `{}` (invariant: MUST be `0`)\n",
            self.shadow_gateway_write_calls
        ));
        md.push_str(&format!(
            "- **Mainnet Cutover Authorized**: `{}` (offline/synthetic diff NEVER authorizes live cutover)\n",
            self.mainnet_cutover_authorized
        ));
        md.push_str(&format!(
            "- **Comparable**: `{}`\n- **Incomparable Reasons**: `{:?}`\n- **Unobservable Fields**: `{:?}`\n\n",
            self.comparable, self.incomparable_reasons, self.unobservable_fields
        ));
        md.push_str("## 1. Strategy Intents\n");
        md.push_str(&format!(
            "- Matched: `{}` | New-only: `{}` | Legacy-only: `{}`\n\n",
            self.intent_matched_count,
            self.intent_new_only.len(),
            self.intent_legacy_only.len()
        ));
        md.push_str("## 2. Positions\n");
        if self.position_diffs.is_empty() {
            md.push_str("- No open positions reported.\n\n");
        } else {
            md.push_str(
                "| Venue | Symbol | New Qty | Legacy Qty | Delta |\n|---|---|---|---|---|\n",
            );
            for r in &self.position_diffs {
                md.push_str(&format!(
                    "| {} | {} | {} | {} | {} |\n",
                    r.venue,
                    r.symbol,
                    SignedQty::from_raw(r.new_qty_raw),
                    SignedQty::from_raw(r.legacy_qty_raw),
                    SignedQty::from_raw(r.delta_qty_raw)
                ));
            }
            md.push('\n');
        }
        md.push_str("## 3. Fees & PnL Deltas (New - Legacy)\n");
        md.push_str(&format!(
            "- Fee Total Delta: `{}` | FeeStatus Count Parity: `{}`\n",
            Usd::from_raw(self.fee_total_delta_raw),
            self.fee_status_parity
        ));
        md.push_str(&format!(
            "- Gross Trade PnL Delta: `{}` | Realized Net PnL Delta: `{}` | Unrealized PnL Delta: `{}` | Funding Delta: `{}`\n\n",
            Usd::from_raw(self.pnl_diff.gross_trade_delta_raw),
            Usd::from_raw(self.pnl_diff.realized_net_delta_raw),
            self.pnl_diff
                .unrealized_delta_raw
                .map(|v| Usd::from_raw(v).to_string())
                .unwrap_or_else(|| "unavailable".into()),
            Usd::from_raw(self.pnl_diff.funding_delta_raw),
        ));
        md.push_str("## 4. Risk State\n");
        md.push_str(&format!(
            "- Halted Parity: `{}` (new=`{}`, legacy=`{}`)\n",
            self.risk_parity.halt_parity,
            self.risk_parity.new_halted,
            self.risk_parity.legacy_halted
        ));
        md.push_str(&format!(
            "- Protective Cancels: new=`{}`, legacy=`{}`\n",
            self.risk_parity.new_protective_cancels, self.risk_parity.legacy_protective_cancels
        ));
        md
    }
}

/// Independent reference evaluator used ONLY by `--builtin-drill` to compute legacy expected
/// values directly from raw drill inputs (NEVER copies `new_summary`).
fn compute_builtin_legacy_reference(
    t0: i64,
    fills: &[FillRecord],
    funding: &[FundingSettlement],
) -> EngineStreamSummary {
    let mut pos_map: FxHashMap<(Venue, String), i64> = FxHashMap::default();
    let mut fee_missing = 0usize;
    let mut fee_zero = 0usize;
    let mut fee_reported = 0usize;
    let mut total_fees_raw = 0i128;
    for f in fills {
        let dq = match f.side {
            Side::Buy => f.qty.raw(),
            Side::Sell => -f.qty.raw(),
        };
        *pos_map.entry((f.venue, f.symbol.clone())).or_insert(0) += dq;
        match f.fee_status {
            FeeStatus::Missing => fee_missing += 1,
            FeeStatus::ConfirmedZero => fee_zero += 1,
            FeeStatus::Reported(u) => {
                fee_reported += 1;
                total_fees_raw += u.raw();
            }
        }
    }
    let mut net_positions: Vec<(Venue, String, i64)> = pos_map
        .into_iter()
        .filter(|(_, q)| *q != 0)
        .map(|((v, s), q)| (v, s, q))
        .collect();
    net_positions.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
    let total_funding_raw: i128 = funding.iter().map(|fs| fs.amount_usd.raw()).sum();
    let realized_net_pnl_raw = total_funding_raw - total_fees_raw;
    let expected_intent = ShadowIntentDecision {
        ts_ms: t0 + 100,
        kind: "open_pair".into(),
        pair_id: "SOL:bulk:lighter".into(),
        symbol: "SOL".into(),
        long_venue: Some(Venue::Bulk),
        short_venue: Some(Venue::Lighter),
        qty_raw: Some(Qty::from_int(2).unwrap().raw()),
        risk_allowed: true,
        risk_veto_reason: None,
    };
    EngineStreamSummary {
        last_ts_ms: t0 + 2_100,
        intents: vec![expected_intent],
        net_positions,
        gross_trade_pnl_raw: 0,
        total_fees_raw,
        total_funding_raw,
        realized_net_pnl_raw,
        unrealized_pnl_raw: Some(0),
        fee_missing_count: fee_missing,
        fee_confirmed_zero_count: fee_zero,
        fee_reported_count: fee_reported,
        risk_halted: false,
        risk_latch_reason: None,
        active_reconcile_locks: Vec::new(),
        protective_cancel_events: 1,
        gateway_write_calls: 0,
        account_identity: Some("builtin_offline_drill_account".into()),
        stream_first_ts_ms: Some(t0),
        stream_last_ts_ms: Some(t0 + 2_100),
        stream_sha256_hex: Some("builtin_drill_stream_v1".into()),
        config_sha256_hex: Some("builtin_drill_config_v1".into()),
        initial_state_identity: Some("clean_start".into()),
        venue_account_identities: Vec::new(),
        unobservable_fields: Vec::new(),
    }
}

/// Deterministic self-contained offline shadow drill (`shadow_runner --builtin-drill`).
/// Enforces `OutputPathGuard` exclusive creation if `shadow_db_path` is provided and compares
/// `ShadowRunner` against an independent reference calculation (never copies `new_summary`).
pub fn run_builtin_offline_shadow_drill(
    shadow_db_path: Option<&Path>,
    arb5_toml_text: Option<&str>,
) -> Result<
    (
        EngineStreamSummary,
        ShadowDiffReport,
        Option<LegacyConfigCompatReport>,
    ),
    CoreError,
> {
    let storage = match shadow_db_path {
        Some(p) => {
            let mut guard = OutputPathGuard::new();
            guard.prepare_exclusive_sqlite_path(p, "shadow_db")?;
            Storage::open_file(p)?
        }
        None => Storage::open_in_memory()?,
    };
    run_builtin_offline_shadow_drill_with_storage(storage, arb5_toml_text)
}

/// Same deterministic drill accepting an already-exclusively-opened `Storage` (zero TOCTOU).
pub fn run_builtin_offline_shadow_drill_with_storage(
    storage: Storage,
    arb5_toml_text: Option<&str>,
) -> Result<
    (
        EngineStreamSummary,
        ShadowDiffReport,
        Option<LegacyConfigCompatReport>,
    ),
    CoreError,
> {
    let compat = arb5_toml_text.map(check_legacy_arb5_toml_compat);
    let shared_caps = match arb5_toml_text {
        Some(t) => parse_venue_capabilities_from_toml_checked(t)?,
        None => crate::model::VenueCapabilityTable::default(),
    };
    let mut eng_cfg = arb5_toml_text
        .map(EngineConfig::from_arb5_toml_str)
        .unwrap_or_else(EngineConfig::production_aligned);
    eng_cfg.execution_env = ExecutionEnvironment::Shadow;
    eng_cfg.risk.venue_capabilities = shared_caps;
    eng_cfg.ems.venue_capabilities = shared_caps;

    let mut strat_cfg = FundingArbConfig::synthetic_fixture();
    strat_cfg.min_persistence_ticks = 1;
    strat_cfg.target_pair_notional = Usd::from_dollars(370);
    strat_cfg.max_slice_notional = Usd::from_dollars(370);
    strat_cfg.venue_capabilities = shared_caps;

    let t0 = 1_700_000_000_000i64;
    let mut runner = ShadowRunner::open(
        eng_cfg,
        storage,
        Box::new(FundingArbStrategy::new(strat_cfg)),
        t0,
    )?;

    let bulk_sim = crate::sim::SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    let lighter_sim = crate::sim::SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    bulk_sim.set_position("SOL", SignedQty::from_f64_lossy(2.0).unwrap());
    lighter_sim.set_position("SOL", SignedQty::from_f64_lossy(-2.0).unwrap());
    let bulk_ro = Arc::new(ReadOnlyShadowGateway::new(bulk_sim));
    let lighter_ro = Arc::new(ReadOnlyShadowGateway::new(lighter_sim));
    runner.register_readonly_gateway(bulk_ro.clone())?;
    runner.register_readonly_gateway(lighter_ro.clone())?;

    let ndjson = r#"
{"type":"arb5_funding","venue":"bulk","symbol":"SOL","raw_symbol":"SOL-USD","category":"crypto","rate_1h_dec":0.0,"mark_px":185.0,"index_px":185.0,"funding_interval_h":1.0,"tick_size":0.01,"step_size":0.1,"min_qty":0.1,"min_notional":10.0,"recv_ms":1700000000000,"seq":1}
{"type":"arb5_funding","venue":"lighter","symbol":"SOL","raw_symbol":"SOL","category":"crypto","rate_1h_dec":0.0005,"mark_px":185.0,"index_px":185.0,"funding_interval_h":1.0,"tick_size":0.01,"step_size":0.1,"min_qty":0.1,"min_notional":10.0,"recv_ms":1700000000000,"seq":1}
{"type":"arb5_book","venue":"bulk","symbol":"SOL","raw_symbol":"SOL-USD","bids":[[184.98,200.0]],"asks":[[185.02,200.0]],"mid":185.0,"spread_bps":2.16,"recv_ms":1700000000000,"seq":1}
{"type":"arb5_book","venue":"lighter","symbol":"SOL","raw_symbol":"SOL","bids":[[184.98,200.0]],"asks":[[185.02,200.0]],"mid":185.0,"spread_bps":2.16,"recv_ms":1700000000000,"seq":1}
{"type":"feed_status","venue":"lighter","symbol":"SOL","connected":true,"reason":"book_invalid_or_crossed","ws_recv_ms":1700000002000}
"#;
    let (events, _, _) = load_shadow_ndjson_strict(std::io::Cursor::new(ndjson))?;
    for ev in events.iter().take(4) {
        runner.ingest_event(ev.clone())?;
    }
    runner.on_tick(t0 + 100)?;

    let drill_fills = vec![
        FillRecord {
            environment: crate::model::DEFAULT_ACCOUNT_ENV.to_string(),
            venue: Venue::Bulk,
            account_id: crate::model::DEFAULT_ACCOUNT_ID.to_string(),
            fill_id: "shadow-f1".into(),
            client_order_id: Some("leg-1".into()),
            exchange_order_id: Some("oid-1".into()),
            pair_id: Some("SOL:bulk:lighter".into()),
            symbol: "SOL".into(),
            side: Side::Buy,
            qty: Qty::from_int(2).unwrap(),
            price: Price::from_f64_lossy(184.98).unwrap(),
            fee_status: FeeStatus::ConfirmedZero,
            settle_ts_ms: t0 + 500,
            backfill_ts_ms: t0 + 500,
        },
        FillRecord {
            environment: crate::model::DEFAULT_ACCOUNT_ENV.to_string(),
            venue: Venue::Lighter,
            account_id: crate::model::DEFAULT_ACCOUNT_ID.to_string(),
            fill_id: "shadow-f2".into(),
            client_order_id: Some("leg-2".into()),
            exchange_order_id: Some("oid-2".into()),
            pair_id: Some("SOL:bulk:lighter".into()),
            symbol: "SOL".into(),
            side: Side::Sell,
            qty: Qty::from_int(2).unwrap(),
            price: Price::from_f64_lossy(184.96).unwrap(),
            fee_status: FeeStatus::ConfirmedZero,
            settle_ts_ms: t0 + 600,
            backfill_ts_ms: t0 + 600,
        },
    ];
    for f in &drill_fills {
        runner.ingest_event(CoreEvent::TradeFill(f.clone()))?;
    }
    let drill_funding = vec![FundingSettlement {
        environment: crate::model::DEFAULT_ACCOUNT_ENV.to_string(),
        venue: Venue::Lighter,
        account_id: crate::model::DEFAULT_ACCOUNT_ID.to_string(),
        settlement_id: "fs-1".into(),
        pair_id: Some("SOL:bulk:lighter".into()),
        symbol: "SOL".into(),
        amount_usd: Usd::from_cents(185),
        settle_ts_ms: t0 + 1_000,
    }];
    for fs in &drill_funding {
        runner.ingest_event(CoreEvent::FundingSettlement(fs.clone()))?;
    }

    runner.ingest_event(events[4].clone())?;
    runner.on_tick(t0 + 2_100)?;

    assert_eq!(bulk_ro.write_calls(), 0);
    assert_eq!(lighter_ro.write_calls(), 0);

    runner.set_provenance(
        Some("builtin_offline_drill_account".into()),
        Some(t0),
        Some(t0 + 2_100),
        Some("builtin_drill_stream_v1".into()),
        Some("builtin_drill_config_v1".into()),
        Some("clean_start".into()),
    );
    let new_summary = runner.summary();
    let legacy_ref = compute_builtin_legacy_reference(t0, &drill_fills, &drill_funding);
    let diff = compare_shadow_vs_legacy(
        "offline_builtin_arb5_ndjson_synthetic_drill",
        "independent_builtin_reference_calculator",
        &new_summary,
        &legacy_ref,
    );
    Ok((new_summary, diff, compat))
}

/// Read-only in-memory snapshot/fill recorder gateway for custom shadow replays.
#[derive(Default)]
pub struct RecordedReadOnlyGateway {
    venue: Venue,
    snapshot: Mutex<AccountSnapshot>,
    fills: Mutex<Vec<FillRecord>>,
}

impl RecordedReadOnlyGateway {
    pub fn new(venue: Venue, snapshot: AccountSnapshot, fills: Vec<FillRecord>) -> Self {
        Self {
            venue,
            snapshot: Mutex::new(snapshot),
            fills: Mutex::new(fills),
        }
    }

    pub fn set_snapshot(&self, snap: AccountSnapshot) {
        *self.snapshot.lock().unwrap() = snap;
    }
}

impl VenueGateway for RecordedReadOnlyGateway {
    fn is_simulated(&self) -> bool {
        true
    }
    fn ready(&self) -> bool {
        true
    }
    fn venue(&self) -> Venue {
        self.venue
    }
    fn place_order(&self, _req: &PlaceOrderRequest) -> Result<PlaceOrderReceipt, GatewayError> {
        Err(GatewayError::BusinessError(
            "RecordedReadOnlyGateway never accepts writes".into(),
        ))
    }
    fn cancel_order(&self, _req: &CancelOrderRequest) -> Result<CancelOrderReceipt, GatewayError> {
        Err(GatewayError::BusinessError(
            "RecordedReadOnlyGateway never accepts writes".into(),
        ))
    }
    fn query_order(&self, _req: &OrderQueryRequest) -> Result<OrderQueryReceipt, GatewayError> {
        Ok(OrderQueryReceipt::NotFound)
    }
    fn query_account_snapshot(&self) -> Result<AccountSnapshot, GatewayError> {
        Ok(self.snapshot.lock().unwrap().clone())
    }
    fn fetch_fills_page(
        &self,
        _cursor: Option<&str>,
        limit: usize,
    ) -> Result<FillPage, GatewayError> {
        let fills: Vec<FillRecord> = self
            .fills
            .lock()
            .unwrap()
            .iter()
            .take(limit)
            .cloned()
            .collect();
        Ok(FillPage {
            has_more: false,
            fills,
            next_cursor: None,
            has_missing_fields: false,
        })
    }
}
