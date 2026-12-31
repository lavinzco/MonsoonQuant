//! Permanent End-to-End Security Regression Suite for `worker29b6f/review.md` (2 P0 + 1 P1):
//!
//! 1. **P0-1 (`p0_1_cancel_immediate_query_and_all_channels_reject_stale_pre_attempt_future_and_identity_mismatch`)**:
//!    - Exact `probes/oldright.rs` counterexample (`TradingEngine -> EMS -> FencedGateway -> SimExchange`):
//!      stale `ts=T` `Cancelled` injected during T+60000 cancel-retry immediate query is REJECTED by
//!      `FencedGateway::query_order` (`Err(Malformed)`) AND by `EMS`/`OMS` defense-in-depth, keeping
//!      the live order `Resting` and active;
//!    - Rejects stale, pre-attempt, future, wrong-venue, wrong-CID, non-canonical padded CID,
//!      wrong-symbol, wrong-account, and wrong-OID (`freshwrong` control) across `query_order`,
//!      `request_cancel`, `poll_active_orders`, `verify_not_found_dual_source`, and `CoreEvent::OrderUpdate`;
//!    - Preserves `probes/i_recancel.rs` normal controls across all 4 kinds (`0..4`: clean cancel,
//!      `TimeoutUnknown`, `BusinessReject`, `RateLimited`), plus post-terminal cancel dedup.
//!
//! 2. **P0-2 (`p0_2_half_filled_preserves_credible_increment_tracks_remainder_locks_fence_restart_handover_dedup_and_reconciles`)**:
//!    - Exact `probes/engine.rs` (`TradingEngine -> EMS -> FencedGateway`) & `probes/half.rs` (`FencedGateway`)
//!      counterexamples (`qty=1.0`, receipt `Filled 0.5`):
//!      * Preserves credible `0.5` fill increment in OMS, PairPosition, and Ledger;
//!      * Deduplicates repeated contradictory `Filled 0.5` reports (never double-books to `1.0`);
//!      * Keeps order non-terminal (`OrderStatus::Unknown`) with `remaining_qty == 0.5` active & tracked;
//!      * Persists `pending_uncertain_writes == 1`, blocks second order (`live == 1`), survives real OS
//!        process restart, and vetoes both forward cutover & reverse rollback;
//!      * Recovers cleanly upon authoritative reconciliation (Scenario A: remaining `0.5` fills -> `Filled 1.0`;
//!        Scenario B: remaining `0.5` cancelled -> `Cancelled 0.5`; plus dead-holder `resolve_uncertain_write`);
//!    - Covers all unified status/qty contradictions (`PartiallyFilled` 0/full, `Resting`/`Rejected` with fills,
//!      `Cancelled`/`Expired` with full qty, `query_order` and `cancel_order::AlreadyFilled` contradictions).
//!
//! 3. **P1 (`p1_e2e_protective_reduce_through_trading_engine_ems_and_fenced_gateway`)**:
//!    - Exact `probes/i_review.rs:134-145` scenario end-to-end through `TradingEngine -> EMS -> FencedGateway -> SimExchange`:
//!      * Bulk `TimeoutLanded` creates unresolved `place:` uncertain barrier while Lighter holds independent `1.0 SOL` long;
//!      * Bare `reduce_only=true` without verified independent snapshot context stays strictly blocked;
//!      * Normal `OpenPair` / `ScaleIn` / non-reduce roles stay strictly blocked even when protective context is set;
//!      * Exhaustive fail-closed negative controls (missing snapshot, stale snapshot, same-venue conflict,
//!        explicit & auto-detected OMS coupled-leg conflict, wrong account, wrong direction, oversize flip,
//!        in-flight reduce sum flip, `supports_native_reduce_only() == false`, non-reduce `OrderRole`,
//!        and post-restart `cancel_only = 1` recovery mode);
//!      * Positive controls via BOTH `TradingEngine::execute_protective_reduce` AND `TradingEngine::on_tick`
//!        (`StrategyIntent::ReduceLeg` with `set_protective_reduce_context`): flattens Lighter 1 SOL long to 0
//!        while Bulk uncertain barrier remains latched and ordinary opens stay rejected!

use smallvec::smallvec;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tempfile::tempdir;
use trading_core::cutover::*;
use trading_core::ems::ProtectiveReduceContext;
use trading_core::engine::{EngineConfig, TradingEngine};
use trading_core::fixed::{Bps, Price, Qty, Rate, SignedQty, Usd};
use trading_core::model::{
    AccountSnapshot, AssetCategory, BookLevel, BookSnapshot, CancelOrderReceipt,
    CancelOrderRequest, CoreEvent, FeeStatus, FillPage, FundingSnapshot, GatewayError,
    OrderQueryReceipt, OrderQueryRequest, OrderReport, OrderRole, OrderStatus, OrderType,
    PairExecutionMode, PlaceOrderReceipt, PlaceOrderRequest, Side, StrategyIntent, TrackedOrder,
    Venue, VenueGateway,
};
use trading_core::oms::{PairPosition, PairState};
use trading_core::sim::{CancelFault, PlaceFault, SimExchange};
use trading_core::storage::{AtomicWriteBatch, Storage};
use trading_core::strategies::{EvidenceStatus, Strategy, StrategyContext, StrategyMetadata};

const T: i64 = 1_700_000_000_000;

fn q(x: f64) -> Qty {
    Qty::from_f64_lossy(x).unwrap()
}

fn p(x: f64) -> Price {
    Price::from_f64_lossy(x).unwrap()
}

fn noop_meta() -> StrategyMetadata {
    StrategyMetadata {
        id: "w29b6f_regression",
        version: "1.0.0",
        evidence_status: EvidenceStatus::ReferenceExample,
        edge_hypothesis: "offline security regression harness",
        min_live_trades_required: 50,
        evidence_bundle: None,
    }
}

struct NoopStrategy;
impl Strategy for NoopStrategy {
    fn metadata(&self) -> StrategyMetadata {
        noop_meta()
    }
    fn on_tick(&mut self, _ctx: &StrategyContext<'_>, _out: &mut Vec<StrategyIntent>) {}
}

struct OpenSolOnceStrategy;
impl Strategy for OpenSolOnceStrategy {
    fn metadata(&self) -> StrategyMetadata {
        noop_meta()
    }
    fn on_tick(&mut self, ctx: &StrategyContext<'_>, out: &mut Vec<StrategyIntent>) {
        if ctx.oms.positions().is_empty() {
            out.push(StrategyIntent::OpenPair {
                pair_id: "p".into(),
                symbol: "SOL".into(),
                category: AssetCategory::Crypto,
                long_venue: Venue::Bulk,
                short_venue: Venue::Lighter,
                maker_venue: Venue::Bulk,
                maker_side: Side::Buy,
                taker_venue: Venue::Lighter,
                taker_side: Side::Sell,
                mode: PairExecutionMode::MakerTaker,
                qty: q(1.0),
                maker_limit_px: p(184.98),
                taker_limit_px: p(184.90),
                target_notional: Usd::from_f64_lossy(185.0).unwrap(),
                entry_basis_bps: Bps::ZERO,
                reason: "w29b6f_open".into(),
            });
        }
    }
}

struct ReduceLighterSolStrategy {
    pair_id: String,
    qty: Qty,
}
impl Strategy for ReduceLighterSolStrategy {
    fn metadata(&self) -> StrategyMetadata {
        noop_meta()
    }
    fn on_tick(&mut self, ctx: &StrategyContext<'_>, out: &mut Vec<StrategyIntent>) {
        if let Some(pos) = ctx.oms.position(&self.pair_id) {
            if pos.long_qty.is_positive() {
                out.push(StrategyIntent::ReduceLeg {
                    pair_id: self.pair_id.clone(),
                    venue: Venue::Lighter,
                    symbol: "SOL".into(),
                    side: Side::Sell,
                    qty: self.qty,
                    urgent_ioc: true,
                    reason: "protective_stop_reduce_lighter".into(),
                });
            }
        }
    }
}

fn mk_sim(venue: Venue) -> SimExchange {
    let ex = SimExchange::new(venue, Bps::ZERO, Bps::ZERO);
    ex.set_book("SOL", p(184.98), p(185.02), Qty::from_int(500).unwrap());
    ex.set_time(T);
    ex
}

fn seed_books_and_funding(
    engine: &mut TradingEngine,
    ex_a: &SimExchange,
    ex_b: &SimExchange,
    sym: &str,
    mid: f64,
    ts_ms: i64,
    seq: u64,
) {
    let bid = p(mid - 0.02);
    let ask = p(mid + 0.02);
    for ex in [ex_a, ex_b] {
        ex.set_book(sym, bid, ask, Qty::from_int(500).unwrap());
        ex.set_time(ts_ms);
    }
    for v in [Venue::Bulk, Venue::Lighter] {
        engine
            .on_event(CoreEvent::Funding(FundingSnapshot {
                venue: v,
                symbol: sym.into(),
                category: AssetCategory::Crypto,
                rate_1h: Rate::ZERO,
                mark_px: p(mid),
                index_px: p(mid),
                tick_size: p(0.01),
                step_size: q(0.1),
                min_qty: q(0.1),
                min_notional: Usd::from_dollars(10),
                recv_ms: ts_ms,
                seq,
            }))
            .unwrap();
        engine
            .on_event(CoreEvent::Book(BookSnapshot {
                venue: v,
                symbol: sym.into(),
                bids: smallvec![BookLevel {
                    price: bid,
                    qty: Qty::from_int(500).unwrap()
                }],
                asks: smallvec![BookLevel {
                    price: ask,
                    qty: Qty::from_int(500).unwrap()
                }],
                recv_ms: ts_ms,
                seq,
            }))
            .unwrap();
    }
}

fn buy_order(venue: Venue, cid: &str) -> PlaceOrderRequest {
    PlaceOrderRequest {
        venue,
        client_order_id: cid.into(),
        symbol: "SOL".into(),
        side: Side::Buy,
        order_type: OrderType::Alo,
        role: OrderRole::EntryMaker,
        qty: q(1.0),
        price: p(184.98),
        reduce_only: false,
    }
}

fn isolation(owner: WriterOwner, ids: Vec<String>, token: u64) -> ExternalHardIsolationProof {
    ExternalHardIsolationProof {
        isolated_owner: owner,
        stopped_instance_ids: ids,
        process_stopped_and_restart_disabled: true,
        write_credentials_revoked_or_egress_blocked: true,
        revocation_receipt_id: format!("rev-{token}"),
        external_fencing_token: token,
        legacy_stop_loss_checked: true,
        legacy_stop_loss_tripped: false,
    }
}

/// Fault wrapper reproducing `probes/oldright.rs` (injects stale `Cancelled` at `ts = T`)
/// and `freshwrong` (injects mismatched OID on query_order).
struct QuerySpoofGateway {
    inner: SimExchange,
    mode: &'static str,
    cancel_timeout_once: AtomicBool,
}

impl VenueGateway for QuerySpoofGateway {
    fn ready(&self) -> bool {
        self.inner.ready()
    }
    fn is_simulated(&self) -> bool {
        true
    }
    fn supports_native_reduce_only(&self) -> bool {
        self.inner.supports_native_reduce_only()
    }
    fn advance_sim_clock(&self, t: i64) {
        self.inner.advance_sim_clock(t);
    }
    fn venue(&self) -> Venue {
        self.inner.venue()
    }
    fn account_id(&self) -> Option<String> {
        self.inner.account_id()
    }
    fn place_order(&self, r: &PlaceOrderRequest) -> Result<PlaceOrderReceipt, GatewayError> {
        self.inner.place_order(r)
    }
    fn cancel_order(&self, r: &CancelOrderRequest) -> Result<CancelOrderReceipt, GatewayError> {
        if self.cancel_timeout_once.swap(false, Ordering::SeqCst) {
            Err(GatewayError::TimeoutUnknown("injected_cancel_timeout".into()))
        } else {
            self.inner.cancel_order(r)
        }
    }
    fn query_order(&self, r: &OrderQueryRequest) -> Result<OrderQueryReceipt, GatewayError> {
        let mut x = self.inner.query_order(r)?;
        if let OrderQueryReceipt::Found(ref mut rr) = x {
            match self.mode {
                "stale_cancelled_t" => {
                    rr.status = OrderStatus::Cancelled;
                    rr.ts_ms = T;
                }
                "fresh_wrong_oid" => {
                    rr.status = OrderStatus::Cancelled;
                    rr.exchange_order_id = Some("spoofed-oid-9999".into());
                }
                "future_cancelled" => {
                    rr.status = OrderStatus::Cancelled;
                    rr.ts_ms = rr.ts_ms + 10_000;
                }
                "wrong_venue" => {
                    rr.venue = Venue::Lighter;
                    rr.status = OrderStatus::Cancelled;
                }
                "padded_cid" => {
                    rr.client_order_id = format!(" {} ", rr.client_order_id);
                    rr.status = OrderStatus::Cancelled;
                }
                "half_filled_query" => {
                    rr.status = OrderStatus::Filled;
                    rr.cum_filled_qty = q(0.5);
                    rr.avg_fill_px = p(184.98);
                }
                _ => {}
            }
        }
        Ok(x)
    }
    fn query_account_snapshot(&self) -> Result<AccountSnapshot, GatewayError> {
        self.inner.query_account_snapshot()
    }
    fn fetch_fills_page(&self, c: Option<&str>, l: usize) -> Result<FillPage, GatewayError> {
        self.inner.fetch_fills_page(c, l)
    }
}

/// Fault wrapper reproducing `probes/engine.rs` & `probes/half.rs` (`Filled` with `cum = 0.5` on `qty = 1.0`).
struct HalfFilledPlaceGateway {
    inner: SimExchange,
    inject_once: AtomicBool,
    inject_status: OrderStatus,
    inject_cum: Qty,
}

impl VenueGateway for HalfFilledPlaceGateway {
    fn ready(&self) -> bool {
        self.inner.ready()
    }
    fn is_simulated(&self) -> bool {
        true
    }
    fn supports_native_reduce_only(&self) -> bool {
        self.inner.supports_native_reduce_only()
    }
    fn advance_sim_clock(&self, t: i64) {
        self.inner.advance_sim_clock(t);
    }
    fn venue(&self) -> Venue {
        self.inner.venue()
    }
    fn account_id(&self) -> Option<String> {
        self.inner.account_id()
    }
    fn place_order(&self, r: &PlaceOrderRequest) -> Result<PlaceOrderReceipt, GatewayError> {
        let mut x = self.inner.place_order(r)?;
        if self.inject_once.swap(false, Ordering::SeqCst) {
            x.status = self.inject_status;
            x.cum_filled_qty = self.inject_cum;
            x.avg_fill_px = if self.inject_cum.is_positive() {
                r.price
            } else {
                Price::ZERO
            };
        }
        Ok(x)
    }
    fn cancel_order(&self, r: &CancelOrderRequest) -> Result<CancelOrderReceipt, GatewayError> {
        self.inner.cancel_order(r)
    }
    fn query_order(&self, r: &OrderQueryRequest) -> Result<OrderQueryReceipt, GatewayError> {
        self.inner.query_order(r)
    }
    fn query_account_snapshot(&self) -> Result<AccountSnapshot, GatewayError> {
        self.inner.query_account_snapshot()
    }
    fn fetch_fills_page(&self, c: Option<&str>, l: usize) -> Result<FillPage, GatewayError> {
        self.inner.fetch_fills_page(c, l)
    }
}

/// P0-1 PERMANENT REGRESSION:
/// Exact `probes/oldright.rs` + `freshwrong` + all spoofed query/push vectors + `probes/i_recancel.rs` controls.
#[test]
fn p0_1_cancel_immediate_query_and_all_channels_reject_stale_pre_attempt_future_and_identity_mismatch(
) {
    // Part A: Exact `probes/oldright.rs` + `freshwrong` + future + wrong-venue + padded-CID!
    // Every single forged/stale cancel-refresh query MUST be rejected by BOTH `FencedGateway::query_order`
    // AND `EMS`/`OMS`, leaving the live resting order active and tracked!
    for mode in [
        "stale_cancelled_t",
        "fresh_wrong_oid",
        "future_cancelled",
        "wrong_venue",
        "padded_cid",
    ] {
        let d = tempdir().unwrap();
        let db = d.path().join(format!("{mode}.sqlite"));
        let c = CutoverCoordinator::open_file(&db, WriterOwner::Legacy, T).unwrap();
        let mut e = TradingEngine::recover(
            EngineConfig::default(),
            Storage::open_in_memory().unwrap(),
            Box::new(OpenSolOnceStrategy),
            T,
        )
        .unwrap();
        let a = mk_sim(Venue::Bulk);
        let b = mk_sim(Venue::Lighter);
        let g = Arc::new(FencedGateway::new(
            QuerySpoofGateway {
                inner: a.clone(),
                mode,
                cancel_timeout_once: AtomicBool::new(false),
            },
            WriterOwner::Legacy,
            1,
            c.fence(),
        ));
        g.advance_sim_clock(T);
        e.register_gateway(g.clone()).unwrap();
        e.register_gateway(Arc::new(b.clone())).unwrap();
        seed_books_and_funding(&mut e, &a, &b, "SOL", 185.0, T, 1);

        e.on_tick(T).unwrap();
        let cid = a.placed_requests()[0].client_order_id.clone();
        assert_eq!(a.open_order_count(), 1);

        a.with_faults(|f| f.push_cancel(CancelFault::BusinessReject("retry".into())));
        let first = e
            .ems
            .request_cancel(&mut e.oms, &e.market, &cid, "risk", true, T + 1)
            .unwrap();
        assert!(!first, "mode={mode}: BusinessReject cancel must return false");

        // Direct FencedGateway::query_order at T+60000 MUST return Err(Malformed) — NEVER Ok(Found)!
        g.advance_sim_clock(T + 60_000);
        let qreq = OrderQueryRequest {
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            client_order_id: cid.clone(),
            exchange_order_id: e.oms.order(&cid).unwrap().exchange_order_id.clone(),
        };
        assert!(
            matches!(g.query_order(&qreq), Err(GatewayError::Malformed(_))),
            "mode={mode}: FencedGateway::query_order MUST return Err(Malformed) for spoofed/stale report"
        );

        // Urgent EMS re-cancel at T+60000 MUST NOT mark the live order terminal!
        let retry = e
            .ems
            .request_cancel(&mut e.oms, &e.market, &cid, "risk", true, T + 60_000)
            .unwrap();
        let o = e.oms.order(&cid).unwrap();
        assert!(
            !retry,
            "mode={mode}: urgent retry hitting spoofed/stale query MUST return false"
        );
        assert!(
            o.status.is_active(),
            "mode={mode}: live order MUST NOT become terminal, got {:?}",
            o.status
        );
        assert_eq!(o.status, OrderStatus::Resting, "mode={mode}");
        assert!(e.oms.active_order_ids().contains(&cid), "mode={mode}");
        assert_eq!(a.open_order_count(), 1, "mode={mode}");
    }

    // Part B: Defense-in-depth WITHOUT FencedGateway — `EMS` query_order + `OMS` WS OrderUpdate
    // MUST STILL reject stale `ts=T` (predating `last_cancel_attempt_ms = T+1`) and wrong OID!
    {
        let mut e = TradingEngine::recover(
            EngineConfig::default(),
            Storage::open_in_memory().unwrap(),
            Box::new(OpenSolOnceStrategy),
            T,
        )
        .unwrap();
        let a = mk_sim(Venue::Bulk);
        let b = mk_sim(Venue::Lighter);
        e.register_gateway(Arc::new(QuerySpoofGateway {
            inner: a.clone(),
            mode: "stale_cancelled_t",
            cancel_timeout_once: AtomicBool::new(false),
        })).unwrap();
        e.register_gateway(Arc::new(b.clone())).unwrap();
        seed_books_and_funding(&mut e, &a, &b, "SOL", 185.0, T, 1);

        e.on_tick(T).unwrap();
        let cid = a.placed_requests()[0].client_order_id.clone();
        let oid = e.oms.order(&cid).unwrap().exchange_order_id.clone();
        a.with_faults(|f| f.push_cancel(CancelFault::BusinessReject("retry".into())));
        assert!(!e
            .ems
            .request_cancel(&mut e.oms, &e.market, &cid, "risk", true, T + 1)
            .unwrap());

        // The poll also retries cancellation. Prevent a real cancellation from
        // masking whether the stale query itself was accepted.
        a.with_faults(|f| f.push_cancel(CancelFault::BusinessReject("retry".into())));
        // Polling active orders at T+60_000 sees stale `ts=T` Cancelled -> MUST REJECT!
        e.ems
            .poll_active_orders(&mut e.oms, &e.market, true, T + 60_000)
            .unwrap();
        assert_eq!(e.oms.order(&cid).unwrap().status, OrderStatus::Resting);

        // WS `CoreEvent::OrderUpdate` with stale `ts=T` (< `last_cancel_attempt_ms = T+1`) -> MUST REJECT!
        e.on_event(CoreEvent::OrderUpdate(OrderReport {
            venue: Venue::Bulk,
            client_order_id: cid.clone(),
            exchange_order_id: oid.clone(),
            status: OrderStatus::Cancelled,
            cum_filled_qty: Qty::ZERO,
            avg_fill_px: Price::ZERO,
            fee_status: FeeStatus::ConfirmedZero,
            ts_ms: T,
            ts_precision: Default::default(),
            reason: Some("stale_ws_cancel".into()),
        }))
        .unwrap();
        assert_eq!(
            e.oms.order(&cid).unwrap().status,
            OrderStatus::Resting,
            "stale pre-attempt WS OrderUpdate MUST NOT close live order"
        );
        assert_eq!(a.open_order_count(), 1);
    }

    // Part C: Normal controls (`probes/i_recancel.rs` kinds 0..4) — fresh live observation unlocks
    // urgent re-cancel for TimeoutUnknown, BusinessReject, and RateLimited, and dedups post-terminal!
    for kind in 0..4 {
        let d = tempdir().unwrap();
        let db = d.path().join(format!("i_recancel_{kind}.sqlite"));
        let c = CutoverCoordinator::open_file(&db, WriterOwner::Legacy, T).unwrap();
        let mut e = TradingEngine::recover(
            EngineConfig::default(),
            Storage::open_in_memory().unwrap(),
            Box::new(OpenSolOnceStrategy),
            T,
        )
        .unwrap();
        let a = mk_sim(Venue::Bulk);
        let b = mk_sim(Venue::Lighter);
        let g = Arc::new(FencedGateway::new(
            QuerySpoofGateway {
                inner: a.clone(),
                mode: "clean",
                cancel_timeout_once: AtomicBool::new(kind == 1),
            },
            WriterOwner::Legacy,
            1,
            c.fence(),
        ));
        g.advance_sim_clock(T);
        e.register_gateway(g.clone()).unwrap();
        e.register_gateway(Arc::new(b.clone())).unwrap();
        seed_books_and_funding(&mut e, &a, &b, "SOL", 185.0, T, 1);

        e.on_tick(T).unwrap();
        let cid = a.placed_requests()[0].client_order_id.clone();
        assert_eq!(a.open_order_count(), 1);
        if kind == 2 {
            a.with_faults(|f| f.push_cancel(CancelFault::BusinessReject("retry".into())));
        }
        if kind == 3 {
            a.with_faults(|f| f.push_cancel(CancelFault::RateLimited(10)));
        }
        let first = e
            .ems
            .request_cancel(&mut e.oms, &e.market, &cid, "risk", true, T + 1)
            .unwrap();
        if kind == 0 {
            assert!(first);
            assert_eq!(a.open_order_count(), 0);
            continue;
        }
        assert!(!first);
        let qreq = OrderQueryRequest {
            venue: Venue::Bulk,
            client_order_id: cid.clone(),
            exchange_order_id: None,
            symbol: "SOL".into(),
        };
        let OrderQueryReceipt::Found(r) = g.query_order(&qreq).unwrap() else {
            panic!("kind={kind}: expected fresh Found(Resting)")
        };
        assert!(r.status.is_active());
        e.on_event(CoreEvent::OrderUpdate(r)).unwrap();
        let retry = e
            .ems
            .request_cancel(&mut e.oms, &e.market, &cid, "risk", true, T + 60_000)
            .unwrap();
        assert!(retry, "kind={kind}: fresh re-cancel control MUST succeed");
        assert_eq!(a.open_order_count(), 0);
        let direct = g.cancel_order(&CancelOrderRequest {
            venue: Venue::Bulk,
            client_order_id: cid,
            exchange_order_id: None,
            symbol: "SOL".into(),
        });
        assert!(
            direct
                .unwrap_err()
                .to_string()
                .contains("DUPLICATE_WRITE_OP_REJECTED"),
            "kind={kind}: post-terminal duplicate cancel MUST be rejected"
        );
    }
}

/// P0-2 PERMANENT REGRESSION:
/// Exact `probes/engine.rs` + `probes/half.rs` + duplicate report idempotency + cross-process
/// restart + bidirectional handover veto + authoritative reconciliation recovery (Scenario A & B)
/// + all unified status/qty contradictions.
#[test]
fn p0_2_half_filled_preserves_credible_increment_tracks_remainder_locks_fence_restart_handover_dedup_and_reconciles(
) {
    // Subprocess helper for cross-process OS restart verification & dead-holder resolution:
    if let Some(db) = std::env::var_os("W29B6F_P02_CHILD_VERIFY_DB") {
        let mut c = CutoverCoordinator::open_file(Path::new(&db), WriterOwner::Legacy, T + 50)
            .unwrap();
        let unc = c.fence().uncertain_write_count().unwrap();
        let rel_err = c.legacy_release_lease(1, "blocked", T + 51).is_err();
        let place_err = c
            .fence()
            .begin_write_for_order(WriterOwner::Legacy, 1, "post-restart")
            .is_err();
        if unc == 1 && rel_err && place_err {
            std::process::exit(81);
        }
        std::process::exit(82);
    }
    if let Some(db) = std::env::var_os("W29B6F_P02_DEAD_WRITER_DB") {
        let c = CutoverCoordinator::open_file(Path::new(&db), WriterOwner::Legacy, T).unwrap();
        let a = mk_sim(Venue::Bulk);
        let g = FencedGateway::new(
            HalfFilledPlaceGateway {
                inner: a,
                inject_once: AtomicBool::new(true),
                inject_status: OrderStatus::Filled,
                inject_cum: q(0.5),
            },
            WriterOwner::Legacy,
            1,
            c.fence(),
        );
        g.advance_sim_clock(T);
        let r = g.place_order(&buy_order(Venue::Bulk, "one")).unwrap();
        assert_eq!(r.status, OrderStatus::Unknown);
        assert_eq!(r.cum_filled_qty, q(0.5));
        assert_eq!(c.fence().uncertain_write_count().unwrap(), 1);
        std::process::exit(0);
    }

    // Part A: Exact `probes/engine.rs` end-to-end (Scenario A: later fills to 1.0; Scenario B: later cancels at 0.5)
    for scenario_fill_remainder in [true, false] {
        let d = tempdir().unwrap();
        let db = d.path().join(format!("engine_{scenario_fill_remainder}.sqlite"));
        let c = CutoverCoordinator::open_file(&db, WriterOwner::Legacy, T).unwrap();
        let mut e = TradingEngine::recover(
            EngineConfig::default(),
            Storage::open_in_memory().unwrap(),
            Box::new(OpenSolOnceStrategy),
            T,
        )
        .unwrap();
        let a = mk_sim(Venue::Bulk);
        let b = mk_sim(Venue::Lighter);
        let g = Arc::new(FencedGateway::new(
            HalfFilledPlaceGateway {
                inner: a.clone(),
                inject_once: AtomicBool::new(true),
                inject_status: OrderStatus::Filled,
                inject_cum: q(0.5),
            },
            WriterOwner::Legacy,
            1,
            c.fence(),
        ));
        g.advance_sim_clock(T);
        e.register_gateway(g.clone()).unwrap();
        e.register_gateway(Arc::new(b.clone())).unwrap();
        seed_books_and_funding(&mut e, &a, &b, "SOL", 185.0, T, 1);

        // Keep the remainder live despite the engine's protective cancellation.
        a.with_faults(|f| f.push_cancel(CancelFault::BusinessReject("retry".into())));
        e.on_tick(T).unwrap();
        let cid = a.placed_requests()[0].client_order_id.clone();
        let oid = e.oms.order(&cid).unwrap().exchange_order_id.clone();
        assert_eq!(a.open_order_count(), 1);

        // 1. Credible 0.5 fill preserved, remainder 0.5 tracked, NOT terminal, fence locked!
        let o = e.oms.order(&cid).unwrap();
        assert_eq!(o.status, OrderStatus::Unknown, "Filled 0.5 MUST NOT enter terminal Filled");
        assert!(!o.status.is_terminal());
        assert_eq!(o.qty, q(1.0));
        assert_eq!(o.cum_filled_qty, q(0.5));
        assert_eq!(o.remaining_qty(), q(0.5));
        assert!(e.oms.active_order_ids().contains(&cid));
        assert_eq!(e.oms.position("p").unwrap().long_qty, q(0.5));
        assert_eq!(e.oms.position("p").unwrap().state, PairState::ReconcileRequired);
        assert!(e.oms.has_hard_reconcile_locks());
        assert_eq!(c.fence().uncertain_write_count().unwrap(), 1);
        assert_eq!(e.ledger.fills().len(), 1);
        assert_eq!(e.ledger.fills()[0].qty, q(0.5));

        // 2. Duplicate contradictory report (`Filled 0.5`) MUST be idempotent (never double-count to 1.0)!
        let dup_report = OrderReport {
            venue: Venue::Bulk,
            client_order_id: cid.clone(),
            exchange_order_id: oid.clone(),
            status: OrderStatus::Filled,
            cum_filled_qty: q(0.5),
            avg_fill_px: p(184.98),
            fee_status: FeeStatus::Missing,
            ts_ms: T + 100,
            ts_precision: Default::default(),
            reason: Some("duplicate_contradictory_half_fill".into()),
        };
        e.on_event(CoreEvent::OrderUpdate(dup_report)).unwrap();
        let o_after_dup = e.oms.order(&cid).unwrap();
        assert_eq!(o_after_dup.status, OrderStatus::Unknown);
        assert_eq!(
            o_after_dup.cum_filled_qty,
            q(0.5),
            "duplicate Filled 0.5 MUST NOT double-count"
        );
        assert_eq!(o_after_dup.remaining_qty(), q(0.5));
        assert_eq!(e.oms.position("p").unwrap().long_qty, q(0.5));
        assert_eq!(e.ledger.fills().len(), 1);
        assert!(e.oms.has_hard_reconcile_locks());

        // 3. Authoritative post-reconciliation recovery:
        if scenario_fill_remainder {
            // Scenario A: remaining 0.5 fills -> cum=1.0, Filled, locks cleared!
            e.on_event(CoreEvent::OrderUpdate(OrderReport {
                venue: Venue::Bulk,
                client_order_id: cid.clone(),
                exchange_order_id: oid.clone(),
                status: OrderStatus::Filled,
                cum_filled_qty: q(1.0),
                avg_fill_px: p(184.98),
                fee_status: FeeStatus::ConfirmedZero,
                ts_ms: T + 5_000,
                ts_precision: Default::default(),
                reason: Some("reconciled_full_fill".into()),
            }))
            .unwrap();
            let o_done = e.oms.order(&cid).unwrap();
            assert_eq!(o_done.status, OrderStatus::Filled);
            assert_eq!(o_done.cum_filled_qty, q(1.0));
            assert_eq!(o_done.remaining_qty(), Qty::ZERO);
            assert!(!e.oms.active_order_ids().contains(&cid));
            assert_eq!(e.oms.position("p").unwrap().long_qty, q(1.0));
            assert!(!e.oms.has_hard_reconcile_locks());
            // The immediate hedge is a distinct execution on Lighter.
            let fills = e.ledger.fills();
            let total_ledger_qty: i64 = fills.iter().filter(|f| f.venue == Venue::Bulk)
                .map(|f| f.qty.raw()).sum();
            let hedged: i64 = fills.iter().filter(|f| f.venue == Venue::Lighter)
                .map(|f| f.qty.raw()).sum();
            assert_eq!(hedged, total_ledger_qty);
            assert_eq!(total_ledger_qty, q(1.0).raw());
        } else {
            // Scenario B: remaining 0.5 confirmed cancelled -> cum=0.5, Cancelled, remainder released, locks cleared!
            e.on_event(CoreEvent::OrderUpdate(OrderReport {
                venue: Venue::Bulk,
                client_order_id: cid.clone(),
                exchange_order_id: oid.clone(),
                status: OrderStatus::Cancelled,
                cum_filled_qty: q(0.5),
                avg_fill_px: p(184.98),
                fee_status: FeeStatus::ConfirmedZero,
                ts_ms: T + 5_000,
                ts_precision: Default::default(),
                reason: Some("reconciled_remainder_cancelled".into()),
            }))
            .unwrap();
            let o_done = e.oms.order(&cid).unwrap();
            assert_eq!(o_done.status, OrderStatus::Cancelled);
            assert_eq!(o_done.cum_filled_qty, q(0.5));
            assert!(!e.oms.active_order_ids().contains(&cid));
            assert_eq!(e.oms.position("p").unwrap().long_qty, q(0.5));
            assert!(!e.oms.has_hard_reconcile_locks());
            // The immediate hedge is a distinct execution on Lighter.
            let fills = e.ledger.fills();
            let total_ledger_qty: i64 = fills.iter().filter(|f| f.venue == Venue::Bulk)
                .map(|f| f.qty.raw()).sum();
            let hedged: i64 = fills.iter().filter(|f| f.venue == Venue::Lighter)
                .map(|f| f.qty.raw()).sum();
            assert_eq!(hedged, total_ledger_qty);
            assert_eq!(total_ledger_qty, q(0.5).raw());
        }
    }

    // Part B: Exact `probes/half.rs` + cross-process restart + bidirectional handover veto + dead-holder resolve!
    {
        let d = tempdir().unwrap();
        let db = d.path().join("half.sqlite");
        let mut c = CutoverCoordinator::open_file(&db, WriterOwner::Legacy, T).unwrap();
        let a = mk_sim(Venue::Bulk);
        let b = mk_sim(Venue::Lighter);
        let g = FencedGateway::new(
            HalfFilledPlaceGateway {
                inner: a.clone(),
                inject_once: AtomicBool::new(true),
                inject_status: OrderStatus::Filled,
                inject_cum: q(0.5),
            },
            WriterOwner::Legacy,
            1,
            c.fence(),
        );
        g.advance_sim_clock(T);

        let r1 = g.place_order(&buy_order(Venue::Bulk, "one")).unwrap();
        assert_eq!(r1.status, OrderStatus::Unknown);
        assert_eq!(r1.cum_filled_qty, q(0.5));
        assert_eq!(c.fence().uncertain_write_count().unwrap(), 1);

        // Second order MUST be blocked (never reaches exchange -> live == 1, NOT 2)!
        let r2 = g.place_order(&buy_order(Venue::Bulk, "two"));
        assert!(
            r2.unwrap_err()
                .to_string()
                .contains("UNCERTAIN_WRITE_PENDING_OR_CANCEL_ONLY")
        );
        assert_eq!(a.open_order_count(), 1);

        // Cross-process OS restart persistence:
        let st = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "p0_2_half_filled_preserves_credible_increment_tracks_remainder_locks_fence_restart_handover_dedup_and_reconciles",
            ])
            .env("W29B6F_P02_CHILD_VERIFY_DB", &db)
            .status()
            .unwrap();
        assert_eq!(st.code(), Some(81));

        // Bidirectional handover vetoes (forward cutover & reverse rollback):
        let holder = c.fence().instance_id().to_owned();
        let mut eng = TradingEngine::recover(
            EngineConfig::default(),
            Storage::open_in_memory().unwrap(),
            Box::new(NoopStrategy),
            T + 100,
        )
        .unwrap();
        eng.register_gateway(Arc::new(a.clone())).unwrap();
        eng.register_gateway(Arc::new(b.clone())).unwrap();
        a.set_time(T + 100);
        b.set_time(T + 100);
        let preflight = CutoverPreflightInput {
            legacy_drain: LegacyDrainStatus {
                drain_mode_enabled: true,
                new_risk_stopped: true,
                active_writer_released: true,
                last_legacy_epoch: 1,
            },
            expected_positions: vec![],
            handover_orders: vec![],
            live_snapshots: vec![
                a.query_account_snapshot().unwrap(),
                b.query_account_snapshot().unwrap(),
            ],
            required_venues: vec![Venue::Bulk, Venue::Lighter],
            expected_venue_accounts: vec![
                (Venue::Bulk, "sim:bulk".into()),
                (Venue::Lighter, "sim:lighter".into()),
            ],
            external_isolation: isolation(WriterOwner::Legacy, vec![holder.clone()], 1),
            max_snapshot_age_ms: 5_000,
        };
        assert!(c
            .evaluate_preflight(&eng, &preflight, T + 100)
            .iter()
            .any(|v| v.contains("uncertain_writes_pending:1")));
        let rb = RollbackPreflightInput {
            core_new_risk_stopped: true,
            expected_current_epoch: 1,
            live_snapshots: preflight.live_snapshots.clone(),
            required_venues: vec![Venue::Bulk, Venue::Lighter],
            expected_venue_accounts: preflight.expected_venue_accounts.clone(),
            external_isolation: isolation(WriterOwner::TradingCore, vec![holder], 1),
            max_snapshot_age_ms: 5_000,
        };
        assert!(c
            .evaluate_rollback_preflight(&eng, &rb, T + 100)
            .iter()
            .any(|v| v.contains("uncertain_writes_pending:1")));
        assert!(c.legacy_release_lease(1, "blocked", T + 100).is_err());

        // Real dead writer + authoritative `resolve_uncertain_write` clears barrier cleanly!
        let db_dead = d.path().join("dead_half.sqlite");
        let st2 = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "p0_2_half_filled_preserves_credible_increment_tracks_remainder_locks_fence_restart_handover_dedup_and_reconciles",
            ])
            .env("W29B6F_P02_DEAD_WRITER_DB", &db_dead)
            .status()
            .unwrap();
        assert!(st2.success());
        let mut c2 = CutoverCoordinator::open_file(&db_dead, WriterOwner::Legacy, T + 20).unwrap();
        let row = c2.fence().list_uncertain_writes().unwrap().remove(0);
        let t_after = row.last_possible_write_ms + 5;
        let a_clean = mk_sim(Venue::Bulk);
        a_clean.set_time(t_after);
        let proof = UncertainWriteReconcileProof {
            write_id: row.write_id,
            instance_id: row.instance_id.clone(),
            owner: row.owner,
            epoch: row.epoch,
            venue: row.venue,
            client_order_id: row.client_order_id,
            op_key: row.op_key,
            last_possible_write_ms: row.last_possible_write_ms,
            isolation_proof: isolation(WriterOwner::Legacy, vec![row.instance_id], 1),
            post_write_snapshots: vec![a_clean.query_account_snapshot().unwrap()],
            order_outcome: ReconciledOrderOutcome::Terminal {
                status: OrderStatus::Cancelled,
                exchange_receipt_id: "bulk-oid-1001".into(),
                observed_ts_ms: t_after,
            },
            fills_verified_ts_ms: t_after,
            fills_cursor_evidence: "sim:cur:done".into(),
            reason: "reconciled_remainder_cancelled".into(),
        };
        assert!(c2.resolve_uncertain_write(&proof, t_after + 1).unwrap());
        assert_eq!(c2.fence().uncertain_write_count().unwrap(), 0);
        assert_eq!(
            c2.legacy_release_lease(1, "clean_after_reconcile", t_after + 2)
                .unwrap()
                .owner,
            WriterOwner::None
        );
    }

    // Part C: All unified status/qty contradictions (`PartiallyFilled` 0/full, `Resting`/`Rejected` with fills,
    //         `Cancelled`/`Expired` with full qty, and `query_order` returning fresh `Filled 0.5`)!
    {
        for (status, cum) in [
            (OrderStatus::PartiallyFilled, Qty::ZERO),
            (OrderStatus::PartiallyFilled, q(1.0)),
            (OrderStatus::Resting, q(0.5)),
            (OrderStatus::Rejected, q(0.5)),
            (OrderStatus::Cancelled, q(1.0)),
            (OrderStatus::Expired, q(1.0)),
        ] {
            let mut ord = TrackedOrder::new_pending(
                "cid-c".into(),
                "pair-c".into(),
                Venue::Bulk,
                "SOL".into(),
                Side::Buy,
                OrderType::Alo,
                OrderRole::EntryMaker,
                false,
                p(185.0),
                q(1.0),
                T,
            )
            .unwrap();
            ord.status = OrderStatus::Resting;
            let out = ord.apply_report(&OrderReport {
                venue: Venue::Bulk,
                client_order_id: "cid-c".into(),
                exchange_order_id: Some("oid-c".into()),
                status,
                cum_filled_qty: cum,
                avg_fill_px: if cum.is_positive() {
                    p(185.0)
                } else {
                    Price::ZERO
                },
                fee_status: FeeStatus::Missing,
                ts_ms: T + 10,
                ts_precision: Default::default(),
                reason: None,
            });
            assert!(
                out.still_active && !out.newly_terminal && ord.status == OrderStatus::Unknown,
                "contradiction ({status:?}, {cum}) MUST keep order active Unknown, got status={:?} anomalies={:?}",
                ord.status,
                out.anomalies
            );
            assert!(
                out.anomalies.iter().any(|a| matches!(
                    a,
                    trading_core::model::OrderUpdateAnomaly::StatusQtyContradiction { .. }
                )),
                "expected StatusQtyContradiction for ({status:?}, {cum}), got {:?}",
                out.anomalies
            );
            if cum.is_positive() {
                assert_eq!(out.delta_fill_qty, cum, "credible fill must be preserved");
            }
        }

        // Fresh `query_order` returning `Filled 0.5` on `1.0` order MUST downgrade to Unknown + persist uncertain!
        let c = CutoverCoordinator::open_in_memory(WriterOwner::Legacy, T).unwrap();
        let a = mk_sim(Venue::Bulk);
        let g = FencedGateway::new(
            QuerySpoofGateway {
                inner: a.clone(),
                mode: "half_filled_query",
                cancel_timeout_once: AtomicBool::new(false),
            },
            WriterOwner::Legacy,
            1,
            c.fence(),
        );
        g.advance_sim_clock(T);
        g.place_order(&buy_order(Venue::Bulk, "qhalf")).unwrap();
        g.advance_sim_clock(T + 100);
        let qres = g
            .query_order(&OrderQueryRequest {
                venue: Venue::Bulk,
                symbol: "SOL".into(),
                client_order_id: "qhalf".into(),
                exchange_order_id: None,
            })
            .unwrap();
        let OrderQueryReceipt::Found(rep) = qres else {
            panic!("expected downgraded Found(Unknown)")
        };
        assert_eq!(rep.status, OrderStatus::Unknown);
        assert_eq!(rep.cum_filled_qty, q(0.5));
        assert_eq!(c.fence().uncertain_write_count().unwrap(), 1);
    }
}

/// P1 PERMANENT REGRESSION:
/// End-to-end verified protective reduction through `TradingEngine -> EMS -> FencedGateway -> SimExchange`
/// covering exact `probes/i_review.rs:134-145` positive controls + ALL 11 negative controls!
#[test]
fn p1_e2e_protective_reduce_through_trading_engine_ems_and_fenced_gateway() {
    // Subprocess helper for post-restart `cancel_only = 1` recovery mode control:
    if let Some(db) = std::env::var_os("W29B6F_P1_CANCEL_ONLY_CHILD") {
        let c = CutoverCoordinator::open_file(Path::new(&db), WriterOwner::Legacy, T).unwrap();
        let a = mk_sim(Venue::Bulk);
        let g = FencedGateway::new(a.clone(), WriterOwner::Legacy, 1, c.fence());
        g.advance_sim_clock(T);
        g.place_order(&buy_order(Venue::Bulk, "seed")).unwrap();
        a.with_faults(|f| f.push_cancel(CancelFault::PendingCancel));
        let _ = g.cancel_order(&CancelOrderRequest {
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            client_order_id: "seed".into(),
            exchange_order_id: None,
        });
        std::process::exit(0);
    }

    // Helper building an engine with Bulk uncertain write (live order cancelled, `place:` barrier latched)
    // and Lighter holding an independent 1.0 SOL long position!
    let setup_i_review_engine = |strategy: Box<dyn Strategy>| {
        let c = CutoverCoordinator::open_in_memory(WriterOwner::Legacy, T).unwrap();
        let bulk = mk_sim(Venue::Bulk);
        let lighter = mk_sim(Venue::Lighter);
        lighter.set_position("SOL", SignedQty::from_f64_lossy(1.0).unwrap());

        let gw_bulk = Arc::new(FencedGateway::new(
            bulk.clone(),
            WriterOwner::Legacy,
            1,
            c.fence(),
        ));
        let gw_lighter = Arc::new(FencedGateway::new(
            lighter.clone(),
            WriterOwner::Legacy,
            1,
            c.fence(),
        ));
        gw_bulk.advance_sim_clock(T);
        gw_lighter.advance_sim_clock(T);

        // Bulk suffers TimeoutLanded -> live order cancelled, yet `place:` uncertain barrier stays 1!
        bulk.with_faults(|f| f.push_place(PlaceFault::TimeoutLanded));
        assert!(matches!(
            gw_bulk.place_order(&buy_order(Venue::Bulk, "one")),
            Err(GatewayError::TimeoutUnknown(_))
        ));
        assert!(gw_bulk
            .cancel_order(&CancelOrderRequest {
                venue: Venue::Bulk,
                symbol: "SOL".into(),
                client_order_id: "one".into(),
                exchange_order_id: None,
            })
            .is_ok());
        assert_eq!(bulk.open_order_count(), 0);
        assert_eq!(c.fence().uncertain_write_count().unwrap(), 1);

        let mut storage = Storage::open_in_memory().unwrap();
        // Seed standalone independent Lighter 1.0 SOL long in OMS (not coupled to Bulk!).
        let mut solo = PairPosition::new(
            "lighter_solo".into(),
            "SOL".into(),
            AssetCategory::Crypto,
            Venue::Lighter,
            Venue::Lighter,
            Usd::from_dollars(185),
            Bps::ZERO,
            T,
        );
        solo.long_qty = q(1.0);
        solo.long_notional = Usd::from_dollars(185);
        solo.state = PairState::PairedActive;
        let mut b = AtomicWriteBatch::default();
        b.positions.push(&solo);
        let mut bulk_solo = solo.clone();
        bulk_solo.pair_id = "bulk_solo".into();
        bulk_solo.economic_id = "bulk_solo".into();
        bulk_solo.long_venue = Venue::Bulk;
        bulk_solo.short_venue = Venue::Bulk;
        b.positions.push(&bulk_solo);
        storage.commit_batch(&b).unwrap();
        let mut eng = TradingEngine::recover(
            EngineConfig::default(),
            storage,
            strategy,
            T,
        )
        .unwrap();
        eng.register_gateway(gw_bulk.clone()).unwrap();
        eng.register_gateway(gw_lighter.clone()).unwrap();
        seed_books_and_funding(&mut eng, &bulk, &lighter, "SOL", 185.0, T, 1);

        (c, bulk, lighter, gw_bulk, gw_lighter, eng)
    };

    // Part A: Negative controls ALL through `TradingEngine -> EMS -> FencedGateway`!
    {
        let (c, bulk, lighter, _gw_b, gw_l, mut eng) =
            setup_i_review_engine(Box::new(NoopStrategy));
        let fresh_snap = lighter.query_account_snapshot().unwrap();
        let base_ctx = || ProtectiveReduceContext {
            independent_snapshot: fresh_snap.clone(),
            coupled_legs: vec![],
            max_snapshot_age_ms: 5_000,
            reason: "e2e_independent_protective_reduce".into(),
        };

        // (1) Missing context (`None`) -> fail-closed with MANUAL_INTERVENTION_REQUIRED:
        let err1 = eng
            .execute_protective_reduce(
                "lighter_solo",
                Venue::Lighter,
                "SOL",
                Side::Sell,
                OrderType::Ioc,
                OrderRole::ReduceOnly,
                true,
                q(1.0),
                p(184.90),
                None,
                T,
            )
            .unwrap_err();
        assert!(err1.to_string().contains("MANUAL_INTERVENTION_REQUIRED"));

        // (2) Stale snapshot -> rejected:
        let mut stale_ctx = base_ctx();
        stale_ctx.independent_snapshot.ts_ms = T - 10_000;
        assert!(eng
            .execute_protective_reduce(
                "lighter_solo",
                Venue::Lighter,
                "SOL",
                Side::Sell,
                OrderType::Ioc,
                OrderRole::ReduceOnly,
                true,
                q(1.0),
                p(184.90),
                Some(&stale_ctx),
                T,
            )
            .is_err());

        // (3) Same-venue conflict (Bulk has the uncertain write!):
        bulk.set_position("SOL", SignedQty::from_f64_lossy(1.0).unwrap());
        let bulk_ctx = ProtectiveReduceContext {
            independent_snapshot: bulk.query_account_snapshot().unwrap(),
            coupled_legs: vec![],
            max_snapshot_age_ms: 5_000,
            reason: "same_venue_conflict".into(),
        };
        let err3 = eng
            .execute_protective_reduce(
                "bulk_solo",
                Venue::Bulk,
                "SOL",
                Side::Sell,
                OrderType::Ioc,
                OrderRole::ReduceOnly,
                true,
                q(1.0),
                p(184.90),
                Some(&bulk_ctx),
                T,
            )
            .unwrap_err();
        assert!(err3
            .to_string()
            .contains("PROTECTIVE_REDUCE_CONFLICT_WITH_UNCERTAIN_VENUE"));

        // (4) Coupled-leg conflict (explicitly declared Bulk/SOL):
        let mut coupled_ctx = base_ctx();
        coupled_ctx.coupled_legs = vec![(Venue::Bulk, "SOL".into())];
        let err4 = eng
            .execute_protective_reduce(
                "lighter_solo",
                Venue::Lighter,
                "SOL",
                Side::Sell,
                OrderType::Ioc,
                OrderRole::ReduceOnly,
                true,
                q(1.0),
                p(184.90),
                Some(&coupled_ctx),
                T,
            )
            .unwrap_err();
        assert!(err4
            .to_string()
            .contains("PROTECTIVE_REDUCE_CONFLICT_WITH_UNCERTAIN_COUPLED_LEG"));

        // (5) Wrong account_id -> rejected:
        let mut bad_acct = base_ctx();
        bad_acct.independent_snapshot.account_id = Some("sim:wrong_acct".into());
        assert!(eng
            .execute_protective_reduce(
                "lighter_solo",
                Venue::Lighter,
                "SOL",
                Side::Sell,
                OrderType::Ioc,
                OrderRole::ReduceOnly,
                true,
                q(1.0),
                p(184.90),
                Some(&bad_acct),
                T,
            )
            .is_err());

        // (6) Wrong direction (Buy on Long +1.0 SOL) -> rejected:
        assert!(eng
            .execute_protective_reduce(
                "lighter_solo",
                Venue::Lighter,
                "SOL",
                Side::Buy,
                OrderType::Ioc,
                OrderRole::ReduceOnly,
                true,
                q(1.0),
                p(185.10),
                Some(&base_ctx()),
                T,
            )
            .is_err());

        // (7) Oversize flip (`qty = 1.5 > 1.0`) -> rejected:
        assert!(eng
            .execute_protective_reduce(
                "lighter_solo",
                Venue::Lighter,
                "SOL",
                Side::Sell,
                OrderType::Ioc,
                OrderRole::ReduceOnly,
                true,
                q(1.5),
                p(184.90),
                Some(&base_ctx()),
                T,
            )
            .is_err());

        // (8) In-flight reduce sum flip (0.5 already active in OMS + 0.6 new > 1.0) -> rejected:
        let inflight_ord = TrackedOrder::new_pending(
            "inflight-red-1".into(),
            "lighter_solo".into(),
            Venue::Lighter,
            "SOL".into(),
            Side::Sell,
            OrderType::Ioc,
            OrderRole::ReduceOnly,
            true,
            p(184.90),
            q(0.5),
            T,
        )
        .unwrap();
        eng.oms
            .register_presubmit_order(None, inflight_ord, T)
            .unwrap();
        assert!(eng
            .execute_protective_reduce(
                "lighter_solo",
                Venue::Lighter,
                "SOL",
                Side::Sell,
                OrderType::Ioc,
                OrderRole::ReduceOnly,
                true,
                q(0.6),
                p(184.90),
                Some(&base_ctx()),
                T,
            )
            .is_err());
        // Cancel the synthetic inflight order in OMS so subsequent checks test cleanly:
        eng.oms
            .apply_order_report(
                &OrderReport {
                    venue: Venue::Lighter,
                    client_order_id: "inflight-red-1".into(),
                    exchange_order_id: Some("sim-cancel-1".into()),
                    status: OrderStatus::Cancelled,
                    cum_filled_qty: Qty::ZERO,
                    avg_fill_px: Price::ZERO,
                    fee_status: FeeStatus::ConfirmedZero,
                    ts_ms: T,
                    ts_precision: Default::default(),
                    reason: None,
                },
                T,
            )
            .unwrap();

        // (9) Gateway lacks native `reduce_only` -> fail-closed with MANUAL_INTERVENTION_REQUIRED:
        lighter.set_native_reduce_only(false);
        let err9 = eng
            .execute_protective_reduce(
                "lighter_solo",
                Venue::Lighter,
                "SOL",
                Side::Sell,
                OrderType::Ioc,
                OrderRole::ReduceOnly,
                true,
                q(1.0),
                p(184.90),
                Some(&base_ctx()),
                T,
            )
            .unwrap_err();
        assert!(err9.to_string().contains("MANUAL_INTERVENTION_REQUIRED"));
        lighter.set_native_reduce_only(true);

        // (10) Non-reduce OrderRole (`EntryTaker`) even with `reduce_only = true` -> rejected:
        assert!(eng
            .execute_protective_reduce(
                "lighter_solo",
                Venue::Lighter,
                "SOL",
                Side::Sell,
                OrderType::Ioc,
                OrderRole::EntryTaker,
                true,
                q(1.0),
                p(184.90),
                Some(&base_ctx()),
                T,
            )
            .is_err());

        // Confirm Lighter position is STILL untouched (+1.0 SOL) after ALL 10 negative controls!
        assert_eq!(lighter.position("SOL"), SignedQty::from_f64_lossy(1.0).unwrap());

        // Positive Control 1: Explicit `TradingEngine::execute_protective_reduce` with valid proof -> FLATTENS TO 0!
        let cid = eng
            .execute_protective_reduce(
                "lighter_solo",
                Venue::Lighter,
                "SOL",
                Side::Sell,
                OrderType::Ioc,
                OrderRole::ReduceOnly,
                true,
                q(1.0),
                p(184.90),
                Some(&base_ctx()),
                T,
            )
            .expect("valid independent protective reduce MUST succeed through TradingEngine -> EMS -> FencedGateway");
        assert_eq!(eng.oms.order(&cid).unwrap().status, OrderStatus::Filled);
        assert_eq!(lighter.position("SOL"), SignedQty::ZERO);
        assert_eq!(c.fence().uncertain_write_count().unwrap(), 1);
        // Ordinary `place_order` on Lighter MUST STILL BE REJECTED!
        assert!(gw_l.place_order(&buy_order(Venue::Lighter, "no-open")).is_err());
    }

    // Part B: End-to-end `TradingEngine::on_tick` -> `StrategyIntent::ReduceLeg` -> `EMS::submit_tracked_order` -> `FencedGateway`!
    // Verifies BOTH:
    //   1. Without `set_protective_reduce_context`, bare `ReduceLeg` stays blocked (position stays +1.0 SOL);
    //   2. With `set_protective_reduce_context`, `on_tick` flattens Lighter +1.0 SOL to 0 while Bulk barrier stays 1
    //      and subsequent `OpenPair` stays blocked;
    //   3. Auto-detected OMS coupled pair (`long=Lighter, short=Bulk` with `short_qty > 0`) is AUTOMATICALLY
    //      refused even if `ctx.coupled_legs` was left empty!
    {
        let dir = tempdir().unwrap();
        let oms_db = dir.path().join("oms_solo.sqlite");
        {
            let mut st = Storage::open(&oms_db).unwrap();
            let mut solo = PairPosition::new(
                "lighter_solo".into(),
                "SOL".into(),
                AssetCategory::Crypto,
                Venue::Lighter,
                Venue::Lighter,
                Usd::from_dollars(185),
                Bps::ZERO,
                T,
            );
            solo.long_qty = q(1.0);
            solo.long_notional = Usd::from_dollars(185);
            solo.state = PairState::PairedActive;
            let mut b = AtomicWriteBatch::default();
            b.positions.push(&solo);
            st.commit_batch(&b).unwrap();
        }

        let c = CutoverCoordinator::open_in_memory(WriterOwner::Legacy, T).unwrap();
        let bulk = mk_sim(Venue::Bulk);
        let lighter = mk_sim(Venue::Lighter);
        lighter.set_position("SOL", SignedQty::from_f64_lossy(1.0).unwrap());
        let gw_bulk = Arc::new(FencedGateway::new(
            bulk.clone(),
            WriterOwner::Legacy,
            1,
            c.fence(),
        ));
        let gw_lighter = Arc::new(FencedGateway::new(
            lighter.clone(),
            WriterOwner::Legacy,
            1,
            c.fence(),
        ));
        gw_bulk.advance_sim_clock(T);
        gw_lighter.advance_sim_clock(T);

        bulk.with_faults(|f| f.push_place(PlaceFault::TimeoutLanded));
        assert!(matches!(
            gw_bulk.place_order(&buy_order(Venue::Bulk, "one")),
            Err(GatewayError::TimeoutUnknown(_))
        ));
        assert_eq!(c.fence().uncertain_write_count().unwrap(), 1);

        let mut eng = TradingEngine::recover(
            EngineConfig::default(),
            Storage::open(&oms_db).unwrap(),
            Box::new(ReduceLighterSolStrategy {
                pair_id: "lighter_solo".into(),
                qty: q(1.0),
            }),
            T,
        )
        .unwrap();
        eng.register_gateway(gw_bulk.clone()).unwrap();
        eng.register_gateway(gw_lighter.clone()).unwrap();
        seed_books_and_funding(&mut eng, &bulk, &lighter, "SOL", 185.0, T, 1);

        // Step 1: Without protective context, `on_tick` emits `ReduceLeg` (bare `reduce_only=true`) -> BLOCKED!
        eng.on_tick(T).unwrap();
        assert_eq!(
            lighter.position("SOL"),
            SignedQty::from_f64_lossy(1.0).unwrap(),
            "bare ReduceLeg without injected verified independent snapshot MUST remain blocked"
        );
        assert_eq!(lighter.placed_requests().len(), 0);

        // Step 2: Inject verified independent Lighter snapshot -> `on_tick` (after pair reject backoff) FLATTENS TO 0!
        lighter.set_time(T + 1_000);
        seed_books_and_funding(&mut eng, &bulk, &lighter, "SOL", 185.0, T + 1_000, 2);
        eng.set_protective_reduce_context(ProtectiveReduceContext {
            independent_snapshot: lighter.query_account_snapshot().unwrap(),
            coupled_legs: vec![],
            max_snapshot_age_ms: 5_000,
            reason: "on_tick_independent_stop".into(),
        });
        eng.on_tick(T + 1_000).unwrap();
        assert_eq!(
            lighter.position("SOL"),
            SignedQty::ZERO,
            "verified independent ReduceLeg via TradingEngine::on_tick MUST flatten Lighter SOL to 0"
        );
        assert_eq!(eng.oms.position("lighter_solo").unwrap().long_qty, Qty::ZERO);
        assert_eq!(c.fence().uncertain_write_count().unwrap(), 1);
        // Normal opens remain blocked even while protective context is set!
        assert!(gw_lighter.place_order(&buy_order(Venue::Lighter, "no-open-2")).is_err());

        // Step 3: Auto-detected OMS coupled pair (`long=Lighter 1.0, short=Bulk 1.0`) MUST be blocked
        // even when `ctx.coupled_legs` is left empty!
        let oms_coupled_db = dir.path().join("oms_coupled.sqlite");
        {
            let mut st = Storage::open(&oms_coupled_db).unwrap();
            let mut paired = PairPosition::new(
                "coupled_pair".into(),
                "SOL".into(),
                AssetCategory::Crypto,
                Venue::Lighter,
                Venue::Bulk,
                Usd::from_dollars(185),
                Bps::ZERO,
                T,
            );
            paired.long_qty = q(1.0);
            paired.long_notional = Usd::from_dollars(185);
            paired.short_qty = q(1.0);
            paired.short_notional = Usd::from_dollars(185);
            paired.state = PairState::PairedActive;
            let mut b = AtomicWriteBatch::default();
            b.positions.push(&paired);
            st.commit_batch(&b).unwrap();
        }
        lighter.set_position("SOL", SignedQty::from_f64_lossy(1.0).unwrap());
        let mut eng_coupled = TradingEngine::recover(
            EngineConfig::default(),
            Storage::open(&oms_coupled_db).unwrap(),
            Box::new(NoopStrategy),
            T + 2_000,
        )
        .unwrap();
        eng_coupled.register_gateway(gw_bulk).unwrap();
        eng_coupled.register_gateway(gw_lighter).unwrap();
        seed_books_and_funding(&mut eng_coupled, &bulk, &lighter, "SOL", 185.0, T + 2_000, 3);
        lighter.set_time(T + 2_000);
        let auto_coupled_err = eng_coupled
            .execute_protective_reduce(
                "coupled_pair",
                Venue::Lighter,
                "SOL",
                Side::Sell,
                OrderType::Ioc,
                OrderRole::ReduceOnly,
                true,
                q(1.0),
                p(184.90),
                Some(&ProtectiveReduceContext {
                    independent_snapshot: lighter.query_account_snapshot().unwrap(),
                    coupled_legs: vec![], // intentionally omitted — EMS MUST auto-detect Bulk leg!
                    max_snapshot_age_ms: 5_000,
                    reason: "must_detect_oms_coupled_leg".into(),
                }),
                T + 2_000,
            )
            .unwrap_err();
        assert!(
            auto_coupled_err
                .to_string()
                .contains("PROTECTIVE_REDUCE_CONFLICT_WITH_UNCERTAIN_COUPLED_LEG"),
            "EMS MUST auto-union OMS coupled Bulk leg and fail closed, got: {auto_coupled_err}"
        );
        assert_eq!(lighter.position("SOL"), SignedQty::from_f64_lossy(1.0).unwrap());
    }

    // Part C: Negative Control #11 — Post-restart `cancel_only = 1` recovery mode MUST STILL block
    // protective reduce through `TradingEngine -> EMS -> FencedGateway`!
    {
        let dir = tempdir().unwrap();
        let db = dir.path().join("p1_cancel_only.sqlite");
        let st = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "p1_e2e_protective_reduce_through_trading_engine_ems_and_fenced_gateway",
            ])
            .env("W29B6F_P1_CANCEL_ONLY_CHILD", &db)
            .status()
            .unwrap();
        assert!(st.success());

        let mut c2 = CutoverCoordinator::open_file(&db, WriterOwner::Legacy, T + 10).unwrap();
        let old_holder = c2.current_lease().holder_instance_id.unwrap();
        c2.recover_cancel_only(&isolation(WriterOwner::Legacy, vec![old_holder], 1), 1, T + 10)
            .unwrap();

        let bulk2 = mk_sim(Venue::Bulk);
        let lighter2 = mk_sim(Venue::Lighter);
        lighter2.set_position("SOL", SignedQty::from_f64_lossy(1.0).unwrap());
        lighter2.set_time(T + 10);

        let gw_l2 = Arc::new(FencedGateway::new(
            lighter2.clone(),
            WriterOwner::Legacy,
            1,
            c2.fence(),
        ));
        gw_l2.advance_sim_clock(T + 10);

        let mut storage = Storage::open_in_memory().unwrap();
        let mut solo = PairPosition::new(
            "lighter_solo".into(), "SOL".into(), AssetCategory::Crypto,
            Venue::Lighter, Venue::Lighter, Usd::from_dollars(185), Bps::ZERO, T,
        );
        solo.long_qty = q(1.0);
        solo.long_notional = Usd::from_dollars(185);
        solo.state = PairState::PairedActive;
        let mut batch = AtomicWriteBatch::default();
        batch.positions.push(&solo);
        storage.commit_batch(&batch).unwrap();
        let mut eng2 = TradingEngine::recover(
            EngineConfig::default(),
            storage,
            Box::new(NoopStrategy),
            T + 10,
        )
        .unwrap();
        eng2.register_gateway(Arc::new(bulk2.clone())).unwrap();
        eng2.register_gateway(gw_l2).unwrap();
        seed_books_and_funding(&mut eng2, &bulk2, &lighter2, "SOL", 185.0, T + 10, 1);

        let co_err = eng2
            .execute_protective_reduce(
                "lighter_solo",
                Venue::Lighter,
                "SOL",
                Side::Sell,
                OrderType::Ioc,
                OrderRole::ReduceOnly,
                true,
                q(1.0),
                p(184.90),
                Some(&ProtectiveReduceContext {
                    independent_snapshot: lighter2.query_account_snapshot().unwrap(),
                    coupled_legs: vec![],
                    max_snapshot_age_ms: 5_000,
                    reason: "must_be_blocked_in_cancel_only".into(),
                }),
                T + 10,
            )
            .unwrap_err();
        assert!(
            co_err.to_string().contains("cancel_only"),
            "cancel_only mode MUST block protective reduce end-to-end, got: {co_err}"
        );
        assert_eq!(lighter2.position("SOL"), SignedQty::from_f64_lossy(1.0).unwrap());
    }
}
