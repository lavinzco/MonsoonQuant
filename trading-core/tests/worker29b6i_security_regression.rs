//! Permanent Security Regression Suite for ALL `worker29b6i/review.md` Findings:
//! - P0-1 (`i_review.rs::restart_with_pending_cancel_or_landed_place` / `second_connection`):
//!   Non-canonical, duplicate, or contradictory CID/OID in post-write snapshots or reconciliation
//!   proofs MUST fail-closed, reject resolution, and preserve `pending_uncertain_writes` barrier;
//! - P0-2 (`i_review.rs::foreign_ack`):
//!   Foreign or contradictory `place_order` receipts MUST NOT confirm success or alter order
//!   identity; MUST persist as `pending_uncertain_writes`, block same-holder new risk, survive
//!   cross-process restart, and block forward cutover & reverse rollback;
//! - P1-1 (`i_review.rs::protective`):
//!   Bare `reduce_only=true` on `place_order` remains blocked under uncertain write; ONLY explicit
//!   `place_protective_reduce_order` with fresh independent position proof, matching account,
//!   strict reducing direction & bounded qty (`qty + inflight_reduce_qty <= net_pos`), zero conflict
//!   with uncertain/inflight venues or coupled legs, active non-`cancel_only` exclusive lease, and
//!   native exchange `reduce_only` guarantee is permitted;
//! - P1-2 (`i_review.rs::second_connection`):
//!   `resolve_uncertain_write` MUST verify OS process death of the uncertain-write holder and
//!   atomically revoke the old instance, advance `holder_generation` & `external_fence_token`, and
//!   latch `cancel_only = 1`, preventing any live/replayed old instance from ever regaining writes;
//! - Item 5 (`i_review.rs::old_observation` & `i_recancel.rs`):
//!   `begin_cancel` enforces send-time freshness of `live_confirmed_ts_ms` (rejecting stale cached
//!   observations at `T+120000` with `CANCEL_RETRY_LIVE_EVIDENCE_STALE`), while EMS urgent cancel
//!   performs a synchronous `query_order` refresh before immediately re-cancelling (or settling a
//!   terminal fill without blind re-cancel).

use smallvec::smallvec;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tempfile::tempdir;
use trading_core::cutover::{
    CutoverCoordinator, CutoverPreflightInput, ExternalHardIsolationProof,
    FencedGateway, LegacyDrainStatus, ProtectiveReduceProof, ReconciledOrderOutcome,
    RollbackPreflightInput, UncertainWriteReconcileProof, WriterOwner,
};
use trading_core::engine::{EngineConfig, TradingEngine};
use trading_core::fixed::{Bps, Price, Qty, Rate, SignedQty, Usd};
use trading_core::model::{
    AccountSnapshot, AssetCategory, BookLevel, BookSnapshot, CancelOrderReceipt,
    CancelOrderRequest, CoreEvent, FeeStatus, FillPage, FundingSnapshot, GatewayError,
    OrderQueryReceipt, OrderQueryRequest, OrderRole, OrderStatus, OrderType, PairExecutionMode,
    PlaceOrderReceipt, PlaceOrderRequest, Side, StrategyIntent, Venue, VenueGateway,
};
use trading_core::oms::{PairPosition, PairState};
use trading_core::sim::{CancelFault, PlaceFault, SimExchange};
use trading_core::storage::{AtomicWriteBatch, Storage, VenueWatermark};
use trading_core::strategies::{EvidenceStatus, Strategy, StrategyContext, StrategyMetadata};

const T: i64 = 1_700_000_000_000;

fn p(x: f64) -> Price {
    Price::from_f64_lossy(x).unwrap()
}

fn q(x: f64) -> Qty {
    Qty::from_f64_lossy(x).unwrap()
}

fn exchange(venue: Venue) -> SimExchange {
    let ex = SimExchange::new(venue, Bps::ZERO, Bps::ZERO);
    ex.set_book("SOL", p(100.0), p(102.0), q(50.0));
    ex.set_time(T);
    ex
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
        price: p(100.0),
        reduce_only: false,
    }
}

fn cancel_req(cid: &str) -> CancelOrderRequest {
    CancelOrderRequest {
        venue: Venue::Bulk,
        client_order_id: cid.into(),
        symbol: "SOL".into(),
        exchange_order_id: None,
    }
}

fn query_req(cid: &str) -> OrderQueryRequest {
    OrderQueryRequest {
        venue: Venue::Bulk,
        client_order_id: cid.into(),
        symbol: "SOL".into(),
        exchange_order_id: None,
    }
}

fn isolation(owner: WriterOwner, ids: Vec<String>, token: u64) -> ExternalHardIsolationProof {
    ExternalHardIsolationProof {
        isolated_owner: owner,
        stopped_instance_ids: ids,
        process_stopped_and_restart_disabled: true,
        write_credentials_revoked_or_egress_blocked: true,
        revocation_receipt_id: format!("offline-rev-{token}"),
        external_fencing_token: token,
        legacy_stop_loss_checked: owner == WriterOwner::Legacy,
        legacy_stop_loss_tripped: false,
    }
}

fn fenced(ex: &SimExchange, c: &CutoverCoordinator) -> FencedGateway<SimExchange> {
    let g = FencedGateway::new(ex.clone(), WriterOwner::Legacy, 1, c.fence());
    g.advance_sim_clock(T);
    g
}

struct NoopStrategy;
impl Strategy for NoopStrategy {
    fn metadata(&self) -> StrategyMetadata {
        StrategyMetadata {
            id: "w29b6i_noop",
            version: "1.0.0",
            evidence_status: EvidenceStatus::ObservationOnly,
            edge_hypothesis: "worker29b6i regression",
            min_live_trades_required: 50,
            evidence_bundle: None,
        }
    }
    fn on_tick(&mut self, _ctx: &StrategyContext<'_>, _out: &mut Vec<StrategyIntent>) {}
}

struct OpenOnceStrategy;
impl Strategy for OpenOnceStrategy {
    fn metadata(&self) -> StrategyMetadata {
        NoopStrategy.metadata()
    }
    fn on_tick(&mut self, c: &StrategyContext<'_>, out: &mut Vec<StrategyIntent>) {
        if c.oms.positions().is_empty() {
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
                maker_limit_px: p(100.0),
                taker_limit_px: p(99.5),
                target_notional: Usd::from_dollars(100),
                entry_basis_bps: Bps::ZERO,
                reason: "w29b6i_open".into(),
            });
        }
    }
}

fn seed_engine_books(engine: &mut TradingEngine, ex_a: &SimExchange, ex_b: &SimExchange, ts: i64) {
    for ex in [ex_a, ex_b] {
        ex.set_time(ts);
        ex.set_book("SOL", p(100.0), p(102.0), q(50.0));
    }
    for v in [Venue::Bulk, Venue::Lighter] {
        engine
            .on_event(CoreEvent::Funding(FundingSnapshot {
                venue: v,
                symbol: "SOL".into(),
                category: AssetCategory::Crypto,
                rate_1h: Rate::ZERO,
                mark_px: p(101.0),
                index_px: p(101.0),
                tick_size: p(0.01),
                step_size: q(0.1),
                min_qty: q(0.1),
                min_notional: Usd::from_dollars(10),
                recv_ms: ts,
                seq: 1,
            }))
            .unwrap();
        engine
            .on_event(CoreEvent::Book(BookSnapshot {
                venue: v,
                symbol: "SOL".into(),
                bids: smallvec![BookLevel {
                    price: p(100.0),
                    qty: q(50.0)
                }],
                asks: smallvec![BookLevel {
                    price: p(102.0),
                    qty: q(50.0)
                }],
                recv_ms: ts,
                seq: 1,
            }))
            .unwrap();
    }
}

/// Gateway wrapper that returns a foreign/contradictory receipt on the first `place_order`
/// (exact `i_review.rs::foreign_ack` attack: `client_order_id = "elsewhere"`, `Cancelled`).
struct ForeignAckGateway {
    inner: SimExchange,
    inject_once: AtomicBool,
    mode: &'static str,
}

impl VenueGateway for ForeignAckGateway {
    fn ready(&self) -> bool {
        true
    }
    fn is_simulated(&self) -> bool {
        true
    }
    fn supports_native_reduce_only(&self) -> bool {
        self.inner.supports_native_reduce_only()
    }
    fn advance_sim_clock(&self, ts_ms: i64) {
        self.inner.advance_sim_clock(ts_ms)
    }
    fn venue(&self) -> Venue {
        self.inner.venue()
    }
    fn account_id(&self) -> Option<String> {
        self.inner.account_id()
    }
    fn place_order(&self, req: &PlaceOrderRequest) -> Result<PlaceOrderReceipt, GatewayError> {
        let mut rcpt = self.inner.place_order(req)?;
        if self.inject_once.swap(false, Ordering::SeqCst) {
            match self.mode {
                "foreign_cid" => {
                    rcpt.client_order_id = "elsewhere".into();
                    rcpt.status = OrderStatus::Cancelled;
                }
                "padded_oid" => {
                    rcpt.exchange_order_id = Some(" oid-dirty ".into());
                }
                "receiptless_filled" => {
                    rcpt.exchange_order_id = None;
                    rcpt.status = OrderStatus::Filled;
                    rcpt.cum_filled_qty = req.qty;
                }
                "zero_qty_filled" => {
                    rcpt.status = OrderStatus::Filled;
                    rcpt.cum_filled_qty = Qty::ZERO;
                }
                "overfill" => {
                    rcpt.status = OrderStatus::Filled;
                    rcpt.cum_filled_qty = req.qty.saturating_add(q(1.0));
                }
                _ => {}
            }
        }
        Ok(rcpt)
    }
    fn cancel_order(&self, req: &CancelOrderRequest) -> Result<CancelOrderReceipt, GatewayError> {
        self.inner.cancel_order(req)
    }
    fn query_order(&self, req: &OrderQueryRequest) -> Result<OrderQueryReceipt, GatewayError> {
        self.inner.query_order(req)
    }
    fn query_account_snapshot(&self) -> Result<AccountSnapshot, GatewayError> {
        self.inner.query_account_snapshot()
    }
    fn fetch_fills_page(
        &self,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<FillPage, GatewayError> {
        self.inner.fetch_fills_page(cursor, limit)
    }
}

struct OnceCancelTimeout(SimExchange, AtomicBool);
impl VenueGateway for OnceCancelTimeout {
    fn ready(&self) -> bool {
        true
    }
    fn is_simulated(&self) -> bool {
        true
    }
    fn supports_native_reduce_only(&self) -> bool {
        self.0.supports_native_reduce_only()
    }
    fn advance_sim_clock(&self, t: i64) {
        self.0.advance_sim_clock(t)
    }
    fn venue(&self) -> Venue {
        self.0.venue()
    }
    fn account_id(&self) -> Option<String> {
        self.0.account_id()
    }
    fn place_order(&self, r: &PlaceOrderRequest) -> Result<PlaceOrderReceipt, GatewayError> {
        self.0.place_order(r)
    }
    fn cancel_order(&self, r: &CancelOrderRequest) -> Result<CancelOrderReceipt, GatewayError> {
        if self.1.swap(false, Ordering::SeqCst) {
            Err(GatewayError::TimeoutUnknown("test".into()))
        } else {
            self.0.cancel_order(r)
        }
    }
    fn query_order(&self, r: &OrderQueryRequest) -> Result<OrderQueryReceipt, GatewayError> {
        self.0.query_order(r)
    }
    fn query_account_snapshot(&self) -> Result<AccountSnapshot, GatewayError> {
        self.0.query_account_snapshot()
    }
    fn fetch_fills_page(&self, c: Option<&str>, l: usize) -> Result<FillPage, GatewayError> {
        self.0.fetch_fills_page(c, l)
    }
}

/// P0-1 PERMANENT REGRESSION:
/// Exact dead-process `i_review.rs` counterexample (padded `" one "` CID + `VerifiedNotFoundDualSource`)
/// plus duplicate OID/CID, control-char/non-canonical IDs, and bidirectional OID/CID conflicts
/// MUST ALL fail-closed and preserve `pending_uncertain_writes`; only canonical consistent evidence
/// clears the barrier.
#[test]
fn p0_1_non_canonical_duplicate_and_contradictory_cid_oid_rejected_preserving_barrier() {
    if let Some(db) = std::env::var_os("W29B6I_P01_CHILD_DB") {
        let a = exchange(Venue::Bulk);
        let c = CutoverCoordinator::open_file(Path::new(&db), WriterOwner::Legacy, T).unwrap();
        let g = fenced(&a, &c);
        a.with_faults(|f| f.push_place(PlaceFault::TimeoutLanded));
        assert!(matches!(
            g.place_order(&buy_order(Venue::Bulk, "one")),
            Err(GatewayError::TimeoutUnknown(_))
        ));
        std::process::exit(0);
    }

    let dir = tempdir().unwrap();
    let db = dir.path().join("p01.sqlite");
    let st = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "p0_1_non_canonical_duplicate_and_contradictory_cid_oid_rejected_preserving_barrier",
        ])
        .env("W29B6I_P01_CHILD_DB", &db)
        .status()
        .unwrap();
    assert!(st.success());

    let mut c = CutoverCoordinator::open_file(&db, WriterOwner::Legacy, T + 10).unwrap();
    let row = c.fence().list_uncertain_writes().unwrap().remove(0);
    let t = row.last_possible_write_ms + 5;
    let a = exchange(Venue::Bulk);
    a.place_order(&buy_order(Venue::Bulk, "one")).unwrap();
    a.set_time(t);
    let clean_snap = a.query_account_snapshot().unwrap();
    let live_oid = clean_snap.open_orders[0].exchange_order_id.clone();

    let base_proof = || UncertainWriteReconcileProof {
        write_id: row.write_id.clone(),
        instance_id: row.instance_id.clone(),
        owner: row.owner,
        epoch: row.epoch,
        venue: row.venue,
        client_order_id: row.client_order_id.clone(),
        op_key: row.op_key.clone(),
        last_possible_write_ms: row.last_possible_write_ms,
        isolation_proof: isolation(WriterOwner::Legacy, vec![row.instance_id.clone()], 1),
        post_write_snapshots: vec![clean_snap.clone()],
        order_outcome: ReconciledOrderOutcome::VerifiedNotFoundDualSource {
            snapshot_ts_ms: t,
            query_evidence: "not_found".into(),
        },
        fills_verified_ts_ms: t,
        fills_cursor_evidence: "sim:empty".into(),
        reason: "p01_check".into(),
    };

    // 1. Exact `i_review.rs` counterexample: padded CID `" one "` with VerifiedNotFoundDualSource!
    let mut padded_cid = base_proof();
    padded_cid.post_write_snapshots[0].open_orders[0].client_order_id = Some(" one ".into());
    assert!(
        c.resolve_uncertain_write(&padded_cid, t + 1).is_err(),
        "padded CID ' one ' MUST be rejected"
    );
    assert_eq!(c.fence().uncertain_write_count().unwrap(), 1);
    assert!(c.legacy_release_lease(1, "dirty", t + 2).is_err());

    // 2. Control character in open_order CID (`"one\n"`):
    let mut ctrl_cid = base_proof();
    ctrl_cid.post_write_snapshots[0].open_orders[0].client_order_id = Some("one\n".into());
    assert!(c.resolve_uncertain_write(&ctrl_cid, t + 1).is_err());

    // 3. Non-canonical OID (`" oid "`) and `cid:` pseudo-OID:
    let mut padded_oid = base_proof();
    padded_oid.post_write_snapshots[0].open_orders[0].exchange_order_id = format!(" {live_oid} ");
    padded_oid.post_write_snapshots[0].open_orders[0].client_order_id = Some("other".into());
    assert!(c.resolve_uncertain_write(&padded_oid, t + 1).is_err());

    let mut cid_oid = base_proof();
    cid_oid.post_write_snapshots[0].open_orders[0].exchange_order_id = "cid:other".into();
    cid_oid.post_write_snapshots[0].open_orders[0].client_order_id = Some("other".into());
    assert!(c.resolve_uncertain_write(&cid_oid, t + 1).is_err());

    // 4. Duplicate OID across two open orders:
    let mut dup_oid = base_proof();
    dup_oid.post_write_snapshots[0].open_orders[0].client_order_id = Some("other1".into());
    let mut second_row = dup_oid.post_write_snapshots[0].open_orders[0].clone();
    second_row.client_order_id = Some("other2".into());
    dup_oid.post_write_snapshots[0].open_orders.push(second_row);
    assert!(c.resolve_uncertain_write(&dup_oid, t + 1).is_err());

    // 5. Duplicate CID across two open orders:
    let mut dup_cid = base_proof();
    dup_cid.post_write_snapshots[0].open_orders[0].client_order_id = Some("other1".into());
    let mut second_row = dup_cid.post_write_snapshots[0].open_orders[0].clone();
    second_row.exchange_order_id = "oid-distinct-2".into();
    dup_cid.post_write_snapshots[0].open_orders.push(second_row);
    assert!(c.resolve_uncertain_write(&dup_cid, t + 1).is_err());

    // 6. Bidirectional OID conflict: Terminal claims `live_oid` is terminal while `live_oid` is
    //    STILL OPEN under a different CID in the post-write snapshot!
    let mut bidir_oid = base_proof();
    bidir_oid.post_write_snapshots[0].open_orders[0].client_order_id = Some("other".into());
    bidir_oid.order_outcome = ReconciledOrderOutcome::Terminal {
        status: OrderStatus::Cancelled,
        exchange_receipt_id: live_oid.clone(),
        observed_ts_ms: t,
    };
    assert!(
        c.resolve_uncertain_write(&bidir_oid, t + 1).is_err(),
        "Terminal receipt OID still present in open_orders MUST be rejected bidirectionally"
    );

    // 7. ConfirmedLive with contradicting CID/OID mapping MUST be rejected:
    let mut live_mismatch = base_proof();
    live_mismatch.order_outcome = ReconciledOrderOutcome::ConfirmedLive {
        exchange_order_id: "wrong-oid".into(),
        observed_ts_ms: t,
    };
    assert!(c.resolve_uncertain_write(&live_mismatch, t + 1).is_err());

    // Barrier MUST remain intact across all 7 rejected attempts!
    assert_eq!(c.fence().uncertain_write_count().unwrap(), 1);
    assert!(c.legacy_release_lease(1, "still_blocked", t + 2).is_err());

    // 8. Positive control: honest canonical ConfirmedLive succeeds and allows clean lease release!
    let mut valid_live = base_proof();
    valid_live.order_outcome = ReconciledOrderOutcome::ConfirmedLive {
        exchange_order_id: live_oid,
        observed_ts_ms: t,
    };
    assert!(c.resolve_uncertain_write(&valid_live, t + 1).unwrap());
    assert_eq!(c.fence().uncertain_write_count().unwrap(), 0);
    let released = c.legacy_release_lease(1, "clean_release", t + 2).unwrap();
    assert_eq!(released.owner, WriterOwner::None);
    assert_eq!(released.epoch, 2);
}

/// P0-2 PERMANENT REGRESSION:
/// Exact `i_review.rs::foreign_ack` (`elsewhere/Cancelled`) plus malformed/contradictory receipts:
/// - MUST return `Err(GatewayError::Malformed)` and NEVER accept as confirmed;
/// - MUST persist in `pending_uncertain_writes`, blocking same-holder `"two"` order;
/// - MUST survive cross-process restart and block BOTH forward cutover & reverse rollback;
/// - EMS `dispatch_order` MUST NEVER overwrite original order's CID with foreign CID!
#[test]
fn p0_2_foreign_or_contradictory_place_receipt_persists_uncertain_blocks_risk_restart_and_handover()
{
    if let Some(db) = std::env::var_os("W29B6I_P02_VERIFY_DB") {
        let mut c = CutoverCoordinator::open_file(Path::new(&db), WriterOwner::Legacy, T + 50)
            .unwrap();
        let unc = c.fence().uncertain_write_count().unwrap();
        let rel_err = c.legacy_release_lease(1, "blocked", T + 51).is_err();
        let place_err = c
            .fence()
            .begin_write_for_order(WriterOwner::Legacy, 1, "post-restart")
            .is_err();
        if unc == 1 && rel_err && place_err {
            std::process::exit(71);
        }
        std::process::exit(72);
    }

    // Part A: Exact `i_review.rs::foreign_ack` + all contradictory receipt variants on FencedGateway!
    for mode in [
        "foreign_cid",
        "padded_oid",
        "receiptless_filled",
        "zero_qty_filled",
        "overfill",
    ] {
        let dir = tempdir().unwrap();
        let db = dir.path().join(format!("{mode}.sqlite"));
        let mut c = CutoverCoordinator::open_file(&db, WriterOwner::Legacy, T).unwrap();
        let a = exchange(Venue::Bulk);
        let b = exchange(Venue::Lighter);
        let g = FencedGateway::new(
            ForeignAckGateway {
                inner: a.clone(),
                inject_once: AtomicBool::new(true),
                mode,
            },
            WriterOwner::Legacy,
            1,
            c.fence(),
        );
        g.advance_sim_clock(T);

        let r1 = g.place_order(&buy_order(Venue::Bulk, "one"));
        assert!(
            matches!(r1, Err(GatewayError::Malformed(_))),
            "mode={mode}: contradictory receipt MUST return Err(Malformed), got {r1:?}"
        );
        assert_eq!(
            c.fence().uncertain_write_count().unwrap(),
            1,
            "mode={mode}: MUST persist pending_uncertain_writes"
        );
        let r2 = g.place_order(&buy_order(Venue::Bulk, "two"));
        assert!(
            r2.is_err(),
            "mode={mode}: second order MUST be blocked after contradictory receipt"
        );
        assert_eq!(
            a.open_order_count(),
            1,
            "mode={mode}: second order MUST NOT reach exchange"
        );

        // Verify cross-process persistence & lease release block + forward cutover block!
        if mode == "foreign_cid" {
            let holder = c.fence().instance_id().to_owned();
            let st = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "p0_2_foreign_or_contradictory_place_receipt_persists_uncertain_blocks_risk_restart_and_handover",
                ])
                .env("W29B6I_P02_VERIFY_DB", &db)
                .status()
                .unwrap();
            assert_eq!(
                st.code(),
                Some(71),
                "foreign_ack uncertain barrier MUST survive independent OS process restart"
            );

            // Forward cutover preflight MUST veto with `uncertain_writes_pending:1`:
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
            let vetoes = c.evaluate_preflight(&eng, &preflight, T + 100);
            assert!(
                vetoes.iter().any(|v| v.contains("uncertain_writes_pending:1")),
                "forward cutover MUST veto uncertain foreign_ack: {vetoes:?}"
            );

            // Symmetric reverse rollback preflight MUST ALSO veto `uncertain_writes_pending:1`:
            let rb = RollbackPreflightInput {
                core_new_risk_stopped: true,
                expected_current_epoch: 1,
                live_snapshots: preflight.live_snapshots.clone(),
                required_venues: vec![Venue::Bulk, Venue::Lighter],
                expected_venue_accounts: preflight.expected_venue_accounts.clone(),
                external_isolation: isolation(WriterOwner::TradingCore, vec![holder], 1),
                max_snapshot_age_ms: 5_000,
            };
            let rb_vetoes = c.evaluate_rollback_preflight(&eng, &rb, T + 100);
            assert!(
                rb_vetoes
                    .iter()
                    .any(|v| v.contains("uncertain_writes_pending:1")),
                "reverse rollback MUST ALSO veto uncertain foreign_ack: {rb_vetoes:?}"
            );
            assert!(c.legacy_release_lease(1, "blocked", T + 100).is_err());
        }
    }

    // Part B: Direct EMS `dispatch_order` defense-in-depth (even without FencedGateway):
    // Foreign receipt MUST NEVER adopt foreign CID `"elsewhere"` and MUST mark original order Unknown!
    let mut eng = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_in_memory().unwrap(),
        Box::new(OpenOnceStrategy),
        T,
    )
    .unwrap();
    let a = exchange(Venue::Bulk);
    let b = exchange(Venue::Lighter);
    eng.register_gateway(Arc::new(ForeignAckGateway {
        inner: a.clone(),
        inject_once: AtomicBool::new(true),
        mode: "foreign_cid",
    })).unwrap();
    eng.register_gateway(Arc::new(b.clone())).unwrap();
    seed_engine_books(&mut eng, &a, &b, T);
    eng.on_tick(T).unwrap();

    assert!(
        !eng.oms.orders().contains_key("elsewhere"),
        "EMS/OMS MUST NEVER adopt foreign receipt CID 'elsewhere'"
    );
    let orig_cid = a.placed_requests()[0].client_order_id.clone();
    let tracked = eng.oms.orders().get(&orig_cid).unwrap();
    assert_eq!(
        tracked.status,
        OrderStatus::Unknown,
        "original order MUST be marked Unknown on foreign receipt, got {:?}",
        tracked.status
    );
}

/// P1-1 PERMANENT REGRESSION:
/// Exact `i_review.rs::protective` scenario + exhaustive negative controls:
/// - Bare `place_order(reduce_only=true)` stays blocked when Bulk has an uncertain write;
/// - Verified `place_protective_reduce_order` with fresh independent Lighter position proof +
///   matching account + reducing direction & bounded size + zero conflict + native reduce_only
///   SUCCEEDS and flattens the Lighter 1 SOL long to 0 while Bulk's uncertain barrier stays latched;
/// - Every violation (same venue, coupled leg, stale snapshot, wrong account, wrong direction,
///   oversize/inflight flip, non-reduce role, no native reduce_only, cancel_only mode, revoked
///   instance) is strictly fail-closed!
#[test]
fn p1_1_protective_reduce_requires_strict_independent_proof_and_native_reduce_only() {
    if let Some(db) = std::env::var_os("W29B6I_P11_CANCEL_ONLY_CHILD") {
        let a = exchange(Venue::Bulk);
        let c = CutoverCoordinator::open_file(Path::new(&db), WriterOwner::Legacy, T).unwrap();
        let g = fenced(&a, &c);
        g.place_order(&buy_order(Venue::Bulk, "seed")).unwrap();
        a.with_faults(|f| f.push_cancel(CancelFault::PendingCancel));
        let _ = g.cancel_order(&cancel_req("seed"));
        std::process::exit(0);
    }

    let c = CutoverCoordinator::open_in_memory(WriterOwner::Legacy, T).unwrap();
    let bulk = exchange(Venue::Bulk);
    let lighter = exchange(Venue::Lighter);
    lighter.set_position("SOL", SignedQty::from_f64_lossy(1.0).unwrap());

    let gw_bulk = fenced(&bulk, &c);
    let gw_lighter = FencedGateway::new(lighter.clone(), WriterOwner::Legacy, 1, c.fence());
    gw_lighter.advance_sim_clock(T);

    // Bulk suffers TimeoutLanded -> creates persistent uncertain write on Bulk!
    bulk.with_faults(|f| f.push_place(PlaceFault::TimeoutLanded));
    assert!(matches!(
        gw_bulk.place_order(&buy_order(Venue::Bulk, "one")),
        Err(GatewayError::TimeoutUnknown(_))
    ));
    assert_eq!(c.fence().uncertain_write_count().unwrap(), 1);

    let close_req = PlaceOrderRequest {
        venue: Venue::Lighter,
        client_order_id: "close-lighter".into(),
        symbol: "SOL".into(),
        side: Side::Sell,
        order_type: OrderType::Ioc,
        role: OrderRole::ReduceOnly,
        qty: q(1.0),
        price: p(100.0),
        reduce_only: true,
    };

    // 1. Bare `place_order` with `reduce_only=true` MUST STILL BE REJECTED!
    assert!(
        gw_lighter.place_order(&close_req).is_err(),
        "bare place_order(reduce_only=true) without strict independent proof MUST remain blocked"
    );

    let fresh_lighter_snap = lighter.query_account_snapshot().unwrap();
    let base_proof = || ProtectiveReduceProof {
        independent_snapshot: fresh_lighter_snap.clone(),
        max_snapshot_age_ms: 5_000,
        inflight_reduce_qty: Qty::ZERO,
        coupled_legs: vec![],
        reason: "independent_protective_flatten".into(),
    };

    // 2. Negative controls — EVERY SINGLE ONE MUST FAIL CLOSED!
    // (a) Same-venue conflict (Bulk has the uncertain write!):
    bulk.set_position("SOL", SignedQty::from_f64_lossy(1.0).unwrap());
    let mut bulk_close = close_req.clone();
    bulk_close.venue = Venue::Bulk;
    bulk_close.client_order_id = "close-bulk-conflict".into();
    let mut bulk_proof = base_proof();
    bulk_proof.independent_snapshot = bulk.query_account_snapshot().unwrap();
    assert!(
        gw_bulk
            .place_protective_reduce_order(&bulk_close, &bulk_proof)
            .unwrap_err()
            .to_string()
            .contains("PROTECTIVE_REDUCE_CONFLICT_WITH_UNCERTAIN_VENUE")
    );

    // (b) Coupled-leg conflict (Lighter order declares Bulk/SOL as coupled leg):
    let mut coupled_proof = base_proof();
    coupled_proof.coupled_legs = vec![(Venue::Bulk, "SOL".into())];
    assert!(
        gw_lighter
            .place_protective_reduce_order(&close_req, &coupled_proof)
            .unwrap_err()
            .to_string()
            .contains("PROTECTIVE_REDUCE_CONFLICT_WITH_UNCERTAIN_COUPLED_LEG")
    );

    // (c) Stale snapshot:
    let mut stale_proof = base_proof();
    stale_proof.independent_snapshot.ts_ms = T - 10_000;
    assert!(gw_lighter
        .place_protective_reduce_order(&close_req, &stale_proof)
        .is_err());

    // (d) Wrong account_id:
    let mut wrong_acct = base_proof();
    wrong_acct.independent_snapshot.account_id = Some("sim:other".into());
    assert!(gw_lighter
        .place_protective_reduce_order(&close_req, &wrong_acct)
        .is_err());

    // (e) Wrong direction (Buy on Long +1.0 SOL -> would increase risk!):
    let mut wrong_dir = close_req.clone();
    wrong_dir.side = Side::Buy;
    wrong_dir.client_order_id = "bad-dir".into();
    assert!(gw_lighter
        .place_protective_reduce_order(&wrong_dir, &base_proof())
        .is_err());

    // (f) Over-size / flip (`qty = 1.5 > 1.0` AND `qty 0.6 + inflight 0.5 > 1.0`):
    let mut over_qty = close_req.clone();
    over_qty.qty = q(1.5);
    over_qty.client_order_id = "over-qty".into();
    assert!(gw_lighter
        .place_protective_reduce_order(&over_qty, &base_proof())
        .is_err());

    let mut over_inflight = base_proof();
    over_inflight.inflight_reduce_qty = q(0.5);
    let mut partial_over = close_req.clone();
    partial_over.qty = q(0.6);
    partial_over.client_order_id = "over-inflight".into();
    assert!(gw_lighter
        .place_protective_reduce_order(&partial_over, &over_inflight)
        .is_err());

    // (g) Risk-increasing role or `reduce_only = false`:
    let mut bad_role = close_req.clone();
    bad_role.role = OrderRole::EntryTaker;
    bad_role.client_order_id = "bad-role".into();
    assert!(gw_lighter
        .place_protective_reduce_order(&bad_role, &base_proof())
        .is_err());

    // (h) No native `reduce_only` guarantee -> fail-closed requiring manual intervention:
    lighter.set_native_reduce_only(false);
    let err_native = gw_lighter
        .place_protective_reduce_order(&close_req, &base_proof())
        .unwrap_err();
    assert!(
        err_native.to_string().contains("MANUAL_INTERVENTION_REQUIRED"),
        "missing native reduce_only MUST return MANUAL_INTERVENTION_REQUIRED, got: {err_native}"
    );
    lighter.set_native_reduce_only(true);

    // 3. Positive control: ALL proofs valid + native reduce_only=true -> SUCCEEDS & flattens to 0!
    let rcpt = gw_lighter
        .place_protective_reduce_order(&close_req, &base_proof())
        .expect("verified independent protective reduce MUST succeed");
    assert_eq!(rcpt.status, OrderStatus::Filled);
    let pos_after = lighter.query_account_snapshot().unwrap().positions;
    assert!(
        pos_after.is_empty() || pos_after.iter().all(|(_, q)| q.is_zero()),
        "Lighter SOL position MUST be flattened to 0, got {pos_after:?}"
    );
    // Bulk uncertain write barrier MUST still be latched & risk-increasing opens MUST still be blocked!
    assert_eq!(c.fence().uncertain_write_count().unwrap(), 1);
    assert!(gw_lighter.place_order(&buy_order(Venue::Lighter, "no-new-risk")).is_err());

    // 4. Restart `cancel_only` recovery mode MUST ALSO reject protective reduce (cannot bypass cancel_only)!
    let dir2 = tempdir().unwrap();
    let db2 = dir2.path().join("cancel_only.sqlite");
    let st = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "p1_1_protective_reduce_requires_strict_independent_proof_and_native_reduce_only",
        ])
        .env("W29B6I_P11_CANCEL_ONLY_CHILD", &db2)
        .status()
        .unwrap();
    assert!(st.success());
    let mut c2 = CutoverCoordinator::open_file(&db2, WriterOwner::Legacy, T + 10).unwrap();
    let old_holder = c2.current_lease().holder_instance_id.unwrap();
    c2.recover_cancel_only(&isolation(WriterOwner::Legacy, vec![old_holder], 1), 1, T + 10)
        .unwrap();
    let lighter2 = exchange(Venue::Lighter);
    lighter2.set_position("SOL", SignedQty::from_f64_lossy(1.0).unwrap());
    let gw_l2 = FencedGateway::new(lighter2.clone(), WriterOwner::Legacy, 1, c2.fence());
    gw_l2.advance_sim_clock(T + 10);
    lighter2.set_time(T + 10);
    let proof2 = ProtectiveReduceProof {
        independent_snapshot: lighter2.query_account_snapshot().unwrap(),
        max_snapshot_age_ms: 5_000,
        inflight_reduce_qty: Qty::ZERO,
        coupled_legs: vec![],
        reason: "must_be_blocked_in_cancel_only".into(),
    };
    let co_err = gw_l2
        .place_protective_reduce_order(&close_req, &proof2)
        .unwrap_err();
    assert!(
        co_err.to_string().contains("cancel_only"),
        "cancel_only mode MUST block protective reduce, got: {co_err}"
    );
}

/// P1-2 PERMANENT REGRESSION:
/// Exact `i_review.rs::second_connection` counterexample (both clean & dirty) + dead-process
/// atomic revocation & generation/token fencing:
/// - Opening a second `CutoverCoordinator` while the original process is STILL ALIVE MUST be
///   rejected by `resolve_uncertain_write` (`uncertain_write_holder_still_alive`), and the live
///   original holder MUST remain blocked;
/// - After a real dead process's uncertain write is resolved, its `instance_id` is permanently
///   recorded in `revoked_instances`, `holder_instance_id` is marked `__REVOKED__:<old>`,
///   `holder_generation` is incremented, and `cancel_only = 1` is latched — so neither a replayed
///   old instance nor a stale generation/token can EVER regain write authority!
#[test]
fn p1_2_resolved_and_revoked_holder_cannot_regain_write_authority() {
    if let Some(db) = std::env::var_os("W29B6I_P12_DEAD_HOLDER_DB") {
        let a = exchange(Venue::Bulk);
        let c = CutoverCoordinator::open_file(Path::new(&db), WriterOwner::Legacy, T).unwrap();
        let g = fenced(&a, &c);
        a.with_faults(|f| f.push_place(PlaceFault::TimeoutLanded));
        assert!(matches!(
            g.place_order(&buy_order(Venue::Bulk, "one")),
            Err(GatewayError::TimeoutUnknown(_))
        ));
        std::process::exit(0);
    }

    // Part A: Exact `i_review.rs::second_connection` attack while original process is STILL ALIVE!
    for dirty in [false, true] {
        let dir = tempdir().unwrap();
        let db = dir.path().join("second_conn.sqlite");
        let c = CutoverCoordinator::open_file(&db, WriterOwner::Legacy, T).unwrap();
        let bulk = exchange(Venue::Bulk);
        let gw_bulk = fenced(&bulk, &c);

        bulk.with_faults(|f| f.push_place(PlaceFault::TimeoutLanded));
        assert!(matches!(
            gw_bulk.place_order(&buy_order(Venue::Bulk, "one")),
            Err(GatewayError::TimeoutUnknown(_))
        ));
        let row = c.fence().list_uncertain_writes().unwrap().remove(0);
        let t_after = row.last_possible_write_ms + 5;
        bulk.set_time(t_after);
        let mut snap = bulk.query_account_snapshot().unwrap();
        let live_oid = snap.open_orders[0].exchange_order_id.clone();
        if dirty {
            snap.open_orders[0].client_order_id = Some(" one ".into());
        }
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
            post_write_snapshots: vec![snap],
            order_outcome: if dirty {
                ReconciledOrderOutcome::VerifiedNotFoundDualSource {
                    snapshot_ts_ms: t_after,
                    query_evidence: "not_found".into(),
                }
            } else {
                ReconciledOrderOutcome::ConfirmedLive {
                    exchange_order_id: live_oid,
                    observed_ts_ms: t_after,
                }
            },
            fills_verified_ts_ms: t_after,
            fills_cursor_evidence: "sim:cur".into(),
            reason: "second_conn_attack".into(),
        };

        // Second connection on the SAME DB while original process is STILL ALIVE -> MUST BE REJECTED!
        let mut second = CutoverCoordinator::open_file(&db, WriterOwner::Legacy, t_after).unwrap();
        let res = second.resolve_uncertain_write(&proof, t_after + 1);
        assert!(
            res.is_err(),
            "dirty={dirty}: resolving uncertain write of a STILL ALIVE instance MUST be rejected"
        );
        let msg = res.unwrap_err().to_string();
        assert!(
            msg.contains("uncertain_write_holder_still_alive"),
            "dirty={dirty}: expected uncertain_write_holder_still_alive, got {msg}"
        );
        // Original live holder MUST STILL BE BLOCKED from resuming writes!
        assert!(gw_bulk.place_order(&buy_order(Venue::Bulk, "resumed")).is_err());
        assert_eq!(bulk.open_order_count(), 1);
    }

    // Part B: Real dead process resolved -> old instance permanently revoked + cancel_only latched +
    //         recover_cancel_only from `__REVOKED__:<old>` works cleanly for cancel-only draining!
    let dir = tempdir().unwrap();
    let db = dir.path().join("dead_revoked.sqlite");
    let st = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "p1_2_resolved_and_revoked_holder_cannot_regain_write_authority",
        ])
        .env("W29B6I_P12_DEAD_HOLDER_DB", &db)
        .status()
        .unwrap();
    assert!(st.success());

    let mut c = CutoverCoordinator::open_file(&db, WriterOwner::Legacy, T + 10).unwrap();
    let row = c.fence().list_uncertain_writes().unwrap().remove(0);
    let dead_id = row.instance_id.clone();
    let t = row.last_possible_write_ms + 5;
    let bulk = exchange(Venue::Bulk);
    bulk.place_order(&buy_order(Venue::Bulk, "one")).unwrap();
    bulk.set_time(t);
    let snap = bulk.query_account_snapshot().unwrap();
    let live_oid = snap.open_orders[0].exchange_order_id.clone();

    let proof = UncertainWriteReconcileProof {
        write_id: row.write_id,
        instance_id: dead_id.clone(),
        owner: row.owner,
        epoch: row.epoch,
        venue: row.venue,
        client_order_id: row.client_order_id,
        op_key: row.op_key,
        last_possible_write_ms: row.last_possible_write_ms,
        isolation_proof: isolation(WriterOwner::Legacy, vec![dead_id.clone()], 1),
        post_write_snapshots: vec![snap],
        order_outcome: ReconciledOrderOutcome::ConfirmedLive {
            exchange_order_id: live_oid,
            observed_ts_ms: t,
        },
        fills_verified_ts_ms: t,
        fills_cursor_evidence: "sim:cur".into(),
        reason: "dead_holder_resolved".into(),
    };
    assert!(c.resolve_uncertain_write(&proof, t + 1).unwrap());

    // Lease MUST now carry `__REVOKED__:<dead_id>`, `external_fence_token == 1`, and `cancel_only = 1`:
    let lease = c.current_lease();
    assert_eq!(
        lease.holder_instance_id.as_deref(),
        Some(format!("__REVOKED__:{dead_id}").as_str())
    );
    assert_eq!(lease.external_fence_token, 1);

    // Direct writes on `c` MUST be rejected (holder revoked + cancel_only):
    let g_blocked = fenced(&bulk, &c);
    assert!(g_blocked.place_order(&buy_order(Venue::Bulk, "blocked")).is_err());
    assert!(c.fence().authorize_write(WriterOwner::Legacy, 1).is_err());

    // Operator can legitimately enter `recover_cancel_only` from `__REVOKED__:<dead_id>` with token=2
    // to cancel the remaining live order — while new risk stays strictly forbidden!
    c.recover_cancel_only(&isolation(WriterOwner::Legacy, vec![dead_id], 2), 1, t + 2)
        .unwrap();
    let g_cancel = fenced(&bulk, &c);
    g_cancel.advance_sim_clock(t + 3);
    assert!(g_cancel.place_order(&buy_order(Venue::Bulk, "still-no-open")).is_err());
    assert!(matches!(
        g_cancel.cancel_order(&cancel_req("one")),
        Ok(CancelOrderReceipt::ConfirmedCancelled { .. })
    ));
    assert_eq!(bulk.open_order_count(), 0);
    // Clean lease release succeeds after drain!
    let released = c.legacy_release_lease(1, "drained_after_revoke", t + 4).unwrap();
    assert_eq!(released.owner, WriterOwner::None);
    assert_eq!(released.epoch, 2);
}

/// ITEM 5 PERMANENT REGRESSION:
/// Exact `i_review.rs::old_observation` + `i_recancel.rs` (kinds 0..4) + fill-during-stale-window:
/// - `FencedGateway::cancel_order` rejects reusing a stale live-order observation at send time
///   (`T+1` query -> `T+999` backoff rejected -> `T+120000` rejected with `CANCEL_RETRY_LIVE_EVIDENCE_STALE`);
/// - Fresh `query_order` at `T+120000` refreshes `live_confirmed_ts_ms` and unlocks re-cancel;
/// - EMS `request_cancel(..., urgent=true)` automatically refreshes stale evidence via one
///   synchronous `query_order` and immediately executes the urgent cancel (or settles a terminal
///   fill without issuing a blind duplicate cancel)!
#[test]
fn item5_send_time_recancel_evidence_refresh_and_urgent_cancel() {
    // Part A: Exact `i_review.rs::old_observation` on `FencedGateway` directly:
    {
        let c = CutoverCoordinator::open_in_memory(WriterOwner::Legacy, T).unwrap();
        let a = exchange(Venue::Bulk);
        let g = fenced(&a, &c);
        g.place_order(&buy_order(Venue::Bulk, "one")).unwrap();
        a.with_faults(|f| f.push_cancel(CancelFault::RateLimited(1000)));
        assert!(g.cancel_order(&cancel_req("one")).is_err());

        // Fresh observation at T+1:
        g.advance_sim_clock(T + 1);
        g.query_order(&query_req("one")).unwrap();

        // T+999: backoff active -> REJECTED!
        g.advance_sim_clock(T + 999);
        let backoff_err = g.cancel_order(&cancel_req("one")).unwrap_err();
        assert!(
            backoff_err.to_string().contains("CANCEL_BACKOFF_ACTIVE"),
            "expected CANCEL_BACKOFF_ACTIVE, got: {backoff_err}"
        );

        // T+120000: 119.999s old observation MUST BE REJECTED at send time!
        g.advance_sim_clock(T + 120_000);
        let stale_err = g.cancel_order(&cancel_req("one")).unwrap_err();
        assert!(
            stale_err.to_string().contains("CANCEL_RETRY_LIVE_EVIDENCE_STALE"),
            "expected CANCEL_RETRY_LIVE_EVIDENCE_STALE at T+120000, got: {stale_err}"
        );
        assert_eq!(a.open_order_count(), 1);

        // Immediate fresh query_order at T+120000 refreshes live evidence -> re-cancel SUCCEEDS!
        g.query_order(&query_req("one")).unwrap();
        assert!(matches!(
            g.cancel_order(&cancel_req("one")),
            Ok(CancelOrderReceipt::ConfirmedCancelled { .. })
        ));
        assert_eq!(a.open_order_count(), 0);
        // Post-terminal duplicate cancel MUST be rejected!
        assert!(g.cancel_order(&cancel_req("one")).is_err());
    }

    // Part B: Exact `i_recancel.rs` (kinds 0..4) WITH stale observation at T+120000 ->
    //         EMS urgent cancel refreshes synchronously and succeeds!
    for kind in 0..4 {
        let dir = tempdir().unwrap();
        let db = dir.path().join(format!("recancel_{kind}.sqlite"));
        let c = CutoverCoordinator::open_file(&db, WriterOwner::Legacy, T).unwrap();
        let mut eng = TradingEngine::recover(
            EngineConfig::default(),
            Storage::open_in_memory().unwrap(),
            Box::new(OpenOnceStrategy),
            T,
        )
        .unwrap();
        let a = exchange(Venue::Bulk);
        let b = exchange(Venue::Lighter);
        let g = Arc::new(FencedGateway::new(
            OnceCancelTimeout(a.clone(), AtomicBool::new(kind == 1)),
            WriterOwner::Legacy,
            1,
            c.fence(),
        ));
        g.advance_sim_clock(T);
        eng.register_gateway(g.clone()).unwrap();
        eng.register_gateway(Arc::new(b.clone())).unwrap();
        seed_engine_books(&mut eng, &a, &b, T);

        eng.on_tick(T).unwrap();
        let cid = a.placed_requests()[0].client_order_id.clone();
        assert_eq!(a.open_order_count(), 1);

        if kind == 2 {
            a.with_faults(|f| f.push_cancel(CancelFault::BusinessReject("retry".into())));
        }
        if kind == 3 {
            a.with_faults(|f| f.push_cancel(CancelFault::RateLimited(10)));
        }

        g.advance_sim_clock(T + 1);
        let first = eng
            .ems
            .request_cancel(&mut eng.oms, &eng.market, &cid, "risk", true, T + 1)
            .unwrap();
        if kind == 0 {
            assert!(first);
            assert_eq!(a.open_order_count(), 0);
            continue;
        }
        assert!(!first);
        assert_eq!(a.open_order_count(), 1);

        // Query at T+1 -> then jump clock to T+120_000 (making T+1 observation STALE!).
        let qreq = OrderQueryRequest {
            venue: Venue::Bulk,
            client_order_id: cid.clone(),
            exchange_order_id: None,
            symbol: "SOL".into(),
        };
        let OrderQueryReceipt::Found(r) = g.query_order(&qreq).unwrap() else {
            panic!("kind={kind}: expected Found(active)");
        };
        assert!(r.status.is_active());
        eng.on_event(CoreEvent::OrderUpdate(r)).unwrap();

        g.advance_sim_clock(T + 120_000);
        // Direct FencedGateway cancel MUST refuse stale T+1 evidence:
        let creq = CancelOrderRequest {
            venue: Venue::Bulk,
            client_order_id: cid.clone(),
            exchange_order_id: None,
            symbol: "SOL".into(),
        };
        assert!(
            g.cancel_order(&creq)
                .unwrap_err()
                .to_string()
                .contains("CANCEL_RETRY_LIVE_EVIDENCE_STALE"),
            "kind={kind}: direct cancel at T+120000 MUST reject stale T+1 observation"
        );

        // Urgent EMS cancel automatically refreshes live evidence via query_order and cancels!
        let retry = eng
            .ems
            .request_cancel(&mut eng.oms, &eng.market, &cid, "risk", true, T + 120_000)
            .unwrap();
        assert!(
            retry,
            "kind={kind}: EMS urgent cancel MUST refresh stale evidence and cancel"
        );
        assert_eq!(a.open_order_count(), 0);
        assert_eq!(c.fence().uncertain_write_count().unwrap(), 0);
        // Post-terminal direct cancel MUST be rejected:
        assert!(g.cancel_order(&creq).is_err());
    }

    // Part C: If the order FILLED during the stale window, EMS urgent refresh discovers Filled
    //         from query_order and settles OMS cleanly WITHOUT issuing a blind cancel!
    {
        let dir = tempdir().unwrap();
        let db = dir.path().join("filled_during_stale.sqlite");
        let c = CutoverCoordinator::open_file(&db, WriterOwner::Legacy, T).unwrap();
        let mut eng = TradingEngine::recover(
            EngineConfig::default(),
            Storage::open_in_memory().unwrap(),
            Box::new(OpenOnceStrategy),
            T,
        )
        .unwrap();
        let a = exchange(Venue::Bulk);
        let b = exchange(Venue::Lighter);
        let g = Arc::new(FencedGateway::new(
            a.clone(),
            WriterOwner::Legacy,
            1,
            c.fence(),
        ));
        g.advance_sim_clock(T);
        eng.register_gateway(g.clone()).unwrap();
        eng.register_gateway(Arc::new(b.clone())).unwrap();
        seed_engine_books(&mut eng, &a, &b, T);

        eng.on_tick(T).unwrap();
        let cid = a.placed_requests()[0].client_order_id.clone();
        a.with_faults(|f| f.push_cancel(CancelFault::RateLimited(10)));
        g.advance_sim_clock(T + 1);
        assert!(!eng
            .ems
            .request_cancel(&mut eng.oms, &eng.market, &cid, "risk", true, T + 1)
            .unwrap());

        // Order fills on exchange at T+50_000 before urgent retry at T+120_000:
        a.set_time(T + 50_000);
        a.trigger_fill(&cid, q(1.0), p(100.0), true);
        assert_eq!(a.open_order_count(), 0);

        g.advance_sim_clock(T + 120_000);
        let settled = eng
            .ems
            .request_cancel(&mut eng.oms, &eng.market, &cid, "risk", true, T + 120_000)
            .unwrap();
        assert!(settled, "EMS urgent refresh MUST settle already-filled order");
        assert_eq!(eng.oms.orders().get(&cid).unwrap().status, OrderStatus::Filled);
        // No stale or blind cancel allowed afterward:
        assert!(g
            .cancel_order(&CancelOrderRequest {
                venue: Venue::Bulk,
                client_order_id: cid,
                exchange_order_id: None,
                symbol: "SOL".into(),
            })
            .is_err());
    }
}

/// Helper sanity check ensuring PairPosition / VenueWatermark / FeeStatus imports stay used
/// across cutover + EMS integration tests without warnings.
#[test]
fn w29b6i_storage_pair_roundtrip_smoke() {
    let mut storage = Storage::open_in_memory().unwrap();
    let mut pair = PairPosition::new(
        "SOL:bulk:lighter".into(),
        "SOL".into(),
        AssetCategory::Crypto,
        Venue::Bulk,
        Venue::Lighter,
        Usd::from_dollars(100),
        Bps::ZERO,
        T,
    );
    pair.state = PairState::PairedActive;
    let wm = VenueWatermark {
        environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
        account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
        venue: Venue::Bulk,
        cursor: Some("c1".into()),
        last_settle_ts_ms: T,
        updated_ms: T,
    };
    let mut b = AtomicWriteBatch::default();
    b.positions.push(&pair);
    b.watermark = Some(&wm);
    storage.commit_batch(&b).unwrap();
    assert_eq!(FeeStatus::ConfirmedZero.fee_usd_or_zero(), Usd::ZERO);
}
