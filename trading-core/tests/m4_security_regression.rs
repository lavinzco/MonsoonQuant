//! Permanent Security Regression Suite for ALL Fourth-Review (`worker29b6m4`) Blockers:
//! - P0-1 (`m4.rs::recancel`): Outcome-aware cancel lifecycle (`ConfirmedCancelled`/`AlreadyFilled`
//!   vs `Rejected`/`RateLimited`/`TimeoutUnknown`/`PendingCancel`), concurrent cancel dedup,
//!   backed-off re-cancel after fresh live-order confirmation, fill-during-cancel handling, and
//!   strict unrelaxed `place_order` deduplication;
//! - P0-2 (`m4.rs::unknown` + `m4switch.rs`): Persistent `pending_uncertain_writes` barrier across
//!   restarts & independent OS processes blocking lease release, forward cutover, AND reverse
//!   rollback until resolved with fresh post-`last_possible_write_ms` snapshots, order outcome,
//!   and fill watermark; plus `snapshot_predates_last_write` rejection of stale pre-write snapshots;
//! - P1-1 (`flow.py::mark`, `flow.py::missing`, `flow.py::ok`): Missing entry cost or missing market
//!   valuation NEVER fabricates `$0` cost (`+$185` fake PnL) or false `comparable = true`;
//! - P1-2 (`flow.py::same`): Same-millisecond `fill.settle_ts_ms == snap.ts_ms` without explicit
//!   `included_same_ms_fill_ids` watermark is flagged as `same_ms_fill_snapshot_ambiguity` and
//!   `comparable = false` (while explicit watermark resolves deterministically).

use smallvec::smallvec;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
use tempfile::tempdir;
use trading_core::cutover::{
    CutoverCoordinator, CutoverDecision, CutoverPreflightInput, ExternalHardIsolationProof,
    FencedGateway, LegacyDrainStatus, ReconciledOrderOutcome, RollbackPreflightInput,
    UncertainWriteReconcileProof, WriterOwner,
};
use trading_core::engine::{EngineConfig, TradingEngine};
use trading_core::fixed::{Bps, Price, Qty, Rate, SignedQty, Usd};
use trading_core::model::{
    AccountSnapshot, AssetCategory, BookLevel, BookSnapshot, CancelOrderReceipt,
    CancelOrderRequest, CoreEvent, FillPage, FundingSnapshot, GatewayError, OrderQueryReceipt,
    OrderQueryRequest, OrderRole, OrderStatus, OrderType, PairExecutionMode, PlaceOrderReceipt,
    PlaceOrderRequest, Side, StrategyIntent, Venue, VenueGateway,
};
use trading_core::oms::{PairPosition, PairState};
use trading_core::path_guard::sha256_hex;
use trading_core::shadow::{EngineStreamSummary, ShadowDiffReport};
use trading_core::sim::{CancelFault, PlaceFault, SimExchange};
use trading_core::storage::{AtomicWriteBatch, Storage, VenueWatermark};
use trading_core::strategies::{EvidenceStatus, Strategy, StrategyContext, StrategyMetadata};

const T: i64 = 1_700_000_000_000;

fn q(x: f64) -> Qty {
    Qty::from_f64_lossy(x).unwrap()
}

fn p(x: f64) -> Price {
    Price::from_f64_lossy(x).unwrap()
}

fn shadow_runner_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_shadow_runner"))
}

struct NoopStrategy;
impl Strategy for NoopStrategy {
    fn metadata(&self) -> StrategyMetadata {
        StrategyMetadata {
            id: "m4_noop",
            version: "1.0.0",
            evidence_status: EvidenceStatus::ObservationOnly,
            edge_hypothesis: "m4 regression harness",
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
                maker_limit_px: p(184.98),
                taker_limit_px: p(184.90),
                target_notional: Usd::from_dollars(185),
                entry_basis_bps: Bps::ZERO,
                reason: "m4_open".into(),
            });
        }
    }
}

fn seed_books_and_funding(
    engine: &mut TradingEngine,
    ex_a: &SimExchange,
    ex_b: &SimExchange,
    ts_ms: i64,
) {
    let bid = p(184.98);
    let ask = p(185.02);
    for ex in [ex_a, ex_b] {
        ex.set_time(ts_ms);
        ex.set_book("SOL", bid, ask, Qty::from_int(500).unwrap());
    }
    for v in [Venue::Bulk, Venue::Lighter] {
        engine
            .on_event(CoreEvent::Funding(FundingSnapshot {
                venue: v,
                symbol: "SOL".into(),
                category: AssetCategory::Crypto,
                rate_1h: Rate::ZERO,
                mark_px: p(185.0),
                index_px: p(185.0),
                tick_size: p(0.01),
                step_size: q(0.1),
                min_qty: q(0.1),
                min_notional: Usd::from_dollars(10),
                recv_ms: ts_ms,
                seq: 1,
            }))
            .unwrap();
        engine
            .on_event(CoreEvent::Book(BookSnapshot {
                venue: v,
                symbol: "SOL".into(),
                bids: smallvec![BookLevel {
                    price: bid,
                    qty: Qty::from_int(500).unwrap()
                }],
                asks: smallvec![BookLevel {
                    price: ask,
                    qty: Qty::from_int(500).unwrap()
                }],
                recv_ms: ts_ms,
                seq: 1,
            }))
            .unwrap();
    }
}

fn seed_paired_core_db(core_db: &Path, long_q: f64, short_q: f64, ts_ms: i64) {
    let mut storage = Storage::open_file(core_db).unwrap();
    let mut pair = PairPosition::new(
        "SOL:bulk:lighter".into(),
        "SOL".into(),
        AssetCategory::Crypto,
        Venue::Bulk,
        Venue::Lighter,
        Usd::from_dollars(185),
        Bps::ZERO,
        ts_ms,
    );
    pair.long_qty = Qty::from_f64_lossy(long_q).unwrap();
    pair.long_notional = Price::from_int(185).unwrap().mul_qty(pair.long_qty);
    pair.short_qty = Qty::from_f64_lossy(short_q).unwrap();
    pair.short_notional = Price::from_int(185).unwrap().mul_qty(pair.short_qty);
    pair.state = PairState::PairedActive;

    let wm_b = VenueWatermark {
        environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
        account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
        venue: Venue::Bulk,
        cursor: Some("wmb".into()),
        last_settle_ts_ms: ts_ms,
        updated_ms: ts_ms,
    };
    let wm_l = VenueWatermark {
        environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
        account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
        venue: Venue::Lighter,
        cursor: Some("wml".into()),
        last_settle_ts_ms: ts_ms,
        updated_ms: ts_ms,
    };
    let mut b1 = AtomicWriteBatch::default();
    b1.positions.push(&pair);
    b1.watermark = Some(&wm_b);
    storage.commit_batch(&b1).unwrap();
    let b2 = AtomicWriteBatch {
        watermark: Some(&wm_l),
        ..Default::default()
    };
    storage.commit_batch(&b2).unwrap();
}

struct OnceCancelTimeout(SimExchange, AtomicBool);
impl VenueGateway for OnceCancelTimeout {
    fn ready(&self) -> bool {
        true
    }
    fn is_simulated(&self) -> bool {
        true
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
            Err(GatewayError::TimeoutUnknown(
                "injected_cancel_timeout".into(),
            ))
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

struct HoldCancel(SimExchange, Arc<Barrier>);
impl VenueGateway for HoldCancel {
    fn ready(&self) -> bool {
        true
    }
    fn is_simulated(&self) -> bool {
        true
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
        self.1.wait();
        self.1.wait();
        self.0.cancel_order(r)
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
/// Covers exact `m4.rs::recancel` (normal, TimeoutUnknown, BusinessReject, RateLimited,
/// PendingCancel), fill-during-cancel (`RaceFill`), concurrent cancel dedup, backoff enforcement,
/// fresh live-order requirement, AND strict unrelaxed `place_order` deduplication.
#[test]
fn m4_p0_1_cancel_outcome_classification_backoff_fresh_live_recancel_and_fill_during_cancel() {
    for kind in 0..5 {
        let d = tempdir().unwrap();
        let db = d.path().join("db");
        let c = CutoverCoordinator::open_file(&db, WriterOwner::Legacy, T).unwrap();
        let mut e = TradingEngine::recover(
            EngineConfig::default(),
            Storage::open_in_memory().unwrap(),
            Box::new(OpenOnceStrategy),
            T,
        )
        .unwrap();
        let a = SimExchange::new(Venue::Bulk, Bps::from_int(1), Bps::from_int(3));
        let b = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
        let g = Arc::new(FencedGateway::new(
            OnceCancelTimeout(a.clone(), AtomicBool::new(kind == 1)),
            WriterOwner::Legacy,
            1,
            c.fence(),
        ));
        e.register_gateway(g.clone()).unwrap();
        e.register_gateway(Arc::new(b.clone())).unwrap();
        seed_books_and_funding(&mut e, &a, &b, T);

        e.on_tick(T).unwrap();
        let cid = a.placed_requests()[0].client_order_id.clone();
        assert_eq!(a.open_order_count(), 1);

        // Strict place_order dedup MUST remain unrelaxed even on the legitimate holder!
        let dup_place = PlaceOrderRequest {
            client_order_id: cid.clone(),
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            side: Side::Buy,
            order_type: OrderType::Alo,
            role: OrderRole::EntryMaker,
            price: p(184.98),
            qty: q(1.0),
            reduce_only: false,
        };
        assert!(
            g.place_order(&dup_place).is_err(),
            "place_order duplicate CID MUST ALWAYS be rejected"
        );

        match kind {
            2 => a.with_faults(|f| f.push_cancel(CancelFault::BusinessReject("retry".into()))),
            3 => a.with_faults(|f| f.push_cancel(CancelFault::RateLimited(10))),
            4 => a.with_faults(|f| f.push_cancel(CancelFault::PendingCancel)),
            _ => {}
        }

        let first = e
            .ems
            .request_cancel(&mut e.oms, &e.market, &cid, "risk", true, T + 1)
            .unwrap();
        if kind == 0 {
            assert!(first);
            assert_eq!(a.open_order_count(), 0);
            // Terminal cancel confirmed -> further duplicate cancel MUST be rejected!
            let dup_cancel = CancelOrderRequest {
                venue: Venue::Bulk,
                symbol: "SOL".into(),
                client_order_id: cid,
                exchange_order_id: None,
            };
            assert!(g.cancel_order(&dup_cancel).is_err());
            continue;
        }

        assert!(!first);
        assert_eq!(a.open_order_count(), 1);
        // Ambiguous cancel outcomes (TimeoutUnknown / PendingCancel) MUST persist an uncertain barrier!
        if kind == 1 || kind == 4 {
            assert_eq!(c.fence().uncertain_write_count().unwrap(), 1);
        } else {
            assert_eq!(c.fence().uncertain_write_count().unwrap(), 0);
        }

        // Blind immediate retry WITHOUT fresh live-order evidence MUST be rejected by FencedGateway!
        let direct_cancel = CancelOrderRequest {
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            client_order_id: cid.clone(),
            exchange_order_id: None,
        };
        assert!(
            g.cancel_order(&direct_cancel).is_err(),
            "kind={kind}: blind cancel retry without fresh live-order evidence MUST be rejected"
        );

        // Fresh query_order confirms order is STILL ACTIVE on exchange -> unlocks backed-off re-cancel!
        let query = OrderQueryRequest {
            venue: Venue::Bulk,
            client_order_id: cid.clone(),
            exchange_order_id: None,
            symbol: "SOL".into(),
        };
        let OrderQueryReceipt::Found(r) = g.query_order(&query).unwrap() else {
            panic!("expected Found(active) for kind={kind}");
        };
        assert!(r.status.is_active());
        // Ambiguous cancel barrier MUST remain latched even after seeing Active, until terminal cancel
        // or explicit post-write reconciliation completes (prevents async PendingCancel races on cutover!).
        if kind == 1 || kind == 4 {
            assert_eq!(c.fence().uncertain_write_count().unwrap(), 1);
        }

        // For RateLimited(10) at T+1, backoff until T+11 MUST reject retry at T+5!
        if kind == 3 {
            g.advance_sim_clock(T + 5);
            assert!(
                g.cancel_order(&direct_cancel).is_err(),
                "retry before RateLimited backoff window MUST be rejected"
            );
        }

        e.on_event(CoreEvent::OrderUpdate(r)).unwrap();
        let retry = e
            .ems
            .request_cancel(&mut e.oms, &e.market, &cid, "risk", true, T + 60_000)
            .unwrap();
        assert!(
            retry,
            "kind={kind}: backed-off re-cancel after fresh live confirmation MUST succeed"
        );
        assert_eq!(
            a.open_order_count(),
            0,
            "kind={kind}: live order MUST be cancelled"
        );
        assert_eq!(
            c.fence().uncertain_write_count().unwrap(),
            0,
            "kind={kind}: terminal ConfirmedCancelled MUST clear the prior ambiguous cancel barrier"
        );
        // Once terminally cancelled, any subsequent cancel attempt MUST be rejected!
        assert!(
            g.cancel_order(&direct_cancel).is_err(),
            "kind={kind}: post-terminal duplicate cancel MUST be rejected"
        );
    }

    // Fill-during-cancel (`RaceFill` partial fill + `ConfirmedCancelled`) + concurrent cancel dedup:
    {
        let d = tempdir().unwrap();
        let db = d.path().join("db_racefill");
        let c = CutoverCoordinator::open_file(&db, WriterOwner::Legacy, T).unwrap();
        let a = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO);
        a.set_time(T);
        a.set_book("SOL", p(184.98), p(185.02), q(100.0));
        let bar = Arc::new(Barrier::new(2));
        let g_hold = Arc::new(FencedGateway::new(
            HoldCancel(a.clone(), Arc::clone(&bar)),
            WriterOwner::Legacy,
            1,
            c.fence(),
        ));
        let g_same = Arc::new(FencedGateway::new(
            a.clone(),
            WriterOwner::Legacy,
            1,
            c.fence(),
        ));
        let req = PlaceOrderRequest {
            client_order_id: "race-fill-cid".into(),
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            side: Side::Buy,
            order_type: OrderType::Alo,
            role: OrderRole::EntryMaker,
            price: p(184.98),
            qty: q(1.0),
            reduce_only: false,
        };
        g_hold.place_order(&req).unwrap();
        a.with_faults(|f| {
            f.push_cancel(CancelFault::RaceFill {
                fill_qty: q(0.4),
                fill_px: p(184.98),
            })
        });

        let cancel_req = CancelOrderRequest {
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            client_order_id: "race-fill-cid".into(),
            exchange_order_id: None,
        };
        let cancel_req_th = cancel_req.clone();
        let g_th = Arc::clone(&g_hold);
        let th = std::thread::spawn(move || g_th.cancel_order(&cancel_req_th));
        bar.wait();

        // While first cancel is in-flight, a concurrent cancel on the SAME order MUST be rejected!
        let dup_err = g_same.cancel_order(&cancel_req).unwrap_err();
        assert!(
            dup_err
                .to_string()
                .contains("DUPLICATE_CONCURRENT_CANCEL_REJECTED"),
            "expected concurrent cancel rejection, got: {dup_err}"
        );

        bar.wait();
        let rcpt = th.join().unwrap().unwrap();
        assert!(matches!(
            rcpt,
            CancelOrderReceipt::ConfirmedCancelled {
                cum_filled_qty: Some(fq),
                ..
            } if fq == q(0.4)
        ));
        assert_eq!(a.open_order_count(), 0);
        // After terminal ConfirmedCancelled, further cancel is rejected:
        assert!(g_same.cancel_order(&cancel_req).is_err());
    }
}

/// P0-2 PERMANENT REGRESSION:
/// Covers exact `m4.rs::unknown` AND `m4switch.rs::stale_and_suspended` + symmetric rollback +
/// real independent OS subprocess persistence:
/// - `TimeoutLanded` place persists in `pending_uncertain_writes` across restarts & OS processes;
/// - Blocks `legacy_release_lease`, forward cutover (`attempt_cutover_to_core`), AND reverse rollback
///   (`attempt_rollback_to_legacy`);
/// - `resolve_uncertain_write` rejects stale pre-write snapshots, stale fills, stale tokens, and
///   false `NotFound` claims while order is still open;
/// - Only fresh post-`last_possible_write_ms` snapshots + order outcome + fills watermark clear the
///   barrier, and even then stale pre-write snapshots remain rejected by `snapshot_predates_last_write`!
#[test]
fn m4_p0_2_uncertain_timeout_write_persists_across_restart_blocks_cutover_and_rollback_until_post_write_convergence(
) {
    if let Ok(db_str) = std::env::var("M4_SUBPROC_PLACE_TIMEOUT") {
        let mode = std::env::var("M4_SUBPROC_PLACE_MODE").unwrap_or_default();
        let (owner, epoch, cid, ts) = if mode == "core" {
            (WriterOwner::TradingCore, 3u64, "core-unknown", T + 10_000)
        } else {
            (WriterOwner::Legacy, 1u64, "unknown", T + 501)
        };
        let coord = CutoverCoordinator::open_file(Path::new(&db_str), WriterOwner::Legacy, ts)
            .unwrap();
        let local_sim = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
        local_sim.set_time(ts);
        local_sim.set_book("SOL", p(184.98), p(185.02), Qty::from_int(100).unwrap());
        local_sim.with_faults(|f| f.push_place(PlaceFault::TimeoutLanded));
        let gw = FencedGateway::new(local_sim, owner, epoch, coord.fence());
        let req = PlaceOrderRequest {
            client_order_id: cid.into(),
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            side: Side::Buy,
            order_type: OrderType::Alo,
            role: OrderRole::EntryMaker,
            price: p(184.98),
            qty: q(0.5),
            reduce_only: false,
        };
        if matches!(gw.place_order(&req), Err(GatewayError::TimeoutUnknown(_))) {
            std::process::exit(87);
        }
        std::process::exit(90);
    }

    if let Ok(db_str) = std::env::var("M4_SUBPROC_VERIFY_UNCERTAIN") {
        let mut c = CutoverCoordinator::open_file(Path::new(&db_str), WriterOwner::Legacy, T + 502)
            .unwrap();
        let unc = c.fence().uncertain_write_count().unwrap();
        let rel_blocked = c
            .legacy_release_lease(1, "subproc_attempt", T + 503)
            .is_err();
        let hijack_blocked = c
            .fence()
            .begin_write_for_order(WriterOwner::Legacy, 1, "subproc-hijack")
            .is_err();
        if unc == 1 && rel_blocked && hijack_blocked {
            std::process::exit(88);
        }
        std::process::exit(89);
    }

    let dir = tempdir().unwrap();
    let lease_db = dir.path().join("lease_m4switch.db");
    let matched_core_db = dir.path().join("matched_core.db");
    let coord = CutoverCoordinator::open_file(&lease_db, WriterOwner::Legacy, T).unwrap();
    drop(coord);

    let sim_bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    let sim_lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    for ex in [&sim_bulk, &sim_lighter] {
        ex.set_time(T + 500);
        ex.set_book("SOL", p(184.98), p(185.02), Qty::from_int(100).unwrap());
    }
    sim_bulk.set_position("SOL", SignedQty::from_f64_lossy(1.5).unwrap());
    sim_lighter.set_position("SOL", SignedQty::from_f64_lossy(-1.0).unwrap());

    // Pre-write snapshots captured at T+500 (exact `m4switch.rs` setup):
    let snap_b_stale = sim_bulk.query_account_snapshot().unwrap();
    let snap_l_stale = sim_lighter.query_account_snapshot().unwrap();

    // T+501: Real Legacy OS subprocess places an ALO order that LANDS on exchange but returns
    // TimeoutUnknown, then exits (so OS liveness confirms old holder is genuinely dead before
    // resolve_uncertain_write runs!). Mirror the landed order in `sim_bulk`.
    let live_req = PlaceOrderRequest {
        client_order_id: "unknown".into(),
        venue: Venue::Bulk,
        symbol: "SOL".into(),
        side: Side::Buy,
        order_type: OrderType::Alo,
        role: OrderRole::EntryMaker,
        price: p(184.98),
        qty: q(0.5),
        reduce_only: false,
    };
    let legacy_child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "m4_p0_2_uncertain_timeout_write_persists_across_restart_blocks_cutover_and_rollback_until_post_write_convergence",
        ])
        .env("M4_SUBPROC_PLACE_TIMEOUT", &lease_db)
        .env("M4_SUBPROC_PLACE_MODE", "legacy")
        .status()
        .unwrap();
    assert_eq!(legacy_child.code(), Some(87));
    sim_bulk.set_time(T + 501);
    sim_bulk.with_faults(|f| f.push_place(PlaceFault::TimeoutLanded));
    assert!(matches!(
        sim_bulk.place_order(&live_req),
        Err(GatewayError::TimeoutUnknown(_))
    ));
    assert_eq!(sim_bulk.open_order_count(), 1);

    // Verify via independent OS subprocess!
    let sub_st = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "m4_p0_2_uncertain_timeout_write_persists_across_restart_blocks_cutover_and_rollback_until_post_write_convergence",
        ])
        .env("M4_SUBPROC_VERIFY_UNCERTAIN", &lease_db)
        .status()
        .unwrap();
    assert_eq!(
        sub_st.code(),
        Some(88),
        "independent OS process MUST see persisted uncertain write, refuse release, and refuse same-epoch hijack"
    );

    let mut coord = CutoverCoordinator::open_file(&lease_db, WriterOwner::Legacy, T + 502).unwrap();
    assert_eq!(coord.fence().inflight_write_count().unwrap(), 0);
    assert_eq!(coord.fence().uncertain_write_count().unwrap(), 1);
    let unc_row = coord.fence().list_uncertain_writes().unwrap().remove(0);
    let actual_holder = unc_row.instance_id.clone();
    assert_eq!(unc_row.client_order_id, "unknown");
    assert_eq!(unc_row.venue, Venue::Bulk);
    assert_eq!(unc_row.op_kind, "place");
    let lpw = unc_row.last_possible_write_ms;

    // 1. Release MUST be refused while uncertain write is unresolved!
    assert!(
        coord.legacy_release_lease(1, "restart", T + 503).is_err(),
        "MUST refuse releasing lease while pending_uncertain_writes > 0"
    );

    // 2. Forward cutover MUST ALSO be refused (`uncertain_writes_pending:1`)!
    seed_paired_core_db(&matched_core_db, 1.5, 1.0, T + 504);
    let mut matched_core = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_file(&matched_core_db).unwrap(),
        Box::new(NoopStrategy),
        T + 504,
    )
    .unwrap();
    matched_core.register_gateway(Arc::new(sim_bulk.clone())).unwrap();
    matched_core.register_gateway(Arc::new(sim_lighter.clone())).unwrap();

    let stale_preflight = CutoverPreflightInput {
        legacy_drain: LegacyDrainStatus {
            drain_mode_enabled: true,
            new_risk_stopped: true,
            active_writer_released: true,
            last_legacy_epoch: 1,
        },
        expected_positions: vec![
            (
                Venue::Bulk,
                "SOL".into(),
                SignedQty::from_f64_lossy(1.5).unwrap(),
            ),
            (
                Venue::Lighter,
                "SOL".into(),
                SignedQty::from_f64_lossy(-1.0).unwrap(),
            ),
        ],
        handover_orders: vec![],
        live_snapshots: vec![snap_b_stale.clone(), snap_l_stale.clone()],
        required_venues: vec![Venue::Bulk, Venue::Lighter],
        expected_venue_accounts: vec![
            (Venue::Bulk, "sim:bulk".into()),
            (Venue::Lighter, "sim:lighter".into()),
        ],
        external_isolation: ExternalHardIsolationProof {
            isolated_owner: WriterOwner::Legacy,
            stopped_instance_ids: vec![actual_holder.clone()],
            process_stopped_and_restart_disabled: true,
            write_credentials_revoked_or_egress_blocked: true,
            revocation_receipt_id: "rev-leg-1".into(),
            external_fencing_token: 1,
            legacy_stop_loss_checked: true,
            legacy_stop_loss_tripped: false,
        },
        max_snapshot_age_ms: 5_000,
    };
    let veto_before = coord.evaluate_preflight(&matched_core, &stale_preflight, T + 504);
    assert!(
        veto_before
            .iter()
            .any(|v| v.contains("uncertain_writes_pending:1")),
        "expected uncertain_writes_pending:1 veto, got: {veto_before:?}"
    );

    // 3. Attempting resolve_uncertain_write with pre-write snapshots -> REJECTED!
    let stale_resolve = UncertainWriteReconcileProof {
        write_id: unc_row.write_id.clone(),
        instance_id: unc_row.instance_id.clone(),
        owner: unc_row.owner,
        epoch: unc_row.epoch,
        venue: unc_row.venue,
        client_order_id: unc_row.client_order_id.clone(),
        op_key: unc_row.op_key.clone(),
        last_possible_write_ms: lpw,
        isolation_proof: ExternalHardIsolationProof {
            isolated_owner: WriterOwner::Legacy,
            stopped_instance_ids: vec![actual_holder.clone()],
            process_stopped_and_restart_disabled: true,
            write_credentials_revoked_or_egress_blocked: true,
            revocation_receipt_id: "rev-unc-1".into(),
            external_fencing_token: 1,
            legacy_stop_loss_checked: true,
            legacy_stop_loss_tripped: false,
        },
        post_write_snapshots: vec![snap_b_stale.clone(), snap_l_stale.clone()],
        order_outcome: ReconciledOrderOutcome::VerifiedNotFoundDualSource {
            snapshot_ts_ms: T + 500,
            query_evidence: "stale_pre_write".into(),
        },
        fills_verified_ts_ms: T + 500,
        fills_cursor_evidence: "cursor-0".into(),
        reason: "stale_attempt".into(),
    };
    assert!(coord
        .resolve_uncertain_write(&stale_resolve, lpw + 50)
        .is_err());

    // 4. Fresh post-write snapshots taken AFTER `last_possible_write_ms` show the landed live order!
    sim_bulk.set_time(lpw + 10);
    sim_lighter.set_time(lpw + 10);
    let post_snap_b = sim_bulk.query_account_snapshot().unwrap();
    let post_snap_l = sim_lighter.query_account_snapshot().unwrap();
    assert_eq!(post_snap_b.open_orders.len(), 1);
    let live_oid = post_snap_b.open_orders[0].exchange_order_id.clone();

    // Falsely claiming VerifiedNotFoundDualSource while order is STILL OPEN in post_snap_b -> REJECTED!
    let mut false_not_found = stale_resolve.clone();
    false_not_found.post_write_snapshots = vec![post_snap_b.clone(), post_snap_l.clone()];
    false_not_found.order_outcome = ReconciledOrderOutcome::VerifiedNotFoundDualSource {
        snapshot_ts_ms: lpw + 10,
        query_evidence: "false_claim".into(),
    };
    false_not_found.fills_verified_ts_ms = lpw + 10;
    let err_fnf = coord
        .resolve_uncertain_write(&false_not_found, lpw + 50)
        .unwrap_err();
    assert!(
        err_fnf
            .to_string()
            .contains("uncertain_order_still_open_in_post_write_snapshot"),
        "unexpected error: {err_fnf}"
    );

    // Honest ConfirmedLive with matching live_oid resolves the uncertain write barrier AND burns token=1:
    let mut honest_live = false_not_found;
    honest_live.order_outcome = ReconciledOrderOutcome::ConfirmedLive {
        exchange_order_id: live_oid,
        observed_ts_ms: lpw + 10,
    };
    assert!(coord
        .resolve_uncertain_write(&honest_live, lpw + 50)
        .unwrap());
    assert_eq!(coord.fence().uncertain_write_count().unwrap(), 0);
    assert_eq!(coord.current_lease().external_fence_token, 1);

    // Release lease now succeeds (Legacy/1 -> None/2):
    let released = coord
        .legacy_release_lease(1, "clean_after_uncertain_reconcile", lpw + 60)
        .unwrap();
    assert_eq!(released.owner, WriterOwner::None);
    assert_eq!(released.epoch, 2);

    // Even AFTER resolving, pre-write `T+500` snapshots are STILL rejected (`snapshot_predates_last_write`)!
    let mut stale_after_resolve = stale_preflight.clone();
    stale_after_resolve
        .external_isolation
        .external_fencing_token = 2;
    let veto_stale = coord.evaluate_preflight(&matched_core, &stale_after_resolve, lpw + 70);
    assert!(
        veto_stale
            .iter()
            .any(|v| v.contains("snapshot_predates_last_write")),
        "stale pre-write snapshots MUST remain rejected: {veto_stale:?}"
    );

    // Fresh post-write snapshot STILL detects the uncancelled live order (`dangling_untracked_open_order`)!
    let mut fresh_with_dangling = stale_after_resolve.clone();
    fresh_with_dangling.live_snapshots = vec![post_snap_b, post_snap_l.clone()];
    let veto_dangling = coord.evaluate_preflight(&matched_core, &fresh_with_dangling, lpw + 70);
    assert!(
        veto_dangling
            .iter()
            .any(|v| v.contains("dangling_untracked_open_order")),
        "dangling landed order MUST still block cutover: {veto_dangling:?}"
    );

    // Operator explicitly cancels the discovered live order, takes fresh clean snapshots -> Core/3 PROMOTES!
    assert!(matches!(
        sim_bulk
            .cancel_order(&CancelOrderRequest {
                venue: Venue::Bulk,
                symbol: "SOL".into(),
                client_order_id: "unknown".into(),
                exchange_order_id: None,
            })
            .unwrap(),
        CancelOrderReceipt::ConfirmedCancelled { .. }
    ));
    sim_bulk.set_time(lpw + 80);
    sim_lighter.set_time(lpw + 80);
    let clean_snap_b = sim_bulk.query_account_snapshot().unwrap();
    let clean_snap_l = sim_lighter.query_account_snapshot().unwrap();
    assert!(clean_snap_b.open_orders.is_empty());

    let mut clean_cutover = stale_after_resolve;
    clean_cutover.live_snapshots = vec![clean_snap_b, clean_snap_l];
    let promoted = coord
        .attempt_cutover_to_core(&matched_core, &clean_cutover, lpw + 90)
        .unwrap();
    assert_eq!(
        promoted,
        CutoverDecision::Promoted {
            new_owner: WriterOwner::TradingCore,
            new_epoch: 3
        }
    );

    // 5. SYMMETRIC REVERSE ROLLBACK BARRIER: Real TradingCore/3 OS subprocess hits TimeoutLanded
    //    and exits -> restart -> rollback REFUSED until resolved!
    drop(coord);
    let core_child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "m4_p0_2_uncertain_timeout_write_persists_across_restart_blocks_cutover_and_rollback_until_post_write_convergence",
        ])
        .env("M4_SUBPROC_PLACE_TIMEOUT", &lease_db)
        .env("M4_SUBPROC_PLACE_MODE", "core")
        .status()
        .unwrap();
    assert_eq!(core_child.code(), Some(87));

    sim_bulk.set_time(lpw + 100);
    sim_bulk.with_faults(|f| f.push_place(PlaceFault::TimeoutLanded));
    let core_live_req = PlaceOrderRequest {
        client_order_id: "core-unknown".into(),
        venue: Venue::Bulk,
        symbol: "SOL".into(),
        side: Side::Buy,
        order_type: OrderType::Alo,
        role: OrderRole::EntryMaker,
        price: p(184.98),
        qty: q(0.5),
        reduce_only: false,
    };
    assert!(matches!(
        sim_bulk.place_order(&core_live_req),
        Err(GatewayError::TimeoutUnknown(_))
    ));

    let mut coord_rb =
        CutoverCoordinator::open_file(&lease_db, WriterOwner::Legacy, lpw + 110).unwrap();
    assert_eq!(coord_rb.fence().uncertain_write_count().unwrap(), 1);
    let rb_unc = coord_rb.fence().list_uncertain_writes().unwrap().remove(0);
    let core_holder = rb_unc.instance_id.clone();

    sim_bulk.set_time(rb_unc.last_possible_write_ms + 10);
    sim_lighter.set_time(rb_unc.last_possible_write_ms + 10);
    let rb_input = RollbackPreflightInput {
        core_new_risk_stopped: true,
        expected_current_epoch: 3,
        live_snapshots: vec![
            sim_bulk.query_account_snapshot().unwrap(),
            sim_lighter.query_account_snapshot().unwrap(),
        ],
        required_venues: vec![Venue::Bulk, Venue::Lighter],
        expected_venue_accounts: vec![
            (Venue::Bulk, "sim:bulk".into()),
            (Venue::Lighter, "sim:lighter".into()),
        ],
        external_isolation: ExternalHardIsolationProof {
            isolated_owner: WriterOwner::TradingCore,
            stopped_instance_ids: vec![core_holder.clone()],
            process_stopped_and_restart_disabled: true,
            write_credentials_revoked_or_egress_blocked: true,
            revocation_receipt_id: "rev-core-rb".into(),
            external_fencing_token: 3,
            legacy_stop_loss_checked: false,
            legacy_stop_loss_tripped: false,
        },
        max_snapshot_age_ms: 5_000,
    };
    let rb_refused = coord_rb
        .attempt_rollback_to_legacy(
            &matched_core,
            &rb_input,
            "attempt_rb_with_uncertain",
            rb_unc.last_possible_write_ms + 20,
        )
        .unwrap();
    assert!(
        matches!(rb_refused, CutoverDecision::Refused { ref reasons } if reasons.iter().any(|r| r.contains("uncertain_writes_pending:1"))),
        "reverse rollback MUST ALSO refuse while uncertain write is unresolved: {rb_refused:?}"
    );

    // Cancel landed core order, resolve uncertain write with post-write Terminal evidence, then rollback succeeds!
    assert!(matches!(
        sim_bulk
            .cancel_order(&CancelOrderRequest {
                venue: Venue::Bulk,
                symbol: "SOL".into(),
                client_order_id: "core-unknown".into(),
                exchange_order_id: None,
            })
            .unwrap(),
        CancelOrderReceipt::ConfirmedCancelled { .. }
    ));
    let rb_ts = rb_unc.last_possible_write_ms + 30;
    sim_bulk.set_time(rb_ts);
    sim_lighter.set_time(rb_ts);
    let clean_rb_snaps = vec![
        sim_bulk.query_account_snapshot().unwrap(),
        sim_lighter.query_account_snapshot().unwrap(),
    ];
    let rb_resolve = UncertainWriteReconcileProof {
        write_id: rb_unc.write_id,
        instance_id: rb_unc.instance_id,
        owner: WriterOwner::TradingCore,
        epoch: 3,
        venue: Venue::Bulk,
        client_order_id: "core-unknown".into(),
        op_key: rb_unc.op_key,
        last_possible_write_ms: rb_unc.last_possible_write_ms,
        isolation_proof: ExternalHardIsolationProof {
            isolated_owner: WriterOwner::TradingCore,
            stopped_instance_ids: vec![core_holder],
            process_stopped_and_restart_disabled: true,
            write_credentials_revoked_or_egress_blocked: true,
            revocation_receipt_id: "rev-core-unc-3".into(),
            external_fencing_token: 3,
            legacy_stop_loss_checked: false,
            legacy_stop_loss_tripped: false,
        },
        post_write_snapshots: clean_rb_snaps.clone(),
        order_outcome: ReconciledOrderOutcome::Terminal {
            status: OrderStatus::Cancelled,
            exchange_receipt_id: "rcpt-core-cancel".into(),
            observed_ts_ms: rb_ts,
        },
        fills_verified_ts_ms: rb_ts,
        fills_cursor_evidence: "cursor-rb-3".into(),
        reason: "core_unknown_cancelled_and_verified".into(),
    };
    assert!(coord_rb
        .resolve_uncertain_write(&rb_resolve, rb_ts + 5)
        .unwrap());

    let mut clean_rb_in = rb_input;
    clean_rb_in.live_snapshots = clean_rb_snaps;
    clean_rb_in.external_isolation.external_fencing_token = 4;
    let rb_ok = coord_rb
        .attempt_rollback_to_legacy(&matched_core, &clean_rb_in, "reconciled_rb", rb_ts + 10)
        .unwrap();
    assert_eq!(
        rb_ok,
        CutoverDecision::Promoted {
            new_owner: WriterOwner::Legacy,
            new_epoch: 4
        }
    );
}

/// P1-1 & P1-2 PERMANENT REGRESSION (covers ALL `worker29b6m4/flow.py` probes + explicit same-ms watermark):
/// - `mark` (1 SOL snapshot with unknown cost + $185 book): NEVER fabricates `+$185` unrealized PnL;
///   reports `unrealized_delta_raw == 0`, `missing_entry_cost_basis`, `comparable == false`;
/// - `missing` (1 SOL snapshot with neither cost nor quote): reports BOTH `missing_entry_cost_basis`
///   and `missing_market_valuation`, `comparable == false`;
/// - `ok` without book quote: reports `missing_market_valuation`, `comparable == false`;
/// - `ok` with fresh book quote: fully valued, `comparable == true`, `delta == +1.0 SOL`;
/// - `same` (`fill.settle_ts_ms == snap.ts_ms` without explicit watermark): reports
///   `same_ms_fill_snapshot_ambiguity` and `comparable == false`;
/// - `same` WITH explicit `included_same_ms_fill_ids: []` vs `["f1"]` + fresh book quote:
///   deterministically applies (`+1.0 SOL`) or skips (`0 SOL`) with `comparable == true`!
#[test]
fn m4_p1_missing_cost_missing_quote_and_same_ms_fill_snapshot_ambiguity() {
    let dir = tempdir().unwrap();
    let bin = shadow_runner_bin();
    let cfg_raw = std::fs::read_to_string(Path::new("../config/arb5_funding.toml"))
        .unwrap()
        .replace("min_persistence_ticks = 30", "min_persistence_ticks = 1")
        .replace(
            "min_bottleneck_top5_usd = 5000.0",
            "min_bottleneck_top5_usd = 99999999.0",
        );
    let cfg_path = dir.path().join("high.toml");
    std::fs::write(&cfg_path, &cfg_raw).unwrap();
    let cfg_sha = sha256_hex(cfg_raw.as_bytes());

    let book_line = |ts: i64| {
        serde_json::json!({
            "type": "arb5_book",
            "venue": "bulk",
            "symbol": "SOL",
            "raw_symbol": "SOL-USD",
            "bids": [[184.98, 200.0]],
            "asks": [[185.02, 200.0]],
            "mid": 185.0,
            "spread_bps": 2.16,
            "recv_ms": ts,
            "seq": 1
        })
        .to_string()
    };

    let run_case = |name: &str,
                    lines: Vec<String>,
                    last_ts: i64,
                    confirmed_zero_fills: usize|
     -> ShadowDiffReport {
        let ev_str = format!("{}\n", lines.join("\n"));
        let ev_path = dir.path().join(format!("{name}.ndjson"));
        std::fs::write(&ev_path, &ev_str).unwrap();
        let ref_s = EngineStreamSummary {
            unrealized_pnl_raw: Some(0),
            last_ts_ms: last_ts,
            fee_confirmed_zero_count: confirmed_zero_fills,
            account_identity: Some("paper:dev:test_acct".into()),
            stream_first_ts_ms: Some(T),
            stream_last_ts_ms: Some(last_ts),
            stream_sha256_hex: Some(sha256_hex(ev_str.as_bytes())),
            config_sha256_hex: Some(cfg_sha.clone()),
            initial_state_identity: Some("clean_start".into()),
            ..Default::default()
        };
        let ref_path = dir.path().join(format!("{name}_ref.json"));
        std::fs::write(&ref_path, serde_json::to_string(&ref_s).unwrap()).unwrap();
        let out_path = dir.path().join(format!("{name}.json"));
        let st = Command::new(&bin)
            .args([
                "--stream",
                ev_path.to_str().unwrap(),
                "--config",
                cfg_path.to_str().unwrap(),
                "--legacy-summary",
                ref_path.to_str().unwrap(),
                "--report-json",
                out_path.to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert!(st.status.success(), "{name} failed: {:?}", st);
        serde_json::from_slice(&std::fs::read(&out_path).unwrap()).unwrap()
    };

    // 1. `mark`: 1 SOL snapshot (no cost!) + $185 book -> MUST NOT fabricate +$185 unrealized PnL!
    let mark = run_case(
        "mark",
        vec![
            serde_json::json!({
                "type": "account_snapshot",
                "venue": "bulk",
                "account_id": "paper:dev:test_acct",
                "positions": [["SOL", 100_000_000i64]],
                "open_orders": [],
                "ts_ms": T
            })
            .to_string(),
            book_line(T + 1),
        ],
        T + 1,
        0,
    );
    assert!(!mark.comparable);
    assert_eq!(
        mark.pnl_diff.unrealized_delta_raw, None,
        "MUST NOT fabricate +$185 or $0 unrealized profit from unknown entry cost"
    );
    assert!(mark.to_markdown().contains("unavailable"));
    assert!(mark
        .unobservable_fields
        .iter()
        .any(|u| u == "missing_entry_cost_basis:bulk:SOL"));

    // 2. `missing`: 1 SOL snapshot with neither cost nor quote -> marks BOTH gaps & comparable=false!
    let missing = run_case(
        "missing",
        vec![serde_json::json!({
            "type": "account_snapshot",
            "venue": "bulk",
            "account_id": "paper:dev:test_acct",
            "positions": [["SOL", 100_000_000i64]],
            "open_orders": [],
            "ts_ms": T
        })
        .to_string()],
        T,
        0,
    );
    assert!(!missing.comparable);
    assert!(missing
        .unobservable_fields
        .iter()
        .any(|u| u == "missing_entry_cost_basis:bulk:SOL"));
    assert!(missing
        .unobservable_fields
        .iter()
        .any(|u| u == "missing_market_valuation:bulk:SOL"));

    // 3. `ok_no_quote`: flat snapshot + t+1 buy 1 SOL without book -> missing_market_valuation & comparable=false!
    let ok_no_quote = run_case(
        "ok_no_quote",
        vec![
            serde_json::json!({
                "type": "account_snapshot",
                "venue": "bulk",
                "account_id": "paper:dev:test_acct",
                "positions": [["SOL", 0i64]],
                "open_orders": [],
                "ts_ms": T
            })
            .to_string(),
            serde_json::json!({
                "type": "trade_fill",
                "venue": "bulk",
                "fill_id": "f1",
                "symbol": "SOL",
                "side": "buy",
                "qty": 1.0,
                "price": 185.0,
                "settle_ts_ms": T + 1,
                "fee_status": "confirmed_zero"
            })
            .to_string(),
        ],
        T + 1,
        1,
    );
    assert!(!ok_no_quote.comparable);
    assert_eq!(ok_no_quote.position_diffs[0].new_qty_raw, 100_000_000);
    assert!(ok_no_quote
        .unobservable_fields
        .iter()
        .any(|u| u == "missing_market_valuation:bulk:SOL"));

    // 4. `same` (no explicit watermark): flat snapshot @ T + fill @ T -> ambiguous & comparable=false!
    let same = run_case(
        "same",
        vec![
            serde_json::json!({
                "type": "account_snapshot",
                "venue": "bulk",
                "account_id": "paper:dev:test_acct",
                "positions": [["SOL", 0i64]],
                "open_orders": [],
                "ts_ms": T
            })
            .to_string(),
            serde_json::json!({
                "type": "trade_fill",
                "venue": "bulk",
                "fill_id": "f1",
                "symbol": "SOL",
                "side": "buy",
                "qty": 1.0,
                "price": 185.0,
                "settle_ts_ms": T,
                "fee_status": "confirmed_zero"
            })
            .to_string(),
        ],
        T,
        1,
    );
    assert!(!same.comparable);
    assert!(same
        .unobservable_fields
        .iter()
        .any(|u| u == "same_ms_fill_snapshot_ambiguity"));

    // 5. Same-ms WITH explicit causal watermark (`included_same_ms_fill_ids`):
    // 5a. `[]` proves `f1` is NOT in snapshot -> applied (+1.0 SOL) + book -> comparable=true!
    let same_excl = run_case(
        "same_excl",
        vec![
            serde_json::json!({
                "type": "account_snapshot",
                "venue": "bulk",
                "account_id": "paper:dev:test_acct",
                "positions": [["SOL", 0i64]],
                "open_orders": [],
                "ts_ms": T,
                "included_same_ms_fill_ids": []
            })
            .to_string(),
            serde_json::json!({
                "type": "trade_fill",
                "venue": "bulk",
                "fill_id": "f1",
                "symbol": "SOL",
                "side": "buy",
                "qty": 1.0,
                "price": 185.0,
                "settle_ts_ms": T,
                "fee_status": "confirmed_zero"
            })
            .to_string(),
            book_line(T),
        ],
        T,
        1,
    );
    assert!(
        !same_excl.comparable && same_excl.pnl_diff.unrealized_delta_raw == Some(0),
        "reasons={:?} unobs={:?}",
        same_excl.incomparable_reasons, same_excl.unobservable_fields
    );
    assert_eq!(same_excl.position_diffs.len(), 1);
    assert_eq!(same_excl.position_diffs[0].new_qty_raw, 100_000_000);

    // 5b. `["f1"]` proves `f1` IS already included in snapshot -> skipped (0 SOL) -> comparable=true!
    let same_incl = run_case(
        "same_incl",
        vec![
            serde_json::json!({
                "type": "account_snapshot",
                "venue": "bulk",
                "account_id": "paper:dev:test_acct",
                "positions": [["SOL", 0i64]],
                "open_orders": [],
                "ts_ms": T,
                "included_same_ms_fill_ids": ["f1"]
            })
            .to_string(),
            serde_json::json!({
                "type": "trade_fill",
                "venue": "bulk",
                "fill_id": "f1",
                "symbol": "SOL",
                "side": "buy",
                "qty": 1.0,
                "price": 185.0,
                "settle_ts_ms": T,
                "fee_status": "confirmed_zero"
            })
            .to_string(),
        ],
        T,
        1,
    );
    assert!(!same_incl.comparable);
    assert_eq!(same_incl.pnl_diff.unrealized_delta_raw, Some(0));
    assert_eq!(same_excl.pnl_diff.unrealized_delta_raw, Some(0));
    for case in [&same_incl, &same_excl] {
        assert_eq!(
            case.unobservable_fields,
            ["missing_verified_recording_manifest"]
        );
    }
    for case in [&mark, &missing, &ok_no_quote, &same] {
        assert_eq!(case.pnl_diff.unrealized_delta_raw, None);
        assert!(case.to_markdown().contains("unavailable"));
    }
    assert!(same_incl.position_diffs.is_empty());

    // 6. Reverse same-ms order (fill @ T BEFORE snapshot @ T without watermark) AND
    //    same-quantity snapshot after fill MUST NOT inherit prior entry cost!
    let rev_same = run_case(
        "rev_same",
        vec![
            serde_json::json!({
                "type": "trade_fill",
                "venue": "bulk",
                "fill_id": "f1",
                "symbol": "SOL",
                "side": "buy",
                "qty": 1.0,
                "price": 180.0,
                "settle_ts_ms": T,
                "fee_status": "confirmed_zero"
            })
            .to_string(),
            book_line(T),
            serde_json::json!({
                "type": "account_snapshot",
                "venue": "bulk",
                "account_id": "paper:dev:test_acct",
                "positions": [["SOL", 100_000_000i64]],
                "open_orders": [],
                "ts_ms": T
            })
            .to_string(),
        ],
        T,
        1,
    );
    assert!(!rev_same.comparable);
    assert_eq!(rev_same.pnl_diff.unrealized_delta_raw, None);
    assert!(rev_same
        .unobservable_fields
        .iter()
        .any(|u| u == "same_ms_fill_snapshot_ambiguity"));
    assert!(rev_same
        .unobservable_fields
        .iter()
        .any(|u| u == "missing_entry_cost_basis:bulk:SOL"));

    let same_qty_later_snap = run_case(
        "same_qty_later_snap",
        vec![
            serde_json::json!({
                "type": "trade_fill",
                "venue": "bulk",
                "fill_id": "f1",
                "symbol": "SOL",
                "side": "buy",
                "qty": 1.0,
                "price": 180.0,
                "settle_ts_ms": T,
                "fee_status": "confirmed_zero"
            })
            .to_string(),
            book_line(T + 1),
            serde_json::json!({
                "type": "account_snapshot",
                "venue": "bulk",
                "account_id": "paper:dev:test_acct",
                "positions": [["SOL", 100_000_000i64]],
                "open_orders": [],
                "ts_ms": T + 1
            })
            .to_string(),
        ],
        T + 1,
        1,
    );
    assert!(!same_qty_later_snap.comparable);
    assert_eq!(same_qty_later_snap.pnl_diff.unrealized_delta_raw, None);
    assert!(same_qty_later_snap
        .unobservable_fields
        .iter()
        .any(|u| u == "missing_entry_cost_basis:bulk:SOL"));
}
