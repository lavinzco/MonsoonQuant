//! Regression tests covering all 26 findings from audit `51905623-fe16-4188-a887-c725e33fc3ef`
//! (`audit-51905623.md`, commit `7394e612e04aeb4642972dcdb82b9ee29afd4d7b`).

use smallvec::smallvec;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tempfile::tempdir;
use trading_core::cutover::{
    CutoverCoordinator, ExternalHardIsolationProof, FencedGateway,
    InflightWriteReconcileProof, ReconciledOrderOutcome, RollbackPreflightInput, WriterOwner,
};
use trading_core::engine::{EngineConfig, TradingEngine};
use trading_core::fixed::{Bps, Price, Qty, Rate, SignedQty, Usd};
use trading_core::market::{MarketConfig, MarketState};
use trading_core::model::{
    AccountSnapshot, AssetCategory, BookLevel, BookSnapshot, CancelOrderReceipt,
    CancelOrderRequest, CoreEvent, FeeStatus, FillPage, FillRecord, FundingSettlement,
    FundingSnapshot, GatewayError, OrderQueryReceipt, OrderQueryRequest, OrderReport, OrderRole,
    OrderStatus, OrderType, PairExecutionMode, PlaceOrderReceipt, PlaceOrderRequest,
    ProtectiveReduceProof, Side, StrategyIntent, Venue, VenueAccountCapability, VenueGateway,
};
use trading_core::oms::{PairPosition, PairState, SingleWriterOms};
use trading_core::risk::{MarginGuardLevel, RiskConfig, RiskDecision, RiskManager};
use trading_core::sim::{PlaceFault, SimExchange, SnapshotFault};
use trading_core::storage::{AtomicWriteBatch, Storage};
use trading_core::strategies::funding_arb::{
    is_us_rth_utc, FundingArbConfig, FundingArbStrategy,
};
use trading_core::strategies::{EvidenceStatus, Strategy, StrategyContext, StrategyMetadata};

const T: i64 = 1_700_000_000_000;

fn q(x: f64) -> Qty {
    Qty::from_f64_lossy(x).unwrap()
}
fn p(x: f64) -> Price {
    Price::from_f64_lossy(x).unwrap()
}

struct NoopStrategy;
impl Strategy for NoopStrategy {
    fn metadata(&self) -> StrategyMetadata {
        StrategyMetadata {
            id: "noop",
            version: "1.0.0",
            evidence_status: EvidenceStatus::ReferenceExample,
            edge_hypothesis: "noop test harness",
            min_live_trades_required: 50,
            evidence_bundle: None,
        }
    }
    fn on_tick(&mut self, _ctx: &StrategyContext<'_>, _out: &mut Vec<StrategyIntent>) {}
}

struct DemoOpen {
    qty: f64,
    target_notional: f64,
}
impl Default for DemoOpen {
    fn default() -> Self {
        Self {
            qty: 1.0,
            target_notional: 185.0,
        }
    }
}
impl Strategy for DemoOpen {
    fn metadata(&self) -> StrategyMetadata {
        StrategyMetadata {
            id: "proof",
            version: "1.0.0",
            evidence_status: EvidenceStatus::ReferenceExample,
            edge_hypothesis: "proof harness",
            min_live_trades_required: 50,
            evidence_bundle: None,
        }
    }
    fn on_tick(&mut self, c: &StrategyContext<'_>, v: &mut Vec<StrategyIntent>) {
        if c.oms.positions().is_empty() {
            v.push(StrategyIntent::OpenPair {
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
                qty: q(self.qty),
                maker_limit_px: p(184.98),
                taker_limit_px: p(184.90),
                target_notional: Usd::from_f64_lossy(self.target_notional).unwrap(),
                entry_basis_bps: Bps::ZERO,
                reason: "proof_open".into(),
            });
        }
    }
}

fn seed_with_mid(
    e: &mut TradingEngine,
    a: &SimExchange,
    b: &SimExchange,
    mid: f64,
    k: i64,
    bulk_step: f64,
    lighter_step: f64,
) {
    let bid = p(mid - 0.02);
    let ask = p(mid + 0.02);
    let ts = T + k * 1_000;
    for ex in [a, b] {
        ex.set_book("SOL", bid, ask, Qty::from_int(500).unwrap());
    }
    for (v, step) in [(Venue::Bulk, bulk_step), (Venue::Lighter, lighter_step)] {
        e.on_event(CoreEvent::Funding(FundingSnapshot {
            venue: v,
            symbol: "SOL".into(),
            category: AssetCategory::Crypto,
            rate_1h: Rate::ZERO,
            mark_px: p(mid),
            index_px: p(mid),
            tick_size: p(0.01),
            step_size: q(step),
            min_qty: q(step),
            min_notional: Usd::from_dollars(10),
            recv_ms: ts,
            seq: (k + 1) as u64,
        }))
        .unwrap();
        e.on_event(CoreEvent::Book(BookSnapshot {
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
            recv_ms: ts,
            seq: (k + 1) as u64,
        }))
        .unwrap();
    }
}

fn seed(e: &mut TradingEngine, a: &SimExchange, b: &SimExchange, k: i64) {
    seed_with_mid(e, a, b, 185.0, k, 0.1, 0.1);
}

fn setup_demo(cfg: EngineConfig, strat: Box<dyn Strategy>) -> (TradingEngine, SimExchange, SimExchange) {
    let mut e = TradingEngine::recover(cfg, Storage::open_in_memory().unwrap(), strat, T).unwrap();
    let a = SimExchange::new(Venue::Bulk, Bps::from_int(1), Bps::from_int(3));
    let b = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    e.register_gateway(Arc::new(a.clone())).unwrap();
    e.register_gateway(Arc::new(b.clone())).unwrap();
    seed(&mut e, &a, &b, 0);
    (e, a, b)
}

// ============================================================================
// Finding #1 (High): Disputed fee re-report on tracked trade must not abort ticks
// ============================================================================
#[test]
fn f01_fee_rereport_on_tracked_trade_must_not_abort_ticks() {
    let (mut e, a, b) = setup_demo(EngineConfig::default(), Box::new(DemoOpen::default()));
    seed(&mut e, &a, &b, 1);
    e.on_tick(T + 1_000).unwrap();
    let cid = a.placed_requests()[0].client_order_id.clone();
    a.trigger_fill(&cid, q(1.0), p(184.98), true);
    for k in 2..4 {
        seed(&mut e, &a, &b, k);
        e.on_tick(T + k * 1_000).unwrap();
    }
    let pos = e.oms.position("p").unwrap();
    assert_eq!((pos.long_qty, pos.short_qty), (q(1.0), q(1.0)));

    let mut again = e.oms.order(&cid).unwrap().trade_observations[0].clone();
    again.fee_status = FeeStatus::Reported(again.fee_status.fee_usd_or_zero() + Usd::from_cents(1));
    a.push_external_fill(again);

    for k in 4..9 {
        seed(&mut e, &a, &b, k);
        let r = e.on_tick(T + k * 1_000);
        assert!(
            r.is_ok(),
            "tick {k} must not abort on disputed trade fee: {:?}",
            r.err()
        );
    }
    assert!(
        e.oms
            .reconcile_locks()
            .keys()
            .any(|k| k.starts_with("fee_conflict:disputed:")),
        "disputed fee lock must still be persisted for operator review"
    );
}

// ============================================================================
// Finding #2 (High): Unrelated venue lock & hedge-venue snapshot failure must
// not leave a filled maker leg naked indefinitely
// ============================================================================
#[test]
fn f02_unrelated_venue_lock_and_hedge_snapshot_failure_do_not_leave_leg_naked() {
    // Case A: unrelated third venue (Ondo) holds a manual position -> pos_mismatch:ondo:XYZ.
    let (mut e, a, b) = setup_demo(EngineConfig::default(), Box::new(DemoOpen::default()));
    let c = SimExchange::new(Venue::Ondo, Bps::ZERO, Bps::ZERO);
    e.register_gateway(Arc::new(c.clone())).unwrap();
    seed(&mut e, &a, &b, 1);
    e.on_tick(T + 1_000).unwrap();
    let cid = a.placed_requests()[0].client_order_id.clone();
    c.set_position("XYZ", SignedQty::from_raw(100_000_000));
    a.trigger_fill(&cid, q(1.0), p(184.98), true);
    for k in 2..17 {
        seed(&mut e, &a, &b, k);
        e.on_tick(T + k * 1_000).unwrap();
    }
    let pos = e.oms.position("p").unwrap();
    assert_eq!(
        pos.long_qty, pos.short_qty,
        "filled leg must be hedged or flattened despite unrelated Ondo lock"
    );

    // Case B: pair's own hedge venue (Lighter) account snapshot endpoint keeps failing ->
    // cannot hedge on Lighter, so unhedged_timeout_ms MUST flatten the filled Bulk leg!
    let (mut e2, a2, b2) = setup_demo(EngineConfig::default(), Box::new(DemoOpen::default()));
    seed(&mut e2, &a2, &b2, 1);
    e2.on_tick(T + 1_000).unwrap();
    let cid2 = a2.placed_requests()[0].client_order_id.clone();
    a2.trigger_fill(&cid2, q(1.0), p(184.98), true);
    for k in 2..15 {
        b2.with_faults(|f| {
            f.push_snapshot(SnapshotFault::Fail("rest outage".into()));
            f.push_snapshot(SnapshotFault::Fail("rest outage".into()));
        });
        seed(&mut e2, &a2, &b2, k);
        e2.on_tick(T + k * 1_000).unwrap();
    }
    let pos2 = e2.oms.position("p").unwrap();
    assert_eq!(
        (pos2.long_qty, pos2.short_qty),
        (Qty::ZERO, Qty::ZERO),
        "filled Bulk leg must be reduce-only flattened after unhedged_timeout_ms when Lighter snapshots fail"
    );
}

// ============================================================================
// Finding #3 (Medium): Urgent reduce-only IOC closes succeed on maker-only venues
// ============================================================================
#[test]
fn f03_urgent_stop_loss_closes_both_legs_on_maker_only_venue() {
    let mut cfg = EngineConfig::default();
    let maker_only = VenueAccountCapability {
        allow_passive_maker: true,
        allow_passive_reduce_maker: true,
        allow_taker: false,
        order_latency_ms: 0,
    };
    cfg.risk.venue_capabilities.set(Venue::Bulk, maker_only);
    cfg.ems.venue_capabilities.set(Venue::Bulk, maker_only);

    let (mut e, a, b) = setup_demo(cfg, Box::new(DemoOpen::default()));
    seed(&mut e, &a, &b, 1);
    e.on_tick(T + 1_000).unwrap();
    let cid = a.placed_requests()[0].client_order_id.clone();
    a.trigger_fill(&cid, q(1.0), p(184.98), true);
    for k in 2..4 {
        seed(&mut e, &a, &b, k);
        e.on_tick(T + k * 1_000).unwrap();
    }
    assert_eq!(e.oms.position("p").unwrap().state, PairState::PairedActive);

    e.on_event(CoreEvent::FundingSettlement(FundingSettlement {
        environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
        account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
        venue: Venue::Bulk,
        settlement_id: "f1".into(),
        pair_id: None,
        symbol: "SOL".into(),
        amount_usd: Usd::from_dollars(-200),
        settle_ts_ms: T + 3_500,
    }))
    .unwrap();

    for k in 4..10 {
        seed(&mut e, &a, &b, k);
        e.on_tick(T + k * 1_000)
            .expect("urgent reduce-only close on maker-only venue must not error");
    }
    assert!(e.risk.is_halted());
    assert_eq!(e.oms.position("p").unwrap().state, PairState::Flat);
    assert!(a.placed_requests().iter().any(|r| r.reduce_only));
    assert!(b.placed_requests().iter().any(|r| r.reduce_only));
}

// ============================================================================
// Finding #4 (Medium): ScaleIn hedges use live book + slippage, not stale opening limit
// ============================================================================
#[test]
fn f04_scale_in_hedge_does_not_reuse_stale_opening_limit_px() {
    let (mut e, a, b) = setup_demo(
        EngineConfig::default(),
        Box::new(DemoOpen {
            qty: 1.0,
            target_notional: 450.0,
        }),
    );
    seed(&mut e, &a, &b, 1);
    e.on_tick(T + 1_000).unwrap();
    let cid = a.placed_requests()[0].client_order_id.clone();
    a.trigger_fill(&cid, q(1.0), p(184.98), true);
    for k in 2..4 {
        seed(&mut e, &a, &b, k);
        e.on_tick(T + k * 1_000).unwrap();
    }
    let pos = e.oms.position("p").unwrap();
    assert_eq!(pos.state, PairState::PairedActive);
    assert!(
        pos.pending_hedge_limit_px.is_none(),
        "opening pending_hedge_limit_px must clear once pair is balanced"
    );

    // Drift market down to 184.00 cleanly
    for (idx, mid) in [184.70, 184.40, 184.20, 184.00].iter().enumerate() {
        let k = 4 + idx as i64;
        seed_with_mid(&mut e, &a, &b, *mid, k, 0.1, 0.1);
        e.on_tick(T + k * 1_000).unwrap();
    }
    let k_scale = 8;
    seed_with_mid(&mut e, &a, &b, 184.00, k_scale, 0.1, 0.1);
    e.ems
        .execute_scale_in(
            &mut e.oms,
            &e.market,
            "p".into(),
            Venue::Bulk,
            "SOL".into(),
            Side::Buy,
            q(1.0),
            p(183.98),
            false,
            T + k_scale * 1_000,
        )
        .unwrap();
    let scale_cid = a.placed_requests().last().unwrap().client_order_id.clone();
    a.trigger_fill(&scale_cid, q(1.0), p(183.98), true);
    for k in 9..13 {
        seed_with_mid(&mut e, &a, &b, 184.00, k, 0.1, 0.1);
        e.on_tick(T + k * 1_000).unwrap();
    }
    let pos2 = e.oms.position("p").unwrap();
    assert_eq!(
        (pos2.long_qty, pos2.short_qty),
        (q(2.0), q(2.0)),
        "scale-in slice must hedge at live book pricing and stay 2/2"
    );
    assert_eq!(pos2.state, PairState::PairedActive);
}

// ============================================================================
// Finding #5 (Medium): Unhedgeable sub-step residual trims on exposed venue
// instead of flattening the entire hedged pair
// ============================================================================
#[test]
fn f05_sub_step_residual_trimmed_on_exposed_venue_preserving_hedged_pair() {
    let (mut e, a, b) = setup_demo(EngineConfig::default(), Box::new(DemoOpen::default()));
    seed_with_mid(&mut e, &a, &b, 185.0, 0, 0.01, 0.1);
    seed_with_mid(&mut e, &a, &b, 185.0, 1, 0.01, 0.1);
    e.on_tick(T + 1_000).unwrap();
    let cid = a.placed_requests()[0].client_order_id.clone();
    a.trigger_fill(&cid, q(0.57), p(184.98), true);

    for k in 2..12 {
        seed_with_mid(&mut e, &a, &b, 185.0, k, 0.01, 0.1);
        e.on_tick(T + k * 1_000).unwrap();
    }
    let pos = e.oms.position("p").unwrap();
    assert_eq!(
        (pos.long_qty, pos.short_qty),
        (q(0.50), q(0.50)),
        "0.07 residual must be trimmed on Bulk while preserving hedged 0.5/0.5 position"
    );
    assert_eq!(pos.state, PairState::PairedActive);
}

// ============================================================================
// Finding #6 (Medium): Confirmed pending_hedge_qty is hedged even if price drift
// nudges notional above max_unhedged_usd
// ============================================================================
#[test]
fn f06_confirmed_fill_not_refused_hedge_on_small_upward_drift() {
    let (mut e, a, b) = setup_demo(
        EngineConfig::default(),
        Box::new(DemoOpen {
            qty: 2.7,
            target_notional: 499.5,
        }),
    );
    seed(&mut e, &a, &b, 1);
    e.on_tick(T + 1_000).unwrap();
    let cid = a.placed_requests()[0].client_order_id.clone();
    a.trigger_fill(&cid, q(2.7), p(184.98), true);

    // Market drifts +16 bps to 185.30 (2.7 * 185.30 = $500.31 > $500 max_unhedged_usd)
    for k in 2..5 {
        seed_with_mid(&mut e, &a, &b, 185.30, k, 0.1, 0.1);
        e.on_tick(T + k * 1_000).unwrap();
    }
    let pos = e.oms.position("p").unwrap();
    assert_eq!(
        (pos.long_qty, pos.short_qty),
        (q(2.7), q(2.7)),
        "confirmed filled leg must still be hedged on Lighter instead of held naked"
    );
    assert_eq!(b.placed_requests().len(), 1);
}

// ============================================================================
// Finding #7 (Medium): 1-hour Retry-After does not strand reduce-only close leg
// ============================================================================
#[test]
fn f07_long_retry_after_does_not_strand_protective_reduce_close() {
    let (mut e, a, b) = setup_demo(EngineConfig::default(), Box::new(DemoOpen::default()));
    seed(&mut e, &a, &b, 1);
    e.on_tick(T + 1_000).unwrap();
    let cid = a.placed_requests()[0].client_order_id.clone();
    a.trigger_fill(&cid, q(1.0), p(184.98), true);
    for k in 2..4 {
        seed(&mut e, &a, &b, k);
        e.on_tick(T + k * 1_000).unwrap();
    }
    assert_eq!(e.oms.position("p").unwrap().state, PairState::PairedActive);

    b.with_faults(|f| f.push_place(PlaceFault::RateLimited(3_600_000)));
    e.on_event(CoreEvent::FundingSettlement(FundingSettlement {
        environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
        account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
        venue: Venue::Bulk,
        settlement_id: "f1".into(),
        pair_id: None,
        symbol: "SOL".into(),
        amount_usd: Usd::from_dollars(-200),
        settle_ts_ms: T + 3_500,
    }))
    .unwrap();

    for k in 4..10 {
        seed(&mut e, &a, &b, k);
        e.on_tick(T + k * 1_000).unwrap();
    }
    assert!(e.risk.is_halted());
    assert_eq!(
        e.oms.position("p").unwrap().state,
        PairState::Flat,
        "both legs must close within seconds despite 1-hour Retry-After on Lighter"
    );
}

// ============================================================================
// Finding #8 (Medium): Deposit/withdrawal transfer tracking across all orderings
// ============================================================================
#[test]
fn f08_collateral_transfer_orderings_never_false_escalate_margin_guard() {
    let v = Venue::Bulk;

    // (a) Deposit observed in snapshot, THEN recorded -> Normal (no double count!)
    let mut r1 = RiskManager::new(RiskConfig::default(), None);
    assert_eq!(
        r1.update_venue_margin(v, Usd::from_dollars(10_000), Usd::from_dollars(10_000), 1_000),
        MarginGuardLevel::Normal
    );
    assert_eq!(
        r1.update_venue_margin(v, Usd::from_dollars(60_000), Usd::from_dollars(60_000), 2_000),
        MarginGuardLevel::Normal
    );
    r1.record_venue_collateral_transfer(v, Usd::from_dollars(50_000), 3_000);
    assert_eq!(
        r1.update_venue_margin(v, Usd::from_dollars(60_000), Usd::from_dollars(60_000), 4_000),
        MarginGuardLevel::Normal
    );

    // (b) Deposit recorded first, THEN pre-deposit snapshot, THEN post-deposit snapshot -> Normal
    let mut r2 = RiskManager::new(RiskConfig::default(), None);
    assert_eq!(
        r2.update_venue_margin(v, Usd::from_dollars(1_000), Usd::from_dollars(1_000), 1_000),
        MarginGuardLevel::Normal
    );
    r2.record_venue_collateral_transfer(v, Usd::from_dollars(2_000), 2_000);
    assert_eq!(
        r2.update_venue_margin(v, Usd::from_dollars(1_000), Usd::from_dollars(1_000), 3_000),
        MarginGuardLevel::Normal
    );
    assert_eq!(
        r2.update_venue_margin(v, Usd::from_dollars(3_000), Usd::from_dollars(3_000), 4_000),
        MarginGuardLevel::Normal
    );

    // (c) Withdrawal recorded first, THEN pre-withdrawal snapshot, THEN post-withdrawal snapshot -> Normal
    let mut r3 = RiskManager::new(RiskConfig::default(), None);
    assert_eq!(
        r3.update_venue_margin(v, Usd::from_dollars(1_000), Usd::from_dollars(1_000), 1_000),
        MarginGuardLevel::Normal
    );
    r3.record_venue_collateral_transfer(v, Usd::from_dollars(-700), 2_000);
    assert_eq!(
        r3.update_venue_margin(v, Usd::from_dollars(1_000), Usd::from_dollars(1_000), 3_000),
        MarginGuardLevel::Normal
    );
    assert_eq!(
        r3.update_venue_margin(v, Usd::from_dollars(300), Usd::from_dollars(300), 4_000),
        MarginGuardLevel::Normal
    );

    // (d) Real loss with no transfer still escalates to L2 / L3!
    let mut r4 = RiskManager::new(RiskConfig::default(), None);
    assert_eq!(
        r4.update_venue_margin(v, Usd::from_dollars(1_000), Usd::from_dollars(1_000), 1_000),
        MarginGuardLevel::Normal
    );
    assert_eq!(
        r4.update_venue_margin(v, Usd::from_dollars(500), Usd::from_dollars(500), 2_000),
        MarginGuardLevel::L2Deleverage
    );
    assert_eq!(
        r4.update_venue_margin(v, Usd::from_dollars(300), Usd::from_dollars(300), 3_000),
        MarginGuardLevel::L3EmergencyHalt
    );
}

// ============================================================================
// Finding #9 (Medium): L2Deleverage emits ClosePair without L3 global halt
// ============================================================================
#[test]
fn f09_l2_deleverage_triggers_pair_close_without_global_l3_halt() {
    let (mut e, a, b) = setup_demo(EngineConfig::default(), Box::new(DemoOpen::default()));
    seed(&mut e, &a, &b, 1);
    e.on_tick(T + 1_000).unwrap();
    let cid = a.placed_requests()[0].client_order_id.clone();
    a.trigger_fill(&cid, q(1.0), p(184.98), true);
    for k in 2..4 {
        seed(&mut e, &a, &b, k);
        e.on_tick(T + k * 1_000).unwrap();
    }
    assert_eq!(e.oms.position("p").unwrap().state, PairState::PairedActive);

    // Drop Bulk equity to 50% of $10,000 baseline (L2Deleverage: < 56%, > 40%)
    a.set_margin(Usd::from_dollars(5_000), Usd::from_dollars(5_000));
    for k in 4..25 {
        seed(&mut e, &a, &b, k);
        e.on_tick(T + k * 1_000).unwrap();
    }
    assert!(!e.risk.is_halted(), "L2 must not trip L3 global halt");
    let pos = e.oms.position("p").unwrap();
    assert!(
        pos.close_intent_active || pos.state == PairState::Flat,
        "L2Deleverage must initiate reduce-only close on pairs with a leg on Bulk"
    );
}

// ============================================================================
// Finding #10 (Medium): Missing or stale margin fails closed in engine & risk
// ============================================================================
struct MarginSnapshotGateway(SimExchange, Option<i64>);
impl VenueGateway for MarginSnapshotGateway {
    fn venue(&self) -> Venue {
        self.0.venue()
    }
    fn account_id(&self) -> Option<String> {
        self.0.account_id()
    }
    fn is_simulated(&self) -> bool {
        true
    }
    fn ready(&self) -> bool {
        self.0.ready()
    }
    fn advance_sim_clock(&self, now_ms: i64) {
        self.0.advance_sim_clock(now_ms);
    }
    fn place_order(&self, req: &PlaceOrderRequest) -> Result<PlaceOrderReceipt, GatewayError> {
        self.0.place_order(req)
    }
    fn cancel_order(&self, req: &CancelOrderRequest) -> Result<CancelOrderReceipt, GatewayError> {
        self.0.cancel_order(req)
    }
    fn query_order(&self, req: &OrderQueryRequest) -> Result<OrderQueryReceipt, GatewayError> {
        self.0.query_order(req)
    }
    fn query_account_snapshot(&self) -> Result<AccountSnapshot, GatewayError> {
        let mut s = self.0.query_account_snapshot()?;
        if let Some(delay_ms) = self.1 {
            s.ts_ms -= delay_ms;
        } else {
            s.equity_usd = None;
            s.available_margin_usd = None;
        }
        Ok(s)
    }
    fn fetch_fills_page(&self, cursor: Option<&str>, limit: usize) -> Result<FillPage, GatewayError> {
        self.0.fetch_fills_page(cursor, limit)
    }
}

#[test]
fn f10_margin_age_uses_snapshot_time_not_poll_time() {
    for (delay_ms, may_open) in [(4_000, false), (500, true)] {
        let mut cfg = EngineConfig::default();
        cfg.risk.max_margin_age_ms = 1_000;
        let mut e = TradingEngine::recover(
            cfg,
            Storage::open_in_memory().unwrap(),
            Box::new(DemoOpen::default()),
            T,
        )
        .unwrap();
        let a = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO);
        let b = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
        for v in [&a, &b] {
            v.set_margin(Usd::from_dollars(10_000), Usd::from_dollars(8_000));
            e.register_gateway(Arc::new(MarginSnapshotGateway(v.clone(), Some(delay_ms))))
                .unwrap();
        }
        for k in 0..4 {
            seed(&mut e, &a, &b, k);
            e.on_tick(T + k * 1_000).unwrap();
        }
        let sent = !a.placed_requests().is_empty() || !b.placed_requests().is_empty();
        assert_eq!(sent, may_open, "snapshot age {delay_ms} ms");
    }
}

#[test]
fn f10_missing_or_stale_margin_fails_closed() {
    let mut e = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_in_memory().unwrap(),
        Box::new(DemoOpen::default()),
        T,
    )
    .unwrap();
    let a = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO);
    let b = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    a.set_margin(Usd::from_dollars(-50), Usd::ZERO);
    b.set_margin(Usd::from_dollars(-50), Usd::ZERO);
    e.register_gateway(Arc::new(MarginSnapshotGateway(a.clone(), None)))
        .unwrap();
    e.register_gateway(Arc::new(MarginSnapshotGateway(b.clone(), None)))
        .unwrap();
    for k in 0..4 {
        seed(&mut e, &a, &b, k);
        e.on_tick(T + k * 1_000).unwrap();
    }
    assert!(!e.is_venue_reconciled(Venue::Bulk));
    assert!(a.placed_requests().is_empty());
    assert!(e.oms.positions().is_empty());

    // Unit level: missing margin & stale margin both veto OpenPair (use clean unlocked OMS)!
    let clean_oms = SingleWriterOms::recover(Storage::open_in_memory().unwrap(), T).unwrap();
    let mut risk = RiskManager::new(RiskConfig::default(), None);
    let intent = StrategyIntent::OpenPair {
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
        reason: "test".into(),
    };
    assert!(matches!(
        risk.check_intent(&intent, &clean_oms, &e.market, T + 3_000),
        RiskDecision::Veto(ref r) if r.contains("margin_missing")
    ));
    for v in [Venue::Bulk, Venue::Lighter] {
        risk.update_venue_margin(v, Usd::from_dollars(10_000), Usd::from_dollars(8_000), T);
    }
    assert!(matches!(
        risk.check_intent(&intent, &clean_oms, &e.market, T + 120_000),
        RiskDecision::Veto(ref r) if r.contains("margin_stale") || r.contains("book_unavailable")
    ));
}

// ============================================================================
// Finding #11 (Medium): Foreign-account snapshot rejected during reconciliation
// ============================================================================
struct ForeignAccountSnapshotGateway {
    inner: SimExchange,
    gw_acct: String,
    snap_acct: String,
}
impl VenueGateway for ForeignAccountSnapshotGateway {
    fn venue(&self) -> Venue {
        self.inner.venue()
    }
    fn account_id(&self) -> Option<String> {
        Some(self.gw_acct.clone())
    }
    fn is_simulated(&self) -> bool {
        true
    }
    fn ready(&self) -> bool {
        true
    }
    fn advance_sim_clock(&self, now_ms: i64) {
        self.inner.advance_sim_clock(now_ms);
    }
    fn place_order(&self, req: &PlaceOrderRequest) -> Result<PlaceOrderReceipt, GatewayError> {
        self.inner.place_order(req)
    }
    fn cancel_order(&self, req: &CancelOrderRequest) -> Result<CancelOrderReceipt, GatewayError> {
        self.inner.cancel_order(req)
    }
    fn query_order(&self, req: &OrderQueryRequest) -> Result<OrderQueryReceipt, GatewayError> {
        self.inner.query_order(req)
    }
    fn query_account_snapshot(&self) -> Result<AccountSnapshot, GatewayError> {
        let mut s = self.inner.query_account_snapshot()?;
        s.account_id = Some(self.snap_acct.clone());
        s.equity_usd = Some(Usd::from_dollars(1_000_000));
        s.available_margin_usd = Some(Usd::from_dollars(1_000_000));
        Ok(s)
    }
    fn fetch_fills_page(&self, cursor: Option<&str>, limit: usize) -> Result<FillPage, GatewayError> {
        self.inner.fetch_fills_page(cursor, limit)
    }
}

#[test]
fn f11_foreign_account_snapshot_does_not_reconcile_or_pollute_margin_baseline() {
    let mut e = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_in_memory().unwrap(),
        Box::new(NoopStrategy),
        T,
    )
    .unwrap();
    let gw = ForeignAccountSnapshotGateway {
        inner: SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO),
        gw_acct: "acct-A".into(),
        snap_acct: "acct-B".into(),
    };
    e.register_gateway(Arc::new(gw)).unwrap();
    e.reconcile_snapshots(T + 1).unwrap();

    assert!(!e.is_venue_reconciled(Venue::Bulk));
    assert!(e.oms.reconcile_locks().contains_key("snapshot_failed:bulk"));
    assert_eq!(
        e.risk.stop_loss_state().venue_baseline_equities[Venue::Bulk.idx()],
        None,
        "foreign account equity must never be persisted as local baseline"
    );
}

// ============================================================================
// Finding #12 (Medium): Strict arb5 TOML parser rejects typos and disabled margin guard
// ============================================================================
#[test]
fn f12_arb5_toml_parser_rejects_unknown_keys_and_invalid_margin_guard_values() {
    let real_toml = std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .join("config/arb5_funding.toml"),
    )
    .expect("read config/arb5_funding.toml");
    assert!(EngineConfig::try_from_arb5_toml_str(&real_toml).is_ok());

    let typo_toml = real_toml.replace("hourly_stop_loss_usd =", "hourly_stoploss_usd =");
    assert!(EngineConfig::try_from_arb5_toml_str(&typo_toml).is_err());

    let disabled_guard =
        real_toml.replace("venue_margin_guard_enabled = true", "venue_margin_guard_enabled = false");
    assert!(EngineConfig::try_from_arb5_toml_str(&disabled_guard).is_err());

    let bad_num = real_toml.replace("l2_max_effective_leverage = 6.0", "l2_max_effective_leverage = banana");
    assert!(EngineConfig::try_from_arb5_toml_str(&bad_num).is_err());
}

// ============================================================================
// Finding #13 (Medium): Future-stamped feed event cannot permanently advance engine clock
// ============================================================================
#[test]
fn f13_future_stamped_book_event_does_not_poison_engine_clock() {
    let (mut e, a, b) = setup_demo(EngineConfig::default(), Box::new(DemoOpen::default()));
    e.on_event(CoreEvent::Book(BookSnapshot {
        venue: Venue::Ondo,
        symbol: "XYZ".into(),
        bids: smallvec![BookLevel {
            price: p(1.00),
            qty: q(100.0)
        }],
        asks: smallvec![BookLevel {
            price: p(1.01),
            qty: q(100.0)
        }],
        recv_ms: T + 86_400_000,
        seq: 1,
    }))
    .unwrap();

    for k in 1..15 {
        seed(&mut e, &a, &b, k);
        e.on_tick(T + k * 1_000).unwrap();
    }
    assert_eq!(
        e.oms.positions().len(),
        1,
        "engine must continue trading normally after a future-stamped event on an unrelated venue"
    );
    assert_eq!(a.placed_requests().len(), 1);
}

// ============================================================================
// Finding #14 (Medium): Malformed FundingSettlement events are rejected before booking
// ============================================================================
#[test]
fn f14_malformed_funding_settlements_rejected() {
    let (mut e, _, _) = setup_demo(EngineConfig::default(), Box::new(NoopStrategy));
    let blank_id = FundingSettlement {
        environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
        account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
        venue: Venue::Bulk,
        settlement_id: "   ".into(),
        pair_id: None,
        symbol: "SOL".into(),
        amount_usd: Usd::from_dollars(-100),
        settle_ts_ms: T + 100,
    };
    assert!(e.on_event(CoreEvent::FundingSettlement(blank_id)).is_err());

    let blank_sym = FundingSettlement {
        environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
        account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
        venue: Venue::Bulk,
        settlement_id: "s-bad-sym".into(),
        pair_id: None,
        symbol: "".into(),
        amount_usd: Usd::from_dollars(-1_000_000),
        settle_ts_ms: -5,
    };
    assert!(e.on_event(CoreEvent::FundingSettlement(blank_sym)).is_err());
    assert_eq!(e.ledger.realized_net_pnl(), Usd::ZERO);
}

// ============================================================================
// Finding #15 (Medium): Identity locks clear on consistent report & operator resolve API exists
// ============================================================================
#[test]
fn f15_identity_lock_auto_clears_and_operator_can_resolve_locks() {
    let (mut e, a, b) = setup_demo(EngineConfig::default(), Box::new(DemoOpen::default()));
    seed(&mut e, &a, &b, 1);
    e.on_tick(T + 1_000).unwrap();
    let cid = a.placed_requests()[0].client_order_id.clone();
    let oid = e.oms.order(&cid).unwrap().exchange_order_id.clone();

    // Part A: Direct OMS observation of mismatched upper-cased CID creates `identity:bulk:` lock,
    // and a subsequent canonical consistent report for the same order clears it automatically.
    let bad_report = OrderReport {
        venue: Venue::Bulk,
        client_order_id: cid.to_ascii_uppercase(),
        exchange_order_id: oid.clone(),
        status: OrderStatus::Resting,
        cum_filled_qty: Qty::ZERO,
        avg_fill_px: Price::ZERO,
        fee_status: FeeStatus::Missing,
        ts_ms: T + 1_100,
        ts_precision: Default::default(),
        reason: None,
    };
    e.oms.apply_order_report(&bad_report, T + 1_100).unwrap();
    assert!(
        e.oms
            .reconcile_locks()
            .keys()
            .any(|k| k.starts_with("identity:bulk:")),
        "expected identity:bulk lock; cid={cid} oid={oid:?} locks={:?}",
        e.oms.reconcile_locks()
    );

    let clean_report = OrderReport {
        venue: Venue::Bulk,
        client_order_id: cid.clone(),
        exchange_order_id: oid.clone(),
        status: OrderStatus::Resting,
        cum_filled_qty: Qty::ZERO,
        avg_fill_px: Price::ZERO,
        fee_status: FeeStatus::Missing,
        ts_ms: T + 1_200,
        ts_precision: Default::default(),
        reason: None,
    };
    e.oms.apply_order_report(&clean_report, T + 1_200).unwrap();
    assert!(!e
        .oms
        .reconcile_locks()
        .keys()
        .any(|k| k.starts_with("identity:bulk:")));

    // Part B: End-to-end engine flow (Audit #15 reproduction) — after bad frame + clean frame +
    // ticks, no permanent identity/anomaly lock remains and the engine can continue trading.
    e.on_event(CoreEvent::OrderUpdate(OrderReport {
        ts_ms: T + 1_300,
        ..bad_report
    }))
    .unwrap();
    e.on_event(CoreEvent::OrderUpdate(OrderReport {
        ts_ms: T + 1_400,
        ..clean_report
    }))
    .unwrap();
    for k in 2..6 {
        seed(&mut e, &a, &b, k);
        e.on_tick(T + k * 1_000).unwrap();
    }
    assert!(
        !e.oms.has_hard_reconcile_locks(),
        "locks must not stay stuck permanently: {:?}",
        e.oms.reconcile_locks()
    );

    // Part C: Explicit operator resolution API clears persisted locks cleanly
    let bad_oid_report = OrderReport {
        venue: Venue::Bulk,
        client_order_id: "ORD-UNRELATED".into(),
        exchange_order_id: Some("oid-foreign".into()),
        status: OrderStatus::Resting,
        cum_filled_qty: Qty::ZERO,
        avg_fill_px: Price::ZERO,
        fee_status: FeeStatus::Missing,
        ts_ms: T + 6_100,
        ts_precision: Default::default(),
        reason: None,
    };
    // Trigger an identity lock with non-canonical leading/trailing whitespace
    let mut non_canon = bad_oid_report;
    non_canon.client_order_id = " bad-cid ".into();
    e.oms.apply_order_report(&non_canon, T + 6_100).unwrap();
    let lock_key = e
        .oms
        .reconcile_locks()
        .keys()
        .find(|k| k.starts_with("identity:bulk:"))
        .cloned()
        .expect("non-canonical identity lock created");
    assert!(e
        .resolve_reconcile_lock(&lock_key, "operator_verified", T + 6_200)
        .unwrap());
    assert!(!e.oms.reconcile_locks().contains_key(&lock_key));
    assert!(!e
        .resolve_reconcile_lock("nonexistent:key", "audit", T + 6_300)
        .unwrap());
}

// ============================================================================
// Finding #16 (Medium): Repeated lower-fee re-report recorded once and does not stall history
// ============================================================================
#[test]
fn f16_lower_fee_rereport_recorded_idempotently_and_history_recovers() {
    let (mut e, a, b) = setup_demo(EngineConfig::default(), Box::new(DemoOpen::default()));
    let fill = FillRecord {
        environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
        account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
        venue: Venue::Bulk,
        fill_id: "x1".into(),
        client_order_id: None,
        exchange_order_id: None,
        pair_id: None,
        symbol: "CL".into(),
        side: Side::Buy,
        qty: q(2.0),
        price: p(70.0),
        fee_status: FeeStatus::Reported(Usd::from_cents(50)),
        settle_ts_ms: T + 10,
        backfill_ts_ms: 0,
    };
    e.on_event(CoreEvent::TradeFill(fill.clone())).unwrap();
    let mut lower = fill;
    lower.fee_status = FeeStatus::Reported(Usd::from_cents(40));
    a.push_external_fill(lower);

    for k in 1..6 {
        seed(&mut e, &a, &b, k);
        e.on_tick(T + k * 1_000).unwrap();
    }
    assert_eq!(
        e.ledger.fee_conflicts().len(),
        1,
        "identical fee conflict must be recorded once, not duplicated every poll"
    );
    assert!(
        !e.oms.storage().history_incomplete(Venue::Bulk).unwrap(),
        "subsequent poll seeing already-recorded identical conflict must allow history to complete"
    );
    assert_eq!(a.placed_requests().len(), 1);
}

// ============================================================================
// Findings #17 & #18 (Medium): Two-way protective_reduce/place dedup & bounded receipt ts
// ============================================================================
struct CountingNonSimGateway {
    inner: SimExchange,
    sends: Arc<AtomicUsize>,
    override_ts_ms: Option<i64>,
}
impl VenueGateway for CountingNonSimGateway {
    fn venue(&self) -> Venue {
        self.inner.venue()
    }
    fn account_id(&self) -> Option<String> {
        Some("acct-1".into())
    }
    fn is_simulated(&self) -> bool {
        false
    }
    fn supports_native_reduce_only(&self) -> bool {
        true
    }
    fn ready(&self) -> bool {
        true
    }
    fn place_order(&self, req: &PlaceOrderRequest) -> Result<PlaceOrderReceipt, GatewayError> {
        self.sends.fetch_add(1, Ordering::SeqCst);
        let mut r = self.inner.place_order(req)?;
        if let Some(ts) = self.override_ts_ms {
            r.ts_ms = ts;
        }
        Ok(r)
    }
    fn place_protective_reduce_order(
        &self,
        req: &PlaceOrderRequest,
        _proof: &ProtectiveReduceProof,
    ) -> Result<PlaceOrderReceipt, GatewayError> {
        self.sends.fetch_add(1, Ordering::SeqCst);
        let mut r = self.inner.place_order(req)?;
        if let Some(ts) = self.override_ts_ms {
            r.ts_ms = ts;
        }
        Ok(r)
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
    fn fetch_fills_page(&self, cursor: Option<&str>, limit: usize) -> Result<FillPage, GatewayError> {
        self.inner.fetch_fills_page(cursor, limit)
    }
}

#[test]
fn f17_and_f18_writer_fence_two_way_cid_dedup_and_bounded_receipt_watermark() {
    let wall_now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;

    // Finding #17: protective_reduce -> place with same CID MUST be rejected!
    let coord = CutoverCoordinator::open_in_memory(WriterOwner::TradingCore, wall_now).unwrap();
    let sim = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO);
    sim.set_book("SOL", p(184.98), p(185.02), q(100.0));
    sim.set_position("SOL", SignedQty::from_f64_lossy(1.0).unwrap());
    sim.set_time(wall_now);
    let sends = Arc::new(AtomicUsize::new(0));
    let fgw = FencedGateway::new(
        CountingNonSimGateway {
            inner: sim,
            sends: sends.clone(),
            override_ts_ms: None,
        },
        WriterOwner::TradingCore,
        1,
        coord.fence(),
    );
    let snap = AccountSnapshot {
        venue: Venue::Bulk,
        account_id: Some("acct-1".into()),
        positions: vec![("SOL".into(), SignedQty::from_f64_lossy(1.0).unwrap())],
        open_orders: vec![],
        equity_usd: Some(Usd::from_dollars(10_000)),
        available_margin_usd: Some(Usd::from_dollars(8_000)),
        ts_ms: wall_now,
    };
    let proof = ProtectiveReduceProof {
        independent_snapshot: snap,
        inflight_reduce_qty: Qty::ZERO,
        coupled_legs: vec![],
        max_snapshot_age_ms: 5_000,
        reason: "poc".into(),
    };
    let req1 = PlaceOrderRequest {
        client_order_id: "c1".into(),
        venue: Venue::Bulk,
        symbol: "SOL".into(),
        side: Side::Sell,
        order_type: OrderType::Ioc,
        role: OrderRole::CloseTaker,
        price: p(184.90),
        qty: q(0.5),
        reduce_only: true,
    };
    assert!(fgw.place_protective_reduce_order(&req1, &proof).is_ok());
    assert_eq!(sends.load(Ordering::SeqCst), 1);

    let req2 = PlaceOrderRequest {
        client_order_id: "c1".into(),
        venue: Venue::Bulk,
        symbol: "SOL".into(),
        side: Side::Buy,
        order_type: OrderType::Alo,
        role: OrderRole::EntryMaker,
        price: p(184.50),
        qty: q(0.5),
        reduce_only: false,
    };
    let err = fgw.place_order(&req2).unwrap_err();
    assert!(
        err.to_string().contains("DUPLICATE_WRITE_OP_REJECTED"),
        "expected DUPLICATE_WRITE_OP_REJECTED, got {err:?}"
    );
    assert_eq!(sends.load(Ordering::SeqCst), 1);

    // Finding #18: receipt with +10yr future timestamp MUST be rejected & never poison watermark!
    let coord2 = CutoverCoordinator::open_in_memory(WriterOwner::TradingCore, wall_now).unwrap();
    let sim2 = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO);
    sim2.set_book("SOL", p(184.98), p(185.02), q(100.0));
    sim2.set_time(wall_now);
    let fgw2 = FencedGateway::new(
        CountingNonSimGateway {
            inner: sim2,
            sends: Arc::new(AtomicUsize::new(0)),
            override_ts_ms: Some(wall_now + 315_360_000_000),
        },
        WriterOwner::TradingCore,
        1,
        coord2.fence(),
    );
    let req3 = PlaceOrderRequest {
        client_order_id: "c3".into(),
        venue: Venue::Bulk,
        symbol: "SOL".into(),
        side: Side::Buy,
        order_type: OrderType::Alo,
        role: OrderRole::EntryMaker,
        price: p(184.50),
        qty: q(0.5),
        reduce_only: false,
    };
    assert!(matches!(
        fgw2.place_order(&req3),
        Err(GatewayError::Malformed(_))
    ));
    let lease = coord2.current_lease();
    assert!(
        lease.last_confirmed_write_ts_ms <= wall_now + 60_000,
        "watermark must never jump 10 years ahead: {}",
        lease.last_confirmed_write_ts_ms
    );
}

// ============================================================================
// Finding #19 (Low): Permanently invalid fill can be quarantined & resolved by operator
// ============================================================================
#[test]
fn f19_permanently_invalid_fill_quarantined_and_operator_resolvable() {
    let (mut e, a, b) = setup_demo(EngineConfig::default(), Box::new(DemoOpen::default()));
    b.push_external_fill(FillRecord {
        environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
        account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
        venue: Venue::Lighter,
        fill_id: "venue-row-zero-px".into(),
        client_order_id: None,
        exchange_order_id: None,
        pair_id: None,
        symbol: "BTC".into(),
        side: Side::Buy,
        qty: q(0.5),
        price: Price::ZERO,
        fee_status: FeeStatus::ConfirmedZero,
        settle_ts_ms: T + 10,
        backfill_ts_ms: 0,
    });
    seed(&mut e, &a, &b, 1);
    e.on_tick(T + 1_000).unwrap();
    assert!(e.oms.storage().history_incomplete(Venue::Lighter).unwrap());

    // Operator explicitly acknowledges and resolves the quarantined zero-price row
    e.resolve_quarantined_invalid_fill(
        Venue::Lighter,
        "venue-row-zero-px",
        "adl_zero_px_ack",
        T + 1_500,
    )
    .unwrap();
    for k in 2..5 {
        seed(&mut e, &a, &b, k);
        e.on_tick(T + k * 1_000).unwrap();
    }
    assert!(
        !e.oms.storage().history_incomplete(Venue::Lighter).unwrap(),
        "history must complete once operator resolves the quarantined invalid row"
    );
    assert_eq!(e.oms.positions().len(), 1);
}

// ============================================================================
// Findings #20 & #21 (Low): NYSE Rule 7.2 Dec 31 open & 13:00 ET early closes
// ============================================================================
#[test]
fn f20_and_f21_nyse_rth_dec31_open_and_early_closes() {
    // Finding #20: Fri Dec 31, 2027 15:00 UTC (10:00 EST) and Fri Dec 31, 2021 15:00 UTC are OPEN!
    assert!(is_us_rth_utc(1_830_265_200_000));
    assert!(is_us_rth_utc(1_640_962_800_000));

    // Finding #21: Fri 2027-11-26 (day after Thanksgiving) 19:00 UTC = 14:00 EST -> CLOSED (early close 13:00 ET)
    assert!(!is_us_rth_utc(1_827_255_600_000));
    // 17:00 UTC = 12:00 EST on day after Thanksgiving -> OPEN
    assert!(is_us_rth_utc(1_827_248_400_000));
    // Fri 2027-12-24 19:00 UTC = 14:00 EST (Christmas Eve weekday, Dec 25 is Sat -> full-day holiday) -> CLOSED
    assert!(!is_us_rth_utc(1_829_674_800_000));
    // Thu 2026-12-24 19:00 UTC = 14:00 EST (Christmas Eve early close 13:00 EST) -> CLOSED
    assert!(!is_us_rth_utc(1_798_138_800_000));
    // Thu 2026-12-24 17:00 UTC = 12:00 EST -> OPEN
    assert!(is_us_rth_utc(1_798_131_600_000));
}

// ============================================================================
// Finding #22 (Low): Rollback preflight requires bound lease holder in isolation proof
// ============================================================================
#[test]
fn f22_rollback_refuses_isolation_proof_omitting_bound_holder() {
    let dir = tempdir().unwrap();
    let lease_db = dir.path().join("lease.db");
    let coord = CutoverCoordinator::open_file(&lease_db, WriterOwner::TradingCore, T).unwrap();
    let sim_b = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO);
    sim_b.set_book("SOL", p(184.98), p(185.02), q(100.0));
    sim_b.set_time(T + 100);
    // Perform one write so `writer_lease.holder_instance_id` is bound to `coord.fence().instance_id()`
    let fgw = FencedGateway::new(sim_b.clone(), WriterOwner::TradingCore, 1, coord.fence());
    let _ = fgw
        .place_order(&PlaceOrderRequest {
            client_order_id: "c-bind".into(),
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            side: Side::Buy,
            order_type: OrderType::Alo,
            role: OrderRole::EntryMaker,
            price: p(184.50),
            qty: q(0.5),
            reduce_only: false,
        })
        .unwrap();
    let holder = coord.current_lease().holder_instance_id.unwrap();
    assert!(!holder.is_empty());

    let engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_in_memory().unwrap(),
        Box::new(NoopStrategy),
        T,
    )
    .unwrap();
    let snap = AccountSnapshot {
        venue: Venue::Bulk,
        account_id: Some("sim:bulk".into()),
        positions: vec![],
        open_orders: vec![],
        equity_usd: Some(Usd::from_dollars(10_000)),
        available_margin_usd: Some(Usd::from_dollars(8_000)),
        ts_ms: T + 200,
    };
    let rb_missing_holder = RollbackPreflightInput {
        core_new_risk_stopped: true,
        expected_current_epoch: 1,
        live_snapshots: vec![snap],
        required_venues: vec![Venue::Bulk],
        expected_venue_accounts: vec![(Venue::Bulk, "sim:bulk".into())],
        external_isolation: ExternalHardIsolationProof {
            isolated_owner: WriterOwner::TradingCore,
            stopped_instance_ids: vec!["unrelated-instance-id".into()],
            process_stopped_and_restart_disabled: true,
            write_credentials_revoked_or_egress_blocked: true,
            revocation_receipt_id: "rev-1".into(),
            external_fencing_token: 1,
            legacy_stop_loss_checked: false,
            legacy_stop_loss_tripped: false,
        },
        max_snapshot_age_ms: 5_000,
    };
    let reasons = coord.evaluate_rollback_preflight(&engine, &rb_missing_holder, T + 200);
    assert!(
        reasons
            .iter()
            .any(|r| r.starts_with("rollback_isolation_missing_bound_holder:")),
        "expected rollback_isolation_missing_bound_holder, got {reasons:?}"
    );
}

// ============================================================================
// Finding #23 (Low): Pending hedge notional is reserved against max_venue_notional
// ============================================================================
#[test]
fn f23_pending_hedge_reserved_in_venue_and_gross_notional_caps() {
    let mut cfg = EngineConfig::default();
    cfg.risk.max_venue_notional = Usd::from_dollars(300);
    let (mut e, a, b) = setup_demo(cfg, Box::new(DemoOpen::default()));
    let c = SimExchange::new(Venue::Ondo, Bps::ZERO, Bps::ZERO);
    e.register_gateway(Arc::new(c.clone())).unwrap();
    seed(&mut e, &a, &b, 1);
    e.on_tick(T + 1_000).unwrap();
    let cid = a.placed_requests()[0].client_order_id.clone();

    // Lighter gateway goes not-ready -> fill on Bulk leaves pending_hedge_qty = 1 on Lighter!
    b.set_ready(false);
    a.trigger_fill(&cid, q(1.0), p(184.98), true);
    seed(&mut e, &a, &b, 2);
    e.on_tick(T + 2_000).unwrap();
    let pos = e.oms.position("p").unwrap();
    assert_eq!(pos.pending_hedge_qty, q(1.0));
    assert_eq!(pos.short_notional, Usd::ZERO);

    // Seed Ondo book/funding/margin and attempt a second OpenPair using Lighter ($185 + $185 = $370 > $300)
    e.on_event(CoreEvent::Book(BookSnapshot {
        venue: Venue::Ondo,
        symbol: "SOL".into(),
        bids: smallvec![BookLevel {
            price: p(184.98),
            qty: q(500.0)
        }],
        asks: smallvec![BookLevel {
            price: p(185.02),
            qty: q(500.0)
        }],
        recv_ms: T + 2_000,
        seq: 3,
    }))
    .unwrap();
    e.risk.update_venue_margin(
        Venue::Ondo,
        Usd::from_dollars(10_000),
        Usd::from_dollars(8_000),
        T + 2_000,
    );
    let p2 = StrategyIntent::OpenPair {
        pair_id: "p2".into(),
        symbol: "SOL".into(),
        category: AssetCategory::Crypto,
        long_venue: Venue::Ondo,
        short_venue: Venue::Lighter,
        maker_venue: Venue::Ondo,
        maker_side: Side::Buy,
        taker_venue: Venue::Lighter,
        taker_side: Side::Sell,
        mode: PairExecutionMode::MakerTaker,
        qty: q(1.0),
        maker_limit_px: p(184.98),
        taker_limit_px: p(184.90),
        target_notional: Usd::from_dollars(185),
        entry_basis_bps: Bps::ZERO,
        reason: "p2".into(),
    };
    assert_eq!(
        e.risk.check_intent(&p2, &e.oms, &e.market, T + 2_000),
        RiskDecision::Veto("exceeds_max_venue_notional_lighter".into())
    );
}

// ============================================================================
// Findings #24 & #25 (Low): Cached single funding print does not satisfy
// persistence, and intermittent funding gaps pause rather than reset exit counters
// ============================================================================
#[test]
fn f24_and_f25_funding_persistence_requires_fresh_snapshots_and_stale_gap_pauses_exit() {
    // Finding #24: One Lighter funding print + 40 Bulk refreshes must NOT emit OpenPair!
    let mut strat = FundingArbStrategy::new(FundingArbConfig::production_aligned());
    let oms = SingleWriterOms::recover(Storage::open_in_memory().unwrap(), T).unwrap();
    let ledger = trading_core::ledger::Ledger::default();
    let risk = RiskManager::new(RiskConfig::default(), None);
    let mut mkt = MarketState::new(MarketConfig::default());

    let mut intents = Vec::new();
    for k in 1..=45i64 {
        let ts = T + k * 1_000;
        for v in [Venue::Bulk, Venue::Lighter] {
            mkt.on_book(BookSnapshot {
                venue: v,
                symbol: "SOL".into(),
                bids: smallvec![BookLevel {
                    price: p(184.98),
                    qty: q(500.0)
                }],
                asks: smallvec![BookLevel {
                    price: p(185.02),
                    qty: q(500.0)
                }],
                recv_ms: ts,
                seq: k as u64,
            });
        }
        // Bulk refreshes every tick
        mkt.on_funding(FundingSnapshot {
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            category: AssetCategory::Crypto,
            rate_1h: Rate::ZERO,
            mark_px: p(185.0),
            index_px: p(185.0),
            tick_size: p(0.01),
            step_size: q(0.1),
            min_qty: q(0.1),
            min_notional: Usd::from_dollars(10),
            recv_ms: ts,
            seq: k as u64,
        });
        // Lighter sends ONLY ONE print at k=1!
        if k == 1 {
            mkt.on_funding(FundingSnapshot {
                venue: Venue::Lighter,
                symbol: "SOL".into(),
                category: AssetCategory::Crypto,
                rate_1h: Rate::from_f64_lossy(0.0001).unwrap(),
                mark_px: p(185.0),
                index_px: p(185.0),
                tick_size: p(0.01),
                step_size: q(0.1),
                min_qty: q(0.1),
                min_notional: Usd::from_dollars(10),
                recv_ms: ts,
                seq: 1,
            });
        }
        let ctx = StrategyContext {
            now_ms: ts,
            market: &mkt,
            oms: &oms,
            ledger: &ledger,
            risk: &risk,
        };
        strat.on_tick(&ctx, &mut intents);
    }
    assert!(
        intents.is_empty(),
        "a single frozen Lighter funding print must never satisfy min_persistence_ticks=30"
    );

    // Finding #25: 61s Lighter funding silence every 290s pauses (does not reset) low_carry_counts
    let mut st = Storage::open_in_memory().unwrap();
    let mut pos = PairPosition::new(
        "p".into(),
        "SOL".into(),
        AssetCategory::Crypto,
        Venue::Bulk,
        Venue::Lighter,
        Usd::from_dollars(185),
        Bps::ZERO,
        T,
    );
    pos.long_qty = q(1.0);
    pos.long_notional = Usd::from_dollars(185);
    pos.short_qty = q(1.0);
    pos.short_notional = Usd::from_dollars(185);
    pos.state = PairState::PairedActive;
    st.commit_batch(&AtomicWriteBatch {
        positions: vec![&pos],
        ..Default::default()
    })
    .unwrap();
    let oms2 = SingleWriterOms::recover(st, T).unwrap();
    let mut strat2 = FundingArbStrategy::new(FundingArbConfig::production_aligned());
    let mut mkt2 = MarketState::new(MarketConfig::default());
    let mut close_emitted = false;
    let mut seq_b = 0u64;
    let mut seq_l = 0u64;
    for k in 1..=998i64 {
        let ts = T + k * 1_000;
        for v in [Venue::Bulk, Venue::Lighter] {
            mkt2.on_book(BookSnapshot {
                venue: v,
                symbol: "SOL".into(),
                bids: smallvec![BookLevel {
                    price: p(184.98),
                    qty: q(500.0)
                }],
                asks: smallvec![BookLevel {
                    price: p(185.02),
                    qty: q(500.0)
                }],
                recv_ms: ts,
                seq: k as u64,
            });
        }
        seq_b += 1;
        mkt2.on_funding(FundingSnapshot {
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            category: AssetCategory::Crypto,
            rate_1h: Rate::from_f64_lossy(0.0000114).unwrap(),
            mark_px: p(185.0),
            index_px: p(185.0),
            tick_size: p(0.01),
            step_size: q(0.1),
            min_qty: q(0.1),
            min_notional: Usd::from_dollars(10),
            recv_ms: ts,
            seq: seq_b,
        });
        // 61s silence once every 290s
        let phase = k % 290;
        if !(229..=289).contains(&phase) {
            seq_l += 1;
            mkt2.on_funding(FundingSnapshot {
                venue: Venue::Lighter,
                symbol: "SOL".into(),
                category: AssetCategory::Crypto,
                rate_1h: Rate::ZERO,
                mark_px: p(185.0),
                index_px: p(185.0),
                tick_size: p(0.01),
                step_size: q(0.1),
                min_qty: q(0.1),
                min_notional: Usd::from_dollars(10),
                recv_ms: ts,
                seq: seq_l,
            });
        }
        let mut out = Vec::new();
        let ctx = StrategyContext {
            now_ms: ts,
            market: &mkt2,
            oms: &oms2,
            ledger: &ledger,
            risk: &risk,
        };
        strat2.on_tick(&ctx, &mut out);
        if out.iter().any(|i| matches!(i, StrategyIntent::ClosePair { .. })) {
            close_emitted = true;
            break;
        }
    }
    assert!(
        close_emitted,
        "intermittent 61s funding gaps must not prevent carry-decay exit"
    );
}

// ============================================================================
// Finding #26 (Low): release_reconciled_inflight_write refuses live/self IDs
// ============================================================================
#[test]
fn f26_release_reconciled_inflight_write_rejects_live_or_self_instance_in_stopped_list() {
    let dir = tempdir().unwrap();
    let lease_db = dir.path().join("lease_f26.db");
    let mut coord = CutoverCoordinator::open_file(&lease_db, WriterOwner::Legacy, T).unwrap();
    let live_self_id = coord.fence().instance_id().to_string();

    // Inject a dead-process orphaned inflight row directly into the lease DB
    let dead_pid = 999_999_991u32;
    let dead_inst = format!("inst:{dead_pid}:1:1");
    let conn = rusqlite::Connection::open(&lease_db).unwrap();
    conn.execute(
        "INSERT INTO inflight_write_leases
         (write_id, instance_id, owner, epoch, client_order_id, op_key, pid, started_ms, lease_external_fence_token)
         VALUES ('w-dead-1', ?1, 'legacy', 1, 'cid-dead-1', 'place:bulk:cid-dead-1', ?2, ?3, 0)",
        rusqlite::params![&dead_inst, dead_pid as i64, T + 10],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO submitted_write_ops
         (owner, epoch, op_key, instance_id, write_id, client_order_id, started_ms, outcome, account_id, symbol, order_qty_raw)
         VALUES ('legacy', 1, 'place:bulk:cid-dead-1', ?1, 'w-dead-1', 'cid-dead-1', ?2, 'INFLIGHT', 'sim:bulk', 'SOL', 100000000)",
        rusqlite::params![&dead_inst, T + 10],
    )
    .unwrap();
    drop(conn);

    // Proof covers dead_inst BUT ALSO mistakenly lists the running parent `live_self_id`!
    let bad_proof = InflightWriteReconcileProof {
        write_id: "w-dead-1".into(),
        instance_id: dead_inst.clone(),
        owner: WriterOwner::Legacy,
        epoch: 1,
        client_order_id: "cid-dead-1".into(),
        started_ms: T + 10,
        isolation_proof: ExternalHardIsolationProof {
            isolated_owner: WriterOwner::Legacy,
            stopped_instance_ids: vec![dead_inst, live_self_id.clone()],
            process_stopped_and_restart_disabled: true,
            write_credentials_revoked_or_egress_blocked: true,
            revocation_receipt_id: "rev-f26".into(),
            external_fencing_token: 1,
            legacy_stop_loss_checked: true,
            legacy_stop_loss_tripped: false,
        },
        order_outcome: ReconciledOrderOutcome::Terminal {
            status: OrderStatus::Cancelled,
            exchange_receipt_id: "oid-dead-1".into(),
            observed_ts_ms: T + 20,
        },
        reason: "f26_test".into(),
    };

    let err = coord
        .release_reconciled_inflight_write(&bad_proof, T + 25)
        .unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("cannot_self_isolate_running_instance")
            || msg.contains("isolated_instance_still_alive"),
        "expected self/liveness rejection, got: {msg}"
    );
    // Verify the live parent was NOT revoked!
    let rev_count: i64 = rusqlite::Connection::open(&lease_db)
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM revoked_instances WHERE instance_id = ?1",
            [&live_self_id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(rev_count, 0, "live parent instance must never be revoked");
}
