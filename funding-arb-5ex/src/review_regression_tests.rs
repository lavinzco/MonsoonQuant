use crate::config::{enforce_mainnet_safety_gate, Arb5Config};
use crate::execution::{ExecutionRouter, VenueExecutor};
use crate::marketdata::{MarketState, WireEvent};
use crate::risk::RiskManager;
use crate::storage::LedgerStore;
use crate::strategy::engine::Arb5Engine;
use crate::types::{
    CancelAck, CancelRequest, ExecutionFill, ExecutionMode, FeeStatus, FundingSettlement, OrderAck,
    OrderQuery, OrderRequest, OrderStatus, OrderType, OrderUpdateEvent, PairState, Side, Venue,
    VenueSnapshot,
};
use anyhow::{anyhow, Result};
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tempfile::tempdir;

/// Configurable mock executor for deterministic fault injection & acceptance testing.
struct MockVenueExecutor {
    venue: Venue,
    fail_place: Mutex<bool>,
    fail_snapshot: Mutex<bool>,
    place_status: Mutex<OrderStatus>,
    place_fill_ratio: Mutex<Option<f64>>,
    oid_override: Mutex<Option<String>>,
    cancel_confirmed: Mutex<bool>,
    cancel_reason_override: Mutex<Option<String>>,
    cancelled_oids: Mutex<Vec<String>>,
    placed_orders: Mutex<Vec<OrderRequest>>,
    query_override: Mutex<Option<(OrderStatus, f64, f64)>>,
    query_fee_override: Mutex<f64>,
    snapshot_override: Mutex<Option<VenueSnapshot>>,
    fee_bps: f64,
}

impl MockVenueExecutor {
    fn new(venue: Venue, place_status: OrderStatus, fee_bps: f64) -> Self {
        Self {
            venue,
            fail_place: Mutex::new(false),
            fail_snapshot: Mutex::new(false),
            place_status: Mutex::new(place_status),
            place_fill_ratio: Mutex::new(None),
            oid_override: Mutex::new(None),
            cancel_confirmed: Mutex::new(true),
            cancel_reason_override: Mutex::new(None),
            cancelled_oids: Mutex::new(Vec::new()),
            placed_orders: Mutex::new(Vec::new()),
            query_override: Mutex::new(None),
            query_fee_override: Mutex::new(0.0),
            snapshot_override: Mutex::new(None),
            fee_bps,
        }
    }
}

#[async_trait]
impl VenueExecutor for MockVenueExecutor {
    fn venue(&self) -> Venue {
        self.venue
    }

    async fn place_order(&self, req: &OrderRequest) -> Result<OrderAck> {
        self.placed_orders.lock().unwrap().push(req.clone());
        if *self.fail_place.lock().unwrap() {
            return Err(anyhow!("injected_timeout_error"));
        }
        let st = *self.place_status.lock().unwrap();
        let filled = match *self.place_fill_ratio.lock().unwrap() {
            Some(r) => req.qty * r,
            None => {
                if st == OrderStatus::Filled {
                    req.qty
                } else {
                    0.0
                }
            }
        };
        let fee = (filled * req.price) * (self.fee_bps / 10_000.0);
        let oid = self
            .oid_override
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| format!("mock-{}", req.client_order_id));
        let (_, fee_status) = FeeStatus::from_optional_fee(Some(fee));
        Ok(OrderAck {
            client_order_id: req.client_order_id.clone(),
            exchange_order_id: oid,
            venue: self.venue,
            symbol: req.symbol.clone(),
            side: req.side,
            status: st,
            filled_qty: filled,
            avg_fill_px: if filled > 0.0 { req.price } else { 0.0 },
            fee_usd: fee,
            fee_status,
            reason: None,
            ts_ms: 1_700_000_000_000,
        })
    }

    async fn cancel_order(&self, req: &CancelRequest) -> Result<CancelAck> {
        self.cancelled_oids
            .lock()
            .unwrap()
            .push(req.exchange_order_id.clone());
        let ok = *self.cancel_confirmed.lock().unwrap();
        let custom_reason = self.cancel_reason_override.lock().unwrap().clone();
        Ok(CancelAck {
            confirmed_cancelled: ok,
            terminal_status: if ok { Some(OrderStatus::Cancelled) } else { None },
            cum_filled_qty: None,
            avg_fill_px: None,
            cum_fee_usd: None,
            fee_status: FeeStatus::Missing,
            reason: if ok {
                None
            } else {
                Some(custom_reason.unwrap_or_else(|| "cancel_pending".into()))
            },
        })
    }

    async fn query_order(&self, req: &OrderQuery) -> Result<OrderAck> {
        let (st, filled, px) = self
            .query_override
            .lock()
            .unwrap()
            .unwrap_or((OrderStatus::Resting, 0.0, 0.0));
        let fee = *self.query_fee_override.lock().unwrap();
        let oid = if req.exchange_order_id.is_empty() {
            self.oid_override
                .lock()
                .unwrap()
                .clone()
                .unwrap_or_else(|| format!("resolved-{}", req.client_order_id))
        } else {
            req.exchange_order_id.clone()
        };
        let (_, fee_status) = FeeStatus::from_optional_fee(Some(fee));
        Ok(OrderAck {
            client_order_id: req.client_order_id.clone(),
            exchange_order_id: oid,
            venue: self.venue,
            symbol: req.symbol.clone(),
            side: Side::Buy,
            status: st,
            filled_qty: filled,
            avg_fill_px: px,
            fee_usd: fee,
            fee_status,
            reason: None,
            ts_ms: 1_700_000_000_000,
        })
    }

    async fn query_account_snapshot(&self) -> Result<VenueSnapshot> {
        if *self.fail_snapshot.lock().unwrap() {
            return Err(anyhow!("injected_snapshot_failure"));
        }
        if let Some(s) = self.snapshot_override.lock().unwrap().clone() {
            return Ok(s);
        }
        Ok(VenueSnapshot {
            venue: Some(self.venue),
            ..Default::default()
        })
    }
}

fn base_sol_state(now_ms: i64, bulk_rate: f64, risex_rate: f64) -> MarketState {
    let mut st = MarketState::default();
    st.transport_connected = true;
    for (venue, rate, mid) in [("bulk", bulk_rate, 185.00), ("risex", risex_rate, 185.02)] {
        st.apply_event(WireEvent::Book {
            venue: venue.into(),
            symbol: "SOL".into(),
            raw_symbol: "SOL-USD".into(),
            market_id: if venue == "risex" { "3".into() } else { "SOL-USD".into() },
            bids: vec![[mid - 0.03, 200.0], [mid - 0.06, 200.0]],
            asks: vec![[mid + 0.03, 200.0], [mid + 0.06, 200.0]],
            mid,
            spread_bps: 3.24,
            recv_ms: now_ms,
            seq: 1,
        });
        st.apply_event(WireEvent::Funding {
            venue: venue.into(),
            symbol: "SOL".into(),
            raw_symbol: "SOL-USD".into(),
            market_id: if venue == "risex" { "3".into() } else { "SOL-USD".into() },
            category: "crypto".into(),
            rate_1h_dec: rate,
            mark_px: mid,
            index_px: 185.0,
            funding_interval_h: 1.0,
            next_funding_ms: 0,
            tick_size: 0.01,
            step_size: 0.1,
            min_qty: 0.1,
            min_notional: 10.0,
            growth_mode: false,
            recv_ms: now_ms,
            seq: 2,
        });
    }
    st
}

fn test_cfg() -> Arb5Config {
    let mut cfg = Arb5Config::load(std::path::Path::new("../config/arb5_funding.toml")).unwrap();
    for v in cfg.venues.values_mut() {
        v.enabled = true;
    }
    cfg.strategy.min_persistence_ticks = 1;
    cfg.strategy.rwa_rth_only = false;
    cfg.strategy.exit_confirm_ticks = 2;
    cfg.strategy.maker_exit_enabled = false;
    cfg.strategy.scale_in_enabled = false;
    cfg
}

/// P0-1: Maker async cumulative fills 0 -> 0.3 -> 0.3 (dup) -> 0.8 + 0.2 during cancel => total hedged 1.0,
/// no double hedging, and unconfirmed cancel retains the order.
#[tokio::test]
async fn test_p0_1_maker_async_fills_dedup_and_cancel_race() {
    let mut cfg = test_cfg();
    cfg.risk.max_unhedged_usd = 200.0; // ~1.0 SOL at $185.01
    cfg.risk.target_pair_notional_usd = 186.0;
    cfg.risk.venue_margin_guard_enabled = false;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    *bulk_mock.cancel_confirmed.lock().unwrap() = false; // Cancel initially unconfirmed!
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_000_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "p01.db", "p01.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);
    let st = base_sol_state(now_ms, -0.00002, 0.00022);

    // Tick 1: places resting Maker order on Bulk (qty = 1.0 SOL)
    engine.on_tick(&st, now_ms).await.unwrap();
    let pos = engine.positions.values().next().unwrap().clone();
    assert_eq!(pos.state, PairState::MakerResting);
    let mk = pos.active_maker_order.clone().unwrap();
    assert!((mk.qty - 1.0).abs() < 1e-6);

    // Sequence of cumulative fills: 0, 0.3, 0.3 (duplicate!), 0.8
    for (cum, st_ord, dt) in [
        (0.0, OrderStatus::Resting, 100),
        (0.3, OrderStatus::PartiallyFilled, 200),
        (0.3, OrderStatus::PartiallyFilled, 300),
        (0.8, OrderStatus::PartiallyFilled, 400),
    ] {
        engine
            .on_order_update(
                OrderUpdateEvent {
                    client_order_id: mk.client_order_id.clone(),
                    exchange_order_id: mk.exchange_order_id.clone(),
                    venue: Venue::Bulk,
                    symbol: "SOL".into(),
                    status: st_ord,
                    cum_filled_qty: cum,
                    avg_fill_px: 184.97,
                    cum_fee_usd: 0.0,
                    fee_status: FeeStatus::ConfirmedZero,
                    ts_ms: now_ms + dt,
                    reason: None,
                },
                &st,
            )
            .await
            .unwrap();
    }

    let pos_mid = engine.positions.values().next().unwrap();
    assert!((pos_mid.long_qty - 0.8).abs() < 1e-6);
    assert!((pos_mid.short_qty - 0.8).abs() < 1e-6);
    // Duplicate 0.3 MUST NOT trigger an extra hedge order (only 2 hedges: 0.3 + 0.5)
    assert_eq!(risex_mock.placed_orders.lock().unwrap().len(), 2);

    // Timeout triggers cancel request; because cancel_confirmed == false, active_maker_order MUST be retained!
    engine.on_tick(&st, now_ms + 10_000).await.unwrap();
    assert!(engine.positions.values().next().unwrap().active_maker_order.is_some());

    // Final 0.2 fills during cancel race -> terminal Filled with cum = 1.0 (fresh market book at t+10.2s)
    let st_late = base_sol_state(now_ms + 10_200, -0.00002, 0.00022);
    engine
        .on_order_update(
            OrderUpdateEvent {
                client_order_id: mk.client_order_id.clone(),
                exchange_order_id: mk.exchange_order_id.clone(),
                venue: Venue::Bulk,
                symbol: "SOL".into(),
                status: OrderStatus::Filled,
                cum_filled_qty: 1.0,
                avg_fill_px: 184.97,
                cum_fee_usd: 0.0,
                fee_status: FeeStatus::ConfirmedZero,
                ts_ms: now_ms + 10_200,
                reason: None,
            },
            &st_late,
        )
        .await
        .unwrap();

    let pos_final = engine.positions.values().next().unwrap();
    assert!((pos_final.long_qty - 1.0).abs() < 1e-6);
    assert!((pos_final.short_qty - 1.0).abs() < 1e-6);
    assert_eq!(pos_final.state, PairState::PairedActive);
    assert!(pos_final.active_maker_order.is_none());
}

/// P0-2 + P1-4: Fault injection — BULK Leg-1 fills, RiseX Leg-2 times out (both Maker+Taker & DualTaker).
/// Leg-1 exposure + unconfirmed Leg-2 order are persisted, new opens blocked, and restart recovers state!
#[tokio::test]
async fn test_p0_2_and_p1_4_second_leg_timeout_preserves_leg1_and_recovers_on_restart() {
    for mode in [ExecutionMode::MakerTaker, ExecutionMode::DualTaker] {
        let mut cfg = test_cfg();
        cfg.strategy.execution_mode = mode;

        let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Filled, 0.0));
        let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));
        *risex_mock.fail_place.lock().unwrap() = true; // Inject timeout on Leg 2!

        let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
        map.insert(Venue::Bulk, bulk_mock.clone());
        map.insert(Venue::Risex, risex_mock.clone());

        let dir = tempdir().unwrap();
        let now_ms = 1_700_000_000_000i64;
        let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl.json"), now_ms / 1000).unwrap();
        let ledger = LedgerStore::open(dir.path(), "p02.db", "p02.jsonl").unwrap();
        let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
        let mut engine = Arb5Engine::new(cfg.clone(), risk, router, ledger);
        let st = base_sol_state(now_ms, -0.00002, 0.00022);

        engine.on_tick(&st, now_ms).await.unwrap();

        // Leg-1 MUST be preserved, Leg-2 Unknown order MUST be saved, state == ReconcileRequired, opens paused
        assert_eq!(engine.positions.len(), 1);
        let pos = engine.positions.values().next().unwrap();
        assert!(pos.long_qty > 0.0);
        assert_eq!(pos.short_qty, 0.0);
        assert_eq!(pos.state, PairState::ReconcileRequired);
        assert_eq!(pos.pending_orders.len(), 1);
        assert_eq!(pos.pending_orders[0].status, OrderStatus::Unknown);
        assert!(!engine.risk.new_opens_allowed());

        // Simulate process restart: reload from SQLite (P1-4)
        let risk2 = RiskManager::new(cfg.risk.clone(), dir.path().join("sl2.json"), now_ms / 1000).unwrap();
        let ledger2 = LedgerStore::open(dir.path(), "p02.db", "p02.jsonl").unwrap();
        let router2 = ExecutionRouter::new_paper(cfg.clone());
        let mut engine2 = Arb5Engine::new(cfg, risk2, router2, ledger2);
        engine2.recover_from_storage(now_ms + 5000).await.unwrap();

        assert_eq!(engine2.positions.len(), 1);
        let rec_pos = engine2.positions.values().next().unwrap();
        assert!((rec_pos.long_qty - pos.long_qty).abs() < 1e-9);
        assert_eq!(rec_pos.state, PairState::ReconcileRequired);
        assert!(!engine2.risk.new_opens_allowed());
    }
}

/// P0-3: Fault injection — after pairing, remove RiseX book & zero both funding rates to trigger exit.
/// Long closes to 0, Short MUST remain non-zero with state `Closing` (NEVER `Flat`!).
/// When RiseX book returns, engine reduces ONLY the remaining Short and then transitions to `Flat`.
#[tokio::test]
async fn test_p0_3_missing_book_during_exit_retains_residual_until_confirmed_flat() {
    let cfg = test_cfg();
    let dir = tempdir().unwrap();
    let now_ms = 1_700_000_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "p03.db", "p03.jsonl").unwrap();
    let mut router = ExecutionRouter::new_paper(cfg.clone());
    router.paper.auto_fill_maker = true;
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    let mut st = base_sol_state(now_ms, -0.00002, 0.00022);
    engine.on_tick(&st, now_ms).await.unwrap();
    let opened = engine.positions.values().next().unwrap().clone();
    assert_eq!(opened.state, PairState::PairedActive);
    assert!(opened.short_qty > 0.0);

    // Inject fault: remove RiseX book and set both funding rates to 0
    st.books.remove(&(Venue::Risex, "SOL".into()));
    st.fundings.get_mut(&(Venue::Bulk, "SOL".into())).unwrap().rate_1h_dec = 0.0;
    st.fundings.get_mut(&(Venue::Risex, "SOL".into())).unwrap().rate_1h_dec = 0.0;

    // Run ticks until exit triggers (exit_confirm_ticks = 2)
    engine.on_tick(&st, now_ms + 1000).await.unwrap();
    engine.on_tick(&st, now_ms + 2000).await.unwrap();

    let after_fault = engine.positions.values().next().unwrap();
    assert_eq!(after_fault.long_qty, 0.0);
    assert!((after_fault.short_qty - opened.short_qty).abs() < 1e-9);
    assert_ne!(after_fault.state, PairState::Flat);
    assert_eq!(after_fault.state, PairState::Closing);

    // Restore RiseX book -> next tick reduces residual Short and confirms Flat!
    let restored = base_sol_state(now_ms + 3000, 0.0, 0.0);
    engine.on_tick(&restored, now_ms + 3000).await.unwrap();
    let after_recover = engine.positions.values().next().unwrap();
    assert_eq!(after_recover.long_qty, 0.0);
    assert_eq!(after_recover.short_qty, 0.0);
    assert_eq!(after_recover.state, PairState::Flat);
}

/// P0-6: StopLoss latch blocks ALL new opens while STILL managing/closing existing positions!
#[tokio::test]
async fn test_p0_6_stop_loss_halts_new_opens_but_continues_managing_residual_positions() {
    let cfg = test_cfg();
    let dir = tempdir().unwrap();
    let now_ms = 1_700_000_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "p06.db", "p06.jsonl").unwrap();
    let mut router = ExecutionRouter::new_paper(cfg.clone());
    router.paper.auto_fill_maker = true;
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    let st = base_sol_state(now_ms, -0.00002, 0.00022);
    engine.on_tick(&st, now_ms).await.unwrap();
    assert_eq!(engine.positions.values().next().unwrap().state, PairState::PairedActive);

    // Trigger StopLoss via realized loss exceeding hourly_stop_loss_usd ($150)
    engine.realized_pnl_usd = -200.0;
    engine.on_tick(&st, now_ms + 2000).await.unwrap();

    assert!(engine.risk.halted);
    assert!(!engine.risk.new_opens_allowed());
    // Active pair MUST have been actively managed & closed (not abandoned!)
    let pos = engine.positions.values().next().unwrap();
    assert_eq!(pos.state, PairState::Flat);
    assert_eq!(pos.long_qty, 0.0);
    assert_eq!(pos.short_qty, 0.0);

    // Subsequent ticks MUST NOT open any new pair
    engine.on_tick(&st, now_ms + 4000).await.unwrap();
    assert_eq!(
        engine
            .positions
            .values()
            .filter(|p| p.state != PairState::Flat)
            .count(),
        0
    );
}

/// P1-5: With default target_pair_notional_usd = 1000 and max_unhedged_usd = 500,
/// first leg MUST shrink to <= $500 and quantize to common step size.
#[tokio::test]
async fn test_p1_5_unhedged_budget_shrinks_first_leg_and_quantizes_step() {
    let cfg = test_cfg(); // target = 1000, max_unhedged = 500
    let dir = tempdir().unwrap();
    let now_ms = 1_700_000_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "p15.db", "p15.jsonl").unwrap();
    let mut router = ExecutionRouter::new_paper(cfg.clone());
    router.paper.auto_fill_maker = true;
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    let st = base_sol_state(now_ms, -0.00002, 0.00022);
    engine.on_tick(&st, now_ms).await.unwrap();
    let pos = engine.positions.values().next().unwrap();
    let notional = pos.long_qty * 185.01;
    assert!(notional <= 500.0 + 1e-6, "notional={notional} exceeded max_unhedged_usd=500");
    // Step size = 0.1 -> 500 / 185.01 = 2.702 -> quantized floor = 2.7 SOL
    assert!((pos.long_qty - 2.7).abs() < 1e-9, "qty={}", pos.long_qty);
    assert!((pos.short_qty - 2.7).abs() < 1e-9);
}

/// P1-6: Shutdown cancels ONLY strategy-owned orders, leaving other strategies' orders on shared account untouched!
#[tokio::test]
async fn test_p1_6_shutdown_cancels_only_strategy_owned_orders() {
    let cfg = test_cfg();
    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_000_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "p16.db", "p16.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    let st = base_sol_state(now_ms, -0.00002, 0.00022);
    engine.on_tick(&st, now_ms).await.unwrap();
    let my_oid = engine
        .positions
        .values()
        .next()
        .unwrap()
        .active_maker_order
        .as_ref()
        .unwrap()
        .exchange_order_id
        .clone();

    // Shutdown: MUST cancel ONLY `my_oid` (never account-wide cancel_all affecting "other-strategy-oid")
    engine.shutdown(now_ms + 1000).await;
    let cancelled = bulk_mock.cancelled_oids.lock().unwrap().clone();
    assert_eq!(cancelled, vec![my_oid]);
    assert!(risex_mock.cancelled_oids.lock().unwrap().is_empty());
}

/// P2-1 + P2-4: Entry/exit fees + deduplicated funding settlements reconcile identically across restart,
/// and all 4 orders (2 open + 2 close) within the same millisecond have unique client_order_ids!
#[tokio::test]
async fn test_p2_1_and_p2_4_funding_dedup_equity_reconcile_and_unique_order_ids() {
    let cfg = test_cfg();
    let dir = tempdir().unwrap();
    let now_ms = 1_700_000_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "p21.db", "p21.jsonl").unwrap();
    let mut router = ExecutionRouter::new_paper(cfg.clone());
    router.paper.auto_fill_maker = true;
    let mut engine = Arb5Engine::new(cfg.clone(), risk, router, ledger);

    let st = base_sol_state(now_ms, -0.00002, 0.00022);
    engine.on_tick(&st, now_ms).await.unwrap();
    let pair_id = engine.positions.values().next().unwrap().pair_id.clone();

    // Apply 2 funding settlements + 1 duplicate replay
    assert!(engine
        .apply_funding_settlement(FundingSettlement {
            settlement_id: "fs-1".into(),
            pair_id: pair_id.clone(),
            venue: Venue::Risex,
            symbol: "SOL".into(),
            amount_usd: 1.25,
            ts_ms: now_ms + 3600_000,
            recorded_ms: Some(now_ms + 3600_500),
        })
        .unwrap());
    assert!(!engine
        .apply_funding_settlement(FundingSettlement {
            settlement_id: "fs-1".into(), // Duplicate!
            pair_id: pair_id.clone(),
            venue: Venue::Risex,
            symbol: "SOL".into(),
            amount_usd: 1.25,
            ts_ms: now_ms + 3600_000,
            recorded_ms: Some(now_ms + 3601_000),
        })
        .unwrap());
    assert!(engine
        .apply_funding_settlement(FundingSettlement {
            settlement_id: "fs-2".into(),
            pair_id: pair_id.clone(),
            venue: Venue::Risex,
            symbol: "SOL".into(),
            amount_usd: 0.75,
            ts_ms: now_ms + 7200_000,
            recorded_ms: Some(now_ms + 7200_500),
        })
        .unwrap());

    // Close both legs in the SAME timestamp millisecond
    let st_close = base_sol_state(now_ms, 0.0, 0.0);
    engine.on_tick(&st_close, now_ms).await.unwrap();
    engine.on_tick(&st_close, now_ms).await.unwrap();

    // P2-4: All 4 orders (2 open + 2 close) MUST be preserved as 4 distinct rows in SQLite!
    assert_eq!(engine.ledger.order_count(), 4);

    let eq_before_restart = engine.compute_equity_usd(&st_close);
    let realized_before = engine.realized_pnl_usd;
    // Entry fees + exit fees were deducted, and +$2.00 funding was added (NOT $3.25)
    assert!(realized_before > 1.0 && realized_before < 2.0, "realized={realized_before}");

    // Restart and verify recovered equity matches to the cent
    let risk2 = RiskManager::new(cfg.risk.clone(), dir.path().join("sl2.json"), now_ms / 1000).unwrap();
    let ledger2 = LedgerStore::open(dir.path(), "p21.db", "p21.jsonl").unwrap();
    let router2 = ExecutionRouter::new_paper(cfg.clone());
    let mut engine2 = Arb5Engine::new(cfg, risk2, router2, ledger2);
    engine2.recover_from_storage(now_ms + 1000).await.unwrap();
    assert!((engine2.compute_equity_usd(&st_close) - eq_before_restart).abs() < 1e-9);
}

/// P2-3: Paper Maker rests with 0 immediate fill by default; Paper IOC with thin depth fills only available depth.
#[tokio::test]
async fn test_p2_3_paper_realistic_maker_resting_and_ioc_depth_cap() {
    let cfg = test_cfg();
    let router = ExecutionRouter::new_paper(cfg.clone()); // auto_fill_maker == false by default
    let now_ms = 1_700_000_000_000i64;
    let mut st = base_sol_state(now_ms, -0.00002, 0.00022);
    // Thin book on RiseX: only 2.0 SOL available on bids
    st.books.get_mut(&(Venue::Risex, "SOL".into())).unwrap().bids = vec![[184.99, 2.0]];

    let mk_req = OrderRequest {
        client_order_id: "mk-1".into(),
        venue: Venue::Bulk,
        symbol: "SOL".into(),
        raw_symbol: "SOL-USD".into(),
        market_id: "SOL-USD".into(),
        side: Side::Buy,
        order_type: OrderType::Alo,
        price: 184.97,
        qty: 5.0,
        reduce_only: false,
        tick_size: 0.01,
        step_size: 0.1,
    };
    let mk_ack = router.place_order(&mk_req, &st).await.unwrap();
    assert_eq!(mk_ack.status, OrderStatus::Resting);
    assert_eq!(mk_ack.filled_qty, 0.0);

    let ioc_req = OrderRequest {
        client_order_id: "ioc-1".into(),
        venue: Venue::Risex,
        symbol: "SOL".into(),
        raw_symbol: "SOL-USD".into(),
        market_id: "3".into(),
        side: Side::Sell,
        order_type: OrderType::Ioc,
        price: 184.50,
        qty: 5.0,
        reduce_only: false,
        tick_size: 0.01,
        step_size: 0.1,
    };
    let ioc_ack = router.place_order(&ioc_req, &st).await.unwrap();
    assert_eq!(ioc_ack.status, OrderStatus::PartiallyFilled);
    assert!((ioc_ack.filled_qty - 2.0).abs() < 1e-9);
}

#[test]
fn test_mainnet_safety_gate_dual_switch() {
    let cfg = test_cfg();
    assert!(enforce_mainnet_safety_gate(&cfg, "mainnet", true, false).is_err());
    assert!(enforce_mainnet_safety_gate(&cfg, "paper", true, false).is_err());
    assert!(enforce_mainnet_safety_gate(&cfg, "mainnet", true, true).is_ok());
    assert!(enforce_mainnet_safety_gate(&cfg, "paper", false, false).is_ok());
}

/// R2-01: Normal `on_tick` (without calling `on_order_update` directly!) discovers Maker fill via active polling
/// and dispatches exactly 1 hedge order.
#[tokio::test]
async fn test_r2_01_normal_tick_discovers_maker_fill_without_direct_callback() {
    let mut cfg = test_cfg();
    cfg.risk.max_unhedged_usd = 200.0;
    cfg.risk.target_pair_notional_usd = 186.0;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_000_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "r201.db", "r201.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);
    let st = base_sol_state(now_ms, -0.00002, 0.00022);

    // Tick 1: places resting 1.0 SOL Maker order
    engine.on_tick(&st, now_ms).await.unwrap();
    assert_eq!(engine.positions.values().next().unwrap().state, PairState::MakerResting);
    assert_eq!(risex_mock.placed_orders.lock().unwrap().len(), 0);

    // Exchange now reports Filled 1.0 SOL on query_order; drive ONLY `on_tick` 1s later!
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::Filled, 1.0, 184.97));
    engine.on_tick(&st, now_ms + 1000).await.unwrap();

    let pos = engine.positions.values().next().unwrap();
    assert!((pos.long_qty - 1.0).abs() < 1e-6);
    assert!((pos.short_qty - 1.0).abs() < 1e-6);
    assert_eq!(pos.state, PairState::PairedActive);
    assert_eq!(risex_mock.placed_orders.lock().unwrap().len(), 1);
}

/// R2-02: Maker fills 0.3 SOL, first hedge times out (`Unknown`). Sending a duplicate 0.3 SOL report
/// MUST NOT submit a second blind hedge! Once `query_order` resolves the first hedge as Filled (or Cancelled),
/// engine reconciles cleanly and only hedges actual shortfall.
#[tokio::test]
async fn test_r2_02_no_double_hedge_on_timeout_and_resolves_shortfall_only() {
    let mut cfg = test_cfg();
    cfg.risk.max_unhedged_usd = 200.0;
    cfg.risk.target_pair_notional_usd = 186.0;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));
    *risex_mock.fail_place.lock().unwrap() = true; // First hedge times out!

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_000_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "r202.db", "r202.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);
    let st = base_sol_state(now_ms, -0.00002, 0.00022);

    engine.on_tick(&st, now_ms).await.unwrap();
    let mk = engine
        .positions
        .values()
        .next()
        .unwrap()
        .active_maker_order
        .clone()
        .unwrap();

    // Report 0.3 SOL fill -> triggers 1st hedge which times out & records 1 Unknown pending order
    let upd = OrderUpdateEvent {
        client_order_id: mk.client_order_id.clone(),
        exchange_order_id: mk.exchange_order_id.clone(),
        venue: Venue::Bulk,
        symbol: "SOL".into(),
        status: OrderStatus::PartiallyFilled,
        cum_filled_qty: 0.3,
        avg_fill_px: 184.97,
        cum_fee_usd: 0.0,
        fee_status: FeeStatus::ConfirmedZero,
        ts_ms: now_ms + 200,
        reason: None,
    };
    engine.on_order_update(upd.clone(), &st).await.unwrap();
    assert_eq!(risex_mock.placed_orders.lock().unwrap().len(), 1);
    assert_eq!(engine.positions.values().next().unwrap().pending_orders.len(), 1);

    // Send duplicate 0.3 SOL report while 1st hedge is Unknown -> MUST NOT submit a 2nd hedge!
    engine.on_order_update(upd, &st).await.unwrap();
    assert_eq!(risex_mock.placed_orders.lock().unwrap().len(), 1);
    assert_eq!(engine.positions.values().next().unwrap().pending_orders.len(), 1);

    // Now resolve the Unknown hedge via `on_tick` active reconciliation (suppose it actually filled 0.1, then cancelled)
    *risex_mock.fail_place.lock().unwrap() = false;
    *risex_mock.query_override.lock().unwrap() = Some((OrderStatus::Cancelled, 0.1, 184.99));
    engine.on_tick(&st, now_ms + 500).await.unwrap();

    // Only the actual shortfall (0.2 SOL) should have been hedged in a single follow-up order!
    let placed = risex_mock.placed_orders.lock().unwrap().clone();
    assert_eq!(placed.len(), 2);
    assert!((placed[1].qty - 0.2).abs() < 1e-6, "shortfall qty={}", placed[1].qty);
    let pos = engine.positions.values().next().unwrap();
    assert!((pos.long_qty - 0.3).abs() < 1e-6);
    assert!((pos.short_qty - 0.3).abs() < 1e-6);
}

/// R2-03: Partial fill (0.3 SOL) + hedge (0.3 SOL) + cancel remainder (0.7 SOL) MUST transition to `PairedActive`,
/// and subsequent carry drop or StopLoss MUST close both legs cleanly to `Flat`.
#[tokio::test]
async fn test_r2_03_partial_fill_plus_cancel_transitions_to_paired_active_and_exits() {
    let mut cfg = test_cfg();
    cfg.risk.max_unhedged_usd = 200.0;
    cfg.risk.target_pair_notional_usd = 186.0;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_000_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "r203.db", "r203.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);
    let st = base_sol_state(now_ms, -0.00002, 0.00022);

    engine.on_tick(&st, now_ms).await.unwrap();
    let mk = engine
        .positions
        .values()
        .next()
        .unwrap()
        .active_maker_order
        .clone()
        .unwrap();

    // 0.3 SOL partial fill + hedge
    engine
        .on_order_update(
            OrderUpdateEvent {
                client_order_id: mk.client_order_id.clone(),
                exchange_order_id: mk.exchange_order_id.clone(),
                venue: Venue::Bulk,
                symbol: "SOL".into(),
                status: OrderStatus::PartiallyFilled,
                cum_filled_qty: 0.3,
                avg_fill_px: 184.97,
                cum_fee_usd: 0.0,
                fee_status: FeeStatus::ConfirmedZero,
                ts_ms: now_ms + 200,
                reason: None,
            },
            &st,
        )
        .await
        .unwrap();

    // Timeout cancels remaining 0.7 SOL -> MUST transition to PairedActive (NOT stuck in MakerResting!)
    engine.on_tick(&st, now_ms + 10_000).await.unwrap();
    let pos = engine.positions.values().next().unwrap();
    assert_eq!(pos.state, PairState::PairedActive);
    assert!(pos.active_maker_order.is_none());
    assert!((pos.long_qty - 0.3).abs() < 1e-6);
    assert!((pos.short_qty - 0.3).abs() < 1e-6);

    // Carry drops to 0 -> PairedActive closes both legs cleanly to Flat!
    let st_zero = base_sol_state(now_ms + 11_000, 0.0, 0.0);
    *bulk_mock.place_status.lock().unwrap() = OrderStatus::Filled;
    engine.on_tick(&st_zero, now_ms + 11_000).await.unwrap();
    engine.on_tick(&st_zero, now_ms + 12_000).await.unwrap();
    let pos_end = engine.positions.values().next().unwrap();
    assert_eq!(pos_end.state, PairState::Flat);
    assert_eq!(pos_end.long_qty, 0.0);
    assert_eq!(pos_end.short_qty, 0.0);
}

/// R2-04: Orphan active `tracked_order` whose position row was saved as `Flat` MUST be recovered on startup,
/// re-attached as `ReconcileRequired`, and pause new opens!
#[tokio::test]
async fn test_r2_04_recover_orphan_active_order_when_position_is_flat() {
    let cfg = test_cfg();
    let dir = tempdir().unwrap();
    let now_ms = 1_700_000_000_000i64;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));
    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "r204.db", "r204.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg.clone(), risk, router, ledger);
    let st = base_sol_state(now_ms, -0.00002, 0.00022);

    // Place resting Maker order (persisted in both `positions` and `tracked_orders`)
    engine.on_tick(&st, now_ms).await.unwrap();

    // Simulate crash inconsistency: overwrite `positions` row as Flat with no embedded order,
    // while `tracked_orders` still holds the active Resting order!
    let mut corrupted = engine.positions.values().next().unwrap().clone();
    corrupted.state = PairState::Flat;
    corrupted.active_maker_order = None;
    engine.ledger.upsert_position(&corrupted).unwrap();
    drop(engine);

    // Restart with empty exchange snapshot -> MUST recover orphan order & pause opens!
    let risk2 = RiskManager::new(cfg.risk.clone(), dir.path().join("sl2.json"), now_ms / 1000).unwrap();
    let ledger2 = LedgerStore::open(dir.path(), "r204.db", "r204.jsonl").unwrap();
    let router2 = ExecutionRouter::new_paper(cfg.clone());
    let mut engine2 = Arb5Engine::new(cfg, risk2, router2, ledger2);
    engine2.recover_from_storage(now_ms + 2000).await.unwrap();

    assert_eq!(engine2.positions.len(), 1);
    let rec = engine2.positions.values().next().unwrap();
    assert_eq!(rec.state, PairState::ReconcileRequired);
    assert!(rec.active_maker_order.is_some());
    assert!(!engine2.risk.new_opens_allowed());
}

/// P0 Bidirectional Snapshot Reconciliation: detects venue-only positions & untracked open orders!
#[tokio::test]
async fn test_r2_p0_bidirectional_snapshot_reconciliation() {
    let cfg = test_cfg();
    let dir = tempdir().unwrap();
    let now_ms = 1_700_000_000_000i64;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    let mut snap = VenueSnapshot {
        venue: Some(Venue::Bulk),
        ..Default::default()
    };
    snap.positions.insert("ETH".into(), 1.5); // Venue-only position not in local DB!
    snap.open_order_ids.push("untracked-oid-99".into());
    *bulk_mock.snapshot_override.lock().unwrap() = Some(snap);

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock);

    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "snap.db", "snap.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    engine.recover_from_storage(now_ms).await.unwrap();
    assert!(!engine.risk.new_opens_allowed());
}

/// P1 LCM common step size (0.02 & 0.03 -> 0.06) + RISEx strict nonce & cancel response validation.
#[test]
fn test_r2_p1_lcm_common_step_size_and_risex_strict_nonce_cancel() {
    use crate::execution::risex::RisexExecutor;
    use crate::types::common_step_size;
    use serde_json::json;

    let lcm = common_step_size(0.02, 0.03);
    assert!((lcm - 0.06).abs() < 1e-9, "expected 0.06, got {lcm}");

    // Missing nonce_anchor or current_bitmap_index MUST error (no silent zero fallback!)
    assert!(RisexExecutor::parse_nonce_state(&json!({})).is_err());
    assert!(RisexExecutor::parse_nonce_state(&json!({"nonce_anchor": 5})).is_err());
    assert_eq!(
        RisexExecutor::parse_nonce_state(&json!({"nonce_anchor": "12", "current_bitmap_index": 3})).unwrap(),
        (12, 3)
    );

    // HTTP 200 with empty/pending body MUST NOT confirm cancel!
    let ack_pending = RisexExecutor::parse_cancel_response(true, 200, &json!({"status": "pending"}));
    assert!(!ack_pending.confirmed_cancelled);
    let ack_err = RisexExecutor::parse_cancel_response(true, 200, &json!({"error": "order_filled"}));
    assert!(!ack_err.confirmed_cancelled);
    let ack_ok = RisexExecutor::parse_cancel_response(true, 200, &json!({"status": "cancelled"}));
    assert!(ack_ok.confirmed_cancelled);
}

/// P2-3: Paper market tick naturally fills resting Maker order when market touches quote,
/// discovered cleanly through normal `on_tick`!
#[tokio::test]
async fn test_r2_p2_paper_market_tick_drives_maker_fill_through_on_tick() {
    let cfg = test_cfg();
    let dir = tempdir().unwrap();
    let now_ms = 1_700_000_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "p23_loop.db", "p23_loop.jsonl").unwrap();
    let router = ExecutionRouter::new_paper(cfg.clone()); // auto_fill_maker == false!
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    let mut st = base_sol_state(now_ms, -0.00002, 0.00022);
    // Tick 1: places resting Maker Buy on Bulk at 184.97
    engine.on_tick(&st, now_ms).await.unwrap();
    assert_eq!(engine.positions.values().next().unwrap().state, PairState::MakerResting);

    // Market dips so Bulk best_ask touches 184.97 -> next `on_tick` matches Maker & hedges on RiseX!
    st.books.get_mut(&(Venue::Bulk, "SOL".into())).unwrap().asks = vec![[184.97, 50.0]];
    engine.on_tick(&st, now_ms + 500).await.unwrap();

    let pos = engine.positions.values().next().unwrap();
    assert_eq!(pos.state, PairState::PairedActive);
    assert!(pos.long_qty > 0.0);
    assert!((pos.long_qty - pos.short_qty).abs() < 1e-6);
}

/// R3-01: Completing an unrelated SOL hedge order MUST NEVER clear account-level pause reasons
/// (ETH position mismatch, snapshot failure, or untracked open order) until a fresh snapshot reconciles them!
#[tokio::test]
async fn test_r3_01_unrelated_order_completion_never_clears_account_discrepancies() {
    for case in ["eth_mismatch", "snapshot_fail", "untracked_order"] {
        let mut cfg = test_cfg();
        cfg.risk.max_unhedged_usd = 200.0;
        cfg.risk.target_pair_notional_usd = 186.0;

        let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Filled, 0.0));
        let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Submitted, 3.5));

        let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
        map.insert(Venue::Bulk, bulk_mock.clone());
        map.insert(Venue::Risex, risex_mock.clone());

        let dir = tempdir().unwrap();
        let now_ms = 1_700_000_000_000i64;
        let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl.json"), now_ms / 1000).unwrap();
        let ledger = LedgerStore::open(dir.path(), "r301.db", "r301.jsonl").unwrap();
        let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
        let mut engine = Arb5Engine::new(cfg.clone(), risk, router, ledger);
        let st = base_sol_state(now_ms, -0.00002, 0.00022);

        // Step 1: BULK fills 1 SOL, RiseX hedge returns Submitted
        engine.on_tick(&st, now_ms).await.unwrap();
        assert_eq!(engine.positions.values().next().unwrap().state, PairState::ReconcileRequired);

        // Step 2: Configure account discrepancy on BULK snapshot and run recover_from_storage
        match case {
            "eth_mismatch" => {
                let mut snap = VenueSnapshot { venue: Some(Venue::Bulk), ..Default::default() };
                snap.positions.insert("SOL".into(), 1.0);
                snap.positions.insert("ETH".into(), 1.5);
                *bulk_mock.snapshot_override.lock().unwrap() = Some(snap);
            }
            "snapshot_fail" => {
                *bulk_mock.fail_snapshot.lock().unwrap() = true;
            }
            "untracked_order" => {
                let mut snap = VenueSnapshot { venue: Some(Venue::Bulk), ..Default::default() };
                snap.positions.insert("SOL".into(), 1.0);
                snap.open_order_ids.push("foreign-oid-888".into());
                *bulk_mock.snapshot_override.lock().unwrap() = Some(snap);
            }
            _ => unreachable!(),
        }

        engine.recover_from_storage(now_ms + 500).await.unwrap();
        assert!(!engine.risk.new_opens_allowed(), "case={case} must pause opens after recovery");

        // Step 3: RiseX reports SOL hedge Filled -> run tick -> account discrepancy STILL exists!
        *risex_mock.query_override.lock().unwrap() = Some((OrderStatus::Filled, 1.0, 184.99));
        engine.on_tick(&st, now_ms + 1000).await.unwrap();

        let pos = engine.positions.values().next().unwrap();
        assert_eq!(pos.state, PairState::PairedActive);
        assert!((pos.short_qty - 1.0).abs() < 1e-6);
        assert!(
            !engine.risk.new_opens_allowed(),
            "R3-01 FAILED on case={case}: completing SOL hedge wrongly cleared account pause!"
        );

        // Step 4: Only when fresh snapshot actually resolves the discrepancy does account pause clear!
        *bulk_mock.fail_snapshot.lock().unwrap() = false;
        let mut clean_bulk = VenueSnapshot { venue: Some(Venue::Bulk), ..Default::default() };
        clean_bulk.positions.insert("SOL".into(), 1.0);
        *bulk_mock.snapshot_override.lock().unwrap() = Some(clean_bulk);
        let mut clean_risex = VenueSnapshot { venue: Some(Venue::Risex), ..Default::default() };
        clean_risex.positions.insert("SOL".into(), -1.0);
        *risex_mock.snapshot_override.lock().unwrap() = Some(clean_risex);

        engine.reconcile_account_snapshots(now_ms + 2000).await;
        assert!(
            engine.risk.new_opens_allowed(),
            "case={case}: opens should resume only after fresh snapshot reconciles"
        );
    }
}

/// R3-02: Partial fill (0.3 SOL) on a pending hedge order MUST continue polling on subsequent ticks
/// until terminal Filled (1.0 SOL) (or terminal Cancelled with 0.3 SOL -> hedges only remaining 0.7).
#[tokio::test]
async fn test_r3_02_continuous_polling_through_partial_fill_to_terminal() {
    // Subcase A: Submitted -> PartiallyFilled (0.3) -> Filled (1.0)
    {
        let mut cfg = test_cfg();
        cfg.risk.max_unhedged_usd = 200.0;
        cfg.risk.target_pair_notional_usd = 186.0;

        let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Filled, 0.0));
        let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Submitted, 3.5));

        let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
        map.insert(Venue::Bulk, bulk_mock);
        map.insert(Venue::Risex, risex_mock.clone());

        let dir = tempdir().unwrap();
        let now_ms = 1_700_000_000_000i64;
        let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl.json"), now_ms / 1000).unwrap();
        let ledger = LedgerStore::open(dir.path(), "r302a.db", "r302a.jsonl").unwrap();
        let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
        let mut engine = Arb5Engine::new(cfg, risk, router, ledger);
        let st = base_sol_state(now_ms, -0.00002, 0.00022);

        engine.on_tick(&st, now_ms).await.unwrap();

        // Tick +1s: PartiallyFilled 0.3 SOL
        *risex_mock.query_override.lock().unwrap() = Some((OrderStatus::PartiallyFilled, 0.3, 184.99));
        engine.on_tick(&st, now_ms + 1000).await.unwrap();
        assert!((engine.positions.values().next().unwrap().short_qty - 0.3).abs() < 1e-6);
        assert_eq!(engine.positions.values().next().unwrap().pending_orders.len(), 1);

        // Tick +2s: Filled 1.0 SOL -> MUST keep polling and capture full 1.0 SOL with NO duplicate hedge!
        *risex_mock.query_override.lock().unwrap() = Some((OrderStatus::Filled, 1.0, 184.99));
        engine.on_tick(&st, now_ms + 2000).await.unwrap();

        let pos = engine.positions.values().next().unwrap();
        assert!((pos.long_qty - 1.0).abs() < 1e-6);
        assert!((pos.short_qty - 1.0).abs() < 1e-6);
        assert_eq!(pos.pending_orders.len(), 0);
        assert_eq!(pos.state, PairState::PairedActive);
        assert_eq!(risex_mock.placed_orders.lock().unwrap().len(), 1);
    }

    // Subcase B: Submitted -> PartiallyFilled (0.3) -> Cancelled (0.3) => hedges ONLY remaining 0.7!
    {
        let mut cfg = test_cfg();
        cfg.risk.max_unhedged_usd = 200.0;
        cfg.risk.target_pair_notional_usd = 186.0;

        let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Filled, 0.0));
        let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Submitted, 3.5));

        let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
        map.insert(Venue::Bulk, bulk_mock);
        map.insert(Venue::Risex, risex_mock.clone());

        let dir = tempdir().unwrap();
        let now_ms = 1_700_000_000_000i64;
        let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl.json"), now_ms / 1000).unwrap();
        let ledger = LedgerStore::open(dir.path(), "r302b.db", "r302b.jsonl").unwrap();
        let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
        let mut engine = Arb5Engine::new(cfg, risk, router, ledger);
        let st = base_sol_state(now_ms, -0.00002, 0.00022);

        engine.on_tick(&st, now_ms).await.unwrap();
        *risex_mock.query_override.lock().unwrap() = Some((OrderStatus::PartiallyFilled, 0.3, 184.99));
        engine.on_tick(&st, now_ms + 1000).await.unwrap();

        // Next hedge order will fill immediately; current order terminates Cancelled at 0.3
        *risex_mock.place_status.lock().unwrap() = OrderStatus::Filled;
        *risex_mock.query_override.lock().unwrap() = Some((OrderStatus::Cancelled, 0.3, 184.99));
        engine.on_tick(&st, now_ms + 2000).await.unwrap();

        let placed = risex_mock.placed_orders.lock().unwrap().clone();
        assert_eq!(placed.len(), 2);
        assert!((placed[1].qty - 0.7).abs() < 1e-6, "expected 0.7 shortfall hedge, got {}", placed[1].qty);
        let pos = engine.positions.values().next().unwrap();
        assert!((pos.short_qty - 1.0).abs() < 1e-6);
        assert_eq!(pos.state, PairState::PairedActive);
    }
}

/// R3-03: DualTaker Leg 1 delayed fill (Submitted -> Filled 1.0, partial+cancel 0.4, zero-fill Cancelled)
/// properly triggers opposite Leg 2 Sell on RiseX (or zero orders on zero fill).
#[tokio::test]
async fn test_r3_03_dual_taker_delayed_leg1_triggers_leg2_sell() {
    for (case, terminal_st, fill_qty, expect_risex_orders, expect_final_state) in [
        ("full_fill", OrderStatus::Filled, 1.0, 1usize, PairState::PairedActive),
        ("partial_cancel", OrderStatus::Cancelled, 0.4, 1usize, PairState::PairedActive),
        ("zero_cancel", OrderStatus::Cancelled, 0.0, 0usize, PairState::Flat),
    ] {
        let mut cfg = test_cfg();
        cfg.strategy.execution_mode = ExecutionMode::DualTaker;
        cfg.risk.max_unhedged_usd = 200.0;
        cfg.risk.target_pair_notional_usd = 186.0;

        let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Submitted, 0.0));
        let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));

        let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
        map.insert(Venue::Bulk, bulk_mock.clone());
        map.insert(Venue::Risex, risex_mock.clone());

        let dir = tempdir().unwrap();
        let now_ms = 1_700_000_000_000i64;
        let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl.json"), now_ms / 1000).unwrap();
        let ledger = LedgerStore::open(dir.path(), "r303.db", "r303.jsonl").unwrap();
        let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
        let mut engine = Arb5Engine::new(cfg, risk, router, ledger);
        let st = base_sol_state(now_ms, -0.00002, 0.00022);

        // Tick 0: BULK EntryTaker returns Submitted (0 fill)
        engine.on_tick(&st, now_ms).await.unwrap();
        assert_eq!(risex_mock.placed_orders.lock().unwrap().len(), 0);

        // Tick +1s: BULK query returns terminal status & fill_qty
        *bulk_mock.query_override.lock().unwrap() = Some((terminal_st, fill_qty, 185.03));
        // For zero_cancel, zero the spread so clearing back to Flat doesn't immediately re-enter a brand new pair on the same tick
        let st_tick1 = if case == "zero_cancel" {
            base_sol_state(now_ms + 1000, 0.0, 0.0)
        } else {
            base_sol_state(now_ms + 1000, -0.00002, 0.00022)
        };
        engine.on_tick(&st_tick1, now_ms + 1000).await.unwrap();

        let risex_orders = risex_mock.placed_orders.lock().unwrap().clone();
        assert_eq!(risex_orders.len(), expect_risex_orders, "case={case}");
        if expect_risex_orders == 1 {
            assert_eq!(risex_orders[0].side, Side::Sell);
            assert!((risex_orders[0].qty - fill_qty).abs() < 1e-6);
        }
        let pos = engine.positions.values().next().unwrap();
        assert_eq!(pos.state, expect_final_state, "case={case}");
        assert!((pos.long_qty - fill_qty).abs() < 1e-6);
        assert!((pos.short_qty - fill_qty).abs() < 1e-6);
    }
}

/// R3-04: While RiseX hedge is Unknown/Submitted (`ReconcileRequired`), unhedged timeout (5s) emits
/// risk alert AND Maker timeout (8s) cancels the remaining 0.7 SOL BULK quote — without blind re-hedging!
#[tokio::test]
async fn test_r3_04_reconcile_required_still_enforces_unhedged_alert_and_maker_cancel_deadline() {
    let mut cfg = test_cfg();
    cfg.risk.max_unhedged_usd = 200.0;
    cfg.risk.target_pair_notional_usd = 186.0;
    cfg.strategy.unhedged_timeout_ms = 5_000;
    cfg.strategy.maker_quote_timeout_ms = 8_000;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    *bulk_mock.cancel_confirmed.lock().unwrap() = false; // Unconfirmed cancel must stay tracked!
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Submitted, 3.5));
    *risex_mock.query_override.lock().unwrap() = Some((OrderStatus::Unknown, 0.0, 0.0));

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_000_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "r304.db", "r304.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    // t=0s: BULK places 1 SOL resting Maker
    let st0 = base_sol_state(now_ms, -0.00002, 0.00022);
    engine.on_tick(&st0, now_ms).await.unwrap();

    // t=1s: BULK reports 0.3 SOL partial fill -> RiseX submits 0.3 hedge (Submitted -> ReconcileRequired)
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::PartiallyFilled, 0.3, 184.97));
    let st1 = base_sol_state(now_ms + 1_000, -0.00002, 0.00022);
    engine.on_tick(&st1, now_ms + 1_000).await.unwrap();
    assert_eq!(engine.positions.values().next().unwrap().state, PairState::ReconcileRequired);
    assert_eq!(risex_mock.placed_orders.lock().unwrap().len(), 1);

    // Run ticks every 1s from t=2s through t=12s
    for sec in 2..=12 {
        let t = now_ms + sec * 1_000;
        let st = base_sol_state(t, -0.00002, 0.00022);
        engine.on_tick(&st, t).await.unwrap();
        if sec == 6 {
            // 1s + 5s unhedged_timeout_ms reached -> risk alert MUST be recorded!
            let events = engine.ledger.risk_event_types();
            assert!(
                events.iter().any(|e| e == "UNHEDGED_TIMEOUT_WHILE_RECONCILING"),
                "expected UNHEDGED_TIMEOUT_WHILE_RECONCILING at sec=6, got {events:?}"
            );
        }
        if sec == 8 {
            // 0s + 8s maker_quote_timeout_ms reached -> BULK cancel MUST be requested!
            assert!(
                !bulk_mock.cancelled_oids.lock().unwrap().is_empty(),
                "expected BULK Maker cancel request at sec=8"
            );
        }
    }

    // Unconfirmed cancel MUST still keep active_maker_order tracked, and RiseX MUST NOT have duplicate hedge!
    assert_eq!(risex_mock.placed_orders.lock().unwrap().len(), 1);
    let pos = engine.positions.values().next().unwrap();
    assert!(pos.active_maker_order.is_some());
    assert_ne!(pos.state, PairState::Flat);

    // Late fill arrives on BULK (cum=0.5) while RiseX is still Unknown -> MUST NOT blindly re-hedge or report Flat!
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::PartiallyFilled, 0.5, 184.97));
    let st13 = base_sol_state(now_ms + 13_000, -0.00002, 0.00022);
    engine.on_tick(&st13, now_ms + 13_000).await.unwrap();
    assert_eq!(risex_mock.placed_orders.lock().unwrap().len(), 1);
    assert!((engine.positions.values().next().unwrap().long_qty - 0.5).abs() < 1e-6);
    assert_ne!(engine.positions.values().next().unwrap().state, PairState::Flat);
}

/// R3-05: Cumulative VWAP updates (0.5 @ 184.97 then 1.0 @ 184.96) MUST produce exact entry_px = 184.96
/// (incremental 0.5 @ 184.95), NOT 184.965, and handle duplicate/out-of-order reports & delayed fees cleanly.
#[tokio::test]
async fn test_r3_05_incremental_vwap_from_cumulative_notional_and_delayed_fee() {
    let mut cfg = test_cfg();
    cfg.risk.max_unhedged_usd = 200.0;
    cfg.risk.target_pair_notional_usd = 186.0;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 0.0));

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock);

    let dir = tempdir().unwrap();
    let now_ms = 1_700_000_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "r305.db", "r305.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);
    let st = base_sol_state(now_ms, -0.00002, 0.00022);

    engine.on_tick(&st, now_ms).await.unwrap();

    // Update 1: cum = 0.5 @ avg 184.97
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::PartiallyFilled, 0.5, 184.97));
    engine.on_tick(&st, now_ms + 1000).await.unwrap();
    assert!((engine.positions.values().next().unwrap().long_entry_px - 184.97).abs() < 1e-9);

    // Update 2: cum = 1.0 @ avg 184.96 (second 0.5 filled @ 184.95), with delayed fee $0.05
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::Filled, 1.0, 184.96));
    *bulk_mock.query_fee_override.lock().unwrap() = 0.05;
    engine.on_tick(&st, now_ms + 2000).await.unwrap();

    let pos = engine.positions.values().next().unwrap();
    assert!((pos.long_qty - 1.0).abs() < 1e-9);
    assert!(
        (pos.long_entry_px - 184.96).abs() < 1e-9,
        "R3-05 FAILED: expected exact VWAP 184.96, got {}",
        pos.long_entry_px
    );
    assert!((pos.realized_fees_usd - 0.05).abs() < 1e-9);
    assert!((engine.realized_pnl_usd - (-0.05)).abs() < 1e-9);
}

/// Round 3 Static Checks: RISEx query_order terminal resolution + Lighter cid->order_index lookup.
#[test]
fn test_r3_static_risex_and_lighter_order_query_resolution() {
    use crate::execution::lighter::parse_lighter_order_lookup;
    use crate::execution::risex::RisexExecutor;
    use serde_json::json;

    // RISEx status matrix
    assert_eq!(
        RisexExecutor::resolve_order_query_status(true, true, true, 0.0, 1.0),
        OrderStatus::Resting
    );
    assert_eq!(
        RisexExecutor::resolve_order_query_status(true, true, true, 0.3, 1.0),
        OrderStatus::PartiallyFilled
    );
    assert_eq!(
        RisexExecutor::resolve_order_query_status(true, false, true, 1.0, 1.0),
        OrderStatus::Filled
    );
    assert_eq!(
        RisexExecutor::resolve_order_query_status(true, false, true, 0.3, 1.0),
        OrderStatus::Cancelled
    );
    assert_eq!(
        RisexExecutor::resolve_order_query_status(true, false, true, 0.0, 1.0),
        OrderStatus::Cancelled
    );
    assert_eq!(
        RisexExecutor::resolve_order_query_status(false, false, true, 0.0, 1.0),
        OrderStatus::Unknown
    );

    // Lighter cid -> real exchange order_index resolution
    let q = OrderQuery {
        venue: Venue::Lighter,
        symbol: "SOL".into(),
        raw_symbol: "SOL".into(),
        market_id: "2".into(),
        client_order_id: "arb5-1".into(),
        exchange_order_id: "cid:12345:0xabc".into(),
        expected_qty: 1.0,
    };
    let active_body = json!({
        "orders": [{
            "client_order_index": 12345,
            "order_index": 987654321,
            "filled_base_amount": "0.0",
            "price": "185.00",
            "status": "open"
        }]
    });
    let ack = parse_lighter_order_lookup(&q, &active_body, true, 1000).unwrap();
    assert_eq!(ack.exchange_order_id, "987654321");
    assert_eq!(ack.status, OrderStatus::Resting);

    // Round 4 Static Check: RISEx empty/error response objects MUST parse as None -> Unknown (never Cancelled!)
    assert!(RisexExecutor::parse_open_orders_contains(&json!({}), "42").is_none());
    assert!(RisexExecutor::parse_open_orders_contains(&json!({"error": "rate_limit"}), "42").is_none());
    assert_eq!(
        RisexExecutor::parse_open_orders_contains(&json!({"orders": []}), "42"),
        Some(false)
    );
    assert!(RisexExecutor::parse_trade_history_fills(&json!({}), "42").is_none());
    assert!(RisexExecutor::parse_trade_history_fills(&json!({"success": false}), "42").is_none());
    assert_eq!(
        RisexExecutor::parse_trade_history_fills(&json!({"trades": []}), "42"),
        Some((0.0, 0.0, 0.0, FeeStatus::ConfirmedZero))
    );
}

/// R4-01: Identical exchange_order_id ("42") on BOTH BULK and RiseX MUST NOT misattribute RiseX's
/// fill to BULK's resting Maker order! Both legs must be 0.3 SOL, BULK Maker stays tracked, RiseX pending = 0.
#[tokio::test]
async fn test_r4_01_colliding_exchange_order_ids_across_venues_never_misattribute() {
    let mut cfg = test_cfg();
    cfg.risk.max_unhedged_usd = 200.0;
    cfg.risk.target_pair_notional_usd = 186.0;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    *bulk_mock.oid_override.lock().unwrap() = Some("42".into());
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Submitted, 3.5));
    *risex_mock.oid_override.lock().unwrap() = Some("42".into());

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_000_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "r401.db", "r401.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    // t=0: BULK places 1 SOL Maker with exchange_order_id = "42"
    let st0 = base_sol_state(now_ms, -0.00002, 0.00022);
    engine.on_tick(&st0, now_ms).await.unwrap();

    // t=1s: BULK reports 0.3 SOL partial fill -> RiseX submits 0.3 SOL hedge, ALSO gets exchange_order_id = "42"
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::PartiallyFilled, 0.3, 184.97));
    let st1 = base_sol_state(now_ms + 1000, -0.00002, 0.00022);
    engine.on_tick(&st1, now_ms + 1000).await.unwrap();
    assert_eq!(engine.positions.values().next().unwrap().pending_orders.len(), 1);

    // t=2s: BULK unchanged (0.3), RiseX confirms 0.3 SOL Filled on oid "42"!
    *risex_mock.query_override.lock().unwrap() = Some((OrderStatus::Filled, 0.3, 184.99));
    let st2 = base_sol_state(now_ms + 2000, -0.00002, 0.00022);
    engine.on_tick(&st2, now_ms + 2000).await.unwrap();

    let pos = engine.positions.values().next().unwrap();
    assert!((pos.long_qty - 0.3).abs() < 1e-6, "long_qty={}", pos.long_qty);
    assert!((pos.short_qty - 0.3).abs() < 1e-6, "short_qty={}", pos.short_qty);
    assert!(pos.active_maker_order.is_some(), "BULK 0.7 remaining Maker MUST still be tracked!");
    assert_eq!(pos.pending_orders.len(), 0, "RiseX pending order MUST be resolved to 0!");
}

/// R4-02: Crash after pre-submit atomic save (MakerResting + Submitted + empty exchange_order_id):
/// `recover_from_storage` MUST pause opens, and normal `on_tick` MUST query by `client_order_id`
/// and handle filled / never-reached / resting outcomes cleanly!
#[tokio::test]
async fn test_r4_02_recover_receiptless_presubmit_maker_order_pauses_and_queries_by_cid() {
    use crate::types::{AssetCategory, OrderRole, PairPosition, TrackedOrder};

    for (case, query_res, expect_long, expect_short, expect_state) in [
        ("already_filled", (OrderStatus::Filled, 1.0, 184.97), 1.0, 1.0, PairState::PairedActive),
        ("never_reached", (OrderStatus::Cancelled, 0.0, 0.0), 0.0, 0.0, PairState::Flat),
        ("resting_resolved", (OrderStatus::Resting, 0.0, 0.0), 0.0, 0.0, PairState::MakerResting),
    ] {
        let mut cfg = test_cfg();
        cfg.risk.max_unhedged_usd = 200.0;
        cfg.risk.target_pair_notional_usd = 186.0;

        let dir = tempdir().unwrap();
        let now_ms = 1_700_000_000_000i64;
        let mut ledger_init = LedgerStore::open(dir.path(), "r402.db", "r402.jsonl").unwrap();

        // Simulate exact pre-submit snapshot before crash: MakerResting + Submitted + empty exchange_order_id!
        let ord = TrackedOrder {
            client_order_id: "arb5-crash-mk-1".into(),
            exchange_order_id: String::new(),
            pair_id: "arb5-crash".into(),
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            raw_symbol: "SOL-USD".into(),
            market_id: "SOL-USD".into(),
            side: Side::Buy,
            order_type: OrderType::Alo,
            role: OrderRole::EntryMaker,
            price: 184.97,
            qty: 1.0,
            reduce_only: false,
            tick_size: 0.01,
            step_size: 0.1,
            status: OrderStatus::Submitted,
            cum_filled_qty: 0.0,
            cum_filled_notional: 0.0,
            hedged_qty: 0.0,
            avg_fill_px: 0.0,
            cum_fee_usd: 0.0,
            fee_status: FeeStatus::Missing,
            cancel_requested: false,
            cancel_attempts: 0,
            last_cancel_ms: 0,
            next_cancel_ms: 0,
            cancel_verify_clean_count: 0,
            strategy_owned: true,
            placed_ms: now_ms,
            updated_ms: now_ms,
        };
        let pos = PairPosition {
            pair_id: "arb5-crash".into(),
            symbol: "SOL".into(),
            category: AssetCategory::Crypto,
            long_venue: Venue::Bulk,
            short_venue: Venue::Risex,
            long_raw_symbol: "SOL-USD".into(),
            short_raw_symbol: "SOL-USD".into(),
            long_market_id: "SOL-USD".into(),
            short_market_id: "3".into(),
            long_tick_size: 0.01,
            long_step_size: 0.1,
            short_tick_size: 0.01,
            short_step_size: 0.1,
            state: PairState::MakerResting,
            target_notional_usd: 185.0,
            long_qty: 0.0,
            short_qty: 0.0,
            long_entry_px: 185.0,
            short_entry_px: 185.02,
            entry_basis_bps: 1.0,
            opened_ms: now_ms,
            updated_ms: now_ms,
            accrued_funding_usd: 0.0,
            realized_fees_usd: 0.0,
            active_maker_order: Some(ord.clone()),
            pending_orders: Vec::new(),
            unhedged_since_ms: None,
            low_carry_ticks: 0,
        };
        ledger_init.save_state_atomic(&pos, Some(&ord), 0.0).unwrap();
        drop(ledger_init);

        let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
        *bulk_mock.query_override.lock().unwrap() = Some(query_res);
        let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));

        let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
        map.insert(Venue::Bulk, bulk_mock.clone());
        map.insert(Venue::Risex, risex_mock.clone());

        let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl.json"), now_ms / 1000).unwrap();
        let ledger = LedgerStore::open(dir.path(), "r402.db", "r402.jsonl").unwrap();
        let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
        let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

        // Recovery MUST block new opens even with empty snapshot!
        engine.recover_from_storage(now_ms + 500).await.unwrap();
        assert!(!engine.risk.new_opens_allowed(), "case={case}: recovery MUST pause opens for receiptless Submitted Maker!");

        // Run normal `on_tick` -> MUST query by client_order_id even though exchange_order_id was empty!
        let st1 = if case == "never_reached" {
            base_sol_state(now_ms + 1000, 0.0, 0.0)
        } else {
            base_sol_state(now_ms + 1000, -0.00002, 0.00022)
        };
        engine.on_tick(&st1, now_ms + 1000).await.unwrap();

        let p = engine.positions.values().next().unwrap();
        assert_eq!(p.state, expect_state, "case={case}");
        assert!((p.long_qty - expect_long).abs() < 1e-6, "case={case}");
        assert!((p.short_qty - expect_short).abs() < 1e-6, "case={case}");
        assert!(engine.risk.new_opens_allowed(), "case={case}: opens should resume once fate is confirmed");
    }
}

/// R4-03: Maker fills 0.3 SOL and RiseX explicitly REJECTS hedge.
/// By t=6s (unhedged_timeout = 5s < maker_timeout = 8s), BULK remaining Maker MUST be cancelled
/// AND risk disposal / emergency flatten MUST trigger (not masked by `MakerResting`)!
#[tokio::test]
async fn test_r4_03_explicit_hedge_rejection_cancels_maker_and_triggers_unhedged_disposal() {
    let mut cfg = test_cfg();
    cfg.risk.max_unhedged_usd = 200.0;
    cfg.risk.target_pair_notional_usd = 186.0;
    cfg.strategy.unhedged_timeout_ms = 5_000;
    cfg.strategy.maker_quote_timeout_ms = 8_000;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Rejected, 3.5));

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_000_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "r403.db", "r403.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    let st0 = base_sol_state(now_ms, -0.00002, 0.00022);
    engine.on_tick(&st0, now_ms).await.unwrap();

    // t=1s: BULK fills 0.3 SOL, RiseX explicitly REJECTS hedge
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::PartiallyFilled, 0.3, 184.97));
    // Allow BULK reduce-only close order to fill when emergency flatten fires
    *bulk_mock.place_status.lock().unwrap() = OrderStatus::Filled;

    for sec in 1..=6 {
        let t = now_ms + sec * 1_000;
        let st = base_sol_state(t, -0.00002, 0.00022);
        engine.on_tick(&st, t).await.unwrap();
    }

    // By t=6s (< 8s maker timeout!): BULK Maker cancel MUST have been sent, HEDGE_REJECTED & UNHEDGED_EMERGENCY_FLATTEN logged,
    // and RiseX MUST NOT have been retried blindly!
    assert!(!bulk_mock.cancelled_oids.lock().unwrap().is_empty(), "BULK Maker余单必须在未对冲超时前撤销");
    assert_eq!(risex_mock.placed_orders.lock().unwrap().len(), 1, "RiseX不得盲目重试");
    let events = engine.ledger.risk_event_types();
    assert!(events.iter().any(|e| e == "HEDGE_REJECTED"), "events={events:?}");
    assert!(events.iter().any(|e| e == "UNHEDGED_EMERGENCY_FLATTEN"), "events={events:?}");
}

/// R4-04: After StopLoss trips, a late Maker fill MUST NOT submit a new non-reduce-only order on RiseX;
/// instead it directly submits a reduce-only close on the original filled venue (BULK)!
#[tokio::test]
async fn test_r4_04_stop_loss_late_maker_fill_never_sends_non_reduce_only_order() {
    let mut cfg = test_cfg();
    cfg.risk.max_unhedged_usd = 200.0;
    cfg.risk.target_pair_notional_usd = 186.0;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    *bulk_mock.cancel_confirmed.lock().unwrap() = false; // Cancel initially unconfirmed
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_000_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "r404.db", "r404.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    let st0 = base_sol_state(now_ms, -0.00002, 0.00022);
    engine.on_tick(&st0, now_ms).await.unwrap();

    // Trigger 150U hourly StopLoss with -200U realized loss
    engine.realized_pnl_usd = -200.0;
    let st1 = base_sol_state(now_ms + 1000, -0.00002, 0.00022);
    engine.on_tick(&st1, now_ms + 1000).await.unwrap();
    assert!(engine.risk.halted);

    // Late query reports BULK Maker filled 1.0 SOL; allow BULK reduce-only Sell to fill
    *bulk_mock.place_status.lock().unwrap() = OrderStatus::Filled;
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::Filled, 1.0, 184.97));
    let st2 = base_sol_state(now_ms + 2000, -0.00002, 0.00022);
    engine.on_tick(&st2, now_ms + 2000).await.unwrap();

    // RiseX MUST receive ZERO non-reduce-only orders (in fact 0 orders total!)
    let risex_orders = risex_mock.placed_orders.lock().unwrap().clone();
    assert!(
        risex_orders.iter().all(|o| o.reduce_only),
        "R4-04 FAILED: non-reduce-only order sent to RiseX after StopLoss: {risex_orders:?}"
    );
    assert_eq!(risex_orders.len(), 0);

    // BULK received initial Buy + 1 reduce-only Sell closing it to Flat!
    let bulk_orders = bulk_mock.placed_orders.lock().unwrap().clone();
    assert_eq!(bulk_orders.len(), 2);
    assert!(bulk_orders[1].reduce_only);
    assert_eq!(bulk_orders[1].side, Side::Sell);
    let pos = engine.positions.values().next().unwrap();
    assert_eq!(pos.state, PairState::Flat);
    assert_eq!(pos.long_qty, 0.0);
}

/// R4-05: Hedge MUST NOT be submitted using a stale orderbook (7s old > 5s `stale_book_ms`).
/// Once fresh quotes return, engine executes the single hedge cleanly without duplicates!
#[tokio::test]
async fn test_r4_05_stale_book_blocks_hedge_and_fresh_book_recovers_single_hedge() {
    let mut cfg = test_cfg();
    cfg.risk.max_unhedged_usd = 200.0;
    cfg.risk.target_pair_notional_usd = 186.0;
    cfg.transport.stale_book_ms = 5_000;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_000_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "r405.db", "r405.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    // t=0: place resting Maker on BULK
    let st_stale = base_sol_state(now_ms, -0.00002, 0.00022);
    engine.on_tick(&st_stale, now_ms).await.unwrap();

    // t=7s (books are 7s old > 5s stale_book_ms!): BULK Maker reports 1.0 SOL Filled
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::Filled, 1.0, 184.97));
    engine.on_tick(&st_stale, now_ms + 7_000).await.unwrap();

    // RiseX MUST NOT receive any hedge using the 7s-old stale book!
    assert_eq!(
        risex_mock.placed_orders.lock().unwrap().len(),
        0,
        "R4-05 FAILED: submitted hedge using 7s-old stale book!"
    );
    assert!(engine
        .ledger
        .risk_event_types()
        .iter()
        .any(|e| e == "STALE_BOOK_HEDGE_BLOCKED"));

    // t=8s: Fresh book arrives! Engine hedges ONCE using the fresh book and enters PairedActive!
    let st_fresh = base_sol_state(now_ms + 8_000, -0.00002, 0.00022);
    engine.on_tick(&st_fresh, now_ms + 8_000).await.unwrap();
    assert_eq!(risex_mock.placed_orders.lock().unwrap().len(), 1);
    let pos = engine.positions.values().next().unwrap();
    assert_eq!(pos.state, PairState::PairedActive);
    assert!((pos.long_qty - 1.0).abs() < 1e-6);
    assert!((pos.short_qty - 1.0).abs() < 1e-6);
}

#[tokio::test]
async fn test_sub_step_residual_dust_closes_via_one_step_reduce_only() {
    let cfg = test_cfg();
    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Submitted, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 0.0));
    // Simulate exchange clipping a 1.0-step reduce_only close order down to exact 0.1 residual fill
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::Filled, 0.1, 185.0));

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_000_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "dust.db", "dust.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    let pos = crate::types::PairPosition {
        pair_id: "dust-pair-1".into(),
        symbol: "SOL".into(),
        category: crate::types::AssetCategory::Crypto,
        long_venue: Venue::Bulk,
        short_venue: Venue::Risex,
        long_raw_symbol: "SOL-USD".into(),
        short_raw_symbol: "SOL-PERP".into(),
        long_market_id: "SOL-USD".into(),
        short_market_id: "3".into(),
        long_tick_size: 0.01,
        long_step_size: 1.0, // step_size=1.0 while residual long_qty=0.1 (< step_size)
        short_tick_size: 0.01,
        short_step_size: 1.0,
        state: PairState::Closing,
        target_notional_usd: 185.0,
        long_qty: 0.1,
        short_qty: 0.0,
        long_entry_px: 185.0,
        short_entry_px: 185.0,
        entry_basis_bps: 0.0,
        opened_ms: now_ms - 10_000,
        updated_ms: now_ms - 1_000,
        accrued_funding_usd: 0.0,
        realized_fees_usd: 0.0,
        active_maker_order: None,
        pending_orders: Vec::new(),
        unhedged_since_ms: Some(now_ms - 1_000),
        low_carry_ticks: 0,
    };
    engine.positions.insert(pos.pair_id.clone(), pos);

    // Zero funding spread so engine closes the dust without opening a fresh pair afterwards
    let st = base_sol_state(now_ms, 0.0, 0.0);
    engine.on_tick(&st, now_ms).await.unwrap();
    // Second tick resolves the Submitted reduce_only close order via query_order (filled 0.1)
    let st2 = base_sol_state(now_ms + 1_000, 0.0, 0.0);
    engine.on_tick(&st2, now_ms + 1_000).await.unwrap();

    let placed = bulk_mock.placed_orders.lock().unwrap();
    assert_eq!(placed.len(), 1, "sub-step residual must submit 1-step reduce_only close");
    assert!(placed[0].reduce_only, "close order must be reduce_only");
    assert!((placed[0].qty - 1.0).abs() < 1e-9, "close order qty must be 1 step (1.0)");
    assert_eq!(placed[0].side, Side::Sell);

    // Pair must cleanly transition to Flat (removed from active positions) instead of looping forever
    assert!(
        engine.positions.is_empty()
            || engine
                .positions
                .values()
                .all(|p| p.state == PairState::Flat),
        "pair should be confirmed Flat after 0.1 residual filled"
    );
}

#[tokio::test]
async fn test_ghost_submitted_cid_order_self_heals_via_empty_live_snapshot() {
    let cfg = test_cfg();
    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Submitted, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 0.0));
    // Simulate Lighter sendTx accepted as `cid:...` but never indexed in active/inactive orders
    *bulk_mock.oid_override.lock().unwrap() = Some("cid:999001:0xdeadbeef".into());
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::Unknown, 0.0, 0.0));
    *bulk_mock.cancel_confirmed.lock().unwrap() = false;

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_000_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "ghost.db", "ghost.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    // t=0: Open Maker on BULK -> Submitted with `cid:...` -> enters ReconcileRequired
    let st0 = base_sol_state(now_ms, -0.00002, 0.00022);
    engine.on_tick(&st0, now_ms).await.unwrap();
    assert_eq!(engine.positions.len(), 1);
    assert_eq!(
        engine.positions.values().next().unwrap().state,
        PairState::ReconcileRequired
    );

    // t=5s (< 15s grace): still stays ReconcileRequired (does not prematurely clear)
    let st5 = base_sol_state(now_ms + 5_000, 0.0, 0.0);
    engine.on_tick(&st5, now_ms + 5_000).await.unwrap();
    assert_eq!(
        engine.positions.values().next().unwrap().state,
        PairState::ReconcileRequired
    );

    // t=16s (>= 15s grace): 1st empty live snapshot alone MUST NOT detach (requires 2 consecutive clean snapshots)
    let st16 = base_sol_state(now_ms + 16_000, 0.0, 0.0);
    engine.on_tick(&st16, now_ms + 16_000).await.unwrap();
    assert_eq!(
        engine.positions.values().next().unwrap().state,
        PairState::ReconcileRequired,
        "single empty snapshot must never detach a ghost Submitted order"
    );

    // t=18.5s (after backoff): 2nd consecutive clean live snapshot confirms 0 open orders & 0 position -> self-heals to Flat & unpauses!
    let st18 = base_sol_state(now_ms + 18_500, 0.0, 0.0);
    engine.on_tick(&st18, now_ms + 18_500).await.unwrap();
    assert!(
        engine.positions.values().all(|p| p.state == PairState::Flat),
        "ghost Submitted cid order should self-heal to Flat once 2 consecutive live snapshots confirm 0 open orders & 0 position"
    );
    assert!(
        engine.risk.new_opens_allowed(),
        "new opens must resume automatically after ghost order self-heals"
    );
}

#[tokio::test]
async fn test_fully_filled_partially_filled_hedge_self_heals_to_paired_active() {
    let cfg = test_cfg();
    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Filled, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 0.0));
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::Unknown, 0.0, 0.0));

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_000_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "full_pf.db", "full_pf.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    let stuck_hedge = crate::types::TrackedOrder {
        client_order_id: "c_hedge_full".into(),
        exchange_order_id: "oid_bulk_full".into(),
        pair_id: "arb5-bc03d0d8".into(),
        venue: Venue::Bulk,
        symbol: "SOL".into(),
        raw_symbol: "SOL-USD".into(),
        market_id: "SOL-USD".into(),
        side: Side::Buy,
        order_type: OrderType::Ioc,
        role: crate::types::OrderRole::HedgeTaker,
        price: 185.0,
        qty: 2.0,
        reduce_only: false,
        tick_size: 0.01,
        step_size: 0.1,
        status: OrderStatus::PartiallyFilled,
        cum_filled_qty: 2.0,
        cum_filled_notional: 370.0,
        hedged_qty: 0.0,
        avg_fill_px: 185.0,
        cum_fee_usd: 0.0,
        fee_status: FeeStatus::Missing,
        cancel_requested: false,
        cancel_attempts: 0,
        last_cancel_ms: 0,
        next_cancel_ms: 0,
        cancel_verify_clean_count: 0,
        strategy_owned: true,
        placed_ms: now_ms - 60_000,
        updated_ms: now_ms - 60_000,
    };
    let pos = crate::types::PairPosition {
        pair_id: "arb5-bc03d0d8".into(),
        symbol: "SOL".into(),
        category: crate::types::AssetCategory::Crypto,
        long_venue: Venue::Bulk,
        short_venue: Venue::Risex,
        long_raw_symbol: "SOL-USD".into(),
        short_raw_symbol: "SOL-PERP".into(),
        long_market_id: "SOL-USD".into(),
        short_market_id: "3".into(),
        long_tick_size: 0.01,
        long_step_size: 0.1,
        short_tick_size: 0.01,
        short_step_size: 0.1,
        state: PairState::HedgingTaker,
        target_notional_usd: 370.0,
        long_qty: 2.0,
        short_qty: 2.0,
        long_entry_px: 185.0,
        short_entry_px: 185.0,
        entry_basis_bps: 0.0,
        opened_ms: now_ms - 60_000,
        updated_ms: now_ms - 60_000,
        accrued_funding_usd: 0.0,
        realized_fees_usd: 0.0,
        active_maker_order: None,
        pending_orders: vec![stuck_hedge],
        unhedged_since_ms: Some(now_ms - 60_000),
        low_carry_ticks: 0,
    };
    engine.positions.insert(pos.pair_key(), pos);

    // Positive carry so pair stays open (PairedActive) rather than exiting
    let st = base_sol_state(now_ms, -0.00002, 0.00022);
    engine.on_tick(&st, now_ms).await.unwrap();

    let updated = engine.positions.values().next().unwrap();
    assert_eq!(updated.state, PairState::PairedActive);
    assert!(updated.pending_orders.is_empty());
    assert!(updated.unhedged_since_ms.is_none());
}

#[tokio::test]
async fn test_fp_dust_clamps_to_flat_disabled_venue_disconnect_ignored_and_paper_funding_accrues() {
    let mut cfg = test_cfg();
    // Disable Arcus to verify disconnect alerts for disabled venues are ignored
    if let Some(v) = cfg.venues.get_mut("arcus") {
        v.enabled = false;
    }

    let dir = tempdir().unwrap();
    let now_ms = 1_700_000_000_000i64; // inside hour bucket 472222
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "opt4.db", "opt4.jsonl").unwrap();
    let router = ExecutionRouter::new_paper(cfg.clone());
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    // 1. Disabled venue disconnect must NOT record FEED_DISCONNECT risk event
    engine
        .on_venue_disconnect(Some(Venue::Arcus), "venue_feed_down", now_ms)
        .await;
    assert!(
        engine.ledger.risk_event_types().is_empty(),
        "disabled venue disconnect must be ignored"
    );

    // 2. Pair with 1e-8 IEEE-754 floating-point dust clamps to 0.0 -> Flat immediately
    let dust_pos = crate::types::PairPosition {
        pair_id: "dust-fp-1".into(),
        symbol: "SOL".into(),
        category: crate::types::AssetCategory::Crypto,
        long_venue: Venue::Bulk,
        short_venue: Venue::Risex,
        long_raw_symbol: "SOL-USD".into(),
        short_raw_symbol: "SOL-PERP".into(),
        long_market_id: "SOL-USD".into(),
        short_market_id: "3".into(),
        long_tick_size: 0.01,
        long_step_size: 0.01,
        short_tick_size: 0.01,
        short_step_size: 0.01,
        state: PairState::Closing,
        target_notional_usd: 370.0,
        long_qty: 1e-8,
        short_qty: 0.0,
        long_entry_px: 185.0,
        short_entry_px: 185.0,
        entry_basis_bps: 0.0,
        opened_ms: now_ms - 10_000,
        updated_ms: now_ms - 1_000,
        accrued_funding_usd: 0.0,
        realized_fees_usd: 0.0,
        active_maker_order: None,
        pending_orders: Vec::new(),
        unhedged_since_ms: Some(now_ms - 1_000),
        low_carry_ticks: 0,
    };
    engine.positions.insert(dust_pos.pair_key(), dust_pos);

    // 3. Active pair in Paper mode accrues simulated hourly funding when crossing UTC hour boundary
    let active_pos = crate::types::PairPosition {
        pair_id: "paper-fund-1".into(),
        symbol: "BTC".into(),
        category: crate::types::AssetCategory::Crypto,
        long_venue: Venue::Bulk,
        short_venue: Venue::Risex,
        long_raw_symbol: "BTC-USD".into(),
        short_raw_symbol: "BTC-PERP".into(),
        long_market_id: "BTC-USD".into(),
        short_market_id: "1".into(),
        long_tick_size: 0.1,
        long_step_size: 0.001,
        short_tick_size: 0.1,
        short_step_size: 0.001,
        state: PairState::PairedActive,
        target_notional_usd: 1000.0,
        long_qty: 0.01,
        short_qty: 0.01,
        long_entry_px: 100_000.0,
        short_entry_px: 100_000.0,
        entry_basis_bps: 0.0,
        opened_ms: now_ms - 60_000,
        updated_ms: now_ms - 1_000,
        accrued_funding_usd: 0.0,
        realized_fees_usd: 0.0,
        active_maker_order: None,
        pending_orders: Vec::new(),
        unhedged_since_ms: None,
        low_carry_ticks: 0,
    };
    engine.positions.insert(active_pos.pair_key(), active_pos);

    let mut st = base_sol_state(now_ms, 0.0, 0.0);
    for (venue, rate) in [("bulk", -0.0001), ("risex", 0.0002)] {
        st.apply_event(crate::marketdata::WireEvent::Book {
            venue: venue.into(),
            symbol: "BTC".into(),
            raw_symbol: "BTC-USD".into(),
            market_id: "1".into(),
            bids: vec![[99_999.0, 1.0]],
            asks: vec![[100_001.0, 1.0]],
            mid: 100_000.0,
            spread_bps: 0.2,
            recv_ms: now_ms,
            seq: 10,
        });
        st.apply_event(crate::marketdata::WireEvent::Funding {
            venue: venue.into(),
            symbol: "BTC".into(),
            raw_symbol: "BTC-USD".into(),
            market_id: "1".into(),
            category: "crypto".into(),
            rate_1h_dec: rate,
            mark_px: 100_000.0,
            index_px: 100_000.0,
            funding_interval_h: 1.0,
            next_funding_ms: 0,
            tick_size: 0.1,
            step_size: 0.001,
            min_qty: 0.001,
            min_notional: 10.0,
            growth_mode: false,
            recv_ms: now_ms,
            seq: 11,
        });
    }

    // First tick initializes hour bucket and clamps 1e-8 SOL dust to Flat
    engine.on_tick(&st, now_ms).await.unwrap();
    assert_eq!(
        engine.positions["SOL:bulk:risex"].state,
        PairState::Flat,
        "1e-8 floating-point dust must clamp to 0.0 and transition to Flat"
    );
    assert!((engine.positions["BTC:bulk:risex"].accrued_funding_usd - 0.0).abs() < 1e-12);

    // Next tick crosses into the next UTC hour (+3600s): 0.01 BTC * 100k * (0.0002 - (-0.0001)) = +$0.30!
    let next_hour_ms = now_ms + 3_600_000;
    for b in st.books.values_mut() {
        b.recv_ms = next_hour_ms;
    }
    for f in st.fundings.values_mut() {
        f.recv_ms = next_hour_ms;
    }
    engine.on_tick(&st, next_hour_ms).await.unwrap();
    assert!(
        (engine.positions["BTC:bulk:risex"].accrued_funding_usd - 0.30).abs() < 1e-9,
        "expected +$0.30 simulated hourly funding, got {}",
        engine.positions["BTC:bulk:risex"].accrued_funding_usd
    );
}

#[tokio::test]
async fn test_normal_exit_uses_maker_taker_then_closes_opposite_leg_to_flat() {
    exercise_maker_exit(false).await;
}

#[tokio::test]
async fn partial_close_reserves_submitted_ioc() {
    exercise_maker_exit(true).await;
}

async fn exercise_maker_exit(delayed: bool) {
    let mut cfg = test_cfg();
    cfg.strategy.maker_exit_enabled = true;
    cfg.strategy.exit_confirm_ticks = 2;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_000_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "mk_exit.db", "mk_exit.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    let pos = crate::types::PairPosition {
        pair_id: "mk-exit-1".into(),
        symbol: "SOL".into(),
        category: crate::types::AssetCategory::Crypto,
        long_venue: Venue::Bulk,
        short_venue: Venue::Risex,
        long_raw_symbol: "SOL-USD".into(),
        short_raw_symbol: "SOL-PERP".into(),
        long_market_id: "SOL-USD".into(),
        short_market_id: "3".into(),
        long_tick_size: 0.01,
        long_step_size: 0.1,
        short_tick_size: 0.01,
        short_step_size: 0.1,
        state: PairState::PairedActive,
        target_notional_usd: 370.0,
        long_qty: 2.0,
        short_qty: 2.0,
        long_entry_px: 185.0,
        short_entry_px: 185.0,
        entry_basis_bps: 0.0,
        opened_ms: now_ms - 60_000,
        updated_ms: now_ms - 1_000,
        accrued_funding_usd: 0.0,
        realized_fees_usd: 0.0,
        active_maker_order: None,
        pending_orders: Vec::new(),
        unhedged_since_ms: None,
        low_carry_ticks: 0,
    };
    engine.positions.insert(pos.pair_key(), pos);

    // 2 ticks of zero carry trigger normal exit -> MUST place reduce_only ALO CloseMaker on BULK (0bp maker)
    let st1 = base_sol_state(now_ms, 0.0, 0.0);
    engine.on_tick(&st1, now_ms).await.unwrap();
    let st2 = base_sol_state(now_ms + 1_000, 0.0, 0.0);
    engine.on_tick(&st2, now_ms + 1_000).await.unwrap();

    {
        let bulk_placed = bulk_mock.placed_orders.lock().unwrap();
        assert_eq!(bulk_placed.len(), 1, "must place passive ALO CloseMaker on BULK");
        assert_eq!(bulk_placed[0].order_type, OrderType::Alo);
        assert!(bulk_placed[0].reduce_only);
        assert_eq!(bulk_placed[0].side, Side::Sell);
        assert_eq!(risex_mock.placed_orders.lock().unwrap().len(), 0, "opposite leg waits until Maker fills");
    }
    let p_mid = engine.positions.values().next().unwrap();
    assert_eq!(p_mid.state, PairState::Closing);
    assert_eq!(
        p_mid.active_maker_order.as_ref().unwrap().role,
        crate::types::OrderRole::CloseMaker
    );

    if delayed {
        *risex_mock.place_status.lock().unwrap() = OrderStatus::Submitted;
        *risex_mock.query_override.lock().unwrap() = Some((OrderStatus::Unknown, 0.0, 0.0));
        for (tick, qty) in [(2, 0.5), (3, 1.0), (4, 1.0)] {
            *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::PartiallyFilled, qty, 185.03));
            let t = now_ms + tick * 1000;
            engine.on_tick(&base_sol_state(t, 0.0, 0.0), t).await.unwrap();
        }
        let requests: Vec<_> = risex_mock.placed_orders.lock().unwrap().iter().map(|r| r.qty).collect();
        assert_eq!(requests, vec![0.5, 0.5]);
        *risex_mock.query_override.lock().unwrap() = Some((OrderStatus::Filled, 0.5, 185.0));
        for t in [now_ms + 5000, now_ms + 6000] {
            engine.on_tick(&base_sol_state(t, 0.0, 0.0), t).await.unwrap();
        }
        let p = engine.positions.values().next().unwrap();
        assert_eq!((p.long_qty, p.short_qty), (1.0, 1.0));
        assert_eq!(risex_mock.placed_orders.lock().unwrap().len(), 2);
        return;
    }

    // Maker exit fills on BULK -> immediately closes RiseX short leg via reduce_only IOC -> Flat!
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::Filled, 2.0, 185.03));
    let st3 = base_sol_state(now_ms + 2_000, 0.0, 0.0);
    engine.on_tick(&st3, now_ms + 2_000).await.unwrap();

    let risex_placed = risex_mock.placed_orders.lock().unwrap();
    assert_eq!(risex_placed.len(), 1, "opposite leg must close via IOC after CloseMaker fills");
    assert_eq!(risex_placed[0].order_type, OrderType::Ioc);
    assert!(risex_placed[0].reduce_only);
    assert_eq!(risex_placed[0].side, Side::Buy);
    assert!((risex_placed[0].qty - 2.0).abs() < 1e-9);

    let p_end = engine.positions.values().next().unwrap();
    assert_eq!(p_end.state, PairState::Flat);
    assert!(p_end.is_confirmed_flat());
}

#[tokio::test]
async fn test_per_venue_margin_guard_pre_open_gate_and_l1_l2_l3_enforcement() {
    exercise_margin(false).await;
}

#[tokio::test]
async fn repeated_l3_reserves_pending_orders() {
    exercise_margin(true).await;
}

async fn exercise_margin(delayed: bool) {
    let dir = tempdir().unwrap();
    let mut cfg = test_cfg();
    cfg.risk.total_capital_usd = 1000.0;
    cfg.risk.target_pair_notional_usd = 600.0;
    cfg.risk.max_pair_notional_usd = 800.0;
    cfg.risk.max_venue_notional_usd = 2000.0;
    cfg.risk.max_gross_notional_usd = 2000.0;
    cfg.risk.max_concurrent_pairs = 3;
    cfg.risk.venue_margin_guard_enabled = true;
    cfg.risk.pre_open_safe_leverage = 4.0;
    cfg.risk.pre_open_margin_buffer = 1.3;
    cfg.risk.l1_min_free_margin_ratio = 0.35;
    cfg.risk.l2_equity_ratio = 0.56;
    cfg.risk.l3_equity_ratio = 0.40;
    cfg.risk.margin_poll_interval_ms = 1_000;

    let now_ms = 1_700_200_000_000i64;
    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Filled, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));
    let mut execs: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    execs.insert(Venue::Bulk, bulk_mock.clone());
    execs.insert(Venue::Risex, risex_mock.clone());

    let risk = RiskManager::new(
        cfg.risk.clone(),
        dir.path().join("stop_loss_margin_guard.json"),
        now_ms / 1000,
    )
    .unwrap();
    let ledger = LedgerStore::open(dir.path(), "margin_guard.db", "margin_guard.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), execs);
    let mut engine = Arb5Engine::new(cfg.clone(), risk, router, ledger);

    // 1. Seed initial $500 equity per venue and test pre-open available-margin gate
    let mut st = base_sol_state(now_ms, -0.0005, 0.0005);
    // Also add ETH books/fundings for multi-pair L2/L3 test
    for (v, raw, mid_id) in [(Venue::Bulk, "ETH-USD", "ETH-USD"), (Venue::Risex, "ETH-PERP", "2")] {
        st.books.insert(
            (v, "ETH".into()),
            crate::types::BookSnapshot {
                venue: v,
                symbol: "ETH".into(),
                raw_symbol: raw.into(),
                market_id: mid_id.into(),
                bids: vec![[3049.5, 50.0]],
                asks: vec![[3050.5, 50.0]],
                mid: 3050.0,
                spread_bps: 3.27,
                recv_ms: now_ms,
                seq: 1,
            },
        );
    }

    // Initialize baseline $500 equity on BULK & RiseX; BULK has $180 free (< $195 required for $600 @ 4x*1.3)
    // but free_ratio = 180/500 = 0.36 >= 0.35 (Normal level, yet insufficient free margin for $600)
    let lv = engine.risk.update_venue_margin(Venue::Bulk, 500.0, 180.0, 0.0, now_ms);
    assert_eq!(lv, crate::risk::MarginGuardLevel::Normal);
    engine.risk.update_venue_margin(Venue::Risex, 500.0, 400.0, 0.0, now_ms);

    let opp = crate::types::Opportunity {
        symbol: "SOL".into(),
        category: crate::types::AssetCategory::Crypto,
        long_venue: Venue::Bulk,
        short_venue: Venue::Risex,
        maker_venue: Venue::Bulk,
        maker_side: Side::Buy,
        taker_venue: Venue::Risex,
        taker_side: Side::Sell,
        long_rate_1h: -0.0005,
        short_rate_1h: 0.0005,
        gross_spread_1h: 0.001,
        gross_apr_pct: 876.0,
        entry_cost_bps: 3.5,
        exit_cost_bps: 7.0,
        rt_cost_bps: 10.5,
        payback_hours: 1.0,
        net_apr_pct: 800.0,
        bottleneck_top5_usd: 50_000.0,
        recommended_notional_usd: 600.0,
        mid_dev_bps: 0.0,
        long_mid: 185.0,
        short_mid: 185.0,
        detected_ms: now_ms,
    };
    match engine.risk.check_open(&opp, &engine.positions, &st) {
        crate::risk::RiskDecision::Reject(r) => {
            assert!(r.contains("insufficient_available_margin_bulk"), "got: {r}");
        }
        crate::risk::RiskDecision::Allow => panic!("should reject when available_margin < required"),
    }

    // 2. L1 Yellow: free_ratio = 150/500 = 0.30 < 0.35 -> blocks new opens on BULK
    let lv1 = engine.risk.update_venue_margin(Venue::Bulk, 500.0, 150.0, 600.0, now_ms);
    assert_eq!(lv1, crate::risk::MarginGuardLevel::L1RestrictOpen);
    match engine.risk.check_open(&opp, &engine.positions, &st) {
        crate::risk::RiskDecision::Reject(r) => {
            assert!(r.contains("venue_margin_guard_L1RestrictOpen_bulk"), "got: {r}");
        }
        crate::risk::RiskDecision::Allow => panic!("L1 must block new opens on stressed venue"),
    }

    // 3. L2 Orange: Two active pairs (SOL losing -$160 on BULK, ETH winning +$10 on BULK).
    //    BULK snapshot drops to equity=270 (270/500 = 0.54 < 0.56) -> MUST auto-deleverage ONLY SOL via IOC!
    let sol_pos = crate::types::PairPosition {
        pair_id: "arb5-sol-loser".into(),
        symbol: "SOL".into(),
        category: crate::types::AssetCategory::Crypto,
        long_venue: Venue::Bulk,
        short_venue: Venue::Risex,
        long_raw_symbol: "SOL-USD".into(),
        short_raw_symbol: "SOL-PERP".into(),
        long_market_id: "SOL-USD".into(),
        short_market_id: "3".into(),
        long_tick_size: 0.01,
        long_step_size: 0.1,
        short_tick_size: 0.01,
        short_step_size: 0.1,
        state: PairState::PairedActive,
        target_notional_usd: 740.0,
        long_qty: 4.0,
        short_qty: 4.0,
        long_entry_px: 185.0,
        short_entry_px: 185.0,
        entry_basis_bps: 0.0,
        opened_ms: now_ms - 60_000,
        updated_ms: now_ms - 1_000,
        accrued_funding_usd: 0.0,
        realized_fees_usd: 0.0,
        active_maker_order: None,
        pending_orders: Vec::new(),
        unhedged_since_ms: None,
        low_carry_ticks: 0,
    };
    let eth_pos = crate::types::PairPosition {
        pair_id: "arb5-eth-winner".into(),
        symbol: "ETH".into(),
        category: crate::types::AssetCategory::Crypto,
        long_venue: Venue::Bulk,
        short_venue: Venue::Risex,
        long_raw_symbol: "ETH-USD".into(),
        short_raw_symbol: "ETH-PERP".into(),
        long_market_id: "ETH-USD".into(),
        short_market_id: "2".into(),
        long_tick_size: 0.1,
        long_step_size: 0.01,
        short_tick_size: 0.1,
        short_step_size: 0.01,
        state: PairState::PairedActive,
        target_notional_usd: 600.0,
        long_qty: 0.2,
        short_qty: 0.2,
        long_entry_px: 3000.0,
        short_entry_px: 3000.0,
        entry_basis_bps: 0.0,
        opened_ms: now_ms - 60_000,
        updated_ms: now_ms - 1_000,
        accrued_funding_usd: 0.0,
        realized_fees_usd: 0.0,
        active_maker_order: None,
        pending_orders: Vec::new(),
        unhedged_since_ms: None,
        low_carry_ticks: 0,
    };
    let sol_key = sol_pos.pair_key();
    let eth_key = eth_pos.pair_key();
    engine.positions.insert(sol_key.clone(), sol_pos);
    engine.positions.insert(eth_key.clone(), eth_pos);

    // Move SOL price down to 145 on BOTH venues (delta-neutral overall, but BULK long loses -$160!)
    for v in [Venue::Bulk, Venue::Risex] {
        if let Some(b) = st.books.get_mut(&(v, "SOL".into())) {
            b.bids = vec![[144.95, 500.0]];
            b.asks = vec![[145.05, 500.0]];
            b.mid = 145.0;
            b.recv_ms = now_ms + 2_000;
        }
        if let Some(b) = st.books.get_mut(&(v, "ETH".into())) {
            b.recv_ms = now_ms + 2_000;
        }
    }

    let mut bulk_snap_l2 = VenueSnapshot {
        venue: Some(Venue::Bulk),
        equity_usd: Some(270.0),
        available_margin_usd: Some(70.0),
        ..Default::default()
    };
    bulk_snap_l2.positions.insert("SOL".into(), 4.0);
    bulk_snap_l2.positions.insert("ETH".into(), 0.2);
    *bulk_mock.snapshot_override.lock().unwrap() = Some(bulk_snap_l2);

    let mut risex_snap_l2 = VenueSnapshot {
        venue: Some(Venue::Risex),
        equity_usd: Some(650.0),
        available_margin_usd: Some(450.0),
        ..Default::default()
    };
    risex_snap_l2.positions.insert("SOL".into(), -4.0);
    risex_snap_l2.positions.insert("ETH".into(), -0.2);
    *risex_mock.snapshot_override.lock().unwrap() = Some(risex_snap_l2);

    engine.on_tick(&st, now_ms + 2_000).await.unwrap();

    assert!(!engine.risk.halted, "L2 deleverage must NOT halt engine");
    assert_eq!(engine.positions.get(&sol_key).unwrap().state, PairState::Flat, "L2 must close worst losing pair SOL");
    assert_eq!(engine.positions.get(&eth_key).unwrap().state, PairState::PairedActive, "L2 must keep winning pair ETH open");
    assert_eq!(bulk_mock.placed_orders.lock().unwrap().len(), 1);
    assert_eq!(bulk_mock.placed_orders.lock().unwrap()[0].symbol, "SOL");
    assert_eq!(bulk_mock.placed_orders.lock().unwrap()[0].order_type, OrderType::Ioc);
    assert!(bulk_mock.placed_orders.lock().unwrap()[0].reduce_only);
    assert_eq!(risex_mock.placed_orders.lock().unwrap().len(), 1);
    assert_eq!(risex_mock.placed_orders.lock().unwrap()[0].symbol, "SOL");

    // 4. L3 Red: BULK snapshot drops to equity=190 (190/500 = 0.38 < 0.40) -> MUST close ETH & HALT!
    let mut bulk_snap_l3 = VenueSnapshot {
        venue: Some(Venue::Bulk),
        equity_usd: Some(190.0),
        available_margin_usd: Some(20.0),
        ..Default::default()
    };
    bulk_snap_l3.positions.insert("ETH".into(), 0.2);
    *bulk_mock.snapshot_override.lock().unwrap() = Some(bulk_snap_l3);

    let mut risex_snap_l3 = VenueSnapshot {
        venue: Some(Venue::Risex),
        equity_usd: Some(730.0),
        available_margin_usd: Some(600.0),
        ..Default::default()
    };
    risex_snap_l3.positions.insert("ETH".into(), -0.2);
    *risex_mock.snapshot_override.lock().unwrap() = Some(risex_snap_l3);
    if delayed {
        for ex in [&bulk_mock, &risex_mock] {
            *ex.place_status.lock().unwrap() = OrderStatus::Submitted;
            *ex.query_override.lock().unwrap() = Some((OrderStatus::Unknown, 0.0, 0.0));
        }
    }

    for v in [Venue::Bulk, Venue::Risex] {
        if let Some(b) = st.books.get_mut(&(v, "ETH".into())) {
            b.recv_ms = now_ms + 4_000;
        }
    }

    engine.on_tick(&st, now_ms + 4_000).await.unwrap();

    assert!(engine.risk.halted, "L3 Red MUST halt engine");
    if delayed {
        engine.on_tick(&st, now_ms + 4100).await.unwrap();
        assert_eq!(bulk_mock.placed_orders.lock().unwrap().len(), 2);
        assert_eq!(risex_mock.placed_orders.lock().unwrap().len(), 2);
        return;
    }
    assert_eq!(engine.positions.get(&eth_key).unwrap().state, PairState::Flat, "L3 must emergency-close ETH");
    assert_eq!(bulk_mock.placed_orders.lock().unwrap().len(), 2);
    assert_eq!(bulk_mock.placed_orders.lock().unwrap()[1].symbol, "ETH");
    assert_eq!(risex_mock.placed_orders.lock().unwrap().len(), 2);
    assert_eq!(risex_mock.placed_orders.lock().unwrap()[1].symbol, "ETH");
}

#[tokio::test]
async fn test_small_slice_maker_scale_in_builds_position_incrementally_and_respects_caps() {
    let dir = tempdir().unwrap();
    let mut cfg = test_cfg();
    cfg.strategy.scale_in_enabled = true;
    cfg.strategy.maker_slice_notional_usd = 200.0; // ~1.0 SOL @ $185 per slice
    cfg.strategy.scale_in_cooldown_ms = 5_000;
    cfg.risk.target_pair_notional_usd = 560.0; // ~3.0 SOL total target
    cfg.risk.max_pair_notional_usd = 1000.0;
    cfg.risk.max_unhedged_usd = 250.0;
    cfg.risk.venue_margin_guard_enabled = false;

    let now_ms = 1_700_300_000_000i64;
    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Filled, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));
    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl_scale.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "scale_in.db", "scale_in.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    // Slice 1: opens 1.0 SOL (~$185 <= $200 slice cap) and hedges on RiseX -> PairedActive
    let st1 = base_sol_state(now_ms, -0.0005, 0.0005);
    engine.on_tick(&st1, now_ms).await.unwrap();
    assert_eq!(bulk_mock.placed_orders.lock().unwrap().len(), 1);
    assert!((bulk_mock.placed_orders.lock().unwrap()[0].qty - 1.0).abs() < 1e-6);
    assert_eq!(bulk_mock.placed_orders.lock().unwrap()[0].order_type, OrderType::Alo);
    let p1 = engine.positions.values().next().unwrap();
    assert_eq!(p1.state, PairState::PairedActive);
    assert!((p1.long_qty - 1.0).abs() < 1e-6);
    assert!((p1.short_qty - 1.0).abs() < 1e-6);

    // Within cooldown (+2s): MUST NOT place slice 2 yet
    let st_cd = base_sol_state(now_ms + 2_000, -0.0005, 0.0005);
    engine.on_tick(&st_cd, now_ms + 2_000).await.unwrap();
    assert_eq!(bulk_mock.placed_orders.lock().unwrap().len(), 1);

    // After cooldown (+6s): Slice 2 adds another 1.0 SOL -> total 2.0 SOL (~$370)
    let st2 = base_sol_state(now_ms + 6_000, -0.0005, 0.0005);
    engine.on_tick(&st2, now_ms + 6_000).await.unwrap();
    assert_eq!(bulk_mock.placed_orders.lock().unwrap().len(), 2);
    assert!((bulk_mock.placed_orders.lock().unwrap()[1].qty - 1.0).abs() < 1e-6);
    let p2 = engine.positions.values().next().unwrap();
    assert_eq!(p2.state, PairState::PairedActive);
    assert!((p2.long_qty - 2.0).abs() < 1e-6);
    assert!((p2.short_qty - 2.0).abs() < 1e-6);

    // Rejected scale-in slice (+12s): MUST keep pair in PairedActive (NEVER drop to Flat!)
    *bulk_mock.place_status.lock().unwrap() = OrderStatus::Rejected;
    let st_rej = base_sol_state(now_ms + 12_000, -0.0005, 0.0005);
    engine.on_tick(&st_rej, now_ms + 12_000).await.unwrap();
    assert_eq!(bulk_mock.placed_orders.lock().unwrap().len(), 3);
    let p_rej = engine.positions.values().next().unwrap();
    assert_eq!(p_rej.state, PairState::PairedActive);
    assert!((p_rej.long_qty - 2.0).abs() < 1e-6);
    assert!((p_rej.short_qty - 2.0).abs() < 1e-6);

    // Restore Filled and scale in Slice 3 (+18s): adds 1.0 SOL -> total 3.0 SOL (~$555)
    *bulk_mock.place_status.lock().unwrap() = OrderStatus::Filled;
    let st3 = base_sol_state(now_ms + 18_000, -0.0005, 0.0005);
    engine.on_tick(&st3, now_ms + 18_000).await.unwrap();
    assert_eq!(bulk_mock.placed_orders.lock().unwrap().len(), 4);
    let p3 = engine.positions.values().next().unwrap();
    assert_eq!(p3.state, PairState::PairedActive);
    assert!((p3.long_qty - 3.0).abs() < 1e-6);
    assert!((p3.short_qty - 3.0).abs() < 1e-6);

    // Target reached ($555 vs $560 target, remaining $5 < $10 min notional): (+25s) NO further slice!
    let st4 = base_sol_state(now_ms + 25_000, -0.0005, 0.0005);
    engine.on_tick(&st4, now_ms + 25_000).await.unwrap();
    assert_eq!(bulk_mock.placed_orders.lock().unwrap().len(), 4, "must stop scaling in once target reached");
}

#[tokio::test]
async fn test_sub_step_unhedged_dust_does_not_trigger_emergency_flatten() {
    let dir = tempdir().unwrap();
    let mut cfg = test_cfg();
    cfg.strategy.unhedged_timeout_ms = 5_000;
    cfg.risk.venue_margin_guard_enabled = false;

    let now_ms = 1_700_400_000_000i64;
    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Filled, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));
    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl_dust.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "dust_unhedged.db", "dust_unhedged.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    // Reproduce ANT incident: BULK filled 1.37928289, opposite leg hedged 1.3792 (step=0.0001),
    // leaving 0.00008289 (< step_size 0.0001) unhedgeable rounding dust.
    let pos = crate::types::PairPosition {
        pair_id: "arb5-ant-dust".into(),
        symbol: "SOL".into(),
        category: crate::types::AssetCategory::Crypto,
        long_venue: Venue::Bulk,
        short_venue: Venue::Risex,
        long_raw_symbol: "SOL-USD".into(),
        short_raw_symbol: "SOL-PERP".into(),
        long_market_id: "SOL-USD".into(),
        short_market_id: "3".into(),
        long_tick_size: 0.01,
        long_step_size: 0.0001,
        short_tick_size: 0.01,
        short_step_size: 0.0001,
        state: PairState::HedgingTaker,
        target_notional_usd: 255.0,
        long_qty: 1.37928289,
        short_qty: 1.3792,
        long_entry_px: 185.0,
        short_entry_px: 185.0,
        entry_basis_bps: 0.0,
        opened_ms: now_ms - 10_000,
        updated_ms: now_ms - 10_000,
        accrued_funding_usd: 0.0,
        realized_fees_usd: 0.0,
        active_maker_order: None,
        pending_orders: Vec::new(),
        unhedged_since_ms: Some(now_ms - 10_000), // already past 5s timeout!
        low_carry_ticks: 0,
    };
    let key = pos.pair_key();
    engine.positions.insert(key.clone(), pos);

    let st = base_sol_state(now_ms, -0.0005, 0.0005);
    engine.on_tick(&st, now_ms).await.unwrap();

    let p = engine.positions.get(&key).unwrap();
    assert_eq!(p.state, PairState::PairedActive, "sub-step dust must settle to PairedActive, not emergency flatten");
    assert!(p.unhedged_since_ms.is_none());
    assert_eq!(bulk_mock.placed_orders.lock().unwrap().len(), 0, "must NOT flatten BULK leg over sub-step dust");
    assert_eq!(risex_mock.placed_orders.lock().unwrap().len(), 0, "must NOT flatten opposite leg over sub-step dust");
}

#[test]
fn test_funding_batch_isolates_ambiguous_row_and_applies_remaining_rows() {
    let dir = tempdir().unwrap();
    let cfg = test_cfg();
    let now_ms = 1_700_500_000_000i64;
    let since_ms = now_ms - 86_400_000;
    let risk = RiskManager::new(
        cfg.risk.clone(),
        dir.path().join("sl_funding_iso.json"),
        now_ms / 1000,
    )
    .unwrap();
    let mut ledger =
        LedgerStore::open(dir.path(), "funding_iso.db", "funding_iso.jsonl").unwrap();

    let mk_pos = |pair_id: &str, sym: &str, short_venue: Venue, market_id: &str| {
        crate::types::PairPosition {
            pair_id: pair_id.into(),
            symbol: sym.into(),
            category: crate::types::AssetCategory::Crypto,
            long_venue: Venue::Lighter,
            short_venue,
            long_raw_symbol: sym.into(),
            short_raw_symbol: format!("{sym}-USD"),
            long_market_id: market_id.into(),
            short_market_id: format!("{sym}-USD"),
            long_tick_size: 0.01,
            long_step_size: 0.001,
            short_tick_size: 0.01,
            short_step_size: 0.001,
            state: PairState::PairedActive,
            target_notional_usd: 500.0,
            long_qty: 2.0,
            short_qty: 2.0,
            long_entry_px: 100.0,
            short_entry_px: 100.0,
            entry_basis_bps: 0.0,
            opened_ms: now_ms - 7_200_000,
            updated_ms: now_ms - 3_600_000,
            accrued_funding_usd: 0.0,
            realized_fees_usd: 0.0,
            active_maker_order: None,
            pending_orders: Vec::new(),
            unhedged_since_ms: None,
            low_carry_ticks: 0,
        }
    };

    // A: unique BTC pair (market_id="30")
    let btc_p = mk_pos("pair-btc-1", "BTC", Venue::Bulk, "30");
    // B: two overlapping active SOL pairs (market_id="10") -> ambiguous!
    let sol_p1 = mk_pos("pair-sol-1", "SOL", Venue::Bulk, "10");
    let mut sol_p2 = mk_pos("pair-sol-2", "SOL", Venue::EntropyHl, "10");
    // C: unique ETH pair (market_id="20")
    let eth_p = mk_pos("pair-eth-1", "ETH", Venue::Bulk, "20");

    ledger.upsert_position(&btc_p).unwrap();
    ledger.upsert_position(&sol_p1).unwrap();
    ledger.upsert_position(&sol_p2).unwrap();
    ledger.upsert_position(&eth_p).unwrap();

    let router = ExecutionRouter::new_paper(cfg.clone());
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);
    let btc_key = btc_p.pair_key();
    let sol1_key = sol_p1.pair_key();
    let sol2_key = sol_p2.pair_key();
    let eth_key = eth_p.pair_key();
    engine.positions.insert(btc_key.clone(), btc_p);
    engine.positions.insert(sol1_key.clone(), sol_p1);
    engine.positions.insert(sol2_key.clone(), sol_p2.clone());
    engine.positions.insert(eth_key.clone(), eth_p);

    // Order: A (BTC unique), B (SOL ambiguous), C (ETH unique), D (unmatched market 99)
    let raw = serde_json::json!({
        "position_fundings": [
            {"timestamp": (now_ms - 1_800_000) / 1000, "market_id": 30, "funding_id": 100, "change": 1.00},
            {"timestamp": (now_ms - 1_500_000) / 1000, "market_id": 10, "funding_id": 101, "change": 1.25},
            {"timestamp": (now_ms - 1_200_000) / 1000, "market_id": 20, "funding_id": 102, "change": 2.50},
            {"timestamp": (now_ms - 1_000_000) / 1000, "market_id": 99, "funding_id": 103, "change": 0.75}
        ]
    });

    // Run 1: A and C applied once, B skipped with attribution error, D unmatched
    let rows1 = crate::execution::funding::parse(Venue::Lighter, &raw, since_ms).unwrap();
    let r1 = engine
        .ingest_funding_batch(Venue::Lighter, since_ms, rows1, now_ms)
        .unwrap();
    assert_eq!(r1.applied, 2, "A and C must both be applied");
    assert_eq!(r1.duplicates, 0);
    assert_eq!(r1.unmatched, 1, "D must be counted as unmatched");
    assert_eq!(r1.attribution_errors, 1, "B must be counted as attribution error");
    assert!((engine.realized_pnl_usd - 3.50).abs() < 1e-9);
    assert!((engine.positions.get(&btc_key).unwrap().accrued_funding_usd - 1.00).abs() < 1e-9);
    assert!((engine.positions.get(&eth_key).unwrap().accrued_funding_usd - 2.50).abs() < 1e-9);
    assert_eq!(engine.positions.get(&sol1_key).unwrap().accrued_funding_usd, 0.0);
    assert_eq!(engine.positions.get(&sol2_key).unwrap().accrued_funding_usd, 0.0);
    assert!(engine
        .ledger
        .risk_event_types()
        .iter()
        .any(|t| t == "FUNDING_ATTRIBUTION_ERROR"));

    // Run 2 (idempotent replay of identical batch): A and C must NOT double-count
    let rows2 = crate::execution::funding::parse(Venue::Lighter, &raw, since_ms).unwrap();
    let r2 = engine
        .ingest_funding_batch(Venue::Lighter, since_ms, rows2, now_ms)
        .unwrap();
    assert_eq!(r2.applied, 0);
    assert_eq!(r2.duplicates, 2);
    assert_eq!(r2.unmatched, 1);
    assert_eq!(r2.attribution_errors, 1);
    assert!((engine.realized_pnl_usd - 3.50).abs() < 1e-9);

    // Resolve B's ambiguity (sol_p2 closed before B's timestamp) -> Run 3 backfills B once!
    sol_p2.state = PairState::Flat;
    sol_p2.updated_ms = now_ms - 2_000_000;
    engine.ledger.upsert_position(&sol_p2).unwrap();
    engine.positions.insert(sol2_key.clone(), sol_p2);
    let rows3 = crate::execution::funding::parse(Venue::Lighter, &raw, since_ms).unwrap();
    let r3 = engine
        .ingest_funding_batch(Venue::Lighter, since_ms, rows3, now_ms)
        .unwrap();
    assert_eq!(r3.applied, 1, "B must backfill exactly once after ambiguity resolved");
    assert_eq!(r3.duplicates, 2, "A and C remain deduplicated");
    assert_eq!(r3.unmatched, 1);
    assert_eq!(r3.attribution_errors, 0);
    assert!((engine.realized_pnl_usd - 4.75).abs() < 1e-9);
    assert!((engine.positions.get(&sol1_key).unwrap().accrued_funding_usd - 1.25).abs() < 1e-9);

    // Run 4: systemic SQLite failure must return Err (distinguished from attribution/unmatched)
    {
        let conn = rusqlite::Connection::open(dir.path().join("funding_iso.db")).unwrap();
        conn.execute("DROP TABLE funding_settlements", []).unwrap();
    }
    let raw_new = serde_json::json!({
        "position_fundings": [
            {"timestamp": (now_ms - 500_000) / 1000, "market_id": 20, "funding_id": 104, "change": 0.50}
        ]
    });
    let rows4 = crate::execution::funding::parse(Venue::Lighter, &raw_new, since_ms).unwrap();
    let err_db = engine.ingest_funding_batch(Venue::Lighter, since_ms, rows4, now_ms);
    assert!(err_db.is_err(), "systemic SQLite failure must abort batch with Err");
}

/// Audit Item 1: Cancel storm backoff + idempotent order & position verification.
/// Never auto-confirms cancellation solely on `order not found` or missing `statuses[0]`.
#[tokio::test]
async fn test_audit_item1_cancel_storm_backoff_and_not_found_never_auto_confirms() {
    use crate::execution::bulk::BulkExecutor;
    use serde_json::json;

    // 1. BULK parser must NEVER confirm cancel on `order not found` or missing `statuses[0]`
    let not_found_body = json!({
        "status": "ok",
        "response": {
            "type": "order",
            "data": {
                "statuses": [{ "cancelOneRejected": { "reason": "order not found" } }]
            }
        }
    });
    let ack_nf = BulkExecutor::parse_cancel_order_response(true, 200, &not_found_body);
    assert!(!ack_nf.confirmed_cancelled, "order not found must NEVER confirm cancel");
    assert!(ack_nf.reason.as_deref().unwrap_or("").contains("order not found"));

    let empty_statuses_body = json!({ "status": "ok", "message": "order not found" });
    let ack_empty = BulkExecutor::parse_cancel_order_response(true, 200, &empty_statuses_body);
    assert!(!ack_empty.confirmed_cancelled, "missing statuses[0] must NEVER confirm cancel");

    // 2. Engine rate-limiting/backoff prevents cancel storm & verifies fills/positions idempotently
    let mut cfg = test_cfg();
    cfg.risk.max_unhedged_usd = 200.0;
    cfg.risk.target_pair_notional_usd = 186.0;
    cfg.risk.venue_margin_guard_enabled = false;
    cfg.strategy.maker_quote_timeout_ms = 5_000;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    *bulk_mock.cancel_confirmed.lock().unwrap() = false;
    *bulk_mock.cancel_reason_override.lock().unwrap() =
        Some("bulk_cancel_failed http=200 body={\"cancelOneRejected\":\"order not found\"}".into());
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::Unknown, 0.0, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_600_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl_i1.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "item1.db", "item1.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    let st = base_sol_state(now_ms, -0.00002, 0.00022);
    engine.on_tick(&st, now_ms).await.unwrap();
    assert_eq!(engine.positions.values().next().unwrap().state, PairState::MakerResting);

    // Case A: Snapshot reveals unexpected fill (+1.0 SOL on BULK while local is 0.0) when cancel returns `not found`.
    // Engine MUST NOT mark cancelled, MUST pause with AccountPositionMismatch, and MUST backoff rapid ticks!
    let mut mismatch_snap = VenueSnapshot {
        venue: Some(Venue::Bulk),
        ..Default::default()
    };
    mismatch_snap.positions.insert("SOL".into(), 1.0);
    *bulk_mock.snapshot_override.lock().unwrap() = Some(mismatch_snap);

    for step in 0..8 {
        let t = now_ms + 6_000 + step * 200; // 8 ticks across 1.4s (< 2s not_found backoff)
        let st_t = base_sol_state(t, -0.00002, 0.00022);
        engine.on_tick(&st_t, t).await.unwrap();
    }
    assert_eq!(
        bulk_mock.cancelled_oids.lock().unwrap().len(),
        1,
        "backoff must cap cancel attempts to 1 during 2s backoff window (no cancel storm)"
    );
    let pos_a = engine.positions.values().next().unwrap();
    assert!(pos_a.active_maker_order.is_some(), "must NOT detach order when position mismatches");
    assert_eq!(pos_a.state, PairState::ReconcileRequired);
    assert!(engine.risk.is_venue_account_unreconciled(Venue::Bulk));
    assert!(engine
        .ledger
        .risk_event_types()
        .iter()
        .any(|t| t == "CANCEL_VERIFY_POSITION_MISMATCH"));

    // Case B: Snapshot reconciles to 0.0 position and 0 open orders.
    // 1st clean verification (after 2s backoff) MUST still hold (requires 2 independent clean verifications!).
    *bulk_mock.snapshot_override.lock().unwrap() = Some(VenueSnapshot {
        venue: Some(Venue::Bulk),
        ..Default::default()
    });
    engine.risk.clear_venue_account_pause_reasons(Venue::Bulk);

    let t_v1 = now_ms + 8_500; // > 6_000 + 2_000 backoff
    let st_v1 = base_sol_state(t_v1, -0.00002, 0.00022);
    engine.on_tick(&st_v1, t_v1).await.unwrap();
    assert_eq!(bulk_mock.cancelled_oids.lock().unwrap().len(), 2);
    let pos_b1 = engine.positions.values().next().unwrap();
    assert!(
        pos_b1.active_maker_order.is_some(),
        "single clean verification must still not detach order solely on not_found"
    );
    assert_eq!(pos_b1.active_maker_order.as_ref().unwrap().cancel_verify_clean_count, 1);

    // Rapid tick 1s later (< 4s 2nd-attempt backoff) must NOT call cancel_order again
    let t_mid = t_v1 + 1_000;
    let st_mid = base_sol_state(t_mid, -0.00002, 0.00022);
    engine.on_tick(&st_mid, t_mid).await.unwrap();
    assert_eq!(bulk_mock.cancelled_oids.lock().unwrap().len(), 2);

    // 2nd clean verification after 4s backoff resolves cleanly to Flat/Cancelled
    // (use zero carry on this tick so STEP 4 does not immediately open a brand-new pair)
    let t_v2 = t_v1 + 4_500;
    let st_v2 = base_sol_state(t_v2, 0.0, 0.0);
    engine.on_tick(&st_v2, t_v2).await.unwrap();
    assert_eq!(bulk_mock.cancelled_oids.lock().unwrap().len(), 3);
    let pos_b2 = engine.positions.values().next().unwrap();
    assert!(pos_b2.active_maker_order.is_none());
    assert_eq!(pos_b2.state, PairState::Flat);
    assert!(engine.risk.new_opens_allowed());
}

/// Audit Item 2: Lighter unreconciled protection blocks all new risk (opens, scale-ins,
/// non-reduce-only hedges, resting EntryMaker) while preserving safe cancels and reduce-only closes.
#[tokio::test]
async fn test_audit_item2_lighter_unreconciled_blocks_new_risk_and_preserves_safe_cancel_and_unwind() {
    use crate::execution::lighter::parse_lighter_account_snapshot;
    use crate::risk::PauseReason;
    use serde_json::json;

    // 1. Verify Lighter snapshot parser preserves both order_index and client_order_index
    let acct_json = json!({
        "accounts": [{
            "total_asset_value": "500.0",
            "available_balance": "350.0",
            "positions": [{"symbol": "WTI", "position": "2.5", "sign": -1}]
        }]
    });
    let active_json = json!({
        "orders": [
            {"order_index": 90001, "client_order_index": 123456},
            {"order_index": 90002, "client_order_index": 999999}
        ]
    });
    let parsed_snap = parse_lighter_account_snapshot(&acct_json, &active_json).unwrap();
    assert!((parsed_snap.positions["CL"] - (-2.5)).abs() < 1e-9);
    assert_eq!(parsed_snap.open_order_client_ids.get("90001").map(String::as_str), Some("123456"));
    assert_eq!(parsed_snap.open_order_client_ids.get("90002").map(String::as_str), Some("999999"));

    // 2. Setup BULK (long) + Lighter (short) pair with active resting EntryMaker on BULK
    let mut cfg = test_cfg();
    cfg.risk.max_unhedged_usd = 200.0;
    cfg.risk.target_pair_notional_usd = 186.0;
    cfg.risk.venue_margin_guard_enabled = false;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    let lighter_mock = Arc::new(MockVenueExecutor::new(Venue::Lighter, OrderStatus::Filled, 0.0));
    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Lighter, lighter_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_700_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl_i2.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "item2.db", "item2.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    let mut st = MarketState::default();
    st.transport_connected = true;
    for (venue, rate, mid) in [("bulk", -0.00002, 185.00), ("lighter", 0.00022, 185.02)] {
        st.apply_event(WireEvent::Book {
            venue: venue.into(),
            symbol: "SOL".into(),
            raw_symbol: "SOL-USD".into(),
            market_id: if venue == "lighter" { "2".into() } else { "SOL-USD".into() },
            bids: vec![[mid - 0.03, 200.0]],
            asks: vec![[mid + 0.03, 200.0]],
            mid,
            spread_bps: 3.24,
            recv_ms: now_ms,
            seq: 1,
        });
        st.apply_event(WireEvent::Funding {
            venue: venue.into(),
            symbol: "SOL".into(),
            raw_symbol: "SOL-USD".into(),
            market_id: if venue == "lighter" { "2".into() } else { "SOL-USD".into() },
            category: "crypto".into(),
            rate_1h_dec: rate,
            mark_px: mid,
            index_px: 185.0,
            funding_interval_h: 1.0,
            next_funding_ms: 0,
            tick_size: 0.01,
            step_size: 0.1,
            min_qty: 0.1,
            min_notional: 10.0,
            growth_mode: false,
            recv_ms: now_ms,
            seq: 2,
        });
    }

    // Tick 1: opens resting EntryMaker on BULK
    engine.on_tick(&st, now_ms).await.unwrap();
    let mk = engine.positions.values().next().unwrap().active_maker_order.clone().unwrap();
    assert_eq!(engine.positions.values().next().unwrap().state, PairState::MakerResting);

    // Inject Lighter unreconciled state (e.g. position mismatch + untracked open order)
    engine.risk.add_pause_reason(PauseReason::AccountPositionMismatch {
        venue: Venue::Lighter,
        symbol: "SOL".into(),
    });
    engine.risk.add_pause_reason(PauseReason::AccountUntrackedOpenOrder {
        venue: Venue::Lighter,
        order_id: "90002".into(),
    });
    assert!(engine.risk.is_venue_account_unreconciled(Venue::Lighter));
    assert!(!engine.risk.new_opens_allowed());

    // 2a. Late partial fill arrives on BULK EntryMaker while Lighter is unreconciled:
    // Engine MUST NOT open a new non-reduce-only hedge on Lighter! Instead it MUST cancel
    // the resting EntryMaker and safely reduce-only unwind the filled BULK leg!
    *bulk_mock.place_status.lock().unwrap() = OrderStatus::Filled;
    engine
        .on_order_update(
            OrderUpdateEvent {
                client_order_id: mk.client_order_id.clone(),
                exchange_order_id: mk.exchange_order_id.clone(),
                venue: Venue::Bulk,
                symbol: "SOL".into(),
                status: OrderStatus::PartiallyFilled,
                cum_filled_qty: 0.4,
                avg_fill_px: 184.97,
                cum_fee_usd: 0.0,
                fee_status: FeeStatus::ConfirmedZero,
                ts_ms: now_ms + 300,
                reason: None,
            },
            &st,
        )
        .await
        .unwrap();

    // Safe cancel was sent for BULK resting EntryMaker
    assert_eq!(bulk_mock.cancelled_oids.lock().unwrap().len(), 1);
    // ZERO non-reduce-only orders sent to unreconciled Lighter!
    assert!(
        lighter_mock.placed_orders.lock().unwrap().iter().all(|o| o.reduce_only),
        "unreconciled Lighter MUST NOT receive any non-reduce-only risk-increasing orders"
    );
    assert_eq!(lighter_mock.placed_orders.lock().unwrap().len(), 0);
    // Safe reduce-only unwind WAS allowed on BULK, flattening the 0.4 SOL exposure cleanly!
    let bulk_orders = bulk_mock.placed_orders.lock().unwrap().clone();
    assert_eq!(bulk_orders.len(), 2);
    assert!(bulk_orders[1].reduce_only, "unwind must be reduce_only");
    assert_eq!(bulk_orders[1].side, Side::Sell);
    assert!((bulk_orders[1].qty - 0.4).abs() < 1e-6);
    assert_eq!(engine.positions.values().next().unwrap().state, PairState::Flat);

    // 2b. Verify an existing PairedActive pair CAN still safely reduce-only close on BOTH legs
    // (including Lighter!) while Lighter is unreconciled, while new opens remain blocked.
    let active_pos = crate::types::PairPosition {
        pair_id: "arb5-lighter-unwind".into(),
        symbol: "SOL".into(),
        category: crate::types::AssetCategory::Crypto,
        long_venue: Venue::Bulk,
        short_venue: Venue::Lighter,
        long_raw_symbol: "SOL-USD".into(),
        short_raw_symbol: "SOL-USD".into(),
        long_market_id: "SOL-USD".into(),
        short_market_id: "2".into(),
        long_tick_size: 0.01,
        long_step_size: 0.1,
        short_tick_size: 0.01,
        short_step_size: 0.1,
        state: PairState::PairedActive,
        target_notional_usd: 185.0,
        long_qty: 1.0,
        short_qty: 1.0,
        long_entry_px: 185.0,
        short_entry_px: 185.02,
        entry_basis_bps: 1.08,
        opened_ms: now_ms,
        updated_ms: now_ms,
        accrued_funding_usd: 0.0,
        realized_fees_usd: 0.0,
        active_maker_order: None,
        pending_orders: Vec::new(),
        unhedged_since_ms: None,
        low_carry_ticks: 0,
    };
    let pkey = active_pos.pair_key();
    engine.positions.insert(pkey.clone(), active_pos);

    // Zero funding carry triggers normal exit -> both legs MUST close via reduce_only even while Lighter is unreconciled!
    st.fundings.get_mut(&(Venue::Bulk, "SOL".into())).unwrap().rate_1h_dec = 0.0;
    st.fundings.get_mut(&(Venue::Lighter, "SOL".into())).unwrap().rate_1h_dec = 0.0;
    engine.on_tick(&st, now_ms + 1_000).await.unwrap();
    engine.on_tick(&st, now_ms + 2_000).await.unwrap();

    let closed_pos = engine.positions.get(&pkey).unwrap();
    assert_eq!(closed_pos.state, PairState::Flat, "reduce-only close path MUST remain allowed while unreconciled");
    let lighter_orders = lighter_mock.placed_orders.lock().unwrap().clone();
    assert_eq!(lighter_orders.len(), 1);
    assert!(lighter_orders[0].reduce_only, "Lighter close order MUST be reduce_only");
    assert_eq!(lighter_orders[0].side, Side::Buy);
}

/// Audit Item 3: Replay test for MON `BASIS_JUMP` 2879.8bp anomaly.
/// Covers seq/timestamp ordering, cross-venue skew guard, single-venue spike quarantine,
/// stop-loss protection against corrupted MtM, clean multi-tick recovery, and symbol-level resub rebuild.
#[tokio::test]
async fn test_audit_item3_mon_basis_jump_2879bp_replay_isolation_and_recovery() {
    let dir = tempdir().unwrap();
    let mut cfg = test_cfg();
    cfg.risk.venue_margin_guard_enabled = false;
    cfg.risk.hourly_stop_loss_usd = 150.0;
    cfg.risk.max_basis_jump_bps = 50.0;

    let now_ms = 1_700_800_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl_i3.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "item3.db", "item3.jsonl").unwrap();
    let router = ExecutionRouter::new_paper(cfg.clone());
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    let mon_pos = crate::types::PairPosition {
        pair_id: "arb5-mon-live".into(),
        symbol: "MON".into(),
        category: crate::types::AssetCategory::Crypto,
        long_venue: Venue::Bulk,
        short_venue: Venue::Lighter,
        long_raw_symbol: "MON-USD".into(),
        short_raw_symbol: "MON".into(),
        long_market_id: "MON-USD".into(),
        short_market_id: "91".into(),
        long_tick_size: 0.0001,
        long_step_size: 0.1,
        short_tick_size: 0.0001,
        short_step_size: 0.1,
        state: PairState::PairedActive,
        target_notional_usd: 985.0,
        long_qty: 985.0,
        short_qty: 985.0,
        long_entry_px: 1.0000,
        short_entry_px: 1.0000,
        entry_basis_bps: 0.0,
        opened_ms: now_ms - 60_000,
        updated_ms: now_ms - 1_000,
        accrued_funding_usd: 0.0,
        realized_fees_usd: 0.0,
        active_maker_order: None,
        pending_orders: Vec::new(),
        unhedged_since_ms: None,
        low_carry_ticks: 0,
    };
    engine.positions.insert(mon_pos.pair_key(), mon_pos);

    let mut st = MarketState::default();
    st.transport_connected = true;
    let push_book = |st: &mut MarketState, venue: &str, mid: f64, half_spd: f64, recv_ms: i64, seq: u64| {
        st.apply_event(WireEvent::Book {
            venue: venue.into(),
            symbol: "MON".into(),
            raw_symbol: if venue == "bulk" { "MON-USD".into() } else { "MON".into() },
            market_id: if venue == "bulk" { "MON-USD".into() } else { "91".into() },
            bids: vec![[mid - half_spd, 2000.0]],
            asks: vec![[mid + half_spd, 2000.0]],
            mid,
            spread_bps: (2.0 * half_spd / mid) * 10_000.0,
            recv_ms,
            seq,
        });
    };
    for venue in ["bulk", "lighter"] {
        st.apply_event(WireEvent::Funding {
            venue: venue.into(),
            symbol: "MON".into(),
            raw_symbol: if venue == "bulk" { "MON-USD".into() } else { "MON".into() },
            market_id: if venue == "bulk" { "MON-USD".into() } else { "91".into() },
            category: "crypto".into(),
            rate_1h_dec: if venue == "lighter" { 0.0002 } else { 0.0 },
            mark_px: 1.0000,
            index_px: 1.0000,
            funding_interval_h: 1.0,
            next_funding_ms: 0,
            tick_size: 0.0001,
            step_size: 0.1,
            min_qty: 1.0,
            min_notional: 10.0,
            growth_mode: false,
            recv_ms: now_ms,
            seq: 1,
        });
    }

    // 1. Healthy synchronized books at 1.0000
    push_book(&mut st, "bulk", 1.0000, 0.0005, now_ms, 10);
    push_book(&mut st, "lighter", 1.0000, 0.0005, now_ms, 10);
    assert!(st.fresh_book_pair(Venue::Bulk, Venue::Lighter, "MON", now_ms, 5_000, 2_000).is_some());

    // 2. Regressive sequence (seq=9 <= 10) and regressive timestamp MUST be ignored
    push_book(&mut st, "lighter", 1.28798, 0.0005, now_ms + 50, 9);
    assert!((st.books[&(Venue::Lighter, "MON".into())].mid - 1.0000).abs() < 1e-9);
    push_book(&mut st, "lighter", 1.28798, 0.0005, now_ms - 50, 11);
    assert!((st.books[&(Venue::Lighter, "MON".into())].mid - 1.0000).abs() < 1e-9);

    // 3. Inject exact 2879.8bp single-venue corrupted tick on Lighter MON (mid=1.28798) while BULK & mark_px stay 1.0000!
    push_book(&mut st, "lighter", 1.28798, 0.0005, now_ms + 500, 12);
    assert!(
        st.is_book_quarantined(Venue::Lighter, "MON"),
        "2879.8bp uncorroborated single-venue spike MUST quarantine Lighter MON book"
    );
    assert!(
        st.fresh_book(Venue::Lighter, "MON", now_ms + 500, 5_000).is_none(),
        "quarantined book must NOT be returned by fresh_book"
    );

    // Tick engine: persistent hard stop-loss ($150) MUST NOT trip on the -$283 corrupted spike,
    // and BOOK_ANOMALY_ISOLATED must be logged instead of a false BASIS_JUMP!
    engine.on_tick(&st, now_ms + 500).await.unwrap();
    assert!(!engine.risk.halted, "corrupted single-venue book spike MUST NOT trip hard stop-loss");
    let evs = engine.ledger.risk_event_types();
    assert!(evs.iter().any(|e| e == "BOOK_ANOMALY_ISOLATED"));
    assert!(!evs.iter().any(|e| e == "BASIS_JUMP"));

    // 4. Recovery Path A: 1 clean tick stays quarantined; 2nd consecutive clean tick recovers cleanly!
    push_book(&mut st, "lighter", 1.0002, 0.0005, now_ms + 1_000, 13);
    assert!(st.is_book_quarantined(Venue::Lighter, "MON"), "1 clean tick must not exit quarantine prematurely");
    push_book(&mut st, "lighter", 1.0003, 0.0005, now_ms + 1_500, 14);
    assert!(!st.is_book_quarantined(Venue::Lighter, "MON"), "2 consecutive clean ticks must recover book");
    assert!(st.fresh_book(Venue::Lighter, "MON", now_ms + 1_500, 5_000).is_some());

    // 5. Recovery Path B: symbol-level FeedStatus invalidation (e.g. Lighter nonce_gap_resub) clears seq & rebuilds from seq=1!
    push_book(&mut st, "lighter", 1.28798, 0.0005, now_ms + 2_000, 15);
    assert!(st.is_book_quarantined(Venue::Lighter, "MON"));
    st.apply_event(WireEvent::FeedStatus {
        venue: "lighter".into(),
        connected: true,
        symbol: Some("MON".into()),
        reason: "nonce_gap_resub".into(),
        ws_recv_ms: now_ms + 2_100,
    });
    assert!(!st.is_book_quarantined(Venue::Lighter, "MON"));
    assert!(st.books.get(&(Venue::Lighter, "MON".into())).is_none());
    // Rebuilt snapshot starts cleanly even with reset seq=1!
    push_book(&mut st, "lighter", 1.0005, 0.0005, now_ms + 2_200, 1);
    assert!(st.fresh_book(Venue::Lighter, "MON", now_ms + 2_200, 5_000).is_some());

    // 6. Cross-venue timestamp skew (> 2s) blocks false BASIS_JUMP comparison
    push_book(&mut st, "bulk", 1.0000, 0.0005, now_ms + 2_200, 11);
    push_book(&mut st, "lighter", 1.0080, 0.0005, now_ms + 5_000, 2); // 2.8s skew, 80bp diff
    assert!(st.fresh_book_pair(Venue::Bulk, Venue::Lighter, "MON", now_ms + 5_000, 5_000, 2_000).is_none());
    engine.on_tick(&st, now_ms + 5_000).await.unwrap();
    assert!(!engine.ledger.risk_event_types().iter().any(|e| e == "BASIS_JUMP"));

    // 7. Genuine synchronized dual-venue basis jump (80bp, 0ms skew) logs BASIS_JUMP once (rate-limited)
    push_book(&mut st, "bulk", 1.0000, 0.0005, now_ms + 5_100, 12);
    engine.on_tick(&st, now_ms + 5_100).await.unwrap();
    engine.on_tick(&st, now_ms + 5_600).await.unwrap();
    let bj_count = engine.ledger.risk_event_types().iter().filter(|e| *e == "BASIS_JUMP").count();
    assert_eq!(bj_count, 1, "genuine synchronized BASIS_JUMP must log once and rate-limit duplicates");
}

/// Audit Item 4: CL historical fill deduplication by fill_id, explicit separation of missing fee vs zero fee,
/// separation of settlement/execution timestamp vs backfill timestamp, and dual-leg PnL verification.
#[test]
fn test_audit_item4_cl_fill_dedup_fee_missing_vs_zero_timestamps_and_dual_leg_pnl() {
    use crate::execution::bulk::BulkExecutor;
    use crate::execution::reconcile::reconcile_pair_fills_and_pnl;
    use serde_json::json;

    let exec_ts_open = 1_766_800_000_000i64;
    let exec_ts_close = 1_766_810_000_000i64;
    let backfill_ts = 1_766_820_000_000i64;

    // 1. Exact Dec 27 CL/WTI close fills on BULK: 5.955 * 81.048 + 0.235 * 81.025 = 6.19,
    //    VWAP = 81.04712682, total fee = $0.075252, WITH duplicate fill records that previously doubled to 12.38!
    let bulk_fills_raw = json!({
        "data": [
            {
                "fillId": "cl-close-1",
                "orderIdTaker": "oid-cl-close",
                "symbol": "WTI-USD",
                "isBuy": false,
                "isMaker": false,
                "amount": 5.955,
                "price": 81.048,
                "takerFee": -0.072395,
                "timestamp": exec_ts_close
            },
            {
                "fillId": "cl-close-1", // Duplicate by fillId!
                "orderIdTaker": "oid-cl-close",
                "symbol": "WTI-USD",
                "isBuy": false,
                "isMaker": false,
                "amount": 5.955,
                "price": 81.048,
                "takerFee": -0.072395,
                "timestamp": exec_ts_close
            },
            {
                "fillId": "cl-close-2",
                "orderIdTaker": "oid-cl-close",
                "symbol": "WTI-USD",
                "isBuy": false,
                "isMaker": false,
                "amount": 0.235,
                "price": 81.025,
                "takerFee": -0.002857,
                "timestamp": exec_ts_close
            }
        ]
    });

    let parsed_bulk_close = BulkExecutor::parse_execution_fills(&bulk_fills_raw, Some("CL"), backfill_ts);
    assert_eq!(parsed_bulk_close.len(), 2, "duplicate fillId must be deduplicated");
    let total_qty: f64 = parsed_bulk_close.iter().map(|f| f.qty).sum();
    let total_notional: f64 = parsed_bulk_close.iter().map(|f| f.qty * f.price).sum();
    let total_fee: f64 = parsed_bulk_close.iter().map(|f| f.fee_usd.unwrap()).sum();
    assert!((total_qty - 6.19).abs() < 1e-9, "CL qty must be 6.19, not 12.38");
    assert!((total_notional / total_qty - 81.0471268174).abs() < 1e-6);
    assert!((total_fee - 0.075252).abs() < 1e-9);
    assert!(parsed_bulk_close.iter().all(|f| f.fee_status == FeeStatus::Reported));
    assert!(parsed_bulk_close.iter().all(|f| f.executed_ts_ms == exec_ts_close));
    assert!(parsed_bulk_close.iter().all(|f| f.backfilled_ts_ms == backfill_ts));

    // 2. Mixed aggregate (without fee) + component fills (with fee) in BULK `statuses[]` preserves exact qty AND fee!
    let cl_req = OrderRequest {
        client_order_id: "c-cl-close".into(),
        venue: Venue::Bulk,
        symbol: "CL".into(),
        raw_symbol: "WTI-USD".into(),
        market_id: "WTI-USD".into(),
        side: Side::Sell,
        order_type: OrderType::Ioc,
        price: 81.0,
        qty: 6.19,
        reduce_only: true,
        tick_size: 0.001,
        step_size: 0.001,
    };
    let mixed_statuses = json!({
        "status": "ok",
        "response": {
            "type": "order",
            "data": {
                "statuses": [
                    { "filled": { "oid": "oid-cl", "totalSz": 6.19, "avgPx": 81.04712682 } },
                    { "filled": { "oid": "oid-cl", "fillId": "f1", "totalSz": 5.955, "avgPx": 81.048, "takerFee": -0.072395 } },
                    { "filled": { "oid": "oid-cl", "fillId": "f2", "totalSz": 0.235, "avgPx": 81.025, "takerFee": -0.002857 } }
                ]
            }
        }
    });
    let ack = BulkExecutor::parse_place_order_response(&cl_req, true, 200, &mixed_statuses, backfill_ts);
    assert_eq!(ack.status, OrderStatus::Filled);
    assert!((ack.filled_qty - 6.19).abs() < 1e-9);
    assert!((ack.fee_usd - 0.075252).abs() < 1e-9);
    assert_eq!(ack.fee_status, FeeStatus::Reported);

    // 3. Persist fills in SQLite & verify deduplication + SQL NULL for Missing fee vs 0.0 for ConfirmedZero
    let dir = tempdir().unwrap();
    let mut store = LedgerStore::open(dir.path(), "item4.db", "item4.jsonl").unwrap();

    let bulk_open_zero_fee = ExecutionFill {
        fill_id: "cl-open-bulk-1".into(),
        venue: Venue::Bulk,
        symbol: "CL".into(),
        order_id: "oid-bulk-open".into(),
        side: Side::Buy,
        qty: 6.19,
        price: 80.50,
        fee_usd: Some(0.0),
        fee_status: FeeStatus::ConfirmedZero, // Explicit 0-fee Maker
        executed_ts_ms: exec_ts_open,
        backfilled_ts_ms: backfill_ts,
    };
    let lighter_open_missing_fee = ExecutionFill {
        fill_id: "cl-open-lt-1".into(),
        venue: Venue::Lighter,
        symbol: "CL".into(),
        order_id: "oid-lt-open".into(),
        side: Side::Sell,
        qty: 6.19,
        price: 80.60,
        fee_usd: None,
        fee_status: FeeStatus::Missing, // Omitted fee field!
        executed_ts_ms: exec_ts_open,
        backfilled_ts_ms: backfill_ts,
    };
    let lighter_close_zero_fee = ExecutionFill {
        fill_id: "cl-close-lt-1".into(),
        venue: Venue::Lighter,
        symbol: "CL".into(),
        order_id: "oid-lt-close".into(),
        side: Side::Buy,
        qty: 6.19,
        price: 81.10,
        fee_usd: Some(0.0),
        fee_status: FeeStatus::ConfirmedZero,
        executed_ts_ms: exec_ts_close,
        backfilled_ts_ms: backfill_ts,
    };

    assert!(store.record_execution_fill(&bulk_open_zero_fee).unwrap());
    assert!(!store.record_execution_fill(&bulk_open_zero_fee).unwrap(), "SQLite must deduplicate by (venue, fill_id)");
    for f in &parsed_bulk_close {
        assert!(store.record_execution_fill(f).unwrap());
    }
    assert!(store.record_execution_fill(&lighter_open_missing_fee).unwrap());
    assert!(store.record_execution_fill(&lighter_close_zero_fee).unwrap());

    let loaded = store.load_execution_fills("CL").unwrap();
    assert_eq!(loaded.len(), 5);
    let lt_open_loaded = loaded.iter().find(|f| f.fill_id == "cl-open-lt-1").unwrap();
    assert_eq!(lt_open_loaded.fee_status, FeeStatus::Missing);
    assert_eq!(lt_open_loaded.fee_usd, None);
    let bulk_open_loaded = loaded.iter().find(|f| f.fill_id == "cl-open-bulk-1").unwrap();
    assert_eq!(bulk_open_loaded.fee_status, FeeStatus::ConfirmedZero);
    assert_eq!(bulk_open_loaded.fee_usd, Some(0.0));

    let funding = vec![
        FundingSettlement {
            settlement_id: "f-cl-1".into(),
            pair_id: "pair-cl".into(),
            venue: Venue::Lighter,
            symbol: "CL".into(),
            amount_usd: 0.317318,
            ts_ms: exec_ts_open + 3_600_000,
            recorded_ms: Some(backfill_ts),
        },
        FundingSettlement {
            settlement_id: "f-cl-1".into(), // Duplicate!
            pair_id: "pair-cl".into(),
            venue: Venue::Lighter,
            symbol: "CL".into(),
            amount_usd: 0.317318,
            ts_ms: exec_ts_open + 3_600_000,
            recorded_ms: Some(backfill_ts + 500),
        },
    ];

    // 4. Dual-leg PnL with a Missing-fee fill MUST report `fees_complete == false` and `net_pnl_usd == None`!
    let r_incomplete = reconcile_pair_fills_and_pnl("CL", Venue::Bulk, Venue::Lighter, &loaded, &funding);
    assert!(!r_incomplete.fees_complete);
    assert_eq!(r_incomplete.total_missing_fee_fills, 1);
    assert_eq!(r_incomplete.total_confirmed_zero_fee_fills, 2);
    assert!(r_incomplete.net_pnl_usd.is_none(), "missing fee must prevent claiming exact net PnL");
    assert_eq!(r_incomplete.duplicate_funding_skipped, 1);
    assert_eq!(r_incomplete.earliest_funding_settlement_ts_ms, Some(exec_ts_open + 3_600_000));
    assert_eq!(r_incomplete.earliest_funding_recorded_ts_ms, Some(backfill_ts));

    // 5. Once Lighter open fee is confirmed zero, exact dual-leg PnL reconciles to the micro-dollar!
    let mut complete_fills = loaded;
    for f in &mut complete_fills {
        if f.fill_id == "cl-open-lt-1" {
            f.fee_usd = Some(0.0);
            f.fee_status = FeeStatus::ConfirmedZero;
        }
    }
    // Also append a duplicate fill to verify in-memory dedup inside reconciler
    complete_fills.push(parsed_bulk_close[0].clone());
    let r = reconcile_pair_fills_and_pnl("CL", Venue::Bulk, Venue::Lighter, &complete_fills, &funding);
    assert!(r.fees_complete);
    assert_eq!(r.duplicate_fills_skipped, 1);
    assert!((r.long_leg.closed_qty - 6.19).abs() < 1e-9);
    assert!((r.short_leg.closed_qty - 6.19).abs() < 1e-9);
    assert!(r.long_leg.net_open_qty.abs() < 1e-9);
    assert!(r.short_leg.net_open_qty.abs() < 1e-9);
    // Long leg gross = (81.0471268174475 - 80.50) * 6.19 = +3.386715
    // Short leg gross = (80.60 - 81.10) * 6.19 = -3.095000
    // Combined gross = +0.291715; fee = 0.075252; funding = +0.317318 => net = +0.533781
    let expected_long_gross = (5.955 * 81.048 + 0.235 * 81.025) - (6.19 * 80.50);
    let expected_short_gross = (80.60 - 81.10) * 6.19;
    let expected_net = expected_long_gross + expected_short_gross - 0.075252 + 0.317318;
    assert!((r.long_leg.gross_trading_pnl_usd - expected_long_gross).abs() < 1e-6);
    assert!((r.short_leg.gross_trading_pnl_usd - expected_short_gross).abs() < 1e-6);
    assert!((r.total_reported_fee_usd - 0.075252).abs() < 1e-9);
    assert!((r.funding_pnl_usd - 0.317318).abs() < 1e-9);
    assert!((r.net_pnl_usd.unwrap() - expected_net).abs() < 1e-6);
}

// =========================================================================
// Five independent reviewer assertions (incorporated verbatim, unweakened)
// =========================================================================

#[tokio::test]
async fn independent_stale() {
    let mut cfg = test_cfg();
    cfg.risk.max_unhedged_usd = 200.0;
    cfg.risk.target_pair_notional_usd = 186.0;
    cfg.risk.venue_margin_guard_enabled = false;
    cfg.strategy.maker_quote_timeout_ms = 5_000;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    *bulk_mock.cancel_confirmed.lock().unwrap() = false;
    *bulk_mock.cancel_reason_override.lock().unwrap() =
        Some("bulk_cancel_failed http=200 body={\"cancelOneRejected\":\"order not found\"}".into());
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::Unknown, 0.0, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_600_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl_i1.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "item1.db", "item1.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    let st = base_sol_state(now_ms, -0.00002, 0.00022);
    engine.on_tick(&st, now_ms).await.unwrap();
    assert_eq!(engine.positions.values().next().unwrap().state, PairState::MakerResting);

    let mut m = base_sol_state(now_ms + 100, 0.0, 0.0);
    assert!(m
        .apply_event(WireEvent::FeedStatus {
            venue: "bulk".into(),
            symbol: Some("SOL".into()),
            reason: "book_invalid".into(),
            connected: true,
            ws_recv_ms: now_ms + 100,
        })
        .is_none());
    engine.on_tick(&m, now_ms + 100).await.unwrap();
    assert_eq!(bulk_mock.cancelled_oids.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn independent_reject() {
    let mut cfg = test_cfg();
    cfg.risk.max_unhedged_usd = 200.0;
    cfg.risk.target_pair_notional_usd = 186.0;
    cfg.strategy.unhedged_timeout_ms = 5_000;
    cfg.strategy.maker_quote_timeout_ms = 8_000;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Rejected, 3.5));

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_000_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "r403.db", "r403.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    let st0 = base_sol_state(now_ms, -0.00002, 0.00022);
    engine.on_tick(&st0, now_ms).await.unwrap();

    // t=1s: BULK fills 0.3 SOL, RiseX explicitly REJECTS hedge
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::PartiallyFilled, 0.3, 184.97));
    // Allow BULK reduce-only close order to fill when emergency flatten fires
    *bulk_mock.place_status.lock().unwrap() = OrderStatus::Filled;

    *bulk_mock.cancel_confirmed.lock().unwrap() = false;
    let t = now_ms + 1000;
    engine
        .on_tick(&base_sol_state(t, -0.00002, 0.00022), t)
        .await
        .unwrap();
    let mk = engine
        .positions
        .values()
        .next()
        .unwrap()
        .active_maker_order
        .as_ref()
        .unwrap();
    assert_eq!(bulk_mock.cancelled_oids.lock().unwrap().len(), 1);
    assert_eq!(mk.cancel_attempts, 1);
}

#[tokio::test]
async fn independent_clean() {
    let mut cfg = test_cfg();
    cfg.risk.max_unhedged_usd = 200.0;
    cfg.risk.target_pair_notional_usd = 186.0;
    cfg.risk.venue_margin_guard_enabled = false;
    cfg.strategy.maker_quote_timeout_ms = 5_000;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    *bulk_mock.cancel_confirmed.lock().unwrap() = false;
    *bulk_mock.cancel_reason_override.lock().unwrap() =
        Some("bulk_cancel_failed http=200 body={\"cancelOneRejected\":\"order not found\"}".into());
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::Unknown, 0.0, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_600_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl_i1.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "item1.db", "item1.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    let st = base_sol_state(now_ms, -0.00002, 0.00022);
    engine.on_tick(&st, now_ms).await.unwrap();
    assert_eq!(engine.positions.values().next().unwrap().state, PairState::MakerResting);

    for (dt, status) in [
        (6000, OrderStatus::Unknown),
        (6500, OrderStatus::Resting),
        (8100, OrderStatus::Unknown),
    ] {
        *bulk_mock.query_override.lock().unwrap() = Some((status, 0.0, 0.0));
        engine
            .on_tick(&base_sol_state(now_ms + dt, 0.0, 0.0), now_ms + dt)
            .await
            .unwrap();
    }
    assert!(engine
        .positions
        .values()
        .next()
        .unwrap()
        .active_maker_order
        .is_some());
}

#[tokio::test]
async fn independent_partial() {
    let mut cfg = test_cfg();
    cfg.risk.max_unhedged_usd = 200.0;
    cfg.risk.target_pair_notional_usd = 186.0;
    cfg.risk.venue_margin_guard_enabled = false;
    cfg.strategy.maker_quote_timeout_ms = 5_000;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    *bulk_mock.cancel_confirmed.lock().unwrap() = false;
    *bulk_mock.cancel_reason_override.lock().unwrap() =
        Some("bulk_cancel_failed http=200 body={\"cancelOneRejected\":\"order not found\"}".into());
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::Unknown, 0.0, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_600_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl_i1.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "item1.db", "item1.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    let st = base_sol_state(now_ms, -0.00002, 0.00022);
    engine.on_tick(&st, now_ms).await.unwrap();
    assert_eq!(engine.positions.values().next().unwrap().state, PairState::MakerResting);

    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::PartiallyFilled, 0.3, 184.97));
    engine
        .on_venue_disconnect(Some(Venue::Bulk), "down", now_ms + 100)
        .await;
    engine
        .on_tick(&base_sol_state(now_ms + 300, 0.0, 0.0), now_ms + 300)
        .await
        .unwrap();
    assert_eq!(engine.positions.values().next().unwrap().long_qty, 0.3);
    assert_eq!(risex_mock.placed_orders.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn independent_mark() {
    let dir = tempdir().unwrap();
    let mut cfg = test_cfg();
    cfg.risk.venue_margin_guard_enabled = false;
    cfg.risk.hourly_stop_loss_usd = 150.0;
    cfg.risk.max_basis_jump_bps = 50.0;

    let now_ms = 1_700_800_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl_i3.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "item3.db", "item3.jsonl").unwrap();
    let router = ExecutionRouter::new_paper(cfg.clone());
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    let mon_pos = crate::types::PairPosition {
        pair_id: "arb5-mon-live".into(),
        symbol: "MON".into(),
        category: crate::types::AssetCategory::Crypto,
        long_venue: Venue::Bulk,
        short_venue: Venue::Lighter,
        long_raw_symbol: "MON-USD".into(),
        short_raw_symbol: "MON".into(),
        long_market_id: "MON-USD".into(),
        short_market_id: "91".into(),
        long_tick_size: 0.0001,
        long_step_size: 0.1,
        short_tick_size: 0.0001,
        short_step_size: 0.1,
        state: PairState::PairedActive,
        target_notional_usd: 985.0,
        long_qty: 985.0,
        short_qty: 985.0,
        long_entry_px: 1.0000,
        short_entry_px: 1.0000,
        entry_basis_bps: 0.0,
        opened_ms: now_ms - 60_000,
        updated_ms: now_ms - 1_000,
        accrued_funding_usd: 0.0,
        realized_fees_usd: 0.0,
        active_maker_order: None,
        pending_orders: Vec::new(),
        unhedged_since_ms: None,
        low_carry_ticks: 0,
    };
    engine.positions.insert(mon_pos.pair_key(), mon_pos);

    let mut st = MarketState::default();
    st.transport_connected = true;
    let push_book =
        |st: &mut MarketState, venue: &str, mid: f64, half_spd: f64, recv_ms: i64, seq: u64| {
            st.apply_event(WireEvent::Book {
                venue: venue.into(),
                symbol: "MON".into(),
                raw_symbol: if venue == "bulk" {
                    "MON-USD".into()
                } else {
                    "MON".into()
                },
                market_id: if venue == "bulk" {
                    "MON-USD".into()
                } else {
                    "91".into()
                },
                bids: vec![[mid - half_spd, 2000.0]],
                asks: vec![[mid + half_spd, 2000.0]],
                mid,
                spread_bps: (2.0 * half_spd / mid) * 10_000.0,
                recv_ms,
                seq,
            });
        };
    for venue in ["bulk", "lighter"] {
        st.apply_event(WireEvent::Funding {
            venue: venue.into(),
            symbol: "MON".into(),
            raw_symbol: if venue == "bulk" {
                "MON-USD".into()
            } else {
                "MON".into()
            },
            market_id: if venue == "bulk" {
                "MON-USD".into()
            } else {
                "91".into()
            },
            category: "crypto".into(),
            rate_1h_dec: if venue == "lighter" { 0.0002 } else { 0.0 },
            mark_px: 1.0000,
            index_px: 1.0000,
            funding_interval_h: 1.0,
            next_funding_ms: 0,
            tick_size: 0.0001,
            step_size: 0.1,
            min_qty: 1.0,
            min_notional: 10.0,
            growth_mode: false,
            recv_ms: now_ms,
            seq: 1,
        });
    }
    for i in 1..=3 {
        push_book(&mut st, "lighter", 1.2879, 0.0001, now_ms + i, i as u64);
    }
    assert!(st.is_book_quarantined(Venue::Lighter, "MON"));
}

// =========================================================================
// Additional permanent regressions covering Findings #1, #5, #6, #8, #9, #12
// =========================================================================

#[test]
fn test_review_f1_malformed_bulk_and_lighter_snapshots_rejected() {
    use crate::execution::bulk::BulkExecutor;
    use crate::execution::lighter::parse_lighter_account_snapshot;
    use serde_json::json;

    // BULK: missing symbol or non-numeric size in positions MUST error (never masquerade as 0 position)
    let bulk_bad_sym = json!([{
        "fullAccount": {
            "positions": [{"size": 1.5}],
            "openOrders": []
        }
    }]);
    assert!(BulkExecutor::parse_full_account_snapshot(&bulk_bad_sym).is_err());

    let bulk_bad_size = json!([{
        "fullAccount": {
            "positions": [{"symbol": "SOL-USD", "size": "NaN"}],
            "openOrders": []
        }
    }]);
    assert!(BulkExecutor::parse_full_account_snapshot(&bulk_bad_size).is_err());

    // Lighter: missing positions array, missing sign on non-zero position, or invalid position MUST error
    let lt_orders = json!({"orders": []});
    let lt_missing_pos = json!({"accounts": [{"total_asset_value": "100"}]});
    assert!(parse_lighter_account_snapshot(&lt_missing_pos, &lt_orders).is_err());

    let lt_missing_sign = json!({"accounts": [{"positions": [{"symbol": "SOL", "position": "2.0"}]}]});
    assert!(parse_lighter_account_snapshot(&lt_missing_sign, &lt_orders).is_err());

    let lt_bad_pos = json!({"accounts": [{"positions": [{"symbol": "SOL", "position": "bad", "sign": 1}]}]});
    assert!(parse_lighter_account_snapshot(&lt_bad_pos, &lt_orders).is_err());
}

#[tokio::test]
async fn test_review_f5_bulk_fills_no_fake_cancel_ondo_arcus_200_err_and_initial_cancel_fill() {
    use crate::execution::arcus::ArcusExecutor;
    use crate::execution::bulk::BulkExecutor;
    use crate::execution::ondo::OndoExecutor;
    use serde_json::json;

    // 1. BULK parse_order_from_fills MUST NOT fabricate terminal Cancelled on partial fill,
    //    and MUST NOT declare Filled at 0.999 * expected_qty.
    let q = OrderQuery {
        venue: Venue::Bulk,
        symbol: "SOL".into(),
        raw_symbol: "SOL-USD".into(),
        market_id: "SOL-USD".into(),
        client_order_id: "c1".into(),
        exchange_order_id: "oid_p".into(),
        expected_qty: 1.0,
    };
    let fills_partial = json!({"data": [{"orderIdMaker": "oid_p", "amount": 0.3, "price": 185.0, "makerFee": 0.0, "isBuy": true}]});
    let ack_p = BulkExecutor::parse_order_from_fills(&q, &fills_partial, 1000).unwrap();
    assert_eq!(ack_p.status, OrderStatus::PartiallyFilled);

    let fills_999 = json!({"data": [{"orderIdMaker": "oid_p", "amount": 0.999, "price": 185.0, "makerFee": 0.0, "isBuy": true}]});
    let ack_999 = BulkExecutor::parse_order_from_fills(&q, &fills_999, 1000).unwrap();
    assert_eq!(ack_999.status, OrderStatus::PartiallyFilled);

    // 2. Ondo & Arcus HTTP 200 business errors must NEVER confirm cancel
    for bad_body in [
        json!({"error": "order not found"}),
        json!({"code": 4001, "message": "rejected"}),
        json!({"status": "rejected"}),
        json!({}),
    ] {
        assert!(!OndoExecutor::parse_cancel_response(true, 200, &bad_body).confirmed_cancelled);
        assert!(!ArcusExecutor::parse_cancel_response(true, 200, &bad_body).confirmed_cancelled);
    }
    assert!(OndoExecutor::parse_cancel_response(true, 200, &json!({"success": true, "result": {"status": "cancelled"}})).confirmed_cancelled);
    assert!(ArcusExecutor::parse_cancel_response(true, 200, &json!({"status": "CANCELLED"})).confirmed_cancelled);

    // 3. Initial Maker ACK returning Cancelled WITH filled_qty > 0 MUST credit fill & hedge (never Flat)
    let mut cfg = test_cfg();
    cfg.risk.max_unhedged_usd = 200.0;
    cfg.risk.target_pair_notional_usd = 186.0;
    cfg.risk.venue_margin_guard_enabled = false;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Cancelled, 0.0));
    *bulk_mock.place_fill_ratio.lock().unwrap() = Some(0.4);
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_900_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl_f5.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "f5.db", "f5.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    engine
        .on_tick(&base_sol_state(now_ms, -0.00002, 0.00022), now_ms)
        .await
        .unwrap();
    let pos = engine.positions.values().next().expect("partial fill on Cancelled ACK must not be dropped");
    assert!(pos.long_qty > 0.3);
    assert!((pos.long_qty - pos.short_qty).abs() < 1e-6);
    assert_eq!(pos.state, PairState::PairedActive);
    assert_eq!(risex_mock.placed_orders.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn test_review_f6_deterministic_peer_median_and_untrusted_valuation_pause() {
    use crate::risk::PauseReason;

    let dir = tempdir().unwrap();
    let mut cfg = test_cfg();
    cfg.risk.venue_margin_guard_enabled = false;
    cfg.risk.hourly_stop_loss_usd = 150.0;
    cfg.transport.stale_book_ms = 5_000;
    cfg.transport.stale_funding_ms = 30_000;

    let now_ms = 1_700_950_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl_f6.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "f6.db", "f6.jsonl").unwrap();
    let router = ExecutionRouter::new_paper(cfg.clone());
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    let pos = crate::types::PairPosition {
        pair_id: "arb5-mon-uv".into(),
        symbol: "MON".into(),
        category: crate::types::AssetCategory::Crypto,
        long_venue: Venue::Bulk,
        short_venue: Venue::Lighter,
        long_raw_symbol: "MON-USD".into(),
        short_raw_symbol: "MON".into(),
        long_market_id: "MON-USD".into(),
        short_market_id: "91".into(),
        long_tick_size: 0.0001,
        long_step_size: 0.1,
        short_tick_size: 0.0001,
        short_step_size: 0.1,
        state: PairState::PairedActive,
        target_notional_usd: 500.0,
        long_qty: 500.0,
        short_qty: 500.0,
        long_entry_px: 1.0,
        short_entry_px: 1.0,
        entry_basis_bps: 0.0,
        opened_ms: now_ms - 10_000,
        updated_ms: now_ms - 1_000,
        accrued_funding_usd: 0.0,
        realized_fees_usd: 0.0,
        active_maker_order: None,
        pending_orders: Vec::new(),
        unhedged_since_ms: None,
        low_carry_ticks: 0,
    };
    engine.positions.insert(pos.pair_key(), pos);

    // 1. Deterministic peer median across 3 healthy peers (1.00, 1.00, 1.30 -> median 1.00)
    //    quarantines an incoming 1.2879 tick regardless of HashMap iteration order.
    let mut st = MarketState::default();
    st.transport_connected = true;
    for (v, mid) in [("bulk", 1.00), ("risex", 1.00), ("arcus", 1.30)] {
        st.apply_event(WireEvent::Book {
            venue: v.into(),
            symbol: "MON".into(),
            raw_symbol: "MON-USD".into(),
            market_id: "1".into(),
            bids: vec![[mid - 0.0001, 1000.0]],
            asks: vec![[mid + 0.0001, 1000.0]],
            mid,
            spread_bps: 2.0,
            recv_ms: now_ms,
            seq: 1,
        });
    }
    st.apply_event(WireEvent::Book {
        venue: "lighter".into(),
        symbol: "MON".into(),
        raw_symbol: "MON".into(),
        market_id: "91".into(),
        bids: vec![[1.2878, 1000.0]],
        asks: vec![[1.2880, 1000.0]],
        mid: 1.2879,
        spread_bps: 1.55,
        recv_ms: now_ms + 10,
        seq: 1,
    });
    assert!(st.is_book_quarantined(Venue::Lighter, "MON"));

    // 2. When Lighter stays quarantined past max_funding_age_ms (60s) with no fresh mark_px,
    //    `on_tick` must pause opens with UntrustedValuation + alert, without falsely tripping StopLoss.
    let stale_now = now_ms + 70_000;
    engine.on_tick(&st, stale_now).await.unwrap();
    assert!(!engine.risk.new_opens_allowed());
    assert!(engine.risk.pause_reasons.contains(&PauseReason::UntrustedValuation {
        venue: Venue::Lighter,
        symbol: "MON".into(),
    }));
    assert!(!engine.risk.stop_loss.is_tripped());
    assert!(engine.ledger.risk_event_types().contains(&"UNTRUSTED_VALUATION".to_string()));
}

#[tokio::test]
async fn test_review_f8_live_fill_ingestion_fee_upgrade_conflict_and_is_maker_oid() {
    use crate::execution::bulk::BulkExecutor;
    use crate::types::{OrderRole, TrackedOrder};
    use serde_json::json;

    // 1. `isMaker: true` MUST select `orderIdMaker`, `isMaker: false` MUST select `orderIdTaker`
    let raw_fills = json!({
        "data": [
            {
                "slot": 100, "sequence": 1, "symbol": "CL-USD", "isBuy": true, "isMaker": true,
                "orderIdMaker": "oid_maker_1", "orderIdTaker": "oid_taker_other",
                "amount": 2.0, "price": 80.5, "makerFee": 0.0, "takerFee": -0.05, "timestamp": 1700000001000i64
            },
            {
                "slot": 100, "sequence": 2, "symbol": "CL-USD", "isBuy": false, "isMaker": false,
                "orderIdMaker": "oid_maker_other", "orderIdTaker": "oid_taker_2",
                "amount": 2.0, "price": 81.0, "makerFee": 0.0, "takerFee": -0.08, "timestamp": 1700000002000i64
            }
        ]
    });
    let parsed = BulkExecutor::parse_execution_fills(&raw_fills, Some("CL"), 1700000010000);
    assert_eq!(parsed.len(), 2);
    assert_eq!(parsed[0].order_id, "oid_maker_1");
    assert_eq!(parsed[0].fee_status, FeeStatus::ConfirmedZero);
    assert_eq!(parsed[1].order_id, "oid_taker_2");
    assert_eq!(parsed[1].fee_status, FeeStatus::Reported);
    assert!((parsed[1].fee_usd.unwrap() - 0.08).abs() < 1e-9);

    // 2. Live `ingest_execution_fills`: Missing -> Reported upgrades order fee & deducts realized_pnl ONCE,
    //    replays idempotently, and emits FILL_FEE_CONFLICT without overwriting on conflicting fee.
    let dir = tempdir().unwrap();
    let cfg = test_cfg();
    let now_ms = 1_701_000_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl_f8.json"), now_ms / 1000).unwrap();
    let mut ledger = LedgerStore::open(dir.path(), "f8.db", "f8.jsonl").unwrap();

    // Seed an order recorded with Missing fee (0.0) linked to a live position
    let req = OrderRequest {
        client_order_id: "cid_cl_1".into(),
        venue: Venue::Bulk,
        symbol: "CL".into(),
        raw_symbol: "CL-USD".into(),
        market_id: "CL-USD".into(),
        side: Side::Buy,
        order_type: OrderType::Ioc,
        price: 80.5,
        qty: 2.0,
        reduce_only: false,
        tick_size: 0.001,
        step_size: 0.01,
    };
    let ack = OrderAck {
        client_order_id: "cid_cl_1".into(),
        exchange_order_id: "oid_cl_1".into(),
        venue: Venue::Bulk,
        symbol: "CL".into(),
        side: Side::Buy,
        status: OrderStatus::Filled,
        filled_qty: 2.0,
        avg_fill_px: 80.5,
        fee_usd: 0.0,
        fee_status: FeeStatus::Missing,
        reason: None,
        ts_ms: now_ms,
    };
    ledger.record_order(&req, &ack).unwrap();
    let pos = crate::types::PairPosition {
        pair_id: "arb5-cl-1".into(),
        symbol: "CL".into(),
        category: crate::types::AssetCategory::Rwa,
        long_venue: Venue::Bulk,
        short_venue: Venue::Lighter,
        long_raw_symbol: "CL-USD".into(),
        short_raw_symbol: "WTI".into(),
        long_market_id: "CL-USD".into(),
        short_market_id: "42".into(),
        long_tick_size: 0.001,
        long_step_size: 0.01,
        short_tick_size: 0.001,
        short_step_size: 0.01,
        state: PairState::PairedActive,
        target_notional_usd: 161.0,
        long_qty: 2.0,
        short_qty: 2.0,
        long_entry_px: 80.5,
        short_entry_px: 80.6,
        entry_basis_bps: 12.4,
        opened_ms: now_ms,
        updated_ms: now_ms,
        accrued_funding_usd: 0.0,
        realized_fees_usd: 0.0,
        active_maker_order: None,
        pending_orders: Vec::new(),
        unhedged_since_ms: None,
        low_carry_ticks: 0,
    };
    let trk = TrackedOrder {
        client_order_id: "cid_cl_1".into(),
        exchange_order_id: "oid_cl_1".into(),
        pair_id: pos.pair_id.clone(),
        venue: Venue::Bulk,
        symbol: "CL".into(),
        raw_symbol: "CL-USD".into(),
        market_id: "CL-USD".into(),
        side: Side::Buy,
        order_type: OrderType::Ioc,
        role: OrderRole::EntryTaker,
        price: 80.5,
        qty: 2.0,
        reduce_only: false,
        tick_size: 0.001,
        step_size: 0.01,
        status: OrderStatus::Filled,
        cum_filled_qty: 2.0,
        cum_filled_notional: 161.0,
        hedged_qty: 2.0,
        avg_fill_px: 80.5,
        cum_fee_usd: 0.0,
        fee_status: FeeStatus::Missing,
        cancel_requested: false,
        cancel_attempts: 0,
        last_cancel_ms: 0,
        next_cancel_ms: 0,
        cancel_verify_clean_count: 0,
        strategy_owned: true,
        placed_ms: now_ms,
        updated_ms: now_ms,
    };
    ledger.save_state_atomic(&pos, Some(&trk), 0.0).unwrap();

    let router = ExecutionRouter::new_paper(cfg.clone());
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);
    engine.positions.insert(pos.pair_key(), pos.clone());

    // Step 1: First backfill arrives with Missing fee -> stored, realized_pnl unchanged
    let fill_missing = ExecutionFill {
        fill_id: "slot:1:1".into(),
        venue: Venue::Bulk,
        symbol: "CL".into(),
        order_id: "oid_cl_1".into(),
        side: Side::Buy,
        qty: 2.0,
        price: 80.5,
        fee_usd: None,
        fee_status: FeeStatus::Missing,
        executed_ts_ms: now_ms,
        backfilled_ts_ms: now_ms + 1_000,
    };
    let r1 = engine.ingest_execution_fills(Venue::Bulk, vec![fill_missing], now_ms + 1_000).unwrap();
    assert_eq!(r1.inserted, 1);
    assert_eq!(r1.order_fees_backfilled, 0);
    assert!((engine.realized_pnl_usd - 0.0).abs() < 1e-9);

    // Step 2: Later backfill upgrades fee from Missing -> Reported(0.15) -> deducts 0.15 atomically!
    let fill_reported = ExecutionFill {
        fill_id: "slot:1:1".into(),
        venue: Venue::Bulk,
        symbol: "CL".into(),
        order_id: "oid_cl_1".into(),
        side: Side::Buy,
        qty: 2.0,
        price: 80.5,
        fee_usd: Some(0.15),
        fee_status: FeeStatus::Reported,
        executed_ts_ms: now_ms,
        backfilled_ts_ms: now_ms + 2_000,
    };
    let r2 = engine.ingest_execution_fills(Venue::Bulk, vec![fill_reported.clone()], now_ms + 2_000).unwrap();
    assert_eq!(r2.fee_upgraded, 1);
    assert_eq!(r2.order_fees_backfilled, 1);
    assert!((r2.fee_delta_usd - 0.15).abs() < 1e-9);
    assert!((engine.realized_pnl_usd - (-0.15)).abs() < 1e-9);
    assert!((engine.positions.get(&pos.pair_key()).unwrap().realized_fees_usd - 0.15).abs() < 1e-9);

    // Step 3: Replay identical fill -> DuplicateUnchanged, zero double-deduction
    let r3 = engine.ingest_execution_fills(Venue::Bulk, vec![fill_reported], now_ms + 3_000).unwrap();
    assert_eq!(r3.duplicates, 1);
    assert_eq!(r3.order_fees_backfilled, 0);
    assert!((engine.realized_pnl_usd - (-0.15)).abs() < 1e-9);

    // Step 4: Conflicting fee (0.99) -> Conflict alert, NO silent overwrite!
    let fill_conflict = ExecutionFill {
        fill_id: "slot:1:1".into(),
        venue: Venue::Bulk,
        symbol: "CL".into(),
        order_id: "oid_cl_1".into(),
        side: Side::Buy,
        qty: 2.0,
        price: 80.5,
        fee_usd: Some(0.99),
        fee_status: FeeStatus::Reported,
        executed_ts_ms: now_ms,
        backfilled_ts_ms: now_ms + 4_000,
    };
    let r4 = engine.ingest_execution_fills(Venue::Bulk, vec![fill_conflict], now_ms + 4_000).unwrap();
    assert_eq!(r4.conflicts, 1);
    assert!((engine.realized_pnl_usd - (-0.15)).abs() < 1e-9);
    assert!(engine.ledger.risk_event_types().contains(&"FILL_FEE_CONFLICT".to_string()));
}

#[tokio::test]
async fn test_review_f9_partial_fee_coverage_risex_numeric_missing_fee_and_incremental_degrade() {
    use crate::execution::bulk::BulkExecutor;
    use crate::execution::risex::RisexExecutor;
    use serde_json::json;

    // 1. BULK multi-entry response: aggregate summary (qty=6.19, missing fee) + partial component
    //    (qty=1.0, fee=0.02) MUST keep FeeStatus::Missing instead of marking complete!
    let req = OrderRequest {
        client_order_id: "c_f9".into(),
        venue: Venue::Bulk,
        symbol: "CL".into(),
        raw_symbol: "CL-USD".into(),
        market_id: "CL-USD".into(),
        side: Side::Buy,
        order_type: OrderType::Ioc,
        price: 81.2,
        qty: 6.19,
        reduce_only: true,
        tick_size: 0.001,
        step_size: 0.01,
    };
    let partial_cov = json!({
        "status": "ok",
        "response": {
            "data": {
                "statuses": [
                    { "filled": { "oid": "oid1", "totalSz": 6.19, "avgPx": 81.05 } },
                    { "filled": { "oid": "oid1", "totalSz": 1.0, "avgPx": 81.05, "fee": 0.02 } }
                ]
            }
        }
    });
    let ack_partial = BulkExecutor::parse_place_order_response(&req, true, 200, &partial_cov, 1000);
    assert_eq!(ack_partial.fee_status, FeeStatus::Missing);

    // 2. RISEx parse_trade_history_fills handles numeric AND string fees and marks omitted fee Missing
    let rx_missing_fee = json!({"trades": [{"order_id": "42", "size": 1.5, "price": 100.0}]});
    let (q1, n1, f1, st1) = RisexExecutor::parse_trade_history_fills(&rx_missing_fee, "42").unwrap();
    assert!((q1 - 1.5).abs() < 1e-9 && (n1 - 150.0).abs() < 1e-9 && f1 == 0.0);
    assert_eq!(st1, FeeStatus::Missing);

    let rx_num_fee = json!({"trades": [{"order_id": "42", "size": 1.5, "price": 100.0, "fee": 0.045}]});
    let (_, _, f2, st2) = RisexExecutor::parse_trade_history_fills(&rx_num_fee, "42").unwrap();
    assert!((f2 - 0.045).abs() < 1e-9 && st2 == FeeStatus::Reported);

    // 3. Incremental fill with Missing fee degrades a previously Resting (ConfirmedZero) order to Missing
    let mut cfg = test_cfg();
    cfg.risk.max_unhedged_usd = 200.0;
    cfg.risk.target_pair_notional_usd = 186.0;
    cfg.risk.venue_margin_guard_enabled = false;
    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));
    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());
    let dir = tempdir().unwrap();
    let now_ms = 1_701_100_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl_f9.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "f9.db", "f9.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);
    let st0 = base_sol_state(now_ms, -0.00002, 0.00022);
    engine.on_tick(&st0, now_ms).await.unwrap();

    let mk_before = engine.positions.values().next().unwrap().active_maker_order.clone().unwrap();
    assert_eq!(mk_before.fee_status, FeeStatus::ConfirmedZero);

    engine
        .on_order_update(
            OrderUpdateEvent {
                client_order_id: mk_before.client_order_id.clone(),
                exchange_order_id: mk_before.exchange_order_id.clone(),
                venue: Venue::Bulk,
                symbol: "SOL".into(),
                status: OrderStatus::PartiallyFilled,
                cum_filled_qty: 0.3,
                avg_fill_px: 184.97,
                cum_fee_usd: 0.0,
                fee_status: FeeStatus::Missing,
                ts_ms: now_ms + 500,
                reason: None,
            },
            &st0,
        )
        .await
        .unwrap();
    let mk_after = engine.positions.values().next().unwrap().active_maker_order.as_ref().unwrap();
    assert_eq!(mk_after.fee_status, FeeStatus::Missing);
}

#[test]
fn test_review_f12_sqlite_legacy_migration_and_fifo_scoped_reconcile() {
    use crate::execution::reconcile::{reconcile_pair_fills_and_pnl_scoped, ReconcileScope};
    use std::collections::HashSet;

    // 1. Legacy SQLite DB missing `orders.fee_status` and `funding_settlements.recorded_ms`
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("legacy.db");
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "
            CREATE TABLE orders (
                client_order_id TEXT PRIMARY KEY,
                exchange_order_id TEXT NOT NULL,
                venue TEXT NOT NULL,
                symbol TEXT NOT NULL,
                side TEXT NOT NULL,
                order_type TEXT NOT NULL,
                price REAL NOT NULL,
                qty REAL NOT NULL,
                status TEXT NOT NULL,
                filled_qty REAL NOT NULL,
                avg_fill_px REAL NOT NULL,
                fee_usd REAL NOT NULL,
                reason TEXT,
                ts_ms INTEGER NOT NULL
            );
            CREATE TABLE funding_settlements (
                settlement_id TEXT PRIMARY KEY,
                pair_id TEXT NOT NULL,
                venue TEXT NOT NULL,
                symbol TEXT NOT NULL,
                amount_usd REAL NOT NULL,
                ts_ms INTEGER NOT NULL
            );
            INSERT INTO orders VALUES ('c_nz','o1','bulk','CL','buy','Ioc',80.0,1.0,'Filled',1.0,80.0,0.25,NULL,1000);
            INSERT INTO orders VALUES ('c_z','o2','bulk','CL','buy','Ioc',80.0,1.0,'Filled',1.0,80.0,0.0,NULL,1001);
            ",
        )
        .unwrap();
    }
    let store = LedgerStore::open(dir.path(), "legacy.db", "legacy.jsonl").unwrap();
    drop(store);
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        let st_nz: String = conn
            .query_row("SELECT fee_status FROM orders WHERE client_order_id='c_nz'", [], |r| r.get(0))
            .unwrap();
        let st_z: String = conn
            .query_row("SELECT fee_status FROM orders WHERE client_order_id='c_z'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(st_nz, "reported", "legacy non-zero fee must migrate to reported");
        assert_eq!(st_z, "missing", "legacy zero fee must remain missing");
    }

    // 2. FIFO lot accounting: Buy 1@100 -> Sell 1@110 -> Buy 1@200 must report:
    //    realized = +10.0, open = +1 @ 200.0, unrealized (mark=215) = +15.0 (NOT broken VWAP -40.0!)
    let fills = vec![
        ExecutionFill {
            fill_id: "f1".into(), venue: Venue::Bulk, symbol: "CL".into(), order_id: "o1".into(),
            side: Side::Buy, qty: 1.0, price: 100.0, fee_usd: None, fee_status: FeeStatus::Missing,
            executed_ts_ms: 1000, backfilled_ts_ms: 5000,
        },
        // Duplicate fill_id upgrading Missing -> Reported(0.10)
        ExecutionFill {
            fill_id: "f1".into(), venue: Venue::Bulk, symbol: "CL".into(), order_id: "o1".into(),
            side: Side::Buy, qty: 1.0, price: 100.0, fee_usd: Some(0.10), fee_status: FeeStatus::Reported,
            executed_ts_ms: 1000, backfilled_ts_ms: 5100,
        },
        ExecutionFill {
            fill_id: "f2".into(), venue: Venue::Bulk, symbol: "CL".into(), order_id: "o2".into(),
            side: Side::Sell, qty: 1.0, price: 110.0, fee_usd: Some(0.0), fee_status: FeeStatus::ConfirmedZero,
            executed_ts_ms: 2000, backfilled_ts_ms: 5200,
        },
        ExecutionFill {
            fill_id: "f3".into(), venue: Venue::Bulk, symbol: "CL".into(), order_id: "o3".into(),
            side: Side::Buy, qty: 1.0, price: 200.0, fee_usd: Some(0.05), fee_status: FeeStatus::Reported,
            executed_ts_ms: 3000, backfilled_ts_ms: 5300,
        },
        // Out-of-scope order_id fill that must be excluded by ReconcileScope
        ExecutionFill {
            fill_id: "f_other".into(), venue: Venue::Bulk, symbol: "CL".into(), order_id: "o_unrelated".into(),
            side: Side::Sell, qty: 5.0, price: 50.0, fee_usd: Some(1.0), fee_status: FeeStatus::Reported,
            executed_ts_ms: 2500, backfilled_ts_ms: 5400,
        },
    ];
    let funding = vec![
        FundingSettlement {
            settlement_id: "fs1".into(), pair_id: "pair-A".into(), venue: Venue::Bulk,
            symbol: "CL".into(), amount_usd: 0.50, ts_ms: 2500, recorded_ms: Some(6000),
        },
        FundingSettlement {
            settlement_id: "fs_other_pair".into(), pair_id: "pair-B".into(), venue: Venue::Bulk,
            symbol: "CL".into(), amount_usd: 99.0, ts_ms: 2500, recorded_ms: Some(6000),
        },
    ];
    let scope = ReconcileScope {
        pair_id: Some("pair-A".into()),
        order_ids: Some(HashSet::from(["o1".into(), "o2".into(), "o3".into()])),
        venue_order_ids: None,
        start_ts_ms: Some(1000),
        end_ts_ms: Some(3000),
        long_mark_px: Some(215.0),
        short_mark_px: Some(215.0),
    };
    let rep = reconcile_pair_fills_and_pnl_scoped("CL", Venue::Bulk, Venue::Lighter, &fills, &funding, &scope);
    assert_eq!(rep.unique_fills, 3);
    assert_eq!(rep.fee_upgrades_applied, 1);
    assert_eq!(rep.fill_conflicts, 0);
    assert!((rep.long_leg.realized_trading_pnl_usd - 10.0).abs() < 1e-9);
    assert!((rep.long_leg.net_open_qty - 1.0).abs() < 1e-9);
    assert!((rep.long_leg.open_cost_basis_px - 200.0).abs() < 1e-9);
    assert!((rep.long_leg.unrealized_pnl_usd.unwrap() - 15.0).abs() < 1e-9);
    assert!((rep.funding_pnl_usd - 0.50).abs() < 1e-9);
    assert!((rep.total_reported_fee_usd - 0.15).abs() < 1e-9);
    assert!((rep.net_pnl_usd.unwrap() - (10.0 - 0.15 + 0.50)).abs() < 1e-9);
}

// =========================================================================
// Round 2 independent reviewer assertions (audit2.rs, verbatim, unweakened)
// =========================================================================

#[tokio::test]
async fn audit2_crash() {
    use crate::types::{OrderRole, TrackedOrder};
    let dir = tempdir().unwrap();
    let cfg = test_cfg();
    let now_ms = 1_701_000_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl_f8.json"), now_ms / 1000).unwrap();
    let mut ledger = LedgerStore::open(dir.path(), "f8.db", "f8.jsonl").unwrap();

    // Seed an order recorded with Missing fee (0.0) linked to a live position
    let req = OrderRequest {
        client_order_id: "cid_cl_1".into(),
        venue: Venue::Bulk,
        symbol: "CL".into(),
        raw_symbol: "CL-USD".into(),
        market_id: "CL-USD".into(),
        side: Side::Buy,
        order_type: OrderType::Ioc,
        price: 80.5,
        qty: 2.0,
        reduce_only: false,
        tick_size: 0.001,
        step_size: 0.01,
    };
    let ack = OrderAck {
        client_order_id: "cid_cl_1".into(),
        exchange_order_id: "oid_cl_1".into(),
        venue: Venue::Bulk,
        symbol: "CL".into(),
        side: Side::Buy,
        status: OrderStatus::Filled,
        filled_qty: 2.0,
        avg_fill_px: 80.5,
        fee_usd: 0.0,
        fee_status: FeeStatus::Missing,
        reason: None,
        ts_ms: now_ms,
    };
    ledger.record_order(&req, &ack).unwrap();
    let pos = crate::types::PairPosition {
        pair_id: "arb5-cl-1".into(),
        symbol: "CL".into(),
        category: crate::types::AssetCategory::Rwa,
        long_venue: Venue::Bulk,
        short_venue: Venue::Lighter,
        long_raw_symbol: "CL-USD".into(),
        short_raw_symbol: "WTI".into(),
        long_market_id: "CL-USD".into(),
        short_market_id: "42".into(),
        long_tick_size: 0.001,
        long_step_size: 0.01,
        short_tick_size: 0.001,
        short_step_size: 0.01,
        state: PairState::PairedActive,
        target_notional_usd: 161.0,
        long_qty: 2.0,
        short_qty: 2.0,
        long_entry_px: 80.5,
        short_entry_px: 80.6,
        entry_basis_bps: 12.4,
        opened_ms: now_ms,
        updated_ms: now_ms,
        accrued_funding_usd: 0.0,
        realized_fees_usd: 0.0,
        active_maker_order: None,
        pending_orders: Vec::new(),
        unhedged_since_ms: None,
        low_carry_ticks: 0,
    };
    let trk = TrackedOrder {
        client_order_id: "cid_cl_1".into(),
        exchange_order_id: "oid_cl_1".into(),
        pair_id: pos.pair_id.clone(),
        venue: Venue::Bulk,
        symbol: "CL".into(),
        raw_symbol: "CL-USD".into(),
        market_id: "CL-USD".into(),
        side: Side::Buy,
        order_type: OrderType::Ioc,
        role: OrderRole::EntryTaker,
        price: 80.5,
        qty: 2.0,
        reduce_only: false,
        tick_size: 0.001,
        step_size: 0.01,
        status: OrderStatus::Filled,
        cum_filled_qty: 2.0,
        cum_filled_notional: 161.0,
        hedged_qty: 2.0,
        avg_fill_px: 80.5,
        cum_fee_usd: 0.0,
        fee_status: FeeStatus::Missing,
        cancel_requested: false,
        cancel_attempts: 0,
        last_cancel_ms: 0,
        next_cancel_ms: 0,
        cancel_verify_clean_count: 0,
        strategy_owned: true,
        placed_ms: now_ms,
        updated_ms: now_ms,
    };
    ledger.save_state_atomic(&pos, Some(&trk), 0.0).unwrap();

    let router = ExecutionRouter::new_paper(cfg.clone());
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);
    engine.positions.insert(pos.pair_key(), pos.clone());

    // Step 1: First backfill arrives with Missing fee -> stored, realized_pnl unchanged
    let fill_missing = ExecutionFill {
        fill_id: "slot:1:1".into(),
        venue: Venue::Bulk,
        symbol: "CL".into(),
        order_id: "oid_cl_1".into(),
        side: Side::Buy,
        qty: 2.0,
        price: 80.5,
        fee_usd: None,
        fee_status: FeeStatus::Missing,
        executed_ts_ms: now_ms,
        backfilled_ts_ms: now_ms + 1_000,
    };
    let r1 = engine.ingest_execution_fills(Venue::Bulk, vec![fill_missing], now_ms + 1_000).unwrap();
    assert_eq!(r1.inserted, 1);
    assert_eq!(r1.order_fees_backfilled, 0);
    assert!((engine.realized_pnl_usd - 0.0).abs() < 1e-9);

    // Step 2: Later backfill upgrades fee from Missing -> Reported(0.15) -> deducts 0.15 atomically!
    let fill_reported = ExecutionFill {
        fill_id: "slot:1:1".into(),
        venue: Venue::Bulk,
        symbol: "CL".into(),
        order_id: "oid_cl_1".into(),
        side: Side::Buy,
        qty: 2.0,
        price: 80.5,
        fee_usd: Some(0.15),
        fee_status: FeeStatus::Reported,
        executed_ts_ms: now_ms,
        backfilled_ts_ms: now_ms + 2_000,
    };

    engine.ledger.upsert_execution_fill_atomic(&fill_reported).unwrap();
    drop(engine);
    let cfg = test_cfg();
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl_f8.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "f8.db", "f8.jsonl").unwrap();
    let mut engine = Arb5Engine::new(cfg.clone(), risk, ExecutionRouter::new_paper(cfg), ledger);
    engine.recover_from_storage(now_ms + 3000).await.unwrap();
    engine.ingest_execution_fills(Venue::Bulk, vec![fill_reported], now_ms + 3100).unwrap();
    assert_eq!(engine.realized_pnl_usd, -0.15);
}

#[tokio::test]
async fn audit2_split() {
    use crate::types::{OrderRole, TrackedOrder};
    let dir = tempdir().unwrap();
    let cfg = test_cfg();
    let now_ms = 1_701_000_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl_f8.json"), now_ms / 1000).unwrap();
    let mut ledger = LedgerStore::open(dir.path(), "f8.db", "f8.jsonl").unwrap();

    // Seed an order recorded with Missing fee (0.0) linked to a live position
    let req = OrderRequest {
        client_order_id: "cid_cl_1".into(),
        venue: Venue::Bulk,
        symbol: "CL".into(),
        raw_symbol: "CL-USD".into(),
        market_id: "CL-USD".into(),
        side: Side::Buy,
        order_type: OrderType::Ioc,
        price: 80.5,
        qty: 2.0,
        reduce_only: false,
        tick_size: 0.001,
        step_size: 0.01,
    };
    let ack = OrderAck {
        client_order_id: "cid_cl_1".into(),
        exchange_order_id: "oid_cl_1".into(),
        venue: Venue::Bulk,
        symbol: "CL".into(),
        side: Side::Buy,
        status: OrderStatus::Resting,
        filled_qty: 0.0,
        avg_fill_px: 80.5,
        fee_usd: 0.0,
        fee_status: FeeStatus::Missing,
        reason: None,
        ts_ms: now_ms,
    };
    ledger.record_order(&req, &ack).unwrap();
    let pos = crate::types::PairPosition {
        pair_id: "arb5-cl-1".into(),
        symbol: "CL".into(),
        category: crate::types::AssetCategory::Rwa,
        long_venue: Venue::Bulk,
        short_venue: Venue::Lighter,
        long_raw_symbol: "CL-USD".into(),
        short_raw_symbol: "WTI".into(),
        long_market_id: "CL-USD".into(),
        short_market_id: "42".into(),
        long_tick_size: 0.001,
        long_step_size: 0.01,
        short_tick_size: 0.001,
        short_step_size: 0.01,
        state: PairState::PairedActive,
        target_notional_usd: 161.0,
        long_qty: 2.0,
        short_qty: 2.0,
        long_entry_px: 80.5,
        short_entry_px: 80.6,
        entry_basis_bps: 12.4,
        opened_ms: now_ms,
        updated_ms: now_ms,
        accrued_funding_usd: 0.0,
        realized_fees_usd: 0.0,
        active_maker_order: None,
        pending_orders: Vec::new(),
        unhedged_since_ms: None,
        low_carry_ticks: 0,
    };
    let trk = TrackedOrder {
        client_order_id: "cid_cl_1".into(),
        exchange_order_id: "oid_cl_1".into(),
        pair_id: pos.pair_id.clone(),
        venue: Venue::Bulk,
        symbol: "CL".into(),
        raw_symbol: "CL-USD".into(),
        market_id: "CL-USD".into(),
        side: Side::Buy,
        order_type: OrderType::Ioc,
        role: OrderRole::EntryTaker,
        price: 80.5,
        qty: 2.0,
        reduce_only: false,
        tick_size: 0.001,
        step_size: 0.01,
        status: OrderStatus::Resting,
        cum_filled_qty: 0.0,
        cum_filled_notional: 161.0,
        hedged_qty: 2.0,
        avg_fill_px: 80.5,
        cum_fee_usd: 0.0,
        fee_status: FeeStatus::Missing,
        cancel_requested: false,
        cancel_attempts: 0,
        last_cancel_ms: 0,
        next_cancel_ms: 0,
        cancel_verify_clean_count: 0,
        strategy_owned: true,
        placed_ms: now_ms,
        updated_ms: now_ms,
    };
    ledger.save_state_atomic(&pos, Some(&trk), 0.0).unwrap();

    let router = ExecutionRouter::new_paper(cfg.clone());
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);
    engine.positions.insert(pos.pair_key(), pos.clone());
    let fill_reported = ExecutionFill {
        fill_id: "slot:1:1".into(),
        venue: Venue::Bulk,
        symbol: "CL".into(),
        order_id: "oid_cl_1".into(),
        side: Side::Buy,
        qty: 1.0,
        price: 80.5,
        fee_usd: Some(0.15),
        fee_status: FeeStatus::Reported,
        executed_ts_ms: now_ms,
        backfilled_ts_ms: now_ms + 2_000,
    };

    let mut second = fill_reported.clone();
    second.fill_id = "next".into();
    engine.ingest_execution_fills(Venue::Bulk, vec![fill_reported], now_ms + 3100).unwrap();
    engine.ingest_execution_fills(Venue::Bulk, vec![second], now_ms + 3200).unwrap();
    assert_eq!(engine.realized_pnl_usd, -0.30);
}

#[tokio::test]
async fn audit2_restart() {
    let mut cfg = test_cfg();
    cfg.risk.max_unhedged_usd = 200.0;
    cfg.risk.target_pair_notional_usd = 186.0;
    cfg.risk.venue_margin_guard_enabled = false;
    cfg.strategy.maker_quote_timeout_ms = 5_000;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    *bulk_mock.cancel_confirmed.lock().unwrap() = false;
    *bulk_mock.cancel_reason_override.lock().unwrap() =
        Some("bulk_cancel_failed http=200 body={\"cancelOneRejected\":\"order not found\"}".into());
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::Unknown, 0.0, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_600_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl_i1.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "item1.db", "item1.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map.clone());
    let mut engine = Arb5Engine::new(cfg.clone(), risk, router, ledger);

    let st = base_sol_state(now_ms, -0.00002, 0.00022);
    engine.on_tick(&st, now_ms).await.unwrap();
    assert_eq!(engine.positions.values().next().unwrap().state, PairState::MakerResting);

    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::PartiallyFilled, 0.3, 184.97));
    engine
        .on_venue_disconnect(Some(Venue::Bulk), "down", now_ms + 100)
        .await;

    drop(engine);
    let mut snap = VenueSnapshot::default();
    snap.positions.insert("SOL".into(), 0.3);
    *bulk_mock.snapshot_override.lock().unwrap() = Some(snap);
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl_i1.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "item1.db", "item1.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);
    engine.recover_from_storage(now_ms + 200).await.unwrap();
    engine
        .on_tick(&base_sol_state(now_ms + 300, 0.0, 0.0), now_ms + 300)
        .await
        .unwrap();
    assert_eq!(engine.positions.values().next().unwrap().long_qty, 0.3);
    assert_eq!(risex_mock.placed_orders.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn audit2_stale_terminal() {
    let mut cfg = test_cfg();
    cfg.risk.max_unhedged_usd = 200.0;
    cfg.risk.target_pair_notional_usd = 186.0;
    cfg.risk.venue_margin_guard_enabled = false;
    cfg.strategy.maker_quote_timeout_ms = 5_000;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    *bulk_mock.cancel_confirmed.lock().unwrap() = false;
    *bulk_mock.cancel_reason_override.lock().unwrap() =
        Some("bulk_cancel_failed http=200 body={\"cancelOneRejected\":\"order not found\"}".into());
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::Unknown, 0.0, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_600_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl_i1.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "item1.db", "item1.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    let st = base_sol_state(now_ms, -0.00002, 0.00022);
    engine.on_tick(&st, now_ms).await.unwrap();
    assert_eq!(engine.positions.values().next().unwrap().state, PairState::MakerResting);

    for (dt, st, q) in [
        (100, OrderStatus::PartiallyFilled, 0.3),
        (200, OrderStatus::PartiallyFilled, 0.3),
        (300, OrderStatus::Cancelled, 0.1),
    ] {
        *bulk_mock.query_override.lock().unwrap() = Some((st, q, 184.97));
        engine
            .on_tick(&base_sol_state(now_ms + dt, 0.0, 0.0), now_ms + dt)
            .await
            .unwrap();
    }
    assert_eq!(risex_mock.placed_orders.lock().unwrap().len(), 1);
    assert!(
        engine.positions.values().next().unwrap().active_maker_order.is_some()
            || !engine.risk.new_opens_allowed()
    );
}

#[tokio::test]
async fn audit2_valuation() {
    let mut cfg = test_cfg();
    cfg.risk.max_unhedged_usd = 200.0;
    cfg.risk.target_pair_notional_usd = 186.0;
    cfg.risk.venue_margin_guard_enabled = false;
    cfg.strategy.maker_quote_timeout_ms = 5_000;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    *bulk_mock.cancel_confirmed.lock().unwrap() = false;
    *bulk_mock.cancel_reason_override.lock().unwrap() =
        Some("bulk_cancel_failed http=200 body={\"cancelOneRejected\":\"order not found\"}".into());
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::Unknown, 0.0, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_600_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl_i1.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "item1.db", "item1.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    let st = base_sol_state(now_ms, -0.00002, 0.00022);
    engine.on_tick(&st, now_ms).await.unwrap();
    assert_eq!(engine.positions.values().next().unwrap().state, PairState::MakerResting);

    let mut other = engine.positions.values().next().unwrap().clone();
    other.symbol = "XYZ".into();
    other.pair_id = "other".into();
    other.long_qty = 1.0;
    other.short_qty = 1.0;
    other.active_maker_order = None;
    other.state = PairState::PairedActive;
    engine.positions.insert(other.pair_key(), other);
    engine
        .on_tick(&base_sol_state(now_ms + 100, 0.0, 0.0), now_ms + 100)
        .await
        .unwrap();
    assert!(!engine.risk.new_opens_allowed());
    assert_eq!(bulk_mock.cancelled_oids.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn audit2_doublefee() {
    let mut cfg = test_cfg();
    cfg.risk.max_unhedged_usd = 200.0;
    cfg.risk.target_pair_notional_usd = 186.0;
    cfg.risk.venue_margin_guard_enabled = false;
    cfg.strategy.maker_quote_timeout_ms = 5_000;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    *bulk_mock.cancel_confirmed.lock().unwrap() = false;
    *bulk_mock.cancel_reason_override.lock().unwrap() =
        Some("bulk_cancel_failed http=200 body={\"cancelOneRejected\":\"order not found\"}".into());
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::Unknown, 0.0, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_600_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl_i1.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "item1.db", "item1.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    let st = base_sol_state(now_ms, -0.00002, 0.00022);
    engine.on_tick(&st, now_ms).await.unwrap();
    assert_eq!(engine.positions.values().next().unwrap().state, PairState::MakerResting);

    let mk = engine.positions.values().next().unwrap().active_maker_order.clone().unwrap();
    let req = OrderRequest {
        client_order_id: mk.client_order_id.clone(),
        venue: Venue::Bulk,
        symbol: "SOL".into(),
        raw_symbol: mk.raw_symbol.clone(),
        market_id: mk.market_id.clone(),
        side: mk.side,
        order_type: mk.order_type,
        price: mk.price,
        qty: mk.qty,
        reduce_only: false,
        tick_size: mk.tick_size,
        step_size: mk.step_size,
    };
    let ack = OrderAck {
        client_order_id: mk.client_order_id.clone(),
        exchange_order_id: mk.exchange_order_id.clone(),
        venue: Venue::Bulk,
        symbol: "SOL".into(),
        side: mk.side,
        status: OrderStatus::Resting,
        filled_qty: 0.0,
        avg_fill_px: 0.0,
        fee_usd: 0.0,
        fee_status: FeeStatus::Missing,
        reason: None,
        ts_ms: now_ms,
    };
    engine.ledger.record_order(&req, &ack).unwrap();
    *bulk_mock.query_fee_override.lock().unwrap() = 0.15;
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::PartiallyFilled, 0.3, 184.97));
    engine
        .on_tick(&base_sol_state(now_ms + 100, 0.0, 0.0), now_ms + 100)
        .await
        .unwrap();
    let before = engine.realized_pnl_usd;
    let fill = ExecutionFill {
        fill_id: "f1".into(),
        venue: Venue::Bulk,
        symbol: "SOL".into(),
        order_id: mk.exchange_order_id,
        side: mk.side,
        qty: 0.3,
        price: 184.97,
        fee_usd: Some(0.15),
        fee_status: FeeStatus::Reported,
        executed_ts_ms: now_ms + 100,
        backfilled_ts_ms: now_ms + 200,
    };
    engine
        .ingest_execution_fills(Venue::Bulk, vec![fill], now_ms + 200)
        .unwrap();
    assert_eq!(engine.realized_pnl_usd, before);
}

#[tokio::test]
async fn audit2_pending() {
    use crate::execution::{arcus::ArcusExecutor, ondo::OndoExecutor};
    let body = serde_json::json!({"success": true, "status": "pending_cancel"});
    assert_eq!(
        (
            ArcusExecutor::parse_cancel_response(true, 200, &body).confirmed_cancelled,
            OndoExecutor::parse_cancel_response(true, 200, &body).confirmed_cancelled
        ),
        (false, false)
    );
}

#[tokio::test]
async fn audit2_stop() {
    let mut cfg = test_cfg();
    cfg.risk.max_unhedged_usd = 200.0;
    cfg.risk.target_pair_notional_usd = 186.0;
    cfg.risk.venue_margin_guard_enabled = false;
    cfg.strategy.maker_quote_timeout_ms = 5_000;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    *bulk_mock.cancel_confirmed.lock().unwrap() = false;
    *bulk_mock.cancel_reason_override.lock().unwrap() =
        Some("bulk_cancel_failed http=200 body={\"cancelOneRejected\":\"order not found\"}".into());
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::Unknown, 0.0, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_600_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl_i1.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "item1.db", "item1.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    let st = base_sol_state(now_ms, -0.00002, 0.00022);
    engine.on_tick(&st, now_ms).await.unwrap();
    assert_eq!(engine.positions.values().next().unwrap().state, PairState::MakerResting);

    let mut other = engine.positions.values().next().unwrap().clone();
    other.symbol = "XYZ".into();
    other.pair_id = "other".into();
    other.long_qty = 1.0;
    other.short_qty = 1.0;
    other.active_maker_order = None;
    other.state = PairState::PairedActive;
    engine.positions.insert(other.pair_key(), other);
    engine.realized_pnl_usd = -10000.0;
    engine
        .on_tick(&base_sol_state(now_ms + 1100, 0.0, 0.0), now_ms + 1100)
        .await
        .unwrap();
    assert!(engine.risk.stop_loss.is_tripped());
}

#[tokio::test]
async fn control_stop() {
    let mut cfg = test_cfg();
    cfg.risk.max_unhedged_usd = 200.0;
    cfg.risk.target_pair_notional_usd = 186.0;
    cfg.risk.venue_margin_guard_enabled = false;
    cfg.strategy.maker_quote_timeout_ms = 5_000;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    *bulk_mock.cancel_confirmed.lock().unwrap() = false;
    *bulk_mock.cancel_reason_override.lock().unwrap() =
        Some("bulk_cancel_failed http=200 body={\"cancelOneRejected\":\"order not found\"}".into());
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::Unknown, 0.0, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_600_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl_i1.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "item1.db", "item1.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    let st = base_sol_state(now_ms, -0.00002, 0.00022);
    engine.on_tick(&st, now_ms).await.unwrap();
    assert_eq!(engine.positions.values().next().unwrap().state, PairState::MakerResting);

    let mut other = engine.positions.values().next().unwrap().clone();
    other.symbol = "XYZ".into();
    other.pair_id = "other".into();
    other.long_qty = 1.0;
    other.short_qty = 1.0;
    other.active_maker_order = None;
    other.state = PairState::PairedActive;

    engine.realized_pnl_usd = -10000.0;
    engine
        .on_tick(&base_sol_state(now_ms + 1100, 0.0, 0.0), now_ms + 1100)
        .await
        .unwrap();
    assert!(engine.risk.stop_loss.is_tripped());
}

#[tokio::test]
async fn audit2_unknown() {
    let mut cfg = test_cfg();
    cfg.risk.max_unhedged_usd = 200.0;
    cfg.risk.target_pair_notional_usd = 186.0;
    cfg.risk.venue_margin_guard_enabled = false;
    cfg.strategy.maker_quote_timeout_ms = 5_000;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Unknown, 0.0));
    *bulk_mock.cancel_confirmed.lock().unwrap() = false;
    *bulk_mock.cancel_reason_override.lock().unwrap() =
        Some("bulk_cancel_failed http=200 body={\"cancelOneRejected\":\"order not found\"}".into());
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::Unknown, 0.0, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_600_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl_i1.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "item1.db", "item1.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    let st = base_sol_state(now_ms, -0.00002, 0.00022);
    engine.on_tick(&st, now_ms).await.unwrap();

    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::Resting, 0.0, 0.0));
    engine
        .on_tick(&base_sol_state(now_ms + 50, 0.0, 0.0), now_ms + 50)
        .await
        .unwrap();
    engine
        .on_venue_disconnect(Some(Venue::Risex), "down", now_ms + 100)
        .await;
    assert_eq!(bulk_mock.cancelled_oids.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn audit2_unknownfill() {
    let mut cfg = test_cfg();
    cfg.risk.max_unhedged_usd = 200.0;
    cfg.risk.target_pair_notional_usd = 186.0;
    cfg.risk.venue_margin_guard_enabled = false;
    cfg.strategy.maker_quote_timeout_ms = 5_000;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Unknown, 0.0));
    *bulk_mock.cancel_confirmed.lock().unwrap() = false;
    *bulk_mock.cancel_reason_override.lock().unwrap() =
        Some("bulk_cancel_failed http=200 body={\"cancelOneRejected\":\"order not found\"}".into());
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::Unknown, 0.0, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_600_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl_i1.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "item1.db", "item1.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    let st = base_sol_state(now_ms, -0.00002, 0.00022);
    engine.on_tick(&st, now_ms).await.unwrap();

    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::PartiallyFilled, 0.3, 184.97));
    engine
        .on_tick(&base_sol_state(now_ms + 50, 0.0, 0.0), now_ms + 50)
        .await
        .unwrap();
    assert_eq!(engine.positions.values().next().unwrap().long_qty, 0.3);
    assert_eq!(risex_mock.placed_orders.lock().unwrap().len(), 1);
}

// =========================================================================
// Round 2 Additional Ordering, Restart-Recovery & Fault-Injection Tests
// =========================================================================

#[tokio::test]
async fn test_round2_p0_1_untrusted_valuation_determinable_stop_loss_single_leg_no_false_trip_and_restart_latch() {
    use crate::types::{AssetCategory, OrderRole, PairPosition, TrackedOrder};
    let mut cfg = test_cfg();
    cfg.risk.venue_margin_guard_enabled = false;
    cfg.risk.max_unhedged_usd = 200.0;
    cfg.risk.target_pair_notional_usd = 186.0;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));
    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let sl_path = dir.path().join("sl_r2_p01.json");
    let now_ms = 1_700_700_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), sl_path.clone(), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "r2_p01.db", "r2_p01.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map.clone());
    let mut engine = Arb5Engine::new(cfg.clone(), risk, router, ledger);

    // 1. Hedged pair ETH with long leg valued (price crashed -$500 on long, but short leg price is MISSING):
    //    MUST NOT fabricate $0 for the missing short leg and MUST NOT falsely trip stop-loss!
    let eth_pair = PairPosition {
        pair_id: "pair-eth-single-missing".into(),
        symbol: "ETH".into(),
        category: AssetCategory::Crypto,
        long_venue: Venue::Bulk,
        short_venue: Venue::Risex,
        long_raw_symbol: "ETH-USD".into(),
        short_raw_symbol: "ETH-USD".into(),
        long_market_id: "ETH-USD".into(),
        short_market_id: "2".into(),
        long_tick_size: 0.01,
        long_step_size: 0.01,
        short_tick_size: 0.01,
        short_step_size: 0.01,
        state: PairState::PairedActive,
        target_notional_usd: 3000.0,
        long_qty: 1.0,
        short_qty: 1.0,
        long_entry_px: 3000.0,
        short_entry_px: 3000.0,
        entry_basis_bps: 0.0,
        opened_ms: now_ms,
        updated_ms: now_ms,
        accrued_funding_usd: 0.0,
        realized_fees_usd: 0.0,
        active_maker_order: None,
        pending_orders: Vec::new(),
        unhedged_since_ms: None,
        low_carry_ticks: 0,
    };
    engine.positions.insert(eth_pair.pair_key(), eth_pair);

    let mut st1 = base_sol_state(now_ms + 1_000, 0.0, 0.0);
    st1.books.insert(
        (Venue::Bulk, "ETH".into()),
        crate::types::BookSnapshot {
            venue: Venue::Bulk,
            symbol: "ETH".into(),
            raw_symbol: "ETH-USD".into(),
            market_id: "ETH-USD".into(),
            bids: vec![[2499.5, 10.0]],
            asks: vec![[2500.5, 10.0]],
            mid: 2500.0,
            spread_bps: 4.0,
            recv_ms: now_ms + 1_000,
            seq: 1,
        },
    );
    // Note: RiseX ETH book intentionally missing!
    engine.on_tick(&st1, now_ms + 1_000).await.unwrap();
    assert!(
        !engine.risk.stop_loss.is_tripped(),
        "single missing leg on a hedged pair must NEVER fabricate $0 and trigger false stop-loss!"
    );
    assert!(!engine.risk.new_opens_allowed(), "missing valuation must still pause new opens");

    // 2. Keep a reduce-only CloseMaker on SOL AND add a fully-valued unhedged SOL pair losing -$200:
    //    Determinable loss on the fully-valued pair MUST trip hard stop-loss even while ETH still lacks valuation,
    //    AND CloseMaker reduce-only unwind path must NOT be blocked by untrusted valuation!
    let close_mk = TrackedOrder {
        client_order_id: "cid-cmk-1".into(),
        exchange_order_id: "oid-cmk-1".into(),
        pair_id: "pair-sol-loss".into(),
        venue: Venue::Bulk,
        symbol: "SOL".into(),
        raw_symbol: "SOL-USD".into(),
        market_id: "SOL-USD".into(),
        side: Side::Sell,
        order_type: OrderType::Alo,
        role: OrderRole::CloseMaker,
        price: 185.0,
        qty: 1.0,
        reduce_only: true,
        tick_size: 0.01,
        step_size: 0.1,
        status: OrderStatus::Resting,
        cum_filled_qty: 0.0,
        cum_filled_notional: 0.0,
        hedged_qty: 0.0,
        avg_fill_px: 0.0,
        cum_fee_usd: 0.0,
        fee_status: FeeStatus::Missing,
        cancel_requested: false,
        cancel_attempts: 0,
        last_cancel_ms: 0,
        next_cancel_ms: 0,
        cancel_verify_clean_count: 0,
        strategy_owned: true,
        placed_ms: now_ms + 1_000,
        updated_ms: now_ms + 1_000,
    };
    let sol_loss_pair = PairPosition {
        pair_id: "pair-sol-loss".into(),
        symbol: "SOL".into(),
        category: AssetCategory::Crypto,
        long_venue: Venue::Bulk,
        short_venue: Venue::Risex,
        long_raw_symbol: "SOL-USD".into(),
        short_raw_symbol: "SOL-USD".into(),
        long_market_id: "SOL-USD".into(),
        short_market_id: "3".into(),
        long_tick_size: 0.01,
        long_step_size: 0.1,
        short_tick_size: 0.01,
        short_step_size: 0.1,
        state: PairState::Closing,
        target_notional_usd: 385.0,
        long_qty: 1.0,
        short_qty: 0.0,
        long_entry_px: 385.0, // Current SOL mid = 185.0 -> -$200 unrealized loss (> $150 1h limit!)
        short_entry_px: 185.0,
        entry_basis_bps: 0.0,
        opened_ms: now_ms,
        updated_ms: now_ms,
        accrued_funding_usd: 0.0,
        realized_fees_usd: 0.0,
        active_maker_order: Some(close_mk),
        pending_orders: Vec::new(),
        unhedged_since_ms: Some(now_ms),
        low_carry_ticks: 0,
    };
    engine.positions.insert(sol_loss_pair.pair_key(), sol_loss_pair);
    engine.on_tick(&st1, now_ms + 2_000).await.unwrap();
    assert!(
        engine.risk.stop_loss.is_tripped(),
        "determinable -$200 loss on fully-valued SOL pair MUST trip hard stop-loss even while ETH lacks valuation!"
    );

    // 3. Restart process with clean valuations -> latched stop-loss MUST persist across restart
    //    (RiskManager::new itself refuses startup with STOP_LOSS LATCHED error)!
    drop(engine);
    let risk2_err = RiskManager::new(cfg.risk.clone(), sl_path, (now_ms + 5_000) / 1000)
        .err()
        .expect("latched stop-loss must refuse uninspected restart");
    assert!(
        risk2_err.to_string().contains("STOP_LOSS LATCHED"),
        "expected STOP_LOSS LATCHED error on restart, got: {risk2_err}"
    );
}

#[tokio::test]
async fn test_round2_p0_2_restart_with_existing_submitted_or_unknown_hedge_never_double_hedges() {
    use crate::types::{AssetCategory, OrderRole, PairPosition, TrackedOrder};
    let mut cfg = test_cfg();
    cfg.risk.max_unhedged_usd = 200.0;
    cfg.risk.target_pair_notional_usd = 186.0;
    cfg.risk.venue_margin_guard_enabled = false;

    let dir = tempdir().unwrap();
    let now_ms = 1_700_710_000_000i64;
    let mut ledger = LedgerStore::open(dir.path(), "r2_p02.db", "r2_p02.jsonl").unwrap();

    // Persist an unhedged pair (long=0.3, short=0.0) that ALREADY has an in-flight Unknown HedgeTaker
    // on RiseX AND even a stale deferred_hedges entry in engine_meta -> restart MUST NOT double-hedge!
    let hedge_ord = TrackedOrder {
        client_order_id: "arb5-p02-htk-1".into(),
        exchange_order_id: "rx-oid-77".into(),
        pair_id: "arb5-p02".into(),
        venue: Venue::Risex,
        symbol: "SOL".into(),
        raw_symbol: "SOL-USD".into(),
        market_id: "3".into(),
        side: Side::Sell,
        order_type: OrderType::Ioc,
        role: OrderRole::HedgeTaker,
        price: 184.5,
        qty: 0.3,
        reduce_only: false,
        tick_size: 0.01,
        step_size: 0.1,
        status: OrderStatus::Unknown,
        cum_filled_qty: 0.0,
        cum_filled_notional: 0.0,
        hedged_qty: 0.0,
        avg_fill_px: 0.0,
        cum_fee_usd: 0.0,
        fee_status: FeeStatus::Missing,
        cancel_requested: false,
        cancel_attempts: 0,
        last_cancel_ms: 0,
        next_cancel_ms: 0,
        cancel_verify_clean_count: 0,
        strategy_owned: true,
        placed_ms: now_ms,
        updated_ms: now_ms,
    };
    let pos = PairPosition {
        pair_id: "arb5-p02".into(),
        symbol: "SOL".into(),
        category: AssetCategory::Crypto,
        long_venue: Venue::Bulk,
        short_venue: Venue::Risex,
        long_raw_symbol: "SOL-USD".into(),
        short_raw_symbol: "SOL-USD".into(),
        long_market_id: "SOL-USD".into(),
        short_market_id: "3".into(),
        long_tick_size: 0.01,
        long_step_size: 0.1,
        short_tick_size: 0.01,
        short_step_size: 0.1,
        state: PairState::ReconcileRequired,
        target_notional_usd: 185.0,
        long_qty: 0.3,
        short_qty: 0.0,
        long_entry_px: 184.97,
        short_entry_px: 185.02,
        entry_basis_bps: 2.7,
        opened_ms: now_ms,
        updated_ms: now_ms,
        accrued_funding_usd: 0.0,
        realized_fees_usd: 0.0,
        active_maker_order: None,
        pending_orders: vec![hedge_ord.clone()],
        unhedged_since_ms: Some(now_ms),
        low_carry_ticks: 0,
    };
    let mut dh = HashMap::new();
    dh.insert(pos.pair_id.clone(), "stale_book_hedge_blocked".into());
    ledger
        .save_state_and_deferred_atomic(&pos, Some(&hedge_ord), 0.0, &dh)
        .unwrap();
    drop(ledger);

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    let mut bulk_snap = VenueSnapshot::default();
    bulk_snap.positions.insert("SOL".into(), 0.3);
    *bulk_mock.snapshot_override.lock().unwrap() = Some(bulk_snap);

    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));
    *risex_mock.query_override.lock().unwrap() = Some((OrderStatus::Unknown, 0.0, 0.0));

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock);
    map.insert(Venue::Risex, risex_mock.clone());

    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl_p02.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "r2_p02.db", "r2_p02.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    engine.recover_from_storage(now_ms + 200).await.unwrap();
    engine
        .on_tick(&base_sol_state(now_ms + 300, 0.0, 0.0), now_ms + 300)
        .await
        .unwrap();

    // MUST NOT submit a duplicate hedge while `arb5-p02-htk-1` is still Unknown!
    assert_eq!(
        risex_mock.placed_orders.lock().unwrap().len(),
        0,
        "restart with an existing Unknown/Submitted hedge order MUST NOT double-hedge!"
    );

    // Once the existing hedge order resolves as Filled(0.3), pair transitions cleanly to PairedActive!
    *risex_mock.query_override.lock().unwrap() = Some((OrderStatus::Filled, 0.3, 185.01));
    engine
        .on_tick(&base_sol_state(now_ms + 400, 0.0, 0.0), now_ms + 400)
        .await
        .unwrap();
    assert_eq!(risex_mock.placed_orders.lock().unwrap().len(), 0);
    let p = engine.positions.values().next().unwrap();
    assert_eq!(p.state, PairState::PairedActive);
    assert!((p.long_qty - 0.3).abs() < 1e-6);
    assert!((p.short_qty - 0.3).abs() < 1e-6);
}

#[tokio::test]
async fn test_round2_p0_3_unknown_maker_receiptless_cid_and_restart_cancels_on_resolution() {
    let mut cfg = test_cfg();
    cfg.risk.max_unhedged_usd = 200.0;
    cfg.risk.target_pair_notional_usd = 186.0;
    cfg.risk.venue_margin_guard_enabled = false;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Unknown, 0.0));
    *bulk_mock.oid_override.lock().unwrap() = Some(String::new()); // Receiptless Unknown Maker!
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::Unknown, 0.0, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));

    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_720_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl_p03.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "r2_p03.db", "r2_p03.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map.clone());
    let mut engine = Arb5Engine::new(cfg.clone(), risk, router, ledger);

    let st0 = base_sol_state(now_ms, -0.00002, 0.00022);
    engine.on_tick(&st0, now_ms).await.unwrap();
    let p0 = engine.positions.values().next().unwrap();
    assert!(p0.active_maker_order.is_some(), "Unknown Maker must stay in active_maker_order");
    assert!(p0.pending_orders.is_empty(), "Unknown Maker must NOT be misplaced into pending_orders");

    // Opposite-leg book invalidation arrives BEFORE oid resolves -> must set cancel_requested = true!
    engine
        .on_symbol_book_invalidated(Venue::Risex, "SOL", "sequence_gap", &st0, now_ms + 50)
        .await;
    assert!(
        engine.positions.values().next().unwrap().active_maker_order.as_ref().unwrap().cancel_requested,
        "symbol book invalidation must mark receiptless Unknown Maker cancel_requested=true"
    );

    // Restart engine, then query_order resolves OID + Resting -> STEP B cancels immediately once backoff elapses!
    drop(engine);
    *bulk_mock.oid_override.lock().unwrap() = Some("resolved-oid-99".into());
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::Resting, 0.0, 0.0));
    let risk2 = RiskManager::new(cfg.risk.clone(), dir.path().join("sl_p03.json"), now_ms / 1000).unwrap();
    let ledger2 = LedgerStore::open(dir.path(), "r2_p03.db", "r2_p03.jsonl").unwrap();
    let router2 = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine2 = Arb5Engine::new(cfg, risk2, router2, ledger2);
    engine2.recover_from_storage(now_ms + 1_200).await.unwrap();
    engine2
        .on_tick(&base_sol_state(now_ms + 1_300, 0.0, 0.0), now_ms + 1_300)
        .await
        .unwrap();
    assert_eq!(
        bulk_mock.cancelled_oids.lock().unwrap().len(),
        1,
        "resolved Unknown Maker with persisted cancel_requested MUST be cancelled immediately!"
    );
}

#[test]
fn test_round2_p0_4_ondo_arcus_risex_strict_cancel_whitelist() {
    use crate::execution::{arcus::ArcusExecutor, ondo::OndoExecutor, risex::RisexExecutor};
    use serde_json::json;

    for bad in [
        json!({"success": true, "status": "open"}),
        json!({"success": true, "status": "pending_cancel"}),
        json!({"cancelled": true, "status": "pending_cancel"}),
        json!({"success": true, "status": "filled"}), // Missing filledSize!
        json!({"success": true, "status": "filled", "filledSize": "0"}),
        json!({"success": true}),
    ] {
        assert!(
            !OndoExecutor::parse_cancel_response(true, 200, &bad).confirmed_cancelled,
            "Ondo must reject non-terminal or qty-less filled cancel response: {bad}"
        );
        assert!(
            !ArcusExecutor::parse_cancel_response(true, 200, &bad).confirmed_cancelled,
            "Arcus must reject non-terminal or qty-less filled cancel response: {bad}"
        );
    }
    assert!(
        !RisexExecutor::parse_cancel_response(true, 200, &json!({"cancelled": true, "status": "pending_cancel"})).confirmed_cancelled,
        "RISEx must not let cancelled:true override pending_cancel"
    );

    let ok_filled = json!({"success": true, "status": "filled", "filledSize": "0.5", "avgFillPrice": "185.2"});
    let o_ack = OndoExecutor::parse_cancel_response(true, 200, &ok_filled);
    assert!(o_ack.confirmed_cancelled);
    assert_eq!(o_ack.terminal_status, Some(OrderStatus::Filled));
    assert!((o_ack.cum_filled_qty.unwrap() - 0.5).abs() < 1e-9);

    let ok_partial_cancel = json!({"success": true, "status": "cancelled", "filledQuantity": "0.2", "avgPrice": 185.1});
    let a_ack = ArcusExecutor::parse_cancel_response(true, 200, &ok_partial_cancel);
    assert!(a_ack.confirmed_cancelled);
    assert_eq!(a_ack.terminal_status, Some(OrderStatus::Cancelled));
    assert!((a_ack.cum_filled_qty.unwrap() - 0.2).abs() < 1e-9);
}

#[tokio::test]
async fn test_round2_p0_5_stale_terminal_regressive_fee_and_valid_terminal_recovery() {
    let mut cfg = test_cfg();
    cfg.risk.max_unhedged_usd = 200.0;
    cfg.risk.target_pair_notional_usd = 186.0;
    cfg.risk.venue_margin_guard_enabled = false;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));
    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock.clone());

    let dir = tempdir().unwrap();
    let now_ms = 1_700_730_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl_p05.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "r2_p05.db", "r2_p05.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    engine
        .on_tick(&base_sol_state(now_ms, -0.00002, 0.00022), now_ms)
        .await
        .unwrap();

    // 1. Valid partial fill 0.3 with fee 0.10 -> hedged on RiseX
    *bulk_mock.query_fee_override.lock().unwrap() = 0.10;
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::PartiallyFilled, 0.3, 184.97));
    engine
        .on_tick(&base_sol_state(now_ms + 100, 0.0, 0.0), now_ms + 100)
        .await
        .unwrap();
    assert_eq!(risex_mock.placed_orders.lock().unwrap().len(), 1);

    // 2. Regressive fee update (0.05 < 0.10) -> rejected, ReconcileRequired, pause opens, risk event emitted!
    *bulk_mock.query_fee_override.lock().unwrap() = 0.05;
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::PartiallyFilled, 0.3, 184.97));
    engine
        .on_tick(&base_sol_state(now_ms + 200, 0.0, 0.0), now_ms + 200)
        .await
        .unwrap();
    assert!(!engine.risk.new_opens_allowed());
    assert!(engine
        .ledger
        .risk_event_types()
        .iter()
        .any(|e| e == "STALE_OR_CONFLICTING_ORDER_UPDATE"));

    // 3. Stale terminal Filled with 0.0 qty -> rejected, Maker STILL retained!
    *bulk_mock.query_fee_override.lock().unwrap() = 0.10;
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::Filled, 0.0, 0.0));
    engine
        .on_tick(&base_sol_state(now_ms + 300, 0.0, 0.0), now_ms + 300)
        .await
        .unwrap();
    assert!(engine.positions.values().next().unwrap().active_maker_order.is_some());

    // 4. Delayed valid larger fill (0.6, fee=0.20) -> hedges ONLY incremental 0.3; then valid Cancelled(0.6) clears pause!
    *bulk_mock.query_fee_override.lock().unwrap() = 0.20;
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::Cancelled, 0.6, 184.98));
    engine
        .on_tick(&base_sol_state(now_ms + 400, 0.0, 0.0), now_ms + 400)
        .await
        .unwrap();
    assert_eq!(risex_mock.placed_orders.lock().unwrap().len(), 2);
    let pos = engine.positions.values().next().unwrap();
    assert!(pos.active_maker_order.is_none());
    assert_eq!(pos.state, PairState::PairedActive);
    assert!((pos.long_qty - 0.6).abs() < 1e-6);
    assert!((pos.short_qty - 0.6).abs() < 1e-6);
    assert!(engine.risk.new_opens_allowed(), "valid terminal update should restore clean state");
}

#[tokio::test]
async fn test_round2_p1_6_and_p1_7_reverse_order_backfill_then_live_update_and_db_error_propagation() {
    let mut cfg = test_cfg();
    cfg.risk.max_unhedged_usd = 200.0;
    cfg.risk.target_pair_notional_usd = 186.0;
    cfg.risk.venue_margin_guard_enabled = false;

    let bulk_mock = Arc::new(MockVenueExecutor::new(Venue::Bulk, OrderStatus::Resting, 0.0));
    let risex_mock = Arc::new(MockVenueExecutor::new(Venue::Risex, OrderStatus::Filled, 3.5));
    let mut map: HashMap<Venue, Arc<dyn VenueExecutor>> = HashMap::new();
    map.insert(Venue::Bulk, bulk_mock.clone());
    map.insert(Venue::Risex, risex_mock);

    let dir = tempdir().unwrap();
    let now_ms = 1_700_740_000_000i64;
    let risk = RiskManager::new(cfg.risk.clone(), dir.path().join("sl_p16.json"), now_ms / 1000).unwrap();
    let ledger = LedgerStore::open(dir.path(), "r2_p16.db", "r2_p16.jsonl").unwrap();
    let router = ExecutionRouter::new_with_custom_executors(cfg.clone(), map);
    let mut engine = Arb5Engine::new(cfg, risk, router, ledger);

    engine
        .on_tick(&base_sol_state(now_ms, -0.00002, 0.00022), now_ms)
        .await
        .unwrap();
    let mk = engine.positions.values().next().unwrap().active_maker_order.clone().unwrap();

    // Reverse arrival order: execution-fill backfill arrives FIRST (0.15 fee) while Maker is still Resting,
    // THEN live order poll reports cum_filled=0.3, cum_fee=0.15 -> MUST NOT double-deduct!
    let fill = ExecutionFill {
        fill_id: "rev-f1".into(),
        venue: Venue::Bulk,
        symbol: "SOL".into(),
        order_id: mk.exchange_order_id.clone(),
        side: mk.side,
        qty: 0.3,
        price: 184.97,
        fee_usd: Some(0.15),
        fee_status: FeeStatus::Reported,
        executed_ts_ms: now_ms + 50,
        backfilled_ts_ms: now_ms + 60,
    };
    engine
        .ingest_execution_fills(Venue::Bulk, vec![fill], now_ms + 60)
        .unwrap();
    assert!((engine.realized_pnl_usd - (-0.15)).abs() < 1e-9);

    *bulk_mock.query_fee_override.lock().unwrap() = 0.15;
    *bulk_mock.query_override.lock().unwrap() = Some((OrderStatus::PartiallyFilled, 0.3, 184.97));
    engine
        .on_tick(&base_sol_state(now_ms + 100, 0.0, 0.0), now_ms + 100)
        .await
        .unwrap();
    // RiseX hedge fee in MockVenueExecutor is 3.5 bps on 0.3 * 184.97 -> check ONLY BULK fee was not double-deducted!
    let mk_after = engine.positions.values().next().unwrap().active_maker_order.as_ref().unwrap();
    assert!((mk_after.cum_fee_usd - 0.15).abs() < 1e-9);
    // realized_pnl_usd = -0.15 (BULK, once!) - risex_hedge_fee
    let risex_expected_fee = 0.3 * 184.99 * (3.5 / 10_000.0);
    assert!(
        (engine.realized_pnl_usd - (-0.15 - risex_expected_fee)).abs() < 1e-3,
        "reverse-order backfill then live update must not double-deduct BULK fee: got {}",
        engine.realized_pnl_usd
    );

    // Fault injection: DB table dropped -> find_order_by_exchange_id MUST propagate Err (not Ok(None))!
    let dir2 = tempdir().unwrap();
    let broken = LedgerStore::open(dir2.path(), "broken.db", "broken.jsonl").unwrap();
    {
        let conn = rusqlite::Connection::open(dir2.path().join("broken.db")).unwrap();
        conn.execute("DROP TABLE orders", []).unwrap();
    }
    assert!(
        broken.find_order_by_exchange_id(Venue::Bulk, "oid-1").is_err(),
        "real SQLite error must propagate instead of being swallowed by .ok()"
    );
}

#[tokio::test]
async fn test_round2_p1_8_bulk_pagination_truncation_cursor_loop_merge_and_reconcile_scope() {
    use crate::execution::bulk::BulkExecutor;
    use crate::execution::reconcile::{reconcile_pair_fills_and_pnl_scoped, ReconcileScope};
    use std::collections::HashSet;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn spawn_mock_bulk_fills(pages: Vec<serde_json::Value>) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            for page in pages {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = [0u8; 4096];
                let _ = sock.read(&mut buf).await;
                let body = page.to_string();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });
        format!("http://{addr}")
    }

    let client = reqwest::Client::new();
    let since_ms = 1_700_000_000_000i64;

    // 1. Same-page duplicate fill_id merges Missing -> Reported instead of first-wins, and stops past cutoff
    let ok_url = spawn_mock_bulk_fills(vec![serde_json::json!({
        "data": [
            {"slot": 1, "sequence": 1, "symbol": "CL-USD", "orderId": "o1", "side": "buy", "size": "1.0", "price": "80.0", "timestamp": 1_700_000_005_000_000_000i64},
            {"slot": 1, "sequence": 1, "symbol": "CL-USD", "orderId": "o1", "side": "buy", "size": "1.0", "price": "80.0", "fee": "0.12", "timestamp": 1_700_000_005_000_000_000i64}
        ],
        "hasMore": false
    })]).await;
    let merged = BulkExecutor::fetch_execution_fills_pages(&client, &ok_url, "pk", since_ms, 5)
        .await
        .unwrap();
    assert_eq!(merged.len(), 1);
    assert_eq!(merged[0].fee_status, FeeStatus::Reported);
    assert!((merged[0].fee_usd.unwrap() - 0.12).abs() < 1e-9);

    // 2. hasMore=true with missing nextCursor -> Err (no silent truncation)
    let trunc_url = spawn_mock_bulk_fills(vec![serde_json::json!({
        "data": [
            {"slot": 2, "sequence": 1, "symbol": "CL-USD", "orderId": "o2", "side": "buy", "size": "1.0", "price": "80.0", "fee": "0.1", "timestamp": 1_700_000_005_000_000_000i64}
        ],
        "hasMore": true
    })]).await;
    assert!(BulkExecutor::fetch_execution_fills_pages(&client, &trunc_url, "pk", since_ms, 5).await.is_err());

    // 3. Repeated cursor loop -> Err
    let loop_url = spawn_mock_bulk_fills(vec![
        serde_json::json!({
            "data": [{"slot": 3, "sequence": 1, "symbol": "CL-USD", "orderId": "o3", "side": "buy", "size": "1.0", "price": "80.0", "fee": "0.1", "timestamp": 1_700_000_005_000_000_000i64}],
            "hasMore": true, "nextCursor": "c1"
        }),
        serde_json::json!({
            "data": [{"slot": 3, "sequence": 2, "symbol": "CL-USD", "orderId": "o3", "side": "buy", "size": "1.0", "price": "80.0", "fee": "0.1", "timestamp": 1_700_000_004_000_000_000i64}],
            "hasMore": true, "nextCursor": "c1"
        }),
    ]).await;
    assert!(BulkExecutor::fetch_execution_fills_pages(&client, &loop_url, "pk", since_ms, 5).await.is_err());

    // 4. ReconcileScope: unknown timestamp (executed_ts_ms == 0) excluded in bounded window,
    //    and `venue_order_ids` isolates colliding order_id "42" across BULK vs Lighter!
    let fills = vec![
        ExecutionFill {
            fill_id: "f-ok".into(), venue: Venue::Bulk, symbol: "CL".into(), order_id: "42".into(),
            side: Side::Buy, qty: 1.0, price: 80.0, fee_usd: Some(0.1), fee_status: FeeStatus::Reported,
            executed_ts_ms: 2000, backfilled_ts_ms: 5000,
        },
        ExecutionFill {
            fill_id: "f-collide".into(), venue: Venue::Lighter, symbol: "CL".into(), order_id: "42".into(),
            side: Side::Sell, qty: 1.0, price: 81.0, fee_usd: Some(0.0), fee_status: FeeStatus::ConfirmedZero,
            executed_ts_ms: 2000, backfilled_ts_ms: 5000,
        },
        ExecutionFill {
            fill_id: "f-ts0".into(), venue: Venue::Bulk, symbol: "CL".into(), order_id: "42".into(),
            side: Side::Buy, qty: 5.0, price: 80.0, fee_usd: Some(0.5), fee_status: FeeStatus::Reported,
            executed_ts_ms: 0, backfilled_ts_ms: 5000,
        },
    ];
    let scope = ReconcileScope {
        pair_id: None,
        order_ids: None,
        venue_order_ids: Some(HashSet::from([(Venue::Bulk, "42".into())])),
        start_ts_ms: Some(1000),
        end_ts_ms: Some(3000),
        long_mark_px: Some(80.0),
        short_mark_px: Some(80.0),
    };
    let rep = reconcile_pair_fills_and_pnl_scoped("CL", Venue::Bulk, Venue::Lighter, &fills, &[], &scope);
    assert_eq!(rep.unique_fills, 1, "Lighter oid=42 and unknown-ts fill must both be excluded");
    assert_eq!(rep.unknown_ts_fills_skipped, 1);
    assert!((rep.long_leg.net_open_qty - 1.0).abs() < 1e-9);
    assert!((rep.short_leg.net_open_qty - 0.0).abs() < 1e-9);
}
