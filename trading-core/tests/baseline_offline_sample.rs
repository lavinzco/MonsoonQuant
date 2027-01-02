//! Step 0 Baseline Acceptance Test: deterministic replay of the sanitized offline fixture.
//!
//! Verifies that running the exact same fixture twice from clean SQLite databases yields
//! byte-for-byte identical orders, dual-leg quantities, fees, funding, and balance changes across:
//! 1. A complete open -> funding settlement (with duplicate delivery) -> close cycle
//! 2. A partial Maker fill -> SQLite WAL restart -> post-restart reconciliation -> completion & close

use serde::Deserialize;
use smallvec::smallvec;
use std::sync::Arc;
use tempfile::tempdir;
use trading_core::engine::{EngineConfig, TradingEngine};
use trading_core::fixed::{Bps, Price, Qty, Rate, SignedQty, Usd};
use trading_core::model::{
    AssetCategory, BookLevel, BookSnapshot, CoreEvent, FundingSettlement, FundingSnapshot,
    OrderRole, OrderStatus, PairExecutionMode, Side, StrategyIntent, Venue, VenueGateway,
};
use trading_core::oms::PairState;
use trading_core::sim::SimExchange;
use trading_core::storage::Storage;
use trading_core::strategies::funding_arb::{FundingArbConfig, FundingArbStrategy};
use trading_core::strategies::{EvidenceStatus, Strategy, StrategyContext, StrategyMetadata};

#[derive(Debug, Deserialize)]
struct BaselineFixture {
    schema_version: u32,
    sanitized: bool,
    scenario_1_open_funding_close: Scenario1,
    scenario_2_partial_fill_then_restart: Scenario2,
}

#[derive(Debug, Deserialize)]
struct Scenario1 {
    symbol: String,
    pair_id: String,
    start_ts_ms: i64,
    open_market: MarketSpec,
    funding_settlement: FundingSpec,
    close_market: CloseMarketSpec,
    expected: Expected1,
}

#[derive(Debug, Deserialize)]
struct MarketSpec {
    mid_px: f64,
    half_spread: f64,
    depth_qty: f64,
    bulk_rate_1h: f64,
    lighter_rate_1h: f64,
}

#[derive(Debug, Deserialize)]
struct FundingSpec {
    settlement_id: String,
    amount_cents: i64,
    settle_ts_ms: i64,
    redeliver_count: usize,
}

#[derive(Debug, Deserialize)]
struct CloseMarketSpec {
    mid_px: f64,
    half_spread: f64,
    depth_qty: f64,
    bulk_rate_1h: f64,
    lighter_rate_1h: f64,
    confirm_ticks: usize,
}

#[derive(Debug, Deserialize)]
struct Expected1 {
    open_long_qty_raw: i64,
    open_short_qty_raw: i64,
    final_state: String,
    final_bulk_pos_raw: i64,
    final_lighter_pos_raw: i64,
    total_funding_raw: i128,
    total_fees_raw: i128,
    min_orders_count: usize,
}

#[derive(Debug, Deserialize)]
struct Scenario2 {
    symbol: String,
    pair_id: String,
    start_ts_ms: i64,
    mid_px: f64,
    half_spread: f64,
    order_qty: f64,
    partial_fill_1_qty: f64,
    partial_fill_1_px: f64,
    partial_fill_2_qty: f64,
    partial_fill_2_px: f64,
    expected: Expected2,
}

#[derive(Debug, Deserialize)]
struct Expected2 {
    pre_restart_long_qty_raw: i64,
    pre_restart_short_qty_raw: i64,
    post_restart_long_qty_raw: i64,
    post_restart_short_qty_raw: i64,
    final_state: String,
    final_bulk_pos_raw: i64,
    final_lighter_pos_raw: i64,
}

#[derive(Debug, PartialEq, Eq)]
struct ReplaySnapshot {
    s1_open_long_raw: i64,
    s1_open_short_raw: i64,
    s1_order_roles: Vec<(Venue, Side, OrderRole, OrderStatus, i64)>,
    s1_total_funding_raw: i128,
    s1_total_fees_raw: i128,
    s1_realized_net_pnl_raw: i128,
    s1_bulk_pos_raw: i64,
    s1_lighter_pos_raw: i64,
    s2_pre_restart_long_raw: i64,
    s2_pre_restart_short_raw: i64,
    s2_post_restart_long_raw: i64,
    s2_post_restart_short_raw: i64,
    s2_order_roles: Vec<(Venue, Side, OrderRole, OrderStatus, i64)>,
    s2_total_fees_raw: i128,
    s2_realized_net_pnl_raw: i128,
    s2_bulk_pos_raw: i64,
    s2_lighter_pos_raw: i64,
}

struct NoopStrategy;

impl Strategy for NoopStrategy {
    fn metadata(&self) -> StrategyMetadata {
        StrategyMetadata {
            id: "baseline_sample_noop",
            version: "0.1.0",
            evidence_status: EvidenceStatus::ObservationOnly,
            edge_hypothesis: "deterministic replay fixture driver",
            min_live_trades_required: 50,
            evidence_bundle: None,
        }
    }

    fn on_tick(&mut self, _ctx: &StrategyContext<'_>, _out_intents: &mut Vec<StrategyIntent>) {}
}

#[allow(clippy::too_many_arguments)]
fn feed_pair_market(
    engine: &mut TradingEngine,
    sym: &str,
    mid: f64,
    half_spread: f64,
    depth_qty: f64,
    bulk_rate: f64,
    lighter_rate: f64,
    ts_ms: i64,
    seq: u64,
) {
    for (v, rate) in [(Venue::Bulk, bulk_rate), (Venue::Lighter, lighter_rate)] {
        engine
            .on_event(CoreEvent::Funding(FundingSnapshot {
                venue: v,
                symbol: sym.into(),
                category: AssetCategory::Crypto,
                rate_1h: Rate::from_f64_lossy(rate).unwrap(),
                mark_px: Price::from_f64_lossy(mid).unwrap(),
                index_px: Price::from_f64_lossy(mid).unwrap(),
                tick_size: Price::from_f64_lossy(0.01).unwrap(),
                step_size: Qty::from_f64_lossy(0.1).unwrap(),
                min_qty: Qty::from_f64_lossy(0.1).unwrap(),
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
                    price: Price::from_f64_lossy(mid - half_spread).unwrap(),
                    qty: Qty::from_f64_lossy(depth_qty).unwrap(),
                }],
                asks: smallvec![BookLevel {
                    price: Price::from_f64_lossy(mid + half_spread).unwrap(),
                    qty: Qty::from_f64_lossy(depth_qty).unwrap(),
                }],
                recv_ms: ts_ms,
                seq,
            }))
            .unwrap();
    }
}

fn collect_order_summary(engine: &TradingEngine) -> Vec<(Venue, Side, OrderRole, OrderStatus, i64)> {
    let mut rows: Vec<_> = engine
        .oms
        .orders()
        .values()
        .map(|o| {
            (
                o.created_ms,
                o.client_order_id.clone(),
                (o.venue, o.side, o.role, o.status, o.cum_filled_qty.raw()),
            )
        })
        .collect();
    rows.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    rows.into_iter().map(|(_, _, summary)| summary).collect()
}

fn execute_fixture(fixture: &BaselineFixture) -> ReplaySnapshot {
    // --- Scenario 1: Open -> Funding Settlement (+duplicate) -> Close ---
    let dir1 = tempdir().unwrap();
    let s1 = &fixture.scenario_1_open_funding_close;
    let bulk1 = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    let lighter1 = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    bulk1.set_auto_fill_maker(true);
    for ex in [&bulk1, &lighter1] {
        ex.set_book(
            &s1.symbol,
            Price::from_f64_lossy(s1.open_market.mid_px - s1.open_market.half_spread).unwrap(),
            Price::from_f64_lossy(s1.open_market.mid_px + s1.open_market.half_spread).unwrap(),
            Qty::from_f64_lossy(s1.open_market.depth_qty).unwrap(),
        );
    }

    let mut cfg1 = EngineConfig::default();
    cfg1.ems.maker_exit_enabled = true;
    let mut engine1 = TradingEngine::recover(
        cfg1,
        Storage::open_file(&dir1.path().join("s1.db")).unwrap(),
        Box::new(FundingArbStrategy::new(
            FundingArbConfig::synthetic_fixture(),
        )),
        s1.start_ts_ms,
    )
    .unwrap();
    engine1.register_gateway(Arc::new(bulk1.clone())).unwrap();
    engine1
        .register_gateway(Arc::new(lighter1.clone()))
        .unwrap();

    feed_pair_market(
        &mut engine1,
        &s1.symbol,
        s1.open_market.mid_px,
        s1.open_market.half_spread,
        s1.open_market.depth_qty,
        s1.open_market.bulk_rate_1h,
        s1.open_market.lighter_rate_1h,
        s1.start_ts_ms,
        1,
    );
    engine1.on_tick(s1.start_ts_ms).unwrap();

    let open_pos = engine1.oms.position(&s1.pair_id).unwrap();
    assert_eq!(open_pos.state, PairState::PairedActive);
    let s1_open_long_raw = open_pos.long_qty.raw();
    let s1_open_short_raw = open_pos.short_qty.raw();
    assert_eq!(s1_open_long_raw, s1.expected.open_long_qty_raw);
    assert_eq!(s1_open_short_raw, s1.expected.open_short_qty_raw);

    let fs = FundingSettlement {
        environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
        account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
        venue: Venue::Lighter,
        settlement_id: s1.funding_settlement.settlement_id.clone(),
        pair_id: Some(s1.pair_id.clone()),
        symbol: s1.symbol.clone(),
        amount_usd: Usd::from_cents(s1.funding_settlement.amount_cents),
        settle_ts_ms: s1.funding_settlement.settle_ts_ms,
    };
    for _ in 0..s1.funding_settlement.redeliver_count {
        engine1
            .on_event(CoreEvent::FundingSettlement(fs.clone()))
            .unwrap();
    }

    for i in 1..=s1.close_market.confirm_ticks {
        let t = s1.funding_settlement.settle_ts_ms + (i as i64) * 1_000;
        feed_pair_market(
            &mut engine1,
            &s1.symbol,
            s1.close_market.mid_px,
            s1.close_market.half_spread,
            s1.close_market.depth_qty,
            s1.close_market.bulk_rate_1h,
            s1.close_market.lighter_rate_1h,
            t,
            1 + i as u64,
        );
        engine1.on_tick(t).unwrap();
    }

    let end_pos1 = engine1.oms.position(&s1.pair_id).unwrap();
    assert_eq!(s1.expected.final_state, "flat");
    assert_eq!(end_pos1.state, PairState::Flat);
    assert!(end_pos1.is_confirmed_flat());
    assert_eq!(bulk1.position(&s1.symbol).raw(), s1.expected.final_bulk_pos_raw);
    assert_eq!(
        lighter1.position(&s1.symbol).raw(),
        s1.expected.final_lighter_pos_raw
    );
    assert_eq!(
        engine1.ledger.total_funding().raw(),
        s1.expected.total_funding_raw
    );
    assert_eq!(engine1.ledger.total_fees().raw(), s1.expected.total_fees_raw);
    let s1_order_roles = collect_order_summary(&engine1);
    assert!(s1_order_roles.len() >= s1.expected.min_orders_count);

    // --- Scenario 2: Partial Fill -> Restart -> Reconcile -> Complete & Close ---
    let dir2 = tempdir().unwrap();
    let db2 = dir2.path().join("s2.db");
    let s2 = &fixture.scenario_2_partial_fill_then_restart;
    let bulk2 = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    let lighter2 = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    bulk2.set_auto_fill_maker(false);
    for ex in [&bulk2, &lighter2] {
        ex.set_book(
            &s2.symbol,
            Price::from_f64_lossy(s2.mid_px - s2.half_spread).unwrap(),
            Price::from_f64_lossy(s2.mid_px + s2.half_spread).unwrap(),
            Qty::from_int(500).unwrap(),
        );
    }

    let mut engine2 = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_file(&db2).unwrap(),
        Box::new(NoopStrategy),
        s2.start_ts_ms,
    )
    .unwrap();
    engine2.register_gateway(Arc::new(bulk2.clone())).unwrap();
    engine2
        .register_gateway(Arc::new(lighter2.clone()))
        .unwrap();
    feed_pair_market(
        &mut engine2,
        &s2.symbol,
        s2.mid_px,
        s2.half_spread,
        500.0,
        -0.0001,
        0.0003,
        s2.start_ts_ms,
        1,
    );
    engine2.reconcile_snapshots(s2.start_ts_ms).unwrap();

    // Place Maker order on Bulk (qty=1.0), then partially fill 0.4 and hedge on Lighter.
    let intent = StrategyIntent::OpenPair {
        pair_id: s2.pair_id.clone(),
        symbol: s2.symbol.clone(),
        category: AssetCategory::Crypto,
        long_venue: Venue::Bulk,
        short_venue: Venue::Lighter,
        maker_venue: Venue::Bulk,
        maker_side: Side::Buy,
        taker_venue: Venue::Lighter,
        taker_side: Side::Sell,
        mode: PairExecutionMode::MakerTaker,
        qty: Qty::from_f64_lossy(s2.order_qty).unwrap(),
        maker_limit_px: Price::from_f64_lossy(s2.partial_fill_1_px).unwrap(),
        taker_limit_px: Price::from_f64_lossy(s2.mid_px - 5.0).unwrap(),
        target_notional: Usd::from_dollars(400),
        entry_basis_bps: Bps::ZERO,
        reason: "baseline_partial_restart".into(),
    };
    engine2
        .ems
        .execute_open_pair(&mut engine2.oms, &engine2.market, intent, false, s2.start_ts_ms)
        .unwrap();
    let maker_cid = engine2
        .oms
        .active_orders_for_pair(&s2.pair_id)
        .into_iter()
        .find(|o| o.role == OrderRole::EntryMaker)
        .unwrap()
        .client_order_id
        .clone();

    let t1 = s2.start_ts_ms + 500;
    bulk2.advance_sim_clock(t1);
    bulk2.trigger_fill(
        &maker_cid,
        Qty::from_f64_lossy(s2.partial_fill_1_qty).unwrap(),
        Price::from_f64_lossy(s2.partial_fill_1_px).unwrap(),
        true,
    );
    feed_pair_market(
        &mut engine2,
        &s2.symbol,
        s2.mid_px,
        s2.half_spread,
        500.0,
        -0.0001,
        0.0003,
        t1,
        2,
    );
    engine2.on_tick(t1).unwrap();

    let pre_pos = engine2.oms.position(&s2.pair_id).unwrap();
    let s2_pre_restart_long_raw = pre_pos.long_qty.raw();
    let s2_pre_restart_short_raw = pre_pos.short_qty.raw();
    assert_eq!(s2_pre_restart_long_raw, s2.expected.pre_restart_long_qty_raw);
    assert_eq!(s2_pre_restart_short_raw, s2.expected.pre_restart_short_qty_raw);

    // Simulate process restart while 0.6 of the Maker order is still resting!
    drop(engine2);

    let t2 = s2.start_ts_ms + 1_500;
    // Remaining 0.6 fills on Bulk while engine is restarting.
    bulk2.advance_sim_clock(t2);
    bulk2.trigger_fill(
        &maker_cid,
        Qty::from_f64_lossy(s2.partial_fill_2_qty).unwrap(),
        Price::from_f64_lossy(s2.partial_fill_2_px).unwrap(),
        true,
    );

    let mut engine2_restarted = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_file(&db2).unwrap(),
        Box::new(NoopStrategy),
        t2,
    )
    .unwrap();
    engine2_restarted
        .register_gateway(Arc::new(bulk2.clone()))
        .unwrap();
    engine2_restarted
        .register_gateway(Arc::new(lighter2.clone()))
        .unwrap();
    feed_pair_market(
        &mut engine2_restarted,
        &s2.symbol,
        s2.mid_px,
        s2.half_spread,
        500.0,
        -0.0001,
        0.0003,
        t2,
        3,
    );
    // Tick 1 after restart polls order, discovers the 0.6 fill, reconciles snapshots, and hedges 0.6!
    engine2_restarted.on_tick(t2).unwrap();
    let t3 = t2 + 500;
    feed_pair_market(
        &mut engine2_restarted,
        &s2.symbol,
        s2.mid_px,
        s2.half_spread,
        500.0,
        -0.0001,
        0.0003,
        t3,
        4,
    );
    engine2_restarted.on_tick(t3).unwrap();

    let post_pos = engine2_restarted.oms.position(&s2.pair_id).unwrap();
    let s2_post_restart_long_raw = post_pos.long_qty.raw();
    let s2_post_restart_short_raw = post_pos.short_qty.raw();
    assert_eq!(
        s2_post_restart_long_raw,
        s2.expected.post_restart_long_qty_raw
    );
    assert_eq!(
        s2_post_restart_short_raw,
        s2.expected.post_restart_short_qty_raw
    );
    assert_eq!(post_pos.state, PairState::PairedActive);

    // Clean urgent close of both legs to Flat.
    let t4 = t3 + 500;
    feed_pair_market(
        &mut engine2_restarted,
        &s2.symbol,
        s2.mid_px,
        s2.half_spread,
        500.0,
        0.0,
        0.0,
        t4,
        5,
    );
    engine2_restarted
        .ems
        .execute_close_pair(
            &mut engine2_restarted.oms,
            &engine2_restarted.market,
            &s2.pair_id,
            true,
            "baseline_sample_close".into(),
            t4,
        )
        .unwrap();
    engine2_restarted.flush_execution_fills().unwrap();

    let final_pos2 = engine2_restarted.oms.position(&s2.pair_id).unwrap();
    assert_eq!(s2.expected.final_state, "flat");
    assert_eq!(final_pos2.state, PairState::Flat);
    assert_eq!(bulk2.position(&s2.symbol).raw(), s2.expected.final_bulk_pos_raw);
    assert_eq!(
        lighter2.position(&s2.symbol).raw(),
        s2.expected.final_lighter_pos_raw
    );
    assert_eq!(bulk2.position(&s2.symbol), SignedQty::ZERO);
    assert_eq!(lighter2.position(&s2.symbol), SignedQty::ZERO);

    ReplaySnapshot {
        s1_open_long_raw,
        s1_open_short_raw,
        s1_order_roles,
        s1_total_funding_raw: engine1.ledger.total_funding().raw(),
        s1_total_fees_raw: engine1.ledger.total_fees().raw(),
        s1_realized_net_pnl_raw: engine1.ledger.realized_net_pnl().raw(),
        s1_bulk_pos_raw: bulk1.position(&s1.symbol).raw(),
        s1_lighter_pos_raw: lighter1.position(&s1.symbol).raw(),
        s2_pre_restart_long_raw,
        s2_pre_restart_short_raw,
        s2_post_restart_long_raw,
        s2_post_restart_short_raw,
        s2_order_roles: collect_order_summary(&engine2_restarted),
        s2_total_fees_raw: engine2_restarted.ledger.total_fees().raw(),
        s2_realized_net_pnl_raw: engine2_restarted.ledger.realized_net_pnl().raw(),
        s2_bulk_pos_raw: bulk2.position(&s2.symbol).raw(),
        s2_lighter_pos_raw: lighter2.position(&s2.symbol).raw(),
    }
}

#[test]
fn step0_sanitized_offline_sample_is_repeatable_and_matches_expectations() {
    let raw = include_str!("fixtures/baseline_offline_sample.json");
    let fixture: BaselineFixture = serde_json::from_str(raw).unwrap();
    assert_eq!(fixture.schema_version, 1);
    assert!(fixture.sanitized);

    let run_a = execute_fixture(&fixture);
    let run_b = execute_fixture(&fixture);
    assert_eq!(
        run_a, run_b,
        "replaying the same baseline fixture twice MUST yield identical orders, fills, fees, and balances"
    );
}
