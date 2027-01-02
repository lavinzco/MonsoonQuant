//! Step 2 Acceptance & Regression Tests:
//! - Account General Ledger (multi-currency fills, actual fees, settled funding, rebates,
//!   transfers, adjustments; predicted funding strictly separated)
//! - Strategy Sub-Ledger by `(strategy_instance_id, pair_id, leg_id)` with explicit shared-account
//!   cost-basis method (`FifoPerLeg` & `WeightedAveragePerLeg`) and separated realized vs
//!   same-timestamp unrealized PnL
//! - Funding raw voucher persistence, settlement timestamp, allocation basis, rule version,
//!   opposing positions, pre/post-settlement adjustments, external unattributed shares, and
//!   exact rounding residual conservation
//! - Atomic raw-event + journal + watermark commit & safe idempotent replay after crash/restart
//! - Account-scoped 4-dimension reconciliation (positions, balances, open orders, cashflows)
//!   restricting ONLY the affected account's new risk while preserving cancel & reduce paths

use rustc_hash::FxHashMap;
use serde_json::json;
use std::sync::Arc;
use tempfile::tempdir;
use trading_core::engine::{EngineConfig, TradingEngine};
use trading_core::fixed::{Bps, Price, Qty, Rate, SignedQty, Usd};
use trading_core::ledger::{Ledger, LegPositionAtSettle};
use trading_core::model::{
    AccountBalanceBaseline, AccountCashflowEvent, AccountCashflowKind, AccountDiscrepancy,
    AccountKey, AssetCategory, BalanceBasis, BalanceReconcileScope, BalanceReconcileStatus,
    BookLevel, BookSnapshot, CoreEvent, CostBasisMethod, FeeStatus, FillAttribution, FillRecord,
    FundingSettlement, FundingSnapshot, FundingVoucher, GatewayError, PairExecutionMode, Side,
    SnapshotOpenOrder, StrategyIntent, Venue, VenueFundingRule, VenueFundingSettlementMode,
    FUNDING_ALLOCATION_RULE_VERSION,
};
use trading_core::oms::{PairPosition, PairState};
use trading_core::readonly_reconcile::{
    decode_bulk_funding_page, decode_entropy_funding_page, decode_lighter_funding_page,
};
use trading_core::risk::RiskDecision;
use trading_core::sim::{SimExchange, SnapshotFault};
use trading_core::storage::{
    AtomicWriteBatch, MigrationOptions, Storage, StorageFaultHook, CURRENT_SCHEMA_VERSION,
};
use trading_core::strategies::{
    EvidenceStatus, ExecutionEnvironment, Strategy, StrategyContext, StrategyMetadata,
};

struct NoopStrategy {
    instance_id: String,
}

impl NoopStrategy {
    fn new(id: &str) -> Self {
        Self {
            instance_id: id.to_string(),
        }
    }
}

impl Strategy for NoopStrategy {
    fn metadata(&self) -> StrategyMetadata {
        StrategyMetadata {
            id: "noop_step2",
            version: "1.0.0",
            evidence_status: EvidenceStatus::ObservationOnly,
            edge_hypothesis: "step2 general ledger and strategy subledger verification",
            min_live_trades_required: 50,
            evidence_bundle: None,
        }
    }

    fn strategy_instance_id(&self) -> String {
        self.instance_id.clone()
    }

    fn on_tick(&mut self, _ctx: &StrategyContext<'_>, _out: &mut Vec<StrategyIntent>) {}
}

fn mk_book(venue: Venue, sym: &str, bid: f64, ask: f64, ts_ms: i64, seq: u64) -> BookSnapshot {
    BookSnapshot {
        venue,
        symbol: sym.into(),
        bids: smallvec::smallvec![BookLevel {
            price: Price::from_f64_lossy(bid).unwrap(),
            qty: Qty::from_int(50).unwrap(),
        }],
        asks: smallvec::smallvec![BookLevel {
            price: Price::from_f64_lossy(ask).unwrap(),
            qty: Qty::from_int(50).unwrap(),
        }],
        recv_ms: ts_ms,
        seq,
    }
}

fn mk_funding_snap(venue: Venue, sym: &str, rate_1h: f64, mark: f64, ts_ms: i64) -> FundingSnapshot {
    FundingSnapshot {
        venue,
        symbol: sym.into(),
        category: AssetCategory::Crypto,
        rate_1h: Rate::from_f64_lossy(rate_1h).unwrap(),
        mark_px: Price::from_f64_lossy(mark).unwrap(),
        index_px: Price::from_f64_lossy(mark).unwrap(),
        tick_size: Price::from_f64_lossy(0.01).unwrap(),
        step_size: Qty::from_f64_lossy(0.1).unwrap(),
        min_qty: Qty::from_f64_lossy(0.1).unwrap(),
        min_notional: Usd::from_dollars(10),
        recv_ms: ts_ms,
        seq: 1,
    }
}

fn seed_pair_with_fill(
    engine: &mut TradingEngine,
    acct: &AccountKey,
    strat_id: &str,
    pair_id: &str,
    leg_id: &str,
    fill_id: &str,
    side: Side,
    qty_int: i64,
    price_int: i64,
    fee: FeeStatus,
    currency: &str,
    ts_ms: i64,
) {
    let qty = Qty::from_int(qty_int).unwrap();
    let price = Price::from_int(price_int).unwrap();
    let fill = FillRecord {
        environment: acct.environment.clone(),
        venue: acct.venue,
        account_id: acct.account_id.clone(),
        fill_id: fill_id.to_string(),
        client_order_id: Some(format!("cid-{fill_id}")),
        exchange_order_id: Some(format!("oid-{fill_id}")),
        pair_id: Some(pair_id.to_string()),
        symbol: "SOL".to_string(),
        side,
        qty,
        price,
        fee_status: fee,
        settle_ts_ms: ts_ms,
        backfill_ts_ms: ts_ms,
    };
    let attr = FillAttribution {
        strategy_instance_id: strat_id.to_string(),
        pair_id: pair_id.to_string(),
        leg_id: leg_id.to_string(),
        currency: currency.to_string(),
    };
    engine
        .ledger
        .ingest_fill_with_attribution(engine.oms.storage_mut(), fill, attr)
        .unwrap();
}

/// Step 2 Primary Acceptance Test:
/// Two strategies on the same shared account hold same-direction positions of 3 and 2.
/// Exchange settles $10.00 funding.
/// Expected: General ledger = $10, Strategy A sub-ledger = $6, Strategy B sub-ledger = $4,
/// unattributed = $0. After restart & re-pulling the same funding settlement, all three
/// numbers stay identically 10, 6, 4!
#[test]
fn step2_acceptance_two_strategies_same_direction_3_and_2_funding_10_restart_idempotent() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("step2_acceptance.db");
    let t0 = 1_700_000_000_000i64;
    let settle_ts = t0 + 3_600_000;

    let shared_acct = AccountKey::new("offline_sim", Venue::Bulk, "acct-shared").unwrap();
    let gw = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_int(4)));
    gw.set_account_id(Some("acct-shared"));
    gw.set_time(settle_ts);

    let raw_voucher = json!({
        "id": "fund-10usd",
        "symbol": "SOL",
        "payment": "10.0",
        "currency": "USD",
        "fundingRate": "-0.01",
        "positionSize": "5",
        "timestamp": settle_ts
    });
    let fs = FundingSettlement {
        environment: shared_acct.environment.clone(),
        venue: Venue::Bulk,
        account_id: shared_acct.account_id.clone(),
        settlement_id: "fund-10usd".into(),
        pair_id: None,
        symbol: "SOL".into(),
        amount_usd: Usd::from_dollars(10),
        settle_ts_ms: settle_ts,
    };
    let voucher = FundingVoucher {
        settlement_id: "fund-10usd".into(),
        currency: "USD".into(),
        funding_rate: Rate::from_f64_lossy(-0.01),
        exchange_position_qty: Some(SignedQty::from_raw(5 * 100_000_000)),
        raw_voucher_json: raw_voucher.to_string(),
    };
    gw.push_funding_settlement_with_voucher(fs.clone(), voucher);

    // --- Session 1: Build positions (3 and 2), backfill funding ($10), verify 10 / 6 / 4 ---
    {
        let storage = Storage::open_file(&db_path).unwrap();
        let mut cfg = EngineConfig::default();
        cfg.execution_env = ExecutionEnvironment::OfflineSim;
        let mut engine = TradingEngine::recover(
            cfg,
            storage,
            Box::new(NoopStrategy::new("strat-alpha")),
            t0,
        )
        .unwrap();
        engine
            .register_gateway_for_account(shared_acct.clone(), gw.clone())
            .unwrap();

        // Persist two strategy positions sharing `shared_acct` (Strategy Alpha = 3 SOL, Strategy Beta = 2 SOL)
        let mut pos_a = PairPosition::new(
            "pair-alpha".into(),
            "SOL".into(),
            AssetCategory::Crypto,
            Venue::Bulk,
            Venue::Lighter,
            Usd::from_dollars(600),
            Bps::ZERO,
            t0 + 1_000,
        );
        pos_a.strategy_instance_id = "strat-alpha".into();
        pos_a.long_leg_id = "pair-alpha:long:bulk".into();
        pos_a.long_account = Some(shared_acct.clone());
        pos_a.long_qty = Qty::from_int(3).unwrap();
        pos_a.long_notional = Usd::from_dollars(300);
        pos_a.state = PairState::PairedActive;

        let mut pos_b = PairPosition::new(
            "pair-beta".into(),
            "SOL".into(),
            AssetCategory::Crypto,
            Venue::Bulk,
            Venue::Lighter,
            Usd::from_dollars(400),
            Bps::ZERO,
            t0 + 2_000,
        );
        pos_b.strategy_instance_id = "strat-beta".into();
        pos_b.long_leg_id = "pair-beta:long:bulk".into();
        pos_b.long_account = Some(shared_acct.clone());
        pos_b.long_qty = Qty::from_int(2).unwrap();
        pos_b.long_notional = Usd::from_dollars(200);
        pos_b.state = PairState::PairedActive;

        let mut batch = AtomicWriteBatch::default();
        batch.positions.push(&pos_a);
        batch.positions.push(&pos_b);
        engine.oms.storage_mut().commit_batch(&batch).unwrap();

        // Seed matching fills before `settle_ts`
        seed_pair_with_fill(
            &mut engine,
            &shared_acct,
            "strat-alpha",
            "pair-alpha",
            "pair-alpha:long:bulk",
            "fill-a-1",
            Side::Buy,
            3,
            100,
            FeeStatus::ConfirmedZero,
            "USD",
            t0 + 1_000,
        );
        seed_pair_with_fill(
            &mut engine,
            &shared_acct,
            "strat-beta",
            "pair-beta",
            "pair-beta:long:bulk",
            "fill-b-1",
            Side::Buy,
            2,
            100,
            FeeStatus::ConfirmedZero,
            "USD",
            t0 + 2_000,
        );

        let ingested = engine
            .backfill_funding_settlements_for_account(&shared_acct, 100, settle_ts + 1_000)
            .unwrap();
        assert_eq!(ingested, 1);

        // General Ledger = $10
        let gl = engine.ledger.account_currency_summaries(&shared_acct);
        assert_eq!(gl.len(), 1);
        assert_eq!(gl[0].currency, "USD");
        assert_eq!(gl[0].settled_funding, Usd::from_dollars(10));

        // Strategy Sub-Ledgers = $6 and $4
        let sub_a = engine.strategy_instance_subledger("strat-alpha", settle_ts + 1_000);
        let sub_b = engine.strategy_instance_subledger("strat-beta", settle_ts + 1_000);
        assert_eq!(sub_a.settled_funding, Usd::from_dollars(6));
        assert_eq!(sub_b.settled_funding, Usd::from_dollars(4));

        // Allocation record audit & exact conservation
        let alloc = engine
            .ledger
            .funding_allocation_for_account(&shared_acct, "fund-10usd")
            .expect("allocation persisted");
        assert!(alloc.conserves_exact_amount());
        assert_eq!(alloc.rule_version, FUNDING_ALLOCATION_RULE_VERSION);
        assert_eq!(alloc.settlement_mode, VenueFundingSettlementMode::NettedAccount);
        assert_eq!(alloc.settle_ts_ms, settle_ts);
        assert_eq!(alloc.raw_amount_usd, Usd::from_dollars(10));
        assert_eq!(alloc.unattributed_amount_usd, Usd::ZERO);
        assert_eq!(alloc.raw_voucher_json, raw_voucher.to_string());
        assert_eq!(alloc.allocations.len(), 2);

        // Verify persisted SQLite tables directly
        assert_eq!(engine.oms.storage().funding_allocations().unwrap().len(), 1);
        assert_eq!(engine.oms.storage().account_ledger_entries().unwrap().len(), 1);
        assert_eq!(engine.oms.storage().strategy_subledger_entries().unwrap().len(), 2);
        assert!(engine.oms.storage().unattributed_records().unwrap().is_empty());
    }

    // --- Session 2: Restart from SQLite, re-pull from gateway & replay event -> 10 / 6 / 4 unchanged ---
    {
        let storage = Storage::open_file(&db_path).unwrap();
        let mut cfg = EngineConfig::default();
        cfg.execution_env = ExecutionEnvironment::OfflineSim;
        let mut engine = TradingEngine::recover(
            cfg,
            storage,
            Box::new(NoopStrategy::new("strat-alpha")),
            settle_ts + 5_000,
        )
        .unwrap();
        engine
            .register_gateway_for_account(shared_acct.clone(), gw.clone())
            .unwrap();

        // Re-pull the same funding settlement from exchange after restart
        let re_ingested = engine
            .backfill_funding_settlements_for_account(&shared_acct, 100, settle_ts + 6_000)
            .unwrap();
        assert_eq!(re_ingested, 0, "duplicate re-pull after restart must be idempotent");

        // Also redeliver directly via CoreEvent::FundingSettlement
        engine
            .on_event_at(CoreEvent::FundingSettlement(fs), settle_ts + 7_000)
            .unwrap();

        // All three numbers MUST remain identically 10, 6, 4!
        let gl = engine.ledger.account_currency_summaries(&shared_acct);
        assert_eq!(gl[0].settled_funding, Usd::from_dollars(10));
        let sub_a = engine.strategy_instance_subledger("strat-alpha", settle_ts + 7_000);
        let sub_b = engine.strategy_instance_subledger("strat-beta", settle_ts + 7_000);
        assert_eq!(sub_a.settled_funding, Usd::from_dollars(6));
        assert_eq!(sub_b.settled_funding, Usd::from_dollars(4));

        // Persisted pair accrued funding also preserved & never double-counted
        assert_eq!(
            engine.oms.position("pair-alpha").unwrap().accrued_funding_usd,
            Usd::from_dollars(6)
        );
        assert_eq!(
            engine.oms.position("pair-beta").unwrap().accrued_funding_usd,
            Usd::from_dollars(4)
        );
        assert_eq!(engine.oms.storage().funding_allocations().unwrap().len(), 1);
        assert_eq!(engine.oms.storage().account_ledger_entries().unwrap().len(), 1);
        assert_eq!(engine.oms.storage().strategy_subledger_entries().unwrap().len(), 2);
    }
}

/// Verify multi-currency Account General Ledger (trade fills, actual fees, settled funding,
/// rebates, transfers, adjustments) and strict separation of predicted funding.
#[test]
fn step2_account_general_ledger_multicurrency_cashflows_and_separate_predicted_funding() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("step2_gl.db");
    let t0 = 1_700_000_000_000i64;
    let acct = AccountKey::new("offline_sim", Venue::EntropyHl, "0x1111111111111111111111111111111111111111").unwrap();

    let storage = Storage::open_file(&db_path).unwrap();
    let mut cfg = EngineConfig::default();
    cfg.execution_env = ExecutionEnvironment::OfflineSim;
    let mut engine = TradingEngine::recover(cfg, storage, Box::new(NoopStrategy::new("strat-hl")), t0).unwrap();

    // Feed live market book + funding rate for predicted funding calculation (+0.001 / 1h on 10 SOL @ $100 -> -$1.00 for long)
    engine
        .on_event(CoreEvent::Book(mk_book(Venue::EntropyHl, "SOL", 99.5, 100.5, t0 + 5_000, 1)))
        .unwrap();
    engine
        .on_event(CoreEvent::Funding(mk_funding_snap(
            Venue::EntropyHl,
            "SOL",
            0.001,
            100.0,
            t0 + 5_000,
        )))
        .unwrap();

    // Create an active long 10 SOL position for predicted funding display
    let mut pos = PairPosition::new(
        "pair-hl-1".into(),
        "SOL".into(),
        AssetCategory::Crypto,
        Venue::EntropyHl,
        Venue::Bulk,
        Usd::from_dollars(1_000),
        Bps::ZERO,
        t0,
    );
    pos.strategy_instance_id = "strat-hl".into();
    pos.long_account = Some(acct.clone());
    pos.long_qty = Qty::from_int(10).unwrap();
    pos.long_notional = Usd::from_dollars(1_000);
    pos.state = PairState::PairedActive;
    let mut batch = AtomicWriteBatch::default();
    batch.positions.push(&pos);
    engine.oms.storage_mut().commit_batch(&batch).unwrap();

    // Reload OMS in-memory via recover on the persisted position? Even cleaner: seed fills directly
    seed_pair_with_fill(
        &mut engine,
        &acct,
        "strat-hl",
        "pair-hl-1",
        "pair-hl-1:long:entropy_hl",
        "hl-f1",
        Side::Buy,
        10,
        100,
        FeeStatus::Reported(Usd::from_cents(25)),
        "USDC",
        t0 + 1_000,
    );
    seed_pair_with_fill(
        &mut engine,
        &acct,
        "strat-hl",
        "pair-hl-1",
        "pair-hl-1:long:entropy_hl",
        "hl-f2",
        Side::Sell,
        4,
        110,
        FeeStatus::Reported(Usd::from_cents(15)),
        "USDC",
        t0 + 2_000,
    );
    // Realized trade PnL on 4 SOL: 4 * (110 - 100) = +$40.00 USDC; actual fees = $0.40 USDC

    // Settled funding in USDC: +$5.50
    let fs = FundingSettlement {
        environment: acct.environment.clone(),
        venue: Venue::EntropyHl,
        account_id: acct.account_id.clone(),
        settlement_id: "hl-fund-1".into(),
        pair_id: None,
        symbol: "SOL".into(),
        amount_usd: Usd::from_cents(550),
        settle_ts_ms: t0 + 3_000,
    };
    let voucher = FundingVoucher {
        settlement_id: "hl-fund-1".into(),
        currency: "USDC".into(),
        funding_rate: Rate::from_f64_lossy(-0.005),
        exchange_position_qty: Some(SignedQty::from_raw(6 * 100_000_000)),
        raw_voucher_json: json!({"coin":"SOL","usdc":"5.5"}).to_string(),
    };
    engine
        .ingest_funding_settlement_with_voucher(fs, Some(voucher), t0 + 3_100)
        .unwrap();

    // Rebate (+$1.20 USDC), Transfer (+$1000.00 USD in separate currency), Adjustment (-$0.50 USDC)
    for cf in [
        AccountCashflowEvent {
            environment: acct.environment.clone(),
            venue: Venue::EntropyHl,
            account_id: acct.account_id.clone(),
            event_id: "reb-1".into(),
            kind: AccountCashflowKind::Rebate,
            currency: "USDC".into(),
            amount: Usd::from_cents(120),
            symbol: Some("SOL".into()),
            related_fill_id: Some("hl-f1".into()),
            related_order_id: None,
            strategy_instance_id: Some("strat-hl".into()),
            pair_id: Some("pair-hl-1".into()),
            leg_id: Some("pair-hl-1:long:entropy_hl".into()),
            ts_ms: t0 + 3_500,
            ingested_ms: t0 + 3_500,
            raw_voucher_json: Some(json!({"rebate":"1.20","asset":"USDC"}).to_string()),
            note: Some("maker rebate".into()),
        },
        AccountCashflowEvent {
            environment: acct.environment.clone(),
            venue: Venue::EntropyHl,
            account_id: acct.account_id.clone(),
            event_id: "xfer-dep-1".into(),
            kind: AccountCashflowKind::Transfer,
            currency: "USD".into(),
            amount: Usd::from_dollars(1_000),
            symbol: None,
            related_fill_id: None,
            related_order_id: None,
            strategy_instance_id: None,
            pair_id: None,
            leg_id: None,
            ts_ms: t0 + 500,
            ingested_ms: t0 + 500,
            raw_voucher_json: Some(json!({"tx":"deposit-1","amount":"1000","currency":"USD"}).to_string()),
            note: Some("initial margin deposit".into()),
        },
        AccountCashflowEvent {
            environment: acct.environment.clone(),
            venue: Venue::EntropyHl,
            account_id: acct.account_id.clone(),
            event_id: "adj-1".into(),
            kind: AccountCashflowKind::Adjustment,
            currency: "USDC".into(),
            amount: -Usd::from_cents(50),
            symbol: Some("SOL".into()),
            related_fill_id: None,
            related_order_id: None,
            strategy_instance_id: None,
            pair_id: None,
            leg_id: None,
            ts_ms: t0 + 4_000,
            ingested_ms: t0 + 4_000,
            raw_voucher_json: Some(json!({"adj":"-0.50","asset":"USDC"}).to_string()),
            note: Some("exchange fee adjustment".into()),
        },
    ] {
        engine.on_event_at(CoreEvent::AccountCashflow(cf.clone()), t0 + 4_500).unwrap();
        // Duplicate delivery MUST be idempotent!
        engine.on_event_at(CoreEvent::AccountCashflow(cf), t0 + 4_600).unwrap();
    }

    // Re-open engine so `pos` is loaded into `oms.positions()` for predicted funding display
    drop(engine);
    let storage2 = Storage::open_file(&db_path).unwrap();
    let mut cfg2 = EngineConfig::default();
    cfg2.execution_env = ExecutionEnvironment::OfflineSim;
    let mut engine2 = TradingEngine::recover(cfg2, storage2, Box::new(NoopStrategy::new("strat-hl")), t0 + 5_000).unwrap();
    engine2
        .on_event(CoreEvent::Book(mk_book(Venue::EntropyHl, "SOL", 99.5, 100.5, t0 + 5_000, 2)))
        .unwrap();
    engine2
        .on_event(CoreEvent::Funding(mk_funding_snap(
            Venue::EntropyHl,
            "SOL",
            0.001,
            100.0,
            t0 + 5_000,
        )))
        .unwrap();

    let view = engine2.account_general_ledger_view(&acct, t0 + 5_000, "USDC");
    assert_eq!(view.settled_by_currency.len(), 2, "USD and USDC must be tracked separately");

    let usd_row = view.settled_by_currency.iter().find(|r| r.currency == "USD").unwrap();
    assert_eq!(usd_row.transfers, Usd::from_dollars(1_000));
    assert_eq!(usd_row.settled_funding, Usd::ZERO);

    let usdc_row = view.settled_by_currency.iter().find(|r| r.currency == "USDC").unwrap();
    assert_eq!(usdc_row.realized_trade_pnl, Usd::from_dollars(40));
    assert_eq!(usdc_row.actual_fees_paid, Usd::from_cents(40));
    assert_eq!(usdc_row.settled_funding, Usd::from_cents(550));
    assert_eq!(usdc_row.rebates, Usd::from_cents(120));
    assert_eq!(usdc_row.adjustments, -Usd::from_cents(50));
    // net_ledger_delta = 40.00 - 0.40 + 5.50 + 1.20 - 0.50 = 45.80
    assert_eq!(usdc_row.net_ledger_delta, Usd::from_cents(4580));

    // Predicted funding displayed strictly separately (-10 * $100 * 0.001 = -$1.00) and NOT added to settled_funding!
    assert_eq!(view.predicted_funding.len(), 1);
    assert_eq!(view.predicted_funding[0].estimated_next_funding_usd, -Usd::from_dollars(1));
    assert_eq!(usdc_row.settled_funding, Usd::from_cents(550));

    // Unattributed adjustment (-$0.50 USDC) was queued for audit while attributed rebate was not
    let unattr = engine2.oms.storage().unattributed_records().unwrap();
    assert_eq!(unattr.len(), 1);
    assert_eq!(unattr[0].record_key, "adj-1");
}

/// Verify shared-account strategy sub-ledger isolation, explicit CostBasisMethod (`FifoPerLeg` vs
/// `WeightedAveragePerLeg`), and separated realized vs same-timestamp unrealized PnL (never fabricating missing marks).
#[test]
fn step2_shared_account_subledger_cost_basis_realized_vs_same_ts_unrealized() {
    let mut storage = Storage::open_in_memory().unwrap();
    let mut ledger = Ledger::new();
    let acct = AccountKey::new("offline_sim", Venue::Bulk, "acct-shared").unwrap();

    let add_fill = |ledger: &mut Ledger,
                    storage: &mut Storage,
                    strat: &str,
                    pair: &str,
                    leg: &str,
                    fid: &str,
                    side: Side,
                    qty: i64,
                    px: i64,
                    fee_cents: i64,
                    ts: i64| {
        let fill = FillRecord {
            environment: acct.environment.clone(),
            venue: acct.venue,
            account_id: acct.account_id.clone(),
            fill_id: fid.into(),
            client_order_id: Some(format!("cid-{fid}")),
            exchange_order_id: Some(format!("oid-{fid}")),
            pair_id: Some(pair.into()),
            symbol: "SOL".into(),
            side,
            qty: Qty::from_int(qty).unwrap(),
            price: Price::from_int(px).unwrap(),
            fee_status: if fee_cents == 0 {
                FeeStatus::ConfirmedZero
            } else {
                FeeStatus::Reported(Usd::from_cents(fee_cents))
            },
            settle_ts_ms: ts,
            backfill_ts_ms: ts,
        };
        let attr = FillAttribution {
            strategy_instance_id: strat.into(),
            pair_id: pair.into(),
            leg_id: leg.into(),
            currency: "USD".into(),
        };
        ledger
            .ingest_fill_with_attribution(storage, fill, attr)
            .unwrap();
    };

    // Strategy Alpha on shared account: Buy 2 @ $100, Buy 2 @ $120, Sell 2 @ $130
    add_fill(&mut ledger, &mut storage, "strat-alpha", "p-a", "p-a:long", "a1", Side::Buy, 2, 100, 10, 1_000);
    add_fill(&mut ledger, &mut storage, "strat-alpha", "p-a", "p-a:long", "a2", Side::Buy, 2, 120, 10, 2_000);
    add_fill(&mut ledger, &mut storage, "strat-alpha", "p-a", "p-a:long", "a3", Side::Sell, 2, 130, 10, 3_000);

    // Strategy Beta on the SAME shared account & SAME symbol: Buy 3 @ $150
    add_fill(&mut ledger, &mut storage, "strat-beta", "p-b", "p-b:long", "b1", Side::Buy, 3, 150, 15, 2_500);

    let empty_pos = FxHashMap::default();
    let empty_ord = FxHashMap::default();
    let mut marks = FxHashMap::default();
    marks.insert((Venue::Bulk, "SOL".to_string()), Price::from_int(140).unwrap());

    // 1. Default FifoPerLeg:
    // Alpha: realized = 2*(130-100) = $60, fees = $0.30, open = 2 @ $120 (cost=$240), unrealized @ $140 = +$40
    // Beta:  realized = $0, fees = $0.15, open = 3 @ $150 (cost=$450), unrealized @ $140 = -$30
    let alpha_fifo = ledger.strategy_instance_subledger("strat-alpha", &empty_pos, &empty_ord, 5_000, &marks);
    let beta_fifo = ledger.strategy_instance_subledger("strat-beta", &empty_pos, &empty_ord, 5_000, &marks);
    assert_eq!(alpha_fifo.cost_basis_method, CostBasisMethod::FifoPerLeg);
    assert_eq!(alpha_fifo.realized_trade_pnl, Usd::from_dollars(60));
    assert_eq!(alpha_fifo.actual_fees_paid, Usd::from_cents(30));
    assert_eq!(alpha_fifo.realized_net_pnl, Usd::from_cents(5970));
    assert_eq!(alpha_fifo.unrealized_pnl, Some(Usd::from_dollars(40)));
    assert_eq!(alpha_fifo.valuation_ts_ms, 5_000);

    assert_eq!(beta_fifo.realized_trade_pnl, Usd::ZERO);
    assert_eq!(beta_fifo.actual_fees_paid, Usd::from_cents(15));
    assert_eq!(beta_fifo.unrealized_pnl, Some(-Usd::from_dollars(30)));

    // 2. Switch to WeightedAveragePerLeg:
    // Alpha: avg cost = (200+240)/4 = $110 -> realized = 2*(130-110) = $40, open cost = $220, unrealized @ $140 = +$60
    ledger.set_cost_basis_method(CostBasisMethod::WeightedAveragePerLeg);
    let alpha_wavg = ledger.strategy_instance_subledger("strat-alpha", &empty_pos, &empty_ord, 5_000, &marks);
    assert_eq!(alpha_wavg.cost_basis_method, CostBasisMethod::WeightedAveragePerLeg);
    assert_eq!(alpha_wavg.realized_trade_pnl, Usd::from_dollars(40));
    assert_eq!(alpha_wavg.unrealized_pnl, Some(Usd::from_dollars(60)));
    // Total economic PnL (realized + unrealized) is strictly invariant across cost-basis methods!
    assert_eq!(
        alpha_fifo.realized_trade_pnl + alpha_fifo.unrealized_pnl.unwrap(),
        alpha_wavg.realized_trade_pnl + alpha_wavg.unrealized_pnl.unwrap()
    );

    // 3. Missing mark price at valuation_ts_ms MUST yield `None` (never fabricate $0!)
    let empty_marks = FxHashMap::default();
    let alpha_unvalued = ledger.strategy_instance_subledger("strat-alpha", &empty_pos, &empty_ord, 6_000, &empty_marks);
    assert!(!alpha_unvalued.all_legs_valued);
    assert_eq!(alpha_unvalued.unrealized_pnl, None);
    assert_eq!(alpha_unvalued.realized_trade_pnl, Usd::from_dollars(40));
}

/// Verify opposing positions, pre/post-settlement adjustments, rounding residuals, external
/// unattributed shares, and zero-net unexpected settlements — ALL conserving exact raw amount.
#[test]
fn step2_funding_opposing_positions_pre_post_adjustments_external_and_rounding_residual() {
    let acct = AccountKey::new("offline_sim", Venue::Bulk, "acct-shared").unwrap();
    let rule = VenueFundingRule::default_for_venue(Venue::Bulk);

    // (A) Opposing positions on netted account: +5 and -2 (net = +3), settled -$6 -> -$10 and +$4
    let fs_opp = FundingSettlement {
        environment: acct.environment.clone(),
        venue: Venue::Bulk,
        account_id: acct.account_id.clone(),
        settlement_id: "opp-1".into(),
        pair_id: None,
        symbol: "SOL".into(),
        amount_usd: -Usd::from_dollars(6),
        settle_ts_ms: 3_600_000,
    };
    let legs_opp = vec![
        LegPositionAtSettle {
            strategy_instance_id: "strat-long".into(),
            pair_id: "p-long".into(),
            leg_id: "p-long:long".into(),
            signed_qty: SignedQty::from_raw(5 * 100_000_000),
        },
        LegPositionAtSettle {
            strategy_instance_id: "strat-short".into(),
            pair_id: "p-short".into(),
            leg_id: "p-short:short".into(),
            signed_qty: SignedQty::from_raw(-2 * 100_000_000),
        },
    ];
    let (alloc_opp, _, _) =
        Ledger::compute_funding_allocation(&fs_opp, None, rule, &legs_opp, 3_601_000).unwrap();
    assert!(alloc_opp.conserves_exact_amount());
    assert_eq!(alloc_opp.unattributed_amount_usd, Usd::ZERO);
    let share_long = alloc_opp
        .allocations
        .iter()
        .find(|a| a.strategy_instance_id == "strat-long")
        .unwrap()
        .amount_usd;
    let share_short = alloc_opp
        .allocations
        .iter()
        .find(|a| a.strategy_instance_id == "strat-short")
        .unwrap()
        .amount_usd;
    assert_eq!(share_long, -Usd::from_dollars(10));
    assert_eq!(share_short, Usd::from_dollars(4));

    // (B) Rounding residual conservation: 3 equal legs splitting $10.00 (1_000_000_000 raw)
    let fs_round = FundingSettlement {
        environment: acct.environment.clone(),
        venue: Venue::Bulk,
        account_id: acct.account_id.clone(),
        settlement_id: "round-3".into(),
        pair_id: None,
        symbol: "SOL".into(),
        amount_usd: Usd::from_dollars(10),
        settle_ts_ms: 3_600_000,
    };
    let legs_3 = vec![
        LegPositionAtSettle {
            strategy_instance_id: "s1".into(),
            pair_id: "p1".into(),
            leg_id: "l1".into(),
            signed_qty: SignedQty::from_raw(100_000_000),
        },
        LegPositionAtSettle {
            strategy_instance_id: "s2".into(),
            pair_id: "p2".into(),
            leg_id: "l2".into(),
            signed_qty: SignedQty::from_raw(100_000_000),
        },
        LegPositionAtSettle {
            strategy_instance_id: "s3".into(),
            pair_id: "p3".into(),
            leg_id: "l3".into(),
            signed_qty: SignedQty::from_raw(100_000_000),
        },
    ];
    let (alloc_3, _, _) =
        Ledger::compute_funding_allocation(&fs_round, None, rule, &legs_3, 3_601_000).unwrap();
    assert!(alloc_3.conserves_exact_amount());
    assert_eq!(alloc_3.rounding_residual_raw, 1);
    assert_eq!(alloc_3.unattributed_amount_usd, Usd::ZERO);
    let amounts: Vec<i128> = alloc_3.allocations.iter().map(|a| a.amount_usd.raw()).collect();
    assert_eq!(amounts, vec![333_333_334, 333_333_333, 333_333_333]);

    // (C) External unattributed position reported on exchange voucher (+5 exchange vs +3 strategy) -> $6 strategy + $4 unattributed
    let voucher_ext = FundingVoucher {
        settlement_id: "ext-1".into(),
        currency: "USDC".into(),
        funding_rate: None,
        exchange_position_qty: Some(SignedQty::from_raw(5 * 100_000_000)),
        raw_voucher_json: json!({"szi":"5","usdc":"10"}).to_string(),
    };
    let (alloc_ext, _, _) = Ledger::compute_funding_allocation(
        &fs_round,
        Some(&voucher_ext),
        rule,
        &[LegPositionAtSettle {
            strategy_instance_id: "s1".into(),
            pair_id: "p1".into(),
            leg_id: "l1".into(),
            signed_qty: SignedQty::from_raw(3 * 100_000_000),
        }],
        3_601_000,
    )
    .unwrap();
    assert!(alloc_ext.conserves_exact_amount());
    assert_eq!(alloc_ext.allocations[0].amount_usd, Usd::from_dollars(6));
    assert_eq!(alloc_ext.unattributed_amount_usd, Usd::from_dollars(4));

    // (D) Zero-net opposing positions (+3 and -3) with unexpected $2 settlement -> full $2 unattributed
    let fs_zero_net = FundingSettlement {
        environment: acct.environment.clone(),
        venue: Venue::Bulk,
        account_id: acct.account_id.clone(),
        settlement_id: "zero-net".into(),
        pair_id: None,
        symbol: "SOL".into(),
        amount_usd: Usd::from_dollars(2),
        settle_ts_ms: 3_600_000,
    };
    let (alloc_zn, _, _) = Ledger::compute_funding_allocation(
        &fs_zero_net,
        None,
        rule,
        &[
            LegPositionAtSettle {
                strategy_instance_id: "s1".into(),
                pair_id: "p1".into(),
                leg_id: "l1".into(),
                signed_qty: SignedQty::from_raw(3 * 100_000_000),
            },
            LegPositionAtSettle {
                strategy_instance_id: "s2".into(),
                pair_id: "p2".into(),
                leg_id: "l2".into(),
                signed_qty: SignedQty::from_raw(-3 * 100_000_000),
            },
        ],
        3_601_000,
    )
    .unwrap();
    assert!(alloc_zn.conserves_exact_amount());
    assert!(alloc_zn.allocations.is_empty());
    assert_eq!(alloc_zn.unattributed_amount_usd, Usd::from_dollars(2));

    // (E) Pre- & post-settlement adjustments: late-arriving funding settlement reconstructs exact
    // positions strictly at `settle_ts_ms = 3_600_000` (ignoring post-settlement scale-in & close!)
    let storage = Storage::open_in_memory().unwrap();
    let mut cfg = EngineConfig::default();
    cfg.execution_env = ExecutionEnvironment::OfflineSim;
    let mut engine = TradingEngine::recover(cfg, storage, Box::new(NoopStrategy::new("s-adj")), 1_000).unwrap();

    // Before settlement: strat-a holds +3, strat-b holds +2
    seed_pair_with_fill(&mut engine, &acct, "strat-a", "pa", "pa:long", "fa-pre", Side::Buy, 3, 100, FeeStatus::ConfirmedZero, "USD", 1_000);
    seed_pair_with_fill(&mut engine, &acct, "strat-b", "pb", "pb:long", "fb-pre", Side::Buy, 2, 100, FeeStatus::ConfirmedZero, "USD", 2_000);
    // AFTER settlement (3_600_000): strat-a scales in +7 (now 10), strat-b closes -2 (now 0!)
    seed_pair_with_fill(&mut engine, &acct, "strat-a", "pa", "pa:long", "fa-post", Side::Buy, 7, 105, FeeStatus::ConfirmedZero, "USD", 3_600_001);
    seed_pair_with_fill(&mut engine, &acct, "strat-b", "pb", "pb:long", "fb-post", Side::Sell, 2, 105, FeeStatus::ConfirmedZero, "USD", 3_600_500);

    // Late settlement for 3_600_000 arrives at 3_605_000
    engine
        .ingest_funding_settlement_with_voucher(
            FundingSettlement {
                environment: acct.environment.clone(),
                venue: Venue::Bulk,
                account_id: acct.account_id.clone(),
                settlement_id: "late-settle".into(),
                pair_id: None,
                symbol: "SOL".into(),
                amount_usd: Usd::from_dollars(10),
                settle_ts_ms: 3_600_000,
            },
            None,
            3_605_000,
        )
        .unwrap();

    let sub_a = engine.strategy_instance_subledger("strat-a", 3_605_000);
    let sub_b = engine.strategy_instance_subledger("strat-b", 3_605_000);
    assert_eq!(sub_a.settled_funding, Usd::from_dollars(6), "post-settlement scale-in must not distort funding");
    assert_eq!(sub_b.settled_funding, Usd::from_dollars(4), "post-settlement close must still receive pre-settlement funding");
}

/// Verify atomic commit rollback on DB fault (raw event + journal + watermark roll back together),
/// out-of-order fill replay determinism, raw voucher decoding across Bulk/Lighter/EntropyHl,
/// and v1 -> v2 SQLite copy migration!
#[test]
fn step2_atomic_commit_fault_rollback_out_of_order_vouchers_and_v1_to_v2_migration() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("atomic_fault.db");
    let fault_hook = Arc::new(StorageFaultHook::new());
    let acct = AccountKey::new("offline_sim", Venue::Bulk, "acct-atomic").unwrap();
    let t0 = 1_700_000_000_000i64;

    let gw = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO));
    gw.set_account_id(Some("acct-atomic"));
    gw.push_funding_settlement(FundingSettlement {
        environment: acct.environment.clone(),
        venue: Venue::Bulk,
        account_id: acct.account_id.clone(),
        settlement_id: "atomic-f-1".into(),
        pair_id: None,
        symbol: "SOL".into(),
        amount_usd: Usd::from_dollars(10),
        settle_ts_ms: t0 + 3_600_000,
    });

    let storage = Storage::open_file_with_hook(&db_path, fault_hook.clone()).unwrap();
    let mut cfg = EngineConfig::default();
    cfg.execution_env = ExecutionEnvironment::OfflineSim;
    let mut engine = TradingEngine::recover(cfg, storage, Box::new(NoopStrategy::new("s-atom")), t0).unwrap();
    engine.register_gateway_for_account(acct.clone(), gw.clone()).unwrap();
    seed_pair_with_fill(&mut engine, &acct, "s-atom", "p1", "p1:long", "f1", Side::Buy, 1, 100, FeeStatus::ConfirmedZero, "USD", t0 + 100);

    // Inject DB commit failure -> atomic batch MUST roll back raw funding, allocation, ledger/sub-ledger entries, AND watermark!
    fault_hook.fail_next(1);
    let err = engine.backfill_funding_settlements_for_account(&acct, 100, t0 + 3_601_000);
    assert!(err.is_err());
    assert!(engine.ledger.funding_watermark_for_account(&acct).is_none());
    assert!(engine.oms.storage().funding_allocations().unwrap().is_empty());
    assert!(engine.oms.storage().account_ledger_entries().unwrap().is_empty());

    // Retry cleanly -> commits raw funding, allocation, journal entries, AND watermark in ONE tx!
    let n = engine
        .backfill_funding_settlements_for_account(&acct, 100, t0 + 3_602_000)
        .unwrap();
    assert_eq!(n, 1);
    assert!(engine.ledger.funding_watermark_for_account(&acct).is_some());
    assert_eq!(engine.oms.storage().funding_allocations().unwrap().len(), 1);
    assert_eq!(engine.oms.storage().account_ledger_entries().unwrap().len(), 1);

    // Out-of-order fills (t=2000 ingested BEFORE t=500) produce exact same FIFO PnL
    seed_pair_with_fill(&mut engine, &acct, "s-ooo", "p-ooo", "p-ooo:long", "ooo-sell", Side::Sell, 1, 120, FeeStatus::ConfirmedZero, "USD", t0 + 2_000);
    seed_pair_with_fill(&mut engine, &acct, "s-ooo", "p-ooo", "p-ooo:long", "ooo-buy", Side::Buy, 1, 100, FeeStatus::ConfirmedZero, "USD", t0 + 500);
    let sub_ooo = engine.strategy_instance_subledger("s-ooo", t0 + 3_000);
    assert_eq!(sub_ooo.realized_trade_pnl, Usd::from_dollars(20));

    // Verify raw voucher decoders preserve currency, rate, position, and raw JSON across venues
    let bulk_page = decode_bulk_funding_page(
        &json!({
            "user": "bulk-user",
            "data": [{
                "id": "b1",
                "symbol": "SOL-USD",
                "payment": "3.25",
                "currency": "USDC",
                "fundingRate": "0.0002",
                "positionSize": "10",
                "timestamp": 1700003600000i64
            }],
            "hasMore": false,
            "nextCursor": "c1"
        }),
        "bulk-user",
        1700000000000,
    )
    .unwrap();
    assert_eq!(bulk_page.vouchers.len(), 1);
    assert_eq!(bulk_page.vouchers[0].currency, "USDC");
    assert_eq!(bulk_page.vouchers[0].exchange_position_qty, Some(SignedQty::from_raw(10 * 100_000_000)));
    assert!(bulk_page.vouchers[0].raw_voucher_json.contains("\"payment\":\"3.25\""));

    let mut lt_mkts = FxHashMap::default();
    lt_mkts.insert("2".to_string(), "SOL".to_string());
    let lt_page = decode_lighter_funding_page(
        &json!({
            "account_index": 7,
            "position_fundings": [{
                "funding_id": "lf1",
                "market_id": "2",
                "change": "-1.50",
                "position_size": "4",
                "position_side": "short",
                "rate": "-0.0005",
                "timestamp": 1700003600i64
            }],
            "has_more": false,
            "next_cursor": "nc1"
        }),
        7,
        &lt_mkts,
        1700000000000,
    )
    .unwrap();
    assert_eq!(lt_page.vouchers.len(), 1);
    assert_eq!(lt_page.vouchers[0].exchange_position_qty, Some(SignedQty::from_raw(-4 * 100_000_000)));
    assert!(lt_page.vouchers[0].raw_voucher_json.contains("\"funding_id\":\"lf1\""));

    let ent_page = decode_entropy_funding_page(
        &json!([{
            "time": 1700003600000i64,
            "hash": "0xabc",
            "delta": {
                "coin": "SOL",
                "usdc": "4.20",
                "szi": "-2.5",
                "fundingRate": "0.0003"
            }
        }]),
        "0x1111111111111111111111111111111111111111",
        1700000000000,
    )
    .unwrap();
    assert_eq!(ent_page.vouchers.len(), 1);
    assert_eq!(ent_page.vouchers[0].currency, "USDC");
    assert_eq!(ent_page.vouchers[0].exchange_position_qty, Some(SignedQty::from_raw(-250_000_000)));
    assert!(ent_page.vouchers[0].raw_voucher_json.contains("\"hash\":\"0xabc\""));

    // Verify v1 -> v2 copy migration leaves source v1 DB untouched and creates v2 tables
    let v1_src = dir.path().join("v1_source.db");
    let v2_copy = dir.path().join("v2_copy.db");
    {
        let conn = rusqlite::Connection::open(&v1_src).unwrap();
        conn.execute_batch(
            "CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, name TEXT NOT NULL, applied_ms INTEGER NOT NULL, details TEXT NOT NULL);
             INSERT INTO schema_migrations VALUES (1, 'account_strategy_ownership_v1', 100, 'init');
             PRAGMA user_version = 1;",
        )
        .unwrap();
    }
    let src_bytes_before = std::fs::read(&v1_src).unwrap();
    let rep = Storage::migrate_sqlite_copy(&v1_src, &v2_copy, &MigrationOptions::default()).unwrap();
    assert_eq!(rep.from_version, 1);
    assert_eq!(rep.to_version, CURRENT_SCHEMA_VERSION);
    assert_eq!(std::fs::read(&v1_src).unwrap(), src_bytes_before);
    let migrated = Storage::open_file(&v2_copy).unwrap();
    assert_eq!(migrated.schema_version().unwrap(), CURRENT_SCHEMA_VERSION);
    assert!(migrated.funding_allocations().unwrap().is_empty());
}

/// Verify 4-dimension per-account reconciliation (positions, balances, open orders, cashflows):
/// an unexplained discrepancy on Account A restricts ONLY Account A from adding new risk,
/// keeps cancel & reduce-only paths allowed on Account A, and leaves Account B (same venue!) unblocked!
#[test]
fn step2_account_scoped_reconcile_restricts_affected_account_preserves_cancel_reduce_and_unrelated_account() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("step2_reconcile.db");
    let t0 = 1_700_000_000_000i64;

    let acct_a = AccountKey::new("offline_sim", Venue::Bulk, "acct-a").unwrap();
    let acct_b = AccountKey::new("offline_sim", Venue::Bulk, "acct-b").unwrap();
    let acct_hedge = AccountKey::new("offline_sim", Venue::Lighter, "acct-lt").unwrap();

    let gw_a = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO));
    gw_a.set_account_id(Some("acct-a"));
    gw_a.set_time(t0);
    // Unexplained -$500 balance drop vs $10,000 initial balance + untracked foreign open order!
    gw_a.set_margin(Usd::from_dollars(9_500), Usd::from_dollars(9_000));
    gw_a.with_faults(|f| {
        f.push_snapshot(SnapshotFault::ForeignOpenOrder(SnapshotOpenOrder {
            exchange_order_id: "foreign-oid-a".into(),
            client_order_id: None,
            symbol: "SOL".into(),
            side: Side::Buy,
            remaining_qty: Qty::from_int(1).unwrap(),
        }));
    });

    let gw_b = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO));
    gw_b.set_account_id(Some("acct-b"));
    gw_b.set_time(t0);
    gw_b.set_margin(Usd::from_dollars(10_000), Usd::from_dollars(9_000));

    let gw_lt = Arc::new(SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO));
    gw_lt.set_account_id(Some("acct-lt"));
    gw_lt.set_time(t0);
    gw_lt.set_margin(Usd::from_dollars(10_000), Usd::from_dollars(9_000));

    let storage = Storage::open_file(&db_path).unwrap();
    let mut cfg = EngineConfig::default();
    cfg.execution_env = ExecutionEnvironment::OfflineSim;
    let mut engine = TradingEngine::recover(cfg, storage, Box::new(NoopStrategy::new("strat-rec")), t0).unwrap();
    engine.register_gateway_for_account(acct_a.clone(), gw_a.clone()).unwrap();
    engine.register_gateway_for_account(acct_b.clone(), gw_b.clone()).unwrap();
    engine.register_gateway_for_account(acct_hedge.clone(), gw_lt.clone()).unwrap();

    engine.set_account_initial_balance(acct_a.clone(), "USD", Usd::from_dollars(10_000));
    engine.set_account_initial_balance(acct_b.clone(), "USD", Usd::from_dollars(10_000));

    // Seed fresh books on both venues
    engine.on_event(CoreEvent::Book(mk_book(Venue::Bulk, "SOL", 100.0, 100.1, t0, 1))).unwrap();
    engine.on_event(CoreEvent::Book(mk_book(Venue::Lighter, "SOL", 100.0, 100.1, t0, 1))).unwrap();

    // Run reconciliation across all accounts
    engine.reconcile_snapshots(t0).unwrap();

    let rep_a = engine.account_reconcile_report(&acct_a).expect("report A");
    assert!(!rep_a.is_clean);
    assert!(rep_a.new_risk_restricted);
    assert!(rep_a.cancel_and_reduce_allowed);
    assert!(
        rep_a
            .discrepancies
            .iter()
            .any(|d| matches!(d, AccountDiscrepancy::BalanceMismatch { currency, .. } if currency == "USD")),
        "expected BalanceMismatch on Account A: {:?}",
        rep_a.discrepancies
    );
    assert!(
        rep_a
            .discrepancies
            .iter()
            .any(|d| matches!(d, AccountDiscrepancy::UntrackedOpenOrder { exchange_order_id, .. } if exchange_order_id == "foreign-oid-a")),
        "expected UntrackedOpenOrder on Account A: {:?}",
        rep_a.discrepancies
    );

    let rep_b = engine.account_reconcile_report(&acct_b).expect("report B");
    assert!(rep_b.is_clean);
    assert!(!rep_b.new_risk_restricted);

    // Build intents targeting Account A vs Account B
    let open_intent = StrategyIntent::OpenPair {
        pair_id: "pair-new".into(),
        symbol: "SOL".into(),
        category: AssetCategory::Crypto,
        long_venue: Venue::Bulk,
        short_venue: Venue::Lighter,
        maker_venue: Venue::Bulk,
        maker_side: Side::Buy,
        taker_venue: Venue::Lighter,
        taker_side: Side::Sell,
        mode: PairExecutionMode::MakerTaker,
        qty: Qty::from_int(1).unwrap(),
        maker_limit_px: Price::from_int(100).unwrap(),
        taker_limit_px: Price::from_int(100).unwrap(),
        target_notional: Usd::from_dollars(100),
        entry_basis_bps: Bps::ZERO,
        reason: "test".into(),
    };

    // Account A: OpenPair MUST be vetoed!
    let dec_a_open = engine.risk.check_intent_for_accounts(
        &open_intent,
        Some(&acct_a),
        Some(&acct_hedge),
        &engine.oms,
        &engine.market,
        t0,
    );
    assert!(
        matches!(dec_a_open, RiskDecision::Veto(ref r) if r.contains("account_reconcile_restricted")),
        "Account A must be restricted from adding new risk, got {dec_a_open:?}"
    );

    // Account A: CancelOrder, ClosePair, ReduceLeg MUST remain ALLOWED!
    for reducing in [
        StrategyIntent::CancelOrder {
            venue: Venue::Bulk,
            client_order_id: "cid-any".into(),
            reason: "cancel".into(),
        },
        StrategyIntent::ClosePair {
            pair_id: "pair-existing".into(),
            urgent_ioc: true,
            reason: "reduce".into(),
        },
        StrategyIntent::ReduceLeg {
            pair_id: "pair-existing".into(),
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            side: Side::Sell,
            qty: Qty::from_int(1).unwrap(),
            urgent_ioc: true,
            reason: "reduce_leg".into(),
        },
    ] {
        assert_eq!(
            engine.risk.check_intent_for_accounts(
                &reducing,
                Some(&acct_a),
                Some(&acct_hedge),
                &engine.oms,
                &engine.market,
                t0,
            ),
            RiskDecision::Allow,
            "cancel/reduce path must stay allowed on restricted Account A"
        );
    }

    // Account B on the SAME venue: OpenPair MUST remain ALLOWED!
    let dec_b_open = engine.risk.check_intent_for_accounts(
        &open_intent,
        Some(&acct_b),
        Some(&acct_hedge),
        &engine.oms,
        &engine.market,
        t0,
    );
    assert_eq!(
        dec_b_open,
        RiskDecision::Allow,
        "unrelated Account B on the same venue must NOT be blocked by Account A discrepancy"
    );

    // Persisted report survives restart
    assert_eq!(engine.oms.storage().account_reconcile_reports().unwrap().len(), 3);
}

/// R02 Reproduction Test:
/// Exact mirror of `step2_acceptance_two_strategies_same_direction_3_and_2_funding_10_restart_idempotent`
/// except funding ($10) arrives BEFORE the pre-settlement fills (3 and 2) are backfilled.
#[test]
fn r02_funding_before_late_fills_reallocates_and_matches_normal_order() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("r02_late_fills.db");
    let t0 = 1_700_000_000_000i64;
    let settle_ts = t0 + 3_600_000;

    let shared_acct = AccountKey::new("offline_sim", Venue::Bulk, "acct-shared").unwrap();
    let gw = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_int(4)));
    gw.set_account_id(Some("acct-shared"));
    gw.set_time(settle_ts);

    let raw_voucher = json!({
        "id": "fund-10usd",
        "symbol": "SOL",
        "payment": "10.0",
        "currency": "USD",
        "fundingRate": "-0.01",
        "positionSize": "5",
        "timestamp": settle_ts
    });
    let fs = FundingSettlement {
        environment: shared_acct.environment.clone(),
        venue: Venue::Bulk,
        account_id: shared_acct.account_id.clone(),
        settlement_id: "fund-10usd".into(),
        pair_id: None,
        symbol: "SOL".into(),
        amount_usd: Usd::from_dollars(10),
        settle_ts_ms: settle_ts,
    };
    let voucher = FundingVoucher {
        settlement_id: "fund-10usd".into(),
        currency: "USD".into(),
        funding_rate: Rate::from_f64_lossy(-0.01),
        exchange_position_qty: Some(SignedQty::from_raw(5 * 100_000_000)),
        raw_voucher_json: raw_voucher.to_string(),
    };
    gw.push_funding_settlement_with_voucher(fs, voucher);

    {
        let storage = Storage::open_file(&db_path).unwrap();
        let mut cfg = EngineConfig::default();
        cfg.execution_env = ExecutionEnvironment::OfflineSim;
        let mut engine = TradingEngine::recover(
            cfg,
            storage,
            Box::new(NoopStrategy::new("strat-alpha")),
            t0,
        )
        .unwrap();
        engine
            .register_gateway_for_account(shared_acct.clone(), gw.clone())
            .unwrap();

        // 1. Funding settlement arrives FIRST before fills are ingested!
        let ingested = engine
            .backfill_funding_settlements_for_account(&shared_acct, 100, settle_ts + 1_000)
            .unwrap();
        assert_eq!(ingested, 1);

        // Initially unattributed = $10, General Ledger = $10
        let alloc_initial = engine
            .ledger
            .funding_allocation_for_account(&shared_acct, "fund-10usd")
            .unwrap();
        assert_eq!(alloc_initial.unattributed_amount_usd, Usd::from_dollars(10));
        assert!(alloc_initial.conserves_exact_amount());

        // 2. Late pre-settlement fills arrive: Strategy Alpha = 3, Strategy Beta = 2
        seed_pair_with_fill(
            &mut engine,
            &shared_acct,
            "strat-alpha",
            "pair-alpha",
            "pair-alpha:long:bulk",
            "fill-a-1",
            Side::Buy,
            3,
            100,
            FeeStatus::ConfirmedZero,
            "USD",
            t0 + 1_000,
        );
        seed_pair_with_fill(
            &mut engine,
            &shared_acct,
            "strat-beta",
            "pair-beta",
            "pair-beta:long:bulk",
            "fill-b-1",
            Side::Buy,
            2,
            100,
            FeeStatus::ConfirmedZero,
            "USD",
            t0 + 2_000,
        );

        // 3. Post-settlement fill MUST NOT alter the historical funding allocation!
        seed_pair_with_fill(
            &mut engine,
            &shared_acct,
            "strat-alpha",
            "pair-alpha",
            "pair-alpha:long:bulk",
            "fill-a-post",
            Side::Buy,
            7,
            105,
            FeeStatus::ConfirmedZero,
            "USD",
            settle_ts + 500,
        );

        // 4. Re-pull funding on same account -> must trigger/complete reallocation without double-counting GL!
        let re_ingested = engine
            .backfill_funding_settlements_for_account(&shared_acct, 100, settle_ts + 2_000)
            .unwrap();
        assert_eq!(re_ingested, 0, "duplicate settlement must never add new GL income");

        let gl = engine.ledger.account_currency_summaries(&shared_acct);
        assert_eq!(gl[0].settled_funding, Usd::from_dollars(10));
        let sub_a = engine.strategy_instance_subledger("strat-alpha", settle_ts + 2_000);
        let sub_b = engine.strategy_instance_subledger("strat-beta", settle_ts + 2_000);
        assert_eq!(sub_a.settled_funding, Usd::from_dollars(6));
        assert_eq!(sub_b.settled_funding, Usd::from_dollars(4));

        let alloc = engine
            .ledger
            .funding_allocation_for_account(&shared_acct, "fund-10usd")
            .unwrap();
        assert!(alloc.conserves_exact_amount());
        assert_eq!(alloc.unattributed_amount_usd, Usd::ZERO);
        assert_eq!(alloc.revision, 2);

        // Verify revision audit trail and resolved unattributed queue
        let revs = engine.oms.storage().funding_allocation_revisions().unwrap();
        assert_eq!(revs.len(), 1);
        assert_eq!(revs[0].revision, 2);
        assert_eq!(revs[0].prev_unattributed_usd, Usd::from_dollars(10));
        assert_eq!(revs[0].new_unattributed_usd, Usd::ZERO);
        assert_eq!(revs[0].leg_deltas.len(), 2);
        let unattr = engine.oms.storage().unattributed_records().unwrap();
        assert!(unattr.iter().all(|u| u.status == "resolved"));
    }
}

/// R02 Comprehensive Acceptance Test:
/// Covers single-leg late arrival, attribution correction, restart continuation of persisted
/// pending reallocation tasks, and offline copy-safe historical funding audit & repair (idempotent).
#[test]
fn r02_single_leg_late_attribution_fix_restart_continuation_and_offline_copy_repair() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("r02_scenarios.db");
    let t0 = 1_700_000_000_000i64;
    let settle_ts = t0 + 3_600_000;
    let acct = AccountKey::new("offline_sim", Venue::Bulk, "acct-shared").unwrap();

    let fs = FundingSettlement {
        environment: acct.environment.clone(),
        venue: Venue::Bulk,
        account_id: acct.account_id.clone(),
        settlement_id: "fund-r02-multi".into(),
        pair_id: None,
        symbol: "SOL".into(),
        amount_usd: Usd::from_dollars(10),
        settle_ts_ms: settle_ts,
    };
    let voucher = FundingVoucher {
        settlement_id: "fund-r02-multi".into(),
        currency: "USD".into(),
        funding_rate: Rate::from_f64_lossy(-0.01),
        exchange_position_qty: Some(SignedQty::from_raw(5 * 100_000_000)),
        raw_voucher_json: json!({"id":"fund-r02-multi","payment":"10","positionSize":"5"}).to_string(),
    };

    // Scenario A: Only Strategy A's fill (3) is present when funding ($10, exch_pos=5) arrives;
    // Strategy B's fill (2) arrives late -> crashes/restarts BEFORE explicit tick -> recover() resumes!
    {
        let storage = Storage::open_file(&db_path).unwrap();
        let mut cfg = EngineConfig::default();
        cfg.execution_env = ExecutionEnvironment::OfflineSim;
        let mut engine =
            TradingEngine::recover(cfg, storage, Box::new(NoopStrategy::new("strat-alpha")), t0)
                .unwrap();

        seed_pair_with_fill(
            &mut engine,
            &acct,
            "strat-alpha",
            "pair-alpha",
            "pair-alpha:long:bulk",
            "f-alpha",
            Side::Buy,
            3,
            100,
            FeeStatus::ConfirmedZero,
            "USD",
            t0 + 1_000,
        );

        engine
            .ingest_funding_settlement_with_voucher(fs.clone(), Some(voucher.clone()), settle_ts + 100)
            .unwrap();
        // With only A (3/5), A gets $6, unattributed holds $4!
        let alloc1 = engine
            .ledger
            .funding_allocation_for_account(&acct, "fund-r02-multi")
            .unwrap();
        assert_eq!(alloc1.unattributed_amount_usd, Usd::from_dollars(4));
        assert_eq!(
            engine
                .strategy_instance_subledger("strat-alpha", settle_ts + 100)
                .settled_funding,
            Usd::from_dollars(6)
        );

        // Now B's late fill (2) arrives directly into ledger (wrongly attributed to strat-wrong first!)
        // and engine immediately crashes BEFORE running process_pending_funding_reallocations!
        seed_pair_with_fill(
            &mut engine,
            &acct,
            "strat-wrong",
            "pair-beta",
            "pair-beta:long:bulk",
            "f-beta",
            Side::Buy,
            2,
            100,
            FeeStatus::ConfirmedZero,
            "USD",
            t0 + 2_000,
        );
        assert_eq!(
            engine.oms.storage().pending_funding_reallocations().unwrap().len(),
            1,
            "late fill must durably enqueue pending funding reallocation"
        );
    }

    // Restart: TradingEngine::recover MUST automatically process the persisted pending task!
    {
        let storage = Storage::open_file(&db_path).unwrap();
        let mut cfg = EngineConfig::default();
        cfg.execution_env = ExecutionEnvironment::OfflineSim;
        let mut engine = TradingEngine::recover(
            cfg,
            storage,
            Box::new(NoopStrategy::new("strat-alpha")),
            settle_ts + 5_000,
        )
        .unwrap();

        assert!(engine.oms.storage().pending_funding_reallocations().unwrap().is_empty());
        assert_eq!(
            engine
                .strategy_instance_subledger("strat-alpha", settle_ts + 5_000)
                .settled_funding,
            Usd::from_dollars(6)
        );
        assert_eq!(
            engine
                .strategy_instance_subledger("strat-wrong", settle_ts + 5_000)
                .settled_funding,
            Usd::from_dollars(4)
        );
        assert_eq!(
            engine.ledger.account_currency_summaries(&acct)[0].settled_funding,
            Usd::from_dollars(10),
            "reallocation must never duplicate general-ledger revenue"
        );

        // Now correct attribution of `f-beta` from `strat-wrong` -> `strat-beta`!
        let changed = engine
            .ledger
            .update_fill_attribution(
                engine.oms.storage_mut(),
                &acct,
                "f-beta",
                FillAttribution {
                    strategy_instance_id: "strat-beta".into(),
                    pair_id: "pair-beta".into(),
                    leg_id: "pair-beta:long:bulk".into(),
                    currency: "USD".into(),
                },
                settle_ts + 6_000,
            )
            .unwrap();
        assert!(changed);
        let revs = engine
            .process_pending_funding_reallocations(settle_ts + 6_100)
            .unwrap();
        assert_eq!(revs.len(), 1);
        assert_eq!(revs[0].revision, 3);
        assert_eq!(
            engine
                .strategy_instance_subledger("strat-wrong", settle_ts + 6_100)
                .settled_funding,
            Usd::ZERO
        );
        assert_eq!(
            engine
                .strategy_instance_subledger("strat-beta", settle_ts + 6_100)
                .settled_funding,
            Usd::from_dollars(4)
        );
        assert_eq!(
            engine
                .strategy_instance_subledger("strat-alpha", settle_ts + 6_100)
                .settled_funding,
            Usd::from_dollars(6)
        );
        assert_eq!(
            engine.ledger.account_currency_summaries(&acct)[0].settled_funding,
            Usd::from_dollars(10)
        );
    }

    // Scenario B: Offline copy repair on a DB with a stale/unallocated settlement
    let broken_src = dir.path().join("broken_funding_src.db");
    let repaired_copy = dir.path().join("repaired_funding_copy.db");
    let repaired_copy_2 = dir.path().join("repaired_funding_copy_2.db");
    {
        let storage = Storage::open_file(&broken_src).unwrap();
        let mut cfg = EngineConfig::default();
        cfg.execution_env = ExecutionEnvironment::OfflineSim;
        let mut engine =
            TradingEngine::recover(cfg, storage, Box::new(NoopStrategy::new("strat-alpha")), t0)
                .unwrap();
        // Settlement arrives first -> $10 unattributed; fills arrive directly without running reallocation
        engine
            .ingest_funding_settlement_with_voucher(fs, Some(voucher), settle_ts + 100)
            .unwrap();
        seed_pair_with_fill(
            &mut engine,
            &acct,
            "strat-alpha",
            "pair-alpha",
            "pair-alpha:long:bulk",
            "rep-a",
            Side::Buy,
            3,
            100,
            FeeStatus::ConfirmedZero,
            "USD",
            t0 + 1_000,
        );
        seed_pair_with_fill(
            &mut engine,
            &acct,
            "strat-beta",
            "pair-beta",
            "pair-beta:long:bulk",
            "rep-b",
            Side::Buy,
            2,
            100,
            FeeStatus::ConfirmedZero,
            "USD",
            t0 + 2_000,
        );
    }
    let src_bytes_before = std::fs::read(&broken_src).unwrap();

    // Run offline repair on copy 1
    let rep1 = TradingEngine::repair_funding_allocations_on_copy(
        &broken_src,
        &repaired_copy,
        settle_ts + 9_000,
    )
    .unwrap();
    assert_eq!(std::fs::read(&broken_src).unwrap(), src_bytes_before, "source DB must stay untouched");
    assert_eq!(rep1.total_settlements_checked, 1);
    assert_eq!(rep1.settlements_revised, 1);
    assert_eq!(rep1.total_raw_funding_usd, Usd::from_dollars(10));
    assert_eq!(rep1.total_unattributed_before_usd, Usd::from_dollars(10));
    assert_eq!(rep1.total_unattributed_after_usd, Usd::ZERO);

    // Re-running offline repair on already-repaired copy MUST be an idempotent 0-diff no-op!
    let rep2 = TradingEngine::repair_funding_allocations_on_copy(
        &repaired_copy,
        &repaired_copy_2,
        settle_ts + 10_000,
    )
    .unwrap();
    assert_eq!(rep2.settlements_revised, 0);
    assert_eq!(rep2.total_raw_funding_usd, Usd::from_dollars(10));
    assert_eq!(rep2.total_unattributed_after_usd, Usd::ZERO);
}

/// R03 Reproduction Test (before fix):
/// Initial balance $10,000 persisted -> restart -> actual equity drops to $9,500 with no trades/transfers.
/// Must still detect BalanceMismatch of -$500 after restart (never lost or overwritten on restart!).
#[test]
fn r03_repro_balance_baseline_persists_across_restart_and_detects_minus_500() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("r03_restart_balance.db");
    let t0 = 1_700_000_000_000i64;
    let acct_a = AccountKey::new("offline_sim", Venue::Bulk, "acct-a").unwrap();

    let gw_a = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO));
    gw_a.set_account_id(Some("acct-a"));
    gw_a.set_time(t0);
    gw_a.set_margin(Usd::from_dollars(10_000), Usd::from_dollars(9_000));

    // Session 1: establish $10,000 baseline and verify clean reconcile
    {
        let storage = Storage::open_file(&db_path).unwrap();
        let mut cfg = EngineConfig::default();
        cfg.execution_env = ExecutionEnvironment::OfflineSim;
        let mut engine =
            TradingEngine::recover(cfg, storage, Box::new(NoopStrategy::new("strat-r03")), t0)
                .unwrap();
        engine
            .register_gateway_for_account(acct_a.clone(), gw_a.clone())
            .unwrap();
        engine.set_account_initial_balance(acct_a.clone(), "USD", Usd::from_dollars(10_000));
        engine.reconcile_snapshots(t0).unwrap();
        assert!(engine.account_reconcile_report(&acct_a).unwrap().is_clean);
    }

    // Session 2: Restart with actual balance dropped to $9,500 (unexplained -$500!)
    gw_a.set_time(t0 + 5_000);
    gw_a.set_margin(Usd::from_dollars(9_500), Usd::from_dollars(8_500));
    {
        let storage = Storage::open_file(&db_path).unwrap();
        let mut cfg = EngineConfig::default();
        cfg.execution_env = ExecutionEnvironment::OfflineSim;
        let mut engine = TradingEngine::recover(
            cfg,
            storage,
            Box::new(NoopStrategy::new("strat-r03")),
            t0 + 5_000,
        )
        .unwrap();
        engine
            .register_gateway_for_account(acct_a.clone(), gw_a.clone())
            .unwrap();
        engine.reconcile_snapshots(t0 + 5_000).unwrap();
        let rep = engine.account_reconcile_report(&acct_a).unwrap();
        assert!(
            !rep.is_clean,
            "after restart, -$500 unexplained drop MUST NOT report is_clean=true"
        );
        assert!(
            rep.discrepancies.iter().any(|d| matches!(
                d,
                AccountDiscrepancy::BalanceMismatch { currency, diff, .. }
                if currency == "USD" && *diff == -Usd::from_dollars(500)
            )),
            "expected -$500 BalanceMismatch after restart, got {:?}",
            rep.discrepancies
        );
        assert_eq!(rep.balance_status, BalanceReconcileStatus::Mismatch);
        assert!(rep.new_risk_restricted);
        assert!(rep.cancel_and_reduce_allowed);
    }
}

/// R03 Acceptance:
/// - Gateway bootstrap persists `(AccountKey, currency)` baseline with exact cutoff timestamp;
///   pre-cutoff historical fills/funding are NOT double-counted, while post-cutoff funding IS added.
/// - Re-bootstrapping after restart NEVER overwrites the persisted baseline or masks a -$500 drop.
/// - Missing baseline under `production_aligned` / `enforce_balance_reconciliation = true` fails closed
///   as `MissingBalanceBaseline` / `Incomplete` (restricting new risk, preserving cancel/reduce).
#[test]
fn r03_persisted_cutoff_baseline_avoids_double_counting_and_missing_baseline_fails_closed() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("r03_cutoff_and_missing_baseline.db");
    let t0 = 1_700_000_000_000i64;
    let acct_a = AccountKey::new("offline_sim", Venue::Bulk, "acct-a").unwrap();
    let acct_missing = AccountKey::new("offline_sim", Venue::Lighter, "acct-no-bl").unwrap();

    let gw_a = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO));
    gw_a.set_account_id(Some("acct-a"));
    gw_a.set_time(t0);
    gw_a.set_margin(Usd::from_dollars(10_000), Usd::from_dollars(9_000));

    let gw_missing = Arc::new(SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO));
    gw_missing.set_account_id(Some("acct-no-bl"));
    gw_missing.set_time(t0);
    gw_missing.set_margin(Usd::from_dollars(5_000), Usd::from_dollars(4_500));

    // Session 1: pre-cutoff historical funding (+$200 at t0 - 10_000) is ALREADY reflected in
    // the $10,000 opening equity captured at t0. Post-cutoff funding (+$100 at t0 + 1_000) is added.
    {
        let storage = Storage::open_file(&db_path).unwrap();
        let mut cfg = EngineConfig::production_aligned();
        cfg.execution_env = ExecutionEnvironment::OfflineSim;
        cfg.enforce_balance_reconciliation = true;
        let mut engine =
            TradingEngine::recover(cfg, storage, Box::new(NoopStrategy::new("strat-r03")), t0)
                .unwrap();
        engine
            .register_gateway_for_account(acct_a.clone(), gw_a.clone())
            .unwrap();
        engine
            .register_gateway_for_account(acct_missing.clone(), gw_missing.clone())
            .unwrap();

        // Pre-cutoff historical funding (+$200 at t0 - 10_000)
        engine
            .on_event(CoreEvent::FundingSettlement(FundingSettlement {
                environment: acct_a.environment.clone(),
                venue: Venue::Bulk,
                account_id: acct_a.account_id.clone(),
                settlement_id: "fs-pre-cutoff".into(),
                pair_id: None,
                symbol: "SOL".into(),
                amount_usd: Usd::from_dollars(200),
                settle_ts_ms: t0 - 10_000,
            }))
            .unwrap();

        // Bootstrap baseline ONLY for acct_a at t0 (equity=$10,000, cutoff=t0)
        assert!(engine
            .bootstrap_account_balance_baselines_from_gateway(&acct_a, t0)
            .unwrap());
        // Calling bootstrap again is a strict no-op (never overwrites!)
        assert!(!engine
            .bootstrap_account_balance_baselines_from_gateway(&acct_a, t0 + 500)
            .unwrap());

        // Post-cutoff funding (+$100 at t0 + 1_000) -> exchange equity becomes $10,100
        engine
            .on_event(CoreEvent::FundingSettlement(FundingSettlement {
                environment: acct_a.environment.clone(),
                venue: Venue::Bulk,
                account_id: acct_a.account_id.clone(),
                settlement_id: "fs-post-cutoff".into(),
                pair_id: None,
                symbol: "SOL".into(),
                amount_usd: Usd::from_dollars(100),
                settle_ts_ms: t0 + 1_000,
            }))
            .unwrap();
        gw_a.set_time(t0 + 2_000);
        gw_a.set_margin(Usd::from_dollars(10_100), Usd::from_dollars(9_100));
        gw_missing.set_time(t0 + 2_000);

        engine.reconcile_snapshots(t0 + 2_000).unwrap();

        // acct_a: $10,000 baseline + $100 post-cutoff delta = $10,100 (pre-cutoff $200 NOT double-counted!)
        let rep_a = engine.account_reconcile_report(&acct_a).unwrap();
        assert!(rep_a.is_clean, "acct_a should be clean: {rep_a:?}");
        assert_eq!(rep_a.balance_status, BalanceReconcileStatus::Verified);
        assert_eq!(rep_a.balance_scope, BalanceReconcileScope::TotalEquityOnly);
        assert_eq!(rep_a.balance_basis, BalanceBasis::EquityWithUnrealized);

        // acct_missing: enforce_balance_reconciliation=true -> MissingBalanceBaseline / Incomplete!
        let rep_m = engine.account_reconcile_report(&acct_missing).unwrap();
        assert!(!rep_m.is_clean);
        assert!(rep_m.new_risk_restricted);
        assert!(rep_m.cancel_and_reduce_allowed);
        assert!(matches!(
            rep_m.balance_status,
            BalanceReconcileStatus::Incomplete { .. }
        ));
        assert!(rep_m
            .discrepancies
            .contains(&AccountDiscrepancy::MissingBalanceBaseline));
    }

    // Session 2: restart with actual equity $9,600 (unexplained -$500 from expected $10,100).
    // Calling bootstrap_account_balance_baselines_from_gateway on restart MUST NOT overwrite
    // the persisted $10,000 baseline with $9,600!
    gw_a.set_time(t0 + 10_000);
    gw_a.set_margin(Usd::from_dollars(9_600), Usd::from_dollars(8_600));
    {
        let storage = Storage::open_file(&db_path).unwrap();
        let mut cfg = EngineConfig::production_aligned();
        cfg.execution_env = ExecutionEnvironment::OfflineSim;
        cfg.enforce_balance_reconciliation = true;
        let mut engine = TradingEngine::recover(
            cfg,
            storage,
            Box::new(NoopStrategy::new("strat-r03")),
            t0 + 10_000,
        )
        .unwrap();
        engine
            .register_gateway_for_account(acct_a.clone(), gw_a.clone())
            .unwrap();
        assert!(
            !engine
                .bootstrap_account_balance_baselines_from_gateway(&acct_a, t0 + 10_000)
                .unwrap(),
            "restart bootstrap must NOT overwrite existing baseline"
        );
        engine.reconcile_snapshots(t0 + 10_000).unwrap();
        let rep = engine.account_reconcile_report(&acct_a).unwrap();
        assert!(!rep.is_clean);
        assert_eq!(rep.balance_status, BalanceReconcileStatus::Mismatch);
        assert!(rep.discrepancies.iter().any(|d| matches!(
            d,
            AccountDiscrepancy::BalanceMismatch {
                currency,
                expected_balance,
                actual_balance,
                diff,
            } if currency == "USD"
                && *expected_balance == Usd::from_dollars(10_100)
                && *actual_balance == Usd::from_dollars(9_600)
                && *diff == -Usd::from_dollars(500)
        )));
    }
}

/// R03 Acceptance:
/// Simulate (1) balance query timeout, (2) missing currency balance, and (3) missing valuation on
/// an open position under `EquityWithUnrealized`.
/// In EVERY case:
/// - Account A report MUST NOT be clean (must report `BalanceReconcileStatus::Incomplete` and exact discrepancy)
/// - Account A new risk is vetoed while cancel/reduce remain allowed
/// - Account B on the same venue stays clean and completely unrestricted!
#[test]
fn r03_query_timeout_missing_currency_and_missing_valuation_isolate_account_a_from_account_b() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("r03_fault_isolation.db");
    let t0 = 1_700_000_000_000i64;
    let acct_a = AccountKey::new("offline_sim", Venue::Bulk, "acct-a").unwrap();
    let acct_b = AccountKey::new("offline_sim", Venue::Bulk, "acct-b").unwrap();
    let acct_hedge = AccountKey::new("offline_sim", Venue::Lighter, "acct-lt").unwrap();

    let gw_a = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO));
    gw_a.set_account_id(Some("acct-a"));
    gw_a.set_time(t0);
    gw_a.set_margin(Usd::from_dollars(10_000), Usd::from_dollars(9_000));
    gw_a.set_balance_scope(BalanceReconcileScope::PerCurrencyBalances);
    gw_a.set_currency_balance("USD", Usd::from_dollars(10_000));
    gw_a.set_currency_balance("USDC", Usd::from_dollars(2_000));

    let gw_b = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO));
    gw_b.set_account_id(Some("acct-b"));
    gw_b.set_time(t0);
    gw_b.set_margin(Usd::from_dollars(10_000), Usd::from_dollars(9_000));
    gw_b.set_balance_scope(BalanceReconcileScope::PerCurrencyBalances);
    gw_b.set_currency_balance("USD", Usd::from_dollars(10_000));

    let gw_lt = Arc::new(SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO));
    gw_lt.set_account_id(Some("acct-lt"));
    gw_lt.set_time(t0);
    gw_lt.set_margin(Usd::from_dollars(10_000), Usd::from_dollars(9_000));
    gw_lt.set_balance_scope(BalanceReconcileScope::PerCurrencyBalances);
    gw_lt.set_currency_balance("USD", Usd::from_dollars(10_000));

    let storage = Storage::open_file(&db_path).unwrap();
    let mut cfg = EngineConfig::production_aligned();
    cfg.execution_env = ExecutionEnvironment::OfflineSim;
    let mut engine =
        TradingEngine::recover(cfg, storage, Box::new(NoopStrategy::new("strat-r03-iso")), t0)
            .unwrap();
    engine
        .register_gateway_for_account(acct_a.clone(), gw_a.clone())
        .unwrap();
    engine
        .register_gateway_for_account(acct_b.clone(), gw_b.clone())
        .unwrap();
    engine
        .register_gateway_for_account(acct_hedge.clone(), gw_lt.clone())
        .unwrap();

    engine.set_account_initial_balance(acct_a.clone(), "USD", Usd::from_dollars(10_000));
    engine.set_account_initial_balance(acct_a.clone(), "USDC", Usd::from_dollars(2_000));
    engine.set_account_initial_balance(acct_b.clone(), "USD", Usd::from_dollars(10_000));
    engine.set_account_initial_balance(acct_hedge.clone(), "USD", Usd::from_dollars(10_000));

    // Seed fresh books for ETH (used by Account B's open intent)
    engine
        .on_event(CoreEvent::Book(mk_book(Venue::Bulk, "ETH", 2000.0, 2001.0, t0, 1)))
        .unwrap();
    engine
        .on_event(CoreEvent::Book(mk_book(Venue::Lighter, "ETH", 2000.0, 2001.0, t0, 1)))
        .unwrap();

    let open_eth = StrategyIntent::OpenPair {
        pair_id: "pair-eth-new".into(),
        symbol: "ETH".into(),
        category: AssetCategory::Crypto,
        long_venue: Venue::Bulk,
        short_venue: Venue::Lighter,
        maker_venue: Venue::Bulk,
        maker_side: Side::Buy,
        taker_venue: Venue::Lighter,
        taker_side: Side::Sell,
        mode: PairExecutionMode::MakerTaker,
        qty: Qty::from_f64_lossy(0.1).unwrap(),
        maker_limit_px: Price::from_int(2000).unwrap(),
        taker_limit_px: Price::from_int(2000).unwrap(),
        target_notional: Usd::from_dollars(200),
        entry_basis_bps: Bps::ZERO,
        reason: "r03-isolation-check".into(),
    };
    let cancel_intent = StrategyIntent::CancelOrder {
        venue: Venue::Bulk,
        client_order_id: "cid-cancel-a".into(),
        reason: "safety".into(),
    };
    let reduce_intent = StrategyIntent::ReduceLeg {
        pair_id: "pair-a-open".into(),
        venue: Venue::Bulk,
        symbol: "SOL".into(),
        side: Side::Sell,
        qty: Qty::from_int(1).unwrap(),
        urgent_ioc: true,
        reason: "reduce".into(),
    };

    // Case 1: Query timeout on Account A's `query_account_balances`
    gw_a.push_balance_query_fault(GatewayError::TimeoutUnknown("balances rpc timeout".into()));
    engine.reconcile_snapshots(t0).unwrap();
    let rep_a1 = engine.account_reconcile_report(&acct_a).unwrap().clone();
    let rep_b1 = engine.account_reconcile_report(&acct_b).unwrap().clone();
    assert!(!rep_a1.is_clean);
    assert!(rep_a1.new_risk_restricted);
    assert!(rep_a1.cancel_and_reduce_allowed);
    assert!(matches!(
        rep_a1.balance_status,
        BalanceReconcileStatus::Incomplete { .. }
    ));
    assert!(rep_a1
        .discrepancies
        .iter()
        .any(|d| matches!(d, AccountDiscrepancy::BalanceQueryFailed { reason } if reason.contains("timeout"))));
    assert!(rep_b1.is_clean && rep_b1.balance_status == BalanceReconcileStatus::Verified);
    assert!(matches!(
        engine.risk.check_intent_for_accounts(&open_eth, Some(&acct_a), Some(&acct_hedge), &engine.oms, &engine.market, t0),
        RiskDecision::Veto(ref r) if r.contains("account_reconcile_restricted")
    ));
    assert_eq!(
        engine.risk.check_intent_for_accounts(&cancel_intent, Some(&acct_a), None, &engine.oms, &engine.market, t0),
        RiskDecision::Allow
    );
    assert_eq!(
        engine.risk.check_intent_for_accounts(&reduce_intent, Some(&acct_a), None, &engine.oms, &engine.market, t0),
        RiskDecision::Allow
    );
    assert_eq!(
        engine.risk.check_intent_for_accounts(&open_eth, Some(&acct_b), Some(&acct_hedge), &engine.oms, &engine.market, t0),
        RiskDecision::Allow,
        "Account B must NOT be blocked when Account A balance query times out"
    );

    // Case 2: Missing currency ("USDC" omitted by Account A's gateway)
    gw_a.remove_currency_balance("USDC");
    gw_a.set_time(t0 + 1_000);
    gw_b.set_time(t0 + 1_000);
    gw_lt.set_time(t0 + 1_000);
    engine.reconcile_snapshots(t0 + 1_000).unwrap();
    let rep_a2 = engine.account_reconcile_report(&acct_a).unwrap().clone();
    let rep_b2 = engine.account_reconcile_report(&acct_b).unwrap().clone();
    assert!(!rep_a2.is_clean);
    assert!(matches!(
        rep_a2.balance_status,
        BalanceReconcileStatus::Incomplete { .. }
    ));
    assert!(rep_a2
        .discrepancies
        .contains(&AccountDiscrepancy::MissingCurrencyBalance {
            currency: "USDC".into()
        }));
    assert!(rep_b2.is_clean);
    assert!(matches!(
        engine.risk.check_intent_for_accounts(&open_eth, Some(&acct_a), Some(&acct_hedge), &engine.oms, &engine.market, t0 + 1_000),
        RiskDecision::Veto(ref r) if r.contains("account_reconcile_restricted")
    ));
    assert_eq!(
        engine.risk.check_intent_for_accounts(&open_eth, Some(&acct_b), Some(&acct_hedge), &engine.oms, &engine.market, t0 + 1_000),
        RiskDecision::Allow,
        "Account B must NOT be blocked when Account A is missing USDC balance"
    );

    // Case 3: Restore USDC, give Account A an open SOL position WITHOUT a SOL book (missing valuation!),
    // reload from SQLite so OMS holds the open position, and verify MissingValuationForBalance on A
    // while Account B remains clean and unrestricted!
    gw_a.set_currency_balance("USDC", Usd::from_dollars(2_000));
    gw_a.set_position("SOL", SignedQty::from_raw(Qty::from_int(1).unwrap().raw()));
    let mut pos_a = PairPosition::new(
        "pair-a-sol".into(),
        "SOL".into(),
        AssetCategory::Crypto,
        Venue::Bulk,
        Venue::Lighter,
        Usd::from_dollars(100),
        Bps::ZERO,
        t0 + 2_000,
    );
    pos_a.strategy_instance_id = "strat-a".into();
    pos_a.long_account = Some(acct_a.clone());
    pos_a.short_account = Some(acct_hedge.clone());
    pos_a.long_qty = Qty::from_int(1).unwrap();
    pos_a.long_notional = Usd::from_dollars(100);
    pos_a.state = PairState::Hedging;
    {
        let mut batch = AtomicWriteBatch::default();
        batch.positions.push(&pos_a);
        engine.oms.storage_mut().commit_batch(&batch).unwrap();
    }
    drop(engine);

    let storage = Storage::open_file(&db_path).unwrap();
    let mut cfg = EngineConfig::production_aligned();
    cfg.execution_env = ExecutionEnvironment::OfflineSim;
    let mut engine = TradingEngine::recover(
        cfg,
        storage,
        Box::new(NoopStrategy::new("strat-r03-iso")),
        t0 + 2_000,
    )
    .unwrap();
    engine
        .register_gateway_for_account(acct_a.clone(), gw_a.clone())
        .unwrap();
    engine
        .register_gateway_for_account(acct_b.clone(), gw_b.clone())
        .unwrap();
    engine
        .register_gateway_for_account(acct_hedge.clone(), gw_lt.clone())
        .unwrap();

    // Refresh ETH books at t0 + 2_000, deliberately leaving SOL unpriced!
    engine
        .on_event(CoreEvent::Book(mk_book(Venue::Bulk, "ETH", 2000.0, 2001.0, t0 + 2_000, 2)))
        .unwrap();
    engine
        .on_event(CoreEvent::Book(mk_book(Venue::Lighter, "ETH", 2000.0, 2001.0, t0 + 2_000, 2)))
        .unwrap();
    gw_a.set_time(t0 + 2_000);
    gw_b.set_time(t0 + 2_000);
    gw_lt.set_time(t0 + 2_000);
    engine.reconcile_snapshots(t0 + 2_000).unwrap();

    let rep_a3 = engine.account_reconcile_report(&acct_a).unwrap().clone();
    let rep_b3 = engine.account_reconcile_report(&acct_b).unwrap().clone();
    assert!(!rep_a3.is_clean);
    assert!(matches!(
        rep_a3.balance_status,
        BalanceReconcileStatus::Incomplete { .. }
    ));
    assert!(
        rep_a3
            .discrepancies
            .contains(&AccountDiscrepancy::MissingValuationForBalance {
                currency: "USD".into()
            }),
        "expected MissingValuationForBalance on Account A: {:?}",
        rep_a3.discrepancies
    );
    assert!(rep_b3.is_clean, "Account B must remain clean: {rep_b3:?}");
    assert!(matches!(
        engine.risk.check_intent_for_accounts(&open_eth, Some(&acct_a), Some(&acct_hedge), &engine.oms, &engine.market, t0 + 2_000),
        RiskDecision::Veto(ref r) if r.contains("account_reconcile_restricted")
    ));
    assert_eq!(
        engine.risk.check_intent_for_accounts(&open_eth, Some(&acct_b), Some(&acct_hedge), &engine.oms, &engine.market, t0 + 2_000),
        RiskDecision::Allow,
        "Account B must NOT be blocked when Account A has missing valuation"
    );
}

/// R03 Acceptance:
/// Explicit balance basis (`WalletBalanceRealizedOnly` vs `EquityWithUnrealized`) and scope
/// (`TotalEquityOnly` vs `PerCurrencyBalances`) comparison semantics.
#[test]
fn r03_wallet_balance_vs_equity_basis_and_scope_annotations() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("r03_basis_and_scope.db");
    let t0 = 1_700_000_000_000i64;
    let acct_wallet = AccountKey::new("offline_sim", Venue::Bulk, "acct-wallet").unwrap();
    let acct_equity = AccountKey::new("offline_sim", Venue::Lighter, "acct-equity").unwrap();

    // Wallet-only gateway: wallet balance stays $10,000 even when open SOL moves from $100 -> $150 (+$50 unrealized)
    let gw_wallet = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO));
    gw_wallet.set_account_id(Some("acct-wallet"));
    gw_wallet.set_balance_basis(BalanceBasis::WalletBalanceRealizedOnly);
    gw_wallet.set_balance_scope(BalanceReconcileScope::PerCurrencyBalances);
    gw_wallet.set_time(t0);
    gw_wallet.set_margin(Usd::from_dollars(10_000), Usd::from_dollars(9_000));
    gw_wallet.set_currency_balance("USD", Usd::from_dollars(10_000));
    gw_wallet.set_position("SOL", SignedQty::from_raw(Qty::from_int(1).unwrap().raw()));

    // Equity gateway (TotalEquityOnly): equity reflects -$50 unrealized on 1 short SOL ($100 -> $150), so actual = $9,950
    let gw_equity = Arc::new(SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO));
    gw_equity.set_account_id(Some("acct-equity"));
    gw_equity.set_balance_basis(BalanceBasis::EquityWithUnrealized);
    gw_equity.set_balance_scope(BalanceReconcileScope::TotalEquityOnly);
    gw_equity.set_time(t0);
    gw_equity.set_margin(Usd::from_dollars(9_950), Usd::from_dollars(8_950));
    gw_equity.set_position("SOL", -SignedQty::from_raw(Qty::from_int(1).unwrap().raw()));

    let storage = Storage::open_file(&db_path).unwrap();
    let mut cfg = EngineConfig::production_aligned();
    cfg.execution_env = ExecutionEnvironment::OfflineSim;
    let mut engine =
        TradingEngine::recover(cfg, storage, Box::new(NoopStrategy::new("strat-r03-basis")), t0)
            .unwrap();
    engine
        .register_gateway_for_account(acct_wallet.clone(), gw_wallet.clone())
        .unwrap();
    engine
        .register_gateway_for_account(acct_equity.clone(), gw_equity.clone())
        .unwrap();

    // Seed baselines at $10,000 before opening 1 SOL long on Bulk @ $100 / 1 SOL short on Lighter @ $100
    engine
        .set_account_balance_baseline(AccountBalanceBaseline {
            account: acct_wallet.clone(),
            currency: "USD".into(),
            baseline_balance: Usd::from_dollars(10_000),
            basis: BalanceBasis::WalletBalanceRealizedOnly,
            scope: BalanceReconcileScope::PerCurrencyBalances,
            baseline_ts_ms: t0 - 5_000,
            cutoff_ts_ms: t0 - 5_000,
            baseline_unrealized_pnl: Usd::ZERO,
            source: "test".into(),
        })
        .unwrap();
    engine
        .set_account_balance_baseline(AccountBalanceBaseline {
            account: acct_equity.clone(),
            currency: "USD".into(),
            baseline_balance: Usd::from_dollars(10_000),
            basis: BalanceBasis::EquityWithUnrealized,
            scope: BalanceReconcileScope::TotalEquityOnly,
            baseline_ts_ms: t0 - 5_000,
            cutoff_ts_ms: t0 - 5_000,
            baseline_unrealized_pnl: Usd::ZERO,
            source: "test".into(),
        })
        .unwrap();

    let mut pos = PairPosition::new(
        "pair-basis".into(),
        "SOL".into(),
        AssetCategory::Crypto,
        Venue::Bulk,
        Venue::Lighter,
        Usd::from_dollars(100),
        Bps::ZERO,
        t0 - 1_000,
    );
    pos.strategy_instance_id = "strat-r03-basis".into();
    pos.long_account = Some(acct_wallet.clone());
    pos.short_account = Some(acct_equity.clone());
    pos.long_qty = Qty::from_int(1).unwrap();
    pos.long_notional = Usd::from_dollars(100);
    pos.short_qty = Qty::from_int(1).unwrap();
    pos.short_notional = Usd::from_dollars(100);
    pos.state = PairState::PairedActive;
    {
        let mut batch = AtomicWriteBatch::default();
        batch.positions.push(&pos);
        engine.oms.storage_mut().commit_batch(&batch).unwrap();
    }
    drop(engine);

    let storage = Storage::open_file(&db_path).unwrap();
    let mut cfg = EngineConfig::production_aligned();
    cfg.execution_env = ExecutionEnvironment::OfflineSim;
    let mut engine =
        TradingEngine::recover(cfg, storage, Box::new(NoopStrategy::new("strat-r03-basis")), t0)
            .unwrap();
    engine
        .register_gateway_for_account(acct_wallet.clone(), gw_wallet.clone())
        .unwrap();
    engine
        .register_gateway_for_account(acct_equity.clone(), gw_equity.clone())
        .unwrap();

    // Ingest opening fills at $100 with $0 fee
    engine
        .ledger
        .ingest_fill_with_attribution(
            engine.oms.storage_mut(),
            FillRecord {
                environment: acct_wallet.environment.clone(),
                venue: Venue::Bulk,
                account_id: acct_wallet.account_id.clone(),
                fill_id: "f-w-1".into(),
                client_order_id: None,
                exchange_order_id: None,
                pair_id: Some("pair-basis".into()),
                symbol: "SOL".into(),
                side: Side::Buy,
                qty: Qty::from_int(1).unwrap(),
                price: Price::from_int(100).unwrap(),
                fee_status: FeeStatus::ConfirmedZero,
                settle_ts_ms: t0 - 1_000,
                backfill_ts_ms: t0 - 1_000,
            },
            FillAttribution {
                strategy_instance_id: "strat-r03-basis".into(),
                pair_id: "pair-basis".into(),
                leg_id: "pair-basis:bulk".into(),
                currency: "USD".into(),
            },
        )
        .unwrap();
    engine
        .ledger
        .ingest_fill_with_attribution(
            engine.oms.storage_mut(),
            FillRecord {
                environment: acct_equity.environment.clone(),
                venue: Venue::Lighter,
                account_id: acct_equity.account_id.clone(),
                fill_id: "f-e-1".into(),
                client_order_id: None,
                exchange_order_id: None,
                pair_id: Some("pair-basis".into()),
                symbol: "SOL".into(),
                side: Side::Sell,
                qty: Qty::from_int(1).unwrap(),
                price: Price::from_int(100).unwrap(),
                fee_status: FeeStatus::ConfirmedZero,
                settle_ts_ms: t0 - 1_000,
                backfill_ts_ms: t0 - 1_000,
            },
            FillAttribution {
                strategy_instance_id: "strat-r03-basis".into(),
                pair_id: "pair-basis".into(),
                leg_id: "pair-basis:lighter".into(),
                currency: "USD".into(),
            },
        )
        .unwrap();

    // Mark SOL at $150 (long +$50 unrealized, short -$50 unrealized)
    engine
        .on_event(CoreEvent::Book(mk_book(Venue::Bulk, "SOL", 150.0, 150.0, t0, 1)))
        .unwrap();
    engine
        .on_event(CoreEvent::Book(mk_book(Venue::Lighter, "SOL", 150.0, 150.0, t0, 1)))
        .unwrap();

    engine.reconcile_snapshots(t0).unwrap();

    let rep_w = engine.account_reconcile_report(&acct_wallet).unwrap();
    assert!(rep_w.is_clean, "wallet basis should ignore +$50 unrealized: {rep_w:?}");
    assert_eq!(rep_w.balance_status, BalanceReconcileStatus::Verified);
    assert_eq!(rep_w.balance_basis, BalanceBasis::WalletBalanceRealizedOnly);
    assert_eq!(rep_w.balance_scope, BalanceReconcileScope::PerCurrencyBalances);

    let rep_e = engine.account_reconcile_report(&acct_equity).unwrap();
    assert!(rep_e.is_clean, "equity basis should include -$50 unrealized ($9,950): {rep_e:?}");
    assert_eq!(rep_e.balance_status, BalanceReconcileStatus::Verified);
    assert_eq!(rep_e.balance_basis, BalanceBasis::EquityWithUnrealized);
    assert_eq!(rep_e.balance_scope, BalanceReconcileScope::TotalEquityOnly);
}
