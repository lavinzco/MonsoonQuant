//! Step 1 Acceptance & Isolation Tests: Account & Strategy Ownership.
//!
//! Verifies:
//! 1. Account key `(environment, venue, account_id)` + subaccount isolation for fills, funding
//!    settlements, and backfill cursors (including the exact fill #42 / funding #42 redelivery test).
//! 2. Account-scoped gateway routing and per-account risk limits.
//! 3. Stable `strategy_instance_id` vs per-launch `run_id`, per-`leg_id` execution account binding,
//!    and core-enforced strategy account authorization.
//! 4. Pre-submit atomic persistence of intent, ownership, and `client_order_id`; `exchange_order_id`
//!    binding on ack; cancel-and-replace preserving original `pair_id`, `leg_id`, `strategy_instance_id`,
//!    and `AccountKey` across restarts.
//! 5. Versioned SQLite migration (`v0 -> v1` and legacy `funding-arb-5ex`) strictly verified on a copy,
//!    preserving raw records verbatim and routing unprovable historical ownership to `unattributed_records`.

use rusqlite::Connection;
use smallvec::smallvec;
use std::sync::Arc;
use tempfile::tempdir;
use trading_core::engine::{EngineConfig, TradingEngine};
use trading_core::fixed::{Bps, Price, Qty, Rate, Usd};
use trading_core::ledger::Ledger;
use trading_core::model::{
    AccountAuthorizationPolicy, AccountKey, AssetCategory, BookLevel, BookSnapshot, CoreEvent,
    FeeStatus, FillPage, FillRecord, FundingSettlement, FundingSnapshot, OrderStatus,
    PairExecutionMode, PairLegBindings, Side, StrategyIntent, StrategyRequest, Venue,
};
use trading_core::path_guard::sha256_hex;
use trading_core::risk::AccountRiskLimit;
use trading_core::sim::{PlaceFault, SimExchange};
use trading_core::storage::{MigrationOptions, Storage, VenueWatermark, CURRENT_SCHEMA_VERSION};
use trading_core::strategies::{
    EvidenceStatus, ExecutionEnvironment, Strategy, StrategyContext, StrategyMetadata,
};

const T0: i64 = 1_700_100_000_000;

struct ScriptedRequestStrategy {
    instance_id: String,
    queue: Vec<StrategyRequest>,
}

impl ScriptedRequestStrategy {
    fn new(instance_id: impl Into<String>, queue: Vec<StrategyRequest>) -> Self {
        Self {
            instance_id: instance_id.into(),
            queue,
        }
    }
}

impl Strategy for ScriptedRequestStrategy {
    fn metadata(&self) -> StrategyMetadata {
        StrategyMetadata {
            id: "scripted_ownership_strategy",
            version: "1.0.0",
            evidence_status: EvidenceStatus::ObservationOnly,
            edge_hypothesis: "multi-account ownership verification",
            min_live_trades_required: 50,
            evidence_bundle: None,
        }
    }

    fn strategy_instance_id(&self) -> String {
        self.instance_id.clone()
    }

    fn on_tick(&mut self, _ctx: &StrategyContext<'_>, _out_intents: &mut Vec<StrategyIntent>) {}

    fn on_tick_requests(
        &mut self,
        _ctx: &StrategyContext<'_>,
        out_requests: &mut Vec<StrategyRequest>,
    ) {
        out_requests.append(&mut self.queue);
    }
}

fn seed_market(engine: &mut TradingEngine, sym: &str, mid: f64, ts_ms: i64, seq: u64) {
    for (v, rate) in [(Venue::Bulk, -0.0001), (Venue::Lighter, 0.0003)] {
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
                    price: Price::from_f64_lossy(mid - 0.02).unwrap(),
                    qty: Qty::from_int(500).unwrap(),
                }],
                asks: smallvec![BookLevel {
                    price: Price::from_f64_lossy(mid + 0.02).unwrap(),
                    qty: Qty::from_int(500).unwrap(),
                }],
                recv_ms: ts_ms,
                seq,
            }))
            .unwrap();
    }
}

fn mk_fill(acct: &AccountKey, fill_id: &str, qty: f64, px: f64, fee_cents: i64) -> FillRecord {
    FillRecord {
        environment: acct.environment.clone(),
        venue: acct.venue,
        account_id: acct.account_id.clone(),
        fill_id: fill_id.into(),
        client_order_id: Some(format!("cid-{}-{fill_id}", acct.account_id)),
        exchange_order_id: Some(format!("oid-{}-{fill_id}", acct.account_id)),
        pair_id: Some(format!("pair-{}", acct.account_id)),
        symbol: "SOL".into(),
        side: Side::Buy,
        qty: Qty::from_f64_lossy(qty).unwrap(),
        price: Price::from_f64_lossy(px).unwrap(),
        fee_status: FeeStatus::Reported(Usd::from_cents(fee_cents)),
        settle_ts_ms: T0,
        backfill_ts_ms: T0 + 10,
    }
}

#[test]
fn step1_same_venue_accounts_a_and_b_isolate_fill_42_and_subaccounts() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("iso_fills.db");
    let mut storage = Storage::open_file(&db_path).unwrap();
    let mut ledger = Ledger::new();

    let acct_a = AccountKey::new("mainnet_live", Venue::Bulk, "acct_a").unwrap();
    let acct_b = AccountKey::new("mainnet_live", Venue::Bulk, "acct_b").unwrap();
    let acct_a_sub = AccountKey::with_subaccount("mainnet_live", Venue::Bulk, "acct_a", "sub1").unwrap();
    assert_eq!(acct_a_sub.parent_account_id(), "acct_a");
    assert_eq!(acct_a_sub.subaccount_id(), Some("sub1"));

    let fill_a = mk_fill(&acct_a, "42", 1.0, 185.0, 15);
    let fill_b = mk_fill(&acct_b, "42", 2.0, 186.0, 30);

    // Account A and Account B on the SAME venue both receive fill_id "42", each redelivered once.
    let r_a1 = ledger.ingest_fill(&mut storage, fill_a.clone()).unwrap();
    let r_a2 = ledger.ingest_fill(&mut storage, fill_a).unwrap();
    let r_b1 = ledger.ingest_fill(&mut storage, fill_b.clone()).unwrap();
    let r_b2 = ledger.ingest_fill(&mut storage, fill_b).unwrap();

    assert!(r_a1.is_new_fill);
    assert!(!r_a2.is_new_fill, "Account A duplicate fill #42 must be deduplicated");
    assert!(r_b1.is_new_fill, "Account B fill #42 must NOT collide with Account A");
    assert!(!r_b2.is_new_fill, "Account B duplicate fill #42 must be deduplicated");

    assert_eq!(ledger.fill_count(), 2);
    assert_eq!(ledger.fills_for_account(&acct_a).len(), 1);
    assert_eq!(ledger.fills_for_account(&acct_b).len(), 1);
    assert_eq!(ledger.total_fees(), Usd::from_cents(45));

    // Verify exact SQLite persistence: 2 rows total for fill_id='42', 1 per account.
    let conn = Connection::open(&db_path).unwrap();
    let total_rows: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM fills WHERE environment = 'mainnet_live' AND venue = 'bulk' AND fill_id = '42'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(total_rows, 2);

    // Subaccount under acct_a is also strictly isolated from master acct_a.
    let fill_sub = mk_fill(&acct_a_sub, "42", 0.5, 187.0, 5);
    assert!(ledger.ingest_fill(&mut storage, fill_sub.clone()).unwrap().is_new_fill);
    assert!(!ledger.ingest_fill(&mut storage, fill_sub).unwrap().is_new_fill);
    assert_eq!(ledger.fill_count(), 3);
    assert_eq!(ledger.fills_for_account(&acct_a_sub).len(), 1);

    // Restart/reload preserves exact per-account counts and fees.
    let recovered = storage.load_all().unwrap();
    let rebuilt = Ledger::rebuild_from_storage(&recovered);
    assert_eq!(rebuilt.fill_count(), 3);
    assert_eq!(rebuilt.fills_for_account(&acct_a).len(), 1);
    assert_eq!(rebuilt.fills_for_account(&acct_b).len(), 1);
    assert_eq!(rebuilt.fills_for_account(&acct_a_sub).len(), 1);
    assert_eq!(rebuilt.total_fees(), Usd::from_cents(50));
}

#[test]
fn step1_same_venue_accounts_a_and_b_isolate_funding_42_and_backfill_cursors() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("iso_funding_cursors.db");
    let mut storage = Storage::open_file(&db_path).unwrap();
    let mut ledger = Ledger::new();

    let acct_a = AccountKey::new("offline_sim", Venue::Bulk, "acct_a").unwrap();
    let acct_b = AccountKey::new("offline_sim", Venue::Bulk, "acct_b").unwrap();

    // 1. Funding settlement #42 on Account A and Account B (redelivered once each) -> 2 DB rows, 1 per account.
    let fs_a = FundingSettlement {
        environment: acct_a.environment.clone(),
        venue: acct_a.venue,
        account_id: acct_a.account_id.clone(),
        settlement_id: "42".into(),
        pair_id: None,
        symbol: "SOL".into(),
        amount_usd: Usd::from_dollars(10),
        settle_ts_ms: T0 + 3_600_000,
    };
    let fs_b = FundingSettlement {
        environment: acct_b.environment.clone(),
        venue: acct_b.venue,
        account_id: acct_b.account_id.clone(),
        settlement_id: "42".into(),
        pair_id: None,
        symbol: "SOL".into(),
        amount_usd: Usd::from_dollars(25),
        settle_ts_ms: T0 + 3_600_000,
    };

    assert!(ledger.ingest_funding_settlement(&mut storage, fs_a.clone()).unwrap());
    assert!(!ledger.ingest_funding_settlement(&mut storage, fs_a).unwrap());
    assert!(ledger.ingest_funding_settlement(&mut storage, fs_b.clone()).unwrap());
    assert!(!ledger.ingest_funding_settlement(&mut storage, fs_b).unwrap());

    assert_eq!(ledger.funding_settlements_for_account(&acct_a).len(), 1);
    assert_eq!(ledger.funding_settlements_for_account(&acct_b).len(), 1);
    assert_eq!(ledger.total_funding(), Usd::from_dollars(35));

    let conn = Connection::open(&db_path).unwrap();
    let fs_rows: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM funding_settlements WHERE venue = 'bulk' AND settlement_id = '42'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(fs_rows, 2);

    // 2. Fill backfill cursors (`watermarks`) and funding backfill cursors (`funding_watermarks`)
    //    stay strictly isolated between Account A and Account B on the same venue.
    let page_a = FillPage {
        has_more: false,
        fills: vec![mk_fill(&acct_a, "100", 1.0, 185.0, 5)],
        next_cursor: Some("cursor-a-1".into()),
        has_missing_fields: false,
    };
    let page_b = FillPage {
        has_more: false,
        fills: vec![mk_fill(&acct_b, "100", 1.5, 185.5, 8)],
        next_cursor: Some("cursor-b-9".into()),
        has_missing_fields: false,
    };
    let out_a = ledger
        .ingest_fills_page_for_account(&mut storage, &acct_a, page_a, T0 + 100)
        .unwrap();
    let out_b = ledger
        .ingest_fills_page_for_account(&mut storage, &acct_b, page_b, T0 + 200)
        .unwrap();
    assert!(out_a.watermark_advanced);
    assert!(out_b.watermark_advanced);
    assert_eq!(
        ledger.watermark_for_account(&acct_a).and_then(|w| w.cursor.as_deref()),
        Some("cursor-a-1")
    );
    assert_eq!(
        ledger.watermark_for_account(&acct_b).and_then(|w| w.cursor.as_deref()),
        Some("cursor-b-9")
    );

    // Funding watermarks are also independent per account.
    ledger
        .set_funding_watermark(
            &mut storage,
            VenueWatermark::for_account(&acct_a, Some("fcur-a-1".into()), T0 + 3_600_000, T0 + 3_600_100),
        )
        .unwrap();
    ledger
        .set_funding_watermark(
            &mut storage,
            VenueWatermark::for_account(&acct_b, Some("fcur-b-7".into()), T0 + 7_200_000, T0 + 7_200_100),
        )
        .unwrap();

    // Reload from SQLite and verify complete persistence of both accounts' cursors and settlements.
    let recovered = storage.load_all().unwrap();
    let rebuilt = Ledger::rebuild_from_storage(&recovered);
    assert_eq!(
        rebuilt.watermark_for_account(&acct_a).and_then(|w| w.cursor.as_deref()),
        Some("cursor-a-1")
    );
    assert_eq!(
        rebuilt.watermark_for_account(&acct_b).and_then(|w| w.cursor.as_deref()),
        Some("cursor-b-9")
    );
    assert_eq!(
        rebuilt.funding_watermark_for_account(&acct_a).and_then(|w| w.cursor.as_deref()),
        Some("fcur-a-1")
    );
    assert_eq!(
        rebuilt.funding_watermark_for_account(&acct_b).and_then(|w| w.cursor.as_deref()),
        Some("fcur-b-7")
    );
    assert_eq!(rebuilt.total_funding(), Usd::from_dollars(35));
}

#[test]
fn step1_account_scoped_gateway_routing_risk_limits_authorization_and_run_id_restart() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ownership_auth.db");

    let acct_bulk_a = AccountKey::new("offline_sim", Venue::Bulk, "desk_a").unwrap();
    let acct_bulk_b = AccountKey::new("offline_sim", Venue::Bulk, "desk_b").unwrap();
    let acct_lighter_a = AccountKey::new("offline_sim", Venue::Lighter, "desk_a_l").unwrap();

    let bulk_a = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    bulk_a.set_account_id(Some("desk_a"));
    let bulk_b = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    bulk_b.set_account_id(Some("desk_b"));
    let lighter_a = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    lighter_a.set_account_id(Some("desk_a_l"));

    for ex in [&bulk_a, &bulk_b, &lighter_a] {
        ex.set_book(
            "SOL",
            Price::from_f64_lossy(184.98).unwrap(),
            Price::from_f64_lossy(185.02).unwrap(),
            Qty::from_int(500).unwrap(),
        );
    }

    // Strategy "strat_alpha" is authorized ONLY for (Bulk, desk_a) and (Lighter, desk_a_l).
    let mut auth = AccountAuthorizationPolicy::strict();
    auth.authorize("strat_alpha", acct_bulk_a.clone());
    auth.authorize("strat_alpha", acct_lighter_a.clone());

    let mut cfg = EngineConfig::default();
    cfg.execution_env = ExecutionEnvironment::OfflineSim;
    cfg.strategy_instance_id = Some("strat_alpha".into());
    cfg.account_authorizations = auth.clone();
    // Account-scoped risk limit: desk_a capped at $400; desk_b uncapped (if it were authorized).
    cfg.risk.account_limits.insert(
        acct_bulk_a.clone(),
        AccountRiskLimit {
            max_account_notional: Usd::from_dollars(400),
            max_concurrent_pairs: Some(1),
            ..Default::default()
        },
    );

    // Queue 3 requests:
    // 1. Unauthorized account (desk_b) -> MUST be rejected with STRATEGY_ACCOUNT_UNAUTHORIZED!
    // 2. Authorized account (desk_a) but notional $450 > $400 account limit -> MUST be vetoed!
    // 3. Authorized account (desk_a) with notional $370 <= $400 -> MUST execute on desk_a ONLY!
    let req_unauthorized = StrategyRequest {
        strategy_instance_id: "strat_alpha".into(),
        intent: StrategyIntent::OpenPair {
            pair_id: "pair-unauth".into(),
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
            maker_limit_px: Price::from_f64_lossy(184.98).unwrap(),
            taker_limit_px: Price::from_f64_lossy(184.50).unwrap(),
            target_notional: Usd::from_dollars(185),
            entry_basis_bps: Bps::ZERO,
            reason: "unauth_attempt".into(),
        },
        leg_bindings: Some(PairLegBindings {
            strategy_instance_id: "strat_alpha".into(),
            pair_id: "pair-unauth".into(),
            long_leg_id: "leg-unauth-long".into(),
            long_account: acct_bulk_b.clone(),
            short_leg_id: "leg-unauth-short".into(),
            short_account: acct_lighter_a.clone(),
        }),
        target_leg_id: None,
        target_account: None,
    };
    let req_over_acct_limit = StrategyRequest {
        strategy_instance_id: "strat_alpha".into(),
        intent: StrategyIntent::OpenPair {
            pair_id: "pair-overlimit".into(),
            symbol: "SOL".into(),
            category: AssetCategory::Crypto,
            long_venue: Venue::Bulk,
            short_venue: Venue::Lighter,
            maker_venue: Venue::Bulk,
            maker_side: Side::Buy,
            taker_venue: Venue::Lighter,
            taker_side: Side::Sell,
            mode: PairExecutionMode::MakerTaker,
            qty: Qty::from_f64_lossy(2.4).unwrap(),
            maker_limit_px: Price::from_f64_lossy(184.98).unwrap(),
            taker_limit_px: Price::from_f64_lossy(184.50).unwrap(),
            target_notional: Usd::from_dollars(450),
            entry_basis_bps: Bps::ZERO,
            reason: "over_acct_limit".into(),
        },
        leg_bindings: Some(PairLegBindings {
            strategy_instance_id: "strat_alpha".into(),
            pair_id: "pair-overlimit".into(),
            long_leg_id: "leg-over-long".into(),
            long_account: acct_bulk_a.clone(),
            short_leg_id: "leg-over-short".into(),
            short_account: acct_lighter_a.clone(),
        }),
        target_leg_id: None,
        target_account: None,
    };
    let req_valid = StrategyRequest {
        strategy_instance_id: "strat_alpha".into(),
        intent: StrategyIntent::OpenPair {
            pair_id: "pair-alpha-1".into(),
            symbol: "SOL".into(),
            category: AssetCategory::Crypto,
            long_venue: Venue::Bulk,
            short_venue: Venue::Lighter,
            maker_venue: Venue::Bulk,
            maker_side: Side::Buy,
            taker_venue: Venue::Lighter,
            taker_side: Side::Sell,
            mode: PairExecutionMode::MakerTaker,
            qty: Qty::from_int(2).unwrap(),
            maker_limit_px: Price::from_f64_lossy(184.98).unwrap(),
            taker_limit_px: Price::from_f64_lossy(184.50).unwrap(),
            target_notional: Usd::from_dollars(370),
            entry_basis_bps: Bps::ZERO,
            reason: "valid_alpha_open".into(),
        },
        leg_bindings: Some(PairLegBindings {
            strategy_instance_id: "strat_alpha".into(),
            pair_id: "pair-alpha-1".into(),
            long_leg_id: "leg-alpha-long".into(),
            long_account: acct_bulk_a.clone(),
            short_leg_id: "leg-alpha-short".into(),
            short_account: acct_lighter_a.clone(),
        }),
        target_leg_id: None,
        target_account: None,
    };

    let run_1_id: String;
    let first_cid: String;
    {
        let mut engine = TradingEngine::recover(
            cfg.clone(),
            Storage::open_file(&db_path).unwrap(),
            Box::new(ScriptedRequestStrategy::new(
                "strat_alpha",
                vec![req_unauthorized, req_over_acct_limit, req_valid],
            )),
            T0,
        )
        .unwrap();
        run_1_id = engine.run_id().to_string();
        assert_eq!(engine.strategy_instance_id(), "strat_alpha");

        engine
            .register_gateway_for_account(acct_bulk_a.clone(), Arc::new(bulk_a.clone()))
            .unwrap();
        engine
            .register_gateway_for_account(acct_bulk_b.clone(), Arc::new(bulk_b.clone()))
            .unwrap();
        engine
            .register_gateway_for_account(acct_lighter_a.clone(), Arc::new(lighter_a.clone()))
            .unwrap();

        seed_market(&mut engine, "SOL", 185.0, T0, 1);
        engine.on_tick(T0).unwrap();

        // Unauthorized desk_b received ZERO orders; desk_a received exactly 1 order!
        assert_eq!(bulk_b.placed_requests().len(), 0);
        assert_eq!(bulk_a.placed_requests().len(), 1);
        let events = engine.oms.storage().risk_events().unwrap();
        assert!(events.iter().any(|(t, _, _)| t == "STRATEGY_ACCOUNT_UNAUTHORIZED"));
        assert!(engine.oms.position("pair-unauth").is_none());
        assert!(engine.oms.position("pair-overlimit").is_none());

        let pos = engine.oms.position("pair-alpha-1").unwrap();
        assert_eq!(pos.strategy_instance_id, "strat_alpha");
        assert_eq!(pos.run_id, run_1_id);
        assert_eq!(pos.long_leg_id, "leg-alpha-long");
        assert_eq!(pos.short_leg_id, "leg-alpha-short");
        assert_eq!(pos.long_account.as_ref(), Some(&acct_bulk_a));
        assert_eq!(pos.short_account.as_ref(), Some(&acct_lighter_a));

        first_cid = bulk_a.placed_requests()[0].client_order_id.clone();
        let ord = engine.oms.order(&first_cid).unwrap();
        assert_eq!(ord.strategy_instance_id, "strat_alpha");
        assert_eq!(ord.run_id, run_1_id);
        assert_eq!(ord.leg_id, "leg-alpha-long");
        assert_eq!(ord.account_key(), acct_bulk_a);
        assert!(
            ord.exchange_order_id.is_some(),
            "exchange_order_id must be bound upon ack"
        );
        // Persisted intent exists BEFORE and AFTER ack with matching CID and ownership!
        let intent_id = ord.intent_id.as_deref().unwrap();
        let pi = engine.oms.persistent_intents().get(intent_id).unwrap();
        assert_eq!(pi.strategy_instance_id, "strat_alpha");
        assert_eq!(pi.run_id, run_1_id);
        assert_eq!(pi.leg_id.as_deref(), Some("leg-alpha-long"));
        assert_eq!(pi.client_order_id.as_deref(), Some(first_cid.as_str()));
    }

    // Restart engine: strategy_instance_id stays "strat_alpha", run_id MUST be new & distinct,
    // and cancel-and-replace MUST preserve original pair_id, leg_id, strategy_instance_id, account_key!
    {
        let mut engine2 = TradingEngine::recover(
            cfg,
            Storage::open_file(&db_path).unwrap(),
            Box::new(ScriptedRequestStrategy::new("strat_alpha", vec![])),
            T0 + 5_000,
        )
        .unwrap();
        let run_2_id = engine2.run_id().to_string();
        assert_eq!(engine2.strategy_instance_id(), "strat_alpha");
        assert_ne!(run_2_id, run_1_id, "each restart must mint a distinct run_id");
        assert_eq!(engine2.oms.storage().engine_runs().unwrap().len(), 2);

        engine2
            .register_gateway_for_account(acct_bulk_a.clone(), Arc::new(bulk_a.clone()))
            .unwrap();
        engine2
            .register_gateway_for_account(acct_lighter_a.clone(), Arc::new(lighter_a.clone()))
            .unwrap();
        seed_market(&mut engine2, "SOL", 185.0, T0 + 5_000, 2);
        engine2.reconcile_snapshots(T0 + 5_000).unwrap();

        // Historical order keeps original run_1_id.
        assert_eq!(engine2.oms.order(&first_cid).unwrap().run_id, run_1_id);

        // Cancel-and-replace resting order at new limit price $184.97.
        let rep_cid = engine2
            .replace_order(
                &first_cid,
                Price::from_f64_lossy(184.97).unwrap(),
                None,
                "requote_bbo",
                T0 + 5_100,
            )
            .unwrap()
            .expect("replacement order must be submitted once old order cancels");

        assert_eq!(engine2.oms.order(&first_cid).unwrap().status, OrderStatus::Cancelled);
        let rep = engine2.oms.order(&rep_cid).unwrap();
        assert_eq!(rep.strategy_instance_id, "strat_alpha");
        assert_eq!(rep.run_id, run_2_id);
        assert_eq!(rep.pair_id, "pair-alpha-1");
        assert_eq!(rep.leg_id, "leg-alpha-long");
        assert_eq!(rep.account_key(), acct_bulk_a);
        assert_eq!(
            rep.replaced_from_client_order_id.as_deref(),
            Some(first_cid.as_str())
        );
        assert!(rep.exchange_order_id.is_some());
        assert!(rep.intent_id.is_some());
    }
}

#[test]
fn step1_presubmit_persists_intent_and_ownership_even_if_gateway_times_out() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("presubmit_crash.db");

    let acct_bulk = AccountKey::new("offline_sim", Venue::Bulk, "acct_pre").unwrap();
    let acct_lighter = AccountKey::new("offline_sim", Venue::Lighter, "acct_pre_l").unwrap();

    let bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    bulk.set_account_id(Some("acct_pre"));
    bulk.with_faults(|f| f.push_place(PlaceFault::TimeoutDropped));
    let lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    lighter.set_account_id(Some("acct_pre_l"));

    for ex in [&bulk, &lighter] {
        ex.set_book(
            "SOL",
            Price::from_f64_lossy(184.98).unwrap(),
            Price::from_f64_lossy(185.02).unwrap(),
            Qty::from_int(500).unwrap(),
        );
    }

    let req = StrategyRequest {
        strategy_instance_id: "strat_presubmit".into(),
        intent: StrategyIntent::OpenPair {
            pair_id: "pair-pre".into(),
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
            maker_limit_px: Price::from_f64_lossy(184.98).unwrap(),
            taker_limit_px: Price::from_f64_lossy(184.50).unwrap(),
            target_notional: Usd::from_dollars(185),
            entry_basis_bps: Bps::ZERO,
            reason: "pre_submit_durability".into(),
        },
        leg_bindings: Some(PairLegBindings {
            strategy_instance_id: "strat_presubmit".into(),
            pair_id: "pair-pre".into(),
            long_leg_id: "leg-pre-long".into(),
            long_account: acct_bulk.clone(),
            short_leg_id: "leg-pre-short".into(),
            short_account: acct_lighter.clone(),
        }),
        target_leg_id: None,
        target_account: None,
    };

    let mut cfg = EngineConfig::default();
    cfg.strategy_instance_id = Some("strat_presubmit".into());
    let mut engine = TradingEngine::recover(
        cfg,
        Storage::open_file(&db_path).unwrap(),
        Box::new(ScriptedRequestStrategy::new("strat_presubmit", vec![req])),
        T0,
    )
    .unwrap();
    engine
        .register_gateway_for_account(acct_bulk.clone(), Arc::new(bulk))
        .unwrap();
    engine
        .register_gateway_for_account(acct_lighter, Arc::new(lighter))
        .unwrap();
    seed_market(&mut engine, "SOL", 185.0, T0, 1);
    engine.on_tick(T0).unwrap();

    // Even though gateway timed out (order is Unknown with no exchange_order_id), SQLite ALREADY
    // persisted the intent, ownership, and client_order_id BEFORE submission!
    let recovered = Storage::open_file(&db_path).unwrap().load_all().unwrap();
    assert_eq!(recovered.orders.len(), 1);
    let ord = &recovered.orders[0];
    assert_eq!(ord.status, OrderStatus::Unknown);
    assert_eq!(ord.exchange_order_id, None);
    assert_eq!(ord.strategy_instance_id, "strat_presubmit");
    assert_eq!(ord.leg_id, "leg-pre-long");
    assert_eq!(ord.account_key(), acct_bulk);
    assert_eq!(recovered.intents.len(), 1);
    let pi = &recovered.intents[0];
    assert_eq!(pi.strategy_instance_id, "strat_presubmit");
    assert_eq!(pi.leg_id.as_deref(), Some("leg-pre-long"));
    assert_eq!(pi.client_order_id.as_deref(), Some(ord.client_order_id.as_str()));
}

#[test]
fn step1_versioned_sqlite_migration_on_copy_preserves_raw_rows_and_queues_unattributed() {
    let dir = tempdir().unwrap();
    let legacy_src = dir.path().join("legacy_v0.db");
    let migrated_copy = dir.path().join("migrated_v1_copy.db");

    // 1. Construct a genuine legacy v0 SQLite database (PRAGMA user_version = 0) with old PKs.
    {
        let conn = Connection::open(&legacy_src).unwrap();
        conn.execute_batch(
            "
            PRAGMA user_version = 0;
            CREATE TABLE positions (pair_id TEXT PRIMARY KEY, json TEXT NOT NULL, updated_ms INTEGER NOT NULL);
            CREATE TABLE orders (client_order_id TEXT PRIMARY KEY, venue TEXT NOT NULL, exchange_order_id TEXT, pair_id TEXT NOT NULL, is_active INTEGER NOT NULL, json TEXT NOT NULL, created_ms INTEGER NOT NULL, updated_ms INTEGER NOT NULL);
            CREATE TABLE intents (intent_id TEXT PRIMARY KEY, pair_id TEXT NOT NULL, json TEXT NOT NULL, created_ms INTEGER NOT NULL);
            CREATE TABLE reconcile_locks (lock_key TEXT PRIMARY KEY, reason TEXT NOT NULL, created_ms INTEGER NOT NULL);
            CREATE TABLE fills (venue TEXT NOT NULL, fill_id TEXT NOT NULL, client_order_id TEXT, exchange_order_id TEXT, pair_id TEXT, symbol TEXT NOT NULL, json TEXT NOT NULL, settle_ts_ms INTEGER NOT NULL, backfill_ts_ms INTEGER NOT NULL, PRIMARY KEY (venue, fill_id));
            CREATE TABLE funding_settlements (venue TEXT NOT NULL, settlement_id TEXT NOT NULL, json TEXT NOT NULL, PRIMARY KEY (venue, settlement_id));
            CREATE TABLE watermarks (venue TEXT PRIMARY KEY, cursor TEXT, last_settle_ts_ms INTEGER NOT NULL, updated_ms INTEGER NOT NULL);
            CREATE TABLE funding_watermarks (venue TEXT PRIMARY KEY, cursor TEXT, last_settle_ts_ms INTEGER NOT NULL, updated_ms INTEGER NOT NULL);
            CREATE TABLE funding_scan_progress (venue TEXT PRIMARY KEY, resume_cursor TEXT NOT NULL, since_ms INTEGER NOT NULL, pending_max_settle_ts_ms INTEGER NOT NULL, updated_ms INTEGER NOT NULL);
            CREATE TABLE incomplete_history (venue TEXT PRIMARY KEY);
            CREATE TABLE scan_progress (venue TEXT NOT NULL, token TEXT NOT NULL, UNIQUE(venue, token));
            CREATE TABLE cursor_history (venue TEXT NOT NULL, token TEXT NOT NULL, PRIMARY KEY(venue, token));
            CREATE TABLE stop_loss_state (id INTEGER PRIMARY KEY CHECK (id = 1), json TEXT NOT NULL);
            CREATE TABLE risk_events (seq INTEGER PRIMARY KEY AUTOINCREMENT, event_type TEXT NOT NULL, detail TEXT NOT NULL, ts_ms INTEGER NOT NULL);
            CREATE TABLE quarantined_invalid_fills (venue TEXT NOT NULL, fill_id TEXT NOT NULL, reason TEXT NOT NULL, created_ms INTEGER NOT NULL, resolved INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (venue, fill_id));
            ",
        )
        .unwrap();

        let legacy_fill_json = serde_json::json!({
            "venue": "bulk",
            "fill_id": "legacy-fill-42",
            "client_order_id": null,
            "exchange_order_id": "legacy-oid-9",
            "pair_id": null,
            "symbol": "SOL",
            "side": "buy",
            "qty": 100000000i64,
            "price": 18500000000i64,
            "fee_status": { "kind": "reported", "fee_raw": 25000000i64 },
            "settle_ts_ms": T0,
            "backfill_ts_ms": T0
        })
        .to_string();
        conn.execute(
            "INSERT INTO fills (venue, fill_id, client_order_id, exchange_order_id, pair_id, symbol, json, settle_ts_ms, backfill_ts_ms)
             VALUES ('bulk', 'legacy-fill-42', NULL, 'legacy-oid-9', NULL, 'SOL', ?1, ?2, ?2)",
            rusqlite::params![legacy_fill_json, T0],
        )
        .unwrap();

        let legacy_fs_json = serde_json::json!({
            "venue": "lighter",
            "settlement_id": "legacy-fs-7",
            "pair_id": null,
            "symbol": "SOL",
            "amount_usd": 500000000i64,
            "settle_ts_ms": T0 + 3600000
        })
        .to_string();
        conn.execute(
            "INSERT INTO funding_settlements (venue, settlement_id, json) VALUES ('lighter', 'legacy-fs-7', ?1)",
            rusqlite::params![legacy_fs_json],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO watermarks (venue, cursor, last_settle_ts_ms, updated_ms) VALUES ('bulk', 'legacy-cur-1', ?1, ?1)",
            rusqlite::params![T0],
        )
        .unwrap();
    }

    let src_bytes_before = std::fs::read(&legacy_src).unwrap();
    let src_hash_before = sha256_hex(&src_bytes_before);

    // 2. Migrate strictly on a COPY without touching the source DB.
    let mut opts = MigrationOptions::default();
    opts.target_environment = "mainnet_live".into();
    opts.now_ms = T0 + 10_000;
    let report = Storage::migrate_sqlite_copy(&legacy_src, &migrated_copy, &opts).unwrap();
    assert_eq!(report.from_version, 0);
    assert_eq!(report.to_version, CURRENT_SCHEMA_VERSION);
    assert_eq!(report.source_kind, "trading_core_v0");
    assert_eq!(report.preserved_fills, 1);
    assert_eq!(report.preserved_funding_settlements, 1);
    assert_eq!(report.preserved_watermarks, 1);
    assert_eq!(report.unattributed_records_created, 2);

    // Source file MUST be byte-for-byte untouched and zero WAL/SHM sidecars created next to it.
    let src_hash_after = sha256_hex(&std::fs::read(&legacy_src).unwrap());
    assert_eq!(src_hash_before, src_hash_after);
    assert!(!dir.path().join("legacy_v0.db-wal").exists());
    assert!(!dir.path().join("legacy_v0.db-shm").exists());

    // 3. Open the migrated copy with Storage and verify schema version, raw rows, and unattributed queue.
    let mut storage = Storage::open_file(&migrated_copy).unwrap();
    assert_eq!(storage.schema_version().unwrap(), CURRENT_SCHEMA_VERSION);
    let migrations = storage.schema_migrations().unwrap();
    assert_eq!(migrations.len(), CURRENT_SCHEMA_VERSION as usize);
    assert_eq!(migrations[0].name, "account_strategy_ownership_v1");
    assert_eq!(
        migrations.last().unwrap().version,
        CURRENT_SCHEMA_VERSION
    );

    let recovered = storage.load_all().unwrap();
    assert_eq!(recovered.fills.len(), 1);
    assert_eq!(recovered.fills[0].fill_id, "legacy-fill-42");
    assert_eq!(recovered.funding_settlements.len(), 1);
    assert_eq!(recovered.funding_settlements[0].settlement_id, "legacy-fs-7");
    assert_eq!(recovered.watermarks.len(), 1);
    assert_eq!(recovered.watermarks[0].cursor.as_deref(), Some("legacy-cur-1"));

    let unattributed = storage.unattributed_records().unwrap();
    assert_eq!(unattributed.len(), 2);
    assert!(unattributed.iter().all(|u| u.status == "pending"));
    assert!(unattributed
        .iter()
        .any(|u| u.record_type == "fill" && u.record_key == "legacy-fill-42" && u.raw_json.contains("legacy-oid-9")));
    assert!(unattributed
        .iter()
        .any(|u| u.record_type == "funding_settlement" && u.record_key == "legacy-fs-7"));

    // Migrated copy now supports multi-account fill #42 isolation without collision!
    let mut ledger = Ledger::rebuild_from_storage(&recovered);
    let acct_a = AccountKey::new("mainnet_live", Venue::Bulk, "acct_a").unwrap();
    let acct_b = AccountKey::new("mainnet_live", Venue::Bulk, "acct_b").unwrap();
    ledger
        .ingest_fill(&mut storage, mk_fill(&acct_a, "legacy-fill-42", 1.0, 185.0, 10))
        .unwrap();
    ledger
        .ingest_fill(&mut storage, mk_fill(&acct_b, "legacy-fill-42", 2.0, 186.0, 20))
        .unwrap();
    assert_eq!(ledger.fill_count(), 3);
}

#[test]
fn step1_engine_multi_account_backfill_isolates_fills_funding_and_cursors_on_same_venue() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("engine_multi_acct_backfill.db");

    let acct_a = AccountKey::new("offline_sim", Venue::Bulk, "acct_a").unwrap();
    let acct_b = AccountKey::new("offline_sim", Venue::Bulk, "acct_b").unwrap();

    let bulk_a = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    bulk_a.set_account_id(Some("acct_a"));
    bulk_a.push_external_fill(mk_fill(&acct_a, "42", 1.0, 185.0, 10));
    bulk_a.push_external_fill(mk_fill(&acct_a, "42", 1.0, 185.0, 10)); // redelivery
    bulk_a.push_funding_settlement(FundingSettlement {
        environment: acct_a.environment.clone(),
        venue: Venue::Bulk,
        account_id: "acct_a".into(),
        settlement_id: "42".into(),
        pair_id: None,
        symbol: "SOL".into(),
        amount_usd: Usd::from_dollars(12),
        settle_ts_ms: T0 + 1_000,
    });
    bulk_a.push_funding_settlement(FundingSettlement {
        environment: acct_a.environment.clone(),
        venue: Venue::Bulk,
        account_id: "acct_a".into(),
        settlement_id: "42".into(),
        pair_id: None,
        symbol: "SOL".into(),
        amount_usd: Usd::from_dollars(12),
        settle_ts_ms: T0 + 1_000,
    });

    let bulk_b = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
    bulk_b.set_account_id(Some("acct_b"));
    bulk_b.push_external_fill(mk_fill(&acct_b, "42", 3.0, 186.0, 30));
    bulk_b.push_external_fill(mk_fill(&acct_b, "42", 3.0, 186.0, 30)); // redelivery
    bulk_b.push_external_fill(mk_fill(&acct_b, "43", 1.0, 186.5, 10));
    bulk_b.push_funding_settlement(FundingSettlement {
        environment: acct_b.environment.clone(),
        venue: Venue::Bulk,
        account_id: "acct_b".into(),
        settlement_id: "42".into(),
        pair_id: None,
        symbol: "SOL".into(),
        amount_usd: Usd::from_dollars(18),
        settle_ts_ms: T0 + 2_000,
    });

    {
        let mut engine = TradingEngine::recover(
            EngineConfig::default(),
            Storage::open_file(&db_path).unwrap(),
            Box::new(ScriptedRequestStrategy::new("multi_acct_backfill", vec![])),
            T0,
        )
        .unwrap();
        engine
            .register_gateway_for_account(acct_a.clone(), Arc::new(bulk_a.clone()))
            .unwrap();
        engine
            .register_gateway_for_account(acct_b.clone(), Arc::new(bulk_b.clone()))
            .unwrap();

        engine.on_tick(T0 + 2_500).unwrap();
        engine.on_tick(T0 + 3_000).unwrap();

        assert_eq!(engine.ledger.fills_for_account(&acct_a).len(), 1);
        assert_eq!(engine.ledger.fills_for_account(&acct_b).len(), 2);
        assert_eq!(engine.ledger.funding_settlements_for_account(&acct_a).len(), 1);
        assert_eq!(engine.ledger.funding_settlements_for_account(&acct_b).len(), 1);
        assert_eq!(engine.ledger.total_funding(), Usd::from_dollars(30));
        assert_eq!(
            engine
                .ledger
                .watermark_for_account(&acct_a)
                .and_then(|w| w.cursor.as_deref()),
            Some("2")
        );
        assert_eq!(
            engine
                .ledger
                .watermark_for_account(&acct_b)
                .and_then(|w| w.cursor.as_deref()),
            Some("3")
        );
        assert_eq!(
            engine
                .ledger
                .funding_watermark_for_account(&acct_a)
                .map(|w| w.last_settle_ts_ms),
            Some(T0 + 1_000)
        );
        assert_eq!(
            engine
                .ledger
                .funding_watermark_for_account(&acct_b)
                .map(|w| w.last_settle_ts_ms),
            Some(T0 + 2_000)
        );
    }

    // Restart and re-run tick: cursors resume cleanly with zero duplicate fills or funding.
    {
        let mut engine2 = TradingEngine::recover(
            EngineConfig::default(),
            Storage::open_file(&db_path).unwrap(),
            Box::new(ScriptedRequestStrategy::new("multi_acct_backfill", vec![])),
            T0 + 4_000,
        )
        .unwrap();
        engine2
            .register_gateway_for_account(acct_a.clone(), Arc::new(bulk_a))
            .unwrap();
        engine2
            .register_gateway_for_account(acct_b.clone(), Arc::new(bulk_b))
            .unwrap();
        engine2.on_tick(T0 + 4_500).unwrap();

        assert_eq!(engine2.ledger.fills_for_account(&acct_a).len(), 1);
        assert_eq!(engine2.ledger.fills_for_account(&acct_b).len(), 2);
        assert_eq!(engine2.ledger.total_funding(), Usd::from_dollars(30));
    }

    let conn = Connection::open(&db_path).unwrap();
    let fill42_rows: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM fills WHERE venue = 'bulk' AND fill_id = '42'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let funding42_rows: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM funding_settlements WHERE venue = 'bulk' AND settlement_id = '42'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let wm_rows: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM watermarks WHERE venue = 'bulk'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let fwm_rows: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM funding_watermarks WHERE venue = 'bulk'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(fill42_rows, 2);
    assert_eq!(funding42_rows, 2);
    assert_eq!(wm_rows, 2);
    assert_eq!(fwm_rows, 2);
}

#[test]
fn step1_legacy_funding_arb_5ex_copy_migration_preserves_source_and_queues_unattributed() {
    let dir = tempdir().unwrap();
    let legacy_src = dir.path().join("legacy_arb5.db");
    let migrated_copy = dir.path().join("legacy_arb5_migrated.db");

    {
        let conn = Connection::open(&legacy_src).unwrap();
        conn.execute_batch(
            "
            CREATE TABLE pair_positions (pair_id TEXT PRIMARY KEY, symbol TEXT NOT NULL);
            CREATE TABLE funding_events (venue TEXT NOT NULL, settlement_id TEXT NOT NULL, symbol TEXT NOT NULL, amount_usd REAL NOT NULL, settle_ts_ms INTEGER NOT NULL);
            INSERT INTO pair_positions (pair_id, symbol) VALUES ('SOL:bulk:lighter', 'SOL');
            INSERT INTO funding_events (venue, settlement_id, symbol, amount_usd, settle_ts_ms)
            VALUES ('lighter', 'arb5-fs-99', 'SOL', 12.5, 1700103600000);
            ",
        )
        .unwrap();
    }
    let hash_before = sha256_hex(&std::fs::read(&legacy_src).unwrap());

    let mut opts = MigrationOptions::default();
    opts.target_environment = "mainnet_live".into();
    opts.now_ms = T0 + 5_000;
    let report = Storage::migrate_sqlite_copy(&legacy_src, &migrated_copy, &opts).unwrap();
    assert_eq!(report.source_kind, "legacy_funding_arb_5ex");
    assert_eq!(report.to_version, CURRENT_SCHEMA_VERSION);
    assert_eq!(report.preserved_positions, 1);
    assert_eq!(report.preserved_funding_settlements, 1);
    assert_eq!(report.unattributed_records_created, 2);
    assert_eq!(hash_before, sha256_hex(&std::fs::read(&legacy_src).unwrap()));

    let storage = Storage::open_file(&migrated_copy).unwrap();
    let unattributed = storage.unattributed_records().unwrap();
    assert_eq!(unattributed.len(), 2);
    assert!(unattributed.iter().all(|u| u.status == "pending"));
    assert_eq!(storage.load_all().unwrap().funding_settlements.len(), 1);
}

/// R01 Acceptance Test:
/// Through TradingEngine + SingleWriterOms, create real tracked simulated orders for Account A and
/// Account B on the SAME venue (Venue::Bulk), then deliver trade fill #42 to both accounts.
/// Verify:
/// 1. Both fills are booked cleanly to their own orders/accounts without false dispute, and remain
///    1 each after duplicate delivery and restart.
/// 2. When B's order identifiers are stripped from fill #42, A's fill qty, fee, and position stay
///    completely unchanged while B's unresolved record stays traceable.
#[test]
fn r01_tracked_orders_on_same_venue_isolate_fill_42_and_missing_order_id_never_touches_other_account() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("r01_fill42_tracked.db");
    let t0 = T0;

    let acct_a = AccountKey::new("offline_sim", Venue::Bulk, "acct-a").unwrap();
    let acct_b = AccountKey::new("offline_sim", Venue::Bulk, "acct-b").unwrap();
    let acct_lt = AccountKey::new("offline_sim", Venue::Lighter, "acct-lt").unwrap();

    let gw_a = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_int(4)));
    gw_a.set_account_id(Some("acct-a"));
    gw_a.set_auto_fill_maker(false);
    gw_a.set_book(
        "SOL",
        Price::from_int(100).unwrap(),
        Price::from_int(101).unwrap(),
        Qty::from_int(50).unwrap(),
    );
    gw_a.set_time(t0);

    let gw_b = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_int(4)));
    gw_b.set_account_id(Some("acct-b"));
    gw_b.set_auto_fill_maker(false);
    gw_b.set_book(
        "SOL",
        Price::from_int(100).unwrap(),
        Price::from_int(101).unwrap(),
        Qty::from_int(50).unwrap(),
    );
    gw_b.set_time(t0);

    let gw_lt = Arc::new(SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO));
    gw_lt.set_account_id(Some("acct-lt"));
    gw_lt.set_book(
        "SOL",
        Price::from_int(100).unwrap(),
        Price::from_int(101).unwrap(),
        Qty::from_int(50).unwrap(),
    );
    gw_lt.set_time(t0);

    let (cid_a, oid_a, cid_b, oid_b);

    // Session 1: Create tracked orders on A and B, deliver fill #42 to both, duplicate, verify zero disputes.
    {
        let storage = Storage::open_file(&db_path).unwrap();
        let mut cfg = EngineConfig::default();
        cfg.execution_env = ExecutionEnvironment::OfflineSim;
        let mut engine = TradingEngine::recover(
            cfg,
            storage,
            Box::new(ScriptedRequestStrategy::new("strat-r01", vec![])),
            t0,
        )
        .unwrap();
        engine
            .register_gateway_for_account(acct_a.clone(), gw_a.clone())
            .unwrap();
        engine
            .register_gateway_for_account(acct_b.clone(), gw_b.clone())
            .unwrap();
        engine
            .register_gateway_for_account(acct_lt.clone(), gw_lt.clone())
            .unwrap();

        seed_market(&mut engine, "SOL", 100.5, t0, 1);
        engine.reconcile_snapshots(t0).unwrap();

        let mk_open = |pid: &str| StrategyIntent::OpenPair {
            pair_id: pid.into(),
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
            reason: "r01".into(),
        };

        let run_id = engine.run_id().to_string();
        engine
            .ems
            .execute_open_pair_owned(
                &mut engine.oms,
                &engine.market,
                mk_open("pair-a"),
                "strat-a".into(),
                run_id.clone(),
                "pair-a:long:bulk".into(),
                acct_a.clone(),
                "pair-a:short:lighter".into(),
                acct_lt.clone(),
                false,
                t0 + 10,
            )
            .unwrap();
        engine
            .ems
            .execute_open_pair_owned(
                &mut engine.oms,
                &engine.market,
                mk_open("pair-b"),
                "strat-b".into(),
                run_id,
                "pair-b:long:bulk".into(),
                acct_b.clone(),
                "pair-b:short:lighter".into(),
                acct_lt.clone(),
                false,
                t0 + 20,
            )
            .unwrap();
        engine.flush_execution_fills().unwrap();

        let ord_a = engine
            .oms
            .orders()
            .values()
            .find(|o| o.pair_id == "pair-a" && o.venue == Venue::Bulk)
            .cloned()
            .expect("tracked order A");
        let ord_b = engine
            .oms
            .orders()
            .values()
            .find(|o| o.pair_id == "pair-b" && o.venue == Venue::Bulk)
            .cloned()
            .expect("tracked order B");
        cid_a = ord_a.client_order_id.clone();
        oid_a = ord_a.exchange_order_id.clone();
        cid_b = ord_b.client_order_id.clone();
        oid_b = ord_b.exchange_order_id.clone();

        // Deliver fill #42 for Account A, then fill #42 for Account B!
        let fill_a = FillRecord {
            environment: acct_a.environment.clone(),
            venue: Venue::Bulk,
            account_id: acct_a.account_id.clone(),
            fill_id: "42".into(),
            client_order_id: Some(cid_a.clone()),
            exchange_order_id: oid_a.clone(),
            pair_id: Some("pair-a".into()),
            symbol: "SOL".into(),
            side: Side::Buy,
            qty: Qty::from_int(1).unwrap(),
            price: Price::from_int(100).unwrap(),
            fee_status: FeeStatus::Reported(Usd::from_cents(10)),
            settle_ts_ms: t0 + 100,
            backfill_ts_ms: t0 + 100,
        };
        let fill_b = FillRecord {
            environment: acct_b.environment.clone(),
            venue: Venue::Bulk,
            account_id: acct_b.account_id.clone(),
            fill_id: "42".into(),
            client_order_id: Some(cid_b.clone()),
            exchange_order_id: oid_b.clone(),
            pair_id: Some("pair-b".into()),
            symbol: "SOL".into(),
            side: Side::Buy,
            qty: Qty::from_int(1).unwrap(),
            price: Price::from_int(100).unwrap(),
            fee_status: FeeStatus::Reported(Usd::from_cents(20)),
            settle_ts_ms: t0 + 110,
            backfill_ts_ms: t0 + 110,
        };

        // First delivery + duplicate redelivery for both accounts
        engine
            .on_event_at(CoreEvent::TradeFill(fill_a.clone()), t0 + 100)
            .unwrap();
        engine
            .on_event_at(CoreEvent::TradeFill(fill_b.clone()), t0 + 110)
            .unwrap();
        engine
            .on_event_at(CoreEvent::TradeFill(fill_a), t0 + 120)
            .unwrap();
        engine
            .on_event_at(CoreEvent::TradeFill(fill_b), t0 + 130)
            .unwrap();

        assert!(
            !engine
                .oms
                .reconcile_locks()
                .keys()
                .any(|k| k.contains("disputed")),
            "valid fill #42 on A and B must NOT trigger false dispute: {:?}",
            engine.oms.reconcile_locks()
        );
        assert_eq!(engine.oms.order(&cid_a).unwrap().cum_filled_qty, Qty::from_int(1).unwrap());
        assert_eq!(engine.oms.order(&cid_b).unwrap().cum_filled_qty, Qty::from_int(1).unwrap());
        assert_eq!(engine.oms.position("pair-a").unwrap().long_qty, Qty::from_int(1).unwrap());
        assert_eq!(engine.oms.position("pair-b").unwrap().long_qty, Qty::from_int(1).unwrap());
        assert_eq!(engine.ledger.fills_for_account(&acct_a).len(), 1);
        assert_eq!(engine.ledger.fills_for_account(&acct_b).len(), 1);
    }

    // Session 2: Restart from SQLite -> still 1 fill each, zero disputes
    {
        let storage = Storage::open_file(&db_path).unwrap();
        let mut cfg = EngineConfig::default();
        cfg.execution_env = ExecutionEnvironment::OfflineSim;
        let engine = TradingEngine::recover(
            cfg,
            storage,
            Box::new(ScriptedRequestStrategy::new("strat-r01", vec![])),
            t0 + 200,
        )
        .unwrap();
        assert_eq!(engine.ledger.fills_for_account(&acct_a).len(), 1);
        assert_eq!(engine.ledger.fills_for_account(&acct_b).len(), 1);
        assert!(
            !engine
                .oms
                .reconcile_locks()
                .keys()
                .any(|k| k.contains("disputed")),
            "no false disputes after restart"
        );
    }

    // Part 2: Strip B's order identifiers -> A's qty, fee, and position MUST stay untouched;
    // B's fill #42 without order IDs stays isolated & traceable on B!
    let db_path2 = dir.path().join("r01_missing_b_ids.db");
    {
        let gw_a2 = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_int(4)));
        gw_a2.set_account_id(Some("acct-a"));
        gw_a2.set_auto_fill_maker(false);
        gw_a2.set_book("SOL", Price::from_int(100).unwrap(), Price::from_int(101).unwrap(), Qty::from_int(50).unwrap());
        gw_a2.set_time(t0);
        let gw_b2 = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_int(4)));
        gw_b2.set_account_id(Some("acct-b"));
        gw_b2.set_auto_fill_maker(false);
        gw_b2.set_book("SOL", Price::from_int(100).unwrap(), Price::from_int(101).unwrap(), Qty::from_int(50).unwrap());
        gw_b2.set_time(t0);
        let gw_lt2 = Arc::new(SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO));
        gw_lt2.set_account_id(Some("acct-lt"));
        gw_lt2.set_book("SOL", Price::from_int(100).unwrap(), Price::from_int(101).unwrap(), Qty::from_int(50).unwrap());
        gw_lt2.set_time(t0);

        let storage = Storage::open_file(&db_path2).unwrap();
        let mut cfg = EngineConfig::default();
        cfg.execution_env = ExecutionEnvironment::OfflineSim;
        let mut engine = TradingEngine::recover(
            cfg,
            storage,
            Box::new(ScriptedRequestStrategy::new("strat-r01-2", vec![])),
            t0,
        )
        .unwrap();
        engine
            .register_gateway_for_account(acct_a.clone(), gw_a2)
            .unwrap();
        engine
            .register_gateway_for_account(acct_b.clone(), gw_b2)
            .unwrap();
        engine
            .register_gateway_for_account(acct_lt.clone(), gw_lt2)
            .unwrap();
        seed_market(&mut engine, "SOL", 100.5, t0, 1);
        engine.reconcile_snapshots(t0).unwrap();

        let mk_open = |pid: &str| StrategyIntent::OpenPair {
            pair_id: pid.into(),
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
            reason: "r01-2".into(),
        };
        let run_id = engine.run_id().to_string();
        engine
            .ems
            .execute_open_pair_owned(
                &mut engine.oms,
                &engine.market,
                mk_open("pair-a2"),
                "strat-a".into(),
                run_id.clone(),
                "pair-a2:long:bulk".into(),
                acct_a.clone(),
                "pair-a2:short:lighter".into(),
                acct_lt.clone(),
                false,
                t0 + 10,
            )
            .unwrap();
        engine
            .ems
            .execute_open_pair_owned(
                &mut engine.oms,
                &engine.market,
                mk_open("pair-b2"),
                "strat-b".into(),
                run_id,
                "pair-b2:long:bulk".into(),
                acct_b.clone(),
                "pair-b2:short:lighter".into(),
                acct_lt.clone(),
                false,
                t0 + 20,
            )
            .unwrap();
        engine.flush_execution_fills().unwrap();

        let ord_a = engine
            .oms
            .orders()
            .values()
            .find(|o| o.pair_id == "pair-a2" && o.venue == Venue::Bulk)
            .cloned()
            .unwrap();
        let fill_a = FillRecord {
            environment: acct_a.environment.clone(),
            venue: Venue::Bulk,
            account_id: acct_a.account_id.clone(),
            fill_id: "42".into(),
            client_order_id: Some(ord_a.client_order_id.clone()),
            exchange_order_id: ord_a.exchange_order_id.clone(),
            pair_id: Some("pair-a2".into()),
            symbol: "SOL".into(),
            side: Side::Buy,
            qty: Qty::from_int(1).unwrap(),
            price: Price::from_int(100).unwrap(),
            fee_status: FeeStatus::Reported(Usd::from_cents(10)),
            settle_ts_ms: t0 + 100,
            backfill_ts_ms: t0 + 100,
        };
        engine
            .on_event_at(CoreEvent::TradeFill(fill_a), t0 + 100)
            .unwrap();

        let a_qty_before = engine.oms.position("pair-a2").unwrap().long_qty;
        let a_fee_before = engine.oms.order(&ord_a.client_order_id).unwrap().fee_status;

        // Now deliver fill #42 on Account B with NO order identifiers!
        let fill_b_noid = FillRecord {
            environment: acct_b.environment.clone(),
            venue: Venue::Bulk,
            account_id: acct_b.account_id.clone(),
            fill_id: "42".into(),
            client_order_id: None,
            exchange_order_id: None,
            pair_id: None,
            symbol: "SOL".into(),
            side: Side::Buy,
            qty: Qty::from_int(1).unwrap(),
            price: Price::from_int(100).unwrap(),
            fee_status: FeeStatus::Reported(Usd::from_cents(35)),
            settle_ts_ms: t0 + 110,
            backfill_ts_ms: t0 + 110,
        };
        engine
            .on_event_at(CoreEvent::TradeFill(fill_b_noid), t0 + 110)
            .unwrap();

        // Account A's qty, fee, and position MUST be completely unchanged!
        assert_eq!(engine.oms.position("pair-a2").unwrap().long_qty, a_qty_before);
        assert_eq!(engine.oms.order(&ord_a.client_order_id).unwrap().fee_status, a_fee_before);
        assert_eq!(engine.ledger.fills_for_account(&acct_a).len(), 1);
        // Account B's fill #42 without order IDs MUST be held/traceable on Account B!
        assert!(
            engine.ledger.get_fill_for_account(&acct_b, "42").is_some(),
            "Account B's unresolved fill #42 must be retained & traceable on Account B"
        );
    }
}

/// R04 Acceptance Test (after fix):
/// Empty DB readonly startup bootstrap (`bootstrap_readonly_history_for_accounts`) imports 1 fill,
/// followed by regular engine backfill reading the same fill, then restart.
/// Real account holds exactly 1 fill, default account has 0 copies, fees & position count once!
#[test]
fn r04_readonly_bootstrap_then_backfill_and_restart_has_single_fill_no_default_duplicate() {
    use trading_core::bootstrap::{
        bootstrap_readonly_history_for_accounts, build_readonly_readers_map,
    };

    let dir = tempdir().unwrap();
    let db_path = dir.path().join("r04_bootstrap_unified.db");
    let t0 = T0;
    let real_acct = AccountKey::new("paper", Venue::Bulk, "acct-real-a").unwrap();
    let default_acct = AccountKey::legacy_default(Venue::Bulk);

    let gw = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO));
    gw.set_account_id(Some("acct-real-a"));
    gw.set_time(t0);
    gw.set_margin(Usd::from_dollars(10_000), Usd::from_dollars(9_000));
    gw.push_external_fill(FillRecord {
        environment: "default".into(),
        venue: Venue::Bulk,
        account_id: "default".into(),
        fill_id: "fill-r04-1".into(),
        client_order_id: None,
        exchange_order_id: Some("oid-r04-1".into()),
        pair_id: None,
        symbol: "SOL".into(),
        side: Side::Buy,
        qty: Qty::from_int(2).unwrap(),
        price: Price::from_int(150).unwrap(),
        fee_status: FeeStatus::Reported(Usd::from_cents(100)),
        settle_ts_ms: t0 - 1_000,
        backfill_ts_ms: t0 - 1_000,
    });

    // Unified R04 startup bootstrap (exact code path called by `live_runner.rs`)
    {
        let mut storage = Storage::open_file(&db_path).unwrap();
        let readers =
            build_readonly_readers_map(ExecutionEnvironment::Paper, [gw.clone()]).unwrap();
        assert!(readers.contains_key(&real_acct));
        let summary = bootstrap_readonly_history_for_accounts(
            &mut storage,
            ExecutionEnvironment::Paper,
            &readers,
            t0,
        )
        .unwrap();
        assert!(!summary.skipped_non_empty_db);
        assert_eq!(summary.fills_persisted, 1);
        assert_eq!(summary.watermarks_persisted, 1);
        assert_eq!(summary.balance_baselines_persisted, 1);
    }

    // Subsequent regular engine backfill using real AccountKey (paper:bulk:acct-real-a)
    {
        let storage = Storage::open_file(&db_path).unwrap();
        let mut cfg = EngineConfig::default();
        cfg.execution_env = ExecutionEnvironment::Paper;
        let mut engine = TradingEngine::recover(
            cfg,
            storage,
            Box::new(ScriptedRequestStrategy::new("strat-r04", vec![])),
            t0 + 1_000,
        )
        .unwrap();
        engine
            .register_gateway_for_account(real_acct.clone(), gw.clone())
            .unwrap();
        engine.on_tick(t0 + 1_000).unwrap();
    }

    // Restart and inspect persisted ledger
    {
        let storage = Storage::open_file(&db_path).unwrap();
        let mut cfg = EngineConfig::default();
        cfg.execution_env = ExecutionEnvironment::Paper;
        let engine = TradingEngine::recover(
            cfg,
            storage,
            Box::new(ScriptedRequestStrategy::new("strat-r04", vec![])),
            t0 + 2_000,
        )
        .unwrap();
        assert_eq!(
            engine.ledger.fills_for_account(&default_acct).len(),
            0,
            "default account must have ZERO duplicate copies"
        );
        assert_eq!(
            engine.ledger.fills_for_account(&real_acct).len(),
            1,
            "real account must have exactly ONE fill"
        );
        assert_eq!(
            engine.ledger.total_fees(),
            Usd::from_cents(100),
            "fees must be counted exactly once ($1.00)"
        );
        let summaries = engine.ledger.account_currency_summaries(&real_acct);
        assert_eq!(summaries.len(), 1);
        assert_eq!(summaries[0].fill_count, 1);
        assert_eq!(summaries[0].actual_fees_paid, Usd::from_cents(100));
    }
}

/// R04 Acceptance Test:
/// - Two accounts on the SAME venue both have fill ID "42" -> `build_readonly_readers_map` keeps
///   both via full `AccountKey`, bootstrap persists both without collision, backfill & restart preserve both.
/// - Missing, `"default"`, or conflicting gateway identities fail closed with explicit errors.
/// - Copy-based historical default-account audit/migration deduplicates provable duplicates, migrates
///   provable records, leaves ambiguous records in `unattributed_records`, never touches source DB,
///   and is idempotent on repeat runs.
#[test]
fn r04_same_venue_multi_account_fill_42_identity_validation_and_default_copy_audit() {
    use std::collections::BTreeMap;
    use trading_core::bootstrap::{
        audit_and_migrate_default_account_records_on_copy, bootstrap_readonly_history_for_accounts,
        build_readonly_readers_map, resolve_gateway_account_key,
    };
    use trading_core::storage::AtomicWriteBatch;

    let dir = tempdir().unwrap();
    let t0 = T0;
    let acct_a = AccountKey::new("paper", Venue::Bulk, "acct-a").unwrap();
    let acct_b = AccountKey::new("paper", Venue::Bulk, "acct-b").unwrap();

    // 1. Missing / default / conflicting identities fail closed!
    let gw_missing = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO));
    gw_missing.set_account_id(None::<&str>);
    assert!(resolve_gateway_account_key(ExecutionEnvironment::Paper, gw_missing.as_ref()).is_err());
    let gw_default = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO));
    gw_default.set_account_id(Some("default"));
    assert!(resolve_gateway_account_key(ExecutionEnvironment::Paper, gw_default.as_ref()).is_err());

    let gw_a = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO));
    gw_a.set_account_id(Some("acct-a"));
    gw_a.set_time(t0);
    gw_a.set_margin(Usd::from_dollars(10_000), Usd::from_dollars(9_000));
    gw_a.push_external_fill(FillRecord {
        environment: "default".into(),
        venue: Venue::Bulk,
        account_id: "default".into(),
        fill_id: "42".into(),
        client_order_id: None,
        exchange_order_id: Some("oid-a-42".into()),
        pair_id: None,
        symbol: "SOL".into(),
        side: Side::Buy,
        qty: Qty::from_int(1).unwrap(),
        price: Price::from_int(100).unwrap(),
        fee_status: FeeStatus::Reported(Usd::from_cents(25)),
        settle_ts_ms: t0 - 1_000,
        backfill_ts_ms: t0 - 1_000,
    });

    let gw_b = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO));
    gw_b.set_account_id(Some("acct-b"));
    gw_b.set_time(t0);
    gw_b.set_margin(Usd::from_dollars(12_000), Usd::from_dollars(11_000));
    gw_b.push_external_fill(FillRecord {
        environment: "default".into(),
        venue: Venue::Bulk,
        account_id: "default".into(),
        fill_id: "42".into(),
        client_order_id: None,
        exchange_order_id: Some("oid-b-42".into()),
        pair_id: None,
        symbol: "SOL".into(),
        side: Side::Sell,
        qty: Qty::from_int(3).unwrap(),
        price: Price::from_int(101).unwrap(),
        fee_status: FeeStatus::Reported(Usd::from_cents(45)),
        settle_ts_ms: t0 - 900,
        backfill_ts_ms: t0 - 900,
    });

    // Duplicate AccountKey in readers map fails closed
    assert!(build_readonly_readers_map(ExecutionEnvironment::Paper, [gw_a.clone(), gw_a.clone()]).is_err());

    // Conflicting map key vs gateway identity fails closed
    let mut bad_readers = BTreeMap::new();
    bad_readers.insert(acct_a.clone(), gw_b.clone());
    let mut mem_storage = Storage::open_in_memory().unwrap();
    assert!(bootstrap_readonly_history_for_accounts(
        &mut mem_storage,
        ExecutionEnvironment::Paper,
        &bad_readers,
        t0,
    )
    .is_err());

    // 2. Same-venue two accounts with fill #42 -> both preserved and attributed properly!
    let db_multi = dir.path().join("r04_multi_acct_42.db");
    {
        let mut storage = Storage::open_file(&db_multi).unwrap();
        let readers =
            build_readonly_readers_map(ExecutionEnvironment::Paper, [gw_a.clone(), gw_b.clone()])
                .unwrap();
        assert_eq!(readers.len(), 2);
        let summary = bootstrap_readonly_history_for_accounts(
            &mut storage,
            ExecutionEnvironment::Paper,
            &readers,
            t0,
        )
        .unwrap();
        assert_eq!(summary.fills_persisted, 2);
        assert_eq!(summary.watermarks_persisted, 2);
        assert_eq!(summary.balance_baselines_persisted, 2);
    }
    {
        let storage = Storage::open_file(&db_multi).unwrap();
        let mut cfg = EngineConfig::production_aligned();
        cfg.execution_env = ExecutionEnvironment::Paper;
        let mut engine = TradingEngine::recover(
            cfg,
            storage,
            Box::new(ScriptedRequestStrategy::new("strat-r04-multi", vec![])),
            t0 + 1_000,
        )
        .unwrap();
        engine
            .register_gateway_for_account(acct_a.clone(), gw_a.clone())
            .unwrap();
        engine
            .register_gateway_for_account(acct_b.clone(), gw_b.clone())
            .unwrap();
        engine.on_tick(t0 + 1_000).unwrap();

        let fa = engine.ledger.get_fill_for_account(&acct_a, "42").unwrap();
        let fb = engine.ledger.get_fill_for_account(&acct_b, "42").unwrap();
        assert_eq!(fa.qty, Qty::from_int(1).unwrap());
        assert_eq!(fb.qty, Qty::from_int(3).unwrap());
        assert_eq!(
            engine
                .ledger
                .fills_for_account(&AccountKey::legacy_default(Venue::Bulk))
                .len(),
            0
        );
        assert_eq!(engine.ledger.total_fees(), Usd::from_cents(70));
    }

    // 3. Copy-based audit & migration of historical default-account records
    let legacy_src = dir.path().join("r04_legacy_default_src.db");
    let copy_1 = dir.path().join("r04_legacy_default_copy1.db");
    let copy_2 = dir.path().join("r04_legacy_default_copy2.db");
    let lt_real = AccountKey::new("paper", Venue::Lighter, "acct-lt-only").unwrap();
    {
        let mut s = Storage::open_file(&legacy_src).unwrap();
        // Bulk (2 accounts -> ambiguous!): default fill stays unattributed
        let f_bulk_def = FillRecord {
            environment: "default".into(),
            venue: Venue::Bulk,
            account_id: "default".into(),
            fill_id: "ambig-1".into(),
            client_order_id: None,
            exchange_order_id: Some("oid-ambig".into()),
            pair_id: None,
            symbol: "SOL".into(),
            side: Side::Buy,
            qty: Qty::from_int(1).unwrap(),
            price: Price::from_int(100).unwrap(),
            fee_status: FeeStatus::Reported(Usd::from_cents(10)),
            settle_ts_ms: t0 - 5_000,
            backfill_ts_ms: t0 - 5_000,
        };
        // Lighter (1 provable account): 1 duplicate of real row + 1 unique default row
        let f_lt_real = FillRecord {
            environment: lt_real.environment.clone(),
            venue: Venue::Lighter,
            account_id: lt_real.account_id.clone(),
            fill_id: "dup-1".into(),
            client_order_id: None,
            exchange_order_id: Some("oid-dup".into()),
            pair_id: None,
            symbol: "SOL".into(),
            side: Side::Sell,
            qty: Qty::from_int(2).unwrap(),
            price: Price::from_int(100).unwrap(),
            fee_status: FeeStatus::Reported(Usd::from_cents(50)),
            settle_ts_ms: t0 - 4_000,
            backfill_ts_ms: t0 - 4_000,
        };
        let f_lt_def_dup = FillRecord {
            environment: "default".into(),
            account_id: "default".into(),
            ..f_lt_real.clone()
        };
        let f_lt_def_unique = FillRecord {
            environment: "default".into(),
            venue: Venue::Lighter,
            account_id: "default".into(),
            fill_id: "mig-1".into(),
            client_order_id: None,
            exchange_order_id: Some("oid-mig".into()),
            pair_id: None,
            symbol: "SOL".into(),
            side: Side::Buy,
            qty: Qty::from_int(1).unwrap(),
            price: Price::from_int(100).unwrap(),
            fee_status: FeeStatus::Reported(Usd::from_cents(20)),
            settle_ts_ms: t0 - 3_000,
            backfill_ts_ms: t0 - 3_000,
        };
        let mut batch = AtomicWriteBatch::default();
        batch.fills = vec![&f_bulk_def, &f_lt_real, &f_lt_def_dup, &f_lt_def_unique];
        s.commit_batch(&batch).unwrap();
    }
    let src_bytes_before = std::fs::read(&legacy_src).unwrap();
    let mut provable = BTreeMap::new();
    provable.insert(Venue::Bulk, vec![acct_a.clone(), acct_b.clone()]); // ambiguous (>1)
    provable.insert(Venue::Lighter, vec![lt_real.clone()]); // single provable account

    let rep1 = audit_and_migrate_default_account_records_on_copy(
        &legacy_src,
        &copy_1,
        &provable,
        t0 + 5_000,
    )
    .unwrap();
    assert_eq!(
        std::fs::read(&legacy_src).unwrap(),
        src_bytes_before,
        "source DB must remain byte-for-byte untouched"
    );
    assert_eq!(rep1.default_fills_scanned, 3);
    assert_eq!(rep1.fills_deduplicated, 1);
    assert_eq!(rep1.fills_migrated, 1);
    assert_eq!(rep1.records_queued_unattributed, 1);
    assert_eq!(rep1.total_fills_before, 4);
    assert_eq!(rep1.total_fills_after, 3);
    assert_eq!(rep1.total_fees_before, Usd::from_cents(130)); // double-counted 50c
    assert_eq!(rep1.total_fees_after, Usd::from_cents(80)); // exact single-counted fees!

    let s_after = Storage::open_file(&copy_1).unwrap();
    let unattr: Vec<_> = s_after
        .unattributed_records()
        .unwrap()
        .into_iter()
        .filter(|u| u.status == "pending")
        .collect();
    assert_eq!(unattr.len(), 1);
    assert_eq!(unattr[0].record_key, "ambig-1");
    drop(s_after);

    // Repeat run on migrated copy MUST be idempotent (0 new migrations/dedups; totals unchanged)
    let rep2 = audit_and_migrate_default_account_records_on_copy(
        &copy_1,
        &copy_2,
        &provable,
        t0 + 6_000,
    )
    .unwrap();
    assert_eq!(rep2.fills_deduplicated, 0);
    assert_eq!(rep2.fills_migrated, 0);
    assert_eq!(rep2.total_fills_before, 3);
    assert_eq!(rep2.total_fills_after, 3);
    assert_eq!(rep2.total_fees_before, Usd::from_cents(80));
    assert_eq!(rep2.total_fees_after, Usd::from_cents(80));
}
