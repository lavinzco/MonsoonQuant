//! Simulated `live_runner` Entrypoint Integration Tests (R03 + R04).
//!
//! Exercises the exact initialization sequence executed by `src/bin/live_runner.rs`:
//! 1. Parse `EngineConfig::try_from_arb5_toml_str` + `FundingArbConfig::try_from_arb5_toml_str`
//!    (`enforce_balance_reconciliation == true`!).
//! 2. Build multi-account reader map via `bootstrap::build_readonly_readers_map`.
//! 3. Execute `bootstrap::bootstrap_readonly_history_for_accounts` on a fresh SQLite DB.
//! 4. Recover `TradingEngine` + register gateways + run `on_tick` / `reconcile_snapshots`.
//! 5. Restart from the same SQLite DB (confirming bootstrap is skipped without rebasing),
//!    and verify BOTH R03 (-$500 balance mismatch before & after restart, incomplete-reconcile
//!    isolation) AND R04 (zero default-account duplicates, multi-account fill #42 isolation).

use std::sync::Arc;
use tempfile::tempdir;
use trading_core::bootstrap::{
    bootstrap_readonly_history_for_accounts, build_readonly_readers_map,
};
use trading_core::engine::{EngineConfig, TradingEngine};
use trading_core::fixed::{Bps, Price, Qty, Usd};
use trading_core::model::{
    AccountDiscrepancy, AccountKey, BalanceBasis, BalanceReconcileScope, BalanceReconcileStatus,
    FeeStatus, FillRecord, Side, Venue,
};
use trading_core::sim::SimExchange;
use trading_core::storage::Storage;
use trading_core::strategies::funding_arb::{FundingArbConfig, FundingArbStrategy};
use trading_core::strategies::ExecutionEnvironment;

const SAMPLE_LIVE_RUNNER_TOML: &str = r#"
[transport]
stale_book_ms = 5000
stale_funding_ms = 30000

[strategy]
execution_mode = "maker_taker"
maker_quote_timeout_ms = 8000
taker_max_slippage_bps = 15
unhedged_timeout_ms = 5000
maker_exit_enabled = true
eval_interval_ms = 1000

[risk]
hourly_stop_loss_usd = 50.0
daily_stop_loss_usd = 150.0
max_unhedged_usd = 200.0
max_pair_notional_usd = 1000.0
max_venue_notional_usd = 5000.0
max_gross_notional_usd = 10000.0
max_concurrent_pairs = 5
l1_min_free_margin_ratio = 0.20
l2_equity_ratio = 0.85
l3_equity_ratio = 0.70

[venues.bulk]
enabled = true
allow_passive_maker = true
allow_passive_reduce_maker = true
allow_taker = true

[venues.lighter]
enabled = true
allow_passive_maker = false
allow_passive_reduce_maker = false
allow_taker = true
"#;

/// End-to-end simulated `live_runner` startup & restart integration test for R03 + R04:
/// - Session 1: fresh DB -> TOML config parse -> `build_readonly_readers_map` ->
///   `bootstrap_readonly_history_for_accounts` (captures opening $10,000 baseline + historical fill
///   with unified `AccountKey`) -> `TradingEngine::recover` -> `reconcile_snapshots` -> clean!
/// - Unexplained drop from $10,000 to $9,500 -> `-$500` `BalanceMismatch` detected immediately.
/// - Session 2 (restart): `bootstrap_readonly_history_for_accounts` skips non-empty DB without
///   overwriting the $10,000 baseline -> `TradingEngine::recover` -> `reconcile_snapshots` ->
///   `-$500` `BalanceMismatch` STILL detected, zero default-account fill duplicates, fees counted once!
#[test]
fn live_runner_init_path_persists_baseline_catches_minus_500_across_restart_and_unifies_account_keys(
) {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("live_runner_sim_state.db");
    let t0 = 1_700_000_000_000i64;

    let acct_bulk_a = AccountKey::new("paper", Venue::Bulk, "bulk-sub-a").unwrap();
    let acct_bulk_b = AccountKey::new("paper", Venue::Bulk, "bulk-sub-b").unwrap();
    let acct_lighter = AccountKey::new("paper", Venue::Lighter, "lighter-77").unwrap();

    let gw_bulk_a = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO));
    gw_bulk_a.set_account_id(Some("bulk-sub-a"));
    gw_bulk_a.set_time(t0);
    gw_bulk_a.set_margin(Usd::from_dollars(10_000), Usd::from_dollars(9_000));
    gw_bulk_a.push_external_fill(FillRecord {
        environment: "default".into(),
        venue: Venue::Bulk,
        account_id: "default".into(),
        fill_id: "42".into(),
        client_order_id: None,
        exchange_order_id: Some("oid-bulk-a-42".into()),
        pair_id: None,
        symbol: "SOL".into(),
        side: Side::Buy,
        qty: Qty::from_int(1).unwrap(),
        price: Price::from_int(100).unwrap(),
        fee_status: FeeStatus::Reported(Usd::from_cents(50)),
        settle_ts_ms: t0 - 2_000,
        backfill_ts_ms: t0 - 2_000,
    });

    // Second account on the SAME venue (Bulk) with identical fill_id "42"
    let gw_bulk_b = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO));
    gw_bulk_b.set_account_id(Some("bulk-sub-b"));
    gw_bulk_b.set_time(t0);
    gw_bulk_b.set_margin(Usd::from_dollars(8_000), Usd::from_dollars(7_200));
    gw_bulk_b.push_external_fill(FillRecord {
        environment: "default".into(),
        venue: Venue::Bulk,
        account_id: "default".into(),
        fill_id: "42".into(),
        client_order_id: None,
        exchange_order_id: Some("oid-bulk-b-42".into()),
        pair_id: None,
        symbol: "SOL".into(),
        side: Side::Sell,
        qty: Qty::from_int(2).unwrap(),
        price: Price::from_int(101).unwrap(),
        fee_status: FeeStatus::Reported(Usd::from_cents(75)),
        settle_ts_ms: t0 - 1_500,
        backfill_ts_ms: t0 - 1_500,
    });

    let gw_lighter = Arc::new(SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO));
    gw_lighter.set_account_id(Some("lighter-77"));
    gw_lighter.set_time(t0);
    gw_lighter.set_margin(Usd::from_dollars(15_000), Usd::from_dollars(14_000));

    // --- Session 1: exact `live_runner.rs` ReadOnly startup sequence ---
    {
        let mut engine_cfg = EngineConfig::try_from_arb5_toml_str(SAMPLE_LIVE_RUNNER_TOML).unwrap();
        assert!(
            engine_cfg.enforce_balance_reconciliation,
            "live_runner TOML config must enforce balance reconciliation by default"
        );
        engine_cfg.execution_env = ExecutionEnvironment::Paper;
        let strat_cfg = FundingArbConfig::try_from_arb5_toml_str(SAMPLE_LIVE_RUNNER_TOML).unwrap();
        let strategy = Box::new(FundingArbStrategy::new(strat_cfg));

        let mut storage = Storage::open_file(&db_path).unwrap();
        let readers = build_readonly_readers_map(
            engine_cfg.execution_env,
            [gw_bulk_a.clone(), gw_bulk_b.clone(), gw_lighter.clone()],
        )
        .unwrap();
        assert_eq!(readers.len(), 3);

        let summary = bootstrap_readonly_history_for_accounts(
            &mut storage,
            engine_cfg.execution_env,
            &readers,
            t0,
        )
        .unwrap();
        assert!(!summary.skipped_non_empty_db);
        assert_eq!(summary.fills_persisted, 2);
        assert_eq!(summary.balance_baselines_persisted, 3);

        let mut engine = TradingEngine::recover(engine_cfg, storage, strategy, t0).unwrap();
        for (acct, gw) in readers {
            engine.register_gateway_for_account(acct, gw).unwrap();
        }

        // Initial reconcile: $10,000 opening baseline (pre-cutoff fill at t0 - 2_000 NOT double-counted!)
        engine.reconcile_snapshots(t0).unwrap();
        let rep_a0 = engine.account_reconcile_report(&acct_bulk_a).unwrap();
        assert!(rep_a0.is_clean, "opening reconcile should be clean: {rep_a0:?}");
        assert_eq!(rep_a0.balance_status, BalanceReconcileStatus::Verified);
        assert_eq!(rep_a0.balance_basis, BalanceBasis::EquityWithUnrealized);
        assert_eq!(rep_a0.balance_scope, BalanceReconcileScope::TotalEquityOnly);

        // Regular backfill tick re-reads history -> MUST NOT duplicate fills or fees
        engine.on_tick(t0 + 2_000).unwrap();
        assert_eq!(engine.ledger.fills_for_account(&acct_bulk_a).len(), 1);
        assert_eq!(engine.ledger.fills_for_account(&acct_bulk_b).len(), 1);
        assert_eq!(
            engine
                .ledger
                .fills_for_account(&AccountKey::legacy_default(Venue::Bulk))
                .len(),
            0
        );
        assert_eq!(engine.ledger.total_fees(), Usd::from_cents(125));

        // Now Bulk Account A drops unexpectedly from $10,000 -> $9,500 (-$500)
        gw_bulk_a.set_time(t0 + 5_000);
        gw_bulk_b.set_time(t0 + 5_000);
        gw_lighter.set_time(t0 + 5_000);
        gw_bulk_a.set_margin(Usd::from_dollars(9_500), Usd::from_dollars(8_500));
        engine.reconcile_snapshots(t0 + 5_000).unwrap();

        let rep_a1 = engine.account_reconcile_report(&acct_bulk_a).unwrap();
        let rep_b1 = engine.account_reconcile_report(&acct_bulk_b).unwrap();
        assert!(!rep_a1.is_clean);
        assert_eq!(rep_a1.balance_status, BalanceReconcileStatus::Mismatch);
        assert!(rep_a1.new_risk_restricted);
        assert!(rep_a1.cancel_and_reduce_allowed);
        assert!(rep_a1.discrepancies.iter().any(|d| matches!(
            d,
            AccountDiscrepancy::BalanceMismatch { currency, diff, .. }
            if currency == "USD" && *diff == -Usd::from_dollars(500)
        )));
        assert!(rep_b1.is_clean, "Account B must stay clean when Account A drops -$500");
    }

    // --- Session 2: Restart via exact same `live_runner.rs` init path ---
    gw_bulk_a.set_time(t0 + 10_000);
    gw_bulk_b.set_time(t0 + 10_000);
    gw_lighter.set_time(t0 + 10_000);
    {
        let mut engine_cfg = EngineConfig::try_from_arb5_toml_str(SAMPLE_LIVE_RUNNER_TOML).unwrap();
        engine_cfg.execution_env = ExecutionEnvironment::Paper;
        let strat_cfg = FundingArbConfig::try_from_arb5_toml_str(SAMPLE_LIVE_RUNNER_TOML).unwrap();
        let strategy = Box::new(FundingArbStrategy::new(strat_cfg));

        let mut storage = Storage::open_file(&db_path).unwrap();
        let readers = build_readonly_readers_map(
            engine_cfg.execution_env,
            [gw_bulk_a.clone(), gw_bulk_b.clone(), gw_lighter.clone()],
        )
        .unwrap();

        // Restart bootstrap MUST skip non-empty DB and NOT rebase $10,000 -> $9,500!
        let summary = bootstrap_readonly_history_for_accounts(
            &mut storage,
            engine_cfg.execution_env,
            &readers,
            t0 + 10_000,
        )
        .unwrap();
        assert!(summary.skipped_non_empty_db);

        let mut engine =
            TradingEngine::recover(engine_cfg, storage, strategy, t0 + 10_000).unwrap();
        for (acct, gw) in readers {
            engine.register_gateway_for_account(acct, gw).unwrap();
        }
        engine.reconcile_snapshots(t0 + 10_000).unwrap();
        engine.on_tick(t0 + 12_000).unwrap();

        let rep_a2 = engine.account_reconcile_report(&acct_bulk_a).unwrap();
        let rep_b2 = engine.account_reconcile_report(&acct_bulk_b).unwrap();
        assert!(
            !rep_a2.is_clean && rep_a2.balance_status == BalanceReconcileStatus::Mismatch,
            "after restart via live_runner init path, -$500 mismatch MUST persist: {rep_a2:?}"
        );
        assert!(rep_a2.discrepancies.iter().any(|d| matches!(
            d,
            AccountDiscrepancy::BalanceMismatch { currency, diff, .. }
            if currency == "USD" && *diff == -Usd::from_dollars(500)
        )));
        assert!(rep_b2.is_clean);
        assert!(engine.account_reconcile_report(&acct_lighter).unwrap().is_clean);
        assert_eq!(engine.ledger.fills_for_account(&acct_bulk_a).len(), 1);
        assert_eq!(engine.ledger.fills_for_account(&acct_bulk_b).len(), 1);
        assert_eq!(
            engine
                .ledger
                .fills_for_account(&AccountKey::legacy_default(Venue::Bulk))
                .len(),
            0
        );
        assert_eq!(engine.ledger.total_fees(), Usd::from_cents(125));
    }
}
