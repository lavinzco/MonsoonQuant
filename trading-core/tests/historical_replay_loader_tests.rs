//! Standardized Historical Replay Loader, `arb5_funding.toml` Config Loader & Data-Gap Tests.
//!
//! Strictly separates real local repository files (`config/arb5_funding.toml`, `audit/20261213/`)
//! and standard `proto/arb5_market_feed.schema.json` NDJSON streams from synthetic scenario tests.

use std::io::Cursor;
use std::path::Path;
use trading_core::model::{CoreEvent, Venue};
use trading_core::replay::{inspect_local_audit_historical_data, load_arb5_ndjson_events};
use trading_core::strategies::funding_arb::FundingArbConfig;

#[test]
fn load_real_arb5_funding_toml_aligns_production_parameters() {
    let toml_path = Path::new("../config/arb5_funding.toml");
    assert!(toml_path.exists(), "expected repo config/arb5_funding.toml");
    let raw = std::fs::read_to_string(toml_path).unwrap();
    let cfg = FundingArbConfig::from_arb5_toml_str(&raw);

    assert_eq!(cfg.min_persistence_ticks, 30);
    assert_eq!(cfg.exit_confirm_ticks, 300);
    assert_eq!(cfg.fast_exit_apr_pct_x100, -2_000);
    assert_eq!(cfg.fast_exit_confirm_ticks, 60);
    assert_eq!(cfg.max_payback_hours, 24);
    assert!(cfg.rwa_rth_only);
    assert!(cfg.scale_in_enabled);
    assert!(cfg.fees[Venue::Bulk.idx()].enabled);
    assert!(cfg.fees[Venue::Lighter.idx()].enabled);
    assert!(cfg.fees[Venue::EntropyHl.idx()].enabled);
    assert!(cfg.fees[Venue::Ondo.idx()].enabled);
    assert!(!cfg.fees[Venue::Arcus.idx()].enabled);
    assert!(!cfg.fees[Venue::Risex.idx()].enabled);
}

#[test]
fn parse_arb5_market_feed_ndjson_schema_events() {
    let ndjson = r#"
{"type":"arb5_book","venue":"bulk","symbol":"SOL","raw_symbol":"SOL-USD","bids":[[184.98,100.0]],"asks":[[185.02,100.0]],"mid":185.0,"spread_bps":2.16,"recv_ms":1700000000000,"seq":1}
{"type":"arb5_funding","venue":"lighter","symbol":"SOL","raw_symbol":"SOL","category":"crypto","rate_1h_dec":0.00025,"mark_px":185.0,"index_px":185.0,"funding_interval_h":1.0,"tick_size":0.01,"step_size":0.1,"min_qty":0.1,"min_notional":10.0,"recv_ms":1700000000000,"seq":2}
{"type":"feed_status","venue":"lighter","connected":false,"reason":"ws_eof","ws_recv_ms":1700000001000}
"#;
    let (events, summary) = load_arb5_ndjson_events(Cursor::new(ndjson)).unwrap();
    assert_eq!(summary.book_events, 1);
    assert_eq!(summary.funding_events, 1);
    assert_eq!(summary.status_events, 1);
    assert_eq!(summary.skipped_lines, 0);
    assert_eq!(events.len(), 3);
    assert!(matches!(events[0], CoreEvent::Book(_)));
    assert!(matches!(events[1], CoreEvent::Funding(_)));
    assert!(matches!(
        events[2],
        CoreEvent::VenueFeedDisconnected {
            venue: Venue::Lighter,
            ..
        }
    ));
}

#[test]
fn inspect_local_audit_directory_honestly_reports_data_and_missing_gaps() {
    let audit_dir = Path::new("../audit");
    let report = inspect_local_audit_historical_data(audit_dir);
    assert!(
        report.bulk_us500_funding_rows > 0,
        "real audit/20261213/bulk_US500.csv should be readable"
    );
    assert!(
        report.bulk_skhynix_funding_rows > 0,
        "real audit/20261213/bulk_SKHYNIX.csv should be readable"
    );
    // Honestly report that multi-venue L2 NDJSON recordings and private live fill logs are NOT present in repo!
    assert!(!report.has_arb5_ndjson_recording);
    assert!(!report.has_private_account_fill_logs);
    assert!(!report.missing_gaps.is_empty());
}

#[test]
fn replay_real_public_observations_only() {
    use trading_core::{
        fixed::{Price, Rate},
        market::MarketState,
        model::AssetCategory,
        replay::load_bulk_audit_funding_csv,
    };
    for (sym, rate) in [("US500", 0.0000125), ("SKHYNIX", 0.00018777)] {
        let rows = load_bulk_audit_funding_csv(
            Path::new(&format!("../audit/20261213/bulk_{sym}.csv")),
            sym,
            AssetCategory::Rwa,
        )
        .unwrap();
        assert_eq!(rows.len(), 50);
        assert_eq!(rows[0].recv_ms, 1796943600003);
        assert_eq!(rows[0].rate_1h, Rate::from_f64_lossy(rate).unwrap());
        assert!(rows.windows(2).all(|w| w[0].recv_ms < w[1].recv_ms));
        let mut m = MarketState::new(Default::default());
        for row in rows {
            assert_eq!(row.mark_px, Price::ZERO);
            m.on_funding(row.clone());
            assert_eq!(m.funding(Venue::Bulk, sym), Some(&row));
            assert!(m.check_book_usable(Venue::Bulk, sym, row.recv_ms).is_err());
        }
    }
}
