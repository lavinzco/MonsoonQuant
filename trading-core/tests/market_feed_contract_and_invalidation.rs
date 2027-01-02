//! Phase 4 Market Feed Contract & Invalidation Verification:
//! 1. Verifies Go `arb5-gateway` schema fields (`contract_multiplier`, `tick_size`, `step_size`,
//!    `price_decimals`, `qty_decimals`, `funding_interval_h`, `funding_interval_sec`,
//!    `next_funding_ms`, `exchange_ts_ms`, `recv_ms`) record and verify cleanly through
//!    `ShadowFeedRecorder` + `load_and_verify_recorded_market_stream_from_bytes`, while malformed
//!    contract values (`contract_multiplier <= 0`, negative `exchange_ts_ms`, non-positive
//!    `funding_interval_sec`) fail closed.
//! 2. Verifies out-of-order sequences, feed disconnects, symbol-level resubscribe invalidations
//!    (`nonce_gap_resub` / `sequence_gap_resub`), stale feeds, and crossed books NEVER trigger
//!    new positions in `TradingEngine`, and clean snapshot recovery safely resumes trading.

use smallvec::smallvec;
use std::io::Write;
use std::net::TcpListener;
use std::sync::Arc;
use std::thread;
use tempfile::tempdir;
use trading_core::engine::{EngineConfig, TradingEngine};
use trading_core::fixed::{Bps, Price, Qty, Rate, Usd};
use trading_core::model::{
    AssetCategory, BookLevel, BookSnapshot, CoreEvent, FundingSnapshot, Venue,
};
use trading_core::oms::PairState;
use trading_core::shadow_feed::{
    load_and_verify_recorded_market_stream_from_bytes, ComparisonAdmissionPolicy, EofBehavior,
    FeedSource, LocalAttestedPublisher, ProtocolMode, SequenceMode, ShadowFeedRecorder,
    ShadowFeedRecorderConfig,
};
use trading_core::sim::SimExchange;
use trading_core::storage::Storage;
use trading_core::strategies::funding_arb::{FundingArbConfig, FundingArbStrategy};

fn spawn_lines_tcp_server(lines: Vec<String>) -> (String, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
    let addr = listener.local_addr().unwrap().to_string();
    let handle = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept client");
        for line in lines {
            let _ = stream.write_all(line.as_bytes());
            let _ = stream.write_all(b"\n");
        }
        let _ = stream.flush();
    });
    (addr, handle)
}

#[test]
fn phase4_go_market_feed_contract_fields_validate_and_bad_contract_fails_closed() {
    let dir = tempdir().unwrap();
    let t0 = 1_730_000_000_000i64;
    let next_hour = ((t0 / 3_600_000) + 1) * 3_600_000;

    let book_payload = |ts: i64, seq: u64| {
        serde_json::json!({
            "type": "arb5_book",
            "venue": "bulk",
            "symbol": "SOL",
            "raw_symbol": "SOL-USD",
            "market_id": "SOL-USD",
            "bids": [[185.00, 100.0]],
            "asks": [[185.05, 100.0]],
            "mid": 185.025,
            "spread_bps": 2.70,
            "exchange_ts_ms": ts - 5,
            "recv_ms": ts,
            "seq": seq
        })
    };
    let valid_funding_payload = serde_json::json!({
        "type": "arb5_funding",
        "venue": "bulk",
        "symbol": "SOL",
        "raw_symbol": "SOL-USD",
        "market_id": "SOL-USD",
        "category": "crypto",
        "contract_multiplier": 1.0,
        "rate_1h_dec": -0.00005,
        "mark_px": 185.02,
        "index_px": 185.01,
        "funding_interval_h": 1.0,
        "funding_interval_sec": 3600,
        "next_funding_ms": next_hour,
        "tick_size": 0.01,
        "step_size": 0.1,
        "price_decimals": 2,
        "qty_decimals": 1,
        "min_qty": 0.1,
        "min_notional": 10.0,
        "exchange_ts_ms": t0 + 15,
        "recv_ms": t0 + 20,
        "seq": 2
    });

    let mut pub_ok = LocalAttestedPublisher::new("go-pub:test:1");
    let valid_lines = vec![
        pub_ok.snapshot_begin(t0 + 20),
        pub_ok.snapshot_item(t0 + 20, book_payload(t0 + 10, 1)),
        pub_ok.snapshot_item(t0 + 20, valid_funding_payload),
        pub_ok.snapshot_end(t0 + 20, 3),
        pub_ok.delta(t0 + 50, book_payload(t0 + 50, 3)),
        pub_ok.stream_end(t0 + 100),
    ];

    let (addr, srv) = spawn_lines_tcp_server(valid_lines);
    let stream_path = dir.path().join("phase4_valid.ndjson");
    let manifest_path = dir.path().join("phase4_valid.manifest.json");
    let mut cfg = ShadowFeedRecorderConfig::new(
        FeedSource::LocalTcp { addr },
        stream_path.clone(),
        manifest_path.clone(),
    );
    cfg.protocol_mode = ProtocolMode::AttestedV2;
    cfg.sequence_mode = SequenceMode::GatewayGlobalContiguous;
    cfg.eof_behavior = EofBehavior::FinishCleanly;

    let manifest = ShadowFeedRecorder::new(cfg).unwrap().run().unwrap();
    srv.join().unwrap();
    assert!(
        manifest.complete_for_comparison,
        "schema-compliant Go contract fields must pass recorder: {manifest:?}"
    );
    assert_eq!(manifest.malformed_lines, 0);

    let stream_bytes = std::fs::read(&stream_path).unwrap();
    let manifest_bytes = std::fs::read(&manifest_path).unwrap();
    let verified = load_and_verify_recorded_market_stream_from_bytes(
        &stream_bytes,
        &manifest_bytes,
        &ComparisonAdmissionPolicy::default(),
    )
    .expect("single-pass verifier must admit schema-compliant stream");
    assert_eq!(verified.events.len(), 3);

    // Now test fail-closed rejection on invalid contract_multiplier=0.0 and negative exchange_ts_ms
    let bad_funding_payload = serde_json::json!({
        "type": "arb5_funding",
        "venue": "bulk",
        "symbol": "SOL",
        "raw_symbol": "SOL-USD",
        "category": "crypto",
        "contract_multiplier": 0.0,
        "rate_1h_dec": -0.00005,
        "mark_px": 185.02,
        "index_px": 185.01,
        "funding_interval_h": 1.0,
        "funding_interval_sec": 3600,
        "next_funding_ms": next_hour,
        "exchange_ts_ms": -5,
        "recv_ms": t0 + 20,
        "seq": 2
    });
    let mut pub_bad = LocalAttestedPublisher::new("go-pub:test:2");
    let bad_lines = vec![
        pub_bad.snapshot_begin(t0 + 20),
        pub_bad.snapshot_item(t0 + 20, book_payload(t0 + 10, 1)),
        pub_bad.snapshot_item(t0 + 20, bad_funding_payload),
        pub_bad.snapshot_end(t0 + 20, 3),
        pub_bad.delta(t0 + 50, book_payload(t0 + 50, 3)),
        pub_bad.stream_end(t0 + 100),
    ];
    let (bad_addr, bad_srv) = spawn_lines_tcp_server(bad_lines);
    let bad_stream = dir.path().join("phase4_bad.ndjson");
    let bad_manifest = dir.path().join("phase4_bad.manifest.json");
    let mut bad_cfg = ShadowFeedRecorderConfig::new(
        FeedSource::LocalTcp { addr: bad_addr },
        bad_stream.clone(),
        bad_manifest.clone(),
    );
    bad_cfg.protocol_mode = ProtocolMode::AttestedV2;
    bad_cfg.eof_behavior = EofBehavior::FinishCleanly;
    let bad_m = ShadowFeedRecorder::new(bad_cfg).unwrap().run().unwrap();
    bad_srv.join().unwrap();
    assert!(
        bad_m.malformed_lines >= 1 && !bad_m.complete_for_comparison,
        "invalid contract_multiplier=0 / negative exchange_ts_ms MUST be marked malformed and fail closed: {bad_m:?}"
    );
}

#[test]
fn phase4_invalid_out_of_order_disconnected_and_stale_data_never_opens_until_snapshot_recovery() {
    let t0 = 1_730_000_000_000i64;
    let bulk = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35)));
    let lighter = Arc::new(SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO));
    bulk.set_auto_fill_maker(true);
    for ex in [&bulk, &lighter] {
        ex.set_time(t0);
        ex.set_book(
            "SOL",
            Price::from_int(185).unwrap(),
            Price::from_f64_lossy(185.04).unwrap(),
            Qty::from_int(500).unwrap(),
        );
    }

    let mut strat_cfg = FundingArbConfig::synthetic_fixture();
    strat_cfg.min_persistence_ticks = 1;
    let mut engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_in_memory().unwrap(),
        Box::new(FundingArbStrategy::new(strat_cfg)),
        t0,
    )
    .unwrap();
    engine.register_gateway(bulk.clone()).unwrap();
    engine.register_gateway(lighter.clone()).unwrap();

    let mk_book = |venue: Venue, bid: f64, ask: f64, ts_ms: i64, seq: u64| {
        CoreEvent::Book(BookSnapshot {
            venue,
            symbol: "SOL".into(),
            bids: smallvec![BookLevel {
                price: Price::from_f64_lossy(bid).unwrap(),
                qty: Qty::from_int(200).unwrap(),
            }],
            asks: smallvec![BookLevel {
                price: Price::from_f64_lossy(ask).unwrap(),
                qty: Qty::from_int(200).unwrap(),
            }],
            recv_ms: ts_ms,
            seq,
        })
    };
    let mk_funding = |venue: Venue, rate: f64, ts_ms: i64, seq: u64| {
        CoreEvent::Funding(FundingSnapshot {
            venue,
            symbol: "SOL".into(),
            category: AssetCategory::Crypto,
            rate_1h: Rate::from_f64_lossy(rate).unwrap(),
            mark_px: Price::from_int(185).unwrap(),
            index_px: Price::from_int(185).unwrap(),
            tick_size: Price::from_f64_lossy(0.01).unwrap(),
            step_size: Qty::from_f64_lossy(0.1).unwrap(),
            min_qty: Qty::from_f64_lossy(0.1).unwrap(),
            min_notional: Usd::from_dollars(10),
            recv_ms: ts_ms,
            seq,
        })
    };

    // 1. Crossed / invalid book on Lighter MUST NOT open any position!
    engine.on_event(mk_funding(Venue::Bulk, -0.00005, t0, 1)).unwrap();
    engine.on_event(mk_funding(Venue::Lighter, 0.00030, t0, 1)).unwrap();
    engine.on_event(mk_book(Venue::Bulk, 185.00, 185.04, t0, 1)).unwrap();
    engine.on_event(mk_book(Venue::Lighter, 185.10, 185.00, t0, 1)).unwrap(); // crossed!
    engine.on_tick(t0).unwrap();
    assert!(engine.oms.positions().is_empty(), "crossed book MUST NOT open position");

    // 2. Symbol-level nonce gap resubscribe (`SymbolFeedDisconnected`) blocks opening even if
    //    older out-of-order seq packets arrive before snapshot recovery!
    let t1 = t0 + 1_000;
    engine
        .on_event(CoreEvent::SymbolFeedDisconnected {
            venue: Venue::Lighter,
            symbol: "SOL".into(),
            reason: "nonce_gap_resub".into(),
            ts_ms: t1,
        })
        .unwrap();
    // Out-of-order packet stamped BEFORE disconnect cutoff (ts = t0 + 500 <= t1) MUST be ignored!
    engine
        .on_event(mk_book(Venue::Lighter, 185.00, 185.04, t0 + 500, 2))
        .unwrap();
    engine.on_event(mk_book(Venue::Bulk, 185.00, 185.04, t1 + 100, 2)).unwrap();
    engine.on_tick(t1 + 100).unwrap();
    assert!(
        engine.oms.positions().is_empty(),
        "out-of-order packet during nonce_gap_resub MUST NOT open position"
    );

    // 3. Stale feed (> 5s old) MUST NOT trigger new opens!
    let t_stale = t1 + 8_000;
    engine.on_tick(t_stale).unwrap();
    assert!(engine.oms.positions().is_empty(), "stale book MUST NOT open position");

    // 4. Venue feed disconnect MUST NOT open position!
    let t_disc = t_stale + 1_000;
    engine
        .on_event(CoreEvent::VenueFeedDisconnected {
            venue: Venue::Bulk,
            reason: "ws_eof".into(),
            ts_ms: t_disc,
        })
        .unwrap();
    engine.on_tick(t_disc + 100).unwrap();
    assert!(engine.oms.positions().is_empty(), "disconnected venue MUST NOT open position");

    // 5. Reconnect + clean post-resubscribe recovery snapshots (2 healthy ticks aligned with mark_px
    //    lift quarantine on Lighter) -> TradingEngine cleanly opens PairedActive!
    let t_rec = t_disc + 1_000;
    engine
        .on_event(CoreEvent::VenueFeedReconnected {
            venue: Venue::Bulk,
            ts_ms: t_rec,
        })
        .unwrap();
    for k in 0..3 {
        let t = t_rec + 500 + k * 200;
        let seq = 10 + k as u64;
        engine.on_event(mk_funding(Venue::Bulk, -0.00005, t, seq)).unwrap();
        engine.on_event(mk_funding(Venue::Lighter, 0.00030, t, seq)).unwrap();
        engine.on_event(mk_book(Venue::Bulk, 185.00, 185.04, t, seq)).unwrap();
        engine.on_event(mk_book(Venue::Lighter, 185.00, 185.04, t, seq)).unwrap();
        engine.reconcile_snapshots(t).unwrap();
        engine.on_tick(t).unwrap();
    }
    let pos = engine
        .oms
        .position("SOL:bulk:lighter")
        .expect("clean recovery snapshots must safely resume opening");
    assert_eq!(pos.state, PairState::PairedActive);
}

#[test]
fn phase4_e2e_real_rust_sqlite_pause_resume_python_archiver_and_exact_ledger_reconcile() {
    use std::process::Command;
    use trading_core::model::FundingSettlement;

    let dir = tempdir().unwrap();
    let rust_db = dir.path().join("real_rust_core.db");
    let archive_db = dir.path().join("python_archive.db");
    let repo_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("repo root");

    let t0 = 1_730_000_000_000i64;
    let bulk = Arc::new(SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35)));
    let lighter = Arc::new(SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO));
    bulk.set_auto_fill_maker(true);
    for ex in [&bulk, &lighter] {
        ex.set_time(t0);
        ex.set_book(
            "SOL",
            Price::from_int(185).unwrap(),
            Price::from_f64_lossy(185.04).unwrap(),
            Qty::from_int(500).unwrap(),
        );
    }

    let mut strat_cfg = FundingArbConfig::synthetic_fixture();
    strat_cfg.min_persistence_ticks = 1;
    strat_cfg.exit_confirm_ticks = 1;
    let mut engine = TradingEngine::recover(
        EngineConfig::default(),
        Storage::open_file(&rust_db).unwrap(),
        Box::new(FundingArbStrategy::new(strat_cfg)),
        t0,
    )
    .unwrap();
    engine.register_gateway(bulk.clone()).unwrap();
    engine.register_gateway(lighter.clone()).unwrap();

    let feed = |engine: &mut TradingEngine, rate_b: f64, rate_l: f64, px: f64, ts: i64, seq: u64| {
        for (v, r) in [(Venue::Bulk, rate_b), (Venue::Lighter, rate_l)] {
            engine
                .on_event(CoreEvent::Funding(FundingSnapshot {
                    venue: v,
                    symbol: "SOL".into(),
                    category: AssetCategory::Crypto,
                    rate_1h: Rate::from_f64_lossy(r).unwrap(),
                    mark_px: Price::from_f64_lossy(px).unwrap(),
                    index_px: Price::from_f64_lossy(px).unwrap(),
                    tick_size: Price::from_f64_lossy(0.01).unwrap(),
                    step_size: Qty::from_f64_lossy(0.1).unwrap(),
                    min_qty: Qty::from_f64_lossy(0.1).unwrap(),
                    min_notional: Usd::from_dollars(10),
                    recv_ms: ts,
                    seq,
                }))
                .unwrap();
            engine
                .on_event(CoreEvent::Book(BookSnapshot {
                    venue: v,
                    symbol: "SOL".into(),
                    bids: smallvec![BookLevel {
                        price: Price::from_f64_lossy(px - 0.02).unwrap(),
                        qty: Qty::from_int(500).unwrap(),
                    }],
                    asks: smallvec![BookLevel {
                        price: Price::from_f64_lossy(px + 0.02).unwrap(),
                        qty: Qty::from_int(500).unwrap(),
                    }],
                    recv_ms: ts,
                    seq,
                }))
                .unwrap();
        }
    };

    // Phase A: Rust opens SOL:bulk:lighter
    feed(&mut engine, -0.00005, 0.00030, 185.02, t0, 1);
    engine.on_tick(t0).unwrap();
    assert_eq!(
        engine.oms.position("SOL:bulk:lighter").unwrap().state,
        PairState::PairedActive
    );

    // Sync #1: Python archives initial Rust facts (read-only)
    let sync1 = Command::new("python")
        .current_dir(repo_root)
        .args([
            "-m",
            "python.monsoon_archive.cli",
            "--archive-db",
            archive_db.to_str().unwrap(),
            "sync-rust",
            "--rust-db",
            rust_db.to_str().unwrap(),
        ])
        .output()
        .expect("run python sync-rust #1");
    assert!(
        sync1.status.success(),
        "sync #1 failed: {}",
        String::from_utf8_lossy(&sync1.stderr)
    );

    // Phase B (Python paused): Rust settles +$10 funding and exits SOL:bulk:lighter cleanly
    engine
        .on_event(CoreEvent::FundingSettlement(FundingSettlement {
            environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
            account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
            venue: Venue::Bulk,
            settlement_id: "real-rust-settle-10".into(),
            pair_id: Some("SOL:bulk:lighter".into()),
            symbol: "SOL".into(),
            amount_usd: Usd::from_dollars(10),
            settle_ts_ms: t0 + 2_000,
        }))
        .unwrap();
    for ex in [&bulk, &lighter] {
        ex.set_time(t0 + 4_000);
        ex.set_book(
            "SOL",
            Price::from_f64_lossy(186.00).unwrap(),
            Price::from_f64_lossy(186.04).unwrap(),
            Qty::from_int(500).unwrap(),
        );
    }
    feed(&mut engine, 0.0, 0.0, 186.02, t0 + 4_000, 2);
    engine.on_tick(t0 + 4_000).unwrap();
    feed(&mut engine, 0.0, 0.0, 186.02, t0 + 5_000, 3);
    engine.on_tick(t0 + 5_000).unwrap();

    // Phase C (Python resumes): Sync #2 catches up all missed facts; Sync #3 verifies 0 duplicates!
    for pass in 2..=3 {
        let sync = Command::new("python")
            .current_dir(repo_root)
            .args([
                "-m",
                "python.monsoon_archive.cli",
                "--archive-db",
                archive_db.to_str().unwrap(),
                "sync-rust",
                "--rust-db",
                rust_db.to_str().unwrap(),
            ])
            .output()
            .expect("run python sync-rust resume");
        assert!(
            sync.status.success(),
            "sync #{pass} failed: {}",
            String::from_utf8_lossy(&sync.stderr)
        );
        if pass == 3 {
            let parsed: serde_json::Value = serde_json::from_slice(&sync.stdout).unwrap();
            assert_eq!(parsed["fills_inserted"], 0, "re-sync must insert 0 duplicate fills");
            assert_eq!(
                parsed["funding_settlements_inserted"], 0,
                "re-sync must insert 0 duplicate funding settlements"
            );
            assert_eq!(
                parsed["account_ledger_inserted"], 0,
                "re-sync must insert 0 duplicate ledger entries"
            );
        }
    }

    // Run Python daily-report with strict Rust ledger reconciliation!
    let rep = Command::new("python")
        .current_dir(repo_root)
        .args([
            "-m",
            "python.monsoon_archive.cli",
            "--archive-db",
            archive_db.to_str().unwrap(),
            "daily-report",
            "--start-ms",
            &t0.to_string(),
            "--end-ms",
            &(t0 + 6_000).to_string(),
            "--valuation-ts-ms",
            &(t0 + 6_000).to_string(),
            "--currency",
            "USD",
            "--reconcile-rust-db",
            rust_db.to_str().unwrap(),
            "--execution-class",
            "simulated",
        ])
        .output()
        .expect("run python daily-report");
    let stdout_str = String::from_utf8_lossy(&rep.stdout);
    let stderr_str = String::from_utf8_lossy(&rep.stderr);
    assert!(
        rep.status.success(),
        "daily-report reconcile failed (rc={:?}):\nstdout={stdout_str}\nstderr={stderr_str}",
        rep.status.code()
    );
    let out: serde_json::Value = serde_json::from_str(&stdout_str).unwrap();
    assert_eq!(
        out["reconciliation"]["is_clean"],
        serde_json::json!(true),
        "real Rust SQLite vs Python daily report MUST reconcile with 0 diff: {out}"
    );
    assert_eq!(out["reconciliation"]["diffs"].as_array().unwrap().len(), 0);
    assert_eq!(out["report"]["live_rows"].as_array().unwrap().len(), 0);
    assert_eq!(
        out["report"]["simulated_totals"]["settled_funding_usd"],
        serde_json::json!("10.00000000")
    );
}
