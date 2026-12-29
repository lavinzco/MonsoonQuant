use serde_json::json;
use std::{fs, process::Command, time::Duration};
use trading_core::{
    engine::EngineConfig,
    fixed::{Price, SignedQty},
    model::Venue,
    path_guard::sha256_hex,
    shadow::*,
    shadow_feed::{
        EofBehavior, FeedSource, LocalAttestedPublisher, ProtocolMode, ShadowFeedRecorder,
        ShadowFeedRecorderConfig,
    },
    storage::Storage,
    strategies::funding_arb::{FundingArbConfig, FundingArbStrategy},
};

const T: i64 = 1_700_000_000_000;
fn book(t: i64, seq: u64) -> serde_json::Value {
    json!({"type":"arb5_book","venue":"bulk","symbol":"SOL","raw_symbol":"SOL-USD",
        "bids":[[184.98,200.0]],"asks":[[185.02,200.0]],"mid":185.0,
        "spread_bps":2.16,"recv_ms":t,"seq":seq})
}

#[test]
fn same_ms_reverse_and_same_quantity_snapshot_cannot_invent_cost() {
    let fill = json!({"type":"trade_fill","venue":"bulk","fill_id":"f1","symbol":"SOL","side":"buy",
        "qty":1.0,"price":180.0,"settle_ts_ms":T,"fee_status":"confirmed_zero"});
    let snap = json!({"type":"account_snapshot","venue":"bulk","positions":[["SOL",100000000]],
        "account_id":"test","ts_ms":T,"open_orders":[]});
    for (time, ambiguous) in [(T, true), (T + 1, false)] {
        let mut snap = snap.clone();
        snap["ts_ms"] = json!(time);
        let mut runner = ShadowRunner::open(
            EngineConfig::default(),
            Storage::open_in_memory().unwrap(),
            Box::new(FundingArbStrategy::new(
                FundingArbConfig::synthetic_fixture(),
            )),
            T,
        )
        .unwrap();
        let stream = format!("{}\n{}\n{}\n", fill, book(T, 1), snap);
        let (items, _) = load_shadow_ndjson_strict_ordered(stream.as_bytes()).unwrap();
        for item in items {
            match item {
                ShadowStreamItem::Event(e) => runner.ingest_event(e).unwrap(),
                ShadowStreamItem::AccountSnapshot(s, w) => {
                    assert_eq!(runner.summary().unrealized_pnl_raw, Some(500_000_000));
                    runner.ingest_account_snapshot_with_watermark(s, w);
                }
            }
        }
        let summary = runner.summary();
        assert_eq!(summary.unrealized_pnl_raw, None);
        assert_eq!(
            summary
                .unobservable_fields
                .iter()
                .any(|s| s == "same_ms_fill_snapshot_ambiguity"),
            ambiguous
        );
        let mut other = summary.clone();
        other.unrealized_pnl_raw = Some(1234);
        other.unobservable_fields.clear();
        let diff = compare_shadow_vs_legacy("test", "test", &summary, &other);
        assert!(!diff.comparable);
        assert_eq!(diff.pnl_diff.unrealized_delta_raw, None);
        assert_eq!(summary.gateway_write_calls, 0);
    }
}

#[test]
fn stale_or_partially_valued_inventory_is_not_a_total() {
    let mut runner = ShadowRunner::open(
        EngineConfig::default(),
        Storage::open_in_memory().unwrap(),
        Box::new(FundingArbStrategy::new(
            FundingArbConfig::synthetic_fixture(),
        )),
        T,
    )
    .unwrap();
    let leg = |sym: &str| ShadowObservedLegBasis {
        venue: Venue::Bulk,
        symbol: sym.into(),
        signed_qty: SignedQty::from_raw(100000000),
        entry_px: Price::from_f64_lossy(180.).unwrap(),
    };
    runner.seed_observed_positions(vec![leg("SOL")]);
    let (events, _) = load_shadow_ndjson_strict_ordered(book(T, 1).to_string().as_bytes()).unwrap();
    let ShadowStreamItem::Event(e) = events[0].clone() else {
        panic!()
    };
    runner.ingest_event(e).unwrap();
    assert_eq!(runner.summary().unrealized_pnl_raw, Some(500000000));
    runner.seed_observed_positions(vec![leg("BTC")]);
    assert_eq!(runner.summary().unrealized_pnl_raw, None);
    runner.on_tick(T + 600000).unwrap();
    assert!(runner
        .summary()
        .unobservable_fields
        .iter()
        .any(|v| v == "missing_market_valuation:bulk:SOL"));
}

#[test]
fn recorder_runner_same_bytes_and_tamper_rejection() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let mut p = LocalAttestedPublisher::new("test-instance");
    let frames = [
        p.snapshot_begin(T),
        p.snapshot_item(T, book(T, 1)),
        p.snapshot_end(T, 2),
        p.delta(T + 10, book(T + 10, 2)),
        p.delta(T + 20, book(T + 20, 3)),
        p.stream_end(T + 21),
    ]
    .join("\n")
        + "\n";
    let (addr, worker) = LocalAttestedPublisher::spawn_loopback_batch(
        vec![(frames.into_bytes(), Duration::ZERO)],
        0,
    );
    let mut cfg = ShadowFeedRecorderConfig::new(
        FeedSource::LocalTcp { addr },
        dir.join("data"),
        dir.join("manifest"),
    );
    cfg.eof_behavior = EofBehavior::FinishCleanly;
    cfg.protocol_mode = ProtocolMode::AttestedV2;
    let m = ShadowFeedRecorder::new(cfg).unwrap().run().unwrap();
    worker.join().unwrap();
    assert!(m.complete_for_comparison, "{:?}", m.incompleteness_reasons);
    let manifest = fs::read(dir.join("manifest")).unwrap();
    let data = fs::read(dir.join("data")).unwrap();
    let config = include_bytes!("../../config/arb5_funding.toml");
    fs::write(dir.join("config"), config).unwrap();
    let legacy = EngineStreamSummary {
        account_identity: Some("test".into()),
        venue_account_identities: vec![(Venue::Bulk, "test".into())],
        stream_sha256_hex: Some(sha256_hex(&data)),
        config_sha256_hex: Some(sha256_hex(config)),
        initial_state_identity: Some("clean_start".into()),
        stream_first_ts_ms: Some(T),
        stream_last_ts_ms: Some(T + 20),
        last_ts_ms: T + 20,
        unrealized_pnl_raw: Some(0),
        ..Default::default()
    };
    fs::write(dir.join("legacy"), serde_json::to_vec(&legacy).unwrap()).unwrap();
    let run = |target: &str, source: &str, window: &str, out: &str| {
        Command::new(env!("CARGO_BIN_EXE_shadow_runner"))
            .current_dir(dir)
            .args([
                "--config",
                "config",
                "--stream",
                "data",
                "--manifest",
                "manifest",
                "--target",
                target,
                "--min-window-ms",
                window,
                "--source-kind",
                source,
                "--account-identity",
                "test",
                "--venue-account",
                "bulk=test",
                "--legacy-summary",
                "legacy",
                "--report-json",
                out,
            ])
            .output()
            .unwrap()
    };
    let good = run("bulk=SOL", "local_tcp", "10", "good");
    assert!(good.status.success(), "{good:?}");
    let report: ShadowDiffReport =
        serde_json::from_slice(&fs::read(dir.join("good")).unwrap()).unwrap();
    assert!(!report.comparable && !report.mainnet_cutover_authorized);
    assert_eq!(report.shadow_gateway_write_calls, 0);
    assert!(report.stream_provenance.contains(&sha256_hex(&manifest)));
    assert!(report.stream_provenance.contains(&sha256_hex(&data)));
    assert!(report
        .unobservable_fields
        .iter()
        .any(|s| s.contains("independent_recording")));
    assert!(!run("bulk=BTC", "local_tcp", "1", "bad-target")
        .status
        .success());
    assert!(!run("bulk=SOL", "unix_socket", "1", "bad-source")
        .status
        .success());
    assert!(!run("bulk=SOL", "local_tcp", "11", "bad-window")
        .status
        .success());
    assert!(!run("bulk=SOL", "local_tcp", "1", "manifest")
        .status
        .success());
    assert_eq!(fs::read(dir.join("manifest")).unwrap(), manifest);
    let mut altered = serde_json::to_value(m).unwrap();
    altered["symbols_seen"] = json!(["BTC", "SOL"]);
    fs::write(dir.join("manifest"), serde_json::to_vec(&altered).unwrap()).unwrap();
    assert!(!run("bulk=SOL", "local_tcp", "1", "bad-manifest")
        .status
        .success());
    fs::write(dir.join("manifest"), &manifest).unwrap();
    // Bound capture receipt flags: exact digests pass, mismatched digest fails closed!
    let stream_sha = sha256_hex(&data);
    let manifest_sha = sha256_hex(&manifest);
    let bound_ok = Command::new(env!("CARGO_BIN_EXE_shadow_runner"))
        .current_dir(dir)
        .args([
            "--config",
            "config",
            "--stream",
            "data",
            "--manifest",
            "manifest",
            "--expected-stream-sha256",
            &stream_sha,
            "--expected-manifest-sha256",
            &manifest_sha,
            "--target",
            "bulk=SOL",
            "--min-window-ms",
            "10",
            "--source-kind",
            "local_tcp",
            "--account-identity",
            "test",
            "--venue-account",
            "bulk=test",
            "--legacy-summary",
            "legacy",
            "--report-json",
            "bound_ok",
        ])
        .output()
        .unwrap();
    assert!(bound_ok.status.success(), "{bound_ok:?}");
    let bound_bad = Command::new(env!("CARGO_BIN_EXE_shadow_runner"))
        .current_dir(dir)
        .args([
            "--config",
            "config",
            "--stream",
            "data",
            "--manifest",
            "manifest",
            "--expected-stream-sha256",
            "0000000000000000000000000000000000000000000000000000000000000000",
            "--expected-manifest-sha256",
            &manifest_sha,
            "--target",
            "bulk=SOL",
            "--min-window-ms",
            "10",
            "--source-kind",
            "local_tcp",
            "--account-identity",
            "test",
            "--venue-account",
            "bulk=test",
            "--legacy-summary",
            "legacy",
            "--report-json",
            "bound_bad",
        ])
        .output()
        .unwrap();
    assert!(
        !bound_bad.status.success(),
        "mismatched expected-stream-sha256 MUST fail closed"
    );

    fs::write(dir.join("data"), &data[..data.len() - 1]).unwrap();
    assert!(!run("bulk=SOL", "local_tcp", "1", "bad-data")
        .status
        .success());
}

/// Verifies `replay.rs` strict symbol-level invalidation isolation:
/// a `feed_status` line with `connected: true`, non-empty `symbol`, and non-healthy `reason`
/// MUST emit `CoreEvent::SymbolFeedDisconnected` — NEVER `VenueFeedReconnected` — and MUST
/// keep that symbol unusable while leaving sibling symbols usable!
#[test]
fn replay_symbol_invalidation_connected_true_never_recovers_venue() {
    use trading_core::model::CoreEvent;
    use trading_core::replay::load_arb5_ndjson_events;

    let ndjson = format!(
        "{}\n{}\n{}\n",
        book(T, 1),
        json!({"type":"arb5_book","venue":"bulk","symbol":"BTC","raw_symbol":"BTC-USD",
            "bids":[[60000.0,2.0]],"asks":[[60002.0,2.0]],"mid":60001.0,
            "spread_bps":0.33,"recv_ms":T,"seq":2}),
        json!({"type":"feed_status","venue":"bulk","connected":true,"symbol":"SOL",
            "reason":"book_invalid_or_crossed","ws_recv_ms":T+1})
    );
    let (events, summary) = load_arb5_ndjson_events(ndjson.as_bytes()).unwrap();
    assert_eq!(summary.book_events, 2);
    assert_eq!(summary.status_events, 1);
    assert!(matches!(
        &events[2],
        CoreEvent::SymbolFeedDisconnected {
            venue: Venue::Bulk,
            symbol,
            reason,
            ts_ms
        } if symbol == "SOL" && reason == "book_invalid_or_crossed" && *ts_ms == T + 1
    ));

    let mut runner = ShadowRunner::open(
        EngineConfig::default(),
        Storage::open_in_memory().unwrap(),
        Box::new(FundingArbStrategy::new(
            FundingArbConfig::synthetic_fixture(),
        )),
        T,
    )
    .unwrap();
    for ev in events {
        runner.ingest_event(ev).unwrap();
    }
    assert!(
        runner
            .engine()
            .market
            .check_book_usable(Venue::Bulk, "SOL", T + 2)
            .is_err(),
        "invalidated SOL book MUST be unusable after connected=true symbol invalidation"
    );
    assert!(
        runner
            .engine()
            .market
            .check_book_usable(Venue::Bulk, "BTC", T + 2)
            .is_ok(),
        "sibling BTC book MUST remain usable"
    );
}
