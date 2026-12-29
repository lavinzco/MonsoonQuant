//! Comprehensive unit & E2E integration tests for the credential-free read-only
//! shadow feed recorder (`shadow_feed` & `shadow_feed_recorder`).

use std::fs;
use std::io::{Cursor, Write};
use std::net::TcpListener;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use tempfile::tempdir;
use trading_core::replay::load_arb5_ndjson_events;
use trading_core::shadow_feed::{
    require_complete_for_comparison, sha256_file_hex, validate_unix_socket_metadata,
    verify_recorded_stream_manifest, EofBehavior, FeedSource, SequenceMode, ShadowFeedError,
    ShadowFeedRecorder, ShadowFeedRecorderConfig, UnixSocketMetadata,
};

fn book_line(venue: &str, symbol: &str, bid: f64, ask: f64, recv_ms: i64, seq: u64) -> String {
    let mid = 0.5 * (bid + ask);
    let spread_bps = if mid > 0.0 {
        (ask - bid) / mid * 10_000.0
    } else {
        0.0
    };
    serde_json::json!({
        "type": "arb5_book",
        "venue": venue,
        "symbol": symbol,
        "raw_symbol": format!("{symbol}-USD"),
        "market_id": format!("{symbol}-USD"),
        "bids": [[bid, 12.5], [bid - 0.5, 25.0]],
        "asks": [[ask, 11.0], [ask + 0.5, 22.0]],
        "mid": mid,
        "spread_bps": spread_bps,
        "recv_ms": recv_ms,
        "seq": seq
    })
    .to_string()
}

fn funding_line(
    venue: &str,
    symbol: &str,
    category: &str,
    rate_1h_dec: f64,
    mark_px: f64,
    recv_ms: i64,
    seq: u64,
) -> String {
    serde_json::json!({
        "type": "arb5_funding",
        "venue": venue,
        "symbol": symbol,
        "raw_symbol": format!("{symbol}-USD"),
        "market_id": format!("{symbol}-USD"),
        "category": category,
        "rate_1h_dec": rate_1h_dec,
        "mark_px": mark_px,
        "index_px": mark_px,
        "funding_interval_h": 1.0,
        "tick_size": 0.01,
        "step_size": 0.001,
        "min_qty": 0.001,
        "min_notional": 10.0,
        "growth_mode": venue == "entropy_hl",
        "recv_ms": recv_ms,
        "seq": seq
    })
    .to_string()
}

fn status_line(
    venue: &str,
    connected: bool,
    symbol: Option<&str>,
    reason: &str,
    ws_recv_ms: i64,
) -> String {
    let mut obj = serde_json::json!({
        "type": "feed_status",
        "venue": venue,
        "connected": connected,
        "reason": reason,
        "ws_recv_ms": ws_recv_ms
    });
    if let Some(sym) = symbol {
        obj["symbol"] = serde_json::json!(sym);
    }
    obj.to_string()
}

fn spawn_single_batch_tcp_gateway(lines: Vec<String>) -> (String, thread::JoinHandle<()>) {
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
fn e2e_legacy_multi_venue_recording_and_sha256_verification() {
    let base_ts = 1_760_000_000_000i64;
    let lines = vec![
        status_line("bulk", true, None, "ws_connected", base_ts),
        status_line("lighter", true, None, "ws_connected", base_ts + 1),
        status_line("entropy_hl", true, None, "ws_connected", base_ts + 2),
        book_line("bulk", "BTC", 95_000.0, 95_005.0, base_ts + 10, 1),
        funding_line("bulk", "BTC", "crypto", 0.00025, 95_002.5, base_ts + 11, 2),
        book_line("lighter", "BTC", 95_001.0, 95_006.0, base_ts + 12, 3),
        funding_line(
            "lighter",
            "BTC",
            "crypto",
            0.00001,
            95_003.5,
            base_ts + 13,
            4,
        ),
        book_line("entropy_hl", "SOL", 185.0, 185.1, base_ts + 20, 5),
        funding_line(
            "entropy_hl",
            "SOL",
            "crypto",
            -0.00004,
            185.05,
            base_ts + 21,
            6,
        ),
        book_line("bulk", "SOL", 185.02, 185.12, base_ts + 22, 7),
    ];

    let (addr, server) = spawn_single_batch_tcp_gateway(lines);
    let dir = tempdir().unwrap();
    let ndjson_path = dir.path().join("complete.ndjson");
    let manifest_path = dir.path().join("complete.manifest.json");

    let mut cfg = ShadowFeedRecorderConfig::new(
        FeedSource::LocalTcp { addr: addr.clone() },
        ndjson_path.clone(),
        manifest_path.clone(),
    );
    cfg.eof_behavior = EofBehavior::FinishCleanly;
    cfg.sequence_mode = SequenceMode::GatewayGlobalContiguous;

    let manifest = ShadowFeedRecorder::new(cfg).unwrap().run().unwrap();
    server.join().unwrap();

    assert!(manifest.read_only_credential_free);
    assert!(manifest.permission_check_passed);
    assert_eq!(manifest.source_kind, "local_tcp");
    assert_eq!(manifest.source_endpoint, addr);
    assert!(manifest.diagnostic_only && !manifest.complete_for_comparison);
    assert!(manifest.incompleteness_reasons.iter().any(|r|r.contains("legacy_v1")));
    assert_eq!(manifest.event_counts.arb5_book, 4);
    assert_eq!(manifest.event_counts.arb5_funding, 3);
    assert_eq!(manifest.event_counts.feed_status, 3);
    assert_eq!(manifest.event_counts.total_written, 10);
    assert_eq!(manifest.venues_seen, vec!["bulk", "entropy_hl", "lighter"]);
    assert_eq!(manifest.symbols_seen, vec!["BTC", "SOL"]);
    assert_eq!(manifest.first_event_ts_ms, Some(base_ts));
    assert_eq!(manifest.last_event_ts_ms, Some(base_ts + 22));
    assert_eq!(manifest.disconnect_count, 0);
    assert_eq!(manifest.reconnect_count, 0);
    assert!(manifest.seq_gaps.is_empty());
    assert!(manifest.seq_regressions.is_empty());
    assert!(manifest.time_regressions.is_empty());
    assert_eq!(manifest.malformed_lines, 0);
    assert_eq!(manifest.backpressure_drops, 0);
    assert!(manifest.truncated_by_limit.is_none());

    // Exact SHA-256 verification and manifest integrity gate
    let disk_sha = sha256_file_hex(&ndjson_path).unwrap();
    assert_eq!(manifest.stream_sha256, disk_sha);
    let verified = verify_recorded_stream_manifest(&ndjson_path, &manifest_path).unwrap();
    assert!(require_complete_for_comparison(&verified).is_err());

    // Downstream replay parser consumes all recorded lines with 0 skipped lines
    let raw_bytes = fs::read(&ndjson_path).unwrap();
    let (events, summary) = load_arb5_ndjson_events(Cursor::new(raw_bytes)).unwrap();
    assert_eq!(summary.skipped_lines, 0);
    assert_eq!(summary.book_events, 4);
    assert_eq!(summary.funding_events, 3);
    assert_eq!(summary.status_events, 3);
    assert_eq!(events.len(), 10);
}

#[test]
fn e2e_symbol_level_invalidation_and_crossed_or_empty_books_detected() {
    let base_ts = 1_760_000_100_000i64;
    let crossed_book = serde_json::json!({
        "type": "arb5_book",
        "venue": "bulk",
        "symbol": "SOL",
        "raw_symbol": "SOL-USD",
        "bids": [[186.0, 5.0]],
        "asks": [[185.0, 5.0]],
        "mid": 185.5,
        "spread_bps": -53.9,
        "recv_ms": base_ts + 30,
        "seq": 2
    })
    .to_string();
    let empty_book = serde_json::json!({
        "type": "arb5_book",
        "venue": "lighter",
        "symbol": "ETH",
        "raw_symbol": "ETH-USD",
        "bids": [],
        "asks": [[3200.0, 2.0]],
        "mid": 0.0,
        "spread_bps": 0.0,
        "recv_ms": base_ts + 40,
        "seq": 3
    })
    .to_string();

    let lines = vec![
        book_line("bulk", "SOL", 185.0, 185.1, base_ts + 10, 1),
        status_line(
            "bulk",
            true,
            Some("SOL"),
            "book_invalid_or_crossed",
            base_ts + 15,
        ),
        status_line(
            "lighter",
            true,
            Some("BTC"),
            "nonce_gap_resub",
            base_ts + 20,
        ),
        crossed_book,
        empty_book,
    ];

    let (addr, server) = spawn_single_batch_tcp_gateway(lines);
    let dir = tempdir().unwrap();
    let ndjson_path = dir.path().join("sym_inv.ndjson");
    let manifest_path = dir.path().join("sym_inv.manifest.json");

    let mut cfg = ShadowFeedRecorderConfig::new(
        FeedSource::LocalTcp { addr },
        ndjson_path.clone(),
        manifest_path.clone(),
    );
    cfg.eof_behavior = EofBehavior::FinishCleanly;

    let manifest = ShadowFeedRecorder::new(cfg).unwrap().run().unwrap();
    server.join().unwrap();

    assert_eq!(manifest.symbol_invalidations.len(), 4);
    assert_eq!(manifest.symbol_invalidations[0].symbol, "SOL");
    assert_eq!(
        manifest.symbol_invalidations[0].reason,
        "book_invalid_or_crossed"
    );
    assert_eq!(manifest.symbol_invalidations[1].symbol, "BTC");
    assert_eq!(manifest.symbol_invalidations[1].reason, "nonce_gap_resub");
    assert_eq!(manifest.symbol_invalidations[2].symbol, "SOL");
    assert_eq!(
        manifest.symbol_invalidations[2].reason,
        "book_invalid_or_crossed"
    );
    assert_eq!(manifest.symbol_invalidations[3].symbol, "ETH");
    assert_eq!(manifest.symbol_invalidations[3].reason, "book_empty_side");

    // Legacy invalidations are retained for diagnostics.
    assert!(manifest.diagnostic_only && !manifest.complete_for_comparison);
    let raw = fs::read(&ndjson_path).unwrap();
    let (_, summary) = load_arb5_ndjson_events(Cursor::new(raw)).unwrap();
    assert_eq!(summary.skipped_lines, 0);
    assert_eq!(summary.book_events, 3);
    assert_eq!(summary.status_events, 2);
}

#[test]
fn e2e_disconnect_reconnect_emits_status_markers_and_marks_incomplete() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
    let addr = listener.local_addr().unwrap().to_string();
    let stop_flag = Arc::new(AtomicBool::new(false));
    let stop_for_server = Arc::clone(&stop_flag);
    let base_ts = 1_760_000_200_000i64;

    let server = thread::spawn(move || {
        // Connection 1: send 2 events then abruptly close (EOF triggers reconnect)
        {
            let (mut s1, _) = listener.accept().expect("accept conn 1");
            let l1 = book_line("bulk", "BTC", 95_000.0, 95_005.0, base_ts, 1);
            let l2 = funding_line("bulk", "BTC", "crypto", 0.0002, 95_002.5, base_ts + 5, 2);
            let _ = writeln!(s1, "{l1}");
            let _ = writeln!(s1, "{l2}");
            let _ = s1.flush();
        }
        // Connection 2: accept reconnected client, emit post-reconnect event, then stop cleanly
        {
            let (mut s2, _) = listener.accept().expect("accept conn 2");
            let l3 = book_line("bulk", "BTC", 95_010.0, 95_015.0, base_ts + 500, 3);
            let _ = writeln!(s2, "{l3}");
            let _ = s2.flush();
            thread::sleep(Duration::from_millis(80));
            stop_for_server.store(true, Ordering::SeqCst);
            thread::sleep(Duration::from_millis(120));
        }
    });

    let dir = tempdir().unwrap();
    let ndjson_path = dir.path().join("reconnect.ndjson");
    let manifest_path = dir.path().join("reconnect.manifest.json");

    let mut cfg = ShadowFeedRecorderConfig::new(
        FeedSource::LocalTcp { addr },
        ndjson_path.clone(),
        manifest_path.clone(),
    );
    cfg.eof_behavior = EofBehavior::Reconnect;
    cfg.reconnect_initial_backoff_ms = 20;
    cfg.reconnect_max_backoff_ms = 80;
    cfg.max_reconnect_attempts = 5;
    cfg.read_timeout_ms = 1_000;

    let recorder = ShadowFeedRecorder::with_stop_flag(cfg, stop_flag).unwrap();
    let manifest = recorder.run().unwrap();
    server.join().unwrap();

    assert_eq!(manifest.disconnect_count, 1);
    assert_eq!(manifest.reconnect_count, 1);
    assert_eq!(manifest.disconnect_windows.len(), 1);
    assert!(manifest.disconnect_windows[0].reconnected_wall_ms.is_some());
    assert_eq!(manifest.event_counts.synthetic_transport_status, 2);
    assert!(!manifest.complete_for_comparison);
    assert!(manifest
        .incompleteness_reasons
        .iter()
        .any(|r| r.starts_with("transport_disconnects_detected")));
    assert!(require_complete_for_comparison(&manifest).is_err());

    // Stream itself remains parseable by replay loader and contains disconnect + reconnect markers
    let text = fs::read_to_string(&ndjson_path).unwrap();
    assert!(text.contains("recorder_transport_disconnected"));
    assert!(text.contains("recorder_transport_reconnected"));
    let (_, summary) = load_arb5_ndjson_events(Cursor::new(text.as_bytes())).unwrap();
    assert_eq!(summary.skipped_lines, 0);
    assert_eq!(summary.book_events, 2);
    assert_eq!(summary.funding_events, 1);
    assert_eq!(summary.status_events, 2);
}

#[test]
fn e2e_seq_gap_seq_regression_and_time_regression_detected() {
    let base_ts = 1_760_000_300_000i64;
    let lines = vec![
        book_line("bulk", "BTC", 95_000.0, 95_005.0, base_ts + 100, 1),
        // Gap: jumps 1 -> 4 (missing 2, 3)
        book_line("bulk", "BTC", 95_002.0, 95_007.0, base_ts + 200, 4),
        // Seq regression + timestamp regression: seq 3 <= 4 and ts 150 < 200
        book_line("bulk", "BTC", 95_001.0, 95_006.0, base_ts + 150, 3),
        // Duplicate seq regression: seq 4 <= 4
        book_line("bulk", "BTC", 95_003.0, 95_008.0, base_ts + 250, 4),
    ];

    for mode in [
        SequenceMode::GatewayGlobalContiguous,
        SequenceMode::PerStreamContiguous,
    ] {
        let (addr, server) = spawn_single_batch_tcp_gateway(lines.clone());
        let dir = tempdir().unwrap();
        let ndjson_path = dir.path().join("seq_anom.ndjson");
        let manifest_path = dir.path().join("seq_anom.manifest.json");

        let mut cfg = ShadowFeedRecorderConfig::new(
            FeedSource::LocalTcp { addr },
            ndjson_path.clone(),
            manifest_path.clone(),
        );
        cfg.eof_behavior = EofBehavior::FinishCleanly;
        cfg.sequence_mode = mode;

        let manifest = ShadowFeedRecorder::new(cfg).unwrap().run().unwrap();
        server.join().unwrap();

        assert_eq!(manifest.seq_gaps.len(), 1, "mode={mode:?}");
        assert_eq!(manifest.seq_gaps[0].prev_seq, 1);
        let global = mode == SequenceMode::GatewayGlobalContiguous;
        assert_eq!(manifest.seq_gaps[0].got_seq, if global {3} else {4});
        assert_eq!(manifest.seq_gaps[0].missing_count, if global {1} else {2});
        assert_eq!(manifest.seq_regressions.len(), if global {1} else {2}, "mode={mode:?}");
        assert_eq!(manifest.reordered_seqs_total,u64::from(global));
        assert_eq!(manifest.time_regressions.len(), 1, "mode={mode:?}");
        assert_eq!(manifest.time_regressions[0].prev_ts_ms, base_ts + 200);
        assert_eq!(manifest.time_regressions[0].got_ts_ms, base_ts + 150);
        assert!(!manifest.complete_for_comparison);
        assert!(manifest
            .incompleteness_reasons
            .iter()
            .any(|r| r.starts_with("seq_gaps_detected")));
        assert!(manifest
            .incompleteness_reasons
            .iter()
            .any(|r| r.starts_with("seq_regressions_detected")));
        assert!(manifest
            .incompleteness_reasons
            .iter()
            .any(|r| r.starts_with("time_regressions_detected")));
    }
}

#[test]
fn e2e_malformed_unknown_negative_book_and_oversized_line_defended() {
    let base_ts = 1_760_000_400_000i64;
    let oversized = format!(
        "{{\"type\":\"arb5_book\",\"pad\":\"{}\"}}",
        "A".repeat(2048)
    );
    let neg_book = serde_json::json!({
        "type": "arb5_book",
        "venue": "bulk",
        "symbol": "SOL",
        "raw_symbol": "SOL-USD",
        "bids": [[-10.0, 1.0]],
        "asks": [[185.0, 1.0]],
        "mid": 87.5,
        "spread_bps": 1.0,
        "recv_ms": base_ts + 20,
        "seq": 2
    })
    .to_string();

    let lines = vec![
        book_line("bulk", "BTC", 95_000.0, 95_005.0, base_ts + 10, 1),
        "{broken json line".to_string(),
        r#"{"type":"unknown_msg_kind","venue":"bulk","recv_ms":1760000400015}"#.to_string(),
        neg_book,
        oversized,
        book_line("bulk", "BTC", 95_002.0, 95_007.0, base_ts + 30, 2),
    ];

    let (addr, server) = spawn_single_batch_tcp_gateway(lines);
    let dir = tempdir().unwrap();
    let ndjson_path = dir.path().join("malformed.ndjson");
    let manifest_path = dir.path().join("malformed.manifest.json");

    let mut cfg = ShadowFeedRecorderConfig::new(
        FeedSource::LocalTcp { addr },
        ndjson_path.clone(),
        manifest_path.clone(),
    );
    cfg.eof_behavior = EofBehavior::FinishCleanly;
    cfg.max_line_bytes = 512;

    let manifest = ShadowFeedRecorder::new(cfg).unwrap().run().unwrap();
    server.join().unwrap();

    assert_eq!(manifest.malformed_lines, 4);
    assert_eq!(manifest.oversized_lines, 1);
    assert_eq!(manifest.unknown_message_types, vec!["unknown_msg_kind"]);
    assert_eq!(manifest.symbol_invalidations.len(), 1);
    assert_eq!(
        manifest.symbol_invalidations[0].reason,
        "book_non_finite_or_negative"
    );
    // 2 valid books + 1 emitted `book_non_finite` symbol invalidation status
    assert_eq!(manifest.event_counts.arb5_book, 2);
    assert_eq!(manifest.event_counts.feed_status, 1);
    assert_eq!(manifest.event_counts.total_written, 3);
    assert!(!manifest.complete_for_comparison);
    assert!(manifest
        .incompleteness_reasons
        .iter()
        .any(|r| r.starts_with("malformed_lines_detected")));
    assert!(manifest
        .incompleteness_reasons
        .iter()
        .any(|r| r.starts_with("oversized_lines_detected")));
    assert!(manifest
        .incompleteness_reasons
        .iter()
        .any(|r| r.starts_with("unknown_message_types_detected")));

    // Output NDJSON remains strictly parseable with 0 skipped lines!
    let raw = fs::read(&ndjson_path).unwrap();
    let (_, summary) = load_arb5_ndjson_events(Cursor::new(raw)).unwrap();
    assert_eq!(summary.skipped_lines, 0);
}

#[test]
fn e2e_backpressure_bounded_channel_drops_counted_and_marked_incomplete() {
    let base_ts = 1_760_000_500_000i64;
    let lines: Vec<String> = (1..=40u64)
        .map(|seq| {
            book_line(
                "bulk",
                "BTC",
                95_000.0 + seq as f64 * 0.1,
                95_005.0 + seq as f64 * 0.1,
                base_ts + seq as i64,
                seq,
            )
        })
        .collect();

    let (addr, server) = spawn_single_batch_tcp_gateway(lines);
    let dir = tempdir().unwrap();
    let ndjson_path = dir.path().join("bp.ndjson");
    let manifest_path = dir.path().join("bp.manifest.json");

    let mut cfg = ShadowFeedRecorderConfig::new(
        FeedSource::LocalTcp { addr },
        ndjson_path.clone(),
        manifest_path.clone(),
    );
    cfg.eof_behavior = EofBehavior::FinishCleanly;
    cfg.channel_capacity = 2;
    cfg.writer_delay_ms_for_test = 25;

    let manifest = ShadowFeedRecorder::new(cfg).unwrap().run().unwrap();
    server.join().unwrap();

    assert!(
        manifest.backpressure_drops > 0,
        "expected non-zero backpressure drops with capacity=2 and 25ms writer delay"
    );
    assert_eq!(
        manifest.event_counts.arb5_book
            + manifest.event_counts.arb5_funding
            + manifest.event_counts.feed_status,
        manifest.event_counts.total_written
    );
    assert_eq!(
        manifest.event_counts.total_written + manifest.backpressure_drops,
        40
    );
    assert!(!manifest.complete_for_comparison);
    assert!(manifest
        .incompleteness_reasons
        .iter()
        .any(|r| r.starts_with("backpressure_drops_detected")));
}

#[test]
fn e2e_truncation_limits_max_events_max_bytes_and_max_duration() {
    let base_ts = 1_760_000_600_000i64;
    let batch: Vec<String> = (1..=10u64)
        .map(|seq| book_line("bulk", "BTC", 95_000.0, 95_005.0, base_ts + seq as i64, seq))
        .collect();

    // 1. max_events cap
    {
        let (addr, server) = spawn_single_batch_tcp_gateway(batch.clone());
        let dir = tempdir().unwrap();
        let mut cfg = ShadowFeedRecorderConfig::new(
            FeedSource::LocalTcp { addr },
            dir.path().join("ev_cap.ndjson"),
            dir.path().join("ev_cap.manifest.json"),
        );
        cfg.eof_behavior = EofBehavior::FinishCleanly;
        cfg.max_events = Some(3);
        let manifest = ShadowFeedRecorder::new(cfg).unwrap().run().unwrap();
        server.join().unwrap();
        assert_eq!(manifest.event_counts.total_written, 3);
        assert_eq!(
            manifest.truncated_by_limit.as_deref(),
            Some("max_events_reached")
        );
        assert!(!manifest.complete_for_comparison);
        assert!(manifest
            .incompleteness_reasons
            .contains(&"truncated_by_limit:max_events_reached".to_string()));
    }

    // 2. max_bytes cap
    {
        let (addr, server) = spawn_single_batch_tcp_gateway(batch);
        let dir = tempdir().unwrap();
        let mut cfg = ShadowFeedRecorderConfig::new(
            FeedSource::LocalTcp { addr },
            dir.path().join("byte_cap.ndjson"),
            dir.path().join("byte_cap.manifest.json"),
        );
        cfg.eof_behavior = EofBehavior::FinishCleanly;
        cfg.max_bytes = Some(450);
        let manifest = ShadowFeedRecorder::new(cfg).unwrap().run().unwrap();
        server.join().unwrap();
        assert!(manifest.event_counts.total_written >= 1);
        assert!(manifest.event_counts.total_written_bytes <= 450);
        assert_eq!(
            manifest.truncated_by_limit.as_deref(),
            Some("max_bytes_reached")
        );
        assert!(!manifest.complete_for_comparison);
        assert!(manifest
            .incompleteness_reasons
            .contains(&"truncated_by_limit:max_bytes_reached".to_string()));
    }

    // 3. max_duration_ms cap
    {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let server = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let l1 = book_line("bulk", "BTC", 95_000.0, 95_005.0, base_ts + 1, 1);
            let _ = writeln!(s, "{l1}");
            let _ = s.flush();
            thread::sleep(Duration::from_millis(400));
        });
        let dir = tempdir().unwrap();
        let mut cfg = ShadowFeedRecorderConfig::new(
            FeedSource::LocalTcp { addr },
            dir.path().join("dur_cap.ndjson"),
            dir.path().join("dur_cap.manifest.json"),
        );
        cfg.eof_behavior = EofBehavior::Reconnect;
        cfg.max_duration_ms = Some(150);
        cfg.read_timeout_ms = 5_000;
        let manifest = ShadowFeedRecorder::new(cfg).unwrap().run().unwrap();
        server.join().unwrap();
        assert_eq!(
            manifest.truncated_by_limit.as_deref(),
            Some("max_duration_reached")
        );
        assert!(!manifest.complete_for_comparison);
        assert!(manifest
            .incompleteness_reasons
            .contains(&"truncated_by_limit:max_duration_reached".to_string()));
    }
}

#[test]
fn security_non_loopback_tcp_uds_permissions_and_exclusive_output_isolation() {
    let dir = tempdir().unwrap();

    // 1. Non-loopback TCP MUST be rejected without creating any output file
    for bad_addr in [
        "8.8.8.8:9000",
        "0.0.0.0:19500",
        "example.com:9000",
        "127.0.0.1:0",
    ] {
        let out = dir.path().join("should_not_exist.ndjson");
        let man = dir.path().join("should_not_exist.manifest.json");
        let cfg = ShadowFeedRecorderConfig::new(
            FeedSource::LocalTcp {
                addr: bad_addr.into(),
            },
            out.clone(),
            man.clone(),
        );
        let err = ShadowFeedRecorder::new(cfg).unwrap().run().unwrap_err();
        assert!(
            matches!(err, ShadowFeedError::NonLoopbackTcpRejected(_)),
            "expected NonLoopbackTcpRejected for '{bad_addr}', got {err:?}"
        );
        assert!(!out.exists(), "must not create NDJSON on rejected source");
        assert!(!man.exists(), "must not create manifest on rejected source");
    }

    // 2. Cross-platform UDS permission & ownership rules (0600 only, non-symlink, socket, same UID)
    let ok_meta = UnixSocketMetadata {
        is_symlink: false,
        is_socket: true,
        mode: 0o140600,
        uid: 501,
    };
    assert!(validate_unix_socket_metadata(&ok_meta, 501).is_ok());
    assert!(validate_unix_socket_metadata(
        &UnixSocketMetadata {
            mode: 0o140644,
            ..ok_meta
        },
        501
    )
    .is_err());
    assert!(validate_unix_socket_metadata(
        &UnixSocketMetadata {
            mode: 0o140660,
            ..ok_meta
        },
        501
    )
    .is_err());
    assert!(validate_unix_socket_metadata(
        &UnixSocketMetadata {
            is_symlink: true,
            ..ok_meta
        },
        501
    )
    .is_err());
    assert!(validate_unix_socket_metadata(
        &UnixSocketMetadata {
            is_socket: false,
            ..ok_meta
        },
        501
    )
    .is_err());
    assert!(validate_unix_socket_metadata(&ok_meta, 502).is_err());

    // 3. Exclusive output creation prevents overwriting existing NDJSON or Manifest or aliasing
    let existing_ndjson = dir.path().join("existing.ndjson");
    fs::write(&existing_ndjson, b"precious_existing_data").unwrap();
    let fresh_manifest = dir.path().join("fresh.manifest.json");
    let cfg_overwrite_ndjson = ShadowFeedRecorderConfig::new(
        FeedSource::LocalTcp {
            addr: "127.0.0.1:19500".into(),
        },
        existing_ndjson.clone(),
        fresh_manifest.clone(),
    );
    let err = ShadowFeedRecorder::new(cfg_overwrite_ndjson)
        .unwrap()
        .run()
        .unwrap_err();
    assert!(matches!(err, ShadowFeedError::OutputPathViolation(_)));
    assert_eq!(
        fs::read(&existing_ndjson).unwrap(),
        b"precious_existing_data"
    );
    assert!(!fresh_manifest.exists());

    // Alias NDJSON == Manifest rejected
    let alias = dir.path().join("same_file.json");
    let cfg_alias = ShadowFeedRecorderConfig::new(
        FeedSource::LocalTcp {
            addr: "127.0.0.1:19500".into(),
        },
        alias.clone(),
        alias.clone(),
    );
    let err = ShadowFeedRecorder::new(cfg_alias)
        .unwrap()
        .run()
        .unwrap_err();
    assert!(matches!(err, ShadowFeedError::OutputPathViolation(_)));
    assert!(!alias.exists());
}

#[test]
fn manifest_tamper_and_failed_permission_invariants_fail_closed() {
    let base_ts = 1_760_000_700_000i64;
    let lines = vec![
        book_line("bulk", "BTC", 95_000.0, 95_005.0, base_ts, 1),
        "{corrupt".to_string(),
    ];
    let (addr, server) = spawn_single_batch_tcp_gateway(lines);
    let dir = tempdir().unwrap();
    let ndjson_path = dir.path().join("tamper.ndjson");
    let manifest_path = dir.path().join("tamper.manifest.json");

    let mut cfg = ShadowFeedRecorderConfig::new(
        FeedSource::LocalTcp { addr },
        ndjson_path.clone(),
        manifest_path.clone(),
    );
    cfg.eof_behavior = EofBehavior::FinishCleanly;
    let mut manifest = ShadowFeedRecorder::new(cfg).unwrap().run().unwrap();
    server.join().unwrap();

    assert!(!manifest.complete_for_comparison);

    // Tamper 1: forcibly flip complete_for_comparison=true in manifest JSON despite malformed_lines=1
    let mut tampered = manifest.clone();
    tampered.complete_for_comparison = true;
    tampered.incompleteness_reasons.clear();
    let tampered_path = dir.path().join("tampered.manifest.json");
    fs::write(&tampered_path, tampered.to_json_pretty().unwrap()).unwrap();
    assert!(verify_recorded_stream_manifest(&ndjson_path, &tampered_path).is_err());

    // Tamper 2: mutate NDJSON bytes -> SHA-256 mismatch caught
    let mut bytes = fs::read(&ndjson_path).unwrap();
    bytes.push(b' ');
    let mutated_ndjson = dir.path().join("mutated.ndjson");
    fs::write(&mutated_ndjson, bytes).unwrap();
    assert!(verify_recorded_stream_manifest(&mutated_ndjson, &manifest_path).is_err());

    // Hard invariant: permission_check_passed == false forces complete_for_comparison == false
    manifest.malformed_lines = 0;
    manifest.permission_check_passed = false;
    manifest.recompute_completeness();
    assert!(!manifest.complete_for_comparison);
    assert!(manifest
        .incompleteness_reasons
        .contains(&"source_permission_check_failed".to_string()));
}

#[test]
fn cli_binary_records_diagnostic_stream_and_rejects_remote_tcp() {
    let bin = env!("CARGO_BIN_EXE_shadow_feed_recorder");
    let base_ts = 1_760_000_800_000i64;
    let lines = vec![
        status_line("bulk", true, None, "ws_connected", base_ts),
        book_line("bulk", "BTC", 95_000.0, 95_005.0, base_ts + 10, 1),
        funding_line("bulk", "BTC", "crypto", 0.0002, 95_002.5, base_ts + 11, 2),
    ];
    let (addr, server) = spawn_single_batch_tcp_gateway(lines);
    let dir = tempdir().unwrap();
    let out_ndjson = dir.path().join("cli.ndjson");
    let out_manifest = dir.path().join("cli.manifest.json");

    let status = Command::new(bin)
        .args([
            "--tcp",
            &addr,
            "--out",
            out_ndjson.to_str().unwrap(),
            "--manifest",
            out_manifest.to_str().unwrap(),
            "--eof-mode",
            "finish",
        ])
        .output()
        .expect("run shadow_feed_recorder CLI");
    server.join().unwrap();

    assert!(
        status.status.code() == Some(3),
        "CLI failed: stderr={}",
        String::from_utf8_lossy(&status.stderr)
    );
    let verified = verify_recorded_stream_manifest(&out_ndjson, &out_manifest).unwrap();
    assert!(require_complete_for_comparison(&verified).is_err());
    assert_eq!(verified.event_counts.total_written, 3);

    // CLI rejects non-loopback TCP endpoint
    let bad_ndjson = dir.path().join("bad.ndjson");
    let bad_manifest = dir.path().join("bad.manifest.json");
    let bad_out = Command::new(bin)
        .args([
            "--tcp",
            "8.8.8.8:9000",
            "--out",
            bad_ndjson.to_str().unwrap(),
            "--manifest",
            bad_manifest.to_str().unwrap(),
        ])
        .output()
        .expect("run shadow_feed_recorder CLI negative test");
    assert!(!bad_out.status.success());
    assert!(!bad_ndjson.exists());
    assert!(!bad_manifest.exists());
}

#[cfg(unix)]
#[test]
fn unix_real_uds_socket_0600_allowed_and_0644_or_symlink_rejected() {
    use std::os::unix::fs::{symlink, PermissionsExt};
    use std::os::unix::net::UnixListener;

    let dir = tempdir().unwrap();
    let sock_path = dir.path().join("arb5.sock");
    let listener = UnixListener::bind(&sock_path).unwrap();
    fs::set_permissions(&sock_path, fs::Permissions::from_mode(0o644)).unwrap();

    // 0644 must be rejected
    let err = ShadowFeedRecorder::new(ShadowFeedRecorderConfig::new(
        FeedSource::UnixSocket {
            path: sock_path.clone(),
        },
        dir.path().join("bad_perm.ndjson"),
        dir.path().join("bad_perm.manifest.json"),
    ))
    .unwrap()
    .run()
    .unwrap_err();
    assert!(matches!(err, ShadowFeedError::UdsPermissionViolation(_)));

    // 0600 symlink must still be rejected
    fs::set_permissions(&sock_path, fs::Permissions::from_mode(0o600)).unwrap();
    let link_path = dir.path().join("arb5_link.sock");
    symlink(&sock_path, &link_path).unwrap();
    let err = ShadowFeedRecorder::new(ShadowFeedRecorderConfig::new(
        FeedSource::UnixSocket { path: link_path },
        dir.path().join("bad_link.ndjson"),
        dir.path().join("bad_link.manifest.json"),
    ))
    .unwrap()
    .run()
    .unwrap_err();
    assert!(matches!(err, ShadowFeedError::UdsPermissionViolation(_)));

    // Real 0600 non-symlink UDS succeeds end-to-end
    let base_ts = 1_760_000_900_000i64;
    let srv = thread::spawn(move || {
        let (mut conn, _) = listener.accept().unwrap();
        let _ = writeln!(
            conn,
            "{}",
            book_line("bulk", "BTC", 95_000.0, 95_005.0, base_ts, 1)
        );
        let _ = conn.flush();
    });
    let mut cfg = ShadowFeedRecorderConfig::new(
        FeedSource::UnixSocket { path: sock_path },
        dir.path().join("uds_ok.ndjson"),
        dir.path().join("uds_ok.manifest.json"),
    );
    cfg.eof_behavior = EofBehavior::FinishCleanly;
    let manifest = ShadowFeedRecorder::new(cfg).unwrap().run().unwrap();
    srv.join().unwrap();
    assert!(manifest.diagnostic_only && !manifest.complete_for_comparison);
    assert_eq!(manifest.source_kind, "unix_socket");
    assert_eq!(manifest.event_counts.total_written, 1);
}

#[test]
fn e2e_read_timeout_zero_events_and_reconnect_exhaustion_mark_incomplete() {
    // 1. Zero-event clean EOF -> complete_for_comparison == false
    {
        let (addr, server) = spawn_single_batch_tcp_gateway(vec![]);
        let dir = tempdir().unwrap();
        let mut cfg = ShadowFeedRecorderConfig::new(
            FeedSource::LocalTcp { addr },
            dir.path().join("empty.ndjson"),
            dir.path().join("empty.manifest.json"),
        );
        cfg.eof_behavior = EofBehavior::FinishCleanly;
        let manifest = ShadowFeedRecorder::new(cfg).unwrap().run().unwrap();
        server.join().unwrap();
        assert_eq!(manifest.event_counts.total_written, 0);
        assert!(!manifest.complete_for_comparison);
        assert!(manifest
            .incompleteness_reasons
            .contains(&"no_valid_events_recorded".to_string()));
    }

    // 2. Read stall timeout triggers reconnect + emits disconnect/reconnect markers
    {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let stop_flag = Arc::new(AtomicBool::new(false));
        let stop_srv = Arc::clone(&stop_flag);
        let base_ts = 1_760_000_950_000i64;
        let server = thread::spawn(move || {
            // Conn 1 sends 1 book then stalls silently beyond read_timeout_ms=120
            let (mut s1, _) = listener.accept().unwrap();
            let _ = writeln!(
                s1,
                "{}",
                book_line("bulk", "BTC", 95_000.0, 95_005.0, base_ts, 1)
            );
            let _ = s1.flush();
            // Accept conn 2 after recorder times out & reconnects
            let (mut s2, _) = listener.accept().unwrap();
            let _ = writeln!(
                s2,
                "{}",
                book_line("bulk", "BTC", 95_002.0, 95_007.0, base_ts + 250, 2)
            );
            let _ = s2.flush();
            thread::sleep(Duration::from_millis(60));
            stop_srv.store(true, Ordering::SeqCst);
            thread::sleep(Duration::from_millis(120));
            drop(s1);
            drop(s2);
        });
        let dir = tempdir().unwrap();
        let mut cfg = ShadowFeedRecorderConfig::new(
            FeedSource::LocalTcp { addr },
            dir.path().join("stall.ndjson"),
            dir.path().join("stall.manifest.json"),
        );
        cfg.eof_behavior = EofBehavior::Reconnect;
        cfg.read_timeout_ms = 120;
        cfg.reconnect_initial_backoff_ms = 15;
        cfg.reconnect_max_backoff_ms = 50;
        cfg.max_reconnect_attempts = 5;
        let manifest = ShadowFeedRecorder::with_stop_flag(cfg, stop_flag)
            .unwrap()
            .run()
            .unwrap();
        server.join().unwrap();
        assert_eq!(manifest.disconnect_count, 1);
        assert_eq!(manifest.reconnect_count, 1);
        assert!(manifest.disconnect_windows[0]
            .reason
            .starts_with("read_timeout_"));
        assert!(!manifest.complete_for_comparison);
    }

    // 3. Reconnect exhaustion -> abnormally_terminated == true & complete_for_comparison == false
    {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let base_ts = 1_760_000_980_000i64;
        let server = thread::spawn(move || {
            let (mut s1, _) = listener.accept().unwrap();
            let _ = writeln!(
                s1,
                "{}",
                book_line("bulk", "BTC", 95_000.0, 95_005.0, base_ts, 1)
            );
            let _ = s1.flush();
            drop(s1);
            // Drop listener immediately so reconnect attempts fail with connection refused
            drop(listener);
        });
        let dir = tempdir().unwrap();
        let mut cfg = ShadowFeedRecorderConfig::new(
            FeedSource::LocalTcp { addr },
            dir.path().join("exhaust.ndjson"),
            dir.path().join("exhaust.manifest.json"),
        );
        cfg.eof_behavior = EofBehavior::Reconnect;
        cfg.connect_timeout_ms = 200;
        cfg.reconnect_initial_backoff_ms = 10;
        cfg.reconnect_max_backoff_ms = 20;
        cfg.max_reconnect_attempts = 2;
        let manifest = ShadowFeedRecorder::new(cfg).unwrap().run().unwrap();
        server.join().unwrap();
        assert_eq!(manifest.disconnect_count, 1);
        assert_eq!(manifest.reconnect_count, 0);
        assert!(manifest.abnormally_terminated);
        assert!(manifest
            .termination_error
            .as_deref()
            .is_some_and(|s| s.contains("reconnect budget exhausted")));
        assert!(!manifest.complete_for_comparison);
    }
}

#[test]
fn static_read_only_and_credential_free_isolation_audit() {
    // Verify shadow_feed.rs and shadow_feed_recorder.rs do not reference order execution
    // gateways or credential env keys.
    let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let lib_src = fs::read_to_string(manifest_dir.join("src/shadow_feed.rs")).unwrap();
    let bin_src = fs::read_to_string(manifest_dir.join("src/bin/shadow_feed_recorder.rs")).unwrap();

    for (name, src) in [
        ("src/shadow_feed.rs", lib_src.as_str()),
        ("src/bin/shadow_feed_recorder.rs", bin_src.as_str()),
    ] {
        // Strip doc comments before scanning code tokens so explanatory safety comments
        // documenting what is excluded do not false-positive.
        let code_only: String = src
            .lines()
            .filter(|line| {
                let t = line.trim_start();
                !t.starts_with("//!") && !t.starts_with("///") && !t.starts_with("//")
            })
            .collect::<Vec<_>>()
            .join("\n");

        for forbidden in [
            "VenueGateway",
            "PlaceOrderRequest",
            "CancelOrderRequest",
            "TradingEngine",
            "place_order",
            "cancel_order",
            "PRIVATE_KEY",
            "API_SECRET",
            "API_KEY",
            "SIGNER",
        ] {
            assert!(
                !code_only.contains(forbidden),
                "read-only isolation violated: {name} contains forbidden token '{forbidden}'"
            );
        }
    }
}

fn v2_lines() -> Vec<String> {
    use trading_core::shadow_feed::LocalAttestedPublisher;
    let mut pub2=LocalAttestedPublisher::new("mock-feed");
    let book=|seq,ts|serde_json::from_str(&book_line("bulk","BTC",10.,11.,ts,seq)).unwrap();
    let funding=serde_json::from_str(&funding_line("bulk","BTC","crypto",0.001,10.,990,2)).unwrap();
    vec![
        pub2.snapshot_begin(1000),
        pub2.snapshot_item(1000,book(9,999)),
        pub2.snapshot_item(1000,funding),
        pub2.snapshot_end(1000,3),
        pub2.delta(1010,book(10,1010)),
        pub2.delta(1020,serde_json::from_str(&status_line("bulk",true,Some("BTC"),"lost",1020)).unwrap()),
        pub2.delta(1030,book(11,1030)),
        pub2.stream_end(1100),
    ]
}

fn capture(lines: Vec<String>)->(Vec<u8>,Vec<u8>,trading_core::shadow_feed::ShadowFeedManifest) {
    let dir=tempdir().unwrap();
    let (addr,server)=spawn_single_batch_tcp_gateway(lines);
    let data=dir.path().join("data");
    let meta=dir.path().join("meta");
    let mut cfg=ShadowFeedRecorderConfig::new(FeedSource::LocalTcp{addr},data.clone(),meta.clone());
    cfg.eof_behavior=EofBehavior::FinishCleanly;
    let m=ShadowFeedRecorder::new(cfg).unwrap().run().unwrap();
    server.join().unwrap();
    (fs::read(data).unwrap(),fs::read(meta).unwrap(),m)
}

#[test]
fn verified_v2_cache_live_status_and_receipt() {
    use trading_core::shadow_feed::*;
    let (data,meta,m)=capture(v2_lines());
    assert!(m.complete_for_comparison,"{:?}",m);
    let policy=ComparisonAdmissionPolicy::default();
    let v=load_bound_market_stream_from_bytes(&data,&meta,&sha256_hex(&data),&sha256_hex(&meta),&policy).unwrap();
    assert_eq!(v.events.len(),5);
    assert_eq!(v.symbol_disconnect_events,1);
    assert_eq!((v.first_event_ts_ms,v.last_event_ts_ms),(1010,1030));
    assert!(load_bound_market_stream_from_bytes(&data,&meta,&sha256_hex(&data),"",&policy).is_err());
    let mut changes=Vec::new();
    let mut bad=m.clone(); bad.boundary_watermarks.snapshot_watermark_seq=Some(4);changes.push(bad);
    let mut bad=m.clone();bad.event_counts.feed_status_connected=0;changes.push(bad);
    let mut bad=m.clone();bad.symbols_seen.push("ETH".into());changes.push(bad);
    let mut bad=m.clone();bad.symbol_invalidations.clear();changes.push(bad);
    let mut bad=m.clone();bad.planned_duration_ms=Some(101);changes.push(bad);
    let mut bad=m.clone();bad.stop_reason=RecordingStopReason::ExternalStopSignal;changes.push(bad);
    for mut bad in changes {
        bad.recompute_completeness();
        assert!(load_and_verify_recorded_market_stream_from_bytes(&data,&serde_json::to_vec(&bad).unwrap(),&policy).is_err());
    }
}

#[test]
fn missing_status_or_boundary_and_false_watermark_fail_closed(){
    use trading_core::shadow_feed::*;
    let policy=ComparisonAdmissionPolicy::default();
    for i in [0,1,3,5,7] {
        let mut lines=v2_lines();lines.remove(i);
        let (data,meta,mut m)=capture(lines);
        assert!(m.diagnostic_only && !m.complete_for_comparison);
        assert!(load_and_verify_recorded_market_stream_from_bytes(&data,&meta,&policy).is_err());
        if i==5 {
            assert_eq!(m.seq_gaps_total,1);
            m.seq_gaps.clear();m.seq_gaps_total=0;m.recompute_completeness();
            assert!(verify_recorded_stream_manifest_bytes(&data,&serde_json::to_vec(&m).unwrap()).is_err());
        }
    }
    for (i,key,val) in [(3,"snapshot_watermark_seq",serde_json::json!(77)),(6,"publisher_instance_id",serde_json::json!("restart")),(7,"publisher_drop_count",serde_json::json!(1)),(5,"phase",serde_json::json!("heartbeat"))] {
        let mut lines=v2_lines();
        let mut frame:serde_json::Value=serde_json::from_str(&lines[i]).unwrap();
        frame[key]=val;lines[i]=frame.to_string();
        assert!(capture(lines).2.diagnostic_only);
    }
    let mut lines=v2_lines();lines.push(lines[4].clone());
    assert!(capture(lines).2.diagnostic_only);
}

#[cfg(target_os="linux")]
#[test]
fn uds_split_status_trickle_eof_drop_and_planned_window(){
    use std::os::unix::{fs::PermissionsExt,net::UnixListener};
    use trading_core::shadow_feed::*;
    for case in ["split","trickle","partial","lost","early","planned","no_end","cap"]{
        let dir=tempdir().unwrap();
        let path=dir.path().join("uds");
        let listener=UnixListener::bind(&path).unwrap();
        fs::set_permissions(&path,fs::Permissions::from_mode(0o600)).unwrap();
        let mut cfg=ShadowFeedRecorderConfig::new(FeedSource::UnixSocket{path},dir.path().join("data"),dir.path().join("meta"));
        cfg.eof_behavior=EofBehavior::FinishCleanly;
        cfg.max_reconnect_attempts=1;
        cfg.reconnect_initial_backoff_ms=1;
        cfg.read_timeout_ms=700;
        cfg.frame_timeout_ms=if case=="trickle" {60} else {400};
        if matches!(case,"early"|"planned"|"no_end"){cfg.planned_duration_ms=Some(50);}
        if case=="cap"{cfg.max_duration_ms=Some(50);}
        let server=thread::spawn(move||{
            let (mut conn,_)=listener.accept().unwrap();drop(listener);
            let frames=v2_lines();
            writeln!(conn,"{}",frames[..5].join("\n")).unwrap();
            match case {
                "split"|"partial"|"cap"=>{
                    conn.write_all(&frames[5].as_bytes()[..33]).unwrap();
                    thread::sleep(Duration::from_millis(130));
                    if case!="split"{return;}
                    writeln!(conn,"{}",&frames[5][33..]).unwrap();
                }
                "trickle"=>{for b in frames[5].bytes(){if conn.write_all(&[b]).is_err(){return;}thread::sleep(Duration::from_millis(5));}return;}
                "lost"=>(),
                _=>writeln!(conn,"{}",frames[5]).unwrap(),
            }
            writeln!(conn,"{}",frames[6]).unwrap();
            if case=="planned"{thread::sleep(Duration::from_millis(90));}
            if case!="no_end"{writeln!(conn,"{}",frames[7]).unwrap();}
        });
        let m=ShadowFeedRecorder::new(cfg).unwrap().run().unwrap();server.join().unwrap();
        assert_eq!(m.complete_for_comparison,matches!(case,"split"|"planned"),"{case}: {m:?}");
        match case {
            "split"=>assert_eq!(m.event_counts.feed_status,1),
            "partial"|"cap"|"trickle"=>assert!(m.unterminated_frames>0),
            "lost"=>assert_eq!(m.seq_gaps_total,1),
            "planned"=>assert!(matches!(m.stop_reason,RecordingStopReason::PlannedWindowCompleted{..})),
            _=>assert!(matches!(m.stop_reason,RecordingStopReason::PrematureEof{..})),
        }
    }
}

/// Permanent cross-platform regression covering ALL 14 `accept57023/wire.py` scenarios plus
/// `accept57023/tests/probe.rs` (`erased_gap` manifest tamper rejection).
#[test]
fn accept57023_all_14_wire_scenarios_and_erased_gap_tamper() {
    use std::process::Command;

    let book = |n: u64, sym: &str, t: Option<i64>| -> Vec<u8> {
        let ts = t.unwrap_or(1000 + n as i64);
        let s = serde_json::json!({
            "venue": "bulk", "type": "arb5_book", "raw_symbol": sym, "symbol": sym,
            "mid": 10.5, "spread_bps": 952.38, "bids": [[10.0, 5.0]], "asks": [[11.0, 2.0]],
            "seq": n, "recv_ms": ts
        })
        .to_string();
        format!("{s}\n").into_bytes()
    };
    let funding = |n: u64| -> Vec<u8> {
        let s = serde_json::json!({
            "venue": "bulk", "type": "arb5_funding", "symbol": "BTC", "raw_symbol": "BTC",
            "category": "crypto", "index_px": 10.0, "funding_interval_h": 1.0,
            "rate_1h_dec": 0.0001, "mark_px": 10.0, "seq": n, "recv_ms": 1000 + n as i64
        })
        .to_string();
        format!("{s}\n").into_bytes()
    };
    let st = format!(
        "{}\n",
        serde_json::json!({"venue":"bulk","type":"feed_status","connected":true,"ws_recv_ms":990})
    )
    .into_bytes();
    let down = format!(
        "{}\n",
        serde_json::json!({"venue":"bulk","type":"feed_status","connected":false,"ws_recv_ms":1002,"reason":"lost"})
    )
    .into_bytes();

    enum Chunk {
        Bytes(Vec<u8>),
        SleepMs(u64),
        WaitUntilDone,
    }
    let cat = |parts: &[&[u8]]| -> Vec<u8> {
        let mut v = Vec::new();
        for p in parts {
            v.extend_from_slice(p);
        }
        v
    };

    let cases: Vec<(&str, Vec<Chunk>, Vec<&str>, i32, usize, &str)> = vec![
        ("good", vec![Chunk::Bytes(cat(&[&st, &book(1, "BTC", None), &funding(2), &book(3, "BTC", None)]))], vec![], 3, 4, "legacy_v1_protocol_diagnostic_only"),
        ("warm", vec![Chunk::Bytes(cat(&[&st, &book(9, "BTC", None), &funding(2), &book(10, "BTC", None), &book(11, "BTC", None)]))], vec![], 3, 5, "global_time_regressions_detected"),
        ("race", vec![Chunk::Bytes(cat(&[&book(1, "BTC", None), &book(3, "ETH", None), &book(2, "BTC", None)]))], vec![], 3, 3, "global_time_regressions_detected"),
        ("timer", vec![Chunk::Bytes(cat(&[&st, &book(1, "BTC", None)])), Chunk::SleepMs(20), Chunk::Bytes(book(2, "BTC", None)), Chunk::SleepMs(20), Chunk::Bytes(book(3, "BTC", None)), Chunk::WaitUntilDone], vec!["--max-duration-ms", "250"], 3, 4, "truncated_by_limit:max_duration_reached"),
        ("early", vec![Chunk::Bytes(cat(&[&st, &book(1, "BTC", None)]))], vec!["--max-duration-ms", "5000"], 2, 2, "premature_eof"),
        ("lost", vec![Chunk::Bytes(cat(&[&book(1, "BTC", None), &book(3, "BTC", None)]))], vec![], 3, 2, "seq_gaps_detected(1)"),
        ("statuslost", vec![Chunk::Bytes(cat(&[&book(1, "BTC", None), &book(2, "BTC", None)]))], vec![], 3, 2, "legacy_v1_protocol_diagnostic_only"),
        ("trunc", vec![Chunk::Bytes(cat(&[&book(1, "BTC", None), &down[..33]]))], vec![], 2, 1, "unterminated_frames_detected(1)"),
        ("partial", vec![Chunk::Bytes(cat(&[&book(1, "BTC", None), &down[..33]])), Chunk::SleepMs(250)], vec![], 2, 1, "unterminated_frames_detected(1)"),
        ("split", vec![Chunk::Bytes(cat(&[&book(1, "BTC", None), &down[..down.len() - 1]])), Chunk::SleepMs(250), Chunk::Bytes(cat(&[b"\n", &book(2, "BTC", None)]))], vec![], 3, 3, "legacy_v1_protocol_diagnostic_only"),
        ("nonewline", vec![Chunk::Bytes({ let b = book(1, "BTC", None); b[..b.len() - 1].to_vec() })], vec![], 2, 0, "unterminated_frames_detected(1)"),
        ("onlydown", vec![Chunk::Bytes(down.clone())], vec![], 3, 1, "only_disconnected_status_recorded"),
        ("time", vec![Chunk::Bytes(cat(&[&book(1, "BTC", None), &book(2, "ETH", Some(999))]))], vec![], 3, 2, "global_time_regressions_detected(1)"),
        ("per", vec![Chunk::Bytes(cat(&[&book(1, "BTC", None), &book(3, "ETH", None)]))], vec!["--seq-mode", "per-stream"], 3, 2, "legacy_v1_protocol_diagnostic_only"),
    ];

    let dir = tempdir().unwrap();
    for (name, chunks, extra, want_code, want_lines, want_reason) in cases {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        let srv = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            for c in chunks {
                match c {
                    Chunk::Bytes(b) => {
                        let _ = sock.write_all(&b);
                    }
                    Chunk::SleepMs(ms) => thread::sleep(Duration::from_millis(ms)),
                    Chunk::WaitUntilDone => {
                        let _ = done_rx.recv_timeout(Duration::from_secs(10));
                    }
                }
            }
            let _ = sock.shutdown(std::net::Shutdown::Write);
        });
        let out_path = dir.path().join(format!("{name}.data"));
        let man_path = dir.path().join(format!("{name}.json"));
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_shadow_feed_recorder"));
        cmd.args([
            "--tcp",
            &addr.to_string(),
            "--out",
            out_path.to_str().unwrap(),
            "--manifest",
            man_path.to_str().unwrap(),
            "--eof-mode",
            "finish",
        ]);
        cmd.args(&extra);
        let output = cmd.output().unwrap();
        let _ = done_tx.send(());
        srv.join().unwrap();
        assert_eq!(
            output.status.code(),
            Some(want_code),
            "case={name} stderr={}",
            String::from_utf8_lossy(&output.stderr)
        );
        let mut manifest = verify_recorded_stream_manifest(&out_path, &man_path).unwrap();
        assert!(!manifest.complete_for_comparison, "case={name}");
        assert!(
            manifest
                .incompleteness_reasons
                .iter()
                .any(|r| r.contains(want_reason)),
            "case={name} reasons={:?}",
            manifest.incompleteness_reasons
        );
        let written_lines = fs::read_to_string(&out_path).unwrap().lines().count();
        assert_eq!(written_lines, want_lines, "case={name}");

        // Exact `accept57023/tests/probe.rs::erased_gap` tamper attack MUST fail closed!
        if name == "lost" {
            assert!(require_complete_for_comparison(&manifest).is_err());
            manifest.seq_gaps.clear();
            manifest.seq_gaps_total = 0;
            manifest.recompute_completeness();
            let edited = dir.path().join("edited.json");
            fs::write(&edited, manifest.to_json_pretty().unwrap()).unwrap();
            assert!(
                verify_recorded_stream_manifest(&out_path, &edited).is_err(),
                "tampering manifest to erase seq_gaps MUST be caught by single-pass stream re-audit"
            );
        }
    }
}
