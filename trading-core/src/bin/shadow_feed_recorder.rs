//! Credential-Free Read-Only Shadow Market-Feed Recorder CLI (`shadow_feed_recorder`).
//!
//! Strictly read-only: physically contains ZERO trading credentials, API keys, signers, or
//! order-execution gateways. Connects to Go `arb5-gateway` (legacy v1 diagnostic-only) or an
//! attested v2 publisher over Linux `0600` UDS or local loopback TCP, records a single-pass
//! verifiable NDJSON stream, and emits an integrity Manifest JSON.

use std::env;
use std::path::PathBuf;
use std::process;
use trading_core::shadow_feed::{
    EofBehavior, FeedSource, ProtocolMode, RecordingStopReason, SequenceMode, ShadowFeedRecorder,
    ShadowFeedRecorderConfig, DEFAULT_CHANNEL_CAPACITY, DEFAULT_CONNECT_TIMEOUT_MS,
    DEFAULT_FRAME_TIMEOUT_MS, DEFAULT_MAX_LINE_BYTES, DEFAULT_MAX_RECONNECT_ATTEMPTS,
    DEFAULT_READ_TIMEOUT_MS, DEFAULT_RECONNECT_INITIAL_BACKOFF_MS,
    DEFAULT_RECONNECT_MAX_BACKOFF_MS,
};

fn print_usage() {
    println!(
        "shadow_feed_recorder (credential-free read-only Go arb5-gateway / attested-v2 NDJSON recorder)\n\
         Transport (must specify exactly one):\n\
           --uds <path>                       Linux/Unix Domain Socket (requires 0600, non-symlink, same UID)\n\
           --tcp <addr>                       Local loopback TCP only (127.0.0.1:<port>, [::1]:<port>, localhost:<port>)\n\
         Required Exclusive Outputs (create_new; never overwrites existing files):\n\
           --out <ndjson_path>                Recorded NDJSON stream\n\
           --manifest <json_path>             Structured integrity & completeness Manifest JSON\n\
         Window, Protocol & Safety Bounds:\n\
           --planned-duration-ms <u64>        Planned live recording window ms (completing cleanly yields PlannedWindowCompleted; premature EOF fails)\n\
           --max-events <u64>                 Hard event count safety cap (truncation marks complete_for_comparison=false)\n\
           --max-bytes <u64>                  Hard output bytes safety cap (truncation marks complete_for_comparison=false)\n\
           --max-duration-ms <u64>            Hard duration safety cap ms (truncation marks complete_for_comparison=false)\n\
           --max-line-bytes <usize>           Max single wire line length in bytes [default: {DEFAULT_MAX_LINE_BYTES}]\n\
           --channel-capacity <usize>         Bounded sync_channel capacity [default: {DEFAULT_CHANNEL_CAPACITY}]\n\
           --read-timeout-ms <u64>            Socket read stall timeout ms [default: {DEFAULT_READ_TIMEOUT_MS}]\n\
           --frame-timeout-ms <u64>           Max ms allowed to finish a partial wire frame [default: {DEFAULT_FRAME_TIMEOUT_MS}]\n\
           --connect-timeout-ms <u64>         Socket connect timeout ms [default: {DEFAULT_CONNECT_TIMEOUT_MS}]\n\
           --reconnect-initial-backoff-ms <n> Initial exponential backoff ms [default: {DEFAULT_RECONNECT_INITIAL_BACKOFF_MS}]\n\
           --reconnect-max-backoff-ms <n>     Max exponential backoff ms [default: {DEFAULT_RECONNECT_MAX_BACKOFF_MS}]\n\
           --max-reconnect-attempts <u32>     Max reconnect attempts [default: {DEFAULT_MAX_RECONNECT_ATTEMPTS}]\n\
           --eof-mode <reconnect|finish>      Behavior on socket EOF [default: reconnect]\n\
           --protocol-mode <auto|legacy-v1|attested-v2> Wire protocol expectation [default: auto]\n\
           --seq-mode <gateway-global|per-stream> Legacy sequence check mode [default: gateway-global]\n\
           --require-complete                 Compatibility flag. Diagnostic captures always exit nonzero"
    );
}

fn next_val<'a>(args: &'a [String], i: &mut usize, flag: &str) -> Result<&'a str, String> {
    *i += 1;
    args.get(*i)
        .map(String::as_str)
        .ok_or_else(|| format!("{flag} requires a value"))
}

fn run_cli() -> Result<i32, Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().skip(1).collect();
    if args.is_empty() {
        print_usage();
        return Err("missing required arguments (pass --help for usage)".into());
    }

    let mut uds_path: Option<PathBuf> = None;
    let mut tcp_addr: Option<String> = None;
    let mut out_path: Option<PathBuf> = None;
    let mut manifest_path: Option<PathBuf> = None;
    let mut planned_duration_ms: Option<u64> = None;
    let mut max_events: Option<u64> = None;
    let mut max_bytes: Option<u64> = None;
    let mut max_duration_ms: Option<u64> = None;
    let mut max_line_bytes = DEFAULT_MAX_LINE_BYTES;
    let mut channel_capacity = DEFAULT_CHANNEL_CAPACITY;
    let mut read_timeout_ms = DEFAULT_READ_TIMEOUT_MS;
    let mut frame_timeout_ms = DEFAULT_FRAME_TIMEOUT_MS;
    let mut connect_timeout_ms = DEFAULT_CONNECT_TIMEOUT_MS;
    let mut reconnect_initial_backoff_ms = DEFAULT_RECONNECT_INITIAL_BACKOFF_MS;
    let mut reconnect_max_backoff_ms = DEFAULT_RECONNECT_MAX_BACKOFF_MS;
    let mut max_reconnect_attempts = DEFAULT_MAX_RECONNECT_ATTEMPTS;
    let mut eof_behavior = EofBehavior::Reconnect;
    let mut protocol_mode = ProtocolMode::Auto;
    let mut sequence_mode = SequenceMode::GatewayGlobalContiguous;
    

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--uds" => {
                uds_path = Some(PathBuf::from(next_val(&args, &mut i, "--uds")?));
            }
            "--tcp" => {
                tcp_addr = Some(next_val(&args, &mut i, "--tcp")?.to_string());
            }
            "--out" => {
                out_path = Some(PathBuf::from(next_val(&args, &mut i, "--out")?));
            }
            "--manifest" => {
                manifest_path = Some(PathBuf::from(next_val(&args, &mut i, "--manifest")?));
            }
            "--planned-duration-ms" => {
                planned_duration_ms = Some(next_val(&args, &mut i, "--planned-duration-ms")?.parse()?);
            }
            "--max-events" => {
                max_events = Some(next_val(&args, &mut i, "--max-events")?.parse()?);
            }
            "--max-bytes" => {
                max_bytes = Some(next_val(&args, &mut i, "--max-bytes")?.parse()?);
            }
            "--max-duration-ms" => {
                max_duration_ms = Some(next_val(&args, &mut i, "--max-duration-ms")?.parse()?);
            }
            "--max-line-bytes" => {
                max_line_bytes = next_val(&args, &mut i, "--max-line-bytes")?.parse()?;
            }
            "--channel-capacity" => {
                channel_capacity = next_val(&args, &mut i, "--channel-capacity")?.parse()?;
            }
            "--read-timeout-ms" => {
                read_timeout_ms = next_val(&args, &mut i, "--read-timeout-ms")?.parse()?;
            }
            "--frame-timeout-ms" => {
                frame_timeout_ms = next_val(&args, &mut i, "--frame-timeout-ms")?.parse()?;
            }
            "--connect-timeout-ms" => {
                connect_timeout_ms = next_val(&args, &mut i, "--connect-timeout-ms")?.parse()?;
            }
            "--reconnect-initial-backoff-ms" => {
                reconnect_initial_backoff_ms =
                    next_val(&args, &mut i, "--reconnect-initial-backoff-ms")?.parse()?;
            }
            "--reconnect-max-backoff-ms" => {
                reconnect_max_backoff_ms =
                    next_val(&args, &mut i, "--reconnect-max-backoff-ms")?.parse()?;
            }
            "--max-reconnect-attempts" => {
                max_reconnect_attempts =
                    next_val(&args, &mut i, "--max-reconnect-attempts")?.parse()?;
            }
            "--eof-mode" => {
                eof_behavior = match next_val(&args, &mut i, "--eof-mode")? {
                    "reconnect" => EofBehavior::Reconnect,
                    "finish" => EofBehavior::FinishCleanly,
                    other => {
                        return Err(format!(
                            "invalid --eof-mode '{other}'; expected 'reconnect' or 'finish'"
                        )
                        .into());
                    }
                };
            }
            "--protocol-mode" => {
                protocol_mode = match next_val(&args, &mut i, "--protocol-mode")? {
                    "auto" => ProtocolMode::Auto,
                    "legacy-v1" => ProtocolMode::LegacyArb5V1,
                    "attested-v2" => ProtocolMode::AttestedV2,
                    other => {
                        return Err(format!(
                            "invalid --protocol-mode '{other}'; expected 'auto', 'legacy-v1', or 'attested-v2'"
                        )
                        .into());
                    }
                };
            }
            "--seq-mode" => {
                sequence_mode = match next_val(&args, &mut i, "--seq-mode")? {
                    "gateway-global" => SequenceMode::GatewayGlobalContiguous,
                    "per-stream" => SequenceMode::PerStreamContiguous,
                    other => {
                        return Err(format!(
                            "invalid --seq-mode '{other}'; expected 'gateway-global' or 'per-stream'"
                        )
                        .into());
                    }
                };
            }
            "--require-complete" => {
                // Compatibility flag. Incomplete captures always exit nonzero.
            }
            "--help" | "-h" => {
                print_usage();
                return Ok(0);
            }
            other => {
                return Err(format!("unknown argument: {other}").into());
            }
        }
        i += 1;
    }

    let source = match (uds_path, tcp_addr) {
        (Some(path), None) => FeedSource::UnixSocket { path },
        (None, Some(addr)) => FeedSource::LocalTcp { addr },
        (Some(_), Some(_)) => {
            return Err("cannot specify both --uds and --tcp".into());
        }
        (None, None) => {
            return Err("must specify exactly one of --uds <path> or --tcp <addr>".into());
        }
    };

    let output_ndjson_path = out_path.ok_or("missing required --out <ndjson_path>")?;
    let output_manifest_path = manifest_path.ok_or("missing required --manifest <json_path>")?;

    let mut cfg = ShadowFeedRecorderConfig::new(source, output_ndjson_path, output_manifest_path);
    cfg.planned_duration_ms = planned_duration_ms;
    cfg.max_events = max_events;
    cfg.max_bytes = max_bytes;
    cfg.max_duration_ms = max_duration_ms;
    cfg.max_line_bytes = max_line_bytes;
    cfg.channel_capacity = channel_capacity;
    cfg.read_timeout_ms = read_timeout_ms;
    cfg.frame_timeout_ms = frame_timeout_ms;
    cfg.connect_timeout_ms = connect_timeout_ms;
    cfg.reconnect_initial_backoff_ms = reconnect_initial_backoff_ms;
    cfg.reconnect_max_backoff_ms = reconnect_max_backoff_ms;
    cfg.max_reconnect_attempts = max_reconnect_attempts;
    cfg.eof_behavior = eof_behavior;
    cfg.protocol_mode = protocol_mode;
    cfg.sequence_mode = sequence_mode;

    let recorder = ShadowFeedRecorder::new(cfg)?;
    let manifest = recorder.run()?;

    println!(
        "[shadow-feed-recorder] source={}({}) protocol={:?} diagnostic_only={} stop_reason={:?} written={} bytes={} sha256={} disconnects={} reconnects={} symbol_invalidations={} seq_gaps={} seq_regressions={} global_time_regressions={} malformed={} unterminated={} bp_drops={} complete_for_comparison={} reasons={:?}",
        manifest.source_kind,
        manifest.source_endpoint,
        manifest.protocol_detected,
        manifest.diagnostic_only,
        manifest.stop_reason,
        manifest.event_counts.total_written,
        manifest.event_counts.total_written_bytes,
        manifest.stream_sha256,
        manifest.disconnect_count,
        manifest.reconnect_count,
        manifest.symbol_invalidations_total,
        manifest.seq_gaps_total,
        manifest.seq_regressions_total,
        manifest.global_time_regressions_total,
        manifest.malformed_lines,
        manifest.unterminated_frames,
        manifest.backpressure_drops,
        manifest.complete_for_comparison,
        manifest.incompleteness_reasons,
    );

    if matches!(
        manifest.stop_reason,
        RecordingStopReason::PrematureEof { .. } | RecordingStopReason::AbnormalTermination { .. }
    ) {
        return Ok(2);
    }
    if !manifest.complete_for_comparison {
        return Ok(3);
    }
    Ok(0)
}

fn main() {
    match run_cli() {
        Ok(code) => {
            if code != 0 {
                process::exit(code);
            }
        }
        Err(err) => {
            eprintln!("error: {err}");
            process::exit(1);
        }
    }
}
