//! MonsoonQuant Real-Protocol Trading Core Live Runner (`--features live-gateway`).
//!
//! Wires together:
//! - Go `arb5-gateway` normalized market-data stream (Unix Domain Socket or loopback TCP NDJSON)
//! - Deterministic single-writer `TradingEngine` + `FundingArbStrategy` + SQLite WAL persistence
//! - All 4 enabled ARB5 real-protocol venue gateways (`Bulk`, `Lighter`, `EntropyHl`, `Ondo`):
//!   - Default `--mode readonly`: connects real HTTPS `ReadOnlyVenueGateway`s for live account,
//!     margin, and fill reconciliation while physically forbidding all order/cancel writes.
//!   - Explicit `--mode mainnet-live`: requires dual-switch mainnet write authorization
//!     (`--allow-mainnet-write` + `--confirm-mainnet-token CONFIRM_MAINNET_WRITE_EXPLICIT`),
//!     a persistent SQLite `CutoverCoordinator` lease (`--lease-db`) actively owned by
//!     `WriterOwner::TradingCore`, and venue market precision specs (`--markets-json`), wrapping
//!     every `RealProtocolWriteGateway` in `FencedGateway`.
//!
//! Safety red lines (Playbook §5):
//! - Zero hardcoded credentials: all keys/secrets are read strictly from process environment variables.
//! - Feed disconnect / socket stall immediately broadcasts `CoreEvent::VenueFeedDisconnected` for
//!   all registered venues so `TradingEngine` clears books and cancels resting risk orders.
//! - Persistent stop-loss latches survive restarts and refuse auto-reset.

use rustc_hash::{FxHashMap, FxHashSet};
use serde::Deserialize;
use std::io::{BufRead, BufReader, Cursor, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use trading_core::cutover::{CutoverCoordinator, FencedGateway, WriterOwner};
use trading_core::engine::{EngineConfig, TradingEngine};
use trading_core::fixed::{Price, Qty};
use trading_core::live_signers::{
    RealBulkKeychainSigner, RealEntropyEip712Signer, RealLighterFfiSigner, RealOndoHmacSigner,
};
use trading_core::model::{
    CoreEvent, OperatorControlPolicy, OperatorControlReceipt, OperatorControlRequest,
    OperatorControlScope, Venue,
};
use trading_core::readonly_reconcile::{
    ReadOnlyCredentials, ReadOnlyEndpointPolicy, ReadOnlyVenueGateway,
};
use trading_core::replay::load_arb5_ndjson_events;
use trading_core::shadow_feed::{
    validate_local_tcp_addr, BoundedLineRead, BoundedLineReader, FeedSource,
    DEFAULT_MAX_LINE_BYTES, DEFAULT_READ_TIMEOUT_MS,
};
use trading_core::storage::Storage;
use trading_core::strategies::funding_arb::{FundingArbConfig, FundingArbStrategy};
use trading_core::strategies::ExecutionEnvironment;
use trading_core::venue_write::{
    MainnetWriteAuthorization, RealProtocolWriteGateway, VenueMarketSpec, WriteEndpointPolicy,
    WriteGatewayConfig, WriteVenueSigner, MAINNET_WRITE_CONFIRMATION_TOKEN,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RunMode {
    ReadOnly,
    MainnetLive,
}

#[derive(Debug, Deserialize)]
struct MarketSpecJson {
    raw_symbol: String,
    market_id: String,
    tick_size: f64,
    step_size: f64,
    #[serde(default)]
    sz_decimals: u32,
}

struct CliArgs {
    config_path: PathBuf,
    state_db: PathBuf,
    lease_db: Option<PathBuf>,
    markets_json: Option<PathBuf>,
    feed_source: FeedSource,
    mode: RunMode,
    allow_mainnet_write: bool,
    confirm_mainnet_token: String,
    native_reduce_only_venues: FxHashSet<Venue>,
    tick_ms: u64,
    max_ticks: Option<u64>,
    http_timeout_ms: u64,
    control_bind: Option<String>,
}

fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(1)
}

fn usage() -> &'static str {
    "Usage: live_runner [OPTIONS]\n\
     Options:\n\
       --config <path>                    ARB5 TOML config (default: config/arb5_funding.toml)\n\
       --state-db <path>                  SQLite WAL engine state DB (required)\n\
       --feed-tcp <127.0.0.1:PORT>        Go arb5-gateway loopback TCP NDJSON endpoint\n\
       --feed-uds <path>                  Go arb5-gateway Unix Domain Socket (Unix only)\n\
       --mode <readonly|mainnet-live>     Execution mode (default: readonly)\n\
       --tick-ms <ms>                     Timer tick interval in ms (default: 1000)\n\
       --http-timeout-ms <ms>             REST HTTP timeout in ms (default: 5000)\n\
       --max-ticks <n>                    Optional bounded tick count before clean exit\n\
       --lease-db <path>                  Persistent CutoverCoordinator SQLite lease DB (required in mainnet-live)\n\
       --markets-json <path>              Per-venue VenueMarketSpec JSON (required in mainnet-live)\n\
       --allow-mainnet-write              First mainnet write switch (required in mainnet-live)\n\
       --confirm-mainnet-token <token>    Second switch: must equal CONFIRM_MAINNET_WRITE_EXPLICIT\n\
       --native-reduce-only-venues <csv>  Venues empirically verified for native reduce_only (default: none)\n\
       --control-bind <127.0.0.1:PORT>    Optional loopback HTTP control endpoint (requires CONTROL_API_TOKEN)\n"
}

fn parse_args() -> Result<CliArgs, String> {
    let mut args = std::env::args().skip(1);
    let mut config_path = PathBuf::from("config/arb5_funding.toml");
    let mut state_db: Option<PathBuf> = None;
    let mut lease_db: Option<PathBuf> = None;
    let mut markets_json: Option<PathBuf> = None;
    let mut feed_tcp: Option<String> = None;
    let mut feed_uds: Option<PathBuf> = None;
    let mut mode = RunMode::ReadOnly;
    let mut allow_mainnet_write = false;
    let mut confirm_mainnet_token = String::new();
    let mut native_reduce_only_venues = FxHashSet::default();
    let mut tick_ms = 1_000u64;
    let mut max_ticks: Option<u64> = None;
    let mut http_timeout_ms = 5_000u64;
    let mut control_bind: Option<String> = None;

    while let Some(flag) = args.next() {
        match flag.as_str() {
            "-h" | "--help" => {
                eprintln!("{}", usage());
                std::process::exit(0);
            }
            "--config" => {
                config_path = PathBuf::from(args.next().ok_or("--config requires a path")?);
            }
            "--state-db" => {
                state_db = Some(PathBuf::from(
                    args.next().ok_or("--state-db requires a path")?,
                ));
            }
            "--lease-db" => {
                lease_db = Some(PathBuf::from(
                    args.next().ok_or("--lease-db requires a path")?,
                ));
            }
            "--markets-json" => {
                markets_json = Some(PathBuf::from(
                    args.next().ok_or("--markets-json requires a path")?,
                ));
            }
            "--feed-tcp" => {
                feed_tcp = Some(args.next().ok_or("--feed-tcp requires host:port")?);
            }
            "--feed-uds" => {
                feed_uds = Some(PathBuf::from(
                    args.next().ok_or("--feed-uds requires a path")?,
                ));
            }
            "--mode" => {
                let m = args.next().ok_or("--mode requires readonly|mainnet-live")?;
                mode = match m.as_str() {
                    "readonly" => RunMode::ReadOnly,
                    "mainnet-live" => RunMode::MainnetLive,
                    other => return Err(format!("invalid --mode '{other}'")),
                };
            }
            "--allow-mainnet-write" => {
                allow_mainnet_write = true;
            }
            "--confirm-mainnet-token" => {
                confirm_mainnet_token = args
                    .next()
                    .ok_or("--confirm-mainnet-token requires value")?;
            }
            "--native-reduce-only-venues" => {
                let raw = args
                    .next()
                    .ok_or("--native-reduce-only-venues requires csv")?;
                for tok in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    let v = Venue::from_str_opt(tok).ok_or_else(|| {
                        format!("unknown venue '{tok}' in --native-reduce-only-venues")
                    })?;
                    native_reduce_only_venues.insert(v);
                }
            }
            "--tick-ms" => {
                tick_ms = args
                    .next()
                    .ok_or("--tick-ms requires ms")?
                    .parse::<u64>()
                    .map_err(|_| "invalid --tick-ms")?;
            }
            "--http-timeout-ms" => {
                http_timeout_ms = args
                    .next()
                    .ok_or("--http-timeout-ms requires ms")?
                    .parse::<u64>()
                    .map_err(|_| "invalid --http-timeout-ms")?;
            }
            "--max-ticks" => {
                max_ticks = Some(
                    args.next()
                        .ok_or("--max-ticks requires integer")?
                        .parse::<u64>()
                        .map_err(|_| "invalid --max-ticks")?,
                );
            }
            "--control-bind" => {
                let addr = args.next().ok_or("--control-bind requires 127.0.0.1:PORT")?;
                validate_local_tcp_addr(&addr)
                    .map_err(|e| format!("invalid --control-bind: {e}"))?;
                control_bind = Some(addr);
            }
            other => return Err(format!("unknown argument '{other}'\n{}", usage())),
        }
    }

    let state_db = state_db.ok_or("--state-db is required")?;
    let feed_source = match (feed_tcp, feed_uds) {
        (Some(addr), None) => {
            validate_local_tcp_addr(&addr).map_err(|e| format!("invalid --feed-tcp: {e}"))?;
            FeedSource::LocalTcp { addr }
        }
        (None, Some(path)) => FeedSource::UnixSocket { path },
        (Some(_), Some(_)) => return Err("specify only one of --feed-tcp or --feed-uds".into()),
        (None, None) => return Err("one of --feed-tcp or --feed-uds is required".into()),
    };

    Ok(CliArgs {
        config_path,
        state_db,
        lease_db,
        markets_json,
        feed_source,
        mode,
        allow_mainnet_write,
        confirm_mainnet_token,
        native_reduce_only_venues,
        tick_ms: tick_ms.max(50),
        max_ticks,
        http_timeout_ms: http_timeout_ms.max(500),
        control_bind,
    })
}

fn require_env(name: &str) -> Result<String, String> {
    std::env::var(name)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| format!("missing required environment variable {name}"))
}

fn opt_env(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn load_markets_specs(
    path: &Path,
) -> Result<FxHashMap<Venue, FxHashMap<String, VenueMarketSpec>>, String> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| format!("read markets json {}: {e}", path.display()))?;
    let raw: std::collections::BTreeMap<
        String,
        std::collections::BTreeMap<String, MarketSpecJson>,
    > = serde_json::from_str(&text)
        .map_err(|e| format!("parse markets json {}: {e}", path.display()))?;
    let mut out: FxHashMap<Venue, FxHashMap<String, VenueMarketSpec>> = FxHashMap::default();
    for (v_name, syms) in raw {
        let venue = Venue::from_str_opt(&v_name)
            .ok_or_else(|| format!("unknown venue '{v_name}' in markets json"))?;
        let mut map = FxHashMap::default();
        for (sym, s) in syms {
            let tick_size = Price::from_f64_lossy(s.tick_size)
                .ok_or_else(|| format!("invalid tick_size for {v_name}:{sym}"))?;
            let step_size = Qty::from_f64_lossy(s.step_size)
                .ok_or_else(|| format!("invalid step_size for {v_name}:{sym}"))?;
            map.insert(
                sym,
                VenueMarketSpec {
                    raw_symbol: s.raw_symbol,
                    market_id: s.market_id,
                    tick_size,
                    step_size,
                    sz_decimals: s.sz_decimals,
                },
            );
        }
        out.insert(venue, map);
    }
    Ok(out)
}

fn build_venue_gateways(
    venue: Venue,
    mode: RunMode,
    write_policy: &WriteEndpointPolicy,
    readonly_policy: ReadOnlyEndpointPolicy,
    markets: Option<&FxHashMap<String, VenueMarketSpec>>,
    native_reduce_only: bool,
    timeout: Duration,
    now_ms: i64,
) -> Result<(Arc<ReadOnlyVenueGateway>, Option<RealProtocolWriteGateway>), String> {
    match venue {
        Venue::Bulk => {
            let rest_url = opt_env("BULK_REST_URL")
                .unwrap_or_else(|| "https://exchange-api.bulk.trade".into());
            let is_testnet = rest_url.contains("testnet");
            let ro_secret = opt_env("BULK_READONLY_SECRET")
                .unwrap_or_else(|| "mainnet-readonly-query".into())
                .into_bytes();
            let (acct_pubkey, write_signer_opt) = if mode == RunMode::MainnetLive {
                let pk = require_env("BULK_PRIVATE_KEY")?;
                let acct_override = opt_env("BULK_ACCOUNT_PUBKEY");
                let signer = RealBulkKeychainSigner::new(&pk, acct_override.as_deref(), is_testnet)
                    .map_err(|e| format!("init Bulk signer: {e}"))?;
                let pubkey =
                    trading_core::venue_write::BulkOrderSigner::account_pubkey(&signer).to_string();
                (pubkey, Some(WriteVenueSigner::Bulk(Arc::new(signer))))
            } else {
                let pubkey = require_env("BULK_ACCOUNT_PUBKEY")?;
                (pubkey, None)
            };
            let ro = Arc::new(
                ReadOnlyVenueGateway::new(
                    &rest_url,
                    ReadOnlyCredentials::Bulk {
                        account_pubkey: acct_pubkey,
                        readonly_hmac_secret: ro_secret,
                    },
                    readonly_policy,
                    timeout,
                    now_ms,
                )
                .map_err(|e| format!("init Bulk readonly gateway: {e}"))?,
            );
            let wr = match write_signer_opt {
                Some(signer) => {
                    let m = markets
                        .cloned()
                        .ok_or("missing Bulk entries in --markets-json")?;
                    Some(
                        RealProtocolWriteGateway::new(WriteGatewayConfig {
                            rest_url,
                            policy: write_policy.clone(),
                            signer,
                            readonly: ro.clone(),
                            markets: m,
                            native_reduce_only_verified: native_reduce_only,
                            timeout,
                            initial_now_ms: now_ms,
                        })
                        .map_err(|e| format!("init Bulk write gateway: {e}"))?,
                    )
                }
                None => None,
            };
            Ok((ro, wr))
        }
        Venue::Lighter => {
            let rest_url = opt_env("LIGHTER_REST_URL")
                .unwrap_or_else(|| "https://mainnet.zklighter.elliot.ai".into());
            let account_index: i64 = require_env("LIGHTER_ACCOUNT_INDEX")?
                .parse()
                .map_err(|_| "invalid LIGHTER_ACCOUNT_INDEX")?;
            let api_key_index: i32 = require_env("LIGHTER_API_KEY_INDEX")?
                .parse()
                .map_err(|_| "invalid LIGHTER_API_KEY_INDEX")?;
            let account_id_label =
                opt_env("LIGHTER_ACCOUNT_ID").unwrap_or_else(|| format!("lighter:{account_index}"));
            let signer_lib_path = opt_env("LIGHTER_SIGNER_LIB_PATH");
            let api_pk = opt_env("LIGHTER_API_PRIVATE_KEY");
            let chain_id: i32 = opt_env("LIGHTER_CHAIN_ID")
                .as_deref()
                .unwrap_or("304")
                .parse()
                .map_err(|_| "invalid LIGHTER_CHAIN_ID")?;

            let ffi_signer_opt = match (signer_lib_path, api_pk) {
                (Some(lib_path), Some(pk)) => Some(Arc::new(
                    RealLighterFfiSigner::new(
                        &rest_url,
                        &lib_path,
                        &pk,
                        chain_id,
                        api_key_index,
                        account_index,
                    )
                    .map_err(|e| format!("init Lighter FFI signer: {e}"))?,
                )),
                _ if mode == RunMode::MainnetLive => {
                    return Err(
                        "Lighter mainnet-live requires LIGHTER_SIGNER_LIB_PATH and LIGHTER_API_PRIVATE_KEY"
                            .into(),
                    );
                }
                _ => None,
            };
            let fallback_secret = opt_env("LIGHTER_READONLY_TOKEN_SECRET")
                .unwrap_or_else(|| "lighter-ffi-auth-token".into())
                .into_bytes();
            let mut ro_inner = ReadOnlyVenueGateway::new(
                &rest_url,
                ReadOnlyCredentials::Lighter {
                    account_index,
                    api_key_index,
                    account_id_label: account_id_label.clone(),
                    token_secret: fallback_secret,
                    token_ttl_sec: 600,
                },
                readonly_policy,
                timeout,
                now_ms,
            )
            .map_err(|e| format!("init Lighter readonly gateway: {e}"))?;
            ro_inner = ro_inner.with_max_concurrency(1).with_endpoint_backoff(30_000, 300_000);
            if let Some(ref ffi_signer) = ffi_signer_opt {
                ro_inner = ro_inner.with_lighter_auth_token_provider(ffi_signer.clone());
            }
            if let Some(m) = markets {
                let mut mid_map = FxHashMap::default();
                for (sym, spec) in m {
                    if !spec.market_id.trim().is_empty() {
                        mid_map.insert(spec.market_id.clone(), sym.clone());
                    }
                }
                if !mid_map.is_empty() {
                    ro_inner = ro_inner.with_lighter_market_symbols(mid_map);
                }
            }
            let ro = Arc::new(ro_inner);
            let wr = if mode == RunMode::MainnetLive {
                let ffi_signer = ffi_signer_opt.unwrap();
                let m = markets
                    .cloned()
                    .ok_or("missing Lighter entries in --markets-json")?;
                Some(
                    RealProtocolWriteGateway::new(WriteGatewayConfig {
                        rest_url,
                        policy: write_policy.clone(),
                        signer: WriteVenueSigner::Lighter {
                            signer: ffi_signer,
                            account_id_label,
                        },
                        readonly: ro.clone(),
                        markets: m,
                        native_reduce_only_verified: native_reduce_only,
                        timeout,
                        initial_now_ms: now_ms,
                    })
                    .map_err(|e| format!("init Lighter write gateway: {e}"))?,
                )
            } else {
                None
            };
            Ok((ro, wr))
        }
        Venue::EntropyHl => {
            let rest_url =
                opt_env("ENTROPY_REST_URL").unwrap_or_else(|| "https://api.hyperliquid.xyz".into());
            let hip3_dex = opt_env("ENTROPY_HIP3_DEX").or_else(|| Some("io".into()));
            let vault_address = opt_env("ENTROPY_VAULT_ADDRESS");
            let user_override = opt_env("ENTROPY_USER_ADDRESS");
            let (user_addr, write_signer_opt) = if mode == RunMode::MainnetLive {
                let pk = require_env("ENTROPY_ETH_PRIVATE_KEY_HEX")?;
                let signer = RealEntropyEip712Signer::new(
                    &pk,
                    user_override.as_deref(),
                    vault_address.as_deref(),
                )
                .map_err(|e| format!("init EntropyHl EIP-712 signer: {e}"))?;
                let addr = trading_core::venue_write::EntropyEip712Signer::user_address(&signer)
                    .to_string();
                (
                    addr,
                    Some(WriteVenueSigner::EntropyHl {
                        signer: Arc::new(signer),
                        hip3_dex: hip3_dex.clone(),
                    }),
                )
            } else {
                let addr = user_override.or(vault_address).ok_or(
                    "EntropyHl readonly requires ENTROPY_USER_ADDRESS or ENTROPY_VAULT_ADDRESS",
                )?;
                (addr, None)
            };
            let ro = Arc::new(
                ReadOnlyVenueGateway::new(
                    &rest_url,
                    ReadOnlyCredentials::EntropyHl {
                        user_address: user_addr,
                        hip3_dex,
                        attest_secret: None,
                    },
                    readonly_policy,
                    timeout,
                    now_ms,
                )
                .map_err(|e| format!("init EntropyHl readonly gateway: {e}"))?,
            );
            let wr = match write_signer_opt {
                Some(signer) => {
                    let m = markets
                        .cloned()
                        .ok_or("missing EntropyHl entries in --markets-json")?;
                    Some(
                        RealProtocolWriteGateway::new(WriteGatewayConfig {
                            rest_url,
                            policy: write_policy.clone(),
                            signer,
                            readonly: ro.clone(),
                            markets: m,
                            native_reduce_only_verified: native_reduce_only,
                            timeout,
                            initial_now_ms: now_ms,
                        })
                        .map_err(|e| format!("init EntropyHl write gateway: {e}"))?,
                    )
                }
                None => None,
            };
            Ok((ro, wr))
        }
        Venue::Ondo => {
            let rest_url =
                opt_env("ONDO_REST_URL").unwrap_or_else(|| "https://api.ondoperps.xyz".into());
            let api_key_id = require_env("ONDO_API_KEY_ID")?;
            let api_secret = require_env("ONDO_API_SECRET")?;
            let account_id_label = opt_env("ONDO_ACCOUNT_ID").unwrap_or_else(|| "ondo-live".into());
            let ro = Arc::new(
                ReadOnlyVenueGateway::new(
                    &rest_url,
                    ReadOnlyCredentials::Ondo {
                        api_key_id: api_key_id.clone(),
                        api_secret: api_secret.clone(),
                        account_id_label: account_id_label.clone(),
                    },
                    readonly_policy,
                    timeout,
                    now_ms,
                )
                .map_err(|e| format!("init Ondo readonly gateway: {e}"))?,
            );
            let wr = if mode == RunMode::MainnetLive {
                let signer = RealOndoHmacSigner::new(api_key_id, api_secret)
                    .map_err(|e| format!("init Ondo HMAC signer: {e}"))?;
                let m = markets
                    .cloned()
                    .ok_or("missing Ondo entries in --markets-json")?;
                Some(
                    RealProtocolWriteGateway::new(WriteGatewayConfig {
                        rest_url,
                        policy: write_policy.clone(),
                        signer: WriteVenueSigner::Ondo {
                            signer: Arc::new(signer),
                            account_id_label,
                        },
                        readonly: ro.clone(),
                        markets: m,
                        native_reduce_only_verified: native_reduce_only,
                        timeout,
                        initial_now_ms: now_ms,
                    })
                    .map_err(|e| format!("init Ondo write gateway: {e}"))?,
                )
            } else {
                None
            };
            Ok((ro, wr))
        }
        other => Err(format!(
            "venue {other} does not have a live gateway adapter"
        )),
    }
}

enum FeedMsg {
    Event(CoreEvent),
    Disconnected(String),
    Control {
        request: OperatorControlRequest,
        reply: mpsc::SyncSender<Result<OperatorControlReceipt, String>>,
    },
}

fn write_http_json(stream: &mut TcpStream, status_line: &str, body_json: &str) {
    let resp = format!(
        "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body_json}",
        body_json.len()
    );
    let _ = stream.write_all(resp.as_bytes());
    let _ = stream.flush();
}

fn handle_control_connection(
    mut stream: TcpStream,
    expected_token: &str,
    tx: &mpsc::SyncSender<FeedMsg>,
) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
    let mut reader = BufReader::new(match stream.try_clone() {
        Ok(s) => s,
        Err(_) => return,
    });

    let mut req_line = String::new();
    if reader.read_line(&mut req_line).unwrap_or(0) == 0 {
        return;
    }
    let parts: Vec<&str> = req_line.split_whitespace().collect();
    if parts.len() < 2 || parts[0] != "POST" {
        write_http_json(
            &mut stream,
            "405 Method Not Allowed",
            r#"{"status":"failed","detail":"method_not_allowed"}"#,
        );
        return;
    }

    let mut content_len: usize = 0;
    let mut auth_header = String::new();
    let mut line = String::new();
    loop {
        line.clear();
        let n = reader.read_line(&mut line).unwrap_or(0);
        if n == 0 || line == "\r\n" || line == "\n" {
            break;
        }
        if let Some((k, v)) = line.split_once(':') {
            let kl = k.trim().to_ascii_lowercase();
            let vv = v.trim();
            if kl == "content-length" {
                content_len = vv.parse::<usize>().unwrap_or(0);
            } else if kl == "authorization" {
                auth_header = vv.to_string();
            }
        }
    }

    let expected_hdr = format!("Bearer {expected_token}");
    let auth_ok = auth_header.len() == expected_hdr.len()
        && auth_header
            .bytes()
            .zip(expected_hdr.bytes())
            .fold(0u8, |acc, (a, b)| acc | (a ^ b))
            == 0;
    if !auth_ok {
        write_http_json(
            &mut stream,
            "401 Unauthorized",
            r#"{"status":"failed","detail":"unauthenticated_control_bridge_token"}"#,
        );
        return;
    }

    if content_len == 0 || content_len > 65_536 {
        write_http_json(
            &mut stream,
            "400 Bad Request",
            r#"{"status":"failed","detail":"invalid_content_length"}"#,
        );
        return;
    }

    let mut body = vec![0u8; content_len];
    if reader.read_exact(&mut body).is_err() {
        write_http_json(
            &mut stream,
            "400 Bad Request",
            r#"{"status":"failed","detail":"incomplete_request_body"}"#,
        );
        return;
    }

    let request: OperatorControlRequest = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(e) => {
            let msg = serde_json::json!({
                "status": "failed",
                "detail": format!("invalid_control_json: {e}")
            });
            write_http_json(&mut stream, "400 Bad Request", &msg.to_string());
            return;
        }
    };

    let (reply_tx, reply_rx) = mpsc::sync_channel(1);
    if tx
        .send(FeedMsg::Control {
            request,
            reply: reply_tx,
        })
        .is_err()
    {
        write_http_json(
            &mut stream,
            "503 Service Unavailable",
            r#"{"status":"unknown","detail":"engine_channel_closed"}"#,
        );
        return;
    }

    match reply_rx.recv_timeout(Duration::from_secs(5)) {
        Ok(Ok(receipt)) => {
            let body_json = serde_json::to_string(&receipt)
                .unwrap_or_else(|_| r#"{"status":"unknown","detail":"encode_error"}"#.to_string());
            write_http_json(&mut stream, "200 OK", &body_json);
        }
        Ok(Err(e)) => {
            let msg = serde_json::json!({
                "status": "failed",
                "detail": e
            });
            write_http_json(&mut stream, "500 Internal Server Error", &msg.to_string());
        }
        Err(_) => {
            write_http_json(
                &mut stream,
                "202 Accepted",
                r#"{"status":"unknown","detail":"engine_control_reply_timeout"}"#,
            );
        }
    }
}

fn spawn_local_control_server(
    bind_addr: String,
    token: String,
    tx: mpsc::SyncSender<FeedMsg>,
    stop: Arc<AtomicBool>,
) -> Result<std::thread::JoinHandle<()>, String> {
    let listener = TcpListener::bind(&bind_addr)
        .map_err(|e| format!("bind --control-bind {bind_addr}: {e}"))?;
    listener
        .set_nonblocking(true)
        .map_err(|e| format!("set_nonblocking on {bind_addr}: {e}"))?;
    Ok(std::thread::spawn(move || {
        while !stop.load(Ordering::SeqCst) {
            match listener.accept() {
                Ok((stream, _peer)) => handle_control_connection(stream, &token, &tx),
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(25));
                }
                Err(_) => {
                    std::thread::sleep(Duration::from_millis(50));
                }
            }
        }
    }))
}

fn spawn_feed_reader(
    source: FeedSource,
    tx: mpsc::SyncSender<FeedMsg>,
    stop: Arc<AtomicBool>,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let mut backoff_ms = 250u64;
        while !stop.load(Ordering::SeqCst) {
            let connect_res: Result<Box<dyn std::io::Read + Send>, String> = match &source {
                FeedSource::LocalTcp { addr } => match TcpStream::connect(addr) {
                    Ok(s) => {
                        let _ = s
                            .set_read_timeout(Some(Duration::from_millis(DEFAULT_READ_TIMEOUT_MS)));
                        Ok(Box::new(s))
                    }
                    Err(e) => Err(format!("tcp connect {addr}: {e}")),
                },
                FeedSource::UnixSocket { path } => {
                    #[cfg(unix)]
                    {
                        use std::os::unix::net::UnixStream;
                        match UnixStream::connect(path) {
                            Ok(s) => {
                                let _ = s.set_read_timeout(Some(Duration::from_millis(
                                    DEFAULT_READ_TIMEOUT_MS,
                                )));
                                Ok(Box::new(s))
                            }
                            Err(e) => Err(format!("uds connect {}: {e}", path.display())),
                        }
                    }
                    #[cfg(not(unix))]
                    {
                        Err(format!(
                            "Unix domain socket {} is unsupported on this platform; use --feed-tcp",
                            path.display()
                        ))
                    }
                }
            };

            let reader_stream = match connect_res {
                Ok(r) => {
                    backoff_ms = 250;
                    r
                }
                Err(err) => {
                    if tx.send(FeedMsg::Disconnected(err)).is_err() {
                        return;
                    }
                    std::thread::sleep(Duration::from_millis(backoff_ms));
                    backoff_ms = (backoff_ms * 2).min(5_000);
                    continue;
                }
            };

            let mut buf_reader = BufReader::new(reader_stream);
            let mut line_reader = BoundedLineReader::new(DEFAULT_MAX_LINE_BYTES);
            while !stop.load(Ordering::SeqCst) {
                match line_reader.read_next(&mut buf_reader) {
                    Ok(BoundedLineRead::Line(line_bytes)) if !line_bytes.is_empty() => {
                        if let Ok((events, _)) = load_arb5_ndjson_events(Cursor::new(line_bytes)) {
                            for ev in events {
                                if tx.send(FeedMsg::Event(ev)).is_err() {
                                    return;
                                }
                            }
                        }
                    }
                    Ok(BoundedLineRead::Line(_)) => {}
                    Ok(BoundedLineRead::Oversized { bytes_seen }) => {
                        eprintln!(
                            "[live_runner] warning: dropped oversized NDJSON frame ({bytes_seen} bytes)"
                        );
                    }
                    Ok(BoundedLineRead::Eof) => {
                        let _ = tx.send(FeedMsg::Disconnected("market feed EOF".into()));
                        break;
                    }
                    Ok(BoundedLineRead::UnterminatedFrameAtEof { bytes_seen, .. }) => {
                        let _ = tx.send(FeedMsg::Disconnected(format!(
                            "market feed EOF mid-frame ({bytes_seen} bytes)"
                        )));
                        break;
                    }
                    Err(e) => {
                        let _ = tx.send(FeedMsg::Disconnected(format!(
                            "market feed read error: {e}"
                        )));
                        break;
                    }
                }
            }
            if !stop.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(backoff_ms));
                backoff_ms = (backoff_ms * 2).min(5_000);
            }
        }
    })
}

// For a new observation DB, collect history, per-account watermarks, and initial R03 balance
// baselines using the exact same verified `AccountKey` scheme as subsequent backfill.
// Never rebases a recovered session or modifies existing persisted state.
fn bootstrap_readonly_history<G: trading_core::model::VenueGateway>(
    storage: &mut Storage,
    env: ExecutionEnvironment,
    readers: &std::collections::BTreeMap<trading_core::model::AccountKey, Arc<G>>,
    now_ms: i64,
) -> Result<(), String> {
    let summary = trading_core::bootstrap::bootstrap_readonly_history_for_accounts(
        storage, env, readers, now_ms,
    )
    .map_err(|e| e.to_string())?;
    if !summary.skipped_non_empty_db {
        eprintln!(
            "[live_runner] initialized readonly history accounts={} fills={} watermarks={} balance_baselines={}",
            summary.accounts_bootstrapped.len(),
            summary.fills_persisted,
            summary.watermarks_persisted,
            summary.balance_baselines_persisted
        );
    }
    Ok(())
}

fn run() -> Result<(), String> {
    let cli = parse_args()?;
    let toml_text = std::fs::read_to_string(&cli.config_path)
        .map_err(|e| format!("read config {}: {e}", cli.config_path.display()))?;
    let mut engine_cfg = EngineConfig::try_from_arb5_toml_str(&toml_text)
        .map_err(|e| format!("parse EngineConfig: {e}"))?;
    engine_cfg.enforce_balance_reconciliation = true;
    let strat_cfg = FundingArbConfig::try_from_arb5_toml_str(&toml_text)
        .map_err(|e| format!("parse FundingArbConfig: {e}"))?;

    let write_auth = MainnetWriteAuthorization {
        allow_mainnet_write: cli.allow_mainnet_write,
        confirmation_token: cli.confirm_mainnet_token.clone(),
    };
    let (write_policy, readonly_policy) = match cli.mode {
        RunMode::ReadOnly => {
            engine_cfg.execution_env = ExecutionEnvironment::Paper;
            (
                WriteEndpointPolicy::loopback_only(),
                ReadOnlyEndpointPolicy {
                    allow_mainnet: true,
                },
            )
        }
        RunMode::MainnetLive => {
            if !write_auth.is_authorized() {
                return Err(format!(
                    "mainnet-live refused: BOTH --allow-mainnet-write AND --confirm-mainnet-token {MAINNET_WRITE_CONFIRMATION_TOKEN} are required"
                ));
            }
            let lease_path = cli
                .lease_db
                .as_deref()
                .ok_or("mainnet-live requires --lease-db <sqlite_lease.db>")?;
            if !lease_path.exists() || !lease_path.is_file() {
                return Err(format!(
                    "mainnet-live refused: --lease-db '{}' does not exist",
                    lease_path.display()
                ));
            }
            engine_cfg.execution_env = ExecutionEnvironment::MainnetLive {
                confirm_mainnet: true,
            };
            (
                WriteEndpointPolicy {
                    mainnet_auth: Some(write_auth.clone()),
                },
                ReadOnlyEndpointPolicy {
                    allow_mainnet: true,
                },
            )
        }
    };

    let markets_by_venue = match cli.markets_json.as_deref() {
        Some(p) => Some(load_markets_specs(p)?),
        None if cli.mode == RunMode::MainnetLive => {
            return Err("mainnet-live requires --markets-json".into());
        }
        None => None,
    };

    let mut storage = match cli.mode {
        RunMode::MainnetLive => Storage::open_existing_file(&cli.state_db)
            .map_err(|e| format!("mainnet-live open existing state DB {}: {e}", cli.state_db.display()))?,
        RunMode::ReadOnly => Storage::open_file(&cli.state_db)
            .map_err(|e| format!("open state DB {}: {e}", cli.state_db.display()))?,
    };
    let state_db_internal_id = storage
        .state_db_identity()
        .map_err(|e| format!("read state DB internal identity: {e}"))?;
    let strategy = Box::new(FundingArbStrategy::new(strat_cfg));
    let mut readers: std::collections::BTreeMap<
        trading_core::model::AccountKey,
        Arc<ReadOnlyVenueGateway>,
    > = std::collections::BTreeMap::new();
    let http_timeout = Duration::from_millis(cli.http_timeout_ms);
    if cli.mode == RunMode::ReadOnly {
        use trading_core::strategies::Strategy;
        let mut venues = engine_cfg.configured_venues.clone();
        venues.extend(strategy.configured_venues());
        venues.sort();
        venues.dedup();
        let mut raw_readers = Vec::with_capacity(venues.len());
        for venue in venues {
            let (ro, _) = build_venue_gateways(
                venue,
                cli.mode,
                &write_policy,
                readonly_policy,
                None,
                false,
                http_timeout,
                now_epoch_ms(),
            )?;
            raw_readers.push(ro);
        }
        readers = trading_core::bootstrap::build_readonly_readers_map(
            engine_cfg.execution_env,
            raw_readers,
        )
        .map_err(|e| format!("build readonly readers map: {e}"))?;
        bootstrap_readonly_history(
            &mut storage,
            engine_cfg.execution_env,
            &readers,
            now_epoch_ms(),
        )?;
    }
    if let Ok(policy_json) = std::env::var("OPERATOR_POLICY_JSON") {
        let trimmed = policy_json.trim();
        if !trimmed.is_empty() {
            let parsed: FxHashMap<String, OperatorControlScope> =
                serde_json::from_str(trimmed)
                    .map_err(|e| format!("parse OPERATOR_POLICY_JSON: {e}"))?;
            let count = parsed.len();
            let mut policy = OperatorControlPolicy::default();
            for (op, scope) in parsed {
                policy.grant(op, scope);
            }
            engine_cfg.operator_control_policy = policy;
            eprintln!("[live_runner] loaded operator control policy for {count} operator(s)");
        }
    }
    let start_ms = now_epoch_ms();
    let mut engine = TradingEngine::recover(engine_cfg, storage, strategy, start_ms)
        .map_err(|e| format!("recover TradingEngine: {e}"))?
        .with_wall_clock(Arc::new(now_epoch_ms));
    engine.ems.live_execution = cli.mode == RunMode::MainnetLive;
    engine.ems.inventory_recovered_ms = Some(start_ms);
    if let Ok(symbols) = std::env::var("ARB5_HOLD_SYMBOLS") {
        engine.ems.held_symbols = symbols.split(',').map(str::trim)
            .filter(|s| !s.is_empty()).map(str::to_ascii_uppercase).collect();
        eprintln!("[live_runner] held symbols {:?}", engine.ems.held_symbols);
    }

    let enabled_venues: Vec<Venue> = engine.configured_venues().to_vec();
    if enabled_venues.is_empty() {
        return Err("no enabled venues configured in TOML".into());
    }
    match cli.mode {
        RunMode::ReadOnly => {
            if readers.is_empty() {
                return Err("no readonly account gateways constructed".into());
            }
            for (acct, ro) in readers {
                engine
                    .register_readonly_gateway_for_account(acct.clone(), ro)
                    .map_err(|e| format!("register readonly {acct}: {e}"))?;
                eprintln!("[live_runner] registered account={acct} mode={:?}", cli.mode);
            }
        }
        RunMode::MainnetLive => {
            let lease_path = cli
                .lease_db
                .as_deref()
                .ok_or("mainnet-live requires --lease-db <sqlite_lease.db>")?;
            let mut staged_gateways = Vec::with_capacity(enabled_venues.len());
            let mut expected_accounts = Vec::with_capacity(enabled_venues.len());
            for &venue in &enabled_venues {
                let m_opt = markets_by_venue.as_ref().and_then(|m| m.get(&venue));
                let native_ro = cli.native_reduce_only_venues.contains(&venue);
                let (_ro, wr_opt) = build_venue_gateways(
                    venue,
                    cli.mode,
                    &write_policy,
                    readonly_policy,
                    m_opt,
                    native_ro,
                    http_timeout,
                    start_ms,
                )?;
                let wr = wr_opt.expect("write gateway constructed in MainnetLive");
                let acct = trading_core::bootstrap::resolve_gateway_account_key(
                    ExecutionEnvironment::MainnetLive {
                        confirm_mainnet: true,
                    },
                    &wr,
                )
                .map_err(|e| format!("resolve live gateway account for {venue}: {e}"))?;
                expected_accounts.push(acct.clone());
                staged_gateways.push((venue, acct, wr));
            }
            let coord = CutoverCoordinator::open_existing_promoted_core(
                lease_path,
                "mainnet_live",
                &expected_accounts,
                Some(&state_db_internal_id),
            )
            .map_err(|e| format!("mainnet-live refused lease DB: {e}"))?;
            let epoch = coord.current_lease().epoch;
            for (venue, acct, wr) in staged_gateways {
                let fenced = Arc::new(FencedGateway::new(
                    wr,
                    WriterOwner::TradingCore,
                    epoch,
                    coord.fence(),
                ));
                engine
                    .register_live_fenced_gateway(fenced, &write_auth)
                    .map_err(|e| format!("register live fenced {venue}: {e}"))?;
                engine
                    .bootstrap_account_balance_baselines_from_gateway(&acct, start_ms)
                    .map_err(|e| format!("bootstrap live balance baseline {acct}: {e}"))?;
                eprintln!("[live_runner] registered account={acct} mode={:?}", cli.mode);
            }
        }
    }

    let (tx, rx) = mpsc::sync_channel::<FeedMsg>(2048);
    let stop = Arc::new(AtomicBool::new(false));
    let reader_handle = spawn_feed_reader(cli.feed_source.clone(), tx.clone(), stop.clone());
    let control_handle = if let Some(bind_addr) = cli.control_bind.clone() {
        let token = require_env("CONTROL_API_TOKEN")?;
        let h = spawn_local_control_server(bind_addr.clone(), token, tx.clone(), stop.clone())?;
        eprintln!("[live_runner] local control bridge listening on http://{bind_addr}");
        Some(h)
    } else {
        None
    };

    let tick_dur = Duration::from_millis(cli.tick_ms);
    let mut next_tick = Instant::now() + tick_dur;
    let mut ticks_done = 0u64;

    eprintln!(
        "[live_runner] started mode={:?} venues={:?} feed={} tick_ms={}",
        cli.mode,
        enabled_venues,
        cli.feed_source.endpoint_string(),
        cli.tick_ms
    );

    loop {
        let wait = next_tick.saturating_duration_since(Instant::now());
        match rx.recv_timeout(wait) {
            Ok(FeedMsg::Event(ev)) => {
                if let Err(e) = engine.on_event(ev) {
                    eprintln!("[live_runner] on_event error: {e}");
                }
            }
            Ok(FeedMsg::Disconnected(reason)) => {
                let ts = now_epoch_ms();
                eprintln!("[live_runner] market feed disconnected ({reason}); triggering cancel-all circuit breaker");
                for &v in &enabled_venues {
                    let _ = engine.on_event(CoreEvent::VenueFeedDisconnected {
                        venue: v,
                        reason: reason.clone(),
                        ts_ms: ts,
                    });
                }
            }
            Ok(FeedMsg::Control { request, reply }) => {
                let ts = now_epoch_ms();
                let res = engine
                    .submit_operator_control(request, ts)
                    .map_err(|e| format!("{e}"));
                let _ = reply.send(res);
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }

        if Instant::now() >= next_tick {
            let ts = now_epoch_ms();
            if let Err(e) = engine.on_tick(ts) {
                eprintln!("[live_runner] on_tick error: {e}");
            }
            ticks_done += 1;
            if let Some(limit) = cli.max_ticks {
                if ticks_done >= limit {
                    break;
                }
            }
            next_tick = Instant::now() + tick_dur;
        }
    }

    stop.store(true, Ordering::SeqCst);
    // Drop the receiver BEFORE joining background threads so any producer blocked on a full
    // bounded `sync_channel` immediately unblocks with `SendError` instead of deadlocking (P2).
    drop(rx);
    let _ = reader_handle.join();
    if let Some(h) = control_handle {
        let _ = h.join();
    }
    eprintln!("[live_runner] stopped cleanly after {ticks_done} ticks");
    Ok(())
}

fn main() {
    if let Err(e) = run() {
        eprintln!("[live_runner] fatal: {e}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn p2_bounded_channel_full_shutdown_does_not_deadlock() {
        // Bind a local TCP feed server that floods > 2048 valid NDJSON lines so sync_channel fills up.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let server_stop = Arc::new(AtomicBool::new(false));
        let server_stop_c = server_stop.clone();
        let server = std::thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let line = r#"{"type":"arb5_funding","venue":"bulk","symbol":"SOL","raw_symbol":"SOL-USD","contract_multiplier":1.0,"rate_1h_dec":0.0001,"mark_px":100.0,"index_px":100.0,"funding_interval_sec":3600,"recv_ms":1730000000000,"seq":1}"#;
                let payload = format!("{line}\n");
                for _ in 0..4096 {
                    if server_stop_c.load(Ordering::SeqCst) {
                        break;
                    }
                    if stream.write_all(payload.as_bytes()).is_err() {
                        break;
                    }
                }
            }
        });

        let (tx, rx) = mpsc::sync_channel::<FeedMsg>(4);
        let stop = Arc::new(AtomicBool::new(false));
        let reader_handle = spawn_feed_reader(
            FeedSource::LocalTcp { addr },
            tx,
            stop.clone(),
        );

        // Wait briefly for the 4-slot channel to become completely full while reader blocks on send().
        std::thread::sleep(Duration::from_millis(100));
        stop.store(true, Ordering::SeqCst);
        drop(rx);

        // Join MUST complete promptly without deadlocking!
        let (done_tx, done_rx) = mpsc::channel();
        std::thread::spawn(move || {
            let _ = reader_handle.join();
            let _ = done_tx.send(());
        });
        assert!(
            done_rx.recv_timeout(Duration::from_secs(3)).is_ok(),
            "feed reader deadlocked on full sync_channel during shutdown"
        );
        server_stop.store(true, Ordering::SeqCst);
        let _ = server.join();
    }
}
