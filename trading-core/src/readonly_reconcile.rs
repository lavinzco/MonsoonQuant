//! Read-Only Real-Protocol Venue Reconciliation & Independent Evidence Bridge (Phase 1).
//!
//! Covers all 4 enabled ARB5 venues (`Bulk`, `Lighter`, `EntropyHl`, `Ondo`):
//! - Isolated read-only credentials and loopback-only endpoint guard (`allow_mainnet = false` default).
//! - Standard pure-Rust cryptographic authentication helpers (RFC 4231 HMAC-SHA256 for Ondo,
//!   deterministic Lighter read-only token signing/verification, Bulk read-only signed header
//!   attestation, and EntropyHl `0x` user-address validation).
//! - Strict fixed-point read-only decoders for account snapshots (preserving optional entry cost as
//!   `Option<Price>`, never fabricating `$0`), active open orders (rejecting non-canonical, duplicate,
//!   or contradictory CID/OIDs and cross-account spoofing), single-order queries (preserving Lighter
//!   `sendTx` non-fill & `filled_quote / filled_base` invariants), and multi-page fill histories.
//! - Private WS stream reconciliation state machine with heartbeat timeout detection and automatic
//!   REST snapshot + paginated fills backfill recovery.
//! - Read-only `VenueGateway` adapter (`ReadOnlyVenueGateway`) that permanently refuses all write
//!   operations (`place_order` / `cancel_order` -> `READ_ONLY_GATEWAY_WRITE_FORBIDDEN`) while
//!   producing independent reconciliation evidence directly accepted by `cutover.rs`
//!   (`resolve_uncertain_write`, `ProtectiveReduceProof`, `record_order_query_observation`),
//!   `shadow.rs` (`ingest_account_snapshot_with_watermark`), and `venue_bridge.rs` (`AccountFrame`).

use crate::cutover::{
    ExternalHardIsolationProof, ProtectiveReduceProof, ReconciledOrderOutcome,
    UncertainWriteReconcileProof, UncertainWriteRecord, MAX_INFLIGHT_RECONCILE_EVIDENCE_AGE_MS,
};
use crate::fixed::{Price, Qty, Rate, SignedQty, Usd, SCALE_I128};
use crate::model::{
    normalize_currency, AccountSnapshot, BalanceBasis, BalanceReconcileScope, CancelOrderReceipt,
    CancelOrderRequest, CoreError, FeeStatus, FillPage, FillRecord, FundingSettlement,
    FundingSettlementPage, FundingVoucher, GatewayError, OrderQueryReceipt, OrderQueryRequest,
    OrderReport, OrderStatus, PlaceOrderReceipt, PlaceOrderRequest, Side, SnapshotObservation,
    SnapshotOpenOrder, TimestampPrecision, Venue, VenueGateway, DEFAULT_CURRENCY,
};
use crate::protocol_adapters::{
    normalize_symbol, normalize_ts_to_ms, parse_rate_limit_retry_after_ms,
};
use crate::venue_bridge::{AccountFrame, History};
use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::{IpAddr, TcpStream};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Condvar, Mutex, RwLock};
use std::time::{Duration, Instant};

/// Maximum response body size accepted by the loopback read-only HTTP client (4 MiB).
pub const MAX_READONLY_HTTP_BYTES: usize = 4 * 1024 * 1024;
/// Default safety cap on pagination iterations.
pub const DEFAULT_MAX_FILL_PAGES: usize = 32;

// ============================================================================
// 1. Canonical ID, Fixed-Point Parsing & Pure-Rust Crypto Auth Primitives
// ============================================================================

/// Mirrors `cutover.rs::is_canonical_id`.
#[inline]
pub fn is_canonical_id(s: &str) -> bool {
    !s.is_empty() && s.len() <= 256 && s.trim() == s && !s.chars().any(char::is_control)
}

/// Exact base-10 decimal parser into signed `10^8` fixed-point units without float drift.
/// Rejects empty strings, NaN/Inf, overflow, and malformed input.
pub fn parse_signed_fixed_1e8(v: &Value) -> Result<i64, GatewayError> {
    let owned: String;
    let raw = match v {
        Value::String(s) => s.trim(),
        Value::Number(n) => {
            owned = n.to_string();
            owned.trim()
        }
        _ => {
            return Err(GatewayError::Malformed(format!(
                "expected decimal number/string, got {v}"
            )))
        }
    };
    parse_decimal_str_1e8(raw)
}

pub fn parse_unsigned_fixed_1e8(v: &Value) -> Result<i64, GatewayError> {
    let n = parse_signed_fixed_1e8(v)?;
    if n < 0 {
        return Err(GatewayError::Malformed(format!(
            "expected non-negative decimal, got raw={n}"
        )));
    }
    Ok(n)
}

pub fn parse_decimal_str_1e8(raw: &str) -> Result<i64, GatewayError> {
    let s = raw.trim();
    if s.is_empty() {
        return Err(GatewayError::Malformed("empty decimal string".into()));
    }
    let lower = s.to_ascii_lowercase();
    if matches!(
        lower.as_str(),
        "nan" | "inf" | "+inf" | "-inf" | "infinity" | "+infinity" | "-infinity"
    ) {
        return Err(GatewayError::Malformed(format!(
            "non-finite decimal '{s}'"
        )));
    }
    // Handle scientific notation carefully via finite bounds + 8-decimal formatting.
    let expanded;
    let s = if s.contains('e') || s.contains('E') {
        let f: f64 = s
            .parse()
            .map_err(|_| GatewayError::Malformed(format!("invalid scientific decimal '{s}'")))?;
        if !f.is_finite() {
            return Err(GatewayError::Malformed(format!(
                "non-finite scientific decimal '{s}'"
            )));
        }
        expanded = format!("{f:.8}");
        expanded.as_str()
    } else {
        s
    };

    let (neg, body) = if let Some(rest) = s.strip_prefix('-') {
        (true, rest)
    } else if let Some(rest) = s.strip_prefix('+') {
        (false, rest)
    } else {
        (false, s)
    };
    if body.is_empty() {
        return Err(GatewayError::Malformed("sign-only decimal".into()));
    }
    let (int_part, frac_part) = match body.split_once('.') {
        Some((i, f)) => {
            if f.contains('.') {
                return Err(GatewayError::Malformed(format!(
                    "multiple decimal points in '{s}'"
                )));
            }
            (i, f)
        }
        None => (body, ""),
    };
    if int_part.is_empty() && frac_part.is_empty() {
        return Err(GatewayError::Malformed(format!("invalid decimal '{s}'")));
    }

    let limit: u128 = if neg {
        (i64::MAX as u128) + 1
    } else {
        i64::MAX as u128
    };
    let mut int_val: u128 = 0;
    for b in int_part.bytes() {
        if !b.is_ascii_digit() {
            return Err(GatewayError::Malformed(format!(
                "invalid digit in decimal '{s}'"
            )));
        }
        int_val = int_val
            .checked_mul(10)
            .and_then(|x| x.checked_add((b - b'0') as u128))
            .ok_or_else(|| GatewayError::Malformed(format!("decimal integer overflow '{s}'")))?;
        if int_val > limit {
            return Err(GatewayError::Malformed(format!(
                "decimal overflow '{s}'"
            )));
        }
    }
    let scaled = int_val
        .checked_mul(SCALE_I128 as u128)
        .ok_or_else(|| GatewayError::Malformed(format!("decimal scale overflow '{s}'")))?;

    let mut frac_val: u128 = 0;
    let mut digits = 0usize;
    let mut round_up = false;
    for b in frac_part.bytes() {
        if !b.is_ascii_digit() {
            return Err(GatewayError::Malformed(format!(
                "invalid frac digit in decimal '{s}'"
            )));
        }
        if digits < 8 {
            frac_val = frac_val * 10 + (b - b'0') as u128;
            digits += 1;
        } else if digits == 8 {
            if b >= b'5' {
                round_up = true;
            }
            digits += 1;
        }
    }
    while digits < 8 {
        frac_val *= 10;
        digits += 1;
    }
    if round_up {
        frac_val += 1;
    }
    let total = scaled
        .checked_add(frac_val)
        .ok_or_else(|| GatewayError::Malformed(format!("decimal sum overflow '{s}'")))?;
    if total > limit {
        return Err(GatewayError::Malformed(format!(
            "fixed1e8 overflow '{s}'"
        )));
    }
    if neg {
        if total == (i64::MAX as u128) + 1 {
            Ok(i64::MIN)
        } else {
            Ok(-(total as i64))
        }
    } else {
        Ok(total as i64)
    }
}

fn scalar_id(v: Option<&Value>) -> Option<String> {
    match v? {
        Value::Number(n) => Some(n.to_string()),
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        _ => None,
    }
}

fn strict_canonical_id(v: Option<&Value>, label: &str) -> Result<String, GatewayError> {
    let s = scalar_id(v)
        .ok_or_else(|| GatewayError::Malformed(format!("missing required id: {label}")))?;
    if !is_canonical_id(&s) {
        return Err(GatewayError::Malformed(format!(
            "non-canonical {label}: '{s}'"
        )));
    }
    Ok(s)
}

fn optional_canonical_id(v: Option<&Value>, label: &str) -> Result<Option<String>, GatewayError> {
    match v {
        None | Some(Value::Null) => Ok(None),
        Some(other) => {
            let s = scalar_id(Some(other))
                .ok_or_else(|| GatewayError::Malformed(format!("malformed optional {label}")))?;
            if !is_canonical_id(&s) {
                return Err(GatewayError::Malformed(format!(
                    "non-canonical optional {label}: '{s}'"
                )));
            }
            Ok(Some(s))
        }
    }
}

fn normalize_ts_with_precision(raw: i64) -> Option<(i64, TimestampPrecision)> {
    let ms = normalize_ts_to_ms(raw);
    if ms <= 0 {
        return None;
    }
    let prec = if (1_000_000_000..=9_999_999_999).contains(&raw) {
        TimestampPrecision::Seconds
    } else {
        TimestampPrecision::Milliseconds
    };
    Some((ms, prec))
}

fn parse_i64_val(v: Option<&Value>) -> Option<i64> {
    let v = v?;
    v.as_i64()
        .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
}

fn parse_side_val(side: Option<&Value>, is_buy: Option<&Value>) -> Result<Side, GatewayError> {
    if let Some(b) = is_buy.and_then(Value::as_bool) {
        return Ok(if b { Side::Buy } else { Side::Sell });
    }
    let s = side
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    match s.as_str() {
        "buy" | "bid" | "long" | "b" => Ok(Side::Buy),
        "sell" | "ask" | "short" | "a" => Ok(Side::Sell),
        _ => Err(GatewayError::Malformed(format!("invalid side '{s}'"))),
    }
}

fn parse_fee_status(obj: &Value, keys: &[&str]) -> Result<FeeStatus, GatewayError> {
    for k in keys {
        if let Some(v) = obj.get(*k) {
            if v.is_null() {
                continue;
            }
            let raw = parse_signed_fixed_1e8(v)?;
            if raw == 0 {
                return Ok(FeeStatus::ConfirmedZero);
            }
            return Ok(FeeStatus::Reported(Usd::from_raw(raw as i128)));
        }
    }
    Ok(FeeStatus::Missing)
}

// --- Pure-Rust FIPS 180-4 SHA-256 & RFC 2104 HMAC-SHA256 (matching funding-arb-5ex/src/execution/ondo.rs) ---

const SHA256_K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

pub fn sha256(data: &[u8]) -> [u8; 32] {
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];
    let bit_len = (data.len() as u64) * 8;
    let mut buf = data.to_vec();
    buf.push(0x80);
    while (buf.len() % 64) != 56 {
        buf.push(0);
    }
    buf.extend_from_slice(&bit_len.to_be_bytes());
    for chunk in buf.chunks_exact(64) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let t1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(SHA256_K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);
            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }
    let mut out = [0u8; 32];
    for (i, word) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

pub fn hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
    let mut k_block = [0u8; 64];
    if key.len() > 64 {
        k_block[..32].copy_from_slice(&sha256(key));
    } else {
        k_block[..key.len()].copy_from_slice(key);
    }
    let mut i_pad = Vec::with_capacity(64 + msg.len());
    let mut o_pad = Vec::with_capacity(64 + 32);
    for b in k_block {
        i_pad.push(b ^ 0x36);
        o_pad.push(b ^ 0x5c);
    }
    i_pad.extend_from_slice(msg);
    let inner = sha256(&i_pad);
    o_pad.extend_from_slice(&inner);
    sha256(&o_pad)
}

pub fn hex_encode_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn ct_eq_str(a: &str, b: &str) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.bytes().zip(b.bytes()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Ondo Perps HMAC-SHA256 signer matching `funding-arb-5ex/src/execution/ondo.rs` and Go `SignOndoHMAC`.
pub fn sign_ondo_hmac(
    api_secret: &str,
    ts_ms: i64,
    method: &str,
    path_with_query: &str,
    body: &str,
) -> String {
    let preimage = format!(
        "{}{}{}{}",
        ts_ms,
        method.to_ascii_uppercase(),
        path_with_query,
        body
    );
    hex_encode_lower(&hmac_sha256(api_secret.as_bytes(), preimage.as_bytes()))
}

pub fn verify_ondo_hmac(
    api_secret: &str,
    ts_ms: i64,
    method: &str,
    path_with_query: &str,
    body: &str,
    sig_hex: &str,
) -> bool {
    let expected = sign_ondo_hmac(api_secret, ts_ms, method, path_with_query, body);
    ct_eq_str(&expected, &sig_hex.trim().to_ascii_lowercase())
}

/// Lighter deterministic read-only auth token (`<deadlineSec>:<accountIndex>:<apiKeyIndex>:<mac>`),
/// exact wire parity with Go `HMACLighterTokenSigner`.
pub fn sign_lighter_readonly_token(
    secret: &[u8],
    deadline_sec: i64,
    account_index: i64,
    api_key_index: i32,
) -> String {
    let prefix = format!("{deadline_sec}:{account_index}:{api_key_index}");
    let msg = format!("LIGHTER-AUTH-V1:{prefix}");
    format!(
        "{prefix}:{}",
        hex_encode_lower(&hmac_sha256(secret, msg.as_bytes()))
    )
}

pub fn verify_lighter_readonly_token(
    secret: &[u8],
    token: &str,
    expected_account_index: i64,
    expected_api_key_index: i32,
    now_sec: i64,
) -> bool {
    let parts: Vec<&str> = token.trim().split(':').collect();
    if parts.len() != 4 {
        return false;
    }
    let (Ok(deadline), Ok(acct), Ok(key_idx)) = (
        parts[0].parse::<i64>(),
        parts[1].parse::<i64>(),
        parts[2].parse::<i32>(),
    ) else {
        return false;
    };
    if deadline < now_sec || acct != expected_account_index || key_idx != expected_api_key_index {
        return false;
    }
    let expected = sign_lighter_readonly_token(secret, deadline, acct, key_idx);
    ct_eq_str(&expected, token.trim())
}

/// Bulk read-only signed header digest (`X-BULK-SIGNATURE` for pure-Rust loopback contract mode).
pub fn sign_bulk_readonly_hmac(
    readonly_secret: &[u8],
    account_pubkey: &str,
    ts_ms: i64,
    nonce: &str,
    body: &[u8],
) -> String {
    let body_hash = hex_encode_lower(&sha256(body));
    let preimage = format!("BULK-RO-HMAC-V1\n{account_pubkey}\n{ts_ms}\n{nonce}\n{body_hash}");
    hex_encode_lower(&hmac_sha256(readonly_secret, preimage.as_bytes()))
}

pub fn verify_bulk_readonly_hmac(
    readonly_secret: &[u8],
    account_pubkey: &str,
    ts_ms: i64,
    nonce: &str,
    body: &[u8],
    sig_hex: &str,
) -> bool {
    let expected = sign_bulk_readonly_hmac(readonly_secret, account_pubkey, ts_ms, nonce, body);
    ct_eq_str(&expected, &sig_hex.trim().to_ascii_lowercase())
}

/// EntropyHl Ethereum address check (`0x` + 40 hex chars) & optional read-only attestation digest.
pub fn validate_eth_address(addr: &str) -> Result<String, GatewayError> {
    let a = addr.trim();
    if a.len() != 42
        || !a.starts_with("0x")
        || !a[2..].bytes().all(|b| b.is_ascii_hexdigit())
    {
        return Err(GatewayError::Malformed(format!(
            "invalid ethereum address '{addr}'"
        )));
    }
    Ok(a.to_ascii_lowercase())
}

pub fn sign_entropy_readonly_header(
    user_addr: &str,
    ts_ms: i64,
    body: &[u8],
    attest_secret: &str,
) -> String {
    let mut msg = format!("{}\n{}\n", user_addr.trim().to_ascii_lowercase(), ts_ms).into_bytes();
    msg.extend_from_slice(body);
    hex_encode_lower(&hmac_sha256(attest_secret.as_bytes(), &msg))
}

// ============================================================================
// 2. Endpoint Safety Guard & Explicit Isolated Read-Only Credentials
// ============================================================================

/// Enforces loopback-only endpoints by default (`allow_mainnet == false`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReadOnlyEndpointPolicy {
    pub allow_mainnet: bool,
}

impl ReadOnlyEndpointPolicy {
    /// Parses `http://host:port` (or `https://host[:port][/path]` when `allow_mainnet == true`
    /// and the `live-gateway` feature is enabled), rejecting non-loopback hosts unless authorized.
    pub fn parse_endpoint(&self, raw_url: &str) -> Result<(String, u16, String, bool), GatewayError> {
        let trimmed = raw_url.trim().trim_end_matches('/');
        let (use_tls, rest) = if let Some(r) = trimmed.strip_prefix("http://") {
            (false, r)
        } else if let Some(r) = trimmed.strip_prefix("https://") {
            if !self.allow_mainnet {
                return Err(GatewayError::BusinessError(format!(
                    "READONLY_MAINNET_ENDPOINT_FORBIDDEN: {trimmed}"
                )));
            }
            #[cfg(not(feature = "live-gateway"))]
            {
                let _ = r;
                return Err(GatewayError::Transport(
                    "TLS transport requires `--features live-gateway`; Rust loopback client supports http://127.0.0.1 only".into(),
                ));
            }
            #[cfg(feature = "live-gateway")]
            {
                (true, r)
            }
        } else {
            return Err(GatewayError::Malformed(format!(
                "unsupported url scheme: {trimmed}"
            )));
        };

        let (authority, base_path) = match rest.split_once('/') {
            Some((a, p)) => (a, format!("/{p}")),
            None => (rest, String::new()),
        };
        let (host_raw, port) = if let Some((h, p_str)) = authority.rsplit_once(':') {
            let p: u16 = p_str
                .parse()
                .map_err(|_| GatewayError::Malformed(format!("invalid port in url: {trimmed}")))?;
            (h, p)
        } else if use_tls {
            (authority, 443u16)
        } else {
            return Err(GatewayError::Malformed(format!(
                "missing explicit port in url: {trimmed}"
            )));
        };
        let host_clean = host_raw.trim_start_matches('[').trim_end_matches(']');
        if host_clean.is_empty()
            || host_clean.chars().any(|c| c.is_whitespace() || c.is_control())
        {
            return Err(GatewayError::Malformed(format!("invalid host in url: {trimmed}")));
        }

        if !self.allow_mainnet {
            let is_loopback = host_clean.eq_ignore_ascii_case("localhost")
                || host_clean
                    .parse::<IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback());
            if !is_loopback {
                return Err(GatewayError::BusinessError(format!(
                    "READONLY_MAINNET_ENDPOINT_FORBIDDEN: host='{host_clean}'"
                )));
            }
        }
        Ok((host_clean.to_string(), port, base_path, use_tls))
    }

    /// Backwards-compatible loopback HTTP endpoint parser.
    pub fn parse_http_host_port(&self, raw_url: &str) -> Result<(String, u16, String), GatewayError> {
        let (host, port, base_path, _tls) = self.parse_endpoint(raw_url)?;
        Ok((host, port, base_path))
    }
}

/// Optional dynamic Lighter auth token provider (e.g. `lighter-go` `CreateAuthToken` FFI on mainnet).
pub trait LighterAuthTokenProvider: Send + Sync {
    fn create_auth_token(&self, deadline_sec: i64) -> Result<String, GatewayError>;
}

/// Explicit, isolated read-only credentials per venue. Never reads `.env` or process env vars.
#[derive(Debug, Clone)]
pub enum ReadOnlyCredentials {
    Bulk {
        account_pubkey: String,
        readonly_hmac_secret: Vec<u8>,
    },
    Lighter {
        account_index: i64,
        api_key_index: i32,
        account_id_label: String,
        token_secret: Vec<u8>,
        token_ttl_sec: i64,
    },
    EntropyHl {
        user_address: String,
        hip3_dex: Option<String>,
        attest_secret: Option<String>,
    },
    Ondo {
        api_key_id: String,
        api_secret: String,
        account_id_label: String,
    },
}

impl ReadOnlyCredentials {
    pub fn venue(&self) -> Venue {
        match self {
            ReadOnlyCredentials::Bulk { .. } => Venue::Bulk,
            ReadOnlyCredentials::Lighter { .. } => Venue::Lighter,
            ReadOnlyCredentials::EntropyHl { .. } => Venue::EntropyHl,
            ReadOnlyCredentials::Ondo { .. } => Venue::Ondo,
        }
    }

    pub fn account_id(&self) -> String {
        match self {
            ReadOnlyCredentials::Bulk { account_pubkey, .. } => account_pubkey.clone(),
            ReadOnlyCredentials::Lighter {
                account_id_label, ..
            } => account_id_label.clone(),
            ReadOnlyCredentials::EntropyHl { user_address, .. } => {
                user_address.to_ascii_lowercase()
            }
            ReadOnlyCredentials::Ondo {
                account_id_label, ..
            } => account_id_label.clone(),
        }
    }

    pub fn validate(&self) -> Result<(), GatewayError> {
        match self {
            ReadOnlyCredentials::Bulk {
                account_pubkey,
                readonly_hmac_secret,
            } => {
                if !is_canonical_id(account_pubkey) || readonly_hmac_secret.is_empty() {
                    return Err(GatewayError::Malformed(
                        "invalid Bulk read-only credentials".into(),
                    ));
                }
            }
            ReadOnlyCredentials::Lighter {
                account_index,
                api_key_index,
                account_id_label,
                token_secret,
                ..
            } => {
                if *account_index < 0
                    || *api_key_index < 0
                    || !is_canonical_id(account_id_label)
                    || token_secret.is_empty()
                {
                    return Err(GatewayError::Malformed(
                        "invalid Lighter read-only credentials".into(),
                    ));
                }
            }
            ReadOnlyCredentials::EntropyHl { user_address, .. } => {
                let _ = validate_eth_address(user_address)?;
            }
            ReadOnlyCredentials::Ondo {
                api_key_id,
                api_secret,
                account_id_label,
            } => {
                if !is_canonical_id(api_key_id)
                    || api_secret.trim().is_empty()
                    || !is_canonical_id(account_id_label)
                {
                    return Err(GatewayError::Malformed(
                        "invalid Ondo read-only credentials".into(),
                    ));
                }
            }
        }
        Ok(())
    }
}

// ============================================================================
// 3. Normalized Read-Only Account Snapshot & Paginated Fills Evidence Types
// ============================================================================

/// Enriched read-only account snapshot preserving optional position entry costs (`None` when
/// missing — NEVER fabricated as `$0`!) alongside the canonical `AccountSnapshot` consumed by
/// `cutover.rs`, `shadow.rs`, and `venue_bridge.rs`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LiveAccountSnapshot {
    pub snapshot: AccountSnapshot,
    /// Sorted `(symbol, Option<Price>)` matching `snapshot.positions`. Missing cost stays `None`.
    pub position_entry_prices: Vec<(String, Option<Price>)>,
    /// Optional monotonic fill verification watermark paired with this snapshot.
    pub fills_verified_ts_ms: Option<i64>,
    /// Optional explicit same-millisecond fill IDs included in this snapshot at `snapshot.ts_ms`.
    pub included_same_ms_fill_ids: Option<Vec<String>>,
}

impl LiveAccountSnapshot {
    pub fn entry_price(&self, symbol: &str) -> Option<Price> {
        self.position_entry_prices
            .iter()
            .find(|(s, _)| s == symbol)
            .and_then(|(_, p)| *p)
    }
}

/// Verified multi-page fill collection result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaginatedFillsSummary {
    pub venue: Venue,
    pub pages: Vec<History>,
    pub fills: Vec<FillRecord>,
    pub final_cursor: String,
    pub fills_verified_ts_ms: i64,
    pub included_same_ms_fill_ids: Vec<String>,
    pub duplicate_fills_merged: usize,
}

fn validate_open_orders_strict(orders: &[SnapshotOpenOrder]) -> Result<(), GatewayError> {
    let mut seen_oid: FxHashSet<&str> = FxHashSet::default();
    let mut seen_cid: FxHashSet<&str> = FxHashSet::default();
    for o in orders {
        if !is_canonical_id(&o.exchange_order_id) || o.exchange_order_id.starts_with("cid:") {
            return Err(GatewayError::Malformed(format!(
                "invalid open order exchange_order_id '{}'",
                o.exchange_order_id
            )));
        }
        if !is_canonical_id(&o.symbol) || !o.remaining_qty.is_positive() {
            return Err(GatewayError::Malformed(format!(
                "invalid open order symbol/qty for oid={}",
                o.exchange_order_id
            )));
        }
        if !seen_oid.insert(o.exchange_order_id.as_str()) {
            return Err(GatewayError::Malformed(format!(
                "duplicate open order exchange_order_id '{}'",
                o.exchange_order_id
            )));
        }
        if let Some(ref cid) = o.client_order_id {
            if !is_canonical_id(cid) {
                return Err(GatewayError::Malformed(format!(
                    "non-canonical open order client_order_id '{cid}'"
                )));
            }
            if !seen_cid.insert(cid.as_str()) {
                return Err(GatewayError::Malformed(format!(
                    "duplicate open order client_order_id '{cid}'"
                )));
            }
        }
    }
    Ok(())
}

fn verify_consistent_order_binding(
    req: &OrderQueryRequest,
    oid: &str,
    cid: Option<&str>,
) -> Result<(), GatewayError> {
    if let Some(ref want_oid) = req.exchange_order_id {
        if !want_oid.starts_with("cid:") && oid != want_oid {
            return Err(GatewayError::Malformed(format!(
                "contradictory exchange_order_id got='{oid}' want='{want_oid}'"
            )));
        }
    }
    if let Some(got_cid) = cid {
        if !req.client_order_id.is_empty() && got_cid != req.client_order_id {
            return Err(GatewayError::Malformed(format!(
                "contradictory client_order_id got='{got_cid}' want='{}'",
                req.client_order_id
            )));
        }
    }
    Ok(())
}

fn merge_dedup_fill(
    out: &mut Vec<FillRecord>,
    index: &mut FxHashMap<String, usize>,
    f: FillRecord,
) -> Result<bool, GatewayError> {
    if !is_canonical_id(&f.fill_id)
        || !is_canonical_id(&f.symbol)
        || !f.qty.is_positive()
        || !f.price.is_positive()
        || f.settle_ts_ms <= 0
    {
        return Err(GatewayError::Malformed(format!(
            "invalid fill record fill_id='{}'",
            f.fill_id
        )));
    }
    if let Some(&idx) = index.get(&f.fill_id) {
        let cur = &mut out[idx];
        if cur.venue != f.venue
            || cur.symbol != f.symbol
            || cur.side != f.side
            || cur.qty != f.qty
            || cur.price != f.price
        {
            return Err(GatewayError::Malformed(format!(
                "conflicting duplicate fill_id='{}'",
                f.fill_id
            )));
        }
        if cur.exchange_order_id.is_none() && f.exchange_order_id.is_some() {
            cur.exchange_order_id = f.exchange_order_id;
        }
        if cur.client_order_id.is_none() && f.client_order_id.is_some() {
            cur.client_order_id = f.client_order_id;
        }
        if cur.fee_status == FeeStatus::Missing && f.fee_status != FeeStatus::Missing {
            cur.fee_status = f.fee_status;
        }
        return Ok(true);
    }
    index.insert(f.fill_id.clone(), out.len());
    out.push(f);
    Ok(false)
}

fn compute_same_ms_fill_ids(fills: &[FillRecord], watermark_ts_ms: i64) -> Vec<String> {
    fills
        .iter()
        .filter(|f| f.settle_ts_ms == watermark_ts_ms)
        .map(|f| f.fill_id.clone())
        .collect()
}

// ============================================================================
// 4. Four-Venue Strict Read-Only Protocol Decoders (Bulk / Lighter / EntropyHl / Ondo)
// ============================================================================

pub fn decode_bulk_live_snapshot(
    raw: &Value,
    expected_account_id: &str,
    fallback_ts_ms: i64,
) -> Result<LiveAccountSnapshot, GatewayError> {
    let full = raw
        .pointer("/0/fullAccount")
        .or_else(|| raw.get("fullAccount"))
        .ok_or_else(|| GatewayError::Malformed("missing fullAccount in BULK snapshot".into()))?;
    if let Some(acct_val) = full.get("account").or_else(|| full.get("user")) {
        if !acct_val.is_null() {
            let acct = strict_canonical_id(Some(acct_val), "bulk.account")?;
            if acct != expected_account_id {
                return Err(GatewayError::BusinessError(format!(
                    "CROSS_ACCOUNT_MISMATCH: bulk got='{acct}' expected='{expected_account_id}'"
                )));
            }
        }
    }
    let pos_arr = full
        .get("positions")
        .and_then(Value::as_array)
        .ok_or_else(|| GatewayError::Malformed("missing BULK positions array".into()))?;
    let oo_arr = full
        .get("openOrders")
        .and_then(Value::as_array)
        .ok_or_else(|| GatewayError::Malformed("missing BULK openOrders array".into()))?;

    let equity = first_present_val(
        full.get("margin"),
        Some(full),
        &["totalMargin", "totalBalance", "equity", "accountValue"],
    )
    .map(parse_signed_fixed_1e8)
    .transpose()?
    .map(|r| Usd::from_raw(r as i128));
    let margin_used = first_present_val(full.get("margin"), Some(full), &["marginUsed"])
        .map(parse_signed_fixed_1e8)
        .transpose()?
        .map(|r| Usd::from_raw(r as i128));
    let avail = first_present_val(
        full.get("margin"),
        Some(full),
        &["availableMargin", "availableBalance", "freeCollateral"],
    )
    .map(parse_signed_fixed_1e8)
    .transpose()?
    .map(|r| Usd::from_raw(r as i128))
    .or_else(|| match (equity, margin_used) {
        (Some(eq), Some(used)) => Some((eq - used).max(Usd::ZERO)),
        _ => None,
    });

    let mut pos_map: FxHashMap<String, SignedQty> = FxHashMap::default();
    let mut entry_map: FxHashMap<String, Option<Price>> = FxHashMap::default();
    for p in pos_arr {
        let sym_raw = p
            .get("symbol")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| GatewayError::Malformed("BULK position missing symbol".into()))?;
        let sym = normalize_symbol(sym_raw);
        let sz_val = p
            .get("size")
            .ok_or_else(|| GatewayError::Malformed("BULK position missing size".into()))?;
        let mut sz_raw = parse_signed_fixed_1e8(sz_val)?;
        if let Some(side_s) = p.get("side").and_then(Value::as_str) {
            match side_s.trim().to_ascii_lowercase().as_str() {
                "short" | "sell" => sz_raw = -sz_raw.abs(),
                "long" | "buy" => sz_raw = sz_raw.abs(),
                _ => {}
            }
        }
        if sz_raw == 0 {
            continue;
        }
        let cur = pos_map.get(&sym).copied().unwrap_or(SignedQty::ZERO);
        pos_map.insert(sym.clone(), cur + SignedQty::from_raw(sz_raw));

        let ep = match first_present_val(Some(p), None, &["entryPrice", "entryPx", "avgEntryPrice"])
        {
            Some(v) if !v.is_null() => {
                let ep_raw = parse_unsigned_fixed_1e8(v)?;
                let px = Price::from_raw(ep_raw)
                    .filter(|p| p.is_positive())
                    .ok_or_else(|| GatewayError::Malformed("invalid BULK entryPrice".into()))?;
                Some(px)
            }
            _ => None,
        };
        entry_map.insert(sym, ep);
    }
    let mut positions: Vec<(String, SignedQty)> =
        pos_map.into_iter().filter(|(_, q)| !q.is_zero()).collect();
    positions.sort_by(|a, b| a.0.cmp(&b.0));
    let position_entry_prices: Vec<(String, Option<Price>)> = positions
        .iter()
        .map(|(sym, _)| (sym.clone(), entry_map.get(sym).copied().flatten()))
        .collect();

    let mut open_orders = Vec::with_capacity(oo_arr.len());
    for o in oo_arr {
        let oid = strict_canonical_id(o.get("orderId").or_else(|| o.get("oid")), "bulk.oid")?;
        let cid = optional_canonical_id(
            o.get("clientOrderId")
                .or_else(|| o.get("client_order_id"))
                .or_else(|| o.get("cloid")),
            "bulk.cid",
        )?;
        let sym_raw = o
            .get("symbol")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| GatewayError::Malformed("BULK openOrder missing symbol".into()))?;
        let rem_val = first_present_val(
            Some(o),
            None,
            &["remainingSize", "size", "sz", "originalSize"],
        )
        .ok_or_else(|| GatewayError::Malformed("BULK openOrder missing size".into()))?;
        let rem_signed = parse_signed_fixed_1e8(rem_val)?;
        let side = if o.get("side").is_some() {
            parse_side_val(o.get("side"), None)?
        } else if rem_signed < 0 {
            Side::Sell
        } else {
            Side::Buy
        };
        let rem = Qty::from_raw(rem_signed.abs())
            .filter(|q| q.is_positive())
            .ok_or_else(|| GatewayError::Malformed("BULK openOrder invalid remaining_qty".into()))?;
        open_orders.push(SnapshotOpenOrder {
            exchange_order_id: oid,
            client_order_id: cid,
            symbol: normalize_symbol(sym_raw),
            side,
            remaining_qty: rem,
        });
    }
    validate_open_orders_strict(&open_orders)?;

    let ts_ms = parse_i64_val(first_present_val(
        Some(full),
        None,
        &["timestamp", "ts", "tsMs"],
    ))
    .map(normalize_ts_to_ms)
    .filter(|t| *t > 0)
    .unwrap_or(fallback_ts_ms);

    Ok(LiveAccountSnapshot {
        snapshot: AccountSnapshot {
            venue: Venue::Bulk,
            account_id: Some(expected_account_id.to_string()),
            positions,
            open_orders,
            equity_usd: equity,
            available_margin_usd: avail,
            ts_ms,
        },
        position_entry_prices,
        fills_verified_ts_ms: None,
        included_same_ms_fill_ids: None,
    })
}

pub fn decode_bulk_order_query_receipt(
    full_account_raw: Option<&Value>,
    order_history_raw: Option<&Value>,
    req: &OrderQueryRequest,
    expected_account_id: &str,
    fallback_now_ms: i64,
) -> Result<OrderQueryReceipt, GatewayError> {
    if let Some(full_raw) = full_account_raw {
        let _ = decode_bulk_live_snapshot(full_raw, expected_account_id, fallback_now_ms)?;
        let oo = full_raw
            .pointer("/0/fullAccount/openOrders")
            .or_else(|| full_raw.pointer("/fullAccount/openOrders"))
            .and_then(Value::as_array)
            .ok_or_else(|| GatewayError::Malformed("missing BULK openOrders".into()))?;
        for o in oo {
            let oid = strict_canonical_id(o.get("orderId").or_else(|| o.get("oid")), "bulk.oid")?;
            let cid = optional_canonical_id(
                o.get("clientOrderId")
                    .or_else(|| o.get("client_order_id"))
                    .or_else(|| o.get("cloid")),
                "bulk.cid",
            )?;
            let matched = req.exchange_order_id.as_deref() == Some(oid.as_str())
                || cid.as_deref() == Some(req.client_order_id.as_str());
            if matched {
                verify_consistent_order_binding(req, &oid, cid.as_deref())?;
                return Ok(OrderQueryReceipt::Found(decode_bulk_order_obj(
                    o,
                    req,
                    oid,
                    cid,
                    true,
                    fallback_now_ms,
                )?));
            }
        }
    }
    if let Some(hist_raw) = order_history_raw {
        if let Some(acct_val) = hist_raw.get("account").or_else(|| hist_raw.get("user")) {
            if !acct_val.is_null() {
                let acct = strict_canonical_id(Some(acct_val), "bulk.hist.account")?;
                if acct != expected_account_id {
                    return Err(GatewayError::BusinessError(format!(
                        "CROSS_ACCOUNT_MISMATCH: bulk orderHistory got='{acct}'"
                    )));
                }
            }
        }
        let arr = hist_raw
            .get("data")
            .and_then(Value::as_array)
            .or_else(|| hist_raw.as_array())
            .ok_or_else(|| GatewayError::Malformed("missing BULK orderHistory data".into()))?;
        for o in arr {
            let oid = strict_canonical_id(o.get("orderId").or_else(|| o.get("oid")), "bulk.oid")?;
            let cid = optional_canonical_id(
                o.get("clientOrderId")
                    .or_else(|| o.get("client_order_id"))
                    .or_else(|| o.get("cloid")),
                "bulk.cid",
            )?;
            let matched = req.exchange_order_id.as_deref() == Some(oid.as_str())
                || cid.as_deref() == Some(req.client_order_id.as_str());
            if matched {
                verify_consistent_order_binding(req, &oid, cid.as_deref())?;
                return Ok(OrderQueryReceipt::Found(decode_bulk_order_obj(
                    o,
                    req,
                    oid,
                    cid,
                    false,
                    fallback_now_ms,
                )?));
            }
        }
    }
    Ok(OrderQueryReceipt::NotFound)
}

fn decode_bulk_order_obj(
    o: &Value,
    req: &OrderQueryRequest,
    oid: String,
    cid: Option<String>,
    is_open: bool,
    fallback_now_ms: i64,
) -> Result<OrderReport, GatewayError> {
    if oid.starts_with("cid:") {
        return Err(GatewayError::Malformed("BULK oid cannot be cid:".into()));
    }
    let resolved_cid = cid.unwrap_or_else(|| req.client_order_id.clone());
    if !is_canonical_id(&resolved_cid) {
        return Err(GatewayError::Malformed(
            "BULK order missing canonical client_order_id".into(),
        ));
    }
    let filled_raw = first_present_val(
        Some(o),
        None,
        &["executedSize", "filledSize", "filledSz", "totalSz"],
    )
    .map(parse_signed_fixed_1e8)
    .transpose()?
    .map(i64::abs)
    .unwrap_or(0);
    let cum_filled_qty = Qty::from_raw(filled_raw)
        .ok_or_else(|| GatewayError::Malformed("invalid BULK filled qty".into()))?;
    let avg_fill_px = if cum_filled_qty.is_positive() {
        let px_val = first_present_val(Some(o), None, &["avgPrice", "avgPx", "vwap", "price", "px"])
            .ok_or_else(|| {
                GatewayError::Malformed("BULK filled order missing avg execution price".into())
            })?;
        Price::from_raw(parse_unsigned_fixed_1e8(px_val)?)
            .filter(|p| p.is_positive())
            .ok_or_else(|| GatewayError::Malformed("BULK invalid avg_fill_px".into()))?
    } else {
        Price::ZERO
    };
    let status_s = o
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let status = match status_s.as_str() {
        "filled" => {
            if !cum_filled_qty.is_positive() {
                return Err(GatewayError::Malformed(
                    "BULK zero-qty filled status contradiction".into(),
                ));
            }
            OrderStatus::Filled
        }
        "cancelled" | "canceled" => OrderStatus::Cancelled,
        "expired" => OrderStatus::Expired,
        "pending_cancel" | "cancelling" | "canceling" => OrderStatus::PendingCancel,
        "partiallyfilled" | "partially_filled" => {
            if is_open {
                OrderStatus::PartiallyFilled
            } else {
                OrderStatus::Cancelled
            }
        }
        "resting" | "working" | "open" | "new" => {
            if cum_filled_qty.is_positive() {
                OrderStatus::PartiallyFilled
            } else {
                OrderStatus::Resting
            }
        }
        s if s.starts_with("rejected") => OrderStatus::Rejected,
        "" if is_open => {
            if cum_filled_qty.is_positive() {
                OrderStatus::PartiallyFilled
            } else {
                OrderStatus::Resting
            }
        }
        _ => OrderStatus::Unknown,
    };
    let fee_status = parse_fee_status(o, &["fee", "takerFee", "makerFee"])?;
    let (ts_ms, ts_precision) = parse_i64_val(first_present_val(
        Some(o),
        None,
        &["updatedAt", "timestamp", "time", "createdAt"],
    ))
    .and_then(normalize_ts_with_precision)
    .unwrap_or((fallback_now_ms, TimestampPrecision::Milliseconds));
    Ok(OrderReport {
        venue: Venue::Bulk,
        client_order_id: resolved_cid,
        exchange_order_id: Some(oid),
        status,
        cum_filled_qty,
        avg_fill_px,
        fee_status,
        ts_ms,
        ts_precision,
        reason: o.get("reason").and_then(Value::as_str).map(str::to_string),
    })
}

fn fill_boundary(
    flag: Option<&Value>,
    value: Option<&Value>,
    label: &str,
) -> Result<(bool, Option<String>), GatewayError> {
    let next = optional_canonical_id(value.filter(|x| x.as_str() != Some("")), label)?;
    let more = match flag {
        Some(Value::Bool(b)) => *b,
        None => next.is_some(),
        _ => {
            return Err(GatewayError::Malformed(format!(
                "invalid pagination flag for {label}"
            )))
        }
    };
    if more && next.is_none() {
        return Err(GatewayError::Malformed(format!(
            "missing required id: {label}"
        )));
    }
    Ok((more, next))
}

// A newest-first API cursor walks towards the past. Only publish the new head
// after reaching the previously committed trade or the end of the first scan.
fn reverse_history(
    previous: Option<&str>,
    mut fetch: impl FnMut(Option<&str>) -> Result<FillPage, GatewayError>,
) -> Result<FillPage, GatewayError> {
    let boundary = previous.and_then(|s| s.strip_prefix("head:v1:"));
    let mut cursor = None::<String>;
    let mut seen = FxHashSet::default();
    let mut fills = Vec::new();
    for _ in 0..128 {
        let page = fetch(cursor.as_deref())?;
        if page.has_missing_fields || (page.has_more && page.fills.is_empty()) {
            return Err(GatewayError::Malformed("incomplete account history".into()));
        }
        let reached = boundary.is_some_and(|id| page.fills.iter().any(|f| f.fill_id == id));
        fills.extend(page.fills);
        if reached || !page.has_more {
            if boundary.is_some() && !reached {
                return Err(GatewayError::Malformed(
                    "previous fill checkpoint missing".into(),
                ));
            }
            let next_cursor = fills.first().map(|f| format!("head:v1:{}", f.fill_id));
            return Ok(FillPage {
                fills,
                has_more: false,
                next_cursor,
                has_missing_fields: false,
            });
        }
        let next = page
            .next_cursor
            .ok_or_else(|| GatewayError::Malformed("missing continuation".into()))?;
        if !seen.insert(next.clone()) {
            return Err(GatewayError::Malformed("repeated continuation".into()));
        }
        cursor = Some(next);
    }
    Err(GatewayError::Malformed(
        "history page budget exceeded".into(),
    ))
}

pub fn decode_bulk_fills_page(
    raw: &Value,
    expected_account_id: &str,
    backfill_ts_ms: i64,
) -> Result<FillPage, GatewayError> {
    if let Some(acct_val) = raw.get("account").or_else(|| raw.get("user")) {
        if !acct_val.is_null() {
            let acct = strict_canonical_id(Some(acct_val), "bulk.fills.account")?;
            if acct != expected_account_id {
                return Err(GatewayError::BusinessError(format!(
                    "CROSS_ACCOUNT_MISMATCH: bulk fills got='{acct}'"
                )));
            }
        }
    }
    let arr = raw
        .get("data")
        .and_then(Value::as_array)
        .ok_or_else(|| GatewayError::Malformed("BULK fills missing data array".into()))?;
    let (has_more, next_cursor) = fill_boundary(
        raw.pointer("/page/hasMore")
            .or_else(|| raw.get("hasMore"))
            .or_else(|| raw.get("has_more")),
        raw.pointer("/page/nextCursor")
            .or_else(|| raw.pointer("/page/next_cursor"))
            .or_else(|| raw.get("next_cursor").or_else(|| raw.get("nextCursor"))),
        "bulk.fills.nextCursor",
    )?;
    if has_more && arr.is_empty() {
        return Err(GatewayError::Malformed(
            "BULK fills hasMore=true with empty data".into(),
        ));
    }
    let mut fills = Vec::with_capacity(arr.len());
    for item in arr {
        let fill_id = if let (Some(slot), Some(seq)) =
            (scalar_id(item.get("slot")), scalar_id(item.get("sequence")))
        {
            format!("slot:{slot}:{seq}")
        } else {
            strict_canonical_id(
                first_present_val(
                    Some(item),
                    None,
                    &["fillId", "fill_id", "tradeId", "trade_id", "tid", "id"],
                ),
                "bulk.fill_id",
            )?
        };
        if !is_canonical_id(&fill_id) {
            return Err(GatewayError::Malformed("invalid BULK fill_id".into()));
        }
        let sym_raw = item
            .get("symbol")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| GatewayError::Malformed("BULK fill missing symbol".into()))?;
        let side = parse_side_val(item.get("side"), item.get("isBuy"))?;
        let qty_raw = parse_signed_fixed_1e8(
            first_present_val(Some(item), None, &["amount", "size", "sz", "qty"])
                .ok_or_else(|| GatewayError::Malformed("BULK fill missing size".into()))?,
        )?
        .abs();
        let qty = Qty::from_raw(qty_raw)
            .filter(|q| q.is_positive())
            .ok_or_else(|| GatewayError::Malformed("BULK fill non-positive size".into()))?;
        let px_raw = parse_unsigned_fixed_1e8(
            first_present_val(Some(item), None, &["price", "px"])
                .ok_or_else(|| GatewayError::Malformed("BULK fill missing price".into()))?,
        )?;
        let price = Price::from_raw(px_raw)
            .filter(|p| p.is_positive())
            .ok_or_else(|| GatewayError::Malformed("BULK fill non-positive price".into()))?;
        let settle_ts_ms = parse_i64_val(first_present_val(
            Some(item),
            None,
            &["timestamp", "time", "ts", "executedAt"],
        ))
        .map(normalize_ts_to_ms)
        .filter(|t| *t > 0)
        .ok_or_else(|| GatewayError::Malformed("BULK fill missing/invalid timestamp".into()))?;
        let maker_role = item.get("isMaker").and_then(Value::as_bool).or_else(|| {
            let maker = item["maker"].as_str() == Some(expected_account_id);
            let taker = item["taker"].as_str() == Some(expected_account_id);
            (maker != taker).then_some(maker)
        });
        let oid = optional_canonical_id(
            first_present_val(
                Some(item),
                None,
                match maker_role {
                    Some(false) => &["orderIdTaker", "orderId", "oid"],
                    Some(true) => &["orderIdMaker", "orderId", "oid"],
                    None => &["orderId", "oid", "orderIdMaker", "orderIdTaker"],
                },
            ),
            "bulk.fill.oid",
        )?;
        let cid = optional_canonical_id(
            first_present_val(Some(item), None, &["clientOrderId", "client_order_id"]),
            "bulk.fill.cid",
        )?;
        let fee_status = match maker_role {
            Some(true) => parse_fee_status(item, &["makerFee", "fee"])?,
            Some(false) => parse_fee_status(item, &["takerFee", "fee"])?,
            None => parse_fee_status(item, &["fee", "takerFee", "makerFee"])?,
        };
        fills.push(FillRecord {
            environment: crate::model::DEFAULT_ACCOUNT_ENV.to_string(),
            venue: Venue::Bulk,
            account_id: crate::model::DEFAULT_ACCOUNT_ID.to_string(),
            fill_id,
            client_order_id: cid,
            exchange_order_id: oid,
            pair_id: None,
            symbol: normalize_symbol(sym_raw),
            side,
            qty,
            price,
            fee_status,
            settle_ts_ms,
            backfill_ts_ms: backfill_ts_ms.max(settle_ts_ms),
        });
    }
    Ok(FillPage {
        has_more,
        fills,
        next_cursor,
        has_missing_fields: false,
    })
}

/// Decodes Lighter `/api/v1/account` + `/api/v1/accountActiveOrders` into `LiveAccountSnapshot`.
pub fn decode_lighter_live_snapshot(
    acct_raw: &Value,
    active_raw: &Value,
    expected_account_index: i64,
    account_id_label: &str,
    fallback_ts_ms: i64,
) -> Result<LiveAccountSnapshot, GatewayError> {
    let acct = acct_raw
        .pointer("/accounts/0")
        .ok_or_else(|| GatewayError::Malformed("Lighter missing accounts[0]".into()))?;
    if let Some(idx) = parse_i64_val(acct.get("account_index").or_else(|| acct.get("index"))) {
        if idx != expected_account_index {
            return Err(GatewayError::BusinessError(format!(
                "CROSS_ACCOUNT_MISMATCH: lighter account_index={idx} expected={expected_account_index}"
            )));
        }
    }
    let equity = first_present_val(Some(acct), None, &["total_asset_value", "collateral"])
        .map(parse_signed_fixed_1e8)
        .transpose()?
        .map(|r| Usd::from_raw(r as i128));
    let avail = acct
        .get("available_balance")
        .map(parse_signed_fixed_1e8)
        .transpose()?
        .map(|r| Usd::from_raw(r as i128))
        .or(equity);

    let pos_arr = acct
        .get("positions")
        .and_then(Value::as_array)
        .ok_or_else(|| GatewayError::Malformed("Lighter missing positions array".into()))?;
    let mut pos_map: FxHashMap<String, SignedQty> = FxHashMap::default();
    let mut entry_map: FxHashMap<String, Option<Price>> = FxHashMap::default();
    for p in pos_arr {
        let sym_raw = p
            .get("symbol")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| GatewayError::Malformed("Lighter position missing symbol".into()))?;
        let sym = normalize_symbol(sym_raw);
        let sz_val = p
            .get("position")
            .ok_or_else(|| GatewayError::Malformed("Lighter position missing position".into()))?;
        let sz_raw = parse_signed_fixed_1e8(sz_val)?.abs();
        if sz_raw == 0 {
            continue;
        }
        let sign = parse_i64_val(p.get("sign"))
            .filter(|s| *s == 1 || *s == -1)
            .ok_or_else(|| GatewayError::Malformed("Lighter position invalid sign".into()))?;
        let cur = pos_map.get(&sym).copied().unwrap_or(SignedQty::ZERO);
        pos_map.insert(sym.clone(), cur + SignedQty::from_raw(sz_raw * sign));

        let ep = match first_present_val(Some(p), None, &["avg_entry_price", "entry_price"]) {
            Some(v) if !v.is_null() => Some(
                Price::from_raw(parse_unsigned_fixed_1e8(v)?)
                    .filter(|px| px.is_positive())
                    .ok_or_else(|| {
                        GatewayError::Malformed("Lighter invalid avg_entry_price".into())
                    })?,
            ),
            _ => None,
        };
        entry_map.insert(sym, ep);
    }
    let mut positions: Vec<(String, SignedQty)> =
        pos_map.into_iter().filter(|(_, q)| !q.is_zero()).collect();
    positions.sort_by(|a, b| a.0.cmp(&b.0));
    let position_entry_prices = positions
        .iter()
        .map(|(sym, _)| (sym.clone(), entry_map.get(sym).copied().flatten()))
        .collect();

    if let Some(idx) = parse_i64_val(active_raw.get("account_index")) {
        if idx != expected_account_index {
            return Err(GatewayError::BusinessError(format!(
                "CROSS_ACCOUNT_MISMATCH: lighter activeOrders account_index={idx}"
            )));
        }
    }
    let orders_arr = active_raw
        .get("orders")
        .and_then(Value::as_array)
        .ok_or_else(|| GatewayError::Malformed("Lighter activeOrders missing orders".into()))?;
    let mut open_orders = Vec::with_capacity(orders_arr.len());
    for o in orders_arr {
        let oid = strict_canonical_id(o.get("order_index"), "lighter.order_index")?;
        if oid.parse::<u64>().is_err() {
            return Err(GatewayError::Malformed(format!(
                "Lighter order_index must be numeric u64, got '{oid}'"
            )));
        }
        let cid = optional_canonical_id(o.get("client_order_index"), "lighter.client_order_index")?;
        let sym_raw = scalar_id(o.get("symbol").or_else(|| o.get("market_symbol")))
            .ok_or_else(|| GatewayError::Malformed("Lighter open order missing symbol".into()))?;
        let rem_raw = parse_unsigned_fixed_1e8(
            first_present_val(
                Some(o),
                None,
                &["remaining_base_amount", "initial_base_amount", "size"],
            )
            .ok_or_else(|| GatewayError::Malformed("Lighter open order missing qty".into()))?,
        )?;
        let rem = Qty::from_raw(rem_raw)
            .filter(|q| q.is_positive())
            .ok_or_else(|| GatewayError::Malformed("Lighter open order non-positive qty".into()))?;
        let side = if let Some(is_ask) = o.get("is_ask").and_then(Value::as_bool) {
            if is_ask {
                Side::Sell
            } else {
                Side::Buy
            }
        } else {
            parse_side_val(o.get("side"), None)?
        };
        open_orders.push(SnapshotOpenOrder {
            exchange_order_id: oid,
            client_order_id: cid,
            symbol: normalize_symbol(&sym_raw),
            side,
            remaining_qty: rem,
        });
    }
    validate_open_orders_strict(&open_orders)?;

    let ts_ms = parse_i64_val(first_present_val(Some(acct_raw), None, &["timestamp", "ts"]))
        .map(normalize_ts_to_ms)
        .filter(|t| *t > 0)
        .unwrap_or(fallback_ts_ms);

    Ok(LiveAccountSnapshot {
        snapshot: AccountSnapshot {
            venue: Venue::Lighter,
            account_id: Some(account_id_label.to_string()),
            positions,
            open_orders,
            equity_usd: equity,
            available_margin_usd: avail,
            ts_ms,
        },
        position_entry_prices,
        fills_verified_ts_ms: None,
        included_same_ms_fill_ids: None,
    })
}

/// Extracts the most accurate exchange timestamp and its original precision from a Lighter order JSON entry.
///
/// Prefers sub-second (ms/us/ns) fields in priority order (`transaction_time`, `updated_at_ms`,
/// `updated_at`, `timestamp`, `created_at`) before falling back to whole-second timestamps in the
/// same priority order. Never fabricates local wall-clock time when exchange timestamps are absent.
pub fn extract_lighter_order_timestamp_ms(o: &Value) -> Option<(i64, TimestampPrecision)> {
    const FIELDS: &[&str] = &[
        "transaction_time",
        "updated_at_ms",
        "updated_at",
        "timestamp",
        "created_at",
    ];
    for key in FIELDS {
        if let Some(raw) = parse_i64_val(o.get(*key)) {
            if raw >= 1_000_000_000_000 {
                let ms = normalize_ts_to_ms(raw);
                if ms > 0 {
                    return Some((ms, TimestampPrecision::Milliseconds));
                }
            }
        }
    }
    for key in FIELDS {
        if let Some(raw) = parse_i64_val(o.get(*key)) {
            if (1_000_000_000..=9_999_999_999).contains(&raw) {
                let ms = normalize_ts_to_ms(raw);
                if ms > 0 {
                    return Some((ms, TimestampPrecision::Seconds));
                }
            }
        }
    }
    None
}

/// Strict Lighter order lookup enforcing `sendTx` non-fill defense & `filled_quote / filled_base` pricing.
pub fn decode_lighter_order_lookup(
    body: &Value,
    req: &OrderQueryRequest,
    expected_account_index: i64,
    is_active: bool,
    _fallback_now_ms: i64,
) -> Result<OrderQueryReceipt, GatewayError> {
    if let Some(idx) = parse_i64_val(body.get("account_index")) {
        if idx != expected_account_index {
            return Err(GatewayError::BusinessError(format!(
                "CROSS_ACCOUNT_MISMATCH: lighter order lookup account_index={idx}"
            )));
        }
    }
    let orders = body
        .get("orders")
        .and_then(Value::as_array)
        .ok_or_else(|| GatewayError::Malformed("Lighter order lookup missing orders".into()))?;
    let derived_client_idx;
    let (match_by_client, target_id, allow_raw_cid_fallback) =
        match req.exchange_order_id.as_deref() {
            Some(eid) if eid.starts_with("cid:") => (
                true,
                eid.trim_start_matches("cid:")
                    .split(':')
                    .next()
                    .unwrap_or(""),
                false,
            ),
            Some(eid) if !eid.is_empty() => (false, eid, false),
            _ => {
                derived_client_idx =
                    crate::venue_write::derive_lighter_client_order_index(&req.client_order_id)
                        .to_string();
                (true, derived_client_idx.as_str(), true)
            }
        };

    let want_sym = if !req.symbol.trim().is_empty() {
        Some(normalize_symbol(&req.symbol))
    } else {
        None
    };

    let mut matched_orders: Vec<(&Value, String, String)> = Vec::new();
    for o in orders {
        if let Some(idx) = parse_i64_val(o.get("account_index")) {
            if idx != expected_account_index {
                return Err(GatewayError::BusinessError(format!(
                    "CROSS_ACCOUNT_MISMATCH: lighter order entry account_index={idx}"
                )));
            }
        }
        let cidx = scalar_id(o.get("client_order_index")).unwrap_or_default();
        let oidx = scalar_id(o.get("order_index")).unwrap_or_default();
        let matched = if match_by_client {
            !cidx.is_empty()
                && (cidx == target_id
                    || (allow_raw_cid_fallback && cidx == req.client_order_id.as_str()))
        } else {
            !oidx.is_empty() && oidx == target_id
        };
        if !matched {
            continue;
        }
        if let (Some(ref want), Some(got_raw)) = (
            &want_sym,
            scalar_id(o.get("symbol").or_else(|| o.get("market_symbol"))),
        ) {
            if normalize_symbol(&got_raw) != *want {
                continue;
            }
        }
        matched_orders.push((o, cidx, oidx));
    }

    if matched_orders.is_empty() {
        return Ok(OrderQueryReceipt::NotFound);
    }
    if matched_orders.len() > 1 {
        return Ok(OrderQueryReceipt::Unknown(format!(
            "lighter_order_lookup_ambiguous_multiple_candidates:count={}:target={target_id}",
            matched_orders.len()
        )));
    }

    let (o, cidx, oidx) = matched_orders.pop().unwrap();
    if !is_canonical_id(&oidx) || oidx.starts_with("cid:") {
        return Err(GatewayError::Malformed(format!(
            "LIGHTER_NON_FILL_DEFENSE: invalid exchange order_index '{oidx}'"
        )));
    }
    let filled_raw = parse_unsigned_fixed_1e8(
        o.get("filled_base_amount")
            .ok_or_else(|| GatewayError::Malformed("Lighter missing filled_base_amount".into()))?,
    )?;
    let cum_filled_qty = Qty::from_raw(filled_raw)
        .ok_or_else(|| GatewayError::Malformed("Lighter invalid filled_base_amount".into()))?;
    let avg_fill_px = if cum_filled_qty.is_positive() {
        let quote_raw = parse_unsigned_fixed_1e8(o.get("filled_quote_amount").ok_or_else(
            || {
                GatewayError::Malformed(
                    "LIGHTER_NON_FILL_DEFENSE: missing filled_quote_amount for filled order"
                        .into(),
                )
            },
        )?)?;
        if quote_raw <= 0 {
            return Err(GatewayError::Malformed(
                "LIGHTER_NON_FILL_DEFENSE: non-positive filled_quote_amount".into(),
            ));
        }
        let px_raw_i128 = (quote_raw as i128)
            .checked_mul(SCALE_I128)
            .map(|n| n / (filled_raw as i128))
            .ok_or_else(|| GatewayError::Malformed("Lighter avg_px overflow".into()))?;
        let px_raw = i64::try_from(px_raw_i128)
            .map_err(|_| GatewayError::Malformed("Lighter avg_px i64 overflow".into()))?;
        Price::from_raw(px_raw)
            .filter(|p| p.is_positive())
            .ok_or_else(|| GatewayError::Malformed("Lighter avg_px <= 0".into()))?
    } else {
        Price::ZERO
    };

    let status_s = o
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let status = match status_s.as_str() {
        "submitted" | "tx_submitted" => {
            if cum_filled_qty.is_positive() {
                return Err(GatewayError::Malformed(
                    "LIGHTER_NON_FILL_DEFENSE: sendTx submitted status cannot claim fill".into(),
                ));
            }
            OrderStatus::Submitted
        }
        "filled" => {
            if !cum_filled_qty.is_positive() {
                return Err(GatewayError::Malformed(
                    "LIGHTER_NON_FILL_DEFENSE: filled status with zero filled_base_amount".into(),
                ));
            }
            OrderStatus::Filled
        }
        s if s.contains("cancel") => OrderStatus::Cancelled,
        s if s.contains("expired") => OrderStatus::Expired,
        s if s.contains("reject") || s.contains("fail") => OrderStatus::Rejected,
        "open" | "active" | "in-progress" => {
            if cum_filled_qty.is_positive() {
                OrderStatus::PartiallyFilled
            } else {
                OrderStatus::Resting
            }
        }
        "" if is_active => {
            if cum_filled_qty.is_positive() {
                OrderStatus::PartiallyFilled
            } else {
                OrderStatus::Resting
            }
        }
        _ => OrderStatus::Unknown,
    };
    let fee_status = parse_fee_status(o, &["fee", "taker_fee", "maker_fee"])?;
    let Some((ts_ms, ts_precision)) = extract_lighter_order_timestamp_ms(o) else {
        return Ok(OrderQueryReceipt::Unknown(
            "lighter_order_missing_timestamp".into(),
        ));
    };
    // With only a coarse second-level timestamp, refuse to claim fills/terminal state if
    // identity was not backed by either a known exchange order id, a `cid:` receipt, or an
    // explicit symbol-verified order entry.
    let has_symbol_field = scalar_id(o.get("symbol").or_else(|| o.get("market_symbol"))).is_some();
    if ts_precision == TimestampPrecision::Seconds
        && (!is_canonical_id(&req.client_order_id)
            || (allow_raw_cid_fallback && !has_symbol_field))
    {
        return Ok(OrderQueryReceipt::Unknown(
            "lighter_coarse_ts_ambiguous_identity".into(),
        ));
    }
    let resolved_cid = if is_canonical_id(&req.client_order_id) {
        req.client_order_id.clone()
    } else {
        cidx
    };
    Ok(OrderQueryReceipt::Found(OrderReport {
        venue: Venue::Lighter,
        client_order_id: resolved_cid,
        exchange_order_id: Some(oidx),
        status,
        cum_filled_qty,
        avg_fill_px,
        fee_status,
        ts_ms,
        ts_precision,
        reason: None,
    }))
}

pub fn decode_lighter_fills_page(
    raw: &Value,
    expected_account_index: i64,
    backfill_ts_ms: i64,
) -> Result<FillPage, GatewayError> {
    if let Some(idx) = parse_i64_val(raw.get("account_index")) {
        if idx != expected_account_index {
            return Err(GatewayError::BusinessError(format!(
                "CROSS_ACCOUNT_MISMATCH: lighter trades account_index={idx}"
            )));
        }
    }
    let arr = raw
        .get("trades")
        .and_then(Value::as_array)
        .ok_or_else(|| GatewayError::Malformed("Lighter trades missing trades array".into()))?;
    let (has_more, next_cursor) = fill_boundary(
        raw.get("has_more").or_else(|| raw.get("hasMore")),
        raw.get("next_cursor").or_else(|| raw.get("nextCursor")),
        "lighter.trades.next_cursor",
    )?;
    if has_more && arr.is_empty() {
        return Err(GatewayError::Malformed(
            "Lighter trades has_more=true with empty array".into(),
        ));
    }
    let mut fills = Vec::with_capacity(arr.len());
    for item in arr {
        let fill_id = strict_canonical_id(
            item.get("trade_id").or_else(|| item.get("id")),
            "lighter.trade_id",
        )?;
        let sym_raw = scalar_id(item.get("symbol").or_else(|| item.get("market_symbol")))
            .ok_or_else(|| GatewayError::Malformed("Lighter trade missing symbol".into()))?;
        let bid_acct = parse_i64_val(item.get("bid_account_id"));
        let ask_acct = parse_i64_val(item.get("ask_account_id"));
        let side = match (bid_acct, ask_acct) {
            (Some(b), Some(a)) if b == expected_account_index && a != expected_account_index => {
                Side::Buy
            }
            (Some(b), Some(a)) if a == expected_account_index && b != expected_account_index => {
                Side::Sell
            }
            (Some(b), None) if b == expected_account_index => Side::Buy,
            (None, Some(a)) if a == expected_account_index => Side::Sell,
            (Some(_), _) | (_, Some(_)) => {
                return Err(GatewayError::BusinessError(format!(
                    "CROSS_ACCOUNT_MISMATCH: lighter trade does not belong to account {expected_account_index}"
                )));
            }
            (None, None) => parse_side_val(item.get("side"), None)?,
        };
        let qty = Qty::from_raw(parse_unsigned_fixed_1e8(
            item.get("size")
                .or_else(|| item.get("base_amount"))
                .ok_or_else(|| GatewayError::Malformed("Lighter trade missing size".into()))?,
        )?)
        .filter(|q| q.is_positive())
        .ok_or_else(|| GatewayError::Malformed("Lighter trade invalid size".into()))?;
        let price = Price::from_raw(parse_unsigned_fixed_1e8(
            item.get("price")
                .ok_or_else(|| GatewayError::Malformed("Lighter trade missing price".into()))?,
        )?)
        .filter(|p| p.is_positive())
        .ok_or_else(|| GatewayError::Malformed("Lighter trade invalid price".into()))?;
        let settle_ts_ms = parse_i64_val(item.get("timestamp").or_else(|| item.get("time")))
            .map(normalize_ts_to_ms)
            .filter(|t| *t > 0)
            .ok_or_else(|| GatewayError::Malformed("Lighter trade invalid timestamp".into()))?;
        let oid = optional_canonical_id(
            item.get(if side == Side::Buy {
                "bid_id"
            } else {
                "ask_id"
            })
            .or_else(|| first_present_val(Some(item), None, &["order_index", "order_id"])),
            "lighter.trade.oid",
        )?;
        let cid = optional_canonical_id(
            item.get(if side == Side::Buy {
                "bid_client_id"
            } else {
                "ask_client_id"
            })
            .filter(|v| parse_i64_val(Some(v)) != Some(0))
            .or_else(|| {
                first_present_val(Some(item), None, &["client_order_index", "client_order_id"])
            }),
            "lighter.trade.cid",
        )?;
        let fee_status = parse_fee_status(item, &["fee", "taker_fee", "maker_fee"])?;
        fills.push(FillRecord {
            environment: crate::model::DEFAULT_ACCOUNT_ENV.to_string(),
            venue: Venue::Lighter,
            account_id: crate::model::DEFAULT_ACCOUNT_ID.to_string(),
            fill_id,
            client_order_id: cid,
            exchange_order_id: oid,
            pair_id: None,
            symbol: normalize_symbol(&sym_raw),
            side,
            qty,
            price,
            fee_status,
            settle_ts_ms,
            backfill_ts_ms: backfill_ts_ms.max(settle_ts_ms),
        });
    }
    Ok(FillPage {
        has_more,
        fills,
        next_cursor,
        has_missing_fields: false,
    })
}

/// Decodes EntropyHl (Hyperliquid HIP-3 `io:`) `clearinghouseState` + `openOrders`.
pub fn decode_entropy_live_snapshot(
    ch_state: &Value,
    open_orders_raw: &Value,
    expected_user: &str,
    fallback_ts_ms: i64,
) -> Result<LiveAccountSnapshot, GatewayError> {
    let want_user = validate_eth_address(expected_user)?;
    if let Some(u_val) = ch_state.get("user").or_else(|| ch_state.get("account")) {
        if !u_val.is_null() {
            let got = strict_canonical_id(Some(u_val), "entropy.user")?;
            if !got.eq_ignore_ascii_case(&want_user) {
                return Err(GatewayError::BusinessError(format!(
                    "CROSS_ACCOUNT_MISMATCH: entropy user='{got}' expected='{want_user}'"
                )));
            }
        }
    }
    let asset_positions = ch_state
        .get("assetPositions")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            GatewayError::Malformed("Entropy clearinghouseState missing assetPositions".into())
        })?;
    let oo_arr = open_orders_raw
        .as_array()
        .ok_or_else(|| GatewayError::Malformed("Entropy openOrders must be array".into()))?;

    let equity = first_present_val(
        ch_state.get("marginSummary"),
        ch_state.get("crossMarginSummary"),
        &["accountValue"],
    )
    .map(parse_signed_fixed_1e8)
    .transpose()?
    .map(|r| Usd::from_raw(r as i128));
    let margin_used = first_present_val(
        ch_state.get("marginSummary"),
        ch_state.get("crossMarginSummary"),
        &["totalMarginUsed"],
    )
    .map(parse_signed_fixed_1e8)
    .transpose()?
    .map(|r| Usd::from_raw(r as i128));
    let avail = ch_state
        .get("withdrawable")
        .map(parse_signed_fixed_1e8)
        .transpose()?
        .map(|r| Usd::from_raw(r as i128))
        .or_else(|| match (equity, margin_used) {
            (Some(eq), Some(used)) => Some((eq - used).max(Usd::ZERO)),
            (Some(eq), None) => Some(eq),
            _ => None,
        });

    let mut pos_map: FxHashMap<String, SignedQty> = FxHashMap::default();
    let mut entry_map: FxHashMap<String, Option<Price>> = FxHashMap::default();
    for item in asset_positions {
        let pos = item.get("position").unwrap_or(item);
        let coin = pos
            .get("coin")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| GatewayError::Malformed("Entropy position missing coin".into()))?;
        let sym = normalize_symbol(coin);
        let szi_raw = parse_signed_fixed_1e8(
            pos.get("szi")
                .ok_or_else(|| GatewayError::Malformed("Entropy position missing szi".into()))?,
        )?;
        if szi_raw == 0 {
            continue;
        }
        let cur = pos_map.get(&sym).copied().unwrap_or(SignedQty::ZERO);
        pos_map.insert(sym.clone(), cur + SignedQty::from_raw(szi_raw));

        let ep = match pos.get("entryPx") {
            Some(v) if !v.is_null() => Some(
                Price::from_raw(parse_unsigned_fixed_1e8(v)?)
                    .filter(|p| p.is_positive())
                    .ok_or_else(|| GatewayError::Malformed("Entropy invalid entryPx".into()))?,
            ),
            _ => None,
        };
        entry_map.insert(sym, ep);
    }
    let mut positions: Vec<(String, SignedQty)> =
        pos_map.into_iter().filter(|(_, q)| !q.is_zero()).collect();
    positions.sort_by(|a, b| a.0.cmp(&b.0));
    let position_entry_prices = positions
        .iter()
        .map(|(sym, _)| (sym.clone(), entry_map.get(sym).copied().flatten()))
        .collect();

    let mut open_orders = Vec::with_capacity(oo_arr.len());
    for o in oo_arr {
        let oid = strict_canonical_id(o.get("oid").or_else(|| o.get("orderId")), "entropy.oid")?;
        let cid = optional_canonical_id(
            o.get("cloid").or_else(|| o.get("clientOrderId")),
            "entropy.cloid",
        )?;
        let coin = o
            .get("coin")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| GatewayError::Malformed("Entropy openOrder missing coin".into()))?;
        let side = parse_side_val(o.get("side"), None)?;
        let sz = Qty::from_raw(parse_unsigned_fixed_1e8(
            o.get("sz")
                .ok_or_else(|| GatewayError::Malformed("Entropy openOrder missing sz".into()))?,
        )?)
        .filter(|q| q.is_positive())
        .ok_or_else(|| GatewayError::Malformed("Entropy openOrder invalid sz".into()))?;
        open_orders.push(SnapshotOpenOrder {
            exchange_order_id: oid,
            client_order_id: cid,
            symbol: normalize_symbol(coin),
            side,
            remaining_qty: sz,
        });
    }
    validate_open_orders_strict(&open_orders)?;

    let ts_ms = parse_i64_val(first_present_val(
        Some(ch_state),
        None,
        &["time", "timestamp"],
    ))
    .map(normalize_ts_to_ms)
    .filter(|t| *t > 0)
    .unwrap_or(fallback_ts_ms);

    Ok(LiveAccountSnapshot {
        snapshot: AccountSnapshot {
            venue: Venue::EntropyHl,
            account_id: Some(want_user),
            positions,
            open_orders,
            equity_usd: equity,
            available_margin_usd: avail,
            ts_ms,
        },
        position_entry_prices,
        fills_verified_ts_ms: None,
        included_same_ms_fill_ids: None,
    })
}

pub fn decode_entropy_order_status(
    val: &Value,
    req: &OrderQueryRequest,
    expected_user: &str,
    fallback_now_ms: i64,
) -> Result<OrderQueryReceipt, GatewayError> {
    let want_user = validate_eth_address(expected_user)?;
    if let Some(u_val) = val.get("user").or_else(|| val.get("account")) {
        if !u_val.is_null() {
            let got = strict_canonical_id(Some(u_val), "entropy.orderStatus.user")?;
            if !got.eq_ignore_ascii_case(&want_user) {
                return Err(GatewayError::BusinessError(format!(
                    "CROSS_ACCOUNT_MISMATCH: entropy orderStatus user='{got}'"
                )));
            }
        }
    }
    let top = val.get("status").and_then(Value::as_str).unwrap_or("");
    if top == "unknownOid" {
        return Ok(OrderQueryReceipt::NotFound);
    }
    if top != "order" {
        return Err(GatewayError::Malformed(format!(
            "unexpected Entropy orderStatus '{top}'"
        )));
    }
    let wrap = val
        .get("order")
        .ok_or_else(|| GatewayError::Malformed("Entropy missing order wrapper".into()))?;
    let inner = wrap
        .get("order")
        .ok_or_else(|| GatewayError::Malformed("Entropy missing inner order".into()))?;
    let oid = strict_canonical_id(inner.get("oid").or_else(|| inner.get("orderId")), "entropy.oid")?;
    let cid = optional_canonical_id(
        inner.get("cloid").or_else(|| inner.get("clientOrderId")),
        "entropy.cloid",
    )?;
    verify_consistent_order_binding(req, &oid, cid.as_deref())?;
    let resolved_cid = cid.unwrap_or_else(|| req.client_order_id.clone());
    let orig_sz = parse_unsigned_fixed_1e8(
        inner
            .get("origSz")
            .ok_or_else(|| GatewayError::Malformed("Entropy missing origSz".into()))?,
    )?;
    let rem_sz = parse_unsigned_fixed_1e8(
        inner
            .get("sz")
            .ok_or_else(|| GatewayError::Malformed("Entropy missing sz".into()))?,
    )?;
    if rem_sz > orig_sz {
        return Err(GatewayError::Malformed("Entropy sz > origSz".into()));
    }
    let cum_filled_qty = Qty::from_raw(orig_sz - rem_sz)
        .ok_or_else(|| GatewayError::Malformed("Entropy invalid filled qty".into()))?;
    let avg_fill_px = if cum_filled_qty.is_positive() {
        let px_val = inner
            .get("avgPx")
            .or_else(|| inner.get("limitPx"))
            .ok_or_else(|| GatewayError::Malformed("Entropy missing avgPx/limitPx".into()))?;
        Price::from_raw(parse_unsigned_fixed_1e8(px_val)?)
            .filter(|p| p.is_positive())
            .ok_or_else(|| GatewayError::Malformed("Entropy invalid avgPx".into()))?
    } else {
        Price::ZERO
    };
    let st_raw = wrap
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let status = match st_raw.as_str() {
        "filled" => {
            if !cum_filled_qty.is_positive() {
                return Err(GatewayError::Malformed(
                    "Entropy filled with zero filled qty".into(),
                ));
            }
            OrderStatus::Filled
        }
        "open" | "triggered" => {
            if cum_filled_qty.is_positive() {
                OrderStatus::PartiallyFilled
            } else {
                OrderStatus::Resting
            }
        }
        s if s.contains("cancel") => OrderStatus::Cancelled,
        s if s.contains("reject") => OrderStatus::Rejected,
        s if s.contains("expired") => OrderStatus::Expired,
        _ => OrderStatus::Unknown,
    };
    let (ts_ms, ts_precision) = parse_i64_val(first_present_val(
        Some(wrap),
        None,
        &["statusTimestamp", "timestamp"],
    ))
    .and_then(normalize_ts_with_precision)
    .unwrap_or((fallback_now_ms, TimestampPrecision::Milliseconds));

    Ok(OrderQueryReceipt::Found(OrderReport {
        venue: Venue::EntropyHl,
        client_order_id: resolved_cid,
        exchange_order_id: Some(oid),
        status,
        cum_filled_qty,
        avg_fill_px,
        fee_status: if cum_filled_qty.is_positive() {
            FeeStatus::Missing
        } else {
            FeeStatus::ConfirmedZero
        },
        ts_ms,
        ts_precision,
        reason: None,
    }))
}

pub fn decode_entropy_fills_page(
    raw: &Value,
    expected_user: &str,
    backfill_ts_ms: i64,
) -> Result<FillPage, GatewayError> {
    let want_user = validate_eth_address(expected_user)?;
    if let Some(u_val) = raw.get("user").or_else(|| raw.get("account")) {
        if !u_val.is_null() {
            let got = strict_canonical_id(Some(u_val), "entropy.fills.user")?;
            if !got.eq_ignore_ascii_case(&want_user) {
                return Err(GatewayError::BusinessError(format!(
                    "CROSS_ACCOUNT_MISMATCH: entropy fills user='{got}'"
                )));
            }
        }
    }
    let arr = raw
        .get("fills")
        .or_else(|| raw.get("data"))
        .and_then(Value::as_array)
        .or_else(|| raw.as_array())
        .ok_or_else(|| GatewayError::Malformed("Entropy fills missing array".into()))?;
    let (has_more, next_cursor) = fill_boundary(
        raw.get("has_more").or_else(|| raw.get("hasMore")),
        raw.get("next_cursor").or_else(|| raw.get("nextCursor")),
        "entropy.fills.nextCursor",
    )?;
    if has_more && arr.is_empty() {
        return Err(GatewayError::Malformed(
            "Entropy fills hasMore=true with empty array".into(),
        ));
    }
    let mut fills = Vec::with_capacity(arr.len());
    for item in arr {
        // Spot dust conversions use the sentinel tid=0 across unrelated orders.
        // Preserve them with their actual order and event identity.
        let fill_id = if parse_i64_val(item.get("tid")) == Some(0)
            && item.get("dir").and_then(Value::as_str) == Some("Spot Dust Conversion")
        {
            let oid = strict_canonical_id(item.get("oid"), "entropy.dust.oid")?;
            let ts = strict_canonical_id(item.get("time"), "entropy.dust.time")?;
            let asset = strict_canonical_id(item.get("coin"), "entropy.dust.coin")?;
            format!("dust:{oid}:{ts}:{asset}")
        } else {
            strict_canonical_id(
                first_present_val(Some(item), None, &["tid", "hash", "fillId", "id"]),
                "entropy.fill_id",
            )?
        };
        let coin = item
            .get("coin")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| GatewayError::Malformed("Entropy fill missing coin".into()))?;
        let side = parse_side_val(item.get("side"), None)?;
        let qty = Qty::from_raw(parse_unsigned_fixed_1e8(
            item.get("sz")
                .or_else(|| item.get("size"))
                .ok_or_else(|| GatewayError::Malformed("Entropy fill missing sz".into()))?,
        )?)
        .filter(|q| q.is_positive())
        .ok_or_else(|| GatewayError::Malformed("Entropy fill invalid sz".into()))?;
        let price = Price::from_raw(parse_unsigned_fixed_1e8(
            item.get("px")
                .or_else(|| item.get("price"))
                .ok_or_else(|| GatewayError::Malformed("Entropy fill missing px".into()))?,
        )?)
        .filter(|p| p.is_positive())
        .ok_or_else(|| GatewayError::Malformed("Entropy fill invalid px".into()))?;
        let settle_ts_ms = parse_i64_val(item.get("time").or_else(|| item.get("timestamp")))
            .map(normalize_ts_to_ms)
            .filter(|t| *t > 0)
            .ok_or_else(|| GatewayError::Malformed("Entropy fill invalid time".into()))?;
        let oid = optional_canonical_id(
            item.get("oid").or_else(|| item.get("orderId")),
            "entropy.fill.oid",
        )?;
        let cid = optional_canonical_id(
            item.get("cloid").or_else(|| item.get("clientOrderId")),
            "entropy.fill.cid",
        )?;
        let fee_status = parse_fee_status(item, &["fee", "builderFee"])?;
        fills.push(FillRecord {
            environment: crate::model::DEFAULT_ACCOUNT_ENV.to_string(),
            venue: Venue::EntropyHl,
            account_id: crate::model::DEFAULT_ACCOUNT_ID.to_string(),
            fill_id,
            client_order_id: cid,
            exchange_order_id: oid,
            pair_id: None,
            symbol: normalize_symbol(coin),
            side,
            qty,
            price,
            fee_status,
            settle_ts_ms,
            backfill_ts_ms: backfill_ts_ms.max(settle_ts_ms),
        });
    }
    Ok(FillPage {
        has_more,
        fills,
        next_cursor,
        has_missing_fields: false,
    })
}

pub(crate) fn check_ondo_envelope(raw: &Value, expected_account: &str) -> Result<(), GatewayError> {
    if raw.get("success") == Some(&Value::Bool(false))
        || raw.get("error").is_some_and(|v| !v.is_null())
    {
        return Err(GatewayError::BusinessError(format!(
            "Ondo business error: {raw}"
        )));
    }
    if let Some(c) = raw.get("code") {
        let bad = c
            .as_i64()
            .map(|n| n != 0 && n != 200)
            .or_else(|| c.as_str().map(|s| !s.is_empty() && s != "0" && s != "200"))
            .unwrap_or(false);
        if bad {
            return Err(GatewayError::BusinessError(format!(
                "Ondo business code error: {raw}"
            )));
        }
    }
    for container in [Some(raw), raw.get("result")] {
        if let Some(obj) = container {
            if let Some(acct_val) = obj
                .get("accountId")
                .or_else(|| obj.get("account_id"))
                .or_else(|| obj.get("keyId"))
            {
                if !acct_val.is_null() {
                    let acct = strict_canonical_id(Some(acct_val), "ondo.accountId")?;
                    if acct != expected_account {
                        return Err(GatewayError::BusinessError(format!(
                            "CROSS_ACCOUNT_MISMATCH: ondo account='{acct}' expected='{expected_account}'"
                        )));
                    }
                }
            }
        }
    }
    Ok(())
}

pub fn decode_ondo_live_snapshot(
    acct_raw: &Value,
    pos_raw: &Value,
    oo_raw: &Value,
    expected_account: &str,
    fallback_ts_ms: i64,
) -> Result<LiveAccountSnapshot, GatewayError> {
    check_ondo_envelope(acct_raw, expected_account)?;
    check_ondo_envelope(pos_raw, expected_account)?;
    check_ondo_envelope(oo_raw, expected_account)?;

    let acct_inner = acct_raw.get("result").unwrap_or(acct_raw);
    let equity = first_present_val(
        Some(acct_inner),
        Some(acct_raw),
        &["equity", "totalEquity", "accountValue", "totalBalance"],
    )
    .map(parse_signed_fixed_1e8)
    .transpose()?
    .map(|r| Usd::from_raw(r as i128));
    let avail = first_present_val(
        Some(acct_inner),
        Some(acct_raw),
        &["availableMargin", "availableBalance", "freeCollateral"],
    )
    .map(parse_signed_fixed_1e8)
    .transpose()?
    .map(|r| Usd::from_raw(r as i128));

    let pos_arr = pos_raw
        .get("result")
        .and_then(Value::as_array)
        .or_else(|| pos_raw.pointer("/result/positions").and_then(Value::as_array))
        .ok_or_else(|| GatewayError::Malformed("Ondo missing positions array".into()))?;
    let oo_arr = oo_raw
        .get("result")
        .and_then(Value::as_array)
        .or_else(|| oo_raw.pointer("/result/orders").and_then(Value::as_array))
        .ok_or_else(|| GatewayError::Malformed("Ondo missing open orders array".into()))?;

    let mut pos_map: FxHashMap<String, SignedQty> = FxHashMap::default();
    let mut entry_map: FxHashMap<String, Option<Price>> = FxHashMap::default();
    for p in pos_arr {
        let mkt = p
            .get("market")
            .or_else(|| p.get("symbol"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| GatewayError::Malformed("Ondo position missing market".into()))?;
        let sym = normalize_symbol(mkt);
        let net = p.get("netQuantity").filter(|v| !v.is_null());
        let mut sz_raw = parse_signed_fixed_1e8(
            net.or_else(|| first_present_val(Some(p), None, &["size", "baseSize", "quantity"]))
                .ok_or_else(|| GatewayError::Malformed("Ondo position missing size".into()))?,
        )?;
        if sz_raw == 0 {
            continue;
        }
        let mut short = None;
        for key in ["direction", "side"] {
            if let Some(v) = p.get(key).filter(|v| !v.is_null()) {
                let sign = match v.as_str().unwrap_or("").trim().to_ascii_lowercase().as_str() {
                    "short" | "sell" => true,
                    "long" | "buy" => false,
                    _ => return Err(GatewayError::Malformed("Ondo unknown position direction".into())),
                };
                if short.replace(sign).is_some_and(|prev| prev != sign) {
                    return Err(GatewayError::Malformed("Ondo conflicting position directions".into()));
                }
            }
        }
        if net.is_some() && (short.is_none() || (sz_raw < 0 && short == Some(false))) {
            return Err(GatewayError::Malformed("Ondo missing or inconsistent net direction".into()));
        }
        if let Some(is_short) = short {
            let qty = sz_raw.checked_abs().ok_or_else(|| GatewayError::Malformed("Ondo size overflow".into()))?;
            sz_raw = if is_short { -qty } else { qty };
        }
        let cur = pos_map.get(&sym).copied().unwrap_or(SignedQty::ZERO);
        pos_map.insert(sym.clone(), cur + SignedQty::from_raw(sz_raw));

        let ep = match first_present_val(Some(p), None, &["averageEntryPrice", "entryPrice", "avgEntryPrice"]) {
            Some(v) if !v.is_null() => Some(
                Price::from_raw(parse_unsigned_fixed_1e8(v)?)
                    .filter(|px| px.is_positive())
                    .ok_or_else(|| GatewayError::Malformed("Ondo invalid entryPrice".into()))?,
            ),
            _ => None,
        };
        entry_map.insert(sym, ep);
    }
    let mut positions: Vec<(String, SignedQty)> =
        pos_map.into_iter().filter(|(_, q)| !q.is_zero()).collect();
    positions.sort_by(|a, b| a.0.cmp(&b.0));
    let position_entry_prices = positions
        .iter()
        .map(|(sym, _)| (sym.clone(), entry_map.get(sym).copied().flatten()))
        .collect();

    let mut open_orders = Vec::with_capacity(oo_arr.len());
    for o in oo_arr {
        let oid = strict_canonical_id(
            first_present_val(Some(o), None, &["orderID", "orderId", "id"]),
            "ondo.orderID",
        )?;
        let cid = optional_canonical_id(
            o.get("clientOrderId").or_else(|| o.get("client_order_id")),
            "ondo.clientOrderId",
        )?;
        let mkt = o
            .get("market")
            .or_else(|| o.get("symbol"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| GatewayError::Malformed("Ondo openOrder missing market".into()))?;
        let side = parse_side_val(o.get("side"), None)?;
        let rem_raw = if let Some(r) =
            first_present_val(Some(o), None, &["remainingSize", "remainingBaseSize"])
        {
            parse_unsigned_fixed_1e8(r)?
        } else {
            let orig = parse_unsigned_fixed_1e8(
                first_present_val(Some(o), None, &["size", "baseSize"]).ok_or_else(|| {
                    GatewayError::Malformed("Ondo openOrder missing size".into())
                })?,
            )?;
            let filled = first_present_val(Some(o), None, &["filledSize", "filledBaseSize"])
                .map(parse_unsigned_fixed_1e8)
                .transpose()?
                .unwrap_or(0);
            orig.saturating_sub(filled)
        };
        let rem = Qty::from_raw(rem_raw)
            .filter(|q| q.is_positive())
            .ok_or_else(|| GatewayError::Malformed("Ondo openOrder invalid remaining_qty".into()))?;
        open_orders.push(SnapshotOpenOrder {
            exchange_order_id: oid,
            client_order_id: cid,
            symbol: normalize_symbol(mkt),
            side,
            remaining_qty: rem,
        });
    }
    validate_open_orders_strict(&open_orders)?;

    let ts_ms = parse_i64_val(first_present_val(
        Some(acct_inner),
        Some(acct_raw),
        &["timestamp", "ts"],
    ))
    .map(normalize_ts_to_ms)
    .filter(|t| *t > 0)
    .unwrap_or(fallback_ts_ms);

    Ok(LiveAccountSnapshot {
        snapshot: AccountSnapshot {
            venue: Venue::Ondo,
            account_id: Some(expected_account.to_string()),
            positions,
            open_orders,
            equity_usd: equity,
            available_margin_usd: avail,
            ts_ms,
        },
        position_entry_prices,
        fills_verified_ts_ms: None,
        included_same_ms_fill_ids: None,
    })
}

pub fn decode_ondo_order_receipt(
    raw: &Value,
    req: &OrderQueryRequest,
    expected_account: &str,
    fallback_now_ms: i64,
) -> Result<OrderQueryReceipt, GatewayError> {
    check_ondo_envelope(raw, expected_account)?;
    let inner = raw.get("result").unwrap_or(raw);
    let oid = strict_canonical_id(
        first_present_val(Some(inner), None, &["orderID", "orderId", "id"]),
        "ondo.orderID",
    )?;
    let cid = optional_canonical_id(
        inner
            .get("clientOrderId")
            .or_else(|| inner.get("client_order_id")),
        "ondo.clientOrderId",
    )?;
    verify_consistent_order_binding(req, &oid, cid.as_deref())?;
    let resolved_cid = cid.unwrap_or_else(|| req.client_order_id.clone());
    let filled_raw = first_present_val(
        Some(inner),
        None,
        &["filledSize", "filledBaseSize", "filledQuantity"],
    )
    .map(parse_unsigned_fixed_1e8)
    .transpose()?
    .unwrap_or(0);
    let cum_filled_qty = Qty::from_raw(filled_raw)
        .ok_or_else(|| GatewayError::Malformed("Ondo invalid filledSize".into()))?;
    let avg_fill_px = if cum_filled_qty.is_positive() {
        let px_val = first_present_val(
            Some(inner),
            None,
            &["avgFillPrice", "averagePrice", "avgPrice", "price"],
        )
        .ok_or_else(|| GatewayError::Malformed("Ondo filled order missing avgFillPrice".into()))?;
        Price::from_raw(parse_unsigned_fixed_1e8(px_val)?)
            .filter(|p| p.is_positive())
            .ok_or_else(|| GatewayError::Malformed("Ondo invalid avgFillPrice".into()))?
    } else {
        Price::ZERO
    };
    let st_raw = inner
        .get("status")
        .or_else(|| inner.get("state"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let status = match st_raw.as_str() {
        "filled" | "fully_filled" => {
            if !cum_filled_qty.is_positive() {
                return Err(GatewayError::Malformed(
                    "Ondo filled with zero filledSize".into(),
                ));
            }
            OrderStatus::Filled
        }
        "pending_cancel" | "cancelling" | "canceling" => OrderStatus::PendingCancel,
        s if s.contains("cancel") => OrderStatus::Cancelled,
        s if s.contains("expired") => OrderStatus::Expired,
        s if s.contains("reject") || s.contains("fail") => OrderStatus::Rejected,
        "partially_filled" | "partial" => OrderStatus::PartiallyFilled,
        "open" | "new" | "active" | "resting" => {
            if cum_filled_qty.is_positive() {
                OrderStatus::PartiallyFilled
            } else {
                OrderStatus::Resting
            }
        }
        _ => OrderStatus::Unknown,
    };
    let fee_status = parse_fee_status(inner, &["fee", "totalFee"])?;
    let (ts_ms, ts_precision) = parse_i64_val(first_present_val(
        Some(inner),
        None,
        &["updatedAt", "timestamp", "createdAt"],
    ))
    .and_then(normalize_ts_with_precision)
    .unwrap_or((fallback_now_ms, TimestampPrecision::Milliseconds));
    Ok(OrderQueryReceipt::Found(OrderReport {
        venue: Venue::Ondo,
        client_order_id: resolved_cid,
        exchange_order_id: Some(oid),
        status,
        cum_filled_qty,
        avg_fill_px,
        fee_status,
        ts_ms,
        ts_precision,
        reason: None,
    }))
}

pub fn decode_ondo_fills_page(
    raw: &Value,
    expected_account: &str,
    backfill_ts_ms: i64,
) -> Result<FillPage, GatewayError> {
    check_ondo_envelope(raw, expected_account)?;
    let arr = raw
        .get("result")
        .and_then(Value::as_array)
        .or_else(|| raw.pointer("/result/fills").and_then(Value::as_array))
        .ok_or_else(|| GatewayError::Malformed("Ondo fills missing result array".into()))?;
    let has_more = raw
        .pointer("/result/hasMore")
        .or_else(|| raw.get("hasMore"))
        .or_else(|| raw.get("has_more"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let next_cursor = strict_canonical_id(
        raw.pointer("/result/nextCursor")
            .or_else(|| raw.get("nextCursor"))
            .or_else(|| raw.get("next_cursor")),
        "ondo.fills.nextCursor",
    )?;
    if has_more && arr.is_empty() {
        return Err(GatewayError::Malformed(
            "Ondo fills hasMore=true with empty result".into(),
        ));
    }
    let mut fills = Vec::with_capacity(arr.len());
    for item in arr {
        let fill_id = strict_canonical_id(
            first_present_val(Some(item), None, &["fillID", "fillId", "tradeId", "id"]),
            "ondo.fill_id",
        )?;
        let mkt = item
            .get("market")
            .or_else(|| item.get("symbol"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| GatewayError::Malformed("Ondo fill missing market".into()))?;
        let side = parse_side_val(item.get("side"), None)?;
        let qty = Qty::from_raw(parse_unsigned_fixed_1e8(
            first_present_val(Some(item), None, &["size", "baseSize", "qty"])
                .ok_or_else(|| GatewayError::Malformed("Ondo fill missing size".into()))?,
        )?)
        .filter(|q| q.is_positive())
        .ok_or_else(|| GatewayError::Malformed("Ondo fill invalid size".into()))?;
        let price = Price::from_raw(parse_unsigned_fixed_1e8(
            first_present_val(Some(item), None, &["price", "fillPrice"])
                .ok_or_else(|| GatewayError::Malformed("Ondo fill missing price".into()))?,
        )?)
        .filter(|p| p.is_positive())
        .ok_or_else(|| GatewayError::Malformed("Ondo fill invalid price".into()))?;
        let settle_ts_ms = parse_i64_val(first_present_val(
            Some(item),
            None,
            &["timestamp", "time", "executedAt"],
        ))
        .map(normalize_ts_to_ms)
        .filter(|t| *t > 0)
        .ok_or_else(|| GatewayError::Malformed("Ondo fill invalid timestamp".into()))?;
        let oid = optional_canonical_id(
            item.get("orderID").or_else(|| item.get("orderId")),
            "ondo.fill.oid",
        )?;
        let cid = optional_canonical_id(
            item.get("clientOrderId")
                .or_else(|| item.get("client_order_id")),
            "ondo.fill.cid",
        )?;
        let fee_status = parse_fee_status(item, &["fee", "totalFee"])?;
        fills.push(FillRecord {
            environment: crate::model::DEFAULT_ACCOUNT_ENV.to_string(),
            venue: Venue::Ondo,
            account_id: crate::model::DEFAULT_ACCOUNT_ID.to_string(),
            fill_id,
            client_order_id: cid,
            exchange_order_id: oid,
            pair_id: None,
            symbol: normalize_symbol(mkt),
            side,
            qty,
            price,
            fee_status,
            settle_ts_ms,
            backfill_ts_ms: backfill_ts_ms.max(settle_ts_ms),
        });
    }
    Ok(FillPage {
        has_more,
        fills,
        next_cursor: Some(next_cursor),
        has_missing_fields: false,
    })
}

fn first_present_val<'a>(
    primary: Option<&'a Value>,
    secondary: Option<&'a Value>,
    keys: &[&str],
) -> Option<&'a Value> {
    for k in keys {
        if let Some(v) = primary.and_then(|m| m.get(*k)) {
            if !v.is_null() {
                return Some(v);
            }
        }
        if let Some(v) = secondary.and_then(|m| m.get(*k)) {
            if !v.is_null() {
                return Some(v);
            }
        }
    }
    None
}

// ============================================================================
// 5. Loopback Read-Only HTTP/1.1 Client & Strictly Read-Only VenueGateway
// ============================================================================

pub(crate) struct RawHttpResponse {
    pub(crate) status: u16,
    pub(crate) headers: FxHashMap<String, String>,
    pub(crate) body: Vec<u8>,
}

pub(crate) fn http_request(
    use_tls: bool,
    host: &str,
    port: u16,
    method: &str,
    path_with_query: &str,
    headers: &[(String, String)],
    body: Option<&[u8]>,
    timeout: Duration,
) -> Result<RawHttpResponse, GatewayError> {
    if !use_tls {
        return loopback_http_request(host, port, method, path_with_query, headers, body, timeout);
    }
    #[cfg(not(feature = "live-gateway"))]
    {
        let _ = (host, port, method, path_with_query, headers, body, timeout);
        Err(GatewayError::Transport(
            "TLS transport requires `--features live-gateway`".into(),
        ))
    }
    #[cfg(feature = "live-gateway")]
    {
        tls_http_request(host, port, method, path_with_query, headers, body, timeout)
    }
}

#[cfg(feature = "live-gateway")]
fn tls_http_request(
    host: &str,
    port: u16,
    method: &str,
    path_with_query: &str,
    headers: &[(String, String)],
    body: Option<&[u8]>,
    timeout: Duration,
) -> Result<RawHttpResponse, GatewayError> {
    use std::sync::OnceLock;
    static CLIENT: OnceLock<Result<reqwest::blocking::Client, String>> = OnceLock::new();
    let client = CLIENT
        .get_or_init(|| {
            reqwest::blocking::Client::builder()
                .pool_max_idle_per_host(8)
                .connect_timeout(Duration::from_secs(5))
                .build()
                .map_err(|e| format!("init rustls blocking http client: {e}"))
        })
        .as_ref()
        .map_err(|e| GatewayError::Transport(e.clone()))?;

    let url = if port == 443 {
        format!("https://{host}{path_with_query}")
    } else {
        format!("https://{host}:{port}{path_with_query}")
    };
    let req_method = reqwest::Method::from_bytes(method.as_bytes())
        .map_err(|e| GatewayError::Malformed(format!("invalid HTTP method '{method}': {e}")))?;
    let mut builder = client.request(req_method, &url).timeout(timeout);
    let mut has_ua = false;
    let mut has_accept = false;
    for (k, v) in headers {
        if k.eq_ignore_ascii_case("user-agent") {
            has_ua = true;
        }
        if k.eq_ignore_ascii_case("accept") {
            has_accept = true;
        }
        builder = builder.header(k.as_str(), v.as_str());
    }
    if !has_ua {
        builder = builder.header("User-Agent", "monsoonquant-trading-core/1.0");
    }
    if !has_accept {
        builder = builder.header("Accept", "application/json");
    }
    if let Some(b) = body {
        builder = builder.body(b.to_vec());
    }
    let resp = builder.send().map_err(|e| {
        if e.is_timeout() {
            GatewayError::TimeoutUnknown(format!("https timeout {method} {url}: {e}"))
        } else {
            GatewayError::Transport(format!("https transport {method} {url}: {e}"))
        }
    })?;
    let status = resp.status().as_u16();
    let mut resp_headers = FxHashMap::default();
    for (k, v) in resp.headers() {
        if let Ok(vs) = v.to_str() {
            resp_headers.insert(k.as_str().to_ascii_lowercase(), vs.to_string());
        }
    }
    let mut raw = Vec::new();
    let mut limited = resp.take((MAX_READONLY_HTTP_BYTES + 1) as u64);
    limited.read_to_end(&mut raw).map_err(|e| {
        if e.kind() == std::io::ErrorKind::TimedOut || e.kind() == std::io::ErrorKind::WouldBlock {
            GatewayError::TimeoutUnknown(format!("https read timeout {url}: {e}"))
        } else {
            GatewayError::Transport(format!("https read error {url}: {e}"))
        }
    })?;
    if raw.len() > MAX_READONLY_HTTP_BYTES {
        return Err(GatewayError::Malformed(
            "https response exceeded MAX_READONLY_HTTP_BYTES".into(),
        ));
    }
    Ok(RawHttpResponse {
        status,
        headers: resp_headers,
        body: raw,
    })
}

pub(crate) fn loopback_http_request(
    host: &str,
    port: u16,
    method: &str,
    path_with_query: &str,
    headers: &[(String, String)],
    body: Option<&[u8]>,
    timeout: Duration,
) -> Result<RawHttpResponse, GatewayError> {
    let mut stream = TcpStream::connect((host, port))
        .map_err(|e| GatewayError::Transport(format!("loopback connect {host}:{port}: {e}")))?;
    let _ = stream.set_read_timeout(Some(timeout));
    let _ = stream.set_write_timeout(Some(timeout));

    let body_bytes = body.unwrap_or(&[]);
    let mut req_buf = format!(
        "{method} {path_with_query} HTTP/1.1\r\nHost: {host}:{port}\r\nConnection: close\r\n"
    );
    if body.is_some() {
        req_buf.push_str(&format!("Content-Length: {}\r\n", body_bytes.len()));
    }
    for (k, v) in headers {
        req_buf.push_str(&format!("{k}: {v}\r\n"));
    }
    req_buf.push_str("\r\n");

    stream
        .write_all(req_buf.as_bytes())
        .and_then(|_| stream.write_all(body_bytes))
        .and_then(|_| stream.flush())
        .map_err(|e| GatewayError::Transport(format!("loopback write error: {e}")))?;

    let mut raw = Vec::new();
    let mut buf = [0u8; 8192];
    loop {
        match stream.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                if raw.len() + n > MAX_READONLY_HTTP_BYTES {
                    return Err(GatewayError::Malformed(
                        "loopback http response exceeded max size".into(),
                    ));
                }
                raw.extend_from_slice(&buf[..n]);
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock
                || e.kind() == std::io::ErrorKind::TimedOut =>
            {
                return Err(GatewayError::TimeoutUnknown(format!(
                    "loopback http timeout: {e}"
                )));
            }
            Err(e) => return Err(GatewayError::Transport(format!("loopback read error: {e}"))),
        }
    }

    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| GatewayError::Malformed("malformed HTTP response (missing CRLFCRLF)".into()))?;
    let head_str = std::str::from_utf8(&raw[..split])
        .map_err(|_| GatewayError::Malformed("non-utf8 HTTP headers".into()))?;
    let mut lines = head_str.lines();
    let status_line = lines
        .next()
        .ok_or_else(|| GatewayError::Malformed("missing HTTP status line".into()))?;
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| GatewayError::Malformed(format!("invalid HTTP status line: {status_line}")))?;

    let mut resp_headers = FxHashMap::default();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            resp_headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }
    let body_slice = &raw[split + 4..];
    let decoded_body = if resp_headers
        .get("transfer-encoding")
        .is_some_and(|v| v.to_ascii_lowercase().contains("chunked"))
    {
        decode_chunked_body(body_slice)?
    } else {
        body_slice.to_vec()
    };
    Ok(RawHttpResponse {
        status,
        headers: resp_headers,
        body: decoded_body,
    })
}

fn decode_chunked_body(mut data: &[u8]) -> Result<Vec<u8>, GatewayError> {
    let mut out = Vec::new();
    loop {
        let pos = data
            .windows(2)
            .position(|w| w == b"\r\n")
            .ok_or_else(|| GatewayError::Malformed("truncated chunked size".into()))?;
        let size_str = std::str::from_utf8(&data[..pos])
            .map_err(|_| GatewayError::Malformed("invalid chunk size utf8".into()))?
            .split(';')
            .next()
            .unwrap_or("")
            .trim();
        let sz = usize::from_str_radix(size_str, 16)
            .map_err(|_| GatewayError::Malformed(format!("invalid chunk size '{size_str}'")))?;
        data = &data[pos + 2..];
        if sz == 0 {
            break;
        }
        if data.len() < sz + 2 {
            return Err(GatewayError::Malformed("truncated chunk payload".into()));
        }
        out.extend_from_slice(&data[..sz]);
        data = &data[sz + 2..];
    }
    Ok(out)
}

pub(crate) fn extract_waf_hint(headers: &FxHashMap<String, String>) -> Option<String> {
    let mut hints = Vec::new();
    for key in [
        "x-amzn-waf-action",
        "cf-mitigated",
        "x-cache",
        "allow",
        "server",
    ] {
        if let Some(v) = headers.get(key) {
            if !v.trim().is_empty() {
                hints.push(format!("{key}={}", v.trim()));
            }
        }
    }
    if hints.is_empty() {
        None
    } else {
        Some(hints.join(";"))
    }
}

pub(crate) fn classify_http_json(venue: Venue, resp: RawHttpResponse) -> Result<Value, GatewayError> {
    let body_str = String::from_utf8_lossy(&resp.body).into_owned();
    let parsed_opt = serde_json::from_slice::<Value>(&resp.body).ok();
    let content_type = resp
        .headers
        .get("content-type")
        .map(String::as_str)
        .unwrap_or("unknown");
    match resp.status {
        200..=299 => {
            if resp.body.is_empty() {
                return Err(GatewayError::Malformed(format!(
                    "{venue} empty HTTP {} response body (never treated as flat)",
                    resp.status
                )));
            }
            serde_json::from_slice::<Value>(&resp.body).map_err(|e| {
                GatewayError::Malformed(format!(
                    "{venue} malformed JSON (content_type={content_type}): {e}"
                ))
            })
        }
        401 | 403 => Err(GatewayError::BusinessError(format!(
            "AUTH_FAILED:{venue}:http={}:content_type={content_type}:body={body_str}",
            resp.status
        ))),
        405 => {
            let waf = extract_waf_hint(&resp.headers).unwrap_or_else(|| "none".into());
            let retry_after_ms = parse_rate_limit_retry_after_ms(
                resp.headers.get("retry-after").map(String::as_str),
                parsed_opt.as_ref(),
            );
            let snippet: String = body_str.chars().take(160).collect();
            Err(GatewayError::RateLimited {
                retry_after_ms,
                message: format!(
                    "{venue} http=405 content_type={content_type} waf={waf} body={snippet}"
                ),
            })
        }
        429 => {
            let retry_after_ms = parse_rate_limit_retry_after_ms(
                resp.headers.get("retry-after").map(String::as_str),
                parsed_opt.as_ref(),
            );
            Err(GatewayError::RateLimited {
                retry_after_ms,
                message: format!("{venue} rate limited (http=429): {body_str}"),
            })
        }
        sc => Err(GatewayError::Transport(format!(
            "{venue} http={sc} content_type={content_type} body={body_str}"
        ))),
    }
}

/// Distinct read-only REST endpoint categories tracked independently for diagnostics and backoff.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EndpointKind {
    AccountSnapshot,
    OrderQuery,
    FillsHistory,
    FundingHistory,
}

impl EndpointKind {
    #[inline]
    pub const fn idx(self) -> usize {
        match self {
            EndpointKind::AccountSnapshot => 0,
            EndpointKind::OrderQuery => 1,
            EndpointKind::FillsHistory => 2,
            EndpointKind::FundingHistory => 3,
        }
    }
}

/// Per-endpoint request, status, WAF, concurrency, and backoff telemetry.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EndpointHealthStats {
    pub requests_sent: u64,
    pub requests_skipped_backoff: u64,
    pub successes: u64,
    pub http_405: u64,
    pub http_429: u64,
    pub other_errors: u64,
    pub consecutive_failures: u32,
    pub consecutive_405: u32,
    pub consecutive_429: u32,
    pub backoff_until_ms: i64,
    pub last_status: Option<u16>,
    pub last_content_type: Option<String>,
    pub last_waf_hint: Option<String>,
    pub max_observed_in_flight: usize,
}

struct ConcurrencyLimiter {
    max_in_flight: usize,
    state: Mutex<(usize, usize)>, // (current_in_flight, max_observed_in_flight)
    cvar: Condvar,
}

struct ConcurrencyPermit<'a>(&'a ConcurrencyLimiter);

impl ConcurrencyLimiter {
    fn new(max_in_flight: usize) -> Self {
        Self {
            max_in_flight: max_in_flight.max(1),
            state: Mutex::new((0, 0)),
            cvar: Condvar::new(),
        }
    }

    fn acquire(&self) -> (ConcurrencyPermit<'_>, usize) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        while st.0 >= self.max_in_flight {
            st = self.cvar.wait(st).unwrap_or_else(|e| e.into_inner());
        }
        st.0 += 1;
        if st.0 > st.1 {
            st.1 = st.0;
        }
        (ConcurrencyPermit(self), st.1)
    }
}

impl Drop for ConcurrencyPermit<'_> {
    fn drop(&mut self) {
        let mut st = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
        st.0 = st.0.saturating_sub(1);
        self.0.cvar.notify_one();
    }
}

/// Deterministic jitter in `[0, base / 4]` derived from venue, endpoint, attempt, and timestamp.
fn deterministic_backoff_jitter_ms(
    venue: Venue,
    endpoint: EndpointKind,
    attempt: u32,
    now_ms: i64,
    base_wait_ms: i64,
) -> i64 {
    if base_wait_ms <= 0 {
        return 0;
    }
    let mut h: u64 = 0xcbf29ce484222325;
    for b in [
        venue.idx() as u8,
        endpoint.idx() as u8,
        (attempt & 0xff) as u8,
        ((attempt >> 8) & 0xff) as u8,
    ]
    .into_iter()
    .chain(now_ms.to_le_bytes())
    {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    let max_jitter = (base_wait_ms / 4).max(1) as u64;
    (h % (max_jitter + 1)) as i64
}

/// Strictly read-only real-protocol gateway over loopback HTTP/1.1 for all 4 enabled venues.
///
/// Write methods (`place_order`, `cancel_order`) ALWAYS fail closed with
/// `READ_ONLY_GATEWAY_WRITE_FORBIDDEN` so read-only reconciliation credentials/channels can
/// never accidentally submit orders or cancels.
pub struct ReadOnlyVenueGateway {
    host: String,
    port: u16,
    base_path: String,
    use_tls: bool,
    creds: ReadOnlyCredentials,
    lighter_auth_provider: Option<std::sync::Arc<dyn LighterAuthTokenProvider>>,
    lighter_market_symbols: RwLock<FxHashMap<String, String>>,
    endpoint_health: Mutex<[EndpointHealthStats; 4]>,
    concurrency: ConcurrencyLimiter,
    backoff_base_ms: i64,
    backoff_max_ms: i64,
    timeout: Duration,
    clock_ms: AtomicI64,
    nonce_seq: AtomicU64,
}

impl ReadOnlyVenueGateway {
    pub fn new(
        rest_url: &str,
        creds: ReadOnlyCredentials,
        policy: ReadOnlyEndpointPolicy,
        timeout: Duration,
        initial_now_ms: i64,
    ) -> Result<Self, GatewayError> {
        creds.validate()?;
        let (host, port, base_path, use_tls) = policy.parse_endpoint(rest_url)?;
        Ok(Self {
            host,
            port,
            base_path,
            use_tls,
            creds,
            lighter_auth_provider: None,
            lighter_market_symbols: RwLock::new(FxHashMap::default()),
            endpoint_health: Mutex::new(std::array::from_fn(|_| EndpointHealthStats::default())),
            concurrency: ConcurrencyLimiter::new(2),
            backoff_base_ms: 2_000,
            backoff_max_ms: 60_000,
            timeout,
            clock_ms: AtomicI64::new(initial_now_ms),
            nonce_seq: AtomicU64::new(1),
        })
    }

    /// Configure per-venue maximum concurrent HTTP requests (default: 2).
    pub fn with_max_concurrency(mut self, max_in_flight: usize) -> Self {
        self.concurrency = ConcurrencyLimiter::new(max_in_flight);
        self
    }

    /// Configure sustained 405/429 exponential backoff bounds `(base_ms, max_probe_ms)`.
    pub fn with_endpoint_backoff(mut self, base_ms: i64, max_ms: i64) -> Self {
        self.backoff_base_ms = base_ms.max(50);
        self.backoff_max_ms = max_ms.max(self.backoff_base_ms);
        self
    }

    /// Seed Lighter `market_id -> canonical symbol` mappings (used for `/api/v1/positionFunding`).
    pub fn with_lighter_market_symbols(self, map: FxHashMap<String, String>) -> Self {
        if let Ok(mut guard) = self.lighter_market_symbols.write() {
            for (mid, sym) in map {
                guard.insert(mid, normalize_symbol(&sym));
            }
        }
        self
    }

    /// Register or update Lighter `market_id -> canonical symbol` mappings at runtime.
    pub fn register_lighter_market_symbols(&self, map: &FxHashMap<String, String>) {
        if let Ok(mut guard) = self.lighter_market_symbols.write() {
            for (mid, sym) in map {
                guard.insert(mid.clone(), normalize_symbol(sym));
            }
        }
    }

    /// Inspect per-endpoint health, 405/429 counters, WAF hints, and backoff state.
    pub fn endpoint_stat(&self, endpoint: EndpointKind) -> EndpointHealthStats {
        let guard = self
            .endpoint_health
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        guard[endpoint.idx()].clone()
    }

    /// Attach a dynamic Lighter auth-token provider (e.g. `RealLighterFfiSigner` using
    /// `CreateAuthToken` FFI on mainnet).
    pub fn with_lighter_auth_token_provider(
        mut self,
        provider: std::sync::Arc<dyn LighterAuthTokenProvider>,
    ) -> Self {
        self.lighter_auth_provider = Some(provider);
        self
    }

    fn execute_json_endpoint<F>(&self, endpoint: EndpointKind, call: F) -> Result<Value, GatewayError>
    where
        F: FnOnce() -> Result<RawHttpResponse, GatewayError>,
    {
        let (_permit, max_seen) = self.concurrency.acquire();
        let now = self.now_ms();
        {
            let mut guard = self
                .endpoint_health
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            // Lighter WAF can affect all authenticated reads. Recheck after acquiring
            // the permit so a queued request also observes the previous response.
            let until = if self.venue() == Venue::Lighter {
                guard.iter().map(|s| s.backoff_until_ms).max().unwrap_or(0)
            } else {
                guard[endpoint.idx()].backoff_until_ms
            };
            let st = &mut guard[endpoint.idx()];
            if now < until {
                st.requests_skipped_backoff = st.requests_skipped_backoff.saturating_add(1);
                let rem = until.saturating_sub(now);
                return Err(GatewayError::RateLimited {
                    retry_after_ms: Some(rem),
                    message: format!(
                        "{} endpoint={endpoint:?} backed_off_until={} remaining_ms={rem} consecutive_405={} consecutive_429={}",
                        self.venue(),
                        until,
                        st.consecutive_405,
                        st.consecutive_429
                    ),
                });
            }
        }

        {
            let mut guard = self
                .endpoint_health
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let st = &mut guard[endpoint.idx()];
            st.requests_sent = st.requests_sent.saturating_add(1);
            if max_seen > st.max_observed_in_flight {
                st.max_observed_in_flight = max_seen;
            }
        }

        let resp = match call() {
            Ok(r) => r,
            Err(e) => {
                let mut guard = self
                    .endpoint_health
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                let st = &mut guard[endpoint.idx()];
                st.other_errors = st.other_errors.saturating_add(1);
                st.consecutive_failures = st.consecutive_failures.saturating_add(1);
                return Err(e);
            }
        };

        let status = resp.status;
        let content_type = resp.headers.get("content-type").cloned();
        let waf_hint = extract_waf_hint(&resp.headers);
        let classified = classify_http_json(self.venue(), resp);
        let mut guard = self
            .endpoint_health
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let st = &mut guard[endpoint.idx()];
        st.last_status = Some(status);
        st.last_content_type = content_type;
        st.last_waf_hint = waf_hint;

        match &classified {
            Ok(_) => {
                st.successes = st.successes.saturating_add(1);
                st.consecutive_failures = 0;
                st.consecutive_405 = 0;
                st.consecutive_429 = 0;
                st.backoff_until_ms = 0;
            }
            Err(GatewayError::RateLimited { retry_after_ms, .. }) => {
                st.consecutive_failures = st.consecutive_failures.saturating_add(1);
                let attempt = if status == 405 {
                    st.http_405 = st.http_405.saturating_add(1);
                    st.consecutive_405 = st.consecutive_405.saturating_add(1);
                    st.consecutive_405
                } else {
                    st.http_429 = st.http_429.saturating_add(1);
                    st.consecutive_429 = st.consecutive_429.saturating_add(1);
                    st.consecutive_429
                };
                let exp = 1i64.checked_shl(attempt.saturating_sub(1).min(8)).unwrap_or(256);
                let base_wait = self
                    .backoff_base_ms
                    .saturating_mul(exp)
                    .min(self.backoff_max_ms);
                let honored = match *retry_after_ms {
                    Some(h) if h > base_wait => h.min(self.backoff_max_ms),
                    _ => base_wait,
                };
                let jitter =
                    deterministic_backoff_jitter_ms(self.venue(), endpoint, attempt, now, honored);
                let wait = honored.saturating_add(jitter).min(self.backoff_max_ms);
                let wait = wait.max(retry_after_ms.unwrap_or(0));
                st.backoff_until_ms = self.now_ms().max(now).saturating_add(wait);
            }
            Err(_) => {
                st.other_errors = st.other_errors.saturating_add(1);
                st.consecutive_failures = st.consecutive_failures.saturating_add(1);
            }
        }
        classified
    }

    pub fn set_clock_ms(&self, now_ms: i64) {
        self.clock_ms.store(now_ms, Ordering::SeqCst);
    }

    fn now_ms(&self) -> i64 {
        let c = self.clock_ms.load(Ordering::SeqCst);
        if c > 0 {
            c
        } else {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as i64)
                .unwrap_or(1)
        }
    }

    fn full_path(&self, suffix: &str) -> String {
        if self.base_path.is_empty() {
            suffix.to_string()
        } else {
            format!("{}{suffix}", self.base_path)
        }
    }

    fn bulk_post(&self, endpoint: EndpointKind, payload: &Value) -> Result<Value, GatewayError> {
        let ReadOnlyCredentials::Bulk {
            account_pubkey,
            readonly_hmac_secret,
        } = &self.creds
        else {
            unreachable!()
        };
        let body = serde_json::to_vec(payload)
            .map_err(|e| GatewayError::Malformed(format!("marshal bulk payload: {e}")))?;
        let ts = self.now_ms();
        let nonce = self.nonce_seq.fetch_add(1, Ordering::SeqCst).to_string();
        let sig = sign_bulk_readonly_hmac(readonly_hmac_secret, account_pubkey, ts, &nonce, &body);
        let headers = vec![
            ("Content-Type".into(), "application/json".into()),
            ("X-BULK-PUBKEY".into(), account_pubkey.clone()),
            ("X-BULK-TIMESTAMP".into(), ts.to_string()),
            ("X-BULK-NONCE".into(), nonce),
            ("X-BULK-SIGNATURE".into(), sig),
        ];
        self.execute_json_endpoint(endpoint, || {
            http_request(
                self.use_tls,
                &self.host,
                self.port,
                "POST",
                &self.full_path("/api/v1/account"),
                &headers,
                Some(&body),
                self.timeout,
            )
        })
    }

    fn lighter_get(
        &self,
        endpoint: EndpointKind,
        path: &str,
        query: &str,
        authed: bool,
    ) -> Result<Value, GatewayError> {
        let ReadOnlyCredentials::Lighter {
            account_index,
            api_key_index,
            token_secret,
            token_ttl_sec,
            ..
        } = &self.creds
        else {
            unreachable!()
        };
        let mut headers = Vec::new();
        let full_query = if authed {
            let deadline = (self.now_ms() / 1000) + (*token_ttl_sec).max(60);
            let tok = if let Some(ref provider) = self.lighter_auth_provider {
                provider.create_auth_token(deadline)?
            } else {
                sign_lighter_readonly_token(token_secret, deadline, *account_index, *api_key_index)
            };
            headers.push(("Authorization".into(), tok.clone()));
            if query.is_empty() {
                format!("auth={tok}")
            } else {
                format!("{query}&auth={tok}")
            }
        } else {
            query.to_string()
        };
        let target = format!("{}?{full_query}", self.full_path(path));
        self.execute_json_endpoint(endpoint, || {
            http_request(
                self.use_tls,
                &self.host,
                self.port,
                "GET",
                &target,
                &headers,
                None,
                self.timeout,
            )
        })
    }

    fn entropy_post_info(
        &self,
        endpoint: EndpointKind,
        payload: &Value,
    ) -> Result<Value, GatewayError> {
        let ReadOnlyCredentials::EntropyHl {
            user_address,
            attest_secret,
            ..
        } = &self.creds
        else {
            unreachable!()
        };
        let body = serde_json::to_vec(payload)
            .map_err(|e| GatewayError::Malformed(format!("marshal entropy payload: {e}")))?;
        let mut headers = vec![("Content-Type".into(), "application/json".into())];
        if let Some(ref sec) = attest_secret {
            let ts = self.now_ms();
            let digest = sign_entropy_readonly_header(user_address, ts, &body, sec);
            headers.push(("X-HL-READONLY-USER".into(), user_address.to_ascii_lowercase()));
            headers.push(("X-HL-TIMESTAMP".into(), ts.to_string()));
            headers.push(("X-HL-DIGEST".into(), digest));
        }
        self.execute_json_endpoint(endpoint, || {
            http_request(
                self.use_tls,
                &self.host,
                self.port,
                "POST",
                &self.full_path("/info"),
                &headers,
                Some(&body),
                self.timeout,
            )
        })
    }

    fn ondo_get(&self, path_with_query: &str) -> Result<RawHttpResponse, GatewayError> {
        let ReadOnlyCredentials::Ondo {
            api_key_id,
            api_secret,
            ..
        } = &self.creds
        else {
            unreachable!()
        };
        let ts = self.now_ms();
        let target = self.full_path(path_with_query);
        let sig = sign_ondo_hmac(api_secret, ts, "GET", &target, "");
        let headers = vec![
            ("ONDO-KEY-ID".into(), api_key_id.clone()),
            ("ONDO-TIMESTAMP".into(), ts.to_string()),
            ("ONDO-SIGN".into(), sig),
            ("User-Agent".into(), "fhft-arb5-readonly/1.0".into()),
        ];
        let (_permit, _) = self.concurrency.acquire();
        http_request(
            self.use_tls,
            &self.host,
            self.port,
            "GET",
            &target,
            &headers,
            None,
            self.timeout,
        )
    }

    fn ondo_get_json(&self, endpoint: EndpointKind, path_with_query: &str) -> Result<Value, GatewayError> {
        let ReadOnlyCredentials::Ondo {
            api_key_id,
            api_secret,
            ..
        } = &self.creds
        else {
            unreachable!()
        };
        let ts = self.now_ms();
        let target = self.full_path(path_with_query);
        let sig = sign_ondo_hmac(api_secret, ts, "GET", &target, "");
        let headers = vec![
            ("ONDO-KEY-ID".into(), api_key_id.clone()),
            ("ONDO-TIMESTAMP".into(), ts.to_string()),
            ("ONDO-SIGN".into(), sig),
            ("User-Agent".into(), "fhft-arb5-readonly/1.0".into()),
        ];
        self.execute_json_endpoint(endpoint, || {
            http_request(
                self.use_tls,
                &self.host,
                self.port,
                "GET",
                &target,
                &headers,
                None,
                self.timeout,
            )
        })
    }

    /// Queries a live read-only account snapshot preserving optional position entry costs (`None` if missing).
    pub fn query_live_account_snapshot(&self) -> Result<LiveAccountSnapshot, GatewayError> {
        let now = self.now_ms();
        match &self.creds {
            ReadOnlyCredentials::Bulk { account_pubkey, .. } => {
                let raw = self.bulk_post(
                    EndpointKind::AccountSnapshot,
                    &json!({"type": "fullAccount", "user": account_pubkey}),
                )?;
                decode_bulk_live_snapshot(&raw, account_pubkey, now)
            }
            ReadOnlyCredentials::Lighter {
                account_index,
                account_id_label,
                ..
            } => {
                let acct_raw = self.lighter_get(
                    EndpointKind::AccountSnapshot,
                    "/api/v1/account",
                    &format!("by=index&value={account_index}"),
                    false,
                )?;
                if let Some(pos_arr) = acct_raw.pointer("/accounts/0/positions").and_then(Value::as_array) {
                    if let Ok(mut map) = self.lighter_market_symbols.write() {
                        for p in pos_arr {
                            if let (Some(mid), Some(sym)) = (
                                scalar_id(p.get("market_id")),
                                scalar_id(p.get("symbol")),
                            ) {
                                map.insert(mid, normalize_symbol(&sym));
                            }
                        }
                    }
                }
                let active_raw = self.lighter_get(
                    EndpointKind::AccountSnapshot,
                    "/api/v1/accountActiveOrders",
                    &format!("account_index={account_index}"),
                    true,
                )?;
                decode_lighter_live_snapshot(
                    &acct_raw,
                    &active_raw,
                    *account_index,
                    account_id_label,
                    now,
                )
            }
            ReadOnlyCredentials::EntropyHl {
                user_address,
                hip3_dex,
                ..
            } => {
                let mut ch_req = json!({"type": "clearinghouseState", "user": user_address});
                let mut oo_req = json!({"type": "openOrders", "user": user_address});
                if let Some(ref dex) = hip3_dex {
                    ch_req["dex"] = Value::String(dex.clone());
                    oo_req["dex"] = Value::String(dex.clone());
                }
                let ch_raw = self.entropy_post_info(EndpointKind::AccountSnapshot, &ch_req)?;
                let oo_raw = self.entropy_post_info(EndpointKind::AccountSnapshot, &oo_req)?;
                decode_entropy_live_snapshot(&ch_raw, &oo_raw, user_address, now)
            }
            ReadOnlyCredentials::Ondo {
                account_id_label, ..
            } => {
                let acct_raw = self.ondo_get_json(EndpointKind::AccountSnapshot, "/v1/perps/account")?;
                let pos_raw =
                    self.ondo_get_json(EndpointKind::AccountSnapshot, "/v1/perps/positions")?;
                let oo_raw = self.ondo_get_json(
                    EndpointKind::AccountSnapshot,
                    "/v1/perps/orders?status=open",
                )?;
                decode_ondo_live_snapshot(&acct_raw, &pos_raw, &oo_raw, account_id_label, now)
            }
        }
    }

    /// Collects all fill history pages starting from `after_cursor` with loop detection, broken-chain
    /// checks, cross-page deduplication + fee upgrade, monotonic `fills_verified_ts_ms`, and
    /// exact `included_same_ms_fill_ids` boundary.
    pub fn collect_paginated_fills(
        &self,
        after_cursor: Option<&str>,
        limit: usize,
        max_pages: usize,
    ) -> Result<PaginatedFillsSummary, GatewayError> {
        let limit = if limit == 0 { 100 } else { limit };
        let max_pages = if max_pages == 0 {
            DEFAULT_MAX_FILL_PAGES
        } else {
            max_pages
        };
        let mut seen_cursors: FxHashSet<String> = FxHashSet::default();
        let mut cursor = match after_cursor {
            Some(c) => {
                if !is_canonical_id(c) {
                    return Err(GatewayError::Malformed(format!(
                        "non-canonical initial cursor '{c}'"
                    )));
                }
                seen_cursors.insert(c.to_string());
                Some(c.to_string())
            }
            None => None,
        };

        let mut pages = Vec::new();
        let mut fills = Vec::new();
        let mut fill_idx: FxHashMap<String, usize> = FxHashMap::default();
        let mut duplicate_fills_merged = 0usize;
        let mut verified_ts_ms = 0i64;

        for _ in 0..max_pages {
            let page = self.fetch_fills_page(cursor.as_deref(), limit)?;
            if page.has_missing_fields {
                return Err(GatewayError::Malformed(
                    "fill page flagged has_missing_fields".into(),
                ));
            }
            let next = page
                .next_cursor
                .as_deref()
                .filter(|c| is_canonical_id(c))
                .ok_or_else(|| {
                    GatewayError::Malformed("fill page missing canonical next_cursor".into())
                })?
                .to_string();
            for f in &page.fills {
                if f.settle_ts_ms > verified_ts_ms {
                    verified_ts_ms = f.settle_ts_ms;
                }
                if merge_dedup_fill(&mut fills, &mut fill_idx, f.clone())? {
                    duplicate_fills_merged += 1;
                }
            }
            let has_more = page.has_more;
            pages.push(History {
                after: cursor.clone(),
                page,
            });
            if !has_more {
                if verified_ts_ms == 0 {
                    verified_ts_ms = self.now_ms();
                }
                let included_same_ms_fill_ids = compute_same_ms_fill_ids(&fills, verified_ts_ms);
                return Ok(PaginatedFillsSummary {
                    venue: self.venue(),
                    pages,
                    fills,
                    final_cursor: next,
                    fills_verified_ts_ms: verified_ts_ms,
                    included_same_ms_fill_ids,
                    duplicate_fills_merged,
                });
            }
            if !seen_cursors.insert(next.clone()) {
                return Err(GatewayError::Malformed(format!(
                    "PAGINATION_CURSOR_LOOP: venue={} cursor='{next}'",
                    self.venue()
                )));
            }
            cursor = Some(next);
        }
        Err(GatewayError::Malformed(format!(
            "PAGINATION_MAX_PAGES_EXCEEDED: venue={} max_pages={max_pages}",
            self.venue()
        )))
    }
}

impl VenueGateway for ReadOnlyVenueGateway {
    fn is_simulated(&self) -> bool {
        false
    }

    fn ready(&self) -> bool {
        false
    }

    fn supports_native_reduce_only(&self) -> bool {
        false
    }

    fn advance_sim_clock(&self, now_ms: i64) {
        self.clock_ms.fetch_max(now_ms, Ordering::SeqCst);
    }

    fn venue(&self) -> Venue {
        self.creds.venue()
    }

    fn account_id(&self) -> Option<String> {
        Some(self.creds.account_id())
    }

    fn place_order(&self, _req: &PlaceOrderRequest) -> Result<PlaceOrderReceipt, GatewayError> {
        Err(GatewayError::BusinessError(
            "READ_ONLY_GATEWAY_WRITE_FORBIDDEN: place_order is permanently disabled on read-only gateway".into(),
        ))
    }

    fn cancel_order(&self, _req: &CancelOrderRequest) -> Result<CancelOrderReceipt, GatewayError> {
        Err(GatewayError::BusinessError(
            "READ_ONLY_GATEWAY_WRITE_FORBIDDEN: cancel_order is permanently disabled on read-only gateway".into(),
        ))
    }

    fn query_order(&self, req: &OrderQueryRequest) -> Result<OrderQueryReceipt, GatewayError> {
        if req.venue != self.venue() {
            return Err(GatewayError::Malformed(format!(
                "query_order venue mismatch req={} gw={}",
                req.venue,
                self.venue()
            )));
        }
        let now = self.now_ms();
        match &self.creds {
            ReadOnlyCredentials::Bulk { account_pubkey, .. } => {
                let full_raw = self.bulk_post(
                    EndpointKind::OrderQuery,
                    &json!({"type": "fullAccount", "user": account_pubkey}),
                )?;
                let first =
                    decode_bulk_order_query_receipt(Some(&full_raw), None, req, account_pubkey, now)?;
                if !matches!(first, OrderQueryReceipt::NotFound) {
                    return Ok(first);
                }
                let hist_raw = self.bulk_post(
                    EndpointKind::OrderQuery,
                    &json!({"type": "orderHistory", "user": account_pubkey, "limit": 100}),
                )?;
                let mut result = decode_bulk_order_query_receipt(
                    None, Some(&hist_raw), req, account_pubkey, now)?;
                // The live account read just verified absence. The history timestamp
                // is the event time, not the time of this authenticated observation.
                if self.use_tls {
                    if let OrderQueryReceipt::Found(ref mut r) = result {
                        observe_bulk_cancel(req, r, now);
                    }
                }
                Ok(result)
            }
            ReadOnlyCredentials::Lighter { account_index, .. } => {
                let active_raw = self.lighter_get(
                    EndpointKind::OrderQuery,
                    "/api/v1/accountActiveOrders",
                    &format!("account_index={account_index}"),
                    true,
                )?;
                let first =
                    decode_lighter_order_lookup(&active_raw, req, *account_index, true, now)?;
                if !matches!(first, OrderQueryReceipt::NotFound) {
                    return Ok(first);
                }
                let inactive_raw = self.lighter_get(
                    EndpointKind::OrderQuery,
                    "/api/v1/accountInactiveOrders",
                    &format!("account_index={account_index}&limit=50"),
                    true,
                )?;
                decode_lighter_order_lookup(&inactive_raw, req, *account_index, false, now)
            }
            ReadOnlyCredentials::EntropyHl { user_address, .. } => {
                let oid_val: Value = match req.exchange_order_id.as_deref() {
                    Some(eid) if eid.parse::<u64>().is_ok() => {
                        Value::Number(eid.parse::<u64>().unwrap().into())
                    }
                    Some(eid) if eid.starts_with("0x") => Value::String(eid.to_string()),
                    _ if req.client_order_id.starts_with("0x") => {
                        Value::String(req.client_order_id.clone())
                    }
                    _ => {
                        return Err(GatewayError::Malformed(
                            "Entropy orderStatus requires numeric oid or 0x cloid".into(),
                        ))
                    }
                };
                let raw = self.entropy_post_info(
                    EndpointKind::OrderQuery,
                    &json!({"type": "orderStatus", "user": user_address, "oid": oid_val}),
                )?;
                decode_entropy_order_status(&raw, req, user_address, now)
            }
            ReadOnlyCredentials::Ondo {
                account_id_label, ..
            } => {
                if let Some(ref oid) = req
                    .exchange_order_id
                    .as_ref()
                    .filter(|s| crate::venue_write::is_safe_url_path_segment(s))
                {
                    let resp = self.ondo_get(&format!("/v1/perps/orders/{oid}"))?;
                    if resp.status != 404 {
                        let val = classify_http_json(Venue::Ondo, resp)?;
                        return decode_ondo_order_receipt(&val, req, account_id_label, now);
                    }
                }
                let list_val =
                    self.ondo_get_json(EndpointKind::OrderQuery, "/v1/perps/orders?limit=50")?;
                check_ondo_envelope(&list_val, account_id_label)?;
                let arr = list_val
                    .get("result")
                    .and_then(Value::as_array)
                    .or_else(|| list_val.pointer("/result/orders").and_then(Value::as_array))
                    .ok_or_else(|| GatewayError::Malformed("Ondo orders list missing array".into()))?;
                for o in arr {
                    let oid = scalar_id(first_present_val(
                        Some(o),
                        None,
                        &["orderID", "orderId", "id"],
                    ))
                    .unwrap_or_default();
                    let cid = scalar_id(
                        o.get("clientOrderId")
                            .or_else(|| o.get("client_order_id")),
                    )
                    .unwrap_or_default();
                    if req.exchange_order_id.as_deref() == Some(oid.as_str())
                        || cid == req.client_order_id
                    {
                        return decode_ondo_order_receipt(o, req, account_id_label, now);
                    }
                }
                Ok(OrderQueryReceipt::NotFound)
            }
        }
    }

    fn query_account_snapshot(&self) -> Result<AccountSnapshot, GatewayError> {
        Ok(self.query_live_account_snapshot()?.snapshot)
    }

    /// Read-only live exchange snapshots report account equity including unrealized PnL
    /// (Bulk `fullAccount`, Lighter `account`, EntropyHl `clearinghouseState`, Ondo `/v1/perps/account`).
    fn balance_basis(&self) -> BalanceBasis {
        BalanceBasis::EquityWithUnrealized
    }

    /// Read-only exchange snapshots currently expose aggregate account equity (`equity_usd`)
    /// rather than a separate per-currency breakdown.
    fn balance_reconcile_scope(&self) -> BalanceReconcileScope {
        BalanceReconcileScope::TotalEquityOnly
    }

    fn query_account_snapshot_observed(
        &self,
        request_ts_ms: i64,
    ) -> Result<SnapshotObservation, GatewayError> {
        // A tick can spend hundreds of ms polling other venues before this call.
        // Measure the actual HTTP interval on live endpoints. Keep the simulated
        // clock for replay and never use the exchange timestamp as our clock.
        let wall = || std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64).unwrap_or(0);
        let request_ts_ms = if self.use_tls { wall() } else { request_ts_ms };
        self.advance_sim_clock(request_ts_ms);
        let started = Instant::now();
        let snapshot = self.query_live_account_snapshot()?.snapshot;
        let response_ts_ms = if self.use_tls {
            wall()
        } else {
            request_ts_ms.saturating_add(started.elapsed().as_millis() as i64)
        };
        let exchange_ts_ms = snapshot.ts_ms;
        Ok(SnapshotObservation {
            snapshot,
            request_ts_ms,
            response_ts_ms,
            exchange_ts_ms,
        })
    }

    fn fetch_fills_page(
        &self,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<FillPage, GatewayError> {
        if self.use_tls && matches!(self.venue(), Venue::Bulk | Venue::Lighter) {
            return reverse_history(cursor, |token| self.fetch_history_page(token, limit));
        }
        self.fetch_history_page(cursor, limit)
    }

    fn fetch_funding_settlements_page(
        &self,
        since_ms: i64,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<FundingSettlementPage, GatewayError> {
        match &self.creds {
            ReadOnlyCredentials::Bulk { account_pubkey, .. } => {
                let mut payload = json!({
                    "type": "fundingHistory",
                    "user": account_pubkey,
                    "limit": limit.max(1),
                });
                if let Some(c) = cursor {
                    payload["cursor"] = Value::String(c.to_string());
                }
                let raw = self.bulk_post(EndpointKind::FundingHistory, &payload)?;
                decode_bulk_funding_page(&raw, account_pubkey, since_ms)
            }
            ReadOnlyCredentials::Lighter { account_index, .. } => {
                let start_ts_secs = since_ms.div_euclid(1_000).max(0);
                let mut q = format!(
                    "account_index={account_index}&limit={}&start_timestamp={start_ts_secs}",
                    limit.clamp(1, 100)
                );
                if let Some(c) = cursor {
                    q.push_str("&cursor=");
                    for b in c.bytes() {
                        if b.is_ascii_alphanumeric() || b"-._~".contains(&b) {
                            q.push(b as char);
                        } else {
                            q.push_str(&format!("%{b:02X}"));
                        }
                    }
                }
                let raw = self.lighter_get(
                    EndpointKind::FundingHistory,
                    "/api/v1/positionFunding",
                    &q,
                    true,
                )?;
                let map = self
                    .lighter_market_symbols
                    .read()
                    .map(|g| g.clone())
                    .unwrap_or_default();
                decode_lighter_funding_page(&raw, *account_index, &map, since_ms)
            }
            ReadOnlyCredentials::EntropyHl {
                user_address,
                hip3_dex,
                ..
            } => {
                let start = cursor
                    .and_then(|s| s.strip_prefix("time:"))
                    .and_then(|s| s.parse::<i64>().ok())
                    .map(|c| c.max(since_ms))
                    .unwrap_or(since_ms.max(0));
                let mut payload = json!({
                    "type": "userFunding",
                    "user": user_address,
                    "startTime": start,
                });
                if let Some(ref dex) = hip3_dex {
                    payload["dex"] = Value::String(dex.clone());
                }
                let raw = self.entropy_post_info(EndpointKind::FundingHistory, &payload)?;
                decode_entropy_funding_page(&raw, user_address, start)
            }
            ReadOnlyCredentials::Ondo { account_id_label, .. } => {
                let mut path = format!("/v1/perps/funding_fees?limit={}", limit.clamp(1, 100));
                if let Some(c) = cursor {
                    path.push_str("&cursor=");
                    for b in c.bytes() {
                        if b.is_ascii_alphanumeric() || b"-._~".contains(&b) {
                            path.push(b as char);
                        } else {
                            path.push_str(&format!("%{b:02X}"));
                        }
                    }
                }
                let raw = self.ondo_get_json(EndpointKind::FundingHistory, &path)?;
                decode_ondo_funding_page(&raw, account_id_label, since_ms)
            },
        }
    }
}

/// Slack below `since_ms` before stopping reverse-chronological funding pagination (5 min).
pub const FUNDING_PAGINATION_CUTOFF_SLACK_MS: i64 = 300_000;

/// Decode BULK `POST /api/v1/account` (`fundingHistory`) into `FundingSettlementPage`.
/// Positive `amount_usd` = income; negative = paid.
pub fn decode_bulk_funding_page(
    raw: &Value,
    expected_user: &str,
    since_ms: i64,
) -> Result<FundingSettlementPage, GatewayError> {
    if let Some(u) = raw
        .get("user")
        .or_else(|| raw.get("account"))
        .and_then(Value::as_str)
    {
        if u != expected_user {
            return Err(GatewayError::BusinessError(format!(
                "CROSS_ACCOUNT_MISMATCH: bulk funding user='{u}' expected='{expected_user}'"
            )));
        }
    }
    let arr = raw
        .get("data")
        .or_else(|| raw.get("fundingHistory"))
        .and_then(Value::as_array)
        .or_else(|| raw.as_array())
        .ok_or_else(|| GatewayError::Malformed("BULK fundingHistory missing data array".into()))?;
    let (mut has_more, next_cursor) = fill_boundary(
        raw.pointer("/page/hasMore")
            .or_else(|| raw.get("hasMore"))
            .or_else(|| raw.get("has_more")),
        raw.pointer("/page/nextCursor")
            .or_else(|| raw.get("nextCursor"))
            .or_else(|| raw.get("next_cursor")),
        "bulk.funding.nextCursor",
    )?;
    if has_more && arr.is_empty() {
        return Err(GatewayError::Malformed(
            "BULK fundingHistory hasMore=true with empty data".into(),
        ));
    }
    let mut settlements = Vec::with_capacity(arr.len());
    let mut vouchers = Vec::with_capacity(arr.len());
    let mut oldest_ts: Option<i64> = None;
    let mut newest_ts: Option<i64> = None;
    for item in arr {
        let raw_ts = parse_i64_val(first_present_val(
            Some(item),
            None,
            &["timestamp", "time", "ts"],
        ))
        .ok_or_else(|| GatewayError::Malformed("BULK funding row missing timestamp".into()))?;
        let settle_ts_ms = normalize_ts_to_ms(raw_ts);
        if settle_ts_ms <= 0 {
            return Err(GatewayError::Malformed(
                "BULK funding row invalid timestamp".into(),
            ));
        }
        oldest_ts = Some(oldest_ts.map_or(settle_ts_ms, |m| m.min(settle_ts_ms)));
        newest_ts = Some(newest_ts.map_or(settle_ts_ms, |m| m.max(settle_ts_ms)));
        if settle_ts_ms < since_ms {
            continue;
        }
        let sym_raw = scalar_id(item.get("symbol").or_else(|| item.get("market")))
            .ok_or_else(|| GatewayError::Malformed("BULK funding row missing symbol".into()))?;
        let sym = normalize_symbol(&sym_raw);
        let amt_raw = parse_signed_fixed_1e8(
            first_present_val(Some(item), None, &["payment", "amount", "funding"])
                .ok_or_else(|| GatewayError::Malformed("BULK funding row missing payment".into()))?,
        )?;
        let key = scalar_id(item.get("id").or_else(|| item.get("fundingId")))
            .unwrap_or_else(|| raw_ts.to_string());
        let settlement_id = format!("account:bulk:{sym}:{key}");
        let currency = scalar_id(
            item.get("currency")
                .or_else(|| item.get("asset"))
                .or_else(|| item.get("quoteAsset")),
        )
        .map(|c| normalize_currency(&c))
        .unwrap_or_else(|| DEFAULT_CURRENCY.to_string());
        let funding_rate = first_present_val(Some(item), None, &["fundingRate", "rate"])
            .and_then(|v| parse_signed_fixed_1e8(v).ok())
            .map(Rate::from_raw);
        let exchange_position_qty = first_present_val(
            Some(item),
            None,
            &["positionSize", "position_size", "size", "szi"],
        )
        .and_then(|v| parse_signed_fixed_1e8(v).ok())
        .map(SignedQty::from_raw);
        vouchers.push(FundingVoucher {
            settlement_id: settlement_id.clone(),
            currency,
            funding_rate,
            exchange_position_qty,
            raw_voucher_json: item.to_string(),
        });
        settlements.push(FundingSettlement {
            environment: crate::model::DEFAULT_ACCOUNT_ENV.to_string(),
            venue: Venue::Bulk,
            account_id: crate::model::DEFAULT_ACCOUNT_ID.to_string(),
            settlement_id,
            pair_id: None,
            symbol: sym,
            amount_usd: Usd::from_raw(amt_raw as i128),
            settle_ts_ms,
        });
    }
    if newest_ts.is_some_and(|n| n < since_ms)
        || oldest_ts.is_some_and(|o| o < since_ms.saturating_sub(FUNDING_PAGINATION_CUTOFF_SLACK_MS))
    {
        has_more = false;
    }
    Ok(FundingSettlementPage {
        has_more,
        settlements,
        next_cursor,
        has_missing_fields: false,
        vouchers,
    })
}

/// Decode Lighter `GET /api/v1/positionFunding` into `FundingSettlementPage`.
/// Positive `amount_usd` = income; negative = paid.
pub fn decode_lighter_funding_page(
    raw: &Value,
    expected_account_index: i64,
    market_symbols: &FxHashMap<String, String>,
    since_ms: i64,
) -> Result<FundingSettlementPage, GatewayError> {
    if let Some(idx) = parse_i64_val(raw.get("account_index")) {
        if idx != expected_account_index {
            return Err(GatewayError::BusinessError(format!(
                "CROSS_ACCOUNT_MISMATCH: lighter positionFunding account_index={idx}"
            )));
        }
    }
    let arr = raw
        .get("position_fundings")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            GatewayError::Malformed("Lighter positionFunding missing position_fundings array".into())
        })?;
    let (mut has_more, next_cursor) = fill_boundary(
        raw.get("has_more").or_else(|| raw.get("hasMore")),
        raw.get("next_cursor").or_else(|| raw.get("nextCursor")),
        "lighter.funding.next_cursor",
    )?;
    if has_more && arr.is_empty() {
        return Err(GatewayError::Malformed(
            "Lighter positionFunding has_more=true with empty array".into(),
        ));
    }
    let mut settlements = Vec::with_capacity(arr.len());
    let mut vouchers = Vec::with_capacity(arr.len());
    let mut oldest_ts: Option<i64> = None;
    let mut newest_ts: Option<i64> = None;
    for item in arr {
        let raw_ts = parse_i64_val(item.get("timestamp").or_else(|| item.get("time")))
            .ok_or_else(|| GatewayError::Malformed("Lighter funding row missing timestamp".into()))?;
        let settle_ts_ms = normalize_ts_to_ms(raw_ts);
        if settle_ts_ms <= 0 {
            return Err(GatewayError::Malformed(
                "Lighter funding row invalid timestamp".into(),
            ));
        }
        oldest_ts = Some(oldest_ts.map_or(settle_ts_ms, |m| m.min(settle_ts_ms)));
        newest_ts = Some(newest_ts.map_or(settle_ts_ms, |m| m.max(settle_ts_ms)));
        if settle_ts_ms < since_ms {
            continue;
        }
        let market_id = strict_canonical_id(item.get("market_id"), "lighter.funding.market_id")?;
        let sym_raw = scalar_id(item.get("symbol").or_else(|| item.get("market_symbol")))
            .or_else(|| market_symbols.get(&market_id).cloned())
            .ok_or_else(|| {
                GatewayError::Malformed(format!(
                    "Lighter funding unmapped market_id='{market_id}'"
                ))
            })?;
        let sym = normalize_symbol(&sym_raw);
        let amt_raw = parse_signed_fixed_1e8(
            item.get("change")
                .or_else(|| item.get("amount"))
                .ok_or_else(|| GatewayError::Malformed("Lighter funding row missing change".into()))?,
        )?;
        let fid = strict_canonical_id(
            item.get("funding_id").or_else(|| item.get("id")),
            "lighter.funding_id",
        )?;
        let settlement_id = format!("account:lighter:{market_id}:{fid}");
        let currency = scalar_id(item.get("currency").or_else(|| item.get("asset")))
            .map(|c| normalize_currency(&c))
            .unwrap_or_else(|| DEFAULT_CURRENCY.to_string());
        let funding_rate = first_present_val(Some(item), None, &["rate", "funding_rate"])
            .and_then(|v| parse_signed_fixed_1e8(v).ok())
            .map(Rate::from_raw);
        let exchange_position_qty = first_present_val(Some(item), None, &["position_size", "size"])
            .and_then(|v| parse_signed_fixed_1e8(v).ok())
            .map(|mut sz| {
                if let Some(side_s) = item.get("position_side").and_then(Value::as_str) {
                    match side_s.trim().to_ascii_lowercase().as_str() {
                        "short" | "sell" => sz = -sz.abs(),
                        "long" | "buy" => sz = sz.abs(),
                        _ => {}
                    }
                }
                SignedQty::from_raw(sz)
            });
        vouchers.push(FundingVoucher {
            settlement_id: settlement_id.clone(),
            currency,
            funding_rate,
            exchange_position_qty,
            raw_voucher_json: item.to_string(),
        });
        settlements.push(FundingSettlement {
            environment: crate::model::DEFAULT_ACCOUNT_ENV.to_string(),
            venue: Venue::Lighter,
            account_id: crate::model::DEFAULT_ACCOUNT_ID.to_string(),
            settlement_id,
            pair_id: None,
            symbol: sym,
            amount_usd: Usd::from_raw(amt_raw as i128),
            settle_ts_ms,
        });
    }
    if arr.is_empty()
        || newest_ts.is_some_and(|n| n < since_ms)
        || oldest_ts.is_some_and(|o| o < since_ms.saturating_sub(FUNDING_PAGINATION_CUTOFF_SLACK_MS))
    {
        has_more = false;
    }
    Ok(FundingSettlementPage {
        has_more,
        settlements,
        next_cursor,
        has_missing_fields: false,
        vouchers,
    })
}

/// Decode EntropyHl (Hyperliquid) `POST /info` (`userFunding`) into `FundingSettlementPage`.
/// Positive `amount_usd` = income; negative = paid.
pub fn decode_entropy_funding_page(
    raw: &Value,
    expected_user: &str,
    since_ms: i64,
) -> Result<FundingSettlementPage, GatewayError> {
    let want_user = validate_eth_address(expected_user)?;
    if let Some(u_val) = raw.get("user").or_else(|| raw.get("account")) {
        if !u_val.is_null() {
            let got = strict_canonical_id(Some(u_val), "entropy.funding.user")?;
            if !got.eq_ignore_ascii_case(&want_user) {
                return Err(GatewayError::BusinessError(format!(
                    "CROSS_ACCOUNT_MISMATCH: entropy funding user='{got}' expected='{want_user}'"
                )));
            }
        }
    }
    let arr = raw
        .get("data")
        .and_then(Value::as_array)
        .or_else(|| raw.as_array())
        .ok_or_else(|| GatewayError::Malformed("Entropy userFunding missing array".into()))?;
    let mut settlements = Vec::with_capacity(arr.len());
    let mut vouchers = Vec::with_capacity(arr.len());
    let mut max_ts = 0i64;
    for item in arr {
        let raw_ts = parse_i64_val(item.get("time").or_else(|| item.get("timestamp")))
            .ok_or_else(|| GatewayError::Malformed("Entropy funding row missing time".into()))?;
        let settle_ts_ms = normalize_ts_to_ms(raw_ts);
        if settle_ts_ms <= 0 {
            return Err(GatewayError::Malformed(
                "Entropy funding row invalid time".into(),
            ));
        }
        max_ts = max_ts.max(settle_ts_ms);
        if settle_ts_ms < since_ms {
            continue;
        }
        let delta = item.get("delta").unwrap_or(item);
        let coin = scalar_id(delta.get("coin").or_else(|| delta.get("symbol")))
            .ok_or_else(|| GatewayError::Malformed("Entropy funding row missing delta.coin".into()))?;
        let sym = normalize_symbol(&coin);
        let amt_raw = parse_signed_fixed_1e8(
            delta
                .get("usdc")
                .or_else(|| delta.get("payment"))
                .ok_or_else(|| {
                    GatewayError::Malformed("Entropy funding row missing delta.usdc".into())
                })?,
        )?;
        let key = scalar_id(item.get("hash").or_else(|| item.get("id")))
            .unwrap_or_else(|| raw_ts.to_string());
        let settlement_id = format!("account:entropy_hl:{sym}:{key}");
        let currency = if delta.get("usdc").is_some() {
            "USDC".to_string()
        } else {
            scalar_id(delta.get("currency").or_else(|| delta.get("asset")))
                .map(|c| normalize_currency(&c))
                .unwrap_or_else(|| DEFAULT_CURRENCY.to_string())
        };
        let funding_rate = first_present_val(Some(delta), Some(item), &["fundingRate", "rate"])
            .and_then(|v| parse_signed_fixed_1e8(v).ok())
            .map(Rate::from_raw);
        let exchange_position_qty = first_present_val(Some(delta), Some(item), &["szi", "size"])
            .and_then(|v| parse_signed_fixed_1e8(v).ok())
            .map(SignedQty::from_raw);
        vouchers.push(FundingVoucher {
            settlement_id: settlement_id.clone(),
            currency,
            funding_rate,
            exchange_position_qty,
            raw_voucher_json: item.to_string(),
        });
        settlements.push(FundingSettlement {
            environment: crate::model::DEFAULT_ACCOUNT_ENV.to_string(),
            venue: Venue::EntropyHl,
            account_id: crate::model::DEFAULT_ACCOUNT_ID.to_string(),
            settlement_id,
            pair_id: None,
            symbol: sym,
            amount_usd: Usd::from_raw(amt_raw as i128),
            settle_ts_ms,
        });
    }
    let (has_more, next_cursor) = if arr.len() >= 500 && max_ts > since_ms {
        (true, Some(format!("time:{}", max_ts.saturating_add(1))))
    } else {
        (false, None)
    };
    Ok(FundingSettlementPage {
        has_more,
        settlements,
        next_cursor,
        has_missing_fields: false,
        vouchers,
    })
}

impl ReadOnlyVenueGateway {
    fn fetch_history_page(
        &self,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<FillPage, GatewayError> {
        let now = self.now_ms();
        match &self.creds {
            ReadOnlyCredentials::Bulk { account_pubkey, .. } => {
                let mut payload = json!({
                    "type": "fills",
                    "user": account_pubkey,
                    "limit": limit.max(1),
                });
                if let Some(c) = cursor {
                    payload["cursor"] = Value::String(c.to_string());
                }
                let raw = self.bulk_post(EndpointKind::FillsHistory, &payload)?;
                decode_bulk_fills_page(&raw, account_pubkey, now)
            }
            ReadOnlyCredentials::Lighter { account_index, .. } => {
                let mut q = format!(
                    "account_index={account_index}&limit={}&sort_by=timestamp&sort_dir=desc",
                    limit.clamp(1, 100)
                );
                if let Some(c) = cursor {
                    q.push_str("&cursor=");
                    for b in c.bytes() {
                        if b.is_ascii_alphanumeric() || b"-._~".contains(&b) {
                            q.push(b as char)
                        } else {
                            q.push_str(&format!("%{b:02X}"))
                        }
                    }
                }
                let raw =
                    self.lighter_get(EndpointKind::FillsHistory, "/api/v1/trades", &q, true)?;
                let mut page = decode_lighter_fills_page(&raw, *account_index, now)?;
                // Only authenticated, unchanged standard-tier perp rates can fill an
                // omitted fee. Preserve explicit fees, older tiers and unknown products.
                if self.use_tls
                    && page
                        .fills
                        .iter()
                        .any(|f| f.fee_status == FeeStatus::Missing)
                {
                    if let Ok(limits) = self.lighter_get(
                        EndpointKind::FillsHistory,
                        "/api/v1/accountLimits",
                        &format!("account_index={account_index}"),
                        true,
                    ) {
                        for f in &mut page.fills {
                            if f.fee_status != FeeStatus::Missing
                                || !standard_zero(&limits, f.settle_ts_ms)
                            {
                                continue;
                            }
                            let Some(trade) = raw["trades"].as_array().and_then(|ts| {
                                ts.iter().find(|t| {
                                    scalar_id(t.get("trade_id")).as_deref()
                                        == Some(f.fill_id.as_str())
                                })
                            }) else {
                                continue;
                            };
                            if trade["market_id"].as_u64().is_some_and(|id| id < 2048)
                                && trade["type"] == "trade"
                                && trade.get("integrator_fee").is_none()
                                && trade.get("taker_integrator_fee").is_none()
                                && trade.get("maker_integrator_fee").is_none()
                            {
                                f.fee_status = FeeStatus::ConfirmedZero;
                            }
                        }
                    }
                }
                Ok(page)
            }
            ReadOnlyCredentials::EntropyHl {
                user_address,
                hip3_dex,
                ..
            } => {
                let start = cursor
                    .and_then(|s| s.strip_prefix("time:"))
                    .and_then(|s| s.parse::<i64>().ok())
                    .unwrap_or(0);
                let mut payload = json!({
                    "type": "userFillsByTime",
                    "user": user_address,
                    "startTime": start,
                    "aggregateByTime": false,
                    "limit": limit.max(1),
                });
                if let Some(ref dex) = hip3_dex {
                    payload["dex"] = Value::String(dex.clone());
                }
                if let Some(c) = cursor.filter(|_| start == 0) {
                    payload["cursor"] = Value::String(c.to_string());
                }
                if self.use_tls {
                    payload.as_object_mut().unwrap().remove("limit");
                }
                let raw = self.entropy_post_info(EndpointKind::FillsHistory, &payload)?;
                let mut page = decode_entropy_fills_page(&raw, user_address, now)?;
                if raw.is_array() && page.fills.len() >= 2000 {
                    let last = page.fills.iter().map(|f| f.settle_ts_ms).max().unwrap();
                    if last <= start {
                        return Err(GatewayError::Malformed(
                            "entropy time pagination stalled".into(),
                        ));
                    }
                    page.has_more = true;
                    page.next_cursor = Some(format!("time:{last}"));
                }
                Ok(page)
            }
            ReadOnlyCredentials::Ondo {
                account_id_label, ..
            } => {
                let mut path = format!("/v1/perps/fills?limit={}", limit.max(1));
                if let Some(c) = cursor {
                    path.push_str(&format!("&cursor={c}"));
                }
                let raw = self.ondo_get_json(EndpointKind::FillsHistory, &path)?;
                decode_ondo_fills_page(&raw, account_id_label, now)
            }
        }
    }
}

// ============================================================================
// 6. Private WS Stream Reconciliation State Machine + Cutover Evidence Builders
// ============================================================================

#[derive(Debug, Clone)]
pub enum PrivateStreamEvent {
    Heartbeat { ts_ms: i64 },
    Snapshot { seq: u64, snapshot: LiveAccountSnapshot },
    OrderUpdate { seq: u64, report: OrderReport },
    Fill { seq: u64, fill: FillRecord },
    Disconnected { ts_ms: i64, reason: String },
}

/// Deterministic Rust-side private stream reconciler bridging normalized WS events with
/// automatic REST snapshot + paginated fills backfill after disconnects or heartbeat timeouts.
pub struct ReadOnlyPrivateStreamReconciler {
    venue: Venue,
    expected_account_id: String,
    heartbeat_timeout_ms: i64,
    last_heartbeat_ms: i64,
    last_seq: u64,
    needs_rest_backfill: bool,
    last_snapshot: Option<LiveAccountSnapshot>,
    orders: FxHashMap<String, OrderReport>,
    fills: Vec<FillRecord>,
    fill_idx: FxHashMap<String, usize>,
    last_cursor: Option<String>,
    fills_verified_ts_ms: i64,
    reconnect_backfills: usize,
    duplicate_fills_merged: usize,
}

impl ReadOnlyPrivateStreamReconciler {
    pub fn new(venue: Venue, expected_account_id: String, heartbeat_timeout_ms: i64) -> Self {
        Self {
            venue,
            expected_account_id,
            heartbeat_timeout_ms: heartbeat_timeout_ms.max(100),
            last_heartbeat_ms: 0,
            last_seq: 0,
            needs_rest_backfill: true,
            last_snapshot: None,
            orders: FxHashMap::default(),
            fills: Vec::new(),
            fill_idx: FxHashMap::default(),
            last_cursor: None,
            fills_verified_ts_ms: 0,
            reconnect_backfills: 0,
            duplicate_fills_merged: 0,
        }
    }

    pub fn needs_rest_backfill(&self) -> bool {
        self.needs_rest_backfill
    }

    pub fn fills(&self) -> &[FillRecord] {
        &self.fills
    }

    pub fn fills_verified_ts_ms(&self) -> i64 {
        self.fills_verified_ts_ms
    }

    pub fn included_same_ms_fill_ids(&self) -> Vec<String> {
        compute_same_ms_fill_ids(&self.fills, self.fills_verified_ts_ms)
    }

    pub fn reconnect_backfills(&self) -> usize {
        self.reconnect_backfills
    }

    pub fn duplicate_fills_merged(&self) -> usize {
        self.duplicate_fills_merged
    }

    pub fn last_snapshot(&self) -> Option<&LiveAccountSnapshot> {
        self.last_snapshot.as_ref()
    }

    pub fn check_heartbeat_timeout(&mut self, now_ms: i64) -> bool {
        if self.last_heartbeat_ms > 0
            && now_ms.saturating_sub(self.last_heartbeat_ms) > self.heartbeat_timeout_ms
        {
            self.needs_rest_backfill = true;
            return true;
        }
        false
    }

    pub fn on_private_event(&mut self, ev: PrivateStreamEvent) -> Result<(), GatewayError> {
        match ev {
            PrivateStreamEvent::Heartbeat { ts_ms } => {
                if ts_ms <= 0 {
                    return Err(GatewayError::Malformed("non-positive heartbeat ts".into()));
                }
                self.last_heartbeat_ms = self.last_heartbeat_ms.max(ts_ms);
                Ok(())
            }
            PrivateStreamEvent::Disconnected { .. } => {
                self.needs_rest_backfill = true;
                Ok(())
            }
            PrivateStreamEvent::Snapshot { seq, snapshot } => {
                self.check_seq(seq)?;
                if snapshot.snapshot.venue != self.venue
                    || snapshot.snapshot.account_id.as_deref() != Some(&self.expected_account_id)
                {
                    return Err(GatewayError::BusinessError(
                        "CROSS_ACCOUNT_MISMATCH: private ws snapshot".into(),
                    ));
                }
                validate_open_orders_strict(&snapshot.snapshot.open_orders)?;
                self.last_heartbeat_ms = self.last_heartbeat_ms.max(snapshot.snapshot.ts_ms);
                self.last_snapshot = Some(snapshot);
                Ok(())
            }
            PrivateStreamEvent::OrderUpdate { seq, report } => {
                self.check_seq(seq)?;
                if report.venue != self.venue || !is_canonical_id(&report.client_order_id) {
                    return Err(GatewayError::Malformed(
                        "invalid private ws OrderReport".into(),
                    ));
                }
                self.last_heartbeat_ms = self.last_heartbeat_ms.max(report.ts_ms);
                self.orders.insert(report.client_order_id.clone(), report);
                Ok(())
            }
            PrivateStreamEvent::Fill { seq, fill } => {
                self.check_seq(seq)?;
                if fill.venue != self.venue {
                    return Err(GatewayError::Malformed("private ws fill venue mismatch".into()));
                }
                self.last_heartbeat_ms = self.last_heartbeat_ms.max(fill.settle_ts_ms);
                if fill.settle_ts_ms > self.fills_verified_ts_ms {
                    self.fills_verified_ts_ms = fill.settle_ts_ms;
                }
                if merge_dedup_fill(&mut self.fills, &mut self.fill_idx, fill)? {
                    self.duplicate_fills_merged += 1;
                }
                Ok(())
            }
        }
    }

    fn check_seq(&mut self, seq: u64) -> Result<(), GatewayError> {
        if seq > 0 && seq < self.last_seq {
            self.needs_rest_backfill = true;
            return Err(GatewayError::Malformed(format!(
                "private ws sequence regression seq={seq} < last_seq={}",
                self.last_seq
            )));
        }
        if seq > self.last_seq {
            self.last_seq = seq;
        }
        Ok(())
    }

    /// Reconciles fresh REST snapshot + paginated fills from `gateway`, updating watermarks and
    /// producing an `AccountFrame` compatible with `venue_bridge::AccountBatch`.
    pub fn reconcile_via_rest(
        &mut self,
        gateway: &ReadOnlyVenueGateway,
        limit: usize,
        max_pages: usize,
    ) -> Result<(LiveAccountSnapshot, PaginatedFillsSummary, AccountFrame), GatewayError> {
        if gateway.venue() != self.venue
            || gateway.account_id().as_deref() != Some(&self.expected_account_id)
        {
            return Err(GatewayError::BusinessError(
                "CROSS_ACCOUNT_MISMATCH: rest reconciler gateway mismatch".into(),
            ));
        }
        let mut live = gateway.query_live_account_snapshot()?;
        let paged =
            gateway.collect_paginated_fills(self.last_cursor.as_deref(), limit, max_pages)?;

        for f in &paged.fills {
            if merge_dedup_fill(&mut self.fills, &mut self.fill_idx, f.clone())? {
                self.duplicate_fills_merged += 1;
            }
        }
        self.fills_verified_ts_ms = self
            .fills_verified_ts_ms
            .max(paged.fills_verified_ts_ms)
            .max(live.snapshot.ts_ms);
        self.last_cursor = Some(paged.final_cursor.clone());
        let same_ms = compute_same_ms_fill_ids(&self.fills, live.snapshot.ts_ms);
        live.fills_verified_ts_ms = Some(self.fills_verified_ts_ms);
        live.included_same_ms_fill_ids = Some(same_ms);

        self.last_heartbeat_ms = self.last_heartbeat_ms.max(live.snapshot.ts_ms);
        if self.needs_rest_backfill && self.last_snapshot.is_some() {
            self.reconnect_backfills += 1;
        }
        self.needs_rest_backfill = false;
        self.last_snapshot = Some(live.clone());

        let frame = AccountFrame {
            snapshot: live.snapshot.clone(),
            reports: self.orders.values().cloned().collect(),
            funding: Vec::new(),
            pages: paged.pages.clone(),
        };
        Ok((live, paged, frame))
    }
}

/// Constructs a verified `ProtectiveReduceProof` directly from a read-only `LiveAccountSnapshot`,
/// ready for `FencedGateway::place_protective_reduce_order`.
pub fn build_protective_reduce_proof(
    live: &LiveAccountSnapshot,
    inflight_reduce_qty: Qty,
    coupled_legs: Vec<(Venue, String)>,
    max_snapshot_age_ms: i64,
    reason: String,
) -> Result<ProtectiveReduceProof, CoreError> {
    if live.snapshot.account_id.as_deref().is_none_or(|a| !is_canonical_id(a)) {
        return Err(CoreError::InvariantViolation(
            "protective reduce proof requires canonical account_id".into(),
        ));
    }
    if max_snapshot_age_ms <= 0 || max_snapshot_age_ms > MAX_INFLIGHT_RECONCILE_EVIDENCE_AGE_MS {
        return Err(CoreError::InvariantViolation(
            "invalid max_snapshot_age_ms for ProtectiveReduceProof".into(),
        ));
    }
    validate_open_orders_strict(&live.snapshot.open_orders).map_err(CoreError::Gateway)?;
    Ok(ProtectiveReduceProof {
        independent_snapshot: live.snapshot.clone(),
        inflight_reduce_qty,
        coupled_legs,
        max_snapshot_age_ms,
        reason,
    })
}

/// Constructs a verified `UncertainWriteReconcileProof` directly from independent read-only
/// snapshot + order query receipt + paginated fills watermark, ready for
/// `CutoverCoordinator::resolve_uncertain_write`.
#[allow(clippy::too_many_arguments)]
pub fn build_uncertain_write_reconcile_proof(
    record: &UncertainWriteRecord,
    isolation_proof: ExternalHardIsolationProof,
    post_write_snapshots: Vec<LiveAccountSnapshot>,
    query_receipt: &OrderQueryReceipt,
    fills: &PaginatedFillsSummary,
    reason: String,
) -> Result<UncertainWriteReconcileProof, CoreError> {
    if fills.venue != record.venue {
        return Err(CoreError::InvariantViolation(
            "paginated fills venue does not match uncertain write venue".into(),
        ));
    }
    if !is_canonical_id(&fills.final_cursor) {
        return Err(CoreError::InvariantViolation(
            "paginated fills missing canonical final_cursor".into(),
        ));
    }
    let target_snap = post_write_snapshots
        .iter()
        .find(|s| s.snapshot.venue == record.venue)
        .ok_or_else(|| {
            CoreError::InvariantViolation(
                "post_write_snapshots must cover the uncertain write venue".into(),
            )
        })?;

    let order_outcome = match query_receipt {
        OrderQueryReceipt::Found(report) => {
            if report.venue != record.venue || report.client_order_id != record.client_order_id {
                return Err(CoreError::InvariantViolation(
                    "order query receipt does not match uncertain write identity".into(),
                ));
            }
            let oid = report
                .exchange_order_id
                .as_deref()
                .filter(|s| is_canonical_id(s) && !s.starts_with("cid:"))
                .ok_or_else(|| {
                    CoreError::InvariantViolation(
                        "order query receipt missing real canonical exchange_order_id".into(),
                    )
                })?
                .to_string();
            if report.status.is_terminal() {
                ReconciledOrderOutcome::Terminal {
                    status: report.status,
                    exchange_receipt_id: oid,
                    observed_ts_ms: report.ts_ms,
                }
            } else if matches!(
                report.status,
                OrderStatus::Resting | OrderStatus::PartiallyFilled | OrderStatus::PendingCancel
            ) {
                ReconciledOrderOutcome::ConfirmedLive {
                    exchange_order_id: oid,
                    observed_ts_ms: report.ts_ms,
                }
            } else {
                return Err(CoreError::InvariantViolation(format!(
                    "cannot resolve uncertain write from non-definitive status {:?}",
                    report.status
                )));
            }
        }
        OrderQueryReceipt::NotFound => ReconciledOrderOutcome::VerifiedNotFoundDualSource {
            snapshot_ts_ms: target_snap.snapshot.ts_ms,
            query_evidence: format!(
                "readonly_query_not_found:venue={}:cid={}:cursor={}",
                record.venue, record.client_order_id, fills.final_cursor
            ),
        },
        OrderQueryReceipt::Unknown(msg) => {
            return Err(CoreError::InvariantViolation(format!(
                "cannot resolve uncertain write from Unknown query receipt: {msg}"
            )));
        }
    };

    Ok(UncertainWriteReconcileProof {
        write_id: record.write_id.clone(),
        instance_id: record.instance_id.clone(),
        owner: record.owner,
        epoch: record.epoch,
        venue: record.venue,
        client_order_id: record.client_order_id.clone(),
        op_key: record.op_key.clone(),
        last_possible_write_ms: record.last_possible_write_ms,
        isolation_proof,
        post_write_snapshots: post_write_snapshots
            .into_iter()
            .map(|l| l.snapshot)
            .collect(),
        order_outcome,
        fills_verified_ts_ms: fills.fills_verified_ts_ms,
        fills_cursor_evidence: fills.final_cursor.clone(),
        reason,
    })
}

/// Converts a `LiveAccountSnapshot` and paginated fills into a `venue_bridge::AccountFrame`.
pub fn live_snapshot_to_account_frame(
    live: &LiveAccountSnapshot,
    reports: Vec<OrderReport>,
    funding: Vec<FundingSettlement>,
    fills: &PaginatedFillsSummary,
) -> AccountFrame {
    AccountFrame {
        snapshot: live.snapshot.clone(),
        reports,
        funding,
        pages: fills.pages.clone(),
    }
}

#[cfg(test)]
mod unit_tests {
    use super::*;
    use crate::fixed::SCALE;

    #[test]
    fn rfc4231_hmac_and_fixed_decimal_parser_are_exact() {
        assert_eq!(
            hex_encode_lower(&hmac_sha256(b"Jefe", b"what do ya want for nothing?")),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
        assert_eq!(parse_decimal_str_1e8("185.125").unwrap(), 185 * SCALE + 12_500_000);
        assert_eq!(parse_decimal_str_1e8("-2.5").unwrap(), -250_000_000);
        assert!(parse_decimal_str_1e8("NaN").is_err());
        assert!(parse_decimal_str_1e8("999999999999999999999.0").is_err());

        let policy = ReadOnlyEndpointPolicy::default();
        assert!(policy
            .parse_http_host_port("https://mainnet-api1.bulk.trade")
            .is_err());
        assert!(policy
            .parse_http_host_port("http://api.ondoperps.xyz:80")
            .is_err());
        assert!(policy
            .parse_http_host_port("http://127.0.0.1:18080")
            .is_ok());
    }
}

#[cfg(test)]
mod account_history_tests {
    use super::*;

    #[test]
    fn dust_conversions_with_zero_trade_id_keep_distinct_identities() {
        let raw = json!([
            {"tid":0,"oid":41,"dir":"Spot Dust Conversion","time":1700000000000i64,
             "coin":"@166","px":"1.0","sz":"0.002","side":"A","fee":"0.0"},
            {"tid":0,"oid":42,"dir":"Spot Dust Conversion","time":1700000000001i64,
             "coin":"@334","px":"0.1","sz":"0.01","side":"A","fee":"0.0"}
        ]);
        let who = "0x1111111111111111111111111111111111111111";
        let page = decode_entropy_fills_page(&raw, who, 1700000000100).unwrap();
        assert_ne!(page.fills[0].fill_id, page.fills[1].fill_id);
        assert_eq!(page.fills[0].fill_id, "dust:41:1700000000000:@166");
    }

    #[test]
    fn terminal_pages_can_omit_cursor_but_continuations_cannot() {
        assert!(
            !decode_bulk_fills_page(&json!({"data":[],"page":{"hasMore":false}}), "a", 1)
                .unwrap()
                .has_more
        );
        assert!(decode_entropy_fills_page(
            &json!([]),
            "0x1111111111111111111111111111111111111111",
            1
        )
        .unwrap()
        .next_cursor
        .is_none());
        assert!(
            !decode_lighter_fills_page(&json!({"trades":[],"next_cursor":""}), 1, 1)
                .unwrap()
                .has_more
        );
        for x in [json!(null), json!(""), json!(" "), json!([])] {
            assert!(fill_boundary(Some(&json!(true)), Some(&x), "test").is_err());
        }
        assert!(fill_boundary(None, Some(&json!("next")), "test").unwrap().0);
        assert!(fill_boundary(Some(&json!("false")), None, "test").is_err());
    }

    fn trade(id: i64, next: &str) -> FillPage {
        decode_lighter_fills_page(
            &json!({
                "next_cursor": next,
                "trades":[{"trade_id":id,"market_symbol":"WTI","bid_account_id":77,
                  "ask_account_id":99,"bid_id":31,"ask_id":41,"bid_client_id":15,"ask_client_id":25,
                  "timestamp":1700000000000i64,"price":"80","size":"0.2"}]
            }),
            77,
            1700000000001,
        )
        .unwrap()
    }

    #[test]
    fn newest_first_restarts_from_head_and_requires_overlap() {
        let p = reverse_history(None, |token| {
            Ok(if token.is_none() {
                trade(2, "older")
            } else {
                trade(1, "")
            })
        })
        .unwrap();
        assert_eq!(p.next_cursor.as_deref(), Some("head:v1:2"));
        assert_eq!(p.fills.len(), 2);
        assert_eq!(p.fills[0].exchange_order_id.as_deref(), Some("31"));
        assert_eq!(p.fills[0].client_order_id.as_deref(), Some("15"));
        let q = reverse_history(p.next_cursor.as_deref(), |token| {
            assert!(token.is_none());
            Ok(trade(2, "older"))
        })
        .unwrap();
        assert_eq!(p.next_cursor, q.next_cursor);
        assert!(reverse_history(p.next_cursor.as_deref(), |_| Ok(trade(3, ""))).is_err());
        assert!(reverse_history(None, |_| Ok(trade(3, "cycle"))).is_err());
    }
}

fn standard_zero(v: &Value, ts: i64) -> bool {
    v["user_tier"] == "standard"
        && v["current_maker_fee_tick"] == 0
        && v["current_taker_fee_tick"] == 0
        && v["user_tier_last_update"]
            .as_i64()
            .is_some_and(|t| t > 0 && t < ts / 1000)
}

#[test]
fn standard_zero_requires_matching_tier_and_time() {
    let mut v = serde_json::json!({"user_tier":"standard","current_maker_fee_tick":0,"current_taker_fee_tick":0,"user_tier_last_update":10});
    assert!(standard_zero(&v, 11000));
    assert!(!standard_zero(&v, 10000));
    v["current_taker_fee_tick"] = serde_json::json!(1);
    assert!(!standard_zero(&v, 11000));
    assert!(!standard_zero(&Value::Null, 11000));
}

#[test]
fn bulk_taker_trade_uses_own_order() {
    let raw = serde_json::json!({"data":[{
        "slot":42, "sequence":19, "symbol":"AAPL-USD", "isBuy":false,
        "maker":"other", "taker":"own", "orderIdMaker":"their-id",
        "orderIdTaker":"our-id", "amount":"0.184", "price":"338.45",
        "timestamp":1798705370454i64, "makerFee":"0.001", "takerFee":"-0.003"
    }],"hasMore":false});
    let f = decode_bulk_fills_page(&raw, "own", 1798705370500).unwrap();
    assert_eq!(f.fills[0].exchange_order_id.as_deref(), Some("our-id"));
}


impl ReadOnlyVenueGateway {
    // Verify an ambiguous Bulk IOC from independent account history. Never
    // resubmit, and never add together unrelated entries in the POST response.
    pub(crate) fn verified_bulk_ioc(&self, req: &PlaceOrderRequest, qty: Qty,
        limit: Price, sent: i64) -> Option<PlaceOrderReceipt> {
        let ReadOnlyCredentials::Bulk { account_pubkey, .. } = &self.creds else {return None};
        let history = self.bulk_post(EndpointKind::OrderQuery,
            &json!({"type":"orderHistory","user":account_pubkey,"limit":100})).ok()?;
        let mut rows = history.get("data").unwrap_or(&history).as_array()?.iter().filter(|o| {
            let t = parse_i64_val(o.get("timestamp")).map(normalize_ts_to_ms).unwrap_or(0);
            t >= sent && t <= sent.saturating_add(5000)
                && o["reduceOnly"] == req.reduce_only && o["tif"] == "ioc"
                && matches!(o["status"].as_str(), Some("filled" | "partiallyFilled" | "partially_filled" | "cancelled" | "canceled" | "expired"))
                && o["symbol"].as_str().is_some_and(|v| normalize_symbol(v) == req.symbol)
                && parse_side_val(o.get("side"), o.get("isBuy")).ok() == Some(req.side)
                && parse_unsigned_fixed_1e8(&o["originalSize"]).ok() == Some(qty.raw())
                && parse_unsigned_fixed_1e8(&o["price"]).ok() == Some(limit.raw())
        });
        let row = rows.next()?;
        if rows.next().is_some() {return None}
        let oid = row["orderId"].as_str()?;
        let query = OrderQueryRequest {venue:Venue::Bulk, symbol:req.symbol.clone(),
            client_order_id:req.client_order_id.clone(), exchange_order_id:Some(oid.to_owned())};
        let OrderQueryReceipt::Found(r) = decode_bulk_order_query_receipt(
            None, Some(&history), &query, account_pubkey, sent).ok()? else {return None};
        let executed = r.cum_filled_qty;
        if !bulk_ioc_terminal(r.status, executed, qty) {return None}
        if executed < qty {
            let account = self.query_account_snapshot().ok()?;
            if account.account_id != self.account_id()
                || account.open_orders.iter().any(|o| o.exchange_order_id == oid || o.symbol == req.symbol)
            {return None}
        }
        let page = self.fetch_history_page(None, 100).ok()?;
        if page.has_missing_fields {return None}
        let mut parts = Vec::new();
        for f in page.fills.iter().filter(|f| f.exchange_order_id.as_deref() == Some(oid)) {
            if f.venue != Venue::Bulk || f.symbol != req.symbol || f.side != req.side
                || f.settle_ts_ms < sent || f.settle_ts_ms > r.ts_ms
                || (req.side == Side::Buy && f.price > limit)
                || (req.side == Side::Sell && f.price < limit) {return None}
            parts.push((f.fill_id.as_str(), f.qty.raw(), f.price.raw()));
        }
        let avg = bulk_verified_average(&parts, executed.raw())?;
        Some(PlaceOrderReceipt {client_order_id:req.client_order_id.clone(),
            exchange_order_id:Some(oid.to_owned()), status:r.status, cum_filled_qty:executed,
            avg_fill_px:Price::from_raw(avg)?, fee_status:FeeStatus::Missing,
            ts_ms:r.ts_ms, reason:Some("bulk_verified_split_ioc".into())})
    }
}

fn bulk_verified_average(parts: &[(&str,i64,i64)], expected: i64) -> Option<i64> {
    let mut ids = std::collections::HashSet::new();
    let mut total = 0i64;
    let mut value = 0i128;
    for &(id,q,px) in parts {
        if id.is_empty() || !ids.insert(id) || q <= 0 || px <= 0 {return None}
        total = total.checked_add(q)?;
        value = value.checked_add(q as i128 * px as i128)?;
    }
    if total != expected || total == 0 {return None}
    i64::try_from(value / total as i128).ok()
}

#[test]
fn split_bulk_exit_requires_exact_unique_fills() {
    let parts = [("17",145876956,33882900000),("19",66405373,33882800000),("21",83017671,33882500000)];
    assert!(bulk_verified_average(&parts,295300000).is_some());
    assert!(bulk_verified_average(&parts[..1],295300000).is_none());
    assert!(bulk_verified_average(&[parts[0],parts[0]],291753912).is_none());
    assert!(bulk_verified_average(&parts,145876956).is_none());
}


fn observe_bulk_cancel(req: &OrderQueryRequest, r: &mut OrderReport, observed: i64) {
    if r.venue == Venue::Bulk && req.venue == Venue::Bulk
        && r.status == OrderStatus::Cancelled && r.client_order_id == req.client_order_id
        && req.exchange_order_id.as_deref().is_some_and(|id| is_canonical_id(id) && !id.starts_with("cid:"))
        && req.exchange_order_id == r.exchange_order_id
        && r.ts_ms > 0 && r.ts_ms < observed
    {
        r.reason = Some(format!("bulk_cancel_history_event_ms={}", r.ts_ms));
        r.ts_ms = observed;
    }
}

#[test]
fn historic_bulk_cancel_needs_exact_id_and_terminal_status() {
    let q = OrderQueryRequest { venue: Venue::Bulk, symbol: "BRENT".into(),
        client_order_id: "scale".into(), exchange_order_id: Some("oid".into()) };
    let mut r = OrderReport { venue: Venue::Bulk, client_order_id: "scale".into(),
        exchange_order_id: Some("other".into()), status: OrderStatus::Cancelled,
        cum_filled_qty: Qty::from_raw(271640000).unwrap(), avg_fill_px: Price::from_raw(8928800000).unwrap(),
        fee_status: FeeStatus::ConfirmedZero, ts_ms: 100, ts_precision: Default::default(), reason: None };
    observe_bulk_cancel(&q, &mut r, 60000);
    assert_eq!(r.ts_ms, 100);
    r.exchange_order_id = q.exchange_order_id.clone();
    r.status = OrderStatus::PartiallyFilled;
    observe_bulk_cancel(&q, &mut r, 60000);
    assert_eq!(r.ts_ms, 100);
    r.status = OrderStatus::Cancelled;
    observe_bulk_cancel(&q, &mut r, 60000);
    assert_eq!(r.ts_ms, 60000);
    assert_eq!(r.cum_filled_qty.raw(), 271640000);
}

#[test]
fn ondo_net_positions_require_unambiguous_direction() {
    let decode = |p: Value| decode_ondo_live_snapshot(&json!({"result":{"equity":"500"}}),
        &json!({"result":[p]}), &json!({"result":[]}), "test", 1000);
    let mut p = json!({"market":"MU-USD.P","netQuantity":"0.36","direction":"short","averageEntryPrice":"123.45"});
    let a = decode(p.clone()).unwrap();
    assert_eq!(a.snapshot.positions, vec![("MU".into(), SignedQty::from_raw(-36000000))]);
    assert_eq!(a.position_entry_prices[0].1.unwrap().raw(), 12345000000);
    p["direction"] = json!("long");
    assert_eq!(decode(p.clone()).unwrap().snapshot.positions[0].1.raw(), 36000000);
    p["side"] = json!("sell");
    assert!(decode(p).is_err());
    assert!(decode(json!({"market":"MU","netQuantity":"1"})).is_err());
    assert!(decode(json!({"market":"MU","netQuantity":"0"})).unwrap().snapshot.positions.is_empty());
    assert_eq!(decode(json!({"market":"MU","size":"1","side":"short"})).unwrap().snapshot.positions[0].1.raw(), -100000000);
}


fn bulk_ioc_terminal(status: OrderStatus, executed: Qty, requested: Qty) -> bool {
    executed.is_positive() && match status {
        OrderStatus::Filled => executed == requested,
        OrderStatus::Cancelled | OrderStatus::Expired => executed < requested,
        _ => false,
    }
}

fn decode_ondo_funding_page(raw: &Value, account: &str, since: i64)
    -> Result<FundingSettlementPage, GatewayError>
{
    check_ondo_envelope(raw, account)?;
    let bad = || GatewayError::Malformed("invalid Ondo funding page".into());
    let rows = raw.get("result").and_then(Value::as_array).ok_or_else(bad)?;
    let mut next = match raw.pointer("/pageInfo/nextCursor") {
        Some(Value::Null) => None,
        Some(Value::String(c)) if c.is_empty() => None,
        Some(Value::String(c)) if is_canonical_id(c) => Some(c.clone()),
        _ => return Err(bad()),
    };
    if rows.is_empty() && next.is_some() {return Err(bad());}
    let mut settlements = Vec::new();
    let mut vouchers = Vec::new();
    let mut last = i64::MAX;
    for row in rows {
        let market = row["market"].as_str().filter(|m| is_canonical_id(m)).ok_or_else(bad)?;
        let dt = chrono::DateTime::parse_from_rfc3339(row["time"].as_str().ok_or_else(bad)?)
            .map_err(|_| bad())?;
        let ts = dt.timestamp_millis();
        if ts <= 0 || ts > last {return Err(bad());}
        last = ts;
        if ts < since {continue;}
        // The signed amount already expresses the payment from this account's perspective.
        let amount = parse_signed_fixed_1e8(&row["amount"])?;
        let symbol = normalize_symbol(market);
        if symbol.is_empty() {return Err(bad());}
        let settlement_id = format!(
            "account:ondo:{market}:{}:{}",
            dt.timestamp(),
            dt.timestamp_subsec_nanos()
        );
        let currency = scalar_id(row.get("currency").or_else(|| row.get("asset")))
            .map(|c| normalize_currency(&c))
            .unwrap_or_else(|| DEFAULT_CURRENCY.to_string());
        let funding_rate = first_present_val(Some(row), None, &["rate", "fundingRate", "funding_rate"])
            .and_then(|v| parse_signed_fixed_1e8(v).ok())
            .map(Rate::from_raw);
        let exchange_position_qty = first_present_val(Some(row), None, &["netQuantity", "size", "positionSize"])
            .and_then(|v| parse_signed_fixed_1e8(v).ok())
            .map(SignedQty::from_raw);
        vouchers.push(FundingVoucher {
            settlement_id: settlement_id.clone(),
            currency,
            funding_rate,
            exchange_position_qty,
            raw_voucher_json: row.to_string(),
        });
        let acct_id = if account.trim().is_empty() {
            crate::model::DEFAULT_ACCOUNT_ID.to_string()
        } else {
            account.trim().to_string()
        };
        settlements.push(FundingSettlement {
            environment: crate::model::DEFAULT_ACCOUNT_ENV.to_string(),
            venue: Venue::Ondo,
            account_id: acct_id,
            settlement_id,
            pair_id: None,
            symbol,
            amount_usd: Usd::from_raw(amount as i128),
            settle_ts_ms: ts,
        });
    }
    if last < since {next = None;}
    Ok(FundingSettlementPage {
        has_more: next.is_some(),
        next_cursor: next,
        settlements,
        has_missing_fields: false,
        vouchers,
    })
}

#[test]
fn cl_partial_ioc_is_terminal_only_with_confirmed_remainder_expiry() {
    let part = Qty::from_raw(65787038).unwrap();
    let qty = Qty::from_raw(1187000000).unwrap();
    assert!(bulk_ioc_terminal(OrderStatus::Cancelled,part,qty));
    assert!(!bulk_ioc_terminal(OrderStatus::PartiallyFilled,part,qty));
    assert!(!bulk_ioc_terminal(OrderStatus::Filled,part,qty));
    assert!(!bulk_ioc_terminal(OrderStatus::Cancelled,qty,qty));
    assert_eq!(bulk_verified_average(&[("fill",65787038,8429600000)],part.raw()),Some(8429600000));
}

#[test]
fn ondo_signed_funding_and_cursor_replay() {
    let raw=json!({"success":true,"result":[{"market":"WTI-USD.P","time":"2027-01-02T02:00:00.233119006Z","amount":"-0.006104"}],"pageInfo":{"nextCursor":"next"}});
    let page=decode_ondo_funding_page(&raw,"acct",0).unwrap();
    assert!(page.has_more);
    let f=&page.settlements[0];
    assert_eq!(f.symbol,"CL");
    assert_eq!(f.amount_usd.raw(),-610400);
    let again=decode_ondo_funding_page(&raw,"acct",f.settle_ts_ms).unwrap();
    assert_eq!(again.settlements[0].settlement_id,f.settlement_id);
    let old=decode_ondo_funding_page(&raw,"acct",f.settle_ts_ms+1).unwrap();
    assert!(old.settlements.is_empty() && !old.has_more);
}
