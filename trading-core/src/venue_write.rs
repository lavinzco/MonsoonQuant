//! Phase 2 Real-Protocol Write Gateways for All Four Enabled ARB5 Venues
//! (`Bulk`, `Lighter`, `EntropyHl`, `Ondo`).
//!
//! Architectural boundary (`monsoonquant-hft-playbook`):
//! - Rust (`trading-core`) owns execution gateways, order/cancel encoding, signing hooks,
//!   fixed-point precision quantization, atomic nonce sequencing, native `reduce_only` safety
//!   gates, HTTP 429 / business rate-limit backoff propagation, and unknown-receipt recovery
//!   in coordination with `FencedGateway`, `CutoverCoordinator`, and Phase 1's independent
//!   `ReadOnlyVenueGateway`.
//!
//! Safety invariants:
//! 1. **Dual-Switch Mainnet Write Gate (Fail-Closed Default)**: non-loopback endpoints are
//!    unconditionally refused unless BOTH `allow_mainnet_write == true` AND
//!    `confirmation_token == MAINNET_WRITE_CONFIRMATION_TOKEN` are explicitly provided.
//! 2. **Zero Implicit Secret Reads**: never reads `.env` or process environment variables;
//!    only accepts explicit isolated credentials or pluggable signer traits.
//! 3. **Native `reduce_only` Fail-Closed Default**: `supports_native_reduce_only()` defaults
//!    to `false` unless explicitly marked empirically verified (`native_reduce_only_verified`).
//! 4. **Lighter `sendTx` Non-Fill Defense**: `sendTx` returning `code == 200` + `tx_hash` ONLY
//!    yields `OrderStatus::Submitted` (with `cum_filled_qty = 0`), NEVER `Filled`, and cancel
//!    `sendTx` ONLY yields `CancelOrderReceipt::PendingCancel`, requiring independent read-only
//!    confirmation.

use crate::fixed::{Price, Qty, Usd, SCALE};
use crate::model::{
    AccountSnapshot, CancelOrderReceipt, CancelOrderRequest, FeeStatus, FillPage, GatewayError,
    OrderQueryReceipt, OrderQueryRequest, OrderStatus, OrderType, PlaceOrderReceipt,
    PlaceOrderRequest, Side, Venue, VenueGateway,
};
use crate::protocol_adapters::{
    decode_strict_cancel_response, normalize_ts_to_ms, parse_rate_limit_retry_after_ms,
    quantize_sig_figs_price, VenueBackoffTracker,
};
use crate::readonly_reconcile::{
    check_ondo_envelope, classify_http_json, hex_encode_lower, hmac_sha256, http_request,
    is_canonical_id, parse_signed_fixed_1e8, parse_unsigned_fixed_1e8, sha256,
    sign_lighter_readonly_token, sign_ondo_hmac, ReadOnlyVenueGateway,
};
use rustc_hash::FxHashMap;
use serde_json::{json, Value};
use std::net::IpAddr;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Second-switch confirmation token required alongside `allow_mainnet_write = true`.
pub const MAINNET_WRITE_CONFIRMATION_TOKEN: &str = "CONFIRM_MAINNET_WRITE_EXPLICIT";

// ============================================================================
// 1. Dual-Switch Mainnet Write Gate & Market Precision Specs
// ============================================================================

/// Explicit dual-switch authorization required before any non-loopback write endpoint can be used.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MainnetWriteAuthorization {
    pub allow_mainnet_write: bool,
    pub confirmation_token: String,
}

impl MainnetWriteAuthorization {
    pub fn is_authorized(&self) -> bool {
        self.allow_mainnet_write && self.confirmation_token == MAINNET_WRITE_CONFIRMATION_TOKEN
    }
}

/// Endpoint safety guard for write gateways. Defaults to loopback-only (`127.0.0.1` / `localhost`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WriteEndpointPolicy {
    pub mainnet_auth: Option<MainnetWriteAuthorization>,
}

impl WriteEndpointPolicy {
    pub fn loopback_only() -> Self {
        Self { mainnet_auth: None }
    }

    pub fn parse_write_host_port(
        &self,
        raw_url: &str,
    ) -> Result<(String, u16, String, bool), GatewayError> {
        let trimmed = raw_url.trim().trim_end_matches('/');
        let mainnet_ok = self
            .mainnet_auth
            .as_ref()
            .is_some_and(MainnetWriteAuthorization::is_authorized);

        let (use_tls, rest) = if let Some(r) = trimmed.strip_prefix("http://") {
            (false, r)
        } else if let Some(r) = trimmed.strip_prefix("https://") {
            if !mainnet_ok {
                return Err(GatewayError::BusinessError(format!(
                    "WRITE_MAINNET_DUAL_SWITCH_REQUIRED: refusing non-loopback write url '{trimmed}'"
                )));
            }
            #[cfg(not(feature = "live-gateway"))]
            {
                let _ = r;
                return Err(GatewayError::Transport(
                    "WRITE_MAINNET_TLS_UNWIRED: offline Rust loopback client does not open external TLS sockets".into(),
                ));
            }
            #[cfg(feature = "live-gateway")]
            {
                (true, r)
            }
        } else {
            return Err(GatewayError::Malformed(format!(
                "unsupported write url scheme: '{trimmed}'"
            )));
        };

        let (authority, base_path) = match rest.split_once('/') {
            Some((a, p)) => (a, format!("/{p}")),
            None => (rest, String::new()),
        };
        let (host_raw, port) = if let Some((h, port_str)) = authority.rsplit_once(':') {
            let p: u16 = port_str.parse().map_err(|_| {
                GatewayError::Malformed(format!("invalid port in write url '{trimmed}'"))
            })?;
            (h, p)
        } else if use_tls {
            (authority, 443u16)
        } else {
            return Err(GatewayError::Malformed(format!(
                "missing explicit port in write url '{trimmed}'"
            )));
        };
        let host_clean = host_raw.trim_start_matches('[').trim_end_matches(']');
        if host_clean.is_empty()
            || host_clean
                .chars()
                .any(|c| c.is_whitespace() || c.is_control())
        {
            return Err(GatewayError::Malformed(format!(
                "invalid host in write url '{trimmed}'"
            )));
        }

        let is_loopback = host_clean.eq_ignore_ascii_case("localhost")
            || host_clean
                .parse::<IpAddr>()
                .is_ok_and(|ip| ip.is_loopback());
        if !is_loopback {
            if !mainnet_ok {
                return Err(GatewayError::BusinessError(format!(
                    "WRITE_MAINNET_DUAL_SWITCH_REQUIRED: refusing non-loopback write host '{host_clean}'"
                )));
            }
            if !use_tls {
                return Err(GatewayError::Transport(format!(
                    "WRITE_MAINNET_UNENCRYPTED_REFUSED: refusing plaintext http to remote host '{host_clean}'"
                )));
            }
        }
        Ok((host_clean.to_string(), port, base_path, use_tls))
    }
}

/// Venue-specific market contract metadata for strict precision quantization & routing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VenueMarketSpec {
    pub raw_symbol: String,
    pub market_id: String,
    pub tick_size: Price,
    pub step_size: Qty,
    /// Size decimals for Hyperliquid / EntropyHl `6 - sz_decimals` wire rule.
    pub sz_decimals: u32,
}

/// Quantize `(price, qty)` conservatively to venue grid, rejecting zero/negative or below-step orders.
pub fn quantize_order_for_venue(
    venue: Venue,
    spec: &VenueMarketSpec,
    side: Side,
    _order_type: OrderType,
    price: Price,
    qty: Qty,
) -> Result<(Price, Qty), GatewayError> {
    if !price.is_positive() || !qty.is_positive() {
        return Err(GatewayError::BusinessError(
            "ORDER_INVALID_NON_POSITIVE_PRICE_OR_QTY".into(),
        ));
    }
    if !spec.tick_size.is_positive() || !spec.step_size.is_positive() {
        return Err(GatewayError::BusinessError(
            "MARKET_SPEC_INVALID_TICK_OR_STEP".into(),
        ));
    }
    let q_qty = qty.quantize_floor(spec.step_size);
    if !q_qty.is_positive() {
        return Err(GatewayError::BusinessError(format!(
            "ORDER_QTY_BELOW_STEP_SIZE: qty={qty} step={}",
            spec.step_size
        )));
    }
    let mut q_px = match side {
        Side::Buy => price.quantize_floor(spec.tick_size),
        Side::Sell => price.quantize_ceil(spec.tick_size),
    };
    if venue == Venue::EntropyHl {
        let max_dec = 6u32.saturating_sub(spec.sz_decimals.min(6));
        q_px = quantize_sig_figs_price(q_px, 5, max_dec, side);
    }
    if q_px.quantize_floor(spec.tick_size) != q_px {
        return Err(GatewayError::BusinessError(
            "PRICE_PRECISION_INCOMPATIBLE_WITH_TICK".into(),
        ));
    }
    if !q_px.is_positive() {
        return Err(GatewayError::BusinessError(format!(
            "ORDER_PRICE_BELOW_TICK: price={price} tick={}",
            spec.tick_size
        )));
    }
    Ok((q_px, q_qty))
}

/// Exact integer-scaled `10^8` decimal string formatter with zero trailing zeros & zero float dust.
pub fn format_fixed_1e8(raw: i64) -> String {
    if raw == 0 {
        return "0".to_string();
    }
    let neg = raw < 0;
    let abs = raw.unsigned_abs();
    let whole = abs / (SCALE as u64);
    let frac = abs % (SCALE as u64);
    let mut out = if neg {
        format!("-{whole}")
    } else {
        whole.to_string()
    };
    if frac > 0 {
        let frac_str = format!("{frac:08}");
        let trimmed = frac_str.trim_end_matches('0');
        out.push('.');
        out.push_str(trimmed);
    }
    out
}

/// Deterministic 31-bit positive integer mapping from canonical `client_order_id` to Lighter
/// `client_order_index` (parses numeric CIDs directly, hashes non-numeric CIDs deterministically).
pub fn derive_lighter_client_order_index(client_order_id: &str) -> i64 {
    if let Ok(n) = client_order_id.trim().parse::<i64>() {
        if n > 0 && n <= i32::MAX as i64 {
            return n;
        }
    }
    let digest = sha256(client_order_id.as_bytes());
    let u = u32::from_be_bytes([digest[0], digest[1], digest[2], digest[3]]) & 0x7FFF_FFFF;
    if u == 0 {
        1
    } else {
        u as i64
    }
}

// ============================================================================
// 2. Pluggable Signer Traits & Isolated Offline Test Signers
// ============================================================================

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BulkSignedEnvelope {
    pub account_pubkey: String,
    pub nonce_ns: u64,
    pub signature: String,
}

/// Pluggable Bulk write action signer (production binds `bulk-keychain` Ed25519 `Signer`).
pub trait BulkOrderSigner: Send + Sync {
    fn account_pubkey(&self) -> &str;
    fn sign_action(&self, action_bytes: &[u8], nonce_ns: u64) -> Result<BulkSignedEnvelope, GatewayError>;

    /// Optional direct official `bulk-keychain` signed order wire payload for mainnet `POST /api/v1/order`.
    fn sign_live_order_payload(
        &self,
        _raw_symbol: &str,
        _side: Side,
        _order_type: OrderType,
        _price: Price,
        _qty: Qty,
        _reduce_only: bool,
    ) -> Option<Result<Value, GatewayError>> {
        None
    }

    /// Optional direct official `bulk-keychain` signed cancel wire payload for mainnet `POST /api/v1/order`.
    fn sign_live_cancel_payload(
        &self,
        _raw_symbol: &str,
        _exchange_order_id: Option<&str>,
    ) -> Option<Result<Value, GatewayError>> {
        None
    }
}

/// Isolated offline deterministic HMAC signer for Bulk loopback mock contract verification.
#[derive(Debug, Clone)]
pub struct DeterministicBulkTestSigner {
    account_pubkey: String,
    secret: Vec<u8>,
}

impl DeterministicBulkTestSigner {
    pub fn new(account_pubkey: impl Into<String>, secret: Vec<u8>) -> Self {
        Self {
            account_pubkey: account_pubkey.into(),
            secret,
        }
    }

    pub fn verify(secret: &[u8], pubkey: &str, nonce_ns: u64, action_bytes: &[u8], sig: &str) -> bool {
        let digest = hex_encode_lower(&sha256(action_bytes));
        let preimage = format!("BULK-WRITE-V1\n{pubkey}\n{nonce_ns}\n{digest}");
        let expected = hex_encode_lower(&hmac_sha256(secret, preimage.as_bytes()));
        expected == sig.trim().to_ascii_lowercase()
    }
}

impl BulkOrderSigner for DeterministicBulkTestSigner {
    fn account_pubkey(&self) -> &str {
        &self.account_pubkey
    }

    fn sign_action(&self, action_bytes: &[u8], nonce_ns: u64) -> Result<BulkSignedEnvelope, GatewayError> {
        let digest = hex_encode_lower(&sha256(action_bytes));
        let preimage = format!(
            "BULK-WRITE-V1\n{}\n{}\n{}",
            self.account_pubkey, nonce_ns, digest
        );
        let sig = hex_encode_lower(&hmac_sha256(&self.secret, preimage.as_bytes()));
        Ok(BulkSignedEnvelope {
            account_pubkey: self.account_pubkey.clone(),
            nonce_ns,
            signature: sig,
        })
    }
}

/// Exact 19-arg parameter set mirroring `elliottech/lighter-go` v2 C-ABI `SignCreateOrder`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LighterCreateOrderSignParams {
    pub market_index: i64,
    pub client_order_index: i64,
    pub base_amount: i64,
    pub price_int: i32,
    pub is_ask: bool,
    pub order_type: OrderType,
    pub reduce_only: bool,
    pub nonce: i64,
    pub api_key_index: i32,
    pub account_index: i64,
}

/// Exact 6-arg parameter set mirroring `elliottech/lighter-go` v2 C-ABI `SignCancelOrder`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LighterCancelOrderSignParams {
    pub market_index: i64,
    pub order_index: i64,
    pub nonce: i64,
    pub api_key_index: i32,
    pub account_index: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LighterSignedTx {
    pub tx_type: u8,
    pub tx_info_json: String,
    pub tx_hash: String,
}

/// Pluggable Lighter transaction signer (production binds `elliottech/lighter-go` v2 C-ABI).
pub trait LighterTxSigner: Send + Sync {
    fn account_index(&self) -> i64;
    fn api_key_index(&self) -> i32;
    fn sign_create_order(&self, p: &LighterCreateOrderSignParams) -> Result<LighterSignedTx, GatewayError>;
    fn sign_cancel_order(&self, p: &LighterCancelOrderSignParams) -> Result<LighterSignedTx, GatewayError>;
    fn create_auth_token(&self, deadline_sec: i64) -> Result<String, GatewayError>;
}

/// Isolated offline deterministic signer for Lighter loopback mock contract verification.
#[derive(Debug, Clone)]
pub struct DeterministicLighterTestSigner {
    account_index: i64,
    api_key_index: i32,
    secret: Vec<u8>,
}

impl DeterministicLighterTestSigner {
    pub fn new(account_index: i64, api_key_index: i32, secret: Vec<u8>) -> Self {
        Self {
            account_index,
            api_key_index,
            secret,
        }
    }

    pub fn verify_tx_info(secret: &[u8], tx_type: u8, tx_info: &Value) -> bool {
        let Some(sig) = tx_info.get("sig").and_then(Value::as_str) else {
            return false;
        };
        let preimage = match tx_type {
            14 => format!(
                "LT-CREATE:{}:{}:{}:{}:{}:{}:{}:{}",
                tx_info.get("account_index").and_then(Value::as_i64).unwrap_or(-1),
                tx_info.get("api_key_index").and_then(Value::as_i64).unwrap_or(-1),
                tx_info.get("market_index").and_then(Value::as_i64).unwrap_or(-1),
                tx_info.get("client_order_index").and_then(Value::as_i64).unwrap_or(-1),
                tx_info.get("base_amount").and_then(Value::as_i64).unwrap_or(-1),
                tx_info.get("price").and_then(Value::as_i64).unwrap_or(-1),
                tx_info.get("reduce_only").and_then(Value::as_i64).unwrap_or(-1),
                tx_info.get("nonce").and_then(Value::as_i64).unwrap_or(-1),
            ),
            15 => format!(
                "LT-CANCEL:{}:{}:{}:{}:{}",
                tx_info.get("account_index").and_then(Value::as_i64).unwrap_or(-1),
                tx_info.get("api_key_index").and_then(Value::as_i64).unwrap_or(-1),
                tx_info.get("market_index").and_then(Value::as_i64).unwrap_or(-1),
                tx_info.get("order_index").and_then(Value::as_i64).unwrap_or(-1),
                tx_info.get("nonce").and_then(Value::as_i64).unwrap_or(-1),
            ),
            _ => return false,
        };
        let expected = hex_encode_lower(&hmac_sha256(secret, preimage.as_bytes()));
        expected == sig.trim().to_ascii_lowercase()
    }
}

impl LighterTxSigner for DeterministicLighterTestSigner {
    fn account_index(&self) -> i64 {
        self.account_index
    }

    fn api_key_index(&self) -> i32 {
        self.api_key_index
    }

    fn sign_create_order(&self, p: &LighterCreateOrderSignParams) -> Result<LighterSignedTx, GatewayError> {
        let tif = match p.order_type {
            OrderType::Alo => 2,
            OrderType::Ioc => 0,
            OrderType::Gtc => 1,
        };
        let ro_i = if p.reduce_only { 1 } else { 0 };
        let preimage = format!(
            "LT-CREATE:{}:{}:{}:{}:{}:{}:{}:{}",
            p.account_index,
            p.api_key_index,
            p.market_index,
            p.client_order_index,
            p.base_amount,
            p.price_int,
            ro_i,
            p.nonce
        );
        let sig = hex_encode_lower(&hmac_sha256(&self.secret, preimage.as_bytes()));
        let tx_hash = format!("0x{}", &hex_encode_lower(&sha256(preimage.as_bytes()))[..32]);
        let tx_info = json!({
            "account_index": p.account_index,
            "api_key_index": p.api_key_index,
            "market_index": p.market_index,
            "client_order_index": p.client_order_index,
            "base_amount": p.base_amount,
            "price": p.price_int,
            "is_ask": if p.is_ask { 1 } else { 0 },
            "order_type": 0,
            "time_in_force": tif,
            "reduce_only": ro_i,
            "nonce": p.nonce,
            "sig": sig,
        });
        Ok(LighterSignedTx {
            tx_type: 14,
            tx_info_json: tx_info.to_string(),
            tx_hash,
        })
    }

    fn sign_cancel_order(&self, p: &LighterCancelOrderSignParams) -> Result<LighterSignedTx, GatewayError> {
        let preimage = format!(
            "LT-CANCEL:{}:{}:{}:{}:{}",
            p.account_index, p.api_key_index, p.market_index, p.order_index, p.nonce
        );
        let sig = hex_encode_lower(&hmac_sha256(&self.secret, preimage.as_bytes()));
        let tx_hash = format!("0x{}", &hex_encode_lower(&sha256(preimage.as_bytes()))[..32]);
        let tx_info = json!({
            "account_index": p.account_index,
            "api_key_index": p.api_key_index,
            "market_index": p.market_index,
            "order_index": p.order_index,
            "nonce": p.nonce,
            "sig": sig,
        });
        Ok(LighterSignedTx {
            tx_type: 15,
            tx_info_json: tx_info.to_string(),
            tx_hash,
        })
    }

    fn create_auth_token(&self, deadline_sec: i64) -> Result<String, GatewayError> {
        Ok(sign_lighter_readonly_token(
            &self.secret,
            deadline_sec,
            self.account_index,
            self.api_key_index,
        ))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntropyL1Signature {
    pub r: String,
    pub s: String,
    pub v: u8,
}

/// Pluggable Hyperliquid / EntropyHl L1 Phantom Agent EIP-712 signer
/// (production binds `rmp-serde` + Keccak-256 + `k256` secp256k1 recoverable signature).
pub trait EntropyEip712Signer: Send + Sync {
    fn user_address(&self) -> &str;
    fn vault_address(&self) -> Option<&str>;
    fn sign_l1_action(
        &self,
        action: &Value,
        nonce_ms: u64,
        is_mainnet: bool,
    ) -> Result<EntropyL1Signature, GatewayError>;

    /// Optional typed Hyperliquid L1 order signing preserving exact msgpack field order
    /// (`type` before `orders` before `grouping`) for mainnet `POST /exchange`.
    #[allow(clippy::too_many_arguments)]
    fn sign_live_order_payload(
        &self,
        _asset_id: u32,
        _is_buy: bool,
        _price_str: &str,
        _size_str: &str,
        _reduce_only: bool,
        _tif: &str,
        _nonce_ms: u64,
        _is_mainnet: bool,
    ) -> Option<Result<Value, GatewayError>> {
        None
    }

    /// Optional typed Hyperliquid L1 cancel signing preserving exact msgpack field order
    /// (`type` before `cancels`) for mainnet `POST /exchange`.
    fn sign_live_cancel_payload(
        &self,
        _asset_id: u32,
        _oid: u64,
        _nonce_ms: u64,
        _is_mainnet: bool,
    ) -> Option<Result<Value, GatewayError>> {
        None
    }
}

/// Isolated offline deterministic L1 action signer for EntropyHl loopback mock contract verification.
#[derive(Debug, Clone)]
pub struct DeterministicEntropyTestSigner {
    user_address: String,
    vault_address: Option<String>,
    secret: Vec<u8>,
}

impl DeterministicEntropyTestSigner {
    pub fn new(
        user_address: impl Into<String>,
        vault_address: Option<String>,
        secret: Vec<u8>,
    ) -> Self {
        Self {
            user_address: user_address.into().to_ascii_lowercase(),
            vault_address,
            secret,
        }
    }

    pub fn verify_exchange_payload(
        secret: &[u8],
        user_address: &str,
        payload: &Value,
        is_mainnet: bool,
    ) -> bool {
        let Some(action) = payload.get("action") else {
            return false;
        };
        let Some(nonce) = payload.get("nonce").and_then(Value::as_u64) else {
            return false;
        };
        let vault = payload.get("vaultAddress").and_then(Value::as_str);
        let Some(sig) = payload.get("signature") else {
            return false;
        };
        let expected = Self::compute(secret, user_address, action, nonce, vault, is_mainnet);
        sig.get("r").and_then(Value::as_str) == Some(expected.r.as_str())
            && sig.get("s").and_then(Value::as_str) == Some(expected.s.as_str())
            && sig.get("v").and_then(Value::as_u64) == Some(expected.v as u64)
    }

    fn compute(
        secret: &[u8],
        user_address: &str,
        action: &Value,
        nonce_ms: u64,
        vault: Option<&str>,
        is_mainnet: bool,
    ) -> EntropyL1Signature {
        let source = if is_mainnet { "a" } else { "b" };
        let pre_r = format!(
            "HL-L1-R|{}|{}|{}|{}|{}",
            user_address.to_ascii_lowercase(),
            source,
            nonce_ms,
            vault.unwrap_or(""),
            action
        );
        let pre_s = format!("HL-L1-S|{pre_r}");
        let r = format!("0x{}", hex_encode_lower(&hmac_sha256(secret, pre_r.as_bytes())));
        let s = format!("0x{}", hex_encode_lower(&hmac_sha256(secret, pre_s.as_bytes())));
        EntropyL1Signature { r, s, v: 27 }
    }
}

impl EntropyEip712Signer for DeterministicEntropyTestSigner {
    fn user_address(&self) -> &str {
        &self.user_address
    }

    fn vault_address(&self) -> Option<&str> {
        self.vault_address.as_deref()
    }

    fn sign_l1_action(
        &self,
        action: &Value,
        nonce_ms: u64,
        is_mainnet: bool,
    ) -> Result<EntropyL1Signature, GatewayError> {
        Ok(Self::compute(
            &self.secret,
            &self.user_address,
            action,
            nonce_ms,
            self.vault_address.as_deref(),
            is_mainnet,
        ))
    }
}

/// Pluggable Ondo Perps HMAC-SHA256 signer (real RFC 4231 production algorithm included!).
pub trait OndoHmacSigner: Send + Sync {
    fn api_key_id(&self) -> &str;
    fn sign_request(&self, ts_ms: i64, method: &str, path_with_query: &str, body: &str) -> String;
}

/// Real production RFC 4231 HMAC-SHA256 signer for Ondo Perps (`ONDO-KEY-ID`/`ONDO-TIMESTAMP`/`ONDO-SIGN`).
#[derive(Debug, Clone)]
pub struct RealOndoHmacSigner {
    api_key_id: String,
    api_secret: String,
}

impl RealOndoHmacSigner {
    pub fn new(api_key_id: impl Into<String>, api_secret: impl Into<String>) -> Result<Self, GatewayError> {
        let key_id = api_key_id.into();
        let secret = api_secret.into();
        if !is_canonical_id(&key_id) || secret.trim().is_empty() {
            return Err(GatewayError::Malformed(
                "invalid Ondo API credentials".into(),
            ));
        }
        Ok(Self {
            api_key_id: key_id,
            api_secret: secret,
        })
    }
}

impl OndoHmacSigner for RealOndoHmacSigner {
    fn api_key_id(&self) -> &str {
        &self.api_key_id
    }

    fn sign_request(&self, ts_ms: i64, method: &str, path_with_query: &str, body: &str) -> String {
        sign_ondo_hmac(&self.api_secret, ts_ms, method, path_with_query, body)
    }
}

/// Venue-specific write credentials & pluggable signer binding.
pub enum WriteVenueSigner {
    Bulk(Arc<dyn BulkOrderSigner>),
    Lighter {
        signer: Arc<dyn LighterTxSigner>,
        account_id_label: String,
    },
    EntropyHl {
        signer: Arc<dyn EntropyEip712Signer>,
        hip3_dex: Option<String>,
    },
    Ondo {
        signer: Arc<dyn OndoHmacSigner>,
        account_id_label: String,
    },
}

impl WriteVenueSigner {
    pub fn venue(&self) -> Venue {
        match self {
            WriteVenueSigner::Bulk(_) => Venue::Bulk,
            WriteVenueSigner::Lighter { .. } => Venue::Lighter,
            WriteVenueSigner::EntropyHl { .. } => Venue::EntropyHl,
            WriteVenueSigner::Ondo { .. } => Venue::Ondo,
        }
    }

    pub fn account_id(&self) -> String {
        match self {
            WriteVenueSigner::Bulk(s) => s.account_pubkey().to_string(),
            WriteVenueSigner::Lighter {
                account_id_label, ..
            } => account_id_label.clone(),
            WriteVenueSigner::EntropyHl { signer, .. } => {
                signer.user_address().to_ascii_lowercase()
            }
            WriteVenueSigner::Ondo {
                account_id_label, ..
            } => account_id_label.clone(),
        }
    }
}

// ============================================================================
// 3. RealProtocolWriteGateway (Implements VenueGateway for All 4 Venues)
// ============================================================================

/// Configuration for `RealProtocolWriteGateway`.
pub struct WriteGatewayConfig {
    pub rest_url: String,
    pub policy: WriteEndpointPolicy,
    pub signer: WriteVenueSigner,
    pub readonly: Arc<ReadOnlyVenueGateway>,
    pub markets: FxHashMap<String, VenueMarketSpec>,
    /// STRICTLY `false` by default! Must ONLY be enabled after empirical exchange verification
    /// that native `reduce_only` atomically prevents position flips under concurrent fills.
    pub native_reduce_only_verified: bool,
    pub timeout: Duration,
    pub initial_now_ms: i64,
}

/// Unified real-protocol write + read-only reconciliation gateway for `Bulk`, `Lighter`,
/// `EntropyHl`, and `Ondo`. Directly wraps inside `FencedGateway` & `ExecutionManager`.
pub struct RealProtocolWriteGateway {
    host: String,
    port: u16,
    base_path: String,
    is_mainnet: bool,
    signer: WriteVenueSigner,
    readonly: Arc<ReadOnlyVenueGateway>,
    markets: FxHashMap<String, VenueMarketSpec>,
    native_reduce_only_verified: bool,
    timeout: Duration,
    ready: AtomicBool,
    clock_ms: AtomicI64,
    nonce_seq: AtomicU64,
    /// Lighter atomic nonce (`-1` = uninitialized / invalidated -> forces `/api/v1/nextNonce` resync).
    lighter_nonce: AtomicI64,
    lighter_nonce_resyncs: AtomicU64,
    backoff: Mutex<VenueBackoffTracker>,
}

impl RealProtocolWriteGateway {
    pub fn new(cfg: WriteGatewayConfig) -> Result<Self, GatewayError> {
        let venue = cfg.signer.venue();
        if cfg.readonly.venue() != venue {
            return Err(GatewayError::Malformed(format!(
                "write gateway venue {venue} != readonly gateway venue {}",
                cfg.readonly.venue()
            )));
        }
        let account_id = cfg.signer.account_id();
        if !is_canonical_id(&account_id) {
            return Err(GatewayError::Malformed(format!(
                "non-canonical write gateway account_id '{account_id}'"
            )));
        }
        if cfg.readonly.account_id().as_deref() != Some(account_id.as_str()) {
            return Err(GatewayError::BusinessError(format!(
                "WRITE_READONLY_ACCOUNT_MISMATCH: write='{account_id}' readonly={:?}",
                cfg.readonly.account_id()
            )));
        }
        let (host, port, base_path, is_mainnet) = cfg.policy.parse_write_host_port(&cfg.rest_url)?;
        if venue == Venue::Lighter {
            let mut mid_map = FxHashMap::default();
            for (sym, spec) in &cfg.markets {
                if !spec.market_id.trim().is_empty() {
                    mid_map.insert(spec.market_id.clone(), sym.clone());
                }
            }
            if !mid_map.is_empty() {
                cfg.readonly.register_lighter_market_symbols(&mid_map);
            }
        }
        Ok(Self {
            host,
            port,
            base_path,
            is_mainnet,
            signer: cfg.signer,
            readonly: cfg.readonly,
            markets: cfg.markets,
            native_reduce_only_verified: cfg.native_reduce_only_verified,
            timeout: cfg.timeout,
            ready: AtomicBool::new(true),
            clock_ms: AtomicI64::new(cfg.initial_now_ms),
            nonce_seq: AtomicU64::new(1),
            lighter_nonce: AtomicI64::new(-1),
            lighter_nonce_resyncs: AtomicU64::new(0),
            backoff: Mutex::new(VenueBackoffTracker::new(500, 16_000)),
        })
    }

    pub fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::SeqCst);
    }

    pub fn set_clock_ms(&self, now_ms: i64) {
        self.clock_ms.store(now_ms, Ordering::SeqCst);
        self.readonly.set_clock_ms(now_ms);
    }

    pub fn readonly_gateway(&self) -> &Arc<ReadOnlyVenueGateway> {
        &self.readonly
    }

    pub fn lighter_nonce_resync_count(&self) -> u64 {
        self.lighter_nonce_resyncs.load(Ordering::SeqCst)
    }

    pub fn is_rate_limited_now(&self) -> bool {
        let now = self.now_ms();
        self.backoff
            .lock()
            .map(|b| b.is_backed_off(self.venue(), now))
            .unwrap_or(false)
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

    fn spec_for(&self, symbol: &str) -> Result<&VenueMarketSpec, GatewayError> {
        self.markets.get(symbol).ok_or_else(|| {
            GatewayError::BusinessError(format!(
                "UNKNOWN_MARKET_SPEC: venue={} symbol='{symbol}'",
                self.venue()
            ))
        })
    }

    fn record_rate_limit(&self, retry_after_ms: Option<i64>, message: String) -> GatewayError {
        let now = self.now_ms();
        let effective = retry_after_ms.unwrap_or(500).max(500);
        if let Ok(mut b) = self.backoff.lock() {
            let _ = b.on_rate_limited(self.venue(), now, Some(effective));
        }
        GatewayError::RateLimited {
            retry_after_ms: Some(effective),
            message,
        }
    }

    fn record_http_success(&self) {
        if let Ok(mut b) = self.backoff.lock() {
            b.on_success(self.venue());
        }
    }

    fn validate_place_request(&self, req: &PlaceOrderRequest) -> Result<(&VenueMarketSpec, Price, Qty), GatewayError> {
        if req.venue != self.venue() {
            return Err(GatewayError::BusinessError(format!(
                "VENUE_MISMATCH: req={} gw={}",
                req.venue,
                self.venue()
            )));
        }
        if !is_canonical_id(&req.client_order_id) || !is_canonical_id(&req.symbol) {
            return Err(GatewayError::BusinessError(
                "NON_CANONICAL_ORDER_CID_OR_SYMBOL".into(),
            ));
        }
        if req.role.requires_reduce_only() && !req.reduce_only {
            return Err(GatewayError::BusinessError(
                "REDUCE_ONLY_ROLE_REQUIRES_REDUCE_ONLY_FLAG".into(),
            ));
        }
        let spec = self.spec_for(&req.symbol)?;
        let (q_px, q_qty) =
            quantize_order_for_venue(self.venue(), spec, req.side, req.order_type, req.price, req.qty)?;
        Ok((spec, q_px, q_qty))
    }

    // --- 1. BULK Write Protocol (`POST /api/v1/order`) ---

    fn bulk_place_order(
        &self,
        signer: &dyn BulkOrderSigner,
        req: &PlaceOrderRequest,
        spec: &VenueMarketSpec,
        q_px: Price,
        q_qty: Qty,
    ) -> Result<PlaceOrderReceipt, GatewayError> {
        let (headers, body) = if let Some(signed_res) = signer.sign_live_order_payload(
            &spec.raw_symbol,
            req.side,
            req.order_type,
            q_px,
            q_qty,
            req.reduce_only,
        ) {
            let signed_val = signed_res?;
            let body = serde_json::to_vec(&signed_val)
                .map_err(|e| GatewayError::Malformed(format!("marshal bulk live order: {e}")))?;
            (vec![("Content-Type".into(), "application/json".into())], body)
        } else {
            let tif = match req.order_type {
                OrderType::Alo => "ALO",
                OrderType::Ioc => "IOC",
                OrderType::Gtc => "GTC",
            };
            let action = json!({
                "type": "order",
                "orders": [{
                    "symbol": spec.raw_symbol,
                    "isBuy": req.side == Side::Buy,
                    "price": format_fixed_1e8(q_px.raw()),
                    "size": format_fixed_1e8(q_qty.raw()),
                    "tif": tif,
                    "reduceOnly": req.reduce_only,
                    "clientOrderId": req.client_order_id,
                }]
            });
            let action_bytes = serde_json::to_vec(&action)
                .map_err(|e| GatewayError::Malformed(format!("marshal bulk order action: {e}")))?;
            let nonce_ns = (self.now_ms().max(1) as u64)
                .saturating_mul(1_000_000)
                .saturating_add(self.nonce_seq.fetch_add(1, Ordering::SeqCst));
            let signed = signer.sign_action(&action_bytes, nonce_ns)?;
            let body = serde_json::to_vec(&json!({
                "account": signed.account_pubkey,
                "nonce": signed.nonce_ns,
                "signature": signed.signature,
                "action": action,
            }))
            .map_err(|e| GatewayError::Malformed(format!("marshal bulk signed body: {e}")))?;
            let headers = vec![
                ("Content-Type".into(), "application/json".into()),
                ("X-BULK-PUBKEY".into(), signed.account_pubkey),
                ("X-BULK-NONCE".into(), signed.nonce_ns.to_string()),
                ("X-BULK-SIGNATURE".into(), signed.signature),
            ];
            (headers, body)
        };
        let sent = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default().as_millis() as i64;
        let resp = http_request(
            self.is_mainnet,
            &self.host,
            self.port,
            "POST",
            &self.full_path("/api/v1/order"),
            &headers,
            Some(&body),
            self.timeout,
        )?;
        let val = self.handle_write_http_json(Venue::Bulk, resp)?;
        let result = decode_bulk_place_receipt(req, q_qty, &val, self.now_ms());
        if self.is_mainnet && req.order_type == OrderType::Ioc
            && (matches!(&result, Ok(r) if bulk_ioc_needs_history(r.status))
                || matches!(&result, Err(GatewayError::Malformed(s)) if
                    s.contains("RECEIPT_FILLED_QTY_CONTRADICTION") || s.contains("RECEIPT_OVERFILL"))) {
            for delay in [40, 220, 600] {
                std::thread::sleep(Duration::from_millis(delay));
                if let Some(r) = self.readonly.verified_bulk_ioc(req, q_qty, q_px, sent) {
                    validate_place_receipt_consistency(req, q_qty, &r)?;
                    return Ok(r);
                }
            }
            if matches!(&result, Ok(r) if bulk_ioc_needs_history(r.status)) {
                // Never bind the acknowledgement ID of an unresolved IOC as a resting order.
                return Err(GatewayError::TimeoutUnknown("Bulk IOC awaiting terminal evidence".into()));
            }
        }
        result
    }

    fn bulk_cancel_order(
        &self,
        signer: &dyn BulkOrderSigner,
        req: &CancelOrderRequest,
        spec: &VenueMarketSpec,
    ) -> Result<CancelOrderReceipt, GatewayError> {
        let (headers, body) = if let Some(signed_res) =
            signer.sign_live_cancel_payload(&spec.raw_symbol, req.exchange_order_id.as_deref())
        {
            let signed_val = signed_res?;
            let body = serde_json::to_vec(&signed_val)
                .map_err(|e| GatewayError::Malformed(format!("marshal bulk live cancel: {e}")))?;
            (vec![("Content-Type".into(), "application/json".into())], body)
        } else {
            let mut cancel_item = json!({
                "symbol": spec.raw_symbol,
                "clientOrderId": req.client_order_id,
            });
            if let Some(ref oid) = req.exchange_order_id {
                cancel_item["orderId"] = Value::String(oid.clone());
            }
            let action = json!({
                "type": "cancel",
                "cancels": [cancel_item],
            });
            let action_bytes = serde_json::to_vec(&action)
                .map_err(|e| GatewayError::Malformed(format!("marshal bulk cancel action: {e}")))?;
            let nonce_ns = (self.now_ms().max(1) as u64)
                .saturating_mul(1_000_000)
                .saturating_add(self.nonce_seq.fetch_add(1, Ordering::SeqCst));
            let signed = signer.sign_action(&action_bytes, nonce_ns)?;
            let body = serde_json::to_vec(&json!({
                "account": signed.account_pubkey,
                "nonce": signed.nonce_ns,
                "signature": signed.signature,
                "action": action,
            }))
            .map_err(|e| GatewayError::Malformed(format!("marshal bulk cancel body: {e}")))?;
            let headers = vec![
                ("Content-Type".into(), "application/json".into()),
                ("X-BULK-PUBKEY".into(), signed.account_pubkey),
                ("X-BULK-NONCE".into(), signed.nonce_ns.to_string()),
                ("X-BULK-SIGNATURE".into(), signed.signature),
            ];
            (headers, body)
        };
        let resp = http_request(
            self.is_mainnet,
            &self.host,
            self.port,
            "POST",
            &self.full_path("/api/v1/order"),
            &headers,
            Some(&body),
            self.timeout,
        )?;
        let val = self.handle_write_http_json(Venue::Bulk, resp)?;
        decode_bulk_cancel_receipt(&val)
    }

    // --- 2. LIGHTER Write Protocol (`GET /api/v1/nextNonce`, `POST /api/v1/sendTx`) ---

    fn lighter_next_nonce(&self, signer: &dyn LighterTxSigner) -> Result<i64, GatewayError> {
        let cur = self.lighter_nonce.load(Ordering::SeqCst);
        if cur >= 0 {
            return Ok(self.lighter_nonce.fetch_add(1, Ordering::SeqCst));
        }
        let target = format!(
            "{}?account_index={}&api_key_index={}",
            self.full_path("/api/v1/nextNonce"),
            signer.account_index(),
            signer.api_key_index()
        );
        let resp = http_request(
            self.is_mainnet,
            &self.host,
            self.port,
            "GET",
            &target,
            &[],
            None,
            self.timeout,
        )?;
        let val = self.handle_write_http_json(Venue::Lighter, resp)?;
        let fetched = val
            .get("nonce")
            .and_then(Value::as_i64)
            .filter(|n| *n >= 0)
            .ok_or_else(|| {
                GatewayError::Malformed(format!("Lighter /api/v1/nextNonce missing nonce: {val}"))
            })?;
        self.lighter_nonce.store(fetched + 1, Ordering::SeqCst);
        self.lighter_nonce_resyncs.fetch_add(1, Ordering::SeqCst);
        Ok(fetched)
    }

    fn lighter_invalidate_nonce(&self) {
        self.lighter_nonce.store(-1, Ordering::SeqCst);
    }

    fn lighter_send_tx(&self, tx_type: u8, tx_info_json: &str) -> Result<Value, GatewayError> {
        let (headers, body) = if self.is_mainnet {
            // Mainnet Lighter `/api/v1/sendTx` expects `application/x-www-form-urlencoded` form fields.
            let encoded = format!(
                "tx_type={}&tx_info={}",
                tx_type,
                percent_encode_form(tx_info_json)
            );
            (
                vec![(
                    "Content-Type".into(),
                    "application/x-www-form-urlencoded".into(),
                )],
                encoded.into_bytes(),
            )
        } else {
            let body = serde_json::to_vec(&json!({
                "tx_type": tx_type,
                "tx_info": tx_info_json,
            }))
            .map_err(|e| GatewayError::Malformed(format!("marshal lighter sendTx: {e}")))?;
            (vec![("Content-Type".into(), "application/json".into())], body)
        };
        let resp = match http_request(
            self.is_mainnet,
            &self.host,
            self.port,
            "POST",
            &self.full_path("/api/v1/sendTx"),
            &headers,
            Some(&body),
            self.timeout,
        ) {
            Ok(r) => r,
            Err(e) => {
                // Transport/timeout could mean nonce was or wasn't consumed -> force resync!
                self.lighter_invalidate_nonce();
                return Err(e);
            }
        };
        let val = match self.handle_write_http_json(Venue::Lighter, resp) {
            Ok(v) => v,
            Err(e) => {
                self.lighter_invalidate_nonce();
                return Err(e);
            }
        };
        // Nonce conflict (e.g. code 21706) -> invalidate cached nonce so next attempt resyncs!
        if let Some(code) = val.get("code").and_then(Value::as_i64) {
            if code == 21706 {
                self.lighter_invalidate_nonce();
            } else if code == 23000 || code == 429 {
                let retry_ms = parse_rate_limit_retry_after_ms(None, Some(&val));
                return Err(self.record_rate_limit(retry_ms, format!("Lighter business 429: {val}")));
            }
        }
        Ok(val)
    }

    fn lighter_place_order(
        &self,
        signer: &dyn LighterTxSigner,
        req: &PlaceOrderRequest,
        spec: &VenueMarketSpec,
        q_px: Price,
        q_qty: Qty,
    ) -> Result<PlaceOrderReceipt, GatewayError> {
        let market_index: i64 = spec.market_id.parse().map_err(|_| {
            GatewayError::BusinessError(format!("invalid Lighter numeric market_id '{}'", spec.market_id))
        })?;
        let base_amount = q_qty.raw() / spec.step_size.raw();
        let price_int = i32::try_from(q_px.raw() / spec.tick_size.raw()).map_err(|_| {
            GatewayError::BusinessError("Lighter integer price ticks overflow i32".into())
        })?;
        if base_amount <= 0 || price_int <= 0 {
            return Err(GatewayError::BusinessError(
                "Lighter quantized base_amount/price_int must be positive".into(),
            ));
        }
        let client_order_index = derive_lighter_client_order_index(&req.client_order_id);
        let nonce = self.lighter_next_nonce(signer)?;
        let signed = signer.sign_create_order(&LighterCreateOrderSignParams {
            market_index,
            client_order_index,
            base_amount,
            price_int,
            is_ask: req.side == Side::Sell,
            order_type: req.order_type,
            reduce_only: req.reduce_only,
            nonce,
            api_key_index: signer.api_key_index(),
            account_index: signer.account_index(),
        })?;
        let started = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        let val = self.lighter_send_tx(signed.tx_type, &signed.tx_info_json)?;
        let ack =
            decode_lighter_send_tx_place_receipt(req, client_order_index, &val, self.now_ms())?;
        if !self.is_mainnet || req.order_type != OrderType::Ioc {
            return Ok(ack);
        }
        // Submitted is not proof. Never resubmit. Only accept a fresh authenticated
        // terminal response for the same order; retain the original fence otherwise.
        let query = OrderQueryRequest {
            venue: Venue::Lighter,
            symbol: req.symbol.clone(),
            client_order_id: req.client_order_id.clone(),
            exchange_order_id: ack.exchange_order_id.clone(),
        };
        let wait = std::time::Instant::now();
        for delay in [80, 150, 270, 400, 500, 600, 700, 800] {
            if wait.elapsed() > std::time::Duration::from_millis(3500) {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(delay));
            match self.readonly.query_order(&query) {
                Ok(OrderQueryReceipt::NotFound) => continue,
                Ok(OrderQueryReceipt::Found(r)) => {
                    if !r.status.is_terminal() {
                        continue;
                    }
                    if r.venue != Venue::Lighter
                        || r.client_order_id != req.client_order_id
                        || !r
                            .exchange_order_id
                            .as_deref()
                            .is_some_and(|s| s.parse::<u64>().is_ok_and(|n| n > 0))
                        || r.ts_ms < started
                        || r.cum_filled_qty > q_qty
                        || (r.status == OrderStatus::Filled && r.cum_filled_qty != q_qty)
                        || !matches!(
                            r.status,
                            OrderStatus::Filled | OrderStatus::Cancelled | OrderStatus::Expired
                        )
                        || (r.cum_filled_qty.is_positive()
                            && (!r.avg_fill_px.is_positive()
                                || (req.side == Side::Buy && r.avg_fill_px > q_px)
                                || (req.side == Side::Sell && r.avg_fill_px < q_px)))
                    {
                        break;
                    }
                    return Ok(PlaceOrderReceipt {
                        client_order_id: r.client_order_id,
                        exchange_order_id: r.exchange_order_id,
                        status: r.status,
                        cum_filled_qty: r.cum_filled_qty,
                        avg_fill_px: r.avg_fill_px,
                        fee_status: r.fee_status,
                        ts_ms: r.ts_ms,
                        reason: Some("lighter_verified_ioc".into()),
                    });
                }
                _ => break,
            }
        }
        Ok(ack)
    }

    fn lighter_cancel_order(
        &self,
        signer: &dyn LighterTxSigner,
        req: &CancelOrderRequest,
        spec: &VenueMarketSpec,
    ) -> Result<CancelOrderReceipt, GatewayError> {
        let market_index: i64 = spec.market_id.parse().map_err(|_| {
            GatewayError::BusinessError(format!("invalid Lighter numeric market_id '{}'", spec.market_id))
        })?;
        // Resolve real numeric order_index if caller only has `cid:...` or `None`!
        let order_index: i64 = match req.exchange_order_id.as_deref() {
            Some(oid) if !oid.starts_with("cid:") && oid.parse::<i64>().is_ok() => {
                oid.parse::<i64>().unwrap()
            }
            _ => {
                let q = OrderQueryRequest {
                    venue: Venue::Lighter,
                    symbol: req.symbol.clone(),
                    client_order_id: req.client_order_id.clone(),
                    exchange_order_id: req.exchange_order_id.clone(),
                };
                match self.readonly.query_order(&q)? {
                    OrderQueryReceipt::Found(rep) => {
                        if rep.status == OrderStatus::Filled {
                            return Ok(CancelOrderReceipt::AlreadyFilled {
                                cum_filled_qty: rep.cum_filled_qty,
                                avg_fill_px: rep.avg_fill_px,
                                fee_status: rep.fee_status,
                            });
                        }
                        if rep.status.is_terminal() {
                            return Ok(CancelOrderReceipt::ConfirmedCancelled {
                                cum_filled_qty: Some(rep.cum_filled_qty),
                                avg_fill_px: if rep.cum_filled_qty.is_positive() {
                                    Some(rep.avg_fill_px)
                                } else {
                                    None
                                },
                                fee_status: rep.fee_status,
                            });
                        }
                        match rep.exchange_order_id.as_deref().and_then(|s| s.parse::<i64>().ok()) {
                            Some(n) => n,
                            None => {
                                return Ok(CancelOrderReceipt::PendingCancel {
                                    reason: Some("lighter_order_index_not_indexed_yet".into()),
                                });
                            }
                        }
                    }
                    OrderQueryReceipt::NotFound => {
                        return Ok(CancelOrderReceipt::NotFound {
                            reason: Some("lighter_cancel_lookup_not_found".into()),
                        });
                    }
                    OrderQueryReceipt::Unknown(msg) => {
                        return Ok(CancelOrderReceipt::PendingCancel { reason: Some(msg) });
                    }
                }
            }
        };

        let nonce = self.lighter_next_nonce(signer)?;
        let signed = signer.sign_cancel_order(&LighterCancelOrderSignParams {
            market_index,
            order_index,
            nonce,
            api_key_index: signer.api_key_index(),
            account_index: signer.account_index(),
        })?;
        let val = self.lighter_send_tx(signed.tx_type, &signed.tx_info_json)?;
        match val.get("code").and_then(Value::as_i64) {
            // Lighter sendTx cancel NEVER confirms terminal cancellation by itself!
            Some(200) => Ok(CancelOrderReceipt::PendingCancel {
                reason: Some("lighter_cancel_tx_submitted_pending_confirmation".into()),
            }),
            Some(code) => Ok(CancelOrderReceipt::Rejected {
                reason: format!("lighter_cancel_code_{code}: {val}"),
            }),
            None => Err(GatewayError::Malformed(format!(
                "Lighter cancel sendTx missing code: {val}"
            ))),
        }
    }

    // --- 3. ENTROPY_HL Write Protocol (`POST /exchange`) ---

    fn entropy_place_order(
        &self,
        signer: &dyn EntropyEip712Signer,
        hip3_dex: Option<&str>,
        req: &PlaceOrderRequest,
        spec: &VenueMarketSpec,
        q_px: Price,
        q_qty: Qty,
    ) -> Result<PlaceOrderReceipt, GatewayError> {
        let asset_id: u32 = spec.market_id.parse().map_err(|_| {
            GatewayError::BusinessError(format!("invalid EntropyHl numeric asset_id '{}'", spec.market_id))
        })?;
        let tif = match req.order_type {
            OrderType::Alo => "Alo",
            OrderType::Ioc => "Ioc",
            OrderType::Gtc => "Gtc",
        };
        let nonce_ms = (self.now_ms().max(1) as u64)
            .saturating_add(self.nonce_seq.fetch_add(1, Ordering::SeqCst));
        let price_str = format_fixed_1e8(q_px.raw());
        let size_str = format_fixed_1e8(q_qty.raw());
        let payload = if let Some(live_res) = signer.sign_live_order_payload(
            asset_id,
            req.side == Side::Buy,
            &price_str,
            &size_str,
            req.reduce_only,
            tif,
            nonce_ms,
            self.is_mainnet,
        ) {
            live_res?
        } else {
            let mut action = json!({
                "type": "order",
                "orders": [{
                    "a": asset_id,
                    "b": req.side == Side::Buy,
                    "p": price_str,
                    "s": size_str,
                    "r": req.reduce_only,
                    "t": { "limit": { "tif": tif } },
                    "c": req.client_order_id,
                }],
                "grouping": "na",
            });
            if let Some(dex) = hip3_dex {
                action["dex"] = Value::String(dex.to_string());
            }
            let sig = signer.sign_l1_action(&action, nonce_ms, self.is_mainnet)?;
            json!({
                "action": action,
                "nonce": nonce_ms,
                "signature": { "r": sig.r, "s": sig.s, "v": sig.v },
                "vaultAddress": signer.vault_address(),
            })
        };
        let body = serde_json::to_vec(&payload)
            .map_err(|e| GatewayError::Malformed(format!("marshal entropy order: {e}")))?;
        let headers = vec![("Content-Type".into(), "application/json".into())];
        let resp = http_request(
            self.is_mainnet,
            &self.host,
            self.port,
            "POST",
            &self.full_path("/exchange"),
            &headers,
            Some(&body),
            self.timeout,
        )?;
        let val = self.handle_write_http_json(Venue::EntropyHl, resp)?;
        decode_entropy_place_receipt(req, q_qty, &val, self.now_ms())
    }

    fn entropy_cancel_order(
        &self,
        signer: &dyn EntropyEip712Signer,
        hip3_dex: Option<&str>,
        req: &CancelOrderRequest,
        spec: &VenueMarketSpec,
    ) -> Result<CancelOrderReceipt, GatewayError> {
        let asset_id: u32 = spec.market_id.parse().map_err(|_| {
            GatewayError::BusinessError(format!("invalid EntropyHl numeric asset_id '{}'", spec.market_id))
        })?;
        let nonce_ms = (self.now_ms().max(1) as u64)
            .saturating_add(self.nonce_seq.fetch_add(1, Ordering::SeqCst));
        let oid_u64_opt = req
            .exchange_order_id
            .as_deref()
            .and_then(|s| s.parse::<u64>().ok());
        let payload = if let Some(oid_u64) = oid_u64_opt {
            if let Some(live_res) =
                signer.sign_live_cancel_payload(asset_id, oid_u64, nonce_ms, self.is_mainnet)
            {
                live_res?
            } else {
                let mut action = json!({
                    "type": "cancel",
                    "cancels": [{ "a": asset_id, "o": oid_u64 }],
                });
                if let Some(dex) = hip3_dex {
                    action["dex"] = Value::String(dex.to_string());
                }
                let sig = signer.sign_l1_action(&action, nonce_ms, self.is_mainnet)?;
                json!({
                    "action": action,
                    "nonce": nonce_ms,
                    "signature": { "r": sig.r, "s": sig.s, "v": sig.v },
                    "vaultAddress": signer.vault_address(),
                })
            }
        } else {
            let mut action = json!({
                "type": "cancelByCloid",
                "cancels": [{ "asset": asset_id, "cloid": req.client_order_id }],
            });
            if let Some(dex) = hip3_dex {
                action["dex"] = Value::String(dex.to_string());
            }
            let sig = signer.sign_l1_action(&action, nonce_ms, self.is_mainnet)?;
            json!({
                "action": action,
                "nonce": nonce_ms,
                "signature": { "r": sig.r, "s": sig.s, "v": sig.v },
                "vaultAddress": signer.vault_address(),
            })
        };
        let body = serde_json::to_vec(&payload)
            .map_err(|e| GatewayError::Malformed(format!("marshal entropy cancel: {e}")))?;
        let headers = vec![("Content-Type".into(), "application/json".into())];
        let resp = http_request(
            self.is_mainnet,
            &self.host,
            self.port,
            "POST",
            &self.full_path("/exchange"),
            &headers,
            Some(&body),
            self.timeout,
        )?;
        let val = self.handle_write_http_json(Venue::EntropyHl, resp)?;
        decode_entropy_cancel_receipt(&val)
    }

    // --- 4. ONDO Write Protocol (`POST /v1/perps/orders`, `DELETE /v1/perps/orders/{id}`) ---

    fn ondo_place_order(
        &self,
        signer: &dyn OndoHmacSigner,
        account_id_label: &str,
        req: &PlaceOrderRequest,
        spec: &VenueMarketSpec,
        q_px: Price,
        q_qty: Qty,
    ) -> Result<PlaceOrderReceipt, GatewayError> {
        let (tif, post_only) = match req.order_type {
            OrderType::Alo => ("GTC", true),
            OrderType::Ioc => ("IOC", false),
            OrderType::Gtc => ("GTC", false),
        };
        let body_val = json!({
            "market": spec.raw_symbol,
            "side": match req.side { Side::Buy => "buy", Side::Sell => "sell" },
            "type": "limit",
            "price": format_fixed_1e8(q_px.raw()),
            "size": format_fixed_1e8(q_qty.raw()),
            "timeInForce": tif,
            "postOnly": post_only,
            "reduceOnly": req.reduce_only,
            "clientOrderId": req.client_order_id,
        });
        let body_str = serde_json::to_string(&body_val)
            .map_err(|e| GatewayError::Malformed(format!("marshal ondo order: {e}")))?;
        let target = self.full_path("/v1/perps/orders");
        let ts = self.now_ms();
        let sig = signer.sign_request(ts, "POST", &target, &body_str);
        let headers = vec![
            ("Content-Type".into(), "application/json".into()),
            ("ONDO-KEY-ID".into(), signer.api_key_id().to_string()),
            ("ONDO-TIMESTAMP".into(), ts.to_string()),
            ("ONDO-SIGN".into(), sig),
            ("User-Agent".into(), "fhft-arb5-engine/1.0".into()),
        ];
        let resp = http_request(
            self.is_mainnet,
            &self.host,
            self.port,
            "POST",
            &target,
            &headers,
            Some(body_str.as_bytes()),
            self.timeout,
        )?;
        if ondo_post_only_rejected(req.order_type, resp.status, &resp.body) {
            return Err(GatewayError::BusinessError("ondo:post_only_has_match".into()));
        }
        let val = self.handle_write_http_json(Venue::Ondo, resp)?;
        check_ondo_envelope(&val, account_id_label).map_err(|e| {
            GatewayError::Malformed(format!("ONDO_PLACE_2XX_AMBIGUOUS_ENVELOPE: {e}"))
        })?;
        decode_ondo_place_receipt(req, q_qty, &val, self.now_ms())
    }

    fn ondo_cancel_order(
        &self,
        signer: &dyn OndoHmacSigner,
        account_id_label: &str,
        req: &CancelOrderRequest,
    ) -> Result<CancelOrderReceipt, GatewayError> {
        let oid = req
            .exchange_order_id
            .as_deref()
            .filter(|s| is_canonical_id(s) && is_safe_url_path_segment(s))
            .ok_or_else(|| {
                GatewayError::BusinessError(
                    "ONDO_CANCEL_REQUIRES_CANONICAL_EXCHANGE_ORDER_ID".into(),
                )
            })?;
        let target = self.full_path(&format!("/v1/perps/orders/{oid}"));
        let ts = self.now_ms();
        let sig = signer.sign_request(ts, "DELETE", &target, "");
        let headers = vec![
            ("ONDO-KEY-ID".into(), signer.api_key_id().to_string()),
            ("ONDO-TIMESTAMP".into(), ts.to_string()),
            ("ONDO-SIGN".into(), sig),
            ("User-Agent".into(), "fhft-arb5-engine/1.0".into()),
        ];
        let resp = http_request(
            self.is_mainnet,
            &self.host,
            self.port,
            "DELETE",
            &target,
            &headers,
            None,
            self.timeout,
        )?;
        let status = resp.status;
        if status == 401 || status == 403 {
            return Err(GatewayError::BusinessError(format!(
                "AUTH_FAILED:ondo:http={status}:body={}",
                String::from_utf8_lossy(&resp.body)
            )));
        }
        if status == 429 {
            let parsed_opt = serde_json::from_slice::<Value>(&resp.body).ok();
            let retry_ms = parse_rate_limit_retry_after_ms(
                resp.headers.get("retry-after").map(String::as_str),
                parsed_opt.as_ref(),
            );
            return Err(self.record_rate_limit(
                retry_ms,
                format!("Ondo cancel rate limited: {}", String::from_utf8_lossy(&resp.body)),
            ));
        }
        if status >= 500 {
            return Err(GatewayError::Transport(format!(
                "Ondo cancel http={status} body={}",
                String::from_utf8_lossy(&resp.body)
            )));
        }
        let val: Value = serde_json::from_slice(&resp.body)
            .map_err(|e| GatewayError::Malformed(format!("Ondo cancel malformed JSON: {e}")))?;
        if (200..300).contains(&status) {
            check_ondo_envelope(&val, account_id_label).map_err(|e| {
                GatewayError::Malformed(format!("ONDO_CANCEL_2XX_ENVELOPE_MISMATCH: {e}"))
            })?;
            let inner = val.get("result").unwrap_or(&val);
            if let Some(oid_val) = inner
                .get("orderID")
                .or_else(|| inner.get("orderId"))
                .or_else(|| inner.get("id"))
                .or_else(|| val.get("orderID"))
                .or_else(|| val.get("orderId"))
            {
                if !oid_val.is_null() {
                    let echoed_oid = oid_val
                        .as_str()
                        .map(str::to_string)
                        .or_else(|| oid_val.as_u64().map(|n| n.to_string()))
                        .unwrap_or_default();
                    if !is_canonical_id(&echoed_oid) || echoed_oid != oid {
                        return Err(GatewayError::Malformed(format!(
                            "FOREIGN_OR_CONTRADICTORY_OID: req='{oid}' got='{echoed_oid}'"
                        )));
                    }
                }
            }
            if let Some(cid_val) = inner
                .get("clientOrderId")
                .or_else(|| inner.get("client_order_id"))
                .or_else(|| val.get("clientOrderId"))
                .or_else(|| val.get("client_order_id"))
            {
                if !cid_val.is_null() {
                    let echoed_cid = cid_val.as_str().unwrap_or("");
                    if !is_canonical_id(echoed_cid) || echoed_cid != req.client_order_id {
                        return Err(GatewayError::Malformed(format!(
                            "FOREIGN_OR_CONTRADICTORY_CID: req='{}' got='{echoed_cid}'",
                            req.client_order_id
                        )));
                    }
                }
            }
        }
        self.record_http_success();
        Ok(decode_strict_cancel_response(
            Venue::Ondo,
            (200..300).contains(&status),
            status,
            &val,
        ))
    }

    fn handle_write_http_json(
        &self,
        venue: Venue,
        resp: crate::readonly_reconcile::RawHttpResponse,
    ) -> Result<Value, GatewayError> {
        match classify_http_json(venue, resp) {
            Ok(v) => {
                if let Some(err_msg) = inspect_2xx_write_error_or_rate_limit(venue, &v)? {
                    let retry_ms = parse_rate_limit_retry_after_ms(None, Some(&v));
                    return Err(
                        self.record_rate_limit(retry_ms, format!("{venue} business rate limit: {err_msg}"))
                    );
                }
                self.record_http_success();
                Ok(v)
            }
            Err(GatewayError::RateLimited {
                retry_after_ms,
                message,
            }) => Err(self.record_rate_limit(retry_after_ms, message)),
            Err(other) => Err(other),
        }
    }
}

impl VenueGateway for RealProtocolWriteGateway {
    fn is_simulated(&self) -> bool {
        false
    }

    fn ready(&self) -> bool {
        self.ready.load(Ordering::SeqCst)
    }

    /// STRICTLY fail-closed default (`false`) unless explicitly empirically verified!
    fn supports_native_reduce_only(&self) -> bool {
        self.native_reduce_only_verified
    }

    fn advance_sim_clock(&self, now_ms: i64) {
        self.clock_ms.fetch_max(now_ms, Ordering::SeqCst);
        self.readonly.advance_sim_clock(now_ms);
    }

    fn venue(&self) -> Venue {
        self.signer.venue()
    }

    fn account_id(&self) -> Option<String> {
        Some(self.signer.account_id())
    }

    /// Idempotent wire terms, before OMS persistence and write fencing.
    fn submission_terms(&self, req: &PlaceOrderRequest) -> Result<(crate::fixed::Price, Qty), GatewayError> {
        let (_, price, qty) = self.validate_place_request(req)?;
        Ok((price, qty))
    }

    fn place_order(&self, req: &PlaceOrderRequest) -> Result<PlaceOrderReceipt, GatewayError> {
        let (spec, q_px, q_qty) = self.validate_place_request(req)?;
        match &self.signer {
            WriteVenueSigner::Bulk(s) => self.bulk_place_order(s.as_ref(), req, spec, q_px, q_qty),
            WriteVenueSigner::Lighter { signer, .. } => {
                self.lighter_place_order(signer.as_ref(), req, spec, q_px, q_qty)
            }
            WriteVenueSigner::EntropyHl { signer, hip3_dex } => {
                self.entropy_place_order(signer.as_ref(), hip3_dex.as_deref(), req, spec, q_px, q_qty)
            }
            WriteVenueSigner::Ondo {
                signer,
                account_id_label,
            } => self.ondo_place_order(signer.as_ref(), account_id_label, req, spec, q_px, q_qty),
        }
    }

    fn cancel_order(&self, req: &CancelOrderRequest) -> Result<CancelOrderReceipt, GatewayError> {
        if req.venue != self.venue() || !is_canonical_id(&req.client_order_id) || !is_canonical_id(&req.symbol) {
            return Err(GatewayError::BusinessError(
                "INVALID_CANCEL_REQUEST_IDENTITY".into(),
            ));
        }
        let spec = self.spec_for(&req.symbol)?;
        match &self.signer {
            WriteVenueSigner::Bulk(s) => self.bulk_cancel_order(s.as_ref(), req, spec),
            WriteVenueSigner::Lighter { signer, .. } => {
                self.lighter_cancel_order(signer.as_ref(), req, spec)
            }
            WriteVenueSigner::EntropyHl { signer, hip3_dex } => {
                self.entropy_cancel_order(signer.as_ref(), hip3_dex.as_deref(), req, spec)
            }
            WriteVenueSigner::Ondo {
                signer,
                account_id_label,
            } => self.ondo_cancel_order(signer.as_ref(), account_id_label, req),
        }
    }

    fn query_order(&self, req: &OrderQueryRequest) -> Result<OrderQueryReceipt, GatewayError> {
        self.readonly.query_order(req)
    }

    fn query_account_snapshot(&self) -> Result<AccountSnapshot, GatewayError> {
        self.readonly.query_account_snapshot()
    }

    fn query_account_snapshot_observed(
        &self,
        request_ts_ms: i64,
    ) -> Result<crate::model::SnapshotObservation, GatewayError> {
        self.readonly.query_account_snapshot_observed(request_ts_ms)
    }

    fn fetch_fills_page(&self, cursor: Option<&str>, limit: usize) -> Result<FillPage, GatewayError> {
        self.readonly.fetch_fills_page(cursor, limit)
    }

    fn fetch_funding_settlements_page(
        &self,
        since_ms: i64,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<crate::model::FundingSettlementPage, GatewayError> {
        self.readonly
            .fetch_funding_settlements_page(since_ms, cursor, limit)
    }
}

// ============================================================================
// 4. Strict Place & Cancel Receipt Decoders (Fail-Closed on Contradictions)
// ============================================================================

fn parse_fee_opt(v: &Value, keys: &[&str]) -> Result<FeeStatus, GatewayError> {
    for k in keys {
        if let Some(f) = v.get(*k) {
            if f.is_null() {
                continue;
            }
            let raw = parse_signed_fixed_1e8(f)?;
            return Ok(if raw == 0 {
                FeeStatus::ConfirmedZero
            } else {
                FeeStatus::Reported(Usd::from_raw(raw as i128))
            });
        }
    }
    Ok(FeeStatus::Missing)
}

fn check_echoed_cid(req: &PlaceOrderRequest, echoed: Option<&str>) -> Result<(), GatewayError> {
    if let Some(got) = echoed {
        if !is_canonical_id(got) || got != req.client_order_id {
            return Err(GatewayError::Malformed(format!(
                "FOREIGN_OR_CONTRADICTORY_CID: req='{}' got='{got}'",
                req.client_order_id
            )));
        }
    }
    Ok(())
}

pub(crate) fn is_safe_url_path_segment(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 256
        && s != "."
        && s != ".."
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b':'))
}

fn percent_encode_form(input: &str) -> String {
    let mut out = String::with_capacity(input.len() + 32);
    for b in input.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char);
            }
            b' ' => out.push('+'),
            other => {
                use std::fmt::Write;
                let _ = write!(&mut out, "%{other:02X}");
            }
        }
    }
    out
}

fn is_rate_limit_error_text(s: &str) -> bool {
    let low = s.to_ascii_lowercase();
    low.contains("rate_limit") || low.contains("rate limit") || low.contains("too many requests")
}

/// Inspect ONLY venue-specific error fields on an HTTP 2xx write response:
/// - Never scans non-error metadata / quota fields / echoed IDs;
/// - Returns `Err(Malformed)` if a 2xx body carries BOTH an explicit error and an order status/fill;
/// - Returns `Ok(Some(msg))` ONLY when the venue explicitly returned a business error mentioning rate limits.
fn inspect_2xx_write_error_or_rate_limit(
    venue: Venue,
    v: &Value,
) -> Result<Option<String>, GatewayError> {
    match venue {
        Venue::Bulk => {
            let st0 = v.pointer("/response/data/statuses/0");
            let has_order_status = st0
                .and_then(Value::as_object)
                .is_some_and(|m| m.keys().any(|k| !k.eq_ignore_ascii_case("error")))
                || v.get("orderId").is_some_and(|x| !x.is_null())
                || v.get("oid").is_some_and(|x| !x.is_null())
                || v.get("executedSize").is_some_and(|x| !x.is_null())
                || v.get("filledSize").is_some_and(|x| !x.is_null());
            let mut err_parts = Vec::new();
            if v.get("status").and_then(Value::as_str) == Some("error") {
                if let Some(r) = v.get("response").or_else(|| v.get("message")) {
                    err_parts.push(r.to_string());
                } else {
                    err_parts.push("status=error".to_string());
                }
            }
            if let Some(e) = v.get("error").filter(|x| !x.is_null()) {
                err_parts.push(e.to_string());
            }
            if let Some(e) = st0.and_then(|s| s.get("error")).filter(|x| !x.is_null()) {
                err_parts.push(e.to_string());
            }
            if err_parts.is_empty() {
                return Ok(None);
            }
            if has_order_status {
                return Err(GatewayError::Malformed(format!(
                    "Bulk contradictory 2xx write response carrying both error and order status: {v}"
                )));
            }
            let joined = err_parts.join("; ");
            if is_rate_limit_error_text(&joined) {
                Ok(Some(joined))
            } else {
                Ok(None)
            }
        }
        Venue::Lighter => {
            let code = v.get("code").and_then(Value::as_i64);
            let has_tx_or_nonce = code == Some(200)
                || v.get("tx_hash").is_some_and(|x| !x.is_null())
                || v.get("nonce").is_some_and(|x| !x.is_null());
            if let Some(c) = code.filter(|&c| c != 200 && c != 0) {
                if v.get("tx_hash").is_some_and(|x| !x.is_null()) {
                    return Err(GatewayError::Malformed(format!(
                        "Lighter contradictory 2xx response code={c} with tx_hash: {v}"
                    )));
                }
                let msg = v
                    .get("message")
                    .or_else(|| v.get("error"))
                    .map(Value::to_string)
                    .unwrap_or_default();
                if c == 23000 || c == 429 || is_rate_limit_error_text(&msg) {
                    return Ok(Some(format!("code={c} {msg}")));
                }
            } else if !has_tx_or_nonce {
                if let Some(e) = v.get("error").filter(|x| !x.is_null()) {
                    let s = e.to_string();
                    if is_rate_limit_error_text(&s) {
                        return Ok(Some(s));
                    }
                }
            }
            Ok(None)
        }
        Venue::EntropyHl => {
            let top_status = v.get("status").and_then(Value::as_str);
            let st0 = v.pointer("/response/data/statuses/0");
            let has_order_status = st0.is_some_and(|s| {
                s.get("filled").is_some()
                    || s.get("resting").is_some()
                    || s.as_str() == Some("success")
            });
            let mut err_parts = Vec::new();
            if top_status.is_some_and(|s| s != "ok") {
                if let Some(r) = v.get("response").or_else(|| v.get("error")) {
                    err_parts.push(r.to_string());
                } else {
                    err_parts.push(format!("status={top_status:?}"));
                }
            }
            if let Some(e) = v.get("error").filter(|x| !x.is_null()) {
                err_parts.push(e.to_string());
            }
            if let Some(e) = st0.and_then(|s| s.get("error")).filter(|x| !x.is_null()) {
                err_parts.push(e.to_string());
            }
            if err_parts.is_empty() {
                return Ok(None);
            }
            if has_order_status {
                return Err(GatewayError::Malformed(format!(
                    "EntropyHl contradictory 2xx write response carrying both error and order status: {v}"
                )));
            }
            let joined = err_parts.join("; ");
            if is_rate_limit_error_text(&joined) {
                Ok(Some(joined))
            } else {
                Ok(None)
            }
        }
        Venue::Ondo => {
            let inner = v.get("result").unwrap_or(v);
            let has_order_status = inner
                .get("orderID")
                .or_else(|| inner.get("orderId"))
                .or_else(|| inner.get("id"))
                .is_some_and(|x| !x.is_null())
                || inner
                    .get("filledSize")
                    .or_else(|| inner.get("filledBaseSize"))
                    .is_some_and(|x| !x.is_null())
                || inner
                    .get("status")
                    .or_else(|| inner.get("state"))
                    .and_then(Value::as_str)
                    .is_some_and(|s| {
                        !s.trim().is_empty()
                            && !matches!(
                                s.trim().to_ascii_lowercase().as_str(),
                                "rejected" | "failed" | "error"
                            )
                    });
            let code_429 = v.get("code").and_then(Value::as_i64) == Some(429)
                || v.get("code").and_then(Value::as_str) == Some("429");
            let mut err_parts = Vec::new();
            if let Some(e) = v.get("error").filter(|x| !x.is_null()) {
                err_parts.push(e.to_string());
            }
            if v.get("success") == Some(&Value::Bool(false)) {
                if let Some(m) = v.get("message").filter(|x| !x.is_null()) {
                    err_parts.push(m.to_string());
                }
            }
            if err_parts.is_empty() && !code_429 {
                return Ok(None);
            }
            if has_order_status {
                return Err(GatewayError::Malformed(format!(
                    "Ondo contradictory 2xx write response carrying both error and order status: {v}"
                )));
            }
            let joined = err_parts.join("; ");
            if code_429 || is_rate_limit_error_text(&joined) {
                Ok(Some(if joined.is_empty() {
                    "code=429".into()
                } else {
                    joined
                }))
            } else {
                Ok(None)
            }
        }
        _ => Ok(None),
    }
}

fn validate_place_receipt_consistency(
    req: &PlaceOrderRequest,
    submitted_qty: Qty,
    rcpt: &PlaceOrderReceipt,
) -> Result<(), GatewayError> {
    if rcpt.client_order_id != req.client_order_id || !is_canonical_id(&rcpt.client_order_id) {
        return Err(GatewayError::Malformed("receipt client_order_id mismatch".into()));
    }
    if let Some(ref oid) = rcpt.exchange_order_id {
        if !is_canonical_id(oid) {
            return Err(GatewayError::Malformed(format!(
                "non-canonical receipt exchange_order_id '{oid}'"
            )));
        }
    }
    if rcpt.cum_filled_qty > submitted_qty {
        return Err(GatewayError::Malformed(format!(
            "RECEIPT_OVERFILL: filled={} submitted_qty={submitted_qty} req_qty={}",
            rcpt.cum_filled_qty, req.qty
        )));
    }
    if rcpt.cum_filled_qty.is_positive() != rcpt.avg_fill_px.is_positive() {
        return Err(GatewayError::Malformed(
            "RECEIPT_QTY_PRICE_MISMATCH".into(),
        ));
    }
    if rcpt.status == OrderStatus::Filled && rcpt.cum_filled_qty != submitted_qty {
        return Err(GatewayError::Malformed(format!(
            "RECEIPT_FILLED_QTY_CONTRADICTION: status=Filled filled={} submitted_qty={submitted_qty} req_qty={}",
            rcpt.cum_filled_qty, req.qty
        )));
    }
    if rcpt.status == OrderStatus::Rejected && rcpt.cum_filled_qty.is_positive() {
        return Err(GatewayError::Malformed(
            "RECEIPT_REJECTED_WITH_FILL_CONTRADICTION".into(),
        ));
    }
    Ok(())
}

fn decode_bulk_place_receipt(
    req: &PlaceOrderRequest,
    submitted_qty: Qty,
    val: &Value,
    fallback_now_ms: i64,
) -> Result<PlaceOrderReceipt, GatewayError> {
    if val.get("status").and_then(Value::as_str) == Some("error")
        || val.pointer("/response/data/statuses/0/error").is_some()
    {
        return Err(GatewayError::BusinessError(format!(
            "bulk_order_rejected: {val}"
        )));
    }
    let st0 = val
        .pointer("/response/data/statuses/0")
        .and_then(Value::as_object)
        .and_then(|m| m.iter().next());
    let (tag, inner) = match st0 {
        Some((k, v)) => (k.to_ascii_lowercase(), v),
        None => (String::new(), val),
    };
    check_echoed_cid(
        req,
        inner
            .get("clientOrderId")
            .or_else(|| val.get("clientOrderId"))
            .and_then(Value::as_str),
    )?;
    let oid = inner
        .get("orderId")
        .or_else(|| inner.get("oid"))
        .or_else(|| val.get("orderId"))
        .or_else(|| val.get("oid"))
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| GatewayError::Malformed(format!("Bulk place missing oid: {val}")))?;
    let filled_raw = inner
        .get("executedSize")
        .or_else(|| inner.get("totalSz"))
        .or_else(|| inner.get("filledSize"))
        .map(parse_unsigned_fixed_1e8)
        .transpose()?
        .unwrap_or(0);
    let cum_filled_qty = Qty::from_raw(filled_raw)
        .ok_or_else(|| GatewayError::Malformed("Bulk invalid filled qty".into()))?;
    let avg_fill_px = if cum_filled_qty.is_positive() {
        let px_val = inner
            .get("avgPx")
            .or_else(|| inner.get("avgPrice"))
            .or_else(|| inner.get("vwap"))
            .or_else(|| inner.get("price"))
            .ok_or_else(|| GatewayError::Malformed("Bulk filled receipt missing avgPx".into()))?;
        Price::from_raw(parse_unsigned_fixed_1e8(px_val)?)
            .filter(|p| p.is_positive())
            .ok_or_else(|| GatewayError::Malformed("Bulk invalid avgPx".into()))?
    } else {
        Price::ZERO
    };
    let status = match tag.as_str() {
        "filled" => OrderStatus::Filled,
        "resting" | "working" => OrderStatus::Resting,
        "partiallyfilled" | "partially_filled" => OrderStatus::PartiallyFilled,
        "cancelled" | "canceled" => OrderStatus::Cancelled,
        s if s.starts_with("rejected") => OrderStatus::Rejected,
        _ => return Err(GatewayError::Malformed(format!("Bulk unknown place status tag '{tag}'"))),
    };
    let fee_status = parse_fee_opt(inner, &["fee", "takerFee", "makerFee"])?;
    let ts_ms = val
        .get("timestamp")
        .and_then(Value::as_i64)
        .map(normalize_ts_to_ms)
        .filter(|t| *t > 0)
        .unwrap_or(fallback_now_ms);
    let rcpt = PlaceOrderReceipt {
        client_order_id: req.client_order_id.clone(),
        exchange_order_id: Some(oid),
        status,
        cum_filled_qty,
        avg_fill_px,
        fee_status,
        ts_ms,
        reason: None,
    };
    validate_place_receipt_consistency(req, submitted_qty, &rcpt)?;
    Ok(rcpt)
}

fn decode_bulk_cancel_receipt(val: &Value) -> Result<CancelOrderReceipt, GatewayError> {
    if val.get("error").is_some_and(|v| !v.is_null())
        || val.get("status").and_then(Value::as_str) == Some("error")
    {
        let msg = format!("bulk_cancel_rejected: {val}");
        if msg.to_ascii_lowercase().contains("not found") {
            return Ok(CancelOrderReceipt::NotFound { reason: Some(msg) });
        }
        return Ok(CancelOrderReceipt::Rejected { reason: msg });
    }
    let Some((k, inner)) = val
        .pointer("/response/data/statuses/0")
        .and_then(Value::as_object)
        .and_then(|m| m.iter().next())
    else {
        return Ok(CancelOrderReceipt::PendingCancel {
            reason: Some(format!("bulk cancel missing statuses[0]: {val}")),
        });
    };
    let tag = k.to_ascii_lowercase();
    let filled_opt = inner
        .get("executedSize")
        .or_else(|| inner.get("totalSz"))
        .map(parse_unsigned_fixed_1e8)
        .transpose()?
        .and_then(Qty::from_raw);
    let px_opt = inner
        .get("avgPx")
        .or_else(|| inner.get("avgPrice"))
        .map(parse_unsigned_fixed_1e8)
        .transpose()?
        .and_then(Price::from_raw);
    let fee_status = parse_fee_opt(inner, &["fee", "takerFee", "makerFee"])?;
    match tag.as_str() {
        "cancelled" | "canceled" => Ok(CancelOrderReceipt::ConfirmedCancelled {
            cum_filled_qty: filled_opt,
            avg_fill_px: px_opt,
            fee_status,
        }),
        "filled" => match (
            filled_opt.filter(|q| q.is_positive()),
            px_opt.filter(|p| p.is_positive()),
        ) {
            (Some(q), Some(p)) => Ok(CancelOrderReceipt::AlreadyFilled {
                cum_filled_qty: q,
                avg_fill_px: p,
                fee_status,
            }),
            _ => Ok(CancelOrderReceipt::PendingCancel {
                reason: Some("bulk cancel filled missing positive qty/px".into()),
            }),
        },
        "pending_cancel" => Ok(CancelOrderReceipt::PendingCancel {
            reason: Some("bulk pending_cancel".into()),
        }),
        s if s.contains("notfound") || s.contains("not_found") => Ok(CancelOrderReceipt::NotFound {
            reason: Some(format!("bulk cancel {s}: {inner}")),
        }),
        other => Ok(CancelOrderReceipt::Rejected {
            reason: format!("bulk cancel rejected {other}: {inner}"),
        }),
    }
}

/// Lighter `sendTx` NEVER fabricates `Filled`! `code == 200` ONLY yields `OrderStatus::Submitted`
/// with `cum_filled_qty = 0`, `avg_fill_px = 0`, and `cid:<cidx>:<tx_hash>`.
fn decode_lighter_send_tx_place_receipt(
    req: &PlaceOrderRequest,
    client_order_index: i64,
    val: &Value,
    now_ms: i64,
) -> Result<PlaceOrderReceipt, GatewayError> {
    match val.get("code").and_then(Value::as_i64) {
        Some(200) => {
            let oid = val
                .get("tx_hash")
                .and_then(Value::as_str)
                .filter(|s| is_canonical_id(s))
                .map(|txh| format!("cid:{client_order_index}:{txh}"))
                .unwrap_or_else(|| format!("cid:{client_order_index}"));
            Ok(PlaceOrderReceipt {
                client_order_id: req.client_order_id.clone(),
                exchange_order_id: Some(oid),
                status: OrderStatus::Submitted,
                cum_filled_qty: Qty::ZERO,
                avg_fill_px: Price::ZERO,
                fee_status: FeeStatus::Missing,
                ts_ms: now_ms,
                reason: Some("lighter_sendtx_submitted_not_filled".into()),
            })
        }
        Some(code) => Err(GatewayError::BusinessError(format!(
            "LIGHTER_SENDTX_REJECTED:code={code}:body={val}"
        ))),
        None => Err(GatewayError::Malformed(format!(
            "LIGHTER_SENDTX_MISSING_CODE: {val}"
        ))),
    }
}

fn decode_entropy_place_receipt(
    req: &PlaceOrderRequest,
    submitted_qty: Qty,
    val: &Value,
    now_ms: i64,
) -> Result<PlaceOrderReceipt, GatewayError> {
    if val.get("status").and_then(Value::as_str) != Some("ok") {
        return Err(GatewayError::BusinessError(format!(
            "entropy_order_rejected: {val}"
        )));
    }
    let st0 = val
        .pointer("/response/data/statuses/0")
        .ok_or_else(|| GatewayError::Malformed(format!("Entropy place missing statuses[0]: {val}")))?;
    if let Some(err_val) = st0.get("error") {
        return Err(GatewayError::BusinessError(format!(
            "entropy_order_error: {err_val}"
        )));
    }
    let (status, inner) = if let Some(filled) = st0.get("filled") {
        (OrderStatus::Filled, filled)
    } else if let Some(resting) = st0.get("resting") {
        (OrderStatus::Resting, resting)
    } else {
        return Err(GatewayError::Malformed(format!(
            "Entropy unexpected statuses[0]: {st0}"
        )));
    };
    check_echoed_cid(req, inner.get("cloid").and_then(Value::as_str))?;
    let oid = inner
        .get("oid")
        .and_then(|v| v.as_u64().map(|n| n.to_string()).or_else(|| v.as_str().map(str::to_string)))
        .ok_or_else(|| GatewayError::Malformed(format!("Entropy place missing oid: {st0}")))?;
    let (cum_filled_qty, avg_fill_px, fee_status) = if status == OrderStatus::Filled {
        let q = Qty::from_raw(parse_unsigned_fixed_1e8(
            inner
                .get("totalSz")
                .ok_or_else(|| GatewayError::Malformed("Entropy filled missing totalSz".into()))?,
        )?)
        .ok_or_else(|| GatewayError::Malformed("Entropy invalid totalSz".into()))?;
        let p = Price::from_raw(parse_unsigned_fixed_1e8(
            inner
                .get("avgPx")
                .ok_or_else(|| GatewayError::Malformed("Entropy filled missing avgPx".into()))?,
        )?)
        .filter(|p| p.is_positive())
        .ok_or_else(|| GatewayError::Malformed("Entropy invalid avgPx".into()))?;
        (q, p, FeeStatus::Missing)
    } else {
        (Qty::ZERO, Price::ZERO, FeeStatus::ConfirmedZero)
    };
    let rcpt = PlaceOrderReceipt {
        client_order_id: req.client_order_id.clone(),
        exchange_order_id: Some(oid),
        status,
        cum_filled_qty,
        avg_fill_px,
        fee_status,
        ts_ms: now_ms,
        reason: None,
    };
    validate_place_receipt_consistency(req, submitted_qty, &rcpt)?;
    Ok(rcpt)
}

fn decode_entropy_cancel_receipt(val: &Value) -> Result<CancelOrderReceipt, GatewayError> {
    if val.get("status").and_then(Value::as_str) != Some("ok") {
        return Ok(CancelOrderReceipt::Rejected {
            reason: format!("entropy_cancel_rejected: {val}"),
        });
    }
    let st0 = val.pointer("/response/data/statuses/0");
    if st0.and_then(Value::as_str) == Some("success") {
        return Ok(CancelOrderReceipt::ConfirmedCancelled {
            cum_filled_qty: None,
            avg_fill_px: None,
            fee_status: FeeStatus::Missing,
        });
    }
    if let Some(err_s) = st0.and_then(|v| v.get("error")).and_then(Value::as_str) {
        let low = err_s.to_ascii_lowercase();
        if low.contains("already canceled") || low.contains("never placed") || low.contains("not found") {
            return Ok(CancelOrderReceipt::NotFound {
                reason: Some(err_s.to_string()),
            });
        }
        return Ok(CancelOrderReceipt::Rejected {
            reason: err_s.to_string(),
        });
    }
    Ok(CancelOrderReceipt::PendingCancel {
        reason: Some(format!("entropy_cancel_unconfirmed: {val}")),
    })
}

fn decode_ondo_place_receipt(
    req: &PlaceOrderRequest,
    submitted_qty: Qty,
    val: &Value,
    fallback_now_ms: i64,
) -> Result<PlaceOrderReceipt, GatewayError> {
    let inner = val.get("result").unwrap_or(val);
    check_echoed_cid(
        req,
        inner
            .get("clientOrderId")
            .or_else(|| inner.get("client_order_id"))
            .and_then(Value::as_str),
    )?;
    let oid = inner
        .get("orderID")
        .or_else(|| inner.get("orderId"))
        .or_else(|| inner.get("id"))
        .and_then(|v| v.as_str().map(str::to_string).or_else(|| v.as_u64().map(|n| n.to_string())))
        .ok_or_else(|| GatewayError::Malformed(format!("Ondo place missing orderID: {val}")))?;
    let filled_raw = inner
        .get("filledSize")
        .or_else(|| inner.get("filledBaseSize"))
        .map(parse_unsigned_fixed_1e8)
        .transpose()?
        .unwrap_or(0);
    let cum_filled_qty = Qty::from_raw(filled_raw)
        .ok_or_else(|| GatewayError::Malformed("Ondo invalid filledSize".into()))?;
    let avg_fill_px = if cum_filled_qty.is_positive() {
        let px_val = inner
            .get("avgFillPrice")
            .or_else(|| inner.get("avgPrice"))
            .or_else(|| inner.get("price"))
            .ok_or_else(|| GatewayError::Malformed("Ondo filled receipt missing avgFillPrice".into()))?;
        Price::from_raw(parse_unsigned_fixed_1e8(px_val)?)
            .filter(|p| p.is_positive())
            .ok_or_else(|| GatewayError::Malformed("Ondo invalid avgFillPrice".into()))?
    } else {
        Price::ZERO
    };
    let st = inner
        .get("status")
        .or_else(|| inner.get("state"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let status = match st.as_str() {
        "filled" | "fully_filled" => OrderStatus::Filled,
        "open" | "new" | "active" | "resting" => {
            if cum_filled_qty.is_positive() {
                OrderStatus::PartiallyFilled
            } else {
                OrderStatus::Resting
            }
        }
        "partially_filled" | "partial" => OrderStatus::PartiallyFilled,
        "cancelled" | "canceled" => OrderStatus::Cancelled,
        "expired" => OrderStatus::Expired,
        "rejected" | "failed" => OrderStatus::Rejected,
        _ => return Err(GatewayError::Malformed(format!("Ondo unknown place status '{st}'"))),
    };
    let fee_status = parse_fee_opt(inner, &["fee", "totalFee"])?;
    let ts_ms = inner
        .get("updatedAt")
        .or_else(|| inner.get("timestamp"))
        .and_then(Value::as_i64)
        .map(normalize_ts_to_ms)
        .filter(|t| *t > 0)
        .unwrap_or(fallback_now_ms);
    let rcpt = PlaceOrderReceipt {
        client_order_id: req.client_order_id.clone(),
        exchange_order_id: Some(oid),
        status,
        cum_filled_qty,
        avg_fill_px,
        fee_status,
        ts_ms,
        reason: None,
    };
    validate_place_receipt_consistency(req, submitted_qty, &rcpt)?;
    Ok(rcpt)
}

#[cfg(test)]
mod unit_tests {
    use super::*;

    #[test]
    fn dual_switch_mainnet_guard_and_precision_quantizer_fail_closed() {
        // Default policy rejects mainnet write endpoints
        let def = WriteEndpointPolicy::loopback_only();
        assert!(def.parse_write_host_port("https://mainnet-api1.bulk.trade").is_err());
        assert!(def.parse_write_host_port("http://api.ondoperps.xyz:80").is_err());
        assert!(def.parse_write_host_port("http://127.0.0.1:18080").is_ok());

        // Single switch (missing token) still rejected!
        let half = WriteEndpointPolicy {
            mainnet_auth: Some(MainnetWriteAuthorization {
                allow_mainnet_write: true,
                confirmation_token: "WRONG".into(),
            }),
        };
        assert!(half
            .parse_write_host_port("https://api.hyperliquid.xyz")
            .unwrap_err()
            .to_string()
            .contains("WRITE_MAINNET_DUAL_SWITCH_REQUIRED"));

        // Precision quantization: conservative rounding + below-step rejection + HL 5-sig-fig!
        let spec = VenueMarketSpec {
            raw_symbol: "io:NVDA".into(),
            market_id: "110000".into(),
            tick_size: Price::from_f64_lossy(0.01).unwrap(),
            step_size: Qty::from_f64_lossy(0.1).unwrap(),
            sz_decimals: 1,
        };
        assert!(quantize_order_for_venue(
            Venue::EntropyHl,
            &spec,
            Side::Buy,
            OrderType::Alo,
            Price::from_f64_lossy(138.12).unwrap(),
            Qty::from_f64_lossy(0.05).unwrap(),
        )
        .is_err());
        let (px_alo_buy, qty_floor) = quantize_order_for_venue(
            Venue::EntropyHl,
            &spec,
            Side::Buy,
            OrderType::Alo,
            Price::from_f64_lossy(185.129).unwrap(),
            Qty::from_f64_lossy(1.29).unwrap(),
        )
        .unwrap();
        assert_eq!(format_fixed_1e8(px_alo_buy.raw()), "185.12");
        assert_eq!(format_fixed_1e8(qty_floor.raw()), "1.2");
    }
}

fn bulk_ioc_needs_history(status: OrderStatus) -> bool {
    !status.is_terminal() && status != OrderStatus::PartiallyFilled
}

#[test]
fn mon_ioc_resting_ack_is_not_a_live_quote() {
    assert!(bulk_ioc_needs_history(OrderStatus::Resting));
    assert!(bulk_ioc_needs_history(OrderStatus::Submitted));
    assert!(!bulk_ioc_needs_history(OrderStatus::Filled));
    assert!(!bulk_ioc_needs_history(OrderStatus::PartiallyFilled));
}

fn ondo_post_only_rejected(kind: OrderType, status: u16, body: &[u8]) -> bool {
    if kind != OrderType::Alo || status != 400 { return false; }
    let Ok(Value::Object(o)) = serde_json::from_slice::<Value>(body) else { return false };
    o.get("success") == Some(&Value::Bool(false))
        && o.get("error_code").and_then(Value::as_str) == Some("post_only_has_match")
        && o.keys().all(|k| matches!(k.as_str(), "success" | "error" | "error_code"))
}

#[test]
fn ondo_post_only_reject_is_definitive_only_for_known_alo_error() {
    let body = br#"{"success":false,"error":"post only order would generate fill","error_code":"post_only_has_match"}"#;
    assert!(ondo_post_only_rejected(OrderType::Alo,400,body));
    for code in [200,429,500] { assert!(!ondo_post_only_rejected(OrderType::Alo,code,body)); }
    assert!(!ondo_post_only_rejected(OrderType::Ioc,400,body));
    for b in [r#"{"success":false,"error_code":"post_only_has_match","orderId":"x"}"#,
              r#"{"success":true,"error_code":"post_only_has_match"}"#,
              r#"{"success":false,"error_code":"other"}"#, "invalid"] {
        assert!(!ondo_post_only_rejected(OrderType::Alo,400,b.as_bytes()));
    }
}
