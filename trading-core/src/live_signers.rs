//! Production Cryptographic Signers for All Four Enabled ARB5 Venues
//! (`Bulk`, `Lighter`, `EntropyHl`, `Ondo`), enabled via `--features live-gateway`.
//!
//! Aligned byte-for-byte with the battle-tested wire signers in `funding-arb-5ex/src/execution/`:
//! - **BULK**: Official `bulk-keychain` Ed25519 `Signer` (`Action::Order` / `Cancel` / `SignatureDomain`).
//! - **EntropyHl (Hyperliquid HIP-3)**: Pure Rust `rmp-serde` + Keccak-256 + `k256` secp256k1
//!   Phantom Agent EIP-712 with exact msgpack struct field ordering (`type` before `orders`/`cancels`).
//! - **Lighter**: ABI-verified `elliottech/lighter-go` v2+ C-ABI FFI (`libloading`), explicitly
//!   rejecting legacy v1 libraries exporting `SwitchAPIKey`, providing both tx signing and
//!   `CreateAuthToken` for read-only reconciliation endpoints.
//! - **Ondo**: Pure Rust RFC 4231 HMAC-SHA256 (`RealOndoHmacSigner`, re-exported from `venue_write`).
//!
//! Safety invariant: NONE of these constructors read `.env` or process environment variables
//! implicitly; callers must supply explicit credentials after verifying dual-switch authorization.

use crate::fixed::{Price, Qty};
use crate::model::{GatewayError, OrderType, Side};
use crate::readonly_reconcile::LighterAuthTokenProvider;
use crate::venue_write::{
    BulkOrderSigner, BulkSignedEnvelope, EntropyEip712Signer, EntropyL1Signature,
    LighterCancelOrderSignParams, LighterCreateOrderSignParams, LighterSignedTx, LighterTxSigner,
};
pub use crate::venue_write::RealOndoHmacSigner;

use bulk_keychain::{
    Action as BulkAction, Cancel as BulkCancel, Hash as BulkHash, Keypair as BulkKeypair,
    Order as BulkOrder, OrderItem as BulkOrderItem, Pubkey as BulkPubkey,
    SignatureDomain as BulkSignatureDomain, Signer as BulkSigner, TimeInForce as BulkTif,
};
use k256::ecdsa::SigningKey;
use libloading::{Library, Symbol};
use serde::Serialize;
use serde_json::{json, Value};
use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int, c_longlong, c_void};
use std::sync::Mutex;
use tiny_keccak::{Hasher, Keccak};

// ============================================================================
// 1. BULK Production Signer (`bulk-keychain` Ed25519)
// ============================================================================

/// Production BULK Exchange signer backed by `bulk-keychain` Ed25519 signing.
pub struct RealBulkKeychainSigner {
    account_pubkey: String,
    account_pubkey_key: BulkPubkey,
    signer: Mutex<BulkSigner>,
}

impl RealBulkKeychainSigner {
    pub fn new(
        private_key_b58: &str,
        account_pubkey: Option<&str>,
        is_testnet: bool,
    ) -> Result<Self, GatewayError> {
        let kp = BulkKeypair::from_base58(private_key_b58.trim()).map_err(|e| {
            GatewayError::BusinessError(format!("invalid BULK private key base58: {e:?}"))
        })?;
        let derived = kp.pubkey().to_base58();
        let resolved_pubkey = account_pubkey
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or(derived);
        let account_pubkey_key = BulkPubkey::from_base58(&resolved_pubkey).map_err(|e| {
            GatewayError::BusinessError(format!("invalid BULK account pubkey base58: {e:?}"))
        })?;
        let domain = if is_testnet {
            BulkSignatureDomain::Testnet
        } else {
            BulkSignatureDomain::Mainnet
        };
        Ok(Self {
            account_pubkey: resolved_pubkey,
            account_pubkey_key,
            signer: Mutex::new(BulkSigner::new(kp, domain)),
        })
    }
}

impl BulkOrderSigner for RealBulkKeychainSigner {
    fn account_pubkey(&self) -> &str {
        &self.account_pubkey
    }

    fn sign_action(
        &self,
        _action_bytes: &[u8],
        _nonce_ns: u64,
    ) -> Result<BulkSignedEnvelope, GatewayError> {
        Err(GatewayError::BusinessError(
            "RealBulkKeychainSigner requires sign_live_order_payload / sign_live_cancel_payload"
                .into(),
        ))
    }

    fn sign_live_order_payload(
        &self,
        raw_symbol: &str,
        side: Side,
        order_type: OrderType,
        price: Price,
        qty: Qty,
        reduce_only: bool,
    ) -> Option<Result<Value, GatewayError>> {
        let tif = match order_type {
            OrderType::Alo => BulkTif::Alo,
            OrderType::Ioc => BulkTif::Ioc,
            OrderType::Gtc => BulkTif::Gtc,
        };
        let mut order = BulkOrder::limit(
            raw_symbol,
            side == Side::Buy,
            price.to_f64(),
            qty.to_f64(),
            tif,
        );
        if reduce_only {
            order = order.reduce_only();
        }
        let item: BulkOrderItem = order.into();
        let res = (|| -> Result<Value, GatewayError> {
            let mut signer = self
                .signer
                .lock()
                .map_err(|_| GatewayError::BusinessError("bulk signer lock poisoned".into()))?;
            let nonce = bulk_keychain::nonce::current_timestamp_nanos();
            let action = BulkAction::Order { orders: vec![item] };
            let signed = signer
                .sign_action(&action, nonce, &self.account_pubkey_key)
                .map_err(|e| {
                    GatewayError::BusinessError(format!("bulk sign order failed: {e:?}"))
                })?;
            serde_json::to_value(signed).map_err(|e| {
                GatewayError::Malformed(format!("serialize bulk signed order: {e}"))
            })
        })();
        Some(res)
    }

    fn sign_live_cancel_payload(
        &self,
        raw_symbol: &str,
        exchange_order_id: Option<&str>,
    ) -> Option<Result<Value, GatewayError>> {
        let res = (|| -> Result<Value, GatewayError> {
            let oid = exchange_order_id
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    GatewayError::BusinessError(
                        "BULK_CANCEL_REQUIRES_EXCHANGE_ORDER_ID_HASH".into(),
                    )
                })?;
            let oid_hash = BulkHash::from_base58(oid).map_err(|e| {
                GatewayError::BusinessError(format!("invalid BULK order hash '{oid}': {e:?}"))
            })?;
            let item: BulkOrderItem = BulkCancel::new(raw_symbol, oid_hash).into();
            let mut signer = self
                .signer
                .lock()
                .map_err(|_| GatewayError::BusinessError("bulk signer lock poisoned".into()))?;
            let nonce = bulk_keychain::nonce::current_timestamp_nanos();
            let action = BulkAction::Order { orders: vec![item] };
            let signed = signer
                .sign_action(&action, nonce, &self.account_pubkey_key)
                .map_err(|e| {
                    GatewayError::BusinessError(format!("bulk sign cancel failed: {e:?}"))
                })?;
            serde_json::to_value(signed).map_err(|e| {
                GatewayError::Malformed(format!("serialize bulk signed cancel: {e}"))
            })
        })();
        Some(res)
    }
}

// ============================================================================
// 2. ENTROPY_HL (Hyperliquid HIP-3) Production Signer (Pure Rust EIP-712)
// ============================================================================

#[derive(Serialize)]
struct HlLimitTif<'a> {
    tif: &'a str,
}

#[derive(Serialize)]
struct HlOrderType<'a> {
    limit: HlLimitTif<'a>,
}

#[derive(Serialize)]
struct HlOrderWire<'a> {
    a: u32,
    b: bool,
    p: &'a str,
    s: &'a str,
    r: bool,
    t: HlOrderType<'a>,
}

/// Exact Hyperliquid L1 order action preserving msgpack field order (`type` before `orders`).
#[derive(Serialize)]
struct HlOrderAction<'a> {
    #[serde(rename = "type")]
    action_type: &'a str,
    orders: Vec<HlOrderWire<'a>>,
    grouping: &'a str,
}

#[derive(Serialize)]
struct HlCancelWire {
    a: u32,
    o: u64,
}

/// Exact Hyperliquid L1 cancel action preserving msgpack field order (`type` before `cancels`).
#[derive(Serialize)]
struct HlCancelAction<'a> {
    #[serde(rename = "type")]
    action_type: &'a str,
    cancels: Vec<HlCancelWire>,
}

/// Production Hyperliquid / EntropyHl L1 Phantom Agent EIP-712 signer.
pub struct RealEntropyEip712Signer {
    signing_key: SigningKey,
    user_address: String,
    vault_address: Option<String>,
}

impl RealEntropyEip712Signer {
    pub fn new(
        eth_private_key_hex: &str,
        user_address: Option<&str>,
        vault_address: Option<&str>,
    ) -> Result<Self, GatewayError> {
        let clean = eth_private_key_hex.trim().trim_start_matches("0x");
        let bytes = hex::decode(clean).map_err(|e| {
            GatewayError::BusinessError(format!("decode EntropyHl private key hex: {e}"))
        })?;
        if bytes.len() != 32 {
            return Err(GatewayError::BusinessError(
                "EntropyHl private key must be 32 bytes".into(),
            ));
        }
        let signing_key = SigningKey::from_slice(&bytes).map_err(|e| {
            GatewayError::BusinessError(format!("invalid secp256k1 private key: {e}"))
        })?;
        let derived_addr = derive_eth_address(&signing_key);
        let vault_opt = vault_address
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_ascii_lowercase);
        if let Some(ref v) = vault_opt {
            validate_20byte_eth_addr(v)?;
        }
        let user_opt = user_address
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_ascii_lowercase);
        if let Some(ref u) = user_opt {
            validate_20byte_eth_addr(u)?;
        }
        let resolved_user = vault_opt.clone().or(user_opt).unwrap_or(derived_addr);
        Ok(Self {
            signing_key,
            user_address: resolved_user,
            vault_address: vault_opt,
        })
    }

    pub fn compute_connection_id<T: Serialize>(
        action: &T,
        nonce_ms: u64,
        vault_address: Option<&str>,
    ) -> Result<[u8; 32], GatewayError> {
        let mut data = rmp_serde::to_vec_named(action)
            .map_err(|e| GatewayError::Malformed(format!("msgpack encode HL action: {e}")))?;
        data.extend_from_slice(&nonce_ms.to_be_bytes());
        if let Some(vault) = vault_address {
            let vbytes = hex::decode(vault.trim_start_matches("0x"))
                .map_err(|e| GatewayError::BusinessError(format!("decode vault address hex: {e}")))?;
            if vbytes.len() != 20 {
                return Err(GatewayError::BusinessError(
                    "vault address must be 20 bytes".into(),
                ));
            }
            data.push(1u8);
            data.extend_from_slice(&vbytes);
        } else {
            data.push(0u8);
        }
        Ok(keccak256(&data))
    }

    pub fn sign_typed_l1_action<T: Serialize>(
        &self,
        action: &T,
        nonce_ms: u64,
        is_mainnet: bool,
    ) -> Result<EntropyL1Signature, GatewayError> {
        let connection_id =
            Self::compute_connection_id(action, nonce_ms, self.vault_address.as_deref())?;
        let source = if is_mainnet { "a" } else { "b" };

        let domain_type_hash = keccak256(
            b"EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)",
        );
        let name_hash = keccak256(b"Exchange");
        let version_hash = keccak256(b"1");
        let mut chain_id_word = [0u8; 32];
        chain_id_word[24..].copy_from_slice(&1337u64.to_be_bytes());
        let zero_addr_word = [0u8; 32];

        let mut domain_enc = Vec::with_capacity(160);
        domain_enc.extend_from_slice(&domain_type_hash);
        domain_enc.extend_from_slice(&name_hash);
        domain_enc.extend_from_slice(&version_hash);
        domain_enc.extend_from_slice(&chain_id_word);
        domain_enc.extend_from_slice(&zero_addr_word);
        let domain_sep = keccak256(&domain_enc);

        let agent_type_hash = keccak256(b"Agent(string source,bytes32 connectionId)");
        let source_hash = keccak256(source.as_bytes());
        let mut struct_enc = Vec::with_capacity(96);
        struct_enc.extend_from_slice(&agent_type_hash);
        struct_enc.extend_from_slice(&source_hash);
        struct_enc.extend_from_slice(&connection_id);
        let struct_hash = keccak256(&struct_enc);

        let mut digest_pre = Vec::with_capacity(66);
        digest_pre.extend_from_slice(&[0x19, 0x01]);
        digest_pre.extend_from_slice(&domain_sep);
        digest_pre.extend_from_slice(&struct_hash);
        let digest = keccak256(&digest_pre);

        let (sig, recid) = self
            .signing_key
            .sign_prehash_recoverable(&digest)
            .map_err(|e| GatewayError::BusinessError(format!("secp256k1 sign failed: {e}")))?;
        let sig_bytes = sig.to_bytes();
        Ok(EntropyL1Signature {
            r: format!("0x{}", hex::encode(&sig_bytes[..32])),
            s: format!("0x{}", hex::encode(&sig_bytes[32..])),
            v: recid.to_byte() + 27,
        })
    }
}

impl EntropyEip712Signer for RealEntropyEip712Signer {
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
        self.sign_typed_l1_action(action, nonce_ms, is_mainnet)
    }

    fn sign_live_order_payload(
        &self,
        asset_id: u32,
        is_buy: bool,
        price_str: &str,
        size_str: &str,
        reduce_only: bool,
        tif: &str,
        nonce_ms: u64,
        is_mainnet: bool,
    ) -> Option<Result<Value, GatewayError>> {
        let res = (|| -> Result<Value, GatewayError> {
            let action = HlOrderAction {
                action_type: "order",
                orders: vec![HlOrderWire {
                    a: asset_id,
                    b: is_buy,
                    p: price_str,
                    s: size_str,
                    r: reduce_only,
                    t: HlOrderType {
                        limit: HlLimitTif { tif },
                    },
                }],
                grouping: "na",
            };
            let sig = self.sign_typed_l1_action(&action, nonce_ms, is_mainnet)?;
            Ok(json!({
                "action": action,
                "nonce": nonce_ms,
                "signature": { "r": sig.r, "s": sig.s, "v": sig.v },
                "vaultAddress": self.vault_address,
            }))
        })();
        Some(res)
    }

    fn sign_live_cancel_payload(
        &self,
        asset_id: u32,
        oid: u64,
        nonce_ms: u64,
        is_mainnet: bool,
    ) -> Option<Result<Value, GatewayError>> {
        let res = (|| -> Result<Value, GatewayError> {
            let action = HlCancelAction {
                action_type: "cancel",
                cancels: vec![HlCancelWire { a: asset_id, o: oid }],
            };
            let sig = self.sign_typed_l1_action(&action, nonce_ms, is_mainnet)?;
            Ok(json!({
                "action": action,
                "nonce": nonce_ms,
                "signature": { "r": sig.r, "s": sig.s, "v": sig.v },
                "vaultAddress": self.vault_address,
            }))
        })();
        Some(res)
    }
}

pub fn keccak256(data: &[u8]) -> [u8; 32] {
    let mut k = Keccak::v256();
    let mut out = [0u8; 32];
    k.update(data);
    k.finalize(&mut out);
    out
}

fn derive_eth_address(signing_key: &SigningKey) -> String {
    let vk = signing_key.verifying_key();
    let encoded = vk.to_encoded_point(false);
    let pub_bytes = &encoded.as_bytes()[1..]; // 64-byte uncompressed pubkey (no 0x04 prefix)
    let hash = keccak256(pub_bytes);
    format!("0x{}", hex::encode(&hash[12..]))
}

fn validate_20byte_eth_addr(addr: &str) -> Result<(), GatewayError> {
    let clean = addr.strip_prefix("0x").ok_or_else(|| {
        GatewayError::BusinessError(format!("eth address must start with 0x: '{addr}'"))
    })?;
    let bytes = hex::decode(clean)
        .map_err(|_| GatewayError::BusinessError(format!("invalid hex eth address: '{addr}'")))?;
    if bytes.len() != 20 {
        return Err(GatewayError::BusinessError(format!(
            "eth address must be 20 bytes: '{addr}'"
        )));
    }
    Ok(())
}

// ============================================================================
// 3. LIGHTER Production Signer (`elliottech/lighter-go` v2+ C-ABI FFI)
// ============================================================================

#[repr(C)]
struct SignedTxResponse {
    tx_type: u8,
    tx_info: *mut c_void,
    tx_hash: *mut c_void,
    message_to_sign: *mut c_void,
    err: *mut c_void,
}

#[repr(C)]
struct StrOrErr {
    str_ptr: *mut c_void,
    err_ptr: *mut c_void,
}

type FnFree = unsafe extern "C" fn(ptr: *mut c_void);
type FnCreateAuthToken = unsafe extern "C" fn(
    deadline: c_longlong,
    api_key_index: c_int,
    account_index: c_longlong,
) -> StrOrErr;
type FnCreateClient = unsafe extern "C" fn(
    url: *const c_char,
    private_key: *const c_char,
    chain_id: c_int,
    api_key_index: c_int,
    account_index: c_longlong,
) -> *mut c_void;
type FnCheckClient =
    unsafe extern "C" fn(api_key_index: c_int, account_index: c_longlong) -> *mut c_void;
type FnSignCreateOrder = unsafe extern "C" fn(
    market_index: c_longlong,
    client_order_index: c_longlong,
    base_amount: c_longlong,
    price: c_int,
    is_ask: c_int,
    order_type: c_int,
    time_in_force: c_int,
    reduce_only: c_int,
    trigger_price: c_int,
    order_expiry: c_longlong,
    integrator_account_index: c_longlong,
    integrator_taker_fee: c_int,
    integrator_maker_fee: c_int,
    self_trade_behavior_mode: u8,
    self_trade_equality_mode: u8,
    skip_nonce: u8,
    nonce: c_longlong,
    api_key_index: c_int,
    account_index: c_longlong,
) -> SignedTxResponse;
type FnSignCancelOrder = unsafe extern "C" fn(
    market_index: c_longlong,
    order_index: c_longlong,
    skip_nonce: u8,
    nonce: c_longlong,
    api_key_index: c_int,
    account_index: c_longlong,
) -> SignedTxResponse;

/// Production Lighter signer backed by ABI-verified `elliottech/lighter-go` shared library.
/// Implements both `LighterTxSigner` (write orders/cancels) and `LighterAuthTokenProvider`
/// (authenticated read-only reconciliation endpoints).
pub struct RealLighterFfiSigner {
    lib: Library,
    api_key_index: i32,
    account_index: i64,
    ffi_lock: Mutex<()>,
}

unsafe impl Send for RealLighterFfiSigner {}
unsafe impl Sync for RealLighterFfiSigner {}

impl RealLighterFfiSigner {
    pub fn verify_library_abi(lib: &Library) -> Result<(), GatewayError> {
        unsafe {
            let _: Symbol<FnFree> = lib.get(b"Free").map_err(|e| {
                GatewayError::BusinessError(format!(
                    "incompatible lighter signer library (missing Free, v2+ ABI required): {e}"
                ))
            })?;
            let _: Symbol<FnCreateClient> = lib.get(b"CreateClient").map_err(|e| {
                GatewayError::BusinessError(format!("missing lighter CreateClient symbol: {e}"))
            })?;
            let _: Symbol<FnCheckClient> = lib.get(b"CheckClient").map_err(|e| {
                GatewayError::BusinessError(format!("missing lighter CheckClient symbol: {e}"))
            })?;
            let _: Symbol<FnSignCreateOrder> = lib.get(b"SignCreateOrder").map_err(|e| {
                GatewayError::BusinessError(format!("missing lighter SignCreateOrder symbol: {e}"))
            })?;
            let _: Symbol<FnSignCancelOrder> = lib.get(b"SignCancelOrder").map_err(|e| {
                GatewayError::BusinessError(format!("missing lighter SignCancelOrder symbol: {e}"))
            })?;
            let _: Symbol<FnCreateAuthToken> = lib.get(b"CreateAuthToken").map_err(|e| {
                GatewayError::BusinessError(format!("missing lighter CreateAuthToken symbol: {e}"))
            })?;
            if lib.get::<*const c_void>(b"SwitchAPIKey").is_ok() {
                return Err(GatewayError::BusinessError(
                    "incompatible legacy v1 lighter signer library detected (exports removed SwitchAPIKey); refusing to load"
                        .into(),
                ));
            }
        }
        Ok(())
    }

    pub fn new(
        rest_url: &str,
        signer_lib_path: &str,
        api_private_key_hex: &str,
        chain_id: i32,
        api_key_index: i32,
        account_index: i64,
    ) -> Result<Self, GatewayError> {
        let lib = unsafe {
            Library::new(signer_lib_path).map_err(|e| {
                GatewayError::BusinessError(format!(
                    "load lighter signer shared lib '{signer_lib_path}': {e}"
                ))
            })?
        };
        Self::verify_library_abi(&lib)?;
        let c_url = CString::new(rest_url.trim().trim_end_matches('/'))
            .map_err(|_| GatewayError::BusinessError("invalid lighter rest_url (NUL)".into()))?;
        let c_pk = CString::new(api_private_key_hex.trim().trim_start_matches("0x"))
            .map_err(|_| GatewayError::BusinessError("invalid lighter private key (NUL)".into()))?;

        unsafe {
            let create_client: Symbol<FnCreateClient> = lib
                .get(b"CreateClient")
                .map_err(|e| GatewayError::BusinessError(format!("get CreateClient: {e}")))?;
            let err_ptr = create_client(
                c_url.as_ptr(),
                c_pk.as_ptr(),
                chain_id as c_int,
                api_key_index as c_int,
                account_index as c_longlong,
            );
            if let Some(err_msg) = decode_and_free(&lib, err_ptr) {
                if !err_msg.is_empty() {
                    return Err(GatewayError::BusinessError(format!(
                        "lighter CreateClient failed: {err_msg}"
                    )));
                }
            }
        }
        Ok(Self {
            lib,
            api_key_index,
            account_index,
            ffi_lock: Mutex::new(()),
        })
    }
}

impl LighterAuthTokenProvider for RealLighterFfiSigner {
    fn create_auth_token(&self, deadline_sec: i64) -> Result<String, GatewayError> {
        let _guard = self
            .ffi_lock
            .lock()
            .map_err(|_| GatewayError::BusinessError("lighter ffi lock poisoned".into()))?;
        unsafe {
            let f: Symbol<FnCreateAuthToken> = self
                .lib
                .get(b"CreateAuthToken")
                .map_err(|e| GatewayError::BusinessError(format!("get CreateAuthToken: {e}")))?;
            let res = f(
                deadline_sec as c_longlong,
                self.api_key_index as c_int,
                self.account_index as c_longlong,
            );
            let err = decode_and_free(&self.lib, res.err_ptr);
            let tok = decode_and_free(&self.lib, res.str_ptr);
            if let Some(e) = err {
                if !e.is_empty() {
                    return Err(GatewayError::BusinessError(format!(
                        "lighter CreateAuthToken error: {e}"
                    )));
                }
            }
            tok.filter(|s| !s.is_empty()).ok_or_else(|| {
                GatewayError::BusinessError("lighter CreateAuthToken returned empty token".into())
            })
        }
    }
}

impl LighterTxSigner for RealLighterFfiSigner {
    fn account_index(&self) -> i64 {
        self.account_index
    }

    fn api_key_index(&self) -> i32 {
        self.api_key_index
    }

    fn create_auth_token(&self, deadline_sec: i64) -> Result<String, GatewayError> {
        <Self as LighterAuthTokenProvider>::create_auth_token(self, deadline_sec)
    }

    fn sign_create_order(
        &self,
        params: &LighterCreateOrderSignParams,
    ) -> Result<LighterSignedTx, GatewayError> {
        let _guard = self
            .ffi_lock
            .lock()
            .map_err(|_| GatewayError::BusinessError("lighter ffi lock poisoned".into()))?;
        let (lt_type, lt_tif, expiry) = match params.order_type {
            OrderType::Alo => (0, 2, -1i64),
            OrderType::Ioc => (0, 0, 0i64),
            OrderType::Gtc => (0, 1, -1i64),
        };
        unsafe {
            let sign_fn: Symbol<FnSignCreateOrder> = self
                .lib
                .get(b"SignCreateOrder")
                .map_err(|e| GatewayError::BusinessError(format!("get SignCreateOrder: {e}")))?;
            let res = sign_fn(
                params.market_index as c_longlong,
                params.client_order_index as c_longlong,
                params.base_amount as c_longlong,
                params.price_int as c_int,
                if params.is_ask { 1 } else { 0 },
                lt_type,
                lt_tif,
                if params.reduce_only { 1 } else { 0 },
                0,
                expiry as c_longlong,
                0,
                0,
                0,
                0,
                0,
                0,
                params.nonce as c_longlong,
                params.api_key_index as c_int,
                params.account_index as c_longlong,
            );
            decode_signed_tx_response(&self.lib, res)
        }
    }

    fn sign_cancel_order(
        &self,
        params: &LighterCancelOrderSignParams,
    ) -> Result<LighterSignedTx, GatewayError> {
        let _guard = self
            .ffi_lock
            .lock()
            .map_err(|_| GatewayError::BusinessError("lighter ffi lock poisoned".into()))?;
        unsafe {
            let sign_fn: Symbol<FnSignCancelOrder> = self
                .lib
                .get(b"SignCancelOrder")
                .map_err(|e| GatewayError::BusinessError(format!("get SignCancelOrder: {e}")))?;
            let res = sign_fn(
                params.market_index as c_longlong,
                params.order_index as c_longlong,
                0,
                params.nonce as c_longlong,
                params.api_key_index as c_int,
                params.account_index as c_longlong,
            );
            decode_signed_tx_response(&self.lib, res)
        }
    }
}

unsafe fn decode_and_free(lib: &Library, ptr: *mut c_void) -> Option<String> {
    if ptr.is_null() {
        return None;
    }
    let s = CStr::from_ptr(ptr as *const c_char)
        .to_string_lossy()
        .into_owned();
    if let Ok(free_fn) = lib.get::<FnFree>(b"Free") {
        free_fn(ptr);
    }
    Some(s)
}

unsafe fn decode_signed_tx_response(
    lib: &Library,
    res: SignedTxResponse,
) -> Result<LighterSignedTx, GatewayError> {
    let err = decode_and_free(lib, res.err);
    let tx_info = decode_and_free(lib, res.tx_info);
    let tx_hash = decode_and_free(lib, res.tx_hash).unwrap_or_default();
    let _msg = decode_and_free(lib, res.message_to_sign);
    if let Some(e) = err {
        if !e.is_empty() {
            return Err(GatewayError::BusinessError(format!(
                "lighter FFI error: {e}"
            )));
        }
    }
    let tx_info_json = tx_info.ok_or_else(|| {
        GatewayError::BusinessError("lighter FFI returned null tx_info".into())
    })?;
    Ok(LighterSignedTx {
        tx_type: res.tx_type,
        tx_info_json,
        tx_hash,
    })
}
