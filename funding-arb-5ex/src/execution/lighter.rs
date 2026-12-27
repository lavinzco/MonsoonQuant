use crate::execution::{normalize_symbol, VenueExecutor};
use crate::types::{
    CancelAck, CancelRequest, OrderAck, OrderQuery, OrderRequest, OrderStatus, OrderType, Side,
    Venue, VenueSnapshot,
};
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use libloading::{Library, Symbol};
use reqwest::Client;
use serde_json::Value;
use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int, c_longlong, c_void};
use std::sync::atomic::{AtomicI64, Ordering};

/// Exact 5-field C-ABI `SignedTxResponse` matching official `elliottech/lighter-go` SDK (`signer_client.py`).
/// Every non-null pointer MUST be freed via the library's own `Free(ptr)` export.
#[repr(C)]
pub struct SignedTxResponse {
    pub tx_type: u8,
    pub tx_info: *mut c_void,
    pub tx_hash: *mut c_void,
    pub message_to_sign: *mut c_void,
    pub err: *mut c_void,
}

/// 2-field C-ABI `StrOrErr` returned by `CreateAuthToken` (`lighter/signer_client.py:93, 218`).
#[repr(C)]
pub struct StrOrErr {
    pub str_ptr: *mut c_void,
    pub err_ptr: *mut c_void,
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

type FnCheckClient = unsafe extern "C" fn(api_key_index: c_int, account_index: c_longlong) -> *mut c_void;

/// Exact 19-argument `SignCreateOrder` matching official `lighter-go` ABI (P0-5).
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

/// Exact 6-argument `SignCancelOrder` matching official `lighter-go` ABI (P0-5).
type FnSignCancelOrder = unsafe extern "C" fn(
    market_index: c_longlong,
    order_index: c_longlong,
    skip_nonce: u8,
    nonce: c_longlong,
    api_key_index: c_int,
    account_index: c_longlong,
) -> SignedTxResponse;

/// Live LIGHTER Exchange executor using ABI-verified `elliottech/lighter-go` C-ABI FFI.
/// Separates `sendTx` submission confirmation from actual fill confirmation (P0-4).
pub struct LighterExecutor {
    rest_url: String,
    _lib: Library,
    api_key_index: i32,
    account_index: i64,
    nonce: AtomicI64,
    http: Client,
}

unsafe impl Send for LighterExecutor {}
unsafe impl Sync for LighterExecutor {}

impl LighterExecutor {
    /// Verifies required ABI symbols (`Free`, `CreateClient`, `CheckClient`, `SignCreateOrder`, `SignCancelOrder`)
    /// before allowing any FFI call (P0-5). Rejects incompatible/legacy libraries cleanly.
    pub fn verify_library_abi(lib: &Library) -> Result<()> {
        unsafe {
            let _: Symbol<FnFree> = lib
                .get(b"Free")
                .context("incompatible lighter signer library: missing `Free` symbol (v2+ ABI required)")?;
            let _: Symbol<FnCreateClient> = lib
                .get(b"CreateClient")
                .context("incompatible lighter signer library: missing `CreateClient`")?;
            let _: Symbol<FnCheckClient> = lib
                .get(b"CheckClient")
                .context("incompatible lighter signer library: missing `CheckClient` (v2+ ABI required)")?;
            let _: Symbol<FnSignCreateOrder> = lib
                .get(b"SignCreateOrder")
                .context("incompatible lighter signer library: missing `SignCreateOrder`")?;
            let _: Symbol<FnSignCancelOrder> = lib
                .get(b"SignCancelOrder")
                .context("incompatible lighter signer library: missing `SignCancelOrder`")?;
            let _: Symbol<FnCreateAuthToken> = lib
                .get(b"CreateAuthToken")
                .context("incompatible lighter signer library: missing `CreateAuthToken`")?;
            // Reject legacy v1 libraries that still export `SwitchAPIKey` (removed in 19-arg v2 ABI)
            if lib.get::<*const c_void>(b"SwitchAPIKey").is_ok() {
                return Err(anyhow!(
                    "incompatible legacy lighter signer library detected (exports removed `SwitchAPIKey`); refusing to load to prevent ABI UB"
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
    ) -> Result<Self> {
        let lib = unsafe {
            Library::new(signer_lib_path)
                .with_context(|| format!("load lighter signer shared lib at {signer_lib_path}"))?
        };
        Self::verify_library_abi(&lib)?;

        let c_url = CString::new(rest_url.trim_end_matches('/'))?;
        let c_pk = CString::new(api_private_key_hex.trim().trim_start_matches("0x"))?;

        unsafe {
            let create_client: Symbol<FnCreateClient> = lib.get(b"CreateClient")?;
            let err_ptr = create_client(
                c_url.as_ptr(),
                c_pk.as_ptr(),
                chain_id as c_int,
                api_key_index as c_int,
                account_index as c_longlong,
            );
            if let Some(err_msg) = decode_and_free(&lib, err_ptr) {
                if !err_msg.is_empty() {
                    return Err(anyhow!("lighter CreateClient failed: {err_msg}"));
                }
            }
        }

        let http = Client::builder()
            .timeout(std::time::Duration::from_secs(5))
            .build()?;

        Ok(Self {
            rest_url: rest_url.trim_end_matches('/').to_string(),
            _lib: lib,
            api_key_index,
            account_index,
            nonce: AtomicI64::new(-1),
            http,
        })
    }

    async fn next_nonce(&self) -> Result<i64> {
        let cur = self.nonce.load(Ordering::SeqCst);
        if cur >= 0 {
            return Ok(self.nonce.fetch_add(1, Ordering::SeqCst));
        }
        let url = format!(
            "{}/api/v1/nextNonce?account_index={}&api_key_index={}",
            self.rest_url, self.account_index, self.api_key_index
        );
        let val: Value = self
            .http
            .get(&url)
            .send()
            .await
            .context("GET lighter nextNonce")?
            .json()
            .await?;
        let fetched = val
            .get("nonce")
            .and_then(|v| v.as_i64())
            .ok_or_else(|| anyhow!("missing nonce in lighter response: {val}"))?;
        self.nonce.store(fetched + 1, Ordering::SeqCst);
        Ok(fetched)
    }

    fn sign_create_order_ffi(
        &self,
        market_index: i64,
        client_order_index: i64,
        base_amount: i64,
        price_int: i32,
        is_ask: bool,
        order_type: OrderType,
        reduce_only: bool,
        nonce: i64,
    ) -> Result<(u8, String, String)> {
        let (lt_type, lt_tif, expiry) = match order_type {
            OrderType::Alo => (0, 2, -1i64),
            OrderType::Ioc => (0, 0, 0i64),
            OrderType::Gtc => (0, 1, -1i64),
        };
        unsafe {
            let sign_fn: Symbol<FnSignCreateOrder> = self._lib.get(b"SignCreateOrder")?;
            let res = sign_fn(
                market_index as c_longlong,
                client_order_index as c_longlong,
                base_amount as c_longlong,
                price_int as c_int,
                if is_ask { 1 } else { 0 },
                lt_type,
                lt_tif,
                if reduce_only { 1 } else { 0 },
                0,
                expiry as c_longlong,
                0, // integrator_account_index
                0, // integrator_taker_fee
                0, // integrator_maker_fee
                0, // self_trade_behavior_mode
                0, // self_trade_equality_mode
                0, // skip_nonce
                nonce as c_longlong,
                self.api_key_index as c_int,
                self.account_index as c_longlong,
            );
            decode_signed_tx_response(&self._lib, res)
        }
    }

    /// Generates a short-lived Lighter API auth token via `CreateAuthToken` FFI (required for `accountActiveOrders`).
    fn create_auth_token(&self) -> Result<String> {
        let deadline = chrono::Utc::now().timestamp() + 600;
        unsafe {
            let f: Symbol<FnCreateAuthToken> = self._lib.get(b"CreateAuthToken")?;
            let res = f(
                deadline as c_longlong,
                self.api_key_index as c_int,
                self.account_index as c_longlong,
            );
            let err = decode_and_free(&self._lib, res.err_ptr);
            let tok = decode_and_free(&self._lib, res.str_ptr);
            if let Some(e) = err {
                if !e.is_empty() {
                    return Err(anyhow!("lighter CreateAuthToken error: {e}"));
                }
            }
            tok.filter(|s| !s.is_empty())
                .ok_or_else(|| anyhow!("lighter CreateAuthToken returned empty token"))
        }
    }

    async fn send_tx(&self, tx_type: u8, tx_info_json: &str) -> Result<(reqwest::StatusCode, Value)> {
        let url = format!("{}/api/v1/sendTx", self.rest_url);
        let resp = self
            .http
            .post(&url)
            .form(&[
                ("tx_type", tx_type.to_string()),
                ("tx_info", tx_info_json.to_string()),
            ])
            .send()
            .await
            .context("POST lighter /api/v1/sendTx")?;
        let status = resp.status();
        let val: Value = resp.json().await.unwrap_or(Value::Null);
        Ok((status, val))
    }
}

/// Parses a Lighter `sendTx` response safely (P0-4):
/// - Requires explicit `code == 200` (missing `code` -> `OrderStatus::Unknown`, NEVER defaults to success!)
/// - Never fabricates `OrderStatus::Filled`; returns `OrderStatus::Submitted` with `filled_qty = 0.0`
///   so actual fills are only credited after real fill/order query confirmation!
pub fn parse_lighter_send_tx_ack(
    req: &OrderRequest,
    client_order_index: i64,
    http_ok: bool,
    body: &Value,
    now_ms: i64,
) -> OrderAck {
    if !http_ok {
        return OrderAck {
            client_order_id: req.client_order_id.clone(),
            exchange_order_id: client_order_index.to_string(),
            venue: Venue::Lighter,
            symbol: req.symbol.clone(),
            side: req.side,
            status: OrderStatus::Unknown,
            filled_qty: 0.0,
            avg_fill_px: 0.0,
            fee_usd: 0.0,
            reason: Some(format!("http_error: {body}")),
            ts_ms: now_ms,
        };
    }
    match body.get("code").and_then(|c| c.as_i64()) {
        Some(200) => {
            // Prefix with `cid:` so cancel_order distinguishes client_order_index from confirmed exchange order_index (P1-3)
            let oid = body
                .get("tx_hash")
                .and_then(|v| v.as_str())
                .map(|s| format!("cid:{client_order_index}:{s}"))
                .unwrap_or_else(|| format!("cid:{client_order_index}"));
            OrderAck {
                client_order_id: req.client_order_id.clone(),
                exchange_order_id: oid,
                venue: Venue::Lighter,
                symbol: req.symbol.clone(),
                side: req.side,
                status: OrderStatus::Submitted,
                filled_qty: 0.0,
                avg_fill_px: 0.0,
                fee_usd: 0.0,
                reason: None,
                ts_ms: now_ms,
            }
        }
        Some(code) => OrderAck {
            client_order_id: req.client_order_id.clone(),
            exchange_order_id: client_order_index.to_string(),
            venue: Venue::Lighter,
            symbol: req.symbol.clone(),
            side: req.side,
            status: OrderStatus::Rejected,
            filled_qty: 0.0,
            avg_fill_px: 0.0,
            fee_usd: 0.0,
            reason: Some(format!("lighter_code_{code}: {body}")),
            ts_ms: now_ms,
        },
        None => OrderAck {
            client_order_id: req.client_order_id.clone(),
            exchange_order_id: client_order_index.to_string(),
            venue: Venue::Lighter,
            symbol: req.symbol.clone(),
            side: req.side,
            status: OrderStatus::Unknown,
            filled_qty: 0.0,
            avg_fill_px: 0.0,
            fee_usd: 0.0,
            reason: Some(format!("missing_code_in_response: {body}")),
            ts_ms: now_ms,
        },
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
) -> Result<(u8, String, String)> {
    let err = decode_and_free(lib, res.err);
    let tx_info = decode_and_free(lib, res.tx_info);
    let tx_hash = decode_and_free(lib, res.tx_hash).unwrap_or_default();
    let _msg = decode_and_free(lib, res.message_to_sign);

    if let Some(e) = err {
        if !e.is_empty() {
            return Err(anyhow!("lighter FFI error: {e}"));
        }
    }
    let info = tx_info.ok_or_else(|| anyhow!("lighter FFI returned null txInfo"))?;
    Ok((res.tx_type, info, tx_hash))
}

/// Round 3 Static Check P0: Matches a Lighter order from either `accountActiveOrders` or
/// `accountInactiveOrders` strictly by identifier type (`cid:` matches `client_order_index`;
/// plain numeric matches `order_index`), and resolves & returns the REAL exchange `order_index`!
pub fn parse_lighter_order_lookup(
    req: &OrderQuery,
    body: &Value,
    is_active_endpoint: bool,
    now_ms: i64,
) -> Option<OrderAck> {
    let orders = body.get("orders").and_then(|v| v.as_array())?;
    let (match_by_client, target_id) = if let Some(rest) = req.exchange_order_id.strip_prefix("cid:") {
        (true, rest.split(':').next().unwrap_or(""))
    } else {
        (false, req.exchange_order_id.as_str())
    };
    if target_id.is_empty() {
        return None;
    }

    for o in orders {
        let cidx = o
            .get("client_order_index")
            .and_then(|v| {
                v.as_i64()
                    .map(|n| n.to_string())
                    .or_else(|| v.as_str().map(str::to_string))
            })
            .unwrap_or_default();
        let oidx = o
            .get("order_index")
            .and_then(|v| {
                v.as_i64()
                    .map(|n| n.to_string())
                    .or_else(|| v.as_str().map(str::to_string))
            })
            .unwrap_or_default();
        let matched = if match_by_client {
            !cidx.is_empty() && cidx == target_id
        } else {
            !oidx.is_empty() && oidx == target_id
        };
        if !matched {
            continue;
        }
        let amount = |key: &str| {
            let v = o.get(key)?;
            v.as_f64().or_else(|| v.as_str()?.parse::<f64>().ok())
                .filter(|n| n.is_finite() && *n >= 0.0)
        };
        let filled = amount("filled_base_amount")?;
        if req.expected_qty > 0.0 && filled > req.expected_qty + 1e-9 {
            return None;
        }
        // IOC price is a limit. Missing execution value requires reconciliation.
        let avg_px = if filled > 0.0 {
            let px = amount("filled_quote_amount")? / filled;
            if !px.is_finite() || px <= 0.0 { return None; }
            px
        } else { 0.0 };
        let status_s = o
            .get("status")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_ascii_lowercase();
        let status = match status_s.as_str() {
            "filled" if filled > 0.0 => OrderStatus::Filled,
            s if s.contains("cancel") || s.contains("expired") => OrderStatus::Cancelled,
            s if s.contains("reject") || s.contains("fail") => OrderStatus::Rejected,
            "open" | "active" | "in-progress" => {
                if filled > 1e-12 {
                    OrderStatus::PartiallyFilled
                } else {
                    OrderStatus::Resting
                }
            }
            "" if is_active_endpoint => {
                if filled > 1e-12 {
                    OrderStatus::PartiallyFilled
                } else {
                    OrderStatus::Resting
                }
            }
            _ => OrderStatus::Unknown,
        };
        // Resolve & return real numeric exchange `order_index` when present (so cancel_order works cleanly!)
        let resolved_oid = if !oidx.is_empty() {
            oidx
        } else {
            req.exchange_order_id.clone()
        };
        return Some(OrderAck {
            client_order_id: req.client_order_id.clone(),
            exchange_order_id: resolved_oid,
            venue: Venue::Lighter,
            symbol: req.symbol.clone(),
            side: Side::Buy,
            status,
            filled_qty: filled,
            avg_fill_px: avg_px,
            fee_usd: 0.0,
            reason: None,
            ts_ms: now_ms,
        });
    }
    None
}

#[async_trait]
impl VenueExecutor for LighterExecutor {
    fn venue(&self) -> Venue {
        Venue::Lighter
    }

    async fn place_order(&self, req: &OrderRequest) -> Result<OrderAck> {
        let now_ms = chrono::Utc::now().timestamp_millis();
        let market_idx: i64 = req
            .market_id
            .parse()
            .with_context(|| format!("invalid lighter numeric market_id: {}", req.market_id))?;
        let step = if req.step_size > 0.0 {
            req.step_size
        } else {
            return Err(anyhow!("lighter place_order requires positive step_size"));
        };
        let tick = if req.tick_size > 0.0 {
            req.tick_size
        } else {
            return Err(anyhow!("lighter place_order requires positive tick_size"));
        };
        let base_amount = (req.qty / step).round() as i64;
        let price_int = (req.price / tick).round() as i32;
        let client_order_index = now_ms & 0x7FFF_FFFF;
        let nonce = self.next_nonce().await?;

        let (tx_type, tx_info, _tx_hash) = self.sign_create_order_ffi(
            market_idx,
            client_order_index,
            base_amount,
            price_int,
            req.side == Side::Sell,
            req.order_type,
            req.reduce_only,
            nonce,
        )?;
        let (http_status, val) = self.send_tx(tx_type, &tx_info).await?;
        Ok(parse_lighter_send_tx_ack(
            req,
            client_order_index,
            http_status.is_success(),
            &val,
            now_ms,
        ))
    }

    async fn cancel_order(&self, req: &CancelRequest) -> Result<CancelAck> {
        // P1-3: NEVER fall back to 0, and NEVER pass a `cid:` client_order_index to SignCancelOrder.
        // If `exchange_order_id` is still `cid:...`, first query Lighter to either confirm it is
        // already terminal (e.g. `canceled-post-only`) or resolve its real numeric `order_index`.
        let market_idx: i64 = req
            .market_id
            .parse()
            .with_context(|| format!("invalid lighter numeric market_id for cancel: {}", req.market_id))?;
        let resolved_oid_str = if req.exchange_order_id.starts_with("cid:") {
            let q = OrderQuery {
                venue: Venue::Lighter,
                symbol: req.symbol.clone(),
                raw_symbol: req.raw_symbol.clone(),
                market_id: req.market_id.clone(),
                client_order_id: req.client_order_id.clone(),
                exchange_order_id: req.exchange_order_id.clone(),
                expected_qty: 0.0,
            };
            let ack = self.query_order(&q).await?;
            if ack.status.is_terminal() {
                return Ok(CancelAck {
                    confirmed_cancelled: true,
                    terminal_status: Some(ack.status),
                    cum_filled_qty: Some(ack.filled_qty),
                    avg_fill_px: Some(ack.avg_fill_px),
                    cum_fee_usd: Some(ack.fee_usd),
                    reason: ack.reason,
                });
            }
            if ack.exchange_order_id.starts_with("cid:") || ack.exchange_order_id.is_empty() {
                return Ok(CancelAck {
                    confirmed_cancelled: false,
                    terminal_status: None,
                    cum_filled_qty: None,
                    avg_fill_px: None,
                    cum_fee_usd: None,
                    reason: Some(format!(
                        "lighter_cid_not_indexed_yet: {}",
                        req.exchange_order_id
                    )),
                });
            }
            ack.exchange_order_id
        } else {
            req.exchange_order_id.clone()
        };
        let order_idx: i64 = resolved_oid_str
            .parse()
            .with_context(|| format!("invalid lighter numeric exchange order_index for cancel: {resolved_oid_str}"))?;
        let nonce = self.next_nonce().await?;
        let (tx_type, tx_info, _) = unsafe {
            let f: Symbol<FnSignCancelOrder> = self._lib.get(b"SignCancelOrder")?;
            decode_signed_tx_response(
                &self._lib,
                f(
                    market_idx as c_longlong,
                    order_idx as c_longlong,
                    0,
                    nonce as c_longlong,
                    self.api_key_index as c_int,
                    self.account_index as c_longlong,
                ),
            )?
        };
        let (http_status, val) = self.send_tx(tx_type, &tx_info).await?;
        let ok = http_status.is_success() && val.get("code").and_then(|c| c.as_i64()) == Some(200);
        Ok(CancelAck {
            confirmed_cancelled: false, // Submission accepted; terminal state must be verified via query/WS
            terminal_status: None,
            cum_filled_qty: None,
            avg_fill_px: None,
            cum_fee_usd: None,
            reason: if ok {
                Some("cancel_tx_submitted_pending_confirmation".into())
            } else {
                Some(format!("cancel_failed http={} body={}", http_status.as_u16(), val))
            },
        })
    }

    async fn query_order(&self, req: &OrderQuery) -> Result<OrderAck> {
        let now_ms = chrono::Utc::now().timestamp_millis();
        // 1. Check active orders first (with mandatory `authorization` header; Round 4 static check)
        let auth_tok = self.create_auth_token()?;
        let active_url = format!(
            "{}/api/v1/accountActiveOrders?account_index={}&market_id={}&auth={}",
            self.rest_url, self.account_index, req.market_id, auth_tok
        );
        if let Ok(resp) = self
            .http
            .get(&active_url)
            .header("Authorization", &auth_tok)
            .send()
            .await
        {
            if resp.status().is_success() {
                if let Ok(body) = resp.json::<Value>().await {
                    if let Some(ack) = parse_lighter_order_lookup(req, &body, true, now_ms) {
                        return Ok(ack);
                    }
                }
            }
        }

        // 2. Fall back to inactive orders for terminal Filled / Cancelled status
        let inactive_url = format!(
            "{}/api/v1/accountInactiveOrders?account_index={}&market_id={}&limit=50&auth={}",
            self.rest_url, self.account_index, req.market_id, auth_tok
        );
        let resp = self
            .http
            .get(&inactive_url)
            .header("Authorization", &auth_tok)
            .send()
            .await?;
        if !resp.status().is_success() {
            return Ok(OrderAck {
                client_order_id: req.client_order_id.clone(),
                exchange_order_id: req.exchange_order_id.clone(),
                venue: Venue::Lighter,
                symbol: req.symbol.clone(),
                side: Side::Buy,
                status: OrderStatus::Unknown,
                filled_qty: 0.0,
                avg_fill_px: 0.0,
                fee_usd: 0.0,
                reason: Some(format!("query_http_{}", resp.status().as_u16())),
                ts_ms: now_ms,
            });
        }
        let body: Value = resp.json().await.unwrap_or(Value::Null);
        if let Some(ack) = parse_lighter_order_lookup(req, &body, false, now_ms) {
            return Ok(ack);
        }
        Ok(OrderAck {
            client_order_id: req.client_order_id.clone(),
            exchange_order_id: req.exchange_order_id.clone(),
            venue: Venue::Lighter,
            symbol: req.symbol.clone(),
            side: Side::Buy,
            status: OrderStatus::Unknown,
            filled_qty: 0.0,
            avg_fill_px: 0.0,
            fee_usd: 0.0,
            reason: Some("order_not_found_in_active_or_inactive".into()),
            ts_ms: now_ms,
        })
    }

    async fn funding_history(&self, since_ms: i64) -> Result<Vec<super::funding::Payment>> {
        let token = self.create_auth_token()?;
        let mut result = Vec::new();
        let mut cursor = String::new();
        let mut seen_cursors = std::collections::HashSet::new();
        for _ in 0..25 {
            let mut req = self
                .http
                .get(format!("{}/api/v1/positionFunding", self.rest_url))
                .header("Authorization", &token)
                .query(&[("account_index", self.account_index), ("limit", 100)]);
            if !cursor.is_empty() {
                req = req.query(&[("cursor", &cursor)]);
            }
            let page: Value = req.send().await?.error_for_status()?.json().await?;
            let parsed = super::funding::parse_page(Venue::Lighter, &page, since_ms)?;
            cursor = page["next_cursor"].as_str().unwrap_or_default().to_owned();
            let stop = super::funding::should_stop_reverse_pagination(&parsed, since_ms, &cursor);
            result.extend(parsed.payments);
            if stop {
                return Ok(result);
            }
            if !seen_cursors.insert(cursor.clone()) {
                return Ok(result);
            }
        }
        Err(anyhow!("funding pagination exceeded safety limit"))
    }

    async fn query_account_snapshot(&self) -> Result<VenueSnapshot> {
        let mut snap = VenueSnapshot {
            venue: Some(Venue::Lighter),
            ..Default::default()
        };
        let url = format!(
            "{}/api/v1/account?by=index&value={}",
            self.rest_url, self.account_index
        );
        let resp = self.http.get(&url).send().await?;
        if !resp.status().is_success() {
            return Err(anyhow!(
                "lighter account snapshot HTTP {}: refusing to treat error as empty account",
                resp.status().as_u16()
            ));
        }
        let val: Value = resp.json().await.context("decode lighter account snapshot")?;
        let acct = val
            .pointer("/accounts/0")
            .ok_or_else(|| anyhow!("malformed lighter account snapshot (missing accounts[0]): {val}"))?;
        let parse_num = |v: Option<&Value>| -> Option<f64> {
            let v = v?;
            v.as_f64()
                .or_else(|| v.as_str().and_then(|s| s.trim().parse::<f64>().ok()))
        };
        snap.equity_usd = parse_num(acct.get("total_asset_value"))
            .or_else(|| parse_num(acct.get("collateral")));
        snap.available_margin_usd = parse_num(acct.get("available_balance"))
            .or(snap.equity_usd);
        if let Some(positions) = acct.get("positions").and_then(|v| v.as_array()) {
            for p in positions {
                if let (Some(sym), Some(sz_s)) = (
                    p.get("symbol").and_then(|v| v.as_str()),
                    p.get("position").and_then(|v| v.as_str()),
                ) {
                    if let Ok(sz) = sz_s.parse::<f64>() {
                        let sign = p.get("sign").and_then(|v| v.as_i64()).unwrap_or(1) as f64;
                        if sz.abs() > 1e-12 {
                            *snap.positions.entry(normalize_symbol(sym)).or_insert(0.0) +=
                                sz * sign;
                        }
                    }
                }
            }
        }
        // Populate active open order IDs as well (with mandatory auth token)
        let auth_tok = self.create_auth_token()?;
        let active_url = format!(
            "{}/api/v1/accountActiveOrders?account_index={}&auth={}",
            self.rest_url, self.account_index, auth_tok
        );
        let active_resp = self
            .http
            .get(&active_url)
            .header("Authorization", &auth_tok)
            .send()
            .await?;
        if !active_resp.status().is_success() {
            return Err(anyhow!(
                "lighter active orders snapshot HTTP {}: refusing incomplete snapshot",
                active_resp.status().as_u16()
            ));
        }
        let active_val: Value = active_resp
            .json()
            .await
            .context("decode lighter active orders snapshot")?;
        let orders = active_val
            .get("orders")
            .and_then(|v| v.as_array())
            .ok_or_else(|| anyhow!("malformed lighter active orders response: {active_val}"))?;
        for o in orders {
            let id = o["order_index"].as_u64().or_else(|| o["order_index"].as_str()?.parse().ok())
                .ok_or_else(|| anyhow!("unidentified Lighter open order"))?;
            snap.open_order_ids.push(id.to_string());
        }
        Ok(snap)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_lighter_abi_struct_layout_and_send_tx_parsing() {
        // P0-5: Verify 5-field SignedTxResponse C-ABI layout (1 u8 + padding + 4 pointers = 40 bytes on 64-bit)
        assert_eq!(std::mem::size_of::<SignedTxResponse>(), 40);
        assert_eq!(std::mem::offset_of!(SignedTxResponse, tx_type), 0);
        assert_eq!(std::mem::offset_of!(SignedTxResponse, tx_info), 8);
        assert_eq!(std::mem::offset_of!(SignedTxResponse, tx_hash), 16);
        assert_eq!(std::mem::offset_of!(SignedTxResponse, message_to_sign), 24);
        assert_eq!(std::mem::offset_of!(SignedTxResponse, err), 32);

        // P0-4: Verify sendTx NEVER fabricates Filled and missing `code` yields Unknown
        let req = OrderRequest {
            client_order_id: "cid-1".into(),
            venue: Venue::Lighter,
            symbol: "SOL".into(),
            raw_symbol: "SOL".into(),
            market_id: "2".into(),
            side: Side::Buy,
            order_type: OrderType::Ioc,
            price: 185.0,
            qty: 5.0,
            reduce_only: false,
            tick_size: 0.01,
            step_size: 0.1,
        };
        let ack_ok = parse_lighter_send_tx_ack(
            &req,
            12345,
            true,
            &json!({"code": 200, "tx_hash": "0xabc"}),
            1000,
        );
        assert_eq!(ack_ok.status, OrderStatus::Submitted);
        assert_eq!(ack_ok.filled_qty, 0.0);

        let ack_missing_code =
            parse_lighter_send_tx_ack(&req, 12345, true, &json!({"tx_hash": "0xabc"}), 1000);
        assert_eq!(ack_missing_code.status, OrderStatus::Unknown);
        assert_eq!(ack_missing_code.filled_qty, 0.0);

        let ack_err = parse_lighter_send_tx_ack(
            &req,
            12345,
            true,
            &json!({"code": 21706, "message": "invalid nonce"}),
            1000,
        );
        assert_eq!(ack_err.status, OrderStatus::Rejected);
        assert_eq!(ack_err.filled_qty, 0.0);
    }

    #[test]
    fn test_lighter_parse_canceled_post_only_status() {
        let q = OrderQuery {
            venue: Venue::Lighter,
            symbol: "MON".into(),
            raw_symbol: "MON".into(),
            market_id: "91".into(),
            client_order_id: "c_mon".into(),
            exchange_order_id: "cid:123456:0xabc".into(),
            expected_qty: 500.0,
        };
        let body = serde_json::json!({
            "orders": [{
                "client_order_index": 123456,
                "order_index": 987654321,
                "status": "canceled-post-only",
                "filled_base_amount": "0",
                "price": "1.0"
            }]
        });
        let ack = parse_lighter_order_lookup(&q, &body, false, 1000).unwrap();
        assert_eq!(ack.status, OrderStatus::Cancelled);
        assert_eq!(ack.exchange_order_id, "987654321");
        let mut trade = body.clone();
        trade["orders"][0]["status"] = json!("filled");
        trade["orders"][0]["filled_base_amount"] = json!("500");
        assert!(parse_lighter_order_lookup(&q, &trade, false, 1000).is_none());
        trade["orders"][0]["filled_quote_amount"] = json!("495");
        let fill = parse_lighter_order_lookup(&q, &trade, false, 1000).unwrap();
        assert!((fill.avg_fill_px - 0.99).abs() < 1e-12);
        assert!((ack.filled_qty - 0.0).abs() < 1e-12);
    }
}
