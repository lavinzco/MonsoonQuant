use crate::execution::entropy::keccak256;
use crate::execution::{normalize_symbol, VenueExecutor};
use crate::types::{
    CancelAck, CancelRequest, FeeStatus, OrderAck, OrderQuery, OrderRequest, OrderStatus,
    OrderType, Side, Venue, VenueSnapshot,
};
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD as B64, Engine};
use k256::ecdsa::SigningKey;
use reqwest::Client;
use serde_json::{json, Value};

const ACTION_PLACE_ORDER: &[u8] = b"RISE_PERPS_PLACE_ORDER_V1";
const ACTION_CANCEL_ORDER: &[u8] = b"RISE_PERPS_CANCEL_ORDER_V1";
const V3_FLAG_PERMIT: u8 = 1;
const V3_FLAG_CLIENT_ID: u8 = 4;

/// Live RISEX Exchange executor aligned with official RISEx V3 SDK (`risex/_encoding.py` & `risex/_signing.py`, P1-1):
/// - Bitwise 256-bit `encode_order_data` (`market_id`, `size_steps`, `price_ticks`, `order_flags`, `header_version=1`)
/// - `get_place_order_hash` ABI encoding (`bytes32, uint8, uint256, uint16, uint64, uint16`)
/// - EIP-712 `VerifyWitness` `permit` with Base64 signature
/// - Wire payload: `market_id` (int), `side` (0=LONG/1=SHORT), `order_type` (0=MARKET/1=LIMIT),
///   `price_ticks`, `size_steps`, `time_in_force` (0=GTC/3=IOC), `post_only`, `reduce_only`, `stp_mode`, `ttl_units`, `permit`.
pub struct RisexExecutor {
    rest_url: String,
    signing_key: SigningKey,
    signer_address: String,
    account_address: String,
    target_address: String,
    verifying_contract: String,
    chain_id: u64,
    http: Client,
}

impl RisexExecutor {
    pub fn new(
        rest_url: &str,
        eth_private_key_hex: &str,
        account_address: Option<&str>,
        target_address: Option<&str>,
        verifying_contract: Option<&str>,
        chain_id: u64,
    ) -> Result<Self> {
        let clean = eth_private_key_hex.trim().trim_start_matches("0x");
        let bytes = hex::decode(clean).context("decode RISEX_ETH_PRIVATE_KEY_HEX")?;
        if bytes.len() != 32 {
            return Err(anyhow!("RISEX_ETH_PRIVATE_KEY_HEX must be 32 bytes"));
        }
        let signing_key =
            SigningKey::from_slice(&bytes).context("invalid secp256k1 private key for RISEx")?;
        let signer_address = derive_eth_address(&signing_key);
        let account = account_address
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| signer_address.clone());
        let target = target_address
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "0x0000000000000000000000000000000000000000".to_string());
        let verifying = verifying_contract
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "0x0000000000000000000000000000000000000000".to_string());

        let http = Client::builder()
            .timeout(std::time::Duration::from_secs(5))
            .build()?;

        Ok(Self {
            rest_url: rest_url.trim_end_matches('/').to_string(),
            signing_key,
            signer_address,
            account_address: account,
            target_address: target,
            verifying_contract: verifying,
            chain_id,
            http,
        })
    }

    /// Exact bitwise packing matching `risex/_encoding.py::encode_order_data`.
    pub fn encode_order_data(
        market_id: u16,
        size_steps: u32,
        price_ticks: u32,
        side: Side,
        is_limit: bool,
        tif_code: u8,
        post_only: bool,
        reduce_only: bool,
        stp_mode: u8,
    ) -> Result<u128> {
        if price_ticks >= (1 << 24) {
            return Err(anyhow!("risex price_ticks={price_ticks} exceeds 24 bits"));
        }
        let mut order_flags: u8 = 0;
        if side == Side::Sell {
            order_flags |= 1; // bit 0: 0=LONG, 1=SHORT
        }
        if post_only {
            order_flags |= 2; // bit 1: post_only
        }
        if reduce_only {
            order_flags |= 4; // bit 2: reduce_only
        }
        order_flags |= (stp_mode & 3) << 3; // bits 3-4: stp_mode
        order_flags |= (if is_limit { 1 } else { 0 }) << 5; // bit 5: order_type (0=MARKET, 1=LIMIT)
        order_flags |= (tif_code & 3) << 6; // bits 6-7: time_in_force (0=GTC, 1=GTT, 2=FOK, 3=IOC)

        let header_version: u128 = 1;
        let mut data: u128 = 0;
        data |= ((market_id as u128) & 0xFFFF) << 70;
        data |= ((size_steps as u128) & 0xFFFF_FFFF) << 38;
        data |= ((price_ticks as u128) & 0xFF_FFFF) << 14;
        data |= ((order_flags as u128) & 0xFF) << 6;
        data |= (header_version & 0x1F) << 1;
        Ok(data)
    }

    /// Exact `get_place_order_hash` matching `risex/_encoding.py`.
    pub fn get_place_order_hash(
        market_id: u16,
        size_steps: u32,
        price_ticks: u32,
        side: Side,
        is_limit: bool,
        tif_code: u8,
        post_only: bool,
        reduce_only: bool,
        stp_mode: u8,
        client_order_id_u64: u64,
    ) -> Result<[u8; 32]> {
        let order_data = Self::encode_order_data(
            market_id,
            size_steps,
            price_ticks,
            side,
            is_limit,
            tif_code,
            post_only,
            reduce_only,
            stp_mode,
        )?;
        let mut header_flags = V3_FLAG_PERMIT;
        if client_order_id_u64 != 0 {
            header_flags |= V3_FLAG_CLIENT_ID;
        }
        let action_hash = keccak256(ACTION_PLACE_ORDER);
        // ABI encode: ["bytes32", "uint8", "uint256", "uint16", "uint64", "uint16"] = 6 * 32 = 192 bytes
        let mut buf = Vec::with_capacity(192);
        buf.extend_from_slice(&action_hash);
        buf.extend_from_slice(&u128_to_word(header_flags as u128));
        buf.extend_from_slice(&u128_to_word(order_data));
        buf.extend_from_slice(&u128_to_word(0)); // builder_id
        buf.extend_from_slice(&u128_to_word(client_order_id_u64 as u128));
        buf.extend_from_slice(&u128_to_word(0)); // ttl_units
        Ok(keccak256(&buf))
    }

    pub fn get_cancel_order_hash(market_id: u64, order_id_u128: u128) -> [u8; 32] {
        let action_hash = keccak256(ACTION_CANCEL_ORDER);
        let mut buf = Vec::with_capacity(96);
        buf.extend_from_slice(&action_hash);
        buf.extend_from_slice(&u128_to_word(market_id as u128));
        buf.extend_from_slice(&u128_to_word(order_id_u128));
        keccak256(&buf)
    }

    /// Signs EIP-712 `VerifyWitness` and builds the exact `permit` object (Base64 signature).
    pub fn build_permit_json(
        &self,
        action_hash: [u8; 32],
        nonce_anchor: u64,
        nonce_bitmap_index: u8,
        deadline: u32,
    ) -> Result<Value> {
        let domain_type_hash = keccak256(
            b"EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)",
        );
        let name_hash = keccak256(b"RISEx");
        let version_hash = keccak256(b"1");
        let chain_word = u128_to_word(self.chain_id as u128);
        let vc_word = addr_to_word(&self.verifying_contract)?;

        let mut domain_enc = Vec::with_capacity(160);
        domain_enc.extend_from_slice(&domain_type_hash);
        domain_enc.extend_from_slice(&name_hash);
        domain_enc.extend_from_slice(&version_hash);
        domain_enc.extend_from_slice(&chain_word);
        domain_enc.extend_from_slice(&vc_word);
        let domain_sep = keccak256(&domain_enc);

        let witness_type_hash = keccak256(
            b"VerifyWitness(address account,address target,bytes32 hash,uint48 nonceAnchor,uint8 nonceBitmap,uint32 deadline)",
        );
        let mut struct_enc = Vec::with_capacity(224);
        struct_enc.extend_from_slice(&witness_type_hash);
        struct_enc.extend_from_slice(&addr_to_word(&self.account_address)?);
        struct_enc.extend_from_slice(&addr_to_word(&self.target_address)?);
        struct_enc.extend_from_slice(&action_hash);
        struct_enc.extend_from_slice(&u128_to_word(nonce_anchor as u128));
        struct_enc.extend_from_slice(&u128_to_word(nonce_bitmap_index as u128));
        struct_enc.extend_from_slice(&u128_to_word(deadline as u128));
        let struct_hash = keccak256(&struct_enc);

        let mut pre = Vec::with_capacity(66);
        pre.extend_from_slice(&[0x19, 0x01]);
        pre.extend_from_slice(&domain_sep);
        pre.extend_from_slice(&struct_hash);
        let digest = keccak256(&pre);

        let (sig, recid) = self
            .signing_key
            .sign_prehash_recoverable(&digest)
            .map_err(|e| anyhow!("risex VerifyWitness sign failed: {e}"))?;
        let mut sig65 = [0u8; 65];
        sig65[..64].copy_from_slice(&sig.to_bytes());
        sig65[64] = recid.to_byte() + 27;
        let sig_b64 = B64.encode(sig65);

        Ok(json!({
            "account": self.account_address,
            "signer": self.signer_address,
            "nonce_anchor": nonce_anchor,
            "nonce_bitmap_index": nonce_bitmap_index,
            "deadline": deadline,
            "signature": sig_b64,
        }))
    }

    /// Builds the exact `/v1/orders/place` JSON payload matching `risex/client.py::place_order` (P1-1).
    pub fn build_place_order_payload(
        &self,
        req: &OrderRequest,
        nonce_anchor: u64,
        nonce_bitmap_index: u8,
        deadline: u32,
        client_order_id_u64: u64,
    ) -> Result<Value> {
        let market_id: u16 = req
            .market_id
            .parse()
            .with_context(|| format!("risex requires numeric market_id, got {}", req.market_id))?;
        if req.step_size <= 0.0 || req.tick_size <= 0.0 {
            return Err(anyhow!(
                "risex place_order requires positive tick_size and step_size"
            ));
        }
        let size_steps = (req.qty / req.step_size).round() as u32;
        let price_ticks = (req.price / req.tick_size).round() as u32;
        let (tif_code, post_only) = match req.order_type {
            OrderType::Alo => (0u8, true),  // GTC + post_only=true
            OrderType::Ioc => (3u8, false), // IOC
            OrderType::Gtc => (0u8, false), // GTC
        };
        let is_limit = true; // OrderType::LIMIT = 1
        let stp_mode = 1u8; // EXPIRE_TAKER = 1

        let action_hash = Self::get_place_order_hash(
            market_id,
            size_steps,
            price_ticks,
            req.side,
            is_limit,
            tif_code,
            post_only,
            req.reduce_only,
            stp_mode,
            client_order_id_u64,
        )?;
        let permit = self.build_permit_json(action_hash, nonce_anchor, nonce_bitmap_index, deadline)?;

        Ok(json!({
            "market_id": market_id,
            "side": match req.side { Side::Buy => 0, Side::Sell => 1 },
            "order_type": 1,
            "price_ticks": price_ticks,
            "size_steps": size_steps,
            "time_in_force": tif_code,
            "post_only": post_only,
            "reduce_only": req.reduce_only,
            "stp_mode": stp_mode,
            "ttl_units": 0,
            "client_order_id": client_order_id_u64.to_string(),
            "permit": permit,
        }))
    }

    async fn fetch_nonce_state(&self) -> Result<(u64, u8)> {
        // Aligned with official RISEx SDK (`risex/info_client.py`): `/v1/nonce-state/{account}`
        let url = format!("{}/v1/nonce-state/{}", self.rest_url, self.account_address);
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .context("GET risex /v1/nonce-state")?;
        if !resp.status().is_success() {
            return Err(anyhow!(
                "risex nonce-state HTTP {}: refusing to proceed with fallback zero nonce",
                resp.status().as_u16()
            ));
        }
        let val: Value = resp
            .json()
            .await
            .context("decode risex nonce-state JSON")?;
        Self::parse_nonce_state(&val)
    }

    /// Strictly parses `nonce_anchor` and `current_bitmap_index` without zero fallback (P1-1).
    pub fn parse_nonce_state(val: &Value) -> Result<(u64, u8)> {
        let root = val.get("data").unwrap_or(val);
        let anchor = root
            .get("nonce_anchor")
            .and_then(|v| {
                v.as_u64()
                    .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()))
            })
            .ok_or_else(|| anyhow!("missing or invalid `nonce_anchor` in risex nonce-state: {val}"))?;
        let bitmap_u64 = root
            .get("current_bitmap_index")
            .and_then(|v| {
                v.as_u64()
                    .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()))
            })
            .ok_or_else(|| {
                anyhow!("missing or invalid `current_bitmap_index` in risex nonce-state: {val}")
            })?;
        let bitmap = u8::try_from(bitmap_u64)
            .map_err(|_| anyhow!("risex current_bitmap_index out of u8 range: {bitmap_u64}"))?;
        Ok((anchor, bitmap))
    }

    /// Parses RISEx cancel response checking BOTH HTTP status and business body (P1-3).
    pub fn parse_cancel_response(http_ok: bool, http_code: u16, body: &Value) -> CancelAck {
        if !http_ok {
            return CancelAck {
                confirmed_cancelled: false,
                terminal_status: None,
                cum_filled_qty: None,
                avg_fill_px: None,
                cum_fee_usd: None,
                fee_status: FeeStatus::Missing,
                reason: Some(format!("risex_cancel_http_{http_code}: {body}")),
            };
        }
        if body.get("error").is_some() || body.get("success") == Some(&Value::Bool(false)) {
            return CancelAck {
                confirmed_cancelled: false,
                terminal_status: None,
                cum_filled_qty: None,
                avg_fill_px: None,
                cum_fee_usd: None,
                fee_status: FeeStatus::Missing,
                reason: Some(format!("risex_cancel_rejected: {body}")),
            };
        }
        let status_s = body
            .get("status")
            .or_else(|| body.pointer("/data/status"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        let confirmed = matches!(status_s.as_str(), "cancelled" | "canceled")
            || (status_s.is_empty() && body.get("cancelled") == Some(&Value::Bool(true)));
        let filled = body
            .get("filled_size")
            .or_else(|| body.pointer("/data/filled_size"))
            .and_then(|v| v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse().ok())));
        CancelAck {
            confirmed_cancelled: confirmed,
            terminal_status: if confirmed {
                Some(OrderStatus::Cancelled)
            } else {
                None
            },
            cum_filled_qty: filled,
            avg_fill_px: None,
            cum_fee_usd: None,
            fee_status: FeeStatus::Missing,
            reason: if confirmed {
                None
            } else {
                Some(format!("risex_cancel_unconfirmed_body: {body}"))
            },
        }
    }

    /// Strictly parses RISEx `/v1/orders/open` response: requires an explicit `orders` array
    /// and rejects error/empty objects (Round 4 static check).
    pub fn parse_open_orders_contains(val: &Value, exchange_order_id: &str) -> Option<bool> {
        if val.get("error").is_some() || val.get("success") == Some(&Value::Bool(false)) {
            return None;
        }
        let arr = val
            .pointer("/data/orders")
            .or_else(|| val.get("orders"))
            .and_then(|v| v.as_array())?;
        let found = arr.iter().any(|o| {
            o.get("order_id")
                .and_then(|id| {
                    id.as_str()
                        .map(str::to_string)
                        .or_else(|| id.as_i64().map(|n| n.to_string()))
                })
                .map(|id| id == exchange_order_id)
                .unwrap_or(false)
        });
        Some(found)
    }

    /// Strictly parses RISEx `/v1/trade-history` response: requires an explicit `trades` array,
    /// parses both numeric and string amounts/fees, and distinguishes missing fees from confirmed zero fees.
    pub fn parse_trade_history_fills(
        val: &Value,
        exchange_order_id: &str,
    ) -> Option<(f64, f64, f64, FeeStatus)> {
        if val.get("error").is_some() || val.get("success") == Some(&Value::Bool(false)) {
            return None;
        }
        let arr = val
            .pointer("/data/trades")
            .or_else(|| val.get("trades"))
            .and_then(|v| v.as_array())?;
        let parse_num = |v: Option<&Value>| -> Option<f64> {
            let v = v?;
            v.as_f64()
                .or_else(|| v.as_i64().map(|n| n as f64))
                .or_else(|| v.as_str().and_then(|s| s.trim().parse::<f64>().ok()))
                .filter(|x| x.is_finite())
        };
        let mut q = 0.0;
        let mut n = 0.0;
        let mut f_sum = 0.0;
        let mut matched = 0usize;
        let mut any_fee_missing = false;
        let mut any_fee_reported = false;
        for tr in arr {
            let oid = tr
                .get("order_id")
                .and_then(|v| {
                    v.as_str()
                        .map(str::to_string)
                        .or_else(|| v.as_i64().map(|x| x.to_string()))
                })
                .unwrap_or_default();
            if oid == exchange_order_id {
                matched += 1;
                let sz = parse_num(tr.get("size")).map(f64::abs).unwrap_or(0.0);
                let px = parse_num(tr.get("price")).unwrap_or(0.0);
                let (f_val, f_st) = FeeStatus::from_optional_fee(parse_num(tr.get("fee")));
                match f_st {
                    FeeStatus::Missing => any_fee_missing = true,
                    FeeStatus::Reported => any_fee_reported = true,
                    FeeStatus::ConfirmedZero => {}
                }
                q += sz;
                n += sz * px;
                f_sum += f_val;
            }
        }
        let fee_status = if matched == 0 {
            FeeStatus::ConfirmedZero
        } else if any_fee_missing {
            FeeStatus::Missing
        } else if any_fee_reported || f_sum > 1e-12 {
            FeeStatus::Reported
        } else {
            FeeStatus::ConfirmedZero
        };
        Some((q, n, f_sum, fee_status))
    }

    /// Round 3/4 Static Check P0: Combines open-order presence, trade-history cumulative fills,
    /// and `expected_qty` to accurately distinguish `Resting`, `PartiallyFilled`, `Filled`,
    /// `Cancelled` (partial or zero), and `Unknown` (on any query/parse error).
    pub fn resolve_order_query_status(
        open_query_ok: bool,
        is_open: bool,
        trades_query_ok: bool,
        filled_qty: f64,
        expected_qty: f64,
    ) -> OrderStatus {
        if !open_query_ok || !trades_query_ok {
            return OrderStatus::Unknown;
        }
        if is_open {
            if filled_qty > 1e-12 {
                OrderStatus::PartiallyFilled
            } else {
                OrderStatus::Resting
            }
        } else if expected_qty > 1e-12 && filled_qty >= expected_qty - 1e-9 {
            OrderStatus::Filled
        } else {
            OrderStatus::Cancelled
        }
    }
}

fn u128_to_word(v: u128) -> [u8; 32] {
    let mut w = [0u8; 32];
    w[16..].copy_from_slice(&v.to_be_bytes());
    w
}

fn addr_to_word(addr: &str) -> Result<[u8; 32]> {
    let clean = addr.trim().trim_start_matches("0x");
    let b = hex::decode(clean).with_context(|| format!("invalid eth address {addr}"))?;
    if b.len() != 20 {
        return Err(anyhow!("eth address must be 20 bytes: {addr}"));
    }
    let mut w = [0u8; 32];
    w[12..].copy_from_slice(&b);
    Ok(w)
}

fn derive_eth_address(sk: &SigningKey) -> String {
    let vk = sk.verifying_key();
    let encoded = vk.to_encoded_point(false);
    let pub_bytes = &encoded.as_bytes()[1..];
    let hash = keccak256(pub_bytes);
    format!("0x{}", hex::encode(&hash[12..]))
}

#[async_trait]
impl VenueExecutor for RisexExecutor {
    fn venue(&self) -> Venue {
        Venue::Risex
    }

    async fn place_order(&self, req: &OrderRequest) -> Result<OrderAck> {
        let now_ms = chrono::Utc::now().timestamp_millis();
        let (anchor, bitmap) = self.fetch_nonce_state().await?;
        let deadline = (now_ms / 1000) as u32 + 300;
        let cid_u64 = (now_ms as u64) & 0xFFFF_FFFF;
        let payload = self.build_place_order_payload(req, anchor, bitmap, deadline, cid_u64)?;

        let url = format!("{}/v1/orders/place", self.rest_url);
        let resp = match self.http.post(&url).json(&payload).send().await {
            Ok(r) => r,
            Err(e) => {
                // Timeout / transport error: broadcast may have landed -> Unknown (P0-2)
                return Ok(OrderAck {
                    client_order_id: req.client_order_id.clone(),
                    exchange_order_id: String::new(),
                    venue: Venue::Risex,
                    symbol: req.symbol.clone(),
                    side: req.side,
                    status: OrderStatus::Unknown,
                    filled_qty: 0.0,
                    avg_fill_px: 0.0,
                    fee_usd: 0.0,
                    fee_status: FeeStatus::Missing,
                    reason: Some(format!("transport_error: {e}")),
                    ts_ms: now_ms,
                });
            }
        };
        let sc = resp.status();
        let val: Value = resp.json().await.unwrap_or(Value::Null);

        if !sc.is_success() {
            return Ok(OrderAck {
                client_order_id: req.client_order_id.clone(),
                exchange_order_id: String::new(),
                venue: Venue::Risex,
                symbol: req.symbol.clone(),
                side: req.side,
                status: OrderStatus::Rejected,
                filled_qty: 0.0,
                avg_fill_px: 0.0,
                fee_usd: 0.0,
                fee_status: FeeStatus::ConfirmedZero,
                reason: Some(format!("http {}: {}", sc.as_u16(), val)),
                ts_ms: now_ms,
            });
        }

        let oid = val
            .get("order_id")
            .and_then(|v| v.as_str().map(str::to_string).or_else(|| v.as_i64().map(|n| n.to_string())))
            .unwrap_or_default();
        if oid.is_empty() {
            return Ok(OrderAck {
                client_order_id: req.client_order_id.clone(),
                exchange_order_id: String::new(),
                venue: Venue::Risex,
                symbol: req.symbol.clone(),
                side: req.side,
                status: OrderStatus::Unknown,
                filled_qty: 0.0,
                avg_fill_px: 0.0,
                fee_usd: 0.0,
                fee_status: FeeStatus::Missing,
                reason: Some(format!("missing_order_id: {val}")),
                ts_ms: now_ms,
            });
        }

        // Separate submission from fill confirmation: ALO rests, IOC is Submitted pending trade_history query
        let status = match req.order_type {
            OrderType::Alo => OrderStatus::Resting,
            OrderType::Ioc | OrderType::Gtc => OrderStatus::Submitted,
        };
        Ok(OrderAck {
            client_order_id: req.client_order_id.clone(),
            exchange_order_id: oid,
            venue: Venue::Risex,
            symbol: req.symbol.clone(),
            side: req.side,
            status,
            filled_qty: 0.0,
            avg_fill_px: 0.0,
            fee_usd: 0.0,
            fee_status: FeeStatus::Missing,
            reason: None,
            ts_ms: now_ms,
        })
    }

    async fn cancel_order(&self, req: &CancelRequest) -> Result<CancelAck> {
        let market_id: u64 = req
            .market_id
            .parse()
            .with_context(|| format!("invalid risex numeric market_id: {}", req.market_id))?;
        let oid_num: u128 = if req.exchange_order_id.starts_with("0x") {
            u128::from_str_radix(req.exchange_order_id.trim_start_matches("0x"), 16)
        } else {
            req.exchange_order_id.parse()
        }
        .with_context(|| format!("invalid risex order_id: {}", req.exchange_order_id))?;

        let (anchor, bitmap) = self.fetch_nonce_state().await?;
        let deadline = (chrono::Utc::now().timestamp()) as u32 + 300;
        let action_hash = Self::get_cancel_order_hash(market_id, oid_num);
        let permit = self.build_permit_json(action_hash, anchor, bitmap, deadline)?;

        let payload = json!({
            "market_id": market_id,
            "order_id": req.exchange_order_id,
            "permit": permit,
        });
        let url = format!("{}/v1/orders/cancel", self.rest_url);
        let resp = self.http.post(&url).json(&payload).send().await?;
        let sc = resp.status();
        let body: Value = resp.json().await.unwrap_or(Value::Null);
        Ok(Self::parse_cancel_response(sc.is_success(), sc.as_u16(), &body))
    }

    async fn query_order(&self, req: &OrderQuery) -> Result<OrderAck> {
        let now_ms = chrono::Utc::now().timestamp_millis();
        // 1. Check whether the order is still open on the exchange (strict array presence check)
        let open_url = format!("{}/v1/orders/open?account={}", self.rest_url, self.account_address);
        let (open_ok, is_open) = match self.http.get(&open_url).send().await {
            Ok(resp) if resp.status().is_success() => match resp.json::<Value>().await {
                Ok(v) => match Self::parse_open_orders_contains(&v, &req.exchange_order_id) {
                    Some(found) => (true, found),
                    None => (false, false),
                },
                Err(_) => (false, false),
            },
            _ => (false, false),
        };

        // 2. Query `/v1/trade-history` (matching official risex/info_client.py:251) with strict array check
        let trades_url = format!(
            "{}/v1/trade-history?account={}&market_id={}&limit=50",
            self.rest_url, self.account_address, req.market_id
        );
        let (trades_ok, qty, notional, fee, parsed_fee_status) = match self.http.get(&trades_url).send().await {
            Ok(resp) if resp.status().is_success() => match resp.json::<Value>().await {
                Ok(val) => match Self::parse_trade_history_fills(&val, &req.exchange_order_id) {
                    Some((q, n, f_sum, fst)) => (true, q, n, f_sum, fst),
                    None => (false, 0.0, 0.0, 0.0, FeeStatus::Missing),
                },
                Err(_) => (false, 0.0, 0.0, 0.0, FeeStatus::Missing),
            },
            _ => (false, 0.0, 0.0, 0.0, FeeStatus::Missing),
        };

        let status = Self::resolve_order_query_status(open_ok, is_open, trades_ok, qty, req.expected_qty);
        let fee_status = if !trades_ok {
            FeeStatus::Missing
        } else {
            parsed_fee_status
        };
        Ok(OrderAck {
            client_order_id: req.client_order_id.clone(),
            exchange_order_id: req.exchange_order_id.clone(),
            venue: Venue::Risex,
            symbol: req.symbol.clone(),
            side: Side::Buy,
            status,
            filled_qty: qty,
            avg_fill_px: if qty > 0.0 { notional / qty } else { 0.0 },
            fee_usd: fee,
            fee_status,
            reason: if status == OrderStatus::Unknown {
                Some(format!("risex_query_incomplete(open_ok={open_ok},trades_ok={trades_ok})"))
            } else {
                None
            },
            ts_ms: now_ms,
        })
    }

    async fn query_account_snapshot(&self) -> Result<VenueSnapshot> {
        let mut snap = VenueSnapshot {
            venue: Some(Venue::Risex),
            ..Default::default()
        };
        let url = format!("{}/v1/positions?account={}", self.rest_url, self.account_address);
        let val: Value = self.http.get(&url).send().await?.json().await?;
        if let Some(arr) = val
            .pointer("/data/positions")
            .or_else(|| val.get("positions"))
            .and_then(|v| v.as_array())
        {
            for p in arr {
                if let (Some(sym), Some(sz_s)) = (
                    p.get("symbol").and_then(|v| v.as_str()),
                    p.get("size").and_then(|v| v.as_str()),
                ) {
                    if let Ok(sz) = sz_s.parse::<f64>() {
                        let side = p.get("side").and_then(|v| v.as_i64()).unwrap_or(0);
                        let signed = if side == 0 { sz } else { -sz };
                        if signed.abs() > 1e-12 {
                            *snap.positions.entry(normalize_symbol(sym)).or_insert(0.0) += signed;
                        }
                    }
                }
            }
        }
        let open_url = format!("{}/v1/orders/open?account={}", self.rest_url, self.account_address);
        let open_resp = self.http.get(&open_url).send().await?;
        if !open_resp.status().is_success() {
            return Err(anyhow!(
                "risex open orders snapshot HTTP {}",
                open_resp.status().as_u16()
            ));
        }
        let open_val: Value = open_resp.json().await?;
        if let Some(arr) = open_val
            .pointer("/data/orders")
            .or_else(|| open_val.get("orders"))
            .and_then(|v| v.as_array())
        {
            for o in arr {
                if let Some(oid) = o
                    .get("order_id")
                    .and_then(|v| v.as_str().map(str::to_string).or_else(|| v.as_i64().map(|n| n.to_string())))
                {
                    snap.open_order_ids.push(oid);
                }
            }
        }
        Ok(snap)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_risex_v3_wire_payload_matches_sdk_spec() {
        // P1-1: Verify exact wire fields: market_id (int), side (0/1), order_type (1),
        // price_ticks, size_steps, time_in_force (0 for ALO, 3 for IOC), post_only, reduce_only, permit (base64 sig)
        let pk = "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20";
        let ex = RisexExecutor::new(
            "https://api.rise.trade",
            pk,
            Some("0x1111111111111111111111111111111111111111"),
            Some("0x2222222222222222222222222222222222222222"),
            Some("0x3333333333333333333333333333333333333333"),
            4153,
        )
        .unwrap();

        let req_alo = OrderRequest {
            client_order_id: "arb5-sol-1".into(),
            venue: Venue::Risex,
            symbol: "SOL".into(),
            raw_symbol: "SOL-USD".into(),
            market_id: "3".into(),
            side: Side::Sell,
            order_type: OrderType::Alo,
            price: 185.25,
            qty: 10.5,
            reduce_only: true,
            tick_size: 0.01,
            step_size: 0.1,
        };
        let p1 = ex.build_place_order_payload(&req_alo, 7, 2, 1700000300, 999).unwrap();
        assert_eq!(p1["market_id"], 3);
        assert_eq!(p1["side"], 1);
        assert_eq!(p1["order_type"], 1);
        assert_eq!(p1["price_ticks"], 18525);
        assert_eq!(p1["size_steps"], 105);
        assert_eq!(p1["time_in_force"], 0);
        assert_eq!(p1["post_only"], true);
        assert_eq!(p1["reduce_only"], true);
        assert_eq!(p1["permit"]["nonce_anchor"], 7);
        assert_eq!(p1["permit"]["nonce_bitmap_index"], 2);
        let sig_b64 = p1["permit"]["signature"].as_str().unwrap();
        assert_eq!(B64.decode(sig_b64).unwrap().len(), 65);

        let mut req_ioc = req_alo;
        req_ioc.side = Side::Buy;
        req_ioc.order_type = OrderType::Ioc;
        req_ioc.reduce_only = false;
        let p2 = ex.build_place_order_payload(&req_ioc, 7, 3, 1700000300, 1000).unwrap();
        assert_eq!(p2["side"], 0);
        assert_eq!(p2["time_in_force"], 3);
        assert_eq!(p2["post_only"], false);
        assert_eq!(p2["reduce_only"], false);
    }
}
