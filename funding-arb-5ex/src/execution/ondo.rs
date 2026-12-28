use crate::execution::{normalize_symbol, VenueExecutor};
use crate::types::{
    CancelAck, CancelRequest, FeeStatus, OrderAck, OrderQuery, OrderRequest, OrderStatus,
    OrderType, Side, Venue, VenueSnapshot,
};
use anyhow::{anyhow, ensure, Context, Result};
use async_trait::async_trait;
use reqwest::Client;
use serde_json::{json, Value};
use tracing::warn;

/// Live Ondo Perps (`https://api.ondoperps.xyz`) executor using HMAC-SHA256 API Key signing:
/// - `ONDO-KEY-ID`: API key ID (`ondoKeyId_...`)
/// - `ONDO-TIMESTAMP`: Unix epoch milliseconds
/// - `ONDO-SIGN`: lowercase hex HMAC-SHA256(`api_secret`, `timestamp + UPPER_METHOD + pathWithQuery + body`)
pub struct OndoExecutor {
    rest_url: String,
    api_key_id: String,
    api_secret: String,
    http: Client,
}

impl OndoExecutor {
    pub fn new(rest_url: &str, api_key_id: &str, api_secret: &str) -> Result<Self> {
        let key_id = api_key_id.trim();
        let secret = api_secret.trim();
        ensure!(!key_id.is_empty(), "ONDO_API_KEY_ID must not be empty");
        ensure!(!secret.is_empty(), "ONDO_API_SECRET must not be empty");
        let http = Client::builder()
            .timeout(std::time::Duration::from_secs(5))
            .build()?;
        Ok(Self {
            rest_url: rest_url.trim_end_matches('/').to_string(),
            api_key_id: key_id.to_string(),
            api_secret: secret.to_string(),
            http,
        })
    }

    /// Computes Ondo Perps `ONDO-SIGN` hex HMAC-SHA256 over `timestamp + UPPER_METHOD + pathWithQuery + body`.
    pub fn sign_request(&self, timestamp_ms: i64, method: &str, path_with_query: &str, body: &str) -> String {
        let preimage = format!(
            "{}{}{}{}",
            timestamp_ms,
            method.to_ascii_uppercase(),
            path_with_query,
            body
        );
        hex::encode(hmac_sha256(self.api_secret.as_bytes(), preimage.as_bytes()))
    }

    async fn signed_request(
        &self,
        method: reqwest::Method,
        path_with_query: &str,
        body_json: Option<&Value>,
    ) -> Result<(reqwest::StatusCode, Value)> {
        let ts_ms = chrono::Utc::now().timestamp_millis();
        let body_str = match body_json {
            Some(v) => serde_json::to_string(v)?,
            None => String::new(),
        };
        let sig = self.sign_request(ts_ms, method.as_str(), path_with_query, &body_str);
        let url = format!("{}{}", self.rest_url, path_with_query);
        let mut builder = self
            .http
            .request(method, &url)
            .header("ONDO-KEY-ID", &self.api_key_id)
            .header("ONDO-TIMESTAMP", ts_ms.to_string())
            .header("ONDO-SIGN", sig)
            .header("User-Agent", "fhft-arb5-engine/1.0");
        if body_json.is_some() {
            builder = builder
                .header("Content-Type", "application/json")
                .body(body_str);
        }
        let resp = builder.send().await.with_context(|| format!("Ondo request {path_with_query}"))?;
        let sc = resp.status();
        let val: Value = resp.json().await.unwrap_or(Value::Null);
        Ok((sc, val))
    }

    /// Parses Ondo Perps `GET /v1/perps/positions` + `GET /v1/perps/orders?status=open` into `VenueSnapshot`.
    pub fn parse_account_snapshot(positions_raw: &Value, open_orders_raw: &Value) -> Result<VenueSnapshot> {
        let pos_arr = extract_result_array(positions_raw).ok_or_else(|| {
            anyhow!("malformed Ondo positions snapshot (missing result array): {positions_raw}")
        })?;
        let oo_arr = extract_result_array(open_orders_raw).ok_or_else(|| {
            anyhow!("malformed Ondo open orders snapshot (missing result array): {open_orders_raw}")
        })?;

        let mut snap = VenueSnapshot {
            venue: Some(Venue::Ondo),
            ..Default::default()
        };
        for p in pos_arr {
            let Some(market) = p
                .get("market")
                .or_else(|| p.get("symbol"))
                .and_then(Value::as_str)
            else {
                continue;
            };
            let raw_sz = ondo_val_f64(
                p.get("size")
                    .or_else(|| p.get("baseSize"))
                    .or_else(|| p.get("quantity")),
            )
            .unwrap_or(0.0);
            if raw_sz.abs() <= 1e-12 {
                continue;
            }
            let signed_sz = match p
                .get("side")
                .and_then(Value::as_str)
                .map(|s| s.to_ascii_lowercase())
                .as_deref()
            {
                Some("short" | "sell") => -raw_sz.abs(),
                Some("long" | "buy") => raw_sz.abs(),
                _ => raw_sz,
            };
            *snap.positions.entry(normalize_symbol(market)).or_insert(0.0) += signed_sz;
        }
        for o in oo_arr {
            if let Some(oid) = o
                .get("orderID")
                .or_else(|| o.get("orderId"))
                .or_else(|| o.get("id"))
                .and_then(|v| v.as_str().map(str::to_string).or_else(|| v.as_u64().map(|n| n.to_string())))
                .filter(|s| !s.is_empty())
            {
                snap.open_order_ids.push(oid);
            }
        }
        Ok(snap)
    }

    /// Strictly parses Ondo Perps `DELETE /v1/perps/orders/{id}` response:
    /// - Rejects HTTP 200 business errors (`error`, non-zero `code`, `success: false`).
    /// - Accepts ONLY an explicit terminal-status whitelist (`cancelled`/`canceled`/`expired` or
    ///   `filled`/`fully_filled` WITH positive finite `filledSize`); non-terminal statuses like
    ///   `pending_cancel` or `open` are NEVER confirmed even when `success: true` is present!
    pub fn parse_cancel_response(http_ok: bool, http_code: u16, body: &Value) -> CancelAck {
        let inner = body.get("result").unwrap_or(body);
        let has_err = body.get("error").is_some_and(|v| !v.is_null())
            || inner.get("error").is_some_and(|v| !v.is_null())
            || body.get("success") == Some(&Value::Bool(false))
            || body
                .get("code")
                .and_then(|c| {
                    c.as_i64()
                        .map(|n| n != 0 && n != 200)
                        .or_else(|| c.as_str().map(|s| !s.is_empty() && s != "0" && s != "200"))
                })
                .unwrap_or(false);
        let status_s = inner
            .get("status")
            .or_else(|| inner.get("state"))
            .or_else(|| body.get("status"))
            .or_else(|| body.get("state"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        let cum_filled_qty =
            ondo_val_f64(inner.get("filledSize").or_else(|| inner.get("filledBaseSize")))
                .map(f64::abs);
        let explicit_terminal = match status_s.as_str() {
            "cancelled" | "canceled" | "expired" => Some(OrderStatus::Cancelled),
            "filled" | "fully_filled" => {
                if cum_filled_qty.is_some_and(|q| q > 0.0 && q.is_finite()) {
                    Some(OrderStatus::Filled)
                } else {
                    None
                }
            }
            "" => {
                if body.get("cancelled") == Some(&Value::Bool(true))
                    || inner.get("cancelled") == Some(&Value::Bool(true))
                {
                    Some(OrderStatus::Cancelled)
                } else {
                    None
                }
            }
            // Any non-empty non-terminal status (e.g. `pending_cancel`, `open`, `partially_filled`, `rejected`)
            _ => None,
        };
        let ok = http_ok && !has_err && explicit_terminal.is_some();
        let (fee_val, fee_status) = FeeStatus::from_optional_fee(
            ondo_val_f64(inner.get("fee").or_else(|| inner.get("totalFee"))),
        );
        CancelAck {
            confirmed_cancelled: ok,
            terminal_status: if ok { explicit_terminal } else { None },
            cum_filled_qty,
            avg_fill_px: ondo_val_f64(inner.get("avgFillPrice").or_else(|| inner.get("avgPrice"))),
            cum_fee_usd: (fee_status != FeeStatus::Missing).then_some(fee_val),
            fee_status,
            reason: if ok {
                None
            } else {
                Some(format!("ondo_cancel_http={} body={}", http_code, body))
            },
        }
    }

    /// Parses an Ondo Perps order JSON object into `OrderAck`.
    pub fn parse_order_object(
        client_order_id: &str,
        fallback_oid: &str,
        symbol: &str,
        fallback_side: Side,
        expected_qty: f64,
        obj: &Value,
        now_ms: i64,
    ) -> OrderAck {
        let inner = obj.get("result").unwrap_or(obj);
        let oid = inner
            .get("orderID")
            .or_else(|| inner.get("orderId"))
            .or_else(|| inner.get("id"))
            .and_then(|v| v.as_str().map(str::to_string).or_else(|| v.as_u64().map(|n| n.to_string())))
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| fallback_oid.to_string());
        let side = match inner
            .get("side")
            .and_then(Value::as_str)
            .map(|s| s.to_ascii_lowercase())
            .as_deref()
        {
            Some("sell" | "short") => Side::Sell,
            Some("buy" | "long") => Side::Buy,
            _ => fallback_side,
        };
        let filled_qty = ondo_val_f64(
            inner
                .get("filledSize")
                .or_else(|| inner.get("filledBaseSize"))
                .or_else(|| inner.get("filledQuantity")),
        )
        .map(f64::abs)
        .unwrap_or(0.0);
        let avg_fill_px = ondo_val_f64(
            inner
                .get("avgFillPrice")
                .or_else(|| inner.get("averagePrice"))
                .or_else(|| inner.get("avgPrice"))
                .or_else(|| inner.get("price")),
        )
        .unwrap_or(0.0);
        let (fee_usd, fee_status) = FeeStatus::from_optional_fee(
            ondo_val_f64(inner.get("fee").or_else(|| inner.get("totalFee"))),
        );
        let status_raw = inner
            .get("status")
            .or_else(|| inner.get("state"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_ascii_lowercase();
        let is_full = expected_qty > 0.0 && filled_qty >= expected_qty - 1e-9;
        let status = match status_raw.as_str() {
            "filled" | "fully_filled" => OrderStatus::Filled,
            s if s.contains("cancel") || s.contains("expired") => OrderStatus::Cancelled,
            s if s.contains("reject") || s.contains("fail") => OrderStatus::Rejected,
            "partially_filled" | "partial" => {
                if is_full {
                    OrderStatus::Filled
                } else {
                    OrderStatus::PartiallyFilled
                }
            }
            "open" | "new" | "active" | "resting" | "pending" => {
                if is_full {
                    OrderStatus::Filled
                } else if filled_qty > 1e-12 {
                    OrderStatus::PartiallyFilled
                } else {
                    OrderStatus::Resting
                }
            }
            _ => {
                if is_full {
                    OrderStatus::Filled
                } else if !oid.is_empty() && filled_qty > 1e-12 {
                    OrderStatus::PartiallyFilled
                } else {
                    OrderStatus::Unknown
                }
            }
        };
        let reason = if matches!(status, OrderStatus::Rejected | OrderStatus::Unknown) {
            inner
                .get("error")
                .or_else(|| inner.get("reason"))
                .or_else(|| obj.get("error"))
                .and_then(Value::as_str)
                .map(str::to_string)
                .or_else(|| (!status_raw.is_empty()).then_some(status_raw))
        } else {
            None
        };
        OrderAck {
            client_order_id: client_order_id.to_string(),
            exchange_order_id: oid,
            venue: Venue::Ondo,
            symbol: symbol.to_string(),
            side,
            status,
            filled_qty,
            avg_fill_px,
            fee_usd,
            fee_status,
            reason,
            ts_ms: now_ms,
        }
    }
}

#[async_trait]
impl VenueExecutor for OndoExecutor {
    fn venue(&self) -> Venue {
        Venue::Ondo
    }

    async fn place_order(&self, req: &OrderRequest) -> Result<OrderAck> {
        let now_ms = chrono::Utc::now().timestamp_millis();
        let (tif, post_only) = match req.order_type {
            OrderType::Alo => ("GTC", true),
            OrderType::Ioc => ("IOC", false),
            OrderType::Gtc => ("GTC", false),
        };
        let body = json!({
            "market": req.raw_symbol,
            "side": match req.side { Side::Buy => "buy", Side::Sell => "sell" },
            "type": "limit",
            "price": fmt_ondo_dec(req.price),
            "size": fmt_ondo_dec(req.qty),
            "timeInForce": tif,
            "postOnly": post_only,
            "reduceOnly": req.reduce_only,
            "clientOrderId": req.client_order_id,
        });
        let (sc, val) = match self
            .signed_request(reqwest::Method::POST, "/v1/perps/orders", Some(&body))
            .await
        {
            Ok(res) => res,
            Err(e) => {
                return Ok(OrderAck {
                    client_order_id: req.client_order_id.clone(),
                    exchange_order_id: String::new(),
                    venue: Venue::Ondo,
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
        let ok = sc.is_success() && val.get("success").and_then(Value::as_bool).unwrap_or(true);
        if !ok {
            let reason = format!("http {}: {}", sc.as_u16(), val);
            warn!(venue = "ondo", symbol = %req.symbol, %reason, "Ondo order rejected");
            return Ok(OrderAck {
                client_order_id: req.client_order_id.clone(),
                exchange_order_id: String::new(),
                venue: Venue::Ondo,
                symbol: req.symbol.clone(),
                side: req.side,
                status: OrderStatus::Rejected,
                filled_qty: 0.0,
                avg_fill_px: 0.0,
                fee_usd: 0.0,
                fee_status: FeeStatus::ConfirmedZero,
                reason: Some(reason),
                ts_ms: now_ms,
            });
        }
        Ok(Self::parse_order_object(
            &req.client_order_id,
            "",
            &req.symbol,
            req.side,
            req.qty,
            &val,
            now_ms,
        ))
    }

    async fn cancel_order(&self, req: &CancelRequest) -> Result<CancelAck> {
        let path = format!("/v1/perps/orders/{}", req.exchange_order_id);
        let (sc, val) = self
            .signed_request(reqwest::Method::DELETE, &path, None)
            .await?;
        Ok(Self::parse_cancel_response(
            sc.is_success(),
            sc.as_u16(),
            &val,
        ))
    }

    async fn query_order(&self, req: &OrderQuery) -> Result<OrderAck> {
        let now_ms = chrono::Utc::now().timestamp_millis();
        if !req.exchange_order_id.is_empty() {
            let path = format!("/v1/perps/orders/{}", req.exchange_order_id);
            if let Ok((sc, val)) = self.signed_request(reqwest::Method::GET, &path, None).await {
                if sc.is_success() && val.get("success").and_then(Value::as_bool).unwrap_or(true) {
                    return Ok(Self::parse_order_object(
                        &req.client_order_id,
                        &req.exchange_order_id,
                        &req.symbol,
                        Side::Buy,
                        req.expected_qty,
                        &val,
                        now_ms,
                    ));
                }
            }
        }
        // Fallback: search recent orders for this market by clientOrderId or orderID
        let list_path = format!("/v1/perps/orders?market={}&limit=50", req.raw_symbol);
        if let Ok((sc, val)) = self.signed_request(reqwest::Method::GET, &list_path, None).await {
            if sc.is_success() {
                if let Some(arr) = extract_result_array(&val) {
                    for o in arr {
                        let oid = o
                            .get("orderID")
                            .or_else(|| o.get("orderId"))
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        let cid = o
                            .get("clientOrderId")
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        if (!req.exchange_order_id.is_empty() && oid == req.exchange_order_id)
                            || (!req.client_order_id.is_empty() && cid == req.client_order_id)
                        {
                            return Ok(Self::parse_order_object(
                                &req.client_order_id,
                                &req.exchange_order_id,
                                &req.symbol,
                                Side::Buy,
                                req.expected_qty,
                                o,
                                now_ms,
                            ));
                        }
                    }
                }
            }
        }
        Ok(OrderAck {
            client_order_id: req.client_order_id.clone(),
            exchange_order_id: req.exchange_order_id.clone(),
            venue: Venue::Ondo,
            symbol: req.symbol.clone(),
            side: Side::Buy,
            status: OrderStatus::Unknown,
            filled_qty: 0.0,
            avg_fill_px: 0.0,
            fee_usd: 0.0,
            fee_status: FeeStatus::Missing,
            reason: Some("ondo_order_not_found".into()),
            ts_ms: now_ms,
        })
    }

    async fn query_account_snapshot(&self) -> Result<VenueSnapshot> {
        let (sc_p, pos_val) = self
            .signed_request(reqwest::Method::GET, "/v1/perps/positions", None)
            .await?;
        ensure!(
            sc_p.is_success(),
            "Ondo /v1/perps/positions HTTP {}: refusing to treat error as empty account",
            sc_p.as_u16()
        );
        let (sc_o, oo_val) = self
            .signed_request(reqwest::Method::GET, "/v1/perps/orders?status=open", None)
            .await?;
        ensure!(
            sc_o.is_success(),
            "Ondo /v1/perps/orders?status=open HTTP {}: refusing to treat error as empty account",
            sc_o.as_u16()
        );
        Self::parse_account_snapshot(&pos_val, &oo_val)
    }
}

fn extract_result_array(v: &Value) -> Option<&Vec<Value>> {
    if let Some(arr) = v.get("result").and_then(Value::as_array) {
        return Some(arr);
    }
    if let Some(arr) = v.pointer("/result/orders").and_then(Value::as_array) {
        return Some(arr);
    }
    if let Some(arr) = v.pointer("/result/positions").and_then(Value::as_array) {
        return Some(arr);
    }
    v.as_array()
}

fn ondo_val_f64(v: Option<&Value>) -> Option<f64> {
    let v = v?;
    v.as_f64()
        .or_else(|| v.as_i64().map(|n| n as f64))
        .or_else(|| v.as_str().and_then(|s| s.trim().parse::<f64>().ok()))
}

fn fmt_ondo_dec(v: f64) -> String {
    let s = format!("{v:.8}");
    let trimmed = s.trim_end_matches('0').trim_end_matches('.');
    if trimmed.is_empty() || trimmed == "-0" {
        "0".to_string()
    } else {
        trimmed.to_string()
    }
}

// --- Pure-Rust FIPS 180-4 SHA-256 & RFC 2104 HMAC-SHA256 (zero external crate churn) ---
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

fn sha256(data: &[u8]) -> [u8; 32] {
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
        0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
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
            w[i] = w[i - 16].wrapping_add(s0).wrapping_add(w[i - 7]).wrapping_add(s1);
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

fn hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
    let mut k_block = [0u8; 64];
    if key.len() > 64 {
        let hashed = sha256(key);
        k_block[..32].copy_from_slice(&hashed);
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ondo_hmac_sha256_rfc4231_and_parsers() {
        // RFC 4231 Test Case 2: key = "Jefe", data = "what do ya want for nothing?"
        let mac = hex::encode(hmac_sha256(b"Jefe", b"what do ya want for nothing?"));
        assert_eq!(
            mac,
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );

        let ex = OndoExecutor::new("https://api.ondoperps.xyz", "ondoKeyId_test", "ondoApiSecret_test").unwrap();
        let s1 = ex.sign_request(1700000000000, "GET", "/v1/perps/positions", "");
        let s2 = ex.sign_request(1700000000000, "get", "/v1/perps/positions", "");
        assert_eq!(s1, s2);
        assert_eq!(s1.len(), 64);

        let pos_raw = json!({
            "success": true,
            "result": [
                { "market": "NVDA-USD.P", "side": "short", "size": "2.5" },
                { "market": "BTC-USD.P", "side": "long", "size": "0.02" }
            ]
        });
        let oo_raw = json!({
            "success": true,
            "result": [
                { "orderID": "ondo_ord_1", "market": "NVDA-USD.P", "status": "open" }
            ]
        });
        let snap = OndoExecutor::parse_account_snapshot(&pos_raw, &oo_raw).unwrap();
        assert_eq!(snap.venue, Some(Venue::Ondo));
        assert!((snap.positions["NVDA"] - (-2.5)).abs() < 1e-12);
        assert!((snap.positions["BTC"] - 0.02).abs() < 1e-12);
        assert_eq!(snap.open_order_ids, vec!["ondo_ord_1"]);

        let ord_raw = json!({
            "success": true,
            "result": {
                "orderID": "ondo_ord_2",
                "side": "sell",
                "status": "filled",
                "filledSize": "2.5",
                "avgFillPrice": "135.95",
                "fee": "0.17"
            }
        });
        let ack = OndoExecutor::parse_order_object("c1", "", "NVDA", Side::Sell, 2.5, &ord_raw, 1000);
        assert_eq!(ack.status, OrderStatus::Filled);
        assert_eq!(ack.exchange_order_id, "ondo_ord_2");
        assert!((ack.filled_qty - 2.5).abs() < 1e-12);
        assert!((ack.avg_fill_px - 135.95).abs() < 1e-9);
    }
}
