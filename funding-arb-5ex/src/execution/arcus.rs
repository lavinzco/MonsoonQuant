use crate::execution::VenueExecutor;
use crate::types::{
    CancelAck, CancelRequest, FeeStatus, OrderAck, OrderQuery, OrderRequest, OrderStatus,
    OrderType, Side, Venue, VenueSnapshot,
};
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD as B64, Engine};
use ed25519_dalek::{Signer as DalekSigner, SigningKey};
use reqwest::Client;
use serde_json::{json, Value};

/// Live ARCUS Exchange executor implementing Ed25519 canonical sorted JSON signing
/// (Scheme 1 order/cancel payload signing + Scheme 2 REST auth headers).
pub struct ArcusExecutor {
    rest_url: String,
    api_key: String,
    account_id: String,
    signing_key: SigningKey,
    http: Client,
}

impl ArcusExecutor {
    pub fn new(
        rest_url: &str,
        api_key: &str,
        private_key_hex: &str,
        account_id: Option<&str>,
    ) -> Result<Self> {
        let hex_clean = private_key_hex.trim().trim_start_matches("0x");
        let bytes = hex::decode(hex_clean).context("decode ARCUS_PRIVATE_KEY_HEX")?;
        if bytes.len() < 32 {
            return Err(anyhow!("ARCUS_PRIVATE_KEY_HEX must be at least 32 bytes"));
        }
        let mut seed = [0u8; 32];
        seed.copy_from_slice(&bytes[..32]);
        let signing_key = SigningKey::from_bytes(&seed);
        let http = Client::builder()
            .timeout(std::time::Duration::from_secs(5))
            .build()?;
        Ok(Self {
            rest_url: rest_url.trim_end_matches('/').to_string(),
            api_key: api_key.trim().to_string(),
            account_id: account_id.unwrap_or("").trim().to_string(),
            signing_key,
            http,
        })
    }

    pub fn sign_place_order_payload(&self, req: &OrderRequest, nonce_ms: i64) -> (Value, String) {
        let price_e8 = (req.price * 1e8).round() as i64;
        let qty_e8 = (req.qty * 1e8).round() as i64;
        let side_str = match req.side {
            Side::Buy => "BUY",
            Side::Sell => "SELL",
        };
        let tif_str = match req.order_type {
            OrderType::Alo => "POST_ONLY",
            OrderType::Ioc => "IOC",
            OrderType::Gtc => "GTC",
        };
        let canonical = format!(
            r#"{{"accountId":"{}","clientOrderId":"{}","nonce":{},"price":{},"quantity":{},"reduceOnly":{},"side":"{}","symbol":"{}","timeInForce":"{}"}}"#,
            self.account_id,
            req.client_order_id,
            nonce_ms,
            price_e8,
            qty_e8,
            req.reduce_only,
            side_str,
            req.raw_symbol,
            tif_str
        );
        let sig = self.signing_key.sign(canonical.as_bytes());
        let sig_b64 = B64.encode(sig.to_bytes());
        let body = json!({
            "accountId": self.account_id,
            "clientOrderId": req.client_order_id,
            "nonce": nonce_ms,
            "price": price_e8,
            "quantity": qty_e8,
            "reduceOnly": req.reduce_only,
            "side": side_str,
            "symbol": req.raw_symbol,
            "timeInForce": tif_str,
            "signature": sig_b64,
        });
        (body, sig_b64)
    }

    fn sign_rest_header(&self, ts_ms: i64, method: &str, path: &str, body_str: &str) -> String {
        let msg = format!("{ts_ms}{method}{path}{body_str}");
        let sig = self.signing_key.sign(msg.as_bytes());
        B64.encode(sig.to_bytes())
    }

    /// Strictly parses ARCUS `DELETE /v1/orders/{id}` response:
    /// - Rejects HTTP 200 business errors (`error`, non-zero `code`, `success: false`).
    /// - Accepts ONLY an explicit terminal-status whitelist (`cancelled`/`canceled`/`expired` or
    ///   `filled` WITH positive finite `filledQuantity`); non-terminal statuses like `pending_cancel`
    ///   or `open` are NEVER confirmed even when `success: true` is present!
    pub fn parse_cancel_response(http_ok: bool, http_code: u16, body: &Value) -> CancelAck {
        let has_err = body.get("error").is_some_and(|v| !v.is_null())
            || body.get("success") == Some(&Value::Bool(false))
            || body
                .get("code")
                .and_then(|c| {
                    c.as_i64()
                        .map(|n| n != 0 && n != 200)
                        .or_else(|| c.as_str().map(|s| !s.is_empty() && s != "0" && s != "200"))
                })
                .unwrap_or(false);
        let status_s = body
            .get("status")
            .or_else(|| body.get("state"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        let cum_filled_qty = body
            .get("filledQuantity")
            .and_then(|v| v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
            .map(f64::abs);
        let explicit_terminal = match status_s.as_str() {
            "cancelled" | "canceled" | "expired" => Some(OrderStatus::Cancelled),
            "filled" => {
                if cum_filled_qty.is_some_and(|q| q > 0.0 && q.is_finite()) {
                    Some(OrderStatus::Filled)
                } else {
                    None
                }
            }
            "" => {
                if body.get("cancelled") == Some(&Value::Bool(true)) {
                    Some(OrderStatus::Cancelled)
                } else {
                    None
                }
            }
            // Any non-empty non-terminal status (`pending_cancel`, `open`, `partially_filled`, etc.)
            _ => None,
        };
        let ok = http_ok && !has_err && explicit_terminal.is_some();
        let (fee_val, fee_status) = FeeStatus::from_optional_fee(
            body.get("fee")
                .and_then(|v| v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse().ok()))),
        );
        CancelAck {
            confirmed_cancelled: ok,
            terminal_status: if ok { explicit_terminal } else { None },
            cum_filled_qty,
            avg_fill_px: body.get("avgPrice").and_then(|v| v.as_f64()),
            cum_fee_usd: (fee_status != FeeStatus::Missing).then_some(fee_val),
            fee_status,
            reason: if ok {
                None
            } else {
                Some(format!("arcus_cancel_http={} body={}", http_code, body))
            },
        }
    }
}

#[async_trait]
impl VenueExecutor for ArcusExecutor {
    fn venue(&self) -> Venue {
        Venue::Arcus
    }

    async fn place_order(&self, req: &OrderRequest) -> Result<OrderAck> {
        let now_ms = chrono::Utc::now().timestamp_millis();
        let (body, _) = self.sign_place_order_payload(req, now_ms);
        let body_str = serde_json::to_string(&body)?;
        let path = "/v1/orders";
        let hdr_sig = self.sign_rest_header(now_ms, "POST", path, &body_str);

        let url = format!("{}{}", self.rest_url, path);
        let resp = match self
            .http
            .post(&url)
            .header("X-API-KEY", &self.api_key)
            .header("X-TIMESTAMP", now_ms.to_string())
            .header("X-SIGNATURE", hdr_sig)
            .header("Content-Type", "application/json")
            .body(body_str)
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => {
                return Ok(OrderAck {
                    client_order_id: req.client_order_id.clone(),
                    exchange_order_id: String::new(),
                    venue: Venue::Arcus,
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
                venue: Venue::Arcus,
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
            .get("orderId")
            .or_else(|| val.get("id"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        if oid.is_empty() {
            return Ok(OrderAck {
                client_order_id: req.client_order_id.clone(),
                exchange_order_id: String::new(),
                venue: Venue::Arcus,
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

        let filled_qty = val
            .get("filledQuantity")
            .and_then(|v| v.as_f64())
            .unwrap_or(0.0);
        let avg_px = val
            .get("avgPrice")
            .and_then(|v| v.as_f64())
            .unwrap_or(req.price);
        let (fee_usd, fee_status) = FeeStatus::from_optional_fee(val.get("fee").and_then(|v| v.as_f64()));
        let status = if filled_qty >= req.qty * 0.999 {
            OrderStatus::Filled
        } else if filled_qty > 0.0 {
            OrderStatus::PartiallyFilled
        } else if req.order_type == OrderType::Ioc {
            OrderStatus::Cancelled
        } else {
            OrderStatus::Resting
        };

        Ok(OrderAck {
            client_order_id: req.client_order_id.clone(),
            exchange_order_id: oid,
            venue: Venue::Arcus,
            symbol: req.symbol.clone(),
            side: req.side,
            status,
            filled_qty,
            avg_fill_px: avg_px,
            fee_usd,
            fee_status,
            reason: None,
            ts_ms: now_ms,
        })
    }

    async fn cancel_order(&self, req: &CancelRequest) -> Result<CancelAck> {
        let now_ms = chrono::Utc::now().timestamp_millis();
        let path = format!("/v1/orders/{}?symbol={}", req.exchange_order_id, req.raw_symbol);
        let hdr_sig = self.sign_rest_header(now_ms, "DELETE", &path, "");
        let url = format!("{}{}", self.rest_url, path);
        let resp = self
            .http
            .delete(&url)
            .header("X-API-KEY", &self.api_key)
            .header("X-TIMESTAMP", now_ms.to_string())
            .header("X-SIGNATURE", hdr_sig)
            .send()
            .await?;
        let sc = resp.status();
        let body: Value = resp.json().await.unwrap_or(Value::Null);
        Ok(Self::parse_cancel_response(
            sc.is_success(),
            sc.as_u16(),
            &body,
        ))
    }

    async fn query_order(&self, req: &OrderQuery) -> Result<OrderAck> {
        let now_ms = chrono::Utc::now().timestamp_millis();
        let path = format!("/v1/orders/{}", req.exchange_order_id);
        let hdr_sig = self.sign_rest_header(now_ms, "GET", &path, "");
        let url = format!("{}{}", self.rest_url, path);
        let resp = self
            .http
            .get(&url)
            .header("X-API-KEY", &self.api_key)
            .header("X-TIMESTAMP", now_ms.to_string())
            .header("X-SIGNATURE", hdr_sig)
            .send()
            .await?;
        if !resp.status().is_success() {
            return Ok(OrderAck {
                client_order_id: req.client_order_id.clone(),
                exchange_order_id: req.exchange_order_id.clone(),
                venue: Venue::Arcus,
                symbol: req.symbol.clone(),
                side: Side::Buy,
                status: OrderStatus::Unknown,
                filled_qty: 0.0,
                avg_fill_px: 0.0,
                fee_usd: 0.0,
                fee_status: FeeStatus::Missing,
                reason: Some(format!("query_http_{}", resp.status().as_u16())),
                ts_ms: now_ms,
            });
        }
        let val: Value = resp.json().await.unwrap_or(Value::Null);
        let filled = val
            .get("filledQuantity")
            .and_then(|v| v.as_f64())
            .unwrap_or(0.0);
        let avg_px = val.get("avgPrice").and_then(|v| v.as_f64()).unwrap_or(0.0);
        let (fee, fee_status) = FeeStatus::from_optional_fee(val.get("fee").and_then(|v| v.as_f64()));
        let st = match val
            .get("status")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_ascii_uppercase()
            .as_str()
        {
            "FILLED" => OrderStatus::Filled,
            "CANCELLED" | "CANCELED" | "EXPIRED" => OrderStatus::Cancelled,
            "REJECTED" => OrderStatus::Rejected,
            "PARTIALLY_FILLED" => OrderStatus::PartiallyFilled,
            "OPEN" | "NEW" => OrderStatus::Resting,
            _ => OrderStatus::Unknown,
        };
        Ok(OrderAck {
            client_order_id: req.client_order_id.clone(),
            exchange_order_id: req.exchange_order_id.clone(),
            venue: Venue::Arcus,
            symbol: req.symbol.clone(),
            side: Side::Buy,
            status: st,
            filled_qty: filled,
            avg_fill_px: avg_px,
            fee_usd: fee,
            fee_status,
            reason: None,
            ts_ms: now_ms,
        })
    }

    async fn query_account_snapshot(&self) -> Result<VenueSnapshot> {
        Err(anyhow!(
            "ARCUS account snapshot not yet verified against live endpoint; refusing to return empty snapshot"
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_arcus_ed25519_deterministic_signature() {
        let key_hex = "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20";
        let ex = ArcusExecutor::new("https://api.arcus.xyz", "k", key_hex, Some("acc1")).unwrap();
        let req = OrderRequest {
            client_order_id: "cid1".into(),
            venue: Venue::Arcus,
            symbol: "NVDA".into(),
            raw_symbol: "NVDA-USD".into(),
            market_id: "NVDA-USD".into(),
            side: Side::Buy,
            order_type: OrderType::Alo,
            price: 138.5,
            qty: 10.0,
            reduce_only: false,
            tick_size: 0.01,
            step_size: 0.01,
        };
        let (body1, sig1) = ex.sign_place_order_payload(&req, 1700000000000);
        let (_body2, sig2) = ex.sign_place_order_payload(&req, 1700000000000);
        assert_eq!(sig1, sig2);
        assert_eq!(body1["price"], 13850000000i64);
        assert_eq!(body1["quantity"], 1000000000i64);
    }
}
