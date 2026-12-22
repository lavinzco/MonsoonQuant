use crate::execution::VenueExecutor;
use crate::types::{
    CancelAck, CancelRequest, OrderAck, OrderQuery, OrderRequest, OrderStatus, OrderType, Side,
    Venue, VenueSnapshot,
};
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use bulk_keychain::{
    Cancel, Hash, Keypair, Order, OrderItem, SignatureDomain, Signer, TimeInForce,
};
use reqwest::Client;
use serde_json::Value;
use std::sync::Mutex;

/// Live BULK Exchange executor using official `bulk-keychain` Ed25519 signing.
pub struct BulkExecutor {
    rest_url: String,
    signer: Mutex<Signer>,
    http: Client,
}

impl BulkExecutor {
    pub fn new(rest_url: &str, private_key_b58: &str) -> Result<Self> {
        let kp = Keypair::from_base58(private_key_b58.trim())
            .map_err(|e| anyhow!("invalid BULK_PRIVATE_KEY base58: {e:?}"))?;
        let domain = if rest_url.contains("testnet") {
            SignatureDomain::Testnet
        } else {
            SignatureDomain::Mainnet
        };
        let signer = Signer::new(kp, domain);
        let http = Client::builder()
            .timeout(std::time::Duration::from_secs(5))
            .build()?;
        Ok(Self {
            rest_url: rest_url.trim_end_matches('/').to_string(),
            signer: Mutex::new(signer),
            http,
        })
    }

    pub fn build_signed_order_payload(&self, req: &OrderRequest) -> Result<Value> {
        let tif = match req.order_type {
            OrderType::Alo => TimeInForce::Alo,
            OrderType::Ioc => TimeInForce::Ioc,
            OrderType::Gtc => TimeInForce::Gtc,
        };
        let mut order = Order::limit(
            &req.raw_symbol,
            req.side == Side::Buy,
            req.price,
            req.qty,
            tif,
        );
        if req.reduce_only {
            order = order.reduce_only();
        }
        let item: OrderItem = order.into();
        let mut signer = self
            .signer
            .lock()
            .map_err(|_| anyhow!("bulk signer lock poisoned"))?;
        let nonce = bulk_keychain::nonce::current_timestamp_nanos();
        let signed = signer
            .sign(item, Some(nonce))
            .map_err(|e| anyhow!("bulk sign order failed: {e:?}"))?;
        Ok(serde_json::to_value(signed)?)
    }
}

#[async_trait]
impl VenueExecutor for BulkExecutor {
    fn venue(&self) -> Venue {
        Venue::Bulk
    }

    async fn place_order(&self, req: &OrderRequest) -> Result<OrderAck> {
        let payload = self.build_signed_order_payload(req)?;
        let url = format!("{}/api/v1/order", self.rest_url);
        let now_ms = chrono::Utc::now().timestamp_millis();
        let resp = match self.http.post(&url).json(&payload).send().await {
            Ok(r) => r,
            Err(e) => {
                return Ok(OrderAck {
                    client_order_id: req.client_order_id.clone(),
                    exchange_order_id: String::new(),
                    venue: Venue::Bulk,
                    symbol: req.symbol.clone(),
                    side: req.side,
                    status: OrderStatus::Unknown,
                    filled_qty: 0.0,
                    avg_fill_px: 0.0,
                    fee_usd: 0.0,
                    reason: Some(format!("transport_error: {e}")),
                    ts_ms: now_ms,
                });
            }
        };
        let status_code = resp.status();
        let body: Value = resp.json().await.unwrap_or(Value::Null);

        if !status_code.is_success() {
            return Ok(OrderAck {
                client_order_id: req.client_order_id.clone(),
                exchange_order_id: String::new(),
                venue: Venue::Bulk,
                symbol: req.symbol.clone(),
                side: req.side,
                status: OrderStatus::Rejected,
                filled_qty: 0.0,
                avg_fill_px: 0.0,
                fee_usd: 0.0,
                reason: Some(format!("http {}: {}", status_code.as_u16(), body)),
                ts_ms: now_ms,
            });
        }

        let oid = body
            .get("orderId")
            .or_else(|| body.get("oid"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        if oid.is_empty() {
            return Ok(OrderAck {
                client_order_id: req.client_order_id.clone(),
                exchange_order_id: String::new(),
                venue: Venue::Bulk,
                symbol: req.symbol.clone(),
                side: req.side,
                status: OrderStatus::Unknown,
                filled_qty: 0.0,
                avg_fill_px: 0.0,
                fee_usd: 0.0,
                reason: Some(format!("missing_oid: {body}")),
                ts_ms: now_ms,
            });
        }

        let filled_qty = body
            .get("filledSize")
            .and_then(|v| v.as_f64())
            .unwrap_or(0.0);
        let avg_px = body
            .get("avgPrice")
            .and_then(|v| v.as_f64())
            .unwrap_or(req.price);
        let fee_usd = body.get("fee").and_then(|v| v.as_f64()).unwrap_or(0.0).abs();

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
            venue: Venue::Bulk,
            symbol: req.symbol.clone(),
            side: req.side,
            status,
            filled_qty,
            avg_fill_px: avg_px,
            fee_usd,
            reason: None,
            ts_ms: now_ms,
        })
    }

    async fn cancel_order(&self, req: &CancelRequest) -> Result<CancelAck> {
        let oid_hash = Hash::from_base58(&req.exchange_order_id)
            .map_err(|e| anyhow!("invalid bulk order hash {}: {e:?}", req.exchange_order_id))?;
        let item: OrderItem = Cancel::new(&req.raw_symbol, oid_hash).into();
        let payload = {
            let mut signer = self
                .signer
                .lock()
                .map_err(|_| anyhow!("bulk signer lock poisoned"))?;
            let nonce = bulk_keychain::nonce::current_timestamp_nanos();
            let signed = signer
                .sign(item, Some(nonce))
                .map_err(|e| anyhow!("bulk sign cancel failed: {e:?}"))?;
            serde_json::to_value(signed)?
        };
        let url = format!("{}/api/v1/order", self.rest_url);
        let resp = self
            .http
            .post(&url)
            .json(&payload)
            .send()
            .await
            .context("POST bulk cancel")?;
        let sc = resp.status();
        let body: Value = resp.json().await.unwrap_or(Value::Null);
        let err_field = body.get("error").and_then(|v| v.as_str());
        let ok = sc.is_success() && err_field.is_none();
        Ok(CancelAck {
            confirmed_cancelled: ok,
            terminal_status: if ok {
                Some(OrderStatus::Cancelled)
            } else {
                None
            },
            cum_filled_qty: body.get("filledSize").and_then(|v| v.as_f64()),
            avg_fill_px: body.get("avgPrice").and_then(|v| v.as_f64()),
            cum_fee_usd: body.get("fee").and_then(|v| v.as_f64()).map(f64::abs),
            reason: if ok {
                None
            } else {
                Some(format!("bulk_cancel_failed http={} body={}", sc.as_u16(), body))
            },
        })
    }

    async fn query_order(&self, req: &OrderQuery) -> Result<OrderAck> {
        let now_ms = chrono::Utc::now().timestamp_millis();
        Ok(OrderAck {
            client_order_id: req.client_order_id.clone(),
            exchange_order_id: req.exchange_order_id.clone(),
            venue: Venue::Bulk,
            symbol: req.symbol.clone(),
            side: Side::Buy,
            status: OrderStatus::Unknown,
            filled_qty: 0.0,
            avg_fill_px: 0.0,
            fee_usd: 0.0,
            reason: Some("bulk_order_query_pending_ws".into()),
            ts_ms: now_ms,
        })
    }

    async fn query_account_snapshot(&self) -> Result<VenueSnapshot> {
        Err(anyhow!(
            "BULK account snapshot not yet verified against live endpoint; refusing to return empty snapshot"
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_bulk_keychain_order_signing() {
        let kp = Keypair::generate();
        let b58 = kp.to_base58();
        let ex = BulkExecutor::new("https://mainnet-api1.bulk.trade", &b58).unwrap();
        let req = OrderRequest {
            client_order_id: "c1".into(),
            venue: Venue::Bulk,
            symbol: "BTC".into(),
            raw_symbol: "BTC-USD".into(),
            market_id: "BTC-USD".into(),
            side: Side::Sell,
            order_type: OrderType::Alo,
            price: 95000.0,
            qty: 0.01,
            reduce_only: false,
            tick_size: 0.1,
            step_size: 0.001,
        };
        let val = ex.build_signed_order_payload(&req).unwrap();
        assert!(val.is_object());
    }
}
