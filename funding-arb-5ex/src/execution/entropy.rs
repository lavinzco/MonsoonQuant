use crate::execution::VenueExecutor;
use crate::types::{
    CancelAck, CancelRequest, OrderAck, OrderQuery, OrderRequest, OrderStatus, OrderType, Side,
    Venue, VenueSnapshot,
};
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use k256::ecdsa::SigningKey;
use reqwest::Client;
use serde::Serialize;
use serde_json::{json, Value};
use tiny_keccak::{Hasher, Keccak};

/// Live ENTROPY (Hyperliquid HIP-3 `io:` DEX) executor using Pure Rust
/// Hyperliquid L1 Phantom Agent EIP-712 signing (`rmp-serde` + Keccak-256 + `k256`).
pub struct EntropyExecutor {
    rest_url: String,
    signing_key: SigningKey,
    vault_address: Option<String>,
    http: Client,
}

#[derive(Serialize)]
struct HlLimitTif {
    tif: String,
}

#[derive(Serialize)]
struct HlOrderType {
    limit: HlLimitTif,
}

#[derive(Serialize)]
struct HlOrderWire {
    a: u32,
    b: bool,
    p: String,
    s: String,
    r: bool,
    t: HlOrderType,
}

#[derive(Serialize)]
struct HlOrderAction {
    #[serde(rename = "type")]
    action_type: String,
    orders: Vec<HlOrderWire>,
    grouping: String,
}

impl EntropyExecutor {
    pub fn new(
        rest_url: &str,
        eth_private_key_hex: &str,
        vault_address: Option<&str>,
    ) -> Result<Self> {
        let clean = eth_private_key_hex.trim().trim_start_matches("0x");
        let bytes = hex::decode(clean).context("decode ENTROPY_ETH_PRIVATE_KEY_HEX")?;
        if bytes.len() != 32 {
            return Err(anyhow!("ENTROPY_ETH_PRIVATE_KEY_HEX must be 32 bytes"));
        }
        let signing_key =
            SigningKey::from_slice(&bytes).context("invalid secp256k1 private key")?;
        let http = Client::builder()
            .timeout(std::time::Duration::from_secs(5))
            .build()?;
        Ok(Self {
            rest_url: rest_url.trim_end_matches('/').to_string(),
            signing_key,
            vault_address: vault_address
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty()),
            http,
        })
    }

    pub fn compute_connection_id<T: Serialize>(
        action: &T,
        nonce_ms: u64,
        vault_address: Option<&str>,
    ) -> Result<[u8; 32]> {
        let mut data = rmp_serde::to_vec_named(action).context("msgpack encode HL action")?;
        data.extend_from_slice(&nonce_ms.to_be_bytes());
        if let Some(vault) = vault_address {
            let vbytes = hex::decode(vault.trim_start_matches("0x"))
                .context("decode vault address hex")?;
            if vbytes.len() != 20 {
                return Err(anyhow!("vault address must be 20 bytes"));
            }
            data.push(1u8);
            data.extend_from_slice(&vbytes);
        } else {
            data.push(0u8);
        }
        Ok(keccak256(&data))
    }

    pub fn sign_l1_action<T: Serialize>(
        &self,
        action: &T,
        nonce_ms: u64,
        is_mainnet: bool,
    ) -> Result<(String, String, u8)> {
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
            .map_err(|e| anyhow!("secp256k1 sign failed: {e}"))?;
        let sig_bytes = sig.to_bytes();
        let r = format!("0x{}", hex::encode(&sig_bytes[..32]));
        let s = format!("0x{}", hex::encode(&sig_bytes[32..]));
        let v = recid.to_byte() + 27;
        Ok((r, s, v))
    }
}

pub fn keccak256(data: &[u8]) -> [u8; 32] {
    let mut k = Keccak::v256();
    let mut out = [0u8; 32];
    k.update(data);
    k.finalize(&mut out);
    out
}

fn fmt_hl_float(v: f64) -> String {
    let s = format!("{v:.8}");
    let trimmed = s.trim_end_matches('0').trim_end_matches('.');
    if trimmed.is_empty() || trimmed == "-0" {
        "0".to_string()
    } else {
        trimmed.to_string()
    }
}

#[async_trait]
impl VenueExecutor for EntropyExecutor {
    fn venue(&self) -> Venue {
        Venue::EntropyHl
    }

    async fn place_order(&self, req: &OrderRequest) -> Result<OrderAck> {
        let now_ms = chrono::Utc::now().timestamp_millis();
        let asset_id: u32 = req
            .market_id
            .parse()
            .with_context(|| format!("invalid HL HIP-3 asset_id: {}", req.market_id))?;
        let tif = match req.order_type {
            OrderType::Alo => "Alo",
            OrderType::Ioc => "Ioc",
            OrderType::Gtc => "Gtc",
        };
        let action = HlOrderAction {
            action_type: "order".into(),
            orders: vec![HlOrderWire {
                a: asset_id,
                b: req.side == Side::Buy,
                p: fmt_hl_float(req.price),
                s: fmt_hl_float(req.qty),
                r: req.reduce_only,
                t: HlOrderType {
                    limit: HlLimitTif { tif: tif.into() },
                },
            }],
            grouping: "na".into(),
        };

        let is_mainnet = !self.rest_url.contains("testnet");
        let (r, s, v) = self.sign_l1_action(&action, now_ms as u64, is_mainnet)?;
        let payload = json!({
            "action": action,
            "nonce": now_ms,
            "signature": { "r": r, "s": s, "v": v },
            "vaultAddress": self.vault_address,
        });

        let url = format!("{}/exchange", self.rest_url);
        let resp = match self.http.post(&url).json(&payload).send().await {
            Ok(r) => r,
            Err(e) => {
                return Ok(OrderAck {
                    client_order_id: req.client_order_id.clone(),
                    exchange_order_id: String::new(),
                    venue: Venue::EntropyHl,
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
        let sc = resp.status();
        let val: Value = resp.json().await.unwrap_or(Value::Null);

        let ok = sc.is_success()
            && val
                .get("status")
                .and_then(|s| s.as_str())
                .map(|s| s == "ok")
                .unwrap_or(false);

        let first_status = val
            .pointer("/response/data/statuses/0")
            .cloned()
            .unwrap_or(Value::Null);
        let (status, oid, filled_qty, avg_px, reason) = if !ok {
            (OrderStatus::Rejected, String::new(), 0.0, 0.0, Some(val.to_string()))
        } else if let Some(filled) = first_status.get("filled") {
            let sz = filled
                .get("totalSz")
                .and_then(|v| v.as_str())
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0);
            let px = filled
                .get("avgPx")
                .and_then(|v| v.as_str())
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0);
            let oid = filled
                .get("oid")
                .map(|v| v.to_string())
                .unwrap_or_default();
            (OrderStatus::Filled, oid, sz, px, None)
        } else if let Some(resting) = first_status.get("resting") {
            let oid = resting
                .get("oid")
                .map(|v| v.to_string())
                .unwrap_or_default();
            (OrderStatus::Resting, oid, 0.0, req.price, None)
        } else if first_status.get("error").is_some() {
            (
                OrderStatus::Rejected,
                String::new(),
                0.0,
                0.0,
                Some(first_status.to_string()),
            )
        } else {
            (
                OrderStatus::Unknown,
                String::new(),
                0.0,
                0.0,
                Some(first_status.to_string()),
            )
        };

        Ok(OrderAck {
            client_order_id: req.client_order_id.clone(),
            exchange_order_id: oid,
            venue: Venue::EntropyHl,
            symbol: req.symbol.clone(),
            side: req.side,
            status,
            filled_qty,
            avg_fill_px: avg_px,
            fee_usd: 0.0,
            reason,
            ts_ms: now_ms,
        })
    }

    async fn cancel_order(&self, req: &CancelRequest) -> Result<CancelAck> {
        // P1-3: NEVER fall back to 110000 or 0! Fail explicitly on non-numeric market_id / order_id.
        let asset_id: u32 = req
            .market_id
            .parse()
            .with_context(|| format!("invalid HL HIP-3 asset_id for cancel: {}", req.market_id))?;
        let oid: u64 = req
            .exchange_order_id
            .parse()
            .with_context(|| format!("invalid HL numeric oid for cancel: {}", req.exchange_order_id))?;

        let now_ms = chrono::Utc::now().timestamp_millis() as u64;
        let action = json!({
            "type": "cancel",
            "cancels": [{ "a": asset_id, "o": oid }]
        });
        let is_mainnet = !self.rest_url.contains("testnet");
        let (r, s, v) = self.sign_l1_action(&action, now_ms, is_mainnet)?;
        let payload = json!({
            "action": action,
            "nonce": now_ms,
            "signature": { "r": r, "s": s, "v": v },
            "vaultAddress": self.vault_address,
        });
        let url = format!("{}/exchange", self.rest_url);
        let resp = self.http.post(&url).json(&payload).send().await?;
        let sc = resp.status();
        let val: Value = resp.json().await.unwrap_or(Value::Null);
        let first = val
            .pointer("/response/data/statuses/0")
            .cloned()
            .unwrap_or(Value::Null);
        let confirmed = sc.is_success()
            && val.get("status").and_then(|s| s.as_str()) == Some("ok")
            && first.as_str() == Some("success");
        Ok(CancelAck {
            confirmed_cancelled: confirmed,
            terminal_status: if confirmed {
                Some(OrderStatus::Cancelled)
            } else {
                None
            },
            cum_filled_qty: None,
            avg_fill_px: None,
            cum_fee_usd: None,
            reason: if confirmed {
                None
            } else {
                Some(format!("hl_cancel_unconfirmed http={} body={}", sc.as_u16(), val))
            },
        })
    }

    async fn query_order(&self, req: &OrderQuery) -> Result<OrderAck> {
        let now_ms = chrono::Utc::now().timestamp_millis();
        Ok(OrderAck {
            client_order_id: req.client_order_id.clone(),
            exchange_order_id: req.exchange_order_id.clone(),
            venue: Venue::EntropyHl,
            symbol: req.symbol.clone(),
            side: Side::Buy,
            status: OrderStatus::Unknown,
            filled_qty: 0.0,
            avg_fill_px: 0.0,
            fee_usd: 0.0,
            reason: Some("hl_order_query_pending".into()),
            ts_ms: now_ms,
        })
    }

    async fn query_account_snapshot(&self) -> Result<VenueSnapshot> {
        Err(anyhow!(
            "ENTROPY (Hyperliquid HIP-3) account snapshot not yet verified against live endpoint; refusing to return empty snapshot"
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_entropy_eip712_deterministic_l1_signature_and_cancel_validation() {
        let pk = "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20";
        let ex = EntropyExecutor::new("https://api.hyperliquid.xyz", pk, None).unwrap();
        let action = HlOrderAction {
            action_type: "order".into(),
            orders: vec![HlOrderWire {
                a: 110000,
                b: true,
                p: "138.5".into(),
                s: "10".into(),
                r: false,
                t: HlOrderType {
                    limit: HlLimitTif { tif: "Alo".into() },
                },
            }],
            grouping: "na".into(),
        };
        let (r1, s1, v1) = ex.sign_l1_action(&action, 1700000000000, true).unwrap();
        let (r2, s2, v2) = ex.sign_l1_action(&action, 1700000000000, true).unwrap();
        assert_eq!((r1.clone(), s1.clone(), v1), (r2, s2, v2));
        assert!(r1.starts_with("0x") && r1.len() == 66);
        assert!(v1 == 27 || v1 == 28);

        // P1-3: Verify text symbol "SOL" as market_id is REJECTED instead of falling back to 110000
        let rt = tokio::runtime::Runtime::new().unwrap();
        let bad_cancel = CancelRequest {
            venue: Venue::EntropyHl,
            symbol: "SOL".into(),
            raw_symbol: "io:SOL".into(),
            market_id: "SOL".into(),
            client_order_id: "c1".into(),
            exchange_order_id: "12345".into(),
        };
        assert!(rt.block_on(ex.cancel_order(&bad_cancel)).is_err());
    }
}
