use crate::execution::{normalize_symbol, VenueExecutor};
use crate::types::{
    CancelAck, CancelRequest, FeeStatus, OrderAck, OrderQuery, OrderRequest, OrderStatus,
    OrderType, Side, Venue, VenueSnapshot,
};
use anyhow::{anyhow, ensure, Context, Result};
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
    query_user_address: String,
    vault_address: Option<String>,
    hip3_dex: Option<String>,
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

#[derive(Serialize)]
struct HlCancelWire {
    a: u32,
    o: u64,
}

/// Typed cancel action preserving exact Hyperliquid L1 msgpack key order (`type` before `cancels`).
/// Using `serde_json::json!` sorts keys alphabetically (`cancels` before `type`), which produces a
/// wrong `connectionId` and makes Hyperliquid recover a random nonexistent address.
#[derive(Serialize)]
struct HlCancelAction {
    #[serde(rename = "type")]
    action_type: String,
    cancels: Vec<HlCancelWire>,
}

impl EntropyExecutor {
    #[allow(dead_code)]
    pub fn new(
        rest_url: &str,
        eth_private_key_hex: &str,
        vault_address: Option<&str>,
    ) -> Result<Self> {
        Self::new_with_dex(rest_url, eth_private_key_hex, None, vault_address, Some("io"))
    }

    pub fn new_with_dex(
        rest_url: &str,
        eth_private_key_hex: &str,
        user_address: Option<&str>,
        vault_address: Option<&str>,
        hip3_dex: Option<&str>,
    ) -> Result<Self> {
        let clean = eth_private_key_hex.trim().trim_start_matches("0x");
        let bytes = hex::decode(clean).context("decode ENTROPY_ETH_PRIVATE_KEY_HEX")?;
        if bytes.len() != 32 {
            return Err(anyhow!("ENTROPY_ETH_PRIVATE_KEY_HEX must be 32 bytes"));
        }
        let signing_key =
            SigningKey::from_slice(&bytes).context("invalid secp256k1 private key")?;
        let derived_addr = derive_eth_address(&signing_key);
        let vault_opt = vault_address
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let user_opt = user_address
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        // Query account priority: vaultAddress -> explicit ENTROPY_USER_ADDRESS (for API agent keys) -> signer EOA
        let query_user_address = vault_opt
            .clone()
            .or(user_opt)
            .unwrap_or(derived_addr);
        let hip3_dex = hip3_dex
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let http = Client::builder()
            .timeout(std::time::Duration::from_secs(5))
            .build()?;
        Ok(Self {
            rest_url: rest_url.trim_end_matches('/').to_string(),
            signing_key,
            query_user_address,
            vault_address: vault_opt,
            hip3_dex,
            http,
        })
    }

    /// Parses Hyperliquid `/info` `clearinghouseState` + `openOrders` responses into `VenueSnapshot`.
    pub fn parse_account_snapshot(
        ch_state: &Value,
        open_orders: &Value,
    ) -> Result<VenueSnapshot> {
        let asset_positions = ch_state
            .get("assetPositions")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                anyhow!("malformed Hyperliquid clearinghouseState (missing assetPositions): {ch_state}")
            })?;
        let orders_arr = open_orders.as_array().ok_or_else(|| {
            anyhow!("malformed Hyperliquid openOrders (expected array): {open_orders}")
        })?;

        let mut snap = VenueSnapshot {
            venue: Some(Venue::EntropyHl),
            ..Default::default()
        };
        let equity = hl_value_to_f64(ch_state.pointer("/marginSummary/accountValue"))
            .or_else(|| hl_value_to_f64(ch_state.pointer("/crossMarginSummary/accountValue")));
        let total_margin_used = hl_value_to_f64(ch_state.pointer("/marginSummary/totalMarginUsed"))
            .or_else(|| hl_value_to_f64(ch_state.pointer("/crossMarginSummary/totalMarginUsed")));
        let avail = hl_value_to_f64(ch_state.get("withdrawable")).or_else(|| {
            match (equity, total_margin_used) {
                (Some(eq), Some(used)) => Some((eq - used).max(0.0)),
                (Some(eq), None) => Some(eq),
                _ => None,
            }
        });
        snap.equity_usd = equity;
        snap.available_margin_usd = avail;
        for item in asset_positions {
            let pos = item.get("position").unwrap_or(item);
            let Some(coin) = pos.get("coin").and_then(Value::as_str) else {
                continue;
            };
            let szi = hl_value_to_f64(pos.get("szi")).unwrap_or(0.0);
            if szi.abs() > 1e-12 {
                *snap.positions.entry(normalize_symbol(coin)).or_insert(0.0) += szi;
            }
        }
        for o in orders_arr {
            if let Some(oid_val) = o.get("oid") {
                let oid = oid_val
                    .as_u64()
                    .map(|n| n.to_string())
                    .or_else(|| oid_val.as_str().map(str::to_string))
                    .unwrap_or_default();
                if !oid.is_empty() {
                    snap.open_order_ids.push(oid);
                }
            }
        }
        ensure!(snap.open_order_ids.len() == orders_arr.len(), "unidentified Hyperliquid open order");
        Ok(snap)
    }

    /// Parses Hyperliquid `/info` `orderStatus` response into `OrderAck`.
    pub fn parse_order_status(req: &OrderQuery, val: &Value, now_ms: i64) -> OrderAck {
        let top_status = val.get("status").and_then(Value::as_str).unwrap_or("");
        if top_status != "order" {
            return OrderAck {
                client_order_id: req.client_order_id.clone(),
                exchange_order_id: req.exchange_order_id.clone(),
                venue: Venue::EntropyHl,
                symbol: req.symbol.clone(),
                side: Side::Buy,
                status: OrderStatus::Unknown,
                filled_qty: 0.0,
                avg_fill_px: 0.0,
                fee_usd: 0.0,
                fee_status: FeeStatus::Missing,
                reason: Some(if top_status.is_empty() {
                    format!("unexpected_order_status: {val}")
                } else {
                    top_status.to_string()
                }),
                ts_ms: now_ms,
            };
        }

        let order_wrap = val.get("order").unwrap_or(&Value::Null);
        let inner = order_wrap.get("order").unwrap_or(&Value::Null);
        let ord_status_raw = order_wrap
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("");
        let ord_status_lc = ord_status_raw.to_ascii_lowercase();

        let side = match inner.get("side").and_then(Value::as_str).unwrap_or("") {
            "A" | "a" | "sell" | "SELL" => Side::Sell,
            _ => Side::Buy,
        };
        let orig_sz = hl_value_to_f64(inner.get("origSz")).unwrap_or(0.0);
        let rem_sz = hl_value_to_f64(inner.get("sz")).unwrap_or(0.0);
        let filled_qty = if orig_sz > 0.0 {
            (orig_sz - rem_sz).max(0.0)
        } else if ord_status_lc == "filled" && req.expected_qty > 0.0 {
            req.expected_qty
        } else {
            0.0
        };
        let avg_fill_px = hl_value_to_f64(inner.get("avgPx"))
            .filter(|p| *p > 0.0)
            .or_else(|| hl_value_to_f64(inner.get("limitPx")))
            .unwrap_or(0.0);
        let oid = inner
            .get("oid")
            .and_then(|v| v.as_u64().map(|n| n.to_string()).or_else(|| v.as_str().map(str::to_string)))
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| req.exchange_order_id.clone());

        let status = if ord_status_lc == "filled" {
            OrderStatus::Filled
        } else if ord_status_lc == "open" || ord_status_lc == "triggered" {
            if filled_qty > 1e-12 {
                OrderStatus::PartiallyFilled
            } else {
                OrderStatus::Resting
            }
        } else if ord_status_lc.contains("cancel") {
            OrderStatus::Cancelled
        } else if ord_status_lc.contains("reject") {
            OrderStatus::Rejected
        } else {
            OrderStatus::Unknown
        };
        let reason = if matches!(status, OrderStatus::Rejected | OrderStatus::Unknown) {
            Some(ord_status_raw.to_string())
        } else {
            None
        };

        OrderAck {
            client_order_id: req.client_order_id.clone(),
            exchange_order_id: oid,
            venue: Venue::EntropyHl,
            symbol: req.symbol.clone(),
            side,
            status,
            filled_qty,
            avg_fill_px,
            fee_usd: 0.0,
            fee_status: if filled_qty > 1e-12 { FeeStatus::Missing } else { FeeStatus::ConfirmedZero },
            reason,
            ts_ms: now_ms,
        }
    }

    async fn post_info(&self, payload: Value) -> Result<Value> {
        let url = format!("{}/info", self.rest_url);
        let resp = self
            .http
            .post(&url)
            .json(&payload)
            .send()
            .await
            .context("POST hyperliquid /info")?;
        let sc = resp.status();
        ensure!(
            sc.is_success(),
            "Hyperliquid /info HTTP {}: refusing to treat error as empty response",
            sc.as_u16()
        );
        resp.json::<Value>()
            .await
            .context("decode Hyperliquid /info JSON")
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

/// Formats a Hyperliquid / HIP-3 order price per official exchange tick rules:
/// - At most 5 significant figures (integer prices are always allowed), AND
/// - At most `6 - szDecimals` decimal places for perps.
/// Rounds conservatively by `(order_type, side)` so ALO never crosses and IOC stays marketable.
pub fn fmt_hl_price(px: f64, step_size: f64, side: Side, order_type: OrderType) -> String {
    if !px.is_finite() || px <= 0.0 {
        return "0".to_string();
    }
    let sz_decimals = if step_size > 0.0 && step_size.is_finite() {
        (-step_size.log10()).round().clamp(0.0, 6.0) as i32
    } else {
        2
    };
    let max_decimals = (6 - sz_decimals).max(0);
    let decimals = if px >= 100_000.0 {
        0usize
    } else {
        let int_digits = px.log10().floor() as i32 + 1;
        let sig_decimals = (5 - int_digits).max(0);
        sig_decimals.min(max_decimals) as usize
    };
    let scale = 10f64.powi(decimals as i32);
    let round_up = matches!(
        (order_type, side),
        (OrderType::Alo, Side::Sell) | (OrderType::Ioc | OrderType::Gtc, Side::Buy)
    );
    let rounded = if round_up {
        ((px * scale) - 1e-12).ceil() / scale
    } else {
        ((px * scale) + 1e-12).floor() / scale
    };
    let s = format!("{rounded:.decimals$}");
    let trimmed = if decimals > 0 {
        s.trim_end_matches('0').trim_end_matches('.')
    } else {
        s.as_str()
    };
    if trimmed.is_empty() || trimmed == "-0" {
        "0".to_string()
    } else {
        trimmed.to_string()
    }
}

/// Formats a Hyperliquid / HIP-3 order size rounded to `szDecimals` without IEEE-754 dust.
pub fn fmt_hl_qty(qty: f64, step_size: f64) -> String {
    if !qty.is_finite() || qty <= 0.0 {
        return "0".to_string();
    }
    let decimals = if step_size > 0.0 && step_size.is_finite() {
        (-step_size.log10()).round().clamp(0.0, 8.0) as usize
    } else {
        6usize
    };
    let scale = 10f64.powi(decimals as i32);
    let rounded = (qty * scale).round() / scale;
    let s = format!("{rounded:.decimals$}");
    let trimmed = if decimals > 0 {
        s.trim_end_matches('0').trim_end_matches('.')
    } else {
        s.as_str()
    };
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
                p: fmt_hl_price(req.price, req.step_size, req.side, req.order_type),
                s: fmt_hl_qty(req.qty, req.step_size),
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
                    fee_status: FeeStatus::Missing,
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
            fee_status: if filled_qty > 1e-12 { FeeStatus::Missing } else { FeeStatus::ConfirmedZero },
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
        let action = HlCancelAction {
            action_type: "cancel".into(),
            cancels: vec![HlCancelWire { a: asset_id, o: oid }],
        };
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
            fee_status: FeeStatus::Missing,
            reason: if confirmed {
                None
            } else {
                Some(format!("hl_cancel_unconfirmed http={} body={}", sc.as_u16(), val))
            },
        })
    }

    async fn query_order(&self, req: &OrderQuery) -> Result<OrderAck> {
        let now_ms = chrono::Utc::now().timestamp_millis();
        let payload = if let Ok(oid_num) = req.exchange_order_id.trim().parse::<u64>() {
            json!({
                "type": "orderStatus",
                "user": self.query_user_address,
                "oid": oid_num,
            })
        } else if req.exchange_order_id.trim().starts_with("0x") {
            json!({
                "type": "orderStatus",
                "user": self.query_user_address,
                "oid": req.exchange_order_id.trim(),
            })
        } else {
            return Ok(OrderAck {
                client_order_id: req.client_order_id.clone(),
                exchange_order_id: req.exchange_order_id.clone(),
                venue: Venue::EntropyHl,
                symbol: req.symbol.clone(),
                side: Side::Buy,
                status: OrderStatus::Unknown,
                filled_qty: 0.0,
                avg_fill_px: 0.0,
                fee_usd: 0.0,
                fee_status: FeeStatus::Missing,
                reason: Some(format!("invalid_hl_oid: {}", req.exchange_order_id)),
                ts_ms: now_ms,
            });
        };

        let val = match self.post_info(payload).await {
            Ok(v) => v,
            Err(e) => {
                return Ok(OrderAck {
                    client_order_id: req.client_order_id.clone(),
                    exchange_order_id: req.exchange_order_id.clone(),
                    venue: Venue::EntropyHl,
                    symbol: req.symbol.clone(),
                    side: Side::Buy,
                    status: OrderStatus::Unknown,
                    filled_qty: 0.0,
                    avg_fill_px: 0.0,
                    fee_usd: 0.0,
                    fee_status: FeeStatus::Missing,
                    reason: Some(format!("hl_order_query_error: {e}")),
                    ts_ms: now_ms,
                });
            }
        };
        Ok(Self::parse_order_status(req, &val, now_ms))
    }

    async fn funding_history(&self, since_ms: i64) -> Result<Vec<super::funding::Payment>> {
        let rows = self.post_info(json!({"type":"userFunding","user":self.query_user_address,
            "startTime":since_ms})).await?;
        super::funding::parse(Venue::EntropyHl, &rows, since_ms)
    }

    async fn query_account_snapshot(&self) -> Result<VenueSnapshot> {
        let mut ch_req = json!({
            "type": "clearinghouseState",
            "user": self.query_user_address,
        });
        let mut oo_req = json!({
            "type": "openOrders",
            "user": self.query_user_address,
        });
        if let Some(ref dex) = self.hip3_dex {
            ch_req["dex"] = Value::String(dex.clone());
            oo_req["dex"] = Value::String(dex.clone());
        }
        let ch_state = self.post_info(ch_req).await?;
        let open_orders = self.post_info(oo_req).await?;
        Self::parse_account_snapshot(&ch_state, &open_orders)
    }
}

fn derive_eth_address(sk: &SigningKey) -> String {
    let vk = sk.verifying_key();
    let encoded = vk.to_encoded_point(false);
    let pub_bytes = &encoded.as_bytes()[1..];
    let hash = keccak256(pub_bytes);
    format!("0x{}", hex::encode(&hash[12..]))
}

fn hl_value_to_f64(v: Option<&Value>) -> Option<f64> {
    let v = v?;
    v.as_f64()
        .or_else(|| v.as_i64().map(|n| n as f64))
        .or_else(|| v.as_str().and_then(|s| s.trim().parse::<f64>().ok()))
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

    #[test]
    fn test_entropy_parse_account_snapshot_and_order_status() {
        let ch = json!({
            "marginSummary": { "accountValue": "1000.0" },
            "assetPositions": [
                { "type": "oneWay", "position": { "coin": "io:NVDA", "szi": "2.5", "entryPx": "138.0" } },
                { "type": "oneWay", "position": { "coin": "io:XAU", "szi": "-0.5", "entryPx": "2650.0" } },
                { "type": "oneWay", "position": { "coin": "io:TSLA", "szi": "0.0", "entryPx": "0.0" } }
            ]
        });
        let oo = json!([
            { "coin": "io:NVDA", "oid": 987654321u64, "side": "B", "limitPx": "137.5", "sz": "1.0" }
        ]);
        let snap = EntropyExecutor::parse_account_snapshot(&ch, &oo).unwrap();
        assert_eq!(snap.venue, Some(Venue::EntropyHl));
        assert!((snap.positions["NVDA"] - 2.5).abs() < 1e-12);
        assert!((snap.positions["GOLD"] - (-0.5)).abs() < 1e-12);
        assert!(!snap.positions.contains_key("TSLA"));
        assert_eq!(snap.open_order_ids, vec!["987654321"]);

        // Malformed payload must error (never silently treat as empty account)
        assert!(EntropyExecutor::parse_account_snapshot(&json!({}), &oo).is_err());

        let q = OrderQuery {
            venue: Venue::EntropyHl,
            symbol: "NVDA".into(),
            raw_symbol: "io:NVDA".into(),
            market_id: "110000".into(),
            client_order_id: "c1".into(),
            exchange_order_id: "987654321".into(),
            expected_qty: 2.0,
        };
        let filled_resp = json!({
            "status": "order",
            "order": {
                "order": { "coin": "io:NVDA", "side": "A", "limitPx": "138.25", "sz": "0.0", "origSz": "2.0", "oid": 987654321u64 },
                "status": "filled",
                "statusTimestamp": 1730000000000u64
            }
        });
        let ack = EntropyExecutor::parse_order_status(&q, &filled_resp, 1000);
        assert_eq!(ack.status, OrderStatus::Filled);
        assert_eq!(ack.side, Side::Sell);
        assert!((ack.filled_qty - 2.0).abs() < 1e-12);
        assert!((ack.avg_fill_px - 138.25).abs() < 1e-9);

        let partial_open = json!({
            "status": "order",
            "order": {
                "order": { "coin": "io:NVDA", "side": "B", "limitPx": "137.5", "sz": "0.5", "origSz": "2.0", "oid": 987654321u64 },
                "status": "open"
            }
        });
        let ack_open = EntropyExecutor::parse_order_status(&q, &partial_open, 1001);
        assert_eq!(ack_open.status, OrderStatus::PartiallyFilled);
        assert!((ack_open.filled_qty - 1.5).abs() < 1e-12);

        let unknown = json!({ "status": "unknownOid" });
        let ack_unk = EntropyExecutor::parse_order_status(&q, &unknown, 1002);
        assert_eq!(ack_unk.status, OrderStatus::Unknown);
    }

    #[test]
    fn test_entropy_cancel_action_msgpack_key_order_matches_hl_spec() {
        let action = HlCancelAction {
            action_type: "cancel".into(),
            cancels: vec![HlCancelWire { a: 110005, o: 999888 }],
        };
        let encoded = rmp_serde::to_vec_named(&action).unwrap();
        let pos_type = encoded
            .windows(4)
            .position(|w| w == b"type")
            .expect("missing 'type' key");
        let pos_cancels = encoded
            .windows(7)
            .position(|w| w == b"cancels")
            .expect("missing 'cancels' key");
        assert!(
            pos_type < pos_cancels,
            "Hyperliquid L1 msgpack requires 'type' before 'cancels'"
        );
        // Verify typed struct hashes differently from alphabetically sorted serde_json::Value
        let wrong_json = json!({ "type": "cancel", "cancels": [{ "a": 110005u32, "o": 999888u64 }] });
        let cid_typed = EntropyExecutor::compute_connection_id(&action, 1700000000000, None).unwrap();
        let cid_json = EntropyExecutor::compute_connection_id(&wrong_json, 1700000000000, None).unwrap();
        assert_ne!(cid_typed, cid_json);
    }

    #[test]
    fn test_fmt_hl_price_enforces_5_sig_figs_and_max_decimals() {
        // NBIS at 93.44 * (1 - 20bps) = 93.25312 with szDecimals=2 (step=0.01) -> max 5 sig figs = 93.253
        assert_eq!(
            fmt_hl_price(93.25312, 0.01, Side::Sell, OrderType::Ioc),
            "93.253"
        );
        // NBIS maker buy at exact 93.44 stays 93.44
        assert_eq!(
            fmt_hl_price(93.44, 0.01, Side::Buy, OrderType::Alo),
            "93.44"
        );
        // BTC at 95000.5 with szDecimals=4 -> 5 sig figs => integer 95000 (Sell IOC floors)
        assert_eq!(
            fmt_hl_price(95000.5, 0.0001, Side::Sell, OrderType::Ioc),
            "95000"
        );
        // Small price 0.00456789 with szDecimals=0 -> max_decimals=6 => 0.004568 (Buy IOC ceils)
        assert_eq!(
            fmt_hl_price(0.00456789, 1.0, Side::Buy, OrderType::Ioc),
            "0.004568"
        );
        // Qty strips IEEE-754 dust
        assert_eq!(fmt_hl_qty(5.340000000000001, 0.01), "5.34");
    }
}
