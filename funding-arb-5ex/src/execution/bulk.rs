use crate::execution::{normalize_symbol, VenueExecutor};
use crate::types::{
    CancelAck, CancelRequest, ExecutionFill, FeeStatus, OrderAck, OrderQuery, OrderRequest,
    OrderStatus, OrderType, Side, Venue, VenueSnapshot,
};
use anyhow::{anyhow, ensure, Context, Result};
use async_trait::async_trait;
use bulk_keychain::{
    Action, Cancel, Hash, Keypair, Order, OrderItem, Pubkey, SignatureDomain, Signer, TimeInForce,
};
use reqwest::Client;
use serde_json::{json, Value};
use std::sync::Mutex;
use tracing::warn;

/// Live BULK Exchange executor using official `bulk-keychain` Ed25519 signing.
pub struct BulkExecutor {
    rest_url: String,
    account_pubkey: String,
    account_pubkey_key: Pubkey,
    signer: Mutex<Signer>,
    http: Client,
}

fn scalar_id(v: Option<&Value>) -> Option<String> {
    match v? {
        Value::Number(n) => Some(n.to_string()),
        Value::String(s) if !s.trim().is_empty() => Some(s.trim().to_string()),
        _ => None,
    }
}

fn fill_id(v: &Value) -> Option<String> {
    if let (Some(slot), Some(seq)) = (scalar_id(v.get("slot")), scalar_id(v.get("sequence"))) {
        return Some(format!("slot:{slot}:{seq}"));
    }
    for key in [
        "fillId",
        "fill_id",
        "tradeId",
        "trade_id",
        "executionId",
        "execution_id",
        "tid",
        "matchId",
        "id",
    ] {
        if let Some(id) = scalar_id(v.get(key)) {
            return Some(id);
        }
    }
    None
}

fn parse_fee_fields(v: &Value, keys: &[&str]) -> (f64, FeeStatus) {
    for k in keys {
        if let Some(val) = value_to_f64(v.get(*k)) {
            return FeeStatus::from_optional_fee(Some(val));
        }
    }
    (0.0, FeeStatus::Missing)
}

#[allow(dead_code)]
fn parse_ts_ms(v: &Value) -> i64 {
    for key in ["timestamp", "time", "ts", "executedAt", "createdAt"] {
        if let Some(raw) = v.get(key) {
            let n = raw
                .as_i64()
                .or_else(|| raw.as_str().and_then(|s| s.trim().parse::<i64>().ok()));
            if let Some(t) = n {
                return match t {
                    1_000_000_000..=9_999_999_999 => t * 1000,
                    1_000_000_000_000..=9_999_999_999_999 => t,
                    1_000_000_000_000_000..=9_999_999_999_999_999 => t / 1000,
                    1_000_000_000_000_000_000..=i64::MAX => t / 1_000_000,
                    _ => 0,
                };
            }
        }
    }
    0
}

impl BulkExecutor {
    #[allow(dead_code)]
    pub fn new(rest_url: &str, private_key_b58: &str) -> Result<Self> {
        Self::new_with_account(rest_url, private_key_b58, None)
    }

    pub fn new_with_account(
        rest_url: &str,
        private_key_b58: &str,
        account_pubkey: Option<&str>,
    ) -> Result<Self> {
        let kp = Keypair::from_base58(private_key_b58.trim())
            .map_err(|e| anyhow!("invalid BULK_PRIVATE_KEY base58: {e:?}"))?;
        let derived_pubkey = kp.pubkey().to_base58();
        let resolved_pubkey = account_pubkey
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or(derived_pubkey);
        let account_pubkey_key = Pubkey::from_base58(&resolved_pubkey)
            .map_err(|e| anyhow!("invalid BULK_ACCOUNT_PUBKEY base58: {e:?}"))?;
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
            account_pubkey: resolved_pubkey,
            account_pubkey_key,
            signer: Mutex::new(signer),
            http,
        })
    }

    /// Parses BULK `POST /api/v1/account` (`type: "fullAccount"`) response into a `VenueSnapshot`.
    /// Validates that `fullAccount.positions` and `fullAccount.openOrders` arrays are explicitly present.
    pub fn parse_full_account_snapshot(raw: &Value) -> Result<VenueSnapshot> {
        let full = raw
            .pointer("/0/fullAccount")
            .or_else(|| raw.get("fullAccount"))
            .ok_or_else(|| anyhow!("malformed BULK fullAccount snapshot (missing fullAccount): {raw}"))?;
        let positions = full
            .get("positions")
            .and_then(Value::as_array)
            .ok_or_else(|| anyhow!("incomplete BULK fullAccount snapshot (missing positions array): {raw}"))?;
        let open_orders = full
            .get("openOrders")
            .and_then(Value::as_array)
            .ok_or_else(|| anyhow!("incomplete BULK fullAccount snapshot (missing openOrders array): {raw}"))?;

        let mut snap = VenueSnapshot {
            venue: Some(Venue::Bulk),
            ..Default::default()
        };
        let equity = value_to_f64(full.pointer("/margin/totalMargin"))
            .or_else(|| value_to_f64(full.pointer("/margin/totalBalance")))
            .or_else(|| value_to_f64(full.pointer("/margin/equity")))
            .or_else(|| value_to_f64(full.get("equity")))
            .or_else(|| value_to_f64(full.get("totalBalance")))
            .or_else(|| value_to_f64(full.get("accountValue")));
        let margin_used = value_to_f64(full.pointer("/margin/marginUsed"))
            .or_else(|| value_to_f64(full.get("marginUsed")));
        let avail = value_to_f64(full.pointer("/margin/availableMargin"))
            .or_else(|| value_to_f64(full.pointer("/margin/availableBalance")))
            .or_else(|| value_to_f64(full.get("availableMargin")))
            .or_else(|| value_to_f64(full.get("availableBalance")))
            .or_else(|| value_to_f64(full.get("freeCollateral")))
            .or_else(|| match (equity, margin_used) {
                (Some(eq), Some(used)) => Some((eq - used).max(0.0)),
                _ => None,
            });
        snap.equity_usd = equity;
        snap.available_margin_usd = avail;
        for p in positions {
            let sym = p
                .get("symbol")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| anyhow!("malformed BULK position entry (missing symbol): {p}"))?;
            let sz = value_to_f64(p.get("size"))
                .filter(|v| v.is_finite())
                .ok_or_else(|| anyhow!("malformed BULK position entry (missing/invalid size) for {sym}: {p}"))?;
            if sz.abs() > 1e-12 {
                *snap.positions.entry(normalize_symbol(sym)).or_insert(0.0) += sz;
            }
        }
        for o in open_orders {
            if let Some(oid) = o
                .get("orderId")
                .or_else(|| o.get("oid"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                snap.open_order_ids.push(oid.to_string());
            }
        }
        ensure!(snap.open_order_ids.len() == open_orders.len(), "unidentified BULK open order");
        Ok(snap)
    }

    /// Searches BULK `fullAccount.openOrders` for `req.exchange_order_id`.
    pub fn parse_order_from_full_account(
        req: &OrderQuery,
        raw: &Value,
        now_ms: i64,
    ) -> Option<OrderAck> {
        let open_orders = raw
            .pointer("/0/fullAccount/openOrders")
            .or_else(|| raw.pointer("/fullAccount/openOrders"))
            .and_then(Value::as_array)?;
        for o in open_orders {
            let oid = o
                .get("orderId")
                .or_else(|| o.get("oid"))
                .and_then(Value::as_str)
                .unwrap_or("");
            if oid != req.exchange_order_id {
                continue;
            }
            let orig_signed = value_to_f64(o.get("originalSize")).unwrap_or(0.0);
            let rem_signed = value_to_f64(o.get("size")).unwrap_or(orig_signed);
            let side = if let Some(s) = o.get("side").and_then(Value::as_str) {
                if s.eq_ignore_ascii_case("sell") {
                    Side::Sell
                } else {
                    Side::Buy
                }
            } else if rem_signed < 0.0 || orig_signed < 0.0 {
                Side::Sell
            } else {
                Side::Buy
            };
            let filled_qty = value_to_f64(
                o.get("executedSize").or_else(|| o.get("filledSize")),
            )
            .map(f64::abs)
            .unwrap_or_else(|| (orig_signed.abs() - rem_signed.abs()).max(0.0));
            let avg_fill_px = value_to_f64(o.get("vwap"))
                .filter(|p| *p > 0.0)
                .or_else(|| value_to_f64(o.get("avgPrice")).filter(|p| *p > 0.0))
                .or_else(|| value_to_f64(o.get("price")))
                .unwrap_or(0.0);
            let is_fully_filled = req.expected_qty > 0.0 && filled_qty >= req.expected_qty - 1e-9;
            let status = if is_fully_filled {
                OrderStatus::Filled
            } else if filled_qty > 1e-12 {
                OrderStatus::PartiallyFilled
            } else {
                OrderStatus::Resting
            };
            let (fee_usd, fee_status) = parse_fee_fields(o, &["fee", "takerFee", "makerFee"]);
            return Some(OrderAck {
                client_order_id: req.client_order_id.clone(),
                exchange_order_id: oid.to_string(),
                venue: Venue::Bulk,
                symbol: req.symbol.clone(),
                side,
                status,
                filled_qty,
                avg_fill_px,
                fee_usd,
                fee_status,
                reason: None,
                ts_ms: now_ms,
            });
        }
        None
    }

    /// Searches BULK `POST /api/v1/account` (`type: "orderHistory"`) response (`{"data": [...]}`) for `req.exchange_order_id`.
    pub fn parse_order_from_history(
        req: &OrderQuery,
        raw: &Value,
        now_ms: i64,
    ) -> Option<OrderAck> {
        let list = raw
            .get("data")
            .and_then(Value::as_array)
            .or_else(|| raw.as_array())?;
        for o in list {
            let oid = o
                .get("orderId")
                .or_else(|| o.get("oid"))
                .and_then(Value::as_str)
                .unwrap_or("");
            if oid != req.exchange_order_id {
                continue;
            }
            let side = if let Some(s) = o.get("side").and_then(Value::as_str) {
                if s.eq_ignore_ascii_case("sell") {
                    Side::Sell
                } else {
                    Side::Buy
                }
            } else if let Some(is_buy) = o.get("isBuy").and_then(Value::as_bool) {
                if is_buy { Side::Buy } else { Side::Sell }
            } else {
                let s = value_to_f64(o.get("originalSize").or_else(|| o.get("origSz")).or_else(|| o.get("size")))
                    .unwrap_or(1.0);
                if s < 0.0 { Side::Sell } else { Side::Buy }
            };
            let filled_qty = value_to_f64(
                o.get("executedSize")
                    .or_else(|| o.get("filledSize"))
                    .or_else(|| o.get("filledSz"))
                    .or_else(|| o.get("fillSz"))
                    .or_else(|| o.get("totalSz")),
            )
            .map(f64::abs)
            .unwrap_or(0.0);
            let avg_fill_px = value_to_f64(
                o.get("avgPrice")
                    .or_else(|| o.get("avgPx"))
                    .or_else(|| o.get("vwap"))
                    .or_else(|| o.get("price"))
                    .or_else(|| o.get("px")),
            )
            .unwrap_or(0.0);
            let (fee_usd, fee_status) = parse_fee_fields(o, &["fee", "takerFee", "makerFee"]);
            let status_raw = o
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_ascii_lowercase();
            // Safety guard: NEVER report `Filled` with 0.0 filled_qty! If BULK reports status="filled"
            // without a positive executedSize/filledSize, return `None` so `query_order` falls through
            // to `parse_order_from_fills` instead of silently dropping the fill and leaving an unhedged leg.
            if status_raw == "filled" && filled_qty <= 1e-12 {
                return None;
            }
            let is_fully_filled = req.expected_qty > 0.0 && filled_qty >= req.expected_qty - 1e-9;
            let status = match status_raw.as_str() {
                "filled" => OrderStatus::Filled,
                // `orderHistory` only holds closed/terminal orders (open orders live in `fullAccount.openOrders`).
                // A `partiallyFilled` entry in `orderHistory` means the remainder was cancelled/expired.
                "partiallyfilled" | "partially_filled" => {
                    if is_fully_filled {
                        OrderStatus::Filled
                    } else {
                        OrderStatus::Cancelled
                    }
                }
                "cancelled" | "canceled" | "expired" => OrderStatus::Cancelled,
                s if s.starts_with("rejected") => OrderStatus::Rejected,
                "resting" | "working" | "open" | "new" => {
                    if is_fully_filled {
                        OrderStatus::Filled
                    } else if filled_qty > 1e-12 {
                        OrderStatus::PartiallyFilled
                    } else {
                        OrderStatus::Resting
                    }
                }
                _ => OrderStatus::Unknown,
            };
            let reason = if status == OrderStatus::Rejected || status == OrderStatus::Unknown {
                o.get("reason")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .or_else(|| (!status_raw.is_empty()).then_some(status_raw))
            } else {
                None
            };
            return Some(OrderAck {
                client_order_id: req.client_order_id.clone(),
                exchange_order_id: oid.to_string(),
                venue: Venue::Bulk,
                symbol: req.symbol.clone(),
                side,
                status,
                filled_qty,
                avg_fill_px,
                fee_usd,
                fee_status,
                reason,
                ts_ms: now_ms,
            });
        }
        None
    }

    /// Aggregates BULK `POST /api/v1/account` (`type: "fills"`) records matching `req.exchange_order_id`
    /// when the order is no longer open.
    pub fn parse_order_from_fills(req: &OrderQuery, raw: &Value, now_ms: i64) -> Option<OrderAck> {
        let list = raw
            .get("data")
            .and_then(Value::as_array)
            .or_else(|| raw.as_array())?;
        let mut total_qty = 0.0;
        let mut total_notional = 0.0;
        let mut total_fee = 0.0;
        let mut any_fee_missing = false;
        let mut any_fee_reported = false;
        let mut side = Side::Buy;
        let mut matched = false;
        let mut seen = std::collections::HashSet::new();
        for f in list {
            let oid_direct = f
                .get("orderId")
                .or_else(|| f.get("oid"))
                .and_then(Value::as_str)
                .unwrap_or("");
            let oid_maker = f
                .get("orderIdMaker")
                .and_then(Value::as_str)
                .unwrap_or("");
            let oid_taker = f
                .get("orderIdTaker")
                .and_then(Value::as_str)
                .unwrap_or("");
            let is_maker_match = !oid_maker.is_empty() && oid_maker == req.exchange_order_id;
            let is_taker_match = !oid_taker.is_empty() && oid_taker == req.exchange_order_id;
            let is_direct_match = !oid_direct.is_empty() && oid_direct == req.exchange_order_id;
            if !is_direct_match && !is_maker_match && !is_taker_match {
                continue;
            }
            if let Some(id) = fill_id(f) {
                if !seen.insert(id) { continue; }
            }
            matched = true;
            if let Some(is_buy) = f.get("isBuy").and_then(Value::as_bool) {
                side = if is_buy { Side::Buy } else { Side::Sell };
            } else if let Some(s) = f.get("side").and_then(Value::as_str) {
                side = if s.eq_ignore_ascii_case("sell") { Side::Sell } else { Side::Buy };
            }
            let sz = value_to_f64(
                f.get("amount")
                    .or_else(|| f.get("size"))
                    .or_else(|| f.get("sz")),
            )
            .map(f64::abs)
            .unwrap_or(0.0);
            let px = value_to_f64(f.get("price").or_else(|| f.get("px"))).unwrap_or(0.0);
            let (fee, f_status) = if is_maker_match {
                parse_fee_fields(f, &["makerFee", "fee"])
            } else if is_taker_match {
                parse_fee_fields(f, &["takerFee", "fee"])
            } else {
                parse_fee_fields(f, &["fee", "takerFee", "makerFee"])
            };
            match f_status {
                FeeStatus::Missing => any_fee_missing = true,
                FeeStatus::Reported => any_fee_reported = true,
                FeeStatus::ConfirmedZero => {}
            }
            total_qty += sz;
            total_notional += sz * px;
            total_fee += fee;
        }
        if !matched || !total_qty.is_finite() || !total_notional.is_finite()
            || (req.expected_qty > 0.0 && total_qty > req.expected_qty + 1e-9) {
            return None;
        }
        let avg_fill_px = if total_qty > 1e-12 {
            total_notional / total_qty
        } else {
            0.0
        };
        let status = if req.expected_qty > 0.0 && total_qty >= req.expected_qty - 1e-9 {
            OrderStatus::Filled
        } else if total_qty > 1e-12 {
            // `fills` alone cannot prove the resting remainder was cancelled (e.g. if `fullAccount` failed);
            // return PartiallyFilled so the engine keeps tracking the remainder until terminal confirmation.
            OrderStatus::PartiallyFilled
        } else {
            OrderStatus::Unknown
        };
        let fee_status = if any_fee_missing {
            FeeStatus::Missing
        } else if any_fee_reported || total_fee > 1e-12 {
            FeeStatus::Reported
        } else {
            FeeStatus::ConfirmedZero
        };
        Some(OrderAck {
            client_order_id: req.client_order_id.clone(),
            exchange_order_id: req.exchange_order_id.clone(),
            venue: Venue::Bulk,
            symbol: req.symbol.clone(),
            side,
            status,
            filled_qty: total_qty,
            avg_fill_px,
            fee_usd: total_fee,
            fee_status,
            reason: None,
            ts_ms: now_ms,
        })
    }

    /// Parses BULK `POST /api/v1/account` (`type: "fills"`) into deduplicated `ExecutionFill` records,
    /// explicitly distinguishing missing fees from confirmed zero fees and separating exchange execution
    /// timestamps (`executed_ts_ms`) from local backfill timestamps (`backfilled_ts_ms`).
    #[allow(dead_code)]
    pub fn parse_execution_fills(
        raw: &Value,
        filter_symbol: Option<&str>,
        backfilled_ts_ms: i64,
    ) -> Vec<ExecutionFill> {
        let Some(list) = raw
            .get("data")
            .and_then(Value::as_array)
            .or_else(|| raw.as_array())
        else {
            return Vec::new();
        };
        let mut out: Vec<ExecutionFill> = Vec::new();
        let mut by_id: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
        for f in list {
            let Some(sym_raw) = f.get("symbol").and_then(Value::as_str) else {
                continue;
            };
            let sym = normalize_symbol(sym_raw);
            if let Some(target) = filter_symbol {
                if sym != target {
                    continue;
                }
            }
            let Some(fid) = fill_id(f) else {
                continue;
            };
            let qty = value_to_f64(
                f.get("amount")
                    .or_else(|| f.get("size"))
                    .or_else(|| f.get("sz")),
            )
            .map(f64::abs)
            .unwrap_or(0.0);
            let price = value_to_f64(f.get("price").or_else(|| f.get("px"))).unwrap_or(0.0);
            if !qty.is_finite() || qty <= 0.0 || !price.is_finite() || price <= 0.0 {
                continue;
            }
            let side = if let Some(is_buy) = f.get("isBuy").and_then(Value::as_bool) {
                if is_buy { Side::Buy } else { Side::Sell }
            } else if let Some(s) = f.get("side").and_then(Value::as_str) {
                if s.eq_ignore_ascii_case("sell") { Side::Sell } else { Side::Buy }
            } else {
                continue;
            };
            let oid = match f.get("isMaker").and_then(Value::as_bool) {
                Some(true) => f
                    .get("orderIdMaker")
                    .or_else(|| f.get("orderId"))
                    .or_else(|| f.get("oid"))
                    .or_else(|| f.get("orderIdTaker")),
                Some(false) => f
                    .get("orderIdTaker")
                    .or_else(|| f.get("orderId"))
                    .or_else(|| f.get("oid"))
                    .or_else(|| f.get("orderIdMaker")),
                None => {
                    if let Some(direct) = f.get("orderId").or_else(|| f.get("oid")) {
                        Some(direct)
                    } else {
                        let maker_oid = f.get("orderIdMaker").and_then(Value::as_str).filter(|s| !s.trim().is_empty());
                        let taker_oid = f.get("orderIdTaker").and_then(Value::as_str).filter(|s| !s.trim().is_empty());
                        match (maker_oid, taker_oid) {
                            (Some(_), None) => f.get("orderIdMaker"),
                            (None, Some(_)) => f.get("orderIdTaker"),
                            // Both present without `isMaker`: do not arbitrarily guess taker over maker
                            _ => None,
                        }
                    }
                }
            }
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
            let fee_keys: &[&str] = if f.get("isMaker").and_then(Value::as_bool) == Some(true) {
                &["makerFee", "fee"]
            } else if f.get("isMaker").and_then(Value::as_bool) == Some(false) {
                &["takerFee", "fee"]
            } else {
                &["fee", "takerFee", "makerFee"]
            };
            let (fee_val, fee_status) = parse_fee_fields(f, fee_keys);
            let fee_usd = match fee_status {
                FeeStatus::Missing => None,
                FeeStatus::ConfirmedZero | FeeStatus::Reported => Some(fee_val),
            };
            let candidate = ExecutionFill {
                fill_id: fid.clone(),
                venue: Venue::Bulk,
                symbol: sym,
                order_id: oid,
                side,
                qty,
                price,
                fee_usd,
                fee_status,
                executed_ts_ms: parse_ts_ms(f),
                backfilled_ts_ms,
            };
            if let Some(&idx) = by_id.get(&fid) {
                // Merge richer fee/order_id/timestamp information instead of letting an earlier
                // Missing-fee duplicate suppress a later Reported-fee row on the same page!
                let existing = &mut out[idx];
                if existing.order_id.is_empty() && !candidate.order_id.is_empty() {
                    existing.order_id = candidate.order_id;
                }
                if existing.executed_ts_ms <= 0 && candidate.executed_ts_ms > 0 {
                    existing.executed_ts_ms = candidate.executed_ts_ms;
                }
                if existing.fee_status == FeeStatus::Missing && candidate.fee_status != FeeStatus::Missing {
                    existing.fee_status = candidate.fee_status;
                    existing.fee_usd = candidate.fee_usd;
                }
            } else {
                by_id.insert(fid, out.len());
                out.push(candidate);
            }
        }
        out
    }

    async fn post_account_query(&self, payload: Value) -> Result<Value> {
        let url = format!("{}/api/v1/account", self.rest_url);
        let resp = self
            .http
            .post(&url)
            .json(&payload)
            .send()
            .await
            .context("POST bulk /api/v1/account")?;
        let sc = resp.status();
        ensure!(
            sc.is_success(),
            "BULK /api/v1/account HTTP {}: refusing to treat error as empty account",
            sc.as_u16()
        );
        resp.json::<Value>()
            .await
            .context("decode BULK /api/v1/account JSON")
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
        // Use `sign_action(..., &self.account_pubkey_key)` so both single-key EOA and delegated
        // API signer keys (`BULK_ACCOUNT_PUBKEY`) sign for the master account.
        let action = Action::Order { orders: vec![item] };
        let signed = signer
            .sign_action(&action, nonce, &self.account_pubkey_key)
            .map_err(|e| anyhow!("bulk sign order failed: {e:?}"))?;
        Ok(serde_json::to_value(signed)?)
    }

    /// Parses BULK `POST /api/v1/order` response, always preserving rejection/error reason.
    pub fn parse_place_order_response(
        req: &OrderRequest,
        http_ok: bool,
        http_code: u16,
        body: &Value,
        now_ms: i64,
    ) -> OrderAck {
        if !http_ok {
            return OrderAck {
                client_order_id: req.client_order_id.clone(),
                exchange_order_id: String::new(),
                venue: Venue::Bulk,
                symbol: req.symbol.clone(),
                side: req.side,
                status: OrderStatus::Rejected,
                filled_qty: 0.0,
                avg_fill_px: 0.0,
                fee_usd: 0.0,
                fee_status: FeeStatus::ConfirmedZero,
                reason: Some(format!("http {http_code}: {body}")),
                ts_ms: now_ms,
            };
        }

        let oid = body
            .get("orderId")
            .or_else(|| body.get("oid"))
            .and_then(|v| v.as_str())
            .or_else(|| {
                body.pointer("/response/data/statuses/0")
                    .and_then(Value::as_object)
                    .and_then(|m| m.values().next())
                    .and_then(|inner| inner.get("oid").or_else(|| inner.get("orderId")))
                    .and_then(Value::as_str)
            })
            .unwrap_or("")
            .to_string();
        if oid.is_empty() {
            if body.get("status").and_then(Value::as_str) == Some("error")
                || body
                    .pointer("/response/data/statuses/0/error")
                    .is_some()
            {
                return OrderAck {
                    client_order_id: req.client_order_id.clone(),
                    exchange_order_id: String::new(),
                    venue: Venue::Bulk,
                    symbol: req.symbol.clone(),
                    side: req.side,
                    status: OrderStatus::Rejected,
                    filled_qty: 0.0,
                    avg_fill_px: 0.0,
                    fee_usd: 0.0,
                    fee_status: FeeStatus::ConfirmedZero,
                    reason: Some(format!("bulk_order_rejected: {body}")),
                    ts_ms: now_ms,
                };
            }
            return OrderAck {
                client_order_id: req.client_order_id.clone(),
                exchange_order_id: String::new(),
                venue: Venue::Bulk,
                symbol: req.symbol.clone(),
                side: req.side,
                status: OrderStatus::Unknown,
                filled_qty: 0.0,
                avg_fill_px: 0.0,
                fee_usd: 0.0,
                fee_status: FeeStatus::Missing,
                reason: Some(format!("missing_oid: {body}")),
                ts_ms: now_ms,
            };
        }

        // Aggregate across ALL entries in `/response/data/statuses` (an IOC order sweeping multiple
        // maker levels returns multiple `filled` entries in `statuses[]`).
        // Carefully separates full-aggregate summary rows from component fill rows so quantity is
        // never doubled (CL 6.19 -> 12.38 bug) AND component fees are preserved if summary omits fee.
        let statuses_arr = body
            .pointer("/response/data/statuses")
            .and_then(Value::as_array);
        let (status_tag, status_inner, filled_qty, avg_px, fee_usd, fee_status) =
            if let Some(arr) = statuses_arr.filter(|a| a.len() > 1) {
                let mut sum_qty = 0.0;
                let mut sum_notional = 0.0;
                let mut sum_fee = 0.0;
                let mut comp_any_fee_missing = false;
                let mut comp_any_fee_reported = false;
                let mut comp_count = 0usize;
                let mut full_summary: Option<(f64, f64, f64, FeeStatus, String, &Value)> = None;
                let mut last_tag = String::new();
                let mut last_inner = body;
                let mut has_resting = false;
                let mut has_cancelled = false;
                let mut has_rejected = false;
                let mut seen = std::collections::HashSet::new();
                for entry in arr {
                    let Some(obj) = entry.as_object() else {
                        continue;
                    };
                    let Some((k, v)) = obj.iter().next() else {
                        continue;
                    };
                    let tag = k.to_ascii_lowercase();
                    if matches!(tag.as_str(), "resting" | "working" | "triggered") {
                        has_resting = true;
                    } else if matches!(tag.as_str(), "cancelled" | "canceled") {
                        has_cancelled = true;
                    } else if tag.starts_with("rejected") || tag == "error" {
                        has_rejected = true;
                    }
                    let q = value_to_f64(
                        v.get("executedSize")
                            .or_else(|| v.get("totalSz"))
                            .or_else(|| v.get("filledSz"))
                            .or_else(|| v.get("filledSize"))
                            .or_else(|| v.get("amount")),
                    )
                    .map(f64::abs)
                    .unwrap_or(0.0);
                    let px = value_to_f64(
                        v.get("avgPx")
                            .or_else(|| v.get("vwap"))
                            .or_else(|| v.get("avgPrice"))
                            .or_else(|| v.get("price"))
                            .or_else(|| v.get("px")),
                    )
                    .unwrap_or(req.price);
                    let (f, f_st) = parse_fee_fields(v, &["fee", "takerFee", "makerFee"]);
                    if let Some(id) = fill_id(v) {
                        if !seen.insert(id) {
                            continue;
                        }
                    }
                    if req.qty > 0.0 && (q - req.qty).abs() <= 1e-12 {
                        let take_new = match full_summary {
                            None => true,
                            Some((_, _, _, prev_st, _, _)) => {
                                prev_st == FeeStatus::Missing && f_st != FeeStatus::Missing
                            }
                        };
                        if take_new {
                            full_summary = Some((q, px, f, f_st, tag.clone(), v));
                        }
                        last_tag = tag;
                        last_inner = v;
                        continue;
                    }
                    if q > 1e-12 {
                        comp_count += 1;
                        match f_st {
                            FeeStatus::Missing => comp_any_fee_missing = true,
                            FeeStatus::Reported => comp_any_fee_reported = true,
                            FeeStatus::ConfirmedZero => {}
                        }
                        sum_qty += q;
                        sum_notional += q * px;
                        sum_fee += f;
                    }
                    last_tag = tag;
                    last_inner = v;
                }
                let (final_qty, final_vwap, final_fee, final_fee_status, final_tag, final_inner) =
                    if let Some((fq, fpx, ffee, ffst, ftag, finner)) = full_summary {
                        // Prefer component fees ONLY if components cover 100% of `fq` with zero missing fees.
                        let components_cover_full = comp_count > 0
                            && !comp_any_fee_missing
                            && (sum_qty - fq).abs() <= 1e-6;
                        let (use_fee, use_st) = if ffst != FeeStatus::Missing {
                            (ffee, ffst)
                        } else if components_cover_full {
                            let st = if comp_any_fee_reported || sum_fee > 1e-12 {
                                FeeStatus::Reported
                            } else {
                                FeeStatus::ConfirmedZero
                            };
                            (sum_fee, st)
                        } else {
                            (0.0, FeeStatus::Missing)
                        };
                        (fq, fpx, use_fee, use_st, ftag, finner)
                    } else {
                        let vwap = if sum_qty > 1e-12 {
                            sum_notional / sum_qty
                        } else {
                            req.price
                        };
                        let clamped_qty = if req.qty > 0.0 {
                            sum_qty.min(req.qty)
                        } else {
                            sum_qty
                        };
                        let agg_tag = if clamped_qty >= req.qty - 1e-9 && req.qty > 0.0 {
                            "filled".to_string()
                        } else if has_resting {
                            "resting".to_string()
                        } else if has_cancelled {
                            "cancelled".to_string()
                        } else if has_rejected && clamped_qty <= 1e-12 {
                            "rejected".to_string()
                        } else if clamped_qty > 1e-12 {
                            "partiallyfilled".to_string()
                        } else {
                            last_tag
                        };
                        let fst = if comp_count == 0 {
                            FeeStatus::ConfirmedZero
                        } else if comp_any_fee_missing {
                            FeeStatus::Missing
                        } else if comp_any_fee_reported || sum_fee > 1e-12 {
                            FeeStatus::Reported
                        } else {
                            FeeStatus::ConfirmedZero
                        };
                        (clamped_qty, vwap, sum_fee, fst, agg_tag, last_inner)
                    };
                (final_tag, final_inner, final_qty, final_vwap, final_fee, final_fee_status)
            } else {
                let status_obj = body
                    .pointer("/response/data/statuses/0")
                    .and_then(Value::as_object);
                let (tag, inner) = status_obj
                    .and_then(|m| m.iter().next())
                    .map(|(k, v)| (k.to_ascii_lowercase(), v))
                    .unwrap_or_else(|| (String::new(), body));
                let fq = value_to_f64(
                    inner
                        .get("executedSize")
                        .or_else(|| inner.get("totalSz"))
                        .or_else(|| inner.get("filledSz"))
                        .or_else(|| inner.get("filledSize"))
                        .or_else(|| inner.get("amount"))
                        .or_else(|| body.get("executedSize"))
                        .or_else(|| body.get("filledSize")),
                )
                .map(f64::abs)
                .map(|q| if req.qty > 0.0 { q.min(req.qty) } else { q })
                .unwrap_or(0.0);
                let px = value_to_f64(
                    inner
                        .get("avgPx")
                        .or_else(|| inner.get("vwap"))
                        .or_else(|| inner.get("avgPrice"))
                        .or_else(|| inner.get("price"))
                        .or_else(|| body.get("avgPrice")),
                )
                .unwrap_or(req.price);
                let (fee, mut fst) = parse_fee_fields(inner, &["fee", "takerFee", "makerFee"]);
                let (fee, fst) = if fst == FeeStatus::Missing {
                    let (bf, bfst) = parse_fee_fields(body, &["fee", "takerFee", "makerFee"]);
                    if bfst != FeeStatus::Missing {
                        (bf, bfst)
                    } else {
                        if fq <= 1e-12 {
                            fst = FeeStatus::ConfirmedZero;
                        }
                        (fee, fst)
                    }
                } else {
                    (fee, fst)
                };
                (tag, inner, fq, px, fee, fst)
            };

        let is_fully_filled = req.qty > 0.0 && filled_qty >= req.qty - 1e-9;
        let status = match status_tag.as_str() {
            "filled" => {
                if filled_qty > 1e-12 {
                    OrderStatus::Filled
                } else {
                    OrderStatus::Unknown
                }
            }
            "partiallyfilled" => {
                if is_fully_filled {
                    OrderStatus::Filled
                } else {
                    OrderStatus::PartiallyFilled
                }
            }
            "cancelled" | "canceled" => OrderStatus::Cancelled,
            s if s.starts_with("rejected") || s == "error" => OrderStatus::Rejected,
            "resting" | "working" | "triggered" => {
                if is_fully_filled {
                    OrderStatus::Filled
                } else if filled_qty > 1e-12 {
                    OrderStatus::PartiallyFilled
                } else {
                    OrderStatus::Resting
                }
            }
            _ => {
                if filled_qty >= req.qty * 0.999 {
                    OrderStatus::Filled
                } else if filled_qty > 0.0 {
                    OrderStatus::PartiallyFilled
                } else if req.order_type == OrderType::Ioc {
                    OrderStatus::Cancelled
                } else {
                    OrderStatus::Resting
                }
            }
        };

        let reason = if matches!(
            status,
            OrderStatus::Rejected | OrderStatus::Unknown | OrderStatus::Cancelled
        ) {
            let detail = status_inner
                .get("reason")
                .or_else(|| status_inner.get("message"))
                .or_else(|| body.get("message"))
                .and_then(Value::as_str);
            Some(match (status_tag.is_empty(), detail) {
                (false, Some(d)) => format!("{status_tag}: {d}"),
                (false, None) => format!("{status_tag}: {status_inner}"),
                (true, Some(d)) => d.to_string(),
                (true, None) => format!("{body}"),
            })
        } else {
            None
        };

        OrderAck {
            client_order_id: req.client_order_id.clone(),
            exchange_order_id: oid,
            venue: Venue::Bulk,
            symbol: req.symbol.clone(),
            side: req.side,
            status,
            filled_qty,
            avg_fill_px: avg_px,
            fee_usd,
            fee_status,
            reason,
            ts_ms: now_ms,
        }
    }
    /// Parses BULK `POST /api/v1/order` cancel response.
    /// On BULK, cancelling a partially-filled resting order returns `statuses[0] = {"partiallyFilled": {totalSz, avgPx, oid}}`
    /// and immediately removes the resting remainder from the book (subsequent cancels return `cancelOneRejected: order not found`).
    /// NEVER confirms cancel on `not found` or missing `statuses[0]`!
    pub fn parse_cancel_order_response(http_ok: bool, http_code: u16, body: &Value) -> CancelAck {
        let top_ok = http_ok
            && body.get("error").is_none()
            && body
                .get("status")
                .and_then(Value::as_str)
                .map(|s| s == "ok")
                .unwrap_or(true);
        let status_entry = body
            .pointer("/response/data/statuses/0")
            .and_then(Value::as_object)
            .and_then(|m| m.iter().next());
        let (status_tag, status_inner) = match status_entry {
            Some((k, v)) => (Some(k.to_ascii_lowercase()), v),
            None => (None, body),
        };
        let (ok, terminal_status) = if !top_ok {
            (false, None)
        } else {
            match status_tag.as_deref() {
                Some("cancelled" | "canceled") => (true, Some(OrderStatus::Cancelled)),
                Some("partiallyfilled" | "partially_filled") => {
                    (true, Some(OrderStatus::Cancelled))
                }
                Some("filled") => (true, Some(OrderStatus::Filled)),
                Some(_) => (false, None),
                // Missing status entry (e.g. empty statuses[] or plain message="order not found")
                // MUST NEVER be treated as a confirmed cancellation!
                None => (false, None),
            }
        };
        let cum_filled_qty = value_to_f64(
            status_inner
                .get("executedSize")
                .or_else(|| status_inner.get("totalSz"))
                .or_else(|| status_inner.get("filledSz"))
                .or_else(|| status_inner.get("filledSize"))
                .or_else(|| body.get("executedSize"))
                .or_else(|| body.get("filledSize")),
        )
        .map(f64::abs);
        let avg_fill_px = value_to_f64(
            status_inner
                .get("avgPx")
                .or_else(|| status_inner.get("vwap"))
                .or_else(|| status_inner.get("avgPrice"))
                .or_else(|| body.get("avgPrice"))
                .or_else(|| body.get("vwap"))
                .or_else(|| body.get("avgPx")),
        );
        let (cum_fee_val, fee_status) = parse_fee_fields(status_inner, &["fee", "takerFee", "makerFee"]);
        let (cum_fee_val, fee_status) = if fee_status == FeeStatus::Missing {
            parse_fee_fields(body, &["fee", "takerFee", "makerFee"])
        } else {
            (cum_fee_val, fee_status)
        };
        let cum_fee_usd = (fee_status != FeeStatus::Missing).then_some(cum_fee_val);
        // A fill racing cancellation must be looked up before detaching the maker.
        let ok = ok && match status_tag.as_deref() {
            Some("filled" | "partiallyfilled" | "partially_filled") =>
                cum_filled_qty.is_some_and(|q| q > 0.0 && q.is_finite()),
            _ => true,
        };
        CancelAck {
            confirmed_cancelled: ok,
            terminal_status,
            cum_filled_qty,
            avg_fill_px,
            cum_fee_usd,
            fee_status,
            reason: if ok {
                None
            } else {
                Some(format!("bulk_cancel_failed http={} body={}", http_code, body))
            },
        }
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
                    fee_status: FeeStatus::Missing,
                    reason: Some(format!("transport_error: {e}")),
                    ts_ms: now_ms,
                });
            }
        };
        let status_code = resp.status();
        let body: Value = resp.json().await.unwrap_or(Value::Null);
        let ack = Self::parse_place_order_response(
            req,
            status_code.is_success(),
            status_code.as_u16(),
            &body,
            now_ms,
        );
        if ack.status == OrderStatus::Rejected || ack.status == OrderStatus::Unknown {
            warn!(
                venue = "bulk",
                symbol = %req.symbol,
                raw_symbol = %req.raw_symbol,
                side = ?req.side,
                order_type = ?req.order_type,
                qty = req.qty,
                price = req.price,
                status = ?ack.status,
                reason = ack.reason.as_deref().unwrap_or(""),
                "BULK order not accepted"
            );
        }
        Ok(ack)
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
            let action = Action::Order { orders: vec![item] };
            let signed = signer
                .sign_action(&action, nonce, &self.account_pubkey_key)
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
        Ok(Self::parse_cancel_order_response(
            sc.is_success(),
            sc.as_u16(),
            &body,
        ))
    }

    async fn query_order(&self, req: &OrderQuery) -> Result<OrderAck> {
        let now_ms = chrono::Utc::now().timestamp_millis();
        // 1. Check live open orders via POST /api/v1/account (type: "fullAccount")
        if let Ok(full_raw) = self
            .post_account_query(json!({
                "type": "fullAccount",
                "user": self.account_pubkey,
            }))
            .await
        {
            if let Some(ack) = Self::parse_order_from_full_account(req, &full_raw, now_ms) {
                return Ok(ack);
            }
        }

        // 2. Check terminal order history via POST /api/v1/account (type: "orderHistory")
        if let Ok(hist_raw) = self
            .post_account_query(json!({
                "type": "orderHistory",
                "user": self.account_pubkey,
                "limit": 100,
            }))
            .await
        {
            if let Some(mut ack) = Self::parse_order_from_history(req, &hist_raw, now_ms) {
                // BULK orderHistory often omits fee; enrich from fills when filled_qty > 0 and fee is Missing.
                if ack.filled_qty > 1e-12 && ack.fee_status == FeeStatus::Missing {
                    if let Ok(fills_raw) = self
                        .post_account_query(json!({
                            "type": "fills",
                            "user": self.account_pubkey,
                            "limit": 100,
                        }))
                        .await
                    {
                        if let Some(fack) = Self::parse_order_from_fills(req, &fills_raw, now_ms) {
                            if fack.fee_status != FeeStatus::Missing
                                && (fack.filled_qty - ack.filled_qty).abs() <= 1e-6
                            {
                                ack.fee_usd = fack.fee_usd;
                                ack.fee_status = fack.fee_status;
                            }
                        }
                    }
                }
                return Ok(ack);
            }
        }

        // 3. Fallback to fills aggregation via POST /api/v1/account (type: "fills")
        if let Ok(fills_raw) = self
            .post_account_query(json!({
                "type": "fills",
                "user": self.account_pubkey,
                "limit": 100,
            }))
            .await
        {
            if let Some(ack) = Self::parse_order_from_fills(req, &fills_raw, now_ms) {
                return Ok(ack);
            }
        }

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
            fee_status: FeeStatus::Missing,
            reason: Some("bulk_order_not_found_in_open_history_or_fills".into()),
            ts_ms: now_ms,
        })
    }

    async fn funding_history(&self, since_ms: i64) -> Result<Vec<super::funding::Payment>> {
        let rows = self.post_account_query(json!({"type":"fundingHistory","user":self.account_pubkey})).await?;
        super::funding::parse(Venue::Bulk, &rows, since_ms)
    }

    async fn execution_fills_history(&self, since_ms: i64) -> Result<Vec<ExecutionFill>> {
        Self::fetch_execution_fills_pages(&self.http, &self.rest_url, &self.account_pubkey, since_ms, 25).await
    }

    async fn query_account_snapshot(&self) -> Result<VenueSnapshot> {
        let raw = self
            .post_account_query(json!({
                "type": "fullAccount",
                "user": self.account_pubkey,
            }))
            .await?;
        Self::parse_full_account_snapshot(&raw)
    }
}

impl BulkExecutor {
    /// Paginates BULK `/api/v1/account` (`type: "fills"`) up to `max_pages` without silent truncation:
    /// - Merges duplicate `fill_id`s across pages (upgrading `Missing -> Reported/ConfirmedZero`).
    /// - Fails loudly on missing cursor, repeated cursor loop, or exceeding `max_pages` while
    ///   still inside `[since_ms - 300_000, now]` so the caller retains its watermark and alerts!
    pub async fn fetch_execution_fills_pages(
        http: &Client,
        rest_url: &str,
        account_pubkey: &str,
        since_ms: i64,
        max_pages: usize,
    ) -> Result<Vec<ExecutionFill>> {
        let now_ms = chrono::Utc::now().timestamp_millis();
        let cutoff_ms = since_ms.saturating_sub(300_000);
        let mut cursor: Option<String> = None;
        let mut seen_cursors = std::collections::HashSet::new();
        let mut by_id: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
        let mut out: Vec<ExecutionFill> = Vec::new();
        let url = format!("{}/api/v1/account", rest_url.trim_end_matches('/'));

        for _ in 0..max_pages {
            let mut req = json!({
                "type": "fills",
                "user": account_pubkey,
                "limit": 100,
            });
            if let Some(ref c) = cursor {
                req["cursor"] = Value::String(c.clone());
            }
            let resp = http
                .post(&url)
                .json(&req)
                .send()
                .await
                .context("POST bulk /api/v1/account fills")?;
            let sc = resp.status();
            ensure!(
                sc.is_success(),
                "BULK /api/v1/account fills HTTP {}",
                sc.as_u16()
            );
            let raw: Value = resp.json().await.context("decode BULK fills JSON")?;
            let page_fills = Self::parse_execution_fills(&raw, None, now_ms);
            let mut oldest_ts: Option<i64> = None;
            for f in page_fills {
                if f.executed_ts_ms > 0 {
                    oldest_ts = Some(oldest_ts.map_or(f.executed_ts_ms, |m| m.min(f.executed_ts_ms)));
                }
                if f.executed_ts_ms == 0 || f.executed_ts_ms >= since_ms {
                    if let Some(&idx) = by_id.get(&f.fill_id) {
                        let existing = &mut out[idx];
                        if existing.order_id.is_empty() && !f.order_id.is_empty() {
                            existing.order_id = f.order_id;
                        }
                        if existing.executed_ts_ms <= 0 && f.executed_ts_ms > 0 {
                            existing.executed_ts_ms = f.executed_ts_ms;
                        }
                        if existing.fee_status == FeeStatus::Missing && f.fee_status != FeeStatus::Missing {
                            existing.fee_status = f.fee_status;
                            existing.fee_usd = f.fee_usd;
                        }
                    } else {
                        by_id.insert(f.fill_id.clone(), out.len());
                        out.push(f);
                    }
                }
            }
            let has_more = raw
                .pointer("/page/hasMore")
                .or_else(|| raw.get("hasMore"))
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let reached_cutoff = oldest_ts.is_some_and(|t| t <= cutoff_ms);
            if !has_more || reached_cutoff {
                return Ok(out);
            }
            let next_cursor = raw
                .pointer("/page/nextCursor")
                .or_else(|| raw.get("nextCursor"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .ok_or_else(|| anyhow!("BULK fills pagination truncated: hasMore=true but missing nextCursor"))?;
            if !seen_cursors.insert(next_cursor.clone()) {
                return Err(anyhow!(
                    "BULK fills pagination cursor loop detected (cursor={next_cursor})"
                ));
            }
            cursor = Some(next_cursor);
        }
        Err(anyhow!(
            "BULK fills pagination exceeded max_pages={max_pages} before reaching cutoff_ms={cutoff_ms}"
        ))
    }
}

fn value_to_f64(v: Option<&Value>) -> Option<f64> {
    let v = v?;
    v.as_f64()
        .or_else(|| v.as_i64().map(|n| n as f64))
        .or_else(|| v.as_str().and_then(|s| s.trim().parse::<f64>().ok()))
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

    #[test]
    fn test_bulk_parse_full_account_snapshot_and_orders() {
        let raw = json!([{
            "fullAccount": {
                "kind": "MasterEOA",
                "margin": { "totalMargin": 500.0 },
                "positions": [
                    { "symbol": "BTC-USD", "size": -0.05, "price": 95000.0 },
                    { "symbol": "XAU-USD", "size": 1.25, "price": 2650.0 },
                    { "symbol": "ETH-USD", "size": 0.0, "price": 0.0 }
                ],
                "openOrders": [
                    {
                        "symbol": "BTC-USD",
                        "orderId": "oid_open_1",
                        "price": 95100.0,
                        "originalSize": -0.1,
                        "size": -0.06,
                        "filledSize": 0.04
                    }
                ]
            }
        }]);
        let snap = BulkExecutor::parse_full_account_snapshot(&raw).unwrap();
        assert_eq!(snap.venue, Some(Venue::Bulk));
        assert!((snap.positions["BTC"] - (-0.05)).abs() < 1e-12);
        assert!((snap.positions["GOLD"] - 1.25).abs() < 1e-12);
        assert!(!snap.positions.contains_key("ETH"));
        assert_eq!(snap.open_order_ids, vec!["oid_open_1"]);

        // Reject malformed payload without openOrders/positions arrays
        assert!(BulkExecutor::parse_full_account_snapshot(&json!({"error": "bad"})).is_err());

        let q = OrderQuery {
            venue: Venue::Bulk,
            symbol: "BTC".into(),
            raw_symbol: "BTC-USD".into(),
            market_id: "BTC-USD".into(),
            client_order_id: "c1".into(),
            exchange_order_id: "oid_open_1".into(),
            expected_qty: 0.1,
        };
        let ack = BulkExecutor::parse_order_from_full_account(&q, &raw, 1000).unwrap();
        assert_eq!(ack.status, OrderStatus::PartiallyFilled);
        assert_eq!(ack.side, Side::Sell);
        assert!((ack.filled_qty - 0.04).abs() < 1e-12);

        let hist = json!({
            "data": [{
                "orderId": "oid_done_2",
                "symbol": "BTC-USD",
                "isBuy": true,
                "status": "filled",
                "filledSize": 0.05,
                "avgPrice": 94950.5,
                "fee": 0.12
            }],
            "page": { "hasMore": false }
        });
        let q2 = OrderQuery {
            exchange_order_id: "oid_done_2".into(),
            ..q.clone()
        };
        let ack2 = BulkExecutor::parse_order_from_history(&q2, &hist, 2000).unwrap();
        assert_eq!(ack2.status, OrderStatus::Filled);
        assert_eq!(ack2.side, Side::Buy);
        assert!((ack2.filled_qty - 0.05).abs() < 1e-12);
        assert!((ack2.avg_fill_px - 94950.5).abs() < 1e-9);
        assert!((ack2.fee_usd - 0.12).abs() < 1e-9);
    }

    #[test]
    fn test_bulk_place_order_rejection_preserves_reason() {
        let req = OrderRequest {
            client_order_id: "c_rej".into(),
            venue: Venue::Bulk,
            symbol: "MON".into(),
            raw_symbol: "MON-USD".into(),
            market_id: "MON-USD".into(),
            side: Side::Sell,
            order_type: OrderType::Ioc,
            price: 1.0,
            qty: 500.0,
            reduce_only: false,
            tick_size: 0.0001,
            step_size: 0.1,
        };
        let body = json!({
            "status": "ok",
            "response": {
                "type": "order",
                "data": {
                    "statuses": [{
                        "rejectedRiskLimit": {
                            "oid": "oid_rej_1",
                            "reason": "insufficient margin"
                        }
                    }]
                }
            }
        });
        let ack = BulkExecutor::parse_place_order_response(&req, true, 200, &body, 3000);
        assert_eq!(ack.status, OrderStatus::Rejected);
        assert_eq!(ack.exchange_order_id, "oid_rej_1");
        let reason = ack.reason.expect("rejection reason must never be empty");
        assert!(reason.contains("rejectedrisklimit"));
        assert!(reason.contains("insufficient margin"));

        // BULK `working` / `partiallyFilled` with filledSz == req.qty must normalize to Filled
        let full_working = json!({
            "status": "ok",
            "response": {
                "type": "order",
                "data": {
                    "statuses": [{
                        "working": {
                            "oid": "oid_full_1",
                            "filledSz": 500.0,
                            "remainingSz": 0.0,
                            "vwap": 0.995
                        }
                    }]
                }
            }
        });
        let ack_full = BulkExecutor::parse_place_order_response(&req, true, 200, &full_working, 3001);
        assert_eq!(ack_full.status, OrderStatus::Filled);
        assert!((ack_full.filled_qty - 500.0).abs() < 1e-9);
    }

    #[test]
    fn test_bulk_real_crcl_order_history_fills_multifill_and_margin_parsing() {
        // 1. Real CRCL orderHistory payload uses `executedSize` + `side: "sell"` + `vwap`
        let hist = json!({
            "data": [{
                "orderId": "EnyqpZYFVuMAbCc9p7ZW9RBsN7WGRH6vR2HYBt8iRKeR",
                "symbol": "CRCL-USD",
                "side": "sell",
                "orderType": "limit",
                "tif": "postOnly",
                "price": 47.502,
                "vwap": 47.502,
                "originalSize": 10.527,
                "executedSize": 10.527,
                "status": "filled"
            }]
        });
        let q = OrderQuery {
            venue: Venue::Bulk,
            symbol: "CRCL".into(),
            raw_symbol: "CRCL-USD".into(),
            market_id: "CRCL-USD".into(),
            client_order_id: "arb5-801f84b4-mk-b7ee05ba".into(),
            exchange_order_id: "EnyqpZYFVuMAbCc9p7ZW9RBsN7WGRH6vR2HYBt8iRKeR".into(),
            expected_qty: 10.527,
        };
        let ack = BulkExecutor::parse_order_from_history(&q, &hist, 4000).unwrap();
        assert_eq!(ack.status, OrderStatus::Filled);
        assert_eq!(ack.side, Side::Sell);
        assert!((ack.filled_qty - 10.527).abs() < 1e-9);
        assert!((ack.avg_fill_px - 47.502).abs() < 1e-9);

        // 2. Defensive guard: status="filled" with missing/0 executedSize must return None (fall through to fills)
        let bad_hist = json!({
            "data": [{
                "orderId": "EnyqpZYFVuMAbCc9p7ZW9RBsN7WGRH6vR2HYBt8iRKeR",
                "symbol": "CRCL-USD",
                "side": "sell",
                "status": "filled"
            }]
        });
        assert!(
            BulkExecutor::parse_order_from_history(&q, &bad_hist, 4001).is_none(),
            "must never return Filled with 0.0 filled_qty"
        );

        // 3. Real CRCL fills payload uses `orderIdMaker` / `orderIdTaker` + `amount` + `makerFee`/`takerFee`
        let fills = json!({
            "data": [
                {
                    "orderIdMaker": "EnyqpZYFVuMAbCc9p7ZW9RBsN7WGRH6vR2HYBt8iRKeR",
                    "orderIdTaker": "ELbcJ3dXh8oEtPp7KH9N2JgNLfNV8tHPtN7WUZ6mnt6f",
                    "isBuy": false,
                    "symbol": "CRCL-USD",
                    "amount": 1e-08,
                    "price": 47.502,
                    "makerFee": 0.0,
                    "takerFee": 0.0,
                    "fee": 0.0
                },
                {
                    "orderIdMaker": "EnyqpZYFVuMAbCc9p7ZW9RBsN7WGRH6vR2HYBt8iRKeR",
                    "orderIdTaker": "A4gXNYgy7Q1Vv17ZDxLfaUAQYKQUTU8eJHrt8bzS3wi2",
                    "isBuy": false,
                    "symbol": "CRCL-USD",
                    "amount": 10.52699999,
                    "price": 47.502,
                    "makerFee": 0.0,
                    "takerFee": -0.075008,
                    "fee": 0.0
                }
            ]
        });
        let fack = BulkExecutor::parse_order_from_fills(&q, &fills, 4002).unwrap();
        assert_eq!(fack.status, OrderStatus::Filled);
        assert!((fack.filled_qty - 10.527).abs() < 1e-9);
        assert!((fack.avg_fill_px - 47.502).abs() < 1e-9);
        assert!((fack.fee_usd - 0.0).abs() < 1e-9);

        // Taker match picks up abs(takerFee)
        let q_taker = OrderQuery {
            exchange_order_id: "A4gXNYgy7Q1Vv17ZDxLfaUAQYKQUTU8eJHrt8bzS3wi2".into(),
            expected_qty: 10.52699999,
            ..q.clone()
        };
        let missing = json!({"response":{"data":{"statuses":[{"filled":{"oid":"a"}}]}}});
        assert!(!BulkExecutor::parse_cancel_order_response(true, 200, &missing).confirmed_cancelled);
        let mut duplicate = fills["data"][1].clone();
        duplicate["slot"] = json!(123);
        duplicate["sequence"] = json!(37);
        let repeated = json!({"data": [duplicate, duplicate]});
        let one = BulkExecutor::parse_order_from_fills(&q_taker, &repeated, 4003).unwrap();
        assert!((one.fee_usd - 0.075008).abs() < 1e-9);
        assert!((one.filled_qty - q_taker.expected_qty).abs() < 1e-9);
        let tack = BulkExecutor::parse_order_from_fills(&q_taker, &fills, 4003).unwrap();
        assert!((tack.filled_qty - 10.52699999).abs() < 1e-9);
        assert!((tack.fee_usd - 0.075008).abs() < 1e-9);

        // 4. Multi-fill IOC response aggregates all `statuses[]` entries
        let ioc_req = OrderRequest {
            client_order_id: "c_close".into(),
            venue: Venue::Bulk,
            symbol: "CRCL".into(),
            raw_symbol: "CRCL-USD".into(),
            market_id: "CRCL-USD".into(),
            side: Side::Buy,
            order_type: OrderType::Ioc,
            price: 47.60,
            qty: 3.59488228,
            reduce_only: true,
            tick_size: 0.001,
            step_size: 0.001,
        };
        let multi_fill_body = json!({
            "status": "ok",
            "response": {
                "type": "order",
                "data": {
                    "statuses": [
                        { "filled": { "oid": "oid1", "totalSz": 3.44240551, "avgPx": 47.53 } },
                        { "filled": { "oid": "oid2", "totalSz": 0.15247677, "avgPx": 47.54 } }
                    ]
                }
            }
        });
        let mack = BulkExecutor::parse_place_order_response(&ioc_req, true, 200, &multi_fill_body, 4004);
        assert_eq!(mack.status, OrderStatus::Filled);
        assert!((mack.filled_qty - 3.59488228).abs() < 1e-9);

        // 5. Real BULK fullAccount.margin uses `totalMargin` and `availableMargin`
        let snap_raw = json!([{
            "fullAccount": {
                "margin": {
                    "totalMargin": 519.683875,
                    "availableMargin": 519.683875,
                    "marginUsed": 0.0
                },
                "positions": [],
                "openOrders": []
            }
        }]);
        let snap = BulkExecutor::parse_full_account_snapshot(&snap_raw).unwrap();
        assert!((snap.equity_usd.unwrap() - 519.683875).abs() < 1e-9);
        assert!((snap.available_margin_usd.unwrap() - 519.683875).abs() < 1e-9);

        // 6. Real ANT cancel response returning `statuses[0].partiallyFilled` MUST confirm cancel + extract fill
        let cancel_partial_body = json!({
            "status": "ok",
            "response": {
                "type": "order",
                "data": {
                    "statuses": [{
                        "partiallyFilled": {
                            "avgPx": 157.522,
                            "oid": "F5gLB7M3kZKHsAcYeWd1tQvzsHcbzpEzQd9FnczrMTmJ",
                            "totalSz": 1.37928289
                        }
                    }]
                }
            }
        });
        let cack = BulkExecutor::parse_cancel_order_response(true, 200, &cancel_partial_body);
        assert!(cack.confirmed_cancelled, "partiallyFilled cancel response removes resting remainder");
        assert_eq!(cack.terminal_status, Some(OrderStatus::Cancelled));
        assert!((cack.cum_filled_qty.unwrap() - 1.37928289).abs() < 1e-9);
        assert!((cack.avg_fill_px.unwrap() - 157.522).abs() < 1e-9);

        // 7. `orderHistory` status="partiallyFilled" MUST resolve as terminal Cancelled (never infinite poll)
        let hist_partial = json!({
            "data": [{
                "orderId": "F5gLB7M3kZKHsAcYeWd1tQvzsHcbzpEzQd9FnczrMTmJ",
                "symbol": "ANT-USD",
                "side": "buy",
                "vwap": 157.522,
                "originalSize": 1.6,
                "executedSize": 1.37928289,
                "status": "partiallyFilled"
            }]
        });
        let q_ant = OrderQuery {
            exchange_order_id: "F5gLB7M3kZKHsAcYeWd1tQvzsHcbzpEzQd9FnczrMTmJ".into(),
            symbol: "ANT".into(),
            raw_symbol: "ANT-USD".into(),
            market_id: "ANT-USD".into(),
            expected_qty: 1.6,
            ..q.clone()
        };
        let hack = BulkExecutor::parse_order_from_history(&q_ant, &hist_partial, 4005).unwrap();
        assert_eq!(hack.status, OrderStatus::Cancelled);
        assert!((hack.filled_qty - 1.37928289).abs() < 1e-9);

        // 8. Duplicate summary entries in multi-fill IOC `statuses[]` MUST clamp filled_qty <= req.qty
        let cl_close_req = OrderRequest {
            qty: 6.19,
            price: 81.187,
            ..ioc_req
        };
        let dup_fill_body = json!({
            "status": "ok",
            "response": {
                "type": "order",
                "data": {
                    "statuses": [
                        { "filled": { "oid": "oid_a", "totalSz": 6.19, "avgPx": 81.047 } },
                        { "filled": { "oid": "oid_b", "totalSz": 6.19, "avgPx": 81.047 } }
                    ]
                }
            }
        });
        let dack = BulkExecutor::parse_place_order_response(&cl_close_req, true, 200, &dup_fill_body, 4006);
        assert_eq!(dack.status, OrderStatus::Filled);
        assert!((dack.filled_qty - 6.19).abs() < 1e-9, "filled_qty must be clamped to req.qty (6.19), got {}", dack.filled_qty);
    }
}
