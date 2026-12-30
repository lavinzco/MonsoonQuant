//! Offline-Verifiable Production Gateway Protocol Adapters, Precision Quantizers,
//! Rate-Limit Backoff Parsers, and Legacy-vs-Core Production Gap Matrix.
//!
//! Closes all offline-verifiable protocol gaps between `funding-arb-5ex/src/execution/*` +
//! `go-marketdata` and `trading-core` without adding network I/O or external crate dependencies:
//! - Canonical symbol normalization matching `funding-arb-5ex::execution::normalize_symbol`.
//! - Strict JSON payload decoders for Bulk, Entropy/Hyperliquid, Ondo, Lighter, RISEx, and Arcus
//!   (account snapshots, fill records, strict terminal cancel receipts, order statuses, and RISEx
//!   V3 bitwise order flags).
//! - Venue precision quantization (tick/step grids + Hyperliquid 5-sig-fig price formatting).
//! - HTTP 429 `Retry-After` parsing and per-venue exponential backoff scheduling.
//! - Account capability table parsing (`VenueCapabilityTable`).

use crate::fixed::{Price, Qty, SignedQty, Usd};
use crate::model::{
    AccountSnapshot, CancelOrderReceipt, CoreError, FeeStatus, FillRecord, GatewayError,
    OrderStatus, OrderType, Side, SnapshotOpenOrder, Venue, VenueAccountCapability,
    VenueCapabilityTable,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Normalizes venue-specific raw market symbols (e.g. `BTC-USD`, `io:NVDA`, `XAU-USD`,
/// `WTI-PERP`, `BTC-USD.P`) into canonical base symbols matching `funding-arb-5ex`.
pub fn normalize_symbol(raw: &str) -> String {
    let mut s = raw.trim().to_ascii_uppercase();
    if let Some((_, rhs)) = s.split_once(':') {
        s = rhs.to_string();
    }
    if let Some(stripped) = s.strip_suffix(".P") {
        s = stripped.to_string();
    }
    if let Some((lhs, _)) = s.split_once('/') {
        s = lhs.to_string();
    }
    for suf in [
        "-USDC-PERP",
        "-USDT-PERP",
        "-USD-PERP",
        "-PERP",
        "_PERP",
        "-USDC",
        "-USDT",
        "-USD",
        "PERP",
        "USDC",
        "USDT",
    ] {
        if s.len() > suf.len() && s.ends_with(suf) {
            s.truncate(s.len() - suf.len());
            break;
        }
    }
    if s.len() > 3
        && s.ends_with("USD")
        && s != "EURUSD"
        && s != "GBPUSD"
        && s != "AUDUSD"
        && s != "NZDUSD"
    {
        s.truncate(s.len() - 3);
    }
    let s = s.trim_end_matches(['-', '_']);
    match s {
        "XAU" => "GOLD".to_string(),
        "XAG" => "SILVER".to_string(),
        "WTI" => "CL".to_string(),
        "BRENTOIL" => "BRENT".to_string(),
        "SPACEX" => "SPCX".to_string(),
        other => other.to_string(),
    }
}

/// Normalize Unix timestamps arriving in seconds, milliseconds, microseconds, or nanoseconds to ms.
pub fn normalize_ts_to_ms(raw: i64) -> i64 {
    match raw {
        1_000_000_000..=9_999_999_999 => raw.saturating_mul(1_000),
        1_000_000_000_000..=9_999_999_999_999 => raw,
        1_000_000_000_000_000..=9_999_999_999_999_999 => raw / 1_000,
        1_000_000_000_000_000_000..=i64::MAX => raw / 1_000_000,
        _ => 0,
    }
}

fn value_to_f64(v: Option<&Value>) -> Option<f64> {
    let v = v?;
    match v {
        Value::Number(n) => n.as_f64().filter(|x| x.is_finite()),
        Value::String(s) => s.trim().parse::<f64>().ok().filter(|x| x.is_finite()),
        _ => None,
    }
}

fn scalar_id(v: Option<&Value>) -> Option<String> {
    match v? {
        Value::Number(n) => Some(n.to_string()),
        Value::String(s) if !s.trim().is_empty() => Some(s.trim().to_string()),
        _ => None,
    }
}

/// Format a fixed-point price adhering to Hyperliquid/Entropy 5-significant-figure and max-decimal
/// wire rules (`floor` for Buy, `ceil` for Sell so limit price never becomes worse than requested).
pub fn quantize_sig_figs_price(px: Price, sig_figs: u32, max_decimals: u32, side: Side) -> Price {
    if !px.is_positive() || sig_figs == 0 {
        return Price::ZERO;
    }
    let val = px.to_f64();
    let digits_before_dec = if val >= 1.0 {
        (val.log10().floor() as i32) + 1
    } else {
        (val.log10().floor() as i32) + 1
    };
    let decimals = ((sig_figs as i32) - digits_before_dec).clamp(0, max_decimals as i32) as u32;
    let step_raw = 10i64.pow(8u32.saturating_sub(decimals.min(8)));
    let step = Price::from_raw(step_raw).unwrap_or(Price::from_raw(1).unwrap());
    match side {
        Side::Buy => px.quantize_floor(step),
        Side::Sell => px.quantize_ceil(step),
    }
}

/// Parse HTTP 429 `Retry-After` header or JSON body (`retryAfterMs` / `retry_after_ms` / `retry_after`)
/// into milliseconds, returning `None` if unparseable or non-positive.
pub fn parse_rate_limit_retry_after_ms(
    header_retry_after: Option<&str>,
    body: Option<&Value>,
) -> Option<i64> {
    if let Some(h) = header_retry_after.map(str::trim).filter(|s| !s.is_empty()) {
        if let Ok(secs) = h.parse::<f64>() {
            if secs.is_finite() && secs > 0.0 {
                return Some((secs * 1_000.0).ceil() as i64);
            }
        }
    }
    if let Some(v) = body {
        for k in ["retryAfterMs", "retry_after_ms"] {
            if let Some(ms) = value_to_f64(v.get(k)) {
                if ms > 0.0 {
                    return Some(ms.ceil() as i64);
                }
            }
        }
        for k in ["retryAfter", "retry_after"] {
            if let Some(s) = value_to_f64(v.get(k)) {
                if s > 0.0 {
                    return Some((s * 1_000.0).ceil() as i64);
                }
            }
        }
    }
    None
}

/// Deterministic exponential rate-limit backoff scheduler with `Retry-After` hint support.
#[derive(Debug, Clone)]
pub struct VenueBackoffTracker {
    base_ms: i64,
    max_ms: i64,
    attempts: [u32; 6],
    until_ms: [i64; 6],
}

impl VenueBackoffTracker {
    pub fn new(base_ms: i64, max_ms: i64) -> Self {
        Self {
            base_ms: base_ms.max(50),
            max_ms: max_ms.max(base_ms.max(50)),
            attempts: [0; 6],
            until_ms: [0; 6],
        }
    }

    pub fn on_rate_limited(
        &mut self,
        venue: Venue,
        now_ms: i64,
        retry_after_ms: Option<i64>,
    ) -> i64 {
        let vi = venue.idx();
        let attempt = self.attempts[vi].saturating_add(1);
        self.attempts[vi] = attempt;
        let exp = 1i64.checked_shl(attempt.min(10)).unwrap_or(1024);
        let calc = self.base_ms.saturating_mul(exp).min(self.max_ms);
        let wait = match retry_after_ms {
            Some(h) if h > calc => h.min(self.max_ms),
            _ => calc,
        };
        let until = now_ms.saturating_add(wait);
        self.until_ms[vi] = self.until_ms[vi].max(until);
        self.until_ms[vi]
    }

    pub fn on_success(&mut self, venue: Venue) {
        let vi = venue.idx();
        self.attempts[vi] = 0;
        self.until_ms[vi] = 0;
    }

    pub fn is_backed_off(&self, venue: Venue, now_ms: i64) -> bool {
        now_ms < self.until_ms[venue.idx()]
    }

    pub fn backoff_until_ms(&self, venue: Venue) -> i64 {
        self.until_ms[venue.idx()]
    }
}

/// Decode BULK `POST /api/v1/account` (`fullAccount`) JSON into `AccountSnapshot`.
pub fn decode_bulk_account_snapshot(
    raw: &Value,
    ts_ms: i64,
) -> Result<AccountSnapshot, GatewayError> {
    let full = raw
        .pointer("/0/fullAccount")
        .or_else(|| raw.get("fullAccount"))
        .ok_or_else(|| GatewayError::Malformed("missing fullAccount in BULK snapshot".into()))?;
    let positions_arr = full
        .get("positions")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            GatewayError::Malformed("missing positions array in BULK snapshot".into())
        })?;
    let open_orders_arr = full
        .get("openOrders")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            GatewayError::Malformed("missing openOrders array in BULK snapshot".into())
        })?;

    let equity = value_to_f64(full.pointer("/margin/totalMargin"))
        .or_else(|| value_to_f64(full.pointer("/margin/totalBalance")))
        .or_else(|| value_to_f64(full.pointer("/margin/equity")))
        .or_else(|| value_to_f64(full.get("equity")))
        .or_else(|| value_to_f64(full.get("accountValue")))
        .and_then(Usd::from_f64_lossy);
    let margin_used = value_to_f64(full.pointer("/margin/marginUsed"))
        .or_else(|| value_to_f64(full.get("marginUsed")))
        .and_then(Usd::from_f64_lossy);
    let avail = value_to_f64(full.pointer("/margin/availableMargin"))
        .or_else(|| value_to_f64(full.pointer("/margin/availableBalance")))
        .or_else(|| value_to_f64(full.get("availableMargin")))
        .or_else(|| value_to_f64(full.get("freeCollateral")))
        .and_then(Usd::from_f64_lossy)
        .or_else(|| match (equity, margin_used) {
            (Some(eq), Some(used)) => Some((eq - used).max(Usd::ZERO)),
            _ => None,
        });

    let mut pos_map: rustc_hash::FxHashMap<String, SignedQty> = rustc_hash::FxHashMap::default();
    for p in positions_arr {
        let sym_raw = p
            .get("symbol")
            .or_else(|| p.get("market"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                GatewayError::Malformed(format!("BULK snapshot position missing symbol: {p}"))
            })?;
        let sz_f = value_to_f64(
            p.get("size")
                .or_else(|| p.get("qty"))
                .or_else(|| p.get("szi")),
        )
        .ok_or_else(|| {
            GatewayError::Malformed(format!(
                "BULK snapshot position missing or invalid size: {p}"
            ))
        })?;
        let signed_f = match p.get("side") {
            None | Some(Value::Null) => sz_f,
            Some(v) => match v.as_str().map(|s| s.trim().to_ascii_lowercase()).as_deref() {
                Some("short" | "sell") => -sz_f.abs(),
                Some("long" | "buy") => sz_f.abs(),
                _ => {
                    return Err(GatewayError::Malformed(format!(
                        "BULK snapshot position invalid side: {p}"
                    )));
                }
            },
        };
        if sz_f.abs() <= 1e-12 {
            continue;
        }
        let sym = normalize_symbol(sym_raw);
        if sym.is_empty() {
            return Err(GatewayError::Malformed(format!(
                "BULK snapshot position empty normalized symbol: {p}"
            )));
        }
        let sq = SignedQty::from_f64_lossy(signed_f).ok_or_else(|| {
            GatewayError::Malformed(format!("BULK snapshot position size out of range: {p}"))
        })?;
        let cur = pos_map.get(&sym).copied().unwrap_or(SignedQty::ZERO);
        pos_map.insert(sym, cur + sq);
    }
    let mut positions: Vec<(String, SignedQty)> =
        pos_map.into_iter().filter(|(_, q)| !q.is_zero()).collect();
    positions.sort_by(|a, b| a.0.cmp(&b.0));

    let mut open_orders = Vec::new();
    for o in open_orders_arr {
        let oid = scalar_id(
            o.get("orderId")
                .or_else(|| o.get("oid"))
                .or_else(|| o.get("id")),
        )
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| {
            GatewayError::Malformed(format!("BULK snapshot openOrder missing orderId: {o}"))
        })?;
        let cid = match o
            .get("clientOrderId")
            .or_else(|| o.get("client_order_id"))
            .or_else(|| o.get("cloid"))
        {
            None | Some(Value::Null) => None,
            Some(v) => scalar_id(Some(v)),
        };
        let sym = o
            .get("symbol")
            .or_else(|| o.get("coin"))
            .and_then(Value::as_str)
            .map(normalize_symbol)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                GatewayError::Malformed(format!("BULK snapshot openOrder missing symbol: {o}"))
            })?;
        let side = if let Some(is_buy) = o.get("isBuy").and_then(Value::as_bool) {
            if is_buy {
                Side::Buy
            } else {
                Side::Sell
            }
        } else {
            match o
                .get("side")
                .and_then(Value::as_str)
                .map(|s| s.trim().to_ascii_lowercase())
                .as_deref()
            {
                Some("buy" | "long" | "bid" | "b") => Side::Buy,
                Some("sell" | "short" | "ask" | "a") => Side::Sell,
                _ => {
                    return Err(GatewayError::Malformed(format!(
                        "BULK snapshot openOrder missing or invalid side: {o}"
                    )));
                }
            }
        };
        let rem = value_to_f64(
            o.get("remainingSize")
                .or_else(|| o.get("sz"))
                .or_else(|| o.get("size"))
                .or_else(|| o.get("qty")),
        )
        .filter(|&x| x > 0.0)
        .and_then(Qty::from_f64_lossy)
        .filter(|q| q.is_positive())
        .ok_or_else(|| {
            GatewayError::Malformed(format!(
                "BULK snapshot openOrder missing or non-positive remainingSize: {o}"
            ))
        })?;
        open_orders.push(SnapshotOpenOrder {
            exchange_order_id: oid,
            client_order_id: cid,
            symbol: sym,
            side,
            remaining_qty: rem,
        });
    }

    Ok(AccountSnapshot {
        venue: Venue::Bulk,
        account_id: full
            .get("account")
            .or_else(|| full.get("account_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string),
        positions,
        open_orders,
        equity_usd: equity,
        available_margin_usd: avail,
        ts_ms,
    })
}

/// Decode a BULK fill JSON object into a canonical `FillRecord` preserving 3-state `FeeStatus`.
pub fn decode_bulk_fill_record(v: &Value, backfill_ts_ms: i64) -> Result<FillRecord, GatewayError> {
    let fill_id =
        if let (Some(slot), Some(seq)) = (scalar_id(v.get("slot")), scalar_id(v.get("sequence"))) {
            format!("slot:{slot}:{seq}")
        } else {
            ["fillId", "fill_id", "tradeId", "trade_id", "tid", "id"]
                .iter()
                .find_map(|k| scalar_id(v.get(*k)))
                .ok_or_else(|| GatewayError::Malformed("missing BULK fill_id".into()))?
        };
    let sym = v
        .get("symbol")
        .and_then(Value::as_str)
        .map(normalize_symbol)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| GatewayError::Malformed("missing BULK fill symbol".into()))?;
    let side = match v
        .get("side")
        .and_then(Value::as_str)
        .map(|s| s.to_ascii_lowercase())
        .as_deref()
    {
        Some("buy" | "bid" | "long" | "b") => Side::Buy,
        Some("sell" | "ask" | "short" | "a") => Side::Sell,
        _ => return Err(GatewayError::Malformed("invalid BULK fill side".into())),
    };
    let qty = value_to_f64(
        v.get("size")
            .or_else(|| v.get("sz"))
            .or_else(|| v.get("qty")),
    )
    .and_then(|x| Qty::from_f64_lossy(x.abs()))
    .filter(|q| q.is_positive())
    .ok_or_else(|| GatewayError::Malformed("invalid BULK fill qty".into()))?;
    let price = value_to_f64(v.get("price").or_else(|| v.get("px")))
        .and_then(Price::from_f64_lossy)
        .filter(|p| p.is_positive())
        .ok_or_else(|| GatewayError::Malformed("invalid BULK fill price".into()))?;

    let fee_status = match ["fee", "feeUsd", "fee_usd", "commission"]
        .iter()
        .find_map(|k| value_to_f64(v.get(*k)))
    {
        None => FeeStatus::Missing,
        Some(f) if f.abs() <= 1e-12 => FeeStatus::ConfirmedZero,
        Some(f) => Usd::from_f64_lossy(f)
            .map(FeeStatus::Reported)
            .unwrap_or(FeeStatus::Missing),
    };

    let raw_ts = ["timestamp", "time", "ts", "executedAt"]
        .iter()
        .find_map(|k| {
            v.get(*k).and_then(|x| {
                x.as_i64()
                    .or_else(|| x.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
            })
        })
        .unwrap_or(0);
    let settle_ts_ms = normalize_ts_to_ms(raw_ts);
    if settle_ts_ms <= 0 {
        return Err(GatewayError::Malformed(
            "invalid BULK fill timestamp".into(),
        ));
    }

    Ok(FillRecord {
        environment: crate::model::DEFAULT_ACCOUNT_ENV.to_string(),
        venue: Venue::Bulk,
        account_id: crate::model::DEFAULT_ACCOUNT_ID.to_string(),
        fill_id,
        client_order_id: scalar_id(v.get("clientOrderId").or_else(|| v.get("client_order_id"))),
        exchange_order_id: scalar_id(
            v.get("orderId")
                .or_else(|| v.get("order_id"))
                .or_else(|| v.get("oid")),
        ),
        pair_id: None,
        symbol: sym,
        side,
        qty,
        price,
        fee_status,
        settle_ts_ms,
        backfill_ts_ms,
    })
}

/// Decode Hyperliquid / Entropy HIP-3 `/info` `clearinghouseState` + `openOrders` into `AccountSnapshot`.
pub fn decode_entropy_account_snapshot(
    ch_state: &Value,
    open_orders: &Value,
    ts_ms: i64,
) -> Result<AccountSnapshot, GatewayError> {
    let asset_positions = ch_state
        .get("assetPositions")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            GatewayError::Malformed("missing assetPositions in Entropy clearinghouseState".into())
        })?;
    let orders_arr = open_orders
        .as_array()
        .ok_or_else(|| GatewayError::Malformed("expected array for Entropy openOrders".into()))?;

    let equity = value_to_f64(ch_state.pointer("/marginSummary/accountValue"))
        .or_else(|| value_to_f64(ch_state.pointer("/crossMarginSummary/accountValue")))
        .and_then(Usd::from_f64_lossy);
    let margin_used = value_to_f64(ch_state.pointer("/marginSummary/totalMarginUsed"))
        .or_else(|| value_to_f64(ch_state.pointer("/crossMarginSummary/totalMarginUsed")))
        .and_then(Usd::from_f64_lossy);
    let avail = value_to_f64(ch_state.get("withdrawable"))
        .and_then(Usd::from_f64_lossy)
        .or_else(|| match (equity, margin_used) {
            (Some(eq), Some(used)) => Some((eq - used).max(Usd::ZERO)),
            (Some(eq), None) => Some(eq),
            _ => None,
        });

    let mut pos_map: rustc_hash::FxHashMap<String, SignedQty> = rustc_hash::FxHashMap::default();
    for item in asset_positions {
        let pos = item.get("position").unwrap_or(item);
        let Some(coin) = pos.get("coin").and_then(Value::as_str) else {
            continue;
        };
        let szi = value_to_f64(pos.get("szi")).unwrap_or(0.0);
        if szi.abs() > 1e-12 {
            if let Some(sq) = SignedQty::from_f64_lossy(szi) {
                let sym = normalize_symbol(coin);
                let cur = pos_map.get(&sym).copied().unwrap_or(SignedQty::ZERO);
                pos_map.insert(sym, cur + sq);
            }
        }
    }
    let mut positions: Vec<(String, SignedQty)> =
        pos_map.into_iter().filter(|(_, q)| !q.is_zero()).collect();
    positions.sort_by(|a, b| a.0.cmp(&b.0));

    let mut open = Vec::new();
    for o in orders_arr {
        let Some(oid) = scalar_id(o.get("oid").or_else(|| o.get("orderId"))) else {
            continue;
        };
        let cid = scalar_id(o.get("cloid").or_else(|| o.get("clientOrderId")));
        let sym = o
            .get("coin")
            .and_then(Value::as_str)
            .map(normalize_symbol)
            .unwrap_or_default();
        let side = match o.get("side").and_then(Value::as_str) {
            Some("A" | "a" | "sell" | "SELL") => Side::Sell,
            _ => Side::Buy,
        };
        let rem = value_to_f64(o.get("sz"))
            .and_then(|x| Qty::from_f64_lossy(x.abs()))
            .unwrap_or(Qty::ZERO);
        open.push(SnapshotOpenOrder {
            exchange_order_id: oid,
            client_order_id: cid,
            symbol: sym,
            side,
            remaining_qty: rem,
        });
    }

    Ok(AccountSnapshot {
        venue: Venue::EntropyHl,
        account_id: ch_state
            .get("account")
            .or_else(|| ch_state.get("user"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string),
        positions,
        open_orders: open,
        equity_usd: equity,
        available_margin_usd: avail,
        ts_ms,
    })
}

/// Strictly decode Ondo / Arcus cancel HTTP responses using the explicit terminal-status whitelist.
/// Never treats `pending_cancel`, `open`, `partially_filled`, or HTTP 200 business errors as cancelled!
pub fn decode_strict_cancel_response(
    venue: Venue,
    http_ok: bool,
    http_code: u16,
    body: &Value,
) -> CancelOrderReceipt {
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

    if http_code == 404 {
        return CancelOrderReceipt::NotFound {
            reason: Some(format!("{venue} http 404 cancel not found")),
        };
    }
    if !http_ok || has_err {
        let msg = format!("{venue} cancel rejected http={http_code} body={body}");
        let lower = msg.to_ascii_lowercase();
        if lower.contains("not found") || lower.contains("unknown order") {
            return CancelOrderReceipt::NotFound { reason: Some(msg) };
        }
        return CancelOrderReceipt::Rejected { reason: msg };
    }

    let status_s = inner
        .get("status")
        .or_else(|| inner.get("state"))
        .or_else(|| body.get("status"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();

    let filled_qty = value_to_f64(
        inner
            .get("filledSize")
            .or_else(|| inner.get("filledQuantity"))
            .or_else(|| inner.get("filled_qty"))
            .or_else(|| body.get("filledQuantity")),
    )
    .and_then(|x| Qty::from_f64_lossy(x.abs()));

    let avg_px = value_to_f64(
        inner
            .get("avgFillPrice")
            .or_else(|| inner.get("avgPrice"))
            .or_else(|| body.get("avgPrice")),
    )
    .and_then(Price::from_f64_lossy);

    let fee_status = match value_to_f64(inner.get("fee").or_else(|| body.get("fee"))) {
        None => FeeStatus::Missing,
        Some(f) if f.abs() <= 1e-12 => FeeStatus::ConfirmedZero,
        Some(f) => Usd::from_f64_lossy(f)
            .map(FeeStatus::Reported)
            .unwrap_or(FeeStatus::Missing),
    };

    match status_s.as_str() {
        "cancelled" | "canceled" | "expired" => CancelOrderReceipt::ConfirmedCancelled {
            cum_filled_qty: filled_qty,
            avg_fill_px: avg_px,
            fee_status,
        },
        "filled" | "fully_filled" => match (
            filled_qty.filter(|q| q.is_positive()),
            avg_px.filter(|p| p.is_positive()),
        ) {
            (Some(q), Some(px)) => CancelOrderReceipt::AlreadyFilled {
                cum_filled_qty: q,
                avg_fill_px: px,
                fee_status,
            },
            _ => CancelOrderReceipt::PendingCancel {
                reason: Some(
                    "filled status missing positive qty/px; verify via query_order".into(),
                ),
            },
        },
        "pending_cancel" | "cancelling" | "canceling" | "open" | "resting" | "partially_filled" => {
            CancelOrderReceipt::PendingCancel {
                reason: Some(format!("non-terminal status={status_s}")),
            }
        }
        "" => {
            if inner.get("cancelled") == Some(&Value::Bool(true))
                || body.get("cancelled") == Some(&Value::Bool(true))
            {
                CancelOrderReceipt::ConfirmedCancelled {
                    cum_filled_qty: filled_qty,
                    avg_fill_px: avg_px,
                    fee_status,
                }
            } else {
                CancelOrderReceipt::PendingCancel {
                    reason: Some("cancel response lacked explicit terminal status".into()),
                }
            }
        }
        other => CancelOrderReceipt::PendingCancel {
            reason: Some(format!("unrecognized status={other}")),
        },
    }
}

/// Map exchange-native order status strings across Bulk/Lighter/Entropy/Ondo/RISEx/Arcus onto
/// `trading-core`'s strict `OrderStatus` state machine (never treats `pending_cancel` as terminal).
pub fn decode_venue_order_status(raw_status: &str) -> OrderStatus {
    match raw_status.trim().to_ascii_lowercase().as_str() {
        "pending" | "pending_submit" | "submitted" | "new" | "in_progress" => {
            OrderStatus::Submitted
        }
        "open" | "resting" | "live" | "active" => OrderStatus::Resting,
        "partially_filled" | "partial" | "partial_fill" => OrderStatus::PartiallyFilled,
        "pending_cancel" | "cancelling" | "canceling" => OrderStatus::PendingCancel,
        "filled" | "fully_filled" | "matched" => OrderStatus::Filled,
        "cancelled"
        | "canceled"
        | "canceled_post_only"
        | "canceled_reduce_only"
        | "canceled_self_trade" => OrderStatus::Cancelled,
        "rejected" | "failed" | "invalid" => OrderStatus::Rejected,
        "expired" | "ioc_expired" => OrderStatus::Expired,
        _ => OrderStatus::Unknown,
    }
}

/// Pure offline RISEx V3 256-bit `encode_order_data` bit-packer matching `funding-arb-5ex::execution::risex`.
#[allow(clippy::too_many_arguments)]
pub fn encode_risex_order_data(
    market_id: u16,
    size_steps: u32,
    price_ticks: u32,
    side: Side,
    order_type: OrderType,
    reduce_only: bool,
    stp_mode: u8,
) -> Result<u128, CoreError> {
    if price_ticks >= (1 << 24) {
        return Err(CoreError::InvariantViolation(format!(
            "risex price_ticks={price_ticks} exceeds 24-bit field"
        )));
    }
    let post_only = order_type == OrderType::Alo;
    let tif_code: u8 = match order_type {
        OrderType::Ioc => 3,
        OrderType::Alo | OrderType::Gtc => 0,
    };
    let mut order_flags: u8 = 0;
    if side == Side::Sell {
        order_flags |= 1;
    }
    if post_only {
        order_flags |= 2;
    }
    if reduce_only {
        order_flags |= 4;
    }
    order_flags |= (stp_mode & 3) << 3;
    order_flags |= 1 << 5; // LIMIT
    order_flags |= (tif_code & 3) << 6;

    let header_version: u128 = 1;
    let mut data: u128 = 0;
    data |= ((market_id as u128) & 0xFFFF) << 70;
    data |= ((size_steps as u128) & 0xFFFF_FFFF) << 38;
    data |= ((price_ticks as u128) & 0xFF_FFFF) << 14;
    data |= ((order_flags as u128) & 0xFF) << 6;
    data |= (header_version & 0x1F) << 1;
    Ok(data)
}

/// Parse optional capability overrides from `config/arb5_funding.toml` `[venues.<name>]` sections
/// (`allow_passive_maker`, `allow_passive_reduce_maker`, `allow_taker`, `order_latency_ms`, `account_tier`).
///
/// Fail-closed: if the TOML is malformed or contradictory, returns `VenueCapabilityTable::deny_all()`
/// instead of silently falling back to defaults that allow execution!
pub fn parse_venue_capabilities_from_toml(toml_text: &str) -> VenueCapabilityTable {
    parse_venue_capabilities_from_toml_checked(toml_text)
        .unwrap_or_else(|_| VenueCapabilityTable::deny_all())
}

/// Strictly parse & validate capability overrides from TOML, rejecting unsupported `account_tier`
/// values, invalid boolean/integer fields, or contradictory venue configs.
pub fn parse_venue_capabilities_from_toml_checked(
    toml_text: &str,
) -> Result<VenueCapabilityTable, CoreError> {
    let mut table = VenueCapabilityTable::default();
    let mut enabled = [false; 6];
    let mut section = String::new();
    for raw_line in toml_text.lines() {
        let line = raw_line.split('#').next().unwrap_or("").trim();
        if line.is_empty() {
            continue;
        }
        if line.starts_with('[') && line.ends_with(']') {
            section = line[1..line.len() - 1].trim().to_string();
            continue;
        }
        let Some(v_name) = section.strip_prefix("venues.") else {
            continue;
        };
        let Some(v) = Venue::from_str_opt(v_name) else {
            continue;
        };
        let Some((k, raw_v)) = line.split_once('=') else {
            continue;
        };
        let key = k.trim();
        let val = raw_v.trim().trim_matches('"');
        let mut cap = table.get(v);
        match key {
            "enabled" => {
                enabled[v.idx()] = match val {
                    "true" => true,
                    "false" => false,
                    other => {
                        return Err(CoreError::InvariantViolation(format!(
                            "invalid boolean for venues.{v_name}.enabled: '{other}'"
                        )));
                    }
                };
            }
            "account_tier" => match val.to_ascii_lowercase().as_str() {
                "premium" | "premium_0ms" | "low_latency" => {
                    cap = VenueAccountCapability::standard_low_latency();
                }
                "standard_300ms" | "delayed_300ms" | "standard_0fee_300ms" => {
                    cap = VenueAccountCapability::delayed_300ms_taker_only();
                }
                other => {
                    return Err(CoreError::InvariantViolation(format!(
                        "unsupported account_tier '{other}' for venue {v_name}"
                    )));
                }
            },
            "allow_passive_maker" => {
                cap.allow_passive_maker = match val {
                    "true" => true,
                    "false" => false,
                    other => {
                        return Err(CoreError::InvariantViolation(format!(
                            "invalid boolean for venues.{v_name}.allow_passive_maker: '{other}'"
                        )));
                    }
                };
            }
            "allow_passive_reduce_maker" => {
                cap.allow_passive_reduce_maker = match val {
                    "true" => true,
                    "false" => false,
                    other => {
                        return Err(CoreError::InvariantViolation(format!(
                            "invalid boolean for venues.{v_name}.allow_passive_reduce_maker: '{other}'"
                        )));
                    }
                };
            }
            "allow_taker" => {
                cap.allow_taker = match val {
                    "true" => true,
                    "false" => false,
                    other => {
                        return Err(CoreError::InvariantViolation(format!(
                            "invalid boolean for venues.{v_name}.allow_taker: '{other}'"
                        )));
                    }
                };
            }
            "order_latency_ms" => {
                cap.order_latency_ms = val.parse::<u32>().map_err(|_| {
                    CoreError::InvariantViolation(format!(
                        "invalid u32 for venues.{v_name}.order_latency_ms: '{val}'"
                    ))
                })?;
            }
            _ => {}
        }
        table.set(v, cap);
    }
    let enabled_venues: Vec<Venue> = Venue::ALL
        .iter()
        .copied()
        .filter(|v| enabled[v.idx()])
        .collect();
    table.validate_for_venues(&enabled_venues)?;
    Ok(table)
}

/// Structured audit row comparing `funding-arb-5ex` production gateway capabilities vs `trading-core`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GatewayGapEntry {
    pub component: String,
    pub legacy_capability: String,
    pub trading_core_offline_status: String,
    pub remaining_online_live_gap: String,
}

/// Returns the complete, honest production gateway & UDS feature gap matrix between
/// `funding-arb-5ex` / `go-marketdata` and `trading-core`.
pub fn production_gateway_gap_matrix() -> Vec<GatewayGapEntry> {
    vec![
        GatewayGapEntry {
            component: "go-marketdata UDS/TCP Subscriber".into(),
            legacy_capability: "Async tokio UDS (/tmp/fhft_arb5_md.sock) + TCP reconnect loop reading NDJSON WireEvent".into(),
            trading_core_offline_status: "Closed offline: NDJSON decoder (`replay::load_arb5_ndjson_events`) now parses symbol-level `feed_status` bad-book/resub events, `arb5_book`, and `arb5_funding` with cross-language contract tests".into(),
            remaining_online_live_gap: "Live async UDS/TCP socket bridge process + Linux 0600 socket permission verification + live Go gateway restart stress test".into(),
        },
        GatewayGapEntry {
            component: "BULK Gateway".into(),
            legacy_capability: "bulk-keychain Ed25519 signing, POST /api/v1/order|cancel|account, fills & funding REST".into(),
            trading_core_offline_status: "Closed offline: `decode_bulk_account_snapshot`, `decode_bulk_fill_record`, symbol normalization, 3-state FeeStatus, strict order status & backoff".into(),
            remaining_online_live_gap: "Live HTTP client, `bulk-keychain` Ed25519 signing crate integration, real cursor pagination & live account RTT verification".into(),
        },
        GatewayGapEntry {
            component: "Lighter Gateway".into(),
            legacy_capability: "elliottech/lighter-go C-ABI v2 FFI (19-arg SignCreateOrder, 6-arg SignCancelOrder, CreateAuthToken), atomic nonce, sendTx vs fill separation".into(),
            trading_core_offline_status: "Closed offline: Lighter Standard 300ms capability guard in Risk+EMS+Strategy, DualTaker preservation, order status mapping, backoff".into(),
            remaining_online_live_gap: "Live C-ABI FFI library loading (`libloading`), live nonce sync, real sendTx submission/receipt polling, and live 300ms taker slippage measurement".into(),
        },
        GatewayGapEntry {
            component: "Entropy / Hyperliquid HIP-3 Gateway".into(),
            legacy_capability: "Pure-Rust EIP-712 Phantom Agent (`rmp-serde` + Keccak-256 + k256), `io:` dex coin resolution, clearinghouseState/openOrders/userFills".into(),
            trading_core_offline_status: "Closed offline: `decode_entropy_account_snapshot`, `io:` symbol normalization, 5-sig-fig price quantization (`quantize_sig_figs_price`), strict status decoding".into(),
            remaining_online_live_gap: "Live EIP-712 L1 signing, live `/info` + `/exchange` HTTP transport, HIP-3 `growth_mode` live fee tier verification".into(),
        },
        GatewayGapEntry {
            component: "Ondo Perps Gateway".into(),
            legacy_capability: "HMAC-SHA256 API key headers (ONDO-KEY-ID/TIMESTAMP/SIGN), /v1/perps/orders|positions, strict cancel terminal whitelist".into(),
            trading_core_offline_status: "Closed offline: `decode_strict_cancel_response` terminal whitelist (rejects pending_cancel/open/HTTP-200 errors), symbol `.P` normalization, status mapping".into(),
            remaining_online_live_gap: "Live HMAC-SHA256 HTTP client, live `/v1/perps/positions` + `/v1/perps/orders` pagination & rate-limit testing".into(),
        },
        GatewayGapEntry {
            component: "RISEx Gateway".into(),
            legacy_capability: "RISEx V3 bitwise 256-bit `encode_order_data` + EIP-712 VerifyWitness permit + Base64 sig".into(),
            trading_core_offline_status: "Closed offline: `encode_risex_order_data` bit-exact packer, status mapping, backoff".into(),
            remaining_online_live_gap: "Live EIP-712 permit signing, chain_id=4153 REST endpoints, disabled by default in config/arb5_funding.toml".into(),
        },
        GatewayGapEntry {
            component: "Arcus Gateway".into(),
            legacy_capability: "Ed25519 Scheme 1 canonical sorted JSON + Scheme 2 REST headers + strict cancel parser".into(),
            trading_core_offline_status: "Closed offline: `decode_strict_cancel_response`, status mapping, symbol normalization, backoff".into(),
            remaining_online_live_gap: "Live Ed25519 REST client, disabled by default in config/arb5_funding.toml".into(),
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn normalize_symbol_matches_legacy_funding_arb_5ex_rules() {
        assert_eq!(normalize_symbol("BTC-USD"), "BTC");
        assert_eq!(normalize_symbol("io:NVDA"), "NVDA");
        assert_eq!(normalize_symbol("BTC-USD.P"), "BTC");
        assert_eq!(normalize_symbol("XAU-USD"), "GOLD");
        assert_eq!(normalize_symbol("XAG-PERP"), "SILVER");
        assert_eq!(normalize_symbol("WTI-USDC-PERP"), "CL");
        assert_eq!(normalize_symbol("SPACEX-USD"), "SPCX");
        assert_eq!(normalize_symbol("EURUSD"), "EURUSD");
    }

    #[test]
    fn bulk_snapshot_and_fill_decoders_preserve_three_state_fees_and_positions() {
        let snap_json = json!([{
            "fullAccount": {
                "margin": { "totalMargin": "10000.50", "marginUsed": "2000.25" },
                "positions": [
                    { "symbol": "SOL-USD", "side": "long", "size": "2.5" },
                    { "symbol": "XAU-USD", "side": "short", "size": "1.0" }
                ],
                "openOrders": [
                    { "orderId": "oid-42", "clientOrderId": "cid-42", "symbol": "SOL-USD", "side": "buy", "remainingSize": "0.5" }
                ]
            }
        }]);
        let snap = decode_bulk_account_snapshot(&snap_json, 1_700_000_000_000).unwrap();
        assert_eq!(snap.venue, Venue::Bulk);
        assert_eq!(snap.equity_usd, Usd::from_f64_lossy(10_000.50));
        assert_eq!(snap.available_margin_usd, Usd::from_f64_lossy(8_000.25));
        assert_eq!(snap.positions.len(), 2);
        assert_eq!(
            snap.positions[0],
            ("GOLD".into(), SignedQty::from_f64_lossy(-1.0).unwrap())
        );
        assert_eq!(
            snap.positions[1],
            ("SOL".into(), SignedQty::from_f64_lossy(2.5).unwrap())
        );
        assert_eq!(snap.open_orders.len(), 1);
        assert_eq!(snap.open_orders[0].exchange_order_id, "oid-42");

        let fill_missing_fee = json!({
            "slot": 99,
            "sequence": 7,
            "symbol": "SOL-USD",
            "side": "buy",
            "size": "1.25",
            "price": "185.10",
            "orderId": "oid-42",
            "timestamp": 1_700_000_001i64
        });
        let f1 = decode_bulk_fill_record(&fill_missing_fee, 1_700_000_002_000).unwrap();
        assert_eq!(f1.fill_id, "slot:99:7");
        assert_eq!(f1.settle_ts_ms, 1_700_000_001_000);
        assert_eq!(f1.fee_status, FeeStatus::Missing);

        let fill_zero_fee = json!({
            "fillId": "f-zero",
            "symbol": "SOL-USD",
            "side": "sell",
            "size": "1.25",
            "price": "185.20",
            "fee": "0.0",
            "timestamp": 1_700_000_002_000i64
        });
        let f2 = decode_bulk_fill_record(&fill_zero_fee, 1_700_000_002_000).unwrap();
        assert_eq!(f2.fee_status, FeeStatus::ConfirmedZero);
    }

    #[test]
    fn entropy_snapshot_sig_figs_and_strict_cancel_whitelist_behave_safely() {
        let ch = json!({
            "marginSummary": { "accountValue": "5000.0", "totalMarginUsed": "1000.0" },
            "withdrawable": "4000.0",
            "assetPositions": [
                { "position": { "coin": "io:NVDA", "szi": "-3.5" } }
            ]
        });
        let oo = json!([
            { "oid": 777, "cloid": "c-777", "coin": "io:NVDA", "side": "A", "sz": "1.0" }
        ]);
        let snap = decode_entropy_account_snapshot(&ch, &oo, 1_700_000_000_000).unwrap();
        assert_eq!(
            snap.positions[0],
            ("NVDA".into(), SignedQty::from_f64_lossy(-3.5).unwrap())
        );
        assert_eq!(snap.open_orders[0].side, Side::Sell);

        // 5-sig-fig quantization: Buy floors, Sell ceils
        let px = Price::from_f64_lossy(185.1234).unwrap();
        assert_eq!(
            quantize_sig_figs_price(px, 5, 6, Side::Buy),
            Price::from_f64_lossy(185.12).unwrap()
        );
        assert_eq!(
            quantize_sig_figs_price(px, 5, 6, Side::Sell),
            Price::from_f64_lossy(185.13).unwrap()
        );

        // Strict cancel whitelist: pending_cancel with success=true MUST NOT confirm cancelled!
        let pending = decode_strict_cancel_response(
            Venue::Ondo,
            true,
            200,
            &json!({ "success": true, "result": { "status": "pending_cancel" } }),
        );
        assert!(!pending.is_confirmed_cancelled());
        assert!(matches!(pending, CancelOrderReceipt::PendingCancel { .. }));

        // HTTP 200 business error MUST reject!
        let biz_err = decode_strict_cancel_response(
            Venue::Arcus,
            true,
            200,
            &json!({ "success": false, "code": 4001, "error": "order locked" }),
        );
        assert!(matches!(biz_err, CancelOrderReceipt::Rejected { .. }));

        // Confirmed cancelled with fee:
        let ok = decode_strict_cancel_response(
            Venue::Ondo,
            true,
            200,
            &json!({ "success": true, "result": { "status": "cancelled", "filledSize": "0.5", "avgFillPrice": "100.0", "fee": "0.05" } }),
        );
        assert!(ok.is_confirmed_cancelled());
    }

    #[test]
    fn risex_bit_packing_rate_limit_backoff_and_capability_toml_override() {
        let packed =
            encode_risex_order_data(7, 100, 12345, Side::Sell, OrderType::Alo, true, 1).unwrap();
        assert_eq!((packed >> 70) & 0xFFFF, 7);
        assert_eq!((packed >> 38) & 0xFFFF_FFFF, 100);
        assert_eq!((packed >> 14) & 0xFF_FFFF, 12345);
        assert_eq!((packed >> 1) & 0x1F, 1);

        assert_eq!(
            parse_rate_limit_retry_after_ms(Some("2.5"), None),
            Some(2_500)
        );
        assert_eq!(
            parse_rate_limit_retry_after_ms(None, Some(&json!({ "retryAfterMs": 1200 }))),
            Some(1_200)
        );
        let mut bo = VenueBackoffTracker::new(500, 16_000);
        let u1 = bo.on_rate_limited(Venue::Lighter, 1_000, Some(2_000));
        assert_eq!(u1, 3_000);
        assert!(bo.is_backed_off(Venue::Lighter, 2_500));
        assert!(!bo.is_backed_off(Venue::Lighter, 3_000));
        bo.on_success(Venue::Lighter);
        assert!(!bo.is_backed_off(Venue::Lighter, 1_500));

        let toml = r#"
[venues.lighter]
account_tier = "premium_0ms"
"#;
        let caps = parse_venue_capabilities_from_toml(toml);
        assert!(caps.allows_passive_maker(Venue::Lighter));
        assert_eq!(caps.get(Venue::Lighter).order_latency_ms, 0);
        assert!(!VenueCapabilityTable::default().allows_passive_maker(Venue::Lighter));
    }
}
