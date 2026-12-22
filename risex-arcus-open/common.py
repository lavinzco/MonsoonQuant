"""Shared data structures, exact Decimal grid math, and JSONL telemetry for risex↔arcus US Open prototype."""
from __future__ import annotations

import json
import math
import time
from dataclasses import asdict, dataclass, field
from decimal import Decimal, ROUND_CEILING, ROUND_DOWN, ROUND_FLOOR
from pathlib import Path
from typing import Any


DEFAULT_SYMBOLS: tuple[str, ...] = (
    "CRCL",
    "MU",
    "NVDA",
    "TSLA",
    "MSTR",
    "AAPL",
    "MSFT",
    "META",
)


def now_ns() -> int:
    return time.time_ns()


def now_ms() -> int:
    return time.time_ns() // 1_000_000


def dec_str(d: Decimal) -> str:
    """Format Decimal without scientific notation or trailing zeros."""
    s = format(d.normalize(), "f")
    if "." in s:
        s = s.rstrip("0").rstrip(".")
    return s or "0"


def floor_to_step(value: Decimal, step: Decimal) -> Decimal:
    if step <= 0:
        raise ValueError(f"step must be positive, got {step}")
    if value <= 0:
        return Decimal("0")
    units = (value / step).to_integral_value(rounding=ROUND_FLOOR)
    return (units * step).normalize()


def ceil_to_step(value: Decimal, step: Decimal) -> Decimal:
    if step <= 0:
        raise ValueError(f"step must be positive, got {step}")
    if value <= 0:
        return Decimal("0")
    units = (value / step).to_integral_value(rounding=ROUND_CEILING)
    return (units * step).normalize()


def scale_exact(value: Decimal, unit: Decimal) -> int:
    """Exact integer multiple check: value / unit, matching arcus_sign.rs."""
    if unit <= 0:
        raise ValueError(f"unit must be positive: {unit}")
    if value <= 0:
        raise ValueError(f"value must be positive: {value}")
    ratio = value / unit
    if ratio != ratio.to_integral_value(rounding=ROUND_DOWN):
        raise ValueError(f"value {value} is not an exact multiple of {unit}")
    scaled = int(ratio)
    if (Decimal(scaled) * unit).normalize() != value.normalize():
        raise ValueError(f"value {value} failed round-trip check for unit {unit}")
    return scaled


@dataclass(frozen=True)
class MarketSpec:
    venue: str
    symbol: str
    market_id: int
    display_name: str
    tick_size: Decimal
    step_size: Decimal
    min_order_size: Decimal
    min_order_notional: Decimal = Decimal("0")


@dataclass(frozen=True)
class BookTop:
    venue: str
    symbol: str
    bid: float
    bid_sz: float
    ask: float
    ask_sz: float
    local_ts_ns: int
    exch_ts_ns: int = 0
    mono_ts_ns: int = 0
    book_version: int = 0
    bids: tuple[tuple[float, float], ...] = ()
    asks: tuple[tuple[float, float], ...] = ()

    @property
    def valid(self) -> bool:
        return (
            math.isfinite(self.bid)
            and math.isfinite(self.ask)
            and self.bid > 0.0
            and self.ask > 0.0
            and self.ask >= self.bid
        )

    @property
    def mid(self) -> float:
        return 0.5 * (self.bid + self.ask)

    @property
    def spread_bps(self) -> float:
        m = self.mid
        return ((self.ask - self.bid) / m * 10_000.0) if m > 0 else 9999.0


def evaluate_depth_vwap(
    book: BookTop,
    side: str,
    qty: Decimal,
    limit_px: Decimal,
) -> tuple[float | None, float, bool]:
    """
    Evaluate executable VWAP and covered quantity within limit_px.
    - When multi-level depth is available, walks levels within limit_px.
    - When only L1 is available and L1 size is positive, does NOT assume remaining qty fills at L1.
    Returns (vwap_or_none, covered_qty, sufficient).
    """
    target = float(qty)
    lim = float(limit_px)
    if target <= 0 or lim <= 0 or not book.valid:
        return None, 0.0, False
    is_buy = side.upper() == "BUY"
    levels = book.asks if is_buy else book.bids
    if levels:
        rem = target
        cost = 0.0
        filled = 0.0
        for px, sz in levels:
            if px <= 0 or sz <= 0:
                continue
            if (is_buy and px > lim) or (not is_buy and px < lim):
                break
            take = min(rem, sz)
            cost += take * px
            filled += take
            rem -= take
            if rem <= 1e-12:
                break
        vwap = (cost / filled) if filled > 0 else None
        return vwap, filled, filled + 1e-12 >= target
    # L1-only book
    l1_px = book.ask if is_buy else book.bid
    l1_sz = book.ask_sz if is_buy else book.bid_sz
    if (is_buy and l1_px > lim) or (not is_buy and l1_px < lim):
        return None, 0.0, False
    if l1_sz > 0 and l1_sz + 1e-12 < target:
        return l1_px, l1_sz, False
    return l1_px, target, True


@dataclass
class OrderExecutionResult:
    venue: str
    symbol: str
    side: str               # "BUY" | "SELL"
    requested_qty: Decimal
    limit_price: Decimal
    filled_qty: Decimal
    avg_price: Decimal
    fee_usd: Decimal
    status: str             # "FILLED" | "PARTIAL" | "UNFILLED" | "UNKNOWN" | "REJECTED" | "ERROR" | "DRY_RUN"
    order_id: str = ""
    client_id: str = ""
    ack_rtt_ms: float = 0.0
    fill_rtt_ms: float = 0.0
    expected_ref_price: float = 0.0
    slippage_bps: float = 0.0
    error: str = ""
    raw: dict[str, Any] = field(default_factory=dict)

    @property
    def filled(self) -> bool:
        return self.filled_qty > Decimal("0")


def compute_common_qty(
    notional_usd: float,
    ref_price: float,
    rx_spec: MarketSpec,
    ax_spec: MarketSpec,
) -> Decimal:
    """
    Compute a base quantity that is an exact multiple of BOTH venues' step sizes
    and satisfies both venues' minimum size / minimum notional constraints.
    """
    if notional_usd <= 0 or ref_price <= 0:
        return Decimal("0")
    common_step = max(rx_spec.step_size, ax_spec.step_size)
    if (common_step / min(rx_spec.step_size, ax_spec.step_size)) % 1 != 0:
        raise ValueError(f"Incompatible step sizes: {rx_spec.step_size} vs {ax_spec.step_size}")

    raw_qty = Decimal(str(notional_usd)) / Decimal(str(ref_price))
    qty = floor_to_step(raw_qty, common_step)

    min_qty = max(rx_spec.min_order_size, ax_spec.min_order_size)
    min_notional = max(rx_spec.min_order_notional, ax_spec.min_order_notional)
    if min_notional > 0:
        min_qty_from_notional = ceil_to_step(min_notional / Decimal(str(ref_price)), common_step)
        min_qty = max(min_qty, min_qty_from_notional)

    if qty < min_qty:
        return Decimal("0")
    return qty


def compute_ioc_limit_price(
    side: str,
    bbo_price: float,
    slippage_bps: float,
    tick_size: Decimal,
) -> Decimal:
    """
    Compute grid-aligned aggressive IOC limit price with a STRICT slippage cap:
    - BUY rounds DOWN (floor) so limit <= bbo * (1 + cap); returns 0 if that falls inside BBO.
    - SELL rounds UP (ceil) so limit >= bbo * (1 - cap); returns 0 if that rises above BBO.
    """
    px = Decimal(str(bbo_price))
    mult = Decimal(str(slippage_bps)) / Decimal("10000")
    if side.upper() == "BUY":
        lim = floor_to_step(px * (Decimal("1") + mult), tick_size)
        return lim if lim >= px else Decimal("0")
    elif side.upper() == "SELL":
        lim = ceil_to_step(px * (Decimal("1") - mult), tick_size)
        return lim if (lim > 0 and lim <= px) else Decimal("0")
    raise ValueError(f"Invalid side: {side}")


def compute_slippage_bps(side: str, ref_price: float, fill_price: float) -> float:
    """Positive = adverse slippage (paid more on BUY or received less on SELL)."""
    if ref_price <= 0 or fill_price <= 0:
        return 0.0
    if side.upper() == "BUY":
        return (fill_price - ref_price) / ref_price * 10_000.0
    return (ref_price - fill_price) / ref_price * 10_000.0


class JsonlLogger:
    """Append-only JSONL telemetry writer for every signal, order, fill, and round-trip."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._fh = self.path.open("a", encoding="utf-8", buffering=1)

    def write(self, event_type: str, payload: dict[str, Any]) -> None:
        rec = {
            "ts_ns": now_ns(),
            "ts_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "event": event_type,
            **payload,
        }
        self._fh.write(json.dumps(rec, default=str, separators=(",", ":")) + "\n")

    def write_exec(self, event_type: str, trade_id: str, res: OrderExecutionResult) -> None:
        d = asdict(res)
        d.pop("raw", None)
        d["trade_id"] = trade_id
        self.write(event_type, d)

    def close(self) -> None:
        try:
            self._fh.close()
        except Exception:
            pass
