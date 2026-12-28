"""Shared data structures, exact Decimal grid math, depth evaluation, fingerprinting, and JSONL telemetry."""
from __future__ import annotations

import hashlib
import importlib.metadata
import json
import math
import platform
import subprocess
import time
import uuid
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

_SENSITIVE_KEY_TOKENS: tuple[str, ...] = (
    "private_key",
    "signer_key",
    "api_secret",
    "secret",
    "signature",
    "authorization",
    "password",
    "passphrase",
    "bearer",
    "cookie",
    "access_token",
    "refresh_token",
    "auth_token",
)


def now_ns() -> int:
    return time.time_ns()


def mono_ns() -> int:
    return time.monotonic_ns()


def now_ms() -> int:
    return time.time_ns() // 1_000_000


def new_session_id(prefix: str = "sess") -> str:
    ts = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    return f"{prefix}-{ts}-{uuid.uuid4().hex[:6]}"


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


def sanitize_for_log(obj: Any) -> Any:
    """Recursively redact sensitive credential/auth fields before writing telemetry."""
    if isinstance(obj, dict):
        out: dict[str, Any] = {}
        for k, v in obj.items():
            kl = str(k).lower()
            if any(tok in kl for tok in _SENSITIVE_KEY_TOKENS):
                out[k] = "[REDACTED]"
            else:
                out[k] = sanitize_for_log(v)
        return out
    if isinstance(obj, (list, tuple)):
        return [sanitize_for_log(v) for v in obj]
    return obj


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
    version: int = 0
    bids: tuple[tuple[float, float], ...] = ()
    asks: tuple[tuple[float, float], ...] = ()

    @property
    def valid(self) -> bool:
        return (
            math.isfinite(self.bid)
            and math.isfinite(self.ask)
            and math.isfinite(self.bid_sz)
            and math.isfinite(self.ask_sz)
            and self.bid > 0.0
            and self.ask > 0.0
            and self.bid_sz > 0.0
            and self.ask_sz > 0.0
            and self.ask >= self.bid
        )

    @property
    def mid(self) -> float:
        return 0.5 * (self.bid + self.ask)

    @property
    def spread_bps(self) -> float:
        m = self.mid
        return ((self.ask - self.bid) / m * 10_000.0) if m > 0 else 9999.0

    @property
    def exch_ts_missing(self) -> bool:
        return self.exch_ts_ns <= 0

    def age_ns(self, now_wall_ns: int, now_mono_ns: int | None = None) -> int:
        if self.mono_ts_ns > 0 and now_mono_ns is not None:
            return max(0, now_mono_ns - self.mono_ts_ns)
        return max(0, now_wall_ns - self.local_ts_ns)

    def age_ms(self, now_wall_ns: int, now_mono_ns: int | None = None) -> float:
        return self.age_ns(now_wall_ns, now_mono_ns) / 1_000_000.0


@dataclass(frozen=True)
class DepthEval:
    side: str
    requested_qty: Decimal
    limit_price: Decimal
    fillable_qty: Decimal
    vwap: float
    levels_used: int
    sufficient: bool
    l1_only: bool


def evaluate_book_depth(
    book: BookTop,
    side: str,
    qty: Decimal,
    limit_price: Decimal,
) -> DepthEval:
    """
    Evaluate visible book depth within `limit_price` for `qty`.
    - When only L1 is present, NEVER assumes remaining quantity fills at L1 price.
    - When L2 levels are present, computes depth-weighted VWAP across levels within `limit_price`.
    """
    side_u = side.upper()
    if side_u not in ("BUY", "SELL"):
        raise ValueError(f"Invalid side: {side}")
    if qty <= 0 or limit_price <= 0 or not book.valid:
        return DepthEval(side_u, qty, limit_price, Decimal("0"), 0.0, 0, False, True)

    if side_u == "BUY":
        if book.asks:
            levels = sorted(book.asks, key=lambda x: x[0])
            l1_only = False
        else:
            levels = [(book.ask, book.ask_sz)]
            l1_only = True
    else:
        if book.bids:
            levels = sorted(book.bids, key=lambda x: x[0], reverse=True)
            l1_only = False
        else:
            levels = [(book.bid, book.bid_sz)]
            l1_only = True

    rem = qty
    filled = Decimal("0")
    notional = Decimal("0")
    used = 0
    for px_f, sz_f in levels:
        if not (math.isfinite(px_f) and math.isfinite(sz_f)) or px_f <= 0.0 or sz_f <= 0.0:
            continue
        px_d = Decimal(str(px_f))
        if side_u == "BUY" and px_d > limit_price:
            break
        if side_u == "SELL" and px_d < limit_price:
            break
        sz_d = Decimal(str(sz_f))
        take = sz_d if sz_d < rem else rem
        if take <= 0:
            continue
        filled += take
        notional += take * px_d
        rem -= take
        used += 1
        if rem <= 0:
            break

    vwap = float(notional / filled) if filled > 0 else 0.0
    return DepthEval(
        side=side_u,
        requested_qty=qty,
        limit_price=limit_price,
        fillable_qty=filled,
        vwap=vwap,
        levels_used=used,
        sufficient=(filled >= qty and qty > 0),
        l1_only=l1_only,
    )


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
    exchange_status: str = ""
    cancel_reason: str = ""
    reconcile_polls: int = 0
    pos_delta: Decimal | None = None
    terminal_basis: str = ""
    first_fill_ts_ns: int = 0
    first_fill_ts_estimated: bool = True
    timings_ms: dict[str, float] = field(default_factory=dict)
    tx_hash: str = ""
    sc_order_id: str = ""
    timeline_ns: dict[str, int] = field(default_factory=dict)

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


def collect_runtime_fingerprint(
    base_dir: Path,
    config: dict[str, Any] | None = None,
    session_id: str = "",
) -> dict[str, Any]:
    """Collect code version, key file SHA-256 digests, SDK versions, and non-sensitive config."""
    key_files = ("common.py", "strategy.py", "risex_client.py", "arcus_client.py", "run_open.py")
    digests: dict[str, str] = {}
    for fname in key_files:
        p = base_dir / fname
        if p.exists():
            digests[fname] = hashlib.sha256(p.read_bytes()).hexdigest()[:12]
        else:
            digests[fname] = "missing"

    git_commit = "unknown"
    git_dirty: bool | None = None
    try:
        res = subprocess.run(
            ["git", "rev-parse", "--short=12", "HEAD"],
            cwd=str(base_dir),
            capture_output=True,
            text=True,
            timeout=2.0,
            check=False,
        )
        if res.returncode == 0 and res.stdout.strip():
            git_commit = res.stdout.strip()
        st = subprocess.run(
            ["git", "status", "--porcelain"],
            cwd=str(base_dir),
            capture_output=True,
            text=True,
            timeout=2.0,
            check=False,
        )
        if st.returncode == 0:
            git_dirty = bool(st.stdout.strip())
    except Exception:
        pass

    packages: dict[str, str] = {}
    for pkg in ("risex", "httpx", "websockets", "cryptography", "python-dotenv"):
        try:
            packages[pkg] = importlib.metadata.version(pkg)
        except importlib.metadata.PackageNotFoundError:
            packages[pkg] = "not_installed"
        except Exception:
            packages[pkg] = "unknown"

    return {
        "session_id": session_id or new_session_id(),
        "started_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "python_version": platform.python_version(),
        "git_commit": git_commit,
        "git_dirty": git_dirty,
        "file_sha256": digests,
        "packages": packages,
        "config": sanitize_for_log(config or {}),
    }


class JsonlLogger:
    """Append-only JSONL telemetry writer for every signal, order, fill, and round-trip."""

    def __init__(self, path: Path, session_id: str = "") -> None:
        self.path = path
        self.session_id = session_id or new_session_id()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._fh = self.path.open("a", encoding="utf-8", buffering=1)

    def write(self, event_type: str, payload: dict[str, Any]) -> None:
        safe_payload = sanitize_for_log(payload)
        rec = {
            "ts_ns": now_ns(),
            "ts_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "session_id": self.session_id,
            "event": event_type,
            **safe_payload,
        }
        self._fh.write(json.dumps(rec, default=str, separators=(",", ":")) + "\n")

    def write_exec(
        self,
        event_type: str,
        trade_id: str,
        res: OrderExecutionResult,
        signal_id: str = "",
    ) -> None:
        d = asdict(res)
        d.pop("raw", None)
        d["trade_id"] = trade_id
        if signal_id:
            d["signal_id"] = signal_id
        self.write(event_type, d)

    def close(self) -> None:
        try:
            self._fh.close()
        except Exception:
            pass
