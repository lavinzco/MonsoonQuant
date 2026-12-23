#!/usr/bin/env python3
"""0->1 验证脚本：QFEX (0-Fee 白名单 ALO 挂单) + Lighter (0-Fee 300ms Taker 立即对冲)。

遵循 MonsoonQuant HFT Playbook 与 2026-12-23 P0 执行层整改规范：
- 严格硬编码校验 QFEX 21 标的 0-Fee 白名单（防误踩 5/2 bps 收费标的）。
- 同一账户、同一标的串行更新仓位/差额/在途单（不同标的并发），使用 Decimal 步长计算。
- 发单前持久化客户订单号与有符号在途数量；部分成交转入已成交仓位，仅在确认撤单/拒单后释放余量。
- 严格区分 UNSENT / PENDING_CONFIRM / PARTIALLY_FILLED / FILLED / CANCELED / REJECTED / UNKNOWN；
  禁止对 auth_poll_failed 或超时写入虚假成交；存在 UNKNOWN 订单时冻结该标的新增风险并优先查证原单。
- 独立追踪真实未对冲净敞口与预计净敞口，定时风控独立触发，不依赖下一笔成交；
  每笔 QFEX 成交（含低于最小量的尾仓）均在最小量判断前落盘留痕。
- 独立核算两所真实损益（现金流/已实现/盯市/费用/资金费）与动态基差模型分数；
  硬止损使用可核验账户真实损益，保留既有额度、锁定状态与历史检查点。

用法示例:
  # 1. 纸面验证（纯公开行情，无需任何 API Key）
  .venv-lighter\\Scripts\\python.exe scripts\\qfex_lighter_0fee_arb.py --mode shadow --duration 3600

  # 2. 极小资金实盘验证（需显式双开关 + 环境变量凭据）
  $env:MAINNET_LIVE="YES"
  .venv-lighter\\Scripts\\python.exe scripts\\qfex_lighter_0fee_arb.py --mode live --confirm-mainnet --symbols SNDK-USD,NVDA-USD --order-usd 40
"""

from __future__ import annotations

import argparse
import asyncio
import collections
import dataclasses
import enum
import hashlib
import hmac
import json
import logging
import math
import os
import random
import secrets
import signal
import sys
import time
from decimal import Decimal, ROUND_CEILING, ROUND_DOWN, ROUND_FLOOR, ROUND_HALF_UP
from pathlib import Path
from typing import Any, Deque, Dict, List, Optional, Set, Tuple

try:
    import aiohttp
except ImportError:
    aiohttp = None  # type: ignore[assignment]

try:
    import websockets
except ImportError:
    websockets = None  # type: ignore[assignment]


# =============================================================================
# 1. 硬性白名单与常量
# =============================================================================

STRATEGY_VERSION = "0.2.0-p0"

QFEX_ZERO_FEE_WHITELIST = frozenset({
    "USA500", "US500",
    "US100", "SPCX", "SNDK", "GOOGL", "NVDA", "MU", "SKHY", "INTC",
    "NBIS", "CRCL", "CBRS", "META", "TSLA", "MRVL", "AAPL", "AMZN", "MSFT", "MSTR",
    "SKHYNIX", "SAMSUNG",
})

DEFAULT_SYMBOLS = "SNDK-USD,NVDA-USD,US100-USD,TSLA-USD,CRCL-USD"

QFEX_REFDATA_URL = "https://api.qfex.com/refdata"
QFEX_MDS_WS_URL = "wss://mds.qfex.com"
QFEX_TRADE_WS_BASE = "wss://trade.qfex.com/"

LIGHTER_BASE_URL = "https://mainnet.zklighter.elliot.ai"
LIGHTER_DETAILS_URL = f"{LIGHTER_BASE_URL}/api/v1/orderBookDetails"
LIGHTER_WS_URL = "wss://mainnet.zklighter.elliot.ai/stream"

LIGHTER_SYMBOL_ALIASES: Dict[str, Tuple[str, ...]] = {
    "USA500": ("US500", "USA500", "SPX"),
    "US500": ("US500", "USA500", "SPX"),
    "US100": ("US100", "NDX"),
}

D0 = Decimal("0")
EPS_DEC = Decimal("1e-12")


# =============================================================================
# 2. 工具函数与基础数据结构
# =============================================================================

def now_ms() -> int:
    return int(time.time() * 1000)


def to_dec(val: Any) -> Decimal:
    if isinstance(val, Decimal):
        return val
    return Decimal(str(val))


def quantize_dec(value: Decimal, step: Decimal, rounding: str = ROUND_DOWN) -> Decimal:
    if step <= D0:
        return value
    steps = (value / step).to_integral_value(rounding=rounding)
    res = steps * step
    return res.normalize() if res != D0 else D0


def quantize_step(value: float, step: float, rounding: str = ROUND_DOWN) -> float:
    if step <= 0:
        return value
    return float(quantize_dec(to_dec(value), to_dec(step), rounding=rounding))


def canonical_base(symbol: str) -> str:
    s = symbol.strip().upper()
    for suffix in ("-USD-PERP", "-USD", "-PERP"):
        if s.endswith(suffix) and len(s) > len(suffix):
            return s[: -len(suffix)]
    return s


def assert_qfex_whitelist(symbols: List[str]) -> List[str]:
    """硬编码断言所有标的均在 QFEX 21 个 0-Fee 白名单内，否则拒绝启动。"""
    normalized: List[str] = []
    for raw in symbols:
        s = raw.strip().upper()
        if not s:
            continue
        base = canonical_base(s)
        if base not in QFEX_ZERO_FEE_WHITELIST:
            raise ValueError(
                f"REFUSED: symbol '{s}' (base='{base}') is NOT in QFEX_ZERO_FEE_WHITELIST! "
                "Non-whitelist QFEX symbols incur 2.0–5.0 bps Maker fees."
            )
        normalized.append(s if "-" in s else f"{base}-USD")
    if not normalized:
        raise ValueError("No symbols provided")
    return normalized


def parse_book_levels(raw: Any) -> List[Tuple[float, float]]:
    if not isinstance(raw, list):
        return []
    out: List[Tuple[float, float]] = []
    for item in raw:
        try:
            if isinstance(item, dict):
                px = float(item.get("price") or item.get("px") or item.get("p") or 0.0)
                sz_raw = item.get("size")
                if sz_raw is None:
                    sz_raw = item.get("quantity")
                if sz_raw is None:
                    sz_raw = item.get("sz")
                if sz_raw is None:
                    sz_raw = item.get("q")
                sz = float(sz_raw or 0.0)
            elif isinstance(item, (list, tuple)) and len(item) >= 2:
                px = float(item[0])
                sz = float(item[1])
            else:
                continue
            if px > 0.0 and sz >= 0.0:
                out.append((px, sz))
        except (TypeError, ValueError):
            continue
    return out


def normalize_epoch_ms_with_precision(raw: Any) -> Tuple[Optional[int], str]:
    """Normalize an epoch timestamp to ms and return its source precision ('ns'|'us'|'ms'|'s'|'missing')."""
    if raw is None or isinstance(raw, bool) or raw == "":
        return None, "missing"
    try:
        v = float(raw)
    except (TypeError, ValueError):
        return None, "missing"
    if v <= 0:
        return None, "missing"
    if v >= 1e17:
        return int(v / 1e6), "ns"
    if v >= 1e14:
        return int(v / 1e3), "us"
    if v >= 1e11:
        return int(v), "ms"
    if v >= 1e9:
        return int(v * 1e3), "s"
    return None, "missing"


def normalize_epoch_ms(raw: Any) -> Optional[int]:
    ts_ms, _ = normalize_epoch_ms_with_precision(raw)
    return ts_ms


@dataclasses.dataclass
class QfexInstrument:
    symbol: str
    base: str
    tick_size: float
    lot_size: float
    min_qty: float
    supports_alo: bool

    @property
    def lot_size_dec(self) -> Decimal:
        return to_dec(self.lot_size)

    @property
    def min_qty_dec(self) -> Decimal:
        return to_dec(self.min_qty)


@dataclasses.dataclass
class LighterMarket:
    symbol: str
    market_id: int
    size_decimals: int
    price_decimals: int
    min_base_amount: float

    @property
    def lot_size(self) -> float:
        return 10.0 ** (-self.size_decimals)

    @property
    def lot_size_dec(self) -> Decimal:
        return Decimal(10) ** (-self.size_decimals)

    @property
    def min_qty_dec(self) -> Decimal:
        return max(to_dec(self.min_base_amount), self.lot_size_dec)

    @property
    def tick_size(self) -> float:
        return 10.0 ** (-self.price_decimals)


@dataclasses.dataclass
class QfexBbo:
    best_bid: float = 0.0
    best_bid_qty: float = 0.0
    best_ask: float = 0.0
    best_ask_qty: float = 0.0
    ts_mono: float = 0.0

    @property
    def valid(self) -> bool:
        return self.best_bid > 0.0 and self.best_ask > self.best_bid

    @property
    def mid(self) -> float:
        return 0.5 * (self.best_bid + self.best_ask)

    @property
    def spread_bps(self) -> float:
        m = self.mid
        return ((self.best_ask - self.best_bid) / m * 10000.0) if m > 0 else 9999.0


class LighterOrderBook:
    """维护 Lighter 增量订单簿，提取 BBO 与指定名义金额的前 5 档 VWAP。"""

    def __init__(self) -> None:
        self.bids: Dict[float, float] = {}
        self.asks: Dict[float, float] = {}
        self.ts_mono: float = 0.0

    def clear(self) -> None:
        self.bids.clear()
        self.asks.clear()
        self.ts_mono = 0.0

    def apply_update(
        self,
        bids: List[Tuple[float, float]],
        asks: List[Tuple[float, float]],
        is_snapshot: bool,
        ts_mono: float,
    ) -> None:
        if is_snapshot:
            self.bids.clear()
            self.asks.clear()
        for px, sz in bids:
            if sz <= 0.0:
                self.bids.pop(px, None)
            else:
                self.bids[px] = sz
        for px, sz in asks:
            if sz <= 0.0:
                self.asks.pop(px, None)
            else:
                self.asks[px] = sz
        self.ts_mono = ts_mono

    def top_levels(self, depth: int = 5) -> Tuple[List[Tuple[float, float]], List[Tuple[float, float]]]:
        top_bids = sorted(self.bids.items(), key=lambda kv: kv[0], reverse=True)[:depth]
        top_asks = sorted(self.asks.items(), key=lambda kv: kv[0])[:depth]
        return top_bids, top_asks

    @property
    def valid(self) -> bool:
        if not self.bids or not self.asks:
            return False
        return max(self.bids) < min(self.asks)

    @property
    def best_bid(self) -> float:
        return max(self.bids) if self.bids else 0.0

    @property
    def best_ask(self) -> float:
        return min(self.asks) if self.asks else 0.0

    @property
    def mid(self) -> float:
        if not self.valid:
            return 0.0
        return 0.5 * (self.best_bid + self.best_ask)

    @property
    def spread_bps(self) -> float:
        m = self.mid
        return ((self.best_ask - self.best_bid) / m * 10000.0) if m > 0 else 9999.0

    def vwap_for_usd(self, side: str, target_usd: float, depth: int = 5) -> Optional[float]:
        """计算吃单侧前 `depth` 档消耗 `target_usd` 的成交均价（SELL 吃 bids，BUY 吃 asks）。"""
        top_bids, top_asks = self.top_levels(depth=depth)
        levels = top_bids if side == "SELL" else top_asks
        if not levels or target_usd <= 0.0:
            return None
        rem_usd = target_usd
        filled_qty = 0.0
        filled_usd = 0.0
        for px, sz in levels:
            lvl_usd = px * sz
            take_usd = min(rem_usd, lvl_usd)
            take_qty = take_usd / px
            filled_usd += take_usd
            filled_qty += take_qty
            rem_usd -= take_usd
            if rem_usd <= 1e-9:
                break
        if filled_qty <= 0.0 or rem_usd > target_usd * 0.25:
            return None
        return filled_usd / filled_qty


class HedgeOrderState(str, enum.Enum):
    UNSENT = "UNSENT"
    PENDING_CONFIRM = "PENDING_CONFIRM"
    PARTIALLY_FILLED = "PARTIALLY_FILLED"
    FILLED = "FILLED"
    CANCELED = "CANCELED"
    REJECTED = "REJECTED"
    UNKNOWN = "UNKNOWN"

    @property
    def is_terminal(self) -> bool:
        return self in (HedgeOrderState.FILLED, HedgeOrderState.CANCELED, HedgeOrderState.REJECTED)

    @property
    def is_active_inflight(self) -> bool:
        return self in (
            HedgeOrderState.UNSENT,
            HedgeOrderState.PENDING_CONFIRM,
            HedgeOrderState.PARTIALLY_FILLED,
        )


@dataclasses.dataclass
class InFlightHedgeOrder:
    """持久化与内存共享的 Lighter 对冲在途单状态。买入为正，卖出为负。"""
    client_order_index: int
    symbol: str
    market_id: int
    side: str  # "BUY" | "SELL"
    signed_requested_qty: Decimal
    signed_filled_qty: Decimal = D0
    status: HedgeOrderState = HedgeOrderState.UNSENT
    ref_px: float = 0.0
    limit_px: float = 0.0
    decision_l_px: float = 0.0
    trigger_q_px: float = 0.0
    decision_edge_bps: float = 0.0
    decision_basis_bps: float = 0.0
    is_unwinding: bool = False
    send_ts_ms: int = 0
    exchange_fill_ts_ms: Optional[int] = None
    exchange_fill_ts_precision: str = "missing"
    local_confirm_ts_ms: Optional[int] = None
    avg_fill_px: float = 0.0
    retry_count: int = 0
    cumulative_chase_bps: float = 0.0
    last_info: str = ""
    trigger_event_id: str = ""

    @property
    def sign(self) -> int:
        return 1 if self.side == "BUY" else -1

    @property
    def signed_remaining_qty(self) -> Decimal:
        if not self.status.is_active_inflight:
            return D0
        rem = self.signed_requested_qty - self.signed_filled_qty
        if self.sign > 0:
            return max(D0, rem)
        return min(D0, rem)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "client_order_index": self.client_order_index,
            "symbol": self.symbol,
            "market_id": self.market_id,
            "side": self.side,
            "signed_requested_qty": str(self.signed_requested_qty),
            "signed_filled_qty": str(self.signed_filled_qty),
            "status": self.status.value,
            "ref_px": self.ref_px,
            "limit_px": self.limit_px,
            "decision_l_px": self.decision_l_px,
            "trigger_q_px": self.trigger_q_px,
            "decision_edge_bps": self.decision_edge_bps,
            "decision_basis_bps": self.decision_basis_bps,
            "is_unwinding": self.is_unwinding,
            "send_ts_ms": self.send_ts_ms,
            "exchange_fill_ts_ms": self.exchange_fill_ts_ms,
            "exchange_fill_ts_precision": self.exchange_fill_ts_precision,
            "local_confirm_ts_ms": self.local_confirm_ts_ms,
            "avg_fill_px": self.avg_fill_px,
            "retry_count": self.retry_count,
            "cumulative_chase_bps": self.cumulative_chase_bps,
            "last_info": self.last_info,
            "trigger_event_id": self.trigger_event_id,
        }

    @classmethod
    def from_dict(cls, d: Dict[str, Any]) -> "InFlightHedgeOrder":
        return cls(
            client_order_index=int(d["client_order_index"]),
            symbol=str(d["symbol"]),
            market_id=int(d["market_id"]),
            side=str(d["side"]),
            signed_requested_qty=to_dec(d["signed_requested_qty"]),
            signed_filled_qty=to_dec(d.get("signed_filled_qty", "0")),
            status=HedgeOrderState(str(d.get("status", "UNKNOWN"))),
            ref_px=float(d.get("ref_px", 0.0)),
            limit_px=float(d.get("limit_px", 0.0)),
            decision_l_px=float(d.get("decision_l_px", 0.0)),
            trigger_q_px=float(d.get("trigger_q_px", 0.0)),
            decision_edge_bps=float(d.get("decision_edge_bps", 0.0)),
            decision_basis_bps=float(d.get("decision_basis_bps", 0.0)),
            is_unwinding=bool(d.get("is_unwinding", False)),
            send_ts_ms=int(d.get("send_ts_ms", 0)),
            exchange_fill_ts_ms=d.get("exchange_fill_ts_ms"),
            exchange_fill_ts_precision=str(d.get("exchange_fill_ts_precision", "missing")),
            local_confirm_ts_ms=d.get("local_confirm_ts_ms"),
            avg_fill_px=float(d.get("avg_fill_px", 0.0)),
            retry_count=int(d.get("retry_count", 0)),
            cumulative_chase_bps=float(d.get("cumulative_chase_bps", 0.0)),
            last_info=str(d.get("last_info", "")),
            trigger_event_id=str(d.get("trigger_event_id", "")),
        )


@dataclasses.dataclass
class HedgeExecResult:
    status: HedgeOrderState
    filled_qty: Decimal
    avg_px: float
    info: str
    exchange_fill_ts_ms: Optional[int] = None
    exchange_fill_ts_precision: str = "missing"
    fill_id: Optional[str] = None


@dataclasses.dataclass
class RestingOrder:
    client_order_id: str
    symbol: str
    side: str  # "BUY" | "SELL"
    price: float
    qty: float
    is_unwinding: bool
    decision_edge_bps: float
    decision_basis_bps: float
    placed_mono: float
    placed_ts_ms: int = 0
    order_id: Optional[str] = None
    acked: bool = False
    filled_qty: Decimal = D0
    exec_filled_qty: Decimal = D0
    pending_cancel: bool = False
    cancel_sent_mono: float = 0.0
    cancel_req_ts_ms: Optional[int] = None


@dataclasses.dataclass
class StrategyConfig:
    mode: str = "shadow"  # "shadow" | "live"
    symbols: List[str] = dataclasses.field(default_factory=list)
    order_usd: float = 40.0
    max_pair_inv_usd: float = 150.0
    max_total_inv_usd: float = 300.0
    warmup_secs: float = 60.0
    basis_halflife_secs: float = 60.0
    open_edge_bps: float = 1.5
    close_edge_bps: float = 0.0
    stale_inv_relax_secs: float = 1200.0  # 20 min
    stale_inv_close_edge_bps: float = -0.3
    open_cancel_floor_bps: float = 0.7
    close_cancel_floor_bps: float = -0.5
    min_requote_ms: float = 500.0
    jump_window_ms: float = 250.0
    jump_shield_bps: float = 0.8
    jump_cooldown_ms: float = 600.0
    edge_deterioration_bps: float = 0.8
    book_max_age_secs: float = 1.5
    feed_stale_cancel_secs: float = 2.5
    max_book_spread_bps: float = 15.0
    price_ratio_tol: float = 0.02
    hedge_slippage_cap_bps: float = 15.0
    max_retry_chase_bps: float = 15.0
    max_hedge_retries: int = 1
    shadow_hedge_delay_secs: float = 0.45
    unhedged_halt_usd: float = 10.0
    exposure_alert_usd: float = 10.0
    exposure_alert_secs: float = 30.0
    stop_loss_1h_usd: float = 5.0
    stop_loss_24h_usd: float = 10.0
    duration_secs: float = 0.0
    out_dir: Path = Path("audit/qfex_lighter_0fee_arb")
    seed: int = 42


# =============================================================================
# 3. 持久化组件：硬止损 + 执行/去重/在途状态 + 分所损益账本 + 敞口追踪
# =============================================================================

class PersistentStopLoss:
    """持久化 1h ($5) 与 24h ($10) 硬止损。一旦触发即落盘锁死，重启拒绝自动恢复。"""

    def __init__(self, path: Path, limit_1h_usd: float, limit_24h_usd: float) -> None:
        self.path = path
        self.limit_1h = limit_1h_usd
        self.limit_24h = limit_24h_usd
        self.locked: bool = False
        self.lock_reason: str = ""
        self.events: List[Tuple[float, float]] = []  # (epoch_sec, pnl_usd)
        self._load()

    def _load(self) -> None:
        if not self.path.exists():
            return
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
            self.locked = bool(data.get("locked", False))
            self.lock_reason = str(data.get("lock_reason", ""))
            raw_events = data.get("events", [])
            now = time.time()
            self.events = [
                (float(ts), float(pnl))
                for ts, pnl in raw_events
                if now - float(ts) <= 86400.0
            ]
        except Exception as exc:
            self.locked = True
            self.lock_reason = f"corrupted_stop_loss_state: {exc}"

    def _save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        payload = {
            "locked": self.locked,
            "lock_reason": self.lock_reason,
            "updated_at": time.time(),
            "events": self.events,
        }
        tmp.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        os.replace(tmp, self.path)

    def assert_unlocked(self) -> None:
        if self.locked:
            raise RuntimeError(
                f"HARD STOP-LOSS LOCKED ({self.path}): {self.lock_reason}. "
                "Manually verify positions/orders and clear lock before restarting."
            )

    def record_pnl(self, pnl_usd: float, now_epoch: Optional[float] = None) -> Tuple[bool, str]:
        ts = now_epoch if now_epoch is not None else time.time()
        self.events.append((ts, pnl_usd))
        self.events = [(t, p) for t, p in self.events if ts - t <= 86400.0]

        pnl_1h = sum(p for t, p in self.events if ts - t <= 3600.0)
        pnl_24h = sum(p for _, p in self.events)

        if pnl_1h <= -self.limit_1h:
            self.locked = True
            self.lock_reason = f"1h_stop_loss_hit: pnl_1h={pnl_1h:.2f} <= -{self.limit_1h:.2f}"
        elif pnl_24h <= -self.limit_24h:
            self.locked = True
            self.lock_reason = f"24h_stop_loss_hit: pnl_24h={pnl_24h:.2f} <= -{self.limit_24h:.2f}"

        self._save()
        return self.locked, self.lock_reason


class PersistentExecState:
    """持久化两所成交去重集合、在途对冲订单与已确认仓位，防止崩溃重启后重复下单。"""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.seen_qfex_trade_ids: Deque[str] = collections.deque(maxlen=4096)
        self.seen_qfex_set: Set[str] = set()
        self.seen_lighter_fill_ids: Deque[str] = collections.deque(maxlen=4096)
        self.seen_lighter_set: Set[str] = set()
        self.in_flight_hedges: Dict[str, Dict[str, Any]] = {}
        self.positions: Dict[str, Dict[str, str]] = {}
        self._load()

    def _load(self) -> None:
        if not self.path.exists():
            return
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
            for tid in data.get("seen_qfex_trade_ids", []):
                s = str(tid)
                self.seen_qfex_trade_ids.append(s)
                self.seen_qfex_set.add(s)
            for fid in data.get("seen_lighter_fill_ids", []):
                s = str(fid)
                self.seen_lighter_fill_ids.append(s)
                self.seen_lighter_set.add(s)
            raw_hedges = data.get("in_flight_hedges", {})
            if isinstance(raw_hedges, dict):
                self.in_flight_hedges = raw_hedges
            raw_pos = data.get("positions", {})
            if isinstance(raw_pos, dict):
                self.positions = raw_pos
        except Exception as exc:
            logging.error("Failed to load exec state %s: %s", self.path, exc)

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        payload = {
            "version": STRATEGY_VERSION,
            "updated_at": time.time(),
            "seen_qfex_trade_ids": list(self.seen_qfex_trade_ids),
            "seen_lighter_fill_ids": list(self.seen_lighter_fill_ids),
            "in_flight_hedges": self.in_flight_hedges,
            "positions": self.positions,
        }
        tmp.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        os.replace(tmp, self.path)

    def mark_qfex_trade_seen(self, tid: str) -> bool:
        if tid in self.seen_qfex_set:
            return False
        if len(self.seen_qfex_trade_ids) == self.seen_qfex_trade_ids.maxlen:
            old = self.seen_qfex_trade_ids.popleft()
            self.seen_qfex_set.discard(old)
        self.seen_qfex_trade_ids.append(tid)
        self.seen_qfex_set.add(tid)
        self.save()
        return True

    def mark_lighter_fill_seen(self, fid: str) -> bool:
        if fid in self.seen_lighter_set:
            return False
        if len(self.seen_lighter_fill_ids) == self.seen_lighter_fill_ids.maxlen:
            old = self.seen_lighter_fill_ids.popleft()
            self.seen_lighter_set.discard(old)
        self.seen_lighter_fill_ids.append(fid)
        self.seen_lighter_set.add(fid)
        self.save()
        return True

    def upsert_hedge(self, order: InFlightHedgeOrder) -> None:
        key = str(order.client_order_index)
        if order.status.is_terminal:
            self.in_flight_hedges.pop(key, None)
        else:
            self.in_flight_hedges[key] = order.to_dict()
        self.save()

    def update_position(self, symbol: str, q_qty: Decimal, l_qty: Decimal) -> None:
        self.positions[symbol] = {"q_qty": str(q_qty), "l_qty": str(l_qty)}
        self.save()


@dataclasses.dataclass
class VenuePositionLedger:
    """单交易所单标的独立账本（现金流、期初/期末仓位、已实现损益、盯市、费用、资金费、划转）。"""
    start_qty: Decimal = D0
    start_mark_px: Optional[float] = None
    qty: Decimal = D0
    avg_cost: float = 0.0
    cashflow_usd: float = 0.0  # 卖出为正、买入为负
    realized_pnl_usd: float = 0.0
    fees_usd: float = 0.0
    funding_usd: float = 0.0
    transfers_usd: float = 0.0
    complete: bool = True

    def record_fill(self, side: str, qty: Decimal, px: float, fee_usd: float = 0.0) -> None:
        if qty <= D0 or px <= 0.0:
            return
        signed = qty if side == "BUY" else -qty
        q_f = float(qty)
        # 卖出收入为正，买入支出为负
        self.cashflow_usd += (-q_f * px) if side == "BUY" else (q_f * px)
        self.fees_usd += fee_usd

        prev = self.qty
        new_qty = prev + signed
        if prev == D0 or (prev > D0 and signed > D0) or (prev < D0 and signed < D0):
            # 同向开仓/加仓：更新加权均价
            tot_abs = float(abs(prev) + abs(signed))
            self.avg_cost = (
                (float(abs(prev)) * self.avg_cost + q_f * px) / tot_abs if tot_abs > 0 else px
            )
        else:
            # 反向减仓或反手：结算已实现损益
            closed = min(abs(prev), abs(signed))
            closed_f = float(closed)
            if prev > D0:
                self.realized_pnl_usd += closed_f * (px - self.avg_cost)
            else:
                self.realized_pnl_usd += closed_f * (self.avg_cost - px)
            if new_qty == D0:
                self.avg_cost = 0.0
            elif (prev > D0 and new_qty < D0) or (prev < D0 and new_qty > D0):
                self.avg_cost = px
        self.qty = new_qty

    def unrealized_mtm_usd(self, mark_px: Optional[float]) -> Optional[float]:
        if self.qty == D0:
            return 0.0
        if mark_px is None or mark_px <= 0.0:
            return None
        if self.qty > D0:
            return float(self.qty) * (mark_px - self.avg_cost)
        return float(-self.qty) * (self.avg_cost - mark_px)

    def total_pnl_usd(self, mark_px: Optional[float]) -> Optional[float]:
        mtm = self.unrealized_mtm_usd(mark_px)
        if mtm is None:
            return None
        return self.realized_pnl_usd + mtm - self.fees_usd + self.funding_usd

    def snapshot(self, mark_px: Optional[float]) -> Dict[str, Any]:
        mtm = self.unrealized_mtm_usd(mark_px)
        tot = self.total_pnl_usd(mark_px)
        return {
            "start_qty": str(self.start_qty),
            "end_qty": str(self.qty),
            "avg_cost": round(self.avg_cost, 6),
            "cashflow_usd": round(self.cashflow_usd, 6),
            "realized_pnl_usd": round(self.realized_pnl_usd, 6),
            "unrealized_mtm_usd": round(mtm, 6) if mtm is not None else None,
            "fees_usd": round(self.fees_usd, 6),
            "funding_usd": round(self.funding_usd, 6),
            "transfers_usd": round(self.transfers_usd, 6),
            "total_pnl_usd": round(tot, 6) if tot is not None else None,
            "complete": self.complete and (tot is not None),
        }


@dataclasses.dataclass
class ExposureSpell:
    direction: str  # "LONG" | "SHORT"
    start_ts_ms: int
    max_usd: float
    max_qty: Decimal
    alerted: bool = False


# =============================================================================
# 4. 单标的策略状态（极简 80/20 + P0 串行对冲与敞口追踪）
# =============================================================================

class SymbolState:
    def __init__(self, qfex: QfexInstrument, lighter: LighterMarket, cfg: StrategyConfig) -> None:
        self.qfex = qfex
        self.lighter = lighter
        self.cfg = cfg

        # 单标的串行状态锁（绝不跨网络等待持有；不同标的并发执行）
        self.state_lock = asyncio.Lock()

        self.q_book = QfexBbo()
        self.l_book = LighterOrderBook()

        # 因果 EWMA 基差状态
        self.ewma_basis_bps: Optional[float] = None
        self.basis_last_ts: float = 0.0
        self.basis_warmup_samples: int = 0

        # Lighter 250ms 急跳滑窗: (ts_mono, mid)
        self.l_mid_window: Deque[Tuple[float, float]] = collections.deque()

        # 已确认双腿持仓（Decimal，买入为正、卖出为负）
        self.q_qty: Decimal = D0
        self.l_qty: Decimal = D0
        self.inv_open_mono: Optional[float] = None

        # 有效在途对冲单（key = client_order_index）
        self.active_hedges: Dict[int, InFlightHedgeOrder] = {}

        # 独立分所损益账本
        self.qfex_ledger = VenuePositionLedger()
        self.lighter_ledger = VenuePositionLedger()

        # 持续净敞口与尾仓追踪
        self.exposure_spell: Optional[ExposureSpell] = None
        self.tail_since_ms: Optional[int] = None
        self.risk_increasing_blocked: bool = False

        # 在途挂单（每侧最多 1 单）
        self.bid_order: Optional[RestingOrder] = None
        self.ask_order: Optional[RestingOrder] = None
        self.last_quote_mono: Dict[str, float] = {"BUY": 0.0, "SELL": 0.0}
        self.cooldown_until: Dict[str, float] = {"BUY": 0.0, "SELL": 0.0}
        self.halted: bool = False
        self.halt_reason: str = ""

    @property
    def symbol(self) -> str:
        return self.qfex.symbol

    @property
    def mark_px(self) -> float:
        if self.l_book.valid:
            return self.l_book.mid
        if self.q_book.valid:
            return self.q_book.mid
        return 0.0

    @property
    def q_inv_usd(self) -> float:
        px = self.q_book.mid if self.q_book.valid else self.mark_px
        return float(abs(self.q_qty)) * px

    @property
    def has_unknown_hedge(self) -> bool:
        return any(o.status == HedgeOrderState.UNKNOWN for o in self.active_hedges.values())

    @property
    def current_net_qty(self) -> Decimal:
        """当前净仓 = QFEX 已确认净仓 + Lighter 已确认净仓"""
        return self.q_qty + self.l_qty

    @property
    def in_flight_signed_qty(self) -> Decimal:
        """所有有效在途对冲订单的有符号剩余量"""
        total = D0
        for o in self.active_hedges.values():
            if o.status.is_active_inflight:
                total += o.signed_remaining_qty
        return total

    @property
    def projected_net_qty(self) -> Decimal:
        """预计净仓 = 当前净仓 + 所有有效在途订单的有符号剩余量"""
        return self.current_net_qty + self.in_flight_signed_qty

    @property
    def unhedged_delta_qty(self) -> Decimal:
        return self.current_net_qty

    @property
    def unhedged_delta_usd(self) -> float:
        return float(abs(self.current_net_qty)) * self.mark_px

    @property
    def projected_unhedged_usd(self) -> float:
        return float(abs(self.projected_net_qty)) * self.mark_px

    def compute_new_hedge_target(self) -> Tuple[Optional[str], Decimal, Decimal]:
        """按 2.1 规范计算新增对冲量。
        返回 (hedge_side_or_None, hedge_qty_abs, raw_needed_signed)。
        若存在 UNKNOWN 订单则拒绝发单返回 (None, D0, D0)。
        """
        if self.has_unknown_hedge:
            return None, D0, D0
        raw_needed = -self.projected_net_qty
        if abs(raw_needed) <= EPS_DEC:
            return None, D0, D0
        side = "BUY" if raw_needed > D0 else "SELL"
        qty_abs = quantize_dec(abs(raw_needed), self.lighter.lot_size_dec, ROUND_HALF_UP)
        if qty_abs < self.lighter.min_qty_dec:
            return None, D0, raw_needed
        return side, qty_abs, raw_needed

    def books_ready(self, now_mono: float) -> bool:
        if not (self.q_book.valid and self.l_book.valid):
            return False
        if now_mono - self.q_book.ts_mono > self.cfg.book_max_age_secs:
            return False
        if now_mono - self.l_book.ts_mono > self.cfg.book_max_age_secs:
            return False
        if self.q_book.spread_bps > self.cfg.max_book_spread_bps:
            return False
        if self.l_book.spread_bps > self.cfg.max_book_spread_bps:
            return False
        ratio = self.q_book.mid / self.l_book.mid
        if not (1.0 - self.cfg.price_ratio_tol < ratio < 1.0 + self.cfg.price_ratio_tol):
            return False
        return True

    def update_basis_1s(self, now_mono: float) -> Optional[float]:
        """每秒更新 60s 半衰期因果 EWMA 基差。"""
        if not self.books_ready(now_mono):
            return self.ewma_basis_bps
        raw_basis = (self.q_book.mid - self.l_book.mid) / self.l_book.mid * 10000.0
        if self.ewma_basis_bps is None:
            self.ewma_basis_bps = raw_basis
        else:
            dt = max(0.1, min(10.0, now_mono - self.basis_last_ts))
            alpha = 1.0 - math.pow(0.5, dt / self.cfg.basis_halflife_secs)
            self.ewma_basis_bps = alpha * raw_basis + (1.0 - alpha) * self.ewma_basis_bps
        self.basis_last_ts = now_mono
        self.basis_warmup_samples += 1
        return self.ewma_basis_bps

    def warmup_done(self) -> bool:
        return (
            self.ewma_basis_bps is not None
            and self.basis_warmup_samples >= int(self.cfg.warmup_secs)
        )

    def record_lighter_mid_and_check_jump(self, now_mono: float) -> Tuple[bool, bool]:
        """记录 Lighter 中间价并检测 250ms 内 >= 0.8bp 急跳。返回 (cancel_bid, cancel_ask)。"""
        mid = self.l_book.mid
        if mid <= 0.0:
            return False, False
        self.l_mid_window.append((now_mono, mid))
        cutoff = now_mono - (self.cfg.jump_window_ms / 1000.0)
        while len(self.l_mid_window) > 1 and self.l_mid_window[0][0] < cutoff:
            self.l_mid_window.popleft()

        cancel_bid = False
        cancel_ask = False
        if self.l_mid_window:
            mids = [m for _, m in self.l_mid_window]
            min_mid = min(mids)
            max_mid = max(mids)
            up_bps = (mid - min_mid) / min_mid * 10000.0 if min_mid > 0 else 0.0
            down_bps = (max_mid - mid) / max_mid * 10000.0 if max_mid > 0 else 0.0
            if up_bps >= self.cfg.jump_shield_bps:
                cancel_ask = True
                self.cooldown_until["SELL"] = max(
                    self.cooldown_until["SELL"],
                    now_mono + self.cfg.jump_cooldown_ms / 1000.0,
                )
            if down_bps >= self.cfg.jump_shield_bps:
                cancel_bid = True
                self.cooldown_until["BUY"] = max(
                    self.cooldown_until["BUY"],
                    now_mono + self.cfg.jump_cooldown_ms / 1000.0,
                )
        return cancel_bid, cancel_ask

    def compute_edge_bps(self, side: str, price: float) -> Optional[float]:
        if self.ewma_basis_bps is None or price <= 0.0:
            return None
        if side == "BUY":
            l_bid_vwap = self.l_book.vwap_for_usd("SELL", self.cfg.order_usd)
            if l_bid_vwap is None:
                return None
            return (l_bid_vwap - price) / price * 10000.0 + self.ewma_basis_bps
        else:
            l_ask_vwap = self.l_book.vwap_for_usd("BUY", self.cfg.order_usd)
            if l_ask_vwap is None:
                return None
            return (price - l_ask_vwap) / price * 10000.0 - self.ewma_basis_bps

    def is_unwinding(self, side: str) -> bool:
        return (side == "BUY" and self.q_qty < -EPS_DEC) or (side == "SELL" and self.q_qty > EPS_DEC)

    def required_edge_bps(self, side: str, now_mono: float) -> float:
        if not self.is_unwinding(side):
            return self.cfg.open_edge_bps
        if (
            self.inv_open_mono is not None
            and now_mono - self.inv_open_mono >= self.cfg.stale_inv_relax_secs
        ):
            return self.cfg.stale_inv_close_edge_bps
        return self.cfg.close_edge_bps

    def compute_order_qty(self, side: str, price: float) -> float:
        if price <= 0.0:
            return 0.0
        raw_qty = to_dec(self.cfg.order_usd) / to_dec(price)
        if self.is_unwinding(side):
            raw_qty = min(raw_qty, abs(self.q_qty))
        qty = quantize_dec(raw_qty, self.qfex.lot_size_dec, ROUND_DOWN)
        if qty < self.qfex.min_qty_dec:
            if self.is_unwinding(side) and float(self.qfex.min_qty_dec) * price <= self.cfg.order_usd * 1.5:
                qty = self.qfex.min_qty_dec
            else:
                return 0.0
        return float(qty)

    def desired_quote(
        self, side: str, now_mono: float, total_inv_usd: float
    ) -> Optional[Tuple[float, float, float, bool]]:
        """返回 (price, qty, edge_bps, is_unwinding) 或 None。"""
        if self.halted or self.has_unknown_hedge or not self.books_ready(now_mono):
            return None
        unwinding = self.is_unwinding(side)
        if not unwinding and (not self.warmup_done() or self.risk_increasing_blocked):
            return None
        if now_mono < self.cooldown_until[side]:
            return None

        if not unwinding:
            if self.q_inv_usd + self.cfg.order_usd > self.cfg.max_pair_inv_usd + 1e-6:
                return None
            if total_inv_usd + self.cfg.order_usd > self.cfg.max_total_inv_usd + 1e-6:
                return None

        raw_px = self.q_book.best_bid if side == "BUY" else self.q_book.best_ask
        px = quantize_step(
            raw_px,
            self.qfex.tick_size,
            ROUND_FLOOR if side == "BUY" else ROUND_CEILING,
        )
        if side == "BUY" and px >= self.q_book.best_ask:
            return None
        if side == "SELL" and px <= self.q_book.best_bid:
            return None

        edge = self.compute_edge_bps(side, px)
        if edge is None or edge < self.required_edge_bps(side, now_mono):
            return None

        qty = self.compute_order_qty(side, px)
        if qty <= 0.0:
            return None
        return px, qty, edge, unwinding

    def should_cancel_resting(self, order: RestingOrder, now_mono: float) -> Optional[str]:
        if order.pending_cancel:
            return None
        if self.halted:
            return "symbol_halted"
        if self.has_unknown_hedge:
            return "unknown_hedge_freeze"
        if self.risk_increasing_blocked and not order.is_unwinding:
            return "exposure_risk_blocked"
        if not self.books_ready(now_mono):
            return "book_not_ready"

        live_edge = self.compute_edge_bps(order.side, order.price)
        if live_edge is None:
            return "no_hedge_depth"

        if order.decision_edge_bps - live_edge >= self.cfg.edge_deterioration_bps:
            return f"edge_deteriorated({order.decision_edge_bps:.2f}->{live_edge:.2f})"

        floor = self.cfg.close_cancel_floor_bps if order.is_unwinding else self.cfg.open_cancel_floor_bps
        if live_edge < floor:
            return f"below_cancel_floor({live_edge:.2f}<{floor:.2f})"

        bbo_px = self.q_book.best_bid if order.side == "BUY" else self.q_book.best_ask
        if abs(bbo_px - order.price) >= self.qfex.tick_size * 0.99:
            if (now_mono - order.placed_mono) * 1000.0 >= self.cfg.min_requote_ms:
                return f"bbo_moved({order.price}->{bbo_px})"
        return None


# =============================================================================
# 5. REST 元数据拉取与校验
# =============================================================================

async def fetch_qfex_instruments(session: Any, symbols: List[str]) -> Dict[str, QfexInstrument]:
    async with session.get(QFEX_REFDATA_URL, timeout=aiohttp.ClientTimeout(total=10)) as resp:
        resp.raise_for_status()
        raw = await resp.json()

    items = (
        raw
        if isinstance(raw, list)
        else (raw.get("data") or raw.get("instruments") or raw.get("symbols") or [])
    )
    by_upper: Dict[str, Dict[str, Any]] = {}
    for item in items:
        if isinstance(item, dict):
            sym = str(item.get("symbol") or item.get("name") or "").strip()
            if sym:
                by_upper[sym.upper()] = item

    out: Dict[str, QfexInstrument] = {}
    for req in symbols:
        base = canonical_base(req)
        item = None
        for cand in (req, f"{base}-USD", base, f"{base}-USD-PERP"):
            if cand in by_upper:
                item = by_upper[cand]
                break
        if item is None:
            raise RuntimeError(f"QFEX refdata missing requested symbol: {req}")

        sym = str(item.get("symbol") or item.get("name"))
        tick = float(item.get("tick_size") or item.get("tickSize") or 0.0)
        lot = float(item.get("lot_size") or item.get("lotSize") or item.get("step_size") or 0.0)
        min_q = float(item.get("min_quantity") or item.get("minQuantity") or lot)
        otypes = [str(x).upper() for x in (item.get("order_types") or item.get("orderTypes") or [])]
        supports_alo = ("ALO" in otypes) or (not otypes)
        if tick <= 0 or lot <= 0:
            raise RuntimeError(f"Invalid QFEX tick/lot for {sym}: tick={tick}, lot={lot}")
        if not supports_alo:
            raise RuntimeError(f"QFEX symbol {sym} does not advertise ALO support: {otypes}")
        out[sym] = QfexInstrument(
            symbol=sym,
            base=base,
            tick_size=tick,
            lot_size=lot,
            min_qty=max(lot, min_q),
            supports_alo=supports_alo,
        )
    return out


async def fetch_lighter_markets(session: Any, qfex_map: Dict[str, QfexInstrument]) -> Dict[str, LighterMarket]:
    async with session.get(LIGHTER_DETAILS_URL, timeout=aiohttp.ClientTimeout(total=10)) as resp:
        resp.raise_for_status()
        raw = await resp.json()

    details = raw.get("order_book_details") or []
    active: Dict[str, Dict[str, Any]] = {}
    for item in details:
        if not isinstance(item, dict):
            continue
        if str(item.get("status", "active")).lower() != "active":
            continue
        sym = str(item.get("symbol") or "").strip().upper()
        if sym and isinstance(item.get("market_id"), int):
            active[sym] = item

    out: Dict[str, LighterMarket] = {}
    for q_sym, q_inst in qfex_map.items():
        cands = list(LIGHTER_SYMBOL_ALIASES.get(q_inst.base, ())) + [
            q_inst.base,
            f"{q_inst.base}-USD",
            q_sym,
        ]
        hit = None
        for c in cands:
            if c in active:
                hit = active[c]
                break
        if hit is None:
            raise RuntimeError(f"Lighter active market not found for QFEX {q_sym} (tried {cands})")
        out[q_sym] = LighterMarket(
            symbol=str(hit["symbol"]),
            market_id=int(hit["market_id"]),
            size_decimals=int(hit.get("supported_size_decimals", hit.get("size_decimals", 3))),
            price_decimals=int(hit.get("supported_price_decimals", hit.get("price_decimals", 3))),
            min_base_amount=float(hit.get("min_base_amount") or 0.0),
        )
    return out


# =============================================================================
# 6. Lighter 私有执行与查询客户端（仅 live 模式启用；绝不伪造成交）
# =============================================================================

class LighterLiveHedger:
    def __init__(self) -> None:
        import lighter

        self.sdk = lighter
        self.base_url = os.environ.get("LIGHTER_BASE_URL", LIGHTER_BASE_URL)
        self.account_index = int(os.environ["LIGHTER_ACCOUNT_INDEX"])
        self.api_key_index = int(os.environ["LIGHTER_API_KEY_INDEX"])
        private_key = os.environ["LIGHTER_API_PRIVATE_KEY"]
        self.client = lighter.SignerClient(
            url=self.base_url,
            account_index=self.account_index,
            api_private_keys={self.api_key_index: private_key},
        )
        self.account_api = lighter.AccountApi(self.client.api_client)
        err = self.client.check_client()
        if err:
            raise RuntimeError(f"Lighter SignerClient check failed: {err}")

    async def close(self) -> None:
        await self.client.close()

    def _auth_token(self) -> Optional[str]:
        token, auth_err = self.client.create_auth_token_with_expiry(api_key_index=self.api_key_index)
        if auth_err or not token:
            return None
        return str(token)

    async def query_order_status(self, market_id: int, cid: int) -> HedgeExecResult:
        """通过 REST 查询指定 client_order_index 的真实终态或活跃状态，绝不凭猜测写成交。"""
        token = self._auth_token()
        if not token:
            return HedgeExecResult(
                status=HedgeOrderState.UNKNOWN,
                filled_qty=D0,
                avg_px=0.0,
                info="auth_token_failed_on_query",
            )
        try:
            hist = await self.client.order_api.account_inactive_orders(
                authorization=token,
                account_index=self.account_index,
                limit=50,
                market_id=market_id,
                _request_timeout=2.0,
            )
            if getattr(hist, "code", None) == 200 and hist.orders:
                for o in hist.orders:
                    if o.client_order_index == cid and o.market_index == market_id:
                        f_qty = to_dec(o.filled_base_amount or 0)
                        f_quote = float(o.filled_quote_amount or 0.0)
                        avg_px = (f_quote / float(f_qty)) if f_qty > D0 else 0.0
                        st_raw = str(getattr(o, "status", "") or "").lower()
                        ex_ts, ex_ts_prec = normalize_epoch_ms_with_precision(
                            getattr(o, "timestamp", None)
                            or getattr(o, "updated_at", None)
                            or getattr(o, "created_at", None)
                        )
                        if st_raw == "filled":
                            state = HedgeOrderState.FILLED
                        elif st_raw.startswith("cancel"):
                            state = HedgeOrderState.CANCELED
                        elif st_raw.startswith("reject"):
                            state = HedgeOrderState.REJECTED
                        else:
                            state = HedgeOrderState.FILLED if f_qty > D0 else HedgeOrderState.CANCELED
                        return HedgeExecResult(
                            status=state,
                            filled_qty=f_qty,
                            avg_px=avg_px,
                            info=f"rest_inactive:{st_raw}",
                            exchange_fill_ts_ms=ex_ts,
                            exchange_fill_ts_precision=ex_ts_prec,
                            fill_id=f"l_ord_{market_id}_{cid}_{st_raw}_{f_qty}",
                        )
        except Exception as exc:
            return HedgeExecResult(
                status=HedgeOrderState.UNKNOWN,
                filled_qty=D0,
                avg_px=0.0,
                info=f"rest_query_err:{type(exc).__name__}",
            )

        try:
            act = await self.client.order_api.account_active_orders(
                authorization=token,
                account_index=self.account_index,
                market_id=market_id,
                _request_timeout=2.0,
            )
            if getattr(act, "code", None) == 200 and act.orders:
                for o in act.orders:
                    if o.client_order_index == cid and o.market_index == market_id:
                        f_qty = to_dec(o.filled_base_amount or 0)
                        f_quote = float(o.filled_quote_amount or 0.0)
                        avg_px = (f_quote / float(f_qty)) if f_qty > D0 else 0.0
                        state = HedgeOrderState.PARTIALLY_FILLED if f_qty > D0 else HedgeOrderState.PENDING_CONFIRM
                        return HedgeExecResult(
                            status=state,
                            filled_qty=f_qty,
                            avg_px=avg_px,
                            info="rest_active",
                        )
        except Exception as exc:
            return HedgeExecResult(
                status=HedgeOrderState.UNKNOWN,
                filled_qty=D0,
                avg_px=0.0,
                info=f"rest_active_err:{type(exc).__name__}",
            )

        return HedgeExecResult(
            status=HedgeOrderState.UNKNOWN,
            filled_qty=D0,
            avg_px=0.0,
            info="order_not_found_yet",
        )

    async def fetch_positions(self) -> Optional[Dict[int, Decimal]]:
        try:
            r = await self.account_api.account(
                by="index", value=str(self.account_index), _request_timeout=3.0
            )
            if getattr(r, "code", None) != 200 or not r.accounts:
                return None
            out: Dict[int, Decimal] = {}
            for p in r.accounts[0].positions:
                amt = to_dec(p.position or 0)
                sign = 1 if int(getattr(p, "sign", 1)) >= 0 else -1
                out[int(p.market_id)] = amt * sign
            return out
        except Exception as exc:
            logging.warning("Lighter fetch_positions failed: %s", exc)
            return None

    async def send_ioc_hedge(
        self,
        market: LighterMarket,
        cid: int,
        side: str,
        qty: Decimal,
        limit_px: float,
    ) -> HedgeExecResult:
        """发送 IOC 激进限价对冲单，绝不在鉴权失败或超时时伪造成交。"""
        s = self.client
        is_ask = side == "SELL"
        size_int = int(
            (qty * (Decimal(10) ** market.size_decimals)).to_integral_value(rounding=ROUND_HALF_UP)
        )
        px_int = int(
            (to_dec(limit_px) * (Decimal(10) ** market.price_decimals)).to_integral_value(
                rounding=ROUND_FLOOR if is_ask else ROUND_CEILING
            )
        )
        if size_int <= 0 or px_int <= 0:
            return HedgeExecResult(
                status=HedgeOrderState.REJECTED,
                filled_qty=D0,
                avg_px=0.0,
                info=f"invalid_scaled_order(size={size_int},px={px_int})",
            )

        try:
            _, resp, err = await asyncio.wait_for(
                s.create_order(
                    market_index=market.market_id,
                    client_order_index=cid,
                    base_amount=size_int,
                    price=px_int,
                    is_ask=is_ask,
                    order_type=s.ORDER_TYPE_LIMIT,
                    time_in_force=s.ORDER_TIME_IN_FORCE_IMMEDIATE_OR_CANCEL,
                    reduce_only=False,
                    order_expiry=0,
                    api_key_index=self.api_key_index,
                ),
                timeout=3.0,
            )
        except Exception as exc:
            # 提交阶段超时/断线 -> 结果未知，严禁视作拒单重发
            return HedgeExecResult(
                status=HedgeOrderState.UNKNOWN,
                filled_qty=D0,
                avg_px=0.0,
                info=f"submit_exception:{type(exc).__name__}",
            )

        if err or not resp or getattr(resp, "code", None) != 200:
            code = getattr(resp, "code", None)
            # 明确的同步 HTTP/业务拒单码
            if code is not None and 400 <= int(code) < 500:
                return HedgeExecResult(
                    status=HedgeOrderState.REJECTED,
                    filled_qty=D0,
                    avg_px=0.0,
                    info=f"submit_rejected:code={code}",
                )
            return HedgeExecResult(
                status=HedgeOrderState.UNKNOWN,
                filled_qty=D0,
                avg_px=0.0,
                info=f"submit_unconfirmed:code={code}",
            )

        # 轮询 REST 历史订单获取真实终态（覆盖 300ms 延迟）；若鉴权失败或超时一律标 UNKNOWN
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            await asyncio.sleep(0.15)
            res = await self.query_order_status(market.market_id, cid)
            if res.status.is_terminal:
                return res
            if res.info == "auth_token_failed_on_query":
                return HedgeExecResult(
                    status=HedgeOrderState.UNKNOWN,
                    filled_qty=D0,
                    avg_px=0.0,
                    info="ack_ok_but_auth_poll_failed",
                )
        return HedgeExecResult(
            status=HedgeOrderState.UNKNOWN,
            filled_qty=D0,
            avg_px=0.0,
            info="hedge_poll_timeout_3s",
        )


# =============================================================================
# 7. 主引擎（Shadow / Live 双模 + P0 串行对冲、敞口、真实损益与止损）
# =============================================================================

class QfexLighterArbEngine:
    def __init__(self, cfg: StrategyConfig, states: Dict[str, SymbolState]) -> None:
        self.cfg = cfg
        self.states = states
        self.by_market_id: Dict[int, SymbolState] = {
            st.lighter.market_id: st for st in states.values()
        }
        self.stop_event = asyncio.Event()
        self.rng = random.Random(cfg.seed)

        self.cfg.out_dir.mkdir(parents=True, exist_ok=True)
        self.ledger_path = self.cfg.out_dir / f"ledger_{cfg.mode}.jsonl"
        self.stop_loss = PersistentStopLoss(
            self.cfg.out_dir / f"stop_loss_{cfg.mode}.json",
            cfg.stop_loss_1h_usd,
            cfg.stop_loss_24h_usd,
        )
        self.stop_loss.assert_unlocked()

        self.exec_state = PersistentExecState(self.cfg.out_dir / f"exec_state_{cfg.mode}.json")
        self._restore_persisted_state()

        self.qfex_trade_ws: Any = None
        self.qfex_authenticated = False
        self.sub_order_responses = False
        self.sub_balances = False
        self.sub_positions = False
        self.lighter_hedger: Optional[Any] = None
        self.qfex_mds_connected = False
        self.lighter_ws_connected = False

        # 统计与损益追踪
        self.fill_count = 0
        self.qfex_fill_count = 0
        self.realized_spreads_bps: List[float] = []
        self.send_to_exchange_ms: List[int] = []
        self.exchange_to_confirm_ms: List[int] = []
        self.total_confirm_ms: List[int] = []
        self.slippages_bps: List[float] = []
        self.last_account_pnl_usd: float = 0.0
        self.cum_model_pnl_usd: float = 0.0
        self.peak_account_pnl_usd: float = 0.0
        self.max_dd_usd: float = 0.0
        self.shield_cancels = 0
        self.order_seq = 0
        self._hedge_tasks: Set[asyncio.Task[Any]] = set()

    def _restore_persisted_state(self) -> None:
        """重启恢复：加载持久化仓位与未完结在途对冲单。存在未完结在途单时冻结该标的新增风险等待核对。"""
        for sym, pos in self.exec_state.positions.items():
            st = self.states.get(sym)
            if st is None:
                continue
            st.q_qty = to_dec(pos.get("q_qty", "0"))
            st.l_qty = to_dec(pos.get("l_qty", "0"))
            st.qfex_ledger.start_qty = st.q_qty
            st.qfex_ledger.qty = st.q_qty
            st.lighter_ledger.start_qty = st.l_qty
            st.lighter_ledger.qty = st.l_qty

        for raw in self.exec_state.in_flight_hedges.values():
            try:
                order = InFlightHedgeOrder.from_dict(raw)
            except Exception:
                continue
            st = self.states.get(order.symbol)
            if st is None or order.status.is_terminal:
                continue
            # 崩溃前已发出但未确认终态的单子，重启后一律先置为 UNKNOWN，禁止重复发单
            order.status = HedgeOrderState.UNKNOWN
            order.last_info = "recovered_after_restart_needs_reconcile"
            st.active_hedges[order.client_order_index] = order
            st.risk_increasing_blocked = True
            logging.warning(
                "Recovered unresolved hedge cid=%s on %s; freezing new risk until reconciled",
                order.client_order_index, order.symbol,
            )

    def qfex_trade_ready(self) -> bool:
        if self.cfg.mode != "live":
            return True
        return (
            self.qfex_trade_ws is not None
            and self.qfex_authenticated
            and self.sub_order_responses
            and self.sub_positions
        )

    def total_inv_usd(self) -> float:
        return sum(st.q_inv_usd for st in self.states.values())

    def _next_cid(self, sym: str) -> str:
        self.order_seq += 1
        base = canonical_base(sym).lower()
        return f"qf_{base}_{now_ms()}_{self.order_seq}"

    def _next_lighter_cid(self) -> int:
        return secrets.randbelow(2**46 - 1) + 1

    def _append_ledger(self, record: Dict[str, Any]) -> None:
        record.setdefault("strategy_version", STRATEGY_VERSION)
        line = json.dumps(record, ensure_ascii=False)
        with self.ledger_path.open("a", encoding="utf-8") as fh:
            fh.write(line + "\n")
            fh.flush()
            os.fsync(fh.fileno())

    def _book_telemetry(self, st: SymbolState) -> Dict[str, Any]:
        now_m = time.monotonic()
        return {
            "q_bid": st.q_book.best_bid,
            "q_ask": st.q_book.best_ask,
            "q_book_age_ms": round((now_m - st.q_book.ts_mono) * 1000.0, 1) if st.q_book.ts_mono > 0 else None,
            "l_bid": st.l_book.best_bid,
            "l_ask": st.l_book.best_ask,
            "l_book_age_ms": round((now_m - st.l_book.ts_mono) * 1000.0, 1) if st.l_book.ts_mono > 0 else None,
        }

    # -------------------------------------------------------------------------
    # 独立账户损益核算与止损（2.4）
    # -------------------------------------------------------------------------

    def compute_account_pnl(self) -> Tuple[Optional[float], bool]:
        """汇总所有标的的两所真实损益（已实现 + 盯市 - 费用 + 资金费），绝不混入动态基差分数。"""
        total = 0.0
        reliable = True
        for st in self.states.values():
            if st.has_unknown_hedge:
                reliable = False
            q_mark = st.q_book.mid if st.q_book.valid else None
            l_mark = st.l_book.mid if st.l_book.valid else None
            qp = st.qfex_ledger.total_pnl_usd(q_mark)
            lp = st.lighter_ledger.total_pnl_usd(l_mark)
            if qp is None or lp is None:
                reliable = False
                continue
            total += qp + lp
        return (total if reliable else None), reliable

    async def _update_account_stop_loss(self) -> None:
        acct_pnl, reliable = self.compute_account_pnl()
        if not reliable or acct_pnl is None:
            for st in self.states.values():
                if st.has_unknown_hedge or (st.current_net_qty != D0 and st.mark_px <= 0.0):
                    st.risk_increasing_blocked = True
            return

        delta = acct_pnl - self.last_account_pnl_usd
        self.last_account_pnl_usd = acct_pnl
        self.peak_account_pnl_usd = max(self.peak_account_pnl_usd, acct_pnl)
        self.max_dd_usd = max(self.max_dd_usd, self.peak_account_pnl_usd - acct_pnl)

        if abs(delta) > 1e-9:
            locked, reason = self.stop_loss.record_pnl(delta)
            if locked:
                logging.critical("HARD STOP-LOSS TRIPPED (account PnL): %s", reason)
                self._append_ledger({
                    "record_type": "stop_loss_tripped",
                    "ts_ms": now_ms(),
                    "mode": self.cfg.mode,
                    "reason": reason,
                    "account_pnl_usd": round(acct_pnl, 6),
                })
                await self.cancel_all_qfex(reason)
                self.stop_event.set()

    # -------------------------------------------------------------------------
    # 持续净敞口与尾仓风控（2.3）
    # -------------------------------------------------------------------------

    async def evaluate_exposure(self, st: SymbolState, reason_trigger: str) -> None:
        """在成交/撤单/拒单/超时/断流/定时检查时重算净敞口，超限独立触发告警与风险阻断。"""
        ts = now_ms()
        net_qty = st.current_net_qty
        net_usd = st.unhedged_delta_usd
        proj_usd = st.projected_unhedged_usd
        abs_net = abs(net_qty)

        # 尾仓计时
        if abs_net > EPS_DEC and abs_net < st.lighter.min_qty_dec:
            if st.tail_since_ms is None:
                st.tail_since_ms = ts
        else:
            st.tail_since_ms = None

        threshold_usd = self.cfg.exposure_alert_usd
        if net_usd >= threshold_usd:
            direction = "LONG" if net_qty > D0 else "SHORT"
            if st.exposure_spell is None or st.exposure_spell.direction != direction:
                st.exposure_spell = ExposureSpell(
                    direction=direction,
                    start_ts_ms=ts,
                    max_usd=net_usd,
                    max_qty=abs_net,
                    alerted=False,
                )
            else:
                st.exposure_spell.max_usd = max(st.exposure_spell.max_usd, net_usd)
                st.exposure_spell.max_qty = max(st.exposure_spell.max_qty, abs_net)

            dur_ms = ts - st.exposure_spell.start_ts_ms
            uncovered_breach = proj_usd >= threshold_usd or st.has_unknown_hedge
            duration_breach = dur_ms >= int(self.cfg.exposure_alert_secs * 1000)
            if uncovered_breach or duration_breach:
                st.risk_increasing_blocked = True
                # 撤销同向增加风险的挂单
                if st.bid_order is not None and not st.bid_order.is_unwinding:
                    await self.cancel_qfex_order(st, "BUY", f"exposure_block:{reason_trigger}")
                if st.ask_order is not None and not st.ask_order.is_unwinding:
                    await self.cancel_qfex_order(st, "SELL", f"exposure_block:{reason_trigger}")

                if not st.exposure_spell.alerted:
                    st.exposure_spell.alerted = True
                    logging.warning(
                        "[EXPOSURE ALERT] %s dir=%s net_qty=%s net_usd=$%.2f proj_usd=$%.2f dur=%dms trigger=%s",
                        st.symbol, direction, net_qty, net_usd, proj_usd, dur_ms, reason_trigger,
                    )
                    self._append_ledger({
                        "record_type": "exposure_alert",
                        "ts_ms": ts,
                        "mode": self.cfg.mode,
                        "symbol": st.symbol,
                        "direction": direction,
                        "net_qty": str(net_qty),
                        "net_usd": round(net_usd, 4),
                        "in_flight_qty": str(st.in_flight_signed_qty),
                        "projected_net_usd": round(proj_usd, 4),
                        "start_ts_ms": st.exposure_spell.start_ts_ms,
                        "duration_ms": dur_ms,
                        "max_usd": round(st.exposure_spell.max_usd, 4),
                        "trigger": reason_trigger,
                        "has_unknown_hedge": st.has_unknown_hedge,
                    })
        else:
            if st.exposure_spell is not None:
                dur_ms = ts - st.exposure_spell.start_ts_ms
                self._append_ledger({
                    "record_type": "exposure_closed",
                    "ts_ms": ts,
                    "mode": self.cfg.mode,
                    "symbol": st.symbol,
                    "direction": st.exposure_spell.direction,
                    "start_ts_ms": st.exposure_spell.start_ts_ms,
                    "duration_ms": dur_ms,
                    "max_usd": round(st.exposure_spell.max_usd, 4),
                    "max_qty": str(st.exposure_spell.max_qty),
                    "end_reason": reason_trigger,
                })
                st.exposure_spell = None
            if not st.has_unknown_hedge and not st.halted:
                st.risk_increasing_blocked = False

    # -------------------------------------------------------------------------
    # QFEX 下单 / 撤单抽象（Shadow 与 Live 统一出口）
    # -------------------------------------------------------------------------

    async def place_qfex_alo(
        self, st: SymbolState, side: str, price: float, qty: float, edge_bps: float, is_unwinding: bool
    ) -> None:
        cid = self._next_cid(st.symbol)
        order = RestingOrder(
            client_order_id=cid,
            symbol=st.symbol,
            side=side,
            price=price,
            qty=qty,
            is_unwinding=is_unwinding,
            decision_edge_bps=edge_bps,
            decision_basis_bps=st.ewma_basis_bps or 0.0,
            placed_mono=time.monotonic(),
            placed_ts_ms=now_ms(),
        )
        if side == "BUY":
            st.bid_order = order
        else:
            st.ask_order = order
        st.last_quote_mono[side] = order.placed_mono

        if self.cfg.mode == "live" and self.qfex_trade_ws is not None:
            msg = {
                "type": "add_order",
                "params": {
                    "symbol": st.symbol,
                    "side": side,
                    "order_type": "ALO",
                    "order_time_in_force": "GTC",
                    "quantity": qty,
                    "price": price,
                    "client_order_id": cid,
                    "reduce_only": is_unwinding,
                },
            }
            await self.qfex_trade_ws.send(json.dumps(msg))
            logging.info(
                "[LIVE QUOTE] %s %s px=%s qty=%s edge=%.2fbp unwind=%s cid=%s",
                st.symbol, side, price, qty, edge_bps, is_unwinding, cid,
            )

    async def cancel_qfex_order(self, st: SymbolState, side: str, reason: str) -> None:
        order = st.bid_order if side == "BUY" else st.ask_order
        if order is None or order.pending_cancel:
            return
        order.pending_cancel = True
        order.cancel_sent_mono = time.monotonic()
        order.cancel_req_ts_ms = now_ms()
        if "jump" in reason or "deteriorated" in reason:
            self.shield_cancels += 1

        if self.cfg.mode == "live" and self.qfex_trade_ws is not None:
            use_oid = bool(order.order_id)
            msg = {
                "type": "cancel_order",
                "params": {
                    "order_id": order.order_id if use_oid else order.client_order_id,
                    "symbol": st.symbol,
                    "cancel_order_id_type": "order_id" if use_oid else "client_order_id",
                },
            }
            try:
                await self.qfex_trade_ws.send(json.dumps(msg))
            except Exception as exc:
                logging.warning("cancel_order send failed for %s: %s", order.client_order_id, exc)
        else:
            if side == "BUY":
                st.bid_order = None
            else:
                st.ask_order = None

    async def cancel_all_qfex(self, reason: str) -> None:
        logging.warning("CANCEL ALL QFEX ORDERS: reason=%s", reason)
        for st in self.states.values():
            if self.cfg.mode == "live" and self.qfex_trade_ws is not None:
                try:
                    await self.qfex_trade_ws.send(
                        json.dumps({"type": "cancel_all_orders", "params": {"symbol": st.symbol}})
                    )
                except Exception:
                    pass
            st.bid_order = None
            st.ask_order = None

    # -------------------------------------------------------------------------
    # P0 串行对冲状态机（2.1 & 2.2）
    # -------------------------------------------------------------------------

    def _spawn_hedge(
        self,
        st: SymbolState,
        order: RestingOrder,
        fill_qty: Decimal,
        fill_px: float,
        trade_id: Optional[str] = None,
    ) -> None:
        task = asyncio.create_task(
            self.on_qfex_fill_and_maybe_hedge(st, order, fill_qty, fill_px, trade_id=trade_id)
        )
        self._hedge_tasks.add(task)
        task.add_done_callback(self._hedge_tasks.discard)

    async def on_qfex_fill_and_maybe_hedge(
        self,
        st: SymbolState,
        order: RestingOrder,
        fill_qty: Decimal,
        fill_px: float,
        trade_id: Optional[str] = None,
    ) -> Optional[InFlightHedgeOrder]:
        """同一标的单入口：串行记账 QFEX 成交 -> 落盘留痕 -> 计算扣减在途后的新增对冲量 -> 持久化在途单 -> 锁外发单。"""
        hedge_order: Optional[InFlightHedgeOrder] = None
        fill_ts_ms = now_ms()
        event_id = trade_id or f"qfill_{order.client_order_id}_{fill_ts_ms}"

        async with st.state_lock:
            pre_q = st.q_qty
            pre_l = st.l_qty
            signed_q = fill_qty if order.side == "BUY" else -fill_qty
            st.q_qty += signed_q
            st.qfex_ledger.record_fill(order.side, fill_qty, fill_px, fee_usd=0.0)
            self.qfex_fill_count += 1

            if abs(pre_q) <= EPS_DEC and abs(st.q_qty) > EPS_DEC:
                st.inv_open_mono = time.monotonic()
            elif abs(st.q_qty) <= EPS_DEC:
                st.inv_open_mono = None

            self.exec_state.update_position(st.symbol, st.q_qty, st.l_qty)

            hedge_side, hedge_qty, raw_needed = st.compute_new_hedge_target()
            in_flight_before = st.in_flight_signed_qty
            projected_before = st.projected_net_qty

            # 每笔 QFEX 成交在最小数量判断前必须落盘留痕（2.3）
            tail_wait_ms = (fill_ts_ms - st.tail_since_ms) if st.tail_since_ms is not None else 0
            q_rec: Dict[str, Any] = {
                "record_type": "qfex_fill",
                "ts_ms": fill_ts_ms,
                "mode": self.cfg.mode,
                "symbol": st.symbol,
                "event_id": event_id,
                "qfex_client_order_id": order.client_order_id,
                "qfex_order_id": order.order_id,
                "qfex_trade_id": trade_id,
                "order_placed_ts_ms": order.placed_ts_ms,
                "order_age_ms": max(0, fill_ts_ms - order.placed_ts_ms) if order.placed_ts_ms > 0 else None,
                "cancel_req_ts_ms": order.cancel_req_ts_ms,
                "cancel_to_fill_ms": (
                    (fill_ts_ms - order.cancel_req_ts_ms) if order.cancel_req_ts_ms is not None else None
                ),
                "side": order.side,
                "is_unwinding": order.is_unwinding,
                "qfex_fill_px": fill_px,
                "qfex_fill_qty": str(fill_qty),
                "pre_q_qty": str(pre_q),
                "post_q_qty": str(st.q_qty),
                "l_qty": str(pre_l),
                "in_flight_rem_qty": str(in_flight_before),
                "projected_net_qty": str(projected_before),
                "ewma_basis_bps": round(order.decision_basis_bps, 4),
                "pre_edge_bps": round(order.decision_edge_bps, 4),
                "tail_wait_ms": tail_wait_ms,
                "remaining_unhedged_usd": round(st.unhedged_delta_usd, 4),
                **self._book_telemetry(st),
            }

            if st.has_unknown_hedge:
                q_rec["hedge_action"] = "blocked_unknown_hedge"
                self._append_ledger(q_rec)
            elif hedge_side is None or hedge_qty <= D0:
                q_rec["hedge_action"] = "below_min_qty_or_covered"
                q_rec["raw_needed_qty"] = str(raw_needed)
                self._append_ledger(q_rec)
            else:
                cid = self._next_lighter_cid()
                ref_px = st.l_book.best_ask if hedge_side == "BUY" else st.l_book.best_bid
                if ref_px <= 0.0:
                    ref_px = fill_px
                decision_l_px = (
                    st.l_book.vwap_for_usd(hedge_side, float(hedge_qty) * fill_px) or ref_px
                )
                slip_mult = (
                    (1.0 + self.cfg.hedge_slippage_cap_bps / 10000.0)
                    if hedge_side == "BUY"
                    else (1.0 - self.cfg.hedge_slippage_cap_bps / 10000.0)
                )
                limit_px = ref_px * slip_mult
                signed_req = hedge_qty if hedge_side == "BUY" else -hedge_qty

                hedge_order = InFlightHedgeOrder(
                    client_order_index=cid,
                    symbol=st.symbol,
                    market_id=st.lighter.market_id,
                    side=hedge_side,
                    signed_requested_qty=signed_req,
                    signed_filled_qty=D0,
                    status=HedgeOrderState.UNSENT,
                    ref_px=ref_px,
                    limit_px=limit_px,
                    decision_l_px=decision_l_px,
                    trigger_q_px=fill_px,
                    decision_edge_bps=order.decision_edge_bps,
                    decision_basis_bps=order.decision_basis_bps,
                    is_unwinding=order.is_unwinding,
                    send_ts_ms=now_ms(),
                    trigger_event_id=event_id,
                )
                # 发单前先登记并持久化客户订单号与有符号在途数量
                st.active_hedges[cid] = hedge_order
                self.exec_state.upsert_hedge(hedge_order)

                q_rec["hedge_action"] = "dispatched"
                q_rec["lighter_cid"] = cid
                q_rec["hedge_side"] = hedge_side
                q_rec["hedge_qty"] = str(hedge_qty)
                self._append_ledger(q_rec)

        await self.evaluate_exposure(st, "qfex_fill")

        if hedge_order is not None:
            await self._dispatch_hedge_order(st, hedge_order)
        return hedge_order

    async def _dispatch_hedge_order(self, st: SymbolState, hedge: InFlightHedgeOrder) -> None:
        """在锁外发送 Lighter 对冲单，收到回执后再通过单一串行入口更新状态。"""
        async with st.state_lock:
            if hedge.status == HedgeOrderState.UNSENT:
                hedge.status = HedgeOrderState.PENDING_CONFIRM
                hedge.send_ts_ms = now_ms()
                self.exec_state.upsert_hedge(hedge)

        qty_abs = abs(hedge.signed_requested_qty)
        if self.cfg.mode == "shadow":
            await asyncio.sleep(self.cfg.shadow_hedge_delay_secs)
            ex_ts = now_ms()
            hedge_px = (
                st.l_book.vwap_for_usd(hedge.side, float(qty_abs) * hedge.trigger_q_px)
                or (st.l_book.best_ask if hedge.side == "BUY" else st.l_book.best_bid)
                or hedge.decision_l_px
                or hedge.trigger_q_px
            )
            res = HedgeExecResult(
                status=HedgeOrderState.FILLED,
                filled_qty=qty_abs,
                avg_px=hedge_px,
                info="shadow_450ms_vwap",
                exchange_fill_ts_ms=ex_ts,
                exchange_fill_ts_precision="ms",
                fill_id=f"shadow_{hedge.client_order_index}",
            )
        else:
            assert self.lighter_hedger is not None
            res = await self.lighter_hedger.send_ioc_hedge(
                st.lighter, hedge.client_order_index, hedge.side, qty_abs, hedge.limit_px
            )

        await self.apply_lighter_hedge_update(
            st,
            cid=hedge.client_order_index,
            status=res.status,
            filled_qty=res.filled_qty,
            avg_px=res.avg_px,
            info=res.info,
            exchange_fill_ts_ms=res.exchange_fill_ts_ms,
            exchange_fill_ts_precision=res.exchange_fill_ts_precision,
            fill_id=res.fill_id,
            is_cumulative=True,
        )

    async def apply_lighter_hedge_update(
        self,
        st: SymbolState,
        cid: int,
        status: HedgeOrderState,
        filled_qty: Decimal,
        avg_px: float,
        info: str = "",
        exchange_fill_ts_ms: Optional[int] = None,
        exchange_fill_ts_precision: Optional[str] = None,
        fill_id: Optional[str] = None,
        is_cumulative: bool = True,
    ) -> None:
        """统一去重入口（Lighter 私有流与 REST 轮询共用）：部分成交转仓位、终态释放余量、UNKNOWN 冻结查证。"""
        confirm_ts_ms = now_ms()
        retry_order: Optional[InFlightHedgeOrder] = None

        async with st.state_lock:
            hedge = st.active_hedges.get(cid)
            if hedge is None:
                return

            if fill_id and not self.exec_state.mark_lighter_fill_seen(fill_id):
                return

            pre_l = st.l_qty
            prev_filled_abs = abs(hedge.signed_filled_qty)
            if is_cumulative:
                new_filled_abs = max(prev_filled_abs, min(abs(hedge.signed_requested_qty), max(D0, filled_qty)))
            else:
                new_filled_abs = min(abs(hedge.signed_requested_qty), prev_filled_abs + max(D0, filled_qty))
            delta_abs = new_filled_abs - prev_filled_abs

            if delta_abs > EPS_DEC and avg_px > 0.0:
                signed_delta = delta_abs if hedge.side == "BUY" else -delta_abs
                hedge.signed_filled_qty += signed_delta
                hedge.avg_fill_px = avg_px
                st.l_qty += signed_delta
                st.lighter_ledger.record_fill(hedge.side, delta_abs, avg_px, fee_usd=0.0)
                self.exec_state.update_position(st.symbol, st.q_qty, st.l_qty)

            hedge.status = status
            hedge.last_info = info
            if exchange_fill_ts_ms is not None:
                hedge.exchange_fill_ts_ms = exchange_fill_ts_ms
                hedge.exchange_fill_ts_precision = (
                    exchange_fill_ts_precision
                    if exchange_fill_ts_precision and exchange_fill_ts_precision != "missing"
                    else "ms"
                )
            elif exchange_fill_ts_precision is not None:
                hedge.exchange_fill_ts_precision = exchange_fill_ts_precision
            hedge.local_confirm_ts_ms = confirm_ts_ms

            if status == HedgeOrderState.UNKNOWN:
                st.risk_increasing_blocked = True
                self.exec_state.upsert_hedge(hedge)
                self._append_ledger({
                    "record_type": "hedge_unknown",
                    "ts_ms": confirm_ts_ms,
                    "mode": self.cfg.mode,
                    "symbol": st.symbol,
                    "lighter_cid": cid,
                    "side": hedge.side,
                    "requested_qty": str(abs(hedge.signed_requested_qty)),
                    "filled_qty": str(abs(hedge.signed_filled_qty)),
                    "info": info,
                    "q_qty": str(st.q_qty),
                    "l_qty": str(st.l_qty),
                })
                logging.error(
                    "[HEDGE UNKNOWN] %s cid=%s info=%s -> freezing new risk; will reconcile before any retry",
                    st.symbol, cid, info,
                )
            else:
                self.exec_state.upsert_hedge(hedge)
                if status.is_terminal:
                    st.active_hedges.pop(cid, None)

                if delta_abs > EPS_DEC and avg_px > 0.0:
                    # 拆分三个独立时间点（发单 / 交易所成交 / 本地确认）；秒级时间戳标记精度受限，不用于撮合延迟相减
                    ts_prec = hedge.exchange_fill_ts_precision
                    ts_precision_limited = ts_prec == "s"
                    has_ms_exchange_ts = (
                        hedge.exchange_fill_ts_ms is not None
                        and ts_prec in ("ms", "us", "ns")
                    )
                    s2e = (
                        (hedge.exchange_fill_ts_ms - hedge.send_ts_ms)
                        if has_ms_exchange_ts
                        else None
                    )
                    e2c = (
                        (confirm_ts_ms - hedge.exchange_fill_ts_ms)
                        if has_ms_exchange_ts
                        else None
                    )
                    tot_ms = confirm_ts_ms - hedge.send_ts_ms
                    if s2e is not None:
                        self.send_to_exchange_ms.append(s2e)
                    if e2c is not None:
                        self.exchange_to_confirm_ms.append(e2c)
                    self.total_confirm_ms.append(tot_ms)

                    # 模型分数（含动态基差）与真实账户损益分列（2.4）
                    basis = hedge.decision_basis_bps
                    q_px = hedge.trigger_q_px or avg_px
                    if hedge.side == "SELL":  # QFEX BUY, Lighter SELL
                        model_spread_bps = (avg_px - q_px) / q_px * 10000.0 + basis
                        raw_spread_bps = (avg_px - q_px) / q_px * 10000.0
                        slip_bps = (
                            (hedge.decision_l_px - avg_px) / hedge.decision_l_px * 10000.0
                            if hedge.decision_l_px > 0
                            else 0.0
                        )
                    else:  # QFEX SELL, Lighter BUY
                        model_spread_bps = (q_px - avg_px) / q_px * 10000.0 - basis
                        raw_spread_bps = (q_px - avg_px) / q_px * 10000.0
                        slip_bps = (
                            (avg_px - hedge.decision_l_px) / hedge.decision_l_px * 10000.0
                            if hedge.decision_l_px > 0
                            else 0.0
                        )

                    notional = float(delta_abs) * q_px
                    model_pnl_usd = notional * (model_spread_bps / 10000.0)
                    self.fill_count += 1
                    self.realized_spreads_bps.append(model_spread_bps)
                    self.slippages_bps.append(slip_bps)
                    self.cum_model_pnl_usd += model_pnl_usd

                    acct_pnl, reliable = self.compute_account_pnl()
                    self._append_ledger({
                        "record_type": "hedge_fill",
                        "ts_ms": confirm_ts_ms,
                        "mode": self.cfg.mode,
                        "symbol": st.symbol,
                        "event_id": hedge.trigger_event_id,
                        "lighter_cid": cid,
                        "side": "BUY" if hedge.side == "SELL" else "SELL",
                        "hedge_side": hedge.side,
                        "is_unwinding": hedge.is_unwinding,
                        "ewma_basis_bps": round(basis, 4),
                        "pre_edge_bps": round(hedge.decision_edge_bps, 4),
                        "qfex_fill_px": q_px,
                        "lighter_hedge_send_ts": hedge.send_ts_ms,
                        "lighter_exchange_fill_ts": hedge.exchange_fill_ts_ms,
                        "lighter_exchange_fill_ts_precision": ts_prec,
                        "lighter_exchange_ts_precision_limited": ts_precision_limited,
                        "lighter_local_confirm_ts": confirm_ts_ms,
                        "lighter_hedge_fill_ts": confirm_ts_ms,
                        "send_to_exchange_ms": s2e,
                        "exchange_to_confirm_ms": e2c,
                        "hedge_latency_ms": tot_ms,
                        "lighter_hedge_px": round(avg_px, 6),
                        "lighter_hedge_qty": float(delta_abs),
                        "realized_spread_bps": round(model_spread_bps, 4),
                        "raw_spread_bps": round(raw_spread_bps, 4),
                        "slippage_vs_decision_bps": round(slip_bps, 4),
                        "model_score_usd": round(model_pnl_usd, 6),
                        "account_pnl_usd": round(acct_pnl, 6) if acct_pnl is not None else None,
                        "account_pnl_reliable": reliable,
                        "pre_l_qty": str(pre_l),
                        "post_l_qty": str(st.l_qty),
                        "q_qty": str(st.q_qty),
                        "in_flight_rem_qty": str(st.in_flight_signed_qty),
                        "unhedged_delta_usd": round(st.unhedged_delta_usd, 4),
                        "retry_count": hedge.retry_count,
                        "hedge_info": info,
                        "qfex_venue_ledger": st.qfex_ledger.snapshot(st.q_book.mid if st.q_book.valid else None),
                        "lighter_venue_ledger": st.lighter_ledger.snapshot(st.l_book.mid if st.l_book.valid else None),
                    })
                    logging.info(
                        "[HEDGE #%d] %s %s qty=%s l_px=%.4f model=%.2fbp raw=%.2fbp slip=%.2fbp tot=%dms net_usd=$%.2f",
                        self.fill_count, st.symbol, hedge.side, delta_abs, avg_px,
                        model_spread_bps, raw_spread_bps, slip_bps, tot_ms, st.unhedged_delta_usd,
                    )

                # 仅在确认 CANCELED / REJECTED（绝非 UNKNOWN）且未超重试次数与累计追价上限时，重新计算净差额补单
                if status in (HedgeOrderState.CANCELED, HedgeOrderState.REJECTED):
                    new_side, new_qty, _ = st.compute_new_hedge_target()
                    if (
                        new_side is not None
                        and new_qty > D0
                        and hedge.retry_count < self.cfg.max_hedge_retries
                    ):
                        ref_px2 = st.l_book.best_ask if new_side == "BUY" else st.l_book.best_bid
                        if ref_px2 <= 0.0:
                            ref_px2 = hedge.ref_px
                        chase_bps = (
                            ((ref_px2 - hedge.decision_l_px) / hedge.decision_l_px * 10000.0)
                            if (new_side == "BUY" and hedge.decision_l_px > 0)
                            else (
                                ((hedge.decision_l_px - ref_px2) / hedge.decision_l_px * 10000.0)
                                if (new_side == "SELL" and hedge.decision_l_px > 0)
                                else 0.0
                            )
                        )
                        if chase_bps <= self.cfg.max_retry_chase_bps:
                            rem_cap = max(1.0, self.cfg.max_retry_chase_bps - max(0.0, chase_bps))
                            slip_mult = (
                                (1.0 + rem_cap / 10000.0)
                                if new_side == "BUY"
                                else (1.0 - rem_cap / 10000.0)
                            )
                            new_cid = self._next_lighter_cid()
                            retry_order = InFlightHedgeOrder(
                                client_order_index=new_cid,
                                symbol=st.symbol,
                                market_id=st.lighter.market_id,
                                side=new_side,
                                signed_requested_qty=new_qty if new_side == "BUY" else -new_qty,
                                status=HedgeOrderState.UNSENT,
                                ref_px=ref_px2,
                                limit_px=ref_px2 * slip_mult,
                                decision_l_px=hedge.decision_l_px,
                                trigger_q_px=hedge.trigger_q_px,
                                decision_edge_bps=hedge.decision_edge_bps,
                                decision_basis_bps=hedge.decision_basis_bps,
                                is_unwinding=hedge.is_unwinding,
                                send_ts_ms=now_ms(),
                                retry_count=hedge.retry_count + 1,
                                cumulative_chase_bps=max(0.0, chase_bps),
                                trigger_event_id=hedge.trigger_event_id,
                            )
                            st.active_hedges[new_cid] = retry_order
                            self.exec_state.upsert_hedge(retry_order)
                            self._append_ledger({
                                "record_type": "hedge_retry_dispatched",
                                "ts_ms": now_ms(),
                                "symbol": st.symbol,
                                "prev_cid": cid,
                                "new_cid": new_cid,
                                "side": new_side,
                                "qty": str(new_qty),
                                "chase_bps": round(chase_bps, 3),
                                "retry_reason": f"confirmed_{status.value.lower()}",
                            })
                        else:
                            logging.warning(
                                "[RETRY BLOCKED] %s chase_bps=%.2f > cap=%.2f",
                                st.symbol, chase_bps, self.cfg.max_retry_chase_bps,
                            )

        await self.evaluate_exposure(st, f"hedge_{status.value.lower()}")
        await self._update_account_stop_loss()

        if retry_order is not None:
            await self._dispatch_hedge_order(st, retry_order)

    async def reconcile_unknown_hedges(self) -> None:
        """定时查证所有 UNKNOWN 在途对冲单（重启恢复 / 鉴权失败 / 超时）。"""
        if self.cfg.mode != "live" or self.lighter_hedger is None:
            return
        for st in self.states.values():
            unknowns = [
                o for o in list(st.active_hedges.values()) if o.status == HedgeOrderState.UNKNOWN
            ]
            for h in unknowns:
                res = await self.lighter_hedger.query_order_status(h.market_id, h.client_order_index)
                if res.status != HedgeOrderState.UNKNOWN:
                    await self.apply_lighter_hedge_update(
                        st,
                        cid=h.client_order_index,
                        status=res.status,
                        filled_qty=res.filled_qty,
                        avg_px=res.avg_px,
                        info=f"reconciled:{res.info}",
                        exchange_fill_ts_ms=res.exchange_fill_ts_ms,
                        exchange_fill_ts_precision=res.exchange_fill_ts_precision,
                        fill_id=res.fill_id,
                        is_cumulative=True,
                    )

    # -------------------------------------------------------------------------
    # 核心事件处理：Lighter WS 快锚 / QFEX MDS / QFEX Trade WS
    # -------------------------------------------------------------------------

    async def on_lighter_book_update(self, st: SymbolState, now_mono: float) -> None:
        cancel_bid, cancel_ask = st.record_lighter_mid_and_check_jump(now_mono)
        if cancel_bid and st.bid_order is not None:
            await self.cancel_qfex_order(st, "BUY", "lighter_jump_down")
        if cancel_ask and st.ask_order is not None:
            await self.cancel_qfex_order(st, "SELL", "lighter_jump_up")

        for side, order in (("BUY", st.bid_order), ("SELL", st.ask_order)):
            if order is not None:
                reason = st.should_cancel_resting(order, now_mono)
                if reason:
                    await self.cancel_qfex_order(st, side, reason)

    async def evaluate_quotes(self, st: SymbolState, now_mono: float) -> None:
        if not (self.qfex_mds_connected and self.lighter_ws_connected and self.qfex_trade_ready()):
            return
        total_inv = self.total_inv_usd()
        for side in ("BUY", "SELL"):
            resting = st.bid_order if side == "BUY" else st.ask_order
            if resting is not None:
                reason = st.should_cancel_resting(resting, now_mono)
                if reason:
                    await self.cancel_qfex_order(st, side, reason)
                continue

            if (now_mono - st.last_quote_mono[side]) * 1000.0 < self.cfg.min_requote_ms:
                continue
            dq = st.desired_quote(side, now_mono, total_inv)
            if dq is not None:
                px, qty, edge, unwinding = dq
                await self.place_qfex_alo(st, side, px, qty, edge, unwinding)
                if not unwinding:
                    total_inv += qty * px

    async def on_qfex_public_trade(self, st: SymbolState, trade_px: float, trade_qty: float, trade_side: str) -> None:
        """Shadow 模式：当 QFEX 公开成交穿过或打中模拟挂单时，按 L1 排队概率判定成交并触发 450ms 对冲。"""
        if self.cfg.mode != "shadow" or trade_px <= 0.0 or trade_qty <= 0.0:
            return

        if st.bid_order is not None and not st.bid_order.pending_cancel:
            order = st.bid_order
            crossed = trade_px < order.price
            touched = trade_px <= order.price and trade_side in ("SELL", "")
            if crossed or touched:
                l1_usd = max(0.0, st.q_book.best_bid * st.q_book.best_bid_qty)
                order_usd = order.qty * order.price
                fill_prob = 1.0 if crossed else (order_usd / (order_usd + 0.5 * l1_usd) if (order_usd + l1_usd) > 0 else 0.5)
                if self.rng.random() <= fill_prob:
                    st.bid_order = None
                    fill_qty = quantize_dec(
                        min(to_dec(order.qty), max(st.qfex.min_qty_dec, to_dec(trade_qty))),
                        st.qfex.lot_size_dec,
                        ROUND_DOWN,
                    )
                    if fill_qty > D0:
                        self._spawn_hedge(st, order, fill_qty, order.price)

        if st.ask_order is not None and not st.ask_order.pending_cancel:
            order = st.ask_order
            crossed = trade_px > order.price
            touched = trade_px >= order.price and trade_side in ("BUY", "")
            if crossed or touched:
                l1_usd = max(0.0, st.q_book.best_ask * st.q_book.best_ask_qty)
                order_usd = order.qty * order.price
                fill_prob = 1.0 if crossed else (order_usd / (order_usd + 0.5 * l1_usd) if (order_usd + l1_usd) > 0 else 0.5)
                if self.rng.random() <= fill_prob:
                    st.ask_order = None
                    fill_qty = quantize_dec(
                        min(to_dec(order.qty), max(st.qfex.min_qty_dec, to_dec(trade_qty))),
                        st.qfex.lot_size_dec,
                        ROUND_DOWN,
                    )
                    if fill_qty > D0:
                        self._spawn_hedge(st, order, fill_qty, order.price)

    # -------------------------------------------------------------------------
    # WS 协程：Lighter Public / QFEX MDS / QFEX Private Trade / 1s 定时循环
    # -------------------------------------------------------------------------

    async def _run_lighter_ws(self) -> None:
        while not self.stop_event.is_set():
            try:
                async with websockets.connect(LIGHTER_WS_URL, ping_interval=20, ping_timeout=10) as ws:
                    self.lighter_ws_connected = True
                    logging.info("Lighter WS connected (%d markets)", len(self.by_market_id))
                    for mid in self.by_market_id:
                        await ws.send(json.dumps({"type": "subscribe", "channel": f"order_book/{mid}"}))

                    async for raw in ws:
                        if self.stop_event.is_set():
                            break
                        msg = json.loads(raw)
                        mtype = str(msg.get("type", ""))
                        if mtype == "ping":
                            await ws.send(json.dumps({"type": "pong"}))
                            continue
                        ch = str(msg.get("channel", ""))
                        if not (ch.startswith("order_book:") or ch.startswith("order_book/")):
                            continue
                        sep = ":" if ":" in ch else "/"
                        try:
                            mid = int(ch.split(sep, 1)[1])
                        except (IndexError, ValueError):
                            continue
                        st = self.by_market_id.get(mid)
                        if st is None:
                            continue
                        ob = msg.get("order_book") or msg.get("data") or {}
                        bids = parse_book_levels(ob.get("bids"))
                        asks = parse_book_levels(ob.get("asks"))
                        is_snap = mtype.startswith("subscribed")
                        now_mono = time.monotonic()
                        st.l_book.apply_update(bids, asks, is_snapshot=is_snap, ts_mono=now_mono)
                        await self.on_lighter_book_update(st, now_mono)
            except Exception as exc:
                logging.warning("Lighter WS disconnected: %s", exc)
            finally:
                self.lighter_ws_connected = False
                for st in self.states.values():
                    st.l_book.clear()
                await self.cancel_all_qfex("lighter_ws_disconnected")
            if not self.stop_event.is_set():
                await asyncio.sleep(1.5)

    async def _run_qfex_mds_ws(self) -> None:
        symbols = list(self.states.keys())
        while not self.stop_event.is_set():
            try:
                async with websockets.connect(QFEX_MDS_WS_URL, ping_interval=20, ping_timeout=10) as ws:
                    self.qfex_mds_connected = True
                    logging.info("QFEX MDS WS connected (%s)", ",".join(symbols))
                    await ws.send(
                        json.dumps({
                            "type": "subscribe",
                            "channels": ["level2", "trade"],
                            "symbols": symbols,
                        })
                    )

                    async for raw in ws:
                        if self.stop_event.is_set():
                            break
                        msg = json.loads(raw)
                        payload = msg.get("data") if isinstance(msg.get("data"), dict) else msg
                        sym = str(payload.get("symbol") or msg.get("symbol") or "").strip()
                        st = self.states.get(sym)
                        if st is None:
                            continue
                        now_mono = time.monotonic()

                        bids = parse_book_levels(payload.get("bids") or payload.get("bid"))
                        asks = parse_book_levels(payload.get("asks") or payload.get("ask"))
                        if bids and asks:
                            bb = max(((p, s) for p, s in bids if s > 0), key=lambda x: x[0], default=(0.0, 0.0))
                            ba = min(((p, s) for p, s in asks if s > 0), key=lambda x: x[0], default=(0.0, 0.0))
                            if bb[0] > 0 and ba[0] > bb[0]:
                                st.q_book = QfexBbo(bb[0], bb[1], ba[0], ba[1], now_mono)
                                await self.evaluate_quotes(st, now_mono)
                            continue

                        mtype = str(msg.get("type") or msg.get("channel") or "").lower()
                        if "trade" in mtype or "price" in payload:
                            trades = payload.get("trades") if isinstance(payload.get("trades"), list) else [payload]
                            for t in trades:
                                if not isinstance(t, dict):
                                    continue
                                px = float(t.get("price") or t.get("px") or 0.0)
                                qty = float(t.get("quantity") or t.get("size") or t.get("qty") or 0.0)
                                side = str(t.get("side") or "").upper()
                                if px > 0 and qty > 0:
                                    await self.on_qfex_public_trade(st, px, qty, side)
            except Exception as exc:
                logging.warning("QFEX MDS WS disconnected: %s", exc)
            finally:
                self.qfex_mds_connected = False
                for st in self.states.values():
                    st.q_book = QfexBbo()
                await self.cancel_all_qfex("qfex_mds_disconnected")
            if not self.stop_event.is_set():
                await asyncio.sleep(1.5)

    async def _run_qfex_trade_ws(self) -> None:
        api_key = os.environ["QFEX_API_KEY"]
        api_secret = os.environ["QFEX_API_SECRET"]
        ws_url = f"{QFEX_TRADE_WS_BASE}?api_key={api_key}"

        while not self.stop_event.is_set():
            try:
                async with websockets.connect(ws_url, ping_interval=20, ping_timeout=10) as ws:
                    self.qfex_trade_ws = ws
                    self.qfex_authenticated = False
                    self.sub_order_responses = False
                    self.sub_balances = False
                    self.sub_positions = False

                    nonce = secrets.token_hex(16)
                    unix_ts = int(time.time())
                    sig = hmac.new(
                        api_secret.encode("utf-8"),
                        f"{nonce}:{unix_ts}".encode("utf-8"),
                        hashlib.sha256,
                    ).hexdigest()
                    await ws.send(json.dumps({
                        "type": "auth",
                        "params": {
                            "hmac": {
                                "public_key": api_key,
                                "nonce": nonce,
                                "unix_ts": unix_ts,
                                "signature": sig,
                            }
                        },
                    }))
                    await ws.send(json.dumps({
                        "type": "cancel_on_disconnect",
                        "params": {"cancel_on_disconnect": True},
                    }))
                    await ws.send(json.dumps({
                        "type": "subscribe",
                        "params": {"channels": ["order_responses", "balances", "positions"]},
                    }))
                    for sym in self.states:
                        await ws.send(json.dumps({
                            "type": "cancel_all_orders",
                            "params": {"symbol": sym},
                        }))
                    logging.info("QFEX Trade WS handshake sent (waiting for auth + order_responses/positions ACK)")

                    async for raw in ws:
                        if self.stop_event.is_set():
                            break
                        msg = json.loads(raw)
                        retry_cancel = self._handle_qfex_trade_msg(msg)
                        if retry_cancel is not None:
                            sym, oid = retry_cancel
                            await ws.send(json.dumps({
                                "type": "cancel_order",
                                "params": {
                                    "order_id": oid,
                                    "symbol": sym,
                                    "cancel_order_id_type": "order_id",
                                },
                            }))
            except Exception as exc:
                logging.warning("QFEX Trade WS disconnected: %s", exc)
            finally:
                self.qfex_trade_ws = None
                self.qfex_authenticated = False
                self.sub_order_responses = False
                self.sub_balances = False
                self.sub_positions = False
                for st in self.states.values():
                    st.bid_order = None
                    st.ask_order = None
            if not self.stop_event.is_set():
                await asyncio.sleep(2.0)

    def _find_resting_order(
        self, sym: str, cid: str, oid: str, side: str
    ) -> Tuple[Optional[SymbolState], Optional[RestingOrder]]:
        candidates = [self.states[sym]] if sym in self.states else list(self.states.values())
        for st in candidates:
            for o in (st.bid_order, st.ask_order):
                if o is None:
                    continue
                if cid and o.client_order_id == cid:
                    return st, o
                if oid and o.order_id and o.order_id == oid:
                    return st, o
        if sym in self.states and side in ("BUY", "SELL"):
            st = self.states[sym]
            o = st.bid_order if side == "BUY" else st.ask_order
            if o is not None and (not cid or o.client_order_id == cid):
                return st, o
        return None, None

    def _clear_resting_order(self, st: SymbolState, order: RestingOrder) -> None:
        if st.bid_order is order:
            st.bid_order = None
        elif st.ask_order is order:
            st.ask_order = None

    def _apply_order_response(
        self, ord_obj: Dict[str, Any], from_snapshot: bool
    ) -> Optional[Tuple[str, str]]:
        sym = str(ord_obj.get("symbol") or "")
        cid = str(ord_obj.get("client_order_id") or ord_obj.get("clientOrderId") or "")
        oid = str(ord_obj.get("order_id") or ord_obj.get("orderId") or "")
        side = str(ord_obj.get("side") or "").upper()
        status = str(ord_obj.get("status") or ord_obj.get("order_status") or "").upper()
        trade_id_raw = ord_obj.get("trade_id", ord_obj.get("tradeId"))
        trade_id = str(trade_id_raw).strip() if trade_id_raw not in (None, "") else None

        st, order = self._find_resting_order(sym, cid, oid, side)
        if st is None or order is None:
            return None

        retry_cancel: Optional[Tuple[str, str]] = None
        was_unacked = not order.acked
        if oid:
            order.order_id = oid
        if status in ("ACK", "ACCEPTED", "OPEN", "NEW", "PARTIALLY_FILLED", "PARTIAL", "PARTIAL_FILL"):
            order.acked = True
            if was_unacked and order.pending_cancel and order.order_id:
                retry_cancel = (st.symbol, order.order_id)

        qty_raw = ord_obj.get("quantity")
        rem_raw = ord_obj.get("quantity_remaining", ord_obj.get("quantityRemaining"))
        fill_px = float(ord_obj.get("price") or order.price)
        order_qty_dec = to_dec(order.qty)

        is_live_exec = (not from_snapshot) and status == "FILLED" and trade_id is not None
        if is_live_exec:
            assert trade_id is not None
            if not self.exec_state.mark_qfex_trade_seen(trade_id):
                return retry_cancel
            exec_qty = to_dec(qty_raw or 0)
            if exec_qty > EPS_DEC:
                order.exec_filled_qty += exec_qty
                new_cum = max(order.filled_qty, min(order_qty_dec, order.exec_filled_qty))
                delta_fill = new_cum - order.filled_qty
                if delta_fill > EPS_DEC:
                    order.filled_qty = new_cum
                    self._spawn_hedge(st, order, delta_fill, fill_px, trade_id=trade_id)
        else:
            total_qty = to_dec(qty_raw) if qty_raw is not None else order_qty_dec
            cum_filled: Optional[Decimal] = None
            if rem_raw is not None:
                rem = to_dec(rem_raw)
                if D0 <= rem <= total_qty + EPS_DEC:
                    cum_filled = max(D0, total_qty - rem)
            elif status == "FILLED":
                cum_filled = order_qty_dec
            if cum_filled is not None:
                delta_fill = cum_filled - order.filled_qty
                if delta_fill > EPS_DEC:
                    order.filled_qty = cum_filled
                    self._spawn_hedge(st, order, delta_fill, fill_px, trade_id=trade_id)

        is_partial_live = status == "FILLED" and rem_raw is not None and to_dec(rem_raw) > EPS_DEC
        if status in ("CANCELLED", "CANCELED", "REJECTED", "EXPIRED") or (status == "FILLED" and not is_partial_live):
            self._clear_resting_order(st, order)

        return retry_cancel

    def _handle_qfex_trade_msg(self, msg: Dict[str, Any]) -> Optional[Tuple[str, str]]:
        if "err" in msg or "error" in msg:
            err = msg.get("err") or msg.get("error")
            logging.warning("QFEX Trade WS error: %s", err)
            if isinstance(err, dict):
                inc = err.get("incoming_message") if isinstance(err.get("incoming_message"), dict) else {}
                inc_type = str(inc.get("type") or "").lower()
                inc_params = inc.get("params") if isinstance(inc.get("params"), dict) else {}
                inc_sym = str(inc_params.get("symbol") or "")
                inc_cid = str(inc_params.get("client_order_id") or inc_params.get("order_id") or "")
                if inc_type in ("subscribe", "cancel_on_disconnect", "cancel_all_orders"):
                    logging.critical("QFEX protective/subscribe command rejected (%s); blocking quotes", inc_type)
                    self.sub_order_responses = False
                elif inc_type == "add_order" and inc_cid:
                    st, order = self._find_resting_order(inc_sym, inc_cid, inc_cid, "")
                    if st is not None and order is not None:
                        logging.info("Clearing rejected QFEX order %s (%s)", inc_cid, inc_sym)
                        self._clear_resting_order(st, order)
            return None

        if isinstance(msg.get("authenticated"), bool):
            self.qfex_authenticated = bool(msg["authenticated"])
            logging.info("QFEX Trade WS authenticated=%s", self.qfex_authenticated)
            return None

        if isinstance(msg.get("subscribed"), str):
            ch = msg["subscribed"]
            if ch == "order_responses":
                self.sub_order_responses = True
            elif ch == "balances":
                self.sub_balances = True
            elif ch == "positions":
                self.sub_positions = True
            logging.info("QFEX Trade WS subscribed=%s (ready=%s)", ch, self.qfex_trade_ready())
            return None

        ord_obj = msg.get("order_response")
        if isinstance(ord_obj, dict):
            return self._apply_order_response(ord_obj, from_snapshot=False)

        snap_raw = (
            msg.get("all_orders_response")
            or msg.get("user_orders_response")
            or msg.get("orders")
        )
        if isinstance(snap_raw, dict):
            snap_raw = snap_raw.get("orders")
        if isinstance(snap_raw, list):
            retry_cancel: Optional[Tuple[str, str]] = None
            for item in snap_raw:
                if isinstance(item, dict):
                    rc = self._apply_order_response(item, from_snapshot=True)
                    if rc is not None:
                        retry_cancel = rc
            return retry_cancel

        pos = msg.get("position_response")
        if isinstance(pos, dict):
            sym = str(pos.get("symbol") or "")
            st = self.states.get(sym)
            if st is not None and pos.get("position") is not None:
                ex_qty = to_dec(pos["position"])
                if abs(ex_qty - st.q_qty) > st.qfex.lot_size_dec * Decimal("0.5"):
                    st.risk_increasing_blocked = True
                    st.qfex_ledger.complete = False
                    logging.warning(
                        "QFEX position drift on %s: exchange=%s local=%s (blocking new risk; never overwriting blindly)",
                        sym, ex_qty, st.q_qty,
                    )
            return None

        return None

    async def _run_1s_loop(self) -> None:
        start_mono = time.monotonic()
        last_status_log = start_mono
        last_order_poll = start_mono
        last_unknown_reconcile = start_mono
        while not self.stop_event.is_set():
            await asyncio.sleep(1.0)
            now_mono = time.monotonic()

            if self.cfg.duration_secs > 0 and (now_mono - start_mono) >= self.cfg.duration_secs:
                logging.info("Duration %.1fs reached; shutting down cleanly", self.cfg.duration_secs)
                self.stop_event.set()
                break

            if (
                self.cfg.mode == "live"
                and self.qfex_trade_ready()
                and self.qfex_trade_ws is not None
                and now_mono - last_order_poll >= 15.0
            ):
                last_order_poll = now_mono
                for sym in self.states:
                    try:
                        await self.qfex_trade_ws.send(json.dumps({
                            "type": "get_user_orders",
                            "params": {"symbol": sym, "limit": 50, "offset": 0},
                        }))
                    except Exception as exc:
                        logging.warning("get_user_orders poll failed for %s: %s", sym, exc)

            if self.cfg.mode == "live" and now_mono - last_unknown_reconcile >= 3.0:
                last_unknown_reconcile = now_mono
                await self.reconcile_unknown_hedges()

            for st in self.states.values():
                # 定时独立重算净敞口，不依赖下一笔成交触发（2.3）
                await self.evaluate_exposure(st, "timer_1s")

                q_age = now_mono - st.q_book.ts_mono if st.q_book.ts_mono > 0 else 999.0
                l_age = now_mono - st.l_book.ts_mono if st.l_book.ts_mono > 0 else 999.0
                if q_age > self.cfg.feed_stale_cancel_secs or l_age > self.cfg.feed_stale_cancel_secs:
                    if st.bid_order is not None:
                        await self.cancel_qfex_order(st, "BUY", "feed_stale")
                    if st.ask_order is not None:
                        await self.cancel_qfex_order(st, "SELL", "feed_stale")
                    continue

                st.update_basis_1s(now_mono)
                await self.evaluate_quotes(st, now_mono)

            await self._update_account_stop_loss()

            if now_mono - last_status_log >= 30.0:
                last_status_log = now_mono
                mean_sp = (
                    sum(self.realized_spreads_bps) / len(self.realized_spreads_bps)
                    if self.realized_spreads_bps
                    else 0.0
                )
                ready = sum(1 for st in self.states.values() if st.warmup_done())
                acct_pnl, reliable = self.compute_account_pnl()
                logging.info(
                    "[STATUS] elapsed=%.0fs warmed=%d/%d q_fills=%d hedges=%d model=%.2fbp acct_pnl=%s(rel=%s) mdd=$%.3f shield=%d inv=$%.1f",
                    now_mono - start_mono, ready, len(self.states), self.qfex_fill_count, self.fill_count,
                    mean_sp, f"${acct_pnl:+.3f}" if acct_pnl is not None else "N/A", reliable,
                    self.max_dd_usd, self.shield_cancels, self.total_inv_usd(),
                )

    def render_summary(self) -> str:
        n = self.fill_count
        mean_sp = sum(self.realized_spreads_bps) / n if n else 0.0
        mean_s2e = sum(self.send_to_exchange_ms) / len(self.send_to_exchange_ms) if self.send_to_exchange_ms else 0.0
        mean_e2c = sum(self.exchange_to_confirm_ms) / len(self.exchange_to_confirm_ms) if self.exchange_to_confirm_ms else 0.0
        mean_tot = sum(self.total_confirm_ms) / len(self.total_confirm_ms) if self.total_confirm_ms else 0.0
        mean_slip = sum(self.slippages_bps) / n if n else 0.0
        acct_pnl, reliable = self.compute_account_pnl()
        verdict = (
            "INSUFFICIENT_SAMPLES (<50 fills)"
            if n < 50
            else ("PASS (positive realized spread)" if mean_sp > 0.0 else "FALSIFIED (mean_spread <= 0 -> STOP & REVIEW)")
        )
        return (
            "\n" + "=" * 72 + "\n"
            f"QFEX-Lighter 0-Fee Arb Session Summary (mode={self.cfg.mode}, ver={STRATEGY_VERSION})\n"
            + "=" * 72 + "\n"
            f"Symbols          : {', '.join(self.states.keys())}\n"
            f"QFEX Fills       : {self.qfex_fill_count} | Hedge Fills: {n}\n"
            f"Model Spread(leg): {mean_sp:+.3f} bps (round-trip ~ {2 * mean_sp:+.3f} bps)\n"
            f"Mean Slippage    : {mean_slip:+.3f} bps\n"
            f"Hedge Latency    : send->ex={mean_s2e:.1f}ms | ex->confirm={mean_e2c:.1f}ms | total={mean_tot:.1f}ms\n"
            f"Shield Cancels   : {self.shield_cancels}\n"
            f"Account PnL      : {f'${acct_pnl:+.4f}' if acct_pnl is not None else 'UNRELIABLE'} (reliable={reliable}, Max DD: ${self.max_dd_usd:.4f})\n"
            f"Model Score PnL  : ${self.cum_model_pnl_usd:+.4f}\n"
            f"Ledger Path      : {self.ledger_path}\n"
            f"Verdict          : {verdict}\n"
            + "=" * 72
        )

    async def run(self) -> None:
        if self.cfg.mode == "live":
            self.lighter_hedger = LighterLiveHedger()
            await self.reconcile_unknown_hedges()

        tasks = [
            asyncio.create_task(self._run_lighter_ws(), name="lighter_ws"),
            asyncio.create_task(self._run_qfex_mds_ws(), name="qfex_mds_ws"),
            asyncio.create_task(self._run_1s_loop(), name="loop_1s"),
        ]
        if self.cfg.mode == "live":
            tasks.append(asyncio.create_task(self._run_qfex_trade_ws(), name="qfex_trade_ws"))

        try:
            await self.stop_event.wait()
        finally:
            await self.cancel_all_qfex("shutdown")
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            if self._hedge_tasks:
                await asyncio.gather(*self._hedge_tasks, return_exceptions=True)
            if self.lighter_hedger is not None:
                await self.lighter_hedger.close()
            print(self.render_summary(), flush=True)


# =============================================================================
# 8. CLI 入口与双开关安全检查
# =============================================================================

def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="QFEX (0-Fee ALO) + Lighter (0-Fee Taker Hedge) 0->1 验证脚本")
    p.add_argument("--mode", choices=("shadow", "live"), default="shadow", help="运行模式（默认 shadow）")
    p.add_argument("--confirm-mainnet", action="store_true", help="live 模式必须显式开启主网确认开关")
    p.add_argument("--symbols", default=DEFAULT_SYMBOLS, help="逗号分隔 QFEX 白名单标的")
    p.add_argument("--order-usd", type=float, default=40.0, help="单笔名义金额 USD（建议 30–50）")
    p.add_argument("--max-pair-inv-usd", type=float, default=150.0, help="单标的最大对冲持仓 USD")
    p.add_argument("--max-total-inv-usd", type=float, default=300.0, help="全局最大总持仓 USD")
    p.add_argument("--warmup-secs", type=float, default=60.0, help="因果 EWMA 基差预热秒数")
    p.add_argument("--open-edge-bps", type=float, default=1.5, help="开仓最小去基差优势 bps")
    p.add_argument("--close-edge-bps", type=float, default=0.0, help="减仓闭环最小去基差优势 bps")
    p.add_argument("--duration", type=float, default=0.0, help="运行时长秒数（0 表示持续运行至 Ctrl+C）")
    p.add_argument("--out-dir", default="audit/qfex_lighter_0fee_arb", help="账本与止损状态输出目录")
    return p.parse_args(argv)


def verify_live_guards(args: argparse.Namespace) -> None:
    if args.mode != "live":
        return
    if not args.confirm_mainnet or os.getenv("MAINNET_LIVE") != "YES":
        raise RuntimeError(
            "LIVE MODE BLOCKED: requires BOTH --confirm-mainnet AND env MAINNET_LIVE=YES"
        )
    missing = [
        k for k in (
            "QFEX_API_KEY",
            "QFEX_API_SECRET",
            "LIGHTER_ACCOUNT_INDEX",
            "LIGHTER_API_KEY_INDEX",
            "LIGHTER_API_PRIVATE_KEY",
        )
        if not os.getenv(k)
    ]
    if missing:
        raise RuntimeError(f"LIVE MODE BLOCKED: missing env vars: {', '.join(missing)}")


async def async_main(args: argparse.Namespace) -> int:
    if aiohttp is None or websockets is None:
        raise RuntimeError("Missing dependencies: install aiohttp and websockets (e.g. via .venv-lighter)")

    verify_live_guards(args)
    symbols = assert_qfex_whitelist([s for s in args.symbols.split(",") if s.strip()])

    cfg = StrategyConfig(
        mode=args.mode,
        symbols=symbols,
        order_usd=args.order_usd,
        max_pair_inv_usd=args.max_pair_inv_usd,
        max_total_inv_usd=args.max_total_inv_usd,
        warmup_secs=args.warmup_secs,
        open_edge_bps=args.open_edge_bps,
        close_edge_bps=args.close_edge_bps,
        duration_secs=args.duration,
        out_dir=Path(args.out_dir),
    )

    async with aiohttp.ClientSession() as session:
        qfex_map = await fetch_qfex_instruments(session, symbols)
        lighter_map = await fetch_lighter_markets(session, qfex_map)

    states: Dict[str, SymbolState] = {
        sym: SymbolState(qfex_map[sym], lighter_map[sym], cfg)
        for sym in qfex_map
    }
    logging.info(
        "Initialized %d whitelisted pairs (mode=%s, ver=%s): %s",
        len(states),
        cfg.mode,
        STRATEGY_VERSION,
        {k: v.lighter.market_id for k, v in states.items()},
    )

    engine = QfexLighterArbEngine(cfg, states)
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, engine.stop_event.set)
        except NotImplementedError:
            signal.signal(sig, lambda *_: engine.stop_event.set())

    await engine.run()
    return 0


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        datefmt="%H:%M:%S",
    )
    args = parse_args()
    try:
        return asyncio.run(async_main(args))
    except Exception as exc:
        logging.error("Fatal error: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
