#!/usr/bin/env python3
"""0->1 验证脚本：QFEX (0-Fee 白名单 ALO 挂单) + Lighter (0-Fee 300ms Taker 立即对冲)。

遵循 MonsoonQuant HFT Playbook 80/20 极简探索协议：
- 严格硬编码校验 QFEX 21 标的 0-Fee 白名单（防误踩 5/2 bps 收费标的）。
- 因果 60s 半衰期 EWMA 基差消除两所静态溢价。
- Lighter 0ms 公开 WS 快锚防毒撤单盾（吃满 QFEX 500ms Taker Speed Bump 物理优势）。
- QFEX 成交后立即向 Lighter 0-Fee 账户发 IOC 激进限价对冲（带 15bp 硬滑点上限与残仓对齐）。
- 支持 `--mode shadow`（纯公开行情 + 强制 450ms 对冲延迟模拟）与 `--mode live`（强制主网双开关）。
- 内置重启不重置的 1h ($5) / 24h ($10) 持久化硬止损，以及行情断流即撤单熔断。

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
from typing import Any, Deque, Dict, List, Optional, Tuple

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

# 跨所别名映射（QFEX base -> Lighter symbol candidates）
LIGHTER_SYMBOL_ALIASES: Dict[str, Tuple[str, ...]] = {
    "USA500": ("US500", "USA500", "SPX"),
    "US500": ("US500", "USA500", "SPX"),
    "US100": ("US100", "NDX"),
}


# =============================================================================
# 2. 数据结构与工具函数
# =============================================================================

def now_ms() -> int:
    return int(time.time() * 1000)


def canonical_base(symbol: str) -> str:
    s = symbol.strip().upper()
    for suffix in ("-USD-PERP", "-USD", "-PERP", "USD"):
        if s.endswith(suffix) and len(s) > len(suffix):
            # 保留以 USD 结尾之外的真实 ticker；对 -USD / -PERP 精确去后缀
            if suffix != "USD":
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


def quantize_step(value: float, step: float, rounding: str = ROUND_DOWN) -> float:
    if step <= 0:
        return value
    d_val = Decimal(str(value))
    d_step = Decimal(str(step))
    steps = (d_val / d_step).to_integral_value(rounding=rounding)
    return float((steps * d_step).normalize())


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


@dataclasses.dataclass
class QfexInstrument:
    symbol: str
    base: str
    tick_size: float
    lot_size: float
    min_qty: float
    supports_alo: bool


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

    def apply_update(self, bids: List[Tuple[float, float]], asks: List[Tuple[float, float]], is_snapshot: bool, ts_mono: float) -> None:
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
            # 前 5 档深度不足目标下单额 75% 时拒绝作为有效对冲盘口
            return None
        return filled_usd / filled_qty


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
    order_id: Optional[str] = None
    acked: bool = False
    filled_qty: float = 0.0
    exec_filled_qty: float = 0.0
    pending_cancel: bool = False
    cancel_sent_mono: float = 0.0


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
    price_ratio_tol: float = 0.02  # 0.98 < q_mid / l_mid < 1.02
    hedge_slippage_cap_bps: float = 15.0
    shadow_hedge_delay_secs: float = 0.45
    unhedged_halt_usd: float = 10.0
    stop_loss_1h_usd: float = 5.0
    stop_loss_24h_usd: float = 10.0
    duration_secs: float = 0.0  # 0 = run until Ctrl+C
    out_dir: Path = Path("audit/qfex_lighter_0fee_arb")
    seed: int = 42


# =============================================================================
# 3. 重启不重置的持久化硬止损器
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
            # 检查点损坏按红线强制锁死，避免静默清空止损状态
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


# =============================================================================
# 4. 单标的策略状态（极简 80/20 状态机）
# =============================================================================

@dataclasses.dataclass
class InFlightHedge:
    """Lighter 在途对冲单（买为正、卖为负；部分成交后已成交量转入 l_qty，不再计入在途剩余量）。"""
    hedge_id: str
    symbol: str
    side: str  # "BUY" | "SELL"
    order_qty: float
    filled_qty: float = 0.0
    state: str = "PENDING"  # "PENDING" | "CONFIRMED" | "UNKNOWN_TIMEOUT"
    qfex_client_order_id: str = ""
    qfex_order_id: str = ""
    qfex_trade_id: Optional[str] = None
    created_ts_ms: int = 0

    @property
    def remaining_qty(self) -> float:
        return max(0.0, self.order_qty - self.filled_qty)

    @property
    def signed_remaining_qty(self) -> float:
        rem = self.remaining_qty
        return rem if self.side == "BUY" else -rem


class SymbolState:
    def __init__(self, qfex: QfexInstrument, lighter: LighterMarket, cfg: StrategyConfig) -> None:
        self.qfex = qfex
        self.lighter = lighter
        self.cfg = cfg

        self.q_book = QfexBbo()
        self.l_book = LighterOrderBook()

        # 因果 EWMA 基差状态
        self.ewma_basis_bps: Optional[float] = None
        self.basis_last_ts: float = 0.0
        self.basis_warmup_samples: int = 0

        # Lighter 250ms 急跳滑窗: (ts_mono, mid)
        self.l_mid_window: Deque[Tuple[float, float]] = collections.deque()

        # 双腿持仓与成本追踪
        self.q_qty: float = 0.0
        self.l_qty: float = 0.0
        self.inv_open_mono: Optional[float] = None
        self.avg_entry_basis_bps: float = 0.0

        # P0-2: 同账户同标的对冲决策串行锁与在途对冲台账
        self.hedge_lock: asyncio.Lock = asyncio.Lock()
        self.in_flight_hedges: Dict[str, InFlightHedge] = {}
        self.unhedged_since_ms: Optional[int] = None
        self.reconciling: bool = False
        self.reconcile_reason: str = ""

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
    def q_inv_usd(self) -> float:
        px = self.q_book.mid if self.q_book.valid else (self.l_book.mid if self.l_book.valid else 0.0)
        return abs(self.q_qty) * px

    @property
    def l_in_flight_signed_qty(self) -> float:
        """Lighter 在途有符号剩余量（买为正、卖为负；不含已部分成交转入 l_qty 的量）。"""
        return sum(h.signed_remaining_qty for h in self.in_flight_hedges.values())

    @property
    def pending_hedge_target_qty(self) -> float:
        """待对冲量 = -(QFEX 已成交净仓 + Lighter 已成交净仓 + Lighter 在途有符号剩余量)。"""
        return -(self.q_qty + self.l_qty + self.l_in_flight_signed_qty)

    @property
    def unhedged_delta_qty(self) -> float:
        return self.q_qty + self.l_qty

    @property
    def unhedged_delta_usd(self) -> float:
        px = self.l_book.mid if self.l_book.valid else (self.q_book.mid if self.q_book.valid else 0.0)
        return abs(self.unhedged_delta_qty) * px

    def apply_lighter_fill_update(
        self,
        hedge_id: str,
        cum_filled_qty: float,
        terminal: bool = False,
        unknown_timeout: bool = False,
    ) -> float:
        """单调水位更新 Lighter 对冲成交（逐笔/累计/部分成交/乱序仅入账一次，且不与在途量重复计算）。"""
        h = self.in_flight_hedges.get(hedge_id)
        if h is None:
            return 0.0
        clamped = max(0.0, min(h.order_qty, float(cum_filled_qty)))
        delta = max(0.0, clamped - h.filled_qty)
        if delta > 1e-12:
            h.filled_qty = clamped
            self.l_qty += delta if h.side == "BUY" else -delta
        if unknown_timeout and not terminal:
            h.state = "UNKNOWN_TIMEOUT"
            self.reconciling = True
            self.reconcile_reason = f"lighter_hedge_unconfirmed:{hedge_id}"
        elif terminal or h.remaining_qty <= 1e-12:
            h.state = "CONFIRMED"
            self.in_flight_hedges.pop(hedge_id, None)
            if self.reconciling and not any(
                x.state == "UNKNOWN_TIMEOUT" for x in self.in_flight_hedges.values()
            ):
                self.reconciling = False
                self.reconcile_reason = ""
        return delta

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
        return (side == "BUY" and self.q_qty < -1e-12) or (side == "SELL" and self.q_qty > 1e-12)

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
        raw_qty = self.cfg.order_usd / price
        if self.is_unwinding(side):
            raw_qty = min(raw_qty, abs(self.q_qty))
        qty = quantize_step(raw_qty, self.qfex.lot_size, ROUND_DOWN)
        if qty < self.qfex.min_qty:
            # 减仓时允许抬升至 min_qty 避免碎仓锁死，前提是不超过 1.5 倍 order_usd
            if self.is_unwinding(side) and self.qfex.min_qty * price <= self.cfg.order_usd * 1.5:
                qty = self.qfex.min_qty
            else:
                return 0.0
        return qty

    def desired_quote(
        self, side: str, now_mono: float, total_inv_usd: float
    ) -> Optional[Tuple[float, float, float, bool]]:
        """返回 (price, qty, edge_bps, is_unwinding) 或 None。"""
        if self.halted or self.reconciling or not self.books_ready(now_mono):
            return None
        unwinding = self.is_unwinding(side)
        if not unwinding and not self.warmup_done():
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
        # 严格 ALO 不跨盘口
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
        """判断当前在途挂单是否应撤单（防毒恶化 / 价格偏离 >= 1 tick / 优势跌破 cancel_floor）。"""
        if order.pending_cancel:
            return None
        if self.halted:
            return "symbol_halted"
        if not self.books_ready(now_mono):
            return "book_not_ready"

        live_edge = self.compute_edge_bps(order.side, order.price)
        if live_edge is None:
            return "no_hedge_depth"

        # 1. 对冲盘口恶化护盾（>= 0.8 bps 立即撤）
        if order.decision_edge_bps - live_edge >= self.cfg.edge_deterioration_bps:
            return f"edge_deteriorated({order.decision_edge_bps:.2f}->{live_edge:.2f})"

        # 2. 优势跌破撤单底线
        floor = self.cfg.close_cancel_floor_bps if order.is_unwinding else self.cfg.open_cancel_floor_bps
        if live_edge < floor:
            return f"below_cancel_floor({live_edge:.2f}<{floor:.2f})"

        # 3. 盘口偏离 >= 1 tick 且满足最小重挂间隔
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
# 6. Lighter 私有执行客户端（仅 live 模式启用）
# =============================================================================

class LighterLiveHedger:
    def __init__(self) -> None:
        import lighter  # 延迟导入，保证 shadow 模式零私库强依赖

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
        err = self.client.check_client()
        if err:
            raise RuntimeError(f"Lighter SignerClient check failed: {err}")

    async def close(self) -> None:
        await self.client.close()

    async def send_ioc_hedge(
        self,
        market: LighterMarket,
        side: str,  # "BUY" | "SELL"
        qty: float,
        ref_px: float,
        slippage_cap_bps: float,
    ) -> Tuple[bool, float, float, str]:
        """发送 IOC 激进限价对冲单，返回 (ok, filled_qty, avg_px, info)。"""
        s = self.client
        is_ask = side == "SELL"
        slip_mult = (1.0 - slippage_cap_bps / 10000.0) if is_ask else (1.0 + slippage_cap_bps / 10000.0)
        limit_px = ref_px * slip_mult

        size_int = int(
            (Decimal(str(qty)) * (Decimal(10) ** market.size_decimals)).to_integral_value(
                rounding=ROUND_HALF_UP
            )
        )
        px_int = int(
            (Decimal(str(limit_px)) * (Decimal(10) ** market.price_decimals)).to_integral_value(
                rounding=ROUND_FLOOR if is_ask else ROUND_CEILING
            )
        )
        if size_int <= 0 or px_int <= 0:
            return False, 0.0, 0.0, f"invalid_scaled_order(size={size_int},px={px_int})"

        cid = secrets.randbelow(2**46 - 1) + 1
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
        if err or not resp or getattr(resp, "code", None) != 200:
            return False, 0.0, 0.0, f"submit_err={err} code={getattr(resp, 'code', None)}"

        # 轮询 inactive orders 获取真实成交均价与成交量（最长 3s，覆盖 300ms 固定延迟）
        token, auth_err = s.create_auth_token_with_expiry(api_key_index=self.api_key_index)
        if auth_err or not token:
            return True, qty, ref_px, "ack_ok_but_auth_poll_failed"

        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            await asyncio.sleep(0.15)
            try:
                hist = await s.order_api.account_inactive_orders(
                    authorization=token,
                    account_index=self.account_index,
                    limit=20,
                    market_id=market.market_id,
                    _request_timeout=2.0,
                )
                if getattr(hist, "code", None) == 200 and hist.orders:
                    for o in hist.orders:
                        if o.client_order_index == cid and o.market_index == market.market_id:
                            f_qty = float(o.filled_base_amount or 0.0)
                            f_quote = float(o.filled_quote_amount or 0.0)
                            avg_px = (f_quote / f_qty) if f_qty > 0 else ref_px
                            return f_qty > 0, f_qty, avg_px, f"status={o.status}"
            except Exception:
                continue
        return False, 0.0, 0.0, "hedge_poll_timeout_3s"


# =============================================================================
# 7. 主引擎（Shadow / Live 双模）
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

        self.qfex_trade_ws: Any = None
        self.qfex_authenticated = False
        self.sub_order_responses = False
        self.sub_balances = False
        self.sub_positions = False
        self.seen_trade_ids: set[str] = set()
        self._seen_trade_order: Deque[str] = collections.deque()
        self.lighter_hedger: Optional[LighterLiveHedger] = None
        self.qfex_mds_connected = False
        self.lighter_ws_connected = False

        # 统计指标
        self.fill_count = 0
        self.realized_spreads_bps: List[float] = []
        self.hedge_latencies_ms: List[float] = []
        self.slippages_bps: List[float] = []
        self.cum_pnl_usd = 0.0
        self.peak_pnl_usd = 0.0
        self.max_dd_usd = 0.0
        self.shield_cancels = 0
        self.order_seq = 0
        self._hedge_tasks: set[asyncio.Task[Any]] = set()

    def qfex_trade_ready(self) -> bool:
        if self.cfg.mode != "live":
            return True
        return (
            self.qfex_trade_ws is not None
            and self.qfex_authenticated
            and self.sub_order_responses
            and self.sub_positions
        )

    def _mark_trade_id_seen(self, tid: str) -> bool:
        if tid in self.seen_trade_ids:
            return False
        self.seen_trade_ids.add(tid)
        self._seen_trade_order.append(tid)
        while len(self._seen_trade_order) > 4096:
            old = self._seen_trade_order.popleft()
            self.seen_trade_ids.discard(old)
        return True

    def total_inv_usd(self) -> float:
        return sum(st.q_inv_usd for st in self.states.values())

    def _next_cid(self, sym: str) -> str:
        self.order_seq += 1
        base = canonical_base(sym).lower()
        return f"qf_{base}_{now_ms()}_{self.order_seq}"

    def _append_ledger(self, record: Dict[str, Any]) -> None:
        line = json.dumps(record, ensure_ascii=False)
        with self.ledger_path.open("a", encoding="utf-8") as fh:
            fh.write(line + "\n")
            fh.flush()
            os.fsync(fh.fileno())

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
            # Shadow 模式 0ms 撤单直接清除模拟挂单
            if side == "BUY":
                st.bid_order = None
            else:
                st.ask_order = None

    async def cancel_all_qfex(self, reason: str) -> None:
        logging.warning("CANCEL ALL QFEX ORDERS: reason=%s", reason)
        own_only = os.environ.get("QFEX_SHARED_ACCOUNT_OWN_CANCEL_ONLY") == "1"
        for st in self.states.values():
            if self.cfg.mode == "live" and self.qfex_trade_ws is not None:
                try:
                    if own_only:
                        for side in ("BUY", "SELL"):
                            await self.cancel_qfex_order(st, side, reason)
                    else:
                        await self.qfex_trade_ws.send(
                            json.dumps({"type": "cancel_all_orders", "params": {"symbol": st.symbol}})
                        )
                except Exception:
                    pass
            if not own_only:
                st.bid_order = None
                st.ask_order = None

    # -------------------------------------------------------------------------
    # 成交触发 Lighter 立即对冲（P0-2 串行化 + 在途量原子登记 + 超时锁风险查证）
    # -------------------------------------------------------------------------

    def _spawn_hedge(
        self,
        st: SymbolState,
        order: RestingOrder,
        fill_qty: float,
        fill_px: float,
        qfex_trade_id: Optional[str] = None,
    ) -> None:
        # 立即在事件接收点记入 QFEX 已成交净仓，保证并发到达的成交不丢账
        signed_q = fill_qty if order.side == "BUY" else -fill_qty
        prev_q = st.q_qty
        st.q_qty += signed_q
        if abs(prev_q) <= 1e-12 and abs(st.q_qty) > 1e-12:
            st.inv_open_mono = time.monotonic()
        elif abs(st.q_qty) <= 1e-12:
            st.inv_open_mono = None
        if abs(st.q_qty + st.l_qty) > 1e-12 and st.unhedged_since_ms is None:
            st.unhedged_since_ms = now_ms()
        elif abs(st.q_qty + st.l_qty) <= 1e-12:
            st.unhedged_since_ms = None

        task = asyncio.create_task(
            self._execute_hedge(st, order, fill_qty, fill_px, qfex_trade_id=qfex_trade_id, q_already_booked=True)
        )
        self._hedge_tasks.add(task)
        task.add_done_callback(self._hedge_tasks.discard)

    def reconcile_on_restart(
        self,
        qfex_positions: Dict[str, float],
        lighter_positions: Dict[str, float],
        active_lighter_orders: Optional[Dict[str, List[InFlightHedge]]] = None,
    ) -> Dict[str, str]:
        """重启时从交易所恢复双腿仓位与活动对冲单；无法解释的净敞口差异立即进入对账锁状态。"""
        issues: Dict[str, str] = {}
        active_map = active_lighter_orders or {}
        for sym, st in self.states.items():
            st.q_qty = float(qfex_positions.get(sym, 0.0))
            st.l_qty = float(lighter_positions.get(sym, 0.0))
            st.in_flight_hedges.clear()
            for h in active_map.get(sym, []):
                st.in_flight_hedges[h.hedge_id] = h
            residual = abs(st.q_qty + st.l_qty + st.l_in_flight_signed_qty)
            tol = max(st.lighter.lot_size, st.lighter.min_base_amount, 1e-9)
            if residual > tol + 1e-12:
                st.reconciling = True
                st.reconcile_reason = (
                    f"restart_leg_mismatch(q={st.q_qty:.6f},l={st.l_qty:.6f},"
                    f"in_flight={st.l_in_flight_signed_qty:.6f})"
                )
                if st.unhedged_since_ms is None:
                    st.unhedged_since_ms = now_ms()
                issues[sym] = st.reconcile_reason
            else:
                st.reconciling = False
                st.reconcile_reason = ""
        return issues

    def reconcile_lighter_order(
        self,
        st: SymbolState,
        hedge_id: str,
        cum_filled_qty: float,
        terminal: bool,
    ) -> float:
        """超时后迟到成交或主动查单回执：按订单号幂等核销在途量并解开对账锁。"""
        delta = st.apply_lighter_fill_update(
            hedge_id, cum_filled_qty=cum_filled_qty, terminal=terminal, unknown_timeout=False
        )
        if abs(st.q_qty + st.l_qty) <= max(st.lighter.lot_size * 0.5, 1e-12):
            st.unhedged_since_ms = None
        return delta

    async def _execute_hedge(
        self,
        st: SymbolState,
        order: RestingOrder,
        fill_qty: float,
        fill_px: float,
        qfex_trade_id: Optional[str] = None,
        q_already_booked: bool = False,
    ) -> None:
        # 1. 同账户、同标的对冲决策串行化 + 发单前原子登记在途有符号剩余量
        async with st.hedge_lock:
            q_before = st.q_qty
            if not q_already_booked:
                signed_q = fill_qty if order.side == "BUY" else -fill_qty
                st.q_qty += signed_q
                if abs(q_before) <= 1e-12 and abs(st.q_qty) > 1e-12:
                    st.inv_open_mono = time.monotonic()
                elif abs(st.q_qty) <= 1e-12:
                    st.inv_open_mono = None
                if abs(st.q_qty + st.l_qty) > 1e-12 and st.unhedged_since_ms is None:
                    st.unhedged_since_ms = now_ms()
            q_after = st.q_qty
            l_before = st.l_qty
            in_flight_before = st.l_in_flight_signed_qty

            if st.reconciling:
                logging.warning(
                    "Symbol %s in reconciling lock (%s); blocking new hedge send",
                    st.symbol, st.reconcile_reason,
                )
                return

            # 待对冲量 = -(QFEX 已成交净仓 + Lighter 已成交净仓 + Lighter 在途有符号剩余量)
            target_delta = st.pending_hedge_target_qty
            hedge_side = "BUY" if target_delta > 0 else "SELL"
            raw_hedge_qty = abs(target_delta)
            hedge_qty = quantize_step(raw_hedge_qty, st.lighter.lot_size, ROUND_HALF_UP)

            if hedge_qty < max(st.lighter.min_base_amount, st.lighter.lot_size):
                logging.info(
                    "Residual below Lighter min_qty for %s: delta=%.6f (in_flight=%.6f)",
                    st.symbol, target_delta, in_flight_before,
                )
                return

            send_ts_ms = now_ms()
            hedge_id = f"lh_{st.symbol.split('-')[0].lower()}_{secrets.token_hex(6)}"
            in_flight_rec = InFlightHedge(
                hedge_id=hedge_id,
                symbol=st.symbol,
                side=hedge_side,
                order_qty=hedge_qty,
                filled_qty=0.0,
                state="PENDING",
                qfex_client_order_id=order.client_order_id,
                qfex_order_id=order.order_id or "",
                qfex_trade_id=qfex_trade_id,
                created_ts_ms=send_ts_ms,
            )
            # 原子登记在途量（释放锁并进入网络 await 前生效，确保并发到达的第二笔成交立刻看到此在途量）
            st.in_flight_hedges[hedge_id] = in_flight_rec
            decision_l_px = (
                st.l_book.vwap_for_usd(hedge_side, hedge_qty * fill_px)
                or (st.l_book.best_ask if hedge_side == "BUY" else st.l_book.best_bid)
            )

        # 2. 执行对冲（不同标的可并行，同标的并发单已扣除本单在途量）
        ok = False
        filled_hedge_qty = 0.0
        hedge_px = decision_l_px or fill_px
        info = ""
        is_unknown_timeout = False

        if self.cfg.mode == "shadow":
            await asyncio.sleep(self.cfg.shadow_hedge_delay_secs)
            fill_ts_ms = now_ms()
            hedge_px = (
                st.l_book.vwap_for_usd(hedge_side, hedge_qty * fill_px)
                or (st.l_book.best_ask if hedge_side == "BUY" else st.l_book.best_bid)
            )
            if hedge_px <= 0.0:
                hedge_px = decision_l_px or fill_px
            filled_hedge_qty = hedge_qty
            ok = True
            info = "shadow_450ms_vwap"
        else:
            assert self.lighter_hedger is not None
            ref_px = st.l_book.best_ask if hedge_side == "BUY" else st.l_book.best_bid
            if ref_px <= 0.0:
                ref_px = fill_px
            try:
                ok, filled_hedge_qty, hedge_px, info = await self.lighter_hedger.send_ioc_hedge(
                    st.lighter, hedge_side, hedge_qty, ref_px, self.cfg.hedge_slippage_cap_bps
                )
            except Exception as exc:
                ok, filled_hedge_qty, hedge_px, info = False, 0.0, ref_px, f"hedge_exception:{exc}"
                is_unknown_timeout = True
            fill_ts_ms = now_ms()

            info_lc = str(info or "").lower()
            if (not ok) and (
                "timeout" in info_lc
                or "unknown" in info_lc
                or "exception" in info_lc
                or "auth_poll_failed" in info_lc
            ):
                is_unknown_timeout = True
                # 超时/回执丢失时先按订单号查证（若客户端支持 query_order），未确认前绝不盲目重发
                query_fn = getattr(self.lighter_hedger, "query_order", None)
                if callable(query_fn):
                    try:
                        q_ok, q_filled, q_px, q_info = await query_fn(st.lighter, hedge_id)
                        if q_ok:
                            ok = q_filled > 0
                            filled_hedge_qty = q_filled
                            hedge_px = q_px or hedge_px
                            info = q_info
                            is_unknown_timeout = False
                    except Exception:
                        pass

        # 3. 串行落账：更新 Lighter 已成交净仓与在途状态（部分成交绝不与在途量重复计算）
        async with st.hedge_lock:
            if is_unknown_timeout:
                st.apply_lighter_fill_update(
                    hedge_id, cum_filled_qty=filled_hedge_qty, terminal=False, unknown_timeout=True
                )
                logging.error(
                    "Lighter hedge %s on %s unconfirmed (%s); locking symbol for reconciliation",
                    hedge_id, st.symbol, info,
                )
            else:
                st.apply_lighter_fill_update(
                    hedge_id, cum_filled_qty=filled_hedge_qty if ok else filled_hedge_qty, terminal=True
                )

            l_after = st.l_qty
            in_flight_after = st.l_in_flight_signed_qty
            if abs(st.q_qty + st.l_qty) <= max(st.lighter.lot_size * 0.5, 1e-12):
                st.unhedged_since_ms = None
            unhedged_duration_ms = (
                max(0, fill_ts_ms - st.unhedged_since_ms) if st.unhedged_since_ms is not None else 0
            )

        if is_unknown_timeout:
            await self.cancel_qfex_order(st, "BUY", "lighter_hedge_unconfirmed")
            await self.cancel_qfex_order(st, "SELL", "lighter_hedge_unconfirmed")
        elif (not ok or filled_hedge_qty <= 0) and st.unhedged_delta_usd > self.cfg.unhedged_halt_usd:
            st.halted = True
            st.halt_reason = f"unhedged_delta_exceeded(${st.unhedged_delta_usd:.2f}, {info})"
            logging.error("HALTING %s: %s", st.symbol, st.halt_reason)
            await self.cancel_qfex_order(st, "BUY", st.halt_reason)
            await self.cancel_qfex_order(st, "SELL", st.halt_reason)

        # 4. 核算单腿去基差实现收益与滑点
        basis = order.decision_basis_bps
        if order.side == "BUY":
            realized_spread_bps = (hedge_px - fill_px) / fill_px * 10000.0 + basis
            slip_bps = ((decision_l_px - hedge_px) / decision_l_px * 10000.0) if decision_l_px > 0 else 0.0
        else:
            realized_spread_bps = (fill_px - hedge_px) / fill_px * 10000.0 - basis
            slip_bps = ((hedge_px - decision_l_px) / decision_l_px * 10000.0) if decision_l_px > 0 else 0.0

        notional_usd = fill_qty * fill_px
        leg_pnl_usd = notional_usd * (realized_spread_bps / 10000.0)
        latency_ms = fill_ts_ms - send_ts_ms

        self.fill_count += 1
        self.realized_spreads_bps.append(realized_spread_bps)
        self.hedge_latencies_ms.append(latency_ms)
        self.slippages_bps.append(slip_bps)
        self.cum_pnl_usd += leg_pnl_usd
        self.peak_pnl_usd = max(self.peak_pnl_usd, self.cum_pnl_usd)
        self.max_dd_usd = max(self.max_dd_usd, self.peak_pnl_usd - self.cum_pnl_usd)

        rec = {
            "ts_ms": fill_ts_ms,
            "mode": self.cfg.mode,
            "symbol": st.symbol,
            "side": order.side,
            "is_unwinding": order.is_unwinding,
            "qfex_client_order_id": order.client_order_id,
            "qfex_order_id": order.order_id or "",
            "qfex_trade_id": qfex_trade_id or "",
            "lighter_hedge_id": hedge_id,
            "q_qty_before": round(q_before, 8),
            "q_qty_after": round(q_after, 8),
            "l_qty_before": round(l_before, 8),
            "l_qty_after": round(l_after, 8),
            "in_flight_before": round(in_flight_before, 8),
            "in_flight_after": round(in_flight_after, 8),
            "ewma_basis_bps": round(basis, 4),
            "pre_edge_bps": round(order.decision_edge_bps, 4),
            "qfex_fill_px": fill_px,
            "qfex_fill_qty": fill_qty,
            "lighter_hedge_send_ts": send_ts_ms,
            "lighter_hedge_fill_ts": fill_ts_ms,
            "hedge_latency_ms": latency_ms,
            "lighter_hedge_px": round(hedge_px, 6),
            "lighter_hedge_qty": filled_hedge_qty,
            "realized_spread_bps": round(realized_spread_bps, 4),
            "slippage_vs_decision_bps": round(slip_bps, 4),
            "unhedged_delta_usd": round(st.unhedged_delta_usd, 4),
            "unhedged_duration_ms": unhedged_duration_ms,
            "reconciling": st.reconciling,
            "basis_valuation_pnl_usd": round(leg_pnl_usd, 6),
            "realized_pnl_usd": round(leg_pnl_usd, 6),
            "hedge_info": info,
        }
        self._append_ledger(rec)
        logging.info(
            "[FILL #%d] %s %s unwind=%s q_px=%.4f l_px=%.4f spread=%.2fbp slip=%.2fbp lat=%dms pnl=$%.4f",
            self.fill_count, st.symbol, order.side, order.is_unwinding,
            fill_px, hedge_px, realized_spread_bps, slip_bps, latency_ms, leg_pnl_usd,
        )

        # 5. 持久化硬止损检查
        locked, reason = self.stop_loss.record_pnl(leg_pnl_usd)
        if locked:
            logging.critical("HARD STOP-LOSS TRIPPED: %s", reason)
            await self.cancel_all_qfex(reason)
            self.stop_event.set()

    # -------------------------------------------------------------------------
    # 核心事件处理：Lighter WS 快锚 / QFEX MDS / QFEX Trade WS
    # -------------------------------------------------------------------------

    async def on_lighter_book_update(self, st: SymbolState, now_mono: float) -> None:
        cancel_bid, cancel_ask = st.record_lighter_mid_and_check_jump(now_mono)
        if cancel_bid and st.bid_order is not None:
            await self.cancel_qfex_order(st, "BUY", "lighter_jump_down")
        if cancel_ask and st.ask_order is not None:
            await self.cancel_qfex_order(st, "SELL", "lighter_jump_up")

        # 对冲盘口恶化护盾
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

        # 买单被动成交条件：成交价 <= 挂单价（或主动卖单打中 bid）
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
                    fill_qty = min(order.qty, max(st.qfex.min_qty, trade_qty))
                    self._spawn_hedge(st, order, fill_qty, order.price)

        # 卖单被动成交条件：成交价 >= 挂单价（或主动买单打中 ask）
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
                    fill_qty = min(order.qty, max(st.qfex.min_qty, trade_qty))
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

                        # level2 更新
                        bids = parse_book_levels(payload.get("bids") or payload.get("bid"))
                        asks = parse_book_levels(payload.get("asks") or payload.get("ask"))
                        if bids and asks:
                            bb = max(((p, s) for p, s in bids if s > 0), key=lambda x: x[0], default=(0.0, 0.0))
                            ba = min(((p, s) for p, s in asks if s > 0), key=lambda x: x[0], default=(0.0, 0.0))
                            if bb[0] > 0 and ba[0] > bb[0]:
                                st.q_book = QfexBbo(bb[0], bb[1], ba[0], ba[1], now_mono)
                                await self.evaluate_quotes(st, now_mono)
                            continue

                        # trade 更新（供 shadow 模式撮合）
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
                    # 与 qfex-rwa-mm/src/execution/qfex_trade_ws.rs 保持一致的实测私有频道名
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
        """解析单条 QFEX order_response / user_orders_response 订单记录。
        返回可选 (symbol, order_id) 表示 PendingCancel 期间迟到 ACK 需按 order_id 重发撤单。
        """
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

        # 对齐 qfex_trade_ws.rs: 东京主网 live FILLED + trade_id 的 quantity 是单笔成交量，
        # 且 quantity_remaining > 0 表示部分成交（订单仍在盘口，不可清除本地挂单）。
        is_live_exec = (not from_snapshot) and status == "FILLED" and trade_id is not None
        if is_live_exec:
            assert trade_id is not None
            if not self._mark_trade_id_seen(trade_id):
                return retry_cancel
            exec_qty = float(qty_raw or 0.0)
            if exec_qty > 1e-12:
                order.exec_filled_qty += exec_qty
                new_cum = max(order.filled_qty, min(order.qty, order.exec_filled_qty))
                delta_fill = new_cum - order.filled_qty
                if delta_fill > 1e-12:
                    order.filled_qty = new_cum
                    self._spawn_hedge(st, order, delta_fill, fill_px, qfex_trade_id=trade_id)
        else:
            total_qty = float(qty_raw) if qty_raw is not None else order.qty
            cum_filled: Optional[float] = None
            if rem_raw is not None:
                rem = float(rem_raw)
                if 0.0 <= rem <= total_qty + 1e-12:
                    cum_filled = max(0.0, total_qty - rem)
            elif status == "FILLED":
                cum_filled = order.qty
            if cum_filled is not None:
                delta_fill = cum_filled - order.filled_qty
                if delta_fill > 1e-12:
                    order.filled_qty = cum_filled
                    self._spawn_hedge(st, order, delta_fill, fill_px)

        is_partial_live = status == "FILLED" and rem_raw is not None and float(rem_raw) > 1e-12
        if status in ("CANCELLED", "CANCELED", "REJECTED", "EXPIRED") or (status == "FILLED" and not is_partial_live):
            self._clear_resting_order(st, order)

        return retry_cancel

    def _handle_qfex_trade_msg(self, msg: Dict[str, Any]) -> Optional[Tuple[str, str]]:
        # 1. 错误回报：清理被拒的 add_order / 识别订阅或保护指令失败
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

        # 2. 鉴权与订阅确认（live 模式报价门控）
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
            logging.info(
                "QFEX Trade WS subscribed=%s (ready=%s)",
                ch, self.qfex_trade_ready(),
            )
            return None

        # 3. 单笔订单回报
        ord_obj = msg.get("order_response")
        if isinstance(ord_obj, dict):
            return self._apply_order_response(ord_obj, from_snapshot=False)

        # 4. get_user_orders 定时查单快照（补齐漏掉的成交并清理终态挂单）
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

        # 5. 仓位回报（同步初始仓位并告警异常偏移）
        pos = msg.get("position_response")
        if isinstance(pos, dict):
            sym = str(pos.get("symbol") or "")
            st = self.states.get(sym)
            if st is not None and pos.get("position") is not None:
                ex_qty = float(pos["position"])
                if self.fill_count == 0 and abs(st.q_qty) <= 1e-12 and abs(ex_qty) > 1e-12:
                    st.q_qty = ex_qty
                    logging.warning("Seeded initial QFEX position %s qty=%s from exchange", sym, ex_qty)
                elif abs(ex_qty - st.q_qty) > st.qfex.lot_size * 0.5:
                    logging.warning(
                        "QFEX position drift on %s: exchange=%.6f local=%.6f",
                        sym, ex_qty, st.q_qty,
                    )
            return None

        return None

    async def _run_1s_loop(self) -> None:
        start_mono = time.monotonic()
        last_status_log = start_mono
        last_order_poll = start_mono
        while not self.stop_event.is_set():
            await asyncio.sleep(1.0)
            now_mono = time.monotonic()

            if self.cfg.duration_secs > 0 and (now_mono - start_mono) >= self.cfg.duration_secs:
                logging.info("Duration %.1fs reached; shutting down cleanly", self.cfg.duration_secs)
                self.stop_event.set()
                break

            # Live 模式独立 15s 定时查单兜底（不依赖 WS 是否有新推送到达）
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

            for st in self.states.values():
                # 断流/陈旧盘口熔断撤单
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

            if now_mono - last_status_log >= 30.0:
                last_status_log = now_mono
                mean_sp = (
                    sum(self.realized_spreads_bps) / len(self.realized_spreads_bps)
                    if self.realized_spreads_bps
                    else 0.0
                )
                ready = sum(1 for st in self.states.values() if st.warmup_done())
                logging.info(
                    "[STATUS] elapsed=%.0fs warmed=%d/%d fills=%d mean_spread=%.2fbp pnl=$%.3f mdd=$%.3f shield_cancels=%d inv=$%.1f",
                    now_mono - start_mono, ready, len(self.states), self.fill_count,
                    mean_sp, self.cum_pnl_usd, self.max_dd_usd, self.shield_cancels, self.total_inv_usd(),
                )

    def render_summary(self) -> str:
        n = self.fill_count
        mean_sp = sum(self.realized_spreads_bps) / n if n else 0.0
        mean_lat = sum(self.hedge_latencies_ms) / n if n else 0.0
        mean_slip = sum(self.slippages_bps) / n if n else 0.0
        verdict = (
            "INSUFFICIENT_SAMPLES (<50 fills)"
            if n < 50
            else ("PASS (positive realized spread)" if mean_sp > 0.0 else "FALSIFIED (mean_spread <= 0 -> STOP & REVIEW)")
        )
        return (
            "\n" + "=" * 72 + "\n"
            f"QFEX-Lighter 0-Fee Arb Session Summary (mode={self.cfg.mode})\n"
            + "=" * 72 + "\n"
            f"Symbols          : {', '.join(self.states.keys())}\n"
            f"Total Fills      : {n}\n"
            f"Mean Spread (leg): {mean_sp:+.3f} bps (round-trip ~ {2 * mean_sp:+.3f} bps)\n"
            f"Mean Slippage    : {mean_slip:+.3f} bps\n"
            f"Mean Hedge Lat   : {mean_lat:.1f} ms\n"
            f"Shield Cancels   : {self.shield_cancels}\n"
            f"Cumulative PnL   : ${self.cum_pnl_usd:+.4f} (Max DD: ${self.max_dd_usd:.4f})\n"
            f"Ledger Path      : {self.ledger_path}\n"
            f"Verdict          : {verdict}\n"
            + "=" * 72
        )

    async def run(self) -> None:
        if self.cfg.mode == "live":
            self.lighter_hedger = LighterLiveHedger()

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
        "Initialized %d whitelisted pairs (mode=%s): %s",
        len(states),
        cfg.mode,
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
