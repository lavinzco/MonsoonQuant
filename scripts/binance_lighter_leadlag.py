#!/usr/bin/env python3
"""0->1 Multi-Symbol Class-A/B Lead-Lag (binance_usdm -> Lighter, 0-Fee Taker) 200u IOC Engine.

Reuses the exact Lighter SDK (`lighter.SignerClient`) and env var conventions from
`scripts/qfex_lighter_0fee_arb.py`:
  - LIGHTER_ACCOUNT_INDEX
  - LIGHTER_API_KEY_INDEX
  - LIGHTER_API_PRIVATE_KEY
  - MAINNET_LIVE=YES (plus `--mode live --confirm-mainnet` dual-switch)

Why Lighter:
  - Standard account has **0 bps Taker fee** (vs 3.5-4.5 bps on BULK/Arcus), so even a
    2-3 bps net capture after 300ms taker buffer is net positive.
  - Strict IOC limit order at `bbo +/- entry_slip_bps` guarantees $0 loss if market makers
    pull ahead of our 300ms window (zero-cost falsification if hit_rate == 0%).

Usage:
  # 1. Self-test (no network, no keys)
  python3 scripts/binance_lighter_leadlag.py --self-test

  # 2. Shadow / Dry-run (public WS only, no keys)
  .venv-lighter/bin/python scripts/binance_lighter_leadlag.py --mode shadow --duration 300

  # 3. 200u Live IOC Probe on AWS Tokyo
  MAINNET_LIVE=YES .venv-lighter/bin/python scripts/binance_lighter_leadlag.py \
    --mode live --confirm-mainnet \
    --symbols NEAR,ZEC,SOL,ETH,BTC,ENA \
    --order-usd 50 --jump-bps 4.0 --min-edge-bps 4.0 --entry-slip-bps 2.0
"""

from __future__ import annotations

import argparse
import asyncio
import collections
import dataclasses
import json
import logging
import math
import os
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


LIGHTER_BASE_URL = "https://mainnet.zklighter.elliot.ai"
LIGHTER_DETAILS_URL = f"{LIGHTER_BASE_URL}/api/v1/orderBookDetails"
LIGHTER_WS_URL = "wss://mainnet.zklighter.elliot.ai/stream"
DEFAULT_SYMBOLS = "NEAR,ZEC,SOL,ETH,BTC,ENA"

D0 = Decimal("0")


def now_ms() -> int:
    return int(time.time() * 1000)


def to_dec(val: Any) -> Decimal:
    return val if isinstance(val, Decimal) else Decimal(str(val))


def quantize_dec(value: Decimal, step: Decimal, rounding: str = ROUND_DOWN) -> Decimal:
    if step <= D0:
        return value
    steps = (value / step).to_integral_value(rounding=rounding)
    res = steps * step
    return res.normalize() if res != D0 else D0


@dataclasses.dataclass
class LighterMarket:
    symbol: str
    market_id: int
    size_decimals: int
    price_decimals: int
    min_base_amount: float

    @property
    def lot_size_dec(self) -> Decimal:
        return Decimal(10) ** (-self.size_decimals)

    @property
    def tick_size(self) -> float:
        return 10.0 ** (-self.price_decimals)


class LighterOrderBook:
    def __init__(self) -> None:
        self.bids: Dict[float, float] = {}
        self.asks: Dict[float, float] = {}
        self.ts_mono: float = 0.0

    def clear(self) -> None:
        self.bids.clear()
        self.asks.clear()
        self.ts_mono = 0.0

    def apply(self, bids: Any, asks: Any, is_snapshot: bool, ts_mono: float) -> None:
        if is_snapshot:
            self.bids.clear()
            self.asks.clear()
        for side_map, raw in ((self.bids, bids), (self.asks, asks)):
            if not isinstance(raw, list):
                continue
            for item in raw:
                try:
                    if isinstance(item, dict):
                        px = float(item.get("price") or item.get("px") or 0.0)
                        sz = float(item.get("size") or item.get("sz") or 0.0)
                    elif isinstance(item, (list, tuple)) and len(item) >= 2:
                        px, sz = float(item[0]), float(item[1])
                    else:
                        continue
                except (TypeError, ValueError):
                    continue
                if px <= 0:
                    continue
                if sz <= 0:
                    side_map.pop(px, None)
                else:
                    side_map[px] = sz
        self.ts_mono = ts_mono

    def bbo(self) -> Optional[Tuple[float, float, float, float]]:
        """Returns (best_bid, best_ask, bid_sz, ask_sz) if valid."""
        if not self.bids or not self.asks:
            return None
        bid = max(self.bids.keys())
        ask = min(self.asks.keys())
        if bid <= 0 or ask <= bid:
            return None
        return bid, ask, self.bids[bid], self.asks[ask]


@dataclasses.dataclass
class ActivePos:
    side: str  # "BUY" or "SELL"
    qty: Decimal
    entry_px: float
    opened_mono: float


@dataclasses.dataclass
class PendingMtm:
    trig_id: int
    symbol: str
    ts_mono: float
    side: str
    ref_px: float
    hit: bool
    done: List[bool] = dataclasses.field(default_factory=lambda: [False, False, False, False])
    vals: List[float] = dataclasses.field(default_factory=lambda: [0.0, 0.0, 0.0, 0.0])


MTM_HORIZONS = (1.0, 5.0, 10.0, 30.0)


class SymState:
    def __init__(self, market: LighterMarket) -> None:
        self.market = market
        self.book = LighterOrderBook()
        self.bn_hist: Deque[Tuple[float, float]] = collections.deque(maxlen=512)
        self.ema_basis: Optional[float] = None
        self.last_basis_mono: float = 0.0
        self.last_bn_px: float = 0.0
        self.last_bn_mono: float = 0.0
        self.last_fire_mono: float = 0.0
        self.active_pos: Optional[ActivePos] = None
        self.in_flight: bool = False
        self.pending_mtm: Deque[PendingMtm] = collections.deque(maxlen=128)


class LighterLiveClient:
    """Thin wrapper around official `lighter.SignerClient` matching `qfex_lighter_0fee_arb.py`."""

    def __init__(self, initial_poll_delay_s: float = 0.35, poll_interval_s: float = 0.40) -> None:
        import lighter  # type: ignore

        self.base_url = os.environ.get("LIGHTER_BASE_URL", LIGHTER_BASE_URL)
        self.account_index = int(os.environ["LIGHTER_ACCOUNT_INDEX"])
        self.api_key_index = int(os.environ["LIGHTER_API_KEY_INDEX"])
        private_key = os.environ["LIGHTER_API_PRIVATE_KEY"]
        self.initial_poll_delay_s = initial_poll_delay_s
        self.poll_interval_s = poll_interval_s
        self.client = lighter.SignerClient(
            url=self.base_url,
            account_index=self.account_index,
            api_private_keys={self.api_key_index: private_key},
        )
        self.account_api = lighter.AccountApi(self.client.api_client)
        self._order_lock = asyncio.Lock()
        err = self.client.check_client()
        if err:
            raise RuntimeError(f"Lighter SignerClient check failed: {err}")

    async def close(self) -> None:
        await self.client.close()

    def _auth_token(self) -> Optional[str]:
        token, err = self.client.create_auth_token_with_expiry(api_key_index=self.api_key_index)
        return str(token) if (not err and token) else None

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

    async def send_ioc_order(
        self,
        market: LighterMarket,
        cid: int,
        side: str,
        qty: Decimal,
        limit_px: float,
        reduce_only: bool = False,
    ) -> Tuple[str, Decimal, float, float, str]:
        """Sends strict IOC limit order and polls terminal status.

        Returns (status, filled_qty, avg_px, submit_rtt_ms, detail).
        status in {"FILLED", "CANCELED", "REJECTED", "UNKNOWN"}.
        """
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
            return "REJECTED", D0, 0.0, 0.0, f"invalid_scaled(sz={size_int},px={px_int})"

        t0 = time.perf_counter()
        async with self._order_lock:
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
                        reduce_only=reduce_only,
                        order_expiry=0,
                        api_key_index=self.api_key_index,
                    ),
                    timeout=3.0,
                )
            except Exception as exc:
                return "UNKNOWN", D0, 0.0, (time.perf_counter() - t0) * 1000.0, f"submit_exc:{type(exc).__name__}"

        submit_rtt_ms = (time.perf_counter() - t0) * 1000.0
        code = getattr(resp, "code", None) if resp else None
        if err or code != 200:
            if code is not None and 400 <= int(code) < 500:
                return "REJECTED", D0, 0.0, submit_rtt_ms, f"code={code},err={err}"
            return "UNKNOWN", D0, 0.0, submit_rtt_ms, f"unconfirmed:code={code},err={err}"

        # Standard: wait 350ms (300ms taker buffer); Premium: wait 60ms (0ms taker delay)
        await asyncio.sleep(self.initial_poll_delay_s)
        for _ in range(5):
            token = self._auth_token()
            if token:
                try:
                    hist = await self.client.order_api.account_inactive_orders(
                        authorization=token,
                        account_index=self.account_index,
                        limit=30,
                        market_id=market.market_id,
                        _request_timeout=2.0,
                    )
                    if getattr(hist, "code", None) == 200 and hist.orders:
                        for o in hist.orders:
                            if o.client_order_index == cid and o.market_index == market.market_id:
                                f_qty = to_dec(o.filled_base_amount or 0)
                                f_quote = float(o.filled_quote_amount or 0.0)
                                avg_px = (f_quote / float(f_qty)) if f_qty > D0 else 0.0
                                st_raw = str(getattr(o, "status", "") or "").lower()
                                if f_qty > D0:
                                    return "FILLED", f_qty, avg_px, submit_rtt_ms, f"inactive:{st_raw}"
                                if st_raw.startswith("reject"):
                                    return "REJECTED", D0, 0.0, submit_rtt_ms, f"inactive:{st_raw}"
                                return "CANCELED", D0, 0.0, submit_rtt_ms, f"inactive:{st_raw}"
                except Exception:
                    pass
            await asyncio.sleep(self.poll_interval_s)

        return "UNKNOWN", D0, 0.0, submit_rtt_ms, "poll_timeout"


async def fetch_lighter_markets(
    session: aiohttp.ClientSession, target_symbols: List[str]
) -> Dict[str, LighterMarket]:
    async with session.get(LIGHTER_DETAILS_URL, timeout=aiohttp.ClientTimeout(total=10)) as resp:
        raw = await resp.json()
    details = raw.get("order_book_details", [])
    by_sym: Dict[str, LighterMarket] = {}
    for item in details:
        if str(item.get("status", "active")).lower() != "active":
            continue
        sym = str(item.get("symbol", "")).strip().upper()
        mid = item.get("market_id")
        if not sym or not isinstance(mid, int):
            continue
        by_sym[sym] = LighterMarket(
            symbol=sym,
            market_id=mid,
            size_decimals=int(item.get("size_decimals", 4)),
            price_decimals=int(item.get("price_decimals", 2)),
            min_base_amount=float(item.get("min_base_amount", 0.0)),
        )
    out: Dict[str, LighterMarket] = {}
    for s in target_symbols:
        u = s.strip().upper().removesuffix("-USD")
        if u in by_sym:
            out[u] = by_sym[u]
        else:
            logging.warning("Lighter symbol %s not found active; skipping", u)
    if not out:
        raise RuntimeError(f"None of {target_symbols} found active on Lighter")
    return out


class BinanceLighterLeadLag:
    def __init__(self, args: argparse.Namespace, markets: Dict[str, LighterMarket]) -> None:
        self.args = args
        self.is_live = args.mode == "live"
        self.states: Dict[str, SymState] = {sym: SymState(m) for sym, m in markets.items()}
        self.id_to_sym: Dict[int, str] = {m.market_id: sym for sym, m in markets.items()}
        self.bn_to_sym: Dict[str, str] = {f"{sym}USDT": sym for sym in markets}
        self.live_client: Optional[LighterLiveClient] = None
        self.stop_event = asyncio.Event()
        self.started_mono = time.monotonic()
        self.next_trig_id = 1
        self.next_cid = int(time.time() * 1000) % 1_000_000_000

        self.triggers = 0
        self.hits = 0
        self.misses = 0
        self.rtt_sum = 0.0
        self.rtt_cnt = 0
        self.mtm_sum = [0.0, 0.0, 0.0, 0.0]
        self.mtm_cnt = [0, 0, 0, 0]
        self.miss_mtm_sum = [0.0, 0.0, 0.0, 0.0]
        self.miss_mtm_cnt = [0, 0, 0, 0]
        self.gross_pnl_usd = 0.0
        self.total_fee_usd = 0.0
        self.realized_pnl_usd = 0.0

        self.log_path = Path(args.log_path)
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        self.hard_stop_path = Path(args.hard_stop_file)

    def _log_jsonl(self, rec: Dict[str, Any]) -> None:
        with self.log_path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")

    def _trigger_hard_stop(self, reason: str) -> None:
        self.hard_stop_path.parent.mkdir(parents=True, exist_ok=True)
        self.hard_stop_path.write_text(
            json.dumps({"ts_ms": now_ms(), "reason": reason, "realized_pnl_usd": self.realized_pnl_usd}, indent=2),
            encoding="utf-8",
        )
        logging.error("HARD STOP TRIGGERED: %s (pnl=$%.4f)", reason, self.realized_pnl_usd)
        self.stop_event.set()

    async def _fire_ioc(self, st: SymState, side: str, jump_bps: float, edge_bps: float, bbo_px: float) -> None:
        st.in_flight = True
        self.triggers += 1
        trig_id = self.next_trig_id
        self.next_trig_id += 1
        cid = self.next_cid
        self.next_cid += 1

        slip = self.args.entry_slip_bps * 1e-4
        lim_px = bbo_px * (1.0 + slip) if side == "BUY" else bbo_px * (1.0 - slip)
        qty_raw = to_dec(self.args.order_usd) / to_dec(lim_px)
        qty = quantize_dec(qty_raw, st.market.lot_size_dec, ROUND_DOWN)
        if float(qty) < st.market.min_base_amount:
            qty = quantize_dec(to_dec(st.market.min_base_amount), st.market.lot_size_dec, ROUND_CEILING)

        try:
            if self.is_live and self.live_client is not None:
                status, f_qty, avg_px, rtt_ms, detail = await self.live_client.send_ioc_order(
                    st.market, cid, side, qty, lim_px, reduce_only=False
                )
                self.rtt_sum += rtt_ms
                self.rtt_cnt += 1
                hit = status == "FILLED" and f_qty > D0
                fill_px = avg_px if hit else lim_px
                logging.info(
                    "LIVE IOC #%d %s %s jump=%+.2fbp edge=%+.2fbp lim=%.5f rtt=%.1fms status=%s qty=%s avg=%.5f (%s)",
                    trig_id, st.market.symbol, side, jump_bps, edge_bps, lim_px, rtt_ms, status, f_qty, avg_px, detail,
                )
            else:
                status, f_qty, fill_px, rtt_ms, detail = "SHADOW_HIT", qty, bbo_px, 0.0, "shadow"
                hit = True
                logging.info(
                    "SHADOW IOC #%d %s %s jump=%+.2fbp edge=%+.2fbp bbo=%.5f qty=%s",
                    trig_id, st.market.symbol, side, jump_bps, edge_bps, bbo_px, qty,
                )

            if hit:
                self.hits += 1
                st.active_pos = ActivePos(side=side, qty=f_qty, entry_px=fill_px, opened_mono=time.monotonic())
            else:
                self.misses += 1
                # Reconcile UNKNOWN entry timeouts so a filled order is never orphaned
                if self.is_live and self.live_client is not None and status == "UNKNOWN":
                    await asyncio.sleep(0.5)
                    positions = await self.live_client.fetch_positions()
                    if positions is not None:
                        live_pos = positions.get(st.market.market_id, D0)
                        if abs(live_pos) >= st.market.lot_size_dec:
                            rec_side = "BUY" if live_pos > D0 else "SELL"
                            st.active_pos = ActivePos(
                                side=rec_side, qty=abs(live_pos), entry_px=bbo_px, opened_mono=time.monotonic()
                            )
                            self.hits += 1
                            self.misses = max(0, self.misses - 1)
                            hit = True
                            logging.warning(
                                "RECONCILED UNKNOWN ENTRY %s %s qty=%s via AccountApi",
                                st.market.symbol, rec_side, abs(live_pos),
                            )

            st.pending_mtm.append(
                PendingMtm(
                    trig_id=trig_id,
                    symbol=st.market.symbol,
                    ts_mono=time.monotonic(),
                    side=side,
                    ref_px=fill_px,
                    hit=hit,
                )
            )
            self._log_jsonl({
                "ev": "ioc_trigger",
                "id": trig_id,
                "ts_ms": now_ms(),
                "mode": self.args.mode.upper(),
                "symbol": st.market.symbol,
                "side": side,
                "jump_bps": round(jump_bps, 3),
                "edge_bps": round(edge_bps, 3),
                "bbo_px": bbo_px,
                "lim_px": round(lim_px, st.market.price_decimals),
                "hit": hit,
                "status": status,
                "filled_qty": float(f_qty),
                "fill_px": fill_px,
                "rtt_ms": round(rtt_ms, 2),
                "detail": detail,
            })
        finally:
            st.in_flight = False

    async def _unwind_pos(self, st: SymState, reason: str, bbo: Tuple[float, float, float, float]) -> None:
        pos = st.active_pos
        if pos is None or st.in_flight:
            return
        st.in_flight = True
        exit_side = "SELL" if pos.side == "BUY" else "BUY"
        bid, ask, _, _ = bbo
        slip = 3.0 * 1e-4
        lim_px = bid * (1.0 - slip) if exit_side == "SELL" else ask * (1.0 + slip)
        cid = self.next_cid
        self.next_cid += 1

        try:
            if self.is_live and self.live_client is not None:
                status, f_qty, avg_px, rtt_ms, detail = await self.live_client.send_ioc_order(
                    st.market, cid, exit_side, pos.qty, lim_px, reduce_only=True
                )
                if status == "FILLED" and f_qty > D0:
                    sign = 1.0 if pos.side == "BUY" else -1.0
                    gross_pnl = sign * (avg_px - pos.entry_px) * float(f_qty)
                    fee_rate = self.args.taker_fee_bps * 1e-4
                    fee_usd = (pos.entry_px + avg_px) * float(f_qty) * fee_rate
                    net_pnl = gross_pnl - fee_usd
                    self.gross_pnl_usd += gross_pnl
                    self.total_fee_usd += fee_usd
                    self.realized_pnl_usd += net_pnl
                    rem = pos.qty - f_qty
                    st.active_pos = ActivePos(pos.side, rem, pos.entry_px, pos.opened_mono) if rem >= st.market.lot_size_dec else None
                    logging.info(
                        "EXIT %s %s (%s) qty=%s exit_px=%.5f gross=$%+.4f fee=$%.4f net=$%+.4f rtt=%.1fms",
                        st.market.symbol, exit_side, reason, f_qty, avg_px, gross_pnl, fee_usd, net_pnl, rtt_ms,
                    )
                    self._log_jsonl({
                        "ev": "exit_fill", "ts_ms": now_ms(), "symbol": st.market.symbol,
                        "reason": reason, "exit_side": exit_side, "qty": float(f_qty),
                        "entry_px": pos.entry_px, "exit_px": avg_px,
                        "gross_pnl_usd": round(gross_pnl, 6), "fee_usd": round(fee_usd, 6),
                        "pnl_usd": round(net_pnl, 6), "rtt_ms": round(rtt_ms, 2), "detail": detail,
                    })
                    if self.realized_pnl_usd <= -self.args.daily_loss_limit:
                        self._trigger_hard_stop("daily_loss_limit")
                else:
                    # Reconcile ground-truth position via AccountApi so poll_timeout never loops forever
                    positions = await self.live_client.fetch_positions()
                    if positions is not None:
                        live_pos = positions.get(st.market.market_id, D0)
                        if abs(live_pos) < st.market.lot_size_dec:
                            logging.info(
                                "EXIT %s (%s) confirmed flat via AccountApi after status=%s",
                                st.market.symbol, reason, status,
                            )
                            st.active_pos = None
                            self._log_jsonl({
                                "ev": "exit_reconciled_flat", "ts_ms": now_ms(),
                                "symbol": st.market.symbol, "reason": reason, "detail": detail,
                            })
                        else:
                            st.active_pos = ActivePos(pos.side, abs(live_pos), pos.entry_px, pos.opened_mono)
                            logging.warning("EXIT %s %s still open (qty=%s): status=%s (%s)", st.market.symbol, reason, live_pos, status, detail)
                            await asyncio.sleep(1.5)
                    else:
                        logging.warning("EXIT %s %s not filled: status=%s (%s)", st.market.symbol, reason, status, detail)
                        await asyncio.sleep(1.5)
            else:
                exit_px = bid if exit_side == "SELL" else ask
                sign = 1.0 if pos.side == "BUY" else -1.0
                pnl = sign * (exit_px - pos.entry_px) * float(pos.qty)
                self.realized_pnl_usd += pnl
                st.active_pos = None
                self._log_jsonl({
                    "ev": "exit_fill", "ts_ms": now_ms(), "symbol": st.market.symbol,
                    "reason": reason, "mode": "SHADOW", "entry_px": pos.entry_px,
                    "exit_px": exit_px, "pnl_usd": round(pnl, 6),
                })
        finally:
            st.in_flight = False

    def _on_bn_tick(self, sym: str, mid: float, now_mono: float) -> None:
        st = self.states.get(sym)
        if st is None:
            return
        st.last_bn_px = mid
        st.last_bn_mono = now_mono
        st.bn_hist.append((now_mono, mid))
        while len(st.bn_hist) > 1 and (now_mono - st.bn_hist[0][0]) > 0.20:
            st.bn_hist.popleft()
        old_px = st.bn_hist[0][1]
        jump_bps = (mid - old_px) / old_px * 1e4 if old_px > 0 else 0.0

        if (
            st.active_pos is not None
            or st.in_flight
            or (now_mono - self.started_mono) < self.args.warmup_secs
            or (now_mono - st.last_fire_mono) < (self.args.cooldown_ms / 1000.0)
            or st.ema_basis is None
            or (now_mono - st.book.ts_mono) > 2.5
        ):
            return

        open_count = sum(1 for x in self.states.values() if x.active_pos is not None or x.in_flight)
        if open_count >= self.args.max_open_positions:
            return

        bbo = st.book.bbo()
        if bbo is None:
            return
        bid, ask, bid_sz, ask_sz = bbo
        implied = mid * (1.0 + st.ema_basis)
        buy_edge = (implied - ask) / ask * 1e4
        sell_edge = (bid - implied) / bid * 1e4

        if jump_bps >= self.args.jump_bps and buy_edge >= self.args.min_edge_bps and (ask * ask_sz) >= self.args.order_usd:
            st.in_flight = True
            st.last_fire_mono = now_mono
            asyncio.create_task(self._fire_ioc(st, "BUY", jump_bps, buy_edge, ask))
        elif jump_bps <= -self.args.jump_bps and sell_edge >= self.args.min_edge_bps and (bid * bid_sz) >= self.args.order_usd:
            st.in_flight = True
            st.last_fire_mono = now_mono
            asyncio.create_task(self._fire_ioc(st, "SELL", jump_bps, sell_edge, bid))

    def _on_lighter_book(self, st: SymState, now_mono: float) -> None:
        bbo = st.book.bbo()
        if bbo is None:
            return
        bid, ask, _, _ = bbo
        l_mid = 0.5 * (bid + ask)

        if st.last_bn_px > 0 and (now_mono - st.last_bn_mono) <= 0.5:
            raw_b = (l_mid - st.last_bn_px) / st.last_bn_px
            if st.ema_basis is None:
                st.ema_basis = raw_b
            else:
                dt = max(0.0, now_mono - st.last_basis_mono)
                alpha = 1.0 - math.exp(-dt * math.log(2.0) / self.args.basis_ema_secs)
                st.ema_basis += alpha * (raw_b - st.ema_basis)
            st.last_basis_mono = now_mono

        # Settle pending MTMs (+1s/+5s/+10s/+30s)
        for pm in st.pending_mtm:
            age = now_mono - pm.ts_mono
            sign = 1.0 if pm.side == "BUY" else -1.0
            mtm = sign * (l_mid - pm.ref_px) / pm.ref_px * 1e4
            for i, h in enumerate(MTM_HORIZONS):
                if not pm.done[i] and age >= h:
                    pm.done[i] = True
                    pm.vals[i] = mtm
                    if pm.hit:
                        self.mtm_sum[i] += mtm
                        self.mtm_cnt[i] += 1
                    else:
                        self.miss_mtm_sum[i] += mtm
                        self.miss_mtm_cnt[i] += 1
        while st.pending_mtm and st.pending_mtm[0].done[3]:
            done = st.pending_mtm.popleft()
            self._log_jsonl({
                "ev": "mtm_settled",
                "id": done.trig_id,
                "symbol": done.symbol,
                "ts_ms": now_ms(),
                "hit": done.hit,
                "mtm_1s": round(done.vals[0], 3),
                "mtm_5s": round(done.vals[1], 3),
                "mtm_10s": round(done.vals[2], 3),
                "mtm_30s": round(done.vals[3], 3),
            })

    async def _run_binance_ws(self) -> None:
        streams = "/".join(f"{s.lower()}@bookTicker" for s in self.bn_to_sym)
        url = f"wss://fstream.binance.com/stream?streams={streams}"
        while not self.stop_event.is_set():
            try:
                async with websockets.connect(url, ping_interval=20, ping_timeout=10) as ws:
                    logging.info("Binance multi-symbol WS connected (%d streams)", len(self.bn_to_sym))
                    async for txt in ws:
                        if self.stop_event.is_set():
                            break
                        v = json.loads(txt)
                        data = v.get("data", v)
                        raw_s = data.get("s", "")
                        sym = self.bn_to_sym.get(raw_s)
                        if sym:
                            b, a = float(data.get("b", 0)), float(data.get("a", 0))
                            if b > 0 and a >= b:
                                self._on_bn_tick(sym, 0.5 * (b + a), time.monotonic())
            except Exception as exc:
                logging.warning("Binance WS disconnected: %s", exc)
            if not self.stop_event.is_set():
                await asyncio.sleep(2.0)

    async def _run_lighter_ws(self) -> None:
        while not self.stop_event.is_set():
            try:
                async with websockets.connect(LIGHTER_WS_URL, ping_interval=20, ping_timeout=10) as ws:
                    logging.info("Lighter WS connected (%d markets)", len(self.states))
                    for st in self.states.values():
                        st.book.clear()
                        await ws.send(json.dumps({"type": "subscribe", "channel": f"order_book/{st.market.market_id}"}))
                    async for txt in ws:
                        if self.stop_event.is_set():
                            break
                        msg = json.loads(txt)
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
                        except ValueError:
                            continue
                        sym = self.id_to_sym.get(mid)
                        if not sym:
                            continue
                        ob = msg.get("order_book") or {}
                        is_snap = mtype.startswith("subscribed")
                        now_mono = time.monotonic()
                        self.states[sym].book.apply(ob.get("bids"), ob.get("asks"), is_snap, now_mono)
                        self._on_lighter_book(self.states[sym], now_mono)
            except Exception as exc:
                logging.warning("Lighter WS disconnected: %s", exc)
            if not self.stop_event.is_set():
                await asyncio.sleep(2.0)

    async def _run_monitor_loop(self) -> None:
        last_summary = time.monotonic()
        while not self.stop_event.is_set():
            await asyncio.sleep(0.25)
            now_mono = time.monotonic()
            if self.args.duration > 0 and (now_mono - self.started_mono) >= self.args.duration:
                logging.info("Duration reached; stopping cleanly")
                self.stop_event.set()
                break

            # Check 0-fee 2-stage exit on active positions
            for st in self.states.values():
                pos = st.active_pos
                if pos is None or st.in_flight:
                    continue
                bbo = st.book.bbo()
                if bbo is None:
                    continue
                l_mid = 0.5 * (bbo[0] + bbo[1])
                sign = 1.0 if pos.side == "BUY" else -1.0
                upnl_bps = sign * (l_mid - pos.entry_px) / pos.entry_px * 1e4
                held_s = now_mono - pos.opened_mono
                if upnl_bps <= -self.args.stop_loss_bps:
                    asyncio.create_task(self._unwind_pos(st, "stop_loss", bbo))
                elif upnl_bps >= self.args.take_profit_bps:
                    asyncio.create_task(self._unwind_pos(st, "take_profit", bbo))
                elif held_s >= self.args.exit_hold_secs:
                    asyncio.create_task(self._unwind_pos(st, f"timeout_{self.args.exit_hold_secs:g}s", bbo))

            if now_mono - last_summary >= 60.0:
                last_summary = now_mono
                ready = sum(1 for x in self.states.values() if x.ema_basis is not None and x.book.bbo() is not None)
                open_p = sum(1 for x in self.states.values() if x.active_pos is not None)
                hit_pct = (100.0 * self.hits / self.triggers) if self.triggers else 0.0
                avg_rtt = (self.rtt_sum / self.rtt_cnt) if self.rtt_cnt else 0.0
                m = lambda i: (self.mtm_sum[i] / self.mtm_cnt[i]) if self.mtm_cnt[i] else 0.0
                mm = lambda i: (self.miss_mtm_sum[i] / self.miss_mtm_cnt[i]) if self.miss_mtm_cnt[i] else 0.0
                logging.info(
                    "60s Summary | mode=%s tier=%s ready=%d/%d open=%d triggers=%d hits=%d (%.1f%%) avg_rtt=%.1fms "
                    "hit_mk(1/5/10s)=%+.2f/%+.2f/%+.2fbp miss_mk(1/5s)=%+.2f/%+.2fbp gross=$%+.4f fee=$%.4f net=$%+.4f",
                    self.args.mode.upper(), self.args.account_tier.upper(), ready, len(self.states), open_p,
                    self.triggers, self.hits, hit_pct, avg_rtt, m(0), m(1), m(2), mm(0), mm(1),
                    self.gross_pnl_usd, self.total_fee_usd, self.realized_pnl_usd,
                )

    async def run(self) -> None:
        if self.is_live:
            is_prem = self.args.account_tier == "premium"
            self.live_client = LighterLiveClient(
                initial_poll_delay_s=0.06 if is_prem else 0.35,
                poll_interval_s=0.25 if is_prem else 0.40,
            )
            positions = await self.live_client.fetch_positions()
            if positions is not None:
                for sym, st in self.states.items():
                    p = positions.get(st.market.market_id, D0)
                    if abs(p) >= st.market.lot_size_dec:
                        raise RuntimeError(f"Refusing to start with non-zero Lighter {sym} position: {p}")
            logging.warning(
                "LIVE MAINNET ENABLED on Lighter (%s, taker_fee=%.2fbp) | symbols=%s jump=%.1fbp edge=%.1fbp",
                self.args.account_tier.upper(), self.args.taker_fee_bps, list(self.states.keys()),
                self.args.jump_bps, self.args.min_edge_bps,
            )

        tasks = [
            asyncio.create_task(self._run_binance_ws(), name="binance_ws"),
            asyncio.create_task(self._run_lighter_ws(), name="lighter_ws"),
            asyncio.create_task(self._run_monitor_loop(), name="monitor"),
        ]
        try:
            await self.stop_event.wait()
        finally:
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            if self.live_client is not None:
                await self.live_client.close()


def run_self_test() -> None:
    ob = LighterOrderBook()
    ob.apply([{"price": "100.0", "size": "2.0"}], [{"price": "100.2", "size": "3.0"}], True, 1.0)
    assert ob.bbo() == (100.0, 100.2, 2.0, 3.0)
    ob.apply([{"price": "100.0", "size": "0"}], [{"price": "100.1", "size": "1.5"}], False, 2.0)
    assert ob.bbo() is None
    ob.apply([{"price": "99.9", "size": "1.0"}], [], False, 3.0)
    assert ob.bbo() == (99.9, 100.1, 1.0, 1.5)
    assert quantize_dec(Decimal("1.23456"), Decimal("0.01"), ROUND_DOWN) == Decimal("1.23")
    print("binance_lighter_leadlag.py --self-test PASSED")


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="binance_usdm -> Lighter Multi-Symbol Lead-Lag IOC Engine")
    p.add_argument("--mode", choices=("shadow", "live"), default="shadow")
    p.add_argument("--confirm-mainnet", action="store_true")
    p.add_argument("--account-tier", choices=("standard", "premium"), default="standard")
    p.add_argument("--taker-fee-bps", type=float, default=None, help="Override taker fee bps (default: 0.0 standard, 2.0 premium)")
    p.add_argument("--symbols", default=DEFAULT_SYMBOLS)
    p.add_argument("--order-usd", type=float, default=50.0)
    p.add_argument("--max-open-positions", type=int, default=2)
    p.add_argument("--jump-bps", type=float, default=None, help="Default: 4.0 standard, 5.5 premium")
    p.add_argument("--min-edge-bps", type=float, default=None, help="Default: 4.0 standard, 6.0 premium")
    p.add_argument("--entry-slip-bps", type=float, default=2.0)
    p.add_argument("--basis-ema-secs", type=float, default=60.0)
    p.add_argument("--warmup-secs", type=float, default=15.0)
    p.add_argument("--cooldown-ms", type=float, default=3000.0)
    p.add_argument("--exit-hold-secs", type=float, default=5.0)
    p.add_argument("--take-profit-bps", type=float, default=10.0)
    p.add_argument("--stop-loss-bps", type=float, default=12.0)
    p.add_argument("--daily-loss-limit", type=float, default=8.0)
    p.add_argument("--duration", type=float, default=0.0)
    p.add_argument("--log-path", default="logs/lighter_leadlag.jsonl")
    p.add_argument("--hard-stop-file", default="logs/lighter_leadlag_hard_stop.json")
    p.add_argument("--self-test", action="store_true")
    args = p.parse_args()
    is_prem = args.account_tier == "premium"
    if args.taker_fee_bps is None:
        args.taker_fee_bps = 2.0 if is_prem else 0.0
    if args.jump_bps is None:
        args.jump_bps = 5.5 if is_prem else 4.0
    if args.min_edge_bps is None:
        args.min_edge_bps = 6.0 if is_prem else 4.0
    return args


async def async_main(args: argparse.Namespace) -> int:
    if aiohttp is None or websockets is None:
        raise RuntimeError("Missing aiohttp/websockets; run with .venv-lighter/bin/python")
    if Path(args.hard_stop_file).exists():
        raise RuntimeError(f"Persistent hard-stop lock active at {args.hard_stop_file}")
    if args.mode == "live":
        if not args.confirm_mainnet or os.getenv("MAINNET_LIVE") != "YES":
            raise RuntimeError("LIVE MODE BLOCKED: requires BOTH --confirm-mainnet AND MAINNET_LIVE=YES")
        missing = [k for k in ("LIGHTER_ACCOUNT_INDEX", "LIGHTER_API_KEY_INDEX", "LIGHTER_API_PRIVATE_KEY") if not os.getenv(k)]
        if missing:
            raise RuntimeError(f"Missing Lighter env vars: {', '.join(missing)}")

    target_syms = [s.strip() for s in args.symbols.split(",") if s.strip()]
    async with aiohttp.ClientSession() as session:
        markets = await fetch_lighter_markets(session, target_syms)
    logging.info("Loaded Lighter markets: %s", {k: v.market_id for k, v in markets.items()})

    engine = BinanceLighterLeadLag(args, markets)
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, engine.stop_event.set)
        except NotImplementedError:
            pass
    await engine.run()
    return 0


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = parse_args()
    if args.self_test:
        run_self_test()
        return 0
    return asyncio.run(async_main(args))


if __name__ == "__main__":
    sys.exit(main())
