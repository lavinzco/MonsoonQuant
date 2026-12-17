"""
UsOpenLiveEngine: 0→1 minimal live dual-leg IOC Taker prototype for risex↔arcus US Open basis reversion.
Strictly matches multi_alpha/strategies.py (v2) signal & risk logic.
"""
from __future__ import annotations

import asyncio
import logging
import math
import statistics
from collections import deque
from dataclasses import dataclass
from decimal import Decimal
from typing import Protocol

from common import (
    BookTop,
    DEFAULT_SYMBOLS,
    JsonlLogger,
    MarketSpec,
    OrderExecutionResult,
    compute_common_qty,
    compute_ioc_limit_price,
    now_ns,
)

log = logging.getLogger("us_open_strategy")


class VenueExecutor(Protocol):
    specs: dict[str, MarketSpec]
    books: dict[str, BookTop]

    async def place_order(
        self,
        symbol: str,
        side: str,
        price: Decimal,
        quantity: Decimal,
        tif: str = "IOC",
        reduce_only: bool = False,
        expected_ref_price: float = 0.0,
        timeout_s: float = 5.0,
    ) -> OrderExecutionResult: ...


@dataclass
class StrategyConfig:
    symbols: tuple[str, ...] = DEFAULT_SYMBOLS
    notional_usd: float = 60.0              # 0→1 small capital ($50-$100/leg)
    max_slippage_bps: float = 15.0          # IOC limit cap beyond BBO
    entry_dev_bps: float = 25.0             # |basis - mu| >= 25 bps
    net_edge_min_bps: float = 20.0          # |dev| - (rx_spread + ax_spread) >= 20 bps (v2 filter)
    exit_dev_bps: float = 6.0               # revert within 6 bps of pre-open anchor
    max_hold_s: float = 300.0               # 5 min hard timeout
    cooldown_s: float = 300.0               # 5 min per-symbol cooldown
    persist_min_s: float = 1.0              # deviation must persist >= 1.0s
    persist_min_ticks: int = 2              # across >= 2 book updates
    min_anchor_samples: int = 30            # 30 * 10s = 5 min warmup minimum
    max_book_age_s: float = 5.0
    max_price_align_dev: float = 0.015      # 1.5% sanity guard
    window_start_utc_sec: int = 14 * 3600 + 30 * 60   # 14:30:00 UTC (22:30 CST)
    window_end_utc_sec: int = 14 * 3600 + 35 * 60     # 14:35:00 UTC (22:35 CST)
    max_trades_per_session: int = 6         # hard safety cap for 0→1 validation
    dry_run: bool = True


@dataclass
class _SymbolState:
    status: str = "FLAT"        # FLAT | ENTERING | OPEN | EXITING
    trade_id: str = ""
    direction: int = 0          # -1: SELL risex / BUY arcus; +1: BUY risex / SELL arcus
    ent_ts_ns: int = 0
    ent_anchor: float = 0.0
    ent_dev: float = 0.0
    open_qty: Decimal = Decimal("0")
    rx_entry_px: Decimal = Decimal("0")
    ax_entry_px: Decimal = Decimal("0")
    entry_fees_usd: Decimal = Decimal("0")
    cooldown_until_ns: int = 0
    persist_sign: int = 0
    persist_start_ns: int = 0
    persist_count: int = 0


def _is_price_aligned(p1: float, p2: float, max_rel_dev: float) -> bool:
    if p1 <= 0 or p2 <= 0 or not (math.isfinite(p1) and math.isfinite(p2)):
        return False
    return abs(p1 - p2) / min(p1, p2) <= max_rel_dev


class UsOpenLiveEngine:
    def __init__(
        self,
        cfg: StrategyConfig,
        risex: VenueExecutor,
        arcus: VenueExecutor,
        telemetry: JsonlLogger | None = None,
        initial_anchors: dict[str, float] | None = None,
        clock_ns=now_ns,
    ) -> None:
        self.cfg = cfg
        self.risex = risex
        self.arcus = arcus
        self.telemetry = telemetry
        self._clock_ns = clock_ns

        self.active_symbols = tuple(
            s for s in cfg.symbols if s in risex.specs and s in arcus.specs
        )
        self._watch = set(self.active_symbols)
        self._state: dict[str, _SymbolState] = {s: _SymbolState() for s in self.active_symbols}
        # 6h rolling history at 10s cadence (2160 samples)
        self._hist: dict[str, deque[float]] = {s: deque(maxlen=2160) for s in self.active_symbols}
        self._last_hist_sec10: dict[str, int] = {s: -1 for s in self.active_symbols}
        self._cached_mu: dict[str, float | None] = {s: None for s in self.active_symbols}

        if initial_anchors:
            for s, val in initial_anchors.items():
                if s in self._hist and math.isfinite(val):
                    for _ in range(max(cfg.min_anchor_samples, 30)):
                        self._hist[s].append(float(val))
                    self._cached_mu[s] = float(val)

        self._seq = 0
        self.session_trades = 0
        self.closed_trades: list[dict] = []
        self._tasks: set[asyncio.Task[None]] = set()

    def get_anchors(self) -> dict[str, float]:
        return {s: mu for s, mu in self._cached_mu.items() if mu is not None}

    def on_book(self, bt: BookTop) -> None:
        sym = bt.symbol
        if sym not in self._watch:
            return
        bk_rx = self.risex.books.get(sym)
        bk_ax = self.arcus.books.get(sym)
        if bk_rx is None or bk_ax is None or not bk_rx.valid or not bk_ax.valid:
            return

        now = self._clock_ns()
        max_age_ns = int(self.cfg.max_book_age_s * 1e9)
        if (now - bk_rx.local_ts_ns) > max_age_ns or (now - bk_ax.local_ts_ns) > max_age_ns:
            return
        if not _is_price_aligned(bk_rx.mid, bk_ax.mid, self.cfg.max_price_align_dev):
            return

        basis = (bk_rx.mid / bk_ax.mid - 1.0) * 10_000.0
        sec_of_day = int((now // 1_000_000_000) % 86_400)
        in_window = self.cfg.window_start_utc_sec <= sec_of_day <= self.cfg.window_end_utc_sec

        # Update causal 10s anchor ONLY outside active open-auction spike window
        sec10 = now // 10_000_000_000
        if sec10 > self._last_hist_sec10[sym]:
            self._last_hist_sec10[sym] = sec10
            if not in_window:
                self._hist[sym].append(basis)
                if len(self._hist[sym]) >= self.cfg.min_anchor_samples:
                    self._cached_mu[sym] = statistics.median(self._hist[sym])

        mu = self._cached_mu[sym]
        if mu is None:
            return

        dev = basis - mu
        st = self._state[sym]

        if st.status == "FLAT":
            if not in_window or now < st.cooldown_until_ns or self.session_trades >= self.cfg.max_trades_per_session:
                st.persist_count = 0
                return
            if abs(dev) >= self.cfg.entry_dev_bps:
                sgn = 1 if dev > 0 else -1
                if st.persist_sign != sgn or st.persist_count == 0:
                    st.persist_sign = sgn
                    st.persist_start_ns = now
                    st.persist_count = 1
                else:
                    st.persist_count += 1
                held_persist = (now - st.persist_start_ns) / 1e9
                if st.persist_count >= self.cfg.persist_min_ticks and held_persist >= self.cfg.persist_min_s:
                    rt_spd = bk_rx.spread_bps + bk_ax.spread_bps
                    net_edge = abs(dev) - rt_spd
                    if net_edge >= self.cfg.net_edge_min_bps:
                        self._spawn(self._enter_pair(sym, st, -sgn, mu, dev, bk_rx, bk_ax))
            else:
                st.persist_count = 0

        elif st.status == "OPEN":
            held_s = (now - st.ent_ts_ns) / 1e9
            dev_from_ent = basis - st.ent_anchor
            reverted = (st.direction == -1 and dev_from_ent <= self.cfg.exit_dev_bps) or (
                st.direction == +1 and dev_from_ent >= -self.cfg.exit_dev_bps
            )
            if reverted or held_s >= self.cfg.max_hold_s:
                reason = "reverted" if reverted else "timeout"
                self._spawn(self._exit_pair(sym, st, reason, dev_from_ent, bk_rx, bk_ax))

    def _spawn(self, coro) -> None:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def wait_pending_tasks(self) -> None:
        if self._tasks:
            await asyncio.gather(*list(self._tasks), return_exceptions=True)

    async def _submit_leg(
        self,
        venue: VenueExecutor,
        venue_name: str,
        symbol: str,
        side: str,
        bbo_price: float,
        qty: Decimal,
        slippage_bps: float,
        reduce_only: bool,
    ) -> OrderExecutionResult:
        spec = venue.specs[symbol]
        limit_px = compute_ioc_limit_price(side, bbo_price, slippage_bps, spec.tick_size)
        if self.cfg.dry_run:
            fee_bps = Decimal("3.0") if venue_name == "risex" else Decimal("2.25")
            px = Decimal(str(bbo_price))
            fee = qty * px * fee_bps / Decimal("10000")
            return OrderExecutionResult(
                venue=venue_name,
                symbol=symbol,
                side=side,
                requested_qty=qty,
                limit_price=limit_px,
                filled_qty=qty,
                avg_price=px,
                fee_usd=fee,
                status="DRY_RUN",
                expected_ref_price=bbo_price,
                slippage_bps=0.0,
            )
        try:
            return await venue.place_order(
                symbol=symbol,
                side=side,
                price=limit_px,
                quantity=qty,
                tif="IOC",
                reduce_only=reduce_only,
                expected_ref_price=bbo_price,
            )
        except Exception as exc:
            log.exception("Order error on %s %s %s: %s", venue_name, symbol, side, exc)
            return OrderExecutionResult(
                venue=venue_name,
                symbol=symbol,
                side=side,
                requested_qty=qty,
                limit_price=limit_px,
                filled_qty=Decimal("0"),
                avg_price=Decimal("0"),
                fee_usd=Decimal("0"),
                status="ERROR",
                expected_ref_price=bbo_price,
                error=str(exc),
            )

    async def _enter_pair(
        self,
        sym: str,
        st: _SymbolState,
        direction: int,
        mu: float,
        dev: float,
        bk_rx: BookTop,
        bk_ax: BookTop,
    ) -> None:
        if st.status != "FLAT":
            return
        rx_spec = self.risex.specs[sym]
        ax_spec = self.arcus.specs[sym]
        qty = compute_common_qty(self.cfg.notional_usd, bk_ax.mid, rx_spec, ax_spec)
        if qty <= 0:
            log.warning("[%s] Computed qty=0 for notional=$%.2f; skipping", sym, self.cfg.notional_usd)
            st.cooldown_until_ns = self._clock_ns() + int(self.cfg.cooldown_s * 1e9)
            return

        self._seq += 1
        self.session_trades += 1
        st.status = "ENTERING"
        st.trade_id = f"open-{sym}-{self._seq}"
        st.direction = direction
        st.ent_anchor = mu
        st.ent_dev = dev
        st.persist_count = 0

        rx_side = "BUY" if direction > 0 else "SELL"
        ax_side = "SELL" if direction > 0 else "BUY"
        rx_ref = bk_rx.ask if rx_side == "BUY" else bk_rx.bid
        ax_ref = bk_ax.ask if ax_side == "BUY" else bk_ax.bid

        log.info(
            "[%s] ENTRY SIGNAL %s | dir=%s | dev=%+.1fbp (mu=%+.1fbp) | spd=%.1f+%.1fbp | qty=%s | dry_run=%s",
            sym, st.trade_id, f"{rx_side}:rx/{ax_side}:ax", dev, mu, bk_rx.spread_bps, bk_ax.spread_bps, qty, self.cfg.dry_run
        )
        if self.telemetry:
            self.telemetry.write("entry_signal", {
                "trade_id": st.trade_id,
                "symbol": sym,
                "direction": direction,
                "mu_bps": round(mu, 2),
                "dev_bps": round(dev, 2),
                "rx_spread_bps": round(bk_rx.spread_bps, 2),
                "ax_spread_bps": round(bk_ax.spread_bps, 2),
                "qty": str(qty),
                "dry_run": self.cfg.dry_run,
            })

        res_rx, res_ax = await asyncio.gather(
            self._submit_leg(self.risex, "risex", sym, rx_side, rx_ref, qty, self.cfg.max_slippage_bps, False),
            self._submit_leg(self.arcus, "arcus", sym, ax_side, ax_ref, qty, self.cfg.max_slippage_bps, False),
        )
        if self.telemetry:
            self.telemetry.write_exec("entry_fill", st.trade_id, res_rx)
            self.telemetry.write_exec("entry_fill", st.trade_id, res_ax)

        log.info(
            "[%s] ENTRY RESULT %s | rx=%s qty=%s px=%s rtt=%.0f/%.0fms slip=%+.1fbp | ax=%s qty=%s px=%s rtt=%.0f/%.0fms slip=%+.1fbp",
            sym, st.trade_id,
            res_rx.status, res_rx.filled_qty, res_rx.avg_price, res_rx.ack_rtt_ms, res_rx.fill_rtt_ms, res_rx.slippage_bps,
            res_ax.status, res_ax.filled_qty, res_ax.avg_price, res_ax.ack_rtt_ms, res_ax.fill_rtt_ms, res_ax.slippage_bps,
        )

        matched_qty = min(res_rx.filled_qty, res_ax.filled_qty)
        diff = res_rx.filled_qty - res_ax.filled_qty

        # Immediate orphan / asymmetric partial-fill unwind
        if diff != 0:
            unwind_venue, unwind_name = (self.risex, "risex") if diff > 0 else (self.arcus, "arcus")
            unwind_side = ("SELL" if rx_side == "BUY" else "BUY") if diff > 0 else ("SELL" if ax_side == "BUY" else "BUY")
            unwind_qty = abs(diff)
            ubk = unwind_venue.books.get(sym)
            uref = (ubk.ask if unwind_side == "BUY" else ubk.bid) if ubk else (rx_ref if diff > 0 else ax_ref)
            log.warning("[%s] ORPHAN/PARTIAL UNWIND on %s: %s %s", sym, unwind_name, unwind_side, unwind_qty)
            ures = await self._submit_leg(
                unwind_venue, unwind_name, sym, unwind_side, uref, unwind_qty,
                self.cfg.max_slippage_bps * 2.0, True,
            )
            if self.telemetry:
                self.telemetry.write_exec("orphan_unwind", st.trade_id, ures)

        if matched_qty > 0:
            st.open_qty = matched_qty
            st.rx_entry_px = res_rx.avg_price
            st.ax_entry_px = res_ax.avg_price
            st.entry_fees_usd = res_rx.fee_usd + res_ax.fee_usd
            st.ent_ts_ns = self._clock_ns()
            st.status = "OPEN"
        else:
            st.status = "FLAT"
            st.cooldown_until_ns = self._clock_ns() + int(self.cfg.cooldown_s * 1e9)

    async def _exit_pair(
        self,
        sym: str,
        st: _SymbolState,
        reason: str,
        ex_dev: float,
        bk_rx: BookTop,
        bk_ax: BookTop,
    ) -> None:
        if st.status != "OPEN" or st.open_qty <= 0:
            return
        st.status = "EXITING"
        d = st.direction
        qty = st.open_qty

        rx_side = "SELL" if d > 0 else "BUY"
        ax_side = "BUY" if d > 0 else "SELL"
        rx_ref = bk_rx.ask if rx_side == "BUY" else bk_rx.bid
        ax_ref = bk_ax.ask if ax_side == "BUY" else bk_ax.bid

        log.info("[%s] EXIT SIGNAL %s (%s) | ex_dev=%+.1fbp | qty=%s", sym, st.trade_id, reason, ex_dev, qty)

        res_rx, res_ax = await asyncio.gather(
            self._submit_leg(self.risex, "risex", sym, rx_side, rx_ref, qty, self.cfg.max_slippage_bps, True),
            self._submit_leg(self.arcus, "arcus", sym, ax_side, ax_ref, qty, self.cfg.max_slippage_bps, True),
        )
        if self.telemetry:
            self.telemetry.write_exec("exit_fill", st.trade_id, res_rx)
            self.telemetry.write_exec("exit_fill", st.trade_id, res_ax)

        # Retry any residual exit qty once with wider slippage
        for venue, vname, side, res in (
            (self.risex, "risex", rx_side, res_rx),
            (self.arcus, "arcus", ax_side, res_ax),
        ):
            rem = qty - res.filled_qty
            if rem > 0 and not self.cfg.dry_run:
                log.warning("[%s] EXIT RETRY on %s: %s rem=%s", sym, vname, side, rem)
                bk = venue.books.get(sym)
                ref = (bk.ask if side == "BUY" else bk.bid) if bk else (rx_ref if vname == "risex" else ax_ref)
                retry_res = await self._submit_leg(
                    venue, vname, sym, side, ref, rem, self.cfg.max_slippage_bps * 2.5, True
                )
                if self.telemetry:
                    self.telemetry.write_exec("exit_retry_fill", st.trade_id, retry_res)
                if retry_res.filled_qty < rem:
                    log.error("[%s] EXIT_RESIDUAL_ALERT on %s: remaining=%s", sym, vname, rem - retry_res.filled_qty)

        hold_s = max(0.0, (self._clock_ns() - st.ent_ts_ns) / 1e9)
        gross_rx = float(Decimal(d) * (res_rx.avg_price - st.rx_entry_px) * res_rx.filled_qty) if res_rx.filled else 0.0
        gross_ax = float(Decimal(-d) * (res_ax.avg_price - st.ax_entry_px) * res_ax.filled_qty) if res_ax.filled else 0.0
        total_fees = float(st.entry_fees_usd + res_rx.fee_usd + res_ax.fee_usd)
        net_pnl = gross_rx + gross_ax - total_fees

        summary = {
            "trade_id": st.trade_id,
            "symbol": sym,
            "direction": d,
            "reason": reason,
            "qty": str(qty),
            "hold_s": round(hold_s, 2),
            "ent_dev_bps": round(st.ent_dev, 2),
            "ex_dev_bps": round(ex_dev, 2),
            "gross_usd": round(gross_rx + gross_ax, 4),
            "fee_usd": round(total_fees, 4),
            "net_usd": round(net_pnl, 4),
            "rx_ack_ms": round(res_rx.ack_rtt_ms, 1),
            "ax_ack_ms": round(res_ax.ack_rtt_ms, 1),
            "dry_run": self.cfg.dry_run,
        }
        self.closed_trades.append(summary)
        if self.telemetry:
            self.telemetry.write("closed_trade", summary)
        log.info(
            "[%s] CLOSED %s (%s) | hold=%.1fs | gross=$%+.4f fee=$%.4f net=$%+.4f",
            sym, st.trade_id, reason, hold_s, gross_rx + gross_ax, total_fees, net_pnl,
        )

        st.status = "FLAT"
        st.open_qty = Decimal("0")
        st.cooldown_until_ns = self._clock_ns() + int(self.cfg.cooldown_s * 1e9)
