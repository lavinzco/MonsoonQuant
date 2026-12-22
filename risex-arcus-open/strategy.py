"""
UsOpenLiveEngine: 0→1 minimal live dual-leg IOC Taker prototype for risex↔arcus US Open basis reversion.
Strictly matches multi_alpha/strategies.py (v2) signal & risk logic, hardened against:
- Stale/diverged book blocking OPEN exits (OPEN/RESIDUAL evaluated before entry filters + timer-driven exit)
- max_trades_per_session race (slot reserved synchronously in on_book)
- UNKNOWN fill status after submission (halts symbol in RECONCILE_REQUIRED instead of blind orphan unwind)
- Failed/partial orphan unwind or exit retry (kept in RESIDUAL state, retried on ticks/timer, blocks re-entry)
- Accurate closed_trade PnL accumulating all exit & retry fills
- DST-aware US Open window (09:30–09:35 America/New_York)
"""
from __future__ import annotations

import asyncio
import datetime
import logging
import math
import statistics
from collections import Counter, deque
from dataclasses import asdict, dataclass, field
from decimal import Decimal
from typing import Any, Protocol

from common import (
    BookTop,
    DEFAULT_SYMBOLS,
    JsonlLogger,
    MarketSpec,
    OrderExecutionResult,
    compute_common_qty,
    compute_ioc_limit_price,
    evaluate_depth_vwap,
    now_ns,
)

log = logging.getLogger("us_open_strategy")


def _nth_sunday_of_month(year: int, month: int, n: int) -> int:
    first = datetime.date(year, month, 1)
    # weekday(): Monday=0 ... Sunday=6
    offset = (6 - first.weekday()) % 7
    return 1 + offset + (n - 1) * 7


def is_us_eastern_dst(epoch_s: int) -> bool:
    """Pure-stdlib US Eastern DST check (2nd Sunday of March 07:00 UTC -> 1st Sunday of Nov 06:00 UTC)."""
    dt = datetime.datetime.fromtimestamp(epoch_s, tz=datetime.timezone.utc)
    y = dt.year
    dst_start = datetime.datetime(y, 3, _nth_sunday_of_month(y, 3, 2), 7, 0, 0, tzinfo=datetime.timezone.utc)
    dst_end = datetime.datetime(y, 11, _nth_sunday_of_month(y, 11, 1), 6, 0, 0, tzinfo=datetime.timezone.utc)
    return dst_start <= dt < dst_end


def us_open_window_utc_secs(epoch_s: int, duration_s: int = 300) -> tuple[int, int]:
    """Return (start_sec, end_sec) in UTC for 09:30 ET (13:30 UTC in EDT, 14:30 UTC in EST)."""
    open_hour_utc = 13 if is_us_eastern_dst(epoch_s) else 14
    start = open_hour_utc * 3600 + 30 * 60
    return start, start + duration_s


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
    entry_max_book_age_s: float | None = None  # separate entry freshness cap (e.g. 0.2/0.3/0.5s); None -> max_book_age_s
    require_both_legs_persist_update: bool = False  # require both legs to refresh during persistence window
    max_price_align_dev: float = 0.015      # 1.5% sanity guard
    # None = DST-aware 09:30–09:35 America/New_York; set ints to override explicitly
    window_start_utc_sec: int | None = None
    window_end_utc_sec: int | None = None
    max_trades_per_session: int = 6         # hard safety cap for 0→1 validation
    residual_retry_interval_s: float = 3.0  # minimum interval between RESIDUAL unwind retries
    shadow_min_net_edge_bps: float | None = None  # shadow-only net edge observation threshold
    dry_run: bool = True


@dataclass
class _SymbolState:
    # FLAT | ENTERING | OPEN | EXITING | RESIDUAL | RECONCILE_REQUIRED
    status: str = "FLAT"
    trade_id: str = ""
    direction: int = 0          # -1: SELL risex / BUY arcus; +1: BUY risex / SELL arcus
    ent_ts_ns: int = 0
    ent_anchor: float = 0.0
    ent_dev: float = 0.0
    # Explicit per-venue remaining open quantities (non-negative; sign is direction for rx, -direction for ax)
    rx_qty: Decimal = Decimal("0")
    ax_qty: Decimal = Decimal("0")
    rx_entry_px: Decimal = Decimal("0")
    ax_entry_px: Decimal = Decimal("0")
    entry_fees_usd: Decimal = Decimal("0")
    # Accumulated exit totals across initial exit + any retries
    exit_rx_filled: Decimal = Decimal("0")
    exit_rx_notional: Decimal = Decimal("0")
    exit_ax_filled: Decimal = Decimal("0")
    exit_ax_notional: Decimal = Decimal("0")
    exit_fees_usd: Decimal = Decimal("0")
    exit_reason: str = ""
    exit_dev: float = 0.0
    cooldown_until_ns: int = 0
    last_residual_retry_ns: int = 0
    persist_sign: int = 0
    persist_start_ns: int = 0
    persist_count: int = 0
    persist_rx_init_key: tuple[int, int] = (0, 0)
    persist_ax_init_key: tuple[int, int] = (0, 0)
    persist_rx_updated: bool = False
    persist_ax_updated: bool = False
    reconcile_reason: str = ""

    def reset_persist(self) -> None:
        self.persist_sign = 0
        self.persist_start_ns = 0
        self.persist_count = 0
        self.persist_rx_init_key = (0, 0)
        self.persist_ax_init_key = (0, 0)
        self.persist_rx_updated = False
        self.persist_ax_updated = False

    @property
    def open_qty(self) -> Decimal:
        return min(self.rx_qty, self.ax_qty)


def _is_price_aligned(p1: float, p2: float, max_rel_dev: float) -> bool:
    if p1 <= 0 or p2 <= 0 or not (math.isfinite(p1) and math.isfinite(p2)):
        return False
    return abs(p1 - p2) / min(p1, p2) <= max_rel_dev


@dataclass
class _EntryStats:
    outcomes: Counter[str] = field(default_factory=Counter)
    anchor_bps: float | None = None
    zero_qty: int = 0
    max_abs_dev_bps: float | None = None
    max_persist_s: float | None = None
    max_persisted_net_bps: float | None = None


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
        self._stats: dict[str, _EntryStats] = {}
        self._window_start: int | None = None
        self._last_report = 0

    def _observe_window(self, now: int, start: int, end: int) -> bool:
        sec = now // 1_000_000_000
        if not self.telemetry or not start <= sec % 86400 <= end:
            return False
        epoch = sec - sec % 86400 + start
        if self._window_start != epoch:
            self._window_start = epoch
            self._stats = {s: _EntryStats(anchor_bps=self._cached_mu[s]) for s in self.active_symbols}
            self._last_report = epoch
        return True

    def report_entries(self, *, shutdown: bool = False) -> None:
        if not self.telemetry:
            return
        now = self._clock_ns()
        active = self._observe_window(now, *self._window_bounds(now))
        sec = now // 1_000_000_000
        if not self._stats or (active and not shutdown and sec - self._last_report < 30):
            return
        self._last_report = sec
        try:
            for sym, stats in self._stats.items():
                self.telemetry.write("entry_diagnostics", {
                    "symbol": sym, "window_start_utc_s": self._window_start,
                    "phase": "shutdown" if shutdown else "progress" if active else "end",
                    "config": asdict(self.cfg), "anchor_bps": stats.anchor_bps,
                    "zero_qty": stats.zero_qty,
                    "updates": sum(stats.outcomes.values()), "outcomes": dict(stats.outcomes),
                    "max_abs_dev_bps": stats.max_abs_dev_bps,
                    "max_persist_s": stats.max_persist_s,
                    "max_persisted_net_bps": stats.max_persisted_net_bps,
                })
        except OSError:
            log.exception("Cannot write entry diagnostics")
        if not active or shutdown:
            self._stats.clear()
            self._window_start = None

    def get_anchors(self) -> dict[str, float]:
        return {s: mu for s, mu in self._cached_mu.items() if mu is not None}

    def get_non_flat_positions(self) -> dict[str, dict[str, Any]]:
        out: dict[str, dict[str, Any]] = {}
        for sym, st in self._state.items():
            if st.status != "FLAT" or st.rx_qty > 0 or st.ax_qty > 0:
                out[sym] = {
                    "status": st.status,
                    "trade_id": st.trade_id,
                    "direction": st.direction,
                    "rx_qty": str(st.rx_qty),
                    "ax_qty": str(st.ax_qty),
                    "reconcile_reason": st.reconcile_reason,
                }
        return out

    def _window_bounds(self, now: int) -> tuple[int, int]:
        if self.cfg.window_start_utc_sec is not None and self.cfg.window_end_utc_sec is not None:
            return self.cfg.window_start_utc_sec, self.cfg.window_end_utc_sec
        return us_open_window_utc_secs(now // 1_000_000_000)

    def check_timers(self) -> None:
        """
        Timer-driven safety check (call every ~1s even if NO book updates arrive):
        - Forces max_hold_s timeout exit on OPEN symbols using last known BBO
        - Retries reduce-only unwind on RESIDUAL symbols
        """
        now = self._clock_ns()
        for sym, st in self._state.items():
            if st.status == "OPEN":
                held_s = (now - st.ent_ts_ns) / 1e9
                if held_s >= self.cfg.max_hold_s:
                    bk_rx = self.risex.books.get(sym)
                    bk_ax = self.arcus.books.get(sym)
                    ex_dev = 0.0
                    if bk_rx and bk_ax and bk_rx.valid and bk_ax.valid:
                        ex_dev = (bk_rx.mid / bk_ax.mid - 1.0) * 10_000.0 - st.ent_anchor
                    st.status = "EXITING"
                    self._spawn(self._exit_pair(sym, st, "timeout", ex_dev, bk_rx, bk_ax))
            elif st.status == "RESIDUAL":
                since_retry_s = (now - st.last_residual_retry_ns) / 1e9
                if since_retry_s >= self.cfg.residual_retry_interval_s:
                    st.last_residual_retry_ns = now
                    st.status = "EXITING"
                    self._spawn(
                        self._exit_pair(
                            sym, st, st.exit_reason or "residual_unwind", st.exit_dev,
                            self.risex.books.get(sym), self.arcus.books.get(sym),
                        )
                    )

    async def close_all_open(self, reason: str = "shutdown") -> None:
        """Gracefully close all OPEN or RESIDUAL pairs on shutdown."""
        for sym, st in self._state.items():
            if st.status in ("OPEN", "RESIDUAL") and (st.rx_qty > 0 or st.ax_qty > 0):
                st.status = "EXITING"
                self._spawn(
                    self._exit_pair(
                        sym, st, reason, 0.0,
                        self.risex.books.get(sym), self.arcus.books.get(sym),
                    )
                )
        await self.wait_pending_tasks()

    def on_book(self, bt: BookTop) -> None:
        sym = bt.symbol
        if sym not in self._watch:
            return
        now = self._clock_ns()
        bk_rx = self.risex.books.get(sym)
        bk_ax = self.arcus.books.get(sym)
        st = self._state[sym]
        w_start, w_end = self._window_bounds(now)
        in_window = w_start <= (now // 1_000_000_000) % 86400 <= w_end
        stats = self._stats[sym] if self._observe_window(now, w_start, w_end) else None
        if stats and st.status != "FLAT":
            stats.outcomes[st.status] += 1

        # 1) ALWAYS evaluate OPEN & RESIDUAL exits BEFORE entry-only freshness/alignment filters!
        if st.status == "OPEN":
            held_s = (now - st.ent_ts_ns) / 1e9
            if held_s >= self.cfg.max_hold_s:
                ex_dev = 0.0
                if bk_rx and bk_ax and bk_rx.valid and bk_ax.valid:
                    ex_dev = (bk_rx.mid / bk_ax.mid - 1.0) * 10_000.0 - st.ent_anchor
                st.status = "EXITING"
                self._spawn(self._exit_pair(sym, st, "timeout", ex_dev, bk_rx, bk_ax))
                return
            if bk_rx and bk_ax and bk_rx.valid and bk_ax.valid:
                basis = (bk_rx.mid / bk_ax.mid - 1.0) * 10_000.0
                dev_from_ent = basis - st.ent_anchor
                reverted = (st.direction == -1 and dev_from_ent <= self.cfg.exit_dev_bps) or (
                    st.direction == +1 and dev_from_ent >= -self.cfg.exit_dev_bps
                )
                if reverted:
                    st.status = "EXITING"
                    self._spawn(self._exit_pair(sym, st, "reverted", dev_from_ent, bk_rx, bk_ax))
            return

        if st.status == "RESIDUAL":
            since_retry_s = (now - st.last_residual_retry_ns) / 1e9
            if since_retry_s >= self.cfg.residual_retry_interval_s:
                st.last_residual_retry_ns = now
                st.status = "EXITING"
                self._spawn(
                    self._exit_pair(sym, st, st.exit_reason or "residual_unwind", st.exit_dev, bk_rx, bk_ax)
                )
            return

        if st.status != "FLAT":
            # ENTERING / EXITING / RECONCILE_REQUIRED -> never open a new trade
            return

        # 2) Entry-quality filters (only for anchor sampling and FLAT entry evaluation)
        if bk_rx is None or bk_ax is None or not bk_rx.valid or not bk_ax.valid:
            st.reset_persist()
            if stats:
                stats.outcomes["risex_invalid" if not bk_rx or not bk_rx.valid else "arcus_invalid"] += 1
            return
        max_age_ns = int(self.cfg.max_book_age_s * 1e9)
        entry_age_s = self.cfg.entry_max_book_age_s if self.cfg.entry_max_book_age_s is not None else self.cfg.max_book_age_s
        entry_max_age_ns = int(entry_age_s * 1e9)
        rx_age_ns = (now - bk_rx.mono_ts_ns) if bk_rx.mono_ts_ns > 0 else (now - bk_rx.local_ts_ns)
        ax_age_ns = (now - bk_ax.mono_ts_ns) if bk_ax.mono_ts_ns > 0 else (now - bk_ax.local_ts_ns)
        if rx_age_ns > max_age_ns or ax_age_ns > max_age_ns:
            st.reset_persist()
            if stats:
                stats.outcomes["risex_stale" if rx_age_ns > max_age_ns else "arcus_stale"] += 1
            return
        if not _is_price_aligned(bk_rx.mid, bk_ax.mid, self.cfg.max_price_align_dev):
            st.reset_persist()
            if stats:
                stats.outcomes["misaligned"] += 1
            return

        basis = (bk_rx.mid / bk_ax.mid - 1.0) * 10_000.0

        # Update causal 10s anchor ONLY outside active open-auction spike window
        sec10 = now // 10_000_000_000
        if sec10 > self._last_hist_sec10[sym]:
            self._last_hist_sec10[sym] = sec10
            if not in_window:
                self._hist[sym].append(basis)
                if len(self._hist[sym]) >= self.cfg.min_anchor_samples:
                    self._cached_mu[sym] = statistics.median(self._hist[sym])

        # Entry-only freshness check (separate from anchor sampling & exit risk)
        if rx_age_ns > entry_max_age_ns or ax_age_ns > entry_max_age_ns:
            st.reset_persist()
            if stats:
                stats.outcomes["risex_stale" if rx_age_ns > entry_max_age_ns else "arcus_stale"] += 1
            return

        mu = self._cached_mu[sym]
        if mu is None:
            if stats:
                stats.outcomes["anchor_missing"] += 1
            return

        dev = basis - mu
        if stats:
            stats.max_abs_dev_bps = max(stats.max_abs_dev_bps or 0, abs(dev))
        if not in_window or now < st.cooldown_until_ns or self.session_trades >= self.cfg.max_trades_per_session:
            if stats:
                stats.outcomes["cooldown" if now < st.cooldown_until_ns else "trade_cap"] += 1
            st.reset_persist()
            return

        if abs(dev) >= self.cfg.entry_dev_bps:
            sgn = 1 if dev > 0 else -1
            rx_key = (bk_rx.local_ts_ns, bk_rx.book_version)
            ax_key = (bk_ax.local_ts_ns, bk_ax.book_version)
            if st.persist_sign != sgn or st.persist_count == 0:
                st.persist_sign = sgn
                st.persist_start_ns = now
                st.persist_count = 1
                st.persist_rx_init_key = rx_key
                st.persist_ax_init_key = ax_key
                st.persist_rx_updated = False
                st.persist_ax_updated = False
            else:
                st.persist_count += 1
                if rx_key != st.persist_rx_init_key:
                    st.persist_rx_updated = True
                if ax_key != st.persist_ax_init_key:
                    st.persist_ax_updated = True
            held_persist = (now - st.persist_start_ns) / 1e9
            enforce_both_legs = self.cfg.require_both_legs_persist_update or (self.cfg.entry_max_book_age_s is not None)
            both_legs_refreshed = (not enforce_both_legs) or (st.persist_rx_updated and st.persist_ax_updated)
            if stats:
                stats.max_persist_s = max(stats.max_persist_s or 0, held_persist)
                if st.persist_count < self.cfg.persist_min_ticks:
                    stats.outcomes["persist_ticks"] += 1
                elif held_persist < self.cfg.persist_min_s:
                    stats.outcomes["persist_time"] += 1
                elif not both_legs_refreshed:
                    stats.outcomes["persist_single_leg_stale"] += 1
            if (
                st.persist_count >= self.cfg.persist_min_ticks
                and held_persist >= self.cfg.persist_min_s
                and both_legs_refreshed
            ):
                rt_spd = bk_rx.spread_bps + bk_ax.spread_bps
                net_edge = abs(dev) - rt_spd
                if stats:
                    if stats.max_persisted_net_bps is None or net_edge > stats.max_persisted_net_bps:
                        stats.max_persisted_net_bps = net_edge
                    stats.outcomes["passed" if net_edge >= self.cfg.net_edge_min_bps else "net_edge"] += 1
                if net_edge >= self.cfg.net_edge_min_bps:
                    # Synchronously reserve slot & transition to ENTERING BEFORE spawning task
                    # so buffered frames for other symbols cannot bypass max_trades_per_session!
                    self.session_trades += 1
                    st.status = "ENTERING"
                    st.reset_persist()
                    self._spawn(self._enter_pair(sym, st, -sgn, mu, dev, bk_rx, bk_ax))
        else:
            if stats:
                stats.outcomes["deviation"] += 1
            st.reset_persist()

    def _spawn(self, coro) -> None:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def wait_pending_tasks(self) -> None:
        while self._tasks:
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
        if limit_px <= 0:
            return OrderExecutionResult(
                venue=venue_name,
                symbol=symbol,
                side=side,
                requested_qty=qty,
                limit_price=limit_px,
                filled_qty=Decimal("0"),
                avg_price=Decimal("0"),
                fee_usd=Decimal("0"),
                status="REJECTED",
                expected_ref_price=bbo_price,
                error="slippage_cap_inside_bbo",
            )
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
                status="UNKNOWN",
                expected_ref_price=bbo_price,
                error=str(exc),
            )

    def _reset_exit_accum(self, st: _SymbolState) -> None:
        st.exit_rx_filled = Decimal("0")
        st.exit_rx_notional = Decimal("0")
        st.exit_ax_filled = Decimal("0")
        st.exit_ax_notional = Decimal("0")
        st.exit_fees_usd = Decimal("0")
        st.exit_reason = ""
        st.exit_dev = 0.0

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
        slot_released = False

        def _release_slot_once(reason: str, cooldown: bool = False, extra: dict[str, Any] | None = None) -> None:
            nonlocal slot_released
            if not slot_released:
                self.session_trades = max(0, self.session_trades - 1)
                slot_released = True
            st.status = "FLAT"
            if cooldown:
                st.cooldown_until_ns = self._clock_ns() + int(self.cfg.cooldown_s * 1e9)
            if self.telemetry:
                payload: dict[str, Any] = {"symbol": sym, "reason": reason, "direction": direction}
                if extra:
                    payload.update(extra)
                self.telemetry.write("pre_submit_recheck_blocked", payload)

        # P0-2: 共同复核——在只读准备之后、任一腿发出前，从两所客户端重新获取最新盘口
        prep_fn_rx = getattr(self.risex, "prepare_entry", None)
        prep_fn_ax = getattr(self.arcus, "prepare_entry", None)
        if callable(prep_fn_rx) or callable(prep_fn_ax):
            try:
                prep_coros = []
                if callable(prep_fn_rx):
                    prep_coros.append(prep_fn_rx(sym))
                if callable(prep_fn_ax):
                    prep_coros.append(prep_fn_ax(sym))
                if prep_coros:
                    await asyncio.gather(*prep_coros)
            except Exception as exc:
                log.warning("[%s] Pre-submit read-only prepare failed (%s); aborting both legs", sym, exc)
                _release_slot_once(f"prepare_failed:{exc}")
                return

        has_live_books = sym in self.risex.books and sym in self.arcus.books
        cur_rx = self.risex.books.get(sym) if has_live_books else bk_rx
        cur_ax = self.arcus.books.get(sym) if has_live_books else bk_ax
        assert cur_rx is not None and cur_ax is not None
        now = self._clock_ns()
        w_start, w_end = self._window_bounds(now)
        in_window = w_start <= (now // 1_000_000_000) % 86400 <= w_end
        entry_age_s = (
            self.cfg.entry_max_book_age_s
            if self.cfg.entry_max_book_age_s is not None
            else self.cfg.max_book_age_s
        )
        entry_max_age_ns = int(entry_age_s * 1e9)
        rx_age_ns = (now - cur_rx.mono_ts_ns) if cur_rx.mono_ts_ns > 0 else (now - cur_rx.local_ts_ns)
        ax_age_ns = (now - cur_ax.mono_ts_ns) if cur_ax.mono_ts_ns > 0 else (now - cur_ax.local_ts_ns)

        if has_live_books and (
            not in_window
            or not cur_rx.valid
            or not cur_ax.valid
            or rx_age_ns > entry_max_age_ns
            or ax_age_ns > entry_max_age_ns
            or not _is_price_aligned(cur_rx.mid, cur_ax.mid, self.cfg.max_price_align_dev)
        ):
            _release_slot_once(
                "recheck_book_or_window_invalid",
                extra={
                    "in_window": in_window,
                    "rx_age_ms": round(rx_age_ns / 1e6, 2),
                    "ax_age_ms": round(ax_age_ns / 1e6, 2),
                },
            )
            return

        cur_basis = (cur_rx.mid / cur_ax.mid - 1.0) * 10_000.0
        cur_dev = (cur_basis - mu) if has_live_books else dev
        cur_sign = 1 if cur_dev > 0 else (-1 if cur_dev < 0 else 0)
        cur_dir = -cur_sign
        cur_rt_spd = cur_rx.spread_bps + cur_ax.spread_bps
        raw_strategy_score_bps = abs(cur_dev) - cur_rt_spd

        if has_live_books and (
            cur_dir != direction
            or abs(cur_dev) < self.cfg.entry_dev_bps
            or raw_strategy_score_bps < self.cfg.net_edge_min_bps
        ):
            log.info(
                "[%s] Pre-submit recheck skipped: dir=%d->%d dev=%+.1f->%+.1fbp score=%.1fbp",
                sym, direction, cur_dir, dev, cur_dev, raw_strategy_score_bps,
            )
            _release_slot_once(
                "recheck_signal_decayed_or_flipped",
                extra={
                    "cur_dev_bps": round(cur_dev, 2),
                    "raw_strategy_score_bps": round(raw_strategy_score_bps, 2),
                    "cur_rx_ask": cur_rx.ask,
                    "cur_rx_bid": cur_rx.bid,
                    "cur_ax_ask": cur_ax.ask,
                    "cur_ax_bid": cur_ax.bid,
                },
            )
            return

        rx_spec = self.risex.specs[sym]
        ax_spec = self.arcus.specs[sym]
        qty = compute_common_qty(self.cfg.notional_usd, cur_ax.mid, rx_spec, ax_spec)
        if qty <= 0:
            if sym in self._stats:
                self._stats[sym].zero_qty += 1
            log.warning("[%s] Computed qty=0 for notional=$%.2f; skipping", sym, self.cfg.notional_usd)
            _release_slot_once("zero_common_qty", cooldown=True)
            return

        rx_side = "BUY" if direction > 0 else "SELL"
        ax_side = "SELL" if direction > 0 else "BUY"
        rx_ref = cur_rx.ask if rx_side == "BUY" else cur_rx.bid
        ax_ref = cur_ax.ask if ax_side == "BUY" else cur_ax.bid

        # 重新生成两腿限价并按可见深度校验
        rx_lim = compute_ioc_limit_price(rx_side, rx_ref, self.cfg.max_slippage_bps, rx_spec.tick_size)
        ax_lim = compute_ioc_limit_price(ax_side, ax_ref, self.cfg.max_slippage_bps, ax_spec.tick_size)
        if rx_lim <= 0 or ax_lim <= 0:
            _release_slot_once("recheck_limit_inside_bbo")
            return
        rx_vwap, rx_cov, rx_depth_ok = evaluate_depth_vwap(cur_rx, rx_side, qty, rx_lim)
        ax_vwap, ax_cov, ax_depth_ok = evaluate_depth_vwap(cur_ax, ax_side, qty, ax_lim)
        if not rx_depth_ok or not ax_depth_ok or rx_vwap is None or ax_vwap is None:
            _release_slot_once(
                "recheck_insufficient_depth",
                extra={"qty": str(qty), "rx_covered": rx_cov, "ax_covered": ax_cov},
            )
            return

        buy_vwap = rx_vwap if rx_side == "BUY" else ax_vwap
        sell_vwap = ax_vwap if ax_side == "SELL" else rx_vwap
        direct_spread_bps = ((sell_vwap / buy_vwap) - 1.0) * 10_000.0 if buy_vwap > 0 else 0.0
        # 预计净收益：假设向锚点回归，扣进出双边 taker 费用 (risex 3.0 + arcus 2.25)*2 = 10.5 bps（影子观测，不改变实盘门槛）
        est_fees_rt_bps = 10.5
        est_net_edge_bps = raw_strategy_score_bps - est_fees_rt_bps

        self._seq += 1
        st.trade_id = f"open-{sym}-{self._seq}"
        st.direction = direction
        st.ent_anchor = mu
        st.ent_dev = cur_dev
        st.rx_qty = Decimal("0")
        st.ax_qty = Decimal("0")
        st.reconcile_reason = ""
        self._reset_exit_accum(st)

        log.info(
            "[%s] ENTRY SIGNAL %s | dir=%s | dev=%+.1fbp (mu=%+.1fbp) | score=%.1fbp direct=%.2fbp | qty=%s | dry_run=%s",
            sym, st.trade_id, f"{rx_side}:rx/{ax_side}:ax", cur_dev, mu,
            raw_strategy_score_bps, direct_spread_bps, qty, self.cfg.dry_run,
        )
        if self.telemetry:
            self.telemetry.write("entry_signal", {
                "trade_id": st.trade_id,
                "symbol": sym,
                "direction": direction,
                "mu_bps": round(mu, 2),
                "dev_bps": round(cur_dev, 2),
                "raw_strategy_score_bps": round(raw_strategy_score_bps, 2),
                "direct_spread_bps": round(direct_spread_bps, 2),
                "estimated_net_edge_bps": round(est_net_edge_bps, 2),
                "rx_spread_bps": round(cur_rx.spread_bps, 2),
                "ax_spread_bps": round(cur_ax.spread_bps, 2),
                "rx_age_ms": round(rx_age_ns / 1e6, 2),
                "ax_age_ms": round(ax_age_ns / 1e6, 2),
                "book_time_diff_ms": round(abs(cur_rx.local_ts_ns - cur_ax.local_ts_ns) / 1e6, 2),
                "rx_book_version": cur_rx.book_version,
                "ax_book_version": cur_ax.book_version,
                "rx_exch_ts_missing": cur_rx.exch_ts_ns == 0,
                "ax_exch_ts_missing": cur_ax.exch_ts_ns == 0,
                "qty": str(qty),
                "rx_limit_px": str(rx_lim),
                "ax_limit_px": str(ax_lim),
                "dry_run": self.cfg.dry_run,
            })

        t_rx_send = self._clock_ns()
        t_ax_send = t_rx_send

        async def _send_rx() -> OrderExecutionResult:
            nonlocal t_rx_send
            t_rx_send = self._clock_ns()
            return await self._submit_leg(self.risex, "risex", sym, rx_side, rx_ref, qty, self.cfg.max_slippage_bps, False)

        async def _send_ax() -> OrderExecutionResult:
            nonlocal t_ax_send
            t_ax_send = self._clock_ns()
            return await self._submit_leg(self.arcus, "arcus", sym, ax_side, ax_ref, qty, self.cfg.max_slippage_bps, False)

        res_rx, res_ax = await asyncio.gather(_send_rx(), _send_ax())
        if self.telemetry:
            self.telemetry.write("entry_submit_timing", {
                "trade_id": st.trade_id,
                "symbol": sym,
                "leg_send_skew_ms": round(abs(t_rx_send - t_ax_send) / 1e6, 3),
                "rx_ack_rtt_ms": res_rx.ack_rtt_ms,
                "rx_fill_rtt_ms": res_rx.fill_rtt_ms,
                "ax_ack_rtt_ms": res_ax.ack_rtt_ms,
                "ax_fill_rtt_ms": res_ax.fill_rtt_ms,
            })
            self.telemetry.write_exec("entry_fill", st.trade_id, res_rx)
            self.telemetry.write_exec("entry_fill", st.trade_id, res_ax)

        log.info(
            "[%s] ENTRY RESULT %s | rx=%s qty=%s px=%s rtt=%.0f/%.0fms slip=%+.1fbp | ax=%s qty=%s px=%s rtt=%.0f/%.0fms slip=%+.1fbp",
            sym, st.trade_id,
            res_rx.status, res_rx.filled_qty, res_rx.avg_price, res_rx.ack_rtt_ms, res_rx.fill_rtt_ms, res_rx.slippage_bps,
            res_ax.status, res_ax.filled_qty, res_ax.avg_price, res_ax.ack_rtt_ms, res_ax.fill_rtt_ms, res_ax.slippage_bps,
        )

        # If either leg's fill is UNKNOWN (timeout / indexer error / pos mismatch),
        # NEVER blindly unwind the other leg! Freeze symbol for reconciliation.
        if res_rx.status == "UNKNOWN" or res_ax.status == "UNKNOWN":
            st.rx_qty = res_rx.filled_qty
            st.ax_qty = res_ax.filled_qty
            st.rx_entry_px = res_rx.avg_price
            st.ax_entry_px = res_ax.avg_price
            st.entry_fees_usd = res_rx.fee_usd + res_ax.fee_usd
            st.status = "RECONCILE_REQUIRED"
            st.reconcile_reason = f"entry_unknown(rx={res_rx.status}:{res_rx.error},ax={res_ax.status}:{res_ax.error})"
            log.error("[%s] RECONCILE_REQUIRED %s: %s", sym, st.trade_id, st.reconcile_reason)
            if self.telemetry:
                self.telemetry.write("reconcile_required", {
                    "trade_id": st.trade_id, "symbol": sym, "reason": st.reconcile_reason,
                })
            return

        st.rx_qty = res_rx.filled_qty
        st.ax_qty = res_ax.filled_qty
        st.rx_entry_px = res_rx.avg_price
        st.ax_entry_px = res_ax.avg_price
        st.entry_fees_usd = res_rx.fee_usd + res_ax.fee_usd
        st.ent_ts_ns = self._clock_ns()

        # Immediate orphan / asymmetric partial-fill unwind with verification
        diff = st.rx_qty - st.ax_qty
        if diff != 0:
            unwind_is_rx = diff > 0
            unwind_venue, unwind_name = (self.risex, "risex") if unwind_is_rx else (self.arcus, "arcus")
            unwind_side = ("SELL" if rx_side == "BUY" else "BUY") if unwind_is_rx else ("SELL" if ax_side == "BUY" else "BUY")
            rem_unwind = abs(diff)
            unwind_unknown = False

            for attempt, slip_mult in enumerate((2.0, 3.0), start=1):
                if rem_unwind <= 0:
                    break
                ubk = unwind_venue.books.get(sym)
                uref = (ubk.ask if unwind_side == "BUY" else ubk.bid) if (ubk and ubk.valid) else (rx_ref if unwind_is_rx else ax_ref)
                log.warning(
                    "[%s] ORPHAN/PARTIAL UNWIND attempt %d on %s: %s %s",
                    sym, attempt, unwind_name, unwind_side, rem_unwind,
                )
                ures = await self._submit_leg(
                    unwind_venue, unwind_name, sym, unwind_side, uref, rem_unwind,
                    self.cfg.max_slippage_bps * slip_mult, True,
                )
                if self.telemetry:
                    self.telemetry.write_exec("orphan_unwind", st.trade_id, ures)
                st.entry_fees_usd += ures.fee_usd
                if ures.status == "UNKNOWN":
                    unwind_unknown = True
                    break
                rem_unwind = max(Decimal("0"), rem_unwind - ures.filled_qty)
                if unwind_is_rx:
                    st.rx_qty = max(Decimal("0"), st.rx_qty - ures.filled_qty)
                else:
                    st.ax_qty = max(Decimal("0"), st.ax_qty - ures.filled_qty)

            if unwind_unknown:
                st.status = "RECONCILE_REQUIRED"
                st.reconcile_reason = f"orphan_unwind_unknown({unwind_name})"
                log.error("[%s] RECONCILE_REQUIRED %s: %s", sym, st.trade_id, st.reconcile_reason)
                return

            if rem_unwind > 0:
                st.status = "RESIDUAL"
                st.exit_reason = "orphan_residual"
                st.last_residual_retry_ns = self._clock_ns()
                log.error(
                    "[%s] ORPHAN_UNWIND_RESIDUAL %s: rx_qty=%s ax_qty=%s (blocking new entries & retrying)",
                    sym, st.trade_id, st.rx_qty, st.ax_qty,
                )
                return

        if st.rx_qty > 0 and st.ax_qty > 0:
            st.status = "OPEN"
        elif st.rx_qty > 0 or st.ax_qty > 0:
            st.status = "RESIDUAL"
            st.exit_reason = "unbalanced_entry"
            st.last_residual_retry_ns = self._clock_ns()
            log.error("[%s] UNBALANCED ENTRY RESIDUAL %s: rx=%s ax=%s", sym, st.trade_id, st.rx_qty, st.ax_qty)
        else:
            st.status = "FLAT"
            st.cooldown_until_ns = self._clock_ns() + int(self.cfg.cooldown_s * 1e9)

    async def _exit_pair(
        self,
        sym: str,
        st: _SymbolState,
        reason: str,
        ex_dev: float,
        bk_rx: BookTop | None,
        bk_ax: BookTop | None,
    ) -> None:
        if st.rx_qty <= 0 and st.ax_qty <= 0:
            st.status = "FLAT"
            return

        d = st.direction
        if not st.exit_reason:
            st.exit_reason = reason
            st.exit_dev = ex_dev

        rx_side = "SELL" if d > 0 else "BUY"
        ax_side = "BUY" if d > 0 else "SELL"

        def _ref_px(bk: BookTop | None, side: str, fallback: Decimal) -> float:
            if bk is not None and bk.valid:
                return bk.ask if side == "BUY" else bk.bid
            return float(fallback) if fallback > 0 else 0.0

        rx_ref = _ref_px(bk_rx, rx_side, st.rx_entry_px)
        ax_ref = _ref_px(bk_ax, ax_side, st.ax_entry_px)

        log.info(
            "[%s] EXIT SIGNAL %s (%s) | ex_dev=%+.1fbp | rx_qty=%s ax_qty=%s",
            sym, st.trade_id, reason, ex_dev, st.rx_qty, st.ax_qty,
        )

        # Submit concurrent reduce-only exits for whichever legs still have remaining qty
        coros = []
        leg_tags = []
        if st.rx_qty > 0 and rx_ref > 0:
            coros.append(self._submit_leg(self.risex, "risex", sym, rx_side, rx_ref, st.rx_qty, self.cfg.max_slippage_bps, True))
            leg_tags.append("risex")
        if st.ax_qty > 0 and ax_ref > 0:
            coros.append(self._submit_leg(self.arcus, "arcus", sym, ax_side, ax_ref, st.ax_qty, self.cfg.max_slippage_bps, True))
            leg_tags.append("arcus")

        results = await asyncio.gather(*coros) if coros else []
        res_map: dict[str, OrderExecutionResult] = dict(zip(leg_tags, results))

        unknown_hit = False
        last_rx_ack_ms = 0.0
        last_ax_ack_ms = 0.0

        for vname, res in res_map.items():
            if self.telemetry:
                self.telemetry.write_exec("exit_fill", st.trade_id, res)
            st.exit_fees_usd += res.fee_usd
            if vname == "risex":
                last_rx_ack_ms = res.ack_rtt_ms
                if res.status == "UNKNOWN":
                    unknown_hit = True
                elif res.filled:
                    st.rx_qty = max(Decimal("0"), st.rx_qty - res.filled_qty)
                    st.exit_rx_filled += res.filled_qty
                    st.exit_rx_notional += res.filled_qty * res.avg_price
            else:
                last_ax_ack_ms = res.ack_rtt_ms
                if res.status == "UNKNOWN":
                    unknown_hit = True
                elif res.filled:
                    st.ax_qty = max(Decimal("0"), st.ax_qty - res.filled_qty)
                    st.exit_ax_filled += res.filled_qty
                    st.exit_ax_notional += res.filled_qty * res.avg_price

        # Retry any remaining qty once immediately with wider slippage (2.5x)
        for venue, vname, side in (
            (self.risex, "risex", rx_side),
            (self.arcus, "arcus", ax_side),
        ):
            rem = st.rx_qty if vname == "risex" else st.ax_qty
            if rem > 0 and not self.cfg.dry_run and not unknown_hit:
                bk = venue.books.get(sym)
                ref = _ref_px(bk, side, st.rx_entry_px if vname == "risex" else st.ax_entry_px)
                if ref <= 0:
                    continue
                log.warning("[%s] EXIT RETRY on %s: %s rem=%s", sym, vname, side, rem)
                retry_res = await self._submit_leg(
                    venue, vname, sym, side, ref, rem, self.cfg.max_slippage_bps * 2.5, True
                )
                if self.telemetry:
                    self.telemetry.write_exec("exit_retry_fill", st.trade_id, retry_res)
                st.exit_fees_usd += retry_res.fee_usd
                if retry_res.status == "UNKNOWN":
                    unknown_hit = True
                elif retry_res.filled:
                    if vname == "risex":
                        st.rx_qty = max(Decimal("0"), st.rx_qty - retry_res.filled_qty)
                        st.exit_rx_filled += retry_res.filled_qty
                        st.exit_rx_notional += retry_res.filled_qty * retry_res.avg_price
                    else:
                        st.ax_qty = max(Decimal("0"), st.ax_qty - retry_res.filled_qty)
                        st.exit_ax_filled += retry_res.filled_qty
                        st.exit_ax_notional += retry_res.filled_qty * retry_res.avg_price

        if unknown_hit:
            st.status = "RECONCILE_REQUIRED"
            st.reconcile_reason = f"exit_unknown(rx_rem={st.rx_qty},ax_rem={st.ax_qty})"
            log.error("[%s] RECONCILE_REQUIRED %s: %s", sym, st.trade_id, st.reconcile_reason)
            return

        # Only finalize closed_trade & reset to FLAT when BOTH legs are completely flat!
        if st.rx_qty > 0 or st.ax_qty > 0:
            st.status = "RESIDUAL"
            st.last_residual_retry_ns = self._clock_ns()
            log.error(
                "[%s] EXIT_RESIDUAL_ALERT %s: rx_rem=%s ax_rem=%s (staying RESIDUAL, retrying)",
                sym, st.trade_id, st.rx_qty, st.ax_qty,
            )
            return

        hold_s = max(0.0, (self._clock_ns() - st.ent_ts_ns) / 1e9)
        rx_exit_avg = (st.exit_rx_notional / st.exit_rx_filled) if st.exit_rx_filled > 0 else Decimal("0")
        ax_exit_avg = (st.exit_ax_notional / st.exit_ax_filled) if st.exit_ax_filled > 0 else Decimal("0")
        gross_rx = float(Decimal(d) * (rx_exit_avg - st.rx_entry_px) * st.exit_rx_filled) if st.exit_rx_filled > 0 else 0.0
        gross_ax = float(Decimal(-d) * (ax_exit_avg - st.ax_entry_px) * st.exit_ax_filled) if st.exit_ax_filled > 0 else 0.0
        total_fees = float(st.entry_fees_usd + st.exit_fees_usd)
        net_pnl = gross_rx + gross_ax - total_fees

        summary = {
            "trade_id": st.trade_id,
            "symbol": sym,
            "direction": d,
            "reason": st.exit_reason or reason,
            "qty": str(max(st.exit_rx_filled, st.exit_ax_filled)),
            "hold_s": round(hold_s, 2),
            "ent_dev_bps": round(st.ent_dev, 2),
            "ex_dev_bps": round(st.exit_dev, 2),
            "gross_usd": round(gross_rx + gross_ax, 4),
            "fee_usd": round(total_fees, 4),
            "net_usd": round(net_pnl, 4),
            "rx_ack_ms": round(last_rx_ack_ms, 1),
            "ax_ack_ms": round(last_ax_ack_ms, 1),
            "dry_run": self.cfg.dry_run,
        }
        self.closed_trades.append(summary)
        if self.telemetry:
            self.telemetry.write("closed_trade", summary)
        log.info(
            "[%s] CLOSED %s (%s) | hold=%.1fs | gross=$%+.4f fee=$%.4f net=$%+.4f",
            sym, st.trade_id, summary["reason"], hold_s, gross_rx + gross_ax, total_fees, net_pnl,
        )

        st.status = "FLAT"
        st.cooldown_until_ns = self._clock_ns() + int(self.cfg.cooldown_s * 1e9)
        self._reset_exit_accum(st)
