"""
UsOpenLiveEngine: 0→1 minimal live dual-leg IOC Taker prototype for risex↔arcus US Open basis reversion.
Hardened with:
- Separate entry vs anchor book freshness using monotonic clock + disconnect/gap persistence reset (P0-1)
- Dual-leg persistence requiring valid updates from BOTH venues during persistence window (P0-1)
- Joint pre-submit re-verification on latest books + L2 depth/VWAP & strict slippage-capped limits (P0-2)
- Independent tracking of legacy score, direct spread, and shadow expected net edge (P0-2)
- Stage latency breakdown, per-trade telemetry, async post-send unfilled book sampling, and single-leg risk tracking (P0-3, P1-1, P1-2)
- Non-blocking OPEN/RESIDUAL exits + RECONCILE_REQUIRED lock on UNKNOWN fills
"""
from __future__ import annotations

import asyncio
import datetime
import json
import logging
import math
import os
import statistics
from collections import Counter, deque
from dataclasses import asdict, dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import Any, Protocol

from common import (
    BookTop,
    DEFAULT_SYMBOLS,
    DepthEval,
    JsonlLogger,
    MarketSpec,
    OrderExecutionResult,
    compute_common_qty,
    compute_ioc_limit_price,
    evaluate_book_depth,
    mono_ns,
    new_session_id,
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


def us_eastern_trading_day(epoch_s: int) -> str:
    """Return YYYY-MM-DD in US Eastern Time (America/New_York, DST-aware without external tzdata)."""
    offset_h = -4 if is_us_eastern_dst(epoch_s) else -5
    tz_et = datetime.timezone(datetime.timedelta(hours=offset_h))
    return datetime.datetime.fromtimestamp(epoch_s, tz=tz_et).strftime("%Y-%m-%d")


def _book_key(bk: BookTop) -> tuple[int, int, int]:
    return (bk.version, bk.mono_ts_ns, bk.local_ts_ns)


def _book_snapshot(
    bk: BookTop | None,
    now_wall_ns: int,
    now_mono_ns: int,
    *,
    include_levels: bool = True,
) -> dict[str, Any]:
    if bk is None:
        return {"missing": True}
    snap: dict[str, Any] = {
        "missing": False,
        "valid": bk.valid,
        "bid": bk.bid,
        "bid_sz": bk.bid_sz,
        "ask": bk.ask,
        "ask_sz": bk.ask_sz,
        "spread_bps": round(bk.spread_bps, 3),
        "age_ms": round(bk.age_ms(now_wall_ns, now_mono_ns), 2),
        "local_ts_ns": bk.local_ts_ns,
        "mono_ts_ns": bk.mono_ts_ns,
        "exch_ts_ns": bk.exch_ts_ns if not bk.exch_ts_missing else None,
        "exch_ts_missing": bk.exch_ts_missing,
        "version": bk.version,
        "l2_levels": (len(bk.bids), len(bk.asks)),
    }
    if include_levels:
        snap["bids"] = [[p, q] for p, q in (bk.bids if bk.bids else ((bk.bid, bk.bid_sz),))]
        snap["asks"] = [[p, q] for p, q in (bk.asks if bk.asks else ((bk.ask, bk.ask_sz),))]
    return snap


def _inter_leg_delta_ms(bk_rx: BookTop | None, bk_ax: BookTop | None) -> float | None:
    if bk_rx is None or bk_ax is None:
        return None
    if bk_rx.mono_ts_ns > 0 and bk_ax.mono_ts_ns > 0:
        return round((bk_rx.mono_ts_ns - bk_ax.mono_ts_ns) / 1_000_000.0, 2)
    return round((bk_rx.local_ts_ns - bk_ax.local_ts_ns) / 1_000_000.0, 2)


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
    net_edge_min_bps: float = 20.0          # |dev| - (rx_spread + ax_spread) >= 20 bps (legacy v2 filter)
    exit_dev_bps: float = 6.0               # revert within 6 bps of pre-open anchor
    max_hold_s: float = 300.0               # 5 min hard timeout
    cooldown_s: float = 300.0               # 5 min per-symbol cooldown
    persist_min_s: float = 1.0              # deviation must persist >= 1.0s
    persist_min_ticks: int = 2              # across >= 2 book updates
    min_anchor_samples: int = 30            # 30 * 10s = 5 min warmup minimum
    max_book_age_s: float = 5.0             # fallback / baseline book freshness
    entry_max_book_age_s: float | None = None   # P0-1: separate entry freshness (None -> max_book_age_s)
    anchor_max_book_age_s: float | None = None  # P0-1: separate anchor freshness (None -> max_book_age_s)
    max_price_align_dev: float = 0.015      # 1.5% sanity guard
    # None = DST-aware 09:30–09:35 America/New_York; set ints to override explicitly
    window_start_utc_sec: int | None = None
    window_end_utc_sec: int | None = None
    max_trades_per_session: int = 6         # hard safety cap for 0→1 validation
    residual_retry_interval_s: float = 3.0  # minimum interval between RESIDUAL unwind retries
    dry_run: bool = True
    # P0-2: shadow expected net edge parameters (shadow-only by default)
    risex_taker_fee_bps: float | None = 3.0
    arcus_taker_fee_bps: float | None = 2.25
    shadow_extra_slippage_bps: float = 2.0
    shadow_net_edge_min_bps: float = 0.0
    enforce_shadow_net_edge: bool = False
    # P1-2: async post-send book sampling delays for unfilled/partial orders
    unfilled_sample_delays_ms: tuple[int, ...] = (50, 100, 200, 400, 1000)
    # Rate-limit interval (seconds) for repetitive `book_invalidated` telemetry events per (venue, symbol, reason)
    book_invalidated_log_interval_s: float = 5.0

    @property
    def effective_entry_max_book_age_s(self) -> float:
        return self.entry_max_book_age_s if self.entry_max_book_age_s is not None else self.max_book_age_s

    @property
    def effective_anchor_max_book_age_s(self) -> float:
        return self.anchor_max_book_age_s if self.anchor_max_book_age_s is not None else self.max_book_age_s


@dataclass
class _SymbolState:
    # FLAT | ENTERING | OPEN | EXITING | RESIDUAL | RECONCILE_REQUIRED
    status: str = "FLAT"
    trade_id: str = ""
    signal_id: str = ""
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
    persist_start_mono_ns: int = 0
    persist_count: int = 0
    persist_last_rx_key: tuple[int, int, int] | None = None
    persist_last_ax_key: tuple[int, int, int] | None = None
    persist_rx_updates: int = 0
    persist_ax_updates: int = 0
    reconcile_reason: str = ""

    @property
    def open_qty(self) -> Decimal:
        return min(self.rx_qty, self.ax_qty)

    def reset_persistence(self) -> None:
        self.persist_sign = 0
        self.persist_start_ns = 0
        self.persist_start_mono_ns = 0
        self.persist_count = 0
        self.persist_last_rx_key = None
        self.persist_last_ax_key = None
        self.persist_rx_updates = 0
        self.persist_ax_updates = 0


def _is_price_aligned(p1: float, p2: float, max_rel_dev: float) -> bool:
    if p1 <= 0 or p2 <= 0 or not (math.isfinite(p1) and math.isfinite(p2)):
        return False
    return abs(p1 - p2) / min(p1, p2) <= max_rel_dev


def compute_shadow_net_edge(
    dev_bps: float,
    bk_rx: BookTop,
    bk_ax: BookTop,
    rx_side: str,
    rx_depth: DepthEval,
    ax_depth: DepthEval,
    cfg: StrategyConfig,
) -> dict[str, Any]:
    """
    Compute legacy score, direct spread, and shadow expected net edge separately,
    avoiding double-counting entry spread already embedded in VWAP.
    """
    legacy_score_bps = abs(dev_bps) - (bk_rx.spread_bps + bk_ax.spread_bps)
    if rx_side == "BUY":
        buy_vwap, buy_mid = rx_depth.vwap, bk_rx.mid
        sell_vwap, sell_mid = ax_depth.vwap, bk_ax.mid
    else:
        buy_vwap, buy_mid = ax_depth.vwap, bk_ax.mid
        sell_vwap, sell_mid = rx_depth.vwap, bk_rx.mid

    direct_spread_bps = ((sell_vwap / buy_vwap - 1.0) * 10_000.0) if (buy_vwap > 0 and sell_vwap > 0) else 0.0
    reversion_assumption_bps = max(0.0, abs(dev_bps) - cfg.exit_dev_bps)
    entry_vwap_cost_bps = (
        ((buy_vwap - buy_mid) / buy_mid + (sell_mid - sell_vwap) / sell_mid) * 10_000.0
        if (buy_mid > 0 and sell_mid > 0 and buy_vwap > 0 and sell_vwap > 0)
        else 0.0
    )
    exit_spread_bps = 0.5 * (bk_rx.spread_bps + bk_ax.spread_bps)
    extra_slip_bps = cfg.shadow_extra_slippage_bps

    if cfg.risex_taker_fee_bps is None or cfg.arcus_taker_fee_bps is None:
        fee_status = "missing"
        fees_roundtrip_bps: float | None = None
        expected_net_edge_bps: float | None = None
        shadow_pass: bool | None = None
    else:
        fee_status = "configured"
        fees_roundtrip_bps = 2.0 * (cfg.risex_taker_fee_bps + cfg.arcus_taker_fee_bps)
        expected_net_edge_bps = (
            reversion_assumption_bps
            - entry_vwap_cost_bps
            - exit_spread_bps
            - fees_roundtrip_bps
            - extra_slip_bps
        )
        shadow_pass = expected_net_edge_bps >= cfg.shadow_net_edge_min_bps

    return {
        "legacy_score_bps": round(legacy_score_bps, 4),
        "direct_spread_bps": round(direct_spread_bps, 4),
        "expected_net_edge_bps": round(expected_net_edge_bps, 4) if expected_net_edge_bps is not None else None,
        "shadow_pass": shadow_pass,
        "cost_breakdown": {
            "reversion_assumption_bps": round(reversion_assumption_bps, 4),
            "entry_vwap_cost_bps": round(entry_vwap_cost_bps, 4),
            "exit_spread_bps": round(exit_spread_bps, 4),
            "fees_roundtrip_bps": round(fees_roundtrip_bps, 4) if fees_roundtrip_bps is not None else None,
            "fee_status": fee_status,
            "extra_slippage_bps": round(extra_slip_bps, 4),
        },
    }


@dataclass
class _EntryStats:
    outcomes: Counter[str] = field(default_factory=Counter)
    anchor_bps: float | None = None
    zero_qty: int = 0
    max_abs_dev_bps: float | None = None
    max_persist_s: float | None = None
    max_persisted_net_bps: float | None = None


@dataclass
class _WindowSymbolReport:
    signals: int = 0
    recheck_blocked: Counter[str] = field(default_factory=Counter)
    submitted: int = 0
    both_filled: int = 0
    both_unfilled: int = 0
    single_leg: int = 0
    partial_fill: int = 0
    unknown: int = 0
    closed: int = 0
    net_pnl_usd: float = 0.0


class UsOpenLiveEngine:
    def __init__(
        self,
        cfg: StrategyConfig,
        risex: VenueExecutor,
        arcus: VenueExecutor,
        telemetry: JsonlLogger | None = None,
        initial_anchors: dict[str, float] | None = None,
        clock_ns=now_ns,
        mono_clock_ns=None,
        session_id: str = "",
        trade_count_path: str | Path | None = None,
    ) -> None:
        self.cfg = cfg
        self.risex = risex
        self.arcus = arcus
        self.telemetry = telemetry
        self._clock_ns = clock_ns
        if mono_clock_ns is not None:
            self._mono_clock_ns = mono_clock_ns
        elif clock_ns is now_ns:
            self._mono_clock_ns = mono_ns
        else:
            self._mono_clock_ns = clock_ns
        self.session_id = session_id or (getattr(telemetry, "session_id", "") or new_session_id())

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
        self._sig_seq = 0
        self.session_trades = 0
        self._session_day: str | None = None
        self._trade_count_path: Path | None = Path(trade_count_path) if trade_count_path else None
        self._load_persisted_trade_count()
        self.closed_trades: list[dict] = []
        self._tasks: set[asyncio.Task[None]] = set()
        self._bg_tasks: set[asyncio.Task[None]] = set()
        self._stats: dict[str, _EntryStats] = {}
        self._window_start: int | None = None
        self._last_report = 0
        self._window_report: dict[str, _WindowSymbolReport] = {
            s: _WindowSymbolReport() for s in self.active_symbols
        }
        self._stage_latencies: dict[str, list[float]] = {}
        # Rate-limit state for repetitive `book_invalidated` telemetry: key -> (last_emit_ns, suppressed_count)
        self._invalid_log_state: dict[tuple[str, str | None, str], tuple[int, int]] = {}

    def _record_latency(self, stage: str, ms: float) -> None:
        if math.isfinite(ms) and ms >= 0.0:
            self._stage_latencies.setdefault(stage, []).append(ms)

    def _is_venue_book_healthy(self, venue: VenueExecutor, sym: str) -> bool:
        fn = getattr(venue, "is_book_healthy", None)
        if callable(fn):
            return bool(fn(sym))
        bk = venue.books.get(sym)
        return bk is not None and bk.valid

    def invalidate_book(self, venue: str, symbol: str | None = None, reason: str = "") -> None:
        """
        Called by venue clients on WS disconnect, sequence gap, crossed/empty book, or snapshot rebuild.
        Immediately clears persistence for affected symbol(s) without blocking OPEN/RESIDUAL exits.
        Rate-limits repetitive identical `book_invalidated` telemetry events while preserving suppressed count.
        """
        targets = [symbol] if (symbol is not None and symbol in self._state) else list(self._state.keys())
        for sym in targets:
            self._state[sym].reset_persistence()
        if not self.telemetry:
            return
        now = self._mono_clock_ns()
        key = (venue, symbol, reason)
        interval_ns = max(0, int(self.cfg.book_invalidated_log_interval_s * 1e9))
        prev = self._invalid_log_state.get(key)
        if prev is not None and interval_ns > 0 and (now - prev[0]) < interval_ns:
            self._invalid_log_state[key] = (prev[0], prev[1] + 1)
            return
        suppressed = prev[1] if prev is not None else 0
        self._invalid_log_state[key] = (now, 0)
        payload: dict[str, Any] = {
            "venue": venue,
            "symbol": symbol,
            "reason": reason,
        }
        if suppressed > 0:
            payload["suppressed_count"] = suppressed
        self.telemetry.write("book_invalidated", payload)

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

    def build_window_report(self) -> dict[str, Any]:
        """Build P1-2 per-symbol & stage-latency summary for the open window."""
        def _pct(vals: list[float], p: float) -> float:
            s = sorted(vals)
            idx = min(len(s) - 1, max(0, int(math.ceil(p * len(s))) - 1))
            return round(s[idx], 2)

        lat_summary: dict[str, Any] = {}
        for stage, vals in sorted(self._stage_latencies.items()):
            if not vals:
                continue
            entry: dict[str, Any] = {
                "n": len(vals),
                "p50_ms": _pct(vals, 0.50),
                "p95_ms": _pct(vals, 0.95),
                "max_ms": round(max(vals), 2),
            }
            if len(vals) < 5:
                entry["samples_ms"] = [round(v, 2) for v in vals]
            lat_summary[stage] = entry

        per_symbol: dict[str, Any] = {}
        for sym, rep in self._window_report.items():
            per_symbol[sym] = {
                "signals": rep.signals,
                "recheck_blocked_total": sum(rep.recheck_blocked.values()),
                "recheck_blocked_reasons": dict(rep.recheck_blocked),
                "submitted": rep.submitted,
                "both_filled": rep.both_filled,
                "both_unfilled": rep.both_unfilled,
                "single_leg": rep.single_leg,
                "partial_fill": rep.partial_fill,
                "unknown": rep.unknown,
                "closed": rep.closed,
                "net_pnl_usd": round(rep.net_pnl_usd, 4),
            }

        return {
            "session_id": self.session_id,
            "symbols": per_symbol,
            "latencies_ms": lat_summary,
            "closed_trades_count": len(self.closed_trades),
            "total_net_pnl_usd": round(sum(t["net_usd"] for t in self.closed_trades), 4),
        }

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

    def _load_persisted_trade_count(self) -> None:
        """Restore same-ET-day trade count from disk, or reset to 0 on a new ET trading day."""
        now = self._clock_ns()
        today_et = us_eastern_trading_day(now // 1_000_000_000)
        self._session_day = today_et
        if self._trade_count_path is None:
            return
        if self._trade_count_path.exists():
            try:
                raw = json.loads(self._trade_count_path.read_text(encoding="utf-8"))
                saved_day = str(raw.get("trading_day_et", ""))
                saved_trades = max(0, int(raw.get("session_trades", 0)))
                if saved_day == today_et:
                    self.session_trades = saved_trades
                    log.info(
                        "Restored persisted ET session_trades=%d for trading_day_et=%s from %s",
                        self.session_trades, today_et, self._trade_count_path,
                    )
                else:
                    self.session_trades = 0
                    log.info(
                        "Persisted trade count is from prior ET day (%s != %s); resetting session_trades=0",
                        saved_day, today_et,
                    )
                    self._persist_trade_count(now)
            except Exception as exc:
                log.warning("Failed to load trade count from %s: %s; starting at 0", self._trade_count_path, exc)
                self.session_trades = 0

    def _persist_trade_count(self, now: int | None = None) -> None:
        """Atomically persist current ET trading day and session_trades count."""
        if self._trade_count_path is None:
            return
        if now is None:
            now = self._clock_ns()
        day = self._session_day or us_eastern_trading_day(now // 1_000_000_000)
        payload = {
            "trading_day_et": day,
            "session_trades": self.session_trades,
            "updated_ts_ns": now,
        }
        try:
            self._trade_count_path.parent.mkdir(parents=True, exist_ok=True)
            tmp_path = self._trade_count_path.with_suffix(self._trade_count_path.suffix + ".tmp")
            tmp_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
            os.replace(tmp_path, self._trade_count_path)
        except OSError as exc:
            log.warning("Failed to persist ET trade count to %s: %s", self._trade_count_path, exc)

    def _maybe_roll_trading_day(self, now: int) -> None:
        """Reset daily session_trades counter when crossing a US Eastern trading day boundary."""
        day = us_eastern_trading_day(now // 1_000_000_000)
        if self._session_day is None:
            self._session_day = day
            self._persist_trade_count(now)
            return
        if day != self._session_day:
            prev_day = self._session_day
            prev_trades = self.session_trades
            in_flight = sum(1 for st in self._state.values() if st.status == "ENTERING")
            self.session_trades = in_flight
            self._session_day = day
            self._persist_trade_count(now)
            log.info(
                "TRADING DAY ROLLOVER (ET) | prev_day=%s -> new_day=%s | session_trades %d -> %d",
                prev_day, day, prev_trades, self.session_trades,
            )
            if self.telemetry:
                self.telemetry.write("session_day_rollover", {
                    "prev_day": prev_day,
                    "new_day": day,
                    "prev_session_trades": prev_trades,
                    "new_session_trades": self.session_trades,
                })

    def check_timers(self) -> None:
        """
        Timer-driven safety check (call every ~1s even if NO book updates arrive):
        - Forces max_hold_s timeout exit on OPEN symbols using last known BBO
        - Retries reduce-only unwind on RESIDUAL symbols
        """
        now = self._clock_ns()
        self._maybe_roll_trading_day(now)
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
        self._maybe_roll_trading_day(now)
        now_mono = self._mono_clock_ns()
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

        # 2) Validity & venue health check (clears persistence immediately on any failure)
        rx_healthy = self._is_venue_book_healthy(self.risex, sym)
        ax_healthy = self._is_venue_book_healthy(self.arcus, sym)
        if not rx_healthy or not ax_healthy or bk_rx is None or bk_ax is None:
            st.reset_persistence()
            if stats:
                stats.outcomes["risex_invalid" if (not rx_healthy or bk_rx is None) else "arcus_invalid"] += 1
            return

        rx_age_ns = bk_rx.age_ns(now, now_mono)
        ax_age_ns = bk_ax.age_ns(now, now_mono)
        anchor_max_age_ns = int(self.cfg.effective_anchor_max_book_age_s * 1e9)
        entry_max_age_ns = int(self.cfg.effective_entry_max_book_age_s * 1e9)

        aligned = _is_price_aligned(bk_rx.mid, bk_ax.mid, self.cfg.max_price_align_dev)

        # Update causal 10s anchor using anchor freshness config (separate from entry freshness!)
        if rx_age_ns <= anchor_max_age_ns and ax_age_ns <= anchor_max_age_ns and aligned:
            basis = (bk_rx.mid / bk_ax.mid - 1.0) * 10_000.0
            sec10 = now // 10_000_000_000
            if sec10 > self._last_hist_sec10[sym]:
                self._last_hist_sec10[sym] = sec10
                if not in_window:
                    self._hist[sym].append(basis)
                    if len(self._hist[sym]) >= self.cfg.min_anchor_samples:
                        self._cached_mu[sym] = statistics.median(self._hist[sym])
        else:
            basis = (bk_rx.mid / bk_ax.mid - 1.0) * 10_000.0

        # 3) Entry freshness & alignment filters (clears persistence immediately on failure!)
        if rx_age_ns > entry_max_age_ns or ax_age_ns > entry_max_age_ns:
            st.reset_persistence()
            if stats:
                stats.outcomes["risex_stale" if rx_age_ns > entry_max_age_ns else "arcus_stale"] += 1
            return
        if not aligned:
            st.reset_persistence()
            if stats:
                stats.outcomes["misaligned"] += 1
            return

        mu = self._cached_mu[sym]
        if mu is None:
            st.reset_persistence()
            if stats:
                stats.outcomes["anchor_missing"] += 1
            return

        dev = basis - mu
        if stats:
            stats.max_abs_dev_bps = max(stats.max_abs_dev_bps or 0, abs(dev))
        if not in_window or now < st.cooldown_until_ns or self.session_trades >= self.cfg.max_trades_per_session:
            if stats:
                stats.outcomes["cooldown" if now < st.cooldown_until_ns else "trade_cap"] += 1
            st.reset_persistence()
            return

        rx_key = _book_key(bk_rx)
        ax_key = _book_key(bk_ax)
        if abs(dev) >= self.cfg.entry_dev_bps:
            sgn = 1 if dev > 0 else -1
            if st.persist_sign != sgn or st.persist_count == 0:
                st.persist_sign = sgn
                st.persist_start_ns = now
                st.persist_start_mono_ns = now_mono
                st.persist_count = 1
                st.persist_last_rx_key = rx_key
                st.persist_last_ax_key = ax_key
                st.persist_rx_updates = 0
                st.persist_ax_updates = 0
            else:
                st.persist_count += 1
                if rx_key != st.persist_last_rx_key:
                    st.persist_rx_updates += 1
                    st.persist_last_rx_key = rx_key
                if ax_key != st.persist_last_ax_key:
                    st.persist_ax_updates += 1
                    st.persist_last_ax_key = ax_key

            held_persist = max(0.0, (now_mono - st.persist_start_mono_ns) / 1e9)
            both_legs_updated = st.persist_rx_updates >= 1 and st.persist_ax_updates >= 1
            if stats:
                stats.max_persist_s = max(stats.max_persist_s or 0, held_persist)
                if st.persist_count < self.cfg.persist_min_ticks:
                    stats.outcomes["persist_ticks"] += 1
                elif held_persist < self.cfg.persist_min_s:
                    stats.outcomes["persist_time"] += 1
                elif not both_legs_updated:
                    stats.outcomes["persist_one_leg"] += 1

            if (
                st.persist_count >= self.cfg.persist_min_ticks
                and held_persist >= self.cfg.persist_min_s
                and both_legs_updated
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
                    self._persist_trade_count(now)
                    st.status = "ENTERING"
                    st.reset_persistence()
                    self._spawn(
                        self._enter_pair(
                            sym, st, -sgn, mu, dev, bk_rx, bk_ax,
                            signal_mono_ns=now_mono,
                            signal_wall_ns=now,
                        )
                    )
        else:
            if stats:
                stats.outcomes["deviation"] += 1
            st.reset_persistence()

    def _spawn(self, coro) -> None:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    def _spawn_bg(self, coro) -> None:
        task = asyncio.create_task(coro)
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)

    async def wait_pending_tasks(self) -> None:
        while self._tasks:
            await asyncio.gather(*list(self._tasks), return_exceptions=True)

    async def wait_background_tasks(self) -> None:
        while self._bg_tasks:
            await asyncio.gather(*list(self._bg_tasks), return_exceptions=True)

    def cancel_background_tasks(self) -> None:
        for t in list(self._bg_tasks):
            t.cancel()

    async def _sample_unfilled_books(
        self,
        sym: str,
        signal_id: str,
        trade_id: str,
        pre_send_snapshot: dict[str, Any],
        res_rx: OrderExecutionResult,
        res_ax: OrderExecutionResult,
    ) -> None:
        """Async non-blocking post-send book sampler for unfilled/partial legs (P1-2)."""
        delays = self.cfg.unfilled_sample_delays_ms
        if not delays or self.telemetry is None:
            return
        samples: list[dict[str, Any]] = []
        elapsed_ms = 0
        try:
            for d_ms in sorted(delays):
                wait_ms = max(0, d_ms - elapsed_ms)
                if wait_ms > 0:
                    await asyncio.sleep(wait_ms / 1000.0)
                elapsed_ms = d_ms
                now_w = self._clock_ns()
                now_m = self._mono_clock_ns()
                samples.append({
                    "offset_ms": d_ms,
                    "risex": _book_snapshot(self.risex.books.get(sym), now_w, now_m),
                    "arcus": _book_snapshot(self.arcus.books.get(sym), now_w, now_m),
                })
            self.telemetry.write("unfilled_post_trade_review", {
                "signal_id": signal_id,
                "trade_id": trade_id,
                "symbol": sym,
                "rx_status": res_rx.status,
                "rx_order_id": res_rx.order_id,
                "rx_cancel_reason": res_rx.cancel_reason or "unknown",
                "ax_status": res_ax.status,
                "ax_order_id": res_ax.order_id,
                "ax_cancel_reason": res_ax.cancel_reason or "unknown",
                "pre_send": pre_send_snapshot,
                "post_send_samples": samples,
            })
        except asyncio.CancelledError:
            return
        except Exception:
            log.exception("[%s] Error in unfilled post-trade book sampler", sym)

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
        precomputed_limit_px: Decimal | None = None,
    ) -> OrderExecutionResult:
        spec = venue.specs[symbol]
        limit_px = (
            precomputed_limit_px
            if precomputed_limit_px is not None
            else compute_ioc_limit_price(side, bbo_price, slippage_bps, spec.tick_size)
        )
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
                terminal_basis="local_slippage_cap_check",
            )
        if self.cfg.dry_run:
            fee_bps = Decimal(str(self.cfg.risex_taker_fee_bps or 3.0)) if venue_name == "risex" else Decimal(str(self.cfg.arcus_taker_fee_bps or 2.25))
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
                exchange_status="DRY_RUN",
                terminal_basis="dry_run",
                first_fill_ts_ns=self._clock_ns(),
                first_fill_ts_estimated=True,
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
                exchange_status="UNKNOWN",
                terminal_basis="client_exception",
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
        *,
        signal_mono_ns: int = 0,
        signal_wall_ns: int = 0,
    ) -> None:
        task_start_wall_ns = self._clock_ns()
        task_start_mono_ns = self._mono_clock_ns()
        base_mono_ns = signal_mono_ns if signal_mono_ns > 0 else task_start_mono_ns
        signal_to_task_ms = (
            max(0.0, (task_start_mono_ns - signal_mono_ns) / 1_000_000.0)
            if signal_mono_ns > 0
            else 0.0
        )
        if signal_mono_ns > 0:
            self._record_latency("signal_to_task", signal_to_task_ms)

        self._sig_seq += 1
        signal_id = f"sig-{sym}-{self._sig_seq}"
        st.signal_id = signal_id
        rep = self._window_report.setdefault(sym, _WindowSymbolReport())
        rep.signals += 1

        slot_released = False

        def _abort_before_submit(
            reason: str,
            *,
            cur_rx: BookTop | None = None,
            cur_ax: BookTop | None = None,
            metrics: dict[str, Any] | None = None,
            set_cooldown: bool = False,
            extra: dict[str, Any] | None = None,
        ) -> None:
            nonlocal slot_released
            if not slot_released:
                self.session_trades = max(0, self.session_trades - 1)
                self._persist_trade_count()
                slot_released = True
            st.status = "FLAT"
            if set_cooldown:
                st.cooldown_until_ns = self._clock_ns() + int(self.cfg.cooldown_s * 1e9)
            rep.recheck_blocked[reason] += 1
            now_w = self._clock_ns()
            now_m = self._mono_clock_ns()
            log.info("[%s] ENTRY RECHECK BLOCKED %s | reason=%s", sym, signal_id, reason)
            if self.telemetry:
                payload: dict[str, Any] = {
                    "signal_id": signal_id,
                    "symbol": sym,
                    "passed": False,
                    "block_reason": reason,
                    "direction": direction,
                    "mu_bps": round(mu, 3),
                    "signal_dev_bps": round(dev, 3),
                    "risex_book": _book_snapshot(cur_rx, now_w, now_m),
                    "arcus_book": _book_snapshot(cur_ax, now_w, now_m),
                    "inter_leg_delta_ms": _inter_leg_delta_ms(cur_rx, cur_ax),
                    "signal_to_task_ms": round(signal_to_task_ms, 2),
                }
                if metrics:
                    payload.update(metrics)
                if extra:
                    payload.update(extra)
                self.telemetry.write("entry_recheck", payload)

        # P0-2: Re-fetch latest books from BOTH clients right before submission and perform joint re-check
        recheck_t0 = self._mono_clock_ns()
        now_w = self._clock_ns()
        now_m = recheck_t0
        cur_rx = self.risex.books.get(sym)
        cur_ax = self.arcus.books.get(sym)

        if st.status != "ENTERING":
            _abort_before_submit("invalid_state", cur_rx=cur_rx, cur_ax=cur_ax)
            return

        w_start, w_end = self._window_bounds(now_w)
        if not (w_start <= (now_w // 1_000_000_000) % 86400 <= w_end):
            _abort_before_submit("outside_window", cur_rx=cur_rx, cur_ax=cur_ax)
            return

        if not self._is_venue_book_healthy(self.risex, sym) or cur_rx is None:
            _abort_before_submit("risex_book_unhealthy", cur_rx=cur_rx, cur_ax=cur_ax)
            return
        if not self._is_venue_book_healthy(self.arcus, sym) or cur_ax is None:
            _abort_before_submit("arcus_book_unhealthy", cur_rx=cur_rx, cur_ax=cur_ax)
            return

        entry_max_age_ns = int(self.cfg.effective_entry_max_book_age_s * 1e9)
        if cur_rx.age_ns(now_w, now_m) > entry_max_age_ns:
            _abort_before_submit("risex_stale", cur_rx=cur_rx, cur_ax=cur_ax)
            return
        if cur_ax.age_ns(now_w, now_m) > entry_max_age_ns:
            _abort_before_submit("arcus_stale", cur_rx=cur_rx, cur_ax=cur_ax)
            return

        if not _is_price_aligned(cur_rx.mid, cur_ax.mid, self.cfg.max_price_align_dev):
            _abort_before_submit("misaligned", cur_rx=cur_rx, cur_ax=cur_ax)
            return

        cur_basis = (cur_rx.mid / cur_ax.mid - 1.0) * 10_000.0
        cur_dev = cur_basis - mu
        cur_dir = -1 if cur_dev > 0 else (1 if cur_dev < 0 else 0)
        if cur_dir != direction:
            _abort_before_submit(
                "direction_flipped", cur_rx=cur_rx, cur_ax=cur_ax,
                extra={"recheck_dev_bps": round(cur_dev, 3), "recheck_dir": cur_dir},
            )
            return
        if abs(cur_dev) < self.cfg.entry_dev_bps:
            _abort_before_submit(
                "deviation_vanished", cur_rx=cur_rx, cur_ax=cur_ax,
                extra={"recheck_dev_bps": round(cur_dev, 3)},
            )
            return

        legacy_score_bps = abs(cur_dev) - (cur_rx.spread_bps + cur_ax.spread_bps)
        if legacy_score_bps < self.cfg.net_edge_min_bps:
            _abort_before_submit(
                "legacy_score_below_min", cur_rx=cur_rx, cur_ax=cur_ax,
                extra={"recheck_dev_bps": round(cur_dev, 3), "legacy_score_bps": round(legacy_score_bps, 4)},
            )
            return

        rx_spec = self.risex.specs[sym]
        ax_spec = self.arcus.specs[sym]
        qty = compute_common_qty(self.cfg.notional_usd, cur_ax.mid, rx_spec, ax_spec)
        if qty <= 0:
            if sym in self._stats:
                self._stats[sym].zero_qty += 1
            log.warning("[%s] Computed qty=0 for notional=$%.2f; skipping", sym, self.cfg.notional_usd)
            _abort_before_submit("zero_qty", cur_rx=cur_rx, cur_ax=cur_ax, set_cooldown=True)
            return

        rx_side = "BUY" if direction > 0 else "SELL"
        ax_side = "SELL" if direction > 0 else "BUY"
        rx_ref = cur_rx.ask if rx_side == "BUY" else cur_rx.bid
        ax_ref = cur_ax.ask if ax_side == "BUY" else cur_ax.bid

        rx_limit = compute_ioc_limit_price(rx_side, rx_ref, self.cfg.max_slippage_bps, rx_spec.tick_size)
        ax_limit = compute_ioc_limit_price(ax_side, ax_ref, self.cfg.max_slippage_bps, ax_spec.tick_size)
        if rx_limit <= 0 or ax_limit <= 0:
            _abort_before_submit(
                "slippage_cap_inside_bbo", cur_rx=cur_rx, cur_ax=cur_ax,
                extra={"rx_limit": str(rx_limit), "ax_limit": str(ax_limit)},
            )
            return

        rx_depth = evaluate_book_depth(cur_rx, rx_side, qty, rx_limit)
        ax_depth = evaluate_book_depth(cur_ax, ax_side, qty, ax_limit)
        metrics = compute_shadow_net_edge(cur_dev, cur_rx, cur_ax, rx_side, rx_depth, ax_depth, self.cfg)

        if not rx_depth.sufficient:
            _abort_before_submit(
                "rx_depth_insufficient", cur_rx=cur_rx, cur_ax=cur_ax, metrics=metrics,
                extra={"qty": str(qty), "rx_fillable": str(rx_depth.fillable_qty), "rx_l1_only": rx_depth.l1_only},
            )
            return
        if not ax_depth.sufficient:
            _abort_before_submit(
                "ax_depth_insufficient", cur_rx=cur_rx, cur_ax=cur_ax, metrics=metrics,
                extra={"qty": str(qty), "ax_fillable": str(ax_depth.fillable_qty), "ax_l1_only": ax_depth.l1_only},
            )
            return

        if self.cfg.enforce_shadow_net_edge and metrics["shadow_pass"] is False:
            _abort_before_submit(
                "shadow_net_edge_below_min", cur_rx=cur_rx, cur_ax=cur_ax, metrics=metrics,
                extra={"qty": str(qty)},
            )
            return

        recheck_done_mono_ns = self._mono_clock_ns()
        recheck_done_wall_ns = self._clock_ns()
        recheck_ms = max(0.0, (recheck_done_mono_ns - recheck_t0) / 1_000_000.0)
        self._record_latency("recheck", recheck_ms)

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
            "[%s] ENTRY SIGNAL %s (%s) | dir=%s | dev=%+.1fbp (mu=%+.1fbp) | legacy=%.1fbp direct=%.2fbp shadow=%s | qty=%s | dry_run=%s",
            sym, st.trade_id, signal_id, f"{rx_side}:rx/{ax_side}:ax",
            cur_dev, mu, metrics["legacy_score_bps"], metrics["direct_spread_bps"],
            metrics["expected_net_edge_bps"], qty, self.cfg.dry_run,
        )
        if self.telemetry:
            self.telemetry.write("entry_signal", {
                "signal_id": signal_id,
                "trade_id": st.trade_id,
                "symbol": sym,
                "direction": direction,
                "mu_bps": round(mu, 3),
                "dev_bps": round(cur_dev, 3),
                "signal_dev_bps": round(dev, 3),
                "rx_spread_bps": round(cur_rx.spread_bps, 3),
                "ax_spread_bps": round(cur_ax.spread_bps, 3),
                "qty": str(qty),
                "dry_run": self.cfg.dry_run,
                **metrics,
            })
            self.telemetry.write("entry_recheck", {
                "signal_id": signal_id,
                "trade_id": st.trade_id,
                "symbol": sym,
                "passed": True,
                "block_reason": "",
                "direction": direction,
                "mu_bps": round(mu, 3),
                "recheck_dev_bps": round(cur_dev, 3),
                "qty": str(qty),
                "rx_limit": str(rx_limit),
                "ax_limit": str(ax_limit),
                "rx_vwap": round(rx_depth.vwap, 6),
                "ax_vwap": round(ax_depth.vwap, 6),
                "risex_book": _book_snapshot(cur_rx, now_w, now_m),
                "arcus_book": _book_snapshot(cur_ax, now_w, now_m),
                "inter_leg_delta_ms": _inter_leg_delta_ms(cur_rx, cur_ax),
                "signal_to_task_ms": round(signal_to_task_ms, 2),
                "recheck_ms": round(recheck_ms, 2),
                **metrics,
            })

        pre_send_snapshot = {
            "risex": _book_snapshot(cur_rx, now_w, now_m, include_levels=True),
            "arcus": _book_snapshot(cur_ax, now_w, now_m, include_levels=True),
        }

        rx_send_mono = [0]
        ax_send_mono = [0]
        rx_send_wall = [0]
        ax_send_wall = [0]

        async def _send_rx() -> OrderExecutionResult:
            rx_send_wall[0] = self._clock_ns()
            rx_send_mono[0] = self._mono_clock_ns()
            return await self._submit_leg(
                self.risex, "risex", sym, rx_side, rx_ref, qty,
                self.cfg.max_slippage_bps, False, precomputed_limit_px=rx_limit,
            )

        async def _send_ax() -> OrderExecutionResult:
            ax_send_wall[0] = self._clock_ns()
            ax_send_mono[0] = self._mono_clock_ns()
            return await self._submit_leg(
                self.arcus, "arcus", sym, ax_side, ax_ref, qty,
                self.cfg.max_slippage_bps, False, precomputed_limit_px=ax_limit,
            )

        rep.submitted += 1
        res_rx, res_ax = await asyncio.gather(_send_rx(), _send_ax())
        both_done_wall_ns = self._clock_ns()
        both_done_mono_ns = self._mono_clock_ns()
        post_result_snapshot = {
            "risex": _book_snapshot(self.risex.books.get(sym), both_done_wall_ns, both_done_mono_ns, include_levels=True),
            "arcus": _book_snapshot(self.arcus.books.get(sym), both_done_wall_ns, both_done_mono_ns, include_levels=True),
        }
        leg_send_skew_ms = round(abs(rx_send_mono[0] - ax_send_mono[0]) / 1_000_000.0, 3)
        self._record_latency("leg_send_skew", leg_send_skew_ms)
        for k, v in res_rx.timings_ms.items():
            self._record_latency(f"risex_{k}", v)
        for k, v in res_ax.timings_ms.items():
            self._record_latency(f"arcus_{k}", v)

        if self.telemetry:
            def _ms_off(m_ns: int) -> float:
                return round(max(0.0, (m_ns - base_mono_ns) / 1_000_000.0), 3) if m_ns > 0 else 0.0

            self.telemetry.write("entry_submit", {
                "signal_id": signal_id,
                "trade_id": st.trade_id,
                "symbol": sym,
                "qty": str(qty),
                "rx_side": rx_side,
                "ax_side": ax_side,
                "rx_limit": str(rx_limit),
                "ax_limit": str(ax_limit),
                "leg_send_skew_ms": leg_send_skew_ms,
                "signal_to_task_ms": round(signal_to_task_ms, 2),
                "recheck_ms": round(recheck_ms, 2),
                "rx_timings_ms": res_rx.timings_ms,
                "ax_timings_ms": res_ax.timings_ms,
            })
            self.telemetry.write("order_timeline", {
                "signal_id": signal_id,
                "trade_id": st.trade_id,
                "symbol": sym,
                "direction": direction,
                "qty": str(qty),
                "rx_side": rx_side,
                "ax_side": ax_side,
                "rx_limit": str(rx_limit),
                "ax_limit": str(ax_limit),
                "timeline": {
                    "signal_detected": {"wall_ns": signal_wall_ns or task_start_wall_ns, "mono_ns": base_mono_ns, "offset_ms": 0.0},
                    "task_started": {"wall_ns": task_start_wall_ns, "mono_ns": task_start_mono_ns, "offset_ms": _ms_off(task_start_mono_ns)},
                    "recheck_done": {"wall_ns": recheck_done_wall_ns, "mono_ns": recheck_done_mono_ns, "offset_ms": _ms_off(recheck_done_mono_ns)},
                    "rx_submit_start": {"wall_ns": rx_send_wall[0], "mono_ns": rx_send_mono[0], "offset_ms": _ms_off(rx_send_mono[0])},
                    "ax_submit_start": {"wall_ns": ax_send_wall[0], "mono_ns": ax_send_mono[0], "offset_ms": _ms_off(ax_send_mono[0])},
                    "both_legs_done": {"wall_ns": both_done_wall_ns, "mono_ns": both_done_mono_ns, "offset_ms": _ms_off(both_done_mono_ns)},
                },
                "rx_timeline_ns": res_rx.timeline_ns,
                "ax_timeline_ns": res_ax.timeline_ns,
                "rx_timings_ms": res_rx.timings_ms,
                "ax_timings_ms": res_ax.timings_ms,
                "leg_send_skew_ms": leg_send_skew_ms,
                "rx_order_id": res_rx.order_id,
                "rx_tx_hash": res_rx.tx_hash,
                "rx_sc_order_id": res_rx.sc_order_id,
                "rx_status": res_rx.status,
                "rx_exchange_status": res_rx.exchange_status,
                "rx_cancel_reason": res_rx.cancel_reason or "unknown",
                "ax_order_id": res_ax.order_id,
                "ax_client_id": res_ax.client_id,
                "ax_status": res_ax.status,
                "ax_exchange_status": res_ax.exchange_status,
                "ax_cancel_reason": res_ax.cancel_reason or "unknown",
                "pre_submit_books": pre_send_snapshot,
                "post_result_books": post_result_snapshot,
            })
            self.telemetry.write_exec("entry_fill", st.trade_id, res_rx, signal_id=signal_id)
            self.telemetry.write_exec("entry_fill", st.trade_id, res_ax, signal_id=signal_id)

        # Spawn async non-blocking post-send book sampling if either leg did not fully fill
        if res_rx.status in ("UNFILLED", "PARTIAL", "REJECTED", "UNKNOWN") or res_ax.status in ("UNFILLED", "PARTIAL", "REJECTED", "UNKNOWN"):
            if self.telemetry is not None and self.cfg.unfilled_sample_delays_ms:
                self._spawn_bg(
                    self._sample_unfilled_books(sym, signal_id, st.trade_id, pre_send_snapshot, res_rx, res_ax)
                )

        log.info(
            "[%s] ENTRY RESULT %s | rx=%s qty=%s px=%s rtt=%.0f/%.0fms slip=%+.1fbp oid=%s sc=%s tx=%s | ax=%s qty=%s px=%s rtt=%.0f/%.0fms slip=%+.1fbp",
            sym, st.trade_id,
            res_rx.status, res_rx.filled_qty, res_rx.avg_price, res_rx.ack_rtt_ms, res_rx.fill_rtt_ms, res_rx.slippage_bps,
            res_rx.order_id, res_rx.sc_order_id, res_rx.tx_hash,
            res_ax.status, res_ax.filled_qty, res_ax.avg_price, res_ax.ack_rtt_ms, res_ax.fill_rtt_ms, res_ax.slippage_bps,
        )

        # If either leg's fill is UNKNOWN (timeout / indexer error / pos mismatch),
        # NEVER blindly unwind the other leg! Freeze symbol for reconciliation.
        if res_rx.status == "UNKNOWN" or res_ax.status == "UNKNOWN":
            rep.unknown += 1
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
                    "signal_id": signal_id, "trade_id": st.trade_id, "symbol": sym, "reason": st.reconcile_reason,
                })
            return

        st.rx_qty = res_rx.filled_qty
        st.ax_qty = res_ax.filled_qty
        st.rx_entry_px = res_rx.avg_price
        st.ax_entry_px = res_ax.avg_price
        st.entry_fees_usd = res_rx.fee_usd + res_ax.fee_usd
        st.ent_ts_ns = self._clock_ns()

        if st.rx_qty >= qty and st.ax_qty >= qty:
            rep.both_filled += 1
        elif st.rx_qty == 0 and st.ax_qty == 0:
            rep.both_unfilled += 1
        elif (st.rx_qty > 0) != (st.ax_qty > 0):
            rep.single_leg += 1
        else:
            rep.partial_fill += 1

        # Immediate orphan / asymmetric partial-fill unwind with verification
        diff = st.rx_qty - st.ax_qty
        if diff != 0:
            unwind_is_rx = diff > 0
            filled_res = res_rx if unwind_is_rx else res_ax
            unwind_venue, unwind_name = (self.risex, "risex") if unwind_is_rx else (self.arcus, "arcus")
            unwind_side = ("SELL" if rx_side == "BUY" else "BUY") if unwind_is_rx else ("SELL" if ax_side == "BUY" else "BUY")
            initial_unpaired = abs(diff)
            unpaired_notional = float(initial_unpaired * (filled_res.avg_price if filled_res.avg_price > 0 else Decimal(str(rx_ref if unwind_is_rx else ax_ref))))
            exposure_start_ns = filled_res.first_fill_ts_ns if filled_res.first_fill_ts_ns > 0 else self._clock_ns()
            exposure_estimated = filled_res.first_fill_ts_estimated or filled_res.first_fill_ts_ns <= 0
            rem_unwind = initial_unpaired
            unwind_unknown = False
            unwind_statuses: list[str] = []
            unwind_fees = Decimal("0")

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
                    self.telemetry.write_exec("orphan_unwind", st.trade_id, ures, signal_id=signal_id)
                unwind_statuses.append(ures.status)
                unwind_fees += ures.fee_usd
                st.entry_fees_usd += ures.fee_usd
                if ures.status == "UNKNOWN":
                    unwind_unknown = True
                    break
                rem_unwind = max(Decimal("0"), rem_unwind - ures.filled_qty)
                if unwind_is_rx:
                    st.rx_qty = max(Decimal("0"), st.rx_qty - ures.filled_qty)
                else:
                    st.ax_qty = max(Decimal("0"), st.ax_qty - ures.filled_qty)

            exposure_end_ns = self._clock_ns()
            exposure_ms = max(0.0, (exposure_end_ns - exposure_start_ns) / 1_000_000.0)
            self._record_latency("single_leg_exposure", exposure_ms)
            if self.telemetry:
                self.telemetry.write("single_leg_risk", {
                    "signal_id": signal_id,
                    "trade_id": st.trade_id,
                    "symbol": sym,
                    "venue": unwind_name,
                    "unpaired_qty": str(initial_unpaired),
                    "unpaired_notional_usd": round(unpaired_notional, 4),
                    "exposure_start_ns": exposure_start_ns,
                    "exposure_end_ns": exposure_end_ns,
                    "exposure_duration_ms": round(exposure_ms, 2),
                    "exposure_duration_estimated": exposure_estimated,
                    "remediation_statuses": unwind_statuses,
                    "remediation_fees_usd": str(unwind_fees),
                    "residual_qty": str(rem_unwind),
                    "unwind_unknown": unwind_unknown,
                })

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
                self.telemetry.write_exec("exit_fill", st.trade_id, res, signal_id=st.signal_id)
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
                    self.telemetry.write_exec("exit_retry_fill", st.trade_id, retry_res, signal_id=st.signal_id)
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
            "signal_id": st.signal_id,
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
        rep = self._window_report.setdefault(sym, _WindowSymbolReport())
        rep.closed += 1
        rep.net_pnl_usd += net_pnl
        if self.telemetry:
            self.telemetry.write("closed_trade", summary)
        log.info(
            "[%s] CLOSED %s (%s) | hold=%.1fs | gross=$%+.4f fee=$%.4f net=$%+.4f",
            sym, st.trade_id, summary["reason"], hold_s, gross_rx + gross_ax, total_fees, net_pnl,
        )

        st.status = "FLAT"
        st.cooldown_until_ns = self._clock_ns() + int(self.cfg.cooldown_s * 1e9)
        self._reset_exit_accum(st)
