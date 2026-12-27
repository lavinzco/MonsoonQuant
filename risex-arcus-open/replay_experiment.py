"""
P2 Offline Parameter Comparison & Replay Tool.
Compares:
  Stage 1: Entry book freshness thresholds (5000ms baseline vs 500/300/200ms) and pre-submit re-check
           on the EXACT same fixed batch of signals.
  Stage 2: Slippage cap study, run separately from freshness/re-check selection.

Never treats merely touching the limit price as a guaranteed fill, marks book gaps as 'undetermined',
and never modifies live strategy parameters.
"""
from __future__ import annotations

import argparse
import json
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any, Sequence

from common import (
    BookTop,
    MarketSpec,
    compute_common_qty,
    compute_ioc_limit_price,
    evaluate_book_depth,
)
from strategy import StrategyConfig


@dataclass(frozen=True)
class ReplaySignal:
    signal_id: str
    symbol: str
    direction: int                  # +1: BUY rx / SELL ax; -1: SELL rx / BUY ax
    mu_bps: float
    signal_ts_ns: int
    signal_rx_book: BookTop | None
    signal_ax_book: BookTop | None
    recheck_ts_ns: int
    recheck_rx_book: BookTop | None
    recheck_ax_book: BookTop | None
    # Optional observed post-submit outcome for conservative PnL / single-leg estimation
    observed_rx_fill_qty: Decimal | None = None
    observed_ax_fill_qty: Decimal | None = None
    observed_exposure_ms: float | None = None
    observed_net_pnl_usd: float | None = None


def evaluate_signal_batch(
    signals: Sequence[ReplaySignal],
    rx_specs: dict[str, MarketSpec],
    ax_specs: dict[str, MarketSpec],
    *,
    entry_max_book_age_ms: float,
    use_recheck: bool,
    max_slippage_bps: float = 15.0,
    notional_usd: float = 60.0,
    entry_dev_bps: float = 25.0,
    net_edge_min_bps: float = 20.0,
) -> dict[str, Any]:
    """
    Evaluate a fixed batch of signals under one (freshness, recheck, slippage) setting.
    """
    max_age_ns = int(entry_max_book_age_ms * 1_000_000)
    by_sym: dict[str, dict[str, Any]] = {}

    def _row(sym: str) -> dict[str, Any]:
        if sym not in by_sym:
            by_sym[sym] = {
                "total_signals": 0,
                "retained_signals": 0,
                "undetermined_gaps": 0,
                "dual_fillable_depth": 0,
                "single_leg_depth": 0,
                "zero_fillable_depth": 0,
                "observed_single_leg": 0,
                "observed_exposure_ms_list": [],
                "observed_net_pnl_usd": 0.0,
            }
        return by_sym[sym]

    for sig in signals:
        row = _row(sig.symbol)
        row["total_signals"] += 1

        if use_recheck:
            eval_ts = sig.recheck_ts_ns
            bk_rx = sig.recheck_rx_book
            bk_ax = sig.recheck_ax_book
        else:
            eval_ts = sig.signal_ts_ns
            bk_rx = sig.signal_rx_book
            bk_ax = sig.signal_ax_book

        # Book gap -> explicitly mark as undetermined (never guess fills)
        if bk_rx is None or bk_ax is None or not bk_rx.valid or not bk_ax.valid:
            row["undetermined_gaps"] += 1
            continue

        rx_age = bk_rx.age_ns(eval_ts, eval_ts if bk_rx.mono_ts_ns > 0 else None)
        ax_age = bk_ax.age_ns(eval_ts, eval_ts if bk_ax.mono_ts_ns > 0 else None)
        if rx_age > max_age_ns or ax_age > max_age_ns:
            continue

        basis = (bk_rx.mid / bk_ax.mid - 1.0) * 10_000.0
        dev = basis - sig.mu_bps
        cur_dir = -1 if dev > 0 else (1 if dev < 0 else 0)
        legacy_score = abs(dev) - (bk_rx.spread_bps + bk_ax.spread_bps)

        if use_recheck:
            if cur_dir != sig.direction or abs(dev) < entry_dev_bps or legacy_score < net_edge_min_bps:
                continue

        rx_spec = rx_specs[sig.symbol]
        ax_spec = ax_specs[sig.symbol]
        qty = compute_common_qty(notional_usd, bk_ax.mid, rx_spec, ax_spec)
        if qty <= 0:
            continue

        rx_side = "BUY" if sig.direction > 0 else "SELL"
        ax_side = "SELL" if sig.direction > 0 else "BUY"
        rx_ref = bk_rx.ask if rx_side == "BUY" else bk_rx.bid
        ax_ref = bk_ax.ask if ax_side == "BUY" else bk_ax.bid
        rx_lim = compute_ioc_limit_price(rx_side, rx_ref, max_slippage_bps, rx_spec.tick_size)
        ax_lim = compute_ioc_limit_price(ax_side, ax_ref, max_slippage_bps, ax_spec.tick_size)
        if rx_lim <= 0 or ax_lim <= 0:
            continue

        rx_depth = evaluate_book_depth(bk_rx, rx_side, qty, rx_lim)
        ax_depth = evaluate_book_depth(bk_ax, ax_side, qty, ax_lim)
        if use_recheck and (not rx_depth.sufficient or not ax_depth.sufficient):
            continue

        row["retained_signals"] += 1

        # Conservative check against recheck-time books (actual book at submission)
        chk_rx = sig.recheck_rx_book
        chk_ax = sig.recheck_ax_book
        if chk_rx is None or chk_ax is None or not chk_rx.valid or not chk_ax.valid:
            row["undetermined_gaps"] += 1
        else:
            rx_ok = evaluate_book_depth(chk_rx, rx_side, qty, rx_lim).sufficient
            ax_ok = evaluate_book_depth(chk_ax, ax_side, qty, ax_lim).sufficient
            if rx_ok and ax_ok:
                row["dual_fillable_depth"] += 1
            elif rx_ok != ax_ok:
                row["single_leg_depth"] += 1
            else:
                row["zero_fillable_depth"] += 1

        if sig.observed_rx_fill_qty is not None and sig.observed_ax_fill_qty is not None:
            if (sig.observed_rx_fill_qty > 0) != (sig.observed_ax_fill_qty > 0):
                row["observed_single_leg"] += 1
        if sig.observed_exposure_ms is not None:
            row["observed_exposure_ms_list"].append(sig.observed_exposure_ms)
        if sig.observed_net_pnl_usd is not None:
            row["observed_net_pnl_usd"] += sig.observed_net_pnl_usd

    out_symbols: dict[str, Any] = {}
    for sym, r in sorted(by_sym.items()):
        retained = r["retained_signals"]
        exp_list = r["observed_exposure_ms_list"]
        out_symbols[sym] = {
            "total_signals": r["total_signals"],
            "retained_signals": retained,
            "undetermined_gaps": r["undetermined_gaps"],
            "dual_fillable_ratio": round(r["dual_fillable_depth"] / retained, 4) if retained > 0 else None,
            "single_leg_depth_rate": round(r["single_leg_depth"] / retained, 4) if retained > 0 else None,
            "observed_single_leg_rate": round(r["observed_single_leg"] / retained, 4) if retained > 0 else None,
            "avg_exposure_ms": round(sum(exp_list) / len(exp_list), 2) if exp_list else None,
            "observed_net_pnl_usd": round(r["observed_net_pnl_usd"], 4),
        }

    return {
        "entry_max_book_age_ms": entry_max_book_age_ms,
        "use_recheck": use_recheck,
        "max_slippage_bps": max_slippage_bps,
        "symbols": out_symbols,
    }


def run_freshness_and_recheck_grid(
    signals: Sequence[ReplaySignal],
    rx_specs: dict[str, MarketSpec],
    ax_specs: dict[str, MarketSpec],
    age_thresholds_ms: Sequence[float] = (5000.0, 500.0, 300.0, 200.0),
    max_slippage_bps: float = 15.0,
) -> list[dict[str, Any]]:
    """Stage 1: compare book freshness thresholds and pre-submit re-check on the same signal batch."""
    results: list[dict[str, Any]] = []
    for age_ms in age_thresholds_ms:
        for use_recheck in (False, True):
            results.append(
                evaluate_signal_batch(
                    signals, rx_specs, ax_specs,
                    entry_max_book_age_ms=age_ms,
                    use_recheck=use_recheck,
                    max_slippage_bps=max_slippage_bps,
                )
            )
    return results


def run_slippage_study(
    signals: Sequence[ReplaySignal],
    rx_specs: dict[str, MarketSpec],
    ax_specs: dict[str, MarketSpec],
    *,
    entry_max_book_age_ms: float = 300.0,
    slippage_grid_bps: Sequence[float] = (10.0, 15.0, 20.0),
) -> list[dict[str, Any]]:
    """Stage 2: study slippage cap separately after holding freshness and re-check fixed."""
    return [
        evaluate_signal_batch(
            signals, rx_specs, ax_specs,
            entry_max_book_age_ms=entry_max_book_age_ms,
            use_recheck=True,
            max_slippage_bps=slip,
        )
        for slip in slippage_grid_bps
    ]


def format_comparison_table(grid_results: Sequence[dict[str, Any]]) -> str:
    lines = [
        "| Age Cap (ms) | Recheck | Slip (bps) | Symbol | Retained | Dual Fillable Ratio | Single-Leg Depth Rate | Undetermined Gaps | Obs Net PnL ($) |",
        "|---:|:---:|---:|---|---:|---:|---:|---:|---:|",
    ]
    for item in grid_results:
        for sym, s in item["symbols"].items():
            dfr = f"{s['dual_fillable_ratio']:.2%}" if s["dual_fillable_ratio"] is not None else "n/a"
            slr = f"{s['single_leg_depth_rate']:.2%}" if s["single_leg_depth_rate"] is not None else "n/a"
            lines.append(
                f"| {item['entry_max_book_age_ms']:.0f} | {'Y' if item['use_recheck'] else 'N'} | "
                f"{item['max_slippage_bps']:.1f} | {sym} | {s['retained_signals']}/{s['total_signals']} | "
                f"{dfr} | {slr} | {s['undetermined_gaps']} | {s['observed_net_pnl_usd']:+.4f} |"
            )
    return "\n".join(lines) + "\n"
