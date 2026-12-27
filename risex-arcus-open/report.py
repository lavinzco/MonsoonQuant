"""
P1-2 Open-Window Summary & Per-Trade Evidence Report generator.
Parses JSONL telemetry produced by UsOpenLiveEngine / run_open.py.
"""
from __future__ import annotations

import argparse
import json
import math
from collections import Counter, defaultdict
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterable


def _percentile(vals: list[float], p: float) -> float:
    s = sorted(vals)
    idx = min(len(s) - 1, max(0, int(math.ceil(p * len(s))) - 1))
    return round(s[idx], 2)


def summarize_events(events: Iterable[dict[str, Any]]) -> dict[str, Any]:
    """Summarize per-symbol outcomes, stage latencies, and per-trade evidence from JSONL events."""
    by_sym: dict[str, dict[str, Any]] = {}
    latencies: dict[str, list[float]] = defaultdict(list)
    trade_fills: dict[str, dict[str, dict[str, Any]]] = defaultdict(dict)
    trade_symbol: dict[str, str] = {}
    trade_rows: list[dict[str, Any]] = []
    single_leg_rows: list[dict[str, Any]] = []
    session_ids: set[str] = set()

    def _sym(s: str) -> dict[str, Any]:
        if s not in by_sym:
            by_sym[s] = {
                "signals": 0,
                "recheck_blocked": 0,
                "recheck_blocked_reasons": Counter(),
                "submitted": 0,
                "both_filled": 0,
                "both_unfilled": 0,
                "single_leg": 0,
                "partial_fill": 0,
                "unknown": 0,
                "closed": 0,
                "net_pnl_usd": 0.0,
            }
        return by_sym[s]

    for ev in events:
        sid = ev.get("session_id")
        if sid:
            session_ids.add(str(sid))
        etype = ev.get("event")
        sym = str(ev.get("symbol") or "")

        if etype == "entry_recheck" and sym:
            row = _sym(sym)
            row["signals"] += 1
            if not ev.get("passed"):
                row["recheck_blocked"] += 1
                row["recheck_blocked_reasons"][str(ev.get("block_reason") or "unknown")] += 1
            if ev.get("signal_to_task_ms") is not None:
                latencies["signal_to_task_ms"].append(float(ev["signal_to_task_ms"]))
            if ev.get("recheck_ms") is not None:
                latencies["recheck_ms"].append(float(ev["recheck_ms"]))

        elif etype == "entry_submit" and sym:
            _sym(sym)["submitted"] += 1
            if ev.get("leg_send_skew_ms") is not None:
                latencies["leg_send_skew_ms"].append(float(ev["leg_send_skew_ms"]))
            for prefix, key in (("risex", "rx_timings_ms"), ("arcus", "ax_timings_ms")):
                tmap = ev.get(key) or {}
                if isinstance(tmap, dict):
                    for k, v in tmap.items():
                        latencies[f"{prefix}_{k}"].append(float(v))

        elif etype == "entry_fill":
            tid = str(ev.get("trade_id") or "")
            venue = str(ev.get("venue") or "")
            if tid and venue:
                trade_fills[tid][venue] = ev
                if sym:
                    trade_symbol[tid] = sym

        elif etype == "single_leg_risk":
            single_leg_rows.append(ev)
            if ev.get("exposure_duration_ms") is not None:
                latencies["single_leg_exposure_ms"].append(float(ev["exposure_duration_ms"]))

        elif etype == "closed_trade" and sym:
            row = _sym(sym)
            row["closed"] += 1
            row["net_pnl_usd"] += float(ev.get("net_usd") or 0.0)
            trade_rows.append(ev)

    for tid, legs in trade_fills.items():
        sym = trade_symbol.get(tid, "")
        if not sym:
            continue
        row = _sym(sym)
        rx = legs.get("risex")
        ax = legs.get("arcus")
        rx_st = str((rx or {}).get("status") or "")
        ax_st = str((ax or {}).get("status") or "")
        rx_qty = Decimal(str((rx or {}).get("filled_qty") or "0"))
        ax_qty = Decimal(str((ax or {}).get("filled_qty") or "0"))
        rx_req = Decimal(str((rx or {}).get("requested_qty") or "0"))
        ax_req = Decimal(str((ax or {}).get("requested_qty") or "0"))

        if rx_st == "UNKNOWN" or ax_st == "UNKNOWN":
            row["unknown"] += 1
        elif rx_qty > 0 and ax_qty > 0 and rx_qty >= rx_req and ax_qty >= ax_req:
            row["both_filled"] += 1
        elif rx_qty == 0 and ax_qty == 0:
            row["both_unfilled"] += 1
        elif (rx_qty > 0) != (ax_qty > 0):
            row["single_leg"] += 1
        else:
            row["partial_fill"] += 1

    symbols_out: dict[str, Any] = {}
    for sym, row in sorted(by_sym.items()):
        symbols_out[sym] = {
            **row,
            "recheck_blocked_reasons": dict(row["recheck_blocked_reasons"]),
            "net_pnl_usd": round(row["net_pnl_usd"], 4),
        }

    lat_out: dict[str, Any] = {}
    for stage, vals in sorted(latencies.items()):
        if not vals:
            continue
        item: dict[str, Any] = {
            "n": len(vals),
            "p50_ms": _percentile(vals, 0.50),
            "p95_ms": _percentile(vals, 0.95),
            "max_ms": round(max(vals), 2),
        }
        if len(vals) < 5:
            item["samples_ms"] = [round(v, 2) for v in vals]
        lat_out[stage] = item

    return {
        "session_ids": sorted(session_ids),
        "symbols": symbols_out,
        "latencies_ms": lat_out,
        "single_leg_events": single_leg_rows,
        "closed_trades": trade_rows,
        "total_net_pnl_usd": round(sum(float(t.get("net_usd") or 0.0) for t in trade_rows), 4),
    }


def format_markdown_report(summary: dict[str, Any]) -> str:
    lines = ["# RISEx–Arcus Open Window Report", ""]
    if summary.get("session_ids"):
        lines.append(f"Sessions: {', '.join(summary['session_ids'])}")
        lines.append("")

    lines.append("## Per-Symbol Summary")
    lines.append("")
    lines.append("| Symbol | Signals | Blocked | Submitted | Both Fill | Both Empty | Single Leg | Partial | Unknown | Closed | Net PnL ($) |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for sym, r in summary.get("symbols", {}).items():
        lines.append(
            f"| {sym} | {r['signals']} | {r['recheck_blocked']} | {r['submitted']} | "
            f"{r['both_filled']} | {r['both_unfilled']} | {r['single_leg']} | "
            f"{r['partial_fill']} | {r['unknown']} | {r['closed']} | {r['net_pnl_usd']:+.4f} |"
        )
    lines.append("")

    lines.append("## Stage Latencies (ms)")
    lines.append("")
    lines.append("| Stage | N | P50 | P95 | Max | Samples (if N < 5) |")
    lines.append("|---|---:|---:|---:|---:|---|")
    for stage, s in summary.get("latencies_ms", {}).items():
        samples = ", ".join(str(x) for x in s.get("samples_ms", []))
        lines.append(f"| {stage} | {s['n']} | {s['p50_ms']} | {s['p95_ms']} | {s['max_ms']} | {samples} |")
    lines.append("")
    lines.append(f"**Total Net PnL (after fees):** `${summary.get('total_net_pnl_usd', 0.0):+.4f}`")
    return "\n".join(lines) + "\n"


def load_jsonl(path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            rows.append(json.loads(line))
    return rows


def main() -> None:
    p = argparse.ArgumentParser(description="Generate P1-2 Open Window Report from JSONL telemetry")
    p.add_argument("files", nargs="+", type=Path, help="JSONL event file(s)")
    p.add_argument("--json", action="store_true", help="Output JSON instead of Markdown")
    args = p.parse_args()

    all_events: list[dict[str, Any]] = []
    for f in args.files:
        all_events.extend(load_jsonl(f))
    summary = summarize_events(all_events)
    if args.json:
        print(json.dumps(summary, indent=2))
    else:
        print(format_markdown_report(summary))


if __name__ == "__main__":
    main()
