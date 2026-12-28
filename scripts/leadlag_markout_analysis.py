#!/usr/bin/env python3
"""Offline latency-bucketed Markout analyzer for Binance -> Lighter Lead-Lag JSONL logs.

Matches the exact JSONL event schema emitted by `scripts/binance_lighter_leadlag.py` (7458e32):
  - `ev == "ioc_trigger"`: id, ts_ms, mode, symbol, side, jump_bps, edge_bps, bbo_px, lim_px,
    hit, status, filled_qty, fill_px, rtt_ms, detail
  - `ev == "mtm_settled"`: id, symbol, ts_ms, hit, mtm_1s, mtm_5s, mtm_10s, mtm_30s
  - `ev == "exit_fill"`: ts_ms, symbol, reason, exit_side, qty, entry_px, exit_px,
    gross_pnl_usd, fee_usd, pnl_usd, rtt_ms, detail
  - `ev == "exit_reconciled_flat"`: ts_ms, symbol, reason, detail

Hardened isolation guarantees:
  - Segments multi-file and multi-run streams by `(source_id, session_id, run_epoch)` so
    restarting `id=1` across runs never drops or cross-contaminates triggers/markouts.
  - Keys triggers strictly by `(session_key, run_epoch, mode, symbol, trig_id)` with ZERO
    cross-symbol fallback on `mtm_settled`.
  - Distinguishes `fee_provenance` (`exchange_reported` vs `estimated_from_config` vs `missing`)
    and never masks missing `pnl_usd` or missing `fee_usd` as `0.0`.
  - Applies `mode_filter` consistently across `ioc_trigger`, `exit_fill`, and `exit_reconciled_flat`.

Zero external dependencies (pure Python standard library).
"""
from __future__ import annotations

import argparse
import json
import math
import statistics
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable, Sequence

DEFAULT_BUCKET_EDGES_MS: tuple[float, ...] = (0.0, 100.0, 200.0, 350.0, 500.0, 1000.0)
HORIZONS: tuple[str, ...] = ("1s", "5s", "10s", "30s")


@dataclass
class TriggerRecord:
    session_key: str
    run_epoch: int
    trig_id: int
    ts_ms: int
    mode: str
    symbol: str
    side: str
    jump_bps: float
    edge_bps: float
    rtt_ms: float | None
    hit: bool
    status: str
    filled_qty: float
    fill_px: float
    mtm: dict[str, float] = field(default_factory=dict)
    mtm_settled_ts_ms: int | None = None


def _finite_float(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        f = float(val)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def _percentile(vals: Sequence[float], p: float) -> float | None:
    if not vals:
        return None
    s = sorted(vals)
    idx = min(len(s) - 1, max(0, int(math.ceil(p * len(s))) - 1))
    return round(s[idx], 3)


def _stats_summary(vals: Sequence[float]) -> dict[str, Any]:
    if not vals:
        return {"n": 0, "mean": None, "median": None}
    return {
        "n": len(vals),
        "mean": round(statistics.fmean(vals), 4),
        "median": round(statistics.median(vals), 4),
    }


def make_bucket_labels(edges_ms: Sequence[float]) -> list[tuple[str, float, float]]:
    ordered = sorted(float(e) for e in edges_ms)
    if not ordered or ordered[0] > 0.0:
        ordered = [0.0] + ordered
    buckets: list[tuple[str, float, float]] = []
    for i in range(len(ordered) - 1):
        lo, hi = ordered[i], ordered[i + 1]
        buckets.append((f"[{int(lo)},{int(hi)})ms", lo, hi))
    last = ordered[-1]
    buckets.append((f"[{int(last)},+inf)ms", last, math.inf))
    return buckets


def assign_latency_bucket(
    rtt_ms: float | None,
    buckets: Sequence[tuple[str, float, float]],
) -> str:
    if rtt_ms is None or not math.isfinite(rtt_ms) or rtt_ms < 0.0:
        return "missing_or_invalid"
    for label, lo, hi in buckets:
        if lo <= rtt_ms < hi:
            return label
    return buckets[-1][0]


def _summarize_group(
    records: Sequence[TriggerRecord],
    taker_fee_bps: float = 0.0,
) -> dict[str, Any]:
    rtts = [r.rtt_ms for r in records if r.rtt_ms is not None and r.rtt_ms >= 0.0]
    edges = [r.edge_bps for r in records if math.isfinite(r.edge_bps)]
    jumps = [abs(r.jump_bps) for r in records if math.isfinite(r.jump_bps)]
    settled = [r for r in records if r.mtm]
    unsettled_n = len(records) - len(settled)

    horizons_out: dict[str, Any] = {}
    for h in HORIZONS:
        vals = [r.mtm[h] for r in settled if h in r.mtm]
        st = _stats_summary(vals)
        if st["mean"] is not None and taker_fee_bps > 0.0:
            # Round-trip taker fee drag (2 * taker_fee_bps) for filled net markout reference
            st["net_mean_after_rt_fee_bps"] = round(st["mean"] - 2.0 * taker_fee_bps, 4)
        horizons_out[f"mtm_{h}_bps"] = st

    return {
        "n": len(records),
        "settled_n": len(settled),
        "unsettled_n": unsettled_n,
        "rtt_mean_ms": round(statistics.fmean(rtts), 3) if rtts else None,
        "rtt_p50_ms": _percentile(rtts, 0.50),
        "rtt_p95_ms": _percentile(rtts, 0.95),
        "edge_mean_bps": round(statistics.fmean(edges), 4) if edges else None,
        "abs_jump_mean_bps": round(statistics.fmean(jumps), 4) if jumps else None,
        **horizons_out,
    }


def _summarize_bucket_pair(
    records: Sequence[TriggerRecord],
    taker_fee_bps: float = 0.0,
) -> dict[str, Any]:
    filled = [r for r in records if r.hit]
    unfilled = [r for r in records if not r.hit]
    total = len(records)
    hit_rate_pct = round(100.0 * len(filled) / total, 2) if total else None

    filled_sum = _summarize_group(filled, taker_fee_bps=taker_fee_bps)
    unfilled_sum = _summarize_group(unfilled, taker_fee_bps=0.0)

    adverse_gap: dict[str, float | None] = {}
    for h in HORIZONS:
        fm = filled_sum[f"mtm_{h}_bps"]["mean"]
        um = unfilled_sum[f"mtm_{h}_bps"]["mean"]
        adverse_gap[f"hit_minus_miss_{h}_bps"] = (
            round(fm - um, 4) if (fm is not None and um is not None) else None
        )

    all_rtts = [r.rtt_ms for r in records if r.rtt_ms is not None and r.rtt_ms >= 0.0]
    return {
        "total_triggers": total,
        "filled_count": len(filled),
        "unfilled_count": len(unfilled),
        "hit_rate_pct": hit_rate_pct,
        "rtt_p50_ms": _percentile(all_rtts, 0.50),
        "rtt_p95_ms": _percentile(all_rtts, 0.95),
        "filled": filled_sum,
        "unfilled": unfilled_sum,
        "adverse_selection_gap": adverse_gap,
    }


def _classify_exit_fee_provenance(obj: dict[str, Any], fee: float | None) -> str:
    if fee is None:
        return "missing"
    raw = str(obj.get("fee_provenance") or obj.get("fee_source") or "").strip().lower()
    if raw in ("exchange_reported", "exchange", "actual"):
        return "exchange_reported"
    if raw in ("estimated_from_config", "estimated", "config"):
        return "estimated_from_config"
    # `binance_lighter_leadlag.py` computes `fee_usd` from configured `taker_fee_bps` unless
    # explicitly tagged as exchange-reported; never conflate estimated fee with exchange actual.
    return "estimated_from_config"


def analyze_streams(
    streams: Sequence[tuple[str, Iterable[str]]],
    *,
    bucket_edges_ms: Sequence[float] = DEFAULT_BUCKET_EDGES_MS,
    mode_filter: str | None = None,
    taker_fee_bps: float = 0.0,
) -> dict[str, Any]:
    """Analyze one or more named Lead-Lag JSONL streams with strict session/run/symbol isolation."""
    buckets = make_bucket_labels(bucket_edges_ms)
    # Keyed strictly by (session_key, run_epoch, mode, symbol, trig_id)
    triggers: dict[tuple[str, int, str, str, int], TriggerRecord] = {}
    orphan_mtm = 0
    cross_symbol_mtm_mismatches = 0
    ambiguous_mtm_events = 0
    malformed_lines = 0
    duplicate_triggers = 0
    detected_runs = 0

    exit_count = 0
    exit_reconciled_flat_count = 0
    exit_gross_sum = 0.0
    exit_reported_fee_sum = 0.0
    exit_exchange_reported_fee_sum = 0.0
    exit_estimated_fee_sum = 0.0
    exit_net_sum = 0.0
    exit_pnl_missing_count = 0
    exit_fee_missing_count = 0
    exit_fee_confirmed_zero_count = 0
    exit_fee_estimated_zero_count = 0
    exit_fee_reported_count = 0
    exit_fee_exchange_reported_count = 0
    exit_fee_estimated_count = 0
    exit_rtts: list[float] = []

    mode_norm = mode_filter.strip().upper() if mode_filter else None

    for source_name, lines in streams:
        current_epoch_by_session: dict[str, int] = defaultdict(int)
        seen_runs: set[tuple[str, int]] = set()
        # Index of triggers in each (session_key, run_epoch, trig_id) -> list of TriggerRecord
        epoch_id_index: dict[tuple[str, int, int], list[TriggerRecord]] = defaultdict(list)

        for raw_line in lines:
            s = raw_line.strip()
            if not s:
                continue
            try:
                obj = json.loads(s)
            except json.JSONDecodeError:
                malformed_lines += 1
                continue
            if not isinstance(obj, dict):
                malformed_lines += 1
                continue

            ev = obj.get("ev")
            explicit_sess = str(obj.get("session_id") or obj.get("run_id") or "").strip()
            session_key = f"{source_name}::{explicit_sess}" if explicit_sess else source_name

            if ev == "ioc_trigger":
                mode = str(obj.get("mode") or "UNKNOWN").upper()
                if mode_norm and mode != mode_norm:
                    continue
                trig_id = obj.get("id")
                if not isinstance(trig_id, int) or isinstance(trig_id, bool):
                    malformed_lines += 1
                    continue
                sym = str(obj.get("symbol") or "").upper()
                ts_ms = int(obj.get("ts_ms") or 0)
                cur_epoch = current_epoch_by_session[session_key]
                cur_key = (session_key, cur_epoch, mode, sym, trig_id)

                # Exact duplicate within current run epoch (same mode, symbol, id, and matching ts_ms)
                existing_same = triggers.get(cur_key)
                if existing_same is not None and existing_same.ts_ms == ts_ms:
                    duplicate_triggers += 1
                    continue

                # Automatic run rollover ONLY when an already-occupied trigger ID is reused with a
                # different timestamp (or an unannotated stream restarts at id=1 after id=1 already
                # appeared in the current epoch). Out-of-order events like id=2 followed by id=1
                # within the same session/run are preserved in the SAME epoch instead of splitting!
                id_already_used_in_epoch = bool(epoch_id_index.get((session_key, cur_epoch, trig_id)))
                if existing_same is not None or (not explicit_sess and trig_id == 1 and id_already_used_in_epoch):
                    cur_epoch += 1
                    current_epoch_by_session[session_key] = cur_epoch
                    cur_key = (session_key, cur_epoch, mode, sym, trig_id)

                if cur_key in triggers:
                    duplicate_triggers += 1
                    continue

                rec = TriggerRecord(
                    session_key=session_key,
                    run_epoch=cur_epoch,
                    trig_id=trig_id,
                    ts_ms=ts_ms,
                    mode=mode,
                    symbol=sym,
                    side=str(obj.get("side") or "").upper(),
                    jump_bps=_finite_float(obj.get("jump_bps")) or 0.0,
                    edge_bps=_finite_float(obj.get("edge_bps")) or 0.0,
                    rtt_ms=_finite_float(obj.get("rtt_ms")),
                    hit=bool(obj.get("hit")),
                    status=str(obj.get("status") or ""),
                    filled_qty=_finite_float(obj.get("filled_qty")) or 0.0,
                    fill_px=_finite_float(obj.get("fill_px")) or 0.0,
                )
                triggers[cur_key] = rec
                epoch_id_index[(session_key, cur_epoch, trig_id)].append(rec)
                if (session_key, cur_epoch) not in seen_runs:
                    seen_runs.add((session_key, cur_epoch))
                    detected_runs += 1

            elif ev == "mtm_settled":
                trig_id = obj.get("id")
                if not isinstance(trig_id, int) or isinstance(trig_id, bool):
                    malformed_lines += 1
                    continue
                sym = str(obj.get("symbol") or "").upper()
                mtm_mode_raw = obj.get("mode")
                mtm_mode = str(mtm_mode_raw).upper() if mtm_mode_raw else None
                if mode_norm and mtm_mode and mtm_mode != mode_norm:
                    continue

                cur_epoch = current_epoch_by_session[session_key]
                candidates = epoch_id_index.get((session_key, cur_epoch, trig_id), [])
                if not candidates:
                    orphan_mtm += 1
                    continue

                # Strict symbol matching: NEVER fall back to a different symbol!
                if sym:
                    sym_matches = [r for r in candidates if r.symbol == sym]
                    if not sym_matches:
                        orphan_mtm += 1
                        cross_symbol_mtm_mismatches += 1
                        continue
                else:
                    # Without symbol in `mtm_settled`, only match if unambiguous single trigger exists.
                    sym_matches = list(candidates)

                if mtm_mode:
                    sym_matches = [r for r in sym_matches if r.mode == mtm_mode]
                    if not sym_matches:
                        orphan_mtm += 1
                        continue

                if len(sym_matches) != 1:
                    ambiguous_mtm_events += 1
                    continue

                rec = sym_matches[0]
                if "hit" in obj and isinstance(obj["hit"], bool):
                    rec.hit = obj["hit"]
                for h in HORIZONS:
                    val = _finite_float(obj.get(f"mtm_{h}"))
                    if val is not None:
                        rec.mtm[h] = val
                rec.mtm_settled_ts_ms = int(obj.get("ts_ms") or 0) or None

            elif ev == "exit_fill":
                if mode_norm and str(obj.get("mode") or "LIVE").upper() != mode_norm:
                    continue
                exit_count += 1
                pnl = _finite_float(obj.get("pnl_usd"))
                gross = _finite_float(obj.get("gross_pnl_usd"))
                fee = _finite_float(obj.get("fee_usd"))
                prov = _classify_exit_fee_provenance(obj, fee)

                if fee is None:
                    exit_fee_missing_count += 1
                else:
                    if prov == "exchange_reported":
                        exit_fee_exchange_reported_count += 1
                        exit_exchange_reported_fee_sum += abs(fee)
                    else:
                        exit_fee_estimated_count += 1
                        exit_estimated_fee_sum += abs(fee)
                    if abs(fee) <= 1e-12:
                        if prov == "exchange_reported":
                            exit_fee_confirmed_zero_count += 1
                        else:
                            exit_fee_estimated_zero_count += 1
                    else:
                        exit_fee_reported_count += 1
                        exit_reported_fee_sum += abs(fee)

                if pnl is None:
                    exit_pnl_missing_count += 1
                    if gross is not None:
                        exit_gross_sum += gross
                else:
                    exit_gross_sum += gross if gross is not None else pnl
                    exit_net_sum += pnl

                rtt = _finite_float(obj.get("rtt_ms"))
                if rtt is not None and rtt >= 0.0:
                    exit_rtts.append(rtt)

            elif ev == "exit_reconciled_flat":
                if mode_norm and str(obj.get("mode") or "LIVE").upper() != mode_norm:
                    continue
                exit_reconciled_flat_count += 1

    all_records = list(triggers.values())

    by_bucket_lists: dict[str, list[TriggerRecord]] = {label: [] for label, _, _ in buckets}
    missing_bucket: list[TriggerRecord] = []
    by_symbol_lists: dict[str, list[TriggerRecord]] = defaultdict(list)

    for rec in all_records:
        b = assign_latency_bucket(rec.rtt_ms, buckets)
        if b == "missing_or_invalid":
            missing_bucket.append(rec)
        else:
            by_bucket_lists[b].append(rec)
        by_symbol_lists[rec.symbol].append(rec)

    latency_buckets: list[dict[str, Any]] = []
    for label, lo, hi in buckets:
        summary = _summarize_bucket_pair(by_bucket_lists[label], taker_fee_bps=taker_fee_bps)
        latency_buckets.append({
            "bucket": label,
            "min_ms": lo,
            "max_ms": None if math.isinf(hi) else hi,
            **summary,
        })
    if missing_bucket:
        latency_buckets.append({
            "bucket": "missing_or_invalid",
            "min_ms": None,
            "max_ms": None,
            **_summarize_bucket_pair(missing_bucket, taker_fee_bps=taker_fee_bps),
        })

    by_symbol = {
        sym: _summarize_bucket_pair(recs, taker_fee_bps=taker_fee_bps)
        for sym, recs in sorted(by_symbol_lists.items())
    }

    if exit_count == 0:
        fee_provenance_summary = "none"
    elif exit_fee_missing_count == exit_count:
        fee_provenance_summary = "missing"
    elif exit_fee_exchange_reported_count == exit_count:
        fee_provenance_summary = "exchange_reported"
    elif exit_fee_estimated_count == exit_count:
        fee_provenance_summary = "estimated_from_config"
    else:
        fee_provenance_summary = "mixed"

    exits_complete = exit_fee_missing_count == 0 and exit_pnl_missing_count == 0

    return {
        "meta": {
            "mode_filter": mode_norm,
            "taker_fee_bps": taker_fee_bps,
            "bucket_edges_ms": [float(e) for e in bucket_edges_ms],
            "detected_runs": detected_runs,
            "malformed_lines": malformed_lines,
            "duplicate_triggers": duplicate_triggers,
            "orphan_mtm_events": orphan_mtm,
            "cross_symbol_mtm_mismatches": cross_symbol_mtm_mismatches,
            "ambiguous_mtm_events": ambiguous_mtm_events,
        },
        "overall": _summarize_bucket_pair(all_records, taker_fee_bps=taker_fee_bps),
        "latency_buckets": latency_buckets,
        "by_symbol": by_symbol,
        "exits": {
            "exit_fill_count": exit_count,
            "exit_reconciled_flat_count": exit_reconciled_flat_count,
            "gross_pnl_usd": round(exit_gross_sum, 6),
            "reported_fee_usd": round(exit_reported_fee_sum, 6),
            "exchange_reported_fee_usd": round(exit_exchange_reported_fee_sum, 6),
            "estimated_fee_usd": round(exit_estimated_fee_sum, 6),
            "fee_provenance": fee_provenance_summary,
            "net_pnl_usd": round(exit_net_sum, 6) if exits_complete else None,
            "known_net_pnl_ex_missing_fees_usd": round(exit_net_sum, 6),
            "fees_complete": exit_fee_missing_count == 0,
            "pnl_missing_count": exit_pnl_missing_count,
            "fee_reported_count": exit_fee_reported_count,
            "fee_confirmed_zero_count": exit_fee_confirmed_zero_count,
            "fee_estimated_zero_count": exit_fee_estimated_zero_count,
            "fee_missing_count": exit_fee_missing_count,
            "fee_exchange_reported_count": exit_fee_exchange_reported_count,
            "fee_estimated_from_config_count": exit_fee_estimated_count,
            "exit_rtt_p50_ms": _percentile(exit_rtts, 0.50),
            "exit_rtt_p95_ms": _percentile(exit_rtts, 0.95),
        },
    }


def analyze_events(
    lines: Iterable[str],
    *,
    bucket_edges_ms: Sequence[float] = DEFAULT_BUCKET_EDGES_MS,
    mode_filter: str | None = None,
    taker_fee_bps: float = 0.0,
) -> dict[str, Any]:
    """Analyze a single Lead-Lag JSONL event stream into latency-bucketed filled vs unfilled markout stats."""
    return analyze_streams(
        [("stream", lines)],
        bucket_edges_ms=bucket_edges_ms,
        mode_filter=mode_filter,
        taker_fee_bps=taker_fee_bps,
    )


def _fmt_bps(val: float | None) -> str:
    return "-" if val is None else f"{val:+.2f}"


def format_markdown(report: dict[str, Any]) -> str:
    ov = report["overall"]
    ex = report["exits"]
    lines = [
        "# Lead-Lag Latency-Bucketed Markout Report",
        "",
        f"- Triggers: `{ov['total_triggers']}` | Filled: `{ov['filled_count']}` | Unfilled: `{ov['unfilled_count']}` | Hit Rate: `{ov['hit_rate_pct']}%`",
        f"- Overall RTT p50/p95: `{ov['rtt_p50_ms']}ms / {ov['rtt_p95_ms']}ms`",
        f"- Exits: `{ex['exit_fill_count']}` (reconciled_flat=`{ex['exit_reconciled_flat_count']}`) | Gross: `${ex['gross_pnl_usd']:+.4f}` | Fee: `${ex['reported_fee_usd']:.4f}` (provenance=`{ex['fee_provenance']}`, missing=`{ex['fee_missing_count']}`, zero=`{ex['fee_confirmed_zero_count']}`)",
        "",
        "## Latency Buckets (Filled vs Unfilled Markout in bps)",
        "",
        "| Bucket | N | Hit% | Fill N (Set) | Fill M1 | Fill M5 | Fill M10 | Fill M30 | Miss N (Set) | Miss M1 | Miss M5 | Miss M10 | Miss M30 | Gap M5 (Fill-Miss) |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for b in report["latency_buckets"]:
        f = b["filled"]
        u = b["unfilled"]
        gap = b["adverse_selection_gap"]
        hit_s = "-" if b["hit_rate_pct"] is None else f"{b['hit_rate_pct']:.1f}%"
        lines.append(
            f"| {b['bucket']} | {b['total_triggers']} | {hit_s} "
            f"| {f['n']} ({f['settled_n']}) | {_fmt_bps(f['mtm_1s_bps']['mean'])} | {_fmt_bps(f['mtm_5s_bps']['mean'])} | {_fmt_bps(f['mtm_10s_bps']['mean'])} | {_fmt_bps(f['mtm_30s_bps']['mean'])} "
            f"| {u['n']} ({u['settled_n']}) | {_fmt_bps(u['mtm_1s_bps']['mean'])} | {_fmt_bps(u['mtm_5s_bps']['mean'])} | {_fmt_bps(u['mtm_10s_bps']['mean'])} | {_fmt_bps(u['mtm_30s_bps']['mean'])} "
            f"| {_fmt_bps(gap['hit_minus_miss_5s_bps'])} |"
        )

    if report["by_symbol"]:
        lines.extend([
            "",
            "## By Symbol",
            "",
            "| Symbol | N | Hit% | RTT p50 | Fill M1 | Fill M5 | Miss M1 | Miss M5 | Gap M5 |",
            "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
        ])
        for sym, sb in report["by_symbol"].items():
            f = sb["filled"]
            u = sb["unfilled"]
            gap = sb["adverse_selection_gap"]
            hit_s = "-" if sb["hit_rate_pct"] is None else f"{sb['hit_rate_pct']:.1f}%"
            rtt_s = "-" if sb["rtt_p50_ms"] is None else f"{sb['rtt_p50_ms']:.1f}ms"
            lines.append(
                f"| {sym} | {sb['total_triggers']} | {hit_s} | {rtt_s} "
                f"| {_fmt_bps(f['mtm_1s_bps']['mean'])} | {_fmt_bps(f['mtm_5s_bps']['mean'])} "
                f"| {_fmt_bps(u['mtm_1s_bps']['mean'])} | {_fmt_bps(u['mtm_5s_bps']['mean'])} "
                f"| {_fmt_bps(gap['hit_minus_miss_5s_bps'])} |"
            )

    return "\n".join(lines) + "\n"


def load_file_streams(paths: Sequence[Path]) -> list[tuple[str, list[str]]]:
    return [(str(p), p.read_text(encoding="utf-8").splitlines()) for p in paths]


def load_files(paths: Sequence[Path]) -> list[str]:
    all_lines: list[str] = []
    for p in paths:
        all_lines.extend(p.read_text(encoding="utf-8").splitlines())
    return all_lines


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Offline Lead-Lag latency-bucketed Markout analyzer (filled vs unfilled)"
    )
    parser.add_argument("inputs", nargs="+", type=Path, help="Input JSONL log path(s)")
    parser.add_argument(
        "--buckets",
        default="0,100,200,350,500,1000",
        help="Comma-separated latency bucket edges in ms (default: 0,100,200,350,500,1000)",
    )
    parser.add_argument("--mode", default="", help="Optional mode filter (LIVE or SHADOW)")
    parser.add_argument("--taker-fee-bps", type=float, default=0.0, help="One-way taker fee bps")
    parser.add_argument("--format", choices=("markdown", "json"), default="markdown")
    parser.add_argument("--out", type=Path, default=None, help="Optional output file path")
    args = parser.parse_args()

    edges = [float(x.strip()) for x in args.buckets.split(",") if x.strip()]
    report = analyze_streams(
        load_file_streams(args.inputs),
        bucket_edges_ms=edges,
        mode_filter=args.mode or None,
        taker_fee_bps=args.taker_fee_bps,
    )
    rendered = (
        json.dumps(report, indent=2, ensure_ascii=False) + "\n"
        if args.format == "json"
        else format_markdown(report)
    )
    if args.out is not None:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(rendered, encoding="utf-8")
    else:
        print(rendered, end="")


if __name__ == "__main__":
    main()
