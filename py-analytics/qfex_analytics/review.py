"""Post-trade review & quantitative attribution engine for QFEX RWA MM."""

from __future__ import annotations

from collections import Counter, defaultdict
import math
from typing import Any, Dict, List, Optional

from .loader import TradingDataset, to_float, to_int
from .organizer import SESSION_ORDER, classify_session_bucket, fmt_date_utc, fmt_ts_utc

HORIZONS = (1, 5, 30, 60)


def _weighted_markout(rows: List[Dict[str, Any]], use_lighter: bool = False) -> Dict[str, Any]:
    usd_key = "lighter_markout_usd" if use_lighter else "markout_usd"
    total_usd = 0.0
    total_notional = 0.0
    count = 0
    for r in rows:
        u = to_float(r.get(usd_key))
        px = to_float(r.get("fill_price"), 0.0) or 0.0
        qty = abs(to_float(r.get("qty"), 0.0) or 0.0)
        if u is None or px <= 0.0 or qty <= 0.0:
            continue
        total_usd += u
        total_notional += px * qty
        count += 1
    bps = (total_usd / total_notional * 10_000.0) if total_notional > 0 else None
    return {"count": count, "usd": total_usd, "notional_usd": total_notional, "bps": bps}


def _weighted_spread_capture(rows: List[Dict[str, Any]]) -> tuple[float, float, float]:
    """Return (spread_capture_usd, attributed_notional_usd, spread_capture_bps),
    excluding fills without a valid mid_at_fill / spread_capture_usd (e.g. from_snapshot=1) from the bps denominator."""
    sc_usd = 0.0
    sc_notional = 0.0
    for f in rows:
        sc = to_float(f.get("spread_capture_usd"))
        if sc is None:
            continue
        sc_usd += sc
        sc_notional += abs(to_float(f.get("notional_usd"), 0.0) or 0.0)
    sc_bps = (sc_usd / sc_notional * 10_000.0) if sc_notional > 0 else 0.0
    return sc_usd, sc_notional, sc_bps


def _last_summary_per_session(snaps: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Take the latest summary snapshot per session_id so per-process counters can be summed across restarts."""
    by_sess: Dict[str, Dict[str, Any]] = {}
    for s in snaps:
        sid = str(s.get("session_id") or "legacy")
        summary = s.get("summary")
        if isinstance(summary, dict) and summary:
            by_sess[sid] = summary
    return list(by_sess.values())


def _merge_session_lifecycles(session_summaries: List[Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    merged: Dict[str, Dict[str, Any]] = {}
    int_keys = (
        "sent",
        "terminal",
        "unconfirmed",
        "filled_orders",
        "fills",
        "cancel_pending_fills",
        "unknown_age_fills",
        "cancel_requests",
        "cancel_retries",
        "cancel_under_100ms",
    )
    for summ in session_summaries:
        ol = summ.get("order_lifecycle")
        if not isinstance(ol, dict):
            continue
        for sym, st in ol.items():
            if not isinstance(st, dict):
                continue
            acc = merged.setdefault(
                sym,
                {
                    **{k: 0 for k in int_keys},
                    "cancel_reasons": {},
                    "terminal_status": {},
                },
            )
            for k in int_keys:
                acc[k] += int(st.get(k) or 0)
            for r, c in (st.get("cancel_reasons") or {}).items():
                acc["cancel_reasons"][str(r)] = acc["cancel_reasons"].get(str(r), 0) + int(c)
            for ts_k, c in (st.get("terminal_status") or {}).items():
                acc["terminal_status"][str(ts_k)] = acc["terminal_status"].get(str(ts_k), 0) + int(c)
    return merged


def compute_review(ds: TradingDataset) -> Dict[str, Any]:
    fills = ds.fills
    markouts = ds.markouts
    snaps = ds.account_snapshots

    all_ts = [
        ts
        for ts in (
            [to_int(x.get("ts_ms")) for x in fills]
            + [to_int(x.get("ts_ms")) for x in markouts]
            + [to_int(x.get("ts_ms")) for x in snaps]
            + [to_int(x.get("created_ms")) for x in ds.orders]
        )
        if ts and ts > 0
    ]
    start_ts_ms = min(all_ts) if all_ts else None
    end_ts_ms = max(all_ts) if all_ts else None
    duration_hours = ((end_ts_ms - start_ts_ms) / 3_600_000.0) if (start_ts_ms and end_ts_ms and end_ts_ms >= start_ts_ms) else 0.0

    # Equity curve, drawdown, and latest snapshot stats
    eq_points: List[Dict[str, Any]] = []
    peak: Optional[float] = None
    max_dd_usd = 0.0
    max_dd_pct = 0.0
    for s in snaps:
        eq = to_float(s.get("equity_usd"))
        if eq is None:
            continue
        if peak is None or eq > peak:
            peak = eq
        dd = peak - eq
        dd_pct = (dd / peak * 100.0) if peak > 0 else 0.0
        max_dd_usd = max(max_dd_usd, dd)
        max_dd_pct = max(max_dd_pct, dd_pct)
        eq_points.append({
            "ts_ms": to_int(s.get("ts_ms"), 0),
            "ts_utc": fmt_ts_utc(to_int(s.get("ts_ms"))),
            "equity_usd": eq,
            "drawdown_usd": dd,
        })

    start_eq = eq_points[0]["equity_usd"] if eq_points else None
    end_eq = eq_points[-1]["equity_usd"] if eq_points else None
    eq_delta = (end_eq - start_eq) if (start_eq is not None and end_eq is not None) else None

    # Simple snapshot-to-snapshot return ratio (informational Sharpe-like indicator)
    snap_sharpe: Optional[float] = None
    if len(eq_points) >= 3:
        rets = []
        for i in range(1, len(eq_points)):
            p0 = eq_points[i - 1]["equity_usd"]
            p1 = eq_points[i]["equity_usd"]
            if p0 > 0:
                rets.append((p1 - p0) / p0)
        if len(rets) >= 2:
            mean_r = sum(rets) / len(rets)
            var_r = sum((r - mean_r) ** 2 for r in rets) / (len(rets) - 1)
            if var_r > 0:
                snap_sharpe = mean_r / math.sqrt(var_r)

    last_summary = snaps[-1].get("summary", {}) if snaps else {}
    last_snap = snaps[-1] if snaps else {}
    session_summaries = _last_summary_per_session(snaps)

    # Fill & Spread Capture metrics
    volume_usd = sum(to_float(f.get("notional_usd"), 0.0) or 0.0 for f in fills)
    fees_usd = sum(to_float(f.get("fee_usd"), 0.0) or 0.0 for f in fills)
    sc_usd, _sc_notional, sc_bps = _weighted_spread_capture(fills)
    maker_fills = sum(1 for f in fills if str(f.get("role", "")).upper() == "MAKER")
    taker_fills = len(fills) - maker_fills
    maker_ratio_pct = (maker_fills / len(fills) * 100.0) if fills else 0.0

    # Overall markouts by horizon
    mo_by_h: Dict[int, List[Dict[str, Any]]] = defaultdict(list)
    for m in markouts:
        h = to_int(m.get("horizon_secs"), 0) or 0
        mo_by_h[h].append(m)

    markout_overall = {
        h: {
            **(_weighted_markout(mo_by_h.get(h, []), use_lighter=False)),
            "lighter": _weighted_markout(mo_by_h.get(h, []), use_lighter=True),
        }
        for h in HORIZONS
    }

    # Per-symbol breakdown
    fills_by_sym: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for f in fills:
        fills_by_sym[str(f.get("symbol") or "UNKNOWN")].append(f)
    mo_by_sym_h: Dict[str, Dict[int, List[Dict[str, Any]]]] = defaultdict(lambda: defaultdict(list))
    for m in markouts:
        mo_by_sym_h[str(m.get("symbol") or "UNKNOWN")][to_int(m.get("horizon_secs"), 0) or 0].append(m)

    all_symbols = sorted(set(fills_by_sym.keys()) | set(mo_by_sym_h.keys()))
    by_symbol: List[Dict[str, Any]] = []
    for sym in all_symbols:
        sf = fills_by_sym.get(sym, [])
        s_vol = sum(to_float(x.get("notional_usd"), 0.0) or 0.0 for x in sf)
        s_sc, _, s_sc_bps = _weighted_spread_capture(sf)
        s_fee = sum(to_float(x.get("fee_usd"), 0.0) or 0.0 for x in sf)
        s_buy_vol = sum(to_float(x.get("notional_usd"), 0.0) or 0.0 for x in sf if str(x.get("side", "")).upper() == "BUY")
        s_sell_vol = s_vol - s_buy_vol
        by_symbol.append({
            "symbol": sym,
            "fills": len(sf),
            "volume_usd": s_vol,
            "buy_volume_usd": s_buy_vol,
            "sell_volume_usd": s_sell_vol,
            "fees_usd": s_fee,
            "spread_capture_usd": s_sc,
            "spread_capture_bps": s_sc_bps,
            "markout": {
                h: _weighted_markout(mo_by_sym_h[sym].get(h, []), use_lighter=False)
                for h in HORIZONS
            },
            "lighter_markout": {
                h: _weighted_markout(mo_by_sym_h[sym].get(h, []), use_lighter=True)
                for h in HORIZONS
            },
        })

    # US RTH 6-Session breakdown
    trade_to_session: Dict[str, str] = {}
    fills_by_sess: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for f in fills:
        bucket = classify_session_bucket(to_int(f.get("ts_ms")))
        fills_by_sess[bucket].append(f)
        if f.get("trade_id"):
            trade_to_session[str(f["trade_id"])] = bucket

    mo_by_sess_h: Dict[str, Dict[int, List[Dict[str, Any]]]] = defaultdict(lambda: defaultdict(list))
    for m in markouts:
        tid = str(m.get("trade_id") or "")
        bucket = trade_to_session.get(tid) or classify_session_bucket(to_int(m.get("ts_ms")))
        mo_by_sess_h[bucket][to_int(m.get("horizon_secs"), 0) or 0].append(m)

    by_session: List[Dict[str, Any]] = []
    for bucket in SESSION_ORDER:
        sf = fills_by_sess.get(bucket, [])
        if not sf:
            continue
        vol = sum(to_float(x.get("notional_usd"), 0.0) or 0.0 for x in sf)
        sc, _, sess_sc_bps = _weighted_spread_capture(sf)
        by_session.append({
            "session": bucket,
            "fills": len(sf),
            "volume_usd": vol,
            "spread_capture_usd": sc,
            "spread_capture_bps": sess_sc_bps,
            "markout_5s": _weighted_markout(mo_by_sess_h[bucket].get(5, [])),
            "markout_30s": _weighted_markout(mo_by_sess_h[bucket].get(30, [])),
        })

    # Microstructure attribution: position_effect & age_bucket
    def _group_markout(field: str, order: List[str]) -> List[Dict[str, Any]]:
        f_grp: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
        m_grp: Dict[str, Dict[int, List[Dict[str, Any]]]] = defaultdict(lambda: defaultdict(list))
        for f in fills:
            f_grp[str(f.get(field) or "unknown")].append(f)
        for m in markouts:
            m_grp[str(m.get(field) or "unknown")][to_int(m.get("horizon_secs"), 0) or 0].append(m)
        keys = [k for k in order if k in f_grp or k in m_grp] + sorted(
            (set(f_grp.keys()) | set(m_grp.keys())) - set(order)
        )
        rows = []
        for k in keys:
            sf = f_grp.get(k, [])
            vol = sum(to_float(x.get("notional_usd"), 0.0) or 0.0 for x in sf)
            _, _, grp_sc_bps = _weighted_spread_capture(sf)
            rows.append({
                "bucket": k,
                "fills": len(sf),
                "volume_usd": vol,
                "spread_capture_bps": grp_sc_bps,
                "markout": {h: _weighted_markout(m_grp[k].get(h, [])) for h in HORIZONS},
            })
        return rows

    by_position_effect = _group_markout("position_effect", ["open", "reduce", "flip", "unknown"])
    by_age_bucket = _group_markout("age_bucket", ["lt100ms", "100_499ms", "500_1999ms", "ge2000ms", "unknown"])

    # Order lifecycle & execution quality (SQLite orders + summary telemetry)
    order_status_counts = Counter(str(o.get("status") or "UNKNOWN") for o in ds.orders)
    cancel_reason_counts = Counter(
        str(o.get("last_reason"))
        for o in ds.orders
        if str(o.get("status") or "").upper() in ("CANCELLED", "PENDING_CANCEL") and o.get("last_reason")
    )
    summary_lifecycle = _merge_session_lifecycles(session_summaries)
    if not cancel_reason_counts and summary_lifecycle:
        for sym_stat in summary_lifecycle.values():
            if isinstance(sym_stat, dict):
                for r, c in (sym_stat.get("cancel_reasons") or {}).items():
                    cancel_reason_counts[str(r)] += int(c)

    orders_total = len(ds.orders) or sum(
        int(v.get("sent") or 0) for v in summary_lifecycle.values() if isinstance(v, dict)
    )
    filled_orders = order_status_counts.get("FILLED", 0) or sum(
        int(v.get("filled_orders") or 0) for v in summary_lifecycle.values() if isinstance(v, dict)
    )
    order_fill_rate_pct = (filled_orders / orders_total * 100.0) if orders_total > 0 else 0.0

    # Fast-anchor defense & risk events (summed across sessions so restarts never drop counters)
    def _sum_counter(key: str) -> int:
        if session_summaries:
            return sum(int(s.get(key) or 0) for s in session_summaries)
        return int(last_summary.get(key) or 0)

    lv = _sum_counter("lighter_valid_ticks")
    li = _sum_counter("lighter_invalid_ticks")
    lighter_valid_pct = (lv / (lv + li) * 100.0) if (lv + li) > 0 else 0.0
    risk_by_type = Counter(str(r.get("event_type") or "unknown") for r in ds.risk_events)
    risk_by_reason = Counter(str(r.get("reason") or "unknown") for r in ds.risk_events)

    return {
        "overview": {
            "report_date": fmt_date_utc(end_ts_ms),
            "sessions_count": len(ds.sessions) or (1 if all_ts else 0),
            "start_ts_ms": start_ts_ms,
            "end_ts_ms": end_ts_ms,
            "start_utc": fmt_ts_utc(start_ts_ms),
            "end_utc": fmt_ts_utc(end_ts_ms),
            "duration_hours": duration_hours,
            "start_equity_usd": start_eq,
            "end_equity_usd": end_eq,
            "equity_delta_usd": eq_delta,
            "realised_pnl_usd": to_float(last_snap.get("realised_pnl_usd")),
            "unrealised_pnl_usd": to_float(last_snap.get("unrealised_pnl_usd")),
            "net_funding_usd": to_float(last_snap.get("net_funding_usd")),
            "max_drawdown_usd": max_dd_usd,
            "max_drawdown_pct": max_dd_pct,
            "snapshot_sharpe": snap_sharpe,
            "fills_count": len(fills),
            "maker_fills": maker_fills,
            "taker_fills": taker_fills,
            "maker_ratio_pct": maker_ratio_pct,
            "volume_usd": volume_usd,
            "fees_usd": fees_usd,
            "spread_capture_usd": sc_usd,
            "spread_capture_bps": sc_bps,
            "latest_positions": last_snap.get("positions") or last_summary.get("positions") or {},
        },
        "equity_curve": eq_points,
        "markout_overall": markout_overall,
        "by_symbol": by_symbol,
        "by_session": by_session,
        "by_position_effect": by_position_effect,
        "by_age_bucket": by_age_bucket,
        "order_lifecycle": {
            "orders_total": orders_total,
            "filled_orders": filled_orders,
            "order_fill_rate_pct": order_fill_rate_pct,
            "status_counts": dict(order_status_counts),
            "cancel_reasons": dict(cancel_reason_counts.most_common(12)),
            "per_symbol_summary": summary_lifecycle,
            "rtt": last_summary.get("rtt") or {},
        },
        "defense_and_risk": {
            "lighter_valid_ticks": lv,
            "lighter_invalid_ticks": li,
            "lighter_valid_pct": lighter_valid_pct,
            "lighter_offline_halts": _sum_counter("lighter_offline_halts"),
            "lighter_jump_cancels": _sum_counter("lighter_jump_cancels"),
            "basis_defends": _sum_counter("basis_defends"),
            "reduce_only_resyncs": _sum_counter("reduce_only_resyncs"),
            "reject_alo_cross": _sum_counter("reject_alo_cross"),
            "reject_reduce_only": _sum_counter("reject_reduce_only"),
            "reject_other": _sum_counter("reject_other"),
            "risk_events_total": len(ds.risk_events),
            "risk_events_by_type": dict(risk_by_type),
            "risk_events_by_reason": dict(risk_by_reason.most_common(10)),
            "position_audit": last_summary.get("position_audit") or {},
            "market_halts": last_summary.get("market_halts") or {},
        },
    }
