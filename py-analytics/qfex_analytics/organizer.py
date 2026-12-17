"""Data organization & ETL: normalize, enrich with US Eastern session buckets, export CSV/Parquet, and upsert daily summaries."""

from __future__ import annotations

import csv
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from .loader import TradingDataset, to_float, to_int

SESSION_ORDER = [
    "US Open Hr (09:30-10:30 ET)",
    "US Core (10:30-15:00 ET)",
    "US Close (15:00-16:00 ET)",
    "US After-hrs (16:00-20:00 ET)",
    "Overnight/Asia-EU",
    "Weekend Closed",
]

DAILY_SUMMARY_COLS = [
    "report_date",
    "sessions",
    "orders_total",
    "fills_count",
    "maker_ratio_pct",
    "volume_usd",
    "fees_usd",
    "spread_capture_usd",
    "spread_capture_bps",
    "markout_1s_bps",
    "markout_5s_bps",
    "markout_30s_bps",
    "markout_60s_bps",
    "start_equity_usd",
    "end_equity_usd",
    "equity_delta_usd",
    "max_drawdown_usd",
    "risk_events_count",
]


def is_us_eastern_dst(dt_utc: datetime) -> bool:
    """2007+ US DST: 2nd Sunday of March 07:00 UTC to 1st Sunday of November 06:00 UTC."""
    u = dt_utc.astimezone(timezone.utc)
    year = u.year
    mar1 = datetime(year, 3, 1, tzinfo=timezone.utc)
    first_sun_mar = 1 + (6 - mar1.weekday()) % 7
    dst_start = datetime(year, 3, first_sun_mar + 7, 7, 0, 0, tzinfo=timezone.utc)

    nov1 = datetime(year, 11, 1, tzinfo=timezone.utc)
    first_sun_nov = 1 + (6 - nov1.weekday()) % 7
    dst_end = datetime(year, 11, first_sun_nov, 6, 0, 0, tzinfo=timezone.utc)
    return dst_start <= u < dst_end


def to_us_eastern(dt_utc: datetime) -> datetime:
    u = dt_utc.astimezone(timezone.utc)
    offset = -4 if is_us_eastern_dst(u) else -5
    return u.astimezone(timezone(timedelta(hours=offset)))


def classify_session_bucket(ts_ms: Optional[int]) -> str:
    if not ts_ms:
        return "Overnight/Asia-EU"
    dt_utc = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc)
    et = to_us_eastern(dt_utc)
    wd = et.weekday()  # Mon=0 .. Sun=6
    mins = et.hour * 60 + et.minute

    if wd == 5 or (wd == 4 and mins >= 20 * 60) or (wd == 6 and mins < 18 * 60):
        return "Weekend Closed"
    if 0 <= wd <= 4:
        if 9 * 60 + 30 <= mins < 10 * 60 + 30:
            return "US Open Hr (09:30-10:30 ET)"
        if 10 * 60 + 30 <= mins < 15 * 60:
            return "US Core (10:30-15:00 ET)"
        if 15 * 60 <= mins < 16 * 60:
            return "US Close (15:00-16:00 ET)"
        if 16 * 60 <= mins < 20 * 60:
            return "US After-hrs (16:00-20:00 ET)"
    return "Overnight/Asia-EU"


def fmt_ts_utc(ts_ms: Optional[int]) -> str:
    if not ts_ms:
        return ""
    return datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def fmt_date_utc(ts_ms: Optional[int]) -> str:
    if not ts_ms:
        return "unknown"
    return datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")


def _write_csv(path: Path, fieldnames: List[str], rows: List[Dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fieldnames, extrasaction="ignore")
        w.writeheader()
        for r in rows:
            w.writerow({k: "" if r.get(k) is None else r.get(k) for k in fieldnames})


def upsert_daily_summary_csv(csv_path: Path, row: Dict[str, Any]) -> None:
    existing: Dict[str, Dict[str, str]] = {}
    if csv_path.exists():
        with csv_path.open("r", encoding="utf-8", newline="") as fh:
            for r in csv.DictReader(fh):
                d = (r.get("report_date") or "").strip()
                if d:
                    existing[d] = {c: str(r.get(c, "")) for c in DAILY_SUMMARY_COLS}
    report_date = str(row["report_date"]).strip()
    existing[report_date] = {
        c: "" if row.get(c) is None else str(row.get(c)) for c in DAILY_SUMMARY_COLS
    }
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = csv_path.with_suffix(".csv.tmp")
    with tmp.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=DAILY_SUMMARY_COLS)
        w.writeheader()
        for d in sorted(existing.keys()):
            w.writerow(existing[d])
    tmp.replace(csv_path)


def _try_write_parquet(parquet_path: Path, rows: List[Dict[str, Any]]) -> bool:
    if not rows:
        return False
    try:
        import pyarrow as pa  # type: ignore
        import pyarrow.parquet as pq  # type: ignore
    except ImportError:
        return False
    table = pa.Table.from_pylist(rows)
    parquet_path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, parquet_path)
    return True


def organize_dataset(
    ds: TradingDataset,
    out_dir: Path,
    metrics: Optional[Dict[str, Any]] = None,
    export_parquet: bool = False,
) -> Dict[str, Path]:
    """Clean, enrich, and materialize structured CSV (and optional Parquet) datasets."""
    org_dir = out_dir / "organized"
    org_dir.mkdir(parents=True, exist_ok=True)
    written: Dict[str, Path] = {}

    # 1. Orders
    order_rows = []
    for o in ds.orders:
        row = dict(o)
        row["created_utc"] = fmt_ts_utc(to_int(o.get("created_ms")))
        row["updated_utc"] = fmt_ts_utc(to_int(o.get("updated_ms")))
        order_rows.append(row)
    order_cols = [
        "session_id", "client_order_id", "order_id", "symbol", "side", "order_type",
        "price", "qty", "filled_qty", "reduce_only", "status", "created_ms",
        "created_utc", "updated_ms", "updated_utc", "last_reason",
    ]
    p_orders = org_dir / "orders.csv"
    _write_csv(p_orders, order_cols, order_rows)
    written["orders_csv"] = p_orders

    # 2. Fills (enriched with UTC/date/session_bucket)
    fill_rows = []
    for f in ds.fills:
        ts = to_int(f.get("ts_ms"))
        row = dict(f)
        row["ts_utc"] = fmt_ts_utc(ts)
        row["date_utc"] = fmt_date_utc(ts)
        row["session_bucket"] = classify_session_bucket(ts)
        fill_rows.append(row)
    fill_cols = [
        "trade_id", "session_id", "ts_ms", "ts_utc", "date_utc", "session_bucket",
        "order_id", "client_order_id", "symbol", "side", "role", "reduce_only",
        "price", "qty", "notional_usd", "fee_usd", "mid_at_fill", "lighter_mid_at_fill",
        "spread_capture_bps", "spread_capture_usd", "position_effect",
        "inventory_before", "inventory_after", "holding_secs", "order_age_ms",
        "age_bucket", "cancel_pending", "from_snapshot", "qfex_spread_bps",
        "qfex_age_ms", "lighter_spread_bps", "lighter_age_ms", "basis_bps",
        "basis_ema_bps", "lighter_ret_50ms_bps", "lighter_ret_150ms_bps",
        "lighter_ret_500ms_bps",
    ]
    p_fills = org_dir / "fills.csv"
    _write_csv(p_fills, fill_cols, fill_rows)
    written["fills_csv"] = p_fills

    # 3. Markouts
    mo_rows = []
    for m in ds.markouts:
        ts = to_int(m.get("ts_ms"))
        row = dict(m)
        row["ts_utc"] = fmt_ts_utc(ts)
        mo_rows.append(row)
    mo_cols = [
        "trade_id", "horizon_secs", "session_id", "ts_ms", "ts_utc", "symbol", "side",
        "fill_price", "qty", "ref_mid", "markout_bps", "markout_usd", "lighter_mid",
        "lighter_markout_bps", "lighter_markout_usd", "position_effect", "age_bucket", "delay_ms",
    ]
    p_mo = org_dir / "markouts.csv"
    _write_csv(p_mo, mo_cols, mo_rows)
    written["markouts_csv"] = p_mo

    # 4. Risk events
    risk_rows = []
    for r in ds.risk_events:
        row = dict(r)
        row["ts_utc"] = fmt_ts_utc(to_int(r.get("ts_ms")))
        risk_rows.append(row)
    risk_cols = ["session_id", "ts_ms", "ts_utc", "event_type", "symbol", "severity", "reason", "details_json"]
    p_risk = org_dir / "risk_events.csv"
    _write_csv(p_risk, risk_cols, risk_rows)
    written["risk_events_csv"] = p_risk

    # 5. Equity curve with running peak & drawdown
    eq_rows = []
    peak: Optional[float] = None
    for s in ds.account_snapshots:
        eq = to_float(s.get("equity_usd"))
        if eq is None:
            continue
        if peak is None or eq > peak:
            peak = eq
        dd = peak - eq
        dd_pct = (dd / peak * 100.0) if peak > 0 else 0.0
        ts = to_int(s.get("ts_ms"))
        eq_rows.append({
            "session_id": s.get("session_id"),
            "ts_ms": ts,
            "ts_utc": fmt_ts_utc(ts),
            "equity_usd": f"{eq:.6f}",
            "realised_pnl_usd": s.get("realised_pnl_usd"),
            "unrealised_pnl_usd": s.get("unrealised_pnl_usd"),
            "net_funding_usd": s.get("net_funding_usd"),
            "peak_equity_usd": f"{peak:.6f}",
            "drawdown_usd": f"{dd:.6f}",
            "drawdown_pct": f"{dd_pct:.4f}",
        })
    eq_cols = [
        "session_id", "ts_ms", "ts_utc", "equity_usd", "realised_pnl_usd",
        "unrealised_pnl_usd", "net_funding_usd", "peak_equity_usd", "drawdown_usd", "drawdown_pct",
    ]
    p_eq = org_dir / "equity_curve.csv"
    _write_csv(p_eq, eq_cols, eq_rows)
    written["equity_curve_csv"] = p_eq

    # 6. Idempotent daily summary upsert (scoped per UTC date so multi-day datasets never mix days!)
    if metrics:
        p_daily = org_dir / "daily_summary.csv"
        all_dates = sorted({
            d for d in (
                [fmt_date_utc(f.get("ts_ms")) for f in ds.fills]
                + [fmt_date_utc(a.get("ts_ms")) for a in ds.account_snapshots]
                + [fmt_date_utc(o.get("ts_ms")) for o in ds.orders]
            ) if d
        })
        if len(all_dates) <= 1:
            ov = metrics["overview"]
            mo = metrics["markout_overall"]
            report_date = ov.get("report_date") or fmt_date_utc(ov.get("end_ts_ms"))
            upsert_daily_summary_csv(p_daily, {
                "report_date": report_date,
                "sessions": len(ds.sessions) or 1,
                "orders_total": metrics["order_lifecycle"]["orders_total"],
                "fills_count": ov["fills_count"],
                "maker_ratio_pct": f"{ov['maker_ratio_pct']:.2f}",
                "volume_usd": f"{ov['volume_usd']:.4f}",
                "fees_usd": f"{ov['fees_usd']:.6f}",
                "spread_capture_usd": f"{ov['spread_capture_usd']:.6f}",
                "spread_capture_bps": f"{ov['spread_capture_bps']:.3f}",
                "markout_1s_bps": "" if mo.get(1, {}).get("bps") is None else f"{mo[1]['bps']:.3f}",
                "markout_5s_bps": "" if mo.get(5, {}).get("bps") is None else f"{mo[5]['bps']:.3f}",
                "markout_30s_bps": "" if mo.get(30, {}).get("bps") is None else f"{mo[30]['bps']:.3f}",
                "markout_60s_bps": "" if mo.get(60, {}).get("bps") is None else f"{mo[60]['bps']:.3f}",
                "start_equity_usd": "" if ov["start_equity_usd"] is None else f"{ov['start_equity_usd']:.4f}",
                "end_equity_usd": "" if ov["end_equity_usd"] is None else f"{ov['end_equity_usd']:.4f}",
                "equity_delta_usd": "" if ov["equity_delta_usd"] is None else f"{ov['equity_delta_usd']:.4f}",
                "max_drawdown_usd": f"{ov['max_drawdown_usd']:.4f}",
                "risk_events_count": len(ds.risk_events),
            })
        else:
            from .review import compute_review

            ds_cls = type(ds)
            for day in all_dates:
                day_fills = [f for f in ds.fills if fmt_date_utc(f.get("ts_ms")) == day]
                day_trade_ids = {f.get("trade_id") for f in day_fills}
                day_ds = ds_cls(
                    sessions=[s for s in ds.sessions if fmt_date_utc(s.get("started_ms")) == day],
                    orders=[o for o in ds.orders if fmt_date_utc(o.get("ts_ms")) == day],
                    fills=day_fills,
                    markouts=[m for m in ds.markouts if m.get("trade_id") in day_trade_ids],
                    risk_events=[r for r in ds.risk_events if fmt_date_utc(r.get("ts_ms")) == day],
                    account_snapshots=[a for a in ds.account_snapshots if fmt_date_utc(a.get("ts_ms")) == day],
                )
                day_m = compute_review(day_ds)
                ov = day_m["overview"]
                mo = day_m["markout_overall"]
                upsert_daily_summary_csv(p_daily, {
                    "report_date": day,
                    "sessions": len(day_ds.sessions) or 1,
                    "orders_total": day_m["order_lifecycle"]["orders_total"],
                    "fills_count": ov["fills_count"],
                    "maker_ratio_pct": f"{ov['maker_ratio_pct']:.2f}",
                    "volume_usd": f"{ov['volume_usd']:.4f}",
                    "fees_usd": f"{ov['fees_usd']:.6f}",
                    "spread_capture_usd": f"{ov['spread_capture_usd']:.6f}",
                    "spread_capture_bps": f"{ov['spread_capture_bps']:.3f}",
                    "markout_1s_bps": "" if mo.get(1, {}).get("bps") is None else f"{mo[1]['bps']:.3f}",
                    "markout_5s_bps": "" if mo.get(5, {}).get("bps") is None else f"{mo[5]['bps']:.3f}",
                    "markout_30s_bps": "" if mo.get(30, {}).get("bps") is None else f"{mo[30]['bps']:.3f}",
                    "markout_60s_bps": "" if mo.get(60, {}).get("bps") is None else f"{mo[60]['bps']:.3f}",
                    "start_equity_usd": "" if ov["start_equity_usd"] is None else f"{ov['start_equity_usd']:.4f}",
                    "end_equity_usd": "" if ov["end_equity_usd"] is None else f"{ov['end_equity_usd']:.4f}",
                    "equity_delta_usd": "" if ov["equity_delta_usd"] is None else f"{ov['equity_delta_usd']:.4f}",
                    "max_drawdown_usd": f"{ov['max_drawdown_usd']:.4f}",
                    "risk_events_count": len(day_ds.risk_events),
                })
        written["daily_summary_csv"] = p_daily

    if export_parquet:
        if _try_write_parquet(org_dir / "fills.parquet", fill_rows):
            written["fills_parquet"] = org_dir / "fills.parquet"
        if _try_write_parquet(org_dir / "markouts.parquet", mo_rows):
            written["markouts_parquet"] = org_dir / "markouts.parquet"

    return written
