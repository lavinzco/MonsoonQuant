"""Unified data loader for Rust SQLite WAL databases and JSONL dual ledgers."""

from __future__ import annotations

from dataclasses import dataclass, field
import json
from pathlib import Path
import sqlite3
from typing import Any, Dict, Iterable, List, Optional


@dataclass
class TradingDataset:
    sessions: List[Dict[str, Any]] = field(default_factory=list)
    orders: List[Dict[str, Any]] = field(default_factory=list)
    order_events: List[Dict[str, Any]] = field(default_factory=list)
    fills: List[Dict[str, Any]] = field(default_factory=list)
    markouts: List[Dict[str, Any]] = field(default_factory=list)
    risk_events: List[Dict[str, Any]] = field(default_factory=list)
    account_snapshots: List[Dict[str, Any]] = field(default_factory=list)


def to_float(val: Any, default: Optional[float] = None) -> Optional[float]:
    if val is None or val == "":
        return default
    try:
        return float(val)
    except (TypeError, ValueError):
        return default


def to_int(val: Any, default: Optional[int] = None) -> Optional[int]:
    if val is None or val == "":
        return default
    try:
        return int(float(val))
    except (TypeError, ValueError):
        return default


def _query_all(conn: sqlite3.Connection, sql: str, params: tuple = ()) -> List[Dict[str, Any]]:
    cur = conn.execute(sql, params)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


def load_from_sqlite(
    db_path: Path,
    session_id: Optional[str] = None,
    network: Optional[str] = None,
    mode: Optional[str] = None,
) -> TradingDataset:
    if not db_path.exists():
        raise FileNotFoundError(f"SQLite database not found: {db_path}")

    conn = sqlite3.connect(str(db_path), timeout=5.0)
    conn.execute("PRAGMA query_only = ON")
    try:
        ds = TradingDataset()
        sess_conds: List[str] = []
        sess_params: List[Any] = []
        if session_id:
            sess_conds.append("session_id = ?")
            sess_params.append(session_id)
        if network:
            sess_conds.append("LOWER(network) = LOWER(?)")
            sess_params.append(network)
        if mode:
            sess_conds.append("LOWER(mode) = LOWER(?)")
            sess_params.append(mode)

        sess_where = (" WHERE " + " AND ".join(sess_conds)) if sess_conds else ""
        ds.sessions = _query_all(
            conn,
            f"SELECT * FROM sessions{sess_where} ORDER BY started_ms ASC",
            tuple(sess_params),
        )

        if session_id or network or mode:
            allowed_ids = [s["session_id"] for s in ds.sessions if s.get("session_id")]
            if not allowed_ids:
                if session_id and not network and not mode:
                    allowed_ids = [session_id]
                else:
                    return ds
            placeholders = ",".join("?" for _ in allowed_ids)
            where = f" WHERE session_id IN ({placeholders})"
            p = tuple(allowed_ids)
        else:
            where = ""
            p = ()

        ds.orders = _query_all(conn, f"SELECT * FROM orders{where} ORDER BY created_ms ASC", p)
        ds.order_events = _query_all(conn, f"SELECT * FROM order_events{where} ORDER BY ts_ms ASC, id ASC", p)
        ds.fills = _query_all(conn, f"SELECT * FROM fills{where} ORDER BY ts_ms ASC", p)
        ds.markouts = _query_all(conn, f"SELECT * FROM markouts{where} ORDER BY ts_ms ASC", p)
        ds.risk_events = _query_all(conn, f"SELECT * FROM risk_events{where} ORDER BY ts_ms ASC, id ASC", p)

        snaps = _query_all(conn, f"SELECT * FROM account_snapshots{where} ORDER BY ts_ms ASC, id ASC", p)
        for s in snaps:
            summary_raw = s.get("summary_json")
            parsed_summary: Dict[str, Any] = {}
            if isinstance(summary_raw, str) and summary_raw.strip():
                try:
                    parsed_summary = json.loads(summary_raw)
                except json.JSONDecodeError:
                    parsed_summary = {}
            s["summary"] = parsed_summary
            if "positions_json" in s and isinstance(s["positions_json"], str):
                try:
                    s["positions"] = json.loads(s["positions_json"])
                except json.JSONDecodeError:
                    s["positions"] = {}
            ds.account_snapshots.append(s)
        return ds
    finally:
        conn.close()


def load_from_jsonl(
    paths: Iterable[Path],
    session_id: Optional[str] = None,
    network: Optional[str] = None,
    mode: Optional[str] = None,
) -> TradingDataset:
    ds = TradingDataset()
    seen_trades = set()
    seen_markouts = set()
    allowed_sessions: Optional[set] = set() if (network or mode) else None
    excluded_sessions: set = set()

    for path in paths:
        if not path.exists():
            raise FileNotFoundError(f"Ledger JSONL not found: {path}")
        with path.open("r", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                except json.JSONDecodeError:
                    continue
                sid = obj.get("session_id")
                if session_id and sid != session_id:
                    continue

                ev = obj.get("event")
                if ev == "session_start":
                    ev_net = str(obj.get("network") or "unknown")
                    ev_mode = str(obj.get("mode") or ("paper" if ev_net.lower() == "paper" else "live"))
                    net_ok = not network or ev_net.lower() == network.lower()
                    mode_ok = not mode or ev_mode.lower() == mode.lower()
                    if not (net_ok and mode_ok):
                        if sid:
                            excluded_sessions.add(sid)
                        continue
                    if allowed_sessions is not None and sid:
                        allowed_sessions.add(sid)
                elif allowed_sessions is not None:
                    if sid in excluded_sessions or (sid and sid not in allowed_sessions):
                        continue

                if ev == "session_start":
                    ds.sessions.append({
                        "session_id": obj.get("session_id") or "legacy",
                        "network": obj.get("network") or "unknown",
                        "mode": obj.get("mode") or "live",
                        "started_ms": to_int(obj.get("ts_ms"), 0),
                        "git_commit": obj.get("git_commit") or "unknown",
                        "dirty": int(bool(obj.get("dirty"))),
                        "strategy_version": obj.get("strategy_version") or "unknown",
                        "config_hash": obj.get("config_hash") or "",
                        "symbols_json": json.dumps(obj.get("symbols") or []),
                    })
                elif ev == "fill":
                    tid = obj.get("trade_id")
                    if tid and tid in seen_trades:
                        continue
                    if tid:
                        seen_trades.add(tid)
                    mkt = obj.get("market") if isinstance(obj.get("market"), dict) else {}
                    ds.fills.append({
                        "trade_id": tid or "",
                        "session_id": obj.get("session_id") or "legacy",
                        "ts_ms": to_int(obj.get("ts_ms"), 0),
                        "order_id": obj.get("order_id"),
                        "client_order_id": obj.get("client_order_id"),
                        "symbol": str(obj.get("symbol") or "UNKNOWN"),
                        "side": str(obj.get("side") or "UNKNOWN"),
                        "role": str(obj.get("role") or "MAKER"),
                        "reduce_only": int(bool(obj.get("reduce_only"))),
                        "price": to_float(obj.get("price"), 0.0),
                        "qty": to_float(obj.get("size"), 0.0),
                        "notional_usd": to_float(obj.get("notional_usd"), 0.0),
                        "fee_usd": to_float(obj.get("fee_usd"), 0.0),
                        "mid_at_fill": to_float(obj.get("mid_at_fill")),
                        "lighter_mid_at_fill": to_float(obj.get("lighter_mid_at_fill")),
                        "spread_capture_bps": to_float(obj.get("spread_capture_bps")),
                        "spread_capture_usd": to_float(obj.get("spread_capture_usd")),
                        "position_effect": obj.get("position_effect") or "unknown",
                        "inventory_before": to_float(obj.get("inventory_before")),
                        "inventory_after": to_float(obj.get("inventory_after")),
                        "holding_secs": to_int(obj.get("holding_secs")),
                        "order_age_ms": to_int(obj.get("order_age_ms")),
                        "age_bucket": obj.get("age_bucket") or "unknown",
                        "cancel_pending": obj.get("cancel_pending"),
                        "from_snapshot": int(bool(obj.get("from_snapshot"))),
                        "qfex_spread_bps": to_float(mkt.get("qfex_spread_bps")),
                        "qfex_age_ms": to_int(mkt.get("qfex_age_ms")),
                        "lighter_spread_bps": to_float(mkt.get("lighter_spread_bps")),
                        "lighter_age_ms": to_int(mkt.get("lighter_age_ms")),
                        "basis_bps": to_float(mkt.get("basis_bps")),
                        "basis_ema_bps": to_float(mkt.get("basis_ema_bps")),
                        "lighter_ret_50ms_bps": to_float(mkt.get("lighter_ret_50ms_bps")),
                        "lighter_ret_150ms_bps": to_float(mkt.get("lighter_ret_150ms_bps")),
                        "lighter_ret_500ms_bps": to_float(mkt.get("lighter_ret_500ms_bps")),
                    })
                elif ev == "markout":
                    key = (obj.get("trade_id"), to_int(obj.get("horizon_secs"), 0))
                    if key[0] and key in seen_markouts:
                        continue
                    if key[0]:
                        seen_markouts.add(key)
                    ds.markouts.append({
                        "trade_id": key[0] or "",
                        "horizon_secs": key[1],
                        "session_id": obj.get("session_id") or "legacy",
                        "ts_ms": to_int(obj.get("ts_ms"), 0),
                        "symbol": str(obj.get("symbol") or "UNKNOWN"),
                        "side": str(obj.get("side") or "UNKNOWN"),
                        "fill_price": to_float(obj.get("fill_price"), 0.0),
                        "qty": to_float(obj.get("size"), 0.0),
                        "ref_mid": to_float(obj.get("ref_mid")),
                        "markout_bps": to_float(obj.get("markout_bps")),
                        "markout_usd": to_float(obj.get("markout_usd")),
                        "lighter_mid": to_float(obj.get("lighter_mid")),
                        "lighter_markout_bps": to_float(obj.get("lighter_markout_bps")),
                        "lighter_markout_usd": to_float(obj.get("lighter_markout_usd")),
                        "position_effect": obj.get("position_effect") or "unknown",
                        "age_bucket": obj.get("age_bucket") or "unknown",
                        "delay_ms": to_int(obj.get("delay_ms")),
                    })
                elif ev == "position_mismatch":
                    ds.risk_events.append({
                        "session_id": obj.get("session_id") or "legacy",
                        "ts_ms": to_int(obj.get("ts_ms"), 0),
                        "event_type": "position_mismatch",
                        "symbol": None,
                        "severity": "ERROR",
                        "reason": "POSITION_MISMATCH",
                        "details_json": json.dumps(obj.get("details")),
                    })
                elif ev == "ledger_summary":
                    ds.account_snapshots.append({
                        "session_id": obj.get("session_id") or "legacy",
                        "ts_ms": to_int(obj.get("ts_ms"), 0),
                        "equity_usd": to_float(obj.get("equity_usd")),
                        "realised_pnl_usd": to_float(obj.get("realised_pnl_usd")),
                        "unrealised_pnl_usd": to_float(obj.get("unrealised_pnl_usd")),
                        "net_funding_usd": to_float(obj.get("net_funding_usd")),
                        "positions": obj.get("positions") or {},
                        "summary": obj,
                    })

    ds.fills.sort(key=lambda r: r.get("ts_ms") or 0)
    ds.markouts.sort(key=lambda r: r.get("ts_ms") or 0)
    ds.account_snapshots.sort(key=lambda r: r.get("ts_ms") or 0)
    return ds


def load_dataset(
    db_path: Optional[Path] = None,
    ledger_paths: Optional[Iterable[Path]] = None,
    session_id: Optional[str] = None,
    network: Optional[str] = None,
    mode: Optional[str] = None,
) -> TradingDataset:
    """Load and merge data from SQLite (primary) and/or JSONL ledgers (fallback/supplement)."""
    if db_path and db_path.exists():
        ds = load_from_sqlite(db_path, session_id=session_id, network=network, mode=mode)
        if not ledger_paths:
            return ds
        jds = load_from_jsonl(ledger_paths, session_id=session_id, network=network, mode=mode)
        seen_tids = {f.get("trade_id") for f in ds.fills if f.get("trade_id")}
        for f in jds.fills:
            if f.get("trade_id") not in seen_tids:
                ds.fills.append(f)
                seen_tids.add(f.get("trade_id"))
        seen_mo = {(m.get("trade_id"), m.get("horizon_secs")) for m in ds.markouts}
        for m in jds.markouts:
            k = (m.get("trade_id"), m.get("horizon_secs"))
            if k not in seen_mo:
                ds.markouts.append(m)
                seen_mo.add(k)
        if not ds.account_snapshots:
            ds.account_snapshots = jds.account_snapshots
        ds.fills.sort(key=lambda r: r.get("ts_ms") or 0)
        ds.markouts.sort(key=lambda r: r.get("ts_ms") or 0)
        return ds

    if ledger_paths:
        return load_from_jsonl(ledger_paths, session_id=session_id, network=network, mode=mode)

    raise ValueError("must provide either an existing --db SQLite path or --ledger JSONL path(s)")
