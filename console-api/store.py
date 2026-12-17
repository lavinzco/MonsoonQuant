"""
Read-only unified state & incremental tailer for:
- qfex-rwa-mm (SQLite WAL mode=ro + stop_loss_*.json)
- risex-arcus-open (runs/**/events_*.jsonl + open_positions.json)

Zero write locks on live Rust/Python trading processes!
Persists tail cursors so restarts never replay old trades to Discord.
"""
from __future__ import annotations

import asyncio
import json
import logging
import sqlite3
import time
from pathlib import Path
from typing import Any

from config import ConsoleConfig
from discord_notifier import DiscordNotifier

log = logging.getLogger("console_store")


def _open_sqlite_ro(db_path: Path) -> sqlite3.Connection | None:
    if not db_path.exists():
        return None
    uri = f"file:{db_path.as_posix()}?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=2.0)
    conn.row_factory = sqlite3.Row
    return conn


class SseHub:
    """In-memory async fan-out hub for Server-Sent Events (SSE)."""

    def __init__(self) -> None:
        self._queues: set[asyncio.Queue[dict[str, Any]]] = set()

    def subscribe(self) -> asyncio.Queue[dict[str, Any]]:
        q: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=100)
        self._queues.add(q)
        return q

    def unsubscribe(self, q: asyncio.Queue[dict[str, Any]]) -> None:
        self._queues.discard(q)

    def publish(self, event_type: str, data: dict[str, Any]) -> None:
        msg = {"type": event_type, "ts_ms": time.time_ns() // 1_000_000, "data": data}
        for q in list(self._queues):
            try:
                q.put_nowait(msg)
            except asyncio.QueueFull:
                try:
                    q.get_nowait()
                    q.put_nowait(msg)
                except Exception:
                    pass


class ConsoleStore:
    def __init__(self, cfg: ConsoleConfig, notifier: DiscordNotifier, sse: SseHub) -> None:
        self.cfg = cfg
        self.notifier = notifier
        self.sse = sse
        self._cursor = self._load_cursor()

    def _load_cursor(self) -> dict[str, Any]:
        default = {
            "qfex_last_fill_ts_ms": 0,
            "qfex_seen_trade_ids": [],
            "qfex_last_risk_id": 0,
            "risex_file_offsets": {},
        }
        if not self.cfg.cursor_file.exists():
            return default
        try:
            loaded = json.loads(self.cfg.cursor_file.read_text(encoding="utf-8"))
            default.update(loaded)
        except Exception as exc:
            log.warning("Failed to load cursor %s: %s", self.cfg.cursor_file, exc)
        return default

    def _save_cursor(self) -> None:
        try:
            self.cfg.cursor_file.parent.mkdir(parents=True, exist_ok=True)
            # Keep seen_trade_ids bounded
            self._cursor["qfex_seen_trade_ids"] = self._cursor["qfex_seen_trade_ids"][-500:]
            tmp = self.cfg.cursor_file.with_suffix(".tmp")
            tmp.write_text(json.dumps(self._cursor, indent=2), encoding="utf-8")
            tmp.replace(self.cfg.cursor_file)
        except Exception as exc:
            log.warning("Failed to save cursor: %s", exc)

    # ---------------- Read APIs for React Console ----------------

    def _read_stop_loss(self) -> dict[str, Any] | None:
        if not self.cfg.qfex_stop_loss_path.exists():
            return None
        try:
            return json.loads(self.cfg.qfex_stop_loss_path.read_text(encoding="utf-8"))
        except Exception:
            return None

    def _read_risex_open_positions(self) -> dict[str, Any]:
        if not self.cfg.risex_runs_dir.exists():
            return {}
        out: dict[str, Any] = {}
        for p in sorted(self.cfg.risex_runs_dir.glob("**/open_positions.json")):
            try:
                data = json.loads(p.read_text(encoding="utf-8"))
                if data:
                    out[p.parent.name] = data
            except Exception:
                pass
        return out

    def _iter_risex_events(self, limit: int = 500) -> list[dict[str, Any]]:
        if not self.cfg.risex_runs_dir.exists():
            return []
        files = sorted(
            self.cfg.risex_runs_dir.glob("**/events_*.jsonl"),
            key=lambda p: p.stat().st_mtime,
            reverse=True,
        )[:5]
        rows: list[dict[str, Any]] = []
        for f in files:
            try:
                lines = f.read_text(encoding="utf-8").splitlines()
                for ln in reversed(lines):
                    if not ln.strip():
                        continue
                    rec = json.loads(ln)
                    rec["_run"] = f.parent.name
                    rows.append(rec)
                    if len(rows) >= limit:
                        return rows
            except Exception:
                continue
        return rows

    def get_overview(self) -> dict[str, Any]:
        now_ms = time.time_ns() // 1_000_000
        stop_loss = self._read_stop_loss()
        risex_unresolved = self._read_risex_open_positions()

        qfex_snap: dict[str, Any] = {
            "online": False,
            "last_snapshot_age_s": None,
            "equity_usd": None,
            "realised_pnl_usd": None,
            "unrealised_pnl_usd": None,
            "net_funding_usd": None,
            "positions": {},
            "fills_total": 0,
            "risk_events_total": 0,
        }
        conn = _open_sqlite_ro(self.cfg.qfex_db_path)
        if conn is not None:
            try:
                row = conn.execute(
                    "SELECT ts_ms, equity_usd, realised_pnl_usd, unrealised_pnl_usd, net_funding_usd, positions_json "
                    "FROM account_snapshots ORDER BY ts_ms DESC LIMIT 1"
                ).fetchone()
                if row:
                    age_s = max(0.0, (now_ms - int(row["ts_ms"])) / 1000.0)
                    qfex_snap["last_snapshot_age_s"] = round(age_s, 1)
                    qfex_snap["online"] = age_s < 180.0
                    qfex_snap["equity_usd"] = row["equity_usd"]
                    qfex_snap["realised_pnl_usd"] = row["realised_pnl_usd"]
                    qfex_snap["unrealised_pnl_usd"] = row["unrealised_pnl_usd"]
                    qfex_snap["net_funding_usd"] = row["net_funding_usd"]
                    try:
                        qfex_snap["positions"] = json.loads(row["positions_json"])
                    except Exception:
                        qfex_snap["positions"] = {}
                qfex_snap["fills_total"] = int(conn.execute("SELECT COUNT(*) FROM fills").fetchone()[0])
                qfex_snap["risk_events_total"] = int(conn.execute("SELECT COUNT(*) FROM risk_events").fetchone()[0])
            finally:
                conn.close()

        risex_events = self._iter_risex_events(limit=300)
        risex_closed = [e for e in risex_events if e.get("event") == "closed_trade"]
        risex_net = sum(float(e.get("net_usd", 0.0)) for e in risex_closed)
        risex_alerts = [e for e in risex_events if e.get("event") in ("reconcile_required",)]

        critical_banners: list[str] = []
        if stop_loss and stop_loss.get("tripped_reason"):
            critical_banners.append(f"QFEX STOP-LOSS LATCHED: {stop_loss['tripped_reason']}")
        if risex_unresolved:
            critical_banners.append(f"RISEX-ARCUS UNRESOLVED POSITIONS: {risex_unresolved}")
        if risex_alerts:
            critical_banners.append(f"RISEX RECONCILE_REQUIRED: {risex_alerts[0].get('reason', '')}")

        return {
            "ts_ms": now_ms,
            "critical_banners": critical_banners,
            "qfex": qfex_snap,
            "stop_loss": stop_loss,
            "risex_open": {
                "closed_trades": len(risex_closed),
                "net_pnl_usd": round(risex_net, 4),
                "unresolved_positions": risex_unresolved,
                "latest_event_utc": risex_events[0].get("ts_utc") if risex_events else None,
            },
            "webhooks": {
                "trades_configured": bool(self.notifier.resolve_url("trades")),
                "alerts_configured": bool(self.notifier.resolve_url("alerts")),
                "dual_channel": bool(self.notifier.trades_webhook_url and self.notifier.alerts_webhook_url),
            },
        }

    def get_trades(self, limit: int = 100, strategy: str = "", symbol: str = "") -> list[dict[str, Any]]:
        unified: list[dict[str, Any]] = []
        strat_f = strategy.strip().lower()
        sym_f = symbol.strip().upper()

        # 1) QFEX fills from SQLite WAL
        if not strat_f or strat_f == "qfex":
            conn = _open_sqlite_ro(self.cfg.qfex_db_path)
            if conn is not None:
                try:
                    q = "SELECT trade_id, ts_ms, symbol, side, role, reduce_only, price, qty, notional_usd, fee_usd FROM fills"
                    params: list[Any] = []
                    if sym_f:
                        q += " WHERE UPPER(symbol) LIKE ?"
                        params.append(f"%{sym_f}%")
                    q += " ORDER BY ts_ms DESC LIMIT ?"
                    params.append(limit)
                    for r in conn.execute(q, params).fetchall():
                        unified.append({
                            "id": r["trade_id"],
                            "ts_ms": int(r["ts_ms"]),
                            "strategy": "qfex-rwa-mm",
                            "venue": "qfex",
                            "event": "REDUCE" if r["reduce_only"] else "OPEN",
                            "symbol": r["symbol"],
                            "side": r["side"],
                            "price": float(r["price"]),
                            "qty": float(r["qty"]),
                            "notional_usd": float(r["notional_usd"]),
                            "fee_usd": float(r["fee_usd"]),
                            "net_usd": None,
                            "rtt_ms": None,
                            "slippage_bps": None,
                            "status": r["role"],
                        })
                finally:
                    conn.close()

        # 2) risex-arcus-open fills & closed trades from JSONL
        if not strat_f or strat_f in ("risex", "risex-arcus-open"):
            for ev in self._iter_risex_events(limit=limit * 3):
                et = ev.get("event", "")
                if et not in ("entry_fill", "exit_fill", "exit_retry_fill", "orphan_unwind", "closed_trade"):
                    continue
                ev_sym = str(ev.get("symbol", "")).upper()
                if sym_f and sym_f not in ev_sym:
                    continue
                ts_ms = int(ev.get("ts_ns", 0)) // 1_000_000
                if et == "closed_trade":
                    unified.append({
                        "id": f"{ev.get('trade_id')}-closed",
                        "ts_ms": ts_ms,
                        "strategy": "risex-arcus-open",
                        "venue": "risex+arcus",
                        "event": f"CLOSED ({ev.get('reason', '')})",
                        "symbol": ev_sym,
                        "side": "LONG_RX" if int(ev.get("direction", 0)) > 0 else "SHORT_RX",
                        "price": 0.0,
                        "qty": float(ev.get("qty", 0)),
                        "notional_usd": None,
                        "fee_usd": float(ev.get("fee_usd", 0)),
                        "net_usd": float(ev.get("net_usd", 0)),
                        "rtt_ms": max(float(ev.get("rx_ack_ms", 0)), float(ev.get("ax_ack_ms", 0))),
                        "slippage_bps": None,
                        "status": "DRY_RUN" if ev.get("dry_run") else "CLOSED",
                    })
                else:
                    px = float(ev.get("avg_price", 0) or 0)
                    qty = float(ev.get("filled_qty", 0) or 0)
                    unified.append({
                        "id": f"{ev.get('trade_id')}-{et}-{ev.get('venue')}",
                        "ts_ms": ts_ms,
                        "strategy": "risex-arcus-open",
                        "venue": str(ev.get("venue", "")),
                        "event": et.upper(),
                        "symbol": ev_sym,
                        "side": str(ev.get("side", "")),
                        "price": px,
                        "qty": qty,
                        "notional_usd": round(px * qty, 2) if px > 0 and qty > 0 else 0.0,
                        "fee_usd": float(ev.get("fee_usd", 0) or 0),
                        "net_usd": None,
                        "rtt_ms": float(ev.get("ack_rtt_ms", 0) or 0),
                        "slippage_bps": float(ev.get("slippage_bps", 0) or 0),
                        "status": str(ev.get("status", "")),
                    })

        unified.sort(key=lambda x: x["ts_ms"], reverse=True)
        return unified[:limit]

    def get_markout_and_equity(self) -> dict[str, Any]:
        equity_curve: list[dict[str, Any]] = []
        markout_buckets: list[dict[str, Any]] = []
        per_symbol: list[dict[str, Any]] = []

        conn = _open_sqlite_ro(self.cfg.qfex_db_path)
        if conn is not None:
            try:
                peak = 0.0
                for r in conn.execute(
                    "SELECT ts_ms, equity_usd, realised_pnl_usd, net_funding_usd "
                    "FROM account_snapshots WHERE equity_usd IS NOT NULL ORDER BY ts_ms ASC LIMIT 1000"
                ).fetchall():
                    eq = float(r["equity_usd"])
                    peak = max(peak, eq)
                    equity_curve.append({
                        "ts_ms": int(r["ts_ms"]),
                        "equity_usd": round(eq, 4),
                        "drawdown_usd": round(peak - eq, 4),
                        "realised_pnl_usd": r["realised_pnl_usd"],
                        "net_funding_usd": r["net_funding_usd"],
                    })

                # Opening vs Reducing markout aggregation (Playbook Section 4)
                for effect_label, ro_val in (("Opening", 0), ("Reducing", 1)):
                    row: dict[str, Any] = {"bucket": effect_label}
                    for h in (1, 5, 30):
                        m = conn.execute(
                            "SELECT SUM(m.markout_bps * f.notional_usd) / NULLIF(SUM(f.notional_usd), 0) AS w_bps, "
                            "COUNT(*) AS n "
                            "FROM markouts m JOIN fills f ON m.trade_id = f.trade_id "
                            "WHERE m.horizon_secs = ? AND f.reduce_only = ? AND m.markout_bps IS NOT NULL",
                            (h, ro_val),
                        ).fetchone()
                        row[f"m{h}_bps"] = round(float(m["w_bps"]), 3) if (m and m["w_bps"] is not None) else None
                        row[f"m{h}_n"] = int(m["n"]) if m else 0
                    markout_buckets.append(row)

                for r in conn.execute(
                    "SELECT symbol, COUNT(*) AS n, SUM(notional_usd) AS vol, SUM(fee_usd) AS fees "
                    "FROM fills GROUP BY symbol ORDER BY vol DESC"
                ).fetchall():
                    per_symbol.append({
                        "symbol": r["symbol"],
                        "fills": int(r["n"]),
                        "volume_usd": round(float(r["vol"] or 0), 2),
                        "fees_usd": round(float(r["fees"] or 0), 4),
                    })
            finally:
                conn.close()

        return {
            "equity_curve": equity_curve,
            "markout_buckets": markout_buckets,
            "per_symbol": per_symbol,
        }

    def get_alerts(self, limit: int = 100) -> dict[str, Any]:
        alerts: list[dict[str, Any]] = []
        conn = _open_sqlite_ro(self.cfg.qfex_db_path)
        if conn is not None:
            try:
                for r in conn.execute(
                    "SELECT id, ts_ms, event_type, symbol, severity, reason FROM risk_events ORDER BY id DESC LIMIT ?",
                    (limit,),
                ).fetchall():
                    alerts.append({
                        "id": f"qfex-{r['id']}",
                        "ts_ms": int(r["ts_ms"]),
                        "source": "qfex-rwa-mm",
                        "event_type": r["event_type"],
                        "symbol": r["symbol"] or "ALL",
                        "severity": r["severity"],
                        "reason": r["reason"],
                    })
            finally:
                conn.close()

        for ev in self._iter_risex_events(limit=limit * 2):
            et = ev.get("event", "")
            if et == "reconcile_required" or ev.get("status") in ("UNKNOWN", "ERROR"):
                alerts.append({
                    "id": f"risex-{ev.get('ts_ns')}",
                    "ts_ms": int(ev.get("ts_ns", 0)) // 1_000_000,
                    "source": "risex-arcus-open",
                    "event_type": et.upper(),
                    "symbol": ev.get("symbol") or "ALL",
                    "severity": "CRITICAL",
                    "reason": str(ev.get("reason") or ev.get("error") or ev.get("status")),
                })

        alerts.sort(key=lambda x: x["ts_ms"], reverse=True)
        return {
            "alerts": alerts[:limit],
            "webhook_deliveries": self.notifier.recent_deliveries(limit=50),
        }

    # ---------------- Incremental Tailer -> Discord + SSE ----------------

    async def poll_once(self, notify: bool = True) -> int:
        """Scan SQLite WAL and JSONL files for newly appended trades & alerts."""
        new_count = 0
        cursor_dirty = False

        # 1) QFEX SQLite WAL incremental scan
        conn = _open_sqlite_ro(self.cfg.qfex_db_path)
        if conn is not None:
            try:
                seen_ids = set(self._cursor["qfex_seen_trade_ids"])
                last_ts = int(self._cursor["qfex_last_fill_ts_ms"])
                rows = conn.execute(
                    "SELECT trade_id, ts_ms, symbol, side, role, reduce_only, price, qty, notional_usd, fee_usd "
                    "FROM fills WHERE ts_ms >= ? ORDER BY ts_ms ASC LIMIT 100",
                    (last_ts,),
                ).fetchall()
                for r in rows:
                    tid = str(r["trade_id"])
                    if tid in seen_ids:
                        continue
                    seen_ids.add(tid)
                    self._cursor["qfex_seen_trade_ids"].append(tid)
                    self._cursor["qfex_last_fill_ts_ms"] = max(last_ts, int(r["ts_ms"]))
                    cursor_dirty = True
                    new_count += 1
                    fill_d = dict(r)
                    self.sse.publish("trade", {"source": "qfex-rwa-mm", **fill_d})
                    if notify and self.cfg.push_qfex_fills:
                        await self.notifier.notify_qfex_fill(fill_d)

                last_rid = int(self._cursor["qfex_last_risk_id"])
                rrows = conn.execute(
                    "SELECT id, ts_ms, event_type, symbol, severity, reason "
                    "FROM risk_events WHERE id > ? ORDER BY id ASC LIMIT 100",
                    (last_rid,),
                ).fetchall()
                for rr in rrows:
                    self._cursor["qfex_last_risk_id"] = int(rr["id"])
                    cursor_dirty = True
                    new_count += 1
                    ev_d = dict(rr)
                    self.sse.publish("alert", {"source": "qfex-rwa-mm", **ev_d})
                    if notify and str(rr["severity"]).upper() in ("WARN", "WARNING", "ERROR", "CRITICAL", "FATAL"):
                        await self.notifier.notify_alert(
                            source="qfex-rwa-mm",
                            title=str(rr["event_type"]),
                            reason=str(rr["reason"]),
                            severity=str(rr["severity"]),
                            symbol=rr["symbol"],
                        )
            finally:
                conn.close()

        # 2) risex-arcus-open JSONL incremental byte-offset tail
        if self.cfg.risex_runs_dir.exists():
            offsets: dict[str, int] = self._cursor["risex_file_offsets"]
            for p in sorted(self.cfg.risex_runs_dir.glob("**/events_*.jsonl")):
                key = str(p.resolve())
                off = int(offsets.get(key, 0))
                size = p.stat().st_size
                if size <= off:
                    continue
                with p.open("rb") as fh:
                    fh.seek(off)
                    chunk = fh.read()
                    new_off = fh.tell()
                offsets[key] = new_off
                cursor_dirty = True
                for raw_line in chunk.decode("utf-8", errors="replace").splitlines():
                    if not raw_line.strip():
                        continue
                    try:
                        ev = json.loads(raw_line)
                    except Exception:
                        continue
                    et = ev.get("event", "")
                    new_count += 1
                    if et == "closed_trade":
                        self.sse.publish("trade", {"source": "risex-arcus-open", **ev})
                        if notify:
                            await self.notifier.notify_risex_closed_trade(ev)
                    elif et in ("entry_fill", "exit_fill", "exit_retry_fill", "orphan_unwind"):
                        self.sse.publish("trade", {"source": "risex-arcus-open", **ev})
                        if notify:
                            await self.notifier.notify_risex_fill(ev, et)
                    elif et == "reconcile_required":
                        self.sse.publish("alert", {"source": "risex-arcus-open", **ev})
                        if notify:
                            await self.notifier.notify_alert(
                                source="risex-arcus-open",
                                title="RECONCILE_REQUIRED",
                                reason=str(ev.get("reason", "")),
                                severity="CRITICAL",
                                symbol=ev.get("symbol"),
                            )

        if cursor_dirty:
            self._save_cursor()
        return new_count
