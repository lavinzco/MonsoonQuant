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
from typing import TYPE_CHECKING, Any

from config import ConsoleConfig

if TYPE_CHECKING:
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
            "arb_last_fill_ts_ms": 0,
            "arb_seen_fill_keys": [],
            "arb_last_risk_seq": 0,
            "arb_last_control_updated_ms": 0,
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
            self._cursor["arb_seen_fill_keys"] = self._cursor["arb_seen_fill_keys"][-1000:]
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

        # 3) Rust trading-core SQLite incremental tail (read-only) for funding-arb SSE updates
        arb_conn = _open_sqlite_ro(self.cfg.trading_core_db_path)
        if arb_conn is not None:
            try:
                tables = {
                    r["name"]
                    for r in arb_conn.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    ).fetchall()
                }
                if "fills" in tables:
                    last_arb_ts = int(self._cursor.get("arb_last_fill_ts_ms", 0))
                    seen_arb = set(self._cursor.get("arb_seen_fill_keys", []))
                    for r in arb_conn.execute(
                        "SELECT environment, venue, account_id, fill_id, pair_id, symbol, settle_ts_ms, json "
                        "FROM fills WHERE settle_ts_ms >= ? ORDER BY settle_ts_ms ASC, fill_id ASC LIMIT 200",
                        (last_arb_ts,),
                    ):
                        fkey = f"{r['environment']}:{r['venue']}:{r['account_id']}:{r['fill_id']}"
                        if fkey in seen_arb:
                            continue
                        seen_arb.add(fkey)
                        self._cursor["arb_seen_fill_keys"].append(fkey)
                        self._cursor["arb_last_fill_ts_ms"] = max(
                            int(self._cursor.get("arb_last_fill_ts_ms", 0)), int(r["settle_ts_ms"])
                        )
                        cursor_dirty = True
                        new_count += 1
                        self.sse.publish(
                            "arb_fill",
                            {
                                "environment": r["environment"],
                                "venue": r["venue"],
                                "account_id": r["account_id"],
                                "fill_id": r["fill_id"],
                                "pair_id": r["pair_id"],
                                "symbol": r["symbol"],
                                "settle_ts_ms": int(r["settle_ts_ms"]),
                            },
                        )

                if "risk_events" in tables:
                    last_seq = int(self._cursor.get("arb_last_risk_seq", 0))
                    for rr in arb_conn.execute(
                        "SELECT seq, event_type, detail, ts_ms FROM risk_events "
                        "WHERE seq > ? ORDER BY seq ASC LIMIT 200",
                        (last_seq,),
                    ):
                        self._cursor["arb_last_risk_seq"] = int(rr["seq"])
                        cursor_dirty = True
                        new_count += 1
                        self.sse.publish(
                            "arb_risk",
                            {
                                "seq": int(rr["seq"]),
                                "event_type": rr["event_type"],
                                "detail": rr["detail"],
                                "ts_ms": int(rr["ts_ms"]),
                            },
                        )

                if "operator_control_requests" in tables:
                    last_ctrl_ms = int(self._cursor.get("arb_last_control_updated_ms", 0))
                    seen_ctrl_list = self._cursor.setdefault("arb_seen_control_keys", [])
                    seen_ctrl = set(seen_ctrl_list)
                    for cr in arb_conn.execute(
                        "SELECT request_id, operator, action_type, status, reason, detail, accepted_ms, updated_ms, json "
                        "FROM operator_control_requests WHERE updated_ms >= ? ORDER BY updated_ms ASC, request_id ASC LIMIT 200",
                        (last_ctrl_ms,),
                    ):
                        ckey = f"{cr['request_id']}:{int(cr['updated_ms'])}:{cr['status']}"
                        if ckey in seen_ctrl:
                            continue
                        seen_ctrl.add(ckey)
                        seen_ctrl_list.append(ckey)
                        if len(seen_ctrl_list) > 1000:
                            del seen_ctrl_list[: len(seen_ctrl_list) - 1000]
                        self._cursor["arb_last_control_updated_ms"] = max(
                            int(self._cursor.get("arb_last_control_updated_ms", 0)),
                            int(cr["updated_ms"]),
                        )
                        cursor_dirty = True
                        new_count += 1
                        parsed_c = json.loads(cr["json"])
                        self.sse.publish(
                            "control_update",
                            {
                                "request_id": cr["request_id"],
                                "operator": cr["operator"],
                                "action": parsed_c.get("action", {"type": cr["action_type"]}),
                                "status": cr["status"],
                                "reason": cr["reason"],
                                "detail": cr["detail"],
                                "accepted_ms": int(cr["accepted_ms"]),
                                "updated_ms": int(cr["updated_ms"]),
                            },
                        )
            finally:
                arb_conn.close()

        if cursor_dirty:
            self._save_cursor()
        return new_count

    # ==================================================================
    # Phase 5: Rust `trading-core` v5 Read-Only Ledger & Traceability APIs
    # ==================================================================

    @staticmethod
    def _raw_to_usd(raw: Any) -> float:
        try:
            return round(int(raw) / 100_000_000.0, 8)
        except Exception:
            return 0.0

    @staticmethod
    def _exec_class(env: str | None) -> str:
        e = (env or "").strip().lower()
        if e in ("mainnet_live", "mainnet", "live", "prod", "production") or e.startswith("mainnet_"):
            return "live"
        return "simulated"

    def get_arb_overview(self) -> dict[str, Any]:
        """Read-only funding-arb overview directly from Rust `trading-core` SQLite (mode=ro)."""
        now_ms = time.time_ns() // 1_000_000
        out: dict[str, Any] = {
            "ts_ms": now_ms,
            "db_available": False,
            "data_ts_ms": 0,
            "data_age_ms": None,
            "feed_status": {"disconnected": False, "recent_disconnects": []},
            "stop_loss": {"latched": False, "latch_reason": None, "latched_ms": None},
            "control_state": {
                "open_paused_global": False,
                "paused_strategies": [],
                "paused_accounts": [],
                "paused_strategy_accounts": [],
                "reduce_only_global": False,
                "reduce_only_strategies": [],
                "reduce_only_accounts": [],
                "reduce_only_strategy_accounts": [],
                "updated_ms": 0,
            },
            "accounts": [],
            "strategies": [],
            "pairs": [],
            "unhedged_risk": {"count": 0, "max_unhedged_ms": 0, "pairs": []},
            "reconcile_summary": {
                "clean_accounts": 0,
                "restricted_accounts": 0,
                "active_locks": [],
                "unattributed_count": 0,
                "unattributed_records": [],
            },
            "critical_banners": [],
        }

        conn = _open_sqlite_ro(self.cfg.trading_core_db_path)
        if conn is None:
            return out

        try:
            out["db_available"] = True
            tables = {
                r["name"]
                for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
            }
            max_ts = 0

            # 1. Stop-loss latch state
            if "stop_loss_state" in tables:
                sl_row = conn.execute("SELECT json FROM stop_loss_state WHERE id = 1").fetchone()
                if sl_row:
                    sl = json.loads(sl_row["json"])
                    out["stop_loss"] = {
                        "latched": bool(sl.get("latched", False)),
                        "latch_reason": sl.get("latch_reason"),
                        "latched_ms": sl.get("latched_ms"),
                    }
                    if out["stop_loss"]["latched"]:
                        out["critical_banners"].append(
                            f"STOP-LOSS LATCHED: {out['stop_loss']['latch_reason'] or 'active'}"
                        )

            # 2. Active operator control state
            if "operator_control_state" in tables:
                cs_row = conn.execute(
                    "SELECT updated_ms, json FROM operator_control_state WHERE id = 1"
                ).fetchone()
                if cs_row:
                    cs = json.loads(cs_row["json"])
                    out["control_state"] = {
                        "open_paused_global": bool(cs.get("open_paused_global", False)),
                        "paused_strategies": cs.get("paused_strategies", []),
                        "paused_accounts": cs.get("paused_accounts", []),
                        "paused_strategy_accounts": cs.get("paused_strategy_accounts", []),
                        "reduce_only_global": bool(cs.get("reduce_only_global", False)),
                        "reduce_only_strategies": cs.get("reduce_only_strategies", []),
                        "reduce_only_accounts": cs.get("reduce_only_accounts", []),
                        "reduce_only_strategy_accounts": cs.get("reduce_only_strategy_accounts", []),
                        "updated_ms": int(cs_row["updated_ms"]),
                    }
                    max_ts = max(max_ts, int(cs_row["updated_ms"]))

            # 3. Reconcile locks & unattributed records
            locks: list[dict[str, Any]] = []
            if "reconcile_locks" in tables:
                for lr in conn.execute(
                    "SELECT lock_key, reason, created_ms FROM reconcile_locks ORDER BY created_ms DESC"
                ):
                    locks.append(
                        {
                            "lock_key": str(lr["lock_key"]),
                            "reason": str(lr["reason"]),
                            "created_ms": int(lr["created_ms"]),
                        }
                    )
                    max_ts = max(max_ts, int(lr["created_ms"]))
            out["reconcile_summary"]["active_locks"] = locks
            if locks:
                out["critical_banners"].append(
                    f"RECONCILE LOCKS ACTIVE ({len(locks)}): {locks[0]['lock_key']}"
                )

            unattr_rows: list[dict[str, Any]] = []
            if "unattributed_records" in tables:
                for ur in conn.execute(
                    "SELECT id, record_type, environment, venue, account_id, record_key, reason, status, created_ms "
                    "FROM unattributed_records WHERE status = 'pending' ORDER BY created_ms DESC LIMIT 100"
                ):
                    unattr_rows.append(dict(ur))
            out["reconcile_summary"]["unattributed_count"] = len(unattr_rows)
            out["reconcile_summary"]["unattributed_records"] = unattr_rows
            if unattr_rows:
                out["critical_banners"].append(
                    f"UNATTRIBUTED RECORDS PENDING ({len(unattr_rows)})"
                )

            # 4. Accounts: baselines + general ledger totals + reconcile reports
            acct_map: dict[tuple[str, str, str], dict[str, Any]] = {}

            def ensure_acct(env: str, ven: str, aid: str) -> dict[str, Any]:
                k = (env, ven, aid)
                if k not in acct_map:
                    acct_map[k] = {
                        "account_key": f"{env}:{ven}:{aid}",
                        "environment": env,
                        "execution_class": self._exec_class(env),
                        "venue": ven,
                        "account_id": aid,
                        "baselines": [],
                        "ledger_by_currency": {},
                        "reconcile_clean": True,
                        "new_risk_restricted": False,
                        "balance_status": "unknown",
                        "discrepancies": [],
                        "checked_ms": 0,
                    }
                return acct_map[k]

            if "account_balance_baselines" in tables:
                for br in conn.execute("SELECT * FROM account_balance_baselines"):
                    a = ensure_acct(str(br["environment"]), str(br["venue"]), str(br["account_id"]))
                    bl = json.loads(br["json"])
                    a["baselines"].append(
                        {
                            "currency": str(br["currency"]),
                            "baseline_balance_usd": self._raw_to_usd(bl.get("baseline_balance", 0)),
                            "basis": bl.get("basis", "unknown"),
                            "scope": bl.get("scope", "unknown"),
                            "baseline_ts_ms": int(br["baseline_ts_ms"]),
                            "cutoff_ts_ms": int(br["cutoff_ts_ms"]),
                        }
                    )
                    max_ts = max(max_ts, int(br["baseline_ts_ms"]))

            if "account_ledger_entries" in tables:
                for lr in conn.execute(
                    "SELECT environment, venue, account_id, currency, event_type, amount_raw, event_ts_ms "
                    "FROM account_ledger_entries"
                ):
                    a = ensure_acct(str(lr["environment"]), str(lr["venue"]), str(lr["account_id"]))
                    cur = str(lr["currency"])
                    cb = a["ledger_by_currency"].setdefault(
                        cur,
                        {
                            "trade_pnl_usd": 0.0,
                            "fees_usd": 0.0,
                            "settled_funding_usd": 0.0,
                            "rebates_usd": 0.0,
                            "transfers_usd": 0.0,
                            "adjustments_usd": 0.0,
                            "net_usd": 0.0,
                        },
                    )
                    val = self._raw_to_usd(lr["amount_raw"])
                    et = str(lr["event_type"])
                    if et == "trade_fill":
                        cb["trade_pnl_usd"] = round(cb["trade_pnl_usd"] + val, 8)
                    elif et == "fee":
                        cb["fees_usd"] = round(cb["fees_usd"] + val, 8)
                    elif et == "funding_settlement":
                        cb["settled_funding_usd"] = round(cb["settled_funding_usd"] + val, 8)
                    elif et == "rebate":
                        cb["rebates_usd"] = round(cb["rebates_usd"] + val, 8)
                    elif et == "transfer":
                        cb["transfers_usd"] = round(cb["transfers_usd"] + val, 8)
                    elif et == "adjustment":
                        cb["adjustments_usd"] = round(cb["adjustments_usd"] + val, 8)
                    cb["net_usd"] = round(cb["net_usd"] + val, 8)
                    max_ts = max(max_ts, int(lr["event_ts_ms"]))

            if "account_reconcile_reports" in tables:
                for rr in conn.execute("SELECT * FROM account_reconcile_reports"):
                    a = ensure_acct(str(rr["environment"]), str(rr["venue"]), str(rr["account_id"]))
                    parsed = json.loads(rr["json"])
                    a["reconcile_clean"] = bool(rr["is_clean"])
                    a["new_risk_restricted"] = bool(rr["new_risk_restricted"])
                    a["balance_status"] = parsed.get("balance_status", "unknown")
                    a["discrepancies"] = parsed.get("discrepancies", [])
                    a["checked_ms"] = int(rr["checked_ms"])
                    max_ts = max(max_ts, int(rr["checked_ms"]))
                    if a["reconcile_clean"]:
                        out["reconcile_summary"]["clean_accounts"] += 1
                    else:
                        out["reconcile_summary"]["restricted_accounts"] += 1
                        out["critical_banners"].append(
                            f"ACCOUNT RECONCILE DIFF ({a['account_key']}): {len(a['discrepancies'])} discrepancy(ies)"
                        )

            out["accounts"] = sorted(acct_map.values(), key=lambda x: x["account_key"])

            # 5. Strategy PnL summary (from strategy_subledger_entries)
            strat_map: dict[tuple[str, str, str], dict[str, Any]] = {}
            if "strategy_subledger_entries" in tables:
                for sr in conn.execute(
                    "SELECT environment, strategy_instance_id, pair_id, source_event_type, source_event_id, "
                    "currency, amount_raw, event_ts_ms FROM strategy_subledger_entries"
                ):
                    env = str(sr["environment"])
                    sid = str(sr["strategy_instance_id"]) or "default_strategy"
                    cur = str(sr["currency"])
                    k = (env, sid, cur)
                    if k not in strat_map:
                        strat_map[k] = {
                            "strategy_instance_id": sid,
                            "environment": env,
                            "execution_class": self._exec_class(env),
                            "currency": cur,
                            "trade_pnl_usd": 0.0,
                            "fees_usd": 0.0,
                            "settled_funding_usd": 0.0,
                            "rebates_usd": 0.0,
                            "net_realized_usd": 0.0,
                            "_pairs": set(),
                            "_fills": set(),
                            "_settlements": set(),
                        }
                    s = strat_map[k]
                    val = self._raw_to_usd(sr["amount_raw"])
                    st = str(sr["source_event_type"])
                    if st == "trade_fill":
                        s["trade_pnl_usd"] = round(s["trade_pnl_usd"] + val, 8)
                        s["_fills"].add(str(sr["source_event_id"]))
                    elif st == "fee":
                        s["fees_usd"] = round(s["fees_usd"] + val, 8)
                        s["_fills"].add(str(sr["source_event_id"]))
                    elif st == "funding_settlement":
                        s["settled_funding_usd"] = round(s["settled_funding_usd"] + val, 8)
                        s["_settlements"].add(str(sr["source_event_id"]))
                    elif st == "rebate":
                        s["rebates_usd"] = round(s["rebates_usd"] + val, 8)
                    s["net_realized_usd"] = round(s["net_realized_usd"] + val, 8)
                    s["_pairs"].add(str(sr["pair_id"]))
                    max_ts = max(max_ts, int(sr["event_ts_ms"]))

            strat_list = []
            for s in strat_map.values():
                strat_list.append(
                    {
                        "strategy_instance_id": s["strategy_instance_id"],
                        "environment": s["environment"],
                        "execution_class": s["execution_class"],
                        "currency": s["currency"],
                        "trade_pnl_usd": s["trade_pnl_usd"],
                        "fees_usd": s["fees_usd"],
                        "settled_funding_usd": s["settled_funding_usd"],
                        "rebates_usd": s["rebates_usd"],
                        "net_realized_usd": s["net_realized_usd"],
                        "pair_count": len(s["_pairs"]),
                        "fill_count": len(s["_fills"]),
                        "settlement_count": len(s["_settlements"]),
                    }
                )
            out["strategies"] = sorted(
                strat_list, key=lambda x: (x["execution_class"], x["strategy_instance_id"])
            )

            # 6. Arbitrage pairs & unhedged risk
            pairs_list: list[dict[str, Any]] = []
            unhedged_pairs: list[dict[str, Any]] = []
            max_unhedged_ms = 0
            if "positions" in tables:
                for pr in conn.execute("SELECT * FROM positions ORDER BY updated_ms DESC"):
                    p = json.loads(pr["json"])
                    long_q = self._raw_to_usd(p.get("long_qty", 0))
                    short_q = self._raw_to_usd(p.get("short_qty", 0))
                    net_q = round(long_q - short_q, 8)
                    unhedged_since = p.get("unhedged_since_ms")
                    is_unhedged = abs(net_q) > 1e-9
                    upd = int(pr["updated_ms"])
                    max_ts = max(max_ts, upd)
                    ref_now = max(now_ms, upd)
                    unhedged_ms = (
                        max(0, ref_now - int(unhedged_since))
                        if (is_unhedged and unhedged_since)
                        else 0
                    )
                    env = str(pr["long_environment"] or pr["short_environment"] or "default")
                    row_d = {
                        "pair_id": str(pr["pair_id"]),
                        "strategy_instance_id": str(pr["strategy_instance_id"]),
                        "run_id": str(pr["run_id"]),
                        "symbol": str(p.get("symbol", "")),
                        "environment": env,
                        "execution_class": self._exec_class(env),
                        "long_venue": str(p.get("long_venue", "")).lower(),
                        "short_venue": str(p.get("short_venue", "")).lower(),
                        "long_account_id": str(pr["long_account_id"]),
                        "short_account_id": str(pr["short_account_id"]),
                        "long_qty": long_q,
                        "short_qty": short_q,
                        "net_exposure_qty": net_q,
                        "state": str(p.get("state", "Unknown")),
                        "is_unhedged": is_unhedged,
                        "unhedged_since_ms": unhedged_since,
                        "unhedged_duration_ms": unhedged_ms,
                        "accrued_funding_usd": self._raw_to_usd(p.get("accrued_funding_usd", 0)),
                        "updated_ms": upd,
                    }
                    pairs_list.append(row_d)
                    if is_unhedged:
                        unhedged_pairs.append(row_d)
                        max_unhedged_ms = max(max_unhedged_ms, unhedged_ms)

            out["pairs"] = pairs_list
            out["unhedged_risk"] = {
                "count": len(unhedged_pairs),
                "max_unhedged_ms": max_unhedged_ms,
                "pairs": [
                    {
                        "pair_id": p["pair_id"],
                        "symbol": p["symbol"],
                        "net_exposure_qty": p["net_exposure_qty"],
                        "unhedged_duration_ms": p["unhedged_duration_ms"],
                    }
                    for p in unhedged_pairs
                ],
            }
            if unhedged_pairs:
                out["critical_banners"].append(
                    f"UNHEDGED EXPOSURE ({len(unhedged_pairs)} pair(s), max {max_unhedged_ms}ms)"
                )

            # 7. Recent unrecovered feed disconnects from risk_events (R13)
            if "risk_events" in tables:
                disc_rows = []
                latest_recovery_seq = 0
                latest_active_disc_seq = 0
                latest_active_disc_ts = 0
                for rr in conn.execute(
                    "SELECT seq, event_type, detail, ts_ms FROM risk_events "
                    "WHERE event_type LIKE '%DISCONNECT%' "
                    "   OR event_type LIKE '%QUARANTINE%' "
                    "   OR event_type LIKE '%RECONNECT%' "
                    "   OR event_type LIKE '%FEED_RECOVER%' "
                    "ORDER BY seq DESC LIMIT 50"
                ):
                    et = str(rr["event_type"]).upper()
                    seq_i = int(rr["seq"])
                    ts_i = int(rr["ts_ms"])
                    max_ts = max(max_ts, ts_i)
                    is_recovery = (
                        "CLEARED" in et
                        or "RECONNECT" in et
                        or "RECOVER" in et
                    )
                    if is_recovery:
                        latest_recovery_seq = max(latest_recovery_seq, seq_i)
                        continue
                    if len(disc_rows) < 20:
                        disc_rows.append(dict(rr))
                    if seq_i > latest_active_disc_seq:
                        latest_active_disc_seq = seq_i
                        latest_active_disc_ts = ts_i
                ref_ts = max_ts if max_ts > 0 else now_ms
                recent_window_ms = 300_000
                active_disconnected = (
                    latest_active_disc_seq > latest_recovery_seq
                    and latest_active_disc_ts > 0
                    and (ref_ts - latest_active_disc_ts) <= recent_window_ms
                )
                out["feed_status"] = {
                    "disconnected": active_disconnected,
                    "recent_disconnects": disc_rows,
                }

            out["data_ts_ms"] = max_ts
            out["data_age_ms"] = max(0, now_ms - max_ts) if max_ts > 0 else None
            return out
        finally:
            conn.close()

    def get_strategy_trace(
        self,
        strategy_instance_id: str,
        *,
        pair_id: str = "",
        environment: str = "",
        currency: str = "",
        limit: int = 200,
    ) -> dict[str, Any]:
        """
        Trace any strategy's PnL directly to its exact sub-ledger postings, dual-leg fills,
        and raw funding settlement vouchers (`raw_voucher_json`), optionally scoped by
        `environment`, `currency`, and `pair_id`.
        """
        out: dict[str, Any] = {
            "strategy_instance_id": strategy_instance_id,
            "pair_id_filter": pair_id,
            "environment_filter": environment,
            "currency_filter": currency,
            "subledger_entries": [],
            "fills": [],
            "funding_vouchers": [],
        }
        conn = _open_sqlite_ro(self.cfg.trading_core_db_path)
        if conn is None:
            return out
        try:
            tables = {
                r["name"]
                for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
            }
            if "strategy_subledger_entries" not in tables:
                return out

            q = [
                "SELECT * FROM strategy_subledger_entries WHERE strategy_instance_id = ?"
            ]
            params: list[Any] = [strategy_instance_id]
            if pair_id:
                q.append("AND pair_id = ?")
                params.append(pair_id)
            if environment:
                q.append("AND environment = ?")
                params.append(environment)
            if currency:
                q.append("AND UPPER(currency) = UPPER(?)")
                params.append(currency)
            q.append("ORDER BY event_ts_ms DESC, entry_id DESC LIMIT ?")
            params.append(limit)

            fill_keys: set[tuple[str, str, str, str]] = set()
            settle_keys: set[tuple[str, str, str, str]] = set()

            for r in conn.execute(" ".join(q), params):
                env = str(r["environment"])
                ven = str(r["venue"])
                aid = str(r["account_id"])
                src_type = str(r["source_event_type"])
                src_id = str(r["source_event_id"])
                out["subledger_entries"].append(
                    {
                        "entry_id": str(r["entry_id"]),
                        "account_key": f"{env}:{ven}:{aid}",
                        "source_event_type": src_type,
                        "source_event_id": src_id,
                        "pair_id": str(r["pair_id"]),
                        "leg_id": str(r["leg_id"]),
                        "symbol": str(r["symbol"]),
                        "currency": str(r["currency"]),
                        "amount_usd": self._raw_to_usd(r["amount_raw"]),
                        "event_ts_ms": int(r["event_ts_ms"]),
                        "rule_version": str(r["rule_version"]),
                    }
                )
                if src_type in ("trade_fill", "fee"):
                    fill_keys.add((env, ven, aid, src_id))
                elif src_type == "funding_settlement":
                    settle_keys.add((env, ven, aid, src_id))

            # Also pull all fills explicitly attributed to this strategy via fill_attributions
            if "fill_attributions" in tables:
                aq = "SELECT environment, venue, account_id, fill_id FROM fill_attributions WHERE strategy_instance_id = ?"
                ap: list[Any] = [strategy_instance_id]
                if pair_id:
                    aq += " AND pair_id = ?"
                    ap.append(pair_id)
                if environment:
                    aq += " AND environment = ?"
                    ap.append(environment)
                if currency:
                    aq += " AND UPPER(currency) = UPPER(?)"
                    ap.append(currency)
                for ar in conn.execute(aq, ap):
                    fill_keys.add(
                        (str(ar["environment"]), str(ar["venue"]), str(ar["account_id"]), str(ar["fill_id"]))
                    )

            if "fills" in tables:
                for env, ven, aid, fid in sorted(fill_keys):
                    fr = conn.execute(
                        "SELECT * FROM fills WHERE environment = ? AND venue = ? AND account_id = ? AND fill_id = ?",
                        (env, ven, aid, fid),
                    ).fetchone()
                    if fr:
                        parsed = json.loads(fr["json"])
                        out["fills"].append(
                            {
                                "account_key": f"{env}:{ven}:{aid}",
                                "fill_id": fid,
                                "client_order_id": fr["client_order_id"],
                                "exchange_order_id": fr["exchange_order_id"],
                                "pair_id": fr["pair_id"],
                                "symbol": str(fr["symbol"]),
                                "side": str(parsed.get("side", "")),
                                "qty": self._raw_to_usd(parsed.get("qty", 0)),
                                "price": self._raw_to_usd(parsed.get("price", 0)),
                                "fee_status": parsed.get("fee_status"),
                                "settle_ts_ms": int(fr["settle_ts_ms"]),
                            }
                        )
                out["fills"].sort(key=lambda x: x["settle_ts_ms"], reverse=True)

            if "funding_allocations" in tables:
                for env, ven, aid, sid in sorted(settle_keys):
                    ar = conn.execute(
                        "SELECT * FROM funding_allocations WHERE environment = ? AND venue = ? AND account_id = ? AND settlement_id = ?",
                        (env, ven, aid, sid),
                    ).fetchone()
                    if ar:
                        parsed = json.loads(ar["json"])
                        out["funding_vouchers"].append(
                            {
                                "account_key": f"{env}:{ven}:{aid}",
                                "settlement_id": sid,
                                "symbol": str(ar["symbol"]),
                                "currency": str(ar["currency"]),
                                "settle_ts_ms": int(ar["settle_ts_ms"]),
                                "raw_amount_usd": self._raw_to_usd(ar["raw_amount_raw"]),
                                "unattributed_amount_usd": self._raw_to_usd(
                                    ar["unattributed_amount_raw"]
                                ),
                                "rule_version": str(ar["rule_version"]),
                                "revision": int(parsed.get("revision", 1)),
                                "raw_voucher_json": str(ar["raw_voucher_json"]),
                            }
                        )
                out["funding_vouchers"].sort(key=lambda x: x["settle_ts_ms"], reverse=True)

            return out
        finally:
            conn.close()

    def get_fills_and_vouchers(
        self,
        *,
        strategy_instance_id: str = "",
        pair_id: str = "",
        venue: str = "",
        limit: int = 200,
    ) -> dict[str, Any]:
        """Return dual-leg fills and raw funding settlement vouchers from Rust `trading-core` SQLite."""
        fills_out: list[dict[str, Any]] = []
        vouchers_out: list[dict[str, Any]] = []
        conn = _open_sqlite_ro(self.cfg.trading_core_db_path)
        if conn is None:
            return {"fills": fills_out, "funding_vouchers": vouchers_out}
        try:
            tables = {
                r["name"]
                for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
            }
            if "fills" in tables:
                q = [
                    "SELECT f.*, COALESCE(a.strategy_instance_id, '') AS strat_id, COALESCE(a.leg_id, '') AS leg_id "
                    "FROM fills f LEFT JOIN fill_attributions a "
                    "ON f.environment = a.environment AND f.venue = a.venue AND f.account_id = a.account_id AND f.fill_id = a.fill_id "
                    "WHERE 1=1"
                ]
                params: list[Any] = []
                if strategy_instance_id:
                    q.append("AND a.strategy_instance_id = ?")
                    params.append(strategy_instance_id)
                if pair_id:
                    q.append("AND (f.pair_id = ? OR a.pair_id = ?)")
                    params.extend([pair_id, pair_id])
                if venue:
                    q.append("AND f.venue = ?")
                    params.append(venue.lower())
                q.append("ORDER BY f.settle_ts_ms DESC LIMIT ?")
                params.append(limit)
                for fr in conn.execute(" ".join(q), params):
                    parsed = json.loads(fr["json"])
                    fills_out.append(
                        {
                            "account_key": f"{fr['environment']}:{fr['venue']}:{fr['account_id']}",
                            "execution_class": self._exec_class(str(fr["environment"])),
                            "fill_id": str(fr["fill_id"]),
                            "strategy_instance_id": str(fr["strat_id"]),
                            "pair_id": fr["pair_id"],
                            "leg_id": str(fr["leg_id"]),
                            "symbol": str(fr["symbol"]),
                            "venue": str(fr["venue"]),
                            "side": str(parsed.get("side", "")),
                            "qty": self._raw_to_usd(parsed.get("qty", 0)),
                            "price": self._raw_to_usd(parsed.get("price", 0)),
                            "fee_status": parsed.get("fee_status"),
                            "settle_ts_ms": int(fr["settle_ts_ms"]),
                        }
                    )

            if "funding_allocations" in tables:
                vq = ["SELECT fa.* FROM funding_allocations fa WHERE 1=1"]
                vparams: list[Any] = []
                if venue:
                    vq.append("AND fa.venue = ?")
                    vparams.append(venue.lower())
                if (strategy_instance_id or pair_id) and "strategy_subledger_entries" in tables:
                    sub_conds = [
                        "s.environment = fa.environment",
                        "s.venue = fa.venue",
                        "s.account_id = fa.account_id",
                        "s.source_event_type = 'funding_settlement'",
                        "s.source_event_id = fa.settlement_id",
                    ]
                    if strategy_instance_id:
                        sub_conds.append("s.strategy_instance_id = ?")
                        vparams.append(strategy_instance_id)
                    if pair_id:
                        sub_conds.append("s.pair_id = ?")
                        vparams.append(pair_id)
                    vq.append(
                        "AND EXISTS (SELECT 1 FROM strategy_subledger_entries s WHERE "
                        + " AND ".join(sub_conds)
                        + ")"
                    )
                vq.append("ORDER BY fa.settle_ts_ms DESC LIMIT ?")
                vparams.append(limit)
                for vr in conn.execute(" ".join(vq), vparams):
                    parsed = json.loads(vr["json"])
                    vouchers_out.append(
                        {
                            "account_key": f"{vr['environment']}:{vr['venue']}:{vr['account_id']}",
                            "execution_class": self._exec_class(str(vr["environment"])),
                            "settlement_id": str(vr["settlement_id"]),
                            "symbol": str(vr["symbol"]),
                            "currency": str(vr["currency"]),
                            "settle_ts_ms": int(vr["settle_ts_ms"]),
                            "raw_amount_usd": self._raw_to_usd(vr["raw_amount_raw"]),
                            "unattributed_amount_usd": self._raw_to_usd(vr["unattributed_amount_raw"]),
                            "rule_version": str(vr["rule_version"]),
                            "revision": int(parsed.get("revision", 1)),
                            "raw_voucher_json": str(vr["raw_voucher_json"]),
                        }
                    )
            return {"fills": fills_out, "funding_vouchers": vouchers_out}
        finally:
            conn.close()
