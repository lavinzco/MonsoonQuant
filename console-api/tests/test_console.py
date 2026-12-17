"""Unit tests for dual Discord Webhook routing, dedup cooldown, and unified SQLite/JSONL store."""
import asyncio
import json
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from config import ConsoleConfig
from discord_notifier import DiscordNotifier
from store import ConsoleStore, SseHub


class TestConsoleAndDiscord(unittest.TestCase):
    def test_dual_webhook_routing_and_fallback(self) -> None:
        n_both = DiscordNotifier("https://discord.com/api/webhooks/1/trades", "https://discord.com/api/webhooks/2/alerts")
        self.assertEqual(n_both.resolve_url("trades"), "https://discord.com/api/webhooks/1/trades")
        self.assertEqual(n_both.resolve_url("alerts"), "https://discord.com/api/webhooks/2/alerts")

        n_single = DiscordNotifier("https://discord.com/api/webhooks/1/shared", "")
        self.assertEqual(n_single.resolve_url("trades"), "https://discord.com/api/webhooks/1/shared")
        self.assertEqual(n_single.resolve_url("alerts"), "https://discord.com/api/webhooks/1/shared")

    def test_alert_dedup_cooldown(self) -> None:
        async def _run():
            n = DiscordNotifier("https://example.invalid/wh", alert_cooldown_s=60.0, min_interval_s=0.0)
            resp = AsyncMock()
            resp.status_code = 204
            n._client.post = AsyncMock(return_value=resp)

            r1 = await n.notify_alert("qfex", "STOP_LOSS", "breached", "CRITICAL", dedup_key="sl:1")
            r2 = await n.notify_alert("qfex", "STOP_LOSS", "breached", "CRITICAL", dedup_key="sl:1")
            self.assertTrue(r1.ok)
            self.assertEqual(r2.error, "dedup_suppressed")
            self.assertEqual(n._client.post.call_count, 1)
            await n.close()

        asyncio.run(_run())

    def test_unified_store_and_cursor_idempotency(self) -> None:
        async def _run():
            with tempfile.TemporaryDirectory() as td:
                root = Path(td)
                db_path = root / "qfex.db"
                conn = sqlite3.connect(db_path)
                conn.executescript("""
                    CREATE TABLE fills (trade_id TEXT PRIMARY KEY, session_id TEXT, ts_ms INTEGER, order_id TEXT,
                        client_order_id TEXT, symbol TEXT, side TEXT, role TEXT, reduce_only INTEGER,
                        price REAL, qty REAL, notional_usd REAL, fee_usd REAL, mid_at_fill REAL);
                    CREATE TABLE markouts (trade_id TEXT, horizon_secs INTEGER, session_id TEXT, ts_ms INTEGER,
                        symbol TEXT, side TEXT, fill_price REAL, qty REAL, ref_mid REAL, markout_bps REAL, markout_usd REAL);
                    CREATE TABLE risk_events (id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT, ts_ms INTEGER,
                        event_type TEXT, symbol TEXT, severity TEXT, reason TEXT, details_json TEXT);
                    CREATE TABLE account_snapshots (id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT, ts_ms INTEGER,
                        equity_usd REAL, realised_pnl_usd REAL, unrealised_pnl_usd REAL, net_funding_usd REAL,
                        positions_json TEXT, summary_json TEXT);
                    INSERT INTO fills VALUES ('t1','s1',1700000001000,'o1','c1','NBIS-USD','BUY','MAKER',0,50.0,0.7,35.0,0.0,50.01);
                    INSERT INTO markouts VALUES ('t1',5,'s1',1700000006000,'NBIS-USD','BUY',50.0,0.7,50.05,8.0,0.028);
                    INSERT INTO risk_events (session_id,ts_ms,event_type,symbol,severity,reason,details_json)
                        VALUES ('s1',1700000002000,'STOP_LOSS','ALL','CRITICAL','dd>=6','{}');
                    INSERT INTO account_snapshots (session_id,ts_ms,equity_usd,realised_pnl_usd,unrealised_pnl_usd,net_funding_usd,positions_json,summary_json)
                        VALUES ('s1',1700000003000,301.25,1.25,0.0,0.0,'{"NBIS-USD":"0.7"}','{}');
                """)
                conn.commit()
                conn.close()

                runs_dir = root / "runs" / "live_1"
                runs_dir.mkdir(parents=True)
                ev_file = runs_dir / "events_1.jsonl"
                ev_file.write_text(
                    json.dumps({
                        "ts_ns": 1700000004000000000, "ts_utc": "2026-12-17T14:30:05Z",
                        "event": "closed_trade", "trade_id": "open-NVDA-1", "symbol": "NVDA",
                        "direction": -1, "qty": "0.5", "hold_s": 4.2, "gross_usd": 0.25,
                        "fee_usd": 0.03, "net_usd": 0.22, "reason": "reverted", "rx_ack_ms": 180, "ax_ack_ms": 42,
                    }) + "\n",
                    encoding="utf-8",
                )

                cfg = ConsoleConfig(
                    host="127.0.0.1", port=8787,
                    trades_webhook_url="https://example.invalid/trades",
                    alerts_webhook_url="https://example.invalid/alerts",
                    alert_mention="@here", alert_cooldown_s=60.0, push_qfex_fills=True,
                    qfex_db_path=db_path, qfex_stop_loss_path=root / "sl.json",
                    risex_runs_dir=root / "runs", cursor_file=root / "cursor.json",
                    web_dist_dir=root / "dist", poll_interval_s=1.0,
                )
                notifier = DiscordNotifier(cfg.trades_webhook_url, cfg.alerts_webhook_url, min_interval_s=0.0)
                resp = AsyncMock()
                resp.status_code = 204
                notifier._client.post = AsyncMock(return_value=resp)

                store = ConsoleStore(cfg, notifier, SseHub())
                n1 = await store.poll_once(notify=True)
                self.assertEqual(n1, 3)  # 1 qfex fill + 1 qfex risk + 1 risex closed_trade
                self.assertEqual(notifier._client.post.call_count, 3)

                # Second poll with no new data must send 0 duplicate notifications
                n2 = await store.poll_once(notify=True)
                self.assertEqual(n2, 0)
                self.assertEqual(notifier._client.post.call_count, 3)

                trades = store.get_trades()
                self.assertEqual(len(trades), 2)
                mo = store.get_markout_and_equity()
                self.assertEqual(mo["markout_buckets"][0]["m5_bps"], 8.0)
                await notifier.close()

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main()
