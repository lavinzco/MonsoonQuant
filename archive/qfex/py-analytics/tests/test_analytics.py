"""Unit tests for py-analytics (loader, organizer, review, markdown/html reporting)."""

from __future__ import annotations

import csv
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from qfex_analytics.cli import main as cli_main
from qfex_analytics.loader import load_dataset
from qfex_analytics.organizer import classify_session_bucket, organize_dataset, upsert_daily_summary_csv
from qfex_analytics.report import render_html, render_markdown
from qfex_analytics.review import compute_review


class AnalyticsTests(unittest.TestCase):
    def test_us_eastern_session_classifier_dst_and_weekend(self) -> None:
        # 2026-07-06 14:00 UTC = Mon 10:00 EDT -> US Open Hr
        self.assertEqual(classify_session_bucket(1783346400000), "US Open Hr (09:30-10:30 ET)")
        # 2026-12-16 16:00 UTC = Wed 11:00 EST -> US Core
        self.assertEqual(classify_session_bucket(1797436800000), "US Core (10:30-15:00 ET)")
        # 2026-12-13 18:00 UTC = Sun 13:00 EST -> Weekend Closed
        self.assertEqual(classify_session_bucket(1797184800000), "Weekend Closed")

    def test_jsonl_dedup_organize_and_report(self) -> None:
        events = [
            {"event": "session_start", "ts_ms": 1797436800000, "session_id": "s1", "network": "mainnet", "symbols": ["NBIS-USD"]},
            {"event": "ledger_summary", "ts_ms": 1797436800000, "session_id": "s1", "equity_usd": "300.00", "realised_pnl_usd": "0", "unrealised_pnl_usd": "0", "net_funding_usd": "0", "lighter_valid_ticks": 100, "lighter_invalid_ticks": 0},
            {"event": "fill", "ts_ms": 1797436805000, "session_id": "s1", "trade_id": "t1", "symbol": "NBIS-USD", "side": "BUY", "role": "MAKER", "price": "35.00", "size": "1.0", "notional_usd": "35.0", "fee_usd": "0", "spread_capture_bps": "4.0", "spread_capture_usd": "0.014", "position_effect": "open", "age_bucket": "100_499ms"},
            # Duplicate trade_id must be ignored
            {"event": "fill", "ts_ms": 1797436805000, "session_id": "s1", "trade_id": "t1", "symbol": "NBIS-USD", "side": "BUY", "role": "MAKER", "price": "35.00", "size": "1.0", "notional_usd": "35.0", "fee_usd": "0", "spread_capture_bps": "4.0", "spread_capture_usd": "0.014", "position_effect": "open", "age_bucket": "100_499ms"},
            {"event": "markout", "ts_ms": 1797436810000, "session_id": "s1", "trade_id": "t1", "horizon_secs": 5, "symbol": "NBIS-USD", "side": "BUY", "fill_price": "35.00", "size": "1.0", "markout_usd": "0.021", "markout_bps": "6.0", "position_effect": "open", "age_bucket": "100_499ms"},
            {"event": "ledger_summary", "ts_ms": 1797436860000, "session_id": "s1", "equity_usd": "300.02", "realised_pnl_usd": "0.02", "unrealised_pnl_usd": "0", "net_funding_usd": "0", "lighter_valid_ticks": 200, "lighter_invalid_ticks": 2, "lighter_jump_cancels": 3},
        ]
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            ledger = root / "ledger_mainnet.jsonl"
            ledger.write_text("\n".join(json.dumps(e) for e in events) + "\n", encoding="utf-8")

            ds = load_dataset(ledger_paths=[ledger])
            self.assertEqual(len(ds.fills), 1)
            metrics = compute_review(ds)
            self.assertAlmostEqual(metrics["overview"]["equity_delta_usd"], 0.02, places=6)
            self.assertAlmostEqual(metrics["markout_overall"][5]["bps"], 6.0, places=3)

            written = organize_dataset(ds, root / "out", metrics=metrics)
            # Calling organize twice must keep daily_summary.csv idempotent (1 row).
            organize_dataset(ds, root / "out", metrics=metrics)
            with (root / "out" / "organized" / "daily_summary.csv").open("r", encoding="utf-8") as fh:
                rows = list(csv.DictReader(fh))
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["fills_count"], "1")

            md = render_markdown(metrics)
            html_doc = render_html(metrics, ds)
            self.assertIn("NBIS-USD", md)
            self.assertIn("US Core (10:30-15:00 ET)", md)
            self.assertIn("<!DOCTYPE html>", html_doc)
            self.assertIn("Equity Curve", html_doc)
            self.assertIn("fills_csv", written)

    def test_cli_self_test(self) -> None:
        self.assertEqual(cli_main(["self-test"]), 0)

    def test_multi_session_counter_summation_and_spread_capture_denominator(self) -> None:
        events = [
            # Session 1
            {"event": "session_start", "ts_ms": 1797436800000, "session_id": "s1", "network": "mainnet", "mode": "live", "symbols": ["NBIS-USD"]},
            {"event": "fill", "ts_ms": 1797436805000, "session_id": "s1", "trade_id": "t1", "symbol": "NBIS-USD", "side": "BUY", "role": "MAKER", "price": "35.00", "size": "1.0", "notional_usd": "35.0", "fee_usd": "0", "spread_capture_bps": "4.0", "spread_capture_usd": "0.014", "position_effect": "open", "age_bucket": "100_499ms"},
            # Snapshot-recovered fill has no spread_capture_usd; must NOT dilute spread_capture_bps denominator.
            {"event": "fill", "ts_ms": 1797436806000, "session_id": "s1", "trade_id": "t2", "symbol": "NBIS-USD", "side": "SELL", "role": "MAKER", "price": "35.00", "size": "1.0", "notional_usd": "35.0", "fee_usd": "0", "from_snapshot": True, "spread_capture_bps": None, "spread_capture_usd": None, "position_effect": "reduce", "age_bucket": "unknown"},
            {"event": "ledger_summary", "ts_ms": 1797436860000, "session_id": "s1", "equity_usd": "300.01", "lighter_valid_ticks": 100, "lighter_invalid_ticks": 5, "lighter_jump_cancels": 4, "basis_defends": 2, "reject_alo_cross": 1, "order_lifecycle": {"NBIS-USD": {"sent": 10, "filled_orders": 2, "cancel_reasons": {"emergency": 4}}}},
            # Session 2 (restart resets per-process counters)
            {"event": "session_start", "ts_ms": 1797436900000, "session_id": "s2", "network": "mainnet", "mode": "live", "symbols": ["NBIS-USD"]},
            {"event": "ledger_summary", "ts_ms": 1797436960000, "session_id": "s2", "equity_usd": "300.05", "lighter_valid_ticks": 50, "lighter_invalid_ticks": 0, "lighter_jump_cancels": 3, "basis_defends": 1, "reject_alo_cross": 2, "order_lifecycle": {"NBIS-USD": {"sent": 5, "filled_orders": 1, "cancel_reasons": {"emergency": 3}}}},
        ]
        with tempfile.TemporaryDirectory() as td:
            ledger = Path(td) / "ledger_mainnet.jsonl"
            ledger.write_text("\n".join(json.dumps(e) for e in events) + "\n", encoding="utf-8")
            ds = load_dataset(ledger_paths=[ledger], network="mainnet")
            metrics = compute_review(ds)

            # Volume counts both fills ($70), but spread_capture_bps only uses the $35 attributed fill -> 4.0 bps.
            self.assertAlmostEqual(metrics["overview"]["volume_usd"], 70.0, places=6)
            self.assertAlmostEqual(metrics["overview"]["spread_capture_bps"], 4.0, places=4)
            self.assertAlmostEqual(metrics["by_symbol"][0]["spread_capture_bps"], 4.0, places=4)

            # Multi-session counters must be summed across s1 + s2.
            dr = metrics["defense_and_risk"]
            self.assertEqual(dr["lighter_valid_ticks"], 150)
            self.assertEqual(dr["lighter_invalid_ticks"], 5)
            self.assertEqual(dr["lighter_jump_cancels"], 7)
            self.assertEqual(dr["basis_defends"], 3)
            self.assertEqual(dr["reject_alo_cross"], 3)
            ol = metrics["order_lifecycle"]
            self.assertEqual(ol["orders_total"], 15)
            self.assertEqual(ol["filled_orders"], 3)
            self.assertEqual(ol["cancel_reasons"]["emergency"], 7)

    def test_sqlite_network_and_mode_filtering_isolates_paper_from_mainnet(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db = Path(td) / "mixed.db"
            conn = sqlite3.connect(db)
            conn.executescript(
                """
                CREATE TABLE sessions (session_id TEXT PRIMARY KEY, network TEXT, mode TEXT, started_ms INTEGER, git_commit TEXT, dirty INTEGER, strategy_version TEXT, config_hash TEXT, symbols_json TEXT);
                CREATE TABLE orders (client_order_id TEXT PRIMARY KEY, session_id TEXT, order_id TEXT, symbol TEXT, side TEXT, order_type TEXT, price TEXT, qty TEXT, filled_qty TEXT, reduce_only INTEGER, status TEXT, created_ms INTEGER, updated_ms INTEGER, last_reason TEXT);
                CREATE TABLE order_events (id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT, ts_ms INTEGER, client_order_id TEXT, order_id TEXT, symbol TEXT, side TEXT, status TEXT, price TEXT, qty TEXT, filled_qty TEXT, reduce_only INTEGER, reason TEXT);
                CREATE TABLE fills (trade_id TEXT PRIMARY KEY, session_id TEXT, ts_ms INTEGER, order_id TEXT, client_order_id TEXT, symbol TEXT, side TEXT, role TEXT, reduce_only INTEGER, price REAL, qty REAL, notional_usd REAL, fee_usd REAL, mid_at_fill REAL, lighter_mid_at_fill REAL, spread_capture_bps REAL, spread_capture_usd REAL, position_effect TEXT, inventory_before REAL, inventory_after REAL, holding_secs INTEGER, order_age_ms INTEGER, age_bucket TEXT, cancel_pending INTEGER, from_snapshot INTEGER, qfex_spread_bps REAL, qfex_age_ms INTEGER, lighter_spread_bps REAL, lighter_age_ms INTEGER, basis_bps REAL, basis_ema_bps REAL, lighter_ret_50ms_bps REAL, lighter_ret_150ms_bps REAL, lighter_ret_500ms_bps REAL, raw_json TEXT);
                CREATE TABLE markouts (trade_id TEXT, horizon_secs INTEGER, session_id TEXT, ts_ms INTEGER, symbol TEXT, side TEXT, fill_price REAL, qty REAL, ref_mid REAL, markout_bps REAL, markout_usd REAL, lighter_mid REAL, lighter_markout_bps REAL, lighter_markout_usd REAL, position_effect TEXT, age_bucket TEXT, delay_ms INTEGER, PRIMARY KEY (trade_id, horizon_secs));
                CREATE TABLE risk_events (id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT, ts_ms INTEGER, event_type TEXT, symbol TEXT, severity TEXT, reason TEXT, details_json TEXT);
                CREATE TABLE account_snapshots (id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT, ts_ms INTEGER, equity_usd REAL, realised_pnl_usd REAL, unrealised_pnl_usd REAL, net_funding_usd REAL, positions_json TEXT, summary_json TEXT);
                """
            )
            conn.execute("INSERT INTO sessions VALUES ('s-paper','paper','paper',1000,'a',0,'0.1','h','[]')")
            conn.execute("INSERT INTO sessions VALUES ('s-live','mainnet','live',2000,'a',0,'0.1','h','[]')")
            conn.execute("INSERT INTO fills VALUES ('t-paper','s-paper',1100,'o1','c1','NBIS-USD','BUY','MAKER',0,35.0,1.0,35.0,0.0,35.02,35.02,5.71,0.02,'open',0,1,0,100,'100_499ms',0,0,5,10,3,10,0,0,0,0,0,'{}')")
            conn.execute("INSERT INTO fills VALUES ('t-live','s-live',2100,'o2','c2','AMD-USD','SELL','MAKER',0,125.0,0.2,25.0,0.0,124.95,124.95,4.0,0.01,'open',0,-0.2,0,100,'100_499ms',0,0,5,10,3,10,0,0,0,0,0,'{}')")
            conn.commit()
            conn.close()

            ds_live = load_dataset(db_path=db, network="mainnet", mode="live")
            self.assertEqual([f["trade_id"] for f in ds_live.fills], ["t-live"])
            ds_paper = load_dataset(db_path=db, network="paper")
            self.assertEqual([f["trade_id"] for f in ds_paper.fills], ["t-paper"])


if __name__ == "__main__":
    unittest.main()
