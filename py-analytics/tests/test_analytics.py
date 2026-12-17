"""Unit tests for py-analytics (loader, organizer, review, markdown/html reporting)."""

from __future__ import annotations

import csv
import json
from pathlib import Path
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


if __name__ == "__main__":
    unittest.main()
