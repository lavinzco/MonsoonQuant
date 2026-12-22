#!/usr/bin/env python3
"""Unit tests for P1-2 unified ledger/PnL reconciliation and P2 ops/tradability checks."""
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

import sys
sys.path.insert(0, str(Path(__file__).resolve().parent))

import unified_reconcile as ur


class TestUnifiedReconcile(unittest.TestCase):
    def test_p1_2_idempotent_double_import_and_cbrs_pending_and_unknown_gap(self) -> None:
        ledger = ur.UnifiedLedger()
        fills = [
            ur.FillEvent(
                venue="QFEX", account="acct-1", strategy="qfex-rwa-mm", session_id="s1",
                symbol="CBRS-USD", side="SELL", qty=Decimal("0.101"), price=Decimal("120.00"),
                fee_usd=Decimal("0"), client_order_id="qf-cbrs-1", exchange_order_id="ex-1",
                trade_id="t-cbrs-1", event_ts_ms=1000, local_recv_ms=1010,
            ),
            ur.FillEvent(
                venue="QFEX", account="acct-1", strategy="qfex-rwa-mm", session_id="s1",
                symbol="NBIS-USD", side="BUY", qty=Decimal("0.138"), price=Decimal("101.51"),
                fee_usd=Decimal("0"), client_order_id="qf-nbis-1", exchange_order_id="ex-2",
                trade_id="t-nbis-1", event_ts_ms=2000, local_recv_ms=2010,
            ),
        ]
        self.assertEqual(ledger.ingest(fills), 2)
        # 同一批日志重复导入两次，成交量、费用、仓位不变
        self.assertEqual(ledger.ingest(fills), 0)

        summary = ledger.summary_by_symbol({
            "CBRS-USD": Decimal("0"),      # 交易所归零但账本缺买回 -> PENDING_RECONCILIATION
            "NBIS-USD": Decimal("0.138"),  # 匹配 -> RECONCILED_OPEN
            "GOOGL-USD": None,             # 数据断档 -> UNKNOWN（不能显示零风险）
        })
        self.assertEqual(summary["CBRS-USD"]["status"], "PENDING_RECONCILIATION")
        self.assertIsNone(summary["CBRS-USD"]["realized_pnl_usd"])
        self.assertEqual(summary["CBRS-USD"]["volume_qty"], "0.101")
        self.assertEqual(summary["NBIS-USD"]["status"], "RECONCILED_OPEN")
        self.assertEqual(summary["GOOGL-USD"]["status"], "UNKNOWN")

    def test_p1_2_missing_lighter_equity_blocks_portfolio_net_pnl(self) -> None:
        # 复测昨晚 QFEX 权益 -$1.0941、套利估值 +$0.1812，缺少 Lighter 权益时禁止输出组合净收益
        report = ur.reconcile_daily_accounts(
            venues=[
                ur.VenueEquitySnapshot("QFEX", "shared-1", Decimal("300.0000"), Decimal("298.9059")),
                ur.VenueEquitySnapshot("Lighter", "shared-1", Decimal("200.0000"), None),
            ],
            required_venues=("QFEX", "Lighter"),
            strategy_basis_valuations={"qfex_lighter_0fee_arb": Decimal("0.1812")},
        )
        self.assertEqual(report["status"], "INCOMPLETE_MISSING_VENUE_EQUITY")
        self.assertEqual(report["missing_venues"], ["Lighter"])
        self.assertIsNone(report["portfolio_net_pnl_usd"])
        self.assertEqual(report["account_equity_deltas_usd"]["QFEX"], "-1.0941")
        self.assertEqual(report["strategy_basis_valuation_usd"]["qfex_lighter_0fee_arb"], "0.1812")

    def test_p2_daily_snapshot_partial_failure_safe_archive_and_googl_observe_only(self) -> None:
        snap = ur.evaluate_daily_snapshot({
            "qfex_rest": {"ok": True, "missing_fields": []},
            "lighter_rest": {"ok": False, "missing_fields": ["account_equity"]},
        })
        self.assertEqual(snap["status"], "PARTIAL_FAILURE")
        self.assertIn("lighter_rest.account_equity", snap["missing_fields"])

        with tempfile.TemporaryDirectory() as td:
            p = Path(td)
            log_file = p / "ledger_20261221.jsonl"
            log_file.write_text('{"event":"fill"}\n', encoding="utf-8")
            res = ur.archive_and_verify_log(log_file, p / "archive", remove_source=True)
            self.assertTrue(res["verified"])
            self.assertTrue(res["source_removed"])

            # 保护活动数据库与 WAL 不被删除
            wal_file = p / "qfex_trading_mainnet.db-wal"
            wal_file.write_bytes(b"wal")
            with self.assertRaises(PermissionError):
                ur.archive_and_verify_log(wal_file, p / "archive", remove_source=True)

        # GOOGL 最小单 ~$29 > $15 -> 标记仅观察，不自动提额
        googl = ur.check_pre_open_tradability(
            symbol="GOOGL-USD",
            min_qty=Decimal("0.1"),
            step_size=Decimal("0.1"),
            latest_price=Decimal("290"),
            max_order_notional_usd=Decimal("15"),
        )
        self.assertTrue(googl["observe_only"])
        self.assertEqual(googl["min_order_usd"], "29.0")


if __name__ == "__main__":
    unittest.main()
