import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import leadlag_markout_analysis as ll


class LeadLagMarkoutAnalysisTests(unittest.TestCase):
    def _sample_lines(self) -> list[str]:
        events = [
            # Fast bucket [0,100)ms: 1 filled (+3.0bp M5), 1 unfilled (+1.0bp M5)
            {"ev": "ioc_trigger", "id": 1, "ts_ms": 1000, "mode": "LIVE", "symbol": "SOL", "side": "BUY",
             "jump_bps": 6.0, "edge_bps": 5.0, "bbo_px": 185.0, "lim_px": 185.04, "hit": True,
             "status": "FILLED", "filled_qty": 0.27, "fill_px": 185.0, "rtt_ms": 42.5, "detail": "ok"},
            {"ev": "mtm_settled", "id": 1, "symbol": "SOL", "ts_ms": 31000, "hit": True,
             "mtm_1s": 2.5, "mtm_5s": 3.0, "mtm_10s": 2.8, "mtm_30s": 1.5},
            {"ev": "ioc_trigger", "id": 2, "ts_ms": 2000, "mode": "LIVE", "symbol": "SOL", "side": "SELL",
             "jump_bps": -5.5, "edge_bps": 4.5, "bbo_px": 185.0, "lim_px": 184.96, "hit": False,
             "status": "UNFILLED", "filled_qty": 0.0, "fill_px": 184.96, "rtt_ms": 88.0, "detail": "ioc"},
            {"ev": "mtm_settled", "id": 2, "symbol": "SOL", "ts_ms": 32000, "hit": False,
             "mtm_1s": 0.8, "mtm_5s": 1.0, "mtm_10s": 0.9, "mtm_30s": 0.5},

            # Slow 300ms Standard-tier bucket [350,500)ms: classic adverse selection!
            # Filled loses (-2.5bp M5), while Unfilled would have won (+6.0bp M5) -> gap = -8.5bp!
            {"ev": "ioc_trigger", "id": 3, "ts_ms": 3000, "mode": "LIVE", "symbol": "ETH", "side": "BUY",
             "jump_bps": 7.0, "edge_bps": 5.5, "bbo_px": 3000.0, "lim_px": 3000.6, "hit": True,
             "status": "FILLED", "filled_qty": 0.02, "fill_px": 3000.2, "rtt_ms": 390.0, "detail": "ok"},
            {"ev": "mtm_settled", "id": 3, "symbol": "ETH", "ts_ms": 33000, "hit": True,
             "mtm_1s": -1.5, "mtm_5s": -2.5, "mtm_10s": -3.0, "mtm_30s": -4.0},
            {"ev": "ioc_trigger", "id": 4, "ts_ms": 4000, "mode": "LIVE", "symbol": "ETH", "side": "BUY",
             "jump_bps": 8.0, "edge_bps": 6.5, "bbo_px": 3000.0, "lim_px": 3000.6, "hit": False,
             "status": "UNFILLED", "filled_qty": 0.0, "fill_px": 3000.6, "rtt_ms": 440.0, "detail": "ioc"},
            {"ev": "mtm_settled", "id": 4, "symbol": "ETH", "ts_ms": 34000, "hit": False,
             "mtm_1s": 5.0, "mtm_5s": 6.0, "mtm_10s": 6.2, "mtm_30s": 5.5},

            # Unsettled trigger in [1000,+inf)ms bucket + duplicate trigger + orphan mtm + malformed line
            {"ev": "ioc_trigger", "id": 5, "ts_ms": 5000, "mode": "LIVE", "symbol": "BTC", "side": "BUY",
             "jump_bps": 4.2, "edge_bps": 4.1, "bbo_px": 95000.0, "lim_px": 95019.0, "hit": False,
             "status": "UNKNOWN", "filled_qty": 0.0, "fill_px": 95019.0, "rtt_ms": 1250.0, "detail": "timeout"},
            {"ev": "ioc_trigger", "id": 5, "ts_ms": 5000, "mode": "LIVE", "symbol": "BTC", "side": "BUY",
             "jump_bps": 4.2, "edge_bps": 4.1, "bbo_px": 95000.0, "lim_px": 95019.0, "hit": False,
             "status": "UNKNOWN", "filled_qty": 0.0, "fill_px": 95019.0, "rtt_ms": 1250.0, "detail": "dup"},
            {"ev": "mtm_settled", "id": 999, "symbol": "BTC", "ts_ms": 35000, "hit": False,
             "mtm_1s": 1.0, "mtm_5s": 1.0, "mtm_10s": 1.0, "mtm_30s": 1.0},

            # Exits: one exchange-confirmed zero-fee, one reported fee, one reconciled_flat
            {"ev": "exit_fill", "ts_ms": 10000, "symbol": "SOL", "reason": "hold_5s", "exit_side": "SELL",
             "qty": 0.27, "entry_px": 185.0, "exit_px": 185.1, "gross_pnl_usd": 0.027,
             "fee_usd": 0.0, "fee_provenance": "exchange_reported", "pnl_usd": 0.027, "rtt_ms": 48.0, "detail": "ok"},
            {"ev": "exit_fill", "ts_ms": 12000, "symbol": "ETH", "reason": "hold_5s", "exit_side": "SELL",
             "qty": 0.02, "entry_px": 3000.2, "exit_px": 2999.2, "gross_pnl_usd": -0.020,
             "fee_usd": 0.0024, "pnl_usd": -0.0224, "rtt_ms": 410.0, "detail": "ok"},
            {"ev": "exit_reconciled_flat", "ts_ms": 15000, "symbol": "BTC", "reason": "timeout", "detail": "flat"},
        ]
        return [json.dumps(e) for e in events] + ["{not valid json"]

    def test_latency_buckets_filled_vs_unfilled_and_adverse_gap(self) -> None:
        rep = ll.analyze_events(self._sample_lines(), mode_filter="LIVE", taker_fee_bps=0.2)
        self.assertEqual(rep["meta"]["malformed_lines"], 1)
        self.assertEqual(rep["meta"]["duplicate_triggers"], 1)
        self.assertEqual(rep["meta"]["orphan_mtm_events"], 1)

        ov = rep["overall"]
        self.assertEqual(ov["total_triggers"], 5)
        self.assertEqual(ov["filled_count"], 2)
        self.assertEqual(ov["unfilled_count"], 3)
        self.assertAlmostEqual(ov["hit_rate_pct"], 40.0)

        by_name = {b["bucket"]: b for b in rep["latency_buckets"]}

        # Fast bucket [0,100)ms
        b_fast = by_name["[0,100)ms"]
        self.assertEqual(b_fast["total_triggers"], 2)
        self.assertAlmostEqual(b_fast["hit_rate_pct"], 50.0)
        self.assertAlmostEqual(b_fast["filled"]["mtm_5s_bps"]["mean"], 3.0)
        self.assertAlmostEqual(b_fast["filled"]["mtm_5s_bps"]["net_mean_after_rt_fee_bps"], 2.6)
        self.assertAlmostEqual(b_fast["unfilled"]["mtm_5s_bps"]["mean"], 1.0)
        self.assertAlmostEqual(b_fast["adverse_selection_gap"]["hit_minus_miss_5s_bps"], 2.0)

        # Slow bucket [350,500)ms shows clear negative adverse selection gap (-8.5bp)
        b_slow = by_name["[350,500)ms"]
        self.assertEqual(b_slow["total_triggers"], 2)
        self.assertAlmostEqual(b_slow["filled"]["mtm_5s_bps"]["mean"], -2.5)
        self.assertAlmostEqual(b_slow["unfilled"]["mtm_5s_bps"]["mean"], 6.0)
        self.assertAlmostEqual(b_slow["adverse_selection_gap"]["hit_minus_miss_5s_bps"], -8.5)

        # Unsettled bucket [1000,+inf)ms tracked cleanly without crashing
        b_inf = by_name["[1000,+inf)ms"]
        self.assertEqual(b_inf["unfilled"]["n"], 1)
        self.assertEqual(b_inf["unfilled"]["settled_n"], 0)
        self.assertEqual(b_inf["unfilled"]["unsettled_n"], 1)
        self.assertIsNone(b_inf["unfilled"]["mtm_5s_bps"]["mean"])

        # Exits & fee completeness
        ex = rep["exits"]
        self.assertEqual(ex["exit_fill_count"], 2)
        self.assertEqual(ex["exit_reconciled_flat_count"], 1)
        self.assertTrue(ex["fees_complete"])
        self.assertEqual(ex["fee_confirmed_zero_count"], 1)
        self.assertEqual(ex["fee_reported_count"], 1)
        self.assertEqual(ex["fee_missing_count"], 0)
        self.assertAlmostEqual(ex["net_pnl_usd"], 0.0046, places=6)

        md = ll.format_markdown(rep)
        self.assertIn("[350,500)ms", md)
        self.assertIn("-8.50", md)

    def test_exit_missing_fee_distinguished_from_zero_fee(self) -> None:
        lines = [
            json.dumps({
                "ev": "exit_fill", "ts_ms": 1000, "symbol": "SOL", "reason": "shadow",
                "mode": "SHADOW", "entry_px": 100.0, "exit_px": 101.0, "pnl_usd": 1.0,
            }),
        ]
        rep = ll.analyze_events(lines)
        ex = rep["exits"]
        self.assertFalse(ex["fees_complete"])
        self.assertEqual(ex["fee_missing_count"], 1)
        self.assertEqual(ex["fee_confirmed_zero_count"], 0)
        self.assertIsNone(ex["net_pnl_usd"])
        self.assertAlmostEqual(ex["known_net_pnl_ex_missing_fees_usd"], 1.0)

    def test_multi_run_isolation_no_cross_symbol_fallback_fee_provenance_and_mode_filter(self) -> None:
        # Run 1 (file1) and Run 2 (file2) both start at id=1; concatenated run inside file1 also restarts at id=1.
        # Also test cross-symbol mtm_settled mismatch (id=1 for ETH must NEVER match SOL),
        # missing pnl_usd stays None, fee_provenance distinguishes config-estimated vs exchange-reported,
        # and mode_filter applies to exit_reconciled_flat.
        stream1 = [
            json.dumps({"ev": "ioc_trigger", "id": 1, "ts_ms": 1000, "mode": "LIVE", "symbol": "SOL",
                        "side": "BUY", "jump_bps": 5.0, "edge_bps": 4.0, "hit": True, "rtt_ms": 50.0}),
            # Cross-symbol mismatch: id=1 for ETH must NOT overwrite SOL's mtm!
            json.dumps({"ev": "mtm_settled", "id": 1, "symbol": "ETH", "ts_ms": 2000, "hit": True,
                        "mtm_1s": -99.0, "mtm_5s": -99.0}),
            # Correct SOL mtm
            json.dumps({"ev": "mtm_settled", "id": 1, "symbol": "SOL", "ts_ms": 2100, "hit": True,
                        "mtm_1s": 4.0, "mtm_5s": 5.0}),
            # Concatenated process restart: id=1 again at later ts_ms=100_000 -> MUST roll over run_epoch, not drop!
            json.dumps({"ev": "ioc_trigger", "id": 1, "ts_ms": 100_000, "mode": "LIVE", "symbol": "SOL",
                        "side": "BUY", "jump_bps": 6.0, "edge_bps": 5.0, "hit": False, "rtt_ms": 60.0}),
            json.dumps({"ev": "mtm_settled", "id": 1, "symbol": "SOL", "ts_ms": 101_000, "hit": False,
                        "mtm_1s": 1.0, "mtm_5s": 2.0}),
            # SHADOW reconciled_flat must be excluded when mode_filter="LIVE"
            json.dumps({"ev": "exit_reconciled_flat", "ts_ms": 102_000, "mode": "SHADOW", "symbol": "SOL"}),
            json.dumps({"ev": "exit_reconciled_flat", "ts_ms": 103_000, "mode": "LIVE", "symbol": "SOL"}),
            # Exit with missing pnl_usd must leave net_pnl_usd=None instead of defaulting to 0.0
            json.dumps({"ev": "exit_fill", "ts_ms": 104_000, "mode": "LIVE", "symbol": "SOL",
                        "fee_usd": 0.01, "fee_provenance": "exchange_reported"}),
        ]
        stream2 = [
            json.dumps({"ev": "ioc_trigger", "id": 1, "ts_ms": 200_000, "mode": "LIVE", "symbol": "SOL",
                        "side": "SELL", "jump_bps": -7.0, "edge_bps": 6.0, "hit": True, "rtt_ms": 55.0}),
            json.dumps({"ev": "mtm_settled", "id": 1, "symbol": "SOL", "ts_ms": 201_000, "hit": True,
                        "mtm_1s": 2.0, "mtm_5s": 3.0}),
            json.dumps({"ev": "exit_fill", "ts_ms": 202_000, "mode": "LIVE", "symbol": "SOL",
                        "fee_usd": 0.02, "pnl_usd": 0.50}),
        ]

        rep = ll.analyze_streams([("run1.jsonl", stream1), ("run2.jsonl", stream2)], mode_filter="LIVE")
        self.assertEqual(rep["meta"]["detected_runs"], 3)
        self.assertEqual(rep["meta"]["cross_symbol_mtm_mismatches"], 1)
        self.assertEqual(rep["meta"]["orphan_mtm_events"], 1)
        self.assertEqual(rep["overall"]["total_triggers"], 3)
        self.assertEqual(rep["overall"]["filled_count"], 2)
        self.assertEqual(rep["overall"]["unfilled_count"], 1)
        # Filled M5 mean = average of 5.0 and 3.0 = 4.0 (never polluted by -99.0 ETH mismatch!)
        self.assertAlmostEqual(rep["overall"]["filled"]["mtm_5s_bps"]["mean"], 4.0)
        self.assertAlmostEqual(rep["overall"]["unfilled"]["mtm_5s_bps"]["mean"], 2.0)

        ex = rep["exits"]
        self.assertEqual(ex["exit_reconciled_flat_count"], 1, "SHADOW reconciled_flat must be filtered out")
        self.assertEqual(ex["pnl_missing_count"], 1)
        self.assertIsNone(ex["net_pnl_usd"], "missing pnl_usd must never default to 0.0")
        self.assertEqual(ex["fee_provenance"], "mixed")
        self.assertEqual(ex["fee_exchange_reported_count"], 1)
        self.assertEqual(ex["fee_estimated_from_config_count"], 1)
        self.assertAlmostEqual(ex["exchange_reported_fee_usd"], 0.01)
        self.assertAlmostEqual(ex["estimated_fee_usd"], 0.02)

    def test_out_of_order_ids_do_not_split_session_and_estimated_zero_not_confirmed_zero(self) -> None:
        # Out-of-order trigger ids (id=2 arriving before id=1) inside one session MUST stay in
        # the same run epoch so mtm_settled for id=2 still matches cleanly (no orphan drop!).
        # Also, an unannotated config-estimated `fee_usd: 0.0` MUST count as `fee_estimated_zero_count`,
        # NEVER as `fee_confirmed_zero_count`!
        lines = [
            json.dumps({"ev": "ioc_trigger", "session_id": "s1", "id": 2, "ts_ms": 2000, "mode": "LIVE",
                        "symbol": "SOL", "side": "BUY", "jump_bps": 6.0, "edge_bps": 5.0, "hit": True, "rtt_ms": 40.0}),
            json.dumps({"ev": "ioc_trigger", "session_id": "s1", "id": 1, "ts_ms": 1000, "mode": "LIVE",
                        "symbol": "ETH", "side": "SELL", "jump_bps": -5.0, "edge_bps": 4.0, "hit": False, "rtt_ms": 60.0}),
            json.dumps({"ev": "mtm_settled", "session_id": "s1", "id": 2, "symbol": "SOL", "ts_ms": 32000,
                        "hit": True, "mtm_1s": 3.0, "mtm_5s": 4.0}),
            json.dumps({"ev": "mtm_settled", "session_id": "s1", "id": 1, "symbol": "ETH", "ts_ms": 31000,
                        "hit": False, "mtm_1s": 1.0, "mtm_5s": 2.0}),
            json.dumps({"ev": "exit_fill", "session_id": "s1", "ts_ms": 10000, "mode": "LIVE", "symbol": "SOL",
                        "fee_usd": 0.0, "pnl_usd": 0.10}),
            json.dumps({"ev": "exit_fill", "session_id": "s1", "ts_ms": 11000, "mode": "LIVE", "symbol": "SOL",
                        "fee_usd": 0.0, "fee_provenance": "exchange_reported", "pnl_usd": 0.20}),
        ]
        rep = ll.analyze_events(lines, mode_filter="LIVE")
        self.assertEqual(rep["meta"]["detected_runs"], 1)
        self.assertEqual(rep["meta"]["orphan_mtm_events"], 0)
        self.assertEqual(rep["overall"]["total_triggers"], 2)
        self.assertAlmostEqual(rep["overall"]["filled"]["mtm_5s_bps"]["mean"], 4.0)
        self.assertAlmostEqual(rep["overall"]["unfilled"]["mtm_5s_bps"]["mean"], 2.0)

        ex = rep["exits"]
        self.assertEqual(ex["fee_confirmed_zero_count"], 1)
        self.assertEqual(ex["fee_estimated_zero_count"], 1)
        self.assertEqual(ex["fee_exchange_reported_count"], 1)
        self.assertEqual(ex["fee_estimated_from_config_count"], 1)


if __name__ == "__main__":
    unittest.main()
