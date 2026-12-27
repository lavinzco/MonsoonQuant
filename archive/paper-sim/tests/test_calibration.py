import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from calibrate_bulk import compare_quotes, reconcile, utc_ns


class CalibrationTest(unittest.TestCase):
    def test_only_decisions_before_exchange_fill_within_segment(self):
        cutoff = utc_ns("2026-12-15T01:00:00.123456789+08:00")
        self.assertEqual(cutoff % 10**9, 123456789)
        fill = dict(is_buy=False, exchange_timestamp_raw=cutoff)
        before = dict(ts_ns=cutoff-1, bid=10., ask=11., net_size=1., reason="normal",
                      ask_action="Keep", resting_ask=11., allowed=[True, False])
        late = dict(before, ts_ns=cutoff, ask_action="CancelSide")
        live = [before, late]
        sim = [dict(before, ask=12., resting_ask=None), late]
        data = compare_quotes(live, sim, fill, cutoff+1000, 0, 500)
        self.assertEqual(data["trace_status"], "paired")
        self.assertEqual(data["live_action"], "Keep")
        self.assertEqual(data["differences"], "ask|resting")
        self.assertFalse(data["replay_allowed"])
        self.assertEqual(compare_quotes(live, sim, fill, cutoff, cutoff, 500)["trace_status"],
                         "live_missing replay_missing")
        data = compare_quotes(live, sim, dict(is_buy=False), cutoff+600000000, 0, 500)
        self.assertEqual(data["trace_status"], "live_stale replay_stale")
        self.assertIsNone(data["live_action"])

    def test_trace_log_and_shadow_required(self):
        with tempfile.TemporaryDirectory() as folder:
            ledger, log, live = [Path(folder) / name for name in ("ledger", "log", "live")]
            ledger.write_text(json.dumps(dict(event="Fill", maker=True, symbol="US500-USD",
                price=100, is_buy=True, size=1, ts_utc="2026-12-15T00:00:00.200Z")))
            t = utc_ns("2026-12-15T00:00:00Z")
            x = dict(ts_ns=t+100000000, bid=100., ask=101., net_size=0.,
                     bid_action="Keep", resting_bid=100., reason="normal")
            live.write_text(json.dumps(dict(fields=dict(x, symbol="US500-USD",
                message="quote_trace_before_budget"))))
            rows = [dict(ev="run", symbol="US500-USD", start=t, approximate=False),
                    dict(x, ev="quote_trace", allowed=[True, True]),
                    dict(ev="summary", duration_s=1, complete=True, probe="Shadow")]
            log.write_text("\n".join(map(json.dumps, rows)))
            result, = reconcile(ledger, [log], live_logs=[live])
            self.assertEqual(result["differences"], "none")
            self.assertEqual(result["replay_age_ms"], 100.)
            rows[-1]["probe"] = "Gap"
            log.write_text("\n".join(map(json.dumps, rows)))
            with self.assertRaisesRegex(ValueError, "shadow"):
                list(reconcile(ledger, [log], live_logs=[live]))
            live.write_text("{}")
            with self.assertRaisesRegex(ValueError, "no live quote"):
                list(reconcile(ledger, [log], live_logs=[live]))

    def test_match_once_and_exclude_pending_or_finished_orders(self):
        with tempfile.TemporaryDirectory() as folder:
            ledger, log = Path(folder) / "ledger", Path(folder) / "log"
            fills = [dict(event="Fill", maker=True, symbol="US500-USD", price=100, size=2,
                          is_buy=True, ts_utc=f"1970-01-01T00:00:0{s}+00:00")
                     for s in [1, 2, 2, 3, 4, 5]]
            ledger.write_text("".join(json.dumps(f) + "\n" for f in fills))
            rows = [
                dict(ev="run", start=0, approximate=False, symbol="US500-USD"),
                dict(ev="submit", id=1, sz=3),
                dict(ev="accepted", id=1, px=100, side="buy", ts_ns=1500000000),
                dict(ev="fill", id=1, side="buy", px=100, sz=1, ts_ns=2010000000),
                dict(ev="canceled", id=1, ts_ns=3500000000),
                dict(ev="submit", id=2, sz=1),
                dict(ev="accepted", id=2, px=99, side="buy", ts_ns=3800000000),
                dict(ev="summary", complete=True, duration_s=4),
            ]
            log.write_text("".join(json.dumps(row) + "\n" for row in rows))
            result = list(reconcile(ledger, [log]))
            self.assertEqual([x["status"] for x in result], [
                "no_same_side_order", "matched", "same_price_unfilled",
                "same_price_unfilled", "different_price"])
            self.assertEqual(sum(x["matched_usd"] for x in result), 100)
            with self.assertRaises(ValueError):
                list(reconcile(ledger, [log, log]))
