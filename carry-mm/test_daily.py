"""Regression tests for carry-mm/daily.py cross-midnight scan_gaps accounting."""
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace as NS

sys.path.insert(0, str(Path(__file__).resolve().parent))
import daily as dmod

HKT = timezone(timedelta(hours=8))


def _make_case(epoch: float, equity: float = 100.0):
    pool = NS(last=dict(epoch=epoch, paused=0, unhedged=0, closed=0, funding=0, fees=0, equity=equity))
    return NS(name="base", pool=pool, markets={})


class TestDailyCrossMidnight(unittest.TestCase):
    def test_cross_midnight_recording_gap_is_counted_in_scan_gaps(self) -> None:
        t1 = datetime(2026, 12, 21, 23, 55, 0, tzinfo=HKT).timestamp()
        t2 = datetime(2026, 12, 21, 23, 55, 1, tzinfo=HKT).timestamp()
        # 跨午夜中断 15 分钟（23:55:01 -> 次日 00:10:01 = 900s）
        t3 = datetime(2026, 12, 22, 0, 10, 1, tzinfo=HKT).timestamp()
        t4 = datetime(2026, 12, 22, 0, 10, 2, tzinfo=HKT).timestamp()

        case = _make_case(t1)
        daily = dmod.Daily([case])
        for ts in (t1, t2, t3, t4):
            case.pool.last["epoch"] = ts
            daily.event((0, 0, 0, 0, "scan"))

        self.assertEqual(len(daily.rows), 2)
        day1, day2 = daily.rows
        self.assertEqual(day1["scan_gaps"], 0)
        self.assertEqual(day1["max_interval_s"], 1)
        # 跨午夜 900s 中断必须计入次日的 scan_gaps 和 max_interval_s
        self.assertEqual(day2["scan_gaps"], 1)
        self.assertEqual(day2["max_interval_s"], 900)


if __name__ == "__main__":
    unittest.main()
