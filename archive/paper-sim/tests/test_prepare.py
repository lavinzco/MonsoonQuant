import gzip
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from prepare_tape import convert


class Conversion(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.src = self.root / "record.gz"
        self.output = self.root / "segments"
        self.spec = {"bulk": {"symbol": "US500-USD"}}
        self.book = [[[7100, 1]], [[7101, 1]]]

    def run_rows(self, rows):
        with gzip.open(self.src, "wt") as stream:
            for row in rows:
                print(json.dumps(row), file=stream)
        convert(self.src, self.output)
        return [[json.loads(x) for x in p.read_text().splitlines()]
                for p in sorted(self.output.glob("*.jsonl"))]

    def test_gap_does_not_bridge_parts(self):
        rows = []
        for i, (kind, data) in enumerate([
            ("start", dict(symbol="US500-USD", version=1)),
            ("frame", dict(type="l2Snapshot")),
            ("gap", "test"),
            ("frame", dict(type="l2Snapshot")),
            ("end", None),
        ]):
            rows.append(dict(seq=i+1, mono_ns=i, recv_ns=10+i,
                             venue="bulk" if kind=="frame" else "control",
                             kind=kind, data=data))
        parts = self.run_rows(rows)
        self.assertEqual(len(parts), 2)
        for part in parts:
            self.assertEqual(part[0]["mono_ns"], 0)
            self.assertEqual(part[-1]["kind"], "end")
            self.assertEqual([x["seq"] for x in part], list(range(1,len(part)+1)))
        self.assertEqual(parts[0][-1]["data"]["reason"], "gap")

    def test_missing_end_is_not_published(self):
        with self.assertRaises(ValueError):
            self.run_rows([[0, 100, "both", "spec", self.spec],
                           [1, 101, "bulk", "book", [100, self.book]]])
        self.assertFalse(list(self.output.glob("*.jsonl")))

    def test_five_fields_gap_and_clock_reset(self):
        part, = self.run_rows([[0, 100, "both", "spec", self.spec],
                               [1, 101, "bulk", "book", [100, self.book]],
                               [0, 102, "both", "gap", "closed"]])
        self.assertTrue(part[0]["data"]["snapshot_only"])
        self.assertEqual(part[-1]["mono_ns"], 1_000_000_000)

    def test_seven_fields_filter_symbols(self):
        part, = self.run_rows([[0, 100, None, None, "spec", None, {"US500":self.spec}],
                               [1, 101, "ETH", "bulk", "trade", 100, [100,1,False]],
                               [2, 102, "US500", "bulk", "book", 101, self.book],
                               [3, 103, "US500", "bulk", "trade", 102, [7101,1,True]]])
        self.assertEqual(len(part), 4)
        self.assertEqual(part[2]["data"]["data"]["trades"][0]["time"],102000)
        self.assertEqual(part[-1]["data"]["reason"],"legacy_eof")


if __name__ == "__main__":
    unittest.main()
