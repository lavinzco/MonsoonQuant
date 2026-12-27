import unittest
from unittest.mock import patch
import hype_paper as h


class TestPaper(unittest.TestCase):
    def setUp(self):
        self.rows = []
        mock = patch.object(h, "log", lambda **x: self.rows.append(x))
        mock.start()
        self.addCleanup(mock.stop)
        self.e = h.Engine()
        self.feed(True, -500, 99.8)
        self.feed(False, 0)
        self.feed(True, 0)

    def feed(self, cb, ms, mid=100, qty=30):
        self.e.feed(cb, (ms+1000)*h.MS, 123, 0, [[(mid-.01,qty)],[(mid+.01,qty)]])

    def events(self, k):
        return [x for x in self.rows if x["event"] == k]

    def test_missing_and_recovery(self):
        self.feed(False, 731, 101)
        self.assertEqual([r["delay"] for r in self.events("entry")], [80,150,230,480])
        self.assertEqual(len(self.events("entry_missing")), 1)
        self.feed(False, 6000, 101, .1)
        self.assertEqual(len(self.events("exit_missing")), 4)
        self.feed(False, 6200, 101)
        self.assertEqual(len(self.events("close")), 4)
        self.assertAlmostEqual(self.events("close")[0]["usd"], (100.99-100.01-.00045*201)*1000/100.01)

    def test_touch_not_fill(self):
        for t in (450,1900,2100):
            self.feed(False,t)
        self.feed(False,2200,100.02)
        self.assertFalse(self.events("close"))
        self.feed(False,2300,100.05)
        self.assertEqual(len(self.events("close")), 5)
        self.feed(False,5000)
        self.feed(False,5450)
        self.e.advance(40000*h.MS)
        self.assertEqual(len(self.events("close")),10)
        self.assertEqual(len(self.events("mark")),45)
        self.assertFalse(self.e.open)

    def test_stop(self):
        self.feed(False, 450)
        self.feed(False, 1900, 99.9)
        self.feed(False, 2400, 99.9)
        self.e.advance(4000*h.MS)
        self.assertEqual([r["exit_reason"] for r in self.events("close")],["stop"]*5)

    def test_depth(self):
        self.assertEqual(h.vwap([(1,1),(2,1)],2),1.5)
        self.assertIsNone(h.vwap([(1,1)]*6,6))
