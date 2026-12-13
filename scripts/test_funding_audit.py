import csv
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import funding_audit as audit


class FundingTests(unittest.TestCase):
    def test_units(self):
        self.assertEqual(audit.legacy_bp('txflow', '0.01'), 1)
        for venue in ('lighter', 'bulk', 'derive_perp'):
            self.assertEqual(audit.legacy_bp(venue, '0.0001'), 1)
        with self.assertRaises(ValueError):
            audit.legacy_bp('bulk','nan')

    def test_gap(self):
        times = set(range(0,7200,60))
        times.remove(1800)
        self.assertEqual(audit.complete_hours(times), [3600])

    def test_duplicate(self):
        with self.assertRaises(ValueError):
            audit.insert({0: 1},0,1)

    def test_public_timestamp(self):
        with TemporaryDirectory() as d:
            file = Path(d)/'r.csv'
            file.write_text('observedAt,fundingRate\n2026-12-12T13:00:00.000391Z,0.0000125\n')
            self.assertEqual(audit.public_series(file,'observedAt','fundingRate',3600),{1797080400:0.125})
            file.write_text('observedAt,fundingRate\n2026-12-12T13:05:00Z,0.0000125\n')
            with self.assertRaises(ValueError):
                audit.public_series(file,'observedAt','fundingRate',3600)

    def test_snapshot(self):
        folder = Path(__file__).resolve().parents[1]/'audit/20261213'
        with (folder/'routes.csv').open() as f:
            rows = list(csv.DictReader(f))
        self.assertEqual(len(rows),10)
        self.assertTrue(all(r['status'] in ('NO_OVERLAP','RESEARCH_ONLY') for r in rows))
        self.assertTrue(all(r['blocker']=='USD_KRW_MISMATCH' for r in rows if r['long']=='qfex'))
        with (folder/'hours.csv').open() as f:
            hours = [r for r in csv.DictReader(f) if r['symbol']=='US500']
        self.assertEqual(len(hours),11)
        self.assertAlmostEqual(sum(float(r['public_boundary_gap_bp']) for r in hours),14.55669)


if __name__ == '__main__':
    unittest.main()
