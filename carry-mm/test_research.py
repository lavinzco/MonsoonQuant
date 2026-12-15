import gzip
import json
import tempfile
import unittest
from pathlib import Path

from research import Case, Market, replay, snapshot
from report import write_report


class ResearchTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.case = Case(24, 1, 100, 200, 3, 0)

    def test_snapshot_partial_and_missing(self):
        file = self.root/'equity.csv'
        file.write_bytes(b'epoch,equity,closed,dd,fees,funding,reserved,slots,unhedged,peak,paused,missing_rates\r\n'
                         b'10,10001,0,0,0,1,100,1,0,0,False,0\r\n'
                         b'13,,0,0,0,1,100,1,0,0,True,1\r\n14,10003')
        x = snapshot(file)
        self.assertEqual((x['scans'], x['scan_gaps'], x['unmarked']), (2,1,1))
        self.assertIsNone(x['net'])
        self.assertEqual(x['mean_reserved_pct'], 1)

    def test_corrupt_tapes(self):
        path = self.root/'part-0001.jsonl.gz'
        with gzip.open(path, 'wt') as f:
            f.write('[1,1,null,null,"scan",null,null]\n')
        with self.assertRaisesRegex(ValueError, 'line 1'):
            replay(self.root, [self.case])

    def test_replay_closure_attribution(self):
        path = self.root/'part-0001.jsonl.gz'
        spec = {'A': {'bulk':dict(sizeIncrement=1e-8,minNotional=50,symbol='A-USD'),
                      'lighter':dict(min_base_amount=.1,min_quote_amount=10,
                                     supported_size_decimals=4,market_id=1)}}
        with gzip.open(path,'wt') as f:
            def emit(t,k,x=None,v=None):
                print(json.dumps([t,3599+t,'A' if v else None,v,k,3599+t,x]),file=f)
            emit(0,'spec',spec)
            for v in ('bulk','lighter'):
                emit(0,'ready',None,v)
                emit(0,'book',[[[100,2]],[[100.01,2]]],v)
                emit(0,'rate',[-.0004 if v=='bulk' else 0,100,100],v)
            emit(0,'scan')
            emit(.15,'trade',[100,4,False],'bulk')
            emit(.4,'scan')
            for v in ('bulk','lighter'):
                emit(1.2,'book',[[[99,2]],[[99.01,2]]],v)
            emit(1.2,'rate',[.0001,100,100],'bulk')
            emit(1.21,'scan')
            emit(1.45,'scan')
        feeds = replay(self.root,[self.case])
        x, rows = self.case.result()
        r = rows[0]
        self.assertEqual((x['fills'], x['closes'], r['n_1s']), (1,1,1))
        self.assertAlmostEqual(r['bp_1s'], -99.5)
        self.assertIsNone(r['bp_5s'])
        self.assertGreater(x['funding'], 0)
        self.assertGreater(x['extra_slip'], 0)
        self.assertAlmostEqual(x['net'], x['closed'])
        self.assertAlmostEqual(r['gross_price'], .9999*(-100+100+99-99.01))
        self.assertAlmostEqual(x['net'], r['gross_price']+r['funding']-r['fees']-r['extra_slip'])
        out = self.root/'result'
        write_report(out,[x],rows,feeds)
        self.assertIn('成交后', (out/'report.md').read_text(encoding='utf8'))
        with self.assertRaises(FileExistsError):
            write_report(out,[x],rows,feeds)

    def test_partial_fills_and_gap(self):
        m = Market()
        m.record(dict(event='submit'), 1)
        m.cutoff = 10
        for t in [9,10]:
            m.record(dict(event='maker_fill',epoch=t,qty=-.1,px=50),1)
        self.assertEqual(m.with_fill, 1)
        self.assertEqual(m.count['maker_fill'], 2)
        self.assertFalse(m.pending)
