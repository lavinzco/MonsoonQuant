import csv
import tempfile
import unittest
from pathlib import Path

from funding_model import History, breakeven, experiment, factors, output


class FundingTests(unittest.TestCase):
    def test_forward_only(self):
        h = History('A',48,2,[1,2])
        for i,v in enumerate([8,4,2]):
            h.observe(i*3600,v,10000)
        self.assertEqual(h.fit['rho'], .5)
        self.assertAlmostEqual(h.fit['half_life_h'],1)
        self.assertEqual(h.rows[1]['decay_bp'],1.5)
        h.observe(10800,1,10000)
        self.assertEqual(h.metrics(1)['decay_mae_bp'],0)
        self.assertEqual(h.metrics(2)['pending'],2)
        h.observe(14400,-10,10000)
        self.assertEqual(h.rows[1]['actual_bp'],-9)
        self.assertEqual(h.rows[1]['decay_bp'],1.5)
        self.assertEqual(h.rows[1]['rho'],.5)
        self.assertAlmostEqual(h.fit['rho'],(8*4+4*2+2*1-10)/(64+16+4+1))
        self.assertEqual(h.metrics(1)['reversal_n'],2)
        self.assertAlmostEqual(h.metrics(1)['brier'],(.25**2+.8**2)/2)
        self.assertIsNone(h.fit['next_flip_pct'])

    def test_missing_breaks_links(self):
        h = History('A',3,2,[1,2])
        for i,v in enumerate([1,1,1,None,5]):
            h.observe(i*3600,v,100)
        self.assertEqual(h.fit['transitions'],1)
        self.assertIsNone(h.fit['rho'])
        self.assertEqual(h.metrics(2)['gaps'],1)
        self.assertEqual(h.metrics(1)['scored'],0)

    def test_zero_and_constant(self):
        for v in [0,1]:
            h = History('A',4,2,[1])
            for i in range(4):
                h.observe(i*3600,v,100)
            self.assertEqual(h.fit['rho'],1 if v else None)
            self.assertIsNone(h.fit['half_life_h'])
            self.assertEqual(h.fit['stability'],100 if v else None)
        self.assertEqual(breakeven(.5,.6,factors(.5,24)),None)
        self.assertEqual(breakeven(.5,.6,factors(1,24)),2)
        self.assertEqual(breakeven(.5,-.1,factors(0,24)),0)
        self.assertAlmostEqual(factors(.25,1,.5)[0],.5)

    def test_before_boundary_and_quote_filter(self):
        cases = experiment(minimum=2)
        def event(t,kind,s=None,v=None,x=None):
            for case in cases:
                case.event([t,t,s,v,kind,t,x])
        specs = {'A':{'bulk':dict(sizeIncrement=1e-8,minNotional=50,symbol='A'),
                      'lighter':dict(min_base_amount=.1,min_quote_amount=10,
                                     supported_size_decimals=4,market_id=1)}}
        event(1,'spec',x=specs)
        for v in ('bulk','lighter'):
            event(1,'ready','A',v)
        for i in range(1,4):
            t = i*3600
            for v in ('bulk','lighter'):
                event(t-.1,'rate','A',v,[-.0008/(2**i) if v=='bulk' else 0,100,100])
        # This post-boundary observation may drive the quote, never the training label.
        event(t+.1,'rate','A','bulk',[-.00005,100,100])
        for v in ('bulk','lighter'):
            event(t+.2,'book','A',v,[[[100,5]],[[100.01,5]]])
        event(t+.3,'scan')
        fixed, decay = cases
        h = decay.pool.legs['A'].history
        self.assertAlmostEqual(h.fit['rho'],.5)
        self.assertAlmostEqual(h.values[-1],-.01)
        self.assertEqual(h.applied,1)
        self.assertTrue(fixed.pool.legs['A'].order)
        self.assertFalse(decay.pool.legs['A'].order)
        self.assertEqual(decay.pool.last['funding'],0)
        self.assertIsNone(h.latest['decay_be_h'])
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)/'report'
            output(folder,cases,[])
            with (folder/'predictions.csv').open(encoding='utf8') as f:
                rows = list(csv.DictReader(f))
            self.assertEqual(len(rows),4)
            self.assertTrue(all(r['status']=='pending' for r in rows))
        event(t+3601,'scan')
        self.assertEqual(h.missing,1)
        self.assertEqual(h.metrics(1)['gaps'],1)

    def test_invalid(self):
        for kwargs in [dict(minimum=0), dict(window=2), dict(hours=0),dict(delay=-1)]:
            with self.assertRaises(ValueError):
                experiment(**kwargs)
