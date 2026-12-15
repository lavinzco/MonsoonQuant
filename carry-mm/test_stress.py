import math
import unittest

from stress import BASE, points, scenarios, summarize


class StressTests(unittest.TestCase):
    def test_design(self):
        axes = ([200,500,1000,500],[1,2,3],[50,100,200])
        one = points(*axes)
        self.assertEqual(one[0], BASE)
        self.assertEqual(len(one), 7)
        self.assertTrue(all(sum(x != y for x,y in zip(setting, BASE)) == 1 for setting in one[1:]))
        grid = scenarios(points(*axes, grid=True))
        self.assertEqual(len({c.name for c in grid}), 54)
        self.assertEqual(len({id(c.pool) for c in grid}), 54)
        for args in [([0],[],[]), ([],[-1],[]), ([],[],[201]), ([math.nan],[],[])]:
            with self.assertRaises(ValueError):
                points(*args)

    def emit(self, t, kind='scan', s=None, v=None, x=None):
        for c in self.cases:
            c.event([t,100+t,s,v,kind,100+t,x])

    def market(self, settings):
        self.cases = scenarios(settings, slots=1)
        specs = {s:{'bulk':dict(sizeIncrement=1e-8,minNotional=50,symbol=s),
                    'lighter':dict(min_base_amount=.1,min_quote_amount=10,
                                   supported_size_decimals=4,market_id=i)}
                 for i,s in enumerate('AB')}
        self.emit(0,'spec',x=specs)
        for s, rate in [('A',-.0004),('B',-.0001)]:
            for v in ('bulk','lighter'):
                self.emit(0,'ready',s,v)
                self.emit(0,'book',s,v,[[[100,5]],[[100.01,5]]])
                self.emit(0,'rate',s,v,[rate if v=='bulk' else 0,100,100])
        self.emit(0)
        self.emit(.15,'trade','A','bulk',[100,10,False])
        self.emit(.4)

    def test_rotation_only_and_reversal(self):
        self.market([BASE])
        self.emit(.41,'rate','B','bulk',[-.001,100,100])
        self.emit(.42)
        self.emit(.65)
        a,b = self.cases
        self.assertTrue(a.pool.legs['B'].order)
        self.assertFalse(b.pool.legs['B'].order)
        self.assertTrue(b.pool.legs['A'].b)
        scores, _, pairs = summarize(self.cases)
        self.assertEqual([s['rotation_closes'] for s in scores], [1,0])
        self.assertEqual(pairs[0]['status'], '对照未平仓')
        self.assertAlmostEqual(pairs[0]['rotation_delta_net'], scores[0]['net']-scores[1]['net'])
        self.emit(.7,'rate','A','bulk',[.0004,100,100])
        self.emit(.71)
        self.emit(.95)
        self.assertEqual(b.pool.legs['A'].b, 0)
        self.assertEqual(summarize(self.cases)[2][0]['status'], '双方已平仓')

    def test_size_delay_and_slip(self):
        self.market(points([500],[2],[50,200]))
        baseline, delayed, costly, small, large = summarize(self.cases)[0][::2]
        self.assertEqual(baseline['hedges'], 1)
        self.assertEqual(delayed['hedges'], 0)
        self.assertGreater(delayed['unhedged'], 0)
        self.assertLess(costly['delta_net'], 0)
        self.assertAlmostEqual(costly['extra_slip'], 2*baseline['extra_slip'])
        self.assertEqual(small['quoted'], 0)
        self.assertIsNone(small['fill_pct'])
        self.assertGreater(large['peak'], baseline['peak'])
        self.emit(.7)
        self.assertEqual(summarize(self.cases)[0][2]['hedges'], 1)

    def test_no_mark_is_not_zero(self):
        self.market([BASE])
        self.emit(.5,'gap','A','bulk','offline')
        self.emit(.6)
        scores, _, pairs = summarize(self.cases)
        self.assertIsNone(scores[0]['delta_net'])
        self.assertIsNone(pairs[0]['rotation_delta_net'])
        self.assertEqual(pairs[0]['status'], '数据缺失')
