import unittest

from maker_signals import Probes, Rates, correlation
from phase4 import build


class MakerTests(unittest.TestCase):
    def test_queue_and_future_labels(self):
        p = Probes(1)
        book = [[[100,2]],[[100.01,3]]]
        p.submit(0,book)
        p.advance(.1,(0,0,book))
        p.trade(.2,.2,[100,2,False])
        p.trade(.2,.2,[100,2,False])
        self.assertEqual(p.fill.total,0)
        p.trade(.3,.3,[100,.1,False])
        self.assertEqual(p.fill.ones,1)
        p.advance(5,(0,0,book))
        self.assertEqual(p.fill.total,2)
        p.book(5.29,5.29,book)
        self.assertEqual(p.adverse.total,0)
        p.book(5.31,5.31,[[[98,2]],[[99,3]]])
        self.assertEqual(p.adverse.ones,1)
        p.submit(6,book)
        p.reset()
        self.assertEqual(p.censored,2)
        self.assertEqual(p.fill.total,2)

    def test_missing_mark_and_cancel(self):
        p = Probes(1)
        book = [[[100,2]],[[101,3]]]
        p.submit(0,book)
        p.advance(.11,(0,0,book))
        p.trade(.12,.12,[102,.1,True])
        p.advance(7,(0,0,book))
        self.assertEqual(p.missed,1)
        self.assertEqual(p.adverse.total,0)
        self.assertEqual(p.fill.ones,1)

    def test_rolling_baseline(self):
        r = Rates(2,3)
        for k,y in [('a',1),('b',0),('a',1)]:
            self.assertIsNone(r.predict(k))
            r.learn(k,y,None)
        pred = r.predict('a')
        self.assertEqual(pred,(.75,.6))
        r.learn('a',0,pred)
        self.assertEqual(r.predict('a')[0],.5)
        self.assertEqual(r.summary()['brier'],.75**2)


class CombinedTests(unittest.TestCase):
    def setup_pool(self, depth=10, **params):
        self.cases,self.signals = build(minimum=2,**params)
        self.all = [self.cases[0],self.signals,*self.cases[1:]]
        specs = {s:{'bulk':dict(sizeIncrement=1e-8,minNotional=50,symbol=s),
                    'lighter':dict(min_base_amount=.1,min_quote_amount=10,
                                   supported_size_decimals=4,market_id=i)}
                 for i,s in enumerate('ABC')}
        self.emit(0,'spec',x=specs)
        for s in specs:
            for v in ('bulk','lighter'):
                self.emit(0,'ready',s,v)
                self.emit(0,'book',s,v,[[[100,depth]],[[100.01,depth]]])
                self.emit(0,'rate',s,v,[-.0004 if v=='bulk' else 0,100,100])

    def emit(self,t,k='scan',s=None,v=None,x=None):
        for c in self.all:
            c.event([t,100+t,s,v,k,100+t,x])

    def test_dynamic_and_cluster(self):
        self.setup_pool()
        for s in 'ABC':
            p=self.signals.probes[s]
            for _ in range(2):
                p.fill.learn((True,True,False),1,None)
                p.adverse.learn((True,True,False),0,None)
        self.emit(0)
        risk = self.cases[-1].pool
        self.assertEqual(risk.last['reserved'],150)
        self.assertEqual(risk.last['slots'],1)
        self.emit(.15,'trade','A','bulk',[100,15,False])
        self.emit(.4)
        self.assertEqual(self.cases[-2].pool.last['reserved'],300)
        self.assertEqual(risk.last['reserved'],150)
        self.assertGreater(risk.stats['cluster_blocks'],0)
        self.signals.corr['A','B']=.1
        self.emit(.5)
        self.assertEqual(risk.last['reserved'],300)
        self.assertFalse(risk.admit('C',{'A','B'}))

    def test_filters(self):
        self.setup_pool(min_fill=.3)
        key=(True,True,False)
        for _ in range(2):
            self.signals.probes['A'].fill.learn(key,0,None)
            self.signals.probes['B'].adverse.learn(key,1,None)
        self.emit(0)
        self.assertEqual(self.cases[1].pool.last['slots'],2)
        maker=self.cases[2].pool
        self.assertEqual(maker.last['slots'],1)
        self.assertTrue(maker.legs['C'].order)
        self.assertEqual(maker.stats['low_fill'],1)
        self.assertEqual(maker.stats['adverse'],1)

    def test_depth_and_drawdown(self):
        self.setup_pool(depth=3)
        self.emit(0)
        risk=self.cases[-1].pool
        self.assertEqual(risk.last['reserved'],150)
        risk.legs['A'].cash=-20
        self.emit(.15)
        self.emit(.3)
        self.assertTrue(risk.stop)
        self.assertEqual(risk.last['slots'],0)
        self.assertEqual(risk.stats['drawdown_stop'],1)

    def test_correlation(self):
        self.assertAlmostEqual(correlation([1,2,3],[6,4,2]),-1)
        self.assertIsNone(correlation([1,1],[1,2]))
        self.setup_pool()
        for t in range(16):
            self.signals.minute=None
            for s in 'ABC':
                self.signals.basis[s][t]=t*t
            self.signals.sample(t*60)
        self.assertAlmostEqual(self.signals.corr['A','B'],1)
        self.emit(.1,'gap','A','bulk','disconnect')
        self.assertNotIn(('A','B'),self.signals.corr)
