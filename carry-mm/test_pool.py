import unittest
from pool import Pool, busy


class PoolTests(unittest.TestCase):
    def setup_market(self,**kwargs):
        self.p=Pool(**kwargs)
        specs={s:{'bulk':dict(sizeIncrement=1e-8,minNotional=50,symbol=s+'-USD'),
                  'lighter':dict(min_base_amount=.1,min_quote_amount=10,supported_size_decimals=4,market_id=i)}
               for i,s in enumerate('ABCD')}
        self.emit(0,None,None,'spec',specs)
        for i,s in enumerate(specs):
            for v in ('bulk','lighter'):
                self.emit(0,s,v,'ready',None)
                self.emit(0,s,v,'book',[[[100,2]],[[100.01,2]]])
                self.emit(0,s,v,'rate',[-.0001*(4-i) if v=='bulk' else 0,100,100])
        self.scan(0)

    def emit(self,t,s,v,k,x):
        self.p.event([t,100+t,s,v,k,100+t,x])

    def scan(self,t):
        self.emit(t,None,None,'scan',None)

    def fill(self,s,t):
        self.emit(t,s,'bulk','trade',[100,4,False])

    def test_pending_orders_reserve(self):
        self.setup_market()
        self.assertEqual([s for s,p in self.p.legs.items() if busy(p)],['A','B'])
        self.fill('A',.15)
        self.scan(.18)
        self.assertTrue(self.p.last['paused'])
        self.assertFalse(self.p.legs['C'].order)

    def test_shared_equity(self):
        self.setup_market()
        self.fill('A',.15)
        self.fill('B',.16)
        self.scan(.4)
        self.assertEqual(self.p.last['slots'],3)
        self.assertEqual(self.p.last['reserved'],300)
        self.assertAlmostEqual(self.p.last['equity'],10000+sum(r['pnl'] for r in self.p.rows))
        self.assertGreater(self.p.peak,190)
        self.assertFalse(self.p.legs['D'].order)

    def test_cap_and_replacement(self):
        self.setup_market(cap=100)
        self.fill('A',.15)
        self.emit(.4,'D','bulk','rate',[-.001,100,100])
        self.scan(.41)
        self.assertEqual(self.p.legs['A'].action[1],'rotation')
        self.assertFalse(self.p.legs['D'].order)
        self.scan(.7)
        self.assertTrue(self.p.legs['D'].order)
        self.assertEqual(self.p.last['slots'],1)

    def test_global_stop(self):
        self.setup_market()
        self.p.legs['D'].closed=-21
        self.scan(.2)
        self.scan(.5)
        self.assertTrue(self.p.stop)
        self.assertFalse(any(busy(p) for p in self.p.legs.values()))

    def test_gap_drops_queue(self):
        self.setup_market()
        self.emit(.2,'B','lighter','gap','offline')
        self.fill('B',.3)
        self.assertEqual(self.p.legs['B'].b,0)
