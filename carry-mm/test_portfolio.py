import unittest
from portfolio import Portfolio


class PortfolioTests(unittest.TestCase):
    def setUp(self):
        self.p=Portfolio()
        self.p.specs={s:{'bulk':dict(sizeIncrement=1e-8,minNotional=50),
                          'lighter':dict(min_base_amount=.1,min_quote_amount=10,supported_size_decimals=4)}
                      for s in ('ANT','US500')}
        self.market(3599)
        self.p.scan()
        self.p.advance(3599.11)

    def market(self,t,rates=(-.0002,0)):
        p=self.p
        p.advance(t)
        for s,rate in zip(p.specs,rates):
            book=p.books[s]={}
            for v in ('bulk','lighter'):
                book[v,'ready']=t,None,None
                book[v,'book']=t,t,[[[100,2]],[[100.01,2]]]
                book[v,'rate']=t,t,[rate if v=='bulk' else 0,100,100]

    def enter(self):
        p=self.p
        p.trade(3599.11,[100,3,False])
        p.advance(3599.32)
        self.assertAlmostEqual(p.b,-p.l)
        self.assertGreater(p.b,0)

    def test_fifo_and_partial(self):
        p=self.p
        p.trade(3599.11,[100,2,False])
        self.assertEqual(p.b,0)
        p.trade(3599.11,[100,.04,False])
        self.assertIsNone(p.action)
        p.trade(3599.11,[100,.04,False])
        self.assertAlmostEqual(p.b,.04)
        p.trade(3599.11,[100,.07,False])
        self.assertIsNotNone(p.action)
        p.advance(3599.32)
        self.assertAlmostEqual(p.l,-.11)

    def test_rotate_after_flat(self):
        self.enter()
        p=self.p
        self.market(3600,(-.0002,.0004))
        self.assertAlmostEqual(p.funding,p.b*.02)
        p.scan()
        self.assertEqual(p.action[1],'rotation')
        self.assertEqual(p.route,'ANT-long')
        p.advance(3600.21)
        self.assertAlmostEqual(p.equity(),10000+p.closed)
        self.assertEqual(p.counts['closed'],1)
        self.market(3601.3,(-.0002,.0004))
        p.scan()
        self.assertEqual(p.route,'US500-short')
        p.advance(3601.41)
        p.trade(3601.41,[100.01,3,True])
        p.advance(3601.62)
        self.assertLess(p.b,0)
        self.assertAlmostEqual(p.b,-p.l)

    def test_gap_preserves_position(self):
        self.enter()
        p=self.p
        q=p.b
        p.gap()
        self.market(3601)
        self.assertEqual(p.missing,2)
        self.assertEqual(p.b,q)
        self.assertEqual(p.funding,0)

    def test_unhedgeable_residual(self):
        p=self.p
        p.trade(3599.11,[100,2.04,False])
        self.market(3600.3)
        p.scan()
        self.assertIsNone(p.order)
        self.assertAlmostEqual(p.b,.04)
        self.assertEqual(p.l,0)
        self.assertEqual(p.counts['residual_timeout'],1)

    def test_hedge_adverse_move(self):
        p=self.p
        p.trade(3599.11,[100,3,False])
        p.books['ANT']['lighter','book'][2][0]=[[99,2]]
        p.advance(3599.32)
        self.assertEqual(p.counts['blocked_hedge'],1)
        self.assertEqual(p.l,0)

    def test_expired_book_cannot_close(self):
        self.enter()
        p=self.p
        self.market(3600,(.0001,0))
        p.scan()
        self.assertEqual(p.action[1],'reversal')
        del p.books['ANT']['lighter','book']
        p.advance(3600.3)
        self.assertIsNone(p.equity())
        self.assertEqual(p.closed,0)
        self.assertGreater(p.b,0)
