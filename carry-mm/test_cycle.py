import json
from pathlib import Path
import unittest
from cycle import Ledger, c_net, takers, INITIAL


class CycleTests(unittest.TestCase):
    def setUp(self):
        a,r=json.loads((Path(__file__).resolve().parents[1]/'audit/20261213/us500_snapshot.json').read_text())
        self.spec=a['spec']
        self.state={k:[3599,0,x[2]] for k,x in r['state'].items()}
        self.good=[dict(net_usd=1,hourly_usd=.1,funding_usd=2)]*8
        self.bad=[dict(net_usd=-1,hourly_usd=-.1,funding_usd=-1)]*8

    def tick(self,e,t,rows,trade=None):
        e.advance(t,self.state)
        for item in self.state.values():
            item[:2]=[3599+t,t]
        e.decision(t,self.state,rows,trade)
        e.mark(t,self.state)

    def test_all_close(self):
        for plan in 'ABC':
            with self.subTest(plan=plan):
                self.setUp()
                e=Ledger(plan,self.spec,3599,12)
                self.tick(e,0,self.good)
                if plan!='C':
                    self.tick(e,.15,self.good)
                    trade=(e.entry.maker,plan=='A',e.entry.price,e.entry.ahead+.1,3599.2)
                    self.tick(e,.2,self.good,trade)
                self.tick(e,.5,self.good)
                self.assertAlmostEqual(e.d,.1)
                self.tick(e,1.05,self.bad)
                self.assertEqual(e.stats['bulk_boundaries'],1)
                self.tick(e,1.3,self.bad)
                self.assertEqual(e.stats['closed'],1)
                self.assertAlmostEqual(e.equity,INITIAL+e.realized)
                self.assertGreater(e.df,0)
                self.assertGreater(e.bf,0)
                self.assertGreater(e.fees,0)
                self.assertEqual(e.summary()['state'],'FLAT')
                self.assertAlmostEqual(e.fees,sum(x['fee'] for x in e.trades))

    def test_repeat_and_duration(self):
        e=Ledger('C',self.spec,3599,1/3600)
        for start in (0,3):
            for delta in (0,.3,1.3,1.6):
                self.tick(e,start+delta,self.good)
        self.assertEqual(e.stats['closed'],2)
        self.assertEqual(e.stats['bulk_boundaries'],1)
        self.assertAlmostEqual(e.cash+e.bf+e.df,e.realized)

    def test_no_lookahead(self):
        e=Ledger('C',self.spec,3599,12)
        self.tick(e,0,self.good)
        self.state['bulk_book'][2][0]=[[6000,.2]]
        self.tick(e,.3,self.bad)
        self.assertEqual(e.stats['taker_reject'],1)
        self.assertEqual(e.cash,0)

    def test_partial_not_flat(self):
        e=Ledger('B',self.spec,3599,12)
        self.tick(e,0,self.good)
        self.tick(e,.15,self.good)
        self.tick(e,.2,self.good,('derive',False,e.entry.price,e.entry.ahead+.008,3599.2))
        self.tick(e,.6,self.good)
        self.assertEqual(e.summary()['state'],'PARTIAL_BELOW_MINIMUM')
        self.assertAlmostEqual(e.d,.008)
        self.assertEqual(e.realized,0)

    def test_missing_rate(self):
        e=Ledger('C',self.spec,3590,12)
        e.b,e.d=-.1,.1
        e.accrue(11,self.state)
        self.assertAlmostEqual(e.unpriced,7)
        self.assertEqual(e.stats['missing_boundary'],1)
        self.assertFalse(e.summary()['funding_complete'])

    def test_dual_cost(self):
        self.assertLess(c_net(self.spec,self.state,0),-1)
        e=Ledger('C',self.spec,3599,12)
        self.assertIsNone(e.check_exit(0,self.state))
        e.execute(0,self.state,False,takers(self.state,False))
        projected=e.check_exit(0,self.state)
        self.assertEqual(e.stats['closed'],0)
        e.execute(0,self.state,True,takers(self.state,True))
        self.assertAlmostEqual(projected,e.realized)
        self.assertAlmostEqual(e.cash,c_net(self.spec,self.state,0),places=4)


if __name__=='__main__':
    unittest.main()
