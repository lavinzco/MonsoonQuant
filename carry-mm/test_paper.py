import json
from pathlib import Path
import unittest
from paper import Entry,tape_trade


class PaperTests(unittest.TestCase):
    def setUp(self):
        a,r=json.loads((Path(__file__).resolve().parents[1]/'audit/20261213/us500_snapshot.json').read_text())
        self.spec=a['spec']
        self.state={k:[0,0,x[2]] for k,x in r['state'].items()}

    def start(self,k='B'):
        e=Entry(k,self.spec)
        e.quote(0,self.state,True)
        e.advance(.1,self.state)
        self.assertTrue(e.live)
        return e

    def test_partial_and_cancel(self):
        e=self.start()
        e.match(.2,self.state,False,e.price,e.ahead,.2)
        self.assertFalse(e.filled)
        e.match(.3,self.state,False,e.price,.007,.3)
        self.assertIsNone(e.eligible)
        e.match(.4,self.state,False,e.price,.001,.4)
        self.assertAlmostEqual(e.eligible,.4)
        e.match(.44,self.state,False,e.price,.003,.44)
        e.advance(.61,self.state)
        self.assertAlmostEqual(e.paired,.008)
        self.assertAlmostEqual(e.open,.003)
        self.assertFalse(e.live)
        e.advance(1.31,self.state)
        self.assertEqual(e.count['timeout'],1)
        self.assertEqual(e.summary()['terminal'],'EXPOSED')

    def test_wrong_direction_and_late_print(self):
        e=self.start()
        e.match(.2,self.state,True,e.price,1,.2)
        e.match(.2,self.state,False,e.price,1,.01)
        self.assertFalse(e.filled)

    def test_a_minimum(self):
        e=self.start('A')
        e.match(.2,self.state,True,e.price,e.ahead+.099,.2)
        self.assertIsNone(e.eligible)
        self.assertEqual(e.count['limit_breach'],1)
        e.match(.21,self.state,True,e.price,.001,.21)
        e.advance(.5,self.state)
        self.assertAlmostEqual(e.paired,.1)
        self.assertEqual(e.summary()['terminal'],'PAIRED')

    def test_move_during_latency(self):
        e=self.start()
        e.match(.2,self.state,False,e.price-.01,.1,.2)
        self.state['bulk_book'][2][0]=[[7000,.2]]
        e.advance(.5,self.state)
        self.assertEqual(e.count['hedge_failed'],1)
        self.assertEqual(e.open,.1)

    def test_no_quote_fills(self):
        e=self.start()
        e.pull(.3)
        e.advance(.6,self.state)
        e.match(.7,self.state,False,e.price-.01,.1,.7)
        self.assertEqual(e.summary()['terminal'],'NO_FILL')

    def test_decode(self):
        x=dict(direction='sell',liquidity_role='taker',trade_price='7100',trade_amount='.008',timestamp=1000)
        self.assertEqual(tape_trade('derive',x),(False,7100,.008,1))
        x['liquidity_role']='maker'
        self.assertTrue(tape_trade('derive',x)[0])
        x['block_trade_id']='block'
        self.assertIsNone(tape_trade('derive',x))


if __name__=='__main__':
    unittest.main()
