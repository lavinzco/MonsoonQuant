import json
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch
import asyncio
import scanner as s


class Tests(unittest.TestCase):
    def setUp(self):
        path = Path(__file__).resolve().parents[1]/'audit/20261213/us500_snapshot.json'
        a,r = json.loads(path.read_text())
        self.spec,self.state,self.now = a['spec'],r['state'],r['ts']

    def run_model(self,qty=.1,cap=2500):
        return s.model(self.spec,self.state,self.now,qty,12,1,cap)

    def test_real(self):
        row = self.run_model()
        m,t,reverse,_ = row['scenarios'][:4]
        self.assertAlmostEqual(m['net_usd'],.859,places=3)
        self.assertAlmostEqual(m['fees_usd'],.0003*.1*(7101.65+7101.64)+.02)
        self.assertLess(t['net_usd'],m['net_usd'])
        self.assertLess(row['short_taker_adverse_10bp_usd'],0)
        self.assertEqual(t['screen'],'BASIS_SENSITIVE')
        self.assertEqual(reverse['screen'],'NEGATIVE_CARRY')
        self.assertAlmostEqual(m['funding_usd'],-reverse['funding_usd'])
        self.assertIsNone(reverse['first_be_h'])

    def test_both_directions(self):
        a,_,_,_,m,t,r,u = self.run_model()['scenarios']
        self.assertEqual(m['plan'],'B')
        self.assertEqual(m['funding_usd'],a['funding_usd'])
        self.assertEqual(m['funding_usd'],-r['funding_usd'])
        self.assertEqual((m['maker_entry'],m['derive_close']),(7101.64,7101.65))
        self.assertEqual((r['maker_entry'],r['derive_close']),(7101.65,7101.64))
        self.assertEqual((m['hedge_entry'],m['bulk_close']),(r['bulk_close'],r['hedge_entry']))
        self.assertEqual(t['derive_close'],m['maker_entry'])
        self.assertEqual(u['derive_close'],r['maker_entry'])
        bulk_sum = m['bulk_entry']+m['bulk_close']
        self.assertAlmostEqual(m['fees_usd'],.1*(.00035*bulk_sum+.0001*(7101.64+7101.65)))
        self.assertAlmostEqual(t['fees_usd'],.1*(.00035*bulk_sum+.0004*7101.64)+.01)
        self.assertAlmostEqual(m['slippage_usd'],.00001*bulk_sum)
        self.assertAlmostEqual(t['slippage_usd'],.00001*(bulk_sum+7101.64))
        self.assertEqual(m['min_hedgeable_fill_qty'],.008)
        self.assertEqual(a['min_hedgeable_fill_qty'],.1)
        self.assertLess(m['adverse_10bp_usd'],0)

    def test_b_depth(self):
        self.state['bulk_book'][2][0][:] = [[7100,.04],[7099,.1]]
        m = self.run_model()['scenarios'][4]
        self.assertAlmostEqual(m['hedge_entry'],7099.4)
        self.assertEqual(s.min_bulk_hedge(self.spec,[(7200,.001),(7000,.1)],.1),.008)
        self.assertEqual(s.min_bulk_hedge(self.spec,[(7200,.1)],.1),.007)

    def test_size(self):
        for q in (.01,.1001):
            with self.assertRaises(ValueError):
                self.run_model(q)
        with self.assertRaisesRegex(ValueError,'notional_cap'):
            self.run_model(cap=200)

    def test_stale(self):
        self.now += 6
        with self.assertRaisesRegex(ValueError,'stale'):
            self.run_model()

    def test_disconnected(self):
        self.state.pop('bulk_book')
        with self.assertRaisesRegex(ValueError,'waiting'):
            self.run_model()

    def test_clear_on_failure(self):
        async def check():
            ws = AsyncMock()
            ws.__aenter__.return_value.recv.side_effect = ConnectionError('test')
            with patch('websockets.asyncio.client.connect',return_value=ws), \
                 patch('scanner.asyncio.sleep',side_effect=asyncio.CancelledError), \
                 patch('scanner.sys.stderr'):
                with self.assertRaises(asyncio.CancelledError):
                    await s.feed('bulk',self.state)
            self.assertNotIn('bulk_book',self.state)
            self.assertNotIn('bulk_rate',self.state)
            self.assertIn('derive_book',self.state)
        asyncio.run(check())

    def test_depth(self):
        self.assertAlmostEqual(s.vwap([(10,1),(13,2)],3),12)
        with self.assertRaisesRegex(ValueError,'insufficient'):
            s.vwap([(10,1)],2)

    def test_boundary(self):
        self.assertAlmostEqual(s.carry(.49,.5,2,1),.49)
        self.assertAlmostEqual(s.carry(.5,.5,2,1),2.5)
        self.assertEqual(s.breakeven(1,.5,2,0),.5)
        self.assertEqual(s.breakeven(3,.5,2,1),1)
        self.assertEqual(s.breakeven(1,.5,2,-1),.5)
        self.assertIsNone(s.breakeven(100,.5,1,0))

    def test_symbol_change(self):
        self.spec['derive']['perp_details']['index']='other'
        with self.assertRaisesRegex(ValueError,'market_changed'):
            self.run_model()

    def test_crossed(self):
        msg = dict(type='l2Snapshot',data=dict(book=dict(symbol=s.B,timestamp=1,
                   updateType='snapshot',levels=[[dict(px=2,sz=1)],[dict(px=1,sz=1)]])))
        with self.assertRaisesRegex(ValueError,'crossed'):
            s.parse('bulk',msg)

    def test_finite(self):
        for x in ('nan','inf','0','-0.1'):
            with self.assertRaises(ValueError):
                s.positive(x)


if __name__=='__main__':
    unittest.main()
