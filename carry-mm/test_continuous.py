import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from continuous import Account, run


class ContinuousTests(unittest.TestCase):
    def setUp(self):
        a,r = json.loads((Path(__file__).resolve().parents[1]/'audit/20261213/us500_snapshot.json').read_text())
        self.spec = a['spec']
        self.state = {k:[3599,0,x[2]] for k,x in r['state'].items()}
        self.rows = [dict(net_usd=1,hourly_usd=.1,funding_usd=2)]*8

    def test_guard_before_submission(self):
        for plan in 'ABC':
            a = Account(plan,self.spec,3599,24,200)
            a.decision(0,self.state,self.rows,None)
            self.assertIsNone(a.entry)
            self.assertIsNone(a.pending)
            self.assertEqual(a.stats['budget_blocked_events'],1)
            self.assertGreater(a.max_required, 700)

    def test_lost_partial_never_reopens(self):
        a = Account('B',self.spec,3599,24,None)
        a.decision(0,self.state,self.rows,None)
        a.advance(.15,self.state)
        e = a.entry
        a.decision(.2,self.state,self.rows,('derive',False,e.price,e.ahead+.01,3599.2))
        self.assertLess(e.due, float('inf'))
        a.disconnect()
        a.advance(3,{})
        a.decision(3,self.state,self.rows,None)
        self.assertAlmostEqual(a.d,.01)
        self.assertIsNone(a.entry)
        self.assertEqual(a.b,0)
        self.assertEqual(a.summary()['state'],'EXPOSED')

    def test_held_position_and_missing_boundary(self):
        a = Account('C',self.spec,3599,24,None)
        a.decision(0,self.state,self.rows,None)
        a.advance(.3,self.state)
        saved = a.opened, a.cash, a.b, a.d, a.fees
        a.disconnect()
        a.advance(3,{})
        a.mark(3,{})
        self.assertIsNone(a.equity)
        self.assertEqual(saved,(a.opened,a.cash,a.b,a.d,a.fees))
        self.assertEqual(a.stats['missing_boundary'],1)
        self.assertAlmostEqual(a.unpriced,2.7)
        self.assertFalse(a.summary()['funding_complete'])
        for x in self.state.values():
            x[:2] = [3602,3]
        a.decision(3,self.state,[dict(hourly_usd=-1)],None)
        a.advance(3.3,self.state)
        self.assertEqual(a.stats['closed'],1)
        a.decision(5,self.state,self.rows,None)
        self.assertIsNone(a.pending)

    def test_parts(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            for n in (1,2):
                start = 100*n
                events = [[0,start,'both','spec',self.spec]]
                for v in ('bulk','derive'):
                    events.append([0,start,v,'ready',None])
                    for k in ('book','rate'):
                        events.append([0,start,v,k,[start,self.state[v+'_'+k][2]]])
                events.append([0,start,'both','gap','disconnect'])
                (root/f'part-{n}.jsonl').write_text(''.join(json.dumps(x)+'\n' for x in events))
            result = run(root,root/'out')
            self.assertEqual(result['gap_s'],100)
            self.assertEqual(result['valid_events'],2)
            self.assertEqual(len(result['plans']),3)
            with self.assertRaises(FileExistsError):
                run(root,root/'out')
            (root/'part-2.jsonl').write_text(json.dumps([0,50,'both','spec',self.spec])+'\n')
            with self.assertRaisesRegex(ValueError,'overlapping'):
                run(root,root/'bad')
