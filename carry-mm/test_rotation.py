import unittest
from rotation import evaluate,rank,update
from multi_record import Depth,decode


class RotationTests(unittest.TestCase):
    def setUp(self):
        self.spec={'bulk':dict(sizeIncrement=1e-8,minNotional=50),
                   'lighter':dict(min_base_amount='.1',min_quote_amount='10',supported_size_decimals=4)}
        self.st={}
        for v in ('bulk','lighter'):
            self.st[v,'ready']=1,None,None
            self.st[v,'book']=1,100,[[[100,2]],[[100.01,2]]]
            self.st[v,'rate']=1,100,[-.0002 if v=='bulk' else 0,100,100]

    def rows(self,usd=100):
        return list(evaluate('ANT',self.spec,self.st,1,100,usd,12,1,0))

    def test_long(self):
        short,long=self.rows()
        self.assertAlmostEqual(long['carry'],-short['carry'])
        self.assertAlmostEqual(long['cost'],long['qty']*(.01+.035+.030001))
        self.assertEqual(rank([short,long],None,3),'WATCH ANT-long')
        self.assertEqual(rank([short,long],'US500-long',3),'UNKNOWN_CURRENT')
        old=dict(long,route='US500-long',carry=.1,net=.01)
        self.assertEqual(rank([long,old],old['route'],3),'SWITCH_REVIEW ANT-long')
        self.assertEqual(rank([long,old],old['route'],15),'HOLD_REVIEW US500-long')

    def test_gap_and_size(self):
        with self.assertRaisesRegex(ValueError,'order_too_small'):
            self.rows(30)
        update(self.st,2,'lighter','gap',None,None)
        with self.assertRaisesRegex(ValueError,'waiting'):
            self.rows()

    def test_depth(self):
        book=Depth()
        x=dict(nonce=3,bids=[dict(price=100,size=1)],asks=[dict(price=101,size=2)])
        book.apply('subscribed/order_book',x)
        y=dict(nonce=6,begin_nonce=3,bids=[dict(price=100,size=0)],asks=[])
        self.assertFalse(book.apply('update/order_book',y)[0])
        with self.assertRaisesRegex(ValueError,'sequence'):
            book.apply('update/order_book',y)

    def test_normalization(self):
        m=dict(channel='market_stats:180',timestamp=100000,type='update/market_stats',
               market_stats=dict(symbol='US500',market_id=180,current_funding_rate='0.01',mark_price=100,index_price=100))
        self.assertAlmostEqual(next(decode('lighter','US500',180,None,m))[2][0],.0001)
        m.update(channel='trade:180',type='subscribed/trade',trades=[{}])
        self.assertEqual(next(decode('lighter','US500',180,None,m))[0],'ready')
