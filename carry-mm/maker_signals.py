"""Causal passive order probes and rolling basis risk for offline Phase 4."""
import math
from collections import Counter, defaultdict, deque
from itertools import combinations
from statistics import fmean

from portfolio import EPS


class Rates:
    """Rolling Bernoulli scores. Each label matures before updating the estimator."""
    def __init__(self, minimum, window=500):
        self.minimum = minimum
        self.window = window
        self.items = deque()
        self.n = Counter()
        self.hits = Counter()
        self.total = self.ones = self.scored = 0
        self.loss = self.base_loss = 0.

    def predict(self, key):
        if self.n[key] < self.minimum:
            return None
        return ((self.hits[key]+1)/(self.n[key]+2),
                (sum(self.hits.values())+1)/(len(self.items)+2))

    def learn(self, key, y, prediction):
        if prediction is not None:
            p, base = prediction
            self.loss += (p-y)**2
            self.base_loss += (base-y)**2
            self.scored += 1
        if len(self.items) == self.window:
            old, val = self.items.popleft()
            self.n[old] -= 1
            self.hits[old] -= val
        self.items.append((key,y))
        self.n[key] += 1
        self.hits[key] += y
        self.total += 1
        self.ones += y

    def summary(self):
        return dict(n=self.total, positives=self.ones, scored=self.scored,
                    brier=self.loss/self.scored if self.scored else None,
                    base_brier=self.base_loss/self.scored if self.scored else None)


class Probes:
    def __init__(self, minimum):
        self.fill = Rates(minimum)
        self.adverse = Rates(minimum)
        self.orders = []
        self.marks = []
        self.flow = deque()
        self.last = -math.inf
        self.censored = 0
        self.missed = 0

    def reset(self):
        self.censored += len(self.orders)
        self.missed += len(self.marks)
        self.orders.clear()
        self.marks.clear()
        self.flow.clear()
        self.last = -math.inf

    def key(self, now, book, buy):
        while self.flow and self.flow[0][0] < now-5:
            self.flow.popleft()
        bid,ask = book
        own,other = (bid,ask) if buy else (ask,bid)
        ahead = own[0][1]
        pressure = sum(q for _,_,q,side in self.flow if side != buy)
        return (buy, ahead>=other[0][1], pressure>=ahead)

    def submit(self, now, book):
        if now-self.last < 5:
            return
        self.last = now
        for buy in (True,False):
            key = self.key(now,book,buy)
            self.orders.append(dict(start=now, buy=buy, price=book[int(not buy)][0][0],
                key=key, fill=self.fill.predict(key), adverse=self.adverse.predict(key)))

    def advance(self, now, previous):
        for o in self.orders[:]:
            if now < o['start']+.1:
                continue
            if 'ahead' not in o:
                at = o['start']+.1
                if not previous or not 0<=at-previous[0]<=1.5:
                    self.orders.remove(o)
                    self.censored += 1
                    continue
                recv,src,book = previous
                bid,ask = book
                if not bid or not ask or bid[0][0]>=ask[0][0]:
                    self.orders.remove(o)
                    self.censored += 1
                    continue
                if (o['price']>=ask[0][0] if o['buy'] else o['price']<=bid[0][0]):
                    self.orders.remove(o)
                    self.fill.learn(o['key'],0,o['fill'])
                    continue
                o['floor'] = src+at-recv
                o['ahead'] = sum(q for px,q in book[int(not o['buy'])] if px==o['price'])
            if now>=o['start']+5:
                self.orders.remove(o)
                self.fill.learn(o['key'],0,o['fill'])
        while self.marks and self.marks[0][0]+1.5 < now:
            self.marks.pop(0)
            self.missed += 1

    def trade(self, now, ts, trade):
        px,q,buy = trade
        if abs(now-ts)>2 or type(buy) is not bool:
            return
        while self.flow and self.flow[0][0]<now-5:
            self.flow.popleft()
        if any(old==ts and qty==q and side==buy and price==px
               for _,(old,price),qty,side in self.flow):
            return
        self.flow.append((now,(ts,px),q,buy))
        for o in self.orders[:]:
            if buy==o['buy'] or ts<o.get('floor',math.inf):
                continue
            through = (px-o['price'])*(1 if buy else -1)
            if through<0:
                continue
            o['ahead'] = (0 if through else o['ahead'])-q
            if o['ahead'] < -EPS:
                self.orders.remove(o)
                self.fill.learn(o['key'],1,o['fill'])
                self.marks.append((now+5,o))

    def book(self, now, ts, book):
        bid,ask = book
        if not bid or not ask or bid[0][0]>=ask[0][0] or not -2<=now-ts<=1.5:
            return
        while self.marks and self.marks[0][0]<=now:
            due,o = self.marks.pop(0)
            if now-due>1.5:
                self.missed += 1
                continue
            move = ((bid[0][0]+ask[0][0])/2-o['price'])*(1 if o['buy'] else -1)
            self.adverse.learn(o['key'],int(move<0),o['adverse'])


def correlation(x,y):
    mx,my = fmean(x),fmean(y)
    dx,dy = [a-mx for a in x],[b-my for b in y]
    scale = math.sqrt(sum(a*a for a in dx)*sum(b*b for b in dy))
    return sum(a*b for a,b in zip(dx,dy))/scale if scale else None


class Signals:
    """Read only the reference account's market data, never its PnL."""
    def __init__(self, reference, minimum):
        self.ref = reference
        self.minimum = minimum
        self.probes = defaultdict(lambda: Probes(minimum))
        self.basis = defaultdict(dict)
        self.corr = {}
        self.minute = None
        self.previous = {}

    def sample(self, now):
        minute = int(now//60)
        if minute==self.minute:
            return
        self.minute = minute
        self.corr.clear()
        for row in self.ref.rows:
            if not row['candidate']:
                continue
            s = row['symbol']
            books = self.ref.legs[s].books[s]
            mids = [(b[0][0][0]+b[1][0][0])/2 for b in
                    (books[v,'book'][2] for v in ('bulk','lighter'))]
            self.basis[s][minute] = (mids[0]/mids[1]-1)*10000
        for s,values in self.basis.items():
            self.basis[s] = {t:v for t,v in values.items() if t>=minute-60}
        for a,b in combinations(sorted(self.basis),2):
            u,v = self.basis[a],self.basis[b]
            common = u.keys() & v.keys()
            times = sorted(t for t in common if t-1 in common)
            if len(times)>=15 and times[-1]==minute:
                self.corr[a,b] = correlation(*[[d[t]-d[t-1] for t in times] for d in (u,v)])

    def event(self,e):
        _,_,s,v,k,ts,x = e
        now = self.ref.now
        if k=='spec':
            for p in self.probes.values():
                p.reset()
            self.basis.clear()
            self.previous.clear()
            self.corr.clear()
            self.minute = None
        elif k=='scan':
            self.sample(now)
            for row in self.ref.rows:
                sym = row['symbol']
                p = self.probes[sym]
                previous = self.ref.legs[sym].books.get(sym,{}).get(('bulk','book'))
                p.advance(now,previous)
                if row['candidate']:
                    p.submit(now,previous[2])
        elif k=='gap':
            self.basis.pop(s,None)
            self.corr = {pair:r for pair,r in self.corr.items() if s not in pair}
            if v=='bulk':
                self.previous.pop(s,None)
                self.probes[s].reset()
        elif v=='bulk':
            p = self.probes[s]
            state = self.ref.legs[s].books[s]
            if k in ('book','rate') and (v,k) not in state:
                self.previous.pop(s,None)
                p.reset()
                return
            p.advance(now,self.previous.get(s))
            if k=='book':
                self.previous[s] = state[v,k]
                p.book(now,ts,x)
            elif k=='trade':
                p.trade(now,ts,x)
