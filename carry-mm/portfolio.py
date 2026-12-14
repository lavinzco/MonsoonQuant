"""Offline Bulk maker / Lighter hedge. One shared paper account, one route at a time."""
import argparse
from collections import Counter
import csv
import gzip
import json
import math
from pathlib import Path

from rotation import evaluate, update
from scanner import positive, require, vwap

EPS = 1e-10


class Portfolio:
    def __init__(self, usd=100, hours=24, delay=.2, buffer=3, slip=1, fee=0):
        require(0<usd<=200 and hours>0 and delay>0 and min(buffer,slip,fee)>=0,'invalid simulation parameters')
        self.usd, self.hours, self.delay = usd, hours, delay
        self.buffer, self.slip, self.fee = buffer, slip, fee
        self.clock = None
        self.books = {}
        self.specs = {}
        self.order = self.action = self.symbol = self.route = None
        self.opened = self.exposed = None
        self.b = self.l = self.cash = self.fees = self.funding = self.closed = 0.
        self.cooldown = self.peak = self.drawdown = 0.
        self.high = 10000.
        self.counts = Counter()
        self.events = []
        self.seen = set()
        self.missing = 0

    def log(self, event, **fields):
        self.counts[event] += 1
        self.events.append(dict(epoch=self.clock,event=event,route=self.route,**fields))

    def gap(self):
        if self.order or self.action:
            self.log('queue_reset')
        self.order = self.action = None
        self.books.clear()

    def fresh(self, v, kind='book'):
        rec = self.books.get(self.symbol,{}).get((v,kind))
        ttl = 1.5 if kind=='book' else 5
        if rec and 0<=self.clock-rec[0]<=ttl and -2<=self.clock-rec[1]<=ttl+2:
            if kind=='book':
                bid,ask = rec[2]
                if not bid or not ask or bid[0][0]>=ask[0][0]:
                    return None
            return rec[2]

    def accrue(self, t):
        # Hourly proxy only. Never fill missing boundaries with later observations.
        if self.clock is not None and (self.b or self.l):
            for h in range(int(self.clock//3600)+1,int(t//3600)+1):
                self.clock = h*3600
                for v,q in [('bulk',self.b),('lighter',self.l)]:
                    if not q:
                        continue
                    rate = self.fresh(v,'rate')
                    if not rate:
                        self.missing += 1
                        self.log('missing_rate',venue=v)
                        continue
                    amount = -q*rate[1]*rate[0]
                    self.cash += amount
                    self.funding += amount
                    self.log('funding_proxy',venue=v,usd=amount)
        self.clock = t

    def fill(self, venue, q, px, bp, event):
        fee = abs(q)*px*bp/10000
        self.cash -= q*px+fee
        self.fees += fee
        if venue=='bulk':
            self.b += q
        else:
            self.l += q
        self.log(event,venue=venue,qty=q,px=px,fee=fee)

    def cancel(self):
        if self.order and self.order['cancel']==math.inf:
            self.order['cancel']=self.clock+.1
            self.log('cancel_request')

    def take(self,v,q):
        book = self.fresh(v)
        require(book,'stale')
        px = vwap(book[int(q>0)],abs(q))
        spec = self.specs[self.symbol][v]
        if v=='lighter':
            require(abs(q)+EPS>=float(spec['min_base_amount']) and
                    abs(q)*px>=float(spec['min_quote_amount']),'lighter_min')
        else:
            require(abs(q)*px>=float(spec['minNotional']),'bulk_min')
        return px*(1+math.copysign(self.slip/10000,q))

    def hedge(self):
        residual = self.b+self.l
        if abs(residual)<EPS or self.action or self.clock<self.cooldown:
            return
        scale = 10**int(self.specs[self.symbol]['lighter']['supported_size_decimals'])
        qty = -math.copysign(math.floor(abs(residual)*scale+1e-9)/scale,residual)
        if not qty:
            return
        try:
            px = self.take('lighter',qty)
        except ValueError:
            return
        self.action = self.clock+self.delay,'hedge',qty,px
        self.log('hedge_sent',qty=qty)

    def execute(self):
        _,kind,q,ref = self.action
        self.action = None
        try:
            if kind=='hedge':
                px = self.take('lighter',q)
                require(math.copysign(1,q)*(px/ref-1)*10000+self.slip<=3,'slippage')
                self.fill('lighter',q,px,self.fee,'hedged')
                if abs(self.b+self.l)<EPS:
                    self.exposed=None
                    if self.opened is None:
                        self.opened=self.clock
            else:
                bp,lp = self.take('bulk',-self.b),self.take('lighter',-self.l)
                require(abs(self.books[self.symbol]['bulk','book'][0]-
                            self.books[self.symbol]['lighter','book'][0])<=.75,'exit_skew')
                self.fill('bulk',-self.b,bp,3.5,'exit')
                self.fill('lighter',-self.l,lp,self.fee,'exit')
                self.log('closed',reason=kind,pnl=self.cash-self.closed)
                self.closed=self.cash
                self.opened=self.route=self.symbol=None
                self.cooldown=self.clock+1
        except ValueError as error:
            self.log('blocked_'+kind,reason=str(error))
            self.cooldown=self.clock+1

    def advance(self,t):
        require(self.clock is None or t>=self.clock,'overlapping or reversed tapes')
        while True:
            o=self.order
            due=min(o['activate'] if o else math.inf,o['cancel'] if o else math.inf,
                    self.action[0] if self.action else math.inf,
                    self.exposed+1 if self.exposed is not None and o and o['cancel']==math.inf else math.inf)
            if due>t:
                break
            self.accrue(due)
            if o and due==o['cancel']:
                self.order=None
                self.log('cancelled')
            elif o and due==o['activate']:
                book=self.fresh('bulk')
                if not book or not self.fresh('lighter') or (o['px']>=book[1][0][0] if o['buy'] else o['px']<=book[0][0][0]):
                    self.order=None
                    self.log('rejected')
                    continue
                o['activate']=math.inf
                o['ahead']=sum(q for p,q in book[int(not o['buy'])] if p==o['px'])
                recv,src,_=self.books[self.symbol]['bulk','book']
                o['floor']=src+due-recv
                self.log('resting',ahead=o['ahead'])
            elif self.action and due==self.action[0]:
                self.execute()
            else:
                self.log('residual_timeout')
                self.cancel()
        self.accrue(t)

    def trade(self,ts,data):
        o=self.order
        if not o or 'ahead' not in o or ts<o['floor'] or not -2<=self.clock-ts<=2:
            return
        px,size,buy=data
        if type(buy) is not bool or buy==o['buy']:
            return
        key=(self.symbol,ts,px,size,buy)
        if key in self.seen:
            return
        self.seen.add(key)
        through=(px-o['px'])*(1 if buy else -1)
        if through<0:
            return
        if through>0:
            o['ahead']=0
        used=min(size,o['ahead'])
        o['ahead']-=used
        q=min(size-used,o['left'])
        if q<=EPS:
            return
        self.fill('bulk',q if o['buy'] else -q,o['px'],0,'maker_fill')
        self.peak=max(self.peak,abs(self.b+self.l)*o['px'])
        if self.exposed is None:
            self.exposed=self.clock
        o['left']-=q
        if o['left']<EPS:
            self.order=None
        self.hedge()

    def equity(self):
        value=10000+self.cash
        for v,q in [('bulk',self.b),('lighter',self.l)]:
            if q:
                book=self.fresh(v)
                if not book:
                    return None
                value+=q*(book[0][0][0]+book[1][0][0])/2
        self.high=max(self.high,value)
        self.drawdown=max(self.drawdown,self.high-value)
        return value

    def quotes(self):
        quotes={}
        for s,spec in self.specs.items():
            try:
                rows=list(evaluate(s,spec,self.books[s],self.clock,self.clock,
                                   self.usd,self.hours,self.slip,self.fee))
                quotes.update((r['route'],r) for r in rows)
            except ValueError as error:
                self.counts[s+'_'+str(error)]+=1
        return quotes

    def scan(self,quotes=None,allow=True):
        if quotes is None:
            quotes=self.quotes()
        best=max((r for r in quotes.values() if r['net']>0 and r['hourly_usd']>0),
                 key=lambda r:r['net'],default=None)
        cur=quotes.get(self.route)
        if self.order:
            if not allow or not best or best!=cur or self.order['px']!=best['maker']:
                self.cancel()
            return
        if self.action or self.clock<self.cooldown or abs(self.b+self.l)>EPS:
            return
        if self.b:
            reason=None
            if self.clock-self.opened>=3600*self.hours:
                reason='expiry'
            elif cur and cur['hourly_usd']<=0:
                reason='reversal'
            elif cur and best and best!=cur and best['net']>abs(self.b)/cur['qty']*(
                    cur['carry']+cur['notional']*self.buffer/10000):
                reason='rotation'
            if reason:
                self.action=self.clock+self.delay,reason,None,None
                self.log('exit_request',reason=reason)
            return
        if allow and best and self.closed>-20 and not self.missing:
            self.route=best['route']
            self.symbol,direction=self.route.rsplit('-',1)
            self.order=dict(activate=self.clock+.1,cancel=math.inf,px=best['maker'],
                            left=best['qty'],buy=direction=='long')
            self.log('submit',px=best['maker'],qty=best['qty'])


def run(paths,out,account):
    out.mkdir(parents=True,exist_ok=False)
    with (out/'equity.csv').open('w',newline='') as f:
        w=csv.writer(f)
        w.writerow(['epoch','route','bulk_qty','lighter_qty','equity','closed_pnl','funding_proxy','fees'])
        for path in paths:
            with gzip.open(path,'rt',encoding='utf8') as tape:
                for line in tape:
                    t,wall,s,v,k,ts,data=json.loads(line)
                    if k=='spec':
                        origin=wall-t
                        if account.symbol and (account.b or account.l):
                            for venue,field in [('bulk','symbol'),('lighter','market_id')]:
                                require(account.specs[account.symbol][venue][field]==data[account.symbol][venue][field],
                                        'held market changed')
                        account.gap()
                        account.specs=data
                        account.books={s:{} for s in data}
                    now=origin+t
                    account.advance(now)
                    if k=='scan':
                        account.scan()
                        w.writerow([now,account.route,account.b,account.l,account.equity(),
                                    account.closed,account.funding,account.fees])
                    elif s:
                        update(account.books[s],now,v,k,ts,data)
                        if s==account.symbol:
                            if k=='gap' or (v,'ready') not in account.books[s]:
                                if account.order:
                                    account.log('queue_reset')
                                account.order=None
                            if k=='trade' and v=='bulk':
                                account.trade(ts,data)
                            account.hedge()
            if not account.clock:
                raise ValueError('empty tape')
    status=('EXPOSED' if abs(account.b+account.l)>EPS else
            'PAIRED' if abs(account.b)>EPS else 'FLAT')
    summary=dict(state=status,initial_usd=10000,order_cap=account.usd,hours=account.hours,
                 delay_ms=account.delay*1000,slip_bp=account.slip,lighter_fee_bp=account.fee,
                 switch_buffer_bp=account.buffer,working_order=account.order is not None,
                 pending_action=account.action[1] if account.action else None,
                 equity=account.equity(),closed_pnl=account.closed,bulk_qty=account.b,
                 lighter_qty=account.l,route=account.route if account.b or account.l else None,
                 funding_proxy=account.funding,fees=account.fees,peak_unhedged=account.peak,
                 max_drawdown=account.drawdown,missing_rates=account.missing,counts=account.counts)
    (out/'summary.json').write_text(json.dumps(summary,indent=2))
    with (out/'events.jsonl').open('w') as f:
        for event in account.events:
            print(json.dumps(event),file=f)
    return summary


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('input',type=Path)
    p.add_argument('out',type=Path)
    p.add_argument('--hours',type=positive,default=24)
    p.add_argument('--usd',type=positive,default=100)
    p.add_argument('--delay-ms',type=positive,default=200)
    p.add_argument('--slip',type=float,default=1)
    p.add_argument('--light-fee',type=float,default=0)
    p.add_argument('--buffer',type=float,default=3)
    args=p.parse_args()
    require(args.usd<=200,'single unhedged order cap exceeded')
    paths=sorted(args.input.glob('part-*.jsonl.gz')) if args.input.is_dir() else [args.input]
    require(paths,'no input files')
    print(run(paths,args.out,Portfolio(args.usd,args.hours,args.delay_ms/1000,args.buffer,args.slip,args.light_fee)))
