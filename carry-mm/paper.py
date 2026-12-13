"""One entry order per plan, causal US500 replay. No account access."""
import argparse
from collections import Counter
import gzip
import json
import math
from pathlib import Path


from scanner import model, positive, require, vwap


def tape_trade(venue,x):
    if venue=='bulk':
        require(type(x['side']) is bool,'invalid aggressor')
        return x['side'],positive(x['px']),positive(x['sz']),positive(x['time'])/1000
    if x.get('block_trade_id'):
        return
    require(x.get('liquidity_role') in ('maker','taker') and x['direction'] in ('buy','sell'),
            'unconfirmed Derive trade direction')
    return ((x['direction']=='buy') == (x['liquidity_role']=='taker'),
            positive(x['trade_price']),positive(x['trade_amount']),positive(x['timestamp'])/1000)


class Entry:
    """Short Bulk, long Derive. No replacement after any fill."""
    def __init__(self,plan,spec,qty=.1,delay=.2,slip=1):
        self.plan,self.spec,self.qty,self.delay,self.slip = plan,spec,qty,delay,slip
        self.maker,self.hedger = ('derive','bulk') if plan=='B' else ('bulk','derive')
        self.events = []
        self.count = Counter()
        self.open = self.filled = self.paired = self.peak = 0.
        self.live = self.stopped = False
        self.activate = self.cancel = self.due = self.deadline = math.inf
        self.first = self.eligible = self.arrival = None
        self.rest_seconds = 0.
        self.fees = self.drift = self.entry_basis = 0.
        self.pending_marks = []
        self.marks = []

    def report(self,t,kind,**fields):
        self.count[kind]+=1
        self.events.append(dict(t=t,event=kind,**fields))

    def pull(self,t):
        if self.live and self.cancel==math.inf:
            self.cancel=t+.1
            self.report(t,'cancel_request')

    def book(self,t,state,venue):
        item=state.get(venue+'_book')
        if item and 0<=t-item[1]<=1.5:
            return item[2]

    def quote(self,t,state,signal):
        if self.stopped or self.filled or self.activate<math.inf:
            return
        if not signal:
            self.pull(t)
            return
        side=self.book(t,state,self.maker)[self.plan=='A']
        px=side[0][0]
        if self.live:
            if self.price!=px:
                self.pull(t)
        else:
            self.price=px
            self.activate=t+.1
            self.report(t,'submit',px=px)

    def match(self,t,state,buy,px,size,source):
        if not self.live or buy!=(self.plan=='A') or source<self.source_floor:
            return
        through = (px-self.price)*(1 if buy else -1)
        if through<0:
            return
        if through>0:
            self.ahead=0
        used=min(size,self.ahead)
        self.ahead-=used
        fill=min(size-used,self.qty-self.filled)
        if fill<=1e-12:
            return
        if not self.filled:
            self.first=t
            self.deadline=t+1
        self.open+=fill
        self.filled+=fill
        self.peak=max(self.peak,self.open*self.price)
        self.fees+=fill*self.price*(float(self.spec['derive']['maker_fee_rate']) if self.plan=='B' else 0)
        self.report(t,'fill',qty=fill,px=self.price,wait_s=t-self.since,cancelling=self.cancel<math.inf)
        self.pending_marks.append((t+10,self.price,fill))
        if self.filled>=self.qty-1e-12:
            self.rest_seconds+=t-self.since
            self.live=False
            self.cancel=math.inf
        if self.open*self.price>200 and not self.count['limit_breach']:
            self.report(t,'limit_breach')
            self.pull(t)
        self.try_hedge(t,state)

    def executable(self,t,state,qty):
        book=self.book(t,state,self.hedger)
        if not book:
            return
        side=book[self.plan=='A']
        if self.plan=='A':
            d=self.spec['derive']
            qty=math.floor((qty+1e-12)/float(d['amount_step']))*float(d['amount_step'])
            if qty<float(d['minimum_amount']):
                return
        try:
            px=vwap(side,qty)
        except ValueError:
            return
        if self.plan=='B' and px*qty<float(self.spec['bulk']['minNotional']):
            return
        return qty,px

    def try_hedge(self,t,state):
        if self.open<=1e-12 or self.due<math.inf or self.stopped:
            return
        result=self.executable(t,state,self.open)
        if result:
            self.sent,self.reference=result
            if self.eligible is None:
                self.eligible=t
            self.due=t+self.delay
            self.pull(t)
            self.report(t,'hedge_sent',qty=self.sent,px=self.reference)

    def advance(self,t,state):
        # Process deadlines before applying an incoming event, never use a future book.
        while min(self.activate,self.cancel,self.due,self.deadline,
                  self.pending_marks[0][0] if self.pending_marks else math.inf)<=t:
            at=min(self.activate,self.cancel,self.due,self.deadline,
                   self.pending_marks[0][0] if self.pending_marks else math.inf)
            if self.pending_marks and at==self.pending_marks[0][0]:
                _,price,q=self.pending_marks.pop(0)
                book=self.book(at,state,self.maker)
                if book:
                    mid=(book[0][0][0]+book[1][0][0])/2
                    self.marks.append((mid-price)*q*(1 if self.plan=='B' else -1))
            elif at==self.cancel:
                self.rest_seconds+=at-self.since
                self.live=False
                self.cancel=math.inf
                self.report(at,'cancelled')
            elif at==self.activate:
                self.activate=math.inf
                book=self.book(at,state,self.maker)
                if not book or (self.price<=book[0][0][0] if self.plan=='A' else self.price>=book[1][0][0]):
                    self.report(at,'rejected')
                    continue
                side=book[self.plan=='A']
                self.ahead=sum(q for p,q in side if p==self.price)
                self.live=True
                self.since=at
                src,received,_=state[self.maker+'_book']
                self.source_floor=src+(at-received)
                self.report(at,'resting',ahead=self.ahead,px=self.price)
            elif at==self.due:
                self.due=math.inf
                arrival=self.executable(at,state,self.sent)
                direction=1 if self.plan=='A' else -1
                if not arrival or direction*(arrival[1]/self.reference-1)*10000+self.slip>3:
                    self.report(at,'hedge_failed')
                    self.stopped=True
                    self.pull(at)
                    continue
                q,px=arrival
                actual=px*(1+direction*self.slip/10000)
                self.drift+=direction*(actual-self.reference)*q
                self.entry_basis+=direction*(self.price-actual)*q
                d=self.spec['derive']
                self.fees+=q*actual*.00035 if self.plan=='B' else q*actual*float(d['taker_fee_rate'])+float(d['base_fee'])
                self.open=max(0,self.open-q)
                self.paired+=q
                if self.arrival is None:
                    self.arrival=at
                self.report(at,'hedged',qty=q,px=actual)
                self.try_hedge(at,state)
            else:
                self.deadline=math.inf
                if self.open>1e-12:
                    self.report(at,'timeout')
                    self.pull(at)
                    self.stopped=True

    def summary(self):
        return dict(plan=self.plan,counts=dict(self.count),rest_seconds=self.rest_seconds,
            filled=self.filled,paired=self.paired,
            unhedged=self.open,peak_exposure_usd=self.peak,
            wait_to_threshold_s=None if self.eligible is None else self.eligible-self.first,
            first_hedge_s=None if self.arrival is None else self.arrival-self.first,
            fees_usd=self.fees,hedge_drift_usd=self.drift,paired_entry_basis_usd=self.entry_basis,
            maker_markout_10s_usd=sum(self.marks) if self.marks else None,
            terminal='EXPOSED' if self.open>1e-12 else 'PAIRED' if self.paired else 'NO_FILL')


def replay(path,delay):
    ready=set()
    seen=set()
    state={}
    tape=Counter()
    previous=-1
    valid=0
    with (gzip.open(path,'rt',encoding='utf8') if path.suffix=='.gz' else path.open(encoding='utf8')) as f:
        for line in f:
            t,wall,v,kind,data=json.loads(line)
            require(t>=previous,'out of sequence')
            previous=t
            if kind=='spec':
                spec=data
                plans=[Entry(k,spec,delay=delay) for k in ('B','A')]
                continue
            for e in plans:
                e.advance(t,state)
            if kind=='end':
                break
            if kind=='ready':
                ready.add(v)
            if kind in ('book','rate'):
                state[v+'_'+kind]=data[0],t,data[1]
            elif kind=='trade':
                tape[v]+=1
                trade=tape_trade(v,data)
                key=(v,data['trade_id'] if v=='derive' else tuple(sorted(data.items())))
                if not trade or key in seen or not -1<=wall-trade[-1]<=2:
                    continue
                seen.add(key)
                for e in plans:
                    if e.maker==v:
                        e.match(t,state,*trade)
            if len(ready)<2:
                continue
            current={k:(src,wall-(t-r),x) for k,(src,r,x) in state.items()}
            try:
                scenarios=model(spec,current,wall,.1,12,1,2500)['scenarios']
                valid+=1
            except ValueError:
                scenarios=None
            for e in plans:
                e.try_hedge(t,state)
                row=scenarios[4 if e.plan=='B' else 0] if scenarios else None
                e.quote(t,state,row and row['net_usd']>0 and row['hourly_usd']>0)
        else:
            raise ValueError('incomplete recording')
    require(len(ready)==2 and valid,'no synchronized observations')
    for e in plans:
        if e.live:
            e.rest_seconds+=t-e.since
    return dict(seconds=t,trade_messages=dict(tape),valid_events=valid,hedge_delay_ms=round(delay*1000),
                plans=[dict(**e.summary(),events=e.events) for e in plans])


if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('path',type=Path)
    args=p.parse_args()
    results=[replay(args.path,ms/1000) for ms in (100,200,500)]
    args.path.with_suffix('.paper.json').write_text(json.dumps(results,indent=2),encoding='utf8')
    for result in results:
        for e in result['plans']:
            e.pop('events')
        print(json.dumps(result))

