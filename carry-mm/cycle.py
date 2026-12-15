"""US500 replay ledger. Only market data, never places orders."""
import argparse
import csv
import gzip
import json
import math
from collections import Counter
from pathlib import Path

from paper import Entry, tape_trade
from scanner import model, require, vwap, positive

Q = .1
INITIAL = 10000.
DELAY = .2
SLIP = .0001


def takers(state,closing):
    bulk = state['bulk_book'][2][int(closing)]
    derive = state['derive_book'][2][int(not closing)]
    return vwap(bulk,Q), vwap(derive,Q)


def taker_fees(spec,b,d):
    terms=spec['derive']
    return Q*(b*.00035+d*float(terms['taker_fee_rate']))+float(terms['base_fee'])


def c_net(spec,state,funding):
    b,d=takers(state,False)
    x,y=takers(state,True)
    return (funding + Q*(b-d-x+y) - Q*SLIP*(b+d+x+y)
            - taker_fees(spec,b,d)-taker_fees(spec,x,y))


class Ledger:
    def __init__(self,plan,spec,epoch,hours):
        self.plan,self.spec,self.epoch,self.hours=plan,spec,epoch,hours
        self.entry=None
        self.b=self.d=self.cash=self.fees=self.bf=self.df=0.
        self.clock=self.realized=self.dd=self.next_order=self.unpriced=0.
        self.high=self.equity=INITIAL
        self.opened=self.pending=None
        self.pos=0
        self.trades=[]
        self.stats=Counter()
        self.peak=0.
        self.exit_check=None
        self.best_exit=None

    def accrue(self,t,state):
        require(t>=self.clock-1e-8,'time reversed')
        if self.d:
            _,received,(rate,_,idx)=state.get('derive_rate',(None,-math.inf,(0,0,0)))
            usable=max(0,min(t,received+4)-self.clock)
            self.df-=self.d*idx*rate*usable/3600
            self.unpriced+=max(0,t-self.clock-usable)
        if self.b:
            boundary=(math.floor((self.epoch+self.clock)/3600)+1)*3600
            _,received,(rate,mark,_)=state.get('bulk_rate',(None,-math.inf,(0,0,0)))
            while boundary<=self.epoch+t:
                if boundary-self.epoch-received<=4:
                    self.bf-=self.b*mark*rate
                    self.stats['bulk_boundaries']+=1
                else:
                    self.stats['missing_boundary']+=1
                boundary+=3600
        self.clock=t

    def fill(self,t,b,d,bpx,dpx,fee,kind):
        self.cash-=b*bpx+d*dpx+fee
        self.fees+=fee
        self.b+=b
        self.d+=d
        self.peak=max(self.peak,abs(self.b+self.d)*max(bpx,dpx))
        self.trades.append(dict(t=t,event=kind,bulk_qty=b,derive_qty=d,bulk_px=bpx,derive_px=dpx,
                                fee=fee,bulk_funding=self.bf,derive_funding=self.df))

    def consume(self,state):
        e=self.entry
        for r in e.events[self.pos:]:
            self.stats[r['event']]+=1
            if r['event'] not in ('fill','hedged'):
                continue
            self.accrue(r['t'],state)
            maker=r['event']=='fill'
            bulk=(self.plan=='A')==maker
            q,p=r['qty'],r['px']
            terms=self.spec['derive']
            if bulk:
                fee=0 if maker else q*p*.00035
            else:
                fee=q*p*float(terms['maker_fee_rate' if maker else 'taker_fee_rate'])
                if not maker:
                    fee+=float(terms['base_fee'])
            self.fill(r['t'],-q if bulk else 0,0 if bulk else q,p if bulk else 0,
                      0 if bulk else p,fee,r['event'])
            if abs(self.b+Q)<1e-10 and abs(self.d-Q)<1e-10:
                self.opened=r['t']
        self.pos=len(e.events)
        if self.opened is not None:
            self.entry=None
        elif not e.filled and self.pos>500:
            e.events.clear()
            self.pos=0

    def execute(self,t,state,closing,ref):
        # Both taker legs are an all-or-none simulation, not exchange atomicity.
        try:
            for v in ('bulk','derive'):
                src,received,_=state[v+'_book']
                require(0<=t-received<=1.5 and -1<=self.epoch+t-src<=2.5,'stale')
            require(abs(state['bulk_book'][1]-state['derive_book'][1])<=.75,'skew')
            b,d=takers(state,closing)
            sign=1 if closing else -1
            adverse=max(sign*(b/ref[0]-1),-sign*(d/ref[1]-1))
            require(adverse+SLIP<=.0003,'slip')
            require(b*Q>=float(self.spec['bulk']['minNotional']),'bulk_min')
        except ValueError:
            self.stats['taker_reject']+=1
            self.next_order=t+1
            return
        b*=1+sign*SLIP
        d*=1-sign*SLIP
        self.fill(t,sign*Q,-sign*Q,b,d,taker_fees(self.spec,b,d),'exit' if closing else 'entry')
        if closing:
            self.realized=self.cash+self.df+self.bf
            self.trades[-1]['cumulative_closed_pnl']=self.realized
            self.stats['closed']+=1
            self.opened=None
            self.b=self.d=0.
            self.next_order=t+1
        else:
            self.opened=t
            self.stats['dual_entry']+=1

    def advance(self,t,state):
        if self.pending and self.pending[0]<=t:
            due,closing,ref=self.pending
            self.pending=None
            self.accrue(due,state)
            self.execute(due,state,closing,ref)
        if self.entry:
            self.entry.advance(t,state)
            self.consume(state)
        self.accrue(t,state)

    def decision(self,t,state,rows,trade):
        if self.pending or t<self.next_order:
            return
        if self.opened is not None:
            if rows and (t-self.opened>=3600*self.hours or rows[0]['hourly_usd']<=0
                         or (self.equity is not None and self.equity<=INITIAL-20)):
                self.pending=t+DELAY,True,takers(state,True)
            return
        if self.realized<=-20 or self.stats['limit_breach'] or self.unpriced or self.stats['missing_boundary']:
            if not self.entry:
                return
        if self.plan=='C':
            if rows and rows[0]['hourly_usd']>0 and c_net(self.spec,state,rows[0]['funding_usd'])>0:
                self.pending=t+DELAY,False,takers(state,False)
            return
        if self.entry is None:
            self.entry=Entry(self.plan,self.spec,delay=DELAY)
            self.pos=0
        e=self.entry
        if trade and e.maker==trade[0]:
            e.match(t,state,*trade[1:])
        e.try_hedge(t,state)
        # Use the actual exit style for the entry hurdle.
        row=rows[1 if self.plan=='A' else 5] if rows else None
        e.quote(t,state,row and row['hourly_usd']>0 and row['net_usd']>0)
        self.consume(state)

    def mark(self,t,state):
        value=self.cash+self.bf+self.df
        for key,q in [('bulk_book',self.b),('derive_book',self.d)]:
            if q:
                if key not in state or t-state[key][1]>1.5:
                    self.stats['stale_marks']+=1
                    self.equity=None
                    return
                bids,asks=state[key][2]
                value+=q*(bids[0][0]+asks[0][0])/2
        self.equity=INITIAL+value
        self.high=max(self.high,self.equity)
        self.dd=max(self.dd,self.high-self.equity)

    def check_exit(self,t,state):
        """Instant book liquidation estimate. Never changes simulated positions."""
        if self.opened is None:
            return None
        b,d=takers(state,True)
        b*=1+SLIP
        d*=1-SLIP
        fee=taker_fees(self.spec,b,d)
        net=self.cash+self.bf+self.df+Q*(d-b)-fee
        self.exit_check=dict(t=t,bulk_buy=b,derive_sell=d,exit_fee=fee,net_usd=net)
        if self.best_exit is None or net>self.best_exit['net_usd']:
            self.best_exit=self.exit_check
        return net

    def summary(self):
        return dict(counts=dict(self.stats),equity=self.equity,max_drawdown_usd=self.dd,
                    last_paired_exit_estimate=self.exit_check,best_paired_exit_estimate=self.best_exit,
                    closed_pnl=self.realized,fees=self.fees,bulk_funding_proxy=self.bf,
                    derive_funding_proxy=self.df,missing_derive_seconds=self.unpriced,
                    bulk_qty=self.b,derive_qty=self.d,peak_unhedged_usd=self.peak,
                    funding_complete=self.unpriced<1e-6 and not self.stats['missing_boundary'],
                    state=('EXPOSED' if abs(self.b+self.d)>1e-10 else
                           'PARTIAL_BELOW_MINIMUM' if 1e-10<self.d<Q-1e-10 else
                           'OPEN' if self.b else 'FLAT'),fills=self.trades)


def run(path,hours,out):
    ready=set()
    state={}
    seen=set()
    incomplete=True
    trades=Counter()
    valid=0
    last=-1
    out.mkdir(parents=True,exist_ok=True)
    with (gzip.open(path,'rt',encoding='utf8') if path.suffix=='.gz' else path.open(encoding='utf8')) as f, \
         (out/'equity.csv').open('w',encoding='utf8',newline='') as curve:
        writer=csv.writer(curve)
        writer.writerow(['utc_epoch','A_usd','B_usd','C_usd','A_exit_pnl','B_exit_pnl','C_exit_pnl'])
        for line in f:
            if not line.endswith('\n'):
                break
            event_time,wall,v,kind,data=json.loads(line)
            if kind=='gap':
                break
            t=event_time
            if kind=='spec':
                spec=data
                epoch=wall-t
                plans=[Ledger(p,spec,epoch,hours) for p in 'ABC']
                continue
            for p in plans:
                p.advance(t,state)
            trade=None
            if kind=='ready':
                ready.add(v)
            elif kind in ('rate','book'):
                state[v+'_'+kind]=data[0],t,data[1]
            elif kind=='trade':
                trades[v]+=1
                decoded=tape_trade(v,data)
                key=(v,data['trade_id'] if v=='derive' else tuple(sorted(data.items())))
                if decoded and key not in seen and -1<=wall-decoded[-1]<=2:
                    trade=(v,*decoded)
                    seen.add(key)
            elif kind=='end':
                incomplete=False
            if len(ready)<2:
                continue
            current={k:(src,wall-(t-recv),x) for k,(src,recv,x) in state.items()}
            try:
                rows=model(spec,current,wall,Q,hours,1,2500)['scenarios']
                valid+=1
            except ValueError:
                rows=None
            for p in plans:
                if kind!='end':
                    p.decision(t,state,rows,trade)
                p.mark(t,state)
            estimates=[p.check_exit(t,state) if rows else None for p in plans]
            if int(t)>last or kind=='end':
                writer.writerow([wall,*[p.equity for p in plans],*estimates])
                last=int(t)
        require(valid,'no aligned market data')
    result=dict(start=epoch,seconds=t,incomplete=incomplete,hold_hours=hours,valid_events=valid,
                trade_messages=dict(trades),
                plans={p.plan:p.summary() for p in plans})
    (out/'report.json').write_text(json.dumps(result,indent=2),encoding='utf8')
    return result


if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('path',type=Path)
    p.add_argument('out',type=Path)
    p.add_argument('--hours',type=positive,default=12)
    args=p.parse_args()
    result=run(args.path,args.hours,args.out)
    for row in result['plans'].values():
        row.pop('fills')
    print(json.dumps(result))
