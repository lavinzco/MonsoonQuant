"""Multi-market paper execution. Public feed only; no account API."""
import argparse
import asyncio
from collections import deque
import csv
import gzip
import json
from pathlib import Path
from portfolio import EPS, Portfolio
from rotation import update
from scanner import positive, require
from multi_record import capture

SYMBOLS='ANT US500 CRCL META BTC ETH'.split()


def busy(p):
    return bool(p.order or p.action or abs(p.b)>EPS or abs(p.l)>EPS)


class Pool:
    def __init__(self,slots=3,usd=100,hours=24,cap=1000,risk=200,fee=0,slip=1):
        require(1<=slots<=10 and 0<usd<=risk<=200 and usd<=cap<=5000,'invalid pool limits')
        self.slots,self.usd,self.cap,self.risk=slots,usd,cap,risk
        self.options=dict(usd=usd,hours=hours,fee=fee,slip=slip)
        self.legs={}
        self.now=None
        self.high=10000.
        self.dd=self.peak=0.
        self.stop=False
        self.curve=deque(maxlen=900)
        self.last={}
        self.rows=[]
        self.scans=0

    def reset(self,specs):
        for s,p in self.legs.items():
            if abs(p.b)+abs(p.l)>EPS:
                require(s in specs and all(p.specs[s][v][key]==specs[s][v][key] for v,key in
                        [('bulk','symbol'),('lighter','market_id')]),'missing or changed held contract')
            p.gap()
            p.specs={}
        for s,spec in specs.items():
            if s not in self.legs:
                self.legs[s]=Portfolio(**self.options)
            p=self.legs[s]
            p.specs={s:spec}
            p.books={s:{}}

    def event(self,event):
        t,wall,s,v,k,ts,x=event
        if k=='spec':
            self.origin=wall-t
            self.reset(x)
        now=self.origin+t
        require(self.now is None or now>=self.now,'reversed or overlapping input')
        self.now=now
        for p in self.legs.values():
            if busy(p) or k=='scan':
                p.advance(now)
        if k=='scan':
            self.allocate()
            return
        if not s:
            return
        p=self.legs[s]
        update(p.books[s],now,v,k,ts,x)
        if not busy(p):
            return
        if k=='gap' or (v,'ready') not in p.books[s]:
            if p.order:
                p.log('queue_reset')
                p.order=None
        if k=='trade' and v=='bulk':
            p.trade(ts,x)
        p.hedge()
        if abs(p.b+p.l)>EPS:
            self.peak=max(self.peak,sum(self.residual(a) for a in self.legs.values()))

    def residual(self,p):
        if abs(p.b+p.l)<=EPS:
            return 0.
        book=p.fresh('bulk')
        return abs(p.b+p.l)*book[1][0][0] if book else p.usd

    def admit(self, symbol, occupied):
        return True

    def allocate(self):
        legs=self.legs
        quotes={s:p.quotes() for s,p in legs.items()}
        best={s:max(q.values(),key=lambda x:x['net']) for s,q in quotes.items() if q}
        ranked=sorted((s for s,r in best.items() if r['net']>0 and r['hourly_usd']>0),
                      key=lambda s:(-best[s]['net'],s))
        active={s for s,p in legs.items() if busy(p)}
        marks={s:p.equity() for s,p in legs.items()}
        equity=None if None in marks.values() else 10000+sum(m-10000 for m in marks.values())
        if equity is not None:
            self.high=max(self.high,equity)
            self.dd=max(self.dd,self.high-equity)
        closed=sum(p.closed for p in legs.values())
        self.stop |= closed<=-20 or any(p.missing for p in legs.values())
        residual=sum(self.residual(p) for p in legs.values())
        reserve=sum((p.order['left']*p.order['px'] if p.order else 0) for p in legs.values())
        blocked=self.stop or equity is None or residual>EPS
        limit=min(self.slots,int(self.cap//min(p.usd for p in legs.values())))
        reserved=sum(legs[s].usd for s in active)
        free=limit-len(active)
        incoming=[s for s in ranked if s not in active and legs[s].clock>=legs[s].cooldown]
        # One replacement at a time. No reuse of funds while a cancel/exit is pending.
        replace=None
        if not blocked and not free and incoming and all(not legs[s].action for s in active):
            held=[s for s in active if legs[s].b and not legs[s].order and legs[s].route in quotes[s]]
            if held:
                replace=min(held,key=lambda s:(quotes[s][legs[s].route]['hourly_usd'],s))
                target=incoming[0]
                if (reserved-legs[replace].usd+legs[target].usd>self.cap+EPS
                        or not self.admit(target,active-{replace})):
                    replace=None
        for s in sorted(active):
            p=legs[s]
            q=quotes[s].copy()
            if s==replace:
                candidate=best[incoming[0]]
                q[candidate['route']]=candidate
            p.scan(q,allow=not blocked or abs(p.b+p.l)>EPS)
        for s in incoming:
            if blocked or free<=0:
                break
            p=legs[s]
            if (reserve+p.usd>self.risk+EPS or reserved+p.usd>self.cap+EPS
                    or not self.admit(s,active)):
                continue
            p.scan(quotes[s])
            if p.order:
                active.add(s)
                reserve+=p.usd
                reserved+=p.usd
                free-=1
        self.rows=[]
        for s,p in legs.items():
            r=best.get(s,{})
            status=('EXPOSED' if abs(p.b+p.l)>EPS else 'PAIRED' if p.b else
                    'ORDER' if p.order else 'WAIT' if r else 'NO_DATA')
            self.rows.append(dict(symbol=s,status=status,holding=p.route if busy(p) else None,
                candidate=r.get('route'),net=r.get('net'),carry=r.get('carry'),cost=r.get('cost'),
                bulk=p.b,lighter=p.l,fees=p.fees,funding=p.funding,fills=p.counts['maker_fill'],
                pnl=None if marks[s] is None else marks[s]-10000))
        self.rows.sort(key=lambda x:-x['net'] if x['net'] is not None else float('inf'))
        self.scans+=1
        self.last=dict(epoch=self.now,equity=equity,closed=closed,dd=self.dd,
            fees=sum(p.fees for p in legs.values()),funding=sum(p.funding for p in legs.values()),
            reserved=reserved,slots=limit-free,unhedged=residual,peak=self.peak,
            paused=blocked,missing_rates=sum(p.missing for p in legs.values()))
        self.curve.append([self.now,equity])


async def run(a):
    pool=Pool(a.slots,a.usd,a.hours,a.cap,a.risk,a.light_fee,a.slip)
    out=a.out
    out.mkdir(parents=True,exist_ok=False)
    template=Path(__file__).with_name('monitor.html').read_text(encoding='utf-8-sig')
    def publish(live):
        data=dict(account=pool.last,markets=pool.rows,curve=list(pool.curve),live=live,
                  hours=a.hours,scans=pool.scans,slots=a.slots,usd=a.usd)
        payload=json.dumps(data,allow_nan=False).replace('<',r'\u003c')
        tmp=out/'monitor.tmp'
        tmp.write_text(template.replace('__PAYLOAD__',payload),encoding='utf8')
        tmp.replace(out/'monitor.html')
    with (out/'equity.csv').open('w',newline='') as equity,(out/'markets.csv').open('w',newline='') as market, \
         (out/'events.jsonl').open('w') as log:
        ew,mw=csv.writer(equity),csv.writer(market)
        def consume(event):
            pool.event(event)
            if event[4]!='scan':
                return
            if pool.scans==1:
                ew.writerow(pool.last.keys())
                mw.writerow(['epoch',*pool.rows[0]])
            ew.writerow(pool.last.values())
            mw.writerows([pool.now,*row.values()] for row in pool.rows)
            for p in pool.legs.values():
                for item in p.events:
                    print(json.dumps(item),file=log)
                p.events.clear()
            if a.live and pool.scans%5==1:
                equity.flush()
                market.flush()
                log.flush()
                publish(True)
        if a.live:
            await capture(out/'part-0001.jsonl.gz',a.symbols,a.seconds,consume)
        else:
            paths=sorted(a.input.glob('part-*.jsonl.gz')) if a.input.is_dir() else [a.input]
            for path in paths:
                with gzip.open(path,'rt') as tape:
                    for line in tape:
                        consume(json.loads(line))
        require(pool.scans,'no scans')
        publish(False)
        print(pool.scans,pool.last)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    src=parser.add_mutually_exclusive_group(required=True)
    src.add_argument('--input',type=Path)
    src.add_argument('--live',action='store_true')
    parser.add_argument('out',type=Path)
    parser.add_argument('--symbols',nargs='+',default=SYMBOLS)
    parser.add_argument('--seconds',type=positive,default=120)
    parser.add_argument('--hours',type=positive,default=24)
    parser.add_argument('--slots',type=int,default=3)
    parser.add_argument('--usd',type=positive,default=100)
    parser.add_argument('--cap',type=positive,default=1000)
    parser.add_argument('--risk',type=positive,default=200)
    parser.add_argument('--light-fee',type=float,default=0)
    parser.add_argument('--slip',type=float,default=1)
    asyncio.run(run(parser.parse_args()))
