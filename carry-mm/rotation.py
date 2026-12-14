"""Replay a normalized public tape. Decisions are hypothetical, never orders."""
import argparse
import csv
from decimal import Decimal
import gzip
import json
from pathlib import Path
from scanner import number,positive,require,vwap
from multi_record import VENUES


def evaluate(s,spec,state,t,wall,usd,hours,slip,light_fee):
    books=[]
    rates=[]
    times=[]
    for v in VENUES:
        require((v,'ready') in state,'waiting_for_trades')
        for kind,ttl in [('book',1.5),('rate',5)]:
            require((v,kind) in state,'waiting_'+v+'_'+kind)
            recv,ts,data=state[v,kind]
            require(0<=t-recv<=ttl and -2<=wall-ts<=ttl+2,'stale_'+v+'_'+kind)
            if kind=='book':
                bid,ask=data
                require(bid and ask and bid[0][0]<ask[0][0],'bad_book')
                require(all(a[0]>b[0] for a,b in zip(bid,bid[1:])) and
                        all(a[0]<b[0] for a,b in zip(ask,ask[1:])),'order_error')
                books.append(data)
                times.append((recv,ts))
            else:
                rates.append(data)
    require(abs(times[0][0]-times[1][0])<=.75 and abs(times[0][1]-times[1][1])<=1.5,'book_skew')
    (bb,ba),(lb,la)=books
    (bf,bm,bi),lr=rates
    lf,lm,li=lr[:3]
    gap=(bi/li-1)*10000
    require(abs(gap)<=50,'index_gap_over_50bp')
    b,l=spec['bulk'],spec['lighter']
    step=Decimal(1).scaleb(-int(l['supported_size_decimals']))
    require(step%Decimal(str(b['sizeIncrement']))==0,'size_grid')
    q=float(Decimal(str(usd/max(ba[0][0],la[0][0],bm,lm)))//step*step)
    require(q>=float(l['min_base_amount']) and q*bb[0][0]>=float(b['minNotional']) and
            q*lb[0][0]>=float(l['min_quote_amount']),'order_too_small')
    for sign in (1,-1):
        short=sign==1
        maker=ba[0][0] if short else bb[0][0]
        hedge=vwap(la if short else lb,q)
        bc=vwap(ba if short else bb,q)
        lc=vwap(lb if short else la,q)
        hourly=sign*q*(bm*bf-lm*lf)
        entry=sign*q*(maker-hedge)
        close=sign*q*(lc-bc)
        fees=q*(bc*3.5+(hedge+lc)*light_fee)/10000
        reserve=q*(bc+hedge+lc)*slip/10000
        cost=fees+reserve-entry-close
        n=q*maker
        yield dict(route=s+('-short' if short else '-long'),qty=q,notional=n,
                   index_gap_bp=gap,bulk_bp_h=bf*10000,lighter_bp_h=lf*10000,
                   maker=maker,hedge=hedge,bulk_close=bc,lighter_close=lc,
                   hourly_usd=hourly,fees=fees,slip=reserve,cost=cost,carry=hours*hourly,
                   net=hours*hourly-cost,stress=hours*hourly-cost-n*.001,
                   be_h=max(0,cost/hourly) if hourly>0 else None)


def rank(rows,current,buffer_bp):
    old=next((x for x in rows if x['route']==current),None)
    if current and not old:
        return 'UNKNOWN_CURRENT'
    candidates=sorted((x for x in rows if x['hourly_usd']>0 and x['net']>0),
                      key=lambda x:x['net'],reverse=True)
    if not candidates:
        return 'NO_EDGE'
    best=candidates[0]
    if not old:
        return 'WATCH '+best['route']
    # Close old now vs close it later at the same frozen book: common cost cancels.
    if best!=old and best['net']>old['carry']+old['notional']*buffer_bp/10000:
        return 'SWITCH_REVIEW '+best['route']
    return 'HOLD_REVIEW '+current


def update(state,t,v,k,ts,x):
    if k=='gap':
        for key in list(state):
            if key[0]==v:
                del state[key]
    elif k in ('book','rate','ready'):
        prior=state.get((v,k))
        if prior and ts is not None and ts<prior[1]:
            update(state,t,v,'gap',None,None)
            return
        state[v,k]=t,ts,x


def replay(a):
    from collections import Counter
    counts=Counter()
    valid=set()
    with gzip.open(a.tape,'rt',encoding='utf8') as f,a.out.open('x',encoding='utf8',newline='') as out:
        writer=None
        for line in f:
            t,wall,s,v,k,ts,data=json.loads(line)
            if k=='spec':
                specs=data
                states={name:{} for name in specs}
            elif k=='scan':
                rows=[]
                for name,spec in specs.items():
                    try:
                        pair=list(evaluate(name,spec,states[name],t,wall,a.usd,a.hours,a.slip,a.light_fee))
                        valid.add(name)
                        rows.extend(pair)
                    except ValueError as exc:
                        counts[name+' '+str(exc)]+=1
                label=rank(rows,a.current,a.buffer)
                counts[label]+=1
                for x in sorted(rows,key=lambda r:-r['net']):
                    if writer is None:
                        writer=csv.DictWriter(out,fieldnames=['epoch','decision',*x])
                        writer.writeheader()
                    writer.writerow(dict(epoch=wall,decision=label,**x))
            else:
                update(states[s],t,v,k,ts,data)
    print(counts)
    require(valid==set(specs),'not all symbols produced valid quotes')


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('tape',type=Path)
    p.add_argument('out',type=Path)
    p.add_argument('--hours',type=positive,default=12)
    p.add_argument('--usd',type=positive,default=100)
    p.add_argument('--slip',type=number,default=1)
    p.add_argument('--light-fee',type=number,default=0)
    p.add_argument('--current',help='hypothetical current holding e.g. ANT-long (Bulk long)')
    p.add_argument('--buffer',type=number,default=3)
    args=p.parse_args()
    require(min(args.slip,args.light_fee,args.buffer)>=0,'negative costs')
    replay(args)
