"""Continuous US500 offline replay across long_record segments. No account access."""
import argparse
import csv
import gzip
import json
import math
from pathlib import Path

from cycle import Ledger, Q, c_net, takers
from paper import tape_trade
from scanner import model, positive, require, validate


def terms(spec):
    return tuple(spec[v][k] for v, keys in [
        ('bulk', ('symbol','sizeIncrement','minNotional','tickSize')),
        ('derive', ('instrument_name','minimum_amount','amount_step','tick_size',
                    'maker_fee_rate','taker_fee_rate','base_fee'))] for k in keys)


class Account(Ledger):
    def __init__(self, plan, spec, epoch, hours, limit):
        super().__init__(plan, spec, epoch, hours)
        self.limit = limit
        self.label = ('control' if limit is None else 'guard')+'_'+plan
        self.max_required = 0.

    def disconnect(self):
        if self.pending or (self.entry and (self.entry.live or
                min(self.entry.activate,self.entry.due)<math.inf)):
            self.stats['queue_resets'] += 1
        self.pending = self.entry = self.exit_check = None
        self.pos = 0
        if self.b or self.d:
            self.stats['held_at_break'] += 1
            self.equity = None
        if self.opened is None and (self.b or self.d):
            self.stats['unresolved_partial'] += 1

    def decision(self,t,state,rows,trade):
        # A disconnected partial position has no trustworthy in-flight order state.
        if self.stats['unresolved_partial']:
            return
        if self.opened is None and not self.pending and rows and not (self.entry and self.entry.filled):
            row = rows[1 if self.plan=='A' else 5]
            net = c_net(self.spec,state,rows[0]['funding_usd']) if self.plan=='C' else row['net_usd']
            if row['hourly_usd']>0 and net>0:
                # Even the dual-taker arm must budget for a one-leg failure.
                notional = Q*max(*takers(state,False),*takers(state,True))*1.0001
                self.max_required = max(self.max_required,notional)
                self.stats['positive_events'] += 1
                if self.limit is not None and notional>self.limit:
                    self.stats['budget_blocked_events'] += 1
                    if not self.entry:
                        return
                    rows = None
        super().decision(t,state,rows,trade)


def run(folder, out, hours=24, limit=200, compare=False):
    require(math.isfinite(hours) and hours>0 and 0<limit<=200,'invalid hours or risk limit')
    paths = sorted(p for p in folder.glob('part-*') if p.name.endswith(('.jsonl','.jsonl.gz')))
    require(paths and len({p.name.split('.')[0] for p in paths})==len(paths),
            'missing or duplicate parts')
    out.mkdir(parents=True,exist_ok=False)
    accounts, parts, seen = [], [], set()
    origin = last = signature = None
    last_sample = -1
    valid = 0
    with (out/'equity.csv').open('x',encoding='utf8',newline='') as f:
        curve = csv.writer(f)
        for path in paths:
            ready,state,rows = set(),{},None
            opener = gzip.open if path.suffix=='.gz' else open
            with opener(path,'rt',encoding='utf8') as tape:
                first = tape.readline()
                require(first.endswith('\n'), 'incomplete header')
                offset,wall,_,kind,spec = json.loads(first)
                require(kind=='spec','missing spec')
                validate(spec,Q)
                start = wall-offset
                if origin is None:
                    origin = start
                    signature = terms(spec)
                    accounts = [Account(p,spec,origin,hours,budget)
                                for budget in ([limit,None] if compare else [limit]) for p in 'ABC']
                    curve.writerow(['epoch','part',*[a.label for a in accounts]])
                require(signature==terms(spec),'contract or fee terms changed')
                t = wall-origin
                require(last is None or t>=last,'overlapping or reversed segments')
                gap = 0 if last is None else t-last
                if last is not None:
                    for a in accounts:
                        a.disconnect()
                        a.accrue(t,{})
                    curve.writerow([wall,path.name,*[a.equity for a in accounts]])
                before = valid
                ending = 'eof'
                for line in tape:
                    if not line.endswith('\n'):
                        ending = 'truncated'
                        break
                    offset,wall,v,k,x = json.loads(line)
                    if k=='gap':
                        ending = 'gap'
                        break
                    require(k!='spec','unexpected spec')
                    now = start-origin+offset
                    require(now>=t,'reversed time')
                    t = now
                    epoch = origin+t
                    for a in accounts:
                        a.advance(t,state)
                    trade = None
                    if k=='ready':
                        ready.add(v)
                    elif k in ('rate','book'):
                        state[v+'_'+k] = x[0],t,x[1]
                    elif k=='trade':
                        decoded = tape_trade(v,x)
                        key = (v,x['trade_id'] if v=='derive' else tuple(sorted(x.items())))
                        if decoded and key not in seen and -1<=epoch-decoded[-1]<=2:
                            trade = (v,*decoded)
                            seen.add(key)
                    if k=='end':
                        ending = 'end'
                    if not {'bulk','derive'} <= ready:
                        continue
                    current = {key:(src,origin+received,data) for key,(src,received,data) in state.items()}
                    try:
                        rows = model(spec,current,epoch,Q,hours,1,2500)['scenarios']
                        valid += 1
                    except ValueError:
                        rows = None
                    for a in accounts:
                        if k!='end':
                            a.decision(t,state,rows,trade)
                        a.mark(t,state)
                    if int(t)>last_sample or k=='end':
                        curve.writerow([epoch,path.name,*[a.equity for a in accounts]])
                        last_sample = int(t)
                for a in accounts:
                    a.mark(t,state)
                    a.exit_check = None
                    if valid>before and rows:
                        a.check_exit(t,state)

                parts.append(dict(file=path.name, gap_s=gap, end=ending, seconds=t-(start-origin),
                                  valid_events=valid-before))
                last = t
    require(valid,'no aligned market data')
    result = dict(start=origin, elapsed_s=last, hours=hours, limit=limit, parts=parts,
                  gap_s=sum(p['gap_s'] for p in parts), valid_events=valid,
                  plans={a.label:dict(**a.summary(),max_required_usd=a.max_required,
                                      limit_usd=a.limit) for a in accounts})
    (out/'summary.json').write_text(json.dumps(result,allow_nan=False,indent=2),encoding='utf8')
    return result


if __name__=='__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('folder',type=Path)
    parser.add_argument('out',type=Path)
    parser.add_argument('--hours',type=positive,default=24)
    parser.add_argument('--limit',type=positive,default=200)
    parser.add_argument('--compare',action='store_true',help='also simulate historical unguarded controls')
    args = parser.parse_args()
    result = run(**vars(args))
    print('parts',len(result['parts']),'gap_s',round(result['gap_s'],2),'valid',result['valid_events'])
    for name,x in result['plans'].items():
        print(name,x['state'],'blocked',x['counts'].get('budget_blocked_events',0),
              'closed',x['counts'].get('closed',0),'peak',round(x['peak_unhedged_usd'],2),
              'funding_complete',x['funding_complete'])
