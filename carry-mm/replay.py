import csv
import json
from collections import Counter
from pathlib import Path
from statistics import median
import sys
from scanner import model


def summarize(path):
    counts = Counter()
    rows = []
    with path.open(encoding='utf8') as stream:
        for line in stream:
            r = json.loads(line)
            if r.get('type') == 'contracts':
                spec = r['spec']
                continue
            counts[r['status']] += 1
            if 'scenarios' not in r:
                continue
            replay = model(spec,r['state'],r['ts'],r['qty'],r['hold_h'],r['slip_bp_per_taker'],r.get('cap',2500))
            # Legacy snapshots logged A alone. Reconstruct B from the very same books.
            expected = replay['scenarios']
            if r['scenarios'] and 'plan' not in r['scenarios'][0]:
                expected = expected[:4]
            for old,new in zip(r['scenarios'],expected,strict=True):
                if old.get('plan','A')!=new['plan'] or abs(old['net_usd']-new['net_usd'])>1e-8:
                    raise ValueError('replay mismatch')
            a,b = replay['scenarios'][:2]
            m,t = replay['scenarios'][4:6]
            rows.append(dict(utc=r['utc'],qty=r['qty'],hours=r['hold_h'],bulk_ask=a['maker_entry'],
                derive_buy=a['hedge_entry'],bulk_bp_h=r['bulk_bp_h'],derive_bp_h=r['derive_bp_h'],
                index_gap_bp=r['oracle_gap_bp'],basis_bp=a['entry_basis_bp'],funding_usd=a['funding_usd'],
                maker_cost=a['cost_usd'],taker_cost=b['cost_usd'],maker_net=a['net_usd'],taker_net=b['net_usd'],
                maker_be_h=a['first_be_h'],taker_be_h=b['first_be_h'],
                adverse_10bp_taker_net=b['adverse_10bp_usd'],
                B_derive_bid=m['maker_entry'],B_bulk_sell=m['hedge_entry'],
                B_min_fill=m['min_hedgeable_fill_qty'],B_maker_cost=m['cost_usd'],
                B_taker_cost=t['cost_usd'],B_maker_net=m['net_usd'],B_taker_net=t['net_usd'],
                B_maker_be_h=m['first_be_h'],B_taker_be_h=t['first_be_h'],
                B_adverse_10bp_maker_net=m['adverse_10bp_usd'],B_adverse_10bp_taker_net=t['adverse_10bp_usd'],
                B_minus_A_maker=m['net_usd']-a['net_usd'],B_minus_A_taker=t['net_usd']-b['net_usd']))
    print(counts)
    if not rows:
        raise ValueError('no valid observations')
    with path.with_suffix('.csv').open('w',encoding='utf8',newline='') as f:
        writer = csv.DictWriter(f,fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    print(rows[0]['utc'],rows[-1]['utc'])
    for k in list(rows[0])[1:]:
        values = [r[k] for r in rows if r[k] is not None]
        if values:
            print(k,len(values),*[round(x,5) for x in (min(values),median(values),max(values))])


if __name__=='__main__':
    summarize(Path(sys.argv[1]))
