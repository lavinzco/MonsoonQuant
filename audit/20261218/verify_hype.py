"""Read chronologically ordered dextool live_tape*.jsonl[.gz]. CSV stdout, diagnostics stderr."""
import argparse, bisect, csv, gzip, json, math, sys
from collections import Counter
from datetime import datetime, timezone

MS = 1_000_000

def vwap(levels, qty):
    left, value = qty, 0
    for px, size in levels[:5]:
        value += px * min(left, size)
        left -= size
        if left <= 0:
            return value / qty

def replay(paths, out):
    books = {'coinbase': {}, 'txflow': {}}
    counts = Counter()
    for path in paths:
        op = gzip.open if path.endswith('.gz') else open
        with op(path, 'rb') as stream:
            for line in stream:
                if b'HYPE' not in line:
                    continue
                x = json.loads(line)
                if x['k'] != 'b' or x['s'] != 'HYPE' or x['e'] not in books:
                    continue
                bids, asks = x['b'], x['a']
                ok = bids and asks and bids[0][0] < asks[0][0] and all(
                    math.isfinite(v) and v > 0 for level in bids+asks for v in level)
                books[x['e']][x['t']] = ((bids[0][0]+asks[0][0])/2 if x['e']=='coinbase'
                                           else (bids, asks)) if ok else None
    leader, target = books.values()
    if not leader or not target:
        raise ValueError('Need both Coinbase and TxFlow HYPE books')
    lt, tt = sorted(leader), sorted(target)
    def quote(t):
        i = bisect.bisect_right(tt, t)-1
        return target[tt[i]] if i >= 0 and t-tt[i] <= 500*MS else None
    writer = csv.writer(out, lineterminator='\n')
    writer.writerow(['utc','jump_bp','delay_ms','status','entry','exit','net_bp','usd'])
    free = 0
    for t in lt:
        if t < free or not leader[t]:
            continue
        i = bisect.bisect_right(lt, t-500*MS)-1
        if i < 0 or t-lt[i] > 1000*MS or not leader[lt[i]]:
            continue
        jump = (leader[t]/leader[lt[i]]-1)*10000
        if abs(jump) < 16:
            continue
        q = quote(t)
        if not q or abs(leader[t]/((q[0][0][0]+q[1][0][0])/2)-1) > .01:
            counts['bad_signal_book'] += 1
            continue
        free = t+6000*MS
        side = int(jump > 0)
        for delay in (80,150,230,480,730):
            a = quote(t+delay*MS)
            b = quote(t+(delay+5000)*MS)
            qty = 1000/q[side][0][0]
            entry = vwap(a[side],qty) if a else None
            exit_px = vwap(b[1-side],qty) if b else None
            status = ('entry_missing' if not entry else 'exit_missing' if not exit_px else 'ok')
            counts[delay,status] += 1
            bp = usd = None
            if status == 'ok':
                usd = qty*((2*side-1)*(exit_px-entry)-.00045*(entry+exit_px))
                bp = usd*10000/(qty*entry)
            writer.writerow([datetime.fromtimestamp(t/1e9,timezone.utc).isoformat(),jump,delay,status,entry,exit_px,bp,usd])
    print(len(lt),len(tt),counts,file=sys.stderr)

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('paths',nargs='+')
    replay(parser.parse_args().paths,sys.stdout)
