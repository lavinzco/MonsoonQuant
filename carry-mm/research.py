"""Offline diagnostics for carry-mm pool tapes. No network or account access."""
import argparse
import csv
import gzip
import heapq
import json
import math
from collections import Counter, defaultdict
from pathlib import Path

from pool import Pool
from scanner import require

INITIAL = 10000
HORIZONS = (1, 5, 30, 60)


class Performance:
    def __init__(self):
        self.start = self.end = None
        self.scans = self.gaps = self.unknown = self.paused = 0
        self.max_interval = self.peak_reserved = self.reserve = self.exposure = 0.
        self.last = {}

    def add(self, row):
        t = float(row['epoch'])
        require(math.isfinite(t), 'bad timestamp')
        if self.start is None:
            self.start = t
        else:
            dt = t - self.end
            require(dt > 0, 'duplicate or reversed scan')
            self.gaps += dt > 2
            self.max_interval = max(dt, self.max_interval)
        self.end = t
        self.scans += 1
        self.paused += str(row['paused']) == 'True'
        self.reserve += float(row['reserved'])
        self.peak_reserved = max(self.peak_reserved,float(row['reserved']))
        self.exposure += float(row['unhedged']) > 1e-10
        equity = None if row['equity'] in ('', None) else float(row['equity'])
        self.unknown += equity is None
        self.last = dict(equity=equity, **{k: float(row[k]) for k in
                         ('closed', 'funding', 'fees', 'dd', 'peak', 'missing_rates', 'unhedged')})

    def result(self):
        require(self.scans, 'no complete scans')
        x = self.last
        net = None if x['equity'] is None else x['equity'] - INITIAL
        return dict(scans=self.scans, start=self.start, end=self.end,
                    elapsed_h=(self.end-self.start)/3600, scan_gaps=self.gaps,
                    max_interval_s=self.max_interval, unmarked=self.unknown,
                    paused=self.paused, exposed_scans=self.exposure,
                    mean_reserved_pct=self.reserve/self.scans/INITIAL*100,
                    net=net, open_pnl=None if net is None else net-x['closed'],
                    price_after_slip=None if net is None else net-x['funding']+x['fees'], **x)


def snapshot(path):
    stats = Performance()
    with path.open('rb') as f:
        # Bound the read to the initial size. Never consume a partially written line.
        left = path.stat().st_size
        def complete():
            nonlocal left
            while left:
                line = f.readline(left)
                if not line.endswith(b'\n'):
                    break
                left -= len(line)
                yield line.decode('utf8')
        for row in csv.DictReader(complete()):
            stats.add(row)
    return stats.result()


class Market:
    def __init__(self):
        self.count = Counter()
        self.pending = []
        self.cutoff = -math.inf
        self.mark = Counter()
        self.weight = Counter()
        self.slip = self.wins = self.with_fill = 0
        self.filled = False
        self.last = {}

    def record(self, e, slip):
        k = e['event']
        self.count[k] += 1
        if k == 'submit':
            self.filled = False
        if k == 'closed':
            self.wins += e['pnl'] > 0
            self.count['rotation_closes'] += e.get('reason') == 'rotation'
        if k in ('hedged', 'exit'):
            # Portfolio.take applies a signed multiplicative surcharge to VWAP.
            q = e['qty']
            raw = e['px'] / (1 + math.copysign(slip/10000, q))
            self.slip += abs(q)*raw*slip/10000
        if k == 'maker_fill':
            self.with_fill += not self.filled
            self.filled = True
            if e['epoch'] <= self.cutoff:
                return
            for h in HORIZONS:
                heapq.heappush(self.pending, (e['epoch']+h, h, e['qty'], e['px']))

    def scan(self, t, row, leg):
        self.last = row
        self.count['scans'] += 1
        self.count['quoted'] += row['candidate'] is not None
        self.count['positive_net'] += (row['net'] or 0) > 0
        self.count['exposed'] += row['status'] == 'EXPOSED'
        while self.pending and self.pending[0][0] <= t:
            due, h, q, px = heapq.heappop(self.pending)
            book = leg.books[row['symbol']].get(('bulk', 'book'))
            if not book or t-due > 1.5:
                continue
            recv, src, (bid, ask) = book
            if not (due <= recv <= t and -2 <= t-src <= 3.5 and bid and ask
                    and 0 < bid[0][0] < ask[0][0]):
                continue
            self.mark[h] += q*((bid[0][0]+ask[0][0])/2-px)
            self.weight[h] += abs(q)*px
            self.count[h] += 1

    def result(self, name, symbol):
        c, r = self.count, self.last
        pnl = r['pnl']
        gross = None if pnl is None else pnl-r['funding']+r['fees']+self.slip
        out = dict(case=name, symbol=symbol, scans=c['scans'], quoted=c['quoted'],
                   positive_net=c['positive_net'], submits=c['submit'], resting=c['resting'],
                   filled_orders=self.with_fill, fills=c['maker_fill'], hedges=c['hedged'],
                   blocked_hedges=c['blocked_hedge'], closes=c['closed'], wins=self.wins,
                   rotation_closes=c['rotation_closes'],
                   fill_pct=100*self.with_fill/c['submit'] if c['submit'] else None,
                   exposed_scans=c['exposed'], status=r['status'], bulk=r['bulk'], lighter=r['lighter'],
                   gross_price=gross, funding=r['funding'], fees=r['fees'], extra_slip=self.slip, net=pnl)
        for h in HORIZONS:
            out[f'n_{h}s'] = c[h]
            out[f'bp_{h}s'] = 10000*self.mark[h]/self.weight[h] if self.weight[h] else None
        return out


class Case:
    def __init__(self, hours, slip, usd, delay_ms, slots, fee):
        self.pool = Pool(hours=hours, slip=slip, usd=usd, slots=slots, fee=fee)
        self.pool.options['delay'] = delay_ms/1000
        self.name = f'{hours:g}h'
        self.params = dict(hours=hours, slip_bp=slip, usd=usd, delay_ms=delay_ms,
                           slots=slots, light_fee_bp=fee)
        self.stats = Performance()
        self.markets = defaultdict(Market)
        self.tail = 0
        self.rejections = {}

    def event(self, e):
        _, _, symbol, venue, kind, _, _ = e
        p = self.pool
        p.event(e)
        if kind == 'spec':
            for m in self.markets.values():
                m.pending.clear()
                m.cutoff = p.now
        if venue == 'bulk' and (kind == 'gap' or
                (kind in ('book','rate') and ('bulk',kind) not in p.legs[symbol].books[symbol])):
            self.markets[symbol].pending.clear()
            self.markets[symbol].cutoff = p.now
        if kind != 'scan':
            self.tail += 1
            return
        self.tail = 0
        self.stats.add(p.last)
        for r in p.rows:
            s = r['symbol']
            leg, m = p.legs[s], self.markets[s]
            for item in leg.events:
                m.record(item, leg.slip)
            leg.events.clear()
            m.scan(p.now, r, leg)
            self.rejections[s] = {k[len(s)+1:]: n for k,n in leg.counts.items()
                                  if k.startswith(s+'_')}

    def result(self):
        x = self.stats.result()
        rows = [m.result(self.name, s) for s, m in sorted(self.markets.items()) if m.last]
        for r in rows:
            rejected = self.rejections[r['symbol']]
            r['quote_errors'] = ', '.join(f'{k}={n}' for k,n in sorted(rejected.items()))
        if x['net'] is not None:
            require(all(r['net'] is not None for r in rows) and
                    abs(sum(r['net'] for r in rows)-x['net']) < 1e-6, 'equity mismatch')
        agg = {k: sum(r[k] for r in rows) for k in
               ('submits', 'filled_orders', 'fills', 'closes', 'wins', 'extra_slip')}
        return dict(case=self.name, **self.params, **x, **agg, tail_events=self.tail), rows


def replay(path, cases, progress=None):
    files = sorted(path.glob('part-*.jsonl.gz')) if path.is_dir() else [path]
    require(files, 'no part files')
    feeds = defaultdict(Counter)
    for file in files:
        scans = 0
        with gzip.open(file, 'rt', encoding='utf8') as tape:
            for i, line in enumerate(tape, 1):
                try:
                    e = json.loads(line)
                    t, wall, s, v, k, ts, x = e
                    require((i == 1) == (k == 'spec'), 'expected one leading spec')
                    require(math.isfinite(t) and math.isfinite(wall), 'bad clock')
                    if k == 'spec':
                        for sym in x:
                            for venue in ('bulk', 'lighter'):
                                feeds[sym, venue]['parts'] += 1
                    if s:
                        feeds[s, v][k] += 1
                    scans += k == 'scan'
                    for case in cases:
                        case.event(e)
                    if progress and k == 'scan' and scans % 600 == 0:
                        progress(file.name, scans)
                except (ValueError, KeyError, TypeError, IndexError) as exc:
                    raise ValueError(f'{file.name} line {i}: {exc}') from exc
        require(scans, f'{file.name} has no scans')
    return [dict(symbol=s, venue=v, **{k: c[k] for k in
            ('parts', 'book', 'rate', 'trade', 'ready', 'gap')}) for (s, v), c in sorted(feeds.items())]
