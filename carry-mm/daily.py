"""Hong Kong calendar days for a single uninterrupted Phase 4 replay."""
import csv
from datetime import datetime, timedelta, timezone

from research import INITIAL


HKT = timezone(timedelta(hours=8))


class Daily:
    """Observe all cases after each scan, without restarting their accounts."""

    def __init__(self, cases):
        self.cases = cases
        self.rows = []
        self.day = None
        self.last_scan_epoch = None
        self.previous = {}
        self.last_mark = {}

    def event(self, event):
        if event[4] != 'scan':
            return
        t = self.cases[0].pool.last['epoch']
        day = datetime.fromtimestamp(t, HKT).date()
        if day != self.day:
            self.day = day
            self.current = {}
            self.high = {}
            for case in self.cases:
                name = case.name
                base_time, base = self.last_mark.get(name, (None, INITIAL))
                self.high[name] = base
                row = dict(day_hkt=day, case=name, start=t, end=t, scans=0,
                           scan_gaps=0, max_interval_s=0, paused=0, unmarked=0,
                           base_epoch=base_time, base_equity=base, dd=0, scan_peak=0)
                self.current[name] = row
                self.rows.append(row)

        # 使用跨日连续的 last_scan_epoch 计算扫描间隔，防止跨午夜录制中断漏计 scan_gaps
        dt = (t - self.last_scan_epoch) if self.last_scan_epoch is not None else 0
        self.last_scan_epoch = t

        for case in self.cases:
            name = case.name
            row = self.current[name]
            x = case.pool.last
            row['scan_gaps'] += dt > 2
            row['max_interval_s'] = max(dt, row['max_interval_s'])
            row['end'] = t
            row['scans'] += 1
            row['paused'] += x['paused']
            row['scan_peak'] = max(row['scan_peak'], x['unhedged'])
            markets = case.markets.values()
            totals = dict(closed=x['closed'], funding=x['funding'], fees=x['fees'],
                          extra_slip=sum(m.slip for m in markets),
                          submits=sum(m.count['submit'] for m in markets),
                          fills=sum(m.count['maker_fill'] for m in markets),
                          closes=sum(m.count['closed'] for m in markets))
            previous = self.previous.get(name, {})
            for key, value in totals.items():
                row[key] = row.get(key, 0) + (value - previous.get(key, 0))
            self.previous[name] = totals
            equity = x['equity']
            row['equity'] = equity
            if equity is None:
                row['unmarked'] += 1
                row['net'] = row['open_pnl'] = None
            else:
                self.last_mark[name] = (t, equity)
                self.high[name] = max(self.high[name], equity)
                row['dd'] = max(row['dd'], self.high[name] - equity)
                row['net'] = equity - row['base_equity']
                row['open_pnl'] = equity - INITIAL - x['closed']

    def write(self, path):
        with path.open('x', encoding='utf8', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=list(self.rows[0]))
            writer.writeheader()
            writer.writerows(self.rows)
