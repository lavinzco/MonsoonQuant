"""Offline audit for the two legacy DEXTool exports. Never produces trade signals."""
import argparse
import csv
import math
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from statistics import mean, median

WINDOWS = {
    'early': 'dextool_recent_package_final/analysis_2026-12-11_to_2026-12-12',
    'late': 'analysis_2026-12-12_to_2026-12-13',
}
ROUTES = [('US500','bulk','derive_perp'), ('SKHYNIX','bulk','qfex'),
          ('SKHYNIX','bulk','popdex'), ('ZRO','txflow','hyperliquid'),
          ('WLFI','popdex','hyperliquid')]
TARGETS = {(v,s) for s,x,y in ROUTES for v in (x,y)}
BLOCKERS = {
    'derive_perp': 'CONTRACT_AND_CASHFLOW_UNVERIFIED',
    'qfex': 'USD_KRW_MISMATCH',
    'popdex': 'POPDEX_HISTORY_UNVERIFIED',
    'hyperliquid': 'COUNTERLEG_HISTORY_UNVERIFIED',
}


def legacy_bp(venue, value):
    # Only for clean_analyze_window.py output. Lighter already converted upstream.
    n = float(value) * (100 if venue == 'txflow' else 10000)
    if not math.isfinite(n):
        raise ValueError('non-finite rate')
    return n


def insert(series, t, v):
    if t in series or not math.isfinite(v):
        raise ValueError(f'duplicate time or invalid rate at {t}')
    series[t] = v


def read_local(path):
    data = defaultdict(dict)
    with path.open(encoding='utf-8-sig', newline='') as f:
        for r in csv.DictReader(f):
            key = r['exch'], r['symbol']
            if key not in TARGETS:
                continue
            t = int(r['ts_1m_s'])
            if t % 60 or int(r['clean_ticks']) < 1:
                raise ValueError(f'invalid minute {key} {t}')
            insert(data[key], t, legacy_bp(key[0], r['mean_funding_hourly']))
    return data


def public_series(path, time, rate, period):
    result = {}
    with path.open(encoding='utf-8-sig', newline='') as f:
        for r in csv.DictReader(f):
            if time == 'time':
                if path.stem != 'hl_' + r['coin']:
                    raise ValueError(path)
                t = int(r[time]) / 1000
            elif time == 'timestamp':
                if r['currency'] != 'US500' or float(r['close']) != float(r[rate]):
                    raise ValueError(path)
                t = int(r[time]) / 1000
            else:
                if time == 'windowStart' and (r['symbol'] != 'SKHYNIX-KRW' or r['intervalMinutes'] != '60'):
                    raise ValueError(path)
                dt = datetime.fromisoformat(r[time])
                if dt.utcoffset() is None:
                    raise ValueError('timezone missing')
                t = dt.timestamp()
            bucket = round(t / period) * period
            if abs(t - bucket) > 1:
                raise ValueError(f'unaligned market history {t}')
            insert(result, bucket, float(r[rate])*10000)
    if not result:
        raise ValueError(f'empty history {path}')
    return result


def complete_hours(times):
    return [h for h in sorted({t//3600*3600 for t in times})
            if all(t in times for t in range(h,h+3600,60))]


def save(path, rows):
    with path.open('w', encoding='utf-8', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        for row in rows:
            writer.writerow({k:round(v,8) if isinstance(v,float) else v for k,v in row.items()})


def audit(root, out):
    refs = {('bulk',s):public_series(out/f'bulk_{s}.csv','observedAt','fundingRate',3600)
            for s in ('US500','SKHYNIX')}
    refs['qfex','SKHYNIX'] = public_series(out/'qfex_SKHYNIX.csv','windowStart','rate',3600)
    for coin in ('WLFI','ZRO'):
        refs['hyperliquid',coin] = public_series(out/f'hl_{coin}.csv','time','fundingRate',3600)
    refs['derive_perp','US500'] = public_series(out/'derive_minute.csv','timestamp','funding_rate',60)
    hourly = public_series(out/'derive_hourly.csv','timestamp','funding_rate',3600)
    checks, routes, hours = [], [], []
    for label, folder in WINDOWS.items():
        data = read_local(root/folder/'stats_1m_clean_rollup.csv')
        for key in sorted(TARGETS):
            v,s = key
            local, ref = data[key], refs.get(key,{})
            matched = local.keys() & ref.keys()
            errors = [abs(ref[t]-local[t]) for t in matched]
            checks.append(dict(window=label,venue=v,symbol=s,minutes=len(local),
                unique_rates=len(set(local.values())),mean_bp_h=mean(local.values()) if local else None,
                matched=len(errors),nonzero_public=sum(ref[t]!=0 for t in matched),
                median_abs_diff_bp=median(errors) if errors else None,
                max_abs_diff_bp=max(errors,default=None),account_settlement='UNVERIFIED'))
        for s,x,y in ROUTES:
            a,b = data[x,s],data[y,s]
            times = a.keys() & b.keys()
            full = complete_hours(times)
            diffs = [a[t]-b[t] for t in times]
            routes.append(dict(window=label,symbol=s,short=x,long=y,common_minutes=len(times),
                complete_hours=len(full),mean_bp_h=mean(diffs) if times else None,
                observed_minutes_proxy_bp=sum(diffs)/60 if times else None,
                status='NO_OVERLAP' if not times else 'RESEARCH_ONLY',blocker=BLOCKERS[y]))
            for h in full:
                ts = range(h,h+3600,60)
                left = refs.get((x,s),{}).get(h+3600) if x=='bulk' else None
                right = hourly.get(h) if y=='derive_perp' else None
                hours.append(dict(window=label,start_utc=datetime.fromtimestamp(h,timezone.utc).isoformat(),
                    symbol=s,short=x,long=y,local_gap_bp=mean(a[t]-b[t] for t in ts),
                    bulk_next_boundary_bp=left,derive_close_bp=right,
                    public_boundary_gap_bp=left-right if left is not None and right is not None else None))
    save(out/'checks.csv',checks)
    save(out/'routes.csv',routes)
    save(out/'hours.csv',hours)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--root',type=Path,default=Path('D:/quant/dextool/清洗数据'))
    parser.add_argument('--out',type=Path,default=Path('audit/20261213'))
    args = parser.parse_args()
    audit(args.root,args.out)
