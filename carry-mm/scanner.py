"""US500 public data only. No account or order endpoints."""
import argparse
import asyncio
from datetime import datetime, timezone
from decimal import Decimal
import json
import math
from pathlib import Path
import sys
import time
from urllib.request import Request, urlopen

B, D = 'US500-USD', 'US500-PERP'
FEEDS = {
    'bulk': ('wss://mainnet-ws1.bulk.trade', dict(method='subscribe', subscription=[
        dict(type='l2Snapshot',symbol=B,nlevels=10),dict(type='ticker',symbol=B)])),
    'derive': ('wss://api.derive.xyz/v3/ws',dict(jsonrpc='2.0',id=1,method='subscribe',
        params=dict(channels=[f'orderbook.{D}.1.10', f'ticker_slim.{D}.1000'])))
}


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def number(x):
    n = float(x)
    require(math.isfinite(n), 'nonfinite')
    return n


def positive(x):
    n = number(x)
    require(n > 0, 'nonpositive')
    return n


def contracts():
    with urlopen(Request('https://mainnet-api1.bulk.trade/api/v1/exchangeInfo', headers={'User-Agent':'fHFT-carry-monitor/1.0'}), timeout=10) as res:
        b = next(x for x in json.load(res) if x['symbol'] == B)
    req = Request('https://api.derive.xyz/v3/public/get_instrument',
                  json.dumps({'instrument_name':D}).encode(), {'Content-Type':'application/json','User-Agent':'fHFT-carry-monitor/1.0'})
    with urlopen(req,timeout=10) as res:
        d = json.load(res)['result']
    return {'bulk':b, 'derive':d, 'fetched_utc':datetime.now(timezone.utc).isoformat()}


def validate(spec, qty):
    b,d = spec['bulk'],spec['derive']
    require((b['symbol'],b['status'],b['baseAsset'],b['quoteAsset']) ==
            (B,'TRADING','US500','USD') and 'ALO' in b['timeInForces'], 'bulk_market_changed')
    require(d['is_active'] and (d['instrument_name'],d['instrument_type'],d['base_currency'],
            d['quote_currency'],d['perp_details']['index']) ==
            (D,'perp','US500','USDC',B), 'derive_market_changed')
    require(positive(d['minimum_amount']) <= qty <= positive(d['maximum_amount']), 'derive_size_limit')
    for step in (b['sizeIncrement'],d['amount_step']):
        require(positive(step) and Decimal(str(qty)) % Decimal(str(step)) == 0, 'size_step')
    for field in ('maker_fee_rate','taker_fee_rate','base_fee'):
        require(number(d[field]) >= 0, 'bad_fee')


def parse(venue, msg):
    require('error' not in msg and msg.get('type') != 'error', 'feed_error')
    if venue == 'bulk':
        kind = msg.get('type')
        if kind not in ('ticker','l2Snapshot'):
            return
        x = msg['data']['book' if kind == 'l2Snapshot' else 'ticker']
        require(x['symbol']==B, 'wrong_symbol')
        ts = positive(x['timestamp'])/1e9
        if kind == 'ticker':
            return 'rate',ts,(number(x['fundingRate']),positive(x['markPrice']),positive(x['oraclePrice']))
        require(x['updateType']=='snapshot','not_snapshot')
        sides = [[(r['px'],r['sz']) for r in side] for side in x['levels']]
    else:
        if msg.get('method') != 'subscription':
            return
        p = msg['params']
        x = p['data']
        ts = positive(x['timestamp'])/1000
        if p['channel']==f'ticker_slim.{D}.1000':
            t = x['instrument_ticker']
            return 'rate',positive(t['t'])/1000,(number(t['f']),positive(t['M']),positive(t['I']))
        require(p['channel']==f'orderbook.{D}.1.10' and x['instrument_name']==D, 'wrong_symbol')
        sides = [x['bids'],x['asks']]
    bids, asks = [[(positive(p),positive(q)) for p,q in side] for side in sides]
    require(bids and asks and bids[0][0]<asks[0][0], 'crossed_or_empty')
    for side,sign in ((bids,-1),(asks,1)):
        require(all(sign*(y[0]-x[0])>0 for x,y in zip(side,side[1:])), 'unsorted')
    return 'book',ts,(bids,asks)


def vwap(levels,qty):
    left, cost = qty,0
    for price,size in levels:
        take = min(left,size)
        cost += take*price
        left -= take
        if left <= 1e-12:
            return cost/qty
    raise ValueError('insufficient_depth')


def carry(hours, first, bulk, derive):
    # BULK discrete hourly boundary, Derive time-proportional.
    count = max(0, math.floor(hours-first)+1)
    return count*bulk + hours*derive


def breakeven(cost, first, bulk, derive, limit=48):
    if cost <= 0:
        return 0
    for i in range(limit+1):
        start = 0 if i==0 else first+i-1
        end = min(first+i,limit)
        have = i*bulk + start*derive
        if have >= cost:
            return start
        if derive > 0 and have+(end-start)*derive >= cost:
            return start+(cost-have)/derive
    return None


def min_bulk_hedge(spec, levels, qty):
    """Smallest accumulated Derive fill clearing BULK notional on visible depth."""
    step = Decimal(str(spec['derive']['amount_step']))
    inc = Decimal(str(spec['bulk']['sizeIncrement']))
    require(step % inc == 0, 'incompatible_hedge_steps')
    lo,hi = 1,int(Decimal(str(qty))/step)
    minimum = float(spec['bulk']['minNotional'])
    require(vwap(levels,qty)*qty>=minimum,'bulk_min_notional')
    while lo < hi:
        mid = (lo+hi)//2
        q = float(mid*step)
        if vwap(levels,q)*q >= minimum:
            hi = mid
        else:
            lo = mid+1
    return float(lo*step)


def model(spec, state, now, qty, hours, slip, cap):
    validate(spec,qty)
    diagnostics = {}
    for venue in FEEDS:
        for kind,ttl in (('book',1.5),('rate',4)):
            key = venue+'_'+kind
            require(key in state,'waiting_'+key)
            ts,received,_ = state[key]
            require(0<=now-received<=ttl and -1<=now-ts<=ttl+1, 'stale_'+key)
            diagnostics[key+'_age_ms'] = round((now-received)*1000)
            diagnostics[key+'_source_age_ms'] = round((now-ts)*1000)
    require(abs(state['bulk_book'][1]-state['derive_book'][1])<=0.75,'receive_skew')
    require(abs(state['bulk_book'][0]-state['derive_book'][0])<=1.5,'source_skew')
    bb,ba = state['bulk_book'][2]
    db,da = state['derive_book'][2]
    bf,bmark,bi = state['bulk_rate'][2]
    df,_,di = state['derive_rate'][2]
    d = spec['derive']
    require(float(d['perp_details']['min_rate_per_hour'])-1e-9 <= df <=
            float(d['perp_details']['max_rate_per_hour'])+1e-9,'rate_limit')
    bid,ask = bb[0][0],ba[0][0]
    require(qty*bid>=positive(spec['bulk']['minNotional']), 'bulk_min_notional')
    buy,sell = vwap(da,qty),vwap(db,qty)
    require(qty*max(ask,buy,bmark,di)<=cap,'notional_cap')
    bulk_buy,bulk_sell = vwap(ba,qty),vwap(bb,qty)
    require(bulk_sell*qty>=float(spec['bulk']['minNotional']), 'bulk_min_notional')
    require(qty*bulk_buy<=cap,'notional_cap')
    first = 1-(now%3600)/3600
    rows = []
    for plan in ('A','B'):
        for sign in (1,-1):
            short = sign==1
            # All PnL is oriented by the BULK position, regardless of maker venue.
            if plan=='A':
                b_open,d_open = (ask,buy) if short else (bid,sell)
                min_fill = float(d['minimum_amount'])
            else:
                b_open,d_open = (bulk_sell,db[0][0]) if short else (bulk_buy,da[0][0])
                min_fill = min_bulk_hedge(spec,bb if short else ba,qty)
            b_income,d_income = sign*qty*bmark*bf,-sign*qty*di*df
            fund = carry(hours,first,b_income,d_income)
            for mode in ('maker','taker'):
                bm = plan=='A' and mode=='maker'
                dm = plan=='B' and mode=='maker'
                b_close = (bid if short else ask) if bm else (bulk_buy if short else bulk_sell)
                d_close = (da[0][0] if short else db[0][0]) if dm else (sell if short else buy)
                b_taker = (b_open if plan=='B' else 0)+(0 if bm else b_close)
                d_taker = (d_open if plan=='A' else 0)+(0 if dm else d_close)
                d_maker = (d_open if plan=='B' else 0)+(d_close if dm else 0)
                fees = qty*(b_taker*.00035+d_taker*float(d['taker_fee_rate'])+
                            d_maker*float(d['maker_fee_rate']))
                fees += (int(plan=='A')+int(not dm))*float(d['base_fee'])
                reserve = qty*(b_taker+d_taker)*slip/10000
                price_pnl = sign*qty*((b_open-d_open)-(b_close-d_close))
                cost = fees+reserve-price_pnl
                be = breakeven(cost,first,b_income,d_income)
                stressed = fund-cost-qty*b_open*.001
                screen = ('NEGATIVE_CARRY' if b_income+d_income<=0 else
                          'COST_NOT_COVERED' if fund<=cost else
                          'BASIS_SENSITIVE' if stressed<=0 else 'WATCH')
                rows.append(dict(plan=plan,maker_venue='bulk' if plan=='A' else 'derive',
                    min_hedgeable_fill_qty=min_fill,exit_mode=mode,
                    bulk_side='short' if short else 'long',bulk_exit='maker' if bm else 'taker',
                    derive_exit='maker' if dm else 'taker',screen=screen,adverse_10bp_usd=stressed,
                    maker_entry=b_open if plan=='A' else d_open,hedge_entry=d_open if plan=='A' else b_open,
                    bulk_entry=b_open,derive_entry=d_open,bulk_close=b_close,derive_close=d_close,
                    entry_basis_bp=sign*(b_open/d_open-1)*10000, funding_usd=fund,
                    hourly_usd=b_income+d_income,fees_usd=fees,slippage_usd=reserve,
                    price_pnl_usd=price_pnl,cost_usd=cost,net_usd=fund-cost,first_be_h=be))
    return dict(status='RESEARCH_ONLY',qty=qty,hold_h=hours,slip_bp_per_taker=slip,cap=cap,
                partial_fill_risk='CHECK_PER_PLAN_MIN_HEDGEABLE_FILL', bulk_taker_bp=3.5,bulk_maker_bp=0,
                short_taker_adverse_10bp_usd=rows[1]['net_usd']-qty*ask*.001,
                bulk_bp_h=bf*10000,derive_bp_h=df*10000,oracle_gap_bp=(bi/di-1)*10000,
                min_hedge_usd=float(d['minimum_amount'])*buy,first_bulk_h=first,
                **diagnostics,scenarios=rows)


async def feed(venue,state):
    from websockets.asyncio.client import connect
    url,sub = FEEDS[venue]
    while True:
        try:
            async with connect(url,open_timeout=8,close_timeout=1) as ws:
                await ws.send(json.dumps(sub))
                while True:
                    raw = await asyncio.wait_for(ws.recv(),8)
                    received = time.time()
                    event = parse(venue,json.loads(raw))
                    if event:
                        kind,ts,data = event
                        key = venue+'_'+kind
                        require(key not in state or ts>=state[key][0], 'out_of_order')
                        state[key] = ts,received,data
        except Exception as exc:
            print(venue,repr(exc),file=sys.stderr)
        finally:
            for kind in ('book','rate'):
                state.pop(venue+'_'+kind,None)
        await asyncio.sleep(2)


def show(row):
    if 'scenarios' not in row:
        return row['status']
    parts = [f"RESEARCH_ONLY B/D bp/h {row['bulk_bp_h']:.3f}/{row['derive_bp_h']:.3f} oracle gap {row['oracle_gap_bp']:.2f}bp",
             f"short/taker adverse 10bp {row['short_taker_adverse_10bp_usd']:+.3f} USD"]
    parts.append(f"min fill A/B {row['scenarios'][0]['min_hedgeable_fill_qty']}/{row['scenarios'][4]['min_hedgeable_fill_qty']}")
    for x in row['scenarios']:
        be = x['first_be_h']
        parts.append(f"{x['plan']}/bulk-{x['bulk_side']}/{x['exit_mode']} {x['screen']} net {x['net_usd']:+.3f} USD BE "+('>48h' if be is None else f'{be:.2f}h'))
    return ' | '.join(parts)


async def main(args):
    import websockets
    spec = contracts()
    validate(spec,args.qty)
    print('Min Derive qty',spec['derive']['minimum_amount'],'| partial fills may be unhedgeable | no orders')
    state = {}
    tasks = [asyncio.create_task(feed(v,state)) for v in FEEDS]
    count = 0
    try:
        with args.log.open('a',encoding='utf8') as log:
            def write(row):
                print(json.dumps(row,allow_nan=False),file=log,flush=True)
            write(dict(type='contracts',spec=spec))
            start = refreshed = time.monotonic()
            while not args.seconds or time.monotonic()-start<args.seconds:
                await asyncio.sleep(1)
                if time.monotonic()-refreshed>900:
                    spec = await asyncio.to_thread(contracts)
                    validate(spec,args.qty)
                    write(dict(type='contracts',spec=spec))
                    refreshed = time.monotonic()
                now = time.time()
                try:
                    row = model(spec,state,now,args.qty,args.hours,args.slip,args.cap)
                    count += 1
                except ValueError as exc:
                    row = dict(status='BLOCKED_'+str(exc))
                stamp = datetime.fromtimestamp(now,timezone.utc).isoformat()
                write(dict(utc=stamp,ts=now,state=state,**row))
                print(stamp,show(row),flush=True)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks,return_exceptions=True)
    return 0 if count else 2


if __name__=='__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--qty',type=positive,default=0.1)
    p.add_argument('--hours',type=positive,default=12)
    p.add_argument('--slip',type=number,default=1,help='additional bp per taker order')
    p.add_argument('--cap',type=positive,default=2500,help='per-leg USD simulation cap')
    p.add_argument('--seconds',type=int,default=0,help='0 runs until Ctrl+C')
    p.add_argument('--log',type=Path,default=Path('carry.jsonl'))
    args=p.parse_args()
    if args.log.suffix != '.jsonl':
        p.error('log must be a .jsonl file')
    if args.seconds<0 or args.slip<0 or args.hours>48:
        p.error('invalid duration, slippage or holding period')
    try:
        sys.exit(asyncio.run(main(args)))
    except KeyboardInterrupt:
        pass

