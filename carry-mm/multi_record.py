"""Read-only normalized multi-market Bulk / Lighter recorder."""
import argparse
import asyncio
import gzip
import json
from pathlib import Path
import time
from urllib.request import Request,urlopen
from scanner import FEEDS,number,positive,require

HOST='mainnet.zklighter.elliot.ai'
VENUES=('bulk','lighter')


def get(url):
    with urlopen(Request(url,headers={'User-Agent':'fHFT-carry-monitor/1.0'}),timeout=10) as r:
        return json.load(r)


def contracts(symbols):
    bulk=get('https://mainnet-api1.bulk.trade/api/v1/exchangeInfo')
    light=get('https://'+HOST+'/api/v1/orderBooks')['order_books']
    specs={}
    for s in symbols:
        b,=[x for x in bulk if x['symbol']==s+'-USD' and x['baseAsset']==s]
        l,=[x for x in light if x['symbol']==s and x['market_type']=='perp']
        require(b['status']=='TRADING' and 'ALO' in b['timeInForces'],'bulk_inactive')
        require(l['status']=='active' and not l['is_frozen'] and positive(l['multiplier'])==1,'lighter_market_changed')
        require(number(l['taker_fee'])==0,'review_fee_change')
        specs[s]={'bulk':b,'lighter':l}
    return specs


class Depth:
    def __init__(self):
        self.nonce=None
        self.levels=[{},{}]

    def apply(self,kind,x):
        if kind=='subscribed/order_book':
            self.levels=[{},{}]
        elif self.nonce is None or x['begin_nonce']!=self.nonce:
            self.nonce=None
            raise ValueError('sequence_gap')
        self.nonce=int(x['nonce'])
        for name,levels in zip(('bids','asks'),self.levels):
            for row in x.get(name,[]):
                p,q=positive(row['price']),number(row['size'])
                require(q>=0,'negative_quantity')
                if q:
                    levels[p]=q
                else:
                    levels.pop(p,None)
        return [sorted(side.items(),reverse=i==0)[:10] for i,side in enumerate(self.levels)]


def decode(v,s,mid,depth,m):
    k=m.get('type')
    require('error' not in m and k!='error','feed_error')
    if v=='bulk':
        if k=='subscriptionResponse':
            require('trades.'+s+'-USD' in m['topics'],'missing_trades')
            yield 'ready',None,m['topics']
        elif k=='trades':
            for x in m['data']['trades']:
                yield 'trade',positive(x['time'])/1000,[positive(x['px']),positive(x['sz']),x['side']]
        elif k in ('ticker','l2Snapshot'):
            x=m['data']['ticker' if k=='ticker' else 'book']
            require(x['symbol']==s+'-USD','wrong_market')
            ts=positive(x['timestamp'])/1e9
            if k=='ticker':
                yield 'rate',ts,[number(x['fundingRate']),positive(x['markPrice']),positive(x['oraclePrice'])]
            else:
                require(x['updateType']=='snapshot','not_snapshot')
                yield 'book',ts,[[(positive(a['px']),positive(a['sz'])) for a in side] for side in x['levels']]
        return
    if not m.get('channel'):
        return
    channel,market=m['channel'].split(':')
    require(int(market)==mid,'wrong_channel')
    if channel=='order_book':
        yield 'book',positive(m['timestamp'])/1000,depth.apply(k,m['order_book'])
    elif channel=='market_stats':
        x=m['market_stats']
        require(x['symbol']==s and int(x['market_id'])==mid,'wrong_stats')
        yield 'rate',positive(m['timestamp'])/1000,[number(x['current_funding_rate'])/100,
            positive(x['mark_price']),positive(x['index_price']),x.get('funding_rate'),x.get('funding_timestamp')]
    elif k=='subscribed/trade':
        yield 'ready',None,m['channel']
    elif k=='update/trade':
        for x in m['trades']:
            require(x['market_id']==mid,'wrong_trade')
            yield 'trade',positive(x['timestamp'])/1000,[positive(x['price']),positive(x['size']),
                                                     x['is_maker_ask'],x['trade_id']]


async def feed(s,v,mid,emit):
    from websockets.asyncio.client import connect
    url=FEEDS['bulk'][0] if v=='bulk' else 'wss://'+HOST+'/stream'
    while True:
        try:
            depth=Depth()
            async with connect(url,open_timeout=10,close_timeout=1) as ws:
                if v=='bulk':
                    subs=[dict(type=k,symbol=s+'-USD') for k in ('l2Snapshot','ticker','trades')]
                    subs[0]['nlevels']=10
                    await ws.send(json.dumps(dict(method='subscribe',subscription=subs)))
                else:
                    for c in ('order_book','market_stats','trade'):
                        await ws.send(json.dumps(dict(type='subscribe',channel=f'{c}/{mid}')))
                while True:
                    m=json.loads(await asyncio.wait_for(ws.recv(),12))
                    if m.get('type')=='ping':
                        await ws.send('{"type":"pong"}')
                        continue
                    for event in decode(v,s,mid,depth,m):
                        emit(s,v,*event)
        except Exception as exc:
            emit(s,v,'gap',None,repr(exc))
            print(s,v,repr(exc),flush=True)
        await asyncio.sleep(2)


async def capture(path,symbols,seconds,listener=None):
    from collections import Counter
    specs=contracts(symbols)
    counts=Counter()
    with gzip.open(path,'xt',encoding='utf8',compresslevel=2) as f:
        start=time.monotonic()
        def emit(s,v,k,ts,data):
            event=[time.monotonic()-start,time.time(),s,v,k,ts,data]
            print(json.dumps(event,allow_nan=False),file=f)
            if listener:
                listener(event)
            counts[s,v,k]+=1
        emit(None,None,'spec',None,specs)
        tasks=[asyncio.create_task(feed(s,v,x['lighter']['market_id'],emit)) for s,x in specs.items() for v in VENUES]
        try:
            while time.monotonic()-start<seconds:
                await asyncio.sleep(1)
                for task in tasks:
                    if task.done():
                        task.result()
                emit(None,None,'scan',None,None)
                f.flush()
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks,return_exceptions=True)
        print(counts)
        require(all(counts[s,v,k] for s in specs for v in VENUES for k in ('book','rate','ready')),'incomplete feeds')


if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('path',type=Path)
    p.add_argument('--symbols',nargs='+',default=['ANT','US500'])
    p.add_argument('--seconds',type=positive,default=60)
    args=p.parse_args()
    asyncio.run(capture(args.path,args.symbols,args.seconds))
