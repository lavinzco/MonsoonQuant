"""Record public US500 book, funding and trade events for paired queue replay."""
import argparse
import asyncio
from copy import deepcopy
import json
from pathlib import Path
import time

from scanner import B, D, FEEDS, contracts, parse, require


async def record(venue, emit):
    from websockets.asyncio.client import connect
    url, sub = deepcopy(FEEDS[venue])
    if venue=='bulk':
        sub['subscription'].append(dict(type='trades',symbol=B))
    else:
        sub['params']['channels'].append('trades.'+D)
    async with connect(url,open_timeout=10,close_timeout=1) as ws:
        await ws.send(json.dumps(sub))
        while True:
            msg = json.loads(await asyncio.wait_for(ws.recv(),10))
            if venue=='bulk' and msg.get('type')=='subscriptionResponse':
                require(any(t.lower()=='trades.us500-usd' for t in msg['topics']), 'bulk trades not subscribed')
                emit(venue,'ready',msg['topics'])
            elif venue=='derive' and 'result' in msg:
                status = msg['result']['status']
                require(all(status.get(ch)=='ok' for ch in sub['params']['channels']), 'derive subscription failed')
                emit(venue,'ready',status)
            elif msg.get('type')=='trades':
                for x in msg['data']['trades']:
                    emit(venue,'trade',{k:x[k] for k in ('time','px','sz','side')})
            elif msg.get('params',{}).get('channel')=='trades.'+D:
                data = msg['params']['data']
                for x in data if isinstance(data,list) else [data]:
                    emit(venue,'trade',{k:x.get(k) for k in ('trade_id','timestamp','direction','liquidity_role','trade_amount','trade_price','block_trade_id')})
            else:
                event = parse(venue,msg)
                if event:
                    emit(venue,event[0],event[1:])


async def main(path,seconds):
    spec = contracts()
    with path.open('x',encoding='utf8',buffering=1) as out:
        start = time.monotonic()
        def emit(venue,kind,data):
            print(json.dumps([time.monotonic()-start,time.time(),venue,kind,data],allow_nan=False),file=out)
        emit('both','spec',spec)
        tasks = [asyncio.create_task(record(v,emit)) for v in FEEDS]
        try:
            done,_ = await asyncio.wait(tasks,timeout=seconds,return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
            emit('both','end',None)
        finally:
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks,return_exceptions=True)


if __name__=='__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('path',type=Path)
    parser.add_argument('--seconds',type=int,default=300)
    args = parser.parse_args()
    asyncio.run(main(args.path,args.seconds))

