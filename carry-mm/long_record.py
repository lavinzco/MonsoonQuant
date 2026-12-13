"""Bounded public feed capture. Split on disconnect, never splice queue state."""
import argparse
import asyncio
import json
import os
from pathlib import Path
import time
from record import main as capture


async def run(folder, seconds):
    folder.mkdir(parents=True,exist_ok=False)
    start=time.time()
    until=time.monotonic()+seconds
    def status(stage,**extra):
        obj=dict(pid=os.getpid(),start=start,planned_end=start+seconds,updated=time.time(),
                 stage=stage,segment=n,**extra)
        tmp=folder/'status.tmp'
        tmp.write_text(json.dumps(obj),encoding='utf8')
        tmp.replace(folder/'status.json')
    n=0
    while time.monotonic()<until:
        n+=1
        path=folder/f'part-{n:04d}.jsonl'
        status('connecting',file=path.name)
        task=asyncio.create_task(capture(path,max(.1,until-time.monotonic())))
        try:
            while not task.done():
                await asyncio.wait([task],timeout=5)
                if path.exists():
                    status('recording',file=path.name,bytes=path.stat().st_size)
            task.result()
            break
        except Exception as exc:
            if path.exists():
                with path.open('a',encoding='utf8') as f:
                    print(json.dumps([0,time.time(),'both','gap',str(exc)]),file=f)
            with (folder/'gaps.jsonl').open('a',encoding='utf8') as f:
                print(json.dumps([time.time(),n,repr(exc)]),file=f)
            status('reconnecting',reason=repr(exc))
            await asyncio.sleep(5)
    status('finished' if path.exists() and not task.exception() else 'interrupted')


if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('folder',type=Path)
    p.add_argument('--seconds',type=int,default=86400)
    args=p.parse_args()
    if not 1<=args.seconds<=259200:
        p.error('duration must be between 1s and 72h')
    asyncio.run(run(args.folder,args.seconds))
