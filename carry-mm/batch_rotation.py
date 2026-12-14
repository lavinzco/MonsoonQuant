"""Bounded hourly research files; failed chunks logged and not silently joined."""
import argparse
import subprocess
import sys
from pathlib import Path

if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('folder',type=Path)
    p.add_argument('--parts',type=int,default=48)
    p.add_argument('--seconds',type=int,default=3600)
    a=p.parse_args()
    if a.parts<1 or a.seconds<1:
        p.error('positive parts and seconds required')
    a.folder.mkdir(parents=True,exist_ok=False)
    here=Path(__file__).resolve().parent
    failed=0
    with (a.folder/'run.log').open('x',encoding='utf8') as log:
        for i in range(1,a.parts+1):
            path=a.folder/f'part-{i:04}.jsonl.gz'
            print(path,file=log,flush=True)
            result=subprocess.run([sys.executable,here/'multi_record.py',path,'--seconds',str(a.seconds)],
                                  stdout=log,stderr=subprocess.STDOUT)
            if result.returncode:
                failed+=1
                print('recording incomplete',file=log,flush=True)
                continue
            for h in (12,24,48):
                dest=a.folder/f'part-{i:04}-{h}h.csv'
                print(dest,file=log,flush=True)
                result=subprocess.run([sys.executable,here/'rotation.py',path,dest,'--hours',str(h)],
                                      stdout=log,stderr=subprocess.STDOUT)
                failed+=int(result.returncode!=0)
    raise SystemExit(int(failed>0))
