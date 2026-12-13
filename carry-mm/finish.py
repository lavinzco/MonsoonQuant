"""One-shot, local postprocessing of the recorder directory."""
import argparse
from datetime import datetime,timezone
import json
from pathlib import Path
import time
from cycle import run


def process(folder,out,wait):
    source=folder/'status.json'
    out.mkdir(exist_ok=True,parents=True)
    def update(stage,**kwargs):
        tmp=out/'progress.tmp'
        tmp.write_text(json.dumps(dict(stage=stage,updated=time.time(),**kwargs)),encoding='utf8')
        tmp.replace(out/'progress.json')
    while True:
        status=json.loads(source.read_text(encoding='utf8'))
        if not wait or status['stage'] in ('finished','interrupted'):
            break
        if time.time()>status['planned_end']+120 or time.time()-status['updated']>180:
            break
        update('waiting_for_capture',planned_end=status['planned_end'])
        time.sleep(30)
    reports=[]
    errors=[]
    for path in sorted(folder.glob('part-*.jsonl')):
        update('replaying',file=path.name)
        try:
            result=run(path,12,out/path.stem)
            for row in result['plans'].values():
                row.pop('fills')
            reports.append(dict(part=path.stem,**result))
        except Exception as error:
            errors.append(dict(part=path.stem,error=repr(error)))
    continuous=(len(reports)==1 and not reports[0]['incomplete'] and not errors
                and status['stage']=='finished' and status['segment']==1)
    final=dict(continuous=continuous,recording_status=status,errors=errors,segments=reports)
    (out/'summary.json').write_text(json.dumps(final,indent=2),encoding='utf8')
    lines=['# US500 模拟回放','',
           '完整单段' if continuous else '数据不完整或存在断线，各段独立起算，不能相加。',
           '', '每组初始权益 10,000 USD，持仓按中价估值，资金费为行情估计值。金额单位 USD。','',
           '| 段 | UTC 起点 | 秒数 | 方案 | 平仓次数 | 已平仓净损益 | 期末权益 | 最大回撤 | 期末状态 | 费率覆盖 |',
           '|---|---|---:|---|---:|---:|---:|---:|---|---|']
    for r in reports:
        utc=datetime.fromtimestamp(r['start'],timezone.utc).strftime('%Y-%m-%d %H:%M:%S')
        for key,x in r['plans'].items():
            eq='缺失' if x['equity'] is None else round(x['equity'],4)
            lines.append(f"|{r['part']}|{utc}|{r['seconds']:.1f}|{key}|{x['counts'].get('closed',0)}|{x['closed_pnl']:.4f}|{eq}|{x['max_drawdown_usd']:.4f}|{x['state']}|{x['funding_complete']}|")
    if errors:
        lines.append(f"\n{len(errors)} 段回放失败，详见 summary.json。")
    (out/'summary.md').write_text('\n'.join(lines),encoding='utf8')
    update('complete' if continuous else 'partial',segments=len(reports),errors=errors)
    return bool(reports) and not errors


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('folder',type=Path)
    parser.add_argument('out',type=Path)
    parser.add_argument('--wait',action='store_true')
    args=parser.parse_args()
    raise SystemExit(0 if process(args.folder,args.out,args.wait) else 1)
