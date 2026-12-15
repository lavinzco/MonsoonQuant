"""Generate an offline Phase 3 report from a running pool CSV or completed tapes."""
import argparse
import csv
import json
import math
from pathlib import Path

from research import Case, replay, snapshot


def fmt(x):
    if x is None:
        return '—'
    if isinstance(x, float):
        return f'{x:.6f}'.rstrip('0').rstrip('.')
    return str(x)


def table(rows, columns):
    yield '| ' + ' | '.join(columns.values()) + ' |'
    yield '| ' + ' | '.join(['---']*len(columns)) + ' |'
    for r in rows:
        yield '| ' + ' | '.join(fmt(r[k]).replace('|', '\\|') for k in columns) + ' |'


def render(scores, markets, feeds):
    first = scores[0]
    yield '# Bulk × Lighter 模拟研究报告'
    yield ''
    yield ('完整行情回放' if markets else '录制中快照，仅统计已写完的权益行') + '。金额单位为 USD，初始权益 10,000。'
    yield f"覆盖 {first['elapsed_h']:.3f} 小时，共 {first['scans']} 次扫描。超过 2 秒的扫描间隔有 {first['scan_gaps']} 次，最长间隔 {first['max_interval_s']:.2f} 秒。"
    if feeds:
        yield f"记录了 {sum(r['gap'] for r in feeds)} 次连接中断事件，分场所明细见 feeds.csv。"
        for r in feeds:
            if any(not r[k] for k in ('ready','book','rate')):
                yield f"- {r['symbol']} / {r['venue']} 缺少订阅就绪、盘口或费率数据。"
    yield ''
    yield '## 权益与风险'
    yield ''
    yield from table(scores, dict(case='情景', net='净损益', closed='已平仓', open_pnl='未平仓估值',
                   funding='估算资金费', fees='手续费', price_after_slip='含滑点价格损益',
                   dd='最大回撤', peak='峰值裸敞口', unmarked='缺估值次数', missing_rates='缺费率次数'))
    yield ''
    yield '净损益包含未平仓估值。价格损益已扣模拟滑点，资金费按整点估算。回撤只使用有效权益。破折号表示缺少观测。'
    for r in scores:
        flags = []
        if r['missing_rates'] or r['unmarked']:
            flags.append('存在结算或估值缺失')
        if r['unhedged']:
            flags.append('期末仍有裸敞口')
        if r.get('tail_events'):
            flags.append('最后一次扫描后仍有事件，结果截至最后扫描')
        if 'closes' in r:
            if not r['closes']:
                flags.append('无完整平仓，不能评估已实现盈利能力')
            if r['elapsed_h'] < r['hours']:
                flags.append('样本短于目标持仓期')
        if flags:
            yield f"- {r['case']} " + '，'.join(flags) + '。'
    if not markets:
        return
    yield ''
    yield '## 挂单、成交与估值'
    yield ''
    yield from table(markets, dict(case='情景', symbol='标的', quoted='可报价扫描', positive_net='静态净值为正',
                     submits='提交', filled_orders='有成交订单', fills='成交笔数', closes='平仓',
                     wins='盈利平仓', status='期末状态', net='净损益'))
    yield ''
    yield '## 报价检查异常'
    yield ''
    yield from table([r for r in markets if r['quote_errors']],
                     dict(case='情景', symbol='标的', quote_errors='原因与次数'))
    yield ''
    yield '## 成交后 Bulk 中间价变化（bp）'
    yield ''
    yield from table([r for r in markets if r['fills']], dict(case='情景', symbol='标的',
                     bp_1s='1 秒', n_1s='笔数', bp_5s='5 秒', n_5s='笔数',
                     bp_30s='30 秒', n_30s='笔数', bp_60s='60 秒', n_60s='笔数'))
    if not any(r['fills'] for r in markets):
        yield '\n没有 Maker 模拟成交。'
    yield ''
    yield '以成交价为基准，按成交名义金额加权，负数表示不利变化。各情景使用同一份行情，不能视为独立样本。'


def write_report(out, scores, markets, feeds):
    payload = json.dumps(dict(scenarios=scores, markets=markets, feeds=feeds),
                         ensure_ascii=False, allow_nan=False, indent=2)
    out.mkdir(parents=True, exist_ok=False)
    for name, rows in [('scenarios', scores), ('markets', markets), ('feeds', feeds)]:
        if rows:
            with (out/f'{name}.csv').open('x', encoding='utf8', newline='') as f:
                writer = csv.DictWriter(f, fieldnames=list(rows[0]))
                writer.writeheader()
                writer.writerows(rows)
    (out/'summary.json').write_text(payload, encoding='utf8')
    (out/'report.md').write_text('\n'.join(render(scores, markets, feeds))+'\n', encoding='utf8')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    src = parser.add_mutually_exclusive_group(required=True)
    src.add_argument('--snapshot', type=Path, help='pool equity.csv')
    src.add_argument('--input', type=Path, help='closed tape or directory of parts')
    parser.add_argument('out', type=Path)
    parser.add_argument('--hours', nargs='+', type=float, default=[12,24,48])
    parser.add_argument('--slip', type=float, default=1)
    parser.add_argument('--light-fee', type=float, default=0)
    parser.add_argument('--delay-ms', type=float, default=200)
    parser.add_argument('--usd', type=float, default=100)
    parser.add_argument('--slots', type=int, default=3)
    a = parser.parse_args()
    if a.out.exists():
        parser.error('output already exists')
    scores, markets, feeds = [], [], []
    if a.snapshot:
        scores.append(dict(case='快照', **snapshot(a.snapshot)))
    else:
        if not (all(math.isfinite(x) and x > 0 for x in [*a.hours, a.delay_ms, a.usd])
                and 0 <= a.slip < 10000 and 0 <= a.light_fee < 10000):
            parser.error('invalid replay parameters')
        cases = [Case(h, a.slip, a.usd, a.delay_ms, a.slots, a.light_fee)
                 for h in dict.fromkeys(a.hours)]
        feeds = replay(a.input, cases)
        for c in cases:
            score, rows = c.result()
            scores.append(score)
            markets.extend(rows)
    write_report(a.out, scores, markets, feeds)
    print(a.out/'report.md')


if __name__ == '__main__':
    main()
