"""Paired offline stress tests for the Bulk/Lighter simulated pool."""
import argparse
import csv
import itertools
import math
from pathlib import Path

from dashboard import Trace, publish
from report import table, write_report
from research import Case, replay
from scanner import require

BASE = (200, 1, 100)
MODES = ('rotate', 'fixed')


class StressCase(Case):
    def __init__(self, *args):
        super().__init__(*args)
        self.trace = Trace()

    def event(self, e):
        super().event(e)
        if e[4] == 'scan':
            self.trace.add(self.pool.last, self.pool.high)


def points(delays, slips, sizes, grid=False):
    axes = [list(dict.fromkeys([base, *values]))
            for base, values in zip(BASE, (delays, slips, sizes))]
    require(all(math.isfinite(v) for axis in axes for v in axis), 'non-finite parameter')
    require(min(axes[0]) > 0 and 0 <= min(axes[1]) and max(axes[1]) < 10000
            and 0 < min(axes[2]) and max(axes[2]) <= 200, 'invalid delay, slip or size')
    if grid:
        return list(itertools.product(*axes))
    return [BASE] + [BASE[:i]+(v,)+BASE[i+1:]
                     for i, axis in enumerate(axes) for v in axis[1:]]


def scenarios(settings, hours=24, slots=3, fee=0, buffer=3):
    require(math.isfinite(hours) and hours > 0 and 1 <= slots <= 10 and
            0 <= fee < 10000 and math.isfinite(buffer) and buffer >= 0, 'invalid pool parameters')
    cases = []
    for n, (delay, slip, usd) in enumerate(settings):
        for mode in MODES:
            c = StressCase(hours, slip, usd, delay, slots, fee)
            # Only the voluntary replacement test uses buffer. Expiry and reversal
            # checks precede it and are identical in the two arms.
            c.pool.options['buffer'] = buffer if mode == 'rotate' else math.inf
            c.name = f'P{n:03d}-{mode}'
            c.params.update(pair=f'P{n:03d}', mode=mode,
                            buffer_bp=buffer if mode == 'rotate' else None)
            cases.append(c)
    return cases


def diff(a, b):
    return None if a is None or b is None else a-b


def summarize(cases):
    scores, markets, pairs = [], [], []
    refs = {}
    for c in cases:
        x, rows = c.result()
        for key in ('hedges', 'blocked_hedges', 'rotation_closes', 'quoted'):
            x[key] = sum(r[key] for r in rows)
        x['too_small'] = sum(errors.get('order_too_small', 0) for errors in c.rejections.values())
        x['quoted_symbols'] = sum(r['quoted'] > 0 for r in rows)
        x['fill_pct'] = 100*x['filled_orders']/x['submits'] if x['submits'] else None
        x['open_groups'] = sum(abs(r['bulk'])+abs(r['lighter']) > 1e-10 for r in rows)
        base = refs.setdefault(x['mode'], x)
        for k in ('net', 'closed', 'dd', 'fill_pct', 'peak'):
            x['delta_'+k] = diff(x[k], base[k])
        flags = []
        if not x['quoted']:
            flags.append('无有效报价')
        elif not x['submits']:
            flags.append('无挂单')
        elif not x['fills']:
            flags.append('未成交')
        if not x['closes']:
            flags.append('无平仓')
        if x['open_groups']:
            flags.append('未平仓')
        if x['unhedged'] > 1e-10:
            flags.append('裸敞口')
        if x['unmarked'] or x['missing_rates']:
            flags.append('估值或费率缺失')
        if x['elapsed_h'] < x['hours']:
            flags.append('短于持仓期')
        x['flags'] = '、'.join(flags)
        scores.append(x)
        markets.extend(rows)
        if x['mode'] == 'fixed':
            a = scores[-2]
            require(a['pair'] == x['pair'] and not x['rotation_closes'], 'invalid control')
            pair = {k: x[k] for k in ('pair', 'delay_ms', 'slip_bp', 'usd')}
            pair.update(rotations=a['rotation_closes'], rotate_net=a['net'], fixed_net=x['net'],
                        rotate_closes=a['closes'], fixed_closes=x['closes'])
            for k in ('net', 'closed', 'dd', 'peak', 'fill_pct', 'fees', 'funding'):
                pair['rotation_delta_'+k] = diff(a[k], x[k])
            if a['missing_rates'] or x['missing_rates'] or a['unmarked'] or x['unmarked']:
                pair['status'] = '数据缺失'
            elif not a['rotation_closes']:
                pair['status'] = '未完成轮动'
            elif not min(a['closes'], x['closes']):
                pair['status'] = '对照未平仓'
            elif a['open_groups'] or x['open_groups']:
                pair['status'] = '含期末持仓'
            else:
                pair['status'] = '双方已平仓'
            pairs.append(pair)
    return scores, markets, pairs


def markdown(scores, pairs, feeds):
    x = scores[0]
    yield '# Phase 3.2 参数压力测试'
    yield ''
    yield (f"同一份行情，{x['scans']} 次扫描，跨度 {x['elapsed_h']:.4f} 小时。"
           f"共 {len(pairs)} 组配对实验，每个账户从 10,000 USD 独立开始。")
    yield ''
    yield (f"基准 P000 采用 200 ms、1 bp、100 USD。持仓 {x['hours']} 小时，最多 {x['slots']} 组，"
           f"Lighter 吃单费 {x['light_fee_bp']} bp，轮动缓冲 {x['buffer_bp']} bp。")
    yield ''
    yield (f"记录到 {sum(f['gap'] for f in feeds)} 次断线，超过 2 秒的扫描间隔 {x['scan_gaps']} 次。"
           f"最终扫描后的 {x['tail_events']} 条事件未计入损益。")
    yield ''
    if not any(r['closes'] for r in scores):
        yield '**全部情景均无完整平仓，无法比较已实现收益。**'
    elif not any(r['rotations'] for r in pairs):
        yield '**没有完成轮动退出，无法评价轮动效果。**'
    yield ''
    yield '## 下单金额与报价覆盖'
    yield ''
    yield '按动态组统计。可报价标的数包括至少通过一次检查的标的。报价与金额不足次数按标的逐次累计，可能超过扫描次数。'
    yield ''
    yield from table([r for r in scores if r['mode']=='rotate'],
                     dict(pair='组', usd='金额', quoted_symbols='可报价标的数',
                          quoted='有效报价次数', too_small='金额不足次数'))
    yield ''
    yield '## 动态轮动与固定持仓'
    yield ''
    yield '差值均为动态减固定，单位 USD。净损益包含未平仓估值，已平仓差只比较已结束的交易。固定组保留到期与费差反转退出。'
    yield ''
    yield from table(pairs, dict(pair='组', delay_ms='延迟 ms', slip_bp='滑点 bp', usd='金额',
                     rotations='轮动退出', rotate_net='动态净损益', fixed_net='固定净损益',
                     rotation_delta_net='净差', rotation_delta_closed='已平仓差',
                     rotation_delta_dd='回撤差', status='状态'))
    for mode, label in zip(MODES, ('动态轮动', '固定持仓')):
        yield ''
        yield '## '+label
        yield ''
        yield '变化相对本模式 P000。成交率按至少成交一次的订单占所有提交订单的比例计算，破折号表示缺少观测。'
        yield ''
        yield from table([r for r in scores if r['mode']==mode],
                         dict(pair='组', submits='挂单', fill_pct='成交率 %', blocked_hedges='对冲受阻',
                              closes='平仓', closed='已平仓损益', delta_net='净损益变化',
                              dd='回撤', peak='峰值裸敞口', flags='样本提示'))
    yield ''
    yield '延迟作用于对冲与退出。每笔吃单滑点同时影响入场筛选与成交价格。金额受最小下单量及 200 USD 风险预算约束。资金费为估算值，情景共享历史行情，不能作为独立样本。'


def run(path, out, cases):
    require(not out.exists(), 'output already exists')
    feeds = replay(path, cases, progress=lambda f,n: print(f, n, 'scans', flush=True))
    scores, markets, pairs = summarize(cases)
    write_report(out, scores, markets, feeds)
    with (out/'pairs.csv').open('x', encoding='utf8', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=list(pairs[0]))
        writer.writeheader()
        writer.writerows(pairs)
    (out/'stress.md').write_text('\n'.join(markdown(scores, pairs, feeds))+'\n', encoding='utf8')
    print(out/'stress.md')
    print(publish(out, cases))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--input', type=Path, required=True)
    p.add_argument('out', type=Path)
    p.add_argument('--grid', action='store_true', help='all combinations, including reference levels')
    p.add_argument('--delays', type=float, nargs='+', default=[500,1000])
    p.add_argument('--slips', type=float, nargs='+', default=[2,3])
    p.add_argument('--sizes', type=float, nargs='+', default=[50,200])
    p.add_argument('--hours', type=float, default=24)
    p.add_argument('--slots', type=int, default=3)
    p.add_argument('--light-fee', type=float, default=0)
    p.add_argument('--buffer', type=float, default=3)
    a = p.parse_args()
    try:
        settings = points(a.delays, a.slips, a.sizes, a.grid)
        cases = scenarios(settings, a.hours, a.slots, a.light_fee, a.buffer)
        print(len(cases), 'independent simulations', flush=True)
        run(a.input, a.out, cases)
    except (OSError, EOFError, ValueError) as exc:
        p.error(str(exc))


if __name__ == '__main__':
    main()
