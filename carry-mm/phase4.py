"""Paired, offline Phase 4 experiments. No exchange credentials or orders."""
import argparse
import csv
import math
from collections import Counter
from pathlib import Path

from funding_model import ForecastPool, PredictiveLeg, experiment, output as funding_output
from itertools import combinations
from maker_signals import Signals
from pool import busy
from report import table, write_report
from research import Case, replay
from scanner import require


class AdaptiveLeg(PredictiveLeg):
    def quotes(self):
        if busy(self) or not self.specs:
            return super().quotes()
        s = next(iter(self.specs))
        pool = self.owner
        self.usd = 100
        quotes = super().quotes()
        if not quotes:
            return quotes
        best = max(quotes.values(), key=lambda q:q['net'])
        if best['net']<=0 or best['hourly_usd']<=0:
            return quotes
        buy = best['route'].endswith('-long')
        book = self.books[s]['bulk','book'][2]
        probes = pool.signals.probes[s]
        key = probes.key(self.clock,book,buy)
        fill = probes.fill.predict(key)
        adverse = probes.adverse.predict(key)
        if fill and fill[0]<pool.min_fill:
            pool.stats['low_fill'] += 1
            return {}
        if adverse and adverse[0]>pool.max_adverse:
            pool.stats['adverse'] += 1
            return {}
        if not fill or not adverse:
            pool.stats['warmup'] += 1
        else:
            pool.stats['qualified'] += 1
        if pool.stage<3:
            return quotes
        # Smallest of hedge depth and both exit depths, using the best level only.
        bb,ba = book
        lb,la = self.books[s]['lighter','book'][2]
        depth = min(side[0][0]*side[0][1] for side in (lb,la,ba if buy else bb))
        edge = best['net']/best['notional']*10000
        target = 100
        if edge<2 or (adverse and adverse[0]>.5):
            target = 75
        elif edge>=5 and fill and adverse and fill[0]>=.2 and adverse[0]<=.4:
            target = 150
        sizes = [n for n in (150,100,75) if n<=target and n<=depth*.25]
        if not sizes:
            pool.stats['depth'] += 1
            return {}
        if sizes[0]==100:
            return quotes
        self.usd = sizes[0]
        # Reprice at actual rounded quantity without double-counting a funding scan.
        adjusted = super().quotes(count=False)
        if self.usd>100 and (not adjusted or adjusted[best['route']]['net']<=best['net']):
            self.usd = 100
            return super().quotes(count=False)
        return adjusted

    def log(self, event, **fields):
        super().log(event,**fields)
        if event=='submit':
            self.owner.stats[f'orders_{self.usd}'] += 1


class AdaptivePool(ForecastPool):
    leg_type = AdaptiveLeg

    def __init__(self, signals, stage, hours, min_fill, max_adverse, cluster_cap, drawdown):
        super().__init__(48,6,hours=hours,cap=300 if stage==4 else 1000)
        self.signals,self.stage = signals,stage
        self.min_fill,self.max_adverse = min_fill,max_adverse
        self.cluster_cap,self.drawdown = cluster_cap,drawdown
        self.stats = Counter()

    def reset(self,specs):
        super().reset(specs)
        for p in self.legs.values():
            p.owner = self

    def admit(self,symbol,occupied):
        if self.stage<4:
            return True
        group = set(occupied)|{symbol}
        # Treat unknown correlations conservatively. Recheck all neighbours,
        # including an existing symbol linked to both of the other symbols.
        for s in sorted(group):
            total = self.legs[s].usd
            for other in group-{s}:
                rho = self.signals.corr.get(tuple(sorted((s,other))))
                if rho is None or abs(rho)>=.8:
                    total += self.legs[other].usd
            if total>self.cluster_cap:
                self.stats['cluster_blocks'] += 1
                return False
        return True

    def allocate(self):
        if self.stage==4:
            marks = [p.equity() for p in self.legs.values()]
            if None not in marks and self.high-(10000+sum(m-10000 for m in marks))>=self.drawdown:
                self.stop = True
                self.stats['drawdown_stop'] = 1
        super().allocate()


def build(hours=24,minimum=20,min_fill=.05,max_adverse=.65,cluster_cap=200,drawdown=20):
    require(1<=minimum<=500 and 0<=min_fill<=1 and 0<=max_adverse<=1 and
            150<=cluster_cap<=300 and math.isfinite(drawdown) and drawdown>0,
            'invalid model settings')
    fixed, funding = experiment(hours=hours)
    signals = Signals(fixed.pool,minimum)
    cases = [fixed,funding]
    for stage,name in enumerate(('maker','sizing','risk'),2):
        case = Case(hours,1,100,200,3,0)
        case.name = name
        case.pool = AdaptivePool(signals,stage,hours,min_fill,max_adverse,cluster_cap,drawdown)
        cases.append(case)
    return cases,signals


def run(path,out,**settings):
    require(not out.exists(),'output already exists')
    cases,signals = build(**settings)
    feeds = replay(path,[cases[0],signals,*cases[1:]],
                   progress=lambda f,n:print(f,n,'scans',flush=True))
    scores,markets,quality = [],[],[]
    for case in cases:
        score,rows = case.result()
        counts = getattr(case.pool,'stats',Counter())
        for name in ('low_fill','adverse','warmup','qualified','depth','cluster_blocks',
                     'drawdown_stop','orders_75','orders_100','orders_150'):
            score[name] = counts[name] if hasattr(case.pool,'stats') else None
        if case.name in ('fixed_rate','decay'):
            score['orders_100'] = score['submits']
        if case.name in ('sizing','risk'):
            score['usd'] = None
        score['peak_reserved'] = case.stats.peak_reserved
        scores.append(score)
        markets.extend(rows)
    for s,p in sorted(signals.probes.items()):
        for label,model,dropped,pending in [('fill',p.fill,p.censored,len(p.orders)),
                                           ('adverse',p.adverse,p.missed,len(p.marks))]:
            quality.append(dict(symbol=s,target=label,**model.summary(),dropped=dropped,pending=pending))
    write_report(out,scores,markets,feeds)
    funding_output(out/'funding',cases[:2],feeds)
    with (out/'buckets.csv').open('x',encoding='utf8',newline='') as f:
        w = csv.writer(f)
        w.writerow(['symbol','target','buy','own_depth_ge_opposite','flow_ge_queue',
                    'recent_n','recent_hits','probability','reference_probability'])
        for s,p in sorted(signals.probes.items()):
            for target,m in [('fill',p.fill),('adverse',p.adverse)]:
                for key in sorted(m.n):
                    w.writerow([s,target,*key,m.n[key],m.hits[key],*(m.predict(key) or (None,None))])
    with (out/'basis.csv').open('x',encoding='utf8',newline='') as f:
        w = csv.writer(f)
        w.writerow(['symbol1','symbol2','minute_utc','correlation','constrained'])
        for a,b in combinations(sorted(signals.probes),2):
            rho = signals.corr.get((a,b))
            w.writerow([a,b,signals.minute,rho,rho is None or abs(rho)>=.8])
    with (out/'maker.csv').open('x',encoding='utf8',newline='') as f:
        writer = csv.DictWriter(f,fieldnames=list(quality[0]))
        writer.writeheader()
        writer.writerows(quality)
    risk = cases[-1].pool
    lines = ['# Phase 4 离线对照','',
             f"共 {scores[0]['scans']} 次扫描，持仓目标 {scores[0]['hours']} 小时，初始权益各 10,000 USD。",
             f"每组至少 {signals.minimum} 条标签。成交概率下限 {risk.min_fill:.1%}，不利变化概率上限 {risk.max_adverse:.1%}。",
             f"组合限制为单边 300 USD，相关组 {risk.cluster_cap} USD，回撤停开线 {risk.drawdown} USD。",'']
    if not any(h.history.applied for h in cases[1].pool.legs.values()):
        lines += ['资金费历史不足，衰减模型尚未在报价上启用。','']
    if not any(x['closes'] for x in scores):
        lines += ['**没有完整平仓，无法验证盈利能力。**','']
    if not any(x['scored'] for x in quality if x['target']=='adverse'):
        lines += ['**还没有可评分的逆向选择预测。空白误差不代表零风险。**','']
    lines += ['## 分阶段模拟（USD）','',
              '从固定费率、资金费衰减开始，依次增加成交质量筛选、动态金额、组合风控。各组独立记账。','',
              *table(scores,dict(case='策略',submits='挂单',fills='成交笔数',closes='平仓',closed='已平仓',
                     net='含持仓损益',dd='最大回撤',peak='峰值裸敞口',peak_reserved='最高预留',
                     unmarked='缺估值',missing_rates='缺费率')),'','## 新开仓检查','',
              *table(scores,dict(case='策略',low_fill='低成交',adverse='逆向风险',warmup='预热放行',
                     qualified='双项达标',depth='深度不足',cluster_blocks='相关限制',drawdown_stop='回撤触发',
                     orders_75='$75',orders_100='$100',orders_150='$150')),'',
              '筛选次数按候选检查累计，同一机会可能重复出现。最后三列为实际模拟提交数。','',
              '## 独立模拟排队样本','',
              *table(quality,dict(symbol='标的',target='目标',n='标签',positives='正例',scored='已评分',
                     brier='分组 Brier',base_brier='标的基准',dropped='缺失',pending='待定')),'',
              'fill 指提交后 5 秒内首次模拟成交，adverse 指首次成交后 5 秒中间价向不利方向移动。Brier 越小越好。',
              '排队样本独立于策略订单，不计入账户。分组与相关系数见 buckets.csv 和 basis.csv。资金费逐小时预测见 funding/funding.md。']
    (out/'phase4.md').write_text('\n'.join(lines)+'\n',encoding='utf8')
    return scores


if __name__=='__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input',type=Path,required=True)
    parser.add_argument('out',type=Path)
    for key,value in [('hours',24),('minimum',20),('min-fill',.05),('max-adverse',.65),
                      ('cluster-cap',200.),('drawdown',20.)]:
        parser.add_argument('--'+key,type=type(value),default=value)
    args = vars(parser.parse_args())
    run(args.pop('input'),args.pop('out'),**args)
    print('Phase 4 complete')
