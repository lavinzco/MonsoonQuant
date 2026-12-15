"""Offline hourly funding persistence experiment for Bulk/Lighter."""
import argparse
import csv
import math
from collections import deque
from pathlib import Path
from statistics import fmean

from pool import Pool
from portfolio import Portfolio
from report import table, write_report
from research import Case, replay
from scanner import require


def factors(rho, hours, lead=1.0):
    """First settlement in lead hours, then one settlement per hour."""
    first = rho**lead
    return [first*rho**j for j in range(hours)]


def breakeven(hourly, cost, weights):
    if cost <= 0:
        return 0
    total = 0
    for i, w in enumerate(weights, 1):
        total += hourly*w
        if total >= cost:
            return i
    return None


class History:
    def __init__(self, symbol, window, minimum, horizons):
        self.symbol = symbol
        self.minimum = minimum
        self.horizons = horizons
        self.values = deque(maxlen=window+1)
        self.rows = []
        self.pending = []
        self.fit = {}
        self.missing = 0
        self.eligible = self.applied = 0
        self.latest = {}

    def estimate(self):
        values = list(self.values)
        pairs = [(x,y) for x,y in zip(values, values[1:]) if x is not None and y is not None]
        denom = sum(x*x for x,y in pairs)
        scale = sum(abs(x)+abs(y) for x,y in pairs)
        valid = len(pairs) >= self.minimum and denom > 0
        rho = min(1., max(0., sum(x*y for x,y in pairs)/denom)) if valid else None
        stability = 100*(1-sum(abs(x-y) for x,y in pairs)/scale) if valid else None
        nonzero = [(x,y) for x,y in pairs if x]
        flips = sum(x*y < 0 for x,y in nonzero)
        # Laplace smoothing, conditional on the sign at the forecast origin.
        side = values[-1] if values else None
        same = [(x,y) for x,y in nonzero if side and x*side > 0]
        prob = (1+sum(x*y < 0 for x,y in same))/(len(same)+2) if valid and same else None
        return dict(transitions=len(pairs), rho=rho, stability=stability,
                    sign_samples=len(same), next_flip_pct=100*prob if prob is not None else None,
                    flip_samples=len(nonzero), reversal_pct=100*flips/len(nonzero) if valid else None,
                    half_life_h=(math.log(.5)/math.log(rho) if rho and rho < 1
                                 else 0 if rho == 0 else None))

    def observe(self, epoch, value, mark=None):
        # Settle earlier forecasts first. Never revise their coefficients.
        self.missing += value is None
        for row in self.pending:
            if value is None:
                row['status'] = 'gap'
                continue
            row['sum'] += value
            if epoch == row['due']:
                actual = row['sum']*10000/row['origin_mark']
                row.update(status='scored', actual_bp=actual,
                           fixed_error_bp=abs(actual-row['fixed_bp']),
                           decay_error_bp=abs(actual-row['decay_bp']))
                if row['hours']==1 and row['next_flip_pct'] is not None:
                    row['flipped'] = int(actual*row['spread_bp'] < 0)
                    row['brier'] = (row['flipped']-row['next_flip_pct']/100)**2
        self.pending = [r for r in self.pending if r['status']=='pending']
        self.values.append(value)
        self.fit = self.estimate()
        if value is None or self.fit['rho'] is None:
            return
        spread = value*10000/mark
        for h in self.horizons:
            row = dict(symbol=self.symbol, origin=epoch, due=epoch+3600*h, hours=h,
                       origin_mark=mark, spread_bp=spread, **self.fit,
                       fixed_bp=spread*h, decay_bp=spread*sum(factors(self.fit['rho'],h)),
                       status='pending', actual_bp=None, fixed_error_bp=None, decay_error_bp=None,
                       flipped=None, brier=None, sum=0.)
            self.pending.append(row)
            self.rows.append(row)

    def metrics(self, h):
        records = [r for r in self.rows if r['hours']==h]
        scored = [r for r in records if r['status']=='scored']
        fixed = fmean(r['fixed_error_bp'] for r in scored) if scored else None
        decay = fmean(r['decay_error_bp'] for r in scored) if scored else None
        briers = [r['brier'] for r in scored if r['brier'] is not None]
        return dict(symbol=self.symbol, hours=h, scored=len(scored),
                    reversal_n=len(briers), brier=fmean(briers) if briers else None,
                    gaps=sum(r['status']=='gap' for r in records),
                    pending=sum(r['status']=='pending' for r in records),
                    fixed_mae_bp=fixed, decay_mae_bp=decay,
                    improvement_bp=fixed-decay if scored else None)


class PredictiveLeg(Portfolio):
    def quotes(self, count=True):
        quotes = super().quotes()
        hist = self.history
        hist.latest = {}
        if not quotes:
            return quotes
        hist.eligible += int(count)
        rho = hist.fit.get('rho')
        lead = 1-(self.clock % 3600)/3600
        weights = factors(rho, self.hours, lead) if rho is not None else None
        if count and weights is not None:
            hist.applied += 1
        for q in quotes.values():
            hourly, cost = q['hourly_usd'], q['cost']
            fixed = q['carry']
            if weights is not None:
                q['carry'] = hourly*sum(weights)
                q['net'] = q['carry']-cost
                q['stress'] = q['net']-q['notional']*.001
                q['be_h'] = breakeven(hourly, cost, weights)
            if hourly > 0:
                n = q['be_h'] if weights is not None else None
                hist.latest = dict(route=q['route'], fixed_carry=fixed, cost=cost,
                                   decay_carry=q['carry'] if weights is not None else None,
                                   decay_be_h=lead+n-1 if n else n,
                                   fixed_be_h=lead+math.ceil(cost/hourly)-1 if cost>0 else 0)
        return quotes


def boundary(leg, symbol, epoch):
    rates = []
    for venue in ('bulk','lighter'):
        rec = leg.books.get(symbol,{}).get((venue,'rate'))
        if not rec or not (0 <= epoch-rec[0] <= 5 and -2 <= epoch-rec[1] <= 7):
            return None, None
        rates.append(rec[2])
    b,l = rates
    if abs(b[2]/l[2]-1)*10000 > 50:
        return None, None
    return b[0]*b[1]-l[0]*l[1], b[1]


class ForecastPool(Pool):
    leg_type = PredictiveLeg

    def __init__(self, window, minimum, **kwargs):
        super().__init__(**kwargs)
        self.window, self.minimum = window, minimum
        self.horizons = sorted({1,6,12,self.options['hours']})
        self.contracts = {}

    def reset(self, specs):
        for s,x in specs.items():
            identity = (x['bulk']['symbol'],x['lighter']['market_id'])
            require(self.contracts.setdefault(s,identity)==identity, 'contract changed')
            if s not in self.legs:
                leg = self.leg_type(**self.options)
                leg.history = History(s,self.window,self.minimum,self.horizons)
                self.legs[s] = leg
        super().reset(specs)

    def event(self, e):
        # Use only the book state before the event crossing the boundary.
        if self.now is not None:
            end = e[1] if e[4]=='spec' else self.origin+e[0]
            if end//3600 > self.now//3600:
                for h in range(int(self.now//3600)+1, int(end//3600)+1):
                    for s,leg in self.legs.items():
                        leg.history.observe(h*3600,*boundary(leg,s,h*3600))
        super().event(e)


def experiment(hours=24, window=48, minimum=6, usd=100, delay=200, slip=1, fee=0, slots=3):
    require(1 <= minimum <= window and hours >= 1, 'invalid history or holding period')
    require(all(math.isfinite(v) for v in [usd,delay,slip,fee]) and
            0 < delay and 0 <= slip < 10000 and 0 <= fee < 10000, 'invalid execution settings')
    fixed, decay = (Case(hours,slip,usd,delay,slots,fee) for _ in range(2))
    fixed.name, decay.name = 'fixed_rate', 'decay'
    decay.pool = ForecastPool(window,minimum,hours=hours,slip=slip,usd=usd,slots=slots,fee=fee)
    decay.pool.options['delay'] = delay/1000
    decay.params.update(window=window, minimum=minimum)
    fixed.params.update(window=None, minimum=None)
    return fixed, decay


def output(folder, cases, feeds):
    scores, markets = [], []
    for case in cases:
        score, rows = case.result()
        scores.append(score)
        markets.extend(rows)
    pool = cases[1].pool
    histories = [p.history for _,p in sorted(pool.legs.items())]
    metrics = [h.metrics(n) for n in pool.horizons for h in histories]
    state = [dict(symbol=h.symbol, missing=h.missing, eligible=h.eligible, applied=h.applied,
                  fallback=h.eligible-h.applied, **(h.fit or h.estimate()),
                  **{k:h.latest.get(k) for k in ('route','fixed_carry','decay_carry','cost',
                                                'fixed_be_h','decay_be_h')}) for h in histories]
    predictions = [{k:v for k,v in r.items() if k!='sum'} for h in histories for r in h.rows]
    write_report(folder,scores,markets,feeds)
    for filename,rows in [('models',state),('accuracy',metrics),('predictions',predictions)]:
        with (folder/(filename+'.csv')).open('x',encoding='utf8',newline='') as f:
            fields = list(rows[0]) if rows else ['symbol','origin','due','hours','origin_mark',
                'spread_bp',*histories[0].estimate(),'fixed_bp','decay_bp','status','actual_bp',
                'fixed_error_bp','decay_error_bp','flipped','brier']
            writer = csv.DictWriter(f,fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)
    lines = ['# Phase 4.1 资金费持续性实验','',
             f"共 {scores[0]['scans']} 次扫描。每个标的使用最近 {pool.window} 小时内的相邻整点，至少 {pool.minimum} 对有效观测才启用衰减。",
             '未完成预热时沿用固定费率。预测只影响模拟报价与持仓决策，账本按原始整点数据估算。','']
    if not any(h.applied for h in histories):
        lines += ['**本次未在有效报价上启用衰减模型，无法比较两个策略的效果。**','']
    if not any(x['scored'] for x in metrics):
        lines += ['**还没有到期且完整的预测样本，误差留空。**','']
    if not all(x['closes'] for x in scores):
        lines += ['两组尚未都有平仓记录，不能据此判断已实现盈利能力。','']
    lines += ['## 模拟账户对照（USD）','',
              *table(scores,dict(case='模型',submits='挂单',fills='成交',closes='平仓',closed='已平仓',
                                 net='含持仓净损益',funding='估算资金费',fees='手续费',dd='最大回撤',
                                 unmarked='缺估值',missing_rates='缺费率')),'',
              '## 期末模型与报价覆盖','',
              *table(state,dict(symbol='标的',transitions='有效相邻对',missing='缺整点',rho='小时保留系数',
                                stability='稳定性 / 100',flip_samples='反转样本',reversal_pct='历史反转率 %',
                                half_life_h='半衰期 h',applied='衰减扫描',fallback='回退扫描')),'',
              '系数为 1 时无有限半衰期。历史反转率只描述过去，分母为起点非零的有效相邻对。','',
              '## 最近整点对下一小时的反转估计','',
              *table([dict(**r, **{k:m[k] for k in ('reversal_n','brier')})
                      for r,m in zip(state,metrics[:len(state)])],
                     dict(symbol='标的',sign_samples='同向起点数',next_flip_pct='估计反转概率 %',
                          reversal_n='已验证次数',brier='Brier 分数')),'',
              '按最近整点方向分组，加一平滑。Brier 分数越低越好。概率仅用于诊断，不改变订单。','',
              '## 最后扫描的正费差方向','',
              *table(state,dict(symbol='标的',route='方向',cost='成本 USD',fixed_carry='固定毛收入',
                                decay_carry='衰减毛收入',fixed_be_h='固定回本 h',decay_be_h='衰减回本 h')),'',
              '方向指 Bulk。固定回本允许超出持仓期，衰减回本只查目标持仓期内。缺报价、未预热或期内无法回本时相应值留空。','',
              '## 逐小时向前验证（累计费差，bp）','',
              *table(metrics,dict(symbol='标的',hours='预测小时',scored='已验证',pending='未到期',gaps='缺口作废',
                                  fixed_mae_bp='固定平均绝对误差',decay_mae_bp='衰减平均绝对误差',improvement_bp='误差降低')),'',
              '误差降低为固定减衰减，正数代表衰减模型误差更小。多小时预测窗口重叠，样本并不独立。']
    (folder/'funding.md').write_text('\n'.join(lines)+'\n',encoding='utf8')


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--input',required=True,type=Path)
    p.add_argument('out',type=Path)
    for flag,default in [('hours',24),('window',48),('minimum',6),('slots',3)]:
        p.add_argument('--'+flag,type=int,default=default)
    for flag,default in [('usd',100),('delay-ms',200),('slip',1),('light-fee',0)]:
        p.add_argument('--'+flag,type=float,default=default)
    a = p.parse_args()
    try:
        require(not a.out.exists(),'output already exists')
        cases = experiment(a.hours,a.window,a.minimum,a.usd,a.delay_ms,a.slip,a.light_fee,a.slots)
        feeds = replay(a.input,cases,progress=lambda f,n:print(f,n,'scans',flush=True))
        output(a.out,cases,feeds)
        print(a.out/'funding.md')
    except (OSError,EOFError,ValueError) as exc:
        p.error(str(exc))


if __name__=='__main__':
    main()
