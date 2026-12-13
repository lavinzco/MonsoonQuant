# US500 跨所资金费扫描器

仅使用公开行情。无交易、账户查询或签名接口。Phase 0.3 核对公开市场参数，Phase 1 估算完整成交情景。结算入账和排队成交未验证。

## 运行

从 fHFT 根目录运行。当前 Windows Python 3.12 的依赖已放在 target/carry-deps。新环境可先执行 python -m pip install --target target/carry-deps -r carry-mm/requirements.txt。

    $env:PYTHONPATH = 'target/carry-deps'
    python carry-mm/scanner.py --qty 0.1 --hours 12 --slip 1 --cap 2500 --seconds 60 --log us500.jsonl
    python carry-mm/replay.py us500.jsonl
    python carry-mm/test_scanner.py

省略 --seconds 持续运行，Ctrl+C 停止。日志追加写入，每秒一条完整盘口快照，长期运行要自行管理文件大小。回放重新核对八种情景净值，旧日志核对原四种并从相同盘口重算方案 B，覆盖同名 CSV，导出做空 Bulk 方向的有效观测。汇总时每次运行宜用独立日志。返回码 2 表示没有有效观测或参数错误。合约获取失败停止运行，WebSocket 断开清除该侧行情并重连。交易所时钟与本地时钟存在差异，采样不用于延迟套利。

## 公开规格核验 · 2026-12-13

| 参数 | Bulk | Derive |
|---|---|---|
| 合约 | US500-USD | US500-PERP |
| 报价 | USD | USDC，指数 US500-USD |
| 最小数量或金额 | 50 USD | 0.1 单位 |
| 数量步长 | 0.00000001 | 0.001 |
| 价格步长 | 0.001 | 0.01 |
| Maker / Taker | 0 / 3.5 bp，基础档 | 1 / 3 bp，Taker 另付 0.01 USDC/单 |
| 资金费 | 每整点持仓按届时公允价计费 | 按持仓时间累计，调整头寸时结算 |

[Bulk 合约接口](https://mainnet-api1.bulk.trade/api/v1/exchangeInfo)和 [Derive 合约接口](https://docs.derive.xyz/api-reference/market-data/publicget_instrument)在启动和每 15 分钟读取。Derive 费用取返回值，Bulk 采用[普通账户第一档](https://docs.bulk.trade/bulk-exchange/fees)，未计返佣、账户折扣、渠道加费。参见 [Derive 费用](https://docs.derive.xyz/integrators/trading/trading-fees)、[标的规格](https://docs.derive.xyz/rwa-assets)、[Bulk 结算](https://docs.bulk.trade/bulk-exchange/funding)、[Derive 公式](https://docs.derive.xyz/perp-funding)、[Derive 结算](https://docs.derive.xyz/settlement)。

## 计算和限制

- A 在 Bulk 挂单、Derive 吃单。B 在 Derive 挂单、Bulk 吃单。各自模拟两个方向，方向标签始终指 Bulk 仓位。Maker 加入最优价，Taker 按十档 VWAP 对冲。maker 退出指原挂单场所再次被动成交，对冲场所吃单。taker 退出两边均吃单。深度不足、行情不完整、两本地盘口接收时间差超过 750 ms 或源时间差超过 1.5 秒时阻断。盘口本地有效 1.5 秒，费率 4 秒，源时间允许额外 1 秒偏差。
- 默认等量、每点每单位 1 美元、USDC 等于 USD。Derive 的永续参考标普现金指数。Bulk 的具体发布商、跨场所指数复制关系未确认。[Bulk 指数说明](https://docs.bulk.trade/bulk-exchange/Price-Indices)。保留实时指数差。价差不按自动收敛处理。用当前双边盘口代理未来退出价格。
- 假设全额成交、每条 Taker 腿一次完成。成本等于手续费加额外滑点减成交价格盈亏。额外滑点默认每笔吃单 1 bp，可用 --slip 调整。Bulk 资金费使用 markPrice 近似未来公允价，首个整点按本机 UTC 推算，恰好整点视为下一小时才参与。Derive 使用指数价格乘小时费率和时长。费率固定，忽略结算舍入、资金调拨及利息。BE 是首次覆盖成本的时刻，48 小时内未覆盖则为空。
- NEGATIVE_CARRY 表示合计小时收入非正，COST_NOT_COVERED 表示指定时长未覆盖成本，BASIS_SENSITIVE 表示再损失单边名义 10 bp 后净值非正，WATCH 表示通过这项情景检查。均为研究标签。
- 方案 A 的 0.1 单位若只成交一部分，低于 Derive 最小量，可能留下接近 710 美元裸敞口，超过原定 200 美元上限。禁止将该模拟假设用于自动执行。下一阶段应回放部分成交、订单拒绝、撤单在途和替代对冲。未取得个人费率或实际资金流水。

## 实测

香港时间 2026-12-13 15:07:50 至 15:08:54，共 65 次观测，59 次有效，5 次接收时间差过大，1 次等待行情。全部有效记录已回放。样本中费率没有变化，不能推断 12 小时持续性。详见 ../audit/20261213/live.csv 和 us500_snapshot.json。原始 live.jsonl 为本地忽略文件。

## 方案 B

默认同时计算 A 和 B。CSV 原有收益列仍为 A，B_ 前缀列为 B。B_minus_A 按相同退出模式逐快照相减。两者均只建模全额成交，每笔 Derive Taker 单收一次固定费。多次部分成交会增加对冲次数，实际费用、滑点和残余风险需另行模拟。

B 的 Derive 初始订单仍须至少 0.1。min_hedgeable_fill_qty 表示假设成交量按下单步长累积，按当前 Bulk 对冲方向十档深度刚好达到最低名义金额所需的最小累计数量。样本为 0.008；0.007 仍不足 50 美元。实际部分成交粒度、最低金额校验价格及平仓豁免未核实。未模拟排队和残余仓位处置。

## Phase 2 第一轮单次建仓模拟

    $env:PYTHONPATH = 'target/carry-deps'
    python carry-mm/record.py session.jsonl --seconds 300
    python carry-mm/paper.py session.jsonl
    python carry-mm/paper.py audit/20261213/queue.jsonl.gz
    python -m unittest discover -s carry-mm

录制只连接公开接口，文件必须是新路径。断线中止，不拼接丢失的队列。回放要求完整结束标记。输出同目录 .paper.json，包含两种策略在三档延迟下的汇总与订单事件。不同延迟复用同一段行情，不能把结果当成独立样本。

- 同时模拟 B 和 A，均做空 Bulk、做多 Derive。单笔 0.1，12 小时 Maker 退出情景净值及费差均为正才报价，包括基差敏感样本。首次出现成交后不新开单，直到窗口结束。未模拟实际平仓、资金费到账或完整策略收益。
- 采用本地接收顺序。挂单、撤单各延迟 100 ms，激活时加入同价可见队尾。保守假定撤单不推进队列。同价主动成交先消耗前方数量，穿价清除前方数量，模拟成交量不超过公开成交量。无逐笔成交时不假设成交。交易所撮合优先级、隐藏流动性和数据延迟均可能导致误差。Bulk 公开流无成交 ID，同时间价格数量方向完全相同的记录按重复处理。
- 对冲按最新已接收的有效十档盘口执行，额外 1 bp 滑点。合计不利移动超过 3 bp 或深度不足时标记失败并保留敞口。第一笔成交后 1 秒仍未对冲或敞口超过 200 美元会请求撤销剩余挂单。记录风险超限和未对冲余额，不虚构强平。模拟允许整笔成交穿过 200 美元限制，不能作为实盘风控。
- wait_to_threshold_s 为首笔成交至对冲请求，first_hedge_s 为首笔成交至首次模拟对冲完成，空值表示未观察到。maker_markout_10s_usd 仅按 Maker 场所中价评估，不能与对冲后盈亏相加。paired_entry_basis_usd 为配对开仓价差，未实现，包含对冲滑点。fees_usd 单独列出。未扣未来退出成本。

## Phase 2 第二轮 · 持仓和结算回放

已启动的一次性录制目录为 audit/us500-24h-1213，运行状态见 status.json。录制停止后，一次性本地处理程序在 audit/cycle-24h-1213 下写入 summary.md 和 summary.json。progress.json 显示等待、回放、完成或部分完成状态。不要重复启动同一个任务。以下为独立运行示例。

    $env:PYTHONPATH = 'target/carry-deps'
    python carry-mm/long_record.py audit/new-run --seconds 86400
    python carry-mm/finish.py audit/new-run audit/new-results
    python carry-mm/cycle.py audit/20261213/queue.jsonl.gz audit/cycle-180

- 录制任务以墙钟时长为目标，网络断开时保留该段并重连，断线时间不补。每段独立从 10,000 USD 开始，缺口两边不做资金曲线拼接。未完结录制可输入 finish.py 生成阶段报告，另加 --wait 时等待录制结束后只处理一次。需保持电脑和进程运行。每个分段目录含 report.json 及约每秒一行的 equity.csv。
- 三组均做空 Bulk、做多 Derive，固定 0.1，预计 12 小时费差为正且覆盖退出等成本后尝试入场。A 和 B 使用相同排队模型，C 假设双边各吃一单且同时成功或同时放弃。双吃单交易在 200 ms 后使用当时已接收的盘口，滑点每笔 1 bp，含滑点的不利变化超过 3 bp 则放弃本次请求。C 低估单腿成交风险。
- 满仓后计划持有 12 小时。费差转为非正、到达期限或估算权益损失达 20 USD 时，在下一次有效行情双边吃单退出。平仓后冷却 1 秒。未对冲风险超过 200 USD 后禁止下一轮建仓。A 整笔瞬间成交可触发该限制。B 部分配对但低于 Derive 最小量时保留敞口并标为 PARTIAL_BELOW_MINIMUM，不假设可以小额平仓。EXPOSED 表示尚有净敞口。
- Bulk 整点以最新可用标记价和费率估计，Derive 按相邻事件时间、持仓数量、最近已知指数及小时费率积分。仅使用四秒以内的费率，缺失时间和整点另计。funding_complete 只表示持仓期间估计数据覆盖。未核验实际入账，费率不完整的回放不可据以判断盈利。
- 资金曲线按各自盘口中价估值，含已付手续费及估算资金费。closed_pnl 仅含已平仓轮次。最大回撤按有效事件估值计算，行情过期时估值留空。开仓未退出时不预扣未来平仓成本。未模拟真实强平、账户级折扣、断线恢复持仓和保证金划转。
