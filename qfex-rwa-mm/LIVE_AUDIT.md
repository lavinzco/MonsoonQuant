# QFEX 实盘复盘口径

按 `session_id` 分组读取 `logs/ledger_mainnet.jsonl`。旧记录没有这个字段，请分开处理。
`session_start` 保存 Git 提交、构建时源码是否有修改、构建时间（Unix 秒）、Cargo 版本和原始 TOML 的 SHA-256。
源码标记为 dirty 或提交为 unknown 时，仅凭提交号无法还原运行代码。其他事件的 ts_ms 使用 Unix 毫秒。

## 仓位与重同步

每次私有连接完成同步后记录 `position_baseline`。此后按成交增量独立累计 ledger_qty，与交易所最近一次 position_response 的 exchange_qty 对比。
estimated_qty 是报价引擎的本地估计。分钟汇总的 position_audit 记录三者、差额、最近订单和成交 ID。
mismatch_episodes 包含短暂的先后到达差异，按连接重新计数。

差异持续达到 pending_order_timeout_ms 时，250ms 周期检查会阻断全账户报价、写入 position_mismatch 并请求全撤和重同步。与挂单超时共用 5 分钟内超过 5 次的停机保护。
查单补录单独走立即重同步。重连后用新基线继续，不把差额推算成成交。
如果交易所未及时推送更新，也可能触发保护。两个来源同时漏报时仍需交易所流水核对。

## 成交与收益

- fill.market 以本地收到成交消息的时间为准，记录两所点差、行情年龄、基差和 EMA、Lighter 50/150/500ms 回看收益。基差按 (Lighter 中价 − QFEX 中价) / QFEX 中价 × 10000 计算。无法取得当时有效报价时保留空值。
- position_effect 由成交前后账本仓位确定。open 含加仓，reduce 含平仓，flip 为反向穿零，unknown 表示无法可靠分类。查单补录只计成交额，不计算成交时行情与 Markout。
- markout_groups 按标的、position 或 age、类别和 1/5/30/60 秒分组。两种维度分别汇总同一批样本，不能相加。QFEX 和 Lighter 分开统计。按成交额加权的 bps 为各自 usd / notional_usd × 10000，分母为零时留空。
- 委托年龄按本机提交到收到回报的时间计算。分档边界为 100、500 和 2000ms。markout.delay_ms 为到期后的实际采样延迟。

## 订单生命周期

order_lifecycle 按标的在进程内累计。sent 为成功发往 WS 的委托数。filled_orders 只统计跟踪期间首次成交的订单，无法关联的迟到成交单列在 fills 中，成交率可能低估。
寿命均值覆盖有终态的订单，P50/P95 取最近 1000 个终态。断线未确认订单计入 unconfirmed。
cancel_under_100ms_per_order 的分母为 sent。cancel_reasons 统计逐笔首次撤单请求，重发计入 cancel_retries，全撤不分摊到单个订单。
cancel_pending_fill_rate 的分母排除无法确认撤单状态的成交。

## 候选标的

`python scripts/qfex_candidates_audit.py --self-test` 可离线验证。按标的累计有有效 QFEX 盘口的不同秒数，缺报价的空档不计。新版录制器在收到行情时每秒至少保留一次相同盘口，旧录制可能低估时长。
至少需要 4 小时、100 个过滤后 30 秒样本、95% Lighter 覆盖率，以及有效的价格步长、数量步长、最小数量和 ALO 支持。覆盖率分母为有可用 QFEX 前置盘口的成交。缺失原因见 gaps。
候选统计基于公开成交，未模拟实际排队和成交概率。RTH 筛选仍使用冬令时 UTC 14:30–21:00。
