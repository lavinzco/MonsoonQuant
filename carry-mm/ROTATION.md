# Bulk + Lighter 多标的录制与轮动研究

## Linux 从 Git 仓库试运行

在 fHFT 仓库根目录执行。下列命令使用独立虚拟环境和仓库外的新输出目录，不影响现有录制。首次运行订阅 5 分钟公开行情，不需要交易密钥。参数 --live 只表示实时数据，所有成交均为本地模拟。

    cd carry-mm
    python3.12 -m venv "$HOME/.venvs/fhft-pool"
    source "$HOME/.venvs/fhft-pool/bin/activate"
    python -m pip install -r requirements.txt
    python -m unittest discover
    out="$HOME/recordings/pool-$(date -u +%Y%m%dT%H%M%SZ)"
    echo "$out"
    python -u pool.py --live "$out" --seconds 300
    python pool.py --input "$out" "$out-replay"
    cmp "$out/equity.csv" "$out-replay/equity.csv"

正常结束后 cmp 没有输出表示实时与回放权益一致。查看结果请打开输出目录的 monitor.html。仓库不附带本地六市场样本，后文 six.jsonl.gz 示例仅适用于包含样本的压缩包。

Python 3.12，公开只读接口，无需账户或密钥。在解压后的目录内运行。新环境安装 requirements.txt。输出文件使用新文件名，防止覆盖原数据。

    python -m pip install -r requirements.txt
    python -m unittest test_rotation
    python multi_record.py run01.jsonl.gz --seconds 300
    python rotation.py run01.jsonl.gz h12.csv --hours 12
    python rotation.py run01.jsonl.gz h24.csv --hours 24 --current US500-short
    python rotation.py run01.jsonl.gz h48.csv --hours 48 --usd 100 --light-fee 0 --slip 1 --buffer 3

长录制建议用独立目录分小时保存，避免单个压缩文件意外中断影响全部数据。各文件独立采样，重启存在时间间隔，不能跨段推定队列或持仓连续。

    python batch_rotation.py tokyo01 --parts 48 --seconds 3600

- 默认 ANT、US500，可用 --symbols ANT US500 CRCL 增加候选。启动核对名称、交易状态、合约乘数与 Lighter 公开零费率字段，未认证跨所指数、企业行动、特殊结算或个人账户费率。所有结果仅供筛查。
- 每条压缩 JSON 行依次是单调时钟秒、接收 Unix 秒、标的、场所、事件、源 Unix 秒、载荷。book 为十档买卖盘，rate 为每小时小数、标记价、指数价，Lighter 另附原始历史费率和时间。trade 为价格、数量、主动买入布尔值，Lighter 附成交 ID。快照成交不重复计入。gap 后清除该连接的状态，等待重新订阅。scan 为约一秒一次的判断时点。
- 每条路径固定单边目标 100 USD，按共同数量步长向下取整。long/short 指 Bulk 方向，Lighter 等量反向。假设 Bulk 最优价 Maker 全额成交，Lighter 吃单，退出双吃单。十档 VWAP，Bulk Maker 0、Taker 3.5 bp，Lighter Taker 默认 0 bp，三笔吃单各另计 1 bp。费用与滑点参数单位 bp。过滤接收时间差超过 750 ms、源时间差超过 1.5 秒、盘口逾 1.5 秒、费率逾 5 秒、指数偏差超过 50 bp 及最低订单限制。源时钟相对本地容差 2 秒。
- carry 是假设小时费率不变的持仓期毛收入，cost 是手续费加滑点减按原盘口退出的交易价差收益，net 是两者之差，stress 另扣单边 10 bp，be_h 为静态回本小时。金额单位 USD。没有模拟排队、实际资金费到账、对冲延迟、真实持仓及已实现收益。重复观测不代表独立交易。
- WATCH 为最高正净值候选，NO_EDGE 表示没有满足条件的可用路径，可能包括数据缺失。--current 是固定的假想旧仓，不更新账户。比较新组合净收益与旧仓继续持有的毛费差，假设旧仓现在和到期退出成本相同；超过额外缓冲才标记 SWITCH_REVIEW，否则 HOLD_REVIEW。旧仓无报价时 UNKNOWN_CURRENT。CSV 只含有效条目，终端汇总缺失和拒绝次数。

## 多标的共享账户回放

仅本地读取压缩行情，不连接交易所。支持一个 .jsonl.gz 文件或按 part-*.jsonl.gz 命名的目录，输出目录必须尚不存在。建议按时长分别运行，并保留同一批输入用于对比。

    python -m unittest test_rotation test_portfolio
    python portfolio.py tokyo01 paper24 --hours 24 --usd 100 --delay-ms 200
    python portfolio.py tokyo01 paper48 --hours 48 --slip 2 --light-fee 0 --buffer 3

- 单个 10,000 USD 模拟账户，同一时刻只选一组。每秒按预计净收益选正费差、正净值组合。单笔目标 100 USD，上限 200。Bulk 在买一或卖一加入队尾，挂撤延迟各 100 ms。只使用方向匹配的 Bulk 增量成交，同价先消耗在前数量，穿价按可见成交量保守处理。没有可验证的成交则不计收益。
- Lighter 按数量精度向下取整并检查金额和最小数量，等待 200 ms 后用最新十档 VWAP 对冲。含滑点不利变化超过 3 bp 记为失败，保留真实模拟敞口。剩余单边仓位出现 1 秒后撤掉剩余挂单，未对冲部分继续尝试对冲，不能满足最小量时不虚构平仓或开新仓。
- 费差反转、持有到期或新路线净收益超过原仓预期毛费差加缓冲时发出双吃单退出请求。模拟两腿同时成功或同时失败，不含平仓单腿风险。退出后冷却 1 秒，重新筛选。小仓低于交易所最低金额时可能无法退出。已平仓累计净亏损达到 20 USD 后不再开仓。
- 跨文件保留持仓和账本，重置挂单及待执行动作。按 UTC 整点前已知最新小时费率与标记价估算两边资金费，未经账户结算核验。缺失整点计数 missing_rates 并禁止后续新开仓。假设合约等量，未验证跨所指数复制、清算、保证金和账户级费率。
- summary.json 汇总期末仓位、风险与执行统计；equity.csv 按秒以中价估值，行情缺失时留空；events.jsonl 为订单、成交、资金费及异常明细。结束时不会强平。没有真实成交的短样本无法验证策略收益。

## 六市场多仓面板

Python 3.12，在本目录运行。模拟器不访问账户，不发实盘订单。先安装 requirements.txt。首条命令使用打包的真实行情，第二条仅连接公开行情并同时录制。请为每次运行选择新的输出目录。

    python pool.py --input six.jsonl.gz demo
    python pool.py --live live01 --seconds 300
    python pool.py --input live01 replay48 --hours 48 --slots 3 --usd 100
    python -m unittest test_pool test_rotation test_portfolio

打开输出目录的 monitor.html。实时采集期间文件约每 5 秒更新，完成后固定为回放快照。保留最后 900 次扫描用于绘图。equity.csv 保存每秒账户记录，markets.csv 保存每秒逐标的候选和持仓，events.jsonl 保存订单和成交事件。输入目录按 part-*.jsonl.gz 排序，不能混用重叠时段。

默认市场 ANT、US500、CRCL、META、BTC、ETH。--symbols 可自定义实时列表。方向按 Bulk 展示，负净收益仍显示供观察。所有策略共用一份 10,000 USD 权益，计入各标的模拟损益。--cap 1000 限制按目标金额预留的单边额度；--slots 3 限制同时占用的组数，每个标的最多一组；--risk 200 限制挂单可能带来的单边风险，已有未对冲仓位时暂停新增组。默认单笔 100，允许先挂两组，已配对后再挂第三组。预留额度按目标金额计算，不保证实际价格变动后的敞口上限。累计已平仓损益达到 -20 USD 或缺失资金费整点记录后停止新增，继续处理已有仓位。

满仓时比较未持有的最佳候选与持有组合中小时收益较低的一组，覆盖换仓缓冲才请求退出，旧仓退出后重新排序。跨文件保留已成交仓位，丢弃旧队列。资金费和成本沿用上文假设。没有模拟保证金隔离、强平、账户实际费率、双边退出时单腿失败。基础市场接口通过检查不代表两地指数和结算规则完全匹配。面板收益只是静态情景；没有成交时账户收益为零。

## Phase 3 离线研究报告

在 carry-mm 目录执行，假定 $out 为 pool.py 的输出目录。只读输入，每次指定全新的报告目录。无需交易密钥，不启动行情连接。

录制中可复制已刷新的 equity.csv，在本地生成快照。程序只读启动时文件长度内以换行结束的完整行。原程序约每五次扫描刷新，快照可能略滞后。

    python report.py --snapshot "$out/equity.csv" "$out-snapshot-01"

录制正常结束后使用关闭的压缩文件或按顺序包含 part-*.jsonl.gz 的目录。默认一次读取，对比 12、24、48 小时。多段间按 Pool 规则保留持仓并清除挂单，不要混用独立实验。时间倒退、文件损坏或没有扫描时中止。情景运行时间取决于事件量和情景数。

    python report.py --input "$out" "$out-research"
    python report.py --input "$out" "$out-stress" --hours 24 --delay-ms 500 --slip 2 --light-fee 1 --usd 100 --slots 3

- report.md 为中文摘要，summary.json 和 scenarios.csv 含扫描区间、均值与期末值。快照只生成这三项，不读取正在压缩的文件。回放使用指定模拟参数，原始行情没有记录运行时策略参数。对账时应保持参数一致。
- 扫描间隔超过 2 秒计一次异常，不推定整段丢包。feeds.csv 按场所统计显式断线与事件数。markets.csv 的 quoted 是有候选的扫描数，positive_net 仅表示最佳静态净值为正。报价检查异常可能出现在部分方向已有报价之后。
- 每次提交只要至少一次成交，就计一张有成交订单。fill_pct 分母为提交次数，包含到期末仍在排队的订单。wins 只计已平仓且净损益大于零的组合。mean_reserved_pct 按扫描平均单边预留额度除以 10,000，不代表实际保证金使用率。
- 截至最后一次扫描，net = closed + open_pnl。分标的 net = gross_price + funding - fees - extra_slip。gross_price 含未平仓中间价估值及盘口深度影响，extra_slip 仅还原模型额外滑点。未模拟实际资金费入账或未平仓的未来退出费用。缺失估值不补零。
- 1、5、30、60 秒变化取目标时点后第一帧扫描的 Bulk 最新中间价，要求盘口在目标时点及以后收到，扫描延误不超过 1.5 秒，断线和跨段未完成观测丢弃。按模拟买卖方向计算相对成交价的变化，用成交名义金额加权。n 为有效成交笔数。此指标不含对冲腿，不能直接当作组合收益。

## Phase 3.2 配对压力测试

在 carry-mm 目录中对已正常关闭的 pool 录制目录或单个压缩行情文件运行。输出目录必须尚不存在。同一份行情只解压一次，各情景分别重放、独立记账。每个文件每 600 次扫描打印进度。完整网格需要更多计算时间，先用默认模式检查样本是否有成交。

    python stress.py --input "$out" "$out-stress-main"
    python stress.py --input "$out" "$out-stress-grid" --grid
    python stress.py --input "$out" "$out-stress-custom" --delays 50 100 500 --slips 0.5 2 --sizes 75 150 --hours 12 --slots 2 --buffer 5 --light-fee 1

- 基准 P000 固定为 200 ms、每笔吃单 1 bp、单边目标 100 USD。各轴自动保留基准水平并去重。默认逐项替换延迟为 500/1000 ms、滑点为 2/3 bp、金额为 50/200 USD。共 7 组，每组比较两个策略。--grid 使用三轴笛卡尔积，默认 27 组共 54 个情景。--hours、--slots、--buffer 和 --light-fee 是当次所有组的共同配置，默认 24 小时、3 组仓位、3 bp 换仓缓冲及 0 bp Lighter 吃单费。
- rotate 沿用当前 Pool。fixed 仅禁止主动轮动退出，保留相同的入场排序、撤单、到期、费差反转、平仓后的再次入场及风控。轮动次数按完成的轮动原因平仓计数，后续新仓未必成交。没有轮动退出时不能据此判定两种策略等效。
- 延迟同时作用于对冲和双腿退出，Maker 激活和撤单仍为 100 ms。滑点既影响报价筛选，又影响实际模拟吃单价。沿用原模型 3 bp 对冲不利变化检查，滑点设置过高可能使对冲受阻。订单目标按数量步长向下取整，可能低于交易所门槛。200 USD 风险预算保持不变，扩大单笔也会限制同时挂单数。
- 首先看 stress.md 与 pairs.csv。rotation_delta_* 为同参数动态减固定。scenarios.csv 的 delta_* 为同模式相对 P000 的变化，成交率差单位为百分点，回撤按正数表示损失幅度。净损益含期末持仓估值，缺估值的净差留空。对缺资金费、有裸敞口、缺估值或无平仓的情景须单独复核，不按净值自动选优。
- report.md、markets.csv、feeds.csv、summary.json 保留 Phase 3 统计。逐市场拒绝原因在 markets.csv 的 quote_errors。压力测试不会改写原始录制或在线策略。

## Phase 3.3 离线可视化研究面板

新版 stress.py 在压力测试输出目录自动生成 dashboard.html 和 traces.json。浏览器直接打开输出目录中的 dashboard.html，数据已内嵌，可以单独复制到其他设备。carry-mm 目录同名文件为模板。此面板展示已结束的压力测试，实时录制继续使用 monitor.html。

    python stress.py --input "$out" "$out-grid33" --grid
    python dashboard.py "$out-grid33" --output "$out-grid33/review.html"

第二条命令适用于已有压力测试目录，使用 summary.json 和可选的 traces.json，不覆盖已有文件。旧版结果没有保存曲线时只显示汇总和参数比较，需要从行情重新回放才能生成时间序列。

- 顶部切换参数和策略。热力图先选金额，再点击延迟与滑点的交叉格。未测组合没有按钮。无成交时默认展示有效报价次数，避免将零交易解释为盈亏平衡。
- 账户曲线同时显示动态和固定两组，时间为香港时间。当前回撤为截至该扫描的历史权益高点减当时权益。单边预留比例按预留额度除以 10,000 USD 计算。曲线按扫描分段保留首尾、权益极值、回撤峰值、预留峰值、裸敞口峰值和缺估值代表点。悬停时显示各组最近保留点，不适合逐笔核算。逐情景汇总仍来自全量扫描。
- 延迟与滑点图固定其余参数。盈亏平衡只标出所选策略实际测试到的零值或相邻变号区间，要求有已平仓记录、期末无仓且无缺失估值或费率。参数会改变成交路径，不能将区间内任意值视作已经验证。
- 下方按净损益排序，展开行情质量查看断线、报价拒绝及成交后变化。报价次数是各标的扫描数之和，不能作为独立交易数量。

## Phase 4.1 资金费持续性预测

在 carry-mm 目录对已经关闭的 Bulk + Lighter 标准录制做双账户离线回放。独立于实时录制和压力测试。输入为单个压缩文件或含 part-*.jsonl.gz 的目录，输出使用新目录。

    python funding_model.py --input "$out" "$out-funding41"
    python funding_model.py --input "$out" "$out-funding41-12h" --hours 12 --window 48 --minimum 6 --usd 100 --delay-ms 200 --slip 1 --light-fee 0 --slots 3

### 预测与交易

- fixed_rate 保留原来将当前费差外推至整个持仓期的模型。decay 改变预期资金费、净收益和换仓判断，保留现有入场方向、费差反转与到期退出规则。账本仍以整点实时观测估算资金费，绝不将预测值记作已收到的现金。
- 每个 UTC 整点只使用跨过该整点的事件到来前已接收的最新双边费率。接收年龄不超过 5 秒，源时间相对整点允许提前 2 秒或滞后 7 秒，指数偏离不能超过 50 bp。缺数据的整点作废，不用后来的数据回填。合约标识发生变化会停止回放。
- x 为做空一个单位 Bulk、做多等量 Lighter 的小时资金费代理值，等于 Bulk 标记价乘费率减 Lighter 标记价乘费率。使用录制内已归一化的小时费率，沿用等量合约假设。估算值未经账户到账验证。
- 最近 48 小时最多有 48 对连续整点值 (x,y)。仅用相邻有效对，系数 rho 为 sum(x*y)/sum(x*x) 限制在 [0,1] 内的值。最少 6 对且分母非零才启用，其他情况回退固定费率。默认最早需要 7 个有效整点。只建模延续和向零衰减，不能表达反向或持续增长。半衰期为 log(0.5)/log(rho)，系数为 0 时记为 0，系数为 1 时无有限半衰期。
- 当前报价距下一整点还有 d 小时，持有 H 个整小时的预测毛收入为当前方向每小时收入乘以 rho^(d+j) 的总和，j 取 0 至 H-1。回本时间按各次预计整点资金费累计首次覆盖全程估计成本计算。成本非正时为 0，衰减组在持仓期内无法覆盖时留空。
- 稳定性分数为 100 × (1 − sum(|x−y|)/sum(|x|+|y|))。历史反转率统计非零起点中下一小时严格异号的比例。下一小时反转概率只统计与最近整点同号的起点，按 (反转数+1)/(样本数+2) 平滑。没有同向样本时不估计。仅供诊断，不参与交易。小样本概率不能视为已校准。

### 结果解读

- funding.md 为主报告，models.csv 为最近整点模型和最后扫描可用的正费差方向。eligible 是有效报价扫描数，applied 为启用预测次数，fallback 为沿用基准次数。report.md、scenarios.csv、markets.csv 与 feeds.csv 提供模拟账户明细。
- predictions.csv 从模型准备好后的每个整点冻结预测，origin 和 due 为 Unix 秒。默认验证未来 1、6、12、24 小时的累计费差，最后一个周期跟随 --hours，重复周期合并。按预测起点的 Bulk 标记价折算 bp。scored 表示已验证，pending 表示未到期，gap 表示期间缺失整点。不会用后来估计的系数回填早期预测。
- accuracy.csv 对相同的完整窗口比较累计费差平均绝对误差。improvement_bp 为固定误差减衰减误差，正值表示预测改善。Brier 分数为下一小时预测反转概率与实际反转指标之差的平方均值。24 小时预测最早在第 31 个连续有效整点得到第一条验证记录。相邻预测窗口重叠，不能当作独立交易。误差改善与模拟净损益改善需分别评估。

## US500 跨段持仓与下单前风险检查

continuous.py 用于 long_record.py 产生的 Bulk + Derive 单标的 part-*.jsonl 或 part-*.jsonl.gz 文件。输入按文件名排序，使用每段 spec 的墙钟时间对齐段内单调时钟。只对同一录制任务的顺序分段使用。输出目录必须不存在。

    python continuous.py recording continuous24 --hours 24
    python continuous.py recording compare24 --hours 24 --compare

- 默认仅运行 guard_A、guard_B、guard_C。--limit 只能设置为大于 0 且不超过 200 USD。按固定 0.1 单位、两侧开平仓方向的最高成交均价再加 1 bp 估算单腿风险。即使双吃单模拟也按可能单腿失败检查。此门槛不能保证成交后的持仓市值上限。--compare 额外运行不做该项事前检查的历史对照组，仅供离线诊断。原 finish.py 仍按独立分段工作。
- 跨段保留已成交数量、现金、手续费、首次配对时刻和累计回撤，清除盘口、排队、挂单和在途请求。假设断线期间没有额外成交。已配对仓位等待新行情后仍可退出。未完成建仓的残仓保留并冻结该方案，不模拟补单或强平。分段倒序、重叠、关键合约参数变化会停止回放。
- summary.json 记录各段间隔、累计账本和成交明细。budget_blocked_events 是受阻行情事件数，不是独立订单数。缺失 Derive 计费时间或 Bulk 整点时 funding_complete 为 false，已有损益只包含可观测部分，不能当作完整收益。equity.csv 中持仓无法估值时留空。gap_s 表示分段之间的时间差，不包括录制末尾之后的时间。

## 带磁盘保护的六标的模拟录制

    python guarded_pool.py pool48 --seconds 172800 --reserve-mib 2304

沿用 pool.py 的公开行情模拟默认参数，启动采集前和后续扫描时约每五秒检查一次输出卷。低于预留空间时以错误状态结束新任务，保留已写文件，不清理旧数据。原始 pool.py 入口保持原行为。

## Phase 4 完整离线对照

在 carry-mm 目录运行。输入为已关闭的 Bulk + Lighter 多标的 pool 录制目录或单个 part-*.jsonl.gz，不接受旧版 US500 双所五字段录制。输出目录必须不存在。只订阅过的标的才有数据。无账户访问，不发送订单。

    python phase4.py --input "$out" "$out-phase4"
    python phase4.py --input "$out" "$out-phase4-48h" --hours 48 --minimum 20 --min-fill 0.05 --max-adverse 0.65 --cluster-cap 200 --drawdown 20

使用同一份行情，按事件先后顺序运行五个独立的 10,000 USD 模拟账户。fixed_rate 为固定费率，decay 增加 Phase 4.1 衰减，maker 再加成交质量检查，sizing 再加动态金额，risk 最后增加组合检查。比较相邻组可以观察增加一项规则后的整体变化，持仓路径可能不同。所有新增门槛都是待验证的研究默认值。

### Phase 4.2 Maker 成交和逆向选择

- 对基准组可报价的标的，每隔至少五秒在 Bulk 最优买卖价各做一次独立的模拟排队，不要求存在正收益。100 ms 后以此前最后收到的深度确定排队量。统计提交后五秒内是否至少成交一次。拒单计为未成交，穿价视为前方队列耗尽，重复成交消息在五秒内去重。队列不因撤单而主动减少。此标签针对固定五秒的探测单，实际策略可能提前撤单。
- 首次模拟成交五秒后，取 1.5 秒容差内第一份通过时间检查的 Bulk 中间价。买入后低于成交价、卖出后高于成交价计为逆向。断线或跨文件丢弃未确定的观测。成交概率与条件逆向概率分开估计，模拟探测不写入交易账本。
- 按标的、买卖方向、同侧一档数量是否至少等于对侧、过去五秒对手主动成交量是否覆盖同侧一档分组。两种标签各按标的滚动保留最近 500 个已知结果。组内至少 20 个样本才用 (正例+1)/(数量+2) 预测。提交时冻结预测，结果可见后才更新。Brier 对比同一批可评分样本上的标的总体平滑概率，越小越好。仅筛选新机会，成交概率低于 5% 或逆向概率高于 65% 时过滤。缺样本的检查跳过，另一项已可用的检查仍执行。

### Phase 4.3 动态订单金额

- 从 100 USD 有效正收益候选出发。净收益低于单边名义金额 2 bp 或逆向概率超过 50% 时目标为 75 USD。净收益至少 5 bp、成交概率至少 20%、逆向概率不超过 40% 才考虑 150 USD。其余以 100 USD 为目标。
- 限制金额不超过对冲和双边退出三处最优档名义深度最小值的四分之一，逐档下调，75 USD 仍不满足就跳过。按实际数量精度、最小下单量和深度重新报价。提高金额没有改善预计净收益时退回 100 USD。已有挂单和持仓维持原目标，直到该组结束。预留按每组目标金额计，不是实际占用保证金。

### Phase 4.4 组合风控

- 每分钟首次扫描记录可报价标的的 Bulk/Lighter 中间价比值偏离（bp）。使用最近 60 分钟中双方都有连续观测的分钟变化计算 Pearson 相关系数。最少 15 对且最近一分钟有效，常数序列或缺失按未知处理。
- 新开仓和轮动候选加入前，逐个检查该标的及与其绝对相关系数至少 0.8 或未知的邻居，合计目标不超过 200 USD。单边总目标不超过 300 USD，最多三组。相关性改变不会强制平掉旧仓。原 200 USD 未成交订单预算、资金费缺失和已平仓亏损限制继续生效。有效权益从最高点回撤达 20 USD 时永久停止该次回放新增仓位，继续处理原有对冲和退出。限额不能保证行情跳变时的实际敞口上限。

### 输出与判断

先看 phase4.md 和 scenarios.csv，再看 markets.csv、maker.csv、buckets.csv 和 basis.csv。后两项分别是期末分组概率和相关性快照。summary.json、report.md 保留共享账户诊断，funding/funding.md 提供资金费预测误差。筛选后被排除的报价在策略组中不计为可用候选，行情质量以基准组为准。样本不足、缺整点、未平仓、未评分时不据此推算年化或决定实盘资金。
