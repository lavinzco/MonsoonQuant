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
