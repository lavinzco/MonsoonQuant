# MonsoonQuant — 多语言 Crypto / RWA 高频做市与跨所套利系统

MonsoonQuant 是面向 Crypto / RWA 永续合约的高频做市与跨所统计套利仓库，遵循 **0→1 极简验证 → 1→100 工程沉淀** 的实战纪律（见 [.agents/skills/monsoonquant-hft-playbook/SKILL.md](.agents/skills/monsoonquant-hft-playbook/SKILL.md)），并采用**四语言职责分离架构**：

```text
┌──────────────────────────────────────────────────────────────────────────────┐
│  [Go] go-marketdata                                                          │
│  • 连接交易所公开/私有流，维护定点精度安全的本地 L2 订单簿（断层自愈/静默重订）│
│  • 通过 Unix Domain Socket (NDJSON, 0600) 微秒级广播归一化行情与私有事件      │
└────────────────────────────────────┬─────────────────────────────────────────┘
                                     │ UDS (/tmp/fhft_qfex_md.sock, peer UID 校验)
                                     ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│  [Rust] qfex-rwa-mm                                                          │
│  • 策略计算、独立硬风控（真滚动 1h/24h 峰值止损 / 断流熔断 / 主网端点双开关） │
│  • 低延迟执行网关、订单状态机持久化（SQLite WAL + JSONL 双写）与确定性回放    │
└────────────────────────────────────┬─────────────────────────────────────────┘
                                     │ SQLite WAL + JSONL / Events
                                     ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│  [Python] py-analytics / risex-arcus-open / carry-mm                         │
│  • 历史与实盘数据 ETL、实验假设检验、自动化复盘日报（Markdown / HTML / CSV） │
│  • 0→1 阶段极简小资金实盘原型（如 risex↔arcus 美股开盘双腿 IOC 基差回归）    │
└────────────────────────────────────┬─────────────────────────────────────────┘
                                     │ 结构化状态 / 成交与 Markout 证据
                                     ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│  [React + TypeScript] 控制台（观测层）                                       │
│  • 可视化展示运行态、行情鲜活度、风控水位与逐笔成交/Markout 证据（不直连下单）│
└──────────────────────────────────────────────────────────────────────────────┘
```

---

## 一、模块与功能说明

### 1. 实盘主线与 0→1 实盘原型

| 目录 / 模块 | 语言 | 状态 | 核心功能 |
| :--- | :--- | :--- | :--- |
| `go-marketdata/` | Go 1.25 | **实盘主线** | 接入 QFEX MDS WS + Lighter 快锚 WS；维护定点 L2 订单簿与分段常数 150ms 跳价指标；原子化快照+订阅广播至 UDS，支持离线 `sim` 仿真源与压缩录像。 |
| `qfex-rwa-mm/` | Rust | **实盘主线** | QFEX 美股/贵金属永续 **0 bps ALO 被动做市**（`NBIS-USD / AMD-USD / SILVER-USD`）：Lighter 跳价撤单、基差偏离防御、美东 RTH 门控（含休市 fail-closed）、滚动 1h/24h 峰值硬止损、SQLite WAL + JSONL 持久化与 `--paper` 本地撮合回放。 |
| `risex-arcus-open/` | Python 3.10+ | **0→1 实盘原型** | **Tier S `risex ↔ arcus` 美股开盘基差回归双腿 IOC Taking**（8 标的：`AAPL / CRCL / META / MSFT / MSTR / MU / NVDA / TSLA`）：自动适配美东冬/夏令时（`09:30–09:35 ET`）、6h 因果中位基差锚、点差净边际滤网（`>= 20 bp`）、双腿并发 IOC、孤儿腿/残余仓位自动重试与 `RECONCILE_REQUIRED` 保护、逐腿 RTT/滑点/PnL JSONL 遥测。 |
| `py-analytics/` | Python 3.9+ | **实盘复盘主线** | 统一加载 SQLite + JSONL（幂等去重、多日按 UTC 日拆分 `daily_summary.csv`）；输出标准 CSV 表（`orders / fills / markouts / risk_events / equity_curve / daily_summary`）、分标的/美东时段/委托年龄 Markout 复盘与 Markdown + 交互式 HTML 日报。 |
| `console-api/` | Python 3.10+ | **观测与告警服务** | 只读 SQLite WAL + JSONL 增量监听（零阻塞热路径）：双频道 Discord Webhook 推送开关单与分级警报（去重冷却 + 防 429 限流），同时向前端提供 REST + SSE 实时流并托管静态控制台。 |
| `web-console/` | React 18 + TS | **实盘控制台** | Vite + Recharts 暗色监控台：实时运行态与滚动 1h/24h 止损水位、SSE 实时开关单证据流、Opening vs Reducing Markout 证伪图表、告警与 Discord 推送审计（含一键测试按钮）。 |

### 2. 研究套件、配置与历史归档

| 目录 / 文件 | 说明 |
| :--- | :--- |
| `config/qfex_300u.toml` | Go / Rust / Python 共享的 QFEX 300u 实盘主线配置。 |
| `proto/market_feed.schema.json` | Go → Rust 跨语言 UDS 行情流 JSON Schema 契约。 |
| `carry-mm/` | `US500 / META` 等跨所资金费套利公开行情扫描、队列与持仓回放套件（**目前仅公开行情模拟，不含签名下单**）。 |
| `scripts/run_qfex_e2e_demo.sh` | 一键端到端仿真验证脚本（Go `sim` → Rust `--paper` → Python 复盘报告）。 |
| `.agents/skills/monsoonquant-hft-playbook/` | 本仓库四语言架构边界与 HFT 研究/执行 Playbook Skill。 |
| `bulk-us500-mm/`、`arcus-rwa-mm/`、`paper-sim/`、`crates/` | **历史已证伪/废弃归档**（详见各目录 `DEPRECATED.md`，严禁重启单所无返佣被动做市，仅保留作协议与签名参考）。 |

---

## 二、构建与全量自检

在仓库根目录执行：

```bash
# 1. Go 行情网关：测试与构建
(cd go-marketdata && go test -mod=vendor ./... && go build -mod=vendor -o bin/md-gateway ./cmd/md-gateway)

# 2. Rust QFEX 实盘引擎：测试与 Release 构建
cargo test --manifest-path qfex-rwa-mm/Cargo.toml
cargo build --release --manifest-path qfex-rwa-mm/Cargo.toml

# 3. Python 复盘套件：单测与内置自检
PYTHONPATH=py-analytics python3 -m unittest discover -s py-analytics/tests -v
PYTHONPATH=py-analytics python3 -m qfex_analytics.cli self-test

# 4. Python risex-arcus-open 实盘原型：安装依赖与 14 项单测
cd risex-arcus-open
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python -m unittest discover -s tests -v
deactivate
cd ..
```

---

## 三、启动说明

### 方式 1：本地零私钥全链路仿真（Go → Rust Paper → Python 报告）

```bash
make e2e-sim SIM_SECS=15
```

运行完成后自动产出：
- SQLite 数据库：`data/qfex_demo/qfex_trading_paper.db`
- 标准化数据表：`reports/demo/organized/{orders,fills,markouts,risk_events,equity_curve,daily_summary}.csv`
- 复盘报告：`reports/demo/report.md` 与 `reports/demo/report.html`

---

### 方式 2：AWS 东京实盘部署（`tmux` 统一启动全部实盘进程）

> **前提约定**：
> 1. 所有进程使用**同一个 Linux 用户**并在**仓库根目录**启动（满足 UDS 同 UID 安全校验，并保持 `data/qfex/` 止损检查点路径一致）。
> 2. 提前配置好两份本地凭证（严禁提交至 git）：
>    - `~/.qfex.env`（`chmod 600`）：写入 `export QFEX_API_KEY=...` 与 `export QFEX_API_SECRET=...`；
>    - `risex-arcus-open/.env`（从 `risex-arcus-open/.env.example` 复制）：填入 `ARCUS_*` 与 `RISEX_*` 凭证。

#### 1) 启动进程组 A：QFEX 0 bps ALO 做市（Go 网关 → Rust 引擎）

```bash
cd ~/MonsoonQuant
mkdir -p data/qfex

# 窗口 1：先启动 Go 行情网关（监听 /tmp/fhft_qfex_md.sock，权限 0600）
tmux new -d -s qfex-md \
  'cd ~/MonsoonQuant && ./go-marketdata/bin/md-gateway -config config/qfex_300u.toml -mode live 2>&1 | tee -a data/qfex/md_gateway.log'

# 等待 3 秒确认 UDS 就绪且上游行情连上
sleep 3 && ls -la /tmp/fhft_qfex_md.sock && tail -n 15 data/qfex/md_gateway.log

# 窗口 2：启动 Rust QFEX 主网引擎（必须显式双开关 --env mainnet --confirm-mainnet）
tmux new -d -s qfex-mm \
  'cd ~/MonsoonQuant && source ~/.qfex.env && ./qfex-rwa-mm/target/release/qfex-rwa-mm --env mainnet --confirm-mainnet --live --config config/qfex_300u.toml 2>&1 | tee -a data/qfex/qfex_mm.log'
```

#### 2) 启动进程组 B：`risex ↔ arcus` 美股开盘基差回归（0→1 小资金实盘）

建议在美股开盘（`09:30 ET` = 冬令时 `22:30 CST` / 夏令时 `21:30 CST`）前 **30–60 分钟** 先做连通性与 RTT 测压，最晚**开盘前 15 分钟**挂机预热基差锚：

```bash
# 第一步：开盘前连通性、余额/持仓及远价挂撤 RTT 测压（买一价 -5% post-only，0 成交风险）
cd ~/MonsoonQuant/risex-arcus-open
source .venv/bin/activate
python smoke_test.py --notional 60
python smoke_test.py --notional 60 --live-tiny-test --test-symbol NVDA
deactivate

# 第二步：启动实盘（单腿 $60、单场最多 6 笔、默认自动按美东 09:30-09:35 ET 开窗）
mkdir -p runs/live_$(date -u +%Y%m%d)
tmux new -d -s risex-open \
  "cd ~/MonsoonQuant/risex-arcus-open && source .venv/bin/activate && python run_open.py --live --notional 60 --max-slippage-bps 15 --max-trades 6 --out-dir runs/live_$(date -u +%Y%m%d) 2>&1 | tee -a runs/live_$(date -u +%Y%m%d)/console.log"
```

#### 3) 启动进程组 C：React 控制台 + Discord Webhook 推送守护进程（1 个进程同时托管前端与推送）

```bash
# 一次性编译前端静态包（输出到 web-console/dist，由 console-api 直接托管）
(cd ~/MonsoonQuant/web-console && npm install && npm run build)

# 配置双频道 Discord Webhook 并启动 console-api（仅绑定 127.0.0.1:8787）
cd ~/MonsoonQuant/console-api
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp -n .env.example .env   # 填入 DISCORD_TRADES_WEBHOOK_URL 与 DISCORD_ALERTS_WEBHOOK_URL
deactivate

tmux new -d -s mq-console \
  'cd ~/MonsoonQuant/console-api && source .venv/bin/activate && python server.py 2>&1 | tee -a console.log'

# 本地电脑通过 SSH 隧道打开控制台（不暴露公网端口）：
# ssh -L 8787:127.0.0.1:8787 <your-aws-tokyo-host>
# 浏览器访问 http://127.0.0.1:8787
```

---

### 方式 3：日常巡检、优雅停机与盘后复盘

```bash
# 查看运行中的会话
tmux ls

# 进入实时日志（退出查看请按 Ctrl+B 然后按 D，切勿按 Ctrl+C）
tmux attach -t qfex-md
tmux attach -t qfex-mm
tmux attach -t risex-open

# 优雅停机（触发 Rust 自动全撤挂单 / Python 自动平掉 OPEN 仓位并落盘）
tmux send-keys -t qfex-mm C-c
tmux send-keys -t risex-open C-c
tmux send-keys -t qfex-md C-c

# QFEX 盘后复盘报告生成（支持多日库自动按 UTC 日拆分 daily_summary.csv）
cd ~/MonsoonQuant
PYTHONPATH=py-analytics python3 -m qfex_analytics.cli report \
  --db data/qfex/qfex_trading_mainnet.db \
  --ledger data/qfex/ledger_mainnet.jsonl \
  --network mainnet \
  --out-dir reports/$(date -u +%Y%m%d)
```

---

## 四、不可触碰的安全红线

1. **主网写操作强制双开关**：`qfex-rwa-mm` 只要实际解析端点指向主网（含通过 `QFEX_*_URL` 环境变量覆盖）即强制要求 `--confirm-mainnet`；`risex-arcus-open` 默认 `DRY_RUN`，必须显式传入 `--live` 且默认单腿上限 `\$200`。
2. **严禁提交凭据**：任何 API Key、Secret、私钥仅通过未跟踪 `.env` 或系统环境变量注入。
3. **硬止损与未平仓位重启保护**：
   - `qfex-rwa-mm` 采用滚动 1h / 24h 峰值硬止损，触发后在 `stop_loss_<env>.json` 永久锁死（并跨目录扫描防换配置绕过），须人工核对仓位后解锁；
   - `risex-arcus-open` 停机若仍有未平残留会写入 `open_positions.json`，下次 `--live` 启动自动拒绝重复开仓。
4. **行情断流与本地进程隔离**：Go 网关创建的 UDS 严格设为 `0600`，Rust 端强制校验对端进程同 UID；一旦 Go 断线或上游 `feed_status` 离线，Rust 立即清空本地盘口并触发撤单熔断。
