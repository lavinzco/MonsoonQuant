# MonsoonQuant — 跨所永续资金费套利（Funding Arb）与量化交易系统

MonsoonQuant 是面向 Crypto / RWA 永续合约的多语言量化交易与研究仓库，遵循 **0→1 极简验证 → 1→100 工程沉淀** 的实战纪律（详见 [.agents/skills/monsoonquant-hft-playbook/SKILL.md](.agents/skills/monsoonquant-hft-playbook/SKILL.md)），并采用 **Go / Rust / Python / React+TS 四语言职责分离架构**。

## 当前战略定位

| 业务线 | 状态 | 核心场所 / 范围 | 对应目录 |
| :--- | :--- | :--- | :--- |
| **Funding Arb（跨所资金费率套利）** | **当前唯一主线** | **`Lighter` / `Bulk` / `Entropy (entropy_hl)` / `Ondo`** | `go-marketdata/`、`funding-arb-5ex/`、`config/arb5_funding.toml`、`carry-mm/`、`audit/`、`scripts/` |
| **RISEx 跨所基差与盘口观察** | **保持观察** | **`RISEx`**（`risex ↔ arcus` 美股开盘基差回归、WS 私有推送、IOC 探针与回放） | `risex-arcus-open/` |
| **观测与告警控制台** | **辅助基础设施** | 只读状态监控、SSE 实时事件流与双频道 Discord Webhook 推送 | `console-api/`、`web-console/` |
| **QFEX 做市与套利** | **已放弃并归档** | `qfex-rwa-mm`、`py-analytics`、`qfex_300u.toml` 及 QFEX 脚本 | `archive/qfex/` |
| **BULK / Arcus 单所被动做市** | **历史已证伪归档** | `bulk-us500-mm`、`arcus-rwa-mm`、`paper-sim`、`crates/` | `archive/` |

---

## 一、系统架构（Funding Arb 主线）

```text
┌──────────────────────────────────────────────────────────────────────────────┐
│  [Go] go-marketdata (cmd/arb5-gateway)                                       │
│  • 自动发现多所重叠合约，接入 Lighter / Bulk / Entropy(HIP-3) / Ondo 公开流  │
│  • 归一化 L2 订单簿、资金费率与标记价，通过 UDS (0600) 或本地 TCP 广播        │
│  • 支持 --mode sim 确定性离线仿真与 .ndjson.gz 行情录像                      │
└────────────────────────────────────┬─────────────────────────────────────────┘
                                     │ UDS (/tmp/fhft_arb5_md.sock) / proto/arb5_market_feed.schema.json
                                     ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│  [Rust] funding-arb-5ex                                                      │
│  • 跨所资金费净年化扫描、成本回本小时、中价偏离防错配、美股 RWA RTH 门控     │
│  • Maker-Taker / Dual-Taker 执行、小单分批 Maker 加仓、并发双腿 IOC 平仓     │
│  • 逐所保证金风控 (L1/L2/L3)、真滚动 1h/24h 峰值硬止损、SQLite WAL + JSONL   │
│  • 启动/周期账户快照对账、资金费结算核对与 --inspect-accounts 只读核查       │
└────────────────────────────────────┬─────────────────────────────────────────┘
                                     │ SQLite WAL + JSONL / 录像与审计快照
                                     ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│  [Python] carry-mm / risex-arcus-open / scripts / console-api                │
│  • Funding Arb 公开行情录制、多仓队列/滑点压力测试、Phase 4 衰减与组合风控   │
│  • RISEx 观察线原型 (risex-arcus-open) 与只读监控/Discord 告警后端           │
└────────────────────────────────────┬─────────────────────────────────────────┘
                                     │ REST + SSE
                                     ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│  [React + TypeScript] web-console（观测层）                                  │
│  • 暗色实时监控控制台，纯只读展示与告警审计（严禁绕过执行引擎直连下单）      │
└──────────────────────────────────────────────────────────────────────────────┘
```

### Funding Arb 四大核心场所配置现状（`config/arb5_funding.toml`）

| 场所 | 默认启用 | Go 行情与自动发现 (`arb5-gateway`) | Rust 执行器 (`funding-arb-5ex`) | 费率口径（Crypto / RWA，bps） |
| :--- | :---: | :--- | :--- | :--- |
| **Lighter** | **ON** | `arb5_discovery.go` / `arb5_feeds.go` | `src/execution/lighter.rs`（C-ABI `liblighter_signer`） | `0.0 / 0.0`（Standard 0 费率） |
| **Bulk** | **ON** | `arb5_discovery.go` / `arb5_feeds.go` | `src/execution/bulk.rs`（Ed25519 `bulk-keychain`） | `0.0 / 3.5`（Crypto）；`0.0 / 1.5`（RWA） |
| **Entropy (`entropy_hl`)** | **ON** | `arb5_discovery.go` / `arb5_feeds.go`（HIP-3 `io` DEX） | `src/execution/entropy.rs`（EIP-712 Phantom Agent） | `0.3 / 0.9`（Growth Mode） |
| **Ondo** | **ON** | `arb5_discovery.go` / `arb5_feeds.go` | `src/execution/ondo.rs`（HMAC-SHA256） | `2.0 / 5.0` |
| **RISEx** | OFF（保持观察） | 已支持连接，默认关闭 | `src/execution/risex.rs`（EIP-712） | 独立观察线见 `risex-arcus-open/` |
| **Arcus** | OFF | 已支持连接，默认关闭 | `src/execution/arcus.rs` | 仅作历史对照与观察配对腿 |

---

## 二、仓库目录结构

```text
MonsoonQuant/
├── README.md                        # 本文件（战略定位、架构、构建与运维指南）
├── Makefile                         # Go / Rust / Python / Web 统一构建与测试入口
├── .agents/                         # MonsoonQuant 四语言架构与 HFT Playbook Skill
│
├── config/
│   └── arb5_funding.toml            # 【主线】Funding Arb 共享配置（默认启用 Bulk/Lighter/Entropy/Ondo）
├── proto/
│   └── arb5_market_feed.schema.json # 【主线】Go → Rust UDS 归一化行情契约
├── go-marketdata/                   # 【主线】Go 行情网关（cmd/arb5-gateway）
├── funding-arb-5ex/                 # 【主线】Rust Funding Arb 策略、风控、执行与持久化引擎
├── carry-mm/                        # 【主线】Python 公开行情录制、多仓纸面回放、压测与 Phase 4 风控研究
├── audit/                           # 【主线】跨所资金费率审计快照与全所扫描数据 (perp_scan.csv)
├── scripts/                         # 【工具】资金费审计、全所扫描 (perp_scan.py)、Lighter 东京测速探针
│
├── risex-arcus-open/                # 【观察线】RISEx 美股开盘基差回归原型、WS 私有推送、IOC 探针与回放
│
├── console-api/                     # 【观测层】只读 FastAPI + SSE + Discord Webhook 推送守护进程
├── web-console/                     # 【观测层】React 18 + TypeScript 监控控制台
│
└── archive/                         # 【归档】已放弃/已证伪主线（严禁重启，仅作历史参考）
    ├── README.md                    # 归档清单索引
    ├── qfex/                        # 已放弃的 QFEX 做市与套利（qfex-rwa-mm / py-analytics / 配置与脚本）
    ├── bulk-us500-mm/               # 历史 BULK 单所被动做市及 patches/
    ├── arcus-rwa-mm/                # 历史 Arcus RWA 单所被动做市
    ├── paper-sim/                   # 历史 BULK / Arcus 纸面回测
    ├── crates/                      # 早期 BULK shadow / probe / signals Rust workspace
    └── scripts/                     # 历史 BULK / Arcus 复盘脚本
```

---

## 三、构建与单元测试

在仓库根目录执行（也可直接查看 `make help`）：

```bash
# 1. Go 行情网关（arb5-gateway）：测试与构建
(cd go-marketdata && go test -mod=vendor ./... && go build -mod=vendor -o bin/arb5-gateway ./cmd/arb5-gateway)

# 2. Rust Funding Arb 引擎（funding-arb-5ex）：测试与 Release 构建
cargo test --manifest-path funding-arb-5ex/Cargo.toml
cargo build --release --manifest-path funding-arb-5ex/Cargo.toml

# 3. Python Funding Arb 离线回放与资金费审计测试
python3 -m unittest discover -s scripts -p "test_funding_audit.py" -v
(cd carry-mm && python3 -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt && python -m unittest discover -p "test_*.py" -v)

# 4. RISEx 观察线单元测试
(cd risex-arcus-open && python3 -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt && python -m unittest discover -s tests -v)

# 5. 观测台单元测试与前端构建
(cd console-api && python3 -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt && python -m unittest discover -s tests -v)
(cd web-console && npm install && npm run build)
```

---

## 四、运行指南

### 1. Funding Arb：本地零私钥离线仿真（Go `sim` → Rust `paper`）

```bash
# 终端 1：启动 Go 确定性仿真网关（默认监听 /tmp/fhft_arb5_md.sock，Windows 可用 --tcp 127.0.0.1:19500）
./go-marketdata/bin/arb5-gateway --mode sim --uds /tmp/fhft_arb5_md.sock --sim-duration-secs 60

# 终端 2：启动 Rust 纸面模式引擎（默认 --mode paper，不会连接任何交易所写接口）
./funding-arb-5ex/target/release/funding-arb-5ex \
  --config config/arb5_funding.toml \
  --mode paper \
  --env paper \
  --uds /tmp/fhft_arb5_md.sock \
  --duration-secs 45
```

### 2. Funding Arb：主网实盘启动（Linux / `tmux`）

> **前提约定**：
> 1. Go 网关与 Rust 引擎使用**同一个 Linux 用户**并在**仓库根目录**启动（UDS 权限 `0600` 与 `data/arb5/` 账本/止损路径一致）。
> 2. 从 `funding-arb-5ex/.env.example` 复制并配置本地未跟踪凭据文件（`chmod 600`），仅填写当前启用场所（`BULK_*`、`LIGHTER_*`、`ENTROPY_*`、`ONDO_*`）密钥。

```bash
cd ~/MonsoonQuant
mkdir -p data/arb5

# 窗口 1：先启动 Go 多所行情网关
tmux new -d -s arb5-md \
  'cd ~/MonsoonQuant && ./go-marketdata/bin/arb5-gateway --mode live --uds /tmp/fhft_arb5_md.sock 2>&1 | tee -a data/arb5/arb5_gateway.log'

# 确认 UDS 就绪且多所合约发现完成
sleep 5 && ls -la /tmp/fhft_arb5_md.sock && tail -n 20 data/arb5/arb5_gateway.log

# 可选：实盘前先只读核对各交易所当前账户仓位、挂单与保证金（不下任何单）
set -a && source funding-arb-5ex/.env && set +a
./funding-arb-5ex/target/release/funding-arb-5ex \
  --config config/arb5_funding.toml \
  --mode live --env mainnet --confirm-mainnet --inspect-accounts

# 窗口 2：启动 Rust Funding Arb 主网引擎（必须显式双开关 --env mainnet --confirm-mainnet）
tmux new -d -s arb5-engine \
  'cd ~/MonsoonQuant && set -a && source funding-arb-5ex/.env && set +a && ./funding-arb-5ex/target/release/funding-arb-5ex --config config/arb5_funding.toml --mode live --env mainnet --confirm-mainnet 2>&1 | tee -a data/arb5/arb5_engine.log'
```

### 3. Funding Arb：Python 公开行情录制、压测与 Phase 4 离线对照（`carry-mm/`）

> 只读公开行情与本地模拟，无需密钥；详细参数见 [carry-mm/README.md](carry-mm/README.md) 与 [carry-mm/ROTATION.md](carry-mm/ROTATION.md)。

```bash
cd carry-mm && source .venv/bin/activate

# 实时录制 5 分钟 Bulk + Lighter 公开行情并生成 monitor.html
out="$HOME/recordings/pool-$(date -u +%Y%m%dT%H%M%SZ)"
python -u pool.py --live "$out" --seconds 300

# 配对压力测试（生成 stress.md + 内嵌数据 dashboard.html）与 Phase 4 五组对照
python stress.py --input "$out" "$out-stress" --grid
python phase4.py --input "$out" "$out-phase4"
```

其他常用只读工具脚本（`scripts/`）：
- Lighter 东京节点延迟探针：`python3 scripts/probe_lighter_tokyo.py`
- 跨所资金费率离线审计：`python3 scripts/funding_audit.py --root D:/quant/dextool/清洗数据`

### 4. RISEx 观察线（`risex-arcus-open/`）

保持观察状态，详细说明见 [risex-arcus-open/README.md](risex-arcus-open/README.md)：

```bash
cd risex-arcus-open && source .venv/bin/activate
cp -n .env.example .env

# 只读检查盘口、余额、持仓与实时基差
python smoke_test.py --notional 60

# 默认 Dry-run 观察（不发真单）
python run_open.py --notional 60 --out-dir runs/dry_$(date -u +%Y%m%d)
```

### 5. 本地观测台与 Discord 推送（`console-api/` + `web-console/`）

```bash
cd console-api && source .venv/bin/activate
cp -n .env.example .env   # 填入 Discord Webhook URL
python server.py          # 仅绑定 127.0.0.1:8787

# 本地通过 SSH 隧道访问（不暴露公网端口）：
# ssh -L 8787:127.0.0.1:8787 <your-host>  ->  http://127.0.0.1:8787
```

---

## 五、不可触碰的安全红线

1. **主网写操作强制双开关**：`funding-arb-5ex` 在 `--mode live` 且任一启用场所指向主网端点时，强制要求同时传入 `--env mainnet --confirm-mainnet`；`risex-arcus-open` 默认 `DRY_RUN`。
2. **严禁提交凭据**：任何私钥、API Key/Secret、Discord Webhook URL 仅通过未跟踪 `.env` 或系统环境变量注入。
3. **止损锁死与保证金分级保护**：`funding-arb-5ex` 的真滚动 1h / 24h 峰值硬止损持久化至 `data/arb5/stop_loss_*.json`，触发后跨重启永久锁死；逐所保证金保护（L1 限开 / L2 自动降杠杆 / L3 紧急平仓停机）与开仓前双边可用保证金闸门默认开启。
4. **合约规格与资金费口径实测**：新增场所或标的上线实盘前，必须核验最小下单量、步长、价格有效数字、计价币种与真实资金费结算流水；历史已证伪的单所无返佣被动做市（`archive/`）严禁重启。
