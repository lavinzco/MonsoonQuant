# fHFT — QFEX 高频纯被动做市系统（Go + Rust + Python 三语言重构版）

本仓库以 **QFEX 美股永续（0 bps Maker / ALO）** 为唯一开发与实盘主线，采用 **Go + Rust + Python** 三语言职责分离架构：

```text
┌────────────────────────────────────────────────────────────────────────────┐
│  [Go] go-marketdata                                                        │
│  • 接入 QFEX MDS WS (2 Hz level2) + Lighter 快锚 WS (orderBookDetails+WS)  │
│  • 维护定点精度安全 L2 订单簿、begin_nonce 断层自愈、单频道静默重订        │
│  • 通过 Unix Domain Socket (NDJSON) 微秒级广播归一化行情 + 可选 gzip 录像  │
└──────────────────────────────────┬─────────────────────────────────────────┘
                                   │ UDS (/tmp/fhft_qfex_md.sock)
                                   ▼
┌────────────────────────────────────────────────────────────────────────────┐
│  [Rust] qfex-rwa-mm                                                        │
│  • UDS 行情订阅客户端（断流自动清盘撤单）+ 保留直连 WS 回退                │
│  • 纯函数严格 0 bps ALO 策略引擎（Lighter 跳价撤单 / 基差防御 / RTH 门控） │
│  • 独立风控模块（StopLossGuard 1h/24h 原子持久化止损 / 仓位漂移 / 组合敞口）│
│  • 执行网关（QFEX Trade WS + 本地 --paper 撮合）& SQLite WAL + JSONL 双写  │
└──────────────────────────────────┬─────────────────────────────────────────┘
                                   │ SQLite WAL (qfex_trading.db) + JSONL
                                   ▼
┌────────────────────────────────────────────────────────────────────────────┐
│  [Python] py-analytics                                                     │
│  • 统一加载 SQLite + JSONL（按 session_id 隔离、trade_id 幂等去重）        │
│  • 数据整理 ETL：标准化输出 orders/fills/markouts/equity_curve/daily CSV   │
│  • 多维复盘：分标的 / 美东 6 时段 / 持仓动作 / 委托年龄 Markout & 风控审计 │
│  • 自动生成 Markdown 复盘日报 + 零依赖自包含交互式 HTML 可视化报告         │
└────────────────────────────────────────────────────────────────────────────┘
```

## 一、目录结构与历史主线归档说明

| 目录 | 语言 | 状态 | 说明 |
| :--- | :--- | :--- | :--- |
| `go-marketdata/` | Go 1.25 | **主线** | QFEX MDS + Lighter 行情源连接、L2 订单簿维护、UDS 多订阅者广播网关（含 `sim` 仿真源） |
| `qfex-rwa-mm/` | Rust | **主线** | 策略执行、独立风控 (`src/risk/`)、SQLite WAL 持久化 (`src/storage/`)、Trade WS 与 `--paper` 模式 |
| `py-analytics/` | Python 3.9+ | **主线** | 数据整理 (`organizer.py`)、深度复盘 (`review.py`)、Markdown & HTML 报告生成 (`report.py`) |
| `config/qfex_300u.toml` | TOML | **主线** | Go / Rust / Python 共享的统一主线配置（NBIS-USD / AMD-USD / SILVER-USD） |
| `proto/market_feed.schema.json` | JSON Schema | **主线** | Go → Rust 跨语言行情流 IPC 契约定义 |
| `scripts/run_qfex_e2e_demo.sh` | Bash | **主线** | 一键运行 Go 仿真行情 → Rust Paper 引擎 → Python 复盘报告全链路验证 |
| `bulk-us500-mm/` | Rust | **已废弃（保留代码）** | 原 BULK US500 主线，见 [bulk-us500-mm/DEPRECATED.md](bulk-us500-mm/DEPRECATED.md) |
| `arcus-rwa-mm/` | Rust | **已废弃（保留代码）** | 原 Arcus RWA 主线，见 [arcus-rwa-mm/DEPRECATED.md](arcus-rwa-mm/DEPRECATED.md) |
| `paper-sim/`, `crates/bulk-*` | Rust/Py | **已废弃（保留代码）** | 原 BULK/Arcus 回测与探针代码，归档保留 |

## 二、快速构建与测试

```bash
# 1. Go 行情网关：单测与构建
cd go-marketdata && go test -mod=vendor -v ./... && go build -mod=vendor -o bin/md-gateway ./cmd/md-gateway

# 2. Rust QFEX 策略/风控/持久化引擎：单测（含 2026-12-16 实盘成交回放）与发布构建
cargo test --manifest-path qfex-rwa-mm/Cargo.toml
cargo build --release --manifest-path qfex-rwa-mm/Cargo.toml

# 3. Python 复盘与报告套件：单测与内置自检
PYTHONPATH=py-analytics python3 -m unittest discover -s py-analytics/tests -v
PYTHONPATH=py-analytics python3 -m qfex_analytics.cli self-test
```

## 三、端到端运行方式

### 方式 A：本地零私钥全链路仿真验证（Go → Rust → SQLite/JSONL → Python 报告）

```bash
make e2e-sim SIM_SECS=15
```

执行完成后自动生成：
- SQLite 订单/成交/风控库：`data/qfex_demo/qfex_trading_paper.db`
- 清洗整理后的标准表：`reports/demo/organized/{orders,fills,markouts,risk_events,equity_curve,daily_summary}.csv`
- 复盘报告：`reports/demo/report.md` 与可视化仪表板 `reports/demo/report.html`

### 方式 B：实盘 / UAT 分进程部署

```bash
# 终端 1：启动 Go 行情网关（连接 QFEX MDS + Lighter 主网 WS，发布到 UDS）
./go-marketdata/bin/md-gateway --config config/qfex_300u.toml --mode live

# 终端 2：启动 Rust 交易与风控引擎（订阅 Go UDS，主网必须显式双开关 --env mainnet --confirm-mainnet）
export QFEX_API_KEY=...
export QFEX_API_SECRET=...
./qfex-rwa-mm/target/release/qfex-rwa-mm --env mainnet --confirm-mainnet --live --config config/qfex_300u.toml

# 盘后 / 定时任务：Python 数据整理 + 深度复盘 + 生成 MD/HTML 报告
PYTHONPATH=py-analytics python3 -m qfex_analytics.cli report \
  --db data/qfex/qfex_trading_mainnet.db \
  --ledger data/qfex/ledger_mainnet.jsonl \
  --network mainnet \
  --out-dir reports/$(date -u +%Y%m%d)
```

## 四、不可触碰安全红线

1. **主网写操作强制双开关**：`--live` / `--probe-rtt` 在 `--env mainnet` 下必须显式携带 `--confirm-mainnet`。
2. **严禁提交凭据**：`QFEX_API_KEY` / `QFEX_API_SECRET` 仅允许通过环境变量注入。
3. **重启止损保护不重置**：`stop_loss_<env>.json` 与持久化日志目录绑定，触发硬止损或检查点异常时强制锁死拒绝重启，需人工核对仓位与挂单后处理（详见 [qfex-rwa-mm/LIVE_AUDIT.md](qfex-rwa-mm/LIVE_AUDIT.md)）。
4. **Go 行情断流即撤单**：Rust UDS 客户端在 Go 网关断线或上游 `feed_status` 离线时立即清空本地盘口并触发撤单熔断。
