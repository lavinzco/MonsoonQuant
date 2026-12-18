# `risex ↔ arcus` US Open Basis Reversion (0→1 Small-Capital Live Prototype)

极简 Python 双腿 IOC Taker 原型，用于在美股开盘 `14:30–14:35 UTC`（北京时间 `22:30–22:35`）以 `\$50–\$100/腿` 真钱验证：
1. `risex` 与 `arcus` 在开盘集合竞价瞬间的真实端到端 RTT；
2. 真实成交率与滑点（确认盘口非虚挂）；
3. 单腿失败/部分成交时的即时 `reduce_only` 孤儿腿强平闭环。

策略信号与风控严格对齐 `multi_alpha/strategies.py` v2（样本外 PF `31.93`）：
- 标的：`CRCL, MU, NVDA, TSLA, MSTR, AAPL, MSFT, META`
- 因果锚：开盘窗外每 10 秒采样 `risex - arcus` 基差（6h 滚动中位数，至少 30 个样本 = 5 分钟预热）
- 开仓：`14:30–14:35 UTC` 内 `|dev| >= 25 bps` 持续 `>= 1.0s` 且 `>= 2` 次更新，叠加点差净边际滤网 `|dev| - (rx_spread + ax_spread) >= 20 bps`
- 执行：双腿并发 `LIMIT IOC`（默认滑点上限 `15 bps`），两所按 `max(rx_step, ax_step)` 对齐完全一致的底层数量
- 退出：基差回归至锚点 `<= 6 bps` 或持仓满 `300s` 时双腿并发 `reduce_only IOC` 平仓

---

## AWS 实例部署与今晚 `22:30 CST` 实盘步骤

### 1. 安装依赖（Python 3.10+）

```bash
cd risex-arcus-open
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
# 编辑 .env 填入 ARCUS_* 与 RISEX_* 凭证（切勿提交 .env 到 git）
```

### 2. 开盘前连通性与真实 RTT 测压（建议 `21:30–22:00 CST` 执行）

```bash
# 第一步：仅查行情、余额与持仓（不下单）
python smoke_test.py --notional 60

# 第二步：远价挂撤 RTT 实测（买一价下方 -5% 挂 post-only 后立即撤单，仍有成交风险）
python smoke_test.py --notional 60 --live-tiny-test --confirm-mainnet --test-symbol NVDA
```

确认：
- 两所余额充足、当前无意外残留持仓；
- 8 个标的实时基差正常（通常 `+10 ~ +18 bps`）；
- 记录 AWS 实例到 Arcus / RISEx 的实测下单/撤单 RTT。

单次 BTC 挂撤探测使用 `python latency_once.py --live --confirm-mainnet`，会向 RISEx 和 Arcus 发送真实订单，每所最多一笔开仓委托，单笔名义金额上限 10 USDC。仅限获得实盘授权后运行。Arcus 使用客户端默认 40 天有效期，断线后订单可能仍然有效。若未确认终态，请立即核对交易所挂单和持仓。网关响应、拒单和订单频道状态分开记录在本地 `arcus_latency_receipts.jsonl`，撤单请求被接受不代表订单已经撤销。

### 3. 启动开盘实盘（建议最晚 `22:15 CST` / `14:15 UTC` 启动，留足 15 分钟预热基差锚）

```bash
# 先跑 1 分钟 Dry-run 确认心跳与锚点正常（默认不发真单）：
python run_open.py --notional 60 --out-dir runs/dry_20261217

# 确认无误后，加 --live 启动小资金真钱验证（单腿 $60，整场最多 6 笔）：
python run_open.py --live --notional 60 --max-slippage-bps 15 --max-trades 6 --out-dir runs/live_20261217
```

> **提示**：如在 `22:25 CST` 之后才启动，可把 `--min-anchor-samples 12`（2 分钟）或传入 `--anchors-json` 预热锚点文件。所有信号、下单回执、逐腿 RTT、真实滑点与净盈亏均会实时落盘至 `runs/live_20261217/events_*.jsonl`。

### 4. 本地单元测试

```bash
python -m unittest discover -s tests -v
```
