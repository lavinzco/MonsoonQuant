# paper-sim

Paper-trading simulator for `bulk-us500-mm` and `arcus-rwa-mm`. It reuses their real quote engines. Instead of sending orders, it simulates the queue behind each ALO order (post-only limit order) with a queue-position model.

No keys are needed and no orders are sent. It only reads public market data.

## Layout
- `src/sim.rs`: venue-agnostic matching and queue core (`PaperExchange`).
- `src/synth.rs`: deterministic synthetic market, for running without a network.
- `src/bin/sim_bulk.rs` (binary `paper_bulk`): reuses `bulk-us500-mm`'s `quote_engine`, `orderbook` and `config` via `#[path]`. The live feed is the BULK WS `l2Snapshot`, `l2Delta` and `trades` channels.
- `src/bin/sim_arcus.rs` (binary `paper_arcus`): reuses `arcus-rwa-mm`'s `compute_quotes_dual_anchor`, `ArcusMarketStore`, `BulkMarketStore` and `config`. The live feed is the Arcus public WS (BBO, trades, guards) plus BULK.
- `gui/paper_gui.py` & `gui/run_gui.bat`: desktop GUI (Python standard library `tkinter`, zero extra dependencies) for picking venue/symbol, tuning latency/cancel-model/speed, and viewing live BBO, resting-order queue progress, PnL curve, and fills.

## Queue model
1. An order becomes active `submit_latency_ms` after submission. If it would cross the book at that moment it is rejected as ALO (post-only); otherwise it joins the back of the queue and `ahead` is set to the visible size at that price.
2. Same-price orders share external queue progress and consume remaining trade volume in FIFO order. By default the observed volume also bounds trade-through fills across levels. BULK supports an optional `--sweep-all` sensitivity scenario.
3. A level size decrease that trades do not explain is treated as cancels and moves us forward, per `--cancel-model`:
   - `conservative`: cancels never move us forward (pessimistic).
   - `proportional`: cancels move us forward in proportion to `ahead` over the level size (default).
   - `optimistic`: all cancels happen in front of us.
4. Cancels take `cancel_latency_ms` to take effect. During that window the order can still be filled, and the report counts these fills.
5. The report covers fill rate, average initial queue, queue wait, PnL, fees or rebates, and 1s, 5s and 30s markouts. Each order and fill is also written to a JSONL log (`logs/paper_*.jsonl`).

## Run

### Desktop GUI
Double-click `gui/run_gui.bat`, or run:
```bash
python gui/paper_gui.py
```
Select the venue (`BULK` or `Arcus`), pick or type any symbol, choose `synthetic` or `live`, and click **开始模拟**.

### CLI
Build once from a shell with the MSVC environment (`vcvars64.bat`), then run:
```bash
cargo build --release
./target/release/paper_bulk  --mode synthetic --symbol US500-USD --duration-secs 600 --speed 20
./target/release/paper_bulk  --mode live --symbol US500-USD --duration-secs 3600
./target/release/paper_arcus --mode synthetic --symbol MSTR-USD --duration-secs 600 --speed 20
./target/release/paper_arcus --mode live --symbol MSTR-USD --duration-secs 3600
cargo test --lib   # queue-model unit tests
```

## BULK 录制和历史回放

从 `paper-sim` 目录运行。录制仅使用公开行情。默认使用相邻的 `bulk-us500-mm/config.example.toml`，比较实盘时用 `--config` 指定同版本的脱敏配置，并核对 tick、数量步长、最小名义额和延迟。默认按零返佣和 250ms 报价周期运行。录制与模拟日志均拒绝覆盖已有文件。

```bash
cargo build --locked --release --bin paper_bulk
./target/release/paper_bulk --mode record --duration-secs 28800 --tape logs/us500-01.jsonl
./target/release/paper_bulk --mode replay --tape logs/us500-01.jsonl --log logs/run-01.jsonl
```

录制保留 BULK 快照、增量、逐笔成交和 ticker，以及 Lighter 订单簿和成交。每行有全局序号、接收墙钟、单调时钟和公开帧内容。每秒刷新缓冲区，正常计时结束或 Ctrl+C 写入结束标记。录制遇到断线会写 gap，重连并等待新快照，最终返回非零状态提示分段。HTTP 永久拒绝时停止重试该源。仅采集 BULK 时明确使用 `--bulk-only`，回放必须加 `--approximate`。录制不检查私有订单，不能替代账户账本。

### 断档和旧文件

```bash
python prepare_tape.py logs/us500-01.jsonl logs/split-01
./target/release/paper_bulk --mode replay --tape logs/split-01/segment-0001.jsonl
python prepare_tape.py ../audit/us500-24h-1213/part-0001.jsonl logs/legacy-01
./target/release/paper_bulk --mode replay --approximate --tape logs/legacy-01/segment-0001.jsonl
```

转换器要求全新输出目录，支持原生格式、carry-mm 五列及七列 JSONL 和 gzip。每段独立从零库存启动，缺失的成交、L2 增量和排队历史无法补回。禁止跨断档拼接收益。旧七列文件没有结束标记，边界记录为 `legacy_eof`。仅有分钟聚合、个人账本或最优价量的文件不支持队列回放。

严格模式要求双源数据、连续序号、有效的 Lighter nonce 和结束标记。盘口或成交时间领先接收时间超过 5ms、墙钟与单调时钟偏离 100ms 或以上时中止。近似模式按接收时间处理成交，允许缺失参考源或使用只有快照的历史数据。两种模式都拒绝直接跨过 gap。末行 summary 的 complete 表示该段处理完成，approximate 表示放宽了数据要求。应同时检查 prints、negative_lag、reference_updates、ignored_books、net_size、pending_orders。期末不强平，持仓缺少有效中价时 total 为 null。策略成交使用模拟排队，未以个人订单回执校准。

运行 `cargo test --locked` 及 `python tests/test_prepare.py` 验证撮合、断档、双源本地录制和离线回放。

## Limitations
- BULK paper-live and replay reuse the quote engine, Lighter trackers and RiskGuard. Strict dual-feed runs evaluate fast cancels on book, trade and reference events. Quote and cancel budgets use the replay clock. These approximate exchange execution. Network acknowledgements, private account reconciliation, funding and the exact live queue remain outside this model.
- Arcus public data has only the top of book, and its trades carry no size. Queue modelling is therefore at the top level only, and trade volume is inferred from BBO size drops that coincide with trades.
- BULK replay treats public trade side true as buyer-initiated based on a limited paired sample. The exchange timestamp filters out prints before activation. Delayed prints received after a completed cancellation cannot recover that order.
- If a delta arrives before its matching trade, that decrease is briefly counted as a cancel, which slightly overstates queue advance.
- Our own orders do not impact the simulated market.
- The synthetic market is only for checking the pipeline. Its PnL numbers mean nothing.

## BULK offline order diagnostics

Run the same dual-feed tape and configuration with different log paths for each trial.

```powershell
cargo run --release --bin paper_bulk -- --mode replay --tape session.jsonl --probe shadow --log shadow.jsonl
python probe_report.py shadow.jsonl
```

Omit `--probe` for the original baseline. `shadow` observes active orders on eligible
quote ticks without changing decisions. Short-lived orders can miss all observations.
The other modes change simulated orders only. They target opening exposure, including
the excess quantity of a reversal. Test with single-level quotes.

* `basis` blocks an adverse move of at least 0.5 bp in Lighter minus BULK mid
  relative to its previous 30 seconds of quote ticks. Missing or stale inputs reset warmup.
* `gap` blocks when the same-side first two public levels are at least 0.5 bp apart.
* `aged` withdraws opening exposure after five seconds of live queue time.
  A new quote can enter on the next tick.
* `no-flip` caps opposite-side replacements at the position, uses reduce-only and
  skips subminimum replacements. Pending cancels can still fill.
* `combined` applies all four interventions.

The CSV counts distinct orders per log. Signal counts use first qualifying observations
with opening exposure. `never_filled` includes orders that would have expired anyway.
`later_fill` requires a fill received after the assumed cancellation deadline.
`queue_progress` counts orders whose volume ahead had decreased at first alert.
These are proxies, not measured avoidable losses. Exposure durations and reversals
ignore positions below USD 1 at the last fill price. Dust is below the configured
minimum notional. Compare separate segments independently as each starts flat.

## Matching against a live ledger

Run `python calibrate_bulk.py ledger.jsonl segment1.log segment2.log` for one
scenario at a time. Supply completed, non-overlapping strict replay logs. Each
private maker fill is paired with the nearest unused simulated fill of the same
side and price within 200 ms. The script uses receipt timestamps and reports
the smaller quantity as matched notional. Status for unmatched fills describes
the simulated book at private receipt time. This does not identify the cause of
a miss or reconstruct real queue priority. Align the strategy revision, start
inventory, market rules, session and config before comparing performance.

For future runs, `BULK_TRACE_QUOTES=1` enables an INFO log in the live BULK bot
for each evaluated quote before budget checks. This increases log volume and
records positions and quote prices. Keep those logs private. Compare to the
`quote_trace` events of a shadow replay. A decision does not confirm acceptance.
Live ledger fills also carry the raw venue timestamp.

### 三路记录和逐笔核对

1. 在实盘进程的启动环境设 `BULK_TRACE_QUOTES=1` 并保留 INFO 级 JSON 日志和私有成交账本。这个开关默认关闭，配置在进程启动时读取。确认日志有 `quote_trace_before_budget`。日志含仓位及报价，不要上传到公开仓库。
2. 同步两台机器的时钟，按上面的录制命令保存双市场原始行情。发生断线时按上面的步骤切段。每段独立运行影子回放，配置与实盘一致。以下命令从 paper-sim 目录执行，假定日志放在 logs 下。

```bash
./target/release/paper_bulk --mode replay --probe shadow --config logs/session.toml --tape logs/us500-01.jsonl --log logs/shadow-01.jsonl
python calibrate_bulk.py logs/ledger.jsonl logs/shadow-01.jsonl --live-trace logs/live.log > logs/calibration.csv
```

3. 同日重启产生多个实盘文件时，重复传入 `--live-trace`。同一场景的多个不重叠回放日志可以一起传入。旧账本可以省略 `--live-trace`，只做成交核对。命令使用 Python 3.11 或更新版本。

成交匹配使用接收时间。决策对照截止于成交的交易所时间和接收时间中较早的一个，旧账本缺少交易所时间时退回接收时间。工具分别取本段内严格早于截止时刻的最后一次报价，默认最多向前看 500 ms，可用 `--max-age-ms` 修改。两侧决策可能处在不同报价周期，先检查 `live_age_ms` 和 `replay_age_ms`。

* `status` 描述成交匹配。计算匹配金额时取两笔成交量的较小值。
* `trace_status` 标出两边记录是否齐全。缺失或过期时不计算差异。
* `differences` 列出买一、卖一、仓位、报价理由、成交方向的动作和该方向最优在场订单价格的差异。实盘动作取自限流前，`replay_allowed` 只表示模拟预算是否允许执行。不能由此推断实盘订单已被接受或撤销。

The optional BULK setting `[quote].reduce_lead_minutes` (0–60, default 0)
extends the start of both protected sessions when `open_close_reduce_only`
is enabled. It can prevent new inventory before the windows. It cannot close
positions below the minimum or prevent partial fills on existing orders.
