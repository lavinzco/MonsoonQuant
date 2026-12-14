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
- BULK live and replay reuse the quote engine, Lighter basis and momentum trackers and RiskGuard. Post-fill cooldown, imbalance and trade-flow adjustments are simulated on the quote timer. Token buckets, network acknowledgements, private account reconciliation, funding and the full set of event-driven cancels are outside this model.
- Arcus public data has only the top of book, and its trades carry no size. Queue modelling is therefore at the top level only, and trade volume is inferred from BBO size drops that coincide with trades.
- BULK replay treats public trade side true as buyer-initiated based on a limited paired sample. The exchange timestamp filters out prints before activation. Delayed prints received after a completed cancellation cannot recover that order.
- If a delta arrives before its matching trade, that decrease is briefly counted as a cancel, which slightly overstates queue advance.
- Our own orders do not impact the simulated market.
- The synthetic market is only for checking the pipeline. Its PnL numbers mean nothing.
