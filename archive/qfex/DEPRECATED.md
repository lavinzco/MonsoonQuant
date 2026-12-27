# DEPRECATED — QFEX 做市与套利 (`archive/qfex/`)

QFEX 相关的做市与套利方向已**正式放弃**，不再开发、维护或部署实盘。以下 QFEX 专用组件已统一归档至此目录：

- `qfex-rwa-mm/`：Rust QFEX 0 bps ALO 被动做市引擎
- `py-analytics/`：Python `qfex_analytics` 盘后复盘与报表套件
- `config/qfex_300u.toml`：QFEX 300u 共享配置
- `proto/market_feed.schema.json`：原 QFEX UDS 行情流契约
- `scripts/`：`probe_qfex_tokyo.py`、`qfex_candidates_audit.py`、`qfex_review.py`、`run_qfex_e2e_demo.sh`、`qfex_lighter_0fee_arb.py`、`test_qfex_lighter_0fee_arb.py`

> 注：根目录下的 `go-marketdata/` 已演进为 Funding Arb 多所行情网关（`cmd/arb5-gateway`），继续作为当前主线保留。

## 当前主线

- **唯一主线**：Funding Arb（`Lighter` / `Bulk` / `Entropy` / `Ondo`），详见根目录 [README.md](../../README.md)。
- **观察线**：RISEx，详见 [risex-arcus-open/](../../risex-arcus-open/)。
