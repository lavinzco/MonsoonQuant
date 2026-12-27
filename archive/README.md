# MonsoonQuant 历史归档 (`archive/`)

本目录集中存放**已放弃或已证伪**的做市与套利历史代码、配置、脚本与补丁，仅保留作协议与基础设施参考，**不再作为当前开发与维护主线**。

- **当前唯一主线**：**Funding Arb（跨所资金费率套利）**，核心场所为 **`Lighter` / `Bulk` / `Entropy (entropy_hl)` / `Ondo`**，主线代码位于根目录 `go-marketdata/`（`cmd/arb5-gateway`）、`funding-arb-5ex/`、`config/arb5_funding.toml` 与 `carry-mm/`。
- **观察线**：**RISEx**（[risex-arcus-open/](../risex-arcus-open/)）。

---

## 归档清单

| 路径 | 原用途 | 状态 | 说明 |
| :--- | :--- | :--- | :--- |
| `archive/qfex/` | QFEX 做市与套利模块（`qfex-rwa-mm/`、`py-analytics/`、`config/qfex_300u.toml`、`proto/market_feed.schema.json`、`scripts/`） | **已放弃** | 详见 [archive/qfex/DEPRECATED.md](qfex/DEPRECATED.md)（注：`go-marketdata/` 已升级为 Funding Arb 多所网关，保留在根目录） |
| `archive/bulk-us500-mm/` | BULK 单所 `US500-USD` / `ANT` 无返佣被动做市（含历史 `patches/`） | **已证伪/废弃** | 详见 [archive/bulk-us500-mm/DEPRECATED.md](bulk-us500-mm/DEPRECATED.md) |
| `archive/arcus-rwa-mm/` | Arcus RWA 单所被动做市 | **已证伪/废弃** | 详见 [archive/arcus-rwa-mm/DEPRECATED.md](arcus-rwa-mm/DEPRECATED.md) |
| `archive/paper-sim/` | BULK / Arcus 离线纸面回测工具 | **已废弃** | 详见 [archive/paper-sim/DEPRECATED.md](paper-sim/DEPRECATED.md) |
| `archive/crates/` + `Cargo.toml` | 早期 BULK shadow / probe / signals Rust workspace | **已废弃** | 早期原型归档 |
| `archive/scripts/` | BULK / Arcus 历史复盘与离线 Lead-Lag 脚本 | **已废弃** | 仅作历史分析口径参考 |
