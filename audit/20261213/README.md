# 资金费率审计 · 2026-12-13

本目录为冻结窗口的研究结果。所有路径禁止作为自动下单依据。未读取账户记录，未验证实际资金费、合约乘数、交易费用和退出成本。

## 复现

在 fHFT 根目录运行 Python 3.12 命令。默认使用本地两份旧版清洗输出，公开历史 CSV 已随结果保存。需要刷新时先运行 PowerShell 7.5+ 的 ./scripts/fetch_funding.ps1，覆盖本目录公开历史。脚本只请求公开市场接口。

    python scripts/funding_audit.py --root D:/quant/dextool/清洗数据
    python scripts/test_funding_audit.py

## 解读

- checks.csv 按场所和标的列出本地分钟数、公开历史同分钟匹配数、非零参考样本和绝对误差。小时观察时间只允许与整点相差 1 秒以内。比较的是该分钟均值和公开观察值，时间定义不同会产生误差。Derive 使用分钟收盘值，缺分钟不填充。QFEX 接口自身可能前向填充，零值不能验证倍率。
- routes.csv 使用两腿共同的 stats 分钟，无盘口过滤。每分钟费差除以 60 后求和只用于量级检查。early 和 late 是分离的窗口，缺失数据留空。TxFlow 按百分数处理，Lighter 在旧清洗中已转换。新版清洗若修复 TxFlow，不得重复转换。
- hours.csv 只保留双边都有 60 个分钟的 UTC 小时。US500 使用 Bulk 小时结束边界观察值减 Derive 同一小时的收盘值。该比较包含未来数据，仅供事后核验。11 小时分钟均值合计 14.31992 bp，公开边界差合计 14.55669 bp。两者都没有反映账户现金流。Derive 公开小时桶起点使用 UTC 毫秒。
- SKHYNIX 在 Bulk 为 SKHYNIX-USD，在 QFEX 为 SKHYNIX-KRW。须单独确定美元敞口、汇率风险和合约规格。PopDEX 未匹配到可核验的历史，TxFlow 未核验历史。
- 后续采集应保留原始合约、费率单位、事件时间、接收时间、结算周期、下一结算时间。账户结算记录独立保存，按交易所、账户、合约、结算事件 ID 去重。缺失的实际现金流不得用预测值填补。

## 数据来源

[Bulk 历史观察值](https://docs.bulk.trade/api-reference/getHistoricalFundingRates.md) · [Bulk 资金费](https://docs.bulk.trade/bulk-exchange/funding.md) · [Derive 历史](https://docs.derive.xyz/api-reference/market-data/publicget_funding_rate_history.md) · [Derive 资金费](https://docs.derive.xyz/perp-funding.md) · [QFEX 合约](https://api.qfex.com/refdata) · [QFEX 历史](https://docs.qfex.com/api-reference/rest/2026-10-29/market-data/funding-historic.md) · [TxFlow 单位](https://docs.txflow.com/trade/funding) · [Hyperliquid 历史](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint/perpetuals)
