# Aftermath Finance BTC-USD 200u 实盘做市原型（Binance 领先源）

遵循 MonsoonQuant 0→1 研究纪律的极简 Python 原型：
- **领先源**：Binance Futures `BTCUSDT` + 60s EMA 基差对齐
- **执行**：Aftermath 原子接口 `/api/perpetuals/account/transactions/cancel-and-place-orders`（Post-Only `orderType=3`，享 **-0.5 bps Maker 返佣**）
- **200u 风控**：单档 \$50、软上限 \$110、硬上限 \$160、日止损 \$8（持久化硬锁，重启不重置）、断流自动 `cancel-orders`

## 快速验证（Dry-Run，不发单）
```bash
cd aftermath-btc-mm
python mm_aftermath_btc.py --self-test
python mm_aftermath_btc.py --duration-secs 60
```

## 200u 实盘启动（必须双开关）
1. 在 Aftermath 后台创建仅交易权限的 **Agent Wallet**（推荐，无提币权限）。
2. 安装签名依赖：`pip install -r requirements.txt`
3. 环境变量注入凭据并显式开启双开关：
```bash
export SUI_WALLET_ADDRESS=0x...
export AFTERMATH_ACCOUNT_ID=12345n
export SUI_PRIVATE_KEY=suiprivkey1...
export AFTERMATH_LIVE_MAINNET=true
export AFTERMATH_CONFIRM_LIVE=YES
python mm_aftermath_btc.py --config config.btc.200u.json
```
