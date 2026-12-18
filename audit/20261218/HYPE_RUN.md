# HYPE 单账户验证

在 AWS Linux 独立持久目录运行，Python 3.12。保持系统时钟同步，使用空仓、无挂单、无其他策略的专用 TxFlow 账户。运行期间不要手动交易、转账或在其他目录启动第二份。先在交易所确认保证金模式、杠杆、最小下单额和可用余额。脚本不更改杠杆。仅注入已授权交易代理私钥，不要使用主钱包私钥。

```bash
umask 077
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-hype.txt
python -m unittest test_hype test_hype_live
python hype_feeds.py
read -rp 'TxFlow owner address > ' TX_USER
read -rsp 'Approved agent key > ' TX_AGENT_KEY
echo
export TX_USER TX_AGENT_KEY
python hype_live.py --init
```

初始化只读账户并在本地创建 risk.json，已存在时拒绝覆盖。后续运行 python hype_live.py 可只读检查。首次有资金运行需有人监控。以下命令会发送真单。

```bash
TX_MAINNET=YES python -u hype_live.py
```

- 每个合格信号最多一次 IOC，目标 50 USD，按交易步长向下取整，开仓限价容忍约 5 bp。只做 TxFlow 单边。确认仓位后约 5 秒用 reduce-only IOC 退出，容忍约 50 bp，残仓最多循环检查 10 次。行情过期会提前退出。SIGINT 或 SIGTERM 请求停止后等待其减仓并核对余额。断电、网络故障、迟到成交和强杀都可能遗留仓位。
- 200 USD 为总名义敞口阈值，累计成交净亏损或初始化权益下降达到 40 USD 时停机，最多尝试 50 次。轮询和滑点可能导致超限。每次发单前持久锁定，拒单、异常、对账失败或触发上限均可能保持锁定。锁定时立即到交易所核对挂单和仓位，处理残仓，复核成交及累计损益。不要删除 risk.json 或用自动重启绕过保护。
- 实盘事件见 events.jsonl 的 live_send、live_ack、live_fills、live_net、live_mark。按专用账户时间窗口对账，净损益取 closedPnl 减 fee，资金费影响另看权益。按成交时间加 1/5/30 秒取当时已接收的中价，缺报价留空。滑点基准为该方向首次提交的一档。等待最后一笔 30 秒 Markout 完成后才接受下一信号。
- 同目录事件还有独立的 1000 USD 纸交易对照。python hype_report.py 只统计模拟，按 UTC 日、方向和退出规则分别取五档延迟均完成的交集，late 包含首次错过退出后补算的交易。尚未退出不计净损益。独立运行纸交易用 python hype_paper.py，和实盘分目录。
- 信号用 Coinbase 中价相对 500 至 1000 ms 前最近报价变动严格大于 16 bp，过滤两所偏离超过 1% 或 TxFlow 本地报价超过 500 ms，间隔 6 秒。模拟固定吃单在入场后第 5 秒，Maker 从信号后 2 秒开始，每 2.5 秒追价，激活延迟 150 ms，严格穿价且穿过的量足够才计成交，逆向 6 bp 或等待 8 秒转吃单。模型不含真实排队、资金费、网络拒单。模拟对照可能重叠，不能叠加各组收益。
- VPS 纸交易路径 /root/hype-paper-1218，查看 systemctl status hype-paper-1218 和 /root/dextool/.venv/bin/python hype_report.py。临时 systemd 单元可独立于 SSH 运行，主机重启后需重新启动。进程重启不恢复模拟仓位。

参考 [签名](https://docs.txflow.com/api/signing)、[订单](https://docs.txflow.com/api/exchange/order)、[费率](https://docs.txflow.com/trade/fees)。
