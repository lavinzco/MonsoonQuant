"""Markdown and self-contained interactive HTML report generators for QFEX RWA MM."""

from __future__ import annotations

import html
from typing import Any, Dict, List, Optional

from .loader import TradingDataset
from .review import HORIZONS


def _fmt_opt(val: Optional[float], fmt: str = "{:+.2f}", na: str = "N/A") -> str:
    if val is None:
        return na
    return fmt.format(val)


def render_markdown(metrics: Dict[str, Any], title: str = "QFEX 0 bps ALO 做市复盘报告") -> str:
    ov = metrics["overview"]
    mo = metrics["markout_overall"]
    ol = metrics["order_lifecycle"]
    dr = metrics["defense_and_risk"]

    lines: List[str] = [
        f"# {title}",
        "",
        f"- **报告日期 (UTC)**: `{ov['report_date']}`",
        f"- **统计窗口**: `{ov['start_utc'] or 'N/A'}` → `{ov['end_utc'] or 'N/A'}` ({ov['duration_hours']:.2f} h, Sessions={ov['sessions_count']})",
        "",
        "## 1. 核心绩效总览",
        "",
        "| 指标 | 数值 |",
        "| :--- | ---: |",
        f"| 账户权益变化 | {_fmt_opt(ov['start_equity_usd'], '${:.4f}')} → {_fmt_opt(ov['end_equity_usd'], '${:.4f}')} (**{_fmt_opt(ov['equity_delta_usd'], '{:+.4f} USD')}**) |",
        f"| 已实现 / 未实现 / 资金费 | {_fmt_opt(ov['realised_pnl_usd'], '{:+.4f}')} / {_fmt_opt(ov['unrealised_pnl_usd'], '{:+.4f}')} / {_fmt_opt(ov['net_funding_usd'], '{:+.4f}')} USD |",
        f"| 最大回撤 (Max DD) | ${ov['max_drawdown_usd']:.4f} ({ov['max_drawdown_pct']:.2f}%) |",
        f"| 成交笔数 (Maker / Taker) | {ov['fills_count']} ({ov['maker_fills']} / {ov['taker_fills']}, Maker **{ov['maker_ratio_pct']:.2f}%**) |",
        f"| 总成交额 (Notional) | ${ov['volume_usd']:,.2f} |",
        f"| 手续费 (Fees) | ${ov['fees_usd']:.4f} |",
        f"| 纯点差捕获 (Spread Capture) | **${ov['spread_capture_usd']:+.4f}** ({ov['spread_capture_bps']:+.2f} bps) |",
        f"| 全样本 Markout (1s / 5s / 30s / 60s) | "
        + " / ".join(
            f"{h}s: {_fmt_opt(mo[h]['bps'], '{:+.2f}bp')}" for h in HORIZONS
        )
        + " |",
        f"| 订单总数 / 成交单数 / 成交率 | {ol['orders_total']} / {ol['filled_orders']} ({ol['order_fill_rate_pct']:.2f}%) |",
        "",
    ]

    # 2. Per-symbol breakdown
    lines.extend([
        "## 2. 分标的成交与 Markout 拆解",
        "",
        "| 标的 | 成交笔数 | 成交额 (USD) | 点差捕获 (bps) | 1s MO (bps) | 5s MO (bps) | 30s MO (bps) | 60s MO (bps) |",
        "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ])
    for s in metrics["by_symbol"]:
        lines.append(
            f"| `{s['symbol']}` | {s['fills']} | ${s['volume_usd']:,.2f} | {s['spread_capture_bps']:+.2f} | "
            + " | ".join(_fmt_opt(s["markout"][h]["bps"], "{:+.2f}") for h in HORIZONS)
            + " |"
        )
    if not metrics["by_symbol"]:
        lines.append("| *(无成交)* | 0 | $0.00 | 0.00 | N/A | N/A | N/A | N/A |")
    lines.append("")

    # 3. Session breakdown
    if metrics["by_session"]:
        lines.extend([
            "## 3. 美东交易时段拆解 (America/New_York DST)",
            "",
            "| 时段 | 成交笔数 | 成交额 (USD) | 点差捕获 (bps) | 5s Markout (bps) | 30s Markout (bps) |",
            "| :--- | ---: | ---: | ---: | ---: | ---: |",
        ])
        for s in metrics["by_session"]:
            lines.append(
                f"| {s['session']} | {s['fills']} | ${s['volume_usd']:,.2f} | "
                f"{s['spread_capture_bps']:+.2f} | {_fmt_opt(s['markout_5s']['bps'], '{:+.2f}')} | "
                f"{_fmt_opt(s['markout_30s']['bps'], '{:+.2f}')} |"
            )
        lines.append("")

    # 4. Microstructure attribution
    lines.extend([
        "## 4. 微观归因（持仓动作 & 委托年龄）",
        "",
        "### 4.1 按持仓动作 (`position_effect`)",
        "",
        "| 类别 | 成交笔数 | 成交额 (USD) | 点差捕获 (bps) | 1s MO | 5s MO | 30s MO |",
        "| :--- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ])
    for r in metrics["by_position_effect"]:
        lines.append(
            f"| `{r['bucket']}` | {r['fills']} | ${r['volume_usd']:,.2f} | {r['spread_capture_bps']:+.2f} | "
            f"{_fmt_opt(r['markout'][1]['bps'], '{:+.2f}')} | {_fmt_opt(r['markout'][5]['bps'], '{:+.2f}')} | "
            f"{_fmt_opt(r['markout'][30]['bps'], '{:+.2f}')} |"
        )
    lines.extend([
        "",
        "### 4.2 按委托存活年龄 (`age_bucket`)",
        "",
        "| 分桶 | 成交笔数 | 成交额 (USD) | 点差捕获 (bps) | 1s MO | 5s MO | 30s MO |",
        "| :--- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ])
    for r in metrics["by_age_bucket"]:
        lines.append(
            f"| `{r['bucket']}` | {r['fills']} | ${r['volume_usd']:,.2f} | {r['spread_capture_bps']:+.2f} | "
            f"{_fmt_opt(r['markout'][1]['bps'], '{:+.2f}')} | {_fmt_opt(r['markout'][5]['bps'], '{:+.2f}')} | "
            f"{_fmt_opt(r['markout'][30]['bps'], '{:+.2f}')} |"
        )
    lines.append("")

    # 5. Fast-anchor defense, execution RTT & risk
    lines.extend([
        "## 5. 快锚防御、执行延迟与风控审计",
        "",
        f"- **Lighter 快锚有效率**: `{dr['lighter_valid_pct']:.2f}%` ({dr['lighter_valid_ticks']}/{dr['lighter_valid_ticks'] + dr['lighter_invalid_ticks']})",
        f"- **防御触发**: Jump 撤单=`{dr['lighter_jump_cancels']}` | 基差防御=`{dr['basis_defends']}` | 离线熔断=`{dr['lighter_offline_halts']}` | REDUCE_ONLY 自愈=`{dr['reduce_only_resyncs']}`",
        f"- **异步拒单**: ALO_CROSS=`{dr['reject_alo_cross']}` | REDUCE_ONLY=`{dr['reject_reduce_only']}` | OTHER=`{dr['reject_other']}`",
        f"- **持久化风控事件总计**: `{dr['risk_events_total']}` (`{dr['risk_events_by_type']}`)",
    ])
    if ol["cancel_reasons"]:
        cr_str = ", ".join(f"`{k}={v}`" for k, v in ol["cancel_reasons"].items())
        lines.append(f"- **撤单原因分布**: {cr_str}")
    if ol["rtt"]:
        lines.append("")
        lines.append("| 操作 | 总次数 | 错误 | P50 (ms) | P95 (ms) | P99 (ms) |")
        lines.append("| :--- | ---: | ---: | ---: | ---: | ---: |")
        for op, st in sorted(ol["rtt"].items()):
            lines.append(
                f"| `{op}` | {st.get('total_count', 0)} | {st.get('errors', 0)} | "
                f"{st.get('p50_ms', 0):.2f} | {st.get('p95_ms', 0):.2f} | {st.get('p99_ms', 0):.2f} |"
            )
    lines.append("")
    return "\n".join(lines)


def _svg_equity_chart(points: List[Dict[str, Any]], width: int = 860, height: int = 220) -> str:
    if len(points) < 2:
        return '<div class="empty-chart">暂无足够权益快照点用于绘制曲线（需要 >= 2 个快照）</div>'
    pad_l, pad_r, pad_t, pad_b = 64, 20, 18, 28
    plot_w = width - pad_l - pad_r
    plot_h = height - pad_t - pad_b
    vals = [p["equity_usd"] for p in points]
    vmin, vmax = min(vals), max(vals)
    if vmax - vmin < 1e-6:
        vmin -= 0.5
        vmax += 0.5
    coords = []
    for i, p in enumerate(points):
        x = pad_l + (i / (len(points) - 1)) * plot_w
        y = pad_t + (1.0 - (p["equity_usd"] - vmin) / (vmax - vmin)) * plot_h
        coords.append((x, y))
    poly = " ".join(f"{x:.1f},{y:.1f}" for x, y in coords)
    area = f"{pad_l:.1f},{pad_t + plot_h:.1f} {poly} {pad_l + plot_w:.1f},{pad_t + plot_h:.1f}"
    color = "#34d399" if vals[-1] >= vals[0] else "#f87171"
    return f"""
    <svg viewBox="0 0 {width} {height}" class="chart-svg">
      <defs>
        <linearGradient id="eqGrad" x1="0" y1="0" x2="0" y2="1">
          <stop offset="0%" stop-color="{color}" stop-opacity="0.35"/>
          <stop offset="100%" stop-color="{color}" stop-opacity="0.02"/>
        </linearGradient>
      </defs>
      <line x1="{pad_l}" y1="{pad_t}" x2="{width - pad_r}" y2="{pad_t}" stroke="#334155" stroke-dasharray="3,3"/>
      <line x1="{pad_l}" y1="{pad_t + plot_h}" x2="{width - pad_r}" y2="{pad_t + plot_h}" stroke="#334155"/>
      <polygon points="{area}" fill="url(#eqGrad)"/>
      <polyline points="{poly}" fill="none" stroke="{color}" stroke-width="2.4" stroke-linejoin="round"/>
      <text x="8" y="{pad_t + 6}" fill="#94a3b8" font-size="11">${vmax:.2f}</text>
      <text x="8" y="{pad_t + plot_h}" fill="#94a3b8" font-size="11">${vmin:.2f}</text>
      <text x="{pad_l}" y="{height - 6}" fill="#64748b" font-size="10">{html.escape(points[0]['ts_utc'])}</text>
      <text x="{width - pad_r}" y="{height - 6}" text-anchor="end" fill="#64748b" font-size="10">{html.escape(points[-1]['ts_utc'])}</text>
    </svg>
    """


def _svg_symbol_markout_bars(by_symbol: List[Dict[str, Any]], width: int = 860, height: int = 210) -> str:
    if not by_symbol:
        return '<div class="empty-chart">暂无标的成交与 Markout 数据</div>'
    pad_l, pad_r, pad_t, pad_b = 54, 20, 22, 34
    plot_w = width - pad_l - pad_r
    plot_h = height - pad_t - pad_b
    horizons = [(1, "#38bdf8", "1s"), (5, "#a78bfa", "5s"), (30, "#fbbf24", "30s")]

    all_vals = [0.0]
    for s in by_symbol:
        for h, _, _ in horizons:
            v = s["markout"][h]["bps"]
            if v is not None:
                all_vals.append(v)
    max_abs = max(abs(x) for x in all_vals)
    if max_abs < 0.5:
        max_abs = 1.0
    zero_y = pad_t + plot_h / 2.0
    group_w = plot_w / max(len(by_symbol), 1)
    bar_w = min(28.0, (group_w * 0.72) / len(horizons))

    rects = []
    labels = []
    for idx, s in enumerate(by_symbol):
        cx = pad_l + (idx + 0.5) * group_w
        start_x = cx - (len(horizons) * bar_w) / 2.0
        for j, (h, col, _) in enumerate(horizons):
            v = s["markout"][h]["bps"] or 0.0
            bh = (abs(v) / max_abs) * (plot_h / 2.0 - 6.0)
            y = zero_y - bh if v >= 0 else zero_y
            x = start_x + j * bar_w + 1.5
            rects.append(
                f'<rect x="{x:.1f}" y="{y:.1f}" width="{max(bar_w - 3.0, 2.0):.1f}" height="{max(bh, 1.0):.1f}" fill="{col}" rx="2">'
                f"<title>{html.escape(s['symbol'])} {h}s: {v:+.2f} bps</title></rect>"
            )
        labels.append(
            f'<text x="{cx:.1f}" y="{height - 10}" text-anchor="middle" fill="#cbd5e1" font-size="11">{html.escape(s["symbol"])}</text>'
        )

    legend = " ".join(
        f'<rect x="{width - 210 + i * 65}" y="6" width="10" height="10" fill="{col}" rx="2"/>'
        f'<text x="{width - 196 + i * 65}" y="15" fill="#94a3b8" font-size="11">{lbl}</text>'
        for i, (_, col, lbl) in enumerate(horizons)
    )
    return f"""
    <svg viewBox="0 0 {width} {height}" class="chart-svg">
      <line x1="{pad_l}" y1="{zero_y:.1f}" x2="{width - pad_r}" y2="{zero_y:.1f}" stroke="#475569"/>
      <text x="6" y="{pad_t + 6}" fill="#94a3b8" font-size="10">+{max_abs:.1f}bp</text>
      <text x="6" y="{zero_y + 4}" fill="#94a3b8" font-size="10">0bp</text>
      <text x="6" y="{pad_t + plot_h}" fill="#94a3b8" font-size="10">-{max_abs:.1f}bp</text>
      {''.join(rects)}
      {''.join(labels)}
      {legend}
    </svg>
    """


def render_html(
    metrics: Dict[str, Any],
    dataset: TradingDataset,
    title: str = "QFEX 0 bps ALO 做市复盘报告",
) -> str:
    ov = metrics["overview"]
    mo = metrics["markout_overall"]
    ol = metrics["order_lifecycle"]
    dr = metrics["defense_and_risk"]

    pnl_cls = "pos" if (ov["equity_delta_usd"] or 0.0) >= 0 else "neg"
    sc_cls = "pos" if ov["spread_capture_usd"] >= 0 else "neg"

    sym_rows = "\n".join(
        f"<tr><td><code>{html.escape(s['symbol'])}</code></td><td>{s['fills']}</td>"
        f"<td>${s['volume_usd']:,.2f}</td><td>{s['spread_capture_bps']:+.2f}</td>"
        f"<td>{_fmt_opt(s['markout'][1]['bps'], '{:+.2f}')}</td>"
        f"<td>{_fmt_opt(s['markout'][5]['bps'], '{:+.2f}')}</td>"
        f"<td>{_fmt_opt(s['markout'][30]['bps'], '{:+.2f}')}</td>"
        f"<td>{_fmt_opt(s['markout'][60]['bps'], '{:+.2f}')}</td></tr>"
        for s in metrics["by_symbol"]
    ) or '<tr><td colspan="8" class="muted">暂无成交数据</td></tr>'

    eff_rows = "\n".join(
        f"<tr><td><code>{html.escape(r['bucket'])}</code></td><td>{r['fills']}</td>"
        f"<td>${r['volume_usd']:,.2f}</td><td>{r['spread_capture_bps']:+.2f}</td>"
        f"<td>{_fmt_opt(r['markout'][1]['bps'], '{:+.2f}')}</td>"
        f"<td>{_fmt_opt(r['markout'][5]['bps'], '{:+.2f}')}</td>"
        f"<td>{_fmt_opt(r['markout'][30]['bps'], '{:+.2f}')}</td></tr>"
        for r in metrics["by_position_effect"]
    ) or '<tr><td colspan="7" class="muted">暂无归因样本</td></tr>'

    cancel_rows = "\n".join(
        f"<tr><td><code>{html.escape(k)}</code></td><td>{v}</td></tr>"
        for k, v in ol["cancel_reasons"].items()
    ) or '<tr><td colspan="2" class="muted">暂无撤单记录</td></tr>'

    recent_fills = "\n".join(
        f"<tr><td>{html.escape(str(f.get('trade_id', '')))}</td>"
        f"<td><code>{html.escape(str(f.get('symbol', '')))}</code></td>"
        f"<td>{html.escape(str(f.get('side', '')))}</td>"
        f"<td>{f.get('price')}</td><td>{f.get('qty')}</td>"
        f"<td>${(f.get('notional_usd') or 0.0):,.2f}</td>"
        f"<td>{_fmt_opt(f.get('spread_capture_bps'), '{:+.2f}')}</td>"
        f"<td><code>{html.escape(str(f.get('position_effect', 'unknown')))}</code></td></tr>"
        for f in dataset.fills[-20:][::-1]
    ) or '<tr><td colspan="8" class="muted">暂无成交明细</td></tr>'

    return f"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width,initial-scale=1"/>
<title>{html.escape(title)}</title>
<style>
  :root {{
    --bg: #0b1120; --panel: #111827; --border: #1f2937;
    --text: #e2e8f0; --muted: #94a3b8; --accent: #38bdf8;
    --pos: #34d399; --neg: #f87171;
  }}
  * {{ box-sizing: border-box; }}
  body {{ margin: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background: var(--bg); color: var(--text); line-height: 1.5; }}
  .wrap {{ max-width: 1120px; margin: 0 auto; padding: 28px 20px 48px; }}
  h1 {{ font-size: 24px; margin: 0 0 6px; }}
  h2 {{ font-size: 16px; margin: 0 0 12px; color: #f8fafc; }}
  .sub {{ color: var(--muted); font-size: 13px; margin-bottom: 22px; }}
  .grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); gap: 12px; margin-bottom: 20px; }}
  .card {{ background: var(--panel); border: 1px solid var(--border); border-radius: 10px; padding: 14px 16px; }}
  .card .k {{ color: var(--muted); font-size: 12px; text-transform: uppercase; letter-spacing: 0.04em; }}
  .card .v {{ font-size: 21px; font-weight: 700; margin-top: 4px; }}
  .pos {{ color: var(--pos); }}
  .neg {{ color: var(--neg); }}
  .panel {{ background: var(--panel); border: 1px solid var(--border); border-radius: 10px; padding: 16px 18px; margin-bottom: 18px; }}
  .two-col {{ display: grid; grid-template-columns: 1fr 1fr; gap: 16px; }}
  @media (max-width: 820px) {{ .two-col {{ grid-template-columns: 1fr; }} }}
  table {{ width: 100%; border-collapse: collapse; font-size: 13px; }}
  th, td {{ padding: 8px 10px; border-bottom: 1px solid var(--border); text-align: right; }}
  th:first-child, td:first-child {{ text-align: left; }}
  th {{ color: var(--muted); font-weight: 600; }}
  code {{ background: #1e293b; padding: 2px 6px; border-radius: 4px; font-size: 12px; }}
  .chart-svg {{ width: 100%; height: auto; display: block; }}
  .empty-chart, .muted {{ color: var(--muted); text-align: center; padding: 20px; }}
  .badges {{ display: flex; flex-wrap: wrap; gap: 8px; margin-top: 8px; }}
  .badge {{ background: #1e293b; border: 1px solid #334155; border-radius: 999px; padding: 4px 10px; font-size: 12px; }}
</style>
</head>
<body>
<div class="wrap">
  <h1>{html.escape(title)}</h1>
  <div class="sub">
    UTC: {html.escape(ov['start_utc'] or 'N/A')} → {html.escape(ov['end_utc'] or 'N/A')}
    ({ov['duration_hours']:.2f} h) · Go 行情网关 → Rust 策略/风控/SQLite → Python 复盘系统
  </div>

  <div class="grid">
    <div class="card"><div class="k">权益变化</div><div class="v {pnl_cls}">{_fmt_opt(ov['equity_delta_usd'], '{:+.4f} USD')}</div></div>
    <div class="card"><div class="k">总成交额</div><div class="v">${ov['volume_usd']:,.2f}</div></div>
    <div class="card"><div class="k">成交笔数 / Maker</div><div class="v">{ov['fills_count']} / {ov['maker_ratio_pct']:.1f}%</div></div>
    <div class="card"><div class="k">纯点差捕获</div><div class="v {sc_cls}">{ov['spread_capture_bps']:+.2f} bps</div></div>
    <div class="card"><div class="k">5s / 30s Markout</div><div class="v">{_fmt_opt(mo[5]['bps'], '{:+.2f}')} / {_fmt_opt(mo[30]['bps'], '{:+.2f}')} bp</div></div>
    <div class="card"><div class="k">最大回撤</div><div class="v">${ov['max_drawdown_usd']:.4f}</div></div>
  </div>

  <div class="panel">
    <h2>账户权益曲线 (Equity Curve)</h2>
    {_svg_equity_chart(metrics['equity_curve'])}
  </div>

  <div class="panel">
    <h2>分标的 Markout 分布 (1s / 5s / 30s bps)</h2>
    {_svg_symbol_markout_bars(metrics['by_symbol'])}
  </div>

  <div class="panel">
    <h2>分标的绩效明细</h2>
    <table>
      <thead><tr><th>标的</th><th>笔数</th><th>成交额</th><th>SC (bps)</th><th>1s MO</th><th>5s MO</th><th>30s MO</th><th>60s MO</th></tr></thead>
      <tbody>{sym_rows}</tbody>
    </table>
  </div>

  <div class="two-col">
    <div class="panel">
      <h2>持仓动作归因 (position_effect)</h2>
      <table>
        <thead><tr><th>类别</th><th>笔数</th><th>成交额</th><th>SC</th><th>1s</th><th>5s</th><th>30s</th></tr></thead>
        <tbody>{eff_rows}</tbody>
      </table>
    </div>
    <div class="panel">
      <h2>风控与快锚防御</h2>
      <div class="badges">
        <span class="badge">Lighter 有效率: {dr['lighter_valid_pct']:.1f}%</span>
        <span class="badge">Jump 撤单: {dr['lighter_jump_cancels']}</span>
        <span class="badge">基差防御: {dr['basis_defends']}</span>
        <span class="badge">订单总数: {ol['orders_total']}</span>
        <span class="badge">成交率: {ol['order_fill_rate_pct']:.1f}%</span>
        <span class="badge">风控事件: {dr['risk_events_total']}</span>
      </div>
      <table style="margin-top:12px;">
        <thead><tr><th>撤单原因</th><th>次数</th></tr></thead>
        <tbody>{cancel_rows}</tbody>
      </table>
    </div>
  </div>

  <div class="panel">
    <h2>最近成交明细（最多展示最新 20 笔）</h2>
    <table>
      <thead><tr><th>Trade ID</th><th>标的</th><th>方向</th><th>价格</th><th>数量</th><th>名义额</th><th>SC (bps)</th><th>动作</th></tr></thead>
      <tbody>{recent_fills}</tbody>
    </table>
  </div>
</div>
</body>
</html>
"""
