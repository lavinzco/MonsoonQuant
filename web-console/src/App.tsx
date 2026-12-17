import { useCallback, useEffect, useState } from "react";
import {
  Bar,
  BarChart,
  CartesianGrid,
  Line,
  LineChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import type { AlertsResponse, MarkoutResponse, OverviewResponse, TradeRow } from "./types";

type Tab = "overview" | "trades" | "markout" | "alerts";

function fmtTime(tsMs: number): string {
  if (!tsMs) return "-";
  return new Date(tsMs).toISOString().replace("T", " ").slice(0, 19);
}

function fmtUsd(v: number | null | undefined, digits = 2): string {
  if (v === null || v === undefined || Number.isNaN(v)) return "-";
  return `${v >= 0 ? "" : "-"}$${Math.abs(v).toFixed(digits)}`;
}

export default function App() {
  const [tab, setTab] = useState<Tab>("overview");
  const [sseLive, setSseLive] = useState(false);
  const [overview, setOverview] = useState<OverviewResponse | null>(null);
  const [trades, setTrades] = useState<TradeRow[]>([]);
  const [markout, setMarkout] = useState<MarkoutResponse | null>(null);
  const [alerts, setAlerts] = useState<AlertsResponse | null>(null);
  const [strategyFilter, setStrategyFilter] = useState("");
  const [symbolFilter, setSymbolFilter] = useState("");
  const [testMsg, setTestMsg] = useState("");

  const refreshAll = useCallback(async () => {
    try {
      const qs = new URLSearchParams({ limit: "150" });
      if (strategyFilter) qs.set("strategy", strategyFilter);
      if (symbolFilter) qs.set("symbol", symbolFilter);

      const [ovR, trR, moR, alR] = await Promise.all([
        fetch("/api/overview"),
        fetch(`/api/trades?${qs.toString()}`),
        fetch("/api/markout"),
        fetch("/api/alerts"),
      ]);
      if (ovR.ok) setOverview(await ovR.json());
      if (trR.ok) setTrades((await trR.json()).trades ?? []);
      if (moR.ok) setMarkout(await moR.json());
      if (alR.ok) setAlerts(await alR.json());
    } catch {
      // Backend offline; SSE status reflects connection state
    }
  }, [strategyFilter, symbolFilter]);

  useEffect(() => {
    refreshAll();
    const timer = setInterval(refreshAll, 5000);
    return () => clearInterval(timer);
  }, [refreshAll]);

  useEffect(() => {
    const es = new EventSource("/api/stream");
    es.addEventListener("hello", () => setSseLive(true));
    es.addEventListener("heartbeat", () => setSseLive(true));
    es.addEventListener("trade", () => refreshAll());
    es.addEventListener("alert", () => refreshAll());
    es.onerror = () => setSseLive(false);
    return () => es.close();
  }, [refreshAll]);

  const sendTestWebhook = async (channel: "trades" | "alerts") => {
    setTestMsg(`Sending test to ${channel}...`);
    try {
      const r = await fetch(`/api/webhook/test?channel=${channel}`, { method: "POST" });
      const d = await r.json();
      setTestMsg(
        d.delivery?.ok
          ? `Sent to Discord (${channel}) [HTTP ${d.delivery.status_code}]`
          : `Failed (${channel}): ${d.delivery?.error || d.delivery?.status_code}`
      );
      refreshAll();
    } catch (e) {
      setTestMsg(`Request error: ${String(e)}`);
    }
  };

  return (
    <div className="app">
      <div className="header">
        <div>
          <div className="title">MonsoonQuant Live Console</div>
          <div className="subtitle">Read-Only Observability & Trade Evidence · QFEX ALO + RISEx↔Arcus US Open</div>
        </div>
        <div style={{ display: "flex", gap: 8, alignItems: "center" }}>
          <span className={`badge ${sseLive ? "ok" : "err"}`}>
            {sseLive ? "● SSE LIVE" : "○ SSE OFFLINE"}
          </span>
          <span className={`badge ${overview?.webhooks.alerts_configured ? "ok" : "warn"}`}>
            {overview?.webhooks.dual_channel
              ? "Discord: Dual Webhook"
              : overview?.webhooks.alerts_configured
              ? "Discord: Single Webhook"
              : "Discord: Unconfigured"}
          </span>
        </div>
      </div>

      {overview?.critical_banners.map((msg, i) => (
        <div className="banner" key={i}>
          ⚠ {msg}
        </div>
      ))}

      <div className="tabs">
        <button className={`tab ${tab === "overview" ? "active" : ""}`} onClick={() => setTab("overview")}>
          Overview
        </button>
        <button className={`tab ${tab === "trades" ? "active" : ""}`} onClick={() => setTab("trades")}>
          Trades & Orders ({trades.length})
        </button>
        <button className={`tab ${tab === "markout" ? "active" : ""}`} onClick={() => setTab("markout")}>
          Markout & Attribution
        </button>
        <button className={`tab ${tab === "alerts" ? "active" : ""}`} onClick={() => setTab("alerts")}>
          Alerts & Discord ({alerts?.alerts.length ?? 0})
        </button>
      </div>

      {tab === "overview" && (
        <>
          <div className="grid">
            <div className="card">
              <div className="card-label">QFEX Mainnet Equity</div>
              <div className="card-value">{fmtUsd(overview?.qfex.equity_usd, 4)}</div>
              <div className="card-sub">
                Status: {overview?.qfex.online ? "ONLINE" : "OFFLINE"} · Age:{" "}
                {overview?.qfex.last_snapshot_age_s ?? "-"}s · Fills: {overview?.qfex.fills_total ?? 0}
              </div>
            </div>
            <div className="card">
              <div className="card-label">QFEX Rolling Stop-Loss Peaks</div>
              <div className="card-value">
                1h: {overview?.stop_loss?.hour_start_equity ?? "-"} / 24h:{" "}
                {overview?.stop_loss?.start_equity ?? "-"}
              </div>
              <div className="card-sub">
                Latch: {overview?.stop_loss?.tripped_reason ?? "CLEAR"}
              </div>
            </div>
            <div className="card">
              <div className="card-label">RISEx ↔ Arcus US Open Net PnL</div>
              <div
                className={`card-value ${
                  (overview?.risex_open.net_pnl_usd ?? 0) >= 0 ? "pos" : "neg"
                }`}
              >
                {fmtUsd(overview?.risex_open.net_pnl_usd, 4)}
              </div>
              <div className="card-sub">
                Closed pairs: {overview?.risex_open.closed_trades ?? 0} · Last:{" "}
                {overview?.risex_open.latest_event_utc ?? "none"}
              </div>
            </div>
          </div>

          <div className="card">
            <div className="section-title" style={{ marginTop: 0 }}>
              QFEX Open Positions
            </div>
            <table>
              <thead>
                <tr>
                  <th>Symbol</th>
                  <th>Position Qty</th>
                </tr>
              </thead>
              <tbody>
                {Object.entries(overview?.qfex.positions ?? {}).length === 0 ? (
                  <tr>
                    <td colSpan={2} style={{ color: "var(--muted)" }}>
                      Flat (no open positions)
                    </td>
                  </tr>
                ) : (
                  Object.entries(overview?.qfex.positions ?? {}).map(([sym, qty]) => (
                    <tr key={sym}>
                      <td className="mono">{sym}</td>
                      <td className="mono">{String(qty)}</td>
                    </tr>
                  ))
                )}
              </tbody>
            </table>
          </div>
        </>
      )}

      {tab === "trades" && (
        <div className="card">
          <div className="filters">
            <select value={strategyFilter} onChange={(e) => setStrategyFilter(e.target.value)}>
              <option value="">All Strategies</option>
              <option value="qfex">qfex-rwa-mm</option>
              <option value="risex">risex-arcus-open</option>
            </select>
            <input
              placeholder="Filter symbol (e.g. NVDA, NBIS)"
              value={symbolFilter}
              onChange={(e) => setSymbolFilter(e.target.value)}
            />
            <button className="btn secondary" onClick={refreshAll}>
              Refresh
            </button>
          </div>
          <table>
            <thead>
              <tr>
                <th>Time (UTC)</th>
                <th>Strategy</th>
                <th>Venue</th>
                <th>Event</th>
                <th>Symbol</th>
                <th>Side</th>
                <th>Price</th>
                <th>Qty</th>
                <th>Fee</th>
                <th>Net PnL</th>
                <th>RTT / Slip</th>
                <th>Status</th>
              </tr>
            </thead>
            <tbody>
              {trades.map((t) => (
                <tr key={t.id}>
                  <td className="mono">{fmtTime(t.ts_ms)}</td>
                  <td>{t.strategy}</td>
                  <td>{t.venue}</td>
                  <td>{t.event}</td>
                  <td className="mono">{t.symbol}</td>
                  <td className={t.side.includes("BUY") || t.side.includes("LONG") ? "pos" : "neg"}>
                    {t.side}
                  </td>
                  <td className="mono">{t.price > 0 ? t.price.toFixed(4) : "-"}</td>
                  <td className="mono">{t.qty}</td>
                  <td className="mono">${t.fee_usd.toFixed(4)}</td>
                  <td className={`mono ${(t.net_usd ?? 0) >= 0 ? "pos" : "neg"}`}>
                    {t.net_usd === null ? "-" : fmtUsd(t.net_usd, 4)}
                  </td>
                  <td className="mono">
                    {t.rtt_ms !== null ? `${t.rtt_ms.toFixed(0)}ms` : "-"}{" "}
                    {t.slippage_bps !== null ? `/ ${t.slippage_bps.toFixed(1)}bp` : ""}
                  </td>
                  <td>{t.status}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}

      {tab === "markout" && (
        <>
          <div className="grid">
            <div className="card" style={{ height: 300 }}>
              <div className="card-label" style={{ marginBottom: 8 }}>
                QFEX Equity Curve (USD)
              </div>
              <ResponsiveContainer width="100%" height={240}>
                <LineChart data={markout?.equity_curve ?? []}>
                  <CartesianGrid stroke="#1f2937" strokeDasharray="3 3" />
                  <XAxis dataKey="ts_ms" tickFormatter={(v) => new Date(v).toISOString().slice(11, 16)} stroke="#9ca3af" />
                  <YAxis domain={["auto", "auto"]} stroke="#9ca3af" />
                  <Tooltip labelFormatter={(v) => fmtTime(Number(v))} />
                  <Line type="monotone" dataKey="equity_usd" stroke="#10b981" dot={false} strokeWidth={2} />
                </LineChart>
              </ResponsiveContainer>
            </div>

            <div className="card" style={{ height: 300 }}>
              <div className="card-label" style={{ marginBottom: 8 }}>
                Opening vs Reducing Markout (bps)
              </div>
              <ResponsiveContainer width="100%" height={240}>
                <BarChart data={markout?.markout_buckets ?? []}>
                  <CartesianGrid stroke="#1f2937" strokeDasharray="3 3" />
                  <XAxis dataKey="bucket" stroke="#9ca3af" />
                  <YAxis stroke="#9ca3af" />
                  <Tooltip />
                  <Bar dataKey="m1_bps" name="M1 (bps)" fill="#3b82f6" />
                  <Bar dataKey="m5_bps" name="M5 (bps)" fill="#10b981" />
                  <Bar dataKey="m30_bps" name="M30 (bps)" fill="#f59e0b" />
                </BarChart>
              </ResponsiveContainer>
            </div>
          </div>

          <div className="card">
            <div className="section-title" style={{ marginTop: 0 }}>
              Per-Symbol Volume & Fees
            </div>
            <table>
              <thead>
                <tr>
                  <th>Symbol</th>
                  <th>Fills</th>
                  <th>Volume (USD)</th>
                  <th>Fees (USD)</th>
                </tr>
              </thead>
              <tbody>
                {(markout?.per_symbol ?? []).map((r) => (
                  <tr key={r.symbol}>
                    <td className="mono">{r.symbol}</td>
                    <td className="mono">{r.fills}</td>
                    <td className="mono">${r.volume_usd.toFixed(2)}</td>
                    <td className="mono">${r.fees_usd.toFixed(4)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </>
      )}

      {tab === "alerts" && (
        <>
          <div className="card" style={{ marginBottom: 16 }}>
            <div style={{ display: "flex", gap: 10, alignItems: "center", flexWrap: "wrap" }}>
              <button className="btn" onClick={() => sendTestWebhook("trades")}>
                Test Discord (Trades Channel)
              </button>
              <button className="btn secondary" onClick={() => sendTestWebhook("alerts")}>
                Test Discord (Alerts Channel)
              </button>
              {testMsg && <span className="mono" style={{ fontSize: 12 }}>{testMsg}</span>}
            </div>
          </div>

          <div className="card" style={{ marginBottom: 16 }}>
            <div className="section-title" style={{ marginTop: 0 }}>
              Risk & Execution Alerts
            </div>
            <table>
              <thead>
                <tr>
                  <th>Time (UTC)</th>
                  <th>Source</th>
                  <th>Severity</th>
                  <th>Symbol</th>
                  <th>Type</th>
                  <th>Reason</th>
                </tr>
              </thead>
              <tbody>
                {(alerts?.alerts ?? []).map((a) => (
                  <tr key={a.id}>
                    <td className="mono">{fmtTime(a.ts_ms)}</td>
                    <td>{a.source}</td>
                    <td className={a.severity === "CRITICAL" ? "neg" : ""}>{a.severity}</td>
                    <td className="mono">{a.symbol}</td>
                    <td className="mono">{a.event_type}</td>
                    <td>{a.reason}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>

          <div className="card">
            <div className="section-title" style={{ marginTop: 0 }}>
              Recent Discord Webhook Deliveries
            </div>
            <table>
              <thead>
                <tr>
                  <th>Time (UTC)</th>
                  <th>Channel</th>
                  <th>Title</th>
                  <th>Status</th>
                  <th>Detail</th>
                </tr>
              </thead>
              <tbody>
                {(alerts?.webhook_deliveries ?? []).map((d, i) => (
                  <tr key={i}>
                    <td className="mono">{d.ts_utc}</td>
                    <td>{d.channel}</td>
                    <td>{d.title}</td>
                    <td className={d.ok ? "pos" : "neg"}>{d.ok ? `OK (${d.status_code})` : `FAIL (${d.status_code})`}</td>
                    <td className="mono">{d.error || "-"}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </>
      )}
    </div>
  );
}
