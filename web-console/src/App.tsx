import { useCallback, useEffect, useState } from "react";
import type {
  ArbOverviewResponse,
  ControlActionType,
  ControlStatus,
  ControlsResponse,
  OperatorControlReceipt,
  OperatorControlRequestPayload,
  StrategyTraceResponse,
  VouchersResponse,
} from "./types";

type Tab = "accounts" | "strategies" | "pairs" | "vouchers" | "controls";

function fmtTime(tsMs: number | null | undefined): string {
  if (!tsMs) return "-";
  return new Date(tsMs).toISOString().replace("T", " ").slice(0, 19);
}

function fmtUsd(v: number | null | undefined, digits = 4): string {
  if (v === null || v === undefined || Number.isNaN(v)) return "-";
  return `${v >= 0 ? "" : "-"}$${Math.abs(v).toFixed(digits)}`;
}

function controlStatusLabel(s: ControlStatus): string {
  switch (s) {
    case "accepted":
      return "已接收 (accepted)";
    case "executing":
      return "执行中 (executing)";
    case "succeeded":
      return "成功 (succeeded)";
    case "failed":
      return "失败 (failed)";
    case "unknown":
      return "状态未知 (unknown)";
  }
}

function controlStatusClass(s: ControlStatus): string {
  switch (s) {
    case "succeeded":
      return "ok";
    case "accepted":
    case "executing":
      return "info";
    case "unknown":
      return "warn";
    case "failed":
      return "err";
  }
}

function makeRequestId(prefix: string): string {
  return `${prefix}-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
}

export default function App() {
  const [tab, setTab] = useState<Tab>("accounts");
  const [sseLive, setSseLive] = useState(false);
  const [overview, setOverview] = useState<ArbOverviewResponse | null>(null);
  const [vouchers, setVouchers] = useState<VouchersResponse>({
    fills: [],
    funding_vouchers: [],
  });
  const [controls, setControls] = useState<ControlsResponse | null>(null);

  // Strategy PnL -> Fill & Funding Voucher traceability drawer state
  const [selectedStrategy, setSelectedStrategy] = useState<string | null>(null);
  const [trace, setTrace] = useState<StrategyTraceResponse | null>(null);
  const [traceLoading, setTraceLoading] = useState(false);

  // Voucher filters
  const [voucherPairFilter, setVoucherPairFilter] = useState("");
  const [voucherVenueFilter, setVoucherVenueFilter] = useState("");

  // Controlled operations form state (v2)
  const [operatorId, setOperatorId] = useState("ops-alice");
  const [operatorToken, setOperatorToken] = useState("");
  const [targetEnv, setTargetEnv] = useState("offline_sim");
  const [actionType, setActionType] = useState<ControlActionType>("pause_open");
  const [targetStrategyId, setTargetStrategyId] = useState("");
  const [targetAccount, setTargetAccount] = useState("");
  const [targetPairId, setTargetPairId] = useState("");
  const [urgentIoc, setUrgentIoc] = useState(true);
  const [reason, setReason] = useState("");
  const [requestId, setRequestId] = useState(() => makeRequestId("ctrl"));
  const [submitting, setSubmitting] = useState(false);
  const [submitFeedback, setSubmitFeedback] = useState<string>("");

  const refreshAll = useCallback(async () => {
    try {
      const vqs = new URLSearchParams({ limit: "200" });
      if (voucherPairFilter) vqs.set("pair_id", voucherPairFilter);
      if (voucherVenueFilter) vqs.set("venue", voucherVenueFilter);

      const [ovR, voR, ctR] = await Promise.all([
        fetch("/api/arb/overview"),
        fetch(`/api/arb/vouchers?${vqs.toString()}`),
        fetch("/api/arb/controls"),
      ]);
      if (ovR.ok) setOverview(await ovR.json());
      if (voR.ok) setVouchers(await voR.json());
      if (ctR.ok) setControls(await ctR.json());
    } catch {
      // Backend offline; SSE status badge reflects disconnected state
    }
  }, [voucherPairFilter, voucherVenueFilter]);

  const loadStrategyTrace = useCallback(
    async (strategyId: string, environment = "", currency = "") => {
      setSelectedStrategy(
        environment || currency
          ? `${strategyId} (${environment || "*"} / ${currency || "*"})`
          : strategyId
      );
      setTraceLoading(true);
      try {
        const qs = new URLSearchParams({ limit: "200" });
        if (environment) qs.set("environment", environment);
        if (currency) qs.set("currency", currency);
        const r = await fetch(
          `/api/arb/strategies/${encodeURIComponent(strategyId)}/trace?${qs.toString()}`
        );
        if (r.ok) {
          setTrace(await r.json());
        }
      } finally {
        setTraceLoading(false);
      }
    },
    []
  );

  useEffect(() => {
    refreshAll();
    const timer = setInterval(refreshAll, 5000);
    return () => clearInterval(timer);
  }, [refreshAll]);

  // SSE incremental updates + full real-state recovery on reconnect!
  useEffect(() => {
    const es = new EventSource("/api/stream");
    es.addEventListener("hello", (ev) => {
      setSseLive(true);
      try {
        const parsed = JSON.parse((ev as MessageEvent).data);
        if (parsed.arb_overview) setOverview(parsed.arb_overview);
        if (parsed.controls) {
          setControls((prev) => ({
            control_state: parsed.arb_overview?.control_state ?? prev?.control_state ?? {
              open_paused_global: false,
              paused_strategies: [],
              paused_accounts: [],
              reduce_only_global: false,
              reduce_only_strategies: [],
              reduce_only_accounts: [],
              updated_ms: 0,
            },
            receipts: parsed.controls,
          }));
        }
      } catch {
        refreshAll();
      }
    });
    es.addEventListener("heartbeat", () => setSseLive(true));
    es.addEventListener("arb_fill", () => refreshAll());
    es.addEventListener("arb_risk", () => refreshAll());
    es.addEventListener("control_update", (ev) => {
      try {
        const msg = JSON.parse((ev as MessageEvent).data);
        const rec: OperatorControlReceipt = msg.data ?? msg;
        setControls((prev) => {
          const existing = prev?.receipts ?? [];
          const next = [rec, ...existing.filter((x) => x.request_id !== rec.request_id)];
          return {
            control_state: prev?.control_state ?? overview?.control_state ?? {
              open_paused_global: false,
              paused_strategies: [],
              paused_accounts: [],
              reduce_only_global: false,
              reduce_only_strategies: [],
              reduce_only_accounts: [],
              updated_ms: 0,
            },
            receipts: next,
          };
        });
      } catch {
        refreshAll();
      }
    });
    es.onerror = () => setSseLive(false);
    return () => es.close();
  }, [refreshAll, overview?.control_state]);

  const submitControlAction = async () => {
    if (submitting) return;
    if (!operatorId.trim() || !reason.trim() || !requestId.trim()) {
      setSubmitFeedback("operator, request_id, and reason are required.");
      return;
    }
    if (actionType === "exit_pair" && !targetPairId.trim()) {
      setSubmitFeedback("exit_pair requires a target pair_id.");
      return;
    }

    setSubmitting(true);
    setSubmitFeedback(`Submitting ${actionType} [${requestId}]...`);
    try {
      const stratOpt = targetStrategyId.trim() || null;
      const acctOpt = targetAccount.trim() || null;
      const payload: OperatorControlRequestPayload = {
        request_id: requestId.trim(),
        operator: operatorId.trim(),
        environment: targetEnv.trim(),
        scope: {
          allowed_actions: [actionType],
          allowed_environments: [targetEnv.trim()],
          allowed_strategies: stratOpt ? [stratOpt] : ["*"],
          allowed_accounts: acctOpt ? [acctOpt] : [],
          allow_all_accounts: !acctOpt,
        },
        action:
          actionType === "exit_pair"
            ? { type: "exit_pair", pair_id: targetPairId.trim(), urgent_ioc: urgentIoc }
            : {
                type: actionType,
                strategy_instance_id: stratOpt,
                account: acctOpt,
              },
        reason: reason.trim(),
      };

      const headers: Record<string, string> = { "Content-Type": "application/json" };
      if (operatorToken.trim()) {
        headers["Authorization"] = `Bearer ${operatorToken.trim()}`;
      }
      const resp = await fetch("/api/arb/controls", {
        method: "POST",
        headers,
        body: JSON.stringify(payload),
      });
      const rec: OperatorControlReceipt = await resp.json();
      setSubmitFeedback(
        `${controlStatusLabel(rec.status)}${rec.duplicate_of_existing ? " [IDEMPOTENT REPLAY]" : ""} — ${rec.detail}`
      );
      refreshAll();
    } catch (err) {
      setSubmitFeedback(`Transport error (status unknown — reconnect to verify): ${String(err)}`);
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <div className="app">
      <div className="header">
        <div>
          <div className="title">MonsoonQuant Funding-Arb Console</div>
          <div className="subtitle">
            v1 Read-Only Ledger & Voucher Traceability · v2 Idempotent Controlled Operations
          </div>
        </div>
        <div style={{ display: "flex", gap: 8, alignItems: "center", flexWrap: "wrap" }}>
          <span className="badge">
            Data TS: {overview?.data_ts_ms ? fmtTime(overview.data_ts_ms) : "-"}
            {overview?.data_age_ms !== null && overview?.data_age_ms !== undefined
              ? ` (${Math.round(overview.data_age_ms / 1000)}s ago)`
              : ""}
          </span>
          <span className={`badge ${overview?.feed_status.disconnected ? "err" : "ok"}`}>
            {overview?.feed_status.disconnected ? "FEED DISCONNECT EVENTS" : "FEED OK"}
          </span>
          <span className={`badge ${sseLive ? "ok" : "err"}`}>
            {sseLive ? "● SSE LIVE" : "○ SSE RECONNECTING"}
          </span>
        </div>
      </div>

      {overview?.critical_banners.map((msg, i) => (
        <div className="banner" key={i}>
          ⚠ {msg}
        </div>
      ))}

      <div className="grid">
        <div className="card">
          <div className="card-label">Accounts & Reconcile</div>
          <div className="card-value">
            {overview?.accounts.length ?? 0} Accounts
          </div>
          <div className="card-sub">
            Clean: {overview?.reconcile_summary.clean_accounts ?? 0} · Restricted:{" "}
            {overview?.reconcile_summary.restricted_accounts ?? 0} · Locks:{" "}
            {overview?.reconcile_summary.active_locks.length ?? 0} · Unattributed:{" "}
            {overview?.reconcile_summary.unattributed_count ?? 0}
          </div>
        </div>
        <div className="card">
          <div className="card-label">Unhedged Risk</div>
          <div
            className={`card-value ${
              (overview?.unhedged_risk.count ?? 0) > 0 ? "neg" : "pos"
            }`}
          >
            {overview?.unhedged_risk.count ?? 0} Pair(s)
          </div>
          <div className="card-sub">
            Max Unhedged Duration: {overview?.unhedged_risk.max_unhedged_ms ?? 0} ms
          </div>
        </div>
        <div className="card">
          <div className="card-label">Risk & Control Gates</div>
          <div className="card-value">
            {(() => {
              const cs = overview?.control_state;
              const scopedRoCount =
                (cs?.reduce_only_strategies.length ?? 0) +
                (cs?.reduce_only_accounts.length ?? 0) +
                (cs?.reduce_only_strategy_accounts?.length ?? 0);
              const scopedPauseCount =
                (cs?.paused_strategies.length ?? 0) +
                (cs?.paused_accounts.length ?? 0) +
                (cs?.paused_strategy_accounts?.length ?? 0);
              if (overview?.stop_loss.latched) return "STOP-LOSS LATCHED";
              if (cs?.reduce_only_global) return "REDUCE-ONLY (GLOBAL)";
              if (scopedRoCount > 0) return `SCOPED REDUCE-ONLY (${scopedRoCount})`;
              if (cs?.open_paused_global) return "OPEN PAUSED (GLOBAL)";
              if (scopedPauseCount > 0) return `SCOPED PAUSED (${scopedPauseCount})`;
              return "NORMAL";
            })()}
          </div>
          <div className="card-sub">
            Stop-Loss: {overview?.stop_loss.latch_reason ?? "CLEAR"}
          </div>
        </div>
      </div>

      <div className="tabs">
        <button
          className={`tab ${tab === "accounts" ? "active" : ""}`}
          onClick={() => setTab("accounts")}
        >
          Accounts & Risk ({overview?.accounts.length ?? 0})
        </button>
        <button
          className={`tab ${tab === "strategies" ? "active" : ""}`}
          onClick={() => setTab("strategies")}
        >
          Strategy PnL ({overview?.strategies.length ?? 0})
        </button>
        <button
          className={`tab ${tab === "pairs" ? "active" : ""}`}
          onClick={() => setTab("pairs")}
        >
          Arb Pairs ({overview?.pairs.length ?? 0})
        </button>
        <button
          className={`tab ${tab === "vouchers" ? "active" : ""}`}
          onClick={() => setTab("vouchers")}
        >
          Fills & Funding Vouchers ({vouchers.fills.length}/{vouchers.funding_vouchers.length})
        </button>
        <button
          className={`tab ${tab === "controls" ? "active" : ""}`}
          onClick={() => setTab("controls")}
        >
          Controlled Ops ({controls?.receipts.length ?? 0})
        </button>
      </div>

      {tab === "accounts" && (
        <div className="card">
          <div className="section-title" style={{ marginTop: 0 }}>
            Account Balances, General Ledger & Reconciliation
          </div>
          <table>
            <thead>
              <tr>
                <th>Account Key</th>
                <th>Class</th>
                <th>Baseline (USD)</th>
                <th>Ledger Net (USD)</th>
                <th>Settled Funding</th>
                <th>Fees</th>
                <th>Reconcile</th>
                <th>Checked (UTC)</th>
              </tr>
            </thead>
            <tbody>
              {(overview?.accounts ?? []).map((a) => {
                const usdLedger = a.ledger_by_currency["USD"];
                const usdBase = a.baselines.find((b) => b.currency === "USD");
                return (
                  <tr key={a.account_key}>
                    <td className="mono">{a.account_key}</td>
                    <td>
                      <span className={`badge ${a.execution_class === "live" ? "ok" : "warn"}`}>
                        {a.execution_class}
                      </span>
                    </td>
                    <td className="mono">{fmtUsd(usdBase?.baseline_balance_usd, 2)}</td>
                    <td className={`mono ${(usdLedger?.net_usd ?? 0) >= 0 ? "pos" : "neg"}`}>
                      {fmtUsd(usdLedger?.net_usd, 4)}
                    </td>
                    <td className="mono">{fmtUsd(usdLedger?.settled_funding_usd, 4)}</td>
                    <td className="mono">{fmtUsd(usdLedger?.fees_usd, 4)}</td>
                    <td>
                      <span className={`badge ${a.reconcile_clean ? "ok" : "err"}`}>
                        {a.reconcile_clean ? "CLEAN" : `RESTRICTED (${a.discrepancies.length})`}
                      </span>
                    </td>
                    <td className="mono">{fmtTime(a.checked_ms)}</td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}

      {tab === "strategies" && (
        <>
          <div className="card">
            <div className="section-title" style={{ marginTop: 0 }}>
              Strategy Sub-Ledger PnL (Click any row to trace fills & funding vouchers)
            </div>
            <table>
              <thead>
                <tr>
                  <th>Strategy Instance</th>
                  <th>Class</th>
                  <th>Currency</th>
                  <th>Trade PnL</th>
                  <th>Fees</th>
                  <th>Settled Funding</th>
                  <th>Net Realized</th>
                  <th>Pairs / Fills / Settlements</th>
                  <th>Trace</th>
                </tr>
              </thead>
              <tbody>
                {(overview?.strategies ?? []).map((s) => (
                  <tr
                    key={`${s.environment}:${s.strategy_instance_id}:${s.currency}`}
                    style={{ cursor: "pointer" }}
                    onClick={() =>
                      loadStrategyTrace(s.strategy_instance_id, s.environment, s.currency)
                    }
                  >
                    <td className="mono">{s.strategy_instance_id}</td>
                    <td>
                      <span className={`badge ${s.execution_class === "live" ? "ok" : "warn"}`}>
                        {s.execution_class}
                      </span>
                    </td>
                    <td className="mono">{s.currency}</td>
                    <td className="mono">{fmtUsd(s.trade_pnl_usd, 4)}</td>
                    <td className="mono">{fmtUsd(s.fees_usd, 4)}</td>
                    <td className="mono">{fmtUsd(s.settled_funding_usd, 4)}</td>
                    <td className={`mono ${s.net_realized_usd >= 0 ? "pos" : "neg"}`}>
                      {fmtUsd(s.net_realized_usd, 4)}
                    </td>
                    <td className="mono">
                      {s.pair_count} / {s.fill_count} / {s.settlement_count}
                    </td>
                    <td>
                      <button
                        className="btn secondary"
                        onClick={(e) => {
                          e.stopPropagation();
                          loadStrategyTrace(s.strategy_instance_id, s.environment, s.currency);
                        }}
                      >
                        Trace
                      </button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>

          {selectedStrategy && (
            <div className="card trace-panel" style={{ marginTop: 14 }}>
              <div className="section-title" style={{ marginTop: 0 }}>
                PnL Evidence Trace · <span className="mono">{selectedStrategy}</span>
                {traceLoading ? " (loading...)" : ""}
              </div>
              <div className="section-title">Dual-Leg Fills ({trace?.fills.length ?? 0})</div>
              <table>
                <thead>
                  <tr>
                    <th>Time</th>
                    <th>Account</th>
                    <th>Fill ID</th>
                    <th>Pair</th>
                    <th>Side</th>
                    <th>Qty</th>
                    <th>Price</th>
                  </tr>
                </thead>
                <tbody>
                  {(trace?.fills ?? []).map((f) => (
                    <tr key={`${f.account_key}:${f.fill_id}`}>
                      <td className="mono">{fmtTime(f.settle_ts_ms)}</td>
                      <td className="mono">{f.account_key}</td>
                      <td className="mono">{f.fill_id}</td>
                      <td className="mono">{f.pair_id ?? "-"}</td>
                      <td>{f.side}</td>
                      <td className="mono">{f.qty}</td>
                      <td className="mono">{f.price}</td>
                    </tr>
                  ))}
                </tbody>
              </table>

              <div className="section-title">
                Funding Settlement Vouchers ({trace?.funding_vouchers.length ?? 0})
              </div>
              <table>
                <thead>
                  <tr>
                    <th>Settle Time</th>
                    <th>Account</th>
                    <th>Settlement ID</th>
                    <th>Raw Amount</th>
                    <th>Unattributed</th>
                    <th>Rev</th>
                    <th>Raw Voucher</th>
                  </tr>
                </thead>
                <tbody>
                  {(trace?.funding_vouchers ?? []).map((v) => (
                    <tr key={`${v.account_key}:${v.settlement_id}`}>
                      <td className="mono">{fmtTime(v.settle_ts_ms)}</td>
                      <td className="mono">{v.account_key}</td>
                      <td className="mono">{v.settlement_id}</td>
                      <td className="mono">{fmtUsd(v.raw_amount_usd, 4)}</td>
                      <td className="mono">{fmtUsd(v.unattributed_amount_usd, 4)}</td>
                      <td className="mono">v{v.revision}</td>
                      <td className="mono" style={{ maxWidth: 320, overflow: "hidden", textOverflow: "ellipsis" }}>
                        {v.raw_voucher_json}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </>
      )}

      {tab === "pairs" && (
        <div className="card">
          <div className="section-title" style={{ marginTop: 0 }}>
            Arbitrage Pairs & Unhedged Exposure
          </div>
          <table>
            <thead>
              <tr>
                <th>Pair ID</th>
                <th>Strategy</th>
                <th>Long Leg</th>
                <th>Short Leg</th>
                <th>Net Exp Qty</th>
                <th>Unhedged (ms)</th>
                <th>Accrued Funding</th>
                <th>State</th>
              </tr>
            </thead>
            <tbody>
              {(overview?.pairs ?? []).map((p) => (
                <tr key={p.pair_id}>
                  <td className="mono">{p.pair_id}</td>
                  <td className="mono">{p.strategy_instance_id}</td>
                  <td className="mono">
                    {p.long_venue} ({p.long_qty})
                  </td>
                  <td className="mono">
                    {p.short_venue} ({p.short_qty})
                  </td>
                  <td className={`mono ${p.is_unhedged ? "neg" : "pos"}`}>
                    {p.net_exposure_qty}
                  </td>
                  <td className={`mono ${p.unhedged_duration_ms > 0 ? "neg" : ""}`}>
                    {p.unhedged_duration_ms}
                  </td>
                  <td className="mono">{fmtUsd(p.accrued_funding_usd, 4)}</td>
                  <td>
                    <span className={`badge ${p.is_unhedged ? "err" : "ok"}`}>{p.state}</span>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}

      {tab === "vouchers" && (
        <div className="card">
          <div className="filters">
            <input
              placeholder="Filter pair_id"
              value={voucherPairFilter}
              onChange={(e) => setVoucherPairFilter(e.target.value)}
            />
            <input
              placeholder="Filter venue (bulk, lighter...)"
              value={voucherVenueFilter}
              onChange={(e) => setVoucherVenueFilter(e.target.value)}
            />
            <button className="btn secondary" onClick={refreshAll}>
              Refresh
            </button>
          </div>
          <div className="section-title">Dual-Leg Fills ({vouchers.fills.length})</div>
          <table>
            <thead>
              <tr>
                <th>Time</th>
                <th>Account</th>
                <th>Fill ID</th>
                <th>Strategy</th>
                <th>Pair</th>
                <th>Side</th>
                <th>Qty</th>
                <th>Price</th>
              </tr>
            </thead>
            <tbody>
              {vouchers.fills.map((f) => (
                <tr key={`${f.account_key}:${f.fill_id}`}>
                  <td className="mono">{fmtTime(f.settle_ts_ms)}</td>
                  <td className="mono">{f.account_key}</td>
                  <td className="mono">{f.fill_id}</td>
                  <td className="mono">{f.strategy_instance_id ?? "-"}</td>
                  <td className="mono">{f.pair_id ?? "-"}</td>
                  <td>{f.side}</td>
                  <td className="mono">{f.qty}</td>
                  <td className="mono">{f.price}</td>
                </tr>
              ))}
            </tbody>
          </table>

          <div className="section-title">Funding Vouchers ({vouchers.funding_vouchers.length})</div>
          <table>
            <thead>
              <tr>
                <th>Time</th>
                <th>Account</th>
                <th>Settlement ID</th>
                <th>Symbol</th>
                <th>Raw Amount</th>
                <th>Unattributed</th>
                <th>Raw JSON</th>
              </tr>
            </thead>
            <tbody>
              {vouchers.funding_vouchers.map((v) => (
                <tr key={`${v.account_key}:${v.settlement_id}`}>
                  <td className="mono">{fmtTime(v.settle_ts_ms)}</td>
                  <td className="mono">{v.account_key}</td>
                  <td className="mono">{v.settlement_id}</td>
                  <td className="mono">{v.symbol}</td>
                  <td className="mono">{fmtUsd(v.raw_amount_usd, 4)}</td>
                  <td className="mono">{fmtUsd(v.unattributed_amount_usd, 4)}</td>
                  <td className="mono">{v.raw_voucher_json}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}

      {tab === "controls" && (
        <>
          <div className="card">
            <div className="section-title" style={{ marginTop: 0 }}>
              v2 Controlled Operations (Rust Core Validated · Idempotent by request_id)
            </div>
            <div className="filters" style={{ flexWrap: "wrap" }}>
              <input
                placeholder="Operator ID"
                value={operatorId}
                onChange={(e) => setOperatorId(e.target.value)}
              />
              <input
                type="password"
                placeholder="Bearer Token"
                value={operatorToken}
                onChange={(e) => setOperatorToken(e.target.value)}
              />
              <select value={targetEnv} onChange={(e) => setTargetEnv(e.target.value)}>
                <option value="offline_sim">offline_sim</option>
                <option value="paper">paper</option>
                <option value="mainnet_live">mainnet_live</option>
              </select>
              <select
                value={actionType}
                onChange={(e) => setActionType(e.target.value as ControlActionType)}
              >
                <option value="pause_open">pause_open (暂停开仓)</option>
                <option value="resume_open">resume_open (恢复开仓)</option>
                <option value="reduce_only">reduce_only (仅减仓)</option>
                <option value="clear_reduce_only">clear_reduce_only (解除仅减仓)</option>
                <option value="exit_pair">exit_pair (退出指定配对)</option>
              </select>
              {actionType !== "exit_pair" && (
                <>
                  <input
                    placeholder="Optional strategy_instance_id"
                    value={targetStrategyId}
                    onChange={(e) => setTargetStrategyId(e.target.value)}
                  />
                  <input
                    placeholder="Optional account (env:venue:acct)"
                    value={targetAccount}
                    onChange={(e) => setTargetAccount(e.target.value)}
                  />
                </>
              )}
              {actionType === "exit_pair" && (
                <>
                  <input
                    placeholder="Target pair_id (e.g. SOL:bulk:lighter)"
                    value={targetPairId}
                    onChange={(e) => setTargetPairId(e.target.value)}
                  />
                  <label style={{ fontSize: 12 }}>
                    <input
                      type="checkbox"
                      checked={urgentIoc}
                      onChange={(e) => setUrgentIoc(e.target.checked)}
                    />{" "}
                    urgent_ioc
                  </label>
                </>
              )}
              <input
                placeholder="Reason (required)"
                value={reason}
                onChange={(e) => setReason(e.target.value)}
              />
              <input
                className="mono"
                placeholder="request_id"
                value={requestId}
                onChange={(e) => setRequestId(e.target.value)}
              />
              <button
                className="btn secondary"
                onClick={() => setRequestId(makeRequestId(actionType))}
              >
                New Request ID
              </button>
              <button className="btn" disabled={submitting} onClick={submitControlAction}>
                {submitting ? "Submitting..." : "Submit Control"}
              </button>
            </div>
            {submitFeedback && (
              <div className="card-sub mono" style={{ marginTop: 8 }}>
                {submitFeedback}
              </div>
            )}
          </div>

          <div className="card" style={{ marginTop: 14 }}>
            <div className="section-title" style={{ marginTop: 0 }}>
              Control Request Receipts (5-State Lifecycle · Restored on SSE Reconnect)
            </div>
            <table>
              <thead>
                <tr>
                  <th>Updated (UTC)</th>
                  <th>Request ID</th>
                  <th>Operator</th>
                  <th>Action</th>
                  <th>Status</th>
                  <th>Reason</th>
                  <th>Detail</th>
                </tr>
              </thead>
              <tbody>
                {(controls?.receipts ?? []).map((r) => (
                  <tr key={r.request_id}>
                    <td className="mono">{fmtTime(r.updated_ms)}</td>
                    <td className="mono">{r.request_id}</td>
                    <td className="mono">{r.operator}</td>
                    <td className="mono">{JSON.stringify(r.action)}</td>
                    <td>
                      <span className={`badge ${controlStatusClass(r.status)}`}>
                        {controlStatusLabel(r.status)}
                      </span>
                    </td>
                    <td>{r.reason}</td>
                    <td className="mono">{r.detail}</td>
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
