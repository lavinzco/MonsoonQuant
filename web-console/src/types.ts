export interface OverviewResponse {
  ts_ms: number;
  critical_banners: string[];
  qfex: {
    online: boolean;
    last_snapshot_age_s: number | null;
    equity_usd: number | null;
    realised_pnl_usd: number | null;
    unrealised_pnl_usd: number | null;
    net_funding_usd: number | null;
    positions: Record<string, string | number>;
    fills_total: number;
    risk_events_total: number;
  };
  stop_loss: {
    start_equity: string | null;
    hour_start_equity: string | null;
    tripped_reason: string | null;
  } | null;
  risex_open: {
    closed_trades: number;
    net_pnl_usd: number;
    unresolved_positions: Record<string, unknown>;
    latest_event_utc: string | null;
  };
  webhooks: {
    trades_configured: boolean;
    alerts_configured: boolean;
    dual_channel: boolean;
  };
}

export interface TradeRow {
  id: string;
  ts_ms: number;
  strategy: string;
  venue: string;
  event: string;
  symbol: string;
  side: string;
  price: number;
  qty: number;
  notional_usd: number | null;
  fee_usd: number;
  net_usd: number | null;
  rtt_ms: number | null;
  slippage_bps: number | null;
  status: string;
}

export interface MarkoutResponse {
  equity_curve: Array<{
    ts_ms: number;
    equity_usd: number;
    drawdown_usd: number;
    realised_pnl_usd: number | null;
    net_funding_usd: number | null;
  }>;
  markout_buckets: Array<{
    bucket: string;
    m1_bps: number | null;
    m1_n: number;
    m5_bps: number | null;
    m5_n: number;
    m30_bps: number | null;
    m30_n: number;
  }>;
  per_symbol: Array<{
    symbol: string;
    fills: number;
    volume_usd: number;
    fees_usd: number;
  }>;
}

export interface AlertsResponse {
  alerts: Array<{
    id: string;
    ts_ms: number;
    source: string;
    event_type: string;
    symbol: string;
    severity: string;
    reason: string;
  }>;
  webhook_deliveries: Array<{
    ts_utc: string;
    channel: string;
    title: string;
    severity: string;
    ok: boolean;
    status_code: number;
    error: string;
  }>;
}
