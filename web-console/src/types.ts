export type ExecutionClass = "live" | "simulated";

export type ControlActionType =
  | "pause_open"
  | "reduce_only"
  | "exit_pair"
  | "resume_open"
  | "clear_reduce_only";

export type ControlStatus =
  | "accepted"
  | "executing"
  | "succeeded"
  | "failed"
  | "unknown";

export interface AccountBaselineRow {
  currency: string;
  baseline_balance_usd: number;
  basis: string;
  scope: string;
  baseline_ts_ms: number;
  cutoff_ts_ms: number;
}

export interface CurrencyLedgerTotals {
  trade_pnl_usd: number;
  fees_usd: number;
  settled_funding_usd: number;
  rebates_usd: number;
  transfers_usd: number;
  adjustments_usd: number;
  net_usd: number;
}

export interface AccountRiskSummary {
  account_key: string;
  environment: string;
  execution_class: ExecutionClass;
  venue: string;
  account_id: string;
  baselines: AccountBaselineRow[];
  ledger_by_currency: Record<string, CurrencyLedgerTotals>;
  reconcile_clean: boolean;
  new_risk_restricted: boolean;
  balance_status: string;
  discrepancies: Array<Record<string, unknown>>;
  checked_ms: number;
}

export interface StrategyPnlRow {
  strategy_instance_id: string;
  environment: string;
  execution_class: ExecutionClass;
  currency: string;
  trade_pnl_usd: number;
  fees_usd: number;
  settled_funding_usd: number;
  rebates_usd: number;
  net_realized_usd: number;
  pair_count: number;
  fill_count: number;
  settlement_count: number;
}

export interface ArbPairRow {
  pair_id: string;
  strategy_instance_id: string;
  run_id: string;
  symbol: string;
  environment: string;
  execution_class: ExecutionClass;
  long_venue: string;
  short_venue: string;
  long_account_id: string;
  short_account_id: string;
  long_qty: number;
  short_qty: number;
  net_exposure_qty: number;
  state: string;
  is_unhedged: boolean;
  unhedged_since_ms: number | null;
  unhedged_duration_ms: number;
  accrued_funding_usd: number;
  updated_ms: number;
}

export interface OperatorControlState {
  open_paused_global: boolean;
  paused_strategies: string[];
  paused_accounts: Array<Record<string, unknown> | string>;
  paused_strategy_accounts?: Array<[string, Record<string, unknown> | string]>;
  reduce_only_global: boolean;
  reduce_only_strategies: string[];
  reduce_only_accounts: Array<Record<string, unknown> | string>;
  reduce_only_strategy_accounts?: Array<[string, Record<string, unknown> | string]>;
  updated_ms: number;
}

export interface ArbOverviewResponse {
  ts_ms: number;
  db_available: boolean;
  data_ts_ms: number;
  data_age_ms: number | null;
  feed_status: {
    disconnected: boolean;
    recent_disconnects: Array<{
      seq: number;
      event_type: string;
      detail: string;
      ts_ms: number;
    }>;
  };
  stop_loss: {
    latched: boolean;
    latch_reason: string | null;
    latched_ms: number | null;
  };
  control_state: OperatorControlState;
  accounts: AccountRiskSummary[];
  strategies: StrategyPnlRow[];
  pairs: ArbPairRow[];
  unhedged_risk: {
    count: number;
    max_unhedged_ms: number;
    pairs: Array<{
      pair_id: string;
      symbol: string;
      net_exposure_qty: number;
      unhedged_duration_ms: number;
    }>;
  };
  reconcile_summary: {
    clean_accounts: number;
    restricted_accounts: number;
    active_locks: Array<{
      lock_key: string;
      reason: string;
      created_ms: number;
    }>;
    unattributed_count: number;
    unattributed_records: Array<Record<string, unknown>>;
  };
  critical_banners: string[];
}

export interface FillEvidenceRow {
  account_key: string;
  execution_class?: ExecutionClass;
  fill_id: string;
  strategy_instance_id?: string;
  client_order_id?: string | null;
  exchange_order_id?: string | null;
  pair_id: string | null;
  leg_id?: string;
  symbol: string;
  venue?: string;
  side: string;
  qty: number;
  price: number;
  fee_status: unknown;
  settle_ts_ms: number;
}

export interface FundingVoucherRow {
  account_key: string;
  execution_class?: ExecutionClass;
  settlement_id: string;
  symbol: string;
  currency: string;
  settle_ts_ms: number;
  raw_amount_usd: number;
  unattributed_amount_usd: number;
  rule_version: string;
  revision: number;
  raw_voucher_json: string;
}

export interface StrategySubLedgerRow {
  entry_id: string;
  account_key: string;
  source_event_type: string;
  source_event_id: string;
  pair_id: string;
  leg_id: string;
  symbol: string;
  currency: string;
  amount_usd: number;
  event_ts_ms: number;
  rule_version: string;
}

export interface StrategyTraceResponse {
  strategy_instance_id: string;
  pair_id_filter: string;
  subledger_entries: StrategySubLedgerRow[];
  fills: FillEvidenceRow[];
  funding_vouchers: FundingVoucherRow[];
}

export interface VouchersResponse {
  fills: FillEvidenceRow[];
  funding_vouchers: FundingVoucherRow[];
}

export interface OperatorControlScopePayload {
  allowed_actions: string[];
  allowed_environments: string[];
  allowed_strategies: string[];
  allowed_accounts: string[];
  allow_all_accounts: boolean;
}

export interface OperatorControlRequestPayload {
  request_id: string;
  operator: string;
  environment: string;
  scope: OperatorControlScopePayload;
  action:
    | { type: "pause_open"; strategy_instance_id?: string | null; account?: string | null }
    | { type: "reduce_only"; strategy_instance_id?: string | null; account?: string | null }
    | { type: "resume_open"; strategy_instance_id?: string | null; account?: string | null }
    | { type: "clear_reduce_only"; strategy_instance_id?: string | null; account?: string | null }
    | { type: "exit_pair"; pair_id: string; urgent_ioc: boolean };
  reason: string;
}

export interface OperatorControlReceipt {
  request_id: string;
  operator: string;
  action: Record<string, unknown>;
  status: ControlStatus;
  reason: string;
  detail: string;
  duplicate_of_existing?: boolean;
  accepted_ms: number;
  updated_ms: number;
}

export interface ControlsResponse {
  control_state: OperatorControlState;
  receipts: OperatorControlReceipt[];
}
