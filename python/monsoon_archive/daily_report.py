"""
Per-Pair Daily Report & Exact Rust General-Ledger Reconciliation.

Features:
- Uses exact 1e8 fixed-point integer arithmetic matching `trading-core::fixed` (zero float drift).
- Strictly separates simulated (`offline_sim`/`paper`/`default`) vs real (`mainnet_live`) stats.
- Reports per-pair:
  - dual-leg realized trade PnL (`trade_pnl_usd`)
  - trading fees (`fees_usd`) & rebates (`rebates_usd`)
  - settled funding (`settled_funding_usd`)
  - same-timestamp unrealized PnL (`unrealized_pnl_usd` at `valuation_ts_ms`)
  - net exposure (`net_exposure_qty`, `net_exposure_usd`)
  - exact unhedged duration (`unhedged_duration_ms`)
  - raw voucher links (`fill_id`, `settlement_id`, `entry_id`, `raw_voucher_ref`)
- Reconciles the generated report against Rust `trading-core` SQLite general ledger for the
  exact same time window, currency, execution class, and valuation timestamp, tracing any
  discrepancy directly back to the originating raw event IDs.
"""
from __future__ import annotations

import json
import sqlite3
from collections import defaultdict, deque
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from .archiver import (
    FIXED_SCALE,
    MarketAndTradeArchiver,
    _open_sqlite_ro,
    classify_execution_class,
    decimal_from_raw,
)


def _mul_div_scale(a: int, b: int) -> int:
    """Exact Rust-compatible truncated integer `(a * b) / SCALE`."""
    prod = a * b
    if prod >= 0:
        return prod // FIXED_SCALE
    return -((-prod) // FIXED_SCALE)


def _fmt_usd(raw: int | None) -> str | None:
    if raw is None:
        return None
    return f"{decimal_from_raw(raw):.8f}"


@dataclass
class VoucherLink:
    event_type: str  # "trade_fill" | "fee" | "funding_settlement" | "rebate"
    account_key: str  # "env:venue:account_id"
    source_event_id: str  # raw fill_id or settlement_id
    subledger_entry_id: str
    event_ts_ms: int
    amount_raw: int
    raw_voucher_present: bool
    voucher_ref: str  # canonical pointer e.g. "funding_allocations://env/venue/account/settlement_id"


@dataclass
class PairDailyRow:
    execution_class: str  # "live" | "simulated"
    environment: str
    strategy_instance_id: str
    pair_id: str
    symbol: str
    currency: str
    long_venue: str
    short_venue: str
    long_account_id: str
    short_account_id: str
    trade_pnl_raw: int
    fees_raw: int
    rebates_raw: int
    settled_funding_raw: int
    unrealized_pnl_raw: int | None
    net_pnl_raw: int | None
    long_qty_raw: int
    short_qty_raw: int
    net_exposure_qty_raw: int
    net_exposure_usd_raw: int | None
    unhedged_duration_ms: int
    valuation_ts_ms: int
    valuation_complete: bool
    opening_unrealized_pnl_raw: int | None = 0
    unrealized_pnl_delta_raw: int | None = None
    voucher_links: list[VoucherLink] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "execution_class": self.execution_class,
            "environment": self.environment,
            "strategy_instance_id": self.strategy_instance_id,
            "pair_id": self.pair_id,
            "symbol": self.symbol,
            "currency": self.currency,
            "long_venue": self.long_venue,
            "short_venue": self.short_venue,
            "long_account_id": self.long_account_id,
            "short_account_id": self.short_account_id,
            "trade_pnl_raw": self.trade_pnl_raw,
            "trade_pnl_usd": _fmt_usd(self.trade_pnl_raw),
            "fees_raw": self.fees_raw,
            "fees_usd": _fmt_usd(self.fees_raw),
            "rebates_raw": self.rebates_raw,
            "rebates_usd": _fmt_usd(self.rebates_raw),
            "settled_funding_raw": self.settled_funding_raw,
            "settled_funding_usd": _fmt_usd(self.settled_funding_raw),
            "opening_unrealized_pnl_raw": self.opening_unrealized_pnl_raw,
            "opening_unrealized_pnl_usd": _fmt_usd(self.opening_unrealized_pnl_raw),
            "unrealized_pnl_raw": self.unrealized_pnl_raw,
            "unrealized_pnl_usd": _fmt_usd(self.unrealized_pnl_raw),
            "unrealized_pnl_delta_raw": self.unrealized_pnl_delta_raw,
            "unrealized_pnl_delta_usd": _fmt_usd(self.unrealized_pnl_delta_raw),
            "net_pnl_raw": self.net_pnl_raw,
            "net_pnl_usd": _fmt_usd(self.net_pnl_raw),
            "long_qty": _fmt_usd(self.long_qty_raw),
            "short_qty": _fmt_usd(self.short_qty_raw),
            "net_exposure_qty": _fmt_usd(self.net_exposure_qty_raw),
            "net_exposure_usd": _fmt_usd(self.net_exposure_usd_raw),
            "unhedged_duration_ms": self.unhedged_duration_ms,
            "valuation_ts_ms": self.valuation_ts_ms,
            "valuation_complete": self.valuation_complete,
            "voucher_links": [asdict(v) for v in self.voucher_links],
        }


@dataclass
class ExecutionClassTotals:
    execution_class: str
    currency: str
    pair_count: int = 0
    trade_pnl_raw: int = 0
    fees_raw: int = 0
    rebates_raw: int = 0
    settled_funding_raw: int = 0
    unattributed_funding_raw: int = 0
    opening_unrealized_pnl_raw: int | None = 0
    unrealized_pnl_raw: int | None = 0
    unrealized_pnl_delta_raw: int | None = 0
    net_pnl_raw: int | None = 0
    total_unhedged_duration_ms: int = 0
    valuation_complete: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {
            "execution_class": self.execution_class,
            "currency": self.currency,
            "pair_count": self.pair_count,
            "trade_pnl_raw": self.trade_pnl_raw,
            "trade_pnl_usd": _fmt_usd(self.trade_pnl_raw),
            "fees_raw": self.fees_raw,
            "fees_usd": _fmt_usd(self.fees_raw),
            "rebates_raw": self.rebates_raw,
            "rebates_usd": _fmt_usd(self.rebates_raw),
            "settled_funding_raw": self.settled_funding_raw,
            "settled_funding_usd": _fmt_usd(self.settled_funding_raw),
            "unattributed_funding_raw": self.unattributed_funding_raw,
            "unattributed_funding_usd": _fmt_usd(self.unattributed_funding_raw),
            "opening_unrealized_pnl_raw": self.opening_unrealized_pnl_raw,
            "opening_unrealized_pnl_usd": _fmt_usd(self.opening_unrealized_pnl_raw),
            "unrealized_pnl_raw": self.unrealized_pnl_raw,
            "unrealized_pnl_usd": _fmt_usd(self.unrealized_pnl_raw),
            "unrealized_pnl_delta_raw": self.unrealized_pnl_delta_raw,
            "unrealized_pnl_delta_usd": _fmt_usd(self.unrealized_pnl_delta_raw),
            "net_pnl_raw": self.net_pnl_raw,
            "net_pnl_usd": _fmt_usd(self.net_pnl_raw),
            "total_unhedged_duration_ms": self.total_unhedged_duration_ms,
            "valuation_complete": self.valuation_complete,
        }


@dataclass
class DailyPairReport:
    start_ms: int
    end_ms: int
    valuation_ts_ms: int
    currency: str
    live_rows: list[PairDailyRow]
    simulated_rows: list[PairDailyRow]
    live_totals: ExecutionClassTotals
    simulated_totals: ExecutionClassTotals

    def rows_for_class(self, execution_class: str) -> list[PairDailyRow]:
        return self.live_rows if execution_class == "live" else self.simulated_rows

    def to_dict(self) -> dict[str, Any]:
        return {
            "start_ms": self.start_ms,
            "end_ms": self.end_ms,
            "valuation_ts_ms": self.valuation_ts_ms,
            "currency": self.currency,
            "live_totals": self.live_totals.to_dict(),
            "simulated_totals": self.simulated_totals.to_dict(),
            "live_rows": [r.to_dict() for r in self.live_rows],
            "simulated_rows": [r.to_dict() for r in self.simulated_rows],
        }


@dataclass
class ReconcileDiffItem:
    execution_class: str
    account_key: str
    currency: str
    category: str  # "trade_fill" | "fee" | "funding_settlement" | "rebate" | "unrealized_pnl" | "archive_vs_rust"
    report_raw: int
    rust_ledger_raw: int
    diff_raw: int
    source_event_ids: list[str]
    explanation: str


@dataclass
class ReconcileReport:
    start_ms: int
    end_ms: int
    valuation_ts_ms: int
    currency: str
    execution_class: str
    is_clean: bool
    checked_accounts: list[str]
    report_total_raw: int
    rust_ledger_total_raw: int
    unattributed_total_raw: int
    diffs: list[ReconcileDiffItem] = field(default_factory=list)


def _lookup_mark_price_raw(
    conn: sqlite3.Connection,
    venue: str,
    symbol: str,
    valuation_ts_ms: int,
    override_marks: dict[tuple[str, str], int] | None,
    *,
    max_mark_staleness_ms: int = 30_000,
) -> int | None:
    v_norm = venue.lower()
    key = (v_norm, symbol)
    if override_marks and key in override_marks:
        return int(override_marks[key])

    min_recv_ts = (
        valuation_ts_ms - max_mark_staleness_ms
        if max_mark_staleness_ms > 0
        else 0
    )

    # 1. Prefer fresh funding mark_px_raw; fall back to fresh orderbook mid_raw.
    chosen_px: int | None = None
    chosen_recv_ts: int | None = None
    row = conn.execute(
        """
        SELECT mark_px_raw, recv_ts_ms FROM market_events
        WHERE venue = ? AND symbol = ? AND recv_ts_ms <= ? AND recv_ts_ms >= ?
          AND mark_px_raw IS NOT NULL
        ORDER BY recv_ts_ms DESC, id DESC LIMIT 1
        """,
        (v_norm, symbol, valuation_ts_ms, min_recv_ts),
    ).fetchone()
    if row is not None and row["mark_px_raw"] is not None:
        chosen_px = int(row["mark_px_raw"])
        chosen_recv_ts = int(row["recv_ts_ms"])
    else:
        row = conn.execute(
            """
            SELECT mid_raw, recv_ts_ms FROM market_events
            WHERE venue = ? AND symbol = ? AND recv_ts_ms <= ? AND recv_ts_ms >= ?
              AND mid_raw IS NOT NULL
            ORDER BY recv_ts_ms DESC, id DESC LIMIT 1
            """,
            (v_norm, symbol, valuation_ts_ms, min_recv_ts),
        ).fetchone()
        if row is not None and row["mid_raw"] is not None:
            chosen_px = int(row["mid_raw"])
            chosen_recv_ts = int(row["recv_ts_ms"])

    if chosen_px is None or chosen_recv_ts is None:
        return None

    # 2. Reject if the venue or symbol suffered a disconnect / invalidation after this quote
    #    and before valuation_ts_ms (since we already selected the newest quote <= valuation_ts_ms,
    #    any disconnect after chosen_recv_ts means no fresh quote arrived after the disconnect).
    inval = conn.execute(
        """
        SELECT 1 FROM market_events
        WHERE event_type = 'feed_status'
          AND venue = ?
          AND (symbol = '' OR symbol = ?)
          AND recv_ts_ms > ?
          AND recv_ts_ms <= ?
          AND (
              connected = 0
              OR (
                  symbol != ''
                  AND LOWER(COALESCE(reason, '')) NOT IN (
                      '', 'ok', 'healthy', 'ws_connected', 'sim_ready', 'recovered'
                  )
              )
          )
        LIMIT 1
        """,
        (v_norm, symbol, chosen_recv_ts, valuation_ts_ms),
    ).fetchone()
    if inval is not None:
        return None
    return chosen_px


def _reconstruct_fifo_leg_state(
    fills: list[tuple[int, str, int, int]],  # (settle_ts_ms, side, qty_raw, price_raw)
) -> tuple[int, list[tuple[int, int]]]:
    """
    Reconstruct exact FIFO open lots at valuation_ts_ms matching `CostBasisMethod::FifoPerLeg`.
    Returns `(signed_qty_raw, [(signed_lot_qty_raw, entry_price_raw), ...])`.
    """
    lots: deque[list[int]] = deque()  # [signed_qty_raw, entry_price_raw]
    for _ts, side, qty_raw, px_raw in fills:
        if qty_raw <= 0:
            continue
        signed_qty = qty_raw if side.lower() == "buy" else -qty_raw
        rem = signed_qty
        while rem != 0 and lots and ((lots[0][0] > 0) != (rem > 0)):
            lot_q = lots[0][0]
            if abs(lot_q) <= abs(rem):
                rem += lot_q
                lots.popleft()
            else:
                lots[0][0] = lot_q + rem
                rem = 0
        if rem != 0:
            lots.append([rem, px_raw])
    net_signed = sum(q for q, _ in lots)
    return net_signed, [(q, px) for q, px in lots]


def _compute_unhedged_duration_ms(
    pair_fills: list[tuple[int, str, int]],  # (settle_ts_ms, side, qty_raw) sorted by ts
    start_ms: int,
    end_ms: int,
) -> int:
    """
    Compute exact milliseconds inside `[start_ms, end_ms]` where a pair's net signed quantity
    (`sum(buy_qty) - sum(sell_qty)`) was non-zero.
    """
    if end_ms <= start_ms:
        return 0
    net_qty = 0
    in_window: list[tuple[int, int]] = []
    for ts_ms, side, qty_raw in pair_fills:
        if qty_raw <= 0 or ts_ms > end_ms:
            continue
        delta = qty_raw if side.lower() == "buy" else -qty_raw
        if ts_ms <= start_ms:
            net_qty += delta
        else:
            in_window.append((ts_ms, delta))

    unhedged_ms = 0
    cursor_ts = start_ms
    for ts_ms, delta in in_window:
        if net_qty != 0 and ts_ms > cursor_ts:
            unhedged_ms += ts_ms - cursor_ts
        net_qty += delta
        cursor_ts = ts_ms
    if net_qty != 0 and end_ms > cursor_ts:
        unhedged_ms += end_ms - cursor_ts
    return unhedged_ms


def generate_daily_pair_report(
    archiver: MarketAndTradeArchiver,
    start_ms: int,
    end_ms: int,
    *,
    currency: str = "USD",
    valuation_ts_ms: int | None = None,
    mark_prices_raw: dict[tuple[str, str], int] | None = None,
    opening_mark_prices_raw: dict[tuple[str, str], int] | None = None,
    max_mark_staleness_ms: int = 30_000,
) -> DailyPairReport:
    """
    Generate per-pair daily PnL, exposure, unhedged duration, and raw voucher link report
    for `[start_ms, end_ms]`, strictly separating `live` vs `simulated` execution classes.
    """
    cur_norm = currency.strip().upper() or "USD"
    val_ts = end_ms if valuation_ts_ms is None else valuation_ts_ms
    conn = archiver.conn

    # 1. Load archived position metadata (keyed by pair_id and economic_id)
    pos_meta: dict[str, dict[str, Any]] = {}
    for row in conn.execute("SELECT * FROM archived_positions"):
        parsed = json.loads(row["raw_json"])
        meta = {
            "pair_id": str(row["pair_id"]),
            "economic_id": str(parsed.get("economic_id") or row["pair_id"]),
            "strategy_instance_id": str(row["strategy_instance_id"]),
            "symbol": str(parsed.get("symbol") or ""),
            "long_venue": str(parsed.get("long_venue") or "").lower(),
            "short_venue": str(parsed.get("short_venue") or "").lower(),
            "long_environment": str(row["long_environment"]),
            "long_account_id": str(row["long_account_id"]),
            "short_environment": str(row["short_environment"]),
            "short_account_id": str(row["short_account_id"]),
            "execution_class": str(row["execution_class"]),
        }
        pos_meta[meta["pair_id"]] = meta
        pos_meta[meta["economic_id"]] = meta

    # 2. Check which funding vouchers exist in archived_funding_allocations for raw voucher linking
    funding_voucher_exists: set[tuple[str, str, str, str]] = set()
    unattr_funding_by_class: dict[str, int] = {"live": 0, "simulated": 0}
    for row in conn.execute(
        """
        SELECT environment, execution_class, venue, account_id, settlement_id,
               unattributed_amount_raw, raw_voucher_json
        FROM archived_funding_allocations
        WHERE currency = ? AND settle_ts_ms >= ? AND settle_ts_ms <= ?
        """,
        (cur_norm, start_ms, end_ms),
    ):
        key = (
            str(row["environment"]),
            str(row["venue"]),
            str(row["account_id"]),
            str(row["settlement_id"]),
        )
        if str(row["raw_voucher_json"] or "").strip():
            funding_voucher_exists.add(key)
        unattr_funding_by_class[str(row["execution_class"])] += int(
            row["unattributed_amount_raw"]
        )

    # 3. Aggregate strategy_subledger_entries inside [start_ms, end_ms] for currency
    pair_buckets: dict[tuple[str, str, str, str], dict[str, Any]] = {}

    def ensure_bucket(
        exec_cls: str, env: str, strat_id: str, pair_id: str, symbol: str = ""
    ) -> dict[str, Any]:
        bk = (exec_cls, env, strat_id, pair_id)
        if bk not in pair_buckets:
            pm = pos_meta.get(pair_id, {})
            pair_buckets[bk] = {
                "execution_class": exec_cls,
                "environment": env,
                "strategy_instance_id": strat_id or pm.get("strategy_instance_id", ""),
                "pair_id": pair_id,
                "symbol": symbol or pm.get("symbol", ""),
                "long_venue": pm.get("long_venue", ""),
                "short_venue": pm.get("short_venue", ""),
                "long_account_id": pm.get("long_account_id", ""),
                "short_account_id": pm.get("short_account_id", ""),
                "trade_pnl_raw": 0,
                "fees_raw": 0,
                "rebates_raw": 0,
                "settled_funding_raw": 0,
                "voucher_links": [],
            }
        elif symbol and not pair_buckets[bk]["symbol"]:
            pair_buckets[bk]["symbol"] = symbol
        return pair_buckets[bk]

    for row in conn.execute(
        """
        SELECT * FROM archived_strategy_subledger_entries
        WHERE currency = ? AND event_ts_ms >= ? AND event_ts_ms <= ?
        ORDER BY event_ts_ms, entry_id
        """,
        (cur_norm, start_ms, end_ms),
    ):
        exec_cls = str(row["execution_class"])
        env = str(row["environment"])
        strat_id = str(row["strategy_instance_id"])
        pair_id = str(row["pair_id"])
        sym = str(row["symbol"])
        src_type = str(row["source_event_type"])
        src_id = str(row["source_event_id"])
        amt = int(row["amount_raw"])
        venue = str(row["venue"])
        acct_id = str(row["account_id"])
        acct_key = f"{env}:{venue}:{acct_id}"

        b = ensure_bucket(exec_cls, env, strat_id, pair_id, sym)
        if src_type == "trade_fill":
            b["trade_pnl_raw"] += amt
            v_ref = f"fills://{env}/{venue}/{acct_id}/{src_id}"
            has_raw = True
        elif src_type == "fee":
            b["fees_raw"] += amt
            v_ref = f"fills://{env}/{venue}/{acct_id}/{src_id}"
            has_raw = True
        elif src_type == "rebate":
            b["rebates_raw"] += amt
            v_ref = f"cashflows://{env}/{venue}/{acct_id}/{src_id}"
            has_raw = True
        elif src_type == "funding_settlement":
            b["settled_funding_raw"] += amt
            v_ref = f"funding_allocations://{env}/{venue}/{acct_id}/{src_id}"
            has_raw = (env, venue, acct_id, src_id) in funding_voucher_exists
        else:
            v_ref = f"subledger://{env}/{venue}/{acct_id}/{row['entry_id']}"
            has_raw = True

        b["voucher_links"].append(
            VoucherLink(
                event_type=src_type,
                account_key=acct_key,
                source_event_id=src_id,
                subledger_entry_id=str(row["entry_id"]),
                event_ts_ms=int(row["event_ts_ms"]),
                amount_raw=amt,
                raw_voucher_present=has_raw,
                voucher_ref=v_ref,
            )
        )

    # 4. Load all attributed fills up to max(end_ms, val_ts) for FIFO leg reconstruction & unhedged duration
    max_fill_ts = max(end_ms, val_ts)
    fills_by_pair: dict[tuple[str, str, str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in conn.execute(
        """
        SELECT f.environment, f.execution_class, f.venue, f.account_id, f.fill_id,
               COALESCE(a.pair_id, f.pair_id, '') AS attr_pair_id,
               COALESCE(a.strategy_instance_id, '') AS attr_strat_id,
               COALESCE(a.leg_id, '') AS attr_leg_id,
               COALESCE(a.currency, 'USD') AS attr_currency,
               f.symbol, f.side, f.qty_raw, f.price_raw, f.settle_ts_ms
        FROM archived_fills f
        LEFT JOIN archived_fill_attributions a
          ON f.environment = a.environment
         AND f.venue = a.venue
         AND f.account_id = a.account_id
         AND f.fill_id = a.fill_id
        WHERE f.settle_ts_ms <= ?
        ORDER BY f.settle_ts_ms, f.fill_id
        """,
        (max_fill_ts,),
    ):
        if str(row["attr_currency"]).upper() != cur_norm:
            continue
        pid = str(row["attr_pair_id"] or "")
        if not pid:
            continue
        exec_cls = str(row["execution_class"])
        env = str(row["environment"])
        pm = pos_meta.get(pid, {})
        strat_id = str(row["attr_strat_id"] or pm.get("strategy_instance_id", ""))
        b = ensure_bucket(exec_cls, env, strat_id, pid, str(row["symbol"]))
        # Populate missing leg venue/account metadata from fills if position snapshot was absent
        venue = str(row["venue"]).lower()
        side = str(row["side"]).lower()
        if side == "buy" and not b["long_venue"]:
            b["long_venue"] = venue
            b["long_account_id"] = str(row["account_id"])
        elif side == "sell" and not b["short_venue"]:
            b["short_venue"] = venue
            b["short_account_id"] = str(row["account_id"])
        fills_by_pair[(exec_cls, env, strat_id, pid)].append(dict(row))

    # 5. Build PairDailyRow per bucket with exact valuation & unhedged duration
    live_rows: list[PairDailyRow] = []
    sim_rows: list[PairDailyRow] = []

    for bk in sorted(pair_buckets.keys()):
        b = pair_buckets[bk]
        p_fills = fills_by_pair.get(bk, [])
        open_fills = [f for f in p_fills if int(f["settle_ts_ms"]) < start_ms]
        val_fills = [f for f in p_fills if int(f["settle_ts_ms"]) <= val_ts]

        # Reconstruct opening unrealized PnL at start_ms (strictly pre-period fills) so
        # period Net PnL = realized + (closing_unrealized - opening_unrealized) is additive
        # across consecutive days without double-counting prior-period unrealized gains/losses.
        open_leg_groups: dict[tuple[str, str, str], list[tuple[int, str, int, int]]] = defaultdict(list)
        for f in open_fills:
            leg_key = (
                str(f["venue"]).lower(),
                str(f["account_id"]),
                str(f["attr_leg_id"] or f["venue"]).lower(),
            )
            open_leg_groups[leg_key].append(
                (int(f["settle_ts_ms"]), str(f["side"]), int(f["qty_raw"]), int(f["price_raw"]))
            )

        opening_unr_sum = 0
        opening_val_complete = True
        for (venue, _acct_id, _leg_id), lfills in open_leg_groups.items():
            _signed_qty, open_lots = _reconstruct_fifo_leg_state(lfills)
            if open_lots:
                open_mark_raw = _lookup_mark_price_raw(
                    conn,
                    venue,
                    b["symbol"],
                    start_ms,
                    opening_mark_prices_raw,
                    max_mark_staleness_ms=max_mark_staleness_ms,
                )
                if open_mark_raw is None:
                    opening_val_complete = False
                else:
                    for lot_signed_qty, entry_px in open_lots:
                        opening_unr_sum += _mul_div_scale(open_mark_raw - entry_px, lot_signed_qty)

        # Group fills per (venue, account_id, leg_id) for exact per-leg FIFO cost basis at val_ts
        leg_groups: dict[tuple[str, str, str], list[tuple[int, str, int, int]]] = defaultdict(list)
        for f in val_fills:
            leg_key = (
                str(f["venue"]).lower(),
                str(f["account_id"]),
                str(f["attr_leg_id"] or f["venue"]).lower(),
            )
            leg_groups[leg_key].append(
                (int(f["settle_ts_ms"]), str(f["side"]), int(f["qty_raw"]), int(f["price_raw"]))
            )

        long_qty_raw = 0
        short_qty_raw = 0
        unrealized_sum = 0
        net_exp_usd_sum = 0
        closing_val_complete = True

        for (venue, _acct_id, _leg_id), lfills in leg_groups.items():
            signed_qty, open_lots = _reconstruct_fifo_leg_state(lfills)
            if signed_qty > 0:
                long_qty_raw += signed_qty
            elif signed_qty < 0:
                short_qty_raw += -signed_qty
            if open_lots:
                mark_raw = _lookup_mark_price_raw(
                    conn,
                    venue,
                    b["symbol"],
                    val_ts,
                    mark_prices_raw,
                    max_mark_staleness_ms=max_mark_staleness_ms,
                )
                if mark_raw is None:
                    closing_val_complete = False
                else:
                    for lot_signed_qty, entry_px in open_lots:
                        unrealized_sum += _mul_div_scale(mark_raw - entry_px, lot_signed_qty)
                    net_exp_usd_sum += _mul_div_scale(mark_raw, signed_qty)

        val_complete = opening_val_complete and closing_val_complete
        net_exp_qty_raw = long_qty_raw - short_qty_raw
        opening_unr_out = opening_unr_sum if opening_val_complete else None
        unrealized_out = unrealized_sum if closing_val_complete else None
        unr_delta_out = (unrealized_sum - opening_unr_sum) if val_complete else None
        net_exp_usd_out = net_exp_usd_sum if closing_val_complete else None
        realized_net = (
            b["trade_pnl_raw"] + b["fees_raw"] + b["rebates_raw"] + b["settled_funding_raw"]
        )
        net_pnl_out = (realized_net + unr_delta_out) if (val_complete and unr_delta_out is not None) else None

        unhedged_ms = _compute_unhedged_duration_ms(
            [(int(f["settle_ts_ms"]), str(f["side"]), int(f["qty_raw"])) for f in p_fills],
            start_ms,
            end_ms,
        )

        row_obj = PairDailyRow(
            execution_class=b["execution_class"],
            environment=b["environment"],
            strategy_instance_id=b["strategy_instance_id"],
            pair_id=b["pair_id"],
            symbol=b["symbol"],
            currency=cur_norm,
            long_venue=b["long_venue"],
            short_venue=b["short_venue"],
            long_account_id=b["long_account_id"],
            short_account_id=b["short_account_id"],
            trade_pnl_raw=b["trade_pnl_raw"],
            fees_raw=b["fees_raw"],
            rebates_raw=b["rebates_raw"],
            settled_funding_raw=b["settled_funding_raw"],
            opening_unrealized_pnl_raw=opening_unr_out,
            unrealized_pnl_raw=unrealized_out,
            unrealized_pnl_delta_raw=unr_delta_out,
            net_pnl_raw=net_pnl_out,
            long_qty_raw=long_qty_raw,
            short_qty_raw=short_qty_raw,
            net_exposure_qty_raw=net_exp_qty_raw,
            net_exposure_usd_raw=net_exp_usd_out,
            unhedged_duration_ms=unhedged_ms,
            valuation_ts_ms=val_ts,
            valuation_complete=val_complete,
            voucher_links=b["voucher_links"],
        )
        if row_obj.execution_class == "live":
            live_rows.append(row_obj)
        else:
            sim_rows.append(row_obj)

    def summarize(exec_cls: str, rows: list[PairDailyRow]) -> ExecutionClassTotals:
        tot = ExecutionClassTotals(
            execution_class=exec_cls,
            currency=cur_norm,
            pair_count=len(rows),
            unattributed_funding_raw=unattr_funding_by_class[exec_cls],
        )
        open_unr_acc = 0
        unr_acc = 0
        delta_unr_acc = 0
        for r in rows:
            tot.trade_pnl_raw += r.trade_pnl_raw
            tot.fees_raw += r.fees_raw
            tot.rebates_raw += r.rebates_raw
            tot.settled_funding_raw += r.settled_funding_raw
            tot.total_unhedged_duration_ms += r.unhedged_duration_ms
            if (
                not r.valuation_complete
                or r.unrealized_pnl_raw is None
                or r.opening_unrealized_pnl_raw is None
                or r.unrealized_pnl_delta_raw is None
            ):
                tot.valuation_complete = False
            else:
                open_unr_acc += r.opening_unrealized_pnl_raw
                unr_acc += r.unrealized_pnl_raw
                delta_unr_acc += r.unrealized_pnl_delta_raw
        if tot.valuation_complete:
            tot.opening_unrealized_pnl_raw = open_unr_acc
            tot.unrealized_pnl_raw = unr_acc
            tot.unrealized_pnl_delta_raw = delta_unr_acc
            tot.net_pnl_raw = (
                tot.trade_pnl_raw
                + tot.fees_raw
                + tot.rebates_raw
                + tot.settled_funding_raw
                + delta_unr_acc
            )
        else:
            tot.opening_unrealized_pnl_raw = None
            tot.unrealized_pnl_raw = None
            tot.unrealized_pnl_delta_raw = None
            tot.net_pnl_raw = None
        return tot

    return DailyPairReport(
        start_ms=start_ms,
        end_ms=end_ms,
        valuation_ts_ms=val_ts,
        currency=cur_norm,
        live_rows=live_rows,
        simulated_rows=sim_rows,
        live_totals=summarize("live", live_rows),
        simulated_totals=summarize("simulated", sim_rows),
    )


def reconcile_report_against_rust_ledger(
    archiver: MarketAndTradeArchiver,
    rust_db_path: str | Path,
    report: DailyPairReport,
    *,
    execution_class: str = "live",
) -> ReconcileReport:
    """
    Reconcile a Python `DailyPairReport` directly against the authoritative Rust `trading-core`
    SQLite general ledger (`account_ledger_entries` + `funding_allocations`) for the exact same
    `[start_ms, end_ms]`, `currency`, `execution_class`, and `valuation_ts_ms`.

    Verifies for every account & category (`trade_fill`, `fee`, `funding_settlement`, `rebate`):
        `report_subledger_sum + unattributed_amount == rust_account_ledger_sum`
    and traces every discrepancy back to the exact offending raw event IDs!
    """
    cur_norm = report.currency
    start_ms = report.start_ms
    end_ms = report.end_ms
    val_ts = report.valuation_ts_ms

    # 1. Sum report voucher links by (account_key, category)
    report_by_acct_cat: dict[tuple[str, str], int] = defaultdict(int)
    report_events_by_acct_cat: dict[tuple[str, str], set[str]] = defaultdict(set)
    for row in report.rows_for_class(execution_class):
        for v in row.voucher_links:
            k = (v.account_key, v.event_type)
            report_by_acct_cat[k] += v.amount_raw
            report_events_by_acct_cat[k].add(v.source_event_id)

    # 2. Read authoritative Rust SQLite general ledger & unattributed funding in strict read-only mode
    rust_by_acct_cat: dict[tuple[str, str], int] = defaultdict(int)
    rust_events_by_acct_cat: dict[tuple[str, str], set[str]] = defaultdict(set)
    unattr_by_acct_cat: dict[tuple[str, str], int] = defaultdict(int)
    unattr_events_by_acct_cat: dict[tuple[str, str], set[str]] = defaultdict(set)
    all_accounts: set[str] = {k[0] for k in report_by_acct_cat}

    ro = _open_sqlite_ro(Path(rust_db_path))
    try:
        for r in ro.execute(
            """
            SELECT environment, venue, account_id, event_type, source_event_id, amount_raw
            FROM account_ledger_entries
            WHERE currency = ? AND event_ts_ms >= ? AND event_ts_ms <= ?
            """,
            (cur_norm, start_ms, end_ms),
        ):
            env = str(r["environment"])
            if classify_execution_class(env) != execution_class:
                continue
            ev_type = str(r["event_type"])
            # Transfers and manual adjustments are account-level non-pair cashflows;
            # pair daily P&L reconciles trading/fee/funding/rebate categories.
            if ev_type not in ("trade_fill", "fee", "funding_settlement", "rebate"):
                continue
            acct_key = f"{env}:{r['venue']}:{r['account_id']}"
            all_accounts.add(acct_key)
            k = (acct_key, ev_type)
            rust_by_acct_cat[k] += int(r["amount_raw"])
            rust_events_by_acct_cat[k].add(str(r["source_event_id"]))

        # Include Rust's explicit unattributed funding amounts from funding_allocations
        for r in ro.execute(
            """
            SELECT environment, venue, account_id, settlement_id, unattributed_amount_raw
            FROM funding_allocations
            WHERE currency = ? AND settle_ts_ms >= ? AND settle_ts_ms <= ?
            """,
            (cur_norm, start_ms, end_ms),
        ):
            env = str(r["environment"])
            if classify_execution_class(env) != execution_class:
                continue
            unattr = int(r["unattributed_amount_raw"])
            if unattr != 0:
                acct_key = f"{env}:{r['venue']}:{r['account_id']}"
                all_accounts.add(acct_key)
                k = (acct_key, "funding_settlement")
                unattr_by_acct_cat[k] += unattr
                unattr_events_by_acct_cat[k].add(str(r["settlement_id"]))
    finally:
        ro.close()

    # 3. Compare every (account_key, category) with exact integer equality
    diffs: list[ReconcileDiffItem] = []
    categories = ("trade_fill", "fee", "funding_settlement", "rebate")
    report_total_raw = 0
    rust_total_raw = 0
    unattr_total_raw = 0

    for acct_key in sorted(all_accounts):
        for cat in categories:
            k = (acct_key, cat)
            rep_val = report_by_acct_cat.get(k, 0)
            unattr_val = unattr_by_acct_cat.get(k, 0)
            rust_val = rust_by_acct_cat.get(k, 0)
            report_total_raw += rep_val
            unattr_total_raw += unattr_val
            rust_total_raw += rust_val

            combined = rep_val + unattr_val
            diff = combined - rust_val
            if diff != 0:
                rep_ids = report_events_by_acct_cat.get(k, set())
                rust_ids = rust_events_by_acct_cat.get(k, set())
                unattr_ids = unattr_events_by_acct_cat.get(k, set())
                missing_in_report = sorted(rust_ids - rep_ids - unattr_ids)
                extra_in_report = sorted(rep_ids - rust_ids)
                offending = missing_in_report + extra_in_report
                if not offending:
                    offending = sorted(rust_ids | rep_ids)
                parts = [
                    f"report({rep_val}) + unattributed({unattr_val}) = {combined} != rust_ledger({rust_val}), diff={diff}"
                ]
                if missing_in_report:
                    parts.append(f"missing_in_report={missing_in_report}")
                if extra_in_report:
                    parts.append(f"extra_in_report={extra_in_report}")
                diffs.append(
                    ReconcileDiffItem(
                        execution_class=execution_class,
                        account_key=acct_key,
                        currency=cur_norm,
                        category=cat,
                        report_raw=combined,
                        rust_ledger_raw=rust_val,
                        diff_raw=diff,
                        source_event_ids=offending,
                        explanation="; ".join(parts),
                    )
                )

    return ReconcileReport(
        start_ms=start_ms,
        end_ms=end_ms,
        valuation_ts_ms=val_ts,
        currency=cur_norm,
        execution_class=execution_class,
        is_clean=len(diffs) == 0,
        checked_accounts=sorted(all_accounts),
        report_total_raw=report_total_raw,
        rust_ledger_total_raw=rust_total_raw,
        unattributed_total_raw=unattr_total_raw,
        diffs=diffs,
    )


def format_daily_report_markdown(report: DailyPairReport) -> str:
    """Render a concise Markdown daily report separated into Live and Simulated sections."""
    lines = [
        f"# MonsoonQuant Daily Pair Report ({report.currency})",
        "",
        f"- Window: `{report.start_ms}` .. `{report.end_ms}`",
        f"- Valuation Timestamp: `{report.valuation_ts_ms}`",
        "",
    ]
    for title, totals, rows in [
        ("Live Execution (`mainnet_live`)", report.live_totals, report.live_rows),
        ("Simulated Execution (`offline_sim` / `paper`)", report.simulated_totals, report.simulated_rows),
    ]:
        lines.append(f"## {title}")
        lines.append("")
        lines.append(
            f"Pairs: `{totals.pair_count}` | Trade PnL: `{_fmt_usd(totals.trade_pnl_raw)}` | "
            f"Fees: `{_fmt_usd(totals.fees_raw)}` | Settled Funding: `{_fmt_usd(totals.settled_funding_raw)}` | "
            f"Unrealized: `{_fmt_usd(totals.unrealized_pnl_raw)}` | Net PnL: `{_fmt_usd(totals.net_pnl_raw)}` | "
            f"Unhedged: `{totals.total_unhedged_duration_ms}ms`"
        )
        lines.append("")
        if not rows:
            lines.append("_No pairs in window._")
            lines.append("")
            continue
        lines.append(
            "| Pair | Strategy | Symbol | Trade PnL | Fees | Settled Funding | Unrealized | Net Exp Qty | Unhedged (ms) | Vouchers |"
        )
        lines.append("| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
        for r in rows:
            lines.append(
                f"| `{r.pair_id}` | `{r.strategy_instance_id}` | `{r.symbol}` | "
                f"{_fmt_usd(r.trade_pnl_raw)} | {_fmt_usd(r.fees_raw)} | "
                f"{_fmt_usd(r.settled_funding_raw)} | {_fmt_usd(r.unrealized_pnl_raw) or 'N/A'} | "
                f"{_fmt_usd(r.net_exposure_qty_raw)} | {r.unhedged_duration_ms} | {len(r.voucher_links)} |"
            )
        lines.append("")
    return "\n".join(lines)
