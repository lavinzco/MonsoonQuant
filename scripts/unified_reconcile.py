#!/usr/bin/env python3
"""
P1-2 统一成交、仓位与收益口径 + P2 运维与开盘前可交易性检查工具。

设计红线：
1. 幂等导入：同一批日志重复导入两次，成交量、费用和仓位完全不变。
2. 缺腿不推定：如 CBRS 缺失买回记录时标为 PENDING_RECONCILIATION（待核销），严禁推定成交价或利润。
3. 数据断档报 UNKNOWN：绝不把缺失仓位或缺失行情显示为零风险。
4. 账户先对账、再分策略归因：套利基差估值与真实已实现损益分列，共享账户变化不得与策略收益重复相加；
   缺少任一关键交易所（如 Lighter）权益时禁止输出组合净收益。
5. P2 运维安全：快照缺失输出 PARTIAL_FAILURE；归档轮转保护活动 DB/WAL/未核销记录；
   开盘前按最小单/步长检查可交易性，超限标记仅观察而不自动提额。
"""
from __future__ import annotations

import dataclasses
import gzip
import hashlib
import json
import time
from decimal import Decimal
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple


PROTECTED_SUFFIXES = (".db", ".db-wal", ".db-shm", "-wal", "-shm", ".sqlite", ".sqlite3")
PROTECTED_NAME_KEYWORDS = ("stop_loss", "open_positions", "unreconciled")


@dataclasses.dataclass(frozen=True)
class FillEvent:
    venue: str
    account: str
    strategy: str
    session_id: str
    symbol: str
    side: str  # "BUY" | "SELL"
    qty: Decimal
    price: Decimal
    fee_usd: Decimal
    client_order_id: str
    exchange_order_id: str
    trade_id: str
    event_ts_ms: int
    local_recv_ms: int
    source: str = "live_ws"
    amendment_reason: Optional[str] = None
    effect: str = "unknown"  # "open" | "reduce" | "unknown"
    order_age_ms: Optional[int] = None
    spread_capture_usd: Optional[Decimal] = None
    markout_1s_usd: Optional[Decimal] = None
    markout_5s_usd: Optional[Decimal] = None
    markout_30s_usd: Optional[Decimal] = None
    markout_60s_usd: Optional[Decimal] = None


class UnifiedLedger:
    """幂等统一成交与仓位账本。"""

    def __init__(self) -> None:
        self._seen_keys: set[Tuple[str, str]] = set()
        self.fills: List[FillEvent] = []
        self.amendment_trail: List[Dict[str, Any]] = []

    @staticmethod
    def _dedup_key(ev: FillEvent) -> Tuple[str, str]:
        if ev.trade_id:
            return (ev.venue.upper(), f"tid:{ev.trade_id}")
        raw = f"{ev.exchange_order_id}|{ev.client_order_id}|{ev.symbol}|{ev.side}|{ev.qty}|{ev.price}|{ev.event_ts_ms}"
        return (ev.venue.upper(), "hash:" + hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24])

    def ingest(self, events: Iterable[FillEvent]) -> int:
        added = 0
        for ev in events:
            k = self._dedup_key(ev)
            if k in self._seen_keys:
                continue
            self._seen_keys.add(k)
            self.fills.append(ev)
            added += 1
            if ev.source != "live_ws" or ev.amendment_reason:
                self.amendment_trail.append({
                    "venue": ev.venue,
                    "trade_id": ev.trade_id,
                    "source": ev.source,
                    "reason": ev.amendment_reason or "backfill",
                    "local_recv_ms": ev.local_recv_ms,
                })
        return added

    def summary_by_symbol(
        self,
        exchange_positions: Optional[Dict[str, Optional[Decimal]]] = None,
    ) -> Dict[str, Dict[str, Any]]:
        """按标的汇总成交量、费用、账本净仓与核销状态。"""
        by_sym: Dict[str, List[FillEvent]] = {}
        for f in self.fills:
            by_sym.setdefault(f.symbol, []).append(f)

        all_syms = set(by_sym.keys())
        if exchange_positions:
            all_syms.update(exchange_positions.keys())

        out: Dict[str, Dict[str, Any]] = {}
        for sym in sorted(all_syms):
            rows = by_sym.get(sym, [])
            vol_qty = sum((r.qty for r in rows), Decimal("0"))
            fees = sum((r.fee_usd for r in rows), Decimal("0"))
            ledger_pos = sum((r.qty if r.side.upper() == "BUY" else -r.qty for r in rows), Decimal("0"))
            cashflow = sum(((-r.qty * r.price if r.side.upper() == "BUY" else r.qty * r.price) for r in rows), Decimal("0"))

            ex_known = exchange_positions is not None and sym in exchange_positions
            ex_pos = exchange_positions.get(sym) if exchange_positions is not None else None

            if not ex_known or ex_pos is None:
                # 数据断档显示 UNKNOWN，严禁显示零风险
                status = "UNKNOWN"
                realized_pnl: Optional[Decimal] = None
            elif ex_pos != ledger_pos:
                # 如 CBRS 原空仓 -0.101 已归零但账本缺买回记录 -> 待核销，严禁推定成交价或利润
                status = "PENDING_RECONCILIATION"
                realized_pnl = None
            elif ex_pos == Decimal("0") and ledger_pos == Decimal("0"):
                status = "RECONCILED_FLAT"
                realized_pnl = cashflow - fees
            else:
                status = "RECONCILED_OPEN"
                realized_pnl = None

            out[sym] = {
                "symbol": sym,
                "fill_count": len(rows),
                "volume_qty": str(vol_qty),
                "fees_usd": str(fees),
                "ledger_position": str(ledger_pos),
                "exchange_position": str(ex_pos) if ex_pos is not None else None,
                "status": status,
                "realized_pnl_usd": str(realized_pnl) if realized_pnl is not None else None,
            }
        return out


@dataclasses.dataclass(frozen=True)
class VenueEquitySnapshot:
    venue: str
    account: str
    start_equity_usd: Optional[Decimal]
    end_equity_usd: Optional[Decimal]
    fees_usd: Optional[Decimal] = None
    funding_usd: Optional[Decimal] = None
    transfers_usd: Optional[Decimal] = Decimal("0")


def reconcile_daily_accounts(
    venues: List[VenueEquitySnapshot],
    required_venues: Tuple[str, ...] = ("QFEX", "Lighter"),
    strategy_basis_valuations: Optional[Dict[str, Decimal]] = None,
    strategy_realized_pnl: Optional[Dict[str, Decimal]] = None,
) -> Dict[str, Any]:
    """
    账户先对账、再分策略归因：
    - 将套利基差估值 (basis_valuation_usd) 与真实已实现损益 (realized_pnl_usd) 严格分列。
    - 共享账户权益变化不得与策略收益重复相加。
    - 缺少任一必要交易所权益（如 Lighter）时，禁止输出组合净收益 (portfolio_net_pnl_usd = None)。
    """
    by_venue = {v.venue: v for v in venues}
    account_deltas: Dict[str, Optional[str]] = {}
    missing_venues: List[str] = []
    unverified_fields: List[str] = []
    total_account_delta = Decimal("0")
    all_required_complete = True

    for req in required_venues:
        snap = by_venue.get(req)
        if snap is None or snap.start_equity_usd is None or snap.end_equity_usd is None:
            missing_venues.append(req)
            unverified_fields.append(f"{req}.equity")
            account_deltas[req] = None
            all_required_complete = False
        else:
            transfers = snap.transfers_usd if snap.transfers_usd is not None else Decimal("0")
            delta = (snap.end_equity_usd - snap.start_equity_usd) - transfers
            account_deltas[req] = str(delta)
            total_account_delta += delta

    for v in venues:
        if v.venue not in account_deltas:
            if v.start_equity_usd is None or v.end_equity_usd is None:
                unverified_fields.append(f"{v.venue}.equity")
                account_deltas[v.venue] = None
            else:
                transfers = v.transfers_usd if v.transfers_usd is not None else Decimal("0")
                delta = (v.end_equity_usd - v.start_equity_usd) - transfers
                account_deltas[v.venue] = str(delta)
                total_account_delta += delta

    basis_map = {k: str(v) for k, v in (strategy_basis_valuations or {}).items()}
    realized_map = {k: str(v) for k, v in (strategy_realized_pnl or {}).items()}

    return {
        "status": "VERIFIED" if all_required_complete else "INCOMPLETE_MISSING_VENUE_EQUITY",
        "account_equity_deltas_usd": account_deltas,
        "missing_venues": missing_venues,
        "unverified_fields": unverified_fields,
        # 缺少关键交易所权益时严禁输出组合净收益；且绝不把共享账户权益变化与策略基差估值相加
        "portfolio_net_pnl_usd": str(total_account_delta) if all_required_complete else None,
        "strategy_basis_valuation_usd": basis_map,
        "strategy_realized_pnl_usd": realized_map,
    }


def evaluate_daily_snapshot(
    sources: Dict[str, Dict[str, Any]],
    snapshot_ts_utc: Optional[str] = None,
) -> Dict[str, Any]:
    """
    P2-1: 每日快照任务状态判定。
    引擎/账户定位失败或 REST 缺失时，必须输出 PARTIAL_FAILURE 和缺失字段，不得仅报成功。
    """
    ts = snapshot_ts_utc or time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    missing_fields: List[str] = []
    availability: Dict[str, str] = {}

    for name, info in sources.items():
        ok = bool(info.get("ok"))
        missing = list(info.get("missing_fields") or [])
        if not ok or missing:
            availability[name] = "DEGRADED" if ok else "FAILED"
            if not ok and not missing:
                missing_fields.append(f"{name}.unavailable")
            for mf in missing:
                missing_fields.append(f"{name}.{mf}")
        else:
            availability[name] = "OK"

    return {
        "status": "OK" if not missing_fields else "PARTIAL_FAILURE",
        "snapshot_ts_utc": ts,
        "availability": availability,
        "missing_fields": missing_fields,
    }


def is_protected_runtime_file(path: Path) -> bool:
    name_lc = path.name.lower()
    if any(name_lc.endswith(suf) for suf in PROTECTED_SUFFIXES):
        return True
    if any(kw in name_lc for kw in PROTECTED_NAME_KEYWORDS):
        return True
    return False


def archive_and_verify_log(
    src_path: Path,
    archive_dir: Path,
    *,
    remove_source: bool = False,
) -> Dict[str, Any]:
    """
    P2-2: 安全日志归档——压缩后先验证归档可读与 SHA256 连续性，禁止直接删除活动 DB、WAL 或未核销记录。
    """
    if is_protected_runtime_file(src_path):
        raise PermissionError(f"Refusing to archive/remove protected runtime file: {src_path}")
    if not src_path.exists():
        raise FileNotFoundError(str(src_path))

    raw = src_path.read_bytes()
    orig_sha = hashlib.sha256(raw).hexdigest()
    archive_dir.mkdir(parents=True, exist_ok=True)
    gz_path = archive_dir / f"{src_path.name}.gz"
    with gzip.open(gz_path, "wb") as f:
        f.write(raw)

    # 先验证归档可读及内容完全一致
    with gzip.open(gz_path, "rb") as f:
        restored = f.read()
    verified = hashlib.sha256(restored).hexdigest() == orig_sha
    if not verified:
        raise RuntimeError(f"Archive verification failed for {gz_path}")

    removed = False
    if remove_source and verified:
        src_path.unlink()
        removed = True

    return {
        "source": str(src_path),
        "archive": str(gz_path),
        "orig_bytes": len(raw),
        "compressed_bytes": gz_path.stat().st_size,
        "verified": verified,
        "source_removed": removed,
    }


def check_pre_open_tradability(
    symbol: str,
    min_qty: Decimal,
    step_size: Decimal,
    latest_price: Decimal,
    max_order_notional_usd: Decimal,
    min_notional_usd: Decimal = Decimal("0"),
) -> Dict[str, Any]:
    """
    P2-4: 开盘前按最小数量、步长及最新价格检查可交易性。
    若最小单名义额超过额度（例如 GOOGL 最小单 ~$29 > $15），标记 observe_only=True，绝不自动提额。
    """
    eff_min_qty = max(min_qty, step_size)
    min_order_usd = max(eff_min_qty * latest_price, min_notional_usd)
    observe_only = latest_price <= 0 or min_order_usd > max_order_notional_usd
    return {
        "symbol": symbol,
        "effective_min_qty": str(eff_min_qty),
        "latest_price": str(latest_price),
        "min_order_usd": str(min_order_usd),
        "max_order_notional_usd": str(max_order_notional_usd),
        "observe_only": observe_only,
        "reason": "min_order_exceeds_notional_cap" if observe_only else "tradable",
    }
