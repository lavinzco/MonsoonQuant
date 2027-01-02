"""
Idempotent, policy-checked Operator Control Bridge between Console API and Rust `trading-core`.

Enforces:
- Mandatory `request_id`, `operator`, `scope`, `action` (`pause_open`, `reduce_only`, `exit_pair`), `reason`.
- Strict `request_id` idempotency (duplicate clicks NEVER re-execute).
- Fail-closed operator & scope authorization (HTTP 403 / `status="failed"` on unauthorized requests).
- Explicit 5-state lifecycle: `accepted`, `executing`, `succeeded`, `failed`, `unknown`.
- Transport timeout -> `unknown` (never fabricates success/failure); reconnect reconciles true
  state from Rust `trading-core` SQLite `operator_control_requests`.
"""
from __future__ import annotations

import asyncio
import json
import sqlite3
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Awaitable, Callable

VALID_ACTIONS = {"pause_open", "reduce_only", "exit_pair"}
VALID_STATUSES = {"accepted", "executing", "succeeded", "failed", "unknown"}


def _now_ms() -> int:
    return time.time_ns() // 1_000_000


@dataclass
class ControlReceipt:
    request_id: str
    operator: str
    action: dict[str, Any]
    status: str  # "accepted" | "executing" | "succeeded" | "failed" | "unknown"
    reason: str
    detail: str
    duplicate_of_existing: bool = False
    accepted_ms: int = 0
    updated_ms: int = 0
    http_status: int = 200

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d.pop("http_status", None)
        return d


def _scope_permits(
    scope: dict[str, Any],
    action_type: str,
    environment: str,
    strategy_id: str | None,
    accounts: list[str],
) -> tuple[bool, str]:
    allowed_actions = [str(a).lower() for a in scope.get("allowed_actions", [])]
    if "*" not in allowed_actions and action_type.lower() not in allowed_actions:
        return False, f"denies_action:{action_type}"

    allowed_envs = [str(e).lower() for e in scope.get("allowed_environments", [])]
    if "*" not in allowed_envs and environment.lower() not in allowed_envs:
        return False, f"denies_environment:{environment}"

    allowed_strats = [str(s) for s in scope.get("allowed_strategies", [])]
    if strategy_id is None:
        if "*" not in allowed_strats:
            return False, "denies_global_strategy_scope"
    else:
        if "*" not in allowed_strats and strategy_id not in allowed_strats:
            return False, f"denies_strategy:{strategy_id}"

    allow_all_accts = bool(scope.get("allow_all_accounts", False))
    allowed_accts = set(str(a) for a in scope.get("allowed_accounts", []))
    if not allow_all_accts:
        if not accounts:
            return False, "denies_global_account_scope"
        for a in accounts:
            if a not in allowed_accts:
                return False, f"denies_account:{a}"
    return True, "ok"


class OperatorControlBridge:
    """
    Validates, deduplicates, dispatches, and reconciles controlled operator requests
    (`pause_open`, `reduce_only`, `exit_pair`) against Rust `trading-core`.
    """

    def __init__(
        self,
        *,
        trading_core_db_path: Path,
        sse: Any = None,
        policy: dict[str, dict[str, Any]] | None = None,
        executor: Callable[[dict[str, Any]], Awaitable[dict[str, Any]]] | None = None,
        timeout_s: float = 5.0,
        default_environment: str = "offline_sim",
    ) -> None:
        self.db_path = Path(trading_core_db_path)
        self.sse = sse
        self.policy: dict[str, dict[str, Any]] = policy or {}
        self.executor = executor
        self.timeout_s = timeout_s
        self.default_environment = default_environment
        self._receipts: dict[str, ControlReceipt] = {}
        self._locks: dict[str, asyncio.Lock] = {}

    def _read_rust_receipt(self, request_id: str) -> ControlReceipt | None:
        if not self.db_path.exists():
            return None
        uri = f"file:{self.db_path.resolve().as_posix()}?mode=ro"
        conn = sqlite3.connect(uri, uri=True, timeout=2.0)
        conn.row_factory = sqlite3.Row
        try:
            exists = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='operator_control_requests'"
            ).fetchone()
            if not exists:
                return None
            row = conn.execute(
                "SELECT * FROM operator_control_requests WHERE request_id = ?",
                (request_id,),
            ).fetchone()
            if row is None:
                return None
            parsed = json.loads(row["json"])
            return ControlReceipt(
                request_id=str(row["request_id"]),
                operator=str(row["operator"]),
                action=parsed.get("action", {"type": str(row["action_type"])}),
                status=str(row["status"]),
                reason=str(row["reason"]),
                detail=str(row["detail"]),
                duplicate_of_existing=False,
                accepted_ms=int(row["accepted_ms"]),
                updated_ms=int(row["updated_ms"]),
                http_status=200 if str(row["status"]) != "failed" else 400,
            )
        finally:
            conn.close()

    def list_receipts(self, limit: int = 100) -> list[dict[str, Any]]:
        """Merge persisted Rust receipts (authoritative) with local in-flight/unknown receipts."""
        merged: dict[str, ControlReceipt] = dict(self._receipts)
        if self.db_path.exists():
            uri = f"file:{self.db_path.resolve().as_posix()}?mode=ro"
            conn = sqlite3.connect(uri, uri=True, timeout=2.0)
            conn.row_factory = sqlite3.Row
            try:
                exists = conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='operator_control_requests'"
                ).fetchone()
                if exists:
                    for row in conn.execute(
                        "SELECT * FROM operator_control_requests ORDER BY updated_ms DESC LIMIT ?",
                        (limit,),
                    ):
                        parsed = json.loads(row["json"])
                        rid = str(row["request_id"])
                        # Rust SQLite is authoritative over local "unknown"/"accepted"/"executing" cache!
                        merged[rid] = ControlReceipt(
                            request_id=rid,
                            operator=str(row["operator"]),
                            action=parsed.get("action", {"type": str(row["action_type"])}),
                            status=str(row["status"]),
                            reason=str(row["reason"]),
                            detail=str(row["detail"]),
                            duplicate_of_existing=False,
                            accepted_ms=int(row["accepted_ms"]),
                            updated_ms=int(row["updated_ms"]),
                        )
            finally:
                conn.close()
        ordered = sorted(
            merged.values(), key=lambda r: (r.updated_ms, r.accepted_ms, r.request_id), reverse=True
        )
        return [r.to_dict() for r in ordered[:limit]]

    def get_receipt(self, request_id: str) -> dict[str, Any] | None:
        rust_rec = self._read_rust_receipt(request_id)
        if rust_rec is not None:
            self._receipts[request_id] = rust_rec
            return rust_rec.to_dict()
        local = self._receipts.get(request_id)
        return local.to_dict() if local is not None else None

    def _publish_sse(self, rec: ControlReceipt) -> None:
        if self.sse is not None:
            self.sse.publish("control_update", rec.to_dict())

    async def submit(self, payload: dict[str, Any]) -> ControlReceipt:
        now_ms = _now_ms()
        req_id = str(payload.get("request_id") or "").strip()
        operator = str(payload.get("operator") or "").strip()
        reason = str(payload.get("reason") or "").strip()
        action = payload.get("action")
        req_scope = payload.get("scope") or {}

        if not req_id:
            return ControlReceipt(
                request_id="",
                operator=operator,
                action=action if isinstance(action, dict) else {},
                status="failed",
                reason=reason,
                detail="invalid_request: request_id is required",
                accepted_ms=now_ms,
                updated_ms=now_ms,
                http_status=400,
            )

        lock = self._locks.setdefault(req_id, asyncio.Lock())
        async with lock:
            # 1. Strict idempotency check (Rust authoritative DB first, then local cache)
            existing = self._read_rust_receipt(req_id) or self._receipts.get(req_id)
            if existing is not None:
                dup = ControlReceipt(
                    request_id=existing.request_id,
                    operator=existing.operator,
                    action=existing.action,
                    status=existing.status,
                    reason=existing.reason,
                    detail=existing.detail,
                    duplicate_of_existing=True,
                    accepted_ms=existing.accepted_ms,
                    updated_ms=existing.updated_ms,
                    http_status=200,
                )
                return dup

            if not operator or not reason or not isinstance(action, dict):
                rec = ControlReceipt(
                    request_id=req_id,
                    operator=operator,
                    action=action if isinstance(action, dict) else {},
                    status="failed",
                    reason=reason,
                    detail="invalid_request: operator, reason, and action are required",
                    accepted_ms=now_ms,
                    updated_ms=now_ms,
                    http_status=400,
                )
                self._receipts[req_id] = rec
                self._publish_sse(rec)
                return rec

            act_type = str(action.get("type") or "").strip().lower()
            if act_type not in VALID_ACTIONS:
                rec = ControlReceipt(
                    request_id=req_id,
                    operator=operator,
                    action=action,
                    status="failed",
                    reason=reason,
                    detail=f"invalid_action:{act_type}",
                    accepted_ms=now_ms,
                    updated_ms=now_ms,
                    http_status=400,
                )
                self._receipts[req_id] = rec
                self._publish_sse(rec)
                return rec

            # 2. Fail-closed operator & scope authorization
            policy_scope = self.policy.get(operator)
            if policy_scope is None:
                rec = ControlReceipt(
                    request_id=req_id,
                    operator=operator,
                    action=action,
                    status="failed",
                    reason=reason,
                    detail=f"unauthorized_operator:{operator}",
                    accepted_ms=now_ms,
                    updated_ms=now_ms,
                    http_status=403,
                )
                self._receipts[req_id] = rec
                self._publish_sse(rec)
                return rec

            env = str(payload.get("environment") or self.default_environment).strip()
            target_strat = action.get("strategy_instance_id")
            target_accts = [str(action["account"])] if action.get("account") else []
            for label, sc in [("policy", policy_scope), ("request_scope", req_scope)]:
                ok, why = _scope_permits(sc, act_type, env, target_strat, target_accts)
                if not ok:
                    rec = ControlReceipt(
                        request_id=req_id,
                        operator=operator,
                        action=action,
                        status="failed",
                        reason=reason,
                        detail=f"unauthorized_scope:{label}_{why}",
                        accepted_ms=now_ms,
                        updated_ms=now_ms,
                        http_status=403,
                    )
                    self._receipts[req_id] = rec
                    self._publish_sse(rec)
                    return rec

            # 3. Record `accepted` before dispatching to Rust core
            rec = ControlReceipt(
                request_id=req_id,
                operator=operator,
                action=action,
                status="accepted",
                reason=reason,
                detail="accepted_forwarding_to_rust_core",
                accepted_ms=now_ms,
                updated_ms=now_ms,
                http_status=202,
            )
            self._receipts[req_id] = rec
            self._publish_sse(rec)

            if self.executor is None:
                rec.status = "failed"
                rec.detail = "rust_control_executor_not_configured"
                rec.updated_ms = _now_ms()
                rec.http_status = 503
                self._receipts[req_id] = rec
                self._publish_sse(rec)
                return rec

            rec.status = "executing"
            rec.detail = "executing_in_rust_core"
            rec.updated_ms = _now_ms()
            self._receipts[req_id] = rec
            self._publish_sse(rec)

            try:
                core_resp = await asyncio.wait_for(
                    self.executor(
                        {
                            "request_id": req_id,
                            "operator": operator,
                            "scope": req_scope,
                            "action": action,
                            "reason": reason,
                            "environment": env,
                            "requested_ms": now_ms,
                        }
                    ),
                    timeout=self.timeout_s,
                )
                status = str(core_resp.get("status") or "unknown").lower()
                if status not in VALID_STATUSES:
                    status = "unknown"
                rec.status = status
                rec.detail = str(core_resp.get("detail") or f"core_status:{status}")
                rec.updated_ms = int(core_resp.get("updated_ms") or _now_ms())
                rec.http_status = 200 if status in ("accepted", "executing", "succeeded") else (
                    403 if "unauthorized" in rec.detail else 200
                )
            except asyncio.TimeoutError:
                rec.status = "unknown"
                rec.detail = f"rust_core_timeout_after_{self.timeout_s}s_status_unknown"
                rec.updated_ms = _now_ms()
                rec.http_status = 202
            except Exception as exc:
                rec.status = "unknown"
                rec.detail = f"rust_core_transport_error_status_unknown:{exc}"
                rec.updated_ms = _now_ms()
                rec.http_status = 202

            self._receipts[req_id] = rec
            self._publish_sse(rec)
            return rec
