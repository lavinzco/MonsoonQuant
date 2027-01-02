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
import hmac
import json
import sqlite3
import time
from collections import OrderedDict
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Awaitable, Callable

VALID_ACTIONS = {"pause_open", "reduce_only", "exit_pair", "resume_open", "clear_reduce_only"}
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
        token_to_operator: dict[str, str] | None = None,
        require_auth: bool = False,
        executor: Callable[[dict[str, Any]], Awaitable[dict[str, Any]]] | None = None,
        timeout_s: float = 5.0,
        default_environment: str = "offline_sim",
        max_cache_entries: int = 4096,
    ) -> None:
        self.db_path = Path(trading_core_db_path)
        self.sse = sse
        self.policy: dict[str, dict[str, Any]] = policy or {}
        self.token_to_operator: dict[str, str] = {
            str(k): str(v) for k, v in (token_to_operator or {}).items() if str(k).strip()
        }
        self.require_auth = bool(require_auth)
        self.executor = executor
        self.timeout_s = timeout_s
        self.default_environment = default_environment
        self.max_cache_entries = max(64, int(max_cache_entries))
        self._receipts: OrderedDict[str, ControlReceipt] = OrderedDict()
        self._locks: OrderedDict[str, asyncio.Lock] = OrderedDict()

    def _cache_receipt(self, req_id: str, rec: ControlReceipt) -> None:
        self._receipts[req_id] = rec
        self._receipts.move_to_end(req_id)
        while len(self._receipts) > self.max_cache_entries:
            self._receipts.popitem(last=False)

    def _get_lock(self, req_id: str) -> asyncio.Lock:
        lock = self._locks.get(req_id)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[req_id] = lock
        else:
            self._locks.move_to_end(req_id)
        while len(self._locks) > self.max_cache_entries:
            k, v = next(iter(self._locks.items()))
            if v.locked():
                break
            self._locks.pop(k, None)
        return lock

    def _authenticate_bearer(self, auth_header: str | None) -> tuple[bool, str | None, str]:
        """Fail-closed Bearer token verification when auth is required or tokens are configured."""
        if not self.require_auth and not self.token_to_operator:
            return True, None, "auth_not_configured"
        if not self.token_to_operator:
            return False, None, "unauthenticated: operator tokens not configured"
        hdr = (auth_header or "").strip()
        if not hdr.lower().startswith("bearer "):
            return False, None, "unauthenticated: missing Bearer token"
        presented = hdr[7:].strip()
        if not presented:
            return False, None, "unauthenticated: empty Bearer token"
        for expected_tok, op_id in self.token_to_operator.items():
            if hmac.compare_digest(presented, expected_tok):
                return True, op_id, "ok"
        return False, None, "unauthenticated: invalid Bearer token"

    def _resolve_pair_scope_target(self, pair_id: str) -> tuple[str | None, list[str]]:
        """Look up (strategy_instance_id, [long_account_key, short_account_key]) for exit_pair."""
        if not pair_id or not self.db_path.exists():
            return None, []
        uri = f"file:{self.db_path.resolve().as_posix()}?mode=ro"
        conn = sqlite3.connect(uri, uri=True, timeout=2.0)
        conn.row_factory = sqlite3.Row
        try:
            exists = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='positions'"
            ).fetchone()
            if not exists:
                return None, []
            row = conn.execute(
                "SELECT strategy_instance_id, long_environment, long_account_id, "
                "short_environment, short_account_id, json FROM positions WHERE pair_id = ?",
                (pair_id,),
            ).fetchone()
            if row is None:
                return None, []
            parsed = json.loads(row["json"])
            strat = str(row["strategy_instance_id"] or "").strip() or None
            accts: list[str] = []
            long_ven = str(parsed.get("long_venue") or "").strip().lower()
            short_ven = str(parsed.get("short_venue") or "").strip().lower()
            long_env = str(row["long_environment"] or "").strip()
            long_aid = str(row["long_account_id"] or "").strip()
            short_env = str(row["short_environment"] or "").strip()
            short_aid = str(row["short_account_id"] or "").strip()
            if long_env and long_ven and long_aid:
                accts.append(f"{long_env}:{long_ven}:{long_aid}")
            if short_env and short_ven and short_aid:
                short_k = f"{short_env}:{short_ven}:{short_aid}"
                if short_k not in accts:
                    accts.append(short_k)
            return strat, accts
        finally:
            conn.close()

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

    async def submit(
        self, payload: dict[str, Any], *, auth_header: str | None = None
    ) -> ControlReceipt:
        now_ms = _now_ms()
        req_id = str(payload.get("request_id") or "").strip()
        operator = str(payload.get("operator") or "").strip()
        reason = str(payload.get("reason") or "").strip()
        action = payload.get("action")
        req_scope = payload.get("scope") or {}

        # 0. Authenticate Bearer token BEFORE mutating caches or locks (prevents 401/403 poisoning & OOM)
        auth_ok, authed_op, auth_reason = self._authenticate_bearer(auth_header)
        if not auth_ok:
            return ControlReceipt(
                request_id=req_id,
                operator=operator,
                action=action if isinstance(action, dict) else {},
                status="failed",
                reason=reason,
                detail=auth_reason,
                accepted_ms=now_ms,
                updated_ms=now_ms,
                http_status=401,
            )
        if authed_op is not None:
            if operator and operator != authed_op:
                return ControlReceipt(
                    request_id=req_id,
                    operator=operator,
                    action=action if isinstance(action, dict) else {},
                    status="failed",
                    reason=reason,
                    detail=f"unauthorized_operator: token belongs to '{authed_op}', not '{operator}'",
                    accepted_ms=now_ms,
                    updated_ms=now_ms,
                    http_status=403,
                )
            operator = authed_op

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

        if not operator or not reason or not isinstance(action, dict):
            return ControlReceipt(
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

        act_type = str(action.get("type") or "").strip().lower()
        if act_type not in VALID_ACTIONS:
            return ControlReceipt(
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

        # 1. Fail-closed operator & scope authorization (never caches rejected request_id!)
        policy_scope = self.policy.get(operator)
        if policy_scope is None:
            return ControlReceipt(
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

        env = str(payload.get("environment") or self.default_environment).strip()
        if act_type == "exit_pair":
            pair_id = str(action.get("pair_id") or "").strip()
            if not pair_id:
                return ControlReceipt(
                    request_id=req_id,
                    operator=operator,
                    action=action,
                    status="failed",
                    reason=reason,
                    detail="invalid_request: exit_pair requires pair_id",
                    accepted_ms=now_ms,
                    updated_ms=now_ms,
                    http_status=400,
                )
            target_strat, target_accts = self._resolve_pair_scope_target(pair_id)
        else:
            raw_strat = action.get("strategy_instance_id")
            target_strat = str(raw_strat).strip() if raw_strat else None
            target_accts = [str(action["account"]).strip()] if action.get("account") else []

        for label, sc in [("policy", policy_scope), ("request_scope", req_scope)]:
            ok, why = _scope_permits(sc, act_type, env, target_strat, target_accts)
            if not ok:
                return ControlReceipt(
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

        lock = self._get_lock(req_id)
        async with lock:
            # 2. Strict idempotency check (Rust authoritative DB first, then local cache)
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
            self._cache_receipt(req_id, rec)
            self._publish_sse(rec)

            if self.executor is None:
                rec.status = "failed"
                rec.detail = "rust_control_executor_not_configured"
                rec.updated_ms = _now_ms()
                rec.http_status = 503
                self._cache_receipt(req_id, rec)
                self._publish_sse(rec)
                return rec

            rec.status = "executing"
            rec.detail = "executing_in_rust_core"
            rec.updated_ms = _now_ms()
            self._cache_receipt(req_id, rec)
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

            self._cache_receipt(req_id, rec)
            self._publish_sse(rec)
            return rec
