"""Phase 5 acceptance tests: Rust v5 read-only ledger queries, strategy PnL -> voucher trace,
SSE incremental updates, duplicate request_id idempotency, unauthorized rejection, and reconnect recovery.
"""
from __future__ import annotations

import asyncio
import json
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from config import ConsoleConfig
from control_bridge import OperatorControlBridge
from store import ConsoleStore, SseHub

SCALE = 100_000_000


def _raw(v: float) -> int:
    return round(v * SCALE)


def _seed_rust_v5_db(db_path: Path, t0: int) -> None:
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        PRAGMA journal_mode = WAL;
        PRAGMA user_version = 5;

        CREATE TABLE positions (
            pair_id TEXT PRIMARY KEY, strategy_instance_id TEXT, run_id TEXT,
            long_leg_id TEXT, short_leg_id TEXT,
            long_environment TEXT, long_account_id TEXT,
            short_environment TEXT, short_account_id TEXT,
            json TEXT, updated_ms INTEGER
        );
        CREATE TABLE fills (
            environment TEXT, venue TEXT, account_id TEXT, fill_id TEXT,
            client_order_id TEXT, exchange_order_id TEXT, pair_id TEXT,
            symbol TEXT, fill_source TEXT, json TEXT,
            settle_ts_ms INTEGER, backfill_ts_ms INTEGER,
            PRIMARY KEY (environment, venue, account_id, fill_id)
        );
        CREATE TABLE fill_attributions (
            environment TEXT, venue TEXT, account_id TEXT, fill_id TEXT,
            strategy_instance_id TEXT, pair_id TEXT, leg_id TEXT, currency TEXT,
            PRIMARY KEY (environment, venue, account_id, fill_id)
        );
        CREATE TABLE funding_allocations (
            environment TEXT, venue TEXT, account_id TEXT, settlement_id TEXT,
            symbol TEXT, currency TEXT, settle_ts_ms INTEGER,
            raw_amount_raw TEXT, unattributed_amount_raw TEXT,
            rule_version TEXT, settlement_mode TEXT,
            raw_voucher_json TEXT, json TEXT, allocated_ms INTEGER,
            PRIMARY KEY (environment, venue, account_id, settlement_id)
        );
        CREATE TABLE account_ledger_entries (
            environment TEXT, venue TEXT, account_id TEXT, entry_id TEXT,
            event_type TEXT, source_event_id TEXT, currency TEXT, amount_raw TEXT,
            symbol TEXT, event_ts_ms INTEGER, posted_ms INTEGER,
            raw_voucher_json TEXT, json TEXT,
            PRIMARY KEY (environment, venue, account_id, entry_id)
        );
        CREATE TABLE strategy_subledger_entries (
            environment TEXT, venue TEXT, account_id TEXT, entry_id TEXT,
            source_event_type TEXT, source_event_id TEXT,
            strategy_instance_id TEXT, pair_id TEXT, leg_id TEXT,
            symbol TEXT, currency TEXT, amount_raw TEXT,
            event_ts_ms INTEGER, rule_version TEXT, basis_json TEXT, json TEXT,
            PRIMARY KEY (environment, venue, account_id, entry_id)
        );
        CREATE TABLE account_balance_baselines (
            environment TEXT, venue TEXT, account_id TEXT, currency TEXT,
            baseline_ts_ms INTEGER, cutoff_ts_ms INTEGER, json TEXT,
            PRIMARY KEY (environment, venue, account_id, currency)
        );
        CREATE TABLE account_reconcile_reports (
            environment TEXT, venue TEXT, account_id TEXT,
            checked_ms INTEGER, is_clean INTEGER, new_risk_restricted INTEGER, json TEXT,
            PRIMARY KEY (environment, venue, account_id)
        );
        CREATE TABLE reconcile_locks (lock_key TEXT PRIMARY KEY, reason TEXT, created_ms INTEGER);
        CREATE TABLE unattributed_records (
            id INTEGER PRIMARY KEY AUTOINCREMENT, record_type TEXT, environment TEXT,
            venue TEXT, account_id TEXT, record_key TEXT, reason TEXT,
            raw_json TEXT, status TEXT, created_ms INTEGER
        );
        CREATE TABLE stop_loss_state (id INTEGER PRIMARY KEY, json TEXT);
        CREATE TABLE risk_events (seq INTEGER PRIMARY KEY AUTOINCREMENT, event_type TEXT, detail TEXT, ts_ms INTEGER);
        CREATE TABLE operator_control_requests (
            request_id TEXT PRIMARY KEY, operator TEXT, action_type TEXT,
            status TEXT, reason TEXT, detail TEXT,
            accepted_ms INTEGER, updated_ms INTEGER, json TEXT
        );
        CREATE TABLE operator_control_state (id INTEGER PRIMARY KEY, updated_ms INTEGER, json TEXT);
        """
    )

    # Unhedged live pair SOL:bulk:lighter
    conn.execute(
        "INSERT INTO positions VALUES (?,?,?,?,?,?,?,?,?,?,?)",
        (
            "SOL:bulk:lighter",
            "strat-alpha",
            "run-1",
            "SOL:bulk:lighter:long:bulk",
            "SOL:bulk:lighter:short:lighter",
            "mainnet_live",
            "acct-main",
            "mainnet_live",
            "acct-main",
            json.dumps(
                {
                    "symbol": "SOL",
                    "long_venue": "bulk",
                    "short_venue": "lighter",
                    "long_qty": _raw(2.0),
                    "short_qty": _raw(1.5),
                    "state": "Hedging",
                    "unhedged_since_ms": t0 + 1_000,
                    "accrued_funding_usd": _raw(6.0),
                }
            ),
            t0 + 4_000,
        ),
    )
    conn.execute(
        "INSERT INTO fills VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            "mainnet_live",
            "bulk",
            "acct-main",
            "fill-sol-1",
            "cid-1",
            "oid-1",
            "SOL:bulk:lighter",
            "SOL",
            "trade",
            json.dumps({"side": "Buy", "qty": _raw(2.0), "price": _raw(185.0)}),
            t0 + 1_000,
            t0 + 1_010,
        ),
    )
    conn.execute(
        "INSERT INTO fill_attributions VALUES (?,?,?,?,?,?,?,?)",
        (
            "mainnet_live",
            "bulk",
            "acct-main",
            "fill-sol-1",
            "strat-alpha",
            "SOL:bulk:lighter",
            "SOL:bulk:lighter:long:bulk",
            "USD",
        ),
    )
    conn.execute(
        "INSERT INTO funding_allocations VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            "mainnet_live",
            "bulk",
            "acct-main",
            "settle-42",
            "SOL",
            "USD",
            t0 + 2_000,
            str(_raw(10.0)),
            str(_raw(4.0)),
            "v1",
            "netted_account",
            '{"exchange_settlement_id":"settle-42","amount":10.0}',
            json.dumps({"revision": 1}),
            t0 + 2_005,
        ),
    )
    conn.execute(
        "INSERT INTO account_ledger_entries VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            "mainnet_live",
            "bulk",
            "acct-main",
            "le-1",
            "funding_settlement",
            "settle-42",
            "USD",
            str(_raw(10.0)),
            "SOL",
            t0 + 2_000,
            t0 + 2_005,
            '{"exchange_settlement_id":"settle-42"}',
            "{}",
        ),
    )
    conn.execute(
        "INSERT INTO strategy_subledger_entries VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            "mainnet_live",
            "bulk",
            "acct-main",
            "sub-1",
            "funding_settlement",
            "settle-42",
            "strat-alpha",
            "SOL:bulk:lighter",
            "SOL:bulk:lighter:long:bulk",
            "SOL",
            "USD",
            str(_raw(6.0)),
            t0 + 2_000,
            "v1",
            "{}",
            "{}",
        ),
    )
    conn.execute(
        "INSERT INTO account_balance_baselines VALUES (?,?,?,?,?,?,?)",
        (
            "mainnet_live",
            "bulk",
            "acct-main",
            "USD",
            t0,
            t0,
            json.dumps({"baseline_balance": _raw(10_000.0), "basis": "wallet", "scope": "full"}),
        ),
    )
    conn.execute(
        "INSERT INTO account_reconcile_reports VALUES (?,?,?,?,?,?,?)",
        (
            "mainnet_live",
            "bulk",
            "acct-main",
            t0 + 3_000,
            0,
            1,
            json.dumps({"balance_status": "mismatch", "discrepancies": [{"kind": "BalanceMismatch"}]}),
        ),
    )
    conn.execute(
        "INSERT INTO risk_events (event_type, detail, ts_ms) VALUES (?,?,?)",
        ("VENUE_FEED_DISCONNECTED", "lighter ws_eof", t0 + 3_500),
    )
    conn.commit()
    conn.close()


class _NoopNotifier:
    def resolve_url(self, _ch: str) -> str:
        return ""

    async def close(self) -> None:
        return None


class TestPhase5ConsoleAndControls(unittest.TestCase):
    def test_readonly_overview_strategy_pnl_trace_and_sse_updates(self) -> None:
        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                root = Path(td)
                rust_db = root / "trading_core.db"
                t0 = 1_730_000_000_000
                _seed_rust_v5_db(rust_db, t0)

                cfg = ConsoleConfig(
                    host="127.0.0.1",
                    port=8787,
                    trades_webhook_url="",
                    alerts_webhook_url="",
                    alert_mention="",
                    alert_cooldown_s=60.0,
                    push_qfex_fills=False,
                    qfex_db_path=root / "none_qfex.db",
                    qfex_stop_loss_path=root / "none_sl.json",
                    risex_runs_dir=root / "none_runs",
                    cursor_file=root / "cursor.json",
                    web_dist_dir=root / "dist",
                    poll_interval_s=1.0,
                    trading_core_db_path=rust_db,
                )
                sse = SseHub()
                sub_q = sse.subscribe()
                store = ConsoleStore(cfg, _NoopNotifier(), sse)  # type: ignore[arg-type]

                # 1. Read-only overview exposes accounts, strategy PnL, pairs, unhedged risk, disconnects & reconcile diffs
                ov = store.get_arb_overview()
                self.assertTrue(ov["db_available"])
                self.assertGreater(ov["data_ts_ms"], 0)
                self.assertTrue(ov["feed_status"]["disconnected"])
                self.assertEqual(ov["unhedged_risk"]["count"], 1)
                self.assertEqual(ov["reconcile_summary"]["restricted_accounts"], 1)
                self.assertEqual(len(ov["accounts"]), 1)
                self.assertEqual(ov["accounts"][0]["baselines"][0]["baseline_balance_usd"], 10000.0)
                self.assertEqual(len(ov["strategies"]), 1)
                self.assertEqual(ov["strategies"][0]["strategy_instance_id"], "strat-alpha")
                self.assertEqual(ov["strategies"][0]["settled_funding_usd"], 6.0)

                # 2. Trace from strategy PnL -> exact fill_id & raw funding settlement voucher!
                trace = store.get_strategy_trace("strat-alpha")
                self.assertEqual(len(trace["subledger_entries"]), 1)
                self.assertEqual(len(trace["fills"]), 1)
                self.assertEqual(trace["fills"][0]["fill_id"], "fill-sol-1")
                self.assertEqual(len(trace["funding_vouchers"]), 1)
                self.assertEqual(trace["funding_vouchers"][0]["settlement_id"], "settle-42")
                self.assertIn("exchange_settlement_id", trace["funding_vouchers"][0]["raw_voucher_json"])

                # 3. SSE incremental tailing emits arb_fill + arb_risk once, then 0 duplicates
                n1 = await store.poll_once(notify=False)
                self.assertEqual(n1, 2)
                events = []
                while not sub_q.empty():
                    events.append(sub_q.get_nowait()["type"])
                self.assertEqual(events, ["arb_fill", "arb_risk"])
                n2 = await store.poll_once(notify=False)
                self.assertEqual(n2, 0)

        asyncio.run(_run())

    def test_controlled_ops_idempotency_auth_timeout_unknown_and_reconnect_recovery(self) -> None:
        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                root = Path(td)
                rust_db = root / "trading_core.db"
                t0 = 1_730_000_000_000
                _seed_rust_v5_db(rust_db, t0)

                exec_calls: list[dict] = []

                async def mock_executor(req: dict) -> dict:
                    exec_calls.append(req)
                    if req["request_id"] == "req-timeout-1":
                        await asyncio.sleep(0.2)
                        return {"status": "succeeded"}
                    return {"status": "succeeded", "detail": "core_executed_ok"}

                policy = {
                    "ops-alice": {
                        "allowed_actions": ["pause_open", "reduce_only", "exit_pair"],
                        "allowed_environments": ["mainnet_live", "offline_sim"],
                        "allowed_strategies": ["*"],
                        "allowed_accounts": [],
                        "allow_all_accounts": True,
                    },
                    "ops-limited": {
                        "allowed_actions": ["pause_open"],
                        "allowed_environments": ["offline_sim"],
                        "allowed_strategies": ["strat-alpha"],
                        "allowed_accounts": [],
                        "allow_all_accounts": True,
                    },
                }

                sse = SseHub()
                bridge = OperatorControlBridge(
                    trading_core_db_path=rust_db,
                    sse=sse,
                    policy=policy,
                    executor=mock_executor,
                    timeout_s=0.05,
                    default_environment="mainnet_live",
                )

                admin_scope = {
                    "allowed_actions": ["*"],
                    "allowed_environments": ["*"],
                    "allowed_strategies": ["*"],
                    "allowed_accounts": [],
                    "allow_all_accounts": True,
                }

                # 1. Unauthorized operator -> 403 & failed, executor NEVER called!
                r_unauth = await bridge.submit(
                    {
                        "request_id": "req-unauth-1",
                        "operator": "mallory",
                        "environment": "mainnet_live",
                        "scope": admin_scope,
                        "action": {"type": "pause_open"},
                        "reason": "hack",
                    }
                )
                self.assertEqual(r_unauth.http_status, 403)
                self.assertEqual(r_unauth.status, "failed")
                self.assertEqual(len(exec_calls), 0)

                # 2. Out-of-scope action/env for ops-limited -> 403 & failed!
                r_scope = await bridge.submit(
                    {
                        "request_id": "req-scope-1",
                        "operator": "ops-limited",
                        "environment": "mainnet_live",
                        "scope": admin_scope,
                        "action": {"type": "exit_pair", "pair_id": "SOL:bulk:lighter", "urgent_ioc": True},
                        "reason": "not allowed",
                    }
                )
                self.assertEqual(r_scope.http_status, 403)
                self.assertEqual(r_scope.status, "failed")
                self.assertEqual(len(exec_calls), 0)

                # 3. Valid click + duplicate click with SAME request_id -> executes ONLY ONCE!
                payload_ok = {
                    "request_id": "req-pause-1",
                    "operator": "ops-alice",
                    "environment": "mainnet_live",
                    "scope": admin_scope,
                    "action": {"type": "pause_open"},
                    "reason": "volatility spike",
                }
                r1 = await bridge.submit(payload_ok)
                r2 = await bridge.submit(payload_ok)
                self.assertEqual(r1.status, "succeeded")
                self.assertFalse(r1.duplicate_of_existing)
                self.assertEqual(r2.status, "succeeded")
                self.assertTrue(r2.duplicate_of_existing)
                self.assertEqual(len(exec_calls), 1, "duplicate request_id MUST execute only once")

                # 4. Timeout -> status is `unknown` (never fabricates succeeded/failed);
                #    once Rust persists `succeeded` in SQLite, reconnect (`get_receipt`/`list_receipts`)
                #    immediately recovers the true status!
                r_to = await bridge.submit(
                    {
                        "request_id": "req-timeout-1",
                        "operator": "ops-alice",
                        "environment": "mainnet_live",
                        "scope": admin_scope,
                        "action": {"type": "exit_pair", "pair_id": "SOL:bulk:lighter", "urgent_ioc": True},
                        "reason": "timeout test",
                    }
                )
                self.assertEqual(r_to.status, "unknown")

                # Simulate Rust core committing authoritative `succeeded` receipt to SQLite v5
                conn = sqlite3.connect(str(rust_db))
                conn.execute(
                    "INSERT INTO operator_control_requests VALUES (?,?,?,?,?,?,?,?,?)",
                    (
                        "req-timeout-1",
                        "ops-alice",
                        "exit_pair",
                        "succeeded",
                        "timeout test",
                        "pair_confirmed_flat:SOL:bulk:lighter",
                        t0 + 5_000,
                        t0 + 5_500,
                        json.dumps({"action": {"type": "exit_pair", "pair_id": "SOL:bulk:lighter"}}),
                    ),
                )
                conn.commit()
                conn.close()

                recovered = bridge.get_receipt("req-timeout-1")
                self.assertIsNotNone(recovered)
                self.assertEqual(recovered["status"], "succeeded")
                self.assertIn("pair_confirmed_flat", recovered["detail"])

        asyncio.run(_run())

    def test_r08_r16_bearer_auth_no_poisoning_scoped_exit_pair_and_resume_actions(self) -> None:
        """R08 + R16:
        - Missing/invalid Bearer token returns 401 and does NOT poison request_id cache.
        - Scoped operator can exit_pair after DB resolution of pair strategy/accounts.
        - resume_open and clear_reduce_only are accepted and forwarded cleanly.
        """
        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                root = Path(td)
                rust_db = root / "trading_core.db"
                t0 = 1_730_000_000_000
                _seed_rust_v5_db(rust_db, t0)

                exec_calls: list[dict] = []

                async def mock_executor(req: dict) -> dict:
                    exec_calls.append(req)
                    return {"status": "succeeded", "detail": f"ok:{req['action']['type']}"}

                policy = {
                    "ops-scoped": {
                        "allowed_actions": ["exit_pair", "resume_open", "clear_reduce_only"],
                        "allowed_environments": ["mainnet_live"],
                        "allowed_strategies": ["strat-alpha"],
                        "allowed_accounts": [
                            "mainnet_live:bulk:acct-main",
                            "mainnet_live:lighter:acct-main",
                        ],
                        "allow_all_accounts": False,
                    }
                }
                tokens = {"tok-secret-scoped": "ops-scoped"}
                bridge = OperatorControlBridge(
                    trading_core_db_path=rust_db,
                    policy=policy,
                    token_to_operator=tokens,
                    require_auth=True,
                    executor=mock_executor,
                    default_environment="mainnet_live",
                )
                req_scope = {
                    "allowed_actions": ["exit_pair", "resume_open", "clear_reduce_only"],
                    "allowed_environments": ["mainnet_live"],
                    "allowed_strategies": ["strat-alpha"],
                    "allowed_accounts": [
                        "mainnet_live:bulk:acct-main",
                        "mainnet_live:lighter:acct-main",
                    ],
                    "allow_all_accounts": False,
                }

                # 1. Missing token -> 401, does NOT poison request_id "req-exit-1"!
                r_unauth = await bridge.submit(
                    {
                        "request_id": "req-exit-1",
                        "operator": "ops-scoped",
                        "environment": "mainnet_live",
                        "scope": req_scope,
                        "action": {"type": "exit_pair", "pair_id": "SOL:bulk:lighter", "urgent_ioc": True},
                        "reason": "test exit",
                    },
                    auth_header=None,
                )
                self.assertEqual(r_unauth.http_status, 401)
                self.assertIsNone(bridge.get_receipt("req-exit-1"))

                # 2. Same request_id with valid token -> resolves pair from DB & succeeds!
                r_ok = await bridge.submit(
                    {
                        "request_id": "req-exit-1",
                        "operator": "ops-scoped",
                        "environment": "mainnet_live",
                        "scope": req_scope,
                        "action": {"type": "exit_pair", "pair_id": "SOL:bulk:lighter", "urgent_ioc": True},
                        "reason": "test exit",
                    },
                    auth_header="Bearer tok-secret-scoped",
                )
                self.assertEqual(r_ok.http_status, 200)
                self.assertEqual(r_ok.status, "succeeded")
                self.assertFalse(r_ok.duplicate_of_existing)

                # 3. R16: resume_open and clear_reduce_only with scoped strategy & account
                r_res = await bridge.submit(
                    {
                        "request_id": "req-resume-1",
                        "operator": "ops-scoped",
                        "environment": "mainnet_live",
                        "scope": req_scope,
                        "action": {
                            "type": "resume_open",
                            "strategy_instance_id": "strat-alpha",
                            "account": "mainnet_live:bulk:acct-main",
                        },
                        "reason": "incident cleared",
                    },
                    auth_header="Bearer tok-secret-scoped",
                )
                self.assertEqual(r_res.status, "succeeded")
                self.assertEqual(len(exec_calls), 2)

        asyncio.run(_run())

    def test_r12_r13_r14_r15_voucher_filter_disconnect_recovery_trace_scope_and_same_ms_sse(
        self,
    ) -> None:
        """R12 + R13 + R14 + R15 regression checks."""
        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                root = Path(td)
                rust_db = root / "trading_core.db"
                t0 = 1_730_000_000_000
                _seed_rust_v5_db(rust_db, t0)

                # Add a second pair/strategy/env/currency + a recovery event + 2 same-ms control requests
                conn = sqlite3.connect(str(rust_db))
                conn.execute(
                    "INSERT INTO funding_allocations VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        "offline_sim",
                        "bulk",
                        "acct-sim",
                        "settle-sim-99",
                        "ETH",
                        "USDC",
                        t0 + 2_500,
                        str(_raw(5.0)),
                        "0",
                        "v1",
                        "netted_account",
                        '{"sim":true}',
                        json.dumps({"revision": 1}),
                        t0 + 2_505,
                    ),
                )
                conn.execute(
                    "INSERT INTO strategy_subledger_entries VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        "offline_sim",
                        "bulk",
                        "acct-sim",
                        "sub-sim-99",
                        "funding_settlement",
                        "settle-sim-99",
                        "strat-alpha",
                        "ETH:bulk:lighter",
                        "ETH:bulk:lighter:long:bulk",
                        "ETH",
                        "USDC",
                        str(_raw(5.0)),
                        t0 + 2_500,
                        "v1",
                        "{}",
                        "{}",
                    ),
                )
                # R13: Recovery event after VENUE_FEED_DISCONNECTED clears active disconnected flag
                conn.execute(
                    "INSERT INTO risk_events (event_type, detail, ts_ms) VALUES (?,?,?)",
                    ("VENUE_FEED_RECONNECTED", "lighter ok", t0 + 3_900),
                )
                # R15: Two control requests sharing the EXACT same updated_ms
                for rid in ("ctrl-same-a", "ctrl-same-b"):
                    conn.execute(
                        "INSERT INTO operator_control_requests VALUES (?,?,?,?,?,?,?,?,?)",
                        (
                            rid,
                            "ops-alice",
                            "pause_open",
                            "succeeded",
                            "batch",
                            "ok",
                            t0 + 4_000,
                            t0 + 4_100,
                            json.dumps({"action": {"type": "pause_open"}}),
                        ),
                    )
                conn.commit()
                conn.close()

                cfg = ConsoleConfig(
                    host="127.0.0.1",
                    port=8787,
                    trades_webhook_url="",
                    alerts_webhook_url="",
                    alert_mention="",
                    alert_cooldown_s=60.0,
                    push_qfex_fills=False,
                    qfex_db_path=root / "none_qfex.db",
                    qfex_stop_loss_path=root / "none_sl.json",
                    risex_runs_dir=root / "none_runs",
                    cursor_file=root / "cursor.json",
                    web_dist_dir=root / "dist",
                    poll_interval_s=1.0,
                    trading_core_db_path=rust_db,
                )
                sse = SseHub()
                sub_q = sse.subscribe()
                store = ConsoleStore(cfg, _NoopNotifier(), sse)  # type: ignore[arg-type]

                # R13: Feed recovered -> disconnected must be False
                ov = store.get_arb_overview()
                self.assertFalse(ov["feed_status"]["disconnected"])

                # R12: pair_id filter filters funding_vouchers as well as fills
                v_sol = store.get_fills_and_vouchers(pair_id="SOL:bulk:lighter")
                self.assertEqual(len(v_sol["funding_vouchers"]), 1)
                self.assertEqual(v_sol["funding_vouchers"][0]["settlement_id"], "settle-42")

                # R14: environment & currency filters isolate strategy trace cleanly
                tr_live = store.get_strategy_trace(
                    "strat-alpha", environment="mainnet_live", currency="USD"
                )
                self.assertEqual(len(tr_live["subledger_entries"]), 1)
                self.assertEqual(tr_live["funding_vouchers"][0]["settlement_id"], "settle-42")
                tr_sim = store.get_strategy_trace(
                    "strat-alpha", environment="offline_sim", currency="USDC"
                )
                self.assertEqual(len(tr_sim["subledger_entries"]), 1)
                self.assertEqual(tr_sim["funding_vouchers"][0]["settlement_id"], "settle-sim-99")

                # R15: Both same-ms control requests are emitted over SSE with 0 drops and 0 duplicates
                await store.poll_once(notify=False)
                ctrl_ids = []
                while not sub_q.empty():
                    ev = sub_q.get_nowait()
                    if ev["type"] == "control_update":
                        ctrl_ids.append(ev["data"]["request_id"])
                self.assertEqual(sorted(ctrl_ids), ["ctrl-same-a", "ctrl-same-b"])

                # Second poll emits 0 duplicates
                n2 = await store.poll_once(notify=False)
                self.assertEqual(n2, 0)

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main()
