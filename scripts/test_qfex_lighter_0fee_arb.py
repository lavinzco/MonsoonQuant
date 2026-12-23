#!/usr/bin/env python3
"""Unit, historical overlap replay, and fault-injection tests for scripts/qfex_lighter_0fee_arb.py."""

from __future__ import annotations

import asyncio
import json
import os
import sys
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
from typing import Dict, List, Optional, Tuple

sys.path.insert(0, str(Path(__file__).resolve().parent))

import qfex_lighter_0fee_arb as arb

D = Decimal


def make_state(
    symbol: str = "SNDK-USD",
    market_id: int = 11649,
    q_lot: float = 0.001,
    q_min: float = 0.001,
    l_size_dec: int = 3,
    l_min: float = 0.001,
    warmup_secs: float = 2.0,
    mode: str = "shadow",
) -> arb.SymbolState:
    base = arb.canonical_base(symbol)
    cfg = arb.StrategyConfig(
        mode=mode,
        symbols=[symbol],
        order_usd=40.0,
        max_pair_inv_usd=150.0,
        max_total_inv_usd=300.0,
        warmup_secs=warmup_secs,
        shadow_hedge_delay_secs=0.05,
    )
    q_inst = arb.QfexInstrument(symbol, base, tick_size=0.01, lot_size=q_lot, min_qty=q_min, supports_alo=True)
    l_mkt = arb.LighterMarket(base, market_id=market_id, size_decimals=l_size_dec, price_decimals=2, min_base_amount=l_min)
    return arb.SymbolState(q_inst, l_mkt, cfg)


class MockLighterHedger:
    """可控模拟执行器：支持延迟确认、部分成交、鉴权失败、超时与单标的阻塞故障注入。"""

    def __init__(self) -> None:
        self.sent_orders: List[Tuple[int, int, str, Decimal, float]] = []
        self.gates: Dict[int, asyncio.Event] = {}
        self.results_by_market: Dict[int, List[arb.HedgeExecResult]] = {}
        self.query_results: Dict[int, arb.HedgeExecResult] = {}

    async def send_ioc_hedge(
        self,
        market: arb.LighterMarket,
        cid: int,
        side: str,
        qty: Decimal,
        limit_px: float,
    ) -> arb.HedgeExecResult:
        self.sent_orders.append((market.market_id, cid, side, qty, limit_px))
        gate = self.gates.get(market.market_id)
        if gate is not None:
            await gate.wait()
        queue = self.results_by_market.get(market.market_id)
        if queue:
            return queue.pop(0)
        return arb.HedgeExecResult(
            status=arb.HedgeOrderState.FILLED,
            filled_qty=qty,
            avg_px=limit_px,
            info="mock_filled",
            exchange_fill_ts_ms=arb.now_ms(),
            fill_id=f"mock_{cid}",
        )

    async def query_order_status(self, market_id: int, cid: int) -> arb.HedgeExecResult:
        if cid in self.query_results:
            return self.query_results[cid]
        return arb.HedgeExecResult(
            status=arb.HedgeOrderState.UNKNOWN,
            filled_qty=D("0"),
            avg_px=0.0,
            info="mock_not_ready",
        )

    async def close(self) -> None:
        pass


class TestQfexLighterArb(unittest.TestCase):
    # =========================================================================
    # A. 原有核心回归测试（11 项）
    # =========================================================================

    def test_whitelist_enforcement(self) -> None:
        ok = arb.assert_qfex_whitelist(["SNDK-USD", "NVDA", "USA500-USD", "US100-USD", "CRCL-USD"])
        self.assertEqual(ok, ["SNDK-USD", "NVDA-USD", "USA500-USD", "US100-USD", "CRCL-USD"])

        for bad in ("AMD-USD", "OPENAI-USD", "SILVER-USD", "ORCL-USD", "SOXL-USD"):
            with self.assertRaises(ValueError):
                arb.assert_qfex_whitelist(["SNDK-USD", bad])

    def test_lighter_orderbook_incremental_and_vwap(self) -> None:
        ob = arb.LighterOrderBook()
        ob.apply_update(
            bids=[(100.00, 0.2), (99.90, 0.5)],
            asks=[(100.10, 0.2), (100.20, 0.5)],
            is_snapshot=True,
            ts_mono=10.0,
        )
        self.assertTrue(ob.valid)
        self.assertAlmostEqual(ob.best_bid, 100.00)
        self.assertAlmostEqual(ob.best_ask, 100.10)

        vwap_sell = ob.vwap_for_usd("SELL", 40.0)
        self.assertIsNotNone(vwap_sell)
        assert vwap_sell is not None
        self.assertAlmostEqual(vwap_sell, 40.0 / (0.2 + 20.0 / 99.90), places=6)

        ob.apply_update(bids=[(100.00, 0.0)], asks=[], is_snapshot=False, ts_mono=10.1)
        self.assertAlmostEqual(ob.best_bid, 99.90)

    def test_basis_ewma_and_price_ratio_guard(self) -> None:
        st = make_state(warmup_secs=2.0)
        st.q_book = arb.QfexBbo(100.04, 5.0, 100.06, 5.0, ts_mono=100.0)
        st.l_book.apply_update([(99.99, 5.0)], [(100.01, 5.0)], True, ts_mono=100.0)

        b1 = st.update_basis_1s(100.1)
        self.assertIsNotNone(b1)
        assert b1 is not None
        self.assertAlmostEqual(b1, 5.0, places=3)
        self.assertFalse(st.warmup_done())

        st.update_basis_1s(101.1)
        self.assertTrue(st.warmup_done())

        st.q_book = arb.QfexBbo(140000.0, 5.0, 140010.0, 5.0, ts_mono=101.2)
        self.assertFalse(st.books_ready(101.2))

    def test_open_vs_close_edge_and_stale_relax(self) -> None:
        st = make_state(q_lot=0.1, q_min=0.1, warmup_secs=1.0)
        st.ewma_basis_bps = 0.0
        st.basis_warmup_samples = 2

        st.q_book = arb.QfexBbo(99.98, 5.0, 100.02, 5.0, ts_mono=100.0)
        st.l_book.apply_update([(100.00, 10.0)], [(100.04, 10.0)], True, ts_mono=100.0)

        dq_buy = st.desired_quote("BUY", 100.1, total_inv_usd=0.0)
        self.assertIsNotNone(dq_buy)
        assert dq_buy is not None
        self.assertEqual(dq_buy[0], 99.98)
        self.assertFalse(dq_buy[3])

        self.assertIsNone(st.desired_quote("SELL", 100.1, total_inv_usd=0.0))

        st.q_qty = D("0.4")
        st.inv_open_mono = 100.0
        st.l_book.apply_update([(99.98, 10.0)], [(100.02, 10.0)], True, ts_mono=101.0)
        dq_close = st.desired_quote("SELL", 101.1, total_inv_usd=40.0)
        self.assertIsNotNone(dq_close)
        assert dq_close is not None
        self.assertTrue(dq_close[3])

        self.assertAlmostEqual(st.required_edge_bps("SELL", 100.0 + 1201.0), -0.3)

    def test_lighter_jump_shield_and_deterioration(self) -> None:
        st = make_state(warmup_secs=1.0)
        st.ewma_basis_bps = 0.0
        st.basis_warmup_samples = 2
        st.q_book = arb.QfexBbo(99.98, 5.0, 100.02, 5.0, ts_mono=10.0)

        st.l_book.apply_update([(99.99, 10.0)], [(100.01, 10.0)], True, ts_mono=10.0)
        cb, ca = st.record_lighter_mid_and_check_jump(10.0)
        self.assertFalse(cb or ca)

        st.l_book.apply_update([(100.00, 10.0)], [(100.02, 10.0)], True, ts_mono=10.1)
        cb, ca = st.record_lighter_mid_and_check_jump(10.1)
        self.assertFalse(cb)
        self.assertTrue(ca)
        self.assertGreater(st.cooldown_until["SELL"], 10.6)

        order = arb.RestingOrder(
            client_order_id="cid1",
            symbol="SNDK-USD",
            side="BUY",
            price=99.98,
            qty=0.4,
            is_unwinding=False,
            decision_edge_bps=2.5,
            decision_basis_bps=0.0,
            placed_mono=10.0,
        )
        st.l_book.apply_update([(100.00, 10.0)], [(100.02, 10.0)], True, ts_mono=10.1)
        self.assertIsNone(st.should_cancel_resting(order, 10.1))

        st.l_book.apply_update([(99.99, 10.0)], [(100.01, 10.0)], True, ts_mono=10.15)
        reason = st.should_cancel_resting(order, 10.15)
        self.assertIsNotNone(reason)
        assert reason is not None
        self.assertIn("edge_deteriorated", reason)

    def test_persistent_stop_loss_lock_across_restart(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sl_path = Path(td) / "stop_loss.json"
            sl = arb.PersistentStopLoss(sl_path, limit_1h_usd=5.0, limit_24h_usd=10.0)
            sl.assert_unlocked()

            locked, _ = sl.record_pnl(-3.0, now_epoch=1000.0)
            self.assertFalse(locked)

            locked, reason = sl.record_pnl(-2.5, now_epoch=1060.0)
            self.assertTrue(locked)
            self.assertIn("1h_stop_loss_hit", reason)

            sl_restarted = arb.PersistentStopLoss(sl_path, limit_1h_usd=5.0, limit_24h_usd=10.0)
            with self.assertRaises(RuntimeError):
                sl_restarted.assert_unlocked()

    def test_shadow_fill_and_ledger_schema(self) -> None:
        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                st = make_state(q_lot=0.1, q_min=0.1, l_size_dec=2, l_min=0.05, warmup_secs=1.0)
                st.cfg.out_dir = Path(td)
                st.ewma_basis_bps = 0.0
                st.basis_warmup_samples = 2
                st.q_book = arb.QfexBbo(99.98, 1.0, 100.02, 1.0, ts_mono=10.0)
                st.l_book.apply_update([(100.00, 10.0)], [(100.02, 10.0)], True, ts_mono=10.0)

                engine = arb.QfexLighterArbEngine(st.cfg, {st.symbol: st})
                await engine.place_qfex_alo(st, "BUY", 99.98, 0.4, 2.0, False)
                self.assertIsNotNone(st.bid_order)

                await engine.on_qfex_public_trade(st, trade_px=99.97, trade_qty=0.5, trade_side="SELL")
                await asyncio.gather(*list(engine._hedge_tasks))

                self.assertEqual(engine.fill_count, 1)
                self.assertEqual(st.q_qty, D("0.4"))
                self.assertEqual(st.l_qty, D("-0.4"))
                self.assertAlmostEqual(st.unhedged_delta_usd, 0.0, places=4)

                recs = [json.loads(x) for x in engine.ledger_path.read_text(encoding="utf-8").strip().splitlines()]
                q_recs = [r for r in recs if r.get("record_type") == "qfex_fill"]
                h_recs = [r for r in recs if r.get("record_type") == "hedge_fill"]
                self.assertEqual(len(q_recs), 1)
                self.assertEqual(len(h_recs), 1)
                rec = h_recs[0]
                for key in (
                    "ts_ms", "symbol", "side", "is_unwinding", "ewma_basis_bps",
                    "pre_edge_bps", "qfex_fill_px", "lighter_hedge_send_ts",
                    "lighter_exchange_fill_ts", "lighter_hedge_fill_ts",
                    "send_to_exchange_ms", "exchange_to_confirm_ms",
                    "lighter_hedge_px", "realized_spread_bps", "raw_spread_bps",
                    "slippage_vs_decision_bps", "unhedged_delta_usd",
                    "account_pnl_usd", "model_score_usd",
                ):
                    self.assertIn(key, rec)
                self.assertGreaterEqual(rec["hedge_latency_ms"], 40)
                self.assertGreater(rec["realized_spread_bps"], 1.5)

        asyncio.run(_run())

    def test_live_dual_switch_guard(self) -> None:
        old_env = os.environ.get("MAINNET_LIVE")
        try:
            os.environ.pop("MAINNET_LIVE", None)
            args = arb.parse_args(["--mode", "live"])
            with self.assertRaises(RuntimeError):
                arb.verify_live_guards(args)

            args2 = arb.parse_args(["--mode", "live", "--confirm-mainnet"])
            with self.assertRaises(RuntimeError):
                arb.verify_live_guards(args2)
        finally:
            if old_env is not None:
                os.environ["MAINNET_LIVE"] = old_env

    def test_qfex_trade_ws_readiness_and_error_clearing(self) -> None:
        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                st = make_state(warmup_secs=1.0, mode="live")
                st.cfg.out_dir = Path(td)
                engine = arb.QfexLighterArbEngine(st.cfg, {st.symbol: st})
                engine.qfex_trade_ws = object()

                self.assertFalse(engine.qfex_trade_ready())
                engine._handle_qfex_trade_msg({"authenticated": True})
                self.assertFalse(engine.qfex_trade_ready())
                engine._handle_qfex_trade_msg({"subscribed": "order_responses"})
                self.assertFalse(engine.qfex_trade_ready())
                engine._handle_qfex_trade_msg({"subscribed": "positions"})
                self.assertTrue(engine.qfex_trade_ready())

                st.bid_order = arb.RestingOrder(
                    client_order_id="qf_sndk_rej_1",
                    symbol="SNDK-USD",
                    side="BUY",
                    price=99.98,
                    qty=0.4,
                    is_unwinding=False,
                    decision_edge_bps=2.0,
                    decision_basis_bps=0.0,
                    placed_mono=10.0,
                )
                engine._handle_qfex_trade_msg({
                    "err": {
                        "error_code": "POST_ONLY_REJECT",
                        "message": "would cross",
                        "incoming_message": {
                            "type": "add_order",
                            "params": {"symbol": "SNDK-USD", "client_order_id": "qf_sndk_rej_1"},
                        },
                    }
                })
                self.assertIsNone(st.bid_order)

                engine._handle_qfex_trade_msg({
                    "err": {
                        "error_code": "INVALID_CHANNEL",
                        "message": "unknown channel",
                        "incoming_message": {"type": "subscribe", "params": {"channels": ["orders"]}},
                    }
                })
                self.assertFalse(engine.qfex_trade_ready())

        asyncio.run(_run())

    def test_qfex_partial_fill_trade_id_and_snapshot_reconcile(self) -> None:
        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                st = make_state(q_lot=0.01, q_min=0.01, l_size_dec=2, l_min=0.01, warmup_secs=1.0)
                st.cfg.out_dir = Path(td)
                st.q_book = arb.QfexBbo(99.98, 1.0, 100.02, 1.0, ts_mono=10.0)
                st.l_book.apply_update([(100.00, 10.0)], [(100.02, 10.0)], True, ts_mono=10.0)
                engine = arb.QfexLighterArbEngine(st.cfg, {st.symbol: st})

                st.bid_order = arb.RestingOrder(
                    client_order_id="qf_sndk_p1",
                    symbol="SNDK-USD",
                    side="BUY",
                    price=99.98,
                    qty=0.4,
                    is_unwinding=False,
                    decision_edge_bps=2.0,
                    decision_basis_bps=0.0,
                    placed_mono=10.0,
                )

                engine._handle_qfex_trade_msg({
                    "order_response": {
                        "symbol": "SNDK-USD",
                        "client_order_id": "qf_sndk_p1",
                        "order_id": "ex-100",
                        "side": "BUY",
                        "status": "FILLED",
                        "price": 99.98,
                        "quantity": 0.15,
                        "quantity_remaining": 0.25,
                        "trade_id": "t-1",
                    }
                })
                engine._handle_qfex_trade_msg({
                    "order_response": {
                        "symbol": "SNDK-USD",
                        "client_order_id": "qf_sndk_p1",
                        "order_id": "ex-100",
                        "side": "BUY",
                        "status": "FILLED",
                        "price": 99.98,
                        "quantity": 0.15,
                        "quantity_remaining": 0.25,
                        "trade_id": "t-1",
                    }
                })
                await asyncio.gather(*list(engine._hedge_tasks))
                self.assertEqual(engine.fill_count, 1)
                self.assertIsNotNone(st.bid_order)
                self.assertEqual(st.q_qty, D("0.15"))

                engine._handle_qfex_trade_msg({
                    "user_orders_response": [
                        {
                            "symbol": "SNDK-USD",
                            "client_order_id": "qf_sndk_p1",
                            "order_id": "ex-100",
                            "side": "BUY",
                            "status": "FILLED",
                            "price": 99.98,
                            "quantity": 0.4,
                            "quantity_remaining": 0.0,
                        }
                    ]
                })
                await asyncio.gather(*list(engine._hedge_tasks))
                self.assertEqual(engine.fill_count, 2)
                self.assertIsNone(st.bid_order)
                self.assertEqual(st.q_qty, D("0.4"))
                self.assertEqual(st.l_qty, D("-0.4"))

        asyncio.run(_run())

    def test_qfex_late_ack_while_pending_cancel_triggers_retry(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            st = make_state(warmup_secs=1.0)
            st.cfg.out_dir = Path(td)
            engine = arb.QfexLighterArbEngine(st.cfg, {st.symbol: st})
            st.ask_order = arb.RestingOrder(
                client_order_id="qf_sndk_c1",
                symbol="SNDK-USD",
                side="SELL",
                price=100.02,
                qty=0.4,
                is_unwinding=False,
                decision_edge_bps=2.0,
                decision_basis_bps=0.0,
                placed_mono=10.0,
                pending_cancel=True,
            )
            retry = engine._handle_qfex_trade_msg({
                "order_response": {
                    "symbol": "SNDK-USD",
                    "client_order_id": "qf_sndk_c1",
                    "order_id": "ex-200",
                    "side": "SELL",
                    "status": "OPEN",
                    "price": 100.02,
                    "quantity": 0.4,
                    "quantity_remaining": 0.4,
                }
            })
            self.assertEqual(retry, ("SNDK-USD", "ex-200"))

    # =========================================================================
    # B. 6 组必须通过的历史重叠回放用例（需求文档 §3）
    # =========================================================================

    def test_six_historical_overlap_replays_zero_duplicate_hedge(self) -> None:
        cases = [
            ("00:57:49.836", "NVDA-USD", 101, D("0.295"), D("0.295"), D("0.295")),
            ("07:00:55.336", "SNDK-USD", 11649, D("0.270"), D("0.190"), D("0.190")),
            ("07:13:30.128", "SNDK-USD", 11649, D("0.030"), D("0.429"), D("0.429")),
            ("07:27:31.679", "SNDK-USD", 11649, D("0.072"), D("0.017"), D("0.017")),
            ("09:58:58.508", "SNDK-USD", 11649, D("0.363"), D("0.099"), D("0.099")),
            ("10:18:58.552", "SNDK-USD", 11649, D("0.051"), D("0.250"), D("0.250")),
        ]

        async def _run_case(
            label: str, sym: str, mid: int, prior_qty: Decimal, new_q_qty: Decimal, expected_new_l: Decimal
        ) -> None:
            with tempfile.TemporaryDirectory() as td:
                st = make_state(symbol=sym, market_id=mid, mode="live")
                st.cfg.out_dir = Path(td)
                st.q_book = arb.QfexBbo(100.00, 10.0, 100.02, 10.0, ts_mono=10.0)
                st.l_book.apply_update([(100.02, 10.0)], [(100.04, 10.0)], True, ts_mono=10.0)
                engine = arb.QfexLighterArbEngine(st.cfg, {st.symbol: st})
                mock = MockLighterHedger()
                gate = asyncio.Event()
                mock.gates[mid] = gate
                engine.lighter_hedger = mock

                order1 = arb.RestingOrder("cid1", sym, "BUY", 100.00, float(prior_qty), False, 2.0, 0.0, 10.0)
                order2 = arb.RestingOrder("cid2", sym, "BUY", 100.00, float(new_q_qty), False, 2.0, 0.0, 10.1)

                # 第一笔 QFEX 成交：发出对冲单但在途尚未确认（被 gate 阻塞在网络确认阶段）
                t1 = asyncio.create_task(engine.on_qfex_fill_and_maybe_hedge(st, order1, prior_qty, 100.00, "t1"))
                await asyncio.sleep(0.02)
                self.assertEqual(len(mock.sent_orders), 1, label)
                self.assertEqual(mock.sent_orders[0][3], prior_qty, label)

                # 在第一笔确认返回前，第二笔 QFEX 成交到达！
                t2 = asyncio.create_task(engine.on_qfex_fill_and_maybe_hedge(st, order2, new_q_qty, 100.00, "t2"))
                await asyncio.sleep(0.02)
                self.assertEqual(len(mock.sent_orders), 2, label)
                # 关键验收：第二次发单量必须严格等于 new_q_qty，绝不能重复包含 prior_qty！
                self.assertEqual(mock.sent_orders[1][3], expected_new_l, f"{label} duplicated hedge!")

                gate.set()
                await asyncio.gather(t1, t2)
                self.assertEqual(st.q_qty, prior_qty + new_q_qty, label)
                self.assertEqual(st.l_qty, -(prior_qty + new_q_qty), label)
                self.assertEqual(st.current_net_qty, D("0"), label)

        async def _all() -> None:
            for c in cases:
                await _run_case(*c)

        asyncio.run(_all())

    # =========================================================================
    # C. 7 组强制故障注入用例（需求文档 §3 额外故障注入）
    # =========================================================================

    def test_fault_1_partial_fill_then_cancel_only_hedges_remainder(self) -> None:
        """目标卖出 0.5，成交 0.2，余量 0.3 在途：在途期间不发单；余量确认取消后只补 0.3。"""
        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                st = make_state(mode="live")
                st.cfg.out_dir = Path(td)
                st.q_book = arb.QfexBbo(100.00, 10.0, 100.02, 10.0, ts_mono=10.0)
                st.l_book.apply_update([(100.02, 10.0)], [(100.04, 10.0)], True, ts_mono=10.0)
                engine = arb.QfexLighterArbEngine(st.cfg, {st.symbol: st})
                mock = MockLighterHedger()
                # 挂起首单：先返回部分成交 0.2（仍在途），不立刻终态
                mock.results_by_market[st.lighter.market_id] = [
                    arb.HedgeExecResult(arb.HedgeOrderState.PARTIALLY_FILLED, D("0.2"), 100.02, "partial_0.2", arb.now_ms(), "f1"),
                    arb.HedgeExecResult(arb.HedgeOrderState.FILLED, D("0.3"), 100.01, "retry_0.3", arb.now_ms(), "f2"),
                ]
                engine.lighter_hedger = mock

                order = arb.RestingOrder("c1", st.symbol, "BUY", 100.00, 0.5, False, 2.0, 0.0, 10.0)
                h1 = await engine.on_qfex_fill_and_maybe_hedge(st, order, D("0.5"), 100.00, "qf1")
                assert h1 is not None

                # 余量 0.3 仍在途：此时预计净仓为 0，不得发第二单
                self.assertEqual(st.q_qty, D("0.5"))
                self.assertEqual(st.l_qty, D("-0.2"))
                self.assertEqual(st.in_flight_signed_qty, D("-0.3"))
                self.assertEqual(st.projected_net_qty, D("0"))
                self.assertEqual(st.compute_new_hedge_target()[0], None)
                self.assertEqual(len(mock.sent_orders), 1)

                # 余量 0.3 确认取消 -> 自动重算并只补 0.3
                await engine.apply_lighter_hedge_update(
                    st, h1.client_order_index, arb.HedgeOrderState.CANCELED, D("0.2"), 100.02, info="ioc_canceled", is_cumulative=True
                )
                self.assertEqual(len(mock.sent_orders), 2)
                self.assertEqual(mock.sent_orders[1][3], D("0.3"))
                self.assertEqual(st.l_qty, D("-0.5"))
                self.assertEqual(st.current_net_qty, D("0"))

        asyncio.run(_run())

    def test_fault_2_auth_poll_failed_no_fake_fill_and_late_confirm_counted_once(self) -> None:
        """查询鉴权失败/超时 -> 不写虚假成交、不重复对冲、标 UNKNOWN 冻结；迟到回执只计一次。"""
        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                st = make_state(mode="live")
                st.cfg.out_dir = Path(td)
                st.q_book = arb.QfexBbo(100.00, 10.0, 100.02, 10.0, ts_mono=10.0)
                st.l_book.apply_update([(100.02, 10.0)], [(100.04, 10.0)], True, ts_mono=10.0)
                engine = arb.QfexLighterArbEngine(st.cfg, {st.symbol: st})
                mock = MockLighterHedger()
                mock.results_by_market[st.lighter.market_id] = [
                    arb.HedgeExecResult(arb.HedgeOrderState.UNKNOWN, D("0"), 0.0, "ack_ok_but_auth_poll_failed"),
                ]
                engine.lighter_hedger = mock

                order = arb.RestingOrder("c1", st.symbol, "BUY", 100.00, 0.4, False, 2.0, 0.0, 10.0)
                h1 = await engine.on_qfex_fill_and_maybe_hedge(st, order, D("0.4"), 100.00, "qf_u1")
                assert h1 is not None

                # 不写虚假成交，不重复发单，标的处于 UNKNOWN 冻结
                self.assertEqual(st.l_qty, D("0"))
                self.assertEqual(engine.fill_count, 0)
                self.assertEqual(len(mock.sent_orders), 1)
                self.assertTrue(st.has_unknown_hedge)
                self.assertTrue(st.risk_increasing_blocked)

                # 迟到回执通过 reconcile 返回 -> 只计一次，解除冻结
                mock.query_results[h1.client_order_index] = arb.HedgeExecResult(
                    arb.HedgeOrderState.FILLED, D("0.4"), 100.01, "late_filled", arb.now_ms(), "late_fid_1"
                )
                await engine.reconcile_unknown_hedges()
                await engine.reconcile_unknown_hedges()  # 重复调用也只计一次
                self.assertEqual(st.l_qty, D("-0.4"))
                self.assertEqual(engine.fill_count, 1)
                self.assertFalse(st.has_unknown_hedge)
                self.assertEqual(len(mock.sent_orders), 1)

        asyncio.run(_run())

    def test_fault_3_duplicate_and_out_of_order_rest_and_stream_updates(self) -> None:
        """成交消息重复、乱序，REST 与私有流同时返回 -> 最终仓位与损益与单次回放完全一致。"""
        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                st = make_state(mode="live")
                st.cfg.out_dir = Path(td)
                st.q_book = arb.QfexBbo(100.00, 10.0, 100.02, 10.0, ts_mono=10.0)
                st.l_book.apply_update([(100.02, 10.0)], [(100.04, 10.0)], True, ts_mono=10.0)
                engine = arb.QfexLighterArbEngine(st.cfg, {st.symbol: st})

                st.q_qty = D("0.5")
                st.qfex_ledger.record_fill("BUY", D("0.5"), 100.00)
                h = arb.InFlightHedgeOrder(
                    client_order_index=999,
                    symbol=st.symbol,
                    market_id=st.lighter.market_id,
                    side="SELL",
                    signed_requested_qty=D("-0.5"),
                    status=arb.HedgeOrderState.PENDING_CONFIRM,
                    ref_px=100.02,
                    limit_px=99.87,
                    decision_l_px=100.02,
                    trigger_q_px=100.00,
                    send_ts_ms=arb.now_ms(),
                )
                st.active_hedges[999] = h

                # 先收到全成 0.5（私有流），再收到乱序迟到的部分成交 0.2（REST）和重复全成 0.5
                await engine.apply_lighter_hedge_update(st, 999, arb.HedgeOrderState.FILLED, D("0.5"), 100.02, "ws_full", arb.now_ms(), "fid_full", True)
                await engine.apply_lighter_hedge_update(st, 999, arb.HedgeOrderState.PARTIALLY_FILLED, D("0.2"), 100.02, "rest_late_partial", arb.now_ms(), "fid_part", True)
                await engine.apply_lighter_hedge_update(st, 999, arb.HedgeOrderState.FILLED, D("0.5"), 100.02, "rest_dup_full", arb.now_ms(), "fid_full", True)

                self.assertEqual(st.l_qty, D("-0.5"))
                self.assertEqual(engine.fill_count, 1)
                self.assertAlmostEqual(st.lighter_ledger.cashflow_usd, 50.01, places=4)

        asyncio.run(_run())

    def test_fault_4_crash_after_send_and_restart_reconciles_without_duplicate(self) -> None:
        """请求发送后进程崩溃、重启前已成交 -> 重启先恢复原单终态，绝不生成第二笔重复订单。"""
        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                # 进程 1：持久化发单记录后模拟崩溃（未等到确认）
                st1 = make_state(mode="live")
                st1.cfg.out_dir = Path(td)
                st1.q_book = arb.QfexBbo(100.00, 10.0, 100.02, 10.0, ts_mono=10.0)
                st1.l_book.apply_update([(100.02, 10.0)], [(100.04, 10.0)], True, ts_mono=10.0)
                e1 = arb.QfexLighterArbEngine(st1.cfg, {st1.symbol: st1})
                mock1 = MockLighterHedger()
                mock1.results_by_market[st1.lighter.market_id] = [
                    arb.HedgeExecResult(arb.HedgeOrderState.UNKNOWN, D("0"), 0.0, "simulated_crash_after_send"),
                ]
                e1.lighter_hedger = mock1

                order = arb.RestingOrder("c1", st1.symbol, "BUY", 100.00, 0.3, False, 2.0, 0.0, 10.0)
                h1 = await e1.on_qfex_fill_and_maybe_hedge(st1, order, D("0.3"), 100.00, "qf_crash_1")
                assert h1 is not None
                cid = h1.client_order_index

                # 进程 2：重启加载磁盘 exec_state，原单自动恢复为 UNKNOWN 并冻结发单
                st2 = make_state(mode="live")
                st2.cfg.out_dir = Path(td)
                st2.q_book = arb.QfexBbo(100.00, 10.0, 100.02, 10.0, ts_mono=20.0)
                st2.l_book.apply_update([(100.02, 10.0)], [(100.04, 10.0)], True, ts_mono=20.0)
                e2 = arb.QfexLighterArbEngine(st2.cfg, {st2.symbol: st2})
                mock2 = MockLighterHedger()
                mock2.query_results[cid] = arb.HedgeExecResult(
                    arb.HedgeOrderState.FILLED, D("0.3"), 100.02, "filled_before_restart", arb.now_ms(), "fid_restart_1"
                )
                e2.lighter_hedger = mock2

                self.assertTrue(st2.has_unknown_hedge)
                self.assertEqual(st2.compute_new_hedge_target()[0], None)

                # 先核对原单终态 -> 仓位平齐，mock2 未发出任何重复订单！
                await e2.reconcile_unknown_hedges()
                self.assertEqual(len(mock2.sent_orders), 0)
                self.assertEqual(st2.q_qty, D("0.3"))
                self.assertEqual(st2.l_qty, D("-0.3"))
                self.assertFalse(st2.has_unknown_hedge)

        asyncio.run(_run())

    def test_fault_5_timer_exposure_alert_without_new_fills(self) -> None:
        """两所不再推送新成交，但仍有超限敞口 -> 定时风控独立触发告警并撤掉增加风险的挂单。"""
        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                st = make_state(mode="shadow")
                st.cfg.out_dir = Path(td)
                st.cfg.exposure_alert_usd = 10.0
                st.cfg.unhedged_halt_usd = 10.0
                st.q_book = arb.QfexBbo(100.00, 10.0, 100.02, 10.0, ts_mono=10.0)
                st.l_book.apply_update([(100.01, 10.0)], [(100.03, 10.0)], True, ts_mono=10.0)
                engine = arb.QfexLighterArbEngine(st.cfg, {st.symbol: st})

                # 模拟 $25 未对冲净多仓 + 在途开仓买单
                st.q_qty = D("0.25")
                st.bid_order = arb.RestingOrder("open_b", st.symbol, "BUY", 100.00, 0.4, False, 2.0, 0.0, 10.0)

                await engine.evaluate_exposure(st, "timer_1s")
                self.assertTrue(st.risk_increasing_blocked)
                self.assertIsNone(st.bid_order)  # 增加风险的开仓挂单已被撤
                recs = [json.loads(x) for x in engine.ledger_path.read_text(encoding="utf-8").strip().splitlines()]
                self.assertTrue(any(r.get("record_type") == "exposure_alert" for r in recs))

        asyncio.run(_run())

    def test_fault_6_small_tail_fills_logged_and_accumulated_net_hedge(self) -> None:
        """多个低于最小量的小额成交：每笔全量留痕，累计达到最小量时只提交有效净差额。"""
        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                st = make_state(q_lot=0.01, q_min=0.01, l_size_dec=2, l_min=0.10, mode="live")
                st.cfg.out_dir = Path(td)
                st.q_book = arb.QfexBbo(100.00, 10.0, 100.02, 10.0, ts_mono=10.0)
                st.l_book.apply_update([(100.02, 10.0)], [(100.04, 10.0)], True, ts_mono=10.0)
                engine = arb.QfexLighterArbEngine(st.cfg, {st.symbol: st})
                mock = MockLighterHedger()
                engine.lighter_hedger = mock

                o = arb.RestingOrder("c_tail", st.symbol, "BUY", 100.00, 0.2, False, 2.0, 0.0, 10.0)
                # 连续 2 笔 0.04 (< 0.10 最小量) -> 不发单但全部落盘
                await engine.on_qfex_fill_and_maybe_hedge(st, o, D("0.04"), 100.00, "t_s1")
                await engine.on_qfex_fill_and_maybe_hedge(st, o, D("0.04"), 100.00, "t_s2")
                self.assertEqual(len(mock.sent_orders), 0)

                # 第 3 笔 0.04 -> 累计 0.12 >= 0.10 -> 一次性对冲净差额 0.12
                await engine.on_qfex_fill_and_maybe_hedge(st, o, D("0.04"), 100.00, "t_s3")
                self.assertEqual(len(mock.sent_orders), 1)
                self.assertEqual(mock.sent_orders[0][3], D("0.12"))
                self.assertEqual(st.current_net_qty, D("0"))

                recs = [json.loads(x) for x in engine.ledger_path.read_text(encoding="utf-8").strip().splitlines()]
                q_recs = [r for r in recs if r.get("record_type") == "qfex_fill"]
                self.assertEqual(len(q_recs), 3)
                self.assertEqual(q_recs[0]["hedge_action"], "below_min_qty_or_covered")
                self.assertEqual(q_recs[1]["hedge_action"], "below_min_qty_or_covered")
                self.assertEqual(q_recs[2]["hedge_action"], "dispatched")

        asyncio.run(_run())

    def test_fault_7_concurrent_symbols_independent_of_blocked_symbol(self) -> None:
        """同时触发两个不同标的：A 标的查询阻塞时，B 标的仍能立刻完成成交与对冲。"""
        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                st_a = make_state(symbol="SNDK-USD", market_id=11649, mode="live")
                st_b = make_state(symbol="NVDA-USD", market_id=101, mode="live")
                cfg = st_a.cfg
                cfg.out_dir = Path(td)
                cfg.symbols = ["SNDK-USD", "NVDA-USD"]
                st_b.cfg = cfg
                for s in (st_a, st_b):
                    s.q_book = arb.QfexBbo(100.00, 10.0, 100.02, 10.0, ts_mono=10.0)
                    s.l_book.apply_update([(100.02, 10.0)], [(100.04, 10.0)], True, ts_mono=10.0)

                engine = arb.QfexLighterArbEngine(cfg, {"SNDK-USD": st_a, "NVDA-USD": st_b})
                mock = MockLighterHedger()
                block_a = asyncio.Event()
                mock.gates[11649] = block_a  # 仅阻塞 SNDK
                engine.lighter_hedger = mock

                oa = arb.RestingOrder("ca", "SNDK-USD", "BUY", 100.00, 0.2, False, 2.0, 0.0, 10.0)
                ob = arb.RestingOrder("cb", "NVDA-USD", "BUY", 100.00, 0.3, False, 2.0, 0.0, 10.0)

                ta = asyncio.create_task(engine.on_qfex_fill_and_maybe_hedge(st_a, oa, D("0.2"), 100.00, "ta1"))
                await asyncio.sleep(0.01)
                # SNDK 阻塞期间，NVDA 必须立即完成整个对冲
                await asyncio.wait_for(
                    engine.on_qfex_fill_and_maybe_hedge(st_b, ob, D("0.3"), 100.00, "tb1"),
                    timeout=1.0,
                )
                self.assertEqual(st_b.l_qty, D("-0.3"))
                self.assertEqual(st_a.l_qty, D("0"))

                block_a.set()
                await ta
                self.assertEqual(st_a.l_qty, D("-0.2"))

        asyncio.run(_run())

    # =========================================================================
    # D. 真实账户损益与止损独立性 + 重试追价上限（§2.4 & §1 P1）
    # =========================================================================

    def test_account_pnl_separated_from_dynamic_basis_model_score(self) -> None:
        """动态基差模型分数不影响真实账户损益止损；真实亏损才会触发止损锁盘。"""
        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                st = make_state(mode="shadow")
                st.cfg.out_dir = Path(td)
                st.cfg.stop_loss_1h_usd = 5.0
                st.q_book = arb.QfexBbo(100.00, 10.0, 100.02, 10.0, ts_mono=10.0)
                st.l_book.apply_update([(100.00, 10.0)], [(100.02, 10.0)], True, ts_mono=10.0)
                engine = arb.QfexLighterArbEngine(st.cfg, {st.symbol: st})

                # 完整闭环：QFEX 买 1.0 @ 100.00，Lighter 卖 1.0 @ 100.00（真实损益 = $0）
                # 即使动态基差参数为 -1000 bps（导致模型分数为 -$10），真实账户损益仍为 $0，不应触发止损！
                st.qfex_ledger.record_fill("BUY", D("1.0"), 100.00)
                st.lighter_ledger.record_fill("SELL", D("1.0"), 100.00)
                acct_pnl, reliable = engine.compute_account_pnl()
                self.assertTrue(reliable)
                self.assertAlmostEqual(acct_pnl or 0.0, 0.0, places=6)
                await engine._update_account_stop_loss()
                self.assertFalse(engine.stop_loss.locked)

                # 真实成交亏损 $6（买 1.0 @ 106，卖 1.0 @ 100）-> 触发 1h $5 硬止损锁盘
                st.qfex_ledger.record_fill("BUY", D("1.0"), 106.00)
                st.lighter_ledger.record_fill("SELL", D("1.0"), 100.00)
                await engine._update_account_stop_loss()
                self.assertTrue(engine.stop_loss.locked)

        asyncio.run(_run())

    def test_retry_chase_cost_cap_blocks_runaway_slippage(self) -> None:
        """确认 CANCELED 后若盘口恶化超过累计追价上限（如 CRCL 29bp），禁止盲目追价重试。"""
        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                st = make_state(symbol="CRCL-USD", market_id=121, mode="live")
                st.cfg.out_dir = Path(td)
                st.cfg.max_retry_chase_bps = 15.0
                st.q_book = arb.QfexBbo(100.00, 10.0, 100.02, 10.0, ts_mono=10.0)
                st.l_book.apply_update([(100.00, 10.0)], [(100.02, 10.0)], True, ts_mono=10.0)
                engine = arb.QfexLighterArbEngine(st.cfg, {st.symbol: st})
                mock = MockLighterHedger()
                # 首单被确认撤销（流动性不足）
                mock.results_by_market[121] = [
                    arb.HedgeExecResult(arb.HedgeOrderState.CANCELED, D("0"), 0.0, "ioc_no_liquidity"),
                ]
                engine.lighter_hedger = mock

                # 先把盘口大幅恶化 30 bps（卖对冲时 bid 暴跌至 99.70），模拟 CRCL 流动性枯竭
                st.q_qty = D("0.4")
                h = arb.InFlightHedgeOrder(
                    client_order_index=777,
                    symbol="CRCL-USD",
                    market_id=121,
                    side="SELL",
                    signed_requested_qty=D("-0.4"),
                    status=arb.HedgeOrderState.PENDING_CONFIRM,
                    ref_px=100.00,
                    limit_px=99.85,
                    decision_l_px=100.00,
                    trigger_q_px=100.00,
                    send_ts_ms=arb.now_ms(),
                )
                st.active_hedges[777] = h
                st.l_book.apply_update([(99.70, 10.0)], [(99.75, 10.0)], True, ts_mono=10.5)

                await engine.apply_lighter_hedge_update(
                    st, 777, arb.HedgeOrderState.CANCELED, D("0"), 0.0, "ioc_no_liquidity", is_cumulative=True
                )
                # 30 bps > 15 bps 上限 -> 拦截重试，不发出高滑点追价单
                self.assertEqual(len(mock.sent_orders), 0)

        asyncio.run(_run())

    def test_lighter_timestamp_precision_separation_and_second_precision_guard(self) -> None:
        """毫秒级成交时间可计算 send->ex / ex->confirm；秒级成交时间标记精度受限且不产生负延迟。"""
        ts_ms, prec_ms = arb.normalize_epoch_ms_with_precision(1766500559650)
        self.assertEqual((ts_ms, prec_ms), (1766500559650, "ms"))
        ts_s, prec_s = arb.normalize_epoch_ms_with_precision(1766500559)
        self.assertEqual((ts_s, prec_s), (1766500559000, "s"))
        ts_none, prec_none = arb.normalize_epoch_ms_with_precision(None)
        self.assertEqual((ts_none, prec_none), (None, "missing"))

        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                st = make_state(symbol="SNDK-USD", market_id=122, mode="live")
                st.cfg.out_dir = Path(td)
                st.q_book = arb.QfexBbo(85.50, 10.0, 85.52, 10.0, ts_mono=10.0)
                st.l_book.apply_update([(85.60, 10.0)], [(85.64, 10.0)], True, ts_mono=10.0)
                engine = arb.QfexLighterArbEngine(st.cfg, {st.symbol: st})

                # Case 1: second-precision exchange timestamp (would have caused negative s2e = -412ms)
                send_ts = arb.now_ms() - 500
                sec_ts_ms = (send_ts // 1000) * 1000
                h_sec = arb.InFlightHedgeOrder(
                    client_order_index=901,
                    symbol="SNDK-USD",
                    market_id=122,
                    side="BUY",
                    signed_requested_qty=D("0.467"),
                    status=arb.HedgeOrderState.PENDING_CONFIRM,
                    ref_px=85.64,
                    limit_px=85.75,
                    decision_l_px=85.53,
                    trigger_q_px=85.51,
                    send_ts_ms=send_ts,
                )
                st.active_hedges[901] = h_sec
                await engine.apply_lighter_hedge_update(
                    st,
                    901,
                    arb.HedgeOrderState.FILLED,
                    D("0.467"),
                    85.64,
                    "rest_inactive:filled",
                    exchange_fill_ts_ms=sec_ts_ms,
                    exchange_fill_ts_precision="s",
                    is_cumulative=True,
                )

                # Case 2: millisecond-precision exchange timestamp -> valid s2e and e2c
                send_ts2 = arb.now_ms() - 300
                ex_ts2 = send_ts2 + 80
                h_ms = arb.InFlightHedgeOrder(
                    client_order_index=902,
                    symbol="SNDK-USD",
                    market_id=122,
                    side="BUY",
                    signed_requested_qty=D("0.200"),
                    status=arb.HedgeOrderState.PENDING_CONFIRM,
                    ref_px=85.64,
                    limit_px=85.75,
                    decision_l_px=85.53,
                    trigger_q_px=85.51,
                    send_ts_ms=send_ts2,
                )
                st.active_hedges[902] = h_ms
                await engine.apply_lighter_hedge_update(
                    st,
                    902,
                    arb.HedgeOrderState.FILLED,
                    D("0.200"),
                    85.64,
                    "rest_inactive:filled",
                    exchange_fill_ts_ms=ex_ts2,
                    exchange_fill_ts_precision="ms",
                    is_cumulative=True,
                )

                ledger_path = Path(td) / "ledger_live.jsonl"
                recs = [
                    json.loads(line)
                    for line in ledger_path.read_text(encoding="utf-8").splitlines()
                    if line.strip()
                ]
                fills = [r for r in recs if r.get("record_type") == "hedge_fill"]
                self.assertEqual(len(fills), 2)

                f_sec, f_ms = fills[0], fills[1]
                self.assertEqual(f_sec["lighter_exchange_fill_ts_precision"], "s")
                self.assertTrue(f_sec["lighter_exchange_ts_precision_limited"])
                self.assertIsNone(f_sec["send_to_exchange_ms"])
                self.assertIsNone(f_sec["exchange_to_confirm_ms"])
                self.assertEqual(f_sec["lighter_local_confirm_ts"], f_sec["lighter_hedge_fill_ts"])
                self.assertGreaterEqual(f_sec["hedge_latency_ms"], 0)

                self.assertEqual(f_ms["lighter_exchange_fill_ts_precision"], "ms")
                self.assertFalse(f_ms["lighter_exchange_ts_precision_limited"])
                self.assertEqual(f_ms["send_to_exchange_ms"], 80)
                self.assertIsNotNone(f_ms["exchange_to_confirm_ms"])
                self.assertEqual(len(engine.send_to_exchange_ms), 1)
                self.assertEqual(engine.send_to_exchange_ms[0], 80)

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main()
