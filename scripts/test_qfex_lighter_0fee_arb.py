#!/usr/bin/env python3
"""Unit tests for scripts/qfex_lighter_0fee_arb.py."""

from __future__ import annotations

import asyncio
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import qfex_lighter_0fee_arb as arb


def make_state(warmup_secs: float = 2.0) -> arb.SymbolState:
    cfg = arb.StrategyConfig(
        mode="shadow",
        symbols=["SNDK-USD"],
        order_usd=40.0,
        max_pair_inv_usd=150.0,
        max_total_inv_usd=300.0,
        warmup_secs=warmup_secs,
        shadow_hedge_delay_secs=0.05,  # 单元测试中缩短模拟延迟
    )
    q_inst = arb.QfexInstrument("SNDK-USD", "SNDK", tick_size=0.01, lot_size=0.1, min_qty=0.1, supports_alo=True)
    l_mkt = arb.LighterMarket("SNDK", market_id=11649, size_decimals=2, price_decimals=2, min_base_amount=0.05)
    return arb.SymbolState(q_inst, l_mkt, cfg)


class TestQfexLighterArb(unittest.TestCase):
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

        # SELL 40 USD 吃掉 100.00*0.2=$20 + 99.90*0.2002...=$20
        vwap_sell = ob.vwap_for_usd("SELL", 40.0)
        self.assertIsNotNone(vwap_sell)
        assert vwap_sell is not None
        self.assertAlmostEqual(vwap_sell, 40.0 / (0.2 + 20.0 / 99.90), places=6)

        # 增量删除买一档
        ob.apply_update(bids=[(100.00, 0.0)], asks=[], is_snapshot=False, ts_mono=10.1)
        self.assertAlmostEqual(ob.best_bid, 99.90)

    def test_basis_ewma_and_price_ratio_guard(self) -> None:
        st = make_state(warmup_secs=2.0)
        st.q_book = arb.QfexBbo(100.04, 5.0, 100.06, 5.0, ts_mono=100.0)  # mid=100.05
        st.l_book.apply_update([(99.99, 5.0)], [(100.01, 5.0)], True, ts_mono=100.0)  # mid=100.00

        b1 = st.update_basis_1s(100.1)
        self.assertIsNotNone(b1)
        assert b1 is not None
        self.assertAlmostEqual(b1, 5.0, places=3)  # +5.0 bps 静态基差
        self.assertFalse(st.warmup_done())

        st.update_basis_1s(101.1)
        self.assertTrue(st.warmup_done())

        # 本币量级错配（例如 KRW vs USD）必须被 books_ready 拦截
        st.q_book = arb.QfexBbo(140000.0, 5.0, 140010.0, 5.0, ts_mono=101.2)
        self.assertFalse(st.books_ready(101.2))

    def test_open_vs_close_edge_and_stale_relax(self) -> None:
        st = make_state(warmup_secs=1.0)
        # 静态基差 = 0 bps
        st.ewma_basis_bps = 0.0
        st.basis_warmup_samples = 2

        # QFEX bid=99.98, ask=100.02; Lighter bid=100.00, ask=100.04
        # BUY edge = (100.00 - 99.98)/99.98*10000 = +2.00 bps >= 1.5 bps -> 允许开仓
        st.q_book = arb.QfexBbo(99.98, 5.0, 100.02, 5.0, ts_mono=100.0)
        st.l_book.apply_update([(100.00, 10.0)], [(100.04, 10.0)], True, ts_mono=100.0)

        dq_buy = st.desired_quote("BUY", 100.1, total_inv_usd=0.0)
        self.assertIsNotNone(dq_buy)
        assert dq_buy is not None
        self.assertEqual(dq_buy[0], 99.98)
        self.assertFalse(dq_buy[3])

        # SELL edge = (100.02 - 100.04)/100.02*10000 = -2.00 bps -> 不允许开仓
        self.assertIsNone(st.desired_quote("SELL", 100.1, total_inv_usd=0.0))

        # 持多仓时，SELL 变为减仓方向：edge=0.0 bps 即可放行
        st.q_qty = 0.4
        st.inv_open_mono = 100.0
        st.l_book.apply_update([(99.98, 10.0)], [(100.02, 10.0)], True, ts_mono=101.0)
        dq_close = st.desired_quote("SELL", 101.1, total_inv_usd=40.0)
        self.assertIsNotNone(dq_close)
        assert dq_close is not None
        self.assertTrue(dq_close[3])

        # 持仓超 20 分钟后放宽至 -0.3 bps
        self.assertAlmostEqual(st.required_edge_bps("SELL", 100.0 + 1201.0), -0.3)

    def test_lighter_jump_shield_and_deterioration(self) -> None:
        st = make_state(warmup_secs=1.0)
        st.ewma_basis_bps = 0.0
        st.basis_warmup_samples = 2
        st.q_book = arb.QfexBbo(99.98, 5.0, 100.02, 5.0, ts_mono=10.0)

        st.l_book.apply_update([(99.99, 10.0)], [(100.01, 10.0)], True, ts_mono=10.0)
        cb, ca = st.record_lighter_mid_and_check_jump(10.0)
        self.assertFalse(cb or ca)

        # 100ms 后向上急跳 +1.0 bps (>= 0.8 bps) -> 立即撤 ASK 并冷却 600ms
        st.l_book.apply_update([(100.00, 10.0)], [(100.02, 10.0)], True, ts_mono=10.1)
        cb, ca = st.record_lighter_mid_and_check_jump(10.1)
        self.assertFalse(cb)
        self.assertTrue(ca)
        self.assertGreater(st.cooldown_until["SELL"], 10.6)

        # 对冲盘口恶化护盾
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
        # 当前 live_edge ~ 2.0, 恶化 0.5 < 0.8 不撤
        st.l_book.apply_update([(100.00, 10.0)], [(100.02, 10.0)], True, ts_mono=10.1)
        self.assertIsNone(st.should_cancel_resting(order, 10.1))

        # Lighter bid 跌至 99.99 -> live_edge ~ 1.0, 恶化 1.5 >= 0.8 -> 立即撤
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

            # 模拟重启：新实例读取磁盘文件必须仍处于锁死状态
            sl_restarted = arb.PersistentStopLoss(sl_path, limit_1h_usd=5.0, limit_24h_usd=10.0)
            with self.assertRaises(RuntimeError):
                sl_restarted.assert_unlocked()

    def test_shadow_fill_and_ledger_schema(self) -> None:
        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                st = make_state(warmup_secs=1.0)
                st.cfg.out_dir = Path(td)
                st.ewma_basis_bps = 0.0
                st.basis_warmup_samples = 2
                st.q_book = arb.QfexBbo(99.98, 1.0, 100.02, 1.0, ts_mono=10.0)
                st.l_book.apply_update([(100.00, 10.0)], [(100.02, 10.0)], True, ts_mono=10.0)

                engine = arb.QfexLighterArbEngine(st.cfg, {st.symbol: st})
                await engine.place_qfex_alo(st, "BUY", 99.98, 0.4, 2.0, False)
                self.assertIsNotNone(st.bid_order)

                # 公开成交价 99.97 穿过 99.98 -> 必成交并触发延迟对冲
                await engine.on_qfex_public_trade(st, trade_px=99.97, trade_qty=0.5, trade_side="SELL")
                await asyncio.gather(*list(engine._hedge_tasks))

                self.assertEqual(engine.fill_count, 1)
                self.assertAlmostEqual(st.q_qty, 0.4, places=6)
                self.assertAlmostEqual(st.l_qty, -0.4, places=6)
                self.assertAlmostEqual(st.unhedged_delta_usd, 0.0, places=4)

                lines = engine.ledger_path.read_text(encoding="utf-8").strip().splitlines()
                self.assertEqual(len(lines), 1)
                rec = json.loads(lines[0])
                for key in (
                    "ts_ms", "symbol", "side", "is_unwinding", "ewma_basis_bps",
                    "pre_edge_bps", "qfex_fill_px", "lighter_hedge_send_ts",
                    "lighter_hedge_fill_ts", "lighter_hedge_px", "realized_spread_bps",
                    "slippage_vs_decision_bps", "unhedged_delta_usd",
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
                st = make_state(warmup_secs=1.0)
                st.cfg.mode = "live"
                st.cfg.out_dir = Path(td)
                engine = arb.QfexLighterArbEngine(st.cfg, {st.symbol: st})
                engine.qfex_trade_ws = object()  # 非空占位

                # 未鉴权、未完成 order_responses/positions 订阅前严禁报价
                self.assertFalse(engine.qfex_trade_ready())
                engine._handle_qfex_trade_msg({"authenticated": True})
                self.assertFalse(engine.qfex_trade_ready())
                engine._handle_qfex_trade_msg({"subscribed": "order_responses"})
                self.assertFalse(engine.qfex_trade_ready())
                engine._handle_qfex_trade_msg({"subscribed": "positions"})
                self.assertTrue(engine.qfex_trade_ready())

                # 模拟 add_order 被拒：本地挂单必须立即清理，不能卡死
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

                # subscribe 报错必须立刻阻断报价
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
                st = make_state(warmup_secs=1.0)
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

                # 1. 东京主网部分成交：status=FILLED + trade_id + quantity=单笔量(0.15) + remaining=0.25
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
                # 重复 trade_id 必须去重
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
                self.assertIsNotNone(st.bid_order)  # 仍有 0.25 挂在盘口，未清除
                self.assertAlmostEqual(st.q_qty, 0.15, places=6)

                # 2. 15s get_user_orders 快照补齐剩余 0.25 成交并清理终态挂单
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
                self.assertAlmostEqual(st.q_qty, 0.4, places=6)
                self.assertAlmostEqual(st.l_qty, -0.4, places=6)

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

    def test_concurrent_two_fills_with_delayed_first_receipt_never_over_hedges(self) -> None:
        """P0-2 验收：第一笔回执延迟 1.2s，期间连续注入两笔 0.2 买入，Lighter 累计卖出 0.4 且任意时点已成+在途 <= 0.4。"""
        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                st = make_state(warmup_secs=1.0)
                st.cfg.mode = "live"
                st.cfg.out_dir = Path(td)
                st.q_book = arb.QfexBbo(99.98, 10.0, 100.02, 10.0, 10.0)
                st.l_book.apply_update([(100.05, 10.0)], [(100.07, 10.0)], True, 10.0)
                engine = arb.QfexLighterArbEngine(st.cfg, {st.symbol: st})

                sent_calls: list[tuple[str, float]] = []
                max_abs_committed = 0.0

                class DelayedMockHedger:
                    async def send_ioc_hedge(self, market, side, qty, ref_px, slippage_cap_bps):
                        nonlocal max_abs_committed
                        sent_calls.append((side, qty))
                        committed = abs(st.l_qty + st.l_in_flight_signed_qty)
                        max_abs_committed = max(max_abs_committed, committed)
                        # 第一笔延迟 1.2s，第二笔快速返回（覆盖并发 + 乱序回执）
                        delay = 1.2 if len(sent_calls) == 1 else 0.05
                        await asyncio.sleep(delay)
                        return True, qty, ref_px, "status=filled"

                engine.lighter_hedger = DelayedMockHedger()
                order = arb.RestingOrder(
                    client_order_id="qf_sndk_c2",
                    symbol="SNDK-USD",
                    side="BUY",
                    price=99.98,
                    qty=0.4,
                    is_unwinding=False,
                    decision_edge_bps=2.0,
                    decision_basis_bps=0.0,
                    placed_mono=10.0,
                    acked=True,
                )
                st.bid_order = order

                # 连续注入两笔 0.2 买入（第二笔在第一笔 1.2s 回执到达前注入）
                engine._handle_qfex_trade_msg({
                    "order_response": {
                        "symbol": "SNDK-USD",
                        "client_order_id": "qf_sndk_c2",
                        "order_id": "ex-c2",
                        "side": "BUY",
                        "status": "FILLED",
                        "price": 99.98,
                        "quantity": 0.2,
                        "quantity_remaining": 0.2,
                        "trade_id": "t-c2-1",
                    }
                })
                await asyncio.sleep(0.05)
                engine._handle_qfex_trade_msg({
                    "order_response": {
                        "symbol": "SNDK-USD",
                        "client_order_id": "qf_sndk_c2",
                        "order_id": "ex-c2",
                        "side": "BUY",
                        "status": "FILLED",
                        "price": 99.98,
                        "quantity": 0.2,
                        "quantity_remaining": 0.0,
                        "trade_id": "t-c2-2",
                    }
                })
                # 重复推送必须去重
                engine._handle_qfex_trade_msg({
                    "order_response": {
                        "symbol": "SNDK-USD",
                        "client_order_id": "qf_sndk_c2",
                        "order_id": "ex-c2",
                        "side": "BUY",
                        "status": "FILLED",
                        "price": 99.98,
                        "quantity": 0.2,
                        "quantity_remaining": 0.0,
                        "trade_id": "t-c2-2",
                    }
                })

                await asyncio.gather(*list(engine._hedge_tasks))
                self.assertEqual(sent_calls, [("SELL", 0.2), ("SELL", 0.2)])
                self.assertLessEqual(max_abs_committed, 0.4 + 1e-9)
                self.assertAlmostEqual(st.q_qty, 0.4, places=6)
                self.assertAlmostEqual(st.l_qty, -0.4, places=6)
                self.assertAlmostEqual(st.l_in_flight_signed_qty, 0.0, places=6)

        asyncio.run(_run())

    def test_partial_fill_timeout_late_fill_and_restart_reconcile(self) -> None:
        """P0-2 验收补测：部分成交不重复算在途、超时锁风险不盲目重发、迟到成交幂等核销、重启恢复。"""
        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                st = make_state(warmup_secs=1.0)
                st.cfg.mode = "live"
                st.cfg.out_dir = Path(td)
                st.q_book = arb.QfexBbo(99.98, 10.0, 100.02, 10.0, 10.0)
                st.l_book.apply_update([(100.05, 10.0)], [(100.07, 10.0)], True, 10.0)
                st.ewma_basis_bps = 0.0
                st.basis_warmup_samples = 10
                engine = arb.QfexLighterArbEngine(st.cfg, {st.symbol: st})

                # 1. 部分成交不与在途剩余量重复计算
                st.q_qty = 0.4
                h = arb.InFlightHedge(
                    hedge_id="lh_test_1",
                    symbol="SNDK-USD",
                    side="SELL",
                    order_qty=0.4,
                    filled_qty=0.0,
                )
                st.in_flight_hedges[h.hedge_id] = h
                self.assertAlmostEqual(st.pending_hedge_target_qty, 0.0, places=6)
                st.apply_lighter_fill_update("lh_test_1", cum_filled_qty=0.15, terminal=False)
                self.assertAlmostEqual(st.l_qty, -0.15, places=6)
                self.assertAlmostEqual(st.l_in_flight_signed_qty, -0.25, places=6)
                self.assertAlmostEqual(st.pending_hedge_target_qty, 0.0, places=6)
                # 乱序更小水位不得回退或重复入账
                st.apply_lighter_fill_update("lh_test_1", cum_filled_qty=0.10, terminal=False)
                self.assertAlmostEqual(st.l_qty, -0.15, places=6)
                st.apply_lighter_fill_update("lh_test_1", cum_filled_qty=0.40, terminal=True)
                self.assertAlmostEqual(st.l_qty, -0.40, places=6)
                self.assertEqual(len(st.in_flight_hedges), 0)

                # 2. 超时未确认：禁止盲目重发，锁住该标的新增风险，直到迟到成交核销
                send_count = 0

                class TimeoutHedger:
                    async def send_ioc_hedge(self, market, side, qty, ref_px, slippage_cap_bps):
                        nonlocal send_count
                        send_count += 1
                        return False, 0.0, 0.0, "hedge_poll_timeout_3s"

                engine.lighter_hedger = TimeoutHedger()
                order = arb.RestingOrder(
                    client_order_id="qf_sndk_to",
                    symbol="SNDK-USD",
                    side="BUY",
                    price=99.98,
                    qty=0.2,
                    is_unwinding=False,
                    decision_edge_bps=2.0,
                    decision_basis_bps=0.0,
                    placed_mono=10.0,
                    acked=True,
                )
                engine._spawn_hedge(st, order, 0.2, 99.98, qfex_trade_id="t-to-1")
                await asyncio.gather(*list(engine._hedge_tasks))
                self.assertEqual(send_count, 1)  # 严禁盲目重发第二笔
                self.assertTrue(st.reconciling)
                self.assertIsNone(st.desired_quote("BUY", 10.5, 0.0))  # 锁住新增风险

                # 迟到成交回报按订单号核销，解锁对账状态
                hid = next(iter(st.in_flight_hedges))
                delta = engine.reconcile_lighter_order(st, hid, cum_filled_qty=0.2, terminal=True)
                self.assertAlmostEqual(delta, 0.2, places=6)
                self.assertFalse(st.reconciling)
                self.assertAlmostEqual(st.l_qty, -0.6, places=6)

                # 3. 进程重启恢复：双腿不平进入对账态，双腿匹配正常放行
                issues = engine.reconcile_on_restart(
                    qfex_positions={"SNDK-USD": 0.4},
                    lighter_positions={"SNDK-USD": -0.2},
                )
                self.assertIn("SNDK-USD", issues)
                self.assertTrue(st.reconciling)
                issues_ok = engine.reconcile_on_restart(
                    qfex_positions={"SNDK-USD": 0.4},
                    lighter_positions={"SNDK-USD": -0.4},
                )
                self.assertEqual(issues_ok, {})
                self.assertFalse(st.reconciling)

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main()
