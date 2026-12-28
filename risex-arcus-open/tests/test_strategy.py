"""Unit & regression tests covering audit findings (#1-#7, #13-#16) and REQUIREMENTS_20261221 (P0/P1/P2 & Section 6)."""
import asyncio
import datetime
import json
import sys
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from arcus_client import ArcusClient, ArcusCredentials, resolve_arcus_urls
from common import (
    BookTop,
    DEFAULT_SYMBOLS,
    JsonlLogger,
    MarketSpec,
    OrderExecutionResult,
    collect_runtime_fingerprint,
    compute_common_qty,
    compute_ioc_limit_price,
    compute_slippage_bps,
    evaluate_book_depth,
    sanitize_for_log,
)
from replay_experiment import ReplaySignal, run_freshness_and_recheck_grid, run_slippage_study
from report import format_markdown_report, summarize_events
from risex_client import RiseXExecClient
from strategy import StrategyConfig, UsOpenLiveEngine, compute_shadow_net_edge, us_open_window_utc_secs


class FakeVenue:
    def __init__(self, name: str, specs: dict[str, MarketSpec], fill_ratio: Decimal = Decimal("1")) -> None:
        self.name = name
        self.specs = specs
        self.books: dict[str, BookTop] = {}
        self.fill_ratio = fill_ratio
        self.orders: list[dict] = []
        self.scripted: list[OrderExecutionResult | Exception] = []
        self.healthy: bool = True

    def is_book_healthy(self, symbol: str) -> bool:
        bk = self.books.get(symbol)
        return self.healthy and bk is not None and bk.valid

    async def place_order(
        self,
        symbol: str,
        side: str,
        price: Decimal,
        quantity: Decimal,
        tif: str = "IOC",
        reduce_only: bool = False,
        expected_ref_price: float = 0.0,
        timeout_s: float = 5.0,
    ) -> OrderExecutionResult:
        self.orders.append({
            "symbol": symbol,
            "side": side,
            "price": price,
            "qty": quantity,
            "tif": tif,
            "reduce_only": reduce_only,
        })
        if self.scripted:
            nxt = self.scripted.pop(0)
            if isinstance(nxt, Exception):
                raise nxt
            return nxt
        spec = self.specs[symbol]
        filled = ((quantity * self.fill_ratio) // spec.step_size) * spec.step_size
        px = Decimal(str(expected_ref_price)) if expected_ref_price > 0 else price
        fee = filled * px * (Decimal("3.0") if self.name == "risex" else Decimal("2.25")) / Decimal("10000")
        status = "FILLED" if filled >= quantity else ("PARTIAL" if filled > 0 else "UNFILLED")
        return OrderExecutionResult(
            venue=self.name,
            symbol=symbol,
            side=side,
            requested_qty=quantity,
            limit_price=price,
            filled_qty=filled,
            avg_price=px if filled > 0 else Decimal("0"),
            fee_usd=fee,
            status=status,
            expected_ref_price=expected_ref_price,
        )


def _specs(syms=("NVDA",)) -> tuple[dict[str, MarketSpec], dict[str, MarketSpec]]:
    rx = {
        s: MarketSpec("risex", s, 30 + i, f"{s}/USDC", Decimal("0.01"), Decimal("0.001"), Decimal("0.01"))
        for i, s in enumerate(syms)
    }
    ax = {
        s: MarketSpec("arcus", s, 20 + i, f"{s}-USD", Decimal("0.01"), Decimal("0.0000001"), Decimal("0.01"), Decimal("5"))
        for i, s in enumerate(syms)
    }
    return rx, ax


class TestAuditRegressions(unittest.TestCase):
    def test_risex_parallel_preflight_and_timeout_boundary(self):
        async def run():
            rx = RiseXExecClient(_specs()[0])
            position_started, nonce_started = asyncio.Event(), asyncio.Event()

            async def position(mid):
                position_started.set()
                await nonce_started.wait()
                return Decimal(0)

            async def nonce():
                nonce_started.set()
                await position_started.wait()
                return SimpleNamespace(nonce_anchor="2", current_bitmap_index=11)

            rx._get_signed_position = position
            rx._sdk = SimpleNamespace(get_nonce_state=nonce, place_order=AsyncMock(side_effect=asyncio.TimeoutError))
            args = ("NVDA", "BUY", Decimal(100), Decimal(1))
            result = await rx.place_order(*args, timeout_s=1)
            self.assertEqual(result.status, "UNKNOWN")
            self.assertIn("nonce_ms", result.timings_ms)
            self.assertIn("position_ms", result.timings_ms)
            self.assertIn("prepare_parallel_ms", result.timings_ms)
            rx._sdk.place_order.assert_awaited_once()

            rx._sdk.get_nonce_state = AsyncMock(side_effect=asyncio.TimeoutError)
            result = await rx.place_order(*args)
            self.assertEqual(result.status, "REJECTED")
            self.assertIn("not_submitted", result.error)
            rx._sdk.place_order.assert_awaited_once()

            # P0-3: missing position baseline must block submission (not_submitted)
            rx._sdk.get_nonce_state = AsyncMock(return_value=SimpleNamespace(nonce_anchor="2", current_bitmap_index=12))
            rx._get_signed_position = AsyncMock(return_value=None)
            res_no_pos = await rx.place_order(*args)
            self.assertEqual(res_no_pos.status, "REJECTED")
            self.assertIn("position_baseline_unavailable", res_no_pos.error)
            rx._sdk.place_order.assert_awaited_once()

        asyncio.run(run())

    def test_shared_permit_slots_and_nonce_revert(self):
        from risex.exceptions import RiseXAPIError

        async def run():
            symbols = ("CRCL", "MU", "MSTR")
            rs, ars = _specs(symbols)
            rx = RiseXExecClient(rs)
            rx.connected.set()
            rx._waiting_snapshot.clear()
            rx._get_signed_position = AsyncMock(return_value=Decimal(0))
            seen = []

            async def record(*, nonce, **kwargs):
                seen.append((int(nonce.nonce_anchor), nonce.current_bitmap_index))
                await asyncio.sleep(0)
                return SimpleNamespace(order_id="1", tx_hash="a", sc_order_id="2")

            rx._sdk = SimpleNamespace(
                get_nonce_state=AsyncMock(return_value=SimpleNamespace(nonce_anchor="2", current_bitmap_index=206)),
                place_order=record, cancel_order=record,
            )
            await asyncio.gather(*(rx.place_order(s, "BUY", Decimal(100), Decimal(1), tif="ALO")
                                   for s in symbols), rx.cancel_order("MU", "1"))
            self.assertEqual(sorted(seen), [(2, 206), (2, 207), (3, 0), (3, 1)])

            msg = "PlaceOrder reverted: permit nonce already used or stale (anchor=2, index=10)"
            now_t = 52_210 * 1_000_000_000
            for error, expected in [
                (RiseXAPIError(msg, 400, "/v1/orders/place"), "FLAT"),
                (RiseXAPIError(msg, 500, "/v1/orders/place"), "RECONCILE_REQUIRED"),
                (RiseXAPIError("other", 400, "/v1/orders/place"), "RECONCILE_REQUIRED"),
                (asyncio.TimeoutError(), "RECONCILE_REQUIRED"),
            ]:
                rx._sdk.place_order = AsyncMock(side_effect=error)
                ax = FakeVenue("arcus", ars)
                cfg = StrategyConfig(
                    symbols=symbols, dry_run=False,
                    window_start_utc_sec=52_200, window_end_utc_sec=52_500,
                    unfilled_sample_delays_ms=(),
                )
                eng = UsOpenLiveEngine(cfg, rx, ax, clock_ns=lambda: now_t)
                st = eng._state["MSTR"]
                st.status = "ENTERING"
                rx_book = BookTop("risex", "MSTR", 99.59, 5, 99.61, 5, now_t, mono_ts_ns=now_t, version=1)
                ax_book = BookTop("arcus", "MSTR", 99.99, 5, 100.01, 5, now_t, mono_ts_ns=now_t, version=1)
                rx.books["MSTR"] = rx_book
                ax.books["MSTR"] = ax_book
                await eng._enter_pair("MSTR", st, 1, 0.0, -40.0, rx_book, ax_book)
                self.assertEqual(st.status, expected)
                rx._sdk.place_order.assert_awaited_once()
                if expected == "FLAT":
                    self.assertEqual(len(ax.orders), 2)
                    self.assertEqual(ax.orders[1]["side"], "BUY")
                    self.assertTrue(ax.orders[1]["reduce_only"])
                    self.assertEqual(ax.orders[1]["qty"], ax.orders[0]["qty"])
                else:
                    self.assertEqual(len(ax.orders), 1)

        asyncio.run(run())

    def test_entry_diagnostics_count_first_blocker_and_silent_symbols(self):
        symbols = ("NVDA", "MU")
        rs, ars = _specs(symbols)
        rx, ax = FakeVenue("risex", rs), FakeVenue("arcus", ars)
        cfg = StrategyConfig(symbols=symbols, window_start_utc_sec=100, window_end_utc_sec=400)
        t = [99_000_000_000]
        events = []
        sink = SimpleNamespace(write=lambda event, row: events.append((event, row)), session_id="s1")
        eng = UsOpenLiveEngine(cfg, rx, ax, sink, {"NVDA": 0.0}, lambda: t[0])

        def tick(mid, spread=0.02):
            rx.books["NVDA"] = BookTop("risex", "NVDA", mid - spread / 2, 1, mid + spread / 2, 1, t[0])
            eng.on_book(rx.books["NVDA"])

        tick(100)
        eng.report_entries()
        self.assertFalse(events)
        t[0] = 100_000_000_000
        tick(100)
        ax.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 1, 100.01, 1, 0)
        tick(100)
        ax.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 1, 100.01, 1, t[0])
        tick(103)
        tick(100)
        tick(100.4)
        tick(100.4)
        t[0] += 1_000_000_000
        ax.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 1, 100.01, 1, t[0])
        tick(100.4, 0.3)
        t[0] = 130_000_000_000
        eng.report_entries()
        self.assertEqual(events[0][0], "entry_diagnostics")
        row = events[0][1]
        self.assertEqual(row["outcomes"], {
            "arcus_invalid": 1, "arcus_stale": 1, "misaligned": 1, "deviation": 1,
            "persist_ticks": 1, "persist_time": 1, "net_edge": 1,
        })
        self.assertAlmostEqual(row["max_abs_dev_bps"], 40)
        self.assertLess(row["max_persisted_net_bps"], 20)
        self.assertEqual(events[1][1]["updates"], 0)
        t[0] = 401_000_000_000
        eng.report_entries()
        eng.report_entries()
        self.assertEqual(len(events), 4)
        self.assertEqual(events[2][1]["phase"], "end")
        self.assertEqual(events[2][1]["updates"], 7)
        self.assertFalse(rx.orders or ax.orders)

    # Finding #14: strict IOC slippage cap (never overshoot cap by a tick)
    def test_strict_ioc_slippage_cap(self) -> None:
        rx_s, ax_s = _specs()
        self.assertEqual(compute_common_qty(60.0, 130.0, rx_s["NVDA"], ax_s["NVDA"]), Decimal("0.461"))
        self.assertEqual(compute_ioc_limit_price("BUY", 123.45, 15.0, Decimal("0.01")), Decimal("123.63"))
        self.assertEqual(compute_ioc_limit_price("SELL", 123.45, 15.0, Decimal("0.01")), Decimal("123.27"))
        self.assertEqual(compute_ioc_limit_price("BUY", 9.99, 15.0, Decimal("0.05")), Decimal("10"))
        self.assertEqual(compute_ioc_limit_price("SELL", 9.99, 15.0, Decimal("0.05")), Decimal("0"))
        self.assertAlmostEqual(compute_slippage_bps("BUY", 100.0, 100.1), 10.0, places=5)

    # Finding #15: DST-aware US Open window
    def test_dst_aware_us_open_window(self) -> None:
        est_ts = int(datetime.datetime(2027, 3, 8, 14, 30, 5, tzinfo=datetime.timezone.utc).timestamp())
        edt_ts = int(datetime.datetime(2027, 3, 15, 13, 30, 5, tzinfo=datetime.timezone.utc).timestamp())
        self.assertEqual(us_open_window_utc_secs(est_ts), (14 * 3600 + 30 * 60, 14 * 3600 + 35 * 60))
        self.assertEqual(us_open_window_utc_secs(edt_ts), (13 * 3600 + 30 * 60, 13 * 3600 + 35 * 60))

    # Finding #16: ARCUS_ENV must reject invalid strings (never fail-open to mainnet)
    def test_arcus_env_validation(self) -> None:
        self.assertEqual(resolve_arcus_urls("mainnet")[0], "https://api.arcus.xyz")
        self.assertEqual(resolve_arcus_urls("testnet")[0], "https://api.testnet.arcus.xyz")
        for bad in ("test", "staging", "uat", "sandbox", ""):
            with self.assertRaises(ValueError):
                resolve_arcus_urls(bad)
            with self.assertRaises(ValueError):
                ArcusCredentials("0x0", 0, "k", "s", env=bad)

    # Finding #1: OPEN pair must exit at max_hold_s even when book is stale or mids > 1.5% apart
    def test_timeout_exit_fires_despite_stale_or_diverged_book(self) -> None:
        async def _run():
            rx_s, ax_s = _specs()
            rx = FakeVenue("risex", rx_s)
            ax = FakeVenue("arcus", ax_s)
            t = [52_210 * 1_000_000_000]
            cfg = StrategyConfig(
                symbols=("NVDA",), notional_usd=60.0, dry_run=False,
                window_start_utc_sec=52_200, window_end_utc_sec=52_500,
                unfilled_sample_delays_ms=(),
            )
            eng = UsOpenLiveEngine(cfg, rx, ax, initial_anchors={"NVDA": 0.0}, clock_ns=lambda: t[0])

            # Enter (+40bp)
            ax.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, t[0])
            rx.books["NVDA"] = BookTop("risex", "NVDA", 100.39, 10, 100.41, 10, t[0])
            eng.on_book(rx.books["NVDA"])
            t[0] += 1_200_000_000
            ax.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, t[0])
            rx.books["NVDA"] = BookTop("risex", "NVDA", 100.39, 10, 100.41, 10, t[0])
            eng.on_book(rx.books["NVDA"])
            await eng.wait_pending_tasks()
            self.assertEqual(eng._state["NVDA"].status, "OPEN")

            # Advance 310s: Arcus book is STALE (old ts) AND RISEx diverged +2% (>1.5% align limit)!
            t[0] += 310 * 1_000_000_000
            rx.books["NVDA"] = BookTop("risex", "NVDA", 101.99, 10, 102.01, 10, t[0])
            eng.on_book(rx.books["NVDA"])
            await eng.wait_pending_tasks()
            self.assertEqual(eng._state["NVDA"].status, "FLAT")
            self.assertEqual(len(rx.orders), 2)
            self.assertEqual(len(ax.orders), 2)
            self.assertTrue(rx.orders[1]["reduce_only"])
            self.assertTrue(ax.orders[1]["reduce_only"])

            # Also verify timer-only exit when ZERO ticks arrive
            t[0] += 400 * 1_000_000_000
            eng._state["NVDA"].status = "OPEN"
            eng._state["NVDA"].direction = -1
            eng._state["NVDA"].rx_qty = Decimal("0.600")
            eng._state["NVDA"].ax_qty = Decimal("0.600")
            eng._state["NVDA"].ent_ts_ns = t[0] - 305 * 1_000_000_000
            eng.check_timers()
            await eng.wait_pending_tasks()
            self.assertEqual(eng._state["NVDA"].status, "FLAT")

        asyncio.run(_run())

    # Finding #6: max_trades_per_session cannot be bypassed by synchronous burst across 8 symbols
    def test_max_trades_cap_enforced_under_sync_burst(self) -> None:
        async def _run():
            rx_s, ax_s = _specs(DEFAULT_SYMBOLS)
            rx = FakeVenue("risex", rx_s)
            ax = FakeVenue("arcus", ax_s)
            t = [52_210 * 1_000_000_000]
            cfg = StrategyConfig(
                symbols=DEFAULT_SYMBOLS, notional_usd=60.0, max_trades_per_session=1, dry_run=False,
                window_start_utc_sec=52_200, window_end_utc_sec=52_500,
                unfilled_sample_delays_ms=(),
            )
            eng = UsOpenLiveEngine(
                cfg, rx, ax, initial_anchors={s: 0.0 for s in DEFAULT_SYMBOLS}, clock_ns=lambda: t[0]
            )
            for s in DEFAULT_SYMBOLS:
                ax.books[s] = BookTop("arcus", s, 99.99, 10, 100.01, 10, t[0])
                rx.books[s] = BookTop("risex", s, 100.49, 10, 100.51, 10, t[0])
                eng.on_book(rx.books[s])
            t[0] += 2_000_000_000
            for s in DEFAULT_SYMBOLS:
                ax.books[s] = BookTop("arcus", s, 99.99, 10, 100.01, 10, t[0])
                rx.books[s] = BookTop("risex", s, 100.49, 10, 100.51, 10, t[0])
                eng.on_book(rx.books[s])
            await eng.wait_pending_tasks()
            self.assertEqual(eng.session_trades, 1)
            self.assertEqual(len(rx.orders), 1)
            self.assertEqual(len(ax.orders), 1)

        asyncio.run(_run())

    # Finding #4: failed orphan unwind keeps symbol in RESIDUAL (not FLAT) and blocks re-entry
    def test_failed_orphan_unwind_stays_residual(self) -> None:
        async def _run():
            rx_s, ax_s = _specs()
            rx = FakeVenue("risex", rx_s)
            ax = FakeVenue("arcus", ax_s, fill_ratio=Decimal("0"))
            rx.scripted = [
                OrderExecutionResult("risex", "NVDA", "SELL", Decimal("0.6"), Decimal("100.39"), Decimal("0.6"), Decimal("100.39"), Decimal("0.018"), "FILLED"),
                OrderExecutionResult("risex", "NVDA", "BUY", Decimal("0.6"), Decimal("100.70"), Decimal("0"), Decimal("0"), Decimal("0"), "UNFILLED"),
                OrderExecutionResult("risex", "NVDA", "BUY", Decimal("0.6"), Decimal("100.85"), Decimal("0"), Decimal("0"), Decimal("0"), "UNFILLED"),
            ]
            t = [52_210 * 1_000_000_000]
            cfg = StrategyConfig(
                symbols=("NVDA",), notional_usd=60.0, dry_run=False,
                window_start_utc_sec=52_200, window_end_utc_sec=52_500,
                unfilled_sample_delays_ms=(),
            )
            eng = UsOpenLiveEngine(cfg, rx, ax, initial_anchors={"NVDA": 0.0}, clock_ns=lambda: t[0])
            ax.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, t[0])
            rx.books["NVDA"] = BookTop("risex", "NVDA", 100.39, 10, 100.41, 10, t[0])
            eng.on_book(rx.books["NVDA"])
            t[0] += 1_200_000_000
            ax.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, t[0])
            rx.books["NVDA"] = BookTop("risex", "NVDA", 100.39, 10, 100.41, 10, t[0])
            eng.on_book(rx.books["NVDA"])
            await eng.wait_pending_tasks()

            self.assertEqual(eng._state["NVDA"].status, "RESIDUAL")
            self.assertEqual(eng._state["NVDA"].rx_qty, Decimal("0.6"))
            self.assertEqual(eng._state["NVDA"].ax_qty, Decimal("0"))

        asyncio.run(_run())

    # Findings #5 & #13: failed exit stays RESIDUAL (not FLAT); retry fill price/fees included in closed_trade PnL
    def test_exit_retry_pnl_and_residual_state(self) -> None:
        async def _run():
            rx_s, ax_s = _specs()
            rx = FakeVenue("risex", rx_s)
            ax = FakeVenue("arcus", ax_s)
            t = [52_210 * 1_000_000_000]
            cfg = StrategyConfig(
                symbols=("NVDA",), notional_usd=60.0, dry_run=False,
                window_start_utc_sec=52_200, window_end_utc_sec=52_500,
                unfilled_sample_delays_ms=(),
            )
            eng = UsOpenLiveEngine(cfg, rx, ax, initial_anchors={"NVDA": 0.0}, clock_ns=lambda: t[0])
            rx.scripted = [
                OrderExecutionResult("risex", "NVDA", "SELL", Decimal("0.6"), Decimal("100.24"), Decimal("0.6"), Decimal("100.39"), Decimal("0.018"), "FILLED"),
                OrderExecutionResult("risex", "NVDA", "BUY", Decimal("0.6"), Decimal("100.16"), Decimal("0"), Decimal("0"), Decimal("0"), "UNFILLED"),
                OrderExecutionResult("risex", "NVDA", "BUY", Decimal("0.6"), Decimal("101.50"), Decimal("0.6"), Decimal("101.50"), Decimal("0.02"), "FILLED"),
            ]
            ax.scripted = [
                OrderExecutionResult("arcus", "NVDA", "BUY", Decimal("0.6"), Decimal("100.16"), Decimal("0.6"), Decimal("100.01"), Decimal("0.0135"), "FILLED"),
                OrderExecutionResult("arcus", "NVDA", "SELL", Decimal("0.6"), Decimal("99.84"), Decimal("0.6"), Decimal("99.99"), Decimal("0.0135"), "FILLED"),
            ]
            ax.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, t[0])
            rx.books["NVDA"] = BookTop("risex", "NVDA", 100.39, 10, 100.41, 10, t[0])
            eng.on_book(rx.books["NVDA"])
            t[0] += 1_200_000_000
            ax.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, t[0])
            rx.books["NVDA"] = BookTop("risex", "NVDA", 100.39, 10, 100.41, 10, t[0])
            eng.on_book(rx.books["NVDA"])
            await eng.wait_pending_tasks()

            t[0] += 5_000_000_000
            ax.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, t[0])
            rx.books["NVDA"] = BookTop("risex", "NVDA", 99.99, 10, 100.01, 10, t[0])
            eng.on_book(rx.books["NVDA"])
            await eng.wait_pending_tasks()

            self.assertEqual(eng._state["NVDA"].status, "FLAT")
            self.assertEqual(len(eng.closed_trades), 1)
            self.assertAlmostEqual(eng.closed_trades[0]["gross_usd"], -0.678, places=3)
            self.assertAlmostEqual(eng.closed_trades[0]["fee_usd"], 0.065, places=4)

        asyncio.run(_run())

    # Finding #7: close_all_open flattens OPEN pairs on shutdown
    def test_shutdown_closes_open_pairs(self) -> None:
        async def _run():
            rx_s, ax_s = _specs()
            rx = FakeVenue("risex", rx_s)
            ax = FakeVenue("arcus", ax_s)
            t = [52_210 * 1_000_000_000]
            cfg = StrategyConfig(
                symbols=("NVDA",), notional_usd=60.0, dry_run=False,
                window_start_utc_sec=52_200, window_end_utc_sec=52_500,
                unfilled_sample_delays_ms=(),
            )
            eng = UsOpenLiveEngine(cfg, rx, ax, initial_anchors={"NVDA": 0.0}, clock_ns=lambda: t[0])
            ax.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, t[0])
            rx.books["NVDA"] = BookTop("risex", "NVDA", 100.39, 10, 100.41, 10, t[0])
            eng.on_book(rx.books["NVDA"])
            t[0] += 1_200_000_000
            ax.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, t[0])
            rx.books["NVDA"] = BookTop("risex", "NVDA", 100.39, 10, 100.41, 10, t[0])
            eng.on_book(rx.books["NVDA"])
            await eng.wait_pending_tasks()
            self.assertEqual(eng._state["NVDA"].status, "OPEN")

            await eng.close_all_open(reason="shutdown")
            self.assertEqual(eng._state["NVDA"].status, "FLAT")
            self.assertEqual(len(eng.get_non_flat_positions()), 0)
            self.assertEqual(len(rx.orders), 2)
            self.assertEqual(len(ax.orders), 2)

        asyncio.run(_run())

    # Finding #2: RISEx client handles delayed / split trade history & query error -> UNKNOWN (never fake UNFILLED)
    def test_risex_reconciliation_lag_and_errors(self) -> None:
        async def _run():
            rx_s, _ = _specs()
            client = RiseXExecClient(rx_s, reconcile_timeout_s=0.35, reconcile_poll_s=0.05)
            client._account_address = "0xabc"

            poll_idx = [0]

            class StubInfo:
                async def get_position(self, acct, mid):
                    return SimpleNamespace(size=Decimal("0.6"), side=1)

                async def get_trade_history(self, acct, limit=50, market_id=None):
                    poll_idx[0] += 1
                    if poll_idx[0] == 1:
                        return [SimpleNamespace(order_id="777", size=Decimal("0.2"), price=Decimal("100.40"), fee=Decimal("0.01"))]
                    return [
                        SimpleNamespace(order_id="777", size=Decimal("0.2"), price=Decimal("100.40"), fee=Decimal("0.01")),
                        SimpleNamespace(order_id="777", size=Decimal("0.4"), price=Decimal("100.38"), fee=Decimal("0.02")),
                    ]

            class StubSDK:
                info = StubInfo()

                async def get_nonce_state(self):
                    return SimpleNamespace(nonce_anchor="2", current_bitmap_index=10)

                async def place_order(self, **kwargs):
                    return SimpleNamespace(order_id="777", tx_hash="0x1", sc_order_id="1")

            client._sdk = StubSDK()
            pos_calls = [0]

            async def _fake_pos(acct, mid):
                pos_calls[0] += 1
                return SimpleNamespace(size=Decimal("0"), side=0) if pos_calls[0] == 1 else SimpleNamespace(size=Decimal("0.6"), side=1)

            client._sdk.info.get_position = _fake_pos

            res = await client.place_order("NVDA", "SELL", Decimal("100.20"), Decimal("0.6"), tif="IOC")
            self.assertEqual(res.status, "FILLED")
            self.assertEqual(res.filled_qty, Decimal("0.6"))

            # Query error after ack -> UNKNOWN (never ERROR/0 or UNFILLED)
            async def _err_trades(*args, **kwargs):
                raise RuntimeError("HTTP 502")
            client._sdk.info.get_trade_history = _err_trades
            res2 = await client.place_order("NVDA", "SELL", Decimal("100.20"), Decimal("0.6"), tif="IOC")
            self.assertEqual(res2.status, "UNKNOWN")
            self.assertEqual(res2.terminal_basis, "trade_history_error")

        asyncio.run(_run())

    # Finding #3: Arcus client captures late fills after CANCELED & snapshot fills on reconnect
    def test_arcus_late_and_snapshot_fills(self) -> None:
        async def _run():
            _, ax_s = _specs()
            seed_hex = "01" * 32
            from arcus_client import ArcusSigner
            pub = ArcusSigner(seed_hex, "0x0000000000000000000000000000000000000000", 0).public_key_hex
            creds = ArcusCredentials("0x0000000000000000000000000000000000000000", 0, pub, seed_hex)
            client = ArcusClient(ax_s, creds=creds, fill_grace_s=0.12)

            async def _fake_send_a(env):
                req_id = env["id"]
                cid = env["request"]["payload"]["clientId"]
                async def _feed():
                    client._handle_msg({"id": req_id, "status": 200})
                    await asyncio.sleep(0.01)
                    client._handle_msg({
                        "type": "channel_data", "channel": "orders",
                        "contents": {"clientId": cid, "orderId": "9", "status": "CANCELED", "originalSize": "0.6", "remainingSize": "0.3", "cancelReason": "IOC_REMAINDER"},
                    })
                    await asyncio.sleep(0.02)
                    client._handle_msg({
                        "type": "channel_data", "channel": "userFills",
                        "contents": {"fills": [{"tradeId": "t1", "clientId": cid, "size": "0.3", "price": "100.01", "fee": "0.01", "remainingSize": "0.3"}]},
                    })
                    # Duplicate tradeId must be deduplicated
                    client._handle_msg({
                        "type": "channel_data", "channel": "userFills",
                        "contents": {"fills": [{"tradeId": "t1", "clientId": cid, "size": "0.3", "price": "100.01", "fee": "0.01", "remainingSize": "0.3"}]},
                    })
                asyncio.create_task(_feed())

            client._send_json = _fake_send_a
            res_a = await client.place_order("NVDA", "BUY", Decimal("100.10"), Decimal("0.6"), tif="IOC")
            self.assertEqual(res_a.status, "PARTIAL")
            self.assertEqual(res_a.filled_qty, Decimal("0.3"))
            self.assertEqual(res_a.cancel_reason, "IOC_REMAINDER")

            async def _fake_send_c(env):
                cid = env["request"]["payload"]["clientId"]
                async def _feed():
                    await asyncio.sleep(0.01)
                    client._handle_msg({
                        "type": "subscribed", "channel": "userFills",
                        "contents": {"isSnapshot": True, "fills": [{"tradeId": "t2", "clientId": cid, "size": "0.6", "price": "100.01", "fee": "0.02", "remainingSize": "0"}]},
                    })
                asyncio.create_task(_feed())

            client._send_json = _fake_send_c
            res_c = await client.place_order("NVDA", "BUY", Decimal("100.10"), Decimal("0.6"), tif="IOC")
            self.assertEqual(res_c.status, "FILLED")
            self.assertEqual(res_c.filled_qty, Decimal("0.6"))

        asyncio.run(_run())


class TestRequirements20261221Acceptance(unittest.TestCase):
    """Section 6 Acceptance Checklist & P0/P1/P2 coverage."""

    # Acceptance #1: only one leg updates, other stale, or disconnect/recovery -> zero submit, persist reset, re-accumulate
    def test_one_leg_updates_stale_and_disconnect_resets_persistence(self) -> None:
        async def _run():
            rx_s, ax_s = _specs(("MU",))
            rx = FakeVenue("risex", rx_s)
            ax = FakeVenue("arcus", ax_s)
            t = [52_210 * 1_000_000_000]
            cfg = StrategyConfig(
                symbols=("MU",), notional_usd=60.0, dry_run=False,
                entry_max_book_age_s=0.3, anchor_max_book_age_s=5.0,
                window_start_utc_sec=52_200, window_end_utc_sec=52_500,
                unfilled_sample_delays_ms=(),
            )
            eng = UsOpenLiveEngine(cfg, rx, ax, initial_anchors={"MU": 0.0}, clock_ns=lambda: t[0])

            # 1a) Only RISEx updates repeatedly while Arcus quote never changes (even within 5s if cap were larger)
            ax.books["MU"] = BookTop("arcus", "MU", 801.30, 5, 801.34, 5, t[0], mono_ts_ns=t[0], version=1)
            rx.books["MU"] = BookTop("risex", "MU", 798.00, 5, 798.04, 5, t[0], mono_ts_ns=t[0], version=1)
            eng.on_book(rx.books["MU"])
            self.assertEqual(eng._state["MU"].persist_count, 1)

            # Advance 200ms (still within 300ms cap), only RISEx updates
            t[0] += 200_000_000
            rx.books["MU"] = BookTop("risex", "MU", 798.00, 5, 798.04, 5, t[0], mono_ts_ns=t[0], version=2)
            eng.on_book(rx.books["MU"])
            # Advance another 200ms -> Arcus is now 400ms old (> 300ms entry cap) -> persistence resets!
            t[0] += 200_000_000
            rx.books["MU"] = BookTop("risex", "MU", 798.00, 5, 798.04, 5, t[0], mono_ts_ns=t[0], version=3)
            eng.on_book(rx.books["MU"])
            await eng.wait_pending_tasks()
            self.assertEqual(len(rx.orders), 0)
            self.assertEqual(len(ax.orders), 0)
            self.assertEqual(eng._state["MU"].persist_count, 0)

            # 1b) Both update within 300ms, then disconnect invalidates -> persistence resets to 0
            ax.books["MU"] = BookTop("arcus", "MU", 801.30, 5, 801.34, 5, t[0], mono_ts_ns=t[0], version=2)
            rx.books["MU"] = BookTop("risex", "MU", 798.00, 5, 798.04, 5, t[0], mono_ts_ns=t[0], version=4)
            eng.on_book(rx.books["MU"])
            self.assertEqual(eng._state["MU"].persist_count, 1)

            # Disconnect!
            rx.healthy = False
            eng.invalidate_book("risex", None, "ws_disconnected")
            self.assertEqual(eng._state["MU"].persist_count, 0)

            # Recover and push 1 tick after 1.2s -> must NOT trigger immediately, must re-accumulate!
            t[0] += 1_200_000_000
            rx.healthy = True
            ax.books["MU"] = BookTop("arcus", "MU", 801.30, 5, 801.34, 5, t[0], mono_ts_ns=t[0], version=3)
            rx.books["MU"] = BookTop("risex", "MU", 798.00, 5, 798.04, 5, t[0], mono_ts_ns=t[0], version=5)
            eng.on_book(rx.books["MU"])
            await eng.wait_pending_tasks()
            self.assertEqual(len(rx.orders), 0)
            self.assertEqual(eng._state["MU"].persist_count, 1)

            # Wait 1.1s with fresh updates on BOTH legs -> now triggers!
            for step in range(4):
                t[0] += 280_000_000
                ax.books["MU"] = BookTop("arcus", "MU", 801.30, 5, 801.34, 5, t[0], mono_ts_ns=t[0], version=4 + step)
                rx.books["MU"] = BookTop("risex", "MU", 798.00, 5, 798.04, 5, t[0], mono_ts_ns=t[0], version=6 + step)
                eng.on_book(rx.books["MU"])
            await eng.wait_pending_tasks()
            self.assertEqual(len(rx.orders), 1)
            self.assertEqual(len(ax.orders), 1)

        asyncio.run(_run())

    # Acceptance #2: MSTR re-check sees ask jump from 58.39 to 58.54 (old limit 58.47) -> both legs skipped
    def test_mstr_recheck_aborts_when_ask_jumps_to_58_54(self) -> None:
        async def _run():
            rx_s, ax_s = _specs(("MSTR",))
            rx = FakeVenue("risex", rx_s)
            ax = FakeVenue("arcus", ax_s)
            t = [52_210 * 1_000_000_000]
            events: list[tuple[str, dict]] = []
            sink = SimpleNamespace(
                write=lambda ev, p: events.append((ev, p)),
                write_exec=lambda ev, tid, res, signal_id="": events.append((ev, {"trade_id": tid})),
                session_id="sess-mstr",
            )
            cfg = StrategyConfig(
                symbols=("MSTR",), notional_usd=60.0, dry_run=False,
                window_start_utc_sec=52_200, window_end_utc_sec=52_500,
                unfilled_sample_delays_ms=(),
            )
            eng = UsOpenLiveEngine(cfg, rx, ax, telemetry=sink, initial_anchors={"MSTR": 0.0}, clock_ns=lambda: t[0])

            # Trigger signal: RISEx ask=58.39 (mid ~58.37), Arcus bid=58.55 (mid ~58.57) -> dev ~ -34 bps
            ax.books["MSTR"] = BookTop("arcus", "MSTR", 58.55, 10, 58.59, 10, t[0], mono_ts_ns=t[0], version=1)
            rx.books["MSTR"] = BookTop("risex", "MSTR", 58.35, 10, 58.39, 10, t[0], mono_ts_ns=t[0], version=1)
            eng.on_book(rx.books["MSTR"])
            t[0] += 1_100_000_000
            ax.books["MSTR"] = BookTop("arcus", "MSTR", 58.55, 10, 58.59, 10, t[0], mono_ts_ns=t[0], version=2)
            rx.books["MSTR"] = BookTop("risex", "MSTR", 58.35, 10, 58.39, 10, t[0], mono_ts_ns=t[0], version=2)
            eng.on_book(rx.books["MSTR"])
            # Slot reserved synchronously; now BEFORE _enter_pair runs, RISEx ask jumps to 58.54!
            self.assertEqual(eng.session_trades, 1)
            rx.books["MSTR"] = BookTop("risex", "MSTR", 58.50, 10, 58.54, 10, t[0], mono_ts_ns=t[0], version=3)

            await eng.wait_pending_tasks()
            self.assertEqual(len(rx.orders), 0)
            self.assertEqual(len(ax.orders), 0)
            self.assertEqual(eng.session_trades, 0)
            self.assertEqual(eng._state["MSTR"].status, "FLAT")
            recheck_evs = [p for ev, p in events if ev == "entry_recheck"]
            self.assertEqual(len(recheck_evs), 1)
            self.assertFalse(recheck_evs[0]["passed"])
            self.assertEqual(recheck_evs[0]["block_reason"], "deviation_vanished")

        asyncio.run(_run())

    # Acceptance #3: MU ask=801.25, sell ref=801.32 -> direct spread ~0.87 bps, independent cost/score, missing fee
    def test_mu_direct_spread_and_independent_metrics(self) -> None:
        cfg = StrategyConfig(symbols=("MU",), risex_taker_fee_bps=None, arcus_taker_fee_bps=None)
        bk_rx = BookTop("risex", "MU", 801.15, 1.0, 801.25, 1.0, 1_000_000)
        bk_ax = BookTop("arcus", "MU", 801.32, 1.0, 801.42, 1.0, 1_000_000)
        rx_d = evaluate_book_depth(bk_rx, "BUY", Decimal("0.0748"), Decimal("801.72"))
        ax_d = evaluate_book_depth(bk_ax, "SELL", Decimal("0.0748"), Decimal("800.12"))
        self.assertTrue(rx_d.sufficient)
        self.assertTrue(ax_d.sufficient)

        m = compute_shadow_net_edge(-30.91, bk_rx, bk_ax, "BUY", rx_d, ax_d, cfg)
        self.assertAlmostEqual(m["direct_spread_bps"], (801.32 / 801.25 - 1.0) * 10_000.0, places=3)
        self.assertAlmostEqual(m["direct_spread_bps"], 0.8736, places=2)
        self.assertEqual(m["cost_breakdown"]["fee_status"], "missing")
        self.assertIsNone(m["expected_net_edge_bps"])

        # Depth insufficiency check: L1-only with size < qty must NOT assume remaining fills at L1 price
        thin_rx = BookTop("risex", "MU", 801.15, 0.02, 801.25, 0.02, 1_000_000)
        thin_eval = evaluate_book_depth(thin_rx, "BUY", Decimal("0.0748"), Decimal("801.72"))
        self.assertFalse(thin_eval.sufficient)
        self.assertTrue(thin_eval.l1_only)

        # Multi-level L2 VWAP within limit
        l2_rx = BookTop(
            "risex", "MU", 801.15, 1.0, 801.25, 0.04, 1_000_000,
            asks=((801.25, 0.04), (801.50, 0.06), (802.00, 1.0)),
        )
        l2_eval = evaluate_book_depth(l2_rx, "BUY", Decimal("0.0748"), Decimal("801.72"))
        self.assertTrue(l2_eval.sufficient)
        self.assertEqual(l2_eval.levels_used, 2)
        expected_vwap = (0.04 * 801.25 + 0.0348 * 801.50) / 0.0748
        self.assertAlmostEqual(l2_eval.vwap, expected_vwap, places=4)

    # Acceptance #5: one leg fills 0.0748, other confirmed UNFILLED -> reduce-only 0.0748, fees included
    def test_single_leg_0_0748_unwinds_exact_qty_and_records_risk(self) -> None:
        async def _run():
            rx_s = {"MU": MarketSpec("risex", "MU", 31, "MU/USDC", Decimal("0.01"), Decimal("0.0001"), Decimal("0.001"))}
            ax_s = {"MU": MarketSpec("arcus", "MU", 21, "MU-USD", Decimal("0.01"), Decimal("0.0001"), Decimal("0.001"), Decimal("5"))}
            rx = FakeVenue("risex", rx_s)
            ax = FakeVenue("arcus", ax_s)
            rx.scripted = [
                OrderExecutionResult("risex", "MU", "BUY", Decimal("0.0748"), Decimal("801.72"), Decimal("0"), Decimal("0"), Decimal("0"), "UNFILLED"),
            ]
            ax.scripted = [
                OrderExecutionResult("arcus", "MU", "SELL", Decimal("0.0748"), Decimal("800.12"), Decimal("0.0748"), Decimal("801.38"), Decimal("0.0135"), "FILLED", first_fill_ts_ns=52_211_000_000_000),
                OrderExecutionResult("arcus", "MU", "BUY", Decimal("0.0748"), Decimal("803.70"), Decimal("0.0748"), Decimal("801.29"), Decimal("0.0135"), "FILLED"),
            ]
            t = [52_210 * 1_000_000_000]
            events: list[tuple[str, dict]] = []
            sink = SimpleNamespace(
                write=lambda ev, p: events.append((ev, p)),
                write_exec=lambda ev, tid, res, signal_id="": events.append((ev, {"trade_id": tid, "fee_usd": res.fee_usd})),
                session_id="sess-mu",
            )
            cfg = StrategyConfig(
                symbols=("MU",), notional_usd=60.0, dry_run=False,
                window_start_utc_sec=52_200, window_end_utc_sec=52_500,
                unfilled_sample_delays_ms=(),
            )
            eng = UsOpenLiveEngine(cfg, rx, ax, telemetry=sink, initial_anchors={"MU": 0.0}, clock_ns=lambda: t[0])
            ax.books["MU"] = BookTop("arcus", "MU", 801.32, 5, 801.36, 5, t[0], mono_ts_ns=t[0], version=1)
            rx.books["MU"] = BookTop("risex", "MU", 798.50, 5, 798.54, 5, t[0], mono_ts_ns=t[0], version=1)
            eng.on_book(rx.books["MU"])
            t[0] += 1_200_000_000
            ax.books["MU"] = BookTop("arcus", "MU", 801.32, 5, 801.36, 5, t[0], mono_ts_ns=t[0], version=2)
            rx.books["MU"] = BookTop("risex", "MU", 798.50, 5, 798.54, 5, t[0], mono_ts_ns=t[0], version=2)
            eng.on_book(rx.books["MU"])
            await eng.wait_pending_tasks()

            self.assertEqual(eng._state["MU"].status, "FLAT")
            self.assertEqual(len(ax.orders), 2)
            self.assertEqual(ax.orders[1]["side"], "BUY")
            self.assertTrue(ax.orders[1]["reduce_only"])
            self.assertEqual(ax.orders[1]["qty"], Decimal("0.0748"))
            self.assertEqual(eng._state["MU"].entry_fees_usd, Decimal("0.0270"))
            risk_evs = [p for ev, p in events if ev == "single_leg_risk"]
            self.assertEqual(len(risk_evs), 1)
            self.assertEqual(risk_evs[0]["unpaired_qty"], "0.0748")
            self.assertEqual(risk_evs[0]["residual_qty"], "0")

        asyncio.run(_run())

    # Acceptance #6: one leg fills 1.0, other fills 0.6 -> unwind ONLY 0.4, keep 0.6 paired in OPEN
    def test_asymmetric_partial_fill_unwinds_only_diff_0_4(self) -> None:
        async def _run():
            rx_s, ax_s = _specs(("MSTR",))
            rx = FakeVenue("risex", rx_s)
            ax = FakeVenue("arcus", ax_s)
            rx.scripted = [
                OrderExecutionResult("risex", "MSTR", "BUY", Decimal("1.0"), Decimal("58.47"), Decimal("1.0"), Decimal("58.39"), Decimal("0.017"), "FILLED"),
                OrderExecutionResult("risex", "MSTR", "SELL", Decimal("0.4"), Decimal("58.20"), Decimal("0.4"), Decimal("58.35"), Decimal("0.007"), "FILLED"),
            ]
            ax.scripted = [
                OrderExecutionResult("arcus", "MSTR", "SELL", Decimal("1.0"), Decimal("58.47"), Decimal("0.6"), Decimal("58.55"), Decimal("0.008"), "PARTIAL"),
            ]
            t = [52_210 * 1_000_000_000]
            cfg = StrategyConfig(
                symbols=("MSTR",), notional_usd=60.0, dry_run=False,
                window_start_utc_sec=52_200, window_end_utc_sec=52_500,
                unfilled_sample_delays_ms=(),
            )
            eng = UsOpenLiveEngine(cfg, rx, ax, initial_anchors={"MSTR": 0.0}, clock_ns=lambda: t[0])
            ax.books["MSTR"] = BookTop("arcus", "MSTR", 58.55, 10, 58.57, 10, t[0], mono_ts_ns=t[0], version=1)
            rx.books["MSTR"] = BookTop("risex", "MSTR", 58.35, 10, 58.37, 10, t[0], mono_ts_ns=t[0], version=1)
            eng.on_book(rx.books["MSTR"])
            t[0] += 1_200_000_000
            ax.books["MSTR"] = BookTop("arcus", "MSTR", 58.55, 10, 58.57, 10, t[0], mono_ts_ns=t[0], version=2)
            rx.books["MSTR"] = BookTop("risex", "MSTR", 58.35, 10, 58.37, 10, t[0], mono_ts_ns=t[0], version=2)
            eng.on_book(rx.books["MSTR"])
            await eng.wait_pending_tasks()

            self.assertEqual(eng._state["MSTR"].status, "OPEN")
            self.assertEqual(eng._state["MSTR"].rx_qty, Decimal("0.6"))
            self.assertEqual(eng._state["MSTR"].ax_qty, Decimal("0.6"))
            self.assertEqual(len(rx.orders), 2)
            self.assertEqual(rx.orders[1]["side"], "SELL")
            self.assertEqual(rx.orders[1]["qty"], Decimal("0.4"))
            self.assertTrue(rx.orders[1]["reduce_only"])

        asyncio.run(_run())

    # P1-1 early terminal order confirmation + P1-2 async post-send unfilled sampling + secret redaction + report + replay
    def test_early_terminal_sampling_report_and_replay(self) -> None:
        async def _run():
            # 1) RISEx early terminal confirmation via get_order + trades + pos_delta
            rx_s, ax_s = _specs(("NVDA",))
            client = RiseXExecClient(rx_s, reconcile_timeout_s=2.5, reconcile_poll_s=0.2)
            client._account_address = "0xabc"

            class StubInfo:
                async def get_position(self, acct, mid):
                    return SimpleNamespace(size=Decimal("0"), side=0)

                async def get_trade_history(self, acct, limit=50, market_id=None):
                    return []

                async def get_order(self, acct, oid, market_id=None):
                    return {"status": "CANCELED", "filled_size": "0", "cancel_reason": "IOC_NO_MATCH"}

            class StubSDK:
                info = StubInfo()

                async def get_nonce_state(self):
                    return SimpleNamespace(nonce_anchor="2", current_bitmap_index=5)

                async def place_order(self, **kwargs):
                    return SimpleNamespace(order_id="888", tx_hash="0x2", sc_order_id="2")

            client._sdk = StubSDK()
            res = await client.place_order("NVDA", "BUY", Decimal("100.10"), Decimal("0.6"), tif="IOC")
            self.assertEqual(res.status, "UNFILLED")
            self.assertEqual(res.reconcile_polls, 1)
            self.assertEqual(res.cancel_reason, "IOC_NO_MATCH")
            self.assertEqual(res.terminal_basis, "order_status+trades+pos_delta")

            # 2) Async post-send unfilled sampling & JSONL secret redaction
            with tempfile.TemporaryDirectory() as tmp:
                jpath = Path(tmp) / "events.jsonl"
                logger = JsonlLogger(jpath, session_id="sess-test")
                logger.write("secret_check", {"private_key": "0xdeadbeef", "signature": "abc", "safe": 123})

                rx = FakeVenue("risex", rx_s, fill_ratio=Decimal("0"))
                ax = FakeVenue("arcus", ax_s, fill_ratio=Decimal("0"))
                t = [52_210 * 1_000_000_000]
                cfg = StrategyConfig(
                    symbols=("NVDA",), notional_usd=60.0, dry_run=False,
                    window_start_utc_sec=52_200, window_end_utc_sec=52_500,
                    unfilled_sample_delays_ms=(5, 10),
                )
                eng = UsOpenLiveEngine(cfg, rx, ax, telemetry=logger, initial_anchors={"NVDA": 0.0}, clock_ns=lambda: t[0])
                ax.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, t[0], mono_ts_ns=t[0], version=1)
                rx.books["NVDA"] = BookTop("risex", "NVDA", 100.39, 10, 100.41, 10, t[0], mono_ts_ns=t[0], version=1)
                eng.on_book(rx.books["NVDA"])
                t[0] += 1_200_000_000
                ax.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, t[0], mono_ts_ns=t[0], version=2)
                rx.books["NVDA"] = BookTop("risex", "NVDA", 100.39, 10, 100.41, 10, t[0], mono_ts_ns=t[0], version=2)
                eng.on_book(rx.books["NVDA"])
                await eng.wait_pending_tasks()
                await eng.wait_background_tasks()
                logger.close()

                raw_text = jpath.read_text(encoding="utf-8")
                self.assertNotIn("0xdeadbeef", raw_text)
                rows = [json.loads(line) for line in raw_text.splitlines() if line.strip()]
                review_rows = [r for r in rows if r["event"] == "unfilled_post_trade_review"]
                self.assertEqual(len(review_rows), 1)
                self.assertEqual(len(review_rows[0]["post_send_samples"]), 2)

                # 3) Window report
                rep = summarize_events(rows)
                self.assertEqual(rep["symbols"]["NVDA"]["both_unfilled"], 1)
                md = format_markdown_report(rep)
                self.assertIn("NVDA", md)

            # 4) Startup fingerprint
            fp = collect_runtime_fingerprint(Path(__file__).resolve().parent.parent, {"api_secret": "shh", "notional": 60})
            self.assertEqual(fp["config"]["api_secret"], "[REDACTED]")
            self.assertIn("strategy.py", fp["file_sha256"])

            # 5) P2 replay grid & slippage study
            sig = ReplaySignal(
                signal_id="sig-1", symbol="NVDA", direction=-1, mu_bps=0.0,
                signal_ts_ns=1_000_000_000,
                signal_rx_book=BookTop("risex", "NVDA", 100.39, 10, 100.41, 10, 900_000_000, mono_ts_ns=900_000_000),
                signal_ax_book=BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, 600_000_000, mono_ts_ns=600_000_000),
                recheck_ts_ns=1_050_000_000,
                recheck_rx_book=BookTop("risex", "NVDA", 100.39, 10, 100.41, 10, 1_000_000_000, mono_ts_ns=1_000_000_000),
                recheck_ax_book=BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, 1_000_000_000, mono_ts_ns=1_000_000_000),
            )
            grid = run_freshness_and_recheck_grid([sig], rx_s, ax_s)
            self.assertEqual(len(grid), 8)
            slip_res = run_slippage_study([sig], rx_s, ax_s)
            self.assertEqual(len(slip_res), 3)

        asyncio.run(_run())

    # Acceptance #4 & P0-1 WS gap/disconnect: dual-symbol concurrent entry with one failing recheck, slot released once
    def test_dual_symbol_concurrent_and_ws_sequence_gap_invalidation(self) -> None:
        async def _run():
            rx_s, ax_s = _specs(("MSTR", "MU"))
            rx = FakeVenue("risex", rx_s)
            ax = FakeVenue("arcus", ax_s)
            t = [52_210 * 1_000_000_000]
            cfg = StrategyConfig(
                symbols=("MSTR", "MU"), notional_usd=60.0, max_trades_per_session=4, dry_run=False,
                window_start_utc_sec=52_200, window_end_utc_sec=52_500,
                unfilled_sample_delays_ms=(),
            )
            eng = UsOpenLiveEngine(cfg, rx, ax, initial_anchors={"MSTR": 0.0, "MU": 0.0}, clock_ns=lambda: t[0])

            for sym in ("MSTR", "MU"):
                ax.books[sym] = BookTop("arcus", sym, 99.99, 10, 100.01, 10, t[0], mono_ts_ns=t[0], version=1)
                rx.books[sym] = BookTop("risex", sym, 100.39, 10, 100.41, 10, t[0], mono_ts_ns=t[0], version=1)
                eng.on_book(rx.books[sym])
            t[0] += 1_200_000_000
            for sym in ("MSTR", "MU"):
                ax.books[sym] = BookTop("arcus", sym, 99.99, 10, 100.01, 10, t[0], mono_ts_ns=t[0], version=2)
                rx.books[sym] = BookTop("risex", sym, 100.39, 10, 100.41, 10, t[0], mono_ts_ns=t[0], version=2)
                eng.on_book(rx.books[sym])

            # Both reserved slots synchronously (session_trades == 2). Now invalidate MU's book before submit!
            self.assertEqual(eng.session_trades, 2)
            rx.books.pop("MU")
            await eng.wait_pending_tasks()

            # MSTR submitted both legs; MU submitted 0 legs; slot released exactly once -> session_trades == 1
            self.assertEqual(eng.session_trades, 1)
            self.assertEqual([o["symbol"] for o in rx.orders], ["MSTR"])
            self.assertEqual([o["symbol"] for o in ax.orders], ["MSTR"])
            self.assertEqual(eng._state["MSTR"].status, "OPEN")
            self.assertEqual(eng._state["MU"].status, "FLAT")

            # RISEx WS client sequence gap & disconnect invalidation
            invalidated: list[tuple[str, str | None, str]] = []
            rx_ws = RiseXExecClient(rx_s, on_book_invalidated=lambda v, s, r: invalidated.append((v, s, r)))
            rx_ws.connected.set()
            mid = rx_s["MSTR"].market_id
            rx_ws._handle_ws_msg({
                "channel": "orderbook", "type": "snapshot", "market_id": mid,
                "data": {"sequence": 10, "bids": [{"price": "58.35", "quantity": "5"}], "asks": [{"price": "58.39", "quantity": "5"}]},
            })
            self.assertTrue(rx_ws.is_book_healthy("MSTR"))
            # Sequence gap: 10 -> 13 must invalidate book and mark waiting_snapshot
            rx_ws._handle_ws_msg({
                "channel": "orderbook", "type": "update", "market_id": mid,
                "data": {"sequence": 13, "bids": [{"price": "58.36", "quantity": "5"}], "asks": [{"price": "58.40", "quantity": "5"}]},
            })
            self.assertFalse(rx_ws.is_book_healthy("MSTR"))
            self.assertNotIn("MSTR", rx_ws.books)
            self.assertEqual(invalidated[-1], ("risex", "MSTR", "sequence_gap"))

        asyncio.run(_run())


class TestNewRequirements20261222(unittest.TestCase):
    """Tests for 2026-12-22 P0/P1 items: tx_hash/sc_order_id, private WS push, full L2+timeline, daily rollover, IOC probe."""

    def test_risex_tx_hash_sc_order_id_private_ws_push_and_cancel_reason(self) -> None:
        async def _run():
            rx_s, _ = _specs(("NVDA",))
            priv_events: list[tuple[str, str, dict]] = []
            client = RiseXExecClient(
                rx_s, reconcile_timeout_s=2.5, reconcile_poll_s=0.2,
                on_private_event=lambda v, k, p: priv_events.append((v, k, p)),
            )
            client._account_address = "0xabc"

            class StubInfo:
                async def get_position(self, acct, mid):
                    return SimpleNamespace(size=Decimal("0"), side=0)

                async def get_trade_history(self, acct, limit=50, market_id=None):
                    return []

            class StubSDK:
                info = StubInfo()

                async def get_nonce_state(self):
                    return SimpleNamespace(nonce_anchor="2", current_bitmap_index=15)

                async def place_order(self, **kwargs):
                    # Push private WS order cancellation shortly after ack!
                    async def _push():
                        await asyncio.sleep(0.01)
                        client._handle_ws_msg({
                            "channel": "orders",
                            "type": "update",
                            "market_id": 30,
                            "data": [{
                                "order_id": "oid-999",
                                "sc_order_id": "sc-999",
                                "tx_hash": "0xtx999",
                                "status": "CANCELED",
                                "filled_size": "0",
                                "cancel_reason": "IOC_UNFILLED_PRICE_LIMIT",
                            }],
                        })
                    asyncio.create_task(_push())
                    return SimpleNamespace(order_id="oid-999", tx_hash="0xtx999", sc_order_id="sc-999")

            client._sdk = StubSDK()
            res = await client.place_order("NVDA", "BUY", Decimal("100.10"), Decimal("0.6"), tif="IOC")
            self.assertEqual(res.status, "UNFILLED")
            self.assertEqual(res.tx_hash, "0xtx999")
            self.assertEqual(res.sc_order_id, "sc-999")
            self.assertEqual(res.cancel_reason, "IOC_UNFILLED_PRICE_LIMIT")
            self.assertEqual(res.terminal_basis, "ws_order_status+trades+pos_delta")
            self.assertIn("http_post_start_ns", res.timeline_ns)
            self.assertIn("http_ack_ns", res.timeline_ns)
            self.assertIn("ws_terminal_ns", res.timeline_ns)
            self.assertEqual(len(priv_events), 1)
            self.assertEqual(priv_events[0][1], "order")
            self.assertEqual(priv_events[0][2]["cancel_reason"], "IOC_UNFILLED_PRICE_LIMIT")

            # Verify JsonlLogger.write_exec persists tx_hash, sc_order_id, cancel_reason, timeline_ns
            with tempfile.TemporaryDirectory() as tmp:
                jpath = Path(tmp) / "exec.jsonl"
                logger = JsonlLogger(jpath, session_id="sess-tx")
                logger.write_exec("entry_fill", "open-NVDA-1", res, signal_id="sig-NVDA-1")
                logger.close()
                rec = json.loads(jpath.read_text(encoding="utf-8").splitlines()[0])
                self.assertEqual(rec["tx_hash"], "0xtx999")
                self.assertEqual(rec["sc_order_id"], "sc-999")
                self.assertEqual(rec["cancel_reason"], "IOC_UNFILLED_PRICE_LIMIT")
                self.assertIn("ws_terminal_ns", rec["timeline_ns"])

        asyncio.run(_run())

    def test_full_l2_pre_post_books_and_request_timeline(self) -> None:
        async def _run():
            rx_s, ax_s = _specs(("MSTR",))
            rx = FakeVenue("risex", rx_s)
            ax = FakeVenue("arcus", ax_s)
            rx.scripted = [
                OrderExecutionResult(
                    "risex", "MSTR", "BUY", Decimal("1.0"), Decimal("58.47"),
                    Decimal("1.0"), Decimal("58.39"), Decimal("0.017"), "FILLED",
                    order_id="rx-1", tx_hash="0xrxhash", sc_order_id="sc-1",
                    timeline_ns={"place_enter_ns": 100, "http_ack_ns": 200},
                )
            ]
            t = [52_210 * 1_000_000_000]
            events: list[tuple[str, dict]] = []
            sink = SimpleNamespace(
                write=lambda ev, p: events.append((ev, p)),
                write_exec=lambda ev, tid, res, signal_id="": events.append((ev, {"tx_hash": res.tx_hash, "sc_order_id": res.sc_order_id})),
                session_id="sess-tl",
            )
            cfg = StrategyConfig(
                symbols=("MSTR",), notional_usd=60.0, dry_run=False,
                window_start_utc_sec=52_200, window_end_utc_sec=52_500,
                unfilled_sample_delays_ms=(),
            )
            eng = UsOpenLiveEngine(cfg, rx, ax, telemetry=sink, initial_anchors={"MSTR": 0.0}, clock_ns=lambda: t[0])
            ax.books["MSTR"] = BookTop(
                "arcus", "MSTR", 58.55, 5, 58.57, 5, t[0], mono_ts_ns=t[0], version=1,
                bids=((58.55, 5.0), (58.53, 8.0)), asks=((58.57, 5.0), (58.59, 8.0)),
            )
            rx.books["MSTR"] = BookTop(
                "risex", "MSTR", 58.35, 5, 58.37, 5, t[0], mono_ts_ns=t[0], version=1,
                bids=((58.35, 5.0), (58.33, 8.0)), asks=((58.37, 5.0), (58.39, 8.0)),
            )
            eng.on_book(rx.books["MSTR"])
            t[0] += 1_200_000_000
            ax.books["MSTR"] = BookTop(
                "arcus", "MSTR", 58.55, 5, 58.57, 5, t[0], mono_ts_ns=t[0], version=2,
                bids=((58.55, 5.0), (58.53, 8.0)), asks=((58.57, 5.0), (58.59, 8.0)),
            )
            rx.books["MSTR"] = BookTop(
                "risex", "MSTR", 58.35, 5, 58.37, 5, t[0], mono_ts_ns=t[0], version=2,
                bids=((58.35, 5.0), (58.33, 8.0)), asks=((58.37, 5.0), (58.39, 8.0)),
            )
            eng.on_book(rx.books["MSTR"])
            await eng.wait_pending_tasks()

            tl_evs = [p for ev, p in events if ev == "order_timeline"]
            self.assertEqual(len(tl_evs), 1)
            tl = tl_evs[0]
            self.assertEqual(tl["rx_tx_hash"], "0xrxhash")
            self.assertEqual(tl["rx_sc_order_id"], "sc-1")
            self.assertEqual(len(tl["pre_submit_books"]["risex"]["asks"]), 2)
            self.assertEqual(len(tl["post_result_books"]["arcus"]["bids"]), 2)
            for key in ("signal_detected", "task_started", "recheck_done", "rx_submit_start", "ax_submit_start", "both_legs_done"):
                self.assertIn(key, tl["timeline"])
            self.assertEqual(tl["rx_timeline_ns"]["http_ack_ns"], 200)

        asyncio.run(_run())

    def test_cross_trading_day_resets_session_trades(self) -> None:
        async def _run():
            rx_s, ax_s = _specs(("NVDA",))
            rx = FakeVenue("risex", rx_s)
            ax = FakeVenue("arcus", ax_s)
            day1_base = 20_000 * 86_400 + 52_210
            t = [day1_base * 1_000_000_000]
            events: list[tuple[str, dict]] = []
            sink = SimpleNamespace(
                write=lambda ev, p: events.append((ev, p)),
                write_exec=lambda ev, tid, res, signal_id="": None,
                session_id="sess-day",
            )
            cfg = StrategyConfig(
                symbols=("NVDA",), notional_usd=60.0, max_trades_per_session=1, dry_run=False,
                window_start_utc_sec=52_200, window_end_utc_sec=52_500,
                unfilled_sample_delays_ms=(),
            )
            eng = UsOpenLiveEngine(cfg, rx, ax, telemetry=sink, initial_anchors={"NVDA": 0.0}, clock_ns=lambda: t[0])

            # Day 1: execute 1 trade and close it -> session_trades == 1 (cap reached)
            ax.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, t[0], mono_ts_ns=t[0], version=1)
            rx.books["NVDA"] = BookTop("risex", "NVDA", 100.39, 10, 100.41, 10, t[0], mono_ts_ns=t[0], version=1)
            eng.on_book(rx.books["NVDA"])
            t[0] += 1_200_000_000
            ax.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, t[0], mono_ts_ns=t[0], version=2)
            rx.books["NVDA"] = BookTop("risex", "NVDA", 100.39, 10, 100.41, 10, t[0], mono_ts_ns=t[0], version=2)
            eng.on_book(rx.books["NVDA"])
            await eng.wait_pending_tasks()
            self.assertEqual(eng.session_trades, 1)
            await eng.close_all_open("day1_done")
            self.assertEqual(eng._state["NVDA"].status, "FLAT")

            # Advance to Day 2 (+86400s): session_trades must reset to 0 and allow trading again!
            t[0] = (day1_base + 86_400) * 1_000_000_000
            eng.check_timers()
            self.assertEqual(eng.session_trades, 0)
            roll_evs = [p for ev, p in events if ev == "session_day_rollover"]
            self.assertEqual(len(roll_evs), 1)
            self.assertEqual(roll_evs[0]["prev_session_trades"], 1)
            self.assertEqual(roll_evs[0]["new_session_trades"], 0)

            ax.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, t[0], mono_ts_ns=t[0], version=3)
            rx.books["NVDA"] = BookTop("risex", "NVDA", 100.39, 10, 100.41, 10, t[0], mono_ts_ns=t[0], version=3)
            eng.on_book(rx.books["NVDA"])
            t[0] += 1_200_000_000
            ax.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, t[0], mono_ts_ns=t[0], version=4)
            rx.books["NVDA"] = BookTop("risex", "NVDA", 100.39, 10, 100.41, 10, t[0], mono_ts_ns=t[0], version=4)
            eng.on_book(rx.books["NVDA"])
            await eng.wait_pending_tasks()
            self.assertEqual(eng.session_trades, 1)
            self.assertEqual(eng._state["NVDA"].status, "OPEN")

        asyncio.run(_run())

    def test_et_trading_day_persistence_across_restart_and_et_midnight_rollover(self) -> None:
        import datetime as _dt
        import tempfile
        from pathlib import Path
        from strategy import us_eastern_trading_day

        async def _run():
            with tempfile.TemporaryDirectory() as tmp:
                count_file = Path(tmp) / "session_trades_et.json"
                # 2026-12-23 14:30:10 UTC = 2026-12-23 09:30:10 EST (ET trading day 2026-12-23)
                day1_open_s = int(_dt.datetime(2026, 12, 23, 14, 30, 10, tzinfo=_dt.timezone.utc).timestamp())
                self.assertEqual(us_eastern_trading_day(day1_open_s), "2026-12-23")
                # 2026-12-24 04:59:59 UTC = 2026-12-23 23:59:59 EST (still ET day 2026-12-23!)
                before_et_mid_s = int(_dt.datetime(2026, 12, 24, 4, 59, 59, tzinfo=_dt.timezone.utc).timestamp())
                self.assertEqual(us_eastern_trading_day(before_et_mid_s), "2026-12-23")
                # 2026-12-24 05:00:00 UTC = 2026-12-24 00:00:00 EST (new ET day 2026-12-24!)
                after_et_mid_s = int(_dt.datetime(2026, 12, 24, 5, 0, 0, tzinfo=_dt.timezone.utc).timestamp())
                self.assertEqual(us_eastern_trading_day(after_et_mid_s), "2026-12-24")

                rx_s, ax_s = _specs(("NVDA",))
                rx = FakeVenue("risex", rx_s)
                ax = FakeVenue("arcus", ax_s)
                t = [day1_open_s * 1_000_000_000]
                cfg = StrategyConfig(
                    symbols=("NVDA",), notional_usd=60.0, max_trades_per_session=1, dry_run=False,
                    window_start_utc_sec=52_200, window_end_utc_sec=52_500,
                    unfilled_sample_delays_ms=(),
                )
                eng1 = UsOpenLiveEngine(
                    cfg, rx, ax, initial_anchors={"NVDA": 0.0},
                    clock_ns=lambda: t[0], trade_count_path=count_file,
                )
                # Execute 1 trade -> hits cap (1/1) and persists to disk
                ax.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, t[0], mono_ts_ns=t[0], version=1)
                rx.books["NVDA"] = BookTop("risex", "NVDA", 100.39, 10, 100.41, 10, t[0], mono_ts_ns=t[0], version=1)
                eng1.on_book(rx.books["NVDA"])
                t[0] += 1_200_000_000
                ax.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, t[0], mono_ts_ns=t[0], version=2)
                rx.books["NVDA"] = BookTop("risex", "NVDA", 100.39, 10, 100.41, 10, t[0], mono_ts_ns=t[0], version=2)
                eng1.on_book(rx.books["NVDA"])
                await eng1.wait_pending_tasks()
                self.assertEqual(eng1.session_trades, 1)
                await eng1.close_all_open("done")

                # Same-ET-day restart (even after UTC midnight at 04:59:59 UTC): must restore 1/1 and block!
                t[0] = (day1_open_s + 10) * 1_000_000_000
                rx2, ax2 = FakeVenue("risex", rx_s), FakeVenue("arcus", ax_s)
                eng2 = UsOpenLiveEngine(
                    cfg, rx2, ax2, initial_anchors={"NVDA": 0.0},
                    clock_ns=lambda: t[0], trade_count_path=count_file,
                )
                self.assertEqual(eng2.session_trades, 1)
                ax2.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, t[0], mono_ts_ns=t[0], version=1)
                rx2.books["NVDA"] = BookTop("risex", "NVDA", 100.39, 10, 100.41, 10, t[0], mono_ts_ns=t[0], version=1)
                eng2.on_book(rx2.books["NVDA"])
                t[0] += 1_200_000_000
                ax2.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, t[0], mono_ts_ns=t[0], version=2)
                rx2.books["NVDA"] = BookTop("risex", "NVDA", 100.39, 10, 100.41, 10, t[0], mono_ts_ns=t[0], version=2)
                eng2.on_book(rx2.books["NVDA"])
                await eng2.wait_pending_tasks()
                self.assertEqual(eng2._state["NVDA"].status, "FLAT", "same-ET-day restart must still enforce trade_cap")

                # Verify crossing UTC midnight (2026-12-24 04:59:59 UTC) does NOT reset ET day yet
                t[0] = before_et_mid_s * 1_000_000_000
                eng2.check_timers()
                self.assertEqual(eng2.session_trades, 1)

                # Restart on next ET trading day (2026-12-24 14:30:10 UTC): must reset to 0 and allow trade
                day2_open_s = int(_dt.datetime(2026, 12, 24, 14, 30, 10, tzinfo=_dt.timezone.utc).timestamp())
                t[0] = day2_open_s * 1_000_000_000
                rx3, ax3 = FakeVenue("risex", rx_s), FakeVenue("arcus", ax_s)
                eng3 = UsOpenLiveEngine(
                    cfg, rx3, ax3, initial_anchors={"NVDA": 0.0},
                    clock_ns=lambda: t[0], trade_count_path=count_file,
                )
                self.assertEqual(eng3.session_trades, 0)
                ax3.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, t[0], mono_ts_ns=t[0], version=1)
                rx3.books["NVDA"] = BookTop("risex", "NVDA", 100.39, 10, 100.41, 10, t[0], mono_ts_ns=t[0], version=1)
                eng3.on_book(rx3.books["NVDA"])
                t[0] += 1_200_000_000
                ax3.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, t[0], mono_ts_ns=t[0], version=2)
                rx3.books["NVDA"] = BookTop("risex", "NVDA", 100.39, 10, 100.41, 10, t[0], mono_ts_ns=t[0], version=2)
                eng3.on_book(rx3.books["NVDA"])
                await eng3.wait_pending_tasks()
                self.assertEqual(eng3.session_trades, 1)
                self.assertEqual(eng3._state["NVDA"].status, "OPEN")

        asyncio.run(_run())

    def test_probe_ioc_dry_run_and_live_auto_flatten(self) -> None:
        from probe_ioc import probe_venue_ioc

        async def _run():
            rx_s, _ = _specs(("NVDA",))
            rx = FakeVenue("risex", rx_s)
            rx.books["NVDA"] = BookTop(
                "risex", "NVDA", 99.99, 10, 100.01, 10, 1_000_000,
                bids=((99.99, 10.0), (99.95, 20.0)), asks=((100.01, 10.0), (100.05, 20.0)),
            )

            # Dry-run sends 0 orders and reports full L2 book & depth
            rep_dry = await probe_venue_ioc(rx, "risex", "NVDA", "BUY", 15.0, 15.0, dry_run=True, post_sample_delays_ms=())
            self.assertEqual(rep_dry["result"]["status"], "DRY_RUN")
            self.assertTrue(rep_dry["depth_sufficient"])
            self.assertEqual(len(rep_dry["pre_book"]["asks"]), 2)
            self.assertEqual(len(rx.orders), 0)

            # Live with auto_flatten: submits entry IOC + reduce-only flatten IOC
            rep_live = await probe_venue_ioc(
                rx, "risex", "NVDA", "BUY", 15.0, 15.0,
                dry_run=False, auto_flatten=True, post_sample_delays_ms=(),
            )
            self.assertEqual(rep_live["result"]["status"], "FILLED")
            self.assertIsNotNone(rep_live["flatten_result"])
            self.assertEqual(rep_live["flatten_result"]["status"], "FILLED")
            self.assertEqual(len(rx.orders), 2)
            self.assertFalse(rx.orders[0]["reduce_only"])
            self.assertTrue(rx.orders[1]["reduce_only"])
            self.assertEqual(rx.orders[1]["side"], "SELL")

        asyncio.run(_run())

    def test_risex_and_arcus_empty_book_disconnect_and_zero_price_qty_events(self) -> None:
        rx_s, ax_s = _specs(("NVDA",))

        # 1. BookTop.valid strictly rejects zero/negative/NaN price OR quantity
        self.assertTrue(BookTop("risex", "NVDA", 100.0, 1.0, 100.1, 1.0, 1).valid)
        self.assertFalse(BookTop("risex", "NVDA", 100.0, 0.0, 100.1, 1.0, 1).valid)
        self.assertFalse(BookTop("risex", "NVDA", 100.0, 1.0, 100.1, 0.0, 1).valid)
        self.assertFalse(BookTop("risex", "NVDA", 0.0, 1.0, 100.1, 1.0, 1).valid)
        self.assertFalse(BookTop("risex", "NVDA", 100.0, float("nan"), 100.1, 1.0, 1).valid)
        self.assertFalse(BookTop("risex", "NVDA", 100.2, 1.0, 100.1, 1.0, 1).valid)

        # 2. RISEx: snapshot -> zero-qty wipe (empty side) -> zero/NaN/malformed levels -> disconnect
        rx_inval: list[tuple[str, str | None, str]] = []
        rx = RiseXExecClient(rx_s, on_book_invalidated=lambda v, s, r: rx_inval.append((v, s, r)))
        rx.connected.set()
        mid = rx_s["NVDA"].market_id

        rx._handle_ws_msg({
            "channel": "orderbook", "type": "snapshot", "market_id": mid,
            "data": {"sequence": 1, "bids": [{"price": "100.0", "quantity": "5"}], "asks": [{"price": "100.1", "quantity": "5"}]},
        }, recv_ns=1_000, recv_mono_ns=1_000)
        self.assertTrue(rx.is_book_healthy("NVDA"))

        # Delta wipes out only bid level -> empty_side invalidation
        rx._handle_ws_msg({
            "channel": "orderbook", "type": "delta", "market_id": mid,
            "data": {"sequence": 2, "bids": [{"price": "100.0", "quantity": "0"}], "asks": []},
        }, recv_ns=2_000, recv_mono_ns=2_000)
        self.assertFalse(rx.is_book_healthy("NVDA"))
        self.assertEqual(rx_inval[-1], ("risex", "NVDA", "empty_side"))

        # Snapshot with zero price / zero quantity / NaN / malformed must NOT crash & must invalidate
        rx._handle_ws_msg({
            "channel": "orderbook", "type": "snapshot", "market_id": mid,
            "data": {
                "sequence": 3,
                "bids": [{"price": "0", "quantity": "5"}, {"price": "nan", "quantity": "1"}, {"price": "bad", "quantity": "1"}],
                "asks": [{"price": "100.1", "quantity": "0"}],
            },
        }, recv_ns=3_000, recv_mono_ns=3_000)
        self.assertFalse(rx.is_book_healthy("NVDA"))
        self.assertEqual(rx_inval[-1], ("risex", "NVDA", "zero_or_invalid_level"))

        # Recover via clean snapshot then disconnect
        rx._handle_ws_msg({
            "channel": "orderbook", "type": "snapshot", "market_id": mid,
            "data": {"sequence": 4, "bids": [{"price": "100.0", "quantity": "5"}], "asks": [{"price": "100.1", "quantity": "5"}]},
        }, recv_ns=4_000, recv_mono_ns=4_000)
        self.assertTrue(rx.is_book_healthy("NVDA"))
        rx.connected.clear()
        rx._invalidate_all("ws_disconnected")
        self.assertFalse(rx.is_book_healthy("NVDA"))
        self.assertEqual(rx_inval[-1], ("risex", None, "ws_disconnected"))

        # 3. Arcus: empty book, zero-price/qty/NaN/malformed, filtered zero level, and disconnect
        ax_inval: list[tuple[str, str | None, str]] = []
        ax = ArcusClient(ax_s, on_book_invalidated=lambda v, s, r: ax_inval.append((v, s, r)))
        ax.connected.set()
        disp = ax_s["NVDA"].display_name

        # Empty asks -> empty_side
        ax._handle_msg({
            "type": "subscribed", "channel": "l2Orderbook", "id": disp,
            "contents": {"bids": [["100.0", "5"]], "asks": []},
        }, recv_ns=1_000, recv_mono_ns=1_000)
        self.assertFalse(ax.is_book_healthy("NVDA"))
        self.assertEqual(ax_inval[-1], ("arcus", "NVDA", "empty_side"))

        # Zero qty / zero price / malformed / NaN -> must NOT crash & must invalidate
        ax._handle_msg({
            "type": "channel_data", "channel": "l2Orderbook", "id": disp,
            "contents": {
                "bids": [["100.0", "0"], ["0", "5"], ["bad"], ["nan", "2"]],
                "asks": [["100.1", "5"]],
            },
        }, recv_ns=2_000, recv_mono_ns=2_000)
        self.assertFalse(ax.is_book_healthy("NVDA"))
        self.assertEqual(ax_inval[-1], ("arcus", "NVDA", "zero_or_invalid_level"))

        # Mixed zero-qty top + valid second level -> filters invalid level and installs clean BBO
        ax._handle_msg({
            "type": "channel_data", "channel": "l2Orderbook", "id": disp,
            "contents": {
                "bids": [["100.0", "0"], ["99.9", "5"]],
                "asks": [["100.1", "4"]],
            },
        }, recv_ns=3_000, recv_mono_ns=3_000)
        self.assertTrue(ax.is_book_healthy("NVDA"))
        self.assertAlmostEqual(ax.books["NVDA"].bid, 99.9)
        self.assertAlmostEqual(ax.books["NVDA"].bid_sz, 5.0)

        # Disconnect clears book & emits ws_disconnected
        ax.connected.clear()
        ax._invalidate_all("ws_disconnected")
        self.assertFalse(ax.is_book_healthy("NVDA"))
        self.assertEqual(ax_inval[-1], ("arcus", None, "ws_disconnected"))

    def test_book_invalidated_log_rate_limiting_preserves_persistence_reset(self) -> None:
        rx_s, ax_s = _specs(("NVDA",))
        rx, ax = FakeVenue("risex", rx_s), FakeVenue("arcus", ax_s)
        t = [100_000_000_000]
        events: list[tuple[str, dict]] = []
        sink = SimpleNamespace(write=lambda ev, row: events.append((ev, row)), session_id="s-rl")
        cfg = StrategyConfig(symbols=("NVDA",), book_invalidated_log_interval_s=5.0)
        eng = UsOpenLiveEngine(cfg, rx, ax, telemetry=sink, clock_ns=lambda: t[0])

        # 10 rapid identical invalidations within 0.9s -> only 1 telemetry event emitted, persistence reset every time
        for i in range(10):
            eng._state["NVDA"].persist_count = 3
            eng.invalidate_book("arcus", "NVDA", "empty_side")
            self.assertEqual(eng._state["NVDA"].persist_count, 0)
            t[0] += 100_000_000  # +100ms

        inv_evs = [p for ev, p in events if ev == "book_invalidated"]
        self.assertEqual(len(inv_evs), 1)
        self.assertEqual(inv_evs[0]["reason"], "empty_side")
        self.assertNotIn("suppressed_count", inv_evs[0])

        # Different reason emits immediately without waiting for empty_side window
        eng.invalidate_book("arcus", None, "ws_disconnected")
        inv_evs = [p for ev, p in events if ev == "book_invalidated"]
        self.assertEqual(len(inv_evs), 2)
        self.assertEqual(inv_evs[1]["reason"], "ws_disconnected")

        # After 5s window elapses, next empty_side emits with suppressed_count == 9
        t[0] += 5_000_000_000
        eng.invalidate_book("arcus", "NVDA", "empty_side")
        inv_evs = [p for ev, p in events if ev == "book_invalidated"]
        self.assertEqual(len(inv_evs), 3)
        self.assertEqual(inv_evs[2]["reason"], "empty_side")
        self.assertEqual(inv_evs[2]["suppressed_count"], 9)

    def test_risex_mixed_bad_delta_invalidates_atomically_without_refreshing_stale_book(self) -> None:
        rx_s, _ = _specs(("NVDA",))
        rx_inval: list[tuple[str, str | None, str]] = []
        book_callbacks: list[BookTop] = []
        rx = RiseXExecClient(
            rx_s,
            on_book=lambda bt: book_callbacks.append(bt),
            on_book_invalidated=lambda v, s, r: rx_inval.append((v, s, r)),
        )
        rx.connected.set()
        mid = rx_s["NVDA"].market_id

        # 1. Clean initial snapshot
        rx._handle_ws_msg({
            "channel": "orderbook", "type": "snapshot", "market_id": mid,
            "data": {
                "sequence": 10,
                "bids": [{"price": "100.0", "quantity": "5"}],
                "asks": [{"price": "100.1", "quantity": "5"}],
            },
        }, recv_ns=1_000, recv_mono_ns=1_000)
        self.assertTrue(rx.is_book_healthy("NVDA"))
        self.assertEqual(len(book_callbacks), 1)

        # 2. Delta with ONE bad bid (non-numeric qty) + ONE valid ask:
        #    MUST discard the entire frame, NOT refresh timestamp / publish callback, and invalidate symbol!
        rx._handle_ws_msg({
            "channel": "orderbook", "type": "delta", "market_id": mid,
            "data": {
                "sequence": 11,
                "bids": [{"price": "100.0", "quantity": "bad"}],
                "asks": [{"price": "100.2", "quantity": "8"}],
            },
        }, recv_ns=2_000, recv_mono_ns=2_000)
        self.assertFalse(rx.is_book_healthy("NVDA"))
        self.assertNotIn("NVDA", rx.books)
        self.assertEqual(len(book_callbacks), 1, "bad delta must never publish refreshed book")
        self.assertEqual(rx_inval[-1], ("risex", "NVDA", "zero_or_invalid_level"))

        # 3. Follow-up delta while waiting_snapshot must be ignored until a clean snapshot arrives
        rx._handle_ws_msg({
            "channel": "orderbook", "type": "delta", "market_id": mid,
            "data": {
                "sequence": 12,
                "bids": [{"price": "100.05", "quantity": "5"}],
                "asks": [],
            },
        }, recv_ns=3_000, recv_mono_ns=3_000)
        self.assertFalse(rx.is_book_healthy("NVDA"))
        self.assertEqual(len(book_callbacks), 1)

        # 4. Missing field (`quantity` omitted) or non-dict entry in snapshot also invalidates cleanly
        rx._handle_ws_msg({
            "channel": "orderbook", "type": "snapshot", "market_id": mid,
            "data": {
                "sequence": 13,
                "bids": [{"price": "100.0"}],
                "asks": [{"price": "100.1", "quantity": "5"}],
            },
        }, recv_ns=4_000, recv_mono_ns=4_000)
        self.assertFalse(rx.is_book_healthy("NVDA"))
        self.assertEqual(rx_inval[-1], ("risex", "NVDA", "zero_or_invalid_level"))

        # 5. Clean snapshot recovers book
        rx._handle_ws_msg({
            "channel": "orderbook", "type": "snapshot", "market_id": mid,
            "data": {
                "sequence": 14,
                "bids": [{"price": "100.0", "quantity": "4"}],
                "asks": [{"price": "100.1", "quantity": "6"}],
            },
        }, recv_ns=5_000, recv_mono_ns=5_000)
        self.assertTrue(rx.is_book_healthy("NVDA"))
        self.assertEqual(len(book_callbacks), 2)
        self.assertEqual(rx.books["NVDA"].local_ts_ns, 5_000)

    def test_risex_missing_sequence_delta_on_sequenced_book_invalidates(self) -> None:
        rx_s, _ = _specs(("NVDA",))
        rx_inval: list[tuple[str, str | None, str]] = []
        book_callbacks: list[BookTop] = []
        rx = RiseXExecClient(
            rx_s,
            on_book=lambda bt: book_callbacks.append(bt),
            on_book_invalidated=lambda v, s, r: rx_inval.append((v, s, r)),
        )
        rx.connected.set()
        mid = rx_s["NVDA"].market_id

        # 1. Sequenced snapshot establishes sequence tracking
        rx._handle_ws_msg({
            "channel": "orderbook", "type": "snapshot", "market_id": mid,
            "data": {
                "sequence": 10,
                "bids": [{"price": "100.0", "quantity": "5"}],
                "asks": [{"price": "100.1", "quantity": "5"}],
            },
        }, recv_ns=1_000, recv_mono_ns=1_000)
        self.assertTrue(rx.is_book_healthy("NVDA"))
        self.assertEqual(len(book_callbacks), 1)

        # 2. Valid contiguous delta seq=11 updates book
        rx._handle_ws_msg({
            "channel": "orderbook", "type": "delta", "market_id": mid,
            "data": {
                "sequence": 11,
                "bids": [{"price": "100.02", "quantity": "6"}],
                "asks": [],
            },
        }, recv_ns=2_000, recv_mono_ns=2_000)
        self.assertTrue(rx.is_book_healthy("NVDA"))
        self.assertEqual(len(book_callbacks), 2)

        # 3. Delta missing sequence on a sequenced book MUST invalidate instead of mutating silently
        rx._handle_ws_msg({
            "channel": "orderbook", "type": "delta", "market_id": mid,
            "data": {
                "bids": [{"price": "105.0", "quantity": "10"}],
                "asks": [],
            },
        }, recv_ns=3_000, recv_mono_ns=3_000)
        self.assertFalse(rx.is_book_healthy("NVDA"))
        self.assertNotIn("NVDA", rx.books)
        self.assertEqual(rx_inval[-1], ("risex", "NVDA", "missing_sequence"))
        self.assertEqual(len(book_callbacks), 2)

        # 4. Subsequent sequenced snapshot cleanly restores book
        rx._handle_ws_msg({
            "channel": "orderbook", "type": "snapshot", "market_id": mid,
            "data": {
                "sequence": 20,
                "bids": [{"price": "100.0", "quantity": "4"}],
                "asks": [{"price": "100.1", "quantity": "4"}],
            },
        }, recv_ns=4_000, recv_mono_ns=4_000)
        self.assertTrue(rx.is_book_healthy("NVDA"))
        self.assertEqual(len(book_callbacks), 3)


if __name__ == "__main__":
    unittest.main()
