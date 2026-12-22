"""Unit & regression tests covering all audit findings for risex-arcus-open (#1-#7, #13-#16)."""
import asyncio
import datetime
import sys
import unittest
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from arcus_client import ArcusClient, ArcusCredentials, resolve_arcus_urls
from common import (
    BookTop,
    DEFAULT_SYMBOLS,
    MarketSpec,
    OrderExecutionResult,
    compute_common_qty,
    compute_ioc_limit_price,
    compute_slippage_bps,
)
from risex_client import RiseXExecClient
from strategy import StrategyConfig, UsOpenLiveEngine, us_open_window_utc_secs


class FakeVenue:
    def __init__(self, name: str, specs: dict[str, MarketSpec], fill_ratio: Decimal = Decimal("1")) -> None:
        self.name = name
        self.specs = specs
        self.books: dict[str, BookTop] = {}
        self.fill_ratio = fill_ratio
        self.orders: list[dict] = []
        self.scripted: list[OrderExecutionResult | Exception] = []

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
        from unittest.mock import AsyncMock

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
            rx._sdk.place_order.assert_awaited_once()
            rx._sdk.get_nonce_state = AsyncMock(side_effect=asyncio.TimeoutError)
            result = await rx.place_order(*args)
            self.assertEqual(result.status, "REJECTED")
            self.assertIn("not_submitted", result.error)
            rx._sdk.place_order.assert_awaited_once()

        asyncio.run(run())

    def test_shared_permit_slots_and_nonce_revert(self):
        from risex.exceptions import RiseXAPIError
        from unittest.mock import AsyncMock

        async def run():
            symbols = ("CRCL", "MU", "MSTR")
            rs, ars = _specs(symbols)
            rx = RiseXExecClient(rs)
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
            for error, expected in [
                (RiseXAPIError(msg, 400, "/v1/orders/place"), "FLAT"),
                (RiseXAPIError(msg, 500, "/v1/orders/place"), "RECONCILE_REQUIRED"),
                (RiseXAPIError("other", 400, "/v1/orders/place"), "RECONCILE_REQUIRED"),
                (asyncio.TimeoutError(), "RECONCILE_REQUIRED"),
            ]:
                rx._sdk.place_order = AsyncMock(side_effect=error)
                ax = FakeVenue("arcus", ars)
                eng = UsOpenLiveEngine(StrategyConfig(symbols=symbols, dry_run=False), rx, ax)
                st = eng._state["MSTR"]
                st.status = "ENTERING"
                book = BookTop("arcus", "MSTR", 99.99, 1, 100.01, 1, 1)
                await eng._enter_pair("MSTR", st, 1, 0, -40, book, book)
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
        sink = SimpleNamespace(write=lambda event, row: events.append((event, row)))
        eng = UsOpenLiveEngine(cfg, rx, ax, sink, {"NVDA": 0.0}, lambda: t[0])

        def tick(mid, spread=0.02):
            rx.books["NVDA"] = BookTop("risex", "NVDA", mid-spread/2, 1, mid+spread/2, 1, t[0])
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
        self.assertEqual(compute_ioc_limit_price("SELL", 9.99, 15.0, Decimal("0.05")), Decimal("9.99").quantize(Decimal("0.01")) if False else Decimal("10") if False else Decimal("0"))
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
            # 1st order (entry SELL) fills 0.6; next 2 unwind attempts return UNFILLED 0
            rx.scripted = [
                OrderExecutionResult("risex", "NVDA", "SELL", Decimal("0.6"), Decimal("100.39"), Decimal("0.6"), Decimal("100.39"), Decimal("0.018"), "FILLED"),
                OrderExecutionResult("risex", "NVDA", "BUY", Decimal("0.6"), Decimal("100.70"), Decimal("0"), Decimal("0"), Decimal("0"), "UNFILLED"),
                OrderExecutionResult("risex", "NVDA", "BUY", Decimal("0.6"), Decimal("100.85"), Decimal("0"), Decimal("0"), Decimal("0"), "UNFILLED"),
            ]
            t = [52_210 * 1_000_000_000]
            cfg = StrategyConfig(
                symbols=("NVDA",), notional_usd=60.0, dry_run=False,
                window_start_utc_sec=52_200, window_end_utc_sec=52_500,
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
            )
            eng = UsOpenLiveEngine(cfg, rx, ax, initial_anchors={"NVDA": 0.0}, clock_ns=lambda: t[0])
            # Entry fills both legs @ 100.39 / 100.01
            rx.scripted = [
                OrderExecutionResult("risex", "NVDA", "SELL", Decimal("0.6"), Decimal("100.24"), Decimal("0.6"), Decimal("100.39"), Decimal("0.018"), "FILLED"),
                # 1st exit BUY fails (0 filled), retry fills 0.6 @ 101.50 with fee 0.02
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

            # Revert -> exit triggers retry on RISEx
            t[0] += 5_000_000_000
            ax.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, t[0])
            rx.books["NVDA"] = BookTop("risex", "NVDA", 99.99, 10, 100.01, 10, t[0])
            eng.on_book(rx.books["NVDA"])
            await eng.wait_pending_tasks()

            self.assertEqual(eng._state["NVDA"].status, "FLAT")
            self.assertEqual(len(eng.closed_trades), 1)
            # Expected gross = 0.6*(100.39-101.50) + 0.6*(99.99-100.01) = -0.666 - 0.012 = -0.678
            self.assertAlmostEqual(eng.closed_trades[0]["gross_usd"], -0.678, places=3)
            # Expected fees = 0.018 + 0.0135 + 0.02 + 0.0135 = 0.065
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
                    return SimpleNamespace(size=Decimal("0.6"), side=1)  # short 0.6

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
            # Pre-pos is 0, post-pos becomes -0.6 -> first poll returns 0.2, second returns 0.2+0.4=0.6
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

            # Case A: CANCELED arrives BEFORE userFills 0.3 -> must still capture PARTIAL 0.3
            async def _fake_send_a(env):
                req_id = env["id"]
                cid = env["request"]["payload"]["clientId"]
                async def _feed():
                    client._handle_msg({"id": req_id, "status": 200})
                    await asyncio.sleep(0.01)
                    client._handle_msg({
                        "type": "channel_data", "channel": "orders",
                        "contents": {"clientId": cid, "orderId": "9", "status": "CANCELED", "originalSize": "0.6", "remainingSize": "0.3"},
                    })
                    await asyncio.sleep(0.02)
                    client._handle_msg({
                        "type": "channel_data", "channel": "userFills",
                        "contents": {"fills": [{"tradeId": "t1", "clientId": cid, "size": "0.3", "price": "100.01", "fee": "0.01", "remainingSize": "0.3"}]},
                    })
                asyncio.create_task(_feed())

            client._send_json = _fake_send_a
            res_a = await client.place_order("NVDA", "BUY", Decimal("100.10"), Decimal("0.6"), tif="IOC")
            self.assertEqual(res_a.status, "PARTIAL")
            self.assertEqual(res_a.filled_qty, Decimal("0.3"))

            # Case C: fill arrives in re-subscribe snapshot -> must still attribute FILLED 0.6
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

    def test_p1_1_single_leg_stale_resets_persist_and_mstr_mu_recheck_and_partial_diff(self) -> None:
        """覆盖 REQUIREMENTS_20261221 验收：单边刷新不放行、MSTR 复核跳过、MU 直接价差、准备失败名额仅释一次、1.0/0.6 仅平 0.4。"""
        async def _run() -> None:
            rx_specs, ax_specs = _specs()
            rx = FakeVenue("risex", rx_specs)
            ax = FakeVenue("arcus", ax_specs)
            now = [14 * 3600 * 10**9 + 31 * 60 * 10**9]
            cfg = StrategyConfig(
                symbols=("NVDA",),
                notional_usd=60.0,
                entry_dev_bps=25.0,
                net_edge_min_bps=20.0,
                persist_min_s=1.0,
                persist_min_ticks=2,
                entry_max_book_age_s=0.3,
                max_book_age_s=5.0,
                window_start_utc_sec=14 * 3600 + 30 * 60,
                window_end_utc_sec=14 * 3600 + 35 * 60,
                dry_run=False,
            )
            eng = UsOpenLiveEngine(cfg, rx, ax, initial_anchors={"NVDA": 0.0}, clock_ns=lambda: now[0])

            # 1) 仅一边更新、另一边停在旧时间戳/超龄 -> 零提交且持续计时归零
            rx.books["NVDA"] = BookTop("risex", "NVDA", 100.00, 10.0, 100.02, 10.0, now[0], mono_ts_ns=now[0], book_version=1)
            ax.books["NVDA"] = BookTop("arcus", "NVDA", 100.40, 10.0, 100.42, 10.0, now[0], mono_ts_ns=now[0], book_version=1)
            eng.on_book(rx.books["NVDA"])
            now[0] += int(1.2e9)
            ax.books["NVDA"] = BookTop("arcus", "NVDA", 100.40, 10.0, 100.42, 10.0, now[0], mono_ts_ns=now[0], book_version=2)
            eng.on_book(ax.books["NVDA"])
            await eng.wait_pending_tasks()
            self.assertEqual(len(rx.orders), 0)
            self.assertEqual(len(ax.orders), 0)
            self.assertEqual(eng._state["NVDA"].persist_count, 0)

            # 2) MSTR 复核时卖一升至 58.54（偏离消失），双腿跳过且名额仅释放一次
            rx_m = MarketSpec("risex", "MSTR", 2, "MSTR", Decimal("0.01"), Decimal("0.001"), Decimal("0.001"))
            ax_m = MarketSpec("arcus", "MSTR", 2, "MSTR", Decimal("0.01"), Decimal("0.001"), Decimal("0.001"))
            rx2, ax2 = FakeVenue("risex", {"MSTR": rx_m}), FakeVenue("arcus", {"MSTR": ax_m})
            cfg2 = StrategyConfig(
                symbols=("MSTR",),
                notional_usd=60.0,
                entry_dev_bps=25.0,
                net_edge_min_bps=20.0,
                persist_min_s=1.0,
                persist_min_ticks=2,
                window_start_utc_sec=14 * 3600 + 30 * 60,
                window_end_utc_sec=14 * 3600 + 35 * 60,
                dry_run=False,
            )
            eng2 = UsOpenLiveEngine(cfg2, rx2, ax2, initial_anchors={"MSTR": 0.0}, clock_ns=lambda: now[0])

            async def _move_ask_during_prepare(_sym: str) -> None:
                rx2.books["MSTR"] = BookTop("risex", "MSTR", 58.52, 10.0, 58.54, 10.0, now[0], book_version=3)

            rx2.prepare_entry = _move_ask_during_prepare
            rx2.books["MSTR"] = BookTop("risex", "MSTR", 58.37, 10.0, 58.39, 10.0, now[0], book_version=1)
            ax2.books["MSTR"] = BookTop("arcus", "MSTR", 58.55, 10.0, 58.57, 10.0, now[0], book_version=1)
            eng2.on_book(rx2.books["MSTR"])
            now[0] += int(1.1e9)
            rx2.books["MSTR"] = BookTop("risex", "MSTR", 58.37, 10.0, 58.39, 10.0, now[0], book_version=2)
            ax2.books["MSTR"] = BookTop("arcus", "MSTR", 58.55, 10.0, 58.57, 10.0, now[0], book_version=2)
            eng2.on_book(ax2.books["MSTR"])
            await eng2.wait_pending_tasks()
            self.assertEqual(len(rx2.orders), 0)
            self.assertEqual(len(ax2.orders), 0)
            self.assertEqual(eng2.session_trades, 0)
            self.assertEqual(eng2._state["MSTR"].status, "FLAT")

            # 3) 准备失败时双腿零提交且名额只释放一次
            async def _fail_prepare(_sym: str) -> None:
                raise RuntimeError("nonce_query_timeout")

            rx2.prepare_entry = _fail_prepare
            rx2.books["MSTR"] = BookTop("risex", "MSTR", 58.37, 10.0, 58.39, 10.0, now[0], book_version=4)
            ax2.books["MSTR"] = BookTop("arcus", "MSTR", 58.55, 10.0, 58.57, 10.0, now[0], book_version=4)
            eng2.on_book(rx2.books["MSTR"])
            now[0] += int(1.1e9)
            rx2.books["MSTR"] = BookTop("risex", "MSTR", 58.37, 10.0, 58.39, 10.0, now[0], book_version=5)
            ax2.books["MSTR"] = BookTop("arcus", "MSTR", 58.55, 10.0, 58.57, 10.0, now[0], book_version=5)
            eng2.on_book(ax2.books["MSTR"])
            await eng2.wait_pending_tasks()
            self.assertEqual(len(rx2.orders), 0)
            self.assertEqual(eng2.session_trades, 0)

            # 4) 不对称部分成交：一腿成交 1.0、另一腿成交 0.6 -> 仅减仓 0.4 差额，保留已配对 0.6
            rx3, ax3 = FakeVenue("risex", rx_specs), FakeVenue("arcus", ax_specs)
            cfg3 = StrategyConfig(
                symbols=("NVDA",),
                notional_usd=100.0,
                entry_dev_bps=25.0,
                net_edge_min_bps=20.0,
                persist_min_s=1.0,
                persist_min_ticks=2,
                window_start_utc_sec=14 * 3600 + 30 * 60,
                window_end_utc_sec=14 * 3600 + 35 * 60,
                dry_run=False,
            )
            rx3.scripted.append(OrderExecutionResult("risex", "NVDA", "BUY", Decimal("1.0"), Decimal("100.1"), Decimal("1.0"), Decimal("100.02"), Decimal("0.03"), "FILLED"))
            ax3.scripted.append(OrderExecutionResult("arcus", "NVDA", "SELL", Decimal("1.0"), Decimal("100.3"), Decimal("0.6"), Decimal("100.40"), Decimal("0.0135"), "PARTIAL"))
            rx3.scripted.append(OrderExecutionResult("risex", "NVDA", "SELL", Decimal("0.4"), Decimal("99.9"), Decimal("0.4"), Decimal("100.00"), Decimal("0.012"), "FILLED"))
            eng3 = UsOpenLiveEngine(cfg3, rx3, ax3, initial_anchors={"NVDA": 0.0}, clock_ns=lambda: now[0])
            rx3.books["NVDA"] = BookTop("risex", "NVDA", 100.00, 10.0, 100.02, 10.0, now[0], book_version=1)
            ax3.books["NVDA"] = BookTop("arcus", "NVDA", 100.40, 10.0, 100.42, 10.0, now[0], book_version=1)
            eng3.on_book(rx3.books["NVDA"])
            now[0] += int(1.1e9)
            rx3.books["NVDA"] = BookTop("risex", "NVDA", 100.00, 10.0, 100.02, 10.0, now[0], book_version=2)
            ax3.books["NVDA"] = BookTop("arcus", "NVDA", 100.40, 10.0, 100.42, 10.0, now[0], book_version=2)
            eng3.on_book(ax3.books["NVDA"])
            await eng3.wait_pending_tasks()
            self.assertEqual(len(rx3.orders), 2)
            self.assertEqual(rx3.orders[1]["qty"], Decimal("0.4"))
            self.assertTrue(rx3.orders[1]["reduce_only"])
            self.assertEqual(eng3._state["NVDA"].status, "OPEN")
            self.assertEqual(eng3._state["NVDA"].rx_qty, Decimal("0.6"))
            self.assertEqual(eng3._state["NVDA"].ax_qty, Decimal("0.6"))

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main()
