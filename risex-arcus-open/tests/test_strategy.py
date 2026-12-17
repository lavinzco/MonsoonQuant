"""Unit tests for grid sizing, v2 signal gating, dual-leg entry/exit, and orphan-leg unwind."""
import asyncio
import sys
import unittest
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from common import (
    BookTop,
    MarketSpec,
    OrderExecutionResult,
    compute_common_qty,
    compute_ioc_limit_price,
    compute_slippage_bps,
)
from strategy import StrategyConfig, UsOpenLiveEngine


class FakeVenue:
    def __init__(self, name: str, specs: dict[str, MarketSpec], fill_ratio: Decimal = Decimal("1")) -> None:
        self.name = name
        self.specs = specs
        self.books: dict[str, BookTop] = {}
        self.fill_ratio = fill_ratio
        self.orders: list[dict] = []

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
        spec = self.specs[symbol]
        # Round filled_qty to step_size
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


def _specs() -> tuple[dict[str, MarketSpec], dict[str, MarketSpec]]:
    rx = {
        "NVDA": MarketSpec("risex", "NVDA", 36, "NVDA/USDC", Decimal("0.01"), Decimal("0.001"), Decimal("0.045")),
    }
    ax = {
        "NVDA": MarketSpec("arcus", "NVDA", 28, "NVDA-USD", Decimal("0.01"), Decimal("0.0000001"), Decimal("0.01"), Decimal("5")),
    }
    return rx, ax


class TestGridAndStrategy(unittest.TestCase):
    def test_common_qty_and_ioc_price(self) -> None:
        rx_s, ax_s = _specs()
        qty = compute_common_qty(60.0, 130.0, rx_s["NVDA"], ax_s["NVDA"])
        self.assertEqual(qty, Decimal("0.461"))
        buy_lim = compute_ioc_limit_price("BUY", 130.00, 15.0, Decimal("0.01"))
        sell_lim = compute_ioc_limit_price("SELL", 130.00, 15.0, Decimal("0.01"))
        self.assertEqual(buy_lim, Decimal("130.2"))
        self.assertEqual(sell_lim, Decimal("129.8"))
        self.assertAlmostEqual(compute_slippage_bps("BUY", 100.0, 100.1), 10.0, places=5)
        self.assertAlmostEqual(compute_slippage_bps("SELL", 100.0, 99.9), 10.0, places=5)

    def test_full_entry_and_reversion_exit(self) -> None:
        async def _run():
            rx_s, ax_s = _specs()
            rx = FakeVenue("risex", rx_s)
            ax = FakeVenue("arcus", ax_s)
            # Window: 14:30:00 UTC = 52200s
            t = [52_210 * 1_000_000_000]
            cfg = StrategyConfig(symbols=("NVDA",), notional_usd=60.0, dry_run=False)
            eng = UsOpenLiveEngine(
                cfg, rx, ax, initial_anchors={"NVDA": 13.0}, clock_ns=lambda: t[0]
            )

            # 1) Wide-spread spike should be BLOCKED by net_edge_min_bps (|dev|=35, rt_spd=20 -> net=15 < 20)
            ax.books["NVDA"] = BookTop("arcus", "NVDA", 99.95, 10, 100.05, 10, t[0])  # 10bp spread
            rx.books["NVDA"] = BookTop("risex", "NVDA", 100.43, 10, 100.53, 10, t[0])  # 10bp spread, mid=100.48 -> basis=48, dev=+35
            eng.on_book(rx.books["NVDA"])
            t[0] += 1_200_000_000
            ax.books["NVDA"] = BookTop("arcus", "NVDA", 99.95, 10, 100.05, 10, t[0])
            rx.books["NVDA"] = BookTop("risex", "NVDA", 100.43, 10, 100.53, 10, t[0])
            eng.on_book(rx.books["NVDA"])
            await eng.wait_pending_tasks()
            self.assertEqual(len(rx.orders), 0)

            # 2) Tight-spread spike (+37bp dev, 2bp+2bp=4bp spread -> net=33bp >= 20bp) persists >= 1s -> ENTER
            t[0] += 2_000_000_000
            ax.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, t[0])
            rx.books["NVDA"] = BookTop("risex", "NVDA", 100.49, 10, 100.51, 10, t[0])
            eng.on_book(rx.books["NVDA"])
            t[0] += 1_200_000_000
            ax.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, t[0])
            rx.books["NVDA"] = BookTop("risex", "NVDA", 100.49, 10, 100.51, 10, t[0])
            eng.on_book(rx.books["NVDA"])
            await eng.wait_pending_tasks()

            self.assertEqual(len(rx.orders), 1)
            self.assertEqual(len(ax.orders), 1)
            self.assertEqual(rx.orders[0]["side"], "SELL")
            self.assertEqual(ax.orders[0]["side"], "BUY")
            self.assertEqual(eng._state["NVDA"].status, "OPEN")

            # 3) Basis reverts to +15bp (dev = +2bp <= 6bp) -> EXIT
            t[0] += 5_000_000_000
            ax.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, t[0])
            rx.books["NVDA"] = BookTop("risex", "NVDA", 100.14, 10, 100.16, 10, t[0])
            eng.on_book(rx.books["NVDA"])
            await eng.wait_pending_tasks()

            self.assertEqual(eng._state["NVDA"].status, "FLAT")
            self.assertEqual(len(eng.closed_trades), 1)
            self.assertGreater(eng.closed_trades[0]["net_usd"], 0.0)
            self.assertTrue(rx.orders[1]["reduce_only"])
            self.assertTrue(ax.orders[1]["reduce_only"])

        asyncio.run(_run())

    def test_orphan_leg_immediate_unwind(self) -> None:
        async def _run():
            rx_s, ax_s = _specs()
            rx = FakeVenue("risex", rx_s, fill_ratio=Decimal("1"))
            ax = FakeVenue("arcus", ax_s, fill_ratio=Decimal("0"))  # Arcus fails to fill!
            t = [52_210 * 1_000_000_000]
            cfg = StrategyConfig(symbols=("NVDA",), notional_usd=60.0, dry_run=False)
            eng = UsOpenLiveEngine(
                cfg, rx, ax, initial_anchors={"NVDA": 13.0}, clock_ns=lambda: t[0]
            )

            ax.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, t[0])
            rx.books["NVDA"] = BookTop("risex", "NVDA", 100.49, 10, 100.51, 10, t[0])
            eng.on_book(rx.books["NVDA"])
            t[0] += 1_200_000_000
            ax.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, t[0])
            rx.books["NVDA"] = BookTop("risex", "NVDA", 100.49, 10, 100.51, 10, t[0])
            eng.on_book(rx.books["NVDA"])
            await eng.wait_pending_tasks()

            # RISEx filled SELL, Arcus unfilled -> must immediately BUY reduce_only on RISEx!
            self.assertEqual(len(rx.orders), 2)
            self.assertEqual(rx.orders[0]["side"], "SELL")
            self.assertEqual(rx.orders[1]["side"], "BUY")
            self.assertTrue(rx.orders[1]["reduce_only"])
            self.assertEqual(rx.orders[1]["qty"], rx.orders[0]["qty"])
            self.assertEqual(eng._state["NVDA"].status, "FLAT")

        asyncio.run(_run())

    def test_asymmetric_partial_fill_unwinds_excess_and_keeps_matched_open(self) -> None:
        async def _run():
            rx_s, ax_s = _specs()
            rx = FakeVenue("risex", rx_s, fill_ratio=Decimal("1"))
            ax = FakeVenue("arcus", ax_s, fill_ratio=Decimal("0.5"))  # Arcus fills 50%
            t = [52_210 * 1_000_000_000]
            cfg = StrategyConfig(symbols=("NVDA",), notional_usd=60.0, dry_run=False)
            eng = UsOpenLiveEngine(
                cfg, rx, ax, initial_anchors={"NVDA": 13.0}, clock_ns=lambda: t[0]
            )

            ax.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, t[0])
            rx.books["NVDA"] = BookTop("risex", "NVDA", 100.49, 10, 100.51, 10, t[0])
            eng.on_book(rx.books["NVDA"])
            t[0] += 1_200_000_000
            ax.books["NVDA"] = BookTop("arcus", "NVDA", 99.99, 10, 100.01, 10, t[0])
            rx.books["NVDA"] = BookTop("risex", "NVDA", 100.49, 10, 100.51, 10, t[0])
            eng.on_book(rx.books["NVDA"])
            await eng.wait_pending_tasks()

            # RISEx filled 0.600, Arcus filled 0.300 -> must unwind 0.300 on RISEx and hold 0.300 OPEN
            self.assertEqual(len(rx.orders), 2)
            self.assertEqual(rx.orders[1]["side"], "BUY")
            self.assertTrue(rx.orders[1]["reduce_only"])
            self.assertEqual(rx.orders[1]["qty"], Decimal("0.300"))
            self.assertEqual(eng._state["NVDA"].status, "OPEN")
            self.assertEqual(eng._state["NVDA"].open_qty, Decimal("0.300"))

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main()
