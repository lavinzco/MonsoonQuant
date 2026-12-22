import asyncio
import importlib.util
import sys
import time
import unittest
from decimal import Decimal as D
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


class ProbeTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        path = Path(__file__).resolve().parents[1] / "latency_once.py"
        spec = importlib.util.spec_from_file_location("probe", path)
        self.p = importlib.util.module_from_spec(spec)
        mocks = {k: Mock() for k in ("dotenv", "risex_client", "common", "risex")}
        mocks["arcus_client"] = NS(
            ArcusClient=type(
                "Stub", (), dict(_handle_msg=Mock(), _send_json=AsyncMock())
            ),
            ArcusCredentials=None,
            fetch_arcus_markets=None,
            resolve_arcus_urls=None,
        )
        mocks["common"].floor_to_step = lambda value, tick: value // tick * tick
        with patch.dict(sys.modules, mocks):
            spec.loader.exec_module(self.p)
        self.p.receipt = Mock()

    async def test_expiry(self):
        body = dict(timestamp=1000000, goodTilTime=60001000, clientId="own")
        msg = dict(request=dict(type="placeOrder", payload=body))
        with self.assertRaises(ValueError):
            await self.p.record(None, msg)
        self.p.send.assert_not_awaited()
        body["goodTilTime"] = 40 * 86400 * 1000000 + 1000
        await self.p.record(None, msg)
        self.p.send.assert_awaited_once()

    async def run_case(self, code, terminal=True):
        p = self.p

        async def connect(v):
            p.snapshot.append(0)
            return cli

        async def place(*a, **kw):
            p.sent.append("own")
            if code == 0:
                raise TimeoutError
            return NS(
                status="REJECTED" if code == 400 else "ACKED",
                ack_rtt_ms=7,
                raw=dict(status=code, error=dict(message="bad expiry")),
            )

        async def cancel(*a):
            if not terminal:
                return 202, 5
            p.watch(
                None,
                dict(
                    channel="orders", contents=dict(clientId="own", status="CANCELED")
                ),
            )
            return 202, 5

        cli = NS(
            specs={
                "BTC": NS(
                    market_id=1,
                    min_order_size=D(".00012"),
                    step_size=D(".00001"),
                    min_order_notional=D("5"),
                    tick_size=D(".1"),
                )
            },
            books={
                "BTC": NS(bid=45000, ask=45001, local_ts_ns=time.time_ns() - 1000000)
            },
            positions={},
            positions_synced=NS(is_set=lambda: True),
            free_collateral=20,
            place_order=place,
            cancel_by_client_id=AsyncMock(side_effect=cancel),
            close=AsyncMock(),
        )
        p.connect = connect
        self.cli = cli
        with patch.object(asyncio, "sleep", AsyncMock()):
            await p.test("ax")
        return cli

    async def test_reject(self):
        with self.assertRaises(RuntimeError):
            await self.run_case(400)
        self.cli.cancel_by_client_id.assert_not_awaited()
        self.assertEqual(self.p.receipt.call_args.kwargs["reason"], "bad expiry")

    async def test_ack(self):
        (await self.run_case(202)).cancel_by_client_id.assert_awaited_once_with(
            "BTC", "own"
        )

    async def test_cancel_ack_not_terminal(self):
        with self.assertRaisesRegex(RuntimeError, "terminal state"):
            await self.run_case(202, terminal=False)

    async def test_private_reason_and_filter(self):
        self.p.sent.append("own")
        self.p.watch(
            None,
            {
                "channel": "orders",
                "contents": {
                    "orders": [
                        {
                            "clientId": cid,
                            "status": "REJECTED",
                            "rejectionReason": "InvalidField",
                        }
                        for cid in ("own", "other")
                    ]
                },
            },
        )
        self.assertEqual(len(self.p.events), 1)
        self.assertEqual(self.p.events[0][-1], "InvalidField")
        self.assertEqual(self.p.reason({"message": "apiKey=secret"}), "[redacted]")

    async def test_client_expiry_before_signing(self):
        import arcus_client as ax

        spec = NS(
            display_name="BTC", market_id=1, tick_size=D(".1"), step_size=D(".00001")
        )
        client = ax.ArcusClient({"BTC": spec})
        client.creds = NS(env="mainnet", account_index=0, address="dummy")
        client.signer = Mock()
        client.signer.sign_scheme1.return_value = ("unused", "dummy")
        with patch.object(ax, "GOOD_TIL_AHEAD_US", 60_000_000):
            with self.assertRaisesRegex(ValueError, "expiry"):
                await client.place_order(
                    "BTC", "BUY", D("43500"), D(".00012"), tif="ALO"
                )
        client.signer.build_place_payload.assert_not_called()

        async def fake_send(frame):
            body = frame["request"]["payload"]
            self.assertEqual(
                int(body["goodTilTime"]) - body["timestamp"] // 1000,
                40 * 86400 * 1000000,
            )
            client._handle_msg(
                {"id": frame["id"], "status": 400, "error": {"message": "InvalidField"}}
            )

        client._send_json = fake_send
        res = await client.place_order("BTC", "BUY", D("43500"), D(".00012"), tif="ALO")
        self.assertTrue(self.p.definite_reject(res))
        self.assertEqual(self.p.reason(res.raw), "InvalidField")

    async def test_timeout(self):
        with self.assertRaises(RuntimeError):
            await self.run_case(0)
        self.cli.cancel_by_client_id.assert_awaited_once_with("BTC", "own")

    async def test_risex_timeout_recovers_oid_by_client_order_id_and_cancels(self):
        """P1-2 回归：RiseX GTC 提交超时但交易所已接单时，通过保存的 client_order_id 定位并自动撤销。"""
        p = self.p
        captured_cid = []
        open_orders = []

        async def fake_place_order(**kw):
            cid = kw["client_order_id"]
            captured_cid.append(cid)
            # 模拟交易所已接受 GTC 挂单，但客户端等待响应超时
            open_orders.append(NS(order_id="rx-999", client_order_id=cid, market_id=kw["market_id"]))
            raise TimeoutError("place timeout")

        async def fake_cancel(sym, oid):
            self.assertEqual(sym, "BTC")
            self.assertEqual(oid, "rx-999")
            open_orders.clear()
            return 12.5

        sdk = NS(
            place_order=AsyncMock(side_effect=fake_place_order),
            get_open_orders=AsyncMock(side_effect=lambda: list(open_orders)),
        )
        cli = NS(
            _sdk=sdk,
            specs={
                "BTC": NS(
                    market_id=1,
                    min_order_size=D(".00012"),
                    step_size=D(".00001"),
                    min_order_notional=D("5"),
                    tick_size=D(".1"),
                )
            },
            books={"BTC": NS(bid=45000, ask=45001, local_ts_ns=time.time_ns() - 1000000)},
            get_positions=AsyncMock(return_value={}),
            get_balance=AsyncMock(return_value=D(20)),
            cancel_order=AsyncMock(side_effect=fake_cancel),
            close=AsyncMock(),
        )

        async def connect(v):
            return cli

        p.connect = connect
        fake_risex = NS(
            OrderType=NS(LIMIT="LIMIT"),
            Side=NS(LONG="LONG"),
            TimeInForce=NS(GTC="GTC"),
        )
        with patch.dict(sys.modules, {"risex": fake_risex}), patch.object(asyncio, "sleep", AsyncMock()):
            with self.assertRaisesRegex(RuntimeError, "Order probe failed"):
                await p.test("rx")
        self.assertEqual(len(captured_cid), 1)
        cli.cancel_order.assert_awaited_once_with("BTC", "rx-999")
        self.assertEqual(open_orders, [])

        # 无法唯一归属时必须拒绝误撤并报错告警
        oid_none, why = p._match_risex_order(
            [NS(order_id="a", market_id=1, size_steps=12, price_ticks=436500),
             NS(order_id="b", market_id=1, size_steps=12, price_ticks=436500)],
            rx_cid=12345, market_id=1, size_steps=12, price_ticks=436500,
        )
        self.assertIsNone(oid_none)
        self.assertEqual(why, "ambiguous_param_match")


if __name__ == "__main__":
    unittest.main()
