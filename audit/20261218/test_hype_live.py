import unittest
from unittest.mock import AsyncMock, patch
from decimal import Decimal as D
import hype_live as h


class LiveTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        with patch.dict(h.os.environ, TX_USER="demo", TX_AGENT_KEY="ab"*32):
            self.e = h.Live(None)

    def test_vector(self):
        action = dict(type="order",grouping="na",orders=[dict(a=1,b=True,p="50000.0",
                      s="0.01",r=False,t={"limit":{"tif":"Gtc"}})])
        self.assertEqual(h.sign("ab"*32,action,1700000000000,True),dict(
            r="0x4064848dd881985c52dacdc00f7046f1010f7f370e34620d36fcf3b2d1ecb3e0",
            s="0x25c45ad67b9506ac653fc3658f47aa8b6002bfa86a31ae619b334d71aa8b4f6f",v=27))

    @patch("hype_live.save")
    def test_lock(self, save):
        self.e.state = dict(base="250",pnl="-2",attempts=0)
        with self.assertRaises(RuntimeError):
            self.e.risk(D(210))
        self.assertTrue(self.e.state["locked"])
        save.assert_called_once()

    @patch("hype_live.asyncio.sleep",new_callable=AsyncMock)
    async def test_partial(self, sleep):
        self.e.account = AsyncMock(side_effect=[(D("-.7"),200),(D("-.1"),200),(0,201)])
        self.e.order = AsyncMock()
        self.assertEqual(await self.e.flatten(),201)
        self.assertEqual([c.args for c in self.e.order.await_args_list],[(1,D(".7")),(1,D(".1"))])

    @patch("hype_live.save")
    async def test_error(self, save):
        self.e.state = dict(attempts=0)
        self.e.order = AsyncMock(side_effect=TimeoutError())
        self.e.flatten = AsyncMock()
        with self.assertRaises(TimeoutError):
            await self.e.trade(1,dict(id=1,side=1))
        self.e.flatten.assert_awaited_once()
        self.assertTrue(self.e.state["locked"])

    @patch("hype_live.log")
    async def test_ioc(self, log):
        from unittest.mock import Mock
        e = self.e
        e.asset, e.step, e.tick_size = 44, D(".1"), D(".001")
        e.trigger = h.time.monotonic_ns()
        e.signal = 1
        e.tx = dict(rx=e.trigger,levels=[[(62.99,10)],[(63,10)]])
        e.client = Mock()
        reply = Mock()
        reply.json.return_value = {"code":0,"data":{"data":{"statuses":["success"]}}}
        e.client.post = AsyncMock(return_value=reply)
        await e.order(1)
        await e.order(-1,D(".7"))
        a,b = [c.kwargs["json"]["action"]["orders"][0] for c in e.client.post.await_args_list]
        self.assertEqual((a["s"],a["b"],a["r"]),("0.7",True,False))
        self.assertEqual((b["s"],b["b"],b["r"]),("0.7",False,True))
        self.assertEqual(b["t"],{"limit":{"tif":"Ioc"}})
