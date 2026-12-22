import os,tempfile,unittest
from types import SimpleNamespace as Obj
from unittest.mock import AsyncMock,patch
from decimal import Decimal as D
import bmnr as m

class Sim:
    idx=7
    key=5
    api=None
    def __init__(self,filled,ambiguous):
        self.filled=D(filled)
        self.ambiguous=ambiguous
        self.cid=None
        self.cancelled=False
        self.orders=[]
        self.left=D(0)
        self.s=Obj(cancel_order=self.cancel)
    async def cancel(self,market,index):
        assert market==123 and index==42
        self.cancelled=True
        return None,Obj(code=200),None
    async def flat(self):
        assert self.left==0
        return D('100')
    async def state(self):
        pos=Obj(position=str(self.left),sign=1,market_id=123)
        orders=[] if self.cancelled else [Obj(client_order_index=self.cid,market_index=123,
                    owner_account_index=7,order_index=42,is_ask=False)]
        return Obj(positions=[pos,Obj(symbol='SNDK',market_id=11649,position='0.434',sign=-1,pending_order_count=0)],pending_order_count=0),orders
    async def terminal(self,cid):
        if self.cid is None:return None
        if cid==self.cid:
            assert self.cancelled
            return Obj(status='canceled',filled_base_amount=str(self.filled),
                       filled_quote_amount=str(self.filled*13))
        return Obj(status='filled',is_ask=True,filled_base_amount=str(self.filled),
                   filled_quote_amount=str(self.filled*13))
    async def send(self,cid,size,px,close):
        self.orders.append((size,px,close))
        if not close:
            self.cid=cid
            self.left=self.filled
            if self.ambiguous:raise TimeoutError
        else:
            assert size==int(self.left*1000)
            self.left=D(0)

class Tests(unittest.IsolatedAsyncioTestCase):
    async def test_loss(self):
        s=m.Session()
        c=Obj(terminal=AsyncMock(return_value=Obj(is_ask=True,filled_base_amount='1',filled_quote_amount='8')))
        await s.settle(c,D(1),D(13),[1])
        self.assertEqual(s.loss,D('5.00276'))
        await s.settle(c,D(1),D(7),[2])
        self.assertEqual(s.loss,D('5.00276'))
        await s.settle(c,D(1),D(13),[3])
        self.assertFalse(s.ready())
        self.assertEqual(s.fills,3)
    def test_mark_stop_latched(self):
        s=m.Session()
        s.loss=D('9.99')
        self.assertTrue(s.mark(D(1),D('13'),D('12.99')))
        self.assertFalse(s.ready())
    def test_deadline(self):
        s=m.Session()
        with patch.object(m,'clock',return_value=s.end-42):
            self.assertFalse(s.ready())
    async def test_unsettled(self):
        with self.assertRaises(m.SafetyError):
            await m.Session().settle(Obj(terminal=AsyncMock(return_value=None)),D(1),D(12),[1])
    async def test_day(self):
        now=[0.]
        async def sleep(t):now[0]+=t
        old=os.getcwd()
        with tempfile.TemporaryDirectory() as d:
            os.chdir(d)
            try:
                c=Sim('1',False)
                async def one(client,s):
                    await original(client,s)
                    s.halted=True
                original=m.run
                with patch.object(m,'run',one),patch.object(m,'book',AsyncMock(return_value=(D(13),D('13.01')))),patch.object(m,'clock',lambda:now[0]),patch.object(m.time,'time',lambda:100+now[0]),patch.object(m.asyncio,'sleep',sleep),patch.object(m,'log'):
                    await m.day(c)
                    self.assertEqual(len(c.orders),2)
                    self.assertEqual(m.json.loads(m.Path('summary.json').read_text())['filled_rounds'],1)
                    with self.assertRaises(FileExistsError):await m.day(c)
            finally:
                if m.file:m.file.close()
                m.file=None
                os.chdir(old)
    def test_errors(self):
        self.assertEqual(m.diagnostic('HTTP response body: {"code":211,"message":"invalid expiry","tx_info":"secret"}'),
                         dict(code=211,reason='invalid expiry'))
        self.assertEqual(m.diagnostic('Authorization: Bearer abc'),{})
        self.assertEqual(m.diagnostic(RuntimeError('private material')), {})
    async def test_block_foreign(self):
        c=object.__new__(m.Client)
        a=Obj(positions=[Obj(symbol='BMNR',market_id=123,position='0.4340',sign=-1,open_order_count=0,pending_order_count=0)],pending_order_count=0)
        c.state=AsyncMock(return_value=(a,[]))
        with patch.object(m,'log'),self.assertRaisesRegex(m.SafetyError,'non-SNDK'):await c.flat()
    async def test_parallel(self):
        c=object.__new__(m.Client)
        c.idx=7
        x=Obj(symbol='SNDK',market_id=11649,position='0.4340',sign=-1,pending_order_count=1,open_order_count=1)
        a=Obj(account_index=7,positions=[x],pending_order_count=1,available_balance='42',total_asset_value='45')
        c.account=Obj(account=AsyncMock(return_value=Obj(code=200,accounts=[a])))
        c.auth=lambda:{}
        orders=[Obj(market_index=11649)]
        c.api=Obj(account_active_orders=AsyncMock(return_value=Obj(code=200,orders=orders)))
        with patch.object(m,'log'):
            self.assertEqual(await c.flat(),42)
            orders.append(Obj(market_index=123))
            with self.assertRaises(m.SafetyError):await c.flat()
    async def test_lag(self):
        c=object.__new__(m.Client)
        c.idx=7
        def snapshot(n):
            x=Obj(symbol='BMNR',market_id=123,position='0',pending_order_count=0,open_order_count=n)
            return Obj(positions=[x],pending_order_count=0,available_balance='50',total_asset_value='50'),[]
        c.state=AsyncMock(side_effect=[snapshot(1),snapshot(0)])
        with patch.object(m.asyncio,'sleep',AsyncMock()),patch.object(m,'log'):
            self.assertEqual(await c.flat(),50)
            c.state=AsyncMock(return_value=snapshot(1))
            with self.assertRaises(m.SafetyError):await c.flat()
    async def test_rejection(self):
        c=object.__new__(m.Client)
        c.s=Obj(create_order=AsyncMock(return_value=(None,None,'invalid expiry')),
                ORDER_TYPE_LIMIT=0,ORDER_TIME_IN_FORCE_POST_ONLY=2)
        with patch.object(m,'log') as log,patch.object(m.time,'time',return_value=1000):
            with self.assertRaises(m.SafetyError):await c.send(1,1000,13000,False)
            self.assertEqual(c.s.create_order.await_count,1)
            self.assertEqual(c.s.create_order.call_args.kwargs['order_expiry'],1310000)
            self.assertEqual(log.call_args.kwargs['reason'],'invalid expiry')
    def test_limits(self):
        for i in range(12000,14001):
            q,p=m.quote(D(i)/1000,D(i+1)/1000)
            self.assertLessEqual(p*q,15000000)
            self.assertGreater(p*(q+1),15000000)
        with self.assertRaises(RuntimeError):m.quote(D(13),D(14))
    def test_foreign(self):
        with self.assertRaises(RuntimeError):
            m.position(Obj(positions=[Obj(symbol='ETH',position='1',market_id=11649,sign=1)]))
    async def test_disabled(self):
        with patch.dict(os.environ,{},clear=True),patch('sys.argv',['bmnr.py','--live']):
            with self.assertRaisesRegex(RuntimeError,'disabled'):await m.main()
    async def trial(self,qty,timeout=False):
        c=Sim(qty,timeout)
        now=[0.]
        async def wait(sec):now[0]+=sec
        old=os.getcwd()
        with tempfile.TemporaryDirectory() as d:
            os.chdir(d)
            try:
                with patch.object(m,'book',AsyncMock(return_value=(D('13'),D('13.01')))),patch.object(m,'log'),patch.object(m,'clock',lambda:now[0]),patch.object(m.asyncio,'sleep',wait):
                    await m.run(c)
                    self.assertTrue(c.cancelled)
                    if not c.filled:self.assertTrue(9<=now[0]<10)
                    self.assertEqual(len(c.orders),1+bool(c.filled))
                    self.assertEqual(c.left,0)
                    self.assertLessEqual(now[0],32)
                    with self.assertRaises(FileExistsError):await m.run(c)
            finally:
                if m.file:m.file.close()
                m.file=None
                os.chdir(old)
    async def test_unfilled(self):await self.trial('0')
    async def test_partial(self):await self.trial('.35')
    async def test_timeout_after_acceptance(self):await self.trial('.75',True)

    async def test_p0_3_shared_account_nvda_arb_isolation_and_unknown_blocking(self):
        # 1. 未在归属映射中确认的 NVDA 仓位必须阻断并给出可追溯原因
        c=object.__new__(m.Client)
        c.idx=7
        c.registry=m.OwnershipRegistry.default_for_account(7)
        c.min_account_equity_ratio=D('0.25')
        nvda=Obj(symbol='NVDA',market_id=9901,position='0.277',sign=1,open_order_count=0,pending_order_count=0)
        a=Obj(account_index=7,positions=[nvda],pending_order_count=0,available_balance='80',total_asset_value='100')
        c.account=Obj(account=AsyncMock(return_value=Obj(code=200,accounts=[a])))
        c.auth=lambda:{}
        c.api=Obj(account_active_orders=AsyncMock(return_value=Obj(code=200,orders=[])))
        with patch.object(m,'log'),self.assertRaisesRegex(m.SafetyError,'unknown exposure.*NVDA'):
            await c.flat()

        # 2. 建立已确认外部策略归属（NVDA 归属 qfex_lighter_0fee_arb，与 BMNR 标的隔离）后可共存，但保留账户级保证金保护
        c.registry=m.OwnershipRegistry([
            dict(strategy='qfex_lighter_0fee_arb',account_index=7,market_id=9901,symbol='NVDA',verified=True),
        ])
        with patch.object(m,'log'):
            self.assertEqual(await c.flat(),D('80'))

        # 3. 账户级保证金不足（可用保证金占比 < 25%）即使仅有已确认外部仓位也必须触发保护
        a_low=Obj(account_index=7,positions=[nvda],pending_order_count=0,available_balance='18',total_asset_value='100')
        c.account=Obj(account=AsyncMock(return_value=Obj(code=200,accounts=[a_low])))
        with patch.object(m,'log'),self.assertRaisesRegex(m.SafetyError,'account margin protection'):
            await c.flat()

        # 4. 同标的（BMNR）被外部策略声明共用时必须禁止并行
        c.registry=m.OwnershipRegistry([
            dict(strategy='other_bmnr_bot',account_index=7,market_id=m.MARKET,symbol='BMNR',verified=True),
        ])
        with self.assertRaisesRegex(m.SafetyError,'same-symbol shared account conflict'):
            c.registry.validate_isolation(7)

    async def test_cancel_timeout_does_not_starve_reconcile_or_leave_position(self):
        """P1-1 回归：撤单连续超时（3s > 2s 重试间隔）不得跳过持仓/终态查询，必须正常平仓归零。"""
        now=[0.]
        async def wait(sec):now[0]+=sec
        c=Sim('1',False)
        cancel_attempts=0
        state_polls=0
        orig_state=c.state

        async def timeout_cancel(market,index):
            nonlocal cancel_attempts
            cancel_attempts+=1
            now[0]+=3.0  # 模拟 3s 超时
            raise TimeoutError('cancel timeout')

        async def tracked_state():
            nonlocal state_polls
            state_polls+=1
            # 第 3 次查询时订单已在撮合端成交并离开活动单，进入 terminal
            if state_polls>=3:
                c.cancelled=True
            return await orig_state()

        c.s=Obj(cancel_order=timeout_cancel)
        c.state=tracked_state
        old=os.getcwd()
        with tempfile.TemporaryDirectory() as d:
            os.chdir(d)
            try:
                with patch.object(m,'book',AsyncMock(return_value=(D('13'),D('13.01')))),patch.object(m,'log'),patch.object(m,'clock',lambda:now[0]),patch.object(m.asyncio,'sleep',wait):
                    await m.run(c)
                    self.assertGreaterEqual(cancel_attempts,1)
                    self.assertGreaterEqual(state_polls,3)
                    # 必须触发平仓订单且退出时持仓归零
                    self.assertEqual(len(c.orders),2)
                    self.assertTrue(c.orders[1][2])
                    self.assertEqual(c.left,D(0))
            finally:
                if m.file:m.file.close()
                m.file=None
                os.chdir(old)

if __name__=='__main__':unittest.main()
