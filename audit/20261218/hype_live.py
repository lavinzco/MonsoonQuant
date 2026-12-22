"""AWS only. Dedicated, otherwise idle TxFlow account and approved agent."""
import argparse
import asyncio
import json
import os
import time
import signal
from collections import deque
from decimal import Decimal as D, ROUND_DOWN, ROUND_UP
from pathlib import Path

import httpx
import msgpack
from eth_account import Account
from eth_utils import keccak

from hype_feeds import HEADERS
from hype_paper import Engine, MS, listen, log, tick

ROOT = "https://rpc.txflow.com"
STATE = Path("risk.json")
BUDGET = D("50")
CAP = D("200")
LOSS = CAP * D(".20")


def sign(key, action, nonce, test=False):
    body = {k:v for k,v in action.items() if k != "type"}
    cid = keccak(msgpack.packb(body) + nonce.to_bytes(8,"big") + b"\x00")
    chain, name = (2511, "TxFlow-Testnet") if test else (869, "TxFlow-Mainnet")
    domain = dict(name=name, version="1", chainId=chain, verifyingContract="0x"+"00"*20)
    fields = [("txflowNetwork","string"), ("chainId","uint32"),
              ("apiVersion","uint32"), ("connectionId","bytes32")]
    types = {"Agent":[dict(name=k,type=v) for k,v in fields]}
    data = dict(txflowNetwork=name, chainId=chain, apiVersion=1, connectionId=cid)
    sig = Account.sign_typed_data(key, domain, types, data)
    return dict(r=f"0x{sig.r:064x}", s=f"0x{sig.s:064x}", v=sig.v)


def require(ok, msg):
    if not ok:
        raise RuntimeError(msg)


def save(state):
    tmp = STATE.with_suffix(".tmp")
    with tmp.open("w") as f:
        json.dump(state, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, STATE)


def steps(n, tick_size, up=False):
    return (n/tick_size).to_integral_value(rounding=ROUND_UP if up else ROUND_DOWN)*tick_size


class Live(Engine):
    def __init__(self, client):
        super().__init__()
        self.client = client
        self.user = os.environ["TX_USER"].lower()
        self.key = os.environ["TX_AGENT_KEY"]
        self.busy = True
        self.queue = asyncio.Queue(1)
        self.quotes = deque(maxlen=20000)
        self.touches = {}
        self.stopping = False

    def feed(self, cb, t, wall, source, levels):
        super().feed(cb, t, wall, source, levels)
        if not cb and self.tx:
            self.quotes.append((wall, self.tx["mid"]))

    def disconnect(self, cb):
        super().disconnect(cb)
        if not cb:
            self.quotes.clear()

    async def mark_fill(self, signal, fill, touch):
        side = 1 if fill["side"]=="B" else -1
        px = float(fill["px"])
        for seconds in (1,5,30):
            target = (fill["time"]+1000*seconds)*MS
            await asyncio.sleep(max(0,(target-time.time_ns())/1e9))
            mid = next((m for w,m in reversed(self.quotes) if 0<=target-w<=500*MS),None)
            log(event="live_mark",signal=signal,tid=fill["tid"],seconds=seconds,
                slip_bp=side*(px/float(touch)-1)*10000,
                mark_bp=side*(mid/px-1)*10000 if mid else None)

    def event(self, t, kind, p, **kw):
        super().event(t, kind, p, **kw)
        if kind=="signal" and not self.busy and not self.stopping:
            self.busy = True
            self.queue.put_nowait((t,p.copy()))

    async def info(self, kind, **params):
        r = await self.client.post("/info", json=dict(type=kind, **params))
        r.raise_for_status()
        obj = r.json()
        require(obj["code"]==0, kind)
        return obj["data"]

    async def account(self):
        data = await self.info("clearinghouseState", user=self.user, accountType="perp")
        size = D(0)
        for item in data["assetPositions"]:
            pos = item["position"]
            if D(pos["szi"]):
                require(pos["coin"] in (str(self.asset),"HYPE","HYPE-USDC"), "other position")
                size += D(pos["szi"])
        return size, D(data["marginSummary"]["accountValue"])

    async def check(self, init):
        agent = Account.from_key(self.key).address
        owner = await self.info("agentOwner",agent=agent)
        require(owner["user"].lower()==self.user, "agent owner mismatch")
        meta = await self.info("perpMeta", includeDelisted=False)
        m, = [i for i in meta["universe"] if i["name"]=="HYPE-USDC"]
        require(not m["haltTrading"] and not m["delisted"], "halted")
        self.asset = m["index"]
        self.step = D(1).scaleb(-m["szDecimals"])
        self.tick_size = D(m["priceTick"])
        fees = await self.info("userFees",user=self.user,asset=str(self.asset))
        require(D(fees["userCrossRate"])<=D(".00045"), "check fee tier")
        size, equity = await self.account()
        orders = await self.info("frontendOpenOrders", user=self.user, limit=50, offset=0)
        require(not size and orders==[] and equity>=BUDGET, "need funded flat dedicated account")
        if init:
            require(not STATE.exists(), "risk file exists")
            save(dict(user=self.user, base=str(equity), locked=False, pnl="0", attempts=0))
        self.state = json.loads(STATE.read_text())
        require(self.state["user"]==self.user and not self.state["locked"], "manual review required")
        self.risk(equity)
        print("Preflight OK", self.asset, self.step, self.tick_size, flush=True)

    def risk(self, equity):
        if (equity <= D(self.state["base"])-LOSS or D(self.state["pnl"]) <= -LOSS
                or self.state["attempts"] >= 50):
            self.state["locked"] = True
            save(self.state)
            raise RuntimeError("loss or trial limit")

    async def order(self, side, qty=None):
        reduce = qty is not None
        if reduce and not self.fresh(time.monotonic_ns()):
            book = await self.info("l2Book", coin=str(self.asset))
            touch = D(book["levels"][int(side>0)][0]["px"])
        else:
            touch = D(str(self.tx["levels"][int(side>0)][0][0]))
        band = D(".005") if reduce else D(".0005")
        px = steps(touch*(1+side*band), self.tick_size, side>0)
        if not reduce:
            qty = steps(BUDGET/max(px,touch),self.step)
            require(0 < qty*max(px,touch) <= CAP and self.price(time.monotonic_ns(),
                    {"qty":float(qty)},side), "size/depth")
        nonce = time.time_ns()//MS
        body = dict(a=self.asset,b=side>0,p=format(px,"f"),s=format(qty,"f"),
                    r=reduce,t={"limit":{"tif":"Ioc"}},c=f"hype-{nonce}")
        action = dict(type="order",grouping="na",orders=[body])
        payload = dict(action=action,signature=sign(self.key,action,nonce),
                       nonce=nonce,confirm="executed")
        t = time.monotonic_ns()
        if not reduce:
            require(t-self.trigger <= 150*MS and self.fresh(t), "signal expired")
        self.touches.setdefault(side,touch)
        log(event="live_send", signal=self.signal, body=body, touch=str(touch), nonce=nonce)
        r = await self.client.post("/exchange",json=payload)
        result = r.json()
        log(event="live_ack",signal=self.signal,rtt_ms=(time.monotonic_ns()-t)/MS,
            result=result)
        require(result.get("code")==0 and result["data"]["data"]["statuses"]==["success"],
                "verify execution")

    async def flatten(self):
        for i in range(10):
            try:
                size, equity = await self.account()
                if not size:
                    if i:
                        return equity
                else:
                    await self.order(-1 if size>0 else 1, abs(size))
            except Exception as exc:
                log(event="reduce_error", error=str(exc))
            await asyncio.sleep(.4)
        raise RuntimeError("CHECK POSITION NOW")

    async def trade(self, t, p):
        self.trigger, self.signal = t, p["id"]
        self.touches.clear()
        self.state["locked"] = True
        self.state["attempts"] += 1
        save(self.state)
        try:
            await self.order(p["side"])
            size, equity = await self.account()
            require(size*p["side"]>0, "no confirmed fill")
            until = time.monotonic()+5
            while time.monotonic()<until:
                if self.stopping or not self.fresh(time.monotonic_ns()) or not self.history:
                    log(event="early_exit",signal=self.signal,reason="stale")
                    break
                self.risk_open(size, equity)
                await asyncio.sleep(.25)
                size, equity = await self.account()
        finally:
            await self.flatten()
        await asyncio.sleep(1)
        size, equity = await self.account()
        require(not size, "residual position")
        rows = (await self.info("userFills",user=self.user,offset=0,limit=100))["data"]
        fills = [x for x in rows if x["time"]>=self.signal//MS-1000]
        log(event="live_fills",signal=self.signal, fills=fills,equity=str(equity))
        require(2<=len(fills)<100 and all(x["symbol"]=="HYPE-USDC" and
                x["feeToken"]=="USDC" for x in fills) and
                sum(D(x["sz"])*(1 if x["side"]=="B" else -1) for x in fills)==0,
                "reconcile fills manually")
        pnl = sum(D(x["closedPnl"])-D(x["fee"]) for x in fills)
        self.state["pnl"] = str(D(self.state["pnl"])+pnl)
        log(event="live_net", signal=self.signal, usd=str(pnl), cumulative=self.state["pnl"])
        self.risk(equity)
        await asyncio.gather(*(self.mark_fill(self.signal, x,
            self.touches[1 if x["side"]=="B" else -1]) for x in fills))
        self.state["locked"] = False
        save(self.state)

    def risk_open(self, size, equity):
        require(self.fresh(time.monotonic_ns()) and self.history and
                time.monotonic_ns()-self.history[-1]["rx"] < 1500*MS, "stale feed")
        require(0 < abs(size)*D(str(self.tx["mid"])) < CAP, "exposure")
        require(equity > D(self.state["base"])-LOSS, "loss limit")

    async def run(self):
        while not self.stopping:
            size, equity = await self.account()
            self.risk(equity)
            require(not size and equity>=BUDGET, "unexpected account change")
            self.busy = False
            try:
                t,p = await asyncio.wait_for(self.queue.get(), 5)
            except asyncio.TimeoutError:
                if self.queue.empty():
                    continue
                t,p = self.queue.get_nowait()
            finally:
                self.busy = True
            if not self.stopping:
                await self.trade(t,p)


async def main():
    import fcntl
    args = argparse.ArgumentParser()
    args.add_argument("--init",action="store_true")
    args.add_argument("--live",action="store_true")
    a = args.parse_args()
    with open("hype.lock","a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        async with httpx.AsyncClient(base_url=ROOT, headers=HEADERS, timeout=3, trust_env=False) as c:
            e = Live(c)
            await e.check(a.init)
            if a.live:
                require(not a.init and os.getenv("TX_MAINNET")=="YES", "mainnet disabled")
                for sig in (signal.SIGTERM, signal.SIGINT):
                    asyncio.get_running_loop().add_signal_handler(sig, setattr, e, "stopping", True)
                tasks = [asyncio.create_task(coro) for coro in (listen(e,True),listen(e,False),tick(e))]
                try:
                    await e.run()
                finally:
                    for task in tasks:
                        task.cancel()
                    await asyncio.gather(*tasks, return_exceptions=True)


if __name__=="__main__":
    asyncio.run(main())
