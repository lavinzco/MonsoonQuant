"""HYPE public paper experiments. One independent pair of exits per delay."""
import asyncio
import heapq
import itertools
import json
import math
import time
from collections import Counter, deque
from datetime import datetime, timezone

from hype_feeds import frames
from verify_hype import MS, vwap

DELAYS = (80, 150, 230, 480, 730)


def utc(ns):
    return datetime.fromtimestamp(ns / 1e9, timezone.utc).isoformat()


def log(**row):
    with open("events.jsonl", "a", encoding="utf8") as f:
        print(json.dumps(row, allow_nan=False), file=f)


class Engine:
    def __init__(self):
        self.history = deque()
        self.jobs = []
        self.ids = itertools.count()
        self.open = {}
        self.count = Counter()
        self.tx = None
        self.free = 0

    def at(self, t, fn, *args):
        heapq.heappush(self.jobs, (t, next(self.ids), fn, args))

    def advance(self, t):
        while self.jobs and self.jobs[0][0] <= t:
            when, _, fn, args = heapq.heappop(self.jobs)
            fn(when, *args)

    def fresh(self, t):
        return self.tx and 0 <= t - self.tx["rx"] <= 500 * MS

    def event(self, t, kind, p, **kw):
        self.count[kind] += 1
        log(event=kind, target_ns=t, tx=self.tx,
            age_ms=(t-self.tx["rx"])/MS if self.tx else None, **p, **kw)

    def feed(self, cb, t, wall, source, levels):
        self.advance(t-1)
        self.count["cb" if cb else "tx"] += 1
        b, a = levels
        if not (a and b and b[0][0] < a[0][0] and
                all(math.isfinite(v) and v > 0 for pair in b+a for v in pair)
                and b == sorted(b, reverse=True) and a == sorted(a)):
            self.disconnect(cb)
            return
        mid = (b[0][0]+a[0][0])/2
        q = dict(rx=t, utc=utc(wall), source=source, mid=mid, levels=levels)
        if not cb:
            self.tx = q
            self.advance(t)
            for p in list(self.open.values()):
                if p.get("retry"):
                    self.take(t, p, p["retry"])
                elif p.get("working"):
                    self.match(t, p)
            return
        h = self.history
        h.append(q)
        while len(h)>1 and h[1]["rx"] <= t-500*MS:
            h.popleft()
        if t < self.free or not 500*MS <= t-h[0]["rx"] <= 1000*MS:
            return
        jump = (mid/h[0]["mid"]-1)*10000
        if abs(jump) <= 16:
            return
        p = dict(id=wall, utc=q["utc"], side=1 if jump>0 else -1, jump_bp=jump)
        if not self.fresh(t) or abs(mid/self.tx["mid"]-1) > .01:
            self.event(t, "filtered", p, cb=q, ref=h[0],
                       reason="stale" if not self.fresh(t) else "basis")
            return
        self.free = t+6000*MS
        touch = self.tx["levels"][int(jump>0)][0][0]
        p.update(qty=1000/touch, touch=touch)
        self.event(t, "signal", p, cb=q, ref=h[0])
        for d in DELAYS:
            self.at(t+d*MS, self.enter, dict(p, delay=d))

    def disconnect(self, cb):
        if cb:
            self.history.clear()
        else:
            self.tx = None
            for p in self.open.values():
                p["active"] = False

    def price(self, t, p, side):
        if self.fresh(t):
            return vwap(self.tx["levels"][int(side>0)], p["qty"])

    def enter(self, t, p):
        s = p["side"]
        px = self.price(t, p, s)
        if not px:
            self.event(t, "entry_missing", p, reason="depth" if self.fresh(t) else "stale")
            return
        p.update(entry=px, entry_ns=t, entry_fee=px*p["qty"]*.00045,
                 slip_bp=s*(px/p["touch"]-1)*10000)
        self.event(t, "entry", p)
        self.marks(t, p, px, s)
        for mode in ("maker", "taker"):
            x = dict(p, mode=mode, key=f"{p['id']}-{p['delay']}-{mode}")
            self.open[x["key"]] = x
            if mode == "taker":
                self.at(t+5000*MS, self.take, x, "fixed")
            else:
                start = t+(2000-p["delay"])*MS
                for ms in (0, 2500, 5000, 7500):
                    self.at(start+ms*MS, self.post, x)
                self.at(start+8000*MS, self.force, x, "timeout")

    def marks(self, t, p, px, side):
        for sec in (1, 5, 30):
            self.at(t+sec*1000*MS, self.mark, p.copy(), px, side, sec)

    def mark(self, t, p, px, side, sec):
        bp = side*(self.tx["mid"]/px-1)*10000 if self.fresh(t) else None
        self.event(t, "mark", p, seconds=sec, mark_bp=bp)

    def post(self, t, p):
        if p["key"] not in self.open or p.get("forced"):
            return
        p.update(working=True, active=False)
        if not self.fresh(t):
            self.event(t, "post_missing", p)
            return
        p["limit"] = self.tx["levels"][int(p["side"]>0)][0][0]
        self.event(t, "post", p)
        self.at(t+150*MS, self.activate, p)
        self.match(t, p)

    def activate(self, t, p):
        if p.get("working"):
            s = p["side"]
            p["active"] = bool(self.fresh(t) and
                s*(p["limit"]-self.tx["levels"][int(s<0)][0][0]) > 0)
            self.event(t, "active" if p["active"] else "post_reject", p)

    def match(self, t, p):
        s = p["side"]
        if p["active"]:
            depth = sum(q for px,q in self.tx["levels"][int(s<0)] if s*(px-p["limit"])>0)
            if depth >= p["qty"]:
                self.close(t, p, p["limit"], "maker")
                return
        if s*(self.tx["mid"]/p["entry"]-1)*10000 <= -6:
            self.force(t, p, "stop")

    def force(self, t, p, why):
        if p["key"] in self.open and not p.get("forced"):
            p.update(working=False, active=False, forced=why)
            self.event(t, "force", p)
            self.at(t+p["delay"]*MS, self.take, p, why)

    def take(self, t, p, why):
        px = self.price(t, p, -p["side"])
        if px:
            self.close(t, p, px, why)
        elif not p.get("retry"):
            p.update(retry=why, missing_ns=t)
            self.event(t, "exit_missing", p, reason="depth" if self.fresh(t) else "stale")

    def close(self, t, p, px, why):
        self.open.pop(p["key"])
        s, qty = p["side"], p["qty"]
        fee = px*qty*(.00015 if why=="maker" else .00045)
        gross = s*qty*(px-p["entry"])
        net = gross-fee-p["entry_fee"]
        touch = self.tx["levels"][int(s<0)][0][0]
        p.update(exit=px, exit_ns=t, exit_fee=fee, exit_reason=why,
                 exit_slip_bp=-s*(px/touch-1)*10000, hold_ms=(t-p["entry_ns"])/MS,
                 gross=gross, usd=net, net_bp=net*10000/(qty*p["entry"]))
        self.event(t, "close", p)
        self.marks(t, p, px, -s)


async def listen(e, cb):
    while True:
        try:
            async for frame in frames(cb):
                e.feed(cb, *frame)
        except Exception as exc:
            e.advance(time.monotonic_ns())
            e.disconnect(cb)
            log(event="disconnect", utc=utc(time.time_ns()), cb=cb, error=repr(exc)[:300])
            await asyncio.sleep(2)


async def tick(e):
    next_log = 0
    while True:
        t = time.monotonic_ns()
        e.advance(t)
        if t >= next_log:
            log(event="health", utc=utc(time.time_ns()), counts=e.count, positions=list(e.open))
            next_log = t+60000*MS
        await asyncio.sleep(.005 if e.jobs else .05)


async def main():
    e = Engine()
    await asyncio.gather(listen(e, True), listen(e, False), tick(e))


if __name__ == "__main__":
    asyncio.run(main())
