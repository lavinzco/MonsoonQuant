import asyncio
import logging
import secrets
import sys
import time
from datetime import datetime, timezone
from decimal import ROUND_CEILING
from decimal import Decimal as D

from dotenv import load_dotenv

from arcus_client import (
    ArcusClient,
    ArcusCredentials,
    fetch_arcus_markets,
    resolve_arcus_urls,
)
from common import floor_to_step

# Use the client's 40-day expiry. A cancel ACK alone cannot prove removal.
from probe_receipts import definite_reject, reason, receipt
from risex_client import RiseXCredentials, RiseXExecClient, fetch_risex_markets

if not __debug__:
    raise SystemExit(2)


async def connect(venue):
    if venue == "rx":
        creds = RiseXCredentials.from_env()
        assert creds.base_url == "https://api.rise.trade"
        cli = RiseXExecClient(await fetch_risex_markets({"BTC", "ETH"}), creds=creds)
    else:
        creds = ArcusCredentials.from_env()
        assert creds.env == "mainnet"
        rest, ws = resolve_arcus_urls(creds.env)
        cli = ProbeArcusClient(
            await fetch_arcus_markets({"BTC", "ETH"}, rest_base=rest),
            creds=creds,
            ws_url=ws,
        )
    await cli.start()
    await asyncio.sleep(3)
    return cli


events = []
sent = []
snapshot = []
handler = ArcusClient._handle_msg
send = ArcusClient._send_json


def watch(self, msg):
    if msg.get("channel") == "orders":
        records = msg.get("contents") or {}
        if isinstance(records, dict):
            if msg.get("type") == "subscribed":
                snapshot.append(
                    len(records["openOrders"])
                    if isinstance(records.get("openOrders"), list)
                    else -1
                )
            records = [records] + sum(
                [
                    records.get(k) or []
                    for k in ("openOrders", "recentClosedOrders", "orders")
                ],
                [],
            )
        for rec in records:
            if isinstance(rec, dict) and rec.get("clientId") in sent:
                events.append(
                    (
                        rec["clientId"],
                        str(rec.get("status")).upper(),
                        time.monotonic(),
                        reason(rec),
                    )
                )
    handler(self, msg)


async def record(self, msg):
    req = msg.get("request") or {}
    if isinstance(req, dict) and req.get("type") == "placeOrder":
        body = req["payload"]
        if not body.get("reduceOnly"):
            ttl = int(body["goodTilTime"]) - int(body["timestamp"]) // 1000
            if ttl <= 31 * 86400 * 1000000:
                raise ValueError("Arcus expiry too short")
            sent.append(body["clientId"])
    await send(self, msg)


class ProbeArcusClient(ArcusClient):
    _handle_msg = watch
    _send_json = record


async def test(v):
    events.clear()
    sent.clear()
    snapshot.clear()
    print(v, datetime.now(timezone.utc).isoformat(), flush=True)
    c = await connect(v)
    rx = v == "rx"
    s = "BTC"
    try:
        spec = c.specs[s]
        if rx:
            assert not await c.get_positions() and not await c._sdk.get_open_orders()
            assert await c.get_balance() > 10
        else:
            assert (
                c.positions_synced.is_set()
                and not any(c.positions.values())
                and c.free_collateral > 10
            )
            if snapshot != [0]:
                raise RuntimeError("Missing or nonempty Arcus order snapshot")
        top = c.books[s]
        bid = D(str(top.bid))
        assert (
            0 < time.time_ns() - top.local_ts_ns < 1500000000
            and 0 < top.bid < top.ask < top.bid * 1.001
        )
        px = floor_to_step(bid * D(".97"), spec.tick_size)
        q = max(
            spec.min_order_size,
            (spec.min_order_notional / px / spec.step_size).to_integral_value(
                rounding=ROUND_CEILING
            )
            * spec.step_size,
        )
        assert 0 < px * q <= bid * q <= 10 and q % spec.step_size == 0
        print("BTC BUY ALO", px, q, px * q, flush=True)
        oid = None
        res = None
        rejected = False
        cancel_ack = None
        submit_error = None
        start = time.monotonic()
        try:
            if rx:
                from risex import OrderType, Side, TimeInForce

                start = time.monotonic()

                res = await asyncio.wait_for(
                    c._sdk.place_order(
                        market_id=spec.market_id,
                        side=Side.LONG,
                        size_steps=int(q / spec.step_size),
                        price_ticks=int(px / spec.tick_size),
                        order_type=OrderType.LIMIT,
                        time_in_force=TimeInForce.GTC,
                        post_only=True,
                        client_order_id=secrets.randbelow(2**31 - 1) + 1,
                    ),
                    8,
                )
                oid = res.order_id
                print(
                    "place response ms",
                    round((time.monotonic() - start) * 1000, 3),
                    "id returned",
                    bool(oid),
                )
            else:
                res = await c.place_order(s, "BUY", px, q, tif="ALO")
                rejected = definite_reject(res)
                print("place", res.status, round(res.ack_rtt_ms, 3))
        except Exception as exc:
            submit_error = type(exc).__name__
            print("submit exception", submit_error)
        finally:
            if rx and oid:
                try:
                    r = await c.cancel_order(s, oid)
                    print("cancel response ms", round(r, 3))
                except Exception as e:
                    print("cancel exception", type(e).__name__)
            elif not rx and sent and not rejected:
                try:
                    status, r = await c.cancel_by_client_id(s, sent[0])
                    cancel_ack = (status, round(r, 3))
                    print("cancel", status, round(r, 3))
                except Exception as e:
                    print("cancel exception", type(e).__name__)
        if not rx and sent:
            if submit_error:
                receipt("submit_error", sent[0], error=submit_error)
            if res is not None:
                receipt(
                    "place",
                    sent[0],
                    status=res.status,
                    code=(res.raw or {}).get("status"),
                    ms=res.ack_rtt_ms,
                    reason=reason(res.raw) if res.status == "REJECTED" else "",
                )
            if cancel_ack:
                receipt("cancel_request", sent[0], code=cancel_ack[0], ms=cancel_ack[1])
        await asyncio.sleep(2)
        if rx:
            orders = await c._sdk.get_open_orders()
            if oid and any(str(o.order_id) == str(oid) for o in orders):
                print("retry own cancel", await c.cancel_order(s, oid))
                await asyncio.sleep(1)
            print("open after", len(await c._sdk.get_open_orders()))
            pos = (await c.get_positions()).get(s, D(0))
        else:
            for cid, st, t, why in events:
                receipt(
                    "order_event",
                    cid,
                    status=st,
                    reason=why,
                    ms_since_place=round((t - start) * 1000, 3),
                )
            pos = c.positions.get(spec.market_id, D(0))
        print("position after", pos, flush=True)
        if 0 < pos <= q:
            out = await c.place_order(
                s,
                "SELL",
                floor_to_step(D(str(c.books[s].bid)) * D(".995"), spec.tick_size),
                pos,
                tif="IOC",
                reduce_only=True,
            )
            print("reduce", out.status)
            await asyncio.sleep(1)
            pos = (
                (await c.get_positions()).get(s, D(0))
                if rx
                else c.positions.get(spec.market_id, D(0))
            )
            print("final position", pos)
        assert not pos
        if rx:
            if not oid or await c._sdk.get_open_orders():
                raise RuntimeError("RISEx order not reconciled")
        elif (
            sent
            and not rejected
            and not any(
                st in ("REJECTED", "CANCELED", "CANCELLED", "EXPIRED", "FILLED")
                for _, st, _, _ in events
            )
        ):
            raise RuntimeError(
                "Arcus terminal state not confirmed, check open orders immediately"
            )
        if submit_error or rejected or any(st == "REJECTED" for _, st, _, _ in events):
            raise RuntimeError("Order probe failed")
    finally:
        await c.close()


async def main():
    if sys.argv[1:] != ["--live", "--confirm-mainnet"]:
        return
    logging.disable(logging.CRITICAL)
    load_dotenv(".env")
    for v in ["rx", "ax"]:
        try:
            await test(v)
        except Exception as e:
            print(
                "STOP: verify open orders and positions immediately",
                type(e).__name__,
                flush=True,
            )
            raise SystemExit(1) from None


if __name__ == "__main__":
    asyncio.run(main())
