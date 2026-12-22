"""Public HYPE feeds. Timestamp each frame before parsing."""
import asyncio
import json
import time

CB = "wss://advanced-trade-ws.coinbase.com"
TX = "wss://rpc.txflow.com/ws"
HEADERS = {"x-api-version": "2026-08-16"}


async def asset():
    import httpx
    async with httpx.AsyncClient(headers=HEADERS) as client:
        r = await client.post("https://rpc.txflow.com/info", json={"type": "perpMeta", "includeDelisted": False})
        r.raise_for_status()
        for i, item in enumerate(r.json()["data"]["universe"]):
            if item["name"].split("-")[0].split("/")[0] == "HYPE" and not item.get("isDelisted"):
                print("HYPE", item, flush=True)
                return str(item.get("assetId", item.get("id", item.get("index"))))
    raise ValueError("missing HYPE")


async def frames(cb):
    import websockets
    coin = None if cb else await asset()
    opts = {} if cb else dict(additional_headers=HEADERS, ping_interval=None)
    async with websockets.connect(CB if cb else TX, max_size=16777216, **opts) as ws:
        if cb:
            await ws.send(json.dumps(dict(type="subscribe", product_ids=["HYPE-USD"], channel="level2")))
        else:
            await ws.send(json.dumps(dict(method="subscribe", type="l2Book", subscription=dict(type="l2Book", coin=coin))))
        seq = book = None
        last = ping = time.monotonic()
        while time.monotonic() - last < 30:
            if not cb and time.monotonic() - ping >= 9:
                await ws.send('{"method":"ping"}')
                ping = time.monotonic()
            try:
                raw = await asyncio.wait_for(ws.recv(), 5)
            except asyncio.TimeoutError:
                continue
            t, wall = time.monotonic_ns(), time.time_ns()
            msg = json.loads(raw)
            ch = msg.get("channel")
            if ch == "error" or msg.get("type") == "error":
                raise ValueError(str(msg)[:300])
            if cb:
                if seq is not None and msg["sequence_num"] != seq + 1:
                    raise ValueError("Coinbase sequence gap")
                seq = msg.get("sequence_num")
                if ch != "l2_data":
                    continue
                for event in msg["events"]:
                    if event["product_id"] != "HYPE-USD":
                        raise ValueError("wrong product")
                    if event["type"] == "snapshot":
                        book = {"bid": {}, "offer": {}}
                    for u in event["updates"]:
                        side = book[u["side"]]
                        px, qty = float(u["price_level"]), float(u["new_quantity"])
                        if qty:
                            side[px] = qty
                        else:
                            side.pop(px, None)
                levels = [sorted(s.items(), reverse=k == "bid")[:5] for k, s in book.items()]
                source = msg["timestamp"]
            else:
                if ch != "l2Book":
                    continue
                data = msg["data"]
                if str(data["coin"]) not in (coin, "HYPE-USDC"):
                    raise ValueError("wrong coin")
                levels = [[(float(x["px"]), float(x["sz"])) for x in s[:5]] for s in data["levels"]]
                source = data.get("time")
            last = time.monotonic()
            yield t, wall, source, levels
        raise TimeoutError("30s without book")


async def probe(cb):
    n = 0
    async for frame in frames(cb):
        print(cb, frame, flush=True)
        n += 1
        if n == 2:
            return


async def main():
    await asyncio.gather(probe(True), probe(False))


if __name__ == "__main__":
    asyncio.run(main())
