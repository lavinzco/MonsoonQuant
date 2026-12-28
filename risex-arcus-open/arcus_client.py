"""Minimal async Arcus client: Ed25519 signer (Scheme 1 & 2) + public/private WS execution."""
from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import time
import uuid
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Callable

import httpx
import websockets
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from common import (
    BookTop,
    MarketSpec,
    OrderExecutionResult,
    compute_slippage_bps,
    dec_str,
    mono_ns,
    now_ns,
    scale_exact,
)

log = logging.getLogger("arcus_client")

# Arcus mainnet requires goodTilTime >= +1 month; +40 days in microseconds matches arcus-rwa-mm
GOOD_TIL_AHEAD_US = 40 * 86_400 * 1_000_000

SIDE_MAP = {"BUY": 0, "SELL": 1}
TIF_MAP = {"GTT": 0, "FOK": 1, "IOC": 2, "ALO": 3}
VALID_ARCUS_ENVS = ("mainnet", "testnet")


def _to_ns(ts_raw: Any) -> int:
    if ts_raw is None:
        return 0
    try:
        v = int(ts_raw)
    except (TypeError, ValueError):
        return 0
    if v <= 0:
        return 0
    if v < 10**11:
        return v * 1_000_000_000
    if v < 10**14:
        return v * 1_000_000
    if v < 10**17:
        return v * 1_000
    return v


def resolve_arcus_urls(env: str) -> tuple[str, str]:
    e = env.strip().lower()
    if e == "mainnet":
        return "https://api.arcus.xyz", "wss://api.arcus.xyz/v1/ws"
    if e == "testnet":
        return "https://api.testnet.arcus.xyz", "wss://api.testnet.arcus.xyz/v1/ws"
    raise ValueError(f"Invalid ARCUS_ENV={env!r}; must be one of {VALID_ARCUS_ENVS}")


@dataclass(frozen=True)
class ArcusCredentials:
    address: str
    account_index: int
    api_key: str
    api_secret: str
    env: str = "mainnet"

    def __post_init__(self) -> None:
        e = self.env.strip().lower()
        if e not in VALID_ARCUS_ENVS:
            raise ValueError(f"Invalid ARCUS_ENV={self.env!r}; must be one of {VALID_ARCUS_ENVS}")
        object.__setattr__(self, "env", e)

    @property
    def rest_base(self) -> str:
        return resolve_arcus_urls(self.env)[0]

    @property
    def ws_url(self) -> str:
        return resolve_arcus_urls(self.env)[1]

    @classmethod
    def from_env(cls) -> "ArcusCredentials":
        address = os.environ["ARCUS_ADDRESS"].strip()
        account_index = int(os.environ.get("ARCUS_ACCOUNT_INDEX", "0").strip())
        api_key = os.environ["ARCUS_API_KEY"].strip()
        api_secret = os.environ["ARCUS_API_SECRET"].strip()
        env = os.environ.get("ARCUS_ENV", "mainnet").strip().lower()
        return cls(
            address=address,
            account_index=account_index,
            api_key=api_key,
            api_secret=api_secret,
            env=env,
        )


def canonical_json(obj: Any) -> str:
    """Recursive alphabetical-key compact JSON matching arcus_sign.rs."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


class ArcusSigner:
    """Exact Python port of arcus-rwa-mm/src/auth/arcus_sign.rs."""

    def __init__(self, secret_hex: str, address: str, account_index: int) -> None:
        s = secret_hex.strip()
        if s.lower().startswith("0x"):
            s = s[2:]
        raw = bytes.fromhex(s)
        if len(raw) == 32:
            self._key = Ed25519PrivateKey.from_private_bytes(raw)
        elif len(raw) == 64:
            self._key = Ed25519PrivateKey.from_private_bytes(raw[:32])
            pub = self._key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
            if pub != raw[32:64]:
                raise ValueError("64-byte secret key public suffix does not match derived public key")
        else:
            raise ValueError(f"secret key must be 32 or 64 bytes, got {len(raw)}")

        self.address_lower = address.strip().lower()
        self.account_index = account_index

    @property
    def public_key_hex(self) -> str:
        return self._key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw).hex()

    def sign_raw(self, message: str) -> str:
        return self._key.sign(message.encode("utf-8")).hex()

    def build_place_payload(
        self,
        market_id: int,
        price: Decimal,
        quantity: Decimal,
        tick_size: Decimal,
        step_size: Decimal,
        side: str,
        tif: str,
        reduce_only: bool,
        good_til_time_us: int,
        client_id: str | None,
        timestamp_ns: int,
    ) -> dict[str, Any]:
        p = scale_exact(price, tick_size)
        q = scale_exact(quantity, step_size)
        g = good_til_time_us * 1_000
        payload: dict[str, Any] = {
            "ad": self.address_lower,
            "ai": self.account_index,
            "ct": timestamp_ns,
            "g": g,
            "m": market_id,
            "op": 1,
            "p": p,
            "q": q,
            "r": 1 if reduce_only else 0,
            "s": SIDE_MAP[side.upper()],
            "t": TIF_MAP[tif.upper()],
            "v": 1,
        }
        if client_id:
            payload["c"] = client_id
        return payload

    def build_cancel_payload(
        self,
        market_id: int,
        order_id: str | None,
        client_id: str | None,
        timestamp_ns: int,
    ) -> dict[str, Any]:
        has_oid = bool(order_id)
        has_cid = bool(client_id)
        if has_oid == has_cid:
            raise ValueError("cancelOrder requires either order_id or client_id, not both or neither")
        payload: dict[str, Any] = {
            "ad": self.address_lower,
            "ai": self.account_index,
            "ct": timestamp_ns,
            "m": market_id,
            "op": 2,
            "v": 1,
        }
        if has_oid:
            payload["id"] = order_id
        if has_cid:
            payload["c"] = client_id
        return payload

    def sign_scheme1(self, payload: dict[str, Any]) -> tuple[str, str]:
        canon = canonical_json(payload)
        return canon, self.sign_raw(canon)

    def sign_scheme2(self, timestamp_ns: int, action: str, body: dict[str, Any] | None = None) -> tuple[str, str]:
        preimage = f"{timestamp_ns}{action}"
        if body is not None:
            preimage += canonical_json(body)
        return preimage, self.sign_raw(preimage)


async def fetch_arcus_markets(
    symbols: set[str] | None = None,
    rest_base: str = "https://api.arcus.xyz",
) -> dict[str, MarketSpec]:
    async with httpx.AsyncClient(timeout=15.0) as client:
        resp = await client.get(f"{rest_base.rstrip('/')}/v1/markets")
        resp.raise_for_status()
        data = resp.json()

    specs: dict[str, MarketSpec] = {}
    for m in data.get("markets", []):
        display = str(m.get("marketDisplayName") or "")
        base = display.split("-")[0].split("/")[0].strip().upper()
        if not base:
            continue
        if symbols is not None and base not in symbols:
            continue
        specs[base] = MarketSpec(
            venue="arcus",
            symbol=base,
            market_id=int(m["marketId"]),
            display_name=display,
            tick_size=Decimal(str(m["tickSize"])),
            step_size=Decimal(str(m["stepSize"])),
            min_order_size=Decimal(str(m.get("minOrderSize") or m["stepSize"])),
            min_order_notional=Decimal(str(m.get("minOrderNotional") or "0")),
        )
    return specs


@dataclass
class _OrderWaiter:
    client_id: str
    requested_qty: Decimal
    sent_monotonic: float
    ack_event: asyncio.Event
    done_event: asyncio.Event
    ack_status: int = 0
    ack_rtt_ms: float = 0.0
    ack_raw: dict[str, Any] | None = None
    terminal_status: str = ""
    rejection_reason: str = ""
    order_id: str = ""
    expected_filled_qty: Decimal | None = None
    fills: list[dict[str, Any]] | None = None
    first_fill_ts_ns: int = 0
    first_fill_ts_estimated: bool = True
    ack_ts_ns: int = 0
    terminal_ts_ns: int = 0

    def __post_init__(self) -> None:
        if self.fills is None:
            self.fills = []

    def summed_filled_qty(self) -> Decimal:
        total = Decimal("0")
        for f in self.fills or []:
            total += Decimal(str(f.get("size") or "0"))
        return total


class ArcusClient:
    """
    Single-connection async Arcus WS client for:
    - Public l2Orderbook BBO + L2 depth streaming with disconnect/invalidation tracking
    - Private orders / userFills / positions / account streaming (when credentials provided)
    - Signed WS `post` placeOrder (IOC / ALO) & cancelOrder with exact stage timings & fill tracking
    """

    def __init__(
        self,
        specs: dict[str, MarketSpec],
        creds: ArcusCredentials | None = None,
        on_book: Callable[[BookTop], None] | None = None,
        ws_url: str | None = None,
        fill_grace_s: float = 0.25,
        on_book_invalidated: Callable[[str, str | None, str], None] | None = None,
        on_private_event: Callable[[str, str, dict[str, Any]], None] | None = None,
    ) -> None:
        self.specs = specs
        self.display_to_sym = {s.display_name: sym for sym, s in specs.items()}
        self.mid_to_sym = {s.market_id: sym for sym, s in specs.items()}
        self.creds = creds
        self.signer: ArcusSigner | None = None
        if creds is not None:
            self.signer = ArcusSigner(creds.api_secret, creds.address, creds.account_index)
            if self.signer.public_key_hex.lower() != creds.api_key.lower():
                raise ValueError("ARCUS_API_KEY does not match ARCUS_API_SECRET public key")
        self.ws_url = ws_url or (creds.ws_url if creds else "wss://api.arcus.xyz/v1/ws")
        self.on_book = on_book
        self.on_book_invalidated = on_book_invalidated
        self.on_private_event = on_private_event
        self.fill_grace_s = fill_grace_s

        self.books: dict[str, BookTop] = {}
        self._book_versions: dict[str, int] = {}
        self._waiting_snapshot: set[str] = set(specs.keys())
        self.positions: dict[int, Decimal] = {}
        self.account_equity: Decimal | None = None
        self.free_collateral: Decimal | None = None
        self.positions_synced = asyncio.Event()
        self.connected = asyncio.Event()

        self._ws: Any = None
        self._task: asyncio.Task[None] | None = None
        self._stop = False
        self._req_id = 0
        self._req_to_waiter: dict[int, _OrderWaiter] = {}
        self._cid_to_waiter: dict[str, _OrderWaiter] = {}
        self._seen_trade_ids: set[str] = set()
        self._send_lock = asyncio.Lock()

    def is_book_healthy(self, symbol: str) -> bool:
        if not self.connected.is_set() or symbol in self._waiting_snapshot:
            return False
        bk = self.books.get(symbol)
        return bk is not None and bk.valid

    def _invalidate_all(self, reason: str) -> None:
        self.books.clear()
        self._waiting_snapshot = set(self.specs.keys())
        if self.on_book_invalidated is not None:
            self.on_book_invalidated("arcus", None, reason)

    def _invalidate_symbol(self, sym: str, reason: str) -> None:
        self.books.pop(sym, None)
        self._waiting_snapshot.add(sym)
        if self.on_book_invalidated is not None:
            self.on_book_invalidated("arcus", sym, reason)

    async def start(self) -> None:
        self._stop = False
        self._task = asyncio.create_task(self._run_loop(), name="arcus-ws")
        await asyncio.wait_for(self.connected.wait(), timeout=20.0)

    async def close(self) -> None:
        self._stop = True
        if self._ws is not None:
            try:
                await self._ws.close()
            except Exception:
                pass
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def _send_json(self, obj: dict[str, Any]) -> None:
        async with self._send_lock:
            if self._ws is None:
                raise RuntimeError("Arcus WS not connected")
            await self._ws.send(json.dumps(obj, separators=(",", ":")))

    async def _run_loop(self) -> None:
        backoff = 0.5
        while not self._stop:
            self._waiting_snapshot = set(self.specs.keys())
            try:
                async with websockets.connect(
                    self.ws_url,
                    ping_interval=15,
                    ping_timeout=10,
                    max_size=4 * 1024 * 1024,
                ) as ws:
                    self._ws = ws
                    backoff = 0.5
                    for spec in self.specs.values():
                        await self._send_json(
                            {"type": "subscribe", "channel": "l2Orderbook", "id": spec.display_name}
                        )
                    if self.creds is not None:
                        for sub in (
                            {
                                "type": "subscribe",
                                "channel": "orders",
                                "id": self.creds.address,
                                "accountIndex": self.creds.account_index,
                                "nRecentClosed": 20,
                            },
                            {
                                "type": "subscribe",
                                "channel": "userFills",
                                "id": self.creds.address,
                                "accountIndex": self.creds.account_index,
                                "nFills": 50,
                            },
                            {
                                "type": "subscribe",
                                "channel": "positions",
                                "id": self.creds.address,
                                "accountIndex": self.creds.account_index,
                            },
                            {
                                "type": "subscribe",
                                "channel": "account",
                                "id": self.creds.address,
                                "accountIndex": self.creds.account_index,
                            },
                        ):
                            await self._send_json(sub)
                    self.connected.set()
                    log.info("Arcus WS connected (%d markets, auth=%s)", len(self.specs), self.creds is not None)

                    async for raw in ws:
                        self._handle_msg(json.loads(raw))
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self.connected.clear()
                self._ws = None
                self._invalidate_all("ws_disconnected")
                if self._stop:
                    break
                log.warning("Arcus WS disconnected: %s; reconnecting in %.1fs", exc, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2.0, 10.0)

    def _handle_msg(
        self,
        msg: dict[str, Any],
        recv_ns: int | None = None,
        recv_mono_ns: int | None = None,
    ) -> None:
        recv_wall = now_ns() if recv_ns is None else recv_ns
        recv_mono = mono_ns() if recv_mono_ns is None else recv_mono_ns
        ch = msg.get("channel")

        # 1. RPC ack (no channel, integer id)
        if ch is None and "id" in msg:
            try:
                req_id = int(msg["id"])
            except (TypeError, ValueError):
                return
            w = self._req_to_waiter.pop(req_id, None)
            if w is not None:
                w.ack_ts_ns = recv_wall
                w.ack_rtt_ms = (time.monotonic() - w.sent_monotonic) * 1000.0
                w.ack_status = int(msg.get("status") or 0)
                w.ack_raw = msg
                w.ack_event.set()
                if w.ack_status not in (200, 202):
                    w.terminal_ts_ns = recv_wall
                    w.terminal_status = f"HTTP_{w.ack_status}"
                    w.rejection_reason = str(msg.get("error") or msg.get("message") or msg)
                    w.done_event.set()
            return

        mtype = msg.get("type")
        contents = msg.get("contents") or {}

        # 2. Public L2 orderbook
        if ch == "l2Orderbook" and mtype in ("subscribed", "channel_data"):
            sym = self.display_to_sym.get(str(msg.get("id") or ""))
            if not sym:
                return
            bids = contents.get("bids") or []
            asks = contents.get("asks") or []
            if not bids or not asks:
                self._invalidate_symbol(sym, "empty_side")
                return
            parsed_bids: list[tuple[float, float]] = []
            parsed_asks: list[tuple[float, float]] = []
            had_bad_level = False
            for raw_side, target in ((bids, parsed_bids), (asks, parsed_asks)):
                for lvl in raw_side:
                    if not isinstance(lvl, (list, tuple)) or len(lvl) < 2:
                        had_bad_level = True
                        continue
                    try:
                        px, qty = float(lvl[0]), float(lvl[1])
                    except (TypeError, ValueError):
                        had_bad_level = True
                        continue
                    if not (math.isfinite(px) and math.isfinite(qty)) or px <= 0.0 or qty <= 0.0:
                        had_bad_level = True
                        continue
                    target.append((px, qty))
            if not parsed_bids or not parsed_asks:
                reason = "zero_or_invalid_level" if had_bad_level else "empty_side"
                self._invalidate_symbol(sym, reason)
                return
            parsed_bids.sort(key=lambda x: x[0], reverse=True)
            parsed_asks.sort(key=lambda x: x[0])
            bids_l2 = tuple(parsed_bids[:10])
            asks_l2 = tuple(parsed_asks[:10])
            bid_p, bid_q = bids_l2[0]
            ask_p, ask_q = asks_l2[0]
            exch_ts_ns = _to_ns(contents.get("timestamp"))
            ver = self._book_versions.get(sym, 0) + 1
            bt = BookTop(
                venue="arcus",
                symbol=sym,
                bid=bid_p,
                bid_sz=bid_q,
                ask=ask_p,
                ask_sz=ask_q,
                local_ts_ns=recv_wall,
                exch_ts_ns=exch_ts_ns,
                mono_ts_ns=recv_mono,
                version=ver,
                bids=bids_l2,
                asks=asks_l2,
            )
            if bt.valid:
                self._waiting_snapshot.discard(sym)
                self._book_versions[sym] = ver
                self.books[sym] = bt
                if self.on_book is not None:
                    self.on_book(bt)
            else:
                self._invalidate_symbol(sym, "invalid_or_crossed_book")
            return

        # 3. Private positions
        if ch == "positions" and mtype in ("subscribed", "channel_data"):
            pos_raw = contents.get("positions", contents)
            items = pos_raw.values() if isinstance(pos_raw, dict) else (pos_raw if isinstance(pos_raw, list) else [])
            for item in items:
                if not isinstance(item, dict) or "marketId" not in item:
                    continue
                mid = int(item["marketId"])
                sz = Decimal(str(item.get("size") or "0"))
                side_str = str(item.get("side") or "FLAT").upper()
                if side_str == "SHORT":
                    sz = -abs(sz)
                elif side_str == "LONG":
                    sz = abs(sz)
                else:
                    sz = Decimal("0")
                self.positions[mid] = sz
            self.positions_synced.set()
            return

        # 4. Private account
        if ch == "account" and mtype in ("subscribed", "channel_data"):
            acct = contents.get("account", contents)
            if isinstance(acct, dict):
                if "equity" in acct and acct["equity"] is not None:
                    self.account_equity = Decimal(str(acct["equity"]))
                if "freeCollateral" in acct and acct["freeCollateral"] is not None:
                    self.free_collateral = Decimal(str(acct["freeCollateral"]))
            return

        # 5. Private userFills (attribute snapshot fills too if a live waiter matches clientId!)
        if ch == "userFills" and mtype in ("subscribed", "channel_data"):
            fills = contents.get("fills") if isinstance(contents, dict) else contents
            if not isinstance(fills, list):
                fills = [contents] if isinstance(contents, dict) and "tradeId" in contents else []
            for f in fills:
                if not isinstance(f, dict):
                    continue
                tid = str(f.get("tradeId") or "")
                if tid and tid in self._seen_trade_ids:
                    continue
                if tid:
                    self._seen_trade_ids.add(tid)
                cid = str(f.get("clientId") or "")
                if self.on_private_event is not None:
                    self.on_private_event("arcus", "fill", {
                        "trade_id": tid,
                        "order_id": str(f.get("orderId") or ""),
                        "client_id": cid,
                        "size": str(f.get("size") or "0"),
                        "price": str(f.get("price") or "0"),
                        "fee": str(f.get("fee") or "0"),
                        "remaining_size": str(f.get("remainingSize") or ""),
                        "recv_ts_ns": recv_wall,
                    })
                w = self._cid_to_waiter.get(cid)
                if w is None:
                    continue
                w.fills.append(f)
                if w.first_fill_ts_ns == 0 and Decimal(str(f.get("size") or "0")) > 0:
                    f_ts = _to_ns(f.get("timestamp") or f.get("createdAt"))
                    if f_ts > 0:
                        w.first_fill_ts_ns = f_ts
                        w.first_fill_ts_estimated = False
                    else:
                        w.first_fill_ts_ns = recv_wall
                        w.first_fill_ts_estimated = True
                if not w.order_id and f.get("orderId"):
                    w.order_id = str(f["orderId"])
                rem = Decimal(str(f.get("remainingSize") or "0"))
                if rem == 0 or w.summed_filled_qty() >= w.requested_qty:
                    w.terminal_ts_ns = w.terminal_ts_ns or recv_wall
                    w.terminal_status = "FILLED"
                    w.done_event.set()
            return

        # 6. Private orders (attribute snapshot recentClosedOrders too if a live waiter matches!)
        if ch == "orders" and mtype in ("subscribed", "channel_data"):
            records: list[dict[str, Any]] = []
            if isinstance(contents, dict):
                for key in ("openOrders", "recentClosedOrders", "orders"):
                    val = contents.get(key)
                    if isinstance(val, list):
                        records.extend(val)
                if "orderId" in contents or "clientId" in contents:
                    records.append(contents)
            elif isinstance(contents, list):
                records.extend(contents)
            for rec in records:
                if not isinstance(rec, dict):
                    continue
                cid = str(rec.get("clientId") or "")
                st = str(rec.get("status") or "").upper()
                reason = str(
                    rec.get("rejectionReason")
                    or rec.get("cancelReason")
                    or rec.get("reason")
                    or ""
                )
                if self.on_private_event is not None:
                    self.on_private_event("arcus", "order", {
                        "order_id": str(rec.get("orderId") or ""),
                        "client_id": cid,
                        "status": st,
                        "cancel_reason": reason,
                        "original_size": str(rec.get("originalSize") or ""),
                        "remaining_size": str(rec.get("remainingSize") or ""),
                        "recv_ts_ns": recv_wall,
                    })
                w = self._cid_to_waiter.get(cid)
                if w is None:
                    continue
                if rec.get("orderId"):
                    w.order_id = str(rec["orderId"])
                if rec.get("originalSize") is not None and rec.get("remainingSize") is not None:
                    try:
                        orig = Decimal(str(rec["originalSize"]))
                        rem = Decimal(str(rec["remainingSize"]))
                        w.expected_filled_qty = max(Decimal("0"), orig - rem)
                    except Exception:
                        pass
                if st in ("FILLED", "CANCELED", "CANCELLED", "EXPIRED", "REJECTED", "CLOSED"):
                    w.terminal_ts_ns = w.terminal_ts_ns or recv_wall
                    w.terminal_status = st
                    if reason:
                        w.rejection_reason = reason
                    w.done_event.set()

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
        if self.creds is None or self.signer is None:
            raise RuntimeError("ArcusClient has no credentials configured")
        t_enter = time.monotonic()
        timings: dict[str, float] = {}
        timeline_ns: dict[str, int] = {"place_enter_ns": now_ns()}
        spec = self.specs[symbol]
        side_u = side.upper()
        tif_u = tif.upper()
        cid = f"open-{symbol.lower()}-{uuid.uuid4().hex[:12]}"
        ts_ns = now_ns()
        if self.creds.env == "mainnet" and GOOD_TIL_AHEAD_US <= 31 * 86_400 * 1_000_000:
            raise ValueError("Arcus mainnet expiry requires a full month plus clock margin")
        good_til_us = (ts_ns // 1_000) + GOOD_TIL_AHEAD_US

        timeline_ns["sign_start_ns"] = now_ns()
        t_sign0 = time.monotonic()
        sign_payload = self.signer.build_place_payload(
            market_id=spec.market_id,
            price=price,
            quantity=quantity,
            tick_size=spec.tick_size,
            step_size=spec.step_size,
            side=side_u,
            tif=tif_u,
            reduce_only=reduce_only,
            good_til_time_us=good_til_us,
            client_id=cid,
            timestamp_ns=ts_ns,
        )
        _, sig = self.signer.sign_scheme1(sign_payload)
        timeline_ns["sign_done_ns"] = now_ns()
        timings["sign_ms"] = round((time.monotonic() - t_sign0) * 1000.0, 3)

        body: dict[str, Any] = {
            "address": self.creds.address,
            "accountIndex": self.creds.account_index,
            "marketId": spec.market_id,
            "orderSide": side_u,
            "orderType": "LIMIT",
            "quantity": dec_str(quantity),
            "price": dec_str(price),
            "timeInForce": tif_u,
            "goodTilTime": str(good_til_us),
            "timestamp": ts_ns,
            "clientId": cid,
        }
        if reduce_only:
            body["reduceOnly"] = True

        pre_pos = self.positions.get(spec.market_id, Decimal("0"))
        self._req_id += 1
        req_id = self._req_id
        send_start = time.monotonic()
        waiter = _OrderWaiter(
            client_id=cid,
            requested_qty=quantity,
            sent_monotonic=send_start,
            ack_event=asyncio.Event(),
            done_event=asyncio.Event(),
        )
        self._req_to_waiter[req_id] = waiter
        self._cid_to_waiter[cid] = waiter

        envelope = {
            "type": "post",
            "id": req_id,
            "request": {
                "type": "placeOrder",
                "payload": body,
                "apiKey": self.signer.public_key_hex,
                "timestamp": str(ts_ns),
                "signature": sig,
            },
        }
        try:
            timeline_ns["ws_send_start_ns"] = now_ns()
            t_send0 = time.monotonic()
            await self._send_json(envelope)
            timeline_ns["ws_send_done_ns"] = now_ns()
            timings["send_ms"] = round((time.monotonic() - t_send0) * 1000.0, 3)

            if tif_u == "ALO":
                await asyncio.wait_for(waiter.ack_event.wait(), timeout=timeout_s)
                if waiter.ack_ts_ns:
                    timeline_ns["ws_ack_ns"] = waiter.ack_ts_ns
                timeline_ns["done_ns"] = now_ns()
                status = "ACKED" if waiter.ack_status in (200, 202) else "REJECTED"
                timings["ack_rtt_ms"] = round(waiter.ack_rtt_ms, 2)
                timings["total_ms"] = round((time.monotonic() - t_enter) * 1000.0, 2)
                return OrderExecutionResult(
                    venue="arcus",
                    symbol=symbol,
                    side=side_u,
                    requested_qty=quantity,
                    limit_price=price,
                    filled_qty=Decimal("0"),
                    avg_price=Decimal("0"),
                    fee_usd=Decimal("0"),
                    status=status,
                    order_id=waiter.order_id,
                    client_id=cid,
                    ack_rtt_ms=waiter.ack_rtt_ms,
                    fill_rtt_ms=waiter.ack_rtt_ms,
                    expected_ref_price=expected_ref_price,
                    error=waiter.rejection_reason,
                    raw=waiter.ack_raw or {},
                    exchange_status=waiter.terminal_status or status,
                    cancel_reason=waiter.rejection_reason,
                    terminal_basis="alo_ack",
                    timings_ms=timings,
                    timeline_ns=timeline_ns,
                )

            timed_out = False
            try:
                await asyncio.wait_for(waiter.done_event.wait(), timeout=timeout_s)
            except asyncio.TimeoutError:
                timed_out = True

            # Grace period after ANY terminal event (FILLED, CANCELED, EXPIRED, CLOSED)
            # so late userFills frames arriving after the orders frame are captured!
            if not timed_out and waiter.ack_status in (0, 200, 202) and waiter.terminal_status != "REJECTED":
                target_qty = waiter.expected_filled_qty if waiter.expected_filled_qty is not None else quantity
                grace_deadline = time.monotonic() + self.fill_grace_s
                while time.monotonic() < grace_deadline:
                    if waiter.summed_filled_qty() >= target_qty and target_qty > 0:
                        break
                    await asyncio.sleep(0.02)

            now_mono = time.monotonic()
            if waiter.ack_ts_ns:
                timeline_ns["ws_ack_ns"] = waiter.ack_ts_ns
            if waiter.terminal_ts_ns:
                timeline_ns["ws_terminal_ns"] = waiter.terminal_ts_ns
            timeline_ns["done_ns"] = now_ns()
            fill_rtt_ms = (now_mono - waiter.sent_monotonic) * 1000.0
            timings["ack_rtt_ms"] = round(waiter.ack_rtt_ms, 2)
            timings["terminal_ms"] = round(fill_rtt_ms, 2)
            timings["total_ms"] = round((now_mono - t_enter) * 1000.0, 2)

            filled_qty = Decimal("0")
            notional = Decimal("0")
            fee_usd = Decimal("0")
            for f in waiter.fills or []:
                sz = Decimal(str(f.get("size") or "0"))
                px = Decimal(str(f.get("price") or "0"))
                filled_qty += sz
                notional += sz * px
                fee_usd += Decimal(str(f.get("fee") or "0"))
            avg_px = (notional / filled_qty) if filled_qty > 0 else Decimal("0")

            # Cross-check against positions channel delta if timed out or fill sum disagrees with order record
            signed_dir = Decimal("1") if side_u == "BUY" else Decimal("-1")
            pos_delta_known: Decimal | None = (
                (self.positions.get(spec.market_id, pre_pos) - pre_pos) * signed_dir
                if self.positions_synced.is_set()
                else None
            )
            mismatch = (
                waiter.expected_filled_qty is not None and filled_qty != waiter.expected_filled_qty
            ) or (pos_delta_known is not None and pos_delta_known > filled_qty)

            if waiter.ack_status not in (0, 200, 202) or waiter.terminal_status == "REJECTED":
                status = "REJECTED"
                terminal_basis = f"ws_reject({waiter.terminal_status or waiter.ack_status})"
            elif timed_out:
                status = "UNKNOWN"
                terminal_basis = "ws_terminal_timeout"
            elif mismatch:
                status = "UNKNOWN"
                terminal_basis = "ws_fill_or_pos_mismatch"
            elif filled_qty >= quantity:
                status = "FILLED"
                terminal_basis = "ws_fills+orders"
            elif filled_qty > 0:
                status = "PARTIAL"
                terminal_basis = "ws_fills+orders"
            else:
                status = "UNFILLED"
                terminal_basis = f"ws_orders_terminal({waiter.terminal_status or 'UNFILLED'})"

            slip = compute_slippage_bps(side_u, expected_ref_price, float(avg_px)) if filled_qty > 0 else 0.0
            return OrderExecutionResult(
                venue="arcus",
                symbol=symbol,
                side=side_u,
                requested_qty=quantity,
                limit_price=price,
                filled_qty=filled_qty,
                avg_price=avg_px,
                fee_usd=fee_usd,
                status=status,
                order_id=waiter.order_id,
                client_id=cid,
                ack_rtt_ms=waiter.ack_rtt_ms,
                fill_rtt_ms=fill_rtt_ms,
                expected_ref_price=expected_ref_price,
                slippage_bps=slip,
                error=waiter.rejection_reason or ("timeout_or_fill_mismatch" if status == "UNKNOWN" else ""),
                raw=waiter.ack_raw or {},
                exchange_status=waiter.terminal_status or status,
                cancel_reason=waiter.rejection_reason,
                pos_delta=pos_delta_known,
                terminal_basis=terminal_basis,
                first_fill_ts_ns=waiter.first_fill_ts_ns,
                first_fill_ts_estimated=waiter.first_fill_ts_estimated,
                timings_ms=timings,
                timeline_ns=timeline_ns,
            )
        finally:
            self._req_to_waiter.pop(req_id, None)
            self._cid_to_waiter.pop(cid, None)

    async def cancel_by_client_id(self, symbol: str, client_id: str, timeout_s: float = 5.0) -> tuple[int, float]:
        if self.creds is None or self.signer is None:
            raise RuntimeError("ArcusClient has no credentials configured")
        spec = self.specs[symbol]
        ts_ns = now_ns()
        sign_payload = self.signer.build_cancel_payload(
            market_id=spec.market_id,
            order_id=None,
            client_id=client_id,
            timestamp_ns=ts_ns,
        )
        _, sig = self.signer.sign_scheme1(sign_payload)
        body = {
            "address": self.creds.address,
            "accountIndex": self.creds.account_index,
            "marketId": spec.market_id,
            "kind": "clientId",
            "clientId": client_id,
            "timestamp": ts_ns,
        }
        self._req_id += 1
        req_id = self._req_id
        waiter = _OrderWaiter(
            client_id=client_id,
            requested_qty=Decimal("0"),
            sent_monotonic=time.monotonic(),
            ack_event=asyncio.Event(),
            done_event=asyncio.Event(),
        )
        self._req_to_waiter[req_id] = waiter
        envelope = {
            "type": "post",
            "id": req_id,
            "request": {
                "type": "cancelOrder",
                "payload": body,
                "apiKey": self.signer.public_key_hex,
                "timestamp": str(ts_ns),
                "signature": sig,
            },
        }
        try:
            await self._send_json(envelope)
            await asyncio.wait_for(waiter.ack_event.wait(), timeout=timeout_s)
            return waiter.ack_status, waiter.ack_rtt_ms
        finally:
            self._req_to_waiter.pop(req_id, None)
