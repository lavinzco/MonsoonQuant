"""Minimal async RISEx client: WS incremental orderbook + risex SDK EIP-712 execution."""
from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import time
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Callable

import httpx
import websockets

from common import (
    BookTop,
    MarketSpec,
    OrderExecutionResult,
    compute_slippage_bps,
    mono_ns,
    now_ns,
    scale_exact,
)

log = logging.getLogger("risex_client")

RISEX_REST_URL = "https://api.rise.trade"
RISEX_WS_URL = "wss://ws.rise.trade/ws"
_TERMINAL_ORDER_STATUSES = {"FILLED", "CANCELED", "CANCELLED", "EXPIRED", "REJECTED", "CLOSED"}


def _to_ns(ts_raw: Any) -> int:
    if ts_raw is None:
        return 0
    try:
        v = int(ts_raw)
    except (TypeError, ValueError):
        return 0
    if v <= 0:
        return 0
    if v < 10**11:       # seconds
        return v * 1_000_000_000
    if v < 10**14:       # milliseconds
        return v * 1_000_000
    if v < 10**17:       # microseconds
        return v * 1_000
    return v             # nanoseconds


@dataclass(frozen=True)
class RiseXCredentials:
    account_address: str | None = None
    signer_private_key: str | None = None
    main_private_key: str | None = None
    base_url: str = RISEX_REST_URL

    @classmethod
    def from_env(cls) -> "RiseXCredentials":
        acct = os.environ.get("RISEX_ACCOUNT_ADDRESS", "").strip() or None
        signer = os.environ.get("RISEX_SIGNER_PRIVATE_KEY", "").strip() or None
        main_pk = os.environ.get("RISEX_PRIVATE_KEY", "").strip() or None
        base_url = os.environ.get("RISEX_BASE_URL", RISEX_REST_URL).strip() or RISEX_REST_URL
        if not main_pk and not (acct and signer):
            raise ValueError(
                "Set either (RISEX_ACCOUNT_ADDRESS + RISEX_SIGNER_PRIVATE_KEY) or RISEX_PRIVATE_KEY"
            )
        return cls(
            account_address=acct,
            signer_private_key=signer,
            main_private_key=main_pk,
            base_url=base_url,
        )


def _extract_base(m: dict[str, Any]) -> str:
    cfg = m.get("config") if isinstance(m.get("config"), dict) else {}
    raw = str(
        cfg.get("name")
        or m.get("display_name")
        or m.get("base_asset_symbol")
        or m.get("underlying")
        or ""
    ).strip()
    if not raw:
        return ""
    return raw.split("/")[0].split("-")[0].strip().upper()


async def fetch_risex_markets(
    symbols: set[str] | None = None,
    base_url: str = RISEX_REST_URL,
) -> dict[str, MarketSpec]:
    async with httpx.AsyncClient(timeout=15.0, headers={"accept": "application/json"}) as client:
        resp = await client.get(f"{base_url.rstrip('/')}/v1/markets")
        resp.raise_for_status()
        payload = resp.json()

    specs: dict[str, MarketSpec] = {}
    for m in payload.get("data", {}).get("markets", []):
        if not isinstance(m, dict) or m.get("market_id") is None:
            continue
        base = _extract_base(m)
        if not base:
            continue
        if symbols is not None and base not in symbols:
            continue
        cfg = m.get("config") if isinstance(m.get("config"), dict) else {}
        step_price = cfg.get("step_price") or m.get("step_price") or "0.01"
        step_size = cfg.get("step_size") or m.get("step_size") or "0.001"
        min_size = cfg.get("min_order_size") or m.get("min_order_size") or step_size
        specs[base] = MarketSpec(
            venue="risex",
            symbol=base,
            market_id=int(m["market_id"]),
            display_name=str(m.get("display_name") or cfg.get("name") or base),
            tick_size=Decimal(str(step_price)),
            step_size=Decimal(str(step_size)),
            min_order_size=Decimal(str(min_size)),
            min_order_notional=Decimal("0"),
        )
    return specs


class RiseXExecClient:
    """
    Combines:
    - Direct WS incremental L2 orderbook feed (`wss://ws.rise.trade/ws`) with disconnect/gap invalidation
    - Official `risex` SDK (`RiseXClient`) for EIP-712 signed order placement & fill reconciliation
    """

    def __init__(
        self,
        specs: dict[str, MarketSpec],
        creds: RiseXCredentials | None = None,
        on_book: Callable[[BookTop], None] | None = None,
        ws_url: str = RISEX_WS_URL,
        reconcile_timeout_s: float = 2.5,
        reconcile_poll_s: float = 0.2,
        on_book_invalidated: Callable[[str, str | None, str], None] | None = None,
        on_private_event: Callable[[str, str, dict[str, Any]], None] | None = None,
    ) -> None:
        self.specs = specs
        self.mid_to_sym = {str(s.market_id): sym for sym, s in specs.items()}
        self.creds = creds
        self.on_book = on_book
        self.on_book_invalidated = on_book_invalidated
        self.on_private_event = on_private_event
        self.ws_url = ws_url
        self.reconcile_timeout_s = reconcile_timeout_s
        self.reconcile_poll_s = reconcile_poll_s

        self.books: dict[str, BookTop] = {}
        self._local_books: dict[str, dict[str, dict[float, float]]] = {}
        self._book_versions: dict[str, int] = {}
        self._last_seq: dict[str, int] = {}
        self._waiting_snapshot: set[str] = set(specs.keys())
        self._ws_orders: dict[str, dict[str, Any]] = {}
        self._ws_fills: dict[str, list[dict[str, Any]]] = {}
        self._seen_ws_fill_ids: set[str] = set()
        self._ws_order_waiters: dict[str, asyncio.Event] = {}
        self._ws_positions: dict[int, Decimal] = {}
        self.connected = asyncio.Event()
        self._sdk: Any = None
        # One writer per account. Place and cancel share the same permit bitmap.
        self._nonce_lock = asyncio.Lock()
        self._last_nonce: tuple[int, int] | None = None
        self._account_address: str | None = None
        self._task: asyncio.Task[None] | None = None
        self._stop = False

    def is_book_healthy(self, symbol: str) -> bool:
        if not self.connected.is_set() or symbol in self._waiting_snapshot:
            return False
        bk = self.books.get(symbol)
        return bk is not None and bk.valid

    def _invalidate_all(self, reason: str) -> None:
        self.books.clear()
        self._local_books.clear()
        self._last_seq.clear()
        self._waiting_snapshot = set(self.specs.keys())
        if self.on_book_invalidated is not None:
            self.on_book_invalidated("risex", None, reason)

    def _invalidate_symbol(self, sym: str, mid: str, reason: str) -> None:
        self.books.pop(sym, None)
        self._local_books.pop(mid, None)
        self._last_seq.pop(mid, None)
        self._waiting_snapshot.add(sym)
        if self.on_book_invalidated is not None:
            self.on_book_invalidated("risex", sym, reason)

    @property
    def account_address(self) -> str:
        if not self._account_address:
            raise RuntimeError("RiseXExecClient not authenticated")
        return self._account_address

    async def start(self) -> None:
        if self.creds is not None:
            from risex import RiseXClient

            if self.creds.account_address and self.creds.signer_private_key and not self.creds.main_private_key:
                self._sdk = await RiseXClient.from_signer(
                    account_address=self.creds.account_address,
                    signer_key=self.creds.signer_private_key,
                    base_url=self.creds.base_url,
                )
                self._account_address = self.creds.account_address
            else:
                self._sdk = await RiseXClient.create(
                    private_key=self.creds.main_private_key,
                    signer_key=self.creds.signer_private_key,
                    base_url=self.creds.base_url,
                )
                self._account_address = (
                    self.creds.account_address
                    or getattr(self._sdk, "account_address", None)
                    or getattr(getattr(self._sdk, "_main_wallet", None), "address", None)
                )
            log.info("RISEx SDK authenticated for account %s", self._account_address)

        self._stop = False
        self._task = asyncio.create_task(self._ws_loop(), name="risex-ws")
        await asyncio.wait_for(self.connected.wait(), timeout=20.0)

    async def close(self) -> None:
        self._stop = True
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        if self._sdk is not None:
            try:
                await self._sdk.close()
            except Exception:
                pass

    def _handle_ws_private_orders(self, msg: dict[str, Any], recv_wall: int) -> None:
        data = msg.get("data")
        items = data if isinstance(data, list) else ([data] if isinstance(data, dict) else [])
        for raw in items:
            if not isinstance(raw, dict):
                continue
            oid = str(raw.get("order_id") or raw.get("orderId") or raw.get("id") or "")
            sc_oid = str(raw.get("sc_order_id") or raw.get("scOrderId") or raw.get("wide_order_id") or "")
            tx_hash = str(raw.get("tx_hash") or raw.get("txHash") or "")
            status = str(raw.get("status") or raw.get("order_status") or "").upper()
            cancel_reason = str(
                raw.get("cancel_reason")
                or raw.get("cancellation_reason")
                or raw.get("cancelReason")
                or raw.get("rejection_reason")
                or raw.get("rejectionReason")
                or raw.get("reject_reason")
                or raw.get("reason")
                or ""
            )
            filled_raw = (
                raw.get("filled_size")
                if raw.get("filled_size") is not None
                else raw.get("filledSize", raw.get("executed_size", raw.get("filled_qty")))
            )
            filled_dec: Decimal | None = None
            if filled_raw is not None and filled_raw != "":
                try:
                    filled_dec = Decimal(str(filled_raw))
                except Exception:
                    filled_dec = None
            mid = raw.get("market_id", msg.get("market_id"))
            sym = self.mid_to_sym.get(str(mid), "") if mid is not None else ""
            rec = {
                "order_id": oid,
                "sc_order_id": sc_oid,
                "tx_hash": tx_hash,
                "market_id": mid,
                "symbol": sym,
                "status": status,
                "filled_qty": filled_dec,
                "cancel_reason": cancel_reason,
                "recv_ts_ns": recv_wall,
                "exch_ts_ns": _to_ns(raw.get("timestamp") or raw.get("updated_at") or msg.get("worker_timestamp")),
            }
            for key in (oid, sc_oid):
                if key:
                    self._ws_orders[key] = rec
                    ev = self._ws_order_waiters.get(key)
                    if ev is not None:
                        ev.set()
            if self.on_private_event is not None:
                self.on_private_event("risex", "order", {
                    **rec,
                    "filled_qty": str(filled_dec) if filled_dec is not None else None,
                })

    def _handle_ws_private_fills(self, msg: dict[str, Any], recv_wall: int) -> None:
        data = msg.get("data")
        items = data if isinstance(data, list) else ([data] if isinstance(data, dict) else [])
        for raw in items:
            if not isinstance(raw, dict):
                continue
            fid = str(raw.get("id") or raw.get("trade_id") or raw.get("fill_id") or "")
            if fid and fid in self._seen_ws_fill_ids:
                continue
            if fid:
                self._seen_ws_fill_ids.add(fid)
            oid = str(raw.get("order_id") or raw.get("orderId") or "")
            sc_oid = str(raw.get("sc_order_id") or raw.get("scOrderId") or "")
            sz_raw = raw.get("size") if raw.get("size") is not None else raw.get("quantity", "0")
            px_raw = raw.get("price", "0")
            fee_raw = raw.get("fee", "0")
            try:
                sz = Decimal(str(sz_raw or "0"))
                px = Decimal(str(px_raw or "0"))
                fee = abs(Decimal(str(fee_raw or "0")))
            except Exception:
                continue
            exch_ts_ns = _to_ns(raw.get("time") or raw.get("timestamp") or raw.get("created_at") or msg.get("worker_timestamp"))
            mid = raw.get("market_id", msg.get("market_id"))
            sym = self.mid_to_sym.get(str(mid), "") if mid is not None else ""
            rec = {
                "fill_id": fid,
                "order_id": oid,
                "sc_order_id": sc_oid,
                "market_id": mid,
                "symbol": sym,
                "side": str(raw.get("side") or "").upper(),
                "size": sz,
                "price": px,
                "fee": fee,
                "recv_ts_ns": recv_wall,
                "exch_ts_ns": exch_ts_ns,
            }
            for key in (oid, sc_oid):
                if key:
                    self._ws_fills.setdefault(key, []).append(rec)
                    ev = self._ws_order_waiters.get(key)
                    if ev is not None:
                        ev.set()
            if self.on_private_event is not None:
                self.on_private_event("risex", "fill", {
                    **rec,
                    "size": str(sz),
                    "price": str(px),
                    "fee": str(fee),
                })

    def _handle_ws_private_positions(self, msg: dict[str, Any]) -> None:
        data = msg.get("data")
        items = data if isinstance(data, list) else ([data] if isinstance(data, dict) else [])
        for raw in items:
            if not isinstance(raw, dict) or raw.get("market_id") is None:
                continue
            try:
                mid = int(raw["market_id"])
                sz = Decimal(str(raw.get("size") or "0"))
                side = raw.get("side")
                if isinstance(side, str):
                    signed = sz if side.strip().upper() in ("BUY", "LONG") else -sz
                else:
                    signed = sz if int(side or 0) == 0 else -sz
                self._ws_positions[mid] = signed
            except Exception:
                continue

    def _handle_ws_msg(
        self,
        msg: dict[str, Any],
        recv_ns: int | None = None,
        recv_mono_ns: int | None = None,
    ) -> None:
        recv_wall = now_ns() if recv_ns is None else recv_ns
        recv_mono = mono_ns() if recv_mono_ns is None else recv_mono_ns
        ch = msg.get("channel")
        if ch == "orders":
            self._handle_ws_private_orders(msg, recv_wall)
            return
        if ch == "fills":
            self._handle_ws_private_fills(msg, recv_wall)
            return
        if ch == "positions":
            self._handle_ws_private_positions(msg)
            return
        if ch != "orderbook":
            return
        data = msg.get("data")
        if not isinstance(data, dict):
            return
        raw_mid = msg.get("market_id")
        if raw_mid is None:
            raw_mid = data.get("market_id")
        mid = "" if raw_mid is None else str(raw_mid)
        sym = self.mid_to_sym.get(mid)
        if not sym:
            return

        mtype = msg.get("type")
        is_snap = mtype == "snapshot" or msg.get("method") == "snapshot"
        seq_raw = data.get("sequence")
        if seq_raw is None:
            seq_raw = data.get("seq")
        if seq_raw is None:
            seq_raw = msg.get("sequence")
        seq: int | None = None
        if seq_raw is not None:
            try:
                seq = int(seq_raw)
            except (TypeError, ValueError):
                seq = None

        if not is_snap:
            if mid not in self._local_books or sym in self._waiting_snapshot:
                return
            if mid in self._last_seq:
                if seq is None:
                    log.warning(
                        "RISEx orderbook delta missing sequence on sequenced market %s (prev=%d); waiting for snapshot",
                        sym, self._last_seq[mid],
                    )
                    self._invalidate_symbol(sym, mid, "missing_sequence")
                    return
                prev_seq = self._last_seq[mid]
                if seq <= prev_seq:
                    return
                if seq > prev_seq + 1:
                    log.warning(
                        "RISEx orderbook sequence gap on %s: prev=%d got=%d; waiting for snapshot",
                        sym, prev_seq, seq,
                    )
                    self._invalidate_symbol(sym, mid, "sequence_gap")
                    return
                self._last_seq[mid] = seq
            elif seq is not None:
                self._last_seq[mid] = seq

        # Atomically validate EVERY bid/ask entry in this frame BEFORE mutating `_local_books`
        # or refreshing `self.books[sym]` timestamps. Any malformed/non-numeric/non-finite/
        # non-positive price/negative quantity entry invalidates the symbol until the next clean snapshot.
        parsed_sides: dict[str, list[tuple[float, float]]] = {"bids": [], "asks": []}
        for side_key in ("bids", "asks"):
            raw_levels = data.get(side_key)
            if raw_levels is None:
                continue
            if not isinstance(raw_levels, list):
                self._invalidate_symbol(sym, mid, "zero_or_invalid_level")
                return
            out_side = parsed_sides[side_key]
            for lvl in raw_levels:
                if not isinstance(lvl, dict):
                    self._invalidate_symbol(sym, mid, "zero_or_invalid_level")
                    return
                px_s = lvl.get("price")
                qty_s = lvl.get("quantity")
                if px_s is None or qty_s is None or isinstance(px_s, bool) or isinstance(qty_s, bool):
                    self._invalidate_symbol(sym, mid, "zero_or_invalid_level")
                    return
                try:
                    px, qty = float(px_s), float(qty_s)
                except (TypeError, ValueError):
                    self._invalidate_symbol(sym, mid, "zero_or_invalid_level")
                    return
                if not (math.isfinite(px) and math.isfinite(qty)) or px <= 0.0 or qty < 0.0:
                    self._invalidate_symbol(sym, mid, "zero_or_invalid_level")
                    return
                out_side.append((px, qty))

        if is_snap:
            self._local_books[mid] = {"bids": {}, "asks": {}}
            self._waiting_snapshot.discard(sym)
            if seq is not None:
                self._last_seq[mid] = seq
            else:
                self._last_seq.pop(mid, None)

        book = self._local_books[mid]
        for side_key in ("bids", "asks"):
            side_map = book[side_key]
            for px, qty in parsed_sides[side_key]:
                if qty == 0.0:
                    side_map.pop(px, None)
                else:
                    side_map[px] = qty

        bids = book["bids"]
        asks = book["asks"]
        if not bids or not asks:
            self._invalidate_symbol(sym, mid, "empty_side")
            return
        sorted_bids = sorted(bids.items(), key=lambda x: x[0], reverse=True)
        sorted_asks = sorted(asks.items(), key=lambda x: x[0])
        best_bid, best_bid_sz = sorted_bids[0]
        best_ask, best_ask_sz = sorted_asks[0]
        exch_ts_ns = _to_ns(data.get("timestamp") or data.get("ts") or msg.get("timestamp"))
        ver = self._book_versions.get(sym, 0) + 1
        bt = BookTop(
            venue="risex",
            symbol=sym,
            bid=best_bid,
            bid_sz=best_bid_sz,
            ask=best_ask,
            ask_sz=best_ask_sz,
            local_ts_ns=recv_wall,
            exch_ts_ns=exch_ts_ns,
            mono_ts_ns=recv_mono,
            version=ver,
            bids=tuple(sorted_bids[:10]),
            asks=tuple(sorted_asks[:10]),
        )
        if bt.valid:
            self._book_versions[sym] = ver
            self.books[sym] = bt
            if self.on_book is not None:
                self.on_book(bt)
        else:
            self._invalidate_symbol(sym, mid, "invalid_or_crossed_book")

    async def _try_ws_auth_and_subscribe_private(self, ws: Any, market_ids_int: list[int]) -> None:
        """Subscribe to RISEx private orders/positions (by maker) and best-effort auth_v2 fills."""
        if not self._account_address:
            return
        for ch in ("orders", "positions"):
            await ws.send(
                json.dumps(
                    {
                        "method": "subscribe",
                        "params": {
                            "channel": ch,
                            "market_ids": market_ids_int,
                            "makers": [self._account_address],
                        },
                    }
                )
            )
        signer_key = self.creds.signer_private_key if self.creds else None
        if signer_key and self._sdk is not None:
            try:
                from eth_account import Account
                from risex._signing import WS_AUTH_MESSAGE, sign_ws_auth

                key = signer_key if signer_key.startswith("0x") else "0x" + signer_key
                signer_addr = Account.from_key(key).address
                domain = await self._sdk.info.get_eip712_domain()
                nonce = await self._sdk.info.get_auth_nonce(self._account_address)
                n_hex = "0x" + (nonce[2:] if nonce.startswith("0x") else nonce)
                sig = sign_ws_auth(key, domain, n_hex)
                await ws.send(
                    json.dumps(
                        {
                            "method": "auth_v2",
                            "params": {
                                "account": self._account_address,
                                "signer": signer_addr,
                                "message": WS_AUTH_MESSAGE,
                                "nonce": n_hex,
                                "expiration": int(time.time()) + 365 * 24 * 3600,
                                "signature": sig,
                            },
                        }
                    )
                )
                await ws.send(json.dumps({"method": "subscribe", "params": {"channel": "fills"}}))
                log.info("RISEx WS private channels subscribed (orders, positions, auth_v2+fills)")
            except Exception as exc:
                log.warning("RISEx WS auth_v2/fills subscribe failed (orders/positions still active): %s", exc)
        else:
            log.info("RISEx WS private channels subscribed (orders, positions)")

    async def _ws_loop(self) -> None:
        market_ids_int = [s.market_id for s in self.specs.values()]
        backoff = 0.5
        while not self._stop:
            self._local_books.clear()
            self._last_seq.clear()
            self._waiting_snapshot = set(self.specs.keys())
            try:
                async with websockets.connect(
                    self.ws_url,
                    ping_interval=20,
                    ping_timeout=15,
                    max_size=None,
                ) as ws:
                    backoff = 0.5
                    await ws.send(
                        json.dumps(
                            {
                                "method": "subscribe",
                                "params": {"channel": "orderbook", "market_ids": market_ids_int},
                            }
                        )
                    )
                    await self._try_ws_auth_and_subscribe_private(ws, market_ids_int)
                    self.connected.set()
                    log.info("RISEx WS connected (%d markets)", len(market_ids_int))

                    async for raw in ws:
                        recv_ns = now_ns()
                        recv_mono_ns = mono_ns()
                        self._handle_ws_msg(json.loads(raw), recv_ns=recv_ns, recv_mono_ns=recv_mono_ns)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self.connected.clear()
                self._invalidate_all("ws_disconnected")
                if self._stop:
                    break
                log.warning("RISEx WS disconnected: %s; reconnecting in %.1fs", exc, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2.0, 10.0)

    async def get_balance(self) -> float:
        if self._sdk is None:
            raise RuntimeError("RiseXExecClient not authenticated")
        return float(await self._sdk.info.get_cross_margin_balance(self.account_address))

    async def get_positions(self) -> dict[str, Decimal]:
        if self._sdk is None:
            raise RuntimeError("RiseXExecClient not authenticated")
        pos_list = await self._sdk.info.get_all_positions(self.account_address)
        out: dict[str, Decimal] = {}
        for p in pos_list:
            mid = str(p.market_id) if p.market_id is not None else ""
            sym = self.mid_to_sym.get(mid, f"market_{mid}")
            signed = p.size if p.side == 0 else -p.size
            if signed != 0:
                out[sym] = signed
        return out

    async def _get_signed_position(self, market_id: int) -> Decimal | None:
        """Best-effort signed position query for a single market (+long, -short, 0 flat)."""
        try:
            pos = await self._sdk.info.get_position(self.account_address, market_id)
            if pos is None:
                return Decimal("0")
            return pos.size if pos.side == 0 else -pos.size
        except Exception:
            return None

    async def _query_order_status(self, market_id: int, order_id: str) -> dict[str, Any] | None:
        """Optional order-status lookup when the installed SDK exposes a direct order query."""
        info = getattr(self._sdk, "info", None)
        if info is None:
            return None
        fn = getattr(info, "get_order", None) or getattr(info, "get_order_by_id", None)
        if fn is None:
            return None
        try:
            try:
                rec = await fn(self.account_address, order_id, market_id=market_id)
            except TypeError:
                try:
                    rec = await fn(order_id)
                except TypeError:
                    rec = await fn(self.account_address, order_id)
            if rec is None:
                return None
            if isinstance(rec, dict):
                status = str(rec.get("status") or "").upper()
                filled = rec.get("filled_size") if rec.get("filled_size") is not None else rec.get("filledSize")
                reason = str(rec.get("cancel_reason") or rec.get("cancelReason") or rec.get("rejection_reason") or rec.get("reason") or "")
            else:
                status = str(getattr(rec, "status", "") or "").upper()
                filled = getattr(rec, "filled_size", None)
                if filled is None:
                    filled = getattr(rec, "filled_qty", None)
                reason = str(
                    getattr(rec, "cancel_reason", None)
                    or getattr(rec, "rejection_reason", None)
                    or getattr(rec, "reason", None)
                    or ""
                )
            filled_dec = Decimal(str(filled)) if filled is not None else None
            return {"status": status, "filled_qty": filled_dec, "cancel_reason": reason}
        except Exception:
            return None

    async def _reserve_nonce(self):
        from risex._signing import MAX_BITMAP_INDEX
        from risex.models import NonceState

        # Fetch concurrently, reserve atomically. Never recycle a slot on timeout.
        state = await self._sdk.get_nonce_state()
        anchor, index = int(state.nonce_anchor), state.current_bitmap_index
        if index > MAX_BITMAP_INDEX:
            anchor, index = anchor + 1, 0
        async with self._nonce_lock:
            if self._last_nonce and (anchor, index) <= self._last_nonce:
                anchor, index = self._last_nonce
                index += 1
                if index > MAX_BITMAP_INDEX:
                    anchor, index = anchor + 1, 0
            self._last_nonce = anchor, index
            return NonceState(nonce_anchor=str(anchor), current_bitmap_index=index)

    async def place_order(
        self,
        symbol: str,
        side: str,
        price: Decimal,
        quantity: Decimal,
        tif: str = "IOC",
        reduce_only: bool = False,
        expected_ref_price: float = 0.0,
        timeout_s: float = 8.0,
        post_only: bool = False,
    ) -> OrderExecutionResult:
        if self._sdk is None:
            raise RuntimeError("RiseXExecClient not authenticated")
        from risex import OrderType, Side, TimeInForce
        from risex.exceptions import RiseXAPIError

        spec = self.specs[symbol]
        side_u = side.upper()
        rx_side = Side.LONG if side_u == "BUY" else Side.SHORT
        tif_map = {
            "IOC": TimeInForce.IOC,
            "FOK": TimeInForce.FOK,
            "GTC": TimeInForce.GTC,
            "GTT": TimeInForce.GTT,
            "ALO": TimeInForce.GTC,
        }
        rx_tif = tif_map[tif.upper()]
        is_post_only = post_only or tif.upper() == "ALO"

        size_steps = scale_exact(quantity, spec.step_size)
        price_ticks = scale_exact(price, spec.tick_size)

        t0 = time.monotonic()
        pre_pos: Decimal | None = None
        submitted_at: float | None = None
        timings: dict[str, float] = {}
        timeline_ns: dict[str, int] = {"place_enter_ns": now_ns()}

        async def _timed_nonce():
            timeline_ns["nonce_start_ns"] = now_ns()
            tn0 = time.monotonic()
            try:
                return await self._reserve_nonce()
            finally:
                timeline_ns["nonce_done_ns"] = now_ns()
                timings["nonce_ms"] = round((time.monotonic() - tn0) * 1000.0, 2)

        async def _timed_pos():
            timeline_ns["pos_start_ns"] = now_ns()
            tp0 = time.monotonic()
            try:
                return await self._get_signed_position(spec.market_id)
            finally:
                timeline_ns["pos_done_ns"] = now_ns()
                timings["position_ms"] = round((time.monotonic() - tp0) * 1000.0, 2)

        async def submit():
            nonlocal pre_pos, submitted_at
            t_prep0 = time.monotonic()
            # Independent reads. Never broadcast before a valid position baseline returns.
            if is_post_only:
                nonce = await _timed_nonce()
            else:
                nonce, pre_pos = await asyncio.gather(_timed_nonce(), _timed_pos())
            timings["prepare_parallel_ms"] = round((time.monotonic() - t_prep0) * 1000.0, 2)
            if not is_post_only and pre_pos is None:
                raise RuntimeError("position_baseline_unavailable")
            log.info(
                "RISEx permit %s %s anchor=%s index=%s",
                symbol, side_u, nonce.nonce_anchor, nonce.current_bitmap_index,
            )
            submitted_at = time.monotonic()
            timeline_ns["http_post_start_ns"] = now_ns()
            return await self._sdk.place_order(
                market_id=spec.market_id,
                side=rx_side,
                size_steps=size_steps,
                price_ticks=price_ticks,
                order_type=OrderType.LIMIT,
                time_in_force=rx_tif,
                post_only=is_post_only,
                reduce_only=reduce_only,
                nonce=nonce,
            )

        try:
            res = await asyncio.wait_for(submit(), timeout=timeout_s)
        except Exception as exc:
            timeline_ns["done_ns"] = now_ns()
            total_ms = (time.monotonic() - t0) * 1000.0
            timings["total_ms"] = round(total_ms, 2)
            if submitted_at is not None:
                timings["submit_post_ms"] = round((time.monotonic() - submitted_at) * 1000.0, 2)
            is_nonce_revert = (
                isinstance(exc, RiseXAPIError)
                and exc.status == 400
                and exc.path == "/v1/orders/place"
                and "permit nonce already used or stale" in str(exc.message).lower()
            )
            rejected = submitted_at is None or is_nonce_revert
            # Only an explicit revert or pre-submit abort proves zero fill. Never replay an uncertain POST.
            error = "submit_timeout" if isinstance(exc, asyncio.TimeoutError) else str(exc)
            if submitted_at is None:
                error = "not_submitted: " + error
            if submitted_at is None:
                basis = "not_submitted_no_pos_baseline" if "position_baseline_unavailable" in error else "not_submitted"
                exch_status = "NOT_SUBMITTED"
                cancel_reason = error
            elif is_nonce_revert:
                basis = "nonce_revert_400"
                exch_status = "REJECTED"
                cancel_reason = str(exc.message)
            elif isinstance(exc, asyncio.TimeoutError):
                basis = "submit_timeout"
                exch_status = "UNKNOWN"
                cancel_reason = ""
            else:
                basis = "submit_error"
                exch_status = "UNKNOWN"
                cancel_reason = ""
            log.warning("RISEx %s submit: %s (basis=%s)", symbol, error, basis)
            return OrderExecutionResult(
                venue="risex",
                symbol=symbol,
                side=side_u,
                requested_qty=quantity,
                limit_price=price,
                filled_qty=Decimal("0"),
                avg_price=Decimal("0"),
                fee_usd=Decimal("0"),
                status="REJECTED" if rejected else "UNKNOWN",
                ack_rtt_ms=total_ms,
                fill_rtt_ms=total_ms,
                expected_ref_price=expected_ref_price,
                error=error,
                exchange_status=exch_status,
                cancel_reason=cancel_reason,
                terminal_basis=basis,
                timings_ms=timings,
                timeline_ns=timeline_ns,
            )

        ack_ts = time.monotonic()
        timeline_ns["http_ack_ns"] = now_ns()
        ack_rtt_ms = (ack_ts - t0) * 1000.0
        prep_ms = (submitted_at - t0) * 1000.0 if submitted_at is not None else 0.0
        post_ack_ms = (ack_ts - submitted_at) * 1000.0 if submitted_at is not None else ack_rtt_ms
        timings["submit_post_ms"] = round(post_ack_ms, 2)
        timings["ack_total_ms"] = round(ack_rtt_ms, 2)
        order_id = str(res.order_id)
        tx_hash = str(getattr(res, "tx_hash", None) or "")
        sc_order_id = str(getattr(res, "sc_order_id", None) or "")
        log.info(
            "RISEx %s oid=%s sc_oid=%s tx=%s nonce_ms=%.2f pos_ms=%.2f prepare_ms=%.2f post_ack_ms=%.2f total_ack_ms=%.2f",
            symbol, order_id, sc_order_id, tx_hash,
            timings.get("nonce_ms", 0.0),
            timings.get("position_ms", 0.0),
            prep_ms,
            post_ack_ms,
            ack_rtt_ms,
        )

        if is_post_only:
            timeline_ns["done_ns"] = now_ns()
            timings["total_ms"] = round(ack_rtt_ms, 2)
            return OrderExecutionResult(
                venue="risex",
                symbol=symbol,
                side=side_u,
                requested_qty=quantity,
                limit_price=price,
                filled_qty=Decimal("0"),
                avg_price=Decimal("0"),
                fee_usd=Decimal("0"),
                status="ACKED",
                order_id=order_id,
                ack_rtt_ms=ack_rtt_ms,
                fill_rtt_ms=ack_rtt_ms,
                expected_ref_price=expected_ref_price,
                raw={"tx_hash": tx_hash, "sc_order_id": sc_order_id},
                exchange_status="ACKED",
                terminal_basis="post_only_ack",
                timings_ms=timings,
                tx_hash=tx_hash,
                sc_order_id=sc_order_id,
                timeline_ns=timeline_ns,
            )

        # Reconcile IOC fill across bounded deadline using WS private orders/fills + REST trades + position delta.
        signed_dir = Decimal("1") if side_u == "BUY" else Decimal("-1")
        reconcile_t0 = time.monotonic()
        deadline = reconcile_t0 + self.reconcile_timeout_s
        filled_qty = Decimal("0")
        notional = Decimal("0")
        fee_usd = Decimal("0")
        had_query_error = False
        stable_polls = 0
        last_trade_count = -1
        pos_delta: Decimal | None = None
        reconcile_polls = 0
        exchange_status = ""
        cancel_reason = ""
        order_terminal_confirmed = False
        ws_terminal_confirmed = False
        first_fill_ts_ns = 0
        first_fill_ts_estimated = True

        ws_wait_ev = asyncio.Event()
        waiter_keys = [k for k in (order_id, sc_order_id) if k]
        for k in waiter_keys:
            self._ws_order_waiters[k] = ws_wait_ev

        try:
            while True:
                reconcile_polls += 1
                ws_wait_ev.clear()
                try:
                    trades = await self._sdk.info.get_trade_history(
                        self.account_address, limit=50, market_id=spec.market_id
                    )
                    matched = [tr for tr in trades if str(tr.order_id or "") == order_id]
                    cur_qty = Decimal("0")
                    cur_notional = Decimal("0")
                    cur_fee = Decimal("0")
                    for tr in matched:
                        cur_qty += tr.size
                        cur_notional += tr.size * tr.price
                        if tr.fee is not None:
                            cur_fee += abs(tr.fee)
                        if first_fill_ts_ns == 0 and tr.size > 0:
                            tr_ts = _to_ns(getattr(tr, "time", None) or getattr(tr, "timestamp", None) or getattr(tr, "created_at", None))
                            if tr_ts > 0:
                                first_fill_ts_ns = tr_ts
                                first_fill_ts_estimated = False
                            else:
                                first_fill_ts_ns = now_ns()
                                first_fill_ts_estimated = True
                    filled_qty, notional, fee_usd = cur_qty, cur_notional, cur_fee
                    had_query_error = False
                except Exception as exc:
                    had_query_error = True
                    log.warning("RISEx get_trade_history error for order %s: %s", order_id, exc)
                    matched = []

                # Merge WS fills if REST hasn't indexed them yet
                ws_fills_list = self._ws_fills.get(order_id) or (self._ws_fills.get(sc_order_id) if sc_order_id else None) or []
                if ws_fills_list and not had_query_error:
                    ws_qty = sum((f["size"] for f in ws_fills_list), Decimal("0"))
                    if ws_qty > filled_qty:
                        filled_qty = ws_qty
                        notional = sum((f["size"] * f["price"] for f in ws_fills_list), Decimal("0"))
                        fee_usd = sum((f["fee"] for f in ws_fills_list), Decimal("0"))
                        if first_fill_ts_ns == 0 and ws_qty > 0:
                            f0 = ws_fills_list[0]
                            if f0["exch_ts_ns"] > 0:
                                first_fill_ts_ns = f0["exch_ts_ns"]
                                first_fill_ts_estimated = False
                            else:
                                first_fill_ts_ns = f0["recv_ts_ns"]
                                first_fill_ts_estimated = True

                if pre_pos is not None:
                    post_pos = await self._get_signed_position(spec.market_id)
                    if post_pos is not None:
                        pos_delta = (post_pos - pre_pos) * signed_dir

                # Check WS private order status push
                ws_ord = self._ws_orders.get(order_id) or (self._ws_orders.get(sc_order_id) if sc_order_id else None)
                if ws_ord is not None:
                    st_str = ws_ord.get("status", "")
                    if st_str:
                        exchange_status = st_str
                    if ws_ord.get("cancel_reason"):
                        cancel_reason = ws_ord["cancel_reason"]
                    if not tx_hash and ws_ord.get("tx_hash"):
                        tx_hash = ws_ord["tx_hash"]
                    if not sc_order_id and ws_ord.get("sc_order_id"):
                        sc_order_id = ws_ord["sc_order_id"]
                    if st_str in _TERMINAL_ORDER_STATUSES:
                        timeline_ns.setdefault("ws_terminal_ns", ws_ord.get("recv_ts_ns") or now_ns())
                        ord_filled = ws_ord.get("filled_qty")
                        if (
                            not had_query_error
                            and pos_delta is not None
                            and pos_delta == filled_qty
                            and (ord_filled is None or ord_filled == filled_qty)
                        ):
                            ws_terminal_confirmed = True
                            break

                order_info = await self._query_order_status(spec.market_id, order_id)
                if order_info is not None:
                    st_str = order_info.get("status", "")
                    if st_str:
                        exchange_status = st_str
                    if order_info.get("cancel_reason"):
                        cancel_reason = order_info["cancel_reason"]
                    if st_str in _TERMINAL_ORDER_STATUSES:
                        ord_filled = order_info.get("filled_qty")
                        if (
                            not had_query_error
                            and pos_delta is not None
                            and pos_delta == filled_qty
                            and (ord_filled is None or ord_filled == filled_qty)
                        ):
                            order_terminal_confirmed = True
                            break

                # Done immediately if fully filled (and consistent with pos_delta when known)
                if filled_qty >= quantity and (pos_delta is None or pos_delta == filled_qty):
                    break

                # If trade count stabilized across two polls AND agrees with position delta (when known)
                if not had_query_error and len(matched) == last_trade_count and len(matched) > 0:
                    if pos_delta is None or pos_delta == filled_qty:
                        stable_polls += 1
                        if stable_polls >= 1:
                            break
                else:
                    stable_polls = 0
                last_trade_count = len(matched)

                rem_s = deadline - time.monotonic()
                if rem_s <= 0:
                    break
                try:
                    await asyncio.wait_for(ws_wait_ev.wait(), timeout=min(self.reconcile_poll_s, rem_s))
                except asyncio.TimeoutError:
                    pass
        finally:
            for k in waiter_keys:
                self._ws_order_waiters.pop(k, None)

        now_mono = time.monotonic()
        timeline_ns["reconcile_done_ns"] = now_ns()
        fill_rtt_ms = (now_mono - t0) * 1000.0
        timings["reconcile_ms"] = round((now_mono - reconcile_t0) * 1000.0, 2)
        timings["total_ms"] = round(fill_rtt_ms, 2)
        avg_px = (notional / filled_qty) if filled_qty > 0 else Decimal("0")

        # Determine final status safely: never silently return UNFILLED on query error or pos mismatch!
        if had_query_error:
            status = "UNKNOWN"
            err_msg = "trade_history_error_after_ack"
            terminal_basis = "trade_history_error"
        elif pos_delta is not None and pos_delta != filled_qty:
            status = "UNKNOWN"
            err_msg = f"pos_delta_mismatch(pos_delta={pos_delta},trades={filled_qty})"
            terminal_basis = "pos_delta_mismatch"
        elif filled_qty >= quantity:
            status = "FILLED"
            err_msg = ""
            terminal_basis = (
                "ws_order_status+trades+pos_delta" if ws_terminal_confirmed
                else ("order_status+trades+pos_delta" if order_terminal_confirmed else "full_fill")
            )
        elif filled_qty > 0:
            status = "PARTIAL"
            err_msg = ""
            terminal_basis = (
                "ws_order_status+trades+pos_delta" if ws_terminal_confirmed
                else ("order_status+trades+pos_delta" if order_terminal_confirmed else "stable_trades+pos_delta")
            )
        elif pos_delta is None:
            # No trades seen and no position confirmation available -> ambiguous after accepted IOC
            status = "UNKNOWN"
            err_msg = "unconfirmed_zero_fill_no_pos_check"
            terminal_basis = "unconfirmed_zero_fill_no_pos_check"
        else:
            # Both trade_history == 0 AND position delta == 0 (via reliable terminal order or full window)
            status = "UNFILLED"
            err_msg = ""
            terminal_basis = (
                "ws_order_status+trades+pos_delta" if ws_terminal_confirmed
                else ("order_status+trades+pos_delta" if order_terminal_confirmed else "trades+pos_delta_window")
            )

        slip = compute_slippage_bps(side_u, expected_ref_price, float(avg_px)) if filled_qty > 0 else 0.0
        return OrderExecutionResult(
            venue="risex",
            symbol=symbol,
            side=side_u,
            requested_qty=quantity,
            limit_price=price,
            filled_qty=filled_qty,
            avg_price=avg_px,
            fee_usd=fee_usd,
            status=status,
            order_id=order_id,
            ack_rtt_ms=ack_rtt_ms,
            fill_rtt_ms=fill_rtt_ms,
            expected_ref_price=expected_ref_price,
            slippage_bps=slip,
            error=err_msg,
            raw={"tx_hash": tx_hash, "sc_order_id": sc_order_id},
            exchange_status=exchange_status or status,
            cancel_reason=cancel_reason,
            reconcile_polls=reconcile_polls,
            pos_delta=pos_delta,
            terminal_basis=terminal_basis,
            first_fill_ts_ns=first_fill_ts_ns,
            first_fill_ts_estimated=first_fill_ts_estimated,
            timings_ms=timings,
            tx_hash=tx_hash,
            sc_order_id=sc_order_id,
            timeline_ns=timeline_ns,
        )

    async def cancel_order(self, symbol: str, order_id: str) -> float:
        if self._sdk is None:
            raise RuntimeError("RiseXExecClient not authenticated")
        spec = self.specs[symbol]
        t0 = time.monotonic()
        await self._sdk.cancel_order(
            market_id=spec.market_id,
            order_id=order_id,
            nonce=await self._reserve_nonce(),
        )
        return (time.monotonic() - t0) * 1000.0
