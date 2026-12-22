"""Minimal async RISEx client: WS incremental orderbook + risex SDK EIP-712 execution."""
from __future__ import annotations

import asyncio
import json
import logging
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
    now_ns,
    scale_exact,
)

log = logging.getLogger("risex_client")

RISEX_REST_URL = "https://api.rise.trade"
RISEX_WS_URL = "wss://ws.rise.trade/ws"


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
    - Direct WS incremental L2 orderbook feed (`wss://ws.rise.trade/ws`)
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
    ) -> None:
        self.specs = specs
        self.mid_to_sym = {str(s.market_id): sym for sym, s in specs.items()}
        self.creds = creds
        self.on_book = on_book
        self.ws_url = ws_url
        self.reconcile_timeout_s = reconcile_timeout_s
        self.reconcile_poll_s = reconcile_poll_s

        self.books: dict[str, BookTop] = {}
        self.connected = asyncio.Event()
        self._sdk: Any = None
        # One writer per account. Place and cancel share the same permit bitmap.
        self._nonce_lock = asyncio.Lock()
        self._last_nonce: tuple[int, int] | None = None
        self._account_address: str | None = None
        self._task: asyncio.Task[None] | None = None
        self._stop = False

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

    async def _ws_loop(self) -> None:
        market_ids_int = [s.market_id for s in self.specs.values()]
        backoff = 0.5
        while not self._stop:
            local_books: dict[str, dict[str, dict[float, float]]] = {}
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
                    self.connected.set()
                    log.info("RISEx WS connected (%d markets)", len(market_ids_int))

                    async for raw in ws:
                        recv_ns = now_ns()
                        msg = json.loads(raw)
                        if msg.get("channel") != "orderbook":
                            continue
                        data = msg.get("data")
                        if not isinstance(data, dict):
                            continue
                        raw_mid = msg.get("market_id")
                        if raw_mid is None:
                            raw_mid = data.get("market_id")
                        mid = "" if raw_mid is None else str(raw_mid)
                        sym = self.mid_to_sym.get(mid)
                        if not sym:
                            continue

                        mtype = msg.get("type")
                        is_snap = mtype == "snapshot" or msg.get("method") == "snapshot"
                        if is_snap:
                            local_books[mid] = {"bids": {}, "asks": {}}
                        elif mid not in local_books:
                            continue

                        book = local_books[mid]
                        for side_key in ("bids", "asks"):
                            side_map = book[side_key]
                            for lvl in data.get(side_key) or []:
                                px_s = lvl.get("price")
                                qty_s = lvl.get("quantity")
                                if px_s is None or qty_s is None:
                                    continue
                                px, qty = float(px_s), float(qty_s)
                                if qty <= 0.0:
                                    side_map.pop(px, None)
                                else:
                                    side_map[px] = qty

                        bids = book["bids"]
                        asks = book["asks"]
                        if not bids or not asks:
                            continue
                        best_bid = max(bids)
                        best_ask = min(asks)
                        bt = BookTop(
                            venue="risex",
                            symbol=sym,
                            bid=best_bid,
                            bid_sz=bids[best_bid],
                            ask=best_ask,
                            ask_sz=asks[best_ask],
                            local_ts_ns=recv_ns,
                        )
                        if bt.valid:
                            self.books[sym] = bt
                            if self.on_book is not None:
                                self.on_book(bt)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self.connected.clear()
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
        pre_pos = None
        submitted_at = None

        async def submit():
            nonlocal pre_pos, submitted_at
            # Independent reads. Never broadcast before the position baseline returns.
            if is_post_only:
                nonce = await self._reserve_nonce()
            else:
                nonce, pre_pos = await asyncio.gather(
                    self._reserve_nonce(), self._get_signed_position(spec.market_id)
                )
            log.info("RISEx permit %s %s anchor=%s index=%s", symbol, side_u,
                     nonce.nonce_anchor, nonce.current_bitmap_index)
            submitted_at = time.monotonic()
            return await self._sdk.place_order(
                market_id=spec.market_id, side=rx_side, size_steps=size_steps,
                price_ticks=price_ticks, order_type=OrderType.LIMIT,
                time_in_force=rx_tif, post_only=is_post_only,
                reduce_only=reduce_only, nonce=nonce,
            )

        try:
            res = await asyncio.wait_for(submit(), timeout=timeout_s)
        except Exception as exc:
            rejected = submitted_at is None or (
                isinstance(exc, RiseXAPIError) and exc.status == 400
                and exc.path == "/v1/orders/place"
                and "permit nonce already used or stale" in str(exc.message).lower()
            )
            # Only an explicit revert proves zero fill. Never replay an uncertain POST.
            error = "submit_timeout" if isinstance(exc, asyncio.TimeoutError) else str(exc)
            if submitted_at is None:
                error = "not_submitted: " + error
            log.warning("RISEx %s submit: %s", symbol, error)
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
                ack_rtt_ms=(time.monotonic() - t0) * 1000.0,
                fill_rtt_ms=(time.monotonic() - t0) * 1000.0,
                expected_ref_price=expected_ref_price,
                error=error,
            )

        ack_rtt_ms = (time.monotonic() - t0) * 1000.0
        prep_ms = (submitted_at - t0) * 1000.0
        log.info("RISEx %s prepare_ms=%.2f post_ack_ms=%.2f total_ack_ms=%.2f",
                 symbol, prep_ms, ack_rtt_ms - prep_ms, ack_rtt_ms)
        order_id = str(res.order_id)

        if is_post_only:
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
                raw={"tx_hash": res.tx_hash, "sc_order_id": res.sc_order_id},
            )

        # Reconcile IOC fill across bounded deadline; never break early on partial listing,
        # and cross-check against position delta so indexer lag or transient errors never fake UNFILLED.
        signed_dir = Decimal("1") if side_u == "BUY" else Decimal("-1")
        deadline = time.monotonic() + self.reconcile_timeout_s
        filled_qty = Decimal("0")
        notional = Decimal("0")
        fee_usd = Decimal("0")
        had_query_error = False
        stable_polls = 0
        last_trade_count = -1
        pos_delta: Decimal | None = None

        while True:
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
                filled_qty, notional, fee_usd = cur_qty, cur_notional, cur_fee
                had_query_error = False
            except Exception as exc:
                had_query_error = True
                log.warning("RISEx get_trade_history error for order %s: %s", order_id, exc)
                matched = []

            if pre_pos is not None:
                post_pos = await self._get_signed_position(spec.market_id)
                if post_pos is not None:
                    pos_delta = (post_pos - pre_pos) * signed_dir

            # Done immediately if fully filled
            if filled_qty >= quantity:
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

            if time.monotonic() >= deadline:
                break
            await asyncio.sleep(self.reconcile_poll_s)

        fill_rtt_ms = (time.monotonic() - t0) * 1000.0
        avg_px = (notional / filled_qty) if filled_qty > 0 else Decimal("0")

        # Determine final status safely: never silently return UNFILLED on query error or pos mismatch!
        if had_query_error:
            status = "UNKNOWN"
            err_msg = "trade_history_error_after_ack"
        elif pos_delta is not None and pos_delta != filled_qty:
            status = "UNKNOWN"
            err_msg = f"pos_delta_mismatch(pos_delta={pos_delta},trades={filled_qty})"
        elif filled_qty >= quantity:
            status = "FILLED"
            err_msg = ""
        elif filled_qty > 0:
            status = "PARTIAL"
            err_msg = ""
        elif pos_delta is None:
            # No trades seen and no position confirmation available -> ambiguous after accepted IOC
            status = "UNKNOWN"
            err_msg = "unconfirmed_zero_fill_no_pos_check"
        else:
            # Both trade_history == 0 AND position delta == 0 after full reconcile window -> confirmed UNFILLED
            status = "UNFILLED"
            err_msg = ""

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
            raw={"tx_hash": res.tx_hash, "sc_order_id": res.sc_order_id},
        )

    async def cancel_order(self, symbol: str, order_id: str) -> float:
        if self._sdk is None:
            raise RuntimeError("RiseXExecClient not authenticated")
        spec = self.specs[symbol]
        t0 = time.monotonic()
        await self._sdk.cancel_order(market_id=spec.market_id, order_id=order_id,
                                     nonce=await self._reserve_nonce())
        return (time.monotonic() - t0) * 1000.0
