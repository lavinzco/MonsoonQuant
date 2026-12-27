"""
P1 Standalone Small-Notional IOC Matching Probe.
Independently verifies whether small-notional IOC orders actually match on RISEx / Arcus,
recording full pre/post L2 orderbooks, private WS status/fill pushes, cancel reasons,
RISEx tx_hash / sc_order_id, and complete request timelines.

Default is DRY-RUN (no real orders). Real submission requires BOTH --live AND --confirm-mainnet.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import time
from dataclasses import asdict
from decimal import Decimal
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

from arcus_client import ArcusClient, ArcusCredentials, fetch_arcus_markets, resolve_arcus_urls
from common import (
    BookTop,
    JsonlLogger,
    MarketSpec,
    OrderExecutionResult,
    collect_runtime_fingerprint,
    compute_ioc_limit_price,
    evaluate_book_depth,
    floor_to_step,
    mono_ns,
    new_session_id,
    now_ns,
)
from risex_client import RISEX_REST_URL, RiseXCredentials, RiseXExecClient, fetch_risex_markets

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("probe_ioc")


def _full_book_snapshot(bk: BookTop | None, now_w: int, now_m: int) -> dict[str, Any]:
    if bk is None:
        return {"missing": True}
    return {
        "missing": False,
        "valid": bk.valid,
        "bid": bk.bid,
        "bid_sz": bk.bid_sz,
        "ask": bk.ask,
        "ask_sz": bk.ask_sz,
        "spread_bps": round(bk.spread_bps, 3),
        "age_ms": round(bk.age_ms(now_w, now_m), 2),
        "version": bk.version,
        "exch_ts_ns": bk.exch_ts_ns if not bk.exch_ts_missing else None,
        "exch_ts_missing": bk.exch_ts_missing,
        "bids": [[p, q] for p, q in (bk.bids if bk.bids else ((bk.bid, bk.bid_sz),))],
        "asks": [[p, q] for p, q in (bk.asks if bk.asks else ((bk.ask, bk.ask_sz),))],
    }


def compute_single_venue_qty(notional_usd: float, ref_price: float, spec: MarketSpec) -> Decimal:
    if notional_usd <= 0 or ref_price <= 0:
        return Decimal("0")
    qty = floor_to_step(Decimal(str(notional_usd)) / Decimal(str(ref_price)), spec.step_size)
    if qty < spec.min_order_size:
        return Decimal("0")
    if spec.min_order_notional > 0 and qty * Decimal(str(ref_price)) < spec.min_order_notional:
        return Decimal("0")
    return qty


async def probe_venue_ioc(
    venue: Any,
    venue_name: str,
    symbol: str,
    side: str,
    notional_usd: float,
    slippage_bps: float,
    *,
    dry_run: bool = True,
    auto_flatten: bool = False,
    telemetry: JsonlLogger | None = None,
    post_sample_delays_ms: tuple[int, ...] = (50, 100, 200, 400, 1000),
) -> dict[str, Any]:
    """Execute one small-notional IOC probe on a single venue and return full diagnostic report."""
    spec = venue.specs[symbol]
    bk_pre = venue.books.get(symbol)
    t_pre_wall = now_ns()
    t_pre_mono = mono_ns()
    pre_snap = _full_book_snapshot(bk_pre, t_pre_wall, t_pre_mono)
    if bk_pre is None or not bk_pre.valid:
        report = {
            "venue": venue_name,
            "symbol": symbol,
            "side": side.upper(),
            "status": "ABORTED",
            "reason": "missing_or_invalid_book",
            "pre_book": pre_snap,
        }
        if telemetry:
            telemetry.write("ioc_probe", report)
        return report

    side_u = side.upper()
    ref_px = bk_pre.ask if side_u == "BUY" else bk_pre.bid
    qty = compute_single_venue_qty(notional_usd, ref_px, spec)
    limit_px = compute_ioc_limit_price(side_u, ref_px, slippage_bps, spec.tick_size)
    depth = evaluate_book_depth(bk_pre, side_u, qty, limit_px) if (qty > 0 and limit_px > 0) else None

    if qty <= 0 or limit_px <= 0:
        report = {
            "venue": venue_name,
            "symbol": symbol,
            "side": side_u,
            "status": "ABORTED",
            "reason": "qty_or_limit_invalid",
            "qty": str(qty),
            "limit_price": str(limit_px),
            "ref_price": ref_px,
            "pre_book": pre_snap,
        }
        if telemetry:
            telemetry.write("ioc_probe", report)
        return report

    if dry_run:
        res = OrderExecutionResult(
            venue=venue_name,
            symbol=symbol,
            side=side_u,
            requested_qty=qty,
            limit_price=limit_px,
            filled_qty=Decimal("0"),
            avg_price=Decimal("0"),
            fee_usd=Decimal("0"),
            status="DRY_RUN",
            expected_ref_price=ref_px,
            exchange_status="DRY_RUN",
            terminal_basis="dry_run",
            timeline_ns={"place_enter_ns": t_pre_wall, "done_ns": now_ns()},
        )
    else:
        res = await venue.place_order(
            symbol=symbol,
            side=side_u,
            price=limit_px,
            quantity=qty,
            tif="IOC",
            reduce_only=False,
            expected_ref_price=ref_px,
        )

    t_post_wall = now_ns()
    t_post_mono = mono_ns()
    post_snap = _full_book_snapshot(venue.books.get(symbol), t_post_wall, t_post_mono)

    post_samples: list[dict[str, Any]] = []
    if not dry_run and post_sample_delays_ms:
        elapsed = 0
        for d_ms in sorted(post_sample_delays_ms):
            wait_ms = max(0, d_ms - elapsed)
            if wait_ms > 0:
                await asyncio.sleep(wait_ms / 1000.0)
            elapsed = d_ms
            post_samples.append({
                "offset_ms": d_ms,
                "book": _full_book_snapshot(venue.books.get(symbol), now_ns(), mono_ns()),
            })

    flatten_res: OrderExecutionResult | None = None
    if auto_flatten and not dry_run and res.filled_qty > 0:
        flat_side = "SELL" if side_u == "BUY" else "BUY"
        bk_flat = venue.books.get(symbol)
        flat_ref = (bk_flat.ask if flat_side == "BUY" else bk_flat.bid) if (bk_flat and bk_flat.valid) else float(res.avg_price or ref_px)
        flat_lim = compute_ioc_limit_price(flat_side, flat_ref, slippage_bps * 2.5, spec.tick_size)
        if flat_lim > 0:
            flatten_res = await venue.place_order(
                symbol=symbol,
                side=flat_side,
                price=flat_lim,
                quantity=res.filled_qty,
                tif="IOC",
                reduce_only=True,
                expected_ref_price=flat_ref,
            )

    res_dict = asdict(res)
    res_dict.pop("raw", None)
    flat_dict = None
    if flatten_res is not None:
        flat_dict = asdict(flatten_res)
        flat_dict.pop("raw", None)

    report = {
        "venue": venue_name,
        "symbol": symbol,
        "side": side_u,
        "notional_usd": notional_usd,
        "slippage_bps": slippage_bps,
        "dry_run": dry_run,
        "qty": str(qty),
        "ref_price": ref_px,
        "limit_price": str(limit_px),
        "depth_sufficient": depth.sufficient if depth else False,
        "depth_fillable_qty": str(depth.fillable_qty) if depth else "0",
        "depth_vwap": round(depth.vwap, 6) if depth else 0.0,
        "depth_levels_used": depth.levels_used if depth else 0,
        "pre_book": pre_snap,
        "post_book": post_snap,
        "post_samples": post_samples,
        "result": res_dict,
        "flatten_result": flat_dict,
    }
    if telemetry:
        telemetry.write("ioc_probe", report)
    return report


async def run_probe(args: argparse.Namespace) -> None:
    load_dotenv(args.env_file)
    is_live = bool(args.live)
    if is_live and not args.confirm_mainnet:
        raise ValueError("Refusing live IOC probe without BOTH --live AND --confirm-mainnet")
    if is_live and args.notional > 100.0 and not args.allow_large_notional:
        raise ValueError(
            f"Safety guard: --notional=${args.notional} exceeds $100 IOC probe cap. "
            "Pass --allow-large-notional if intentional."
        )

    sym = args.symbol.strip().upper()
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    session_id = new_session_id("iocprobe")
    telemetry = JsonlLogger(
        out_dir / f"probe_ioc_{time.strftime('%Y%m%d_%H%M%S', time.gmtime())}.jsonl",
        session_id=session_id,
    )

    def _on_private(venue: str, kind: str, payload: dict[str, Any]) -> None:
        telemetry.write("ws_private_event", {"venue": venue, "kind": kind, **payload})

    rx_creds = RiseXCredentials.from_env() if (is_live and args.venue in ("risex", "both")) else None
    ax_creds = ArcusCredentials.from_env() if (is_live and args.venue in ("arcus", "both")) else None
    arcus_env = ax_creds.env if ax_creds else os.environ.get("ARCUS_ENV", "mainnet").strip().lower()
    arcus_rest_base, arcus_ws_url = resolve_arcus_urls(arcus_env)
    risex_base_url = rx_creds.base_url if rx_creds else os.environ.get("RISEX_BASE_URL", RISEX_REST_URL).strip()

    telemetry.write(
        "probe_start",
        collect_runtime_fingerprint(
            Path(__file__).resolve().parent,
            config={
                "venue": args.venue,
                "symbol": sym,
                "side": args.side.upper(),
                "notional": args.notional,
                "slippage_bps": args.slippage_bps,
                "live": is_live,
                "auto_flatten": args.auto_flatten,
            },
            session_id=session_id,
        ),
    )

    clients: list[tuple[str, Any]] = []
    if args.venue in ("risex", "both"):
        rx_specs = await fetch_risex_markets({sym}, base_url=risex_base_url)
        if sym not in rx_specs:
            raise RuntimeError(f"Symbol {sym} not found on RISEx")
        clients.append(("risex", RiseXExecClient(rx_specs, creds=rx_creds, on_private_event=_on_private)))
    if args.venue in ("arcus", "both"):
        ax_specs = await fetch_arcus_markets({sym}, rest_base=arcus_rest_base)
        if sym not in ax_specs:
            raise RuntimeError(f"Symbol {sym} not found on Arcus")
        clients.append(("arcus", ArcusClient(ax_specs, creds=ax_creds, ws_url=arcus_ws_url, on_private_event=_on_private)))

    await asyncio.gather(*(c.start() for _, c in clients))
    try:
        log.info("Waiting %.1fs for live L2 orderbook snapshots...", args.wait_s)
        await asyncio.sleep(args.wait_s)
        for vname, client in clients:
            rep = await probe_venue_ioc(
                client, vname, sym, args.side, args.notional, args.slippage_bps,
                dry_run=not is_live,
                auto_flatten=args.auto_flatten,
                telemetry=telemetry,
            )
            print(json.dumps(rep, default=str, indent=2))
    finally:
        await asyncio.gather(*(c.close() for _, c in clients))
        telemetry.close()


def main() -> None:
    p = argparse.ArgumentParser(description="P1 Small-Notional IOC Matching Capability Probe")
    p.add_argument("--env-file", default=".env")
    p.add_argument("--venue", choices=("risex", "arcus", "both"), default="risex")
    p.add_argument("--symbol", default="NVDA")
    p.add_argument("--side", choices=("BUY", "SELL", "buy", "sell"), default="BUY")
    p.add_argument("--notional", type=float, default=15.0, help="Small test notional in USD (default $15)")
    p.add_argument("--slippage-bps", type=float, default=15.0)
    p.add_argument("--wait-s", type=float, default=3.0)
    p.add_argument("--auto-flatten", action="store_true", help="Immediately flatten any filled qty via reduce-only IOC")
    p.add_argument("--live", action="store_true", help="Enable real order submission (default DRY-RUN)")
    p.add_argument("--confirm-mainnet", action="store_true", help="Required alongside --live")
    p.add_argument("--allow-large-notional", action="store_true")
    p.add_argument("--out-dir", default="runs/ioc_probe")
    args = p.parse_args()
    asyncio.run(run_probe(args))


if __name__ == "__main__":
    main()
