"""
Pre-open smoke test for AWS deployment:
1. Verifies market specs & live WS BBO feeds on both RISEx and Arcus
2. Prints real-time risex - arcus basis (bps) & combined spreads
3. Verifies authenticated balances & open positions on both venues
4. Optional --live-tiny-test: places & immediately cancels a far-from-mid post-only order
   on BOTH venues (fills remain possible) to measure real AWS end-to-end RTT before 22:30 CST!
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import os
from decimal import Decimal

from dotenv import load_dotenv

from arcus_client import ArcusClient, ArcusCredentials, fetch_arcus_markets, resolve_arcus_urls
from probe_receipts import definite_reject, reason, receipt
from common import DEFAULT_SYMBOLS, compute_common_qty, floor_to_step
from risex_client import RISEX_REST_URL, RiseXCredentials, RiseXExecClient, fetch_risex_markets

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("smoke_test")


async def run_smoke(args: argparse.Namespace) -> None:
    load_dotenv(args.env_file)
    syms = set(s.strip().upper() for s in args.symbols.split(",") if s.strip())

    rx_creds = None if args.public_only else RiseXCredentials.from_env()
    ax_creds = None if args.public_only else ArcusCredentials.from_env()
    arcus_env = ax_creds.env if ax_creds else os.environ.get("ARCUS_ENV", "mainnet").strip().lower()
    arcus_rest_base, arcus_ws_url = resolve_arcus_urls(arcus_env)
    risex_base_url = rx_creds.base_url if rx_creds else os.environ.get("RISEX_BASE_URL", RISEX_REST_URL).strip()

    log.info("1) Fetching market specs for %s (arcus_env=%s) ...", sorted(syms), arcus_env)
    rx_specs, ax_specs = await asyncio.gather(
        fetch_risex_markets(syms, base_url=risex_base_url),
        fetch_arcus_markets(syms, rest_base=arcus_rest_base),
    )
    common_syms = sorted(set(rx_specs) & set(ax_specs))
    log.info("Matched %d symbols: %s", len(common_syms), common_syms)
    for s in common_syms:
        rs, as_ = rx_specs[s], ax_specs[s]
        log.info(
            "  %-5s | risex(id=%2d tick=%s step=%s min=%s) | arcus(id=%2d tick=%s step=%s min=%s minNot=$%s)",
            s, rs.market_id, rs.tick_size, rs.step_size, rs.min_order_size,
            as_.market_id, as_.tick_size, as_.step_size, as_.min_order_size, as_.min_order_notional,
        )

    rx = RiseXExecClient({s: rx_specs[s] for s in common_syms}, creds=rx_creds)
    ax = ArcusClient({s: ax_specs[s] for s in common_syms}, creds=ax_creds, ws_url=arcus_ws_url)

    await asyncio.gather(rx.start(), ax.start())
    try:
        log.info("2) Waiting %.1fs for live WS BBO snapshots...", args.wait_s)
        await asyncio.sleep(args.wait_s)

        print("\n=== LIVE BBO & BASIS SNAPSHOT ===")
        for s in common_syms:
            rb = rx.books.get(s)
            ab = ax.books.get(s)
            if not rb or not ab:
                print(f"  {s:5s} | MISSING BOOK (rx={rb is not None}, ax={ab is not None})")
                continue
            basis_bps = (rb.mid / ab.mid - 1.0) * 10_000.0
            qty = compute_common_qty(args.notional, ab.mid, rx_specs[s], ax_specs[s])
            print(
                f"  {s:5s} | rx={rb.bid:.2f}/{rb.ask:.2f} ({rb.spread_bps:4.1f}bp) | "
                f"ax={ab.bid:.2f}/{ab.ask:.2f} ({ab.spread_bps:4.1f}bp) | "
                f"basis={basis_bps:+6.1f}bp | ${args.notional:.0f} qty={qty}"
            )

        if not args.public_only:
            print("\n=== AUTHENTICATED ACCOUNT STATUS ===")
            rx_bal, rx_pos = await asyncio.gather(rx.get_balance(), rx.get_positions())
            try:
                await asyncio.wait_for(ax.positions_synced.wait(), timeout=5.0)
            except asyncio.TimeoutError:
                pass
            ax_pos = {ax.mid_to_sym.get(mid, str(mid)): sz for mid, sz in ax.positions.items() if sz != 0}
            print(f"  RISEx account={rx.account_address} | cross_margin_balance=${rx_bal:.2f} | open_positions={rx_pos}")
            print(f"  Arcus equity={ax.account_equity} | free_collateral={ax.free_collateral} | open_positions={ax_pos}")

            if args.live_tiny_test:
                test_sym = args.test_symbol.upper()
                if test_sym not in rx.books or test_sym not in ax.books:
                    raise RuntimeError(f"Missing live book for test symbol {test_sym}")
                ab = ax.books[test_sym]
                rb = rx.books[test_sym]
                qty = compute_common_qty(max(args.notional, 15.0), ab.mid, rx_specs[test_sym], ax_specs[test_sym])
                rx_px = floor_to_step(Decimal(str(rb.bid * 0.95)), rx_specs[test_sym].tick_size)
                ax_px = floor_to_step(Decimal(str(ab.bid * 0.95)), ax_specs[test_sym].tick_size)
                print(f"\n=== LIVE POST-ONLY RTT BENCHMARK ({test_sym} BUY qty={qty} @ -5% below bid) ===")

                ax_res = await ax.place_order(test_sym, "BUY", ax_px, qty, tif="ALO")
                if definite_reject(ax_res):
                    receipt("place", ax_res.client_id, status=ax_res.status, ms=ax_res.ack_rtt_ms,
                            code=ax_res.raw.get("status"), reason=reason(ax_res.raw))
                    raise RuntimeError("Arcus rejected probe, skipping cancellation and RISEx order")
                ax_c_status, ax_c_rtt = await ax.cancel_by_client_id(test_sym, ax_res.client_id)
                if ax_res.status != "ACKED" or ax_c_status not in (200, 202):
                    raise RuntimeError("Arcus probe uncertain, verify orders and positions")
                print(f"  Arcus: place status={ax_res.status} rtt={ax_res.ack_rtt_ms:.1f}ms | cancel status={ax_c_status} rtt={ax_c_rtt:.1f}ms")

                rx_res = await rx.place_order(test_sym, "BUY", rx_px, qty, tif="ALO", post_only=True)
                if rx_res.status != "ACKED" or not rx_res.order_id:
                    raise RuntimeError("RISEx probe uncertain, verify orders and positions")
                rx_c_rtt = await rx.cancel_order(test_sym, rx_res.order_id)
                print(f"  RISEx: place status={rx_res.status} order_id={rx_res.order_id} rtt={rx_res.ack_rtt_ms:.1f}ms | cancel rtt={rx_c_rtt:.1f}ms")
    finally:
        await asyncio.gather(rx.close(), ax.close())


def main() -> None:
    p = argparse.ArgumentParser(description="RISEx ↔ Arcus pre-open smoke test & RTT probe")
    p.add_argument("--env-file", default=".env", help="Path to .env file")
    p.add_argument("--symbols", default=",".join(DEFAULT_SYMBOLS))
    p.add_argument("--notional", type=float, default=60.0)
    p.add_argument("--wait-s", type=float, default=4.0)
    p.add_argument("--public-only", action="store_true", help="Skip auth / balance checks")
    p.add_argument("--live-tiny-test", action="store_true", help="Place+cancel far-from-mid post-only order to measure RTT")
    p.add_argument("--test-symbol", default="NVDA")
    p.add_argument("--confirm-mainnet", action="store_true")
    args = p.parse_args()
    if args.live_tiny_test and not args.confirm_mainnet:
        p.error("--live-tiny-test requires --confirm-mainnet")
    asyncio.run(run_smoke(args))


if __name__ == "__main__":
    main()
