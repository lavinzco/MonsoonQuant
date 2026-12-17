"""
Main CLI runner for 0→1 small-capital risex↔arcus US Open basis reversion live test.
Default is --dry-run (no real orders). Pass --live explicitly to submit real IOC orders.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import signal
import time
from pathlib import Path

from dotenv import load_dotenv

from arcus_client import ArcusClient, ArcusCredentials, fetch_arcus_markets
from common import DEFAULT_SYMBOLS, JsonlLogger
from risex_client import RiseXCredentials, RiseXExecClient, fetch_risex_markets
from strategy import StrategyConfig, UsOpenLiveEngine

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
log = logging.getLogger("run_open")


def _parse_hhmm_utc(hhmm: str) -> int:
    parts = hhmm.strip().split(":")
    h = int(parts[0])
    m = int(parts[1])
    s = int(parts[2]) if len(parts) > 2 else 0
    return h * 3600 + m * 60 + s


async def run(args: argparse.Namespace) -> None:
    load_dotenv(args.env_file)
    syms = tuple(s.strip().upper() for s in args.symbols.split(",") if s.strip())
    is_live = bool(args.live)

    if is_live and args.notional > 200.0 and not args.allow_large_notional:
        raise ValueError(
            f"Safety guard: --notional=${args.notional} exceeds $200 0→1 cap. "
            "Pass --allow-large-notional if intentional."
        )

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    telemetry = JsonlLogger(out_dir / f"events_{time.strftime('%Y%m%d_%H%M%S', time.gmtime())}.jsonl")

    initial_anchors: dict[str, float] | None = None
    if args.anchors_json:
        p = Path(args.anchors_json)
        if p.exists():
            raw = json.loads(p.read_text(encoding="utf-8"))
            initial_anchors = {k.upper(): float(v) for k, v in raw.items()}
            log.info("Loaded %d initial anchors from %s", len(initial_anchors), p)

    rx_specs, ax_specs = await asyncio.gather(
        fetch_risex_markets(set(syms)),
        fetch_arcus_markets(set(syms)),
    )
    matched = tuple(s for s in syms if s in rx_specs and s in ax_specs)
    log.info("Matched %d/%d symbols: %s", len(matched), len(syms), matched)

    rx_creds = RiseXCredentials.from_env() if is_live else None
    ax_creds = ArcusCredentials.from_env() if is_live else None

    cfg = StrategyConfig(
        symbols=matched,
        notional_usd=args.notional,
        max_slippage_bps=args.max_slippage_bps,
        entry_dev_bps=args.entry_dev_bps,
        net_edge_min_bps=args.net_edge_min_bps,
        exit_dev_bps=args.exit_dev_bps,
        max_hold_s=args.max_hold_s,
        cooldown_s=args.cooldown_s,
        min_anchor_samples=args.min_anchor_samples,
        window_start_utc_sec=_parse_hhmm_utc(args.window_start_utc),
        window_end_utc_sec=_parse_hhmm_utc(args.window_end_utc),
        max_trades_per_session=args.max_trades,
        dry_run=not is_live,
    )

    engine_holder: list[UsOpenLiveEngine] = []

    def _on_book(bt) -> None:
        if engine_holder:
            engine_holder[0].on_book(bt)

    rx = RiseXExecClient({s: rx_specs[s] for s in matched}, creds=rx_creds, on_book=_on_book)
    ax = ArcusClient({s: ax_specs[s] for s in matched}, creds=ax_creds, on_book=_on_book)
    engine = UsOpenLiveEngine(cfg, rx, ax, telemetry=telemetry, initial_anchors=initial_anchors)
    engine_holder.append(engine)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig_name in ("SIGINT", "SIGTERM"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            try:
                loop.add_signal_handler(sig, stop_event.set)
            except NotImplementedError:
                pass

    log.info(
        "Starting risex↔arcus US Open engine | mode=%s | notional=$%.0f/leg | window=%s-%s UTC | max_trades=%d",
        "LIVE" if is_live else "DRY_RUN",
        cfg.notional_usd,
        args.window_start_utc,
        args.window_end_utc,
        cfg.max_trades_per_session,
    )
    await asyncio.gather(rx.start(), ax.start())

    try:
        while not stop_event.is_set():
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=args.status_interval_s)
            except asyncio.TimeoutError:
                anchors = engine.get_anchors()
                open_syms = [s for s, st in engine._state.items() if st.status != "FLAT"]
                log.info(
                    "HEARTBEAT | utc=%s | anchors=%d/%d | trades=%d/%d | open=%s | closed=%d",
                    time.strftime("%H:%M:%S", time.gmtime()),
                    len(anchors),
                    len(matched),
                    engine.session_trades,
                    cfg.max_trades_per_session,
                    open_syms,
                    len(engine.closed_trades),
                )
    finally:
        log.info("Shutting down; waiting for any in-flight orders...")
        await engine.wait_pending_tasks()
        # Save latest anchors for reuse on restart
        anchors = engine.get_anchors()
        if anchors:
            (out_dir / "latest_anchors.json").write_text(
                json.dumps({k: round(v, 3) for k, v in anchors.items()}, indent=2),
                encoding="utf-8",
            )
        await asyncio.gather(rx.close(), ax.close())
        telemetry.close()
        log.info("Shutdown complete. Closed trades: %d", len(engine.closed_trades))


def main() -> None:
    p = argparse.ArgumentParser(description="RISEx ↔ Arcus US Open Basis Reversion (0→1 Live Prototype)")
    p.add_argument("--env-file", default=".env")
    p.add_argument("--live", action="store_true", help="Enable REAL order submission (default is DRY_RUN)")
    p.add_argument("--symbols", default=",".join(DEFAULT_SYMBOLS))
    p.add_argument("--notional", type=float, default=60.0, help="Per-leg notional in USD ($50-$100 recommended)")
    p.add_argument("--allow-large-notional", action="store_true")
    p.add_argument("--max-slippage-bps", type=float, default=15.0)
    p.add_argument("--entry-dev-bps", type=float, default=25.0)
    p.add_argument("--net-edge-min-bps", type=float, default=20.0)
    p.add_argument("--exit-dev-bps", type=float, default=6.0)
    p.add_argument("--max-hold-s", type=float, default=300.0)
    p.add_argument("--cooldown-s", type=float, default=300.0)
    p.add_argument("--min-anchor-samples", type=int, default=30, help="10s samples before anchor activates (30=5min)")
    p.add_argument("--window-start-utc", default="14:30:00")
    p.add_argument("--window-end-utc", default="14:35:00")
    p.add_argument("--max-trades", type=int, default=6)
    p.add_argument("--anchors-json", default="", help="Optional JSON file mapping symbol->pre-open basis bps")
    p.add_argument("--out-dir", default="runs/us_open")
    p.add_argument("--status-interval-s", type=float, default=30.0)
    args = p.parse_args()
    asyncio.run(run(args))


if __name__ == "__main__":
    main()
