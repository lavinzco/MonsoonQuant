"""
Main CLI runner for 0→1 small-capital risex↔arcus US Open basis reversion live test.
Default is --dry-run (no real orders). Pass --live explicitly to submit real IOC orders.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import signal
import time
from dataclasses import asdict
from pathlib import Path

from dotenv import load_dotenv

from arcus_client import ArcusClient, ArcusCredentials, fetch_arcus_markets, resolve_arcus_urls
from common import DEFAULT_SYMBOLS, JsonlLogger, collect_runtime_fingerprint, new_session_id
from risex_client import RISEX_REST_URL, RiseXCredentials, RiseXExecClient, fetch_risex_markets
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

    # Refuse live restart if previous shutdown left unresolved open/residual positions!
    open_pos_file = out_dir / "open_positions.json"
    if is_live and open_pos_file.exists():
        prev = json.loads(open_pos_file.read_text(encoding="utf-8"))
        if prev:
            raise RuntimeError(
                f"Refusing live start: unresolved positions in {open_pos_file}: {prev}. "
                "Reconcile on both venues and clear/remove this file before restarting."
            )

    session_id = new_session_id()
    telemetry = JsonlLogger(
        out_dir / f"events_{time.strftime('%Y%m%d_%H%M%S', time.gmtime())}.jsonl",
        session_id=session_id,
    )

    initial_anchors: dict[str, float] | None = None
    if args.anchors_json:
        p = Path(args.anchors_json)
        if p.exists():
            raw = json.loads(p.read_text(encoding="utf-8"))
            initial_anchors = {k.upper(): float(v) for k, v in raw.items()}
            log.info("Loaded %d initial anchors from %s", len(initial_anchors), p)

    # Resolve venue environments BEFORE fetching specs so specs, WS, and orders hit the SAME environment
    rx_creds = RiseXCredentials.from_env() if is_live else None
    ax_creds = ArcusCredentials.from_env() if is_live else None
    arcus_env = ax_creds.env if ax_creds else os.environ.get("ARCUS_ENV", "mainnet").strip().lower()
    arcus_rest_base, arcus_ws_url = resolve_arcus_urls(arcus_env)
    risex_base_url = rx_creds.base_url if rx_creds else os.environ.get("RISEX_BASE_URL", RISEX_REST_URL).strip()

    rx_specs, ax_specs = await asyncio.gather(
        fetch_risex_markets(set(syms), base_url=risex_base_url),
        fetch_arcus_markets(set(syms), rest_base=arcus_rest_base),
    )
    matched = tuple(s for s in syms if s in rx_specs and s in ax_specs)
    log.info("Matched %d/%d symbols: %s (arcus_env=%s)", len(matched), len(syms), matched, arcus_env)

    w_start = _parse_hhmm_utc(args.window_start_utc) if args.window_start_utc else None
    w_end = _parse_hhmm_utc(args.window_end_utc) if args.window_end_utc else None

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
        entry_max_book_age_s=args.entry_max_book_age_s,
        anchor_max_book_age_s=args.anchor_max_book_age_s,
        shadow_extra_slippage_bps=args.shadow_extra_slippage_bps,
        window_start_utc_sec=w_start,
        window_end_utc_sec=w_end,
        max_trades_per_session=args.max_trades,
        dry_run=not is_live,
    )

    # P0-3: Record loaded code version, key file digests, SDK versions, and non-sensitive config at startup
    fingerprint = collect_runtime_fingerprint(
        Path(__file__).resolve().parent,
        config={
            **asdict(cfg),
            "arcus_env": arcus_env,
            "risex_base_url": risex_base_url,
            "out_dir": str(out_dir),
        },
        session_id=session_id,
    )
    log.info(
        "STARTUP FINGERPRINT | session=%s | git=%s(dirty=%s) | files=%s | pkgs=%s",
        fingerprint["session_id"],
        fingerprint["git_commit"],
        fingerprint["git_dirty"],
        fingerprint["file_sha256"],
        fingerprint["packages"],
    )
    telemetry.write("session_start", fingerprint)

    engine_holder: list[UsOpenLiveEngine] = []

    def _on_book(bt) -> None:
        if engine_holder:
            engine_holder[0].on_book(bt)

    def _on_book_invalidated(venue: str, sym: str | None, reason: str) -> None:
        if engine_holder:
            engine_holder[0].invalidate_book(venue, sym, reason)

    def _on_private_event(venue: str, kind: str, payload: dict) -> None:
        telemetry.write("ws_private_event", {"venue": venue, "kind": kind, **payload})

    rx = RiseXExecClient(
        {s: rx_specs[s] for s in matched},
        creds=rx_creds,
        on_book=_on_book,
        on_book_invalidated=_on_book_invalidated,
        on_private_event=_on_private_event,
    )
    ax = ArcusClient(
        {s: ax_specs[s] for s in matched},
        creds=ax_creds,
        on_book=_on_book,
        ws_url=arcus_ws_url,
        on_book_invalidated=_on_book_invalidated,
        on_private_event=_on_private_event,
    )
    engine = UsOpenLiveEngine(
        cfg, rx, ax,
        telemetry=telemetry,
        initial_anchors=initial_anchors,
        session_id=session_id,
        trade_count_path=out_dir / "session_trades_et.json",
    )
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

    window_label = (
        f"{args.window_start_utc}-{args.window_end_utc} UTC"
        if (w_start is not None and w_end is not None)
        else "09:30-09:35 America/New_York (DST-aware)"
    )
    log.info(
        "Starting risex↔arcus US Open engine | mode=%s | notional=$%.0f/leg | entry_age=%.2fs | anchor_age=%.2fs | window=%s | max_trades=%d",
        "LIVE" if is_live else "DRY_RUN",
        cfg.notional_usd,
        cfg.effective_entry_max_book_age_s,
        cfg.effective_anchor_max_book_age_s,
        window_label,
        cfg.max_trades_per_session,
    )
    await asyncio.gather(rx.start(), ax.start())

    last_hb = time.monotonic()
    try:
        while not stop_event.is_set():
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=1.0)
            except asyncio.TimeoutError:
                engine.check_timers()
                engine.report_entries()
                if time.monotonic() - last_hb >= args.status_interval_s:
                    last_hb = time.monotonic()
                    anchors = engine.get_anchors()
                    non_flat = engine.get_non_flat_positions()
                    log.info(
                        "HEARTBEAT | utc=%s | anchors=%d/%d | trades=%d/%d | non_flat=%s | closed=%d",
                        time.strftime("%H:%M:%S", time.gmtime()),
                        len(anchors),
                        len(matched),
                        engine.session_trades,
                        cfg.max_trades_per_session,
                        non_flat,
                        len(engine.closed_trades),
                    )
    finally:
        log.info("Shutting down; closing any open/residual pairs and waiting for in-flight orders...")
        await engine.wait_pending_tasks()
        await engine.close_all_open(reason="shutdown")
        engine.cancel_background_tasks()

        # Persist any still-unresolved positions so next start refuses to double-enter blindly
        remaining = engine.get_non_flat_positions()
        if remaining:
            open_pos_file.write_text(json.dumps(remaining, indent=2), encoding="utf-8")
            log.error("UNRESOLVED POSITIONS ON SHUTDOWN (persisted to %s): %s", open_pos_file, remaining)
        elif open_pos_file.exists():
            open_pos_file.unlink()

        anchors = engine.get_anchors()
        if anchors:
            (out_dir / "latest_anchors.json").write_text(
                json.dumps({k: round(v, 3) for k, v in anchors.items()}, indent=2),
                encoding="utf-8",
            )
        await asyncio.gather(rx.close(), ax.close())
        engine.report_entries(shutdown=True)
        telemetry.write("window_summary", engine.build_window_report())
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
    p.add_argument("--entry-max-book-age-s", type=float, default=None, help="Entry book freshness cap in seconds (default: 5.0)")
    p.add_argument("--anchor-max-book-age-s", type=float, default=None, help="Anchor book freshness cap in seconds (default: 5.0)")
    p.add_argument("--shadow-extra-slippage-bps", type=float, default=2.0)
    p.add_argument("--window-start-utc", default="", help="Optional UTC override HH:MM:SS (default: DST-aware 09:30 ET)")
    p.add_argument("--window-end-utc", default="", help="Optional UTC override HH:MM:SS (default: DST-aware 09:35 ET)")
    p.add_argument("--max-trades", type=int, default=6)
    p.add_argument("--anchors-json", default="", help="Optional JSON file mapping symbol->pre-open basis bps")
    p.add_argument("--out-dir", default="runs/us_open")
    p.add_argument("--status-interval-s", type=float, default=30.0)
    args = p.parse_args()
    asyncio.run(run(args))


if __name__ == "__main__":
    main()
