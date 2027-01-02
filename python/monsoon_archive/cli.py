"""CLI entry point for MonsoonQuant Python archiver, replay, gap report, and daily pair report."""
from __future__ import annotations

import argparse
import json
import sys
from dataclasses import asdict
from pathlib import Path

from .archiver import MarketAndTradeArchiver
from .daily_report import (
    format_daily_report_markdown,
    generate_daily_pair_report,
    reconcile_report_against_rust_ledger,
)


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="monsoon-archive",
        description="Archive Go marketdata & Rust trading-core events, detect gaps, replay windows, and reconcile daily pair reports.",
    )
    p.add_argument("--archive-db", type=Path, required=True, help="Path to archive SQLite database")
    sub = p.add_subparsers(dest="cmd", required=True)

    p_md = sub.add_parser("ingest-md", help="Archive a Go arb5-gateway NDJSON / .ndjson.gz file")
    p_md.add_argument("--file", type=Path, required=True)
    p_md.add_argument("--source-id", type=str, default=None)
    p_md.add_argument("--max-lines", type=int, default=None)
    p_md.add_argument("--from-start", action="store_true")

    p_rust = sub.add_parser("sync-rust", help="Incrementally sync a Rust trading-core SQLite DB (read-only)")
    p_rust.add_argument("--rust-db", type=Path, required=True)
    p_rust.add_argument("--source-id", type=str, default=None)

    p_gap = sub.add_parser("gap-report", help="Emit per-source progress and detected gap report JSON")
    p_gap.add_argument("--source-id", type=str, default=None)

    p_rep = sub.add_parser("replay", help="Replay archived events in [start_ms, end_ms] as NDJSON")
    p_rep.add_argument("--start-ms", type=int, required=True)
    p_rep.add_argument("--end-ms", type=int, required=True)
    p_rep.add_argument("--venue", type=str, default=None)
    p_rep.add_argument("--symbol", type=str, default=None)
    p_rep.add_argument("--execution-class", type=str, choices=["live", "simulated"], default=None)

    p_day = sub.add_parser("daily-report", help="Generate per-pair daily report and optionally reconcile vs Rust ledger")
    p_day.add_argument("--start-ms", type=int, required=True)
    p_day.add_argument("--end-ms", type=int, required=True)
    p_day.add_argument("--valuation-ts-ms", type=int, default=None)
    p_day.add_argument("--currency", type=str, default="USD")
    p_day.add_argument("--format", choices=["json", "markdown"], default="json")
    p_day.add_argument("--reconcile-rust-db", type=Path, default=None)
    p_day.add_argument("--execution-class", choices=["live", "simulated"], default="live")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    with MarketAndTradeArchiver(args.archive_db) as archiver:
        if args.cmd == "ingest-md":
            res = archiver.ingest_market_feed_file(
                args.file,
                source_id=args.source_id,
                max_lines=args.max_lines,
                from_start=args.from_start,
            )
            print(json.dumps(asdict(res), indent=2))
            return 0

        if args.cmd == "sync-rust":
            res = archiver.sync_rust_trading_db(args.rust_db, source_id=args.source_id)
            print(json.dumps(asdict(res), indent=2))
            return 0

        if args.cmd == "gap-report":
            print(json.dumps(archiver.gap_report_dict(source_id=args.source_id), indent=2))
            return 0

        if args.cmd == "replay":
            for ev in archiver.replay_window(
                args.start_ms,
                args.end_ms,
                venue=args.venue,
                symbol=args.symbol,
                execution_class=args.execution_class,
            ):
                print(json.dumps(asdict(ev)))
            return 0

        if args.cmd == "daily-report":
            rep = generate_daily_pair_report(
                archiver,
                args.start_ms,
                args.end_ms,
                currency=args.currency,
                valuation_ts_ms=args.valuation_ts_ms,
            )
            if args.format == "markdown":
                print(format_daily_report_markdown(rep))
            else:
                out: dict[str, object] = {"report": rep.to_dict()}
                if args.reconcile_rust_db is not None:
                    rec = reconcile_report_against_rust_ledger(
                        archiver,
                        args.reconcile_rust_db,
                        rep,
                        execution_class=args.execution_class,
                    )
                    out["reconciliation"] = asdict(rec)
                print(json.dumps(out, indent=2))
                if args.reconcile_rust_db is not None and not rec.is_clean:
                    return 2
            return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
