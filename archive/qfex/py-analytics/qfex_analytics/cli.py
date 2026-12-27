"""Unified CLI for QFEX post-trade review, data organization, and report generation."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
from typing import List, Optional

from .loader import load_dataset
from .organizer import organize_dataset
from .report import render_html, render_markdown
from .review import compute_review


def _add_source_args(p: argparse.ArgumentParser) -> None:
    p.add_argument("--db", type=Path, default=None, help="Rust SQLite database path (e.g. data/qfex/qfex_trading_mainnet.db)")
    p.add_argument("--ledger", nargs="*", type=Path, default=[], help="Optional JSONL ledger file(s)")
    p.add_argument("--session-id", type=str, default=None, help="Filter to a single session_id")
    p.add_argument("--network", type=str, default=None, help="Filter by network (e.g. mainnet, uat, paper)")
    p.add_argument("--mode", type=str, default=None, help="Filter by mode (e.g. live, paper)")


def run_self_test() -> int:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        db = root / "qfex_test.db"
        conn = sqlite3.connect(db)
        conn.executescript(
            """
            CREATE TABLE sessions (session_id TEXT PRIMARY KEY, network TEXT, mode TEXT, started_ms INTEGER, git_commit TEXT, dirty INTEGER, strategy_version TEXT, config_hash TEXT, symbols_json TEXT);
            CREATE TABLE orders (client_order_id TEXT PRIMARY KEY, session_id TEXT, order_id TEXT, symbol TEXT, side TEXT, order_type TEXT, price TEXT, qty TEXT, filled_qty TEXT, reduce_only INTEGER, status TEXT, created_ms INTEGER, updated_ms INTEGER, last_reason TEXT);
            CREATE TABLE order_events (id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT, ts_ms INTEGER, client_order_id TEXT, order_id TEXT, symbol TEXT, side TEXT, status TEXT, price TEXT, qty TEXT, filled_qty TEXT, reduce_only INTEGER, reason TEXT);
            CREATE TABLE fills (trade_id TEXT PRIMARY KEY, session_id TEXT, ts_ms INTEGER, order_id TEXT, client_order_id TEXT, symbol TEXT, side TEXT, role TEXT, reduce_only INTEGER, price REAL, qty REAL, notional_usd REAL, fee_usd REAL, mid_at_fill REAL, lighter_mid_at_fill REAL, spread_capture_bps REAL, spread_capture_usd REAL, position_effect TEXT, inventory_before REAL, inventory_after REAL, holding_secs INTEGER, order_age_ms INTEGER, age_bucket TEXT, cancel_pending INTEGER, from_snapshot INTEGER, qfex_spread_bps REAL, qfex_age_ms INTEGER, lighter_spread_bps REAL, lighter_age_ms INTEGER, basis_bps REAL, basis_ema_bps REAL, lighter_ret_50ms_bps REAL, lighter_ret_150ms_bps REAL, lighter_ret_500ms_bps REAL, raw_json TEXT);
            CREATE TABLE markouts (trade_id TEXT, horizon_secs INTEGER, session_id TEXT, ts_ms INTEGER, symbol TEXT, side TEXT, fill_price REAL, qty REAL, ref_mid REAL, markout_bps REAL, markout_usd REAL, lighter_mid REAL, lighter_markout_bps REAL, lighter_markout_usd REAL, position_effect TEXT, age_bucket TEXT, delay_ms INTEGER, PRIMARY KEY (trade_id, horizon_secs));
            CREATE TABLE risk_events (id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT, ts_ms INTEGER, event_type TEXT, symbol TEXT, severity TEXT, reason TEXT, details_json TEXT);
            CREATE TABLE account_snapshots (id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT, ts_ms INTEGER, equity_usd REAL, realised_pnl_usd REAL, unrealised_pnl_usd REAL, net_funding_usd REAL, positions_json TEXT, summary_json TEXT);
            """
        )
        conn.execute(
            "INSERT INTO sessions VALUES ('s1','paper','paper',1797050000000,'abc',0,'0.1.0','hash','[\"NBIS-USD\"]')"
        )
        conn.execute(
            "INSERT INTO orders VALUES ('c1','s1','o1','NBIS-USD','BUY','ALO','35.00','1.0','1.0',0,'FILLED',1797050001000,1797050002000,NULL)"
        )
        conn.execute(
            "INSERT INTO orders VALUES ('c2','s1','o2','NBIS-USD','SELL','ALO','35.05','1.0','0',0,'CANCELLED',1797050002500,1797050003000,'lighter_jump')"
        )
        conn.execute(
            "INSERT INTO fills VALUES ('t1','s1',1797050002000,'o1','c1','NBIS-USD','BUY','MAKER',0,35.0,1.0,35.0,0.0,35.02,35.02,5.71,0.02,'open',0.0,1.0,0,1000,'500_1999ms',0,0,5.7,100,3.2,20,0.0,0.0,0.1,0.2,0.3,'{}')"
        )
        conn.execute(
            "INSERT INTO markouts VALUES ('t1',1,'s1',1797050003000,'NBIS-USD','BUY',35.0,1.0,35.03,8.57,0.03,35.03,8.57,0.03,'open','500_1999ms',5)"
        )
        conn.execute(
            "INSERT INTO markouts VALUES ('t1',5,'s1',1797050007000,'NBIS-USD','BUY',35.0,1.0,35.04,11.43,0.04,35.04,11.43,0.04,'open','500_1999ms',8)"
        )
        conn.execute(
            "INSERT INTO risk_events (session_id,ts_ms,event_type,symbol,severity,reason,details_json) VALUES ('s1',1797050003000,'lighter_jump_cancel','NBIS-USD','INFO','LIGHTER_JUMP','{}')"
        )
        s0 = json.dumps({"lighter_valid_ticks": 95, "lighter_invalid_ticks": 5, "lighter_jump_cancels": 1})
        s1 = json.dumps({"lighter_valid_ticks": 195, "lighter_invalid_ticks": 5, "lighter_jump_cancels": 2})
        conn.execute("INSERT INTO account_snapshots (session_id,ts_ms,equity_usd,realised_pnl_usd,unrealised_pnl_usd,net_funding_usd,positions_json,summary_json) VALUES ('s1',1797050000000,300.0,0.0,0.0,0.0,'{}',?)", (s0,))
        conn.execute("INSERT INTO account_snapshots (session_id,ts_ms,equity_usd,realised_pnl_usd,unrealised_pnl_usd,net_funding_usd,positions_json,summary_json) VALUES ('s1',1797050010000,300.04,0.04,0.0,0.0,'{}',?)", (s1,))
        conn.commit()
        conn.close()

        ds = load_dataset(db_path=db)
        metrics = compute_review(ds)
        out = root / "out"
        written = organize_dataset(ds, out, metrics=metrics)
        md = render_markdown(metrics)
        html_doc = render_html(metrics, ds)
        assert "NBIS-USD" in md
        assert "+0.0400 USD" in md
        assert "<svg" in html_doc
        assert (out / "organized" / "fills.csv").exists()
        assert (out / "organized" / "daily_summary.csv").exists()
        assert len(written) >= 6
        print(md)
    print("qfex-analytics self-test PASSED")
    return 0


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog="qfex-analytics",
        description="fHFT QFEX post-trade review, data organization (ETL), and report generation",
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_org = sub.add_parser("organize", help="Clean and organize raw SQLite/JSONL data into CSV/Parquet")
    _add_source_args(p_org)
    p_org.add_argument("--out-dir", type=Path, required=True, help="Output directory")
    p_org.add_argument("--parquet", action="store_true", help="Also write Parquet files if pyarrow is installed")

    p_rev = sub.add_parser("review", help="Compute quantitative post-trade review metrics")
    _add_source_args(p_rev)
    p_rev.add_argument("--json-out", type=Path, default=None, help="Optional JSON metrics export path")

    p_rep = sub.add_parser("report", help="Run full ETL + review + generate Markdown & HTML reports")
    _add_source_args(p_rep)
    p_rep.add_argument("--out-dir", type=Path, required=True, help="Output directory for organized data & reports")
    p_rep.add_argument("--title", type=str, default="QFEX 0 bps ALO 做市复盘报告", help="Report title")
    p_rep.add_argument("--parquet", action="store_true", help="Also export Parquet files if pyarrow is installed")

    sub.add_parser("self-test", help="Run built-in deterministic end-to-end analytics self-test")

    args = parser.parse_args(argv)
    if args.cmd == "self-test":
        return run_self_test()

    ds = load_dataset(
        db_path=args.db,
        ledger_paths=args.ledger,
        session_id=args.session_id,
        network=args.network,
        mode=args.mode,
    )
    metrics = compute_review(ds)

    if args.cmd == "organize":
        written = organize_dataset(ds, args.out_dir, metrics=metrics, export_parquet=args.parquet)
        for k, p in sorted(written.items()):
            print(f"[organized] {k}: {p}")
        return 0

    if args.cmd == "review":
        print(render_markdown(metrics))
        if args.json_out:
            args.json_out.parent.mkdir(parents=True, exist_ok=True)
            args.json_out.write_text(json.dumps(metrics, indent=2, ensure_ascii=False), encoding="utf-8")
            print(f"[review] json written: {args.json_out}")
        return 0

    if args.cmd == "report":
        args.out_dir.mkdir(parents=True, exist_ok=True)
        written = organize_dataset(ds, args.out_dir, metrics=metrics, export_parquet=args.parquet)
        md_path = args.out_dir / "report.md"
        html_path = args.out_dir / "report.html"
        json_path = args.out_dir / "metrics.json"
        md_path.write_text(render_markdown(metrics, title=args.title), encoding="utf-8")
        html_path.write_text(render_html(metrics, ds, title=args.title), encoding="utf-8")
        json_path.write_text(json.dumps(metrics, indent=2, ensure_ascii=False), encoding="utf-8")
        print(f"[report] markdown: {md_path}")
        print(f"[report] html:     {html_path}")
        print(f"[report] metrics:  {json_path}")
        for k, p in sorted(written.items()):
            print(f"[data]   {k}: {p}")
        return 0

    return 1


if __name__ == "__main__":
    sys.exit(main())
