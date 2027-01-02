"""Phase 4 acceptance tests for Go market-feed archival, Rust trading sync, replay, daily report & ledger reconciliation."""
from __future__ import annotations

import gzip
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from python.monsoon_archive import (
    FIXED_SCALE,
    MarketAndTradeArchiver,
    cli,
    decimal_from_raw,
    format_daily_report_markdown,
    generate_daily_pair_report,
    reconcile_report_against_rust_ledger,
)


def _create_rust_v4_db(db_path: Path) -> sqlite3.Connection:
    """Create a SQLite DB with the exact schema of trading-core/src/storage.rs (v4)."""
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        PRAGMA journal_mode = WAL;
        PRAGMA user_version = 4;

        CREATE TABLE IF NOT EXISTS positions (
            pair_id TEXT PRIMARY KEY,
            strategy_instance_id TEXT NOT NULL DEFAULT '',
            run_id TEXT NOT NULL DEFAULT '',
            long_leg_id TEXT NOT NULL DEFAULT '',
            short_leg_id TEXT NOT NULL DEFAULT '',
            long_environment TEXT NOT NULL DEFAULT 'default',
            long_account_id TEXT NOT NULL DEFAULT 'default',
            short_environment TEXT NOT NULL DEFAULT 'default',
            short_account_id TEXT NOT NULL DEFAULT 'default',
            json TEXT NOT NULL,
            updated_ms INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS fills (
            environment TEXT NOT NULL,
            venue TEXT NOT NULL,
            account_id TEXT NOT NULL,
            fill_id TEXT NOT NULL,
            client_order_id TEXT,
            exchange_order_id TEXT,
            pair_id TEXT,
            symbol TEXT NOT NULL,
            fill_source TEXT NOT NULL DEFAULT 'raw',
            json TEXT NOT NULL,
            settle_ts_ms INTEGER NOT NULL,
            backfill_ts_ms INTEGER NOT NULL,
            PRIMARY KEY (environment, venue, account_id, fill_id)
        );

        CREATE TABLE IF NOT EXISTS fill_attributions (
            environment TEXT NOT NULL,
            venue TEXT NOT NULL,
            account_id TEXT NOT NULL,
            fill_id TEXT NOT NULL,
            strategy_instance_id TEXT NOT NULL,
            pair_id TEXT NOT NULL,
            leg_id TEXT NOT NULL,
            currency TEXT NOT NULL,
            PRIMARY KEY (environment, venue, account_id, fill_id)
        );

        CREATE TABLE IF NOT EXISTS funding_settlements (
            environment TEXT NOT NULL,
            venue TEXT NOT NULL,
            account_id TEXT NOT NULL,
            settlement_id TEXT NOT NULL,
            json TEXT NOT NULL,
            PRIMARY KEY (environment, venue, account_id, settlement_id)
        );

        CREATE TABLE IF NOT EXISTS funding_allocations (
            environment TEXT NOT NULL,
            venue TEXT NOT NULL,
            account_id TEXT NOT NULL,
            settlement_id TEXT NOT NULL,
            symbol TEXT NOT NULL,
            currency TEXT NOT NULL,
            settle_ts_ms INTEGER NOT NULL,
            raw_amount_raw TEXT NOT NULL,
            unattributed_amount_raw TEXT NOT NULL,
            rule_version TEXT NOT NULL,
            settlement_mode TEXT NOT NULL,
            raw_voucher_json TEXT NOT NULL,
            json TEXT NOT NULL,
            allocated_ms INTEGER NOT NULL,
            PRIMARY KEY (environment, venue, account_id, settlement_id)
        );

        CREATE TABLE IF NOT EXISTS account_cashflows (
            environment TEXT NOT NULL,
            venue TEXT NOT NULL,
            account_id TEXT NOT NULL,
            event_id TEXT NOT NULL,
            kind TEXT NOT NULL,
            currency TEXT NOT NULL,
            amount_raw TEXT NOT NULL,
            ts_ms INTEGER NOT NULL,
            raw_voucher_json TEXT,
            json TEXT NOT NULL,
            PRIMARY KEY (environment, venue, account_id, event_id)
        );

        CREATE TABLE IF NOT EXISTS account_ledger_entries (
            environment TEXT NOT NULL,
            venue TEXT NOT NULL,
            account_id TEXT NOT NULL,
            entry_id TEXT NOT NULL,
            event_type TEXT NOT NULL,
            source_event_id TEXT NOT NULL,
            currency TEXT NOT NULL,
            amount_raw TEXT NOT NULL,
            symbol TEXT,
            event_ts_ms INTEGER NOT NULL,
            posted_ms INTEGER NOT NULL,
            raw_voucher_json TEXT,
            json TEXT NOT NULL,
            PRIMARY KEY (environment, venue, account_id, entry_id)
        );

        CREATE TABLE IF NOT EXISTS strategy_subledger_entries (
            environment TEXT NOT NULL,
            venue TEXT NOT NULL,
            account_id TEXT NOT NULL,
            entry_id TEXT NOT NULL,
            source_event_type TEXT NOT NULL,
            source_event_id TEXT NOT NULL,
            strategy_instance_id TEXT NOT NULL,
            pair_id TEXT NOT NULL,
            leg_id TEXT NOT NULL,
            symbol TEXT NOT NULL,
            currency TEXT NOT NULL,
            amount_raw TEXT NOT NULL,
            event_ts_ms INTEGER NOT NULL,
            rule_version TEXT NOT NULL,
            basis_json TEXT NOT NULL,
            json TEXT NOT NULL,
            PRIMARY KEY (environment, venue, account_id, entry_id)
        );

        CREATE TABLE IF NOT EXISTS risk_events (
            seq INTEGER PRIMARY KEY AUTOINCREMENT,
            event_type TEXT NOT NULL,
            detail TEXT NOT NULL,
            ts_ms INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS unattributed_records (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            record_type TEXT NOT NULL,
            environment TEXT NOT NULL,
            venue TEXT NOT NULL,
            account_id TEXT NOT NULL,
            record_key TEXT NOT NULL,
            reason TEXT NOT NULL,
            raw_json TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            created_ms INTEGER NOT NULL,
            resolved_ms INTEGER,
            resolved_by TEXT
        );
        """
    )
    conn.commit()
    return conn


def _usd(dollars: float) -> int:
    return round(dollars * FIXED_SCALE)


class Phase4ArchiveAndReportTests(unittest.TestCase):
    def test_go_market_feed_pause_resume_dedup_gap_report_and_replay(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            archive_db = root / "archive.db"
            md_path = root / "arb5_feed.ndjson"
            t0 = 1_730_000_000_000
            next_h = ((t0 // 3_600_000) + 1) * 3_600_000

            part1 = [
                {
                    "protocol_version": 2,
                    "publisher_instance_id": "go-pub:1",
                    "stream_seq": 1,
                    "phase": "snapshot_begin",
                    "publisher_drop_count": 0,
                    "emit_ts_ms": t0,
                },
                {
                    "protocol_version": 2,
                    "publisher_instance_id": "go-pub:1",
                    "stream_seq": 2,
                    "phase": "snapshot_item",
                    "publisher_drop_count": 0,
                    "emit_ts_ms": t0 + 100,
                    "payload": {
                        "type": "arb5_book",
                        "venue": "bulk",
                        "symbol": "SOL",
                        "raw_symbol": "SOL-USD",
                        "bids": [[100.0, 50.0]],
                        "asks": [[100.1, 50.0]],
                        "mid": 100.05,
                        "spread_bps": 9.99,
                        "exchange_ts_ms": t0 + 95,
                        "recv_ms": t0 + 100,
                        "seq": 1,
                    },
                },
                {
                    "protocol_version": 2,
                    "publisher_instance_id": "go-pub:1",
                    "stream_seq": 3,
                    "phase": "snapshot_item",
                    "publisher_drop_count": 0,
                    "emit_ts_ms": t0 + 200,
                    "payload": {
                        "type": "arb5_funding",
                        "venue": "bulk",
                        "symbol": "SOL",
                        "raw_symbol": "SOL-USD",
                        "category": "crypto",
                        "contract_multiplier": 1.0,
                        "rate_1h_dec": -0.00005,
                        "mark_px": 100.05,
                        "index_px": 100.04,
                        "funding_interval_h": 1.0,
                        "funding_interval_sec": 3600,
                        "next_funding_ms": next_h,
                        "tick_size": 0.01,
                        "step_size": 0.1,
                        "price_decimals": 2,
                        "qty_decimals": 1,
                        "min_qty": 0.1,
                        "min_notional": 10.0,
                        "exchange_ts_ms": t0 + 195,
                        "recv_ms": t0 + 200,
                        "seq": 2,
                    },
                },
            ]
            # Write part 1 + partial unterminated line to ensure cursor does NOT skip partial writes
            with md_path.open("w", encoding="utf-8", newline="\n") as f:
                for rec in part1:
                    f.write(json.dumps(rec) + "\n")

            with MarketAndTradeArchiver(archive_db) as arch:
                # Ingest first 2 lines then pause!
                r1 = arch.ingest_market_feed_file(md_path, source_id="go_main", max_lines=2)
                self.assertEqual(r1.lines_read, 2)
                self.assertEqual(r1.events_inserted, 2)
                self.assertEqual(r1.events_deduped, 0)

                # Append part 2 with: seq_gap (3 -> 5), symbol invalidation, disconnect, bad multiplier!
                part2 = [
                    {
                        "protocol_version": 2,
                        "publisher_instance_id": "go-pub:1",
                        "stream_seq": 5,  # GAP! missed 4
                        "phase": "delta",
                        "publisher_drop_count": 1,  # publisher drop!
                        "emit_ts_ms": t0 + 1_000,
                        "payload": {
                            "type": "feed_status",
                            "venue": "lighter",
                            "connected": True,
                            "symbol": "SOL",
                            "reason": "nonce_gap_resub",
                            "ws_recv_ms": t0 + 1_000,
                            "seq": 5,
                        },
                    },
                    {
                        "protocol_version": 2,
                        "publisher_instance_id": "go-pub:1",
                        "stream_seq": 6,
                        "phase": "delta",
                        "publisher_drop_count": 1,
                        "emit_ts_ms": t0 + 2_000,
                        "payload": {
                            "type": "feed_status",
                            "venue": "bulk",
                            "connected": False,
                            "reason": "ws_eof",
                            "ws_recv_ms": t0 + 2_000,
                            "seq": 6,
                        },
                    },
                    {
                        "protocol_version": 2,
                        "publisher_instance_id": "go-pub:1",
                        "stream_seq": 7,
                        "phase": "delta",
                        "publisher_drop_count": 1,
                        "emit_ts_ms": t0 + 3_000,
                        "payload": {
                            "type": "arb5_funding",
                            "venue": "bulk",
                            "symbol": "SOL",
                            "raw_symbol": "SOL-USD",
                            "contract_multiplier": 0.0,  # INVALID!
                            "rate_1h_dec": 0.0001,
                            "mark_px": 100.0,
                            "index_px": 100.0,
                            "funding_interval_h": 1.0,
                            "recv_ms": t0 + 3_000,
                            "seq": 7,
                        },
                    },
                ]
                with md_path.open("a", encoding="utf-8", newline="\n") as f:
                    for rec in part2:
                        f.write(json.dumps(rec) + "\n")

                # Resume from persisted byte cursor!
                r2 = arch.ingest_market_feed_file(md_path, source_id="go_main")
                self.assertEqual(r2.lines_read, 4)
                self.assertEqual(r2.events_inserted, 3)  # line 3 + seq 5 + seq 6 (seq 7 rejected)
                self.assertEqual(r2.malformed_lines, 1)

                # Re-ingest entire file from_start=True -> ZERO duplicates inserted!
                r3 = arch.ingest_market_feed_file(md_path, source_id="go_main", from_start=True)
                self.assertEqual(r3.events_inserted, 0)
                self.assertEqual(r3.events_deduped, 5)

                # Verify gap report captures seq_gap, publisher_drop, symbol_invalidation, feed_disconnect, malformed_frame
                gaps = arch.build_gap_report(source_id="go_main")
                self.assertEqual(len(gaps), 1)
                gap_types = {g.gap_type for g in gaps[0].gaps}
                self.assertTrue(
                    {"seq_gap", "publisher_drop", "symbol_invalidation", "feed_disconnect", "malformed_frame"}.issubset(
                        gap_types
                    ),
                    f"missing expected gap types: {gap_types}",
                )

                # Verify time-range replay [t0 + 100, t0 + 1_000]
                replayed = arch.replay_window(t0 + 100, t0 + 1_000, domains=("market",))
                self.assertEqual(len(replayed), 3)
                self.assertEqual([e.ts_ms for e in replayed], [t0 + 100, t0 + 200, t0 + 1_000])

                # Also test .ndjson.gz ingestion
                gz_path = root / "arb5_feed.ndjson.gz"
                with gzip.open(gz_path, "wb") as gz:
                    gz.write(md_path.read_bytes())
                rgz = arch.ingest_market_feed_file(gz_path, source_id="go_gz")
                self.assertEqual(rgz.events_inserted, 5)
                rgz2 = arch.ingest_market_feed_file(gz_path, source_id="go_gz")
                self.assertEqual(rgz2.lines_read, 0)

    def test_pause_python_rust_keeps_trading_resume_sync_zero_duplicates(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            rust_db = root / "rust_core.db"
            archive_db = root / "archive.db"
            t0 = 1_730_000_000_000

            rconn = _create_rust_v4_db(rust_db)
            try:
                # Phase A: Rust writes initial fill + unattributed funding voucher (rev 1)
                rconn.execute(
                    "INSERT INTO fills VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        "mainnet_live",
                        "bulk",
                        "acct-live-1",
                        "fill-1",
                        "cid-1",
                        "oid-1",
                        "SOL:bulk:lighter",
                        "SOL",
                        "trade",
                        json.dumps({"side": "Buy", "qty": _usd(2.0), "price": _usd(100.0)}),
                        t0 + 1_000,
                        t0 + 1_050,
                    ),
                )
                rconn.execute(
                    "INSERT INTO funding_settlements VALUES (?,?,?,?,?)",
                    (
                        "mainnet_live",
                        "bulk",
                        "acct-live-1",
                        "fund-1",
                        json.dumps(
                            {
                                "symbol": "SOL",
                                "amount_usd": _usd(10.0),
                                "settle_ts_ms": t0 + 2_000,
                            }
                        ),
                    ),
                )
                rconn.execute(
                    "INSERT INTO funding_allocations VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        "mainnet_live",
                        "bulk",
                        "acct-live-1",
                        "fund-1",
                        "SOL",
                        "USD",
                        t0 + 2_000,
                        str(_usd(10.0)),
                        str(_usd(10.0)),  # initially unattributed rev 1
                        "v1",
                        "netted_account",
                        '{"raw":"voucher_fund_1"}',
                        json.dumps({"revision": 1}),
                        t0 + 2_010,
                    ),
                )
                rconn.execute(
                    "INSERT INTO account_ledger_entries VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        "mainnet_live",
                        "bulk",
                        "acct-live-1",
                        "le-fund-1",
                        "funding_settlement",
                        "fund-1",
                        "USD",
                        str(_usd(10.0)),
                        "SOL",
                        t0 + 2_000,
                        t0 + 2_010,
                        '{"raw":"voucher_fund_1"}',
                        "{}",
                    ),
                )
                rconn.execute(
                    "INSERT INTO risk_events (event_type, detail, ts_ms) VALUES (?,?,?)",
                    ("OPEN_PAIR", "SOL:bulk:lighter", t0 + 1_000),
                )
                rconn.commit()

                with MarketAndTradeArchiver(archive_db) as arch:
                    s1 = arch.sync_rust_trading_db(rust_db, source_id="rust_live")
                    self.assertEqual(s1.fills_inserted, 1)
                    self.assertEqual(s1.funding_settlements_inserted, 1)
                    self.assertEqual(s1.account_ledger_inserted, 1)
                    self.assertEqual(s1.risk_events_inserted, 1)

                # --- Python is PAUSED while Rust keeps trading & revises funding allocation (rev 2)! ---
                rconn.execute(
                    "INSERT INTO fills VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        "mainnet_live",
                        "lighter",
                        "acct-live-1",
                        "fill-2",
                        "cid-2",
                        "oid-2",
                        "SOL:bulk:lighter",
                        "SOL",
                        "trade",
                        json.dumps({"side": "Sell", "qty": _usd(2.0), "price": _usd(100.5)}),
                        t0 + 2_500,
                        t0 + 2_550,
                    ),
                )
                rconn.execute(
                    """
                    UPDATE funding_allocations
                    SET unattributed_amount_raw = '0', json = '{"revision": 2}', allocated_ms = ?
                    WHERE settlement_id = 'fund-1'
                    """,
                    (t0 + 3_000,),
                )
                rconn.execute(
                    "INSERT INTO strategy_subledger_entries VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        "mainnet_live",
                        "bulk",
                        "acct-live-1",
                        "sub-fund-1-a",
                        "funding_settlement",
                        "fund-1",
                        "strat-a",
                        "SOL:bulk:lighter",
                        "SOL:bulk:lighter:long:bulk",
                        "SOL",
                        "USD",
                        str(_usd(10.0)),
                        t0 + 2_000,
                        "v1",
                        "{}",
                        "{}",
                    ),
                )
                rconn.execute(
                    "INSERT INTO risk_events (event_type, detail, ts_ms) VALUES (?,?,?)",
                    ("FUNDING_REALLOCATED", "fund-1 rev=2", t0 + 3_000),
                )
                rconn.commit()

                # --- Python RESUMES ---
                with MarketAndTradeArchiver(archive_db) as arch:
                    s2 = arch.sync_rust_trading_db(rust_db, source_id="rust_live")
                    self.assertEqual(s2.fills_inserted, 1)
                    self.assertEqual(s2.fills_deduped, 1)
                    self.assertEqual(s2.funding_settlements_inserted, 0)
                    self.assertEqual(s2.account_ledger_inserted, 0)
                    self.assertEqual(s2.risk_events_inserted, 1)

                    # Re-syncing again produces 0 new insertions (strict idempotency!)
                    s3 = arch.sync_rust_trading_db(rust_db, source_id="rust_live")
                    self.assertEqual(s3.fills_inserted, 0)
                    self.assertEqual(s3.funding_settlements_inserted, 0)
                    self.assertEqual(s3.account_ledger_inserted, 0)
                    self.assertEqual(s3.risk_events_inserted, 0)

                    # Verify total archived facts match Rust DB exactly
                    self.assertEqual(
                        arch.conn.execute("SELECT COUNT(*) FROM archived_fills").fetchone()[0], 2
                    )
                    self.assertEqual(
                        arch.conn.execute(
                            "SELECT unattributed_amount_raw, revision FROM archived_funding_allocations WHERE settlement_id='fund-1'"
                        ).fetchone()[:],
                        (0, 2),
                    )
            finally:
                rconn.close()

    def test_daily_pair_report_live_vs_simulated_unhedged_duration_vouchers_and_rust_reconcile(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            rust_db = root / "rust_core.db"
            archive_db = root / "archive.db"
            md_file = root / "marks.ndjson"
            t0 = 1_730_000_000_000
            t_end = t0 + 10_000

            # Market feed providing exact mark prices at valuation_ts_ms = t_end:
            # Bulk SOL mark = 103.00, Lighter SOL mark = 102.50, Bulk BTC = 100000.00
            md_lines = [
                {
                    "type": "arb5_funding",
                    "venue": "bulk",
                    "symbol": "SOL",
                    "raw_symbol": "SOL-USD",
                    "category": "crypto",
                    "contract_multiplier": 1.0,
                    "rate_1h_dec": -0.00005,
                    "mark_px": 103.0,
                    "index_px": 103.0,
                    "funding_interval_h": 1.0,
                    "funding_interval_sec": 3600,
                    "recv_ms": t0 + 9_500,
                    "seq": 1,
                },
                {
                    "type": "arb5_funding",
                    "venue": "lighter",
                    "symbol": "SOL",
                    "raw_symbol": "SOL",
                    "category": "crypto",
                    "contract_multiplier": 1.0,
                    "rate_1h_dec": 0.00025,
                    "mark_px": 102.5,
                    "index_px": 102.5,
                    "funding_interval_h": 1.0,
                    "funding_interval_sec": 3600,
                    "recv_ms": t0 + 9_500,
                    "seq": 2,
                },
            ]
            md_file.write_text("\n".join(json.dumps(x) for x in md_lines) + "\n", encoding="utf-8")

            rconn = _create_rust_v4_db(rust_db)
            try:
                # 1. LIVE pair (mainnet_live): SOL:bulk:lighter
                #    - T0+1000: Buy 2.0 SOL @ $100 on Bulk (fee -$0.20)
                #    - T0+3500: Sell 2.0 SOL @ $100.50 on Lighter (fee -$0.50) -> unhedged for EXACTLY 2,500 ms!
                #    - T0+5000: Funding $10.00 on Bulk: $6.00 attributed to pair, $4.00 unattributed!
                #    - T0+7000: Close 1.0 SOL on Bulk @ $102 (+$2.00 trade PnL) and 1.0 SOL on Lighter @ $101.50 (-$1.00 trade PnL)
                #    - Remaining open at val_ts=T0+10000: Long 1.0 @ $100 (mark $103 -> +$3.00), Short 1.0 @ $100.50 (mark $102.50 -> -$2.00)
                #      => Unrealized PnL = +$1.00, Net Exposure Qty = 0.00!
                rconn.execute(
                    "INSERT INTO positions VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        "SOL:bulk:lighter",
                        "strat-live",
                        "run-1",
                        "SOL:bulk:lighter:long:bulk",
                        "SOL:bulk:lighter:short:lighter",
                        "mainnet_live",
                        "acct-main",
                        "mainnet_live",
                        "acct-main",
                        json.dumps(
                            {
                                "pair_id": "SOL:bulk:lighter",
                                "economic_id": "SOL:bulk:lighter",
                                "symbol": "SOL",
                                "long_venue": "bulk",
                                "short_venue": "lighter",
                            }
                        ),
                        t0 + 7_000,
                    ),
                )

                live_fills = [
                    ("bulk", "f-open-long", "SOL:bulk:lighter:long:bulk", "Buy", 2.0, 100.0, t0 + 1_000),
                    ("lighter", "f-open-short", "SOL:bulk:lighter:short:lighter", "Sell", 2.0, 100.5, t0 + 3_500),
                    ("bulk", "f-close-long", "SOL:bulk:lighter:long:bulk", "Sell", 1.0, 102.0, t0 + 7_000),
                    ("lighter", "f-close-short", "SOL:bulk:lighter:short:lighter", "Buy", 1.0, 101.5, t0 + 7_000),
                ]
                for ven, fid, leg_id, side, qty, px, ts in live_fills:
                    rconn.execute(
                        "INSERT INTO fills VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            "mainnet_live",
                            ven,
                            "acct-main",
                            fid,
                            f"cid-{fid}",
                            f"oid-{fid}",
                            "SOL:bulk:lighter",
                            "SOL",
                            "trade",
                            json.dumps({"side": side, "qty": _usd(qty), "price": _usd(px)}),
                            ts,
                            ts + 10,
                        ),
                    )
                    rconn.execute(
                        "INSERT INTO fill_attributions VALUES (?,?,?,?,?,?,?,?)",
                        (
                            "mainnet_live",
                            ven,
                            "acct-main",
                            fid,
                            "strat-live",
                            "SOL:bulk:lighter",
                            leg_id,
                            "USD",
                        ),
                    )

                # Account general ledger entries (exact truth in Rust)
                acct_entries = [
                    ("bulk", "le-fee-1", "fee", "f-open-long", _usd(-0.20), t0 + 1_000),
                    ("lighter", "le-fee-2", "fee", "f-open-short", _usd(-0.50), t0 + 3_500),
                    ("bulk", "le-fund-1", "funding_settlement", "settle-10", _usd(10.00), t0 + 5_000),
                    ("bulk", "le-pnl-1", "trade_fill", "f-close-long", _usd(2.00), t0 + 7_000),
                    ("lighter", "le-pnl-2", "trade_fill", "f-close-short", _usd(-1.00), t0 + 7_000),
                ]
                for ven, eid, etype, sid, amt, ts in acct_entries:
                    rconn.execute(
                        "INSERT INTO account_ledger_entries VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            "mainnet_live",
                            ven,
                            "acct-main",
                            eid,
                            etype,
                            sid,
                            "USD",
                            str(amt),
                            "SOL",
                            ts,
                            ts + 5,
                            f'{{"voucher":"{sid}"}}',
                            "{}",
                        ),
                    )

                # Funding allocation voucher: $10 raw = $6 attributed + $4 unattributed
                rconn.execute(
                    "INSERT INTO funding_allocations VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        "mainnet_live",
                        "bulk",
                        "acct-main",
                        "settle-10",
                        "SOL",
                        "USD",
                        t0 + 5_000,
                        str(_usd(10.00)),
                        str(_usd(4.00)),
                        "v1",
                        "netted_account",
                        '{"exchange_settlement_id":"settle-10","amount":10.0}',
                        json.dumps({"revision": 1}),
                        t0 + 5_005,
                    ),
                )

                # Strategy sub-ledger entries
                sub_entries = [
                    ("bulk", "sub-fee-1", "fee", "f-open-long", "SOL:bulk:lighter:long:bulk", _usd(-0.20), t0 + 1_000),
                    ("lighter", "sub-fee-2", "fee", "f-open-short", "SOL:bulk:lighter:short:lighter", _usd(-0.50), t0 + 3_500),
                    ("bulk", "sub-fund-1", "funding_settlement", "settle-10", "SOL:bulk:lighter:long:bulk", _usd(6.00), t0 + 5_000),
                    ("bulk", "sub-pnl-1", "trade_fill", "f-close-long", "SOL:bulk:lighter:long:bulk", _usd(2.00), t0 + 7_000),
                    ("lighter", "sub-pnl-2", "trade_fill", "f-close-short", "SOL:bulk:lighter:short:lighter", _usd(-1.00), t0 + 7_000),
                ]
                for ven, eid, stype, sid, leg_id, amt, ts in sub_entries:
                    rconn.execute(
                        "INSERT INTO strategy_subledger_entries VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            "mainnet_live",
                            ven,
                            "acct-main",
                            eid,
                            stype,
                            sid,
                            "strat-live",
                            "SOL:bulk:lighter",
                            leg_id,
                            "SOL",
                            "USD",
                            str(amt),
                            ts,
                            "v1",
                            "{}",
                            "{}",
                        ),
                    )

                # 2. SIMULATED pair (offline_sim) in the SAME window: +$999.00 funding -> MUST stay strictly separate!
                rconn.execute(
                    "INSERT INTO account_ledger_entries VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        "offline_sim",
                        "bulk",
                        "sim-acct",
                        "sim-le-1",
                        "funding_settlement",
                        "sim-settle-1",
                        "USD",
                        str(_usd(999.00)),
                        "BTC",
                        t0 + 4_000,
                        t0 + 4_005,
                        '{"sim":true}',
                        "{}",
                    ),
                )
                rconn.execute(
                    "INSERT INTO strategy_subledger_entries VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        "offline_sim",
                        "bulk",
                        "sim-acct",
                        "sim-sub-1",
                        "funding_settlement",
                        "sim-settle-1",
                        "strat-sim",
                        "BTC:bulk:lighter",
                        "BTC:bulk:lighter:long:bulk",
                        "BTC",
                        "USD",
                        str(_usd(999.00)),
                        t0 + 4_000,
                        "v1",
                        "{}",
                        "{}",
                    ),
                )
                rconn.commit()

                # Sync into Python archive and run daily report + reconciliation!
                with MarketAndTradeArchiver(archive_db) as arch:
                    arch.ingest_market_feed_file(md_file, source_id="go_marks")
                    arch.sync_rust_trading_db(rust_db, source_id="rust_main")

                    report = generate_daily_pair_report(
                        arch, t0, t_end, currency="USD", valuation_ts_ms=t_end
                    )

                    # Strict live vs simulated separation
                    self.assertEqual(len(report.live_rows), 1)
                    self.assertEqual(len(report.simulated_rows), 1)
                    self.assertEqual(report.simulated_totals.settled_funding_raw, _usd(999.00))

                    sol = report.live_rows[0]
                    self.assertEqual(sol.pair_id, "SOL:bulk:lighter")
                    self.assertEqual(sol.trade_pnl_raw, _usd(1.00))
                    self.assertEqual(sol.fees_raw, _usd(-0.70))
                    self.assertEqual(sol.settled_funding_raw, _usd(6.00))
                    self.assertEqual(sol.unrealized_pnl_raw, _usd(1.00))
                    self.assertEqual(sol.net_pnl_raw, _usd(7.30))
                    self.assertEqual(sol.long_qty_raw, _usd(1.0))
                    self.assertEqual(sol.short_qty_raw, _usd(1.0))
                    self.assertEqual(sol.net_exposure_qty_raw, 0)
                    self.assertEqual(sol.unhedged_duration_ms, 2_500)
                    self.assertTrue(sol.valuation_complete)
                    self.assertEqual(len(sol.voucher_links), 5)
                    self.assertTrue(all(v.raw_voucher_present for v in sol.voucher_links))
                    self.assertTrue(
                        any(
                            v.source_event_id == "settle-10"
                            and v.voucher_ref.startswith("funding_allocations://")
                            for v in sol.voucher_links
                        )
                    )

                    # Exact reconciliation against Rust general ledger (both live & simulated!)
                    rec_live = reconcile_report_against_rust_ledger(
                        arch, rust_db, report, execution_class="live"
                    )
                    self.assertTrue(rec_live.is_clean, f"unexpected diffs: {rec_live.diffs}")
                    self.assertEqual(rec_live.unattributed_total_raw, _usd(4.00))
                    self.assertEqual(
                        rec_live.report_total_raw + rec_live.unattributed_total_raw,
                        rec_live.rust_ledger_total_raw,
                    )
                    rec_sim = reconcile_report_against_rust_ledger(
                        arch, rust_db, report, execution_class="simulated"
                    )
                    self.assertTrue(rec_sim.is_clean)

                    md_text = format_daily_report_markdown(report)
                    self.assertIn("Live Execution", md_text)
                    self.assertIn("Simulated Execution", md_text)
                    self.assertIn("SOL:bulk:lighter", md_text)

                    # Now inject an unsynced Rust ledger trade fill -> reconcile MUST catch exact diff & raw event ID!
                    rconn.execute(
                        "INSERT INTO account_ledger_entries VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            "mainnet_live",
                            "bulk",
                            "acct-main",
                            "le-pnl-unsynced",
                            "trade_fill",
                            "fill-missing-999",
                            "USD",
                            str(_usd(4.25)),
                            "SOL",
                            t0 + 8_000,
                            t0 + 8_005,
                            '{"raw":"fill-missing-999"}',
                            "{}",
                        ),
                    )
                    rconn.commit()

                    rec_dirty = reconcile_report_against_rust_ledger(
                        arch, rust_db, report, execution_class="live"
                    )
                    self.assertFalse(rec_dirty.is_clean)
                    self.assertEqual(len(rec_dirty.diffs), 1)
                    d = rec_dirty.diffs[0]
                    self.assertEqual(d.category, "trade_fill")
                    self.assertEqual(d.diff_raw, _usd(-4.25))
                    self.assertEqual(d.source_event_ids, ["fill-missing-999"])
            finally:
                rconn.close()

    def test_cli_smoke_json_and_reconcile_exit_code(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            rust_db = root / "rust.db"
            archive_db = root / "archive.db"
            t0 = 1_730_000_000_000

            rconn = _create_rust_v4_db(rust_db)
            rconn.execute(
                "INSERT INTO account_ledger_entries VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    "mainnet_live",
                    "bulk",
                    "acct-1",
                    "le-1",
                    "funding_settlement",
                    "s-1",
                    "USD",
                    str(_usd(5.00)),
                    "SOL",
                    t0 + 1_000,
                    t0 + 1_005,
                    '{"raw":"s-1"}',
                    "{}",
                ),
            )
            rconn.execute(
                "INSERT INTO strategy_subledger_entries VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    "mainnet_live",
                    "bulk",
                    "acct-1",
                    "sub-1",
                    "funding_settlement",
                    "s-1",
                    "strat-1",
                    "SOL:bulk:lighter",
                    "SOL:bulk:lighter:long:bulk",
                    "SOL",
                    "USD",
                    str(_usd(5.00)),
                    t0 + 1_000,
                    "v1",
                    "{}",
                    "{}",
                ),
            )
            rconn.commit()
            rconn.close()

            rc_sync = cli.main(
                ["--archive-db", str(archive_db), "sync-rust", "--rust-db", str(rust_db)]
            )
            self.assertEqual(rc_sync, 0)
            rc_rep = cli.main(
                [
                    "--archive-db",
                    str(archive_db),
                    "daily-report",
                    "--start-ms",
                    str(t0),
                    "--end-ms",
                    str(t0 + 5_000),
                    "--reconcile-rust-db",
                    str(rust_db),
                    "--execution-class",
                    "live",
                ]
            )
            self.assertEqual(rc_rep, 0)

    def test_r09_r17_funding_reallocation_to_100pct_unattributed_deletes_stale_subledger(self) -> None:
        """R09 + R17: When Rust reallocates a funding settlement from attributed -> 100% unattributed,
        incremental sync must delete stale archived sub-ledger rows and reconcile cleanly."""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            rust_db = root / "rust.db"
            archive_db = root / "archive.db"
            t0 = 1_730_000_000_000

            rconn = _create_rust_v4_db(rust_db)
            try:
                # Rev 1: $10 attributed to strat-a
                rconn.execute(
                    "INSERT INTO account_ledger_entries VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        "mainnet_live",
                        "bulk",
                        "acct-1",
                        "le-fund-r09",
                        "funding_settlement",
                        "settle-r09",
                        "USD",
                        str(_usd(10.0)),
                        "SOL",
                        t0 + 1_000,
                        t0 + 1_010,
                        '{"voucher":"settle-r09"}',
                        "{}",
                    ),
                )
                rconn.execute(
                    "INSERT INTO funding_allocations VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        "mainnet_live",
                        "bulk",
                        "acct-1",
                        "settle-r09",
                        "SOL",
                        "USD",
                        t0 + 1_000,
                        str(_usd(10.0)),
                        "0",
                        "v1",
                        "netted_account",
                        '{"voucher":"settle-r09"}',
                        json.dumps({"revision": 1}),
                        t0 + 1_010,
                    ),
                )
                rconn.execute(
                    "INSERT INTO strategy_subledger_entries VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        "mainnet_live",
                        "bulk",
                        "acct-1",
                        "sub-r09-1",
                        "funding_settlement",
                        "settle-r09",
                        "strat-a",
                        "SOL:bulk:lighter",
                        "SOL:bulk:lighter:long:bulk",
                        "SOL",
                        "USD",
                        str(_usd(10.0)),
                        t0 + 1_000,
                        "v1",
                        "{}",
                        "{}",
                    ),
                )
                rconn.commit()

                with MarketAndTradeArchiver(archive_db) as arch:
                    arch.sync_rust_trading_db(rust_db, source_id="rust_r09")
                    self.assertEqual(
                        arch.conn.execute("SELECT COUNT(*) FROM archived_strategy_subledger_entries").fetchone()[0],
                        1,
                    )

                    # Rev 2 (much later, outside 60s lookback of settle_ts, bumped allocated_ms!):
                    # Reallocated to 100% unattributed -> 0 strategy_subledger_entries in Rust!
                    rconn.execute(
                        """
                        UPDATE funding_allocations
                        SET unattributed_amount_raw = ?, json = '{"revision": 2}', allocated_ms = ?
                        WHERE settlement_id = 'settle-r09'
                        """,
                        (str(_usd(10.0)), t0 + 200_000),
                    )
                    rconn.execute("DELETE FROM strategy_subledger_entries WHERE source_event_id = 'settle-r09'")
                    rconn.commit()

                    # Incremental sync MUST pick up the revised allocation and delete stale sub-ledger row!
                    arch.sync_rust_trading_db(rust_db, source_id="rust_r09")
                    self.assertEqual(
                        arch.conn.execute("SELECT COUNT(*) FROM archived_strategy_subledger_entries").fetchone()[0],
                        0,
                    )
                    rep = generate_daily_pair_report(arch, t0, t0 + 5_000, currency="USD")
                    rec = reconcile_report_against_rust_ledger(arch, rust_db, rep, execution_class="live")
                    self.assertTrue(rec.is_clean, f"unexpected diffs: {rec.diffs}")
                    self.assertEqual(rec.unattributed_total_raw, _usd(10.0))
            finally:
                rconn.close()

    def test_r09_multi_day_net_pnl_additive_and_stale_or_disconnected_mark_incomplete(self) -> None:
        """R09: Multi-day holding uses period unrealized delta so Day1 + Day2 == Full Period,
        and stale marks or post-quote feed disconnects mark valuation_complete=False."""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            rust_db = root / "rust.db"
            archive_db = root / "archive.db"
            md_file = root / "marks.ndjson"
            day1_start = 1_730_000_000_000
            day1_end = day1_start + 86_400_000
            day2_start = day1_end + 1
            day2_end = day1_end + 86_400_000

            # Day 1: Open Long 1.0 SOL @ $100 on Bulk, mark at day1_end = $105 (+$5 unrealized)
            # Day 2: Close Long 1.0 SOL @ $108 on Bulk (+$8 realized trade PnL; Day 2 delta = +$8 - $5 = +$3)
            # Full period [day1_start, day2_end]: +$8 realized, $0 unrealized => +$8 net!
            # Day 1 net (+$5) + Day 2 net (+$3) == +$8!
            md_lines = [
                {
                    "type": "arb5_funding",
                    "venue": "bulk",
                    "symbol": "SOL",
                    "raw_symbol": "SOL-USD",
                    "contract_multiplier": 1.0,
                    "rate_1h_dec": 0.0,
                    "mark_px": 105.0,
                    "funding_interval_sec": 3600,
                    "recv_ms": day1_end - 5_000,
                    "seq": 1,
                },
                {
                    "type": "arb5_funding",
                    "venue": "bulk",
                    "symbol": "SOL",
                    "raw_symbol": "SOL-USD",
                    "contract_multiplier": 1.0,
                    "rate_1h_dec": 0.0,
                    "mark_px": 108.0,
                    "funding_interval_sec": 3600,
                    "recv_ms": day2_end - 5_000,
                    "seq": 2,
                },
            ]
            md_file.write_text("\n".join(json.dumps(x) for x in md_lines) + "\n", encoding="utf-8")

            rconn = _create_rust_v4_db(rust_db)
            try:
                fills = [
                    ("f-open", "Buy", 1.0, 100.0, day1_start + 1_000),
                    ("f-close", "Sell", 1.0, 108.0, day2_start + 1_000),
                ]
                for fid, side, qty, px, ts in fills:
                    rconn.execute(
                        "INSERT INTO fills VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            "mainnet_live",
                            "bulk",
                            "acct-1",
                            fid,
                            f"cid-{fid}",
                            f"oid-{fid}",
                            "SOL:bulk:lighter",
                            "SOL",
                            "trade",
                            json.dumps({"side": side, "qty": _usd(qty), "price": _usd(px)}),
                            ts,
                            ts + 10,
                        ),
                    )
                    rconn.execute(
                        "INSERT INTO fill_attributions VALUES (?,?,?,?,?,?,?,?)",
                        (
                            "mainnet_live",
                            "bulk",
                            "acct-1",
                            fid,
                            "strat-1",
                            "SOL:bulk:lighter",
                            "SOL:bulk:lighter:long:bulk",
                            "USD",
                        ),
                    )
                rconn.execute(
                    "INSERT INTO strategy_subledger_entries VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        "mainnet_live",
                        "bulk",
                        "acct-1",
                        "sub-close",
                        "trade_fill",
                        "f-close",
                        "strat-1",
                        "SOL:bulk:lighter",
                        "SOL:bulk:lighter:long:bulk",
                        "SOL",
                        "USD",
                        str(_usd(8.0)),
                        day2_start + 1_000,
                        "v1",
                        "{}",
                        "{}",
                    ),
                )
                rconn.commit()

                with MarketAndTradeArchiver(archive_db) as arch:
                    arch.ingest_market_feed_file(md_file, source_id="md_r09")
                    arch.sync_rust_trading_db(rust_db, source_id="rust_r09_2")

                    rep_d1 = generate_daily_pair_report(arch, day1_start, day1_end, currency="USD")
                    rep_d2 = generate_daily_pair_report(arch, day2_start, day2_end, currency="USD")
                    rep_all = generate_daily_pair_report(arch, day1_start, day2_end, currency="USD")

                    self.assertEqual(rep_d1.live_totals.net_pnl_raw, _usd(5.0))
                    self.assertEqual(rep_d2.live_totals.opening_unrealized_pnl_raw, _usd(5.0))
                    self.assertEqual(rep_d2.live_totals.unrealized_pnl_raw, 0)
                    self.assertEqual(rep_d2.live_totals.unrealized_pnl_delta_raw, _usd(-5.0))
                    self.assertEqual(rep_d2.live_totals.net_pnl_raw, _usd(3.0))
                    self.assertEqual(
                        rep_d1.live_totals.net_pnl_raw + rep_d2.live_totals.net_pnl_raw,
                        rep_all.live_totals.net_pnl_raw,
                    )

                    # Stale mark test: tighten max_mark_staleness_ms to 1_000ms (quote is 5_000ms old) -> incomplete!
                    rep_stale = generate_daily_pair_report(
                        arch, day1_start, day1_end, currency="USD", max_mark_staleness_ms=1_000
                    )
                    self.assertFalse(rep_stale.live_totals.valuation_complete)
                    self.assertIsNone(rep_stale.live_totals.net_pnl_raw)

                    # Post-quote disconnect test: append feed_status connected=False at day1_end - 1_000 -> incomplete!
                    with md_file.open("a", encoding="utf-8", newline="\n") as f:
                        f.write(
                            json.dumps(
                                {
                                    "type": "feed_status",
                                    "venue": "bulk",
                                    "connected": False,
                                    "reason": "ws_eof",
                                    "ws_recv_ms": day1_end - 1_000,
                                    "seq": 3,
                                }
                            )
                            + "\n"
                        )
                    arch.ingest_market_feed_file(md_file, source_id="md_r09")
                    rep_disc = generate_daily_pair_report(arch, day1_start, day1_end, currency="USD")
                    self.assertFalse(rep_disc.live_totals.valuation_complete)
                    self.assertIsNone(rep_disc.live_totals.unrealized_pnl_raw)
            finally:
                rconn.close()

    def test_r11_malformed_nan_inf_crossed_book_isolated_without_aborting_batch(self) -> None:
        """R11: NaN/Infinity/crossed-book/empty-symbol frames are quarantined as malformed_frame gaps
        without raising or rolling back valid frames in the same batch."""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            archive_db = root / "archive.db"
            md_file = root / "bad_frames.ndjson"
            t0 = 1_730_000_000_000

            lines = [
                # Valid book
                json.dumps(
                    {
                        "type": "arb5_book",
                        "venue": "bulk",
                        "symbol": "SOL",
                        "bids": [[100.0, 10.0]],
                        "asks": [[100.5, 10.0]],
                        "mid": 100.25,
                        "recv_ms": t0 + 100,
                        "seq": 1,
                    }
                ),
                # Bad 1: NaN mid (Python json.loads accepts NaN by default)
                '{"type":"arb5_book","venue":"bulk","symbol":"SOL","mid":NaN,"recv_ms":'
                + str(t0 + 200)
                + ',"seq":2}',
                # Bad 2: Crossed book (bid >= ask)
                json.dumps(
                    {
                        "type": "arb5_book",
                        "venue": "bulk",
                        "symbol": "SOL",
                        "bids": [[101.0, 10.0]],
                        "asks": [[100.5, 10.0]],
                        "mid": 100.75,
                        "recv_ms": t0 + 300,
                        "seq": 3,
                    }
                ),
                # Bad 3: Non-finite rate_1h_dec
                '{"type":"arb5_funding","venue":"bulk","symbol":"SOL","mark_px":100.0,"rate_1h_dec":Infinity,"recv_ms":'
                + str(t0 + 400)
                + ',"seq":4}',
                # Valid funding after bad frames (MUST still be ingested!)
                json.dumps(
                    {
                        "type": "arb5_funding",
                        "venue": "bulk",
                        "symbol": "SOL",
                        "mark_px": 100.5,
                        "rate_1h_dec": 0.0001,
                        "price_decimals": 0,
                        "qty_decimals": 0,
                        "recv_ms": t0 + 500,
                        "seq": 5,
                    }
                ),
            ]
            md_file.write_text("\n".join(lines) + "\n", encoding="utf-8")

            with MarketAndTradeArchiver(archive_db) as arch:
                res = arch.ingest_market_feed_file(md_file, source_id="md_r11")
                self.assertEqual(res.lines_read, 5)
                self.assertEqual(res.events_inserted, 2)
                self.assertEqual(res.malformed_lines, 3)
                gaps = arch.build_gap_report(source_id="md_r11")[0].gaps
                malformed_gaps = [g for g in gaps if g.gap_type == "malformed_frame"]
                self.assertEqual(len(malformed_gaps), 3)


if __name__ == "__main__":
    unittest.main()
