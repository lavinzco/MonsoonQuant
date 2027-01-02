"""
Unified Go Market-Data & Rust Trading-Core Archiver with Per-Source Cursors,
Pause/Resume Continuation, Exact Deduplication, Gap Reporting, and Time-Range Replay.

Hard invariants:
- Strictly opens Rust `trading-core` SQLite databases in read-only URI mode (`?mode=ro`)
  so Python archival NEVER acquires write locks on the live Rust trading process.
- All batch ingestion + per-source cursor updates commit atomically in a single SQLite
  transaction on the archive database.
- Pausing and resuming archival (or re-ingesting overlapping files / DB snapshots) produces
  zero duplicate events and preserves full raw vouchers.
"""
from __future__ import annotations

import gzip
import hashlib
import json
import math
import sqlite3
import time
from dataclasses import asdict, dataclass, field
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Iterator

FIXED_SCALE: int = 100_000_000  # Exact 1e8 scale matching trading-core::fixed::SCALE


def raw_from_float(val: float | int | str | Decimal) -> int:
    """Convert numeric value to exact 1e8 integer representation."""
    d = Decimal(str(val))
    return int((d * FIXED_SCALE).to_integral_value())


def decimal_from_raw(raw: int | str) -> Decimal:
    """Convert exact 1e8 integer raw value into Decimal."""
    return Decimal(int(raw)) / Decimal(FIXED_SCALE)


def classify_execution_class(environment: str | None) -> str:
    """Strictly separate real mainnet trading from simulated/paper/testnet execution."""
    env = (environment or "").strip().lower()
    if env in ("mainnet_live", "mainnet", "live", "prod", "production") or env.startswith(
        "mainnet_"
    ):
        return "live"
    return "simulated"


def _now_ms() -> int:
    return time.time_ns() // 1_000_000


def _open_sqlite_ro(db_path: Path) -> sqlite3.Connection:
    if not db_path.exists():
        raise FileNotFoundError(f"Rust trading-core SQLite DB not found: {db_path}")
    uri = f"file:{db_path.resolve().as_posix()}?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=5.0)
    conn.row_factory = sqlite3.Row
    return conn


ARCHIVE_SCHEMA_SQL = """
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS archive_source_cursors (
    source_id TEXT PRIMARY KEY,
    source_kind TEXT NOT NULL,
    location TEXT NOT NULL,
    byte_offset INTEGER NOT NULL DEFAULT 0,
    line_no INTEGER NOT NULL DEFAULT 0,
    last_seq INTEGER NOT NULL DEFAULT 0,
    last_stream_seq INTEGER NOT NULL DEFAULT 0,
    last_ts_ms INTEGER NOT NULL DEFAULT 0,
    last_publisher_drop_count INTEGER NOT NULL DEFAULT 0,
    last_rowid INTEGER NOT NULL DEFAULT 0,
    total_ingested INTEGER NOT NULL DEFAULT 0,
    total_deduped INTEGER NOT NULL DEFAULT 0,
    updated_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS market_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_id TEXT NOT NULL,
    event_key TEXT NOT NULL UNIQUE,
    protocol_version INTEGER NOT NULL DEFAULT 1,
    publisher_instance_id TEXT,
    stream_seq INTEGER,
    phase TEXT,
    event_type TEXT NOT NULL,
    venue TEXT NOT NULL,
    symbol TEXT NOT NULL DEFAULT '',
    raw_symbol TEXT NOT NULL DEFAULT '',
    contract_multiplier REAL,
    tick_size REAL,
    step_size REAL,
    price_decimals INTEGER,
    qty_decimals INTEGER,
    funding_interval_sec INTEGER,
    next_funding_ms INTEGER,
    mid_raw INTEGER,
    mark_px_raw INTEGER,
    rate_1h_raw INTEGER,
    exchange_ts_ms INTEGER NOT NULL DEFAULT 0,
    recv_ts_ms INTEGER NOT NULL,
    seq INTEGER NOT NULL DEFAULT 0,
    connected INTEGER,
    reason TEXT,
    raw_json TEXT NOT NULL,
    ingested_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_market_events_ts
    ON market_events(recv_ts_ms, id);
CREATE INDEX IF NOT EXISTS idx_market_events_venue_sym_ts
    ON market_events(venue, symbol, event_type, recv_ts_ms);

CREATE TABLE IF NOT EXISTS archive_gaps (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_id TEXT NOT NULL,
    gap_type TEXT NOT NULL,
    severity TEXT NOT NULL,
    venue TEXT,
    symbol TEXT,
    expected_seq INTEGER,
    actual_seq INTEGER,
    prev_ts_ms INTEGER,
    curr_ts_ms INTEGER,
    detail TEXT NOT NULL,
    detected_ms INTEGER NOT NULL,
    UNIQUE(source_id, gap_type, expected_seq, actual_seq, prev_ts_ms, curr_ts_ms)
);
CREATE INDEX IF NOT EXISTS idx_archive_gaps_source_ts
    ON archive_gaps(source_id, detected_ms);

CREATE TABLE IF NOT EXISTS archived_fills (
    source_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    execution_class TEXT NOT NULL,
    venue TEXT NOT NULL,
    account_id TEXT NOT NULL,
    fill_id TEXT NOT NULL,
    client_order_id TEXT,
    exchange_order_id TEXT,
    pair_id TEXT,
    symbol TEXT NOT NULL,
    fill_source TEXT NOT NULL,
    side TEXT NOT NULL,
    qty_raw INTEGER NOT NULL,
    price_raw INTEGER NOT NULL,
    settle_ts_ms INTEGER NOT NULL,
    backfill_ts_ms INTEGER NOT NULL,
    raw_json TEXT NOT NULL,
    ingested_ms INTEGER NOT NULL,
    PRIMARY KEY (environment, venue, account_id, fill_id)
);
CREATE INDEX IF NOT EXISTS idx_archived_fills_ts
    ON archived_fills(settle_ts_ms, environment, venue, account_id);

CREATE TABLE IF NOT EXISTS archived_fill_attributions (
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

CREATE TABLE IF NOT EXISTS archived_funding_settlements (
    source_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    execution_class TEXT NOT NULL,
    venue TEXT NOT NULL,
    account_id TEXT NOT NULL,
    settlement_id TEXT NOT NULL,
    pair_id TEXT,
    symbol TEXT NOT NULL,
    amount_raw INTEGER NOT NULL,
    settle_ts_ms INTEGER NOT NULL,
    raw_json TEXT NOT NULL,
    ingested_ms INTEGER NOT NULL,
    PRIMARY KEY (environment, venue, account_id, settlement_id)
);
CREATE INDEX IF NOT EXISTS idx_archived_funding_ts
    ON archived_funding_settlements(settle_ts_ms, environment, venue, account_id);

CREATE TABLE IF NOT EXISTS archived_funding_allocations (
    source_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    execution_class TEXT NOT NULL,
    venue TEXT NOT NULL,
    account_id TEXT NOT NULL,
    settlement_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    currency TEXT NOT NULL,
    settle_ts_ms INTEGER NOT NULL,
    raw_amount_raw INTEGER NOT NULL,
    unattributed_amount_raw INTEGER NOT NULL,
    rule_version TEXT NOT NULL,
    settlement_mode TEXT NOT NULL,
    revision INTEGER NOT NULL DEFAULT 1,
    raw_voucher_json TEXT NOT NULL,
    raw_json TEXT NOT NULL,
    allocated_ms INTEGER NOT NULL,
    ingested_ms INTEGER NOT NULL,
    PRIMARY KEY (environment, venue, account_id, settlement_id)
);

CREATE TABLE IF NOT EXISTS archived_account_cashflows (
    source_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    execution_class TEXT NOT NULL,
    venue TEXT NOT NULL,
    account_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    currency TEXT NOT NULL,
    amount_raw INTEGER NOT NULL,
    ts_ms INTEGER NOT NULL,
    raw_voucher_json TEXT,
    raw_json TEXT NOT NULL,
    ingested_ms INTEGER NOT NULL,
    PRIMARY KEY (environment, venue, account_id, event_id)
);

CREATE TABLE IF NOT EXISTS archived_account_ledger_entries (
    source_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    execution_class TEXT NOT NULL,
    venue TEXT NOT NULL,
    account_id TEXT NOT NULL,
    entry_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    source_event_id TEXT NOT NULL,
    currency TEXT NOT NULL,
    amount_raw INTEGER NOT NULL,
    symbol TEXT,
    event_ts_ms INTEGER NOT NULL,
    posted_ms INTEGER NOT NULL,
    raw_voucher_json TEXT,
    raw_json TEXT NOT NULL,
    ingested_ms INTEGER NOT NULL,
    PRIMARY KEY (environment, venue, account_id, entry_id)
);
CREATE INDEX IF NOT EXISTS idx_archived_acct_ledger_window
    ON archived_account_ledger_entries(environment, currency, event_ts_ms);

CREATE TABLE IF NOT EXISTS archived_strategy_subledger_entries (
    source_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    execution_class TEXT NOT NULL,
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
    amount_raw INTEGER NOT NULL,
    event_ts_ms INTEGER NOT NULL,
    rule_version TEXT NOT NULL,
    basis_json TEXT NOT NULL,
    raw_json TEXT NOT NULL,
    ingested_ms INTEGER NOT NULL,
    PRIMARY KEY (environment, venue, account_id, entry_id)
);
CREATE INDEX IF NOT EXISTS idx_archived_subledger_pair_window
    ON archived_strategy_subledger_entries(pair_id, currency, event_ts_ms);

CREATE TABLE IF NOT EXISTS archived_positions (
    source_id TEXT NOT NULL,
    pair_id TEXT PRIMARY KEY,
    strategy_instance_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    long_leg_id TEXT NOT NULL,
    short_leg_id TEXT NOT NULL,
    long_environment TEXT NOT NULL,
    long_account_id TEXT NOT NULL,
    short_environment TEXT NOT NULL,
    short_account_id TEXT NOT NULL,
    execution_class TEXT NOT NULL,
    raw_json TEXT NOT NULL,
    updated_ms INTEGER NOT NULL,
    ingested_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS archived_risk_events (
    source_id TEXT NOT NULL,
    source_seq INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    detail TEXT NOT NULL,
    ts_ms INTEGER NOT NULL,
    ingested_ms INTEGER NOT NULL,
    PRIMARY KEY (source_id, source_seq)
);

CREATE TABLE IF NOT EXISTS archived_unattributed_records (
    source_id TEXT NOT NULL,
    record_type TEXT NOT NULL,
    environment TEXT NOT NULL,
    execution_class TEXT NOT NULL,
    venue TEXT NOT NULL,
    account_id TEXT NOT NULL,
    record_key TEXT NOT NULL,
    reason TEXT NOT NULL,
    raw_json TEXT NOT NULL,
    status TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    ingested_ms INTEGER NOT NULL,
    PRIMARY KEY (environment, venue, account_id, record_type, record_key)
);
"""


@dataclass
class IngestResult:
    source_id: str
    lines_read: int = 0
    events_inserted: int = 0
    events_deduped: int = 0
    gaps_detected: int = 0
    malformed_lines: int = 0
    end_byte_offset: int = 0
    end_line_no: int = 0


@dataclass
class RustSyncResult:
    source_id: str
    fills_inserted: int = 0
    fills_deduped: int = 0
    funding_settlements_inserted: int = 0
    funding_allocations_upserted: int = 0
    account_ledger_inserted: int = 0
    subledger_upserted: int = 0
    cashflows_inserted: int = 0
    positions_upserted: int = 0
    risk_events_inserted: int = 0
    unattributed_upserted: int = 0


@dataclass
class GapRecord:
    source_id: str
    gap_type: str
    severity: str
    venue: str | None
    symbol: str | None
    expected_seq: int | None
    actual_seq: int | None
    prev_ts_ms: int | None
    curr_ts_ms: int | None
    detail: str
    detected_ms: int


@dataclass
class SourceGapSummary:
    source_id: str
    source_kind: str
    location: str
    byte_offset: int
    line_no: int
    last_seq: int
    last_ts_ms: int
    total_ingested: int
    total_deduped: int
    gap_count: int
    gaps: list[GapRecord] = field(default_factory=list)


@dataclass
class ReplayEvent:
    ts_ms: int
    domain: str  # "market" | "fill" | "funding_settlement" | "account_ledger" | "subledger" | "risk"
    event_type: str
    source_id: str
    environment: str
    execution_class: str
    venue: str
    account_id: str
    symbol: str
    payload: dict[str, Any]


class MarketAndTradeArchiver:
    """Unified SQLite WAL archiver for Go market-data feeds and Rust trading-core facts."""

    def __init__(self, archive_db_path: str | Path) -> None:
        self.db_path = Path(archive_db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(self.db_path), timeout=10.0)
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(ARCHIVE_SCHEMA_SQL)
        self.conn.commit()

    def close(self) -> None:
        self.conn.close()

    def __enter__(self) -> "MarketAndTradeArchiver":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    # ------------------------------------------------------------------
    # Per-source cursor helpers
    # ------------------------------------------------------------------

    def get_cursor(self, source_id: str) -> dict[str, Any] | None:
        row = self.conn.execute(
            "SELECT * FROM archive_source_cursors WHERE source_id = ?",
            (source_id,),
        ).fetchone()
        return dict(row) if row is not None else None

    def list_cursors(self) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT * FROM archive_source_cursors ORDER BY source_id"
        ).fetchall()
        return [dict(r) for r in rows]

    def _record_gap(
        self,
        cur: sqlite3.Cursor,
        *,
        source_id: str,
        gap_type: str,
        severity: str,
        venue: str | None = None,
        symbol: str | None = None,
        expected_seq: int | None = None,
        actual_seq: int | None = None,
        prev_ts_ms: int | None = None,
        curr_ts_ms: int | None = None,
        detail: str,
        now_ms: int,
    ) -> bool:
        cur.execute(
            """
            INSERT OR IGNORE INTO archive_gaps (
                source_id, gap_type, severity, venue, symbol,
                expected_seq, actual_seq, prev_ts_ms, curr_ts_ms, detail, detected_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                source_id,
                gap_type,
                severity,
                venue,
                symbol,
                expected_seq,
                actual_seq,
                prev_ts_ms,
                curr_ts_ms,
                detail,
                now_ms,
            ),
        )
        return cur.rowcount > 0

    # ------------------------------------------------------------------
    # 1. Go Market-Data Feed Ingestion (NDJSON / .ndjson.gz, v1 & AttestedV2)
    # ------------------------------------------------------------------

    def ingest_market_feed_file(
        self,
        file_path: str | Path,
        *,
        source_id: str | None = None,
        max_lines: int | None = None,
        stale_gap_threshold_ms: int = 30_000,
        from_start: bool = False,
    ) -> IngestResult:
        """
        Incrementally archive Go `arb5-gateway` NDJSON / .ndjson.gz feed recordings.

        - Supports pause/resume via `max_lines` and persisted per-source byte/line cursors.
        - Re-ingesting with `from_start=True` or overlapping records deduplicates strictly.
        - Detects sequence gaps, sequence regressions, timestamp regressions, publisher drops,
          feed disconnects, symbol invalidations, stale gaps, and malformed contract frames.
        """
        path = Path(file_path)
        if not path.exists():
            raise FileNotFoundError(f"Market feed file not found: {path}")
        src_id = source_id or f"go_md:{path.resolve().as_posix()}"
        is_gzip = path.suffix.lower() == ".gz"
        now_ms = _now_ms()

        existing = self.get_cursor(src_id)
        byte_offset = 0 if (from_start or existing is None) else int(existing["byte_offset"])
        line_no = 0 if (from_start or existing is None) else int(existing["line_no"])
        last_seq = 0 if (from_start or existing is None) else int(existing["last_seq"])
        last_stream_seq = (
            0 if (from_start or existing is None) else int(existing["last_stream_seq"])
        )
        last_ts_ms = 0 if (from_start or existing is None) else int(existing["last_ts_ms"])
        last_pub_drops = (
            0
            if (from_start or existing is None)
            else int(existing["last_publisher_drop_count"])
        )
        prev_ingested = 0 if existing is None else int(existing["total_ingested"])
        prev_deduped = 0 if existing is None else int(existing["total_deduped"])

        res = IngestResult(source_id=src_id, end_byte_offset=byte_offset, end_line_no=line_no)

        cur = self.conn.cursor()
        cur.execute("BEGIN IMMEDIATE")
        try:
            if is_gzip:
                fh = gzip.open(path, "rb")
                skip_lines = line_no
            else:
                fh = path.open("rb")
                if byte_offset > 0:
                    fh.seek(byte_offset)
                skip_lines = 0

            with fh:
                if skip_lines > 0:
                    for _ in range(skip_lines):
                        if not fh.readline():
                            break

                while True:
                    if max_lines is not None and res.lines_read >= max_lines:
                        break
                    raw_line = fh.readline()
                    if not raw_line:
                        break
                    if not raw_line.endswith(b"\n"):
                        # Unterminated trailing frame (e.g. live writer mid-flush):
                        # do NOT advance byte_offset past it so resume reads it cleanly once complete!
                        break

                    line_no += 1
                    res.lines_read += 1
                    if not is_gzip:
                        byte_offset += len(raw_line)
                    else:
                        byte_offset += len(raw_line)

                    text = raw_line.decode("utf-8", errors="replace").strip()
                    if not text:
                        continue

                    try:
                        obj = json.loads(text)
                    except json.JSONDecodeError as exc:
                        res.malformed_lines += 1
                        if self._record_gap(
                            cur,
                            source_id=src_id,
                            gap_type="malformed_frame",
                            severity="error",
                            expected_seq=line_no,
                            actual_seq=line_no,
                            prev_ts_ms=last_ts_ms,
                            curr_ts_ms=now_ms,
                            detail=f"line {line_no}: invalid JSON ({exc})",
                            now_ms=now_ms,
                        ):
                            res.gaps_detected += 1
                        continue

                    if not isinstance(obj, dict):
                        res.malformed_lines += 1
                        continue

                    # Detect AttestedV2Envelope vs legacy v1 Go frame
                    proto_ver = 1
                    pub_id: str | None = None
                    stream_seq: int | None = None
                    phase: str | None = None
                    payload = obj
                    emit_ts_ms = 0

                    if "protocol_version" in obj and "stream_seq" in obj:
                        proto_ver = int(obj.get("protocol_version") or 2)
                        pub_id = str(obj.get("publisher_instance_id") or "")
                        stream_seq = int(obj["stream_seq"])
                        phase = str(obj.get("phase") or "")
                        emit_ts_ms = int(obj.get("emit_ts_ms") or 0)
                        pub_drops = int(obj.get("publisher_drop_count") or 0)

                        if last_stream_seq > 0:
                            if stream_seq > last_stream_seq + 1:
                                if self._record_gap(
                                    cur,
                                    source_id=src_id,
                                    gap_type="seq_gap",
                                    severity="error",
                                    expected_seq=last_stream_seq + 1,
                                    actual_seq=stream_seq,
                                    prev_ts_ms=last_ts_ms,
                                    curr_ts_ms=emit_ts_ms,
                                    detail=f"attested stream_seq gap: expected {last_stream_seq + 1}, got {stream_seq}",
                                    now_ms=now_ms,
                                ):
                                    res.gaps_detected += 1
                            elif stream_seq <= last_stream_seq:
                                if self._record_gap(
                                    cur,
                                    source_id=src_id,
                                    gap_type="seq_regression",
                                    severity="warn",
                                    expected_seq=last_stream_seq + 1,
                                    actual_seq=stream_seq,
                                    prev_ts_ms=last_ts_ms,
                                    curr_ts_ms=emit_ts_ms,
                                    detail=f"attested stream_seq regression/duplicate: prev {last_stream_seq}, got {stream_seq}",
                                    now_ms=now_ms,
                                ):
                                    res.gaps_detected += 1
                        if stream_seq > last_stream_seq:
                            last_stream_seq = stream_seq

                        if pub_drops > last_pub_drops:
                            if self._record_gap(
                                cur,
                                source_id=src_id,
                                gap_type="publisher_drop",
                                severity="error",
                                expected_seq=last_pub_drops,
                                actual_seq=pub_drops,
                                prev_ts_ms=last_ts_ms,
                                curr_ts_ms=emit_ts_ms,
                                detail=f"publisher_drop_count increased from {last_pub_drops} to {pub_drops}",
                                now_ms=now_ms,
                            ):
                                res.gaps_detected += 1
                            last_pub_drops = pub_drops

                        inner = obj.get("payload")
                        if not isinstance(inner, dict):
                            # Control frame (snapshot_begin / snapshot_end / heartbeat / stream_end)
                            ev_key = f"{src_id}:v2:{pub_id}:{stream_seq}"
                            cur.execute(
                                """
                                INSERT OR IGNORE INTO market_events (
                                    source_id, event_key, protocol_version, publisher_instance_id,
                                    stream_seq, phase, event_type, venue, symbol, raw_symbol,
                                    exchange_ts_ms, recv_ts_ms, seq, raw_json, ingested_ms
                                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                                """,
                                (
                                    src_id,
                                    ev_key,
                                    proto_ver,
                                    pub_id,
                                    stream_seq,
                                    phase,
                                    f"attested_{phase}",
                                    "",
                                    "",
                                    "",
                                    0,
                                    emit_ts_ms,
                                    stream_seq,
                                    text,
                                    now_ms,
                                ),
                            )
                            if cur.rowcount > 0:
                                res.events_inserted += 1
                            else:
                                res.events_deduped += 1
                            continue
                        payload = inner

                    ev_type = str(payload.get("type") or "")
                    venue = str(payload.get("venue") or "").lower()
                    symbol = str(payload.get("symbol") or "")
                    raw_symbol = str(payload.get("raw_symbol") or "")
                    seq = int(payload.get("seq") or 0)
                    recv_ts_ms = int(
                        payload.get("recv_ms")
                        or payload.get("ws_recv_ms")
                        or emit_ts_ms
                        or 0
                    )
                    exchange_ts_ms = int(payload.get("exchange_ts_ms") or 0)

                    # Validate Go Phase 4 contract invariants
                    contract_err = self._validate_market_payload(ev_type, payload, recv_ts_ms, exchange_ts_ms)
                    if contract_err is not None:
                        res.malformed_lines += 1
                        if self._record_gap(
                            cur,
                            source_id=src_id,
                            gap_type="malformed_frame",
                            severity="error",
                            venue=venue or None,
                            symbol=symbol or None,
                            expected_seq=line_no,
                            actual_seq=seq,
                            prev_ts_ms=last_ts_ms,
                            curr_ts_ms=recv_ts_ms,
                            detail=f"line {line_no}: {contract_err}",
                            now_ms=now_ms,
                        ):
                            res.gaps_detected += 1
                        continue

                    # Sequence & timestamp continuity checks on v1 / payload seq
                    if seq > 0 and proto_ver == 1:
                        if last_seq > 0 and seq > last_seq + 1:
                            if self._record_gap(
                                cur,
                                source_id=src_id,
                                gap_type="seq_gap",
                                severity="error",
                                venue=venue,
                                symbol=symbol or None,
                                expected_seq=last_seq + 1,
                                actual_seq=seq,
                                prev_ts_ms=last_ts_ms,
                                curr_ts_ms=recv_ts_ms,
                                detail=f"payload seq gap on {venue}/{symbol}: expected {last_seq + 1}, got {seq}",
                                now_ms=now_ms,
                            ):
                                res.gaps_detected += 1
                        elif last_seq > 0 and seq <= last_seq:
                            if self._record_gap(
                                cur,
                                source_id=src_id,
                                gap_type="seq_regression",
                                severity="warn",
                                venue=venue,
                                symbol=symbol or None,
                                expected_seq=last_seq + 1,
                                actual_seq=seq,
                                prev_ts_ms=last_ts_ms,
                                curr_ts_ms=recv_ts_ms,
                                detail=f"payload seq regression/duplicate on {venue}/{symbol}: prev {last_seq}, got {seq}",
                                now_ms=now_ms,
                            ):
                                res.gaps_detected += 1
                        if seq > last_seq:
                            last_seq = seq

                    if last_ts_ms > 0 and recv_ts_ms > 0:
                        if recv_ts_ms < last_ts_ms:
                            if self._record_gap(
                                cur,
                                source_id=src_id,
                                gap_type="time_regression",
                                severity="warn",
                                venue=venue,
                                symbol=symbol or None,
                                expected_seq=last_seq,
                                actual_seq=seq,
                                prev_ts_ms=last_ts_ms,
                                curr_ts_ms=recv_ts_ms,
                                detail=f"recv_ms regressed from {last_ts_ms} to {recv_ts_ms}",
                                now_ms=now_ms,
                            ):
                                res.gaps_detected += 1
                        elif (
                            stale_gap_threshold_ms > 0
                            and (recv_ts_ms - last_ts_ms) > stale_gap_threshold_ms
                        ):
                            if self._record_gap(
                                cur,
                                source_id=src_id,
                                gap_type="stale_gap",
                                severity="warn",
                                venue=venue,
                                symbol=symbol or None,
                                expected_seq=last_seq,
                                actual_seq=seq,
                                prev_ts_ms=last_ts_ms,
                                curr_ts_ms=recv_ts_ms,
                                detail=f"feed silent for {recv_ts_ms - last_ts_ms} ms (> {stale_gap_threshold_ms} ms)",
                                now_ms=now_ms,
                            ):
                                res.gaps_detected += 1
                    if recv_ts_ms > last_ts_ms:
                        last_ts_ms = recv_ts_ms

                    # Record explicit feed disconnects / symbol invalidations as gaps
                    connected_int: int | None = None
                    reason_str: str | None = None
                    if ev_type == "feed_status":
                        conn_bool = bool(payload.get("connected"))
                        connected_int = 1 if conn_bool else 0
                        reason_str = str(payload.get("reason") or "")
                        healthy_reasons = {"", "ok", "healthy", "ws_connected", "sim_ready", "recovered"}
                        if (not conn_bool) or (
                            symbol and reason_str.strip().lower() not in healthy_reasons
                        ):
                            if self._record_gap(
                                cur,
                                source_id=src_id,
                                gap_type="feed_disconnect" if not conn_bool else "symbol_invalidation",
                                severity="error",
                                venue=venue,
                                symbol=symbol or None,
                                expected_seq=seq,
                                actual_seq=seq,
                                prev_ts_ms=last_ts_ms,
                                curr_ts_ms=recv_ts_ms,
                                detail=f"feed_status connected={conn_bool} venue={venue} symbol={symbol} reason={reason_str}",
                                now_ms=now_ms,
                            ):
                                res.gaps_detected += 1

                    try:
                        mid_raw = (
                            raw_from_float(payload["mid"])
                            if payload.get("mid") is not None
                            else None
                        )
                        mark_px_raw = (
                            raw_from_float(payload["mark_px"])
                            if payload.get("mark_px") is not None
                            else None
                        )
                        rate_1h_raw = (
                            raw_from_float(payload["rate_1h_dec"])
                            if payload.get("rate_1h_dec") is not None
                            else None
                        )
                    except (ValueError, TypeError, ArithmeticError, InvalidOperation) as exc:
                        res.malformed_lines += 1
                        if self._record_gap(
                            cur,
                            source_id=src_id,
                            gap_type="malformed_frame",
                            severity="error",
                            venue=venue or None,
                            symbol=symbol or None,
                            expected_seq=line_no,
                            actual_seq=seq,
                            prev_ts_ms=last_ts_ms,
                            curr_ts_ms=recv_ts_ms,
                            detail=f"line {line_no}: numeric conversion failed ({exc})",
                            now_ms=now_ms,
                        ):
                            res.gaps_detected += 1
                        continue

                    if proto_ver >= 2 and stream_seq is not None:
                        ev_key = f"{src_id}:v2:{pub_id}:{stream_seq}"
                    elif seq > 0:
                        ev_key = f"{src_id}:v1:{ev_type}:{venue}:{symbol}:{seq}:{recv_ts_ms}"
                    else:
                        digest = hashlib.sha256(text.encode("utf-8")).hexdigest()[:24]
                        ev_key = f"{src_id}:v1:{ev_type}:{venue}:{symbol}:{recv_ts_ms}:{digest}"

                    cur.execute(
                        """
                        INSERT OR IGNORE INTO market_events (
                            source_id, event_key, protocol_version, publisher_instance_id,
                            stream_seq, phase, event_type, venue, symbol, raw_symbol,
                            contract_multiplier, tick_size, step_size, price_decimals, qty_decimals,
                            funding_interval_sec, next_funding_ms,
                            mid_raw, mark_px_raw, rate_1h_raw,
                            exchange_ts_ms, recv_ts_ms, seq, connected, reason,
                            raw_json, ingested_ms
                        ) VALUES (
                            ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                            ?, ?, ?, ?, ?,
                            ?, ?,
                            ?, ?, ?,
                            ?, ?, ?, ?, ?,
                            ?, ?
                        )
                        """,
                        (
                            src_id,
                            ev_key,
                            proto_ver,
                            pub_id,
                            stream_seq,
                            phase,
                            ev_type,
                            venue,
                            symbol,
                            raw_symbol,
                            payload.get("contract_multiplier"),
                            payload.get("tick_size"),
                            payload.get("step_size"),
                            payload.get("price_decimals"),
                            payload.get("qty_decimals"),
                            payload.get("funding_interval_sec"),
                            payload.get("next_funding_ms"),
                            mid_raw,
                            mark_px_raw,
                            rate_1h_raw,
                            exchange_ts_ms,
                            recv_ts_ms,
                            seq,
                            connected_int,
                            reason_str,
                            text,
                            now_ms,
                        ),
                    )
                    if cur.rowcount > 0:
                        res.events_inserted += 1
                    else:
                        res.events_deduped += 1

            res.end_byte_offset = byte_offset
            res.end_line_no = line_no
            cur.execute(
                """
                INSERT INTO archive_source_cursors (
                    source_id, source_kind, location, byte_offset, line_no,
                    last_seq, last_stream_seq, last_ts_ms, last_publisher_drop_count,
                    last_rowid, total_ingested, total_deduped, updated_ms
                ) VALUES (?, 'go_marketdata', ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?)
                ON CONFLICT(source_id) DO UPDATE SET
                    location = excluded.location,
                    byte_offset = MAX(archive_source_cursors.byte_offset, excluded.byte_offset),
                    line_no = MAX(archive_source_cursors.line_no, excluded.line_no),
                    last_seq = MAX(archive_source_cursors.last_seq, excluded.last_seq),
                    last_stream_seq = MAX(archive_source_cursors.last_stream_seq, excluded.last_stream_seq),
                    last_ts_ms = MAX(archive_source_cursors.last_ts_ms, excluded.last_ts_ms),
                    last_publisher_drop_count = MAX(archive_source_cursors.last_publisher_drop_count, excluded.last_publisher_drop_count),
                    total_ingested = ?,
                    total_deduped = ?,
                    updated_ms = excluded.updated_ms
                """,
                (
                    src_id,
                    str(path.resolve()),
                    byte_offset,
                    line_no,
                    last_seq,
                    last_stream_seq,
                    last_ts_ms,
                    last_pub_drops,
                    prev_ingested + res.events_inserted,
                    prev_deduped + res.events_deduped,
                    now_ms,
                    prev_ingested + res.events_inserted,
                    prev_deduped + res.events_deduped,
                ),
            )
            self.conn.commit()
            return res
        except Exception:
            self.conn.rollback()
            raise

    @staticmethod
    def _validate_market_payload(
        ev_type: str, payload: dict[str, Any], recv_ts_ms: int, exchange_ts_ms: int
    ) -> str | None:
        if ev_type not in ("arb5_book", "arb5_funding", "feed_status"):
            return f"unknown event type '{ev_type}'"
        if recv_ts_ms <= 0:
            return f"non-positive recv_ms={recv_ts_ms}"
        if exchange_ts_ms < 0:
            return f"negative exchange_ts_ms={exchange_ts_ms}"
        if ev_type == "arb5_book":
            if not str(payload.get("symbol") or "").strip():
                return "empty symbol on arb5_book"
            mid = payload.get("mid")
            if mid is not None:
                try:
                    mf = float(mid)
                except (TypeError, ValueError):
                    return f"non-numeric mid={mid}"
                if not math.isfinite(mf) or mf <= 0.0:
                    return f"invalid mid={mid}"
            best_bid: float | None = None
            best_ask: float | None = None
            for side_name in ("bids", "asks"):
                levels = payload.get(side_name)
                if levels is None:
                    continue
                if not isinstance(levels, list):
                    return f"non-list {side_name}"
                for lvl in levels:
                    if not isinstance(lvl, (list, tuple)) or len(lvl) < 2:
                        return f"malformed {side_name} level"
                    try:
                        px = float(lvl[0])
                        qty = float(lvl[1])
                    except (TypeError, ValueError):
                        return f"non-numeric {side_name} level"
                    if not math.isfinite(px) or px <= 0.0 or not math.isfinite(qty) or qty < 0.0:
                        return f"invalid {side_name} level px={px} qty={qty}"
                if levels:
                    if side_name == "bids":
                        best_bid = float(levels[0][0])
                    else:
                        best_ask = float(levels[0][0])
            if best_bid is not None and best_ask is not None and best_bid >= best_ask:
                return f"crossed book best_bid={best_bid} >= best_ask={best_ask}"
        elif ev_type == "arb5_funding":
            if not str(payload.get("symbol") or "").strip():
                return "empty symbol on arb5_funding"
            mult = payload.get("contract_multiplier")
            if mult is not None:
                try:
                    mf = float(mult)
                except (TypeError, ValueError):
                    return f"non-numeric contract_multiplier={mult}"
                if not math.isfinite(mf) or mf <= 0.0:
                    return f"invalid contract_multiplier={mult}"
            iv_sec = payload.get("funding_interval_sec")
            if iv_sec is not None:
                try:
                    iv_i = int(iv_sec)
                except (TypeError, ValueError):
                    return f"non-integer funding_interval_sec={iv_sec}"
                if iv_i <= 0:
                    return f"invalid funding_interval_sec={iv_sec}"
            mark_px = payload.get("mark_px")
            if mark_px is not None:
                try:
                    mpf = float(mark_px)
                except (TypeError, ValueError):
                    return f"non-numeric mark_px={mark_px}"
                if not math.isfinite(mpf) or mpf <= 0.0:
                    return f"invalid mark_px={mark_px}"
            rate = payload.get("rate_1h_dec")
            if rate is not None:
                try:
                    rf = float(rate)
                except (TypeError, ValueError):
                    return f"non-numeric rate_1h_dec={rate}"
                if not math.isfinite(rf):
                    return f"non-finite rate_1h_dec={rate}"
            for dec_field in ("price_decimals", "qty_decimals"):
                dv = payload.get(dec_field)
                if dv is not None:
                    try:
                        di = int(dv)
                    except (TypeError, ValueError):
                        return f"non-integer {dec_field}={dv}"
                    if di < 0 or di > 18:
                        return f"out-of-range {dec_field}={dv}"
        return None

    # ------------------------------------------------------------------
    # 2. Rust Trading-Core SQLite Archival (Read-Only, Resumable, Deduped)
    # ------------------------------------------------------------------

    def sync_rust_trading_db(
        self,
        rust_db_path: str | Path,
        *,
        source_id: str | None = None,
        lookback_ms: int = 60_000,
        full_resync: bool = False,
    ) -> RustSyncResult:
        """
        Incrementally archive all authoritative facts from a Rust `trading-core` SQLite DB
        (schema v1..v5) strictly in read-only mode (`?mode=ro`).

        Guarantees:
        - Pausing Python while Rust keeps trading, then resuming, catches up every fill,
          funding settlement, revised funding allocation, account ledger entry, strategy
          sub-ledger entry, position snapshot, and risk event with ZERO duplicates.
        - Uses incremental timestamp watermarks with a configurable lookback overlap
          (`lookback_ms`, default 60s) on subsequent syncs so large historical DBs do not
          require full-table scans, while still capturing late-arriving fills and R02
          funding reallocations.
        - Re-running against unchanged or updated Rust DB is 100% idempotent.
        """
        path = Path(rust_db_path)
        src_id = source_id or f"rust_core:{path.resolve().as_posix()}"
        now_ms = _now_ms()
        res = RustSyncResult(source_id=src_id)

        ro = _open_sqlite_ro(path)
        try:
            tables = {
                r["name"]
                for r in ro.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }
            cur = self.conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                max_ts_ms = 0
                prev_cursor = self.get_cursor(src_id)
                prev_risk_seq = int(prev_cursor["last_rowid"]) if prev_cursor else 0
                prev_ts = int(prev_cursor["last_ts_ms"]) if prev_cursor else 0
                since_ts = (
                    0
                    if (full_resync or prev_ts <= 0)
                    else max(0, prev_ts - max(0, int(lookback_ms)))
                )
                max_risk_seq = prev_risk_seq
                total_new = 0
                total_dedup = 0

                # 2a. Fills (incremental by backfill_ts_ms / settle_ts_ms)
                if "fills" in tables:
                    if since_ts > 0:
                        fills_iter = ro.execute(
                            "SELECT * FROM fills WHERE backfill_ts_ms >= ? OR settle_ts_ms >= ? ORDER BY settle_ts_ms, fill_id",
                            (since_ts, since_ts),
                        )
                    else:
                        fills_iter = ro.execute("SELECT * FROM fills ORDER BY settle_ts_ms, fill_id")
                    for row in fills_iter:
                        raw_json = row["json"]
                        parsed = json.loads(raw_json)
                        env = str(row["environment"])
                        exec_cls = classify_execution_class(env)
                        side = str(parsed.get("side") or "")
                        qty_raw = int(parsed.get("qty") or 0)
                        price_raw = int(parsed.get("price") or 0)
                        settle_ts = int(row["settle_ts_ms"])
                        backfill_ts = int(row["backfill_ts_ms"])
                        max_ts_ms = max(max_ts_ms, settle_ts, backfill_ts)
                        cur.execute(
                            """
                            INSERT OR IGNORE INTO archived_fills (
                                source_id, environment, execution_class, venue, account_id, fill_id,
                                client_order_id, exchange_order_id, pair_id, symbol, fill_source,
                                side, qty_raw, price_raw, settle_ts_ms, backfill_ts_ms,
                                raw_json, ingested_ms
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            (
                                src_id,
                                env,
                                exec_cls,
                                str(row["venue"]),
                                str(row["account_id"]),
                                str(row["fill_id"]),
                                row["client_order_id"],
                                row["exchange_order_id"],
                                row["pair_id"],
                                str(row["symbol"]),
                                str(row["fill_source"]),
                                side,
                                qty_raw,
                                price_raw,
                                settle_ts,
                                int(row["backfill_ts_ms"]),
                                raw_json,
                                now_ms,
                            ),
                        )
                        if cur.rowcount > 0:
                            res.fills_inserted += 1
                            total_new += 1
                        else:
                            # If fill was previously raw/unattributed and Rust updated pair_id/json, refresh metadata cleanly
                            cur.execute(
                                """
                                UPDATE archived_fills
                                SET client_order_id = COALESCE(?, client_order_id),
                                    exchange_order_id = COALESCE(?, exchange_order_id),
                                    pair_id = COALESCE(?, pair_id),
                                    fill_source = ?,
                                    raw_json = ?
                                WHERE environment = ? AND venue = ? AND account_id = ? AND fill_id = ?
                                  AND raw_json != ?
                                """,
                                (
                                    row["client_order_id"],
                                    row["exchange_order_id"],
                                    row["pair_id"],
                                    str(row["fill_source"]),
                                    raw_json,
                                    env,
                                    str(row["venue"]),
                                    str(row["account_id"]),
                                    str(row["fill_id"]),
                                    raw_json,
                                ),
                            )
                            res.fills_deduped += 1
                            total_dedup += 1

                # 2b. Fill attributions
                if "fill_attributions" in tables:
                    for row in ro.execute("SELECT * FROM fill_attributions"):
                        cur.execute(
                            """
                            INSERT OR REPLACE INTO archived_fill_attributions (
                                environment, venue, account_id, fill_id,
                                strategy_instance_id, pair_id, leg_id, currency
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            (
                                str(row["environment"]),
                                str(row["venue"]),
                                str(row["account_id"]),
                                str(row["fill_id"]),
                                str(row["strategy_instance_id"]),
                                str(row["pair_id"]),
                                str(row["leg_id"]),
                                str(row["currency"]),
                            ),
                        )

                # 2c. Funding settlements
                if "funding_settlements" in tables:
                    for row in ro.execute("SELECT * FROM funding_settlements"):
                        raw_json = row["json"]
                        parsed = json.loads(raw_json)
                        env = str(row["environment"])
                        exec_cls = classify_execution_class(env)
                        settle_ts = int(parsed.get("settle_ts_ms") or 0)
                        max_ts_ms = max(max_ts_ms, settle_ts)
                        cur.execute(
                            """
                            INSERT OR IGNORE INTO archived_funding_settlements (
                                source_id, environment, execution_class, venue, account_id,
                                settlement_id, pair_id, symbol, amount_raw, settle_ts_ms,
                                raw_json, ingested_ms
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            (
                                src_id,
                                env,
                                exec_cls,
                                str(row["venue"]),
                                str(row["account_id"]),
                                str(row["settlement_id"]),
                                parsed.get("pair_id"),
                                str(parsed.get("symbol") or ""),
                                int(parsed.get("amount_usd") or 0),
                                settle_ts,
                                raw_json,
                                now_ms,
                            ),
                        )
                        if cur.rowcount > 0:
                            res.funding_settlements_inserted += 1
                            total_new += 1
                        else:
                            total_dedup += 1

                # 2d. Funding allocations (idempotent upsert supporting R02 late-fill revisions!)
                touched_funding_keys: set[tuple[str, str, str, str]] = set()
                if "funding_allocations" in tables:
                    if since_ts > 0:
                        alloc_iter = ro.execute(
                            "SELECT * FROM funding_allocations WHERE allocated_ms >= ? OR settle_ts_ms >= ?",
                            (since_ts, since_ts),
                        )
                    else:
                        alloc_iter = ro.execute("SELECT * FROM funding_allocations")
                    for row in alloc_iter:
                        raw_json = row["json"]
                        parsed = json.loads(raw_json)
                        env = str(row["environment"])
                        exec_cls = classify_execution_class(env)
                        rev = int(parsed.get("revision") or 1)
                        settle_ts = int(row["settle_ts_ms"])
                        alloc_ms = int(row["allocated_ms"])
                        max_ts_ms = max(max_ts_ms, settle_ts, alloc_ms)
                        touched_funding_keys.add(
                            (
                                env,
                                str(row["venue"]),
                                str(row["account_id"]),
                                str(row["settlement_id"]),
                            )
                        )
                        cur.execute(
                            """
                            INSERT INTO archived_funding_allocations (
                                source_id, environment, execution_class, venue, account_id,
                                settlement_id, symbol, currency, settle_ts_ms,
                                raw_amount_raw, unattributed_amount_raw, rule_version,
                                settlement_mode, revision, raw_voucher_json, raw_json,
                                allocated_ms, ingested_ms
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            ON CONFLICT(environment, venue, account_id, settlement_id) DO UPDATE SET
                                unattributed_amount_raw = excluded.unattributed_amount_raw,
                                rule_version = excluded.rule_version,
                                revision = excluded.revision,
                                raw_voucher_json = excluded.raw_voucher_json,
                                raw_json = excluded.raw_json,
                                allocated_ms = excluded.allocated_ms,
                                ingested_ms = excluded.ingested_ms
                            WHERE excluded.revision >= archived_funding_allocations.revision
                            """,
                            (
                                src_id,
                                env,
                                exec_cls,
                                str(row["venue"]),
                                str(row["account_id"]),
                                str(row["settlement_id"]),
                                str(row["symbol"]),
                                str(row["currency"]),
                                settle_ts,
                                int(row["raw_amount_raw"]),
                                int(row["unattributed_amount_raw"]),
                                str(row["rule_version"]),
                                str(row["settlement_mode"]),
                                rev,
                                str(row["raw_voucher_json"]),
                                raw_json,
                                int(row["allocated_ms"]),
                                now_ms,
                            ),
                        )
                        res.funding_allocations_upserted += 1

                # 2e. Account cashflows (incremental by ts_ms)
                if "account_cashflows" in tables:
                    if since_ts > 0:
                        cf_iter = ro.execute(
                            "SELECT * FROM account_cashflows WHERE ts_ms >= ?",
                            (since_ts,),
                        )
                    else:
                        cf_iter = ro.execute("SELECT * FROM account_cashflows")
                    for row in cf_iter:
                        env = str(row["environment"])
                        exec_cls = classify_execution_class(env)
                        ts_ms = int(row["ts_ms"])
                        max_ts_ms = max(max_ts_ms, ts_ms)
                        cur.execute(
                            """
                            INSERT OR IGNORE INTO archived_account_cashflows (
                                source_id, environment, execution_class, venue, account_id,
                                event_id, kind, currency, amount_raw, ts_ms,
                                raw_voucher_json, raw_json, ingested_ms
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            (
                                src_id,
                                env,
                                exec_cls,
                                str(row["venue"]),
                                str(row["account_id"]),
                                str(row["event_id"]),
                                str(row["kind"]),
                                str(row["currency"]),
                                int(row["amount_raw"]),
                                ts_ms,
                                row["raw_voucher_json"],
                                str(row["json"]),
                                now_ms,
                            ),
                        )
                        if cur.rowcount > 0:
                            res.cashflows_inserted += 1
                            total_new += 1
                        else:
                            total_dedup += 1

                # 2f. Account general ledger entries (incremental by posted_ms / event_ts_ms)
                if "account_ledger_entries" in tables:
                    if since_ts > 0:
                        ale_iter = ro.execute(
                            "SELECT * FROM account_ledger_entries WHERE posted_ms >= ? OR event_ts_ms >= ?",
                            (since_ts, since_ts),
                        )
                    else:
                        ale_iter = ro.execute("SELECT * FROM account_ledger_entries")
                    for row in ale_iter:
                        env = str(row["environment"])
                        exec_cls = classify_execution_class(env)
                        ts_ms = int(row["event_ts_ms"])
                        posted_ms = int(row["posted_ms"])
                        max_ts_ms = max(max_ts_ms, ts_ms, posted_ms)
                        cur.execute(
                            """
                            INSERT OR IGNORE INTO archived_account_ledger_entries (
                                source_id, environment, execution_class, venue, account_id,
                                entry_id, event_type, source_event_id, currency, amount_raw,
                                symbol, event_ts_ms, posted_ms, raw_voucher_json, raw_json, ingested_ms
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            (
                                src_id,
                                env,
                                exec_cls,
                                str(row["venue"]),
                                str(row["account_id"]),
                                str(row["entry_id"]),
                                str(row["event_type"]),
                                str(row["source_event_id"]),
                                str(row["currency"]),
                                int(row["amount_raw"]),
                                row["symbol"],
                                ts_ms,
                                int(row["posted_ms"]),
                                row["raw_voucher_json"],
                                str(row["json"]),
                                now_ms,
                            ),
                        )
                        if cur.rowcount > 0:
                            res.account_ledger_inserted += 1
                            total_new += 1
                        else:
                            total_dedup += 1

                # 2g. Strategy sub-ledger entries (supports R02 revisions, including 100% unattributed!)
                if "strategy_subledger_entries" in tables:
                    # Pre-seed funding_sources_present with every touched funding_allocation key
                    # (default empty set) so an R02 reallocation that drops all attributed strategy
                    # rows to 0 (100% unattributed) still deletes stale archived sub-ledger rows.
                    funding_sources_present: dict[tuple[str, str, str, str], set[str]] = {
                        fk: set() for fk in touched_funding_keys
                    }
                    if since_ts > 0:
                        rust_sub_rows = list(
                            ro.execute(
                                "SELECT * FROM strategy_subledger_entries WHERE event_ts_ms >= ?",
                                (since_ts,),
                            ).fetchall()
                        )
                        seen_sub_keys = {
                            (
                                str(r["environment"]),
                                str(r["venue"]),
                                str(r["account_id"]),
                                str(r["entry_id"]),
                            )
                            for r in rust_sub_rows
                        }
                        # Also pull any subledger rows belonging to recently reallocated funding settlements
                        for env_k, ven_k, acct_k, settle_k in touched_funding_keys:
                            for r in ro.execute(
                                """
                                SELECT * FROM strategy_subledger_entries
                                WHERE environment = ? AND venue = ? AND account_id = ?
                                  AND source_event_type = 'funding_settlement'
                                  AND source_event_id = ?
                                """,
                                (env_k, ven_k, acct_k, settle_k),
                            ).fetchall():
                                sk = (
                                    str(r["environment"]),
                                    str(r["venue"]),
                                    str(r["account_id"]),
                                    str(r["entry_id"]),
                                )
                                if sk not in seen_sub_keys:
                                    seen_sub_keys.add(sk)
                                    rust_sub_rows.append(r)
                    else:
                        rust_sub_rows = ro.execute("SELECT * FROM strategy_subledger_entries").fetchall()

                    for row in rust_sub_rows:
                        if str(row["source_event_type"]) == "funding_settlement":
                            k = (
                                str(row["environment"]),
                                str(row["venue"]),
                                str(row["account_id"]),
                                str(row["source_event_id"]),
                            )
                            funding_sources_present.setdefault(k, set()).add(str(row["entry_id"]))
                    for (env, ven, acct, src_ev_id), live_ids in funding_sources_present.items():
                        existing_ids = {
                            r[0]
                            for r in cur.execute(
                                """
                                SELECT entry_id FROM archived_strategy_subledger_entries
                                WHERE environment = ? AND venue = ? AND account_id = ?
                                  AND source_event_type = 'funding_settlement'
                                  AND source_event_id = ?
                                """,
                                (env, ven, acct, src_ev_id),
                            ).fetchall()
                        }
                        for stale_id in existing_ids - live_ids:
                            cur.execute(
                                """
                                DELETE FROM archived_strategy_subledger_entries
                                WHERE environment = ? AND venue = ? AND account_id = ? AND entry_id = ?
                                """,
                                (env, ven, acct, stale_id),
                            )

                    for row in rust_sub_rows:
                        env = str(row["environment"])
                        exec_cls = classify_execution_class(env)
                        ts_ms = int(row["event_ts_ms"])
                        max_ts_ms = max(max_ts_ms, ts_ms)
                        cur.execute(
                            """
                            INSERT INTO archived_strategy_subledger_entries (
                                source_id, environment, execution_class, venue, account_id,
                                entry_id, source_event_type, source_event_id,
                                strategy_instance_id, pair_id, leg_id, symbol, currency,
                                amount_raw, event_ts_ms, rule_version, basis_json, raw_json, ingested_ms
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            ON CONFLICT(environment, venue, account_id, entry_id) DO UPDATE SET
                                amount_raw = excluded.amount_raw,
                                rule_version = excluded.rule_version,
                                basis_json = excluded.basis_json,
                                raw_json = excluded.raw_json,
                                ingested_ms = excluded.ingested_ms
                            """,
                            (
                                src_id,
                                env,
                                exec_cls,
                                str(row["venue"]),
                                str(row["account_id"]),
                                str(row["entry_id"]),
                                str(row["source_event_type"]),
                                str(row["source_event_id"]),
                                str(row["strategy_instance_id"]),
                                str(row["pair_id"]),
                                str(row["leg_id"]),
                                str(row["symbol"]),
                                str(row["currency"]),
                                int(row["amount_raw"]),
                                ts_ms,
                                str(row["rule_version"]),
                                str(row["basis_json"]),
                                str(row["json"]),
                                now_ms,
                            ),
                        )
                        res.subledger_upserted += 1

                # 2h. Positions
                if "positions" in tables:
                    for row in ro.execute("SELECT * FROM positions"):
                        env = str(row["long_environment"] or row["short_environment"] or "default")
                        exec_cls = classify_execution_class(env)
                        upd = int(row["updated_ms"])
                        max_ts_ms = max(max_ts_ms, upd)
                        cur.execute(
                            """
                            INSERT OR REPLACE INTO archived_positions (
                                source_id, pair_id, strategy_instance_id, run_id,
                                long_leg_id, short_leg_id,
                                long_environment, long_account_id,
                                short_environment, short_account_id,
                                execution_class, raw_json, updated_ms, ingested_ms
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            (
                                src_id,
                                str(row["pair_id"]),
                                str(row["strategy_instance_id"]),
                                str(row["run_id"]),
                                str(row["long_leg_id"]),
                                str(row["short_leg_id"]),
                                str(row["long_environment"]),
                                str(row["long_account_id"]),
                                str(row["short_environment"]),
                                str(row["short_account_id"]),
                                exec_cls,
                                str(row["json"]),
                                upd,
                                now_ms,
                            ),
                        )
                        res.positions_upserted += 1

                # 2i. Risk events (incremental by autoincrement seq)
                if "risk_events" in tables:
                    for row in ro.execute(
                        "SELECT seq, event_type, detail, ts_ms FROM risk_events WHERE seq > ? ORDER BY seq",
                        (prev_risk_seq,),
                    ):
                        rseq = int(row["seq"])
                        ts_ms = int(row["ts_ms"])
                        max_risk_seq = max(max_risk_seq, rseq)
                        max_ts_ms = max(max_ts_ms, ts_ms)
                        cur.execute(
                            """
                            INSERT OR IGNORE INTO archived_risk_events (
                                source_id, source_seq, event_type, detail, ts_ms, ingested_ms
                            ) VALUES (?, ?, ?, ?, ?, ?)
                            """,
                            (
                                src_id,
                                rseq,
                                str(row["event_type"]),
                                str(row["detail"]),
                                ts_ms,
                                now_ms,
                            ),
                        )
                        if cur.rowcount > 0:
                            res.risk_events_inserted += 1
                            total_new += 1

                # 2j. Unattributed records
                if "unattributed_records" in tables:
                    for row in ro.execute("SELECT * FROM unattributed_records"):
                        env = str(row["environment"])
                        exec_cls = classify_execution_class(env)
                        cur.execute(
                            """
                            INSERT OR REPLACE INTO archived_unattributed_records (
                                source_id, record_type, environment, execution_class,
                                venue, account_id, record_key, reason, raw_json,
                                status, created_ms, ingested_ms
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            (
                                src_id,
                                str(row["record_type"]),
                                env,
                                exec_cls,
                                str(row["venue"]),
                                str(row["account_id"]),
                                str(row["record_key"]),
                                str(row["reason"]),
                                str(row["raw_json"]),
                                str(row["status"]),
                                int(row["created_ms"]),
                                now_ms,
                            ),
                        )
                        res.unattributed_upserted += 1

                prev_ing = int(prev_cursor["total_ingested"]) if prev_cursor else 0
                prev_dup = int(prev_cursor["total_deduped"]) if prev_cursor else 0
                prev_ts = int(prev_cursor["last_ts_ms"]) if prev_cursor else 0
                cur.execute(
                    """
                    INSERT INTO archive_source_cursors (
                        source_id, source_kind, location, byte_offset, line_no,
                        last_seq, last_stream_seq, last_ts_ms, last_publisher_drop_count,
                        last_rowid, total_ingested, total_deduped, updated_ms
                    ) VALUES (?, 'rust_trading_core', ?, 0, 0, 0, 0, ?, 0, ?, ?, ?, ?)
                    ON CONFLICT(source_id) DO UPDATE SET
                        location = excluded.location,
                        last_ts_ms = MAX(archive_source_cursors.last_ts_ms, excluded.last_ts_ms),
                        last_rowid = MAX(archive_source_cursors.last_rowid, excluded.last_rowid),
                        total_ingested = ?,
                        total_deduped = ?,
                        updated_ms = excluded.updated_ms
                    """,
                    (
                        src_id,
                        str(path.resolve()),
                        max(prev_ts, max_ts_ms),
                        max_risk_seq,
                        prev_ing + total_new,
                        prev_dup + total_dedup,
                        now_ms,
                        prev_ing + total_new,
                        prev_dup + total_dedup,
                    ),
                )
                self.conn.commit()
                return res
            except Exception:
                self.conn.rollback()
                raise
        finally:
            ro.close()

    # ------------------------------------------------------------------
    # 3. Gap Report & Chronological Time-Range Replay
    # ------------------------------------------------------------------

    def build_gap_report(self, *, source_id: str | None = None) -> list[SourceGapSummary]:
        """Build per-source cursor + detected data gap summary report."""
        params: tuple[Any, ...] = ()
        where = ""
        if source_id is not None:
            where = "WHERE source_id = ?"
            params = (source_id,)
        cursors = self.conn.execute(
            f"SELECT * FROM archive_source_cursors {where} ORDER BY source_id",
            params,
        ).fetchall()
        summaries: list[SourceGapSummary] = []
        for c in cursors:
            sid = str(c["source_id"])
            gap_rows = self.conn.execute(
                "SELECT * FROM archive_gaps WHERE source_id = ? ORDER BY id",
                (sid,),
            ).fetchall()
            gaps = [
                GapRecord(
                    source_id=sid,
                    gap_type=str(g["gap_type"]),
                    severity=str(g["severity"]),
                    venue=g["venue"],
                    symbol=g["symbol"],
                    expected_seq=g["expected_seq"],
                    actual_seq=g["actual_seq"],
                    prev_ts_ms=g["prev_ts_ms"],
                    curr_ts_ms=g["curr_ts_ms"],
                    detail=str(g["detail"]),
                    detected_ms=int(g["detected_ms"]),
                )
                for g in gap_rows
            ]
            summaries.append(
                SourceGapSummary(
                    source_id=sid,
                    source_kind=str(c["source_kind"]),
                    location=str(c["location"]),
                    byte_offset=int(c["byte_offset"]),
                    line_no=int(c["line_no"]),
                    last_seq=int(c["last_seq"]),
                    last_ts_ms=int(c["last_ts_ms"]),
                    total_ingested=int(c["total_ingested"]),
                    total_deduped=int(c["total_deduped"]),
                    gap_count=len(gaps),
                    gaps=gaps,
                )
            )
        return summaries

    def replay_window(
        self,
        start_ms: int,
        end_ms: int,
        *,
        domains: tuple[str, ...] = ("market", "fill", "funding_settlement", "risk"),
        venue: str | None = None,
        symbol: str | None = None,
        environment: str | None = None,
        execution_class: str | None = None,
        source_id: str | None = None,
    ) -> list[ReplayEvent]:
        """
        Deterministically replay archived Go market events and Rust trading facts
        within `[start_ms, end_ms]` in strict chronological order.
        """
        events: list[ReplayEvent] = []

        if "market" in domains:
            q = [
                "SELECT * FROM market_events WHERE recv_ts_ms >= ? AND recv_ts_ms <= ?"
            ]
            p: list[Any] = [start_ms, end_ms]
            if venue is not None:
                q.append("AND venue = ?")
                p.append(venue.lower())
            if symbol is not None:
                q.append("AND symbol = ?")
                p.append(symbol)
            if source_id is not None:
                q.append("AND source_id = ?")
                p.append(source_id)
            q.append("ORDER BY recv_ts_ms, id")
            for r in self.conn.execute(" ".join(q), p):
                events.append(
                    ReplayEvent(
                        ts_ms=int(r["recv_ts_ms"]),
                        domain="market",
                        event_type=str(r["event_type"]),
                        source_id=str(r["source_id"]),
                        environment="",
                        execution_class="",
                        venue=str(r["venue"]),
                        account_id="",
                        symbol=str(r["symbol"]),
                        payload=json.loads(r["raw_json"]),
                    )
                )

        if "fill" in domains:
            q = [
                "SELECT * FROM archived_fills WHERE settle_ts_ms >= ? AND settle_ts_ms <= ?"
            ]
            p = [start_ms, end_ms]
            if venue is not None:
                q.append("AND venue = ?")
                p.append(venue.lower())
            if symbol is not None:
                q.append("AND symbol = ?")
                p.append(symbol)
            if environment is not None:
                q.append("AND environment = ?")
                p.append(environment)
            if execution_class is not None:
                q.append("AND execution_class = ?")
                p.append(execution_class)
            if source_id is not None:
                q.append("AND source_id = ?")
                p.append(source_id)
            q.append("ORDER BY settle_ts_ms, fill_id")
            for r in self.conn.execute(" ".join(q), p):
                events.append(
                    ReplayEvent(
                        ts_ms=int(r["settle_ts_ms"]),
                        domain="fill",
                        event_type="trade_fill",
                        source_id=str(r["source_id"]),
                        environment=str(r["environment"]),
                        execution_class=str(r["execution_class"]),
                        venue=str(r["venue"]),
                        account_id=str(r["account_id"]),
                        symbol=str(r["symbol"]),
                        payload=json.loads(r["raw_json"]),
                    )
                )

        if "funding_settlement" in domains:
            q = [
                "SELECT * FROM archived_funding_settlements WHERE settle_ts_ms >= ? AND settle_ts_ms <= ?"
            ]
            p = [start_ms, end_ms]
            if venue is not None:
                q.append("AND venue = ?")
                p.append(venue.lower())
            if symbol is not None:
                q.append("AND symbol = ?")
                p.append(symbol)
            if environment is not None:
                q.append("AND environment = ?")
                p.append(environment)
            if execution_class is not None:
                q.append("AND execution_class = ?")
                p.append(execution_class)
            if source_id is not None:
                q.append("AND source_id = ?")
                p.append(source_id)
            q.append("ORDER BY settle_ts_ms, settlement_id")
            for r in self.conn.execute(" ".join(q), p):
                events.append(
                    ReplayEvent(
                        ts_ms=int(r["settle_ts_ms"]),
                        domain="funding_settlement",
                        event_type="funding_settlement",
                        source_id=str(r["source_id"]),
                        environment=str(r["environment"]),
                        execution_class=str(r["execution_class"]),
                        venue=str(r["venue"]),
                        account_id=str(r["account_id"]),
                        symbol=str(r["symbol"]),
                        payload=json.loads(r["raw_json"]),
                    )
                )

        if "risk" in domains:
            q = ["SELECT * FROM archived_risk_events WHERE ts_ms >= ? AND ts_ms <= ?"]
            p = [start_ms, end_ms]
            if source_id is not None:
                q.append("AND source_id = ?")
                p.append(source_id)
            q.append("ORDER BY ts_ms, source_seq")
            for r in self.conn.execute(" ".join(q), p):
                events.append(
                    ReplayEvent(
                        ts_ms=int(r["ts_ms"]),
                        domain="risk",
                        event_type=str(r["event_type"]),
                        source_id=str(r["source_id"]),
                        environment="",
                        execution_class="",
                        venue="",
                        account_id="",
                        symbol="",
                        payload={"seq": int(r["source_seq"]), "detail": str(r["detail"])},
                    )
                )

        # Deterministic chronological ordering with stable tie-break across domains
        domain_rank = {"market": 0, "fill": 1, "funding_settlement": 2, "risk": 3}
        events.sort(key=lambda e: (e.ts_ms, domain_rank.get(e.domain, 9), e.venue, e.symbol, e.event_type))
        return events

    def iter_replay_window(self, start_ms: int, end_ms: int, **kwargs: Any) -> Iterator[ReplayEvent]:
        yield from self.replay_window(start_ms, end_ms, **kwargs)

    def gap_report_dict(self, *, source_id: str | None = None) -> list[dict[str, Any]]:
        return [asdict(s) for s in self.build_gap_report(source_id=source_id)]
