CREATE TABLE orders (
    client_order_id TEXT PRIMARY KEY,
    exchange_order_id TEXT NOT NULL,
    venue TEXT NOT NULL,
    symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    order_type TEXT NOT NULL,
    price REAL NOT NULL,
    qty REAL NOT NULL,
    status TEXT NOT NULL,
    filled_qty REAL NOT NULL,
    avg_fill_px REAL NOT NULL,
    fee_usd REAL NOT NULL,
    fee_status TEXT NOT NULL DEFAULT 'missing',
    reason TEXT,
    ts_ms INTEGER NOT NULL
);
CREATE TABLE tracked_orders (
    client_order_id TEXT PRIMARY KEY,
    pair_id TEXT NOT NULL,
    venue TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    updated_ms INTEGER NOT NULL
);
CREATE TABLE positions (
    pair_id TEXT PRIMARY KEY,
    pair_key TEXT NOT NULL,
    symbol TEXT NOT NULL,
    long_venue TEXT NOT NULL,
    short_venue TEXT NOT NULL,
    state TEXT NOT NULL,
    long_qty REAL NOT NULL,
    short_qty REAL NOT NULL,
    long_entry_px REAL NOT NULL,
    short_entry_px REAL NOT NULL,
    accrued_funding_usd REAL NOT NULL,
    realized_fees_usd REAL NOT NULL,
    payload_json TEXT NOT NULL,
    updated_ms INTEGER NOT NULL
);
CREATE TABLE funding_settlements (
    settlement_id TEXT PRIMARY KEY,
    pair_id TEXT NOT NULL,
    venue TEXT NOT NULL,
    symbol TEXT NOT NULL,
    amount_usd REAL NOT NULL,
    ts_ms INTEGER NOT NULL,
    recorded_ms INTEGER
);
CREATE TABLE execution_fills (
    venue TEXT NOT NULL,
    fill_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    order_id TEXT NOT NULL,
    side TEXT NOT NULL,
    qty REAL NOT NULL,
    price REAL NOT NULL,
    fee_usd REAL,
    fee_status TEXT NOT NULL,
    executed_ts_ms INTEGER NOT NULL,
    backfilled_ts_ms INTEGER NOT NULL,
    PRIMARY KEY (venue, fill_id)
);
CREATE TABLE engine_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE risk_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts_ms INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    detail TEXT NOT NULL
);
