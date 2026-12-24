"""SQLite schema: a raw landing table, the target table and a checkpoint."""

from __future__ import annotations

import sqlite3

SCHEMA = """
CREATE TABLE IF NOT EXISTS raw_events (
    seq       INTEGER PRIMARY KEY AUTOINCREMENT,  -- arrival order, like a stream offset
    event_id  TEXT NOT NULL UNIQUE,               -- dedup at landing: a redelivered copy is ignored
    op        TEXT NOT NULL CHECK (op IN ('c', 'u', 'd')),
    key       INTEGER NOT NULL,
    lsn       INTEGER NOT NULL,
    payload   TEXT                                 -- JSON row image, NULL for deletes
);

CREATE TABLE IF NOT EXISTS customers (
    id        INTEGER PRIMARY KEY,
    name      TEXT,
    email     TEXT,
    tier      TEXT,
    _lsn      INTEGER NOT NULL,                    -- LSN of the change this row reflects
    _deleted  INTEGER NOT NULL DEFAULT 0           -- 1 = tombstone: deleted, kept so older events lose
);

CREATE VIEW IF NOT EXISTS customers_current AS
    SELECT id, name, email, tier FROM customers WHERE _deleted = 0;

CREATE TABLE IF NOT EXISTS checkpoints (
    pipeline  TEXT PRIMARY KEY,
    last_seq  INTEGER NOT NULL
);
"""


def connect(path: str = ":memory:") -> sqlite3.Connection:
    """Open a connection in autocommit mode; the pipeline opens its own transactions."""
    conn = sqlite3.connect(path, isolation_level=None)
    conn.executescript(SCHEMA)
    return conn


def current_rows(conn: sqlite3.Connection) -> dict[int, dict]:
    rows = conn.execute("SELECT id, name, email, tier FROM customers_current ORDER BY id").fetchall()
    return {r[0]: {"name": r[1], "email": r[2], "tier": r[3]} for r in rows}
