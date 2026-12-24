"""The pipeline people write first: apply each event as it arrives."""

from __future__ import annotations

import sqlite3

from .events import ChangeEvent


class NaiveApplier:
    """Insert on 'c', update on 'u', delete on 'd', in arrival order. No dedup, no LSN check.

    Correct only if every event arrives exactly once and in commit order,
    which no real streaming system promises.
    """

    def __init__(self, conn: sqlite3.Connection):
        self.conn = conn

    def apply(self, batch: list[ChangeEvent]) -> None:
        c = self.conn
        c.execute("BEGIN")
        for e in batch:
            if e.op == "c":
                c.execute(
                    "INSERT OR REPLACE INTO customers (id, name, email, tier, _lsn, _deleted) VALUES (?, ?, ?, ?, ?, 0)",
                    (e.key, e.after["name"], e.after["email"], e.after["tier"], e.lsn),
                )
            elif e.op == "u":
                c.execute(
                    "UPDATE customers SET name = ?, email = ?, tier = ?, _lsn = ? WHERE id = ?",
                    (e.after["name"], e.after["email"], e.after["tier"], e.lsn, e.key),
                )
            else:
                c.execute("DELETE FROM customers WHERE id = ?", (e.key,))
        c.execute("COMMIT")
