"""The idempotent CDC merge: land raw events, then merge the latest change per key.

Three rules make the result correct no matter how messy delivery is:

1. Dedup on landing. `raw_events.event_id` is UNIQUE, so a redelivered copy is
   ignored (INSERT OR IGNORE).
2. Latest change per key wins, by source LSN, not by arrival. Within a batch,
   ROW_NUMBER() keeps one row per key; against the target, the upsert only
   overwrites when the incoming LSN is newer (`WHERE excluded._lsn > _lsn`).
3. Deletes leave a tombstone. The row stays with `_deleted = 1` and its LSN,
   so an older update that arrives late cannot bring the row back.

The merge and the checkpoint move in one transaction, so a crash mid-batch
leaves nothing half-applied and the batch is simply processed again.
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass

from .events import ChangeEvent


class SimulatedCrash(RuntimeError):
    """Raised on purpose to show that a failed batch leaves no trace."""


@dataclass(frozen=True)
class LandStats:
    received: int
    landed: int
    duplicates: int


@dataclass(frozen=True)
class MergeStats:
    new_events: int  # raw rows since the last checkpoint
    collapsed: int  # older changes to the same key inside this batch, skipped
    applied: int  # rows written to the target
    stale: int  # latest-in-batch changes still older than the target row, skipped
    checkpoint: int  # last raw seq processed


MERGE_SQL = """
INSERT INTO customers (id, name, email, tier, _lsn, _deleted)
SELECT key,
       json_extract(payload, '$.name'),
       json_extract(payload, '$.email'),
       json_extract(payload, '$.tier'),
       lsn,
       CASE WHEN op = 'd' THEN 1 ELSE 0 END
FROM (
    SELECT key, op, lsn, payload,
           ROW_NUMBER() OVER (PARTITION BY key ORDER BY lsn DESC, seq DESC) AS rn
    FROM raw_events
    WHERE seq > :from_seq AND seq <= :to_seq
)
WHERE rn = 1
ON CONFLICT (id) DO UPDATE SET
    name = excluded.name,
    email = excluded.email,
    tier = excluded.tier,
    _lsn = excluded._lsn,
    _deleted = excluded._deleted
WHERE excluded._lsn > customers._lsn
"""

# Ablation: same merge without the LSN guard (last batch wins, whatever its age).
MERGE_SQL_NO_GUARD = MERGE_SQL.replace("WHERE excluded._lsn > customers._lsn", "WHERE true")


class CdcPipeline:
    """Land micro-batches into raw_events, then merge new raw rows into customers."""

    def __init__(
        self, conn: sqlite3.Connection, name: str = "customers_cdc", lsn_guard: bool = True, tombstones: bool = True
    ):
        self.conn = conn
        self.name = name
        self.lsn_guard = lsn_guard
        self.tombstones = tombstones
        conn.execute("INSERT OR IGNORE INTO checkpoints (pipeline, last_seq) VALUES (?, 0)", (name,))

    # -- landing -----------------------------------------------------------
    def land(self, batch: list[ChangeEvent]) -> LandStats:
        before = self.conn.total_changes
        self.conn.execute("BEGIN")
        try:
            self.conn.executemany(
                "INSERT OR IGNORE INTO raw_events (event_id, op, key, lsn, payload) VALUES (?, ?, ?, ?, json(?))",
                [(e.event_id, e.op, e.key, e.lsn, None if e.after is None else _json(e.after)) for e in batch],
            )
            self.conn.execute("COMMIT")
        except BaseException:
            self.conn.execute("ROLLBACK")
            raise
        landed = self.conn.total_changes - before
        return LandStats(len(batch), landed, len(batch) - landed)

    # -- merging -----------------------------------------------------------
    @property
    def checkpoint(self) -> int:
        return self.conn.execute("SELECT last_seq FROM checkpoints WHERE pipeline = ?", (self.name,)).fetchone()[0]

    def merge(self, crash_before_commit: bool = False) -> MergeStats:
        """Merge every raw row after the checkpoint. Safe to call again at any time."""
        c = self.conn
        from_seq = self.checkpoint
        to_seq = c.execute("SELECT COALESCE(MAX(seq), 0) FROM raw_events").fetchone()[0]
        if to_seq <= from_seq:
            return MergeStats(0, 0, 0, 0, from_seq)
        params = {"from_seq": from_seq, "to_seq": to_seq}
        new_events, keys = c.execute(
            "SELECT COUNT(*), COUNT(DISTINCT key) FROM raw_events WHERE seq > :from_seq AND seq <= :to_seq", params
        ).fetchone()
        c.execute("BEGIN")
        try:
            before = c.total_changes
            c.execute(MERGE_SQL if self.lsn_guard else MERGE_SQL_NO_GUARD, params)
            applied = c.total_changes - before
            if not self.tombstones:
                c.execute("DELETE FROM customers WHERE _deleted = 1")
            c.execute("UPDATE checkpoints SET last_seq = ? WHERE pipeline = ?", (to_seq, self.name))
            if crash_before_commit:
                raise SimulatedCrash("worker died before commit")
            c.execute("COMMIT")
        except BaseException:
            c.execute("ROLLBACK")
            raise
        return MergeStats(new_events, new_events - keys, applied, keys - applied, to_seq)

    def run_batch(self, batch: list[ChangeEvent]) -> tuple[LandStats, MergeStats]:
        return self.land(batch), self.merge()

    # -- housekeeping ------------------------------------------------------
    def purge_tombstones(self, below_lsn: int) -> int:
        """Physically remove tombstones older than below_lsn.

        Only safe once no event older than below_lsn can still arrive. Purge
        too early and a late update brings a deleted row back.
        """
        before = self.conn.total_changes
        self.conn.execute("DELETE FROM customers WHERE _deleted = 1 AND _lsn < ?", (below_lsn,))
        return self.conn.total_changes - before


def safe_purge_lsn(conn: sqlite3.Connection, max_lateness: int) -> int:
    """Highest LSN below which tombstones can go, given how late (in LSNs) an event may arrive."""
    high = conn.execute("SELECT COALESCE(MAX(lsn), 0) FROM raw_events").fetchone()[0]
    return max(0, high - max_lateness)


def _json(d: dict) -> str:
    import json

    return json.dumps(d, sort_keys=True)
