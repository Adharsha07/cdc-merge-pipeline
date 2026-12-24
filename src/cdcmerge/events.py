"""The change event: one row-level change read from a source database's log.

Shaped like a Debezium / Kafka Connect record: an operation code, the primary
key, the log position (LSN) where the change committed, and the full row
image after the change. Deletes carry no row image.
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass

OPS = ("c", "u", "d")  # create (insert), update, delete
COLUMNS = ("name", "email", "tier")


@dataclass(frozen=True)
class ChangeEvent:
    event_id: str  # unique per change; a redelivered copy keeps the same id
    op: str
    key: int
    lsn: int  # log sequence number: the source's commit order, strictly increasing
    after: dict | None  # row values after the change, None for deletes

    def __post_init__(self) -> None:
        if self.op not in OPS:
            raise ValueError(f"unknown op {self.op!r}")
        if self.op == "d" and self.after is not None:
            raise ValueError("delete events carry no row image")
        if self.op != "d":
            if self.after is None or set(self.after) != set(COLUMNS):
                raise ValueError(f"{self.op} event needs columns {COLUMNS}")
        if self.lsn < 0:
            raise ValueError("lsn must be non-negative")

    def to_json(self) -> str:
        return json.dumps(asdict(self), sort_keys=True)

    @classmethod
    def from_json(cls, text: str) -> ChangeEvent:
        d = json.loads(text)
        return cls(d["event_id"], d["op"], int(d["key"]), int(d["lsn"]), d["after"])
