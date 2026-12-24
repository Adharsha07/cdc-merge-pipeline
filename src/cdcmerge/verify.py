"""Compare the target table with the source of truth."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field


@dataclass
class Diff:
    matching: int
    missing: list[int] = field(default_factory=list)  # in source, not in target
    resurrected: list[int] = field(default_factory=list)  # deleted in source, still in target
    stale: list[int] = field(default_factory=list)  # in both, but target has old values

    @property
    def errors(self) -> int:
        return len(self.missing) + len(self.resurrected) + len(self.stale)

    @property
    def ok(self) -> bool:
        return self.errors == 0


def compare(target: dict[int, dict], truth: dict[int, dict]) -> Diff:
    d = Diff(matching=0)
    for k, row in truth.items():
        if k not in target:
            d.missing.append(k)
        elif target[k] != row:
            d.stale.append(k)
        else:
            d.matching += 1
    d.resurrected = sorted(k for k in target if k not in truth)
    d.missing.sort()
    d.stale.sort()
    return d


def fingerprint(rows: dict[int, dict]) -> str:
    """Order-independent hash of a table, to prove two runs produced the same result."""
    h = hashlib.sha256()
    for k in sorted(rows):
        h.update(json.dumps([k, rows[k]], sort_keys=True).encode())
    return h.hexdigest()[:16]
