"""Simulate an OLTP `customers` table and the change log it produces."""

from __future__ import annotations

import random
from dataclasses import dataclass

from .events import ChangeEvent

FIRST = ("ana", "ben", "chen", "dara", "eli", "fatima", "gus", "hana", "ivan", "jo", "kofi", "lena")
LAST = ("silva", "okafor", "wu", "patel", "kim", "novak", "reyes", "haddad", "smith", "tanaka")
TIERS = ("bronze", "silver", "gold", "platinum")


@dataclass
class SourceRun:
    events: list[ChangeEvent]  # in commit (LSN) order
    truth: dict[int, dict]  # final state of the source table: key -> row


def simulate_source(n_events: int = 6000, target_live: int = 500, seed: int = 42) -> SourceRun:
    """Generate inserts, updates, deletes and re-inserts of deleted keys, in commit order."""
    rng = random.Random(seed)
    state: dict[int, dict] = {}
    deleted: list[int] = []
    next_key = 1
    events: list[ChangeEvent] = []
    for lsn in range(1, n_events + 1):
        roll = rng.random()
        if not state or (len(state) < target_live and roll < 0.35):
            if deleted and rng.random() < 0.2:
                key = deleted.pop(rng.randrange(len(deleted)))  # a deleted id comes back
            else:
                key, next_key = next_key, next_key + 1
            first, last = rng.choice(FIRST), rng.choice(LAST)
            row = {"name": f"{first} {last}", "email": f"{first}.{last}{key}@example.com", "tier": "bronze"}
            op = "c"
        else:
            key = rng.choice(sorted(state))
            if rng.random() < 0.12:
                op, row = "d", None
            else:
                row = dict(state[key])
                if rng.random() < 0.5:
                    row["tier"] = rng.choice(TIERS)
                else:
                    user, _ = row["email"].split("@")
                    row["email"] = f"{user}+{lsn}@example.com"
                op = "u"
        if op == "d":
            state.pop(key)
            deleted.append(key)
        else:
            state[key] = row
        events.append(ChangeEvent(f"evt-{lsn:06d}", op, key, lsn, row))
    return SourceRun(events, {k: dict(v) for k, v in state.items()})
