"""Deliver change events the way a real pipeline does: at least once, not in order.

Kafka and most CDC connectors guarantee at-least-once delivery, so copies
show up. Partitioning, retries and parallel consumers reorder events. And if
a consumer crashes after writing a batch but before committing its offset,
the whole batch is delivered again.
"""

from __future__ import annotations

import random
from dataclasses import dataclass

from .events import ChangeEvent


@dataclass(frozen=True)
class DeliveryConfig:
    duplicate_rate: float = 0.08  # share of events delivered twice
    reorder_window: int = 40  # an event can arrive up to this many positions late
    straggler_rate: float = 0.03  # share of events stuck behind a slow partition or a retry
    straggler_delay: int = 800  # how far (in positions) a straggler can fall behind
    batch_size: int = 250
    redeliver_batches: tuple[int, ...] = (3,)  # batches sent a second time, right after themselves
    seed: int = 7


def deliver(events: list[ChangeEvent], cfg: DeliveryConfig | None = None) -> list[list[ChangeEvent]]:
    """Return micro-batches in arrival order, with duplicates, reordering and redelivery."""
    cfg = cfg or DeliveryConfig()
    rng = random.Random(cfg.seed)
    stream: list[tuple[float, ChangeEvent]] = []
    for pos, ev in enumerate(events):
        delay = rng.uniform(0, cfg.reorder_window)
        if rng.random() < cfg.straggler_rate:
            delay = rng.uniform(cfg.reorder_window, cfg.straggler_delay)
        stream.append((pos + delay, ev))
        if rng.random() < cfg.duplicate_rate:
            stream.append((pos + rng.uniform(0, cfg.reorder_window * 3), ev))
    arrival = [ev for _, ev in sorted(stream, key=lambda t: t[0])]
    batches = [arrival[i : i + cfg.batch_size] for i in range(0, len(arrival), cfg.batch_size)]
    out: list[list[ChangeEvent]] = []
    for i, b in enumerate(batches):
        out.append(b)
        if i in cfg.redeliver_batches:
            out.append(list(b))
    return out


def disorder_stats(batches: list[list[ChangeEvent]]) -> dict[str, int]:
    """How messy the delivery is: duplicates and events that arrived after a later change to the same key."""
    seen: set[str] = set()
    latest_lsn: dict[int, int] = {}
    total = dupes = late = 0
    for b in batches:
        for ev in b:
            total += 1
            if ev.event_id in seen:
                dupes += 1
                continue
            seen.add(ev.event_id)
            if ev.lsn < latest_lsn.get(ev.key, -1):
                late += 1
            latest_lsn[ev.key] = max(ev.lsn, latest_lsn.get(ev.key, -1))
    return {"delivered": total, "unique": len(seen), "duplicates": dupes, "late_for_key": late}
