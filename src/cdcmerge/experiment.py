"""Run every strategy on the same messy delivery and score it against the source."""

from __future__ import annotations

import random
from dataclasses import dataclass

from .delivery import DeliveryConfig, deliver, disorder_stats
from .naive import NaiveApplier
from .pipeline import CdcPipeline, SimulatedCrash
from .source import simulate_source
from .store import connect, current_rows
from .verify import Diff, compare, fingerprint


@dataclass
class StrategyResult:
    name: str
    diff: Diff
    fingerprint: str


@dataclass
class DemoReport:
    n_events: int
    n_batches: int
    disorder: dict[str, int]
    truth_rows: int
    strategies: list[StrategyResult]
    rerun_same: bool  # replaying every batch a second time changes nothing
    crash_recovered: bool  # a crash mid-merge, then a retry, gives the same table
    shuffled_same: bool  # batches delivered in a completely different order give the same table
    stale_skipped: int  # changes the LSN guard refused because the target already had newer data
    collapsed: int  # older changes to the same key collapsed inside a batch
    early_purge_resurrected: int  # rows brought back when tombstones were purged too early
    safe_purge_resurrected: int


def _run_pipeline(batches, **kw) -> tuple[dict[int, dict], CdcPipeline]:
    conn = connect()
    p = CdcPipeline(conn, **kw)
    for b in batches:
        p.run_batch(b)
    return current_rows(conn), p


def run_demo(n_events: int = 6000, seed: int = 42, delivery: DeliveryConfig | None = None) -> DemoReport:
    src = simulate_source(n_events, seed=seed)
    batches = deliver(src.events, delivery)
    strategies: list[StrategyResult] = []

    conn = connect()
    naive = NaiveApplier(conn)
    for b in batches:
        naive.apply(b)
    rows = current_rows(conn)
    strategies.append(StrategyResult("1. naive: apply in arrival order", compare(rows, src.truth), fingerprint(rows)))

    for name, kw in (
        ("2. dedup + latest per batch, no LSN guard", {"lsn_guard": False}),
        ("3. + LSN guard, hard deletes", {"tombstones": False}),
        ("4. + tombstones (full pipeline)", {}),
    ):
        rows, _ = _run_pipeline(batches, **kw)
        strategies.append(StrategyResult(name, compare(rows, src.truth), fingerprint(rows)))

    # Idempotence: run the full pipeline, then feed it every batch again.
    conn = connect()
    p = CdcPipeline(conn)
    stale = collapsed = 0
    for b in batches:
        _, m = p.run_batch(b)
        stale += m.stale
        collapsed += m.collapsed
    first = fingerprint(current_rows(conn))
    for b in batches:
        p.run_batch(b)
    rerun_same = fingerprint(current_rows(conn)) == first

    # Crash safety: the worker dies mid-merge on batch 2, then the batch is retried.
    conn = connect()
    p = CdcPipeline(conn)
    for i, b in enumerate(batches):
        p.land(b)
        if i == 2:
            try:
                p.merge(crash_before_commit=True)
            except SimulatedCrash:
                pass
        p.merge()
    crash_recovered = fingerprint(current_rows(conn)) == first

    # Order independence: deliver the batches in a random order.
    shuffled = list(batches)
    random.Random(seed).shuffle(shuffled)
    rows, _ = _run_pipeline(shuffled)
    shuffled_same = fingerprint(rows) == first

    early, safe = _purge_experiment(src.events)
    return DemoReport(
        n_events=len(src.events),
        n_batches=len(batches),
        disorder=disorder_stats(batches),
        truth_rows=len(src.truth),
        strategies=strategies,
        rerun_same=rerun_same,
        crash_recovered=crash_recovered,
        shuffled_same=shuffled_same,
        stale_skipped=stale,
        collapsed=collapsed,
        early_purge_resurrected=early,
        safe_purge_resurrected=safe,
    )


def _purge_experiment(events) -> tuple[int, int]:
    """Hold back old updates for deleted keys, purge tombstones, then let the stragglers arrive."""
    deleted_keys = {e.key for e in events if e.op == "d"}
    last_op = {}
    for e in events:
        last_op[e.key] = e
    # Keys whose final state is deleted, and one older update for each: our late stragglers.
    gone = {k for k in deleted_keys if last_op[k].op == "d"}
    stragglers = []
    for k in sorted(gone):
        older = [e for e in events if e.key == k and e.op == "u"]
        if older:
            stragglers.append(older[-1])
    held = {e.event_id for e in stragglers}
    on_time = [e for e in events if e.event_id not in held]
    max_lateness = max(events[-1].lsn - e.lsn for e in stragglers) + 1 if stragglers else 0

    results = []
    for watermark_fn in (lambda c: 10**9, lambda c: events[-1].lsn - max_lateness):
        conn = connect()
        p = CdcPipeline(conn)
        p.run_batch(on_time)
        p.purge_tombstones(watermark_fn(conn))
        p.run_batch(stragglers)
        results.append(sum(1 for k in current_rows(conn) if k in gone))
    return results[0], results[1]
