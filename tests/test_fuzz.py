"""Randomized checks: for any delivery order, duplication and batching, the full pipeline matches the source."""

import random

import pytest

from cdcmerge.delivery import DeliveryConfig, deliver
from cdcmerge.pipeline import CdcPipeline
from cdcmerge.source import simulate_source
from cdcmerge.store import connect, current_rows
from cdcmerge.verify import compare


@pytest.mark.parametrize("seed", range(25))
def test_any_delivery_converges_to_source(seed):
    rng = random.Random(seed)
    src = simulate_source(n_events=rng.randint(200, 800), target_live=rng.randint(20, 80), seed=seed)
    cfg = DeliveryConfig(
        duplicate_rate=rng.uniform(0, 0.4),
        reorder_window=rng.randint(0, 60),
        straggler_rate=rng.uniform(0, 0.2),
        straggler_delay=rng.randint(60, 400),
        batch_size=rng.randint(5, 120),
        redeliver_batches=tuple(rng.sample(range(5), k=rng.randint(0, 3))),
        seed=seed,
    )
    conn = connect()
    p = CdcPipeline(conn)
    for b in deliver(src.events, cfg):
        p.run_batch(b)
    assert compare(current_rows(conn), src.truth).ok


@pytest.mark.parametrize("seed", range(5))
def test_one_event_per_batch_in_reverse_order(seed):
    src = simulate_source(n_events=300, target_live=30, seed=100 + seed)
    conn = connect()
    p = CdcPipeline(conn)
    for e in reversed(src.events):
        p.run_batch([e])
    assert compare(current_rows(conn), src.truth).ok
