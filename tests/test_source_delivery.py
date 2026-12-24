from collections import Counter

from cdcmerge.delivery import DeliveryConfig, deliver, disorder_stats
from cdcmerge.source import simulate_source


def test_lsn_strictly_increasing(source):
    lsns = [e.lsn for e in source.events]
    assert lsns == sorted(lsns) and len(set(lsns)) == len(lsns)


def test_event_ids_unique(source):
    assert len({e.event_id for e in source.events}) == len(source.events)


def test_all_ops_present(source):
    ops = Counter(e.op for e in source.events)
    assert ops["c"] > 400 and ops["u"] > 3000 and ops["d"] > 300


def test_some_keys_are_recreated_after_delete(source):
    seen_delete = set()
    recreated = 0
    for e in source.events:
        if e.op == "d":
            seen_delete.add(e.key)
        elif e.op == "c" and e.key in seen_delete:
            recreated += 1
    assert recreated > 20


def test_truth_matches_replay_in_order(source):
    state = {}
    for e in source.events:
        if e.op == "d":
            state.pop(e.key)
        else:
            state[e.key] = e.after
    assert state == source.truth


def test_updates_only_touch_live_keys(source):
    live = set()
    for e in source.events:
        if e.op == "c":
            assert e.key not in live
            live.add(e.key)
        else:
            assert e.key in live
            if e.op == "d":
                live.remove(e.key)


def test_source_deterministic():
    assert simulate_source(300, seed=1).truth == simulate_source(300, seed=1).truth
    assert simulate_source(300, seed=1).truth != simulate_source(300, seed=2).truth


def test_delivery_keeps_every_event(source):
    batches = deliver(source.events)
    delivered = {e.event_id for b in batches for e in b}
    assert delivered == {e.event_id for e in source.events}


def test_delivery_has_duplicates_and_disorder(source):
    stats = disorder_stats(deliver(source.events))
    assert stats["unique"] == len(source.events)
    assert stats["duplicates"] > 300
    assert stats["late_for_key"] > 50


def test_redelivered_batch_is_identical(source):
    cfg = DeliveryConfig(redeliver_batches=(2,))
    batches = deliver(source.events, cfg)
    assert batches[2] == batches[3]


def test_clean_delivery_is_in_order(source):
    cfg = DeliveryConfig(duplicate_rate=0, reorder_window=0, straggler_rate=0, redeliver_batches=())
    flat = [e for b in deliver(source.events, cfg) for e in b]
    assert flat == source.events


def test_batch_size(source):
    cfg = DeliveryConfig(batch_size=100, redeliver_batches=())
    batches = deliver(source.events, cfg)
    assert all(len(b) == 100 for b in batches[:-1])
    assert 0 < len(batches[-1]) <= 100


def test_delivery_deterministic(source):
    assert deliver(source.events) == deliver(source.events)
