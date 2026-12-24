import pytest

from cdcmerge.pipeline import CdcPipeline, SimulatedCrash, safe_purge_lsn
from cdcmerge.store import current_rows

from .helpers import dele, ins, row, upd


def test_insert_then_update(conn):
    p = CdcPipeline(conn)
    p.run_batch([ins(1, 1), upd(1, 2, tier="gold")])
    assert current_rows(conn) == {1: row(tier="gold")}


def test_landing_dedups_on_event_id(conn):
    p = CdcPipeline(conn)
    s1 = p.land([ins(1, 1), ins(1, 1)])
    s2 = p.land([ins(1, 1)])
    assert (s1.landed, s1.duplicates) == (1, 1)
    assert (s2.landed, s2.duplicates) == (0, 1)


def test_latest_change_in_batch_wins_regardless_of_order(conn):
    p = CdcPipeline(conn)
    _, m = p.run_batch([upd(1, 3, tier="platinum"), ins(1, 1), upd(1, 2, tier="gold")])
    assert current_rows(conn)[1]["tier"] == "platinum"
    assert m.collapsed == 2 and m.applied == 1


def test_late_older_update_is_ignored(conn):
    p = CdcPipeline(conn)
    p.run_batch([ins(1, 1), upd(1, 5, tier="gold")])
    _, m = p.run_batch([upd(1, 3, tier="silver")])
    assert current_rows(conn)[1]["tier"] == "gold"
    assert m.stale == 1 and m.applied == 0


def test_update_before_insert_arrives(conn):
    p = CdcPipeline(conn)
    p.run_batch([upd(1, 2, tier="gold")])
    p.run_batch([ins(1, 1)])
    assert current_rows(conn)[1]["tier"] == "gold"


def test_delete_leaves_tombstone(conn):
    p = CdcPipeline(conn)
    p.run_batch([ins(1, 1)])
    p.run_batch([dele(1, 2)])
    assert current_rows(conn) == {}
    assert conn.execute("SELECT _deleted, _lsn FROM customers WHERE id = 1").fetchone() == (1, 2)


def test_tombstone_blocks_late_update(conn):
    p = CdcPipeline(conn)
    p.run_batch([ins(1, 1), dele(1, 3)])
    p.run_batch([upd(1, 2, tier="gold")])
    assert current_rows(conn) == {}


def test_without_tombstones_late_update_resurrects(conn):
    p = CdcPipeline(conn, tombstones=False)
    p.run_batch([ins(1, 1), dele(1, 3)])
    p.run_batch([upd(1, 2, tier="gold")])
    assert 1 in current_rows(conn)


def test_without_guard_late_update_wins(conn):
    p = CdcPipeline(conn, lsn_guard=False)
    p.run_batch([ins(1, 1), upd(1, 5, tier="gold")])
    p.run_batch([upd(1, 3, tier="silver")])
    assert current_rows(conn)[1]["tier"] == "silver"


def test_delete_for_unknown_key_inserts_tombstone(conn):
    p = CdcPipeline(conn)
    p.run_batch([dele(7, 4)])
    p.run_batch([ins(7, 1)])
    assert current_rows(conn) == {}


def test_reinsert_after_delete(conn):
    p = CdcPipeline(conn)
    p.run_batch([ins(1, 1), dele(1, 2)])
    p.run_batch([ins(1, 3, tier="silver")])
    assert current_rows(conn) == {1: row(tier="silver")}


def test_checkpoint_advances_and_merge_is_noop_without_new_data(conn):
    p = CdcPipeline(conn)
    p.run_batch([ins(1, 1), ins(2, 2)])
    assert p.checkpoint == 2
    m = p.merge()
    assert m.new_events == 0 and m.applied == 0


def test_merge_only_reads_after_checkpoint(conn):
    p = CdcPipeline(conn)
    p.run_batch([ins(1, 1)])
    _, m = p.run_batch([ins(2, 2)])
    assert m.new_events == 1


def test_replaying_same_batch_is_noop(conn):
    p = CdcPipeline(conn)
    batch = [ins(1, 1), upd(1, 2, tier="gold"), ins(2, 3)]
    p.run_batch(batch)
    before = current_rows(conn)
    land, merge = p.run_batch(batch)
    assert land.landed == 0 and merge.new_events == 0
    assert current_rows(conn) == before


def test_crash_rolls_back_merge_and_checkpoint(conn):
    p = CdcPipeline(conn)
    p.land([ins(1, 1)])
    with pytest.raises(SimulatedCrash):
        p.merge(crash_before_commit=True)
    assert p.checkpoint == 0
    assert current_rows(conn) == {}
    p.merge()
    assert 1 in current_rows(conn)


def test_two_pipelines_have_separate_checkpoints(conn):
    a = CdcPipeline(conn, name="a")
    a.run_batch([ins(1, 1)])
    b = CdcPipeline(conn, name="b")
    assert b.checkpoint == 0
    assert a.checkpoint == 1


def test_purge_tombstones(conn):
    p = CdcPipeline(conn)
    p.run_batch([ins(1, 1), dele(1, 2), ins(2, 3), dele(2, 9)])
    assert p.purge_tombstones(below_lsn=5) == 1
    assert conn.execute("SELECT id FROM customers").fetchall() == [(2,)]


def test_early_purge_lets_a_straggler_back(conn):
    p = CdcPipeline(conn)
    p.run_batch([ins(1, 1), dele(1, 3)])
    p.purge_tombstones(below_lsn=100)
    p.run_batch([upd(1, 2, tier="gold")])
    assert 1 in current_rows(conn)


def test_safe_purge_lsn(conn):
    p = CdcPipeline(conn)
    p.run_batch([ins(1, 10), ins(2, 50)])
    assert safe_purge_lsn(conn, max_lateness=20) == 30
    assert safe_purge_lsn(conn, max_lateness=500) == 0


def test_payload_stored_as_json(conn):
    p = CdcPipeline(conn)
    p.land([ins(1, 1, name="kofi wu")])
    assert conn.execute("SELECT json_extract(payload, '$.name') FROM raw_events").fetchone()[0] == "kofi wu"


def test_landing_is_atomic(conn):
    p = CdcPipeline(conn)
    with pytest.raises(RuntimeError):
        p.land(_ExplodingList([ins(1, 1), ins(2, 2)]))
    assert conn.execute("SELECT COUNT(*) FROM raw_events").fetchone()[0] == 0
    assert not conn.in_transaction


class _ExplodingList(list):
    """A batch whose iteration fails part-way, to check landing rolls back."""

    def __iter__(self):
        yield from super().__iter__()
        raise RuntimeError("connector dropped mid-batch")
