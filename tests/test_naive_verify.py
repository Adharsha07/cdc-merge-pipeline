from cdcmerge.naive import NaiveApplier
from cdcmerge.store import current_rows
from cdcmerge.verify import compare, fingerprint

from .helpers import dele, ins, row, upd


def test_naive_is_right_on_clean_input(conn):
    NaiveApplier(conn).apply([ins(1, 1), upd(1, 2, tier="gold"), ins(2, 3), dele(2, 4)])
    assert current_rows(conn) == {1: row(tier="gold")}


def test_naive_loses_update_that_beats_insert(conn):
    NaiveApplier(conn).apply([upd(1, 2, tier="gold"), ins(1, 1)])
    assert current_rows(conn)[1]["tier"] == "bronze"


def test_naive_resurrects_on_late_insert_copy(conn):
    n = NaiveApplier(conn)
    n.apply([ins(1, 1), dele(1, 2)])
    n.apply([ins(1, 1)])  # duplicate of the original insert
    assert 1 in current_rows(conn)


def test_naive_applies_stale_update(conn):
    n = NaiveApplier(conn)
    n.apply([ins(1, 1), upd(1, 3, tier="gold"), upd(1, 2, tier="silver")])
    assert current_rows(conn)[1]["tier"] == "silver"


def test_compare_categories():
    truth = {1: row(), 2: row(tier="gold"), 3: row()}
    target = {1: row(), 2: row(tier="silver"), 4: row()}
    d = compare(target, truth)
    assert d.matching == 1
    assert d.missing == [3]
    assert d.stale == [2]
    assert d.resurrected == [4]
    assert d.errors == 3 and not d.ok


def test_compare_exact():
    t = {1: row()}
    assert compare(dict(t), t).ok


def test_fingerprint_order_independent():
    a = {1: row(), 2: row(tier="gold")}
    b = {2: row(tier="gold"), 1: row()}
    assert fingerprint(a) == fingerprint(b)
    assert fingerprint(a) != fingerprint({1: row()})
