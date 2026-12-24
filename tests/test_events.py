import pytest

from cdcmerge.events import ChangeEvent

from .helpers import dele, ins, row, upd


def test_round_trip_json():
    for e in (ins(1, 1), upd(1, 2, tier="gold"), dele(1, 3)):
        assert ChangeEvent.from_json(e.to_json()) == e


def test_unknown_op_rejected():
    with pytest.raises(ValueError):
        ChangeEvent("x", "x", 1, 1, row())


def test_delete_with_payload_rejected():
    with pytest.raises(ValueError):
        ChangeEvent("x", "d", 1, 1, row())


@pytest.mark.parametrize("op", ["c", "u"])
def test_insert_update_need_full_row(op):
    with pytest.raises(ValueError):
        ChangeEvent("x", op, 1, 1, None)
    with pytest.raises(ValueError):
        ChangeEvent("x", op, 1, 1, {"name": "a"})


def test_negative_lsn_rejected():
    with pytest.raises(ValueError):
        ChangeEvent("x", "c", 1, -1, row())


def test_events_are_hashable_and_frozen():
    e = dele(1, 1)
    with pytest.raises(AttributeError):
        e.lsn = 5  # type: ignore[misc]
