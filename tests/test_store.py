import sqlite3

import pytest

from cdcmerge.store import connect, current_rows


def test_schema_objects(conn):
    names = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type IN ('table', 'view')")}
    assert {"raw_events", "customers", "customers_current", "checkpoints"} <= names


def test_event_id_unique(conn):
    conn.execute("INSERT INTO raw_events (event_id, op, key, lsn) VALUES ('x', 'd', 1, 1)")
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute("INSERT INTO raw_events (event_id, op, key, lsn) VALUES ('x', 'd', 1, 1)")


def test_op_check_constraint(conn):
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute("INSERT INTO raw_events (event_id, op, key, lsn) VALUES ('y', 'z', 1, 1)")


def test_current_view_hides_tombstones(conn):
    conn.execute("INSERT INTO customers VALUES (1, 'a', 'a@x', 'gold', 1, 0), (2, NULL, NULL, NULL, 2, 1)")
    assert list(current_rows(conn)) == [1]


def test_connect_is_idempotent(tmp_path):
    path = str(tmp_path / "cdc.db")
    c1 = connect(path)
    c1.execute("INSERT INTO checkpoints VALUES ('p', 5)")
    c1.close()
    c2 = connect(path)
    assert c2.execute("SELECT last_seq FROM checkpoints").fetchone()[0] == 5


def test_sqlite_has_json_and_windows(conn):
    assert conn.execute("SELECT json_extract('{\"a\": 1}', '$.a')").fetchone()[0] == 1
    assert conn.execute("SELECT ROW_NUMBER() OVER () FROM (SELECT 1)").fetchone()[0] == 1
