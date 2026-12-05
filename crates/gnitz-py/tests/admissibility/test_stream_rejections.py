"""What a stream refuses on the client bindings.

A stream holds no rows and nothing it ingests is recovered, so no binary read
verb serves one — zero rows would make it indistinguishable from an empty table
— no transaction may write one, no push may assert a unique key it does not
have, and no retraction may name a row by its key alone. The SQL statements a
stream refuses are pinned in the planner's own tests.
"""

import gnitz
import pytest
from _read import bag, scanned


@pytest.fixture(scope="module")
def conn(module_client):
    """A stream `s`, a view `pass` over it, and an ordinary table `t` no test
    here writes."""
    module_client.execute_sql(
        "CREATE TABLE s (id BIGINT UNSIGNED NOT NULL PRIMARY KEY, kind BIGINT NOT NULL, "
        "amount BIGINT NOT NULL) WITH (stream = true); "
        "CREATE VIEW pass AS SELECT id, kind, amount FROM s; "
        "CREATE TABLE t (id BIGINT UNSIGNED NOT NULL PRIMARY KEY, kind BIGINT NOT NULL)",
    )
    return module_client


def test_no_binary_read_verb_serves_a_stream(conn):
    """Each verb is wired to the guard on its own."""
    tid, schema = conn.resolve_table("s")
    for verb in (
        lambda: conn.scan(tid, schema),
        lambda: conn.seek(tid, schema, 1),
        lambda: conn.seek_by_index(tid, schema, [1], [0]),
        lambda: conn.scan_many([(tid, schema)]),
        lambda: conn.delta_read(tid, schema),
    ):
        with pytest.raises(gnitz.GnitzRefusedError, match="holds no rows and cannot be read"):
            verb()


def test_a_transaction_writing_a_stream_is_refused_whole(conn):
    """A transaction promises all-or-nothing recovery and stream data is never
    recovered, so a transaction touching a stream is refused — its writes to the
    ordinary table included, rather than lost after a partial commit."""
    t_tid, t_schema = conn.resolve_table("t")
    s_tid, s_schema = conn.resolve_table("s")
    with pytest.raises(
        gnitz.GnitzRefusedError, match=r"'[^']*\.s' is a stream: a stream cannot be written inside a transaction"
    ):
        with conn.transaction() as txn:
            txn.push(t_tid, gnitz.ZSetBatch(t_schema).extend([{"id": 1, "kind": 1}]))
            txn.push(s_tid, gnitz.ZSetBatch(s_schema).extend([{"id": 2, "kind": 2, "amount": 2}]))
    assert bag(conn.scan(t_tid, t_schema)) == {}, "the table's write must be refused with it"


def test_a_delete_by_key_into_a_stream_is_refused(conn):
    """A stream holds no row a key could name, so `delete`, which retracts rows by
    key alone, is refused, and a view over the stream sees nothing of it."""
    tid, schema = conn.resolve_table("s")
    conn.push(tid, gnitz.ZSetBatch(schema).extend([{"id": 1, "kind": 1, "amount": 1}]))
    with pytest.raises(gnitz.GnitzRefusedError, match="a delete by key names no row of a stream"):
        conn.delete(tid, schema, [1])
    assert bag(scanned(conn, "pass")) == {(1, 1, 1): 1}
    conn.push(tid, gnitz.ZSetBatch(schema).extend([{"id": 1, "kind": 1, "amount": 1, "_weight": -1}]))
    assert bag(scanned(conn, "pass")) == {}


def test_an_error_mode_push_to_a_stream_is_refused(conn):
    """Conflict mode `error` asserts that no pushed key is present yet, and a
    stream's key is not unique: duplicates are its ordinary content."""
    tid, schema = conn.resolve_table("s")
    with pytest.raises(gnitz.GnitzRefusedError, match="conflict mode 'error' asserts a primary-key"):
        conn.push(tid, gnitz.ZSetBatch(schema).extend([{"id": 1, "kind": 1, "amount": 1}]), mode="error")
