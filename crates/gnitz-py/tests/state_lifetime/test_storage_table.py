"""`_system.storage`: per worker and relation, what the worker's stores of the
relation hold. A scan reads what they hold now; a view over it is kept up to
date while it exists; no client writes it."""

import time

import gnitz
import pytest
from _read import bag, reply, rows
from _serverproc import MULTI


def _entries(conn, tid):
    """`{worker: entries}` of relation `tid`, each row at weight 1."""
    got = bag(rows(conn, f"SELECT worker, entries FROM _system.storage WHERE relation_id = {tid}"), "worker", "entries")
    assert set(got.values()) <= {1}, got
    return {worker: entries for (worker, entries) in got}


def _wait_for(read, want, timeout=10.0):
    """Poll `read()` until it returns `want`; the last reading otherwise."""
    deadline = time.monotonic() + timeout
    got = read()
    while got != want and time.monotonic() < deadline:
        time.sleep(0.02)
        got = read()
    return got


def test_a_scan_reads_what_every_worker_holds_now(client):
    client.execute_sql("CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, v BIGINT NOT NULL)")
    tid = client.resolve_table("t")[0]
    empty = _entries(client, tid)
    assert empty and set(empty.values()) == {0}, "every worker reports the empty table"

    client.execute_sql("INSERT INTO t VALUES " + ", ".join(f"({i}, {i})" for i in range(100)))
    held = _entries(client, tid)
    assert held.keys() == empty.keys()
    assert sum(held.values()) == 100

    client.execute_sql("DROP TABLE t")
    assert _entries(client, tid) == {}, "a dropped relation's rows are retracted"


def test_a_scan_reads_a_view_with_every_acknowledged_push_ticked_in(client):
    client.execute_sql("CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, v BIGINT NOT NULL)")
    client.execute_sql("CREATE VIEW v AS SELECT id, v * 2 AS w FROM t")
    vid = client.resolve_table("v")[0]
    for n in (10, 20, 30):
        client.execute_sql("INSERT INTO t VALUES " + ", ".join(f"({i}, {i})" for i in range(n - 10, n)))
        assert sum(_entries(client, vid).values()) == n


def test_a_view_over_the_storage_table_is_created_over_the_stores(own_server):
    """No step runs between the push and the CREATE VIEW but the one the
    CREATE takes: the loop is held off for the test's length."""
    own_server.extra_env.update({"GNITZ_STORAGE_INTERVAL_MS": "600000"})
    own_server.start(workers=MULTI)
    with gnitz.connect(own_server.target) as conn:
        conn.execute_sql("CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, v BIGINT NOT NULL)")
        tid = conn.resolve_table("t")[0]
        conn.execute_sql("INSERT INTO t VALUES " + ", ".join(f"({i}, {i})" for i in range(25)))
        conn.execute_sql(
            "CREATE VIEW sizes AS SELECT relation_id, SUM(entries) AS n FROM _system.storage GROUP BY relation_id"
        )
        assert bag(rows(conn, f"SELECT n FROM sizes WHERE relation_id = {tid}"), "n") == {(25,): 1}


def test_a_step_over_unchanged_stores_writes_nothing(own_server):
    """With a view over the table, stepping every 20 ms: once the stores settle,
    scans of the table go on reading at one LSN, so no step published a write."""
    own_server.extra_env.update({"GNITZ_STORAGE_INTERVAL_MS": "20"})
    own_server.start(workers=MULTI)
    with gnitz.connect(own_server.target) as conn:
        conn.execute_sql("CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, v BIGINT NOT NULL)")
        conn.execute_sql("INSERT INTO t VALUES " + ", ".join(f"({i}, {i})" for i in range(25)))
        conn.execute_sql(
            "CREATE VIEW sizes AS SELECT relation_id, SUM(entries) AS n FROM _system.storage GROUP BY relation_id"
        )

        def lsn():
            return reply(conn.execute_sql("SELECT entries FROM _system.storage")).lsn

        deadline = time.monotonic() + 10.0
        last, now = lsn(), lsn()
        while last != now and time.monotonic() < deadline:
            last, now = now, lsn()
        assert last == now, "the stores never settled"
        time.sleep(0.2)
        assert lsn() == now


@pytest.mark.parametrize(
    "sql",
    [
        "INSERT INTO _system.storage VALUES (0, 1, 0, 0, 0, 0)",
        "DELETE FROM _system.storage WHERE worker = 0",
        "UPDATE _system.storage SET entries = 0",
    ],
)
def test_the_storage_table_takes_no_client_write(client, sql):
    with pytest.raises(gnitz.GnitzError, match="is a system table"):
        client.execute_sql(sql)


def test_a_push_to_the_storage_table_is_refused(client):
    tid, schema = client.resolve_table("_system.storage")
    row = {"worker": 0, "relation_id": 1, "entries": 0, "ram_bytes": 0, "shard_bytes": 0, "feed_bytes": 0}
    with pytest.raises(gnitz.GnitzRefusedError, match="written by the server alone"):
        client.push(tid, gnitz.ZSetBatch(schema).extend([row]))


def test_a_view_over_the_storage_table_follows_the_stores(own_server):
    """The view moves with no scan of the table, stepping every 50 ms; it is
    rebuilt at a boot at another worker count, and then counts only the workers
    launched."""
    own_server.extra_env.update({"GNITZ_STORAGE_INTERVAL_MS": "50"})
    own_server.start(workers=MULTI)
    with gnitz.connect(own_server.target) as conn:
        conn.execute_sql("CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, v BIGINT NOT NULL)")
        tid = conn.resolve_table("t")[0]
        conn.execute_sql(
            "CREATE VIEW sizes AS SELECT relation_id, COUNT(*) AS workers, SUM(entries) AS n "
            "FROM _system.storage GROUP BY relation_id"
        )

        def size(conn):
            return bag(rows(conn, f"SELECT workers, n FROM sizes WHERE relation_id = {tid}"), "workers", "n")

        conn.execute_sql("INSERT INTO t VALUES " + ", ".join(f"({i}, {i})" for i in range(40)))
        assert _wait_for(lambda: size(conn), {(MULTI, 40): 1}) == {(MULTI, 40): 1}

    fewer = MULTI - 1
    own_server.restart(graceful=True, workers=fewer)
    with gnitz.connect(own_server.target) as conn:
        assert _wait_for(lambda: size(conn), {(fewer, 40): 1}) == {(fewer, 40): 1}
        assert set(_entries(conn, tid)) == set(range(fewer))
