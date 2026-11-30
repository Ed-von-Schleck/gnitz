"""Transactions: what a bundle of writes commits, and when.

SQL's BEGIN … COMMIT and the binding's `client.transaction()` fill one
client-side buffer and ship it as one atomic frame. How a statement inside a
transaction resolves its rows against that buffer is test_dml.py's; this file
is the bundle itself — what it stages, when it is refused whole, and the
per-frame conflict modes only the binding exposes.
"""

import contextlib
from concurrent.futures import ThreadPoolExecutor

import pytest
import gnitz
from _read import bag, rows, scanned
from _schemas import KV, kv

def test_a_transaction_stages_its_writes_until_commit(client):
    """Every write inside BEGIN … COMMIT, and every SERIAL id RETURNING hands
    back, is staged: a read and a scan see only committed state, and COMMIT
    lands it. A refused statement aborts the transaction, as in PostgreSQL:
    every later statement is refused, and its COMMIT rolls it back. A ROLLBACK
    leaves no residue — the same key commits after it — but the ids it drew
    stay drawn."""
    q = client.execute_sql
    q("CREATE TABLE t (pk BIGINT NOT NULL PRIMARY KEY, val BIGINT NOT NULL); "
      "CREATE TABLE s (id SERIAL PRIMARY KEY, name TEXT NOT NULL); "
      "INSERT INTO t VALUES (1, 10)")
    assert [(r["type"], r.get("lsn")) for r in q("BEGIN; COMMIT")] == [
        ("TransactionStarted", None), ("TransactionCommitted", 0)]

    q("BEGIN")
    assert bag(rows(client, "INSERT INTO t VALUES (7, 70) RETURNING pk")) == {(7,): 1}
    [a] = rows(client, "INSERT INTO s (name) VALUES ('a') RETURNING id")
    assert q("UPDATE t SET val = 99 WHERE pk = 1")[0]["count"] == 1
    assert bag(rows(client, "SELECT * FROM t")) == bag(scanned(client, "t")) == {(1, 10): 1}
    assert bag(scanned(client, "s")) == {}
    assert q("COMMIT")[0]["lsn"] > 0
    assert bag(scanned(client, "t")) == {(1, 99): 1, (7, 70): 1}

    for refused in ("UPDATE t SET nope = 1 WHERE pk = 1", "INSERT INTO t VALUES (2)",
                    "UPDATE t SET val = NULL WHERE pk = 1"):
        q("BEGIN; INSERT INTO t VALUES (9, 90)")
        with pytest.raises(gnitz.GnitzRefusedError):
            q(refused)
        with pytest.raises(gnitz.GnitzRefusedError, match="current transaction is aborted"):
            q("SELECT * FROM t")
        assert [r["type"] for r in q("COMMIT")] == ["TransactionRolledBack"]
    assert bag(scanned(client, "t")) == {(1, 99): 1, (7, 70): 1}

    q("BEGIN; INSERT INTO t VALUES (8, 80)")
    [rolled] = rows(client, "INSERT INTO s (name) VALUES ('b') RETURNING id")
    q("ROLLBACK")
    q("BEGIN; INSERT INTO t VALUES (8, 81); COMMIT")
    [c] = rows(client, "INSERT INTO s (name) VALUES ('c') RETURNING id")
    assert a.id < rolled.id < c.id
    assert bag(scanned(client, "t")) == {(1, 99): 1, (7, 70): 1, (8, 81): 1}
    assert bag(scanned(client, "s")) == {(a.id, "a"): 1, (c.id, "c"): 1}


def test_a_refused_commit_commits_nothing_and_closes_the_transaction(client):
    """A key the commit finds taken refuses the whole bundle, the unrelated
    update beside it included, and leaves the connection in autocommit: the
    next write lands at once, where an open transaction would buffer it."""
    client.execute_sql("CREATE TABLE t (pk BIGINT NOT NULL PRIMARY KEY, val BIGINT NOT NULL); "
                       "INSERT INTO t VALUES (1, 10), (2, 20)")
    with pytest.raises(gnitz.GnitzRefusedError):
        client.execute_sql("BEGIN; UPDATE t SET val = 99 WHERE pk = 2; INSERT INTO t VALUES (1, 100); COMMIT")
    assert bag(scanned(client, "t")) == {(1, 10): 1, (2, 20): 1}
    client.execute_sql("INSERT INTO t VALUES (3, 30)")
    assert bag(scanned(client, "t")) == {(1, 10): 1, (2, 20): 1, (3, 30): 1}


def test_a_bundle_over_two_tables_reaches_a_join_as_one_delta_each(client):
    """Both sides of a join written, interleaved, in one bundle: each table holds
    its net rows and the join holds the pair once — a cross term emitted twice
    is weight 2."""
    client.execute_sql(
        "CREATE TABLE a (id BIGINT NOT NULL PRIMARY KEY, x BIGINT NOT NULL); "
        "CREATE TABLE b (id BIGINT NOT NULL PRIMARY KEY, y BIGINT NOT NULL); "
        "CREATE VIEW v AS SELECT a.id AS id, a.x AS x, b.y AS y FROM a JOIN b ON a.id = b.id")
    client.execute_sql(
        "BEGIN; INSERT INTO a VALUES (1, 10); INSERT INTO b VALUES (1, 100); "
        "UPDATE a SET x = x + 1 WHERE id = 1; INSERT INTO a VALUES (2, 20); COMMIT")
    assert [bag(scanned(client, n)) for n in "abv"] == [
        {(1, 11): 1, (2, 20): 1}, {(1, 100): 1}, {(1, 11, 100): 1}]


# (committed rows of `a`, frames in bundle order, the bags of `a` and `b` after
# the commit — or None where the bundle is refused, both keeping what they
# held). A frame is `(table, rows, mode)`: `(pk, val, weight)` rows pushed in
# that conflict mode, or keys for `delete`.
_BUNDLES = {
    "an error-mode insert of a committed key aborts the sibling table":
        ([(1, 10)], [("b", [(9, 90, 1)], "update"), ("a", [(1, 99, 1)], "error")], None),
    "delete then error-mode insert is the replace idiom":
        ([(1, 10)], [("a", [1], "delete"), ("a", [(1, 20, 1)], "error")], ({(1, 20): 1}, {})),
    "an error-mode insert sees an earlier frame's insert of its key":
        ([], [("a", [(1, 10, 1)], "update"), ("a", [(1, 20, 1)], "error")], None),
    "a blind delete leaves an uncommitted key free for an error-mode insert":
        ([], [("a", [5], "delete"), ("a", [(5, 50, 1)], "error")], ({(5, 50): 1}, {})),
    "an error-mode frame's own delete does not hide its insert of a committed key":
        ([(1, 10)], [("a", [(1, 99, 1), (1, 98, -1)], "error")], None),
    "an error-mode frame may delete a key and re-insert it":
        ([(1, 10)], [("a", [(1, 98, -1), (1, 20, 1)], "error")], ({(1, 20): 1}, {})),
    "an error-mode re-insert after its own delete is no duplicate":
        ([], [("a", [(1, 10, 1), (1, 10, -1), (1, 20, 1)], "error")], ({(1, 20): 1}, {})),
    "an error-mode frame's own delete does not hide an earlier frame's insert":
        ([], [("a", [(1, 10, 1)], "update"), ("a", [(1, 20, 1), (1, 20, -1)], "error")], None),
    "an error-mode row at weight 2 is a duplicate":
        ([], [("a", [(1, 10, 2)], "error")], None),
    "a weight-0 row is no row":
        ([], [("a", [(1, 10, 1), (2, 20, 0)], "update"), ("b", [(3, 30, 1)], "update")],
         ({(1, 10): 1}, {(3, 30): 1})),
}


@pytest.mark.parametrize("committed,frames,after", _BUNDLES.values(), ids=_BUNDLES.keys())
def test_a_binary_bundle_validates_its_frames_in_order(client, committed, frames, after):
    tids = {n: client.create_table(n, KV) for n in "ab"}
    if committed:
        client.push(tids["a"], kv(*committed))

    with pytest.raises(gnitz.GnitzIntegrityError) if after is None else contextlib.nullcontext():
        with client.transaction() as txn:
            for table, frame, mode in frames:
                if mode == "delete":
                    txn.delete(tids[table], KV, frame)
                else:
                    txn.push(tids[table], kv(*frame), mode)
    assert (bag(scanned(client, "a")), bag(scanned(client, "b"))) == (
        (dict.fromkeys(committed, 1), {}) if after is None else after)


def test_a_bundle_the_sal_cannot_hold_rolls_back_whole(own_server):
    """Each family fits the 16 MiB SAL alone, the two together do not: the
    second one's refusal takes back the first, already laid out, and the SAL is
    left able to commit the next write. No log of that size holds the bundle,
    so it is refused as a request no retry fits, not as a full log."""
    schema = gnitz.Schema([gnitz.ColumnDef("pk", gnitz.TypeCode.U64),
                           gnitz.ColumnDef("pad", gnitz.TypeCode.STRING)], [0])
    pad = "x" * 8_000

    def wide(n):  # ~10 MB of rows
        return gnitz.ZSetBatch(schema).extend([{"pk": i, "pad": pad} for i in range(n)])

    with gnitz.connect(own_server.start(extra_env={
            "GNITZ_SAL_BYTES": str(16 * 1024 * 1024), "GNITZ_CHECKPOINT_BYTES": str(15 * 1024 * 1024)}).target) as client:
        a, b = (client.create_table(n, schema) for n in "ab")
        with pytest.raises(gnitz.GnitzRefusedError, match="no retry fits it") as refused:
            with client.transaction() as txn:
                txn.push(a, wide(1_300), "update")
                txn.push(b, wide(1_300), "update")
        assert type(refused.value) is gnitz.GnitzRefusedError, "not one a retry may fit"
        assert (bag(scanned(client, "a")), bag(scanned(client, "b"))) == ({}, {})

        client.push(a, gnitz.ZSetBatch(schema).extend([{"pk": 1, "pad": "y"}]))
        assert bag(scanned(client, "a")) == {(1, "y"): 1}


@pytest.mark.parametrize("concurrent", [False, True], ids=["one after another", "concurrent"])
def test_pushes_that_each_fit_the_sal_all_commit(own_server, concurrent):
    """Eight ~2.7 MB pushes to one table on a 16 MiB SAL whose checkpoint
    threshold is the whole log, so only a refusal makes room: each fits an empty
    log, the eight together do not. Whether they arrive one after another or
    are coalesced into one committer batch, every push commits."""
    schema = gnitz.Schema([gnitz.ColumnDef("pk", gnitz.TypeCode.U64),
                           gnitz.ColumnDef("pad", gnitz.TypeCode.STRING)], [0])
    pad, pushes, per_push = "x" * 8_000, 8, 340
    target = own_server.start(extra_env={
        "GNITZ_SAL_BYTES": str(16 * 1024 * 1024),
        "GNITZ_CHECKPOINT_BYTES": str(16 * 1024 * 1024)}).target
    with gnitz.connect(target) as client:
        tid = client.create_table("t", schema)

    def push(n):
        with gnitz.connect(target) as c:
            c.push(tid, gnitz.ZSetBatch(schema).extend(
                [{"pk": i, "pad": pad} for i in range(n * per_push, (n + 1) * per_push)]))

    if concurrent:
        with ThreadPoolExecutor(pushes) as pool:
            list(pool.map(push, range(pushes)))
    else:
        for n in range(pushes):
            push(n)
    with gnitz.connect(target) as client:
        assert bag(scanned(client, "t")) == {(i, pad): 1 for i in range(pushes * per_push)}
