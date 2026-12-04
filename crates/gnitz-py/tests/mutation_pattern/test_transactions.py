"""Transactions: what a bundle of writes commits, and when.

SQL's BEGIN … COMMIT and the binding's `client.transaction()` fill one
client-side buffer and ship it as one atomic frame. How a statement inside a
transaction resolves its rows against that buffer is test_dml.py's; this file
is the bundle itself — what it stages, when it is refused whole, and the
per-frame conflict modes only the binding exposes.
"""

import contextlib
import re
from concurrent.futures import ThreadPoolExecutor

import gnitz
import pytest
from _read import bag, rows, scanned
from _schemas import KV, kv


def test_a_transaction_stages_its_writes_until_commit(client):
    """Every write inside BEGIN … COMMIT, and every SERIAL id RETURNING hands
    back, is staged: a SELECT inside the transaction sees it, a scan sees only
    committed state, and COMMIT lands it. A refused statement aborts the transaction, as in PostgreSQL:
    every later statement is refused, and its COMMIT rolls it back. A ROLLBACK
    leaves no residue — the same key commits after it — but the ids it drew
    stay drawn."""
    q = client.execute_sql
    q(
        "CREATE TABLE t (pk BIGINT NOT NULL PRIMARY KEY, val BIGINT NOT NULL); "
        "CREATE TABLE s (id SERIAL PRIMARY KEY, name TEXT NOT NULL); "
        "INSERT INTO t VALUES (1, 10)"
    )
    assert [(r["type"], r.get("lsn")) for r in q("BEGIN; COMMIT")] == [
        ("TransactionStarted", None),
        ("TransactionCommitted", 0),
    ]

    q("BEGIN")
    assert bag(rows(client, "INSERT INTO t VALUES (7, 70) RETURNING pk")) == {(7,): 1}
    [a] = rows(client, "INSERT INTO s (name) VALUES ('a') RETURNING id")
    assert q("UPDATE t SET val = 99 WHERE pk = 1")[0]["count"] == 1
    assert bag(rows(client, "SELECT * FROM t")) == {(1, 99): 1, (7, 70): 1}
    assert bag(rows(client, "SELECT * FROM s")) == {(a.id, "a"): 1}
    assert bag(scanned(client, "t")) == {(1, 10): 1}
    assert bag(scanned(client, "s")) == {}
    assert q("COMMIT")[0]["lsn"] > 0
    assert bag(scanned(client, "t")) == {(1, 99): 1, (7, 70): 1}

    for refused in (
        "UPDATE t SET nope = 1 WHERE pk = 1",
        "INSERT INTO t VALUES (2)",
        "UPDATE t SET val = NULL WHERE pk = 1",
    ):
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


def test_transaction_control_out_of_turn_changes_nothing(client):
    """As in PostgreSQL, a COMMIT or ROLLBACK with no transaction open, and a
    BEGIN inside one, succeed and change nothing. Sent with writes outside a
    transaction, a COMMIT or ROLLBACK closes them: COMMIT lands them, ROLLBACK
    discards them, and the statements after it are a script of their own."""
    q = client.execute_sql
    q("CREATE TABLE t (pk BIGINT NOT NULL PRIMARY KEY, val BIGINT NOT NULL)")
    assert [(r["type"], r.get("lsn")) for r in q("COMMIT; END; ROLLBACK; ABORT")] == [
        ("TransactionCommitted", 0),
        ("TransactionCommitted", 0),
        ("TransactionRolledBack", None),
        ("TransactionRolledBack", None),
    ]

    [inserted, committed] = q("INSERT INTO t VALUES (1, 10); COMMIT")
    assert inserted["count"] == 1 and committed["lsn"] > 0
    q("INSERT INTO t VALUES (2, 20); ROLLBACK; INSERT INTO t VALUES (3, 30)")
    assert bag(scanned(client, "t")) == {(1, 10): 1, (3, 30): 1}

    q("BEGIN; INSERT INTO t VALUES (4, 40); BEGIN; INSERT INTO t VALUES (5, 50)")
    assert bag(scanned(client, "t")) == {(1, 10): 1, (3, 30): 1}
    q("COMMIT")
    assert bag(scanned(client, "t")) == {(1, 10): 1, (3, 30): 1, (4, 40): 1, (5, 50): 1}


def test_statements_sent_together_are_one_transaction(client):
    """Reads and writes sent together outside a transaction are one
    transaction, as in PostgreSQL: a SELECT among them sees the writes before
    it, RETURNING hands back what landed, and a failure anywhere writes none of
    them. A group holding a statement only a transaction refuses — a SELECT of
    a view over a table it writes, or of a table a delete in it cascades into,
    an INSERT into a stream — runs one statement at a time, each written as it
    runs, and so does a group holding DDL."""
    q = client.execute_sql
    q(
        "CREATE TABLE t (pk BIGINT NOT NULL PRIMARY KEY, val BIGINT NOT NULL); "
        "CREATE TABLE s (id SERIAL PRIMARY KEY, name TEXT NOT NULL); "
        "CREATE VIEW vt AS SELECT pk, val FROM t WHERE val > 0; "
        "CREATE VIEW vs AS SELECT id, name FROM s; "
        "CREATE TABLE p (id BIGINT NOT NULL PRIMARY KEY); "
        "CREATE TABLE c (id BIGINT NOT NULL PRIMARY KEY, p_id BIGINT NOT NULL REFERENCES p(id) ON DELETE CASCADE); "
        "CREATE TABLE st (id BIGINT PRIMARY KEY, v BIGINT) WITH (stream = true); "
        "CREATE VIEW vst AS SELECT id, v FROM st"
    )
    q("INSERT INTO t VALUES (1, 10); INSERT INTO p VALUES (1), (2); INSERT INTO c VALUES (10, 1), (20, 2)")

    with pytest.raises(gnitz.GnitzIntegrityError):
        q("INSERT INTO t VALUES (2, 20); SELECT * FROM t; INSERT INTO t VALUES (1, 99)")
    assert bag(scanned(client, "t")) == {(1, 10): 1}

    [ins, sel, upd, sel2] = q(
        "INSERT INTO t VALUES (3, 30); SELECT * FROM t; "
        "UPDATE t SET val = 31 WHERE pk = 3; SELECT val FROM t WHERE pk = 3"
    )
    assert ins["count"] == 1 and upd["count"] == 1
    assert bag(sel["rows"]) == {(1, 10): 1, (3, 30): 1}
    assert bag(sel2["rows"]) == {(31,): 1}
    assert bag(scanned(client, "t")) == {(1, 10): 1, (3, 31): 1}

    [[a], [b]] = [
        list(r["rows"])
        for r in q("INSERT INTO s (name) VALUES ('a') RETURNING id; INSERT INTO s (name) VALUES ('b') RETURNING id")
    ]
    with pytest.raises(gnitz.GnitzError, match="no_such"):
        q("INSERT INTO s (name) VALUES ('x'); SELECT * FROM no_such")
    assert bag(scanned(client, "s")) == {(a.id, "a"): 1, (b.id, "b"): 1}

    [_, view] = q("INSERT INTO t VALUES (4, 40); SELECT * FROM vt")
    assert bag(view["rows"]) == {(1, 10): 1, (3, 31): 1, (4, 40): 1}
    with pytest.raises(gnitz.GnitzIntegrityError):
        q("INSERT INTO t VALUES (5, 50); SELECT * FROM vt; INSERT INTO t VALUES (1, 99)")
    assert bag(scanned(client, "t")) == {(1, 10): 1, (3, 31): 1, (4, 40): 1, (5, 50): 1}

    [ins, view] = q("INSERT INTO s (name) VALUES ('c') RETURNING id; SELECT * FROM vs")
    [c] = list(ins["rows"])
    assert bag(view["rows"]) == bag(scanned(client, "s")) == {(a.id, "a"): 1, (b.id, "b"): 1, (c.id, "c"): 1}

    [_, child] = q("DELETE FROM p WHERE id = 1; SELECT * FROM c")
    assert bag(child["rows"]) == {(20, 2): 1}

    q("INSERT INTO st VALUES (1, 1); INSERT INTO st VALUES (1, 1); SELECT * FROM vst")
    assert bag(rows(client, "SELECT * FROM vst")) == {(1, 1): 2}

    with pytest.raises(gnitz.GnitzIntegrityError):
        q("INSERT INTO t VALUES (6, 60); CREATE TABLE z (pk BIGINT NOT NULL PRIMARY KEY); INSERT INTO t VALUES (1, 99)")
    assert (6, 60) in bag(scanned(client, "t"))
    assert rows(client, "SELECT * FROM z") == []


def test_a_select_the_transaction_cannot_answer_is_refused(client):
    """A view is maintained from committed writes: a SELECT of a view reaching a
    table the transaction has written, a DELETE's cascade included, is refused,
    and the refusal aborts the transaction. A DELETE applies its cascade at
    once, so the tables it reaches read without the rows it took; a delete
    pushed as rows cascades at COMMIT alone, so a SELECT, UPDATE or DELETE
    reading a table it reaches is refused. A view over tables it has not written, a table only a RESTRICT
    reference reaches, and a child of a table it only inserts into read as
    committed."""
    q = client.execute_sql
    q(
        "CREATE TABLE t (pk BIGINT NOT NULL PRIMARY KEY, val BIGINT NOT NULL); "
        "CREATE TABLE u (pk BIGINT NOT NULL PRIMARY KEY, val BIGINT NOT NULL); "
        "CREATE VIEW vt AS SELECT val, COUNT(*) AS n FROM t GROUP BY val; "
        "CREATE VIEW vvt AS SELECT val FROM vt; "
        "CREATE VIEW vu AS SELECT pk, val FROM u WHERE val > 0; "
        "CREATE TABLE p (id BIGINT NOT NULL PRIMARY KEY); "
        "CREATE TABLE c (id BIGINT NOT NULL PRIMARY KEY, p_id BIGINT NOT NULL REFERENCES p(id) ON DELETE CASCADE); "
        "CREATE TABLE gc (id BIGINT NOT NULL PRIMARY KEY, c_id BIGINT NOT NULL REFERENCES c(id) ON DELETE CASCADE); "
        "CREATE TABLE r (id BIGINT NOT NULL PRIMARY KEY, p_id BIGINT NOT NULL REFERENCES p(id)); "
        "CREATE VIEW vgc AS SELECT id, c_id FROM gc"
    )
    q(
        "INSERT INTO t VALUES (1, 10); INSERT INTO u VALUES (1, 1); "
        "INSERT INTO p VALUES (1), (2), (3); INSERT INTO c VALUES (10, 1), (20, 2); "
        "INSERT INTO gc VALUES (100, 10); INSERT INTO r VALUES (7, 3)"
    )

    for view in ("vt", "vvt"):
        q("BEGIN; INSERT INTO t VALUES (2, 20)")
        assert bag(rows(client, "SELECT * FROM vu")) == {(1, 1): 1}
        with pytest.raises(
            gnitz.GnitzRefusedError,
            match=rf"cannot read view '[^']*\.{view}' inside this transaction.*"
            r"this transaction has written '[^']*\.t'",
        ):
            q(f"SELECT * FROM {view}")
        with pytest.raises(gnitz.GnitzRefusedError, match="current transaction is aborted"):
            q("SELECT * FROM t")
        assert [r["type"] for r in q("COMMIT")] == ["TransactionRolledBack"]
    assert bag(rows(client, "SELECT * FROM t")) == {(1, 10): 1}

    q("BEGIN; INSERT INTO p VALUES (4)")
    assert bag(rows(client, "SELECT * FROM c")) == {(10, 1): 1, (20, 2): 1}
    q("DELETE FROM p WHERE id = 1")
    assert bag(rows(client, "SELECT * FROM p")) == {(2,): 1, (3,): 1, (4,): 1}
    assert bag(rows(client, "SELECT * FROM r")) == {(7, 3): 1}
    assert bag(rows(client, "SELECT * FROM c")) == {(20, 2): 1}
    assert bag(rows(client, "SELECT * FROM gc")) == {}
    with pytest.raises(
        gnitz.GnitzRefusedError,
        match=r"cannot read view '[^']*\.vgc' inside this transaction.*"
        r"this transaction has written '[^']*\.gc'",
    ):
        q("SELECT * FROM vgc")
    q("ROLLBACK")

    p_tid, p_schema = client.resolve_table("p")
    for refused, reached in (("c", r"'[^']*\.c'"), ("gc", r"'[^']*\.gc'"), ("vgc", "a table it reads")):
        noun = "view" if refused.startswith("v") else "table"
        with pytest.raises(
            gnitz.GnitzRefusedError,
            match=rf"cannot read {noun} '[^']*\.{refused}' inside this transaction.*"
            rf"a delete pushed to '[^']*\.p' in this transaction cascades to {reached}",
        ):
            with client.transaction() as txn:
                txn.delete(p_tid, p_schema, [1])
                q(f"SELECT * FROM {refused}")
    for statement in ("UPDATE c SET p_id = p_id WHERE id = 10", "DELETE FROM c WHERE id = 10"):
        with pytest.raises(
            gnitz.GnitzRefusedError,
            match=r"cannot read table '[^']*\.c' inside this transaction.*"
            r"a delete pushed to '[^']*\.p' in this transaction cascades to '[^']*\.c'",
        ):
            with client.transaction() as txn:
                txn.delete(p_tid, p_schema, [1])
                q(statement)
    assert bag(rows(client, "SELECT * FROM c")) == {(10, 1): 1, (20, 2): 1}


def test_a_refused_commit_commits_nothing_and_closes_the_transaction(client):
    """A key the commit finds taken refuses the whole bundle, the unrelated
    update beside it included, and leaves the connection in autocommit: the
    next write lands at once, where an open transaction would buffer it."""
    client.execute_sql(
        "CREATE TABLE t (pk BIGINT NOT NULL PRIMARY KEY, val BIGINT NOT NULL); INSERT INTO t VALUES (1, 10), (2, 20)"
    )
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
        "CREATE VIEW v AS SELECT a.id AS id, a.x AS x, b.y AS y FROM a JOIN b ON a.id = b.id"
    )
    client.execute_sql(
        "BEGIN; INSERT INTO a VALUES (1, 10); INSERT INTO b VALUES (1, 100); "
        "UPDATE a SET x = x + 1 WHERE id = 1; INSERT INTO a VALUES (2, 20); COMMIT"
    )
    assert [bag(scanned(client, n)) for n in "abv"] == [{(1, 11): 1, (2, 20): 1}, {(1, 100): 1}, {(1, 11, 100): 1}]


# (committed rows of `a`, frames in bundle order, the bags of `a` and `b` after
# the commit — or None where the bundle is refused, both keeping what they
# held). A frame is `(table, rows, mode)`: `(pk, val, weight)` rows pushed in
# that conflict mode, or keys for `delete`.
_BUNDLES = {
    "an error-mode insert of a committed key aborts the sibling table": (
        [(1, 10)],
        [("b", [(9, 90, 1)], "update"), ("a", [(1, 99, 1)], "error")],
        None,
    ),
    "delete then error-mode insert is the replace idiom": (
        [(1, 10)],
        [("a", [1], "delete"), ("a", [(1, 20, 1)], "error")],
        ({(1, 20): 1}, {}),
    ),
    "an error-mode insert sees an earlier frame's insert of its key": (
        [],
        [("a", [(1, 10, 1)], "update"), ("a", [(1, 20, 1)], "error")],
        None,
    ),
    "a blind delete leaves an uncommitted key free for an error-mode insert": (
        [],
        [("a", [5], "delete"), ("a", [(5, 50, 1)], "error")],
        ({(5, 50): 1}, {}),
    ),
    "an error-mode frame's own delete does not hide its insert of a committed key": (
        [(1, 10)],
        [("a", [(1, 99, 1), (1, 98, -1)], "error")],
        None,
    ),
    "an error-mode frame may delete a key and re-insert it": (
        [(1, 10)],
        [("a", [(1, 98, -1), (1, 20, 1)], "error")],
        ({(1, 20): 1}, {}),
    ),
    "an error-mode re-insert after its own delete is no duplicate": (
        [],
        [("a", [(1, 10, 1), (1, 10, -1), (1, 20, 1)], "error")],
        ({(1, 20): 1}, {}),
    ),
    "an error-mode frame's own delete does not hide an earlier frame's insert": (
        [],
        [("a", [(1, 10, 1)], "update"), ("a", [(1, 20, 1), (1, 20, -1)], "error")],
        None,
    ),
    "an error-mode row at weight 2 is a duplicate": ([], [("a", [(1, 10, 2)], "error")], None),
    "a weight-0 row is no row": (
        [],
        [("a", [(1, 10, 1), (2, 20, 0)], "update"), ("b", [(3, 30, 1)], "update")],
        ({(1, 10): 1}, {(3, 30): 1}),
    ),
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
        (dict.fromkeys(committed, 1), {}) if after is None else after
    )


def test_a_bundle_the_sal_cannot_hold_rolls_back_whole(own_server):
    """Each family fits the 16 MiB SAL alone, the two together do not: the
    second one's refusal takes back the first, already laid out, and the SAL is
    left able to commit the next write. No log of that size holds the bundle,
    so it is refused as a request no retry fits, not as a full log."""
    schema = gnitz.Schema(
        [gnitz.ColumnDef("pk", gnitz.TypeCode.U64), gnitz.ColumnDef("pad", gnitz.TypeCode.STRING)], [0]
    )
    pad = "x" * 8_000

    def wide(n):  # ~10 MB of rows
        return gnitz.ZSetBatch(schema).extend([{"pk": i, "pad": pad} for i in range(n)])

    with gnitz.connect(
        own_server.start(
            extra_env={"GNITZ_SAL_BYTES": str(16 * 1024 * 1024), "GNITZ_CHECKPOINT_BYTES": str(15 * 1024 * 1024)}
        ).target
    ) as client:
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
    schema = gnitz.Schema(
        [gnitz.ColumnDef("pk", gnitz.TypeCode.U64), gnitz.ColumnDef("pad", gnitz.TypeCode.STRING)], [0]
    )
    pad, pushes, per_push = "x" * 8_000, 8, 340
    target = own_server.start(
        extra_env={"GNITZ_SAL_BYTES": str(16 * 1024 * 1024), "GNITZ_CHECKPOINT_BYTES": str(16 * 1024 * 1024)}
    ).target
    with gnitz.connect(target) as client:
        tid = client.create_table("t", schema)

    def push(n):
        with gnitz.connect(target) as c:
            c.push(
                tid,
                gnitz.ZSetBatch(schema).extend(
                    [{"pk": i, "pad": pad} for i in range(n * per_push, (n + 1) * per_push)]
                ),
            )

    if concurrent:
        with ThreadPoolExecutor(pushes) as pool:
            list(pool.map(push, range(pushes)))
    else:
        for n in range(pushes):
            push(n)
    with gnitz.connect(target) as client:
        assert bag(scanned(client, "t")) == {(i, pad): 1 for i in range(pushes * per_push)}


def test_a_savepoint_rolls_back_part_of_a_transaction(client):
    """SAVEPOINT, ROLLBACK TO and RELEASE as PostgreSQL has them: a statement
    that fails after a savepoint aborts the transaction, ROLLBACK TO discards
    the writes since the savepoint and ends the abort, and COMMIT lands the
    rest. Outside a transaction each is refused, and inside one an unknown name
    aborts it."""
    q = client.execute_sql
    q("CREATE TABLE t (pk BIGINT NOT NULL PRIMARY KEY, val BIGINT NOT NULL); INSERT INTO t VALUES (1, 10)")
    for sql, what in (
        ("SAVEPOINT s", "SAVEPOINT"),
        ("RELEASE s", "RELEASE SAVEPOINT"),
        ("ROLLBACK TO s", "ROLLBACK TO SAVEPOINT"),
    ):
        with pytest.raises(gnitz.GnitzRefusedError, match=f"{what} can only be used in transaction blocks"):
            q(sql)

    assert [r["type"] for r in q("BEGIN; INSERT INTO t VALUES (2, 20); SAVEPOINT s")] == [
        "TransactionStarted",
        "RowsAffected",
        "Savepoint",
    ]
    q("INSERT INTO t VALUES (6, 60)")
    with pytest.raises(gnitz.GnitzRefusedError, match="nope"):
        q("UPDATE t SET nope = 1 WHERE pk = 1")
    with pytest.raises(gnitz.GnitzRefusedError, match="current transaction is aborted"):
        q("INSERT INTO t VALUES (3, 30)")
    q("ROLLBACK TO SAVEPOINT s; INSERT INTO t VALUES (3, 30); UPDATE t SET val = val + 1 WHERE pk = 1")
    q("SAVEPOINT s2; INSERT INTO t VALUES (4, 40); RELEASE SAVEPOINT s2")
    with pytest.raises(gnitz.GnitzRefusedError, match='savepoint "s2" does not exist'):
        q("ROLLBACK TO s2")
    with pytest.raises(gnitz.GnitzRefusedError, match="current transaction is aborted"):
        q("RELEASE s")
    q("ROLLBACK TO s; INSERT INTO t VALUES (5, 50)")
    assert q("COMMIT")[0]["type"] == "TransactionCommitted"
    assert bag(scanned(client, "t")) == {(1, 10): 1, (2, 20): 1, (5, 50): 1}


def test_an_insert_under_a_savepoint_refuses_a_held_key_at_once(client):
    """Under a savepoint a duplicate key fails its INSERT at the statement, with
    COMMIT's message and class — a committed key, the transaction's own insert,
    a key the VALUES repeat — so ROLLBACK TO, or a nested `transaction()`
    block, recovers from it; a key the transaction deleted is free again.
    Without a savepoint the INSERT is buffered and COMMIT refuses it."""
    q = client.execute_sql
    q("CREATE TABLE t (pk BIGINT NOT NULL PRIMARY KEY, val BIGINT NOT NULL); INSERT INTO t VALUES (1, 10)")
    dup = re.escape(f'duplicate key value violates unique constraint "{client.schema}_t_pkey": ')
    q("BEGIN; INSERT INTO t VALUES (2, 20); SAVEPOINT s")
    for sql, what in (
        ("INSERT INTO t VALUES (3, 30), (1, 11)", r"Key \(pk\)=\(1\) already exists"),
        ("INSERT INTO t VALUES (2, 21) RETURNING pk", r"Key \(pk\)=\(2\) already exists"),
        ("INSERT INTO t VALUES (3, 30), (3, 31)", r"Batch contains multiple rows with key \(pk\)=\(3\)"),
    ):
        with pytest.raises(gnitz.GnitzIntegrityError, match=dup + what):
            q(sql)
        with pytest.raises(gnitz.GnitzRefusedError, match="current transaction is aborted"):
            q("INSERT INTO t VALUES (4, 40)")
        q("ROLLBACK TO s")
    q("DELETE FROM t WHERE pk = 1; INSERT INTO t VALUES (1, 12), (3, 30)")
    with pytest.raises(gnitz.GnitzIntegrityError):
        with client.transaction():
            q("INSERT INTO t VALUES (4, 40)")
            q("INSERT INTO t VALUES (3, 31)")
    q("INSERT INTO t VALUES (5, 50); COMMIT")
    assert bag(scanned(client, "t")) == {(1, 12): 1, (2, 20): 1, (3, 30): 1, (5, 50): 1}

    q("BEGIN; INSERT INTO t VALUES (1, 13)")
    with pytest.raises(gnitz.GnitzIntegrityError, match=dup + r"Key \(pk\)=\(1\) already exists"):
        q("COMMIT")
    assert bag(scanned(client, "t")) == {(1, 12): 1, (2, 20): 1, (3, 30): 1, (5, 50): 1}


def test_a_transactions_foreign_key_is_checked_at_commit(client):
    """Inside a transaction an orphan child row is buffered, savepoint or not,
    and COMMIT refuses it, writing nothing; a ROLLBACK TO a savepoint before
    it discards it, and the COMMIT lands the rest."""
    q = client.execute_sql
    q(
        "CREATE TABLE parent (id BIGINT NOT NULL PRIMARY KEY); "
        "CREATE TABLE child (id BIGINT NOT NULL PRIMARY KEY, p BIGINT REFERENCES parent(id)); "
        "INSERT INTO parent VALUES (1), (2); INSERT INTO child VALUES (1, 1)"
    )
    q("BEGIN; SAVEPOINT s")
    for orphaning in ("INSERT INTO child VALUES (2, 9)", "DELETE FROM parent WHERE id = 1"):
        q(orphaning)
        q("ROLLBACK TO s")
    q("INSERT INTO child VALUES (2, 2); COMMIT")
    assert bag(scanned(client, "child")) == {(1, 1): 1, (2, 2): 1}

    q("BEGIN; SAVEPOINT s; INSERT INTO child VALUES (3, 9); RELEASE s")
    with pytest.raises(gnitz.GnitzIntegrityError):
        q("COMMIT")
    assert bag(scanned(client, "child")) == {(1, 1): 1, (2, 2): 1}


def test_a_nested_block_is_a_savepoint(client):
    """A `transaction()` block inside another is a savepoint of the open
    transaction: a clean exit keeps its writes for the outer commit, and an
    exception, a refused statement among them, discards only its own writes and
    leaves the transaction open, no longer aborted."""
    tid = client.create_table("t", KV)
    client.push(tid, kv((1, 10)))
    with client.transaction():
        client.push(tid, kv((2, 20)))
        with client.transaction():
            client.push(tid, kv((3, 30)))
        with pytest.raises(gnitz.GnitzRefusedError, match="nope"):
            with client.transaction():
                client.push(tid, kv((4, 40)))
                client.execute_sql("UPDATE t SET nope = 1 WHERE pk = 1")
        with pytest.raises(RuntimeError, match="boom"):
            with client.transaction():
                client.execute_sql("INSERT INTO t VALUES (5, 50)")
                with client.transaction():
                    client.push(tid, kv((6, 60)))
                raise RuntimeError("boom")
        assert bag(scanned(client, "t")) == {(1, 10): 1}, "a read sees no buffered write"
    assert bag(scanned(client, "t")) == {(1, 10): 1, (2, 20): 1, (3, 30): 1}


def test_one_block_object_entered_inside_itself_ends_each_block(client):
    """A `transaction()` object entered again inside its own block is a
    savepoint of it, and each exit ends the block its entry began: the outer
    exit releases its own savepoint, not the transaction around it."""
    tid = client.create_table("t", KV)
    txn = client.transaction()
    with client.transaction():
        with txn:
            client.push(tid, kv((1, 10)))
            with txn:
                client.push(tid, kv((2, 20)))
        assert bag(scanned(client, "t")) == {}, "still buffered"
    assert bag(scanned(client, "t")) == {(1, 10): 1, (2, 20): 1}
