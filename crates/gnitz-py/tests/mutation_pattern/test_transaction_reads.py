"""A SELECT inside a transaction reads the transaction's own writes, as in
PostgreSQL: the committed rows of every key it has not written, and its own
last write of every key it has.

Each read is held against the same SELECT over a twin table that took the same
writes committed, weight for weight — and, where the result's order is the
thing under test, as a sequence. The writes are chosen so each query's answer
differs from the committed state's, which is what makes the comparison bite.
"""

import pytest
from _read import bag, ordered, rows, scanned
from _sql import insert


def _txn_matches_twin(client, ddl, base, writes, queries):
    """`ddl` creates table `{r}`, created as `t` and as its twin `u`; both hold
    `base`. `writes` run committed against `u`, then inside a transaction against
    `t`: each of `queries` then reads `t` as `u` reads, and after a ROLLBACK as
    it read before the transaction."""
    q = client.execute_sql
    for r in "tu":
        q(ddl.format(r=r))
        insert(client, r, base)
    for w in writes:
        q(w.format(r="u"))
    before = {s: bag(rows(client, s.format(r="t"))) for s in queries}
    q("BEGIN")
    for w in writes:
        q(w.format(r="t"))
    for s in queries:
        got, want = rows(client, s.format(r="t")), rows(client, s.format(r="u"))
        assert want, f"{s}: the twin read is empty, so it tests nothing"
        assert bag(got) == bag(want), s
        assert bag(got) != before[s] or "LIMIT" in s, f"{s}: the writes do not change it"
        if "ORDER BY" in s:
            assert ordered(got) == ordered(want), s
    q("ROLLBACK")
    for s in queries:
        assert bag(rows(client, s.format(r="t"))) == before[s], s


# `grp = pk % 3`, `val = pk * 10`, over pk 1..60.
_KV = "CREATE TABLE {r} (pk BIGINT NOT NULL PRIMARY KEY, grp BIGINT NOT NULL, val BIGINT NOT NULL)"
_KV_ROWS = [(pk, pk % 3, pk * 10) for pk in range(1, 61)]
_KV_WRITES = [
    "INSERT INTO {r} VALUES (61, 0, 5), (62, 1, 900), (70, 2, 15)",
    "UPDATE {r} SET val = 1000 WHERE pk = 3",
    "UPDATE {r} SET grp = 2 WHERE pk = 4",
    # The smallest val, the largest val of grp 2 and of all, and a row inserted
    # in this transaction.
    "DELETE FROM {r} WHERE pk IN (1, 59, 60, 70)",
    "UPDATE {r} SET val = val + 1 WHERE pk BETWEEN 30 AND 33",
    # A delete, then a re-insert of the key.
    "DELETE FROM {r} WHERE pk = 9",
    "INSERT INTO {r} VALUES (9, 1, 95)",
]


@pytest.mark.parametrize(
    "query",
    [
        "SELECT * FROM {r}",
        "SELECT * FROM {r} WHERE pk IN (1, 3, 4, 5, 61, 70, 99)",
        "SELECT * FROM {r} WHERE pk = 62",
        "SELECT * FROM {r} WHERE pk = 3",
        "SELECT * FROM {r} WHERE pk BETWEEN 2 AND 61",
        "SELECT * FROM {r} WHERE pk > 55",
        "SELECT pk, val FROM {r} WHERE val > 300 AND grp = 0",
        "SELECT pk, val * 2 AS twice FROM {r} WHERE grp = 2",
        "SELECT * FROM {r} ORDER BY val DESC, pk LIMIT 3",
        "SELECT * FROM {r} ORDER BY val, pk LIMIT 3 OFFSET 1",
        "SELECT pk FROM {r} ORDER BY pk LIMIT 2",
        "SELECT pk FROM {r} ORDER BY pk DESC LIMIT 2",
        "SELECT pk, val FROM {r} WHERE grp = 1 ORDER BY val DESC LIMIT 4",
        "SELECT COUNT(*) AS n FROM {r}",
        "SELECT COUNT(*) AS n, SUM(val) AS s, MIN(val) AS lo, MAX(val) AS hi FROM {r}",
        "SELECT grp, COUNT(*) AS n, SUM(val) AS s, MIN(val) AS lo, MAX(val) AS hi FROM {r} GROUP BY grp",
        "SELECT grp, MAX(val) AS hi FROM {r} WHERE pk < 62 GROUP BY grp ORDER BY grp LIMIT 2",
        "SELECT COUNT(*) AS n FROM {r} WHERE pk BETWEEN 1 AND 4",
        # Every key the bound names is deleted in the transaction: no server is
        # asked, and the global fold still answers its one row.
        "SELECT COUNT(*) AS n, SUM(val) AS s FROM {r} WHERE pk IN (1, 59)",
        "SELECT DISTINCT grp FROM {r} WHERE pk IN (1, 4, 60, 70)",
    ],
)
def test_a_select_in_a_transaction_reads_its_writes(client, query):
    _txn_matches_twin(client, _KV, _KV_ROWS, _KV_WRITES, [query])


def test_a_compound_key_reads_by_its_whole_key(client):
    """Buffered keys that share their first column with committed ones: only the
    whole key decides which side answers a row."""
    _txn_matches_twin(
        client,
        "CREATE TABLE {r} (a BIGINT NOT NULL, b INT NOT NULL, v BIGINT NOT NULL, PRIMARY KEY (a, b))",
        [(a, b, a * 100 + b) for a in range(-3, 4) for b in range(4)],
        [
            "INSERT INTO {r} VALUES (1, 9, 0), (-4, 0, 7)",
            "UPDATE {r} SET v = -1 WHERE a = 2 AND b = 1",
            "DELETE FROM {r} WHERE a = -3 OR (a = 0 AND b = 3)",
        ],
        [
            "SELECT * FROM {r}",
            "SELECT * FROM {r} WHERE a = 2",
            "SELECT * FROM {r} WHERE a = 0 AND b IN (2, 3)",
            "SELECT * FROM {r} WHERE a BETWEEN -4 AND 0",
            "SELECT a, COUNT(*) AS n, MIN(v) AS lo FROM {r} GROUP BY a",
            "SELECT * FROM {r} ORDER BY v LIMIT 5",
        ],
    )


def test_a_wide_key_reads_by_its_whole_key(client):
    """A key past 16 bytes: a UUID beside an integer."""
    uuids = [f"00000000-0000-4000-8000-{i:012x}" for i in range(4)]
    _txn_matches_twin(
        client,
        "CREATE TABLE {r} (id UUID NOT NULL, n BIGINT NOT NULL, v BIGINT NOT NULL, PRIMARY KEY (id, n))",
        [(u, n, i * 10 + n) for i, u in enumerate(uuids) for n in range(3)],
        [
            f"INSERT INTO {{r}} VALUES ('{uuids[1]}', 7, 0)",
            f"UPDATE {{r}} SET v = 99 WHERE id = '{uuids[2]}' AND n = 0",
            f"DELETE FROM {{r}} WHERE id = '{uuids[0]}'",
        ],
        [
            "SELECT * FROM {r}",
            f"SELECT n, v FROM {{r}} WHERE id = '{uuids[1]}'",
            "SELECT COUNT(*) AS c, SUM(v) AS s FROM {r}",
        ],
    )


def test_a_select_sees_an_insert_update_and_delete_and_commit_lands_them(client):
    """The plain case end to end, against the values PostgreSQL returns; a scan
    is no SELECT and reads committed rows only."""
    q = client.execute_sql
    q(
        "CREATE TABLE t (pk BIGINT NOT NULL PRIMARY KEY, val BIGINT NOT NULL); "
        "CREATE TABLE other (pk BIGINT NOT NULL PRIMARY KEY, val BIGINT NOT NULL); "
        "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30); INSERT INTO other VALUES (1, 1)"
    )
    q("BEGIN; INSERT INTO t VALUES (4, 40); UPDATE t SET val = 21 WHERE pk = 2; DELETE FROM t WHERE pk = 3")
    assert bag(rows(client, "SELECT * FROM t")) == {(1, 10): 1, (2, 21): 1, (4, 40): 1}
    assert bag(rows(client, "SELECT COUNT(*) AS n, MAX(val) AS hi FROM t")) == {(3, 40): 1}
    assert bag(rows(client, "SELECT * FROM other")) == {(1, 1): 1}
    assert bag(scanned(client, "t")) == {(1, 10): 1, (2, 20): 1, (3, 30): 1}
    q("COMMIT")
    assert bag(rows(client, "SELECT * FROM t")) == {(1, 10): 1, (2, 21): 1, (4, 40): 1}


def test_a_row_the_transaction_overwrote_raises_nothing(client):
    """A committed row whose key the transaction rewrote is not read, so an
    expression that would raise over it raises nothing, as in PostgreSQL."""
    q = client.execute_sql
    q("CREATE TABLE t (pk BIGINT NOT NULL PRIMARY KEY, val BIGINT NOT NULL); INSERT INTO t VALUES (1, 0), (2, 5)")
    q("BEGIN; UPDATE t SET val = 2 WHERE pk = 1")
    assert bag(rows(client, "SELECT pk FROM t WHERE 10 / val > 1")) == {(1,): 1, (2,): 1}
    assert bag(rows(client, "SELECT pk, 10 / val AS q FROM t")) == {(1, 5): 1, (2, 2): 1}
    q("ROLLBACK")
