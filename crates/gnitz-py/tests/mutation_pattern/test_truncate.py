"""TRUNCATE: every row of each named table deleted in one write, views
following, and a referenced table emptied only beside what references it."""

import pytest
import gnitz
import _sql
from _read import bag, rows


def _bag(client, sql):
    return bag(rows(client, sql))


def _chain(client, last="RESTRICT"):
    """`a ◄ b ◄ c`, the first edge restricting and the second under `last`,
    with rows on every level."""
    client.execute_sql(
        "CREATE TABLE a (id BIGINT PRIMARY KEY, v BIGINT NOT NULL); "
        "CREATE TABLE b (id BIGINT PRIMARY KEY, a_id BIGINT REFERENCES a(id)); "
        f"CREATE TABLE c (id BIGINT PRIMARY KEY, b_id BIGINT REFERENCES b(id) ON DELETE {last})"
    )
    _sql.insert(client, "a", [(1, 10), (2, 20)])
    _sql.insert(client, "b", [(11, 1), (21, 2)])
    _sql.insert(client, "c", [(111, 11)])


def test_truncate_retracts_every_row_and_views_follow(client):
    client.execute_sql(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, g BIGINT NOT NULL, v BIGINT NOT NULL); "
        "CREATE VIEW per_g AS SELECT g, SUM(v) AS s FROM t GROUP BY g; "
        "CREATE VIEW total AS SELECT COUNT(*) AS n, SUM(v) AS s FROM t"
    )
    _sql.insert(client, "t", [(i, i % 3, i) for i in range(1, 200)])
    assert client.execute_sql("TRUNCATE TABLE t") == [{"type": "Ddl"}]
    assert _bag(client, "SELECT * FROM t") == {}
    assert _bag(client, "SELECT * FROM per_g") == {}
    assert _bag(client, "SELECT * FROM total") == {(0, None): 1}
    # The table takes rows again, under the keys it held.
    _sql.insert(client, "t", [(1, 0, 5)])
    assert _bag(client, "SELECT * FROM per_g") == {(0, 5): 1}


@pytest.mark.parametrize("last", ["RESTRICT", "CASCADE"])
def test_a_referenced_table_is_refused_alone_with_nothing_written(client, last):
    _chain(client, last)
    # Refused whether or not a row references it, and whatever the key's ON
    # DELETE says.
    client.execute_sql("DELETE FROM c")
    with pytest.raises(gnitz.GnitzRefusedError, match="'.*\\.c' references '.*\\.b'.*or use CASCADE"):
        client.execute_sql("TRUNCATE b")
    with pytest.raises(gnitz.GnitzRefusedError, match="'.*\\.b' references '.*\\.a'"):
        client.execute_sql("TRUNCATE a, c")
    assert _bag(client, "SELECT id FROM a") == {(1,): 1, (2,): 1}
    assert _bag(client, "SELECT id FROM b") == {(11,): 1, (21,): 1}


def test_the_whole_chain_is_emptied_listed_or_by_cascade(client):
    _chain(client)
    client.execute_sql("TRUNCATE c, a, b")
    assert [_bag(client, f"SELECT * FROM {t}") for t in "abc"] == [{}, {}, {}]
    _sql.insert(client, "a", [(1, 10)])
    _sql.insert(client, "b", [(11, 1)])
    _sql.insert(client, "c", [(111, 11)])
    # Transitively: `c` references `b`, not `a`.
    client.execute_sql("TRUNCATE a CASCADE")
    assert [_bag(client, f"SELECT * FROM {t}") for t in "abc"] == [{}, {}, {}]


def test_a_truncate_in_a_transaction_reads_its_writes_and_commits_with_them(client):
    client.execute_sql(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT NOT NULL); "
        "CREATE VIEW total AS SELECT COUNT(*) AS n, SUM(v) AS s FROM t"
    )
    _sql.insert(client, "t", [(1, 10), (2, 20)])
    client.execute_sql("BEGIN; INSERT INTO t VALUES (3, 30); TRUNCATE t; ROLLBACK")
    assert _bag(client, "SELECT * FROM total") == {(2, 30): 1}
    client.execute_sql("BEGIN; INSERT INTO t VALUES (3, 30); TRUNCATE t; INSERT INTO t VALUES (4, 40); COMMIT")
    assert _bag(client, "SELECT * FROM t") == {(4, 40): 1}
    assert _bag(client, "SELECT * FROM total") == {(1, 40): 1}


def test_only_a_base_table_is_truncated(client):
    client.execute_sql(
        "CREATE TABLE s (id BIGINT PRIMARY KEY, v BIGINT) WITH (stream = true); "
        "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT); "
        "CREATE VIEW w AS SELECT id, v FROM t"
    )
    for name, what in [("s", "a stream"), ("w", "a view")]:
        with pytest.raises(gnitz.GnitzRefusedError, match=f"'{name}' is {what}; TRUNCATE requires a base table"):
            client.execute_sql(f"TRUNCATE {name}")
    with pytest.raises(gnitz.GnitzRefusedError, match="RESTART IDENTITY"):
        client.execute_sql("TRUNCATE t RESTART IDENTITY")


def test_a_refused_truncate_in_a_transaction_writes_nothing(client, peer):
    """A TRUNCATE refused on its second table aborts the transaction, and the
    COMMIT that rolls it back keeps the first table's rows."""
    client.execute_sql(
        "CREATE TABLE a (id BIGINT PRIMARY KEY, v BIGINT NOT NULL); "
        "CREATE TABLE b (id BIGINT PRIMARY KEY, v BIGINT NOT NULL)"
    )
    _sql.insert(client, "a", [(1, 10)])
    client.execute_sql("BEGIN")
    # Both descriptors kept, so the TRUNCATE plans without asking the server.
    client.execute_sql("DELETE FROM a WHERE id = 0; DELETE FROM b WHERE id = 0")
    peer().execute_sql("DROP TABLE b")
    with pytest.raises(gnitz.GnitzNotFoundError, match="'b' not found"):
        client.execute_sql("TRUNCATE a, b")
    assert [r["type"] for r in client.execute_sql("COMMIT")] == ["TransactionRolledBack"]
    assert _bag(client, "SELECT * FROM a") == {(1, 10): 1}
