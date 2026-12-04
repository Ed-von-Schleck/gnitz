"""SELECT ... FOR UPDATE: inside a transaction the rows a read returns are
locked, so a commit by another connection to one of them after the read
refuses the transaction's COMMIT, and the transaction's own COMMIT refuses
another one that read them before it. Nothing waits: a lock is checked at
COMMIT. Outside a transaction it is a plain read, as PostgreSQL releases the
lock at once.
"""

import gnitz
import pytest
from _read import bag, rows, scanned


@pytest.fixture
def acct(client):
    """`acct(id, bal)` at (1, 100), (2, 200), (3, 300), and `total`, their sum."""
    client.execute_sql(
        "CREATE TABLE acct (id BIGINT NOT NULL PRIMARY KEY, bal BIGINT NOT NULL); "
        "CREATE VIEW total AS SELECT SUM(bal) AS s FROM acct; "
        "INSERT INTO acct VALUES (1, 100), (2, 200), (3, 300)"
    )


@pytest.mark.parametrize("lock", [" FOR UPDATE", ""], ids=["for-update", "plain"])
def test_for_update_prevents_a_lost_update(acct, peer, lock):
    """A reads a balance, B withdraws 50 from it, then A writes the balance it
    computed from its read. Under a plain SELECT A's write lands over B's, as
    under PostgreSQL's READ COMMITTED; under FOR UPDATE A's COMMIT is refused,
    nothing of it lands, and A run again reads B's withdrawal."""
    a, b = peer(), peer()
    a.execute_sql("BEGIN")
    assert bag(rows(a, f"SELECT bal FROM acct WHERE id = 1{lock}")) == {(100,): 1}
    b.execute_sql("UPDATE acct SET bal = bal - 50 WHERE id = 1")
    a.execute_sql("UPDATE acct SET bal = 90 WHERE id = 1")
    if not lock:
        a.execute_sql("COMMIT")
        assert bag(scanned(a, "acct")) == {(1, 90): 1, (2, 200): 1, (3, 300): 1}
        return
    with pytest.raises(gnitz.GnitzConflictError, match="written after the read"):
        a.execute_sql("COMMIT")
    assert bag(scanned(a, "acct")) == {(1, 50): 1, (2, 200): 1, (3, 300): 1}
    a.execute_sql("BEGIN")
    assert bag(rows(a, "SELECT bal FROM acct WHERE id = 1 FOR UPDATE")) == {(50,): 1}
    a.execute_sql("UPDATE acct SET bal = 40 WHERE id = 1")
    a.execute_sql("COMMIT")
    assert bag(scanned(a, "acct")) == {(1, 40): 1, (2, 200): 1, (3, 300): 1}
    assert bag(rows(a, "SELECT s FROM total")) == {(540,): 1}


@pytest.mark.parametrize(
    "written, refused", [(3, True), (2, False), (4, False)], ids=["returned-row", "unreturned-row", "inserted-row"]
)
def test_a_limit_locks_only_the_rows_it_returns(acct, peer, written, refused):
    """`ORDER BY bal DESC LIMIT 1` returns and locks row 3 alone, its key
    projected away. A commit to row 3 after the read refuses A's COMMIT; one to
    row 2, which the WHERE matched but the LIMIT cut, or to a row inserted
    after the read, does not."""
    a, b = peer(), peer()
    a.execute_sql("BEGIN")
    got = rows(a, "SELECT bal FROM acct ORDER BY bal DESC LIMIT 1 FOR UPDATE")
    assert bag(got) == {(300,): 1}
    b.execute_sql(f"INSERT INTO acct VALUES ({written}, 7) ON CONFLICT (id) DO UPDATE SET bal = 7")
    if refused:
        with pytest.raises(gnitz.GnitzConflictError):
            a.execute_sql("COMMIT")
    else:
        a.execute_sql("COMMIT")
    bal = {1: 100, 2: 200, 3: 300, written: 7}
    assert bag(scanned(a, "acct")) == {(k, v): 1 for k, v in sorted(bal.items())}


@pytest.mark.parametrize(
    "written, refused", [(1, True), (2, True), (3, False)], ids=["skipped-row", "returned-row", "unreached-row"]
)
def test_an_offset_locks_the_rows_it_skips(acct, peer, written, refused):
    """`ORDER BY bal LIMIT 1 OFFSET 1` returns row 2 and, as in PostgreSQL,
    locks row 1 it skipped too; row 3, past the slice, is not locked."""
    a, b = peer(), peer()
    a.execute_sql("BEGIN")
    assert bag(rows(a, "SELECT id FROM acct ORDER BY bal LIMIT 1 OFFSET 1 FOR UPDATE")) == {(2,): 1}
    b.execute_sql(f"UPDATE acct SET bal = 7 WHERE id = {written}")
    if refused:
        with pytest.raises(gnitz.GnitzConflictError):
            a.execute_sql("COMMIT")
    else:
        a.execute_sql("COMMIT")


def test_a_committed_lock_refuses_an_earlier_read(acct, peer):
    """B's UPDATE reads row 1 inside its transaction, then A locks row 1 and
    commits writing nothing else: B's COMMIT is refused, and the lock left the
    table and the view over it as they were."""
    a, b = peer(), peer()
    b.execute_sql("BEGIN")
    b.execute_sql("UPDATE acct SET bal = bal + 1 WHERE id = 1")
    a.execute_sql("BEGIN")
    assert bag(rows(a, "SELECT * FROM acct WHERE id = 1 FOR UPDATE")) == {(1, 100): 1}
    a.execute_sql("COMMIT")
    with pytest.raises(gnitz.GnitzConflictError):
        b.execute_sql("COMMIT")
    assert bag(scanned(a, "acct")) == {(1, 100): 1, (2, 200): 1, (3, 300): 1}
    assert bag(rows(a, "SELECT s FROM total")) == {(600,): 1}


def test_outside_a_transaction_it_is_a_plain_read(acct, peer):
    """In autocommit FOR UPDATE reads, writes nothing, and holds nothing: B's
    commit to the row it returned conflicts with nothing A does next."""
    a, b = peer(), peer()
    assert bag(rows(a, "SELECT bal FROM acct WHERE id = 2 FOR UPDATE")) == {(200,): 1}
    b.execute_sql("UPDATE acct SET bal = 0 WHERE id = 2")
    a.execute_sql("UPDATE acct SET bal = bal + 1 WHERE id = 2")
    assert bag(scanned(a, "acct")) == {(1, 100): 1, (2, 1): 1, (3, 300): 1}


def test_a_row_the_transaction_wrote_reads_back_locked_by_its_write(acct, peer):
    """A row the transaction inserted is returned from its own writes; a lock
    of it adds nothing to commit, and the insert lands."""
    a = peer()
    a.execute_sql("BEGIN")
    a.execute_sql("INSERT INTO acct VALUES (4, 400)")
    assert bag(rows(a, "SELECT * FROM acct WHERE id >= 3 FOR UPDATE")) == {(3, 300): 1, (4, 400): 1}
    a.execute_sql("COMMIT")
    assert bag(scanned(a, "acct")) == {(1, 100): 1, (2, 200): 1, (3, 300): 1, (4, 400): 1}


@pytest.mark.parametrize(
    "sql, match",
    [
        ("SELECT * FROM acct FOR SHARE", "FOR SHARE is not supported"),
        ("SELECT * FROM acct FOR UPDATE NOWAIT", "FOR UPDATE NOWAIT is not supported"),
        ("SELECT * FROM acct FOR UPDATE SKIP LOCKED", "FOR UPDATE SKIP LOCKED is not supported"),
        ("SELECT * FROM acct FOR UPDATE OF total", 'relation "total" in FOR UPDATE clause not found'),
        ("SELECT * FROM total FOR UPDATE", 'cannot lock rows in view "total"'),
        ("SELECT SUM(bal) FROM acct FOR UPDATE", "not allowed with aggregate functions"),
        ("SELECT DISTINCT bal FROM acct FOR UPDATE", "not allowed with DISTINCT clause"),
        ("SELECT bal FROM acct GROUP BY bal FOR UPDATE", "not allowed with GROUP BY clause"),
        ("CREATE VIEW v AS SELECT id FROM acct FOR UPDATE", "FOR UPDATE/SHARE is not supported"),
    ],
    ids=["share", "nowait", "skip-locked", "of-other", "view", "aggregate", "distinct", "group-by", "in-a-view-body"],
)
def test_a_lock_it_cannot_take_is_refused(acct, client, sql, match):
    """A lock this planner does not take is refused before anything is read,
    inside a transaction or out, which it then aborts as any failed statement;
    a view body, which no transaction may create, is refused outside one."""
    with pytest.raises(gnitz.GnitzRefusedError, match=match):
        client.execute_sql(sql)
    if sql.startswith("CREATE"):
        return
    client.execute_sql("BEGIN")
    with pytest.raises(gnitz.GnitzRefusedError, match=match):
        client.execute_sql(sql)
    client.execute_sql("ROLLBACK")
