"""An expression with no value for a row: refused where a client waits, NULL in a view.

PostgreSQL raises a division by zero, an integer out of range or a cast its
target cannot hold. gnitz does the same wherever the statement is answered to
the client that sent it — a plain SELECT, an INSERT or an UPDATE, which then
writes nothing — and makes the value NULL in a view, which is maintained after
the write that changed it was acknowledged. Only what a query evaluates counts:
a CASE branch not taken, or an AND already false, raises nothing, however every
row's lanes are computed underneath.

A SUM over a 64-bit column is exact, carried as a 128-bit sum, so one past BIGINT
in a view is NULL and comes back to its value once a retraction brings it in
range, and an exact number compared, joined or united with one of another scale
is never scaled into an overflow.

Run with GNITZ_WORKERS=4: a refusal of a read comes from whichever worker meets
the row, and names none.
"""

from decimal import Decimal as D

import gnitz
import pytest
from _read import bag, rows, scanned

MIN, MAX = -(2**63), 2**63 - 1
BIG = 9_000_000_000_000_000_000
# The largest DECIMAL(18, 2) an i64 holds, and one ten times a scale-3 one has none for.
DMAX = D("92233720368547758.07")


@pytest.fixture
def e(client):
    """`e(id, i, z, d, u)`: one row whose every expression below has a value,
    and one per expression that has none."""
    client.execute_sql(
        "CREATE TABLE e (id BIGINT NOT NULL PRIMARY KEY, i BIGINT NOT NULL, z BIGINT NOT NULL, "
        "d DECIMAL(18, 2) NOT NULL, u BIGINT UNSIGNED NOT NULL); "
        f"INSERT INTO e VALUES (1, 6, 3, 1.50, 7), (2, {MIN}, 0, {DMAX}, {2**64 - 1}), "
        f"(3, {BIG}, -1, 90000000000000000.00, 0)"
    )
    return client


# Each expression's error on rows 2 and 3, as PostgreSQL names it.
_FAILING = [
    ("i * 2", "integer out of range"),
    ("i + i", "integer out of range"),
    ("-i", "integer out of range"),
    ("ABS(i)", "integer out of range"),
    ("i / z", "division by zero"),
    ("i % z", "division by zero"),
    ("d * 10", "integer out of range"),
    ("CAST(d AS DECIMAL(18, 3))", "integer out of range"),
    ("u + 1", "integer out of range"),
    ("CAST(i AS INT)", "value out of range"),
]


@pytest.mark.parametrize("expr,msg", _FAILING, ids=[x for x, _ in _FAILING])
def test_a_plain_select_refuses_an_expression_with_no_value(e, expr, msg):
    """Projected or in the WHERE, the error refuses the read and names no worker;
    over the row where the expression has a value, the read answers."""
    for q in (f"SELECT id, {expr} AS v FROM e", f"SELECT id FROM e WHERE {expr} IS NOT NULL"):
        with pytest.raises(gnitz.GnitzDataError) as err:
            rows(e, q)
        assert str(err.value) == msg, q
    assert len(rows(e, f"SELECT id, {expr} AS v FROM e WHERE id = 1")) == 1


def test_only_what_a_query_evaluates_raises(e):
    """A CASE branch not taken and an AND already false raise nothing; an OR
    already true neither. An IS NULL reads the value it tests, so it raises."""
    assert bag(rows(e, "SELECT id, CASE WHEN z <> 0 THEN i / z END AS q FROM e WHERE id <> 3"), "id", "q") == {
        (1, 2): 1,
        (2, None): 1,
    }
    assert bag(rows(e, "SELECT id FROM e WHERE z <> 0 AND i / z > 1"), "id") == {(1,): 1}
    assert bag(rows(e, "SELECT id FROM e WHERE z = 0 OR i / z > 1"), "id") == {(1,): 1, (2,): 1}
    with pytest.raises(gnitz.GnitzDataError, match="division by zero"):
        rows(e, "SELECT id FROM e WHERE i / z IS NULL")


def test_a_view_reads_null_where_a_plain_select_is_refused(e):
    """The same expressions in a view are NULL on the rows that have no value,
    and the view follows the rows as they change."""
    exprs = [x for x, _ in _FAILING]
    items = ", ".join(f"{x} AS v{k}" for k, x in enumerate(exprs))
    e.execute_sql(f"CREATE VIEW ev AS SELECT id, {items} FROM e")
    cols = [f"v{k}" for k in range(len(exprs))]
    got = bag(scanned(e, "ev"), "id", *cols)
    assert {k[0]: k[1:] for k in got}[2] == (None,) * len(exprs)
    assert {k[0]: k[1:] for k in got}[1] == (12, 12, -6, 6, 2, 0, D("15.00"), D("1.500"), 8, 6)
    e.execute_sql("DELETE FROM e WHERE id = 2")
    assert sorted(k[0] for k in bag(scanned(e, "ev"), "id")) == [1, 3]


def test_a_sum_past_its_type_is_null_and_comes_back(client):
    """A SUM over BIGINT, BIGINT UNSIGNED and DECIMAL is exact: past its type
    the view reads NULL, a plain SELECT is refused, and a retraction that brings
    it back in range brings back its value. AVG has a value throughout."""
    client.execute_sql(
        "CREATE TABLE s (id BIGINT NOT NULL PRIMARY KEY, g BIGINT NOT NULL, i BIGINT NOT NULL, "
        "u BIGINT UNSIGNED NOT NULL, d DECIMAL(18, 2) NOT NULL); "
        "CREATE VIEW sums AS SELECT g, SUM(i) AS si, SUM(u) AS su, SUM(d) AS sd, AVG(i) AS ai "
        "FROM s GROUP BY g; "
        f"INSERT INTO s VALUES (1, 1, {BIG}, {2**63}, {DMAX}), (2, 1, -1, 1, -0.07)"
    )
    assert bag(scanned(client, "sums"), "g", "si", "su", "sd") == {
        (1, BIG - 1, 2**63 + 1, D("92233720368547758.00")): 1
    }
    client.execute_sql(f"INSERT INTO s VALUES (3, 1, {BIG}, {2**63}, 1.00)")
    assert bag(scanned(client, "sums"), "g", "si", "su", "sd") == {(1, None, None, None): 1}
    (avg,) = [r["ai"] for r in scanned(client, "sums")]
    assert avg == pytest.approx((2 * BIG - 1) / 3)
    with pytest.raises(gnitz.GnitzDataError, match="integer out of range"):
        rows(client, "SELECT SUM(i) FROM s")
    client.execute_sql("DELETE FROM s WHERE id = 1")
    assert bag(scanned(client, "sums"), "g", "si", "su", "sd") == {(1, BIG - 1, 2**63 + 1, D("0.93")): 1}
    assert bag(rows(client, "SELECT SUM(i) AS si FROM s"), "si") == {(BIG - 1,): 1}


def test_a_write_refuses_an_expression_with_no_value_and_writes_nothing(e):
    """An UPDATE whose new value has none, and an INSERT … RETURNING whose
    returned value has none, are refused before anything is written."""
    before = bag(rows(e, "SELECT * FROM e"), "id", "i", "z", "d", "u")
    for sql, msg in [
        ("UPDATE e SET i = i * 2", "integer out of range"),
        ("UPDATE e SET i = i / z", "division by zero"),
        ("UPDATE e SET d = d * 10 WHERE id = 2", "integer out of range"),
        (f"INSERT INTO e VALUES (4, {MAX}, 1, 0, 0) RETURNING id, i + 1", "integer out of range"),
    ]:
        with pytest.raises(gnitz.GnitzDataError) as err:
            e.execute_sql(sql)
        assert str(err.value) == msg, sql
    assert bag(rows(e, "SELECT * FROM e"), "id", "i", "z", "d", "u") == before


def test_exact_numbers_of_two_scales_compare_and_key_exactly(client):
    """A comparison of a DECIMAL against one of another scale, or an integer,
    divides the finer one down rather than scaling the coarser up, so a value
    near the top of BIGINT compares right. An equality between them keys a
    join, an IN, a LEFT JOIN and a set operation at the finer scale, maintained
    through inserts and deletes; a set operation's value with none at the finer
    scale is NULL there."""

    def at3(d):
        return d if abs(d) * 1000 <= MAX else None

    client.execute_sql(
        "CREATE TABLE p (id BIGINT NOT NULL PRIMARY KEY, d2 DECIMAL(18, 2) NOT NULL, i BIGINT NOT NULL); "
        "CREATE TABLE q (id BIGINT NOT NULL PRIMARY KEY, d3 DECIMAL(18, 3) NOT NULL); "
        "CREATE VIEW gt AS SELECT p.id, q.id AS qid FROM p, q WHERE p.d2 > q.d3; "
        "CREATE VIEW eq AS SELECT p.id, q.id AS qid FROM p JOIN q ON p.d2 = q.d3; "
        "CREATE VIEW eq_int AS SELECT p.id, q.id AS qid FROM p JOIN q ON p.i = q.d3; "
        "CREATE VIEW lj AS SELECT p.id, q.id AS qid FROM p LEFT JOIN q ON p.d2 = q.d3; "
        "CREATE VIEW within AS SELECT p.id FROM p WHERE p.d2 IN (SELECT d3 FROM q); "
        "CREATE VIEW un AS SELECT d2 AS v FROM p UNION SELECT d3 AS v FROM q; "
        "CREATE VIEW ex AS SELECT d2 AS v FROM p EXCEPT SELECT d3 AS v FROM q"
    )
    p = {1: (D("90000000000000000.00"), 1), 2: (D("1.50"), 2), 3: (D("-90000000000000000.00"), 3)}
    q = {10: D("1.500"), 20: D("2.000")}
    client.execute_sql(
        "INSERT INTO p VALUES " + ", ".join(f"({k}, {d}, {i})" for k, (d, i) in p.items()) + "; "
        "INSERT INTO q VALUES " + ", ".join(f"({k}, {d})" for k, d in q.items())
    )
    for step in range(2):
        pairs = [(a, b) for a in p for b in q]
        assert bag(scanned(client, "gt"), "id", "qid") == {(a, b): 1 for a, b in pairs if p[a][0] > q[b]}
        assert bag(scanned(client, "eq"), "id", "qid") == {(a, b): 1 for a, b in pairs if p[a][0] == q[b]}
        assert bag(scanned(client, "eq_int"), "id", "qid") == {(a, b): 1 for a, b in pairs if p[a][1] == q[b]}
        matched = {(a, b): 1 for a, b in pairs if p[a][0] == q[b]}
        assert bag(scanned(client, "lj"), "id", "qid") == matched | {
            (a, None): 1 for a in p if not any(p[a][0] == q[b] for b in q)
        }
        assert bag(scanned(client, "within"), "id") == {(a,): 1 for a in p if p[a][0] in q.values()}
        # A set operation meets at the finer scale, where a value with none is NULL.
        values = {at3(d) for d, _ in p.values()} | set(q.values())
        assert bag(scanned(client, "un"), "v") == {(v,): 1 for v in values}
        assert bag(scanned(client, "ex"), "v") == {
            (v,): 1 for v in {at3(d) for d, _ in p.values()} if v not in q.values()
        }
        if step == 0:
            client.execute_sql("DELETE FROM q WHERE id = 10; INSERT INTO q VALUES (30, 2)")
            del q[10]
            q[30] = D("2.000")


def test_round_is_exact_at_the_top_of_bigint(client):
    """ROUND rounds a DECIMAL half away from zero without the bias that would
    carry its top values out of range."""
    client.execute_sql(
        "CREATE TABLE r (id BIGINT NOT NULL PRIMARY KEY, d DECIMAL(18, 2) NOT NULL); "
        f"INSERT INTO r VALUES (1, {DMAX}), (2, -{DMAX}), (3, 2.45), (4, -2.45)"
    )
    got = bag(rows(client, "SELECT id, ROUND(d, 1) AS r, ROUND(d) AS r0 FROM r"), "id", "r", "r0")
    assert got == {
        (1, D("92233720368547758.1"), D("92233720368547758")): 1,
        (2, D("-92233720368547758.1"), D("-92233720368547758")): 1,
        (3, D("2.5"), D("2")): 1,
        (4, D("-2.5"), D("-2")): 1,
    }
