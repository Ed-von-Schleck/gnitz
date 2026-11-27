"""The Dec register class: arithmetic that has to stay exact.

A DECIMAL is a scaled integer, so every operator here is integer arithmetic plus
a rule for what scale the result carries. The scale rule is the whole subject —
the arithmetic itself is the Int class's, already stated in `test_numeric.py`.
Each operator either keeps a scale, widens it (a product adds its operands'
scales), or leaves the class entirely (a division and a cast to DOUBLE produce a
float), and a result at the right value but the wrong scale renders identically
here while mis-keying a downstream join.

So the **declared type and scale of the computed column** is asserted beside its
value. A value alone cannot distinguish `Decimal("37.50")` from
`Decimal("37.50000")` — Python compares them equal — which is exactly the
distinction the catalog has to carry.

That DECIMAL is a type — its literals, its storage integer, its key behaviour —
is `value_domain/test_decimal.py`'s and `value_domain/test_key_promotion.py`'s.
"""

from decimal import Decimal as D

import gnitz
from _exprs import declared, projected
from _read import bag, rows, scanned

TC = gnitz.TypeCode
F64, I64, BOOL = (TC.F64, 0), (TC.I64, 0), (TC.BOOLEAN, 0)


def DEC(scale):
    return (TC.DECIMAL, scale)


# Each operator against its value on ids 1..5. An operator propagates a NULL
# operand; GREATEST instead skips it, as it does in PostgreSQL.
_OPERATORS = {
    # scale(price) + scale(qty) = 2 + 3.
    "price * qty": (DEC(5), [D("37.50000"), D("0.35000"), D("0.00713"), None, D("2.02000")]),
    "price * 1.1": (DEC(3), [D("13.750"), D("0.110"), D("7.843"), D("-0.550"), D("1.111")]),
    "price + 0.005": (DEC(3), [D("12.505"), D("0.105"), D("7.135"), D("-0.495"), D("1.015")]),
    # A division is not closed over the class.
    "price / 4": (F64, [3.125, 0.025, 1.7825, -0.125, 0.2525]),
    "ROUND(price * qty, 2)": (DEC(2), [D("37.50"), D("0.35"), D("0.01"), None, D("2.02")]),
    # A cast to an integer rounds half away from zero: -0.50 becomes -1.
    "CAST(price AS BIGINT)": (I64, [13, 0, 7, -1, 1]),
    "FLOOR(price)": (DEC(0), [D(12), D(0), D(7), D(-1), D(1)]),
    "CEIL(price)": (DEC(0), [D(13), D(1), D(8), D(0), D(2)]),
    "CAST(price AS DECIMAL(6, 1))": (DEC(1), [D("12.5"), D("0.1"), D("7.1"), D("-0.5"),
                                              D("1.0")]),
    "CAST(price AS DOUBLE)": (F64, [12.5, 0.1, 7.13, -0.5, 1.01]),
    "-price": (DEC(2), [D("-12.50"), D("-0.10"), D("-7.13"), D("0.50"), D("-1.01")]),
    "price % 1": (DEC(2), [D("0.50"), D("0.10"), D("0.13"), D("-0.50"), D("0.01")]),
    "GREATEST(price, qty)": (DEC(3), [D("12.500"), D("3.500"), D("7.130"), D("-0.500"),
                                      D("2.000")]),
    "CASE WHEN price > 1 THEN price ELSE 0.5 END": (DEC(2), [D("12.50"), D("0.50"), D("7.13"),
                                                             D("0.50"), D("1.01")]),
    # A comparison against a computed scale, or a literal list and bounds each
    # parsed at the column's scale.
    "price IN (12.5, 1.01, 7)": (BOOL, [True, False, False, False, True]),
    "price < 1 AND qty >= 2": (BOOL, [False, True, False, None, False]),
    "price * qty > 30": (BOOL, [True, False, False, None, False]),
    "price BETWEEN 1 AND 8": (BOOL, [False, False, True, False, True]),
}


def test_each_operator_carries_its_own_result_scale(client, priced):
    projected(client, priced, _OPERATORS)


def test_an_aggregate_keeps_the_class_or_leaves_it_as_rows_cross_a_bound(client, priced):
    """SUM, MIN and MAX are closed over the class and keep the argument's scale;
    AVG divides and so lands in the float class. Updates then move rows over
    and back across a filtered view's bound — one rounding onto just past it —
    and a delete retracts a group's extremum, which is where a scale recomputed
    only on the insert path would drift."""
    agg = ("SELECT cat, SUM(price) AS s, MIN(price) AS lo, MAX(qty) AS hi, AVG(price) AS a, "
           "COUNT(*) AS n, SUM(price * qty) AS tot FROM t GROUP BY cat")
    client.execute_sql(f"CREATE VIEW agg AS {agg}")
    client.execute_sql("CREATE VIEW cheap AS SELECT id, price FROM t WHERE price <= 1.005")
    types = declared(client, "agg")
    assert [types[k] for k in ("s", "lo", "hi", "a", "tot")] == \
        [DEC(2), DEC(2), DEC(3), F64, DEC(5)]
    client.execute_sql(priced)

    assert bag(scanned(client, "agg")) == bag(rows(client, agg)) == {
        (1, D("12.60"), D("0.10"), D("3.500"), 6.3, 2, D("37.85000")): 1,
        (2, D("6.63"), D("-0.50"), D("0.001"), 3.315, 2, D("0.00713")): 1,
        (3, D("1.01"), D("1.01"), D("2.000"), 1.01, 1, D("2.02000")): 1,
    }
    assert bag(scanned(client, "cheap")) == {(2, D("0.10")): 1, (4, D("-0.50")): 1}

    # 1.005 rounds to 1.01 at scale 2, so it lands just above the bound.
    client.execute_sql("UPDATE t SET price = 1.005 WHERE id = 2")
    client.execute_sql("UPDATE t SET qty = price WHERE id = 3")
    client.execute_sql("UPDATE t SET price = 3 WHERE id = 4")
    client.execute_sql("UPDATE t SET price = 0.5 WHERE id = 5")
    client.execute_sql("DELETE FROM t WHERE id = 1")

    assert bag(scanned(client, "t")) == {
        (2, 1, D("1.01"), D("3.500")): 1,
        (3, 2, D("7.13"), D("7.130")): 1,
        (4, 2, D("3.00"), None): 1,
        (5, 3, D("0.50"), D("2.000")): 1,
    }
    assert bag(scanned(client, "cheap")) == {(5, D("0.50")): 1}
    assert bag(scanned(client, "agg")) == bag(rows(client, agg)) == {
        (1, D("1.01"), D("1.01"), D("3.500"), 1.01, 1, D("3.53500")): 1,
        (2, D("10.13"), D("3.00"), D("7.130"), 5.065, 2, D("50.83690")): 1,
        (3, D("0.50"), D("0.50"), D("2.000"), 0.5, 1, D("1.00000")): 1,
    }


# ── a fractional literal is a DECIMAL ────────────────────────────────────────

# `t(id, a BIGINT, f DOUBLE, n BIGINT)` by id; `n` is NULL on two rows.
_LITERAL_SEED = "INSERT INTO t VALUES (1, 3, 3.0, NULL), (2, -3, 0.5, 7), (3, 1, -0.1, NULL)"
STR, I32 = (TC.STRING, 0), (TC.I32, 0)

# Each expression over a fractional literal against its value on ids 1..3. A
# literal is a DECIMAL at the scale it is written with, as PostgreSQL types it
# NUMERIC, so `a * 0.1` is exact; past 18 fractional digits it is a DOUBLE.
# Beside a float it is float arithmetic, and a quotient is a float.
_LITERALS = {
    "a * 0.1": (DEC(1), [D("0.3"), D("-0.3"), D("0.1")]),
    "0.5": (DEC(1), [D("0.5")] * 3),
    "1.50": (DEC(2), [D("1.50")] * 3),
    "1.5e-3": (DEC(4), [D("0.0015")] * 3),
    "1e3": (DEC(0), [D(1000)] * 3),
    "a + 0.25": (DEC(2), [D("3.25"), D("-2.75"), D("1.25")]),
    "0.1234567890123456789": (F64, [0.1234567890123456789] * 3),
    "f * 0.1": (F64, [3.0 * 0.1, 0.5 * 0.1, -0.1 * 0.1]),
    "a / 4.0": (F64, [0.75, -0.75, 0.25]),
    # A DECIMAL rounds half away from zero into an integer, a float to even.
    "CAST(2.5 AS INT)": (I32, [3] * 3),
    "CAST(-2.5 AS INT)": (I32, [-3] * 3),
    "CAST(a * 0.5 AS BIGINT)": (I64, [2, -2, 1]),
    "CAST(CAST(2.5 AS DOUBLE) AS INT)": (I32, [2] * 3),
    "ROUND(a * 0.5)": (DEC(0), [D(2), D(-2), D(1)]),
    "CAST(0.1 AS DOUBLE)": (F64, [0.1] * 3),
    "CAST(0.10 AS TEXT)": (STR, ["0.10"] * 3),
    # A branch blend takes the wider scale, and a float branch makes it a float.
    "CASE WHEN a > 1 THEN a ELSE 0.5 END": (DEC(1), [D("3.0"), D("0.5"), D("0.5")]),
    "COALESCE(n, 0.25)": (DEC(2), [D("0.25"), D("7.00"), D("0.25")]),
    "CASE WHEN a > 1 THEN f ELSE 0.5 END": (F64, [3.0, 0.5, 0.5]),
    "GREATEST(a, 1.5)": (DEC(1), [D("3.0"), D("1.5"), D("1.5")]),
    # Compared exactly against an integer, a DECIMAL and a float.
    "a * 0.1 = 0.3": (BOOL, [True, False, False]),
    "a IN (1.0, 2.5, 3)": (BOOL, [True, False, True]),
    "a BETWEEN -3.5 AND 1.5": (BOOL, [False, True, True]),
    "a = 1.5": (BOOL, [False, False, False]),
    "f > 0.1": (BOOL, [True, True, False]),
    "f IN (0.5, -0.1)": (BOOL, [False, True, True]),
}


def test_a_fractional_literal_is_a_decimal_at_its_written_scale(client):
    client.execute_sql(
        "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, a BIGINT NOT NULL, "
        "f DOUBLE NOT NULL, n BIGINT)")
    projected(client, _LITERAL_SEED, _LITERALS)


def test_a_fractional_literal_aggregates_and_unions_as_a_decimal(client):
    """An aggregate over a literal keeps its scale, AVG excepted, and a set
    operation over literals of one scale is a DECIMAL column. Each view exists
    before the rows and again after them, and both hold the same rows, after the
    rows arrive and after some leave; the aggregate is read ad hoc too, which a
    set operation is not."""
    client.execute_sql(
        "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, a BIGINT NOT NULL, "
        "f DOUBLE NOT NULL, n BIGINT)")
    bodies = {
        "agg": "SELECT SUM(0.5) AS s, MAX(a * 0.1) AS hi, MIN(a + 0.25) AS lo, AVG(1.5) AS m, "
               "COUNT(*) AS c FROM t",
        "u": "SELECT id, a * 0.5 AS x FROM t WHERE a > 0 UNION ALL SELECT id + 10, 0.5 FROM t",
    }
    for name, body in bodies.items():
        client.execute_sql(f"CREATE VIEW {name}_m AS {body}")
    client.execute_sql(_LITERAL_SEED)
    for name, body in bodies.items():
        client.execute_sql(f"CREATE VIEW {name}_b AS {body}")

    assert [declared(client, "agg_m")[k] for k in ("s", "hi", "lo", "m")] == \
        [DEC(1), DEC(1), DEC(2), F64]
    assert declared(client, "u_m")["x"] == DEC(1)

    def held(wants):
        for name, body in bodies.items():
            want = wants[name]
            assert bag(scanned(client, f"{name}_m")) == want, body
            assert bag(scanned(client, f"{name}_b")) == want, body
        assert bag(rows(client, bodies["agg"])) == wants["agg"]

    held({
        "agg": {(D("1.5"), D("0.3"), D("-2.75"), 1.5, 3): 1},
        "u": {(1, D("1.5")): 1, (3, D("0.5")): 1, (11, D("0.5")): 1, (12, D("0.5")): 1,
              (13, D("0.5")): 1},
    })
    client.execute_sql("DELETE FROM t WHERE id = 2")
    held({
        "agg": {(D("1.0"), D("0.3"), D("1.25"), 1.5, 2): 1},
        "u": {(1, D("1.5")): 1, (3, D("0.5")): 1, (11, D("0.5")): 1, (13, D("0.5")): 1},
    })
    # A SELECT with no FROM computes its literals exactly too.
    assert bag(rows(client, "SELECT 0.1 + 0.2 AS x, 0.1 + CAST(0.2 AS DOUBLE) AS y")) == \
        {(D("0.3"), 0.1 + 0.2): 1}


def test_a_fractional_literal_is_assigned_into_every_numeric_column(client):
    """INSERT and UPDATE take a fractional literal, and an expression over one,
    into a DOUBLE as its binary64 value, into a DECIMAL at the column's scale
    and into an integer rounded half away from zero. A DOUBLE column times a
    literal stays float arithmetic."""
    client.execute_sql(
        "CREATE TABLE w (id BIGINT NOT NULL PRIMARY KEY, f DOUBLE, i INT, b BIGINT, "
        "d DECIMAL(10, 2))")
    client.execute_sql(
        "INSERT INTO w VALUES (1, 0.1, 2.5, -2.5, 1.005), (2, 3.0, 0.4, 7, 0.125), "
        "(3, 1e3, 1e1, 1.5e1, 2.5e-1)")
    assert bag(rows(client, "SELECT * FROM w")) == {
        (1, 0.1, 3, -3, D("1.01")): 1,
        (2, 3.0, 0, 7, D("0.13")): 1,
        (3, 1000.0, 10, 15, D("0.25")): 1,
    }
    client.execute_sql("UPDATE w SET f = f * 0.1, i = b * 0.5, b = 2.5, d = d * 0.1 WHERE id < 3")
    assert bag(rows(client, "SELECT * FROM w")) == {
        (1, 0.1 * 0.1, -2, 3, D("0.10")): 1,
        (2, 3.0 * 0.1, 4, 3, D("0.01")): 1,
        (3, 1000.0, 10, 15, D("0.25")): 1,
    }


def test_a_fractional_literal_bounds_a_key_and_an_index_read(client):
    """A seek on the primary key and on an index places a fractional literal
    among the integers: `= 1.5` holds on none, `< 2.5` on those up to 2, and an
    IN list keeps only its whole members."""
    client.execute_sql("CREATE TABLE k (id BIGINT NOT NULL PRIMARY KEY, a BIGINT NOT NULL)")
    client.execute_sql("CREATE INDEX k_a ON k (a)")
    client.execute_sql("INSERT INTO k VALUES (1, 10), (2, 20), (3, 30)")
    for q, want in [
        ("SELECT id FROM k WHERE id = 1.5", set()),
        ("SELECT id FROM k WHERE id = 2.0", {2}),
        ("SELECT id FROM k WHERE id < 2.5", {1, 2}),
        ("SELECT id FROM k WHERE id > 1.5 AND id <= 3.0", {2, 3}),
        ("SELECT id FROM k WHERE id IN (1.0, 2.5, 3)", {1, 3}),
        ("SELECT id FROM k WHERE a = 20.0", {2}),
        ("SELECT id FROM k WHERE a = 20.5", set()),
        ("SELECT id FROM k WHERE a >= 15.5", {2, 3}),
        ("SELECT id FROM k WHERE a BETWEEN 9.5 AND 20.0", {1, 2}),
    ]:
        b = bag(rows(client, q))
        assert set(b.values()) <= {1}, q
        assert {k for (k,) in b} == want, q
