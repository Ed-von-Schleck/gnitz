"""One program, every surface that compiles one.

A scalar expression is lowered once and run by one evaluator, so a view
projection, a view WHERE, an ad-hoc SELECT, an ad-hoc WHERE, a GROUP BY key, a
DML residual and a SET right-hand side cannot disagree about what an expression
means. That is the fact this file exists for; what an individual operator
*computes* belongs to the per-class files beside it.

The surfaces are not one code path reached seven ways: a view filter is compiled
into a maintained circuit and evaluated per worker partition, an ad-hoc read
compiles a residual against a scan, and DML compiles a program the client ships
as a blob. Agreement across them is a property only a running cluster answers.
"""

import pytest
import gnitz
from _exprs import filtered
from _read import bag, rows, scanned
from _sql import insert

U64_HIGH = 2**63 + 5  # past the signed boundary: a negative i64 bit pattern
U64_MAX = 2**64 - 1

# One row per interesting sign and width, by pk. `s` is the one nullable column,
# so a NULL anywhere else is the expression's own.
_ROWS = {1: (1, -9, "alpha", 0.5, 5), 2: (2, 3, "beta", 1.5, U64_HIGH),
         3: (3, -1, "100%", 2.7, 9), 4: (4, 0, None, 1e300, 0)}


@pytest.fixture
def surf(client):
    """`t (pk, i, s, f, u)` holding `_ROWS`."""
    client.execute_sql(
        "CREATE TABLE t (pk BIGINT NOT NULL PRIMARY KEY, i BIGINT NOT NULL, "
        "s TEXT, f DOUBLE NOT NULL, u BIGINT UNSIGNED NOT NULL)")
    insert(client, "t", _ROWS.values())


# Each predicate against the pks it selects. Every operand class is here: an
# integer-only interpreter could serve none of the string, float or unsigned
# ones.
_PREDICATES = {
    "ABS(i) > 5": {1},
    # pk 3 divides by zero: NULL in the view, which a predicate does not keep,
    # and an error a plain read and a DELETE are refused with.
    "100 / (i + 1) > 1": {2, 4},
    # The binder const-folds a null test on a NOT NULL column to a true literal,
    # which the compiler reports as "no filter" — every row must still go.
    "i IS NOT NULL": {1, 2, 3, 4},
    "f > 1.0": {2, 3, 4},
    # A failed conversion is NULL in the view and an error elsewhere: 1e300 has
    # no INT image, and U64_HIGH no SMALLINT one, so neither row passes either
    # spelling. 1.5 rounds half to even, to 2, and 2.7 to 3.
    "CAST(f AS INT) = 2": {2},
    "CAST(u AS SMALLINT) <> 7": {1, 3, 4},
    # U64_HIGH reads negative under a signed compare.
    "u > 100": {2},
    "s = 'alpha' AND pk = 1": {1},
    "UPPER(s) = 'BETA'": {2},
    "s < 'b'": {1, 3},
    "s IN ('beta', 'x')": {2},
    "s NOT IN ('beta', 'x')": {1, 3},
}
# The predicates a row of `t` has no value for.
_REFUSED = {"100 / (i + 1) > 1", "CAST(f AS INT) = 2", "CAST(u AS SMALLINT) <> 7"}


def test_every_surface_selects_the_same_rows(client, surf):
    """For each predicate: what the filter view holds, the ad-hoc WHERE returns
    and the DELETE residual removes — after which the view retracts exactly
    those rows, and re-admits them when they return. A predicate a row has no
    value for refuses the ad-hoc WHERE and the DELETE, which removes nothing."""
    held = filtered(client, _PREDICATES, key="pk")
    assert held() == _PREDICATES

    for p, want in _PREDICATES.items():
        if p in _REFUSED:
            with pytest.raises(gnitz.GnitzRefusedError):
                client.execute_sql(f"DELETE FROM t WHERE {p}")
            assert bag(scanned(client, "t")) == {r: 1 for r in _ROWS.values()}, p
            continue
        client.execute_sql(f"DELETE FROM t WHERE {p}")
        assert bag(scanned(client, "t")) == {_ROWS[k]: 1 for k in _ROWS.keys() - want}, p
        assert held(p) == {p: set()}
        insert(client, "t", [_ROWS[k] for k in sorted(want)])
    assert held() == _PREDICATES


def test_a_value_and_a_group_key_evaluate_alike_across_a_retraction(client, surf):
    """The same expressions as a maintained projection and an ad-hoc one, and as
    a written group key maintained and ad hoc. A retraction under a computed
    group key has to leave the old group as well as join the new one; a stale
    group survives at weight 1 and a row count over the groups cannot see it."""
    proj = "SELECT pk, ABS(i) AS a, LEFT(s, 1) AS k, f * 2 AS f2, u / 2 AS h FROM t"
    grouped = "SELECT LEFT(s, 1) AS k, COUNT(*) AS c, SUM(i) AS si FROM t GROUP BY LEFT(s, 1)"
    client.execute_sql(f"CREATE VIEW vp AS {proj}")
    client.execute_sql(f"CREATE VIEW vg AS {grouped}")

    unchanged = {(3, 1, "1", 5.4, 4): 1, (4, 0, None, 2e300, 0): 1}
    assert bag(scanned(client, "vp")) == bag(rows(client, proj)) == {
        (1, 9, "a", 1.0, 2): 1, (2, 3, "b", 3.0, U64_HIGH // 2): 1, **unchanged}
    assert bag(scanned(client, "vg")) == bag(rows(client, grouped)) == {
        ("a", 1, -9): 1, ("b", 1, 3): 1, ("1", 1, -1): 1, (None, 1, 0): 1}

    client.execute_sql("UPDATE t SET s = 'gamma', i = 9 WHERE pk = 1")
    client.execute_sql("DELETE FROM t WHERE pk = 2")
    assert bag(scanned(client, "vp")) == bag(rows(client, proj)) == {
        (1, 9, "g", 1.0, 2): 1, **unchanged}
    assert bag(scanned(client, "vg")) == bag(rows(client, grouped)) == {
        ("g", 1, 9): 1, ("1", 1, -1): 1, (None, 1, 0): 1}


def test_a_set_right_hand_side_computes_over_every_column_it_can_read(client):
    """SET compiles the same program with the target column's class as its sink.
    A nullable source resolves it with nullability on, so a NULL source writes
    NULL rather than the filler zeros read back as a real 0; the PK region is
    readable through the client adapter like any other column; and an unsigned
    operand divides in the unsigned domain."""
    client.execute_sql(
        "CREATE TABLE t (pk BIGINT NOT NULL PRIMARY KEY, a BIGINT, "
        "s TEXT NOT NULL, u BIGINT UNSIGNED NOT NULL)")
    client.execute_sql(f"INSERT INTO t VALUES (41, NULL, '  pad  ', {U64_HIGH}), "
                       "(7, 5, 'keep', 4)")

    client.execute_sql("UPDATE t SET a = a + pk, s = TRIM(s), u = u / 2")
    assert bag(scanned(client, "t")) == {
        (41, None, "pad", U64_HIGH // 2): 1,   # NULL + 41 stays NULL, not 41
        (7, 12, "keep", 2): 1,
    }


def test_a_wide_literal_is_checked_against_its_target_before_any_row(client):
    """An integer past `u64` has no register slot, so a residual computing with
    one cannot be compiled at all, and an assignment out of the target's range is
    refused at plan time — even when the statement would touch no row, since
    deferring the check would make it succeed silently on an empty match and
    wrap two's-complement on a non-empty one. Nothing is written: no wrapped
    value, and no row inserted by the upsert.

    SET parses its literal against the *target's* type rather than against the
    register file, so the top of the unsigned range is writable on both
    assignment surfaces."""
    client.execute_sql(
        "CREATE TABLE t (pk BIGINT UNSIGNED NOT NULL PRIMARY KEY, "
        "v BIGINT UNSIGNED NOT NULL)")
    client.execute_sql("INSERT INTO t VALUES (1, 100)")

    for stmt, needle in (
            (f"DELETE FROM t WHERE v + {U64_MAX + 1} = 0", "does not fit a 64-bit register"),
            (f"UPDATE t SET v = {U64_MAX + 1} WHERE pk = 999", "BIGINT UNSIGNED value out of range"),
            ("UPDATE t SET v = -1 WHERE pk = 999", "BIGINT UNSIGNED value out of range"),
            (f"INSERT INTO t VALUES (2, 1) ON CONFLICT (pk) DO UPDATE SET v = {U64_MAX + 1}",
             "BIGINT UNSIGNED value out of range")):
        with pytest.raises(gnitz.GnitzRefusedError, match=needle):
            client.execute_sql(stmt)
    assert bag(scanned(client, "t")) == {(1, 100): 1}
    # The top of the unsigned range is a comparison operand like any other.
    client.execute_sql(f"DELETE FROM t WHERE v = {U64_MAX}")
    assert bag(scanned(client, "t")) == {(1, 100): 1}

    client.execute_sql(
        f"INSERT INTO t VALUES (1, 1) ON CONFLICT (pk) DO UPDATE SET v = {U64_MAX}")
    assert bag(scanned(client, "t")) == {(1, U64_MAX): 1}
    client.execute_sql(f"UPDATE t SET v = {U64_MAX - 1}")
    assert bag(scanned(client, "t")) == {(1, U64_MAX - 1): 1}


def test_a_set_right_hand_side_computes_a_float_into_any_numeric_column(client):
    """A float column takes a computed float and a computed integer or DECIMAL,
    a REAL column the value narrowed to F32; an integer column takes a computed
    float rounded half to even, as the CAST does. A passthrough view sees each
    rewrite as the retraction of the old row and the insert of the new one, and
    an upsert's SET computes the same values."""
    client.execute_sql(
        "CREATE TABLE t (pk BIGINT NOT NULL PRIMARY KEY, d DOUBLE NOT NULL, "
        "r REAL, i BIGINT, n DECIMAL(10, 2) NOT NULL); "
        "CREATE VIEW v AS SELECT * FROM t")
    client.execute_sql(
        "INSERT INTO t VALUES (1, 0.5, NULL, NULL, 1.25), (2, -1.5, NULL, NULL, 0), "
        "(3, 2.5, NULL, NULL, -3.5)")

    client.execute_sql("UPDATE t SET d = d + 1.0, r = d * 2, i = d, n = d")
    want = {(1, 1.5, 1.0, 0, "0.50"): 1, (2, -0.5, -3.0, -2, "-1.50"): 1,
            (3, 3.5, 5.0, 2, "2.50"): 1}
    for name in ("t", "v"):
        got = {(r.pk, r.d, r.r, r.i, str(r.n)): r._weight for r in scanned(client, name)}
        assert got == want, name

    client.execute_sql("UPDATE t SET d = n * 2, i = d * 3 WHERE pk = 1")
    client.execute_sql(
        "INSERT INTO t VALUES (2, 0, NULL, NULL, 0) "
        "ON CONFLICT (pk) DO UPDATE SET d = d - 0.25, r = pk / 4.0, i = -d")
    want = {(1, 1.0, 1.0, 4, "0.50"): 1, (2, -0.75, 0.5, 0, "-1.50"): 1,
            (3, 3.5, 5.0, 2, "2.50"): 1}
    for name in ("t", "v"):
        got = {(r.pk, r.d, r.r, r.i, str(r.n)): r._weight for r in scanned(client, name)}
        assert got == want, name


def test_a_computed_float_outside_its_column_is_refused_and_nothing_written(client):
    """A computed float that rounds outside an integer column, NaN or an
    infinity into one, and a finite float past REAL's range are refused per row,
    as PostgreSQL refuses them, and the statement writes no row."""
    client.execute_sql(
        "CREATE TABLE t (pk BIGINT NOT NULL PRIMARY KEY, d DOUBLE NOT NULL, "
        "s SMALLINT, r REAL)")
    client.execute_sql("INSERT INTO t VALUES (1, 0.5, 0, 0), (2, 32767.5, 0, 0)")
    for stmt, needle in (
            ("UPDATE t SET s = d", "SMALLINT value out of range: 32767.5"),
            ("UPDATE t SET s = -d - 2.0", "SMALLINT value out of range: -32769.5"),
            ("UPDATE t SET s = SQRT(-d)", "SMALLINT value out of range: NaN"),
            ("UPDATE t SET s = d * 1e300 * 1e300", "SMALLINT value out of range: Infinity"),
            ("UPDATE t SET r = d * 1e300", "FLOAT value out of range")):
        with pytest.raises(gnitz.GnitzRefusedError, match=needle):
            client.execute_sql(stmt)
    assert bag(scanned(client, "t")) == {(1, 0.5, 0, 0.0): 1, (2, 32767.5, 0, 0.0): 1}
    # A tie at the range end rounds to the even end, inside it.
    client.execute_sql("UPDATE t SET s = -d - 1.0")
    assert bag(scanned(client, "t")) == {(1, 0.5, -2, 0.0): 1, (2, 32767.5, -32768, 0.0): 1}
