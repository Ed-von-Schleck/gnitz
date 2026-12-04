"""`[NOT] EXISTS` and `x [NOT] IN (SELECT ...)` view bodies.

There is no anti-join operator: a semi-join emits the preserved row at
`w_A · [S > 0]` and an anti-join at `w_A · [S = 0]`, where `S` is the summed
weight of the inner rows it matches. Output weight therefore depends on match
*existence*, not on weight arithmetic, and the failure a row-set check cannot
see is a second inner match doubling an outer row. Every assertion here is a
weighted bag, against existence recomputed from the rows the test wrote.

Two lowerings share the file. A subquery that is a top-level `AND` conjunct of
the WHERE becomes the semi/anti shape directly; one in any other boolean
position — under OR, under NOT, inside CASE, or projected as a column — is
rewritten to a BOOLEAN **mark** that ordinary expression evaluation consumes.

Run with GNITZ_WORKERS=4: the correlation key is an exchange key.
"""

import operator
from collections import Counter

from _read import bag, scanned
from _shapes import agg, grouped, known
from _sql import churn, inserting

_lt, _eq = known(operator.lt), known(operator.eq)


# name -> (correlation SQL, the same predicate over (a row, b row)). A NULL key
# matches nothing; `compound` pairs an INT with a BIGINT column; `band` is an
# equality prefix plus a range; `range` has no equality at all, so the inner side
# collapses to one MAX/MIN threshold row.
_CORR = {
    "eq": ("b.k = a.k", lambda a, b: _eq(b["k"], a["k"])),
    "compound": ("b.k1 = a.k1 AND b.k2 = a.k2", lambda a, b: (b["k1"], b["k2"]) == (a["k1"], a["k2"])),
    "band": ("b.k = a.k AND b.t < a.t", lambda a, b: _eq(b["k"], a["k"]) and b["t"] < a["t"]),
    "range": ("b.y < a.x", lambda a, b: _lt(b["y"], a["x"])),
    # An inner local conjunct pre-filters b, so a failing row is no match.
    "local": ("b.k = a.k AND b.w > 5", lambda a, b: _eq(b["k"], a["k"]) and b["w"] > 5),
}

# A conjunct of the outer WHERE beside the subquery, by correlation.
_OUTER = {"local": ("v > 100 AND ", lambda r: r["v"] > 100)}

# The mark lowering, over NOT NULL operands.
_MARK = {
    "eq": ("b.k2 = a.k2", lambda a, b: b["k2"] == a["k2"]),
    "band": ("b.k2 = a.k2 AND b.w < a.v", lambda a, b: b["k2"] == a["k2"] and b["w"] < a["v"]),
    "range": ("b.w < a.v", lambda a, b: b["w"] < a["v"]),
}

_A_COLS = ("id", "k", "k1", "k2", "t", "x", "v")
_B_COLS = ("id", "k", "k1", "k2", "t", "w", "y")
_TABLES = (
    "CREATE TABLE a (id BIGINT NOT NULL PRIMARY KEY, k BIGINT, k1 INT NOT NULL, "
    "k2 BIGINT NOT NULL, t BIGINT NOT NULL, x BIGINT, v BIGINT NOT NULL); "
    "CREATE TABLE b (id BIGINT NOT NULL PRIMARY KEY, k BIGINT, k1 BIGINT NOT NULL, "
    "k2 BIGINT NOT NULL, t BIGINT NOT NULL, w BIGINT NOT NULL, y BIGINT); "
)
_EX = "SELECT 1 FROM b WHERE"


def _rows(state):
    """The `a` and `b` rows of `state` as `{id: {column: value}}`."""
    return (
        {i: dict(zip(cols, (i, *row), strict=True)) for i, row in state[t].items()}
        for t, cols in (("a", _A_COLS), ("b", _B_COLS))
    )


# (statement, table, {id: the rest of the row}); a `None` row deletes the id.
_CHURN = [
    # a(5) shares a(1)'s `k`, `k1` and `k2` but not its `v`.
    inserting(
        "a",
        {
            1: (10, 7, 70, 50, 10, 100),
            2: (20, 7, 71, 5, 20, 200),
            3: (None, 8, 70, 50, None, 300),
            4: (30, 8, 80, 60, 30, 999),
            5: (10, 7, 70, 50, None, 5),
        },
    ),
    # A NULL-keyed inner row, and an all-NULL range column: an empty threshold.
    inserting("b", {1: (None, 7, 70, 40, 5, None)}),
    inserting("b", {2: (10, 7, 70, 45, 8, 15)}),
    # A second match for a(1) under every correlation: its weight stays 1.
    inserting("b", {3: (10, 7, 71, 5, 9, 5)}),
    inserting("b", {4: (20, 8, 80, 1, 3, 100)}),
    inserting("b", {5: (20, 8, 80, 2, 6, 1)}),
    # One of two matches goes; then the range threshold's holder.
    ("DELETE FROM b WHERE id = 2", "b", {2: None}),
    ("DELETE FROM b WHERE id = 5", "b", {5: None}),
    # A NULL outer key becomes a real one.
    ("UPDATE a SET k = 20 WHERE id = 3", "a", {3: (20, 8, 70, 50, None, 300)}),
    ("DELETE FROM b", "b", {1: None, 3: None, 4: None}),
    # With no `b.k = 10`, a(1) matches both rows on `k2` and `w < v` and a(5)
    # neither: two rows one `k` groups, whose match counts differ.
    inserting("b", {6: (None, 7, 70, 1, 50, None), 7: (None, 7, 70, 1, 60, None)}),
]


def test_a_subquery_emits_each_outer_row_once_while_it_matches(client):
    """Every correlation shape as a semi/anti pair, plus `IN`/`NOT IN` over the
    same shape, an EXISTS over views feeding a further view, and `SELECT *`,
    which takes the identity projection for the equi shape, the band shape and
    the mark path, whose mark the WHERE consumes without materializing. The mark
    is an ordinary boolean under OR, under NOT and as a `NOT IN`; projected bare
    or through a searched or a simple CASE, a flip must retract the old row. Two
    marks compose, and a subquery body reads a derived table with its own."""
    client.execute_sql(
        _TABLES
        + "; ".join(
            f"CREATE VIEW semi_{n} AS SELECT id FROM a WHERE {outer}EXISTS ({_EX} {corr}); "
            f"CREATE VIEW anti_{n} AS SELECT id FROM a WHERE {outer}NOT EXISTS ({_EX} {corr})"
            for n, (corr, _) in _CORR.items()
            for outer in [_OUTER.get(n, ("",))[0]]
        )
        + "; "
        "CREATE VIEW in_k1 AS SELECT id FROM a WHERE k1 IN (SELECT k1 FROM b); "
        "CREATE VIEW not_in_k1 AS SELECT id FROM a WHERE k1 NOT IN (SELECT k1 FROM b); "
        "CREATE VIEW in_nullable AS SELECT id FROM a WHERE k IN (SELECT k FROM b); "
        "CREATE VIEW av AS SELECT * FROM a WHERE v > 0; "
        "CREATE VIEW bv AS SELECT * FROM b WHERE w > 0; "
        "CREATE VIEW over_views AS SELECT id FROM av WHERE EXISTS (SELECT 1 FROM bv WHERE bv.k = av.k); "
        "CREATE VIEW above AS SELECT id FROM over_views WHERE id >= 2; "
        f"CREATE VIEW star_eq AS SELECT * FROM a WHERE EXISTS ({_EX} {_CORR['eq'][0]}); "
        f"CREATE VIEW star_band AS SELECT * FROM a WHERE EXISTS ({_EX} {_CORR['band'][0]}); "
        f"CREATE VIEW star_mark AS SELECT * FROM a WHERE v = 999 OR EXISTS ({_EX} {_MARK['eq'][0]}); "
        f"CREATE VIEW mark_or AS SELECT id FROM a WHERE EXISTS ({_EX} {_MARK['eq'][0]}) OR v = 100; "
        f"CREATE VIEW mark_not AS SELECT id FROM a WHERE NOT (EXISTS ({_EX} {_MARK['eq'][0]}) AND v > 150); "
        "CREATE VIEW mark_not_in AS SELECT id FROM a WHERE v = 100 OR k1 NOT IN (SELECT k1 FROM b); "
        f"CREATE VIEW mark_band AS SELECT id FROM a WHERE v = 100 OR EXISTS ({_EX} {_MARK['band'][0]}); "
        f"CREATE VIEW mark_range AS SELECT id FROM a WHERE v = 100 OR EXISTS ({_EX} {_MARK['range'][0]}); "
        f"CREATE VIEW flag AS SELECT id, EXISTS ({_EX} {_MARK['eq'][0]}) AS f FROM a; "
        f"CREATE VIEW searched AS SELECT id, CASE WHEN EXISTS ({_EX} {_MARK['eq'][0]}) THEN v ELSE 0 END AS f FROM a; "
        f"CREATE VIEW simple AS SELECT id, CASE EXISTS ({_EX} {_MARK['eq'][0]}) WHEN TRUE THEN 10 WHEN FALSE THEN 20 END AS f FROM a; "
        f"CREATE VIEW mark_two AS SELECT k1 FROM a WHERE EXISTS ({_EX} {_CORR['eq'][0]}) OR EXISTS ({_EX} {_MARK['band'][0]}); "
        f"CREATE VIEW derived_exists AS SELECT id FROM (SELECT id, k2 FROM a WHERE EXISTS ({_EX} {_CORR['eq'][0]})) d "
        f"WHERE EXISTS ({_EX} b.k2 = d.k2)"
    )

    state = {"a": {}, "b": {}}
    for sql in churn(client, state, _CHURN):
        a, b = _rows(state)

        def ids(keep):
            return {(r["id"],): 1 for r in a.values() if keep(r)}

        def exists(pred):
            return lambda r: any(pred(r, br) for br in b.values())

        for n, (_, pred) in _CORR.items():
            outer = _OUTER.get(n, (None, lambda r: True))[1]
            assert bag(scanned(client, f"semi_{n}"), "id") == ids(lambda r: outer(r) and exists(pred)(r)), (sql, n)
            assert bag(scanned(client, f"anti_{n}"), "id") == ids(lambda r: outer(r) and not exists(pred)(r)), (sql, n)
        b_k1 = {br["k1"] for br in b.values()}
        assert bag(scanned(client, "in_k1"), "id") == ids(lambda r: r["k1"] in b_k1), sql
        assert bag(scanned(client, "not_in_k1"), "id") == ids(lambda r: r["k1"] not in b_k1), sql
        in_eq = ids(exists(_CORR["eq"][1]))
        assert bag(scanned(client, "in_nullable"), "id") == in_eq, sql
        assert bag(scanned(client, "over_views"), "id") == in_eq, sql
        assert bag(scanned(client, "above"), "id") == {i: 1 for i in in_eq if i[0] >= 2}, sql
        for name, keep in (
            ("star_eq", exists(_CORR["eq"][1])),
            ("star_band", exists(_CORR["band"][1])),
            ("star_mark", lambda r: r["v"] == 999 or exists(_MARK["eq"][1])(r)),
        ):
            assert bag(scanned(client, name)) == {tuple(r.values()): 1 for r in a.values() if keep(r)}, (sql, name)

        mark = exists(_MARK["eq"][1])
        for name, keep in (
            ("mark_or", lambda r: mark(r) or r["v"] == 100),
            ("mark_not", lambda r: not (mark(r) and r["v"] > 150)),
            ("mark_not_in", lambda r: r["v"] == 100 or r["k1"] not in b_k1),
            ("mark_band", lambda r: r["v"] == 100 or exists(_MARK["band"][1])(r)),
            ("mark_range", lambda r: r["v"] == 100 or exists(_MARK["range"][1])(r)),
        ):
            assert bag(scanned(client, name), "id") == ids(keep), (sql, name)
        in_band = exists(_MARK["band"][1])
        assert bag(scanned(client, "mark_two"), "k1") == Counter(
            (r["k1"],) for r in a.values() if exists(_CORR["eq"][1])(r) or in_band(r)
        ), sql
        assert bag(scanned(client, "derived_exists"), "id") == ids(lambda r: exists(_CORR["eq"][1])(r) and mark(r)), sql
        for name, value in (
            ("flag", lambda r: int(mark(r))),
            ("searched", lambda r: r["v"] if mark(r) else 0),
            ("simple", lambda r: 10 if mark(r) else 20),
        ):
            assert bag(scanned(client, name), "id", "f") == {(r["id"], value(r)): 1 for r in a.values()}, (sql, name)


def test_a_grouped_body_aggregates_the_rows_its_where_subqueries_keep(client):
    """A grouped body's WHERE subqueries are joined in below its reduce, so each
    aggregate folds the outer rows the subquery keeps, each once however many
    inner rows it matches: semi, anti, IN, a mark under OR and a correlated
    scalar, grouped and ungrouped, with HAVING over the aggregate."""
    eq, band = _CORR["eq"][0], _MARK["band"][0]
    client.execute_sql(
        _TABLES
        + f"CREATE VIEW g_semi AS SELECT k1, COUNT(*) AS n, SUM(v) AS s FROM a WHERE EXISTS ({_EX} {eq}) GROUP BY k1; "
        f"CREATE VIEW g_anti AS SELECT k1, COUNT(*) AS n FROM a WHERE NOT EXISTS ({_EX} {eq}) GROUP BY k1; "
        "CREATE VIEW g_in AS SELECT COUNT(*) AS n FROM a WHERE k1 IN (SELECT k1 FROM b); "
        f"CREATE VIEW g_mark AS SELECT k1, COUNT(*) AS n FROM a WHERE v = 100 OR EXISTS ({_EX} {band}) "
        "GROUP BY k1 HAVING COUNT(*) >= 1; "
        "CREATE VIEW g_scalar AS SELECT k1, COUNT(*) AS n FROM a "
        "WHERE v > (SELECT SUM(w) FROM b WHERE b.k2 = a.k2) GROUP BY k1"
    )

    gt = known(operator.gt)
    state = {"a": {}, "b": {}}
    for sql in churn(client, state, _CHURN):
        a, b = _rows(state)

        def counts(keep, *vals):
            return grouped(filter(keep, a.values()), lambda r: r["k1"], lambda r: 1, *vals)

        def exists(pred):
            return lambda r: any(pred(r, br) for br in b.values())

        semi, mark = exists(_CORR["eq"][1]), exists(_MARK["band"][1])
        assert bag(scanned(client, "g_semi"), "k1", "n", "s") == counts(semi, lambda r: r["v"]), sql
        assert bag(scanned(client, "g_anti"), "k1", "n") == counts(lambda r: not semi(r)), sql
        b_k1 = {br["k1"] for br in b.values()}
        assert bag(scanned(client, "g_in"), "n") == {(sum(r["k1"] in b_k1 for r in a.values()),): 1}, sql
        assert bag(scanned(client, "g_mark"), "k1", "n") == counts(lambda r: r["v"] == 100 or mark(r)), sql
        assert bag(scanned(client, "g_scalar"), "k1", "n") == counts(
            lambda r: gt(r["v"], agg("SUM", [br["w"] for br in b.values() if br["k2"] == r["k2"]]))
        ), sql
