"""Scalar aggregate subquery view bodies — correlated and uncorrelated — and the
`ANY` / `ALL` quantified comparisons that lower onto the same machinery.

A scalar subquery becomes a reduce whose one row per correlation group (or one
row for the whole relation) is joined back onto the outer row, which reads the
subquery as that joined column wherever it appeared. The two coordinates that decide the
compiled shape are therefore:

  * **correlated** — a grouped reduce keyed on the correlation columns, joined
    back as a LEFT join so an outer row with no inner group survives;
  * **uncorrelated** — a global reduce whose single ground row is broadcast and
    joined as an INNER join, so an empty source's ground *value* is what decides
    whether the outer row survives at all.

The ground row is where the two aggregate families part: COUNT's is a real 0,
every other aggregate's is NULL, and a comparison against NULL is UNKNOWN. A
lowering that keyed the join on the raw reduce column instead of the finalized
one reads that NULL as 0 and admits exactly the rows the ground row must
exclude, so the outer values include the ones a raw 0 would wrongly admit.

Every assertion is a weighted bag: a flip that emits the new value without
retracting the old leaves both present, which a value lookup would not see.

Run with GNITZ_WORKERS=4 — a global reduce funnels, a grouped one exchanges.
"""
import operator

from _read import bag, scanned
from _shapes import agg, known
from _sql import churn, inserting, values

_GT, _EQ = known(operator.gt), known(operator.eq)


_COUNT = "(SELECT COUNT(*) FROM b WHERE b.k = a.k)"
_SUM = "(SELECT SUM(w) FROM b WHERE b.k = a.k)"

_VIEWS = [
    "proj AS SELECT a.id, " + _COUNT + " AS c, " + _SUM + " AS s, "
    "(SELECT MIN(w) FROM b WHERE b.k = a.k) AS mn, (SELECT MAX(w) FROM b WHERE b.k = a.k) AS mx, "
    "(SELECT AVG(w) FROM b WHERE b.k = a.k) AS av FROM a",
    # An inner-local conjunct filters the reduce's input, not the group key.
    "filtered AS SELECT a.id, (SELECT COUNT(*) FROM b WHERE b.k = a.k AND b.w > 5) AS c FROM a",
    # The subquery's one aggregate folds only the rows its FILTER admits.
    "agg_filter AS SELECT a.id, (SELECT COUNT(*) FILTER (WHERE w > 5) FROM b WHERE b.k = a.k) AS c, "
    "(SELECT SUM(w) FILTER (WHERE b.w > 5) FROM b WHERE b.k = a.k) AS s, "
    "(SELECT MAX(w) FILTER (WHERE w > 5) FROM b) AS g FROM a",
    f"at_least_two AS SELECT a.id FROM a WHERE {_COUNT} >= 2",
    f"mixed AS SELECT a.id, CASE WHEN {_COUNT} > 0 THEN 1 ELSE 0 END AS hit FROM a "
    f"WHERE a.v > 0 OR {_SUM} > 100",
    # The inner relation is the outer one under another alias.
    "own_group AS SELECT a1.id FROM a a1 WHERE a1.v >= (SELECT SUM(a2.v) FROM a a2 WHERE a2.k = a1.k)",
    f"stacked AS SELECT a.id, {_SUM} AS sb, (SELECT SUM(x) FROM c WHERE c.k = a.k) AS sc FROM a",
    # COUNT is never NULL, so these fold: never to the default, even for no group.
    f"coalesced AS SELECT a.id, COALESCE({_COUNT}, 5) AS c FROM a",
    f"not_null AS SELECT a.id FROM a WHERE {_COUNT} IS NOT NULL",
    "global_not_null AS SELECT a.id FROM a WHERE (SELECT COUNT(*) FROM b) IS NOT NULL",
    "eq_any AS SELECT a.id FROM a WHERE a.k = ANY (SELECT k FROM b)",
    "ne_all AS SELECT a.id FROM a WHERE a.k <> ALL (SELECT k FROM b)",
    "lt_any AS SELECT a.id FROM a WHERE a.v < ANY (SELECT w FROM b WHERE b.k = a.k)",
    "ge_all AS SELECT a.id FROM a WHERE a.v >= ALL (SELECT w FROM b WHERE b.k = a.k)",
    "not_lt_any AS SELECT a.id FROM a WHERE NOT (a.v < ANY (SELECT w FROM b WHERE b.k = a.k))",
    "global_lt_any AS SELECT a.id FROM a WHERE a.v < ANY (SELECT w FROM b)",
    f"composed AS SELECT a.id, {_COUNT} AS c FROM a WHERE a.v < (SELECT MAX(w) FROM b)",
    "lt_max AS SELECT a.id FROM a WHERE a.v < (SELECT MAX(w) FROM b)",
    "eq_min AS SELECT a.id FROM a WHERE a.v = (SELECT MIN(w) FROM b)",
    "eq_count AS SELECT a.id FROM a WHERE a.v = (SELECT COUNT(*) FROM b)",
    "eq_sum AS SELECT a.id FROM a WHERE a.v = (SELECT SUM(y) FROM d)",
    "lt_sum AS SELECT a.id FROM a WHERE a.v < (SELECT SUM(y) FROM d)",
    "global_proj AS SELECT a.id, (SELECT COUNT(*) FROM b) AS n, (SELECT MAX(w) FROM b) AS mx FROM a",
    "ne_count AS SELECT a.id FROM a WHERE a.v <> (SELECT COUNT(*) FROM b)",
    "global_ge_all AS SELECT a.id FROM a WHERE a.v >= ALL (SELECT w FROM b)",
    "not_global_lt_any AS SELECT a.id FROM a WHERE NOT (a.v < ANY (SELECT w FROM b))",
    "eq_all AS SELECT a.id FROM a WHERE a.v = ALL (SELECT w FROM b WHERE b.k = a.k)",
    "ne_any AS SELECT a.id FROM a WHERE a.v <> ANY (SELECT w FROM b WHERE b.k = a.k)",
    "global_eq_all AS SELECT a.id FROM a WHERE a.k = ALL (SELECT k FROM b)",
    "not_global_eq_all AS SELECT a.id FROM a WHERE NOT (a.k = ALL (SELECT k FROM b))",
    "avg_cmp AS SELECT a.id FROM a WHERE a.v < (SELECT AVG(w) FROM b)",
    "or_global AS SELECT a.id FROM a WHERE a.v = 0 OR a.v > (SELECT MIN(w) FROM b)",
    "shifted AS SELECT a.id FROM a WHERE a.v + 1 < (SELECT MAX(w) FROM b)",
    # A bare extremum item is copied, so its column is as narrow as the one it reads.
    "narrow AS SELECT a.id, (SELECT MAX(i) FROM n WHERE n.k = a.k) AS mi, "
    "(SELECT MIN(f) FROM n WHERE n.k = a.k) AS mf FROM a",
]

_CHURN = [
    (None, {}),
    inserting("c", {1: (10, 9)}),
    # Every b group, and b itself, empty: COUNT reads 0, everything else NULL.
    inserting("b", {1: (10, 4), 2: (10, 10)}),
    # A genuine 0 minimum over the whole of b.
    inserting("b", {3: (20, 0)}),
    # Group 30 holds one value twice, which `= ALL` admits; then a second value.
    inserting("b", {4: (30, 0), 5: (30, 0)}),
    inserting("b", {6: (30, 1)}),
    inserting("n", {1: (10, 7, 1.5), 2: (10, -3, -2.25), 3: (20, 2147483647, 0.5)}),
    inserting("d", {1: (5,)}),
    inserting("d", {2: (None,)}),
    # The MIN of group 10 is retracted and re-derives from history.
    ("DELETE FROM b WHERE id = 1", "b", {1: None}),
    # Both extrema of group 10 are retracted and re-derive at their own width.
    ("DELETE FROM n WHERE id = 1", "n", {1: None}),
    ("DELETE FROM n WHERE id = 2", "n", {2: None}),
    # Only a NULL left in d: SUM is NULL again.
    ("DELETE FROM d WHERE id = 1", "d", {1: None}),
    ("DELETE FROM b", "b", {2: None, 3: None, 4: None, 5: None, 6: None}),
]


def test_a_scalar_subquery_reads_its_groups_ground_value_through_churn(client):
    """Every placement of a correlated aggregate — projected, compared in a
    WHERE, inside a CASE and under OR, over the outer relation itself, stacked
    with a second one — reads its group's value, and an outer row with no group
    reads the ground value. The ordering quantifiers become an extremum plus an
    existence conjunct, since ANY(∅) is a definite FALSE and ALL(∅) TRUE, which is
    what makes a negated ANY over an empty group TRUE; `= ALL` and `<> ANY` compare
    against both extrema of one reduce, so a group holding one value twice is
    admitted and one holding two values is not. The uncorrelated forms join
    on the finalized ground value: NULL for MIN/MAX/SUM, so `v < MAX` and
    `v = MIN` admit nothing where a raw 0 would admit `v = 0` and `v < 0`, and 0
    for COUNT. A bare MIN/MAX item over an INT and a FLOAT column is stored at that
    column's width."""
    # k=10 sums to 105, so only a row that is its whole group reaches `own_group`;
    # v = 0 and v = -7 are the values a raw 0 ground would admit.
    a = {1: (10, 100), 2: (10, 5), 3: (20, 7), 4: (30, 0), 5: (40, -7)}
    client.execute_sql(
        "CREATE TABLE a (id BIGINT NOT NULL PRIMARY KEY, k BIGINT NOT NULL, v BIGINT NOT NULL); "
        "CREATE TABLE b (id BIGINT NOT NULL PRIMARY KEY, k BIGINT NOT NULL, w BIGINT NOT NULL); "
        "CREATE TABLE c (id BIGINT NOT NULL PRIMARY KEY, k BIGINT NOT NULL, x BIGINT NOT NULL); "
        "CREATE TABLE d (id BIGINT NOT NULL PRIMARY KEY, y BIGINT); "
        "CREATE TABLE n (id BIGINT NOT NULL PRIMARY KEY, k BIGINT NOT NULL, i INT NOT NULL, f FLOAT NOT NULL); "
        + "; ".join(f"CREATE VIEW {v}" for v in _VIEWS) + "; "
        + f"INSERT INTO a VALUES {values((i, *r) for i, r in a.items())}")

    state = {"b": {}, "c": {}, "d": {}, "n": {}}
    for sql in churn(client, state, _CHURN):
        b, c, d = state["b"], state["c"], state["d"]
        ws = {i: [w for bk, w in b.values() if bk == k] for i, (k, _) in a.items()}
        every_w = [w for _, w in b.values()]
        top, low = max(every_w, default=None), min(every_w, default=None)
        dsum = agg("SUM", [y for (y,) in d.values()])

        def ids(keep):
            return {(i,): 1 for i, (k, v) in a.items() if keep(i, k, v)}

        assert bag(scanned(client, "proj"), "id", "c", "s", "mn", "mx", "av") == {
            (i, *(agg(f, g) for f in ("COUNT", "SUM", "MIN", "MAX", "AVG"))): 1 for i, g in ws.items()}, sql
        assert bag(scanned(client, "filtered"), "id", "c") == {
            (i, sum(w > 5 for w in g)): 1 for i, g in ws.items()}, sql
        big = {i: [w for w in g if w > 5] for i, g in ws.items()}
        assert bag(scanned(client, "agg_filter"), "id", "c", "s", "g") == {
            (i, len(g), agg("SUM", g), max((w for w in every_w if w > 5), default=None)): 1
            for i, g in big.items()}, sql
        assert bag(scanned(client, "at_least_two"), "id") == ids(lambda i, k, v: len(ws[i]) >= 2), sql
        assert bag(scanned(client, "mixed"), "id", "hit") == {
            (i, int(bool(ws[i]))): 1 for i, (_, v) in a.items() if v > 0 or _GT(agg("SUM", ws[i]), 100)}, sql
        assert bag(scanned(client, "own_group"), "id") == ids(
            lambda i, k, v: v >= sum(ov for ok, ov in a.values() if ok == k)), sql
        assert bag(scanned(client, "stacked"), "id", "sb", "sc") == {
            (i, agg("SUM", ws[i]), agg("SUM", [x for ck, x in c.values() if ck == k])): 1
            for i, (k, _) in a.items()}, sql
        assert bag(scanned(client, "coalesced"), "id", "c") == {(i, len(g)): 1 for i, g in ws.items()}, sql
        for name in ("not_null", "global_not_null"):
            assert bag(scanned(client, name), "id") == ids(lambda i, k, v: True), (sql, name)
        b_keys = {bk for bk, _ in b.values()}
        assert bag(scanned(client, "eq_any"), "id") == ids(lambda i, k, v: k in b_keys), sql
        assert bag(scanned(client, "ne_all"), "id") == ids(lambda i, k, v: k not in b_keys), sql
        lt_any = lambda i, k, v: bool(ws[i]) and v < max(ws[i])  # noqa: E731
        assert bag(scanned(client, "lt_any"), "id") == ids(lt_any), sql
        assert bag(scanned(client, "ge_all"), "id") == ids(
            lambda i, k, v: not ws[i] or v >= max(ws[i])), sql
        assert bag(scanned(client, "not_lt_any"), "id") == ids(lambda i, k, v: not lt_any(i, k, v)), sql
        for name in ("global_lt_any", "lt_max"):
            assert bag(scanned(client, name), "id") == ids(lambda i, k, v: _GT(top, v)), (sql, name)
        assert bag(scanned(client, "composed"), "id", "c") == {
            (i, len(ws[i])): 1 for i, (_, v) in a.items() if _GT(top, v)}, sql
        assert bag(scanned(client, "eq_min"), "id") == ids(lambda i, k, v: _EQ(v, low)), sql
        assert bag(scanned(client, "eq_count"), "id") == ids(lambda i, k, v: v == len(b)), sql
        assert bag(scanned(client, "eq_sum"), "id") == ids(lambda i, k, v: _EQ(v, dsum)), sql
        assert bag(scanned(client, "lt_sum"), "id") == ids(lambda i, k, v: _GT(dsum, v)), sql
        assert bag(scanned(client, "global_proj"), "id", "n", "mx") == {(i, len(b), top): 1 for i in a}, sql
        assert bag(scanned(client, "ne_count"), "id") == ids(lambda i, k, v: v != len(b)), sql
        assert bag(scanned(client, "global_ge_all"), "id") == ids(lambda i, k, v: top is None or v >= top), sql
        assert bag(scanned(client, "not_global_lt_any"), "id") == ids(lambda i, k, v: not _GT(top, v)), sql
        eq_all = lambda i, k, v: all(w == v for w in ws[i])  # noqa: E731
        assert bag(scanned(client, "eq_all"), "id") == ids(eq_all), sql
        assert bag(scanned(client, "ne_any"), "id") == ids(lambda i, k, v: not eq_all(i, k, v)), sql
        global_eq_all = lambda i, k, v: all(bk == k for bk in b_keys)  # noqa: E731
        assert bag(scanned(client, "global_eq_all"), "id") == ids(global_eq_all), sql
        assert bag(scanned(client, "not_global_eq_all"), "id") == ids(
            lambda i, k, v: not global_eq_all(i, k, v)), sql
        assert bag(scanned(client, "avg_cmp"), "id") == ids(
            lambda i, k, v: bool(every_w) and v < sum(every_w) / len(every_w)), sql
        assert bag(scanned(client, "or_global"), "id") == ids(lambda i, k, v: v == 0 or _GT(v, low)), sql
        assert bag(scanned(client, "shifted"), "id") == ids(lambda i, k, v: _GT(top, v + 1)), sql
        ns = {i: [(ni, nf) for nk, ni, nf in state["n"].values() if nk == k] for i, (k, _) in a.items()}
        assert bag(scanned(client, "narrow"), "id", "mi", "mf") == {
            (i, max((ni for ni, _ in g), default=None), min((nf for _, nf in g), default=None)): 1
            for i, g in ns.items()}, sql
