"""GROUP BY and the ungrouped (global) aggregate as dataflow shapes: the reduce
node, the value index its non-linear aggregates read, the finalize map above it,
and the HAVING filter above that.

Every assertion is a weighted bag, so a ghost or a doubled delta is a mismatch
rather than a plausible row set. Where an expectation would be a long literal it
is recomputed from the rows the test wrote, by each aggregate's SQL definition —
never read back from the engine. Value families (widths, strings, 16-byte types,
NULL against zero) are value_domain's; this file holds the value fixed.

Run with GNITZ_WORKERS=4: a GROUP BY shards each group whole onto one worker and
a global aggregate funnels or combines per-worker partials, so both routing
decisions are only real at W > 1.
"""

import math
from collections import Counter

import gnitz
import pytest
from _read import bag, canon, scanned
from _read import rows as select_rows
from _shapes import agg, groups
from _sql import churn, inserting, values


def _fold(vals):
    """`(COUNT, SUM, AVG, MIN, MAX)` over `vals`."""
    vals = list(vals)
    return tuple(agg(f, vals) for f in ("COUNT", "SUM", "AVG", "MIN", "MAX"))


_LONG1, _LONG2 = "long-heap-backed-key-1", "long-heap-backed-key-2"

# (statement, table, {pk: (g, s, a, n)}).
_GROUPED_CHURN = [
    # g=10's `a` averages to 7/3, g=20's `n` is all NULL, and only g=30 passes
    # `a > 100`; `s` is inline for "ab" and heap-backed for the long keys.
    inserting(
        "t",
        {
            1: (10, "ab", 1, 5),
            2: (10, "ab", 2, None),
            3: (10, _LONG1, 4, 15),
            4: (20, _LONG2, 5, None),
            5: (30, "ab", 200, None),
            6: (30, _LONG1, 300, None),
        },
    ),
    ("UPDATE t SET a = 9 WHERE pk = 3", "t", {3: (10, _LONG1, 9, 15)}),
    # The extremum's holder leaves: MIN/MAX recompute the next-best from history.
    ("DELETE FROM t WHERE pk = 3", "t", {3: None}),
    ("UPDATE t SET n = 0 WHERE pk = 2", "t", {2: (10, "ab", 2, 0)}),
    inserting("t", {7: (20, "ab", 6, 3)}),
    # g=20's last non-NULL `n` leaves; the group lives on at COUNT(*) 1.
    ("DELETE FROM t WHERE pk = 7", "t", {7: None}),
    ("DELETE FROM t WHERE g = 10", "t", {1: None, 2: None}),
    # A group born with every `n` NULL.
    inserting("t", {8: (10, "ab", 8, None)}),
]


def test_a_grouped_reduce_tracks_every_aggregate_through_churn(client):
    """COUNT/SUM/AVG/MIN/MAX over a NOT NULL and a nullable column after every
    epoch. The `lone_*` views carry no COUNT(*), so group existence rides on the
    hidden cardinality: an emptied group vanishes rather than surviving as a
    zero, and an all-NULL group is present with its aggregate NULL (0 for COUNT)
    — a COUNT(*) beside them would mask that gate. AVG and a nullable SUM put a
    finalize map above the reduce, which must carry a TEXT key (inline and
    heap-backed) and a compound key through. A WHERE runs below the fold, so a
    group whose every row fails it never appears. `COUNT(ALL n)` is `COUNT(n)`."""
    client.execute_sql(
        "CREATE TABLE t (pk BIGINT NOT NULL PRIMARY KEY, g BIGINT NOT NULL, s TEXT NOT NULL, "
        "a BIGINT NOT NULL, n BIGINT); "
        "CREATE VIEW every AS SELECT g, COUNT(*) AS c, SUM(a) AS sa, AVG(a) AS aa, "
        "MIN(a) AS mina, MAX(a) AS maxa, COUNT(n) AS cn, COUNT(ALL n) AS can, SUM(n) AS sn, "
        "AVG(n) AS an, MIN(n) AS minn, MAX(n) AS maxn FROM t GROUP BY g; "
        + "; ".join(
            f"CREATE VIEW lone_{f} AS SELECT g, {f}(n) AS m FROM t GROUP BY g" for f in ("count", "sum", "avg", "min")
        )
        + "; "
        "CREATE VIEW by_s AS SELECT s, AVG(a) AS aa, SUM(n) AS sn FROM t GROUP BY s; "
        "CREATE VIEW by_gs AS SELECT g, s, COUNT(*) AS c, AVG(a) AS aa FROM t GROUP BY g, s; "
        "CREATE VIEW filtered AS SELECT g, COUNT(*) AS c, SUM(a) AS sa FROM t "
        "WHERE a > 100 GROUP BY g"
    )

    state = {"t": {}}
    for sql in churn(client, state, _GROUPED_CHURN):
        rows = state["t"]
        by_g = {
            g: (len(rs), _fold(r[2] for r in rs), _fold(r[3] for r in rs))
            for g, rs in groups(rows.values(), lambda r: r[0]).items()
        }

        assert bag(
            scanned(client, "every"), "g", "c", "sa", "aa", "mina", "maxa", "cn", "can", "sn", "an", "minn", "maxn"
        ) == {(g, c, *fa[1:], fn[0], *fn): 1 for g, (c, fa, fn) in by_g.items()}, sql
        for f, i in (("count", 0), ("sum", 1), ("avg", 2), ("min", 3)):
            assert bag(scanned(client, f"lone_{f}"), "g", "m") == {(g, fn[i]): 1 for g, (_, _, fn) in by_g.items()}, (
                sql,
                f,
            )
        assert bag(scanned(client, "by_s"), "s", "aa", "sn") == {
            (s, _fold(r[2] for r in rs)[2], _fold(r[3] for r in rs)[1]): 1
            for s, rs in groups(rows.values(), lambda r: r[1]).items()
        }, sql
        assert bag(scanned(client, "by_gs"), "g", "s", "c", "aa") == {
            (g, s, len(rs), _fold(r[2] for r in rs)[2]): 1
            for (g, s), rs in groups(rows.values(), lambda r: r[:2]).items()
        }, sql
        assert bag(scanned(client, "filtered"), "g", "c", "sa") == {
            (g, len(rs), sum(r[2] for r in rs)): 1
            for g, rs in groups([r for r in rows.values() if r[2] > 100], lambda r: r[0]).items()
        }, sql


def test_a_reduce_over_a_derived_delta_sees_only_net_changes(client):
    """Two reduce inputs that are another operator's output deltas: a DISTINCT,
    whose boundary crossings reach COUNT(*) once per pair, through duplicate
    carriers and a cross-group move; and another reduce, whose emptied group must
    vanish rather than feed a phantom `(s=0, c=1)` downstream. A join's output
    delta is test_groupby_chain.py's."""
    client.execute_sql(
        "CREATE TABLE e (pk BIGINT NOT NULL PRIMARY KEY, g BIGINT NOT NULL, k BIGINT NOT NULL); "
        "CREATE VIEW d AS SELECT DISTINCT g, k FROM e; "
        "CREATE VIEW dc AS SELECT g, COUNT(*) AS c FROM d GROUP BY g; "
        "CREATE VIEW iv AS SELECT g, SUM(k) AS s FROM e GROUP BY g; "
        "CREATE VIEW ov AS SELECT s, COUNT(*) AS c FROM iv GROUP BY s"
    )

    rows = {}
    for sql in churn(
        client,
        {"e": rows},
        [
            inserting("e", {1: (1, 7), 2: (1, 7), 3: (1, 8), 4: (2, 9), 5: (2, 10)}),
            ("DELETE FROM e WHERE pk = 1", "e", {1: None}),
            ("DELETE FROM e WHERE pk = 2", "e", {2: None}),
            inserting("e", {6: (2, 9)}),
            ("UPDATE e SET k = 9 WHERE pk = 5", "e", {5: (2, 9)}),
            # One epoch retracting a pair from one group and inserting it into another.
            ("UPDATE e SET g = 1 WHERE pk = 4", "e", {4: (1, 9)}),
            ("DELETE FROM e WHERE g = 2", "e", {5: None, 6: None}),
        ],
    ):
        by_g = groups(rows.values(), lambda r: r[0])
        assert bag(scanned(client, "dc"), "g", "c") == {(g, len({k for _, k in rs})): 1 for g, rs in by_g.items()}, sql
        assert bag(scanned(client, "ov"), "s", "c") == {
            sc: 1 for sc in Counter(sum(k for _, k in rs) for rs in by_g.values()).items()
        }, sql


# HAVING predicate -> the groups it admits before and after pk 1 leaves. Over
# k=10 {5, NULL}, k=20 {NULL}, k=30 {0}, k=40 {5, -5}, a genuine zero sum, a
# genuine zero extremum and an all-NULL group are present at once; the delete
# leaves k=10 all-NULL while its raw SUM column nets back to zero bytes.
_HAVING = {
    "COUNT(*) > 1": ({10, 40}, {40}),
    "COUNT(*) = 1": ({20, 30}, {10, 20, 30}),
    "NOT (COUNT(*) = 1)": ({10, 40}, {40}),
    "COUNT(*) IN (1, 3)": ({20, 30}, {10, 20, 30}),
    "CASE WHEN COUNT(*) > 1 THEN 1 ELSE 0 END = 1": ({10, 40}, {40}),
    "COUNT(*) IS NOT NULL": ({10, 20, 30, 40}, {10, 20, 30, 40}),
    "COUNT(*) IS NULL": (set(), set()),
    "SUM(v) * 2 > 5": ({10}, set()),
    "SUM(v) BETWEEN 0 AND 4": ({30, 40}, {30, 40}),
    "SUM(v) IS NULL": ({20}, {10, 20}),
    "SUM(v) = 0": ({30, 40}, {30, 40}),
    "SUM(v) IS DISTINCT FROM 5": ({20, 30, 40}, {10, 20, 30, 40}),
    "SUM(v) IN (0, 5)": ({10, 30, 40}, {30, 40}),
    "COALESCE(SUM(v), -1) = -1": ({20}, {10, 20}),
    "ABS(SUM(v)) > 3": ({10}, set()),
    "(k + SUM(v)) IS NULL": ({20}, {10, 20}),
    "MIN(v) IS NULL": ({20}, {10, 20}),
    "MIN(v) IS NOT NULL": ({10, 30, 40}, {30, 40}),
    "MIN(v) = 0": ({30}, {30}),
    "MIN(h.v) > 3": ({10}, set()),
    "MAX(v) <= 10": ({10, 30, 40}, {30, 40}),
}


def test_having_filters_groups_on_the_grouped_relation(client):
    """HAVING is a full expression over the grouped relation: `Mul`, `NOT`, CASE
    and the `BETWEEN` desugar bind there, and an aggregate buried in one is
    materialised in the reduce though the SELECT list never names it. A NULL
    aggregate is UNKNOWN — reading the raw column's zero bytes would admit it as a
    genuine 0 — while COUNT(*) is never NULL and folds. HAVING binds before the
    projection, so it may name an unprojected group column and must use a group
    column's source name where SELECT aliases it; a null test on a PK group column
    folds at plan time, for a single-column and a compound key alike; and a
    SMALLINT MAX is read at its own width by both HAVING and the projection."""
    client.execute_sql(
        "CREATE TABLE h (pk BIGINT NOT NULL PRIMARY KEY, k BIGINT NOT NULL, v BIGINT, "
        "w SMALLINT NOT NULL); "
        "CREATE TABLE h2 (a BIGINT NOT NULL, b BIGINT NOT NULL, PRIMARY KEY (a, b)); "
        + "; ".join(
            f"CREATE VIEW p{i} AS SELECT k, COUNT(*) AS c FROM h GROUP BY k HAVING {p}" for i, p in enumerate(_HAVING)
        )
        + "; "
        "CREATE VIEW unprojected_key AS SELECT k, COUNT(*) AS c FROM h GROUP BY k, v HAVING v > 0; "
        "CREATE VIEW aliased AS SELECT k AS x, COUNT(*) AS c FROM h GROUP BY k HAVING k > 25; "
        "CREATE VIEW unprojected_agg AS SELECT k FROM h GROUP BY k HAVING COUNT(*) > 1; "
        "CREATE VIEW pk_null AS SELECT pk, COUNT(*) AS c FROM h GROUP BY pk HAVING pk IS NULL; "
        "CREATE VIEW pk_not_null AS SELECT pk, COUNT(*) AS c FROM h GROUP BY pk HAVING pk IS NOT NULL; "
        "CREATE VIEW compound_pk AS SELECT a, b, COUNT(*) AS c FROM h2 GROUP BY a, b "
        "HAVING a IS NOT NULL; "
        "CREATE VIEW narrow AS SELECT k, MAX(w) AS m FROM h GROUP BY k HAVING MAX(w) > 1000; "
        "INSERT INTO h VALUES (1, 10, 5, 900), (2, 10, NULL, 1500), (3, 20, NULL, 30000), "
        "(4, 30, 0, 1000), (5, 40, 5, -32768), (6, 40, -5, 7); "
        "INSERT INTO h2 VALUES (5, 6), (5, 7)"
    )

    # (statement, each group's COUNT(*), the groups holding a positive `v`).
    for step, (sql, counts, positive) in enumerate(
        [
            (None, {10: 2, 20: 1, 30: 1, 40: 2}, (10, 40)),
            ("DELETE FROM h WHERE pk = 1", {10: 1, 20: 1, 30: 1, 40: 2}, (40,)),
        ]
    ):
        if sql:
            client.execute_sql(sql)
        for i, (pred, admitted) in enumerate(_HAVING.items()):
            assert bag(scanned(client, f"p{i}"), "k", "c") == {(k, counts[k]): 1 for k in admitted[step]}, (step, pred)
        assert bag(scanned(client, "unprojected_key"), "k", "c") == {(k, 1): 1 for k in positive}
        assert bag(scanned(client, "aliased"), "x", "c") == {(30, 1): 1, (40, 2): 1}
        assert bag(scanned(client, "unprojected_agg"), "k") == {(k,): 1 for k, c in counts.items() if c > 1}
        assert bag(scanned(client, "pk_null"), "pk", "c") == {}
        assert bag(scanned(client, "pk_not_null"), "pk", "c") == {(pk, 1): 1 for pk in range(1 + step, 7)}
        assert bag(scanned(client, "compound_pk"), "a", "b", "c") == {(5, 6, 1): 1, (5, 7, 1): 1}
        assert bag(scanned(client, "narrow"), "k", "m") == {(10, 1500): 1, (20, 30000): 1}


def test_a_global_aggregate_is_one_row_over_any_source(client):
    """No GROUP BY is one logical group, and SQL requires exactly one output row
    even over an empty or fully retracted source: the ground row supplies COUNT 0
    and every other aggregate NULL. MIN/MAX funnel every row onto one worker;
    `two_phase` is all-linear, so each worker folds a partial and the partials
    combine — weight-exact at any worker count, and a COUNT over a *fresh*
    all-NULL column must ground to 0 there too. A lone aggregate grounds when the
    cardinality gate sheds its computed row; a projection computed on the way in
    or out keeps the one row; a COUNT over a NOT NULL column counts rows even
    where a derived table's projection is all that carries the column; and
    HAVING filters the ground row like any other,
    so `SUM(a) = 0` admits a genuine zero sum and never the ground's NULL."""
    client.execute_sql(
        "CREATE TABLE t (pk BIGINT NOT NULL PRIMARY KEY, a BIGINT NOT NULL, n BIGINT); "
        "CREATE VIEW funnel AS SELECT COUNT(*) AS c, SUM(a) AS sa, AVG(a) AS aa, MIN(a) AS lo, "
        "MAX(a) AS hi FROM t; "
        "CREATE VIEW two_phase AS SELECT COUNT(*) AS c, SUM(a) AS sa, AVG(a) AS aa, COUNT(n) AS cn "
        "FROM t; "
        "CREATE VIEW nullable AS SELECT COUNT(n) AS cn, SUM(n) AS sn, AVG(n) AS an, MIN(n) AS lo, "
        "MAX(n) AS hi FROM t; "
        "CREATE VIEW lone_count AS SELECT COUNT(n) AS cn FROM t; "
        "CREATE VIEW lone_sum AS SELECT SUM(a) AS sa FROM t; "
        "CREATE VIEW count_not_null AS SELECT COUNT(a) AS ca FROM (SELECT pk, a FROM t) d; "
        "CREATE VIEW computed AS SELECT COUNT(*) + 1 AS c, SUM(a * 2) AS s, 'x' AS lit FROM t; "
        "CREATE VIEW having_count AS SELECT COUNT(*) AS c FROM t HAVING COUNT(*) > 2; "
        "CREATE VIEW having_zero AS SELECT SUM(a) AS s FROM t HAVING SUM(a) = 0"
    )

    mixed = {pk: ((pk * 7) % 50, None if pk % 3 == 0 else pk) for pk in range(10, 50)}
    rows = {}
    for sql in churn(
        client,
        {"t": rows},
        [
            (None, {}),
            # A genuine zero sum, with `n` fresh and all NULL.
            inserting("t", {1: (5, None), 2: (-5, None)}),
            inserting("t", mixed),
            ("UPDATE t SET a = 100 WHERE pk = 15", "t", {15: (100, mixed[15][1])}),
            ("UPDATE t SET n = 9 WHERE pk = 12", "t", {12: (mixed[12][0], 9)}),
            (
                "DELETE FROM t WHERE pk IN (1, " + ", ".join(map(str, range(11, 50, 2))) + ")",
                "t",
                {pk: None for pk in [1, *range(11, 50, 2)]},
            ),
            ("DELETE FROM t", "t", {pk: None for pk in [2, *range(10, 50, 2)]}),
            inserting("t", {99: (3, 4)}),
        ],
    ):
        c = len(rows)
        _, sa, aa, lo, hi = _fold(a for a, _ in rows.values())
        fn = _fold(n for _, n in rows.values())

        assert bag(scanned(client, "funnel"), "c", "sa", "aa", "lo", "hi") == {(c, sa, aa, lo, hi): 1}, sql
        assert bag(scanned(client, "two_phase"), "c", "sa", "aa", "cn") == {(c, sa, aa, fn[0]): 1}, sql
        assert bag(scanned(client, "nullable"), "cn", "sn", "an", "lo", "hi") == {fn: 1}, sql
        assert bag(scanned(client, "lone_count"), "cn") == {(fn[0],): 1}, sql
        assert bag(scanned(client, "lone_sum"), "sa") == {(sa,): 1}, sql
        assert bag(scanned(client, "count_not_null"), "ca") == {(c,): 1}, sql
        assert bag(scanned(client, "computed"), "c", "s", "lit") == {(c + 1, None if sa is None else 2 * sa, "x"): 1}, (
            sql
        )
        assert bag(scanned(client, "having_count"), "c") == ({(c,): 1} if c > 2 else {}), sql
        assert bag(scanned(client, "having_zero"), "s") == ({(0,): 1} if sa == 0 else {}), sql


def test_a_distinct_aggregate_is_distinct_composed_into_the_aggregate(client):
    """`agg(DISTINCT x)` is the plain aggregate over the set of distinct
    (group cols, x), so it tracks the churn like its definition: NULL is not a
    distinct value, a group whose only value is NULL still exists, and a
    cross-group move crosses both groups' boundaries. Every DISTINCT aggregate of
    one argument reads one set, including in HAVING and over a computed argument
    or group key; `MIN`/`MAX(DISTINCT x)` is the plain aggregate over the rows."""
    client.execute_sql(
        "CREATE TABLE ev (pk BIGINT NOT NULL PRIMARY KEY, k BIGINT NOT NULL, u BIGINT, "
        "s TEXT NOT NULL); "
        "CREATE VIEW per_k AS SELECT k, COUNT(DISTINCT u) AS n FROM ev GROUP BY k; "
        "CREATE VIEW overall AS SELECT COUNT(DISTINCT s) AS n FROM ev; "
        "CREATE VIEW in_having AS SELECT k, COUNT(DISTINCT s) AS n FROM ev GROUP BY k "
        "HAVING COUNT(DISTINCT s) > 1; "
        "CREATE VIEW shared AS SELECT k, SUM(DISTINCT u) AS su, MAX(DISTINCT u) AS mu, "
        "COUNT(DISTINCT u) AS n FROM ev WHERE k < 30 GROUP BY k; "
        "CREATE VIEW computed AS SELECT COUNT(DISTINCT u % 2) AS n FROM ev GROUP BY k * 2; "
        "CREATE VIEW plain AS SELECT k, MAX(DISTINCT u) AS mu, MIN(DISTINCT pk) AS lo, "
        "COUNT(*) AS c FROM ev GROUP BY k"
    )

    rows = {}
    for sql in churn(
        client,
        {"ev": rows},
        [
            inserting(
                "ev",
                {
                    1: (10, 7, "a"),
                    2: (10, 7, "b"),
                    3: (10, 8, "a"),
                    4: (20, 7, "a"),
                    5: (20, None, "a"),
                    6: (30, None, "c"),
                },
            ),
            ("DELETE FROM ev WHERE pk = 1", "ev", {1: None}),
            ("DELETE FROM ev WHERE pk = 2", "ev", {2: None}),
            ("UPDATE ev SET k = 10 WHERE pk = 4", "ev", {4: (10, 7, "a")}),
            inserting("ev", {7: (20, 1, "z")}),
            ("DELETE FROM ev WHERE pk = 6", "ev", {6: None}),
        ],
    ):
        by_k = {k: (rs, {r[1] for r in rs} - {None}) for k, rs in groups(rows.values(), lambda r: r[0]).items()}

        assert bag(scanned(client, "per_k"), "k", "n") == {(k, len(us)): 1 for k, (_, us) in by_k.items()}, sql
        assert bag(scanned(client, "overall"), "n") == {(len({r[2] for r in rows.values()}),): 1}, sql
        assert bag(scanned(client, "in_having"), "k", "n") == {
            (k, len({r[2] for r in rs})): 1 for k, (rs, _) in by_k.items() if len({r[2] for r in rs}) > 1
        }, sql
        assert bag(scanned(client, "shared"), "k", "su", "mu", "n") == {
            (k, sum(us) if us else None, max(us, default=None), len(us)): 1 for k, (_, us) in by_k.items() if k < 30
        }, sql
        assert bag(scanned(client, "computed"), "n") == Counter(
            (len({u % 2 for u in us}),) for _, us in by_k.values()
        ), sql
        assert bag(scanned(client, "plain"), "k", "mu", "lo", "c") == {
            (k, max(us, default=None), min(pk for pk, r in rows.items() if r[0] == k), len(rs)): 1
            for k, (rs, us) in by_k.items()
        }, sql


def test_a_plain_aggregate_beside_a_distinct_one_reads_the_rows(client):
    """A plain aggregate beside `agg(DISTINCT x)` reads the raw rows, not the
    distinct set: the reduce reads the union of the rows and the set, each
    aggregate the rows of its own. A NULL group key is one group in both, a NULL
    `x` one element of the set the DISTINCT aggregate skips, and the ungrouped
    form over no rows is the one row of zero counts. Grouped by the key, each
    `(group cols, x)` is one row already, so both SUMs read the rows."""
    client.execute_sql(
        "CREATE TABLE ev (pk BIGINT NOT NULL PRIMARY KEY, k BIGINT, u BIGINT, f DOUBLE); "
        "CREATE VIEW mixed AS SELECT k, COUNT(DISTINCT u) AS d, COUNT(*) AS c, COUNT(u) AS cu, "
        "SUM(u) AS su, SUM(DISTINCT u) AS sd, MIN(u) AS lo, MAX(f) AS hf FROM ev GROUP BY k; "
        "CREATE VIEW overall AS SELECT COUNT(DISTINCT u) AS d, COUNT(*) AS c, SUM(u) AS su FROM ev; "
        "CREATE VIEW in_having AS SELECT k, COUNT(DISTINCT u) AS d FROM ev GROUP BY k "
        "HAVING SUM(u) > 10; "
        "CREATE VIEW keyed AS SELECT pk, SUM(DISTINCT u) AS sd, SUM(u) AS su FROM ev GROUP BY pk"
    )
    assert bag(scanned(client, "overall"), "d", "c", "su") == {(0, 0, None): 1}

    rows = {}
    for sql in churn(
        client,
        {"ev": rows},
        [
            inserting(
                "ev",
                {
                    1: (10, 7, 0.5),
                    2: (10, 7, None),
                    3: (10, 8, 2.0),
                    4: (None, 7, 1.0),
                    5: (None, None, None),
                    6: (20, None, 4.0),
                },
            ),
            ("DELETE FROM ev WHERE pk = 1", "ev", {1: None}),
            ("UPDATE ev SET u = 9 WHERE pk = 2", "ev", {2: (10, 9, None)}),
            ("UPDATE ev SET k = 20 WHERE pk = 3", "ev", {3: (20, 8, 2.0)}),
            inserting("ev", {7: (None, 7, -1.0)}),
            ("DELETE FROM ev WHERE pk = 6", "ev", {6: None}),
        ],
    ):
        by_k = groups(rows.values(), lambda r: r[0])
        want = {}
        for k, rs in by_k.items():
            us = [r[1] for r in rs if r[1] is not None]
            fs = [r[2] for r in rs if r[2] is not None]
            want[
                (
                    k,
                    len(set(us)),
                    len(rs),
                    len(us),
                    sum(us) if us else None,
                    sum(set(us)) if us else None,
                    min(us, default=None),
                    max(fs, default=None),
                )
            ] = 1
        assert bag(scanned(client, "mixed"), "k", "d", "c", "cu", "su", "sd", "lo", "hf") == want, sql
        us = [r[1] for r in rows.values() if r[1] is not None]
        assert bag(scanned(client, "overall"), "d", "c", "su") == {
            (len(set(us)), len(rows), sum(us) if us else None): 1
        }, sql
        assert bag(scanned(client, "keyed"), "pk", "sd", "su") == {(pk, r[1], r[1]): 1 for pk, r in rows.items()}, sql
        assert bag(scanned(client, "in_having"), "k", "d") == {
            (k, len({r[1] for r in rs} - {None})): 1
            for k, rs in by_k.items()
            if sum(r[1] for r in rs if r[1] is not None) > 10
        }, sql


# (statement, table, {pk: (k, a, b, s, f)}). `k` is a nullable TEXT group key,
# `a` a nullable DISTINCT argument, `b` and `s` NOT NULL ones; the floats are
# dyadic, so a sum of them is exact in any order.
_DISTINCT_CHURN = [
    inserting(
        "ev",
        {
            1: ("x", 1, 1, "p", 0.5),
            2: ("x", 1, 2, "q", None),
            3: ("x", None, 2, "p", 2.0),
            4: ("y", 3, 5, "p", 0.25),
            5: (None, 3, 5, "r", 1.0),
            6: (None, None, 7, "r", None),
        },
    ),
    # `a` = 1 keeps a carrier in "x"; `b` = 1 loses its last one.
    ("DELETE FROM ev WHERE pk = 1", "ev", {1: None}),
    ("DELETE FROM ev WHERE pk = 2", "ev", {2: None}),
    # A value back from zero, and one gaining a second carrier.
    inserting("ev", {7: ("x", 1, 1, "q", -1.5), 8: ("y", 3, 5, "p", 4.0)}),
    # A move across groups crosses both groups' boundaries.
    ("UPDATE ev SET k = 'y' WHERE pk = 3", "ev", {3: ("y", None, 2, "p", 2.0)}),
    ("UPDATE ev SET a = NULL WHERE pk = 7", "ev", {7: ("x", None, 1, "q", -1.5)}),
    ("UPDATE ev SET b = 9, s = 'z' WHERE pk = 8", "ev", {8: ("y", 3, 9, "z", 4.0)}),
    ("DELETE FROM ev WHERE k IS NULL", "ev", {5: None, 6: None}),
    inserting("ev", {9: (None, 4, 4, "s", 0.5)}),
]

_DISTINCT_BODIES = {
    "multi": "SELECT k, COUNT(DISTINCT a) AS da, COUNT(DISTINCT b) AS db, SUM(DISTINCT b) AS sb, "
    "COUNT(DISTINCT s) AS ds, COUNT(*) AS c, SUM(a) AS sa, MIN(s) AS lo, MAX(b) AS hi, "
    "AVG(f) AS af, SUM(f) AS sf FROM ev GROUP BY k",
    "two": "SELECT COUNT(DISTINCT a) AS da, COUNT(DISTINCT b) AS db FROM ev",
    "mixed": "SELECT COUNT(DISTINCT a) AS da, SUM(DISTINCT b) AS sb, COUNT(*) AS c, MAX(f) AS mf FROM ev",
    "having": "SELECT k, COUNT(DISTINCT a) AS da, COUNT(DISTINCT b) AS db FROM ev GROUP BY k "
    "HAVING COUNT(DISTINCT a) < COUNT(DISTINCT b)",
    "filtered": "SELECT k, COUNT(DISTINCT a) FILTER (WHERE b > 1) AS fa, COUNT(DISTINCT a) AS da, "
    "SUM(DISTINCT b) FILTER (WHERE s <> 'p') AS fb FROM ev GROUP BY k",
    "averaged": "SELECT k, AVG(DISTINCT b) AS ab, AVG(DISTINCT a) AS aa, MIN(DISTINCT a) AS ma, "
    "COUNT(DISTINCT s) AS ds FROM ev GROUP BY k",
}

_DISTINCT_COLS = {
    "multi": ("k", "da", "db", "sb", "ds", "c", "sa", "lo", "hi", "af", "sf"),
    "two": ("da", "db"),
    "mixed": ("da", "sb", "c", "mf"),
    "having": ("k", "da", "db"),
    "filtered": ("k", "fa", "da", "fb"),
    "averaged": ("k", "ab", "aa", "ma", "ds"),
}


def _distinct_want(rows):
    """Each of `_DISTINCT_BODIES` over `rows`, by its SQL definition."""
    by_k = groups(rows.values(), lambda r: r[0])

    def col(rs, i):
        return [r[i] for r in rs]

    def distinct(vals):
        return sorted({v for v in vals if v is not None})

    everything = list(rows.values())
    return {
        "multi": {
            (
                k,
                len(distinct(col(rs, 1))),
                len(distinct(col(rs, 2))),
                sum(distinct(col(rs, 2))),
                len(distinct(col(rs, 3))),
                len(rs),
                agg("SUM", col(rs, 1)),
                min(col(rs, 3)),
                max(col(rs, 2)),
                agg("AVG", col(rs, 4)),
                agg("SUM", col(rs, 4)),
            ): 1
            for k, rs in by_k.items()
        },
        "two": {(len(distinct(col(everything, 1))), len(distinct(col(everything, 2)))): 1},
        "mixed": {
            (
                len(distinct(col(everything, 1))),
                agg("SUM", distinct(col(everything, 2))),
                len(everything),
                agg("MAX", col(everything, 4)),
            ): 1
        },
        "having": {
            (k, len(distinct(col(rs, 1))), len(distinct(col(rs, 2)))): 1
            for k, rs in by_k.items()
            if len(distinct(col(rs, 1))) < len(distinct(col(rs, 2)))
        },
        "filtered": {
            (
                k,
                len(distinct(r[1] for r in rs if r[2] > 1)),
                len(distinct(col(rs, 1))),
                agg("SUM", distinct(r[2] for r in rs if r[3] != "p")),
            ): 1
            for k, rs in by_k.items()
        },
        "averaged": {
            (
                k,
                agg("AVG", distinct(col(rs, 2))),
                agg("AVG", distinct(col(rs, 1))),
                agg("MIN", col(rs, 1)),
                len(distinct(col(rs, 3))),
            ): 1
            for k, rs in by_k.items()
        },
    }


def test_distinct_aggregates_over_several_arguments_each_read_their_own_set(client):
    """DISTINCT aggregates over several arguments beside plain ones, grouped by a
    nullable TEXT key and global: the reduce reads the union of the rows and each
    argument's (group cols, argument) set, every aggregate its own rows. Each
    epoch of the churn moves a distinct value across zero in its group, and every
    view is its definition over the rows, weights included. A view created after
    the churn, a backfill of the same body, holds the same Z-set; so does an
    ad-hoc SELECT of the body, and the global forms over no rows are the one row
    of zero counts and NULLs."""
    client.execute_sql(
        "CREATE TABLE ev (pk BIGINT NOT NULL PRIMARY KEY, k TEXT, a BIGINT, b BIGINT NOT NULL, "
        "s TEXT NOT NULL, f DOUBLE); "
        + "; ".join(f"CREATE VIEW {name} AS {body}" for name, body in _DISTINCT_BODIES.items())
    )
    assert bag(scanned(client, "two"), "da", "db") == {(0, 0): 1}
    assert bag(scanned(client, "mixed"), "da", "sb", "c", "mf") == {(0, None, 0, None): 1}

    rows = {}
    for sql in churn(client, {"ev": rows}, _DISTINCT_CHURN):
        want = _distinct_want(rows)
        for name, cols in _DISTINCT_COLS.items():
            assert bag(scanned(client, name), *cols) == want[name], (sql, name)

    for name, body in _DISTINCT_BODIES.items():
        client.execute_sql(f"CREATE VIEW {name}_again AS {body}")
        assert bag(scanned(client, f"{name}_again")) == bag(scanned(client, name)), name
        assert bag(select_rows(client, body), *_DISTINCT_COLS[name]) == want[name], name


def test_a_compound_group_key_is_emitted_in_source_key_order(client):
    """The grouping *list* is not the output key order: a reduce over a whole
    compound source key emits it in the key's declared order, whatever order the
    GROUP BY named its columns — `ka` must carry `a`'s values, not `b`'s. HAVING
    binds by source name against that output, so a filter on the leading column
    selects a different pair than one on the trailing column would. The
    four-column key is the widest a reduce carries, and a singleton group's
    retraction takes its extremes with it."""
    quads = [(1, 1, 1, 1, 10), (1, 1, 1, 2, 20), (1, 2, 3, 4, 30), (2, 1, 1, 1, 40)]
    client.execute_sql(
        "CREATE TABLE t2 (a BIGINT UNSIGNED NOT NULL, b BIGINT UNSIGNED NOT NULL, "
        "v BIGINT NOT NULL, PRIMARY KEY (a, b)); "
        "CREATE VIEW perm AS SELECT a AS ka, b AS kb, SUM(v) AS s FROM t2 GROUP BY b, a; "
        "CREATE VIEW hav AS SELECT a AS ka, b AS kb, SUM(v) AS s FROM t2 GROUP BY a, b HAVING a > 1; "
        "CREATE TABLE t4 (a INT UNSIGNED NOT NULL, b INT UNSIGNED NOT NULL, "
        "c INT UNSIGNED NOT NULL, d INT UNSIGNED NOT NULL, v BIGINT NOT NULL, "
        "PRIMARY KEY (a, b, c, d)); "
        "CREATE VIEW g4 AS SELECT a, b, c, d, COUNT(*) AS n, MIN(v) AS lo, MAX(v) AS hi "
        "FROM t4 GROUP BY a, b, c, d; "
        "INSERT INTO t2 VALUES (1, 7, 100), (2, 8, 200), (3, 1, 300); "
        f"INSERT INTO t4 VALUES {values(quads)}"
    )

    assert bag(scanned(client, "perm"), "ka", "kb", "s") == {(1, 7, 100): 1, (2, 8, 200): 1, (3, 1, 300): 1}
    # A `b > 1` mis-binding would keep (1,7) and (2,8) instead.
    assert bag(scanned(client, "hav"), "ka", "kb", "s") == {(2, 8, 200): 1, (3, 1, 300): 1}

    cols = ("a", "b", "c", "d", "n", "lo", "hi")
    assert bag(scanned(client, "g4"), *cols) == {(*q[:4], 1, q[4], q[4]): 1 for q in quads}
    client.execute_sql("DELETE FROM t4 WHERE a = 1 AND b = 1 AND c = 1 AND d = 2")
    assert bag(scanned(client, "g4"), *cols) == {(*q[:4], 1, q[4], q[4]): 1 for q in quads if q[3] != 2}


def _ln(x):
    """SQL `LN`: -inf at 0 and NaN below it, where Python raises."""
    return math.log(x) if x > 0 else (-math.inf if x == 0 else math.nan)


def _sqrt(x):
    """SQL `SQRT`: NaN below 0, where Python raises."""
    return math.sqrt(x) if x >= 0 else math.nan


def _ovf(x):
    """`x * 1e308 * 10.0`: the infinity of `x`'s sign, 0 at 0."""
    return x * 1e308 * 10.0


def _ieee(kind, f, xs):
    """The IEEE aggregate `kind` of `f` over `xs`, as `bag` reads it back."""
    return canon(agg(kind, [f(x) for x in xs]))


# (statement, table, {pk: (g, x)}). No group holds more than two irrational
# finite terms of a sum, so the engine's summation order cannot move its bits.
_NON_FINITE_CHURN = [
    inserting("t", {1: (1, 1.0), 2: (1, 0.0), 3: (1, 4.0), 4: (2, -1.0), 5: (2, 16.0), 6: (3, 4.0)}),
    ("DELETE FROM t WHERE pk = 2", "t", {2: None}),
    ("DELETE FROM t WHERE pk = 4", "t", {4: None}),
    ("UPDATE t SET x = 0.0 WHERE pk = 5", "t", {5: (2, 0.0)}),
    ("UPDATE t SET x = 16.0 WHERE pk = 5", "t", {5: (2, 16.0)}),
    inserting("t", {7: (3, -1.0)}),
    ("DELETE FROM t WHERE pk = 7", "t", {7: None}),
    ("UPDATE t SET x = 0.0 WHERE pk = 6", "t", {6: (3, 0.0)}),
]


def test_a_float_sum_returns_to_finite_once_its_non_finite_rows_leave(client):
    """A float SUM/AVG over values an IEEE domain error made +inf, -inf or NaN
    is that IEEE value while such a row is present — NaN for both infinities —
    and the sum of the rows left once it is retracted: a retraction never
    leaves `inf - inf` behind. `x * 1e308 * 10.0` overflows to the infinity of
    `x`'s sign. Held in a grouped view, a global view and an ad-hoc read."""
    body = (
        "SELECT g, SUM(SQRT(x)) AS sq, SUM(LN(x)) AS l, AVG(LN(x)) AS al, SUM(x * 1e308 * 10.0) AS o FROM t GROUP BY g"
    )
    client.execute_sql(
        "CREATE TABLE t (pk BIGINT NOT NULL PRIMARY KEY, g BIGINT NOT NULL, x DOUBLE NOT NULL); "
        f"CREATE VIEW grouped AS {body}; "
        "CREATE VIEW global AS SELECT SUM(SQRT(x)) AS sq, AVG(x * 1e308 * 10.0) AS ao FROM t"
    )

    rows = {}
    for sql in churn(client, {"t": rows}, _NON_FINITE_CHURN):
        want = {}
        for g, rs in groups(rows.values(), lambda r: r[0]).items():
            xs = [x for _, x in rs]
            want[(g, _ieee("SUM", _sqrt, xs), _ieee("SUM", _ln, xs), _ieee("AVG", _ln, xs), _ieee("SUM", _ovf, xs))] = 1
        assert bag(scanned(client, "grouped"), "g", "sq", "l", "al", "o") == want, sql
        assert bag(select_rows(client, body), "g", "sq", "l", "al", "o") == want, sql
        xs = [x for _, x in rows.values()]
        assert bag(scanned(client, "global"), "sq", "ao") == {(_ieee("SUM", _sqrt, xs), _ieee("AVG", _ovf, xs)): 1}, sql


def test_an_aggregate_filter_folds_only_the_rows_it_admits(client):
    """`agg(x) FILTER (WHERE c)` folds the rows where `c` is true: one whose `c`
    is false or NULL takes no part, so a group none of whose rows pass reads
    COUNT 0 and every other aggregate NULL — while the group itself, which an
    unfiltered COUNT(*) keeps alive, stays. Filtered and unfiltered calls of one
    function over one argument are different aggregates; HAVING may filter on a
    filtered one; a global fold keeps its one row; a DISTINCT aggregate dedups
    only the rows its filter admits; a windowed aggregate filters its partition's
    rows; and a plain SELECT folds the same way a view does."""
    client.execute_sql(
        "CREATE TABLE t (pk BIGINT NOT NULL PRIMARY KEY, g BIGINT NOT NULL, "
        "a BIGINT NOT NULL, n BIGINT); "
        "CREATE VIEW f AS SELECT g, COUNT(*) AS c, COUNT(*) FILTER (WHERE n > 2) AS cf, "
        "SUM(a) AS sa, SUM(a) FILTER (WHERE n > 2) AS saf, AVG(a) FILTER (WHERE n > 2) AS aaf, "
        "MIN(a) FILTER (WHERE n > 2) AS lof, MAX(a) FILTER (WHERE n > 2) AS hif, "
        "COUNT(n) FILTER (WHERE a < 50) AS cnf, COUNT(DISTINCT a) FILTER (WHERE n > 2) AS daf "
        "FROM t GROUP BY g; "
        "CREATE VIEW only_filtered AS SELECT g, SUM(a) FILTER (WHERE n > 2) AS saf FROM t GROUP BY g; "
        "CREATE VIEW having_f AS SELECT g, COUNT(*) FILTER (WHERE n > 2) AS cf FROM t GROUP BY g "
        "HAVING COUNT(*) FILTER (WHERE n > 2) > 1; "
        "CREATE VIEW global_f AS SELECT COUNT(*) FILTER (WHERE n > 2) AS cf, "
        "SUM(a) FILTER (WHERE n > 2) AS saf FROM t; "
        "CREATE VIEW win_f AS SELECT pk, SUM(a) FILTER (WHERE n > 2) OVER (PARTITION BY g) AS w, "
        "COUNT(*) FILTER (WHERE n > 2) OVER (PARTITION BY g) AS wc FROM t"
    )

    def passes(r):
        return r[2] is not None and r[2] > 2

    rows = {}
    for sql in churn(
        client,
        {"t": rows},
        [
            (None, {}),
            inserting(
                "t",
                {
                    1: (1, 10, 5),
                    2: (1, 20, None),
                    3: (1, 30, 1),
                    4: (1, 10, 7),
                    5: (2, 40, None),
                    6: (2, 60, 0),
                    7: (3, 70, 9),
                    8: (3, 80, 3),
                },
            ),
            # g=1's only MAX holder that passes leaves; g=3's `n` falls below the filter.
            ("DELETE FROM t WHERE pk = 4", "t", {4: None}),
            ("UPDATE t SET n = 2 WHERE pk = 8", "t", {8: (3, 80, 2)}),
            # g=2's first passing row arrives, then leaves again.
            inserting("t", {9: (2, 45, 4)}),
            ("UPDATE t SET n = NULL WHERE pk = 9", "t", {9: (2, 45, None)}),
            inserting("t", {10: (1, 10, 8)}),
        ],
    ):
        by_g = groups(([pk, *r] for pk, r in rows.items()), lambda r: r[1])
        want = {}
        for g, rs in by_g.items():
            rs = [tuple(r[1:]) for r in rs]
            fa = [r[1] for r in rs if passes(r)]
            want[g] = (
                len(rs),
                len(fa),
                agg("SUM", [r[1] for r in rs]),
                agg("SUM", fa),
                agg("AVG", fa),
                agg("MIN", fa),
                agg("MAX", fa),
                agg("COUNT", [r[2] for r in rs if r[1] < 50]),
                len(set(fa)),
            )
        assert bag(scanned(client, "f"), "g", "c", "cf", "sa", "saf", "aaf", "lof", "hif", "cnf", "daf") == {
            (g, *v): 1 for g, v in want.items()
        }, sql
        assert bag(
            select_rows(
                client,
                "SELECT g, COUNT(*) AS c, COUNT(*) FILTER (WHERE n > 2) AS cf, "
                "SUM(a) FILTER (WHERE n > 2) AS saf FROM t GROUP BY g",
            ),
            "g",
            "c",
            "cf",
            "saf",
        ) == {(g, v[0], v[1], v[3]): 1 for g, v in want.items()}, sql
        assert bag(scanned(client, "only_filtered"), "g", "saf") == {(g, v[3]): 1 for g, v in want.items()}, sql
        assert bag(scanned(client, "having_f"), "g", "cf") == {(g, v[1]): 1 for g, v in want.items() if v[1] > 1}, sql
        every = [r[1] for r in rows.values() if passes(r)]
        assert bag(scanned(client, "global_f"), "cf", "saf") == {(len(every), agg("SUM", every)): 1}, sql
        win = {g: [r[1] for r in (tuple(x[1:]) for x in rs) if passes(r)] for g, rs in by_g.items()}
        assert bag(scanned(client, "win_f"), "pk", "w", "wc") == {
            (pk, agg("SUM", win[r[0]]), len(win[r[0]])): 1 for pk, r in rows.items()
        }, sql


def test_bool_and_or_fold_the_truth_of_every_surface(client):
    """`BOOL_AND` is true while no non-NULL row is false, `BOOL_OR` while one is
    true, and both are NULL over no non-NULL row — so a group whose last false
    (or true) row leaves flips, and an all-NULL group reads NULL while it lives.
    Grouped, global, filtered, DISTINCT (which changes neither, beside a plain
    COUNT of the same column), under HAVING, a scalar subquery's, windowed over
    the partition and running in order, and a plain SELECT's all fold the same
    way. Neither takes a non-BOOLEAN argument,
    and a BOOLEAN takes no SUM."""
    client.execute_sql(
        "CREATE TABLE t (pk BIGINT NOT NULL PRIMARY KEY, g BIGINT NOT NULL, "
        "b BOOLEAN NOT NULL, n BOOLEAN); "
        "CREATE TABLE gs (g BIGINT NOT NULL PRIMARY KEY); INSERT INTO gs VALUES (1), (2), (3), (4); "
        "CREATE VIEW f AS SELECT g, BOOL_AND(b) AS ab, BOOL_OR(b) AS ob, BOOL_AND(n) AS an, "
        "BOOL_OR(n) AS on_, bool_and(n) FILTER (WHERE pk > 2) AS anf, "
        "BOOL_OR(DISTINCT n) AS ond, COUNT(DISTINCT n) AS cdn, COUNT(n) AS cn FROM t GROUP BY g; "
        "CREATE VIEW glob AS SELECT BOOL_AND(b) AS ab, BOOL_OR(n) AS on_ FROM t; "
        "CREATE VIEW hav AS SELECT g FROM t GROUP BY g HAVING BOOL_OR(n); "
        "CREATE VIEW sub AS SELECT g, (SELECT BOOL_AND(n) FROM t WHERE t.g = gs.g) AS an FROM gs; "
        "CREATE VIEW win AS SELECT pk, BOOL_AND(b) OVER (PARTITION BY g) AS wab, "
        "BOOL_OR(n) OVER (PARTITION BY g ORDER BY pk) AS ron FROM t"
    )

    rows = {}
    for sql in churn(
        client,
        {"t": rows},
        [
            (None, {}),
            inserting(
                "t",
                {
                    1: (1, True, True),
                    2: (1, True, None),
                    3: (1, False, False),
                    4: (2, True, None),
                    5: (2, True, None),
                    6: (3, False, False),
                    7: (3, False, True),
                },
            ),
            # g=1's one false `b` leaves, and with it its one non-NULL false `n`.
            ("DELETE FROM t WHERE pk = 3", "t", {3: None}),
            # g=3's one true `n` turns false.
            ("UPDATE t SET n = FALSE WHERE pk = 7", "t", {7: (3, False, False)}),
            # g=2's first non-NULL `n` arrives, then leaves again.
            inserting("t", {8: (2, False, True)}),
            ("UPDATE t SET n = NULL WHERE pk = 8", "t", {8: (2, False, None)}),
            ("DELETE FROM t WHERE g = 3", "t", {6: None, 7: None}),
            inserting("t", {9: (1, True, False)}),
        ],
    ):
        by_g = groups(([pk, *r] for pk, r in rows.items()), lambda r: r[1])
        want = {}
        for g, rs in by_g.items():
            bs, ns = [r[2] for r in rs], [r[3] for r in rs]
            want[g] = (
                agg("BOOL_AND", bs),
                agg("BOOL_OR", bs),
                agg("BOOL_AND", ns),
                agg("BOOL_OR", ns),
                agg("BOOL_AND", [r[3] for r in rs if r[0] > 2]),
                agg("BOOL_OR", ns),
                len({v for v in ns if v is not None}),
                agg("COUNT", ns),
            )
        assert bag(scanned(client, "f"), "g", "ab", "ob", "an", "on_", "anf", "ond", "cdn", "cn") == {
            (g, *v): 1 for g, v in want.items()
        }, sql
        assert bag(
            select_rows(client, "SELECT g, BOOL_AND(b) AS ab, BOOL_OR(n) AS on_ FROM t GROUP BY g"), "g", "ab", "on_"
        ) == {(g, v[0], v[3]): 1 for g, v in want.items()}, sql
        assert bag(scanned(client, "glob"), "ab", "on_") == {
            (agg("BOOL_AND", [r[1] for r in rows.values()]), agg("BOOL_OR", [r[2] for r in rows.values()])): 1
        }, sql
        assert bag(scanned(client, "hav"), "g") == {(g,): 1 for g, v in want.items() if v[3]}, sql
        assert bag(scanned(client, "sub"), "g", "an") == {
            (g, want[g][2] if g in want else None): 1 for g in (1, 2, 3, 4)
        }, sql
        assert bag(scanned(client, "win"), "pk", "wab", "ron") == {
            (pk, want[r[0]][0], agg("BOOL_OR", [x[2] for p, x in rows.items() if x[0] == r[0] and p <= pk])): 1
            for pk, r in rows.items()
        }, sql

    for bad, why in [
        ("SELECT g, BOOL_AND(pk) FROM t GROUP BY g", "BOOL_AND: not supported on BIGINT"),
        ("SELECT g, BOOL_OR(pk) OVER (PARTITION BY g) FROM t", "BOOL_OR: not supported on BIGINT"),
        ("SELECT g, SUM(b) FROM t GROUP BY g", "SUM: not supported on BOOLEAN"),
        ("SELECT AVG(n) FROM t", "AVG: not supported on BOOLEAN"),
    ]:
        with pytest.raises(gnitz.GnitzRefusedError, match=why):
            client.execute_sql(f"CREATE VIEW bad AS {bad}")
