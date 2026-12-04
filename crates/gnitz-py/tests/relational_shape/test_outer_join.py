"""Outer joins — LEFT, RIGHT and FULL — over an equality key, a band and a pure
range, and what a WHERE, a reduce or a cut does above one.

There is no fused outer opcode. `LEFT JOIN = inner ∪ null_extend(ν)`, where `ν`
is the unmatched preserved rows at their true multiplicity: per preserved
identity `x` at weight `w_A ≥ 0`, and `S ≥ 0` the summed other-side weight it
matches, `ν(x) = w_A · [S = 0]`. RIGHT swaps the sides and FULL runs both. An
equi or band ν subtracts the matched preserved rows from the unfiltered
preserved input; a pure range decides existence from one threshold,
`∃b. a.x < b.y ⟺ a.x < MAX(b.y)`, and supports LEFT only.

The expectation is the outer join's own definition over the rows the test
wrote. A wrong ν is a spurious weight-`w−1` null-fill, a broadcast that fills
per worker is weight W, and a matched row's leftover `(x, NULL)` tombstone is
an extra row — each read as correct by a row count. The bag-valued preserved
side is test_bag_valued_input.py's.

Run with GNITZ_WORKERS=4: ν must cancel per worker, before the output exchange.
"""

import operator
from collections import Counter

from _read import bag, scanned
from _shapes import RANGE_OPS, known
from _sql import churn, inserting

_EQ, _LE, _GT = (known(o) for o in (operator.eq, operator.le, operator.gt))


def _join(a, b, on, kind):
    """`a <kind> JOIN b ON on` as (a row, b row) pairs, the absent side None."""
    out = [(ar, br) for ar in a for br in b if on(ar, br)]
    if kind in ("LEFT", "FULL"):
        out += [(ar, None) for ar in a if not any(on(ar, br) for br in b)]
    if kind in ("RIGHT", "FULL"):
        out += [(None, br) for br in b if not any(on(ar, br) for ar in a)]
    return out


def _col(row, name):
    return None if row is None else row[name]


# name -> (SQL ON, the same predicate over a and b rows).
_ON = {
    "eq": ("a.k = b.k", lambda ar, br: _EQ(ar["k"], br["k"])),
    "band": ("a.k = b.k AND a.x <= b.y", lambda ar, br: _EQ(ar["k"], br["k"]) and _LE(ar["x"], br["y"])),
    "pair": ("a.k = b.k AND a.x = b.y", lambda ar, br: _EQ(ar["k"], br["k"]) and _EQ(ar["x"], br["y"])),
    # A conjunct over the null-supplying side alone filters that side's input.
    "eq_on_b": ("a.k = b.k AND b.y > 20", lambda ar, br: _EQ(ar["k"], br["k"]) and _GT(br["y"], 20)),
    "band_on_b": (
        "a.k = b.k AND a.x <= b.y AND b.id > 3",
        lambda ar, br: _EQ(ar["k"], br["k"]) and _LE(ar["x"], br["y"]) and br["id"] > 3,
    ),
    **{
        f"range_{n}": (f"a.x {op} b.y", lambda ar, br, f=known(f): f(ar["x"], br["y"]))  # noqa: B008 (binds this iteration's f)
        for n, (op, f) in RANGE_OPS.items()
    },
}

# view -> (ON, kind, SQL WHERE or None, the same filter over the output pair).
_VIEWS = {
    **{f"eq_{k.lower()}": ("eq", k, None, None) for k in ("INNER", "LEFT", "RIGHT", "FULL")},
    **{f"band_{k.lower()}": ("band", k, None, None) for k in ("LEFT", "RIGHT", "FULL")},
    "pair_left": ("pair", "LEFT", None, None),
    "eq_on_b_left": ("eq_on_b", "LEFT", None, None),
    "band_on_b_left": ("band_on_b", "LEFT", None, None),
    **{f"{on}_left": (on, "LEFT", None, None) for on in _ON if on.startswith("range_")},
    # The WHERE is one 3VL filter over the post-null-fill output: a preserved-side
    # predicate keeps the fills that pass, an other-side one drops every fill, and
    # `IS NULL` over an other-side key selects exactly the unmatched rows.
    "eq_left_where_a": ("eq", "LEFT", "a.x > 15", lambda ar, br: _GT(ar["x"], 15)),
    "eq_left_where_b": ("eq", "LEFT", "b.y > 0", lambda ar, br: _GT(_col(br, "y"), 0)),
    "eq_left_unmatched": ("eq", "LEFT", "b.id IS NULL", lambda ar, br: br is None),
    "eq_full_where_a": ("eq", "FULL", "a.id2 IS NOT NULL", lambda ar, br: ar is not None),
    "band_left_where_a": ("band", "LEFT", "a.x > 15", lambda ar, br: _GT(ar["x"], 15)),
    "band_left_unmatched": ("band", "LEFT", "b.id IS NULL", lambda ar, br: br is None),
    "eq_on_b_left_where_a": (
        "eq_on_b",
        "LEFT",
        "a.x > 15 AND b.id IS NULL",
        lambda ar, br: _GT(ar["x"], 15) and br is None,
    ),
    "range_lt_left_where_a": ("range_lt", "LEFT", "a.x > 15", lambda ar, br: _GT(ar["x"], 15)),
}

_OUT = "a.id2 AS aid, a.s AS s, a.note AS note, b.id AS bid"

_COLS = {"a": ("k", "x", "s", "note"), "b": ("k", "y")}

# (statement, table, {key: row}) with `a` keyed by id2 and `b` by id, rows in
# `_COLS` order; a `None` row deletes the key. Every `a` row has id1 = 0.
_CHURN = [
    # No b yet: every preserved row fills, a NULL key and a NULL range column alike.
    (
        "INSERT INTO a VALUES (0, 1, 1, 10, 'alpha', 7), (0, 2, 2, 20, 'beta', NULL), "
        "(0, 3, NULL, 30, 'gamma', 42), (0, 4, 3, NULL, 'delta', NULL)",
        "a",
        {1: (1, 10, "alpha", 7), 2: (2, 20, "beta", None), 3: (None, 30, "gamma", 42), 4: (3, None, "delta", None)},
    ),
    # b rows no key matches; b(2) is still a range match for `>`.
    inserting("b", {1: (None, None), 2: (None, 5)}),
    # a(1)'s first match retracts its fill in the epoch the pair appears.
    inserting("b", {3: (1, 50)}),
    # A second match leaves a(1) matched at weight 1; b(6) completes a(2)'s k=2 key.
    inserting("b", {4: (1, 15), 6: (2, 20)}),
    # The extreme `y`, and a b row no a row matches.
    inserting("b", {5: (9, 100)}),
    # Deleting the extreme moves the pure-range threshold; the next b does not.
    ("DELETE FROM b WHERE id = 5", "b", {5: None}),
    ("DELETE FROM b WHERE id = 4", "b", {4: None}),
    # A matched preserved row leaves no `(x, NULL)` tombstone.
    ("DELETE FROM a WHERE id1 = 0 AND id2 = 1", "a", {1: None}),
    # b is seeded, so a new a's match is decided in the epoch it arrives.
    ("INSERT INTO a VALUES (0, 5, 1, 12, 'epsilon', 3)", "a", {5: (1, 12, "epsilon", 3)}),
    # A left-only and a right-only fill that both pack their pair key to zeros,
    # told apart only by their null bitmaps.
    ("INSERT INTO a VALUES (0, 0, 77, 1000, 'zero', NULL)", "a", {0: (77, 1000, "zero", None)}),
    inserting("b", {0: (78, 1)}),
]


def test_an_outer_join_null_fills_exactly_its_unmatched_rows_through_churn(client):
    """Every orientation and shape over one churn: a preserved row null-fills
    once while nothing matches it — however many rows match its partner, and
    whether its key is absent or NULL — retracts the fill in the epoch a match
    appears, and restores it when the last match leaves. The pure-range operators
    each pick their own threshold (`< <=` against MAX, `> >=` against MIN), with
    the exact-boundary rows in the data. Every view carries a string and a
    nullable preserved payload, so a fill must carry the preserved row byte for
    byte. Above the join, a reduce groups the fills as a NULL group, a DISTINCT
    holds one NULL that leaves with its last carrier, a cut segment emits the
    fills itself, and an INNER step keyed through a null-filled column matches
    nothing — a NULL key and a residual `NULL = x` both drop the row."""
    client.execute_sql(
        "CREATE TABLE a (id1 BIGINT NOT NULL, id2 BIGINT NOT NULL, k BIGINT, x BIGINT, "
        "s TEXT NOT NULL, note BIGINT, PRIMARY KEY (id1, id2)); "
        "CREATE TABLE b (id BIGINT NOT NULL PRIMARY KEY, k BIGINT, y BIGINT); "
        "CREATE TABLE c (id BIGINT NOT NULL PRIMARY KEY, w BIGINT NOT NULL); "
        "INSERT INTO c VALUES (1, 50), (2, 5), (3, 0); "
        + "; ".join(
            f"CREATE VIEW {name} AS SELECT {_OUT} FROM a {kind} JOIN b ON {_ON[on][0]}"
            + (f" WHERE {where}" if where else "")
            for name, (on, kind, where, _) in _VIEWS.items()
        )
        + "; "
        "CREATE VIEW grouped AS SELECT b.y AS yy, COUNT(*) AS n FROM a LEFT JOIN b ON a.k = b.k "
        "WHERE a.x > 15 GROUP BY b.y; "
        "CREATE VIEW band_grouped AS SELECT b.y AS yy, COUNT(*) AS n "
        "FROM a LEFT JOIN b ON a.k = b.k AND a.x <= b.y WHERE a.x > 15 GROUP BY b.y; "
        "CREATE VIEW range_distinct AS SELECT DISTINCT b.id AS bid FROM a LEFT JOIN b ON a.x < b.y "
        "WHERE a.x > 15; "
        + "; ".join(
            f"CREATE VIEW cut_{on} AS WITH d AS (SELECT a.id2 AS aid, b.id AS bid "
            f"FROM a LEFT JOIN b ON {_ON[on][0]}) SELECT aid, bid FROM d"
            for on in ("band", "range_lt")
        )
        + "; "
        "CREATE VIEW promoted AS SELECT a.id2 AS aid, c.id AS cid "
        "FROM a LEFT JOIN b ON a.k = b.k JOIN c ON a.id2 = c.id WHERE b.y = c.w"
    )
    c = {1: 50, 2: 5, 3: 0}

    state = {"a": {}, "b": {}}
    for sql in churn(client, state, _CHURN):
        A, B = ([{"id": key, **dict(zip(_COLS[t], row, strict=True))} for key, row in state[t].items()] for t in "ab")

        for name, (on, kind, _, where) in _VIEWS.items():
            assert bag(scanned(client, name), "aid", "s", "note", "bid") == Counter(
                (_col(ar, "id"), _col(ar, "s"), _col(ar, "note"), _col(br, "id"))
                for ar, br in _join(A, B, _ON[on][1], kind)
                if where is None or where(ar, br)
            ), (sql, name)
        for name, on in (("grouped", "eq"), ("band_grouped", "band")):
            assert bag(scanned(client, name), "yy", "n") == dict.fromkeys(
                Counter(_col(br, "y") for ar, br in _join(A, B, _ON[on][1], "LEFT") if _GT(ar["x"], 15)).items(), 1
            ), (sql, name)
        assert bag(scanned(client, "range_distinct"), "bid") == {
            (_col(br, "id"),): 1 for ar, br in _join(A, B, _ON["range_lt"][1], "LEFT") if _GT(ar["x"], 15)
        }, sql
        for on in ("band", "range_lt"):
            assert bag(scanned(client, f"cut_{on}"), "aid", "bid") == Counter(
                (ar["id"], _col(br, "id")) for ar, br in _join(A, B, _ON[on][1], "LEFT")
            ), (sql, on)
        assert bag(scanned(client, "promoted"), "aid", "cid") == Counter(
            (ar["id"], ar["id"])
            for ar, br in _join(A, B, _ON["eq"][1], "LEFT")
            if ar["id"] in c and _EQ(_col(br, "y"), c[ar["id"]])
        ), sql


def test_a_band_null_fill_over_a_join_keyed_input_counts_each_row_once(client):
    """A band LEFT JOIN over a join-keyed input whose two rows differ only in the
    range value: each null-fills exactly while nothing matches it."""
    client.execute_sql(
        "CREATE TABLE p (id BIGINT NOT NULL PRIMARY KEY, k BIGINT NOT NULL, g BIGINT NOT NULL, x BIGINT NOT NULL); "
        "CREATE TABLE q (k BIGINT NOT NULL PRIMARY KEY, v BIGINT NOT NULL); "
        "CREATE TABLE r (id BIGINT NOT NULL PRIMARY KEY, g BIGINT NOT NULL, y BIGINT NOT NULL); "
        "CREATE VIEW band_over_join AS SELECT d.v AS v, r.id AS rid "
        "FROM (SELECT p.g AS g, p.x AS x, q.v AS v FROM p JOIN q ON p.k = q.k) d "
        "LEFT JOIN r ON d.g = r.g AND d.x <= r.y"
    )
    steps = [
        inserting("q", {1: 7, 2: 8}),
        # p(1) and p(2) share `k` and so `v`, and differ only in `x`.
        inserting("p", {1: (1, 5, 10), 2: (1, 5, 100), 3: (2, 5, 40)}),
        # p(1) matches both, p(2) neither.
        inserting("r", {1: (5, 50), 2: (5, 60)}),
        ("UPDATE p SET x = 55 WHERE id = 2", "p", {2: (1, 5, 55)}),
        ("DELETE FROM r WHERE id = 2", "r", {2: None}),
        ("DELETE FROM q WHERE k = 1", "q", {1: None}),
    ]
    state = {"p": {}, "q": {}, "r": {}}
    for sql in churn(client, state, steps):
        want = Counter()
        for k, g, x in state["p"].values():
            if k not in state["q"]:
                continue
            v = state["q"][k]
            matched = [ri for ri, (rg, y) in state["r"].items() if rg == g and x <= y]
            want.update([(v, ri) for ri in matched] or [(v, None)])
        assert bag(scanned(client, "band_over_join"), "v", "rid") == want, sql
