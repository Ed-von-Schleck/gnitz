"""ON DELETE CASCADE: what a delete of a referenced row takes with it, decided
by the write's fold and committed with the write or not at all."""

import _fk
import pytest
from _read import bag, rows
from _serverproc import NEEDS_MULTI


def _chain(a="", b="", c="", last="CASCADE"):
    """`a ◄ b ◄ c`, the first edge cascading and the second under `last`, each
    table under its own `WITH` clause."""
    return (
        f"CREATE TABLE a (id BIGINT PRIMARY KEY, val BIGINT NOT NULL){a}; "
        f"CREATE TABLE b (id BIGINT PRIMARY KEY, a_id BIGINT NOT NULL REFERENCES a(id) ON DELETE CASCADE){b}; "
        f"CREATE TABLE c (id BIGINT PRIMARY KEY, label TEXT NOT NULL,"
        f" b_id BIGINT NOT NULL REFERENCES b(id) ON DELETE {last}){c}"
    )


_PER_B = "; CREATE VIEW per_b AS SELECT b_id, COUNT(*) AS n FROM c GROUP BY b_id"
_REPL = " WITH (replicated = true)"
# Four `a` rows, three `b` rows under each and two `c` rows under each of those.
_A = [(i, i * 10) for i in range(1, 5)]
_B = [(a * 10 + j, a) for a, _ in _A for j in range(3)]
_C = [(b * 10 + k, f"c{b}-{k}", b) for b, _ in _B for k in range(2)]
_CHAIN_ROWS = {"a": _A, "b": _B, "c": _C}


def _chain_after(gone):
    """The chain's rows once the `a` rows `gone` and their descendants left."""
    b = [r for r in _B if r[1] not in gone]
    kept = {r[0] for r in b}
    return {"a": [r for r in _A if r[0] not in gone], "b": b, "c": [r for r in _C if r[2] in kept]}


_GONE = _chain_after({1, 2, 3})
# Every table's `WITH` clause and marks, per placement.
_PLACEMENTS = {
    "partitioned": ({}, ()),
    "replicated-parent": ({"a": _REPL}, NEEDS_MULTI),
    "replicated-child": ({"b": _REPL, "c": _REPL}, NEEDS_MULTI),
    "all-replicated": ({"a": _REPL, "b": _REPL, "c": _REPL}, NEEDS_MULTI),
}


_TREE = "CREATE TABLE tree (id BIGINT PRIMARY KEY, parent_id BIGINT REFERENCES tree(id) ON DELETE CASCADE)"
# Two trees of depth six, three children under every inner node of the first.
_TREE_A = [(1, None)] + [(n * 10 + k, n) for n in (1, 11, 111, 1111, 11111) for k in (1, 2, 3)]
_B_CHAIN = [2, 22, 202, 2002, 20002, 200002]
_TREE_B = [(2, None), *zip(_B_CHAIN[1:], _B_CHAIN, strict=False)]
_TWO_PARENTS = (
    "CREATE TABLE parent (id BIGINT PRIMARY KEY); "
    "CREATE TABLE child (cid BIGINT PRIMARY KEY,"
    " p1 BIGINT REFERENCES parent(id) ON DELETE CASCADE,"
    " p2 BIGINT REFERENCES parent(id) ON DELETE CASCADE); "
    "CREATE VIEW per_p1 AS SELECT p1, COUNT(*) AS n FROM child GROUP BY p1"
)
_PAIR = (
    "CREATE TABLE parent (id BIGINT PRIMARY KEY, val BIGINT NOT NULL); "
    "CREATE TABLE child (cid BIGINT PRIMARY KEY, note BIGINT NOT NULL,"
    " pid BIGINT NOT NULL REFERENCES parent(id) ON DELETE CASCADE)"
)
_PAIR_ROWS = {"parent": [(1, 100), (2, 200)], "child": [(10, 0, 1), (11, 0, 1), (12, 0, 1), (20, 0, 2)]}
_CODE = (
    "CREATE TABLE p (pid BIGINT PRIMARY KEY, code BIGINT); "
    "CREATE UNIQUE INDEX p_code ON p(code); "
    "CREATE TABLE c (cid BIGINT PRIMARY KEY, ref BIGINT REFERENCES p(code) ON DELETE CASCADE)"
)
_CODE_ROWS = {"p": [(1, 100), (2, 200), (3, None)], "c": [(10, 100), (11, 100), (20, 200), (30, None)]}
# The second level's referenced columns: a member of a compound key, read out of
# a cascaded row's key, and a payload column, read from the committed row.
_DEEP = (
    "CREATE TABLE a (id BIGINT PRIMARY KEY); "
    "CREATE TABLE b (x BIGINT, y BIGINT, a_id BIGINT NOT NULL REFERENCES a(id) ON DELETE CASCADE,"
    " code BIGINT, PRIMARY KEY (x, y)); "
    "CREATE UNIQUE INDEX b_y ON b(y); CREATE UNIQUE INDEX b_code ON b(code); "
    "CREATE TABLE by_key (id BIGINT PRIMARY KEY, y BIGINT REFERENCES b(y) ON DELETE CASCADE); "
    "CREATE TABLE by_code (id BIGINT PRIMARY KEY, code BIGINT REFERENCES b(code) ON DELETE CASCADE); "
    "CREATE TABLE leaf (id BIGINT PRIMARY KEY, r BIGINT REFERENCES by_code(id) ON DELETE CASCADE)"
)
_DEEP_ROWS = {
    "a": [(1,), (2,)],
    "b": [(7, 70, 1, 700), (7, 71, 1, None), (8, 80, 2, 800)],
    "by_key": [(1, 70), (2, 71), (3, 80), (4, None)],
    "by_code": [(1, 700), (2, 800), (3, None)],
    "leaf": [(1, 1), (2, 2), (3, 3)],
}
# `c` references `p.code`, and `p` cascades from `a`.
_MOVED = (
    "CREATE TABLE a (id BIGINT PRIMARY KEY); "
    "CREATE TABLE p (pid BIGINT PRIMARY KEY, a_id BIGINT REFERENCES a(id) ON DELETE CASCADE, code BIGINT); "
    "CREATE UNIQUE INDEX p_code ON p(code); "
    "CREATE TABLE c (cid BIGINT PRIMARY KEY, ref BIGINT REFERENCES p(code) ON DELETE CASCADE)"
)
_MOVED_ROWS = {"a": [(1,), (2,)], "p": [(1, 1, 100), (2, None, 200), (3, 2, 300)], "c": [(10, 200), (11, 300)]}
# A UNIQUE column on the cascading child.
_UNIQUE_CHILD = (
    "CREATE TABLE parent (id BIGINT PRIMARY KEY); "
    "CREATE TABLE child (cid BIGINT PRIMARY KEY, u BIGINT,"
    " pid BIGINT NOT NULL REFERENCES parent(id) ON DELETE CASCADE); "
    "CREATE UNIQUE INDEX child_u ON child(u)"
)
# Two children of one parent, one cascading and one restricting.
_SOFT_HARD = (
    "CREATE TABLE parent (id BIGINT PRIMARY KEY); "
    "CREATE TABLE soft (id BIGINT PRIMARY KEY, pid BIGINT REFERENCES parent(id) ON DELETE CASCADE); "
    "CREATE TABLE hard (id BIGINT PRIMARY KEY, pid BIGINT REFERENCES parent(id) ON DELETE NO ACTION)"
)
_SOFT_HARD_ROWS = {"parent": [(1,), (2,)], "soft": [(1, 1), (2, 2)], "hard": [(1, 1)]}
# The FK column leads the child's compound PK.
_LEAD_CHILD = (
    "CREATE TABLE parent (id BIGINT UNSIGNED PRIMARY KEY); "
    "CREATE TABLE child (pid BIGINT UNSIGNED REFERENCES parent(id) ON DELETE CASCADE,"
    " line BIGINT UNSIGNED, PRIMARY KEY (pid, line))"
)

# `(ddl, rows seeded per table, the write as `_fk.write` takes it, every table's
# rows after — or None where the write is refused and every table keeps its seed)`.
_WRITES = {
    # A delete, then one of a row with no descendants left and of one that never existed.
    **{
        f"every level of descendants, {name}": pytest.param(
            _chain(**with_) + _PER_B,
            _CHAIN_ROWS,
            "DELETE FROM a WHERE id IN (2, 3); DELETE FROM b WHERE a_id = 1; DELETE FROM a WHERE id IN (1, 99)",
            {**_GONE, "per_b": [(b, 2) for b, _ in _GONE["b"]]},
            marks=marks,
        )
        for name, (with_, marks) in _PLACEMENTS.items()
    },
    "a binary delete": (_chain(), _CHAIN_ROWS, ("delete", "a", [2, 3]), _chain_after({2, 3})),
    # A retraction and an insert folding to a surviving row delete nothing.
    "a push folding to a surviving row": (
        _chain(),
        _CHAIN_ROWS,
        ("push", "a", [{"id": 1, "val": 10, "_weight": -1}, {"id": 1, "val": 11}]),
        {**_CHAIN_ROWS, "a": [(1, 11), *_A[1:]]},
    ),
    # The cascade's delete of row 2 is applied behind the push's own write of it.
    "a push deleting a row and rewriting its child": (
        _TREE,
        {"tree": [(1, None), (2, 1), (3, 2), (4, None)]},
        ("push", "tree", [{"id": 1, "parent_id": None, "_weight": -1}, {"id": 2, "parent_id": 1}]),
        {"tree": [(4, None)]},
    ),
    "a root's whole subtree, and not the other tree": (
        _TREE,
        {"tree": _TREE_A + _TREE_B},
        "DELETE FROM tree WHERE id = 1",
        {"tree": _TREE_B},
    ),
    "an inner node's subtree": (
        _TREE,
        {"tree": _TREE_A + _TREE_B},
        "DELETE FROM tree WHERE id = 111",
        {"tree": [r for r in _TREE_A if not str(r[0]).startswith("111")] + _TREE_B},
    ),
    # The cascade comes back round to the row the statement deletes.
    "a ring": (
        _TREE,
        {"tree": [(1, 3), (2, 1), (3, 2), (4, 4), (5, None)]},
        "DELETE FROM tree WHERE id = 1",
        {"tree": [(4, 4), (5, None)]},
    ),
    "a row referencing only itself": (_TREE, {"tree": [(4, 4), (5, 4)]}, "DELETE FROM tree WHERE id = 4", {"tree": []}),
    # Row 10 is reached through both columns, row 11 through one; a NULL
    # reference is none.
    "a row reached through two columns": (
        _TWO_PARENTS,
        {
            "parent": [(1,), (2,), (3,)],
            "child": [(10, 1, 2), (11, 1, None), (12, None, 3), (13, 3, 3), (14, None, None), (15, 3, 1)],
        },
        "DELETE FROM parent WHERE id IN (1, 2)",
        {"parent": [(3,)], "child": [(12, None, 3), (13, 3, 3), (14, None, None)], "per_p1": [(None, 2), (3, 1)]},
    ),
    # The fold decides: a child the transaction moves away or deletes itself is
    # the transaction's, and the rest are the cascade's.
    "a child moved off the parent the transaction deletes": (
        _PAIR,
        _PAIR_ROWS,
        "BEGIN; UPDATE child SET pid = 2 WHERE cid = 10; DELETE FROM child WHERE cid = 11; "
        "DELETE FROM parent WHERE id = 1; COMMIT",
        {"parent": [(2, 200)], "child": [(10, 0, 2), (20, 0, 2)]},
    ),
    "a child updated under the parent the transaction deletes": (
        _PAIR,
        _PAIR_ROWS,
        "BEGIN; UPDATE child SET note = 7 WHERE cid = 10; DELETE FROM parent WHERE id = 1; COMMIT",
        {"parent": [(2, 200)], "child": [(20, 0, 2)]},
    ),
    "a child inserted under the parent the transaction deletes": (
        _PAIR,
        _PAIR_ROWS,
        "BEGIN; DELETE FROM parent WHERE id = 1; INSERT INTO child VALUES (13, 0, 1); COMMIT",
        None,
    ),
    # As in PostgreSQL, a DELETE inside a transaction cascades at once: a parent
    # inserted again under its key has lost its children.
    "a parent deleted and re-inserted": (
        _PAIR,
        _PAIR_ROWS,
        "BEGIN; DELETE FROM parent WHERE id = 1; INSERT INTO parent VALUES (1, 101); COMMIT",
        {"parent": [(1, 101), (2, 200)], "child": [(20, 0, 2)]},
    ),
    "a parent's payload update": (
        _PAIR,
        _PAIR_ROWS,
        "UPDATE parent SET val = 101 WHERE id = 1",
        {**_PAIR_ROWS, "parent": [(1, 101), (2, 200)]},
    ),
    # Through a UNIQUE column that is no key: the delete of its row cascades, a
    # NULL code references nothing, and moving the code off a surviving row is
    # an update, which no action covers. A code handed on after its row's
    # delete has taken its references with it.
    "a referenced code's row": (
        _CODE,
        _CODE_ROWS,
        "DELETE FROM p WHERE pid = 1",
        {"p": [(2, 200), (3, None)], "c": [(20, 200), (30, None)]},
    ),
    "a row holding a NULL code": (
        _CODE,
        _CODE_ROWS,
        "DELETE FROM p WHERE pid = 3",
        {"p": [(1, 100), (2, 200)], "c": _CODE_ROWS["c"]},
    ),
    "a referenced code moved off its row": (_CODE, _CODE_ROWS, "UPDATE p SET code = 101 WHERE pid = 1", None),
    "a referenced code handed to another row": (
        _CODE,
        _CODE_ROWS,
        "BEGIN; DELETE FROM p WHERE pid = 1; UPDATE p SET code = 100 WHERE pid = 3; COMMIT",
        {"p": [(2, 200), (3, 100)], "c": [(20, 200), (30, None)]},
    ),
    "second-level references through a key member and a payload column": (
        _DEEP,
        _DEEP_ROWS,
        "DELETE FROM a WHERE id = 1",
        {
            "a": [(2,)],
            "b": [(8, 80, 2, 800)],
            "by_key": [(3, 80), (4, None)],
            "by_code": [(2, 800), (3, None)],
            "leaf": [(2, 2), (3, 3)],
        },
    ),
    # Code 200 is handed to row 1, which the cascade from `a` then deletes: it
    # leaves with that row, and its references go with it.
    "a code moved onto a row the cascade deletes": (
        _MOVED,
        _MOVED_ROWS,
        "BEGIN; DELETE FROM p WHERE pid = 2; UPDATE p SET code = 200 WHERE pid = 1; DELETE FROM a WHERE id = 1; COMMIT",
        {"a": [(2,)], "p": [(3, 2, 300)], "c": [(11, 300)]},
    ),
    # Two rows of the transaction claim `u = 5`, and the cascade deletes one of
    # them: the rules hold of the bundle the cascade completes.
    "a unique value the cascade leaves one row holding": (
        _UNIQUE_CHILD,
        {"parent": [(1,), (2,)], "child": [(10, 1, 1)]},
        "BEGIN; UPDATE child SET u = 5 WHERE cid = 10; INSERT INTO child VALUES (11, 5, 2); "
        "DELETE FROM parent WHERE id = 1; COMMIT",
        {"parent": [(2,)], "child": [(11, 5, 2)]},
    ),
    # The same hand-over where nothing deletes row 1: the delete of row 2 took
    # code 200's reference with it.
    "a code moved onto a row that stays": (
        _MOVED,
        _MOVED_ROWS,
        "BEGIN; DELETE FROM p WHERE pid = 2; UPDATE p SET code = 200 WHERE pid = 1; COMMIT",
        {"a": [(1,), (2,)], "p": [(1, 1, 200), (3, 2, 300)], "c": [(11, 300)]},
    ),
    # One restricting reference refuses the whole delete; once nothing restricts
    # the rows the cascade reaches, it runs.
    "a restricting grandchild": (_chain(last="RESTRICT"), _CHAIN_ROWS, "DELETE FROM a WHERE id IN (2, 3)", None),
    "a restricting grandchild cleared first": (
        _chain(last="RESTRICT"),
        _CHAIN_ROWS,
        "DELETE FROM c WHERE b_id >= 20 AND b_id < 40; DELETE FROM a WHERE id IN (2, 3)",
        _chain_after({2, 3}),
    ),
    "children found by a leading PK member": (
        _LEAD_CHILD,
        {"parent": [(1,), (2,), (3,)], "child": [(1, 7), (1, 8), (2, 9)]},
        "DELETE FROM parent WHERE id = 1",
        {"parent": [(2,), (3,)], "child": [(2, 9)]},
    ),
    # A cascading sibling's rows are no reason to spare the restricting one's.
    "a restricting sibling": (_SOFT_HARD, _SOFT_HARD_ROWS, "DELETE FROM parent WHERE id = 1", None),
    "a cascading sibling beside an unreferencing restricting one": (
        _SOFT_HARD,
        _SOFT_HARD_ROWS,
        "DELETE FROM parent WHERE id = 2",
        {"parent": [(1,)], "soft": [(1, 1)], "hard": [(1, 1)]},
    ),
}


@pytest.mark.parametrize("ddl,seed,write,after", _WRITES.values(), ids=_WRITES.keys())
def test_a_cascade_deletes_what_the_fold_leaves_referencing_a_deleted_row(client, ddl, seed, write, after):
    _fk.check(client, ddl, seed, write, after)


# `p ◄ ch`, cascading; each case is a transaction whose DELETE of `p` row 1
# PostgreSQL cascades at once, so the statements after it see `ch` without row
# 10: `(statements after the delete, what each reports, ch's rows after COMMIT)`.
_PG_CH = (
    "CREATE TABLE p (id BIGINT PRIMARY KEY, x BIGINT); "
    "CREATE TABLE ch (id BIGINT PRIMARY KEY, pid BIGINT REFERENCES p(id) ON DELETE CASCADE, v BIGINT)"
)
_AFTER_DELETE = {
    "an UPDATE of a cascaded row touches nothing": (["UPDATE ch SET pid = 2 WHERE id = 10"], [0], [(20, 2, 0)]),
    "an upsert of a cascaded row's key inserts": (
        ["INSERT INTO ch VALUES (10, 2, 8) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v"],
        [1],
        [(10, 2, 8), (20, 2, 0)],
    ),
    "an INSERT of a cascaded row's key is no duplicate": (
        ["INSERT INTO ch VALUES (10, 2, 7)"],
        [1],
        [(10, 2, 7), (20, 2, 0)],
    ),
    "an UPDATE under the deleted parent finds nothing": (["UPDATE ch SET v = v + 1 WHERE pid = 1"], [0], [(20, 2, 0)]),
}


@pytest.mark.parametrize("stmts,counts,after", _AFTER_DELETE.values(), ids=_AFTER_DELETE.keys())
def test_a_delete_in_a_transaction_cascades_before_the_next_statement(client, stmts, counts, after):
    """As in PostgreSQL: the cascade is applied by the DELETE, so a SELECT of the
    child sees it and every later statement reads the child without the rows it
    deleted."""
    q = client.execute_sql
    _fk.seed(client, _PG_CH, {"p": [(1, 0), (2, 0)], "ch": [(10, 1, 0), (20, 2, 0)]})
    q("BEGIN")
    assert q("DELETE FROM p WHERE id = 1")[0]["count"] == 1
    assert bag(rows(client, "SELECT * FROM ch")) == {(20, 2, 0): 1}
    assert [q(s)[0]["count"] for s in stmts] == counts
    q("COMMIT")
    assert _fk.held(client, ["p", "ch"]) == _fk.want({"p": [(2, 0)], "ch": after})


def test_a_cascade_in_a_transaction_runs_down_every_level(client):
    """A DELETE inside a transaction cascades through every level at once, the
    transaction's own descendants included and the ones it deleted itself
    skipped, and a ROLLBACK TO SAVEPOINT takes all of it back."""
    q = client.execute_sql
    _fk.seed(client, _chain(), _CHAIN_ROWS)
    q(
        "BEGIN; INSERT INTO b VALUES (19, 1); INSERT INTO c VALUES (190, 'new', 19); "
        "DELETE FROM c WHERE id = 100; SAVEPOINT s"
    )
    assert q("DELETE FROM a WHERE id = 1")[0]["count"] == 1
    for t in "abc":
        assert bag(rows(client, f"SELECT * FROM {t}")) == _fk.want(_chain_after({1}))[t]
    q("ROLLBACK TO SAVEPOINT s")
    assert {r[0] for r in rows(client, "SELECT * FROM c WHERE b_id < 20")} == {101, 110, 111, 120, 121, 190}
    q("DELETE FROM a WHERE id IN (1, 2)")
    q("COMMIT")
    assert _fk.held(client, "abc") == _fk.want(_chain_after({1, 2}))


def test_a_cascade_in_a_transaction_follows_a_self_reference(client):
    """A table referencing itself cascades down its trees and round a ring
    inside a transaction, each row once, rows the transaction inserted
    included."""
    q = client.execute_sql
    _fk.seed(client, _TREE, {"tree": _TREE_A + _TREE_B + [(7, 9), (8, 7), (9, 8)]})
    q("BEGIN; INSERT INTO tree VALUES (114, 11), (1141, 114)")
    q("DELETE FROM tree WHERE id IN (11, 7)")
    left = [r for r in _TREE_A if not str(r[0]).startswith("11")] + _TREE_B
    assert bag(rows(client, "SELECT * FROM tree")) == _fk.want({"tree": left})["tree"]
    q("COMMIT")
    assert _fk.held(client, ["tree"]) == _fk.want({"tree": left})
