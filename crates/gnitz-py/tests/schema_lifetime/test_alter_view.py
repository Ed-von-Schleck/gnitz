"""A view's definition changing under its own name: `ALTER VIEW ... AS` and
`CREATE OR REPLACE VIEW`.

Both retarget the name onto a fresh view id in one DDL zone, unless the
definition they state is the one standing, which keeps the view. What separates
them is the `WITH (...)` clause: `CREATE OR REPLACE VIEW` restates the whole
definition, budgets included, while `ALTER VIEW ... AS` restates the body alone
and keeps the options the view stands with. The statement-level
refusals are planned without a server in `crates/gnitz-sql/src/suites`; the
RESTRICT a dependent view imposes is `test_alter.py`'s; the output column
aliases are `relational_shape/test_view_column_order.py`'s.
"""

import gnitz
import pytest
from _catalog import family, schema_id
from _feedviews import Subscriber
from _read import bag, scanned


def _replaces(client, sql, name):
    """Whether `sql` put a new view under `name`: a replaced view takes a fresh id."""
    before = client.resolve_table(name)[0]
    client.execute_sql(sql)
    return client.resolve_table(name)[0] != before


def _budgets(client):
    """Each view of the schema's (name, capacity_bytes, delta_bytes)."""
    return family(client, "views", "name", "capacity_bytes", "delta_bytes", where=f"schema_id = {schema_id(client)}")


_DEFINITIONS = [  # (first, second, replaced)
    ("SELECT id, a FROM t", "select  id ,\n a\nfrom   t", False),
    ("SELECT id, a FROM t", "SELECT x.id, x.a FROM t AS x", False),
    ("SELECT id, a, b FROM t", "SELECT * FROM t", False),
    ("SELECT id FROM t WHERE a > 5 AND b > 50", "SELECT id FROM t WHERE ((a > 5) AND (b > 50))", False),
    ("SELECT a, SUM(b) AS s FROM t GROUP BY a", "SELECT a, SUM(b) AS s FROM t GROUP BY a", False),
    ("SELECT x.id, y.b FROM t x JOIN t y ON x.a = y.a", "SELECT x.id, y.b FROM t x JOIN t y ON x.a = y.a", False),
    ("SELECT id, a FROM t WHERE a > 5", "SELECT id, a FROM t WHERE a > 15", True),
    ("SELECT id, a AS x FROM t", "SELECT id, b AS x FROM t", True),
    ("SELECT a, SUM(b) AS s FROM t GROUP BY a", "SELECT a, MAX(b) AS s FROM t GROUP BY a", True),
    ("SELECT x.id, y.b FROM t x JOIN t y ON x.a = y.a", "SELECT x.id, y.b FROM t x JOIN t y ON x.a = y.b", True),
    ("SELECT id, a FROM t", "SELECT id, a AS a2 FROM t", True),
]


@pytest.mark.parametrize("verb", ["ALTER VIEW", "CREATE OR REPLACE VIEW"])
def test_a_view_is_replaced_only_by_a_different_definition(client, base, verb):
    """Another spelling of the standing definition keeps the view; another
    definition takes a fresh id. Either way the view then holds, and keeps
    maintaining, what a view freshly created over the second body holds —
    weights included, so the old body's rows left beside the new ones show."""
    for i, (first, _, _) in enumerate(_DEFINITIONS):
        client.execute_sql(f"CREATE VIEW v{i} AS {first}")
    assert [
        _replaces(client, f"{verb} v{i} AS {second}", f"v{i}") for i, (_, second, _) in enumerate(_DEFINITIONS)
    ] == [r for *_, r in _DEFINITIONS]
    client.execute_sql("; ".join(f"CREATE VIEW f{i} AS {second}" for i, (_, second, _) in enumerate(_DEFINITIONS)))
    client.execute_sql("INSERT INTO t VALUES (3, 30, 300)")
    for i, d in enumerate(_DEFINITIONS):
        assert bag(scanned(client, f"v{i}")) == bag(scanned(client, f"f{i}")), d


def test_the_with_clause_is_part_of_the_definition(client, base):
    """Adding or changing a `WITH (...)` replaces the view and restating it does
    not. `CREATE OR REPLACE VIEW` writes the budget out as stated: a restated one
    is kept on the new body, and an omitted one asks for an unbounded, unfed view
    rather than silently carrying the old budget forward."""
    body = "SELECT id, a FROM t"
    client.execute_sql(f"CREATE VIEW bounded WITH (capacity = '4 MB') AS {body}; CREATE VIEW fed AS {body}")
    for budget, replaced in (("1 MB", True), ("1 MB", False), ("4 MB", True)):
        sql = f"CREATE OR REPLACE VIEW fed WITH (delta = '{budget}') AS {body}"
        assert _replaces(client, sql, "fed") == replaced, budget

    client.execute_sql(
        "CREATE OR REPLACE VIEW bounded WITH (capacity = '4 MB') AS SELECT id, b FROM t; "
        "CREATE OR REPLACE VIEW fed WITH (delta = '4 MB') AS SELECT id, b FROM t"
    )
    assert _budgets(client) == {("bounded", 4 << 20, 0): 1, ("fed", 0, 4 << 20): 1}
    for name in ("bounded", "fed"):
        assert bag(scanned(client, name)) == {(1, 100): 1, (2, 200): 1}, name

    for name in ("bounded", "fed"):
        assert _replaces(client, f"CREATE OR REPLACE VIEW {name} AS {body}", name)
    assert _budgets(client) == {("bounded", 0, 0): 1, ("fed", 0, 0): 1}


def test_alter_view_keeps_the_standing_budget(client, base):
    """`ALTER VIEW ... AS` has nowhere to state a budget, so a bounded or fed view
    keeps its own on the new body, and holds what that body selects."""
    body = "SELECT id, a FROM t"
    client.execute_sql(
        f"CREATE VIEW bounded WITH (capacity = '4 MB') AS {body}; CREATE VIEW fed WITH (delta = '1 MB') AS {body}"
    )
    for name in ("bounded", "fed"):
        assert not _replaces(client, f"ALTER VIEW {name} AS {body}", name)
        assert _replaces(client, f"ALTER VIEW {name} AS SELECT id, b FROM t", name)
        assert bag(scanned(client, name)) == {(1, 100): 1, (2, 200): 1}, name
    assert _budgets(client) == {("bounded", 4 << 20, 0): 1, ("fed", 0, 1 << 20): 1}


_FED = "VIEW v WITH (delta = '1 MB') AS SELECT id, a FROM t"


@pytest.mark.parametrize(
    "ddl, replaced",
    [
        (f"CREATE OR REPLACE {_FED}", False),
        (f"CREATE OR REPLACE {_FED} WHERE a > 0", True),
        (f"DROP VIEW v; CREATE {_FED}", True),
    ],
    ids=["unchanged", "changed", "drop-and-create"],
)
def test_a_feed_cursor_polls_on_exactly_when_the_view_is_kept(client, base, ddl, replaced):
    """Restating the standing definition replaces nothing: a feed cursor taken
    before it polls on. A replaced view takes a fresh id whose rounds come from
    the same global counter, so an unrefused cursor would be answered with the
    new view's deltas above the stale round — and a replaced view's backfill
    never enters a delta store, so applying them would yield a copy missing
    everything below it. The cursor is refused instead, and a re-read at 0
    recovers. A changed `CREATE OR REPLACE` is the case nothing else tells a
    subscriber about: unlike a drop, the name still resolves."""
    client.execute_sql(f"CREATE {_FED}")
    stale = Subscriber(client, "v")
    stale.bootstrap()

    assert _replaces(client, ddl, "v") == replaced
    client.execute_sql("INSERT INTO t VALUES (3, 30, 300)")
    sub = Subscriber(client, "v")
    sub.cursor = stale.cursor
    if not replaced:
        assert bag(sub.poll()) == {(3, 30): 1}
        return
    with pytest.raises(gnitz.GnitzDeltaExpiredError):
        sub.poll()
    sub.bootstrap()
    sub.assert_converged("after re-resolving and bootstrapping")


def test_an_unchanged_replace_keeps_a_dependent_view(client, base):
    """Restating the standing definition replaces nothing, so a view over it
    keeps maintaining."""
    body = "SELECT id, a FROM t"
    client.execute_sql(f"CREATE VIEW v AS {body}; CREATE VIEW w AS SELECT id FROM v WHERE a > 5")
    assert not _replaces(client, f"CREATE OR REPLACE VIEW v AS {body}", "v")
    client.execute_sql("INSERT INTO t VALUES (3, 30, 300)")
    assert bag(scanned(client, "w")) == {(1,): 1, (2,): 1, (3,): 1}


def test_a_renamed_source_leaves_the_definition_standing(client, base):
    """A definition records what it resolved to, not its text: restated over the
    renamed source's new names it is the same definition."""
    client.execute_sql(
        "CREATE VIEW v AS SELECT id, a FROM t; ALTER TABLE t RENAME COLUMN a TO a_new; ALTER TABLE t RENAME TO u"
    )
    assert not _replaces(client, "CREATE OR REPLACE VIEW v AS SELECT id, a_new AS a FROM u", "v")


def test_one_text_read_in_another_schema_is_another_definition(other_client, client, base):
    """The same text, resolved from another schema, reads another `t`: it
    replaces the view, which then maintains from that `t`."""
    client.execute_sql("CREATE VIEW v AS SELECT id, a FROM t")
    before = client.resolve_table("v")[0]
    other_client.execute_sql(
        "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, a BIGINT NOT NULL, b BIGINT NOT NULL); "
        f"CREATE OR REPLACE VIEW {client.schema}.v AS SELECT id, a FROM t; "
        "INSERT INTO t VALUES (9, 90, 900)"
    )
    assert client.resolve_table("v")[0] != before
    assert bag(scanned(client, "v")) == {(9, 90): 1}
