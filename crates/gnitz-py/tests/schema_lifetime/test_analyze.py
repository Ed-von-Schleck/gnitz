"""`ANALYZE`: views planned again from their definitions against what their
sources hold.

A join's order is chosen when its view is planned, usually before its sources
hold rows. `ANALYZE` measures the relations views read and plans each view again
under the measures: a view whose plan changes is replaced, as `CREATE OR REPLACE
VIEW` of its own definition replaces it, and one whose plan stands keeps its id.
The join-order choice itself is planned without a server in
`crates/gnitz-sql/src/suites`.
"""

import gnitz
import pytest
from _read import reads_alike, rows
from _sql import insert

# Two filters of one shape: by shape alone they tie, and the written order joins
# `users` first; on the rows below `items` keeps far fewer.
_BODY = (
    "SELECT e.id, e.amount, u.country FROM events e, users u, items i "
    "WHERE e.user_id = u.id AND e.item_id = i.id AND u.plan = 0 AND i.cat = 7"
)


@pytest.fixture
def shop(client):
    """100 `users`, nearly all on plan 0, and 40 `items` in 20 categories, with
    `events` over them still empty."""
    return _shop(client)


def _shop(client):
    """The `shop` fixture's tables and rows, in `client`'s schema."""
    client.execute_sql(
        "CREATE TABLE users (id BIGINT NOT NULL PRIMARY KEY, plan BIGINT NOT NULL, country BIGINT NOT NULL); "
        "CREATE TABLE items (id BIGINT NOT NULL PRIMARY KEY, cat BIGINT NOT NULL); "
        "CREATE TABLE events (id BIGINT NOT NULL PRIMARY KEY, user_id BIGINT NOT NULL, "
        "item_id BIGINT NOT NULL, amount BIGINT NOT NULL)"
    )
    insert(client, "users", [(k, int(k % 20 == 0), k % 7) for k in range(1, 101)])
    insert(client, "items", [(k, k % 20) for k in range(1, 41)])
    return client


def _events(client, lo, hi):
    """Events `lo..hi`."""
    insert(client, "events", [(k, k % 100 + 1, k % 40 + 1, k % 13) for k in range(lo, hi)])


def _id(client, name):
    return client.resolve_table(name)[0]


def test_analyze_plans_a_view_again_by_what_its_sources_hold(shop):
    """The join reorders once the rows show which filter keeps fewer, and the
    view then holds, and keeps maintaining, what a view created afterwards over
    the same body holds — weights included. A view whose plan stands keeps its
    id."""
    shop.execute_sql(f"CREATE VIEW v AS {_BODY}; CREATE VIEW w AS SELECT id, country FROM users WHERE plan = 0")
    _events(shop, 0, 2000)
    v, w = _id(shop, "v"), _id(shop, "w")
    shop.execute_sql("ANALYZE")
    assert _id(shop, "v") != v
    assert _id(shop, "w") == w
    shop.execute_sql(f"CREATE VIEW f AS {_BODY}")
    _events(shop, 2000, 2500)
    shop.execute_sql("DELETE FROM events WHERE id < 300; UPDATE users SET plan = 1 WHERE id = 8")
    reads_alike(shop, "v", "f", key=None)


def test_analyze_measures_more_rows_per_worker_than_an_adhoc_fold_holds_groups(own_server):
    """ANALYZE reads each join side by an ad-hoc fold grouped by its join key,
    whose per-worker partials number that key's values: every worker holds
    more `events` than the group cap, yet the values of each key fit it."""
    with gnitz.connect(own_server.start(extra_env={"GNITZ_ADHOC_GROUP_CAP": "200"}).target) as client:
        _shop(client)
        client.execute_sql(f"CREATE VIEW v AS {_BODY}")
        _events(client, 0, 2000)
        v = _id(client, "v")
        client.execute_sql("ANALYZE")
        assert _id(client, "v") != v
        client.execute_sql(f"CREATE VIEW f AS {_BODY}")
        reads_alike(client, "v", "f", key=None)


def test_a_view_analyze_replaces_keeps_its_column_names_and_definition(shop):
    """A view whose column list renames its body's columns is replaced under
    those names, recording the definition it was created with."""
    shop.execute_sql(f"CREATE VIEW v (event, spent, land) AS {_BODY}")
    _events(shop, 0, 2000)
    definition = "SELECT definition FROM _system.views WHERE name = 'v'"
    before = rows(shop, definition)
    assert len(before) == 1
    v = _id(shop, "v")
    shop.execute_sql("ANALYZE")
    assert _id(shop, "v") != v
    assert rows(shop, definition) == before
    shop.execute_sql(f"CREATE VIEW f (event, spent, land) AS {_BODY}")
    reads_alike(shop, "v", "f", reads=["SELECT event, spent, land FROM {v}"], key=None)


def test_analyze_of_a_relation_plans_the_views_reading_it(shop):
    """`ANALYZE r` plans again the views reading `r`; a relation that does not
    exist is an error."""
    shop.execute_sql(f"CREATE VIEW v AS {_BODY}")
    _events(shop, 0, 2000)
    v = _id(shop, "v")
    shop.execute_sql("ANALYZE items")
    assert _id(shop, "v") != v
    with pytest.raises(gnitz.GnitzError, match="nowhere"):
        shop.execute_sql("ANALYZE nowhere")


def test_a_view_another_view_reads_keeps_its_plan(shop):
    """Replacing a view another reads is refused, so `ANALYZE` leaves it, and
    the view over it, as they stand."""
    shop.execute_sql(f"CREATE VIEW v AS {_BODY}; CREATE VIEW over_v AS SELECT id FROM v WHERE amount > 5")
    _events(shop, 0, 2000)
    v = _id(shop, "v")
    shop.execute_sql("ANALYZE")
    assert _id(shop, "v") == v
    shop.execute_sql(f"CREATE VIEW f AS SELECT id FROM ({_BODY}) b WHERE amount > 5")
    _events(shop, 2000, 2500)
    reads_alike(shop, "over_v", "f", key=None)


def test_analyze_is_refused_inside_a_transaction(shop):
    shop.execute_sql("BEGIN")
    with pytest.raises(gnitz.GnitzError, match="not allowed inside a transaction"):
        shop.execute_sql("ANALYZE")
    shop.execute_sql("ROLLBACK")


@pytest.mark.parametrize("sql", ["ANALYZE TABLE users", "ANALYZE users (plan)"])
def test_analyze_refuses_what_it_does_not_support(shop, sql):
    with pytest.raises(gnitz.GnitzError, match="ANALYZE"):
        shop.execute_sql(sql)
