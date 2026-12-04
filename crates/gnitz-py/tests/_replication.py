"""A primary and its follower, and the check a replication test ends on.

The check holds the follower to the primary as Z-sets: every catalog family and
every base table, weights included, read once the follower has applied through
the primary's position. Base tables store values, so they agree exactly; a view
is compared only where the test chose its bodies, since a view reading a
stream or `NOW()`, or summing floats, may differ by design.
"""

import time

import gnitz
from _read import bag, rows, scanned
from _serverproc import ServerProc

RETAIN = "64MB"


def replicated_sequence(seq_id):
    """Whether a follower takes `sequences` row `seq_id`: the next catalog id
    and every SERIAL table's. The rest are each server's own."""
    return seq_id == 1 or seq_id >= gnitz.FIRST_USER_TABLE_ID


CATALOG = ("schemas", "tables", "views", "columns", "indices", "circuits")


SCHEMA = """
CREATE TABLE orders (id BIGINT PRIMARY KEY, customer BIGINT, amount BIGINT);
CREATE TABLE customers (id BIGINT PRIMARY KEY, name TEXT);
CREATE TABLE seq (id SERIAL PRIMARY KEY, note TEXT);
CREATE VIEW totals AS SELECT customer, SUM(amount) AS total, COUNT(*) AS n FROM orders GROUP BY customer;
CREATE VIEW named AS SELECT o.id, c.name, o.amount FROM orders o JOIN customers c ON o.customer = c.id;
CREATE INDEX ON orders (customer);
"""


def load(conn, lo, hi):
    conn.execute_sql("INSERT INTO orders VALUES " + ", ".join(f"({i}, {i % 7}, {i * 3})" for i in range(lo, hi)))
    conn.execute_sql(
        "INSERT INTO customers VALUES "
        + ", ".join(f"({c}, 'c{c}')" for c in range(7))
        + " ON CONFLICT (id) DO UPDATE SET name = excluded.name"
    )
    conn.execute_sql("INSERT INTO seq (note) VALUES ('a'), ('b')")


def churn(conn):
    conn.execute_sql("UPDATE orders SET amount = amount + 1 WHERE id % 5 = 0")
    conn.execute_sql("DELETE FROM orders WHERE id % 11 = 0")
    conn.execute_sql("INSERT INTO orders VALUES (100000, 3, 1)")


def bootstraps(follower):
    """How many bootstraps the follower's log records, every boot's."""
    with open(follower.log_path) as f:
        return f.read().count("replication: bootstrapped at")


def rolled_back(proc):
    """Whether the server's log records a boot that dropped zones of its log."""
    return "replication: rolled back" in proc.log_text()


def primary(proc, *, retain=RETAIN):
    """`proc`, a `ServerProc` not yet started, configured to keep its log for followers."""
    proc.extra_args.append(f"--repl-retain={retain}")
    return proc


def follower_of(leader, data_dir, sock_path):
    """A `ServerProc` following `leader`, not yet started."""
    proc = ServerProc(data_dir, sock_path)
    proc.extra_args.append(f"--follow={leader.sock_path}")
    return proc


def caught_up(leader_target, follower_target, timeout=30.0):
    """Wait until the follower has applied every write the primary
    acknowledged before this call; its position."""
    with gnitz.connect(leader_target) as p:
        history, position = p.replication_status()
    # A follower still on another history may stand past `position` in it,
    # which answers at once: wait out its bootstrap too.
    deadline = time.monotonic() + timeout
    with gnitz.connect(follower_target) as f:
        while True:
            got = f.replication_status(at=position, wait=max(0.0, deadline - time.monotonic()))
            if (got[0] == history and got[1] >= position) or time.monotonic() >= deadline:
                break
            time.sleep(0.05)
    assert got[0] == history and got[1] >= position, f"the follower is at {got}, the primary at {(history, position)}"
    return position


def user_relations(conn, family):
    """`{qualified name: id}` of the user tables (no streams) or views."""
    schemas = {r.schema_id: r.name for r in rows(conn, "SELECT * FROM _system.schemas")}
    if family == "tables":
        found = rows(conn, "SELECT table_id, schema_id, name, stream FROM _system.tables")
        return {
            f"{schemas[r.schema_id]}.{r.name}": r.table_id
            for r in found
            if r.table_id >= gnitz.FIRST_USER_TABLE_ID and not r.stream
        }
    found = rows(conn, "SELECT view_id, schema_id, name FROM _system.views WHERE owner_view_id = 0")
    return {f"{schemas[r.schema_id]}.{r.name}": r.view_id for r in found}


def assert_replica(leader, follower, *, views=True):
    """The follower holds what the primary holds: every catalog family but each
    server's own `sequences` rows, every base table, and — with `views` —
    every user view, each compared as a Z-set."""
    for family in CATALOG:
        q = f"SELECT * FROM _system.{family}"
        assert bag(rows(follower, q)) == bag(rows(leader, q)), f"_system.{family} differs"
    seq = "SELECT seq_id, next_val FROM _system.sequences"
    own = lambda c: {k: w for k, w in bag(rows(c, seq)).items() if replicated_sequence(k[0])}
    assert own(follower) == own(leader), "_system.sequences differs"
    for family in ("tables", "views") if views else ("tables",):
        names = user_relations(leader, family)
        assert user_relations(follower, family) == names
        for name in names:
            assert bag(scanned(follower, name)) == bag(scanned(leader, name)), f"{name} differs"


def check(leader, follower, *, views=True):
    """Wait for `follower` to catch up with `leader`, both `ServerProc`s, then
    hold it to `leader` as `assert_replica` does."""
    caught_up(leader.target, follower.target)
    with gnitz.connect(leader.target) as p, gnitz.connect(follower.target) as f:
        assert_replica(p, f, views=views)
