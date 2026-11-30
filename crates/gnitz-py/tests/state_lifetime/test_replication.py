"""A follower across the process boundaries of either server: its bootstrap,
the zones it applies, a crash of the primary or of itself, a position its
primary no longer keeps, another history, and promotion.

Every test ends on `assert_replica`: the follower holding, weight for weight,
what the primary holds.
"""

import pytest

import gnitz

from _read import bag, rows
from _replication import caught_up, check, follower_of, primary
from _serverproc import ServerProc

SCHEMA = """
CREATE TABLE orders (id BIGINT PRIMARY KEY, customer BIGINT, amount BIGINT);
CREATE TABLE customers (id BIGINT PRIMARY KEY, name TEXT);
CREATE TABLE seq (id SERIAL PRIMARY KEY, note TEXT);
CREATE VIEW totals AS SELECT customer, SUM(amount) AS total, COUNT(*) AS n FROM orders GROUP BY customer;
CREATE VIEW named AS SELECT o.id, c.name, o.amount FROM orders o JOIN customers c ON o.customer = c.id;
CREATE INDEX ON orders (customer);
"""


def load(conn, lo, hi):
    conn.execute_sql(
        "INSERT INTO orders VALUES " + ", ".join(f"({i}, {i % 7}, {i * 3})" for i in range(lo, hi))
    )
    conn.execute_sql(
        "INSERT INTO customers VALUES " + ", ".join(f"({c}, 'c{c}')" for c in range(7))
        + " ON CONFLICT (id) DO UPDATE SET name = excluded.name"
    )
    conn.execute_sql("INSERT INTO seq (note) VALUES ('a'), ('b')")


def churn(conn):
    conn.execute_sql("UPDATE orders SET amount = amount + 1 WHERE id % 5 = 0")
    conn.execute_sql("DELETE FROM orders WHERE id % 11 = 0")
    conn.execute_sql("INSERT INTO orders VALUES (100000, 3, 1)")


@pytest.fixture
def pair(tmp_path, _sock_path):
    leader = primary(ServerProc(str(tmp_path / "primary"), _sock_path()))
    follower = follower_of(leader, str(tmp_path / "follower"), _sock_path())
    try:
        yield leader, follower
    finally:
        follower.stop()
        leader.stop()


def bootstraps(follower):
    """How many bootstraps the follower's log records, every boot's."""
    with open(follower.log_path) as f:
        return f.read().count("replication: bootstrapped at")


def test_a_follower_bootstraps_then_applies_every_commit(pair):
    leader, follower = pair
    leader.start()
    with gnitz.connect(leader.target) as p:
        p.execute_sql(SCHEMA)
        load(p, 0, 200)
    # Another worker count: every replicated push is routed again.
    follower.start(workers=3)
    check(leader, follower)
    indexed = "SELECT id, amount FROM orders WHERE customer = 3"
    with gnitz.connect(leader.target) as p, gnitz.connect(follower.target) as f:
        assert bag(rows(f, indexed)) == bag(rows(p, indexed)) != {}
    with gnitz.connect(leader.target) as p:
        load(p, 200, 400)
        churn(p)
        p.execute_sql("DROP VIEW named")
        p.execute_sql("ALTER TABLE customers ADD COLUMN tier BIGINT")
        p.execute_sql("INSERT INTO customers VALUES (50, 'late', 2)")
        p.execute_sql("CREATE VIEW big AS SELECT id, amount FROM orders WHERE amount > 500")
        p.execute_sql("CREATE TABLE gone (k BIGINT PRIMARY KEY)")
        p.execute_sql("DROP TABLE gone")
        p.execute_sql("CREATE TABLE codes (id BIGINT PRIMARY KEY, code BIGINT)")
        p.execute_sql("INSERT INTO codes VALUES (1, 100), (2, 200), (3, 300)")
        p.execute_sql("CREATE UNIQUE INDEX ON codes (code)")
        p.execute_sql("INSERT INTO codes VALUES (4, 400)")
    check(leader, follower)
    by_code = "SELECT id FROM codes WHERE code = 400"
    with gnitz.connect(leader.target) as p, gnitz.connect(follower.target) as f:
        assert bag(rows(f, by_code)) == bag(rows(p, by_code)) == {(4,): 1}
        assert bag(rows(f, indexed)) == bag(rows(p, indexed))
    assert bootstraps(follower) == 1


def test_a_transaction_reaches_the_follower_whole(pair):
    leader, follower = pair
    leader.start()
    follower.start()
    with gnitz.connect(leader.target) as p:
        p.execute_sql(SCHEMA)
        with p.transaction() as txn:
            txn.execute_sql("INSERT INTO orders VALUES (1, 1, 10), (2, 1, 20)")
            txn.execute_sql("INSERT INTO customers VALUES (1, 'one')")
    check(leader, follower)


def test_a_follower_refuses_writes(pair):
    leader, follower = pair
    leader.start()
    with gnitz.connect(leader.target) as p:
        p.execute_sql(SCHEMA)
    follower.start()
    caught_up(leader.target, follower.target)
    with gnitz.connect(follower.target) as f:
        for sql in (
            "INSERT INTO orders VALUES (1, 1, 1)",
            "CREATE TABLE t (k BIGINT PRIMARY KEY)",
            "INSERT INTO seq (note) VALUES ('x')",
        ):
            with pytest.raises(gnitz.GnitzRefusedError, match="takes no writes"):
                f.execute_sql(sql)
        # Reads are served.
        assert rows(f, "SELECT * FROM orders") == []


@pytest.mark.parametrize("graceful", [False, True], ids=["killed", "stopped"])
def test_a_restarted_primary_is_followed_on(pair, graceful):
    leader, follower = pair
    leader.start()
    follower.start()
    with gnitz.connect(leader.target) as p:
        p.execute_sql(SCHEMA)
        load(p, 0, 100)
    caught_up(leader.target, follower.target)
    leader.restart(graceful=graceful)
    with gnitz.connect(leader.target) as p:
        load(p, 100, 200)
        churn(p)
    check(leader, follower)
    assert bootstraps(follower) == 1


@pytest.mark.parametrize("stage", ["push", "catalog", "record"])
def test_a_crashed_follower_resumes_without_applying_twice(pair, stage):
    leader, follower = pair
    leader.start()
    with gnitz.connect(leader.target) as p:
        p.execute_sql(SCHEMA)
        load(p, 0, 50)
    follower.start(extra_env={"GNITZ_INJECT_FOLLOWER_ABORT": stage})
    with gnitz.connect(leader.target) as p:
        load(p, 50, 100)
        p.execute_sql("CREATE VIEW late AS SELECT customer, MAX(amount) AS top FROM orders GROUP BY customer")
        churn(p)
    assert follower.wait_for_exit(timeout=30) != 0
    follower.start()
    with gnitz.connect(leader.target) as p:
        load(p, 100, 150)
    check(leader, follower)
    assert bootstraps(follower) == 1


def test_a_position_the_primary_dropped_bootstraps_again(tmp_path, _sock_path):
    # Keep one epoch, and close one at every few groups.
    leader = primary(ServerProc(str(tmp_path / "primary"), _sock_path()), retain="1B")
    leader.extra_env["GNITZ_CHECKPOINT_BYTES"] = "65536"
    follower = follower_of(leader, str(tmp_path / "follower"), _sock_path())
    try:
        leader.start()
        follower.start()
        with gnitz.connect(leader.target) as p:
            p.execute_sql(SCHEMA)
            p.execute_sql("CREATE TABLE dropped_meanwhile (k BIGINT PRIMARY KEY)")
            load(p, 0, 100)
        caught_up(leader.target, follower.target)
        follower.stop()
        with gnitz.connect(leader.target) as p:
            for lo in range(100, 3000, 100):
                load(p, lo, lo + 100)
            churn(p)
            p.execute_sql("DROP TABLE dropped_meanwhile")
        follower.start()
        check(leader, follower)
        assert bootstraps(follower) == 2
    finally:
        follower.stop()
        leader.stop()


def test_another_history_bootstraps_again(tmp_path, _sock_path):
    first = primary(ServerProc(str(tmp_path / "first"), _sock_path()))
    second = primary(ServerProc(str(tmp_path / "second"), _sock_path()))
    follower = follower_of(first, str(tmp_path / "follower"), _sock_path())
    try:
        first.start()
        second.start()
        with gnitz.connect(first.target) as p:
            p.execute_sql(SCHEMA)
            load(p, 0, 50)
        with gnitz.connect(second.target) as p:
            p.execute_sql("CREATE TABLE other (k BIGINT PRIMARY KEY, v TEXT)")
            p.execute_sql("INSERT INTO other VALUES (1, 'x')")
        follower.start()
        caught_up(first.target, follower.target)
        follower.stop()
        # The same data directory, now following another server.
        follower.extra_args = [f"--follow={second.sock_path}"]
        follower.start()
        check(second, follower)
        assert bootstraps(follower) == 2
    finally:
        for proc in (follower, first, second):
            proc.stop()


def test_a_promoted_follower_takes_writes_and_never_follows_again(pair):
    leader, follower = pair
    leader.start()
    with gnitz.connect(leader.target) as p:
        p.execute_sql(SCHEMA)
        load(p, 0, 100)
    follower.start()
    check(leader, follower)
    with gnitz.connect(leader.target) as p:
        taken = {r.id for r in rows(p, "SELECT id FROM seq")}
        relations = {r.table_id for r in rows(p, "SELECT table_id FROM _system.tables")}
        leader_history, _ = p.replication_status()
    leader.stop()
    with gnitz.connect(follower.target) as f:
        f.promote()
        # It answers for its own log from here on, not the one it followed.
        assert f.replication_status()[0] != leader_history
        f.execute_sql("INSERT INTO orders VALUES (5000, 1, 1)")
        f.execute_sql("INSERT INTO seq (note) VALUES ('after')")
        f.execute_sql("CREATE TABLE fresh (k BIGINT PRIMARY KEY)")
        # Ids continue above everything the primary handed out.
        new = {r.id for r in rows(f, "SELECT id FROM seq")} - taken
        assert len(new) == 1 and min(new) > max(taken)
        (fresh,) = [r.table_id for r in rows(f, "SELECT table_id FROM _system.tables WHERE name = 'fresh'")]
        assert fresh > max(relations)
        assert bag(rows(f, "SELECT total FROM totals WHERE customer = 1"))
    follower.stop()
    code = follower.start_expecting_exit("was a follower that was promoted")
    assert code != 0
    # Without --follow it serves, and keeps what it took.
    follower.extra_args = []
    follower.start()
    with gnitz.connect(follower.target) as f:
        assert rows(f, "SELECT k FROM fresh") == []


def test_a_follower_served_without_follow_is_promoted(pair):
    leader, follower = pair
    leader.start()
    with gnitz.connect(leader.target) as p:
        p.execute_sql(SCHEMA)
        load(p, 0, 20)
    follower.start()
    check(leader, follower)
    follower.stop()
    following = list(follower.extra_args)
    follower.extra_args = []
    follower.start()
    with gnitz.connect(follower.target) as f:
        f.execute_sql("INSERT INTO orders VALUES (9000, 1, 1)")
    follower.stop()
    follower.extra_args = following
    assert follower.start_expecting_exit("was a follower that was promoted") != 0


def test_a_follower_of_a_server_keeping_no_log_fails_and_refuses_writes(tmp_path, _sock_path):
    leader = ServerProc(str(tmp_path / "primary"), _sock_path())
    follower = follower_of(leader, str(tmp_path / "follower"), _sock_path())
    try:
        leader.start()
        follower.start()
        with gnitz.connect(follower.target) as f:
            history, position = f.replication_status(at=1, wait=2.0)
            assert (history, position) == (0, 0)
            # Failed, it still takes no writes until it is promoted.
            with pytest.raises(gnitz.GnitzRefusedError, match="until it is promoted"):
                f.execute_sql("CREATE TABLE t (k BIGINT PRIMARY KEY)")
            f.promote()
            f.execute_sql("CREATE TABLE t (k BIGINT PRIMARY KEY)")
        with open(follower.log_path) as log:
            assert "--repl-retain" in log.read()
    finally:
        follower.stop()
        leader.stop()
