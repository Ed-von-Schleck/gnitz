"""Failover: a follower promoted in its primary's place, and every other
server of that primary going on under it from the zones it holds, without
reading the database again.

A follower joins the promoted server at the point of its log where it holds
what the follower holds. The old primary, and a follower that applied zones
the promoted server never got, first drop those zones: a server restarted
with `--follow` naming the promoted one replays its log only up to that point,
while the log still holds every zone past it.
"""

import gnitz
import pytest

from _read import rows
from _replication import SCHEMA, bootstraps, caught_up, check, churn, follower_of, load, primary, rolled_back
from _serverproc import ServerProc, await_log


class Servers:
    """The servers a test makes, none started; each is stopped at its end."""

    def __init__(self, tmp_path, sock_path):
        self.tmp_path, self.sock_path, self.made = tmp_path, sock_path, []

    def add(self, proc):
        self.made.append(proc)
        return proc

    def primary(self, name, address=None):
        return self.add(primary(ServerProc(str(self.tmp_path / name), address or self.sock_path())))

    def follower(self, name, leader):
        return self.add(follower_of(leader, str(self.tmp_path / name), self.sock_path()))

    def candidate(self, name, leader):
        """A follower of `leader` that keeps its log, so it can be followed
        once promoted."""
        return primary(self.follower(name, leader))


@pytest.fixture
def servers(tmp_path, _sock_path):
    made = Servers(tmp_path, _sock_path)
    yield made
    for proc in reversed(made.made):
        proc.stop()


def suffix(conn):
    """Writes and DDL the promoted server never gets."""
    load(conn, 1000, 1100)
    conn.execute_sql("UPDATE orders SET amount = amount * 2 WHERE id % 3 = 0")
    conn.execute_sql("UPDATE customers SET name = 'lost' WHERE id = 3")
    conn.execute_sql("CREATE TABLE lost (k BIGINT PRIMARY KEY)")
    conn.execute_sql("INSERT INTO lost VALUES (1), (2)")
    conn.execute_sql("DROP VIEW named")


def assert_no_suffix(conn):
    assert rows(conn, "SELECT id FROM orders WHERE id >= 1000 AND id < 1100") == []
    assert [r.name for r in rows(conn, "SELECT name FROM customers WHERE id = 3")] == ["c3"]
    names = {r.name for r in rows(conn, "SELECT name FROM _system.tables")}
    assert "lost" not in names
    assert {r.name for r in rows(conn, "SELECT name FROM _system.views")} >= {"named", "totals"}


def test_the_other_followers_follow_the_promoted_one(servers):
    leader = servers.primary("primary")
    promoted = servers.candidate("promoted", leader)
    other = servers.follower("other", leader)
    leader.start()
    promoted.start()
    other.start()
    with gnitz.connect(leader.target) as p:
        p.execute_sql(SCHEMA)
        load(p, 0, 200)
        churn(p)
    caught_up(leader.target, promoted.target)
    caught_up(leader.target, other.target)
    leader.stop()
    with gnitz.connect(promoted.target) as f:
        f.promote()
        load(f, 200, 300)
        f.execute_sql("CREATE TABLE after (k BIGINT PRIMARY KEY)")
    other.stop()
    other.extra_args = [f"--follow={promoted.sock_path}"]
    other.start()
    check(promoted, other)
    with gnitz.connect(promoted.target) as f:
        load(f, 300, 400)
        f.execute_sql("INSERT INTO after VALUES (1)")
    check(promoted, other)
    assert bootstraps(other) == 1


def test_a_follower_follows_on_when_its_target_moves_to_the_promoted_one(servers):
    # The primary's address is taken over by the follower promoted in its
    # place, as a failover that moves a service address does.
    address = servers.sock_path()
    leader = servers.primary("primary", address)
    promoted = servers.candidate("promoted", leader)
    other = servers.follower("other", leader)
    leader.start()
    promoted.start()
    other.start()
    with gnitz.connect(leader.target) as p:
        p.execute_sql(SCHEMA)
        load(p, 0, 100)
    caught_up(leader.target, promoted.target)
    caught_up(leader.target, other.target)
    leader.stop()
    promoted.stop()
    # Served without --follow, it is promoted.
    moved = servers.add(primary(ServerProc(promoted.data_dir, address, log_path=promoted.log_path)))
    moved.start()
    with gnitz.connect(moved.target) as f:
        load(f, 100, 200)
        churn(f)
    check(moved, other)
    assert bootstraps(other) == 1


def test_a_crashed_primary_rolls_back_and_follows_the_promoted_one(servers):
    leader = servers.primary("primary")
    promoted = servers.candidate("promoted", leader)
    leader.start()
    promoted.start()
    with gnitz.connect(leader.target) as p:
        p.execute_sql(SCHEMA)
        load(p, 0, 200)
        churn(p)
    caught_up(leader.target, promoted.target)
    promoted.stop()
    # Acknowledged, durable, and never replicated: lost by the failover.
    with gnitz.connect(leader.target) as p:
        suffix(p)
    leader.stop()
    promoted.start()
    with gnitz.connect(promoted.target) as f:
        f.promote()
        load(f, 2000, 2100)
    leader.extra_args.append(f"--follow={promoted.sock_path}")
    leader.start()
    check(promoted, leader)
    with gnitz.connect(leader.target) as p:
        assert_no_suffix(p)
    assert rolled_back(leader)
    assert bootstraps(leader) == 0
    with gnitz.connect(promoted.target) as f:
        f.execute_sql("DELETE FROM orders WHERE id % 13 = 0")
    check(promoted, leader)
    # A restart goes on from where it stands.
    leader.restart()
    check(promoted, leader)
    assert bootstraps(leader) == 0


def test_a_primary_that_served_again_refuses_to_drop_its_writes(servers):
    # Restarted as a primary after the failover, it checkpointed the writes
    # the promoted follower never got: they cannot be dropped any more.
    leader = servers.primary("primary")
    promoted = servers.candidate("promoted", leader)
    leader.start()
    promoted.start()
    with gnitz.connect(leader.target) as p:
        p.execute_sql(SCHEMA)
        load(p, 0, 100)
    caught_up(leader.target, promoted.target)
    promoted.stop()
    with gnitz.connect(leader.target) as p:
        suffix(p)
    leader.restart()
    leader.stop()
    promoted.start()
    with gnitz.connect(promoted.target) as f:
        f.promote()
    leader.extra_args.append(f"--follow={promoted.sock_path}")
    assert leader.start_expecting_exit("holds writes it took as a primary") != 0
    # Its writes are where they were.
    leader.extra_args.pop()
    leader.start()
    with gnitz.connect(leader.target) as p:
        assert rows(p, "SELECT k FROM lost") != []


def test_a_switchover_loses_nothing(servers):
    leader = servers.primary("primary")
    promoted = servers.candidate("promoted", leader)
    leader.start()
    promoted.start()
    with gnitz.connect(leader.target) as p:
        p.execute_sql(SCHEMA)
        load(p, 0, 200)
        churn(p)
    caught_up(leader.target, promoted.target)
    leader.stop_graceful()
    with gnitz.connect(promoted.target) as f:
        f.promote()
    leader.extra_args.append(f"--follow={promoted.sock_path}")
    leader.start()
    with gnitz.connect(promoted.target) as f:
        load(f, 200, 300)
    check(promoted, leader)
    assert not rolled_back(leader)
    assert bootstraps(leader) == 0


def test_a_follower_past_the_promoted_one_rolls_back(servers):
    leader = servers.primary("primary")
    promoted = servers.candidate("promoted", leader)
    ahead = servers.follower("ahead", leader)
    leader.start()
    promoted.start()
    ahead.start()
    with gnitz.connect(leader.target) as p:
        p.execute_sql(SCHEMA)
        load(p, 0, 200)
    caught_up(leader.target, promoted.target)
    promoted.stop()
    with gnitz.connect(leader.target) as p:
        suffix(p)
    caught_up(leader.target, ahead.target)
    leader.stop()
    ahead.stop()
    promoted.start()
    with gnitz.connect(promoted.target) as f:
        f.promote()
        load(f, 2000, 2100)
    ahead.extra_args = [f"--follow={promoted.sock_path}"]
    ahead.start()
    check(promoted, ahead)
    with gnitz.connect(ahead.target) as a:
        assert_no_suffix(a)
    assert rolled_back(ahead)
    assert bootstraps(ahead) == 1


def test_a_follower_past_its_new_primary_waits_until_it_catches_up(servers):
    # Pointed at another follower of its primary that has not yet applied as
    # far, it is asked to wait, and follows on once that one has.
    leader = servers.primary("primary")
    middle = servers.candidate("middle", leader)
    ahead = servers.follower("ahead", leader)
    leader.start()
    middle.start()
    ahead.start()
    with gnitz.connect(leader.target) as p:
        p.execute_sql(SCHEMA)
        load(p, 0, 200)
    caught_up(leader.target, middle.target)
    middle.stop()
    with gnitz.connect(leader.target) as p:
        load(p, 200, 300)
    caught_up(leader.target, ahead.target)
    # With its primary down, `middle` stays behind `ahead`.
    leader.stop()
    middle.start()
    ahead.stop()
    ahead.extra_args = [f"--follow={middle.sock_path}"]
    ahead.spawn()
    await_log(ahead.proc, ahead.log_text, "has not yet applied this server's last zone", 30)
    leader.start()
    ahead.await_ready(timeout=60)
    check(leader, middle)
    # A follower answers for the history it follows: promoted, `middle`
    # answers for its own log, which `ahead` follows.
    leader.stop()
    with gnitz.connect(middle.target) as m:
        m.promote()
    check(middle, ahead)
    assert bootstraps(ahead) == 1
