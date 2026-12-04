"""A view's fill runs beside the reads and writes that touch nothing it writes.

The case arms a seam that holds a fill on every worker, so it gets its own server.
"""

import gnitz
from _read import bag, scanned
from _serverproc import MULTI, START_TIMEOUT, await_log, join_or_fail, spawn
from _sql import values

# Rows enough that the insert releasing the hold reaches every worker: a push
# reaches only the workers its rows route to.
RELEASE = [(pk, 30) for pk in range(3, 259)]


def _await_every_worker(server, marker):
    for w in range(server.workers):
        await_log(server.proc, lambda w=w: server.worker_log_texts()[w], marker, START_TIMEOUT)


def test_a_fill_holds_off_only_the_reads_of_the_views_it_fills(own_server):
    """`GNITZ_INJECT_FILL_HOLD=2` holds each worker's second fill — `v`'s, the
    first being `old`'s — before it starts, until the worker applies a push: the
    fill laid out, the CREATE VIEW unanswered. Meanwhile one connection reads the
    table and the older view, and both answer. Another reads `v`: that read is
    behind the fill in the log, so every worker parks it, and it answers with
    the filled view once the fill ends. An insert into the table reaching every
    worker releases the hold, and the view then holds every row once."""
    own_server.start(workers=MULTI, extra_env={"GNITZ_INJECT_FILL_HOLD": "2"})
    target = own_server.target
    with gnitz.connect(target) as ddl, gnitz.connect(target) as peer, gnitz.connect(target) as viewer:
        ddl.execute_sql(
            "CREATE TABLE t (pk BIGINT NOT NULL PRIMARY KEY, val BIGINT NOT NULL); "
            "INSERT INTO t VALUES (1, 10), (2, 20); "
            "CREATE VIEW old AS SELECT pk, val FROM t WHERE val < 15"
        )
        create = spawn(ddl.execute_sql, "CREATE VIEW v AS SELECT pk, val FROM t WHERE val > 10")
        _await_every_worker(own_server, "fill hold: parked")
        filled = {(2, 20): 1}

        def read_during_the_fill():
            # Answered once filled, and ahead of the tick that brings the insert.
            assert bag(scanned(viewer, "v"), "pk", "val") == filled

        read = spawn(read_during_the_fill)

        def read_beside_the_fill():
            assert bag(scanned(peer, "t"), "pk", "val") == {(1, 10): 1, (2, 20): 1}
            assert bag(scanned(peer, "old"), "pk", "val") == {(1, 10): 1}

        join_or_fail("a read of the table or the older view waited for the fill", spawn(read_beside_the_fill))
        # The read of `v` has reached every worker, behind the fill.
        _await_every_worker(own_server, "fill hold: a read parked")
        assert create.is_alive() and read.is_alive()

        peer.execute_sql(f"INSERT INTO t VALUES {values(RELEASE)}")
        join_or_fail("the CREATE VIEW or the read of its view never returned", create, read)
        assert bag(scanned(peer, "v"), "pk", "val") == filled | {row: 1 for row in RELEASE}
