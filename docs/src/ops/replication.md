# Replication and failover

A *follower* is a second server that keeps a copy of a *primary*'s database.
It applies every write and every DDL statement the primary commits, in the
order the primary committed them, and maintains every view itself, so reads,
[delta feeds](../concepts/feeds.md) and [mirrors](../clients/mirrors.md) work
on it as they do on the primary. It refuses writes until it is *promoted*;
from then on it is a primary.

Replication is asynchronous: the primary acknowledges a write without waiting
for its followers. If the primary is lost, the writes it acknowledged but had
not yet sent are lost with it. Failover is manual: nothing promotes a follower
by itself, and nothing stops the old primary.

## Setting up

The primary keeps its log for followers when started with
[`--repl-retain`](configuration.md#options); a follower names its primary with
`--follow`:

```sh
gnitz-server --repl-retain=4GB /var/lib/gnitz /run/gnitz/gnitz.sock
gnitz-server --follow=/run/gnitz/gnitz.sock --repl-retain=4GB \
    /var/lib/gnitz-follower /run/gnitz/follower.sock
```

Give the follower `--repl-retain` too: once promoted, it can then be followed
in turn.

A follower on another host follows a TLS target, such as
`--follow=tls://db1.example.com:7543`, with an access token of the primary's in
its `GNITZ_TOKEN`. Following reads the whole database, so a client that can
connect to the primary can follow it. A follower may run at a different worker
count from its primary, and must be the same release.

On an empty data directory, a follower first reads the whole database as it
stood at one point of the primary's log that the primary has made durable,
then applies everything committed after it. Each write and DDL statement is
applied whole, so a read on a follower sees the database as the primary held
it at some point, never part of a transaction.

## Watching a follower

`\replication` in the [shell](../clients/shell.md#meta-commands), and
`replication_status()` in [Python](../clients/python.md#replication), show a
server's *history* and *position*. On a primary, the position is the end of
its log; on a follower, how far it has applied its primary's.

```sh
gnitz /run/gnitz/gnitz.sock -c '\replication'
gnitz /run/gnitz/follower.sock -c '\replication'
```

A follower with the primary's history and a position at or past the
primary's has applied every write the primary had acknowledged when it was
asked. Positions compare only within one history.

`replication_status(at, wait)` on a follower waits up to `wait` seconds for its
position to reach `at`. Waiting for a position read off the primary right
after a write is how to read that write on the follower.

When a follower cannot go on, such as when its primary keeps no log for
followers, it says why in its log and stops applying. It still serves reads
and still refuses writes. Restart it once the cause is fixed, or promote it.

## Retention

The primary keeps in `<data_dir>/repl` what its followers may still need: at
each checkpoint, the log the checkpoint drops is copied there, and the oldest
copies are deleted once they hold more than the `--repl-retain` size. A
follower that falls further behind than that, while it is stopped included,
reads the whole database again by itself. Size `--repl-retain` for the writes
the primary takes during the longest outage of a follower you want it to
survive.

A primary that restarts, whether stopped or crashed, keeps what it kept, and
its followers go on from where they were. A follower that restarts goes on
from the last position it recorded, which it does about once a second while
the primary commits.

A primary restored from a [backup](backup.md), or started on another data
directory, starts a new history. A follower of the old one reads the whole
database again rather than apply the new primary's writes on top of a
different database.

## Switching over

To move the primary role without losing a write, while both servers run:

1. Stop the clients writing to the primary.
2. Read the primary's position with `\replication`, and wait for the
   follower's to reach it.
3. Stop the primary.
4. Promote the follower with `\promote`, and point the clients at it.

```sh
gnitz /run/gnitz/follower.sock -c '\promote'
```

## Failing over

When the primary is lost, make sure it stays stopped, then promote the
follower and point the clients at it. Two servers taking writes hold two
diverging databases, and nothing merges them. Writes the old primary
acknowledged after the follower's last position are lost.

A promoted data directory refuses `--follow`, since it holds writes its
primary never made. To have a follower again, start one on an empty data
directory following the new primary; the old primary's data directory can be
emptied and reused that way. A follower's data directory started without
`--follow` is promoted when it starts.

## What a follower does not copy

- A [stream](../concepts/relations.md)'s rows are never stored, and its pushes
  are not sent to followers: a view over a stream holds on a follower what it
  holds on a primary after a restart.
- A view reading `NOW()` reads the follower's own clock.
- `_system.storage` reports the follower's own stores.
- A floating-point `SUM` or `AVG` depends on the order it adds in, which a
  different worker count changes: it may differ from the primary's in its
  last digits.
- Checkpoints, backups and delta feeds are each server's own.
