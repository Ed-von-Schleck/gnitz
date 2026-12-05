# Mirrors

A *mirror* is a copy of a view on the client's disk, read inside the
application's process: a `SELECT` over a mirrored view sends nothing to the
server. The view's [delta feed](../concepts/feeds.md) keeps the copy
current, so updating it costs what changed, not the size of the view. While
the server is unreachable, the copy keeps answering with the rows it last
received.

The Python and [Rust](rust.md#mirrors) clients mirror; the shell does not.
This page names the Python client's calls.

## Mirroring a view

Only a view with a delta feed can be mirrored. To mirror a table, mirror a
view that passes it through:

```sql
CREATE TABLE orders (id BIGINT PRIMARY KEY, customer TEXT, amount BIGINT);
CREATE VIEW order_feed WITH (delta = '32 MB') AS SELECT * FROM orders;
```

```python
import gnitz

conn = gnitz.connect("/run/gnitz/gnitz.sock")
conn.mirror_at("/var/cache/myapp/gnitz")
conn.mirror_view("order_feed")
conn.execute_sql("SELECT customer, SUM(amount) AS total FROM order_feed GROUP BY customer")
```

`mirror_at` opens a directory for the copies, which go in its subdirectory
`_mirror`. The first `mirror_view` of a view reads it whole; the call returns
a [`PollResult`](#what-a-sync-reports). From then on the copy answers every
`SELECT` over `order_feed`, filters, grouping, ordering and limits included,
and `scan`, `seek` and `seek_by_index` of it. A local answer's `lsn` is
`None`. `EXPLAIN` shows which reads are local:

```text
read view order_feed (local copy)
```

Reads of anything else, `scan_many`, and every write go to the server. The
copy has the view's indexes too, so an indexed read stays indexed. An index
created on the server reaches the copy at the next `sync`.

## Keeping it current

The copy changes only when the client fetches the view's changes: at
`mirror_view` and at every `sync()`. Until the next one, reads return what the
last one brought, so a write shows up after the next `sync`, whichever
connection made it. Two mirrored views may have been fetched at different
times, so reading one and then the other is not a snapshot of both.

When nothing has changed, `sync(wait=…)` waits up to `wait` seconds for a
change. A `GnitzClient` runs one call at a time, and a call from another
thread while one runs raises `RuntimeError`, so no thread can read through the
client while it waits. With the blocking client, call `sync()` where the copy
has to be current: before a batch of reads, or on a timer. The [asyncio
client](python.md#asyncio) answers other calls while a `sync` waits, so one
task can follow the views while others read, and reconnect when the server
goes away:

```python
import asyncio
import contextlib
import gnitz

async def follow(conn, target):
    while True:
        try:
            synced = await conn.sync(wait=30)
        except gnitz.GnitzConnectionError:
            await asyncio.sleep(1)
            with contextlib.suppress(gnitz.GnitzConnectionError):
                await conn.reconnect(target)
            continue
        for result in synced.mirrored:
            ...
```

### What a sync reports

`sync().mirrored` holds a `PollResult` for each mirrored view, and
`mirror_view` returns one:

| Attribute | |
|---|---|
| `view_id` | The view's id after the call. A view dropped and created again on the server has a new one. |
| `cursor` | How far the copy has followed the feed; `None` when there is no copy to read. |
| `reseeded` | The copy was discarded and read whole. |
| `error` | The exception this view's update failed with. The other views were still updated. |

Besides the first `mirror_view`, a copy is read whole when it cannot follow
the feed:

- it fell further behind than the feed's `delta` holds, including while the
  application was not running;
- the server restarted, since a feed is kept only in memory;
- the view was dropped and created again under its name; the copy follows it
  to its new columns;
- the process ended before the copy was ever saved (see
  [Across restarts](#across-restarts)).

A reseeded copy is correct, but the application is not told what changed, so
anything it built from the copy's earlier rows, such as a cache, has to be
rebuilt. Each reseed reads the whole view: make `delta` big enough for the
writes the view sees between two syncs, counting the application's downtime.

A view whose update failed keeps answering with the rows it had:

- A view dropped on the server fails every sync with `GnitzNotFoundError`,
  until `forget_view(view_id)` removes its copy. A view another connection
  renamed fails the same way until its new name is mirrored. `DROP VIEW` or a
  rename through the mirroring connection itself removes or renames the copy.
- A `sync` that loses the connection fails each view it had not updated with
  `GnitzConnectionError`. From then on `sync` raises `GnitzConnectionError`,
  as reads of anything not mirrored do, until `reconnect(target)` replaces the
  connection; it keeps the copies. Reads of mirrored views go to the server
  until the next `sync`, which reads each copy whole if the server restarted.

## Across restarts

The copies stay on disk, but an application has to call `mirror_view` for each
of its views again at every start; until then no copy answers. A copy the feed
still covers fetches only the changes since it was last saved. A copy that is
no longer mirrored stays on disk until `forget_view` is called with its id, or
the directory is deleted.

Closing the client saves the copies, by `close()`, by leaving `with`, by
`aclose()` or by `close_mirror()`; so does `checkpoint()`, and the client saves
them from time to time as they are updated. A process that ends without
closing the client starts each copy again from where it was last saved, and
reads it whole if it was never saved.

A mirror directory is open in one client at a time: `mirror_at` on a directory
another client holds, in this process or another, is refused. Processes that
each mirror, such as the workers of a web server, need a directory each, and
keep a copy each.

## Reading your own writes

By default, a copy does not show this connection's own writes until a `sync`
carries them. `mirror_at(path, read_your_writes=True)` makes every read show
the writes this connection has sent: until a `sync` carries them, a read of a
mirrored view goes to the server, and a read of an
[alias](#mirroring-part-of-a-view) raises `GnitzMirrorBehindError`. Only the
writes that can change the view count: those to the tables it reads or to a
table a delete cascades from into them, and any DDL. A `sync` does not wait
while a mirrored view is behind this connection's writes, so a task following
the views brings them up to date right after a write. Writes through other
connections are not this connection's.

## Mirroring part of a view

```python
conn.mirror_subscription("big_orders", "SELECT id, amount FROM order_feed WHERE amount > 100")
conn.execute_sql("SELECT * FROM _local.big_orders WHERE amount > 1000")
```

`mirror_subscription` mirrors only the rows and columns a `SELECT` over one
delta-fed view keeps, under an *alias* in the schema `_local`; the server
sends nothing else. The `SELECT` takes no aggregate, `DISTINCT`, `ORDER BY` or
`LIMIT`. If it leaves out the view's key, the key is kept hidden, so rows that
differ only in the key stay apart. The copy has the view's indexes on the
columns it keeps.

No server holds `_local`, so an alias is read only from its copy, and it takes
no writes. `order_feed` itself is still read from the server, and several
aliases may read one view.

## Stopping

`forget_view(view_id)` stops mirroring a view and deletes its copy.
`close_mirror()` saves the copies and closes the directory but keeps the
connection, and `mirror_at` may open a directory again afterwards. It is also
the only recovery from `GnitzMirrorPoisonedError`, raised once a failure may
have left the mirror half-written. `mirrored_ids()` lists the views this
client mirrors, and `cursor(view_id)` how far one has followed its feed.
