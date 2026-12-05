# Storage and recovery

## Stores

Each worker keeps each relation in a store. A store is an LSM tree of sorted
runs. New runs are kept in memory, and once they pass a size limit they are
written to shard files on disk, which compaction later merges. A run is stored
by column: keys, weights, a null bitmap, one region for each other column, and
a heap for strings. Runs are sorted by key and then by the other columns
([Consolidation](zsets.md#consolidation)), so a read can merge them as it goes
and add up the weights of equal rows. A view has a store for its own rows, plus
one for each [trace](incremental.md#traces) of its circuit that does not read
another store.

### Bounded views

A view created with [`capacity`](../concepts/cost.md#bounding-a-views-disk) is
maintained like any other view, and its results do not depend on how much of it
is kept in full. Once the view's store passes its capacity, a sweep rewrites
parts of it as key-only rows. A key-only row holds a key and the summed weight
of all rows under that key. A read that finds a key-only row recomputes that
key's rows from the view's traces or its sources' stores, which are always
complete. Reads check whether a store holds key-only rows. Whether the view
has a capacity does not matter to them.

Bounded views are the one exception to identifying a row by
[its key and its other columns](zsets.md#identity). A cursor over a store that
holds key-only rows folds all rows of a key into the key-only row, whatever
their other columns, because that row already carries the key's summed weight.
All other cursors, and every compaction that writes full rows, identify rows by
key and columns. A compaction that writes key-only rows merges by key and
produces one row per key.

A key-only row's weight is correct for two reasons. Every merge that can see
key-only rows merges an initial stretch of the store's history in time order,
ending where an ingest ends. And tables never hold negative weights. A merge of
such a store must therefore never combine runs out of time order.

## Durability

A write that a restart must recover is acknowledged only after it has been
synced to disk. Nothing else is synced. Workers see an entry in the
[SAL](architecture.md#processes) as soon as it is published, so the sync is
needed only for crash recovery. Durable operations are atomic: recovery applies
each one completely or not at all, so a crash never leaves part of a DDL
statement or part of a write behind.

Anything a restart does not replay needs no sync. This covers view updates,
reads, the internal commands that compute a view or check a constraint, writes
to streams, and each update of `_system.clock` and `_system.storage`. `SERIAL`
id reservations are also acknowledged without a sync, so after a crash the
server may hand out ids again that no committed row used. A client therefore
discards its reserved ids when it reconnects.

Stores become durable only at a checkpoint. Between checkpoints, the synced log
is the only durable record of what was written. A checkpoint first writes the
tables and the catalog. It then applies all pending view updates and writes
the traces and rows of every view that can resume from a checkpoint.

## Recovery

At boot, a view resumes from its checkpoint if the checkpoint is valid, and is
rebuilt from its sources otherwise. Resuming is incremental: only the part of
the log written after the checkpoint goes through the view's circuit. A view's
checkpoint is valid only if the checkpoints of all views it reads are valid.
A crash at any point leads to a rebuild, never to resuming from stale state.

Some views are rebuilt at every boot because what they read is not recovered:

- A view that reads a stream goes back to what it would hold if the stream had
  never received a row. A `stream ⋈ table` view is empty again, a
  `table LEFT JOIN stream` view holds every row of the table filled with
  `NULL`s, and `SELECT id FROM t EXCEPT SELECT id FROM s` holds every id of `t`.
- A view that reads the catalog. The catalog's log is applied before any view
  exists, so a checkpoint cannot hold such a view.
- A view that reads `_system.clock` or `_system.storage`. Only the server
  writes these, and a restart does not replay their updates.

When a server boots with a different number of workers, it first moves each
table's rows onto the new set of workers, before any worker opens a store. The
old stores are removed only after the new ones are durable, so a crash at any
point leaves one complete set. All views are then rebuilt.

## Replication

The log commits in units called zones. A follower applies its primary's
committed zones in log order. Each becomes a zone in the follower's own log
that records its position in the primary's log. The follower maintains all
views itself. A primary sends a zone only once it is durable.

A position only means something within the history it belongs to. A new
history starts with each data directory's retained log, and backups do not copy
it. A follower knows which zone of its history it applied last. Any server with
the same history, such as another follower or the old primary, can therefore
follow a server promoted from it, starting where the two logs last agree.

Only a boot drops the zones after that point, and only while no store contains
them yet. A running server never rolls back. A server whose log drops a zone it
has already served starts a new history. A data directory never drops writes it
accepted as a primary: if it cannot roll them back, it refuses to start with
`--follow`.
