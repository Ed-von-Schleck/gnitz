# The catalog

The schema `_system` holds the catalog, the definitions of everything in the
database, as ordinary relations:

| Relation | Holds |
|---|---|
| `schemas` | The schemas |
| `tables` | The tables and streams |
| `views` | The views |
| `columns` | The columns of every table and view |
| `indices` | The indexes |
| `circuits` | Each view's compiled form |
| `sequences` | The counters behind ids and `SERIAL` columns |
| `clock` | The one row that [`NOW()`](views.md#what-a-view-body-can-contain) reads |
| `storage` | What each worker stores of each relation |

A `SELECT` reads them like any table, and a view may read any of them but
`sequences`. Only DDL changes the catalog proper, and a view reading it
reflects a DDL statement by the time the statement is acknowledged; the server
alone writes `clock` and `storage`. `_system` itself is
schema 1, so this lists the user's tables:

```sql
SELECT name, stream FROM _system.tables WHERE schema_id > 1;
```

A view reading `_system` is rebuilt from it whenever the server starts.

## Storage

`_system.storage` has one row per worker and relation:

| Column | Holds |
|---|---|
| `worker`, `relation_id` | The key: a worker, and a relation's id as `_system.tables` or `_system.views` gives it |
| `entries` | Rows held across the relation's stores on that worker: its rows, its indexes and a view's operator state. Rows not yet merged away count, so it can exceed the relation's row count |
| `ram_bytes` | Bytes of those rows held in memory |
| `shard_bytes` | Bytes of those rows held in files |
| `feed_bytes` | Bytes a view's [delta feed](../concepts/feeds.md) retains on that worker |

A scan of `storage` reads the stores as they are when it runs:

```sql
SELECT relation_id, SUM(entries) AS entries, SUM(shard_bytes) AS shard_bytes
FROM _system.storage GROUP BY relation_id;
```

A view over `storage` is brought up to date every second while it exists, and
so can feed an alert or a [delta feed](../concepts/feeds.md) of its own. The table leaves
out itself and every view reading it. A view's operator state counts once the
worker has run it since it started.
