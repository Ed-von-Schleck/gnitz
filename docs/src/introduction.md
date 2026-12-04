# Introduction

gnitz is a SQL database whose views are all **materialized and incrementally
maintained**. A view is computed when it is created, and from then on every
write to a table it reads updates it by applying only what the write changed:
the cost of a write follows how much it changes, not how much data the view
covers. Reading a view reads its stored rows, up to date with every acknowledged
write.

The other side of that trade is that a plain `SELECT` — a query outside a
view — is deliberately limited. It reads one table or view, with a filter,
grouping, ordering and a limit. Anything that would derive a new relation — a
join, a window function, an `IN` or `EXISTS` subquery — goes into a view, where
the engine keeps it up to date instead of recomputing it on every read.

gnitz implements [DBSP](https://www.vldb.org/pvldb/vol16/p1601-budiu.pdf), a
model of incremental computation in which every relation is a multiset: each
row carries an integer *weight*, the number of copies of it, and every write is
a change to those weights — an insert adds `+1`, a delete `-1`, and an update
both, `-1` for the old row and `+1` for the new. You rarely see the weights
directly; they show up when you follow a view's changes as a
[delta feed](concepts/feeds.md). A delta feed also keeps a
[mirror](clients/mirrors.md) current: a copy of a view inside a client's
process, which answers reads of it without asking the server.

## When to use gnitz

gnitz suits an application that asks the same questions of its data again
and again: totals per customer, a leaderboard, a read model joining several
tables, a check for anything over its limit. It runs on one Linux host and
keeps view state on disk.

It fits poorly when:

- **Each question is new.** [PostgreSQL](https://www.postgresql.org/docs/)
  answers any query, and [DuckDB](https://duckdb.org/docs/) queries files
  directly.
- **Your data is in PostgreSQL already.** `REFRESH MATERIALIZED VIEW` is
  enough for a view that may lag, and
  [pg_ivm](https://github.com/sraoss/pg_ivm) maintains some views
  incrementally.
- **You need synchronous replication or automatic failover.** A primary
  acknowledges a write without waiting for its [followers](ops/replication.md),
  so a write it had not yet sent is lost with it, and nothing promotes a
  follower by itself.
- **You need roles or permissions.** Any client that connects may run any
  statement ([Security](ops/security.md)).
- **You depend on the PostgreSQL ecosystem.** gnitz has its own wire protocol
  and its own clients (the shell, Python and Rust), and a client must be of
  the server's release.
- **The database must run inside the application.** Use SQLite or DuckDB. A
  [mirror](clients/mirrors.md) runs in the application's process, but it
  copies a view from a server.
- **Your data lives in other systems and should stay there.**
  [Materialize](https://materialize.com/docs/) and
  [Feldera](https://docs.feldera.com/) also maintain SQL views incrementally,
  and read changes from other databases and from Kafka. gnitz has no
  connectors.
- **You cannot afford to lose data.** gnitz is pre-alpha, and moving to a
  release with a new storage format takes a
  [dump and restore](ops/backup.md#upgrading).

## Where to go next

- [Getting started](getting-started.md) installs gnitz and creates a first view.
- [Tables, views and streams](concepts/relations.md) explains what gnitz keeps
  and what it computes.
- [What a view costs](concepts/cost.md) explains what each kind of view
  costs to maintain.
- [Limitations and differences from PostgreSQL](sql/limitations.md) lists
  where gnitz departs from PostgreSQL and what its planner refuses today.
- [Deployment](ops/deployment.md) runs the server as a service or a container.
