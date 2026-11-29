# When to use gnitz

## What gnitz is good at

gnitz is built for **questions asked again and again about data that keeps
changing**: totals per customer, dashboards, leaderboards, a read model that
joins several tables, a check for anything over its limit. Each such question
is a view. A write updates every view it reaches by what it changed, so for
most views a one-row write costs about the same however much data the view
covers, and a read reads the stored answer. [What a view costs](concepts/cost.md)
lists the constructs that read more.

- **The data and the views over it live in one database.** Tables are durable
  once a write is acknowledged, with primary keys, `UNIQUE`, `ON CONFLICT` and
  [transactions](sql/writes.md#transactions). The views that read them are
  kept in the same server, current with every write.
- **A view is ordinary DDL.** `CREATE VIEW` on a running server computes the
  view from what its tables already hold and maintains it from then on. Views
  can read other views.
- **A read on the server is always current.** It sees every acknowledged
  write; there is nothing to refresh and nothing to schedule.
- **Applications can follow a view's changes.** A
  [delta feed](concepts/feeds.md) delivers only what changed, a subscription
  narrows it to the rows and columns a client wants, and a
  [mirror](clients/mirrors.md) keeps a copy of a view inside the application's
  process, which goes on answering reads while the server is unreachable.
- **Raw input need not be kept.** A [stream](concepts/relations.md#streams)
  feeds its views and keeps no rows of its own.
- **State may outgrow memory.** Views keep their state on disk, and
  [`capacity`](concepts/cost.md#bounding-a-views-disk) bounds a large view
  read mostly by key.
- **SQL behaves as in PostgreSQL**, except where
  [Limitations](sql/limitations.md) lists a difference.
- **There is one server to run.** It is one process tree on one Linux host, run as a
  systemd service or a container ([Deployment](ops/deployment.md)).

gnitz fits best behind an application or service whose questions are known in
advance and asked often, served from one host. It fits less well where every
question is new: a plain `SELECT` reads one table or view, and anything more
goes into a view, which pays off only when it is read more than once. It does
not suit a deployment that needs more than one host, replication or failover.
And gnitz is pre-alpha: it is not yet a system to trust with data you cannot
afford to lose.

## When to use something else

What this section says about other projects is our reading of their
documentation as of November 2026. It may be wrong or out of date: check
their own documentation before you decide.

### PostgreSQL

Use [PostgreSQL](https://www.postgresql.org/docs/) when:

- **Any query has to run at any time.** gnitz's plain `SELECT` reads one
  relation by design; a join or a subquery has to be a view first.
- **You depend on its ecosystem.** The PostgreSQL wire protocol, its drivers,
  ORMs and BI tools, and clients that keep working across server versions.
  gnitz speaks its own protocol, through its shell and its Python client, and a
  client has to be of the same release as the server.
- **You need roles and permissions, or replication and failover.** A gnitz
  client that connects may run any statement, and a server is the only copy
  of its data apart from its backups.
- **You need SQL that gnitz does not have**; see
  [Limitations](sql/limitations.md).
- **Your views may lag behind their tables.** `REFRESH MATERIALIZED VIEW`
  recomputes a view in full, which is enough when it runs now and then, and
  the [pg_ivm](https://github.com/sraoss/pg_ivm) extension maintains some
  views incrementally inside PostgreSQL.

### An embedded database: SQLite or DuckDB

Use [SQLite](https://sqlite.org/docs.html) or
[DuckDB](https://duckdb.org/docs/) when the database has to live inside the
application, with no server to run, or when the data is small enough that
computing a query on every read is already cheap. The gnitz server needs
Linux 6.7 or later with io_uring allowed, and a [mirror](clients/mirrors.md)
is a copy of a server's view, not a database of its own. Beyond that:

- **SQLite** is the application's own store as a single file, on phones,
  desktops, embedded devices and in the browser, with a file format that has
  stayed readable for decades.
- **DuckDB** is for analysis: exploring data where each question is new,
  querying Parquet, CSV or JSON files and data lakes where they lie, and
  transformations run in batches. A gnitz
  [dump](ops/backup.md#dumps) writes each table's rows as Parquet, which
  DuckDB reads directly.

### An incremental engine beside your databases: Materialize or Feldera

[Materialize](https://materialize.com/docs/) and
[Feldera](https://docs.feldera.com/) also maintain SQL views incrementally;
Feldera's founders are among the authors of DBSP, the model gnitz implements.
Use one of them when:

- **Your data lives in other systems and should stay there.** Both read
  changes from databases and message queues such as Kafka, and write their
  results on to other systems. gnitz has no connectors: it is itself the
  database the application writes to.
- **You need recursive queries**, which gnitz does not support.
- **You need more than one host, or failover.**

How the two differ:

- **Materialize** speaks the PostgreSQL wire protocol and answers any
  `SELECT`. It reads changes from PostgreSQL, MySQL and SQL Server as well as
  Kafka, keeps replicas of its compute for availability, and is also offered as
  a managed service.
- **Feldera** describes itself as an engine that works alongside a database or
  lakehouse rather than as a database. It suits pipelines between Kafka,
  change-data-capture, Delta Lake, Iceberg and S3, such as a batch job made
  incremental, and offers `LATENESS` to drop old time-series state, functions
  written in Rust, and `ARRAY`, `MAP` and `VARIANT` types. Its multi-host and
  fault-tolerant pipelines are part of its Enterprise edition.
