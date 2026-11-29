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

gnitz is **pre-alpha**. The server runs on one Linux host and stores its data
on local disk; the shell also runs on macOS. A client and the server it
connects to must be of the same release.

## Where to go next

- [When to use gnitz](when-to-use.md) says what gnitz is built for, and
  when another project serves better.
- [Getting started](getting-started.md) installs gnitz and creates a first view.
- [Tables, views and streams](concepts/relations.md) explains what gnitz keeps
  and what it computes.
- [What a view costs](concepts/cost.md) explains what each kind of view
  costs to maintain.
- [Limitations and differences from PostgreSQL](sql/limitations.md) lists
  where gnitz departs from PostgreSQL and what its planner refuses today.
- [Deployment](ops/deployment.md) runs the server as a service or a container.
