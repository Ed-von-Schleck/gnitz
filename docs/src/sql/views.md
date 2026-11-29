# Views

```sql
CREATE TABLE customers (id BIGINT PRIMARY KEY, name TEXT NOT NULL, region TEXT);
CREATE TABLE orders (id BIGINT PRIMARY KEY, customer BIGINT NOT NULL, amount BIGINT);
CREATE VIEW big_orders AS SELECT id, customer, amount FROM orders WHERE amount > 100;
```

A view is materialized when it is created and kept up to date by every write
to what it reads; see [Tables, views and streams](../concepts/relations.md#views).
A view may read tables, streams, other views and the `_system` catalog.

```sql
CREATE OR REPLACE VIEW big_orders AS SELECT id, customer, amount FROM orders WHERE amount > 500;
ALTER VIEW big_orders AS SELECT id, amount FROM orders WHERE amount > 500;
DROP VIEW big_orders;
```

`CREATE OR REPLACE VIEW` and `ALTER VIEW` replace the definition and compute
the view again; both are refused while other views read the view.

## What a view body can contain

**Filters and projections** — `WHERE`, expressions, `CASE`, casts and the
[functions](functions.md). An expression with no value for a row, such as a
division by zero, is `NULL` in a view; a plain `SELECT` raises an error
instead ([Operators](functions.md#operators)).

**Joins** — `INNER`, `LEFT`, `RIGHT` and `FULL` joins on equality; `INNER` and
`LEFT` joins whose only condition is a range comparison (`<`, `<=`, `>`, `>=`);
`INNER` cross joins; and self-joins:

```sql
CREATE VIEW order_names AS
    SELECT o.id, c.name, o.amount
    FROM orders o JOIN customers c ON o.customer = c.id;
CREATE VIEW customers_and_orders AS
    SELECT c.name, o.id FROM customers c LEFT JOIN orders o ON o.customer = c.id;
```

**Aggregation** — `GROUP BY` and `HAVING` with `COUNT`, `SUM`, `MIN`, `MAX`
and `AVG`, each also as `DISTINCT`:

```sql
CREATE VIEW per_customer AS
    SELECT customer, COUNT(*) AS n, SUM(amount) AS total, MAX(amount) AS largest
    FROM orders GROUP BY customer HAVING COUNT(*) > 1;
CREATE VIEW amounts AS
    SELECT customer, COUNT(DISTINCT amount) AS distinct_amounts, SUM(amount) AS total
    FROM orders GROUP BY customer;
```

**Set operations** — `UNION`, `INTERSECT` and `EXCEPT`, each with or without
`ALL`, and `SELECT DISTINCT`:

```sql
CREATE VIEW idle_customers AS
    SELECT id FROM customers EXCEPT SELECT customer FROM orders;
```

**Subqueries** — `IN`, `NOT IN`, `EXISTS`, `NOT EXISTS`, `ANY`/`ALL`
comparisons, derived tables and `WITH` (not recursive). A scalar subquery is
accepted when it is one aggregate, over the whole relation or over the rows
correlated with the outer row:

```sql
CREATE VIEW customers_without_orders AS
    SELECT id, name FROM customers c
    WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.customer = c.id);
CREATE VIEW customer_totals AS
    SELECT id, name, (SELECT SUM(amount) FROM orders o WHERE o.customer = c.id) AS total
    FROM customers c;
```

**Top-N** — `ORDER BY … LIMIT n [OFFSET m]` keeps the first `n` rows in that
order. A view's rows have no order, so `ORDER BY` without `LIMIT` is refused;
order when you read instead. `LIMIT` needs an `ORDER BY`.

```sql
CREATE VIEW top_orders AS SELECT id, amount FROM orders ORDER BY amount DESC LIMIT 10;
```

**Window functions** — `ROW_NUMBER`, `RANK` and `DENSE_RANK`, and `COUNT`,
`SUM`, `MIN`, `MAX` and `AVG` over a window, with `PARTITION BY`, `ORDER BY`,
named `WINDOW`s and `QUALIFY`:

```sql
CREATE VIEW largest_per_customer AS
    SELECT id, customer, amount FROM orders
    QUALIFY ROW_NUMBER() OVER (PARTITION BY customer ORDER BY amount DESC) = 1;
CREATE VIEW running_total AS
    SELECT id, customer, SUM(amount) OVER (PARTITION BY customer ORDER BY id) AS so_far
    FROM orders;
```

A window with an `ORDER BY` costs, per change, a pass over the changed row's
partition — the rows before it are read and those after it are emitted again —
so keep partitions small where rows change often. The exception is a `QUALIFY`
that bounds a `ROW_NUMBER` used nowhere else, as in `largest_per_customer`
above: that view keeps only the top rows of each partition and needs no such
pass.
An aggregate over a window with no `ORDER BY` needs its `PARTITION BY` columns
to be `NOT NULL`. `ROW_NUMBER` breaks ties by its input's unique
[row key](../concepts/keys.md#rows-that-repeat), so its input needs
one, as a table, a grouping or a `DISTINCT` has: it is refused over a stream,
a join or a `UNION ALL`, and over a view that passes their rows through
ungrouped. A window takes no frame clause (`ROWS BETWEEN …`).

**The current time** — `NOW()` (or `CURRENT_TIMESTAMP`) is allowed in a view's
`WHERE`, in one `AND`-ed condition that compares it with an expression over
the columns of one relation. A time range bounded at both ends is therefore
two views, the outer one reading the inner. Such a view changes as time
passes: rows enter and leave it as the clock crosses their bound, and the
server advances the clock once a second while any view reads it. With no
`INTERVAL` type, a duration is written in microseconds:

```sql
CREATE TABLE sessions (id BIGINT PRIMARY KEY, last_seen TIMESTAMP NOT NULL);
CREATE VIEW active_sessions AS
    SELECT id FROM sessions WHERE last_seen > NOW() - 900000000;  -- 15 minutes
```

What is refused is listed under [Limitations](limitations.md).

## Options

`CREATE VIEW name WITH (…) AS …` takes:

| Option | Effect |
|---|---|
| `delta = '<size>'` | Keep the view's recent changes, up to the size in memory on each [worker](../ops/deployment.md), as a [delta feed](#delta-feeds). |
| `capacity = '<size>'` | Keep full rows up to the size on disk on each worker and recompute the rest when read; see [Capacity](#capacity). It cannot be combined with `delta`. |
| `compress = true` | The view's text and byte values are compressed on disk, where that saves space. |

Sizes are written `'512 KB'`, `'32 MB'`, `'1 GB'`; a kilobyte is 1024 bytes.

### Delta feeds

A view with `delta` keeps its recent changes so a client can follow them
instead of re-reading the view: each change arrives as rows with weights,
positive for copies of a row added and negative for copies removed — `+1` and
`-1` where the view holds each row once. The rows of one change come in no
fixed order, so a copy built from a feed has to sum the weights of each row
(see [Rows that repeat](../concepts/keys.md#rows-that-repeat)). The shell's
[`\watch`](../clients/shell.md#watching-a-view) prints the changes, and the
Python client [reads them](../clients/python.md#following-a-view) or keeps a
[mirror](../clients/mirrors.md) of the view: a copy that answers reads inside
the application's process.

```sql
CREATE VIEW order_feed WITH (delta = '32 MB') AS SELECT id, customer, amount FROM orders;
```

The feed keeps changes up to its size, and only until the server restarts. A
client that falls further behind is told so, and must read the whole view
again; a mirror does that by itself.

### Capacity

A view stores a full copy of each of its rows. With `capacity`, once a
worker's share of the view takes more than that size on disk, the server
rewrites ranges of the view's keys, the range whose last write is oldest
first, until the view fits again. In a rewritten range, all the rows under
one key become a single key-only row: the key and the number of rows it
stands for, with no column values. A read that reaches a key-only row
recomputes that key's rows from the view's sources, so reads return the same
rows as without the option, at a higher cost.

```sql
CREATE VIEW customer_orders WITH (capacity = '64 MB') AS
    SELECT c.id, c.name, c.region, o.id AS order_id, o.amount
    FROM customers c JOIN orders o ON o.customer = c.id;
```

The body must be a filter and projection over one table or view, or an inner
equality join of two relations, `IN` and `EXISTS` included. Aggregates,
`DISTINCT`, set operations, outer, range and cross joins, top-N, window
functions and self-joins are refused, and so is a filter over a stream, which
keeps no rows to recompute from; a join with a stream is accepted. No view can
read a bounded view, and it cannot be indexed.

A read by key recomputes the rows at that key only; a full scan, an aggregate,
or a filter on a column other than the key recomputes every key-only row it
covers. Recomputed rows are not stored again, and reads have no say in which
ranges are rewritten. The option suits a
view whose key grows over time, such as a `SERIAL` id, and whose recent rows
are the ones read.

The bound covers the view's own rows on each worker, so the server as a whole
holds up to the capacity times the number of workers; what a join keeps of its
inputs is not bounded. A key-only row still takes its key plus 8 bytes for
the count, so a view with many keys cannot shrink below that.

Use `capacity` on a view that is large on disk and read mostly by key, such as
a join that copies wide columns from both sides. It saves little on a view
whose rows are not much wider than their key, and a view read in full often
pays for every key-only row on each read. `gnitz-server --disk-usage` shows,
per store, how many files hold key-only rows.
