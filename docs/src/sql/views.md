# Views

```sql
CREATE TABLE customers (id BIGINT PRIMARY KEY, name TEXT NOT NULL, region TEXT);
CREATE TABLE orders (id BIGINT PRIMARY KEY, customer BIGINT NOT NULL, amount BIGINT);
CREATE VIEW big_orders AS SELECT id, customer, amount FROM orders WHERE amount > 100;
```

A view is materialized when it is created and kept up to date by every write
to what it reads; see [Tables, views and streams](../concepts/relations.md#views),
and [What a view costs](../concepts/cost.md) for what each construct below costs.
A view may read tables, streams, other views and the [catalog](catalog.md).

```sql
CREATE OR REPLACE VIEW big_orders AS SELECT id, customer, amount FROM orders WHERE amount > 500;
ALTER VIEW big_orders AS SELECT id, amount FROM orders WHERE amount > 500;
DROP VIEW big_orders;
```

`CREATE OR REPLACE VIEW` and `ALTER VIEW` replace the definition and compute
the view again; both are refused while other views read the view. `ANALYZE`
plans views again against what their sources hold, which can change the order
of their joins ([Join order](../concepts/cost.md#join-order)).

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

A window's `ORDER BY` may be on columns of any type, and honours `NULLS
FIRST` and `NULLS LAST`. A window with an `ORDER BY` costs, per change, a pass
over the changed row's partition, except under a `QUALIFY` that bounds a `ROW_NUMBER` used nowhere
else, as in `largest_per_customer` above; see
[What a view costs](../concepts/cost.md#per-construct).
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
| `delta = '<size>'` | Keep the view's recent changes, up to the size in memory on each [worker](../ops/deployment.md#workers), as a [delta feed](../concepts/feeds.md). |
| `capacity = '<size>'` | Keep full rows up to the size on disk on each worker and recompute the rest when read; see [Bounding a view's disk](../concepts/cost.md#bounding-a-views-disk). It cannot be combined with `delta`. |
| `compress = true` | The view's text and byte values are compressed on disk, where that saves space. |

Sizes are written `'512 KB'`, `'32 MB'`, `'1 GB'`; a kilobyte is 1024 bytes.
