# What a view costs

A view is paid for when its sources are written. Each write is turned into
the change it makes to the view, and only that change is computed and stored;
a read of the view reads its stored rows. A view's cost therefore follows how
much a write changes, not how much data the view covers. In exchange, the
engine keeps state for each view on disk: its own rows, and what a join or an
aggregate needs of its inputs.

## Per construct

What one changed input row costs, and what the view keeps:

| Construct | Cost of a changed row | State kept |
|---|---|---|
| Filter, projection, `CASE`, functions | That row | The view's rows |
| Join on equality or a range | The rows it matches on the other side | Each input, by the join key |
| Cross join | Every row of the other side | Each input |
| `COUNT`, `SUM`, `AVG`, `BOOL_AND`, `BOOL_OR` | Adding the change to its group's value | One row per group |
| `MIN`, `MAX` | A comparison with the group's value, and a lookup of the next one when the current one is deleted | An index of each group's values |
| `COUNT(DISTINCT x)`, `SUM(DISTINCT x)`, `AVG(DISTINCT x)` | A lookup of the count of that row's group and `x`, then, where it rises from or falls to zero, adding the change to the group's value | Each group's distinct values of each argument, and one row per group |
| `DISTINCT`, `UNION`, `INTERSECT`, `EXCEPT` | A lookup of that row's count | The rows' counts |
| Window with `ORDER BY` | Reading its partition before it, and emitting every row after it again | Each partition, in order |
| Window without `ORDER BY` | Emitting every row of its partition again when the partition's value changes | Each partition |
| `NOW()` in `WHERE` | That row; each step of the clock costs the rows that cross the bound | The input's rows |

A table joined on its primary key, or on a leading part of it, is read where it
is stored and not copied.

Where rows change often, keep window partitions small. A `QUALIFY` that bounds
a `ROW_NUMBER` used nowhere else is cheaper: it keeps only the top rows of
each partition, and a change reads no partition.

A view over another view costs the change to each of them. Splitting a query
into two views adds the inner view's state, and nothing is recomputed.

## Join order

A view joining three or more relations is kept as a chain of joins, two at a
time, and each join in the chain keeps the rows its inputs have joined so far.
So the order the relations are joined in decides how much a view keeps, and
the planner picks it: inner joins are ordered by their filters and keys, and
where those do not tell two orders apart, the order the query names them in
stands.

When a view is created its sources usually hold no rows yet, so the order is
chosen from the shape of the query alone: a relation filtered by a constant, or
one whose key another relation references, is joined first. `ANALYZE` plans
views again against what their sources hold now. It counts, for each relation a
view joins, its rows, and the rows the view's comparisons of its columns with
constants keep. For each pair of relations a view equates columns of, it also
reads how many of the rows each one's constant comparisons keep hold each value
of the equated columns, which gives the rows the pair's join holds: a filter
keeping few users who make most of the events keeps most of the events. It
orders each view's joins by those rows:

```sql
CREATE TABLE users (id BIGINT PRIMARY KEY, plan BIGINT NOT NULL);
CREATE TABLE items (id BIGINT PRIMARY KEY, category BIGINT NOT NULL);
CREATE TABLE events (id BIGINT PRIMARY KEY, user_id BIGINT NOT NULL, item_id BIGINT NOT NULL);
CREATE VIEW niche_events AS
    SELECT e.id FROM events e, users u, items i
    WHERE e.user_id = u.id AND e.item_id = i.id AND u.plan = 0 AND i.category = 7;
-- once the tables hold their rows:
ANALYZE;
```

`ANALYZE` plans every view joining relations again; `ANALYZE <relation>` the
views that read that relation. A view whose order comes out different is
rebuilt from its sources, as `CREATE OR REPLACE VIEW` with its own definition
would rebuild it, and one whose order stands is left untouched. A view that
another view reads, or that has an index, keeps the order it has, since
replacing it is refused. What `ANALYZE` reads informs only that planning and is
not kept: a view created or replaced later is planned from its query's shape
again. `ANALYZE` is refused
inside a transaction, and reads each relation it measures once per distinct
side of a join it measures, and once each for its rows and the rows its
constant comparisons keep where no such read counted them.

## Workers

A server spreads each table's rows over its
[workers](../ops/deployment.md#workers) by key. A join or a grouping sends each
changed row to the worker that owns its join or group key, except where one
side of an inner join is estimated far smaller than the other and the larger
is a table joined on a leading part of its key: then each worker keeps the
whole smaller side, the larger side's rows stay where its table holds them,
and its table is the copy the join reads. How far smaller is a function of the
worker count, so a restart at another count, which rebuilds every view, plans
each join again. A table with
`replicated = true` is copied to every worker, so a join against it sends no
rows, but every write to it is made on every worker; use it for small tables
that many views join against. `CLUSTER BY` distributes a table by a leading
part of its key, so a read that fixes that part asks one worker. Both are
[table options](../sql/tables.md#options).

## Bounding a view's disk

A view stores a full copy of each of its rows. With `capacity`, once a
worker's share of the view takes more than that size on disk, the server
rewrites ranges of the view's keys, the range whose last write is oldest
first, until the view fits again. In a rewritten range, all the rows under
one key become a single key-only row: the key and the number of rows it
stands for, with no column values. A read that reaches a key-only row
recomputes that key's rows from the view's sources, so reads return the same
rows as without the option, at a higher cost.

```sql
CREATE TABLE customers (id BIGINT PRIMARY KEY, name TEXT NOT NULL, region TEXT);
CREATE TABLE orders (id BIGINT PRIMARY KEY, customer BIGINT NOT NULL, amount BIGINT);
CREATE VIEW customer_orders WITH (capacity = '64 MB') AS
    SELECT c.id, c.name, c.region, o.id AS order_id, o.amount
    FROM customers c JOIN orders o ON o.customer = c.id;
```

The body must be a filter and projection over one table or view, or an inner
equality join of two relations, `IN` and `EXISTS` included. Aggregates,
`DISTINCT`, set operations, outer, range and cross joins, top-N, window
functions and self-joins are refused, and so is a filter over a stream, which
keeps no rows to recompute from; a join with a stream is accepted. No view can
read a bounded view, it cannot be indexed, and `capacity` cannot be combined
with `delta`.

A read by key recomputes the rows at that key only; a full scan, an aggregate,
or a filter on a column other than the key recomputes every key-only row it
covers. Recomputed rows are not stored again, and reads have no say in which
ranges are rewritten. The option suits a view whose key grows over time, such
as a `SERIAL` id, and whose recent rows are the ones read.

The bound covers the view's own rows on each worker, so the server as a whole
holds up to the capacity times the number of workers; what a join keeps of its
inputs is not bounded. A key-only row still takes its key plus 8 bytes for
the count, so a view with many keys cannot shrink below that.

Use `capacity` on a view that is large on disk and read mostly by key, such as
a join that copies wide columns from both sides. It saves little on a view
whose rows are not much wider than their key, and a view read in full often
pays for every key-only row on each read. `gnitz-server --disk-usage` shows,
per store, how many files hold key-only rows.
