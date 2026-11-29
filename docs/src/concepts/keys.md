# Keys and identity

## Every table has a primary key

A table must declare a primary key, of one to four columns:

```sql
CREATE TABLE readings (sensor INT, at TIMESTAMP, value DOUBLE, PRIMARY KEY (sensor, at));
```

```sql,refused
CREATE TABLE notes (body TEXT);
```

```text
primary key must name at least one column
```

Keys are unique: inserting a row whose key exists is an error unless
`ON CONFLICT` resolves it, a push replaces the row with that key, and `UPDATE`
cannot change a key (see [Writing data](../sql/writes.md)).

A `WHERE` naming the whole key reads that one row, and one on a leading part of
the key reads a range. Other conditions scan the table, unless an
[index](../sql/tables.md#indexes) covers them; see
[Reading data](../sql/reads.md#how-a-read-finds-its-rows).

A server spreads each table's rows over several *worker* processes (see
[Deployment](../ops/deployment.md#workers)) by key, unless the table's
[options](../sql/tables.md#options) say otherwise.

## Which columns can be keys

A key column is never nullable, and must be of a type the
[Data types](../sql/types.md) table marks as a key type: the integer types,
`DATE`, `TIMESTAMP`, `DECIMAL`, `BOOLEAN` and `UUID`. Text, bytes and floats
cannot be keys:

```sql,refused
CREATE TABLE users (email TEXT PRIMARY KEY, name TEXT);
```

```text
primary key column 'email' has type TEXT; only a type stored as an integer can be a key column
```

Where data has a natural text key, give the table a surrogate key — a `SERIAL`
column, or a `UUID` computed by the client — and keep the text as an ordinary
column. gnitz then cannot enforce that the text is unique: `UNIQUE` and
indexed columns take the same types as keys, though they may be nullable.

The columns a query groups by or makes distinct, and those a view joins on or
partitions a window by, may be text, but not floating point:

```sql
CREATE TABLE people (id BIGINT PRIMARY KEY, name TEXT, score DOUBLE);
CREATE VIEW per_name AS SELECT name, COUNT(*) AS n FROM people GROUP BY name;
```

```sql,refused
CREATE VIEW per_score AS SELECT score, COUNT(*) AS n FROM people GROUP BY score;
```

```text
GROUP BY: float column 'score' cannot be a key (IEEE-754 -0.0/+0.0 and NaN break key equality)
```

## A view's key

A view has a primary key too, which gnitz derives from its definition. A view
that passes a table's rows through keeps the table's key, hidden if the view
does not select it. A grouped view is keyed by its group column if it groups by
a single `NOT NULL` column of a key type or by its source's primary key;
otherwise it gets a hidden key computed from the group's values. In the shell,
`\d+` lists a view's key columns, hidden ones included.

A read of a view finds its rows through the key as a read of a table does:

```sql
CREATE TABLE orders (id BIGINT PRIMARY KEY, customer BIGINT NOT NULL, region BIGINT, amount BIGINT);
CREATE VIEW per_customer AS SELECT customer, SUM(amount) AS total FROM orders GROUP BY customer;
CREATE VIEW per_region AS SELECT region, SUM(amount) AS total FROM orders GROUP BY region;
EXPLAIN SELECT * FROM per_customer WHERE customer = 7;
```

```text
read view per_customer (drains pending ticks when stale)
access: pk point lookup
predicate: none
projection: 2 columns (unprojected)
order/limit: none
```

`per_region` groups by a nullable column, so its key is hidden and
`WHERE region = 3` scans the view. An index on `region` serves that read:

```sql
CREATE INDEX per_region_by_region ON per_region (region);
```

## Rows that repeat

A table holds each key once. A view, like any SQL query, can hold the same
row more than once: a `UNION ALL` of a table with itself holds each row twice.
gnitz stores such a row once, with the number of its copies as its *weight*.
The shell prints the row once per copy, and the Python client returns it once
with its weight in `row._weight`.

Rows that differ in any column, hidden ones included, are different rows. In
`SELECT customer, amount FROM orders`, two orders with the same customer and
amount differ in their hidden `id`, so the view holds two rows of weight 1,
just as PostgreSQL returns two rows.

The same rule shapes a view's [delta feed](../sql/views.md#delta-feeds). An
`UPDATE` arrives there as two rows under one key: the old row at weight `-1`
and the new one at `+1`, in either order. After
`UPDATE orders SET amount = 100 WHERE id = 1` on an order of amount 150, a feed
of `SELECT id, amount FROM orders` may deliver `(1, 100)` at `+1` before
`(1, 150)` at `-1`. A client that stores the row for key `1` on `+1` and then
deletes key `1` on `-1` loses the order; a copy built from a feed has to sum
the weights of each row.
