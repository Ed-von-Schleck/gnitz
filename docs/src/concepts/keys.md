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

A server spreads the rows of each table over several *worker* processes (see
[Deployment](../ops/deployment.md#workers)). The primary key decides how rows
are sorted on disk and, unless the table's
[options](../sql/tables.md#options) say otherwise, which worker holds each
row; a read that names the whole key finds its row directly.

## Key columns are integers

A key column must be of a type stored as an integer: the integer types, `DATE`,
`TIMESTAMP`, `DECIMAL`, `BOOLEAN` and `UUID` (see [Data types](../sql/types.md)).
Key columns are never nullable. `TEXT`, `BLOB` and floating-point columns cannot
be keys:

```sql,refused
CREATE TABLE users (email TEXT PRIMARY KEY, name TEXT);
```

```text
primary key column 'email' has type TEXT; only a type stored as an integer can be a key column
```

Floats are excluded because `-0.0` and `+0.0` compare equal while their bytes
differ, and `NaN` has no single representation; a key needs equal values to be
equal bytes. Text is excluded because keys are fixed-width.

Where data has a natural text key, give the table a surrogate key — a `SERIAL`
column, or a `UUID` computed by the client — and keep the text as an ordinary
column. gnitz cannot then enforce that the text is unique.

`UNIQUE` columns and indexed columns follow the same type rule as primary keys,
but may be nullable. The columns a query groups by or makes distinct, and those
a view joins on or partitions a window by, are less strict: they may be text,
but not floats, for the same reason as above:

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

## Identity is the whole row

A table's primary key is unique, and inserting a second row with the same key
is an error. A view, though, identifies a row by all of its columns, not by a
key, and may hold the same row more than once — a `UNION ALL` of a table with
itself holds each row twice. Each distinct row carries a count of its copies,
its *weight*.

Some of those columns may be hidden. A view that passes a table's rows through
keeps their primary key even when it does not select it, so in
`SELECT customer, amount FROM orders` two orders with the same customer and
amount stay two rows of weight 1, as in PostgreSQL. A grouped view holds one
row per group, under a hidden key of its own. `\d+` in the shell lists a view's
hidden columns.

The shell prints a row once per copy, and the Python client returns it once
with its weight as `row._weight`, so weights are mostly invisible. They
matter in a view's [delta feed](../sql/views.md#delta-feeds), where a removed
row arrives with a negative weight.
