# Writing data

Every write to a table is durable when it is acknowledged, and every view
reading the written table reflects it in the next read of that view.

```sql
CREATE TABLE stock (id BIGINT PRIMARY KEY, item TEXT, qty BIGINT);
```

## `INSERT`

```sql
INSERT INTO stock VALUES (1, 'bolt', 100), (2, 'nut', 250);
INSERT INTO stock (id, item) VALUES (3, 'washer');
INSERT INTO stock VALUES (4, 'screw', 10) RETURNING id;
INSERT INTO stock VALUES (7, 'clip', CAST('12' AS BIGINT));
```

A `VALUES` cell is a constant: a literal, possibly with a sign or inside casts,
such as `CAST('0.50' AS DECIMAL(10, 2))`. A column left out is `NULL`, or a
new number for a `SERIAL` column. `SERIAL` numbers are handed out to each
connection in blocks, so they leave gaps.
Inserting a key that already exists is an error, unless the statement says how
to resolve it:

```sql,refused
INSERT INTO stock VALUES (1, 'bolt', 90);
```

```text
duplicate key value violates unique constraint "public_stock_pkey": Key (id)=(1) already exists
```

```sql
INSERT INTO stock VALUES (1, 'bolt', 90) ON CONFLICT (id) DO NOTHING;
INSERT INTO stock VALUES (1, 'bolt', 90) ON CONFLICT (id) DO UPDATE SET qty = EXCLUDED.qty;
```

The conflict target is the whole primary key. `DO UPDATE` sets a column to a
constant, an expression over the existing row, or an `EXCLUDED` column alone,
and takes no `WHERE`.

`INSERT` takes `VALUES` only; `INSERT … SELECT` is not supported. For bulk
loading, a client pushes batches of rows directly; see
[Python](../clients/python.md#pushing-rows).

## `UPDATE` and `DELETE`

```sql
UPDATE stock SET qty = qty - 10 WHERE item = 'bolt';
UPDATE stock SET qty = qty * 1.5 WHERE item = 'nut';
DELETE FROM stock WHERE qty IS NULL;
```

`SET` takes a constant or any expression over the row. A number of another
numeric type is converted to the column's type as a
[`CAST`](functions.md#casts) would convert it, and a value outside the column's
range is an error. Above, `qty * 1.5` is a `DECIMAL`, since `1.5` is one, and
is rounded half away from zero into the `BIGINT` column.

`UPDATE` cannot change a primary-key column; delete the row and insert it under
its new key instead. The `WHERE` of an `UPDATE` or `DELETE` takes no subquery,
and only `INSERT` takes `RETURNING`.

## `TRUNCATE`

```sql
CREATE TABLE orders (id BIGINT PRIMARY KEY, item BIGINT REFERENCES stock (id));
TRUNCATE orders, stock;
```

`TRUNCATE` deletes every row of the tables it names, all of them or none. As
in PostgreSQL, a table another table's foreign key references is truncated
only together with that table, even when no row references it: name both, or
add `CASCADE`. `RESTART IDENTITY` is refused; `SERIAL` numbers keep counting.

## Transactions

```sql
BEGIN;
INSERT INTO stock VALUES (5, 'rivet', 40);
UPDATE stock SET qty = 0 WHERE id = 2;
COMMIT;
```

A transaction's writes become visible together at `COMMIT`, and `ROLLBACK`
discards them. Inside a transaction:

- DDL is refused; `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`, `SELECT` (with
  [`FOR UPDATE`](#locking-rows)) and `EXPLAIN` run.
- A `SELECT`, `UPDATE`, `DELETE` or `TRUNCATE` sees the transaction's own
  writes. A view holds committed writes only, so a `SELECT` of a view that
  reads a table the transaction has written is refused.
- A `DELETE` applies `ON DELETE CASCADE` at once, as PostgreSQL does: the
  rows referencing the rows it deletes, the transaction's own included, are
  deleted by the same statement, down every level, and the statements after
  it see them gone. A referencing row another client commits before the
  `COMMIT` is deleted by the `COMMIT`; one that client changes, of the rows
  the cascade deleted, makes the `COMMIT` fail as a conflict.
- An `INSERT` into a stream is refused.
- A duplicate key, or a broken `UNIQUE` or foreign key, is reported by
  `COMMIT`, which then writes nothing: the constraints behave as
  PostgreSQL's `DEFERRABLE INITIALLY DEFERRED` ones. `INSERT … ON CONFLICT`
  handles a duplicate key at its own statement, and so does an `INSERT`
  while a [savepoint](#savepoints) is open.

```sql
CREATE VIEW low_stock AS SELECT id, item FROM stock WHERE qty < 20;
BEGIN;
UPDATE stock SET qty = 5 WHERE id = 5;
SELECT * FROM stock WHERE qty < 20;
```

```sql,refused
SELECT * FROM low_stock;
```

```text
cannot read view 'public.low_stock' inside this transaction, which the server maintains from committed writes only: this transaction has written 'public.stock'
```

```sql
ROLLBACK;
```

As in PostgreSQL, a `BEGIN` inside a transaction and a `COMMIT` or `ROLLBACK`
outside one succeed and change nothing.

As in PostgreSQL, a statement that fails inside a transaction aborts it: every
later statement is refused until `COMMIT` or `ROLLBACK` ends it, and either one
discards its writes.

```sql
CREATE TABLE clicks (id BIGINT PRIMARY KEY, page BIGINT) WITH (stream = true);
BEGIN;
INSERT INTO stock VALUES (6, 'pin', 5);
```

```sql,refused
INSERT INTO clicks VALUES (1, 7);
```

```text
'clicks' is a stream; INSERT inside a transaction requires a base table
```

```sql,refused
INSERT INTO stock VALUES (7, 'nail', 5);
```

```text
current transaction is aborted, commands ignored until end of transaction block
```

```sql
ROLLBACK;
```

Several statements sent together outside a transaction, as one call of a
client's SQL entry point, are one transaction when every one of them is an
`INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`, `SELECT` or `EXPLAIN`: a `SELECT`
among them sees the writes before it, and they are written together or not at
all. A `COMMIT` or `ROLLBACK` sent with them ends the group it closes: `COMMIT`
writes the group, `ROLLBACK` discards it, and the statements after it are a
group of their own. A group that reaches a statement a transaction refuses —
an `INSERT` into a stream, or a `SELECT` refused as shown above — runs again
from its start one statement at a time, each written as it runs, and so does a
group holding any other statement; PostgreSQL makes every such group one
transaction. A group a `ROLLBACK` closes does not run again: it fails with that
refusal, and nothing in it is written.

An `UPDATE`, `DELETE` or `INSERT ... ON CONFLICT` reads the rows it changes.
If another client writes one of those rows' keys between the read and the
`COMMIT`, the `COMMIT` is refused with nothing written, and the transaction is
yours to run again; a write to other rows of the table refuses nothing, and a
row inserted after the read is not one the statement changes, as under
PostgreSQL's `READ COMMITTED`. A `TRUNCATE` reads the whole table, so a write
to any row of it after the read refuses the `COMMIT`. When a transaction stays
open across many other writes to a table, the server may no longer know which
keys those writes touched, and then any write to the table after the read
refuses the `COMMIT`. Outside a transaction the statement is retried a few
times automatically, and reports the conflict only when another client keeps
writing those rows.

### Locking rows

A plain `SELECT` inside a transaction holds nothing: when another client
changes a row you read and you then write a value computed from it, your write
lands over theirs, as under PostgreSQL's `READ COMMITTED`. `SELECT … FOR
UPDATE` locks the rows it returns:

```sql
BEGIN;
SELECT qty FROM stock WHERE id = 5 FOR UPDATE;
UPDATE stock SET qty = 39 WHERE id = 5;
COMMIT;
```

If another client writes one of those rows' keys after the read, the `COMMIT`
is refused with nothing written, as it is for an `UPDATE` of the row — or the
`SELECT` itself, as a conflict, where that write deleted the row; and once
the transaction commits, it refuses the `COMMIT` of another transaction that
read one of them before. No statement waits for a lock: the conflict is found
at `COMMIT`, so `NOWAIT` and `SKIP LOCKED` are refused. With a `LIMIT`, only
the rows returned are locked, and those an `OFFSET` skips, as in PostgreSQL.
A locked row is written back unchanged at `COMMIT` — a durable write, which
leaves every view of the table as it was — so the transaction counts as
having written the table, and a `SELECT` of a view over it is then refused.
Outside a transaction `FOR UPDATE` is a plain read.

`FOR UPDATE` locks the rows of one table named in `FROM`, optionally as `OF`
that table; a view, a `WITH` query, an aggregate, `DISTINCT` or `GROUP BY`
is refused. A shared lock is refused, since two transactions sharing a row
would conflict:

```sql,refused
SELECT * FROM stock FOR SHARE;
```

```text
FOR SHARE is not supported: a row is locked by writing it back at COMMIT, so two transactions sharing one would conflict; use FOR UPDATE
```

### Savepoints

A savepoint marks a point inside a transaction to return to. `ROLLBACK TO
SAVEPOINT` discards the writes made since and ends an abort, so the
transaction carries on; `RELEASE SAVEPOINT` forgets the savepoint and keeps
the writes.

```sql
BEGIN;
INSERT INTO stock VALUES (8, 'hinge', 12);
SAVEPOINT before_clicks;
```

```sql,refused
INSERT INTO clicks VALUES (2, 9);
```

```text
'clicks' is a stream; INSERT inside a transaction requires a base table
```

```sql
ROLLBACK TO SAVEPOINT before_clicks;
INSERT INTO stock VALUES (5, 'rivet', 60) ON CONFLICT (id) DO UPDATE SET qty = EXCLUDED.qty;
RELEASE SAVEPOINT before_clicks;
COMMIT;
```

Savepoints nest, and a name may be used again: `ROLLBACK TO` and `RELEASE`
find the newest savepoint of that name. `ROLLBACK TO` keeps the savepoint and
forgets the ones made after it; `RELEASE` forgets it and those after it. An
unknown name is an error, which aborts the transaction.

While a savepoint is open, an `INSERT` checks its keys at once, against the
committed rows and the transaction's own writes, and an `INSERT` of a
duplicate key fails, so `ROLLBACK TO` recovers from it. `COMMIT` checks the
keys again, and refuses a key another client committed in between.

```sql
BEGIN;
SAVEPOINT before_hinge;
```

```sql,refused
INSERT INTO stock VALUES (8, 'hinge', 30);
```

```text
duplicate key value violates unique constraint "public_stock_pkey": Key (id)=(8) already exists
```

```sql
ROLLBACK TO SAVEPOINT before_hinge;
UPDATE stock SET qty = 30 WHERE id = 8;
COMMIT;
```

A broken `UNIQUE` or foreign key is reported by `COMMIT` whether a savepoint is
open or not, so `ROLLBACK TO` does not recover from one; nor from a duplicate
key written without a savepoint open, or by a client's push of rows.
