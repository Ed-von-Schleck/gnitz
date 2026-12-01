# Transactions

A transaction's writes become visible together at `COMMIT`, and `ROLLBACK`
discards them.

```sql
CREATE TABLE stock (id BIGINT PRIMARY KEY, item TEXT, qty BIGINT);
INSERT INTO stock VALUES (1, 'bolt', 100), (2, 'nut', 250);
BEGIN;
INSERT INTO stock VALUES (5, 'rivet', 40);
UPDATE stock SET qty = 0 WHERE id = 2;
COMMIT;
```

Inside a transaction, `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`, `SELECT` and
`EXPLAIN` run. DDL is refused, and so are `ANALYZE` and an `INSERT` into a
stream. As in PostgreSQL, a `BEGIN` inside a transaction and a `COMMIT` or
`ROLLBACK` outside one succeed and change nothing.

No statement waits for a lock. If another client commits to a row after the
transaction read it to change it, the `COMMIT` is refused with nothing written,
and you run the transaction again; see [Conflicts](#conflicts).

## What a transaction sees

Each statement reads the rows committed when it runs, together with the
transaction's own writes: a `SELECT`, `UPDATE`, `DELETE` or `TRUNCATE` sees
what the statements before it wrote. A view holds committed writes only, so a
`SELECT` of a view that reads a table the transaction has written is refused.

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

A `DELETE` applies `ON DELETE CASCADE` at once, as PostgreSQL does: the rows
referencing the rows it deletes, the transaction's own included, are deleted by
the same statement, down every level, and the statements after it see them
gone. A referencing row another client commits after the `DELETE` is deleted
by the `COMMIT`.

## Conflicts

An `UPDATE`, `DELETE` or `INSERT … ON CONFLICT` reads the rows it changes. If
another client commits a write to one of those rows' keys between the read and
the `COMMIT`, the `COMMIT` is refused with nothing written. A write to other
rows of the table refuses nothing, and a row inserted after the read is not one
the statement changes, as under PostgreSQL's `READ COMMITTED`. The rows a
`DELETE` deletes by cascade are read the same way. A `TRUNCATE` reads the whole
table, so a write to any row of it after the read refuses the `COMMIT`.

PostgreSQL makes the second of two writers of a row wait for the first one's
transaction to end. gnitz makes neither wait, and refuses the `COMMIT` of the
one that read the row before the other committed.

When a transaction stays open across many other writes to a table, the server
may no longer know which keys those writes touched, and then any write to the
table after the read refuses the `COMMIT`.

A conflicting statement outside a transaction, or a group of
[statements sent together](#statements-sent-together), is run again a few times
automatically, and reports the conflict only when other clients keep writing
those rows.

## Locking rows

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

A locked row conflicts like a row an `UPDATE` changed. Another client's commit
to it after the read refuses the `COMMIT`. Once the transaction commits,
another transaction that read the row earlier to change or lock it has its
`COMMIT` refused; one that only read it with a plain `SELECT` does not. If
another client deletes a locked row while the `SELECT … FOR UPDATE` runs, the
`SELECT` itself fails as a conflict.

A lock is checked at `COMMIT`, and no statement waits for one, so `NOWAIT` and
`SKIP LOCKED` are refused. With a `LIMIT`, only the rows returned are locked,
and those an `OFFSET` skips, as in PostgreSQL. At `COMMIT` a locked row is
written back unchanged. That is a durable write, though it leaves every view of
the table as it was, and it makes the transaction count as having written the
table, so a `SELECT` of a view over it is then refused. Outside a transaction
`FOR UPDATE` is a plain read.

`FOR UPDATE` locks the rows of one table named in `FROM`, optionally as `OF`
that table; a view, a `WITH` query, an aggregate, `DISTINCT` or `GROUP BY` is
refused. A shared lock is refused, since two transactions sharing a row would
conflict:

```sql,refused
SELECT * FROM stock FOR SHARE;
```

```text
FOR SHARE is not supported: a row is locked by writing it back at COMMIT, so two transactions sharing one would conflict; use FOR UPDATE
```

## Failed statements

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

## Savepoints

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

## Constraints

A duplicate key, or a broken `UNIQUE` or foreign key, is reported by `COMMIT`,
which then writes nothing: the constraints behave as PostgreSQL's `DEFERRABLE
INITIALLY DEFERRED` ones.

```sql
BEGIN;
INSERT INTO stock VALUES (8, 'hinge', 30);
```

```sql,refused
COMMIT;
```

```text
duplicate key value violates unique constraint "public_stock_pkey": Key (id)=(8) already exists
```

Two kinds of `INSERT` deal with a duplicate key at once. `INSERT … ON
CONFLICT` resolves it. An `INSERT` made while a savepoint is open checks its
keys against the committed rows and the transaction's own writes, and fails on
a duplicate, so `ROLLBACK TO` recovers from it. `COMMIT` checks the keys again,
and refuses a key another client committed in between.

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

## Statements sent together

Several statements sent together outside a transaction, as one call of a
client's SQL entry point, are one transaction when every one of them is an
`INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`, `SELECT` or `EXPLAIN`: a `SELECT`
among them sees the writes before it, and they are written together or not at
all. A `COMMIT` or `ROLLBACK` sent with them ends the group it closes: `COMMIT`
writes the group, `ROLLBACK` discards it, and the statements after it are a
group of their own.

A group holding any other statement runs one statement at a time, each written
as it runs. A group that reaches a statement a transaction refuses, such as an
`INSERT` into a stream or the `SELECT` of a view shown above, starts again and
runs the same way. PostgreSQL makes every such group one transaction. A group
closed by `ROLLBACK` does not start again: it fails with the refusal and writes
nothing.
