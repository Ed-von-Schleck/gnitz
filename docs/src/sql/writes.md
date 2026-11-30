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

To make several writes land together or not at all, run them in a
[transaction](transactions.md).
