# Python

```sh
uv add gnitz                  # the client
uv add "gnitz[server]"        # the client and gnitz-server, for development and tests
```

The client needs Python 3.14 or 3.15 on Linux, and a server of the same release.

## Connecting

```python
import gnitz

with gnitz.connect("/run/gnitz/gnitz.sock") as conn:
    ...
with gnitz.connect("tls://db.example.com:7543?token_file=app.token", schema="analytics") as conn:
    ...
```

`connect()` with no target connects to `GNITZ_TARGET`. Unqualified names
resolve in `schema` (default `public`). [Security](../ops/security.md#target-syntax)
describes TLS targets.

For development, `gnitz.local_server()` runs a `gnitz-server` with a temporary
data directory that is deleted on exit. `local_server(data_dir, workers=4)`
keeps its data in `data_dir` and runs four workers instead of one:

```python
with gnitz.local_server() as server, gnitz.connect(server.target) as conn:
    ...
```

## SQL

`execute_sql` runs one or more statements and returns one result per statement,
a dict told apart by its `"type"`:

| `type` | Other keys |
|---|---|
| `"Rows"` | `rows`: the rows of a `SELECT` |
| `"RowsAffected"` | `count` |
| `"Ddl"` | — |
| `"TransactionStarted"`, `"TransactionCommitted"`, `"TransactionRolledBack"` | `lsn` for a commit: its position in the server's log |
| `"Savepoint"` | — |

```python
conn.execute_sql("""
    CREATE TABLE orders (id BIGINT PRIMARY KEY, customer TEXT, amount BIGINT);
    CREATE VIEW revenue AS SELECT customer, SUM(amount) AS total FROM orders GROUP BY customer;
""")
conn.execute_sql("INSERT INTO orders VALUES (1, 'ann', 30), (2, 'bob', 12), (3, 'ann', 5)")

[result] = conn.execute_sql("SELECT * FROM revenue")
for row in result["rows"]:
    print(row.customer, row.total)       # by attribute
    print(row["total"], row[0])          # by name or position
    print(row._asdict())
```

A row a view holds more than once (a `UNION ALL`, say) comes back once, with
its count in `row._weight`.

## Pushing rows

For loading data, push batches of rows instead of building `INSERT` text. A
batch is a `ZSetBatch` — gnitz calls a set of rows with weights a Z-set — built
against the table's schema:

```python
table_id, schema = conn.resolve_table("orders")
batch = gnitz.ZSetBatch(schema)
for i in range(4, 1000):
    batch.append(id=i, customer="carl", amount=i)
conn.push(table_id, batch)
```

A push into a table upserts: a row whose key already exists replaces it.
`mode="error"` refuses the batch instead, as `INSERT` does. To delete rows by
key:

```python
conn.delete(table_id, schema, [4, 5, 6])
```

A [stream](../concepts/relations.md#streams) holds no row a key could name,
so it refuses `delete`. A row is retracted from a stream by pushing the whole
row at a negative weight:

```python
batch = gnitz.ZSetBatch(stream_schema)
batch.append(id=4, kind=1, amount=40, _weight=-1)
conn.push(stream_id, batch)
```

`scan(table_id, schema)` reads a whole table or view, and `seek(table_id,
schema, key)` one row by its key.

## Following a view

A view with a [delta feed](../concepts/feeds.md) can be read as its
changes. `delta_read` without a cursor returns the whole view and a
[cursor](../concepts/feeds.md#cursors); given that cursor, it returns the
changes since, each row with its `_weight`, negative for a removed copy, and
the next cursor:

```python
conn.execute_sql("CREATE VIEW order_feed WITH (delta = '32 MB') AS SELECT id, amount FROM orders")
view_id, schema = conn.resolve_table("order_feed")
rows, cursor = conn.delta_read(view_id, schema)
...
changes, cursor = conn.delta_read(view_id, schema, cursor)
```

A cursor the feed no longer covers raises `GnitzDeltaExpiredError`.
`subscribe` reads as `delta_read` does and keeps the connection subscribed, so
that `sync(wait=…)` returns the changes of every subscription at once, waiting
up to `wait` seconds for some. `subscription(sql)` plans a
[subscription](../concepts/feeds.md#subscriptions) and returns the view's id,
a schema and a `spec` to pass to either call.

A [mirror](mirrors.md) keeps a copy of a delta-fed view on local disk and
answers reads of it in this process, without asking the server:

```python
conn.mirror_at("/var/cache/myapp/gnitz")
conn.mirror_view("order_feed")
conn.sync()                                   # fetch the changes since
conn.execute_sql("SELECT * FROM order_feed")  # answered from the copy
```

## Transactions

```python
with conn.transaction() as txn:
    txn.push(table_id, batch)
    txn.execute_sql("UPDATE orders SET amount = 0 WHERE id = 1")
```

A clean exit commits, an exception rolls back. A `SELECT` inside the block sees
its writes, as in [SQL](../sql/transactions.md#what-a-transaction-sees); a
`scan` reads committed rows only. SQL's `COMMIT` or `ROLLBACK` inside the block
ends its transaction, and a clean exit then raises `GnitzRefusedError`: it has
no transaction to commit, and a write after the SQL statement was written at
once. A statement that fails inside the block aborts the transaction, as in
[SQL](../sql/transactions.md#failed-statements): later statements and pushes
are refused, and the clean exit raises with nothing written. A commit that
conflicts with another client's write raises `gnitz.GnitzConflictError` with
nothing written; run the transaction again.

A `transaction()` block entered inside another is a
[savepoint](../sql/transactions.md#savepoints) of the open transaction: a clean
exit keeps its writes for the outer block to commit, and an exception discards
only its own writes and leaves the transaction open.

```python
with conn.transaction():
    conn.execute_sql("INSERT INTO orders VALUES (2, 'bob', 10)")
    try:
        with conn.transaction():
            conn.execute_sql("INSERT INTO orders VALUES (3, 'eve', 20)")
            check_credit("eve")  # raises CreditError
    except CreditError:
        pass  # order 3 is discarded; order 2 commits
```

A broken key, `UNIQUE` or foreign key raises at the outermost block's commit,
not inside the block that made it, as in
[SQL](../sql/transactions.md#constraints). The exception is a SQL `INSERT` of a
duplicate key inside a nested block: it raises `gnitz.GnitzIntegrityError` at
once, as under any [savepoint](../sql/transactions.md#savepoints), so the block
can discard it.

## Replication

`replication_status(at=0, wait=0.0)` returns the server's replication history
and position as `(history, position)`: a follower's applied position, held up
to `wait` seconds for it to reach `at`; a primary's end of log. `promote()`
promotes a follower. See [Replication and failover](../ops/replication.md).

```python
history, position = primary.replication_status()
follower.replication_status(at=position, wait=10.0)
follower.execute_sql("SELECT * FROM revenue")
```

## Errors

A failed request raises a `gnitz.GnitzError`; an argument the client rejects
before sending raises a `TypeError` or `ValueError`. A `GnitzClient` runs one
call at a time, and a call from another thread while one runs raises
`RuntimeError`:

| Exception | Meaning |
|---|---|
| `GnitzRefusedError` | The request was understood and declined; the connection is intact. |
| — `GnitzNotFoundError` | The named relation or schema does not exist. |
| — `GnitzIntegrityError` | The write would break a primary key, unique index or foreign key; nothing was written. |
| — `GnitzDataError` | A value the request computes has none, such as a division by zero; nothing was written. |
| — `GnitzConflictError` | Nothing was written; run it again. |
| — `GnitzSalFullError` | The server's log had no room for the request; run it again. |
| — `GnitzMirrorBehindError` | A [mirror](mirrors.md#reading-your-own-writes) alias's copy is not up to date for the read yet; `sync()` and read it again. |
| — `GnitzDeltaExpiredError` | A [delta feed](../concepts/feeds.md#cursors) no longer holds the changes since this cursor; discard what was built from it and read the view whole again. |
| `GnitzConnectionError` | The connection is unusable: it failed, was lost, or was closed. |
| `GnitzMirrorPoisonedError` | A [mirror](mirrors.md#stopping) may be torn; recovery is `close_mirror()` and nothing else. |

## asyncio

`gnitz.aio.connect` returns a client with the same methods, each returning an
awaitable, and `aclose()` for `close()`. Calls that are one request each —
`push`, `delete`, `scan`, `seek` — share a round trip when started together:

```python
from gnitz import aio

async with aio.connect(target) as conn:
    await conn.execute_sql("SELECT * FROM revenue")
```

A [transaction](#transactions) belongs to the client, not to a task: while
`async with conn.transaction()` is open, every task's writes on the client join
it. Keep a block's calls in one task, or give each concurrent transaction a
client of its own.

## Testing

`pytest_plugins = ["gnitz.testing"]` in a `conftest.py` provides the fixtures
`gnitz_server` (a server for the test session), `gnitz_target` (its target) and
`gnitz_client` (a connection in a fresh schema of each test's own, dropped with
everything in it when the test ends):

```python
def test_revenue(gnitz_client):
    gnitz_client.execute_sql("CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT)")
    ...
```

For a FastAPI app, see [fastapi-gnitz](https://github.com/gnitzlabor/fastapi-gnitz).
The full API is in the package's docstrings and type stubs:
`help(gnitz.GnitzClient)`.
