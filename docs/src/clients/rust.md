# Rust

```sh
cargo add gnitz-tokio gnitz-core gnitz-sql
cargo add tokio --features rt-multi-thread,macros
```

`gnitz-tokio` connects on a [tokio](https://tokio.rs) runtime, `gnitz-core`
holds the client and its types, and `gnitz-sql` runs SQL. A
[mirror](#mirrors) needs `gnitz-mirror` as well. The gnitz crates pin each
other exactly, so they are all of one release, and must be the server's. The
client runs on Linux and macOS; a mirror needs Linux.

## Connecting

```rust
use gnitz_sql::SqlResult;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let target = "/run/gnitz/gnitz.sock";
#   let server = gnitz_test_harness::ServerHandle::start_n(2);
#   let target = server.sock_path();
    let mut client = gnitz_tokio::connect(target).await?;

    gnitz_sql::execute(&mut client, "public", "
        CREATE TABLE orders (id BIGINT PRIMARY KEY, customer TEXT, amount BIGINT);
        CREATE VIEW revenue AS SELECT customer, SUM(amount) AS total FROM orders GROUP BY customer;
        INSERT INTO orders VALUES (1, 'ann', 30), (2, 'bob', 12), (3, 'ann', 5);
    ").await?;

#   let mut seen = Vec::new();
    for result in gnitz_sql::execute(&mut client, "public", "SELECT * FROM revenue").await? {
        if let SqlResult::Rows(reply) = result {
            for row in reply.batch.rows() {
                let customer: String = row.get("customer")?;
                let total: i64 = row.get("total")?;
                println!("{customer}: {total}");
#               seen.push((customer, total));
            }
        }
    }
#   seen.sort();
#   assert_eq!(seen, [("ann".to_string(), 35), ("bob".to_string(), 12)]);
    Ok(())
}
```

`connect` takes a target: a Unix socket path, or a `tls://` address as
[Security](../ops/security.md#target-syntax) describes. `gnitz_core::env_target()`
reads `GNITZ_TARGET`. The client it returns is a `gnitz_core::GnitzClient`
whose calls wait on the runtime that made it; a task that owns it awaits them
one at a time. To call it from several tasks, [share](#sharing-a-connection)
it. `reconnect(target)` replaces a lost connection and keeps the client.

`gnitz_sql::execute` runs one or more statements, unqualified names resolving
in the schema it is given, and returns a `SqlResult` per statement:

| `SqlResult` | |
|---|---|
| `Rows(reply)` | The rows of a `SELECT`, in `reply.batch`. `reply.lsn` is the server log position the read was served at; `None` for an answer that is not a read of the log, such as one off a mirror. |
| `RowsAffected { tag, count }` | An `INSERT`, `UPDATE` or `DELETE`. |
| `Ddl { tag }` | A `CREATE`, `DROP`, `ALTER`, `TRUNCATE` or `ANALYZE`. |
| `TransactionStarted`, `TransactionCommitted { lsn }`, `TransactionRolledBack` | `BEGIN`, `COMMIT`, `ROLLBACK`. |
| `Savepoint { tag }` | `SAVEPOINT`, `RELEASE` or `ROLLBACK TO SAVEPOINT`. |

## Reading rows

`batch.rows()` yields each row of a batch. `row.weight()` is how many copies of
it the batch holds, negative for a removed copy in a [delta](#following-a-view).
`row.get(column)` reads a column by its name or by its position among the
columns, as the type it is assigned to. A view's
[hidden key](../concepts/keys.md#a-views-key) is not among them:

```rust
# use gnitz_core::{Date, Decimal};
# use gnitz_sql::SqlResult;
# #[tokio::main(flavor = "current_thread")]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
# let server = gnitz_test_harness::ServerHandle::start_n(2);
# let mut client = gnitz_tokio::connect(server.sock_path()).await?;
gnitz_sql::execute(&mut client, "public", "
    CREATE TABLE payments (id BIGINT PRIMARY KEY, amount DECIMAL(10, 2), paid DATE, memo TEXT);
    INSERT INTO payments VALUES (1, 19.99, '2026-03-01', NULL);
").await?;
let [SqlResult::Rows(reply)] = &gnitz_sql::execute(&mut client, "public", "SELECT * FROM payments").await?[..] else {
    unreachable!("one SELECT")
};
for row in reply.batch.rows() {
    let id: i64 = row.get(0)?;
    let amount: Decimal = row.get("amount")?;
    let paid: Date = row.get("paid")?;
    let memo: Option<String> = row.get("memo")?;
    println!("{id}: {amount} on {paid}, {memo:?}, {} copies", row.weight());
#   assert_eq!(
#       (id, amount.to_string(), paid.to_string(), memo, row.weight()),
#       (1, "19.99".to_string(), "2026-03-01".to_string(), None, 1)
#   );
}
# assert_eq!(reply.batch.len(), 1);
# Ok(())
# }
```

A column reads as the Rust type of its own type, and as no other: an `INT`
reads as `i32`, not as `i64`. A NULL reads only as an `Option`.
`gnitz_core::Value` reads any column, NULL included, as an enum of the types
below. A read that cannot be answered is an `Err(ValueError)`: a name or
position no column has, a type the column is not, or a NULL.

| SQL type | Rust type |
|---|---|
| `BOOLEAN` | `bool` |
| `TINYINT`, `SMALLINT`, `INT`, `BIGINT`, `HUGEINT` | `i8`, `i16`, `i32`, `i64`, `i128` |
| their `UNSIGNED` forms, `UHUGEINT` | `u8`, `u16`, `u32`, `u64`, `u128` |
| `FLOAT`, `DOUBLE` | `f32`, `f64` |
| `TEXT` | `String`, or `&str` to borrow from the batch |
| `BLOB` | `Vec<u8>`, or `&[u8]` |
| `DATE` | `gnitz_core::Date`: days since 1970-01-01 |
| `TIMESTAMP` | `gnitz_core::Timestamp`: microseconds since 1970-01-01 00:00:00 |
| `DECIMAL` | `gnitz_core::Decimal`: `value`, the number times 10<sup>`scale`</sup>, and `scale` |
| `UUID` | `gnitz_core::Uuid`: its 16 bytes as a `u128`, first byte most significant |

`Date`, `Timestamp`, `Decimal` and `Uuid` print as gnitz prints them as text.
A computed column's type, such as an aggregate's, is in the reply's schema:
`reply.batch.schema().columns()`.

## Pushing rows

For loading data, push batches of rows instead of building `INSERT` text. A
batch is a `ZSetBatch`, built against the table's schema, with a row's key
first and then its other columns in the table's order:

```rust
# use gnitz_core::{RelName, ZSetBatch};
# use gnitz_wire::WireConflictMode;
# #[tokio::main(flavor = "current_thread")]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
# let server = gnitz_test_harness::ServerHandle::start_n(2);
# let mut client = gnitz_tokio::connect(server.sock_path()).await?;
# gnitz_sql::execute(&mut client, "public", "CREATE TABLE orders (id BIGINT PRIMARY KEY, customer TEXT, amount BIGINT)").await?;
let orders = client.resolve_relation(&RelName::new("public", "orders")?).await?;
let mut batch = ZSetBatch::new(&orders.schema);
let mut rows = batch.builder();
for i in 4..1000_i64 {
    rows.begin_row(i as u128, 1).put_string("carl").put_int(i as u128);
}
client.push(orders.tid, batch, WireConflictMode::Update).await?;

let gone = orders.schema.pk_keys([[4], [5], [6]]);
let deletes = ZSetBatch::key_rows(&orders.schema, gone.as_bytes());
client.push(orders.tid, deletes, WireConflictMode::Update).await?;
# let [gnitz_sql::SqlResult::Rows(left)] = &gnitz_sql::execute(&mut client, "public", "SELECT * FROM orders").await?[..] else { unreachable!() };
# assert_eq!(left.batch.len(), 993);
# Ok(())
# }
```

`begin_row` takes the key and the row's weight, `1` for a row to add. The
builder takes integers of every type as `u128`, a negative one cast with `as`,
and a `DATE`, `TIMESTAMP`, `DECIMAL` or `UUID` as the integer its Rust type
holds. `WireConflictMode` is in `gnitz-wire`.

A push into a table upserts: a row whose key already exists replaces it.
`WireConflictMode::Error` refuses the batch instead, as `INSERT` does. A batch
of `key_rows` deletes the rows those keys hold. A
[stream](../concepts/relations.md#streams) refuses one; a row is retracted
from a stream by pushing the whole row at a negative weight.

## Sharing a connection

`gnitz_tokio::share` turns a client into a handle that any number of tasks
clone, and the `Connection` future that serves it; spawn the future:

```rust
# use std::time::Duration;
# use gnitz_core::{RelName, ZSetBatch};
# use gnitz_wire::WireConflictMode;
# #[tokio::main(flavor = "current_thread")]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
# let server = gnitz_test_harness::ServerHandle::start_n(2);
# let target = server.sock_path();
# let mut setup = gnitz_tokio::connect(target).await?;
# gnitz_sql::execute(&mut setup, "public", "CREATE TABLE orders (id BIGINT PRIMARY KEY, customer TEXT, amount BIGINT)").await?;
let (client, connection) = gnitz_tokio::share(gnitz_tokio::connect(target).await?);
tokio::spawn(connection);

let results = client
    .run(|c| Box::pin(gnitz_sql::execute(c, "public", "SELECT * FROM orders")))
    .await??;

let orders = client
    .run(|c| Box::pin(async move { c.resolve_relation(&RelName::new("public", "orders")?).await }))
    .await??;
let tid = orders.tid;
let pushes: Vec<_> = (0..10_i64)
    .map(|i| {
        let mut batch = ZSetBatch::new(&orders.schema);
        batch.builder().begin_row(i as u128, 1).put_string("dan").put_int(1);
        client.send(move |c| c.push(tid, batch, WireConflictMode::Update))
    })
    .collect();
for push in pushes {
    push.await?;
}
# let [gnitz_sql::SqlResult::Rows(before)] = &results[..] else { unreachable!() };
# assert_eq!(before.batch.len(), 0);
# let after = client.run(|c| Box::pin(gnitz_sql::execute(c, "public", "SELECT * FROM orders"))).await??;
# let [gnitz_sql::SqlResult::Rows(after)] = &after[..] else { unreachable!() };
# assert_eq!(after.batch.len(), 10);
# Ok(())
# }
```

Calls run on the one connection in the order they were made, one at a time.
`run` hands its closure the client for as long as the future it returns runs,
as SQL needs. `send` takes a closure that makes one request, and leaves the
client to the next call once that request is sent, so requests made together
share a round trip. A `run` resolves to what its closure's future returned,
wrapped in a `Result` that is `Err(ClientError::Closed)` if the `Connection`
is gone, hence `??`; a `send` resolves to its request's reply, or to that
error. A call's future borrows nothing, and dropping it does not cancel the
call.

Calls queue without bound, so a producer bounds its memory by awaiting their
replies. The `Connection` completes once every handle is dropped and no call is
outstanding. A lost connection fails the calls on it and does not end the
`Connection`; a panic in a closure ends it, and every later call fails.

A [transaction](#transactions) belongs to the client, not to a task: while one
is open, every handle's writes join it. Run a whole transaction inside one
`run`.

## Following a view

A view with a [delta feed](../concepts/feeds.md) can be read as its changes.
`gnitz_sql::plan_subscription` plans a `SELECT` over one such view as a
[subscription](../concepts/feeds.md#subscriptions), and `subscribe` reads the
view whole and keeps the connection subscribed. Each `sync` then returns the
changes of every subscription since the last one, waiting up to the given time
for some:

```rust
# use std::time::Duration;
# #[tokio::main(flavor = "current_thread")]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
# let server = gnitz_test_harness::ServerHandle::start_n(2);
# let target = server.sock_path();
# let mut setup = gnitz_tokio::connect(target).await?;
# gnitz_sql::execute(&mut setup, "public", "
#     CREATE TABLE orders (id BIGINT PRIMARY KEY, customer TEXT, amount BIGINT);
#     CREATE VIEW order_feed WITH (delta = '32 MB') AS SELECT id, amount FROM orders;
# ").await?;
let (client, connection) = gnitz_tokio::share(gnitz_tokio::connect(target).await?);
tokio::spawn(connection);

let (sub, rows, _cursor) = client
    .run(|c| {
        Box::pin(async move {
            let feed = gnitz_sql::plan_subscription(c, "public", "SELECT id, amount FROM order_feed").await?;
            Ok::<_, gnitz_sql::GnitzSqlError>(c.subscribe(feed.upstream.tid, None, &feed.schema, &feed.spec).await?)
        })
    })
    .await??;
println!("{} rows to start from", rows.batch.len());
# gnitz_sql::execute(&mut setup, "public", "INSERT INTO orders VALUES (1, 'ann', 30)").await?;

let synced = client.sync(Duration::from_secs(30)).await?;
# let mut seen = Vec::new();
for pushed in synced.pushed {
    assert_eq!(pushed.sub, sub);
    let (changes, _cursor) = pushed.result?;
    for row in changes.batch.rows() {
        let id: i64 = row.get("id")?;
        println!("{id} at weight {}", row.weight());
#       seen.push((id, row.weight()));
    }
}
# assert_eq!((rows.batch.len(), seen), (0, vec![(1, 1)]));
# Ok(())
# }
```

`AsyncClient::sync` leaves the client to the handle's other calls while the
server holds it, and is cancel-safe: a sync whose future is dropped still
finishes, and the next one hands over what it brought. A subscription whose
feed no longer covers its cursor ends with a `DeltaExpired` refusal; discard
what was built from it and subscribe again.

## Transactions

```rust
# use gnitz_core::{RelName, ZSetBatch};
# use gnitz_wire::WireConflictMode;
# #[tokio::main(flavor = "current_thread")]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
# let server = gnitz_test_harness::ServerHandle::start_n(2);
# let mut client = gnitz_tokio::connect(server.sock_path()).await?;
# gnitz_sql::execute(&mut client, "public", "CREATE TABLE orders (id BIGINT PRIMARY KEY, customer TEXT, amount BIGINT)").await?;
# let orders = client.resolve_relation(&RelName::new("public", "orders")?).await?;
# let mut batch = ZSetBatch::new(&orders.schema);
# batch.builder().begin_row(1, 1).put_string("ann").put_int(30);
client.txn_begin()?;
client.push(orders.tid, batch, WireConflictMode::Update).await?;
gnitz_sql::execute(&mut client, "public", "UPDATE orders SET amount = 0 WHERE id = 1").await?;
let lsn = client.txn_commit().await?;
# assert!(lsn > 0);
# Ok(())
# }
```

Between `txn_begin` and `txn_commit` the client sends no write; the commit
sends them all, written together or not at all. `txn_rollback` discards them.
SQL's `BEGIN`, `COMMIT` and `ROLLBACK` open and end the same transaction, and a
SQL `SELECT` inside it sees its writes; `scan_spec` reads committed rows only.
Called out of turn, `txn_begin` with a transaction open or `txn_commit` and
`txn_rollback` with none, each is refused, where the SQL statement succeeds and
changes nothing. A statement that fails inside it aborts it, as in
[SQL](../sql/transactions.md#failed-statements): `txn_aborted` says so, later
statements and pushes are refused, and `txn_commit` refuses it with nothing
written. A commit that conflicts with another client's write fails with a
`TxnConflict` refusal and writes nothing; run the transaction again.

`txn_savepoint`, `txn_rollback_to` and `txn_release` are SQL's
[savepoints](../sql/transactions.md#savepoints), on the same stack.
`txn_savepoint` answers a `SavepointId` the other two take; a savepoint opened
with a name is found by it with `txn_savepoint_named`, as SQL finds one.

## Mirrors

A [mirror](mirrors.md) keeps a copy of a delta-fed view on local disk and
answers reads of it in the process. That page describes them through the
Python client; the Rust client opens the directory with `gnitz-mirror`:

```rust
# use std::time::Duration;
# use gnitz_core::{MirrorReads, RelName};
# use gnitz_mirror::{Mirror, MirrorConfig};
# #[tokio::main(flavor = "current_thread")]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
# let server = gnitz_test_harness::ServerHandle::start_n(2);
# let mut client = gnitz_tokio::connect(server.sock_path()).await?;
# gnitz_sql::execute(&mut client, "public", "
#     CREATE TABLE orders (id BIGINT PRIMARY KEY, customer TEXT, amount BIGINT);
#     CREATE VIEW order_feed WITH (delta = '32 MB') AS SELECT * FROM orders;
# ").await?;
let dir = "/var/cache/myapp/gnitz";
# let tmp = tempfile::tempdir()?;
# let dir = tmp.path().to_str().unwrap();
let dir = dir.to_string();
client
    .attach_mirror(move || Mirror::open(&dir, MirrorConfig::default()), MirrorReads::LastPoll)
    .await?;
client.mirror_view(&RelName::new("public", "order_feed")?).await?;
let _ = client.sync(Duration::ZERO).await?;
gnitz_sql::execute(&mut client, "public", "SELECT * FROM order_feed").await?;
# let [gnitz_sql::SqlResult::Rows(local)] = &gnitz_sql::execute(&mut client, "public", "SELECT * FROM order_feed").await?[..] else { unreachable!() };
# assert_eq!(local.lsn, None, "answered off the copy");
client.close_mirror().await?;
# Ok(())
# }
```

| Python | Rust |
|---|---|
| `mirror_at(path)` | `attach_mirror(open, MirrorReads::LastPoll)` |
| `mirror_at(path, read_your_writes=True)` | `attach_mirror(open, MirrorReads::OwnWrites)` |
| `mirror_view(name)` | `mirror_view(&name)` |
| `mirror_subscription(alias, sql)` | `gnitz_sql::mirror_subscription(&mut client, schema, alias, sql)` |
| `sync().mirrored` | `sync(wait).await?.mirrored`, a `PollOutcome` per view |
| `forget_view(id)`, `mirrored_ids()`, `cursor(id)` | `forget_view(id)`, `mirrored_ids()`, `cursor_of(id)` |
| `checkpoint()`, `close_mirror()` | `checkpoint_mirror()`, `close_mirror()` |

**Dropping the client does not save the copies.** Call `close_mirror` before
it goes; a client dropped without it starts each copy from where it was last
saved at the next start.

## Errors

A call fails with a `gnitz_core::ClientError`, and `gnitz_sql`'s with a
`GnitzSqlError` that carries one. A refusal is `ClientError::Refused(fault)`:
the request was understood and declined, and the connection is intact.
`fault.status`, a `gnitz_wire::WireStatus`, says which:

| `WireStatus` | Meaning |
|---|---|
| `Error` | Declined, for the reason `fault.text` gives. |
| `NotFound` | The named relation or schema does not exist. |
| `IntegrityViolation` | The write would break a primary key, unique index or foreign key; nothing was written. |
| `DataError` | A value the request computes has none, such as a division by zero; nothing was written. |
| `TxnConflict`, `StaleCatalog` | Nothing was written; run it again. |
| `SalFull` | The server's log had no room for the request; run it again. |
| `DeltaExpired` | A delta feed no longer holds the changes since this cursor; discard what was built from it and read the view whole again. |

The other variants:

| `ClientError` | Meaning |
|---|---|
| `Protocol`, `ConnectionLost`, `Closed` | The connection is unusable: it failed, was lost, or was closed. |
| `MirrorBehind` | A [mirror](mirrors.md#reading-your-own-writes) alias's copy is not up to date for the read yet; sync and read it again. |
| `Mirror` | The mirror store failed for one copy, which is read whole again. |
| `MirrorPoisoned` | The mirror may be torn; recovery is `close_mirror()` and nothing else. |

The full API is on docs.rs:
[`gnitz-tokio`](https://docs.rs/gnitz-tokio),
[`gnitz-core`](https://docs.rs/gnitz-core),
[`gnitz-sql`](https://docs.rs/gnitz-sql).
