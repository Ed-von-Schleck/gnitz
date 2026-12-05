# Following a view

A view with a *delta feed* keeps its recent changes, so a client can follow
them instead of reading the view again:

```sql
CREATE TABLE orders (id BIGINT PRIMARY KEY, customer BIGINT, amount BIGINT);
CREATE VIEW order_feed WITH (delta = '32 MB') AS SELECT id, customer, amount FROM orders;
```

The shell's [`\watch`](../clients/shell.md#watching-a-view) prints a feed's
changes, the Python client [reads them](../clients/python.md#following-a-view),
and a [mirror](../clients/mirrors.md) uses them to keep a copy of the view
inside the application's process.

## Weights

A change arrives as rows with weights: positive for copies of a row added,
negative for copies removed; `+1` and `-1` where the view holds each row once.
An `UPDATE` arrives as two rows under one key, the old row at `-1` and the new
one at `+1`. Changes made in quick succession may arrive as one, already
summed.

The rows of one change come in no fixed order. After
`UPDATE orders SET amount = 100 WHERE id = 1` on an order of amount 150, the
feed of `order_feed` may deliver `(1, 1, 100)` at `+1` before `(1, 1, 150)` at
`-1`. A client that stores the row for key `1` on `+1` and then deletes key `1`
on `-1` loses the order; a copy built from a feed has to sum the weights of
each row (see [Rows that repeat](keys.md#rows-that-repeat)).

## Cursors

A client reads a feed from a *cursor* it holds. The first read, with no cursor,
returns the whole view and a cursor; each later read returns the changes since
the cursor it is given, and the next cursor. A read carries every write
acknowledged before it.

The feed keeps changes up to its `delta` size, in memory on each
[worker](../ops/deployment.md#workers), and only until the server restarts. A
cursor the feed no longer covers is refused, and so is one from before a
restart or from another view. The client then has to discard what it built
from the view and read the view whole again; a mirror does this by itself.
Make `delta` big enough for the writes the view sees between two reads,
counting the time the client is not running.

## Subscriptions

A client may follow only some of a view's rows and columns, with a `SELECT`
over the view that takes no aggregate, `DISTINCT`, `ORDER BY` or `LIMIT`:

```text
\watch SELECT id, amount FROM order_feed WHERE amount > 100
```

A filter and a projection apply to each changed row on its own, so the
changes delivered are those of the `SELECT`'s result, with their weights. The
server sends only those rows and columns. A cursor handed out under one
subscription is refused under another.

A connection may hold several subscriptions. One wait for changes covers all
of them, and each change is delivered once. A write that changes the view but
none of the rows a subscription keeps does not end the wait.
