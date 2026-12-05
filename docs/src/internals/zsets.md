# Z-sets

This part of the documentation describes how gnitz computes and stores views.
It is written for contributors and for readers who want to know why gnitz
behaves as it does. You do not need it to use gnitz.

In gnitz every relation is a Z-set: tables, views, the changes to them, and the
batches the engine passes between operators. The engine stores Z-sets, computes
on them, and sends them to clients. Several things that hold in most databases
do not hold here:

| In most databases | In gnitz | |
|---|---|---|
| A row is present or absent | A row has an integer weight, which can be negative | [Weights](#weights) |
| A row is identified by its key | A row is identified by its key and all its other columns | [Identity](#identity) |
| A key is unique | A key is unique only in a table and in a grouped view; a change often repeats a key | [Keys](#keys) |
| A key is a typed tuple | A key is a byte string, compared byte by byte | [Keys](#keys) |
| Sorting by key brings equal rows together | Only sorting by key and then by the other columns does | [Consolidation](#consolidation) |
| A query is computed from the current state | Operators take changes and emit changes | [Incremental maintenance](incremental.md) |
| An aggregate folds over rows | An aggregate retracts its old value and adds its new one | [Incremental maintenance](incremental.md#non-linear-operators) |
| `EXCEPT` and outer joins need an anti-join | Both are computed from weights; there is no anti-join | [Incremental maintenance](incremental.md#set-operations) |

## Weights

A Z-set maps each row to an integer weight, the number of copies of that row.
Only finitely many rows have a weight other than zero. Two Z-sets are added by
adding the weights of each row, `(A + B)(x) = A(x) + B(x)`, and a Z-set is
negated by negating every weight. With these operations Z-sets form an abelian
group, which the DBSP results gnitz relies on assume. In particular, adding
the negation of a change undoes it.

A table holds each key at most once, at weight 1, whatever weights a client
sends. For each key a write touches, the write's last row for that key
decides. A positive weight replaces whatever the key held with that row, and a
negative weight removes the row the key held. The change a write makes, which
is what the table's views receive, is therefore `+1` for an insert, `-1` for a
delete, and one of each for an update. A
[stream](../concepts/relations.md#streams) holds no rows and passes each
pushed weight on as it is. In both, a row at weight 0 is no row.

Weights inside a view's computation can be negative; the change a delete makes
is one example. No table ever holds a negative weight, and some of the
planner's rules depend on that ([Set operations](incremental.md#set-operations)).
A view over a stream holds none either while each of the stream's
retractions matches a row the view received. One that does not leaves the
view's rows undefined, and may leave a negative weight in its store: every read
of the view still answers, and a grouping reads a group whose count is at or
below zero as having no rows.

## Identity

A row is identified by its key and all its other columns. Two rows with the
same key and different values are two elements of the Z-set, each with its own
weight. An update produces two such rows: the old one at `-1` and the new one
at `+1`. [Rows that repeat](../concepts/keys.md#rows-that-repeat) shows what
this means for a view.

## Keys

The engine sorts, routes and looks up rows by their key. A key is guaranteed
unique in two places only: in a table, where every write enforces it, and in a
grouped view, which holds one row per group. Elsewhere a key can repeat. A
change to a table can hold an old and a new row under one key, a join re-keys
its inputs by the join key, which many rows share, and a stream's key is not
unique at all. Operators must not assume that keys are unique.

A key column holds a fixed-width value stored as an integer, which covers the
integer types and types such as `UUID`, `DATE` and `DECIMAL`. It is never
`NULL`. Text, bytes and floats cannot be key columns, because two keys must
have equal bytes if and only if their values are equal. Floats break this:
`-0.0` and `0.0` are equal but have different bytes, and `NaN` has many bit
patterns. For the same reason the engine does not group or join by a float
column ([Keys and identity](../concepts/keys.md#which-columns-can-be-keys)).

A key is stored in an order-preserving encoding. Its columns are written in key
order, each big-endian, with the sign bit of signed columns flipped. Comparing
two encoded keys as unsigned bytes then gives the same order as comparing their
typed values. Ordered operations on keys are therefore plain byte comparisons,
and only the code that encodes and decodes keys knows the column types. The
encoding is one-to-one, so two keys are equal exactly when their bytes are.

A row's [worker](../ops/deployment.md#workers) is chosen by a hash of its
encoded key. For a table with `CLUSTER BY`, only a leading part of the key is
hashed.

A view's key can include hidden columns. These hold a key computed for a group,
or a key column of a source that the view does not select. Hidden columns are
part of the view's schema, but name resolution, `*` and the rows returned to
clients skip them. Routing, sorting and row identity treat them like any other
key column.

## Consolidation

Adding two Z-sets means concatenating their rows and then consolidating:
grouping equal rows, summing their weights, and dropping rows whose weight sums
to zero. Operators that do not need consolidated input pass rows on as they
receive them, so a batch inside the engine can hold the same row more than
once.

gnitz consolidates by sorting, because sorted runs can be merged many at a
time, read by range, and compacted. Rows are sorted by the bytes of their key,
then by their other columns in schema order, each column by the order of its
type. `NULL` sorts before every value, and floats are compared by a total
order in which `NaN` has a fixed place, so every input has one order.

Every merge and consolidation sorts by the key and then by the other columns.
Sorting by the key alone would leave rows that share a key but differ in
another column interleaved, so equal rows would not end up next to each other,
and their weights would be added to the wrong rows.
