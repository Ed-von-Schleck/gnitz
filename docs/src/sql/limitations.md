# Limitations and differences from PostgreSQL

gnitz follows PostgreSQL's semantics except where this page says otherwise.
The first section lists what gnitz computes differently. The rest lists what
it refuses today, beyond what the other pages say, and what to write instead;
the planner names each refused construct in its error.

```sql
CREATE TABLE customers (id BIGINT PRIMARY KEY, name TEXT, region TEXT);
CREATE TABLE orders (id BIGINT PRIMARY KEY, customer BIGINT, amount BIGINT);
```

## Differences from PostgreSQL

Each of these is described on the page it links to.

| | PostgreSQL | gnitz |
|---|---|---|
| A plain `SELECT` | Any query | Reads one relation; a join, set operation, subquery or window goes into a view ([Reading data](reads.md)) |
| An expression with no value in a view, such as a division by zero | An error | `NULL` ([Operators](functions.md#operators)) |
| `AND`, `OR` with an operand that has no value | An error when that operand is evaluated first | No error when the other operand decides it ([Operators](functions.md#operators)) |
| A quotient with a `DECIMAL` operand; `AVG` of integers or `DECIMAL`s | `NUMERIC` | `DOUBLE` ([Operators](functions.md#operators), [Aggregates](functions.md#aggregates)) |
| `UNIQUE` | Checked row by row, so a swap of two values is refused | Checked against the statement's result, so a swap is accepted ([`CREATE TABLE`](tables.md#create-table)) |
| A broken key, `UNIQUE` or foreign key inside a transaction | Fails its statement | Fails the `COMMIT`, as a `DEFERRABLE INITIALLY DEFERRED` constraint does; a duplicate key fails its `INSERT` while a savepoint is open ([Constraints](transactions.md#constraints)) |
| A `SELECT` inside a transaction | Sees the transaction's own writes | Sees them in a table, a `DELETE`'s `ON DELETE CASCADE` included; refused for a view over a table the transaction has written ([What a transaction sees](transactions.md#what-a-transaction-sees)) |
| Two transactions writing one row at once | The second waits for the first to end, then writes the row as the first left it | Neither waits: the one whose read of the row the other's commit follows fails its `COMMIT`, to be run again ([Conflicts](transactions.md#conflicts)) |
| `SELECT … FOR UPDATE` | Blocks another writer of a locked row until `COMMIT` | Blocks no one: a commit to a locked row refuses the `COMMIT`; one table, and no `FOR SHARE`, `NOWAIT` or `SKIP LOCKED` ([Locking rows](transactions.md#locking-rows)) |
| Several statements sent together, outside a transaction | One transaction | One transaction only when all are reads and writes, and none is one a transaction refuses; otherwise each is written as it runs ([Statements sent together](transactions.md#statements-sent-together)) |
| `VARCHAR(n)`, `CHAR(n)` | Enforce the length | Are `TEXT` ([Data types](types.md#notes)) |
| `DECIMAL` | Optional precision, enforced | Precision required, at most 18, not enforced ([Data types](types.md#notes)) |
| An `INSERT` naming a `SERIAL` column | Accepted | Refused ([Data types](types.md#notes)) |
| Subtracting timestamps | An `INTERVAL` | Microseconds ([Operators](functions.md#operators)) |
| `EXTRACT(SECOND …)`, `EXTRACT(EPOCH …)` | Fractional | Whole seconds ([Dates and times](functions.md#dates-and-times)) |
| `UPPER`, `LOWER` | By the locale | ASCII letters only ([Text](functions.md#text)) |
| Index names | Per schema | Global ([Indexes](tables.md#indexes)) |
| `ANALYZE` | Keeps statistics that later plans read; runs inside a transaction | Plans the views again at once and keeps nothing; refused inside a transaction ([Join order](../concepts/cost.md#join-order)) |

## Subqueries

**A subquery inside an `EXISTS` or `IN` subquery.** Put the inner one into a
view of its own and read that.

**A subquery outside the `WHERE` of a query with `GROUP BY` or aggregates.**
Aggregate in an inner view and read the subquery over it:

```sql,refused
CREATE VIEW busy_regions AS
    SELECT region, COUNT(*) AS n FROM customers GROUP BY region
    HAVING COUNT(*) > (SELECT COUNT(*) FROM orders);
```

```text
HAVING: a grouped query takes a subquery only in its WHERE; aggregate in an inner view and read the subquery over it
```

```sql
CREATE VIEW region_sizes AS SELECT region, COUNT(*) AS n FROM customers GROUP BY region;
CREATE VIEW busy_regions AS
    SELECT region, n FROM region_sizes WHERE n > (SELECT COUNT(*) FROM orders);
```

**A scalar subquery other than one aggregate.** `(SELECT SUM(…) FROM … WHERE
correlated)` works; a subquery returning a plain column does not. Write it as
a join.

**`NOT IN` over nullable columns.** SQL's `NOT IN` gives no rows at all once
the subquery holds a `NULL`, so gnitz requires both sides to be `NOT NULL`. Use
`NOT EXISTS` with an equality:

```sql,refused
CREATE VIEW idle AS SELECT id FROM customers WHERE id NOT IN (SELECT customer FROM orders);
```

```text
NOT IN (SELECT …) requires the outer operand and the subquery column to be NOT NULL (SQL's NULL semantics diverge from the anti-join otherwise); use NOT EXISTS with an explicit equality instead
```

```sql
CREATE VIEW idle AS
    SELECT id FROM customers c WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.customer = c.id);
```

**`ANY`/`ALL` over a nullable column.** A quantified comparison other than
`= ANY` (which is `IN`) and `<> ALL` (which is `NOT IN`) is computed from the
subquery's minimum and maximum, and a `NULL` in the set changes its answer in
a way those cannot show, so the subquery's column must be declared `NOT NULL`.
A `WHERE … IS NOT NULL` does not make it so:

```sql,refused
CREATE VIEW biggest AS
    SELECT id FROM customers WHERE id >= ALL (SELECT customer FROM orders);
```

```text
WHERE: an ANY/ALL subquery's column must be NOT NULL: a NULL in the set makes the comparison three-valued, which its MIN/MAX cannot show; declare the column NOT NULL
```

**The same name in a query and its subquery.** The planner does not let an
inner name shadow an outer one: give the same relation an alias in at least one
of them, and qualify a column name both of them have.

**`LATERAL` and `WITH RECURSIVE`** are not supported.

## Aggregates and windows

- **`DISTINCT` aggregates over different arguments** in one query, such as
  `COUNT(DISTINCT a)` beside `COUNT(DISTINCT b)`: compute each in a view of
  its own. A `FILTER` makes the argument a different one, so
  `COUNT(DISTINCT a)` beside `COUNT(DISTINCT a) FILTER (WHERE …)` is refused
  too.

```sql,refused
CREATE VIEW reach AS
    SELECT region, COUNT(DISTINCT name) AS names, COUNT(DISTINCT id) AS ids
    FROM customers GROUP BY region;
```

```text
DISTINCT aggregates: every DISTINCT aggregate of one query must read the same argument
```

- **`STRING_AGG`, `ARRAY_AGG`, percentiles, `STDDEV`, `VARIANCE`, `MEDIAN`**
  are not available.
- **`LAG`, `LEAD`, `NTILE`, `FIRST_VALUE`, `LAST_VALUE`, `NTH_VALUE`,
  `PERCENT_RANK`, `CUME_DIST`** are not available as window functions.

## Expressions

- **No regular expressions** (`SIMILAR TO`, `REGEXP_*`) and **no bitwise
  operators**.
- **No non-deterministic functions** (`RANDOM()`, `CURRENT_DATE`,
  `GEN_RANDOM_UUID()`, …) other than `NOW()` in a view's `WHERE`. Generate random values in the client.
- **128-bit columns** (`UUID`, `HUGEINT`, `UHUGEINT`) can be stored, selected,
  sorted, grouped by, joined on and used as keys and indexed, but not used in an
  expression. A plain `SELECT` still compares one with a value through its
  primary key or an index: an equality, a range or an `IN` list there reads the
  key, and needs no expression.

```sql
CREATE TABLE devices (id UUID PRIMARY KEY, owner UUID, label TEXT);
CREATE INDEX devices_by_owner ON devices (owner);
SELECT label FROM devices WHERE id = '6f1c1a8e-3b8e-4c47-9d1e-2f0b6f9a1c2d';
SELECT label FROM devices WHERE owner = '0b9e7f3a-1c2d-4e5f-8a9b-0c1d2e3f4a5b';
SELECT label FROM devices
    WHERE owner IN ('0b9e7f3a-1c2d-4e5f-8a9b-0c1d2e3f4a5b', '6f1c1a8e-3b8e-4c47-9d1e-2f0b6f9a1c2d');
```

```sql,refused
CREATE VIEW mine AS
    SELECT label FROM devices WHERE owner = '0b9e7f3a-1c2d-4e5f-8a9b-0c1d2e3f4a5b';
```

```text
column "owner" is UUID; 128-bit columns cannot be used in expressions (a plain SELECT compares one with a value through its primary key or an index)
```
