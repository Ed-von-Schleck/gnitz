# Functions and operators

Every function here works in a plain `SELECT` and in a view body, and returns
`NULL` for a `NULL` argument, unless it says otherwise.

```sql
CREATE TABLE t (id INT PRIMARY KEY, x DOUBLE, n BIGINT, s TEXT, d DATE, ts TIMESTAMP);
INSERT INTO t VALUES (1, 2.5, 7, ' Hello ', '2026-11-26', '2026-11-26 10:30:00');
```

## Operators

| | |
|---|---|
| Arithmetic | `+`, `-`, `*`, `/`, `%` |
| Comparison | `=`, `<>`/`!=`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `IN (…)` |
| Logic | `AND`, `OR`, `NOT` |
| Null tests | `IS NULL`, `IS NOT NULL` |
| Text | `\|\|` (concatenation), `LIKE`, `ILIKE` |

Arithmetic on two integers has the smallest integer type that holds both
operands' ranges, as in PostgreSQL: `SMALLINT + INT` is an `INT`, and an
integer literal is an `INT` where it fits one, so `int_col + 1` is an `INT` too.
A result outside that type is an error (below); `CAST` an operand to `BIGINT`
to compute wider. Integer division truncates. A quotient with a `DECIMAL`
operand is a `DOUBLE`: `1 / 3.0` is 0.3333333333333333. Arithmetic between a
`DECIMAL` and a float is float arithmetic. `DATE + n` adds `n` days, and
subtracting two dates gives days; subtracting a timestamp or a date from a
timestamp gives microseconds.

```sql
SELECT n / 2, n % 3, d + 1, ts - d, s || '!', s ILIKE '%ell%' FROM t;
```

An expression that has no value for a row — a division by zero, an integer or
`DECIMAL` result outside its type's range, a cast of a value its target type
cannot hold — is an error, as in PostgreSQL. A plain `SELECT` that meets one
is refused, and so is an `INSERT` or `UPDATE`, which then writes nothing. In a
view the expression is `NULL` instead: a view is updated after the write that
changed it has been acknowledged, so no statement is left to refuse.

Only what a query evaluates counts: a `CASE` branch not taken raises nothing,
and neither does an `AND` that another operand makes false or an `OR` that
another makes true, whichever side that operand is on. PostgreSQL evaluates
the operands left to right, so it raises when the failing one comes first.

```sql,refused
SELECT n / 0 FROM t;
```

```text
division by zero
```

```sql
SELECT id, CASE WHEN n <> 0 THEN 100 / n END FROM t;
CREATE VIEW halves AS SELECT id, n / 0 AS q, n * 9223372036854775807 AS big FROM t;
```

## Conditionals

`CASE`, `COALESCE(a, b, …)`, `NULLIF(a, b)`, `IFNULL(a, b)` (also `NVL`),
`IF(condition, then, else)`, `GREATEST(a, b, …)`, `LEAST(a, b, …)`.
`GREATEST` and `LEAST` skip `NULL` arguments.

```sql
SELECT CASE WHEN n > 5 THEN 'big' ELSE 'small' END, COALESCE(NULL, n), IF(n > 1, 'y', 'n') FROM t;
```

## Numbers

`ABS`, `SIGN`, `CEIL`/`CEILING`, `FLOOR`, `ROUND(x)`, `ROUND(x, digits)`,
`TRUNC`, `MOD(a, b)`, `POWER(a, b)`/`POW`, `SQRT`, `EXP`, `LN`, `LOG` (base 10).
`ROUND` of a float rounds halves to even, and of a `DECIMAL` away from zero:
`ROUND(CAST(2.5 AS DOUBLE))` is 2, and `ROUND(2.5)`, whose argument is a
`DECIMAL`, is 3.

```sql
SELECT ROUND(x, 1), FLOOR(x), POWER(x, 2), MOD(n, 3) FROM t;
```

## Text

| Function | Result |
|---|---|
| `UPPER(s)`, `LOWER(s)` | `s` with its ASCII letters case-converted |
| `LENGTH(s)` (`CHAR_LENGTH`, `CHARACTER_LENGTH`), `OCTET_LENGTH(s)` | length in characters, in bytes |
| `TRIM(s)`, `LTRIM(s)`, `RTRIM(s)` | `s` without surrounding spaces |
| `SUBSTRING(s, start[, len])` (`SUBSTR`), `LEFT(s, n)`, `RIGHT(s, n)` | part of `s`; positions start at 1 |
| `STRPOS(s, sub)`, `POSITION(sub IN s)` | position of `sub` in `s`, 0 if absent |
| `REPLACE(s, from, to)` | `s` with every `from` replaced |
| `REVERSE(s)` | `s` backwards |
| `LPAD(s, n, fill)`, `RPAD(s, n, fill)` | `s` padded, or cut, to `n` characters |
| `SPLIT_PART(s, sep, i)` | the `i`-th field of `s` split at `sep` |
| `CONCAT(a, b, …)` | the arguments joined, `NULL`s skipped |

```sql
SELECT UPPER(TRIM(s)), SUBSTRING(s, 2, 3), SPLIT_PART('a,b,c', ',', 2) FROM t;
```

## Dates and times

`EXTRACT(field FROM t)` and `DATE_PART('field', t)` take `YEAR`, `QUARTER`,
`MONTH`, `WEEK` (also `ISOWEEK`), `DAY`, `DOY` (also `DAYOFYEAR`), `DOW` (also
`DAYOFWEEK`), `ISODOW`, `HOUR`, `MINUTE`, `SECOND` and `EPOCH`; `SECOND` and
`EPOCH` are whole seconds.
`DATE_TRUNC('unit', t)` rounds down to a `year`, `quarter`, `month`, `week`,
`day`, `hour`, `minute` or `second`.

```sql
SELECT EXTRACT(YEAR FROM d), DATE_PART('hour', ts), DATE_TRUNC('month', ts) FROM t;
```

`NOW()` and `CURRENT_TIMESTAMP` are allowed only in a view's `WHERE`; see
[Views](views.md#what-a-view-body-can-contain).

## Casts

A `CAST` of a number or a string to an integer or float type that cannot hold
the value is an error ([Operators](#operators)). Only a string literal casts to
`DATE`, `TIMESTAMP`, `BOOLEAN` or `DECIMAL`, not a text column, and an invalid
literal is an error. `TRY_CAST` and `SAFE_CAST` are the same as `CAST`: they
raise the same errors rather than returning `NULL`. A float cast to an integer
is rounded to the nearest integer, and a value halfway between two to the even
one: 2.5 becomes 2, 3.5 becomes 4 and -2.5 becomes -2. A `DECIMAL`, a
literal such as `2.5` included, is rounded half away from zero:
`CAST(2.5 AS INT)` is 3 and `CAST(-2.5 AS INT)` is -3.

```sql
SELECT CAST(n AS TEXT), CAST('12' AS BIGINT), TRY_CAST('12' AS BIGINT), CAST(ts AS DATE), CAST(x AS BIGINT) FROM t;
SELECT CAST(2.5 AS INT), CAST(0.1 AS DOUBLE), n * 0.1 FROM t;
```

## Aggregates

`COUNT(*)`, `COUNT(x)`, `COUNT(DISTINCT x)`, `SUM`, `MIN`, `MAX`, `AVG`,
`BOOL_AND`, `BOOL_OR`, each also as `DISTINCT`, over as many different
arguments as one query names. In a view they are maintained incrementally;
see [What a view costs](../concepts/cost.md#per-construct).

```sql
SELECT s, COUNT(DISTINCT n) AS values_of_n, COUNT(DISTINCT d) AS days, SUM(n) AS total FROM t GROUP BY s;
```

An aggregate, windowed or not, takes `FILTER (WHERE condition)`: it reads only
the rows the condition holds for, so where none does, `COUNT` is 0 and the
others are `NULL`.

```sql
CREATE VIEW by_sign AS
    SELECT s, COUNT(*) FILTER (WHERE n > 0) AS positive, SUM(n) FILTER (WHERE n < 0) AS debit
    FROM t GROUP BY s;
```

`SUM` of integers or `DECIMAL`s is exact; a total outside its type's range is
an error, as for any expression ([Operators](#operators)). `AVG` of integers or
`DECIMAL`s is a `DOUBLE`, and does not overflow. `SUM` and `AVG` of floating-point values depend on
the order rows are added in, so the last digits can differ between two
computations of the same data. Use `DECIMAL` or integers where exact totals
matter.

## Window functions

In a view body only: `ROW_NUMBER`, `RANK`, `DENSE_RANK`, and the aggregates
above, without `DISTINCT`, with `OVER (…)`. See [Views](views.md#what-a-view-body-can-contain).
