# Data types

| Type | Spellings | Stored as | Key |
|---|---|---|---|
| 8–64-bit signed integer | `TINYINT`, `SMALLINT`, `INT`/`INTEGER`, `BIGINT` | 1, 2, 4, 8 bytes | yes |
| 8–64-bit unsigned integer | `TINYINT UNSIGNED`, `SMALLINT UNSIGNED`, `INT UNSIGNED`/`INTEGER UNSIGNED`/`UNSIGNED INTEGER`, `BIGINT UNSIGNED` | 1, 2, 4, 8 bytes | yes |
| 128-bit integer | `HUGEINT`/`INT128`, `UHUGEINT`/`UINT128` | 16 bytes | yes |
| Auto-numbered integer | `SMALLSERIAL`, `SERIAL`, `BIGSERIAL` (also `SERIAL2`, `SERIAL4`, `SERIAL8`) | 2, 4, 8 bytes | yes |
| Fixed point | `DECIMAL(p, s)`, `NUMERIC(p, s)`, `DEC(p, s)`, `p` ≤ 18 | 8 bytes, scaled by 10<sup>s</sup> | yes |
| Boolean | `BOOLEAN`, `BOOL` | 1 byte | yes |
| Date | `DATE` | days since 1970-01-01 | yes |
| Timestamp | `TIMESTAMP`, `TIMESTAMP WITHOUT TIME ZONE`, `TIMESTAMP_NTZ`, `DATETIME` | microseconds since 1970-01-01, no time zone | yes |
| UUID | `UUID` | 16 bytes | yes |
| Floating point | `FLOAT`/`REAL` (32-bit), `DOUBLE`/`DOUBLE PRECISION` (64-bit); `FLOAT(p)` is 32-bit for `p` ≤ 24 and 64-bit for 25 ≤ `p` ≤ 53 | 4, 8 bytes | no |
| Text | `TEXT`, `VARCHAR(n)`, `CHAR(n)` | UTF-8 | no |
| Bytes | `BLOB`, `BYTEA` | bytes | no |

"Key" says whether the type can be a primary-key, `UNIQUE` or indexed column;
see [Keys and identity](../concepts/keys.md).

```sql
CREATE TABLE payments (
    id      BIGSERIAL PRIMARY KEY,
    account UUID NOT NULL,
    amount  DECIMAL(12, 2) NOT NULL,
    paid_at TIMESTAMP,
    settled BOOLEAN,
    memo    TEXT
);
INSERT INTO payments (account, amount, paid_at, settled, memo)
    VALUES ('6f1c1a8e-3b8e-4c47-9d1e-2f0b6f9a1c2d', 12.50, '2026-11-26 10:30:00', true, 'rent');
SELECT * FROM payments;
```

## Notes

- **Length limits.** `VARCHAR(n)` and `CHAR(n)` accept the length and do not
  enforce it; they are `TEXT`.
- **`DECIMAL`.** The value is a 64-bit integer counting units of
  10<sup>-s</sup>, so `p` is at most 18. `p` is not enforced: a value is bounded
  only by what 64 bits hold at scale `s`; arithmetic whose result does not fit
  is an error ([Functions](functions.md#operators)). `DECIMAL` needs an explicit
  precision; `DECIMAL(p)` has scale 0. Two `DECIMAL`s of different scales, or
  a `DECIMAL` and an integer, are compared, joined on and combined by `UNION`,
  `INTERSECT` or `EXCEPT` exactly, at the finer of the two scales; a value that
  does not fit at that scale is an error, as in a cast.
- **`TIMESTAMP`** carries no time zone; store UTC.
- **`SERIAL`** columns are always numbered by the server: an `INSERT` leaves
  them out, and one that supplies a value is refused. A `SERIAL` column must
  be the table's single-column primary key, so a table has at most one.
- **Literals.** Dates, timestamps and UUIDs are written as strings
  (`'2026-11-26'`, `'2026-11-26 10:30:00'`); `TRUE` and `FALSE` are booleans.
  An integer is an `INT` where it fits one and a `BIGINT` otherwise, as in
  PostgreSQL. A number with a decimal point or an exponent is a `DECIMAL` at
  the scale it is written with, as in PostgreSQL: `0.1` has scale 1, `1.50` scale 2,
  `1.5e-3` scale 4 and `1e3` scale 0, so `3 * 0.1` is exactly `0.3`. A number
  with more than 18 fractional digits, or too large for 64 bits at its scale,
  is a `DOUBLE`; write `CAST(0.1 AS DOUBLE)` for a float constant.
- **128-bit types.** `UUID`, `HUGEINT` and `UHUGEINT` columns cannot yet be
  used in an expression; see [Limitations](limitations.md#expressions) for
  what they do support.

Types gnitz does not have: `TIME`, `INTERVAL` (write durations as
microseconds), arrays, JSON, `TIMESTAMP WITH TIME ZONE`, enums and user-defined types.
