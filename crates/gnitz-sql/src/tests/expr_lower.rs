use super::*;
use crate::test_support::Cell::{self, F64, Int, Null, Str};
use crate::test_support::{CMP, EXACT_CASES, assert_rejects, batch_of, bind_sql, holds, holds_exact, typed_schema};
use gnitz_expr::ScalarCell;
use gnitz_wire::TypeCode as T;

// Every expression here is SQL bound over `typed_schema`: `(pk, c1, c2, …)`, the
// payload columns nullable and of the types the test lists.

fn dec(scale: u8) -> ColType {
    ColType::decimal(scale)
}

/// `sql` lowered, or the error lowering refuses it with.
fn lower<Ty: Into<ColType> + Copy>(sql: &str, tys: &[Ty]) -> Result<LogicalProgram, GnitzSqlError> {
    let s = typed_schema(tys);
    compile_bound_expr_to_program(&bind_sql(sql, &s), s.columns())
}

/// `sql` lowered to its instructions. A register is its instruction's position.
fn instrs<Ty: Into<ColType> + Copy>(sql: &str, tys: &[Ty]) -> Vec<L> {
    lower(sql, tys)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .instrs()
        .to_vec()
}

/// Assert `sql` evaluates to `want` on each of `rows`, in the register class its
/// inferred type names: a float as its value, a string as its text.
#[track_caller]
fn assert_eval<'a, Ty: Into<ColType> + Copy, R: AsRef<[Cell<'a>]> + std::fmt::Debug>(
    sql: &str,
    tys: &[Ty],
    rows: &[R],
    want: &[Cell],
) {
    let s = typed_schema(tys);
    let bound = bind_sql(sql, &s);
    let ty = bound.infer_ty(s.columns()).tc;
    let mut ev = compile_scalar_evaluator(&bound, &s).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let b = batch_of(&s, rows);
    // A program's results are all of one class; a string's text is owned
    // here, since a `Cell` borrows it.
    let (mut got, mut texts) = (Vec::new(), Vec::new());
    ev.for_each(&b.view(), |cell| match cell {
        ScalarCell::Int(v) => {
            assert_ne!(ty, T::String, "{sql}: typed a string, computed a scalar");
            got.push(match v {
                None => Null,
                Some(v) if ty.is_float() => F64(f64::from_bits(v as u64)),
                Some(v) => Int(v),
            });
        }
        ScalarCell::Str(v) => {
            assert_eq!(ty, T::String, "{sql}: computed a string, typed {ty}");
            texts.push(v.map(|v| String::from_utf8(v.to_vec()).unwrap()));
        }
    })
    .expect("a scalar with no source refuses nothing");
    got.extend(texts.iter().map(|v| v.as_deref().map_or(Null, Str)));
    assert_eq!(got, want, "{sql} over {rows:?}");
}

/// [`assert_eval`] per row of `(sql, row, value)`.
#[track_caller]
fn check<Ty: Into<ColType> + Copy>(tys: &[Ty], rows: &[(&str, &[Cell], Cell)]) {
    for &(sql, row, want) in rows {
        assert_eval(sql, tys, &[row], &[want]);
    }
}

// ------------------------------------------------------------------
// What each form computes
// ------------------------------------------------------------------

/// A BOOLEAN is a condition as it stands and a number only through a CAST; the
/// IS tests answer a NULL definitely, and its text is `true` / `false`.
#[test]
fn the_boolean_forms_compute_their_values() {
    check(
        &[T::Bool, T::I64],
        &[
            ("c1 AND c2 > 1", &[Int(1), Int(5)], Int(1)),
            ("c1 AND c2 > 1", &[Null, Int(0)], Int(0)),
            ("NOT c1", &[Int(1), Int(0)], Int(0)),
            ("c1 = TRUE", &[Int(0), Int(0)], Int(0)),
            ("c1 = 'yes'", &[Int(1), Int(0)], Int(1)),
            ("c1 < TRUE", &[Int(0), Int(0)], Int(1)),
            ("c1 = (c2 > 1)", &[Int(0), Int(1)], Int(1)),
            ("c1 IS TRUE", &[Null, Int(0)], Int(0)),
            ("c1 IS NOT TRUE", &[Null, Int(0)], Int(1)),
            ("c1 IS FALSE", &[Int(0), Int(0)], Int(1)),
            ("c1 IS NOT FALSE", &[Null, Int(0)], Int(1)),
            ("c1 IS UNKNOWN", &[Null, Int(0)], Int(1)),
            ("c1 = NULL", &[Int(1), Int(0)], Null),
            ("COALESCE(c1, c2 = 0)", &[Null, Int(0)], Int(1)),
            ("CASE WHEN c1 THEN c2 ELSE -c2 END", &[Null, Int(3)], Int(-3)),
            // An integer is true where it is not zero; a BOOLEAN is 0 or 1.
            ("CAST(c2 AS BOOLEAN)", &[Null, Int(-7)], Int(1)),
            ("CAST(c2 AS BOOLEAN)", &[Null, Int(0)], Int(0)),
            ("CAST(c2 AS BOOLEAN)", &[Null, Null], Null),
            ("CAST(c1 AS INT) + c2", &[Int(1), Int(4)], Int(5)),
            ("CAST(c1 AS TEXT)", &[Int(1), Int(0)], Str("true")),
            ("CAST(c1 AS TEXT)", &[Int(0), Int(0)], Str("false")),
            ("CAST(c1 AS TEXT)", &[Null, Int(0)], Null),
            ("CONCAT('b=', c1)", &[Null, Int(0)], Str("b=")),
            ("CONCAT('b=', c1)", &[Int(0), Int(0)], Str("b=false")),
        ],
    );
}

/// The string functions, each argument in the position its signature names, and
/// the string channel's NULL rules: `||` propagates a NULL where CONCAT reads it
/// as the empty string and casts a number to text.
#[test]
fn the_string_forms_compute_their_values() {
    check(
        &[T::String, T::String],
        &[
            ("STRPOS(c1, c2)", &[Str("héllo"), Str("l")], Int(3)),
            ("POSITION(c2 IN c1)", &[Str("héllo"), Str("l")], Int(3)),
            ("REPLACE(c1, 'l', c2)", &[Str("hello"), Str("L")], Str("heLLo")),
            ("SPLIT_PART(c1, c2, 2)", &[Str("a,b"), Str(",")], Str("b")),
            ("c1 || c2", &[Str("a"), Str("b")], Str("ab")),
            ("c1 || c2", &[Str("a"), Null], Null),
            ("c1 < c2", &[Str("a"), Str("b")], Int(1)),
            ("UPPER(c1) = UPPER(c2)", &[Str("ab"), Str("AB")], Int(1)),
            ("'x' IN (c1, c2)", &[Str("a"), Str("x")], Int(1)),
            ("NULLIF(c1, c2)", &[Str("x"), Str("x")], Null),
            ("NULLIF(c1, c2)", &[Str("x"), Str("y")], Str("x")),
            // GREATEST and LEAST order strings by their bytes and skip a NULL.
            ("GREATEST(c1, c2)", &[Str("ab"), Str("b")], Str("b")),
            ("LEAST(c1, c2, 'aa')", &[Str("ab"), Str("b")], Str("aa")),
            ("GREATEST(c1, c2)", &[Null, Str("b")], Str("b")),
            ("LEAST(c1, c2)", &[Str("a"), Null], Str("a")),
            ("GREATEST(c1, c2)", &[Null, Null], Null),
            ("COALESCE(c1, c2)", &[Null, Str("y")], Str("y")),
        ],
    );
    // A NULL literal beside a string is a string NULL.
    check(
        &[T::String],
        &[
            ("c1 = NULL", &[Str("a")], Null),
            ("NULL = 'abc'", &[Str("a")], Null),
            ("UPPER(c1) <> NULL", &[Str("a")], Null),
            ("NULLIF(c1, NULL)", &[Str("a")], Str("a")),
            ("c1 IN ('a', NULL)", &[Str("a")], Int(1)),
            ("c1 IN ('a', NULL)", &[Str("b")], Null),
            ("c1 IS DISTINCT FROM NULL", &[Str("a")], Int(1)),
            ("c1 IS DISTINCT FROM NULL", &[Null], Int(0)),
            ("CAST(NULL AS VARCHAR) IS NULL", &[Str("a")], Int(1)),
        ],
    );
    check(
        &[T::String],
        &[
            ("LENGTH(c1)", &[Str("hé")], Int(2)),
            ("OCTET_LENGTH(c1)", &[Str("hé")], Int(3)),
            ("UPPER(c1)", &[Str("aB")], Str("AB")),
            ("LOWER(c1)", &[Str("aB")], Str("ab")),
            ("REVERSE(c1)", &[Str("ab")], Str("ba")),
            ("LEFT(c1, 2)", &[Str("abc")], Str("ab")),
            ("RIGHT(c1, 2)", &[Str("abc")], Str("bc")),
            ("LPAD(c1, 3, '*')", &[Str("a")], Str("**a")),
            ("RPAD(c1, 3, '*')", &[Str("a")], Str("a**")),
            ("SUBSTR(c1, 2)", &[Str("abc")], Str("bc")),
            ("SUBSTR(c1, 2, 1)", &[Str("abc")], Str("b")),
            ("TRIM(LEADING 'x' FROM c1)", &[Str("xax")], Str("ax")),
            ("TRIM(TRAILING 'x' FROM c1)", &[Str("xax")], Str("xa")),
            ("TRIM(BOTH 'x' FROM c1)", &[Str("xax")], Str("a")),
            ("c1 LIKE 'A%'", &[Str("ab")], Int(0)),
            ("c1 ILIKE 'A%'", &[Str("ab")], Int(1)),
            ("c1 NOT LIKE 'a%'", &[Str("ab")], Int(0)),
            ("UPPER(c1) LIKE 'A%'", &[Str("ab")], Int(1)),
            ("c1 LIKE 'a%'", &[Null], Null),
            ("c1 LIKE 'a%'", &[Str("ab")], Int(1)),
            ("c1 LIKE 'abc%'", &[Str("ab")], Int(0)),
            ("c1 LIKE '%'", &[Str("")], Int(1)),
            ("c1 LIKE 'ab'", &[Str("ab")], Int(1)),
            ("c1 LIKE 'ab'", &[Str("abc")], Int(0)),
            ("c1 NOT LIKE 'ab'", &[Str("abc")], Int(1)),
            ("c1 LIKE 'ab'", &[Null], Null),
            ("UPPER(c1) LIKE 'AB'", &[Str("ab")], Int(1)),
            ("c1 = 'ab'", &[Str("ab")], Int(1)),
            ("c1 IN ('a', 'b')", &[Str("b")], Int(1)),
            ("c1 || NULL", &[Str("a")], Null),
            ("CONCAT(c1, NULL, 1, 1.5)", &[Str("a")], Str("a11.5")),
            ("CONCAT(c1)", &[Null], Str("")),
            ("COALESCE(c1, 'dflt')", &[Null], Str("dflt")),
            ("CASE WHEN c1 = 'a' THEN 'x' ELSE c1 END", &[Str("a")], Str("x")),
            ("c1 IS NULL", &[Null], Int(1)),
            ("UPPER(c1) IS NOT NULL", &[Null], Int(0)),
            ("CAST(c1 AS BIGINT)", &[Str("42")], Int(42)),
            ("CAST(c1 AS DOUBLE)", &[Str("1.5")], F64(1.5)),
            ("CAST(c1 AS VARCHAR)", &[Str("x")], Str("x")),
        ],
    );
}

/// The numeric forms. An integer stays an integer through the rounding family —
/// a float detour would lose it past 2^53 — and lifts only where the result is a
/// float by definition.
#[test]
fn the_numeric_forms_compute_their_values() {
    let big = (1 << 53) + 1;
    check(
        &[T::I64],
        &[
            ("FLOOR(c1)", &[Int(big)], Int(big)),
            ("CEIL(c1)", &[Int(big)], Int(big)),
            ("ROUND(c1)", &[Int(big)], Int(big)),
            ("TRUNC(c1)", &[Int(big)], Int(big)),
            ("ROUND(c1, 2)", &[Int(big)], Int(big)),
            ("ROUND(c1, 15)", &[Int(big)], Int(big)),
            ("ROUND(c1, -2)", &[Int(1234)], F64(1200.0)),
            ("ABS(c1)", &[Int(-5)], Int(5)),
            ("-c1", &[Int(5)], Int(-5)),
            ("SIGN(c1)", &[Int(-5)], Int(-1)),
            ("SQRT(c1)", &[Int(16)], F64(4.0)),
            ("POWER(c1, 2)", &[Int(3)], F64(9.0)),
            ("c1 % 3", &[Int(7)], Int(1)),
            ("c1 / 0", &[Int(7)], Null),
            // CASE takes its first true branch, in the class its results blend to.
            (
                "CASE WHEN c1 > 0 THEN 1 WHEN c1 > 5 THEN 2 ELSE 3 END",
                &[Int(9)],
                Int(1),
            ),
            (
                "CASE WHEN c1 > 0 THEN 1 WHEN c1 > 5 THEN 2 ELSE 3 END",
                &[Int(-1)],
                Int(3),
            ),
            // A fractional literal is a DECIMAL, here at scale 1.
            ("CASE WHEN c1 > 0 THEN c1 ELSE 1.5 END", &[Int(2)], Int(20)),
            (
                "CASE WHEN c1 > 0 THEN c1 ELSE CAST(1.5 AS DOUBLE) END",
                &[Int(2)],
                F64(2.0),
            ),
            ("CASE WHEN c1 > 0 THEN 'pos' END", &[Int(-1)], Null),
            ("CASE WHEN c1 > 0 THEN NULL END", &[Int(1)], Null),
            ("GREATEST(c1, 1.5)", &[Int(1)], Int(15)),
            ("LEAST(c1, 3)", &[Int(5)], Int(3)),
            ("GREATEST(c1, NULL)", &[Int(1)], Int(1)),
            ("c1 IN (1, 2)", &[Int(2)], Int(1)),
            ("c1 IN (2, 1, 1, -1)", &[Int(-1)], Int(1)),
            ("c1 IN (1.5, 2)", &[Int(2)], Int(1)),
            ("c1 IN (1, 1e400)", &[Int(1)], Int(1)),
            ("c1 IN (1, 1e400)", &[Int(2)], Int(0)),
            // A list with no member among the operand's values holds on no row.
            ("c1 IN (1.5, 2.5)", &[Int(2)], Int(0)),
            ("c1 IN (1.5, 2.5)", &[Null], Null),
            ("(c1 + 1) IS NULL", &[Null], Int(1)),
            ("CAST(c1 AS FLOAT)", &[Int(16777217)], F64(16777216.0)),
            ("CAST(c1 AS DOUBLE)", &[Int(16777217)], F64(16777217.0)),
            ("CAST(c1 AS VARCHAR)", &[Int(-42)], Str("-42")),
            ("CAST(c1 AS TINYINT)", &[Int(5)], Int(5)),
            ("CAST(c1 AS TINYINT)", &[Int(300)], Null),
            // A typed string is a cast of its literal.
            ("CAST(NULL AS DATE)", &[Int(0)], Null),
            ("CAST(5 AS DATE)", &[Int(0)], Int(5)),
            ("DECIMAL(10,2) '1.5'", &[Int(0)], Int(150)),
            ("BIGINT '5'", &[Int(0)], Int(5)),
            // Two literals: the typed one is the operand.
            ("'2020-01-01' = DATE '2020-01-01'", &[Int(0)], Int(1)),
            // The elided cast keeps its U64 tracking, so the constant compares unsigned.
            ("CAST(5 AS BIGINT UNSIGNED) < 18446744073709551615", &[Int(0)], Int(1)),
        ],
    );
    check(
        &[T::F64],
        &[
            ("FLOOR(c1)", &[F64(1.5)], F64(1.0)),
            // A float tie rounds to even.
            ("ROUND(c1)", &[F64(2.5)], F64(2.0)),
            ("ROUND(c1)", &[F64(3.5)], F64(4.0)),
            ("ROUND(c1, 1)", &[F64(2.26)], F64(2.3)),
            ("ROUND(c1, -1)", &[F64(26.0)], F64(30.0)),
            // Scaled by multiplying by 100: dividing by 0.01 would give 0.23.
            ("ROUND(c1, 2)", &[F64(0.235)], F64(0.24)),
            ("ROUND(c1, 2)", &[F64(-0.235)], F64(-0.24)),
            ("SIGN(c1)", &[F64(-2.0)], F64(-1.0)),
            ("c1 > 0.5", &[F64(1.0)], Int(1)),
            ("c1 IN (1, 2)", &[F64(2.0)], Int(1)),
            // An integer constant is the float it spells, past any register's range.
            ("c1 < 18446744073709551615", &[F64(1e19)], Int(1)),
            ("c1 < 100000000000000000000", &[F64(1e19)], Int(1)),
            // A float casts to an integer rounded half to even.
            ("CAST(c1 AS INT)", &[F64(2.7)], Int(3)),
            ("CAST(c1 AS INT)", &[F64(2.5)], Int(2)),
            ("CAST(c1 AS INT)", &[F64(3.5)], Int(4)),
            ("CAST(c1 AS INT)", &[F64(-2.5)], Int(-2)),
            ("CAST(c1 AS INT)", &[F64(-2.7)], Int(-3)),
            ("CAST(c1 AS BIGINT UNSIGNED)", &[F64(-0.5)], Int(0)),
            ("CAST(c1 AS TINYINT)", &[F64(127.5)], Null),
            ("CAST(c1 AS VARCHAR)", &[F64(1.5)], Str("1.5")),
            ("CAST(c1 AS DECIMAL(10, 2))", &[F64(2.675)], Int(268)),
        ],
    );
    // Integer arithmetic is typed at its operands' join, as in PostgreSQL, and
    // has no value outside it: INT + INT overflows at INT, an integer literal
    // is an INT, and BIGINT arithmetic over an INT does not.
    let (imax, imin) = (i128::from(i32::MAX), i128::from(i32::MIN));
    check(
        &[T::I32],
        &[
            ("c1 + 1", &[Int(5)], Int(6)),
            ("c1 + 1", &[Int(imax)], Null),
            ("c1 * 2", &[Int(imin)], Null),
            ("c1 - 1", &[Int(imin)], Null),
            ("-c1", &[Int(imin)], Null),
            ("ABS(c1)", &[Int(imin)], Null),
            ("c1 / -1", &[Int(imin)], Null),
            ("c1 % -1", &[Int(imin)], Int(0)),
            ("CAST(c1 AS BIGINT) + 1", &[Int(imax)], Int(imax + 1)),
            ("-CAST(c1 AS BIGINT)", &[Int(imin)], Int(-imin)),
            ("CAST(c1 AS SMALLINT) * 2", &[Int(32767)], Int(65534)),
            ("CAST(c1 AS SMALLINT) * CAST(2 AS SMALLINT)", &[Int(32767)], Null),
            ("CASE WHEN c1 > 0 THEN c1 ELSE 0 END + 1", &[Int(imax)], Null),
        ],
    );
    // A negation keeps its operand's type, so one of an unsigned value other
    // than 0 has none — as a U64's never had.
    check(
        &[T::U32],
        &[
            ("-c1", &[Int(5)], Null),
            ("-c1", &[Int(0)], Int(0)),
            ("ABS(-CAST(c1 AS BIGINT))", &[Int(5)], Int(5)),
            ("c1 - 6", &[Int(5)], Int(-1)),
            ("c1 - CAST(6 AS INT UNSIGNED)", &[Int(5)], Null),
            ("c1 + 1", &[Int(i128::from(u32::MAX))], Int(i128::from(u32::MAX) + 1)),
            ("c1 + c1", &[Int(i128::from(u32::MAX))], Null),
        ],
    );
    // A DECIMAL is an i64, so a U64 at or above 2^63 has none; a U64 that
    // fits is read signed beside a signed operand.
    check(
        &[T::U64],
        &[
            ("CAST(c1 AS DECIMAL(10, 1))", &[Int(1 << 63)], Null),
            ("CAST(5 AS BIGINT UNSIGNED) - 7.5", &[Int(0)], Int(-25)),
            (
                "DATE '1970-01-03' - CAST(c1 % 10 AS BIGINT UNSIGNED)",
                &[Int(5)],
                Int(-3),
            ),
        ],
    );
}

/// The calendar reads a DATE in days and a TIMESTAMP in microseconds, and the
/// two meet at TIMESTAMP: in a comparison, a difference and a CASE.
#[test]
fn the_temporal_forms_compute_their_values() {
    let day = i128::from(gnitz_wire::MICROS_PER_DAY);
    check(
        &[T::Date],
        &[
            ("EXTRACT(YEAR FROM c1)", &[Int(18262)], Int(2020)),
            ("CAST(c1 AS TIMESTAMP)", &[Int(18262)], Int(18262 * day)),
            // DATE ± days outside DATE's range is NULL wherever it is read.
            ("c1 + 1", &[Int(0)], Int(1)),
            ("c1 + 3000000000", &[Int(0)], Null),
            ("c1 + 3000000000 > c1", &[Int(0)], Null),
            ("EXTRACT(YEAR FROM c1 + 3000000000)", &[Int(0)], Null),
            ("(c1 + 1) IN (2147483648, 5)", &[Int(2147483647)], Null),
            ("CAST(c1 + 1 AS DATE) IN (2147483648, 5)", &[Int(2147483647)], Null),
            ("CAST(c1 + 1 AS DATE) = 2147483648", &[Int(2147483647)], Null),
            ("CAST(c1 + 1 AS DATE) = 2147483648", &[Int(5)], Int(0)),
            // An integer blended into a DATE is range-checked into it.
            ("COALESCE(c1, 3000000000) = 3000000000", &[Null], Null),
            ("COALESCE(c1, 5) = 5", &[Null], Int(1)),
            // A DATE's text is its calendar date, never its day count.
            ("CAST(c1 AS TEXT)", &[Int(19723)], Str("2024-01-01")),
            ("CAST(c1 + 1 AS VARCHAR)", &[Int(19723)], Str("2024-01-02")),
            ("CONCAT('d=', c1)", &[Int(19723)], Str("d=2024-01-01")),
            ("CAST(DATE '2024-01-01' AS TEXT)", &[Null], Str("2024-01-01")),
            ("CAST(DATE '-0001-01-01' AS TEXT)", &[Null], Str("-001-01-01")),
        ],
    );
    // A DATE brought to a TIMESTAMP is its day count in microseconds, which a
    // narrowing CAST checks.
    check(
        &[T::I8],
        &[(
            "CAST((DATE '2020-01-01' + c1) - TIMESTAMP '1970-01-01 00:00:00.018262' AS SMALLINT)",
            &[Int(0)],
            Null,
        )],
    );
    check(
        &[T::Timestamp],
        &[
            ("EXTRACT(YEAR FROM c1)", &[Int(18262 * day)], Int(2020)),
            ("CAST(c1 AS DATE)", &[Int(18262 * day + 5)], Int(18262)),
            ("DATE_TRUNC('day', c1)", &[Int(18262 * day + 5)], Int(18262 * day)),
            // The fraction is as long as it needs to be, and absent on a whole
            // second.
            (
                "CAST(c1 AS TEXT)",
                &[Int(19723 * day + day / 2 + 500_000)],
                Str("2024-01-01 12:00:00.5"),
            ),
            (
                "CAST(c1 AS TEXT)",
                &[Int(19723 * day + day / 2)],
                Str("2024-01-01 12:00:00"),
            ),
            ("CAST(c1 AS TEXT)", &[Int(-1)], Str("1969-12-31 23:59:59.999999")),
            (
                "CAST(TIMESTAMP '2024-01-01 12:00:00.5' AS TEXT)",
                &[Null],
                Str("2024-01-01 12:00:00.5"),
            ),
        ],
    );
    // d = day 10; ts = day 10 at midnight, and at noon.
    let tys = [T::Date, T::Timestamp, T::I64];
    let rows: [&[Cell]; 2] = [
        &[Int(10), Int(10 * day), Int(1)],
        &[Int(10), Int(10 * day + day / 2), Int(0)],
    ];
    for (sql, want) in [
        ("c1 = c2", [Int(1), Int(0)]),
        ("c1 > c2", [Int(0), Int(0)]),
        ("c1 < c2", [Int(0), Int(1)]),
        ("c2 - c1", [Int(0), Int(day / 2)]),
        (
            "CASE WHEN c3 = 1 THEN c1 ELSE c2 END",
            [Int(10 * day), Int(10 * day + day / 2)],
        ),
    ] {
        assert_eval(sql, &tys, &rows, &want);
    }
}

/// DECIMAL is integer arithmetic on the stored values: operands are brought to
/// the wider scale, a product keeps both, a literal is exact at the scale it
/// meets, and the rounding family rounds half away from zero.
#[test]
fn the_decimal_forms_compute_their_values() {
    // p = 1.25 at scale 2, q = 0.005 at scale 3, i = 3.
    let row: &[Cell] = &[Int(125), Int(5), Int(3)];
    check(
        &[dec(2), dec(3), T::I64.into()],
        &[
            ("c1 + c2", row, Int(1255)),
            ("c1 * c2", row, Int(625)),
            ("c1 * c3", row, Int(375)),
            ("c1 - 1", row, Int(25)),
            ("c1 + 0.1", row, Int(135)),
            ("c1 > c2", row, Int(1)),
            ("c1 / c2", row, F64(250.0)),
            // A longer literal widens the column, never rounds the literal.
            ("c1 = 1.250", row, Int(1)),
            ("c1 = 1.251", row, Int(0)),
            ("c1 IN (1.25, 2)", row, Int(1)),
            ("c1 IN (1.25, 2)", &[Int(200), Null, Null], Int(1)),
            ("c1 IN (1.25, 2)", &[Int(201), Null, Null], Int(0)),
            ("CAST(c3 AS DECIMAL(10, 2))", row, Int(300)),
            ("CAST(c2 AS DECIMAL(10, 2))", row, Int(1)),
            ("CAST(c2 AS DECIMAL(10, 2))", &[Null, Int(4), Null], Int(0)),
            ("CAST(c1 AS DECIMAL(10, 3))", row, Int(1250)),
            ("CAST(c1 AS BIGINT)", &[Int(150), Null, Null], Int(2)),
            ("CAST(c1 AS TINYINT)", &[Int(30000), Null, Null], Null),
            ("CAST(c1 AS DOUBLE)", row, F64(1.25)),
            ("CAST(c1 AS VARCHAR)", row, Str("1.25")),
            // The text keeps exactly the scale's digits, and every digit past
            // what an f64 holds.
            ("CAST(c1 AS TEXT)", &[Int(110), Null, Null], Str("1.10")),
            ("CAST(c1 AS TEXT)", &[Int(-5), Null, Null], Str("-0.05")),
            (
                "CAST(c1 AS TEXT)",
                &[Int(9_007_199_254_740_993), Null, Null],
                Str("90071992547409.93"),
            ),
            ("CONCAT('p=', c1)", &[Int(110), Null, Null], Str("p=1.10")),
            ("CAST(CAST(1.1 AS DECIMAL(10, 2)) AS TEXT)", row, Str("1.10")),
            ("CAST(CAST(c3 AS DECIMAL(12, 2)) AS TEXT)", row, Str("3.00")),
            ("CAST(1.005 AS DECIMAL(10, 2))", row, Int(101)),
            ("CAST('2.5' AS DECIMAL(10, 2))", row, Int(250)),
            // A fractional literal is a DECIMAL at its written scale, exact
            // against an integer and rounded half away from zero into one; a
            // quotient and a float operand are a float.
            ("c3 * 0.1", row, Int(3)),
            ("c3 + 0.10", row, Int(310)),
            ("c3 * 1e3", row, Int(3000)),
            ("CAST(2.5 AS INT)", row, Int(3)),
            ("CAST(-2.5 AS INT)", row, Int(-3)),
            ("CAST(c3 * 0.5 AS INT)", row, Int(2)),
            ("CAST(0.1 AS DOUBLE)", row, F64(0.1)),
            ("CAST(0.1 AS DOUBLE) * c3", row, F64(0.30000000000000004)),
            ("c3 / 3.0", row, F64(1.0)),
            ("CAST(0.10 AS TEXT)", row, Str("0.10")),
        ],
    );
    for (sql, v, want) in [
        ("ROUND(c1, 1)", 125, 13),
        ("ROUND(c1, 1)", -125, -13),
        ("ROUND(c1, 1)", 124, 12),
        ("ROUND(c1)", 150, 2),
        ("ROUND(c1)", -150, -2),
        ("FLOOR(c1)", -101, -2),
        ("FLOOR(c1)", 199, 1),
        ("CEIL(c1)", 101, 2),
        ("CEIL(c1)", -199, -1),
        ("TRUNC(c1)", -199, -1),
        ("ABS(c1)", -199, 199),
        ("-c1", 199, -199),
        ("SIGN(c1)", -199, -1),
    ] {
        assert_eval(sql, &[dec(2)], &[&[Int(v)]], &[Int(want)]);
    }
}

// ------------------------------------------------------------------
// Comparisons against the exact answer
// ------------------------------------------------------------------

/// Every operator in both operand orders, a column against each literal at and
/// past its edges, on each row: the VM's answer is the exact rational one, and a
/// NULL row stays NULL.
#[test]
fn a_column_against_a_literal_is_exact() {
    for &(ty, lits, rows) in EXACT_CASES {
        let table: Vec<[Cell; 1]> = rows.iter().map(|v| [v.map_or(Null, Int)]).collect();
        for lit in lits {
            for (op, conv, cmp) in CMP {
                let want: Vec<Cell> = rows
                    .iter()
                    .map(|x| x.map_or(Null, |x| Int(i128::from(holds_exact(ty, x, cmp, lit)))))
                    .collect();
                for sql in [format!("c1 {op} {lit}"), format!("{lit} {conv} c1")] {
                    assert_eval(&sql, &[ty], &table, &want);
                }
            }
        }
    }
}

/// A U64 and a signed operand each read with their own signedness.
#[test]
fn a_u64_and_a_signed_column_compare_exactly() {
    let top = i128::from(u64::MAX);
    let pairs = [(top, -1), (0, -1), (1, 1), (1 << 63, i128::from(i64::MAX)), (5, 7)];
    let rows = pairs.map(|(u, i)| [Int(u), Int(i)]);
    for (op, _, cmp) in CMP {
        let want = pairs.map(|(u, i)| Int(i128::from(holds(cmp, u, i))));
        assert_eval(&format!("c1 {op} c2"), &[T::U64, T::I64], &rows, &want);
    }
}

/// A signed operand of a result read unsigned is range-cast into it, and an
/// unsigned operand of temporal arithmetic into the signed domain: a value the
/// result cannot hold is NULL, never a misread.
#[test]
fn an_operand_takes_the_signedness_of_its_result() {
    let big = (1i128 << 63) + 5;
    // c1 = i, c2 = u.
    check(
        &[T::I64, T::U64],
        &[
            ("c1 / c2", &[Int(-6), Int(2)], Null),
            ("c1 / c2", &[Int(6), Int(2)], Int(3)),
            ("c2 / (2 * 3)", &[Int(0), Int(big)], Int(big / 6)),
            ("c2 % c1", &[Int(-7), Int(20)], Null),
            ("c2 % c1", &[Int(7), Int(big)], Int(big % 7)),
            ("GREATEST(c1, c2)", &[Int(-1), Int(5)], Int(5)),
            ("LEAST(c1, c2)", &[Int(-1), Int(5)], Int(5)),
            ("GREATEST(c1, c2)", &[Int(7), Int(big)], Int(big)),
            ("LEAST(c1, c2)", &[Int(7), Int(big)], Int(7)),
            ("GREATEST(-1, 1, c2)", &[Int(0), Int(0)], Int(1)),
            ("CASE WHEN c1 < 0 THEN c1 ELSE c2 END", &[Int(-3), Int(5)], Null),
            ("CASE WHEN c1 < 0 THEN c1 ELSE c2 END", &[Int(3), Int(big)], Int(big)),
            ("COALESCE(c2, 1 + 1)", &[Int(0), Int(big)], Int(big)),
            ("COALESCE(c2, 1 + 1)", &[Int(0), Null], Int(2)),
        ],
    );
    // c1 = d = 1960-01-01, c2 = u, c3 = d2.
    let d = i128::from(gnitz_wire::days_from_civil(1960, 1, 1));
    check(
        &[T::Date, T::U64, T::Date],
        &[
            ("(c1 + c2) < c3", &[Int(d), Int(10), Int(d + 13)], Int(1)),
            ("GREATEST(c1 + c2, c3)", &[Int(d), Int(10), Int(d + 13)], Int(d + 13)),
            ("GREATEST(c1 + c2, c3)", &[Int(d), Int(20), Int(d + 13)], Int(d + 20)),
            ("c1 + c2", &[Int(d), Int(big), Int(0)], Null),
        ],
    );
    // c1 = t1, c2 = t2, c3 = u.
    check(
        &[T::Timestamp, T::Timestamp, T::U64],
        &[
            ("(c1 - (c2 + c3)) / 1000", &[Int(0), Int(4000), Int(1000)], Int(-5)),
            ("SIGN(c1 - (c2 + c3))", &[Int(0), Int(4000), Int(1000)], Int(-1)),
        ],
    );
}

// ------------------------------------------------------------------
// Operand forms and the register file
// ------------------------------------------------------------------

/// An integer cast is elided where the operand's values all lie in the target
/// and the register keeps its signedness. A U32 value fits U64's domain, but the
/// engine reads a register as U64 only for a U64-typed load, so eliding
/// U32 -> U64 would leave the register signed while the client declares it U64
/// — flipping downstream compares and vacating a later range check.
#[test]
fn cast_elision_preserves_u64_tracking() {
    for (sql, emits) in [
        ("CAST(c1 AS BIGINT)", false),
        ("CAST(c2 AS BIGINT)", false),
        ("CAST(c1 AS INT)", false),
        ("CAST(c3 AS INT)", false),
        ("CAST(c1 AS TIMESTAMP)", false),
        ("CAST(c1 AS DATE)", false),
        ("CAST(c1 + 1 AS DATE)", true),
        ("CAST(CAST(c1 + 1 AS TINYINT) AS INT)", true),
        ("CAST(c4 AS BIGINT UNSIGNED)", false),
        ("CAST(c2 AS BIGINT UNSIGNED)", true),
        ("CAST(c3 AS BIGINT UNSIGNED)", true),
        ("CAST(c1 AS TINYINT)", true),
        ("CAST(c4 AS BIGINT)", true),
        ("CAST(-c1 AS INT)", true),
        ("CAST(NULL AS BIGINT)", false),
        ("CAST(NULL AS TINYINT)", false),
        ("CAST(5 AS INT)", false),
        ("CAST(5 AS BIGINT UNSIGNED)", true),
        ("CAST(300 AS TINYINT)", true),
    ] {
        let instrs = instrs(sql, &[T::I32, T::U32, T::I8, T::U64]);
        assert_eq!(
            instrs.iter().any(|i| matches!(i, L::IntCast { .. })),
            emits,
            "{sql}: {instrs:?}"
        );
    }
}

/// A string or BLOB column compares bytewise in every operand form: against a
/// literal on either side, another column, and a computed operand.
#[test]
fn a_string_comparison_holds_bytewise_in_every_form() {
    let pairs = [("a", "b"), ("b", "a"), ("ab", "ab"), ("", "a")];
    let rows = pairs.map(|(a, b)| [Str(a), Str(b)]);
    let want = |cmp, rhs: &dyn Fn(&str) -> &str| -> Vec<Cell> {
        pairs
            .iter()
            .map(|&(a, b)| Int(i128::from(holds(cmp, a.cmp(rhs(b)) as i128, 0))))
            .collect()
    };
    for (op, conv, cmp) in CMP {
        for ty in [T::String, T::Blob] {
            let tys = [ty, ty];
            assert_eval(&format!("c1 {op} c2"), &tys, &rows, &want(cmp, &|b| b));
            assert_eval(&format!("c1 {op} 'ab'"), &tys, &rows, &want(cmp, &|_| "ab"));
            assert_eval(&format!("'ab' {conv} c1"), &tys, &rows, &want(cmp, &|_| "ab"));
        }
        let upper = format!("UPPER(c1) {op} UPPER(c2)");
        assert_eval(&upper, &[T::String, T::String], &rows, &want(cmp, &|b| b));
    }
}

/// GREATEST/LEAST is a chain over the register file, which bounds its arity; an
/// integer IN list is no such chain, so its length is not bounded.
#[test]
fn the_register_file_bounds_greatest_and_no_integer_list() {
    let list = |n: usize| (0..n).map(|i| i.to_string()).collect::<Vec<_>>().join(", ");
    // Two registers an argument: a constant and an extremum.
    lower(&format!("GREATEST({})", list(64)), &[T::I64]).unwrap();
    assert_rejects(
        "GREATEST of 65",
        lower(&format!("GREATEST({})", list(65)), &[T::I64]),
        "reg",
    );
    lower(&format!("c1 IN ({})", list(500)), &[T::I64]).unwrap();
}

// ------------------------------------------------------------------
// What lowering refuses
// ------------------------------------------------------------------

/// Lowering reads each operand through the class its position needs, so a wrong
/// one is a SQL error naming the rule rather than an engine-side class mismatch.
#[test]
fn each_refused_form_names_its_rule() {
    let t = ColType::of;
    let q7 = "c2 * c2 * c2 * c2 * c2 * c2 * c2";
    let (q8, p15) = (format!("{q7} * c2"), ["c1"; 15].join(" * "));
    let (sum_q7, case_q7) = (format!("c1 + {q7}"), format!("CASE WHEN TRUE THEN c1 ELSE {q7} END"));
    for (sql, tys, needle) in [
        // A string in a numeric position.
        ("c1 + 1", vec![t(T::String)], "is not supported on a string operand"),
        // A BOOLEAN where a number is wanted, and a number where a BOOLEAN is.
        (
            "c1 + 1",
            vec![t(T::Bool)],
            "operator + is not supported on a BOOLEAN operand",
        ),
        ("c1 = 1", vec![t(T::Bool)], "comparison = between BOOLEAN and INT"),
        ("c1 IN (1, 0)", vec![t(T::Bool)], "comparison = between BOOLEAN and INT"),
        ("c1 = TRUE", vec![t(T::I64)], "comparison = between BIGINT and BOOLEAN"),
        (
            "c1 AND TRUE",
            vec![t(T::I64)],
            "column \"c1\" is BIGINT; a condition must be BOOLEAN",
        ),
        (
            "CASE WHEN c1 THEN 1 END",
            vec![t(T::I64)],
            "a condition must be BOOLEAN",
        ),
        (
            "CASE WHEN c1 THEN 1 ELSE TRUE END",
            vec![t(T::Bool)],
            "cannot mix INT with BOOLEAN",
        ),
        ("GREATEST(c1, 1)", vec![t(T::Bool)], "cannot mix BOOLEAN with INT"),
        ("ABS(c1)", vec![t(T::Bool)], "a numeric function takes a number"),
        (
            "ABS(c1)",
            vec![t(T::Date)],
            "is DATE; a numeric function takes a number",
        ),
        (
            "-c1",
            vec![t(T::Timestamp)],
            "is TIMESTAMP; a numeric function takes a number",
        ),
        ("SQRT(c1)", vec![t(T::Date)], "a numeric function takes a number"),
        ("LEFT('abc', c1)", vec![t(T::Date)], "must be an integer expression"),
        ("LPAD('a', c1)", vec![t(T::Timestamp)], "must be an integer expression"),
        ("LEFT('abc', c1)", vec![t(T::Bool)], "must be an integer expression"),
        ("c1 || 'x'", vec![t(T::Bool)], "is BOOLEAN; CAST it to use it as TEXT"),
        (
            "CAST(c1 AS DOUBLE)",
            vec![t(T::Bool)],
            "CAST of BOOLEAN to DOUBLE is not supported",
        ),
        (
            "CAST(c1 AS DATE)",
            vec![t(T::Bool)],
            "CAST of BOOLEAN to DATE is not supported",
        ),
        (
            "CAST(c1 AS BOOLEAN)",
            vec![t(T::F64)],
            "CAST of DOUBLE to BOOLEAN is not supported",
        ),
        (
            "CAST(c1 AS BOOLEAN)",
            vec![t(T::String)],
            "CAST of a string to BOOLEAN is supported for a literal only",
        ),
        (
            "c1 AND 'x'",
            vec![t(T::String)],
            "column \"c1\" is TEXT; a condition must be BOOLEAN",
        ),
        (
            "c1 OR 'x'",
            vec![t(T::String)],
            "column \"c1\" is TEXT; a condition must be BOOLEAN",
        ),
        (
            "NOT c1",
            vec![t(T::String)],
            "column \"c1\" is TEXT; a condition must be BOOLEAN",
        ),
        ("-c1", vec![t(T::String)], "column \"c1\" is a string"),
        ("ABS(c1)", vec![t(T::String)], "column \"c1\" is a string"),
        ("ROUND(c1, 2)", vec![t(T::String)], "column \"c1\" is a string"),
        ("GREATEST(c1, 1)", vec![t(T::String)], "cannot mix TEXT with INT"),
        (
            "SUBSTR(c1, c1)",
            vec![t(T::String)],
            "argument 2 must be an integer expression",
        ),
        // A comparison carries no implicit cast.
        ("c1 = 1", vec![t(T::String)], "needs both operands to be strings"),
        (
            "c1 > c2",
            vec![t(T::String), t(T::I64)],
            "needs both operands to be strings",
        ),
        // A number in a string position; only CONCAT casts one.
        ("c1 || 1", vec![t(T::String)], "expected a string value here"),
        (
            "REPLACE(c1, 2, 'b')",
            vec![t(T::String)],
            "expected a string value here",
        ),
        ("c1 LIKE 'a'", vec![t(T::I32)], "expected a string value here"),
        (
            "CASE WHEN TRUE THEN 'x' ELSE 0 END",
            vec![t(T::I64)],
            "cannot mix TEXT with INT",
        ),
        // A float in an integer position.
        (
            "LEFT(c1, 1.5)",
            vec![t(T::String)],
            "LEFT: argument 2 must be an integer expression",
        ),
        (
            "SUBSTR(c1, 2, 1.5)",
            vec![t(T::String)],
            "SUBSTRING: argument 3 must be an integer expression",
        ),
        // The types no register holds.
        (
            "LOWER(c1)",
            vec![t(T::Blob)],
            "column \"c1\" is BLOB; blob columns support only",
        ),
        (
            "c1 + 1",
            vec![t(T::U128)],
            "column \"c1\" is UHUGEINT; 128-bit columns cannot be used",
        ),
        (
            "c1 IN (1, 2)",
            vec![t(T::I128)],
            "column \"c1\" is HUGEINT; 128-bit columns cannot be used",
        ),
        (
            "GREATEST(c1, c1)",
            vec![t(T::UUID)],
            "column \"c1\" is UUID; 128-bit columns cannot be used",
        ),
        // Refused before typing, which would read the UUID as a BIGINT or blend
        // it with a string literal as a string.
        (
            "(c1 + 1) = 'x'",
            vec![t(T::UUID)],
            "column \"c1\" is UUID; 128-bit columns cannot be used",
        ),
        (
            "c1 = '00000000-0000-0000-0000-000000000001'",
            vec![t(T::UUID)],
            "column \"c1\" is UUID; 128-bit columns cannot be used",
        ),
        (
            "'00000000-0000-0000-0000-000000000001' < c1",
            vec![t(T::UUID)],
            "column \"c1\" is UUID; 128-bit columns cannot be used",
        ),
        ("CAST(c1 AS UUID)", vec![t(T::I64)], "CAST to UUID is not supported"),
        (
            "CAST(c1 AS UINT128)",
            vec![t(T::I64)],
            "CAST to UHUGEINT is not supported",
        ),
        (
            "UUID '00000000-0000-0000-0000-000000000001'",
            vec![t(T::I64)],
            "CAST to UUID is not supported",
        ),
        (
            "c1 + 18446744073709551616",
            vec![t(T::I64)],
            "integer literal 18446744073709551616 does not fit a 64-bit register",
        ),
        ("c1 % 1.5", vec![t(T::F64)], "float modulo not supported"),
        ("c1 % c2", vec![t(T::F32), t(T::F32)], "float modulo not supported"),
        // Temporal values: arithmetic outside the allow-list, a blend with another
        // type, and a string that is no literal.
        ("c1 * 2", vec![t(T::Date)], "not supported on a DATE/TIMESTAMP operand"),
        (
            "c1 / 1000000",
            vec![t(T::Timestamp)],
            "not supported on a DATE/TIMESTAMP operand",
        ),
        ("5 - c1", vec![t(T::Date)], "not supported on a DATE/TIMESTAMP operand"),
        ("c1 + c1", vec![t(T::Date)], "not supported on a DATE/TIMESTAMP operand"),
        (
            "c1 % 2",
            vec![t(T::Timestamp)],
            "not supported on a DATE/TIMESTAMP operand",
        ),
        (
            "c1 + 1.5",
            vec![t(T::Date)],
            "operator + between DATE and DECIMAL(18, 1)",
        ),
        ("c1 = 1.5", vec![t(T::Date)], "between DATE and DECIMAL(18, 1)"),
        (
            "CASE WHEN TRUE THEN c1 ELSE 1.5 END",
            vec![t(T::Date)],
            "cannot mix DATE with DECIMAL(18, 1)",
        ),
        (
            "CAST(c1 AS DATE)",
            vec![t(T::String)],
            "CAST of a string to DATE is supported for a literal only",
        ),
        (
            "CAST(c1 AS DECIMAL(5, 2))",
            vec![t(T::String)],
            "CAST of a string to DECIMAL(18, 2) is supported for a literal only",
        ),
        (
            "EXTRACT(YEAR FROM c1)",
            vec![t(T::I64)],
            "a calendar function takes a DATE or TIMESTAMP; column \"c1\" is BIGINT",
        ),
        // A string compared with an integer-stored column must spell a value of it.
        ("c1 = 'abc'", vec![dec(2)], "invalid DECIMAL(18, 2) literal: 'abc'"),
        ("c1 = 'abc'", vec![t(T::I64)], "invalid BIGINT literal: 'abc'"),
        (
            "c1 + c2",
            vec![dec(2), t(T::String)],
            "is not supported between a DECIMAL and a string",
        ),
        // A scale no register holds, through a product and through each blend
        // that would widen an operand to it.
        (&q8, vec![dec(2), dec(3)], "DECIMAL scale 24 exceeds 18"),
        // Past what the scale's own `u8` holds.
        (&p15, vec![dec(18)], "DECIMAL scale 255 exceeds 18"),
        (&sum_q7, vec![dec(2), dec(3)], "DECIMAL scale 21 exceeds 18"),
        (&case_q7, vec![dec(2), dec(3)], "DECIMAL scale 21 exceeds 18"),
    ] {
        assert_rejects(sql, lower(sql, &tys), needle);
    }
}

// ------------------------------------------------------------------
// The filter program and the wire predicate
// ------------------------------------------------------------------

/// A conjunct its connectives settle true over literals — the binder's fold of
/// `IS NOT NULL` on a NOT NULL column, say — is dropped wherever it sits, so it
/// costs no `BoolBinary` per row; nothing but such conjuncts is no program at
/// all. One they leave open or settle false keeps its program.
#[test]
fn a_filter_program_drops_the_conjuncts_settled_true() {
    let s = typed_schema(&[T::I64]);
    let p = bind_sql("c1 > 1", &s);
    let (t, f) = (BoundExpr::LitBool(true), BoundExpr::LitBool(false));
    let or = |a: &BoundExpr, b: &BoundExpr| BoundExpr::bin(a.clone(), BinOp::Or, b.clone());
    let and = |a: &BoundExpr, b: &BoundExpr| BoundExpr::bin(a.clone(), BinOp::And, b.clone());
    let not = |a: &BoundExpr| BoundExpr::Not(Box::new(a.clone()));
    let program = |conjuncts: &[&BoundExpr]| {
        compile_filter_program(conjuncts.iter().copied(), s.columns())
            .expect("lowers")
            .map(|p| p.instrs().to_vec())
    };
    let alone = program(&[&p]).expect("a program");
    assert_eq!(program(&[&t, &p, &t]), Some(alone));
    assert_eq!(program(&[&t, &t]), None);
    assert_eq!(program(&[]), None);
    assert_eq!(program(&[&f]), Some(vec![L::LoadConst { val: 0, unsigned: false }]));
    for dropped in [or(&p, &t), not(&and(&f, &p)), and(&t, &or(&t, &f))] {
        assert_eq!(program(&[&dropped]), None, "{dropped:?}");
    }
    for kept in [or(&f, &p), and(&p, &t), not(&t), and(&p, &f), or(&f, &f)] {
        assert!(program(&[&kept]).is_some(), "{kept:?}");
    }
}

/// Every conjunct is a boolean, a lone one included: a column on its own draws
/// the lowering's message rather than reaching the resolver, and so does one its
/// connectives settle true, which is dropped from the program and refused all the
/// same. An operand refused in itself reports that refusal, not the type it fell
/// back to.
#[test]
fn a_lone_conjunct_that_is_no_boolean_is_rejected_by_lowering() {
    let s = typed_schema(&[T::I64]);
    let settled = BoundExpr::bin(BoundExpr::LitBool(true), BinOp::Or, BoundExpr::ColRef(1));
    for (what, conjunct, needle) in [
        (
            "c1",
            BoundExpr::ColRef(1),
            "column \"c1\" is BIGINT; a condition must be BOOLEAN",
        ),
        (
            "TRUE OR c1",
            settled,
            "column \"c1\" is BIGINT; a condition must be BOOLEAN",
        ),
        (
            "c1 + 'x'",
            bind_sql("c1 + 'x'", &s),
            "is not supported on a string operand",
        ),
    ] {
        assert_rejects(what, compile_filter_program([&conjunct], s.columns()), needle);
    }
}
