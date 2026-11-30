use super::*;
use crate::access::bound_and_predicate;
use crate::dml::plan_write;
use crate::test_support::Cell::{self, F64, Int, Null, Str};
use crate::test_support::{
    TestCatalog, assert_rejects, batch_of, bind_where, catalog, col, keyed_batch, ncol, parse_stmt, pk_schema, rel,
    rows_of, table,
};
use gnitz_wire::{ColType, ReadBound, RelClass, TypeCode};
use std::sync::Arc;

/// | name | shape |
/// |---|---|
/// | `t` | `(id PK, v NOT NULL, s TEXT)` |
/// | `f` | `(id PK, f DOUBLE)` |
/// | `c` | `(a U64, b U16, v)` with `PRIMARY KEY (b, a)` — the PK list against schema order |
/// | `h` | `(id PK, gone, v)`, `gone` a dropped (hidden) column |
/// | `sr` | `(id SMALLINT SERIAL PK, name TEXT)` |
/// | `st` | a stream `(id PK, v)` |
/// | `vw` | a view `(id PK, v)` |
/// | `sys` | a system table `(id PK, v)` |
/// | `n` | `(id PK, i TINYINT, d DECIMAL(18, 2))` |
fn cat() -> TestCatalog {
    let i = TypeCode::I64;
    let idv = || vec![col("id", i), ncol("v", i)];
    let mut sr = table(
        5,
        vec![col("id", TypeCode::I16), ncol("name", TypeCode::String)],
        vec![0],
    );
    Arc::get_mut(&mut sr).expect("just built").serial = true;
    catalog(vec![
        (
            "t",
            table(1, vec![col("id", i), col("v", i), ncol("s", TypeCode::String)], vec![0]),
        ),
        ("f", table(2, vec![col("id", i), ncol("f", TypeCode::F64)], vec![0])),
        (
            "c",
            table(
                3,
                vec![col("a", TypeCode::U64), col("b", TypeCode::U16), ncol("v", i)],
                vec![1, 0],
            ),
        ),
        (
            "h",
            table(4, vec![col("id", i), col("gone", i).hidden(), ncol("v", i)], vec![0]),
        ),
        ("sr", sr),
        ("st", rel(6, RelClass::Stream, idv(), vec![0], vec![])),
        ("vw", rel(7, RelClass::View, idv(), vec![0], vec![])),
        ("sys", rel(8, RelClass::Catalog, idv(), vec![0], vec![])),
        (
            "n",
            table(
                9,
                vec![col("id", i), ncol("i", TypeCode::I8), ncol("d", ColType::decimal(2))],
                vec![0],
            ),
        ),
    ])
}

fn insert(cat: &dyn Catalog, sql: &str) -> Result<WritePlan, GnitzSqlError> {
    plan_write(&parse_stmt(sql), cat, false)
}

/// The VALUES rows an INSERT plan writes.
fn rows(plan: &WritePlan) -> &ZSetBatch {
    match &plan.write {
        Write::Insert { rows, .. } | Write::Upsert { rows, .. } => rows,
        _ => panic!("not an INSERT plan"),
    }
}

/// Each row's key as its native value.
fn keys(b: &ZSetBatch) -> Vec<u128> {
    (0..b.len()).map(|r| b.pk(r)).collect()
}

/// A column list names which column each value lands in, in any order and case; a
/// column it leaves out is NULL, a dropped column takes a filler, and a SERIAL
/// key is left for execute to stamp. `ROW(…)`, the singular `VALUE`, a unary
/// plus and a parenthesised literal spell the same row, and a signed NULL is the
/// NULL it spells, not a zero with the null bit clear.
#[test]
fn values_land_in_the_columns_the_list_names() {
    let cat = cat();
    let one = |cells: &[Cell<'static>]| vec![(cells.to_vec(), 1)];
    for (sql, want_keys, want_rows) in [
        ("INSERT INTO t VALUES (1, 2, 'x')", vec![1], one(&[Int(2), Str("x")])),
        (
            "INSERT INTO t (id, V, s) VALUES (1, 2, 'x')",
            vec![1],
            one(&[Int(2), Str("x")]),
        ),
        (
            "INSERT INTO t (s, v, id) VALUES ('x', 2, 1)",
            vec![1],
            one(&[Int(2), Str("x")]),
        ),
        ("INSERT INTO t (v, id) VALUES (2, 1)", vec![1], one(&[Int(2), Null])),
        ("INSERT INTO h VALUES (1, 5)", vec![1], one(&[Int(0), Int(5)])),
        ("INSERT INTO t VALUES ROW(1, 2, 'x')", vec![1], one(&[Int(2), Str("x")])),
        ("INSERT INTO t VALUE (1, 2, 'x')", vec![1], one(&[Int(2), Str("x")])),
        (
            "INSERT INTO t VALUES (+1, (2), 'x'), ((3), +4, NULL)",
            vec![1, 3],
            vec![(vec![Int(2), Str("x")], 1), (vec![Int(4), Null], 1)],
        ),
        (
            "INSERT INTO h VALUES (1, +NULL), (2, -NULL)",
            vec![1, 2],
            vec![(vec![Int(0), Null], 1), (vec![Int(0), Null], 1)],
        ),
        ("INSERT INTO st VALUES (1, 5)", vec![1], one(&[Int(5)])),
        // A SERIAL key is reserved at execute: planned, it is 0, and ON CONFLICT
        // does not take two such rows for one key.
        ("INSERT INTO sr VALUES ('x')", vec![0], one(&[Str("x")])),
        ("INSERT INTO sr (name) VALUES ('x')", vec![0], one(&[Str("x")])),
        (
            "INSERT INTO sr VALUES ('x'), ('y') ON CONFLICT DO NOTHING",
            vec![0, 0],
            vec![(vec![Str("x")], 1), (vec![Str("y")], 1)],
        ),
    ] {
        let plan = insert(&cat, sql).unwrap_or_else(|e| panic!("`{sql}`: {e:?}"));
        assert_eq!(keys(rows(&plan)), want_keys, "`{sql}`");
        assert_eq!(rows_of(rows(&plan)), want_rows, "`{sql}`");
    }
}

/// A cast of a constant is assigned into its column as a computed value is, so
/// INSERT and UPDATE SET store one value for it: a float rounded half to even
/// into an integer, into a DECIMAL at its scale, and refused where the column's
/// type holds no value of it.
#[test]
fn a_cast_constant_is_assigned_as_a_computed_value_is() {
    let cat = cat();
    for (cells, want) in [
        ("CAST(2.5 AS DOUBLE), NULL", Ok([Int(2), Null])),
        ("CAST(3.5 AS DOUBLE), NULL", Ok([Int(4), Null])),
        ("CAST(-2.5 AS DOUBLE), CAST(2.5 AS DOUBLE)", Ok([Int(-2), Int(250)])),
        (
            "CAST(300 AS SMALLINT), NULL",
            Err("column 'i': TINYINT value out of range: 300"),
        ),
        (
            "CAST(127.5 AS DOUBLE), NULL",
            Err("column 'i': TINYINT value out of range: 127.5"),
        ),
        (
            "CAST('NaN' AS DOUBLE), NULL",
            Err("column 'i': TINYINT value out of range: NaN"),
        ),
        (
            "NULL, CAST('NaN' AS DOUBLE)",
            Err("column 'd': DECIMAL(18, 2) value out of range: NaN"),
        ),
    ] {
        let sql = format!("INSERT INTO n VALUES (1, {cells})");
        match (insert(&cat, &sql), want) {
            (Ok(plan), Ok(want)) => assert_eq!(rows_of(rows(&plan)), vec![(want.to_vec(), 1)], "`{sql}`"),
            (Err(e), Err(want)) => assert!(e.to_string().contains(want), "`{sql}`: {e}"),
            (got, want) => panic!(
                "`{sql}`: {:?} where {want:?} was due",
                got.map(|p| format!("{:?}", rows_of(rows(&p))))
            ),
        }
    }
}

/// A written key packs its columns in PK-list order, whatever order the schema,
/// the column list or a conflict target has them in.
#[test]
fn a_written_key_packs_in_pk_list_order() {
    let cat = cat();
    for sql in [
        "INSERT INTO c VALUES (1, 2, 99)",
        "INSERT INTO c (v, b, a) VALUES (99, 2, 1)",
        "INSERT INTO c VALUES (1, 2, 99) ON CONFLICT (a, b) DO NOTHING",
    ] {
        let plan = insert(&cat, sql).unwrap_or_else(|e| panic!("`{sql}`: {e:?}"));
        assert_eq!(rows(&plan).view().pk(), [0, 2, 0, 0, 0, 0, 0, 0, 0, 1], "`{sql}`");
    }
}

/// The key an INSERT stores under a literal is the key `WHERE id = <literal>`
/// seeks, at every key type, and the one a list repeating it seeks.
#[test]
fn an_inserted_key_is_the_key_its_literal_seeks() {
    use TypeCode::*;
    for (tc, lit) in [
        (I8, "-1"),
        (I16, "-1"),
        (I32, "-1"),
        (I64, "-1"),
        (I64, "-9223372036854775808"),
        (U16, "65535"),
        (U32, "4294967295"),
        (U64, "18446744073709551615"),
        // `-0` names the value `0`, so an unsigned column takes it.
        (U128, "-0"),
        (UUID, "-0"),
        (UUID, "'550e8400-e29b-41d4-a716-446655440000'"),
    ] {
        let s = pk_schema(tc);
        let cat = catalog(vec![("t", table(1, s.columns().to_vec(), vec![0]))]);
        let plan =
            insert(&cat, &format!("INSERT INTO t VALUES ({lit}, 0)")).unwrap_or_else(|e| panic!("{tc:?}: {e:?}"));
        for pred in [format!("id = {lit}"), format!("id IN ({lit}, {lit})")] {
            let (bound, _) = bound_and_predicate(&s, &bind_where(&pred, &s), &[]).unwrap();
            assert_eq!(bound, ReadBound::PkSet(rows(&plan).pk_keys()), "{tc:?}: {pred}");
        }
    }
}

/// A clause gnitz does not honour is named rather than dropped, as is a target
/// that cannot take the write and a row of the wrong shape.
#[test]
fn a_refused_insert_names_its_rule() {
    let cat = cat();
    for (sql, needle) in [
        // A VALUES row carries exactly one value per column, and only values the
        // writer evaluates — an unsupported one echoed as written.
        ("INSERT INTO t VALUES (2, 20)", "expects 3 value(s)"),
        ("INSERT INTO t VALUES (2, 20, 'b', 99)", "expects 3 value(s)"),
        (
            "INSERT INTO t VALUES (2, EXTRACT(YEAR FROM 2), 'b')",
            "EXTRACT(YEAR FROM 2)",
        ),
        ("INSERT INTO t VALUES (2, NULL, 'b')", "column 'v' violates NOT NULL"),
        ("INSERT INTO t (id, s) VALUES (2, 'b')", "column 'v' violates NOT NULL"),
        ("INSERT INTO t VALUES (NULL, 20, 'b')", "column 'id' violates NOT NULL"),
        // Refused before the merge reads it: an unvalidated NULL would be read
        // back as a real 0 and committed.
        (
            "INSERT INTO t VALUES (1, NULL, 'b') ON CONFLICT (id) DO UPDATE SET s = EXCLUDED.s",
            "column 'v' violates NOT NULL",
        ),
        ("INSERT INTO t DEFAULT VALUES", "without VALUES"),
        ("INSERT INTO t SELECT * FROM t", "only supports VALUES"),
        ("INSERT INTO t VALUES (2, 20, 'b') LIMIT 1", "LIMIT/OFFSET"),
        ("INSERT OR REPLACE INTO t VALUES (2, 20, 'b')", "OR (conflict clause)"),
        ("INSERT IGNORE INTO t VALUES (2, 20, 'b')", "IGNORE"),
        ("REPLACE INTO t VALUES (2, 20, 'b')", "REPLACE INTO"),
        // The column list: each name once, unqualified, visible; the key present.
        ("INSERT INTO t (id, nope) VALUES (1, 2)", "'nope' not found"),
        ("INSERT INTO t (id, ID) VALUES (1, 2)", "more than once"),
        ("INSERT INTO t (t.id) VALUES (1)", "simple identifier"),
        ("INSERT INTO t (v, s) VALUES (20, 'x')", "PK column 'id' missing"),
        ("INSERT INTO h (id, gone) VALUES (1, 2)", "'gone' not found"),
        // A SERIAL key is never written.
        ("INSERT INTO sr VALUES (1, 'x')", "SERIAL primary key is auto-assigned"),
        (
            "INSERT INTO sr (id, name) VALUES (1, 'x')",
            "cannot supply a value for a SERIAL column",
        ),
        // RETURNING binds as a SELECT list does, so it refuses what one refuses,
        // and it is not accepted beside ON CONFLICT.
        (
            "INSERT INTO t VALUES (2, 20, 'b') RETURNING * REPLACE (v + 1 AS v)",
            "REPLACE",
        ),
        (
            "INSERT INTO t VALUES (2, 20, 'b') ON CONFLICT (id) DO NOTHING RETURNING id",
            "ON CONFLICT: RETURNING",
        ),
        // A conflict target names exactly the primary key: not another column,
        // not more, not a prefix, not a constraint.
        (
            "INSERT INTO t VALUES (2, 20, 'b') ON CONFLICT (v) DO NOTHING",
            "primary key",
        ),
        (
            "INSERT INTO t VALUES (2, 20, 'b') ON CONFLICT (id, v) DO NOTHING",
            "primary key",
        ),
        (
            "INSERT INTO c VALUES (1, 1, 10) ON CONFLICT (a) DO NOTHING",
            "primary key",
        ),
        (
            "INSERT INTO c VALUES (1, 1, 10) ON CONFLICT (a, a) DO NOTHING",
            "primary key",
        ),
        (
            "INSERT INTO t VALUES (2, 20, 'b') ON CONFLICT (nope) DO NOTHING",
            "ON CONFLICT: column 'nope' not found",
        ),
        (
            "INSERT INTO t VALUES (2, 20, 'b') ON CONFLICT ON CONSTRAINT pk DO NOTHING",
            "ON CONSTRAINT",
        ),
        (
            "INSERT INTO t VALUES (2, 20, 'b') ON DUPLICATE KEY UPDATE v = 1",
            "ON DUPLICATE KEY UPDATE",
        ),
        // DO UPDATE takes a SET list without a WHERE, and changes each key once.
        (
            "INSERT INTO t VALUES (1, 20, 'b') ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v WHERE v > 5",
            "DO UPDATE: WHERE",
        ),
        (
            "INSERT INTO t VALUES (1, 20, 'b'), (1, 30, 'c') ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
            "second time",
        ),
        // A view and the catalog take no INSERT, a reserved name is refused before
        // the catalog is probed, and a stream holds no row to resolve a conflict
        // against.
        (
            "INSERT INTO sys VALUES (2, 20)",
            "'sys' is a system table; INSERT requires a base table or a stream",
        ),
        ("INSERT INTO vw VALUES (2, 20)", "is a view"),
        ("INSERT INTO _seg999999 VALUES (1, 1)", "cannot start with '_'"),
        (
            "INSERT INTO st VALUES (1, 2) ON CONFLICT (id) DO NOTHING",
            "is a stream",
        ),
    ] {
        assert_rejects(sql, insert(&cat, sql), needle);
    }
}

/// Inside a transaction an INSERT takes a base table only: the COMMIT would
/// refuse a stream's rows, so the statement is refused before it is buffered,
/// as a refusal only a transaction makes.
#[test]
fn an_insert_inside_a_transaction_refuses_a_stream() {
    let cat = cat();
    let in_txn = |sql: &str| plan_write(&parse_stmt(sql), &cat, true);
    let refused = in_txn("INSERT INTO st VALUES (1, 5)");
    assert!(refused.as_ref().is_err_and(GnitzSqlError::refused_in_transaction));
    assert_rejects(
        "a stream",
        refused,
        "'st' is a stream; INSERT inside a transaction requires a base table",
    );
    assert!(in_txn("INSERT INTO t VALUES (1, 20, 'b')").is_ok());
}

/// RETURNING a relation's own columns replies with the rows written, verbatim,
/// numbered by the list under the names it gives — wherever the key stands in the
/// relation.
#[test]
fn returning_a_relations_columns_replies_the_rows_written() {
    let i = TypeCode::I64;
    let cat = catalog(vec![
        ("m", table(1, vec![col("v", i), col("id", i)], vec![1])),
        ("k", table(2, vec![col("id", i), col("v", i)], vec![0])),
    ]);
    for (rel, list, names, key) in [
        ("m", "v, id", ["v", "id"], 1u32),
        ("m", "id, v", ["id", "v"], 0),
        ("m", "*", ["v", "id"], 1),
        ("k", "*", ["id", "v"], 0),
        ("k", "id AS a, v", ["a", "v"], 0),
        ("k", "v, id", ["v", "id"], 1),
    ] {
        let sql = format!("INSERT INTO {rel} (id, v) VALUES (1, 10) RETURNING {list}");
        let Write::Insert { rows, returning: Some(mut map), .. } = insert(&cat, &sql).unwrap().write else {
            panic!("`{sql}` has no map")
        };
        let out = map.apply(rows.clone()).expect("the map refuses nothing");
        assert_eq!(out, rows, "`{sql}`");
        let schema = out.schema();
        let got: Vec<&str> = schema.columns().iter().map(|c| &*c.name).collect();
        assert_eq!((got, schema.pk_cols()), (names.to_vec(), &[key][..]), "`{sql}`");
    }
}

/// ON CONFLICT pushes each VALUES row whose key nothing holds, and for a held
/// key nothing (DO NOTHING) or the held row rewritten by the SET list, which
/// reads `EXCLUDED` off the VALUES row that collided with it. `held` is the rows
/// under keys 1, 2, …; the VALUES run against that order, so each merge must find
/// its own incoming row.
#[test]
fn on_conflict_resolves_each_row_against_the_row_its_key_holds() {
    let cat = cat();
    /// `(sql, held rows, pushed keys, pushed rows)`.
    type Case<'a> = (&'a str, &'a [&'a [Cell<'a>]], Vec<u128>, &'a [&'a [Cell<'a>]]);
    let cases: &[Case] = &[
        // A repeated key's first row stands for it.
        (
            "INSERT INTO t VALUES (2, 20, 'n'), (3, 30, 'n'), (3, 31, 'dup'), (1, 10, 'n') ON CONFLICT DO NOTHING",
            &[&[Int(7), Null], &[Int(8), Null]],
            vec![3],
            &[&[Int(30), Str("n")]],
        ),
        (
            "INSERT INTO t VALUES (2, 200, 'b'), (3, 300, 'c'), (1, 100, 'a') ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
            &[&[Int(10), Str("x")], &[Int(20), Null]],
            vec![3, 1, 2],
            &[&[Int(300), Str("c")], &[Int(100), Str("x")], &[Int(200), Null]],
        ),
        (
            "INSERT INTO t VALUES (1, 100, 'a') ON CONFLICT (id) DO UPDATE SET v = t.v + 1, s = (excluded.s)",
            &[&[Int(10), Str("x")]],
            vec![1],
            &[&[Int(11), Str("a")]],
        ),
        // A float has no computed destination, so this is a copy.
        (
            "INSERT INTO f VALUES (1, 2.25) ON CONFLICT (id) DO UPDATE SET f = EXCLUDED.f",
            &[&[F64(1.5)]],
            vec![1],
            &[&[F64(2.25)]],
        ),
    ];
    for (sql, held, want_keys, want_rows) in cases {
        let WritePlan {
            target,
            write: Write::Upsert { rows, mut set },
        } = insert(&cat, sql).unwrap_or_else(|e| panic!("`{sql}`: {e:?}"))
        else {
            panic!("`{sql}` has no ON CONFLICT");
        };
        let schema = &target.schema;
        let out = resolve_conflicts(rows, batch_of(schema, held), set.as_deref_mut()).unwrap();
        assert_eq!(&keys(&out), want_keys, "`{sql}`");
        let want: Vec<_> = want_rows.iter().map(|cells| (cells.to_vec(), 1)).collect();
        assert_eq!(rows_of(&out), want, "`{sql}`");
    }
}

/// A read reply holding a key the statement did not read, or one key twice, is a
/// malformed reply: refused, never resolved as a conflict.
#[test]
fn on_conflict_refuses_a_reply_outside_the_read_keys() {
    let sql = "INSERT INTO t VALUES (1, 100, 'a') ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v";
    let WritePlan {
        target,
        write: Write::Upsert { rows, mut set },
    } = insert(&cat(), sql).unwrap()
    else {
        panic!("`{sql}` has no ON CONFLICT");
    };
    let schema = &target.schema;
    // Keys 1 and 2; key 2 was never read.
    let foreign = batch_of(schema, &[&[Int(10), Null], &[Int(20), Null]]);
    let twice = keyed_batch(schema, &[(&[1], 1, &[Int(10), Null]), (&[1], 1, &[Int(20), Null])]);
    for (held, what) in [(foreign, "a key that was not read"), (twice, "a key held twice")] {
        match resolve_conflicts(rows.clone(), held, set.as_deref_mut()) {
            Err(GnitzSqlError::Client(ClientError::Protocol(e))) => assert!(e.to_string().contains(what), "{e}"),
            other => panic!("{what}: {:?}", other.map(|b| b.len())),
        }
    }
}

/// A statement whose last SERIAL id passes the column type's maximum is refused;
/// one whose last id is the maximum is not.
#[test]
fn a_serial_id_past_the_type_maximum_is_exhausted() {
    let max = i16::MAX as u64;
    let schema = pk_schema(TypeCode::I16);
    assert_eq!(
        serial_keys(max - 1, 2, &schema).unwrap(),
        schema.pk_keys([[max as u128 - 1], [max as u128]]).as_bytes()
    );
    for (base, n, next) in [(max, 2, max + 1), (max + 5, 1, max + 5)] {
        assert_rejects(
            &format!("{n} from {base}"),
            serial_keys(base, n, &schema),
            &format!("exhausted: next value {next} "),
        );
    }
}
