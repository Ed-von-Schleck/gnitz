//! The output schema a `CREATE VIEW` body compiles to — column names, hidden
//! key slots, nullability, type codes and the PK column set — planned with no
//! server against a hand-built catalog.

use gnitz_wire::{ColType, PK_LIST_MAX_COLS, RelClass, TypeCode};
use std::sync::Arc;

use super::*;

type Shape = Vec<(String, bool, bool)>;

/// `(name, hidden, nullable)` rows from string literals.
fn sh(cols: &[(&str, bool, bool)]) -> Shape {
    cols.iter().map(|&(n, h, nl)| (n.to_string(), h, nl)).collect()
}

/// The final view's PK column set.
fn pk(chain: &ViewBundle) -> Vec<u32> {
    final_view(chain).schema.pk_cols().to_vec()
}

/// The final view's output type codes, over [`shown_columns`].
fn types(chain: &ViewBundle) -> Vec<TypeCode> {
    shown_columns(chain).map(|c| c.ty.tc).collect()
}

// ── linear projection ────────────────────────────────────────────────────────

/// A view lists its columns in SELECT order over the full source PK: a
/// projected PK column sits at its SELECT slot, an omitted one rides hidden in
/// front, a duplicate reference is a payload copy, and a computed item is
/// named by its raw projection index, nullable only where its value can be NULL.
#[test]
fn a_view_lists_its_select_order_over_the_source_pk() {
    let i = TypeCode::I64;
    let s = TypeCode::String;
    let cat = catalog(vec![
        (
            "late",
            table(30, vec![ncol("name", s), ncol("age", i), col("id", i)], vec![2]),
        ),
        (
            "mid",
            table(31, vec![ncol("name", s), col("id", i), ncol("age", i)], vec![1]),
        ),
        ("tn", table(32, vec![col("id", i), ncol("name", s)], vec![0])),
        (
            "cab",
            table(33, vec![col("a", i), col("b", i), ncol("c", s)], vec![0, 1]),
        ),
        (
            "cabn",
            table(34, vec![col("a", i), col("b", i), col("c", i)], vec![0, 1]),
        ),
        ("tab", table(35, vec![col("id", i), col("a", i), col("b", i)], vec![0])),
    ]);
    let rows: &[(&str, Shape, &[u32])] = &[
        (
            "SELECT name, age, id FROM late",
            sh(&[("name", false, true), ("age", false, true), ("id", false, false)]),
            &[2],
        ),
        (
            "SELECT * FROM late",
            sh(&[("name", false, true), ("age", false, true), ("id", false, false)]),
            &[2],
        ),
        (
            "SELECT name, age, id FROM mid",
            sh(&[("name", false, true), ("age", false, true), ("id", false, false)]),
            &[2],
        ),
        (
            "SELECT id AS employee_id, name FROM tn",
            sh(&[("employee_id", false, false), ("name", false, true)]),
            &[0],
        ),
        (
            "SELECT t.id, t.name FROM tn AS t",
            sh(&[("id", false, false), ("name", false, true)]),
            &[0],
        ),
        (
            "SELECT (id), name FROM tn",
            sh(&[("id", false, false), ("name", false, true)]),
            &[0],
        ),
        (
            // A sum past `i64` is NULL.
            "SELECT id + 1, name FROM tn",
            sh(&[("id", true, false), ("_expr0", false, true), ("name", false, true)]),
            &[0],
        ),
        (
            "SELECT id, id AS id2, name FROM tn",
            sh(&[("id", false, false), ("id2", false, false), ("name", false, true)]),
            &[0],
        ),
        (
            "SELECT id, id AS id2 FROM tn",
            sh(&[("id", false, false), ("id2", false, false)]),
            &[0],
        ),
        (
            "SELECT b, c, a FROM cab",
            sh(&[("b", false, false), ("c", false, true), ("a", false, false)]),
            &[2, 0],
        ),
        (
            "SELECT a, b, c + 1 FROM cabn",
            sh(&[("a", false, false), ("b", false, false), ("_expr2", false, true)]),
            &[0, 1],
        ),
        (
            "SELECT c FROM cab",
            sh(&[("a", true, false), ("b", true, false), ("c", false, true)]),
            &[0, 1],
        ),
        (
            "SELECT (a), c FROM cab",
            sh(&[("b", true, false), ("a", false, false), ("c", false, true)]),
            &[1, 0],
        ),
        (
            "SELECT a + 1 AS x FROM tab",
            sh(&[("id", true, false), ("x", false, true)]),
            &[0],
        ),
        (
            "SELECT *, a + b FROM tab",
            sh(&[
                ("id", false, false),
                ("a", false, false),
                ("b", false, false),
                ("_expr1", false, true),
            ]),
            &[0],
        ),
    ];
    for (body, shape, pk_cols) in rows {
        let chain = view(&cat, body);
        assert_eq!(&output_shape(&chain), shape, "{body}");
        assert_eq!(&pk(&chain), pk_cols, "{body}");
    }
    // A computed item is declared in the type it computes, a fractional literal
    // as the DECIMAL it spells.
    assert_eq!(
        types(&view(&cat, "SELECT id, UPPER(name) AS u, age + 0.5 AS f FROM late")),
        [i, s, TypeCode::Decimal]
    );
    let shown = |body| shown_columns(&view(&cat, body)).map(|c| c.ty).collect::<Vec<_>>();
    assert_eq!(
        shown("SELECT id, 0.25 AS q, age * CAST(0.5 AS DOUBLE) AS f FROM late"),
        [ColType::of(i), ColType::decimal(2), ColType::of(TypeCode::F64)]
    );
}

/// A view over a compound-PK view inherits the compound PK.
#[test]
fn a_view_over_a_compound_pk_view_keeps_its_pk() {
    let i = TypeCode::I64;
    let cat = catalog(vec![(
        "base",
        table(
            30,
            vec![col("a", i), col("b", i), ncol("c", TypeCode::String)],
            vec![0, 1],
        ),
    )]);
    let v1 = view(&cat, "SELECT b, c, a FROM base");
    assert_eq!(pk(&v1), [2, 0]);
    register(&cat, "v1", 40, v1.props.unwrap().budget.into(), final_view(&v1));
    let v2 = view(&cat, "SELECT a, b FROM v1");
    assert_eq!(output_shape(&v2), sh(&[("a", false, false), ("b", false, false)]));
    assert_eq!(pk(&v2), [0, 1]);
}

// ── wildcard modifiers ───────────────────────────────────────────────────────

/// `EXCEPT`/`EXCLUDE` drop every visible column of that name, `RENAME`
/// relabels, and a dropped source PK still rides hidden. A modifier-bearing
/// `*` in a CTE body is not an identity pass-through.
#[test]
fn wildcard_modifiers_rewrite_the_expansion() {
    let i = TypeCode::I64;
    let cat = catalog(vec![
        (
            "w",
            table(
                30,
                vec![col("id", i), ncol("name", TypeCode::String), ncol("age", i)],
                vec![0],
            ),
        ),
        ("ja", table(31, vec![col("id", i), col("k", i), col("av", i)], vec![0])),
        ("jb", table(32, vec![col("id", i), col("k", i), col("bv", i)], vec![0])),
        (
            "l",
            table(33, vec![col("id", i), ncol("val", i), ncol("x", i)], vec![0]),
        ),
        ("r", table(34, vec![col("id", i), ncol("val", i)], vec![0])),
        ("sa", table(35, vec![col("id", i), col("x", i), col("y", i)], vec![0])),
        (
            "da",
            table(36, vec![col("id", i), col("d", TypeCode::F64), col("g", i)], vec![0]),
        ),
        (
            "db",
            table(37, vec![col("id", i), col("d", TypeCode::F64), col("g", i)], vec![0]),
        ),
    ]);
    let rows: &[(&str, Shape, &[u32])] = &[
        (
            "SELECT * EXCEPT (age) FROM w",
            sh(&[("id", false, false), ("name", false, true)]),
            &[0],
        ),
        (
            "SELECT * EXCLUDE (age) FROM w",
            sh(&[("id", false, false), ("name", false, true)]),
            &[0],
        ),
        (
            "SELECT * EXCEPT (id) FROM w",
            sh(&[("id", true, false), ("name", false, true), ("age", false, true)]),
            &[0],
        ),
        (
            "WITH c AS (SELECT * EXCEPT (age) FROM w) SELECT * FROM c",
            sh(&[("id", false, false), ("name", false, true)]),
            &[0],
        ),
        (
            "SELECT * EXCEPT (k) FROM ja JOIN jb ON ja.k = jb.k",
            sh(&[
                ("_join_pk", true, false),
                ("id", false, false),
                ("av", false, false),
                ("id", false, false),
                ("bv", false, false),
            ]),
            &[0],
        ),
        (
            "SELECT * EXCEPT (k, id) RENAME (av AS x) FROM ja JOIN jb ON ja.k = jb.k",
            sh(&[("_join_pk", true, false), ("x", false, false), ("bv", false, false)]),
            &[0],
        ),
        // `alias.*` is that relation's columns, in place among the other items.
        (
            "SELECT jb.*, ja.av FROM ja JOIN jb ON ja.k = jb.k",
            sh(&[
                ("_join_pk", true, false),
                ("id", false, false),
                ("k", false, false),
                ("bv", false, false),
                ("av", false, false),
            ]),
            &[0],
        ),
        (
            "SELECT * EXCEPT (x) FROM l JOIN r ON l.id = r.id",
            sh(&[
                ("_join_pk", true, false),
                ("id", false, false),
                ("val", false, true),
                ("id", false, false),
                ("val", false, true),
            ]),
            &[0],
        ),
        (
            "SELECT * EXCEPT (d) FROM da UNION SELECT * EXCEPT (d) FROM db",
            sh(&[("id", false, false), ("g", false, false)]),
            &[0, 1],
        ),
        ("SELECT DISTINCT y FROM sa", sh(&[("y", false, false)]), &[0]),
    ];
    for (body, shape, pk_cols) in rows {
        let chain = view(&cat, body);
        assert_eq!(&output_shape(&chain), shape, "{body}");
        assert_eq!(&pk(&chain), pk_cols, "{body}");
    }
}

// ── CTEs and derived tables ──────────────────────────────────────────────────

/// A CTE's column aliases name its output, and a linear body over one relation
/// fuses into the body reading it: no CTE here costs a segment.
#[test]
fn a_linear_cte_body_fuses_into_its_reader() {
    let i = TypeCode::I64;
    let cat = catalog(vec![("ab", table(30, vec![col("a", i), col("b", i)], vec![0]))]);
    let rows: &[(&str, usize, Shape)] = &[
        (
            "WITH cte(alias_a, alias_b) AS (SELECT a, b FROM ab) SELECT alias_a FROM cte",
            1,
            sh(&[("alias_a", false, false)]),
        ),
        (
            "WITH cte AS (SELECT * FROM ab) SELECT a FROM cte",
            1,
            sh(&[("a", false, false)]),
        ),
        (
            "WITH cte AS (SELECT ab.a, ab.b FROM ab) SELECT * FROM cte",
            1,
            sh(&[("a", false, false), ("b", false, false)]),
        ),
        (
            "WITH cte AS (SELECT a FROM ab) SELECT a FROM cte",
            1,
            sh(&[("a", false, false)]),
        ),
        (
            "WITH cte AS (SELECT b AS x, a FROM ab) SELECT x, a FROM cte",
            1,
            sh(&[("x", false, false), ("a", false, false)]),
        ),
        (
            "WITH c AS (SELECT a, b FROM ab WHERE a > 0), cte AS (SELECT a + 1 AS s FROM c) SELECT s FROM cte",
            1,
            sh(&[("a", true, false), ("s", false, true)]),
        ),
        (
            "WITH cte AS (SELECT a + 1 AS s FROM ab) SELECT s FROM cte",
            1,
            sh(&[("a", true, false), ("s", false, true)]),
        ),
        // The same-named derived alias shadows the CTE in the final body, so the
        // CTE is never read.
        (
            "WITH x AS (SELECT a AS ca FROM ab) SELECT * FROM (SELECT b AS cb FROM ab) x",
            1,
            sh(&[("a", true, false), ("cb", false, false)]),
        ),
    ];
    for (body, segments, shape) in rows {
        let chain = view(&cat, body);
        assert_eq!(view_count(&chain), *segments, "{body}");
        assert_eq!(&output_shape(&chain), shape, "{body}");
    }
}

/// A view's column list names the SELECT list in order, the key's column
/// included, and leaves the source relation's own names alone.
#[test]
fn view_column_aliases_name_the_select_list() {
    let i = TypeCode::I64;
    let tn = table(32, vec![col("id", i), ncol("name", TypeCode::String)], vec![0]);
    let cat = catalog(vec![
        ("tn", Arc::clone(&tn)),
        ("t", table(33, vec![col("id", i), col("g", i), col("v", i)], vec![0])),
    ]);
    let rows: &[(&str, Shape)] = &[
        (
            "CREATE VIEW v (x, y) AS SELECT id, name FROM tn",
            sh(&[("x", false, false), ("y", false, true)]),
        ),
        (
            "CREATE VIEW v (x, y) AS SELECT name, id FROM tn",
            sh(&[("x", false, true), ("y", false, false)]),
        ),
        (
            "CREATE VIEW v (x, y) AS SELECT COUNT(*) AS n, g FROM t GROUP BY g",
            sh(&[("x", false, false), ("y", false, false)]),
        ),
        (
            "CREATE VIEW v (x, y) AS SELECT name, id FROM tn ORDER BY name LIMIT 2",
            sh(&[("_group_pk", true, false), ("x", false, true), ("y", false, false)]),
        ),
    ];
    for (sql, shape) in rows {
        let chain = plan(&cat, sql).unwrap_or_else(|e| panic!("`{sql}`: {e:?}"));
        assert_eq!(&output_shape(&chain), shape, "{sql}");
    }
    let names: Vec<&str> = tn.schema.columns().iter().map(|c| &*c.name).collect();
    assert_eq!(names, ["id", "name"]);
}

/// A CTE or a derived table that passes a view through whole keeps the view's
/// hidden row key, so a ROW_NUMBER over either is accepted as it is over the view.
#[test]
fn an_identity_cte_or_derived_table_of_a_view_keeps_its_row_key() {
    let i = TypeCode::I64;
    let cat = catalog(vec![(
        "vx",
        rel(
            40,
            RelClass::View,
            vec![col("id", i).hidden(), col("x", i)],
            vec![0],
            vec![],
        ),
    )]);
    view(
        &cat,
        "WITH c AS (SELECT * FROM vx) SELECT x, ROW_NUMBER() OVER (ORDER BY x) AS rn FROM c",
    );
    view(
        &cat,
        "SELECT x, ROW_NUMBER() OVER (ORDER BY x) AS rn FROM (SELECT * FROM vx) d",
    );
}

/// A CTE is one shared subtree read through an alias wherever it is named: a
/// linear body fuses into each reader, and both are visible to a subquery.
#[test]
fn a_cte_is_a_shared_subtree_read_through_aliases() {
    let cat = base();
    let segments = |body: &str| view_count(&view(&cat, body));

    // An identity body collapses to its table, read in place: no segment.
    assert_eq!(segments("WITH c AS (SELECT * FROM t) SELECT id, g FROM c"), 1);
    assert_eq!(segments("WITH c AS (SELECT id, g, v FROM t) SELECT id FROM c"), 1);
    // A pass-through CTE costs nothing wherever it is read.
    assert_eq!(
        segments(
            "WITH c AS (SELECT * FROM t) SELECT k, SUM(v * 2) AS s FROM (SELECT id, g AS k, v FROM c) d GROUP BY k"
        ),
        segments("SELECT k, SUM(v * 2) AS s FROM (SELECT id, g AS k, v FROM t) d GROUP BY k"),
    );
    // A pre-map over a pass-through CTE stays inline in the reduce's circuit.
    assert_eq!(
        segments("WITH c AS (SELECT * FROM t) SELECT g, SUM(v * 2) AS s FROM c GROUP BY g"),
        1
    );

    // A linear body fuses into each reader; a self-join of it reads its relation
    // on both sides, so the second side is cut by the collision rule.
    assert_eq!(
        segments("WITH c AS (SELECT id, g FROM t WHERE g > 0) SELECT id FROM c"),
        1
    );
    assert_eq!(
        segments("WITH c AS (SELECT id, g FROM t WHERE g > 0) SELECT c.id, d.g FROM c JOIN c AS d ON c.id = d.id"),
        2
    );

    // Column aliases name the reference, and a later CTE sees an earlier one.
    let chain = view(
        &cat,
        "WITH c(x, y) AS (SELECT id, g FROM t WHERE g > 0), e AS (SELECT * FROM c) SELECT y, x FROM e",
    );
    assert_eq!(view_count(&chain), 1);
    assert_eq!(&output_shape(&chain), &sh(&[("y", false, false), ("x", false, false)]));

    // A CTE is visible to a subquery's inner relation.
    assert_eq!(
        segments(
            "WITH c AS (SELECT * FROM t WHERE g > 0) SELECT id FROM t WHERE EXISTS (SELECT id FROM c WHERE c.id = t.g)"
        ),
        2
    );
    assert_eq!(
        segments("WITH c AS (SELECT * FROM t) SELECT id, (SELECT COUNT(*) FROM c WHERE c.g = t.g) AS n FROM t"),
        segments("SELECT id, (SELECT COUNT(*) FROM t AS c WHERE c.g = t.g) AS n FROM t"),
    );
}

/// Which names the planner asks the catalog for says what a reference bound
/// to: a CTE shadows a same-named base table case-insensitively, a sibling
/// derived table is out of scope (the reference falls through to the
/// catalog), and a CTE outranks a sibling alias.
#[test]
fn a_reference_binds_to_the_cte_before_the_catalog_and_never_to_a_sibling() {
    let i = TypeCode::I64;
    let known = catalog(vec![
        ("t", table(30, vec![col("id", i), col("v", i)], vec![0])),
        ("cc", table(31, vec![col("other", i)], vec![0])),
        ("a", table(32, vec![col("id", i), col("v", i)], vec![0])),
    ]);
    let rows: &[(&str, bool, &[&str])] = &[
        (
            "WITH Cc AS (SELECT id FROM t WHERE id > 0) SELECT id FROM cc",
            true,
            &["t"],
        ),
        (
            "SELECT b.v FROM (SELECT id FROM t) a JOIN (SELECT id, v FROM a) b ON a.id = b.id",
            true,
            &["t", "a"],
        ),
        (
            "WITH a AS (SELECT id, v FROM t WHERE v > 0) \
             SELECT b.v FROM (SELECT id FROM t) a JOIN (SELECT id, v FROM a) b ON a.id = b.id",
            true,
            &["t"],
        ),
        (
            "SELECT b.id FROM (SELECT id FROM t) a JOIN (SELECT id FROM nope) b ON a.id = b.id",
            false,
            &["t", "nope"],
        ),
    ];
    for (body, ok, asked_names) in rows {
        let sql = format!("CREATE VIEW v AS {body}");
        let (r, asked) = resolving(&known, |cat| plan(cat, &sql));
        assert_eq!(r.is_ok(), *ok, "{body}: {:?}", r.err());
        assert_eq!(asked, *asked_names, "{body}");
    }
}

// ── set operations ───────────────────────────────────────────────────────────

/// A set-op column is nullable when the operator's tuple algebra admits a NULL
/// from either side (UNION), only from the left (EXCEPT), or from both
/// (INTERSECT); a nullable one is keyed by the row's hash under `_set_pk`.
#[test]
fn a_set_op_column_is_nullable_by_the_operators_algebra() {
    let i = TypeCode::I64;
    let cat = catalog(vec![
        ("nn", table(30, vec![col("id", i), col("v", i)], vec![0])),
        ("nl", table(31, vec![col("id", i), ncol("v", i)], vec![0])),
    ]);
    let rows: &[(&str, bool)] = &[
        ("SELECT v FROM nn INTERSECT SELECT v FROM nl", false),
        ("SELECT v FROM nn EXCEPT SELECT v FROM nl", false),
        ("SELECT v FROM nl EXCEPT SELECT v FROM nn", true),
        ("SELECT v FROM nn UNION SELECT v FROM nl", true),
        ("SELECT v FROM nn UNION ALL SELECT v FROM nl", true),
    ];
    for (body, nullable) in rows {
        let chain = view(&cat, body);
        let shape = match nullable {
            true => sh(&[("_set_pk", true, false), ("v", false, true)]),
            false => sh(&[("v", false, false)]),
        };
        assert_eq!(output_shape(&chain), shape, "{body}");
        assert_eq!(pk(&chain), [0], "{body}");
    }
}

// ── aggregates ───────────────────────────────────────────────────────────────

/// A grouped SUM/MIN/MAX is nullable exactly when its argument is; a global one
/// is always nullable (the empty source seeds a NULL row); AVG always is (its
/// divide null-marks a zero count); COUNT never is. A
/// GROUP BY over the source PK, or a single NOT NULL natural-key column, keys
/// the output on that column; any other group set folds into a hidden
/// `_group_pk` and carries the group columns at their source nullability.
#[test]
fn an_aggregate_output_column_is_typed_by_its_argument_and_grouping() {
    let i = TypeCode::I64;
    let u = TypeCode::U64;
    let cat = catalog(vec![
        ("nx", table(30, vec![col("id", i), col("g", u), ncol("x", i)], vec![0])),
        ("nn", table(31, vec![col("id", i), col("g", u), col("x", i)], vec![0])),
        (
            "m",
            table(32, vec![col("id", i), col("g", u), col("x", TypeCode::F64)], vec![0]),
        ),
        (
            "ck",
            table(33, vec![col("k1", i), col("k2", i), col("v", i)], vec![0, 1]),
        ),
        (
            "evt",
            table(34, vec![col("id", i), ncol("grp", u), col("val", i)], vec![0]),
        ),
        (
            "evtu",
            table(
                35,
                vec![col("id", i), col("grp", TypeCode::UUID), col("val", i)],
                vec![0],
            ),
        ),
        (
            "evts",
            table(36, vec![col("id", i), col("grp", i), col("val", i)], vec![0]),
        ),
        (
            "nw",
            table(
                37,
                vec![
                    col("id", i),
                    col("g", u),
                    col("i8", TypeCode::I8),
                    col("i16", TypeCode::I16),
                    col("i32", TypeCode::I32),
                    col("u32", TypeCode::U32),
                    col("f32", TypeCode::F32),
                ],
                vec![0],
            ),
        ),
    ]);
    let rows: &[(&str, Shape, &[u32], &[TypeCode])] = &[
        (
            "SELECT g, SUM(x) AS sx, MIN(x) AS mnx, MAX(x) AS mxx, COUNT(x) AS cx, COUNT(*) AS ca \
             FROM nx GROUP BY g",
            sh(&[
                ("g", false, false),
                ("sx", false, true),
                ("mnx", false, true),
                ("mxx", false, true),
                ("cx", false, false),
                ("ca", false, false),
            ]),
            &[0],
            &[u, i, i, i, i, i],
        ),
        (
            // A BIGINT sum past BIGINT is NULL.
            "SELECT g, SUM(x) AS sx, MIN(x) AS mnx, MAX(x) AS mxx, COUNT(x) AS cx FROM nn GROUP BY g",
            sh(&[
                ("g", false, false),
                ("sx", false, true),
                ("mnx", false, false),
                ("mxx", false, false),
                ("cx", false, false),
            ]),
            &[0],
            &[u, i, i, i, i],
        ),
        (
            "SELECT SUM(x) AS sx, MIN(x) AS mnx, MAX(x) AS mxx FROM nn",
            sh(&[
                ("_group_pk", true, false),
                ("sx", false, true),
                ("mnx", false, true),
                ("mxx", false, true),
            ]),
            &[0],
            &[TypeCode::U128, i, i, i],
        ),
        (
            "SELECT g, SUM(x) AS sx, AVG(x) AS ax FROM m GROUP BY g",
            sh(&[("g", false, false), ("sx", false, false), ("ax", false, true)]),
            &[0],
            &[u, TypeCode::F64, TypeCode::F64],
        ),
        (
            "SELECT g, AVG(x) AS ax FROM nn GROUP BY g",
            sh(&[("g", false, false), ("ax", false, true)]),
            &[0],
            &[u, TypeCode::F64],
        ),
        (
            "SELECT k1, k2, SUM(v) AS total FROM ck GROUP BY k1, k2",
            sh(&[("k1", false, false), ("k2", false, false), ("total", false, true)]),
            &[0, 1],
            &[i, i, i],
        ),
        (
            "SELECT k2 AS kb, k1 AS ka, COUNT(*) AS n FROM ck GROUP BY k2, k1",
            sh(&[("kb", false, false), ("ka", false, false), ("n", false, false)]),
            &[1, 0],
            &[i, i, i],
        ),
        (
            "SELECT id, SUM(x) AS total FROM nn GROUP BY id",
            sh(&[("id", false, false), ("total", false, true)]),
            &[0],
            &[i, i],
        ),
        (
            "SELECT grp, COUNT(*) AS n FROM evt GROUP BY grp",
            sh(&[("_group_pk", true, false), ("grp", false, true), ("n", false, false)]),
            &[0],
            &[TypeCode::U128, u, i],
        ),
        (
            "SELECT grp, COUNT(*) AS n FROM evtu GROUP BY grp",
            sh(&[("grp", false, false), ("n", false, false)]),
            &[0],
            &[TypeCode::UUID, i],
        ),
        (
            "SELECT grp, COUNT(*) AS n FROM evts GROUP BY grp",
            sh(&[("grp", false, false), ("n", false, false)]),
            &[0],
            &[i, i],
        ),
        // Beside DISTINCT aggregates over other arguments, each aggregate is
        // typed and NULL-able as it is alone: a group holds a row of the input
        // and of each argument's set.
        (
            "SELECT g, COUNT(DISTINCT x) AS dx, COUNT(DISTINCT id) AS di, SUM(DISTINCT x) AS sx, \
             MIN(x) AS mnx, MAX(id) AS mxi, COUNT(*) AS ca FROM nn GROUP BY g",
            sh(&[
                ("g", false, false),
                ("dx", false, false),
                ("di", false, false),
                ("sx", false, true),
                ("mnx", false, false),
                ("mxi", false, false),
                ("ca", false, false),
            ]),
            &[0],
            &[u, i, i, i, i, i, i],
        ),
        (
            "SELECT grp, COUNT(DISTINCT val) AS dv, MIN(id) AS lo FROM evtu GROUP BY grp",
            sh(&[("grp", false, false), ("dv", false, false), ("lo", false, false)]),
            &[0],
            &[TypeCode::UUID, i, i],
        ),
        // An extremum is one of its input values, so it keeps the source type.
        (
            "SELECT g, MIN(i8) AS a, MAX(i16) AS b, MIN(i32) AS c, MAX(u32) AS d, MIN(f32) AS e \
             FROM nw GROUP BY g",
            sh(&[
                ("g", false, false),
                ("a", false, false),
                ("b", false, false),
                ("c", false, false),
                ("d", false, false),
                ("e", false, false),
            ]),
            &[0],
            &[
                u,
                TypeCode::I8,
                TypeCode::I16,
                TypeCode::I32,
                TypeCode::U32,
                TypeCode::F32,
            ],
        ),
    ];
    for (body, shape, pk_cols, tcs) in rows {
        let chain = view(&cat, body);
        assert_eq!(&output_shape(&chain), shape, "{body}");
        assert_eq!(&pk(&chain), pk_cols, "{body}");
        assert_eq!(&types(&chain), tcs, "{body}");
    }
}

/// An ORDER BY naming an aggregate the SELECT list already computes sorts on that
/// column, a float SUM or AVG included, whose value carries a NaN literal.
#[test]
fn an_order_by_aggregate_sorts_on_its_select_item() {
    let cat = base();
    for body in [
        "SELECT i32c, SUM(f) AS s FROM ty GROUP BY i32c ORDER BY SUM(f) LIMIT 3",
        "SELECT i32c, AVG(f) AS s FROM ty GROUP BY i32c ORDER BY AVG(f) LIMIT 3",
        "SELECT i32c, SUM(i16c) AS s FROM ty GROUP BY i32c ORDER BY SUM(i16c) LIMIT 3",
    ] {
        let chain = view(&cat, body);
        let names: Vec<&str> = final_view(&chain).schema.columns().iter().map(|c| &*c.name).collect();
        assert_eq!(names, ["_group_pk", "i32c", "s"], "`{body}`");
    }
}

/// Every item is declared at its expression's type, under its alias or
/// `_expr{idx}`, and is nullable unless provably never NULL: a copied column
/// keeps the nullability its leaf answers for it, whatever minted it.
#[test]
fn an_item_is_declared_by_whether_it_is_copied_or_computed() {
    use TypeCode::{F32, F64, I16, I32, I64, String as Str};
    let cat = catalog(vec![
        ("o", table(30, vec![col("id", I64), col("k", I64)], vec![0])),
        (
            "d",
            table(
                31,
                vec![
                    col("id", I64),
                    col("k", I64),
                    col("w", I32),
                    col("f", F32),
                    col("s", Str),
                ],
                vec![0],
            ),
        ),
    ]);
    // `(body, column, type, nullable)`.
    let rows: &[(&str, &str, TypeCode, bool)] = &[
        (
            "SELECT o.id, (SELECT MAX(w) FROM d WHERE d.k = o.k) AS mx FROM o",
            "mx",
            I32,
            true,
        ),
        (
            "SELECT o.id, (SELECT MIN(f) FROM d WHERE d.k = o.k) AS mf FROM o",
            "mf",
            F32,
            true,
        ),
        (
            "SELECT o.id, (SELECT COUNT(*) FROM d WHERE d.k = o.k) AS n FROM o",
            "n",
            I64,
            false,
        ),
        (
            "SELECT o.id, EXISTS (SELECT 1 FROM d WHERE d.k = o.k) AS e FROM o",
            "e",
            TypeCode::Bool,
            false,
        ),
        (
            "SELECT id, COALESCE(MIN(w) OVER (PARTITION BY k), 0) AS m FROM d",
            "m",
            I32,
            false,
        ),
        ("SELECT id, MIN(w) OVER (PARTITION BY k) AS m FROM d", "m", I32, false),
        // The raw count is NOT NULL, and COALESCE over it is that column.
        (
            "SELECT k, COALESCE(COUNT(*), 0) AS n FROM d GROUP BY k",
            "n",
            I64,
            false,
        ),
        ("SELECT id, s || 'x' FROM d", "_expr1", Str, true),
        // A narrowing cast is its target, and NULL for a value past it.
        ("SELECT id, k, CAST(k AS SMALLINT) FROM d", "_expr2", I16, true),
        ("SELECT DISTINCT CAST(k AS SMALLINT) AS c FROM d", "c", I16, true),
        ("SELECT id, CAST(k AS FLOAT) AS x FROM d", "x", F64, true),
        // Arithmetic over an INT and an integer literal is an INT, which a sum
        // can leave; over a BIGINT it is a BIGINT, which this one cannot.
        ("SELECT id, w + 1 AS x FROM d", "x", I32, true),
        ("SELECT id, CAST(w AS BIGINT) + 1 AS x FROM d", "x", I64, false),
        ("SELECT id, w / 2 AS x FROM d", "x", I32, false),
        ("SELECT id, w / 0 AS x FROM d", "x", I32, true),
        // A test is a BOOLEAN, stored as one.
        ("SELECT id, w > 1 AS x FROM d", "x", TypeCode::Bool, false),
        ("SELECT id, w > 1 AND k IS NULL AS x FROM d", "x", TypeCode::Bool, false),
    ];
    for &(body, name, tc, nullable) in rows {
        let chain = view(&cat, body);
        let cols = &final_view(&chain).schema.columns();
        let c = cols
            .iter()
            .find(|c| &*c.name == name)
            .unwrap_or_else(|| panic!("`{body}`: no column '{name}'"));
        assert_eq!((c.ty.tc, c.is_nullable), (tc, nullable), "{body}");
    }
}

// ── joins ────────────────────────────────────────────────────────────────────

/// A key column a join mints from a named type — an equi join's `_join_pk`, a
/// range join's source-PK `_pair_pk_*` — keeps that type: a DECIMAL its scale, a
/// UUID its being a UUID rather than the U128 it shares a layout with, so the
/// stored integer reads back as the value it was taken from.
#[test]
fn a_synthetic_key_over_a_named_type_keeps_it() {
    let i = TypeCode::I64;
    for k in [ColType::decimal(2), ColType::of(TypeCode::UUID)] {
        let cat = catalog(vec![
            ("a", table(30, vec![col("k", k), col("x", i)], vec![0])),
            ("b", table(31, vec![col("k", k), col("y", i)], vec![0])),
        ]);
        for (body, key) in [
            ("SELECT a.x, b.y FROM a JOIN b ON a.k = b.k", "_join_pk"),
            ("SELECT a.x, b.y FROM a JOIN b ON a.x < b.y", "_pair_pk_0"),
        ] {
            let chain = view(&cat, body);
            let cols = final_view(&chain).schema.columns();
            let c = cols
                .iter()
                .find(|c| &*c.name == key)
                .unwrap_or_else(|| panic!("{body}: no {key}"));
            assert_eq!(c.ty, k, "{body}");
        }
    }
}

/// A join view's PK is its synthetic `_join_pk` — one hidden column per equi
/// pair, promoted to the narrowest signed type holding both sides; a range
/// join keys on the hidden source-PK pair instead. The payload is the left
/// columns then the right columns, source duplicates included.
#[test]
fn a_join_view_is_keyed_on_its_join_key() {
    let i = TypeCode::I64;
    let key_cols = |n: usize| (0..n).map(|k| col(&format!("c{k}"), i)).collect::<Vec<_>>();
    let cat = catalog(vec![
        ("a32", table(30, vec![col("id", i), col("fk", TypeCode::U32)], vec![0])),
        ("a8", table(31, vec![col("id", i), col("fk", TypeCode::U8)], vec![0])),
        ("a64", table(32, vec![col("id", i), col("fk", TypeCode::U64)], vec![0])),
        ("b64", table(33, vec![col("id", i), col("fk", i)], vec![0])),
        ("b16", table(34, vec![col("id", i), col("fk", TypeCode::I16)], vec![0])),
        (
            "ka",
            table(35, [vec![col("id", i)], key_cols(PK_LIST_MAX_COLS)].concat(), vec![0]),
        ),
        (
            "kb",
            table(36, [vec![col("id", i)], key_cols(PK_LIST_MAX_COLS)].concat(), vec![0]),
        ),
        (
            "xa",
            table(37, vec![col("id", i), col("x", i), col("y", i), col("av", i)], vec![0]),
        ),
        (
            "xb",
            table(38, vec![col("id", i), col("x", i), col("y", i), col("bv", i)], vec![0]),
        ),
        ("l", table(39, vec![col("id", i), ncol("val", i)], vec![0])),
        ("r", table(40, vec![col("id", i), ncol("val", i)], vec![0])),
        ("ra", table(41, vec![col("id", i), col("x", i)], vec![0])),
        ("rb", table(42, vec![col("id", i), col("y", i)], vec![0])),
        ("ba", table(43, vec![col("id", i), col("k", i), col("lo", i)], vec![0])),
        ("bb", table(44, vec![col("id", i), col("k", i), col("t", i)], vec![0])),
        ("t1", table(45, vec![col("id", i), col("k", i), col("lo", i)], vec![0])),
        ("t2", table(46, vec![col("id", i), col("k", i), col("lo", i)], vec![0])),
        ("ix", table(47, vec![col("id", i), col("x", TypeCode::I32)], vec![0])),
        ("pq", table(48, vec![col("id", i), col("p", i), col("q", i)], vec![0])),
    ]);
    let uv = view(&cat, "SELECT k, lo FROM t1 UNION ALL SELECT k, lo FROM t2");
    register(&cat, "uv", 60, uv.props.unwrap().budget.into(), final_view(&uv));
    let on = (0..PK_LIST_MAX_COLS)
        .map(|k| format!("ka.c{k} = kb.c{k}"))
        .collect::<Vec<_>>()
        .join(" AND ");
    let wide = format!("SELECT ka.id AS aid, kb.id AS bid FROM ka JOIN kb ON {on}");
    let join_pks: Vec<(String, bool, bool)> = (0..PK_LIST_MAX_COLS)
        .map(|k| (format!("_join_pk_{k}"), true, false))
        .collect();
    let pair_pks = || sh(&[("_pair_pk_0", true, false), ("_pair_pk_1", true, false)]);

    let rows: &[(&str, Shape, &[u32], &[TypeCode])] = &[
        (
            "SELECT * FROM a32 JOIN b64 ON a32.fk = b64.fk",
            sh(&[
                ("_join_pk", true, false),
                ("id", false, false),
                ("fk", false, false),
                ("id", false, false),
                ("fk", false, false),
            ]),
            &[0],
            &[i, i, TypeCode::U32, i, i],
        ),
        (
            "SELECT a8.id AS l, b16.id AS r FROM a8 JOIN b16 ON a8.fk = b16.fk",
            sh(&[("_join_pk", true, false), ("l", false, false), ("r", false, false)]),
            &[0],
            &[TypeCode::I16, i, i],
        ),
        (
            "SELECT a64.id AS l, b64.id AS r FROM a64 JOIN b64 ON a64.fk = b64.fk",
            sh(&[("_join_pk", true, false), ("l", false, false), ("r", false, false)]),
            &[0],
            &[TypeCode::I128, i, i],
        ),
        (
            &wide,
            [join_pks.clone(), sh(&[("aid", false, false), ("bid", false, false)])].concat(),
            &[0, 1, 2, 3],
            &[i, i, i, i, i, i],
        ),
        (
            "SELECT xa.x, xa.y, xa.av, xb.bv FROM xa JOIN xb ON xa.x = xb.x AND xa.y = xb.y",
            sh(&[
                ("_join_pk_0", true, false),
                ("_join_pk_1", true, false),
                ("x", false, false),
                ("y", false, false),
                ("av", false, false),
                ("bv", false, false),
            ]),
            &[0, 1],
            &[i, i, i, i, i, i],
        ),
        // One left column fills two slots, each promoted against its own partner.
        (
            "SELECT ix.x AS ax, pq.id AS bid FROM ix JOIN pq ON ix.x = pq.p AND ix.x = pq.q",
            sh(&[
                ("_join_pk_0", true, false),
                ("_join_pk_1", true, false),
                ("ax", false, false),
                ("bid", false, false),
            ]),
            &[0, 1],
            &[i, i, TypeCode::I32, i],
        ),
        (
            "SELECT * FROM l JOIN r ON l.val = r.val",
            sh(&[
                ("_join_pk", true, false),
                ("id", false, false),
                ("val", false, true),
                ("id", false, false),
                ("val", false, true),
            ]),
            &[0],
            &[i, i, i, i, i],
        ),
        (
            "SELECT ra.id AS aid, rb.id AS bid, rb.y AS ry FROM ra JOIN rb ON ra.x < rb.y",
            [
                pair_pks(),
                sh(&[("aid", false, false), ("bid", false, false), ("ry", false, false)]),
            ]
            .concat(),
            &[0, 1],
            &[i, i, i, i, i],
        ),
        (
            "SELECT ba.id AS aid, bb.id AS bid FROM ba JOIN bb ON ba.k = bb.k AND ba.lo <= bb.t",
            [pair_pks(), sh(&[("aid", false, false), ("bid", false, false)])].concat(),
            &[0, 1],
            &[i, i, i, i],
        ),
        (
            "SELECT ba.id AS aid, bb.id AS bid FROM ba LEFT JOIN bb ON ba.k = bb.k AND ba.lo <= bb.t",
            [pair_pks(), sh(&[("aid", false, false), ("bid", false, true)])].concat(),
            &[0, 1],
            &[i, i, i, i],
        ),
        // A WHERE comparing the null-filled side's column makes the join inner.
        (
            "SELECT ba.id AS aid, bb.id AS bid FROM ba LEFT JOIN bb ON ba.k = bb.k AND ba.lo <= bb.t \
             WHERE bb.id > 0",
            [pair_pks(), sh(&[("aid", false, false), ("bid", false, false)])].concat(),
            &[0, 1],
            &[i, i, i, i],
        ),
        (
            "SELECT ra.id AS aid, rb.id AS bid FROM ra LEFT JOIN rb ON ra.x < rb.y",
            [pair_pks(), sh(&[("aid", false, false), ("bid", false, true)])].concat(),
            &[0, 1],
            &[i, i, i, i],
        ),
        // A bag-valued preserved side: the UNION ALL view's columns are its PK.
        (
            "SELECT uv.k AS a, bb.id AS b FROM uv LEFT JOIN bb ON uv.k = bb.k AND uv.lo <= bb.t",
            [
                pair_pks(),
                sh(&[("_pair_pk_2", true, false), ("a", false, false), ("b", false, true)]),
            ]
            .concat(),
            &[0, 1, 2],
            &[i, i, i, i, i],
        ),
    ];
    for (body, shape, pk_cols, tcs) in rows {
        let chain = view(&cat, body);
        assert_eq!(&output_shape(&chain), shape, "{body}");
        assert_eq!(&pk(&chain), pk_cols, "{body}");
        assert_eq!(&types(&chain), tcs, "{body}");
    }
}

/// A multi-way join is cut into segments, and a segment keeps only the
/// columns something downstream reads: its own key, what the final projection
/// names, and what a later ON clause compares. A column consumed by the
/// segment's own ON, an unreferenced column, and the other side's columns are
/// pruned.
#[test]
fn a_chain_segment_keeps_only_its_live_columns() {
    let i = TypeCode::I64;
    let cat = catalog(vec![
        (
            "ja",
            table(
                30,
                vec![col("id", i), col("k", i), col("v", i), col("dead", i)],
                vec![0],
            ),
        ),
        ("jb", table(31, vec![col("id", i), col("x", i)], vec![0])),
        ("jc", table(32, vec![col("id", i), col("cv", i)], vec![0])),
    ]);
    let chain = view(
        &cat,
        "SELECT ja.id AS aid, jc.cv AS ccv FROM ja JOIN jb ON ja.k = jb.id JOIN jc ON ja.v = jc.id",
    );
    assert_eq!(view_count(&chain), 2);
    let seg: Vec<&str> = chain.segments[0].schema.columns().iter().map(|c| &*c.name).collect();
    assert_eq!(seg, ["_join_pk", "id", "v"]);
    assert_eq!(
        output_shape(&chain),
        sh(&[("_join_pk", true, false), ("aid", false, false), ("ccv", false, false)])
    );
    // `SELECT *` keeps every column live, and still each step's key replaces the
    // accumulator's rather than being appended to it.
    let star = view(&cat, "SELECT * FROM ja JOIN jb ON ja.k = jb.id JOIN jc ON ja.v = jc.id");
    let keys: Vec<_> = output_shape(&star)
        .into_iter()
        .filter(|(name, hidden, _)| *hidden && name.starts_with("_join_pk"))
        .collect();
    assert_eq!(keys, sh(&[("_join_pk", true, false)]));
}

/// The segment cut for a repeated side carries only what that side reads, not
/// every column of the source.
#[test]
fn a_collision_segment_keeps_only_its_live_columns() {
    let i = TypeCode::I64;
    let cat = catalog(vec![(
        "emp",
        table(
            30,
            vec![col("id", i), col("mgr", i), col("nm", i), col("dead", i)],
            vec![0],
        ),
    )]);

    // Self-join: the wrapper is the repeated `emp`, read for its `id` (the ON) and
    // its `nm` (the projection). `mgr` and `dead` are the other occurrence's.
    let chain = view(
        &cat,
        "SELECT e.nm AS emp, m.nm AS boss FROM emp e JOIN emp m ON e.mgr = m.id",
    );
    assert_eq!(view_count(&chain), 2);
    let wrapper: Vec<&str> = chain.segments[0].schema.columns().iter().map(|c| &*c.name).collect();
    assert_eq!(wrapper, ["id", "nm"]);

    // `t EXCEPT t` cuts nothing: a set operation reads one source on both sides.
    let chain = view(&base(), "SELECT g FROM t EXCEPT SELECT g FROM t");
    assert!(chain.segments.is_empty());
}

/// `register` mirrors what the server records: a bounded view registers as
/// one, so the leaf rule can be planned against it.
#[test]
fn a_registered_bounded_view_carries_its_class() {
    let cat = base();
    let bounded = plan(&cat, "CREATE VIEW v WITH (capacity = '1 MB') AS SELECT id, v FROM t").unwrap();
    register(
        &cat,
        "bnd",
        60,
        bounded.props.unwrap().budget.into(),
        final_view(&bounded),
    );
    assert_eq!(cat.probe(&in_sn("bnd")).unwrap().class, RelClass::BoundedView);
}
