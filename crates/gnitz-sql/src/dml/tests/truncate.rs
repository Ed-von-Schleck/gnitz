use super::*;
use crate::test_support::{TestCatalog, assert_rejects, catalog, col, ncol, parse_stmt, rel, table};
use gnitz_wire::{RelClass, TypeCode};
use sqlparser::ast::Statement;

/// The tids of the tables `sql` empties, in the order it empties them.
fn plan(cat: &dyn Catalog, sql: &str) -> Result<Vec<u64>, GnitzSqlError> {
    let Statement::Truncate(t) = parse_stmt(sql) else {
        panic!("`{sql}` is not a TRUNCATE");
    };
    let WritePlan { target, write: Write::Truncate { also } } = plan_truncate(&t, cat)? else {
        unreachable!("a TRUNCATE plans a truncate");
    };
    Ok(std::iter::once(&target).chain(&also).map(|t| t.tid).collect())
}

/// | name | shape |
/// |---|---|
/// | `t`, `u` | `(id PK, v)` |
/// | `st` | a stream `(id PK, v)` |
/// | `vw` | a view `(id PK, v)` |
/// | `sys` | a system table `(id PK, v)` |
fn cat() -> TestCatalog {
    let idv = || vec![col("id", TypeCode::I64), ncol("v", TypeCode::I64)];
    catalog(vec![
        ("t", table(1, idv(), vec![0])),
        ("u", table(2, idv(), vec![0])),
        ("st", rel(3, RelClass::Stream, idv(), vec![0], vec![])),
        ("vw", rel(4, RelClass::View, idv(), vec![0], vec![])),
        ("sys", rel(5, RelClass::Catalog, idv(), vec![0], vec![])),
    ])
}

/// Each named table is named once, in the order first named.
#[test]
fn a_truncate_names_each_table_once() {
    let cat = cat();
    let tids = plan(&cat, "TRUNCATE TABLE u, t, ONLY u CONTINUE IDENTITY RESTRICT").expect("plans");
    assert_eq!(tids, [2, 1]);
}

#[test]
fn a_refused_truncate_names_its_rule() {
    let cat = cat();
    for (sql, needle) in [
        ("TRUNCATE t RESTART IDENTITY", "RESTART IDENTITY"),
        ("TRUNCATE st", "'st' is a stream; TRUNCATE requires a base table"),
        ("TRUNCATE vw", "'vw' is a view; TRUNCATE requires a base table"),
        (
            "TRUNCATE sys",
            "'sys' is a system table; TRUNCATE requires a base table",
        ),
    ] {
        assert_rejects(sql, plan(&cat, sql), needle);
    }
}

/// Under CASCADE the tables whose foreign keys reference a named one are emptied
/// too, down every chain and each once; without it such a table not named refuses
/// the TRUNCATE, and naming it admits it.
#[test]
fn a_truncate_plans_its_referencing_tables() {
    use gnitz_wire::{FkAction, FkChild};
    let idv = || vec![col("id", TypeCode::I64), ncol("v", TypeCode::I64)];
    let parent = |tid, children: &[(u64, &str)]| {
        let mut desc = table(tid, idv(), vec![0]);
        let reach = &mut Arc::get_mut(&mut desc).expect("a fresh descriptor").reach;
        reach.children = (children.iter())
            .map(|&(child, name)| FkChild {
                child,
                fk_col: 1,
                parent_col: 0,
                on_delete: FkAction::Restrict,
                schema: crate::test_support::SN.to_owned(),
                name: name.to_owned(),
            })
            .collect();
        desc
    };
    let cat = catalog(vec![
        ("p", parent(1, &[(2, "c"), (3, "d")])),
        ("c", parent(2, &[(3, "d")])),
        ("d", parent(3, &[])),
    ]);
    let tids = |sql| plan(&cat, sql).expect("plans");
    assert_eq!(tids("TRUNCATE p CASCADE"), [1, 2, 3]);
    assert_eq!(tids("TRUNCATE d, c, p"), [3, 2, 1]);
    let sql = "TRUNCATE p, c";
    assert_rejects(sql, plan(&cat, sql), "'s.d' references 's.p'");
}
