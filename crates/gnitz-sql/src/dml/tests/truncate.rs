use super::*;
use crate::test_support::{TestCatalog, assert_rejects, catalog, col, ncol, parse_stmt, rel, table};
use gnitz_wire::{RelClass, TypeCode};
use sqlparser::ast::Statement;

fn plan(cat: &dyn Catalog, sql: &str) -> Result<TruncatePlan, GnitzSqlError> {
    let Statement::Truncate(t) = parse_stmt(sql) else {
        panic!("`{sql}` is not a TRUNCATE");
    };
    plan_truncate(&t, cat)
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
    let p = plan(&cat, "TRUNCATE TABLE u, t, ONLY u CONTINUE IDENTITY RESTRICT").expect("plans");
    let tids: Vec<u64> = p.targets.iter().map(|(_, t)| t.tid).collect();
    assert_eq!(tids, [2, 1]);
    assert!(!p.cascade);
    assert!(plan(&cat, "TRUNCATE t CASCADE").expect("plans").cascade);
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
