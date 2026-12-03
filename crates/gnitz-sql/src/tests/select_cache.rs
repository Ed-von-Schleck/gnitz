use super::*;
use crate::test_support::{catalog, col, in_sn, parse_query, table};
use gnitz_wire::TypeCode;

fn cached(sql: &str) -> Arc<CachedSelect> {
    insert(sql, parse_query(sql))
}

fn u(name: &str) -> gnitz_wire::ColumnDef {
    col(name, TypeCode::U64)
}

#[test]
fn a_relation_that_resolves_to_another_value_is_planned_anew() {
    let cat = catalog(vec![("t", table(1, vec![u("pk"), u("a")], vec![0]))]);
    let select = cached("SELECT * FROM t");
    select.plan(&cat).unwrap();

    // An equal descriptor that is another one, as another client holds it,
    // repeats the answer.
    cat.insert(&in_sn("t"), table(1, vec![u("pk"), u("a")], vec![0]));
    assert!(select.repeated(&cat).is_some());
    let kept = select.plan.lock().unwrap();
    let held = kept.as_ref().unwrap().answers[0].1.as_ref().unwrap();
    assert!(Arc::ptr_eq(held, &cat.probe(&in_sn("t")).unwrap()));
    drop(kept);

    cat.insert(&in_sn("t"), table(2, vec![u("pk"), u("a"), u("b")], vec![0]));
    let plan = select.plan(&cat).unwrap();
    let names: Vec<_> = plan.reply_schema().columns().iter().map(|c| &*c.name).collect();
    assert_eq!(names, ["pk", "a", "b"]);
    assert!(select.repeated(&cat).is_some());
}

#[test]
fn a_plan_is_kept_while_its_descriptors_stand_and_a_failed_one_is_not() {
    let cat = catalog(vec![("t", table(1, vec![u("pk"), u("a")], vec![0]))]);
    for sql in [
        "SELECT * FROM t",
        "SELECT a, COUNT(*) AS n FROM t GROUP BY a",
        "SELECT DISTINCT a FROM t",
        "SELECT 1 + 2 AS x",
    ] {
        let select = cached(sql);
        let first = select.plan(&cat).unwrap();
        let again = select.repeated(&cat).expect(sql);
        assert_eq!(again.spec(), first.spec(), "{sql}");
        assert_eq!(again.reply_schema(), first.reply_schema(), "{sql}");
    }

    let missing = cached("SELECT * FROM nowhere");
    assert!(missing.plan(&cat).is_err());
    assert!(missing.plan.lock().unwrap().is_none());
}

#[test]
fn a_script_is_kept_from_its_second_run() {
    let kept = |sql| matches!(parse(sql).unwrap(), Script::Select(_));
    let sql = "SELECT * FROM t WHERE pk = 4242424242";
    assert!(!kept(sql));
    assert!(kept(sql) && lookup(sql).is_some());
    assert!(kept(sql));
    let script = "SELECT * FROM t; SELECT * FROM t";
    assert!(!kept(script) && !kept(script));
    assert!(!ran_before(&"x".repeat(MAX_SCRIPT_LEN + 1)));
}

#[test]
fn a_cycle_through_one_more_script_than_kept_mostly_hits() {
    let scripts: Vec<String> = (0..=CAPACITY)
        .map(|i| format!("SELECT * FROM t WHERE pk = {i}"))
        .collect();
    let mut hits = 0;
    let rounds = 20;
    for round in 0..rounds + 2 {
        for sql in &scripts {
            hits += usize::from(round >= 2 && lookup(sql).is_some());
            parse(sql).unwrap();
        }
        assert!(SELECTS.with(|s| s.borrow().kept.len()) <= CAPACITY);
    }
    let runs = rounds * scripts.len();
    assert!(hits * 4 >= runs * 3, "{hits} of {runs} runs hit");
}

/// A catalog read with another schema as the session's.
struct InSchema<'a>(&'a dyn Catalog, &'a str);

impl Catalog for InSchema<'_> {
    fn schema_name(&self) -> &str {
        self.1
    }

    fn probe(&self, name: &RelName) -> Option<Arc<RelDescriptor>> {
        self.0.probe(name)
    }
}

#[test]
fn a_plan_made_in_one_schema_is_not_reused_in_another() {
    let cat = catalog(vec![("t", table(1, vec![u("pk"), u("a")], vec![0]))]);
    cat.insert(
        &RelName::new("o", "t").unwrap(),
        table(2, vec![u("pk"), u("b")], vec![0]),
    );
    let select = cached("SELECT * FROM t");
    select.plan(&cat).unwrap();
    let plan = select.plan(&InSchema(&cat, "o")).unwrap();
    let names: Vec<_> = plan.reply_schema().columns().iter().map(|c| &*c.name).collect();
    assert_eq!(names, ["pk", "b"]);
}
