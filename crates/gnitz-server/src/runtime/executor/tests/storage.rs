use gnitz_wire::STORAGE;
use gnitz_zset::repr::BatchBuilder;
use gnitz_zset::schema::SchemaDescriptor;

use super::*;

/// `_system.storage`'s schema, as a fresh catalog registers it.
fn schema() -> SchemaDescriptor {
    let (_dir, engine) = crate::test_support::empty_catalog(1);
    engine.registry.relation(STORAGE.id).unwrap().schema()
}

/// Rows `(relation_id, entries)` of worker 0, each at weight 1, every other
/// column 0.
fn rows(schema: &SchemaDescriptor, rows: &[(u64, u64)]) -> Batch {
    let mut bb = BatchBuilder::new(schema);
    for &(rel, entries) in rows {
        bb.begin_row_natives(&[0, u128::from(rel)], 1)
            .put_int(u128::from(entries));
        for _ in 0..3 {
            bb.put_int(0);
        }
        bb.end_row();
    }
    bb.finish()
}

/// `(relation_id, entries, weight)` of each row of `batch`, in order.
fn listed(batch: &Batch) -> Vec<(u64, u64, i64)> {
    (0..batch.len())
        .map(|i| {
            let rel = u64::from_be_bytes(batch.get_pk_bytes(i)[8..16].try_into().unwrap());
            (rel, gnitz_wire::payload_u64(batch, i, 0), batch.get_weight(i))
        })
        .collect()
}

#[test]
fn a_step_writes_each_changed_key_once_and_nothing_else() {
    // 1 unchanged, 2 grown, 3 gone, 4 new. Key 2's new row sorts above its
    // held one, and key 5's below, so both payload orders are covered.
    let s = schema();
    let held = rows(&s, &[(1, 10), (2, 20), (3, 30), (5, 50)]);
    let now = rows(&s, &[(1, 10), (2, 21), (4, 40), (5, 49)]);
    assert_eq!(
        listed(&changes(now, held)),
        [(2, 21, 1), (3, 30, -1), (4, 40, 1), (5, 49, 1)]
    );
}

#[test]
fn a_step_over_an_unchanged_table_writes_nothing() {
    let s = schema();
    let same = || rows(&s, &[(1, 10), (2, 20)]);
    assert!(changes(same(), same()).is_empty());
    assert!(changes(rows(&s, &[]), rows(&s, &[])).is_empty());
}
