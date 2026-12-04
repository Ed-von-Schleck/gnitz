//! `_system.storage`: what a worker reports of its stores, what it leaves out,
//! and what a boot keeps of a view reading it.

use super::*;
use crate::test_support::register_count_of;
use gnitz_wire::STORAGE;

/// A view `v_direct` counting `_system.storage`'s rows per relation, and an
/// identity view `v_downstream` over it: `(direct, downstream)`.
fn views_reading_storage(engine: &mut CatalogEngine) -> (u64, u64) {
    let schema = engine.registry.relation(STORAGE.id).unwrap().schema();
    let (direct, plan) = register_count_of(engine, STORAGE.id, &schema, &[1], "v_direct");
    let downstream = register_identity_view(engine, direct, "v_downstream", &cols_of(plan.output_schema()));
    (direct, downstream)
}

/// `relation_id → [entries, ram_bytes, shard_bytes, feed_bytes]` of the
/// engine's rows, each checked to name worker 0 at weight 1.
fn reported(engine: &CatalogEngine) -> std::collections::BTreeMap<u64, [u64; 4]> {
    let rows = engine.storage_rows().unwrap();
    (0..rows.len())
        .map(|i| {
            let pk = rows.get_pk_bytes(i);
            assert_eq!(gnitz_wire::sys_leading_id(pk), 0, "worker");
            assert_eq!(rows.get_weight(i), 1);
            let rel = u64::from_be_bytes(pk[8..16].try_into().unwrap());
            (rel, std::array::from_fn(|c| payload_u64(&rows, i, c)))
        })
        .collect()
}

#[test]
fn a_worker_reports_each_relation_but_the_storage_table_and_what_reads_it() {
    let (_dir, mut engine) = empty_catalog(1);
    let cols = crate::test_support::u64_i64_cols();
    let tid = engine.create_table("public.t", &cols, &[0]).unwrap();
    let (direct, downstream) = views_reading_storage(&mut engine);
    let over_table = register_identity_view(&mut engine, tid, "v_table", &cols);

    let before = reported(&engine);
    for left_out in [STORAGE.id, direct, downstream] {
        assert!(!before.contains_key(&left_out), "relation {left_out} is left out");
    }
    for kept in [tid, over_table, SysFamily::Table.id(), gnitz_wire::CLOCK.id] {
        assert!(before.contains_key(&kept), "relation {kept} is reported");
    }
    assert_eq!(before[&tid][0], 0, "an empty table holds no entry");

    let schema = engine.registry.relation(tid).unwrap().schema();
    let mut bb = BatchBuilder::new(&schema);
    for k in 0..3u64 {
        bb.begin_row_natives(&[u128::from(k)], 1).put_int(7).end_row();
    }
    push_and_tick(&mut engine, tid, bb.finish());
    let after = reported(&engine);
    assert_eq!(after[&tid][0], 3, "the table's entries");
    assert!(after[&tid][1] > 0, "held in a RAM tier");
    assert!(after[&over_table][0] >= 3, "the view's output store, ticked");
}

#[test]
fn the_storage_table_is_placed_by_its_key() {
    let (_dir, engine) = empty_catalog(4);
    let rel = engine.registry.relation(STORAGE.id).unwrap();
    assert_eq!(rel.placement(), gnitz_zset::algebra::Placement::full_pk(&rel.schema()));
}

/// A view reaching `_system.storage` awaits a rebuild at reopen, and so does one
/// over it, though a checkpoint kept both.
#[test]
fn a_view_reaching_the_storage_table_awaits_rebuild_at_reopen() {
    let (_dir, mut engine) = empty_catalog(1);
    let dir = &engine.registry.base_dir().to_owned();
    let cols = crate::test_support::u64_i64_cols();
    let tid = engine.create_table("public.t", &cols, &[0]).unwrap();
    let (direct, downstream) = views_reading_storage(&mut engine);
    let over_table = register_identity_view(&mut engine, tid, "v_table", &cols);

    let g = engine.advance_durable_generation(0).unwrap();
    engine.registry.checkpoint_ephemeral([], g, |_| true).unwrap();
    engine.close();

    let engine = CatalogEngine::open(dir, 1).unwrap();
    assert!(engine.boot.rebuild.contains(&direct));
    assert!(engine.boot.rebuild.contains(&downstream));
    assert!(
        !engine.boot.rebuild.contains(&over_table),
        "a view over a table resumes"
    );
}
