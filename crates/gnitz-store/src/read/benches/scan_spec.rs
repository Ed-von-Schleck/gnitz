//! A `scan_spec` read, in instructions per row.
//!
//! `cd crates && cargo test -p gnitz-store --release scan_spec_bench -- --ignored --nocapture --test-threads=1`
//!
//! A fixture is one run of the RAM tier, which the cursor drains in bulk, so a
//! cell's figure is its filter and its sink; one cell instead merges a shard
//! with a run of the RAM tier, and the last cells drain a wide table from shards
//! alone, where a read decodes only the columns it reads.

use crate::read::OnEvalError;
use std::hint::black_box;

use super::tests::layout_of;
use crate::relation::RelationKind;
use crate::test_support::{RelationFixture, TID};
use crate::test_support::{
    cmp_all, col_range, cut, id_rows, img, map_of, order_by, relation_fixture, rows_spec, table_shards, u64_pk_schema,
    wide_on_disk,
};
use gnitz_expr::{CmpOp, ExprBuilder, IntArithOp, LogicalInstr, LogicalProgram, Sink};
use gnitz_wire::{
    AggDescriptor, AggFunc, ComputeMap, GroupAggs, ReadBound, ReadSink, ReadSpec, SinkKind, TypeCode, ViewBudget,
};
use gnitz_zset::repr::BatchBuilder;
use gnitz_zset::schema::{SchemaColumn, SchemaDescriptor, pk_keys_of_images};

/// Rows a fixture holds: a multiple of every period a column repeats at.
const ROWS: u64 = 3 << 17;

/// `id U64 PK` and the NOT NULL `payload` columns.
fn schema(payload: &[TypeCode]) -> SchemaDescriptor {
    u64_pk_schema(
        &payload
            .iter()
            .map(|&tc| SchemaColumn::new(tc, false))
            .collect::<Vec<_>>(),
    )
}

/// A `kind` relation over [`schema`]`(payload)`, indexed on `indexed`, holding
/// ids `0..ROWS` at weight 1 as one run of the RAM tier. `put_row` writes a
/// row's payload.
fn fixture(
    kind: RelationKind,
    payload: &[TypeCode],
    indexed: &[&[u32]],
    put_row: impl FnMut(&mut BatchBuilder, u64),
) -> RelationFixture {
    let schema = schema(payload);
    let rows = id_rows(&schema, (0..ROWS).map(|id| (id, 1)), put_row);
    let r = relation_fixture(kind, schema, indexed, [rows]);
    let table = r.relation(TID).unwrap().table();
    assert_eq!((table_shards(table).len(), table.runs().count()), (0, 1));
    r
}

/// Row `id` of the four-column fixture: `c0 = id % 512 | c1 = id % 2 | c2, a
/// permutation of the ids | c3 = id / 7`.
fn put_c(bb: &mut BatchBuilder, id: u64) {
    bb.put_u64(id % 512);
    bb.put_u64(id % 2);
    bb.put_u64(id * 179_999 % ROWS);
    bb.put_u64(id / 7);
}

/// `col < lit` over a fixed-int column, as a wire predicate.
fn lt(col: u32, lit: i64) -> Vec<u8> {
    cmp_all(&[(CmpOp::Lt, col, lit)]).to_blob_bytes()
}

/// `COUNT(*)` and `SUM(sum_col)` per group of `group_cols`, over `map`'s output.
fn fold(map: Option<ComputeMap>, group_cols: Vec<u32>, sum_col: u32) -> ReadSink {
    let aggs = vec![AggDescriptor::COUNT_STAR, AggDescriptor::of(AggFunc::Sum, sum_col)];
    ReadSink {
        map,
        kind: SinkKind::Fold {
            agg: GroupAggs { group_cols, aggs },
            also: Vec::new(),
        },
    }
}

#[test]
#[ignore = "benchmark; run with --release --ignored --nocapture --test-threads=1"]
fn scan_spec_bench() {
    const I64: TypeCode = TypeCode::I64;
    let counter = gnitz_foundation::perf::Counter::instructions();
    // `per` is the rows the read walks, or the rows it returns where it stops
    // early or walks an index.
    let cell = |label: &str, r: &RelationFixture, spec: ReadSpec, want: u64, per: u64| {
        let layout = layout_of(&r.relation(TID).unwrap().schema(), &spec.sink);
        // Untimed: the thread's pools and the heap are warm.
        black_box(
            r.scan_spec(TID, spec.clone(), layout, None, OnEvalError::Refuse)
                .unwrap(),
        );
        let (reply, instructions) =
            counter.measure(|| r.scan_spec(TID, spec, layout, None, OnEvalError::Refuse).unwrap());
        assert_eq!(reply.len() as u64, want, "{label}: reply rows");
        println!(
            "scan_spec_bench {label:<44} {want:>7} rows {:>9.1} instr/row",
            instructions as f64 / per as f64
        );
    };

    // [`put_c`]'s rows, indexed on `c2`.
    let r = fixture(RelationKind::BaseTable, &[I64; 4], &[&[3]], put_c);

    // `c2, c3, c0`.
    let copy = map_of(LogicalProgram::copy_cols(&[3, 4, 1]), &schema(&[I64; 3]));
    // `c2 + c3, c0`.
    let computed = {
        let mut eb = ExprBuilder::new();
        let (a, b) = (
            eb.emit(LogicalInstr::LoadCol { col: 3 }),
            eb.emit(LogicalInstr::LoadCol { col: 4 }),
        );
        let sum = eb.emit(LogicalInstr::IntArith { op: IntArithOp::Add, a, b });
        map_of(
            eb.build(vec![Sink::Reg(sum), Sink::Col(1)]).unwrap(),
            &schema(&[I64; 2]),
        )
    };
    let rows = |map| rows_spec(map, None).sink;
    // `c2` behind the key region, and `id, c2` as two payload columns.
    let one = map_of(LogicalProgram::copy_cols(&[3]), &schema(&[I64; 1]));
    let key_copied = map_of(LogicalProgram::copy_cols(&[0, 3]), &schema(&[TypeCode::U64, I64]));
    // Each sink over half the rows, a group per `c0` where it folds.
    let sinks = [
        ("rows", ReadSink::all_rows(), ROWS / 2),
        ("copied columns", rows(copy.clone()), ROWS / 2),
        ("one copied column", rows(one), ROWS / 2),
        ("one copied column and the key again", rows(key_copied), ROWS / 2),
        ("computed columns", rows(computed.clone()), ROWS / 2),
        ("fold", fold(None, vec![1], 3), 256),
        ("fold of computed columns", fold(computed, vec![2], 1), 256),
        ("global fold", fold(None, vec![], 3), 1),
    ];
    // A sink reads its survivors as row ranges: 256 rows long under `c0 < 256`,
    // one row long under `c1 < 1`.
    for (ranges, predicate) in [("256-row ranges", lt(1, 256)), ("1-row ranges", lt(2, 1))] {
        for (sink, sink_spec, want) in &sinks {
            let spec = ReadSpec {
                bound: ReadBound::None,
                exclude: None,
                predicate: predicate.clone(),
                sink: sink_spec.clone(),
            };
            cell(&format!("{sink}, {ranges}"), &r, spec, *want, ROWS);
        }
    }

    // The 100 smallest `c0` of the reply, which all tie, so the row's identity
    // orders them.
    let top = ReadSpec {
        predicate: lt(1, 256),
        ..rows_spec(copy.clone(), cut(100, order_by(3, false)))
    };
    cell("ORDER BY .. LIMIT 100", &r, top, 100, ROWS);
    let first = ReadSpec {
        predicate: lt(1, 256),
        ..rows_spec(copy, cut(100, vec![]))
    };
    cell("LIMIT 100", &r, first, 100, 100);
    // A cut by the key over every row, descending, ranks them all; ascending is the
    // walk's own order, which the planner ships as the cut alone: the LIMIT above.
    let key_desc = rows_spec(None, cut(100, order_by(0, true)));
    cell("ORDER BY id DESC LIMIT 100", &r, key_desc, 100, ROWS);

    // Unfiltered key ranges: every drained row survives.
    for width in [1, 64, 4096, 65_536, ROWS / 2] {
        let id = |v: u64| gnitz_wire::key_image(TypeCode::U64, v as u128);
        let bound = col_range(0, id(0), id(width - 1));
        cell(
            &format!("key range, {width} rows"),
            &r,
            ReadSpec::all_rows(bound),
            width,
            width,
        );
    }

    // `id IN (…)` over every other id: more keys than one drain chunk.
    let keys = pk_keys_of_images(8, (0..ROWS).step_by(2).map(u128::from));
    cell(
        "key set, every other id",
        &r,
        ReadSpec::all_rows(ReadBound::PkSet(keys)),
        ROWS / 2,
        ROWS / 2,
    );

    // The widest range of `c2` the index is walked for, and one row wider,
    // which scans the store under the range: a table probes each entry's row,
    // a view gathers it off a merge cursor.
    let view = fixture(RelationKind::View(ViewBudget::Plain), &[I64; 4], &[&[3]], put_c);
    for (name, r) in [("table", &r), ("view", &view)] {
        for (what, width, walks) in [("index walk", ROWS / 16, true), ("filtered scan", ROWS / 16 + 1, false)] {
            let label = format!("range, {what}, {name}");
            let bound = col_range(3, img(0), img(width as i64 - 1));
            let (source, _) = r.relation(TID).unwrap().open_read(bound.clone(), u64::MAX).unwrap();
            assert_eq!(source.walks_index(), walks, "{label}");
            cell(&label, r, ReadSpec::all_rows(bound), width, width);
        }
    }
    drop(view);

    // The same rows, the even ids in a shard and the odd ones in the RAM tier, so
    // every drain merges the two.
    let half = |parity| {
        let rows = (parity..ROWS).step_by(2).map(|id| (id, 1));
        id_rows(&schema(&[I64; 4]), rows, put_c)
    };
    let mut r = relation_fixture(RelationKind::BaseTable, schema(&[I64; 4]), &[], [half(0)]);
    r.checkpoint_base().unwrap();
    r.ingest(TID, half(1)).unwrap();
    let table = r.relation(TID).unwrap().table();
    assert_eq!((table_shards(table).len(), table.runs().count()), (1, 2));
    let spec = ReadSpec {
        bound: ReadBound::None,
        exclude: None,
        predicate: lt(1, 256),
        sink: ReadSink::all_rows(),
    };
    cell("rows, 256-row ranges, shard and RAM tier", &r, spec, ROWS / 2, ROWS);

    // `id | s | c1 = id % 2`: of the rows `c1 < 1` keeps, every other `s` is
    // out of line.
    let strings = [TypeCode::String, I64];
    let r = fixture(RelationKind::BaseTable, &strings, &[], |bb, id| {
        match id % 4 < 2 {
            true => {
                bb.put_string(&format!("a-fairly-long-out-of-line-value-{id}"));
            }
            false => {
                bb.put_string("short");
            }
        }
        bb.put_u64(id % 2);
    });
    let spec = ReadSpec {
        predicate: lt(2, 1),
        ..rows_spec(map_of(LogicalProgram::copy_cols(&[1, 2]), &schema(&strings)), None)
    };
    cell("copied STRING column, 1-row ranges", &r, spec, ROWS / 2, ROWS);

    // A wide table on disk, read for a few of its columns, and whole: one shard
    // alone, which the drain slices, then three, which it merges.
    let c0 = || rows_spec(map_of(LogicalProgram::copy_cols(&[1]), &schema(&[I64])), None);
    for (kind, name) in [
        (RelationKind::BaseTable, "table"),
        (RelationKind::View(ViewBudget::Plain), "view"),
    ] {
        for shards in [1, 3] {
            let r = wide_on_disk(kind, ROWS, shards);
            let label = |what: &str| format!("{what}, wide {name}, {shards} shard(s)");
            let filtered = |spec: ReadSpec| ReadSpec { predicate: lt(2, 1), ..spec };
            let keyed = |spec: ReadSpec| ReadSpec {
                bound: ReadBound::PkSet(pk_keys_of_images(8, (0..ROWS).step_by(16).map(u128::from))),
                ..spec
            };
            cell(
                &label("one copied column, key list"),
                &r,
                keyed(c0()),
                ROWS / 16,
                ROWS / 16,
            );
            let folded = ReadSpec { sink: fold(None, vec![1], 2), ..c0() };
            cell(&label("one copied column"), &r, c0(), ROWS, ROWS);
            cell(&label("fold"), &r, folded, 512, ROWS);
            cell(
                &label("one copied column, 1-row ranges"),
                &r,
                filtered(c0()),
                ROWS / 2,
                ROWS,
            );
            cell(
                &label("rows, 1-row ranges"),
                &r,
                filtered(rows_spec(None, None)),
                ROWS / 2,
                ROWS,
            );
        }
    }
}
