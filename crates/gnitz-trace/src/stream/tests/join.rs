use proptest::prelude::*;
use std::collections::HashMap;

use super::*;
use crate::test_support::{
    RowKey, TestTrace, certified, join_reference, keyed_schema, make_batch, make_schema_u64_i64, make_schema_u128_i64,
    pk_only_schema, pk_payload_schema, rekey_plan, zset_of,
};
use gnitz_wire::{NullKeys, RangeRel, TypeCode};
use gnitz_zset::repr::{Batch, BatchBuilder};
use gnitz_zset::schema::{SchemaColumn, SchemaDescriptor};

/// The plan the compiler would bake for this pair, through the operator's own
/// constructor rather than a look-alike.
fn plan(
    kind: JoinKind,
    delta_is_right: bool,
    delta_schema: &SchemaDescriptor,
    trace_schema: &SchemaDescriptor,
) -> JoinPlan {
    JoinPlan::from_wire(kind, delta_is_right, delta_schema, trace_schema).expect("fixture join plan is well-formed")
}

// -----------------------------------------------------------------------
// The output schema
// -----------------------------------------------------------------------

/// The output is the key — the shared one, or under `Cross` the pair of both
/// PKs — then the left payload, then the right, whichever port the delta
/// arrives on.
#[test]
fn the_output_lays_out_the_key_then_both_payloads() {
    use TypeCode::*;
    let u128_string = SchemaDescriptor::new(
        &[SchemaColumn::new(U128, false), SchemaColumn::new(String, false)],
        &[0],
    );
    let compound = SchemaDescriptor::new(&[SchemaColumn::new(U64, false); 4], &[1, 2]);
    /// `(kind, left, right, output PK columns, output column types)`.
    type Case = (
        JoinKind,
        SchemaDescriptor,
        SchemaDescriptor,
        &'static [u32],
        &'static [TypeCode],
    );
    let cases: [Case; 3] = [
        (
            JoinKind::EQUI,
            make_schema_u128_i64(),
            u128_string,
            &[0],
            &[U128, I64, String],
        ),
        (
            JoinKind::Cross,
            make_schema_u128_i64(),
            u128_string,
            &[0, 1],
            &[U128, U128, I64, String],
        ),
        (
            JoinKind::EQUI,
            compound,
            pk_payload_schema(&[U64; 2]),
            &[0, 1],
            &[U64, U64, U64, U64, I64],
        ),
    ];
    for (kind, left, right, pk, types) in cases {
        let joined = plan(kind, false, &left, &right).output_schema;
        assert_eq!(
            plan(kind, true, &right, &left).output_schema,
            joined,
            "{kind:?}: the delta's port"
        );
        assert_eq!(joined.pk_cols(), pk, "{kind:?}");
        let got: Vec<TypeCode> = joined.columns().iter().map(|c| c.type_code).collect();
        assert_eq!(got, types, "{kind:?}");
    }
}

/// A keyed join reads one side's PK region as the other's, so a mismatched pair
/// is refused — including one whose strides agree but whose OPK images differ by
/// the sign flip.
#[test]
fn a_keyed_join_refuses_mismatched_pk_types() {
    let signed = pk_payload_schema(&[TypeCode::I64]);
    let unsigned = pk_payload_schema(&[TypeCode::U64]);
    let narrow = pk_payload_schema(&[TypeCode::U32]);
    for kind in [JoinKind::EQUI, JoinKind::range(RangeRel::Lt)] {
        for (a, b) in [(&signed, &unsigned), (&unsigned, &narrow)] {
            let err = JoinPlan::from_wire(kind, false, a, b)
                .err()
                .expect("a keyed join must refuse mismatched PK types")
                .to_string();
            assert!(err.contains("PK column types differ"), "{kind:?}: {err}");
        }
    }
    // The keyless join reads neither key, so it takes any pair.
    assert!(JoinPlan::from_wire(JoinKind::Cross, false, &signed, &narrow).is_ok());
}

/// An equal-key walk claims its output consolidated where it writes the rows
/// in output order: a delta run against one trace row on either port, and
/// several against several where the trace's columns lead the payload. The
/// claim is verified as it is raised.
#[test]
fn an_equi_join_claims_the_output_it_writes_in_order() {
    let schema = make_schema_u64_i64();
    let trace = TestTrace::dealt(
        &certified(make_batch(&schema, &[(1, 1, 100), (1, 1, 200), (2, 1, 300)])),
        1,
    );
    let cases = [
        (&[(1, 1, 10), (2, 1, 20)], &[false, true][..]),
        (&[(2, 1, 20), (2, 1, 21)], &[false, true]),
        (&[(1, 1, 10), (1, 1, 11)], &[true]),
    ];
    for (rows, ports) in cases {
        for &delta_is_right in ports {
            let p = plan(JoinKind::EQUI, delta_is_right, &schema, &schema);
            let out = op_join_delta_trace(
                &certified(make_batch(&schema, &rows[..])),
                &mut |f, l| trace.cursor_within(f, l),
                &p,
            );
            assert!(out.is_consolidated(), "{rows:?}, right={delta_is_right}");
        }
    }
}

/// A plan over a clamp's input history joins what it would join over the clamp's
/// output integral: each trace weight clamped, and a row clamped to 0 met by
/// nothing — under both kinds, on both ports, and with the history in one run
/// or summed across two.
#[test]
fn a_clamped_trace_joins_the_clamp_of_its_history() {
    use gnitz_wire::ClampKind;
    let schema = make_schema_u64_i64();
    // Several delta rows per key, so a dropped pairing sits between kept ones.
    let delta = certified(make_batch(
        &schema,
        &[(1, 1, 10), (1, 2, 11), (2, 1, 20), (3, 3, 30), (3, 1, 31), (4, 1, 40)],
    ));
    let summed = certified(make_batch(
        &schema,
        &[(1, 2, 100), (1, -1, 101), (2, 1, 200), (3, 3, 300), (3, -2, 301)],
    ));
    // Two runs summing to `summed`, the last row cancelling across them.
    let older = certified(make_batch(
        &schema,
        &[
            (1, 1, 100),
            (1, -1, 101),
            (2, 1, 200),
            (3, 1, 300),
            (3, -2, 301),
            (4, 1, 400),
        ],
    ));
    let newer = certified(make_batch(&schema, &[(1, 1, 100), (3, 2, 300), (4, -1, 400)]));
    let mut one_run = TestTrace::new(schema);
    one_run.ingest(summed);
    let mut two_runs = TestTrace::new(schema);
    two_runs.ingest(older);
    two_runs.ingest(newer);
    for (kind, clamped) in [
        (ClampKind::Distinct, [(1, 1, 100), (2, 1, 200), (3, 1, 300)]),
        (ClampKind::PositivePart, [(1, 2, 100), (2, 1, 200), (3, 3, 300)]),
    ] {
        let clamped = certified(make_batch(&schema, &clamped));
        for delta_is_right in [false, true] {
            let (want, _) = join_reference(JoinKind::EQUI, delta_is_right, &schema, &schema, &delta, &clamped);
            assert!(!want.is_empty(), "premise: the clamped trace matches something");
            let capped = plan(JoinKind::EQUI, delta_is_right, &schema, &schema).clamped_trace(kind);
            for (runs, hist) in [(1, &one_run), (2, &two_runs)] {
                let got = op_join_delta_trace(&delta, &mut |f, l| hist.cursor_within(f, l), &capped);
                assert_eq!(
                    zset_of(&got, capped.output_schema()),
                    want,
                    "{kind:?} delta_is_right={delta_is_right} runs={runs}"
                );
            }
        }
    }
}

// -----------------------------------------------------------------------
// Delta-trace versus a brute-force reference
// -----------------------------------------------------------------------

/// A side of a join: PK columns of the drawn types and one payload column of
/// the drawn type; `wide` adds a nullable I64 and a STRING, the columns a
/// null-merge or blob-relocation bug in the emit loop would show up in.
fn side_schema(pk: &[TypeCode], payload: TypeCode, wide: bool) -> SchemaDescriptor {
    let wide_cols = [
        SchemaColumn::new(TypeCode::I64, true),
        SchemaColumn::new(TypeCode::String, false),
    ];
    let payload = [
        &[SchemaColumn::new(payload, false)][..],
        if wide { &wide_cols } else { &[] },
    ]
    .concat();
    keyed_schema(pk, &payload)
}

/// Payload strings for the `wide` sides: an empty one, one short enough to stay
/// inline, and two that live in the blob heap.
const FIXTURE_STRINGS: [&[u8]; 4] = [
    b"",
    b"abc",
    b"a-long-string-past-the-inline-limit",
    b"another-long-payload-string",
];

/// `(per-column slot, weight, payload)` rows over `n_pk` key columns. A slot is
/// `0..4` in a column's last OPK byte — so dense eq groups, boundary equality and
/// non-matching groups are common, and a wide column shares all its leading
/// bytes — or the maximal all-`0xFF` image. Weights reach `±2^32`, whose
/// products wrap to the zero that is no Z-set element.
fn arb_side_rows(n_pk: usize) -> impl Strategy<Value = Vec<(Vec<Option<u8>>, i64, i64)>> {
    let slot = prop_oneof![9 => (0u8..4).prop_map(Some), 1 => Just(None)];
    let weight = prop_oneof![8 => -2i64..=2, 1 => Just(1 << 32), 1 => Just(-(1 << 32))];
    prop::collection::vec((prop::collection::vec(slot, n_pk), weight, -2i64..2), 0..10)
}

/// `rows` over `schema`, unconsolidated. On a wide schema the extra cells are
/// derived from the payload, so equal payloads stay equal cell for cell.
fn side_batch(schema: &SchemaDescriptor, rows: &[(Vec<Option<u8>>, i64, i64)]) -> Batch {
    let wide = schema.num_payload_cols() > 1;
    let mut b = BatchBuilder::new(schema);
    for (slots, w, val) in rows {
        let mut pk = Vec::new();
        for (&c, slot) in schema.pk_cols().iter().zip(slots) {
            let size = schema.columns()[c as usize].size();
            match slot {
                Some(v) => pk.extend((1..size).map(|_| 0).chain([*v])),
                None => pk.extend(std::iter::repeat_n(0xFF, size)),
            }
        }
        b.begin_row_bytes(&pk, *w);
        b.put_int(*val as u128);
        if wide {
            match *val < 0 {
                true => {
                    b.put_null();
                }
                false => {
                    b.put_int(val.wrapping_mul(3) as u128);
                }
            }
            b.put_blob(FIXTURE_STRINGS[val.rem_euclid(FIXTURE_STRINGS.len() as i64) as usize]);
        }
        b.end_row();
    }
    b.finish()
}

fn arb_pk_types(n: std::ops::RangeInclusive<usize>) -> impl Strategy<Value = Vec<TypeCode>> {
    use TypeCode::*;
    prop::collection::vec(prop::sample::select(&[U8, I32, U64, U128][..]), n)
}

fn arb_payload_type() -> impl Strategy<Value = TypeCode> {
    use TypeCode::*;
    prop::sample::select(&[U8, I16, I32, I64, U128][..])
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    /// Every join kind matches the brute-force reference over random delta and
    /// trace batches, on either side, for all four rels, over one to three key
    /// columns of mixed widths. Each side draws its payload on its own, and
    /// under `Cross` its own key, so a probe that split the output at the wrong
    /// side's width shows.
    #[test]
    fn join_dt_matches_reference(
        (kind, delta_is_right, (d_pk, t_pk), (d_pay, d_wide), (t_pay, t_wide)) in (
            prop_oneof![
                Just(JoinKind::EQUI),
                prop::sample::select(RangeRel::ALL).prop_map(JoinKind::range),
                Just(JoinKind::Cross),
            ],
            any::<bool>(),
            (arb_payload_type(), any::<bool>()),
            (arb_payload_type(), any::<bool>()),
        ).prop_flat_map(|(kind, delta_is_right, d, t)| {
            // A cross join's output key is both PK regions, so the pair must fit
            // inside MAX_PK_COLUMNS.
            let keys = match kind {
                JoinKind::Cross => (arb_pk_types(1..=2), arb_pk_types(1..=2)).boxed(),
                _ => arb_pk_types(1..=3).prop_map(|k| (k.clone(), k)).boxed(),
            };
            (Just(kind), Just(delta_is_right), keys, Just(d), Just(t))
        }),
        (delta_rows, trace_rows) in (arb_side_rows(3), arb_side_rows(3)),
    ) {
        let d_schema = side_schema(&d_pk, d_pay, d_wide);
        let t_schema = side_schema(&t_pk, t_pay, t_wide);
        let delta = side_batch(&d_schema, &delta_rows);
        let trace = side_batch(&t_schema, &trace_rows);
        assert_matches_reference(kind, delta_is_right, d_schema, t_schema, &delta, &trace);
    }
}

/// Assert the join's output matches [`join_reference`] on the Z-Set it denotes *and*
/// on the raw row count — the count is what catches an equal-and-opposite
/// miss/spurious pair that the folded Z-Set alone hides — over the trace as one
/// consolidated run and as its raw rows dealt round-robin into three, each
/// consolidated alone, so an element can cancel across runs.
fn assert_matches_reference(
    kind: JoinKind,
    delta_is_right: bool,
    delta_schema: SchemaDescriptor,
    trace_schema: SchemaDescriptor,
    delta: &Batch,
    trace: &Batch,
) {
    let p = plan(kind, delta_is_right, &delta_schema, &trace_schema);
    let delta = &delta.to_consolidated();
    let folded = trace.to_consolidated();
    let (want, want_rows) = join_reference(kind, delta_is_right, &delta_schema, &trace_schema, delta, &folded);
    for runs in [1, 3] {
        let trace = TestTrace::dealt(trace, runs);
        let out = op_join_delta_trace(delta, &mut |f, l| trace.cursor_within(f, l), &p);
        let at = format!("kind={kind:?} delta_is_right={delta_is_right}, {runs} runs");
        assert_eq!(out.len(), want_rows, "{at}: row count");
        assert_eq!(zset_of(&out, &p.output_schema), want, "{at}: z-set");
    }
}

/// A plan reused over several epochs, through the thread's reused pairings
/// buffer, writes per epoch exactly what a fresh plan writes: rows, order and
/// weights. The epochs differ in size and in what they match, one matching
/// nothing, so a pairing left over from an earlier epoch would show.
#[test]
fn a_reused_plan_writes_what_a_fresh_one_writes() {
    let schema = side_schema(&[TypeCode::U64], TypeCode::I64, true);
    let row = |slot: u8, w: i64, val: i64| (vec![Some(slot)], w, val);
    let trace = side_batch(
        &schema,
        &[row(0, 1, 2), row(1, 2, 3), row(1, 1, 7), row(3, -1, 6), row(3, 1, 2)],
    );
    let trace = TestTrace::dealt(&trace, 2);
    let epochs = [
        vec![row(0, 1, 3), row(1, 1, 2), row(1, -1, 6), row(3, 2, 7)],
        vec![row(2, 1, 2)],
        vec![row(1, 1, 3)],
        vec![row(0, 1, 2), row(1, 3, 7), row(2, 1, 6), row(3, -2, 3)],
    ];
    let kinds = [
        JoinKind::EQUI,
        JoinKind::range(RangeRel::Lt),
        JoinKind::range(RangeRel::Ge),
        JoinKind::Cross,
    ];
    for kind in kinds {
        for delta_is_right in [false, true] {
            let reused = plan(kind, delta_is_right, &schema, &schema);
            for (e, rows) in epochs.iter().enumerate() {
                let delta = side_batch(&schema, rows).into_consolidated();
                let fresh = plan(kind, delta_is_right, &schema, &schema);
                let mut open = |f: &[u8], l: &[u8]| trace.cursor_within(f, l);
                let got = op_join_delta_trace(&delta, &mut open, &reused);
                let want = op_join_delta_trace(&delta, &mut open, &fresh);
                let at = format!("kind={kind:?} delta_is_right={delta_is_right} epoch {e}");
                assert_eq!(got.len(), want.len(), "{at}: row count");
                assert_eq!(got.pk(), want.pk(), "{at}: keys");
                assert_eq!(got.weight(), want.weight(), "{at}: weights");
                assert_eq!(
                    zset_of(&got, &reused.output_schema),
                    zset_of(&want, &fresh.output_schema),
                    "{at}"
                );
            }
        }
    }
}

// -----------------------------------------------------------------------
// RangeProbe::span, over 1-byte slots so the keys are exact-comparable
// -----------------------------------------------------------------------

/// A span is exact: for a delta group `first ..= last` of one eq group under
/// every rel, `[start, end)` holds exactly the keys of that eq group whose slot
/// stands in `rel` to the slot of `first` or of `last` — the delta on the
/// right, so `rel` reads as the trace's relation to it — and, where the group's
/// weights sum to zero, exactly those standing so to one of them alone; `None`
/// only when no key does. Over one and two `U8` columns, at the slots and eq
/// groups where the cut arithmetic carries; a span is one key interval, so
/// keys of the eq group and its neighbours show any key it holds outside.
#[test]
fn a_span_holds_exactly_the_keys_rel_admits() {
    const EDGES: [u8; 6] = [0x00, 0x01, 0x07, 0x7F, 0xFE, 0xFF];
    for len in [1usize, 2] {
        let schema = pk_only_schema(&vec![TypeCode::U8; len]);
        let keys: Vec<Vec<u8>> = (0..1usize << (8 * len))
            .map(|k| k.to_be_bytes()[size_of::<usize>() - len..].to_vec())
            .collect();
        let pks: Vec<&Vec<u8>> = keys.iter().filter(|k| k.iter().all(|b| EDGES.contains(b))).collect();
        let groups = pks.iter().flat_map(|&first| {
            let eq = &first[..len - 1];
            (pks.iter())
                .filter(move |last| last[..len - 1] == *eq && last >= &&first)
                .map(move |&last| (first, last))
        });
        for (first, last) in groups {
            // The eq group's keys and its neighbours', as integers.
            let eq = |k: &[u8]| k[..len - 1].iter().fold(0i32, |n, &b| n << 8 | i32::from(b));
            let near: Vec<&Vec<u8>> = keys.iter().filter(|k| (eq(k) - eq(first)).abs() <= 1).collect();
            for &rel in RangeRel::ALL {
                let admits = |k: &[u8], by: &[u8]| {
                    let ((k_eq, s), (eq, d)) = (k.split_at(len - 1), by.split_at(len - 1));
                    k_eq == eq
                        && match rel {
                            RangeRel::Lt => s < d,
                            RangeRel::Le => s <= d,
                            RangeRel::Gt => s > d,
                            RangeRel::Ge => s >= d,
                        }
                };
                let probe = RangeProbe::new(&schema, rel, true);
                for zero in [false, true] {
                    let want: Vec<&Vec<u8>> = (near.iter().copied())
                        .filter(|k| match zero {
                            false => admits(k, first) || admits(k, last),
                            true => admits(k, first) != admits(k, last),
                        })
                        .collect();
                    let got: Vec<&Vec<u8>> = match probe.span(first, last, zero) {
                        None => Vec::new(),
                        Some((start, end)) => (near.iter().copied())
                            .filter(|k| {
                                k.as_slice() >= start.pk_bytes()
                                    && end.as_ref().is_none_or(|e| k.as_slice() < e.pk_bytes())
                            })
                            .collect(),
                    };
                    assert_eq!(got, want, "first={first:02x?} last={last:02x?} rel={rel:?} zero={zero}");
                }
            }
        }
    }
}

// -----------------------------------------------------------------------
// A trace read off the relation it re-keys
// -----------------------------------------------------------------------

/// `(a, b | s, v)`: a two-column key, a string and a nullable integer.
fn keyed_source() -> SchemaDescriptor {
    use TypeCode::*;
    SchemaDescriptor::new(
        &[
            SchemaColumn::new(I64, false),
            SchemaColumn::new(U64, false),
            SchemaColumn::new(String, false),
            SchemaColumn::new(I64, true),
        ],
        &[0, 1],
    )
}

/// `rows` of [`keyed_source`], each `(a, b, weight)`, with a long string that
/// repeats and a NULL in every third `v`.
fn keyed_source_batch(rows: &[(i64, u64, i64)]) -> Batch {
    let schema = keyed_source();
    let mut b = BatchBuilder::new(&schema);
    for &(a, k, w) in rows {
        b.begin_row_natives(&[a as u128, k as u128], w);
        b.put_string(&format!("a string long enough for the heap, number {}", k % 3));
        b.put_opt_int((k % 3 != 0).then_some((a * 100 + k as i64) as u128));
        b.end_row();
    }
    b.finish().into_consolidated()
}

/// A join whose trace is read off its source is the join over the stored trace:
/// keyed on the whole PK and on a prefix of it, with the kept columns in any
/// order and a PK column among them, on either port, over one run and three.
#[test]
fn a_join_over_its_traces_source_is_the_join_over_the_trace() {
    let source_schema = keyed_source();
    let source = keyed_source_batch(&[
        (-3, 1, 1),
        (-3, 2, 1),
        (1, 0, 2),
        (1, 4, 1),
        (1, 5, -1),
        (2, 9, 1),
        (7, 3, 1),
        (7, 6, 1),
    ]);
    // (key columns, kept columns)
    let cases: &[(&[u32], &[u32])] = &[
        (&[0], &[1, 2, 3]),
        (&[0], &[3, 2]),
        (&[0], &[]),
        (&[0, 1], &[2, 3]),
        (&[0, 1], &[3, 1, 0, 2]),
    ];
    for &(key, keep) in cases {
        let mut map = rekey_plan(&source_schema, key, keep, NullKeys::Drop);
        let trace = map.evaluate_map_batch(&source.as_mem_batch()).into_consolidated();
        let trace_schema = *map.output_schema();

        // A delta on the same key: a payload of its own, keys present and absent.
        let delta_schema = SchemaDescriptor::new(
            &key.iter()
                .map(|&c| source_schema.columns()[c as usize])
                .chain([SchemaColumn::new(TypeCode::I64, false)])
                .collect::<Vec<_>>(),
            &(0..key.len() as u32).collect::<Vec<_>>(),
        );
        let mut d = BatchBuilder::new(&delta_schema);
        for (a, k, w) in [
            (-9i64, 0u64, 1i64),
            (-3, 2, 2),
            (1, 4, -1),
            (1, 5, 1),
            (5, 5, 1),
            (7, 6, 3),
            (8, 0, 1),
        ] {
            let pk: Vec<u128> = [a as u128, k as u128][..key.len()].to_vec();
            d.begin_row_natives(&pk, w);
            d.put_int((a * 7) as u128);
            d.end_row();
        }
        let delta = d.finish().into_consolidated();

        for delta_is_right in [false, true] {
            let stored = plan(JoinKind::EQUI, delta_is_right, &delta_schema, &trace_schema);
            let (want, _) = join_reference(
                JoinKind::EQUI,
                delta_is_right,
                &delta_schema,
                &trace_schema,
                &delta,
                &trace,
            );
            let over = JoinPlan::over_source(delta_is_right, &delta_schema, &source_schema, &map).unwrap();
            assert!(over.output_schema.same_layout(&stored.output_schema));
            assert!(!want.is_empty(), "premise: key {key:?} matches something");
            for runs in [1, 3] {
                let source = TestTrace::dealt(&source, runs);
                let got = op_join_delta_trace(&delta, &mut |f, l| source.cursor_within(f, l), &over);
                assert_eq!(
                    zset_of(&got, &over.output_schema),
                    want,
                    "key {key:?} keep {keep:?} delta_is_right={delta_is_right} runs={runs}"
                );
            }
        }
    }
}

/// A trace that is no re-key of its source onto leading PK columns is refused:
/// a key that skips the first PK column, runs out of PK order, or is a payload
/// column.
#[test]
fn over_source_refuses_a_trace_its_source_does_not_prefix() {
    let source = keyed_source();
    let col = |c: u32| source.columns()[c as usize];
    for key in [&[1u32][..], &[1, 0], &[3]] {
        let delta = pk_only_schema(&key.iter().map(|&c| col(c).type_code).collect::<Vec<_>>());
        let map = rekey_plan(&source, key, &[2], NullKeys::Drop);
        assert!(
            JoinPlan::over_source(false, &delta, &source, &map).is_err(),
            "key {key:?}"
        );
    }
    let delta = SchemaDescriptor::new(&[col(0)], &[0]);
    assert!(JoinPlan::over_source(false, &delta, &source, &rekey_plan(&source, &[0], &[2], NullKeys::Drop)).is_ok());
}

// -----------------------------------------------------------------------
// The zero-skipping range walk
// -----------------------------------------------------------------------

/// `z`'s trace payload, every delta column dropped (the key among them: a range
/// join writes the delta row's key), as a Z-set over that payload alone.
fn trace_projection(
    z: HashMap<RowKey, i64>,
    delta_is_right: bool,
    d_n: usize,
    t_n: usize,
) -> HashMap<Vec<Option<Vec<u8>>>, i64> {
    // The output payload is the left side's, then the right's.
    let first = if delta_is_right { 0 } else { d_n };
    let mut out = HashMap::new();
    for ((_, vals), w) in z {
        *out.entry(vals[first..first + t_n].to_vec()).or_insert(0i64) += w;
    }
    out.retain(|_, w| *w != 0);
    out
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(4096))]

    /// Seeking past the trace spans a delta run cancels over writes, once the
    /// delta's columns are dropped, the Z-set the full walk writes, and never
    /// more rows.
    #[test]
    fn zero_skipping_walk_matches_the_full_walk_under_projection(
        (rel, delta_is_right, pk, (d_pay, d_wide), (t_pay, t_wide)) in (
            prop::sample::select(RangeRel::ALL),
            any::<bool>(),
            arb_pk_types(1..=3),
            (arb_payload_type(), any::<bool>()),
            (arb_payload_type(), any::<bool>()),
        ),
        (delta_rows, trace_rows) in (arb_side_rows(3), arb_side_rows(3)),
    ) {
        let d_schema = side_schema(&pk, d_pay, d_wide);
        let t_schema = side_schema(&pk, t_pay, t_wide);
        let delta = side_batch(&d_schema, &delta_rows).to_consolidated();
        // Also with each trace row's payload its own, so a weight credited to the
        // wrong trace row cannot hide behind an equal payload.
        let unique: Vec<_> = trace_rows.iter().enumerate().map(|(i, (k, w, _))| (k.clone(), *w, i as i64)).collect();
        for trace_rows in [&trace_rows, &unique] {
            let trace = side_batch(&t_schema, trace_rows);
            let full = plan(JoinKind::range(rel), delta_is_right, &d_schema, &t_schema);
            let skip = plan(JoinKind::range(rel), delta_is_right, &d_schema, &t_schema).weight_only_delta();
            let (d_n, t_n) = (d_schema.num_payload_cols(), t_schema.num_payload_cols());
            for runs in [1, 3] {
                let trace = TestTrace::dealt(&trace, runs);
                let a = op_join_delta_trace(&delta, &mut |f, l| trace.cursor_within(f, l), &full);
                let b = op_join_delta_trace(&delta, &mut |f, l| trace.cursor_within(f, l), &skip);
                prop_assert!(b.len() <= a.len());
                prop_assert_eq!(
                    trace_projection(zset_of(&b, &skip.output_schema), delta_is_right, d_n, t_n),
                    trace_projection(zset_of(&a, &full.output_schema), delta_is_right, d_n, t_n),
                    "rel={:?} delta_is_right={} runs={}", rel, delta_is_right, runs
                );
            }
        }
    }
}

/// A clock tick — its old bound retracted, its new one inserted — against a
/// window of trace rows, under `trace.ts > clock` (rows expire) and `trace.ts
/// <= clock` (rows come due): the full walk writes the rows on the far side of
/// the old bound twice, the zero-skipping walk only the rows between the bounds.
#[test]
fn a_clock_tick_writes_only_the_rows_it_crosses() {
    let schema = make_schema_u64_i64();
    let trace_rows: Vec<(u64, i64, i64)> = (0..1000).map(|i| (i, 1, i as i64)).collect();
    let trace = TestTrace::dealt(&make_batch(&schema, &trace_rows), 1);
    // The clock is the right side: it moves 500 -> 510.
    let delta = make_batch(&schema, &[(500, -1, 0), (510, 1, 0)]).to_consolidated();
    for (rel, full_len, weight) in [(RangeRel::Gt, 10 + 2 * 489, -1), (RangeRel::Le, 2 * 501 + 10, 1)] {
        let full = plan(JoinKind::range(rel), true, &schema, &schema);
        let skip = plan(JoinKind::range(rel), true, &schema, &schema).weight_only_delta();
        let a = op_join_delta_trace(&delta, &mut |f, l| trace.cursor_within(f, l), &full);
        let b = op_join_delta_trace(&delta, &mut |f, l| trace.cursor_within(f, l), &skip);
        assert_eq!(a.len(), full_len, "{rel:?}");
        assert_eq!(b.len(), 10, "{rel:?}");
        assert!((0..b.len()).all(|r| b.get_weight(r) == weight), "{rel:?}");
    }
}
