use super::*;
use crate::query::compiler::fixtures::*;
use crate::test_support::{
    make_schema_u64_i64, map_copy, pk_payload_schema, scan_keyed, scan_routed, self_typed_slots, u64_pk_schema,
};
use gnitz_foundation::rng::mix;
use gnitz_wire::{Circuit, JoinKind, NullKeys, RangeRel, ReadBound, ReduceKind, TypeCode};
use gnitz_zset::algebra::{Placement, Slot};
use gnitz_zset::repr::BatchBuilder;
use gnitz_zset::schema::SchemaColumn;

/// A registry for one worker of four: a view computed whole by one worker keeps
/// no route.
fn of_four<S: Into<Source>>(rows: impl IntoIterator<Item = (u64, S)>) -> RelationRegistry {
    sources_at(Slot::new(0, 4), rows)
}

/// A U64 PK and five I64 payload columns: every key a fixture names is payload.
fn wide_schema() -> SchemaDescriptor {
    u64_pk_schema(&[SchemaColumn::new(TypeCode::I64, false); 5])
}

/// A source's route without its key, `Stays` for none: the routing decision a
/// test compares.
#[derive(Debug, PartialEq)]
enum Route {
    Stays,
    Broadcast,
    Keyed,
}

fn route(plan: Option<&Rc<ScatterPlan>>) -> Route {
    match plan {
        None => Route::Stays,
        Some(plan) if plan.is_broadcast() => Route::Broadcast,
        Some(_) => Route::Keyed,
    }
}

/// The routes of sources 7 and 9.
fn routes(meta: &ViewMeta) -> [Route; 2] {
    [7, 9].map(|tid| route(meta.source_route(tid).map(|r| &r.plan)))
}

/// A range join: a pure range over a one-slot key, a band over a wider one.
const RANGE: JoinKind = JoinKind::range(RangeRel::Lt);

/// `d ⋈ I(d)`: the smallest circuit in which `d`'s source reaches a join.
fn join_with_own_trace(c: &mut Circuit, d: NodeId, kind: JoinKind) -> NodeId {
    c.join([d, d], [d, d], kind)
}

/// A scan of `source` stating `cols` of [`wide_schema`] as its scatter key.
fn scattered(c: &mut Circuit, source: u64, cols: &[u32]) -> NodeId {
    c.input_scattered(source, ReadBound::None, Some(self_typed_slots(&wide_schema(), cols)))
        .unwrap()
}

/// `input` re-keyed onto `cols` of [`wide_schema`].
fn rekeyed(c: &mut Circuit, input: NodeId, cols: &[u32]) -> NodeId {
    reindex(c, input, &self_typed_slots(&wide_schema(), cols))
}

/// How many leading slots of a `key_len`-slot key a join of `kind` co-locates
/// its sides by: an equi join's whole key, a range join's equality prefix, none
/// of a cross join's.
fn routed(kind: JoinKind, key_len: usize) -> usize {
    match kind {
        JoinKind::Equi { .. } => key_len,
        JoinKind::Range { .. } => key_len - 1,
        JoinKind::Cross => 0,
    }
}

/// [`scan_routed`] by the slots a join of `kind` routes `key` by.
fn scan_joined(c: &mut Circuit, source: u64, key: &[gnitz_wire::ReindexSlot], kind: JoinKind) -> NodeId {
    scan_routed(c, source, key, routed(kind, key.len()))
}

/// `input` re-keyed onto `key`.
fn reindex(c: &mut Circuit, input: NodeId, key: &[gnitz_wire::ReindexSlot]) -> NodeId {
    c.map_reindex(input, key, &[0], NullKeys::Keep)
}

/// `relay` is keyed and splits rows by the join key over `cols` of `schema`: it
/// sends every row of a probe whose columns all differ where that key does.
fn assert_routes_by(relay: Option<&Rc<ScatterPlan>>, schema: &SchemaDescriptor, cols: &[u32]) {
    let got = relay.expect("a keyed relay");
    let mut bb = BatchBuilder::new(schema);
    for i in 0..64u64 {
        bb.begin_row(i as u128, 1);
        for c in 0..schema.num_payload_cols() as u64 {
            bb.put_u64(mix(i << 8 | c));
        }
        bb.end_row();
    }
    let probe = bb.finish();
    let want = ScatterPlan::join(schema, &self_typed_slots(schema, cols)).unwrap();
    let (mut got_lists, mut want_lists) = (Vec::new(), Vec::new());
    assert_eq!(
        got.route(&probe.as_mem_batch(), &mut got_lists, 4),
        want.route(&probe.as_mem_batch(), &mut want_lists, 4)
    );
}

// ── A join's sources ────────────────────────────────────────────────────

/// The two-term join of sources 7 and 9, each reindexed on `key_cols` and
/// optionally clamped to a set, behind an output shard.
fn join_meta_in<'a>(kind: JoinKind, key_cols: &[u32], distinct: [bool; 2], ext: &'a RelationRegistry) -> ViewMeta<'a> {
    let mut c = Circuit::default();
    let deltas = [(7, distinct[0]), (9, distinct[1])].map(|(source, set)| {
        let schema = ext.relation(source).expect("a registered source").schema();
        let keyed = scan_joined(&mut c, source, &self_typed_slots(&schema, key_cols), kind);
        match set {
            true => c.distinct(keyed),
            false => keyed,
        }
    });
    let joined = c.join(deltas, deltas, kind);
    c.shard(joined);
    routing(&c, ext).expect("fixture routes")
}

/// A source's relay follows what its join needs co-located and what is already
/// in place: a keyed join's sources meet on the key's owner unless they sit there
/// or a replicated partner makes every match locally; a keyless join's matches
/// share no key, so a partitioned source is broadcast.
#[test]
fn a_joins_sources_relay_only_where_their_matches_are_not_already_local() {
    use Route::{Broadcast, Keyed, Stays};
    let base = Source::from(make_schema_u64_i64());
    let replicated = base.placed(Placement::Replicated);
    // Compound PK (a, b) at columns 0, 1; column 2 is payload.
    let compound = Source::from(pk_payload_schema(&[TypeCode::U64; 2]));
    let clustered = compound.placed(Placement::keyed(&compound.schema, 1));
    let plain = [false; 2];
    /// `(why, join kind, key columns, set-clamped sides, sources 7 and 9, their routes)`.
    type Case = (
        &'static str,
        JoinKind,
        &'static [u32],
        [bool; 2],
        [Source; 2],
        [Route; 2],
    );
    let cases: [Case; 14] = [
        (
            "the key is the PK sequence both sides are placed by",
            JoinKind::EQUI,
            &[0, 1],
            plain,
            [compound; 2],
            [Stays, Stays],
        ),
        (
            "the permuted PK is not the distribution prefix",
            JoinKind::EQUI,
            &[1, 0],
            plain,
            [compound; 2],
            [Keyed, Keyed],
        ),
        ("a payload key", JoinKind::EQUI, &[1], plain, [base; 2], [Keyed, Keyed]),
        (
            "a replicated partner: the partitioned side joins its full local copy",
            JoinKind::EQUI,
            &[1],
            plain,
            [replicated, base],
            [Stays, Stays],
        ),
        (
            "replicated ⋈ replicated",
            JoinKind::EQUI,
            &[1],
            plain,
            [replicated; 2],
            [Stays, Stays],
        ),
        (
            "a partitioned side clamped to a set needs every row of a key on one worker",
            JoinKind::EQUI,
            &[1],
            [false, true],
            [replicated, base],
            [Stays, Keyed],
        ),
        (
            "a replicated side clamps its whole copy on every worker",
            JoinKind::EQUI,
            &[1],
            [true, false],
            [replicated, base],
            [Stays, Stays],
        ),
        (
            "a band join's equality prefix is the CLUSTER BY key",
            RANGE,
            &[0, 1],
            plain,
            [clustered; 2],
            [Stays, Stays],
        ),
        (
            "the full-PK distribution is wider than a band join's equality prefix",
            RANGE,
            &[0, 1],
            plain,
            [compound; 2],
            [Keyed, Keyed],
        ),
        (
            "a band join beside a replicated partner",
            RANGE,
            &[0, 1],
            plain,
            [compound.placed(Placement::Replicated), compound],
            [Stays, Stays],
        ),
        (
            "an equi join on the key its sources are placed by",
            JoinKind::EQUI,
            &[0],
            plain,
            [base; 2],
            [Stays, Stays],
        ),
        (
            "a pure-range join's matches spread over the whole other side",
            RANGE,
            &[0],
            plain,
            [base; 2],
            [Broadcast, Broadcast],
        ),
        (
            "a cross join's too",
            JoinKind::Cross,
            &[0],
            plain,
            [base; 2],
            [Broadcast, Broadcast],
        ),
        (
            "a replicated source already holds what a broadcast would hand it",
            RANGE,
            &[1],
            plain,
            [replicated, base],
            [Stays, Broadcast],
        ),
    ];
    for (why, kind, key_cols, distinct, [a, b], want) in cases {
        let ext = of_four([(7, a), (9, b)]);
        let meta = join_meta_in(kind, key_cols, distinct, &ext);
        assert_eq!(routes(&meta), want, "{why}");
    }
}

/// A view one worker computes whole relays nothing. A key a relay would route
/// by is validated all the same: a restart may launch more workers.
#[test]
fn a_self_contained_view_keeps_no_route_and_still_validates_its_keys() {
    let joined = |key: &[gnitz_wire::ReindexSlot]| {
        let mut c = Circuit::default();
        let deltas = [7, 9].map(|source| scan_keyed(&mut c, source, key));
        c.join(deltas, deltas, JoinKind::EQUI);
        c
    };
    let base = Source::from(make_schema_u64_i64());
    let replicated = base.placed(Placement::Replicated);
    let on_payload = self_typed_slots(&base.schema, &[1]);

    let solo = sources_at(Slot::SOLO, [(7, base), (9, base)]);
    for (why, registry) in [
        ("one worker", &solo),
        ("every source replicated", &of_four([(7, replicated), (9, replicated)])),
    ] {
        let meta = routing(&joined(&on_payload), registry).unwrap();
        assert!(meta.self_contained, "{why}");
        assert_eq!(routes(&meta), [Route::Stays, Route::Stays], "{why}");
    }
    let refused = rejection(routing(&joined(&[(9, TypeCode::I64)]), &solo));
    assert!(refused.starts_with("source 7 scatter key"), "{refused}");
}

/// A join whose sizes are stated broadcasts its small side where that keeps
/// less than meeting on the key's owner: the large side a table re-keyed onto
/// leading columns of its PK, which its store holds by another key, and the
/// small side under `1 / (workers - 1)` of it. Its large side's store is then
/// its integral.
#[test]
fn a_join_broadcasts_its_small_side_where_the_large_ones_store_is_its_integral() {
    use Route::{Broadcast, Keyed, Stays};
    use gnitz_store::relation::RelationKind::BaseTable;
    let small = Source::from(u64_pk_schema(&[SchemaColumn::new(TypeCode::U64, false)]));
    // Compound PK (a, b) at columns 0, 1, joined on `a`; column 2 is payload.
    let large = Source::from(pk_payload_schema(&[TypeCode::U64; 2]));
    let by_a = large.placed(Placement::keyed(&large.schema, 1));
    let joined = |sizes: [f64; 2]| {
        let mut c = Circuit::default();
        let small_key = self_typed_slots(&small.schema, &[1]);
        let large_key = self_typed_slots(&large.schema, &[0]);
        let s = c.input_scattered(7, ReadBound::None, Some(small_key.clone())).unwrap();
        let l = c.input_scattered(9, ReadBound::None, Some(large_key.clone())).unwrap();
        let keyed = [
            c.map_reindex(s, &small_key, &[0], NullKeys::Keep),
            c.map_reindex(l, &large_key, &[2], NullKeys::Keep),
        ];
        c.join(
            keyed,
            keyed,
            JoinKind::Equi {
                small: gnitz_wire::SmallSide::estimated(sizes),
            },
        );
        c
    };
    type Case = (&'static str, Slot, Source, [f64; 2], [Route; 2]);
    let cases: [Case; 5] = [
        (
            "a small side",
            Slot::new(0, 4),
            large,
            [10.0, 1000.0],
            [Broadcast, Stays],
        ),
        (
            "a side over a third of the other at four workers",
            Slot::new(0, 4),
            large,
            [400.0, 1000.0],
            [Keyed, Keyed],
        ),
        (
            "a side a tenth of the other at sixteen",
            Slot::new(0, 16),
            large,
            [100.0, 1000.0],
            [Keyed, Keyed],
        ),
        (
            "a large side placed by the join key",
            Slot::new(0, 4),
            by_a,
            [10.0, 1000.0],
            [Keyed, Stays],
        ),
        ("one worker", Slot::SOLO, large, [10.0, 1000.0], [Stays, Stays]),
    ];
    for (why, slot, large, sizes, want) in cases {
        let (registry, _dir) = tables_at(slot, [(7, BaseTable, small), (9, BaseTable, large)]);
        assert_eq!(routes(&routing(&joined(sizes), &registry).unwrap()), want, "{why}");
    }
    // Stated the other way round, the sizes pick the other side.
    let (registry, _dir) = tables_at(Slot::new(0, 4), [(7, BaseTable, small), (9, BaseTable, large)]);
    assert_eq!(
        routes(&routing(&joined([1000.0, 10.0]), &registry).unwrap()),
        [Keyed, Keyed],
        "a small side whose partner is no PK prefix"
    );
    // The broadcast plan compiles, its large side's integral the table's store.
    let plan = compile(&joined([10.0, 1000.0]), &registry, false).unwrap();
    let reads_9 =
        (plan.vm.ops()).any(|op| matches!(op, crate::query::vm::Op::JoinDT { trace: Integral::Relation(9), .. }));
    assert!(reads_9, "the large side's integral is its table's store");
}

/// A source is routed by the slots it states: a range join's sides state its
/// key's equality prefix, and an equi join's the whole key.
#[test]
fn a_source_routes_by_the_prefix_of_its_key_it_states() {
    for (kind, key, routed) in [
        (RANGE, &[3, 4][..], &[3][..]),
        (RANGE, &[2, 3, 4], &[2, 3]),
        (JoinKind::EQUI, &[3, 4], &[3, 4]),
    ] {
        let ext = of_four([(7, wide_schema()), (9, wide_schema())]);
        let meta = join_meta_in(kind, key, [false; 2], &ext);
        assert_routes_by(meta.source_route(7).map(|r| &r.plan), &wide_schema(), routed);
    }
}

/// A replicated partner makes each match once only beside a side that stays on
/// its own worker: a broadcast side meets it on every worker, so the replicated
/// source keeps its share by the key it states.
#[test]
fn a_source_beside_a_broadcast_one_routes_by_the_key_it_states() {
    let base = Source::from(make_schema_u64_i64());
    let replicated = base.placed(Placement::Replicated);
    let routed = |[a, b]: [Source; 2]| {
        let ext = of_four([(7, a), (9, b)]);
        let mut c = Circuit::default();
        let keyed = scan_keyed(&mut c, 7, &self_typed_slots(&a.schema, &[0]));
        let delta = scan_joined(&mut c, 9, &self_typed_slots(&b.schema, &[1]), RANGE);
        c.join([keyed, delta], [keyed, delta], RANGE);
        routes(&routing(&c, &ext).unwrap())
    };
    assert_eq!(
        routed([base, base]),
        [Route::Stays, Route::Broadcast],
        "already on its PK's owner"
    );
    assert_eq!(routed([replicated, base]), [Route::Keyed, Route::Broadcast]);
}

/// A source routes by the key its scan states, however many re-keys read it,
/// and by none when it states none: source 20 reaches the output through a
/// `Union` beside the join's output, so its rows are already where the view
/// needs them.
#[test]
fn a_source_routes_by_the_one_key_it_states() {
    let mut c = Circuit::default();
    let source = scattered(&mut c, 10, &[2]);
    let delta = rekeyed(&mut c, source, &[2]);
    let again = rekeyed(&mut c, source, &[2]);
    let joined = c.join([delta, again], [delta, again], JoinKind::EQUI);
    let other = scan(&mut c, 20);
    c.union(joined, other);
    let ext = of_four([(10, wide_schema()), (20, wide_schema())]);
    let meta = routing(&c, &ext).unwrap();
    assert_routes_by(meta.source_route(10).map(|r| &r.plan), &wide_schema(), &[2]);
    assert_eq!(route(meta.source_route(20).map(|r| &r.plan)), Route::Stays);
}

/// A circuit is client-supplied, and workers route by its metadata mid-round,
/// where a refusal is fatal — so each route the derivation cannot stand behind is
/// refused there, on the master and on every worker alike.
#[test]
fn a_circuit_routing_cannot_stand_behind_is_rejected() {
    let cases: [(Build, &str); 3] = [
        // Integrated wherever it was produced, beside a trace scattered by the key.
        (
            |c: &mut Circuit| {
                let source = scan(c, 7);
                let delta = rekeyed(c, source, &[1]);
                join_with_own_trace(c, delta, JoinKind::EQUI);
            },
            "source 7 feeds a join and states no scatter key",
        ),
        // A column the relation has not got.
        (
            |c: &mut Circuit| {
                let delta = scan_keyed(c, 7, &[(9, TypeCode::I64)]);
                join_with_own_trace(c, delta, JoinKind::EQUI);
            },
            "source 7 scatter key",
        ),
        (
            |c: &mut Circuit| {
                let (a, b) = (scan(c, 7), scan(c, 8));
                c.union(a, b);
            },
            "relation 8 is not registered",
        ),
    ];
    for (build, guard) in cases {
        let mut c = Circuit::default();
        build(&mut c);
        let refused = rejection(routing(&c, &of_four([(7, wide_schema()), (9, wide_schema())])));
        assert!(refused.starts_with(guard), "{guard}: got {refused}");
    }
}

// ── Placement ───────────────────────────────────────────────────────────

/// A view's rows sit where its circuit leaves them: on every worker when every
/// source is replicated; on the owner of a leading part of its own key where
/// every path back from its output leaves each row there — behind an exchange,
/// a join of co-located operands, or a scan of a source placed by that key whose
/// delta nothing relays; and otherwise wherever they were produced.
#[test]
fn a_view_is_placed_by_where_its_circuit_leaves_its_rows() {
    use TypeCode::{I64, U32, U64};
    // A compound PK `(U32, U64, U64)` and an I64 payload, placed by its leading
    // PK column.
    let schema = pk_payload_schema(&[U32, U64, U64]);
    let clustered = Source::from(schema).placed(Placement::keyed(&schema, 1));
    let inherited = clustered.placement;
    let replicated = clustered.placed(Placement::Replicated);
    let cases: [(&str, Build, [Source; 2], Placement); 15] = [
        (
            "a bare scan re-emits its source's PK region",
            |c| _ = scan(c, 7),
            [clustered; 2],
            inherited,
        ),
        (
            "a filter and a projection keep the PK region",
            |c| {
                let a = scan(c, 7);
                let f = c.filter(a, predicate(3));
                map_copy(c, f, &[(3, I64)]);
            },
            [clustered; 2],
            inherited,
        ),
        (
            "a bare reindex exchanges nothing and still replaces the PK region",
            |c| {
                let a = scan(c, 7);
                reindex(c, a, &[(3, I64)]);
            },
            [clustered; 2],
            Placement::Local,
        ),
        (
            "a shard moves the rows to the view's own key",
            |c| {
                let a = scan(c, 7);
                c.shard(a);
            },
            [clustered; 2],
            Placement::full_pk(&schema),
        ),
        (
            "a join carries no shard and still re-keys",
            |c| {
                let deltas = [7, 9].map(|s| scan_keyed(c, s, &[(3, I64)]));
                c.join(deltas, deltas, JoinKind::EQUI);
            },
            [clustered; 2],
            Placement::Keyed { dist_stride: 8 },
        ),
        (
            "two sources placed by one key exchange nothing, so each row stays on its key's owner",
            |c| {
                let (a, b) = (scan(c, 7), scan(c, 9));
                c.union(a, b);
            },
            [clustered; 2],
            inherited,
        ),
        (
            "a source's rows walked back to its scan, while a join relays its delta",
            |c| {
                let a = c.input_scattered(7, ReadBound::None, Some(vec![(3, I64)])).unwrap();
                let da = reindex(c, a, &[(3, I64)]);
                let db = scan_keyed(c, 9, &[(3, I64)]);
                c.join([da, db], [da, db], JoinKind::EQUI);
                c.filter(a, predicate(3));
            },
            [clustered; 2],
            Placement::Local,
        ),
        (
            "every source replicated: each worker computes the whole result",
            |c| {
                let (a, b) = (scan(c, 7), scan(c, 9));
                let u = c.union(a, b);
                c.shard(u);
            },
            [replicated; 2],
            Placement::Replicated,
        ),
        (
            "a source whose rows no key places",
            |c| _ = scan(c, 7),
            [clustered.placed(Placement::Local); 2],
            Placement::Local,
        ),
        (
            "a shard moves the rows to the view's own key, whatever placed its source",
            |c| {
                let a = scan(c, 7);
                c.shard(a);
            },
            [clustered.placed(Placement::Local); 2],
            Placement::full_pk(&schema),
        ),
        (
            "a reduce moves each row to its group's owner, whatever placed its source",
            |c| {
                let a = scan(c, 7);
                c.reduce(a, count_by(&[3]), ReduceKind::Aggregate);
            },
            [clustered.placed(Placement::Local); 2],
            Placement::Keyed { dist_stride: 8 },
        ),
        (
            "a join beside a replicated partner leaves each match on the other side's worker",
            |c| {
                let deltas = [7, 9].map(|s| scan_keyed(c, s, &[(3, I64)]));
                c.join(deltas, deltas, JoinKind::EQUI);
            },
            [replicated, clustered],
            Placement::Local,
        ),
        (
            "a shard behind that join moves its rows to the view's own key",
            |c| {
                let deltas = [7, 9].map(|s| scan_keyed(c, s, &[(3, I64)]));
                let j = c.join(deltas, deltas, JoinKind::EQUI);
                c.shard(j);
            },
            [replicated, clustered],
            Placement::Keyed { dist_stride: 8 },
        ),
        (
            "a set op over sharded leaves keeps each row on its own key's owner",
            |c| {
                let [a, b] = [7, 9].map(|s| {
                    let a = scan(c, s);
                    c.shard(a)
                });
                let u = c.union(a, b);
                c.distinct(u);
            },
            [replicated, clustered.placed(Placement::Local)],
            Placement::full_pk(&schema),
        ),
        (
            "a union beside an unsharded leaf leaves its rows wherever they were produced",
            |c| {
                let a = scan(c, 7);
                let a = c.shard(a);
                let b = scan(c, 9);
                c.union(a, b);
            },
            [clustered.placed(Placement::Local); 2],
            Placement::Local,
        ),
    ];
    for (why, build, [a, b], want) in cases {
        let mut c = Circuit::default();
        build(&mut c);
        let registry = of_four([(7, a), (9, b)]);
        assert_eq!(placed(&c, &registry).expect(why), want, "{why}");
    }
}

// ── Client circuits the planner never emits ──────────────────────────────

/// A U64 PK and five U64 payload columns, keyed by its whole PK.
fn wide_u64() -> SchemaDescriptor {
    u64_pk_schema(&[SchemaColumn::new(TypeCode::U64, false); 5])
}

/// `cols` of [`wide_u64`], each at its own type.
fn u64_slots(cols: &[u32]) -> Vec<gnitz_wire::ReindexSlot> {
    self_typed_slots(&wide_u64(), cols)
}

/// `7 ⋈ 9` on column 3, each side relayed by it and keeping its column 0:
/// `[key, 7.0, 9.0]`, each row on its key's owner.
fn equi_on_3(c: &mut Circuit) -> NodeId {
    let deltas = [7, 9].map(|s| scan_keyed(c, s, &u64_slots(&[3])));
    c.join(deltas, deltas, JoinKind::EQUI)
}

/// A client circuit that leaves its rows off their key's owner registers a
/// placement no read confines to one worker: a point read sent to the key's
/// owner would miss them.
#[test]
fn rows_left_off_their_keys_owner_place_the_view_by_no_key() {
    let cases: [(&str, Build, Placement); 4] = [
        (
            "a join beside a scan relayed by a payload column",
            |c| {
                let joined = equi_on_3(c);
                let other = c.input_scattered(11, ReadBound::None, Some(u64_slots(&[2]))).unwrap();
                let copied = map_copy(c, other, &u64_slots(&[0, 1]));
                c.union(joined, copied);
            },
            Placement::Local,
        ),
        (
            "a join beside a scan re-keyed onto a payload column",
            |c| {
                let joined = equi_on_3(c);
                let other = scan(c, 11);
                c.map_reindex(other, &u64_slots(&[3]), &[0, 1], NullKeys::Keep);
                let rekeyed = c.ops().len() - 1;
                c.union(joined, rekeyed);
            },
            Placement::Local,
        ),
        (
            "a join re-keyed onto a payload column",
            |c| {
                let joined = equi_on_3(c);
                c.map_reindex(joined, &u64_slots(&[1]), &[2], NullKeys::Keep);
            },
            Placement::Local,
        ),
        (
            "a band join sits by its equality prefix",
            |c| {
                let key = u64_slots(&[3, 4]);
                let deltas = [7, 9].map(|s| scan_routed(c, s, &key, 1));
                c.join(deltas, deltas, RANGE);
            },
            Placement::Keyed { dist_stride: 8 },
        ),
    ];
    let registry = of_four([7, 9, 11].map(|s| (s, wide_u64())));
    for (why, build, want) in cases {
        let mut c = Circuit::default();
        build(&mut c);
        assert_eq!(placed(&c, &registry).expect(why), want, "{why}");
    }
}

/// Rows every worker computes are an identical full copy on each, so the view
/// is replicated; beside rows one worker holds, a read gathering every worker's
/// rows would count them once per worker, so the circuit is refused at any
/// worker count — but for a union, which takes each worker's share of them, as
/// an exchange on their key would.
#[test]
fn rows_every_worker_computes_are_a_full_copy_never_counted_beside_a_slice() {
    let mut c = Circuit::default();
    let deltas = [7, 9].map(|s| scan_routed(&mut c, s, &u64_slots(&[3]), 0));
    c.join(deltas, deltas, RANGE);
    let registry = of_four([7, 9, 11].map(|s| (s, wide_u64())));
    assert_eq!(placed(&c, &registry).unwrap(), Placement::Replicated);

    let cases: [(&str, Build); 1] = [("a cross join whose one term meets two whole operands", |c| {
        let [a, b] = [7, 9].map(|s| c.input_scattered(s, ReadBound::None, Some(vec![])).unwrap());
        let ib = c.shard(b);
        c.join([a, b], [a, ib], JoinKind::Cross);
    })];
    let replicated = Source::from(wide_u64()).placed(Placement::Replicated);
    for slot in [Slot::new(0, 4), Slot::SOLO] {
        let registry = sources_at(slot, [(7, replicated), (9, wide_u64().into())]);
        for (why, build) in cases {
            let mut c = Circuit::default();
            build(&mut c);
            assert_eq!(
                rejection(compile(&c, &registry, false)),
                "rows every worker computes beside rows one worker holds",
                "{why}"
            );
        }
        let mut c = Circuit::default();
        let (a, b) = (scan(&mut c, 7), scan(&mut c, 9));
        c.union(a, b);
        assert_eq!(
            placed(&c, &registry).expect("a union of a replicated scan and a keyed one"),
            Placement::full_pk(&wide_u64())
        );
    }
}

/// An operator reading rows of one join key, or one element, spread over
/// several workers would compute a result that depends on the worker count, so
/// the circuit is refused, at any worker count.
#[test]
fn an_operator_over_rows_its_key_does_not_co_locate_is_refused() {
    let cases: [(&str, Build, &str); 3] = [
        (
            "a join side relayed by another column than it joins on",
            |c| {
                let a = c.input_scattered(7, ReadBound::None, Some(u64_slots(&[2]))).unwrap();
                let a = c.map_reindex(a, &u64_slots(&[3]), &[0], NullKeys::Keep);
                let b = scan_keyed(c, 9, &u64_slots(&[3]));
                c.join([a, b], [a, b], JoinKind::EQUI);
            },
            "join: a term's operands are not co-located by its key",
        ),
        (
            "a cross join of two partitioned sides",
            |c| {
                let deltas = [7, 9].map(|s| scan_keyed(c, s, &u64_slots(&[3])));
                c.join(deltas, deltas, JoinKind::Cross);
            },
            "join: a term's operands are not co-located by its key",
        ),
        (
            "a distinct over rows re-keyed in place",
            |c| {
                let a = scan(c, 7);
                let a = c.map_reindex(a, &u64_slots(&[3]), &[], NullKeys::Keep);
                c.distinct(a);
            },
            "a distinct over rows no key co-locates",
        ),
    ];
    for slot in [Slot::new(0, 4), Slot::SOLO] {
        let registry = sources_at(slot, [7, 9].map(|s| (s, wide_u64())));
        for (why, build, guard) in cases {
            let mut c = Circuit::default();
            build(&mut c);
            assert_eq!(rejection(compile(&c, &registry, false)), guard, "{why}");
        }
    }
}
