use super::*;
use crate::test_support::{kv_rows, kv_schema, wide_rows, wide_schema};
use WireConflictMode::{Error, Update};
use gnitz_wire::{ColumnDef, TypeCode, payload_u64};

fn del(pk: u64) -> ZSetBatch {
    let s = kv_schema(TypeCode::I64);
    ZSetBatch::key_rows(&s, s.pk_keys([[pk as u128]]).as_bytes(), -1)
}

/// `(pk, v, weight)` of a `kv_schema(I64)` batch, sorted.
fn contents(b: &ZSetBatch) -> Vec<(u64, i64, i64)> {
    let mut out: Vec<_> = (0..b.len())
        .map(|i| {
            (
                b.pk(i) as u64,
                payload_u64(&b.view(), i, 0) as i64,
                b.view().get_weight(i),
            )
        })
        .collect();
    out.sort();
    out
}

/// A read of `tid` in `schema` under `spec` as `buf` sees it, `committed` the
/// rows a server holds under `spec`: the [split](TxnBuffer::split_read) read,
/// with the server's part answered off `committed` by its bound's keys and
/// exclusion, and the transaction's partial appended.
fn read_as_seen(
    buf: &mut TxnBuffer,
    tid: u64,
    schema: &Arc<Schema>,
    spec: ReadSpec,
    reply: &Arc<Schema>,
    committed: ZSetBatch,
) -> Result<ZSetBatch, ClientError> {
    let (ask, own) = buf.split_read(tid, schema, spec, reply)?;
    let mut out = match ask {
        None => ZSetBatch::new(reply),
        Some(ask) => {
            let held = committed.view();
            let keep: Vec<u32> = (0..held.len())
                .filter(|&i| {
                    let key = held.get_pk_bytes(i);
                    let bounded = match &ask.bound {
                        ReadBound::PkSet(set) => set.contains(key),
                        _ => true,
                    };
                    bounded && !ask.exclude.as_ref().is_some_and(|x| x.contains(key))
                })
                .map(|i| i as u32)
                .collect();
            committed.gather(&keep)
        }
    };
    out.extend_from_owned(own);
    Ok(out)
}

/// [`read_as_seen`] of a `kv_schema(I64)` table's rows under `bound` and
/// `predicate`, as [`contents`].
fn overlay_of(
    buf: &mut TxnBuffer,
    tid: u64,
    bound: ReadBound,
    predicate: Vec<u8>,
    committed: ZSetBatch,
) -> Vec<(u64, i64, i64)> {
    let s = kv_schema(TypeCode::I64);
    let spec = ReadSpec {
        bound,
        exclude: None,
        predicate,
        sink: ReadSink::all_rows(),
    };
    contents(&read_as_seen(buf, tid, &s, spec, &s, committed).unwrap())
}

/// [`overlay_of`] every row of an empty committed read.
fn overlaid(buf: &mut TxnBuffer, tid: u64) -> Vec<(u64, i64, i64)> {
    overlay_of(buf, tid, ReadBound::None, Vec::new(), kv_rows(&[]))
}

/// One mixed sequence pins the whole buffer: same-mode pushes extend the tid's
/// current run, keep its oldest basis (a blind batch weakens nothing) and keep a
/// whole-table read once one batch had one, a mode change opens the next family
/// in call order, an empty batch opens and marks none, tids are independent, and
/// every PK indexes to its latest row. "delete k; insert_error k" is the
/// Update-then-Error pair.
#[test]
fn pushes_coalesce_per_tid_into_maximal_same_mode_runs() {
    let mut buf = TxnBuffer::default();
    let read = |lsn, whole_table| Some(ReadBasis { lsn, whole_table });
    for (tid, batch, mode, basis) in [
        (16, kv_rows(&[(1, 11, 1)]), Update, None),          // family 0, row 0
        (16, kv_rows(&[]), Update, read(5, true)),           // empty: opens no family, indexes nothing
        (16, kv_rows(&[(2, 21, 1)]), Update, read(7, true)), // extends family 0, row 1, lowers its basis, reads whole
        (16, kv_rows(&[(4, 41, 1)]), Update, None),          // extends family 0, row 2, and changes neither
        (17, kv_rows(&[(1, 12, 1)]), Update, None),          // family 1 — a different tid
        (17, kv_rows(&[]), Update, read(5, true)),           // empty: lowers and marks nothing
        (16, kv_rows(&[(3, 31, 1)]), Error, None),           // family 2: the mode changed
        (16, del(1), Update, read(9, false)),                // family 3: back to Update, in call order
        (16, kv_rows(&[(1, 13, 1)]), Error, None),           // family 4: the Error re-insert
    ] {
        buf.push(tid, batch, mode, basis).unwrap();
    }

    let shape: Vec<_> = buf
        .families
        .iter()
        .map(|f| {
            (
                f.target.tid,
                f.mode,
                f.basis,
                f.batch.view().weights().collect::<Vec<_>>(),
            )
        })
        .collect();
    assert_eq!(
        shape,
        vec![
            (16, Update, read(7, true), vec![1, 1, 1]),
            (17, Update, None, vec![1]),
            (16, Error, None, vec![1]),
            (16, Update, read(9, false), vec![-1]),
            (16, Error, None, vec![1]),
        ]
    );

    assert_eq!(
        overlaid(&mut buf, 16),
        [(1, 13, 1), (2, 21, 1), (3, 31, 1), (4, 41, 1)],
        "the last of pk 1's three ops wins"
    );
    assert_eq!(overlaid(&mut buf, 17), [(1, 12, 1)], "tids are independent");
}

/// A shared batch opens its family without a copy, and the transaction holds
/// each push's rows as they were at the call: the pusher appending to its own
/// batch between pushes, through `Arc::make_mut` as the Python batch does,
/// changes nothing buffered, and extending the family copies the batch the
/// pusher still holds rather than writing it. The read between the pushes
/// indexes the family before its copy; the index stays valid after it.
#[test]
fn a_shared_batch_is_buffered_as_it_was_at_each_push() {
    let mut buf = TxnBuffer::default();
    let mut rows = Arc::new(kv_rows(&[(1, 11, 1)]));
    buf.push(7, Arc::clone(&rows), Update, None).unwrap();
    assert!(
        Arc::ptr_eq(&buf.families[0].batch, &rows),
        "a new family shares the batch"
    );
    assert_eq!(overlaid(&mut buf, 7), [(1, 11, 1)]);

    Arc::make_mut(&mut rows).extend_from(&kv_rows(&[(2, 21, 1)]));
    assert_eq!(contents(&buf.families[0].batch), [(1, 11, 1)]);

    buf.push(7, Arc::clone(&rows), Update, None).unwrap();
    assert_eq!(buf.families.len(), 1);
    assert_eq!(contents(&buf.families[0].batch), [(1, 11, 1), (1, 11, 1), (2, 21, 1)]);
    assert_eq!(
        contents(&rows),
        [(1, 11, 1), (2, 21, 1)],
        "the pusher's batch is not written"
    );
    assert_eq!(overlaid(&mut buf, 7), [(1, 11, 1), (2, 21, 1)]);
}

/// A buffered row joins the read at weight 1, as the committed rows beside it
/// stand, whatever weight it was pushed at.
#[test]
fn the_overlay_adds_a_buffered_row_at_weight_one() {
    let mut buf = TxnBuffer::default();
    buf.push(
        7,
        kv_rows(&[(1, 11, 2)]),
        Update,
        Some(ReadBasis { lsn: 3, whole_table: false }),
    )
    .unwrap();
    let got = overlay_of(&mut buf, 7, ReadBound::None, Vec::new(), kv_rows(&[(2, 20, 1)]));
    assert_eq!(got, [(1, 11, 1), (2, 20, 1)]);
}

/// The overlay replaces every committed row the transaction wrote with its last
/// op, and holds the buffered side to the read's bound and predicate. Each
/// committed read is what the server would have answered under that spec.
#[test]
fn the_overlay_replaces_committed_rows_with_the_last_buffered_op() {
    // `v > 15`, over the source schema's column indices.
    let over_15 = gnitz_zset_testkit::cmp_all(&[(gnitz_expr::CmpOp::Gt, 1, 15)]).to_blob_bytes();
    let s = kv_schema(TypeCode::I64);
    let committed = [(1, 10, 1), (2, 20, 1), (5, 50, 1)];

    for (what, ops, bound, predicate, committed, want) in [
        (
            "the last op on a key wins",
            vec![(kv_rows(&[(1, 11, 1)]), Update), (kv_rows(&[(1, 12, 1)]), Update)],
            ReadBound::None,
            Vec::new(),
            &committed[..],
            &[(1, 12, 1), (2, 20, 1), (5, 50, 1)][..],
        ),
        (
            "a delete then re-insert is present",
            vec![(del(5), Update), (kv_rows(&[(5, 99, 1)]), Error)],
            ReadBound::None,
            Vec::new(),
            &committed[..],
            &[(1, 10, 1), (2, 20, 1), (5, 99, 1)][..],
        ),
        (
            "a tombstone drops the committed row",
            vec![(del(2), Update)],
            ReadBound::None,
            Vec::new(),
            &committed[..],
            &[(1, 10, 1), (5, 50, 1)][..],
        ),
        (
            "a PK set restricts the buffered side to its keys",
            vec![(kv_rows(&[(1, 11, 1), (2, 22, 1)]), Update)],
            ReadBound::PkSet(s.pk_keys([[1]])),
            Vec::new(),
            &[(1, 10, 1)][..],
            &[(1, 11, 1)][..],
        ),
        (
            "a committed row rewritten to fail the predicate is gone",
            vec![(kv_rows(&[(2, 5, 1), (1, 30, 1)]), Update)],
            ReadBound::None,
            over_15.clone(),
            &[(2, 20, 1)][..],
            &[(1, 30, 1)][..],
        ),
    ] {
        let mut buf = TxnBuffer::default();
        for (batch, mode) in ops {
            buf.push(7, batch, mode, Some(ReadBasis { lsn: 3, whole_table: false }))
                .unwrap();
        }
        let got = overlay_of(&mut buf, 7, bound, predicate, kv_rows(committed));
        assert_eq!(got, want, "{what}");
    }
}

/// A read the transaction has nothing to add to asks the server for the whole
/// of it: a relation the transaction never wrote, and one whose only ops are
/// inert weight-0 rows.
#[test]
fn a_read_without_a_live_op_asks_the_server_for_all_of_it() {
    let s = kv_schema(TypeCode::I64);
    let spec = ReadSpec::all_rows(ReadBound::None);
    let mut buf = TxnBuffer::default();
    let (ask, own) = buf.split_read(16, &s, spec.clone(), &s).unwrap();
    assert_eq!(ask.as_ref(), Some(&spec), "an untouched relation");
    assert!(own.is_empty());

    buf.push(16, kv_rows(&[(1, 10, 0)]), Update, None).unwrap();
    let (ask, own) = buf.split_read(16, &s, spec.clone(), &s).unwrap();
    assert_eq!(ask.as_ref(), Some(&spec), "only a weight-0 op");
    assert!(own.is_empty());
}

/// The read-your-own-writes index is built on read: a blind transaction builds
/// none of it, a read indexes only the relation it reads, and a write after a
/// read waits for the next read.
#[test]
fn the_read_index_is_built_on_read() {
    let indexed = |buf: &TxnBuffer| buf.tids.values().map(|t| t.last_op.len()).sum::<usize>();
    let mut buf = TxnBuffer::default();
    buf.push(17, kv_rows(&[(9, 90, 1)]), Error, None).unwrap();
    for pk in 1..=4 {
        buf.push(16, kv_rows(&[(pk, 10, 1)]), Error, None).unwrap();
    }
    assert_eq!(indexed(&buf), 0, "a blind transaction indexes nothing");

    assert_eq!(overlaid(&mut buf, 16).len(), 4);
    assert_eq!(indexed(&buf), 4, "another relation is not indexed by this read");

    buf.push(16, kv_rows(&[(5, 10, 1)]), Error, None).unwrap();
    assert_eq!(indexed(&buf), 4, "the write itself indexes nothing");
    assert_eq!(overlaid(&mut buf, 16).len(), 5);
    assert_eq!(indexed(&buf), 5);
}

/// Every family of a tid shares one layout: a batch in another is refused and
/// leaves the buffer as it was, and a read under another layout is refused too.
#[test]
fn a_tid_refuses_a_second_layout() {
    let s = kv_schema(TypeCode::I64);
    let mut wide_cols = s.columns().to_vec();
    wide_cols.push(ColumnDef::new("w", TypeCode::I64, false));
    let wide = Arc::new(Schema::from_parts(wide_cols, s.pk_cols()).unwrap());
    let wide_row = || {
        let mut b = ZSetBatch::new(&wide);
        b.builder().begin_row(2, 1).put_int(20).put_int(30);
        b
    };
    let mut buf = TxnBuffer::default();
    buf.push(16, kv_rows(&[(1, 10, 1)]), Update, None).unwrap();

    assert!(buf.push(16, wide_row(), Error, None).is_err());
    let shape: Vec<_> = buf.families.iter().map(|f| (f.target.tid, f.batch.len())).collect();
    assert_eq!(shape, [(16, 1)], "the refused batch left no trace");
    let spec = ReadSpec::all_rows(ReadBound::None);
    assert!(buf.split_read(16, &wide, spec, &wide).is_err());

    // Another tid is independent.
    buf.push(17, wide_row(), Error, None).unwrap();
}

/// An aborted transaction refuses every later write and keeps what it held.
#[test]
fn an_aborted_buffer_refuses_a_write() {
    let mut buf = TxnBuffer::default();
    buf.push(16, kv_rows(&[(1, 10, 1)]), Update, None).unwrap();
    buf.aborted = true;
    let refused = buf.push(16, kv_rows(&[(2, 20, 1)]), Update, None).unwrap_err();
    assert!(
        refused.to_string().contains("current transaction is aborted"),
        "{refused}"
    );
    assert_eq!(buf.families.iter().map(|f| f.batch.len()).sum::<usize>(), 1);
}

/// A keys reply carries no payload, so a buffered row joins it as its key alone.
#[test]
fn a_keys_reply_appends_keys_only() {
    let s = kv_schema(TypeCode::I64);
    let mut buf = TxnBuffer::default();
    buf.push(
        7,
        kv_rows(&[(3, 30, 1)]),
        Update,
        Some(ReadBasis { lsn: 3, whole_table: false }),
    )
    .unwrap();
    let (reply, sink) = key_reply(&s);
    let spec = ReadSpec {
        bound: ReadBound::None,
        exclude: None,
        predicate: Vec::new(),
        sink,
    };
    let mut committed = ZSetBatch::new(&reply);
    committed.builder().begin_row(1, 1);
    let out = read_as_seen(&mut buf, 7, &s, spec, &reply, committed).unwrap();

    let mut want = ZSetBatch::new(&reply);
    let mut app = want.builder();
    app.begin_row(1, 1);
    app.begin_row(3, 1);
    assert_eq!(out, want);
}

/// A read of one relation gathers from that relation's writes alone: another
/// relation's narrower batches in the same transaction are no source of it.
#[test]
fn an_overlay_reads_only_its_own_relations_writes() {
    let wide = wide_schema(4, false);
    let mut buf = TxnBuffer::default();
    buf.push(16, kv_rows(&[(1, 10, 1)]), Update, None).unwrap();
    buf.push(17, wide_rows(&wide, 64, 0), Update, None).unwrap();
    let spec = ReadSpec::all_rows(ReadBound::None);
    let out = read_as_seen(&mut buf, 17, &wide, spec, &wide, ZSetBatch::new(&wide)).unwrap();
    assert_eq!(out.len(), 64);
}

/// `(pk, v, weight)` of `b`, in its own row order.
fn in_order(b: &ZSetBatch) -> Vec<(u64, i64, i64)> {
    (0..b.len())
        .map(|i| {
            (
                b.pk(i) as u64,
                payload_u64(&b.view(), i, 0) as i64,
                b.view().get_weight(i),
            )
        })
        .collect()
}

/// The live rows are the last op on each key the transaction wrote where that op
/// inserts, at weight 1 and ascending by key; a key set narrows them to its keys.
/// The written keys are every key with an op, whatever its sign, and a table is
/// deleted from while some key's last op retracts.
#[test]
fn live_rows_are_each_written_keys_last_insert() {
    let s = kv_schema(TypeCode::I64);
    let mut buf = TxnBuffer::default();
    buf.push(7, kv_rows(&[(4, 40, 2), (1, 10, 1), (3, 30, 1)]), Error, None)
        .unwrap();
    assert!(!buf.deletes_from(7), "inserts alone delete nothing");
    buf.push(7, del(3), Update, None).unwrap();
    buf.push(7, kv_rows(&[(3, 33, 1)]), Error, None).unwrap();
    assert!(!buf.deletes_from(7), "a delete then a re-insert leaves the key");
    buf.push(7, del(2), Update, None).unwrap();
    assert!(buf.deletes_from(7));
    assert!(!buf.deletes_from(8), "a table the transaction never wrote");

    let live = buf.live_rows(7, &s, &ReadBound::None);
    assert_eq!(in_order(&live), [(1, 10, 1), (3, 33, 1), (4, 40, 1)]);
    let some = buf.live_rows(7, &s, &ReadBound::PkSet(s.pk_keys([[2], [3], [9]])));
    assert_eq!(in_order(&some), [(3, 33, 1)]);
    assert!(buf.live_rows(8, &s, &ReadBound::None).is_empty());

    let stride = s.layout().pk_stride();
    assert_eq!(buf.written_keys(7, stride), Some(s.pk_keys([[1], [2], [3], [4]])));
    assert_eq!(buf.written_keys(8, stride), None);
}

/// The transaction's own partial goes through the read's range, predicate and
/// sink as a worker's would; a reply layout other than the sink's is refused.
#[test]
fn the_own_partial_keeps_what_the_read_keeps() {
    use gnitz_wire::{KeyRange, PkColList};
    let s = kv_schema(TypeCode::I64);
    // `v > 15`, over the source schema's column indices.
    let over_15 = gnitz_zset_testkit::cmp_all(&[(gnitz_expr::CmpOp::Gt, 1, 15)]).to_blob_bytes();
    let live = || kv_rows(&[(1, 10, 1), (2, 20, 1), (5, 50, 1), (6, 60, 1)]);
    let range = ReadBound::Range(KeyRange::new(PkColList::from_slice(&[0]), &[], 2, 5));
    for (what, bound, predicate, want) in [
        (
            "everything",
            ReadBound::None,
            Vec::new(),
            &[(1, 10, 1), (2, 20, 1), (5, 50, 1), (6, 60, 1)][..],
        ),
        (
            "a predicate",
            ReadBound::None,
            over_15.clone(),
            &[(2, 20, 1), (5, 50, 1), (6, 60, 1)][..],
        ),
        ("a range", range.clone(), Vec::new(), &[(2, 20, 1), (5, 50, 1)][..]),
        ("a range and a predicate", range, over_15, &[(2, 20, 1), (5, 50, 1)][..]),
    ] {
        let spec = ReadSpec {
            bound,
            exclude: None,
            predicate,
            sink: ReadSink::all_rows(),
        };
        let got = own_partial(&s, &spec, live(), &s).unwrap();
        assert_eq!(in_order(&got), want, "{what}");
    }
    let (keys_only, _) = key_reply(&s);
    let spec = ReadSpec::all_rows(ReadBound::None);
    assert!(own_partial(&s, &spec, live(), &keys_only).is_err());
}

/// The client catalog a refusal is decided over: parent `t1`, `t2` referencing it
/// ON DELETE CASCADE and `t3` referencing `t2` so, `t4` referencing `t1` with
/// RESTRICT, unrelated `t5`; `v10` over `t5`, `v11` over `v10`, `v12` over `t3`,
/// `v13` over `t4`.
fn fk_catalog() -> Catalog {
    use crate::catalog::RelProps;
    use gnitz_wire::{CatalogColumn, ColumnDef, FkAction, FkRef, PkColList, TableProps, ViewProps};
    let rel = |id: u64, fk: Option<(u64, FkAction)>, reads: &[u64]| {
        let props = match reads {
            [] => RelProps::Table(TableProps::default()),
            _ => RelProps::View(ViewProps::default()),
        };
        let column = |name: &str, fk| CatalogColumn {
            def: ColumnDef::new(name, TypeCode::I64, false),
            fk,
        };
        let fk = fk.map(|(table_id, on_delete)| FkRef { table_id, col: 0, on_delete });
        CatalogRelation {
            id,
            schema: "s".into(),
            name: format!("{}{id}", if reads.is_empty() { "t" } else { "v" }),
            props,
            columns: vec![column("id", None), column("parent", fk)],
            pk: PkColList::from_slice(&[0]),
            indexes: Vec::new(),
            reads: reads.to_vec(),
            definition: Vec::new(),
        }
    };
    Catalog {
        schemas: vec!["s".into()],
        relations: vec![
            rel(1, None, &[]),
            rel(2, Some((1, FkAction::Cascade)), &[]),
            rel(3, Some((2, FkAction::Cascade)), &[]),
            rel(4, Some((1, FkAction::Restrict)), &[]),
            rel(5, None, &[]),
            rel(10, None, &[5]),
            rel(11, None, &[10]),
            rel(12, None, &[3]),
            rel(13, None, &[4]),
        ],
    }
}

/// A view is refused while a table it reaches, transitively, is written or
/// reached by a cascade from a delete; a table only while such a cascade reaches
/// it. A RESTRICT reference cascades nothing, and an insert starts no cascade.
#[test]
fn a_read_is_refused_where_the_transactions_writes_cannot_reach_it() {
    let cat = fk_catalog();
    let refused = |id: u64, written: &[u64], deleting: &[u64]| unseen_writes(&cat, id, written, deleting);
    for id in [1, 2, 3, 4, 5, 12, 13, 99] {
        assert_eq!(refused(id, &[5], &[]), None, "relation {id}, t5 written");
    }
    for id in [10, 11] {
        let why = refused(id, &[5], &[]).expect("a view over t5");
        assert!(why.contains(&format!("view 's.v{id}'")), "{why}");
        assert!(why.contains("this transaction has written 's.t5'"), "{why}");
    }
    for id in [1, 2, 3, 4, 5, 10, 11, 12, 13] {
        assert_eq!(refused(id, &[1], &[]), None, "relation {id}, t1 inserted into");
    }
    for (id, refused_as) in [(2, "table 's.t2'"), (3, "table 's.t3'"), (12, "view 's.v12'")] {
        let why = refused(id, &[1], &[1]).expect("reached by the cascade");
        assert!(why.contains(refused_as), "{why}");
        assert!(
            why.contains("a delete from 's.t1' in this transaction cascades to"),
            "{why}"
        );
    }
    for id in [1, 4, 5, 10, 11, 13] {
        assert_eq!(refused(id, &[1], &[1]), None, "relation {id}, t1 deleted from");
    }
}

/// `(tid, token, mode, basis, rows)` of each family, in creation order.
fn shape(buf: &TxnBuffer) -> Vec<(u64, u64, WireConflictMode, Option<ReadBasis>, usize)> {
    (buf.families.iter())
        .map(|f| (f.target.tid, f.target.token, f.mode, f.basis, f.batch.len()))
        .collect()
}

/// A rollback returns every table to its savepoint: the writes since opened
/// families of their own, which are dropped, leaving each family the savepoint
/// holds as it was, and a table first written since is gone. A write after
/// the rollback opens a family of its own again while the savepoint is open.
#[test]
fn a_rollback_returns_every_table_to_its_savepoint() {
    let mut buf = TxnBuffer::default();
    buf.push(
        Target { tid: 16, token: 0 },
        kv_rows(&[(1, 10, 1)]),
        Update,
        Some(ReadBasis { lsn: 9, whole_table: false }),
    )
    .unwrap();
    buf.push(17, kv_rows(&[(1, 11, 1)]), Error, None).unwrap();
    let before = shape(&buf);
    let m = buf.open_savepoint(None).unwrap();

    buf.push(
        Target { tid: 16, token: 4 },
        kv_rows(&[(2, 20, 1)]),
        Update,
        Some(ReadBasis { lsn: 5, whole_table: true }),
    )
    .unwrap();
    buf.push(17, del(1), Update, Some(ReadBasis { lsn: 3, whole_table: false }))
        .unwrap();
    buf.push(17, kv_rows(&[(1, 12, 1)]), Error, None).unwrap();
    buf.push(18, kv_rows(&[(3, 30, 1)]), Update, None).unwrap();
    assert_eq!(shape(&buf)[..2], before, "the savepoint's families did not grow");

    buf.rollback_to_savepoint(m).unwrap();
    assert_eq!(shape(&buf), before);
    assert!(
        !buf.tids.contains_key(&18),
        "a table first written after the savepoint is gone"
    );
    assert_eq!(overlaid(&mut buf, 16), [(1, 10, 1)]);
    assert_eq!(overlaid(&mut buf, 17), [(1, 11, 1)]);
    assert_eq!(overlaid(&mut buf, 18), []);

    buf.push(16, kv_rows(&[(4, 40, 1)]), Update, None).unwrap();
    buf.push(17, del(1), Update, None).unwrap();
    assert_eq!(overlaid(&mut buf, 16), [(1, 10, 1), (4, 40, 1)]);
    assert_eq!(overlaid(&mut buf, 17), []);
    assert_eq!(shape(&buf).len(), 4, "each write opened a family after the kept ones");
}

/// A read index that folded rows past a savepoint answers no read with them
/// after a rollback to it: a row the rollback discarded is not read back, and
/// the row it overwrote is.
#[test]
fn a_read_after_a_rollback_sees_no_discarded_row() {
    let mut buf = TxnBuffer::default();
    buf.push(16, kv_rows(&[(1, 10, 1)]), Update, None).unwrap();
    assert_eq!(overlaid(&mut buf, 16), [(1, 10, 1)]);
    let m = buf.open_savepoint(None).unwrap();

    buf.push(16, kv_rows(&[(1, 99, 1), (2, 20, 1)]), Update, None).unwrap();
    assert_eq!(overlaid(&mut buf, 16), [(1, 99, 1), (2, 20, 1)]);
    buf.push(16, kv_rows(&[(3, 30, 1)]), Error, None).unwrap();
    assert_eq!(overlaid(&mut buf, 16), [(1, 99, 1), (2, 20, 1), (3, 30, 1)]);

    buf.rollback_to_savepoint(m).unwrap();
    assert_eq!(overlaid(&mut buf, 16), [(1, 10, 1)]);
    let s = kv_schema(TypeCode::I64);
    let spec = ReadSpec::all_rows(ReadBound::PkSet(s.pk_keys([[1u128], [2], [3]])));
    let (ask, _) = buf.split_read(16, &s, spec, &s).unwrap();
    assert!(
        matches!(ask.unwrap().bound, ReadBound::PkSet(k) if k.len() == 2),
        "only pk 1 is written"
    );

    // Rows appended after the rollback are read as any others.
    buf.push(16, kv_rows(&[(2, 21, 1)]), Update, None).unwrap();
    assert_eq!(overlaid(&mut buf, 16), [(1, 10, 1), (2, 21, 1)]);
}

/// Savepoints stack, and a name may repeat: a name finds the newest of it. A
/// rollback to one keeps it and drops those after it, a release drops it and
/// those after it, and a savepoint no longer open, or an unknown name, is an
/// error.
#[test]
fn savepoints_stack_and_the_newest_of_a_name_answers() {
    let names = |buf: &TxnBuffer| {
        buf.savepoints
            .iter()
            .map(|s| s.name.clone().unwrap())
            .collect::<Vec<_>>()
    };
    let rows = |buf: &TxnBuffer| buf.families.iter().map(|f| f.batch.len()).sum::<usize>();
    let mut buf = TxnBuffer::default();
    let mut ids = Vec::new();
    for (pk, name) in [(1, "a"), (2, "b"), (3, "a"), (4, "c")] {
        ids.push(buf.open_savepoint(Some(name)).unwrap());
        buf.push(16, kv_rows(&[(pk, 0, 1)]), Update, None).unwrap();
    }
    assert_eq!(names(&buf), ["a", "b", "a", "c"]);
    assert_eq!(buf.savepoint_named("a").unwrap(), ids[2]);

    buf.rollback_to_savepoint(buf.savepoint_named("a").unwrap()).unwrap();
    assert_eq!((names(&buf), rows(&buf)), (vec!["a".into(), "b".into(), "a".into()], 2));
    buf.release_savepoint(buf.savepoint_named("b").unwrap()).unwrap();
    assert_eq!(
        (names(&buf), rows(&buf)),
        (vec!["a".into()], 2),
        "a release keeps the writes"
    );
    buf.rollback_to_savepoint(buf.savepoint_named("a").unwrap()).unwrap();
    assert_eq!((names(&buf), rows(&buf)), (vec!["a".into()], 0));

    let e = buf.savepoint_named("b").unwrap_err();
    assert_eq!(e.to_string(), "savepoint \"b\" does not exist");
    for e in [buf.rollback_to_savepoint(ids[1]), buf.release_savepoint(ids[3])] {
        assert_eq!(e.unwrap_err().to_string(), "savepoint does not exist");
    }
    assert_eq!(names(&buf), ["a"], "a savepoint no longer open moves nothing");
}

/// An aborted transaction refuses a savepoint and a release, and a rollback to
/// a savepoint ends the abort.
#[test]
fn a_rollback_to_a_savepoint_ends_an_abort() {
    let mut buf = TxnBuffer::default();
    let s = buf.open_savepoint(None).unwrap();
    buf.push(16, kv_rows(&[(1, 10, 1)]), Update, None).unwrap();
    buf.aborted = true;
    for refused in [buf.open_savepoint(None).map(|_| ()), buf.release_savepoint(s)] {
        assert!(
            refused
                .unwrap_err()
                .to_string()
                .contains("current transaction is aborted")
        );
    }
    buf.rollback_to_savepoint(s).unwrap();
    assert!(!buf.aborted && buf.families.is_empty());
    buf.push(16, kv_rows(&[(2, 20, 1)]), Update, None).unwrap();
}
