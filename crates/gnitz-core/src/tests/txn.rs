use super::*;
use crate::test_support::{Peer, client_pair, kv_rows, kv_schema, wide_rows, wide_schema};
use WireConflictMode::{Error, Update};
use gnitz_wire::{ColumnDef, TypeCode, payload_u64};

fn del(pk: u64) -> ZSetBatch {
    let s = kv_schema(TypeCode::I64);
    ZSetBatch::key_rows(&s, s.pk_keys([[pk as u128]]).as_bytes(), -1)
}

/// `(pk, v, weight)` of a `kv_schema(I64)` batch, sorted.
fn contents(b: &ZSetBatch) -> Vec<(u64, i64, i64)> {
    let mut out = in_order(b);
    out.sort();
    out
}

/// A read of `tid` in `schema` under `spec` as `buf` sees it, `committed` the
/// rows a server holds under `spec`: the [split](split_read) read,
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
    let (ask, own) = split_read(Some(buf), tid, schema, spec, reply)?;
    let Some(ask) = ask else {
        return Ok(own);
    };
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
    let mut out = committed.gather(&keep);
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

/// The families COMMIT would ship, in order.
fn families(buf: &TxnBuffer) -> Vec<&PushFamily> {
    buf.tables.iter().flat_map(|t| t.runs()).collect()
}

/// A client over no server, with a transaction open: buffered writes send
/// nothing.
fn in_txn() -> (GnitzClient, Peer) {
    let (mut c, peer) = client_pair();
    c.txn_begin().unwrap();
    (c, peer)
}

/// The open transaction's buffer.
fn buf(c: &mut GnitzClient) -> &mut TxnBuffer {
    c.txn.as_mut().expect("a transaction is open")
}

/// [`overlay_of`] every row of an empty committed read.
fn overlaid(buf: &mut TxnBuffer, tid: u64) -> Vec<(u64, i64, i64)> {
    overlay_of(buf, tid, ReadBound::None, Vec::new(), kv_rows(&[]))
}

/// One mixed sequence pins the whole buffer: a push extends its table's last
/// family where it is under the same target, mode and basis, and opens the next
/// one otherwise, in call order — another read's write is checked from its own
/// LSN; an empty batch opens and marks none; tables are independent, each
/// shipped as its own families; and every PK indexes to its latest row.
/// "delete k; insert_error k" is the Update-then-Error pair.
#[test]
fn pushes_coalesce_per_table_into_runs_of_one_target_mode_and_basis() {
    let mut buf = TxnBuffer::default();
    let read = |lsn, whole_table| Some(ReadBasis { lsn, whole_table });
    for (tid, batch, mode, basis) in [
        (16, kv_rows(&[(1, 11, 1)]), Update, read(7, false)), // family 0, row 0
        (16, kv_rows(&[]), Update, read(5, true)),            // empty: opens no family, indexes nothing
        (16, kv_rows(&[(2, 21, 1)]), Update, read(7, false)), // extends family 0, row 1: the same read
        (16, kv_rows(&[(4, 41, 1)]), Update, read(8, false)), // family 1: another read
        (17, kv_rows(&[(1, 12, 1)]), Update, None),           // a different tid
        (16, kv_rows(&[(3, 31, 1)]), Error, None),            // family 2: the mode changed
        (16, del(1), Update, None),                           // family 3: back to Update, in call order
        (16, kv_rows(&[(5, 51, 1)]), Update, None),           // extends family 3
        (16, kv_rows(&[(1, 13, 1)]), Error, None),            // family 4: the Error re-insert
    ] {
        buf.push(tid, batch, mode, basis).unwrap();
    }
    buf.push(Target { tid: 16, token: 3 }, kv_rows(&[(6, 61, 1)]), Error, None)
        .unwrap(); // family 5: another descriptor

    let shape: Vec<_> = families(&buf)
        .into_iter()
        .map(|f| (f.target, f.mode, f.basis, f.batch.view().weights().collect::<Vec<_>>()))
        .collect();
    let t = |tid, token| Target { tid, token };
    assert_eq!(
        shape,
        vec![
            (t(16, 0), Update, read(7, false), vec![1, 1]),
            (t(16, 0), Update, read(8, false), vec![1]),
            (t(16, 0), Error, None, vec![1]),
            (t(16, 0), Update, None, vec![-1, 1]),
            (t(16, 0), Error, None, vec![1]),
            (t(16, 3), Error, None, vec![1]),
            (t(17, 0), Update, None, vec![1]),
        ]
    );

    assert_eq!(
        overlaid(&mut buf, 16),
        [(1, 13, 1), (2, 21, 1), (3, 31, 1), (4, 41, 1), (5, 51, 1), (6, 61, 1)],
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
        Arc::ptr_eq(&families(&buf)[0].batch, &rows),
        "a new family shares the batch"
    );
    assert_eq!(overlaid(&mut buf, 7), [(1, 11, 1)]);

    Arc::make_mut(&mut rows).extend_from(&kv_rows(&[(2, 21, 1)]));
    assert_eq!(contents(&families(&buf)[0].batch), [(1, 11, 1)]);

    buf.push(7, Arc::clone(&rows), Update, None).unwrap();
    assert_eq!(families(&buf).len(), 1);
    assert_eq!(contents(&families(&buf)[0].batch), [(1, 11, 1), (1, 11, 1), (2, 21, 1)]);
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
    let (ask, own) = split_read(Some(&mut buf), 16, &s, spec.clone(), &s).unwrap();
    assert_eq!(ask.as_ref(), Some(&spec), "an untouched relation");
    assert!(own.is_empty());

    buf.push(16, kv_rows(&[(1, 10, 0)]), Update, None).unwrap();
    let (ask, own) = split_read(Some(&mut buf), 16, &s, spec.clone(), &s).unwrap();
    assert_eq!(ask.as_ref(), Some(&spec), "only a weight-0 op");
    assert!(own.is_empty());
}

/// The read-your-own-writes index is built on read: a blind transaction builds
/// none of it, a read indexes only the relation it reads, and a write after a
/// read waits for the next read.
#[test]
fn the_read_index_is_built_on_read() {
    let indexed = |buf: &TxnBuffer| buf.tables.iter().map(TableWrites::indexed_keys).sum::<usize>();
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
    let shape: Vec<_> = families(&buf).iter().map(|f| (f.target.tid, f.batch.len())).collect();
    assert_eq!(shape, [(16, 1)], "the refused batch left no trace");
    let spec = ReadSpec::all_rows(ReadBound::None);
    assert!(split_read(Some(&mut buf), 16, &wide, spec, &wide).is_err());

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
    assert_eq!(families(&buf).iter().map(|f| f.batch.len()).sum::<usize>(), 1);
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
/// inserts, at weight 1 and ascending by key; a key set narrows them to its keys,
/// and asks the server for the others. The written keys are every key with an
/// op, whatever its sign, and a table is deleted from blind while some key's
/// last op is a retraction no read was built from; one a read was built from is
/// not blind, even a read of the transaction's own rows alone, and a rollback
/// forgets a blind one it discards.
#[test]
fn live_rows_are_each_written_keys_last_insert() {
    let s = kv_schema(TypeCode::I64);
    let deletes_blind =
        |buf: &mut TxnBuffer, tid| (buf.table_mut(tid)).is_some_and(|t| t.indexed().1.blind_deletes > 0);
    let mut buf = TxnBuffer::default();
    buf.push(7, kv_rows(&[(4, 40, 2), (1, 10, 1), (3, 30, 1)]), Error, None)
        .unwrap();
    assert!(!deletes_blind(&mut buf, 7), "inserts alone delete nothing");
    let basis = Some(ReadBasis { lsn: 1, whole_table: false });
    buf.push(7, del(5), Update, basis).unwrap();
    assert!(!deletes_blind(&mut buf, 7), "a statement's delete");
    buf.push(7, kv_rows(&[(6, 60, -1), (6, 61, 1)]), Update, None).unwrap();
    assert!(
        !deletes_blind(&mut buf, 7),
        "a blind update beside a statement's delete"
    );
    let own = Some(ReadBasis { lsn: BLIND, whole_table: false });
    buf.push(7, kv_rows(&[(6, 61, -1)]), Update, own).unwrap();
    assert!(!deletes_blind(&mut buf, 7), "a statement's delete of an own row");
    buf.push(7, kv_rows(&[(6, 61, 1)]), Error, None).unwrap();
    let at = buf.open_savepoint(None).unwrap();
    buf.push(7, del(3), Update, None).unwrap();
    buf.push(7, kv_rows(&[(3, 33, 1)]), Error, None).unwrap();
    assert!(!deletes_blind(&mut buf, 7), "a delete then a re-insert leaves the key");
    buf.push(7, del(2), Update, None).unwrap();
    assert!(deletes_blind(&mut buf, 7));
    assert!(!deletes_blind(&mut buf, 8), "a table the transaction never wrote");
    buf.rollback_to_savepoint(at).unwrap();
    assert!(!deletes_blind(&mut buf, 7), "the blind delete rolled back");
    buf.push(7, del(3), Update, None).unwrap();
    buf.push(7, kv_rows(&[(3, 33, 1)]), Error, None).unwrap();
    buf.push(7, del(2), Update, None).unwrap();
    buf.release_savepoint(at).unwrap();

    let mut split = |bound| split_read(Some(&mut buf), 7, &s, ReadSpec::all_rows(bound), &s).unwrap();
    let (ask, live) = split(ReadBound::None);
    assert_eq!(in_order(&live), [(1, 10, 1), (3, 33, 1), (4, 40, 1), (6, 61, 1)]);
    let written = s.pk_keys([[1], [2], [3], [4], [5], [6]]);
    assert_eq!(ask.unwrap().exclude, Some(written));
    let (ask, some) = split(ReadBound::PkSet(s.pk_keys([[2], [3], [9]])));
    assert_eq!(in_order(&some), [(3, 33, 1)]);
    let ask = ask.unwrap();
    assert_eq!((ask.bound, ask.exclude), (ReadBound::PkSet(s.pk_keys([[9]])), None));
    let (ask, none) = split(ReadBound::PkSet(s.pk_keys([[2], [5]])));
    assert!(ask.is_none() && none.is_empty(), "every key the bound names is written");

    let (ask, _) = split_read(Some(&mut buf), 8, &s, ReadSpec::all_rows(ReadBound::None), &s).unwrap();
    assert_eq!(ask.unwrap().exclude, None);
}

/// The transaction's own partial goes through the read's range, predicate and
/// sink as a worker's would; a reply layout other than the sink's is refused.
#[test]
fn the_own_partial_keeps_what_the_read_keeps() {
    use gnitz_wire::{KeyRange, PkColList};
    let s = kv_schema(TypeCode::I64);
    // `v > 15`, over the source schema's column indices.
    let over_15 = gnitz_zset_testkit::cmp_all(&[(gnitz_expr::CmpOp::Gt, 1, 15)]).to_blob_bytes();
    let mut buf = TxnBuffer::default();
    buf.push(
        7,
        kv_rows(&[(1, 10, 1), (2, 20, 1), (5, 50, 1), (6, 60, 1)]),
        Update,
        None,
    )
    .unwrap();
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
        let (_, got) = split_read(Some(&mut buf), 7, &s, spec, &s).unwrap();
        assert_eq!(in_order(&got), want, "{what}");
    }
    let (keys_only, _) = key_reply(&s);
    let spec = ReadSpec::all_rows(ReadBound::None);
    assert!(split_read(Some(&mut buf), 7, &s, spec, &keys_only).is_err());
}

/// A descriptor of class `class` under id `tid`, reading the tables `reads`
/// and reached by cascades from the tables `cascaded_from`.
fn reach_desc(tid: u64, class: RelClass, reads: &[u64], cascaded_from: &[u64]) -> RelDescriptor {
    RelDescriptor {
        tid,
        class,
        pk_repeats: false,
        serial: false,
        schema: kv_schema(TypeCode::I64),
        indexes: Vec::new(),
        reach: gnitz_wire::TxnReach {
            children: Vec::new(),
            reads: reads.to_vec(),
            cascaded_from: cascaded_from.to_vec(),
        },
        token: 0,
    }
}

/// A view is refused while it reads a table the transaction has written, or
/// one a cascade from a blind delete reaches; a table only while such a
/// cascade reaches it. A statement's delete, whose cascade it applied itself,
/// counts as a write alone, and an insert starts no cascade.
#[test]
fn a_read_is_refused_where_the_transactions_writes_cannot_reach_it() {
    use RelClass::{FedView, Stream, Table, View};
    // `t2` is reached from `t1`, `t3` from both; `v10` reads `t5`, `v12` `t3`.
    let t2 = reach_desc(2, Table, &[], &[1]);
    let t3 = reach_desc(3, Table, &[], &[1, 2]);
    let t5 = reach_desc(5, Table, &[], &[]);
    let v10 = reach_desc(10, View, &[5], &[]);
    let v12 = reach_desc(12, FedView, &[3], &[1, 2]);
    let s = reach_desc(13, Stream, &[], &[]);
    let statement = Some(ReadBasis { lsn: 1, whole_table: false });
    let refused = |c: &mut GnitzClient, d: &RelDescriptor| c.txn_refuse_unseen(d).err().map(|e| e.to_string());

    let (mut c, _peer) = in_txn();
    buf(&mut c).push(5, kv_rows(&[(1, 10, 1)]), Error, None).unwrap();
    for d in [&t2, &t3, &t5, &v12, &s] {
        assert_eq!(refused(&mut c, d), None, "relation {}, t5 written", d.tid);
    }
    let why = refused(&mut c, &v10).expect("a view over t5");
    assert!(
        why.contains("view 'relation 10'") && why.contains("this transaction has written 'relation 5'"),
        "{why}"
    );

    let (mut c, _peer) = in_txn();
    for t in [1, 2, 3] {
        buf(&mut c).push(t, del(1), Update, statement).unwrap();
    }
    for d in [&t2, &t3, &t5, &v10] {
        assert_eq!(refused(&mut c, d), None, "relation {}, t1 deleted from", d.tid);
    }
    let why = refused(&mut c, &v12).expect("a view over t3, which the cascade wrote");
    assert!(why.contains("this transaction has written 'relation 3'"), "{why}");

    let (mut c, _peer) = in_txn();
    buf(&mut c).push(1, kv_rows(&[(2, 20, 1)]), Error, None).unwrap();
    for d in [&t2, &t3, &v12] {
        assert_eq!(refused(&mut c, d), None, "relation {}, t1 inserted into", d.tid);
    }
    buf(&mut c).push(1, del(1), Update, None).unwrap();
    for d in [&t2, &t3] {
        let why = refused(&mut c, d).expect("reached by the cascade");
        assert!(why.contains(&format!("table 'relation {}'", d.tid)), "{why}");
        assert!(
            why.contains("a delete pushed to 'relation 1' in this transaction cascades to"),
            "{why}"
        );
    }
    let why = refused(&mut c, &v12).expect("reads a table the cascade reaches");
    assert!(
        why.contains("view 'relation 12'") && why.contains("cascades to a table it reads"),
        "{why}"
    );
    for d in [&t5, &v10, &s] {
        assert_eq!(refused(&mut c, d), None, "relation {}, t1 deleted blind", d.tid);
    }
}

/// `(tid, token, mode, basis, rows)` of each family, in creation order.
fn shape(buf: &TxnBuffer) -> Vec<(u64, u64, WireConflictMode, Option<ReadBasis>, usize)> {
    (families(buf).into_iter())
        .map(|f| (f.target.tid, f.target.token, f.mode, f.basis, f.batch.len()))
        .collect()
}

/// A rollback returns every table to its savepoint: a family the savepoint
/// holds keeps the rows it held, the families opened since are dropped, and a
/// table first written since is gone. A write after the rollback extends a
/// kept family again.
#[test]
fn a_rollback_returns_every_table_to_its_savepoint() {
    let mut buf = TxnBuffer::default();
    let read = |lsn, whole_table| Some(ReadBasis { lsn, whole_table });
    buf.push(16, kv_rows(&[(1, 10, 1)]), Update, read(9, false)).unwrap();
    buf.push(17, kv_rows(&[(1, 11, 1)]), Error, None).unwrap();
    let before = shape(&buf);
    let m = buf.open_savepoint(None).unwrap();

    buf.push(16, kv_rows(&[(2, 20, 1)]), Update, read(9, false)).unwrap();
    buf.push(
        Target { tid: 16, token: 4 },
        kv_rows(&[(5, 50, 1)]),
        Update,
        read(5, true),
    )
    .unwrap();
    buf.push(17, del(1), Update, read(3, false)).unwrap();
    buf.push(17, kv_rows(&[(1, 12, 1)]), Error, None).unwrap();
    buf.push(18, kv_rows(&[(3, 30, 1)]), Update, None).unwrap();
    assert_eq!(shape(&buf)[0].4, 2, "a family the savepoint holds grows");
    assert_eq!(overlaid(&mut buf, 16), [(1, 10, 1), (2, 20, 1), (5, 50, 1)]);

    buf.rollback_to_savepoint(m).unwrap();
    assert_eq!(shape(&buf), before);
    assert!(
        !buf.tables.iter().any(|t| t.tid() == 18),
        "a table first written after the savepoint is gone"
    );
    assert_eq!(overlaid(&mut buf, 16), [(1, 10, 1)]);
    assert_eq!(overlaid(&mut buf, 17), [(1, 11, 1)]);
    assert_eq!(overlaid(&mut buf, 18), []);

    buf.push(16, kv_rows(&[(4, 40, 1)]), Update, read(9, false)).unwrap();
    buf.push(17, del(1), Update, None).unwrap();
    assert_eq!(overlaid(&mut buf, 16), [(1, 10, 1), (4, 40, 1)]);
    assert_eq!(overlaid(&mut buf, 17), []);
    let rows: Vec<_> = shape(&buf).iter().map(|f| (f.0, f.4)).collect();
    assert_eq!(rows, [(16, 2), (17, 1), (17, 1)], "16's write extended its kept family");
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
    let (ask, _) = split_read(Some(&mut buf), 16, &s, spec, &s).unwrap();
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
    let rows = |buf: &TxnBuffer| families(buf).iter().map(|f| f.batch.len()).sum::<usize>();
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
    assert!(!buf.aborted && buf.tables.is_empty());
    buf.push(16, kv_rows(&[(2, 20, 1)]), Update, None).unwrap();
}
