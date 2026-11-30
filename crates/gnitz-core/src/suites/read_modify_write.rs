//! [`GnitzClient::read_modify_write`] against a real server: two connections on
//! one table `t(pk, val)` holding `(1, 0)`, and `a` incrementing pk 1's `val` in
//! autocommit while `b` writes around it.

use super::*;
use crate::{RelDescriptor, RmwRead};
use gnitz_wire::{WireStatus, write_u64_le};

struct Fixture {
    _srv: ServerHandle,
    schema_name: String,
    a: GnitzClient,
    b: GnitzClient,
    target: Arc<RelDescriptor>,
}

fn boot() -> Fixture {
    let srv = ServerHandle::start_n(2);
    let mut a = GnitzClient::connect(srv.sock_path()).unwrap();
    let b = GnitzClient::connect(srv.sock_path()).unwrap();
    let (schema_name, ..) = create_table(&mut a, schema_of(&[("pk", TypeCode::I64), ("val", TypeCode::I64)]));
    let target = block_on(a.resolve_relation(&rel(&schema_name, "t"))).unwrap();
    commit(&mut a, &target, 1, 0);
    Fixture { _srv: srv, schema_name, a, b, target }
}

/// Commit `(pk, val)` into `t` through `client`.
fn commit(client: &mut GnitzClient, target: &RelDescriptor, pk: u128, val: i64) {
    let s = &target.schema;
    let mut batch = ZSetBatch::new(s);
    batch.builder().begin_row(pk, 1).put_int(val as u128);
    block_on(client.push(target.tid, batch, WireConflictMode::Update)).unwrap();
}

/// `a`'s read of pk 1 and its `val + 1` build, which calls `side` first; the
/// read is marked as covering the whole table when `whole_table`.
fn run_increment(
    f: &mut Fixture,
    whole_table: bool,
    side: impl FnOnce(&mut GnitzClient, &RelDescriptor),
) -> Result<usize, ClientError> {
    let s = Arc::clone(&f.target.schema);
    let Fixture { a, b, target, .. } = f;
    let read = RmwRead {
        target,
        bound: ReadBound::PkSet(s.pk_keys([[1]])),
        predicate: Vec::new(),
        keys: false,
        whole_table,
    };
    block_on(a.read_modify_write(read, |mut rows| {
        side(&mut *b, target);
        rows.rewrite(|w| {
            let col = w.col_mut(0);
            for r in 0..col.len() / 8 {
                let v = read_i64_le(col, r * 8);
                write_u64_le(col, r * 8, (v + 1) as u64);
            }
        });
        Ok::<_, ClientError>(rows)
    }))
}

/// Every row of `t` at pk 1, as `(val, weight)`.
fn row_1(client: &mut GnitzClient, target: &RelDescriptor) -> Vec<(i64, i64)> {
    let b = scan_all(client, target.tid, &target.schema);
    weighted_rows(&b)
        .into_iter()
        .filter(|&(pk, ..)| pk == 1)
        .map(|(_, cells, w)| (cells[0], w))
        .collect()
}

/// A write of the read's key landing between the read and the push refuses the
/// push, naming the table, after one read and one push; the increment does not
/// land. So does a write of another key after a read marked as covering the
/// whole table.
#[test]
fn a_write_after_the_read_is_refused_naming_the_table() {
    for (whole_table, pk, val) in [(false, 1, 100), (true, 2, 0)] {
        let mut f = boot();
        let before = f.a.requests_sent();
        let err = run_increment(&mut f, whole_table, |b, t| commit(b, t, pk, val)).expect_err("the push conflicts");
        assert_eq!(err.status(), Some(WireStatus::TxnConflict), "{err:?}");
        assert!(err.to_string().contains(&format!("'{}.t'", f.schema_name)), "{err}");
        assert_eq!(f.a.requests_sent() - before, 2, "SCAN_MULTI and PUSH_TXN");
        assert_eq!(row_1(&mut f.a, &f.target), [(val, 1)]);
    }
}

/// A write of another key landing between the read and the push leaves the
/// push standing, in one read and one push.
#[test]
fn a_write_of_another_key_after_the_read_is_no_conflict() {
    let mut f = boot();
    let before = f.a.requests_sent();
    let result = run_increment(&mut f, false, |b, t| commit(b, t, 2, 0));
    assert_eq!(result.unwrap(), 1);
    assert_eq!(f.a.requests_sent() - before, 2, "SCAN_MULTI and PUSH_TXN");
    assert_eq!(row_1(&mut f.a, &f.target), [(1, 1)]);
}

/// A write committed before the statement's read is inside its watermark: the
/// statement commits, in one read and one push.
#[test]
fn a_write_the_read_saw_is_no_conflict() {
    let mut f = boot();
    let target = Arc::clone(&f.target);
    commit(&mut f.b, &target, 1, 100);
    let before = f.a.requests_sent();
    let result = run_increment(&mut f, false, |_, _| {});
    assert_eq!(result.unwrap(), 1);
    assert_eq!(f.a.requests_sent() - before, 2, "SCAN_MULTI and PUSH_TXN");
    assert_eq!(row_1(&mut f.a, &target), [(101, 1)]);
}

/// Two statements of one transaction read `t` at watermarks a commit by `b`
/// falls between, to the key the second reads and sees: each write is
/// checked from its own read, so the transaction commits with `b`'s write in
/// the second statement's.
#[test]
fn a_commit_a_later_statement_saw_is_no_conflict() {
    let mut f = boot();
    let target = Arc::clone(&f.target);
    commit(&mut f.a, &target, 2, 0);
    f.a.txn_begin().unwrap();
    run_increment(&mut f, false, |_, _| {}).unwrap();
    commit(&mut f.b, &target, 2, 100);
    let s = Arc::clone(&target.schema);
    let read = RmwRead {
        target: &target,
        bound: ReadBound::PkSet(s.pk_keys([[2]])),
        predicate: Vec::new(),
        keys: false,
        whole_table: false,
    };
    block_on(f.a.read_modify_write(read, Ok::<_, ClientError>)).unwrap();
    block_on(f.a.txn_commit()).unwrap();
    assert_eq!(row_1(&mut f.a, &target), [(1, 1)]);
}
