//! [`GnitzClient::txn_lock_rows`] against a real server: two connections
//! on one table `t(pk, val)` holding `(1, 10)` and `(2, 20)`, `a` locking rows
//! inside a transaction while `b` commits around it.

use super::*;
use crate::{RelDescriptor, RmwRead, ScanReply};
use gnitz_wire::{ReadSink, WireStatus};

struct Fixture {
    _srv: ServerHandle,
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
    commit(&mut a, &target, 1, 10);
    commit(&mut a, &target, 2, 20);
    Fixture { _srv: srv, a, b, target }
}

/// Commit `(pk, val)` into `t` through `client`, in autocommit.
fn commit(client: &mut GnitzClient, target: &RelDescriptor, pk: u128, val: i64) {
    let mut batch = ZSetBatch::new(&target.schema);
    batch.builder().begin_row(pk, 1).put_int(val as u128);
    block_on(client.push(target.tid, batch, WireConflictMode::Update)).unwrap();
}

/// `a`'s locking read of every row of `t`, the result kept to the keys `keep`
/// lists; answers the result's keys.
fn lock(f: &mut Fixture, keep: &'static [u64]) -> Result<Vec<u64>, ClientError> {
    let spec = ReadSpec {
        bound: ReadBound::None,
        exclude: None,
        predicate: Vec::new(),
        sink: ReadSink::all_rows(),
    };
    let rows = block_on(f.a.txn_scan_spec(&f.target, spec, &f.target.schema))?;
    let kept: Vec<u32> = (0..rows.batch.len() as u32)
        .filter(|&r| keep.contains(&(rows.batch.pk(r as usize) as u64)))
        .collect();
    let read = ScanReply {
        batch: rows.batch.gather(&kept),
        lsn: rows.lsn,
    };
    block_on(f.a.txn_lock_rows(&f.target, &read))?;
    let batch = read.batch;
    let mut keys: Vec<u64> = (0..batch.len()).map(|r| batch.pk(r) as u64).collect();
    keys.sort_unstable();
    Ok(keys)
}

/// Every row of `t` as `(pk, val, weight)`.
fn table(client: &mut GnitzClient, target: &RelDescriptor) -> Vec<(u64, i64, i64)> {
    let mut rows: Vec<_> = weighted_rows(&scan_all(client, target.tid, &target.schema))
        .into_iter()
        .map(|(pk, cells, w)| (pk, cells[0], w))
        .collect();
    rows.sort_unstable();
    rows
}

/// A commit to a key the transaction locked, after its read, refuses its
/// COMMIT; one to a key it read but did not return does not. A committed lock
/// leaves the table as it was.
#[test]
fn a_commit_to_a_returned_row_after_the_read_refuses_the_commit() {
    for (written, refused) in [(1, true), (2, false)] {
        let mut f = boot();
        f.a.txn_begin().unwrap();
        assert_eq!(lock(&mut f, &[1]).unwrap(), [1]);
        let target = Arc::clone(&f.target);
        commit(&mut f.b, &target, written, 99);
        let committed = block_on(f.a.txn_commit());
        match refused {
            true => {
                let err = committed.expect_err("the lock conflicts");
                assert_eq!(err.status(), Some(WireStatus::TxnConflict), "{err:?}");
            }
            false => assert!(committed.unwrap() > 0, "the lock is a durable write"),
        }
        let want = match written {
            1 => [(1, 99, 1), (2, 20, 1)],
            _ => [(1, 10, 1), (2, 99, 1)],
        };
        assert_eq!(table(&mut f.a, &target), want);
    }
}

/// A committed lock refuses the COMMIT of another transaction whose
/// read-modify-write of the key read before it.
#[test]
fn a_committed_lock_refuses_an_earlier_read_of_its_key() {
    let mut f = boot();
    let target = Arc::clone(&f.target);
    f.b.txn_begin().unwrap();
    let read = RmwRead {
        target: &target,
        bound: ReadBound::PkSet(target.schema.pk_keys([[1]])),
        predicate: Vec::new(),
        keys: false,
        whole_table: false,
    };
    block_on(f.b.read_modify_write(read, Ok::<_, ClientError>)).unwrap();
    f.a.txn_begin().unwrap();
    assert_eq!(lock(&mut f, &[1, 2]).unwrap(), [1, 2]);
    block_on(f.a.txn_commit()).unwrap();
    let err = block_on(f.b.txn_commit()).expect_err("the lock landed after b's read");
    assert_eq!(err.status(), Some(WireStatus::TxnConflict), "{err:?}");
    assert_eq!(table(&mut f.a, &target), [(1, 10, 1), (2, 20, 1)]);
}

/// A row the transaction wrote itself is returned and not written again: a
/// commit to its key by another client after the read is the write's own
/// conflict, not the lock's.
#[test]
fn a_row_the_transaction_wrote_is_not_written_again() {
    let mut f = boot();
    let target = Arc::clone(&f.target);
    f.a.txn_begin().unwrap();
    let mut own = ZSetBatch::new(&target.schema);
    own.builder().begin_row(3, 1).put_int(30);
    block_on(f.a.push(target.tid, own, WireConflictMode::Error)).unwrap();
    assert_eq!(lock(&mut f, &[3]).unwrap(), [3]);
    commit(&mut f.b, &target, 1, 99);
    block_on(f.a.txn_commit()).unwrap();
    assert_eq!(table(&mut f.a, &target), [(1, 99, 1), (2, 20, 1), (3, 30, 1)]);
}

/// A row deleted between the read and the re-read of the rows it locks refuses
/// the read itself as a conflict, and the delete stands.
#[test]
fn a_row_deleted_before_its_re_read_refuses_the_read() {
    let mut f = boot();
    let target = Arc::clone(&f.target);
    f.a.txn_begin().unwrap();
    let spec = ReadSpec {
        bound: ReadBound::None,
        exclude: None,
        predicate: Vec::new(),
        sink: ReadSink::all_rows(),
    };
    let read = block_on(f.a.txn_scan_spec(&target, spec, &target.schema)).unwrap();
    let gone = ZSetBatch::key_rows(&target.schema, target.schema.pk_keys([[1]]).as_bytes(), -1);
    block_on(f.b.push(target.tid, gone, WireConflictMode::Update)).unwrap();
    let read = block_on(f.a.txn_lock_rows(&target, &read));
    let err = read.expect_err("a locked row was deleted before its re-read");
    assert_eq!(err.status(), Some(WireStatus::TxnConflict), "{err:?}");
    f.a.txn_rollback().unwrap();
    assert_eq!(table(&mut f.a, &target), [(2, 20, 1)]);
}

/// Outside a transaction there is nothing to hold a lock: refused.
#[test]
fn outside_a_transaction_it_is_refused() {
    let mut f = boot();
    let err = lock(&mut f, &[1]).expect_err("no transaction");
    assert!(err.to_string().contains("no transaction open"), "{err}");
}
