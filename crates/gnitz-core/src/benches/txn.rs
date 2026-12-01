use super::*;
use crate::test_support::{wide_rows, wide_schema};
use WireConflictMode::Update;

/// Instructions to buffer a one-row batch, by column count: as a buffer's
/// first family, and as one more push to a relation the buffer keeps growing
/// under.
#[test]
#[ignore = "benchmark; run with --release --ignored --nocapture --test-threads=1"]
fn txn_buffer_push_bench() {
    const ROUNDS: u64 = 2000;
    let counter = gnitz_foundation::perf::Counter::instructions();
    for ncols in [4usize, 64] {
        let schema = wide_schema(ncols, false);
        let push = |buf: &mut TxnBuffer| {
            let batch = wide_rows(&schema, 1, 0);
            counter.measure(|| buf.push(1, batch, Update, None).unwrap()).1
        };
        let mut buf = TxnBuffer::default();
        let mut first = push(&mut buf);
        for _ in 1..ROUNDS {
            first += push(&mut TxnBuffer::default());
        }
        let later: u64 = (0..ROUNDS).map(|_| push(&mut buf)).sum();
        println!(
            "txn push, {ncols} columns: new family {} / later push {} instr",
            first / ROUNDS,
            later / ROUNDS
        );
    }
}

/// Instructions per statement of a transaction whose every statement runs
/// under a savepoint of its own (a shell's ON_ERROR_ROLLBACK, a Python block
/// per row), as a plain INSERT does: a held-keys read of its key, a one-row
/// push, the release; then COMMIT's families. Written blind, the rows share a
/// family; each from a read of its own, as commits between statements leave
/// them, each opens one. A transaction of more statements costs each of them
/// no more.
#[test]
#[ignore = "benchmark; run with --release --ignored --nocapture --test-threads=1"]
fn txn_statement_savepoint_bench() {
    let counter = gnitz_foundation::perf::Counter::instructions();
    let s = crate::test_support::kv_schema(gnitz_wire::TypeCode::I64);
    for (shape, read) in [("blind", false), ("own reads", true)] {
        for n in [1_000u64, 16_000] {
            let mut buf = TxnBuffer::default();
            let (_, total) = counter.measure(|| {
                for pk in 0..n {
                    let at = buf.open_savepoint(None).unwrap();
                    let (reply, sink) = key_reply(&s);
                    let bound = ReadBound::PkSet(s.pk_keys([[pk as u128]]));
                    let spec = ReadSpec {
                        bound,
                        exclude: None,
                        predicate: Vec::new(),
                        sink,
                    };
                    std::hint::black_box(split_read(Some(&mut buf), 1, &s, spec, &reply).unwrap());
                    let row = crate::test_support::kv_rows(&[(pk, 1, 1)]);
                    let basis = read.then_some(ReadBasis { lsn: pk, whole_table: false });
                    buf.push(1, row, WireConflictMode::Error, basis).unwrap();
                    buf.release_savepoint(at).unwrap();
                }
                std::hint::black_box(buf.into_families());
            });
            println!(
                "txn statement under a savepoint, {shape}, {n} statements: {} instr",
                total / n
            );
        }
    }
}
