//! A DELETE inside a transaction, then its COMMIT: the statement as a delete
//! of the rows' keys alone, which the COMMIT cascades, against
//! [`GnitzClient::delete_where`], which applies the cascade itself. Of parents
//! two levels of `ON DELETE CASCADE` above their descendants, and of a table
//! nothing references. Per transaction:
//! requests sent, the client thread's instructions, the CPU time of the
//! server's processes, and wall clock, each the median of interleaved
//! repeats.

use super::*;
use gnitz_core::RmwRead;
use gnitz_foundation::perf::Counter;
use gnitz_wire::{ReadBound, WireConflictMode};
use std::time::Instant;

const WORKERS: usize = 4;
const PARENTS: u64 = 20_000;
/// Children per parent; each child has one grandchild.
const FANOUT: u64 = 2;
const REPEATS: usize = 7;
const TXNS: u64 = 20;

/// Nanoseconds on CPU of every thread of `pid`.
fn cpu_ns(pid: u32) -> u64 {
    let mut total = 0;
    for task in std::fs::read_dir(format!("/proc/{pid}/task")).unwrap() {
        let stat = std::fs::read_to_string(task.unwrap().path().join("schedstat")).unwrap_or_default();
        total += stat.split_whitespace().next().map_or(0, |n| n.parse::<u64>().unwrap());
    }
    total
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(f64::total_cmp);
    v[v.len() / 2]
}

/// Seed `table`'s first `n` keys, its other columns `cols(key)`.
fn seed(db: &mut Db, table: &RelDescriptor, n: u64, cols: impl Fn(u64) -> Vec<u128>) {
    let mut batch = ZSetBatch::new(&table.schema);
    for k in 0..n {
        let mut b = batch.builder();
        b.begin_row(k as u128, 1);
        for v in cols(k) {
            b.put_int(v);
        }
    }
    block_on(db.client.push(table.tid, batch, WireConflictMode::Update)).unwrap();
}

/// `[requests, client instructions, server CPU µs, wall µs]` per transaction
/// deleting `per_txn` rows of `target` from key `*next` on, the median of
/// [`REPEATS`] interleaved runs of each variant: the keys-only delete, then
/// [`GnitzClient::delete_where`].
fn measure(db: &mut Db, target: &RelDescriptor, per_txn: u64, next: &mut u64) -> [[f64; 4]; 2] {
    let master = children(std::process::id())[0];
    let server = || cpu_ns(master) + children(master).into_iter().map(cpu_ns).sum::<u64>();
    let instructions = Counter::instructions();
    let mut runs: [Vec<[f64; 4]>; 2] = Default::default();
    for _ in 0..REPEATS {
        for (variant, run) in runs.iter_mut().enumerate() {
            let (r0, s0, t0) = (db.client.requests_sent(), server(), Instant::now());
            let ((), ins) = instructions.measure(|| {
                for _ in 0..TXNS {
                    let keys: Vec<[u128; 1]> = (*next..*next + per_txn).map(|k| [k as u128]).collect();
                    *next += per_txn;
                    let bound = ReadBound::PkSet(target.schema.pk_keys(keys));
                    db.client.txn_begin().unwrap();
                    let deleted = match variant {
                        0 => block_on(db.client.read_modify_write(
                            RmwRead {
                                target,
                                bound,
                                predicate: Vec::new(),
                                keys: true,
                                whole_table: false,
                            },
                            |held| Ok::<_, ClientError>(ZSetBatch::key_rows(&target.schema, held.view().pk(), -1)),
                        )),
                        _ => block_on(db.client.delete_where(target, bound, Vec::new())),
                    };
                    assert_eq!(deleted.unwrap() as u64, per_txn);
                    block_on(db.client.txn_commit()).unwrap();
                }
            });
            let n = TXNS as f64;
            run.push([
                (db.client.requests_sent() - r0) as f64 / n,
                ins as f64 / n,
                (server() - s0) as f64 / 1e3 / n,
                t0.elapsed().as_secs_f64() * 1e6 / n,
            ]);
        }
    }
    runs.map(|run| std::array::from_fn(|i| median(run.iter().map(|r| r[i]).collect())))
}

#[test]
#[ignore = "benchmark; run with --release --ignored --nocapture --test-threads=1"]
fn cascading_delete_in_a_transaction_bench() {
    let mut db = Db::boot(WORKERS);
    db.exec(
        "CREATE TABLE p (id BIGINT PRIMARY KEY, x BIGINT);
         CREATE TABLE ch (id BIGINT PRIMARY KEY, pid BIGINT REFERENCES p(id) ON DELETE CASCADE, v BIGINT);
         CREATE TABLE gc (id BIGINT PRIMARY KEY, cid BIGINT REFERENCES ch(id) ON DELETE CASCADE);
         CREATE TABLE lone (id BIGINT PRIMARY KEY, x BIGINT)",
    );
    let (p, ch, gc, lone) = (db.rel("p"), db.rel("ch"), db.rel("gc"), db.rel("lone"));
    seed(&mut db, &p, PARENTS, |_| vec![0]);
    seed(&mut db, &ch, PARENTS * FANOUT, |c| vec![(c / FANOUT) as u128, 0]);
    seed(&mut db, &gc, PARENTS * FANOUT, |c| vec![c as u128]);
    seed(&mut db, &lone, PARENTS, |_| vec![0]);

    let (mut next_p, mut next_lone) = (0, 0);
    let shapes = [
        ("1 parent/txn", &p, 1),
        ("32 parents/txn", &p, 32),
        ("1 unreferenced row/txn", &lone, 1),
    ];
    for (shape, target, per_txn) in shapes {
        let next = if target.tid == p.tid {
            &mut next_p
        } else {
            &mut next_lone
        };
        let got = measure(&mut db, target, per_txn, next);
        for (variant, m) in ["keys, COMMIT cascades", "delete_where"].iter().zip(got) {
            println!(
                "cascading_delete [{shape}, {variant}]: {:.1} requests  {:.0} client instr  \
                 {:.0} µs server CPU  {:.0} µs wall",
                m[0], m[1], m[2], m[3],
            );
        }
    }
    assert!(next_p <= PARENTS && next_lone <= PARENTS, "ran out of rows");
    let left = (PARENTS - next_p) as i64;
    assert_eq!(
        db.rows("SELECT COUNT(*) AS n FROM ch", &["n"]),
        [[left * FANOUT as i64, 1]]
    );
    assert_eq!(
        db.rows("SELECT COUNT(*) AS n FROM gc", &["n"]),
        [[left * FANOUT as i64, 1]]
    );
}
