use super::*;
use crate::test_support::{make_batch, make_batch_u128, make_schema_u64_i64, make_schema_u128_i64};
use gnitz_foundation::perf::Counter;
use gnitz_wire::multi_frame::ReadBasis;
use gnitz_zset::repr::Batch;
use std::hint::black_box;

/// Rows of `n` keys, the first built from `from`.
type MakeRows = fn(u64, u64) -> Batch;

/// What the commit log costs, in instructions per key: a commit logged into a
/// full log, which drops as many keys as it adds; and the check of a family
/// against commits after its basis: one probe of the log per family key.
#[test]
#[ignore = "benchmark; run with --release --ignored --nocapture --test-threads=1"]
fn occ_log_bench() {
    const CAP: usize = 16 * 1024;
    let counter = Counter::instructions();
    let narrow = |from: u64, n: u64| {
        let rows: Vec<(u64, i64, i64)> = (from..from + n)
            .map(|pk| (pk.wrapping_mul(0x9E37_79B9), 1, 0))
            .collect();
        make_batch(&make_schema_u64_i64(), &rows)
    };
    let wide = |from: u64, n: u64| {
        let rows: Vec<(u128, i64, i64)> = (from..from + n)
            .map(|pk| ((pk as u128) << 64 | pk as u128, 1, 0))
            .collect();
        make_batch_u128(&make_schema_u128_i64(), &rows)
    };
    for (shape, make) in [("8-byte", narrow as MakeRows), ("16-byte", wide)] {
        for rows in [1u64, 100, 4_000] {
            let mut log = CommitLog::new(0, CAP);
            let mut lsn = 1;
            // Filled, so each commit measured drops the oldest.
            for at in (0..CAP as u64).step_by(rows as usize) {
                log.record(make(at, rows).as_mem_batch(), lsn);
                lsn += 1;
            }
            let batch = make(1 << 40, rows);
            let ((), instr) = counter.measure(|| log.record(black_box(batch.as_mem_batch()), lsn));
            println!(
                "occ_log_bench record {shape:<7} {rows:>5} keys {:>7.1} instr/key",
                instr as f64 / rows as f64
            );
            // A family of `rows` keys against the newest `rows` keys committed,
            // then against a tail of 4 000 keys; neither shares a key.
            for tail in [rows, 4_000] {
                let basis = lsn - tail.div_ceil(rows);
                let family = make(1 << 50, rows);
                let (hit, instr) = counter.measure(|| {
                    log.refuses([(
                        ReadBasis { lsn: basis, whole_table: false },
                        black_box(family.as_mem_batch()),
                    )])
                });
                assert!(!hit);
                println!(
                    "occ_log_bench check  {shape:<7} {rows:>5} keys, {tail:>5}-key tail {:>7.1} instr/key",
                    instr as f64 / (rows + tail) as f64
                );
            }
        }
    }
}
