use super::*;
use crate::test_support::{make_batch, make_batch_u128, make_schema_u64_i64, make_schema_u128_i64};
use gnitz_wire::multi_frame::ReadBasis;
use gnitz_zset::repr::{Batch, MemBatch};

/// The read at `lsn`, of the whole table when `whole_table`.
fn read(lsn: u64, whole_table: bool) -> ReadBasis {
    ReadBasis { lsn, whole_table }
}

/// [`CommitLog::refuses`] of one write.
fn refuses(log: &CommitLog, read: ReadBasis, rows: MemBatch<'_>) -> bool {
    log.refuses([(read, rows)])
}

/// Rows of the keys `pks`, each at weight `1`, over `(u64 pk, i64)`.
fn keys(pks: &[u64]) -> Batch {
    let rows: Vec<(u64, i64, i64)> = pks.iter().map(|&pk| (pk, 1, 0)).collect();
    make_batch(&make_schema_u64_i64(), &rows)
}

/// A commit after the basis touches a family only through a key both carry,
/// at any weight; a commit at or before the basis never does.
#[test]
fn only_a_later_commit_of_a_shared_key_touches_a_family() {
    let mut log = CommitLog::new(0, 100);
    log.record(keys(&[1, 2]).as_mem_batch(), 10);
    let retract = make_batch(&make_schema_u64_i64(), &[(3, -1, 0)]);
    log.record(retract.as_mem_batch(), 20);

    let touched = |basis, pks: &[u64]| refuses(&log, read(basis, false), keys(pks).as_mem_batch());
    assert!(touched(5, &[2]), "a key the first commit wrote");
    assert!(touched(5, &[3]), "a key the second retracted");
    assert!(!touched(5, &[4, 5]), "keys no commit wrote");
    assert!(!touched(10, &[1, 2]), "the read saw the first commit");
    assert!(touched(10, &[3, 9]));
    assert!(!touched(20, &[1, 2, 3]), "the read saw both");
    // Every key of a large family against a small tail, and the reverse.
    let many: Vec<u64> = (100..200).chain([3]).collect();
    assert!(touched(10, &many));
    assert!(!touched(0, &(100..200).collect::<Vec<_>>()));
}

/// A key wider than eight bytes is matched through its hashed probe key.
#[test]
fn a_wide_key_is_matched_by_its_fingerprint() {
    let schema = make_schema_u128_i64();
    let wide = |pks: &[u128]| make_batch_u128(&schema, &pks.iter().map(|&pk| (pk, 1, 0)).collect::<Vec<_>>());
    let mut log = CommitLog::new(0, 100);
    log.record(wide(&[1 << 100, 7]).as_mem_batch(), 10);
    assert!(refuses(&log, read(5, false), wide(&[1 << 100]).as_mem_batch()));
    assert!(!refuses(&log, read(5, false), wide(&[1 << 99, 8]).as_mem_batch()));
}

/// Past its capacity the log drops its oldest keys and refuses every basis
/// below the newest commit it dropped one of; it still answers for one at or
/// above it. A commit of more rows than the capacity is dropped at once.
#[test]
fn the_log_answers_only_back_to_its_newest_dropped_commit() {
    let mut log = CommitLog::new(0, 3);
    log.record(keys(&[1, 2]).as_mem_batch(), 10);
    log.record(keys(&[3]).as_mem_batch(), 20);
    assert!(!refuses(&log, read(5, false), keys(&[9]).as_mem_batch()));
    log.record(keys(&[4]).as_mem_batch(), 30);
    assert_eq!(log.keys.len(), 3, "commit 10 has a key dropped");
    assert!(refuses(&log, read(9, false), keys(&[9]).as_mem_batch()));
    assert!(!refuses(&log, read(10, false), keys(&[9]).as_mem_batch()));
    assert!(refuses(&log, read(10, false), keys(&[4]).as_mem_batch()));

    log.record(keys(&[5, 6, 7, 8]).as_mem_batch(), 40);
    assert!(log.keys.is_empty());
    assert!(refuses(&log, read(30, false), keys(&[9]).as_mem_batch()));
    assert!(!refuses(&log, read(40, false), keys(&[5]).as_mem_batch()));
}

/// A commit at LSN `0`, which rode no zone, is not logged.
#[test]
fn a_commit_riding_no_zone_is_not_logged() {
    let mut log = CommitLog::new(0, 100);
    log.record(keys(&[1]).as_mem_batch(), 10);
    log.record(keys(&[3]).as_mem_batch(), 0);
    assert!(refuses(&log, read(5, false), keys(&[1]).as_mem_batch()));
    assert!(!refuses(&log, read(5, false), keys(&[3]).as_mem_batch()));
}

/// After a whole-table read any later commit refuses, whatever keys it wrote.
#[test]
fn a_whole_read_is_refused_by_any_later_commit() {
    let mut log = CommitLog::new(0, 100);
    log.record(keys(&[1]).as_mem_batch(), 10);
    assert!(refuses(&log, read(5, true), keys(&[9]).as_mem_batch()));
    assert!(!refuses(&log, read(10, true), keys(&[9]).as_mem_batch()));
}

/// A key a dropped commit and a held one both wrote still refuses a basis
/// between them: only the dropped commit's claim on it goes.
#[test]
fn a_dropped_commit_leaves_a_newer_write_of_its_key() {
    let mut log = CommitLog::new(0, 2);
    log.record(keys(&[1]).as_mem_batch(), 10);
    log.record(keys(&[1]).as_mem_batch(), 20);
    log.record(keys(&[2]).as_mem_batch(), 30);
    assert!(refuses(&log, read(15, false), keys(&[1]).as_mem_batch()));
    assert!(!refuses(&log, read(20, false), keys(&[1]).as_mem_batch()));
}

/// A write of `rows` built from the read at `lsn`.
fn write(lsn: u64, rows: &Batch) -> (ReadBasis, MemBatch<'_>) {
    (read(lsn, false), rows.as_mem_batch())
}

/// Writes checked together are each checked from their own read: a commit
/// one write's read saw refuses no other write of its key built from a later
/// read, and refuses one built from an earlier one.
#[test]
fn writes_checked_together_are_each_checked_from_their_own_read() {
    let mut log = CommitLog::new(0, 100);
    log.record(keys(&[1]).as_mem_batch(), 10);
    log.record(keys(&[2]).as_mem_batch(), 20);
    let (k1, k2, k9) = (keys(&[1]), keys(&[2]), keys(&[9]));
    assert!(!log.refuses([write(10, &k1), write(20, &k2), write(5, &k9)]));
    assert!(
        log.refuses([write(10, &k1), write(15, &k2)]),
        "the second read missed commit 20"
    );
    assert!(
        log.refuses([write(15, &k1), write(5, &k1)]),
        "the older read of key 1 missed commit 10"
    );
    let whole = (read(10, true), k9.as_mem_batch());
    assert!(
        log.refuses([write(20, &k1), whole]),
        "a whole-table read missed commit 20"
    );
}
