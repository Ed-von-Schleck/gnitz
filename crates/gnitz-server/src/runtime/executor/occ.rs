//! The keys each table's recent commits wrote ([`CommitLog`]), which the OCC
//! check of a `PUSH_TXN` family reads: a family conflicts with a commit after
//! its basis only when that commit wrote one of the family's keys.

use std::collections::VecDeque;

use gnitz_wire::multi_frame::ReadBasis;
use gnitz_zset::repr::MemBatch;
use gnitz_zset::schema::probe_key;
use rustc_hash::FxHashMap;

/// The keys a table's [`CommitLog`] holds at most, unless `GNITZ_OCC_LOG_KEYS`
/// sets another positive count.
const LOG_KEYS: usize = 16 * 1024;

/// The keys a table's [`CommitLog`] holds at most: [`LOG_KEYS`], or
/// `GNITZ_OCC_LOG_KEYS`.
pub(super) fn log_keys() -> usize {
    gnitz_foundation::env::env_num("GNITZ_OCC_LOG_KEYS", LOG_KEYS)
}

/// One table's commits, oldest first: the [`probe_key`] of every row each one
/// wrote, at any weight. Two keys sharing one read as one key, which can refuse
/// a write no commit touched but never admits one a commit did. It holds at
/// most a capacity of keys, dropping its oldest to stay within it, and answers
/// for a basis only back to its horizon. Logging a commit appends to it; a
/// check reads only the commits after its basis.
#[derive(Clone)]
pub(super) struct CommitLog {
    /// Each logged key's [`probe_key`] and its commit's LSN, in commit order.
    keys: VecDeque<(u64, u64)>,
    /// A basis below it may have been passed by a commit the log does not
    /// hold whole: the LSN of the newest commit a key was dropped from, or,
    /// while none was, the one the log was started at. It is the newest
    /// commit's while the log holds none.
    horizon: u64,
    /// The keys the log holds at most.
    cap: usize,
}

impl CommitLog {
    /// A log of no commit, answering for a basis back to `horizon`, which
    /// holds at most `cap` keys.
    pub(super) fn new(horizon: u64, cap: usize) -> CommitLog {
        CommitLog { keys: VecDeque::new(), horizon, cap }
    }

    /// Log a commit of `rows` at `lsn`, then drop the oldest keys until at
    /// most the capacity is held. A commit at LSN `0` rode no zone, so no
    /// basis is below it, and is not logged. A commit of more rows than the
    /// capacity is dropped at once, and every commit before it with it.
    pub(super) fn record(&mut self, rows: MemBatch<'_>, lsn: u64) {
        if lsn == 0 || rows.is_empty() {
            return;
        }
        debug_assert!(
            self.keys.back().is_none_or(|&(_, last)| last <= lsn),
            "commits are logged in LSN order"
        );
        if rows.len() > self.cap {
            self.keys.clear();
            self.horizon = lsn;
            return;
        }
        self.keys
            .extend((0..rows.len()).map(|row| (probe_key(rows.get_pk_bytes(row)), lsn)));
        while self.keys.len() > self.cap {
            let (_, dropped) = self.keys.pop_front().expect("past the capacity");
            self.horizon = dropped;
        }
    }

    /// Whether a commit after the read one of `writes` was built from refuses
    /// it: one wrote a key of its rows — or, after a whole-table read, any row
    /// at all. Where the log cannot tell, the read being below its horizon, any
    /// commit after it refuses. One walk of the log back to the oldest read
    /// checks every write.
    pub(super) fn refuses<'a>(&self, writes: impl IntoIterator<Item = (ReadBasis, MemBatch<'a>)>) -> bool {
        let newest = self.keys.back().map_or(self.horizon, |&(_, lsn)| lsn);
        // Each key's oldest read among the writes carrying it.
        let mut read_of: FxHashMap<u64, u64> = FxHashMap::default();
        let mut oldest = u64::MAX;
        for (read, rows) in writes {
            if newest <= read.lsn {
                continue;
            }
            if read.whole_table || read.lsn < self.horizon {
                return true;
            }
            oldest = oldest.min(read.lsn);
            for row in 0..rows.len() {
                let at = read_of.entry(probe_key(rows.get_pk_bytes(row))).or_insert(read.lsn);
                *at = (*at).min(read.lsn);
            }
        }
        (self.keys.iter().rev())
            .take_while(|&&(_, lsn)| lsn > oldest)
            .any(|&(key, lsn)| read_of.get(&key).is_some_and(|&read| lsn > read))
    }
}

#[cfg(test)]
#[path = "tests/occ.rs"]
mod tests;

#[cfg(test)]
#[path = "benches/occ.rs"]
mod bench;
