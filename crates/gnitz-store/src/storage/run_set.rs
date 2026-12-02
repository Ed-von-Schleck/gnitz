//! `RunSet` — a set of in-heap sorted runs with a PK bloom and a fold trigger.

use std::cell::{Cell, OnceCell};
use std::ops::Range;
use std::rc::Rc;

use super::bloom::BloomFilter;
use super::pk_ranges_overlap;
use gnitz_trace::runs::StorageError;
use gnitz_zset::repr::{Batch, MemBatch, merge_consolidated};
use gnitz_zset::schema::SchemaDescriptor;
use gnitz_zset::schema::probe_key;

/// Runs to accumulate before folding them into one: bounds how many runs a
/// cursor merges and a PK probe walks.
const FOLD_THRESHOLD: usize = 16;

/// A set that is not [cancelling](RunSet::cancelling) folds, at the threshold,
/// from its oldest run holding at most this many times the rows of the runs
/// after it.
const FOLD_RATIO: usize = 2;

/// A [cancelling](RunSet::cancelling) set merges a run into one at most this
/// many times its size.
const CANCEL_MERGE_RATIO: usize = 2;

/// Retractions a [cancelling](RunSet::cancelling) set looks up per push.
const CANCEL_SAMPLE: usize = 16;

/// The share of its budget a set must have free not to be
/// [crowded](RunSet::is_crowded): one part in this many.
const ROOM_SHARE: usize = 16;

/// The fewest keys a set's PK bloom is sized for.
const MIN_BLOOM_KEYS: usize = 256;

/// The fewest rows a run must hold to build a PK filter of its own.
const RUN_FILTER_MIN_ROWS: usize = 64;

/// A run builds its own filter once searches for keys it does not hold reach
/// one per this many of its rows: the build hashes every row, which the
/// misses' share of a filter's savings repays.
const RUN_FILTER_ROWS_PER_MISS: usize = 8;

/// Whether `run`, a non-empty sorted run, can hold a key of the inclusive
/// `[lo, hi]`.
#[inline(always)]
fn meets(run: &Batch, lo: &[u8], hi: &[u8]) -> bool {
    pk_ranges_overlap(run.get_pk_bytes(0), run.get_pk_bytes(run.len() - 1), lo, hi)
}

pub(super) struct RunSet {
    runs: Vec<HeldRun>,
    /// PK bloom over every key pushed since it was built — a superset of the
    /// live runs' keys — built on the first probe.
    bloom: OnceCell<BloomFilter>,
    /// Heap budget: [`is_full`](Self::is_full) reports crossing it, and it caps
    /// the bloom, which is sized to the live rows. What crossing it *means* —
    /// fold into the next tier, or spill to a shard — is `Table`'s policy.
    budget: usize,
    bytes: usize,
    /// See [`Self::cancelling`].
    merges_cancelling: bool,
}

impl RunSet {
    pub(super) fn new(budget: usize) -> Self {
        RunSet {
            runs: Vec::with_capacity(FOLD_THRESHOLD),
            bloom: OnceCell::new(),
            budget,
            bytes: 0,
            merges_cancelling: false,
        }
    }

    /// A set that merges each pushed run into the one before it while that run
    /// is not much larger and holds most of the pushed run's retractions, and
    /// whose threshold fold takes every run, so a retraction meets the row it
    /// cancels however old.
    pub(super) fn cancelling(budget: usize) -> Self {
        RunSet {
            merges_cancelling: true,
            ..Self::new(budget)
        }
    }

    /// Append a consolidated, [trimmed](Batch::trimmed) run, since the set
    /// charges only its rows' bytes: a [cancelling](Self::cancelling) set first
    /// merges it into the runs before it, and the set folds once it holds
    /// [`FOLD_THRESHOLD`] runs — a cancelling set all of them, any other its
    /// [newest](Self::fold_newest). Empty runs are never stored.
    pub(super) fn push_run(&mut self, run: Rc<Batch>, schema: &SchemaDescriptor) {
        debug_assert!(run.is_consolidated(), "RunSet::push_run requires a consolidated run");
        if run.is_empty() {
            return;
        }
        // An overfull filter is dropped, for the next probe to rebuild, only
        // when the rebuilt one would be larger; otherwise it stays until a merge
        // finds it stale.
        let grow = self.bloom.get().is_some_and(|b| {
            !b.has_room(run.len())
                && b.grows_at(self.bloom_keys(self.row_count() + run.len(), run.schema().row_width()))
        });
        if grow {
            self.bloom.take();
        } else if let Some(bloom) = self.bloom.get_mut() {
            bloom_add_batch(bloom, &run);
        }
        self.bytes += run.total_bytes();
        self.runs.push(HeldRun::new(run));
        while let [.., HeldRun { batch: older, .. }, HeldRun { batch: newer, .. }] = &self.runs[..] {
            if !self.merges_cancelling
                || older.len() > CANCEL_MERGE_RATIO * newer.len()
                || !retractions_cancel(older, newer)
            {
                break;
            }
            self.fold_from(self.runs.len() - 2, schema);
        }
        if self.runs.len() >= FOLD_THRESHOLD {
            match self.merges_cancelling {
                true => self.fold(schema),
                false => self.fold_newest(schema),
            }
        }
    }

    /// Fold the newest runs into one: the newest two, and each run before them
    /// holding at most [`FOLD_RATIO`] times the rows of the runs already taken,
    /// stopping at the first that holds more. A run grown well past the rows
    /// pushed after it is not rewritten for them, so a set that is pushed to
    /// many times before it is drained does not rewrite its rows once per
    /// [`FOLD_THRESHOLD`] pushes. The folded runs are the newest stretch of the
    /// set, so the runs stay in age order.
    fn fold_newest(&mut self, schema: &SchemaDescriptor) {
        let mut start = self.runs.len() - 2;
        let mut taken: usize = self.runs[start..].iter().map(|r| r.batch.len()).sum();
        while start > 0 && self.runs[start - 1].batch.len() <= FOLD_RATIO * taken {
            start -= 1;
            taken += self.runs[start].batch.len();
        }
        self.fold_from(start, schema);
    }

    /// The runs whose PK extent meets the inclusive `bound`, newest first;
    /// `None` takes them all.
    pub(super) fn runs_overlapping(&self, bound: Option<(&[u8], &[u8])>) -> impl Iterator<Item = &Rc<Batch>> {
        self.runs
            .iter()
            .rev()
            .map(|run| &run.batch)
            .filter(move |run| bound.is_none_or(|(lo, hi)| meets(run, lo, hi)))
    }

    fn batches(&self) -> impl Iterator<Item = &Rc<Batch>> {
        self.runs.iter().map(|run| &run.batch)
    }

    /// Each run holding `key`, newest first, with its rows of that key;
    /// `fingerprint` is `key`'s [`probe_key`]. The set's PK bloom is consulted
    /// once, on the call, and a run is probed only once the walk reaches it.
    #[inline]
    pub(super) fn holding<'s, 'k>(&'s self, key: &'k [u8], fingerprint: u64) -> Holding<'s, 'k> {
        let runs: &[HeldRun] = if self.may_contain(fingerprint) { &self.runs } else { &[] };
        Holding { runs, key, fingerprint }
    }

    /// How many runs this set holds — one cursor source each.
    pub(super) fn len(&self) -> usize {
        self.runs.len()
    }

    /// The set has outgrown its heap budget and must be drained by its owner.
    pub(super) fn is_full(&self) -> bool {
        self.bytes > self.budget
    }

    /// The set has less than a [`ROOM_SHARE`]th of its budget free.
    pub(super) fn is_crowded(&self) -> bool {
        self.bytes > self.budget - self.budget / ROOM_SHARE
    }

    /// The bytes the set charges against its budget.
    pub(super) fn bytes(&self) -> usize {
        self.bytes
    }

    pub(super) fn row_count(&self) -> usize {
        self.batches().map(|r| r.len()).sum()
    }

    pub(super) fn clear(&mut self) {
        self.runs.clear();
        self.bytes = 0;
        self.bloom.take();
    }

    /// Widen every run narrower than `schema` to it, filling the appended
    /// trailing columns with NULL (`ALTER TABLE … ADD COLUMN`).
    pub(super) fn widen_runs(&mut self, schema: &SchemaDescriptor) {
        let npc = schema.num_payload_cols();
        let mut bytes = 0;
        for HeldRun { batch: run, .. } in &mut self.runs {
            if run.schema().num_payload_cols() < npc {
                let widened = gnitz_zset::algebra::null_extend(run, schema, false);
                debug_assert!(
                    widened.is_consolidated(),
                    "widen_runs: the widened run must still be consolidated",
                );
                *run = Rc::new(widened.trimmed());
            }
            bytes += run.total_bytes();
        }
        self.bytes = bytes;
        // The widen leaves PK bytes untouched, so the filters stay valid.
    }

    /// Fold every run into one consolidated run, dropping net-zero
    /// (PK, payload) rows.
    pub(super) fn fold(&mut self, schema: &SchemaDescriptor) {
        if self.runs.len() > 1 {
            self.fold_from(0, schema);
        }
    }

    /// Fold the runs from `start` on into one consolidated run, dropping
    /// net-zero (PK, payload) rows.
    fn fold_from(&mut self, start: usize, schema: &SchemaDescriptor) {
        let views: Vec<MemBatch> = self.runs[start..].iter().map(|r| r.batch.as_mem_batch()).collect();
        let merged = merge_consolidated(&views, schema);
        self.replace_from(start, merged);
    }

    /// Replace the runs from `start` on with `merged`, their consolidated sum.
    fn replace_from(&mut self, start: usize, merged: Batch) {
        self.runs.truncate(start);
        if !merged.is_empty() {
            self.runs.push(HeldRun::new(Rc::new(merged.trimmed())));
        }
        self.bytes = self.batches().map(|r| r.total_bytes()).sum();
        // A cancelled row's key stays in the filter as a false positive.
        if self.bloom.get().is_some_and(|b| b.stale(self.row_count())) {
            self.bloom.take();
        }
    }

    /// Fold to a single run and hand it to `write`, emptying the set once that
    /// succeeds. A set holding no row writes nothing.
    pub(super) fn spill(
        &mut self,
        schema: &SchemaDescriptor,
        write: impl FnOnce(&Batch) -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        self.fold(schema);
        if let Some(run) = self.runs.first() {
            write(&run.batch)?;
            self.clear();
        }
        Ok(())
    }

    /// Fold to a single run, move it into `dst` and answer it; this set is left
    /// empty. `None` when the set is empty or fully cancelled.
    pub(super) fn drain_into(&mut self, dst: &mut RunSet, schema: &SchemaDescriptor) -> Option<Rc<Batch>> {
        self.fold(schema);
        let run = self.runs.pop().map(|run| run.batch);
        self.clear();
        if let Some(run) = &run {
            dst.push_run(Rc::clone(run), schema);
        }
        run
    }

    /// Keys to size a bloom for over `live` rows of `row_width` bytes: room for
    /// the set to grow to four times them, capped at the rows the budget holds,
    /// but never under twice them nor under [`MIN_BLOOM_KEYS`].
    fn bloom_keys(&self, live: usize, row_width: usize) -> usize {
        let ceiling = (self.budget / row_width).max(2 * live);
        (4 * live).min(ceiling).max(MIN_BLOOM_KEYS)
    }

    /// Bloom probe for a PK by its [`probe_key`]. The first probe builds the
    /// filter from all live runs.
    #[inline]
    fn may_contain(&self, probe_key: u64) -> bool {
        // Answered without building a filter.
        if self.runs.is_empty() {
            return false;
        }
        match self.bloom.get() {
            Some(bloom) => bloom.may_contain(probe_key),
            None => self.build_bloom().may_contain(probe_key),
        }
    }

    /// The filter over every live run. Out of line: it runs once per filter,
    /// and inlined it keeps the probe from inlining into its caller.
    #[cold]
    #[inline(never)]
    fn build_bloom(&self) -> &BloomFilter {
        self.bloom.get_or_init(|| {
            // Sized with room for later pushes, which add to it.
            let row_width = self.runs[0].batch.schema().row_width();
            let mut bloom = BloomFilter::new(self.bloom_keys(self.row_count(), row_width));
            for run in self.batches() {
                bloom_add_batch(&mut bloom, run);
            }
            bloom
        })
    }
}

/// Whether `older` holds most sampled retractions of `newer`: the first
/// retraction of each of [`CANCEL_SAMPLE`] equal stretches of its rows.
fn retractions_cancel(older: &Batch, newer: &Batch) -> bool {
    // The count vectorises, so an insert-only run costs one cheap pass, where
    // the sampling below would read each of its weights one at a time.
    if newer.retracted_rows().count() == 0 {
        return false;
    }
    let n = newer.len();
    let (mut sampled, mut held) = (0, 0);
    for s in 0..CANCEL_SAMPLE {
        let stretch = s * n / CANCEL_SAMPLE..(s + 1) * n / CANCEL_SAMPLE;
        if let Some(row) = stretch.into_iter().find(|&i| newer.get_weight(i) < 0) {
            sampled += 1;
            held += usize::from(older.holds_element_of(newer, row));
        }
    }
    2 * held >= sampled
}

/// A [trimmed](Batch::trimmed) run, since the set charges only its rows'
/// bytes, and the PK filter of its own it builds once enough searches have
/// missed it: a run that holds most keys it is searched for is never hashed
/// whole.
struct HeldRun {
    batch: Rc<Batch>,
    misses: Cell<usize>,
    filter: OnceCell<BloomFilter>,
}

impl HeldRun {
    fn new(batch: Rc<Batch>) -> Self {
        HeldRun {
            batch,
            misses: Cell::new(0),
            filter: OnceCell::new(),
        }
    }

    /// The run's rows of `key`, whose [`probe_key`] is `fingerprint`, when it
    /// holds any.
    #[inline(always)]
    fn probe(&self, key: &[u8], fingerprint: u64) -> Option<Range<usize>> {
        let run = &*self.batch;
        if !meets(run, key, key) || self.filter.get().is_some_and(|f| !f.may_contain(fingerprint)) {
            return None;
        }
        let rows = run.pk_rows(key);
        if rows.is_empty() && self.filter.get().is_none() && run.len() >= RUN_FILTER_MIN_ROWS {
            self.note_miss();
        }
        (!rows.is_empty()).then_some(rows)
    }

    /// Count a search that missed, and build the filter once the misses repay
    /// it. Out of line: it runs at most once per [`RUN_FILTER_ROWS_PER_MISS`]
    /// of the run's rows, and inlined it keeps the probe from inlining into
    /// its caller.
    #[cold]
    #[inline(never)]
    fn note_miss(&self) {
        let misses = self.misses.get() + 1;
        self.misses.set(misses);
        if misses * RUN_FILTER_ROWS_PER_MISS >= self.batch.len() {
            let mut filter = BloomFilter::new(self.batch.len());
            bloom_add_batch(&mut filter, &self.batch);
            let _ = self.filter.set(filter);
        }
    }
}

/// Insert every row's PK into `bloom`, keyed by [`probe_key`].
fn bloom_add_batch(bloom: &mut BloomFilter, batch: &Batch) {
    for i in 0..batch.len() {
        bloom.add(probe_key(batch.get_pk_bytes(i)));
    }
}

/// [`RunSet::holding`]'s walk: a loop of its own rather than an adaptor
/// chain, which the per-key probes do not inline.
pub(super) struct Holding<'s, 'k> {
    /// The runs not yet walked, oldest first.
    runs: &'s [HeldRun],
    key: &'k [u8],
    fingerprint: u64,
}

impl<'s> Iterator for Holding<'s, '_> {
    type Item = (&'s Rc<Batch>, Range<usize>);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        while let Some((run, rest)) = self.runs.split_last() {
            self.runs = rest;
            if let Some(rows) = run.probe(self.key, self.fingerprint) {
                return Some((&run.batch, rows));
            }
        }
        None
    }
}

#[cfg(test)]
#[path = "tests/run_set.rs"]
mod tests;

#[cfg(test)]
#[path = "benches/run_set.rs"]
mod bench;
