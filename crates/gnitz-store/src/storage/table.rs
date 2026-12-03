//! Unified Table: three [`RunSet`]s in RAM over a `ShardIndex`.
//!
//! Ingest lands in the `memtable` run set and folds into the `ram_tier` once it
//! passes its byte budget; the RAM tier spills to a shard past its own ceiling,
//! and a barrier folds it into one durable shard.
//!
//! A store's runs are its history in order, so a read may stop short of the
//! newest: a pending ingest lands in the `pending` run set, above the store's
//! [`Cut`], and [`Table::seal`] moves the cut past it. A barrier that comes
//! first writes the pending rows to L0 shards above the cut, which a reader at
//! the cut leaves out.
//!
//! Oldest to newest, the runs are: the shard levels, the RAM tier, the
//! memtable, then above the cut the pending shards and the `pending` set. Each
//! run is the consolidated sum of a contiguous stretch of ingests, and every
//! heap run is newer than every shard below the cut: a barrier empties every
//! heap tier into shards, a spill moves the oldest, and an ingest below the cut
//! lands only while nothing is pending.
//!
//! Every reader lists the runs newest first: the heap tiers, then the shards
//! with the pending ones first. That puts the pending shards after the
//! memtable and the RAM tier, which is their age order only because a barrier
//! that writes a pending shard empties both, and nothing lands below the cut
//! while a shard is pending. Readers rely on that order: a group probe over a
//! cursor, and [`Table::unique_live_row_at`], let the newest run holding a key
//! decide it.
//!
//! A row and its retraction stay stored until a fold merges their runs. An open
//! starts at the store's [`LiveFloor`] rather than walking the cancelled pairs
//! under it.

use std::cell::Cell;
use std::rc::Rc;
use std::time::Instant;

use super::Cut;
use super::manifest::{FlushWork, RecoverySource, StoreDir};
use super::run_set::RunSet;
use super::shard_index::ShardIndex;
use gnitz_trace::runs::StorageError;
use gnitz_trace::runs::{PkSetGather, ReadCursor, empty_cursor, from_runs, from_runs_at, from_runs_in_band};
use gnitz_trace::runs::{Run, StoredRow};
use gnitz_wire::{KeyRange, PkBuf, PkKeys};
use gnitz_zset::repr::Batch;
use gnitz_zset::schema::SchemaDescriptor;
use gnitz_zset::schema::{group_band, probe_key, range_band, span_band};

/// Ingest runs fold into the RAM tier once they pass this.
pub(super) const MEMTABLE_BYTES: usize = 192 << 10;

thread_local! {
    static UPKEEP_NS: Cell<u64> = const { Cell::new(0) };
}

/// The nanoseconds this thread's stores have spent on the upkeep their ingests
/// pay for: folding a full memtable into the RAM tier, spilling the tier, and
/// the disk tier's compaction.
pub fn upkeep_ns() -> u64 {
    UPKEEP_NS.get()
}

/// The RAM-tier ceiling a registry's stores open with unless its `StoreConfig`
/// overrides it: it bounds that one tier, not the table's heap. The ceiling trades
/// spill writes against RSS; shrinking it is how a test reaches the disk regime on
/// small data.
pub(crate) const DEFAULT_RAM_TIER_BYTES: usize = 32 << 20;

// ---------------------------------------------------------------------------
// Table
// ---------------------------------------------------------------------------

/// A key under which no row nets nonzero at either [`Cut`]. Every ingest lowers
/// it, and the first open after the rows move judges whether it repays a seek.
/// No row above the cut sits under it, so the two cuts agree on every key below.
#[derive(Clone, Copy, Default)]
struct LiveFloor {
    /// `None` where unknown, or where it skips too few rows to repay a seek.
    at: Option<PkBuf>,
    /// Cleared by every ingest and fold: a fold leaves the floor valid, but can
    /// cancel the rows it skips.
    judged: bool,
}

pub(crate) struct Table {
    /// Runs ingested above the cut, folded among themselves only: [`Self::seal`]
    /// moves them into `memtable` as one run.
    pending: RunSet,
    /// Ingest runs, folded into `ram_tier` once they pass [`MEMTABLE_BYTES`].
    /// [Cancelling](RunSet::cancelling): a reduce output's tick retracts the
    /// rows the tick before it wrote, and merged at once the pair leaves no
    /// cancelled row for a seek of that group to step over.
    memtable: RunSet,
    /// Folded memtable runs, spilled to a shard past the RAM-tier ceiling.
    ram_tier: RunSet,
    /// The disk tier, and the one owner of this store's schema, directory and
    /// manifest.
    shard_index: ShardIndex,

    /// Set by [`Self::hold_in_ram`]: the RAM tier grows past its budget and never
    /// persists.
    held_in_ram: bool,

    /// Last `full_scan` result, held until the row set moves.
    cached_full_scan: Cell<Option<Rc<Batch>>>,

    live_floor: Cell<LiveFloor>,
}

/// Durably publish every table in `tables`, each manifest carrying
/// `checkpoint_mark`.
pub(crate) fn flush_barrier<'a>(
    tables: impl IntoIterator<Item = &'a mut Table>,
    checkpoint_mark: u64,
) -> Result<(), StorageError> {
    let mut work = Vec::new();
    for t in tables {
        work.extend(t.flush_prepare(checkpoint_mark)?);
    }
    StoreDir::publish(work)
}

/// What stores hold, as their tiers count it: one store's, or several summed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StoreSize {
    /// Rows across every tier, cross-run duplicates and ghosts included: an
    /// upper bound on the rows a walk emits.
    pub entries: u64,
    /// The bytes the RAM tiers charge against their budgets.
    pub ram_bytes: u64,
    /// The file bytes of every registered shard.
    pub shard_bytes: u64,
}

impl std::ops::Add for StoreSize {
    type Output = Self;

    fn add(self, other: Self) -> Self {
        StoreSize {
            entries: self.entries + other.entries,
            ram_bytes: self.ram_bytes + other.ram_bytes,
            shard_bytes: self.shard_bytes + other.shard_bytes,
        }
    }
}

impl std::iter::Sum for StoreSize {
    fn sum<I: Iterator<Item = Self>>(sizes: I) -> Self {
        sizes.fold(Self::default(), std::ops::Add::add)
    }
}

impl Table {
    /// Open a table at `dir`. `recovery_source` decides what this does with
    /// whatever is already on disk; `capacity`, which bounds the registered
    /// on-disk shard bytes, binds for the store's whole life, and the RAM-tier
    /// ceiling until [`Self::hold_in_ram`].
    pub(crate) fn new(
        dir: &str,
        schema: SchemaDescriptor,
        recovery_source: RecoverySource,
        ram_tier_bytes: usize,
        capacity: Option<u64>,
        compress: bool,
    ) -> Result<Self, StorageError> {
        let shard_index = ShardIndex::open(dir, schema, recovery_source, capacity, compress)?;
        Ok(Table {
            // Never full: the budget only caps its PK filter.
            pending: RunSet::new(MEMTABLE_BYTES),
            memtable: RunSet::cancelling(MEMTABLE_BYTES),
            ram_tier: RunSet::cancelling(ram_tier_bytes),
            shard_index,
            held_in_ram: false,
            cached_full_scan: Cell::new(None),
            live_floor: Default::default(),
        })
    }

    /// The schema this store's rows are read in.
    pub(crate) fn schema(&self) -> &SchemaDescriptor {
        &self.shard_index.schema
    }

    /// Whether a read of this store can meet a skeleton row it has to hydrate.
    /// See [`ShardIndex::has_skeleton_shard`].
    pub(crate) fn has_skeleton_rows(&self) -> bool {
        self.shard_index.has_skeleton_shard()
    }

    /// The checkpoint mark of the manifest this open loaded; `None` without one.
    pub(crate) fn loaded_mark(&self) -> Option<u64> {
        self.shard_index.dir.loaded_mark()
    }

    /// See [`ShardIndex::append_terminal_run`].
    pub(crate) fn append_terminal_run(&mut self, run: &Batch) -> Result<(), StorageError> {
        debug_assert!(
            self.ram_tiers(Cut::Sealed).all(|set| set.len() == 0) && !self.has_pending(),
            "a terminal shard lands under no heap run"
        );
        self.admit(run);
        self.shard_index.append_terminal_run(run)
    }

    /// Verify every shard's body.
    pub(crate) fn verify_shards(&self) -> Result<(), StorageError> {
        self.shard_index.verify_shards()
    }

    /// Publish `schema` across this store (any column ALTER). All-or-nothing:
    /// only the shard index's swap can fail, and it runs first.
    pub(crate) fn swap_schema(&mut self, schema: SchemaDescriptor) -> Result<(), StorageError> {
        self.shard_index.swap_schema(schema)?;
        self.pending.widen_runs(&schema);
        self.memtable.widen_runs(&schema);
        self.ram_tier.widen_runs(&schema);
        self.cached_full_scan.set(None);
        Ok(())
    }

    /// Never spill again: a process that holds this store as a read replica of
    /// another process's directory must not write into it.
    pub(crate) fn hold_in_ram(&mut self) {
        self.held_in_ram = true;
    }

    // ------------------------------------------------------------------
    // Ingest
    // ------------------------------------------------------------------

    /// Ingest an already-constructed Batch into the memtable.
    ///
    /// `#[inline]`: it takes a `Batch` by value, and every stateful operator
    /// calls it once per epoch.
    #[inline]
    pub(crate) fn ingest(&mut self, batch: Batch) -> Result<(), StorageError> {
        self.ingest_run(Rc::new(batch.into_consolidated().trimmed()))
    }

    /// [`Self::ingest`] of a consolidated run its caller keeps a handle to.
    pub(crate) fn ingest_run(&mut self, run: Rc<Batch>) -> Result<(), StorageError> {
        if run.is_empty() {
            return Ok(());
        }
        debug_assert!(
            !self.has_pending(),
            "an ingest below the cut lands only while nothing is pending"
        );
        self.admit(&run);
        let ingested = run.total_bytes();
        self.memtable.push_run(run, &self.shard_index.schema);
        self.upkeep(ingested)
    }

    /// Drop every row this store holds, in RAM and on disk. The next barrier
    /// publishes the empty store.
    pub(crate) fn clear(&mut self) {
        self.cached_full_scan.set(None);
        self.live_floor = Default::default();
        self.pending.clear();
        self.memtable.clear();
        self.ram_tier.clear();
        self.shard_index.clear();
    }

    /// [`Self::ingest`] above the cut: every reader sees the rows
    /// but one at [`Cut::Sealed`], until [`Self::seal`].
    pub(crate) fn ingest_pending(&mut self, batch: Batch) {
        let batch = batch.into_consolidated();
        if batch.is_empty() {
            return;
        }
        self.admit(&batch);
        self.pending
            .push_run(Rc::new(batch.trimmed()), &self.shard_index.schema);
    }

    /// Whether any row sits above the cut.
    pub(crate) fn has_pending(&self) -> bool {
        self.pending.len() > 0 || self.shard_index.has_pending()
    }

    /// Move the cut past every pending row and answer them, consolidated: the
    /// store's delta since the last seal. `None` when there is none. The row set
    /// a [`Cut::Now`] reader sees does not move.
    pub(crate) fn seal(&mut self) -> Result<Option<Batch>, StorageError> {
        if !self.has_pending() {
            return Ok(None);
        }
        let schema = self.shard_index.schema;
        let run = self.pending.drain_into(&mut self.memtable, &schema);
        let shards = self.shard_index.seal_pending();
        let delta = match shards.is_empty() {
            true => run,
            // A barrier since the last seal left part of the delta in shards.
            false => {
                let runs = run.into_iter().map(Run::Mem).chain(shards.into_iter().map(Run::Shard));
                Some(from_runs(runs, schema).materialize())
            }
        };
        // The cut now reads every ingest.
        self.live_floor.get_mut().judged = false;
        self.upkeep(delta.as_ref().map_or(0, |delta| delta.total_bytes()))?;
        // Copied only while a heap tier still holds the run.
        Ok(delta.map(Rc::unwrap_or_clone).filter(|delta| !delta.is_empty()))
    }

    /// Fold a full memtable into the RAM tier, then pay the disk tier's
    /// [upkeep](ShardIndex::upkeep) for `ingested` bytes, timed into
    /// [`upkeep_ns`]. Most calls owe nothing and read no clock.
    fn upkeep(&mut self, ingested: usize) -> Result<(), StorageError> {
        let fold = self.memtable.is_full();
        // A read replica of another process's directory must not write into
        // it. A fold may leave the disk tier owing, so a fold always pays.
        let pays = !self.held_in_ram && (fold || self.shard_index.owed());
        if !fold && !pays {
            return Ok(());
        }
        let start = Instant::now();
        let mut paid = if fold { self.fold_to_ram() } else { Ok(()) };
        if pays && paid.is_ok() {
            paid = self.shard_index.upkeep(ingested);
        }
        UPKEEP_NS.set(UPKEEP_NS.get() + start.elapsed().as_nanos() as u64);
        paid
    }

    /// Fold the memtable into the RAM tier, spilling the tier to an unsynced L0
    /// shard unless its net state leaves it room. `cached_full_scan` survives
    /// it: the row set does not move.
    pub(crate) fn fold_to_ram(&mut self) -> Result<(), StorageError> {
        let schema = self.shard_index.schema;
        self.live_floor.get_mut().judged = false;
        self.memtable.drain_into(&mut self.ram_tier, &schema);
        if self.held_in_ram || !self.ram_tier.is_full() {
            return Ok(());
        }
        // The fold's cancellation can bring the tier back under its ceiling. A
        // tier it leaves crowded is over the ceiling again within the little
        // room it has left, and every such crossing folds the whole tier.
        self.ram_tier.fold(&schema);
        if !self.ram_tier.is_crowded() {
            return Ok(());
        }
        self.ram_tier.spill(&schema, |run| self.shard_index.append_l0_run(run))
    }

    /// Fold memtable and RAM tier into one L0 shard, and the pending rows into
    /// one above the cut, which no compaction folds below it; then
    /// [stage](ShardIndex::stage) the manifest naming them.
    fn flush_prepare(&mut self, checkpoint_mark: u64) -> Result<Option<FlushWork<'_>>, StorageError> {
        debug_assert!(!self.held_in_ram, "a barrier over a store held in RAM only");
        self.fold_to_ram()?;
        let schema = self.shard_index.schema;
        self.ram_tier
            .spill(&schema, |run| self.shard_index.append_l0_run(run))?;
        self.pending
            .spill(&schema, |run| self.shard_index.append_pending_run(run))?;
        self.shard_index.stage(checkpoint_mark)
    }

    /// Fold the memtable into the RAM tier, then every fold the disk tier owes,
    /// in one call: for a caller with no ingest to pay for them out of.
    pub(crate) fn settle(&mut self) -> Result<(), StorageError> {
        self.fold_to_ram()?;
        // A read replica of another process's directory must not write into it.
        if self.held_in_ram {
            return Ok(());
        }
        self.shard_index.maintain(u64::MAX).map(drop)
    }

    /// The bytes this store's next published manifest carries for its owner.
    pub(crate) fn set_caller_record(&mut self, record: Vec<u8>) {
        self.shard_index.dir.set_caller_record(record);
    }

    // ------------------------------------------------------------------
    // Cursor
    // ------------------------------------------------------------------

    /// The heap-resident tiers `cut` reads, newest first.
    fn ram_tiers(&self, cut: Cut) -> impl Iterator<Item = &RunSet> {
        [&self.pending, &self.memtable, &self.ram_tier]
            .into_iter()
            .skip(usize::from(cut == Cut::Sealed))
    }

    /// The runs `cut` reads whose PK extent meets the inclusive `bound`, in the
    /// newest-first order the module doc states; `None` takes them all.
    fn sources(&self, bound: Option<(&[u8], &[u8])>, cut: Cut) -> impl Iterator<Item = Run> {
        self.ram_tiers(cut)
            .flat_map(move |set| set.runs_overlapping(bound))
            .cloned()
            .map(Run::Mem)
            .chain(self.shard_index.shard_arcs(bound, cut).map(Run::Shard))
    }

    /// Every run the store holds.
    pub(crate) fn runs(&self) -> impl Iterator<Item = Run> {
        self.sources(None, Cut::Now)
    }

    /// Open a read-only cursor over the rows `cut` reads: every run, unpruned,
    /// positioned at the [`LiveFloor`], which it judges when that is due.
    pub(crate) fn open_cursor(&self, cut: Cut) -> ReadCursor {
        let schema = self.shard_index.schema;
        let LiveFloor { at, judged } = self.live_floor.get();
        let runs = self.sources(None, cut);
        let cursor = match at {
            Some(at) => from_runs_at(runs, schema, at.pk_bytes()),
            None => from_runs(runs, schema),
        };
        if !judged {
            let first_live = (cursor.passed_more_than_a_seek()).then(|| {
                cursor
                    .current_pk()
                    .map_or_else(|| PkBuf::max(schema.pk_stride()), PkBuf::from_bytes)
            });
            // Kept at or under every row above the cut, so it holds at both cuts.
            let pending_least = (self.pending.runs_overlapping(None).map(|run| run.get_pk_bytes(0)))
                .chain(self.shard_index.pending_least())
                .min();
            let at = match (first_live, pending_least) {
                (Some(f), Some(p)) if p < f.pk_bytes() => Some(PkBuf::from_bytes(p)),
                (f, _) => f,
            };
            self.live_floor.set(LiveFloor { at, judged: true });
        }
        cursor
    }

    /// `rows`, a non-empty run, enter the store.
    fn admit(&mut self, rows: &Batch) {
        debug_assert!(
            !rows.is_empty() && rows.is_consolidated(),
            "a run's least key is its first"
        );
        self.cached_full_scan.set(None);
        let least = rows.get_pk_bytes(0);
        let floor = self.live_floor.get_mut();
        floor.judged = false;
        match &mut floor.at {
            Some(at) if least < at.pk_bytes() => *at = PkBuf::from_bytes(least),
            _ => {}
        }
    }

    /// A cursor for probing at the keys in `[first, last]` — whole PKs, or the
    /// same leading bytes of one — positioned on the band they span, over the
    /// rows `cut` reads.
    pub(crate) fn cursor_between(&self, first: &[u8], last: &[u8], cut: Cut) -> ReadCursor {
        debug_assert!(first <= last, "a band runs from its first key to its last");
        self.cursor(group_band(first, last, self.schema().pk_stride()), cut)
    }

    /// A cursor positioned on the key band `r` walks, over the rows `cut` reads:
    /// the hull of its intervals.
    pub(crate) fn range_cursor(&self, r: &KeyRange, cut: Cut) -> ReadCursor {
        self.cursor(range_band(&self.shard_index.schema, r), cut)
    }

    /// A cursor positioned on the key band of `r`'s interval `span`, over the
    /// rows `cut` reads.
    pub(crate) fn span_cursor(&self, r: &KeyRange, span: (u128, u128), cut: Cut) -> ReadCursor {
        self.cursor(span_band(&self.shard_index.schema, r, span), cut)
    }

    /// Every live row of `keys` — whole PKs, or the same leading columns of
    /// one — over the runs `cut` reads that the span they cover can reach.
    pub(crate) fn gather(&self, keys: PkKeys, cut: Cut) -> PkSetGather {
        let band = keys
            .bounds()
            .and_then(|(first, last)| group_band(first, last, self.schema().pk_stride()));
        PkSetGather::over(self.cursor(band, cut), keys)
    }

    /// A cursor positioned on the OPK key band `[start, end)` of the rows `cut`
    /// reads (`None` for `end`: the top of the key space), over the runs that can
    /// hold a key of it; `None` for the band is the empty one. The band is
    /// clamped to the [`LiveFloor`], and the whole key space is
    /// [`Self::open_cursor`]'s.
    fn cursor(&self, band: Option<(PkBuf, Option<PkBuf>)>, cut: Cut) -> ReadCursor {
        let schema = self.shard_index.schema;
        let Some((mut start, end)) = band else {
            return empty_cursor(schema);
        };
        if end.is_none() && start.pk_bytes().iter().all(|&b| b == 0) {
            return self.open_cursor(cut);
        }
        match self.live_floor.get().at {
            Some(at) if at > start => {
                if end.is_some_and(|end| end <= at) {
                    return empty_cursor(schema);
                }
                start = at;
            }
            _ => {}
        }
        let stride = schema.pk_stride();
        let hi = end.unwrap_or_else(|| PkBuf::max(stride));
        debug_assert!(
            start.pk_bytes().len() == stride && hi.pk_bytes().len() == stride,
            "Table::cursor: a bound is not pk_stride wide",
        );
        let runs = self.sources(Some((start.pk_bytes(), hi.pk_bytes())), cut);
        from_runs_in_band(runs, schema, start.pk_bytes(), end.as_ref().map(PkBuf::pk_bytes))
    }

    /// The net rows of the key band `[start, end)` at [`Cut::Now`].
    pub(crate) fn band_rows(&self, start: PkBuf, end: PkBuf) -> Rc<Batch> {
        self.cursor(Some((start, Some(end))), Cut::Now).materialize()
    }

    /// The consolidated batch of all live rows, cached until the row set moves.
    pub(crate) fn full_scan(&self) -> Rc<Batch> {
        let rc = self
            .cached_full_scan
            .take()
            .unwrap_or_else(|| self.open_cursor(Cut::Now).materialize());
        self.cached_full_scan.set(Some(Rc::clone(&rc)));
        rc
    }

    /// Raw rows across every tier, cross-run duplicates and ghosts included.
    pub(crate) fn estimated_rows(&self) -> usize {
        self.ram_tiers(Cut::Now).map(|s| s.row_count()).sum::<usize>() + self.shard_index.total_rows()
    }

    /// What this store holds now.
    pub(crate) fn size(&self) -> StoreSize {
        StoreSize {
            entries: self.estimated_rows() as u64,
            ram_bytes: self.ram_tiers(Cut::Now).map(RunSet::bytes).sum::<usize>() as u64,
            shard_bytes: self.shard_index.resident_bytes(),
        }
    }

    /// `(L0 shard count, L1 and terminal guard counts)`.
    #[cfg(test)]
    pub(crate) fn level_shape(&self) -> (usize, [usize; 2]) {
        self.shard_index.level_shape()
    }

    // ------------------------------------------------------------------
    // PK lookups
    // ------------------------------------------------------------------

    /// The live row at OPK `key`, for a store whose every key nets 0 or 1 — a
    /// base table's under its unique-PK rule, or a system family's.
    ///
    /// By the run order the module doc states, the newest run holding `key`
    /// decides it: what that stretch of ingests left is the key's state now,
    /// and its rows of the key are that state less the one it started from — a
    /// positive row is the live one, and a retraction alone means the stretch
    /// deleted the key.
    #[inline]
    pub(crate) fn unique_live_row_at(&self, key: &[u8]) -> Option<StoredRow> {
        let fp = probe_key(key);
        let heap = self.ram_tiers(Cut::Now).find_map(|set| set.holding(key, fp).next());
        let (run, mut rows) = match heap {
            Some((batch, rows)) => (Run::Mem(Rc::clone(batch)), rows),
            None => {
                let (shard, rows) = self.shard_index.holding(key, fp).next()?;
                (Run::Shard(Rc::clone(shard)), rows)
            }
        };
        let live = (rows.find(|&row| run.get_weight(row) > 0)).map(|row| StoredRow::new(run, row));
        debug_assert!(
            {
                let w = self.net_weight_at(key);
                w == i64::from(live.is_some()) && (0..=1).contains(&w)
            },
            "unique_live_row_at: a key nets 0 or 1, and 1 exactly when it answers a row",
        );
        live
    }

    /// The net weight at OPK `key`, summed over every run of every tier: the
    /// check [`Self::unique_live_row_at`]'s newest-run answer is held to.
    pub(crate) fn net_weight_at(&self, key: &[u8]) -> i64 {
        let fp = probe_key(key);
        let heap = self.ram_tiers(Cut::Now).flat_map(|set| set.holding(key, fp));
        let heap: i64 = heap
            .map(|(batch, rows)| rows.map(|r| batch.get_weight(r)).sum::<i64>())
            .sum();
        heap + self.shard_index.net_weight_at(key, fp)
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
#[path = "tests/table.rs"]
mod tests;

#[cfg(test)]
#[path = "benches/table.rs"]
mod bench;
