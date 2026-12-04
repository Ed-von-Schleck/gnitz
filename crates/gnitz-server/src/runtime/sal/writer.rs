//! The master's end of the log: laying groups out and publishing them, the
//! hold that serializes writers, the publication scope with its atomic zone,
//! LSNs, and when a checkpoint is due.

use gnitz_foundation::gnitz_debug;
use std::cell::Cell;
use std::os::fd::AsRawFd;
use std::os::unix::fs::FileExt;
use std::sync::atomic::Ordering;

use super::durable::Durable;
use super::format::{
    GroupHead, Header, PAYLOAD_HEAD, PREFIX_BYTES, PRESENT, SAL_FORMAT, SalMessageKind, anchor_word, epoch_word,
    group_header_size, group_total_size, next_epoch, payload_encode, payload_sizes, payload_spans, word_epoch,
    word_offset,
};
use super::group::{Group, Routed};
use super::log::Ring;
use super::log::{ANCHOR_BYTES, MIN_SAL_BYTES, SalLog};
use super::request::{Apply, Read};
use super::retain::{Retention, cork_zones, expired};
use super::tail::CommittedTail;
use crate::catalog::SysFamily;
use crate::runtime::park::{WorkerParks, WorkerSet};
use crate::runtime::reactor::Reactor;
use crate::runtime::sync::{AsyncRwLock, Level, Parked, WriteGuard};
use crate::runtime::w2m::RequestId;
use gnitz_foundation::fault::Stage;
use gnitz_foundation::posix_io::Mmap;
use gnitz_store::relation::PkRule;
use gnitz_wire::{MAX_WORKERS, WireFault, WireStatus};
use gnitz_zset::repr::Batch;

/// `GNITZ_INJECT_SAL_ZONE_PANIC=<ddl|commit>`: crash the master between a zone's
/// groups publishing and its closing member. `commit` aborts a zone a push is
/// a member of, `ddl` one no push is a member of.
static ZONE_PANIC: Stage = Stage::new("GNITZ_INJECT_SAL_ZONE_PANIC", &["ddl", "commit"]);

/// The payload span from which a group's payloads are written with `pwrite`
/// rather than stored through the mapping.
const PAYLOAD_PWRITE_BYTES: usize = 4096;

/// Space only a checkpoint's two rounds — the base round's `Flush`, the
/// ephemeral round's `FlushEph` — may spend, so those always fit.
const CHECKPOINT_RESERVE: usize = 64 << 10;

const _: () = {
    let control_only = PREFIX_BYTES + group_header_size(1) + PAYLOAD_HEAD;
    assert!(
        CHECKPOINT_RESERVE >= 2 * control_only,
        "the checkpoint band must hold two control-only groups: one epoch can spend it on a FlushEph and a Flush"
    );
};

/// The highest byte a group of `kind` may occupy: its end prefix stays free,
/// and so does the checkpoint band unless the group is one of the two that
/// must never be refused.
fn group_limit(kind: SalMessageKind, ring_len: usize) -> usize {
    let band = if matches!(kind, SalMessageKind::Flush | SalMessageKind::FlushEph) {
        0
    } else {
        CHECKPOINT_RESERVE
    };
    ring_len - PREFIX_BYTES - band
}

const _: () = assert!(
    PREFIX_BYTES + CHECKPOINT_RESERVE < MIN_SAL_BYTES / 64,
    "the checkpoint reserve must leave ordinary groups nearly all of the smallest SAL"
);

/// A span of groups the log had no room for: one group, or a unit of a scope
/// ([`SalScope::unit`]).
#[derive(Debug)]
pub(crate) struct SalFull {
    /// The kind of the group refused.
    kind: SalMessageKind,
    /// Where the span would have ended.
    end: u64,
    /// The span's bytes, from where a retry lays it out again: the refused
    /// group's, until [`SalWriter::judge`] measures the span it owns.
    span: u64,
    /// The [`group_limit`] of `kind`: the most a span of it may fill in an
    /// empty log.
    limit: u64,
    /// See [`Self::checkpoint_may_admit`].
    may_admit: bool,
}

impl SalFull {
    /// Whether a checkpoint may make room for the span; see
    /// [`SalWriter::checkpoint_may_admit`].
    pub(crate) fn checkpoint_may_admit(&self) -> bool {
        self.may_admit
    }

    /// Whether the span is past what the log holds for its kind even empty:
    /// no checkpoint or retry in this boot makes room for it.
    fn never_fits(&self) -> bool {
        self.span > self.limit
    }
}

/// A span that may fit once the log is reclaimed is answered `SalFull`, which a
/// client may retry; one that never fits, as a plain refusal naming the limit.
impl From<SalFull> for WireFault {
    fn from(full: SalFull) -> Self {
        if full.never_fits() {
            return format!(
                "a {:?} request needs {} bytes of the server's log, past the {} one request may fill \
                 (GNITZ_SAL_BYTES): no retry fits it, and nothing was written",
                full.kind, full.span, full.limit
            )
            .into();
        }
        WireFault {
            status: WireStatus::SalFull,
            text: format!("SAL full: {:?} group did not fit", full.kind),
        }
    }
}

/// The tag of a [`SalWriter`]'s lock.
enum SalLock {}

pub(crate) struct SalWriter {
    log: SalLog,
    /// The end of the published log. A scope's unpublished groups lie past it
    /// until [`SalScope::commit`].
    write_cursor: Cell<u64>,
    epoch: Cell<u32>,
    /// The log position just past the latest scope that published anything; see
    /// [`Self::watermark`].
    watermark: Cell<u64>,
    checkpoint_threshold: u64,
    /// The published end just behind this epoch's latest `FlushEph`, what its
    /// checkpoint left in the log; 0 while the epoch has none. Set where
    /// [`SalExcl::apply`] writes one, cleared by [`Self::rewind`].
    checkpoint_floor: Cell<u64>,
    /// A span a checkpoint may admit ([`Self::checkpoint_may_admit`]) was
    /// refused since the last rewind, so a checkpoint is warranted whatever the
    /// write cursor says. Cleared by [`Self::rewind`].
    refused_transient: Cell<bool>,
    /// [`Self::checkpoint_due`], parked until [`Self::needs_checkpoint`] holds.
    checkpoint_waiter: Parked,
    /// The encode buffer of a group whose payloads are written with `pwrite`.
    scratch: Cell<Vec<u8>>,
    /// A zone member pushing rows was published in this epoch, which is since
    /// the last base round. Cleared by [`Self::rewind`].
    holds_pushes: Cell<bool>,
    /// Taken by every [`SalExcl`].
    excl: AsyncRwLock<SalLock>,
    /// Every worker's park; its length is the worker count groups are written at.
    parks: WorkerParks,
    /// How far the log is durable; see [`Self::durable_through`].
    durable: Durable,
    /// Where each epoch's groups are kept for followers once a rewind drops
    /// them from the ring; `None` keeps none.
    retention: Option<Retention>,
    /// The replication position of the last zone committed.
    zones: Level,
    /// The origin of the last zone committed with one ([`SalScope::set_origin`])
    /// since this boot or [`Self::forget_origin`], `0` while there is none.
    origin: Cell<u64>,
}

impl SalWriter {
    /// The writer of the boot that recovered `tail`, rewound to its live epoch
    /// once every worker has published the position its drain starts at. A
    /// worker publishes it behind its boot recovery, which flushes the rows it
    /// replayed from the tail to its stores: until then the tail is those rows'
    /// only durable copy, which the rewind gives up. `last_zone` is the log's
    /// last zone, the tail's or, past a checkpoint, the one the stores were
    /// last folded through.
    pub(crate) async fn boot(
        tail: CommittedTail,
        parks: WorkerParks,
        reactor: Reactor,
        retention: Option<Retention>,
        last_zone: u64,
    ) -> Self {
        // Kept before the rewind drops it: the tail's committed groups, which
        // are every one a follower was ever sent of its epoch.
        if let Some(retention) = &retention {
            retention.keep(&tail.log, tail.epoch, tail.end);
        }
        reactor.applied_through(epoch_word(tail.live_epoch, 0)).await;
        let mut writer = Self::rewound(tail.log, parks, tail.live_epoch);
        writer.retention = retention;
        writer.zones.raise(last_zone);
        writer
    }

    /// A writer over `log` rewound to cursor 0 of `epoch`, its watermark below
    /// every zone LSN of `epoch` and above every earlier epoch's.
    fn rewound(log: SalLog, parks: WorkerParks, epoch: u32) -> Self {
        assert!(
            log.ring_len > PREFIX_BYTES + CHECKPOINT_RESERVE,
            "the ring must hold the checkpoint band"
        );
        let checkpoint_threshold =
            gnitz_foundation::env::env_num("GNITZ_CHECKPOINT_BYTES", (log.ring_len as u64 * 3) >> 2);
        let writer = SalWriter {
            log,
            write_cursor: Cell::default(),
            epoch: Cell::default(),
            watermark: Cell::new(epoch_word(epoch, 0)),
            checkpoint_threshold,
            checkpoint_floor: Cell::default(),
            refused_transient: Cell::default(),
            checkpoint_waiter: Parked::default(),
            scratch: Cell::default(),
            holds_pushes: Cell::default(),
            excl: AsyncRwLock::default(),
            parks,
            durable: Durable::default(),
            retention: None,
            zones: Level::default(),
            origin: Cell::default(),
        };
        writer.rewind(epoch);
        writer
    }

    /// Sole write access, once no other task holds it.
    pub(crate) async fn lock(&self) -> SalExcl<'_> {
        SalExcl {
            writer: self,
            reached: WorkerSet::EMPTY,
            _guard: self.excl.write().await,
        }
    }

    /// The worker count every group is written at.
    pub(crate) fn num_workers(&self) -> usize {
        self.parks.len()
    }

    /// Whether a checkpoint may make room for the span refused on `full`, which
    /// starts at `from` and whose `span` is measured from there: `from` lies
    /// past `checkpoint_floor`, and the span is within its kind's [`group_limit`],
    /// so something other than a checkpoint's own groups is ahead of it in the
    /// log. A checkpoint removes that and nothing else; what it leaves ahead in
    /// its place is its own groups, whose size this does not predict, so the
    /// answer is "may". A span refused directly at the floor — offset 0 in an
    /// epoch without an ephemeral round — has nothing ahead of it a checkpoint
    /// would remove.
    fn checkpoint_may_admit(&self, from: u64, full: &SalFull) -> bool {
        from > self.checkpoint_floor.get() && !full.never_fits()
    }

    /// Measure `full`'s span from `from`, answer [`Self::checkpoint_may_admit`]
    /// on it, and call for a checkpoint if so. Judged by whoever owns the span:
    /// what a retry lays out again.
    fn judge(&self, from: u64, full: &mut SalFull) {
        full.span = full.end - from;
        full.may_admit = self.checkpoint_may_admit(from, full);
        if full.may_admit {
            self.refused_transient.set(true);
            self.checkpoint_waiter.wake();
        }
    }

    /// The log bytes `g` occupies, wherever it is laid out.
    fn footprint(&self, g: &Group) -> usize {
        let mut sizes = [0usize; MAX_WORKERS];
        let payloads = g.sizes(self.parks.len(), &mut sizes);
        group_total_size(
            group_header_size(payloads.len()),
            sizes[..payloads.len()].iter().copied(),
        )
    }

    /// Lay one group out at `base`, which is at or past the published end, `fill`
    /// writing the bytes of each payload, named by its directory index, and return the group's
    /// end — the group is complete on the log but for its digest, and
    /// unpublished; [`Self::publish`] does both. Moves no writer position. A
    /// group that does not fit is refused and leaves the log untouched; the
    /// refusal reaches clients verbatim, so `base` goes to the operator log
    /// instead. A zone member checksums its payload bytes.
    fn write_slots(
        &self,
        base: u64,
        head: GroupHead,
        sizes: &[usize],
        mut fill: impl FnMut(usize, &mut [u8]),
    ) -> Result<u64, SalFull> {
        let epoch = self.epoch.get();
        assert!(
            epoch >= 1,
            "SAL group epoch must be >= 1 — epoch 0 is indistinguishable from the empty prefix"
        );
        let width = self.parks.len();
        debug_assert_eq!(sizes.len(), head.payload_count());
        debug_assert_eq!(
            head.targets,
            head.targets.within(width),
            "a group addresses launched workers"
        );

        let hdr_size = group_header_size(sizes.len());
        let total = group_total_size(hdr_size, sizes.iter().copied());
        let cap = group_limit(head.request.kind, self.log.ring_len);
        if total > cap.saturating_sub(base as usize) {
            gnitz_debug!(
                "SAL group refused: cursor={} mmap={} epoch={} need={} cap={}",
                base,
                self.log.ring_len,
                epoch,
                total,
                cap
            );
            return Err(SalFull {
                kind: head.request.kind,
                end: base + total as u64,
                span: total as u64,
                limit: cap as u64,
                may_admit: false,
            });
        }

        let hdr_off = base as usize + PREFIX_BYTES;
        // A payload span from `PAYLOAD_PWRITE_BYTES` up is laid out in `scratch`
        // and written with `pwrite`, not stored through the mapping: no page
        // fault per page, and the page cache sizes its pages to the write.
        // `fill` writes every payload byte, and each payload's padding is
        // written as zeros, so the span is a function of the group alone,
        // whatever an earlier group left in `scratch` or at this offset.
        let span = total - PREFIX_BYTES - hdr_size;
        let mut scratch = (span >= PAYLOAD_PWRITE_BYTES).then(|| {
            let mut buf = self.scratch.take();
            if buf.len() < span {
                buf.resize(span, 0);
            }
            buf
        });
        // SAFETY: `base + total <= ring_len`, so the ring holds the group, and
        // the group lies past the published end.
        let hdr = unsafe { self.log.span_mut(hdr_off, hdr_size) };
        let payload: &mut [u8] = match &mut scratch {
            Some(buf) => &mut buf[..span],
            // SAFETY: as the header's; the payloads lie behind it.
            None => unsafe { self.log.span_mut(hdr_off + hdr_size, span) },
        };
        for (i, (off, sz)) in payload_spans(sizes.iter().copied()).enumerate() {
            Header::set_payload_size(hdr, i, sz);
            fill(i, &mut payload[off..off + sz]);
            payload[off + sz..off + sz.next_multiple_of(8)].fill(0);
        }
        let header = Header {
            head,
            base: base as u32,
            epoch,
            width: width as u8,
            payload_sum: if head.zoned() { gnitz_wire::checksum(payload) } else { 0 },
        };
        header.encode(hdr);
        if let Some(buf) = scratch {
            // Once it returns, the bytes are in the page cache the mapping
            // reads, ahead of the prefix store that publishes them.
            let at = (ANCHOR_BYTES + hdr_off + hdr_size) as u64;
            if let Err(e) = self.log.file.write_all_at(&buf[..span], at) {
                gnitz_fatal_abort!("SAL pwrite ({span} bytes at {at}) failed: {e}");
            }
            self.scratch.set(buf);
        }

        let end = base + total as u64;
        // SAFETY: `end <= cap <= ring_len - PREFIX_BYTES` — `group_limit` keeps
        // the end prefix free — `end` is the next group's base, and the word
        // there is past the published end, so no reader has reached it.
        unsafe { self.log.set_prefix_word(end, 0) };
        Ok(end)
    }

    /// Seal the header of the group laid out at `base` and store its prefix: the
    /// group is readable from here on.
    ///
    /// Apart from [`Self::publish_range`]: a lone group's writer knows its end,
    /// and reading that end back from the header costs every group written
    /// outside a zone.
    #[inline]
    fn publish(&self, base: u64) {
        // SAFETY: laid out by this writer and, its prefix word still zero,
        // reached by no reader.
        Header::seal(unsafe { self.log.header_mut(base) });
        let word = epoch_word(self.epoch.get(), PRESENT);
        // SAFETY: the base of a group this writer laid out, whose readers wait
        // at or before it for this store.
        unsafe { self.log.set_prefix_word(base, word) };
    }

    /// Publish every group laid out in `[from, end)` in layout order.
    fn publish_range(&self, from: u64, end: u64) {
        let mut base = from;
        while base < end {
            // SAFETY: as `publish`.
            let hdr = unsafe { self.log.header_mut(base) };
            let next = base + group_total_size(hdr.len(), payload_sizes(hdr)) as u64;
            self.publish(base);
            base = next;
        }
    }

    /// Whether a checkpoint is warranted: the bytes published behind this
    /// epoch's checkpoint have crossed the configured threshold, or a span a
    /// checkpoint may admit ([`Self::checkpoint_may_admit`]) has been refused
    /// since the last rewind, on a log that may still sit below the threshold.
    pub(crate) fn needs_checkpoint(&self) -> bool {
        self.write_cursor.get() - self.checkpoint_floor.get() >= self.checkpoint_threshold
            || self.refused_transient.get()
    }

    /// Resolves once [`Self::needs_checkpoint`] holds.
    pub(crate) async fn checkpoint_due(&self) {
        self.checkpoint_waiter.until(|| self.needs_checkpoint()).await
    }

    /// Move the published end to `end`, and wake [`Self::checkpoint_due`] if
    /// a checkpoint is now warranted.
    #[inline]
    fn advance(&self, end: u64) {
        self.write_cursor.set(end);
        if self.needs_checkpoint() {
            self.checkpoint_waiter.wake();
        }
    }

    /// Rewind to cursor 0 of `epoch`, which is anchored durably before any of
    /// its groups can exist: a base round's reclaim, and a boot's.
    fn rewind(&self, epoch: u32) {
        debug_assert!(epoch >= 1, "the first live SAL epoch is 1");
        self.write_cursor.set(0);
        self.checkpoint_floor.set(0);
        self.epoch.set(epoch);
        self.refused_transient.set(false);
        self.holds_pushes.set(false);
        // The anchor is synced before any group of `epoch` exists, so no epoch
        // is ever written twice. The ring's first prefix is zeroed only after
        // that sync: a power loss that keeps the old anchor keeps the old tail.
        // The format word shares the anchor's page and sync.
        self.log.format_atomic().store(SAL_FORMAT, Ordering::Relaxed);
        self.log.anchor_atomic().store(anchor_word(epoch), Ordering::Relaxed);
        if let Err(e) = self.log.file.sync_data() {
            gnitz_fatal_abort!("SAL fdatasync (rewind to epoch {epoch}) failed: {e}");
        }
        self.durable.mark(self.watermark());
        // Every page of the ring is clean once synced: drop the cached ones no
        // process maps, so the new epoch's small groups do not land in the large
        // pages earlier `pwrite`s left behind, each of which a store dirties
        // and a sync writes whole.
        // SAFETY: an advisory call on an open descriptor.
        unsafe {
            libc::posix_fadvise(
                self.log.file.as_raw_fd(),
                ANCHOR_BYTES as libc::off_t,
                self.log.ring_len as libc::off_t,
                libc::POSIX_FADV_DONTNEED,
            )
        };
        // SAFETY: offset 0 is the ring's first group base, and no reader is past
        // it: one that stepped over the `Flush` waits there for `epoch`.
        unsafe { self.log.set_prefix_word(0, 0) };
    }

    /// Whether a zone member pushing rows was published since the last base
    /// round: the next one moves a base store.
    pub(crate) fn holds_pushes(&self) -> bool {
        self.holds_pushes.get()
    }

    /// The log position just past the last scope that published anything, as an
    /// LSN: every zone closed so far has an LSN at or below it, every later one
    /// an LSN above it. Moves only when a scope publishes something.
    pub(crate) fn watermark(&self) -> u64 {
        self.watermark.get()
    }

    /// The replication position of the published end: the offset in this
    /// epoch the next group is laid out at.
    pub(crate) fn position(&self) -> u64 {
        epoch_word(self.epoch.get(), self.write_cursor.get())
    }

    /// The origin of the last zone committed with one since this boot or
    /// [`Self::forget_origin`]; `0` while there is none.
    pub(crate) fn last_origin(&self) -> u64 {
        self.origin.get()
    }

    /// Forget the last origin: the zones committed from here on carry origins
    /// of another history than those before.
    pub(crate) fn forget_origin(&self) {
        self.origin.set(0);
    }

    /// The replication position of the last zone committed.
    pub(crate) fn zones(&self) -> &Level {
        &self.zones
    }

    /// Where closed epochs are kept for followers.
    pub(crate) fn retention(&self) -> Option<&Retention> {
        self.retention.as_ref()
    }

    /// Each ring a walk from replication position `position` reads, in log
    /// order: every kept epoch from `position`'s on, each through its last
    /// committed zone, then the live one through its durable end. `visit` is
    /// called with the epoch, its ring, the offset the walk starts at in it —
    /// `position`'s in its own epoch, `0` in every later one — and the highest
    /// zone LSN it may read; it answers whether to go on. Expired for a
    /// position this server does not hold.
    fn each_ring(
        &self,
        position: u64,
        mut visit: impl FnMut(u32, Ring<'_>, u64, u64) -> Result<bool, WireFault>,
    ) -> Result<(), WireFault> {
        let retention = (self.retention.as_ref()).ok_or("this server keeps no log for followers")?;
        let live = self.epoch.get();
        let mut from = word_offset(position);
        let kept = match word_epoch(position) {
            e if e == live && from > self.write_cursor.get() => {
                return Err(expired(format!(
                    "replication position {position:#x} is past the log's end"
                )));
            }
            e if e == live => Vec::new(),
            e => retention.mapped_from(e)?,
        };
        for (epoch, map) in &kept {
            let ring = Ring::of(map.as_ref().as_ref().map_or(&[], Mmap::as_slice));
            if !visit(*epoch, ring, from, u64::MAX)? {
                return Ok(());
            }
            from = 0;
        }
        visit(live, self.log.ring(), from, self.durable.level().get()).map(drop)
    }

    /// Cork the frames of the committed zones after replication position
    /// `position`, through every kept epoch into this one, while each is
    /// durable and `out` has grown by less than `budget` bytes — one zone at
    /// least, if one is there — and answer the position reached and the zones
    /// corked. Nothing awaits here, so no rewind moves the ring under the walk.
    pub(crate) fn cork_after(
        &self,
        position: u64,
        budget: usize,
        out: &mut Vec<u8>,
    ) -> Result<(u64, usize), WireFault> {
        let start = out.len();
        let (mut reached, mut zones) = (position, 0);
        self.each_ring(position, |epoch, ring, from, limit| {
            reached = epoch_word(epoch, from);
            let left = budget.saturating_sub(out.len() - start);
            if left == 0 && zones > 0 {
                return Ok(false);
            }
            let walked = cork_zones(ring, epoch, from, limit, left, out)?;
            zones += walked.zones;
            reached = epoch_word(epoch, walked.at);
            Ok(walked.exhausted)
        })?;
        Ok((reached, zones))
    }

    /// Whether a walk from replication position `position` can read on: this
    /// server keeps its epoch, and it is not past the log's end.
    pub(crate) fn holds(&self, position: u64) -> bool {
        self.retention
            .as_ref()
            .is_some_and(|retention| match word_epoch(position) {
                e if e == self.epoch.get() => word_offset(position) <= self.write_cursor.get(),
                e => retention.keeps(e),
            })
    }

    /// The replication position at which this log holds what a log replicating
    /// the same history through `origin` of it holds: the end of the last zone
    /// past `base` whose origin is at most `origin`, or `base` where none is.
    /// `base` is a position of this log whose state is where its origins start
    /// ([`SalScope::set_origin`]); the walk stops at the first zone past it
    /// whose origin is past `origin`, that carries none, or that ends past
    /// `end`. Where this server no longer keeps `base`'s epoch, the walk starts
    /// at the epoch after it, and answers only from a zone it finds: no state
    /// between is one it knows the position of. Expired where it finds none.
    pub(crate) fn locate(&self, base: u64, origin: u64, end: u64) -> Result<u64, WireFault> {
        let anchored = self.holds(base);
        let from = match anchored {
            true => base,
            false => {
                let retention = (self.retention.as_ref()).ok_or("this server keeps no log for followers")?;
                let first = retention.first_epoch().unwrap_or(self.epoch.get());
                epoch_word(first.max(word_epoch(base) + 1), 0)
            }
        };
        let mut at = anchored.then_some(base);
        self.each_ring(from, |epoch, ring, from, _| {
            for msg in ring.walk(from, epoch).filter(|m| m.head.zone_end()) {
                let zone = msg.head.origin();
                if zone == 0 || zone > origin || epoch_word(epoch, msg.end) > end {
                    return Ok(false);
                }
                at = Some(epoch_word(epoch, msg.end));
            }
            Ok(true)
        })?;
        at.ok_or_else(|| expired(format!("this server no longer keeps where position {origin:#x} stands")))
    }

    /// Start making every group published at or below `lsn` durable, without
    /// waiting for it. Needs [`Self::run_syncs`] running.
    pub(crate) fn want_durable(&self, lsn: u64) {
        debug_assert!(lsn <= self.watermark(), "LSN {lsn} is not published");
        self.durable.want(lsn);
    }

    /// Resolves once every group published at or below `lsn` is durable: at
    /// once for `0`, which no zone carries. Needs [`Self::run_syncs`] running.
    pub(crate) async fn durable_through(&self, lsn: u64) {
        debug_assert!(lsn <= self.watermark(), "LSN {lsn} is not published");
        self.durable.through(lsn).await
    }

    /// The LSN every group published at or below is durable through, as a
    /// level a connection can hold its sends on. Waiting on it asks for no
    /// fdatasync: only an LSN [`Self::want_durable`] was called with, or one
    /// below it, is sure to be reached.
    pub(crate) fn durable_level(&self) -> &Level {
        self.durable.level()
    }

    /// Whether the fdatasync in flight makes every published group durable.
    pub(crate) fn syncing_all(&self) -> bool {
        self.durable.syncing() == self.watermark()
    }

    /// Run the fdatasyncs [`Self::durable_through`] waits for, each covering
    /// every group published before it is submitted. Publishing needs the
    /// writer lock, this does not. Never returns.
    pub(crate) async fn run_syncs(&self, reactor: Reactor) {
        self.durable.run(reactor, self.log.file, || self.watermark()).await
    }
}

/// Sole write access. Dropping it wakes each worker a group written under it
/// reached that no earlier wake did. Held across no await except a base
/// round's: its ACKs, and the durable record a follower makes ahead of its
/// fold.
pub(crate) struct SalExcl<'a> {
    writer: &'a SalWriter,
    /// The workers groups laid out since the last [`Self::wake`] reached.
    reached: WorkerSet,
    _guard: WriteGuard<SalLock>,
}

impl<'a> SalExcl<'a> {
    /// Lay `g` out at `base`, unpublished, as a member of its scope's zone when
    /// `zoned`, and return its end. The one encode path.
    fn lay_out(&mut self, g: &Group, base: u64, zoned: bool) -> Result<u64, SalFull> {
        let nw = self.writer.parks.len();
        let set = g.to.within(nw);
        let mut sizes = [0usize; MAX_WORKERS];
        let payloads = g.sizes(nw, &mut sizes);
        let head = GroupHead::new(g.request, zoned, g.shared(), g.reply, set);
        let mut workers = payloads.iter();
        let end = self
            .writer
            .write_slots(base, head, &sizes[..payloads.len()], |_, slot| {
                let (blob, rows) = g.payload(workers.next().expect("one payload per size"));
                payload_encode(slot, blob, rows)
            })?;
        self.reached = self.reached.union(set);
        Ok(end)
    }

    /// Write and publish one group, outside every zone.
    fn write_group(&mut self, g: &Group) -> Result<(), SalFull> {
        let w = self.writer;
        let base = w.write_cursor.get();
        let end = self.lay_out(g, base, false).map_err(|mut full| {
            w.judge(base, &mut full);
            full
        })?;
        w.publish(base);
        w.advance(end);
        Ok(())
    }

    /// Write `read` to `to`, answered on `reply`; with `blobs`, worker `w` is
    /// sent `blobs[w]` in place of the read's own blob. The reads answered on
    /// one `reply` are written under one hold with no other read between them,
    /// so each worker answers them in the order written, one train per read.
    /// Each read is published as it is written, so a refused one leaves those
    /// ahead of it on their way to their workers.
    pub(crate) fn read(
        &mut self,
        read: Read<'_>,
        to: WorkerSet,
        blobs: Option<&[Vec<u8>]>,
        reply: RequestId,
    ) -> Result<(), SalFull> {
        self.write_group(&Group::read(&read, to, blobs, reply))
    }

    /// Write `apply` to every worker and wake them now: a caller may await
    /// their ACKs under this hold. Answers the group's end as an LSN, the
    /// position every worker's applied position reaches once it has run the
    /// group. A `FlushEph` is the last group of its checkpoint: what follows it
    /// counts toward the next one.
    pub(crate) fn apply(&mut self, apply: Apply<'_>) -> Result<u64, SalFull> {
        let w = self.writer;
        let ends_checkpoint = matches!(apply, Apply::FlushEph { .. });
        self.write_group(&Group::apply(&apply))?;
        let end = w.write_cursor.get();
        if ends_checkpoint {
            w.checkpoint_floor.set(end);
        }
        self.wake();
        Ok(epoch_word(w.epoch.get(), end))
    }

    /// Open a publication scope at the published end: groups laid out in it are
    /// invisible until [`SalScope::commit`], and a scope dropped uncommitted
    /// leaves the log as it found it. `&mut`, so no scope overlaps another or a
    /// rewind.
    pub(crate) fn begin(&mut self) -> SalScope<'_, 'a> {
        SalScope {
            staged: Staged {
                end: self.writer.write_cursor.get(),
                zone: None,
                zone_pushes: false,
            },
            in_unit: false,
            refused: None,
            origin: 0,
            excl: self,
        }
    }

    /// Rewind into the next epoch — the base round's reclaim — and return
    /// that epoch.
    pub(crate) fn checkpoint_reset(&mut self) -> u32 {
        let w = self.writer;
        if let Some(retention) = &w.retention {
            // Through the epoch's last zone: no group after it is ever sent.
            let last = w.zones.get();
            let end = if word_epoch(last) == w.epoch.get() {
                word_offset(last)
            } else {
                0
            };
            retention.keep(&w.log, w.epoch.get(), end);
        }
        let epoch = next_epoch(self.writer.epoch.get());
        self.writer.rewind(epoch);
        epoch
    }

    /// Wake every worker a group written since the last wake reached.
    fn wake(&mut self) {
        self.writer
            .parks
            .wake(std::mem::replace(&mut self.reached, WorkerSet::EMPTY));
    }
}

impl Drop for SalExcl<'_> {
    fn drop(&mut self) {
        self.wake()
    }
}

/// What a scope has laid out and not published.
#[derive(Clone, Copy)]
struct Staged {
    /// The end of the scope's latest group: the published end while it has none.
    end: u64,
    /// The base and end of the latest zoned group: the zone's last member.
    /// `None` while the scope has no zone.
    zone: Option<(u64, u64)>,
    /// A zoned group carries a push.
    zone_pushes: bool,
}

/// One publication span on the SAL, holding at most one zone: its zoned
/// groups. Nothing is visible until [`Self::commit`], and the writer's
/// published end stands still until then.
pub(crate) struct SalScope<'s, 'w> {
    excl: &'s mut SalExcl<'w>,
    staged: Staged,
    /// A [`Self::unit`] is open.
    in_unit: bool,
    /// The open unit's refusal, which its groups behind the one refused are
    /// measured into.
    refused: Option<SalFull>,
    /// The origin the zone's last member is stamped with, `0` for none.
    origin: u64,
}

impl SalScope<'_, '_> {
    /// Stamp the scope's zone, once it closes, with `origin`: the position of
    /// the zone it replicates, in the history this server follows.
    pub(crate) fn set_origin(&mut self, origin: u64) {
        self.origin = origin;
    }

    /// Lay `g` out inside the scope, unpublished. `zoned` puts it in the
    /// scope's atomic zone. A refusal outside a unit is judged from the scope's
    /// start, all a retry lays out again; inside one, see [`Self::unit`].
    fn write(&mut self, g: &Group, zoned: bool) -> Result<(), SalFull> {
        let w = self.excl.writer;
        if let Some(full) = &mut self.refused {
            full.end += w.footprint(g) as u64;
            return Ok(());
        }
        let base = self.staged.end;
        match self.excl.lay_out(g, base, zoned) {
            Ok(end) => self.staged.end = end,
            Err(full) if self.in_unit => {
                self.refused = Some(full);
                return Ok(());
            }
            Err(mut full) => {
                w.judge(w.write_cursor.get(), &mut full);
                return Err(full);
            }
        }
        if zoned {
            self.staged.zone = Some((base, self.staged.end));
            self.staged.zone_pushes |= g.request.kind == SalMessageKind::Push;
        }
        Ok(())
    }

    /// Lay out a catalog mutation of `family` as a member of the scope's zone:
    /// `batch`, sent whole to every worker, or to none for a family that reaches
    /// no worker.
    pub(crate) fn ddl_sync(&mut self, family: SysFamily, batch: &Batch) -> Result<(), SalFull> {
        self.write(&Group::ddl_sync(family, batch), true)
    }

    /// Lay out a push of `rows` into `tid`, held to `rule`, whose shape record
    /// is `record`, addressed to the workers `rows` holds rows for and answered
    /// by none. `recovered` makes it a member of the scope's zone: the rows a
    /// restart must recover.
    pub(crate) fn push(
        &mut self,
        tid: u64,
        rule: PkRule,
        record: &[u8],
        rows: Routed<'_>,
        recovered: bool,
    ) -> Result<(), SalFull> {
        self.write(&Group::push(tid, rule, record, rows), recovered)
    }

    /// Lay out a unit of groups with `f`, all or none. A unit the log has no
    /// room for is taken back whole — nothing in a scope is published, so
    /// restoring what the scope has staged is the whole undo — and refused
    /// whole: every group `f` lays out behind the one refused is measured into
    /// the refusal instead of laid out, and answered `Ok`, so `f` must do
    /// nothing a refused unit would have to undo but lay out groups. The
    /// refusal is judged ([`SalWriter::judge`]) from the unit's start, where
    /// the scope's next group now starts.
    pub(crate) fn unit<T>(&mut self, f: impl FnOnce(&mut Self) -> Result<T, SalFull>) -> Result<T, SalFull> {
        debug_assert!(!self.in_unit, "units do not nest");
        let saved = self.staged;
        self.in_unit = true;
        let done = f(self);
        self.in_unit = false;
        let Some(mut full) = self.refused.take() else {
            return done;
        };
        self.staged = saved;
        self.excl.writer.judge(saved.end, &mut full);
        Err(full)
    }

    /// Publish the span in layout order. Answers the zone's LSN — the log
    /// position just past the scope, in the writer's epoch — when a zone closed.
    /// The epoch is the high word, so LSNs follow SAL order across checkpoints
    /// and restarts: a zone's LSN is at or above the end of each of its members
    /// and below the end of every group written later.
    pub(crate) fn commit(self) -> Option<u64> {
        let w = self.excl.writer;
        let from = w.write_cursor.get();
        let Staged { end, zone, zone_pushes } = self.staged;
        let lsn = epoch_word(w.epoch.get(), end);
        // A scope that published nothing moves nothing.
        if end > from {
            w.watermark.set(lsn);
        }
        let closed = match zone {
            None => {
                w.publish_range(from, end);
                None
            }
            Some((last, zone_end)) => {
                if zone_pushes {
                    w.holds_pushes.set(true);
                }
                // SAFETY: as `publish`.
                let hdr = unsafe { w.log.header_mut(last) };
                Header::set_zone_end(hdr);
                if self.origin != 0 {
                    Header::set_origin(hdr, self.origin);
                    w.origin.set(self.origin);
                }
                w.publish_range(from, last);
                if ZONE_PANIC.at(if zone_pushes { "commit" } else { "ddl" }) {
                    std::process::abort();
                }
                w.publish_range(last, end);
                w.zones.raise(epoch_word(w.epoch.get(), zone_end));
                Some(lsn)
            }
        };
        w.advance(end);
        closed
    }
}

/// The SAL fixture.
#[cfg(test)]
#[path = "tests/fixtures.rs"]
pub(crate) mod fixtures;

#[cfg(test)]
#[path = "tests/writer.rs"]
mod tests;

#[cfg(test)]
#[path = "benches/writer.rs"]
mod bench;
