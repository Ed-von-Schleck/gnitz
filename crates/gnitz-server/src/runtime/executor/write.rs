//! The write path: PUSH and PUSH_TXN judged under the catalog read guard,
//! serialized per table, checked for OCC conflicts, and committed through the
//! committer; and the frames of a write spanning several, held until its last
//! arrives ([`OpenWrite`]).

use std::cell::{RefCell, RefMut};
use std::rc::Rc;

use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use super::family::{FamilyRows, TxnFamily};
use super::occ::CommitLog;
use super::validate::Checks;
use super::{Access, Shared, decode_fault, target_kind};
use crate::catalog::CatalogEngine;
use crate::runtime::reactor::{Budget, Charge, RecvBuf};
use crate::runtime::sync::{AsyncRwLock, ReadGuard, WriteGuard};
use gnitz_store::relation::RelationKind;
use gnitz_wire::multi_frame::ReadBasis;
use gnitz_wire::{ClientVerb, ControlHeader, DecodedControl, WireConflictMode, WireFault, WireFlags, WireStatus};
use gnitz_zset::repr::{CertifiedBlock, MemBatch};

/// One table's write-serialization state, from the first write that locks it
/// this boot until a durable DROP forgets it.
struct TableWrites {
    /// Write serialization. A write with an OCC check, or whose validation
    /// reads committed state (`push_reads_committed_state`), takes the write
    /// guard of every table it writes and of those its deletes cascade to; any
    /// other write — a push, or a transaction of blind pushes — takes the read
    /// guard of every table it writes, so such writes reach the committer
    /// concurrently and share one fsync.
    lock: AsyncRwLock,
    /// The keys of the table's commits this boot, raised by
    /// [`Writes::committed`], which OCC checks a family against.
    log: CommitLog,
}

/// The write state: each written table's lock and commit log, and the
/// validation caches.
pub(super) struct Writes {
    tables: RefCell<FxHashMap<u64, TableWrites>>,
    /// The commit log a table starts with: none of its commits, answering for
    /// a basis back to the boot's SAL watermark, which every read watermark
    /// this boot is at or above, and every commit's zone above.
    empty_log: CommitLog,
    /// The caches write validation probes less through.
    pub(super) checks: Checks,
}

/// The table locks one write holds: every read guard, or every write guard.
/// The committer drops them once the write is laid out.
pub(super) enum HeldTables {
    Shared(SmallVec<[ReadGuard; 4]>),
    Exclusive(SmallVec<[WriteGuard; 4]>),
}

#[cfg(test)]
impl Default for HeldTables {
    fn default() -> Self {
        HeldTables::Shared(SmallVec::new())
    }
}

impl HeldTables {
    /// Whether another write is parked on one of these locks.
    pub(super) fn contended(&self) -> bool {
        match self {
            HeldTables::Shared(guards) => guards.iter().any(ReadGuard::contended),
            HeldTables::Exclusive(guards) => guards.iter().any(WriteGuard::contended),
        }
    }
}

impl Writes {
    /// No table locked or written yet this boot, which started at `boot_seed`;
    /// each table's commit log holds at most `log_keys` keys.
    pub(super) fn new(boot_seed: u64, log_keys: usize) -> Writes {
        Writes {
            tables: RefCell::default(),
            empty_log: CommitLog::new(boot_seed, log_keys),
            checks: Checks::new(),
        }
    }

    /// `tid`'s write state, made on its first use.
    fn table(&self, tid: u64) -> RefMut<'_, TableWrites> {
        RefMut::map(self.tables.borrow_mut(), |tables| {
            tables.entry(tid).or_insert_with(|| TableWrites {
                lock: AsyncRwLock::default(),
                log: self.empty_log.clone(),
            })
        })
    }

    /// Record a committed write of `batch` to `tid` at commit LSN `lsn`: its
    /// FK presence cache, then its keys in `tid`'s commit log. The committer
    /// calls it before it drops the writer's table locks, so an OCC check of a
    /// later write to `tid` sees both.
    pub(super) fn committed(&self, tid: u64, batch: MemBatch<'_>, lsn: u64) {
        self.checks.committed(tid, batch);
        self.table(tid).log.record(batch, lsn);
    }

    /// The first table, in frame order, whose families a commit after the read
    /// one of them was built from refuses ([`CommitLog::refuses`]), each
    /// table's checked together; never one of blind families alone. The caller
    /// holds every family's table lock, so each one's record exists.
    fn conflict(&self, families: &[TxnFamily]) -> Option<u64> {
        let tables = self.tables.borrow();
        let mut checked: Vec<u64> = Vec::new();
        for f in families.iter().filter(|f| f.read.is_some()) {
            if checked.contains(&f.tid) {
                continue;
            }
            checked.push(f.tid);
            let reads = (families.iter())
                .filter(|g| g.tid == f.tid)
                .filter_map(|g| Some((g.read?, g.rows.view())));
            if tables[&f.tid].log.refuses(reads) {
                return Some(f.tid);
            }
        }
        None
    }

    /// Drop relation `id`'s write state and validation caches. The caller
    /// proves no task holds or awaits its lock.
    pub(super) fn forget(&self, id: u64) {
        self.tables.borrow_mut().remove(&id);
        self.checks.forget(id);
    }
}

/// Judge the push `ctrl` heads in `frame` against the catalog, as `access`: its
/// token must name a target that serves it, and the shape record in its blob
/// must lay out the target's columns. Its data block is certified where it
/// lies, and the family reads its rows there; `None` for an empty delta.
///
/// `stream_rows_from` is `None` for a `PUSH_TXN` item, which may not name a
/// stream: refusing one keeps every family inside the zone, so a transaction
/// always opens one. Otherwise a push to a stream must pass the stream rule
/// ([`check_stream_push`]), an empty one included, which names a row by its
/// index in the write: `stream_rows_from` and up.
fn admit_push(
    cat: &CatalogEngine,
    frame: &Rc<RecvBuf>,
    ctrl: DecodedControl,
    stream_rows_from: Option<usize>,
) -> Result<Option<TxnFamily>, WireFault> {
    let target = ctrl.hdr.target();
    let (tid, mode) = (target.tid, ctrl.hdr.flags.conflict_mode);
    let kind = target_kind(cat, target, Access::Write)?;
    let (rel, record) = cat.shape_target(tid).expect("target_kind found the target");
    let data = frame.as_slice();
    gnitz_wire::schema_record::check_shape(&data[ctrl.blob.clone()], record).map_err(decode_fault)?;
    let schema = rel.schema();
    let family = match ctrl.data {
        None => None,
        Some(r) => {
            let block = CertifiedBlock::certify(data, r, &schema).map_err(decode_fault)?;
            Some(TxnFamily::new(
                tid,
                mode,
                FamilyRows::Frame(Rc::clone(frame), block, schema),
            ))
        }
    };
    if kind == RelationKind::Stream {
        match stream_rows_from {
            None => Err("a stream cannot be written inside a transaction".to_owned()),
            Some(first_row) => check_stream_push(family.as_ref().map(|f| f.rows.view()), mode, first_row),
        }
        .map_err(|why| format!("'{}' is a stream: {why}", cat.qualified_name(tid)))?;
    }
    Ok(family)
}

/// A write's request frames in arrival order, each with its peeked control:
/// one, or every frame of a write spanning several.
pub(super) type WriteFrames = SmallVec<[(RecvBuf, DecodedControl); 1]>;

/// The frames of a `PUSH` or `PUSH_TXN` spanning several whose last frame has
/// not yet arrived. They arrive back to back: the connection takes no other
/// request until the last.
pub(super) struct OpenWrite {
    /// The head frame's header but for `continuation`, which every frame of
    /// the write carries.
    head: ControlHeader,
    /// Each frame so far with its charge to the budget every connection's
    /// open writes share; or why the write is refused, its frames dropped from
    /// then on as they arrive, and its last answered with this.
    held: Result<Vec<(RecvBuf, DecodedControl, Charge)>, WireFault>,
}

impl OpenWrite {
    /// Open the write `ctrl`, a client frame setting `continuation`, heads,
    /// its frame charged to `spans`.
    pub(super) fn new(buf: RecvBuf, ctrl: DecodedControl, spans: &Rc<Budget>) -> Self {
        let mut head = ctrl.hdr;
        head.flags.continuation = false;
        let mut write = OpenWrite { head, held: Ok(Vec::new()) };
        write.hold(buf, ctrl, spans);
        write
    }

    /// Take the next frame of the write, charged to `spans`, refusing the
    /// write for a frame that is not a client frame of the head's header but
    /// for `continuation`, or one `spans` has no room for. Whether more frames
    /// of the write follow; `None` for a frame that does not decode or names
    /// another verb, which breaks the write off.
    pub(super) fn take(&mut self, buf: RecvBuf, spans: &Rc<Budget>) -> Option<bool> {
        let ctrl = gnitz_wire::peek_control_block(buf.as_slice()).ok();
        let ctrl = ctrl.filter(|c| c.hdr.flags.verb == self.head.flags.verb)?;
        let more = ctrl.hdr.flags.continuation;
        let hdr = ControlHeader {
            flags: WireFlags { continuation: false, ..ctrl.hdr.flags },
            ..ctrl.hdr
        };
        match ctrl.client_verb() {
            _ if self.held.is_err() => {}
            Err(e) => self.held = Err(decode_fault(e)),
            Ok(_) if hdr != self.head => {
                self.held = Err(decode_fault(
                    "every frame of a write carries its head's header but for continuation",
                ))
            }
            Ok(_) => self.hold(buf, ctrl, spans),
        }
        Some(more)
    }

    /// Hold `ctrl`'s frame, charged to `spans`, or refuse the write where
    /// `spans` has no room for it.
    fn hold(&mut self, buf: RecvBuf, ctrl: DecodedControl, spans: &Rc<Budget>) {
        let Ok(held) = &mut self.held else { return };
        match spans.charge(buf.as_slice().len()) {
            Some(charge) => held.push((buf, ctrl, charge)),
            None => {
                self.held = Err(format!(
                    "the writes over several frames would hold more than the server's {}-byte limit \
                     together; nothing was written",
                    spans.cap()
                )
                .into())
            }
        }
    }

    /// The write's frames, its last one taken, their charges released; or why
    /// it was refused.
    pub(super) fn finish(self) -> Result<WriteFrames, WireFault> {
        Ok(self.held?.into_iter().map(|(buf, ctrl, _)| (buf, ctrl)).collect())
    }
}

/// Handle a client write, a `verb` of `frames` in arrival order, as one write:
/// every frame admitted under the catalog read guard, which is held through
/// the commit so no DDL lands between the judgement and the write; the table
/// locks and OCC; the validation of a write that reads committed state, whose
/// families its deletes cascade to ride along; and the commit
/// ([`Committer::write`](super::committer::Committer::write)). Such a
/// write, and one with an OCC check, holds its locks exclusively. Every
/// rejection is pre-SAL, so a fault or a conflict commits nothing.
/// `followed`: the client's connection has a request queued behind this one.
///
/// An empty `PUSH` — no frame with a data block — is ACKed with the "nothing
/// written" LSN `0`, but only after the same existence, writability and
/// stream-mode gates a non-empty push passes, so a client bug that happens to
/// produce an empty batch (a `delete` with an empty pk list) fails the way a
/// non-empty one would instead of being masked by a no-op ACK.
pub(super) async fn handle_write(
    shared: &Shared,
    verb: ClientVerb,
    frames: WriteFrames,
    followed: bool,
) -> Result<u64, WireFault> {
    shared.follower_refusal()?;
    let _catalog = shared.catalog_rwlock.read().await;
    let families = admit_write(&shared.cat(), verb, frames)?;
    if verb == ClientVerb::Push && families.is_empty() {
        return Ok(0);
    }
    commit_write(shared, families, followed).await
}

/// Commit admitted `families`, under the catalog read guard the caller holds:
/// the table locks, the families' OCC checks, the validation of a write that
/// reads committed state, and the commit.
pub(super) async fn commit_write(
    shared: &Shared,
    mut families: Vec<TxnFamily>,
    followed: bool,
) -> Result<u64, WireFault> {
    let (tids, exclusive, reads_committed) = {
        let cat = shared.cat();
        let reads_committed = families.iter().any(|f| cat.push_reads_committed_state(f.tid, f.mode));
        let exclusive = reads_committed || families.iter().any(|f| f.read.is_some());
        // A shared write's table has no FK edge, so its set is the table alone.
        let tids =
            cat.write_lock_set((families.iter()).map(|f| (f.tid, exclusive && !f.rows.view().all_weights_positive())));
        (tids, exclusive, reads_committed)
    };
    // `tids` is sorted and each once: guarded in ascending order, so no two
    // sets deadlock (a child INSERT and a parent DELETE among them), and each
    // once, since re-guarding a lock this task holds would hang forever.
    let writes = &shared.writes;
    let lock = |tid| writes.table(tid).lock.clone();
    let held = if exclusive {
        let mut guards = SmallVec::with_capacity(tids.len());
        for &tid in &tids {
            guards.push(lock(tid).write().await);
        }
        HeldTables::Exclusive(guards)
    } else {
        let mut guards = SmallVec::with_capacity(tids.len());
        for &tid in &tids {
            guards.push(lock(tid).read().await);
        }
        HeldTables::Shared(guards)
    };
    // OCC: refused when a commit after a family's basis read touched what
    // the family was built from ([`Writes::conflict`]). The write guard on
    // its table keeps any other commit to it from landing before this one.
    // Every family's table is in `tids`, so the locking made its record, and
    // the catalog read guard keeps it.
    if let Some(tid) = writes.conflict(&families) {
        return Err(WireFault {
            status: WireStatus::TxnConflict,
            text: format!(
                "transaction conflict on '{}': it was written after the read this write was built from; retry",
                shared.cat().qualified_name(tid)
            ),
        });
    }

    if reads_committed {
        shared
            .writes
            .checks
            .validate_txn(&shared.dispatcher, &mut families)
            .await?;
    }
    assert!(
        families.iter().all(|f| tids.binary_search(&f.tid).is_ok()),
        "a commit bumps only tables whose lock it holds"
    );
    shared.committer.write(families, held, followed, 0).await
}

/// The families of a `verb` write of `frames`, in frame order, a `PUSH_TXN`
/// item's carrying the read it was built from. Each `PUSH_TXN` item is judged
/// as a transactional write. A `PUSH`'s stream rule names a row by its index
/// in the whole write.
pub(super) fn admit_write(
    cat: &CatalogEngine,
    verb: ClientVerb,
    frames: WriteFrames,
) -> Result<Vec<TxnFamily>, WireFault> {
    let mut families = Vec::new();
    let mut rows = 0;
    for (buf, ctrl) in frames {
        // The families hold the frame, so it is freed once they are laid out.
        let frame = Rc::new(buf);
        if verb == ClientVerb::PushTxn {
            let items = gnitz_wire::multi_frame::decode_items(frame.as_slice(), ctrl.body, ClientVerb::PushTxn)
                .map_err(decode_fault)?;
            for item in items {
                let item = item.map_err(decode_fault)?;
                let (read, tid) = (ReadBasis::of_item(&item.hdr), item.hdr.target_id);
                let mut family = admit_push(cat, &frame, item, None)
                    .map_err(|e| e.in_context(format_args!("a transaction's write to relation {tid}")))?
                    .expect("a PUSH_TXN item carries a data block");
                family.read = read;
                families.push(family);
            }
            continue;
        }
        if let Some(family) = admit_push(cat, &frame, ctrl, Some(rows))? {
            rows += family.rows.view().len();
            families.push(family);
        }
    }
    Ok(families)
}

/// Refuse a push a stream cannot accept; `batch` is `None` for an empty delta,
/// and its rows are rows `first_row` and up of the write.
/// Both rules restate what a stream lacks — a unique primary key, and any
/// retraction at all — and rejecting `Error` mode is what keeps
/// `push_reads_committed_state` false for a stream: its push takes the shared
/// table lock and skips the validator, which would probe a stream's absent
/// store.
fn check_stream_push(batch: Option<MemBatch<'_>>, mode: WireConflictMode, first_row: usize) -> Result<(), String> {
    if mode == WireConflictMode::Error {
        return Err("conflict mode 'error' asserts a primary-key uniqueness a stream does not have".to_owned());
    }
    let Some(batch) = batch.filter(|b| !b.all_weights_positive()) else {
        return Ok(());
    };
    // Located again only to name it in the message.
    let i = (0..batch.len())
        .find(|&i| batch.get_weight(i) <= 0)
        .expect("just found one");
    Err(format!(
        "a stream is append-only, but row {} of this push carries weight {}",
        first_row + i,
        batch.get_weight(i)
    ))
}

#[cfg(test)]
#[path = "tests/write.rs"]
mod tests;
