//! A follower: the replicator thread, which reads the primary on a blocking
//! client outside the event loop, and the master task that applies the
//! [`Step`]s it hands over.
//!
//! Each zone the primary committed is applied as one zone of this server's
//! that carries the zone's position as its origin, so the log says exactly
//! which zone it holds last; the [`Lineage`] says of which history, and where
//! the origins start. A push zone is applied through the committer under the
//! enforced PK rule, so applying a suffix of push zones again changes nothing.
//!
//! A primary that no longer holds the position, or holds another history, is
//! asked where this server stands in its log: a server it was promoted from
//! answers with a position of its own, from which this one follows on. Only
//! a boot rolls zones back, so one holding zones past that point bootstraps.

use std::cell::{Cell, RefCell};
use std::os::fd::{AsFd, AsRawFd, FromRawFd, OwnedFd};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{SyncSender, sync_channel};
use std::time::{Duration, Instant};

use gnitz_core::{CATALOG_FAMILIES, ClientError, GnitzClient, ReplReply, block_on};
use gnitz_foundation::fault::Stage;
use gnitz_foundation::{gnitz_error, gnitz_info, gnitz_note, gnitz_warn};
use gnitz_store::relation::PkRule;
use gnitz_wire::repl::{ReplJoined, ReplPoll};
use gnitz_wire::{RelClass, WireConflictMode, WireFault, WireStatus};
use gnitz_zset::repr::Batch;
use smallvec::SmallVec;

use super::family::{FamilyRows, TxnFamily};
use super::write::HeldTables;
use super::{Shared, ddl};
use crate::catalog::SysFamily;
use crate::runtime::lineage::Lineage;
use crate::runtime::sync::{AsyncRwLock, Level};

/// `GNITZ_INJECT_FOLLOWER_ABORT=<stage>`: abort the follower once it applied a
/// push zone (`push`), a catalog zone (`catalog`), or recorded the lineage a
/// bootstrap or a join ends on (`joined`), as a crash right after would.
static FOLLOWER_ABORT: Stage = Stage::new("GNITZ_INJECT_FOLLOWER_ABORT", &["push", "catalog", "joined"]);

/// Steps queued before the thread waits for the master.
const HANDOFF_DEPTH: usize = 16;

/// How long the primary holds a poll while it has nothing to send.
const POLL_WAIT: Duration = Duration::from_millis(500);

/// The rows one poll asks for at most: one zone more, whatever its size.
const POLL_BUDGET: u64 = 16 << 20;

/// How long the thread waits before asking a primary again that has not yet
/// applied as far as this server.
const BEHIND_WAIT: Duration = Duration::from_secs(1);

/// What the thread hands the master, in the order it is to be applied.
enum Step {
    /// A bootstrap begins: record that this server holds no point of any
    /// history, drop every schema, relation and index, and checkpoint so no
    /// dropped relation's directory outlives it.
    Reset,
    /// Catalog rows, each family's: a catalog zone the primary committed at
    /// `at`, or, at `None`, rows of a bootstrap's snapshot, applied as the
    /// rows this server does not hold yet.
    Catalog {
        at: Option<(u64, u64)>,
        families: Vec<(SysFamily, Batch)>,
    },
    /// Rows of base tables, each table's: a push zone the primary committed
    /// at `at`, or, at `None`, a page of a bootstrap's snapshot into the
    /// table it created empty.
    Rows {
        at: Option<(u64, u64)>,
        tables: Vec<(u64, Batch)>,
    },
    /// This server, every step before applied, holds `position` of
    /// `history`, and follows that history from here on: a bootstrap's end,
    /// or the answer of a primary it joined.
    Joined { history: u64, position: u64 },
    /// Everything through `position` of `history` is handed over.
    Reached { history: u64, position: u64 },
    /// The thread stopped following: why.
    Failed(String),
}

/// The thread's end of the queue to the master.
struct Handoff {
    steps: SyncSender<Step>,
    wake: &'static OwnedFd,
    stopped: &'static AtomicBool,
}

impl Handoff {
    /// Queue `step`, waiting while the queue is full; [`Halt::Stopped`] once
    /// the master stopped following.
    fn send(&self, step: Step) -> Result<(), Halt> {
        self.steps.send(step).map_err(|_| Halt::Stopped)?;
        ring(self.wake);
        Ok(())
    }
}

/// Wake the master's read of `wake`.
fn ring(wake: &OwnedFd) {
    let one = 1u64.to_ne_bytes();
    // SAFETY: an 8-byte write to an eventfd open for the process's life.
    unsafe { libc::write(wake.as_raw_fd(), one.as_ptr().cast(), one.len()) };
}

/// Where a follower stands. Writes are refused until it is promoted.
enum Standing {
    /// Applying what the primary commits.
    Following,
    /// Following stopped on this error; still refusing writes.
    Failed(String),
    /// PROMOTE ended following, and is recording that durably: still
    /// refusing writes.
    Promoting,
    /// PROMOTE ended following, durably: it takes writes.
    Promoted,
}

/// A follower's state on the master.
pub(super) struct Follower {
    /// The primary's target.
    target: String,
    standing: RefCell<Standing>,
    /// The history and position applied through; `None` before a bootstrap
    /// completed.
    applied: Cell<Option<(u64, u64)>>,
    /// Raised whenever `applied` moves, for the status waits.
    moved: Level,
    /// Held while a step is applied: PROMOTE waits the step in flight out.
    applying: AsyncRwLock,
    /// Written by the thread after each step it queues, and by [`Self::stop`].
    /// Open for the process's life: the ring's read names it by a `'static`
    /// borrow.
    wake: OwnedFd,
    /// Set once following stopped. The thread tests it each round; a send
    /// learns it from the queue, which [`run`] drops as it returns.
    stopped: AtomicBool,
}

impl Follower {
    /// A follower of `lineage`'s target, going on from the last zone of the
    /// history it holds; bootstrapping where it holds no point of any.
    pub(super) fn new(lineage: &Lineage) -> Self {
        // SAFETY: a plain syscall.
        let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC) };
        if fd < 0 {
            gnitz_fatal_abort!("eventfd failed: {}", std::io::Error::last_os_error());
        }
        Follower {
            target: lineage.target.clone(),
            standing: RefCell::new(Standing::Following),
            applied: Cell::new((lineage.history != 0).then_some((lineage.history, lineage.through))),
            moved: Level::default(),
            applying: AsyncRwLock::default(),
            // SAFETY: a descriptor `eventfd` just opened and nothing else owns.
            wake: unsafe { OwnedFd::from_raw_fd(fd) },
            stopped: AtomicBool::new(false),
        }
    }

    /// The refusal of a write until this server is promoted.
    pub(super) fn refusal(&self) -> Result<(), WireFault> {
        let text = match &*self.standing.borrow() {
            Standing::Following => format!(
                "this server follows {} and takes no writes; write to the primary, or PROMOTE this server",
                self.target
            ),
            Standing::Failed(why) => format!(
                "this server followed {} until following failed ({why}), and takes no writes until it is \
                 promoted",
                self.target
            ),
            Standing::Promoting => "this server is being promoted, and takes writes once that is durable".into(),
            Standing::Promoted => return Ok(()),
        };
        Err(text.into())
    }

    fn advance(&self, at: Option<(u64, u64)>) {
        self.applied.set(at);
        self.moved.raise(self.moved.get() + 1);
    }

    /// The history and position applied through, `(0, 0)` before a bootstrap
    /// completed, once a bootstrap completed and the position is at or past
    /// `at`, or `until` passed.
    pub(super) async fn reached(&self, shared: &Shared, at: u64, until: Instant) -> (u64, u64) {
        let reactor = shared.dispatcher.reactor();
        while !self.applied.get().is_some_and(|(_, p)| p >= at) && self.following() && reactor.now() < until {
            let next = self.moved.get() + 1;
            let moved = std::future::poll_fn(|cx| self.moved.poll_reached(next, cx));
            let _ = crate::runtime::sync::select2(moved, reactor.sleep_until(until)).await;
        }
        self.applied.get().unwrap_or_default()
    }

    /// Stop following as `standing`; the thread stops with it. Answers where
    /// it stood.
    fn stop(&self, standing: Standing) -> Standing {
        let was = self.standing.replace(standing);
        self.stopped.store(true, Ordering::Release);
        ring(&self.wake);
        self.moved.raise(self.moved.get() + 1);
        was
    }

    /// Stop following, and once the step in flight is applied, record durably
    /// that this server took over: it takes writes from the answer on. A
    /// failed record leaves it refusing writes, to be promoted again.
    pub(super) async fn promote(&self, shared: &Shared) -> Result<(), WireFault> {
        if self.promoted() {
            return Ok(());
        }
        if let Standing::Failed(why) = self.stop(Standing::Promoting) {
            gnitz_note!("replication: promoted after following failed: {why}");
        }
        drop(self.applying.write().await);
        record_promotion(shared).await?;
        self.standing.replace(Standing::Promoted);
        Ok(())
    }

    fn following(&self) -> bool {
        matches!(*self.standing.borrow(), Standing::Following)
    }

    pub(super) fn promoted(&self) -> bool {
        matches!(*self.standing.borrow(), Standing::Promoted)
    }
}

/// Make `lineage` this server's, durably, once every zone laid out is: the
/// state it names is durable before it does. `None` removes it.
async fn save(shared: &Shared, lineage: Option<Lineage>) -> Result<(), WireFault> {
    let sal = shared.dispatcher.sal();
    sal.durable_through(sal.zones().get()).await;
    let data_dir = shared.cat().registry.base_dir().to_string();
    match &lineage {
        Some(l) => l.write(&data_dir)?,
        None => Lineage::remove(&data_dir)?,
    }
    shared.lineage.replace(lineage);
    Ok(())
}

/// The last zone of the history its lineage follows this server holds: the
/// lineage's `through`, or the origin of a zone committed since. A promoted
/// server's zones carry none, and its promotion raised `through` to the last.
pub(super) fn held(shared: &Shared, lineage: &Lineage) -> u64 {
    lineage.through.max(shared.dispatcher.sal().last_origin())
}

/// Ahead of a base round's fold of the log into the stores, under the SAL
/// hold the round takes, so no zone is laid out in between: raise the
/// lineage's `through` to the last zone the log holds, so a boot past the fold
/// still knows it. The round runs under the apply lock, which every step that
/// moves the lineage takes too.
pub(super) async fn before_fold(shared: &Shared) {
    let lineage = match &*shared.lineage.borrow() {
        Some(l) if !l.promoted && l.history != 0 => l.clone(),
        _ => return,
    };
    let through = held(shared, &lineage);
    if through == lineage.through {
        return;
    }
    if let Err(e) = save(shared, Some(Lineage { through, ..lineage })).await {
        gnitz_fatal_abort!(
            "replication: recording the lineage ahead of a checkpoint failed: {}",
            e.text
        );
    }
}

/// Record, durably, that this server stopped following, its every zone
/// durable: from here on `through` is the last zone of the history it holds,
/// the point at which a server that followed the same history and holds more
/// forks from it.
async fn record_promotion(shared: &Shared) -> Result<(), WireFault> {
    let _alone = shared.dispatcher.apply_lock().await;
    let Some(lineage) = shared.lineage.borrow().clone().filter(|l| l.history != 0) else {
        return save(shared, None).await;
    };
    let lineage = Lineage {
        through: held(shared, &lineage),
        promoted: true,
        ..lineage
    };
    save(shared, Some(lineage)).await
}

/// Start the replicator thread, and apply what it hands over until following
/// stops. Spawned once, at serve.
pub(super) async fn run(shared: &'static Shared, follower: &'static Follower) {
    let (tx, rx) = sync_channel(HANDOFF_DEPTH);
    let handoff = Handoff {
        steps: tx,
        wake: &follower.wake,
        stopped: &follower.stopped,
    };
    let (target, from) = (follower.target.clone(), follower.applied.get());
    let spawned = std::thread::Builder::new()
        .name("replicator".into())
        .spawn(move || replicate(&target, &handoff, from));
    if let Err(e) = spawned {
        gnitz_error!("replication: the replicator thread did not start: {e}");
        follower.stop(Standing::Failed(e.to_string()));
        return;
    }
    let reactor = shared.dispatcher.reactor();
    let mut buf: Box<[u8]> = Box::new([0u8; 8]);
    while follower.following() {
        let (n, back) = reactor.read(follower.wake.as_fd(), buf).await;
        buf = back;
        if n < 0 {
            gnitz_error!("replication: reading the handoff failed: errno {}", -n);
            return;
        }
        // One step at a time, so a full queue holds the thread back.
        loop {
            let _applying = follower.applying.write().await;
            if !follower.following() {
                break;
            }
            let Ok(step) = rx.try_recv() else { break };
            if let Err(e) = apply(shared, follower, step).await
                && follower.following()
            {
                gnitz_error!("replication: following {} stopped: {e}", follower.target);
                follower.stop(Standing::Failed(e.text));
            }
        }
    }
}

/// The origin a zone applied at `at` carries: its position, `0` for a
/// bootstrap's.
fn origin(at: Option<(u64, u64)>) -> u64 {
    at.map_or(0, |(_, position)| position)
}

/// Apply one step.
async fn apply(shared: &Shared, follower: &Follower, step: Step) -> Result<(), WireFault> {
    match step {
        Step::Reset => {
            {
                let _alone = shared.dispatcher.apply_lock().await;
                save(shared, Some(Lineage::bootstrapping(&follower.target))).await?;
            }
            let rows = shared.cat().reset_rows();
            ddl::apply_replicated(shared, rows, 0).await?;
            follower.advance(None);
            shared.committer.checkpoint().await;
            gnitz_note!("replication: bootstrap from {}", follower.target);
        }
        Step::Catalog { at, mut families } => {
            if at.is_none() {
                let cat = shared.cat();
                families = (families.into_iter())
                    .map(|(family, rows)| (family, cat.missing_rows(family, rows)))
                    .collect();
            }
            ddl::apply_replicated(shared, families, origin(at)).await?;
            if let Some(at) = at {
                if FOLLOWER_ABORT.at("catalog") {
                    std::process::abort();
                }
                follower.advance(Some(at));
            }
        }
        Step::Rows { at, tables } => {
            // Fresh for a bootstrap's: distinct keys at weight 1 into a table
            // it created empty, each page laid out before the next is
            // committed.
            let rule = if at.is_some() { PkRule::Enforce } else { PkRule::Fresh };
            commit(shared, tables, rule, origin(at)).await?;
            if let Some(at) = at {
                if FOLLOWER_ABORT.at("push") {
                    std::process::abort();
                }
                follower.advance(Some(at));
            }
        }
        Step::Joined { history, position } => {
            rebase(shared, &follower.target, history, position).await?;
            if FOLLOWER_ABORT.at("joined") {
                std::process::abort();
            }
        }
        Step::Reached { history, position } => follower.advance(Some((history, position))),
        Step::Failed(why) => return Err(why.into()),
    }
    Ok(())
}

/// Record that this server, every step before laid out, holds `position` of
/// `history` and follows `target` from there: the lineage its later zones'
/// origins are of. Under the apply lock, so no checkpoint records the
/// lineage meanwhile; the state it names is durable before it does.
async fn rebase(shared: &Shared, target: &str, history: u64, position: u64) -> Result<(), WireFault> {
    let _alone = shared.dispatcher.apply_lock().await;
    let sal = shared.dispatcher.sal();
    // `base` is the published end: past every zone laid out, which hold
    // `position`, and a position of the log, as no zone may be yet.
    let lineage = Lineage::joined(target, history, position, sal.position(), None);
    save(shared, Some(lineage)).await?;
    sal.forget_origin();
    Ok(())
}

/// Commit `tables` as one write under `rule`, each table's rows checked
/// against its layout, its zone carrying `origin`.
async fn commit(shared: &Shared, tables: Vec<(u64, Batch)>, rule: PkRule, origin: u64) -> Result<(), WireFault> {
    let mut write = Vec::with_capacity(tables.len());
    {
        let cat = shared.cat();
        for (tid, rows) in tables {
            let relation = (cat.registry.relation(tid))
                .ok_or_else(|| format!("replicated rows of relation {tid}, which this server does not hold"))?;
            if !relation.kind().is_base_table() {
                return Err(format!("replicated rows of relation {tid}, which is no base table").into());
            }
            if *rows.schema() != relation.schema() {
                return Err(format!("replicated rows of relation {tid} under another layout").into());
            }
            write.push(TxnFamily {
                pk_rule: rule,
                ..TxnFamily::new(tid, WireConflictMode::Update, FamilyRows::Built(rows))
            });
        }
    }
    if write.is_empty() {
        return Ok(());
    }
    // Pipelined: the next step waits on this write's layout, not on its
    // fdatasync, so the committer lays it out without waiting the one in
    // flight out.
    (shared.committer)
        .write(write, HeldTables::Shared(SmallVec::new()), true, origin)
        .await
        .map(drop)
}

// ---------------------------------------------------------------------------
// The replicator thread
// ---------------------------------------------------------------------------

/// Why one round of the thread ended.
enum Halt {
    /// The primary no longer holds the position: ask it where this server
    /// stands, else bootstrap again.
    Expired,
    /// The primary has not yet applied as far as this server: ask again.
    Behind,
    /// The connection ended: connect again and go on.
    Lost(ClientError),
    /// Following cannot go on.
    Failed(String),
    /// The master stopped the thread.
    Stopped,
}

impl From<ClientError> for Halt {
    fn from(e: ClientError) -> Self {
        match e {
            ClientError::Refused(f) if f.status == WireStatus::ReplExpired => Halt::Expired,
            ClientError::Refused(f) if f.status == WireStatus::ReplBehind => Halt::Behind,
            ClientError::Refused(f) => Halt::Failed(f.text),
            ClientError::Protocol(_) | ClientError::ConnectionLost(_) | ClientError::Closed => Halt::Lost(e),
            other => Halt::Failed(other.to_string()),
        }
    }
}

/// Where the thread stands: the history it follows, the position its next
/// poll reads after, and the last zone of the history this server holds.
#[derive(Clone, Copy, PartialEq, Eq)]
struct At {
    history: u64,
    after: u64,
    last: u64,
}

/// The thread's whole life, a round at a time: connect, bootstrap where there
/// is no position, then poll; connect again after a lost connection, join
/// the primary after an expired position, and bootstrap again where joining
/// finds no place to go on from.
fn replicate(target: &str, handoff: &Handoff, resume: Option<(u64, u64)>) {
    let mut at = resume.map(|(history, last)| At { history, after: last, last });
    let (mut connected, mut backoff) = (None, Duration::from_millis(100));
    while !handoff.stopped.load(Ordering::Acquire) {
        let Some(client) = &mut connected else {
            match GnitzClient::connect(target) {
                Ok(client) => {
                    gnitz_info!("replication: connected to {target}");
                    connected = Some(client);
                    backoff = Duration::from_millis(100);
                }
                Err(e) => {
                    gnitz_warn!("replication: connecting to {target} failed: {e}; retrying");
                    std::thread::sleep(backoff);
                    backoff = (backoff * 2).min(Duration::from_secs(5));
                }
            }
            continue;
        };
        let round = match at {
            None => bootstrap(client, handoff),
            Some(from) => poll(client, handoff, from),
        };
        let round = match (round, at) {
            (Err(Halt::Expired), Some(from)) => join(client, handoff, from),
            (round, _) => round,
        };
        match round {
            Ok(next) => {
                if at.is_none_or(|from| from.after != next.after || from.history != next.history) {
                    let (history, position) = (next.history, next.after);
                    if handoff.send(Step::Reached { history, position }).is_err() {
                        return;
                    }
                }
                at = Some(next);
            }
            Err(Halt::Expired) => {
                gnitz_note!("replication: {target} holds no point of this server's log; bootstrapping");
                at = None;
            }
            Err(Halt::Behind) => {
                gnitz_note!("replication: {target} has not yet applied as far as this server; asking again");
                std::thread::sleep(BEHIND_WAIT);
            }
            Err(Halt::Lost(e)) => {
                gnitz_warn!("replication: the connection to {target} ended: {e}; reconnecting");
                connected = None;
            }
            Err(Halt::Failed(why)) => {
                let _ = handoff.send(Step::Failed(why));
                return;
            }
            Err(Halt::Stopped) => return,
        }
    }
}

/// One poll: hand over every zone it answers; answers where the thread stands
/// after them.
fn poll(client: &mut GnitzClient, handoff: &Handoff, from: At) -> Result<At, Halt> {
    let At { history, after, mut last } = from;
    let ReplReply { zones, reached } = block_on(client.repl_poll(ReplPoll {
        history,
        after,
        wait_ms: POLL_WAIT.as_millis() as u64,
        budget: POLL_BUDGET,
    }))?;
    for zone in zones {
        let at = Some((history, zone.position));
        let (mut families, mut tables) = (Vec::new(), Vec::new());
        for group in zone.groups {
            let rows = group.rows.into_batch();
            match SysFamily::from_id(group.target) {
                Some(family) => families.push((family, rows)),
                None => tables.push((group.target, rows)),
            }
        }
        let step = match (families.is_empty(), tables.is_empty()) {
            (false, false) => return Err(Halt::Failed("a replicated zone mixing pushes and catalog rows".into())),
            (false, true) => Step::Catalog { at, families },
            (true, _) => Step::Rows { at, tables },
        };
        handoff.send(step)?;
        last = zone.position;
    }
    Ok(At { history, after: reached, last })
}

/// Ask a primary that refused this server's position where it stands in its
/// log: a server promoted from the history this one follows answers with a
/// point of its own. One answering that this server holds zones it does not
/// is refused as expired: a running server rolls none back.
fn join(client: &mut GnitzClient, handoff: &Handoff, from: At) -> Result<At, Halt> {
    let ReplJoined { history, position, fork } = block_on(client.repl_join(from.history, from.last))?;
    if fork.is_some() {
        gnitz_note!("replication: this server holds zones its primary does not");
        return Err(Halt::Expired);
    }
    // A primary answering where this server already stands holds no more of
    // its log than the poll it refused.
    if (history, position) == (from.history, from.last) {
        return Err(Halt::Expired);
    }
    handoff.send(Step::Joined { history, position })?;
    gnitz_note!("replication: joined at {position:#x}");
    Ok(At { history, after: position, last: position })
}

/// Read the primary's whole database at a durable point and hand it over:
/// the reset, the tables, their rows, the views and indexes; answers where
/// the thread stands after it.
fn bootstrap(client: &mut GnitzClient, handoff: &Handoff) -> Result<At, Halt> {
    let cut = block_on(client.repl_open())?;
    handoff.send(Step::Reset)?;
    let mut families = Vec::with_capacity(SysFamily::COUNT);
    for family in SysFamily::ALL {
        families.push(block_on(client.snapshot_family(cut.snapshot, family))?);
    }
    let catalog = gnitz_core::Catalog::decode(CATALOG_FAMILIES.map(|family| &families[family.index()]))
        .map_err(|e| Halt::Failed(e.to_string()))?;
    let families: Vec<Batch> = families.into_iter().map(|rows| rows.into_batch()).collect();
    // A view's own rows — it, its chain's segments, their columns and
    // circuits — and every index wait for its sources' rows, so each view is
    // filled once, by its backfill.
    let views = &families[SysFamily::View.index()];
    let views: rustc_hash::FxHashSet<u64> = (0..views.len())
        .map(|i| gnitz_wire::sys_leading_id(views.get_pk_bytes(i)))
        .collect();
    let (mut tables, mut later) = (Vec::new(), Vec::new());
    for (family, rows) in SysFamily::ALL.into_iter().zip(families) {
        match family {
            SysFamily::View | SysFamily::Circuit | SysFamily::Index => later.push((family, rows)),
            SysFamily::Column => {
                let (of_views, of_tables): (Vec<u32>, Vec<u32>) = (0..rows.len() as u32)
                    .partition(|&i| views.contains(&gnitz_wire::sys_leading_id(rows.get_pk_bytes(i as usize))));
                tables.push((family, rows.ascending_subset(&of_tables)));
                later.push((family, rows.ascending_subset(&of_views)));
            }
            SysFamily::Schema | SysFamily::Table | SysFamily::Sequence => tables.push((family, rows)),
        }
    }
    handoff.send(Step::Catalog { at: None, families: tables })?;
    for rel in catalog.relations.iter().filter(|rel| rel.class() == RelClass::Table) {
        let schema = rel.stored_schema().map_err(Halt::Failed)?;
        block_on(
            client.snapshot_read(cut.snapshot, rel.id, &schema, gnitz_core::DEFAULT_PAGE_ROWS, |batch| {
                if batch.is_empty() {
                    return Ok(());
                }
                handoff.send(Step::Rows {
                    at: None,
                    tables: vec![(rel.id, batch.into_batch())],
                })
            }),
        )?;
    }
    handoff.send(Step::Catalog { at: None, families: later })?;
    block_on(client.snapshot_close(cut.snapshot))?;
    handoff.send(Step::Joined {
        history: cut.history,
        position: cut.position,
    })?;
    gnitz_note!("replication: bootstrapped at position {:#x}", cut.position);
    Ok(At {
        history: cut.history,
        after: cut.position,
        last: cut.position,
    })
}
