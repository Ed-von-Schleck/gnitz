//! A follower: the replicator thread, which reads the primary on a blocking
//! client outside the event loop, and the master task that applies the
//! [`Step`]s it hands over.
//!
//! A push zone is applied through the committer under the enforced PK rule, so
//! applying a suffix of push zones again changes nothing; a catalog zone
//! records the position in the same zone. The position reached through push
//! zones is recorded at most about once a second, and only once a push zone
//! or a new epoch of the primary's log moved it.

use std::cell::{Cell, RefCell};
use std::os::fd::{AsFd, AsRawFd, FromRawFd, OwnedFd};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{SyncSender, sync_channel};
use std::time::{Duration, Instant};

use gnitz_core::{CATALOG_FAMILIES, ClientError, GnitzClient, ReplReply, block_on};
use gnitz_foundation::fault::Stage;
use gnitz_foundation::{gnitz_error, gnitz_info, gnitz_note, gnitz_warn};
use gnitz_store::relation::PkRule;
use gnitz_wire::repl::ReplPoll;
use gnitz_wire::{RelClass, WireConflictMode, WireFault, WireStatus};
use gnitz_zset::repr::Batch;
use smallvec::SmallVec;

use super::family::{FamilyRows, TxnFamily};
use super::write::HeldTables;
use super::{Shared, ddl};
use crate::catalog::SysFamily;
use crate::runtime::sal::word_epoch;
use crate::runtime::sync::{AsyncRwLock, Level};

/// `GNITZ_INJECT_FOLLOWER_ABORT=<stage>`: abort the follower once it applied a
/// push zone (`push`), a catalog zone (`catalog`), or recorded its position
/// (`record`), as a crash right after would.
static FOLLOWER_ABORT: Stage = Stage::new("GNITZ_INJECT_FOLLOWER_ABORT", &["push", "catalog", "record"]);

/// Steps queued before the thread waits for the master.
const HANDOFF_DEPTH: usize = 16;

/// How long the primary holds a poll while it has nothing to send.
const POLL_WAIT: Duration = Duration::from_millis(500);

/// The rows one poll asks for at most: one zone more, whatever its size.
const POLL_BUDGET: u64 = 16 << 20;

/// How often the position reached through push zones is recorded.
const RECORD_EVERY: Duration = Duration::from_secs(1);

/// What the thread hands the master, in the order it is to be applied.
enum Step {
    /// A bootstrap begins: drop every schema, relation and index, forget the
    /// position, and checkpoint so no dropped relation's directory outlives
    /// it.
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
    /// PROMOTE ended following: it takes writes.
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
    /// When the position was last recorded in a zone of its own.
    recorded: Cell<Instant>,
    /// Rows were committed since.
    pushed: Cell<bool>,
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
    /// A follower of `target`, resuming from `at`, what its catalog recorded.
    pub(super) fn new(target: String, at: Option<(u64, u64)>) -> Self {
        // SAFETY: a plain syscall.
        let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC) };
        if fd < 0 {
            gnitz_fatal_abort!("eventfd failed: {}", std::io::Error::last_os_error());
        }
        Follower {
            target,
            standing: RefCell::new(Standing::Following),
            applied: Cell::new(at),
            moved: Level::default(),
            recorded: Cell::new(Instant::now()),
            pushed: Cell::new(false),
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

    /// Stop following, and take writes from here on, once the step in flight
    /// is applied.
    pub(super) async fn promote(&self) {
        if let Standing::Failed(why) = self.stop(Standing::Promoted) {
            gnitz_note!("replication: promoted after following failed: {why}");
        }
        drop(self.applying.write().await);
    }

    fn following(&self) -> bool {
        matches!(*self.standing.borrow(), Standing::Following)
    }

    pub(super) fn promoted(&self) -> bool {
        matches!(*self.standing.borrow(), Standing::Promoted)
    }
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

/// Apply one step.
async fn apply(shared: &Shared, follower: &Follower, step: Step) -> Result<(), WireFault> {
    match step {
        Step::Reset => {
            let rows = shared.cat().reset_rows();
            ddl::apply_replicated(shared, rows, None).await?;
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
            ddl::apply_replicated(shared, families, at).await?;
            if let Some(at) = at {
                // The zone recorded its own position.
                follower.recorded.set(Instant::now());
                follower.pushed.set(false);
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
            commit(shared, tables, rule).await?;
            follower.pushed.set(true);
            if let Some(at) = at {
                if FOLLOWER_ABORT.at("push") {
                    std::process::abort();
                }
                follower.advance(Some(at));
            }
        }
        Step::Reached { history, position } => {
            follower.advance(Some((history, position)));
            // At once where no position is recorded, as a bootstrap ends.
            let due = shared.cat().followed().is_none_or(|(h, p)| {
                (follower.pushed.get() || h != history || word_epoch(p) != word_epoch(position))
                    && follower.recorded.get().elapsed() >= RECORD_EVERY
            });
            if due {
                ddl::apply_replicated(shared, Vec::new(), Some((history, position))).await?;
                follower.recorded.set(Instant::now());
                follower.pushed.set(false);
                if FOLLOWER_ABORT.at("record") {
                    std::process::abort();
                }
            }
        }
        Step::Failed(why) => return Err(why.into()),
    }
    Ok(())
}

/// Commit `tables` as one write under `rule`, each table's rows checked
/// against its layout.
async fn commit(shared: &Shared, tables: Vec<(u64, Batch)>, rule: PkRule) -> Result<(), WireFault> {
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
        .write(write, HeldTables::Shared(SmallVec::new()), true)
        .await
        .map(drop)
}

// ---------------------------------------------------------------------------
// The replicator thread
// ---------------------------------------------------------------------------

/// Why one round of the thread ended.
enum Halt {
    /// The primary no longer holds the position: bootstrap again.
    Expired,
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
            ClientError::Refused(f) => Halt::Failed(f.text),
            ClientError::Protocol(_) | ClientError::ConnectionLost(_) | ClientError::Closed => Halt::Lost(e),
            other => Halt::Failed(other.to_string()),
        }
    }
}

/// The thread's whole life, a round at a time: connect, bootstrap where there
/// is no position, then poll; connect again after a lost connection,
/// bootstrap again after an expired position.
fn replicate(target: &str, handoff: &Handoff, mut at: Option<(u64, u64)>) {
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
            Some((history, position)) => poll(client, handoff, history, position),
        };
        match round {
            Ok(next) => {
                if at != Some(next) {
                    let (history, position) = next;
                    if handoff.send(Step::Reached { history, position }).is_err() {
                        return;
                    }
                }
                at = Some(next);
            }
            Err(Halt::Expired) => {
                gnitz_note!("replication: {target} no longer holds this server's position; bootstrapping");
                at = None;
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

/// One poll: hand over every zone it answers; answers the position reached.
fn poll(client: &mut GnitzClient, handoff: &Handoff, history: u64, after: u64) -> Result<(u64, u64), Halt> {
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
    }
    Ok((history, reached))
}

/// Read the primary's whole database at a durable point and hand it over:
/// the reset, the tables, their rows, the views and indexes; answers the
/// position it was read at.
fn bootstrap(client: &mut GnitzClient, handoff: &Handoff) -> Result<(u64, u64), Halt> {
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
    gnitz_note!("replication: bootstrapped at position {:#x}", cut.position);
    Ok((cut.history, cut.position))
}
