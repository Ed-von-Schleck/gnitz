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
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::time::{Duration, Instant};

use gnitz_core::{CATALOG_FAMILIES, ClientError, GnitzClient, ReplReply, ZSetBatch, block_on};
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
    /// Catalog rows of a bootstrap's snapshot, every family's: applied as the
    /// rows this server does not hold yet.
    Catalog(Vec<(SysFamily, Batch)>),
    /// Rows of a base table, from a bootstrap's snapshot, into the table the
    /// bootstrap created empty. Boxed: a batch carries its schema descriptor
    /// inline.
    Rows { tid: u64, rows: Box<Batch> },
    /// A push zone the primary committed at `at`: each member's base table
    /// and its rows.
    Push { at: (u64, u64), groups: Vec<(u64, Batch)> },
    /// A catalog zone the primary committed at `at`: each member's family and
    /// its rows.
    CatalogZone {
        at: (u64, u64),
        families: Vec<(SysFamily, Batch)>,
    },
    /// Everything through `position` of `history` is handed over.
    Reached { history: u64, position: u64 },
    /// The thread stopped following: why.
    Failed(String),
}

/// The thread's end of the queue to the master.
pub(super) struct Handoff {
    steps: SyncSender<Step>,
    /// Written after each step, read by the master's event loop.
    wake: OwnedFd,
    stopped: Arc<AtomicBool>,
}

impl Handoff {
    /// Queue `step`, waiting while the queue is full; [`Halt::Stopped`] once
    /// the master stopped following.
    fn send(&self, step: Step) -> Result<(), Halt> {
        self.steps.send(step).map_err(|_| Halt::Stopped)?;
        let one = 1u64.to_ne_bytes();
        // SAFETY: an 8-byte write to an eventfd this handoff owns.
        unsafe { libc::write(self.wake.as_raw_fd(), one.as_ptr().cast(), one.len()) };
        Ok(())
    }

    /// The master stopped following. The thread tests it where it sends
    /// nothing, as it connects again; a send learns it from the queue.
    fn stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }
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
    /// When the position was last recorded; `None` since a bootstrap began,
    /// so the position it ends at is recorded at once.
    recorded: Cell<Option<Instant>>,
    /// A push zone was applied since the position was last recorded.
    pushed: Cell<bool>,
    /// Held while a step is applied: PROMOTE waits the step in flight out.
    applying: AsyncRwLock,
    /// The master's end of the queue; dropped to stop the thread.
    steps: RefCell<Option<Receiver<Step>>>,
    wake: OwnedFd,
    stopped: Arc<AtomicBool>,
}

impl Follower {
    /// A follower of `target`, resuming from `at`, what its catalog recorded,
    /// and the thread's end of its queue.
    pub(super) fn new(target: String, at: Option<(u64, u64)>) -> std::io::Result<(Self, Handoff)> {
        // SAFETY: a plain syscall; the descriptor is owned below.
        let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC) };
        if fd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        // SAFETY: a fresh descriptor nothing else owns.
        let wake = unsafe { OwnedFd::from_raw_fd(fd) };
        let (tx, rx) = sync_channel(HANDOFF_DEPTH);
        let stopped = Arc::new(AtomicBool::new(false));
        let handoff = Handoff {
            steps: tx,
            wake: wake.try_clone()?,
            stopped: Arc::clone(&stopped),
        };
        let follower = Follower {
            target,
            standing: RefCell::new(Standing::Following),
            applied: Cell::new(at),
            moved: Level::default(),
            recorded: Cell::new(Some(Instant::now())),
            pushed: Cell::new(false),
            applying: AsyncRwLock::default(),
            steps: RefCell::new(Some(rx)),
            wake,
            stopped,
        };
        Ok((follower, handoff))
    }

    /// The refusal of a write until this server is promoted.
    pub(super) fn refusal(&self) -> Option<WireFault> {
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
            Standing::Promoted => return None,
        };
        Some(text.into())
    }

    /// The history and position applied through, `(0, 0)` before a bootstrap
    /// completed.
    pub(super) fn applied(&self) -> (u64, u64) {
        self.applied.get().unwrap_or_default()
    }

    fn advance(&self, at: Option<(u64, u64)>) {
        self.applied.set(at);
        self.moved.raise(self.moved.get() + 1);
    }

    /// Resolves once a bootstrap completed and the applied position is at or
    /// past `at`, or `until` passed.
    pub(super) async fn reached(&self, shared: &Shared, at: u64, until: Instant) {
        let reactor = shared.dispatcher.reactor();
        while !self.applied.get().is_some_and(|(_, p)| p >= at) && self.following() {
            if reactor.now() >= until {
                return;
            }
            let next = self.moved.get() + 1;
            let moved = std::future::poll_fn(|cx| self.moved.poll_reached(next, cx));
            let _ = crate::runtime::sync::select2(moved, reactor.sleep_until(until)).await;
        }
    }

    /// Stop following as `standing`: the queue goes, and the thread with it.
    /// Answers where it stood.
    fn stop(&self, standing: Standing) -> Standing {
        let was = self.standing.replace(standing);
        self.stopped.store(true, Ordering::Release);
        self.steps.borrow_mut().take();
        self.moved.raise(self.moved.get() + 1);
        was
    }

    /// Stop following, and take writes from here on, once the step in flight
    /// is applied. Answers why following had failed, if it had.
    pub(super) async fn promote(&self) -> Option<String> {
        let was = self.stop(Standing::Promoted);
        drop(self.applying.write().await);
        match was {
            Standing::Failed(why) => Some(why),
            _ => None,
        }
    }

    /// The position reached is worth a zone of its own: none was recorded
    /// since a bootstrap began, or a push zone or a new epoch of the primary's
    /// log moved it since the last one, a second or more ago.
    fn record_due(&self, recorded: Option<(u64, u64)>, (history, position): (u64, u64)) -> bool {
        let Some(at) = self.recorded.get() else { return true };
        let moved =
            self.pushed.get() || recorded.is_none_or(|(h, p)| h != history || word_epoch(p) != word_epoch(position));
        moved && at.elapsed() >= RECORD_EVERY
    }

    fn recorded_now(&self) {
        self.recorded.set(Some(Instant::now()));
        self.pushed.set(false);
    }

    pub(super) fn following(&self) -> bool {
        matches!(*self.standing.borrow(), Standing::Following)
    }

    pub(super) fn promoted(&self) -> bool {
        matches!(*self.standing.borrow(), Standing::Promoted)
    }
}

/// Start the replicator thread on `handoff`, and apply what it hands over
/// until following stops. Spawned once, at serve.
pub(super) async fn run(shared: &'static Shared, handoff: Handoff) {
    let follower = shared.follower.as_ref().expect("run on a follower");
    let target = follower.target.clone();
    let from = follower.applied.get();
    let spawned = std::thread::Builder::new()
        .name("replicator".into())
        .spawn(move || replicate(&target, &handoff, from));
    if let Err(e) = spawned {
        gnitz_error!("replication: the replicator thread did not start: {e}");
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
            let next = follower.steps.borrow().as_ref().and_then(|rx| rx.try_recv().ok());
            let Some(step) = next else { break };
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
            let drops = rows.iter().any(|&(family, _)| family != SysFamily::Sequence);
            ddl::apply_replicated(shared, rows, None).await?;
            follower.advance(None);
            follower.recorded.set(None);
            if drops {
                shared.committer.checkpoint().await;
            }
            gnitz_note!("replication: bootstrap from {}", follower.target);
        }
        Step::Catalog(families) => {
            let groups = {
                let cat = shared.cat();
                families
                    .into_iter()
                    .map(|(family, rows)| (family, cat.missing_rows(family, rows)))
                    .collect()
            };
            ddl::apply_replicated(shared, groups, None).await?;
        }
        // Distinct keys at weight 1 into a table the bootstrap created empty,
        // its pages each laid out before the next is committed.
        Step::Rows { tid, rows } => commit(shared, vec![(tid, *rows)], PkRule::Fresh).await?,
        Step::Push { at, groups } => {
            commit(shared, groups, PkRule::Enforce).await?;
            follower.pushed.set(true);
            if FOLLOWER_ABORT.at("push") {
                std::process::abort();
            }
            follower.advance(Some(at));
        }
        Step::CatalogZone { at, families } => {
            ddl::apply_replicated(shared, families, Some(at)).await?;
            follower.recorded_now();
            if FOLLOWER_ABORT.at("catalog") {
                std::process::abort();
            }
            follower.advance(Some(at));
        }
        Step::Reached { history, position } => {
            follower.advance(Some((history, position)));
            if follower.record_due(shared.cat().followed(), (history, position)) {
                ddl::apply_replicated(shared, Vec::new(), Some((history, position))).await?;
                follower.recorded_now();
                if FOLLOWER_ABORT.at("record") {
                    std::process::abort();
                }
            }
        }
        Step::Failed(why) => return Err(why.into()),
    }
    Ok(())
}

/// Commit `families` as one write under `rule`, each family's rows checked
/// against its table's layout.
async fn commit(shared: &Shared, families: Vec<(u64, Batch)>, rule: PkRule) -> Result<(), WireFault> {
    let mut write = Vec::with_capacity(families.len());
    {
        let cat = shared.cat();
        for (tid, rows) in families {
            let relation = cat
                .registry
                .relation(tid)
                .ok_or_else(|| format!("replicated rows of relation {tid}, which this server does not hold"))?;
            if !relation.kind().is_base_table() {
                return Err(format!("replicated rows of relation {tid}, which is no base table").into());
            }
            if *rows.schema() != relation.schema() {
                return Err(format!("replicated rows of relation {tid} under another layout").into());
            }
            let mut family = TxnFamily::new(tid, WireConflictMode::Update, FamilyRows::Built(rows));
            family.pk_rule = rule;
            write.push(family);
        }
    }
    if write.is_empty() {
        return Ok(());
    }
    // Pipelined: the next step waits on this write's layout, not on its
    // fdatasync, so the committer lays it out without waiting the one in
    // flight out.
    shared
        .committer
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

/// The thread's whole life: connect, bootstrap where there is no position,
/// then poll; connect again after a lost connection, bootstrap again after an
/// expired position.
fn replicate(target: &str, handoff: &Handoff, mut at: Option<(u64, u64)>) {
    let mut backoff = Duration::from_millis(100);
    while !handoff.stopped() {
        let mut client = match GnitzClient::connect(target) {
            Ok(client) => client,
            Err(e) => {
                gnitz_warn!("replication: connecting to {target} failed: {e}; retrying");
                std::thread::sleep(backoff);
                backoff = (backoff * 2).min(Duration::from_secs(5));
                continue;
            }
        };
        backoff = Duration::from_millis(100);
        gnitz_info!("replication: connected to {target}");
        loop {
            let round = match at {
                None => bootstrap(&mut client, handoff),
                Some((history, position)) => poll(&mut client, handoff, history, position),
            };
            match round {
                Ok(next) => at = Some(next),
                Err(Halt::Expired) => {
                    gnitz_note!("replication: {target} no longer holds this server's position; bootstrapping");
                    at = None;
                }
                Err(Halt::Lost(e)) => {
                    gnitz_warn!("replication: the connection to {target} ended: {e}; reconnecting");
                    break;
                }
                Err(Halt::Failed(why)) => {
                    let _ = handoff.send(Step::Failed(why));
                    return;
                }
                Err(Halt::Stopped) => return,
            }
        }
    }
}

/// One poll: hand over every zone it answers, then the position reached.
fn poll(client: &mut GnitzClient, handoff: &Handoff, history: u64, after: u64) -> Result<(u64, u64), Halt> {
    let request = ReplPoll {
        history,
        after,
        wait_ms: POLL_WAIT.as_millis() as u64,
        budget: POLL_BUDGET,
    };
    let ReplReply { zones, reached } = block_on(client.repl_poll(request))?;
    for zone in zones {
        let at = (history, zone.position);
        let (mut families, mut groups) = (Vec::new(), Vec::new());
        for group in zone.groups {
            let rows = group.rows.into_batch();
            match SysFamily::from_id(group.target) {
                Some(family) => families.push((family, rows)),
                None => groups.push((group.target, rows)),
            }
        }
        let step = match (families.is_empty(), groups.is_empty()) {
            (false, false) => return Err(Halt::Failed("a replicated zone mixing pushes and catalog rows".into())),
            (false, true) => Step::CatalogZone { at, families },
            (true, _) => Step::Push { at, groups },
        };
        handoff.send(step)?;
    }
    if reached != after {
        handoff.send(Step::Reached { history, position: reached })?;
    }
    Ok((history, reached))
}

/// Read the primary's whole database at a durable point and hand it over:
/// the reset, the tables, their rows, the views and indexes, the position.
fn bootstrap(client: &mut GnitzClient, handoff: &Handoff) -> Result<(u64, u64), Halt> {
    let cut = block_on(client.repl_open())?;
    handoff.send(Step::Reset)?;
    let mut families: Vec<(SysFamily, ZSetBatch)> = Vec::with_capacity(SysFamily::ALL.len());
    for family in SysFamily::ALL {
        families.push((family, block_on(client.snapshot_family(cut.snapshot, family))?));
    }
    let catalog = gnitz_core::Catalog::decode(CATALOG_FAMILIES.map(|wanted| {
        let (_, rows) = families
            .iter()
            .find(|(family, _)| *family == wanted)
            .expect("every family is read");
        rows
    }))
    .map_err(|e| Halt::Failed(e.to_string()))?;
    let families: Vec<(SysFamily, Batch)> = (families.into_iter())
        .map(|(family, rows)| (family, rows.into_batch()))
        .collect();
    // A view's own rows — it, its chain's segments, their columns and
    // circuits — and every index wait for its sources' rows, so each view is
    // filled once, by its backfill.
    let views: rustc_hash::FxHashSet<u64> = (families.iter())
        .filter(|(family, _)| *family == SysFamily::View)
        .flat_map(|(_, rows)| (0..rows.len()).map(|i| gnitz_wire::sys_leading_id(rows.get_pk_bytes(i))))
        .collect();
    let (mut tables, mut later) = (Vec::new(), Vec::new());
    for (family, rows) in families {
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
    handoff.send(Step::Catalog(tables))?;
    for rel in catalog.relations.iter().filter(|rel| rel.class() == RelClass::Table) {
        let schema = rel.stored_schema().map_err(Halt::Failed)?;
        block_on(
            client.snapshot_read(cut.snapshot, rel.id, &schema, gnitz_core::DEFAULT_PAGE_ROWS, |batch| {
                if batch.is_empty() {
                    return Ok(());
                }
                handoff.send(Step::Rows {
                    tid: rel.id,
                    rows: Box::new(batch.into_batch()),
                })
            }),
        )?;
    }
    handoff.send(Step::Catalog(later))?;
    block_on(client.snapshot_close(cut.snapshot))?;
    handoff.send(Step::Reached {
        history: cut.history,
        position: cut.position,
    })?;
    gnitz_note!("replication: bootstrapped at position {:#x}", cut.position);
    Ok((cut.history, cut.position))
}
