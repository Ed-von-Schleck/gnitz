//! Mirroring: the store a client reads a local copy of a view through, and the
//! reconciliation that keeps that copy current.
//!
//! [`MirrorStore`] is the copy: its lifecycle and one read. Everything that
//! resolves a name, drives the feed or classifies a failure is
//! [`GnitzClient`]'s — its mirror methods and the reconciliation below — and
//! so is delegating the reads the copy does not hold.
//!
//! **The trait is declared here so a client can hold a copy without linking an
//! engine.** Every signature is a `gnitz-core` type or a primitive, and
//! `gnitz-mirror` is the one implementor: a host that mirrors takes that crate
//! and its Linux-only engine, and a host that only reads remotely takes neither.
//!
//! # What a mirrored read promises
//!
//! **Freshness.** It answers at the copy's cursor round, which only a poll
//! moves, and a local read never polls. So under [`MirrorReads::LastPoll`] a
//! copy is not read-your-own-writes; under [`MirrorReads::OwnWrites`] a copy no
//! poll has brought past the writes this client sent that may change it
//! answers no read, and a read of it is delegated — refused for an alias,
//! which nothing upstream holds. Either way two mirrored views can sit at
//! different rounds — a read spanning both is no consistent cut. A relation the copy does not hold is
//! delegated upstream and keeps every guarantee a server read has.
//!
//! **Cost.** Each index the view had at its last resolve is a further local
//! store, maintained on every applied delta.
//!
//! # Aliases
//!
//! A copy may hold a [`Subscription`] instead of a whole view: what a planner's
//! spec keeps of it, under a name of the client's own schema. This file moves
//! such a copy exactly as it moves any other and compiles nothing: where a
//! view's registration is derived by resolving its name, an alias's is by
//! calling the [`Planner`] it was mirrored with.

use std::collections::{BTreeMap, HashMap};
use std::future::poll_fn;
use std::sync::{Arc, Mutex};

use crate::client::GnitzClient;
use crate::connection::{DeltaPoll, RawBlock, RelDescriptor, ScanReply, Session};
use crate::error::ClientError;
use crate::host::{BoxFut, Host, Pending, Sent, offload};
use crate::{RelName, Schema, ZSetBatch};
use gnitz_foundation::sync::lock;
use gnitz_wire::Target;
use gnitz_wire::multi_frame::{DeltaCursor, DeltaPollItem, SubId};
use gnitz_wire::{RelClass, ViewTabRow, WireStatus};

// ---------------------------------------------------------------------------
// The store
// ---------------------------------------------------------------------------

/// The local copy a [`GnitzClient`] reads through, and everything a client does
/// to one. Implemented once, by `gnitz_mirror::Mirror`.
///
/// An implementor answers questions about the copy it holds and never about a
/// connection, a statement or a plan — the client owns those, and the reads this
/// trait cannot answer are delegated by the client, not by the store.
///
/// `Send`, because the client runs its disk work where its host lets work
/// block, which may be another thread. Not `Sync`: one call runs at a time.
///
/// Every `Err` is the local engine's refusal or failure: a storage fault, a
/// registration the registry rejected, a read the spec could not express.
pub trait MirrorStore: Send {
    /// Register `desc.tid` as `name`, with `desc`'s schema and indexes,
    /// retracting whatever the store held at that id as another relation, or
    /// under that name at another id. A registration that already stands as
    /// given is left as it is.
    fn register(&mut self, name: &RelName, desc: &RelDescriptor) -> Result<(), String>;

    /// Retract `tid`: its cursor, its rows, its record and its directory.
    /// Idempotent, and a `tid` the store does not hold is `Ok(())`. On `Err` the
    /// store no longer holds it, and a later open may find it at its last
    /// checkpoint.
    fn forget(&mut self, tid: u64) -> Result<(), String>;

    /// Register `desc.tid` as `name`, as [`Self::register`] does, then erase its
    /// copy and open it for the view's whole value. Until a [`Self::fill`] seals
    /// it, it holds no cursor, so [`Self::cursor_of`] gates every read of it out.
    fn refill(&mut self, name: &RelName, desc: &RelDescriptor) -> Result<(), String>;

    /// Add `blocks` of the value to the copy [`Self::refill`] opened. At
    /// `Some(cursor)` the blocks filled so far and these are `tid`'s whole value
    /// at that cursor, and the copy answers at it. A block that fails erases the
    /// copy and ends the refill: no further block or seal is taken until the
    /// next refill.
    fn fill(&mut self, tid: u64, blocks: &[&[u8]], sealed_at: Option<DeltaCursor>) -> Result<(), String>;

    /// Apply `blocks`, the view's deltas after the copy's cursor, and advance it to
    /// `next`. Refused for a copy holding no cursor. May touch the disk when
    /// `blocks` is non-empty; with no blocks it touches no disk, since the
    /// client calls it on its own thread, and with no blocks to the cursor the
    /// copy holds it changes nothing.
    fn advance(&mut self, tid: u64, blocks: &[&[u8]], next: DeltaCursor) -> Result<(), String>;

    /// Run `spec` against `tid`'s copy, replying under `reply_schema`; refused
    /// as the server refuses the same read.
    fn scan_spec(
        &mut self,
        tid: u64,
        spec: gnitz_wire::ReadSpec,
        reply_schema: &Arc<Schema>,
    ) -> Result<ZSetBatch, gnitz_wire::WireFault>;

    /// The round `tid`'s copy answers at, and by its presence that the copy is
    /// valid at all — the store half of the readability gate.
    fn cursor_of(&self, tid: u64) -> Option<DeltaCursor>;

    /// Make every copy and its cursor durable.
    fn checkpoint(&mut self) -> Result<(), String>;
}

/// What a read answered off a copy reflects, chosen when the store is
/// attached.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MirrorReads {
    /// The copy as its last poll left it.
    LastPoll,
    /// Every write this client sent on its connection before the read that
    /// may change the copy: a DDL, or a push or push transaction writing a
    /// table the view reads or one a delete cascades from into those. A copy
    /// no delta read or sync sent since has carried them answers no read
    /// until a poll does, and a sync is not held while such a copy is
    /// subscribed.
    OwnWrites,
}

// ---------------------------------------------------------------------------
// What a poll reports
// ---------------------------------------------------------------------------

/// What one view's poll did.
#[derive(Debug)]
pub struct PollOutcome {
    /// The relation's server id, which a recreated view moves — so this is the
    /// id the view is mirrored under *after* the call, not the one it went in
    /// with.
    pub view_id: u64,
    /// The round this view now answers at, as
    /// [`GnitzClient::cursor_of`] tells it; `None` while it answers no read.
    pub cursor: Option<DeltaCursor>,
    pub result: PollResult,
}

/// Which of the three things a poll of one view did.
#[derive(Debug)]
pub enum PollResult {
    /// Deltas were applied to the copy that was already there.
    Advanced,
    /// The copy was discarded and re-read whole, so anything derived from its
    /// previous contents is stale in a way no delta explains. **A discontinuity
    /// every subscriber has to react to**, and no cursor carries it: an
    /// expiry-driven reseed inside one boot keeps the tag and moves the tick
    /// forward, which is exactly what an ordinary advance looks like.
    Reseeded,
    /// This view's poll failed and the others went on.
    /// [`GnitzClient::forget_view`] at [`PollOutcome::view_id`] ends a failure
    /// that repeats.
    Failed(ClientError),
}

impl PollResult {
    /// Whether the copy was re-read whole — what a host branches on.
    pub fn reseeded(&self) -> bool {
        matches!(self, PollResult::Reseeded)
    }
}

// ---------------------------------------------------------------------------
// The client's half
// ---------------------------------------------------------------------------

/// One mirrored view, as the client tracks it: what to derive its registration
/// from again, and the descriptor its reads and polls are answered under.
#[derive(Clone)]
struct MirroredView {
    name: RelName,
    /// The descriptor handed back verbatim to every local resolve: the one
    /// registration resolved upstream, or an alias's own — a local id, and its
    /// subscription's reply schema and indexes. The schema is the client-side
    /// one, hidden columns included, which keeps `pk_stride` right for a view
    /// whose physical PK is a synthetic hidden column.
    desc: Arc<RelDescriptor>,
    /// The view a delta read names, under the token it was resolved at.
    upstream: Target,
    /// The encoded `ReadSpec` every delta read carries: the view whole, or an
    /// alias's subscription.
    spec: Vec<u8>,
    /// What compiles an alias's subscription again; `None` for a view, which
    /// is resolved by `name`.
    plan: Option<Planner>,
    /// Once a delta read or sync on this connection has brought the copy up
    /// to date for what this registration reads, the requests the connection
    /// had sent before the newest such read, whose writes the copy holds;
    /// `None` until then, and the copy answers no read.
    synced: Option<u64>,
    /// How the next poll moves its copy.
    link: Link,
    /// Whether its copy was read whole and no caller has been handed the
    /// [`PollResult::Reseeded`] yet. Cleared only by [`MirrorState::report`],
    /// so an interrupt that discards a report re-announces it next poll; set
    /// again for one in a [`crate::Delivery`] dropped untaken.
    owed_reseed: bool,
}

impl MirroredView {
    /// Whether the copy is synced past what `reads` asks of it on `session`:
    /// under [`MirrorReads::OwnWrites`], past every write of `session`'s that
    /// may change it.
    fn current(&self, reads: MirrorReads, session: &Session) -> bool {
        let floor = match reads {
            MirrorReads::LastPoll => 0,
            MirrorReads::OwnWrites => session.written_into(&self.desc.reach),
        };
        self.synced.is_some_and(|synced| synced >= floor)
    }
}

/// How a poll moves a mirrored view's copy. A copy that keeps answering at its
/// old cursor after its feed failed is `Failed` and still synced, so this is
/// no measure of whether the copy answers reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Link {
    /// By a delta read, which the next sync is not held up for.
    Due,
    /// By a delta read, after the last one failed; a sync waits as asked.
    Failed,
    /// By the trains pushed for this connection's subscription, by the id it
    /// was asked for under; no delta read may. A sync names it to the server
    /// from here, so leaving this state is what ends the subscription.
    Subscribed(SubId),
}

/// A view read under a spec, as a planner compiled it — what
/// [`GnitzClient::mirror_subscription`] mirrors under an alias.
#[derive(Clone, Debug)]
pub struct Subscription {
    /// The view read, as the server described it.
    pub upstream: Arc<RelDescriptor>,
    /// The encoded `ReadSpec` every delta read of the view carries.
    pub spec: Vec<u8>,
    /// The spec's reply schema, which is the alias's.
    pub schema: Arc<Schema>,
    /// The view's indexes whose columns the spec keeps, over `schema`'s
    /// numbering. Each is a local store over the alias's own rows.
    pub indexes: Vec<gnitz_wire::RelIndex>,
}

/// Compiles an alias's [`Subscription`] against what the connection holds now.
/// A poll may call it again.
pub type Planner =
    Arc<dyn for<'a> Fn(&'a mut GnitzClient) -> BoxFut<'a, Result<Subscription, ClientError>> + Send + Sync>;

/// The store, shared with the job a client's host runs its disk work on. A
/// lock is contended only by the job of a call its caller abandoned, which the
/// next call waits out. Its poison — a call panicked under the lock — is the
/// one source of [`ClientError::MirrorPoisoned`]: a torn store answers no read
/// and publishes nothing.
type Store = Arc<Mutex<dyn MirrorStore>>;

/// Refused as a poisoned `store` is.
fn refusal(store: &Store) -> Result<(), ClientError> {
    match store.is_poisoned() {
        true => Err(ClientError::MirrorPoisoned),
        false => Ok(()),
    }
}

/// `work` on `store`, in place — a cursor move or a local read, so a mirrored
/// read costs no dispatch; work that writes the disk goes through [`run`].
/// Refused as [`refusal`] is; the store's own failure is
/// [`ClientError::Mirror`].
fn with<R>(store: &Store, work: impl FnOnce(&mut dyn MirrorStore) -> Result<R, String>) -> Result<R, ClientError> {
    let mut store = store.lock().map_err(|_| ClientError::MirrorPoisoned)?;
    work(&mut *store).map_err(ClientError::Mirror)
}

/// [`with`], run where `host` lets work block, since `work` may touch the
/// disk. The outer `Err` is the job's, the inner the store's.
async fn run<R: Send + 'static>(
    store: &Store,
    host: &mut dyn Host,
    work: impl FnOnce(&mut dyn MirrorStore) -> Result<R, String> + Send + 'static,
) -> Result<Result<R, ClientError>, ClientError> {
    let store = Arc::clone(store);
    offload(host, move || with(&store, work)).await
}

/// Everything a mirroring client holds beyond a plain one.
pub(crate) struct MirrorState {
    store: Store,
    /// The client's registrations — the poll's work list, and what
    /// [`GnitzClient::cursor_of`] reports a round for. Survives a
    /// [`GnitzClient::reconnect`].
    views: HashMap<u64, MirroredView>,
    /// What a read answered off a copy reflects.
    reads: MirrorReads,
}

/// One copy's train: its id, the subscription it came by, its blocks and the
/// cursor past them.
type Train = (u64, SubId, Vec<RawBlock>, DeltaCursor);

impl MirrorState {
    /// Advance each copy of `trains` by its train, and keep each one it
    /// advances subscribed, synced with the writes of the first `carried`
    /// requests: from here it answers reads. Answers each, in train order,
    /// with how its ingest went.
    async fn advance(
        &mut self,
        host: &mut dyn Host,
        trains: Vec<Train>,
        carried: u64,
    ) -> Result<Vec<(u64, Result<(), ClientError>)>, ClientError> {
        // A cursor move touches no disk, so it runs on the client's thread.
        let quiet = trains.iter().all(|(_, _, blocks, _)| blocks.is_empty());
        let store = Arc::clone(&self.store);
        let apply = move || -> Vec<_> {
            let one = |(tid, id, blocks, next): Train| {
                let blocks: Vec<&[u8]> = blocks.iter().map(RawBlock::bytes).collect();
                (tid, id, with(&store, |s| s.advance(tid, &blocks, next)))
            };
            trains.into_iter().map(one).collect()
        };
        let advanced = if quiet { apply() } else { offload(host, apply).await? };
        let subscribe = |(tid, id, advanced): (u64, SubId, Result<(), ClientError>)| {
            if advanced.is_ok()
                && let Some(view) = self.views.get_mut(&tid)
            {
                view.link = Link::Subscribed(id);
                view.synced = view.synced.max(Some(carried));
            }
            (tid, advanced)
        };
        Ok(advanced.into_iter().map(subscribe).collect())
    }

    /// The connection was replaced: no copy answers a read until it is synced
    /// on the new one.
    pub(crate) fn connection_replaced(&mut self) {
        for v in self.views.values_mut() {
            v.synced = None;
            v.link = Link::Due;
        }
    }

    /// The round a read of `table_id` is answered at off its copy in `store`,
    /// this state's own, on `session`; `None` for a read delegated upstream.
    /// A copy answers once [`MirroredView::current`]. An alias's copy that does not
    /// answer refuses the read, as nothing upstream holds an alias.
    fn read_at(
        &self,
        store: &dyn MirrorStore,
        table_id: u64,
        session: &Session,
    ) -> Result<Option<DeltaCursor>, ClientError> {
        let Some(view) = self.views.get(&table_id) else {
            return Ok(None);
        };
        match store.cursor_of(table_id).filter(|_| view.current(self.reads, session)) {
            None if view.plan.is_some() => Err(ClientError::MirrorBehind(view.name.clone())),
            at => Ok(at),
        }
    }

    /// One entry for each view of `done` still registered, for a caller that is
    /// about to be handed it.
    fn report(&mut self, session: &Session, done: BTreeMap<u64, Result<(), ClientError>>) -> Vec<PollOutcome> {
        let MirrorState { store, views, reads, .. } = self;
        let store = lock(store);
        done.into_iter()
            .filter_map(|(view_id, synced)| {
                let view = views.get_mut(&view_id)?;
                Some(PollOutcome {
                    view_id,
                    cursor: store.cursor_of(view_id).filter(|_| view.current(*reads, session)),
                    result: match synced {
                        Err(e) => PollResult::Failed(e),
                        Ok(()) if std::mem::take(&mut view.owed_reseed) => PollResult::Reseeded,
                        Ok(()) => PollResult::Advanced,
                    },
                })
            })
            .collect()
    }
}

// ---------------------------------------------------------------------------
// The reconciliation
// ---------------------------------------------------------------------------

/// Rounds one view is synced in before its refusal is the caller's to see.
const SETTLE_ATTEMPTS: usize = 4;

/// Refuse `what`, a relation of `class`, as one no copy can be fed from.
fn refuse_unfed(what: &str, class: RelClass) -> Result<(), ClientError> {
    Err(ClientError::from(match class {
        RelClass::FedView => return Ok(()),
        RelClass::Table | RelClass::Stream | RelClass::Catalog => {
            format!("{what} is a {}; only a view can be mirrored", class.noun())
        }
        RelClass::BoundedView => format!(
            "{what} is capacity-bounded, and a capacity and a feed \
             are refused together, so it carries no feed to subscribe to"
        ),
        RelClass::View => format!(
            "{what} keeps no delta feed; \
             create it WITH (delta = '<size>') to mirror it"
        ),
    }))
}

/// A mirror verb on a client that never attached a store. The message names no
/// method — each binding spells the attach differently.
fn no_mirror_store() -> ClientError {
    ClientError::from("this client mirrors nothing; attach a store before mirroring a view")
}

impl GnitzClient {
    fn mirror_state(&mut self) -> Result<&mut MirrorState, ClientError> {
        self.mirror.as_deref_mut().ok_or_else(no_mirror_store)
    }

    /// Derive `name`'s registration from what it reads upstream now — a view
    /// resolved, an alias planned — and bind it; the id it is mirrored under.
    /// Refused where no copy can be fed from what it reads.
    async fn bind_derived(&mut self, name: RelName, plan: Option<Planner>) -> Result<u64, ClientError> {
        let (upstream, desc, spec, what) = match &plan {
            None => {
                let upstream = self.resolve_relation(&name).await?;
                let spec = gnitz_wire::ReadSpec::all_rows(gnitz_wire::ReadBound::None).encode();
                (Arc::clone(&upstream), upstream, spec, format!("'{name}'"))
            }
            Some(plan) => {
                let Subscription { upstream, spec, schema, indexes } = plan(self).await?;
                let desc = Arc::new(RelDescriptor {
                    // Outside the server's id space, and the same at every reopen.
                    tid: 1 << 63 | gnitz_wire::checksum(name.name().as_bytes()) >> 1,
                    class: RelClass::FedView,
                    pk_repeats: upstream.pk_repeats,
                    serial: false,
                    schema,
                    indexes,
                    reach: upstream.reach.clone(),
                    token: 0,
                });
                (upstream, desc, spec, format!("what '{name}' reads"))
            }
        };
        refuse_unfed(&what, upstream.class)?;
        self.bind(MirroredView {
            name,
            desc,
            upstream: Target::from(&*upstream),
            spec,
            plan,
            synced: None,
            link: Link::Due,
            owed_reseed: false,
        })
        .await
    }

    /// Record `entry` as mirrored, under its descriptor's id, which is returned.
    async fn bind(&mut self, mut entry: MirroredView) -> Result<u64, ClientError> {
        let tid = entry.desc.tid;
        let store = Arc::clone(&self.mirror_state()?.store);
        let (rel, registered) = (entry.name.clone(), Arc::clone(&entry.desc));
        run(&store, &mut *self.host, move |s| s.register(&rel, &registered)).await??;
        let views = &mut self.mirror_state()?.views;
        let held = views.get(&tid);
        // A registration that reads the same rows of the same view keeps its
        // copy's standing.
        let same = |held: &MirroredView| held.upstream.tid == entry.upstream.tid && held.spec == entry.spec;
        entry.synced = held.filter(|held| same(held)).and_then(|held| held.synced);
        entry.owed_reseed |= held.is_some_and(|held| held.owed_reseed);
        // One registration per name, and one at an id; a subscription outlives
        // only a rename, which carries it.
        views.retain(|_, v| v.name != entry.name);
        views.insert(tid, entry);
        Ok(tid)
    }

    /// Mirror `name` and bring its copy up to date.
    async fn mirror_as(&mut self, name: RelName, plan: Option<Planner>) -> Result<PollOutcome, ClientError> {
        // Refused before a round trip finds the store poisoned.
        refusal(&self.mirror_state()?.store)?;
        let tid = self.bind_derived(name, plan).await?;
        let done = self.settle([tid]).await?;
        let out = (self.mirror.as_deref_mut().ok_or_else(no_mirror_store)?)
            .report(&self.session, done)
            .pop();
        let out = out.expect("the view settled is registered");
        match out.result {
            PollResult::Failed(e) => Err(e),
            _ => Ok(out),
        }
    }

    /// Bring every view of `tids` up to date and subscribed, each by a delta
    /// read and then the recovery its refusal names: a registration derived
    /// again, or a copy read whole. Returns how each view's
    /// last sync went, under the id it ended up mirrored at.
    async fn settle(
        &mut self,
        tids: impl IntoIterator<Item = u64>,
    ) -> Result<BTreeMap<u64, Result<(), ClientError>>, ClientError> {
        let mut pending: Vec<u64> = tids.into_iter().collect();
        let mut done = BTreeMap::new();
        // The views whose cursor the feed no longer continues.
        let mut expired = Vec::new();
        for attempt in 1..=SETTLE_ATTEMPTS {
            if pending.is_empty() {
                break;
            }
            let synced = self.read_copies(&pending, &expired).await?;
            pending.clear();
            for (tid, result) in synced {
                let recovered = match result {
                    Ok(()) => {
                        done.insert(tid, Ok(()));
                        continue;
                    }
                    Err(e) if attempt == SETTLE_ATTEMPTS => Err(e),
                    // The registration no longer resolves as it was derived.
                    Err(e) if e.status() == Some(WireStatus::StaleCatalog) => {
                        let view = &self.mirror_state()?.views[&tid];
                        let (name, plan) = (view.name.clone(), view.plan.clone());
                        self.bind_derived(name, plan).await
                    }
                    // The cursor does not continue: the view is read whole.
                    Err(e) if e.status() == Some(WireStatus::DeltaExpired) => {
                        expired.push(tid);
                        Ok(tid)
                    }
                    Err(e) => Err(e),
                };
                match recovered {
                    Ok(now) if pending.contains(&now) => {}
                    Ok(now) => pending.push(now),
                    Err(e @ ClientError::Interrupted(_)) => return Err(e),
                    Err(e) => {
                        if let Some(v) = self.mirror_state()?.views.get_mut(&tid) {
                            v.link = Link::Failed;
                        }
                        done.insert(tid, Err(e));
                    }
                }
            }
        }
        Ok(done)
    }

    /// One delta read of each view of `tids`, which keeps each one it brings
    /// up to date subscribed: a copy is advanced from its cursor, and one that
    /// holds none, or is one of `whole`, replaced with the view's whole value.
    /// `Err` is the host's alone.
    async fn read_copies(
        &mut self,
        tids: &[u64],
        whole: &[u64],
    ) -> Result<Vec<(u64, Result<(), ClientError>)>, ClientError> {
        let GnitzClient { session, host, mirror, next_sub, .. } = self;
        let m = mirror.as_deref_mut().ok_or_else(no_mirror_store)?;
        let host = &mut **host;
        let before = session.requests_sent();
        let froms: Vec<Option<DeltaCursor>> = {
            let store = lock(&m.store);
            let from = |tid: &u64| store.cursor_of(*tid).filter(|_| !whole.contains(tid));
            tids.iter().map(from).collect()
        };
        let mut poll = {
            let item = |(tid, &from): (&u64, &Option<DeltaCursor>)| {
                let view = &m.views[tid];
                debug_assert!(
                    !matches!(view.link, Link::Subscribed(_)),
                    "a subscribed copy is moved by its trains alone"
                );
                DeltaPollItem {
                    view: view.upstream,
                    from,
                    reply_layout: view.desc.schema.layout().layout_digest(),
                    spec: &view.spec,
                }
            };
            let items: Vec<DeltaPollItem> = tids.iter().zip(&froms).map(item).collect();
            DeltaPoll::start(session, next_sub, &items)
        };
        let mut done = Vec::with_capacity(tids.len());
        // The trains that ended, applied together before the session reads on.
        // A copy holding a cursor takes its train whole, with the cursor past
        // it, in one advance: rows and cursor move together, so a read
        // abandoned mid-train reads again from a cursor none of its rows were
        // applied past. A copy read whole is unreadable until sealed and erased
        // by its next refill, so it takes each step's blocks as they come, and
        // its train is the move to the cursor it was sealed at.
        let mut due = Vec::new();
        for (&tid, &from) in tids.iter().zip(&froms) {
            // How a copy read whole took its last fill: the first fill erases
            // it, and what follows a block the store refused goes nowhere.
            let (mut train, mut filled) = (Vec::new(), None);
            let end = loop {
                let (read, end) = poll.take();
                let sealed_at = end.as_ref().and_then(|end| end.as_ref().ok()).map(|&(_, at)| at);
                if from.is_some() {
                    train.extend(read);
                } else if !matches!(filled, Some(Err(_))) && (sealed_at.is_some() || !read.is_empty()) {
                    // Owed from here: the job erases the copy whether or not this call
                    // lives to see it end.
                    let open = match filled {
                        Some(_) => None,
                        None => m.views.get_mut(&tid).map(|v| {
                            v.owed_reseed = true;
                            (v.name.clone(), Arc::clone(&v.desc))
                        }),
                    };
                    let fill = move |s: &mut dyn MirrorStore| {
                        if let Some((name, desc)) = open {
                            s.refill(&name, &desc)?;
                        }
                        let read: Vec<&[u8]> = read.iter().map(RawBlock::bytes).collect();
                        s.fill(tid, &read, sealed_at)
                    };
                    filled = Some(run(&m.store, host, fill).await?);
                }
                if let Some(end) = end {
                    break end;
                }
                done.extend(m.advance(host, std::mem::take(&mut due), before).await?);
                poll_fn(|cx| poll.turn(host, cx)).await?;
            };
            match (filled, end) {
                (Some(Err(e)), _) | (_, Err(e)) => done.push((tid, Err(e))),
                (_, Ok((id, next))) => due.push((tid, id, train, next)),
            }
        }
        done.extend(m.advance(host, due, before).await?);
        Ok(done)
    }
}

// ---------------------------------------------------------------------------
// The host-facing surface
// ---------------------------------------------------------------------------

impl GnitzClient {
    /// Read a local copy of one or more views through the store `open` opens.
    ///
    /// It takes an opener rather than a directory, because opening one is the
    /// engine's job and this crate does not link it: a host writes
    /// `client.attach_mirror(move || gnitz_mirror::Mirror::open(&dir, config), reads).await?`,
    /// and the dependency is the host's. The directory has no default — a
    /// derived one would collide on the engine's `flock`.
    ///
    /// `open` runs where the host lets work block, and only while no store is
    /// attached: a second call is refused and opens nothing. `reads` is what a
    /// read answered off a copy reflects.
    ///
    /// **Dropping a mirroring client does not checkpoint**: [`Self::close_mirror`]
    /// is where a host pays the exit checkpoint, and reports it. A drop forfeits
    /// the rounds since the last checkpoint — at most one bootstrap per view,
    /// when the feed no longer covers them.
    pub async fn attach_mirror<S: MirrorStore + 'static>(
        &mut self,
        open: impl FnOnce() -> Result<S, String> + Send + 'static,
        reads: MirrorReads,
    ) -> Result<(), ClientError> {
        if self.mirror.is_some() {
            return Err(ClientError::from(
                "this client already mirrors; close_mirror before attaching another store",
            ));
        }
        let store = offload(&mut *self.host, open).await?.map_err(ClientError::Mirror)?;
        self.mirror = Some(Box::new(MirrorState {
            store: Arc::new(Mutex::new(store)),
            views: HashMap::new(),
            reads,
        }));
        Ok(())
    }

    /// Mirror `name`, and bring its copy up to date.
    ///
    /// Idempotent, and the same call whether this is a first registration or a
    /// reopen: it resolves the relation upstream, reconciles that against
    /// whatever record the store replayed, and then either advances the copy
    /// from its persisted cursor or reseeds it. The outcome says which.
    ///
    /// Only a view with a delta feed can be mirrored — create it
    /// `WITH (delta = '<size>')`. A single-view call reports its own failure as
    /// `Err`, so the outcome never carries [`PollResult::Failed`].
    pub async fn mirror_view(&mut self, name: &RelName) -> Result<PollOutcome, ClientError> {
        self.mirror_as(name.clone(), None).await
    }

    /// Mirror what `plan` compiles as the relation `alias` of the client's own
    /// schema `_local`, and bring its copy up to date. Idempotent, as
    /// [`Self::mirror_view`] is: the same subscription resumes from its persisted
    /// cursor, another one under the same alias replaces it.
    ///
    /// A read of the alias is answered off the copy and never upstream; the
    /// view itself is still read upstream, whole. The outcome's id is the
    /// alias's own.
    pub async fn mirror_subscription(&mut self, alias: &str, plan: Planner) -> Result<PollOutcome, ClientError> {
        self.mirror_as(RelName::new(crate::rel_name::LOCAL_SCHEMA, alias)?, Some(plan))
            .await
    }

    /// After this client's own DDL committed, for each view its `views` rows
    /// retract: a mirrored view written back under a new name is rebound under
    /// it; the copy of every other is dropped.
    pub(crate) async fn ddl_committed(&mut self, views: &ZSetBatch) {
        let Some(m) = self.mirror.as_deref() else {
            return;
        };
        let rows = views.view();
        let vid = |i| gnitz_wire::sys_leading_id(rows.get_pk_bytes(i));
        let moved: Vec<(u64, Option<MirroredView>)> = rows
            .retracted_rows()
            .map(vid)
            .map(|v| {
                let renamed = m.views.get(&v).and_then(|view| {
                    let j = rows.live_rows().find(|&j| vid(j) == v)?;
                    Some(MirroredView {
                        name: (ViewTabRow::read(&rows, j).and_then(|new| view.name.sibling(&new.name)))
                            .expect("a bundle this client built names its views"),
                        ..view.clone()
                    })
                });
                (v, renamed)
            })
            .collect();
        for (v, renamed) in moved {
            if let Some(entry) = renamed
                && self.bind(entry).await.is_ok()
            {
                continue;
            }
            let _ = self.forget_view(v).await;
        }
    }

    /// Stop mirroring `table_id`: its record is retracted, its directory
    /// removed, and a later read of it is delegated upstream.
    pub async fn forget_view(&mut self, table_id: u64) -> Result<(), ClientError> {
        // The store is asked whether or not this client registered `table_id`:
        // a reopened store holds copies of an earlier session's.
        let m = self.mirror_state()?;
        m.views.remove(&table_id);
        let store = Arc::clone(&m.store);
        run(&store, &mut *self.host, move |s| s.forget(table_id)).await??;
        Ok(())
    }

    /// Owe each view of `reseeded` still registered its
    /// [`PollResult::Reseeded`] again, add to `held` the copies' subscriptions
    /// a sync names, and say whether the sync must be answered at once: a
    /// copy is due a delta read or owed a reseed, or is subscribed and not
    /// [`MirroredView::current`] — a sync sent before this client's newest
    /// writes may have carried them, but only one sent after them says so. A
    /// poisoned store names none and asks for no haste: a sync advances none
    /// of its copies, so their subscriptions end, and a reader's are synced as
    /// on any client.
    pub(crate) fn begin_mirror_sync(&mut self, reseeded: &[u64], held: &mut Vec<SubId>) -> bool {
        let GnitzClient { session, mirror, .. } = self;
        let Some(m) = mirror.as_deref_mut().filter(|m| !m.store.is_poisoned()) else {
            return false;
        };
        for id in reseeded {
            if let Some(view) = m.views.get_mut(id) {
                view.owed_reseed = true;
            }
        }
        let mut hurry = false;
        for v in m.views.values() {
            let behind = match v.link {
                Link::Due => true,
                Link::Subscribed(id) => {
                    held.push(id);
                    !v.current(m.reads, session)
                }
                Link::Failed => false,
            };
            hurry |= behind || v.owed_reseed;
        }
        hurry
    }

    /// Advance every mirrored view, a subscribed one by what the sync `synced`
    /// answers brought it and any other by a delta read. On a poisoned store
    /// each view is reported failed with [`ClientError::MirrorPoisoned`], and
    /// the store is not touched. `Err` is an interrupt.
    pub(crate) async fn advance_mirror(
        &mut self,
        synced: &Result<(), ClientError>,
    ) -> Result<Vec<PollOutcome>, ClientError> {
        let GnitzClient { session, host, mirror, .. } = self;
        let Some(m) = mirror.as_deref_mut() else {
            return Ok(Vec::new());
        };
        if m.store.is_poisoned() {
            // Each view's copy answers at no round.
            let failed = |&view_id: &u64| PollOutcome {
                view_id,
                cursor: None,
                result: PollResult::Failed(ClientError::MirrorPoisoned),
            };
            return Ok(m.views.keys().map(failed).collect());
        }
        // A subscribed copy takes what was pushed for it, and is due a delta
        // read unless that advances it: one whose subscription ended, or whose
        // trains went with an interrupted job.
        let pushed: Vec<Train> = {
            let store = lock(&m.store);
            let take = |(&tid, view): (&u64, &mut MirroredView)| {
                let Link::Subscribed(id) = view.link else { return None };
                view.link = Link::Due;
                store.cursor_of(tid)?;
                synced.as_ref().ok()?;
                let (blocks, next) = session.take_pushed(id).ok()?;
                Some((tid, id, blocks, next))
            };
            m.views.iter_mut().filter_map(take).collect()
        };
        let carried = session.synced();
        let mut done: BTreeMap<_, _> = m.advance(&mut **host, pushed, carried).await?.into_iter().collect();
        // Every other copy is brought up to date by a delta read now; one its
        // store let go of in that advance is read whole by the next poll.
        let polled: Vec<u64> = m.views.keys().copied().filter(|tid| !done.contains_key(tid)).collect();
        done.extend(self.settle(polled).await?);
        Ok((self.mirror.as_deref_mut().ok_or_else(no_mirror_store)?).report(&self.session, done))
    }

    /// The views this client holds a registration for — the set
    /// [`Self::sync`] advances, which is wider than the views
    /// [`Self::cursor_of`] answers by the ones whose copy the next poll has yet
    /// to make valid.
    ///
    /// Answered off the client's own map, and provisional between a
    /// [`Self::reconnect`] and the next poll: the keys are still the previous
    /// server's ids, which is exactly what the poll will attempt.
    pub fn mirrored_ids(&self) -> Vec<u64> {
        self.mirror
            .as_deref()
            .map_or_else(Vec::new, |m| m.views.keys().copied().collect())
    }

    /// The round a local read of `table_id` answers at, or `None` when no copy
    /// answers it: a copy an earlier session or connection left answers none
    /// until a sync on this connection succeeds, nor, under
    /// [`MirrorReads::OwnWrites`], one no poll has brought past this client's
    /// writes that may change it. A discarded copy is told by
    /// [`PollResult::Reseeded`], never by its cursor.
    pub fn cursor_of(&self, table_id: u64) -> Option<DeltaCursor> {
        let m = self.mirror.as_deref()?;
        m.read_at(&*lock(&m.store), table_id, &self.session).ok().flatten()
    }

    /// The view an alias registered under `tid` reads; `None` for any other
    /// relation.
    pub(crate) fn mirror_upstream(&self, tid: u64) -> Option<u64> {
        let m = self.mirror.as_deref()?;
        let view = m.views.get(&tid).filter(|v| v.plan.is_some())?;
        Some(view.upstream.tid)
    }

    /// The name of the view or alias this client mirrors under id `tid`.
    pub(crate) fn mirrored_name(&self, tid: u64) -> Option<&RelName> {
        Some(&self.mirror.as_deref()?.views.get(&tid)?.name)
    }

    /// The descriptor of the mirrored view `name`, while its copy answers
    /// reads, and of the alias `name` while it is registered: a read of one
    /// is its copy's to answer or refuse. As stale as the copy.
    pub fn mirrored_desc(&self, name: &RelName) -> Option<Arc<RelDescriptor>> {
        let m = self.mirror.as_deref()?;
        let view = m.views.values().find(|v| v.name == *name)?;
        match m.read_at(&*lock(&m.store), view.desc.tid, &self.session) {
            Ok(None) => None,
            _ => Some(Arc::clone(&view.desc)),
        }
    }

    /// Run a parameterized bounded read, replied in `reply_schema`'s layout:
    /// off the copy when it answers one — at [`Self::cursor_of`], with no
    /// served LSN — and from the server, at the LSN it was served at,
    /// otherwise; refused as [`ClientError::MirrorBehind`] for an alias whose
    /// copy does not answer it. The gate and the scan run under one guard,
    /// and a poisoned store refuses a read its copy would answer. A server
    /// read of a relation the copy holds is [`Self::scan_many`]'s.
    pub fn scan_spec(
        &mut self,
        target: impl Into<Target>,
        spec: gnitz_wire::ReadSpec,
        reply_schema: &Arc<Schema>,
    ) -> Pending<'_, ScanReply> {
        let target = target.into();
        if let Some(m) = self.mirror.as_deref() {
            let mut store = lock(&m.store);
            match m.read_at(&*store, target.tid, &self.session) {
                Ok(None) => {}
                answered => {
                    let reply = answered.and_then(|_| refusal(&m.store)).and_then(|()| {
                        let batch = store
                            .scan_spec(target.tid, spec, reply_schema)
                            .map_err(|f| match f.status {
                                // The read's own refusal, as the server answers it.
                                gnitz_wire::WireStatus::DataError => ClientError::Refused(f),
                                _ => ClientError::Mirror(f.text),
                            })?;
                        Ok(ScanReply { batch, lsn: None })
                    });
                    drop(store);
                    return self.wait(Sent::ready(reply));
                }
            }
        }
        self.scan_served(target, &spec, reply_schema)
    }

    /// Make every copy and its cursor durable.
    ///
    /// A failure is reported, not fatal: the flush writes shards and publishes
    /// manifests, neither of which mutates what a copy holds, so the store stays
    /// usable and a retry is sound.
    pub async fn checkpoint_mirror(&mut self) -> Result<(), ClientError> {
        let store = Arc::clone(&self.mirror_state()?.store);
        run(&store, &mut *self.host, |s| s.checkpoint()).await?
    }

    /// Checkpoint and release the store, returning the checkpoint's own result so
    /// a failed final one is reported rather than swallowed by drop glue. The
    /// connection stays open and a later [`Self::attach_mirror`] is legal.
    ///
    /// It is the **only** recovery from a poisoned store, which cannot otherwise
    /// be cleared without discarding a working connection — so a poisoned store
    /// declining the checkpoint is not a failure to close. With no store
    /// attached there is nothing to close, which is not a failure either.
    pub async fn close_mirror(&mut self) -> Result<(), ClientError> {
        let Some(m) = self.mirror.take() else {
            return Ok(());
        };
        // Dropping the store, in the job that holds its last handle, releases
        // the directory lock.
        match run(&m.store, &mut *self.host, |s| s.checkpoint()).await? {
            Err(ClientError::MirrorPoisoned) => Ok(()),
            other => other,
        }
    }

    /// Whether this client's store is poisoned. Answers on a poisoned store —
    /// diagnosing one is what it is for.
    pub fn mirror_poisoned(&self) -> bool {
        self.mirror.as_deref().is_some_and(|m| m.store.is_poisoned())
    }
}

#[cfg(test)]
#[path = "tests/mirror.rs"]
mod tests;
