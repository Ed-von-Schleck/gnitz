//! The client: one session and the host it waits through, with its base
//! verbs — waiting, SERIAL ids, requests and relation resolution.

use std::collections::HashMap;
use std::future::poll_fn;
use std::os::fd::AsFd;
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use gnitz_wire::Target;
use gnitz_wire::multi_frame::SubId;
use gnitz_wire::{ReadSpec, WireConflictMode};

use crate::connection::{RelDescriptor, Request, ScanReply, Session};
use crate::error::{ClientError, not_found};
use crate::host::{BlockingHost, Host, Pending, Sent, block_on, offload, serve};
use crate::txn::TxnBuffer;
use crate::{RelName, Schema, ZSetBatch};

/// The ids one SERIAL reservation takes when the statement asks for fewer. Each
/// reservation is a round trip to the master.
const SERIAL_RANGE_SIZE: u64 = 64;

pub struct GnitzClient {
    pub(crate) host: Box<dyn Host>,
    pub(crate) session: Session,
    /// Per table, the SERIAL ids a reservation drew and no INSERT has taken. A
    /// reconnect discards them (an intentional, PostgreSQL-style gap): a server
    /// that crashed may hand the ids no committed row took to another client.
    serial_cache: HashMap<u64, std::ops::Range<u64>>,
    /// Open transaction, if any; `None` is autocommit. Every user-table write
    /// buffers here while it is open, and dropping it is ROLLBACK.
    pub(crate) txn: Option<TxnBuffer>,
    /// The local copy this client reads through, if a host attached one. Boxed,
    /// so a client that never mirrors pays one `None` and no allocation.
    pub(crate) mirror: Option<Box<crate::mirror::MirrorState>>,
    /// A reader's subscriptions with what syncs brought them and no
    /// [`crate::Delivery`] handed over yet, and the reseeds of deliveries
    /// dropped untaken. A mirror keeps its own subscriptions with the views
    /// they feed.
    pub(crate) received: Arc<Mutex<crate::pushed::Received>>,
    /// Qualified name → the descriptor its last RESOLVE answered, for
    /// [`Self::kept_desc`]. This client's own DDL drops the relations it wrote,
    /// and an awaited request refused `StaleCatalog` drops every one.
    pub(crate) kept: HashMap<RelName, Arc<RelDescriptor>>,
    /// The next subscription id this client asks for. One id names one
    /// subscription for the client's whole life: a reader still holding an id
    /// of a connection since replaced is told that one ended, never handed
    /// another's trains.
    pub(crate) next_sub: SubId,
}

// `gnitz-py` runs these with the GIL released and `gnitz-tokio` spawns them,
// and both need `Send`. Asserted here, a breach names the field that caused it.
const _: fn() = || {
    fn assert_send<T: Send>() {}
    fn assert_send_value<T: Send>(_: T) {}
    assert_send::<GnitzClient>();
    assert_send::<Sent<ScanReply>>();
    let _ = |mut c: GnitzClient, batch: ZSetBatch| {
        assert_send_value(c.sync(Duration::ZERO));
        assert_send_value(c.create_schema("", false));
        assert_send_value(c.push(0, batch, WireConflictMode::Update));
        assert_send_value(serve(c, |_| Poll::Ready(None)));
    };
    assert_send::<ZSetBatch>();
    assert_send::<ClientError>();
    // Handed back as `Arc<Schema>` by the scan path, and `Arc<T>: Send` requires
    // `T: Send + Sync`, so this one is the stricter bound.
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Schema>();
};

/// The server `GNITZ_TARGET` names: `None` when it is unset or empty, and a
/// refusal when it is not UTF-8.
pub fn env_target() -> Result<Option<String>, String> {
    match std::env::var("GNITZ_TARGET") {
        Ok(target) => Ok((!target.is_empty()).then_some(target)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => Err("GNITZ_TARGET is not UTF-8".to_string()),
    }
}

impl GnitzClient {
    /// A blocking client: its verbs' futures complete under [`block_on`](crate::block_on).
    pub fn connect(target: &str) -> Result<Self, ClientError> {
        block_on(Self::connect_with(target, Box::new(BlockingHost::default())))
    }

    /// A client that waits the way `host` does. The connect, a TLS handshake
    /// included, runs as a job on `host`, as [`Self::reconnect`]'s does: in
    /// place on a blocking host, whose caller drives this with
    /// [`block_on`](crate::block_on). A panic in the connect resumes here; a job
    /// the host dropped is `Closed`.
    pub async fn connect_with(target: &str, mut host: Box<dyn Host>) -> Result<Self, ClientError> {
        let target = target.to_owned();
        let session = offload(&mut *host, move || Session::connect(&target)).await??;
        Self::over(session, host)
    }

    /// A client over an already-connected session.
    pub(crate) fn over(session: Session, mut host: Box<dyn Host>) -> Result<GnitzClient, ClientError> {
        host.attach(session.as_fd().try_clone_to_owned()?)?;
        Ok(GnitzClient {
            host,
            session,
            serial_cache: HashMap::new(),
            txn: None,
            mirror: None,
            received: Default::default(),
            kept: HashMap::new(),
            next_sub: SubId::FIRST,
        })
    }

    /// Replace the connection and keep the copies — what a host does after a
    /// server restart, which kills the socket while the copies survive it.
    ///
    /// Refused while a transaction is open. A failed connect, or a host that
    /// refuses the new socket, leaves this client exactly as it was.
    ///
    /// Every copy keeps its cursor and answers no read until the next poll: the
    /// new connection may be a different server. A poisoned store crosses
    /// unchanged.
    pub async fn reconnect(&mut self, target: &str) -> Result<(), ClientError> {
        if self.txn_active() {
            return Err(ClientError::from(
                "reconnect inside a transaction; commit or roll back first",
            ));
        }
        let target = target.to_owned();
        let fresh = offload(&mut *self.host, move || Session::connect(&target)).await??;
        // Every field, so one added later is decided here too.
        let GnitzClient {
            host,
            session,
            serial_cache,
            txn: _,
            mirror,
            received: _,
            kept,
            next_sub: _,
        } = self;
        host.attach(fresh.as_fd().try_clone_to_owned()?)?;
        *session = fresh;
        serial_cache.clear();
        kept.clear();
        if let Some(m) = mirror.as_deref_mut() {
            m.connection_replaced();
        }
        Ok(())
    }

    /// Requests submitted on the current connection — one per request, however
    /// its bytes were batched; HELLO is not counted. Exposed for round-trip-count
    /// assertions.
    pub fn requests_sent(&self) -> u64 {
        self.session.requests_sent()
    }

    /// Whether the connection has ended, so no request on it can be answered.
    pub fn is_closed(&self) -> bool {
        self.session.is_closed()
    }

    // ── Waiting ────────────────────────────────────────────────────────────

    pub(crate) fn ack(&mut self, req: Request<'_>) -> Pending<'_, u64> {
        let sent = self.session.submit(req);
        self.wait(sent)
    }

    /// Step this client's session until `sent` is answered. Replies arrive in
    /// request order, so every reply detached before it is answered by then;
    /// a sync's answer is no reply, and arrives in the order of syncs alone.
    pub fn wait<T>(&mut self, sent: Sent<T>) -> Pending<'_, T> {
        Pending { client: self, sent }
    }

    /// Step until the connection is under its in-flight caps, at which a
    /// request is refused; refused at once, with what ended it, on a
    /// connection that has ended.
    pub(crate) async fn make_room(&mut self) -> Result<(), ClientError> {
        poll_fn(|cx| {
            self.session.poll_until(&mut *self.host, cx, |s| match s.ended() {
                Some(why) => Some(Err(why.clone())),
                None => (!s.at_capacity()).then_some(Ok(())),
            })
        })
        .await?
    }

    // ── SERIAL ids ─────────────────────────────────────────────────────────

    /// Reserve `count` contiguous SERIAL ids for `table` and return the first,
    /// so an INSERT that knows its row count pays one round trip rather than
    /// `ceil(count / SERIAL_RANGE_SIZE)`. An abandoned tail — the old
    /// range's, or this reservation's — is the intentional PostgreSQL-style gap.
    pub async fn reserve_serial_ids(&mut self, table: &RelDescriptor, count: u64) -> Result<u64, ClientError> {
        match self.serial_cache.get_mut(&table.tid) {
            Some(r) if r.end - r.start >= count => {
                let base = r.start;
                r.start += count;
                Ok(base)
            }
            // Refill, abandoning whatever tail the old range still held.
            _ => {
                let want = count.max(SERIAL_RANGE_SIZE);
                let base = self.reserve_serial_exact(table, want).await?;
                self.serial_cache.insert(table.tid, base + count..base + want);
                Ok(base)
            }
        }
    }

    /// Reserve exactly `count` SERIAL ids of `table` and return the first,
    /// leaving this client's own reservation untouched: what puts a restored
    /// table's sequence where its dump left it.
    pub async fn reserve_serial_exact(&mut self, table: impl Into<Target>, count: u64) -> Result<u64, ClientError> {
        self.ack(Request::AllocSerial { table: table.into(), count }).await
    }

    // ── Requests ───────────────────────────────────────────────────────────

    /// Push `batch` into `target` under `mode`.
    ///
    /// Inside an open transaction the batch is buffered instead of sent, and the
    /// returned LSN is `0` — nothing is durable until `txn_commit`, which returns
    /// the one zone LSN covering the whole bundle. A batch passed by value moves
    /// into the buffer; a shared one is held as it is until a later push to the
    /// same family extends it, which copies it if the caller still holds it.
    /// A retraction pushed so inside a transaction cascades at COMMIT alone,
    /// unlike [`Self::delete_where`]'s.
    pub fn push(
        &mut self,
        target: impl Into<Target>,
        batch: impl Into<Arc<ZSetBatch>>,
        mode: WireConflictMode,
    ) -> Pending<'_, u64> {
        let (target, batch) = (target.into(), batch.into());
        if let Some(txn) = &mut self.txn {
            let buffered = txn.push(target, batch, mode, None);
            return self.wait(Sent::ready(buffered.map(|()| 0)));
        }
        self.ack(Request::Push { target, batch, mode })
    }

    /// Run a parameterized bounded read on the server, replied in
    /// `reply_schema`'s layout: what [`Self::scan_spec`] falls back on, and the
    /// read of a relation no copy holds — a system family, or a table read to
    /// write it — whose reply always carries its LSN.
    pub(crate) fn scan_served(
        &mut self,
        target: impl Into<Target>,
        spec: &ReadSpec,
        reply_schema: &Arc<Schema>,
    ) -> Pending<'_, ScanReply> {
        let target = target.into();
        let sent = self.session.submit_scan(target, spec, reply_schema);
        self.wait(sent)
    }

    /// N bounded reads as one request, answered by the server in request
    /// order: no commit is in some of the replies and not in others. None is
    /// answered at once, sending nothing.
    pub fn scan_many(&mut self, scans: &[(Target, &ReadSpec, &Arc<Schema>)]) -> Pending<'_, Vec<ScanReply>> {
        let sent = self.session.submit_scan_multi(scans);
        self.wait(sent)
    }

    // ── Relation descriptors ───────────────────────────────────────────────
    //
    // `resolve` asks the server, `kept_desc` gives what it last answered, and
    // `mirrored_desc` reads the copy.

    /// The descriptor for `name` as the server answers it now, or `None` when
    /// no such relation exists; `Err` is a missing schema or a decode error.
    pub async fn resolve(&mut self, name: &RelName) -> Result<Option<Arc<RelDescriptor>>, ClientError> {
        // Forgotten first, so a refused RESOLVE leaves no stale answer kept.
        self.kept.remove(name);
        let sent = self.session.submit_resolve(name.key());
        let found = self.wait(sent).await?;
        if let Some(desc) = &found {
            self.kept.insert(name.clone(), Arc::clone(desc));
        }
        Ok(found)
    }

    /// [`Self::resolve`], with a missing relation an error.
    pub async fn resolve_relation(&mut self, name: &RelName) -> Result<Arc<RelDescriptor>, ClientError> {
        self.resolve(name).await?.ok_or_else(|| not_found("relation", name))
    }

    /// What the last RESOLVE answered for `name`. Only a request
    /// carrying its token finds out whether it is stale; a planning error or an
    /// answer that needs no request is the caller's to repeat from
    /// [`Self::resolve`].
    pub fn kept_desc(&self, name: &RelName) -> Option<Arc<RelDescriptor>> {
        self.kept.get(name).cloned()
    }
}

#[cfg(test)]
#[path = "benches/client.rs"]
mod bench;
