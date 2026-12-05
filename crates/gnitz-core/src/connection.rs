//! The protocol session: a connection state machine. [`Session::step`] does
//! its I/O without waiting; [`Session::turn`] waits on the client's [`Host`]
//! only when the socket must report readiness first.
//!
//! A frame is of the [`ServerLane`] its header names. Replies arrive in request order,
//! each the head slot's until its last train terminates; a pushed train and
//! the answer to a sync arrive whole between two replies.

use gnitz_wire::FrameBytes;
use std::collections::hash_map::Entry;
use std::collections::{HashMap, VecDeque};
use std::os::fd::{AsFd, BorrowedFd};
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::{Duration, Instant};

use crate::batch::{FrameBlock, decode_wal_blocks, wal_error};
use crate::error::ClientError;
use crate::host::{Host, Promise, Sent, promise};
use crate::transport::Interest;
use crate::write_frames::PushFamily;
use crate::{ClientTransport, ProtocolError, Schema, ZSetBatch};
use gnitz_wire::Target;
use gnitz_wire::multi_frame::{self, DeltaCursor, SubId, kept_as};
use gnitz_wire::{
    CONNECT_TIMEOUT, ClientVerb, ControlHeader, DecodedControl, PkBuf, RelClass, RelDescriptorBlob, RelIndex,
    ServerLane, SysFamily, TxnReach, WireConflictMode, append_frame, peek_control_block,
};

/// Requests one connection may hold in flight; `submit` refuses past it. A bound
/// on the memory a driver that never waits can pin, not a throughput knob.
pub const MAX_IN_FLIGHT: usize = 4096;

/// Unwritten frame bytes one connection may hold; `submit` refuses past it. An
/// encoded push is a full copy of its batch, so the count above bounds no
/// memory on its own. Checked before queueing, so one request always goes
/// through — what it bounds is a driver that submits without flushing. A write
/// queued behind others, or past the frame ceiling, is held as its batches and
/// counts only its frames encoded.
pub const MAX_QUEUED_BYTES: usize = 64 << 20;

/// One relation's read result.
#[derive(Debug)]
pub struct ScanReply {
    /// The rows, under the schema they are presented in.
    pub batch: ZSetBatch,
    /// The server LSN the read was served at. `None` where the rows are no
    /// point read of the log: a delta read or a pushed train, whose position is
    /// its cursor, an answer off a mirrored copy, a constant, `EXPLAIN` or
    /// `RETURNING`.
    pub lsn: Option<u64>,
}

/// One page of a snapshot read.
#[derive(Debug)]
pub(crate) struct SnapshotPage {
    /// Each train's rows in key order, one train after another.
    pub(crate) batch: ZSetBatch,
    /// Where each train's rows end in `batch`.
    pub(crate) worker_ends: Vec<usize>,
}

/// One relation, as a RESOLVE describes it.
#[derive(Debug, PartialEq, Eq)]
pub struct RelDescriptor {
    pub tid: u64,
    pub class: RelClass,
    /// A stream, or a view whose planner set [`gnitz_wire::ViewTabRow::pk_repeats`].
    pub pk_repeats: bool,
    /// [`gnitz_wire::TableProps::serial`].
    pub serial: bool,
    pub schema: Arc<Schema>,
    pub indexes: Vec<RelIndex>,
    /// What a transaction's writes reach through this relation.
    pub reach: TxnReach,
    /// The RESOLVE answer's descriptor token: what a request built from this
    /// descriptor carries, for the server to refuse it once the relation
    /// resolves differently.
    pub token: u64,
}

impl From<&RelDescriptor> for Target {
    fn from(rel: &RelDescriptor) -> Self {
        Target { tid: rel.tid, token: rel.token }
    }
}

/// One reply frame's data block, kept undecoded: the owned frame buffer and the
/// block's extent within it.
pub(crate) type RawBlock = FrameBlock<'static>;

/// Own `frame`'s buffer, taking it out of `frame` (a borrowed frame lives in
/// the transport window), with its data block at `block`.
fn own_block(frame: &mut FrameBytes<'_>, block: std::ops::Range<usize>) -> RawBlock {
    FrameBlock {
        frame: FrameBytes::Owned(std::mem::take(frame).into_owned()),
        block,
    }
}

// ── The request vocabulary ───────────────────────────────────────────────────

/// A request answered by one value — an LSN, or the base id of a run. What it
/// borrows, the borrow ends at [`Session::submit`]; a push owns its batch,
/// which a write spanning several frames holds until its last is encoded.
pub(crate) enum Request<'a> {
    /// A run of this many catalog object ids.
    AllocIds(u64),
    /// A run of `count` ids from the SERIAL sequence of `table`.
    AllocSerial { table: Target, count: u64 },
    /// An atomic DDL transaction: system-family batches under one durable SAL
    /// zone.
    DdlTxn(&'a [(SysFamily, &'a ZSetBatch)]),
    /// An atomic user-table push transaction: the server refuses it if a key
    /// of some family was written after that family's `basis` read — any row of
    /// its relation, for a read of the whole table.
    PushTxn(&'a [PushFamily]),
    /// PUSH. Its blob is always the batch's schema's record. Held, not
    /// copied, by a write spanning several frames until its last is encoded.
    Push {
        target: Target,
        batch: Arc<ZSetBatch>,
        mode: WireConflictMode,
    },
    /// SNAPSHOT_OPEN; the ACK names the snapshot.
    SnapshotOpen,
    /// SNAPSHOT_CLOSE of this snapshot.
    SnapshotClose(u64),
    /// BACKUP into the backup directory's entry of this name.
    Backup(&'a str),
    /// PROMOTE: stop following, and take writes.
    Promote,
}

/// One request in flight, or a pushed train: how its reply decodes, the reply
/// read so far, and where it goes. A request's slot is answered only while it
/// heads its queue, and a pushed train's while it is the one being read, so its
/// state is the one train in progress, and it goes when the slot does.
enum Slot {
    /// A control-only ACK naming `tid`, its value in `arg0`.
    Ack { tid: u64, to: Promise<u64> },
    /// RESOLVE: the descriptor, or `None` when no such relation exists.
    /// Uncorrelated on the wire, because the request names no id.
    Resolve { to: Promise<Option<Arc<RelDescriptor>>> },
    /// A control-only reply, answered with its whole header: what a
    /// replication verb's answer carries in more words than `arg0`.
    Header { to: Promise<ControlHeader> },
    /// REPL_POLL: its zones so far, answered at the terminal, which names the
    /// position reached.
    Repl {
        train: crate::repl::ReplTrain,
        to: Promise<crate::repl::ReplReply>,
    },
    /// A reply of rows, one relation's train at a time: `train` is the one in
    /// progress, and `to` what its terminal answers.
    Rows { train: Train, to: RowsTo },
    /// One train per view, its blocks kept raw; the train in progress is
    /// `views[at]`, parked under the id it is kept as while that id is read.
    DeltaPoll {
        views: Vec<u64>,
        at: usize,
        /// The subscription id `views[0]` is kept as, the rest counting up.
        first: SubId,
    },
    /// A train the server pushed for subscription `sub`, its blocks kept for
    /// whoever holds it.
    Pushed {
        tid: u64,
        sub: SubId,
        blocks: Vec<RawBlock>,
    },
}

/// What a [`Slot::Rows`] train's terminal answers.
enum RowsTo {
    /// A one-relation SCAN_MULTI, at the LSN its terminal names.
    Scan(Promise<ScanReply>),
    /// SCAN_MULTI of several, replied in request order: the trains after the
    /// one in progress, last first, and the replies before it.
    Scans {
        next: Vec<Train>,
        replies: Vec<ScanReply>,
        to: Promise<Vec<ScanReply>>,
    },
    /// One view's delta read, whose terminal carries the cursor to read from
    /// next; with `keep`, the subscription it is kept as.
    Delta {
        to: Promise<(ScanReply, DeltaCursor)>,
        keep: Option<SubId>,
    },
    /// SNAPSHOT_PAGE: every worker's rows as one train, with the row count at
    /// the end of each worker's so far.
    Page {
        worker_ends: Vec<usize>,
        to: Promise<SnapshotPage>,
    },
}

/// One relation's train, decoded under the schema its request named when it
/// terminates.
pub(crate) struct Train {
    tid: u64,
    schema: Arc<Schema>,
    /// The continuation frames' blocks, undecoded until the train terminates
    /// so its batch is sized once for every worker's rows.
    held: Vec<RawBlock>,
    /// The rows of every block taken so far, held or terminal.
    rows: usize,
}

impl Train {
    pub(crate) fn new(tid: u64, schema: &Arc<Schema>) -> Self {
        Train {
            tid,
            schema: Arc::clone(schema),
            held: Vec::new(),
            rows: 0,
        }
    }

    /// Take the data block at `block` of `frame`, its header checked at once.
    /// A continuation frame's is held, the frame owned, since a borrowed one
    /// lives in the transport window; the terminal frame's is decoded by
    /// [`Self::finish`], behind the held ones.
    pub(crate) fn take(
        &mut self,
        frame: &mut FrameBytes<'_>,
        block: std::ops::Range<usize>,
        more: bool,
    ) -> Result<(), ProtocolError> {
        self.rows += gnitz_wire::wal::parse_block(&frame[block.clone()], self.schema.layout().row_width())
            .map_err(wal_error)?
            .rows;
        if more {
            self.held.push(own_block(frame, block));
        }
        Ok(())
    }

    /// The train's rows: the held blocks, then the terminal frame's block
    /// `last`.
    pub(crate) fn finish(&mut self, last: Option<FrameBlock<'_>>) -> Result<ZSetBatch, ProtocolError> {
        decode_wal_blocks(std::mem::take(&mut self.held), last, &self.schema)
    }

    pub(crate) fn schema(&self) -> &Arc<Schema> {
        &self.schema
    }
}

/// Where the trains of delta polls and pushed trains go.
#[derive(Default)]
struct Polls {
    /// The blocks so far of each delta poll item still being answered, by
    /// the id it is kept as. An item that ends moves to [`Self::subs`].
    reading: HashMap<SubId, Vec<RawBlock>>,
    /// What was read or pushed for each subscription the session holds, by
    /// its id, kept until its owner takes it. An id with no entry in either
    /// map is one nobody holds: its frames are dropped.
    subs: HashMap<SubId, Held>,
    /// The server may hold a subscription of this connection: a read it was
    /// asked to keep was answered with a cursor since the last sync, or that
    /// sync named one.
    server_holds: bool,
}

/// What is kept for one subscription until its owner takes it: the blocks
/// read or pushed and not yet taken, with the cursor past them, or the fault
/// that ended it.
pub(crate) type Held = Result<(Vec<RawBlock>, DeltaCursor), ClientError>;

/// Whether `held` keeps a train or an end its owner has not taken.
pub(crate) fn untaken(held: &Held) -> bool {
    held.as_ref().map_or(true, |(blocks, _)| !blocks.is_empty())
}

/// Merge `taken` into `held`: its blocks after those kept, under its cursor,
/// or its end in their place. An ended `held` stays as it is.
pub(crate) fn park(held: &mut Held, taken: Held) {
    match (held, taken) {
        (Ok((blocks, at)), Ok((train, cursor))) => {
            blocks.extend(train);
            *at = cursor;
        }
        (held @ Ok(_), end @ Err(_)) => *held = end,
        (Err(_), _) => {}
    }
}

impl Polls {
    /// The delta poll's item kept as `id` ended with `end` — the cursor its
    /// terminal carries, or the fault that ended its position: its train is
    /// held at the cursor, or the item ended. An id no longer read is left as it is.
    fn poll_end(&mut self, id: SubId, end: Result<DeltaCursor, ClientError>) {
        // A cursor is what the server keeps a subscription from, held here or not.
        self.server_holds |= end.is_ok();
        if let Some(blocks) = self.reading.remove(&id) {
            self.subs.insert(id, end.map(|cursor| (blocks, cursor)));
        }
    }

    /// A delta read left `id` subscribed at `cursor`, holding nothing past it.
    fn kept(&mut self, id: SubId, cursor: DeltaCursor) {
        self.server_holds = true;
        self.subs.insert(id, Ok((Vec::new(), cursor)));
    }

    /// A train pushed for `sub` ended with `end`, after `train`.
    fn holder_end(&mut self, sub: SubId, train: Vec<RawBlock>, end: Result<DeltaCursor, ClientError>) {
        self.server_holds |= end.is_ok();
        if let Some(held) = self.subs.get_mut(&sub) {
            park(held, end.map(|cursor| (train, cursor)));
        }
    }
}

/// What inbound frames are fed to: the reply and sync lanes, the pushed train
/// being read, and the delta-poll/subscription routing.
#[derive(Default)]
struct Inbox {
    pending: VecDeque<Slot>,
    /// The syncs sent and not yet answered, oldest first, each with the
    /// requests sent before it.
    syncing: VecDeque<(Promise<()>, u64)>,
    /// See [`Session::synced`].
    synced: u64,
    /// The pushed train being read.
    pushed: Option<Slot>,
    polls: Polls,
}

impl Inbox {
    /// Feed one frame to the slot it is of, whose reply arrives if that completes it.
    fn feed(&mut self, buf: FrameBytes<'_>) -> Result<(), ProtocolError> {
        let ctrl = peek_control_block(&buf).map_err(ProtocolError::DecodeError)?;
        let in_train = self.pushed.is_some();
        match ctrl.server_lane() {
            Ok(ServerLane::Reply) => {}
            _ if in_train => {
                return Err(ProtocolError::DecodeError(
                    "a pushed train split by a frame that is not of it".into(),
                ));
            }
            Err(e) => return Err(ProtocolError::DecodeError(e.into())),
            Ok(ServerLane::PushedTrain { view, sub }) => {
                self.pushed = Some(Slot::Pushed { tid: view, sub, blocks: Vec::new() });
                return Ok(());
            }
            Ok(ServerLane::SyncAnswer) => {
                let Some((mut to, before)) = self.syncing.pop_front() else {
                    return Err(ProtocolError::DecodeError("reply frame with no request pending".into()));
                };
                match ctrl.fault(&buf) {
                    None => {
                        self.synced = before;
                        to.fulfil(Ok(()));
                    }
                    Some(f) => to.fulfil(Err(ClientError::Refused(f))),
                }
                return Ok(());
            }
        }
        let Some(slot) = self.pushed.as_mut().or(self.pending.front_mut()) else {
            return Err(ProtocolError::DecodeError("reply frame with no request pending".into()));
        };
        if slot.feed(ctrl, buf, &mut self.polls)? {
            match in_train {
                true => self.pushed = None,
                false => drop(self.pending.pop_front()),
            }
        }
        Ok(())
    }

    /// Requests sent and not yet answered.
    fn in_flight(&self) -> usize {
        self.pending.len() + self.syncing.len()
    }

    /// Fail every unanswered request with `why`, and drop the pushed train
    /// being read. What completed before stands: a subscription stays at its
    /// last whole train, and learns of `why` from the next sync, as a request.
    fn fail_all(&mut self, why: &ClientError) {
        self.pushed = None;
        for mut slot in self.pending.drain(..) {
            slot.fail(why.clone(), &mut self.polls);
        }
        for (mut to, _) in self.syncing.drain(..) {
            to.fulfil(Err(why.clone()));
        }
    }
}

/// A protocol session: the transport plus the `Inbox` its frames are fed to
/// (reply, sync and pushed lanes, delta-poll/subscription routing). Exactly one
/// owner of that state: a [`crate::GnitzClient`], whose host decides how it
/// waits.
pub(crate) struct Session {
    transport: ClientTransport,
    inbox: Inbox,
    submitted: u64,
    /// The [`Self::requests_sent`] once the newest push or push transaction
    /// writing each table was sent, for the tables written since the newest
    /// DDL. See [`Self::written_into`].
    written: HashMap<u64, u64>,
    /// The [`Self::requests_sent`] once the newest DDL was sent; 0 before any.
    ddl_written: u64,
    /// The error every request gets once the session has ended: what ended
    /// it. `None` while it is open.
    ended: Option<ClientError>,
    /// The last read filled its window, so more may be waiting.
    unread: bool,
    /// The last flush left bytes the socket would not take, so the next one
    /// waits for it to be writable.
    refused: bool,
}

/// The connection's socket, for a [`Host`] to register.
impl AsFd for Session {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.transport.as_fd()
    }
}

impl Session {
    /// `target` is an AF_UNIX socket path or a `tls://` target (see
    /// `ClientTransport::connect`).
    pub(crate) fn connect(target: &str) -> Result<Self, ClientError> {
        Ok(Self::over(ClientTransport::connect(
            target,
            Instant::now() + CONNECT_TIMEOUT,
        )?))
    }

    /// A session over a connected transport.
    pub(crate) fn over(transport: ClientTransport) -> Self {
        Session {
            transport,
            inbox: Inbox::default(),
            submitted: 0,
            written: HashMap::new(),
            ddl_written: 0,
            ended: None,
            unread: false,
            refused: false,
        }
    }

    /// Requests submitted since this session connected — one per `submit`,
    /// however the bytes were batched. HELLO predates the session, uncounted.
    pub(crate) fn requests_sent(&self) -> u64 {
        self.submitted
    }

    /// The [`Self::requests_sent`] once the newest write that may change a
    /// relation of `reach` was sent: a DDL, or a push or push transaction
    /// writing a table it reads or one a delete cascades from into those; 0
    /// before any. The server handles a connection's requests in order, and a
    /// write is visible to reads from its layout on, ahead of its ACK, so
    /// every delta read or sync sent once there were `n` requests carries the
    /// writes numbered `n` or below.
    pub(crate) fn written_into(&self, reach: &TxnReach) -> u64 {
        (reach.reads.iter().chain(&reach.cascaded_from))
            .filter_map(|table| self.written.get(table).copied())
            .fold(self.ddl_written, u64::max)
    }

    /// The [`Self::requests_sent`] before the newest sync this session has had
    /// answered: every train taken since that answer carries the writes they
    /// include.
    pub(crate) fn synced(&self) -> u64 {
        self.inbox.synced
    }

    // ── Submitting and stepping ────────────────────────────────────────────

    /// Encode and queue `req`. A request this session refuses — at either cap,
    /// or past the frame ceiling — is answered with the refusal, as every
    /// submit's is; the server certifies a pushed batch's shape record, and
    /// every row's NULL bits and cells, against the relation's own schema.
    /// A write goes as [`ClientTransport::write`] cuts it, and is recorded for
    /// [`Self::written_into`].
    pub(crate) fn submit(&mut self, req: Request<'_>) -> Sent<u64> {
        // A control-only request: its verb, the relation it names, `arg0`, and
        // its blob. A write is sent, and recorded, by its own arm.
        let none = Target::from(0);
        let (verb, target, arg0, blob): (ClientVerb, Target, u64, &[u8]) = match req {
            Request::AllocIds(n) => (ClientVerb::AllocIds, none, n, &[]),
            Request::AllocSerial { table, count } => (ClientVerb::AllocSerialRange, table, count, &[]),
            Request::SnapshotOpen => (ClientVerb::SnapshotOpen, none, 0, &[]),
            Request::SnapshotClose(id) => (ClientVerb::SnapshotClose, none, id, &[]),
            Request::Backup(name) => (ClientVerb::Backup, none, 0, name.as_bytes()),
            Request::Promote => (ClientVerb::Promote, none, 0, &[]),
            Request::DdlTxn(families) => {
                let blocks = families.iter().map(|(family, b)| (*family, b.regions()));
                let sent = self.request(
                    |to| Slot::Ack { tid: 0, to },
                    |t| t.frame(|out| multi_frame::encode_ddl_txn(out, blocks)),
                );
                // A DDL may change any relation, so no table's own count is
                // asked for again until the next push.
                self.ddl_written = self.submitted;
                self.written.clear();
                return sent;
            }
            Request::Push { target, batch, mode } => {
                let family = PushFamily { target, batch, mode, basis: None };
                let sent = self.request(
                    |to| Slot::Ack { tid: target.tid, to },
                    |t| t.write(ClientVerb::Push, smallvec::smallvec![family]),
                );
                self.written.insert(target.tid, self.submitted);
                return sent;
            }
            Request::PushTxn(families) => {
                let sent = self.request(
                    |to| Slot::Ack { tid: 0, to },
                    |t| t.write(ClientVerb::PushTxn, families.iter().cloned().collect()),
                );
                for family in families {
                    self.written.insert(family.target.tid, self.submitted);
                }
                return sent;
            }
        };
        self.request(
            |to| Slot::Ack { tid: target.tid, to },
            control_frame(verb, target, arg0, blob),
        )
    }

    /// RESOLVE — describe the relation named by the canonical
    /// `"schema_name.relation_name"`; `None` when there is none.
    pub(crate) fn submit_resolve(&mut self, qname: &str) -> Sent<Option<Arc<RelDescriptor>>> {
        let frame = control_frame(ClientVerb::Resolve, Target::from(0), 0, qname.as_bytes());
        self.request(|to| Slot::Resolve { to }, frame)
    }

    /// A control-only `verb` request of `arg0`, `arg1` and `blob`, answered
    /// with its reply's whole header.
    pub(crate) fn submit_header(&mut self, verb: ClientVerb, arg0: u64, arg1: u64, blob: &[u8]) -> Sent<ControlHeader> {
        let hdr = ControlHeader {
            arg0,
            arg1,
            ..ControlHeader::naming(verb, Target::from(0), 0)
        };
        self.request(
            |to| Slot::Header { to },
            move |t| t.frame(|out| append_frame(out, &hdr, blob, None)),
        )
    }

    /// REPL_POLL of `poll`.
    pub(crate) fn submit_repl_poll(&mut self, poll: &gnitz_wire::repl::ReplPoll) -> Sent<crate::repl::ReplReply> {
        let blob = poll.encode();
        let slot = |to| Slot::Repl { train: Default::default(), to };
        self.request(slot, control_frame(ClientVerb::ReplPoll, Target::from(0), 0, &blob))
    }

    /// A one-item SCAN_MULTI, replied in `reply_schema`'s layout.
    pub(crate) fn submit_scan(
        &mut self,
        target: Target,
        spec: &gnitz_wire::ReadSpec,
        reply_schema: &Arc<Schema>,
    ) -> Sent<ScanReply> {
        let spec = spec.encode();
        let item = multi_frame::ScanItem {
            target,
            reply_layout: reply_schema.layout().layout_digest(),
            spec: &spec,
        };
        let slot = |to| Slot::Rows {
            train: Train::new(target.tid, reply_schema),
            to: RowsTo::Scan(to),
        };
        self.request(slot, |t| t.frame(|out| multi_frame::encode_scan_multi(out, &[item])))
    }

    /// SNAPSHOT_PAGE: up to `limit` rows of `tid` as snapshot `snapshot` holds
    /// it, each worker's after its key in `after` — every worker's first rows
    /// with `after` empty — replied in `reply_schema`'s layout.
    pub(crate) fn submit_snapshot_page(
        &mut self,
        snapshot: u64,
        tid: u64,
        after: &[Option<PkBuf>],
        limit: u64,
        reply_schema: &Arc<Schema>,
    ) -> Sent<SnapshotPage> {
        let request = gnitz_wire::snapshot::PageRequest {
            layout: reply_schema.layout().layout_digest(),
            limit,
            after: after.to_vec(),
        }
        .encode();
        let slot = |to| Slot::Rows {
            train: Train::new(tid, reply_schema),
            to: RowsTo::Page { worker_ends: Vec::new(), to },
        };
        let frame = control_frame(ClientVerb::SnapshotPage, Target::from(tid), snapshot, &request);
        self.request(slot, frame)
    }

    /// SCAN_MULTI: a read of N relations as one request, replied in order, each
    /// in its schema's layout.
    pub(crate) fn submit_scan_multi(
        &mut self,
        scans: &[(Target, &gnitz_wire::ReadSpec, &Arc<Schema>)],
    ) -> Sent<Vec<ScanReply>> {
        let specs: Vec<Vec<u8>> = scans.iter().map(|(_, spec, _)| spec.encode()).collect();
        let items: Vec<multi_frame::ScanItem> = scans
            .iter()
            .zip(&specs)
            .map(|(&(target, _, schema), spec)| multi_frame::ScanItem {
                target,
                reply_layout: schema.layout().layout_digest(),
                spec,
            })
            .collect();
        let mut next: Vec<Train> = (scans.iter().rev())
            .map(|&(target, _, schema)| Train::new(target.tid, schema))
            .collect();
        let Some(train) = next.pop() else {
            return Sent::ready(Ok(Vec::new()));
        };
        let replies = Vec::with_capacity(scans.len());
        let slot = |to| Slot::Rows {
            train,
            to: RowsTo::Scans { next, replies, to },
        };
        self.request(slot, |t| t.frame(|out| multi_frame::encode_scan_multi(out, &items)))
    }

    /// DELTA_POLL of one view after `from` — the view whole with none — under
    /// `spec`, replied in `reply_schema`'s layout. With `keep`, it stays
    /// subscribed as that id from the cursor it answers with, held for
    /// [`Self::take_pushed`] until a sync no longer names it.
    pub(crate) fn submit_delta_read(
        &mut self,
        view: Target,
        from: Option<DeltaCursor>,
        reply_schema: &Arc<Schema>,
        spec: &[u8],
        keep: Option<SubId>,
    ) -> Sent<(ScanReply, DeltaCursor)> {
        let slot = |to| Slot::Rows {
            train: Train::new(view.tid, reply_schema),
            to: RowsTo::Delta { to, keep },
        };
        let item = multi_frame::DeltaPollItem {
            view,
            from,
            reply_layout: reply_schema.layout().layout_digest(),
            spec,
        };
        self.request(slot, |t| {
            t.frame(|out| multi_frame::encode_delta_poll(out, &[item], keep))
        })
    }

    /// SYNC_PUSHED: bring the subscriptions `held` names up to date, held up
    /// to `wait` while none has anything new, and end every other one of this
    /// connection. With no subscription on the server and no wait it is
    /// answered here, as no request; with a wait it is sent, and the server
    /// holds it for the whole wait.
    pub(crate) fn submit_sync(&mut self, held: &[SubId], wait: Duration) -> Sent<()> {
        let polls = &mut self.inbox.polls;
        polls.subs.retain(|id, _| held.contains(id));
        // An unanswered sync may bring trains nobody is left to take. The wait goes in
        // the wire's milliseconds, rounded up, so a wait shorter than one is still a wait.
        let wait_ms = if polls.subs.values().any(untaken) || !self.inbox.syncing.is_empty() {
            0
        } else {
            u64::try_from(wait.as_nanos().div_ceil(1_000_000)).unwrap_or(u64::MAX)
        };
        if !polls.server_holds && wait_ms == 0 {
            return Sent::ready(Ok(()));
        }
        let named = multi_frame::encode_held(polls.subs.keys().copied());
        let (mut to, sent) = promise();
        let before = self.submitted;
        match self.admit(control_frame(ClientVerb::SyncPushed, Target::from(0), wait_ms, &named)) {
            Ok(()) => {
                self.inbox.syncing.push_back((to, before));
                self.inbox.polls.server_holds = !self.inbox.polls.subs.is_empty();
            }
            Err(why) => to.fulfil(Err(why)),
        }
        sent
    }

    /// What was pushed for subscription `id` since it was last taken: the
    /// blocks in arrival order, and the cursor past everything pushed.
    ///
    /// `Err` is the end of the subscription, which the session then holds no
    /// more: the server ended it, or this connection never held it.
    pub(crate) fn take_pushed(&mut self, id: SubId) -> Held {
        let Entry::Occupied(mut held) = self.inbox.polls.subs.entry(id) else {
            return Err(ClientError::from(format!(
                "subscription {id} is not held on this connection; read from its cursor and subscribe again"
            )));
        };
        match held.get_mut() {
            Ok((blocks, cursor)) => Ok((std::mem::take(blocks), *cursor)),
            Err(_) => held.remove(),
        }
    }

    /// The blocks read for the delta poll's item kept as `id` since they were
    /// last taken, while its train is read; `None` once it ended, its train
    /// and end then taken by [`Self::take_pushed`].
    pub(crate) fn take_reading(&mut self, id: SubId) -> Option<Vec<RawBlock>> {
        self.inbox.polls.reading.get_mut(&id).map(std::mem::take)
    }

    /// Stop holding subscription `id`: what is pushed for it from now on is
    /// dropped unparked. The next sync still tells the server.
    pub(crate) fn release(&mut self, id: SubId) {
        self.inbox.polls.reading.remove(&id);
        self.inbox.polls.subs.remove(&id);
    }

    /// DELTA_POLL of `views`, item `i` kept as [`kept_as`]`(first, i)`: its
    /// train's blocks for [`Self::take_reading`] as they arrive, then for
    /// [`Self::take_pushed`] the cursor it is held at, or the fault that ended
    /// it. A request the session
    /// refuses ends each with the refusal. An id released before its item
    /// ends drops what is left of its train.
    pub(crate) fn submit_delta_poll(&mut self, first: SubId, views: &[multi_frame::DeltaPollItem]) {
        if views.is_empty() {
            return;
        }
        // Before the request is queued, so a refusal finds every item to end.
        let reading = (0..views.len()).map(|i| (kept_as(first, i), Vec::new()));
        self.inbox.polls.reading.extend(reading);
        let mut slot = Slot::DeltaPoll {
            views: views.iter().map(|v| v.view.tid).collect(),
            at: 0,
            first,
        };
        let queue = |t: &mut ClientTransport| t.frame(|out| multi_frame::encode_delta_poll(out, views, Some(first)));
        match self.admit(queue) {
            Ok(()) => self.inbox.pending.push_back(slot),
            Err(why) => slot.fail(why, &mut self.inbox.polls),
        }
    }

    /// Queue one request — the frames `queue` puts on the transport — and the
    /// slot its reply is read into, which `slot` builds around the promise of
    /// that reply. A request this session refuses is answered with the refusal.
    fn request<T>(
        &mut self,
        slot: impl FnOnce(Promise<T>) -> Slot,
        queue: impl FnOnce(&mut ClientTransport) -> Result<(), usize>,
    ) -> Sent<T> {
        if let Err(why) = self.admit(queue) {
            return Sent::ready(Err(why));
        }
        let (to, sent) = promise();
        self.inbox.pending.push_back(slot(to));
        sent
    }

    /// Queue one request's frames, which `queue` puts on the transport, or the
    /// refusal this session answers it with: the session ended, a cap reached,
    /// or a frame past the ceiling, refused with its size by `queue` — refused
    /// here rather than by the server's ingress cap, which would drop the
    /// connection.
    fn admit(&mut self, queue: impl FnOnce(&mut ClientTransport) -> Result<(), usize>) -> Result<(), ClientError> {
        if let Some(why) = &self.ended {
            return Err(why.clone());
        }
        if self.at_capacity() {
            return Err(ClientError::from(if self.inbox.in_flight() >= MAX_IN_FLIGHT {
                format!("connection has {MAX_IN_FLIGHT} requests in flight")
            } else {
                let queued = self.transport.queued_bytes();
                format!("connection has {queued} unwritten bytes queued, at the {MAX_QUEUED_BYTES}-byte cap")
            }));
        }
        queue(&mut self.transport).map_err(|total| {
            ClientError::from(format!(
                "request frame is {total} bytes, exceeding the {}-byte server ingress cap; split the request",
                gnitz_wire::MAX_FRAME_PAYLOAD
            ))
        })?;
        self.submitted += 1;
        Ok(())
    }

    /// Do the I/O `ready` allows — one read, then one flush; every reply it
    /// completes arrives. `turn` decides when to step again without
    /// waiting and when to park on `interest()`.
    ///
    /// A failure ends the session: every reply still owed arrives as
    /// [`ClientError::ConnectionLost`], after those that completed.
    pub(crate) fn step(&mut self, ready: Interest) {
        if ready.read {
            self.read();
        }
        // Last, so the ciphertext a read queues goes out with this flush.
        if ready.write && self.ended.is_none() {
            match self.transport.flush() {
                Ok(()) => self.refused = self.transport.wants_write(),
                Err(e) => {
                    // A peer gone after answering is still readable.
                    self.read();
                    while self.unread {
                        self.read();
                    }
                    self.end(ClientError::ConnectionLost(e));
                }
            }
        }
    }

    /// Step once, waiting on `host` only when the socket must report an edge
    /// first. A read the last step left unfinished is stepped again without
    /// waiting, since the socket has no new edge to report; so is a write
    /// while the last flush left no bytes the socket refused, since a socket
    /// takes bytes until it refuses them, and asking the host first would cost
    /// a wait per request. Otherwise it parks on `interest()`. A step that
    /// waits on nothing first asks the host's [`Host::poll_proceed`].
    ///
    /// `Closed` when the session will answer nothing more: it ended, or the
    /// reply awaited belongs to a session since replaced.
    pub(crate) fn turn(&mut self, host: &mut dyn Host, cx: &mut Context<'_>) -> Poll<Result<(), ClientError>> {
        let want = self.interest();
        let ready = if self.unread || (want.write && !self.refused) {
            ready!(host.poll_proceed(cx));
            match self.unread {
                true => Interest::READ,
                false => Interest::WRITE,
            }
        } else if want.is_empty() {
            return Poll::Ready(Err(ClientError::Closed));
        } else {
            match ready!(host.poll_io(want, cx)) {
                Ok(ready) => ready,
                // An interrupt leaves the session as it stood.
                Err(e @ ClientError::Interrupted(_)) => return Poll::Ready(Err(e)),
                // A wait that failed is the connection's end, which every reply
                // owed arrives as.
                Err(e) => {
                    self.end(match e {
                        ClientError::Protocol(lost) => ClientError::ConnectionLost(lost),
                        e => e,
                    });
                    return Poll::Ready(Ok(()));
                }
            }
        };
        self.step(ready);
        Poll::Ready(Ok(()))
    }

    /// Step until `ready` yields, asking it before each step: a step with
    /// nothing outstanding is `Closed`, so an answer already in hand is taken
    /// first.
    pub(crate) fn poll_until<R>(
        &mut self,
        host: &mut dyn Host,
        cx: &mut Context<'_>,
        mut ready: impl FnMut(&mut Session) -> Option<R>,
    ) -> Poll<Result<R, ClientError>> {
        loop {
            if let Some(r) = ready(self) {
                return Poll::Ready(Ok(r));
            }
            ready!(self.turn(host, cx))?;
        }
    }

    /// One read of the socket, each frame it completes fed to the head slot. A
    /// failure ends the session.
    fn read(&mut self) {
        self.unread = false;
        if self.ended.is_some() {
            return;
        }
        match self.transport.read(|buf| self.inbox.feed(buf)) {
            Ok(more) => self.unread = more,
            Err(e) => self.end(ClientError::ConnectionLost(e)),
        }
    }

    /// Whether a cap [`Self::submit`] refuses on is reached. A driver that can
    /// wait leaves the request where it is, which is what turns a cap into
    /// back-pressure rather than an error. Each cap implies its own interest
    /// bit, so gating on it loses no wakeup.
    pub(crate) fn at_capacity(&self) -> bool {
        self.inbox.in_flight() >= MAX_IN_FLIGHT || self.transport.queued_bytes() >= MAX_QUEUED_BYTES
    }

    /// `READ` while any request is unanswered; `WRITE` while bytes remain queued
    /// or rustls has ciphertext to ship. Nothing once the session has ended.
    pub(crate) fn interest(&self) -> Interest {
        if self.ended.is_some() {
            return Interest::NONE;
        }
        Interest {
            read: self.inbox.in_flight() > 0,
            write: self.transport.wants_write(),
        }
    }

    /// Whether this session has ended, and refuses work.
    pub(crate) fn is_closed(&self) -> bool {
        self.ended.is_some()
    }

    /// What ended this session; `None` while it is open.
    pub(crate) fn ended(&self) -> Option<&ClientError> {
        self.ended.as_ref()
    }

    /// Fail every unanswered request with `why` and refuse further work. The shutdown
    /// shows the server EOF now rather than when the session drops.
    pub(crate) fn end(&mut self, why: ClientError) {
        if self.ended.is_some() {
            return;
        }
        self.transport.close();
        self.inbox.fail_all(&why);
        self.ended = Some(why);
    }
}

impl Slot {
    /// Take one reply frame; whether that answered the slot, with its reply
    /// or with the refusal this frame is. `Err` is a frame this slot cannot
    /// have been sent, which ends the session.
    fn feed(
        &mut self,
        ctrl: DecodedControl,
        mut buf: FrameBytes<'_>,
        polls: &mut Polls,
    ) -> Result<bool, ProtocolError> {
        let named = ctrl.hdr.target_id;
        // The relation this frame must name. Replies arrive in request order,
        // so a frame naming another would decode under the wrong schema
        // silently; make it loud.
        let want = match self {
            Slot::Ack { tid, .. } | Slot::Pushed { tid, .. } => Some(*tid),
            Slot::DeltaPoll { views, at, .. } => Some(views[*at]),
            Slot::Rows { train, .. } => Some(train.tid),
            Slot::Resolve { .. } | Slot::Header { .. } | Slot::Repl { .. } => None,
        };
        if let Some(fault) = ctrl.fault(&buf) {
            let refused = ClientError::Refused(fault);
            // A DELTA_POLL fault naming a view ends that view's position alone;
            // every other fault ends the request.
            return match (&mut *self, want) {
                (Slot::DeltaPoll { views, at, first }, Some(view)) if named != 0 => {
                    if named != view {
                        return Err(out_of_order(view, named));
                    }
                    polls.poll_end(kept_as(*first, *at), Err(refused));
                    *at += 1;
                    Ok(*at == views.len())
                }
                (Slot::Pushed { .. }, Some(view)) if named != 0 && named != view => Err(out_of_order(view, named)),
                _ => {
                    self.fail(refused, polls);
                    Ok(true)
                }
            };
        }
        if let Some(want) = want.filter(|&want| want != named) {
            return Err(out_of_order(want, named));
        }
        match (&mut *self, ctrl.data.clone()) {
            // A replication piece carries its member's shape record whether or
            // not it carries rows.
            (Slot::Repl { train, .. }, block) if ctrl.hdr.flags.continuation => {
                let piece = gnitz_wire::repl::Piece::read(&ctrl.hdr).map_err(ProtocolError::DecodeError)?;
                train.take(piece, &mut buf, ctrl.blob.clone(), block)?;
            }
            (_, None) => {}
            (Slot::DeltaPoll { at, first, .. }, Some(block)) => {
                if let Some(blocks) = polls.reading.get_mut(&kept_as(*first, *at)) {
                    blocks.push(own_block(&mut buf, block));
                }
            }
            (Slot::Pushed { sub, blocks, .. }, Some(block)) => {
                if matches!(polls.subs.get(sub), Some(Ok(_))) {
                    blocks.push(own_block(&mut buf, block));
                }
            }
            (Slot::Rows { train, .. }, Some(r)) => train.take(&mut buf, r, ctrl.hdr.flags.continuation)?,
            (Slot::Ack { .. } | Slot::Resolve { .. } | Slot::Header { .. } | Slot::Repl { .. }, Some(_)) => {
                return Err(ProtocolError::DecodeError(
                    "a data block on a reply that carries no rows".into(),
                ));
            }
        }

        if let Slot::Rows {
            train,
            to: RowsTo::Page { worker_ends, .. },
        } = &mut *self
            && ctrl.hdr.flags.scan_last
        {
            worker_ends.push(train.rows);
        }
        if ctrl.hdr.flags.continuation {
            return Ok(false);
        }

        // The train terminated; a train slot's last block is still in `buf`.
        let cursor = || {
            ctrl.hdr
                .delta_cursor()
                .ok_or_else(|| ProtocolError::DecodeError("a delta-poll terminal at round 0".into()))
        };
        match self {
            Slot::Ack { to, .. } => to.fulfil(Ok(ctrl.hdr.arg0)),
            Slot::Header { to } => to.fulfil(Ok(ctrl.hdr)),
            Slot::Repl { train, to } => to.fulfil(Ok(train.finish(ctrl.hdr.arg0)?)),
            Slot::Resolve { to } => to.fulfil(Ok(resolve_descriptor(&ctrl, &buf)?)),
            Slot::Rows { train, to } => {
                // The frame is taken out of `buf`, so a frame the transport handed over whole
                // becomes the batch.
                let last = (ctrl.data.clone()).map(|block| FrameBlock { frame: std::mem::take(&mut buf), block });
                let batch = train.finish(last)?;
                match to {
                    RowsTo::Scan(to) => to.fulfil(Ok(ScanReply { batch, lsn: Some(ctrl.hdr.arg0) })),
                    RowsTo::Scans { next, replies, to } => {
                        replies.push(ScanReply { batch, lsn: Some(ctrl.hdr.arg0) });
                        if let Some(following) = next.pop() {
                            *train = following;
                            return Ok(false);
                        }
                        to.fulfil(Ok(std::mem::take(replies)))
                    }
                    RowsTo::Page { worker_ends, to } => {
                        // The next page's rows are shared over the stores this one
                        // names, so a page naming none is no reply to a page request.
                        if worker_ends.is_empty() {
                            return Err(ProtocolError::DecodeError("a snapshot page naming no worker".into()));
                        }
                        let worker_ends = std::mem::take(worker_ends);
                        to.fulfil(Ok(SnapshotPage { batch, worker_ends }))
                    }
                    RowsTo::Delta { to, keep } => {
                        let cursor = cursor()?;
                        if let Some(id) = *keep {
                            polls.kept(id, cursor);
                        }
                        to.fulfil(Ok((ScanReply { batch, lsn: None }, cursor)))
                    }
                }
            }
            Slot::DeltaPoll { views, at, first } => {
                polls.poll_end(kept_as(*first, *at), Ok(cursor()?));
                *at += 1;
                if *at < views.len() {
                    return Ok(false);
                }
            }
            Slot::Pushed { sub, blocks, .. } => polls.holder_end(*sub, std::mem::take(blocks), Ok(cursor()?)),
        }
        Ok(true)
    }

    /// The request ended unanswered: `why` is its reply, and the end of each
    /// view a delta poll had yet to answer.
    fn fail(&mut self, why: ClientError, polls: &mut Polls) {
        match self {
            Slot::Ack { to, .. } => to.fulfil(Err(why)),
            Slot::Header { to } => to.fulfil(Err(why)),
            Slot::Repl { to, .. } => to.fulfil(Err(why)),
            Slot::Resolve { to } => to.fulfil(Err(why)),
            Slot::Rows { to, .. } => match to {
                RowsTo::Scan(to) => to.fulfil(Err(why)),
                RowsTo::Scans { to, .. } => to.fulfil(Err(why)),
                RowsTo::Delta { to, .. } => to.fulfil(Err(why)),
                RowsTo::Page { to, .. } => to.fulfil(Err(why)),
            },
            Slot::DeltaPoll { views, at, first } => {
                for at in *at..views.len() {
                    polls.poll_end(kept_as(*first, at), Err(why.clone()));
                }
            }
            Slot::Pushed { sub, blocks, .. } => polls.holder_end(*sub, std::mem::take(blocks), Err(why)),
        }
    }
}

/// The frame of a request that is its control block alone: `verb` naming
/// `target`, with `arg0` and `blob`.
fn control_frame(
    verb: ClientVerb,
    target: Target,
    arg0: u64,
    blob: &[u8],
) -> impl FnOnce(&mut ClientTransport) -> Result<(), usize> + '_ {
    move |t| t.frame(|out| append_frame(out, &ControlHeader::naming(verb, target, arg0), blob, None))
}

/// A reply frame naming a relation the head slot's position does not expect.
fn out_of_order(want: u64, got: u64) -> ProtocolError {
    ProtocolError::DecodeError(format!("reply out of order: expected target {want}, got {got}"))
}

/// A RESOLVE train as its descriptor; `None` when the reply names no relation.
fn resolve_descriptor(ctrl: &DecodedControl, frame: &[u8]) -> Result<Option<Arc<RelDescriptor>>, ProtocolError> {
    if ctrl.hdr.target_id == 0 {
        return Ok(None);
    }
    let desc = RelDescriptorBlob::decode(&frame[ctrl.blob.clone()]).map_err(ProtocolError::DecodeError)?;
    let schema = Arc::new(Schema::from_record(desc.schema).map_err(ProtocolError::DecodeError)?);
    Ok(Some(Arc::new(RelDescriptor {
        tid: ctrl.hdr.target_id,
        class: desc.class,
        pk_repeats: desc.pk_repeats,
        serial: desc.serial,
        schema,
        indexes: desc.indexes,
        reach: desc.reach,
        token: ctrl.hdr.arg0,
    })))
}

/// `n` fresh subscription ids, of which the first is returned: `next_sub`
/// moves past them.
pub(crate) fn draw_subs(next_sub: &mut SubId, n: usize) -> SubId {
    let first = *next_sub;
    *next_sub = kept_as(first, n);
    first
}

/// How a [`DeltaPoll`] item ended: the subscription it is kept as and the
/// cursor it is held at, or the fault that ended it.
pub(crate) type PollEnd = Result<(SubId, DeltaCursor), ClientError>;

/// A delta poll in flight: `items` in one request, answered in order, each
/// parked in the session as the subscription it is kept as. Dropping it
/// releases every item whose end was not taken, which drops what is left of
/// its train. A subscription it kept is its caller's only once recorded where
/// the next sync names it from.
pub(crate) struct DeltaPoll<'s> {
    session: &'s mut Session,
    first: SubId,
    /// The item being answered: the end of every one before it was taken.
    at: usize,
    items: usize,
}

impl Drop for DeltaPoll<'_> {
    fn drop(&mut self) {
        for i in self.at..self.items {
            self.session.release(kept_as(self.first, i));
        }
    }
}

impl<'s> DeltaPoll<'s> {
    /// Poll `items`, each kept as a subscription whose id is drawn from
    /// `next_sub`, which moves past them.
    pub(crate) fn start(session: &'s mut Session, next_sub: &mut SubId, items: &[multi_frame::DeltaPollItem]) -> Self {
        let first = draw_subs(next_sub, items.len());
        session.submit_delta_poll(first, items);
        DeltaPoll {
            session,
            first,
            at: 0,
            items: items.len(),
        }
    }

    /// The blocks read for the item being answered since they were last
    /// taken, and its end once it ended. Taking an end moves on to the next
    /// item.
    pub(crate) fn take(&mut self) -> (Vec<RawBlock>, Option<PollEnd>) {
        let id = kept_as(self.first, self.at);
        if let Some(read) = self.session.take_reading(id) {
            return (read, None);
        }
        self.at += 1;
        match self.session.take_pushed(id) {
            Ok((read, next)) => (read, Some(Ok((id, next)))),
            Err(e) => (Vec::new(), Some(Err(e))),
        }
    }

    /// Step the session until it has read more.
    pub(crate) fn turn(&mut self, host: &mut dyn Host, cx: &mut Context<'_>) -> Poll<Result<(), ClientError>> {
        self.session.turn(host, cx)
    }
}

#[cfg(test)]
#[path = "tests/connection.rs"]
mod tests;

#[cfg(test)]
#[path = "fuzz/connection.rs"]
mod fuzz;

#[cfg(test)]
#[path = "benches/connection.rs"]
mod bench;
