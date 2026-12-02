//! Client connections: their limits, the inbound budget and deframed frame
//! queue, the armed recv, the send loop and its eviction, the cork a
//! connection's task coalesces its replies in, and how a connection ends.
//! Nothing here submits: every SQE ships with the loop's own submit, before the
//! task awaiting it can run.

use gnitz_foundation::{gnitz_debug, gnitz_warn};
use std::mem::MaybeUninit;
use std::os::fd::{FromRawFd, OwnedFd};

use gnitz_wire::{Deframer, FrameBuf, FrameLenError, HANDSHAKE_FRAME_MAX, MAX_FRAME_PAYLOAD};

use super::*;
use crate::runtime::sync::{Either, Level, WakeQueue, select2};
use crate::runtime::w2m::W2mSlot;

/// The ceilings and deadlines a reactor's connections are held to, fixed for its
/// life. Startup resolves them from the environment; a test that has to wait one
/// out picks its own instead, which is why they are arguments rather than
/// globals.
#[derive(Clone, Copy)]
pub(crate) struct Limits {
    /// Ceiling on in-flight inbound frame payload bytes, across every
    /// connection.
    pub inbound_cap: usize,
    /// One connection's share of `inbound_cap`: once the frames it has queued
    /// for its task, and the one it is receiving, weigh more than this, its
    /// recv is not re-armed until the task takes them back under it or takes
    /// every queued one.
    pub conn_inbound_share: usize,
    /// One kernel send making no progress for this long evicts the client
    /// (`GNITZ_CLIENT_SEND_TIMEOUT_MS`). A peer that stops reading holds its
    /// connection, the copies of every frame given back while its replies
    /// waited, and each worker's unsent train for those replies until then; it
    /// is the only reaper for a TCP peer that keeps acknowledging at a zero
    /// window and for an AF_UNIX peer, which no keepalive reaches.
    pub client_send_timeout: Duration,
    /// Ceiling on open client connections, across every listener and
    /// transport (`GNITZ_MAX_CONNS`). A connection accepted past it is closed
    /// at once.
    pub max_conns: usize,
    /// Ceiling on the frame bytes the writes spanning several frames hold
    /// together, across every connection (`GNITZ_WRITE_SPAN_BYTES`): half of
    /// `inbound_cap` unless set lower, so open writes leave the other half to
    /// the frames in progress beside them. A write whose next frame would pass
    /// it is refused, its frames dropped as they arrive.
    pub write_span_cap: usize,
}

impl Limits {
    /// The server's, resolved from the environment.
    pub(crate) fn from_env() -> Limits {
        // A quarter of the process memory budget within the bounds below, or a
        // `GNITZ_INBOUND_MEM_BYTES` no lower than the floor. A fraction of the
        // *actual* budget scales with the deployment where a flat constant would
        // OOM a mid-size box yet never trip in a small container. The floor
        // admits at least one max-size frame on even a tiny budget; the ceiling
        // caps the default on a large box, where a quarter of RAM would be an
        // excessive inbound reserve.
        const INBOUND_CAP_FLOOR: usize = MAX_FRAME_PAYLOAD;
        const INBOUND_CAP_CEIL: usize = 4 << 30;
        let host = gnitz_foundation::host::available_memory_bytes();
        let default = (host / 4).clamp(INBOUND_CAP_FLOOR, INBOUND_CAP_CEIL);
        let inbound_cap = gnitz_foundation::env::env_num_in("GNITZ_INBOUND_MEM_BYTES", default, INBOUND_CAP_FLOOR..);
        let max_conns = gnitz_foundation::env::env_num("GNITZ_MAX_CONNS", 256);
        Limits {
            inbound_cap,
            // Every connection at its share together stays under the cap, so
            // what one has queued never refuses another's frame.
            conn_inbound_share: inbound_cap / max_conns,
            client_send_timeout: Duration::from_millis(gnitz_foundation::env::env_num(
                "GNITZ_CLIENT_SEND_TIMEOUT_MS",
                30_000,
            )),
            max_conns,
            write_span_cap: gnitz_foundation::env::env_num_in(
                "GNITZ_WRITE_SPAN_BYTES",
                inbound_cap / 2,
                1..=inbound_cap / 2,
            ),
        }
    }
}

/// A capped running total. Each [`Charge`] counts toward it until dropped.
pub(crate) struct Budget {
    held: Cell<usize>,
    cap: usize,
}

impl Budget {
    pub(crate) fn new(cap: usize) -> Rc<Budget> {
        Rc::new(Budget { held: Cell::new(0), cap })
    }

    pub(crate) fn held(&self) -> usize {
        self.held.get()
    }

    pub(crate) fn cap(&self) -> usize {
        self.cap
    }

    /// Count `weight` toward the total, or `None` if that would pass the cap.
    pub(crate) fn charge(self: &Rc<Self>, weight: usize) -> Option<Charge> {
        let held = self.held.get().checked_add(weight).filter(|&h| h <= self.cap)?;
        self.held.set(held);
        Some(Charge { budget: Rc::clone(self), weight })
    }
}

/// `weight` counted toward a [`Budget`] for as long as this lives.
pub(crate) struct Charge {
    budget: Rc<Budget>,
    weight: usize,
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.budget.held.update(|v| v - self.weight);
    }
}

/// One complete inbound frame payload, charged to the inbound [`Budget`] for as
/// long as it lives. The charge is the payload's length; its buffer, from
/// [`gnitz_wire::frame_buf`]'s pool, may be up to twice that, and the pool's
/// own bound caps the difference.
pub(crate) struct RecvBuf {
    buf: FrameBuf,
    charge: Charge,
}

impl RecvBuf {
    pub(crate) fn as_slice(&self) -> &[u8] {
        &self.buf
    }

    /// `bytes` as a frame charged to a budget of its own, which nothing else
    /// draws on.
    #[cfg(test)]
    pub(crate) fn detached(bytes: &[u8]) -> RecvBuf {
        let charge = Budget::new(bytes.len())
            .charge(bytes.len())
            .expect("the budget is the frame's size");
        RecvBuf { buf: bytes.to_vec().into(), charge }
    }
}

/// Why a connection's recv side ended. Logged once, where the reactor retires
/// the connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RecvEnd {
    /// EOF or a `close_notify`: the peer is done.
    PeerClosed,
    /// The recv itself failed (`-ECONNRESET`, `-EBADF`, …).
    Socket,
    /// A declared frame payload above the connection's frame ceiling.
    Oversize,
    /// The declared frame's `want` bytes would push the inbound budget past its cap.
    CapBreach { want: usize },
    /// The declared frame's `len`-byte buffer could not be allocated.
    Alloc { len: usize },
    /// The bytes did not parse as this transport's framing.
    Protocol,
    /// The connection's [`Session`] refused the bytes, for this reason.
    Session(String),
}

impl std::fmt::Display for RecvEnd {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RecvEnd::PeerClosed => f.write_str("the peer closed"),
            RecvEnd::Socket => f.write_str("the recv failed"),
            RecvEnd::Oversize => f.write_str("a frame over the frame ceiling"),
            RecvEnd::CapBreach { want } => write!(f, "a {want}-byte frame would pass the inbound cap"),
            RecvEnd::Alloc { len } => write!(f, "a {len}-byte frame could not be allocated"),
            RecvEnd::Protocol => f.write_str("a framing violation"),
            RecvEnd::Session(why) => write!(f, "the session refused the bytes: {why}"),
        }
    }
}

impl From<FrameLenError> for RecvEnd {
    fn from(e: FrameLenError) -> Self {
        match e {
            FrameLenError::Zero => RecvEnd::Protocol,
            FrameLenError::Oversize { .. } => RecvEnd::Oversize,
            FrameLenError::Alloc { len } => RecvEnd::Alloc { len },
        }
    }
}

/// The inbound half of one client connection its tasks reach: the frames its
/// recvs have completed, the single task awaiting them, and what admits the
/// next.
#[derive(Default)]
struct FrameSink {
    /// Complete messages awaiting pickup by [`Peer::recv`], and the one task
    /// awaiting them. A queue, not a slot: with one slot a pipelined client
    /// deadlocks once the kernel socket buffer fills.
    frames: WakeQueue<RecvBuf>,
    /// What this connection holds of the inbound budget outside its task: the
    /// frames queued in `frames` and the payload in progress, charged from its
    /// header. Read only while the connection is not gone: a retire refunds
    /// what it discards without counting it off here.
    held: usize,
    /// The handshake admitted the client. Until then [`HANDSHAKE_FRAME_MAX`]
    /// is the largest payload; the deframer caps every one at
    /// [`MAX_FRAME_PAYLOAD`].
    admitted: bool,
}

impl FrameSink {
    /// Deframe `src` through `deframer`, the connection's own, queueing every
    /// frame it completes. Each payload in progress is charged to `budget`
    /// from its header on.
    fn feed(&mut self, budget: &Rc<Budget>, deframer: &mut Deframer<Charge>, mut src: &[u8]) -> Result<(), RecvEnd> {
        let (admitted, held) = (self.admitted, &mut self.held);
        while let Some((buf, charge)) = deframer.feed(&mut src, |len| {
            if !admitted && len > HANDSHAKE_FRAME_MAX {
                return Err(RecvEnd::Oversize);
            }
            // A 64-byte floor per frame, so a flood of tiny frames is bounded
            // by frame count as well as bytes.
            let want = len.max(64);
            let charge = budget.charge(want).ok_or(RecvEnd::CapBreach { want })?;
            *held += want;
            Ok(charge)
        })? {
            self.frames.push(RecvBuf { buf: buf.into_owned(), charge });
        }
        Ok(())
    }

    /// Take a completed frame without parking.
    fn try_recv(&mut self) -> Option<RecvBuf> {
        self.frames.pop().inspect(|f| self.held -= f.charge.weight)
    }

    /// Whether the connection holds more than `share` of the budget outside its
    /// task with a frame queued for it. A payload in progress past the share
    /// with nothing queued is still received: no take of the task's could bring
    /// it under.
    fn over(&self, share: usize) -> bool {
        self.held > share && self.frames.is_ready()
    }
}

/// One client connection: its socket and the frames deframed off it. The socket
/// closes with the last holder, and every SQE naming it is queued through one.
struct ClientConn {
    fd: OwnedFd,
    /// Held, never read: dropped after `fd`, it frees the place under the
    /// connection cap.
    _slot: Charge,
    q: RefCell<FrameSink>,
    /// Set by [`Self::retire`]: no frame is delivered any more.
    gone: Cell<bool>,
    /// `None` on a plain socket.
    session: Option<Rc<dyn Session>>,
}

impl ClientConn {
    fn fd(&self) -> i32 {
        self.fd.as_raw_fd()
    }

    fn is_gone(&self) -> bool {
        self.gone.get()
    }

    /// Finish the connection and discard the frames it queued. The socket stays
    /// open for what [`Peer::close`] sends before shutting it down.
    fn retire(&self) {
        if self.gone.replace(true) {
            return;
        }
        let mut q = self.q.borrow_mut();
        q.frames.clear();
        q.frames.close();
    }

    /// [`Self::retire`], and shut the socket down now: the client is owed
    /// nothing more, and a send on it fails at once. `shutdown(SHUT_RDWR)`
    /// errors out a pending recv or send on the socket, which `close` would
    /// not; a peer already gone is not an error.
    fn fail(&self) {
        self.retire();
        // SAFETY: the connection's own fd, open while `self` lives; shutdown
        // reads or writes no memory.
        unsafe { libc::shutdown(self.fd(), libc::SHUT_RDWR) };
    }
}

/// The codec between a connection's socket and its frames: it turns the bytes
/// a recv lands into the plaintext the frames are deframed from, and the
/// replies into the records the socket is sent. It does no I/O; the
/// connection's one task sends every record, so they leave in the order they
/// were sealed. A plain socket has none: its bytes are the frames.
pub(crate) trait Session {
    /// `cipher`, the bytes one recv landed: hand their plaintext to `plain`, in
    /// order, ending at its first refusal.
    fn ingest(&self, cipher: &[u8], plain: &mut dyn FnMut(&[u8]) -> Result<(), RecvEnd>) -> Result<(), RecvEnd>;
    /// Whether records no reply asked for await a [`Self::seal`]: a handshake
    /// flight, or the alert that refuses what was ingested.
    fn owes(&self) -> bool;
    /// The records of all of `plain`, behind every record owed.
    fn seal(&self, plain: &[u8]) -> Vec<u8>;
    /// The goodbye's records, behind every record owed.
    fn close(&self) -> Vec<u8>;
}

/// The most plaintext one [`Session::seal`] is handed, and so about how much
/// one send under a session carries.
const SEAL_TURN_BYTES: usize = 256 * 1024;

/// Size of a plain connection's carry, which a recv lands in unless the
/// deframer's payload in progress takes it.
const CARRY_BYTES: usize = 32 * 1024;

/// Size of the carry of a connection under a session, which every recv lands in.
const CIPHER_WINDOW_BYTES: usize = 64 * 1024;

/// The reactor's connection state: every connection it receives on, the
/// budgets connections are charged to, and their limits.
pub(super) struct Conns {
    /// Every connection the reactor receives on, by the key its recv's
    /// user_data carries: those with a recv in flight, and those in `unarmed`.
    recvs: RefCell<Slab<RecvSide>>,
    /// The keys of the connections with no recv in flight: new, or over their
    /// `Limits::conn_inbound_share` until their task takes frames back under it.
    unarmed: RefCell<Vec<usize>>,
    /// The OOM guard shared by every connection, charged per inbound frame.
    inbound: Rc<Budget>,
    /// Open client connections under `Limits::max_conns`; each [`ClientConn`]
    /// holds one charge of it.
    slots: Rc<Budget>,
    /// The frames every connection's open write holds, under
    /// `Limits::write_span_cap`.
    spans: Rc<Budget>,
    limits: Limits,
}

impl Conns {
    pub(super) fn new(limits: Limits) -> Self {
        Conns {
            recvs: RefCell::new(Slab::new()),
            unarmed: RefCell::new(Vec::new()),
            inbound: Budget::new(limits.inbound_cap),
            slots: Budget::new(limits.max_conns),
            spans: Budget::new(limits.write_span_cap),
            limits,
        }
    }
}

/// The receiving side of a connection the reactor receives on: the memory its
/// recv lands in, which only this entry names, and the deframer over it.
struct RecvSide {
    conn: Rc<ClientConn>,
    carry: Box<[MaybeUninit<u8>]>,
    deframer: Deframer<Charge>,
}

impl RecvSide {
    /// The recv [`Reactor::arm_recvs`] queued landed `n` bytes: queue the
    /// frames they complete on the connection, charged to `budget`.
    ///
    /// # Safety
    /// `n` counts the bytes that recv wrote, at the head of its window.
    unsafe fn ingest(&mut self, n: usize, budget: &Rc<Budget>) -> Result<(), RecvEnd> {
        let RecvSide { conn, carry, deframer } = self;
        let sink = &mut *conn.q.borrow_mut();
        match &conn.session {
            None => {
                // SAFETY: the caller's contract.
                let src = unsafe { deframer.landed(carry, n) };
                sink.feed(budget, deframer, src)
            }
            Some(session) => {
                // SAFETY: the caller's contract; the window was the carry.
                let cipher = unsafe { carry[..n].assume_init_ref() };
                let ingested = session.ingest(cipher, &mut |plain| sink.feed(budget, deframer, plain));
                if session.owes() {
                    // For [`Peer::recv`], parked on the frames.
                    sink.frames.wake();
                }
                ingested
            }
        }
    }
}

/// An owned client-bound payload whose bytes stay in place when it moves.
pub(crate) enum SendBody {
    Owned(Vec<u8>),
    Slot(W2mSlot),
    /// Bytes several connections are sent.
    Shared(Rc<Vec<u8>>),
}

impl SendBody {
    fn bytes(&self) -> &[u8] {
        match self {
            SendBody::Owned(b) => b,
            SendBody::Slot(s) => s.frame_bytes(),
            SendBody::Shared(b) => b,
        }
    }

    /// `fut`'s output, awaited while holding this body: should the body's W2M
    /// ring be given back meanwhile ([`W2mSlot::poll_give_back`]), its bytes
    /// are copied out of the ring, so no slot waits on what `fut` waits on.
    /// `fut` must not read the body.
    async fn holding<F: Future>(&mut self, fut: F) -> F::Output {
        let mut fut = std::pin::pin!(fut);
        std::future::poll_fn(|cx| {
            if let Poll::Ready(out) = fut.as_mut().poll(cx) {
                return Poll::Ready(out);
            }
            if let SendBody::Slot(s) = self
                && s.poll_give_back(cx).is_ready()
            {
                s.detach();
            }
            Poll::Pending
        })
        .await
    }
}

/// This client's connection is finished.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct PeerGone;

/// A failed accept is retried after this long, so closing connections get a
/// window to free fds.
const ACCEPT_REARM_BACKOFF: Duration = Duration::from_millis(50);

impl Reactor {
    /// The next socket accepted on `listener`. A failed accept is retried after
    /// [`ACCEPT_REARM_BACKOFF`], so an error that persists — fd exhaustion
    /// above all, which closing connections relieve — is not retried in a hot loop.
    ///
    /// Not cancel-safe: a future dropped mid-accept leaves an op whose later
    /// result is a raw fd nothing owns.
    pub(crate) async fn accept(self, listener: BorrowedFd<'static>) -> OwnedFd {
        loop {
            let sqe = opcode::Accept::new(
                types::Fd(listener.as_raw_fd()),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            )
            .build();
            // SAFETY: the SQE names no memory, and `listener` is open for the
            // process's life.
            let (res, ()) = unsafe { self.push_op(sqe, ()) }.await;
            if res >= 0 {
                // SAFETY: a fresh fd from the kernel, owned by nothing else.
                return unsafe { OwnedFd::from_raw_fd(res) };
            }
            self.sleep(ACCEPT_REARM_BACKOFF).await;
        }
    }

    /// A connection over `fd`, charging frames to the inbound budget, under
    /// the session `session` builds if it builds one; the reactor receives on
    /// it until the recv side ends. `None`, closing `fd` with no session built,
    /// at the connection cap.
    pub(crate) fn connect(self, fd: OwnedFd, session: impl FnOnce() -> Option<Rc<dyn Session>>) -> Option<Peer> {
        let Some(slot) = self.conns.slots.charge(1) else {
            gnitz_warn!(
                "connection cap {} reached; closing fd={}",
                self.conns.slots.cap(),
                fd.as_raw_fd()
            );
            return None;
        };
        let session = session();
        let carry = Box::new_uninit_slice(match session {
            None => CARRY_BYTES,
            Some(_) => CIPHER_WINDOW_BYTES,
        });
        let conn = Rc::new(ClientConn {
            fd,
            _slot: slot,
            q: RefCell::default(),
            gone: Cell::new(false),
            session,
        });
        let key = self.conns.recvs.borrow_mut().insert(RecvSide {
            conn: Rc::clone(&conn),
            carry,
            deframer: Deframer::default(),
        });
        self.conns.unarmed.borrow_mut().push(key);
        Some(Peer {
            reactor: self,
            conn,
            egress: Vec::new(),
            fence: None,
        })
    }

    pub(super) fn handle_recv_cqe(self, key: usize, res: i32) {
        let mut recvs = self.conns.recvs.borrow_mut();
        let side = recvs.get_mut(key).expect("a recv's entry lives until its CQE");
        let end = match res {
            // Retired while this recv was in flight: its bytes are discarded,
            // and `arm_recvs` lets go of the entry.
            _ if side.conn.is_gone() => None,
            ..0 => Some(RecvEnd::Socket),
            0 => Some(RecvEnd::PeerClosed),
            // SAFETY: this CQE completes the recv `arm_recvs` queued, and `n`
            // counts the bytes it wrote.
            n => unsafe { side.ingest(n as usize, &self.conns.inbound) }.err(),
        };
        let Some(end) = end else {
            return self.conns.unarmed.borrow_mut().push(key);
        };
        let side = recvs.remove(key);
        let fd = side.conn.fd();
        if let RecvEnd::PeerClosed = end {
            gnitz_debug!("reactor: fd={fd} recv side ended: {end}");
            // The client closed its sending side. Frames already queued are
            // still delivered, and replies still go out.
            return side.conn.q.borrow_mut().frames.close();
        }
        gnitz_warn!(
            "reactor: fd={fd} recv side ended: {end} (res={res}, inbound held={} of {} B)",
            self.conns.inbound.held(),
            self.conns.inbound.cap(),
        );
        // A session owing the client its alert leaves the socket to the
        // connection's task, which sends it ahead of the shutdown. Otherwise the
        // client is owed nothing, and possibly not reading.
        if side.conn.session.as_ref().is_some_and(|s| s.owes()) {
            side.conn.retire();
        } else {
            side.conn.fail();
        }
    } // `side` drops: the reactor's hold on the connection ends

    /// Arm the recv of every connection with none in flight, and let go of
    /// every one that is gone. A connection [`over`](FrameSink::over) its
    /// share stays unarmed, the socket's bytes left in the kernel, whose flow
    /// control holds the client off. Run ahead of every submit, so a pass that
    /// took frames arms before the loop sleeps.
    pub(super) fn arm_recvs(self) {
        if self.conns.unarmed.borrow().is_empty() {
            return;
        }
        let share = self.conns.limits.conn_inbound_share;
        let mut recvs = self.conns.recvs.borrow_mut();
        self.conns.unarmed.borrow_mut().retain(|&key| {
            let RecvSide { conn, carry, deframer } = &mut recvs[key];
            if conn.is_gone() {
                recvs.remove(key); // the reactor's hold on the connection ends
                return false;
            }
            if conn.q.borrow().over(share) {
                return true;
            }
            // On a plain socket the recv lands in the deframer's window over
            // the carry, so a large payload lands in place.
            let w = match conn.session {
                None => deframer.window(carry),
                Some(_) => &mut carry[..],
            };
            let sqe = opcode::Recv::new(types::Fd(conn.fd()), w.as_mut_ptr().cast(), w.len() as u32).build();
            // SAFETY: the window is the entry's carry or its deframer's payload
            // in progress, which nothing touches until the CQE. Only that CQE
            // removes entry `key` or puts it back in `unarmed`, and the entry
            // holds them and the connection (so the fd); nothing cancels a recv
            // by its user_data, so the key needs no generation.
            unsafe { self.push(sqe, udata(KIND_RECV, key as u64)) };
            false
        });
    }
}

/// Ceiling on a concatenation of client-bound frames (coalesced scan heads, corked
/// replies): the copy paid to save per-frame sends. `fanout_coalesced_egress_bench`
/// measures the trade.
const COALESCE_MAX_BYTES: usize = 32 * 1024;

/// The handle to one client connection, under either transport. Owned by the
/// connection's task; handlers borrow it to send replies. A `PeerGone` from any
/// send or flush means the connection is finished, and every later send or
/// flush refuses too.
pub(crate) struct Peer {
    reactor: Reactor,
    conn: Rc<ClientConn>,
    /// Replies written but not yet sent, concatenated so a run of pipelined
    /// requests leaves as one send. Its allocation is kept from flush to flush
    /// while it is at most twice [`COALESCE_MAX_BYTES`]; a larger one goes back
    /// to [`gnitz_wire::frame_buf`]'s pool.
    egress: Vec<u8>,
    /// A level, and the value it must reach before this peer sends a byte;
    /// see [`Self::fence`]. Left up once reached, which holds nothing back.
    fence: Option<(&'static Level, u64)>,
}

impl Peer {
    /// The budget the frames of every connection's open write are charged
    /// to, capped at [`Limits::write_span_cap`].
    pub(crate) fn write_spans(&self) -> &Rc<Budget> {
        &self.reactor.conns.spans
    }

    /// Admit frames up to [`MAX_FRAME_PAYLOAD`]: the handshake admitted the
    /// client, which until then sends no frame past [`HANDSHAKE_FRAME_MAX`].
    pub(crate) fn admit_full_frames(&self) {
        self.conn.q.borrow_mut().admitted = true;
    }

    /// The client's TCP address; `None` on the AF_UNIX socket.
    pub(crate) fn peer_addr(&self) -> Option<std::net::SocketAddr> {
        // SAFETY: borrowed for one getpeername, never closed: the fd is the connection's.
        let sock = std::mem::ManuallyDrop::new(unsafe { std::net::TcpStream::from_raw_fd(self.conn.fd()) });
        sock.peer_addr().ok()
    }

    /// The next request, shipping what is corked before parking on the client.
    /// `None` once the client is gone or has sent its last request. Not
    /// cancel-safe under a session: see [`Self::recv`].
    pub(crate) async fn next_request(&mut self) -> Option<RecvBuf> {
        self.flush_if_full().await.ok()?;
        // Not `request_queued`: a client that closed its sending side has its
        // end queued, and is still owed what is corked.
        if let Some(buf) = self.conn.q.borrow_mut().try_recv() {
            return Some(buf);
        }
        self.flush_egress().await.ok()?;
        self.recv().await
    }

    /// Whether [`Self::next_request`] would answer without parking: a request,
    /// or the end of them, is queued.
    pub(crate) fn request_queued(&self) -> bool {
        self.conn.q.borrow().frames.is_ready()
    }

    /// What `waited` resolves to, or `None` once [`Self::next_request`] would
    /// not park. What is corked ships first, so `waited` is raced with no send.
    pub(crate) async fn until_request<T>(&mut self, waited: impl Future<Output = T>) -> Result<Option<T>, PeerGone> {
        if !self.request_queued() {
            self.flush_egress().await?;
        }
        let queued = std::future::poll_fn(|cx| self.conn.q.borrow_mut().frames.poll_ready(cx));
        Ok(match select2(waited, queued).await {
            Either::A(done) => Some(done),
            Either::B(()) => None,
        })
    }

    /// The cork: replies appended here leave with whatever is corked beside
    /// them.
    pub(crate) fn corked(&mut self) -> &mut Vec<u8> {
        if self.egress.capacity() == 0 {
            self.egress.reserve(COALESCE_MAX_BYTES);
        }
        &mut self.egress
    }

    /// Append `frame`'s bytes.
    pub(crate) fn cork(&mut self, frame: &[u8]) {
        self.corked().extend_from_slice(frame);
    }

    /// Ship what is corked once it reaches [`COALESCE_MAX_BYTES`], bounding the
    /// accumulator across a long pipelined run.
    pub(crate) async fn flush_if_full(&mut self) -> Result<(), PeerGone> {
        if self.egress.len() < COALESCE_MAX_BYTES {
            return self.live();
        }
        self.flush_egress().await
    }

    /// Write everything corked, as one send, and take the cork's allocation
    /// back once it is sent. No-op when nothing is pending. The bytes leave
    /// the cork before the send: a flush dropped mid-send leaves them to it.
    pub(crate) async fn flush_egress(&mut self) -> Result<(), PeerGone> {
        self.live()?;
        if self.egress.is_empty() {
            return Ok(());
        }
        let corked = SendBody::Owned(std::mem::take(&mut self.egress));
        if let Some(SendBody::Owned(mut buf)) = self.send_raw(corked).await? {
            gnitz_wire::frame_buf::release(&mut buf, 2 * COALESCE_MAX_BYTES);
            self.egress = buf;
        }
        Ok(())
    }

    /// Send `body` behind whatever is corked: copied into the cork, or alone
    /// and uncopied when it is too large to join it. A corked body reports a
    /// gone peer at its flush, not here.
    pub(crate) async fn send(&mut self, mut body: SendBody) -> Result<(), PeerGone> {
        self.live()?;
        let len = body.bytes().len();
        if self.egress.len() + len > COALESCE_MAX_BYTES {
            body.holding(self.flush_egress()).await?;
        }
        if self.egress.is_empty() && len > COALESCE_MAX_BYTES / 2 {
            return self.send_raw(body).await.map(drop);
        }
        self.cork(body.bytes());
        Ok(())
    }

    /// Send nothing until `level` reaches `at`: what is corked now and
    /// everything written after it waits, whichever send carries it. A fence
    /// already up is raised to `at` if `at` is higher; it must be on the same
    /// level.
    pub(crate) fn fence(&mut self, level: &'static Level, at: u64) {
        let up = self.fence.map_or(0, |(up, v)| {
            debug_assert!(std::ptr::eq(up, level), "one level fences a peer");
            v
        });
        self.fence = Some((level, at.max(up)));
    }

    fn live(&self) -> Result<(), PeerGone> {
        if self.conn.is_gone() { Err(PeerGone) } else { Ok(()) }
    }

    /// The next frame, or `None` once the recv side has ended and is drained;
    /// sending meanwhile what the session owes the socket unasked, its
    /// handshake flight or an alert.
    ///
    /// Not cancel-safe under a session: a future dropped mid-send leaves a
    /// flight cut short, after which the connection can only
    /// [`abort`](Self::abort).
    pub(super) async fn recv(&self) -> Option<RecvBuf> {
        let conn = &self.conn;
        loop {
            let owed = std::future::poll_fn(|cx| match &conn.session {
                Some(session) if session.owes() => Poll::Ready(Some(session.seal(&[]))),
                _ => conn.q.borrow_mut().frames.poll_ready(cx).map(|()| None),
            })
            .await;
            let Some(flight) = owed else {
                return conn.q.borrow_mut().try_recv();
            };
            self.send_owned(SendBody::Owned(flight)).await.ok()?;
        }
    }

    /// Send `body`'s whole byte range, and hand it back. Loops on short sends;
    /// a client that takes no byte for `Limits::client_send_timeout` has the
    /// send waiting on it cancelled, and is evicted. A failed or evicted send
    /// finishes the connection ([`ClientConn::fail`]).
    ///
    /// A W2M slot is sent from its ring until the ring is given back while a
    /// send waits on the client: that send is cancelled, the slot copied out,
    /// and the rest sent from the copy.
    async fn send_owned(&self, body: SendBody) -> Result<SendBody, PeerGone> {
        let (reactor, conn) = (self.reactor, &self.conn);
        let timeout = reactor.conns.limits.client_send_timeout;
        let mut out = (body, Rc::clone(conn));
        let mut sent = 0usize;
        let mut stalled_since = reactor.now();
        while sent < out.0.bytes().len() {
            let rest = &out.0.bytes()[sent..];
            // A send longer than an SQE carries goes out over several.
            let len = u32::try_from(rest.len()).unwrap_or(u32::MAX);
            let sqe = opcode::Send::new(types::Fd(conn.fd()), rest.as_ptr(), len).build();
            // SAFETY: the op holds `out` until the CQE: the body, whose bytes
            // stay in place as it moves, and the connection whose fd the SQE names.
            let mut op = unsafe { reactor.push_op(sqe, out) };
            op.cancel_at(stalled_since + timeout);
            let mut given_back = false;
            let (rc, carry) = std::future::poll_fn(|cx| {
                let polled = Pin::new(&mut op).poll(cx);
                if polled.is_pending()
                    && !given_back
                    && let SendBody::Slot(s) = &op.carry().0
                    && s.poll_give_back(cx).is_ready()
                {
                    op.cancel();
                    given_back = true;
                }
                polled
            })
            .await;
            out = carry;
            let cancelled = rc == -libc::ECANCELED || rc == -libc::EINTR;
            let overdue = reactor.now() >= stalled_since + timeout;
            if given_back && let SendBody::Slot(s) = &mut out.0 {
                // The CQE has come, so no SQE reads the body.
                s.detach();
                // Cut short for the copy: no progress, and no failure.
                if cancelled && !overdue {
                    continue;
                }
            }
            // A zero is the kernel accepting nothing, which is not progress either.
            if rc <= 0 {
                if cancelled && overdue {
                    gnitz_warn!(
                        "client fd={} made no send progress for {timeout:?}; evicting",
                        conn.fd()
                    );
                }
                conn.fail();
                return Err(PeerGone);
            }
            sent += rc as usize;
            stalled_since = reactor.now();
        }
        Ok(out.0)
    }

    /// Send `body`: as it is on a plain socket, sealed by the session
    /// [`SEAL_TURN_BYTES`] a turn otherwise. Every turn but the last is sent
    /// under [`SendBody::holding`], so no send waits on the client holding a
    /// W2M slot whose ring was given back; the last is sent with `body`
    /// dropped. Waits out the [`fence`](Self::fence) first. Hands `body` back
    /// once sent, unless it is a slot sent under a session.
    async fn send_raw(&self, mut body: SendBody) -> Result<Option<SendBody>, PeerGone> {
        if let Some((level, at)) = self.fence
            && level.get() < at
        {
            body.holding(std::future::poll_fn(|cx| level.poll_reached(at, cx)))
                .await;
        }
        let conn = &self.conn;
        let Some(session) = &conn.session else {
            return self.send_owned(body).await.map(Some);
        };
        let len = body.bytes().len();
        let mut off = 0;
        loop {
            self.live()?;
            let turn = (len - off).min(SEAL_TURN_BYTES);
            let records = session.seal(&body.bytes()[off..off + turn]);
            off += turn;
            let sending = self.send_owned(SendBody::Owned(records));
            if off == len {
                let kept = match body {
                    // Let go of before the last turn waits on the client.
                    SendBody::Slot(slot) => {
                        drop(slot);
                        None
                    }
                    kept => Some(kept),
                };
                sending.await?;
                return Ok(kept);
            }
            body.holding(sending).await?;
        }
    }

    /// Finish the connection, the client told so: its socket is shut down
    /// behind the session's goodbye and whatever else the session owes.
    pub(crate) async fn close(&self) {
        let conn = &self.conn;
        conn.retire();
        if let Some(session) = &conn.session {
            let _ = self.send_owned(SendBody::Owned(session.close())).await;
        }
        conn.fail();
    }

    /// Finish the connection now, the client owed nothing more.
    pub(crate) fn abort(&self) {
        self.conn.fail();
    }
}

#[cfg(test)]
#[path = "tests/conn.rs"]
mod tests;

#[cfg(test)]
#[path = "benches/conn.rs"]
mod bench;

#[cfg(all(test, fuzzing))]
#[path = "fuzz/conn.rs"]
mod fuzz;
