//! Client transport: frames over an AF_UNIX stream socket or TLS 1.3 over TCP
//! (`tls.rs`), the same wire bytes on both. Nothing here waits except
//! [`ClientTransport::connect`].
//!
//! It is the frame layer under a [`Session`](crate::connection::Session), which knows which
//! request a frame answers; this layer knows only frames, and the writes it
//! encodes into frames as the socket takes them. A connection of a
//! process that records ([`crate::recording`]) records every frame it queues to
//! send or receives after its HELLO.

use gnitz_wire::FrameBytes;
use std::collections::VecDeque;
use std::io::{IoSlice, Write};
use std::mem::MaybeUninit;
use std::net::Shutdown;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::time::Instant;

use gnitz_wire::{AuthStatus, ClientVerb, Deframer, FRAME_LEN_PREFIX_BYTES, HelloError};
use smallvec::SmallVec;

use crate::recording::{Direction, Tap};
use crate::write_frames::{PushFamily, SpanningWrite};
use crate::{ClientError, ProtocolError};

mod tls;

/// One connected client transport.
pub struct ClientTransport {
    inner: Inner,
    deframer: Deframer,
    /// Where a socket read lands: the plain socket's carry, the TLS socket's
    /// ciphertext.
    window: Box<[MaybeUninit<u8>]>,
    /// A read ended with bytes of it unfed, so the stream has lost its framing.
    torn: bool,
    queue: OutBuf,
    /// The writes queued behind `queue` whose frames are not all encoded, in
    /// send order: a write's frames are encoded one at a time, each once
    /// `queue` is written.
    owed: VecDeque<Owed>,
    /// Where this connection records its frames, when its process records.
    tap: Option<Tap>,
    /// The payload bytes past which a write is cut into several frames
    /// (`GNITZ_WRITE_FRAME_BYTES`, at most and by default
    /// [`gnitz_wire::MAX_FRAME_PAYLOAD`]).
    write_frame_bytes: usize,
}

/// Bytes one socket read can take, short of a read straight into a payload.
const WINDOW_BYTES: usize = 64 * 1024;

enum Inner {
    Unix(UnixStream),
    Tls(Box<tls::TlsInner>),
}

impl Inner {
    fn as_fd(&self) -> BorrowedFd<'_> {
        match self {
            Inner::Unix(s) => s.as_fd(),
            Inner::Tls(t) => t.sock.as_fd(),
        }
    }
}

/// A write whose frames from `next` on are not yet encoded, and the frames
/// queued after it and ahead of the next owed write, each behind its length
/// prefix.
struct Owed {
    write: SpanningWrite,
    next: usize,
    behind: Vec<u8>,
}

/// One non-blocking socket write: `EINTR` retried, a zero-byte write refused;
/// `None` where it would block.
fn write_nonblocking(mut write: impl FnMut() -> std::io::Result<usize>) -> Result<Option<usize>, ProtocolError> {
    loop {
        match write() {
            Ok(0) => return Err(std::io::Error::from(std::io::ErrorKind::WriteZero).into()),
            Ok(n) => return Ok(Some(n)),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => return Ok(None),
            Err(e) => return Err(e.into()),
        }
    }
}

/// One `recv` into `buf`: the bytes it took, 0 at EOF, or `None` where it
/// would block.
fn recv(fd: RawFd, buf: &mut [MaybeUninit<u8>]) -> Result<Option<usize>, ProtocolError> {
    loop {
        // SAFETY: pointer/len come from a valid &mut [MaybeUninit<u8>].
        let n = unsafe { libc::recv(fd, buf.as_mut_ptr() as *mut libc::c_void, buf.len(), 0) };
        if n >= 0 {
            return Ok(Some(n as usize));
        }
        let e = std::io::Error::last_os_error();
        match e.kind() {
            std::io::ErrorKind::Interrupted => {}
            std::io::ErrorKind::WouldBlock => return Ok(None),
            _ => return Err(e.into()),
        }
    }
}

/// A deadline's expiry.
fn timed_out() -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::TimedOut, "socket operation timed out")
}

/// What the client waits for on its socket — what [`Host::poll_io`](crate::Host::poll_io)
/// is asked to wait for, and what it hands back: two booleans on the connection.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct Interest {
    pub read: bool,
    pub write: bool,
}

impl Interest {
    pub const NONE: Interest = Interest { read: false, write: false };
    pub const READ: Interest = Interest { read: true, write: false };
    pub const WRITE: Interest = Interest { read: false, write: true };

    pub fn is_empty(self) -> bool {
        self == Interest::NONE
    }
}

/// One `poll(2)` on `fd` for `want` until `until`, and what is ready; `None`
/// waits untimed. Expiry surfaces as `TimedOut`; `EINTR` is returned, and since
/// `until` is absolute a caller may simply call again.
pub(crate) fn poll_fd(fd: BorrowedFd<'_>, want: Interest, until: Option<Instant>) -> std::io::Result<Interest> {
    poll_fd_or_cancel(fd, want, None, until).map(|ready| ready.expect("only a cancel fd cancels"))
}

/// [`poll_fd`], also polling `cancel` for any event: `None` once it has one.
pub(crate) fn poll_fd_or_cancel(
    fd: BorrowedFd<'_>,
    want: Interest,
    cancel: Option<BorrowedFd<'_>>,
    until: Option<Instant>,
) -> std::io::Result<Option<Interest>> {
    let timeout_ms: libc::c_int = match until {
        None => -1,
        Some(t) => {
            let left = t.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(timed_out());
            }
            // Rounded up: `poll` takes whole milliseconds, and truncating
            // would let it time out before the deadline it was given.
            left.as_nanos().div_ceil(1_000_000).min(i32::MAX as u128) as libc::c_int
        }
    };
    let mut pfds = [
        libc::pollfd {
            fd: fd.as_raw_fd(),
            events: (if want.read { libc::POLLIN } else { 0 }) | (if want.write { libc::POLLOUT } else { 0 }),
            revents: 0,
        },
        libc::pollfd {
            fd: cancel.map_or(-1, |c| c.as_raw_fd()),
            events: libc::POLLIN,
            revents: 0,
        },
    ];
    let nfds = 1 + libc::nfds_t::from(cancel.is_some());
    // SAFETY: `nfds` valid pollfds.
    match unsafe { libc::poll(pfds.as_mut_ptr(), nfds, timeout_ms) } {
        rc if rc < 0 => Err(std::io::Error::last_os_error()),
        0 => Err(timed_out()),
        _ if pfds[1].revents != 0 => Ok(None),
        // `POLLHUP`, `POLLERR` and `POLLNVAL` fold into `read`: they arrive
        // whether requested or not, and the read that follows surfaces the
        // EOF, the reset or the `EBADF`; a driver that ignored them would park
        // forever on a dead peer, or spin on a closed fd.
        _ => Ok(Some(Interest {
            read: pfds[0].revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR | libc::POLLNVAL) != 0,
            write: pfds[0].revents & libc::POLLOUT != 0,
        })),
    }
}

/// The stream socket a driver polls: the AF_UNIX socket, or the `TcpStream`
/// under TLS.
impl AsFd for ClientTransport {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.inner.as_fd()
    }
}

impl ClientTransport {
    fn new(inner: Inner) -> Self {
        ClientTransport {
            inner,
            deframer: Deframer::default(),
            window: Box::new_uninit_slice(WINDOW_BYTES),
            torn: false,
            queue: OutBuf::default(),
            owed: VecDeque::new(),
            tap: None,
            write_frame_bytes: gnitz_foundation::env::env_num_in(
                "GNITZ_WRITE_FRAME_BYTES",
                gnitz_wire::MAX_FRAME_PAYLOAD,
                1..=gnitz_wire::MAX_FRAME_PAYLOAD,
            ),
        }
    }

    /// Connect to a `tls://` target, or else to an AF_UNIX socket path, and
    /// exchange HELLOs. The TCP connect and the HELLO exchange end no later
    /// than `until`; resolving the TLS host name and connecting the AF_UNIX
    /// socket are blocking calls `until` does not bound.
    pub fn connect(target: &str, until: Instant) -> Result<Self, ClientError> {
        let (mut t, token) = match target.strip_prefix("tls://") {
            Some(rest) => tls::connect_tls(rest, until)?,
            None => (ClientTransport::unix(UnixStream::connect(target)?)?, Vec::new()),
        };
        t.hello(&token, until)?;
        t.tap = Tap::open(target);
        Ok(t)
    }

    /// Wrap a connected AF_UNIX stream socket, which the transport closes on
    /// drop. No HELLO is exchanged.
    pub(crate) fn unix(stream: UnixStream) -> Result<Self, ProtocolError> {
        stream.set_nonblocking(true)?;
        Ok(ClientTransport::new(Inner::Unix(stream)))
    }

    /// Exchange HELLOs, ours carrying `token`, no later than `until`. On TLS
    /// this is also where the handshake completes and certificate failures
    /// surface.
    fn hello(&mut self, token: &[u8], until: Instant) -> Result<(), ClientError> {
        // A token is capped at `MAX_TOKEN_BYTES` before it gets here.
        let hello = gnitz_wire::client_hello(token);
        self.enqueue(&hello).expect("a HELLO is far below the frame ceiling");
        loop {
            // Every round: a read queues the TLS handshake's next flight.
            self.flush()?;
            let want = Interest { read: true, write: self.wants_write() };
            match poll_fd(self.as_fd(), want, Some(until)) {
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                polled => polled?,
            };
            let mut reply = None;
            let read = self.read(|frame| match reply {
                None => {
                    reply = Some(frame.into_owned());
                    Ok(())
                }
                Some(_) => Err(ProtocolError::DecodeError("a frame behind the server's HELLO".into())),
            });
            let Some(reply) = reply else {
                read?;
                continue;
            };
            // Ahead of `read`'s own failure: a server refusing the version or
            // the token answers, then hangs up.
            match gnitz_wire::read_server_hello(&reply) {
                Ok(AuthStatus::Accepted) => {}
                Ok(AuthStatus::Refused) if token.is_empty() => {
                    return Err(ClientError::from(format!(
                        "authentication failed: the server requires an access token (`token_file=` or {})",
                        tls::TOKEN_ENV
                    )));
                }
                Ok(AuthStatus::Refused) => {
                    return Err(ClientError::from(
                        "authentication failed: the server does not recognise the access token",
                    ));
                }
                Err(e @ HelloError::Malformed) => return Err(ProtocolError::DecodeError(e.to_string()).into()),
                Err(e @ HelloError::Version { .. }) => return Err(ClientError::from(e.to_string())),
            }
            read?;
            return Ok(());
        }
    }

    /// Queue `payload` as one frame behind everything already queued, or
    /// refuse one past [`gnitz_wire::MAX_FRAME_PAYLOAD`] with its length.
    /// Nothing is written here; `flush` ships the queue.
    pub fn enqueue(&mut self, payload: &[u8]) -> Result<(), usize> {
        self.frame(|out| out.extend_from_slice(payload))
    }

    /// Queue the frame whose payload `encode` appends to the buffer it is
    /// handed, behind everything already queued. A payload past
    /// [`gnitz_wire::MAX_FRAME_PAYLOAD`] is taken back out and refused with
    /// its length. Nothing is written here; `flush` ships the queue. A
    /// recording connection records the frame as it goes into the queue.
    pub(crate) fn frame(&mut self, encode: impl FnOnce(&mut Vec<u8>)) -> Result<(), usize> {
        let out = match self.owed.back_mut() {
            Some(owed) => &mut owed.behind,
            None => self.queue.tail(),
        };
        let at = out.len();
        if let Err(len) = append_framed(out, encode) {
            // Refused into an empty buffer, it takes the allocation it grew.
            if at == 0 {
                release(out);
            }
            return Err(len);
        }
        if let Some(tap) = &self.tap {
            tap.note(Direction::Sent, &out[at + FRAME_LEN_PREFIX_BYTES..]);
        }
        Ok(())
    }

    /// Cut writes into frames of at most `bytes`.
    #[cfg(test)]
    pub(crate) fn set_write_frame_bytes(&mut self, bytes: usize) {
        self.write_frame_bytes = bytes;
    }

    /// Queue a write of `verb` into `families` behind everything already
    /// queued, as [`SpanningWrite`] cuts it at the write frame ceiling: past
    /// it as several frames, which the server commits as one write, each
    /// encoded once what is ahead of it is written — its first at once when
    /// nothing is owed ahead of it. A frame past
    /// [`gnitz_wire::MAX_FRAME_PAYLOAD`] is refused with its length, and
    /// nothing is queued. A recording connection records every frame of it
    /// here.
    pub(crate) fn write(&mut self, verb: ClientVerb, families: SmallVec<[PushFamily; 1]>) -> Result<(), usize> {
        let write = SpanningWrite::cut(verb, families, self.write_frame_bytes)?;
        let next = if self.owed.is_empty() {
            self.frame(|out| write.encode(0, out))
                .expect("a frame cut within the ceiling");
            1
        } else {
            0
        };
        if next < write.frames() {
            if let Some(tap) = &self.tap {
                let mut payload = Vec::new();
                for at in next..write.frames() {
                    payload.clear();
                    write.encode(at, &mut payload);
                    tap.note(Direction::Sent, &payload);
                }
                gnitz_wire::frame_buf::recycle(payload);
            }
            self.owed.push_back(Owed { write, next, behind: Vec::new() });
        }
        Ok(())
    }

    /// Write what the fd accepts from the queue cursor. Never parks; what is
    /// left is reported by `wants_write`.
    pub fn flush(&mut self) -> Result<(), ProtocolError> {
        loop {
            if let Inner::Tls(t) = &mut self.inner {
                t.ship()?;
                // rustls takes more plaintext only once its ciphertext is out.
                if t.conn.wants_write() {
                    return Ok(());
                }
            }
            if self.queue.pending().is_empty() {
                let Some(owed) = self.owed.front_mut() else {
                    return Ok(());
                };
                if owed.next < owed.write.frames() {
                    let frame = append_framed(self.queue.tail(), |out| owed.write.encode(owed.next, out));
                    frame.expect("a frame cut within the ceiling");
                    owed.next += 1;
                } else {
                    // Its last frame is written: what was queued behind it
                    // becomes the queue, uncopied.
                    let done = self.owed.pop_front().expect("the front was just read");
                    if !done.behind.is_empty() {
                        self.queue.buf = done.behind;
                    }
                    continue;
                }
            }
            let bytes = self.queue.pending();
            // The Unix arm writes `bytes` as one `writev` slice, so a syscall
            // trace tells the transport's writes apart from a `write` to stdout
            // and a `sendto` to a self-pipe. On TLS, rustls takes a prefix of
            // them, held as plaintext until the handshake completes.
            let wrote = match &mut self.inner {
                Inner::Unix(s) => write_nonblocking(|| (&*s).write_vectored(&[IoSlice::new(bytes)]))?,
                Inner::Tls(t) => write_nonblocking(|| t.conn.writer().write(bytes))?,
            };
            match wrote {
                Some(n) => self.queue.advance(n),
                None => return Ok(()),
            }
        }
    }

    /// Frame bytes encoded and not yet written; an owed write counts only
    /// the frames it has encoded.
    pub(crate) fn queued_bytes(&self) -> usize {
        self.queue.pending().len() + self.owed.iter().map(|o| o.behind.len()).sum::<usize>()
    }

    /// Frames queued, or ciphertext rustls still holds for the socket: the
    /// `WRITE` half of a driver's interest. On TLS the ciphertext can outlast
    /// the queue that emptied into it.
    pub fn wants_write(&self) -> bool {
        !self.queue.pending().is_empty()
            || !self.owed.is_empty()
            || matches!(&self.inner, Inner::Tls(t) if t.conn.wants_write())
    }

    /// Shut the socket down so the peer sees EOF, and drop every queued frame.
    /// The fd stays open until the transport drops.
    pub(crate) fn close(&mut self) {
        let _ = match &self.inner {
            Inner::Unix(s) => s.shutdown(Shutdown::Both),
            Inner::Tls(t) => t.sock.shutdown(Shutdown::Both),
        };
        self.queue = OutBuf::default();
        self.owed.clear();
    }

    /// One read of the socket, handing `on_frame` every frame it completes.
    /// True when the read filled its window, so more may be waiting.
    pub fn read(
        &mut self,
        mut on_frame: impl FnMut(FrameBytes<'_>) -> Result<(), ProtocolError>,
    ) -> Result<bool, ProtocolError> {
        let ClientTransport { inner, deframer, window, torn, tap, .. } = self;
        if *torn {
            return Err(std::io::Error::other("an earlier read was abandoned with bytes unfed").into());
        }
        let fd = inner.as_fd().as_raw_fd();
        let into = match inner {
            Inner::Unix(_) => deframer.window(window),
            Inner::Tls(_) => &mut window[..],
        };
        let len = into.len();
        let Some(n) = recv(fd, into)? else { return Ok(false) };
        let mut feed = |deframer: &mut Deframer, mut src: &[u8]| {
            while let Some((frame, ())) = deframer.feed(&mut src, |_| Ok::<_, ProtocolError>(()))? {
                if let Some(tap) = tap {
                    tap.note(Direction::Received, &frame);
                }
                on_frame(frame)?;
            }
            Ok::<_, ProtocolError>(())
        };
        // Set across the feed, so an error or an unwind out of it leaves it set.
        *torn = true;
        let open = n > 0
            && match inner {
                Inner::Unix(_) => {
                    // SAFETY: the read wrote `n` bytes at the head of the window.
                    let src = unsafe { deframer.landed(window, n) };
                    feed(deframer, src)?;
                    true
                }
                // SAFETY: the read wrote `n` bytes at the head of the window.
                Inner::Tls(t) => t.ingest(unsafe { window[..n].assume_init_ref() }, |plain| feed(deframer, plain))?,
            };
        *torn = false;
        if !open {
            let msg = if deframer.is_mid_frame() {
                "connection closed mid-frame"
            } else {
                "connection closed"
            };
            return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, msg).into());
        }
        Ok(n == len)
    }
}

/// Append to `out` the frame whose payload `encode` appends to it: its length
/// prefix, then the payload. A payload past [`gnitz_wire::MAX_FRAME_PAYLOAD`]
/// is taken back out and refused with its length.
#[inline(always)]
fn append_framed(out: &mut Vec<u8>, encode: impl FnOnce(&mut Vec<u8>)) -> Result<(), usize> {
    let at = out.len();
    let body = at + FRAME_LEN_PREFIX_BYTES;
    out.resize(body, 0);
    encode(out);
    let len = out.len() - body;
    if len > gnitz_wire::MAX_FRAME_PAYLOAD {
        out.truncate(at);
        return Err(len);
    }
    out[at..body].copy_from_slice(&gnitz_wire::frame_len_prefix(len));
    Ok(())
}

/// Capacity the outbound buffer keeps once everything in it is written; a
/// larger allocation goes back to [`gnitz_wire::frame_buf`]'s pool, which the
/// encoders reserve a large frame from.
const OUT_RETAIN_BYTES: usize = 1 << 20;

/// The outbound queue: the queued frames back to back, each behind its length
/// prefix, and the partial-write cursor, so a write the socket cut short
/// resumes where it stopped.
#[derive(Default)]
struct OutBuf {
    buf: Vec<u8>,
    /// Bytes of `buf` already written.
    off: usize,
}

impl OutBuf {
    /// The bytes queued and not yet written.
    fn pending(&self) -> &[u8] {
        &self.buf[self.off..]
    }

    /// The buffer to append frames to, its written bytes dropped first once
    /// they are at least as many as the unwritten ones, so the unwritten bytes
    /// it moves are never more than were written.
    fn tail(&mut self) -> &mut Vec<u8> {
        if self.off > 0 && self.off >= self.buf.len() - self.off {
            self.buf.drain(..self.off);
            self.off = 0;
        }
        &mut self.buf
    }

    /// Advance the cursor by `n` written bytes, emptying the buffer with
    /// [`release`] once everything is written.
    fn advance(&mut self, n: usize) {
        // Total by construction: `n` is what the sink took of `pending`.
        debug_assert!(n <= self.buf.len() - self.off);
        self.off += n;
        if self.off == self.buf.len() {
            release(&mut self.buf);
            self.off = 0;
        }
    }
}

/// Empty an outbound buffer, giving an allocation past `OUT_RETAIN_BYTES`
/// back to the frame-buffer pool.
fn release(buf: &mut Vec<u8>) {
    buf.clear();
    if buf.capacity() > OUT_RETAIN_BYTES {
        gnitz_wire::frame_buf::recycle(std::mem::take(buf));
    }
}

#[cfg(test)]
#[path = "tests/transport.rs"]
mod tests;

#[cfg(test)]
#[path = "benches/transport.rs"]
mod bench;
