//! The frame control header: a fixed-width, little-endian header followed by the
//! frame's blob and its optional data block. Both
//! `gnitz-server` and `gnitz-core` build and parse it through this one codec.
//!
//! The header carries a reply status ([`WireStatus`]; a refusal is a
//! [`WireFault`]), the relation a request names ([`Target`]), two per-verb
//! arguments, and the `flags` word ([`WireFlags`]): the request verb
//! ([`ClientVerb`]), a push's conflict mode and whether a `PUSH`'s
//! retractions name rows by key alone, the lane a server frame answers on, and the continuation
//! bits of a reply train and of a write spanning several request frames.

use std::ops::Range;

use crate::codec::Reader;
use crate::multi_frame::{DeltaCursor, SubId};

// Layout (all little-endian), each word naturally aligned:
//   [0,8)   FLAGS      u64   `WireFlags`
//   [8,16)  TARGET_ID  u64
//   [16,24) ARG0       u64
//   [24,32) ARG1       u64
//   [32,36) STATUS     u32   `WireStatus`
//   [36,40) BLOB_LEN   u32
//   [40, 40+BLOB_LEN)  blob; under a non-`Ok` STATUS, the UTF-8 error text
//   then a self-sizing data block, present iff FLAGS bit 16 is set

pub const CTRL_HEADER_SIZE: usize = 40;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ControlHeader {
    pub status: WireStatus,
    pub target_id: u64,
    pub flags: WireFlags,
    /// Per-verb arguments; each `ClientVerb` and `WireStatus` variant documents
    /// what it reads here.
    pub arg0: u64,
    pub arg1: u64,
}

/// The relation a request names: its id, and the token of the RESOLVE answer
/// the request was built from — `0` for a request built from none, which is what
/// a bare id converts to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Target {
    pub tid: u64,
    pub token: u64,
}

impl From<u64> for Target {
    fn from(tid: u64) -> Self {
        Target { tid, token: 0 }
    }
}

impl From<crate::SysFamily> for Target {
    fn from(family: crate::SysFamily) -> Self {
        Target::from(family.id())
    }
}

impl ControlHeader {
    /// A `verb` request naming `target`, whose token rides `arg1`.
    pub fn naming(verb: ClientVerb, target: Target, arg0: u64) -> Self {
        ControlHeader {
            flags: WireFlags { verb: Some(verb), ..Default::default() },
            target_id: target.tid,
            arg0,
            arg1: target.token,
            ..Default::default()
        }
    }

    /// The prologue of a multi-item `verb` frame: `arg0` as given, every
    /// other field zero.
    pub fn prologue(verb: ClientVerb, arg0: u64) -> Self {
        Self::naming(verb, Target::from(0), arg0)
    }

    /// The relation a [`Self::naming`] header names.
    pub fn target(&self) -> Target {
        Target { tid: self.target_id, token: self.arg1 }
    }

    /// The answer to a request that carries `value` in `arg0`: an ACK, a read's
    /// watermark, a RESOLVE's descriptor token.
    pub fn ack(target_id: u64, value: u64) -> Self {
        ControlHeader {
            target_id,
            arg0: value,
            ..Default::default()
        }
    }

    /// A refusal of the request naming `target_id`, whose text the blob carries.
    pub fn fault(target_id: u64, status: WireStatus) -> Self {
        ControlHeader { target_id, status, ..Default::default() }
    }

    /// A frame of a worker's reply train: `continuation` always, since the
    /// master's terminal frame ends the client's reply; `scan_last` on the
    /// train's last frame.
    pub fn train(target_id: u64, last: bool) -> Self {
        ControlHeader {
            target_id,
            flags: WireFlags {
                continuation: true,
                scan_last: last,
                ..Default::default()
            },
            ..Default::default()
        }
    }

    /// The terminal of a `DELTA_POLL` view's train: the cursor `at` to read
    /// `view` from next, read back by [`Self::delta_cursor`].
    pub fn delta_terminal(view: u64, at: DeltaCursor) -> Self {
        let (arg0, arg1) = at.pair();
        ControlHeader {
            target_id: view,
            arg0,
            arg1,
            ..Default::default()
        }
    }

    /// The cursor a [`Self::delta_terminal`] carries; `None` for round 0, which
    /// no terminal names.
    pub fn delta_cursor(&self) -> Option<DeltaCursor> {
        DeltaCursor::from_pair(self.arg0, self.arg1)
    }

    /// The bare head opening a pushed train of the subscription `sub`, kept
    /// over `view`.
    pub fn pushed_train(view: u64, sub: SubId) -> Self {
        ControlHeader {
            target_id: view,
            flags: WireFlags {
                lane: WireLane::PushedTrain,
                ..Default::default()
            },
            arg0: sub.get(),
            ..Default::default()
        }
    }

    /// The answer to a `SYNC_PUSHED`; a non-`Ok` `status` carries its text in
    /// the blob.
    pub fn sync_answer(status: WireStatus) -> Self {
        ControlHeader {
            status,
            flags: WireFlags {
                lane: WireLane::SyncAnswer,
                ..Default::default()
            },
            ..Default::default()
        }
    }
}

#[derive(Debug)]
pub struct DecodedControl {
    pub hdr: ControlHeader,
    /// Where the frame's blob sits in the peeked buffer.
    pub blob: Range<usize>,
    /// The bytes after the last declared section — blob, data block — to the
    /// end of the frame: a multi-item frame's items.
    pub body: Range<usize>,
    /// Where the frame's data block sits in the peeked buffer.
    pub data: Option<Range<usize>>,
}

impl DecodedControl {
    /// The verb a client frame names, refusing a header word or a section that
    /// verb does not read. A multi-item frame's items are checked as they are
    /// decoded.
    pub fn client_verb(&self) -> Result<ClientVerb, &'static str> {
        let verb = self.hdr.flags.verb.ok_or("a request names no verb")?;
        self.check_request(verb, verb.shape().1.is_some())?;
        Ok(verb)
    }

    /// Refuse a frame of `verb` — a multi-item frame's `prologue`, or else a
    /// single-item frame or an item — that sets a status, a flag, or a
    /// prologue's argument the verb does not set there, carries a section the
    /// verb does not read or lacks one it requires, or carries bytes past its
    /// last section but for a prologue's items.
    pub(crate) fn check_request(&self, verb: ClientVerb, prologue: bool) -> Result<(), &'static str> {
        if self.hdr.flags.verb != Some(verb) {
            return Err("an item names another verb");
        }
        // Clear every header word the frame may set: the rest is the default.
        let mut rest = self.hdr;
        rest.flags.verb = None;
        if prologue {
            match verb {
                ClientVerb::DeltaPoll => rest.arg0 = 0,
                ClientVerb::PushTxn => rest.flags.continuation = false,
                _ => {}
            }
        } else {
            (rest.target_id, rest.arg0, rest.arg1) = (0, 0, 0);
            match verb {
                ClientVerb::Push => {
                    let f = &mut rest.flags;
                    (f.conflict_mode, f.continuation, f.keyed_retractions) = Default::default();
                }
                ClientVerb::PushTxn => (rest.flags.conflict_mode, rest.flags.whole_read) = Default::default(),
                _ => {}
            }
        }
        if rest != ControlHeader::default() {
            return Err("a request sets a header word its verb does not read");
        }
        let [blob, data] = if prologue { [Section::Never; 2] } else { verb.shape().0 };
        if !blob.admits(!self.blob.is_empty()) || !data.admits(self.data.is_some()) {
            return Err("a request's blob or data block does not fit its verb");
        }
        if !prologue && !self.body.is_empty() {
            return Err("frame carries bytes past its last section");
        }
        Ok(())
    }

    /// The lane a server frame answers on, refusing a frame setting a request's
    /// flag, a pushed-train opener that is not a bare head naming a
    /// subscription, and a sync answer that is not one frame without a data
    /// block naming nothing.
    pub fn server_lane(&self) -> Result<ServerLane, &'static str> {
        let h = self.hdr;
        // Clear every word a reply of any lane may set: the rest is the default.
        let flags = WireFlags { lane: WireLane::Reply, ..h.flags };
        if (WireFlags {
            continuation: false,
            scan_last: false,
            ..flags
        }) != WireFlags::default()
        {
            return Err("a server frame sets a request's flag");
        }
        match h.flags.lane {
            WireLane::Reply => Ok(ServerLane::Reply),
            WireLane::PushedTrain => {
                let rest = ControlHeader { target_id: 0, arg0: 0, flags, ..h };
                if rest != ControlHeader::default()
                    || self.data.is_some()
                    || !self.blob.is_empty()
                    || !self.body.is_empty()
                {
                    return Err("a pushed train opens with a bare head");
                }
                let sub = SubId::new(h.arg0).ok_or("a pushed train names no subscription")?;
                Ok(ServerLane::PushedTrain { view: h.target_id, sub })
            }
            WireLane::SyncAnswer => {
                let rest = ControlHeader { status: WireStatus::Ok, flags, ..h };
                if rest != ControlHeader::default() || self.data.is_some() || !self.body.is_empty() {
                    return Err("a sync answer is one empty frame naming 0");
                }
                Ok(ServerLane::SyncAnswer)
            }
        }
    }

    /// The error a non-`Ok` frame carries: its status and its blob, read out of
    /// the peeked `frame`, as text.
    pub fn fault(&self, frame: &[u8]) -> Option<WireFault> {
        (self.hdr.status != WireStatus::Ok).then(|| WireFault {
            status: self.hdr.status,
            text: String::from_utf8_lossy(&frame[self.blob.clone()]).into_owned(),
        })
    }
}

/// What a server frame answers, as [`DecodedControl::server_lane`] reads it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ServerLane {
    /// The oldest unanswered request other than a sync, or the open pushed train.
    Reply,
    /// The opener of a pushed train of subscription `sub`, kept over `view`.
    PushedTrain { view: u64, sub: SubId },
    /// The oldest unanswered `SYNC_PUSHED`.
    SyncAnswer,
}

/// Append one frame — header, blob, optional data block over a canonical region
/// list — to `out`.
pub fn append_frame(out: &mut Vec<u8>, hdr: &ControlHeader, blob: &[u8], data: Option<&[&[u8]]>) {
    crate::frame_buf::reserve(
        out,
        CTRL_HEADER_SIZE + blob.len() + data.map_or(0, crate::wal::block_size),
    );
    out.extend_from_slice(&frame_head(hdr, blob.len(), data.is_some()));
    out.extend_from_slice(blob);
    if let Some(regions) = data {
        // A client sends 0 as its dead-heap bound whatever its arena holds; every reader of a
        // client block recomputes it.
        crate::wal::append_block(regions, 0, out);
    }
}

/// Write the control header and `blob` into the front of `out`, returning the
/// offset a data block follows at.
#[inline]
pub fn encode_frame_head(out: &mut [u8], hdr: &ControlHeader, blob: &[u8], has_data: bool) -> usize {
    let (head, tail) = out
        .split_first_chunk_mut::<CTRL_HEADER_SIZE>()
        .expect("the caller sized `out` for the header and blob");
    *head = frame_head(hdr, blob.len(), has_data);
    tail[..blob.len()].copy_from_slice(blob);
    CTRL_HEADER_SIZE + blob.len()
}

/// The control header of a frame whose blob is `blob_len` bytes.
#[inline]
pub(crate) fn frame_head(hdr: &ControlHeader, blob_len: usize, has_data: bool) -> [u8; CTRL_HEADER_SIZE] {
    debug_assert!(
        hdr.status == WireStatus::Ok || blob_len != 0,
        "a fault frame names its cause"
    );
    let f = hdr.flags;
    let flags = u64::from(f.verb.map_or(0, ClientVerb::as_wire))
        | u64::from(f.conflict_mode.as_wire()) << CONFLICT_MODE_SHIFT
        | u64::from(has_data) << HAS_DATA_SHIFT
        | u64::from(f.continuation) << CONTINUATION_SHIFT
        | u64::from(f.scan_last) << SCAN_LAST_SHIFT
        | u64::from(f.lane.as_wire()) << LANE_SHIFT
        | u64::from(f.whole_read) << WHOLE_READ_SHIFT
        | u64::from(f.keyed_retractions) << KEYED_RETRACTIONS_SHIFT;
    let mut head = [0; CTRL_HEADER_SIZE];
    // The header's words in layout order.
    let words = [flags, hdr.target_id, hdr.arg0, hdr.arg1];
    for (at, w) in head.as_chunks_mut::<8>().0.iter_mut().zip(words) {
        *at = w.to_le_bytes();
    }
    head[32..36].copy_from_slice(&hdr.status.as_wire().to_le_bytes());
    head[36..].copy_from_slice(&(blob_len as u32).to_le_bytes());
    head
}

/// Decode the control header at the front of the whole frame `data`, and locate
/// the blocks behind it.
pub fn peek_control_block(data: &[u8]) -> Result<DecodedControl, String> {
    let mut r = Reader::new(data);
    let mut ctrl = read_control(&mut r)?;
    ctrl.body = r.pos()..data.len();
    Ok(ctrl)
}

/// Decode the control header at `r`'s position and the blocks behind it, its
/// ranges indexing `r`'s buffer, and leave `r` past them. `body` is the empty
/// range there.
pub(crate) fn read_control(r: &mut Reader<'_>) -> Result<DecodedControl, String> {
    // A header cut short is refused before any word is read, so a field map of
    // it holds no field.
    if r.remaining() < CTRL_HEADER_SIZE {
        return Err("control header truncated".into());
    }
    // The header's words in layout order, each read whole: none can run short.
    let whole = "a whole header";
    let (word, target_id) = (r.u64().expect(whole), r.u64().expect(whole));
    let (arg0, arg1) = (r.u64().expect(whole), r.u64().expect(whole));
    let status = r.u32().expect(whole);
    let blob_len = r.bytes32().map_err(|_| "control blob runs past the frame")?.len();
    let blob = r.pos() - blob_len..r.pos();
    let status = WireStatus::from_wire(status).ok_or("control header names no status")?;
    if word & !DEFINED_BITS != 0 {
        return Err("flags: reserved bits set".into());
    }
    let bit = |b: u32| (word >> b) & 1 != 0;
    let flags = WireFlags {
        verb: match word as u8 {
            0 => None,
            v => Some(ClientVerb::from_wire(v).ok_or("flags: unknown request verb")?),
        },
        conflict_mode: WireConflictMode::from_wire((word >> CONFLICT_MODE_SHIFT) as u8)
            .ok_or("flags: unknown conflict mode")?,
        continuation: bit(CONTINUATION_SHIFT),
        scan_last: bit(SCAN_LAST_SHIFT),
        lane: WireLane::from_wire(((word >> LANE_SHIFT) & 3) as u8).ok_or("flags: unknown lane")?,
        whole_read: bit(WHOLE_READ_SHIFT),
        keyed_retractions: bit(KEYED_RETRACTIONS_SHIFT),
    };
    let data_block = if bit(HAS_DATA_SHIFT) {
        let at = r.pos();
        r.take(crate::wal::block_slice(r.rest())?.len())?;
        Some(at..r.pos())
    } else {
        None
    };
    Ok(DecodedControl {
        hdr: ControlHeader { status, flags, target_id, arg0, arg1 },
        blob,
        body: r.pos()..r.pos(),
        data: data_block,
    })
}

// ---------------------------------------------------------------------------
// Client request verbs
// ---------------------------------------------------------------------------

wire_enum! {
    /// The verb a client request frame names.
    ///
    /// A `PUSH` or a `PUSH_TXN` may span several frames: every frame but the
    /// last sets [`WireFlags::continuation`], each is a whole frame of its
    /// verb, and they arrive back to back, no other request between them. The
    /// write is their families in frame order, committed as one SAL zone and
    /// answered once, after its last frame; the frames of a `PUSH` name one
    /// relation, token and conflict mode.
    pub enum ClientVerb: u8 {
        /// A data push under the descriptor token `arg1`, ACKed with its LSN in
        /// `arg0`. Its blob is the shape record of its rows. An empty batch is
        /// still a push, ACKed at LSN 0.
        Push = 1,
        /// A delta read of N views: one frame naming N fed views, each with its
        /// own cursor and client-authored reply schema. Each view's terminal
        /// carries the cursor to read from next: the view's own last round.
        ///
        /// A prologue `arg0` other than `0` keeps item `i`, once answered with
        /// a terminal, as the connection's subscription `arg0 + i` from that
        /// terminal's cursor. The rounds reaching it afterwards are sent as
        /// pushed trains ([`WireLane::PushedTrain`]); a fault ends it.
        DeltaPoll = 4,
        /// A relation's `RelDescriptorBlob`, its schema record included, named by
        /// the qualified name in the blob; the reply's `arg0` is its descriptor
        /// token.
        ///
        /// A descriptor token names one answer to a RESOLVE. A request built
        /// from that answer carries it, and is refused
        /// [`WireStatus::StaleCatalog`] once a RESOLVE would answer otherwise;
        /// `0` is a request built from no RESOLVE, which nothing compares.
        Resolve = 5,
        /// System-table batches committed as one SAL zone.
        DdlTxn = 6,
        /// User-table batches committed as one SAL zone; each family carries
        /// its own OCC basis in `arg0` and its descriptor token in `arg1`.
        PushTxn = 7,
        /// N relations read at one SAL cut, one item each: a parameterized
        /// bounded read (`ReadSpec`) in the blob, replied in the layout whose
        /// digest is the item's `arg0`, under the descriptor token `arg1`.
        ScanMulti = 8,
        /// `arg0` SERIAL ids of table `target_id`, under the descriptor token
        /// `arg1`; the reply's `arg0` is the run's base.
        AllocSerialRange = 9,
        /// `arg0` catalog object ids (schema, relation or index); the reply's
        /// `arg0` is the run's base.
        AllocIds = 10,
        /// Send every subscription the blob names ([`crate::multi_frame::encode_held`])
        /// the pushes acknowledged before this request, and end the others. The
        /// [`WireLane::SyncAnswer`] is held up to `arg0` ms while none was sent a row.
        SyncPushed = 13,
        /// Pin every base table and system family as one point of the log holds
        /// them; the reply's `arg0` names the snapshot. It is the connection's,
        /// and lives until a [`Self::SnapshotClose`] names it or the connection
        /// ends.
        SnapshotOpen = 14,
        /// A page of relation `target_id` as snapshot `arg0` holds it — the rows
        /// and the key the blob names ([`crate::snapshot::PageRequest`]) —
        /// replied as a scan is: one train per worker, or one frame where the
        /// master holds the relation, each in key order and full but for the
        /// last.
        SnapshotPage = 15,
        /// Release snapshot `arg0`.
        SnapshotClose = 16,
        /// Copy the data directory, at a checkpoint, under the backup directory
        /// the server was started with, as the entry the blob names.
        Backup = 17,
        /// Pin every base table and system family at a point of the log that is
        /// durable, for a follower's bootstrap, answered with the
        /// [`crate::repl::ReplCut`] it pinned. The snapshot is the
        /// connection's, as [`Self::SnapshotOpen`]'s is.
        ReplOpen = 18,
        /// The committed zones after a replication position, the blob a
        /// [`crate::repl::ReplPoll`]: a train of [`crate::repl::Piece`] frames,
        /// then an ACK whose `arg0` is the position the train reaches. Refused
        /// [`WireStatus::ReplExpired`] for a position the server no longer holds
        /// or one of another history.
        ReplPoll = 19,
        /// The server's replication position, once it is at or past `arg0`, or
        /// `arg1` ms passed: a follower's applied position, a primary's last
        /// durable zone's. ACKed with the position in `arg0` and the history in
        /// `target_id`.
        ReplStatus = 20,
        /// Stop following: from the ACK on, a follower takes writes.
        Promote = 21,
        /// Where a server whose last zone is `arg1` of history `arg0` stands in
        /// this server's log, answered with the [`crate::repl::ReplJoined`]
        /// that says so. Refused [`WireStatus::ReplExpired`] where this log
        /// holds no such point, and [`WireStatus::ReplBehind`] while this
        /// server has not yet applied that far of the history it follows.
        ReplJoin = 22,
    }
}

impl ClientVerb {
    /// What a frame of the verb carries: its blob and data block — each
    /// item's, for a multi-item verb — and, for a multi-item verb, the most
    /// items one frame holds behind its bare prologue.
    pub(crate) const fn shape(self) -> ([Section; 2], Option<usize>) {
        use Section::*;
        const ANY: Option<usize> = Some(usize::MAX);
        match self {
            // The blob is the shape record of the rows.
            ClientVerb::Push => ([Must, May], None),
            ClientVerb::PushTxn => ([Must, Must], ANY),
            ClientVerb::DdlTxn => ([Never, Must], ANY),
            ClientVerb::ScanMulti => ([May, Never], Some(SCAN_MULTI_MAX_RELATIONS)),
            // A `DELTA_POLL` item's blob is its cursor, then its `ReadSpec`.
            ClientVerb::DeltaPoll => ([Must, Never], ANY),
            ClientVerb::Resolve | ClientVerb::SyncPushed | ClientVerb::SnapshotPage | ClientVerb::Backup => {
                ([May, Never], None)
            }
            ClientVerb::ReplPoll => ([Must, Never], None),
            ClientVerb::AllocIds
            | ClientVerb::AllocSerialRange
            | ClientVerb::SnapshotOpen
            | ClientVerb::SnapshotClose
            | ClientVerb::ReplOpen
            | ClientVerb::ReplStatus
            | ClientVerb::Promote
            | ClientVerb::ReplJoin => ([Never, Never], None),
        }
    }
}

/// Whether a frame carries a section. A blob is present when it is not empty.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Section {
    Never,
    May,
    Must,
}

impl Section {
    /// Whether a frame carrying (`present`) or lacking the section obeys the rule.
    pub(crate) const fn admits(self, present: bool) -> bool {
        match self {
            Section::Never => !present,
            Section::May => true,
            Section::Must => present,
        }
    }
}

/// Maximum relations in one `SCAN_MULTI`. The master holds one scan lease and
/// one reply train of bookkeeping per relation; a handful of related tables
/// covers a realistic consistent snapshot.
pub const SCAN_MULTI_MAX_RELATIONS: usize = 16;

// ---------------------------------------------------------------------------
// The flags word
// ---------------------------------------------------------------------------

/// The control header's `flags` word, whose bit layout [`encode_frame_head`]
/// and `read_control` alone know.
///
/// A request sets `verb`, on a push `conflict_mode`, on a `PUSH`
/// `keyed_retractions`, on a `PUSH_TXN` item `whole_read`, and on a write
/// spanning several frames `continuation`; the other fields are a reply's, and
/// [`DecodedControl::client_verb`] refuses a request setting one.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WireFlags {
    /// Bits 0-7: a request's verb; `0`, which no verb is, on a reply.
    pub verb: Option<ClientVerb>,
    /// Bits 8-15: a push's conflict mode.
    pub conflict_mode: WireConflictMode,
    /// Bit 17: more frames of this reply follow. Set on every per-worker reply
    /// frame, absent on the master's terminal frame. On the head of a `PUSH` or
    /// `PUSH_TXN` request: more frames of this write follow.
    pub continuation: bool,
    /// Bit 18: a worker's last frame of a train.
    pub scan_last: bool,
    /// Bits 19-20.
    pub lane: WireLane,
    /// Bit 21: on a `PUSH_TXN` item, the read its basis comes from covered
    /// the whole relation, so a commit to any row of the relation after the
    /// basis refuses the item, not only one to a key the item writes.
    pub whole_read: bool,
    /// Bit 22: on a `PUSH`, its rows at negative weight name a row by its key
    /// alone, their other columns filler: a table reads such a retraction by
    /// its key, and a stream, which has no row to look the key up in, refuses
    /// it. A `PUSH_TXN` item, which never names a stream, does not carry it.
    pub keyed_retractions: bool,
}

const CONFLICT_MODE_SHIFT: u32 = 8;
const HAS_DATA_SHIFT: u32 = 16;
const CONTINUATION_SHIFT: u32 = 17;
const SCAN_LAST_SHIFT: u32 = 18;
const LANE_SHIFT: u32 = 19;
const WHOLE_READ_SHIFT: u32 = 21;
const KEYED_RETRACTIONS_SHIFT: u32 = 22;
/// The bits the flags word defines; a word setting another is refused.
const DEFINED_BITS: u64 = crate::low_bits_mask(KEYED_RETRACTIONS_SHIFT as usize + 1);

// ---------------------------------------------------------------------------
// The modes the flags word carries
// ---------------------------------------------------------------------------

wire_enum! {
    /// Conflict-resolution mode a PUSH carries in [`WireFlags::conflict_mode`].
    #[derive(Default)]
    pub enum WireConflictMode: u8 {
        /// Retract-and-insert on PK conflict.
        #[default]
        Update = 0,
        /// Reject the batch on any PK conflict. The master runs both an
        /// intra-batch duplicate check and an against-store PK existence
        /// check, and returns a PG-style `duplicate key value violates
        /// unique constraint` error.
        Error = 1,
    }
}

wire_enum! {
    /// What a frame from the server answers ([`WireFlags::lane`]).
    #[derive(Default)]
    pub enum WireLane: u8 {
        /// The connection's oldest unanswered request other than a sync — or,
        /// while a pushed train is open, that train: only its opening frame
        /// names [`Self::PushedTrain`].
        #[default]
        Reply = 0,
        /// No request: it opens a train of the subscription `arg0`, the frames
        /// after it to the first without `continuation`.
        PushedTrain = 1,
        /// The connection's oldest unanswered SYNC_PUSHED, whole in this frame.
        SyncAnswer = 2,
    }
}

impl std::str::FromStr for WireConflictMode {
    type Err = String;

    /// The two modes' user-facing names, for the bindings that let a caller
    /// choose one. Owned here, so no binding invents a third spelling.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "update" => Ok(WireConflictMode::Update),
            "error" => Ok(WireConflictMode::Error),
            other => Err(format!("invalid conflict mode '{other}', expected 'update' or 'error'")),
        }
    }
}

// ---------------------------------------------------------------------------
// Reply status
// ---------------------------------------------------------------------------

wire_enum! {
    /// A control header's `status` word. Under any status but `Ok`, the frame's
    /// blob is the error text.
    #[derive(Default)]
    pub enum WireStatus: u32 {
        #[default]
        Ok = 0,
        Error = 1,
        /// An OCC precondition failed. Nothing was written, so it is retryable.
        TxnConflict = 3,
        /// A delta cursor below a worker's retention floor: re-read at `after_tick = 0`.
        DeltaExpired = 4,
        /// The SAL had no room for this request's group. A reclaim frees it within
        /// a tick, so it is retryable. A request past what the server's log holds
        /// even empty is refused as `Error` instead: no retry fits it.
        SalFull = 5,
        /// The named relation does not exist.
        NotFound = 6,
        /// The write would break a PK, unique-index or foreign-key constraint.
        /// Nothing was written.
        IntegrityViolation = 7,
        /// The request carries a descriptor token its relation no longer
        /// answers a RESOLVE with. Nothing was read or written, so the request
        /// is retryable once it is built again from a fresh RESOLVE.
        StaleCatalog = 8,
        /// A value the request computes has none: an evaluation error, such as
        /// a division by zero or an integer out of range. Nothing was written.
        /// The text is the error's alone, whichever worker raised it.
        DataError = 9,
        /// A replication position the server no longer retains, or one of
        /// another history: the follower bootstraps again.
        ReplExpired = 10,
        /// A server asked where another stands in its log has not applied as
        /// far of the history it follows as the other has: ask again.
        ReplBehind = 11,
    }
}

/// A refusal's class and message: what a non-`Ok` control header carries, and
/// what a client-side check raises in the same terms. A plain message converts in
/// as [`WireStatus::Error`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireFault {
    pub status: WireStatus,
    pub text: String,
}

impl<S: Into<String>> From<S> for WireFault {
    fn from(text: S) -> Self {
        WireFault {
            status: WireStatus::Error,
            text: text.into(),
        }
    }
}

impl WireFault {
    /// Prefix the text with what the caller was doing; the status is kept. A
    /// [`WireStatus::DataError`]'s text is the error's alone, so it is kept too.
    pub fn in_context(self, what: impl std::fmt::Display) -> Self {
        match self.status {
            WireStatus::DataError => self,
            status => WireFault {
                text: format!("{what}: {}", self.text),
                status,
            },
        }
    }
}

impl std::fmt::Display for WireFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.text)
    }
}

#[cfg(test)]
#[path = "tests/control.rs"]
mod tests;
