//! The four **multi-item request frames** — `PUSH_TXN`, `DDL_TXN`, `SCAN_MULTI`
//! and `DELTA_POLL` — in both directions.
//!
//! A frame is a prologue header naming the verb (`target_id = 0`), then items to
//! the end of the frame, each a control frame of that verb. A `DELTA_POLL`'s
//! prologue `arg0` is the first subscription id its items are kept under
//! ([`DeltaPoll::keep`]), and a `PUSH_TXN` spanning several frames sets
//! `continuation` on each prologue but its last; every other prologue field is
//! zero, which [`DecodedControl::client_verb`] checks. The sections each verb's items
//! carry are [`decode_items`]'s to check.
//!
//! | Verb         | Item header                                              | Sections                  |
//! |--------------|----------------------------------------------------------|---------------------------|
//! | `DDL_TXN`    | `target_id` = system family                              | data block                |
//! | `PUSH_TXN`   | `target_id`; `flags.conflict_mode`, `flags.whole_read`; `arg0` = basis; `arg1` = descriptor token | blob = shape record; data block |
//! | `SCAN_MULTI` | `target_id`; `arg0` = reply layout digest; `arg1` = descriptor token | blob = `ReadSpec` |
//! | `DELTA_POLL` | `target_id` = view (≠ 0); `arg0` = reply layout digest; `arg1` = descriptor token | blob = cursor tag, after_tick, `ReadSpec` |
//!
//! **A reply fault's `target_id`:** a `DELTA_POLL` fault naming one of its views
//! ends that position alone; every other fault ends the request.
//!
//! **A `DELTA_POLL` reply** is one train per view, ended by a terminal whose
//! `target_id` is the view and whose `arg0`/`arg1` carry the tag and tick of the
//! [`DeltaCursor`] to read from next. Tick 0 is never sent.
//!
//! The module also holds the delta feed's ids: the [`DeltaCursor`] a
//! `DELTA_POLL` item and terminal carry, and the held-ids blob ([`encode_held`])
//! of a `SYNC_PUSHED` request, a single-item verb.

use crate::control::{frame_head, read_control};
use crate::region::Regions;
use crate::{
    CTRL_HEADER_SIZE, ClientVerb, ControlHeader, DecodedControl, Reader, SysFamily, Target, WireConflictMode, Writer,
    append_frame,
};
use std::fmt;
use std::num::NonZeroU64;
use std::ops::Range;

/// The `arg0` of a `PUSH_TXN` item built from no read. No read reports it, and
/// no commit exceeds it.
pub const BLIND: u64 = u64::MAX;

/// The read a `PUSH_TXN` family was built from, which COMMIT's OCC check
/// reads; a family built from no read carries none.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadBasis {
    /// The read's watermark.
    pub lsn: u64,
    /// The read covered the whole table, so a commit to any row of it after
    /// `lsn` refuses the family, not only one to a key the family writes.
    pub whole_table: bool,
}

impl ReadBasis {
    /// Carry `basis` in a `PUSH_TXN` item's header: `arg0` is its watermark,
    /// or [`BLIND`], and `flags.whole_read` its `whole_table`.
    pub fn stamp(basis: Option<Self>, hdr: &mut ControlHeader) {
        hdr.arg0 = basis.map_or(BLIND, |b| b.lsn);
        hdr.flags.whole_read = basis.is_some_and(|b| b.whole_table);
    }

    /// The basis a `PUSH_TXN` item's header carries ([`Self::stamp`]).
    pub fn of_item(hdr: &ControlHeader) -> Option<Self> {
        (hdr.arg0 != BLIND).then_some(ReadBasis {
            lsn: hdr.arg0,
            whole_table: hdr.flags.whole_read,
        })
    }
}

/// One family of a `PUSH_TXN`: the relation it writes, its conflict mode, the
/// read it was built from, its relation's shape record, and its rows.
pub struct PushTxnItem<'a> {
    pub target: Target,
    pub conflict_mode: WireConflictMode,
    pub basis: Option<ReadBasis>,
    /// The relation's shape record, which names no column.
    pub blob: &'a [u8],
    pub data: Regions<'a>,
}

/// Append the prologue of a multi-item `verb` frame to `out`: `arg0` as given,
/// every other field zero.
fn prologue(out: &mut Vec<u8>, verb: ClientVerb, arg0: u64) {
    append_frame(out, &ControlHeader::naming(verb, Target::from(0), arg0), &[], None);
}

/// Append a `PUSH_TXN` frame of one frame to `out`, without the 4-byte frame
/// length prefix.
pub fn encode_push_txn(out: &mut Vec<u8>, items: &[PushTxnItem<'_>]) {
    prologue(out, ClientVerb::PushTxn, 0);
    for it in items {
        let mut hdr = ControlHeader::naming(ClientVerb::PushTxn, it.target, 0);
        hdr.flags.conflict_mode = it.conflict_mode;
        ReadBasis::stamp(it.basis, &mut hdr);
        append_frame(out, &hdr, it.blob, Some(&it.data[..]));
    }
}

/// Append a `DDL_TXN` frame to `out`: one item per system family, named by its
/// table id alone, its block in `rows`.
pub fn encode_ddl_txn<'a>(out: &mut Vec<u8>, families: impl IntoIterator<Item = (SysFamily, Regions<'a>)>) {
    prologue(out, ClientVerb::DdlTxn, 0);
    for (family, data) in families {
        let hdr = ControlHeader::naming(ClientVerb::DdlTxn, family.into(), 0);
        append_frame(out, &hdr, &[], Some(&data[..]));
    }
}

/// The items of the item list at `body` of the multi-item `verb` frame
/// `frame`, in send order: each item's peeked control, its ranges indexing
/// `frame`. An item's `body` is the empty range at its end. `Err` for a verb
/// that is not multi-item, or an empty list.
pub fn decode_items(frame: &[u8], body: Range<usize>, verb: ClientVerb) -> Result<Items<'_>, String> {
    let Some(cap) = verb.shape().1 else {
        return Err(format!("{verb:?} is not a multi-item verb"));
    };
    if body.is_empty() {
        return Err(format!("{verb:?}: empty item list"));
    }
    let mut r = Reader::new(&frame[..body.end]);
    r.take(body.start)?;
    Ok(Items { r, verb, cap, read: 0 })
}

/// The items [`decode_items`] reads, each checked as it is read. The first
/// `Err` ends them.
pub struct Items<'a> {
    r: Reader<'a>,
    verb: ClientVerb,
    cap: usize,
    /// The items read so far.
    read: usize,
}

impl Iterator for Items<'_> {
    type Item = Result<DecodedControl, String>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.r.remaining() == 0 {
            return None;
        }
        let (verb, n) = (self.verb, self.read);
        self.read += 1;
        let item = if n == self.cap {
            Err(format!("{verb:?}: too many items (max {})", self.cap))
        } else {
            read_control(&mut self.r)
                .and_then(|c| c.check_request(verb, false).map_err(String::from).map(|()| c))
                .map_err(|e| format!("{verb:?} item {n}: {e}"))
        };
        if item.is_err() {
            self.r = Reader::new(&[]);
        }
        Some(item)
    }
}

/// One scan: the encoded `ReadSpec` `spec` over `target`, replied in the layout
/// whose digest is `reply_layout`: one `SCAN_MULTI` item.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ScanItem<'a> {
    /// The relation, and the token of the RESOLVE answer this read was built from.
    pub target: Target,
    pub reply_layout: u64,
    pub spec: &'a [u8],
}

/// Append a `SCAN_MULTI` frame to `out`, without the 4-byte frame length
/// prefix.
pub fn encode_scan_multi(out: &mut Vec<u8>, scans: &[ScanItem<'_>]) {
    prologue(out, ClientVerb::ScanMulti, 0);
    for s in scans {
        let hdr = ControlHeader::naming(ClientVerb::ScanMulti, s.target, s.reply_layout);
        append_frame(out, &hdr, s.spec, None);
    }
}

/// Decode a `SCAN_MULTI` frame body into its items, in request order.
pub fn decode_scan_multi(body: &[u8]) -> Result<Vec<ScanItem<'_>>, String> {
    decode_items(body, 0..body.len(), ClientVerb::ScanMulti)?
        .map(|c| {
            c.map(|c| ScanItem {
                target: c.hdr.target(),
                reply_layout: c.hdr.arg0,
                spec: &body[c.blob],
            })
        })
        .collect()
}

/// Bytes [`DeltaCursor::write_opt`] writes: two words.
const DELTA_CURSOR_BYTES: usize = 16;

/// A delta-feed position, held by the client alone: the boot, relation and
/// spec its rounds belong to (`tag`), and the last round of the view it covers
/// (`tick`).
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub struct DeltaCursor {
    pub tag: u64,
    pub tick: NonZeroU64,
}

impl DeltaCursor {
    /// The cursor a flat `(tag, tick)` pair spells; tick 0 spells none.
    pub fn from_pair(tag: u64, tick: u64) -> Option<DeltaCursor> {
        NonZeroU64::new(tick).map(|tick| DeltaCursor { tag, tick })
    }

    /// This cursor as a flat `(tag, tick)` pair.
    pub fn pair(self) -> (u64, u64) {
        (self.tag, self.tick.get())
    }

    /// Write `cursor` as the words it is carried in: its tag, then its tick,
    /// both zero for none.
    pub fn write_opt(w: &mut Writer, cursor: Option<Self>) {
        let (tag, tick) = cursor.map_or((0, 0), Self::pair);
        w.u64(tag).u64(tick);
    }

    /// [`Self::write_opt`]'s inverse.
    pub fn read_opt(r: &mut Reader) -> Result<Option<Self>, String> {
        let (tag, tick) = (r.u64()?, r.u64()?);
        Ok(Self::from_pair(tag, tick))
    }
}

/// One item of a DELTA_POLL: `spec` applied to every delta `view` recorded
/// after `from`, replied in the layout whose digest is `reply_layout`, which is
/// the spec's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeltaPollItem<'a> {
    /// The view, and the token of the RESOLVE answer this read was built from.
    pub view: Target,
    /// The cursor read from; `None` reads the view whole.
    pub from: Option<DeltaCursor>,
    pub reply_layout: u64,
    /// An encoded `ReadSpec` forwarding rows with no cut; `ReadSpec::all_rows`
    /// of no bound for the view's own rows.
    pub spec: &'a [u8],
}

/// A subscription's id: what a `DELTA_POLL` keeps a view under and a
/// `SYNC_PUSHED` names. A prologue `arg0` of `0` keeps none, so no
/// subscription is `0`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SubId(NonZeroU64);

impl SubId {
    /// The first id a client hands out.
    pub const FIRST: SubId = SubId(NonZeroU64::MIN);

    /// The id `id` spells; `None` for `0`.
    pub const fn new(id: u64) -> Option<SubId> {
        match NonZeroU64::new(id) {
            Some(id) => Some(SubId(id)),
            None => None,
        }
    }

    pub const fn get(self) -> u64 {
        self.0.get()
    }
}

impl fmt::Display for SubId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Append a `DELTA_POLL` frame to `out`, without the 4-byte frame length
/// prefix. Item `i` is kept as the subscription [`kept_as`]`(keep, i)`.
pub fn encode_delta_poll(out: &mut Vec<u8>, views: &[DeltaPollItem<'_>], keep: Option<SubId>) {
    prologue(out, ClientVerb::DeltaPoll, keep.map_or(0, SubId::get));
    for v in views {
        // The blob is the cursor's two words, then the spec.
        let blob_len = DELTA_CURSOR_BYTES + v.spec.len();
        crate::frame_buf::reserve(out, CTRL_HEADER_SIZE + blob_len);
        let hdr = ControlHeader::naming(ClientVerb::DeltaPoll, v.view, v.reply_layout);
        out.extend_from_slice(&frame_head(&hdr, blob_len, false));
        let (tag, tick) = v.from.map_or((0, 0), DeltaCursor::pair);
        out.extend_from_slice(&tag.to_le_bytes());
        out.extend_from_slice(&tick.to_le_bytes());
        out.extend_from_slice(v.spec);
    }
}

/// The subscription id item `item` of a `DELTA_POLL` keeping from `first` is
/// kept as. Panics past `u64::MAX`, where [`decode_delta_poll`] refuses a poll.
pub fn kept_as(first: SubId, item: usize) -> SubId {
    let id = first.0.checked_add(item as u64);
    SubId(id.expect("a subscription id past u64::MAX"))
}

/// A `SYNC_PUSHED` blob: the subscription ids its connection still holds.
pub fn encode_held(ids: impl IntoIterator<Item = SubId>) -> Vec<u8> {
    ids.into_iter().flat_map(|id| id.get().to_le_bytes()).collect()
}

/// The ids an [`encode_held`] blob names; one naming `0` is refused.
pub fn decode_held(blob: &[u8]) -> Result<Vec<SubId>, String> {
    let ids: Vec<u64> = crate::le_scalars(blob).map_err(|e| format!("SyncPushed: held ids: {e}"))?;
    ids.into_iter()
        .map(|id| SubId::new(id).ok_or_else(|| "SyncPushed: held ids: 0 names no subscription".to_string()))
        .collect()
}

/// A decoded `DELTA_POLL`: its items, and the first subscription id it keeps
/// them under.
#[derive(Debug)]
pub struct DeltaPoll<'a> {
    pub items: Vec<DeltaPollItem<'a>>,
    /// The prologue's `arg0`; `None` for a poll that keeps none.
    pub keep: Option<SubId>,
}

impl DeltaPoll<'_> {
    /// The subscription id each item is kept as, in item order; `None` for a
    /// poll that keeps none.
    pub fn kept(&self) -> Option<impl Iterator<Item = SubId> + use<>> {
        let n = self.items.len();
        self.keep.map(|first| (0..n).map(move |i| kept_as(first, i)))
    }
}

/// Decode the item list `body` of a `DELTA_POLL` frame under `prologue`. View
/// id `0` is refused: it is the id of a fault ending the request. So is a poll
/// whose kept ids would run past `u64::MAX`.
pub fn decode_delta_poll<'a>(body: &'a [u8], prologue: &ControlHeader) -> Result<DeltaPoll<'a>, String> {
    let items = decode_items(body, 0..body.len(), ClientVerb::DeltaPoll)?
        .map(|c| {
            let c = c?;
            if c.hdr.target_id == 0 {
                return Err("DeltaPoll: view id 0 names no view".to_string());
            }
            let blob = &body[c.blob];
            let mut r = Reader::new(blob);
            let from = DeltaCursor::read_opt(&mut r)
                .map_err(|_| format!("DeltaPoll: view {} carries no cursor", c.hdr.target_id))?;
            Ok(DeltaPollItem {
                view: c.hdr.target(),
                from,
                reply_layout: c.hdr.arg0,
                spec: &blob[r.pos()..],
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    let keep = SubId::new(prologue.arg0);
    if let Some(first) = keep
        && first.get().checked_add(items.len().saturating_sub(1) as u64).is_none()
    {
        return Err(format!(
            "DeltaPoll: {} subscriptions from {first} run past u64::MAX",
            items.len()
        ));
    }
    Ok(DeltaPoll { items, keep })
}

#[cfg(test)]
#[path = "tests/multi_frame.rs"]
mod tests;

#[cfg(test)]
#[path = "benches/multi_frame.rs"]
mod bench;
