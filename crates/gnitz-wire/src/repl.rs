//! Replication: the `REPL_OPEN` answer, the `REPL_POLL` request and the
//! header of each frame of its reply train.
//!
//! A replication position is the primary's own: it orders the zones its log
//! committed, across checkpoints and restarts, and means nothing to another
//! server. A follower holds the position it applied through together with the
//! history it came from, and a primary refuses a position of any other history.

use crate::codec::{Writer, decode_all};
use crate::control::{ControlHeader, WireFlags};

/// What `REPL_OPEN` pinned: a snapshot of every base table and system family,
/// at replication position `position` of history `history`, durable on the
/// primary.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplCut {
    pub history: u64,
    pub snapshot: u64,
    pub position: u64,
}

impl ReplCut {
    /// The answer's header: the history in `target_id`, the snapshot in
    /// `arg0`, the position in `arg1`.
    pub fn header(&self) -> ControlHeader {
        ControlHeader {
            target_id: self.history,
            arg0: self.snapshot,
            arg1: self.position,
            ..Default::default()
        }
    }

    /// The cut a [`Self::header`] carries.
    pub fn read(hdr: &ControlHeader) -> ReplCut {
        ReplCut {
            history: hdr.target_id,
            snapshot: hdr.arg0,
            position: hdr.arg1,
        }
    }
}

/// A `REPL_JOIN` answer: a server whose last zone of the history it follows is
/// `fork` of it, where `fork` is not `None`, holds from there what this server
/// holds at `position` of `history`, and goes on following it from there. A
/// server past `fork` first drops the zones it holds past it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplJoined {
    pub history: u64,
    pub position: u64,
    pub fork: Option<u64>,
}

impl ReplJoined {
    /// The answer's header: the history in `target_id`, the position in
    /// `arg0`, the fork in `arg1`, `0` for none — no position is 0.
    pub fn header(&self) -> ControlHeader {
        ControlHeader {
            target_id: self.history,
            arg0: self.position,
            arg1: self.fork.unwrap_or(0),
            ..Default::default()
        }
    }

    /// The answer a [`Self::header`] carries.
    pub fn read(hdr: &ControlHeader) -> ReplJoined {
        ReplJoined {
            history: hdr.target_id,
            position: hdr.arg0,
            fork: (hdr.arg1 != 0).then_some(hdr.arg1),
        }
    }
}

/// What a follower asks a primary for: the zones committed after `after` in
/// `history`, up to about `budget` bytes of rows — always at least one whole
/// zone — waiting up to `wait_ms` while there is none.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplPoll {
    pub history: u64,
    pub after: u64,
    pub wait_ms: u64,
    pub budget: u64,
}

impl ReplPoll {
    pub fn encode(&self) -> Vec<u8> {
        let mut w = Writer::new();
        w.u64(self.history).u64(self.after).u64(self.wait_ms).u64(self.budget);
        w.into_vec()
    }

    pub fn decode(blob: &[u8]) -> Result<ReplPoll, String> {
        decode_all(blob, "replication poll", |r| {
            Ok(ReplPoll {
                history: r.u64()?,
                after: r.u64()?,
                wait_ms: r.u64()?,
                budget: r.u64()?,
            })
        })
    }
}

/// One frame of a `REPL_POLL` reply: some rows of member `group` of the zone at
/// replication position `position`, all of whose rows the frames of that zone
/// carry, in order. A member's rows may span several frames, each its own
/// batch under the shape record in the frame's blob. `zone_end` is set on the
/// zone's last frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Piece {
    /// The base table, or the system family: an id below
    /// [`crate::FIRST_USER_TABLE_ID`].
    pub target: u64,
    pub position: u64,
    pub group: u32,
    pub zone_end: bool,
}

const ZONE_END_BIT: u64 = 1;
const GROUP_SHIFT: u32 = 32;

impl Piece {
    /// The frame header: a reply-train continuation, `arg1` packing the
    /// zone-end bit and the member index.
    pub fn header(&self) -> ControlHeader {
        ControlHeader {
            target_id: self.target,
            arg0: self.position,
            arg1: if self.zone_end { ZONE_END_BIT } else { 0 } | (self.group as u64) << GROUP_SHIFT,
            flags: WireFlags { continuation: true, ..Default::default() },
            ..Default::default()
        }
    }

    /// The piece a reply frame's header names; `Err` for one no server writes.
    pub fn read(hdr: &ControlHeader) -> Result<Piece, String> {
        if hdr.arg1 & !(ZONE_END_BIT | (u32::MAX as u64) << GROUP_SHIFT) != 0 {
            return Err("a replication piece setting undefined bits".into());
        }
        Ok(Piece {
            target: hdr.target_id,
            position: hdr.arg0,
            group: (hdr.arg1 >> GROUP_SHIFT) as u32,
            zone_end: hdr.arg1 & ZONE_END_BIT != 0,
        })
    }
}

#[cfg(test)]
#[path = "tests/repl.rs"]
mod tests;
