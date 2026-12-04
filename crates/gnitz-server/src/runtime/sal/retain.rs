//! The log's closed epochs kept for followers, and the walk that reads
//! committed zones back as `REPL_POLL` frames.
//!
//! A replication position is an [`epoch_word`] whose offset is the next group
//! a follower has not read. Each epoch the ring drops is first copied, through
//! its last committed zone, into a segment and synced, so a segment's groups
//! verify as the live ring's do; a position past a segment's end is that
//! epoch's end. Only durable zones are read back.
//!
//! The history is minted with the retention directory, which no backup copies.

use std::cell::{OnceCell, RefCell};
use std::io;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use super::format::{epoch_word, payload_parse};
use super::log::{Ring, SalLog, SalMessage};
use super::request::Ingest;
use crate::runtime::frame::WireMsg;
use gnitz_foundation::posix_io::Mmap;
use gnitz_foundation::{gnitz_note, gnitz_warn, posix_io};
use gnitz_wire::repl::Piece;
use gnitz_wire::{MAX_FRAME_PAYLOAD, WireFault, WireStatus};
use gnitz_zset::repr::MemBatch;
use gnitz_zset::schema::decode_schema_record;

/// The directory under the data directory that holds what replication keeps:
/// the history and segments here, and a follower's lineage.
pub(crate) const DIR: &str = "repl";
const HISTORY: &str = "history";

/// The refusal of a replication position this server does not hold: dropped
/// past the budget, or never one of its log's. The follower bootstraps again.
pub(crate) fn expired(text: String) -> WireFault {
    WireFault { status: WireStatus::ReplExpired, text }
}

/// The refusal of a position this server may yet apply as far as: asked
/// again, it may answer.
pub(crate) fn behind(text: String) -> WireFault {
    WireFault { status: WireStatus::ReplBehind, text }
}

/// The retention of one data directory.
pub(crate) struct Retention {
    dir: PathBuf,
    /// The bytes of segments kept at most; the newest that holds a zone is kept
    /// whatever its size.
    budget: u64,
    history: u64,
    /// Every segment, oldest first.
    segments: RefCell<Vec<Segment>>,
}

/// A kept epoch's file, mapped; `None` when it keeps no group.
pub(super) type Mapped = Rc<Option<Mmap>>;

/// One closed epoch's kept groups.
struct Segment {
    epoch: u32,
    size: u64,
    /// Its file, mapped by the first walk that reads it.
    mapped: OnceCell<Mapped>,
}

impl Segment {
    fn new(epoch: u32, size: u64) -> Self {
        Segment { epoch, size, mapped: OnceCell::new() }
    }
}

impl Retention {
    /// Open `data_dir`'s retention, minting its history the first time.
    pub(crate) fn open(data_dir: &str, budget: u64) -> Result<Retention, String> {
        let dir = Path::new(data_dir).join(DIR);
        posix_io::create_dir_all_durable(&dir).map_err(|e| format!("create '{}': {e}", dir.display()))?;
        let history = read_or_mint_history(&dir.join(HISTORY))?;
        let mut segments = Vec::new();
        for entry in std::fs::read_dir(&dir).map_err(|e| format!("read '{}': {e}", dir.display()))? {
            let entry = entry.map_err(|e| format!("read '{}': {e}", dir.display()))?;
            let name = entry.file_name();
            let epoch = (name.to_str())
                .and_then(|n| n.strip_suffix(".seg")?.parse().ok())
                .filter(|&e| segment_name(e) == *name);
            if let Some(epoch) = epoch {
                segments.push(Segment::new(epoch, entry.metadata().map_err(|e| e.to_string())?.len()));
            }
        }
        segments.sort_unstable_by_key(|s| s.epoch);
        Ok(Retention {
            dir,
            budget,
            history,
            segments: RefCell::new(segments),
        })
    }

    pub(crate) fn history(&self) -> u64 {
        self.history
    }

    /// `data_dir`'s history, `None` where none was minted: what [`Self::open`]
    /// reads, without minting one.
    pub(crate) fn stored_history(data_dir: &str) -> Result<Option<u64>, String> {
        read_history(&Path::new(data_dir).join(DIR).join(HISTORY))
    }

    /// Whether epoch `epoch` is kept.
    pub(super) fn keeps(&self, epoch: u32) -> bool {
        self.segments.borrow().iter().any(|s| s.epoch == epoch)
    }

    /// The oldest epoch kept, `None` while none is.
    pub(crate) fn first_epoch(&self) -> Option<u32> {
        self.segments.borrow().first().map(|s| s.epoch)
    }

    /// Give up `data_dir`'s history and every epoch kept under it: the next
    /// [`Self::open`] mints another. What a server whose log drops zones it
    /// already committed does, since a follower may hold them.
    pub(crate) fn forget(data_dir: &str) -> Result<(), String> {
        let dir = Path::new(data_dir).join(DIR);
        let Ok(entries) = std::fs::read_dir(&dir) else {
            return Ok(());
        };
        for entry in entries {
            let path = entry.map_err(|e| format!("read '{}': {e}", dir.display()))?.path();
            let name = path.file_name().and_then(|n| n.to_str()).unwrap_or_default();
            if name == HISTORY || name.ends_with(".seg") {
                std::fs::remove_file(&path).map_err(|e| format!("remove '{}': {e}", path.display()))?;
            }
        }
        posix_io::fsync_dir(&dir).map_err(|e| format!("sync '{}': {e}", dir.display()))
    }

    fn segment_path(&self, epoch: u32) -> PathBuf {
        self.dir.join(segment_name(epoch))
    }

    /// Keep the first `end` bytes of `log`'s ring — through its last committed
    /// zone — as epoch `epoch`'s segment, then drop the oldest past the budget.
    /// A failed copy drops every segment, so no follower reads across the gap
    /// it would leave. Epoch 0 is no log's.
    pub(super) fn keep(&self, log: &SalLog, epoch: u32, end: u64) {
        if epoch == 0 {
            return;
        }
        let mut segments = self.segments.borrow_mut();
        segments.retain(|s| s.epoch != epoch);
        if let Err(e) = log.copy_prefix(end, &self.segment_path(epoch)) {
            gnitz_warn!("replication: keeping epoch {epoch} failed ({e}); every kept epoch is dropped");
            for s in segments.drain(..) {
                let _ = std::fs::remove_file(self.segment_path(s.epoch));
            }
            return;
        }
        segments.push(Segment::new(epoch, end));
        segments.sort_unstable_by_key(|s| s.epoch);
        let mut total: u64 = segments.iter().map(|s| s.size).sum();
        // The newest epoch holding a zone is kept whatever its size: a
        // follower resumes from its last zone, whatever empty epochs follow.
        while total > self.budget && segments[1..].iter().any(|s| s.size > 0) {
            let Segment { epoch: e, size, .. } = segments.remove(0);
            if let Err(err) = std::fs::remove_file(self.segment_path(e)) {
                gnitz_warn!("replication: dropping epoch {e} failed: {err}");
            }
            total -= size;
            gnitz_note!("replication: dropped epoch {e} past the retention budget");
        }
    }

    /// Every kept epoch from `first` on, oldest first, each mapped; `None` for
    /// an empty one. Expired when `first` itself is not kept.
    pub(super) fn mapped_from(&self, first: u32) -> Result<Vec<(u32, Mapped)>, WireFault> {
        if !self.keeps(first) {
            return Err(expired(format!("epoch {first} of the log is no longer kept")));
        }
        (self.segments.borrow().iter())
            .filter(|s| s.epoch >= first)
            .map(|s| {
                if let Some(mapped) = s.mapped.get() {
                    return Ok((s.epoch, Rc::clone(mapped)));
                }
                let mapped = std::fs::File::open(self.segment_path(s.epoch))
                    .and_then(|f| Mmap::of_file(&f))
                    .map_err(|err| expired(format!("kept epoch {} cannot be read ({err})", s.epoch)))?;
                Ok((s.epoch, Rc::clone(s.mapped.get_or_init(|| Rc::new(mapped)))))
            })
            .collect()
    }
}

fn segment_name(epoch: u32) -> std::ffi::OsString {
    format!("{epoch:010}.seg").into()
}

/// The history in `path`, minted there if there is none. Never 0, which is
/// the history of no position.
fn read_or_mint_history(path: &Path) -> Result<u64, String> {
    if let Some(history) = read_history(path)? {
        return Ok(history);
    }
    let mut bytes = [0u8; 8];
    ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut bytes)
        .map_err(|_| "no randomness for a replication history".to_string())?;
    bytes[0] |= 1;
    posix_io::write_file_durable(path, &bytes, 0o644).map_err(|e| format!("write '{}': {e}", path.display()))?;
    Ok(u64::from_le_bytes(bytes))
}

/// The history at `path`, `None` where none was minted.
fn read_history(path: &Path) -> Result<Option<u64>, String> {
    match std::fs::read(path) {
        Ok(bytes) => (bytes.try_into())
            .map(|bytes| Some(u64::from_le_bytes(bytes)))
            .map_err(|_| format!("'{}' is not a replication history", path.display())),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(format!("read '{}': {e}", path.display())),
    }
}

/// How far a [`cork_zones`] walk got.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Walked {
    /// The offset of the next group it did not read.
    pub(crate) at: u64,
    /// The zones it corked.
    pub(crate) zones: usize,
    /// It stopped at the end of what the ring holds of the epoch, not at the
    /// limit or the budget.
    pub(crate) exhausted: bool,
}

/// Cork into `out` the frames of every committed zone of `epoch` in `ring`
/// from the group base `from`, while each zone's position is at most `limit`
/// and `out` has grown by less than `budget` bytes: one zone at least, if one
/// is there. Every non-zone group is passed over. Expired for a position that
/// is no group base of the epoch.
pub(super) fn cork_zones(
    ring: Ring<'_>,
    epoch: u32,
    from: u64,
    limit: u64,
    budget: usize,
    out: &mut Vec<u8>,
) -> Result<Walked, WireFault> {
    if ring.prefix_word(from) != 0 && ring.group_at(from, epoch).is_none() {
        return Err(expired(format!(
            "replication position {:#x} is no group of epoch {epoch}",
            epoch_word(epoch, from)
        )));
    }
    let start = out.len();
    let (mut at, mut zones) = (from, 0);
    let mut members = Vec::new();
    for msg in ring.walk(from, epoch) {
        if !msg.head.zoned() {
            if members.is_empty() {
                at = msg.end;
            }
            continue;
        }
        let (end, zone_end) = (msg.end, msg.head.zone_end());
        members.push(msg);
        if !zone_end {
            continue;
        }
        let position = epoch_word(epoch, end);
        if position > limit {
            return Ok(Walked { at, zones, exhausted: false });
        }
        if let Some(damaged) = members.iter().find(|m| !m.intact()) {
            return Err(format!("the zone member at offset {} of epoch {epoch} is damaged", damaged.base).into());
        }
        cork_zone(&members, position, out)?;
        members.clear();
        zones += 1;
        at = end;
        if out.len() - start >= budget {
            return Ok(Walked { at, zones, exhausted: false });
        }
    }
    Ok(Walked { at, zones, exhausted: true })
}

/// Cork one zone's frames: per member payload, its rows under its shape
/// record, cut into as many frames as they need. The last frame sets
/// `zone_end`.
fn cork_zone(members: &[SalMessage<'_>], position: u64, out: &mut Vec<u8>) -> Result<(), WireFault> {
    for (group, msg) in members.iter().enumerate() {
        let target = match Ingest::decode(&msg.head.request)? {
            Ingest::Push { tid, .. } => tid,
            Ingest::DdlSync { family } => family.id(),
        };
        let last_member = group + 1 == members.len();
        let piece = |zone_end| {
            Piece {
                target,
                position,
                group: group as u32,
                zone_end,
            }
            .header()
        };
        let mut payloads = msg.payloads().peekable();
        if payloads.peek().is_none() {
            WireMsg {
                hdr: piece(last_member),
                ..Default::default()
            }
            .encode_framed(out);
        }
        while let Some(payload) = payloads.next() {
            let last_payload = last_member && payloads.peek().is_none();
            let (record, block) = payload_parse(payload)?;
            let schema;
            let batch = match block {
                Some(block) => {
                    schema = decode_schema_record(record)?;
                    Some(MemBatch::of_wal_block(block, &schema)?).filter(|b| !b.is_empty())
                }
                None => None,
            };
            let Some(batch) = batch else {
                let msg = WireMsg {
                    hdr: piece(last_payload),
                    blob: record,
                    data: None,
                };
                msg.check_size()?;
                msg.encode_framed(out);
                continue;
            };
            let mut from = 0;
            while from < batch.len() {
                let (msg, next) =
                    WireMsg::next_rows_frame(piece, record, batch, from, MAX_FRAME_PAYLOAD, last_payload)?;
                msg.encode_framed(out);
                from = next;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "tests/retain.rs"]
mod tests;
