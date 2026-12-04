//! What a follower's data directory follows, and what a boot decides with it
//! before it replays its log.
//!
//! A follower commits each zone it replicates as one zone of its own whose last
//! member carries the zone's origin: its position in the history followed. The
//! [`Lineage`] file, `<data_dir>/repl/lineage`, says which history that is and
//! where in this server's own log its origins start; with the origins the log's
//! tail carries, it says exactly which zone of the history this server holds
//! last.
//!
//! A boot under `--follow` whose target is not the one its lineage follows asks
//! that target where it stands ([`settle`]): from the zones it holds, either
//! on, under the target's history, or past the point where the target stopped
//! following the history they share. Zones past that point that are still in
//! the log's unreplayed tail are dropped before the replay, as if they had
//! never committed. Where a store already holds one, a follower reads the
//! database again, and a server holding writes it took as a primary refuses to
//! boot rather than drop them.

use std::path::{Path, PathBuf};
use std::time::Duration;

use gnitz_core::{ClientError, GnitzClient, block_on};
use gnitz_foundation::{gnitz_note, gnitz_warn, posix_io};
use gnitz_wire::repl::ReplJoined;
use gnitz_wire::{WireStatus, Writer, decode_all};

use super::sal::{CommittedTail, REPL_DIR, Retention, word_epoch};
use crate::catalog::SysFamily;
use gnitz_store::relation::stored_mark;

const FILE: &str = "lineage";

/// The lineage file's layout: a word of the data directory's format.
pub(crate) const LINEAGE_FORMAT: u64 = 1;

/// What a follower's data directory follows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Lineage {
    /// The server followed.
    pub(crate) target: String,
    /// The history followed; `0` while a bootstrap has not completed, when the
    /// server holds no point of any.
    pub(crate) history: u64,
    /// The position of `history` this server's state equals at `base`: where
    /// its bootstrap read the primary, or where it joined it.
    pub(crate) cut: u64,
    /// The position of this server's own log at which its state equals `cut`
    /// of `history`. Every zone it commits past `base` carries its origin.
    pub(crate) base: u64,
    /// The last zone of `history` the stores hold, at least: raised ahead of
    /// each base round that folds the log into them.
    pub(crate) through: u64,
    /// Following ended — PROMOTE, or a boot without `--follow` — so `through`
    /// is final, and the server takes writes.
    pub(crate) promoted: bool,
    /// The zones of this server's own log past this position that a boot
    /// whose tail is of its epoch drops: a rollback the boot that decided it
    /// may not live to finish.
    pub(crate) replay_limit: Option<u64>,
}

impl Lineage {
    fn path(data_dir: &str) -> PathBuf {
        Path::new(data_dir).join(REPL_DIR).join(FILE)
    }

    /// `data_dir`'s lineage, `None` where it has none.
    pub(crate) fn read(data_dir: &str) -> Result<Option<Lineage>, String> {
        let path = Self::path(data_dir);
        let bytes = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(format!("read '{}': {e}", path.display())),
        };
        decode_all(&bytes, &path.display().to_string(), |r| {
            Ok(Lineage {
                target: r.str32()?.to_string(),
                history: r.u64()?,
                cut: r.u64()?,
                base: r.u64()?,
                through: r.u64()?,
                promoted: r.bool()?,
                replay_limit: Some(r.u64()?).filter(|&limit| limit != 0),
            })
        })
        .map(Some)
    }

    /// Make this `data_dir`'s lineage, durably.
    pub(crate) fn write(&self, data_dir: &str) -> Result<(), String> {
        let path = Self::path(data_dir);
        let mut w = Writer::new();
        w.bytes32(self.target.as_bytes())
            .u64(self.history)
            .u64(self.cut)
            .u64(self.base)
            .u64(self.through)
            .bool(self.promoted)
            .u64(self.replay_limit.unwrap_or(0));
        let dir = path.parent().expect("the lineage lies in the replication directory");
        posix_io::create_dir_all_durable(dir).map_err(|e| format!("create '{}': {e}", dir.display()))?;
        posix_io::write_file_durable(&path, w.as_slice(), 0o644).map_err(|e| format!("write '{}': {e}", path.display()))
    }

    /// Remove `data_dir`'s lineage, durably.
    pub(crate) fn remove(data_dir: &str) -> Result<(), String> {
        let path = Self::path(data_dir);
        match std::fs::remove_file(&path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(format!("remove '{}': {e}", path.display())),
        }
        let dir = path.parent().expect("the lineage lies in the replication directory");
        posix_io::fsync_dir(dir).map_err(|e| format!("sync '{}': {e}", dir.display()))
    }

    /// The lineage of a follower of `target` whose bootstrap has not completed:
    /// a copy, which holds nothing a primary wrote here.
    pub(crate) fn bootstrapping(target: &str) -> Lineage {
        Lineage::joined(target, 0, 0, 0, None)
    }

    /// The lineage of a follower of `target` whose state at `base` of its own
    /// log is `cut` of `history`, dropping the zones past `replay_limit` first.
    pub(crate) fn joined(target: &str, history: u64, cut: u64, base: u64, replay_limit: Option<u64>) -> Lineage {
        Lineage {
            target: target.to_string(),
            history,
            cut,
            base,
            through: cut,
            promoted: false,
            replay_limit,
        }
    }

    /// Whether a server with this lineage, started with `--follow=target`,
    /// goes on following as it did.
    fn resumes(&self, target: &str) -> bool {
        !self.promoted && self.target == target
    }

    /// The last zone of `history` a server with this lineage holds, `tail`
    /// its log's unreplayed tail: `through`, or the origin of a zone the tail
    /// closes past `base`.
    fn held(&self, tail: &CommittedTail) -> u64 {
        self.through.max(tail.origin_after(self.base))
    }
}

/// What a boot settled about replication before replaying its log.
pub(crate) struct Settled {
    /// The lineage it serves under: under `--follow`, one following its
    /// target, which holds no point of any history before a bootstrap.
    pub(crate) lineage: Option<Lineage>,
    /// The log kept for followers, when the server keeps one.
    pub(crate) retention: Option<Retention>,
}

/// The last zone of this server's own log its stores may hold, from what its
/// system stores were last flushed at: every fold of the log into a store
/// flushes them first, at a floor covering every zone laid out by then.
fn folded(data_dir: &str) -> Result<u64, String> {
    SysFamily::ALL.into_iter().try_fold(0, |folded, family| {
        Ok(folded.max(stored_mark(data_dir, family.id())?.unwrap_or(0)))
    })
}

/// Settle `data_dir`'s replication ahead of the replay of `tail`: a pending
/// rollback applied, a rejoin decided where `follow` names a target the
/// lineage does not follow, the lineage promoted where it names none.
/// Refused where following `follow` would discard writes this data directory
/// took as a primary. `retain` is `--repl-retain`'s budget.
pub(crate) fn settle(
    data_dir: &str,
    follow: Option<&str>,
    tail: &mut CommittedTail,
    retain: Option<u64>,
) -> Result<Settled, String> {
    let mut lineage = Lineage::read(data_dir)?;
    // A rollback the boot that decided it may not have lived to finish: one
    // that did rewound the log past the limit's epoch.
    if let Some(limit) = lineage.as_ref().and_then(|l| l.replay_limit)
        && word_epoch(limit) == word_epoch(tail.start())
    {
        roll_back(data_dir, tail, limit)?;
    }

    if let Some(target) = follow
        && !lineage.as_ref().is_some_and(|l| l.resumes(target))
    {
        let folded = folded(data_dir)?;
        // Known by the history its lineage follows, unless promoted, else by
        // its own, which a server keeping no log for followers has none of.
        let known_by = lineage.as_ref().filter(|l| !l.promoted);
        let identity = match known_by {
            Some(l) => (l.history != 0).then(|| (l.history, l.held(tail))),
            None => {
                let last = tail.last_zone().unwrap_or(folded);
                let history = if retain.is_some() {
                    Retention::stored_history(data_dir)?
                } else {
                    None
                };
                history.filter(|_| last > 0).map(|history| (history, last))
            }
        };
        let joined = match identity {
            Some(identity) => join(data_dir, target, tail, known_by, identity, folded)?,
            None => None,
        };
        match &joined {
            // A copy of another server's database, or none, is read again
            // whole; a primary's own writes are not dropped unasked.
            None => {
                if known_by.is_none() && (tail.last_zone().is_some() || folded > 0) {
                    return Err(format!(
                        "{data_dir} holds writes it took as a primary that {target} does not hold, and cannot \
                         drop them: start it without --follow, or empty it to follow {target}"
                    ));
                }
                Lineage::remove(data_dir)?;
            }
            Some(l) => {
                if let Some(limit) = l.replay_limit {
                    roll_back(data_dir, tail, limit)?;
                }
            }
        }
        lineage = joined;
    }

    match (lineage.as_mut(), follow) {
        (Some(l), Some(target)) if l.resumes(target) && l.history != 0 => {
            // The boot folds the tail into the stores: `through` names its
            // last zone first.
            let held = l.held(tail);
            if held > l.through {
                l.through = held;
                l.write(data_dir)?;
            }
        }
        (Some(l), None) if !l.promoted => {
            if l.history == 0 {
                // A bootstrap that never completed: a copy of nothing.
                Lineage::remove(data_dir)?;
                lineage = None;
            } else {
                l.through = l.held(tail);
                l.promoted = true;
                l.write(data_dir)?;
            }
            gnitz_note!("replication: a follower's data directory, served without --follow: promoted");
        }
        _ => {}
    }
    if let Some(target) = follow {
        lineage.get_or_insert_with(|| Lineage::bootstrapping(target));
    }
    let retention = retain.map(|budget| Retention::open(data_dir, budget)).transpose()?;
    Ok(Settled { lineage, retention })
}

/// Drop the zones of `tail` past `limit`, a position of its epoch, as if they
/// had never committed, and the history they were committed under: a follower
/// may hold them.
fn roll_back(data_dir: &str, tail: &mut CommittedTail, limit: u64) -> Result<(), String> {
    let dropped = tail.zones().filter(|&(lsn, _)| lsn > limit).count();
    tail.limit_to(limit);
    Retention::forget(data_dir)?;
    gnitz_note!("replication: rolled back {dropped} zone(s) past {limit:#x} of this server's log");
    Ok(())
}

/// Ask `target` where a server holding zone `last` of history `history` last
/// stands in its log until it answers, and answer the lineage the boot goes on
/// under, written: one following `target` from there, rolling back first where
/// the answer forks and no store holds a zone past the fork; `None` where
/// `target` holds no such point, or the stores do. `known_by` is the lineage
/// the server is known by, `None` for its own history; `folded` is what its
/// stores may hold ([`folded`]).
fn join(
    data_dir: &str,
    target: &str,
    tail: &CommittedTail,
    known_by: Option<&Lineage>,
    (history, last): (u64, u64),
    folded: u64,
) -> Result<Option<Lineage>, String> {
    let mut backoff = Duration::from_millis(100);
    let joined = loop {
        let answer = GnitzClient::connect(target).and_then(|mut client| block_on(client.repl_join(history, last)));
        match answer {
            Ok(joined) => break joined,
            Err(ClientError::Refused(f)) if f.status == WireStatus::ReplExpired => {
                gnitz_note!("replication: {target} holds no point of this server's log ({})", f.text);
                return Ok(None);
            }
            Err(ClientError::Refused(f)) if f.status == WireStatus::ReplBehind => {
                gnitz_note!("replication: {target} has not yet applied this server's last zone; asking again");
            }
            Err(ClientError::Refused(f)) => return Err(format!("joining {target} was refused: {}", f.text)),
            Err(e) => gnitz_warn!("replication: asking {target} where this server stands failed: {e}; retrying"),
        }
        std::thread::sleep(backoff);
        backoff = (backoff * 2).min(Duration::from_secs(5));
    };
    let ReplJoined { history: joined, position, fork } = joined;
    let limit = match fork {
        None => None,
        Some(fork) => {
            let Some(limit) = rollback_limit(tail, known_by, folded, fork) else {
                gnitz_warn!(
                    "replication: this server holds zones past {fork:#x}, where {target} stopped following the \
                     history they share, and its stores hold some of them"
                );
                return Ok(None);
            };
            Some(limit)
        }
    };
    // The log replayed ends at its last zone at or below the limit, or at the
    // tail's start where it keeps none.
    let base = tail.last_zone_at(limit.unwrap_or(u64::MAX)).unwrap_or(tail.start());
    let lineage = Lineage::joined(target, joined, position, base, limit);
    lineage.write(data_dir)?;
    gnitz_note!("replication: joined {target} at {position:#x}");
    Ok(Some(lineage))
}

/// The position of this server's log its replay stops at to hold nothing past
/// `fork` of the history it is known by, `None` where a store may hold a zone
/// past it: `folded` is the last zone they may hold ([`folded`]). `lineage` is
/// the one it is known by, `None` for its own history.
fn rollback_limit(tail: &CommittedTail, lineage: Option<&Lineage>, folded: u64, fork: u64) -> Option<u64> {
    let Some(l) = lineage else {
        // Its own history: positions of its own log.
        return (folded <= fork).then(|| fork.max(tail.start()));
    };
    // The stores hold every zone the lineage's `through` names; past it, each
    // zone the tail closes carries its origin, every one up to `base` none of
    // the history that `through` does not cover.
    if l.through > fork {
        return None;
    }
    let mut limit = tail.start();
    for (lsn, origin) in tail.zones() {
        if lsn > l.base && (origin == 0 || origin > fork) {
            break;
        }
        limit = lsn;
    }
    (folded <= limit).then_some(limit)
}

#[cfg(test)]
#[path = "tests/lineage.rs"]
mod tests;
