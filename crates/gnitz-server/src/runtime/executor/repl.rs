//! The replication verbs: REPL_OPEN, the snapshot a follower bootstraps from;
//! REPL_POLL, the zones committed after its position; REPL_STATUS, a server's
//! position; and PROMOTE.

use std::time::Duration;

use super::snapshot::{self, HeldSnapshots};
use super::{Shared, cork_msg};
use crate::runtime::frame::WireMsg;
use crate::runtime::reactor::Peer;
use crate::runtime::sal::{expired, word_epoch};
use crate::runtime::sync::select2;
use gnitz_wire::repl::ReplPoll;
use gnitz_wire::{ControlHeader, WireFault};

/// The bytes of rows one poll answers with at most, whatever it asks; a zone
/// larger still is answered whole.
const MAX_POLL_BUDGET: u64 = 64 << 20;

/// How long one poll is held at most, whatever it asks.
const MAX_POLL_WAIT: Duration = Duration::from_secs(30);

/// The history of this server's log, or the refusal of a server keeping none.
fn history(shared: &Shared) -> Result<u64, WireFault> {
    shared.dispatcher.sal().retention().map(|r| r.history()).ok_or_else(|| {
        "this server keeps no log for followers: start it with --repl-retain"
            .to_string()
            .into()
    })
}

/// REPL_OPEN: a snapshot, held as SNAPSHOT_OPEN holds one, answered once every
/// zone it holds is durable, so a follower holds nothing a crash of this
/// server could take back.
pub(super) async fn open(shared: &Shared, peer: &mut Peer, held: &mut HeldSnapshots) -> Result<(), WireFault> {
    let history = history(shared)?;
    let (id, position) = snapshot::open(shared, held).await?;
    let sal = shared.dispatcher.sal();
    sal.durable_through(sal.watermark()).await;
    cork_msg(
        peer,
        WireMsg {
            hdr: ControlHeader::repl_cut(history, id, position),
            ..Default::default()
        },
    );
    Ok(())
}

/// REPL_POLL: the frames of the durable zones after the position asked for,
/// held while there are none, then the position reached in `arg0`. A poll that
/// crossed into a later epoch answers at once, even with no zone.
pub(super) async fn poll(shared: &Shared, peer: &mut Peer, blob: &[u8]) -> Result<u64, WireFault> {
    let poll = ReplPoll::decode(blob).map_err(super::decode_fault)?;
    if poll.history != history(shared)? {
        return Err(expired("a replication position of another history".to_string()));
    }
    let budget = poll.budget.clamp(1, MAX_POLL_BUDGET) as usize;
    let reactor = shared.dispatcher.reactor();
    let until = reactor.now() + Duration::from_millis(poll.wait_ms).min(MAX_POLL_WAIT);
    let sal = shared.dispatcher.sal();
    let mut after = poll.after;
    loop {
        // Corked in place; a walk that corked no zone wrote nothing.
        let out = peer.corked();
        let start = out.len();
        let (reached, zones) = sal
            .cork_after(after, budget, out)
            .inspect_err(|_| out.truncate(start))?;
        if zones > 0 || word_epoch(reached) != word_epoch(poll.after) || reactor.now() >= until {
            return Ok(reached);
        }
        after = reached;
        let deadline = reactor.sleep_until(until);
        let last = sal.zones().get();
        if last > reached {
            // Not durable yet; a SERIAL reservation's ACK asks for no fdatasync.
            let _ = select2(sal.durable_through(sal.watermark()), deadline).await;
        } else {
            let next = std::future::poll_fn(|cx| sal.zones().poll_reached(last + 1, cx));
            let _ = select2(next, deadline).await;
        }
    }
}

/// REPL_STATUS: the position, once at or past `at` or `wait_ms` passed: a
/// follower's applied one, or a primary's last durable zone.
pub(super) async fn status(shared: &Shared, peer: &mut Peer, hdr: &ControlHeader) -> Result<(), WireFault> {
    let (history, position) = match shared.follower.as_ref().filter(|f| !f.promoted()) {
        Some(follower) => {
            let until = shared.dispatcher.reactor().now() + Duration::from_millis(hdr.arg1).min(MAX_POLL_WAIT);
            follower.reached(shared, hdr.arg0, until).await;
            follower.applied()
        }
        None => {
            let sal = shared.dispatcher.sal();
            let position = sal.zones().get();
            sal.durable_through(sal.watermark()).await;
            (shared.dispatcher.sal().retention().map_or(0, |r| r.history()), position)
        }
    };
    let hdr = ControlHeader::ack(history, position);
    cork_msg(peer, WireMsg { hdr, ..Default::default() });
    Ok(())
}

/// PROMOTE: stop following, and record that this server took over, durably.
pub(super) async fn promote(shared: &Shared) -> Result<u64, WireFault> {
    let follower = shared
        .follower
        .as_ref()
        .ok_or_else(|| "this server follows no primary".to_string())?;
    if let Some(why) = follower.promote().await {
        gnitz_foundation::gnitz_note!("replication: promoted after following failed: {why}");
    }
    let lsn = record_promotion(shared).await?;
    gnitz_foundation::gnitz_info!("replication: promoted; taking writes");
    Ok(lsn)
}

/// Record, durably, that this server took over from the primary it followed:
/// no later `--follow` resumes it under writes that primary never made.
pub(super) async fn record_promotion(shared: &Shared) -> Result<u64, WireFault> {
    let mut excl = shared.dispatcher.sal().lock().await;
    let (_, lsn) = shared
        .dispatcher
        .emit_zone(&mut excl, |cat, sink| cat.log_promoted(sink))?;
    drop(excl);
    shared.dispatcher.sal().durable_through(lsn).await;
    Ok(lsn)
}
