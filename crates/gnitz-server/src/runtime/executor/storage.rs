//! `_system.storage` brought up to what the workers' stores hold.
//!
//! A step asks every worker for its rows and reads the table's own, in one cut
//! of the log, and commits the difference: a changed row replaces its key's,
//! and a key no worker reports any more is deleted. The table's own rows are
//! the last step's answer, so a step needs no state of its own: what a
//! checkpoint kept from an earlier process, a restart at another worker count
//! or a failed step leaves is what the next step corrects. A step that changes
//! nothing writes nothing.
//!
//! Besides the steps every server-written table takes, a scan of the table
//! steps it first.

use gnitz_wire::{ReadBound, ReadSpec, STORAGE, WireFault};
use gnitz_zset::repr::Batch;
use gnitz_zset::schema::SchemaDescriptor;

use super::Shared;
use super::server_table::ServerTable;
use crate::runtime::reactor::TrainLease;
use crate::runtime::sal::Read;

/// Commit what the workers' stores hold now, every acknowledged push ticked in,
/// over what the table holds. The caller holds the table's step lock.
pub(super) async fn step(shared: &Shared) -> Result<(), WireFault> {
    if !shared.dispatcher.nothing_pending() {
        shared.dispatcher.drain(shared.dispatcher.reactor().now()).await?;
    }
    // Under the catalog guard, as every write is, so no DDL lands mid-step.
    let _catalog = shared.catalog_rwlock.read().await;
    let schema = shared.cat().registry.relation_or_err(STORAGE.id)?.schema();
    let spec = ReadSpec::all_rows(ReadBound::None).encode();
    let mut lease = shared
        .dispatcher
        .scan_cut(|cut| {
            cut.read(Read::Storage)?;
            cut.read(Read::ScanSpec {
                tid: STORAGE.id,
                reply_layout: schema.layout_digest(),
                spec: &spec,
            })
        })
        .await?;
    let now = gather(&mut lease, &schema).await?;
    let held = gather(&mut lease, &schema).await?;
    drop(lease);
    let changes = changes(now, held);
    if changes.is_empty() {
        return Ok(());
    }
    ServerTable::Storage.commit(shared, changes).await
}

/// The rows of the lease's next train, every worker's.
async fn gather(lease: &mut TrainLease, schema: &SchemaDescriptor) -> Result<Batch, WireFault> {
    let train = lease.next_train().await;
    let mut rows = Batch::empty_with_schema(schema);
    while let Some(frame) = train.next().await? {
        let frame = frame.rows(schema);
        rows.append_ranges(&frame, &[(0, frame.len())]);
    }
    Ok(rows)
}

/// The update-mode write that takes a table holding `held` to `now`, both one
/// row per key at weight 1. A key of `now - held` holds its new row, its held
/// row's retraction, or both; the write sends the new row, which retracts the
/// held one as it lands, and a retraction only when it is its key's one row,
/// which deletes the key. Sending both would let the payload order decide which
/// of the two is the key's last row, and so whether the key survives.
fn changes(now: Batch, held: Batch) -> Batch {
    let mut sum = now;
    sum.append_batch(&held.negated());
    let sum = sum.into_consolidated();
    let same_key = |a: usize, b: usize| sum.get_pk_bytes(a) == sum.get_pk_bytes(b);
    let alone = |r: usize| !(r > 0 && same_key(r, r - 1)) && !(r + 1 < sum.len() && same_key(r, r + 1));
    let kept: Vec<(usize, usize)> = (0..sum.len())
        .filter(|&r| sum.get_weight(r) > 0 || alone(r))
        .map(|r| (r, r + 1))
        .collect();
    Batch::from_ranges(&sum, &kept, 0)
}

#[cfg(test)]
#[path = "tests/storage.rs"]
mod tests;
