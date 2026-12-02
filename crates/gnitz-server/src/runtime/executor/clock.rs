//! The clock: `_system.clock` kept at the current time while a view reads it.
//!
//! Each step commits the clock's one row at the new time, so the ingest retracts
//! the old row: one push, and the ticks it queues, per step. While no view scans
//! the clock and no DDL creating one runs, nothing is written. Within one
//! process the clock never moves back, whatever the wall clock does; a view
//! reaching it is rebuilt at boot, so no view carries a time over from an
//! earlier process.

use std::cell::Cell;
use std::time::{SystemTime, UNIX_EPOCH};

use gnitz_wire::{CLOCK, WireFault};
use gnitz_zset::repr::BatchBuilder;

use super::Shared;
use super::server_table::ServerTable;

/// The wall clock in TIMESTAMP's unit, microseconds since the Unix epoch.
fn wall_micros() -> i64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    i64::try_from(since.as_micros()).unwrap_or(i64::MAX)
}

/// The time the clock was last stepped to, `0` before its first step.
#[derive(Default)]
pub(super) struct Clock {
    last: Cell<i64>,
}

/// Step the clock to the wall clock, unless it is already there. The caller
/// holds the clock's step lock.
pub(super) async fn advance(shared: &Shared) -> Result<(), WireFault> {
    let clock = &shared.server_tables.clock;
    let last = clock.last.get();
    let now = wall_micros().max(last);
    if now == last {
        return Ok(());
    }
    // Under the catalog guard, as every write is, so no DDL lands mid-commit.
    let _catalog = shared.catalog_rwlock.read().await;
    let schema = shared.cat().registry.relation_or_err(CLOCK.id)?.schema();
    let mut b = BatchBuilder::new(&schema);
    b.begin_row_natives(&[0], 1);
    b.put_int(now as u64 as u128);
    b.end_row();
    ServerTable::Clock.commit(shared, b.finish()).await?;
    clock.last.set(now);
    Ok(())
}
