//! The tables only the server writes ([`gnitz_wire::SERVER_TABLES`]), each
//! brought up to date by a step of its own.
//!
//! A step commits in update mode with no fdatasync, since no restart replays
//! it. Its task steps a table every interval while a view scans it; a DDL
//! creating a view that scans it steps it first, and so does the boot while a
//! view scans it, so no view is computed against what the table held before
//! its creation or its process. A view reaching one is rebuilt at boot.

use std::time::Duration;

use gnitz_foundation::gnitz_warn;
use gnitz_wire::{WireConflictMode, WireFault, WireSysFamily};
use gnitz_zset::repr::Batch;

use super::Shared;
use super::family::{FamilyRows, TxnFamily};
use super::write::commit_write;
use super::{clock, storage};
use crate::runtime::sync::AsyncRwLock;

#[derive(Clone, Copy)]
pub(super) enum ServerTable {
    /// `_system.clock`, stepped to the wall clock.
    Clock,
    /// `_system.storage`, stepped to what the workers' stores hold.
    Storage,
}

/// The tag of a step lock: one step of a table at a time, so two steps never
/// commit out of order.
enum StepLock {}

/// Each table's step lock, and the clock's own state.
#[derive(Default)]
pub(super) struct ServerTables {
    locks: [AsyncRwLock<StepLock>; ServerTable::ALL.len()],
    pub(super) clock: clock::Clock,
}

impl ServerTable {
    /// In [`gnitz_wire::SERVER_TABLES`]' order.
    pub(super) const ALL: [Self; 2] = [Self::Clock, Self::Storage];

    pub(super) fn def(self) -> &'static WireSysFamily {
        gnitz_wire::SERVER_TABLES[self as usize].def
    }

    /// The tables a circuit scanning `sources` reads.
    pub(super) fn scanned(sources: impl IntoIterator<Item = u64>) -> Vec<Self> {
        let sources: Vec<u64> = sources.into_iter().collect();
        Self::ALL
            .into_iter()
            .filter(|t| sources.contains(&t.def().id))
            .collect()
    }

    /// How often the task steps the table while a view scans it.
    pub(super) fn interval(self) -> Duration {
        let ms = match self {
            Self::Clock => gnitz_foundation::env::env_num("GNITZ_CLOCK_RESOLUTION_MS", 1000),
            Self::Storage => gnitz_foundation::env::env_num("GNITZ_STORAGE_INTERVAL_MS", 1000),
        };
        Duration::from_millis(ms.max(1))
    }

    /// Bring the table up to date. Takes its step lock, then the catalog read
    /// guard: a caller holds neither.
    pub(super) async fn step(self, shared: &Shared) -> Result<(), WireFault> {
        let _held = shared.server_tables.locks[self as usize].write().await;
        match self {
            Self::Clock => clock::advance(shared).await,
            Self::Storage => storage::step(shared).await,
        }
    }

    /// Step the table if a view scans it, logging a failure; `when` names the
    /// step in the log.
    pub(super) async fn step_if_scanned(self, shared: &Shared, when: &str) {
        if shared.cat().dag.is_scanned(self.def().id)
            && let Err(e) = self.step(shared).await
        {
            gnitz_warn!("{}: the {when} failed: {}", self.def().name, e.text);
        }
    }

    /// Step the table every `interval` while a view scans it.
    pub(super) async fn step_loop(self, shared: &'static Shared, interval: Duration) {
        let reactor = shared.dispatcher.reactor();
        loop {
            reactor.sleep(interval).await;
            self.step_if_scanned(shared, "step").await;
        }
    }

    /// Commit `rows` to the table in update mode. The caller holds the step
    /// lock and the catalog read guard, as every write does.
    pub(super) async fn commit(self, shared: &Shared, rows: Batch) -> Result<(), WireFault> {
        let family = TxnFamily::new(self.def().id, WireConflictMode::Update, FamilyRows::Built(rows));
        commit_write(shared, vec![family], false).await.map(drop)
    }
}

// Each variant names its own entry of the wire's list.
const _: () = {
    let tables = &gnitz_wire::SERVER_TABLES;
    assert!(tables.len() == ServerTable::ALL.len());
    assert!(tables[ServerTable::Clock as usize].def.id == gnitz_wire::CLOCK.id);
    assert!(tables[ServerTable::Storage as usize].def.id == gnitz_wire::STORAGE.id);
};
