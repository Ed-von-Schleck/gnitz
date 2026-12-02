//! This process's rows of `_system.storage`: what its stores of each relation
//! hold.

use gnitz_wire::STORAGE;
use gnitz_zset::repr::{Batch, BatchBuilder};

use super::CatalogEngine;

impl CatalogEngine {
    /// One `_system.storage` row per relation registered here, each at weight 1:
    /// its rows', indexes' and operator traces' stores summed, and its delta
    /// feed. `_system.storage` itself and every view reaching it are left out:
    /// each step that writes them moves their sizes, so with them in, every step
    /// would write again while a view reads the table.
    pub(crate) fn storage_rows(&self) -> Result<Batch, String> {
        let schema = self.registry.relation_or_err(STORAGE.id)?.schema();
        let worker = u128::from(self.registry.slot().rank);
        let reads_storage = |id: u64| id == STORAGE.id || self.dag.roots_of(id).binary_search(&STORAGE.id).is_ok();
        let measured = self.registry.relations().filter(|r| !reads_storage(r.id()));
        let mut b = BatchBuilder::new(&schema);
        for rel in measured {
            let size = rel.size() + self.dag.trace_size(rel.id());
            b.begin_row_natives(&[worker, u128::from(rel.id())], 1);
            for value in [size.entries, size.ram_bytes, size.shard_bytes, rel.feed_bytes()] {
                b.put_int(u128::from(value));
            }
            b.end_row();
        }
        Ok(b.finish())
    }
}
