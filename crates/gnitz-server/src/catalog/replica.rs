//! What a follower reads of its own catalog: the rows a bootstrap retracts,
//! the rows of the primary's it still lacks, and the rows of the primary's it
//! never takes.

use gnitz_wire::SeqTabRow;
use gnitz_zset::repr::{Batch, BatchBuilder};

use super::CatalogEngine;
use super::sequences::is_replicated_sequence;
use super::sys_tables::{SysFamily, SysFamilyExt};

/// `batch`'s rows of positive net weight, each at that weight.
fn positive_part(batch: Batch) -> Batch {
    let batch = batch.into_consolidated();
    let keep: Vec<u32> = batch.live_rows().map(|i| i as u32).collect();
    batch.ascending_subset(&keep)
}

impl CatalogEngine {
    /// `batch`, rows of `family`, without the `sequences` rows that are the
    /// server's own: a promoted follower's primary logs its own.
    pub(super) fn strip_local(family: SysFamily, batch: Batch) -> Batch {
        if family != SysFamily::Sequence {
            return batch;
        }
        let keep: Vec<u32> = (0..batch.len() as u32)
            .filter(|&i| SeqTabRow::read(&batch, i as usize).is_ok_and(|r| is_replicated_sequence(r.seq_id)))
            .collect();
        batch.ascending_subset(&keep)
    }

    /// The retraction of every catalog row a fresh database does not hold:
    /// what drops every schema, relation and index a bootstrap replaces. In the
    /// order a drop applies.
    pub(crate) fn reset_rows(&self) -> Vec<(SysFamily, Batch)> {
        let mut out: Vec<(SysFamily, Batch)> = SysFamily::ALL
            .into_iter()
            .map(|family| {
                let mut seed = BatchBuilder::new(family.schema());
                family.write_seed_rows(&mut seed);
                let mut rows = std::rc::Rc::unwrap_or_clone(self.sys_relation(family).full_scan());
                rows.append_batch(&seed.finish().negated());
                (family, positive_part(rows).negated())
            })
            .filter(|(_, rows)| !rows.is_empty())
            .collect();
        out.sort_by_key(|(family, _)| std::cmp::Reverse(family.index()));
        out
    }

    /// The rows of `batch`, rows of `family`, this catalog does not hold.
    pub(crate) fn missing_rows(&self, family: SysFamily, mut rows: Batch) -> Batch {
        rows.append_batch(&std::rc::Rc::unwrap_or_clone(self.sys_relation(family).full_scan()).negated());
        positive_part(rows)
    }
}
