//! The ad-hoc SELECT finish: ORDER BY / OFFSET / LIMIT applied as one client-side
//! pass over the result the client holds.

use gnitz_core::{Schema, ZSetBatch};
use gnitz_wire::{OrderKey, WeightSlots};
use gnitz_zset::algebra::{OrderCol, RowRanking, order_cols};
use gnitz_zset::repr::{MemBatch, Pick, materialize_carrying};

use crate::error::GnitzSqlError;

/// ORDER BY / OFFSET / LIMIT over a finished result, resolved against its schema at plan
/// time.
#[derive(Clone)]
pub(crate) struct ResultCut {
    /// The written keys, hidden appended ones included; under a cut, extended to a total
    /// order. Empty when unordered.
    keys: Vec<OrderCol>,
    /// The OFFSET / LIMIT window, cut exactly here after any worker's superset cut.
    slice: WeightSlots,
}

impl ResultCut {
    /// `order`, wire keys over `schema`, then `slice`.
    pub(crate) fn new(schema: &Schema, order: &[OrderKey], slice: WeightSlots) -> Result<Self, GnitzSqlError> {
        // A cut breaks ties by identity, so which tied rows it keeps is a function of the
        // rows alone. Uncut ties stay in input order.
        let keys = match order.is_empty() {
            true => Vec::new(),
            false => order_cols(order, schema.layout(), slice != WeightSlots::ALL).map_err(GnitzSqlError::Internal)?,
        };
        Ok(ResultCut { keys, slice })
    }

    pub(crate) fn is_ordered(&self) -> bool {
        !self.keys.is_empty()
    }

    /// Whether the slice skips or bounds anything.
    pub(crate) fn cuts(&self) -> bool {
        self.slice != WeightSlots::ALL
    }

    /// Whether [`Self::apply`] returns its input as it is.
    pub(crate) fn is_identity(&self) -> bool {
        !self.is_ordered() && !self.cuts()
    }

    /// Whether the result is empty whatever the input: `LIMIT 0`.
    pub(crate) fn keeps_nothing(&self) -> bool {
        self.slice.keep == 0
    }

    /// `batch` sorted and cut to the slice, counting logical rows by weight.
    pub(crate) fn apply(&self, batch: ZSetBatch) -> ZSetBatch {
        if self.is_identity() {
            return batch;
        }
        let view = batch.view();
        // A negative weight is reachable: a view a stream's unmatched retraction
        // left undefined holds one.
        debug_assert!(view.weights().all(|w| w != 0), "client cut: a reply row at weight 0");
        let rows = self.ranked(&view);
        if !self.cuts() {
            return batch.gather(&rows);
        }
        let mut slots = self.slice;
        // Each kept row at the logical rows it takes; every kept row takes at least one of
        // the `keep` slots.
        let mut picks: Vec<Pick> = Vec::with_capacity(rows.len().min(as_usize(slots.keep)));
        for &r in &rows {
            let take = slots.take(view.get_weight(r as usize));
            if take > 0 {
                picks.push((0, r, take));
            }
            if slots.keep == 0 {
                break;
            }
        }
        ZSetBatch::of(batch.schema(), materialize_carrying(&[view], view.schema(), &picks))
    }

    /// The rows of `batch` through the slice's end, ranked: a superset of the rows
    /// [`Self::apply`] keeps and of those its OFFSET skips, so `apply` of them is
    /// `apply` of `batch`. `batch` itself where the slice has no end.
    pub(crate) fn through_end(&self, batch: ZSetBatch) -> ZSetBatch {
        if self.slice.end().is_none() {
            return batch;
        }
        let rows = self.ranked(&batch.view());
        batch.gather(&rows)
    }

    /// The rows of `view` through the slice's end, in order: the first entries up to its
    /// end, which cover it, each holding at least one logical row.
    fn ranked(&self, view: &MemBatch) -> Vec<u32> {
        let end = self.slice.end().map_or(usize::MAX, as_usize);
        if self.keys.is_empty() {
            return (0..view.len().min(end) as u32).collect();
        }
        let mut ranking = RowRanking::new(&self.keys, view);
        ranking.keep_smallest(end);
        ranking.sorted()
    }
}

/// A count of logical rows as a count of entries, saturated.
fn as_usize(n: u64) -> usize {
    usize::try_from(n).unwrap_or(usize::MAX)
}

#[cfg(test)]
#[path = "tests/order.rs"]
mod tests;

#[cfg(test)]
#[path = "benches/order.rs"]
mod bench;
