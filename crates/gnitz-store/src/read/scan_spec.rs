//! The worker half of an ad-hoc `ReadSpec` read, over this worker's slice: open
//! the bound, drop the excluded keys, filter, map, then forward rows or fold
//! them. A capacity-bounded view's rows hydrate chunk by chunk as the sink
//! drains them.
use gnitz_wire::{PkKeys, ReadSink, ReadSpec, SinkKind, WireFault};

use std::borrow::Cow;
use std::rc::Rc;

use super::{check_layout, check_stride};
use crate::relation::RelationRegistry;
use gnitz_expr::{LogicalProgram, OnEvalError, RowFilter};
use gnitz_zset::algebra::SinkPlan;
use gnitz_zset::repr::Batch;
use gnitz_zset::schema::SchemaDescriptor;

impl RelationRegistry {
    /// Execute `spec` on this worker's slice, replying in the layout whose
    /// [`SchemaDescriptor::layout_digest`](gnitz_zset::schema::SchemaDescriptor::layout_digest)
    /// is `reply_layout`.
    ///
    /// `hydrate` recomputes a capacity-bounded view's rows at its skeleton keys,
    /// from the view's own maintained state: every row of the view at `keys` — at
    /// the view's `pk_stride`, each held by the view's store as a skeleton row —
    /// consolidated, each key's weights summing to its skeleton row's weight. A
    /// host that maintains no circuit passes `None`. Under
    /// [`OnEvalError::Refuse`], an evaluation error the read meets refuses it as
    /// a [`WireStatus::DataError`](gnitz_wire::WireStatus::DataError).
    pub fn scan_spec(
        &self,
        target_id: u64,
        spec: ReadSpec,
        reply_layout: u64,
        mut hydrate: Option<&mut dyn FnMut(PkKeys) -> Result<Batch, String>>,
        on_error: OnEvalError,
    ) -> Result<Rc<Batch>, WireFault> {
        let entry = self.relation_or_err(target_id)?;
        let table = entry.table_or_err()?;
        let src_schema = entry.schema();
        let whole = spec.is_whole();
        let ReadSpec {
            bound,
            exclude,
            predicate,
            sink: wire_sink,
        } = spec;
        if let Some(keys) = &exclude {
            check_stride("scan_spec: exclusion", target_id, keys.stride(), src_schema.pk_stride())?;
        }
        // A bad sink, predicate or walk is a corrupt request: the client
        // pre-compiled the identical program at plan time.
        let mut sink = SinkPlan::from_wire(&src_schema, &wire_sink, self.config.adhoc_group_cap, on_error)
            .map_err(|e| format!("scan_spec: {e}"))?;
        check_layout(reply_layout, sink.output_schema())?;
        let skeleton = table.has_skeleton_rows();
        // Nothing to hydrate either: the relation whole, off the store's cached
        // snapshot.
        if whole && !skeleton {
            return Ok(entry.full_scan());
        }
        let (mut source, walk) = entry.open_read(bound, payload_read(&src_schema, &predicate, &wire_sink))?;
        let mut filter = RowFilter::for_read(&predicate, walk.as_ref(), &src_schema, on_error)
            .map_err(|e| format!("scan_spec: {e}"))?
            .excluding(exclude);
        // Chunks bound a read's peak memory only where the sink drops, cuts or
        // maps the rows, or where they hydrate; a read that keeps every row as it
        // is drains its source once.
        let chunk_rows = if sink.forwards_every_row() && filter.keeps_all() && !skeleton {
            usize::MAX
        } else {
            self.config.scan_chunk_rows
        };
        let mut hydrate_chunk = |keys| match hydrate.as_deref_mut() {
            Some(h) => h(keys).map_err(|e| format!("hydrate: view {target_id}: {e}")),
            None => Err(format!(
                "relation {target_id} holds skeleton rows but this process maintains no circuit"
            )),
        };
        // The drain leaves out the rows `filter` drops that it can, but for a
        // sink that folds them in place, which the copy would only slow, and for
        // a filter that can refuse: the drain reads rows ahead of their
        // consolidation, and a row whose weights cancel must refuse nothing. A
        // chunk whose every row the drain's `filter` decided reaches the sink
        // unfiltered.
        let mut keep_all = RowFilter::default();
        let prunes = !sink.folds() && !filter.may_refuse();
        for drain_rows in drain_ramp(sink.first_drain(), chunk_rows) {
            let drain_filter = if prunes { &mut filter } else { &mut keep_all };
            let Some((chunk, decided)) = source.drain_hydrated(drain_rows, drain_filter, &mut hydrate_chunk)? else {
                break;
            };
            let push_filter = if decided && prunes { &mut keep_all } else { &mut filter };
            let done = sink.push(Cow::Owned(chunk), push_filter)?;
            if let Some(e) = filter.failure().or(sink.failure()) {
                return Err(e.into());
            }
            if done {
                break;
            }
        }
        Ok(Rc::new(sink.finish()))
    }
}

/// The payload columns of `schema`, as payload bits, that `predicate` or
/// `sink` reads. A sink that takes the rows unmapped reads what it folds, or
/// every column of the rows it forwards; a mapped one reads what its maps do.
fn payload_read(schema: &SchemaDescriptor, predicate: &[u8], sink: &ReadSink) -> u64 {
    let sink_read = match (sink.map.is_some(), &sink.kind) {
        (true, _) => (sink.maps()).fold(0, |m, map| m | LogicalProgram::payload_read(&map.program, schema)),
        (false, SinkKind::Fold { agg, .. }) => schema.payload_bits(agg.cols()),
        (false, SinkKind::Rows { .. }) => return schema.payload_slots(),
    };
    match predicate.is_empty() {
        true => sink_read,
        false => sink_read | LogicalProgram::payload_read(predicate, schema),
    }
}

/// Drain sizes doubling from `first`, each cut at the next multiple of
/// `chunk_rows`, so the drain crosses every boundary a flat `chunk_rows` drain does.
fn drain_ramp(first: usize, chunk_rows: usize) -> impl Iterator<Item = usize> {
    let (mut step, mut drained) = (first, 0usize);
    std::iter::from_fn(move || {
        let rows = step.min(chunk_rows - drained % chunk_rows);
        drained = drained.saturating_add(rows);
        step = step.saturating_mul(2);
        Some(rows)
    })
}

#[cfg(test)]
#[path = "tests/scan_spec.rs"]
mod tests;

#[cfg(test)]
#[path = "benches/scan_spec.rs"]
mod bench;
