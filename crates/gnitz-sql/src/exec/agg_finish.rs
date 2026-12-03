//! Client-side finishing for an ad-hoc aggregate / DISTINCT SELECT.

use std::rc::Rc;
use std::sync::Arc;

use gnitz_core::{Schema, ZSetBatch};
use gnitz_expr::{OnEvalError, RowFilter};
use gnitz_wire::GroupAggs;
use gnitz_zset::algebra::{Agg, AggValues, check_narrow_sums, fold_all, pk_firsts};
use gnitz_zset::repr::{Batch, range_rows};

use crate::error::GnitzSqlError;
use crate::exec::client_map::ClientMap;
use crate::expr_lower::compile_filter_program;
use crate::hir::SetFolds;
use crate::ir::BoundExpr;

/// An ad-hoc fold's reply to its result: combine the partials, then the HAVING filter and
/// finalize map a grouped view runs over its reduce output.
#[derive(Clone)]
pub(crate) struct FoldFinish {
    /// The aggregates over the partial reply layout, each merging its own partials.
    aggs: Box<[Agg]>,
    /// The partial reply layout.
    reply: Arc<Schema>,
    /// Where an aggregate reads a DISTINCT argument's set, the fold of the
    /// combined partials onto the groups.
    sets: Option<SetFolds>,
    /// The null-word bits of the groups' narrowed sums, each NULL where its
    /// sum has no value of its type.
    sums: u64,
    having: Option<RowFilter>,
    /// Over the groups' layout, which HAVING reads.
    finalize: ClientMap,
}

impl FoldFinish {
    /// The finish of the workers' fold `agg`, and of `sets` over it.
    pub(crate) fn new(
        agg: &GroupAggs,
        sets: Option<SetFolds>,
        having: &[BoundExpr],
        finalize: ClientMap,
    ) -> Result<FoldFinish, GnitzSqlError> {
        let groups = finalize.src();
        let reply = sets.as_ref().map_or(groups, |s| &s.reply).clone();
        // The aggregate columns trail the group columns.
        let tail = |schema: &Schema, n: usize| {
            let locs = schema.layout().payload_locators();
            locs[locs.len() - n..].to_vec()
        };
        let ops = &sets.as_ref().map_or(agg, |s| &s.fold).aggs;
        let sums = (ops.iter().zip(tail(groups, ops.len())))
            .filter(|(d, _)| d.agg_op == gnitz_wire::AggFunc::NarrowSum)
            .fold(0, |m, (_, loc)| m | loc.null_bit());
        let aggs: Box<[Agg]> = (agg.aggs.iter())
            .zip(tail(&reply, agg.aggs.len()))
            .map(|(d, loc)| Agg::merging(d.agg_op, loc))
            .collect();
        check_narrow_sums(&aggs).map_err(GnitzSqlError::Internal)?;
        let having = compile_filter_program(having, groups.columns())?
            .map(|p| p.resolve_filter(groups.layout(), OnEvalError::Refuse))
            .transpose()?;
        Ok(FoldFinish {
            aggs,
            reply,
            sets,
            sums,
            having,
            finalize,
        })
    }

    /// The layout of the partial reply the fold's read is decoded into.
    pub(crate) fn partial_schema(&self) -> &Arc<Schema> {
        &self.reply
    }

    /// Where an aggregate reads a DISTINCT argument's set, how many group
    /// columns the workers' fold groups by ahead of the arguments.
    pub(crate) fn set_keys(&self) -> Option<usize> {
        self.sets.as_ref().map(|s| s.fold.group_cols.len())
    }

    pub(crate) fn has_having(&self) -> bool {
        self.having.is_some()
    }

    /// The concatenated worker partials (in `partial_schema`) to the result: combined, then
    /// HAVING, then finalize; refused where an evaluation error reaches either.
    pub(crate) fn finish(&mut self, partial: ZSetBatch) -> Result<ZSetBatch, GnitzSqlError> {
        let combined = self.combine(partial);
        let mut groups = match &self.sets {
            None => combined,
            Some(sets) => {
                let schema = self.finalize.src();
                let groups = fold_all(&combined.into_batch(), &sets.fold).map_err(GnitzSqlError::Internal)?;
                ZSetBatch::of(schema, groups)
            }
        };
        // A combined sum with no value of its type is refused, as PostgreSQL
        // answers with a NUMERIC no column of it holds.
        if groups.view().null_words().any(|w| w & self.sums != 0) {
            return Err(gnitz_expr::EvalError::Overflow.into());
        }
        if let Some(ev) = &mut self.having {
            let ranges = ev.ranges(&groups.view());
            groups.retain_ranges(ranges);
            if let Some(e) = ev.failure() {
                return Err(e.into());
            }
        }
        self.finalize.apply(groups)
    }

    /// The partials as one row per group: a group's first row, its values merged with every
    /// later row of the group in reply order. An integer wraps mod 2^64 as the engine
    /// accumulator does; a float adds in reply order, so its low bits follow the worker count.
    fn combine(&self, partial: ZSetBatch) -> ZSetBatch {
        let v = partial.view();
        debug_assert!(v.weights().all(|w| w == 1), "a fold partial is one reduce row");
        let firsts = pk_firsts(&v);
        if !firsts.repeats() {
            // Every group is one partial already; a write would copy a received reply out
            // of its frame for nothing.
            return partial;
        }
        let n = range_rows(&firsts.keep);
        let mut vals = AggValues::new(&Rc::from(&*self.aggs), n);
        vals.fold_stored_rows(&v, &firsts.groups);
        let mut out = Batch::with_capacity(v.schema(), n);
        out.append_ranges(&v, &firsts.keep);
        out.rewrite(|w| vals.emit_at(w, (0..n).map(|g| (g, g))));
        ZSetBatch::of(partial.schema(), out)
    }
}

#[cfg(test)]
#[path = "tests/agg_finish.rs"]
mod tests;

#[cfg(test)]
#[path = "benches/agg_finish.rs"]
mod bench;
