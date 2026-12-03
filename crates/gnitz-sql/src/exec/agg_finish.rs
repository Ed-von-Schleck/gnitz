//! Client-side finishing for an ad-hoc aggregate / DISTINCT SELECT.

use std::sync::Arc;

use gnitz_core::{Schema, ZSetBatch};
use gnitz_expr::{LogicalProgram, OnEvalError, RowFilter};
use gnitz_wire::GroupAggs;
use gnitz_zset::algebra::{Agg, fold_all, merge_partials};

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
    /// Where an aggregate reads a DISTINCT argument's set, the fold of the
    /// combined partials onto the groups.
    sets: Option<SetFolds>,
    /// The null-word bits of the groups' narrowed sums, each NULL where its
    /// sum has no value of its type.
    sums: u64,
    /// The combined groups' layout, which the set fold writes and HAVING reads.
    groups: Arc<Schema>,
    having: Option<RowFilter>,
    /// Over `groups`.
    finalize: ClientMap,
}

impl FoldFinish {
    /// The finish of the workers' fold `agg`, and of `sets` over it, onto `groups`,
    /// which HAVING and `program` read; `program` writes `out`.
    pub(crate) fn new(
        agg: &GroupAggs,
        sets: Option<SetFolds>,
        having: &[BoundExpr],
        groups: Arc<Schema>,
        program: Option<LogicalProgram>,
        out: Arc<Schema>,
    ) -> Result<FoldFinish, GnitzSqlError> {
        let reply = sets.as_ref().map_or(&groups, |s| &s.reply);
        let aggs = Agg::merging(&agg.aggs, reply.layout()).map_err(GnitzSqlError::Internal)?;
        // The aggregate columns trail the group columns.
        let ops = &sets.as_ref().map_or(agg, |s| &s.fold).aggs;
        let locs = groups.layout().payload_locators();
        let sums = (ops.iter().zip(&locs[locs.len() - ops.len()..]))
            .filter(|(d, _)| d.agg_op == gnitz_wire::AggFunc::NarrowSum)
            .fold(0, |m, (_, loc)| m | loc.null_bit());
        let having = compile_filter_program(having, groups.columns())?
            .map(|p| p.resolve_filter(groups.layout(), OnEvalError::Refuse))
            .transpose()?;
        let finalize = ClientMap::new(program, &groups, out)?;
        Ok(FoldFinish {
            aggs,
            sets,
            sums,
            groups,
            having,
            finalize,
        })
    }

    /// The layout of the partial reply the fold's read is decoded into.
    pub(crate) fn partial_schema(&self) -> &Arc<Schema> {
        self.sets.as_ref().map_or(&self.groups, |s| &s.reply)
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
                let groups = fold_all(&combined.view(), &sets.fold).map_err(GnitzSqlError::Internal)?;
                ZSetBatch::of(&self.groups, groups)
            }
        };
        // A combined sum with no value of its type is refused, as PostgreSQL
        // answers with a NUMERIC no column of it holds.
        if groups.view().null_slots() & self.sums != 0 {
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

    /// The partials as one row per group ([`merge_partials`]); a reply whose groups are
    /// one partial each is kept as received, not copied out of its frame.
    fn combine(&self, partial: ZSetBatch) -> ZSetBatch {
        let merged = merge_partials(&partial.view(), &self.aggs);
        match merged {
            None => partial,
            Some(rows) => ZSetBatch::of(partial.schema(), rows),
        }
    }
}

#[cfg(test)]
#[path = "tests/agg_finish.rs"]
mod tests;

#[cfg(test)]
#[path = "benches/agg_finish.rs"]
mod bench;
