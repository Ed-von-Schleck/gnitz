//! Joins in the subqueries a body reads: a WHERE's where its filter is built, a
//! SELECT list's where its projection is built. Bind reads each subquery through
//! its columns ([`SubqueryRef::produces`]); its join produces them.

use super::super::{ColId, ColIdGen, ExistsKind, HirExpr, JoinType, ProjEntry, RelExpr};
use super::subquery::{SubqueryKind, SubqueryRef};
use crate::error::GnitzSqlError;
use crate::ir::BExpr;
use std::rc::Rc;

/// `source` filtered by `preds`, with every subquery in `subs` that `preds` read
/// joined in: the conjuncts reading none are placed into `source`, the
/// subqueries joined over that, and the rest filter the joins.
pub(super) fn join_where(
    ids: &ColIdGen,
    source: Rc<RelExpr>,
    preds: Vec<HirExpr>,
    subs: &[SubqueryRef],
) -> Result<Rc<RelExpr>, GnitzSqlError> {
    let reads_sub = |p: &HirExpr| {
        let mut hit = false;
        p.for_each_ref(&mut |id| hit |= subs.iter().any(|s| s.produces(*id)));
        hit
    };
    let (reading, plain): (Vec<_>, Vec<_>) = preds.into_iter().partition(reads_sub);
    let mut joins = Joins {
        ids,
        pending: subs.iter().collect(),
        cur: RelExpr::filter(ids, source, plain)?,
    };
    let mut kept = Vec::new();
    for pred in reading {
        // A bare WHERE conjunct reading an EXISTS/IN is a Semi/Anti join, and
        // leaves the filter.
        let (mut bare, mut negated) = (&pred, false);
        while let BExpr::Not(inner) = bare {
            (bare, negated) = (inner, !negated);
        }
        if let Some(s) = bare
            .as_col()
            .and_then(|id| joins.find(id))
            .filter(|s| matches!(s.kind, SubqueryKind::Exists { .. }))
        {
            joins.join(
                s,
                JoinType::Exists(if negated { ExistsKind::Anti } else { ExistsKind::Semi }),
            )?;
            continue;
        }
        kept.push(pred);
    }
    // A kept conjunct reading one stays a filter, which placement keys when it can.
    let counts = joins.join_reads(kept.iter())?;
    let kept = kept.into_iter().map(|e| zero_absent_counts(e, &counts)).collect();
    RelExpr::filter(ids, joins.cur, kept)
}

/// `Project(items)` over `source`, with every subquery in `subs` that `items`
/// read joined in below it.
pub(super) fn project(
    ids: &ColIdGen,
    source: Rc<RelExpr>,
    items: Vec<ProjEntry>,
    subs: &[SubqueryRef],
) -> Result<Rc<RelExpr>, GnitzSqlError> {
    let mut joins = Joins {
        ids,
        pending: subs.iter().collect(),
        cur: source,
    };
    let counts = joins.join_reads(items.iter().map(|it| &it.expr))?;
    let items = items
        .into_iter()
        .map(|it| ProjEntry {
            expr: zero_absent_counts(it.expr, &counts),
            out: it.out,
        })
        .collect();
    Ok(RelExpr::project(joins.cur, items))
}

/// The relation the subqueries are joined onto, and those not joined yet.
struct Joins<'s> {
    ids: &'s ColIdGen,
    pending: Vec<&'s SubqueryRef>,
    cur: Rc<RelExpr>,
}

impl<'s> Joins<'s> {
    fn find(&self, id: ColId) -> Option<&'s SubqueryRef> {
        self.pending.iter().copied().find(|s| s.produces(id))
    }

    /// Join `s` in as `kind` on its correlation. An IN over a nullable operand is
    /// three-valued; only a top-level conjunct — a semi-join, where WHERE reads NULL
    /// as false — computes it exactly.
    fn join(&mut self, s: &SubqueryRef, kind: JoinType) -> Result<(), GnitzSqlError> {
        let refusal = match (s.kind, kind) {
            (SubqueryKind::Exists { nullable: true }, JoinType::Exists(ExistsKind::Anti)) => Some(
                "NOT IN (SELECT …) requires the outer operand and the subquery column to be \
                 NOT NULL (SQL's NULL semantics diverge from the anti-join otherwise); \
                 use NOT EXISTS with an explicit equality instead",
            ),
            (SubqueryKind::Exists { nullable: true }, JoinType::Exists(ExistsKind::Mark(_))) => Some(
                "IN (SELECT …) in a mark position (under OR/NOT, in CASE, or projected) requires \
                 the outer operand and the subquery column to be NOT NULL — SQL's 3VL diverges \
                 from the two-valued mark; use a top-level AND `x IN (SELECT …)` conjunct, or \
                 NOT EXISTS with an explicit equality",
            ),
            _ => None,
        };
        if let Some(refusal) = refusal {
            return Err(GnitzSqlError::rejected(refusal));
        }
        self.cur = RelExpr::join(
            self.ids,
            Rc::clone(&self.cur),
            Rc::clone(&s.rel),
            kind,
            s.correlation.clone(),
        )?;
        self.pending.retain(|p| p.id != s.id);
        Ok(())
    }

    /// Join in every pending subquery `exprs` read, in the order they read them:
    /// EXISTS/IN as a Mark join, a scalar as INNER when uncorrelated — its reduce
    /// always publishes one row — else LEFT. Returns the COUNTs joined as LEFT.
    fn join_reads<'e>(&mut self, exprs: impl Iterator<Item = &'e HirExpr>) -> Result<Vec<ColId>, GnitzSqlError> {
        let mut read: Vec<&'s SubqueryRef> = Vec::new();
        for e in exprs {
            e.for_each_ref(&mut |id| {
                if let Some(s) = self.find(*id).filter(|s| !read.iter().any(|r| r.id == s.id)) {
                    read.push(s);
                }
            });
        }
        let mut counts = Vec::new();
        for s in read {
            let kind = match s.kind {
                SubqueryKind::Exists { .. } => JoinType::Exists(ExistsKind::Mark(s.id)),
                SubqueryKind::Scalar { .. } if s.correlation.is_empty() => JoinType::Inner,
                SubqueryKind::Scalar { count, .. } => {
                    if count {
                        counts.push(s.id);
                    }
                    JoinType::Left
                }
            };
            self.join(s, kind)?;
        }
        Ok(counts)
    }
}

/// `e` reading each of `counts` — a COUNT joined as LEFT, which null-fills an
/// outer row its reduce has no group for — as 0 where it is NULL.
fn zero_absent_counts(e: HirExpr, counts: &[ColId]) -> HirExpr {
    if counts.is_empty() {
        return e;
    }
    e.rebuild(&mut |id| {
        let col = BExpr::ColRef(*id);
        match counts.contains(id) {
            true => BExpr::coalesce(col, BExpr::LitInt(0)),
            false => col,
        }
    })
}
