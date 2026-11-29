//! Subquery binding: EXISTS / IN, a scalar aggregate, and ANY / ALL, each bound to
//! the column its decorrelated join produces.

use super::super::{ColId, HirAgg, HirCol, HirExpr, ProjEntry, RelExpr, Side, cross_comparison, hircol_of, side};
use super::{BindCx, JoinScope, ScopeLeaf, SubPolicy, resolve_table_ref};
use crate::agg::AggFunc;
use crate::ast_util::{
    AggCall, CallSurface, body_is_grouped, classify_agg_call, col_ref_parts, is_agg_call, peel_nested,
    single_plain_relation,
};
use crate::bind::{bind_conjuncts, bind_structural, map_binop, maybe_negate};
use crate::error::GnitzSqlError;
use crate::ir::{BExpr, BinOp};
use crate::names::extract_table_ref;
use crate::validate::{
    QueryEnvelope, SelectSite, as_plain_select, reject_unhonored_query_clauses, reject_unhonored_select_clauses,
};
use gnitz_wire::{ColType, ColumnDef, ReduceKind};
use sqlparser::ast::{BinaryOperator, Expr, InTarget, Query, Select, SelectItem};
use std::cell::RefCell;
use std::rc::Rc;

/// A subquery bound where its expression was written: the column it is read
/// through, and what joins that column in when the body's filter or projection
/// is built.
#[derive(Clone)]
pub(super) struct SubqueryRef {
    /// The column this subquery is read through: its Mark join's BOOLEAN column,
    /// or its finalized aggregate.
    pub(super) id: ColId,
    /// The further finalized aggregates its reduce computes beside `id`'s, typed
    /// as `id` is: an equality quantifier's MAX, beside its MIN.
    pub(super) also: Vec<ColId>,
    pub(super) kind: SubqueryKind,
    /// EXISTS/IN: the inner relation (a `Get`, or a read of a CTE) under an
    /// optional `Filter` of its local WHERE. Scalar: `Project(Reduce)` passing
    /// the group columns through and computing the finalized aggregates as `id`
    /// and `also`.
    pub(super) rel: Rc<RelExpr>,
    /// The mixed-scope conjuncts that become the join's ON, an IN's
    /// `outer = inner` equality among them.
    pub(super) correlation: Vec<HirExpr>,
}

impl SubqueryRef {
    /// Whether `col` is one of the columns this subquery is read through.
    pub(super) fn produces(&self, col: ColId) -> bool {
        self.id == col || self.also.contains(&col)
    }
}

/// How a subquery joins in: `Exists` (EXISTS / IN) as a Semi/Anti/Mark join,
/// `Scalar` (an aggregate, or a quantifier's MIN and/or MAX) as its reduce.
#[derive(Clone, Copy)]
pub(super) enum SubqueryKind {
    /// `nullable`: an IN whose operands can be NULL, so its truth can be.
    Exists { nullable: bool },
    /// `count`: a COUNT, which a group of no rows renders as 0, never NULL.
    Scalar { ty: ColType, count: bool },
}

/// Everything a subquery bind resolves against: the body bind's own context,
/// the outer scope it correlates to, and the record of subqueries
/// bound so far.
#[derive(Clone, Copy)]
struct SubCtx<'a> {
    cx: &'a BindCx<'a>,
    outer: &'a JoinScope,
    subs: &'a RefCell<Vec<SubqueryRef>>,
}

impl SubCtx<'_> {
    /// Record `s`, and read it through its column.
    fn record(&self, s: SubqueryRef) -> HirExpr {
        let id = s.id;
        self.subs.borrow_mut().push(s);
        BExpr::ColRef(id)
    }
}

/// The resolved inner relation of a subquery: a `Get` or a read of a CTE, under an
/// optional `Filter` of its local WHERE, plus the mixed-scope correlation conjuncts
/// (over the outer ∪ inner `ColId` space) that become the decorrelated join's ON.
struct InnerResolved<'e> {
    rel: Rc<RelExpr>,
    /// The inner relation under its effective alias — what a qualified reference
    /// to an inner column must name.
    inner: JoinScope,
    inner_select: &'e Select,
    correlation: Vec<HirExpr>,
}

impl InnerResolved<'_> {
    /// Split `cond` at its top-level `AND`s: a conjunct over the inner relation
    /// alone filters `rel`, one over both joins the correlation, and one over the
    /// outer relation alone is refused (hoisting would be wrong for NOT EXISTS).
    fn absorb(&mut self, cx: SubCtx<'_>, cond: &Expr) -> Result<(), GnitzSqlError> {
        let mut scope = cx.outer.clone();
        scope.push(&self.inner.relations[0].0, self.inner.combined.clone())?;
        let leaf = ScopeLeaf {
            scope: &scope,
            now: None,
            sub: SubPolicy::Reject(|_| {
                GnitzSqlError::rejected(
                    "nested subqueries inside an EXISTS/IN subquery are not supported; compose via views",
                )
            }),
        };
        let mut local = Vec::new();
        for bound in bind_conjuncts(cond, &leaf).map_err(|e| e.in_clause("subquery"))? {
            match side(&bound, &self.inner.combined, &cx.outer.combined) {
                Side::One(0) | Side::Neither => local.push(bound),
                Side::One(_) => {
                    return Err(GnitzSqlError::rejected(
                        "a subquery WHERE conjunct references only the outer relation; \
                         hoist it into the view's own WHERE clause",
                    ));
                }
                Side::Both => self.correlation.push(bound),
            }
        }
        self.rel = RelExpr::filter(cx.cx.ids, Rc::clone(&self.rel), local)?;
        Ok(())
    }

    /// The one plain column the subquery selects; every rejection is `err`.
    fn single_col(&self, err: &str) -> Result<ColId, GnitzSqlError> {
        bind_plain_col(single_projection_expr(self.inner_select, err)?, &self.inner, err)
    }
}

/// Resolve a subquery's inner relation and split its WHERE into inner-local vs
/// correlation conjuncts. The inner FROM must be one plain relation (no JOINs, no
/// derived table, no GROUP BY / HAVING / DISTINCT); a conjunct referencing only
/// the outer relation is rejected (hoisting would be wrong for NOT EXISTS).
fn resolve_inner<'e>(cx: SubCtx<'_>, subquery: &'e Query) -> Result<InnerResolved<'e>, GnitzSqlError> {
    let ctx = "subquery";
    let inner_select = as_plain_select(reject_unhonored_query_clauses(subquery, QueryEnvelope::Bare, ctx)?, ctx)?;
    reject_unhonored_select_clauses(inner_select, SelectSite::Subquery, ctx)?;
    let Some(factor) = single_plain_relation(&inner_select.from) else {
        return Err(GnitzSqlError::rejected(
            "EXISTS/IN subquery: only a single FROM table without JOINs is supported; compose via views",
        ));
    };
    let tref = extract_table_ref(factor, cx.cx.cat.schema_name(), "subquery")?;
    let (inner_get, inner_cols) = resolve_table_ref(cx.cx, &tref)?;

    let mut ir = InnerResolved {
        rel: inner_get,
        inner: JoinScope::single(tref.alias, inner_cols),
        inner_select,
        correlation: Vec::new(),
    };
    if let Some(where_expr) = &inner_select.selection {
        ir.absorb(cx, where_expr)?;
    }
    Ok(ir)
}

/// The single projection expression of a subquery's SELECT, else `err`.
fn single_projection_expr<'e>(select: &'e Select, err: &str) -> Result<&'e Expr, GnitzSqlError> {
    match select.projection.as_slice() {
        [SelectItem::UnnamedExpr(e)] | [SelectItem::ExprWithAlias { expr: e, .. }] => Ok(e),
        _ => Err(GnitzSqlError::rejected(err)),
    }
}

/// Bind one subquery node in `cx`, correlated to the `outer` scope,
/// to the column it is read through, recording it in `subs`. ANY/ALL is normalized
/// here (`= ANY → IN`, `<> ALL → NOT IN`, every other comparison → a test against
/// the subquery's MIN and/or MAX).
pub(super) fn bind_one_subquery(
    cx: &BindCx<'_>,
    outer: &JoinScope,
    subs: &RefCell<Vec<SubqueryRef>>,
    e: &Expr,
) -> Result<HirExpr, GnitzSqlError> {
    let cx = SubCtx { cx, outer, subs };
    match e {
        Expr::Exists { subquery, negated } => bind_exists_sub(cx, subquery, None, *negated),
        Expr::In {
            expr,
            target: InTarget::Subquery(subquery),
            negated,
            global: false,
        } => bind_exists_sub(cx, subquery, Some(expr), *negated),
        Expr::Subquery(q) => bind_scalar_sub(cx, q),
        Expr::AnyOp { left, compare_op, right, .. } => bind_quantifier_sub(cx, left, compare_op, right, true),
        Expr::AllOp { left, compare_op, right } => bind_quantifier_sub(cx, left, compare_op, right, false),
        other => Err(GnitzSqlError::Internal(format!(
            "bind_one_subquery on a non-subquery node: {other:?}"
        ))),
    }
}

/// Bind an EXISTS / IN subquery as an `Exists`-kind `SubqueryRef`. For IN, the
/// `(outer, inner)` equality joins the correlation; an EXISTS must be correlated.
fn bind_exists_sub(
    cx: SubCtx<'_>,
    subquery: &Query,
    in_operand: Option<&Expr>,
    negated: bool,
) -> Result<HirExpr, GnitzSqlError> {
    let mut ir = resolve_inner(cx, subquery)?;
    let mut nullable = false;
    if in_operand.is_none() && body_is_grouped(ir.inner_select) {
        // An ungrouped aggregate yields one row over any input, so the subquery
        // always has a row; a semi-join would test for a match.
        return Err(GnitzSqlError::rejected(
            "EXISTS (SELECT <aggregate> …) is always true: an aggregate subquery returns one row",
        ));
    }
    if let Some(operand) = in_operand {
        // IN shape: reject a tuple / non-plain-column LHS before extracting the pair.
        if matches!(operand, Expr::Tuple(_)) {
            return Err(GnitzSqlError::rejected(
                "IN (SELECT …): tuple operands are not supported",
            ));
        }
        let outer = bind_plain_col(
            operand,
            cx.outer,
            "IN (SELECT …): the outer operand must be a plain column",
        )?;
        let inner = ir.single_col("IN (SELECT …): the subquery must select exactly one plain column")?;
        nullable = hircol_of(&cx.outer.combined, outer).def.is_nullable
            || hircol_of(&ir.inner.combined, inner).def.is_nullable;
        ir.correlation
            .push(BExpr::bin(BExpr::ColRef(outer), BinOp::Eq, BExpr::ColRef(inner)));
    }
    let subref = SubqueryRef {
        id: cx.cx.ids.next(),
        also: Vec::new(),
        kind: SubqueryKind::Exists { nullable },
        rel: ir.rel,
        correlation: ir.correlation,
    };
    Ok(maybe_negate(cx.record(subref), negated))
}

/// Bind a scalar aggregate subquery as a `Scalar`-kind `SubqueryRef` whose `rel`
/// reduces grouped (correlated) or globally (uncorrelated).
fn bind_scalar_sub(cx: SubCtx<'_>, q: &Query) -> Result<HirExpr, GnitzSqlError> {
    let mut ir = resolve_inner(cx, q)?;
    let err = "a scalar subquery must be a single aggregate over its correlation group";
    let f = match peel_nested(single_projection_expr(ir.inner_select, err)?) {
        Expr::Function(f) if is_agg_call(f) => f,
        _ => return Err(GnitzSqlError::rejected(err)),
    };
    let AggCall { func, arg, filter } = classify_agg_call(f, CallSurface::Aggregate)?;
    // The subquery's one aggregate, so its FILTER is one more WHERE conjunct.
    if let Some(cond) = filter {
        ir.absorb(cx, cond)?;
    }
    let arg = (arg.reject_distinct("a scalar subquery aggregate")?)
        .map(|a| {
            bind_plain_col(
                a,
                &ir.inner,
                "a scalar subquery aggregate must be over a plain column or `*`",
            )
        })
        .transpose()?;
    Ok(cx.record(scalar_leaf(cx, ir, func, &[], arg)?))
}

/// Bind an ANY/ALL quantified comparison. `= ANY`/`<> ALL` route to IN/NOT IN;
/// a range comparison becomes `x OP (SELECT MIN/MAX)`, and `= ALL`/`<> ANY` a
/// comparison against both — each under the null test that settles an empty set.
fn bind_quantifier_sub(
    cx: SubCtx<'_>,
    left: &Expr,
    compare_op: &BinaryOperator,
    right: &Expr,
    is_any: bool,
) -> Result<HirExpr, GnitzSqlError> {
    let Expr::Subquery(q) = right else {
        return Err(GnitzSqlError::rejected(
            "an ANY/ALL operator's right operand must be a subquery",
        ));
    };
    let op = map_binop(compare_op)
        .ok()
        .filter(|op| op.as_cmp().is_some())
        .ok_or_else(|| GnitzSqlError::rejected("a quantified comparison takes =, <>, <, <=, > or >="))?;
    match (is_any, op) {
        (true, BinOp::Eq) => return bind_exists_sub(cx, q, Some(left), false),
        (false, BinOp::Ne) => return bind_exists_sub(cx, q, Some(left), true),
        _ => {}
    }
    // x OP ALL S holds when x OP e holds for every extremum e of S, x OP ANY S when
    // for some. An ordering OP is settled by one extremum — x < ANY ⟺ < MAX;
    // x > ANY ⟺ > MIN; x < ALL ⟺ < MIN; x > ALL ⟺ > MAX — and `=`/`<>` by both.
    let (func, also): (AggFunc, &[AggFunc]) = match op.as_range_rel() {
        Some(r) if is_any != r.bounds_below() => (AggFunc::Max, &[]),
        Some(_) => (AggFunc::Min, &[]),
        None => (AggFunc::Min, &[AggFunc::Max]),
    };
    let ir = resolve_inner(cx, q)?;
    let inner_col = ir.single_col("a quantified subquery must select a single non-nullable column")?;
    if hircol_of(&ir.inner.combined, inner_col).def.is_nullable {
        return Err(GnitzSqlError::rejected(
            "an ANY/ALL subquery's column must be NOT NULL: a NULL in the set makes the \
             comparison three-valued, which its MIN/MAX cannot show; declare the column NOT NULL",
        ));
    }
    let sub = scalar_leaf(cx, ir, func, also, Some(inner_col))?;
    let also = sub.also.clone();
    let m = cx.record(sub);
    let x = bind_structural(left, &ScopeLeaf::plain(cx.outer))?;
    let (each, empty) = if is_any {
        (BinOp::Or, BinOp::And)
    } else {
        (BinOp::And, BinOp::Or)
    };
    let cmp = also.into_iter().fold(BExpr::bin(x.clone(), op, m.clone()), |acc, e| {
        BExpr::bin(acc, each, BExpr::bin(x.clone(), op, BExpr::ColRef(e)))
    });
    // ANY over ∅ = FALSE, ALL over ∅ = TRUE: an extremum is NULL over no rows,
    // so the null test makes the edge a definite constant, exact under negation.
    let m_test = BExpr::NullTest { inner: Box::new(m), want_null: !is_any };
    Ok(BExpr::bin(m_test, empty, cmp))
}

/// Resolve `e` against `scope` as a bare column reference, returning its `ColId`.
/// Every rejection is `err`: the caller states what shape it needed, which is
/// more use here than "column 'x' not found".
fn bind_plain_col(e: &Expr, scope: &JoinScope, err: &str) -> Result<ColId, GnitzSqlError> {
    col_ref_parts(e)
        .and_then(|(qual, name)| scope.resolve(qual, name).ok())
        .ok_or_else(|| GnitzSqlError::rejected(err))
}

/// A scalar subquery: `func`, and each of `also`, over `arg`, reduced per
/// correlation group in one reduce and finalized as its column. `also` is typed
/// as `func` is, and so holds no COUNT. The groups are the inner-side column of
/// each equality correlation conjunct; any other correlation is rejected
/// (aggregation needs an equality GROUP BY key).
fn scalar_leaf(
    cx: SubCtx<'_>,
    ir: InnerResolved<'_>,
    func: AggFunc,
    also: &[AggFunc],
    arg: Option<ColId>,
) -> Result<SubqueryRef, GnitzSqlError> {
    let (ids, inner_cols) = (cx.cx.ids, &ir.inner.combined);
    let mut group_cols = Vec::with_capacity(ir.correlation.len());
    for conj in &ir.correlation {
        match cross_comparison(conj, &cx.outer.combined, inner_cols) {
            Some((_, inner, BinOp::Eq)) => group_cols.push(inner.id),
            Some((_, _, op)) if op.as_range_rel().is_some() => {
                return Err(GnitzSqlError::rejected(
                    "a scalar/quantifier subquery cannot use a range correlation (only equality \
                     `inner_col = outer_col` conjuncts are supported)",
                ));
            }
            _ => {
                return Err(GnitzSqlError::rejected(
                    "a scalar/quantifier subquery's correlation contains a conjunct that is not an \
                     `inner_col = outer_col` equality; filter inside the subquery or a wrapping view",
                ));
            }
        }
    }
    let mut aggs: Vec<HirAgg> = Vec::with_capacity(1 + also.len());
    let mut items = ProjEntry::passthroughs(group_cols.iter().map(|&id| hircol_of(inner_cols, id).clone()));
    let mut value = |func| -> Result<(ColId, ColType), GnitzSqlError> {
        let fin = HirAgg::push_value(ids, inner_cols, group_cols.is_empty(), &mut aggs, func, arg)?;
        // Typed as a grouped body's item is: its finalize over the reduce's columns.
        let raw: Vec<HirCol> = aggs.iter().flat_map(HirAgg::cols).map(|c| c.col.clone()).collect();
        let (ty, nullable) = fin.declared(&raw[..]);
        let out = HirCol::new(ids.next(), ColumnDef::new("_agg", ty, nullable).hidden());
        let id = out.id;
        items.push(ProjEntry { expr: fin, out });
        Ok((id, ty))
    };
    let (id, ty) = value(func)?;
    let also = also
        .iter()
        .map(|&f| {
            let (id, also_ty) = value(f)?;
            debug_assert!(also_ty == ty && f != AggFunc::Count);
            Ok(id)
        })
        .collect::<Result<_, GnitzSqlError>>()?;
    Ok(SubqueryRef {
        id,
        also,
        kind: SubqueryKind::Scalar { ty, count: func == AggFunc::Count },
        rel: RelExpr::project(
            RelExpr::reduce(
                ir.rel,
                group_cols,
                HirAgg::physical(&aggs),
                ReduceKind::Aggregate,
                "a scalar subquery correlation",
            )?,
            items,
        ),
        correlation: ir.correlation,
    })
}
