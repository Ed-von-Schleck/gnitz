//! The join order of a FROM clause's INNER steps. Their relations and conjuncts —
//! every ON's and the WHERE's — are one set: any left-deep order over them is the
//! same join. A view lowers a left-deep chain to one hidden segment per join step
//! below the top, each keeping every row of its prefix, so the order chosen here
//! is the one whose prefixes are estimated smallest.
//!
//! A comparison between two relations is a key some step can join them on, and
//! a step whose equalities cover a side's unique key matches each row of the
//! other side at most once. The conjuncts comparing a relation's columns to
//! constants keep the share of its rows an `ANALYZE` planning the statement
//! counted them keeping; one no read can filter by, or of a relation none
//! counted, keeps a fixed share by its shape. Where that `ANALYZE` counted
//! every relation's rows, each is taken at its count. Otherwise a relation whose
//! unique key another relation's columns are equated to is taken for a
//! dimension of it, a fixed fraction of its size, and every other relation
//! counts as the same size, so where nothing tells two orders apart the written
//! one stands.
//!
//! Where that `ANALYZE` counted every relation's rows, it also read the rows of
//! each pair of relations an equality joins, each filtered by its constant
//! conjuncts. A step joining a relation to the prefix only through such
//! measured pairs grows it by the share of each pair's product its join keeps,
//! so a conjunct correlated with how many rows a key joins is priced as the
//! data has it.

use super::super::{ColId, ColIdGen, HirExpr, JoinType, RelExpr};
use crate::catalog::{Catalog, JoinOperand};
use crate::error::GnitzSqlError;
use crate::ir::{BExpr, BinOp};
use crate::names::column_text;
use gnitz_core::RelDescriptor;
use gnitz_expr::CmpOp;
use gnitz_wire::{RelClass, SmallSide};
use rustc_hash::{FxHashMap, FxHashSet};
use std::rc::Rc;

/// `leaves` INNER-joined in the order whose prefixes are estimated smallest.
/// `on` joins at the first step every column it reads is joined by, and `filter`
/// filters the join that step builds, so a WHERE conjunct stays a filter's: a
/// comparison no join can key on remains one. A lone leaf is filtered whole.
/// `leaves` are in written order, and every conjunct reads only their columns.
pub(super) fn build(
    cat: &dyn Catalog,
    ids: &ColIdGen,
    leaves: Vec<Rc<RelExpr>>,
    on: Vec<HirExpr>,
    filter: Vec<HirExpr>,
) -> Result<Rc<RelExpr>, GnitzSqlError> {
    if let [leaf] = &leaves[..] {
        return RelExpr::filter(ids, Rc::clone(leaf), on.into_iter().chain(filter).collect());
    }
    // The leaf each column is of, and its position among the leaf's columns.
    let mut at: FxHashMap<ColId, (usize, usize)> = FxHashMap::default();
    for (i, leaf) in leaves.iter().enumerate() {
        at.extend(leaf.cols().iter().enumerate().map(|(k, c)| (c.id, (i, k))));
    }
    let order = choose(cat, &leaves, &at, on.iter().chain(&filter));
    let mut pos = vec![0; leaves.len()];
    for (k, &(leaf, _)) in order.iter().enumerate() {
        pos[leaf] = k;
    }
    // Each conjunct at the step joining the last leaf it reads, the first join
    // at the earliest.
    let mut steps = vec![[Vec::new(), Vec::new()]; leaves.len()];
    for (list, conjuncts) in [on, filter].into_iter().enumerate() {
        for c in conjuncts {
            let mut step = 1;
            c.for_each_ref(&mut |id| step = step.max(pos[at[id].0]));
            steps[step][list].push(c);
        }
    }
    let first = Rc::clone(&leaves[order[0].0]);
    (order.iter().zip(steps).skip(1)).try_fold(first, |acc, (&(next, small), [on, filter])| {
        let joined = RelExpr::join(ids, acc, Rc::clone(&leaves[next]), JoinType::Inner, on, small)?;
        RelExpr::filter(ids, joined, filter)
    })
}

/// The distinct values an expression is taken to hold: an equality with a
/// constant keeps a tenth of its rows.
const DISTINCT: f64 = 10.0;
/// The fraction of its relation's rows a range is taken to keep.
const RANGE: f64 = 0.33;
/// The fraction of its relation's rows any other conjunct is taken to keep.
const OTHER: f64 = 0.5;

/// The size a relation is taken to have per row of a relation whose columns are
/// equated to its unique key: each row of the referencing relation names one of
/// its rows, and a dimension is smaller than what references it.
const DIMENSION: f64 = 0.1;

/// What a conjunct over one leaf is taken to keep of its rows.
#[derive(Clone, Copy)]
enum Narrows {
    /// This fraction of them.
    Share(f64),
    /// A range's share of column `col`: bounds on one column leave one range.
    Range(ColId),
}

/// What `p`, a conjunct over one leaf, is taken to keep by its shape; and `p`
/// as an SQL condition a read filters the leaf's relation by, `name` naming
/// each column, where it compares a column to a constant SQL spells, or lists
/// such constants.
fn narrows(p: &HirExpr, name: &impl Fn(ColId) -> Option<String>) -> (Narrows, Option<String>) {
    let is_const = |e: &HirExpr| !e.any_ref(|_| true);
    // A float beyond the finite ones has no spelling.
    let spelled = |e: &HirExpr| match e {
        BExpr::LitFloat { v, dec: None } if !v.0.is_finite() => None,
        e => e.is_literal().then(|| e.literal_text()),
    };
    // `c > a` as `a < c`.
    let (e, op, value) = match p {
        BExpr::InList { inner, items } if items.iter().all(is_const) => {
            let share = (items.len() as f64 / DISTINCT).min(1.0);
            let items: Option<Vec<String>> = items.iter().map(spelled).collect();
            let condition = (inner.as_col().and_then(name)).zip(items);
            let condition = condition.map(|(col, items)| format!("{col} IN ({})", items.join(", ")));
            return (Narrows::Share(share), condition);
        }
        BExpr::BinOp(a, op, b) if is_const(b) => (&**a, *op, &**b),
        BExpr::BinOp(a, op, b) if is_const(a) => (&**b, op.converse(), &**a),
        _ => return (Narrows::Share(OTHER), None),
    };
    let symbol = op.as_cmp().map(|c| match c {
        CmpOp::Eq => "=",
        CmpOp::Ne => "<>",
        CmpOp::Lt => "<",
        CmpOp::Le => "<=",
        CmpOp::Gt => ">",
        CmpOp::Ge => ">=",
    });
    let condition = match (e.as_col().and_then(name), symbol, spelled(value)) {
        (Some(col), Some(op), Some(value)) => Some(format!("{col} {op} {value}")),
        _ => None,
    };
    let narrows = match (op, e.as_col()) {
        (BinOp::Eq, _) => Narrows::Share(1.0 / DISTINCT),
        (BinOp::Ne, _) => Narrows::Share(1.0 - 1.0 / DISTINCT),
        (_, Some(col)) if op.as_range_rel().is_some() => Narrows::Range(col),
        _ if op.as_range_rel().is_some() => Narrows::Share(RANGE),
        _ => Narrows::Share(OTHER),
    };
    (narrows, condition)
}

/// A step joining a prefix to a leaf no comparison connects it to: the cross
/// product, priced as this many rows of the leaf per prefix row.
const CROSS: f64 = 1e6;

/// How much smaller than the written order's estimate another order's must be
/// to replace it: the estimates are coarse, so a near tie keeps what was written.
const MARGIN: f64 = 0.9;

/// The left-deep order over two or more `leaves` whose prefixes are estimated
/// smallest: the written order, unless one of the greedy chains — one from each
/// starting leaf, each step adding the leaf giving the smallest next prefix — is
/// estimated clearly smaller. Beside each leaf after the first, the side of its
/// step estimated the smaller: the prefix's, filtered, or the leaf's. `at` is
/// each column's leaf and its position among the leaf's columns.
fn choose<'a>(
    cat: &dyn Catalog,
    leaves: &[Rc<RelExpr>],
    at: &FxHashMap<ColId, (usize, usize)>,
    conjuncts: impl Iterator<Item = &'a HirExpr>,
) -> Vec<(usize, Option<SmallSide>)> {
    let n = leaves.len();
    // The relation each leaf reading one whole reads, where an `ANALYZE` can
    // count it: a stream holds no rows, and a system family is no table of a
    // client's.
    let rel: Vec<Option<&RelDescriptor>> = (leaves.iter())
        .map(|leaf| match &**leaf {
            RelExpr::Get { desc, .. } if !matches!(desc.class, RelClass::Stream | RelClass::Catalog) => Some(&**desc),
            _ => None,
        })
        .collect();
    // A column of a leaf reading a relation whole: the relation, and the
    // column's schema position.
    let origin = |col: ColId| {
        let (leaf, i) = at[&col];
        Some((rel[leaf]?, i))
    };
    let name = |col: ColId| {
        let (desc, i) = origin(col)?;
        let def = &desc.schema.columns()[i];
        (!def.is_hidden).then(|| column_text(&def.name).into_owned())
    };
    // The one leaf every column `e` reads is a column of: `None` when it reads
    // none, or the columns of several.
    let sole = |e: &HirExpr| {
        let (mut lo, mut hi) = (usize::MAX, 0);
        e.for_each_ref(&mut |id| (lo, hi) = (lo.min(at[id].0), hi.max(at[id].0)));
        (lo == hi).then_some(lo)
    };
    // Each conjunct over one leaf, what it keeps of it, and whether no read can
    // filter by it; and the conditions a read filters each leaf by.
    let mut local: Vec<(usize, Narrows, bool)> = Vec::new();
    let mut filters: Vec<Vec<String>> = vec![Vec::new(); n];
    // The columns of the first leaf an equality equates to bare columns of the
    // second, and `keyless` where a join of them keys on another comparison.
    let mut keyless = vec![vec![false; n]; n];
    let mut eq: Vec<Vec<Vec<ColId>>> = vec![vec![Vec::new(); n]; n];
    for p in conjuncts {
        if let BExpr::BinOp(a, op, b) = p
            && (*op == BinOp::Eq || op.as_range_rel().is_some())
            && let (Some(i), Some(j)) = (sole(a), sole(b))
            && i != j
        {
            match (op, a.as_col(), b.as_col()) {
                (BinOp::Eq, Some(x), Some(y)) => {
                    eq[i][j].push(x);
                    eq[j][i].push(y);
                }
                _ => (keyless[i][j], keyless[j][i]) = (true, true),
            }
        } else if let Some(i) = sole(p) {
            let (keeps, condition) = narrows(p, &name);
            local.push((i, keeps, condition.is_none()));
            filters[i].extend(condition);
        }
    }
    // Whether some comparison joins two leaves.
    let linked = |i: usize, j: usize| keyless[i][j] || !eq[i][j].is_empty();
    let filters: Vec<String> = (filters.into_iter())
        .map(|mut f| {
            f.sort();
            f.join(" AND ")
        })
        .collect();
    // Each leaf's rows, and those its readable conjuncts keep, as an `ANALYZE`
    // counted them; every leaf is asked both, so an `ANALYZE` learns each.
    let measured: Vec<Option<(f64, f64)>> = (0..n)
        .map(|i| {
            let tid = rel[i]?.tid;
            cat.measured_rows(tid, "").zip(cat.measured_rows(tid, &filters[i]))
        })
        .collect();
    // What each leaf's conjuncts keep of it: the share counted of those a read
    // filters by, and each other's share by its shape.
    let shapes = local.iter().filter(|&&(i, _, unread)| unread || measured[i].is_none());
    let mut keeps = kept_shares(n, shapes.map(|&(i, k, _)| (i, k)));
    for (keeps, measured) in keeps.iter_mut().zip(&measured) {
        if let Some((all, kept)) = measured {
            *keeps *= kept / all;
        }
    }
    let unique: Vec<Option<Vec<ColId>>> = leaves.iter().map(|l| l.unique_key()).collect();
    let covers = |leaf: usize, by: &[ColId]| unique[leaf].as_ref().is_some_and(|k| k.iter().all(|c| by.contains(c)));
    // Each leaf's size: as an `ANALYZE` counted it where it counted every
    // leaf's, else in rows of a relation nothing takes for a dimension, a
    // fraction of the smallest relation it is a dimension of. One round per
    // leaf settles every chain of dimensions, and stops a cycle of them.
    let counted = measured.iter().all(Option::is_some);
    let whole = rel.iter().all(Option::is_some);
    let rows = (measured.iter())
        .map(|m| Some(m.as_ref()?.0))
        .collect::<Option<Vec<f64>>>()
        .unwrap_or_else(|| {
            let mut rows = vec![1.0f64; n];
            for _ in 0..n {
                for i in 0..n {
                    for j in 0..n {
                        if covers(j, &eq[j][i]) && !covers(i, &eq[i][j]) {
                            rows[j] = rows[j].min(rows[i] * DIMENSION);
                        }
                    }
                }
            }
            rows
        });
    let kept: Vec<f64> = (0..n).map(|i| rows[i] * keeps[i]).collect();
    // Each pair of leaves only equalities of bare columns join, as an `ANALYZE`
    // reads it: each leaf's rows its readable conjuncts keep, keyed by its
    // columns the pair equates. Every such pair of a join of relations an
    // `ANALYZE` counts is asked, so it learns each one; a measured pair's rows
    // are rows, so they count only beside relations counted in rows. Where
    // read, the share of the product of the two leaves' filtered rows their
    // join keeps. An operand is `None` where a key column is hidden, which no
    // read names.
    let operand = |i: usize, j: usize| {
        Some(JoinOperand {
            tid: rel[i]?.tid,
            cols: eq[i][j].iter().map(|&c| name(c)).collect::<Option<_>>()?,
            filter: filters[i].clone(),
        })
    };
    let mut share = vec![vec![None::<f64>; n]; n];
    for i in (0..n).filter(|_| whole) {
        for j in (i + 1..n).filter(|&j| !eq[i][j].is_empty() && !keyless[i][j]) {
            let (Some(a), Some(b)) = (operand(i, j), operand(j, i)) else {
                continue;
            };
            let joined = cat.measured_join(&[a, b]).filter(|_| counted);
            if let (Some(joined), Some((_, a)), Some((_, b))) = (joined, measured[i], measured[j]) {
                let s = joined / (a * b);
                (share[i][j], share[j][i]) = (Some(s), Some(s));
            }
        }
    }
    // A prefix's size, in rows, once `next` joins it.
    let grown = |set: &[bool], size: f64, next: usize| -> f64 {
        let prefix = || (0..n).filter(move |&i| set[i]);
        if !prefix().any(|i| linked(next, i)) {
            return size * kept[next] * CROSS;
        }
        // Joined to the prefix through measured pairs alone.
        let measured: Option<f64> = (prefix().filter(|&i| linked(next, i)))
            .map(|i| share[i][next])
            .product();
        if let Some(s) = measured {
            return size * kept[next] * s;
        }
        // The key values the step joins on: as many as a side whose unique key
        // its equalities cover has rows, and no fewer than the smaller side's.
        let on_next: Vec<ColId> = prefix().flat_map(|i| eq[next][i].iter().copied()).collect();
        let distinct = prefix()
            .filter(|&i| covers(i, &eq[i][next]))
            .map(|i| rows[i])
            .chain(covers(next, &on_next).then_some(rows[next]))
            .fold(size.min(kept[next]), f64::max);
        size * kept[next] / distinct
    };
    // The order from `start` — each step the lowest leaf left, or with `greedy`
    // the one giving the smallest next prefix — with each step's smaller side,
    // and the summed sizes of its prefixes below its last step, whose output is
    // the join's whatever the order.
    let walk = |start: usize, greedy: bool| -> (f64, Vec<(usize, Option<SmallSide>)>) {
        let mut set = vec![false; n];
        set[start] = true;
        let (mut order, mut size, mut total) = (vec![(start, None)], kept[start], 0.0);
        while order.len() < n {
            let mut left = (0..n).filter(|&j| !set[j]).map(|j| (grown(&set, size, j), j));
            let (s, j) = match greedy {
                true => left.min_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1))),
                false => left.next(),
            }
            .expect("a leaf is left");
            set[j] = true;
            if order.len() > 1 {
                total += size;
            }
            order.push((j, SmallSide::estimated([size, kept[j]])));
            size = s;
        }
        (total, order)
    };
    let (written_cost, written) = walk(0, false);
    let (best_cost, best) = (0..n)
        .map(|start| walk(start, true))
        .min_by(|a, b| a.0.total_cmp(&b.0))
        .expect("a leaf");
    match best_cost < written_cost * MARGIN {
        true => best,
        false => written,
    }
}

/// What the conjuncts `narrowed` over `n` leaves keep of each, by leaf: bounds
/// on one column leave one range, which is priced once.
fn kept_shares(n: usize, narrowed: impl Iterator<Item = (usize, Narrows)>) -> Vec<f64> {
    let mut keeps = vec![1.0f64; n];
    let mut ranged = FxHashSet::default();
    for (i, narrows) in narrowed {
        match narrows {
            Narrows::Share(k) => keeps[i] *= k,
            Narrows::Range(col) if ranged.insert(col) => keeps[i] *= RANGE,
            Narrows::Range(_) => {}
        }
    }
    keeps
}
