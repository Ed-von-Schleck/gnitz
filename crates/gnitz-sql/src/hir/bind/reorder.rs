//! The join order of a FROM clause's INNER steps. Their relations and conjuncts —
//! every ON's and the WHERE's — are one set: any left-deep order over them is the
//! same join. A view lowers a left-deep chain to one hidden segment per join step
//! below the top, each keeping every row of its prefix, so the order chosen here
//! is the one whose prefixes are estimated smallest.
//!
//! The estimates are structural: a conjunct comparing a column to a constant
//! narrows its relation by a fixed fraction, a comparison between two relations
//! is a key some step can join them on, and a step whose equalities cover a
//! side's unique key matches each row of the other side at most once. Every
//! relation counts as the same size, so where nothing tells two orders apart the
//! written one stands.

use super::super::{ColId, ColIdGen, HirExpr, JoinType, RelExpr};
use crate::error::GnitzSqlError;
use crate::ir::{BExpr, BinOp};
use rustc_hash::FxHashMap;
use std::rc::Rc;

/// `leaves` INNER-joined in the order whose prefixes are estimated smallest.
/// `on` joins at the first step every column it reads is joined by, and `filter`
/// filters the join that step builds, so a WHERE conjunct stays a filter's: a
/// comparison no join can key on remains one. A lone leaf is filtered whole.
/// `leaves` are in written order, and every conjunct reads only their columns.
pub(super) fn build(
    ids: &ColIdGen,
    leaves: Vec<Rc<RelExpr>>,
    on: Vec<HirExpr>,
    filter: Vec<HirExpr>,
) -> Result<Rc<RelExpr>, GnitzSqlError> {
    let n = leaves.len();
    let owner: FxHashMap<ColId, usize> = (leaves.iter().enumerate())
        .flat_map(|(i, l)| l.cols().iter().map(|c| (c.id, i)).collect::<Vec<_>>())
        .collect();
    let order = choose(&leaves, &owner, on.iter().chain(&filter));
    let mut pos = vec![0; n];
    for (k, &leaf) in order.iter().enumerate() {
        pos[leaf] = k;
    }
    // Each conjunct at the step joining the last leaf it reads, the first step
    // at the earliest; a lone leaf has none, and is step 0.
    let mut at = [vec![Vec::new(); n], vec![Vec::new(); n]];
    for (list, conjuncts) in [on, filter].into_iter().enumerate() {
        for c in conjuncts {
            let mut step = 1.min(n - 1);
            c.for_each_ref(&mut |id| step = step.max(pos[owner[id]]));
            at[list][step].push(c);
        }
    }
    let [mut on, mut filter] = at.map(|steps| steps.into_iter());
    let first = RelExpr::filter(ids, Rc::clone(&leaves[order[0]]), filter.next().unwrap_or_default())?;
    on.next();
    order[1..]
        .iter()
        .zip(on.zip(filter))
        .try_fold(first, |acc, (&next, (on, filter))| {
            let joined = RelExpr::join(ids, acc, Rc::clone(&leaves[next]), JoinType::Inner, on)?;
            RelExpr::filter(ids, joined, filter)
        })
}

/// The one leaf every column `e` reads is a column of: `None` when it reads none,
/// or the columns of several.
fn sole_leaf(owner: &FxHashMap<ColId, usize>, e: &HirExpr) -> Option<usize> {
    let mut sole: Option<Option<usize>> = None;
    e.for_each_ref(&mut |id| {
        let leaf = owner.get(id).copied();
        sole = Some(match sole {
            Some(s) if s != leaf => None,
            _ => leaf,
        });
    });
    sole.flatten()
}

/// What one conjunct says about the leaves it reads.
enum Fact {
    /// A comparison of an expression over each of two leaves, which a join of
    /// them keys on; `eq` its column pair where it equates two bare columns.
    Edge { leaves: [usize; 2], eq: Option<[ColId; 2]> },
    /// A conjunct over one leaf, keeping this fraction of its rows.
    Local(usize, f64),
}

/// The fraction of a relation's rows each shape of single-leaf conjunct is
/// taken to keep.
const EQ_CONST: f64 = 0.1;
const RANGE: f64 = 0.33;
const NOT_EQ: f64 = 0.9;
const OTHER: f64 = 0.5;

/// What `p` says, `None` where it reads no estimate.
fn fact(owner: &FxHashMap<ColId, usize>, p: &HirExpr) -> Option<Fact> {
    let is_const = |e: &HirExpr| !e.any_ref(|_| true);
    if let BExpr::BinOp(a, op, b) = p
        && (*op == BinOp::Eq || op.as_range_rel().is_some())
        && let (Some(i), Some(j)) = (sole_leaf(owner, a), sole_leaf(owner, b))
        && i != j
    {
        let eq = match (op, a.as_col(), b.as_col()) {
            (BinOp::Eq, Some(x), Some(y)) => Some([x, y]),
            _ => None,
        };
        return Some(Fact::Edge { leaves: [i, j], eq });
    }
    let keeps = match p {
        BExpr::BinOp(a, op, b) if is_const(a) || is_const(b) => match op {
            BinOp::Eq => EQ_CONST,
            BinOp::Ne => NOT_EQ,
            _ if op.as_range_rel().is_some() => RANGE,
            _ => OTHER,
        },
        BExpr::InList { items, .. } if items.iter().all(is_const) => (EQ_CONST * items.len() as f64).min(OTHER),
        _ => OTHER,
    };
    Some(Fact::Local(sole_leaf(owner, p)?, keeps))
}

/// A step joining a prefix to a leaf no comparison connects it to: the cross
/// product, priced as this many rows of the leaf per prefix row.
const CROSS: f64 = 1e6;

/// How much smaller than the written order's estimate another order's must be
/// to replace it: the estimates are coarse, so a near tie keeps what was written.
const MARGIN: f64 = 0.9;

/// The left-deep order over `leaves` whose prefixes are estimated smallest: the
/// written order, unless one of the greedy chains — one from each starting leaf,
/// each step adding the leaf giving the smallest next prefix — is estimated
/// clearly smaller.
fn choose<'a>(
    leaves: &[Rc<RelExpr>],
    owner: &FxHashMap<ColId, usize>,
    conjuncts: impl Iterator<Item = &'a HirExpr>,
) -> Vec<usize> {
    let n = leaves.len();
    let mut keeps = vec![1.0f64; n];
    // Whether some comparison joins two leaves, and the columns of the first
    // leaf it equates to bare columns of the second.
    let mut linked = vec![vec![false; n]; n];
    let mut eq: Vec<Vec<Vec<ColId>>> = vec![vec![Vec::new(); n]; n];
    for p in conjuncts {
        match fact(owner, p) {
            Some(Fact::Local(i, k)) => keeps[i] *= k,
            Some(Fact::Edge { leaves: [i, j], eq: pair }) => {
                (linked[i][j], linked[j][i]) = (true, true);
                if let Some([x, y]) = pair {
                    eq[i][j].push(x);
                    eq[j][i].push(y);
                }
            }
            None => {}
        }
    }
    let unique: Vec<Option<Vec<ColId>>> = leaves.iter().map(|l| l.unique_key()).collect();
    let covers = |leaf: usize, by: &[ColId]| unique[leaf].as_ref().is_some_and(|k| k.iter().all(|c| by.contains(c)));
    // A prefix's size, in rows of one relation, once `next` joins it.
    let grown = |set: &[bool], size: f64, next: usize| -> f64 {
        let prefix = || (0..n).filter(move |&i| set[i]);
        if !prefix().any(|i| linked[next][i]) {
            return size * keeps[next] * CROSS;
        }
        // Each prefix row meets at most one row of `next`.
        let on_next: Vec<ColId> = prefix().flat_map(|i| eq[next][i].iter().copied()).collect();
        if covers(next, &on_next) {
            return size * keeps[next];
        }
        // Each row of `next` meets at most one row of a leaf in the prefix, whose
        // rows the prefix narrows as a whole.
        match prefix().any(|i| covers(i, &eq[i][next])) {
            true => keeps[next] * size.min(1.0),
            false => size.max(keeps[next]),
        }
    };
    // The order from `start` — each step the lowest leaf left, or with `greedy`
    // the one giving the smallest next prefix — and the summed sizes of its
    // prefixes below its last step, whose output is the join's whatever the order.
    let walk = |start: usize, greedy: bool| -> (f64, Vec<usize>) {
        let mut set = vec![false; n];
        set[start] = true;
        let (mut order, mut size, mut total) = (vec![start], keeps[start], 0.0);
        while order.len() < n {
            let mut left = (0..n).filter(|&j| !set[j]).map(|j| (grown(&set, size, j), j));
            let (s, j) = match greedy {
                true => left.min_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1))),
                false => left.next(),
            }
            .expect("a leaf is left");
            set[j] = true;
            order.push(j);
            size = s;
            if order.len() < n {
                total += size;
            }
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
