//! The join order of a FROM clause's INNER steps. Their relations and conjuncts —
//! every ON's and the WHERE's — are one set: any left-deep order over them is the
//! same join. A view lowers a left-deep chain to one hidden segment per join step
//! below the top, each keeping every row of its prefix, so the order chosen here
//! is the one whose prefixes are estimated smallest.
//!
//! A comparison between two relations is a key some step can join them on, and
//! a step whose equalities cover a side's unique key matches each row of the
//! other side at most once. A conjunct comparing a column to a constant keeps
//! the share of the column's values it names: by what an `ANALYZE` planning the
//! statement read of the column, else by a fixed count of values, and a fixed
//! fraction for a range. Where that `ANALYZE` counted every relation's rows,
//! each is taken at its count. Otherwise a relation whose unique key another
//! relation's columns are equated to is taken for a dimension of it, a fixed
//! fraction of its size, and every other relation counts as the same size, so
//! where nothing tells two orders apart the written one stands.
//!
//! Where that `ANALYZE` counted every relation's rows, it also read each pair of
//! relations an equality joins: each one's rows its constant conjuncts keep, and
//! the rows their join holds. A step joining a relation to the prefix only
//! through such measured pairs grows it by the share of each pair's product
//! its join keeps, so a conjunct correlated with how many rows a key joins is
//! priced as the data has it.

use super::super::{ColId, ColIdGen, HirExpr, JoinType, RelExpr};
use crate::catalog::{Catalog, ColMeasures, JoinOperand};
use crate::error::GnitzSqlError;
use crate::ir::{BExpr, BinOp};
use crate::names::column_text;
use gnitz_core::RelDescriptor;
use gnitz_wire::SmallSide;
use rustc_hash::FxHashMap;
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
    let n = leaves.len();
    let owner: FxHashMap<ColId, usize> = (leaves.iter().enumerate())
        .flat_map(|(i, l)| l.cols().iter().map(|c| (c.id, i)).collect::<Vec<_>>())
        .collect();
    let order = choose(cat, &leaves, &owner, on.iter().chain(&filter));
    let mut pos = vec![0; n];
    for (k, &(leaf, _)) in order.iter().enumerate() {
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
    let first = RelExpr::filter(ids, Rc::clone(&leaves[order[0].0]), filter.next().unwrap_or_default())?;
    on.next();
    order[1..]
        .iter()
        .zip(on.zip(filter))
        .try_fold(first, |acc, (&(next, small), (on, filter))| {
            let joined = RelExpr::join(ids, acc, Rc::clone(&leaves[next]), JoinType::Inner, on, small)?;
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
    /// A conjunct over one leaf, which keeps a fraction of its rows.
    Local(usize),
}

/// What `p` says, `None` where it reads no leaf.
fn fact(owner: &FxHashMap<ColId, usize>, p: &HirExpr) -> Option<Fact> {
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
    Some(Fact::Local(sole_leaf(owner, p)?))
}

/// The distinct values an expression no `ANALYZE` measured is taken to hold: an
/// equality with a constant keeps a tenth of its rows.
const DISTINCT: f64 = 10.0;
/// The fraction of its relation's rows a range is taken to keep of a column
/// whose least and greatest value no `ANALYZE` read.
const RANGE: f64 = 0.33;
/// The fraction of its relation's rows any other conjunct is taken to keep.
const OTHER: f64 = 0.5;

/// The size a relation is taken to have per row of a relation whose columns are
/// equated to its unique key: each row of the referencing relation names one of
/// its rows, and a dimension is smaller than what references it.
const DIMENSION: f64 = 0.1;

/// What a conjunct over one leaf keeps of its rows.
#[derive(Clone, Copy)]
enum Narrows {
    /// This fraction of them.
    Share(f64),
    /// The rows whose column `col` lies in `[lo, hi]`.
    Within(ColId, f64, f64),
}

/// What `p`, a conjunct over one leaf, keeps, with `measured` what an `ANALYZE`
/// read of a column.
fn narrows(p: &HirExpr, measured: &impl Fn(ColId) -> ColMeasures) -> Narrows {
    let is_const = |e: &HirExpr| !e.any_ref(|_| true);
    let distinct = |e: &HirExpr| e.as_col().and_then(|c| measured(c).distinct).unwrap_or(DISTINCT);
    // `c > a` as `a < c`.
    let (e, op, value) = match p {
        BExpr::InList { inner, items } if items.iter().all(is_const) => {
            return Narrows::Share((items.len() as f64 / distinct(inner)).min(1.0));
        }
        BExpr::BinOp(a, op, b) if is_const(b) => (&**a, *op, &**b),
        BExpr::BinOp(a, op, b) if is_const(a) => (&**b, op.converse(), &**a),
        _ => return Narrows::Share(OTHER),
    };
    match (op, e.as_col(), value.float_literal()) {
        (BinOp::Eq, ..) => Narrows::Share(1.0 / distinct(e)),
        (BinOp::Ne, ..) => Narrows::Share(1.0 - 1.0 / distinct(e)),
        (BinOp::Lt | BinOp::Le, Some(col), Some(v)) => Narrows::Within(col, f64::NEG_INFINITY, v),
        (BinOp::Gt | BinOp::Ge, Some(col), Some(v)) => Narrows::Within(col, v, f64::INFINITY),
        _ if op.as_range_rel().is_some() => Narrows::Share(RANGE),
        _ => Narrows::Share(OTHER),
    }
}

/// The fraction of its rows `[lo, hi]` keeps of a column `c` describes, taken to
/// spread evenly between its least and greatest value; never less than one
/// value's share.
fn within(c: ColMeasures, lo: f64, hi: f64) -> f64 {
    let one = c.distinct.map_or(0.0, |d| 1.0 / d);
    let share = match c.bounds {
        None => RANGE,
        Some((least, most)) if most > least => (hi.min(most) - lo.max(least)) / (most - least),
        Some((least, _)) => f64::from(lo <= least && least <= hi),
    };
    share.clamp(one, 1.0)
}

/// `e`, a constant, as SQL spells it, where it is one a read can name: a float
/// beyond the finite ones has no spelling.
fn sql_literal(e: &HirExpr) -> Option<String> {
    let unspelled = matches!(e, BExpr::LitFloat { v, dec: None } if !v.0.is_finite());
    (e.is_literal() && !unspelled).then(|| e.literal_text())
}

/// `p`, a conjunct over one leaf, as an SQL condition over its relation's
/// columns, `name` naming each: a column compared to a constant, or in a list
/// of them.
fn sql_condition(p: &HirExpr, name: &impl Fn(ColId) -> Option<String>) -> Option<String> {
    let operand = |e: &HirExpr| match e.as_col() {
        Some(c) => name(c),
        None => sql_literal(e),
    };
    match p {
        BExpr::BinOp(a, op, b) if a.as_col().is_some() != b.as_col().is_some() => {
            let op = match op {
                BinOp::Eq => "=",
                BinOp::Ne => "<>",
                BinOp::Lt => "<",
                BinOp::Le => "<=",
                BinOp::Gt => ">",
                BinOp::Ge => ">=",
                _ => return None,
            };
            Some(format!("{} {op} {}", operand(a)?, operand(b)?))
        }
        BExpr::InList { inner, items } => {
            let items: Option<Vec<String>> = items.iter().map(sql_literal).collect();
            Some(format!("{} IN ({})", name(inner.as_col()?)?, items?.join(", ")))
        }
        _ => None,
    }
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
/// clearly smaller. Beside each leaf after the first, the side of its step
/// estimated the smaller: the prefix's, filtered, or the leaf's.
fn choose<'a>(
    cat: &dyn Catalog,
    leaves: &[Rc<RelExpr>],
    owner: &FxHashMap<ColId, usize>,
    conjuncts: impl Iterator<Item = &'a HirExpr>,
) -> Vec<(usize, Option<SmallSide>)> {
    let n = leaves.len();
    if n == 1 {
        return vec![(0, None)];
    }
    // The relation and schema position of each column of a leaf reading a
    // relation whole, and the leaf's rows as an `ANALYZE` counted them; every
    // leaf is asked, so an `ANALYZE` learns each relation its join reads.
    let mut origin: FxHashMap<ColId, (&RelDescriptor, usize)> = FxHashMap::default();
    let measured_rows: Vec<Option<f64>> = (leaves.iter())
        .map(|leaf| {
            let RelExpr::Get { desc, cols } = &**leaf else {
                return None;
            };
            origin.extend(cols.iter().enumerate().map(|(i, c)| (c.id, (&**desc, i))));
            cat.measured_rows(desc.tid)
        })
        .collect();
    let name = |col: ColId| {
        let (desc, i) = origin.get(&col)?;
        let def = &desc.schema.columns()[*i];
        (!def.is_hidden).then(|| column_text(&def.name).into_owned())
    };
    let measured = |col: ColId| {
        (origin.get(&col))
            .map(|&(desc, i)| cat.measured_column(desc.tid, i))
            .unwrap_or_default()
    };
    // Each conjunct over one leaf, what it keeps of it, and whether no read can
    // filter by it; and the conditions a read filters each leaf by.
    let mut local: Vec<(usize, Narrows, bool)> = Vec::new();
    let mut filters: Vec<Vec<String>> = vec![Vec::new(); n];
    // The columns of the first leaf a comparison equates to bare columns of
    // the second, and `keyless` where one is no equality of bare columns.
    let mut keyless = vec![vec![false; n]; n];
    let mut eq: Vec<Vec<Vec<ColId>>> = vec![vec![Vec::new(); n]; n];
    for p in conjuncts {
        match fact(owner, p) {
            Some(Fact::Local(i)) => {
                let condition = sql_condition(p, &name);
                local.push((i, narrows(p, &measured), condition.is_none()));
                filters[i].extend(condition);
            }
            Some(Fact::Edge { leaves: [i, j], eq: Some([x, y]) }) => {
                eq[i][j].push(x);
                eq[j][i].push(y);
            }
            Some(Fact::Edge { leaves: [i, j], eq: None }) => (keyless[i][j], keyless[j][i]) = (true, true),
            None => {}
        }
    }
    // Whether some comparison joins two leaves.
    let linked = |i: usize, j: usize| keyless[i][j] || !eq[i][j].is_empty();
    // What each leaf's conjuncts keep of it, and of that, what those no read
    // filters by keep.
    let keeps = kept_shares(n, local.iter().map(|&(i, k, _)| (i, k)), &measured);
    let unread = kept_shares(n, local.iter().filter(|l| l.2).map(|&(i, k, _)| (i, k)), &measured);
    let unique: Vec<Option<Vec<ColId>>> = leaves.iter().map(|l| l.unique_key()).collect();
    let covers = |leaf: usize, by: &[ColId]| unique[leaf].as_ref().is_some_and(|k| k.iter().all(|c| by.contains(c)));
    // Each leaf's size: as an `ANALYZE` counted it where it counted every
    // leaf's, else in rows of a relation nothing takes for a dimension, a
    // fraction of the smallest relation it is a dimension of. One round per
    // leaf settles every chain of dimensions, and stops a cycle of them.
    let counted = measured_rows.iter().all(Option::is_some);
    let whole = leaves.iter().all(|l| matches!(**l, RelExpr::Get { .. }));
    let rows = measured_rows
        .into_iter()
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
    let mut kept: Vec<f64> = (0..n).map(|i| rows[i] * keeps[i]).collect();
    // Each pair of leaves only equalities of bare columns join, as an `ANALYZE`
    // reads it: each leaf's rows its readable conjuncts keep, keyed by its
    // columns the pair equates. Every such pair of a join of relations read
    // whole is asked, so an `ANALYZE` learns each one; a measured pair's rows
    // are rows, so they count only beside relations counted in rows. Where
    // read, the share of the product of the two leaves' filtered rows their
    // join keeps.
    let filters: Vec<String> = (filters.into_iter())
        .map(|mut f| {
            f.sort();
            f.join(" AND ")
        })
        .collect();
    // `None` where a key column is hidden, which no read names.
    let operand = |i: usize, j: usize| {
        Some(JoinOperand {
            tid: origin[&eq[i][j][0]].0.tid,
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
            if let Some(m) = cat.measured_join(&[a, b]).filter(|_| counted) {
                let s = m.joined / (m.rows[0] * m.rows[1]);
                (share[i][j], share[j][i]) = (Some(s), Some(s));
                (kept[i], kept[j]) = (m.rows[0] * unread[i], m.rows[1] * unread[j]);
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
fn kept_shares(
    n: usize,
    narrowed: impl Iterator<Item = (usize, Narrows)>,
    measured: &impl Fn(ColId) -> ColMeasures,
) -> Vec<f64> {
    let mut keeps = vec![1.0f64; n];
    let mut ranges: FxHashMap<ColId, (usize, f64, f64)> = FxHashMap::default();
    for (i, narrows) in narrowed {
        match narrows {
            Narrows::Share(k) => keeps[i] *= k,
            Narrows::Within(col, lo, hi) => {
                let range = ranges.entry(col).or_insert((i, f64::NEG_INFINITY, f64::INFINITY));
                (range.1, range.2) = (range.1.max(lo), range.2.min(hi));
            }
        }
    }
    for (&col, &(i, lo, hi)) in &ranges {
        keeps[i] *= within(measured(col), lo, hi);
    }
    keeps
}
