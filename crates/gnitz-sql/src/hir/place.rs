//! Predicate placement at construction: [`RelExpr::join`] and [`RelExpr::filter`]
//! place each conjunct as low as it is exact — in an input, in the join's keys, or
//! in a `Filter` above the join.

use super::{
    ColIdGen, HirCol, HirExpr, JoinClass, JoinType, KeyPair, ProjEntry, RelExpr, Side, col_by_id, cross_comparison,
    side,
};
use crate::error::GnitzSqlError;
use crate::ir::BExpr;
use crate::ir::{BinOp, finer_exact_type, operand_ty_pair};
use crate::rules::{reject_arity, reject_float_keys};
use gnitz_wire::{ColType, ColumnDef, JoinKeyRule, SmallSide};
use std::rc::Rc;

/// Where a conjunct was written: in the join's own ON, or in a filter over it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Origin {
    On,
    Filter,
}

impl RelExpr {
    /// A join over `on`, each conjunct placed, stating the side estimated the
    /// `small`er; rejects a key the join cannot build.
    pub(crate) fn join(
        ids: &ColIdGen,
        left: Rc<RelExpr>,
        right: Rc<RelExpr>,
        kind: JoinType,
        on: Vec<HirExpr>,
        small: Option<SmallSide>,
    ) -> Result<Rc<RelExpr>, GnitzSqlError> {
        let on = on.into_iter().flat_map(HirExpr::conjuncts).collect();
        let class = JoinClass { small, ..JoinClass::default() };
        let placed = place(ids, &left, &right, kind, class, on, Origin::On)?;
        reject_arity("join key list", placed.class.arity(), gnitz_wire::PK_LIST_MAX_COLS)?;
        placed.class.admit(kind)?;
        reject_outer_with_residual(kind, &placed.above)?;
        placed.build(ids, &left, &right)
    }

    /// `input` filtered by `preds`, each conjunct placed as low as it is exact.
    pub(crate) fn filter(
        ids: &ColIdGen,
        input: Rc<RelExpr>,
        preds: Vec<HirExpr>,
    ) -> Result<Rc<RelExpr>, GnitzSqlError> {
        if preds.is_empty() {
            return Ok(input);
        }
        let preds = preds.into_iter().flat_map(HirExpr::conjuncts).collect();
        match input.as_ref() {
            RelExpr::Filter { input: below, preds: first } => {
                RelExpr::filter(ids, Rc::clone(below), first.iter().cloned().chain(preds).collect())
            }
            // Only an INNER join keys a filter conjunct, and it admits every key.
            RelExpr::Join { left, right, kind, on } => {
                place(ids, left, right, *kind, on.clone(), preds, Origin::Filter)?.build(ids, left, right)
            }
            _ => Ok(Rc::new(RelExpr::Filter { input, preds })),
        }
    }
}

/// A join's conjuncts once placed: its kind, its keys, what each input evaluates,
/// the key columns each input computes, and what stays above it.
struct Placed {
    kind: JoinType,
    class: JoinClass,
    below: [Vec<HirExpr>; 2],
    computed: [Vec<ProjEntry>; 2],
    above: Vec<HirExpr>,
}

impl Placed {
    /// The join node.
    fn build(self, ids: &ColIdGen, left: &Rc<RelExpr>, right: &Rc<RelExpr>) -> Result<Rc<RelExpr>, GnitzSqlError> {
        let [l, r] = self.below;
        let [lk, rk] = self.computed;
        // Each input filtered, then extended by the key columns it computes.
        let input = |rel: &Rc<RelExpr>, preds, keys: Vec<ProjEntry>| -> Result<Rc<RelExpr>, GnitzSqlError> {
            let rel = RelExpr::filter(ids, Rc::clone(rel), preds)?;
            Ok(match keys.is_empty() {
                true => rel,
                false => {
                    let items = ProjEntry::passthroughs(rel.cols().into_owned())
                        .into_iter()
                        .chain(keys)
                        .collect();
                    RelExpr::project(rel, items)
                }
            })
        };
        let join = Rc::new(RelExpr::Join {
            left: input(left, l, lk)?,
            right: input(right, r, rk)?,
            kind: self.kind,
            on: self.class,
        });
        Ok(match self.above.is_empty() {
            true => join,
            false => Rc::new(RelExpr::Filter { input: join, preds: self.above }),
        })
    }
}

/// `kind` less the preservation `preds` undo: a comparison with a bare column of
/// one side as an operand is NULL, and an `IS NOT NULL` of one FALSE, on every row
/// that side's columns are null-filled in, so a filter conjunct of either shape
/// drops the other side's unmatched rows.
fn narrowed(kind: JoinType, preds: &[HirExpr], cols: [&[HirCol]; 2]) -> JoinType {
    if !(kind.preserves(0) || kind.preserves(1)) {
        return kind;
    }
    let rejects_null = |side: usize| {
        let of_side = |e: &HirExpr| e.as_col().is_some_and(|id| col_by_id(cols[side], id).is_some());
        preds.iter().any(|p| match p {
            BExpr::BinOp(a, op, b) if op.as_cmp().is_some() => of_side(a) || of_side(b),
            BExpr::NullTest { inner, want_null: false } => of_side(inner),
            _ => false,
        })
    };
    match (
        kind.preserves(0) && !rejects_null(1),
        kind.preserves(1) && !rejects_null(0),
    ) {
        (false, false) => JoinType::Inner,
        (true, false) => JoinType::Left,
        (false, true) => JoinType::Right,
        (true, true) => JoinType::Full,
    }
}

/// Whether a conjunct naming only one input's columns stays exact inside it.
fn admits(kind: JoinType, origin: Origin, side: usize) -> bool {
    match origin {
        // Exact unless this input's unmatched rows are emitted or counted.
        Origin::On => !kind.has_nu(side),
        // Exact unless the join null-fills this input's columns.
        Origin::Filter => !kind.preserves(1 - side),
    }
}

/// Place `conjs` over the join of `left` and `right`, keying into `class`; a
/// filter's conjuncts first narrow `kind`. Fails only on an ON comparison whose
/// column pair cannot be a key.
fn place(
    ids: &ColIdGen,
    left: &Rc<RelExpr>,
    right: &Rc<RelExpr>,
    kind: JoinType,
    mut class: JoinClass,
    conjs: Vec<HirExpr>,
    origin: Origin,
) -> Result<Placed, GnitzSqlError> {
    let (mut lcols, mut rcols) = (left.cols().into_owned(), right.cols().into_owned());
    let kind = match origin {
        Origin::Filter => narrowed(kind, &conjs, [&lcols, &rcols]),
        Origin::On => kind,
    };
    let (mut below, mut above) = ([Vec::new(), Vec::new()], Vec::new());
    let mut computed: [Vec<ProjEntry>; 2] = Default::default();
    for conj in conjs {
        let input = match side(&conj, &lcols, &rcols) {
            Side::One(i) => admits(kind, origin, i).then_some(i),
            Side::Neither => (0..2).find(|&i| admits(kind, origin, i)),
            Side::Both => None,
        };
        if let Some(i) = input {
            below[i].push(conj);
            continue;
        }
        // `ON p WHERE q ≡ ON (p AND q)` for an INNER join only.
        if origin == Origin::Filter && kind != JoinType::Inner {
            above.push(conj);
            continue;
        }
        let conj = rescaled_equality(conj, &lcols, &rcols);
        // A comparison of an expression over each input keys on columns the
        // inputs compute; one the join cannot key on stays a filter as written.
        // `key` changes `class` only where it keys the comparison.
        if let Some((keyed, [lk, rk])) = computed_comparison(ids, &conj, [&lcols, &rcols]) {
            let (ln, rn) = (lcols.len(), rcols.len());
            lcols.extend(lk.iter().map(|e| e.out.clone()));
            rcols.extend(rk.iter().map(|e| e.out.clone()));
            if let Ok(None) = class.key(keyed, &lcols, &rcols, origin) {
                computed[0].extend(lk);
                computed[1].extend(rk);
                continue;
            }
            lcols.truncate(ln);
            rcols.truncate(rn);
        }
        above.extend(class.key(conj, &lcols, &rcols, origin)?);
    }
    Ok(Placed { kind, class, below, computed, above })
}

/// `conj`, an equality between an operand over each input that are two exact
/// numbers of different types, one a DECIMAL ([`finer_exact_type`]), with
/// each that is not a DECIMAL of the finer scale CAST to one: an equality key is the same bytes on both
/// sides. A value with none at the finer scale is NULL there and matches
/// nothing, which is exact: no value of that scale equals it. Any other
/// conjunct is returned as it is — a range one too, whose bound such a NULL
/// would move.
fn rescaled_equality(conj: HirExpr, left: &[HirCol], right: &[HirCol]) -> HirExpr {
    let BExpr::BinOp(a, BinOp::Eq, b) = &conj else {
        return conj;
    };
    let sides = (side(a, left, right), side(b, left, right));
    if !matches!(sides, (Side::One(0), Side::One(1)) | (Side::One(1), Side::One(0))) {
        return conj;
    }
    let cols: Vec<HirCol> = left.iter().chain(right).cloned().collect();
    let (at, bt) = operand_ty_pair(a, b, &cols[..]);
    let Some(to) = finer_exact_type((at, bt)) else {
        return conj;
    };
    let finer = |e: &HirExpr, t: ColType| match t == to {
        true => e.clone(),
        false => BExpr::Cast { expr: Box::new(e.clone()), to },
    };
    BExpr::bin(finer(a, at), BinOp::Eq, finer(b, bt))
}

/// `conj` as a key comparison between columns the inputs compute: an equality or
/// range comparison whose operands each read one input's columns alone, not
/// both bare columns. Each operand that is not a bare column becomes a hidden
/// column of its input; `None` for any other conjunct.
fn computed_comparison(ids: &ColIdGen, conj: &HirExpr, cols: [&[HirCol]; 2]) -> Option<(HirExpr, [Vec<ProjEntry>; 2])> {
    let BExpr::BinOp(a, op, b) = conj else { return None };
    if (*op != BinOp::Eq && op.as_range_rel().is_none()) || (a.as_col().is_some() && b.as_col().is_some()) {
        return None;
    }
    let (l, r, op) = match (side(a, cols[0], cols[1]), side(b, cols[0], cols[1])) {
        (Side::One(0), Side::One(1)) => (a, b, *op),
        (Side::One(1), Side::One(0)) => (b, a, op.converse()),
        _ => return None,
    };
    let mut entries: [Vec<ProjEntry>; 2] = Default::default();
    let mut operand = |e: &HirExpr, s: usize| match e.as_col() {
        Some(id) => BExpr::ColRef(id),
        None => {
            let (ty, nullable) = e.declared(cols[s]);
            let out = HirCol::new(ids.next(), ColumnDef::new(format!("_key{s}"), ty, nullable).hidden());
            let col = BExpr::ColRef(out.id);
            entries[s].push(ProjEntry { expr: e.clone(), out });
            col
        }
    };
    let keyed = BExpr::BinOp(Box::new(operand(l, 0)), op, Box::new(operand(r, 1)));
    Some((keyed, entries))
}

impl JoinClass {
    /// Key on `conj`, or hand it back to stay a filter. An ON comparison whose
    /// column pair cannot be a key is an error; a filter one stays a filter.
    fn key(
        &mut self,
        conj: HirExpr,
        left: &[HirCol],
        right: &[HirCol],
        origin: Origin,
    ) -> Result<Option<HirExpr>, GnitzSqlError> {
        let Some((l, r, op)) = cross_comparison(&conj, left, right) else {
            return Ok(Some(conj));
        };
        let range = op.as_range_rel();
        // A pair already keyed on, in either orientation, adds nothing.
        if op == BinOp::Eq && self.eq.iter().any(|p| p.cols == [l.id, r.id]) {
            return Ok(None);
        }
        let slot = if range.is_some() {
            self.range.is_none()
        } else {
            op == BinOp::Eq
        };
        // Past the arity cap an ON comparison still claims its slot, so the cap's
        // error reports the count written; a filter comparison stays a filter.
        let fits = origin == Origin::On || self.arity() < gnitz_wire::PK_LIST_MAX_COLS;
        if !(slot && fits) {
            return Ok(Some(conj));
        }
        let tc = match range {
            None => validate_join_key_pair(&l.def, &r.def),
            Some(_) => validate_range_join_key_pair(&l.def, &r.def),
        };
        match (tc, range) {
            (Ok(ty), None) => self.eq.push(KeyPair { cols: [l.id, r.id], ty }),
            (Ok(ty), Some(op)) => self.range = Some((KeyPair { cols: [l.id, r.id], ty }, op)),
            (Err(e), _) if origin == Origin::On => return Err(e),
            (Err(_), _) => return Ok(Some(conj)),
        }
        Ok(None)
    }
}

/// `residual`, what a join's ON left unkeyed, applies only as a filter over an
/// INNER product: `JoinClass` has nowhere to hold one, so `place()` drops it into
/// `Placed.above`, where nothing tells it from a WHERE.
fn reject_outer_with_residual(kind: JoinType, residual: &[HirExpr]) -> Result<(), GnitzSqlError> {
    if residual.is_empty() {
        return Ok(());
    }
    match kind {
        JoinType::Inner => Ok(()),
        JoinType::Left | JoinType::Right | JoinType::Full => Err(GnitzSqlError::rejected(
            "LEFT/RIGHT/FULL JOIN with a residual ON predicate (a non-equi/non-range \
             conjunct, or a second range conjunct) is not supported; the residual \
             would have to participate in the outer null-fill. Use INNER JOIN, or \
             move the predicate to a WHERE over a wrapping view.",
        )),
        JoinType::Exists(_) => Err(GnitzSqlError::rejected(
            "EXISTS/IN correlation contains a conjunct the semi-join cannot consume \
             (a non-equality/non-range comparison, a second range conjunct, or an OR \
             group spanning both relations); it would have to participate in the \
             match-existence decision. Filter inside the subquery or a wrapping view.",
        )),
    }
}

/// Validate one equijoin key pair and return the key type both sides pack at.
fn validate_join_key_pair(left: &ColumnDef, right: &ColumnDef) -> Result<ColType, GnitzSqlError> {
    let t = left
        .ty
        .tc
        .join_key_common_type(right.ty.tc)
        .map_err(|rule| match rule {
            JoinKeyRule::Float => {
                reject_float_keys([left, right], "JOIN ON").expect_err("a Float pair holds a float column")
            }
            JoinKeyRule::UnitMismatch => GnitzSqlError::rejected(format!(
                "JOIN ON: join key columns '{}' ({}) and '{}' ({}) differ in unit (days vs microseconds)",
                left.name, left.ty, right.name, right.ty
            )),
            JoinKeyRule::StringWithNative => GnitzSqlError::rejected(format!(
                "JOIN ON: cannot equijoin string/blob column '{}' ({}) with non-string \
             column '{}' ({}); a string content hash never matches a native key",
                left.name, left.ty, right.name, right.ty
            )),
            JoinKeyRule::BoolWithNumber => GnitzSqlError::rejected(format!(
                "JOIN ON: cannot equijoin BOOLEAN column with a non-BOOLEAN one: '{}' ({}) and '{}' ({}); \
             CAST one side",
                left.name, left.ty, right.name, right.ty
            )),
            JoinKeyRule::NoSigned256 => GnitzSqlError::rejected(format!(
                "JOIN ON: join key columns '{}' ({}) and '{}' ({}) cannot co-partition; \
             a cross-sign pair whose unsigned side is 128-bit (e.g. UINT128/UUID \
             joined with a signed integer) needs a signed-256 type that does not exist",
                left.name, left.ty, right.name, right.ty
            )),
        })?;
    // An equality between scales is keyed CAST to one ([`rescaled_equality`]);
    // a range bound is not, as a value with none at the finer scale has no
    // place in its order there.
    if (left.ty.is_decimal() || right.ty.is_decimal()) && left.ty != right.ty {
        return Err(GnitzSqlError::rejected(format!(
            "JOIN ON: range join key columns '{}' ({}) and '{}' ({}) differ; a DECIMAL range \
             bound compares only a DECIMAL of the same scale",
            left.name, left.ty, right.name, right.ty
        )));
    }
    // A DECIMAL pair shares its scale.
    Ok(left.ty.with_code(t))
}

/// Validate the range conjunct's key pair and return its common reindex output
/// type `T`. A range bound must be order-preserving: STRING/BLOB reindex to a
/// 16-byte content hash that is equality-correct but NOT order-preserving, so
/// they are rejected here (they remain legal in the equality prefix).
fn validate_range_join_key_pair(left: &ColumnDef, right: &ColumnDef) -> Result<ColType, GnitzSqlError> {
    for col in [left, right] {
        if col.ty.tc.is_german_string() {
            return Err(GnitzSqlError::rejected(format!(
                "range join key column '{}' ({:?}): a string/blob content hash is not \
                 order-preserving and cannot bound a range conjunct",
                col.name, col.ty.tc
            )));
        }
    }
    validate_join_key_pair(left, right)
}

#[cfg(test)]
#[path = "tests/place.rs"]
mod tests;
