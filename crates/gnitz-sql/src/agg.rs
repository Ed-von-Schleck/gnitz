//! The per-aggregate rules the binder, both reduce lowerings and the window
//! desugar share, and the one SQL-name ↔ aggregate map. It reads no SQL text.

use crate::error::{GnitzSqlError, unsupported_clause};
use gnitz_wire::AggFunc as WireAggFunc;
use gnitz_wire::{ColType, ColumnDef, TypeCode};
use gnitz_zset::schema::ReduceOutSlot;

#[derive(Clone, Debug, Copy, PartialEq)]
pub(crate) enum AggFunc {
    Count,
    Sum,
    Min,
    Max,
    Avg,
    BoolAnd,
    BoolOr,
}

/// An aggregate call's argument. `COUNT(*)` is the only argument-less shape and
/// `COUNT(DISTINCT *)` is not a shape at all, so a `Distinct` always carries one.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum AggArg<T> {
    Star,
    All(T),
    Distinct(T),
}

impl<T> AggArg<T> {
    pub(crate) const fn is_distinct(&self) -> bool {
        matches!(self, AggArg::Distinct(_))
    }

    /// The argument of a call whose DISTINCT the caller honours, or has refused.
    pub(crate) fn ignoring_distinct(self) -> Option<T> {
        match self {
            AggArg::Star => None,
            AggArg::All(a) | AggArg::Distinct(a) => Some(a),
        }
    }

    /// The argument of a call on a surface that does not implement DISTINCT and
    /// would otherwise compute the plain aggregate. `on` names that surface.
    pub(crate) fn reject_distinct(self, on: &str) -> Result<Option<T>, GnitzSqlError> {
        match self {
            AggArg::Distinct(_) => Err(unsupported_clause(on, "DISTINCT")),
            other => Ok(other.ignoring_distinct()),
        }
    }

    /// Resolve the argument through `f`, keeping the qualifier.
    pub(crate) fn try_map<U, E>(self, f: impl FnOnce(T) -> Result<U, E>) -> Result<AggArg<U>, E> {
        Ok(match self {
            AggArg::Star => AggArg::Star,
            AggArg::All(a) => AggArg::All(f(a)?),
            AggArg::Distinct(a) => AggArg::Distinct(f(a)?),
        })
    }

    /// Resolve the argument through `f`, keeping the qualifier.
    pub(crate) fn map<U>(self, f: impl FnOnce(T) -> U) -> AggArg<U> {
        match self {
            AggArg::Star => AggArg::Star,
            AggArg::All(a) => AggArg::All(f(a)),
            AggArg::Distinct(a) => AggArg::Distinct(f(a)),
        }
    }

    /// Drop a DISTINCT the aggregate is indifferent to.
    pub(crate) fn without_distinct(self) -> Self {
        match self {
            AggArg::Distinct(a) => AggArg::All(a),
            other => other,
        }
    }
}

/// The one SQL-name ↔ aggregate map, read in both directions by
/// [`agg_func_from_name`] and [`agg_func_name`] — a bijection, so a name can
/// never drift between the two directions.
const AGG_NAMES: [(&str, AggFunc); 7] = [
    ("count", AggFunc::Count),
    ("sum", AggFunc::Sum),
    ("min", AggFunc::Min),
    ("max", AggFunc::Max),
    ("avg", AggFunc::Avg),
    ("bool_and", AggFunc::BoolAnd),
    ("bool_or", AggFunc::BoolOr),
];

/// The names of [`AGG_NAMES`].
pub(crate) fn agg_names() -> impl Iterator<Item = &'static str> {
    AGG_NAMES.into_iter().map(|(n, _)| n)
}

/// The `AggFunc` a function name of [`AGG_NAMES`] denotes, matched case-insensitively without allocating; `None` for any other name.
pub(crate) fn agg_func_from_name(name: &str) -> Option<AggFunc> {
    AGG_NAMES
        .into_iter()
        .find_map(|(n, f)| name.eq_ignore_ascii_case(n).then_some(f))
}

/// The canonical lowercase SQL name of an aggregate — [`agg_func_from_name`]
/// inverted over the same table.
pub(crate) fn agg_func_name(f: AggFunc) -> &'static str {
    AGG_NAMES
        .iter()
        .find_map(|&(n, g)| (g == f).then_some(n))
        .expect("every AggFunc spelling is in AGG_NAMES")
}

/// An aggregate's physical value op, and the count op its null-ness is read off
/// when it has one. The one type gate every aggregate call goes through. A
/// [`WireAggFunc::FiniteSum`] value is read with its infinity counts.
pub(crate) fn agg_ops(
    func: AggFunc,
    arg: Option<&ColumnDef>,
    ungrouped: bool,
) -> Result<(WireAggFunc, Option<WireAggFunc>), GnitzSqlError> {
    // `classify_agg_call` admits a wildcard only for COUNT(*).
    if func != AggFunc::Count && arg.is_none() {
        return Err(GnitzSqlError::Internal(format!(
            "{func:?} reached agg_ops without an argument column"
        )));
    }
    let nullable = arg.is_some_and(|c| c.is_nullable);
    // Over a NOT NULL argument, a count is COUNT(*).
    let count = if nullable {
        WireAggFunc::CountNonNull
    } else {
        WireAggFunc::Count
    };
    // A float sum is of the finite values, its infinities counted beside it;
    // one over a 64-bit integer is carried as an I128, whose exact sum a 64-bit
    // one would wrap: a SUM reads it narrowed back, an AVG as it is
    // ([`crate::hir::HirAgg`]). A 128-bit argument sums as neither.
    let wide = arg.is_some_and(|c| WireAggFunc::NarrowSum.output_type(c.ty.tc).is_some());
    let (sum, avg) = match arg.map(|c| c.ty.tc) {
        Some(tc) if tc.is_float() => (WireAggFunc::FiniteSum, WireAggFunc::FiniteSum),
        _ if wide => (WireAggFunc::NarrowSum, WireAggFunc::WideSum),
        _ => (WireAggFunc::Sum, WireAggFunc::Sum),
    };
    let ops = match func {
        AggFunc::Count => (count, None),
        AggFunc::Min => (WireAggFunc::Min, None),
        AggFunc::Max => (WireAggFunc::Max, None),
        // A raw SUM is 0 over no non-null row: its count says whether there was one.
        // A BOOLEAN sums as its count of TRUEs, so BOOL_OR is SUM's columns,
        // and BOOL_AND, true while every counted row is, AVG's.
        AggFunc::Sum | AggFunc::BoolOr => (sum, (nullable || ungrouped).then_some(count)),
        AggFunc::Avg | AggFunc::BoolAnd => (avg, Some(count)),
    };
    // The engine sums a BOOLEAN; SQL's SUM and AVG take none, and a truth
    // aggregate takes nothing else.
    let sql_admits = |tc: TypeCode| match func {
        AggFunc::Sum | AggFunc::Avg => tc != TypeCode::Bool,
        AggFunc::BoolAnd | AggFunc::BoolOr => tc == TypeCode::Bool,
        AggFunc::Count | AggFunc::Min | AggFunc::Max => true,
    };
    if let Some(c) = arg
        && !(sql_admits(c.ty.tc) && ops.0.output_type(c.ty.tc).is_some())
    {
        return Err(GnitzSqlError::rejected(format!(
            "{}: not supported on {} column '{}'",
            agg_func_name(func).to_ascii_uppercase(),
            c.ty,
            c.name,
        )));
    }
    Ok(ops)
}

/// The raw reduce column `op` over `src` produces, as the engine declares it.
pub(crate) fn agg_col_def(op: WireAggFunc, src: Option<&ColumnDef>, ungrouped: bool) -> ColumnDef {
    let src_ty = src.map_or(ColType::of(TypeCode::I64), |c| c.ty);
    let tc = op.output_type(src_ty.tc).expect("agg_ops admitted this aggregate");
    let nullable = op.raw_output_nullable(src.is_some_and(|c| c.is_nullable), ungrouped);
    ColumnDef::new("_agg", src_ty.with_code(tc), nullable).hidden()
}

/// Hidden: the synthetic group key is a physical PK column but not a presentation
/// column, so `SELECT *` shows the grouping values and aggregates, not the hash.
pub(crate) fn group_pk_def() -> ColumnDef {
    let col = ReduceOutSlot::SYNTHETIC_KEY_COL;
    ColumnDef::new("_group_pk", col.type_code, col.nullable).hidden()
}

#[cfg(test)]
#[path = "tests/agg.rs"]
mod tests;
