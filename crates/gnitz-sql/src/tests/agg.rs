use super::*;
use crate::test_support::{col, ncol, rejected};
use WireAggFunc as W;

/// An aggregate's physical ops: a count over a NOT NULL argument counts rows, a
/// count companion rides exactly where null-ness needs one, a float SUM or AVG
/// sums the finite values, and a truth aggregate sums its BOOLEAN. Only SUM,
/// AVG and the truth aggregates are refused a type — SUM and AVG take no
/// BOOLEAN, a truth aggregate nothing else; MIN, MAX and COUNT select or count
/// a row of any.
#[test]
fn agg_ops_picks_the_value_op_and_the_count_its_nullness_needs() {
    use AggFunc::*;
    let nullable = ncol("x", TypeCode::I64);
    let not_null = col("y", TypeCode::I64);
    let narrow = col("z", TypeCode::I32);
    let float = col("f", TypeCode::F32);
    let (blob, uuid, string) = (
        ncol("b", TypeCode::Blob),
        col("u", TypeCode::UUID),
        col("s", TypeCode::String),
    );
    let (truth, maybe) = (col("t", TypeCode::Bool), ncol("m", TypeCode::Bool));
    let huge = col("h", TypeCode::I128);
    for (func, arg, ungrouped, want) in [
        (Count, None, false, (W::Count, None)),
        (Count, Some(&nullable), false, (W::CountNonNull, None)),
        (Count, Some(&not_null), false, (W::Count, None)),
        (Count, Some(&blob), false, (W::CountNonNull, None)),
        // A sum over a 64-bit integer is carried wide: a SUM reads it
        // narrowed, an AVG as it is.
        (Avg, Some(&not_null), false, (W::WideSum, Some(W::Count))),
        (Avg, Some(&nullable), false, (W::WideSum, Some(W::CountNonNull))),
        (Sum, Some(&nullable), false, (W::NarrowSum, Some(W::CountNonNull))),
        (Sum, Some(&not_null), false, (W::NarrowSum, None)),
        (Sum, Some(&not_null), true, (W::NarrowSum, Some(W::Count))),
        (Sum, Some(&nullable), true, (W::NarrowSum, Some(W::CountNonNull))),
        (Sum, Some(&narrow), false, (W::Sum, None)),
        (Avg, Some(&narrow), false, (W::Sum, Some(W::Count))),
        (Sum, Some(&float), false, (W::FiniteSum, None)),
        (Avg, Some(&float), false, (W::FiniteSum, Some(W::Count))),
        (Min, Some(&float), false, (W::Min, None)),
        (Min, Some(&not_null), true, (W::Min, None)),
        (Min, Some(&string), false, (W::Min, None)),
        (Max, Some(&uuid), false, (W::Max, None)),
        (Max, Some(&blob), false, (W::Max, None)),
        (BoolOr, Some(&truth), false, (W::Sum, None)),
        (BoolOr, Some(&truth), true, (W::Sum, Some(W::Count))),
        (BoolOr, Some(&maybe), false, (W::Sum, Some(W::CountNonNull))),
        (BoolAnd, Some(&truth), false, (W::Sum, Some(W::Count))),
        (BoolAnd, Some(&maybe), false, (W::Sum, Some(W::CountNonNull))),
    ] {
        assert_eq!(agg_ops(func, arg, ungrouped).unwrap(), want, "{func:?}({arg:?})");
    }
    for (func, arg, want) in [
        (Sum, &blob, "SUM: not supported on BLOB column 'b'"),
        (Avg, &uuid, "AVG: not supported on UUID column 'u'"),
        (Sum, &string, "SUM: not supported on TEXT column 's'"),
        (Sum, &truth, "SUM: not supported on BOOLEAN column 't'"),
        (Avg, &maybe, "AVG: not supported on BOOLEAN column 'm'"),
        (Sum, &huge, "SUM: not supported on HUGEINT column 'h'"),
        (Avg, &huge, "AVG: not supported on HUGEINT column 'h'"),
        (BoolAnd, &not_null, "BOOL_AND: not supported on BIGINT column 'y'"),
        (BoolOr, &float, "BOOL_OR: not supported on FLOAT column 'f'"),
    ] {
        assert_eq!(rejected(agg_ops(func, Some(arg), false)), want);
    }
}

/// The raw reduce column carries a DECIMAL argument's scale.
#[test]
fn a_decimal_aggregate_keeps_its_arguments_scale() {
    let price = ncol("price", ColType::decimal(2));
    for op in [W::Sum, W::Min, W::Max] {
        assert_eq!(agg_col_def(op, Some(&price), false).ty, ColType::decimal(2), "{op:?}");
    }
}
