use super::*;

/// COUNT is always I64, and MIN/MAX select an existing row, so they keep the
/// source type. A SUM needs a scalar register, a calendar value does not add,
/// and a truth value adds as 0 or 1.
#[test]
fn output_type_is_count_i64_min_max_identity_and_sum_widening() {
    use TypeCode::*;
    for &tc in TypeCode::ALL {
        assert_eq!(AggFunc::Count.output_type(tc), Some(I64), "{tc}");
        assert_eq!(AggFunc::Min.output_type(tc), Some(tc), "{tc}");
        assert_eq!(AggFunc::Max.output_type(tc), Some(tc), "{tc}");
    }
    for (src, want) in [
        (F64, Some(F64)),
        (I32, Some(I64)),
        (F32, Some(F64)),
        // The i64 accumulator's bit pattern is the correct unsigned sum, so a
        // downstream unsigned compare re-seeds right.
        (U64, Some(U64)),
        (Decimal, Some(Decimal)),
        (Bool, Some(I64)),
        (String, None),
        (Blob, None),
        (U128, None),
        (Date, None),
        (Timestamp, None),
    ] {
        assert_eq!(AggFunc::Sum.output_type(src), want, "SUM over {src}");
    }
    // A float's infinity counts are I64 and its finite sum F64; nothing else
    // has an infinity.
    for &tc in TypeCode::ALL {
        let want = tc.is_float().then_some(I64);
        for f in [AggFunc::CountPosInf, AggFunc::CountNegInf] {
            assert_eq!(f.output_type(tc), want, "{f:?} over {tc}");
        }
        assert_eq!(
            AggFunc::FiniteSum.output_type(tc),
            tc.is_float().then_some(F64),
            "FiniteSum over {tc}"
        );
    }
}

/// An exact sum is over every column SUM adds as a 64-bit integer, which it
/// carries as an I128; narrowed, it is SUM's type.
#[test]
fn wide_sum_covers_every_64_bit_integer_sum() {
    for &tc in TypeCode::ALL {
        let sum = AggFunc::Sum
            .output_type(tc)
            .filter(|_| !tc.is_float() && tc.wire_stride() == 8);
        assert_eq!(AggFunc::NarrowSum.output_type(tc), sum, "NarrowSum over {tc}");
        if sum.is_some() {
            assert_eq!(
                AggFunc::WideSum.output_type(tc),
                Some(TypeCode::I128),
                "WideSum over {tc}"
            );
        }
    }
}

/// A partial's merge aggregate keeps the partial's type.
#[test]
fn agg_merge_preserves_output_type() {
    for &f in AggFunc::ALL {
        let merge = f.merge_op();
        for &tc in TypeCode::ALL {
            let Some(out) = f.output_type(tc) else {
                continue;
            };
            assert_eq!(merge.output_type(out), Some(out), "{f:?} over {tc:?}");
        }
    }
}

/// A count and a SUM never render NULL; MIN/MAX do over a nullable source or
/// with no group, and a narrowed sum wherever its type holds no sum.
#[test]
fn raw_output_nullable_matches_emit_semantics() {
    for &f in AggFunc::ALL {
        let extreme = matches!(f, AggFunc::Min | AggFunc::Max);
        for (nullable, ungrouped) in [(false, false), (true, false), (false, true), (true, true)] {
            assert_eq!(
                f.raw_output_nullable(nullable, ungrouped),
                f == AggFunc::NarrowSum || extreme && (nullable || ungrouped),
                "{f:?} nullable {nullable} ungrouped {ungrouped}"
            );
        }
    }
}
