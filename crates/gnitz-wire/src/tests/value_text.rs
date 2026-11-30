use super::*;

fn text(tc: TypeCode, native: u128) -> String {
    ValueText(ColType::of(tc), native).to_string()
}

#[test]
fn a_value_is_read_at_its_own_width_and_spelled_as_its_type() {
    assert_eq!(text(TypeCode::I8, 0xff), "-1");
    assert_eq!(text(TypeCode::U8, 0xff), "255");
    assert_eq!(text(TypeCode::I64, u64::MAX as u128), "-1");
    assert_eq!(text(TypeCode::Bool, 1), "true");
    assert_eq!(text(TypeCode::Bool, 0), "false");
    assert_eq!(text(TypeCode::I128, u128::MAX), "-1");
    assert_eq!(text(TypeCode::F32, 0.1f32.to_bits() as u128), "0.1");
    assert_eq!(text(TypeCode::F64, 1e-5f64.to_bits() as u128), "1e-5");
    assert_eq!(text(TypeCode::F64, f64::NAN.to_bits() as u128), "NaN");
    assert_eq!(text(TypeCode::Date, (-1i32) as u32 as u128), "1969-12-31");
    assert_eq!(
        ValueText(ColType::decimal(2), (-110i64) as u64 as u128).to_string(),
        "-1.10"
    );
}

#[test]
fn a_pk_violation_spells_each_key_column_from_its_opk_cell() {
    let mut pk = Vec::new();
    crate::push_opk(&mut pk, 8, crate::key_image(TypeCode::I64, (-3i64) as u128));
    crate::push_opk(&mut pk, 8, crate::key_image(TypeCode::Decimal, 125));
    let types = [ColType::of(TypeCode::I64), ColType::decimal(2)];
    assert_eq!(
        pk_violation("public", "t", "a, b", types, &pk, KeyClash::Committed).text,
        "duplicate key value violates unique constraint \"public_t_pkey\": Key (a, b)=(-3, 1.25) already exists"
    );
    assert_eq!(
        pk_violation("public", "t", "a, b", types, &pk, KeyClash::InBatch).text,
        "duplicate key value violates unique constraint \"public_t_pkey\": \
         Batch contains multiple rows with key (a, b)=(-3, 1.25)"
    );
}

/// `natives`, one per column of types `tcs`, as a key's OPK bytes.
fn opk(tcs: &[TypeCode], natives: &[u128]) -> Vec<u8> {
    let mut pk = Vec::new();
    for (&tc, &v) in tcs.iter().zip(natives) {
        crate::push_opk(&mut pk, tc.wire_stride(), crate::key_image(tc, v));
    }
    pk
}

fn key(tcs: &[TypeCode], natives: &[u128]) -> String {
    pk_text(tcs.iter().map(|&tc| ColType::of(tc)), &opk(tcs, natives))
}

/// Each PK column decodes at its own offset and width, signed and
/// wider-than-16-byte keys included.
#[test]
fn pk_text_renders_every_pk_column_from_its_opk_image() {
    for (tc, v, want) in [
        (TypeCode::I8, -5i128, "-5"),
        (TypeCode::I16, -300, "-300"),
        (TypeCode::I32, -70_000, "-70000"),
        (TypeCode::I64, i64::MIN as i128, "-9223372036854775808"),
        (TypeCode::U8, 200, "200"),
        (TypeCode::Bool, 1, "true"),
        (TypeCode::U64, u64::MAX as i128, "18446744073709551615"),
        (
            TypeCode::U128,
            u128::MAX as i128,
            "340282366920938463463374607431768211455",
        ),
        (TypeCode::I128, -1, "-1"),
        (TypeCode::I128, i128::MIN, "-170141183460469231731687303715884105728"),
    ] {
        assert_eq!(key(&[tc], &[v as u128]), want, "type {tc}");
    }
    assert_eq!(
        key(&[TypeCode::UUID], &[0x550e8400_e29b_41d4_a716_446655440000u128]),
        "550e8400-e29b-41d4-a716-446655440000",
        "a UUID renders from all 128 bits, not a truncated low word",
    );
    // 24-byte compound PK: every column read at its own offset.
    assert_eq!(key(&[TypeCode::U64; 3], &[7, 8, 9]), "7, 8, 9");
}

/// A calendar key renders as its date or timestamp, and a DECIMAL key at its
/// column's scale; a DECIMAL at scale 0 as its stored integer.
#[test]
fn pk_text_spells_a_typed_key_as_a_client_prints_it() {
    let day = crate::MICROS_PER_DAY;
    let tcs = [TypeCode::Date, TypeCode::Timestamp, TypeCode::Decimal];
    let pk = opk(
        &tcs,
        &[
            (-1i32) as u32 as u128,
            (19_723 * day + day / 2 + 500_000) as u64 as u128,
            (-110i64) as u64 as u128,
        ],
    );
    let typed = |scale| {
        tcs.map(|tc| ColType {
            tc,
            scale: if tc == TypeCode::Decimal { scale } else { 0 },
        })
    };
    assert_eq!(pk_text(typed(2), &pk), "1969-12-31, 2024-01-01 12:00:00.5, -1.10");
    assert_eq!(pk_text(typed(0), &pk), "1969-12-31, 2024-01-01 12:00:00.5, -110");
}
