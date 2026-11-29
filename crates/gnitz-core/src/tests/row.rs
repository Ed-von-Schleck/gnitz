use super::*;
use crate::test_support::{decode_wal_block, encode_wal_block};
use gnitz_wire::ColumnDef;
use std::sync::Arc;

/// A STRING long enough to live on the heap rather than in its cell.
const LONG: &str = "a string past the twelve bytes a cell holds inline";

/// A signed PK and one column of every type, then a nullable column, a hidden
/// one, and a NOT NULL integer after it.
fn every_type() -> Arc<Schema> {
    let col = |name: &str, ty: ColType| ColumnDef::new(name, ty, false);
    let columns = vec![
        col("pk", TypeCode::I64.into()),
        col("bool", TypeCode::Bool.into()),
        col("i8", TypeCode::I8.into()),
        col("i16", TypeCode::I16.into()),
        col("i32", TypeCode::I32.into()),
        col("i64", TypeCode::I64.into()),
        col("i128", TypeCode::I128.into()),
        col("u8", TypeCode::U8.into()),
        col("u16", TypeCode::U16.into()),
        col("u32", TypeCode::U32.into()),
        col("u64", TypeCode::U64.into()),
        col("u128", TypeCode::U128.into()),
        col("f32", TypeCode::F32.into()),
        col("f64", TypeCode::F64.into()),
        col("short", TypeCode::String.into()),
        col("long", TypeCode::String.into()),
        col("blob", TypeCode::Blob.into()),
        col("date", TypeCode::Date.into()),
        col("ts", TypeCode::Timestamp.into()),
        col("dec", ColType::decimal(2)),
        col("uuid", TypeCode::UUID.into()),
        ColumnDef::new("maybe", TypeCode::I64, true),
        col("secret", TypeCode::I64.into()).hidden(),
        col("last", TypeCode::I64.into()),
    ];
    Arc::new(Schema::from_parts(columns, &[0]).unwrap())
}

/// One row of [`every_type`] at weight -2: negative values wherever a type
/// has them, and `maybe` NULL.
fn one_row(schema: &Arc<Schema>) -> ZSetBatch {
    let mut batch = ZSetBatch::new(schema);
    batch
        .builder()
        .begin_row((-7i64) as u128, -2)
        .put_int(1)
        .put_int((-8i8) as u128)
        .put_int((-16i16) as u128)
        .put_int((-32i32) as u128)
        .put_int((-64i64) as u128)
        .put_int((-128i128) as u128)
        .put_int(u8::MAX as u128)
        .put_int(u16::MAX as u128)
        .put_int(u32::MAX as u128)
        .put_int(u64::MAX as u128)
        .put_int(u128::MAX)
        .put_float(1.5)
        .put_float(-2.25)
        .put_string("ann")
        .put_string(LONG)
        .put_blob(&[0, 255, 7])
        .put_int((-1i64) as u128)
        .put_int(86_400_000_001)
        .put_int((-1234i64) as u128)
        .put_int(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef)
        .put_null()
        .put_int(42)
        .put_int(99);
    batch
}

/// Every type reads as its own Rust type, from a batch built in memory and
/// from the same rows decoded off the wire.
#[test]
fn every_type_reads_as_its_own() {
    let schema = every_type();
    let built = one_row(&schema);
    let received = decode_wal_block(&encode_wal_block(&built), &schema).unwrap();
    for batch in [&built, &received] {
        let rows: Vec<Row<'_>> = batch.rows().collect();
        let [row] = rows[..] else { panic!("one row") };
        assert_eq!(row.weight(), -2);
        assert_eq!(row.get::<i64>("pk"), Ok(-7));
        assert_eq!(row.get::<bool>("bool"), Ok(true));
        assert_eq!(row.get::<i8>("i8"), Ok(-8));
        assert_eq!(row.get::<i16>("i16"), Ok(-16));
        assert_eq!(row.get::<i32>("i32"), Ok(-32));
        assert_eq!(row.get::<i64>("i64"), Ok(-64));
        assert_eq!(row.get::<i128>("i128"), Ok(-128));
        assert_eq!(row.get::<u8>("u8"), Ok(u8::MAX));
        assert_eq!(row.get::<u16>("u16"), Ok(u16::MAX));
        assert_eq!(row.get::<u32>("u32"), Ok(u32::MAX));
        assert_eq!(row.get::<u64>("u64"), Ok(u64::MAX));
        assert_eq!(row.get::<u128>("u128"), Ok(u128::MAX));
        assert_eq!(row.get::<f32>("f32"), Ok(1.5));
        assert_eq!(row.get::<f64>("f64"), Ok(-2.25));
        assert_eq!(row.get::<String>("short").as_deref(), Ok("ann"));
        assert_eq!(row.get::<&str>("long"), Ok(LONG));
        assert_eq!(row.get::<Vec<u8>>("blob"), Ok(vec![0, 255, 7]));
        assert_eq!(row.get::<&[u8]>("blob"), Ok(&[0, 255, 7][..]));
        assert_eq!(row.get::<Date>("date"), Ok(Date(-1)));
        assert_eq!(row.get::<Timestamp>("ts"), Ok(Timestamp(86_400_000_001)));
        assert_eq!(row.get::<Decimal>("dec"), Ok(Decimal { value: -1234, scale: 2 }));
        assert_eq!(
            row.get::<Uuid>("uuid"),
            Ok(Uuid(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef))
        );
        assert_eq!(row.get::<Option<i64>>("maybe"), Ok(None));
        assert_eq!(row.get::<Option<i64>>("last"), Ok(Some(99)));
        assert_eq!(row.get::<Value<'_>>("maybe"), Ok(Value::Null));
    }
}

/// A borrowed cell outlives the row it was read from: it borrows the batch.
#[test]
fn borrows_outlive_the_row() {
    let schema = every_type();
    let batch = one_row(&schema);
    let long: Vec<&str> = batch.rows().map(|row| row.get("long").unwrap()).collect();
    assert_eq!(long, [LONG]);
}

/// A position counts visible columns only, and a hidden column has no name.
#[test]
fn hidden_columns_are_unaddressable() {
    let schema = every_type();
    let batch = one_row(&schema);
    let row = batch.rows().next().unwrap();
    assert_eq!(row.get::<i64>(0), Ok(-7));
    assert_eq!(row.get::<i64>(22), Ok(99), "`last` follows the hidden column");
    assert_eq!(row.get::<i64>(23), Err(ValueError::NoSuchPosition(23)));
    assert_eq!(row.get::<i64>("secret"), Err(ValueError::NoSuchName("secret".into())));
    let name = String::from("last");
    assert_eq!(row.get::<i64>(&name), Ok(99));
}

/// A cell reads only as its own type: no widening, no conversion, no NULL
/// into a type that holds none.
#[test]
fn refusals() {
    let schema = every_type();
    let batch = one_row(&schema);
    let row = batch.rows().next().unwrap();
    let mismatch = row.get::<i64>("i32").unwrap_err();
    assert_eq!(
        mismatch,
        ValueError::Mismatch {
            column: "i32".into(),
            column_type: TypeCode::I32.into(),
            wanted: "i64",
        }
    );
    assert_eq!(mismatch.to_string(), "column 'i32' is INT, not readable as i64");
    assert!(row.get::<i64>("dec").is_err(), "a DECIMAL is not its scaled integer");
    assert!(row.get::<String>("blob").is_err());
    assert!(
        row.get::<Option<i32>>("i64").is_err(),
        "an Option reads only its own type too"
    );
    assert_eq!(
        row.get::<i64>("maybe"),
        Err(ValueError::Null { column: "maybe".into() })
    );
}

/// Each prints as the server spells it.
#[test]
fn display() {
    assert_eq!(Date(-1).to_string(), "1969-12-31");
    assert_eq!(Timestamp(86_400_000_001).to_string(), "1970-01-02 00:00:00.000001");
    assert_eq!(Decimal { value: -1234, scale: 2 }.to_string(), "-12.34");
    assert_eq!(
        Uuid(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef).to_string(),
        "01234567-89ab-cdef-0123-456789abcdef"
    );
}
