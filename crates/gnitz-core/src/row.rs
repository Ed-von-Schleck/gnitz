//! A batch's rows read as typed values: [`ZSetBatch::rows`], and the
//! [`Value`] each cell decodes to.
//!
//! A row is addressed by its visible columns only, by name or by position among
//! them. A cell reads as the Rust type of its column's own type and no other: a
//! value never widens, narrows or converts on the way out, so an `INT` column
//! reads as `i32` and not as `i64`. [`Option`] reads a NULL; any other type
//! refuses one.

use std::fmt;
use std::str::Utf8Error;

use gnitz_expr::ColumnLocator;
use gnitz_wire::{
    ColType, TypeCode, VALUE_TEXT_MAX, german_string_content, write_date, write_decimal, write_timestamp, write_uuid,
};
use gnitz_zset::repr::MemBatch;

use crate::{Schema, ZSetBatch};

impl ZSetBatch {
    /// The rows, in batch order.
    pub fn rows(&self) -> impl ExactSizeIterator<Item = Row<'_>> {
        let (schema, rows) = (&**self.schema(), self.view());
        (0..self.len()).map(move |row| Row { schema, rows, row })
    }
}

/// One row of a [`ZSetBatch`]: its weight, and its visible columns' values.
#[derive(Clone, Copy)]
pub struct Row<'a> {
    schema: &'a Schema,
    rows: MemBatch<'a>,
    row: usize,
}

impl<'a> Row<'a> {
    /// How many copies of this row the batch holds; negative for a removed copy
    /// in a delta.
    pub fn weight(&self) -> i64 {
        self.rows.get_weight(self.row)
    }

    /// The value of visible column `col`, a name or a position among the
    /// visible columns, as a `T`. A name two visible columns share reads the
    /// later one. A `&str` or `&[u8]` borrows from the batch.
    ///
    /// ```ignore
    /// let total: i64 = row.get("total")?;
    /// let note: Option<&str> = row.get(2)?;
    /// ```
    pub fn get<T: FromValue<'a>>(&self, col: impl ColumnIndex) -> Result<T, ValueError> {
        let ci = col.column(self.schema)?;
        let def = &self.schema.columns()[ci];
        let column = || def.name.to_string();
        let value = decode(&self.rows, self.schema.layout().locate(ci), def.ty, self.row)
            .map_err(|_| ValueError::NotUtf8 { column: column() })?;
        let null = value == Value::Null;
        T::from_value(value).ok_or_else(|| {
            if null {
                ValueError::Null { column: column() }
            } else {
                ValueError::Mismatch {
                    column: column(),
                    column_type: def.ty,
                    wanted: std::any::type_name::<T>(),
                }
            }
        })
    }
}

/// The cell at `loc` in `row`; `Err` for a STRING that is not UTF-8.
fn decode<'a>(rows: &MemBatch<'a>, loc: ColumnLocator, ty: ColType, row: usize) -> Result<Value<'a>, Utf8Error> {
    if loc.is_null(rows, row) {
        return Ok(Value::Null);
    }
    if ty.tc.is_german_string() {
        // Read through the view's own accessors, so the content borrows from
        // the batch rather than from `rows`.
        let slot = loc.payload_slot().expect("a STRING/BLOB column is a payload column");
        let content = german_string_content(&rows.col_data(slot).as_chunks().0[row], rows.blob());
        return Ok(match ty.tc {
            TypeCode::String => Value::String(std::str::from_utf8(content)?),
            _ => Value::Blob(content),
        });
    }
    let v = loc.native_u128(rows, row);
    // Each truncating cast is exact: `v` is a value of the column's own type,
    // zero-extended.
    Ok(match ty.tc {
        TypeCode::Bool => Value::Bool(v != 0),
        TypeCode::I8 => Value::I8(v as i8),
        TypeCode::I16 => Value::I16(v as i16),
        TypeCode::I32 => Value::I32(v as i32),
        TypeCode::I64 => Value::I64(v as i64),
        TypeCode::I128 => Value::I128(v as i128),
        TypeCode::U8 => Value::U8(v as u8),
        TypeCode::U16 => Value::U16(v as u16),
        TypeCode::U32 => Value::U32(v as u32),
        TypeCode::U64 => Value::U64(v as u64),
        TypeCode::U128 => Value::U128(v),
        TypeCode::F32 => Value::F32(f32::from_bits(v as u32)),
        TypeCode::F64 => Value::F64(f64::from_bits(v as u64)),
        TypeCode::Date => Value::Date(Date(v as i32)),
        TypeCode::Timestamp => Value::Timestamp(Timestamp(v as i64)),
        TypeCode::Decimal => Value::Decimal(Decimal { value: v as i64, scale: ty.scale }),
        TypeCode::UUID => Value::Uuid(Uuid(v)),
        TypeCode::String | TypeCode::Blob => unreachable!("read above"),
    })
}

/// A column a [`Row`] is read by: a name (`&str`, `String`) or a position among
/// the visible columns (`usize`).
pub trait ColumnIndex: sealed::Sealed {
    /// The column's index in `schema`.
    #[doc(hidden)]
    fn column(&self, schema: &Schema) -> Result<usize, ValueError>;
}

mod sealed {
    pub trait Sealed {}
    impl Sealed for usize {}
    impl Sealed for str {}
    impl Sealed for String {}
    impl<T: Sealed + ?Sized> Sealed for &T {}
}

impl ColumnIndex for usize {
    fn column(&self, schema: &Schema) -> Result<usize, ValueError> {
        schema
            .visible_columns()
            .nth(*self)
            .map(|(ci, _)| ci)
            .ok_or(ValueError::NoSuchPosition(*self))
    }
}

impl ColumnIndex for str {
    fn column(&self, schema: &Schema) -> Result<usize, ValueError> {
        schema
            .visible_columns()
            .rfind(|(_, c)| &*c.name == self)
            .map(|(ci, _)| ci)
            .ok_or_else(|| ValueError::NoSuchName(self.to_string()))
    }
}

impl ColumnIndex for String {
    fn column(&self, schema: &Schema) -> Result<usize, ValueError> {
        self.as_str().column(schema)
    }
}

impl<T: ColumnIndex + ?Sized> ColumnIndex for &T {
    fn column(&self, schema: &Schema) -> Result<usize, ValueError> {
        (**self).column(schema)
    }
}

/// Why a [`Row::get`] read no value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ValueError {
    /// No visible column has this name.
    NoSuchName(String),
    /// The row has no visible column at this position.
    NoSuchPosition(usize),
    /// The cell is NULL, read as a type that holds none; read an `Option`.
    Null { column: String },
    /// The column's type is not the one the cell was read as.
    Mismatch {
        column: String,
        column_type: ColType,
        wanted: &'static str,
    },
    /// A STRING cell that is not UTF-8.
    NotUtf8 { column: String },
}

impl fmt::Display for ValueError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ValueError::NoSuchName(name) => write!(f, "no column named '{name}'"),
            ValueError::NoSuchPosition(pos) => write!(f, "no column at position {pos}"),
            ValueError::Null { column } => write!(f, "column '{column}' is NULL; read it as an Option"),
            ValueError::Mismatch { column, column_type, wanted } => {
                write!(f, "column '{column}' is {column_type}, not readable as {wanted}")
            }
            ValueError::NotUtf8 { column } => write!(f, "column '{column}' holds a string that is not UTF-8"),
        }
    }
}

impl std::error::Error for ValueError {}

/// One cell, in the Rust type of its column's type.
#[derive(Debug, Clone, PartialEq)]
pub enum Value<'a> {
    Null,
    Bool(bool),
    I8(i8),
    I16(i16),
    I32(i32),
    I64(i64),
    I128(i128),
    U8(u8),
    U16(u16),
    U32(u32),
    U64(u64),
    U128(u128),
    F32(f32),
    F64(f64),
    String(&'a str),
    Blob(&'a [u8]),
    Date(Date),
    Timestamp(Timestamp),
    Decimal(Decimal),
    Uuid(Uuid),
}

/// A DATE: days since 1970-01-01.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Date(pub i32);

/// A TIMESTAMP: microseconds since 1970-01-01T00:00:00, with no time zone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Timestamp(pub i64);

/// A DECIMAL: `value` is the number times `10^scale`, and `scale` the
/// column's. Equality compares the two fields, so `1.0` at scale 1 and `1.00`
/// at scale 2 differ.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Decimal {
    pub value: i64,
    pub scale: u8,
}

/// A UUID, its 16 bytes as one integer whose most significant byte is the
/// first one written.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Uuid(pub u128);

// Each prints as the server's cast to TEXT spells it.
impl fmt::Display for Date {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(write_date(self.0 as i64, &mut [0; VALUE_TEXT_MAX]))
    }
}

impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(write_timestamp(self.0, &mut [0; VALUE_TEXT_MAX]))
    }
}

impl fmt::Display for Decimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(write_decimal(self.value, self.scale, &mut [0; VALUE_TEXT_MAX]))
    }
}

impl fmt::Display for Uuid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(write_uuid(self.0, &mut [0; VALUE_TEXT_MAX]))
    }
}

/// A Rust type a cell reads as, through [`Row::get`].
pub trait FromValue<'a>: Sized {
    /// `value` as this type, or `None` if it is not one.
    fn from_value(value: Value<'a>) -> Option<Self>;
}

impl<'a> FromValue<'a> for Value<'a> {
    fn from_value(value: Value<'a>) -> Option<Self> {
        Some(value)
    }
}

impl<'a, T: FromValue<'a>> FromValue<'a> for Option<T> {
    fn from_value(value: Value<'a>) -> Option<Self> {
        match value {
            Value::Null => Some(None),
            value => T::from_value(value).map(Some),
        }
    }
}

/// `ty` reads a `Value::variant`, converted by `conv`.
macro_rules! from_value {
    ($($ty:ty => $variant:ident $(($conv:path))?),* $(,)?) => {$(
        impl<'a> FromValue<'a> for $ty {
            fn from_value(value: Value<'a>) -> Option<Self> {
                match value {
                    Value::$variant(v) => Some($($conv)?(v)),
                    _ => None,
                }
            }
        }
    )*};
}

from_value! {
    bool => Bool,
    i8 => I8,
    i16 => I16,
    i32 => I32,
    i64 => I64,
    i128 => I128,
    u8 => U8,
    u16 => U16,
    u32 => U32,
    u64 => U64,
    u128 => U128,
    f32 => F32,
    f64 => F64,
    &'a str => String,
    String => String(ToOwned::to_owned),
    &'a [u8] => Blob,
    Vec<u8> => Blob(ToOwned::to_owned),
    Date => Date,
    Timestamp => Timestamp,
    Decimal => Decimal,
    Uuid => Uuid,
}

#[cfg(test)]
#[path = "tests/row.rs"]
mod tests;
