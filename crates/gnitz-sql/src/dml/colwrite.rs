//! Column value encoding: SQL literal → one region cell, in the canonical region order.
//!
//! One encoder, [`write_value_cell`], writes both an INSERT cell and a SET
//! literal, so `300` means the same thing whichever verb writes it; and
//! [`not_null`] is the NOT NULL refusal both DML write paths give.

use crate::error::GnitzSqlError;
use crate::ir::{BExpr, BoundExpr};
use crate::literal::assign;
use gnitz_core::ZSetBatch;
use gnitz_wire::ColumnDef;

/// Write one literal into `cell`, one cell of its column's region, spilling a string into
/// `blob`. Dispatch is on the *column type*, never on the literal: `5` into a UUID column is
/// the decimal spelling.
pub(crate) fn write_value_cell(
    cell: &mut [u8],
    blob: &mut Vec<u8>,
    def: &ColumnDef,
    lit: &BoundExpr,
) -> Result<(), GnitzSqlError> {
    let tc = def.ty.tc;
    debug_assert_eq!(cell.len(), tc.wire_stride(), "one cell of the column");
    match (lit, tc) {
        // NULL is the one value every column type encodes alike: a zeroed cell
        // of the type's own stride, with the null bit set by the caller.
        (BExpr::LitNull, _) => cell.fill(0),
        // A string literal spells a BLOB as its bytes, as a comparison with a
        // BLOB column reads it.
        (BExpr::LitStr(s), tc) if tc.is_german_string() => {
            cell.copy_from_slice(&gnitz_wire::encode_german_string(s.as_bytes(), blob))
        }
        _ => cell.copy_from_slice(&native_value(lit, def)?.to_le_bytes()[..tc.wire_stride()]),
    }
    Ok(())
}

/// A literal as the native image of a column's cell, refused naming the column.
pub(crate) fn native_value(lit: &BoundExpr, def: &ColumnDef) -> Result<u128, GnitzSqlError> {
    assign(lit, def.ty).map_err(|m| GnitzSqlError::rejected(format!("column '{}': {m}", def.name)))
}

/// Refuse a NULL in a NOT NULL payload column of `rows`, as [`not_null`] does.
pub(crate) fn check_not_null(rows: &ZSetBatch) -> Result<(), GnitzSqlError> {
    let layout = rows.schema().layout();
    match rows.view().null_slots() & !layout.nullable_payload_slots() {
        0 => Ok(()),
        breach => Err(not_null(
            &rows.schema().columns()[layout.payload_col_idx(breach.trailing_zeros() as usize)],
        )),
    }
}

/// The refusal of a NULL into NOT NULL column `col`.
///
/// Both DML write paths refuse here rather than leaning on the server's check of
/// each row it is sent, because neither row reaches the server in time: `ON
/// CONFLICT DO UPDATE` reads its incoming VALUES batch to build the merged row
/// and never pushes it, and a transaction's buffered row is read back by later
/// statements long before COMMIT sends it. Either reader is a program that believes the
/// column's NOT NULL flag over its null bit, so it would take the filler zero for
/// a real value.
pub(crate) fn not_null(col: &ColumnDef) -> GnitzSqlError {
    GnitzSqlError::rejected(format!("NULL value in column '{}' violates NOT NULL", col.name))
}

#[cfg(test)]
#[path = "tests/colwrite.rs"]
mod tests;
