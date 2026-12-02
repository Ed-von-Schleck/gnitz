//! The parameters an operator carries on both wire paths, a circuit node and a
//! `ReadSpec` sink: the aggregate functions and the typing rules both sides read,
//! a grouped aggregation, the computed projection, the ORDER BY key, and the
//! LIMIT/OFFSET weight slots, whose cut client and engine compute alike. A layout
//! here is stored inside a `CIRCUIT_TAB` cell, so changing it bumps
//! `CIRCUIT_VERSION`, which moves `WIRE_VERSION` through `SYS_SCHEMA_DIGEST`.

use crate::codec::{Reader, Wire, Writer};
use crate::{MAX_COLUMNS, TypeCode};

wire_enum! {
    /// Aggregate function discriminant. The values are durable catalog state and
    /// a wire value, both inside an [`AggDescriptor`].
    pub enum AggFunc: u8 {
        Count = 1,
        Sum = 2,
        Min = 3,
        Max = 4,
        CountNonNull = 5,
        /// COUNT of the rows whose float value is +inf or NaN.
        CountPosInf = 6,
        /// COUNT of the rows whose float value is -inf or NaN.
        CountNegInf = 7,
        /// SUM of the finite values of a float column: an infinity or a NaN,
        /// once added, would outlast its retraction, so `CountPosInf` and
        /// `CountNegInf` carry them instead.
        FiniteSum = 8,
        /// The sum of a column stored as a 64-bit integer — a DECIMAL's raw
        /// integers, at its storage scale — as an I128: the sum a 64-bit `Sum`
        /// wraps, exact while a group's rows, counted by weight, number fewer
        /// than `2^63`. Over its own I128 output it merges as itself.
        WideSum = 9,
        /// The [`AggFunc::WideSum`] right before it in one list, as the
        /// column's type holds it: NULL where it holds none. Derived from it as
        /// a reduce emits a row, so it folds and merges nothing of its own.
        NarrowSum = 10,
    }
}

impl AggFunc {
    /// True iff `Agg(A + B) == Agg(A) + Agg(B)`: a delta folds with no history
    /// replay, and the value over no rows is `0`.
    const fn is_linear(self) -> bool {
        match self {
            AggFunc::Count
            | AggFunc::CountNonNull
            | AggFunc::CountPosInf
            | AggFunc::CountNegInf
            | AggFunc::Sum
            | AggFunc::FiniteSum
            | AggFunc::WideSum
            | AggFunc::NarrowSum => true,
            AggFunc::Min | AggFunc::Max => false,
        }
    }

    /// The op a reduce folds this aggregate's own output with: linear partials add,
    /// extremes compete.
    pub const fn merge_op(self) -> AggFunc {
        match self {
            // An I128 sum adds as one; a narrowed one is derived again.
            AggFunc::WideSum | AggFunc::NarrowSum => self,
            _ if self.is_linear() => AggFunc::Sum,
            _ => self,
        }
    }

    /// True iff a reduce's raw output column for this aggregate can hold NULL.
    pub const fn raw_output_nullable(self, src_nullable: bool, ungrouped: bool) -> bool {
        matches!(self, AggFunc::NarrowSum) || (!self.is_linear() && (src_nullable || ungrouped))
    }

    /// Output type code of this aggregate over a source column of type `src_tc`,
    /// or `None` when that type does not admit it — the one rule both the
    /// planner's declared schema and the engine's emitted batch read.
    ///
    /// A sum is typed at 8 bytes: a float's is an F64, a DECIMAL's its own
    /// type, a U64's a U64 — the wrapping i64 accumulator's bits are the true
    /// sum mod 2^64 — and every other integer's an I64.
    pub const fn output_type(self, src_tc: TypeCode) -> Option<TypeCode> {
        match self {
            AggFunc::Count | AggFunc::CountNonNull => Some(TypeCode::I64),
            AggFunc::CountPosInf | AggFunc::CountNegInf if src_tc.is_float() => Some(TypeCode::I64),
            AggFunc::FiniteSum if src_tc.is_float() => Some(TypeCode::F64),
            AggFunc::CountPosInf | AggFunc::CountNegInf | AggFunc::FiniteSum => None,
            // Adding two calendar values is meaningless; a truth value adds as
            // 0 or 1, so a sum of them counts the TRUEs.
            AggFunc::Sum => match src_tc {
                TypeCode::F32 | TypeCode::F64 => Some(TypeCode::F64),
                TypeCode::U64 | TypeCode::Decimal => Some(src_tc),
                TypeCode::Bool
                | TypeCode::I8
                | TypeCode::U8
                | TypeCode::I16
                | TypeCode::U16
                | TypeCode::I32
                | TypeCode::U32
                | TypeCode::I64 => Some(TypeCode::I64),
                TypeCode::Date
                | TypeCode::Timestamp
                | TypeCode::U128
                | TypeCode::UUID
                | TypeCode::I128
                | TypeCode::String
                | TypeCode::Blob => None,
            },
            // An exact sum over a column stored as a 64-bit integer, or over
            // its own I128 output; narrowed, the column's own type.
            AggFunc::WideSum if matches!(src_tc, TypeCode::I128) => Some(TypeCode::I128),
            AggFunc::WideSum | AggFunc::NarrowSum => match AggFunc::Sum.output_type(src_tc) {
                Some(tc) if !src_tc.is_float() && src_tc.wire_stride() == 8 => Some(match self {
                    AggFunc::NarrowSum => tc,
                    _ => TypeCode::I128,
                }),
                _ => None,
            },
            AggFunc::Min | AggFunc::Max => Some(src_tc),
        }
    }
}

/// One aggregate of a reduce: which function, over which column of the reduce's
/// input. Carries no column *type* — that is `schema.columns[col_idx]`, which
/// every consumer already holds. Travels inside a [`GroupAggs`] and an
/// [`crate::OpNode::Window`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AggDescriptor {
    pub col_idx: u32,
    pub agg_op: AggFunc,
}

impl AggDescriptor {
    /// COUNT(*), which reads no column: column 0 is a placeholder.
    pub const COUNT_STAR: AggDescriptor = AggDescriptor::of(AggFunc::Count, 0);

    /// `agg_op` over column `col_idx`.
    pub const fn of(agg_op: AggFunc, col_idx: u32) -> AggDescriptor {
        AggDescriptor { col_idx, agg_op }
    }
}

/// The function, then its column.
impl Wire for AggDescriptor {
    fn write(&self, w: &mut Writer) {
        w.put(&self.agg_op).u32(self.col_idx);
    }
    fn read(r: &mut Reader) -> Result<Self, String> {
        Ok(AggDescriptor { agg_op: r.get()?, col_idx: r.u32()? })
    }
}

/// A grouped aggregation over an input: the columns it groups by, then the
/// aggregates of each group. The one carrier of both a `Reduce` node and a
/// `ReadSpec` fold sink, so the reduce and the ad-hoc fold consume the same
/// parameters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupAggs {
    pub group_cols: Vec<u32>,
    pub aggs: Vec<AggDescriptor>,
}

impl GroupAggs {
    /// Every input column the aggregation reads: its group columns, then each
    /// aggregate's.
    pub fn cols(&self) -> impl Iterator<Item = u32> {
        let aggs = self.aggs.iter().map(|a| a.col_idx);
        self.group_cols.iter().copied().chain(aggs)
    }
}

/// The group columns, then the aggregates.
impl Wire for GroupAggs {
    fn write(&self, w: &mut Writer) {
        w.list(&self.group_cols).list(&self.aggs);
    }
    fn read(r: &mut Reader) -> Result<Self, String> {
        Ok(GroupAggs {
            group_cols: col_list(r)?,
            aggs: r.list("aggregate list", MAX_COLUMNS)?,
        })
    }
}

/// A compiled expression program and the payload slots it writes, as
/// `(type_code, nullable)` in output order; the PK region is inherited verbatim.
/// The declarations travel because a computed slot has no source column the
/// engine could derive its type from; a pure column copy declares its slots too.
/// One type on both wire paths — a circuit's `Map` and a `ReadSpec` fold's
/// pre-map are the same device.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ComputeMap {
    pub program: Vec<u8>,
    pub out_cols: Vec<(TypeCode, bool)>,
}

/// The declared payload slots, then the program.
impl Wire for ComputeMap {
    fn write(&self, w: &mut Writer) {
        w.list(&self.out_cols).bytes32(&self.program);
    }
    fn read(r: &mut Reader) -> Result<Self, String> {
        let out_cols = r.list("compute map", MAX_COLUMNS)?;
        Ok(ComputeMap { program: r.bytes32()?.to_vec(), out_cols })
    }
}

/// ORDER BY keys apply in sequence; a spec carries at most this many.
pub const MAX_ORDER_KEYS: usize = 16;

/// One ORDER BY key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderKey {
    /// A full reply-schema column index (not a dense payload index).
    pub col: u32,
    pub desc: bool,
    pub nulls_first: bool,
}

const ORDER_DESC: u8 = 1 << 0;
const ORDER_NULLS_FIRST: u8 = 1 << 1;

/// The column, then a flag byte; an unknown flag bit is a refusal.
impl Wire for OrderKey {
    fn write(&self, w: &mut Writer) {
        let mut flags = 0u8;
        if self.desc {
            flags |= ORDER_DESC;
        }
        if self.nulls_first {
            flags |= ORDER_NULLS_FIRST;
        }
        w.u32(self.col).u8(flags);
    }

    fn read(r: &mut Reader) -> Result<Self, String> {
        let col = r.u32()?;
        let flags = r.flags(ORDER_DESC | ORDER_NULLS_FIRST)?;
        Ok(OrderKey {
            col,
            desc: flags & ORDER_DESC != 0,
            nulls_first: flags & ORDER_NULLS_FIRST != 0,
        })
    }
}

/// The weight slots of a window still to skip, then to keep: OFFSET and LIMIT
/// counted in logical rows, an element of weight `w` standing for `w` of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WeightSlots {
    pub skip: u64,
    pub keep: u64,
}

impl WeightSlots {
    /// The whole input: no OFFSET, no LIMIT. A SQL LIMIT is at most `i64::MAX`, so a
    /// `keep` of `u64::MAX` names none.
    pub const ALL: WeightSlots = WeightSlots { skip: 0, keep: u64::MAX };

    /// The slot the window ends before; `None` when it keeps everything past `skip`.
    pub fn end(&self) -> Option<u64> {
        (self.keep != u64::MAX).then(|| self.skip.saturating_add(self.keep))
    }

    /// How many of the next element's `weight` slots are kept.
    #[inline(always)]
    pub fn take(&mut self, weight: i64) -> i64 {
        let slots = weight.max(0) as u64;
        let skipped = slots.min(self.skip);
        self.skip -= skipped;
        let take = (slots - skipped).min(self.keep);
        self.keep -= take;
        take as i64
    }
}

/// `keep`, then `skip`.
impl Wire for WeightSlots {
    fn write(&self, w: &mut Writer) {
        w.u64(self.keep).u64(self.skip);
    }

    fn read(r: &mut Reader) -> Result<Self, String> {
        let keep = r.u64()?;
        let skip = r.u64()?;
        Ok(WeightSlots { skip, keep })
    }
}

/// A column-index list, capped at [`MAX_COLUMNS`].
pub(crate) fn col_list(r: &mut Reader) -> Result<Vec<u32>, String> {
    r.list("column list", MAX_COLUMNS)
}

/// An ORDER BY key list, capped at [`MAX_ORDER_KEYS`].
pub(crate) fn order_keys(r: &mut Reader) -> Result<Vec<OrderKey>, String> {
    r.list("order keys", MAX_ORDER_KEYS)
}

#[cfg(test)]
#[path = "tests/operator.rs"]
mod tests;
