use std::convert::Infallible;

use gnitz_expr::CalendarOp;
use gnitz_wire::{
    ColType, ColumnDef, FixedInt, FloatText, MAX_DECIMAL_SCALE, TypeCode, VALUE_TEXT_MAX, write_date, write_decimal,
    write_timestamp,
};

/// Every SQL spelling of a [`StrFunc`] the binder matches, case-insensitively.
pub(crate) const STR_FUNC_NAMES: &[(&str, StrFunc)] = &[
    ("UPPER", StrFunc::Upper),
    ("LOWER", StrFunc::Lower),
    ("LENGTH", StrFunc::LenChars),
    ("CHAR_LENGTH", StrFunc::LenChars),
    ("CHARACTER_LENGTH", StrFunc::LenChars),
    ("OCTET_LENGTH", StrFunc::LenBytes),
    ("REVERSE", StrFunc::Reverse),
    ("LEFT", StrFunc::Left),
    ("RIGHT", StrFunc::Right),
    ("STRPOS", StrFunc::Pos),
    ("REPLACE", StrFunc::Replace),
    ("LPAD", StrFunc::Lpad),
    ("RPAD", StrFunc::Rpad),
    ("SPLIT_PART", StrFunc::SplitPart),
    ("SUBSTRING", StrFunc::Substr),
];

/// Both are instruction selectors, so the evaluator crate owns their
/// definitions; the IR carries each verbatim rather than restating it.
pub(crate) use gnitz_expr::{FloatUnaryOp, TrimMode};

/// A float literal's value, equal to another only bit for bit: a NaN is the
/// literal it is, and `-0.0` is not `0.0`.
#[derive(Clone, Copy, Debug)]
pub(crate) struct F64Bits(pub(crate) f64);

impl PartialEq for F64Bits {
    fn eq(&self, other: &Self) -> bool {
        self.0.to_bits() == other.0.to_bits()
    }
}

/// The bound-expression IR, generic over its leaf reference type `R`, which only
/// `ColRef` carries. `R` has three instantiations: `usize` (the [`BoundExpr`]
/// alias), a resolved column index into a batch schema; `ColId`, the view
/// path's column identity that survives every tree the binder builds; and
/// `Infallible`, in a written constant, where no column can occur.
/// `PartialEq` is structural equality over the *bound* form — what makes "the same
/// expression written twice" decidable after names resolve, so `t.a + b` and
/// `a + b` are one expression.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum BExpr<R> {
    ColRef(R),
    LitInt(i64),
    /// A fractional or exponent literal that is a DECIMAL value, typed DECIMAL
    /// at its written scale as PostgreSQL types it NUMERIC: `v · 10^-scale`,
    /// `scale <= MAX_DECIMAL_SCALE`. [`BExpr::fraction`] decides which literal
    /// is one; a DECIMAL constant folds to one too.
    LitDec {
        v: i64,
        scale: u8,
    },
    /// A DOUBLE literal: a fractional or exponent literal that is no DECIMAL
    /// value, or a constant folded to a float. `v` is the float it reads as,
    /// `dec` the decimal its text spells at its written scale — `None` past
    /// `i128` or [`gnitz_wire::MAX_DECIMAL_TEXT_SCALE`] fractional digits, and
    /// for a folded float, which spells no decimal. A DECIMAL consumer reads
    /// `dec`, never `v`.
    LitFloat {
        v: F64Bits,
        dec: Option<(i128, u8)>,
    },
    LitStr(String),
    /// An integer literal whose value does not fit `i64` (that is a `LitInt`),
    /// sign folded in. A register holds one up to `u64::MAX`, as a U64 value;
    /// past that only a placement against a column's type reads it.
    LitWide(NumLit),
    /// A `DATE '…'` / `TIMESTAMP '…'` literal: its storage integer, typed as its
    /// temporal type — a difference of two dates is an integer, a date shifted by
    /// one is a date.
    LitTemporal {
        tc: TypeCode,
        v: i64,
    },
    /// `TRUE` / `FALSE`, and what a test settled at bind time folds to.
    LitBool(bool),
    /// SQL `NULL` literal / an implicit CASE ELSE. Its inferred type is `I64`
    /// alone; beside a sibling it takes the sibling's ([`blended`],
    /// [`operand_ty_pair`]).
    LitNull,
    BinOp(Box<BExpr<R>>, BinOp, Box<BExpr<R>>),
    /// Boolean `NOT`. Negation is `Func` with `NumFunc::Unary(Neg)`.
    Not(Box<BExpr<R>>),
    /// `EXTRACT` / `DATE_PART` / `DATE_TRUNC` over a DATE or TIMESTAMP
    /// argument; lowering checks the argument's type.
    Calendar {
        op: CalendarOp,
        arg: Box<BExpr<R>>,
    },
    /// `inner IS NULL` (`IS NOT NULL` when `want_null` is false). One node for
    /// every operand: a bare nullable column lowers to the column-bitmap opcode,
    /// anything else to a null test over the register it computes into.
    NullTest {
        inner: Box<BExpr<R>>,
        want_null: bool,
    },
    /// Searched CASE: `(condition, result)` branches taken in order, then the
    /// ELSE — `LitNull` where none is written. `COALESCE`/`NULLIF` desugar into
    /// this variant during binding.
    Case {
        branches: Vec<(BExpr<R>, BExpr<R>)>,
        else_: Box<BExpr<R>>,
    },
    /// `inner IN (items…)` bound faithfully (un-desugared): lowering decides the
    /// form — an operand stored as a ≤8-byte integer whose items are all literals
    /// of its type compiles to one `IntInSet`; anything else falls back to the
    /// `inner = i0 OR inner = i1 OR …` chain. `NOT IN` is the outer
    /// `Not(InList)`. `items` always holds two or more entries: the binder
    /// rejects `IN ()` and folds `IN (l)` to `Eq`, so the recognizers over bound
    /// conjuncts see a one-key list as the equality it is.
    InList {
        inner: Box<BExpr<R>>,
        items: Vec<BExpr<R>>,
    },
    Func {
        f: NumFunc,
        arg: Box<BExpr<R>>,
    },
    MinMaxN {
        is_max: bool,
        args: Vec<BExpr<R>>,
    },
    Cast {
        expr: Box<BExpr<R>>,
        to: ColType,
    },
    StrCall {
        f: StrFunc,
        args: Vec<BExpr<R>>,
    },
    /// The trim set is compile-time data, not an operand: an ASCII string
    /// literal the binder has already checked, defaulting to a single space.
    TrimCall {
        s: Box<BExpr<R>>,
        mode: TrimMode,
        set: String,
    },
    /// `s [NOT] LIKE/ILIKE 'pattern' [ESCAPE c]`; `ci` is ILIKE, `NOT LIKE` the
    /// outer `Not(Like)`.
    Like {
        s: Box<BExpr<R>>,
        pattern: gnitz_expr::LikePattern,
        ci: bool,
    },
    /// `CONCAT(args…)` with PostgreSQL's semantics — a NULL argument is the
    /// empty string. Distinct from `BinOp::Concat` (`||`), which propagates NULL.
    ConcatN {
        args: Vec<BExpr<R>>,
    },
}

/// The string functions: transforms, measures and the multi-argument
/// producers, one node shape for all of them. The argument list's length and
/// classes are [`StrFunc::signature`]'s, established by the binder.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StrFunc {
    Upper,
    Lower,
    LenBytes,
    LenChars,
    Reverse,
    Left,
    Right,
    /// `STRPOS(hay, needle)` and `POSITION(needle IN hay)`: 1-based character
    /// index, 0 when absent.
    Pos,
    Replace,
    Lpad,
    Rpad,
    SplitPart,
    /// `SUBSTRING(s FROM start [FOR len])` / `SUBSTR(s, start[, len])`.
    Substr,
}

/// The class of one string-function argument. A trailing `StrOr` slot may be
/// omitted from the call and then takes its default; a trailing `IntOpt` slot
/// may be omitted and then stays absent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StrArg {
    Str,
    Int,
    StrOr(&'static str),
    IntOpt,
}

impl StrArg {
    pub(crate) fn default(self) -> Option<&'static str> {
        match self {
            StrArg::StrOr(d) => Some(d),
            StrArg::Str | StrArg::Int | StrArg::IntOpt => None,
        }
    }

    /// Whether a call must write this slot.
    pub(crate) fn required(self) -> bool {
        matches!(self, StrArg::Str | StrArg::Int)
    }
}

impl StrFunc {
    /// What this function produces.
    pub(crate) fn result_type(self) -> TypeCode {
        match self {
            StrFunc::LenBytes | StrFunc::LenChars | StrFunc::Pos => TypeCode::I64,
            StrFunc::Upper
            | StrFunc::Lower
            | StrFunc::Reverse
            | StrFunc::Left
            | StrFunc::Right
            | StrFunc::Replace
            | StrFunc::Lpad
            | StrFunc::Rpad
            | StrFunc::SplitPart
            | StrFunc::Substr => TypeCode::String,
        }
    }

    /// Whether the kernel can make a NULL from non-NULL arguments: the arena
    /// producers' length overflow, SPLIT_PART's zero field, SUBSTRING's negative
    /// length (present only in its three-argument form).
    pub(crate) fn may_null(self, args: usize) -> bool {
        match self {
            StrFunc::Replace | StrFunc::Lpad | StrFunc::Rpad | StrFunc::SplitPart => true,
            StrFunc::Substr => args == 3,
            StrFunc::Upper
            | StrFunc::Lower
            | StrFunc::LenBytes
            | StrFunc::LenChars
            | StrFunc::Reverse
            | StrFunc::Left
            | StrFunc::Right
            | StrFunc::Pos => false,
        }
    }

    /// The SQL spelling an error names this function by: its first entry in
    /// [`STR_FUNC_NAMES`].
    pub(crate) fn sql_name(self) -> &'static str {
        STR_FUNC_NAMES
            .iter()
            .find(|&&(_, f)| f == self)
            .expect("every StrFunc has a spelling")
            .0
    }

    /// The argument classes in call order — the one statement of each
    /// function's arity, which the binder sizes the list by and lowering reads
    /// the operands through.
    pub(crate) fn signature(self) -> &'static [StrArg] {
        use StrArg::{Int, IntOpt, Str};
        match self {
            StrFunc::Upper | StrFunc::Lower | StrFunc::LenBytes | StrFunc::LenChars | StrFunc::Reverse => &[Str],
            StrFunc::Left | StrFunc::Right => &[Str, Int],
            StrFunc::Pos => &[Str, Str],
            StrFunc::Replace => &[Str, Str, Str],
            StrFunc::Lpad | StrFunc::Rpad => &[Str, Int, StrArg::StrOr(" ")],
            StrFunc::SplitPart => &[Str, Str, Int],
            StrFunc::Substr => &[Str, Int, IntOpt],
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NumFunc {
    /// A float unary kernel, which over an integer register is the identity for
    /// the rounding family, an integer kernel for ABS, NEG and SIGN, and a lift
    /// to F64 for the transcendentals — the split [`NumFunc::result_type`]
    /// states and lowering follows.
    Unary(FloatUnaryOp),
    /// `ROUND(x, n)` for a non-zero `n` — `ROUND(x)` and `ROUND(x, 0)` are
    /// `Unary(Round)`. Which form the rounding takes depends on the argument's
    /// type, so the scale rides the node to lowering.
    Round(i8),
}

impl NumFunc {
    /// What this function produces over an argument of type `arg`.
    pub(crate) fn result_type(self, arg: ColType) -> ColType {
        use FloatUnaryOp as F;
        match self {
            // The transcendentals and a negative scale always lift to float.
            NumFunc::Unary(F::Sqrt | F::Ln | F::Log10 | F::Exp) => ColType::of(TypeCode::F64),
            NumFunc::Round(n) if n < 0 => ColType::of(TypeCode::F64),
            // SIGN's -1/0/1 is signed whatever integer it reads.
            NumFunc::Unary(F::Sign) if arg.tc.is_float() => ColType::of(TypeCode::F64),
            NumFunc::Unary(F::Sign) => ColType::of(TypeCode::I64),
            // A DECIMAL keeps its scale under the sign kernels; rounding to `n`
            // places is a DECIMAL of `n` places, never wider than the argument.
            NumFunc::Unary(F::Neg | F::Abs) if arg.is_decimal() => arg,
            NumFunc::Round(n) if arg.is_decimal() => ColType::decimal((n as u8).min(arg.scale)),
            NumFunc::Unary(F::Floor | F::Ceil | F::Round | F::Trunc) if arg.is_decimal() => ColType::decimal(0),
            // The identity or an integer kernel over an integer, at its own
            // type — NEG and ABS checked into it — and the IEEE result over a
            // float, an F64.
            NumFunc::Unary(F::Neg | F::Abs | F::Floor | F::Ceil | F::Round | F::Trunc) | NumFunc::Round(_) => {
                if arg.tc.is_float() {
                    ColType::of(TypeCode::F64)
                } else {
                    arg
                }
            }
        }
    }
}

/// The runtime bound-expression IR: [`BExpr`] with its leaf reference resolved to
/// a `usize` column index.
pub(crate) type BoundExpr = BExpr<usize>;

/// How a leaf reference is declared: its type, and whether it can be NULL.
pub(crate) trait LeafTyping<R> {
    fn decl(&self, r: &R) -> (ColType, bool);
}

impl LeafTyping<usize> for [ColumnDef] {
    fn decl(&self, i: &usize) -> (ColType, bool) {
        (self[*i].ty, self[*i].is_nullable)
    }
}

/// An integer literal as sign and magnitude: a column of any integer type,
/// U128 included, reads its value from this without a width it may not fit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct NumLit {
    pub(crate) mag: u128,
    pub(crate) neg: bool,
}

impl NumLit {
    pub(crate) fn is_negative(self) -> bool {
        self.neg && self.mag != 0
    }

    pub(crate) fn to_u64(self) -> Option<u64> {
        (!self.is_negative()).then(|| u64::try_from(self.mag).ok()).flatten()
    }

    pub(crate) fn to_i128(self) -> Option<i128> {
        match self.neg {
            true => (self.mag <= i128::MIN.unsigned_abs()).then(|| (self.mag as i128).wrapping_neg()),
            false => i128::try_from(self.mag).ok(),
        }
    }
}

impl std::fmt::Display for NumLit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let sign = if self.is_negative() { "-" } else { "" };
        write!(f, "{sign}{}", self.mag)
    }
}

/// `10^s` for every DECIMAL scale `s`, each exact in f64.
const POW10_F64: [f64; MAX_DECIMAL_SCALE as usize + 1] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18,
];

/// `unscaled · 10^-scale` as plain decimal text with exactly `scale` fractional
/// digits. Unlike [`gnitz_wire::write_decimal`], it takes an `i128` and a scale
/// past [`MAX_DECIMAL_SCALE`], as a literal's decimal may have.
fn scaled_text(unscaled: i128, scale: u8) -> String {
    let scale = usize::from(scale);
    let digits = format!("{:0>width$}", unscaled.unsigned_abs(), width = scale + 1);
    let (int, frac) = digits.split_at(digits.len() - scale);
    let sign = if unscaled < 0 { "-" } else { "" };
    match scale {
        0 => format!("{sign}{int}"),
        _ => format!("{sign}{int}.{frac}"),
    }
}

/// The register class a value of a type is computed in: `Int`, `Bool`, `Dec`
/// and `Float` are the scalar shapes — `Bool` an integer that is 0 or 1,
/// `Dec(s)` an integer holding a DECIMAL times `10^s`, `Float` an f64 bit
/// pattern — and `Str` is the string register class.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum RegClass {
    Int,
    Bool,
    Dec(u8),
    Float,
    Str,
}

impl RegClass {
    pub(crate) fn of(ty: ColType) -> Self {
        match ty.tc {
            TypeCode::String => RegClass::Str,
            TypeCode::Decimal => RegClass::Dec(ty.scale),
            TypeCode::Bool => RegClass::Bool,
            t if t.is_float() => RegClass::Float,
            _ => RegClass::Int,
        }
    }
}

/// Common type for arithmetic and conditional blends: any float operand → F64;
/// else any DECIMAL operand → the DECIMAL of the wider scale; else, two
/// integers → the narrowest integer type holding both ([`int_join`]), as
/// PostgreSQL types `smallint + int` as `int`.
///
/// A STRING operand wins outright, because the two are different register
/// classes rather than two widths of one: a CASE with any string branch is a
/// string CASE, and lowering rejects the genuinely mixed shapes when it reads
/// the branches.
fn unify_blend_type(a: ColType, b: ColType) -> ColType {
    if let Some(t) = int_join(a.tc, b.tc) {
        return ColType::of(t);
    }
    match (a.tc, b.tc) {
        (TypeCode::String, _) | (_, TypeCode::String) => STRING,
        _ if a.tc.is_float() || b.tc.is_float() => ColType::of(TypeCode::F64),
        (TypeCode::Decimal, TypeCode::Decimal) => ColType::decimal(a.scale.max(b.scale)),
        (TypeCode::Decimal, _) => a,
        (_, TypeCode::Decimal) => b,
        // A U64 beside a signed integer, which no integer type holds both of.
        (TypeCode::U64, _) | (_, TypeCode::U64) => ColType::of(TypeCode::U64),
        // A temporal or BOOLEAN type absorbs an integer.
        (_, y) if is_plain_int(y) => a,
        (x, _) if is_plain_int(x) => b,
        (x, y) if x == y => a,
        // DATE meets TIMESTAMP at the finer unit.
        (TypeCode::Date, TypeCode::Timestamp) | (TypeCode::Timestamp, TypeCode::Date) => {
            ColType::of(TypeCode::Timestamp)
        }
        // Lowering refuses a BOOLEAN beside another type.
        (TypeCode::Bool, _) | (_, TypeCode::Bool) => BOOL,
        // A 128-bit or BLOB operand, which lowering refuses.
        _ => ColType::of(TypeCode::I64),
    }
}

/// The integer a value of type `t` is stored as, an `i64` where it is stored
/// as none.
fn storage_int(t: ColType) -> FixedInt {
    FixedInt::from_type_code(t.tc).unwrap_or(FixedInt::I64)
}

/// The range of the integers a value of type `t` is: a BOOLEAN's 0 and 1,
/// every other type's storage integer's.
fn type_range(t: ColType) -> (i128, i128) {
    match t == BOOL {
        true => (0, 1),
        false => storage_int(t).range(),
    }
}

/// Whether `tc` is an integer of at most 8 bytes, of either sign — not one of
/// the types stored as an integer (BOOLEAN, DATE, TIMESTAMP, DECIMAL).
pub(crate) fn is_plain_int(tc: TypeCode) -> bool {
    FixedInt::exact(tc).is_some()
}

/// The narrowest integer of at most 8 bytes every value of `a` and of `b` is
/// one of, as PostgreSQL types `smallint + int` and a UNION of the two. `None`
/// where either is no such integer, or for a U64 beside a signed one, which
/// none holds.
pub(crate) fn int_join(a: TypeCode, b: TypeCode) -> Option<TypeCode> {
    FixedInt::ALL
        .into_iter()
        .map(FixedInt::type_code)
        .find(|&t| a.int_domain_fits(t) && b.int_domain_fits(t))
}

pub(crate) const BOOL: ColType = ColType::of(TypeCode::Bool);
pub(crate) const STRING: ColType = ColType::of(TypeCode::String);

/// Whether a value of type `t` is computed in a register the engine reads as a
/// `u64`.
pub(crate) fn reads_unsigned(t: ColType) -> bool {
    t.tc == TypeCode::U64
}

/// Arithmetic with a temporal operand: a date or timestamp shifted by an
/// integer keeps its type, and the difference of two is an integer — in
/// microseconds when one of them is a TIMESTAMP. `None` for every other
/// arithmetic, which has no temporal meaning.
fn temporal_arith_type(op: BinOp, lt: ColType, rt: ColType) -> Option<ColType> {
    match (lt.tc.is_temporal(), rt.tc.is_temporal(), op) {
        (true, true, BinOp::Sub) => Some(ColType::of(TypeCode::I64)),
        (true, false, BinOp::Add | BinOp::Sub) if is_plain_int(rt.tc) => Some(lt),
        (false, true, BinOp::Add) if is_plain_int(lt.tc) => Some(rt),
        _ => None,
    }
}

/// How a comparison, an arithmetic operator or `||` combines operands of two
/// types: the type each operand is brought to, and the type of the result.
pub(crate) struct BinTypes {
    pub(crate) l: ColType,
    pub(crate) r: ColType,
    pub(crate) out: ColType,
}

/// The [`BinTypes`] of `lt op rt`, the operand types read through
/// [`operand_ty_pair`]; `Err` names the rule a pair the operator does not take
/// breaks. `op` is any operator but `AND`/`OR`, which read two booleans.
pub(crate) fn bin_types(op: BinOp, lt: ColType, rt: ColType) -> Result<BinTypes, String> {
    let (int, f64, string) = (ColType::of(TypeCode::I64), ColType::of(TypeCode::F64), STRING);
    let is_cmp = op.as_cmp().is_some();
    // Both operands at `t`; a comparison is a boolean whatever it compares.
    let both = |t: ColType, arith: ColType| {
        Ok(BinTypes {
            l: t,
            r: t,
            out: if is_cmp { BOOL } else { arith },
        })
    };
    if op == BinOp::Concat {
        return both(string, string);
    }
    // FALSE orders below TRUE, and a BOOLEAN is compared with nothing else.
    if lt == BOOL || rt == BOOL {
        return match (is_cmp, lt == rt) {
            (true, true) => both(BOOL, BOOL),
            (true, false) => Err(format!(
                "comparison {op:?} between {lt} and {rt}; CAST one side to the other's type"
            )),
            (false, _) => Err(format!("operator {op:?} is not supported on a BOOLEAN operand")),
        };
    }
    if lt.tc.is_temporal() || rt.tc.is_temporal() {
        let arith = match is_cmp {
            true => BOOL,
            false => temporal_arith_type(op, lt, rt)
                .ok_or_else(|| format!("operator {op:?} is not supported on a DATE/TIMESTAMP operand"))?,
        };
        // Days meet microseconds at TIMESTAMP.
        if lt.tc.is_temporal() && rt.tc.is_temporal() && lt.tc != rt.tc {
            return both(ColType::of(TypeCode::Timestamp), arith);
        }
        // Temporal arithmetic is signed.
        if !is_cmp {
            let signed = |t: ColType| if reads_unsigned(t) { int } else { t };
            return Ok(BinTypes { l: signed(lt), r: signed(rt), out: arith });
        }
    }
    let blend = unify_blend_type(lt, rt);
    if blend.tc == TypeCode::String {
        if lt.is_decimal() || rt.is_decimal() {
            return Err(format!(
                "operator {op:?} is not supported between a DECIMAL and a string"
            ));
        }
        // Only the comparisons are defined on strings, and one carries no
        // implicit cast. The operator is reported before the operand types, so
        // `strcol + 1` reads as "no such operator on strings" rather than as a
        // demand that its right-hand side become one.
        if !is_cmp {
            return Err(format!("operator {op:?} is not supported on a string operand"));
        }
        if !(lt.tc.is_german_string() && rt.tc.is_german_string()) {
            return Err(format!(
                "comparison {op:?} against a string needs both operands to be strings"
            ));
        }
        return both(string, int);
    }
    // POWER has no integer form, and a DECIMAL quotient no scale of its own:
    // truncating it to one would make `1 / 3.0` read `0.3`.
    if blend.tc == TypeCode::F64 || op == BinOp::Pow || (blend.is_decimal() && op == BinOp::Div) {
        if op == BinOp::Mod {
            return Err("float modulo not supported".to_string());
        }
        return both(f64, f64);
    }
    if blend.is_decimal() {
        return match op {
            // A product's operands keep their own scales, which it adds.
            BinOp::Mul => Ok(BinTypes {
                l: ColType::decimal(lt.scale),
                r: ColType::decimal(rt.scale),
                out: ColType::decimal(lt.scale.saturating_add(rt.scale)),
            }),
            _ => both(blend, blend),
        };
    }
    // A quotient read unsigned takes both operands unsigned.
    if matches!(op, BinOp::Div | BinOp::Mod) && reads_unsigned(blend) {
        return both(blend, blend);
    }
    // Every other integer operator reads each operand as it stands, and an
    // arithmetic one is typed at the two operands' join, checked into it; a
    // comparison reads each side with its own signedness.
    Ok(BinTypes {
        l: lt,
        r: rt,
        out: if is_cmp { BOOL } else { blend },
    })
}

/// The DECIMAL scale of an exact number — an integer's is 0 — or `None` for
/// any other type.
pub(crate) fn exact_scale(t: ColType) -> Option<u8> {
    match RegClass::of(t) {
        RegClass::Dec(s) => Some(s),
        RegClass::Int if !t.tc.is_temporal() => Some(0),
        _ => None,
    }
}

/// Where `(l, r)` are two exact numbers of different types, one a DECIMAL,
/// the DECIMAL of the finer one's scale: an equality key or a set operation
/// brings both to it, and a comparison takes each as it is
/// ([`crate::expr_lower`]'s `scaled_cmp`). `None` for any other pair.
pub(crate) fn finer_exact_type((l, r): (ColType, ColType)) -> Option<ColType> {
    let (ls, rs) = (exact_scale(l)?, exact_scale(r)?);
    ((l.is_decimal() || r.is_decimal()) && l != r).then(|| ColType::decimal(ls.max(rs)))
}

/// The range check that brings an operand of type `from` to `to`, where the
/// integer it holds needs one. Each makes a NULL of a value `to` cannot hold.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum RangeStep {
    None,
    /// A day count as microseconds.
    ToMicros,
    Cast(FixedInt),
}

/// The [`RangeStep`] from `from` to `to` of an operand whose integer lies in
/// `range()`: an integer or BOOLEAN brought to a type stored as an integer — a
/// DECIMAL's is an `i64` — is checked into that type unless that range lies in
/// it and the two read their register with one signedness, as the engine
/// reads a register as a `u64` iff its type is U64. `range` is called only
/// for such a step.
pub(crate) fn range_step(from: ColType, to: ColType, range: impl FnOnce() -> (i128, i128)) -> RangeStep {
    match (RegClass::of(from), RegClass::of(to)) {
        (RegClass::Int, RegClass::Int) if (from.tc, to.tc) == (TypeCode::Date, TypeCode::Timestamp) => {
            RangeStep::ToMicros
        }
        (RegClass::Int | RegClass::Bool, RegClass::Int | RegClass::Dec(_)) => {
            let fi = storage_int(to);
            let ((min, max), (lo, hi)) = (fi.range(), range());
            match min <= lo && hi <= max && reads_unsigned(from) == reads_unsigned(to) {
                true => RangeStep::None,
                false => RangeStep::Cast(fi),
            }
        }
        _ => RangeStep::None,
    }
}

/// A scale a DECIMAL register can hold: past `MAX_DECIMAL_SCALE`, `10^scale`
/// overflows `i64`.
pub(crate) fn check_decimal_scale(scale: u8) -> Result<(), crate::error::GnitzSqlError> {
    if scale > MAX_DECIMAL_SCALE {
        return Err(crate::error::GnitzSqlError::rejected(format!(
            "DECIMAL scale {scale} exceeds {MAX_DECIMAL_SCALE}; CAST an operand to a narrower scale"
        )));
    }
    Ok(())
}

/// The type a node's operands blend to: [`unify_blend_type`] over every one
/// but a `LitNull`, which takes any sibling's type, and I64 where all are NULL.
pub(crate) fn blended<'e, R: 'e>(
    items: impl Iterator<Item = &'e BExpr<R>>,
    t: &(impl LeafTyping<R> + ?Sized),
) -> ColType {
    items
        .filter(|e| !matches!(e, BExpr::LitNull))
        .map(|e| e.infer_ty(t))
        .fold(None, |b: Option<ColType>, ty| {
            Some(unify_blend_type(b.unwrap_or(ty), ty))
        })
        .unwrap_or(ColType::of(TypeCode::I64))
}

/// A CASE's results in order: each branch's, then the ELSE.
pub(crate) fn case_results<'e, R>(
    branches: &'e [(BExpr<R>, BExpr<R>)],
    else_: &'e BExpr<R>,
) -> impl Iterator<Item = &'e BExpr<R>> {
    branches.iter().map(|(_, r)| r).chain([else_])
}

/// A binary node's two operand types. A NULL literal takes its sibling's type,
/// as in a blend ([`blended`]) — but beside a DATE or TIMESTAMP, where it is
/// the integer an offset is, and beside a DECIMAL, whose product would add
/// its scale twice.
pub(crate) fn operand_ty_pair<R>(l: &BExpr<R>, r: &BExpr<R>, t: &(impl LeafTyping<R> + ?Sized)) -> (ColType, ColType) {
    let mut tys = [l.infer_ty(t), r.infer_ty(t)];
    let adopts = |t: ColType| !t.tc.is_temporal() && !t.is_decimal();
    match (l, r) {
        (BExpr::LitNull, _) if adopts(tys[1]) => tys[0] = tys[1],
        (_, BExpr::LitNull) if adopts(tys[0]) => tys[1] = tys[0],
        _ => {}
    }
    (tys[0], tys[1])
}

impl<R: Copy> BExpr<R> {
    /// The leaf of a bare `ColRef`, else `None` (a literal or a computed expression).
    pub(crate) fn as_col(&self) -> Option<R> {
        match self {
            BExpr::ColRef(r) => Some(*r),
            _ => None,
        }
    }
}

impl<R> BExpr<R> {
    /// `l op r`.
    pub(crate) fn bin(l: BExpr<R>, op: BinOp, r: BExpr<R>) -> Self {
        BExpr::BinOp(Box::new(l), op, Box::new(r))
    }

    /// This expression split at every top-level `AND`.
    pub(crate) fn conjuncts(self) -> Vec<Self> {
        fn split<R>(e: BExpr<R>, out: &mut Vec<BExpr<R>>) {
            match e {
                BExpr::BinOp(l, BinOp::And, r) => {
                    split(*l, out);
                    split(*r, out);
                }
                e => out.push(e),
            }
        }
        let mut out = Vec::new();
        split(self, &mut out);
        out
    }

    /// `COALESCE(value, fallback)`.
    pub(crate) fn coalesce(value: BExpr<R>, fallback: BExpr<R>) -> Self
    where
        R: Clone,
    {
        BExpr::Case {
            branches: vec![(
                BExpr::NullTest {
                    inner: Box::new(value.clone()),
                    want_null: false,
                },
                value,
            )],
            else_: Box::new(fallback),
        }
    }

    /// A fractional or exponent literal reading as the float `v` and spelling
    /// the decimal `dec`: a [`BExpr::LitDec`] where `dec` is a DECIMAL value — a
    /// scale a DECIMAL holds and an unscaled value in `i64` — else the DOUBLE
    /// [`BExpr::LitFloat`].
    pub(crate) fn fraction(v: f64, dec: Option<(i128, u8)>) -> Self {
        match dec {
            Some((u, scale))
                if scale <= MAX_DECIMAL_SCALE
                    && let Ok(v) = i64::try_from(u) =>
            {
                BExpr::LitDec { v, scale }
            }
            _ => BExpr::LitFloat { v: F64Bits(v), dec },
        }
    }

    /// The decimal a numeric literal spells, as `(unscaled, scale)` — an integer
    /// at scale 0, a fractional literal at its written scale. The consumer
    /// re-expresses it at a column's scale, exactly or by rounding as its own
    /// contract says.
    pub(crate) fn decimal_literal(&self) -> Option<(i128, u8)> {
        match self {
            BExpr::LitInt(v) => Some((i128::from(*v), 0)),
            BExpr::LitWide(n) => n.to_i128().map(|v| (v, 0)),
            BExpr::LitDec { v, scale } => Some((i128::from(*v), *scale)),
            BExpr::LitFloat { dec, .. } => *dec,
            _ => None,
        }
    }

    /// A numeric literal as a float column's value. A magnitude past `i128` is
    /// included, which a DOUBLE holds and no integer parse would.
    pub(crate) fn float_literal(&self) -> Option<f64> {
        match self {
            BExpr::LitInt(v) | BExpr::LitTemporal { v, .. } => Some(*v as f64),
            BExpr::LitFloat { v, .. } => Some(v.0),
            // Both operands exact up to 2^53, so the quotient rounds once; past
            // that, parsed from its text, which rounds once where `v / 10^scale`
            // would twice.
            BExpr::LitDec { v, scale } if v.unsigned_abs() <= 1 << 53 => {
                Some(*v as f64 / POW10_F64[usize::from(*scale)])
            }
            BExpr::LitDec { v, scale } => scaled_text(i128::from(*v), *scale).parse().ok(),
            BExpr::LitWide(n) if n.is_negative() => Some(-(n.mag as f64)),
            BExpr::LitWide(n) => Some(n.mag as f64),
            _ => None,
        }
    }

    /// Whether this is a literal, NULL included.
    pub(crate) fn is_literal(&self) -> bool {
        matches!(
            self,
            BExpr::LitInt(_)
                | BExpr::LitWide(_)
                | BExpr::LitDec { .. }
                | BExpr::LitFloat { .. }
                | BExpr::LitStr(_)
                | BExpr::LitTemporal { .. }
                | BExpr::LitBool(_)
                | BExpr::LitNull
        )
    }

    /// A literal as SQL spells it, and so as an error message quotes it: a
    /// fractional one as the exact decimal it spells while it has one, a
    /// DATE/TIMESTAMP as its typed string.
    pub(crate) fn literal_text(&self) -> String {
        let buf = &mut [0; VALUE_TEXT_MAX];
        match self {
            BExpr::LitInt(v) => v.to_string(),
            BExpr::LitDec { v, scale } => write_decimal(*v, *scale, buf).to_string(),
            BExpr::LitFloat { dec: Some((u, scale)), .. } => scaled_text(*u, *scale),
            BExpr::LitFloat { v, dec: None } => FloatText(v.0).to_string(),
            BExpr::LitWide(n) => n.to_string(),
            BExpr::LitTemporal { tc: TypeCode::Date, v } => format!("DATE '{}'", write_date(*v, buf)),
            BExpr::LitTemporal { v, .. } => format!("TIMESTAMP '{}'", write_timestamp(*v, buf)),
            BExpr::LitStr(s) => format!("'{}'", s.replace('\'', "''")),
            BExpr::LitBool(true) => "TRUE".to_string(),
            BExpr::LitBool(false) => "FALSE".to_string(),
            _ => "NULL".to_string(),
        }
    }

    /// `-self` when `self` is a numeric literal or NULL; `Err(self)` otherwise.
    pub(crate) fn negate_literal(self) -> Result<Self, Self> {
        Ok(match self {
            BExpr::LitInt(v) => v
                .checked_neg()
                .map_or(BExpr::LitWide(NumLit { mag: 1 << 63, neg: false }), BExpr::LitInt),
            // Typed again once negated: `-922337203685477.5808` is a DECIMAL
            // value where its magnitude is not.
            fraction @ (BExpr::LitDec { .. } | BExpr::LitFloat { .. }) => BExpr::fraction(
                -fraction.float_literal().expect("a fraction reads as a float"),
                fraction.decimal_literal().map(|(u, s)| (-u, s)),
            ),
            // A negated wide literal that fits i64 is the LitInt it is.
            BExpr::LitWide(n) => {
                let n = NumLit { mag: n.mag, neg: !n.neg };
                n.to_i128()
                    .and_then(|v| i64::try_from(v).ok())
                    .map_or(BExpr::LitWide(n), BExpr::LitInt)
            }
            BExpr::LitNull => BExpr::LitNull,
            other => return Err(other),
        })
    }

    /// The type of the value this node computes, a leaf reference typed through
    /// `t`. A `ColRef` is the referenced column's declared type, a `CAST` its
    /// target, and integer arithmetic the join of its operands' types, which
    /// lowering checks the result into.
    pub(crate) fn infer_ty(&self, t: &(impl LeafTyping<R> + ?Sized)) -> ColType {
        let int = ColType::of(TypeCode::I64);
        match self {
            BExpr::ColRef(r) => t.decl(r).0,
            BExpr::LitWide(n) if n.to_u64().is_some() => ColType::of(TypeCode::U64),
            // An integer literal is an INT where it fits one, as in PostgreSQL:
            // `int_col + 1` is INT arithmetic.
            BExpr::LitInt(v) if i32::try_from(*v).is_ok() => ColType::of(TypeCode::I32),
            BExpr::LitInt(_) | BExpr::LitWide(_) | BExpr::LitNull => int,
            BExpr::LitDec { scale, .. } => ColType::decimal(*scale),
            BExpr::LitFloat { .. } => ColType::of(TypeCode::F64),
            BExpr::LitStr(_) => STRING,
            BExpr::LitTemporal { tc, .. } => ColType::of(*tc),
            // The literal, the connectives and every test.
            BExpr::LitBool(_)
            | BExpr::Not(_)
            | BExpr::NullTest { .. }
            | BExpr::InList { .. }
            | BExpr::Like { .. }
            | BExpr::BinOp(_, BinOp::And | BinOp::Or, _) => BOOL,
            BExpr::BinOp(_, op, _) if op.as_cmp().is_some() => BOOL,
            // A pair the operator does not take is refused by lowering.
            BExpr::BinOp(l, op, r) => {
                let (lt, rt) = operand_ty_pair(l, r, t);
                bin_types(*op, lt, rt).map_or(int, |t| t.out)
            }
            BExpr::Case { branches, else_ } => blended(case_results(branches, else_), t),
            BExpr::Func { f, arg } => f.result_type(arg.infer_ty(t)),
            BExpr::Calendar { op, arg } if op.keeps_type() => arg.infer_ty(t),
            BExpr::Calendar { .. } => int,
            BExpr::MinMaxN { args, .. } => blended(args.iter(), t),
            BExpr::Cast { to, .. } if to.tc.is_float() => ColType::of(TypeCode::F64),
            BExpr::Cast { to, .. } => *to,
            BExpr::StrCall { f, .. } => ColType::of(f.result_type()),
            BExpr::TrimCall { .. } | BExpr::ConcatN { .. } => STRING,
        }
    }

    /// How a column holding this value is declared: its [`Self::infer_ty`], and
    /// nullable unless the value is never NULL.
    pub(crate) fn declared(&self, t: &(impl LeafTyping<R> + ?Sized)) -> (ColType, bool) {
        (self.infer_ty(t), !self.never_null(t))
    }

    /// The interval the integer this value's register holds lies in: the part
    /// of its [`Self::exact_interval`] its type holds — every kernel checks its
    /// result into its type — and its type's range where it has none.
    pub(crate) fn int_range(&self, t: &(impl LeafTyping<R> + ?Sized)) -> (i128, i128) {
        let (min, max) = type_range(self.infer_ty(t));
        self.exact_interval(t)
            .map_or((min, max), |(lo, hi)| (lo.max(min), hi.min(max)))
    }

    /// The interval this value's register holds brought to `by` more decimal
    /// places, as lowering scales an operand up to a finer DECIMAL scale.
    fn scaled_range(&self, by: u8, t: &(impl LeafTyping<R> + ?Sized)) -> (i128, i128) {
        let (lo, hi) = self.int_range(t);
        let q = 10i128.pow(u32::from(by));
        (lo * q, hi * q)
    }

    /// The exact interval of the integer this node computes, before the check
    /// into its type: for an integer literal, a point; for an integer cast to
    /// an integer type, a NEG or ABS of an integer-stored value, and
    /// arithmetic over integer-stored operands — integers, DECIMALs, a date or
    /// timestamp shifted — each at the scale lowering brings it to, the
    /// interval of its kernel's result; for a quotient or remainder, the one
    /// by a divisor whose interval excludes zero. `None` for any other value.
    fn exact_interval(&self, t: &(impl LeafTyping<R> + ?Sized)) -> Option<(i128, i128)> {
        let int = |ty: ColType| matches!(RegClass::of(ty), RegClass::Int | RegClass::Dec(_));
        match self {
            BExpr::LitInt(v) | BExpr::LitTemporal { v, .. } => Some((i128::from(*v), i128::from(*v))),
            // No value at all, so every interval holds it.
            BExpr::LitNull => Some((0, 0)),
            BExpr::Cast { expr, to } if is_plain_int(expr.infer_ty(t).tc) && is_plain_int(to.tc) => {
                Some(expr.int_range(t))
            }
            BExpr::Func {
                f: NumFunc::Unary(op @ (FloatUnaryOp::Neg | FloatUnaryOp::Abs)),
                arg,
            } => {
                let at = arg.infer_ty(t);
                if !int(at) {
                    return None;
                }
                let (lo, hi) = arg.int_range(t);
                Some(match op {
                    FloatUnaryOp::Neg => (-hi, -lo),
                    // ABS of an unsigned value is the value.
                    _ if !at.tc.is_signed_int() => (lo, hi),
                    _ => (lo.max(-hi).max(0), hi.max(-lo)),
                })
            }
            BExpr::BinOp(l, op @ (BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Mod), r) => {
                let (lt, rt) = operand_ty_pair(l, r, t);
                let b = bin_types(*op, lt, rt).ok()?;
                if !(int(b.l) && int(b.r)) {
                    return None;
                }
                let up =
                    |e: &BExpr<R>, from: ColType, to: ColType| e.scaled_range(to.scale.saturating_sub(from.scale), t);
                let ((ll, lh), (rl, rh)) = (up(l, lt, b.l), up(r, rt, b.r));
                let corners = |f: fn(i128, i128) -> i128| {
                    let p = [f(ll, rl), f(ll, rh), f(lh, rl), f(lh, rh)];
                    (*p.iter().min().expect("four"), *p.iter().max().expect("four"))
                };
                Some(match op {
                    BinOp::Add => (ll + rl, lh + rh),
                    BinOp::Sub => (ll - rh, lh - rl),
                    BinOp::Mul => corners(|x, y| x * y),
                    _ if rl <= 0 && 0 <= rh => return None,
                    // Truncating division by a divisor of one sign is monotone
                    // in each operand.
                    BinOp::Div => corners(|x, y| x / y),
                    // A remainder takes the dividend's sign and is smaller than
                    // the divisor.
                    _ => {
                        let m = rl.abs().max(rh.abs()) - 1;
                        (if ll < 0 { -m } else { 0 }, if lh > 0 { m } else { 0 })
                    }
                })
            }
            _ => None,
        }
    }

    /// Whether this node's [`Self::exact_interval`], where it has one, lies in
    /// its type, so the kernel's check into the type makes no NULL.
    fn fits_type(&self, t: &(impl LeafTyping<R> + ?Sized)) -> bool {
        self.exact_interval(t).is_none_or(|(lo, hi)| {
            let (min, max) = type_range(self.infer_ty(t));
            min <= lo && hi <= max
        })
    }

    /// Whether the expression can never evaluate to NULL, a leaf reference
    /// declared through `t`. Each arm mirrors which
    /// engine kernels make a NULL of their own from non-NULL operands.
    /// Conservative: `false` is always safe.
    pub(crate) fn never_null(&self, t: &(impl LeafTyping<R> + ?Sized)) -> bool {
        let go = |e: &BExpr<R>| e.never_null(t);
        // An operand of type `from` that lowering brings to `to` unchecked, and
        // scales up to `to`'s DECIMAL places inside `i64`.
        let whole = |e: &BExpr<R>, from: ColType, to: ColType| {
            let scaled_fits = match RegClass::of(to) {
                RegClass::Dec(s) if s > from.scale => {
                    let (lo, hi) = e.scaled_range(s - from.scale, t);
                    let (min, max) = FixedInt::I64.range();
                    min <= lo && hi <= max
                }
                _ => true,
            };
            go(e) && scaled_fits && range_step(from, to, || e.int_range(t)) == RangeStep::None
        };
        // A kernel's result outside its type is NULL.
        self.fits_type(t)
            && match self {
                BExpr::ColRef(r) => !t.decl(r).1,
                BExpr::LitInt(_)
                | BExpr::LitDec { .. }
                | BExpr::LitFloat { .. }
                | BExpr::LitStr(_)
                | BExpr::LitWide(_)
                | BExpr::LitBool(_)
                | BExpr::LitTemporal { .. } => true,
                BExpr::LitNull => false,
                BExpr::BinOp(l, BinOp::And | BinOp::Or, r) => go(l) && go(r),
                // A concatenation past `u32::MAX` bytes is NULL.
                BExpr::BinOp(_, BinOp::Concat, _) => false,
                // Two exact numbers of different types, one a DECIMAL, compare each
                // as it is.
                BExpr::BinOp(l, op, r)
                    if op.as_cmp().is_some() && finer_exact_type(operand_ty_pair(l, r, t)).is_some() =>
                {
                    go(l) && go(r)
                }
                BExpr::BinOp(l, op, r) => {
                    let (lt, rt) = operand_ty_pair(l, r, t);
                    // A zero divisor is NULL.
                    let divides = !matches!(op, BinOp::Div | BinOp::Mod) || {
                        let (rl, rh) = r.int_range(t);
                        rl > 0 || rh < 0
                    };
                    divides && bin_types(*op, lt, rt).is_ok_and(|t| whole(l, lt, t.l) && whole(r, rt, t.r))
                }
                BExpr::Not(inner) => go(inner),
                BExpr::NullTest { .. } => true,
                BExpr::Case { branches, else_ } => {
                    let blend = blended(case_results(branches, else_), t);
                    case_results(branches, else_).all(|e| whole(e, e.infer_ty(t), blend))
                }
                // Past a NEG or ABS outside its type, no numeric kernel, LIKE or
                // TRIM introduces a NULL of its own.
                BExpr::Func { arg, .. } | BExpr::Like { s: arg, .. } | BExpr::TrimCall { s: arg, .. } => go(arg),
                BExpr::Calendar { op, arg } => !op.may_null() && go(arg),
                // Each item is compared with `inner` as `=` compares the pair.
                BExpr::InList { inner, items } => items.iter().all(|item| {
                    let (lt, rt) = operand_ty_pair(inner, item, t);
                    bin_types(BinOp::Eq, lt, rt).is_ok_and(|t| whole(inner, lt, t.l) && whole(item, rt, t.r))
                }),
                // GREATEST/LEAST skip a NULL argument, one a range check made included.
                BExpr::MinMaxN { args, .. } => {
                    let blend = blended(args.iter(), t);
                    args.iter().any(|a| whole(a, a.infer_ty(t), blend))
                }
                BExpr::StrCall { f, args } => !f.may_null(args.len()) && args.iter().all(go),
                // Text is a total rendering of any scalar, and an integer cast to an
                // integer type its range lies in keeps it; every other cast can
                // refuse a value.
                BExpr::Cast { expr, to } if to.tc == TypeCode::String => go(expr),
                BExpr::Cast { expr, to } if is_plain_int(expr.infer_ty(t).tc) && is_plain_int(to.tc) => go(expr),
                BExpr::Cast { .. } | BExpr::ConcatN { .. } => false,
            }
    }
}

impl<R> BExpr<R> {
    /// Rebuild the expression structurally, replacing each `ColRef` by whatever
    /// `leaf` returns for it — another leaf, or a whole sub-expression. The one
    /// rebuilding walk (`for_each_ref` reads, `infer_ty` types); the match
    /// is exhaustive.
    pub(crate) fn try_rebuild<S, E>(&self, leaf: &mut impl FnMut(&R) -> Result<BExpr<S>, E>) -> Result<BExpr<S>, E> {
        let mut go = |e: &BExpr<R>| e.try_rebuild(&mut *leaf);
        Ok(match self {
            BExpr::ColRef(r) => leaf(r)?,
            BExpr::NullTest { inner, want_null } => BExpr::NullTest {
                inner: Box::new(go(inner)?),
                want_null: *want_null,
            },
            BExpr::LitInt(v) => BExpr::LitInt(*v),
            BExpr::LitDec { v, scale } => BExpr::LitDec { v: *v, scale: *scale },
            BExpr::LitFloat { v, dec } => BExpr::LitFloat { v: *v, dec: *dec },
            BExpr::LitStr(s) => BExpr::LitStr(s.clone()),
            BExpr::LitWide(n) => BExpr::LitWide(*n),
            BExpr::LitTemporal { tc, v } => BExpr::LitTemporal { tc: *tc, v: *v },
            BExpr::LitBool(b) => BExpr::LitBool(*b),
            BExpr::LitNull => BExpr::LitNull,
            BExpr::BinOp(l, op, r) => BExpr::BinOp(Box::new(go(l)?), *op, Box::new(go(r)?)),
            BExpr::Not(inner) => BExpr::Not(Box::new(go(inner)?)),
            BExpr::Func { f, arg } => BExpr::Func { f: *f, arg: Box::new(go(arg)?) },
            BExpr::Calendar { op, arg } => BExpr::Calendar { op: *op, arg: Box::new(go(arg)?) },
            BExpr::MinMaxN { is_max, args } => BExpr::MinMaxN {
                is_max: *is_max,
                args: args.iter().map(&mut go).collect::<Result<_, E>>()?,
            },
            BExpr::Cast { expr, to } => BExpr::Cast { expr: Box::new(go(expr)?), to: *to },
            BExpr::Case { branches, else_ } => BExpr::Case {
                branches: branches
                    .iter()
                    .map(|(c, r)| Ok((go(c)?, go(r)?)))
                    .collect::<Result<_, E>>()?,
                else_: Box::new(go(else_)?),
            },
            BExpr::InList { inner, items } => BExpr::InList {
                inner: Box::new(go(inner)?),
                items: items.iter().map(&mut go).collect::<Result<_, E>>()?,
            },
            BExpr::StrCall { f, args } => BExpr::StrCall {
                f: *f,
                args: args.iter().map(&mut go).collect::<Result<_, E>>()?,
            },
            BExpr::TrimCall { s, mode, set } => BExpr::TrimCall {
                s: Box::new(go(s)?),
                mode: *mode,
                set: set.clone(),
            },
            BExpr::Like { s, pattern, ci } => BExpr::Like {
                s: Box::new(go(s)?),
                pattern: pattern.clone(),
                ci: *ci,
            },
            BExpr::ConcatN { args } => BExpr::ConcatN {
                args: args.iter().map(&mut go).collect::<Result<_, E>>()?,
            },
        })
    }

    /// [`Self::try_rebuild`] for a `leaf` that cannot fail.
    pub(crate) fn rebuild<S>(&self, leaf: &mut dyn FnMut(&R) -> BExpr<S>) -> BExpr<S> {
        let Ok(out) = self.try_rebuild::<S, Infallible>(&mut |r| Ok(leaf(r)));
        out
    }

    /// Visit every leaf reference (the `ColRef` positions), depth-first. The
    /// one reference-collection walk.
    pub(crate) fn for_each_ref(&self, f: &mut impl FnMut(&R)) {
        match self {
            BExpr::ColRef(r) => f(r),
            _ => self.for_each_child(&mut |c| c.for_each_ref(&mut *f)),
        }
    }

    /// Whether any leaf reference satisfies `p`.
    pub(crate) fn any_ref(&self, p: impl Fn(&R) -> bool) -> bool {
        let mut hit = false;
        self.for_each_ref(&mut |r| hit = hit || p(r));
        hit
    }

    /// Visit each direct sub-expression, in order.
    pub(crate) fn for_each_child(&self, f: &mut impl FnMut(&Self)) {
        match self {
            BExpr::ColRef(_)
            | BExpr::LitInt(_)
            | BExpr::LitDec { .. }
            | BExpr::LitFloat { .. }
            | BExpr::LitStr(_)
            | BExpr::LitWide(_)
            | BExpr::LitTemporal { .. }
            | BExpr::LitBool(_)
            | BExpr::LitNull => {}
            BExpr::NullTest { inner: e, .. }
            | BExpr::Not(e)
            | BExpr::Func { arg: e, .. }
            | BExpr::Calendar { arg: e, .. }
            | BExpr::Cast { expr: e, .. }
            | BExpr::TrimCall { s: e, .. }
            | BExpr::Like { s: e, .. } => f(e),
            BExpr::MinMaxN { args, .. } | BExpr::StrCall { args, .. } | BExpr::ConcatN { args } => {
                args.iter().for_each(f)
            }
            BExpr::BinOp(l, _, r) => {
                f(l);
                f(r);
            }
            BExpr::Case { branches, else_ } => {
                for (c, r) in branches {
                    f(c);
                    f(r);
                }
                f(else_);
            }
            BExpr::InList { inner, items } => {
                f(inner);
                items.iter().for_each(f);
            }
        }
    }
}

#[derive(Clone, Debug, Copy, PartialEq, Eq)]
pub(crate) enum BinOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Eq,
    Ne,
    Gt,
    Ge,
    Lt,
    Le,
    And,
    Or,
    /// SQL `||`. NULL-propagating, unlike `CONCAT`.
    Concat,
    /// `POWER(a, b)`: always float, whatever the operands. No operator
    /// spelling — the generic dialect reads `^` as XOR.
    Pow,
}

impl BinOp {
    /// The six ordering/equality operators — the ones defined on every scalar
    /// domain, and the only ones defined on strings — mapped to the opcode that
    /// computes them. The single spelling of that set: returning the `CmpOp`
    /// rather than a `bool` means the lowerer reads the mapping off this one
    /// match instead of re-enumerating the six with a catch-all arm.
    pub(crate) fn as_cmp(self) -> Option<gnitz_expr::CmpOp> {
        use gnitz_expr::CmpOp;
        match self {
            BinOp::Eq => Some(CmpOp::Eq),
            BinOp::Ne => Some(CmpOp::Ne),
            BinOp::Lt => Some(CmpOp::Lt),
            BinOp::Le => Some(CmpOp::Le),
            BinOp::Gt => Some(CmpOp::Gt),
            BinOp::Ge => Some(CmpOp::Ge),
            _ => None,
        }
    }

    /// The four ordering operators, mapped to the relation a range join key
    /// carries — [`Self::as_cmp`]'s shape and rationale.
    pub(crate) fn as_range_rel(self) -> Option<gnitz_wire::RangeRel> {
        use gnitz_wire::RangeRel;
        match self {
            BinOp::Lt => Some(RangeRel::Lt),
            BinOp::Le => Some(RangeRel::Le),
            BinOp::Gt => Some(RangeRel::Gt),
            BinOp::Ge => Some(RangeRel::Ge),
            _ => None,
        }
    }

    /// The five integer arithmetic operators, mapped to the opcode operand that
    /// computes them — [`Self::as_cmp`]'s shape and rationale.
    pub(crate) fn as_int_arith(self) -> Option<gnitz_expr::IntArithOp> {
        use gnitz_expr::IntArithOp;
        match self {
            BinOp::Add => Some(IntArithOp::Add),
            BinOp::Sub => Some(IntArithOp::Sub),
            BinOp::Mul => Some(IntArithOp::Mul),
            BinOp::Div => Some(IntArithOp::Div),
            BinOp::Mod => Some(IntArithOp::Mod),
            _ => None,
        }
    }

    /// [`Self::as_int_arith`]'s float twin. `Mod` is absent: SQL defines no
    /// float modulo, and the float opcode space has none.
    pub(crate) fn as_float_arith(self) -> Option<gnitz_expr::FloatArithOp> {
        use gnitz_expr::FloatArithOp;
        match self {
            BinOp::Add => Some(FloatArithOp::Add),
            BinOp::Sub => Some(FloatArithOp::Sub),
            BinOp::Mul => Some(FloatArithOp::Mul),
            BinOp::Div => Some(FloatArithOp::Div),
            BinOp::Pow => Some(FloatArithOp::Pow),
            _ => None,
        }
    }

    /// The order-reversing converse: `x OP y` ⟺ `y OP.converse() x`. Only the
    /// four ordering operators flip; `Eq`/`Ne` are symmetric and every other
    /// operator (where operand order is not a comparison at all) passes through
    /// unchanged, so callers that transpose a whole expression can apply this
    /// unconditionally.
    pub(crate) fn converse(self) -> BinOp {
        match self {
            BinOp::Lt => BinOp::Gt,
            BinOp::Gt => BinOp::Lt,
            BinOp::Le => BinOp::Ge,
            BinOp::Ge => BinOp::Le,
            other => other,
        }
    }
}

#[cfg(test)]
#[path = "tests/ir.rs"]
mod tests;
