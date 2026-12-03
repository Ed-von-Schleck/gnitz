use std::convert::Infallible;

use gnitz_expr::CalendarOp;
use gnitz_wire::{
    ColType, ColumnDef, FixedInt, FloatText, MAX_DECIMAL_SCALE, MICROS_PER_DAY, TypeCode, VALUE_TEXT_MAX, write_date,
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
/// `ColRef` carries. `R` has two instantiations: `usize` (the [`BoundExpr`]
/// alias), a resolved column index into a batch schema, which a written
/// constant is bound as too; and `ColId`, the view path's column identity that
/// survives every tree the binder builds.
/// `PartialEq` is structural equality over the *bound* form — what makes "the same
/// expression written twice" decidable after names resolve, so `t.a + b` and
/// `a + b` are one expression.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum BExpr<R> {
    ColRef(R),
    /// A numeric literal with an exact value, typed by [`Num::ty`]; a DECIMAL
    /// or integer constant folds to one too.
    LitNum(Num),
    /// A DOUBLE with no exact value: a numeric literal past `i128` or
    /// [`gnitz_wire::MAX_DECIMAL_TEXT_SCALE`] fractional digits, or a constant
    /// folded to a float.
    LitFloat(F64Bits),
    LitStr(String),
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
    fn may_null(self, args: usize) -> bool {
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

/// A numeric literal's exact value, `±mag · 10^-scale`: an integer where
/// `scale` is `None`, else a fractional or exponent literal at its written
/// scale, so `1e3` is not `1000`. A column of any integer type, U128 included,
/// reads its value from this without a width it may not fit. Zero is never
/// negative, so equal values compare equal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Num {
    pub(crate) mag: u128,
    neg: bool,
    pub(crate) scale: Option<u8>,
}

impl Num {
    pub(crate) fn new(mag: u128, neg: bool, scale: Option<u8>) -> Self {
        Num { mag, neg: neg && mag != 0, scale }
    }

    pub(crate) fn int(v: i128) -> Self {
        Num::new(v.unsigned_abs(), v < 0, None)
    }

    pub(crate) fn dec(unscaled: i128, scale: u8) -> Self {
        Num::new(unscaled.unsigned_abs(), unscaled < 0, Some(scale))
    }

    pub(crate) fn is_negative(self) -> bool {
        self.neg
    }

    pub(crate) fn to_u64(self) -> Option<u64> {
        (!self.neg).then(|| u64::try_from(self.mag).ok()).flatten()
    }

    /// The unscaled value.
    pub(crate) fn to_i128(self) -> Option<i128> {
        match self.neg {
            true => 0i128.checked_sub_unsigned(self.mag),
            false => i128::try_from(self.mag).ok(),
        }
    }

    pub(crate) fn to_i64(self) -> Option<i64> {
        self.to_i128().and_then(|v| i64::try_from(v).ok())
    }

    /// The value of an integer literal that fits `i64`.
    pub(crate) fn as_int(self) -> Option<i64> {
        self.scale.is_none().then(|| self.to_i64()).flatten()
    }

    /// The value as a float column holds it, rounded once.
    pub(crate) fn to_f64(self) -> f64 {
        let v = match self.scale.unwrap_or(0) {
            0 => self.mag as f64,
            // Every operand exact, so the quotient rounds once; past them, parsed
            // from text, which rounds once where `mag / 10^s` would twice.
            s if self.mag <= 1 << 53 && s <= 22 => self.mag as f64 / 10f64.powi(s.into()),
            s => format!("{}e-{s}", self.mag)
                .parse()
                .expect("a decimal's text parses as a float"),
        };
        if self.neg { -v } else { v }
    }

    /// An integer is an INT where it fits one, as in PostgreSQL (`int_col + 1`
    /// is INT arithmetic), else a BIGINT, or a U64 past `i64` up to
    /// `u64::MAX`; one past that no register holds, so lowering refuses it. A
    /// fraction is a DECIMAL at its written scale, as PostgreSQL types it
    /// NUMERIC, where a DECIMAL holds it, else a DOUBLE.
    pub(crate) fn ty(self) -> ColType {
        match (self.scale, self.to_i64()) {
            (None, Some(v)) if i32::try_from(v).is_ok() => ColType::of(TypeCode::I32),
            (None, None) if self.to_u64().is_some() => ColType::of(TypeCode::U64),
            (None, _) => ColType::of(TypeCode::I64),
            (Some(scale), Some(_)) if scale <= MAX_DECIMAL_SCALE => ColType::decimal(scale),
            (Some(_), _) => ColType::of(TypeCode::F64),
        }
    }
}

/// Plain decimal text with exactly `scale` fractional digits.
impl std::fmt::Display for Num {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let sign = if self.neg { "-" } else { "" };
        let scale = usize::from(self.scale.unwrap_or(0));
        if scale == 0 {
            return write!(f, "{sign}{}", self.mag);
        }
        let digits = format!("{:0>width$}", self.mag, width = scale + 1);
        let (int, frac) = digits.split_at(digits.len() - scale);
        write!(f, "{sign}{int}.{frac}")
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

/// The type two operands are both brought to where one node combines them —
/// a CASE's results, GREATEST's arguments, a set operation's columns — or
/// `None` where they are of different families. Two integers meet at the
/// narrowest integer of at most 8 bytes holding both, as PostgreSQL types
/// `smallint + int` as `int`; an integer meets a DECIMAL at its scale, and
/// any exact number a float at F64; a DATE meets a TIMESTAMP at the finer
/// unit, and either an integer at its own type.
pub(crate) fn unify_blend_type(a: ColType, b: ColType) -> Option<ColType> {
    use TypeCode as T;
    let numeric = |t: ColType| t.tc.is_float() || t.is_decimal() || is_plain_int(t.tc);
    Some(match (a.tc, b.tc) {
        _ if numeric(a) && numeric(b) => match () {
            _ if a.tc.is_float() || b.tc.is_float() => ColType::of(T::F64),
            _ if a.is_decimal() || b.is_decimal() => ColType::decimal(a.scale.max(b.scale)),
            // A U64 beside a signed integer, which no integer type holds both
            // of, is read as a U64.
            _ => ColType::of(a.tc.int_join(b.tc).filter(|t| t.is_fixed_int()).unwrap_or(T::U64)),
        },
        _ if a == b => a,
        (T::Date, T::Timestamp) | (T::Timestamp, T::Date) => ColType::of(T::Timestamp),
        // A calendar value absorbs an integer, which is its storage integer.
        (x, y) if x.is_temporal() && is_plain_int(y) => a,
        (x, y) if is_plain_int(x) && y.is_temporal() => b,
        _ => return None,
    })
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

pub(crate) const BOOL: ColType = ColType::of(TypeCode::Bool);
pub(crate) const STRING: ColType = ColType::of(TypeCode::String);

/// Whether a value of type `t` is computed in a register the engine reads as a
/// `u64`.
fn reads_unsigned(t: ColType) -> bool {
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
    let name = op.sql_name();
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
                "comparison {name} between {lt} and {rt}; CAST one side to the other's type"
            )),
            (false, _) => Err(format!("operator {name} is not supported on a BOOLEAN operand")),
        };
    }
    if lt.tc == TypeCode::String || rt.tc == TypeCode::String {
        if lt.is_decimal() || rt.is_decimal() {
            return Err(format!(
                "operator {name} is not supported between a DECIMAL and a string"
            ));
        }
        // Only the comparisons are defined on strings, and one carries no
        // implicit cast. The operator is reported before the operand types, so
        // `strcol + 1` reads as "no such operator on strings" rather than as a
        // demand that its right-hand side become one.
        if !is_cmp {
            return Err(format!("operator {name} is not supported on a string operand"));
        }
        if !(lt.tc.is_german_string() && rt.tc.is_german_string()) {
            return Err(format!(
                "comparison {name} against a string needs both operands to be strings"
            ));
        }
        return both(string, int);
    }
    let blend = unify_blend_type(lt, rt)
        .ok_or_else(|| format!("operator {name} between {lt} and {rt}; CAST one side to the other's type"))?;
    if blend.tc.is_temporal() {
        let out = match is_cmp {
            true => BOOL,
            false => temporal_arith_type(op, lt, rt)
                .ok_or_else(|| format!("operator {name} is not supported on a DATE/TIMESTAMP operand"))?,
        };
        // Days meet microseconds at TIMESTAMP. Beside an integer, a calendar
        // value is its storage integer; temporal arithmetic is signed, and a
        // comparison reads each side with its own signedness.
        let signed = |t: ColType| if !is_cmp && reads_unsigned(t) { int } else { t };
        return Ok(match lt.tc.is_temporal() && rt.tc.is_temporal() {
            true => BinTypes { l: blend, r: blend, out },
            false => BinTypes { l: signed(lt), r: signed(rt), out },
        });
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

/// Where `(l, r)` are two exact numbers of different types, one a DECIMAL,
/// the DECIMAL they blend to, at the finer one's scale: an equality key or a
/// set operation brings both to it, and a comparison takes each as it is
/// ([`crate::expr_lower`]'s `scaled_cmp`). `None` for any other pair.
pub(crate) fn finer_exact_type(l: ColType, r: ColType) -> Option<ColType> {
    if l == r || !(l.is_decimal() || r.is_decimal()) {
        return None;
    }
    unify_blend_type(l, r).filter(|t| t.is_decimal())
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
/// `Err` names the first two operand types of different families.
pub(crate) fn blended<'e, R: 'e>(
    items: impl Iterator<Item = &'e BExpr<R>>,
    t: &(impl LeafTyping<R> + ?Sized),
) -> Result<ColType, (ColType, ColType)> {
    blend(items.map(|e| (e, e.infer_ty(t))))
}

/// [`blended`] over operands already typed.
fn blend<'e, R: 'e>(items: impl Iterator<Item = (&'e BExpr<R>, ColType)>) -> Result<ColType, (ColType, ColType)> {
    items
        .filter(|(e, _)| !matches!(e, BExpr::LitNull))
        .try_fold(None, |b: Option<ColType>, (_, ty)| {
            let b = b.unwrap_or(ty);
            unify_blend_type(b, ty).map(Some).ok_or((b, ty))
        })
        .map(|b| b.unwrap_or(ColType::of(TypeCode::I64)))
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
    adopt_null((l, l.infer_ty(t)), (r, r.infer_ty(t)))
}

/// [`operand_ty_pair`] over operands already typed.
fn adopt_null<R>((l, lt): (&BExpr<R>, ColType), (r, rt): (&BExpr<R>, ColType)) -> (ColType, ColType) {
    let adopts = |t: ColType| !t.tc.is_temporal() && !t.is_decimal();
    match (l, r) {
        (BExpr::LitNull, _) if adopts(rt) => (rt, rt),
        (_, BExpr::LitNull) if adopts(lt) => (lt, lt),
        _ => (lt, rt),
    }
}

impl<R> BExpr<R> {
    /// The leaf of a bare `ColRef`, else `None` (a literal or a computed expression).
    pub(crate) fn as_col(&self) -> Option<R>
    where
        R: Copy,
    {
        match self {
            BExpr::ColRef(r) => Some(*r),
            _ => None,
        }
    }

    /// A comparison as `x OP other`, `x` what `pick` makes of an operand — the
    /// left one where it takes it — and the operator its converse where `x` is
    /// the right one.
    pub(crate) fn oriented<'a, T>(&'a self, pick: impl Fn(&'a Self) -> Option<T>) -> Option<(T, BinOp, &'a Self)> {
        let BExpr::BinOp(a, op, b) = self else { return None };
        op.as_cmp()?;
        match pick(a) {
            Some(x) => Some((x, *op, b)),
            None => Some((pick(b)?, op.converse(), a)),
        }
    }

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

    /// The integer literal `v`.
    pub(crate) fn int(v: i64) -> Self {
        BExpr::LitNum(Num::int(v.into()))
    }

    /// The value of an integer literal that fits `i64`.
    pub(crate) fn as_int(&self) -> Option<i64> {
        match self {
            BExpr::LitNum(n) => n.as_int(),
            _ => None,
        }
    }

    /// A numeric literal as a float column's value. A magnitude past `i128` is
    /// included, which a DOUBLE holds and no integer parse would.
    pub(crate) fn float_literal(&self) -> Option<f64> {
        match self {
            BExpr::LitTemporal { v, .. } => Some(*v as f64),
            BExpr::LitFloat(v) => Some(v.0),
            BExpr::LitNum(n) => Some(n.to_f64()),
            _ => None,
        }
    }

    /// Whether this is a literal, NULL included.
    pub(crate) fn is_literal(&self) -> bool {
        matches!(
            self,
            BExpr::LitNum(_)
                | BExpr::LitFloat(_)
                | BExpr::LitStr(_)
                | BExpr::LitTemporal { .. }
                | BExpr::LitBool(_)
                | BExpr::LitNull
        )
    }

    /// A literal as SQL spells it, and so as an error message quotes it: a
    /// fractional one as the exact decimal it spells, a
    /// DATE/TIMESTAMP as its typed string.
    pub(crate) fn literal_text(&self) -> String {
        let buf = &mut [0; VALUE_TEXT_MAX];
        match self {
            BExpr::LitNum(n) => n.to_string(),
            BExpr::LitFloat(v) => FloatText(v.0).to_string(),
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
            BExpr::LitNum(n) => BExpr::LitNum(Num::new(n.mag, !n.neg, n.scale)),
            BExpr::LitFloat(v) => BExpr::LitFloat(F64Bits(-v.0)),
            BExpr::LitNull => BExpr::LitNull,
            other => return Err(other),
        })
    }

    /// The type of the value this node computes, a leaf reference typed through
    /// `t`: [`Self::facts`]'s, read off the node alone where its operands do not
    /// decide it.
    pub(crate) fn infer_ty(&self, t: &(impl LeafTyping<R> + ?Sized)) -> ColType {
        self.own_ty().unwrap_or_else(|| self.facts(t).ty)
    }

    /// The type of this node where its operands do not decide it: a literal's,
    /// a test's BOOLEAN, a CAST's target, a string function's result. `None`
    /// for a node [`Self::facts`] types from its operands.
    fn own_ty(&self) -> Option<ColType> {
        let int = ColType::of(TypeCode::I64);
        Some(match self {
            BExpr::LitNum(n) => n.ty(),
            BExpr::LitNull => int,
            BExpr::LitFloat(_) => ColType::of(TypeCode::F64),
            BExpr::LitStr(_) | BExpr::TrimCall { .. } | BExpr::ConcatN { .. } => STRING,
            BExpr::LitTemporal { tc, .. } => ColType::of(*tc),
            // The literal, the connectives and every test.
            BExpr::LitBool(_)
            | BExpr::Not(_)
            | BExpr::NullTest { .. }
            | BExpr::InList { .. }
            | BExpr::Like { .. }
            | BExpr::BinOp(_, BinOp::And | BinOp::Or, _) => BOOL,
            BExpr::BinOp(_, op, _) if op.as_cmp().is_some() => BOOL,
            BExpr::Calendar { op, .. } if !op.keeps_type() => int,
            BExpr::Cast { to, .. } if to.tc.is_float() => ColType::of(TypeCode::F64),
            BExpr::Cast { to, .. } => *to,
            BExpr::StrCall { f, .. } => ColType::of(f.result_type()),
            BExpr::ColRef(_)
            | BExpr::BinOp(..)
            | BExpr::Case { .. }
            | BExpr::MinMaxN { .. }
            | BExpr::Func { .. }
            | BExpr::Calendar { .. } => return None,
        })
    }

    /// How a column holding this value is declared: its type, and nullable
    /// unless the value is never NULL.
    pub(crate) fn declared(&self, t: &(impl LeafTyping<R> + ?Sized)) -> (ColType, bool) {
        let f = self.facts(t);
        (f.ty, !f.never_null)
    }

    /// Whether the expression can never evaluate to NULL, a leaf reference
    /// declared through `t`.
    pub(crate) fn never_null(&self, t: &(impl LeafTyping<R> + ?Sized)) -> bool {
        self.facts(t).never_null
    }

    /// What typing proves of the value this node computes, each leaf reference
    /// declared through `t`: one pass up the tree, each node's [`Facts`] from
    /// its operands'. Each arm follows what lowering emits for the node, and
    /// which engine kernels make a NULL of their own from non-NULL operands.
    pub(crate) fn facts(&self, t: &(impl LeafTyping<R> + ?Sized)) -> Facts {
        let go = |e: &BExpr<R>| e.facts(t);
        let int = |ty: ColType| matches!(RegClass::of(ty), RegClass::Int | RegClass::Dec(_));
        let refused = (Some(ColType::of(TypeCode::I64)), None, false);
        // The type where the operands decide it, else [`Self::own_ty`]'s; the
        // exact interval of the integer the node computes, before the check
        // into its type, where it has one; and whether neither an operand nor
        // the node's kernel makes a NULL.
        let (derived, exact, never_null) = match self {
            BExpr::ColRef(r) => {
                let (ty, nullable) = t.decl(r);
                (Some(ty), None, !nullable)
            }
            BExpr::LitTemporal { v, .. } => (None, Some((i128::from(*v), i128::from(*v))), true),
            BExpr::LitNum(_) => (None, self.as_int().map(|v| (i128::from(v), i128::from(v))), true),
            // No value at all, so every interval holds it.
            BExpr::LitNull => (None, Some((0, 0)), false),
            BExpr::LitFloat(_) | BExpr::LitStr(_) | BExpr::LitBool(_) | BExpr::NullTest { .. } => (None, None, true),
            // Past a NEG or ABS outside its type, no numeric kernel, LIKE or
            // TRIM introduces a NULL of its own.
            BExpr::Not(e) | BExpr::Like { s: e, .. } | BExpr::TrimCall { s: e, .. } => (None, None, go(e).never_null),
            BExpr::BinOp(l, BinOp::And | BinOp::Or, r) => (None, None, go(l).never_null && go(r).never_null),
            BExpr::BinOp(l, op, r) => {
                let (lf, rf) = (go(l), go(r));
                let (lt, rt) = adopt_null((l, lf.ty), (r, rf.ty));
                match bin_types(*op, lt, rt) {
                    // A pair the operator does not take is refused by lowering.
                    Err(_) => refused,
                    // A concatenation past `u32::MAX` bytes is NULL.
                    Ok(b) if *op == BinOp::Concat => (Some(b.out), None, false),
                    // Two exact numbers of different types, one a DECIMAL,
                    // compare each as it is.
                    Ok(b) if op.as_cmp().is_some() && finer_exact_type(lt, rt).is_some() => {
                        (Some(b.out), None, lf.never_null && rf.never_null)
                    }
                    Ok(b) => {
                        let (lb, rb) = (lf.brought(b.l), rf.brought(b.r));
                        let exact = (int(b.l) && int(b.r)).then(|| arith(*op, lb.range, rb.range)).flatten();
                        // A zero divisor is NULL.
                        let divides = !matches!(op, BinOp::Div | BinOp::Mod) || rf.range.0 > 0 || rf.range.1 < 0;
                        (Some(b.out), exact, divides && lb.never_null && rb.never_null)
                    }
                }
            }
            BExpr::Case { branches, else_ } => {
                let results: Vec<_> = case_results(branches, else_).map(|e| (e, go(e))).collect();
                match blend(results.iter().map(|(e, f)| (*e, f.ty))) {
                    Ok(ty) => (Some(ty), None, results.iter().all(|(_, f)| f.brought(ty).never_null)),
                    Err(_) => refused,
                }
            }
            // GREATEST/LEAST skip a NULL argument, one a range check made included.
            BExpr::MinMaxN { args, .. } => {
                let args: Vec<_> = args.iter().map(|e| (e, go(e))).collect();
                match blend(args.iter().map(|(e, f)| (*e, f.ty))) {
                    Ok(ty) => (Some(ty), None, args.iter().any(|(_, f)| f.brought(ty).never_null)),
                    Err(_) => refused,
                }
            }
            BExpr::Func { f, arg } => {
                let a = go(arg);
                let (lo, hi) = a.range;
                let exact = match f {
                    NumFunc::Unary(FloatUnaryOp::Neg) if int(a.ty) => Some((-hi, -lo)),
                    // ABS of an unsigned value is the value.
                    NumFunc::Unary(FloatUnaryOp::Abs) if int(a.ty) && !a.ty.tc.is_signed_int() => Some((lo, hi)),
                    NumFunc::Unary(FloatUnaryOp::Abs) if int(a.ty) => Some((lo.max(-hi).max(0), hi.max(-lo))),
                    _ => None,
                };
                (Some(f.result_type(a.ty)), exact, a.never_null)
            }
            BExpr::Calendar { op, arg } => {
                let a = go(arg);
                (op.keeps_type().then_some(a.ty), None, !op.may_null() && a.never_null)
            }
            // Each item is compared with `inner` as `=` compares the pair.
            BExpr::InList { inner, items } => {
                let i = go(inner);
                let never_null = items.iter().all(|item| {
                    let f = go(item);
                    let (lt, rt) = adopt_null((inner, i.ty), (item, f.ty));
                    bin_types(BinOp::Eq, lt, rt).is_ok_and(|b| i.brought(b.l).never_null && f.brought(b.r).never_null)
                });
                (None, None, never_null)
            }
            BExpr::StrCall { f, args } => (
                None,
                None,
                !f.may_null(args.len()) && args.iter().all(|a| go(a).never_null),
            ),
            // Text is a total rendering of any scalar, and an integer cast to an
            // integer type its range lies in keeps it; every other cast can
            // refuse a value.
            BExpr::Cast { expr, to } => {
                let e = go(expr);
                match to.tc {
                    TypeCode::String => (None, None, e.never_null),
                    tc if is_plain_int(e.ty.tc) && is_plain_int(tc) => (None, Some(e.range), e.never_null),
                    _ => (None, None, false),
                }
            }
            BExpr::ConcatN { .. } => (None, None, false),
        };
        let ty = self
            .own_ty()
            .or(derived)
            .expect("a node `own_ty` leaves untyped is typed from its operands");
        // A kernel's result outside its type is NULL.
        let (min, max) = type_range(ty);
        let (lo, hi) = exact.unwrap_or((min, max));
        Facts {
            ty,
            range: (lo.max(min), hi.min(max)),
            never_null: never_null && min <= lo && hi <= max,
        }
    }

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
            BExpr::LitNum(n) => BExpr::LitNum(*n),
            BExpr::LitFloat(v) => BExpr::LitFloat(*v),
            BExpr::LitStr(s) => BExpr::LitStr(s.clone()),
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
        let Ok(()) = self.try_for_each_ref::<Infallible>(&mut |r| {
            f(r);
            Ok(())
        });
    }

    /// Whether any leaf reference satisfies `p`, stopping at the first that does.
    pub(crate) fn any_ref(&self, p: impl Fn(&R) -> bool) -> bool {
        self.try_for_each_ref(&mut |r| if p(r) { Err(()) } else { Ok(()) })
            .is_err()
    }

    /// [`Self::for_each_ref`], stopping at the first error.
    fn try_for_each_ref<E>(&self, f: &mut impl FnMut(&R) -> Result<(), E>) -> Result<(), E> {
        match self {
            BExpr::ColRef(r) => f(r),
            _ => self.try_for_each_child(&mut |c| c.try_for_each_ref(&mut *f)),
        }
    }

    /// Visit each direct sub-expression, in order, stopping at the first error.
    pub(crate) fn try_for_each_child<E>(&self, f: &mut impl FnMut(&Self) -> Result<(), E>) -> Result<(), E> {
        match self {
            BExpr::ColRef(_)
            | BExpr::LitNum(_)
            | BExpr::LitFloat(_)
            | BExpr::LitStr(_)
            | BExpr::LitTemporal { .. }
            | BExpr::LitBool(_)
            | BExpr::LitNull => Ok(()),
            BExpr::NullTest { inner: e, .. }
            | BExpr::Not(e)
            | BExpr::Func { arg: e, .. }
            | BExpr::Calendar { arg: e, .. }
            | BExpr::Cast { expr: e, .. }
            | BExpr::TrimCall { s: e, .. }
            | BExpr::Like { s: e, .. } => f(e),
            BExpr::MinMaxN { args, .. } | BExpr::StrCall { args, .. } | BExpr::ConcatN { args } => {
                args.iter().try_for_each(f)
            }
            BExpr::BinOp(l, _, r) => {
                f(l)?;
                f(r)
            }
            BExpr::Case { branches, else_ } => {
                for (c, r) in branches {
                    f(c)?;
                    f(r)?;
                }
                f(else_)
            }
            BExpr::InList { inner, items } => {
                f(inner)?;
                items.iter().try_for_each(f)
            }
        }
    }
}

/// What typing proves of the value a node computes ([`BExpr::facts`]).
#[derive(Clone, Copy, Debug)]
pub(crate) struct Facts {
    pub(crate) ty: ColType,
    /// The interval the integer its register holds lies in: the part of the
    /// exact interval of what it computes its type holds — every kernel checks
    /// its result into its type — and its type's range where it has none.
    pub(crate) range: (i128, i128),
    /// It can never be NULL. Conservative: `false` is always safe.
    pub(crate) never_null: bool,
}

impl Facts {
    /// This value as lowering brings it to type `to` ([`crate::expr_lower`]'s
    /// `lower_to`): its register's interval then — a day count as
    /// microseconds, a number at `to`'s finer DECIMAL scale — and never NULL
    /// only if it was, and neither a range step nor a scale-up past `i64`
    /// makes one. A NULL literal brought to the type it adopts beside an
    /// operand ([`operand_ty_pair`]) is NULL either way.
    fn brought(self, to: ColType) -> Facts {
        let from = self.ty;
        let step = range_step(from, to, || self.range);
        let k = match (step, RegClass::of(to)) {
            (RangeStep::ToMicros, _) => i128::from(MICROS_PER_DAY),
            (_, RegClass::Dec(s)) if s > from.scale => 10i128.saturating_pow(u32::from(s - from.scale)),
            _ => 1,
        };
        let (lo, hi) = (self.range.0.saturating_mul(k), self.range.1.saturating_mul(k));
        let (min, max) = FixedInt::I64.range();
        Facts {
            ty: to,
            range: (lo, hi),
            never_null: self.never_null && step == RangeStep::None && (k == 1 || (min <= lo && hi <= max)),
        }
    }
}

/// The exact interval of `l op r` over operands in the intervals `l` and `r`,
/// for an integer arithmetic operator — a quotient or remainder only by a
/// divisor whose interval excludes zero — saturating at `i128`'s bounds, which
/// no type holds. `None` for any other.
fn arith(op: BinOp, (ll, lh): (i128, i128), (rl, rh): (i128, i128)) -> Option<(i128, i128)> {
    let corners = |f: fn(i128, i128) -> i128| {
        let p = [f(ll, rl), f(ll, rh), f(lh, rl), f(lh, rh)];
        (*p.iter().min().expect("four"), *p.iter().max().expect("four"))
    };
    Some(match op {
        BinOp::Add => (ll.saturating_add(rl), lh.saturating_add(rh)),
        BinOp::Sub => (ll.saturating_sub(rh), lh.saturating_sub(rl)),
        BinOp::Mul => corners(i128::saturating_mul),
        BinOp::Div | BinOp::Mod if rl <= 0 && 0 <= rh => return None,
        // Truncating division by a divisor of one sign is monotone in each
        // operand.
        BinOp::Div => corners(i128::saturating_div),
        // A remainder takes the dividend's sign and is smaller than the divisor.
        BinOp::Mod => {
            let m = rl.saturating_abs().max(rh.saturating_abs()) - 1;
            (if ll < 0 { -m } else { 0 }, if lh > 0 { m } else { 0 })
        }
        _ => return None,
    })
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
    /// computes them.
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
    /// carries.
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
    /// computes them.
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

    /// The operator as SQL spells it, which an error names it by.
    pub(crate) fn sql_name(self) -> &'static str {
        match self {
            BinOp::Add => "+",
            BinOp::Sub => "-",
            BinOp::Mul => "*",
            BinOp::Div => "/",
            BinOp::Mod => "%",
            BinOp::Eq => "=",
            BinOp::Ne => "<>",
            BinOp::Gt => ">",
            BinOp::Ge => ">=",
            BinOp::Lt => "<",
            BinOp::Le => "<=",
            BinOp::And => "AND",
            BinOp::Or => "OR",
            BinOp::Concat => "||",
            BinOp::Pow => "POWER",
        }
    }

    /// The comparison's converse: `x OP y` ⟺ `y OP.converse() x` for the six
    /// comparisons, the four ordering ones flipped. Any other operator is
    /// returned as it is, which no transposed operand order makes equal: a
    /// caller reads the result only as a comparison.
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
