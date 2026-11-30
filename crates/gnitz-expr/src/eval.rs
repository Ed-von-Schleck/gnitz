//! The evaluator ([`Evaluator`]) wrapped for a filter ([`RowFilter`]) and for a
//! scalar ([`ScalarEval`]), each exposing only its own read-back. A map's
//! wrapper, [`crate::MapEval`], is in `map.rs`.
//!
//! Row ranges are half-open everywhere in this file: `end` is EXCLUSIVE.

use std::ops::Range;

use gnitz_wire::{FixedInt, KeyRange, PkKeys, TypeCode};

use crate::map::{Emit, EmitStore};
use crate::morsel::{Evaluator, MorselOut, NULL_WORDS_PER_REG};
use crate::program::ReadAs;
use crate::range::RangeMembership;
#[cfg(test)]
use crate::simd::Level;
use crate::{BatchView, EvalError, ExprValidateErr, LogicalProgram, MapTarget, OnEvalError, SchemaDescriptor, Sink};

/// One row's result of a [`ScalarEval`], in the shape its result register's
/// class fixes; `None` for SQL NULL.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScalarCell<'a> {
    /// An integer; a float result is its `f64` bit pattern.
    Int(Option<i128>),
    Str(Option<&'a [u8]>),
}

/// The only way to obtain an evaluator: each constructor resolves the program
/// against the schemas it will run on, which is what checks it against them.
impl LogicalProgram {
    /// A filter predicate; its result must not be a string.
    pub fn resolve_filter(
        &self,
        schema: &SchemaDescriptor,
        on_error: OnEvalError,
    ) -> Result<RowFilter, ExprValidateErr> {
        let [Sink::Reg(r)] = self.sinks()[..] else {
            return Err(ExprValidateErr::OutputRoleMismatch);
        };
        if self.is_str(r) {
            return Err(ExprValidateErr::RegClassMismatch { reg: r.0 });
        }
        let prog = self.resolve_program(schema, ReadAs::Bool, on_error)?;
        let pred = FilterEval {
            ev: Evaluator::new(prog),
            result_reg: r.0 as usize,
        };
        Ok(RowFilter { pred: Some(pred), ..Default::default() })
    }

    /// A scalar expression, one value per row. A second sink is the value the
    /// first converts: under [`OnEvalError::Refuse`], an error the source does
    /// not carry is the conversion's, refused with the source's value.
    pub fn resolve_scalar(
        &self,
        schema: &SchemaDescriptor,
        on_error: OnEvalError,
    ) -> Result<ScalarEval, ExprValidateErr> {
        let (r, source) = match self.sinks()[..] {
            [Sink::Reg(r)] => (r, None),
            [Sink::Reg(r), Sink::Reg(s)] if !self.is_str(s) => (r, Some(s)),
            _ => return Err(ExprValidateErr::OutputRoleMismatch),
        };
        let prog = self.resolve_program(schema, ReadAs::Value, on_error)?;
        let class = match (self.is_str(r), prog.is_u64(r.0)) {
            (true, _) => ResultClass::Str,
            (false, true) => ResultClass::Unsigned,
            (false, false) => ResultClass::Signed,
        };
        let source = source.map(|s| (s.0 as usize, prog.is_u64(s.0)));
        Ok(ScalarEval {
            ev: Evaluator::new(prog),
            result_reg: r.0 as usize,
            class,
            source,
        })
    }
}

// ---------------------------------------------------------------------------
// RowFilter
// ---------------------------------------------------------------------------

/// A predicate's evaluator and the register its verdict lands in.
#[derive(Clone)]
struct FilterEval {
    ev: Evaluator,
    result_reg: usize,
}

/// Which rows of a batch survive a predicate, a range walk and a key exclusion,
/// each optional.
#[derive(Clone, Default)]
pub struct RowFilter {
    pred: Option<FilterEval>,
    walk: Option<RangeMembership>,
    /// Keys at the batch's `pk_stride` whose rows are dropped, as the walk drops
    /// the rows outside it.
    exclude: Option<PkKeys>,
    /// One bit per row of the batch being filtered.
    words: Vec<u64>,
    /// The first evaluation error a verdict of a row inside the walk met.
    failure: Option<EvalError>,
    /// The runs [`Self::ranges`] returns.
    runs: Vec<(usize, usize)>,
}

/// The run capacity a filter keeps between calls: a buffer grown past it is
/// dropped at the next call rather than held for the filter's lifetime.
const RETAIN_RUNS: usize = 4096;

impl RowFilter {
    /// A read's filter: its wire predicate (empty for none), and the walk its
    /// source did not apply.
    pub fn for_read(
        predicate: &[u8],
        walk: Option<&KeyRange>,
        schema: &SchemaDescriptor,
        on_error: OnEvalError,
    ) -> Result<Self, ExprValidateErr> {
        let mut f = match predicate.is_empty() {
            true => RowFilter::default(),
            false => LogicalProgram::from_blob(predicate)?.resolve_filter(schema, on_error)?,
        };
        f.walk = walk.map(|r| RangeMembership::new(r, schema)).transpose()?;
        Ok(f)
    }

    /// This filter, dropping besides every row whose PK is one of `keys`, which
    /// are at the filtered batches' `pk_stride`. An excluded row's verdict
    /// refuses nothing, as a row outside the walk's does not.
    pub fn excluding(mut self, keys: Option<PkKeys>) -> Self {
        self.exclude = keys;
        self
    }

    /// Whether every row survives: no predicate, no walk and no exclusion.
    pub fn keeps_all(&self) -> bool {
        self.pred.is_none() && self.walk.is_none() && self.exclude.is_none()
    }

    /// Whether an evaluation error can reach a verdict, which
    /// [`Self::failure`] then reads back: never under [`OnEvalError::Null`],
    /// which drops each such row as it drops any NULL verdict.
    pub fn may_refuse(&self) -> bool {
        self.pred.as_ref().is_some_and(|p| p.ev.may_fail(p.result_reg))
    }

    /// The first evaluation error a verdict met, of a row the walk admits.
    pub fn failure(&self) -> Option<EvalError> {
        self.failure
    }

    /// The surviving rows of `mb` as maximal runs, held by the filter until its
    /// next call; a caller may rewrite them in place.
    pub fn ranges(&mut self, mb: &dyn BatchView) -> &mut [(usize, usize)] {
        self.ranges_in(mb, 0..mb.row_count())
    }

    /// [`Self::ranges`] over the rows `rows` of `mb` alone, each run in `mb`'s
    /// row numbers.
    pub fn ranges_in(&mut self, mb: &dyn BatchView, rows: Range<usize>) -> &mut [(usize, usize)] {
        if self.runs.capacity() > RETAIN_RUNS {
            self.runs = Vec::new();
        }
        self.runs.clear();
        let (start, n) = (rows.start, rows.len());
        if self.keeps_all() {
            if n > 0 {
                self.runs.push((start, rows.end));
            }
            return &mut self.runs;
        }
        self.mark(mb, rows);
        gnitz_wire::set_bit_runs(self.words.iter().copied(), n, &mut self.runs);
        for run in &mut self.runs {
            *run = (run.0 + start, run.1 + start);
        }
        &mut self.runs
    }

    /// One bit per row of `rows` of `mb`, bit `i` set when row `rows.start + i`
    /// survives; the bits of the last word at or past `rows.len()` are unspecified.
    pub fn mark(&mut self, mb: &dyn BatchView, rows: Range<usize>) -> &[u64] {
        let RowFilter { pred, walk, exclude, words, failure, .. } = self;
        let n = rows.len();
        words.resize(n.div_ceil(64), 0);
        // The walk and the exclusion first, so a verdict is cut to them in its
        // own morsel, while the morsel's registers can still say what reached it.
        let walks = walk.is_some() || exclude.is_some();
        words.fill(u64::MAX);
        if let Some(w) = walk {
            w.and_into(mb, rows.clone(), words);
        }
        if let Some(keys) = exclude {
            clear_excluded(keys, mb, rows.clone(), words);
        }
        let Some(FilterEval { ev, result_reg }) = pred else {
            return words;
        };
        let r = *result_reg;
        ev.eval_morsels(mb, rows.start, n, |rel_start, mo| {
            let span = &mut words[rel_start / 64..][..mo.rows().div_ceil(64)];
            let mut walked = [u64::MAX; NULL_WORDS_PER_REG];
            if walks {
                walked[..span.len()].copy_from_slice(span);
            }
            mo.filter_words(r, span);
            if walks {
                for (v, &w) in span.iter_mut().zip(&walked) {
                    *v &= w;
                }
            }
            if mo.raised() && failure.is_none() {
                let first = (mo.fail_words(r).zip(walked).enumerate())
                    .find_map(|(w, (f, k))| (f & k != 0).then(|| w * 64 + (f & k).trailing_zeros() as usize));
                *failure = first.map(|i| mo.failure(r, i));
            }
        });
        words
    }
}

/// Clear the bit of every row of `rows` of `mb` whose PK is one of `keys`, one
/// bit per row, bit `i` for row `rows.start + i`.
fn clear_excluded(keys: &PkKeys, mb: &dyn BatchView, rows: Range<usize>, words: &mut [u64]) {
    let (pk, stride) = mb.pk_region();
    debug_assert_eq!(stride, keys.stride(), "an exclusion keyed at the batch's pk_stride");
    let Some((first, last)) = keys.bounds() else {
        return;
    };
    for (i, row) in rows.enumerate() {
        let key = &pk[row * stride..(row + 1) * stride];
        if key >= first && key <= last && keys.contains(key) {
            words[i / 64] &= !(1u64 << (i % 64));
        }
    }
}

// ---------------------------------------------------------------------------
// ScalarEval
// ---------------------------------------------------------------------------

/// How a scalar's result register reads back.
#[derive(Clone, Copy)]
enum ResultClass {
    Signed,
    Unsigned,
    Str,
}

/// A scalar expression: one value per row.
pub struct ScalarEval {
    ev: Evaluator,
    result_reg: usize,
    class: ResultClass,
    /// The register the result converts, and whether it reads as unsigned.
    source: Option<(usize, bool)>,
}

/// Why a [`ScalarEval`] refused a row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// The conversion has no value of its target type for the source value, as
    /// the source register reads it.
    OutOfRange(i128),
    /// An evaluation error reached the result.
    Failed(EvalError),
}

impl ScalarEval {
    /// Why the first row of `out` the evaluator refuses is refused: a failure
    /// the source does not carry is the conversion's own.
    fn refused(source: Option<(usize, bool)>, result: usize, out: &MorselOut<'_>) -> Option<Refusal> {
        let value = |src: usize, unsigned: bool, i: usize| {
            let v = out.reg_values(src)[i];
            Refusal::OutOfRange(if unsigned { i128::from(v as u64) } else { i128::from(v) })
        };
        if !out.raised() {
            return None;
        }
        let i = out.first_failed(result)?;
        Some(match source {
            Some((src, unsigned)) if !out.failed(src, i) => value(src, unsigned, i),
            _ => Refusal::Failed(out.failure(result, i)),
        })
    }

    /// `f(value)` for every row of `mb`, in row order; refused with the source
    /// value of the first row the conversion refused, `f` having seen the rows
    /// of every morsel before it.
    pub fn for_each(&mut self, mb: &dyn BatchView, mut f: impl FnMut(ScalarCell<'_>)) -> Result<(), Refusal> {
        let (r, class, source) = (self.result_reg, self.class, self.source);
        let mut res = Ok(());
        self.ev.eval_morsels(mb, 0, mb.row_count(), |_, out| {
            if res.is_err() {
                return;
            }
            if let Some(v) = Self::refused(source, r, out) {
                res = Err(v);
                return;
            }
            let rows = 0..out.rows();
            let some = |i| !out.is_null(r, i);
            match class {
                ResultClass::Str => rows.for_each(|i| f(ScalarCell::Str(some(i).then(|| out.str_bytes(r, i))))),
                class => {
                    let vals = out.reg_values(r);
                    let unsigned = matches!(class, ResultClass::Unsigned);
                    rows.for_each(|i| {
                        let x = vals[i];
                        f(ScalarCell::Int(some(i).then(|| match unsigned {
                            true => i128::from(x as u64),
                            false => i128::from(x),
                        })))
                    })
                }
            }
        });
        res
    }

    /// Write each row of `mb`'s value into payload slot `slot` of `dst`, whose
    /// region already holds that many cells of `tc`: a string as a German-string
    /// cell, a float's f64 image as an F64 cell or narrowed into an F32 one, any
    /// other value as the low bytes of the integer type `tc` is stored as, which
    /// the program has range-checked it into. A NULL row's cell is zeroed and its
    /// null bit set; no bit is cleared. Refused as [`Self::for_each`] is, the slot
    /// then partly written.
    pub fn write_slot(
        &mut self,
        mb: &dyn BatchView,
        dst: &mut dyn MapTarget,
        slot: usize,
        tc: TypeCode,
    ) -> Result<(), Refusal> {
        let (reg, source) = (self.result_reg, self.source);
        let store = match (self.class, tc) {
            (ResultClass::Str, _) => EmitStore::Str,
            (_, TypeCode::F64) => EmitStore::W8,
            (_, TypeCode::F32) => EmitStore::F32,
            _ => EmitStore::int(
                FixedInt::from_type_code(tc).expect("a scalar is stored only into a float or integer-stored slot"),
            ),
        };
        let e = Emit { reg, slot, store };
        let mut res = Ok(());
        self.ev.eval_morsels(mb, 0, mb.row_count(), |row0, out| {
            if res.is_err() {
                return;
            }
            if let Some(v) = Self::refused(source, reg, out) {
                res = Err(v);
                return;
            }
            out.emit(&e, dst.slot_mut(slot), row0);
        });
        res
    }
}

/// The evaluator behind each public type, for tests that read its nullable
/// registers or switch its arm and level. A filter without a predicate has no
/// evaluator.
#[cfg(test)]
pub(crate) trait Resolved {
    fn ev(&self) -> Option<&Evaluator>;
    fn ev_mut(&mut self) -> Option<&mut Evaluator>;

    fn null_regs(&self) -> crate::program::RegMask {
        self.ev().map_or(0, |ev| ev.prog().null_regs())
    }

    fn set_arm(&mut self, null_regs: crate::program::RegMask, level: Level) {
        if let Some(ev) = self.ev_mut() {
            ev.set_arm(null_regs, level)
        }
    }
}

#[cfg(test)]
impl Resolved for RowFilter {
    fn ev(&self) -> Option<&Evaluator> {
        self.pred.as_ref().map(|p| &p.ev)
    }
    fn ev_mut(&mut self) -> Option<&mut Evaluator> {
        self.pred.as_mut().map(|p| &mut p.ev)
    }
    fn set_arm(&mut self, null_regs: crate::program::RegMask, level: Level) {
        if let Some(p) = &mut self.pred {
            p.ev.set_arm(null_regs, level);
        }
        if let Some(w) = &mut self.walk {
            w.level = level;
        }
    }
}

#[cfg(test)]
impl Resolved for ScalarEval {
    fn ev(&self) -> Option<&Evaluator> {
        Some(&self.ev)
    }
    fn ev_mut(&mut self) -> Option<&mut Evaluator> {
        Some(&mut self.ev)
    }
}

#[cfg(test)]
#[path = "tests/eval.rs"]
mod tests;

#[cfg(test)]
#[path = "benches/eval.rs"]
mod bench;
