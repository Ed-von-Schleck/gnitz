//! The morsel evaluator: `Evaluator` runs a resolved program over a batch one
//! morsel (up to `MORSEL` rows) at a time.
//!
//! `eval_morsel` applies each instruction as a columnar loop over register
//! buffers, reading the batch's regions from a table `Evaluator::eval_morsels`
//! fetches once per call. Base pointers are hoisted outside the inner loop,
//! which is what lets LLVM auto-vectorize the arithmetic opcodes. The loops that
//! end in packed bits or start from them are [`crate::simd`]'s; the string
//! kernels do not vectorize.

use std::cmp::Ordering;
use std::fmt;

use crate::chars::{char_count, char_offset, char_offset_back, reverse_chars};
use crate::map::{Emit, EmitStore};
use crate::program::{
    EvalError, FailInfo, FailOrigin, FailRule, FloatUnaryOp, IntArithOp, IntUnaryOp, PAYLOAD_SLOTS, regs_of,
};
use crate::search::{fields, find, lit_eq};
use crate::simd::{self, LanePred, Level, decode_f64, encode_f64};
use crate::{
    BatchView, CalendarOp, CmpOp, FloatArithOp, Instr, LogicalInstr as L, Reg, ResolvedProgram, TrimMode, calendar,
};
use gnitz_wire::{
    FixedInt, FloatText, Heap, VALUE_TEXT_MAX, compare_german_strings, date_bytes, german_string_content,
    german_string_heap, german_string_inline, low_bits_mask, null_word_get, scaled_bytes, timestamp_bytes,
};

pub(crate) const MORSEL: usize = 256;
const _: () = assert!(MORSEL.is_multiple_of(64), "a morsel owns whole bitmap words");
pub(crate) const NULL_WORDS_PER_REG: usize = MORSEL / 64;

// ---------------------------------------------------------------------------
// EvalScratch — the SoA register file for batch evaluation
// ---------------------------------------------------------------------------

/// One register: a lane per row, and a null bit and a truth bit per row.
///
/// On a cache-line boundary: lanes that start off a 32-byte one split the
/// loaders' stores and the kernels' loads across lines.
#[derive(Clone)]
#[repr(align(64))]
struct RegBuf {
    /// A NULL row's lane holds whatever its branch-free kernel computed. Lanes
    /// past a morsel's last row hold no row; a string register uses none.
    lanes: [i64; MORSEL],
    /// Zero for the scratch's life outside
    /// [`ResolvedProgram::null_regs`](crate::program::ResolvedProgram::null_regs).
    /// Bits past a morsel's last row are undefined.
    nulls: [u64; NULL_WORDS_PER_REG],
    /// Packed truth bits, what a boolean reader reads. Bits past a morsel's last
    /// row are undefined.
    bools: [u64; NULL_WORDS_PER_REG],
    /// A row's bit set where an evaluation error reaches the value
    /// ([`crate::program::FailRule`]). Zero for the scratch's life outside
    /// [`ResolvedProgram::fail_regs`](crate::program::ResolvedProgram::fail_regs).
    /// Bits past a morsel's last row are undefined.
    fails: [u64; NULL_WORDS_PER_REG],
}

/// A resolved program and the register file built for it.
pub(crate) struct Evaluator {
    prog: ResolvedProgram,
    scratch: EvalScratch,
    /// The instruction set [`crate::simd`]'s kernels run at.
    level: Level,
}

/// A clone gets a register file of its own, built fresh: nothing in one outlives
/// the morsel that wrote it.
impl Clone for Evaluator {
    fn clone(&self) -> Self {
        Evaluator::new(self.prog.clone())
    }
}

struct EvalScratch {
    regs: Vec<RegBuf>,
    /// One view per row, per string register.
    str_views: Vec<[StrView; MORSEL]>,
    /// The program's constant bytes, then the bytes this morsel computed.
    str_arena: Vec<u8>,
    /// Whether a failure word may be set: the last morsel raised one.
    fails_dirty: bool,
}

/// String register `reg`'s first `m` views, cut from the flattened file, which
/// is cheaper than slicing its own array (`expr_kernel_bench`).
#[inline(always)]
fn str_lane(views: &[[StrView; MORSEL]], reg: usize, m: usize) -> &[StrView] {
    &views.as_flattened()[reg * MORSEL..][..m]
}

/// The first `m` views of `N` source string registers and of destination `d`,
/// cut from the flattened file as [`str_lane`] is. Every source lies below `d`,
/// as [`Step`] says.
#[inline(always)]
fn split_views<const N: usize>(
    views: &mut [[StrView; MORSEL]],
    srcs: [u16; N],
    d: u16,
    m: usize,
) -> ([&[StrView]; N], &mut [StrView]) {
    let (below, rest) = views.as_flattened_mut().split_at_mut(d as usize * MORSEL);
    let below = &*below;
    (srcs.map(|r| &below[r as usize * MORSEL..][..m]), &mut rest[..m])
}

impl Evaluator {
    pub(crate) fn new(prog: ResolvedProgram) -> Self {
        let level = Level::new();
        Evaluator {
            scratch: EvalScratch::new(&prog, level),
            prog,
            level,
        }
    }

    /// Evaluate rows `start..start + n` of `mb` a morsel at a time, handing `f`
    /// each morsel's registers and its first row's offset from `start`.
    #[inline]
    pub(crate) fn eval_morsels(
        &mut self,
        mb: &dyn BatchView,
        start: usize,
        n: usize,
        mut f: impl FnMut(usize, &MorselOut<'_>),
    ) {
        debug_assert!(
            start + n <= mb.row_count(),
            "eval window {start}..{} past the batch",
            start + n
        );
        let Evaluator { prog, scratch, level } = self;
        #[cfg(debug_assertions)]
        if n > 0 {
            let reads = gnitz_wire::BitIter(prog.read_mask).map(|pi| (pi, prog.read_widths[pi] as usize));
            crate::view::debug_assert_coherent(mb, start, reads);
        }
        // Hoisted: LLVM cannot fold repeated `&dyn` calls.
        let mut cols: [&[u8]; PAYLOAD_SLOTS] = [&[]; PAYLOAD_SLOTS];
        for pi in gnitz_wire::BitIter(prog.read_mask) {
            cols[pi] = mb.col_data(pi, prog.read_widths[pi] as usize);
        }
        let blob = mb.heap().plain().expect("a batch view holds its long values verbatim");
        let bufs = Regions { blob, cols: &cols };
        let mut morsel = Morsel {
            prog,
            null_bmp: mb.null_bmp(),
            bufs,
            pk: mb.pk_region(),
            start,
            m: 0,
            level: *level,
            raised: std::cell::Cell::new(false),
        };
        for rel_start in (0..n).step_by(MORSEL) {
            let m = MORSEL.min(n - rel_start);
            morsel.start = start + rel_start;
            morsel.m = m;
            // A morsel starts with no failure word set, its kernels raise their
            // own, and where one did, one pass in register order carries every
            // operand's into its readers. Out of the instruction loop, which a
            // step per instruction slows for every program
            // (`filter_kernel_bench`); and only past a morsel that raised one,
            // which the usual morsel did not.
            if scratch.fails_dirty {
                for r in regs_of(prog.fail_regs) {
                    scratch.regs[r as usize].fails = [0; NULL_WORDS_PER_REG];
                }
            }
            morsel.raised.set(false);
            eval_morsel(&morsel, scratch);
            let raised = morsel.raised.get();
            if raised {
                for r in regs_of(prog.fail_regs) {
                    carry_failures(prog, &mut scratch.regs, r, m.div_ceil(64));
                }
            }
            scratch.fails_dirty = raised;
            debug_assert!(
                (scratch.regs.iter().enumerate())
                    .all(|(r, reg)| prog.may_null(r as u16) || reg.nulls == [0; NULL_WORDS_PER_REG]),
                "a null word was written outside null_regs",
            );
            f(rel_start, &MorselOut { prog, scratch, bufs, rows: m });
        }
    }

    /// Whether an evaluation error can reach register `reg`'s value and is
    /// kept: see [`ResolvedProgram::fail_regs`].
    pub(crate) fn may_fail(&self, reg: usize) -> bool {
        self.prog.may_fail(reg as u16)
    }

    #[cfg(test)]
    pub(crate) fn prog(&self) -> &ResolvedProgram {
        &self.prog
    }

    /// Test hook: track the null words of the registers in `null_regs`, its
    /// kernels at `level`. Sound for any superset of the resolved mask.
    #[cfg(test)]
    pub(crate) fn set_arm(&mut self, null_regs: crate::program::RegMask, level: Level) {
        self.prog.set_null_regs(null_regs);
        self.level = level;
        self.scratch = EvalScratch::new(&self.prog, level);
    }
}

impl EvalScratch {
    /// The register file with its constant registers written, once and at full
    /// [`MORSEL`] width: no instruction writes them per morsel.
    fn new(prog: &ResolvedProgram, level: Level) -> Self {
        const ZERO: RegBuf = RegBuf {
            lanes: [0; MORSEL],
            nulls: [0; NULL_WORDS_PER_REG],
            bools: [0; NULL_WORDS_PER_REG],
            fails: [0; NULL_WORDS_PER_REG],
        };
        let mut regs = vec![ZERO; prog.num_regs as usize];
        let mut str_views = vec![[StrView::default(); MORSEL]; prog.str_lanes as usize];
        for &(dst, val) in &prog.const_regs {
            let r = &mut regs[dst as usize];
            r.lanes.fill(val);
            if prog.needs_bool_pack(dst) {
                simd::truthy_bits(level, &r.lanes, &mut r.bools);
            }
        }
        for &(dst, off, len) in &prog.const_str_regs {
            str_views[dst as usize].fill(StrView::at(SRC_ARENA, off as usize, len as usize));
        }
        for dst in regs_of(prog.const_nulls) {
            regs[dst as usize].nulls.fill(u64::MAX);
        }
        EvalScratch {
            regs,
            str_views,
            str_arena: prog.const_arena.clone(),
            fails_dirty: false,
        }
    }
}

/// One morsel's results, read out of the register file.
pub(crate) struct MorselOut<'a> {
    prog: &'a ResolvedProgram,
    scratch: &'a EvalScratch,
    bufs: Regions<'a>,
    /// How many rows this morsel covers (always ≥ 1).
    pub(crate) rows: usize,
}

/// A [`MorselOut::first_failure`] mask that admits every row.
pub(crate) const EVERY_ROW: &[u64] = &[u64::MAX; NULL_WORDS_PER_REG];

impl MorselOut<'_> {
    /// AND register `reg` as a filter verdict into `out`, one bit per row: set
    /// where the value is true and not NULL. Bits past the morsel's last row are
    /// undefined.
    pub(crate) fn and_verdicts(&self, reg: usize, out: &mut [u64]) {
        debug_assert_eq!(out.len(), self.rows.div_ceil(64), "one bit per row");
        let r = &self.scratch.regs[reg];
        for (w, word) in out.iter_mut().enumerate() {
            *word &= r.bools[w] & !r.nulls[w];
        }
    }

    /// Whether an evaluation error reaches register `reg`'s value in row `i`.
    pub(crate) fn failed(&self, reg: usize, i: usize) -> bool {
        null_word_get(self.scratch.regs[reg].fails[i / 64], i % 64)
    }

    /// The first row of this morsel, among those whose bit is set in `within`,
    /// where an evaluation error reaches register `reg`'s value, and that
    /// error. None can under [`crate::OnEvalError::Null`].
    #[inline(always)]
    pub(crate) fn first_failure(&self, reg: usize, within: &[u64]) -> Option<(usize, EvalError)> {
        // The usual morsel raised nothing: `fails_dirty` is whether this one did.
        if self.scratch.fails_dirty {
            self.find_failure(reg, within)
        } else {
            None
        }
    }

    #[cold]
    #[inline(never)]
    fn find_failure(&self, reg: usize, within: &[u64]) -> Option<(usize, EvalError)> {
        let fails = &self.scratch.regs[reg].fails[..self.rows.div_ceil(64)];
        let i = (fails.iter().zip(within).enumerate()).find_map(|(w, (&f, &k))| {
            let f = f & k & low_bits_mask(self.rows - w * 64);
            (f != 0).then(|| w * 64 + f.trailing_zeros() as usize)
        })?;
        Some((i, self.failure(reg, i)))
    }

    /// The evaluation error that reaches register `reg` in row `i`: followed
    /// back through the operands that carry it, as each register's
    /// [`FailRule`] carried it forward, to the register that raised it.
    fn failure(&self, mut reg: usize, i: usize) -> EvalError {
        let regs = &self.scratch.regs;
        let failed = |r: u16| null_word_get(regs[r as usize].fails[i / 64], i % 64);
        loop {
            debug_assert!(failed(reg as u16), "no failure reaches register {reg} in row {i}");
            let FailInfo { rule, origin } = self.prog.fails[reg];
            let from = match rule {
                FailRule::Union(mask) => regs_of(mask).find(|&r| failed(r)),
                FailRule::Select { cond, a, b } => {
                    let c = &regs[cond as usize];
                    let take_a = null_word_get(c.bools[i / 64] & !c.nulls[i / 64], i % 64);
                    [cond, if take_a { a } else { b }].into_iter().find(|&r| failed(r))
                }
                FailRule::Bool { a, b, is_or: _ } | FailRule::Skip { a, b } => [a, b].into_iter().find(|&r| failed(r)),
            };
            match (from, origin) {
                (Some(r), _) => reg = r as usize,
                (None, Some(FailOrigin::Fixed(e))) => return e,
                (None, Some(FailOrigin::Quotient { divisor })) => {
                    return match regs[divisor as usize].lanes[i] {
                        0 => EvalError::DivisionByZero,
                        _ => EvalError::Overflow,
                    };
                }
                (None, None) => unreachable!("register {reg} carries a failure none of its operands do"),
            }
        }
    }

    /// Register `reg`'s values for this morsel's rows, in row order.
    #[inline(always)]
    fn reg_values(&self, reg: usize) -> &[i64] {
        &self.scratch.regs[reg].lanes[..self.rows]
    }

    /// Integer register `reg`'s rows, each widened as [`widened`] says.
    #[inline]
    pub(crate) fn int_values(&self, reg: usize) -> impl Fn(usize) -> i128 + Copy + '_ {
        widened(self.reg_values(reg), self.prog.is_u64(reg as u16))
    }

    /// Write emit `e` for this morsel's rows into its slot from `row0`: each
    /// value's low bytes, its truth, or one German-string cell per row with long
    /// bodies appended to the slot's heap. NULL rows are zeroed with their bit set
    /// in `nb`.
    pub(crate) fn emit(&self, e: &Emit, (col, nb, blob): (&mut [u8], &mut [u8], &mut Vec<u8>), row0: usize) {
        let w = e.store.bytes();
        let win = &mut col[row0 * w..(row0 + self.rows) * w];
        match e.store {
            EmitStore::Str => {
                let views = str_lane(&self.scratch.str_views, e.reg, self.rows);
                for (cell, &v) in win.as_chunks_mut::<16>().0.iter_mut().zip(views) {
                    *cell = gnitz_wire::encode_german_string(view_bytes(v, &self.scratch.str_arena, self.bufs), blob);
                }
            }
            EmitStore::W8 => win.copy_from_slice(gnitz_wire::as_le_bytes(self.reg_values(e.reg))),
            EmitStore::W4 => Self::narrow_cells(win, self.reg_values(e.reg), |v| (v as u32).to_le_bytes()),
            EmitStore::W2 => Self::narrow_cells(win, self.reg_values(e.reg), |v| (v as u16).to_le_bytes()),
            EmitStore::W1 => Self::narrow_cells(win, self.reg_values(e.reg), |v| (v as u8).to_le_bytes()),
            EmitStore::Truth => Self::narrow_cells(win, self.reg_values(e.reg), |v| [u8::from(v != 0)]),
            EmitStore::F32 => Self::narrow_cells(win, self.reg_values(e.reg), |v| (decode_f64(v) as f32).to_le_bytes()),
            // Every row is NULL, which its null rows below write.
            EmitStore::Null16 => {}
        }
        self.for_each_null_row(e.reg, |i| {
            win[i * w..(i + 1) * w].fill(0);
            nb[(row0 + i) * 8 + e.slot / 8] |= 1 << (e.slot % 8);
        });
    }

    /// Each value's low `W` bytes, as `to_bytes` truncates them, into its own cell.
    fn narrow_cells<const W: usize>(win: &mut [u8], vals: &[i64], to_bytes: impl Fn(i64) -> [u8; W]) {
        for (dst, v) in win.as_chunks_mut::<W>().0.iter_mut().zip(vals) {
            *dst = to_bytes(*v);
        }
    }

    /// Whether register `reg` is NULL in row `i` of this morsel.
    #[inline(always)]
    pub(crate) fn is_null(&self, reg: usize, i: usize) -> bool {
        debug_assert!(
            i < self.rows,
            "is_null row {i} is outside the morsel's {} rows",
            self.rows
        );
        gnitz_wire::null_word_get(self.scratch.regs[reg].nulls[i / 64], i % 64)
    }

    /// String register `reg`'s bytes for row `i` of this morsel.
    #[inline(always)]
    pub(crate) fn str_bytes(&self, reg: usize, i: usize) -> &[u8] {
        debug_assert!(
            i < self.rows,
            "str_bytes row {i} is outside the morsel's {} rows",
            self.rows
        );
        view_bytes(self.scratch.str_views[reg][i], &self.scratch.str_arena, self.bufs)
    }

    /// Call `f(i)` for each of the morsel's rows where register `reg` is NULL.
    #[inline(always)]
    pub(crate) fn for_each_null_row(&self, reg: usize, mut f: impl FnMut(usize)) {
        let words = self.rows.div_ceil(64);
        let nulls = &self.scratch.regs[reg].nulls[..words];
        // The usual morsel holds no NULL — every morsel of a register outside
        // `null_regs`.
        // A fold rather than `any`: with no early exit it vectorizes.
        if nulls.iter().fold(0, |acc, &w| acc | w) == 0 {
            return;
        }
        for (w, &word) in nulls.iter().enumerate() {
            for bit in gnitz_wire::BitIter(word & low_bits_mask(self.rows - w * 64)) {
                f(w * 64 + bit);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Morsel context
// ---------------------------------------------------------------------------

/// The batch regions a payload load or a string view reads, fetched once per
/// [`Evaluator::eval_morsels`] call: the blob, and the region of each payload
/// slot an instruction reads (empty elsewhere).
#[derive(Clone, Copy)]
struct Regions<'a> {
    blob: &'a [u8],
    cols: &'a [&'a [u8]; PAYLOAD_SLOTS],
}

/// What a kernel reads besides its operands: the program, the batch's regions,
/// and the morsel's rows.
struct Morsel<'a> {
    prog: &'a ResolvedProgram,
    /// The batch's null bitmap, whole.
    null_bmp: &'a [u8],
    bufs: Regions<'a>,
    /// The batch's PK region, whole, and its row stride.
    pk: (&'a [u8], usize),
    /// Absolute index of the morsel's first row in the batch.
    start: usize,
    /// Rows in the morsel (≤ [`MORSEL`]).
    m: usize,
    /// The instruction set [`crate::simd`]'s kernels run at.
    level: Level,
    /// Whether a kernel raised a failure word in this morsel.
    raised: std::cell::Cell<bool>,
}

impl Morsel<'_> {
    /// This morsel's null-bitmap rows, 8 bytes each. Cut once so the per-row
    /// bounds check is against the morsel, not the whole batch.
    fn null_words(&self) -> &[u8] {
        &self.null_bmp[self.start * 8..(self.start + self.m) * 8]
    }
}

/// One instruction's share of the register file: its destination `d`, every
/// register below it — among them each source it reads, since a register is the
/// index of its writing instruction and `LogicalProgram::new` rejects an operand
/// not written before its reader — and the string lanes and arena.
struct Step<'s, 'a> {
    mo: &'s Morsel<'a>,
    /// The morsel's row count, read once: through `mo`, which is opaque to the
    /// optimizer, it would be reloaded in every row loop.
    m: usize,
    d: u16,
    rd: &'s mut RegBuf,
    below: &'s [RegBuf],
    views: &'s mut [[StrView; MORSEL]],
    arena: &'s mut Vec<u8>,
}

/// What the dispatch hands a kernel: the morsel, and the register file the
/// kernel splits at its destination into a [`Step`]. Two words, so a kernel
/// compiled out of line takes it in registers, where a `Step` would go through
/// memory.
struct Regs<'s, 'a> {
    mo: &'s Morsel<'a>,
    x: &'s mut EvalScratch,
}

impl<'s, 'a> Regs<'s, 'a> {
    /// The register file split at destination `d`.
    #[inline(always)]
    fn at(self, d: u16) -> Step<'s, 'a> {
        let EvalScratch { regs, str_views, str_arena, .. } = self.x;
        let (below, rest) = regs.split_at_mut(d as usize);
        Step {
            mo: self.mo,
            m: self.mo.m,
            d,
            rd: &mut rest[0],
            below,
            views: str_views,
            arena: str_arena,
        }
    }
}

impl<'s> Step<'s, '_> {
    /// The bitmap words that cover the morsel's rows.
    #[inline(always)]
    fn words(&self) -> usize {
        self.m.div_ceil(64)
    }

    /// Source register `r`.
    #[inline(always)]
    fn reg(&self, r: u16) -> &'s RegBuf {
        &self.below[r as usize]
    }

    /// The destination's null words: the OR of those of source registers
    /// `srcs`, and none outside `null_regs`.
    #[inline(always)]
    fn or_nulls(&mut self, srcs: impl IntoIterator<Item = u16> + Clone) {
        if !self.mo.prog.may_null(self.d) {
            return;
        }
        let (below, words) = (self.below, self.words());
        for (w, nd) in self.rd.nulls[..words].iter_mut().enumerate() {
            *nd = srcs
                .clone()
                .into_iter()
                .fold(0, |acc, r| acc | below[r as usize].nulls[w]);
        }
    }

    /// OR a per-row failure flag into the destination's null words. A byte per
    /// row, packed here in a second pass: packing inside the value loop would
    /// read-modify-write one mask word every iteration, which serialises it.
    #[inline(always)]
    fn or_failures(&mut self, bad: &[u8; MORSEL]) {
        // The usual morsel has no failure. A fold rather than `any`: with no
        // early exit it vectorizes.
        if bad.iter().fold(0u8, |acc, &b| acc | b) == 0 {
            return;
        }
        assert!(
            self.mo.prog.may_null(self.d),
            "a kernel raised a failure flag outside null_regs: \
             its `Operands` entry names no failure"
        );
        let mut failed = [0u64; NULL_WORDS_PER_REG];
        pack_bytes(bad, &mut failed);
        let words = self.words();
        // A row a NULL operand already made NULL raises nothing: its lane held
        // no value of its own.
        if self.mo.prog.may_fail(self.d) {
            self.mo.raised.set(true);
            for ((e, &n), f) in self.rd.fails[..words].iter_mut().zip(&self.rd.nulls).zip(failed) {
                *e |= f & !n;
            }
        }
        for (n, f) in self.rd.nulls[..words].iter_mut().zip(failed) {
            *n |= f;
        }
    }

    /// The destination's null words: a row is NULL iff a payload column in
    /// `cols` is. A `NOT NULL` column drops out against `nullable_slots`.
    #[inline(always)]
    fn load_nulls(&mut self, cols: u64) {
        let mask = cols & self.mo.prog.nullable_slots;
        debug_assert!(
            mask == 0 || self.mo.prog.may_null(self.d),
            "a nullable column read outside null_regs"
        );
        if mask != 0 {
            let words = self.words();
            simd::null_bits(self.mo.level, self.mo.null_words(), mask, &mut self.rd.nulls[..words]);
        }
    }

    /// Pack the destination's lanes into its truth bits when a reader needs
    /// them. The test inlines and the pack does not (`map` of
    /// `expr_kernel_bench`).
    #[inline]
    fn pack_bools(&mut self) {
        if self.mo.prog.needs_bool_pack(self.d) {
            let words = self.words();
            simd::truthy_bits(self.mo.level, &self.rd.lanes[..words * 64], &mut self.rd.bools[..words]);
        }
    }

    /// Unpack the destination's truth bits into its lanes unless it is
    /// bit_only, whose readers take the packed bits directly.
    #[inline(always)]
    fn unpack_bools(&mut self) {
        if self.mo.prog.is_bit_only(self.d) {
            return;
        }
        let words = self.words();
        simd::bit_lanes(self.mo.level, &self.rd.bools[..words], &mut self.rd.lanes[..words * 64]);
    }
}

/// One bit per byte of `src`, each byte 0 or 1: eight bytes fold to eight bits
/// in one multiply.
fn pack_bytes(src: &[u8; MORSEL], out: &mut [u64; NULL_WORDS_PER_REG]) {
    for (w, blk) in out.iter_mut().zip(src.as_chunks::<64>().0) {
        let mut bits = 0u64;
        for (k, g) in blk.as_chunks::<8>().0.iter().enumerate() {
            bits |= (u64::from_le_bytes(*g).wrapping_mul(0x0102_0408_1020_4080) >> 56) << (k * 8);
        }
        *w = bits;
    }
}

// ---------------------------------------------------------------------------
// String registers — views over the arena and the batch blob
// ---------------------------------------------------------------------------

/// One string register lane: `len` bytes at `off` of buffer `src`. Offsets, so
/// a growing arena leaves every view valid.
#[derive(Clone, Copy, Default)]
struct StrView {
    off: usize,
    len: u32,
    /// [`Regions::region`]'s index. Varies row to row within one column: a short
    /// cell's view is its column region, a long one's the blob.
    src: u32,
}

const SRC_ARENA: u32 = 0;
const SRC_BLOB: u32 = 1;
/// A view into string payload slot `pi`'s column names [`Regions::cols`]`[pi]`
/// as `SRC_COL_BASE + pi`.
const SRC_COL_BASE: u32 = 2;

impl<'a> Regions<'a> {
    /// The buffer a [`StrView`]'s `src` names, or `None` for the arena — the
    /// one buffer a kernel may be growing as it resolves a view, so it never
    /// lives here.
    #[inline]
    fn region(&self, src: u32) -> Option<&'a [u8]> {
        match src {
            SRC_ARENA => None,
            SRC_BLOB => Some(self.blob),
            _ => Some(self.cols[(src - SRC_COL_BASE) as usize]),
        }
    }

    /// Payload slot `pi`'s cells, `W` bytes each, for the `m` rows from `start`.
    #[inline(always)]
    fn cells<const W: usize>(&self, pi: u8, start: usize, m: usize) -> &'a [[u8; W]] {
        self.cols[pi as usize][start * W..(start + m) * W].as_chunks::<W>().0
    }
}

impl StrView {
    /// A view over `[off, off + len)` of `src`'s buffer.
    fn at(src: u32, off: usize, len: usize) -> Self {
        StrView { off, len: len as u32, src }
    }

    /// `None` past the `u32::MAX` bytes a German string can hold.
    fn arena(off: usize, len: usize) -> Option<Self> {
        Some(StrView {
            off,
            len: u32::try_from(len).ok()?,
            src: SRC_ARENA,
        })
    }

    /// The `len` bytes at `lo` of this view, in the same buffer.
    fn sub(self, lo: usize, len: usize) -> Self {
        StrView {
            off: self.off + lo,
            len: len as u32,
            src: self.src,
        }
    }

    /// Its bytes' range in `src`'s buffer. A view is cut from a buffer that
    /// held it, and no buffer shrinks under a live view.
    fn range(self) -> std::ops::Range<usize> {
        self.off..self.off + self.len as usize
    }
}

fn view_bytes<'x>(v: StrView, arena: &'x [u8], bufs: Regions<'x>) -> &'x [u8] {
    &bufs.region(v.src).unwrap_or(arena)[v.range()]
}

/// Append `v`'s bytes to the arena; the view over the copy.
#[inline]
fn arena_push_view(arena: &mut Vec<u8>, bufs: Regions<'_>, v: StrView) -> StrView {
    let start = arena.len();
    match bufs.region(v.src) {
        Some(buf) => arena.extend_from_slice(&buf[v.range()]),
        None => arena.extend_from_within(v.range()),
    }
    StrView::at(SRC_ARENA, start, v.len as usize)
}

/// Copy `v`'s bytes to the arena and apply `f` to the copy; the view over it.
#[inline(always)]
fn arena_copy_with(arena: &mut Vec<u8>, bufs: Regions<'_>, v: StrView, f: impl FnOnce(&mut [u8])) -> StrView {
    let copy = arena_push_view(arena, bufs, v);
    f(&mut arena[copy.range()]);
    copy
}

impl<'s> Step<'s, '_> {
    /// Source register `r`'s rows, read as a count or a bound.
    #[inline]
    fn count_lane(&self, r: u16) -> impl Fn(usize) -> i128 + Copy + 's {
        widened(&self.below[r as usize].lanes[..self.m], self.mo.prog.is_u64(r))
    }
}

/// An integer register's row `i`, widened to `i128` by its signedness: a U64
/// register's read unsigned, so a large value never reads as negative, and the
/// sum of two never overflows.
#[inline(always)]
fn widened(rows: &[i64], unsigned: bool) -> impl Fn(usize) -> i128 + Copy + '_ {
    move |i| {
        if unsigned {
            rows[i] as u64 as i128
        } else {
            rows[i] as i128
        }
    }
}

/// Trimmed ASCII decimal with an optional sign; `None` for anything else, or for
/// a magnitude past `u64::MAX`, which no integer type holds.
fn parse_decimal_i128(s: &[u8]) -> Option<i128> {
    let s = s.trim_ascii();
    let (neg, digits) = match s {
        [b'-', rest @ ..] => (true, rest),
        [b'+', rest @ ..] => (false, rest),
        _ => (false, s),
    };
    if digits.is_empty() {
        return None;
    }
    let mut v = 0u64;
    for &b in digits {
        let d = b.wrapping_sub(b'0');
        if d > 9 {
            return None;
        }
        v = v.checked_mul(10)?.checked_add(d as u64)?;
    }
    Some(if neg { -(v as i128) } else { v as i128 })
}

/// The arena as a sink a row's text is appended to, a `fmt::Write` one which
/// cannot fail. Formatting through `io::Write for Vec<u8>` instead costs
/// `expr_kernel_bench float_to_str` more retired instructions.
struct ArenaText<'a>(&'a mut Vec<u8>);

impl ArenaText<'_> {
    fn push(&mut self, text: &[u8]) {
        self.0.extend_from_slice(text);
    }
}

impl fmt::Write for ArenaText<'_> {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        self.0.extend_from_slice(s.as_bytes());
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Register-loop shapes — one function per per-row calling convention
// ---------------------------------------------------------------------------
//
// Each takes the per-row body as a closure, and is instantiated once per
// closure, so the body is spliced into the loop rather than called. An
// out-of-line shape is still one instantiation per opcode arm.

/// A row's failure flag as a scalar kernel computes it.
///
/// A flag that is rare in a morsel — `bool`, [`Sign`] — is deferred: the value
/// loop keeps only the OR of the morsel's flags, which keeps it as vectorized
/// as a kernel that cannot fail, and a morsel where it is set runs the kernel
/// again to say which rows failed. A [`Stored`] one is stored per row.
trait FailFlag: Copy + Default {
    const DEFERRED: bool = true;
    fn or(self, other: Self) -> Self;
    fn failed(self) -> bool;
}

impl FailFlag for bool {
    #[inline(always)]
    fn or(self, other: Self) -> Self {
        self | other
    }
    #[inline(always)]
    fn failed(self) -> bool {
        self
    }
}

/// A failure flag set where the word is negative, whose rows OR together
/// without a compare.
#[derive(Clone, Copy, Default)]
struct Sign(i64);

impl FailFlag for Sign {
    #[inline(always)]
    fn or(self, other: Self) -> Self {
        Sign(self.0 | other.0)
    }
    #[inline(always)]
    fn failed(self) -> bool {
        self.0 < 0
    }
}

/// A division's zero-divisor flag, which is not rare: a NULL divisor's lane
/// is zeroed, so it is set in every morsel holding one, failed or not.
#[derive(Clone, Copy, Default)]
struct Stored(bool);

impl FailFlag for Stored {
    const DEFERRED: bool = false;
    #[inline(always)]
    fn or(self, other: Self) -> Self {
        Stored(self.0 | other.0)
    }
    #[inline(always)]
    fn failed(self) -> bool {
        self.0
    }
}

impl Regs<'_, '_> {
    /// [`Self::lanes_or_null`] for an opcode that cannot fail.
    #[inline(always)]
    fn lanes<const N: usize>(self, d: u16, srcs: [u16; N], f: impl Fn([i64; N]) -> i64) {
        self.lanes_or_null(d, srcs, |x| (f(x), Sign(0)))
    }

    /// A scalar opcode: the destination's lanes from those of `srcs`, row by
    /// row, its null words the OR of theirs. `f` returns `(value, flag)`, and a
    /// row whose flag [`FailFlag::failed`] is NULL.
    #[inline(never)]
    fn lanes_or_null<const N: usize, F: FailFlag>(self, d: u16, srcs: [u16; N], f: impl Fn([i64; N]) -> (i64, F)) {
        let mut s = self.at(d);
        let (ins, m) = (srcs.map(|r| s.reg(r)), s.m);
        let (mut any, mut bad, mut i) = (F::default(), [0u8; MORSEL], 0);
        let mut row = |r: &mut i64, x| {
            let (val, flag) = f(x);
            *r = val;
            if F::DEFERRED {
                any = any.or(flag);
            } else {
                bad[i] = flag.failed() as u8;
                i += 1;
            }
        };
        // One zipped loop per arity: indexing each input per row instead costs
        // `expr_kernel_bench float_round` a sixth more instructions.
        let rd = s.rd.lanes[..m].iter_mut();
        match ins.map(|r| &r.lanes[..m]).as_slice() {
            [a] => rd.zip(*a).for_each(|(r, &x)| row(r, [x; N])),
            [a, b] => rd
                .zip(*a)
                .zip(*b)
                .for_each(|((r, &x), &y)| row(r, std::array::from_fn(|k| [x, y][k]))),
            _ => unreachable!("an opcode reads one or two scalar lanes"),
        }
        s.or_nulls(srcs);
        if F::DEFERRED && any.failed() {
            for (i, b) in bad[..m].iter_mut().enumerate() {
                *b = f(ins.map(|r| r.lanes[i])).1.failed() as u8;
            }
        }
        if !F::DEFERRED || any.failed() {
            s.or_failures(&bad);
        }
        s.pack_bools();
    }

    /// [`Self::lanes`] for a predicate; a bit_only destination takes its packed
    /// bits straight off the operands (`cmp_value` of `expr_kernel_bench`).
    /// Inlined always, per `filter_kernel_bench`'s `nullable` and `literals`.
    #[inline(always)]
    fn pred<P: LanePred>(self, d: u16, a: u16, b: u16) {
        if !self.mo.prog.is_bit_only(d) {
            return self.lanes(d, [a, b], |[x, y]| P::scalar(x, y) as i64);
        }
        let mut s = self.at(d);
        let (ra, rb, words) = (s.reg(a), s.reg(b), s.words());
        let (la, lb) = (&ra.lanes[..words * 64], &rb.lanes[..words * 64]);
        simd::pred_bits::<P>(s.mo.level, la, lb, &mut s.rd.bools[..words]);
        s.or_nulls([a, b]);
    }

    /// `IntArith`'s `Div` (`MOD = false`) and `Mod` of two operands of one
    /// signedness, over the four (operator × signedness) whole loops — neither
    /// branch is inside the row loop; a U64 destination divides unsigned. A zero divisor is substituted
    /// with 1 and the row marked NULL, so `wrapping_*` never divides by zero;
    /// `i64::MIN / -1`, whose quotient leaves `i64`, is NULL too, and
    /// `i64::MIN % -1` is 0.
    #[inline]
    fn int_divmod<const MOD: bool>(self, d: u16, a: u16, b: u16) {
        if !self.mo.prog.is_u64(d) {
            self.lanes_or_null(d, [a, b], |[x, y]| {
                let is_zero = y == 0;
                let dd = if is_zero { 1 } else { y };
                let overflows = !MOD && x == i64::MIN && y == -1;
                (
                    if MOD { x.wrapping_rem(dd) } else { x.wrapping_div(dd) },
                    Stored(is_zero | overflows),
                )
            })
        } else {
            self.lanes_or_null(d, [a, b], |[x, y]| {
                let is_zero = y == 0;
                let dd = if is_zero { 1u64 } else { y as u64 };
                let x = x as u64;
                (
                    (if MOD { x.wrapping_rem(dd) } else { x.wrapping_div(dd) }) as i64,
                    Stored(is_zero),
                )
            })
        }
    }

    /// Null-skipping 2-ary extremum: NULL only when both operands are. `P`
    /// holds where `a` wins on value; a NULL operand loses whatever its lane
    /// holds.
    #[inline(never)]
    fn minmax2<P: LanePred>(self, d: u16, a: u16, b: u16) {
        let mut s = self.at(d);
        let (ra, rb, m, words) = (s.reg(a), s.reg(b), s.m, s.words());
        if !s.mo.prog.may_null(s.d) {
            for ((r, &x), &y) in s.rd.lanes[..m].iter_mut().zip(&ra.lanes[..m]).zip(&rb.lanes[..m]) {
                *r = if P::scalar(x, y) { x } else { y };
            }
        } else {
            let (la, lb) = (&ra.lanes[..words * 64], &rb.lanes[..words * 64]);
            let mut take_a = [0u64; NULL_WORDS_PER_REG];
            simd::pred_bits::<P>(s.mo.level, la, lb, &mut take_a[..words]);
            for (w, take) in take_a[..words].iter_mut().enumerate() {
                *take = !ra.nulls[w] & (rb.nulls[w] | *take);
                s.rd.nulls[w] = ra.nulls[w] & rb.nulls[w];
            }
            simd::blend(s.mo.level, &take_a[..words], la, lb, &mut s.rd.lanes[..words * 64]);
        }
        s.pack_bools();
    }
}

impl Step<'_, '_> {
    /// SELECT's per-row "take `a`" bits, `cond` true and not NULL, read off its
    /// truth bits; the destination's null words are the chosen branch's.
    fn select_take(&mut self, cond: u16, a: u16, b: u16) -> [u64; NULL_WORDS_PER_REG] {
        let (rc, words) = (self.reg(cond), self.words());
        let mut take_a = [0u64; NULL_WORDS_PER_REG];
        if !self.mo.prog.may_null(self.d) {
            take_a[..words].copy_from_slice(&rc.bools[..words]);
            return take_a;
        }
        let (ra, rb) = (self.reg(a), self.reg(b));
        for (w, t) in take_a[..words].iter_mut().enumerate() {
            *t = rc.bools[w] & !rc.nulls[w];
            self.rd.nulls[w] = (*t & ra.nulls[w]) | (!*t & rb.nulls[w]);
        }
        take_a
    }
}

// ---------------------------------------------------------------------------
// String kernels
// ---------------------------------------------------------------------------

impl Regs<'_, '_> {
    /// Payload column `pi`'s `W`-byte cells, each decoded by `f`.
    #[inline(always)]
    fn load<const W: usize>(self, d: u16, pi: u8, f: impl Fn(&[u8; W]) -> i64) {
        let mut s = self.at(d);
        let (start, m) = (s.mo.start, s.m);
        for (r, c) in s.rd.lanes[..m].iter_mut().zip(s.mo.bufs.cells::<W>(pi, start, m)) {
            *r = f(c);
        }
        s.load_nulls(1u64 << pi);
        s.pack_bools();
    }

    /// A German-string column's cells as views: a short cell's its inline
    /// bytes in the column region, a long one's its blob bytes, a corrupt one
    /// empty.
    #[inline(never)]
    fn load_col_str(self, d: u16, pi: u8) {
        let mut s = self.at(d);
        let (start, m, bufs) = (s.mo.start, s.m, s.mo.bufs);
        let buf = SRC_COL_BASE + pi as u32;
        let rows = bufs.cells::<16>(pi, start, m);
        let ([], lane) = split_views(s.views, [], d, m);
        for (i, (v, cell)) in lane.iter_mut().zip(rows).enumerate() {
            *v = match german_string_inline(cell) {
                Some(inline) => StrView::at(buf, (start + i) * 16 + gnitz_wire::GERMAN_INLINE_OFF, inline.len()),
                None => match german_string_heap(cell, bufs.blob.len()) {
                    Some(r) => StrView::at(SRC_BLOB, r.start, r.len()),
                    None => StrView::default(),
                },
            };
        }
        s.load_nulls(1u64 << pi);
    }

    /// Compute every row of the scalar destination from string register `a`;
    /// `f`'s `None` is a NULL. `f` runs over NULL rows too, keeping the loop
    /// branch-free.
    #[inline]
    fn str_to_scalar(self, d: u16, a: u16, mut f: impl FnMut(&[u8]) -> Option<i64>) {
        let mut s = self.at(d);
        let (m, bufs) = (s.m, s.mo.bufs);
        let mut bad = [0u8; MORSEL];
        let (views, arena) = (&*s.views, &**s.arena);
        // Every window cut to the morsel: relating them is what lets LLVM drop
        // the source's per-row bounds checks.
        let src = str_lane(views, a as usize, m);
        for (i, r) in s.rd.lanes[..m].iter_mut().enumerate() {
            *r = f(view_bytes(src[i], arena, bufs)).unwrap_or_else(|| {
                bad[i] = 1;
                0
            });
        }
        s.or_nulls([a]);
        s.or_failures(&bad);
        s.pack_bools();
    }

    /// [`Self::str_to_scalar`] over string registers `a` and `b`, inlined into
    /// the dispatch (`str_const_filter_bench`'s `registers` shapes).
    #[inline(always)]
    fn str_pair_to_scalar(self, d: u16, a: u16, b: u16, mut f: impl FnMut(&[u8], &[u8]) -> Option<i64>) {
        let mut s = self.at(d);
        let (m, bufs) = (s.m, s.mo.bufs);
        let mut bad = [0u8; MORSEL];
        let arena = &**s.arena;
        // Each operand resolved to bytes a column at a time: resolving both per
        // row is an out-of-line call per operand per row.
        let mut cols: [[&[u8]; MORSEL]; 2] = [[&[]; MORSEL]; 2];
        for (c, reg) in cols.iter_mut().zip([a, b]) {
            for (d, &v) in c[..m].iter_mut().zip(str_lane(s.views, reg as usize, m)) {
                *d = view_bytes(v, arena, bufs);
            }
        }
        for (i, r) in s.rd.lanes[..m].iter_mut().enumerate() {
            *r = f(cols[0][i], cols[1][i]).unwrap_or_else(|| {
                bad[i] = 1;
                0
            });
        }
        s.or_nulls([a, b]);
        s.or_failures(&bad);
        s.pack_bools();
    }

    /// Produce every row of the string destination from `S` string and `I`
    /// count operands; `f`'s `None` is a NULL.
    #[inline]
    fn str_kernel<const S: usize, const I: usize>(
        self,
        d: u16,
        strs: [u16; S],
        ints: [u16; I],
        f: impl Fn(&mut Vec<u8>, [StrView; S], [i128; I]) -> Option<StrView>,
    ) {
        let mut s = self.at(d);
        let mut bad = [0u8; MORSEL];
        let counts = ints.map(|r| s.count_lane(r));
        let (srcs, vd) = split_views(s.views, strs, d, s.m);
        for (i, r) in vd.iter_mut().enumerate() {
            *r = f(s.arena, srcs.map(|w| w[i]), counts.map(|c| c(i))).unwrap_or_else(|| {
                bad[i] = 1;
                StrView::default()
            });
        }
        s.or_nulls(strs.into_iter().chain(ints));
        s.or_failures(&bad);
    }

    /// Every row of scalar register `a` spelled into the arena by `f`, the
    /// string destination's view over each row's text.
    #[inline]
    fn text_lanes(self, d: u16, a: u16, f: impl Fn(i64, &mut ArenaText<'_>)) {
        let mut s = self.at(d);
        let src = &s.reg(a).lanes[..s.m];
        let ([], vd) = split_views(s.views, [], d, s.m);
        for (v, &x) in vd.iter_mut().zip(src) {
            let off = s.arena.len();
            f(x, &mut ArenaText(s.arena));
            *v = StrView::at(SRC_ARENA, off, s.arena.len() - off);
        }
        s.or_nulls([a]);
    }

    /// SUBSTRING: a sub-view of the source, the bytes never copied.
    ///
    /// Kept apart from [`Self::str_kernel`], whose `<1, 2>` case this is; the
    /// `str_substr` shape of `expr_kernel_bench` measures the split.
    fn str_substr(self, d: u16, si: u16, start: u16, len: Option<u16>) {
        let mut s = self.at(d);
        let (m, bufs) = (s.m, s.mo.bufs);
        let mut bad = [0u8; MORSEL];
        let (start_l, len_l) = (s.count_lane(start), len.map(|l| s.count_lane(l)));
        let ([sv], dv) = split_views(s.views, [si], d, m);
        for i in 0..m {
            let v = sv[i];
            let s = view_bytes(v, s.arena, bufs);
            // 0-based character indices, clamped to the byte length, which
            // bounds the character count.
            let n = s.len() as i128;
            let lo = start_l(i) - 1;
            let hi = match len_l {
                Some(l) => {
                    let len = l(i);
                    bad[i] = (len < 0) as u8;
                    lo + len
                }
                None => n,
            };
            let (t_lo, t_hi) = (lo.clamp(0, n) as usize, hi.clamp(0, n) as usize);
            dv[i] = if t_lo >= t_hi {
                StrView::default()
            } else {
                let b_lo = char_offset(s, t_lo);
                // No character ends past the byte length.
                let b_hi = if t_hi == s.len() {
                    s.len()
                } else {
                    b_lo + char_offset(&s[b_lo..], t_hi - t_lo)
                };
                v.sub(b_lo, b_hi - b_lo)
            };
        }
        // The fail flag is a negative length, so the no-FOR form has none —
        // matching its `Operands` entry, which names no failure.
        s.or_nulls([Some(si), Some(start), len].into_iter().flatten());
        s.or_failures(&bad);
    }

    /// `||` and the CONCAT fold step. `skip_null` is CONCAT's asymmetric rule:
    /// a NULL `b` contributes the empty string, a NULL `a` propagates.
    #[inline(never)]
    fn str_concat(self, d: u16, a: u16, b: u16, skip_null: bool) {
        let mut s = self.at(d);
        let m = s.m;
        let mut bad = [0u8; MORSEL];
        let rb = s.reg(b);
        let ([sa, sb], sd) = split_views(s.views, [a, b], d, m);
        for i in 0..m {
            let va = sa[i];
            // Under CONCAT's rule a NULL argument contributes the empty string,
            // whatever view its lane happens to carry.
            let b_is_null = skip_null && null_word_get(rb.nulls[i / 64], i % 64);
            let vb = if b_is_null { StrView::default() } else { sb[i] };
            let Some(v) = StrView::arena(s.arena.len(), va.len as usize + vb.len as usize) else {
                bad[i] = 1;
                sd[i] = StrView::default();
                continue;
            };
            arena_push_view(s.arena, s.mo.bufs, va);
            arena_push_view(s.arena, s.mo.bufs, vb);
            sd[i] = v;
        }
        if skip_null {
            s.or_nulls([a]);
        } else {
            s.or_nulls([a, b]);
        }
        s.or_failures(&bad);
    }
}

// ---------------------------------------------------------------------------
// String comparison — a payload column against a column or a constant
// ---------------------------------------------------------------------------

/// A compare's right-hand operand over the morsel's rows: a payload column, or
/// one constant for every row. Its left-hand one is always a [`Column`].
trait Cells<'a>: Copy {
    /// Every row's cell, in row order.
    fn iter(self) -> impl Iterator<Item = &'a [u8; 16]>;
    fn cell(self, i: usize) -> &'a [u8; 16];
    /// The heap its long values are in.
    fn blob(self) -> &'a [u8];
    /// Row `i`'s content.
    fn content(self, i: usize) -> &'a [u8];
}

/// A payload column's cells over the morsel, and the batch's blob.
#[derive(Clone, Copy)]
struct Column<'a> {
    cells: &'a [[u8; 16]],
    blob: &'a [u8],
}

impl<'a> Column<'a> {
    fn new(pi: u8, mo: &Morsel<'a>) -> Self {
        Column {
            cells: mo.bufs.cells::<16>(pi, mo.start, mo.m),
            blob: mo.bufs.blob,
        }
    }
}

impl<'a> Cells<'a> for Column<'a> {
    fn iter(self) -> impl Iterator<Item = &'a [u8; 16]> {
        self.cells.iter()
    }
    fn cell(self, i: usize) -> &'a [u8; 16] {
        &self.cells[i]
    }
    fn blob(self) -> &'a [u8] {
        self.blob
    }
    #[inline(always)]
    fn content(self, i: usize) -> &'a [u8] {
        german_string_content(&self.cells[i], self.blob)
    }
}

/// A resolved constant's cell, and its content, resolved once rather than in
/// each row's heap read.
#[derive(Clone, Copy)]
struct Const<'a> {
    cell: &'a [u8; 16],
    blob: &'a [u8],
    content: &'a [u8],
}

impl<'a> Const<'a> {
    fn new(prog: &'a ResolvedProgram, const_idx: u32) -> Self {
        let (cell, blob) = (&prog.const_cells[const_idx as usize], &prog.const_arena[..]);
        Const {
            cell,
            blob,
            content: german_string_content(cell, blob),
        }
    }
}

impl<'a> Cells<'a> for Const<'a> {
    fn iter(self) -> impl Iterator<Item = &'a [u8; 16]> {
        std::iter::repeat(self.cell)
    }
    fn cell(self, _: usize) -> &'a [u8; 16] {
        self.cell
    }
    fn blob(self) -> &'a [u8] {
        self.blob
    }
    #[inline(always)]
    fn content(self, _: usize) -> &'a [u8] {
        self.content
    }
}

/// A cell's two words: its length under its prefix, then its suffix or heap
/// offset.
#[inline(always)]
fn cell_words(cell: &[u8; 16]) -> (u64, u64) {
    (
        u64::from_le_bytes(cell[..8].try_into().unwrap()),
        u64::from_le_bytes(cell[8..].try_into().unwrap()),
    )
}

impl Regs<'_, '_> {
    /// A fused string compare's verdicts as the destination's truth bits, NULL
    /// where a payload column of `null_cols` is. Compiled out of line from the
    /// dispatch (`str_const_filter_bench`); the verdicts are computed before the
    /// register file is split, so only the operands are live across the heap
    /// reads.
    #[inline(never)]
    fn str_verdicts(self, d: u16, null_cols: u64, verdicts: impl FnOnce() -> [u64; NULL_WORDS_PER_REG]) {
        let bits = verdicts();
        let mut s = self.at(d);
        s.load_nulls(null_cols);
        s.rd.bools = bits;
        s.unpack_bools();
    }
}

/// A German-string compare's verdicts over the morsel: an equality's, or an
/// ordering's, each complemented for its negation. Whole words; a verdict's
/// reader masks past the last row.
#[inline(always)]
fn cmp_verdicts<'a>(op: CmpOp, a: Column<'a>, b: impl Cells<'a>) -> [u64; NULL_WORDS_PER_REG] {
    let (ord, negated) = op.as_ordering();
    let bits = match ord {
        Ordering::Equal => eq_verdicts(a, b),
        Ordering::Less => order_verdicts(a, b, |o| o == Ordering::Less),
        Ordering::Greater => order_verdicts(a, b, |o| o == Ordering::Greater),
    };
    bits.map(|w| if negated { !w } else { w })
}

/// The rows where `pred` holds of `a`'s string's ordering against `b`'s. The
/// compare runs
/// unconditionally, including on rows where either operand's column is null,
/// keeping the loop branch-free. `str_const_filter_bench` measures the inlining.
#[inline(always)]
fn order_verdicts<'a>(a: Column<'a>, b: impl Cells<'a>, pred: impl Fn(Ordering) -> bool) -> [u64; NULL_WORDS_PER_REG] {
    let mut hit = [0u8; MORSEL];
    // Indexed: zipping a constant's repeated cell instead costs the
    // `*/lt/fused` shapes of `str_const_filter_bench` more instructions.
    for (i, h) in hit[..a.cells.len()].iter_mut().enumerate() {
        *h = pred(compare_german_strings(
            &a.cells[i],
            Heap::Plain(a.blob),
            b.cell(i),
            Heap::Plain(b.blob()),
        )) as u8;
    }
    let mut bits = [0u64; NULL_WORDS_PER_REG];
    pack_bytes(&hit, &mut bits);
    bits
}

/// The rows where `a`'s string equals `b`'s: one branch-free pass over the
/// cells settles every short row, and only a long row whose length and prefix
/// agree reads the heap.
#[inline(always)]
fn eq_verdicts<'a>(a: Column<'a>, b: impl Cells<'a>) -> [u64; NULL_WORDS_PER_REG] {
    let (mut eq, mut long_match) = ([0u8; MORSEL], [0u8; MORSEL]);
    let cells = a.iter().zip(b.iter());
    for ((eq, long_match), (ca, cb)) in eq.iter_mut().zip(&mut long_match).zip(cells) {
        let ((a0, a1), (b0, b1)) = (cell_words(ca), cell_words(cb));
        let long = a0 as u32 > gnitz_wire::SHORT_STRING_THRESHOLD as u32;
        *eq = ((a0 == b0) & (a1 == b1) & !long) as u8;
        *long_match = ((a0 == b0) & long) as u8;
    }
    settle_long(&eq, &long_match, |i| a.content(i) == b.content(i))
}

/// `LIKE 'lit%'`'s verdicts: one branch-free pass over the cells
/// settles every short row, and every row when the literal fits the 4-byte
/// prefix; only a long row whose length and prefix admit the literal reads the
/// heap.
#[inline(always)]
fn prefix_verdicts(a: Column<'_>, lit: &[u8]) -> [u64; NULL_WORDS_PER_REG] {
    let l = lit.len();
    let in_cell = l.min(gnitz_wire::SHORT_STRING_THRESHOLD);
    let mut want = [0u8; 16];
    want[gnitz_wire::GERMAN_INLINE_OFF..][..in_cell].copy_from_slice(&lit[..in_cell]);
    // The literal's bytes in each cell word: the prefix half of the first, the
    // inline tail of the second. A short cell's own bytes past the literal are
    // masked off, so its zero padding is never read.
    let m0 = low_bits_mask(8 * in_cell.min(4)) << 32;
    let m1 = low_bits_mask(8 * in_cell.saturating_sub(4));
    let (w0, w1) = cell_words(&want);
    let (l0, l1) = (w0 & m0, w1 & m1);
    let short_lit = l <= 4;
    let (mut hit, mut long_match) = ([0u8; MORSEL], [0u8; MORSEL]);
    for ((hit, long_match), c) in hit.iter_mut().zip(&mut long_match).zip(a.iter()) {
        let (c0, c1) = cell_words(c);
        let len = c0 as u32 as usize;
        let long = len > gnitz_wire::SHORT_STRING_THRESHOLD;
        let head = (len >= l) & ((c0 & m0) == l0);
        *hit = (head & ((c1 & m1) == l1) & (!long | short_lit)) as u8;
        *long_match = (head & long & !short_lit) as u8;
    }
    settle_long(&hit, &long_match, |i| {
        a.content(i).get(..l).is_some_and(|h| lit_eq(h, lit))
    })
}

/// A string compare's verdicts: true at each row of `hit`, which the cell pass
/// settled, and at each row of `long` where the heap read `resolve` holds; it
/// runs only for a morsel with such a row. Whole words; a verdict's reader
/// masks past the last row.
#[inline(always)]
fn settle_long(hit: &[u8; MORSEL], long: &[u8; MORSEL], resolve: impl Fn(usize) -> bool) -> [u64; NULL_WORDS_PER_REG] {
    let mut bits = [0u64; NULL_WORDS_PER_REG];
    pack_bytes(hit, &mut bits);
    // A fold rather than `any`: with no early exit it vectorizes.
    if long.iter().fold(0u8, |acc, &c| acc | c) != 0 {
        let mut pending = [0u64; NULL_WORDS_PER_REG];
        pack_bytes(long, &mut pending);
        for (w, &word) in pending.iter().enumerate() {
            for j in gnitz_wire::BitIter(word) {
                bits[w] |= (resolve(w * 64 + j) as u64) << j;
            }
        }
    }
    bits
}

// ---------------------------------------------------------------------------
// eval_morsel — single morsel
// ---------------------------------------------------------------------------

/// How a `Cmp` reads its two registers' bits.
#[derive(Clone, Copy)]
enum IntOrder {
    Signed,
    Unsigned,
    /// `a` is unsigned and `b` signed.
    UnsignedSigned,
}

/// The largest IN set scanned a value at a time, by a morsel of at least as
/// many rows, rather than searched per row (the `in*` shapes of
/// `filter_kernel_bench` and `expr_kernel_bench`).
const IN_SET_BITS_MAX: usize = 64;

/// Evaluate the program over one morsel's rows. Results land in
/// `scratch.regs`: a register's values in its lanes, its null bits beside them.
/// [`Evaluator::eval_morsels`] calls it once per morsel.
fn eval_morsel(morsel: &Morsel<'_>, scratch: &mut EvalScratch) {
    let (prog, bufs) = (morsel.prog, morsel.bufs);
    // Back to the constant prefix: the previous morsel's views die here.
    scratch.str_arena.truncate(prog.const_arena.len());

    use Instr::Logical;
    for &(dst, instr) in &prog.instrs {
        // Opaque per opcode, or LLVM hoists every arm's morsel arithmetic into one
        // prologue each morsel pays; `filter_kernel_bench` measures it.
        let mo = std::hint::black_box(morsel);
        let (start, m) = (mo.start, mo.m);
        let k = Regs { mo, x: &mut *scratch };
        match instr {
            // ----------------------------------------------------------------
            // Load operations
            // ----------------------------------------------------------------
            Instr::LoadPayloadInt { pi, fi } => {
                gnitz_wire::for_each_fixed_int!(fi, |FI| { k.load::<{ FI.width() }>(dst, pi, |c| FI.decode_le_i64(c)) })
            }
            // Every float register holds an f64 image, so an F32 column widens
            // on load.
            Instr::LoadPayloadF32 { pi } => k.load(dst, pi, |c: &[u8; 4]| encode_f64(f32::from_le_bytes(*c) as f64)),
            Instr::LoadPayloadWideFloat { pi } => {
                k.load(dst, pi, |c: &[u8; 16]| encode_f64(i128::from_le_bytes(*c) as f64))
            }

            // A PK column undoes the OPK encoding; it is never NULL.
            Instr::LoadPk { off, fi } => {
                let mut s = k.at(dst);
                let (pk, stride) = mo.pk;
                let rows = &pk[start * stride..(start + m) * stride];
                gnitz_wire::for_each_fixed_int!(fi, |FI| {
                    let lanes = s.rd.lanes[..m].iter_mut();
                    gnitz_wire::zip_cells::<{ FI.width() }, _>(rows, stride, off as usize, lanes, |c, r| {
                        *r = gnitz_wire::decode_opk_i64(c, FI)
                    })
                });
                s.pack_bools();
            }

            // ----------------------------------------------------------------
            // Integer arithmetic
            // ----------------------------------------------------------------
            // The operator match is OUTSIDE the row loop, so each arm is its own
            // branch-free loop.
            // A result outside the destination's range is NULL. Over two
            // signed operands the arithmetic is i64's own. A U64 operand makes
            // the destination a U64 (`U64Rule::FromOperands`): over two it is
            // u64's own, and over one each operand is taken at its own
            // signedness into i128, where no `+ - *` of two 64-bit values
            // overflows.
            Logical(L::IntArith { op, a: Reg(a), b: Reg(b) }) => {
                debug_assert_eq!(prog.is_u64(dst), prog.is_u64(a) || prog.is_u64(b));
                macro_rules! unsigned {
                    ($f:ident) => {
                        k.lanes_or_null(dst, [a, b], |[x, y]| {
                            let (r, o) = (x as u64).$f(y as u64);
                            (r as i64, o)
                        })
                    };
                }
                // Exact in i128, where only a zero divisor has no value.
                macro_rules! mixed {
                    ($f:ident, $ta:ty, $tb:ty) => {
                        k.lanes_or_null(dst, [a, b], |[x, y]| {
                            let v = i128::from(x as $ta).$f(i128::from(y as $tb));
                            let v = v.and_then(|v| u64::try_from(v).ok());
                            (v.unwrap_or(0) as i64, v.is_none())
                        })
                    };
                }
                use IntArithOp as Op;
                match (op, prog.is_u64(a), prog.is_u64(b)) {
                    (Op::Div, true, true) | (Op::Div, false, false) => k.int_divmod::<false>(dst, a, b),
                    (Op::Mod, true, true) | (Op::Mod, false, false) => k.int_divmod::<true>(dst, a, b),
                    // An overflow flips the sign away from both operands' (add)
                    // or the minuend's where the operands differ in sign (sub).
                    (Op::Add, false, false) => k.lanes_or_null(dst, [a, b], |[x, y]| {
                        let r = x.wrapping_add(y);
                        (r, Sign((x ^ r) & (y ^ r)))
                    }),
                    (Op::Sub, false, false) => k.lanes_or_null(dst, [a, b], |[x, y]| {
                        let r = x.wrapping_sub(y);
                        (r, Sign((x ^ y) & (x ^ r)))
                    }),
                    (Op::Mul, false, false) => k.lanes_or_null(dst, [a, b], |[x, y]| x.overflowing_mul(y)),
                    (Op::Add, true, true) => unsigned!(overflowing_add),
                    (Op::Sub, true, true) => unsigned!(overflowing_sub),
                    (Op::Mul, true, true) => unsigned!(overflowing_mul),
                    (Op::Add, true, false) => mixed!(checked_add, u64, i64),
                    (Op::Sub, true, false) => mixed!(checked_sub, u64, i64),
                    (Op::Mul, true, false) => mixed!(checked_mul, u64, i64),
                    (Op::Div, true, false) => mixed!(checked_div, u64, i64),
                    (Op::Mod, true, false) => mixed!(checked_rem, u64, i64),
                    (Op::Add, false, true) => mixed!(checked_add, i64, u64),
                    (Op::Sub, false, true) => mixed!(checked_sub, i64, u64),
                    (Op::Mul, false, true) => mixed!(checked_mul, i64, u64),
                    (Op::Div, false, true) => mixed!(checked_div, i64, u64),
                    (Op::Mod, false, true) => mixed!(checked_rem, i64, u64),
                }
            }
            Logical(L::IntUnary { op, a: Reg(a) }) => match (op, prog.is_u64(a)) {
                // Only `i64::MIN` is negative with its negation, and its
                // absolute value negative.
                (IntUnaryOp::Neg, false) => k.lanes_or_null(dst, [a], |[x]| {
                    let r = x.wrapping_neg();
                    (r, Sign(x & r))
                }),
                // Only zero negates into a U64.
                (IntUnaryOp::Neg, true) => k.lanes_or_null(dst, [a], |[x]| (0, x != 0)),
                (IntUnaryOp::Abs, false) => k.lanes_or_null(dst, [a], |[x]| {
                    let r = x.wrapping_abs();
                    (r, Sign(r))
                }),
                (IntUnaryOp::Abs, true) => k.lanes(dst, [a], |[x]| x),
                (IntUnaryOp::Sign, false) => k.lanes(dst, [a], |[x]| x.signum()),
                (IntUnaryOp::Sign, true) => k.lanes(dst, [a], |[x]| (x != 0) as i64),
            },
            // One loop per (op, unit), so each inlines `calendar::eval` as that
            // op's arithmetic alone. An op that may NULL runs through the fail mask.
            Logical(L::Calendar { op, a: Reg(a), micros }) => {
                macro_rules! per_op {
                ($($v:ident)*) => {
                    match (op, micros) {
                        $(
                            (CalendarOp::$v, true) => per_op!(@arm $v, true),
                            (CalendarOp::$v, false) => per_op!(@arm $v, false),
                        )*
                    }
                };
                (@arm $v:ident, $m:literal) => {
                    if const { CalendarOp::$v.may_null() } {
                        k.lanes_or_null(dst, [a], |[x]| calendar::eval(CalendarOp::$v, x, $m))
                    } else {
                        k.lanes(dst, [a], |[x]| calendar::eval(CalendarOp::$v, x, $m).0)
                    }
                };
            }
                per_op!(Year Quarter Month Week Day Dow Isodow Doy Hour Minute Second Epoch TruncYear
                TruncQuarter TruncMonth TruncWeek TruncDay TruncHour TruncMinute TruncSecond ToMicros ToDays)
            }
            Logical(L::FloatUnary { op, a: Reg(a) }) => match op {
                FloatUnaryOp::Neg => k.lanes(dst, [a], |[x]| encode_f64(-decode_f64(x))),
                FloatUnaryOp::Abs => k.lanes(dst, [a], |[x]| encode_f64(decode_f64(x).abs())),
                FloatUnaryOp::Floor => k.lanes(dst, [a], |[x]| encode_f64(decode_f64(x).floor())),
                FloatUnaryOp::Ceil => k.lanes(dst, [a], |[x]| encode_f64(decode_f64(x).ceil())),
                FloatUnaryOp::Round => k.lanes(dst, [a], |[x]| encode_f64(decode_f64(x).round_ties_even())),
                FloatUnaryOp::Trunc => k.lanes(dst, [a], |[x]| encode_f64(decode_f64(x).trunc())),
                FloatUnaryOp::Sqrt => k.lanes(dst, [a], |[x]| encode_f64(decode_f64(x).sqrt())),
                FloatUnaryOp::Ln => k.lanes(dst, [a], |[x]| encode_f64(decode_f64(x).ln())),
                FloatUnaryOp::Log10 => k.lanes(dst, [a], |[x]| encode_f64(decode_f64(x).log10())),
                FloatUnaryOp::Exp => k.lanes(dst, [a], |[x]| encode_f64(decode_f64(x).exp())),
                // `partial_cmp` against zero: -0.0 and +0.0 are `Equal`, NaN is
                // `None` and stays NaN, as PostgreSQL spells it.
                FloatUnaryOp::Sign => k.lanes(dst, [a], |[x]| {
                    encode_f64(decode_f64(x).partial_cmp(&0.0).map_or(f64::NAN, |o| o as i32 as f64))
                }),
            },
            Logical(L::FloatToF32 { a: Reg(a) }) => k.lanes_or_null(dst, [a], |[x]| {
                let f = gnitz_wire::narrow_f32(decode_f64(x));
                (encode_f64(f.map_or(0.0, f64::from)), f.is_none())
            }),
            // The signed test runs in i64, so a U64 target's ceiling is clamped
            // to `i64::MAX` there.
            Logical(L::IntCast { a: Reg(a), fi }) => {
                let (lo, hi) = fi.range();
                if !prog.is_u64(a) {
                    let (lo, hi) = (lo as i64, hi.min(i64::MAX as i128) as i64);
                    k.lanes_or_null(dst, [a], |[x]| (x, x < lo || x > hi))
                } else {
                    k.lanes_or_null(dst, [a], |[x]| (x, x as u64 > hi as u64))
                }
            }
            // Rounded to the nearest integer, ties to even, as PostgreSQL's
            // `rint` does, then range-checked in f64 against the half-open
            // `[lo, hi + 1)`: both bounds are powers of two, so exact, where
            // `2^63-1` and `2^64-1` are not. NaN fails every comparison, as ±∞
            // and an out-of-range value do. A U64 target reads the value as a
            // U64's bits.
            Logical(L::FloatToInt { a: Reg(a), fi }) => {
                let (lo, hi) = fi.range();
                let (lo, hi) = (lo as f64, (hi + 1) as f64);
                if fi == FixedInt::U64 {
                    k.lanes_or_null(dst, [a], |[x]| {
                        let t = decode_f64(x).round_ties_even();
                        let fits = t >= lo && t < hi;
                        (if fits { t as u64 as i64 } else { 0 }, !fits)
                    })
                } else {
                    k.lanes_or_null(dst, [a], |[x]| {
                        let t = decode_f64(x).round_ties_even();
                        let fits = t >= lo && t < hi;
                        (if fits { t as i64 } else { 0 }, !fits)
                    })
                }
            }
            Logical(L::IntMinMax2 { a: Reg(a), b: Reg(b), is_max }) => match (is_max, prog.is_u64(dst)) {
                (true, false) => k.minmax2::<simd::GtSigned>(dst, a, b),
                (false, false) => k.minmax2::<simd::Not<simd::GtSigned>>(dst, a, b),
                (true, true) => k.minmax2::<simd::GtUnsigned>(dst, a, b),
                (false, true) => k.minmax2::<simd::Not<simd::GtUnsigned>>(dst, a, b),
            },
            // `total_cmp` and nothing else: -0.0 and +0.0 are `==`-equal but
            // total_cmp-distinct, so an `==`-based pick would let operand order
            // decide which bit pattern survives.
            Logical(L::FloatMinMax2 { a: Reg(a), b: Reg(b), is_max }) => match is_max {
                true => k.minmax2::<simd::GtTotal>(dst, a, b),
                false => k.minmax2::<simd::Not<simd::GtTotal>>(dst, a, b),
            },

            // ----------------------------------------------------------------
            // Integer set membership (col IN (…) as one opcode)
            // ----------------------------------------------------------------
            // A small set is scanned, the packed bits straight off the operand.
            Instr::IntInSet { value_reg, set_idx } => {
                let set = &prog.int_sets[set_idx as usize];
                if set.len() <= IN_SET_BITS_MAX.min(m) {
                    let mut s = k.at(dst);
                    let (ra, words) = (s.reg(value_reg), s.words());
                    simd::in_set_bits(mo.level, &ra.lanes[..words * 64], set, &mut s.rd.bools[..words]);
                    s.or_nulls([value_reg]);
                    s.unpack_bools();
                } else {
                    k.lanes(dst, [value_reg], |[x]| set.binary_search(&x).is_ok() as i64)
                }
            }

            // ----------------------------------------------------------------
            // Float arithmetic
            // ----------------------------------------------------------------
            Logical(L::FloatArith { op, a: Reg(a), b: Reg(b) }) => match op {
                FloatArithOp::Add => k.lanes(dst, [a, b], |[x, y]| encode_f64(decode_f64(x) + decode_f64(y))),
                FloatArithOp::Sub => k.lanes(dst, [a, b], |[x, y]| encode_f64(decode_f64(x) - decode_f64(y))),
                FloatArithOp::Mul => k.lanes(dst, [a, b], |[x, y]| encode_f64(decode_f64(x) * decode_f64(y))),
                FloatArithOp::Pow => k.lanes(dst, [a, b], |[x, y]| encode_f64(decode_f64(x).powf(decode_f64(y)))),
                FloatArithOp::Div => k.lanes_or_null(dst, [a, b], |[x, y]| {
                    let (fa, fb) = (decode_f64(x), decode_f64(y));
                    let is_zero = fb == 0.0;
                    let fb_safe = if is_zero { 1.0 } else { fb };
                    (encode_f64(fa / fb_safe), Stored(is_zero))
                }),
            },

            // ----------------------------------------------------------------
            // Integer comparisons
            // ----------------------------------------------------------------
            // One arm per (op, order), so the per-row loop carries no branch.
            // `UnsignedSigned` decides a negative `y` by its sign alone.
            Logical(L::Cmp { op, a: Reg(a), b: Reg(b) }) => {
                // Each operand is read with its own signedness, so a U64 value
                // past 2^63 never equals or orders against a negative one; a
                // signed/unsigned pair is swapped into the `UnsignedSigned`
                // orientation.
                let (op, a, b, order) = match (prog.is_u64(a), prog.is_u64(b)) {
                    (false, false) => (op, a, b, IntOrder::Signed),
                    (true, true) => (op, a, b, IntOrder::Unsigned),
                    (true, false) => (op, a, b, IntOrder::UnsignedSigned),
                    (false, true) => (op.converse(), b, a, IntOrder::UnsignedSigned),
                };
                match (op, order) {
                    (CmpOp::Eq, IntOrder::Signed | IntOrder::Unsigned) => k.pred::<simd::Eq>(dst, a, b),
                    (CmpOp::Ne, IntOrder::Signed | IntOrder::Unsigned) => k.pred::<simd::Not<simd::Eq>>(dst, a, b),
                    (CmpOp::Gt, IntOrder::Signed) => k.pred::<simd::GtSigned>(dst, a, b),
                    (CmpOp::Ge, IntOrder::Signed) => k.pred::<simd::Not<simd::GtSigned>>(dst, b, a),
                    (CmpOp::Lt, IntOrder::Signed) => k.pred::<simd::GtSigned>(dst, b, a),
                    (CmpOp::Le, IntOrder::Signed) => k.pred::<simd::Not<simd::GtSigned>>(dst, a, b),
                    (CmpOp::Gt, IntOrder::Unsigned) => k.pred::<simd::GtUnsigned>(dst, a, b),
                    (CmpOp::Ge, IntOrder::Unsigned) => k.pred::<simd::Not<simd::GtUnsigned>>(dst, b, a),
                    (CmpOp::Lt, IntOrder::Unsigned) => k.pred::<simd::GtUnsigned>(dst, b, a),
                    (CmpOp::Le, IntOrder::Unsigned) => k.pred::<simd::Not<simd::GtUnsigned>>(dst, a, b),
                    (CmpOp::Eq, IntOrder::UnsignedSigned) => k.pred::<simd::EqUnsignedSigned>(dst, a, b),
                    (CmpOp::Ne, IntOrder::UnsignedSigned) => k.pred::<simd::Not<simd::EqUnsignedSigned>>(dst, a, b),
                    (CmpOp::Lt, IntOrder::UnsignedSigned) => k.pred::<simd::LtUnsignedSigned>(dst, a, b),
                    (CmpOp::Le, IntOrder::UnsignedSigned) => k.pred::<simd::LeUnsignedSigned>(dst, a, b),
                    (CmpOp::Gt, IntOrder::UnsignedSigned) => k.pred::<simd::Not<simd::LeUnsignedSigned>>(dst, a, b),
                    (CmpOp::Ge, IntOrder::UnsignedSigned) => k.pred::<simd::Not<simd::LtUnsignedSigned>>(dst, a, b),
                }
            }

            // ----------------------------------------------------------------
            // Float comparisons
            // ----------------------------------------------------------------
            // `<` and `<=` are the mirrored comparison, which a NaN fails as it
            // fails them; `<>` is the complement of `=`, which a NaN passes.
            Logical(L::FCmp { op, a: Reg(a), b: Reg(b) }) => match op {
                CmpOp::Eq => k.pred::<simd::EqFloat>(dst, a, b),
                CmpOp::Ne => k.pred::<simd::Not<simd::EqFloat>>(dst, a, b),
                CmpOp::Gt => k.pred::<simd::GtFloat>(dst, a, b),
                CmpOp::Ge => k.pred::<simd::GeFloat>(dst, a, b),
                CmpOp::Lt => k.pred::<simd::GtFloat>(dst, b, a),
                CmpOp::Le => k.pred::<simd::GeFloat>(dst, b, a),
            },

            // ----------------------------------------------------------------
            // Boolean 3VL
            // ----------------------------------------------------------------
            // Word operations over the packed bits. Outside `null_regs` it is
            // plain AND / OR over the truth words, reading and writing no null
            // word. The unpack to `dst`'s lanes is skipped for a bit_only
            // destination, whose only readers are boolean.
            Logical(L::BoolBinary { a: Reg(a), b: Reg(b), is_or }) => {
                let mut s = k.at(dst);
                let (ra, rb, words) = (s.reg(a), s.reg(b), s.words());
                if !prog.may_null(dst) {
                    for ((d, &va), &vb) in s.rd.bools[..words]
                        .iter_mut()
                        .zip(&ra.bools[..words])
                        .zip(&rb.bools[..words])
                    {
                        *d = if is_or { va | vb } else { va & vb };
                    }
                } else {
                    for w in 0..words {
                        let (va, vb, na, nb) = (ra.bools[w], rb.bools[w], ra.nulls[w], rb.nulls[w]);
                        // SQL 3VL: the result is NULL where neither side settles
                        // it — a non-NULL true for OR, a non-NULL false for AND —
                        // and one side is NULL.
                        let (bits, nd) = if is_or {
                            let definite_true = (!na & va) | (!nb & vb);
                            (definite_true, !definite_true & (na | nb))
                        } else {
                            let definite_false = (!na & !va) | (!nb & !vb);
                            let nd = !definite_false & (na | nb);
                            (!nd & va & vb, nd)
                        };
                        s.rd.bools[w] = bits;
                        s.rd.nulls[w] = nd;
                    }
                }
                s.unpack_bools();
            }
            // 3VL: NOT NULL = NULL, its truth bit cleared.
            Logical(L::BoolNot { a: Reg(a) }) => {
                let mut s = k.at(dst);
                let (ra, words) = (s.reg(a), s.words());
                for w in 0..words {
                    s.rd.bools[w] = !ra.bools[w] & !ra.nulls[w];
                    s.rd.nulls[w] = ra.nulls[w];
                }
                s.unpack_bools();
            }

            // ----------------------------------------------------------------
            // IS NULL / IS NOT NULL — a definite boolean, never NULL itself
            // ----------------------------------------------------------------
            // Payload column `pi`'s bit of the batch bitmap, per row.
            Instr::IsNull { pi, invert } => {
                let mut s = k.at(dst);
                let (flip, words) = (if invert { u64::MAX } else { 0 }, s.words());
                let bools = &mut s.rd.bools[..words];
                simd::null_bits(mo.level, mo.null_words(), 1u64 << pi, bools);
                for w in bools {
                    *w ^= flip;
                }
                s.unpack_bools();
            }
            // Register `a`'s null words *are* the packed boolean.
            Logical(L::IsNullReg { a: Reg(a), invert }) => {
                let mut s = k.at(dst);
                let (flip, ra, words) = (if invert { u64::MAX } else { 0 }, s.reg(a), s.words());
                for (d, &n) in s.rd.bools[..words].iter_mut().zip(&ra.nulls) {
                    *d = n ^ flip;
                }
                s.unpack_bools();
            }

            // ----------------------------------------------------------------
            // Type cast. A U64 register is read as u64 first, so values >= 2^63
            // cast to the correct large positive float.
            // ----------------------------------------------------------------
            Logical(L::IntToFloat { a: Reg(a) }) => match prog.is_u64(a) {
                false => k.lanes(dst, [a], |[x]| encode_f64(x as f64)),
                true => k.lanes(dst, [a], |[x]| encode_f64(x as u64 as f64)),
            },

            // ----------------------------------------------------------------
            // Conditional select (SQL CASE blend): rows where `cond` is true and
            // not NULL take `a`'s value and null bit, every other row `b`'s.
            // ----------------------------------------------------------------
            Logical(L::Select { cond: Reg(cond), a: Reg(a), b: Reg(b) }) => {
                let mut s = k.at(dst);
                let (take_a, words) = (s.select_take(cond, a, b), s.words());
                let (la, lb) = (&s.reg(a).lanes[..words * 64], &s.reg(b).lanes[..words * 64]);
                simd::blend(mo.level, &take_a[..words], la, lb, &mut s.rd.lanes[..words * 64]);
                s.pack_bools();
            }
            Logical(L::StrSelect { cond: Reg(cond), a: Reg(a), b: Reg(b) }) => {
                let mut s = k.at(dst);
                let take_a = s.select_take(cond, a, b);
                let ([sa, sb], sd) = split_views(s.views, [a, b], dst, m);
                for ((sd, (sa, sb)), &word) in sd.chunks_mut(64).zip(sa.chunks(64).zip(sb.chunks(64))).zip(&take_a) {
                    for (j, (v, (&x, &y))) in sd.iter_mut().zip(sa.iter().zip(sb)).enumerate() {
                        *v = if (word >> j) & 1 != 0 { x } else { y };
                    }
                }
            }

            // ----------------------------------------------------------------
            // String comparisons (column vs constant / column vs column)
            // ----------------------------------------------------------------
            // Resolution rewrites every opcode that names a column or a pool
            // entry, and lifts out every constant.
            Logical(
                L::LoadCol { .. }
                | L::LoadConst { .. }
                | L::LoadNull
                | L::LoadNullStr
                | L::LoadConstStr { .. }
                | L::IsNull { .. }
                | L::StrColConst { .. }
                | L::StrColCol { .. }
                | L::StrColPrefix { .. }
                | L::IntInSet { .. }
                | L::LoadColStr { .. }
                | L::WideColToFloat { .. }
                | L::StrTrim { .. }
                | L::StrLike { .. },
            ) => unreachable!("resolution lowers {instr:?}"),
            Instr::StrColConst { op, pi, const_idx } => k.str_verdicts(dst, 1 << pi, || {
                cmp_verdicts(op, Column::new(pi, mo), Const::new(prog, const_idx))
            }),
            Instr::StrColCol { op, pi_a, pi_b } => k.str_verdicts(dst, 1 << pi_a | 1 << pi_b, || {
                cmp_verdicts(op, Column::new(pi_a, mo), Column::new(pi_b, mo))
            }),
            Instr::StrColPrefix { pi, off, len } => k.str_verdicts(dst, 1 << pi, || {
                prefix_verdicts(Column::new(pi, mo), &prog.const_arena[off as usize..][..len as usize])
            }),

            // ----------------------------------------------------------------
            // String registers
            // ----------------------------------------------------------------
            // A short cell's view is its inline bytes in the column region, a
            // long one's its blob bytes, a corrupt one empty.
            Instr::LoadColStr { pi } => k.load_col_str(dst, pi),

            Logical(L::StrCmp { op, a: Reg(a), b: Reg(b) }) => match op {
                CmpOp::Eq => k.str_pair_to_scalar(dst, a, b, |x, y| Some((x == y) as i64)),
                CmpOp::Ne => k.str_pair_to_scalar(dst, a, b, |x, y| Some((x != y) as i64)),
                CmpOp::Gt => k.str_pair_to_scalar(dst, a, b, |x, y| Some((x > y) as i64)),
                CmpOp::Ge => k.str_pair_to_scalar(dst, a, b, |x, y| Some((x >= y) as i64)),
                CmpOp::Lt => k.str_pair_to_scalar(dst, a, b, |x, y| Some((x < y) as i64)),
                CmpOp::Le => k.str_pair_to_scalar(dst, a, b, |x, y| Some((x <= y) as i64)),
            },

            // Characters are counted off the bytes; a byte length is the view's own.
            Logical(L::StrLen { a: Reg(a), chars: true }) => k.str_to_scalar(dst, a, |x| Some(char_count(x) as i64)),
            Logical(L::StrLen { a: Reg(a), chars: false }) => {
                let mut s = k.at(dst);
                for (r, v) in s.rd.lanes[..m].iter_mut().zip(str_lane(s.views, a as usize, m)) {
                    *r = v.len as i64;
                }
                s.or_nulls([a]);
                s.pack_bools();
            }

            // A fresh copy in the arena, folded in place; one loop per direction.
            Logical(L::StrCase { a: Reg(a), upper }) => {
                if upper {
                    k.str_kernel(dst, [a], [], |arena, [v], []| {
                        Some(arena_copy_with(arena, bufs, v, |s| s.make_ascii_uppercase()))
                    })
                } else {
                    k.str_kernel(dst, [a], [], |arena, [v], []| {
                        Some(arena_copy_with(arena, bufs, v, |s| s.make_ascii_lowercase()))
                    })
                }
            }

            Logical(L::StrSubstr { src: Reg(src), start_reg, len_reg }) => {
                k.str_substr(dst, src, start_reg.0, len_reg.map(|l| l.0))
            }

            // A sub-view of the source: the bytes are not copied, only the
            // offset and length narrowed. The closure holds its own copy of
            // `bufs`, which keeps the per-row view resolution out of a stack
            // copy; the `str_trim` shape of `expr_kernel_bench` measures it.
            Instr::StrTrim { a, mode, set_idx } => {
                let set = &prog.trim_sets[set_idx as usize];
                let in_set = |b: u8| (set[(b >> 6) as usize] >> (b & 63)) & 1 != 0;
                k.str_kernel(dst, [a], [], move |arena, [v], []| {
                    let s = view_bytes(v, arena, bufs);
                    let (mut lo, mut hi) = (0usize, s.len());
                    if matches!(mode, TrimMode::Both | TrimMode::Leading) {
                        while lo < hi && in_set(s[lo]) {
                            lo += 1;
                        }
                    }
                    if matches!(mode, TrimMode::Both | TrimMode::Trailing) {
                        while hi > lo && in_set(s[hi - 1]) {
                            hi -= 1;
                        }
                    }
                    Some(v.sub(lo, hi - lo))
                });
            }

            Instr::StrLike { src, matcher_idx } => {
                let matcher = &prog.like_matchers[matcher_idx as usize];
                let mut folded = Vec::new();
                k.str_to_scalar(dst, src, |x| Some(matcher.matches(x, &mut folded) as i64));
            }

            Logical(L::StrConcat { a: Reg(a), b: Reg(b), skip_null }) => k.str_concat(dst, a, b, skip_null),

            // One loop per signedness and per integer-or-DECIMAL, so none tests
            // either per row. A DECIMAL is signed; resolve admits its scale only
            // up to `MAX_DECIMAL_SCALE`.
            Logical(L::IntToStr { a: Reg(a), scale }) => match (prog.is_u64(a), scale) {
                (false, 0) => k.text_lanes(dst, a, |v, text| {
                    text.push(scaled_bytes(v.unsigned_abs(), v < 0, 0, &mut [0; VALUE_TEXT_MAX]))
                }),
                (true, 0) => k.text_lanes(dst, a, |v, text| {
                    text.push(scaled_bytes(v as u64, false, 0, &mut [0; VALUE_TEXT_MAX]))
                }),
                (_, sc) => k.text_lanes(dst, a, |v, text| {
                    text.push(scaled_bytes(v.unsigned_abs(), v < 0, sc, &mut [0; VALUE_TEXT_MAX]))
                }),
            },
            Logical(L::TemporalToStr { a: Reg(a), micros }) => match micros {
                true => k.text_lanes(dst, a, |v, text| {
                    text.push(timestamp_bytes(v, &mut [0; VALUE_TEXT_MAX]))
                }),
                false => k.text_lanes(dst, a, |v, text| text.push(date_bytes(v, &mut [0; VALUE_TEXT_MAX]))),
            },
            // The narrowing is exact: an `f32` register holds a widened f32.
            Logical(L::FloatToStr { a: Reg(a), f32 }) => match f32 {
                true => k.text_lanes(dst, a, |v, text| {
                    let _ = fmt::write(text, format_args!("{}", FloatText(decode_f64(v) as f32)));
                }),
                false => k.text_lanes(dst, a, |v, text| {
                    let _ = fmt::write(text, format_args!("{}", FloatText(decode_f64(v))));
                }),
            },

            Logical(L::StrToInt { a: Reg(a), fi }) => {
                let (lo, hi) = fi.range();
                // A U64 value above i64::MAX narrows to its own bit pattern,
                // which is what the register holds; the resolve-time U64
                // tracking makes downstream reads agree.
                k.str_to_scalar(dst, a, |x| {
                    parse_decimal_i128(x).filter(|v| *v >= lo && *v <= hi).map(|v| v as i64)
                });
            }

            Logical(L::StrToFloat { a: Reg(a) }) => {
                k.str_to_scalar(dst, a, |x| {
                    std::str::from_utf8(x.trim_ascii())
                        .ok()
                        .and_then(|t| t.parse::<f64>().ok())
                        .map(encode_f64)
                });
            }
            Logical(L::StrPos { hay: Reg(hay), needle: Reg(needle) }) => {
                k.str_pair_to_scalar(dst, hay, needle, |h, n| {
                    Some(find(h, n).map_or(0, |off| char_count(&h[..off]) as i64 + 1))
                })
            }
            Logical(L::StrSide { src: Reg(src), n_reg, left }) => {
                k.str_kernel(dst, [src], [n_reg.0], |arena, [v], [n]| {
                    let s = view_bytes(v, arena, bufs);
                    // Clamped to the byte length, which no character count exceeds.
                    let n_abs = n.unsigned_abs().min(s.len() as u128) as usize;
                    // A non-negative LEFT and a negative RIGHT count from the start.
                    let counts_from_start = (n >= 0) == left;
                    let cut = if counts_from_start {
                        char_offset(s, n_abs)
                    } else {
                        char_offset_back(s, n_abs)
                    };
                    Some(if left { v.sub(0, cut) } else { v.sub(cut, s.len() - cut) })
                })
            }
            Logical(L::StrReverse { a: Reg(a) }) => k.str_kernel(dst, [a], [], |arena, [v], []| {
                Some(arena_copy_with(arena, bufs, v, reverse_chars))
            }),
            Logical(L::StrReplace {
                s: Reg(subj),
                from: Reg(from),
                to: Reg(to),
            }) => k.str_kernel(dst, [subj, from, to], [], |arena, [vs, vf, vt], []| {
                if vf.len == 0 {
                    return Some(vs);
                }
                let out = arena.len();
                let push = |arena: &mut Vec<u8>, v: StrView| {
                    if arena.len() - out + v.len as usize > u32::MAX as usize {
                        arena.truncate(out);
                        return false;
                    }
                    arena_push_view(arena, bufs, v);
                    true
                };
                let mut lo = 0usize;
                while let Some(k) = find(&view_bytes(vs, arena, bufs)[lo..], view_bytes(vf, arena, bufs)) {
                    if !push(arena, vs.sub(lo, k)) || !push(arena, vt) {
                        return None;
                    }
                    lo += k + vf.len as usize;
                }
                if lo == 0 {
                    return Some(vs);
                }
                if !push(arena, vs.sub(lo, vs.len as usize - lo)) {
                    return None;
                }
                StrView::arena(out, arena.len() - out)
            }),
            Logical(L::StrPad {
                s: Reg(subj),
                n_reg,
                fill: Reg(fill),
                left,
            }) => {
                k.str_kernel(dst, [subj, fill], [n_reg.0], |arena, [vs, vf], [n]| {
                    let s = view_bytes(vs, arena, bufs);
                    if n <= 0 {
                        return Some(StrView::default());
                    }
                    let s_chars = char_count(s);
                    // A width at or below the subject's own length truncates —
                    // the LEFT of `n` characters, a sub-view.
                    if n <= s_chars as i128 {
                        return Some(vs.sub(0, char_offset(s, n as usize)));
                    }
                    let fill = view_bytes(vf, arena, bufs);
                    let fill_chars = char_count(fill);
                    if fill_chars == 0 {
                        return Some(vs);
                    }
                    let pad_chars = usize::try_from(n - s_chars as i128).ok()?;
                    let pad_len = (pad_chars / fill_chars)
                        .checked_mul(fill.len())?
                        .checked_add(char_offset(fill, pad_chars % fill_chars))?;
                    let result = StrView::arena(arena.len(), s.len().checked_add(pad_len)?)?;
                    let (fill_len, fill0) = (fill.len(), fill[0]);
                    // The pad doubles itself: `n` fills cost `log2 n` copies.
                    let push_pad = |arena: &mut Vec<u8>| {
                        let p = arena.len();
                        if fill_len == 1 {
                            arena.resize(p + pad_len, fill0);
                            return;
                        }
                        arena_push_view(arena, bufs, vf.sub(0, fill_len.min(pad_len)));
                        while arena.len() - p < pad_len {
                            let have = arena.len() - p;
                            arena.extend_from_within(p..p + have.min(pad_len - have));
                        }
                    };
                    if left {
                        push_pad(arena);
                        arena_push_view(arena, bufs, vs);
                    } else {
                        arena_push_view(arena, bufs, vs);
                        push_pad(arena);
                    }
                    Some(result)
                })
            }
            Logical(L::StrSplitPart { s: Reg(subj), delim: Reg(delim), n_reg }) => {
                k.str_kernel(dst, [subj, delim], [n_reg.0], |arena, [vs, vd], [n]| {
                    if n == 0 {
                        return None;
                    }
                    let s = view_bytes(vs, arena, bufs);
                    let d = view_bytes(vd, arena, bufs);
                    if d.is_empty() {
                        return Some(if n == 1 || n == -1 { vs } else { StrView::default() });
                    }
                    // The 0-based field index: a negative `n` counts back from
                    // the field total. Off either end is the empty string.
                    let idx = if n > 0 {
                        usize::try_from(n - 1).ok()
                    } else {
                        usize::try_from(-n)
                            .ok()
                            .and_then(|k| fields(s, d).count().checked_sub(k))
                    };
                    let field = idx.and_then(|i| fields(s, d).nth(i));
                    Some(field.map_or(StrView::default(), |(lo, hi)| vs.sub(lo, hi - lo)))
                })
            }
        }
    }
}

/// Carry register `d`'s operands' failure words into its own, by its
/// [`FailRule`], over its kernel's own.
#[inline(never)]
fn carry_failures(prog: &ResolvedProgram, regs: &mut [RegBuf], d: u16, words: usize) {
    let (below, rest) = regs.split_at_mut(d as usize);
    let rd = &mut rest[0];
    match prog.fails[d as usize].rule {
        FailRule::Union(mask) => {
            for r in regs_of(mask) {
                for (e, &f) in rd.fails[..words].iter_mut().zip(&below[r as usize].fails) {
                    *e |= f;
                }
            }
        }
        FailRule::Select { cond, a, b } => {
            let (c, a, b) = (&below[cond as usize], &below[a as usize], &below[b as usize]);
            for w in 0..words {
                let take_a = c.bools[w] & !c.nulls[w];
                rd.fails[w] |= c.fails[w] | (take_a & a.fails[w]) | (!take_a & b.fails[w]);
            }
        }
        FailRule::Skip { a, b } => {
            let (a, b) = (&below[a as usize], &below[b as usize]);
            for w in 0..words {
                rd.fails[w] |= (a.fails[w] | b.fails[w]) & rd.nulls[w];
            }
        }
        FailRule::Bool { a, b, is_or } => {
            let (a, b) = (&below[a as usize], &below[b as usize]);
            // A definite operand of the settling value — TRUE for OR, FALSE for
            // AND — decides the result whatever the other one raised.
            let settles =
                |r: &RegBuf, w: usize| !r.nulls[w] & !r.fails[w] & if is_or { r.bools[w] } else { !r.bools[w] };
            for w in 0..words {
                rd.fails[w] |= (a.fails[w] & !settles(b, w)) | (b.fails[w] & !settles(a, w));
            }
        }
    }
}

#[cfg(test)]
#[path = "tests/morsel.rs"]
mod tests;
