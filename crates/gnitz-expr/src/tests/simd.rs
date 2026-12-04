use super::*;
use crate::test_support::{pairs, simd_levels};

/// The bit patterns a lane predicate has to get right: the integer extremes
/// either side of the sign, and the floats that do not order like their bits.
const EDGES: [i64; 15] = [
    0,
    1,
    -1,
    2,
    i64::MIN,
    i64::MAX,
    i64::MIN + 1,
    f64::NAN.to_bits() as i64,
    (-f64::NAN).to_bits() as i64,
    (-0.0f64).to_bits() as i64,
    f64::INFINITY.to_bits() as i64,
    f64::NEG_INFINITY.to_bits() as i64,
    1.5f64.to_bits() as i64,
    (-1.5f64).to_bits() as i64,
    f64::MIN_POSITIVE.to_bits() as i64,
];

/// Every ordered pair of [`EDGES`], padded to whole words with a fixed mix of
/// arbitrary patterns and small values that collide.
fn operand_lanes() -> (Vec<i64>, Vec<i64>) {
    let (mut a, mut b) = pairs(&EDGES);
    let mut rng = gnitz_foundation::rng::Rng::new(0x9e37_79b9_7f4a_7c15);
    while !a.len().is_multiple_of(64) || a.len() < 512 {
        let (x, y) = (rng.next_u64() as i64, rng.next_u64() as i64);
        let small = a.len().is_multiple_of(3);
        a.push(if small { x % 4 } else { x });
        b.push(if small { y % 4 } else { y });
    }
    (a, b)
}

/// One bit per lane, as a per-row loop packs it.
fn packed(n: usize, bit: impl Fn(usize) -> bool) -> Vec<u64> {
    let mut out = vec![0u64; n.div_ceil(64)];
    for i in (0..n).filter(|&i| bit(i)) {
        out[i / 64] |= 1 << (i % 64);
    }
    out
}

/// `kernel` at every level, into a buffer the length of `want` filled with
/// `fill` beforehand, against `want`.
fn at_every_level<T: Copy + PartialEq + std::fmt::Debug>(
    label: &str,
    want: &[T],
    fill: T,
    kernel: impl Fn(Level, &mut [T]),
) {
    for (level_name, level) in simd_levels() {
        let mut got = vec![fill; want.len()];
        kernel(level, &mut got);
        assert_eq!(got, want, "{label} at {level_name}");
    }
}

/// `P` against the operator it stands for, per row and at every level.
fn check_pred<P: LanePred>(name: &str, holds: impl Fn(i64, i64) -> bool) {
    let (a, b) = operand_lanes();
    for (&x, &y) in a.iter().zip(&b) {
        assert_eq!(P::scalar(x, y), holds(x, y), "{name} of {x:#x}, {y:#x}");
    }
    let want = packed(a.len(), |i| holds(a[i], b[i]));
    at_every_level(name, &want, 0, |level, got| pred_bits::<P>(level, &a, &b, got));
}

#[test]
fn a_predicate_is_its_operator_per_row_and_per_vector() {
    let f = super::decode_f64;
    // An unsigned `x` against a signed `y`, widened so both fit.
    let wide = |x: i64, y: i64| (x as u64 as i128, y as i128);
    check_pred::<Eq>("Eq", |x, y| x == y);
    check_pred::<Not<Eq>>("Not<Eq>", |x, y| x != y);
    check_pred::<GtSigned>("GtSigned", |x, y| x > y);
    check_pred::<Not<GtSigned>>("Not<GtSigned>", |x, y| x <= y);
    check_pred::<GtUnsigned>("GtUnsigned", |x, y| (x as u64) > (y as u64));
    check_pred::<Not<GtUnsigned>>("Not<GtUnsigned>", |x, y| (x as u64) <= (y as u64));
    check_pred::<EqUnsignedSigned>("EqUnsignedSigned", |x, y| wide(x, y).0 == wide(x, y).1);
    check_pred::<Not<EqUnsignedSigned>>("Not<EqUnsignedSigned>", |x, y| wide(x, y).0 != wide(x, y).1);
    check_pred::<LtUnsignedSigned>("LtUnsignedSigned", |x, y| wide(x, y).0 < wide(x, y).1);
    check_pred::<Not<LtUnsignedSigned>>("Not<LtUnsignedSigned>", |x, y| wide(x, y).0 >= wide(x, y).1);
    check_pred::<LeUnsignedSigned>("LeUnsignedSigned", |x, y| wide(x, y).0 <= wide(x, y).1);
    check_pred::<Not<LeUnsignedSigned>>("Not<LeUnsignedSigned>", |x, y| wide(x, y).0 > wide(x, y).1);
    check_pred::<EqFloat>("EqFloat", |x, y| f(x) == f(y));
    check_pred::<Not<EqFloat>>("Not<EqFloat>", |x, y| f(x) != f(y));
    check_pred::<GtFloat>("GtFloat", |x, y| f(x) > f(y));
    check_pred::<GeFloat>("GeFloat", |x, y| f(x) >= f(y));
    check_pred::<GtTotal>("GtTotal", |x, y| f(x).total_cmp(&f(y)).is_gt());
    check_pred::<Not<GtTotal>>("Not<GtTotal>", |x, y| f(x).total_cmp(&f(y)).is_le());
}

#[test]
fn truthy_bits_marks_the_non_zero_lanes() {
    let (a, _) = operand_lanes();
    let want = packed(a.len(), |i| a[i] != 0);
    at_every_level("truthy", &want, 0, |level, got| truthy_bits(level, &a, got));
}

#[test]
fn byte_bits_marks_the_non_zero_bytes() {
    let (a, _) = operand_lanes();
    let bytes: Vec<u8> = a.iter().map(|&x| if x % 3 == 0 { 0 } else { x as u8 | 1 }).collect();
    let want = packed(bytes.len(), |i| bytes[i] != 0);
    at_every_level("byte_bits", &want, 0, |level, got| byte_bits(level, &bytes, got));
}

#[test]
fn in_set_bits_marks_the_members() {
    let (a, b) = operand_lanes();
    for len in [0, 1, 2, 3, 4, 5, 8, 11, 33] {
        let set = &b[..len];
        let want = packed(a.len(), |i| set.contains(&a[i]));
        at_every_level(&format!("{len} values"), &want, 0, |level, got| {
            in_set_bits(level, &a, set, got)
        });
    }
}

#[test]
fn null_bits_gathers_the_selected_columns() {
    let (a, _) = operand_lanes();
    // A row's null word is an arbitrary pattern on one row in three and sparse
    // on the rest, so a column mask both hits and misses.
    let word = |i: usize| {
        if i.is_multiple_of(3) {
            a[i] as u64
        } else {
            1u64 << (i % 64)
        }
    };
    for rows in [0, 1, 63, 64, 65, 200, 256] {
        let bytes: Vec<u8> = (0..rows).flat_map(|i| word(i).to_le_bytes()).collect();
        for cols in [1u64, 1 << 63, 0b1010, u64::MAX, 0] {
            let want = packed(rows, |i| word(i) & cols != 0);
            at_every_level(
                &format!("{rows} rows, cols {cols:#x}"),
                &want,
                u64::MAX,
                |level, got| null_bits(level, &bytes, cols, got),
            );
        }
    }
}

#[test]
fn blend_takes_a_where_the_bit_is_set() {
    let (a, b) = operand_lanes();
    let take: Vec<u64> = (0..a.len() / 64)
        .map(|w| [0, u64::MAX, 0x5555_5555_5555_5555, a[w] as u64][w % 4])
        .collect();
    let want: Vec<i64> = (0..a.len())
        .map(|i| {
            if (take[i / 64] >> (i % 64)) & 1 != 0 {
                a[i]
            } else {
                b[i]
            }
        })
        .collect();
    at_every_level("blend", &want, 0, |level, got| blend(level, &take, &a, &b, got));
}

#[test]
fn bit_lanes_writes_each_bit_as_a_lane() {
    let (a, _) = operand_lanes();
    let bits: Vec<u64> = a
        .iter()
        .take(4)
        .map(|&x| x as u64)
        .chain([0, u64::MAX, 1, 1 << 63])
        .collect();
    let want: Vec<i64> = (0..bits.len() * 64)
        .map(|i| ((bits[i / 64] >> (i % 64)) & 1) as i64)
        .collect();
    at_every_level("bit_lanes", &want, -1, |level, got| bit_lanes(level, &bits, got));
}
