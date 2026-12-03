//! ReadSpec — an ad-hoc bounded read: a bound, the keys it excludes, a
//! predicate, then a sink (rows or a fold). The master routes a request blob by
//! `peek_bound`; the worker's `decode` is the trust boundary.

use std::num::NonZeroU64;
use std::ops::Range;

use crate::codec::{Reader, Wire, Writer, decode_all};
use crate::operator::{ComputeMap, GroupAggs, MAX_ORDER_KEYS, OrderKey};
use crate::pk::{PkBytes, PkKeys, strictly_ascending};
use crate::range::KeyRange;
use crate::{MAX_COLUMNS, MAX_PK_BYTES};

wire_enum! {
    /// The tag a [`ReadBound`] leads with.
    pub(crate) enum BoundTag: u8 {
        None = 0,
        Range = 1,
        PkSet = 2,
    }
}

wire_enum! {
    /// The tag a [`SinkKind`] leads with.
    enum SinkTag: u8 {
        Rows = 0,
        Fold = 1,
    }
}

/// What the worker does with the rows surviving `bound` + `predicate`: an
/// optional map, then exactly one of the two sink kinds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadSink {
    /// The map between the predicate and the sink, compiled over the SOURCE
    /// schema: its output is the source's PK columns followed by the declared
    /// slots. `None` = the sink reads the source rows themselves.
    pub map: Option<ComputeMap>,
    pub kind: SinkKind,
}

/// A rows sink's cut: stop once the forwarded rows' summed weight reaches `k`,
/// taking the `order`-smallest rows when `order` is non-empty.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowsCut {
    /// OFFSET + LIMIT in logical rows (summed weight).
    pub k: NonZeroU64,
    /// ORDER BY keys applied in sequence; `col` numbers the sink input: the
    /// map's output (source PK first, then the declared slots), or the source
    /// itself with no map. `len ≤ MAX_ORDER_KEYS`; empty = the first rows the
    /// walk yields.
    pub order: Vec<OrderKey>,
}

/// The two sinks. A fold carries no cut: all SQL-level finishing on an
/// aggregate result is client-side.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SinkKind {
    /// Forward rows, every one or the ones `cut` keeps.
    Rows { cut: Option<RowsCut> },
    /// Fold rows into per-group accumulators (GROUP BY / global aggregate /
    /// DISTINCT) on each worker and emit partial reduce-output rows: a `Reduce`'s
    /// output over the same group set. `agg`'s `group_cols` and `aggs[].col_idx`
    /// index the sink input, and `agg.aggs` is the physical reduce layout, not
    /// the SELECT list.
    ///
    /// The sink input is each survivor as [`ReadSink::map`] gives it, and its
    /// image under each of `also` beside it, over the same source schema to the
    /// same layout: a fold of the union of those projections. `also` is empty
    /// where there is no map.
    Fold { agg: GroupAggs, also: Vec<ComputeMap> },
}

impl ReadSink {
    /// The identity sink: forward every surviving row unmapped, unordered,
    /// unbounded.
    pub fn all_rows() -> Self {
        ReadSink {
            map: None,
            kind: SinkKind::Rows { cut: None },
        }
    }

    /// Each map a survivor goes through, its images together the sink's
    /// input; none for a sink reading the survivors themselves.
    pub fn maps(&self) -> impl Iterator<Item = &ComputeMap> {
        let also = match &self.kind {
            SinkKind::Fold { also, .. } => &also[..],
            SinkKind::Rows { .. } => &[],
        };
        self.map.iter().chain(also)
    }
}

/// The bound a `ReadSpec` walks before the predicate and the sink. A range carries
/// key images; a `PkSet` carries OPK keys.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadBound {
    /// Full merged cursor — a plain scan with a server-side predicate.
    None,
    /// Exact, and holds no row with a NULL in a listed column.
    Range(KeyRange),
    /// An exact key set, at any PK arity — a `pk IN (…)` gather or one fully
    /// pinned key.
    PkSet(PkKeys),
}

/// A parameterized bounded scan: bound → excluded keys → predicate → sink (row
/// forwarding or aggregate fold), executed on the workers over one merged
/// partition cursor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadSpec {
    pub bound: ReadBound,
    /// OPK keys at the source's `pk_stride` whose rows the read drops before
    /// the predicate sees them: the keys a client transaction has written,
    /// whose rows it supplies itself. `None` excludes nothing; a list is never
    /// empty.
    pub exclude: Option<PkKeys>,
    /// Compiled predicate over the SOURCE schema ("EXPR" blob). Empty = the
    /// bound is exact and no residual filter runs.
    pub predicate: Vec<u8>,
    pub sink: ReadSink,
}

impl ReadSpec {
    /// Every row `bound` walks, unfiltered and unmapped.
    pub fn all_rows(bound: ReadBound) -> Self {
        ReadSpec {
            bound,
            exclude: None,
            predicate: Vec::new(),
            sink: ReadSink::all_rows(),
        }
    }

    /// Whether this is the relation whole: nothing bounded, excluded, filtered,
    /// mapped, cut or folded.
    pub fn is_whole(&self) -> bool {
        matches!(self.bound, ReadBound::None)
            && self.exclude.is_none()
            && self.predicate.is_empty()
            && matches!(
                self.sink,
                ReadSink {
                    map: None,
                    kind: SinkKind::Rows { cut: None }
                }
            )
    }

    /// The blob of a SCAN_MULTI item.
    pub fn encode(&self) -> Vec<u8> {
        let map = self.sink.map.as_ref().map_or(0, |m| m.program.len());
        let keys = match &self.bound {
            ReadBound::PkSet(k) => k.as_bytes().len(),
            ReadBound::Range(r) => 32 * r.spans().len(),
            ReadBound::None => 0,
        };
        let excluded = self.exclude.as_ref().map_or(0, |k| k.as_bytes().len());
        let mut w = Writer::with_capacity(64 + self.predicate.len() + keys + excluded + map);

        w.put(&self.bound)
            .put(&self.exclude)
            .bytes32(&self.predicate)
            .put(&self.sink.map);

        match &self.sink.kind {
            // `k`, or `0` for no cut; only a cut carries an order list.
            SinkKind::Rows { cut: None } => w.put(&SinkTag::Rows).u64(0),
            SinkKind::Rows { cut: Some(cut) } => w.put(&SinkTag::Rows).u64(cut.k.get()).list(&cut.order),
            SinkKind::Fold { agg, also } => w.put(&SinkTag::Fold).put(agg).list(also),
        };
        w.into_vec()
    }

    /// A malformed frame is an `Err`.
    pub fn decode(buf: &[u8]) -> Result<ReadSpec, String> {
        decode_all(buf, "read_spec", |r| {
            let bound = r.get()?;

            let exclude: Option<PkKeys> = r.get()?;
            if exclude.as_ref().is_some_and(PkKeys::is_empty) {
                return Err("an exclusion lists no key".to_string());
            }

            let predicate = r.bytes32()?.to_vec();

            let map = r.get()?;

            let kind = match r.get()? {
                SinkTag::Rows => {
                    let cut = match NonZeroU64::new(r.u64()?) {
                        None => None,
                        Some(k) => Some(RowsCut {
                            k,
                            order: r.list("order keys", MAX_ORDER_KEYS)?,
                        }),
                    };
                    SinkKind::Rows { cut }
                }
                SinkTag::Fold => SinkKind::Fold {
                    agg: r.get()?,
                    also: r.list("fold map list", MAX_COLUMNS)?,
                },
            };

            Ok(ReadSpec {
                bound,
                exclude,
                predicate,
                sink: ReadSink { map, kind },
            })
        })
    }
}

/// The head of the one `PkSet` layout: the stride and the key count, which the
/// keys follow.
fn write_pk_set_head(w: &mut Writer, stride: usize, count: usize) {
    w.u8(stride as u8).u32(count as u32);
}

/// A `PkSet` layout's stride and keys, not checked for order.
fn read_pk_set<'a>(r: &mut Reader<'a>) -> Result<(usize, &'a [u8]), String> {
    let stride = r.u8()? as usize;
    if !(1..=MAX_PK_BYTES).contains(&stride) {
        return Err(format!("PkSet stride {stride} outside 1..={MAX_PK_BYTES}"));
    }
    let count = r.u32()? as usize;
    let keys = r.take(count * stride)?;
    Ok((stride, keys))
}

impl ReadBound {
    /// The range a `Range` bound walks; `None` for any other bound.
    pub fn range(&self) -> Option<&KeyRange> {
        match self {
            ReadBound::Range(r) => Some(r),
            ReadBound::None | ReadBound::PkSet(_) => None,
        }
    }
}

impl PkKeys {
    /// A `HasPk` probe's blob: the keys as a `PkSet` bound, the layout
    /// [`peek_bound`] routes.
    pub fn encode_probe(&self) -> Vec<u8> {
        // The tag, the stride byte, the `u32` count, then the keys.
        let mut w = Writer::with_capacity(1 + 1 + 4 + self.as_bytes().len());
        w.put(&BoundTag::PkSet).put(self);
        w.into_vec()
    }

    /// [`Self::encode_probe`]'s inverse.
    pub fn decode_probe(buf: &[u8]) -> Result<PkKeys, String> {
        decode_all(buf, "pk_probe", |r| match r.get()? {
            ReadBound::PkSet(keys) => Ok(keys),
            ReadBound::None | ReadBound::Range(_) => Err("a probe carries a PkSet bound".into()),
        })
    }
}

/// The kind tag, then that kind's layout. [`peek_bound`] reads the same layout.
impl Wire for ReadBound {
    fn write(&self, w: &mut Writer) {
        match self {
            ReadBound::None => {
                w.put(&BoundTag::None);
            }
            ReadBound::Range(range) => {
                w.put(&BoundTag::Range).put(range);
            }
            ReadBound::PkSet(keys) => {
                w.put(&BoundTag::PkSet).put(keys);
            }
        }
    }

    /// A malformed bound is an `Err`.
    fn read(r: &mut Reader) -> Result<Self, String> {
        Ok(match r.get()? {
            BoundTag::None => ReadBound::None,
            BoundTag::Range => ReadBound::Range(r.get()?),
            BoundTag::PkSet => ReadBound::PkSet(r.get()?),
        })
    }
}

/// The stride, the count, then the keys; [`peek_bound`] reads the same layout.
impl Wire for PkKeys {
    fn write(&self, w: &mut Writer) {
        write_pk_set_head(w, self.stride(), self.len());
        w.raw(self.as_bytes());
    }

    /// Keys out of order are an `Err`.
    fn read(r: &mut Reader) -> Result<Self, String> {
        let (stride, bytes) = read_pk_set(r)?;
        if !strictly_ascending(bytes, stride) {
            return Err("PkSet keys are not strictly ascending".into());
        }
        Ok(PkKeys::from_sorted(stride, PkBytes::from_slice(bytes)))
    }
}

/// The bound of an encoded request that routing reads, without decoding the
/// rest.
pub enum BoundPeek<'a> {
    Range(KeyRange),
    PkSet(PkSetPeek<'a>),
}

/// A request's `PkSet` key list, borrowed in place from its blob.
pub struct PkSetPeek<'a> {
    blob: &'a [u8],
    /// The list's whole encoding inside `blob`: stride, count and keys.
    span: Range<usize>,
    pub stride: usize,
    pub keys: &'a [u8],
}

impl PkSetPeek<'_> {
    /// The blob once per worker of `nw`: `owners` names the worker of each key
    /// of [`Self::keys`] in turn, and worker `w`'s copy carries the keys it
    /// names `w` — a subsequence, so still strictly ascending — and every other
    /// byte verbatim, so it decodes to the same spec over those keys. A worker
    /// owning no key gets an empty `Vec`.
    pub fn split(&self, owners: &[u8], nw: usize) -> Vec<Vec<u8>> {
        assert_eq!(owners.len() * self.stride, self.keys.len(), "one owner per key");
        let mut counts = [0usize; crate::MAX_WORKERS];
        for &o in owners {
            counts[o as usize] += 1;
        }
        let (head, tail) = (&self.blob[..self.span.start], &self.blob[self.span.end..]);
        // Every byte but the keys: head, stride, count and tail.
        let fixed = self.blob.len() - self.keys.len();
        let mut out: Vec<Vec<u8>> = counts[..nw]
            .iter()
            .map(|&n| {
                if n == 0 {
                    return Vec::new();
                }
                let mut w = Writer::with_capacity(fixed + n * self.stride);
                w.raw(head);
                write_pk_set_head(&mut w, self.stride, n);
                w.into_vec()
            })
            .collect();
        /// Each key, `N` bytes wide or `stride` where `N = 0`, onto its owner's spec.
        fn scatter<const N: usize>(keys: &[u8], stride: usize, owners: &[u8], out: &mut [Vec<u8>]) {
            let w = if N == 0 { stride } else { N };
            for (k, &o) in keys.chunks_exact(w).zip(owners) {
                out[o as usize].extend_from_slice(&k[..w]);
            }
        }
        let scatter = match self.stride {
            8 => scatter::<8>,
            16 => scatter::<16>,
            _ => scatter::<0>,
        };
        scatter(self.keys, self.stride, owners, &mut out);
        for v in out.iter_mut().filter(|v| !v.is_empty()) {
            v.extend_from_slice(tail);
        }
        out
    }
}

/// The routing bound of a SCAN_MULTI item's blob. `None` for any other bound or
/// a malformed prefix.
pub fn peek_bound(blob: &[u8]) -> Option<BoundPeek<'_>> {
    let mut r = Reader::new(blob);
    match BoundTag::from_wire(r.u8().ok()?)? {
        BoundTag::Range => r.get().ok().map(BoundPeek::Range),
        BoundTag::PkSet => {
            let start = r.pos();
            let (stride, keys) = read_pk_set(&mut r).ok()?;
            Some(BoundPeek::PkSet(PkSetPeek { blob, span: start..r.pos(), stride, keys }))
        }
        BoundTag::None => None,
    }
}

#[cfg(test)]
#[path = "tests/read_spec.rs"]
mod tests;
