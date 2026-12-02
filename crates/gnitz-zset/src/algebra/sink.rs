//! [`SinkPlan`]: the sink of an ad-hoc read over one worker's surviving rows —
//! the map, then a forward, a prefix cut, a top-k or a fold.

use std::borrow::Cow;

use gnitz_expr::{OnEvalError, RowFilter};

use gnitz_wire::{ReadSink, RowsCut, SinkKind};

use super::aggregate::AdhocFold;
use super::map::MapPlan;
use super::order::{OrderCol, RowRanking, order_cols};
use crate::repr::Batch;
use crate::schema::SchemaDescriptor;

/// A read sink resolved against its source schema, and the reply it is building.
pub struct SinkPlan {
    /// The maps every survivor goes through first, each into the same layout,
    /// their images together the sink's input; empty where the sink reads the
    /// survivors themselves. A rows sink has at most one.
    maps: Vec<MapPlan>,
    kind: Kind,
}

enum Kind {
    /// Forward every survivor.
    Rows(Batch),
    /// Survivors until their summed weight reaches the window; `left` is the
    /// weight still to reach.
    Prefix { keeper: Batch, left: i64 },
    /// The survivors a top-k keeps.
    TopK { keeper: Batch, top: TopK },
    /// Partial reduce-output rows.
    Fold {
        /// The one mapped batch of the whole scan, used only under a map:
        /// `clear` keeps its buffers.
        mapped: Batch,
        fold: Box<AdhocFold>,
    },
}

/// Every survivor, trimmed back down to the smallest under `order` whose summed
/// weight covers `window`.
struct TopK {
    order: Vec<OrderCol>,
    window: i64,
    /// The weight the keeper holds.
    summed: i64,
    /// The largest lead the last trim kept: a later row above it is outside the window.
    bound: Option<u128>,
}

impl SinkPlan {
    /// `sink` over `src_schema`, refused for a sink the schema cannot serve — a
    /// corrupt request: the client pre-compiled the identical program at plan
    /// time. `group_cap` bounds a fold's distinct groups, and `on_error` is what
    /// an evaluation error does to its map.
    pub fn from_wire(
        src_schema: &SchemaDescriptor,
        sink: &ReadSink,
        group_cap: usize,
        on_error: OnEvalError,
    ) -> Result<Self, String> {
        // A further map's image is beside the map's, never beside the rows.
        if sink.map.is_none() && sink.maps().next().is_some() {
            return Err("a fold's further maps follow its map".into());
        }
        let maps = (sink.maps())
            .map(|m| MapPlan::from_compute_map(src_schema, m, on_error))
            .collect::<Result<Vec<_>, String>>()?;
        let sink_in = maps.first().map_or(*src_schema, |m| *m.output_schema());
        if maps.iter().any(|m| *m.output_schema() != sink_in) {
            return Err("a fold's maps write different layouts".into());
        }
        let kind = match &sink.kind {
            SinkKind::Fold { agg, .. } => Kind::Fold {
                fold: Box::new(AdhocFold::new(&sink_in, agg, group_cap)?),
                mapped: Batch::empty_with_schema(&sink_in),
            },
            SinkKind::Rows { cut } => {
                let keeper = Batch::empty_with_schema(&sink_in);
                match cut {
                    None => Kind::Rows(keeper),
                    Some(RowsCut { k, order }) => {
                        // Saturated: a wrapped negative window would truncate the answer.
                        let window = i64::try_from(k.get()).unwrap_or(i64::MAX);
                        if order.is_empty() {
                            Kind::Prefix { keeper, left: window }
                        } else {
                            let top = TopK {
                                order: order_cols(order, &sink_in, true)?,
                                window,
                                summed: 0,
                                bound: None,
                            };
                            Kind::TopK { keeper, top }
                        }
                    }
                }
            }
        };
        Ok(SinkPlan { maps, kind })
    }

    /// The first evaluation error a mapped value of a pushed row met.
    pub fn failure(&self) -> Option<gnitz_expr::EvalError> {
        self.maps.iter().find_map(MapPlan::failure)
    }

    /// The layout [`Self::finish`] emits.
    pub fn output_schema(&self) -> &SchemaDescriptor {
        match &self.kind {
            Kind::Rows(keeper) | Kind::Prefix { keeper, .. } | Kind::TopK { keeper, .. } => keeper.schema(),
            Kind::Fold { fold, .. } => fold.output_schema(),
        }
    }

    /// Whether this sink folds its survivors where they stand rather than
    /// copying them: a source that filters its rows out ahead of it saves it no
    /// copy.
    pub fn folds(&self) -> bool {
        matches!(self.kind, Kind::Fold { .. })
    }

    /// Whether this sink keeps every survivor as it is, unmapped and uncut: a
    /// source drained for it in chunks bounds no memory, the sink holding every
    /// chunk's rows anyway.
    pub fn forwards_every_row(&self) -> bool {
        self.maps.is_empty() && matches!(self.kind, Kind::Rows(_))
    }

    /// How many source rows the first drain needs to visit: an unordered cut
    /// no more than its window, any other sink no fewer than every row.
    pub fn first_drain(&self) -> usize {
        match &self.kind {
            Kind::Prefix { left, .. } => *left as usize,
            _ => usize::MAX,
        }
    }

    /// Take the rows of one source chunk `filter` keeps, cutting at the row a
    /// window ends in. `Ok(true)` once the sink needs no more rows; `Err` past a
    /// fold's group cap.
    pub fn push(&mut self, chunk: Cow<'_, Batch>, filter: &mut RowFilter) -> Result<bool, String> {
        let SinkPlan { maps, kind } = self;
        let ranges = filter.ranges(&chunk.as_mem_batch());
        let map = maps.first_mut();
        match kind {
            Kind::Rows(keeper) => {
                append_survivors(map, chunk, keeper, ranges);
                Ok(false)
            }
            Kind::Prefix { keeper, left } => {
                let mb = chunk.as_mem_batch();
                // Cut at the row whose weight reaches the window: a range, or a
                // hydrated group, can run far past it.
                let mut taken = ranges.len();
                for (i, (s, e)) in ranges.iter_mut().enumerate() {
                    let range_sum = mb.sum_weights(*s, *e);
                    if range_sum < *left {
                        *left -= range_sum;
                        continue;
                    }
                    let (mut end, mut l) = (*s, *left);
                    while l > 0 && end < *e {
                        l -= mb.get_weight(end);
                        end += 1;
                    }
                    *left = l;
                    *e = end;
                    taken = i + 1;
                    break;
                }
                append_survivors(map, chunk, keeper, &ranges[..taken]);
                Ok(*left <= 0)
            }
            Kind::TopK { keeper, top } => {
                let before = keeper.len();
                append_survivors(map, chunk, keeper, ranges);
                top.summed = top
                    .summed
                    .saturating_add(keeper.as_mem_batch().sum_weights(before, keeper.len()));
                // Mid-scan the keeper is still growing, so a trim at `window`
                // would re-sort after every chunk to shed rows the next chunk
                // replaces.
                if top.summed > top.window.saturating_mul(2) {
                    top.trim(keeper);
                }
                Ok(false)
            }
            Kind::Fold { mapped, fold } => {
                if maps.is_empty() {
                    fold.fold_ranges(&chunk, ranges)?;
                }
                for plan in maps {
                    mapped.clear();
                    plan.append_map_ranges(&chunk.as_mem_batch(), mapped, ranges);
                    // The map already dropped the non-survivors, so every row
                    // of `mapped` folds.
                    fold.fold_ranges(mapped, &[(0, mapped.len())])?;
                }
                Ok(false)
            }
        }
    }

    /// The reply: the kept rows, or one partial row per group.
    pub fn finish(self) -> Batch {
        match self.kind {
            Kind::Rows(keeper) | Kind::Prefix { keeper, .. } => keeper,
            Kind::TopK { mut keeper, mut top } => {
                // The keeper is the reply now: shed it down to the smallest
                // superset the client can still cut exactly. At or below the
                // window that cuts nothing.
                if top.summed > top.window {
                    top.trim(&mut keeper);
                }
                keeper
            }
            Kind::Fold { fold, .. } => fold.finish(),
        }
    }
}

impl TopK {
    /// Trim `keeper` to its comparator-smallest rows whose summed weight covers
    /// the window, in no particular order. The boundary row stays whole: only
    /// the client, which sees every worker's rows, may clip it.
    fn trim(&mut self, keeper: &mut Batch) {
        let mb = keeper.as_mem_batch();
        let kept =
            RowRanking::new(&self.order, &mb).keep_covering(self.window, self.bound, |r| keeper.get_weight(r as usize));
        self.summed = kept.summed;
        self.bound = kept.bound;
        *keeper = keeper.indexed_rows(&kept.rows);
    }
}

/// Append one chunk's survivor ranges onto the keeper, through the map when there
/// is one. An unmapped chunk whose every row survives into an empty keeper
/// becomes the keeper, moved when it is owned.
fn append_survivors(map: Option<&mut MapPlan>, chunk: Cow<'_, Batch>, keeper: &mut Batch, ranges: &[(usize, usize)]) {
    match map {
        None if keeper.is_empty() && *ranges == [(0, chunk.len())] => {
            let mut whole = chunk.into_owned();
            whole.set_schema(keeper.schema());
            *keeper = whole;
        }
        None => keeper.append_ranges(&chunk.as_mem_batch(), ranges),
        Some(p) => p.append_map_ranges(&chunk.as_mem_batch(), keeper, ranges),
    }
}
