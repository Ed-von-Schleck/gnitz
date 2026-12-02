//! The group-keyed shells: GROUP BY / aggregate, the reduce over its input; and the
//! top-N and window, the two operators over a partition kept in order. Each input
//! opens through the spine, so a projection over a relation read in place is not
//! stored a second time beside an ordered operator's index. The reduce layout they
//! and the ad-hoc fold share is `Frame::group_aggs` and `Frame::keyed_by`.

use super::super::physical::{self, Frame, Relabel, SetUnion, Slot};
use super::super::{AggCol, ColId, ColSet, HirCol, OrderCol, OrderedOp, ProjEntry, RelExpr, hircol_of, reduce_reads};
use super::spine::peel;
use super::{EmitPieces, ViewChain, setop};
use crate::agg::agg_col_def;
use crate::error::GnitzSqlError;
use crate::ir::BExpr;
use gnitz_wire::{
    AggDescriptor, AggFunc as WireAggFunc, Circuit, ColumnDef, GroupAggs, NodeId, NullKeys, ReduceKind, TypeCode,
};
use std::rc::Rc;

/// Lower a `Reduce` of `input` to circuit pieces, whose frame addresses the raw
/// reduce output, which HAVING reads. One row per group key, which the reduce
/// output is keyed on.
///
/// Each aggregate folds a set of rows: the input's, or a DISTINCT argument's
/// `(group, argument)` set. Over one set the reduce reads it; over several, it
/// reads their [`SetUnion`].
pub(super) fn lower_reduce(
    chain: &mut ViewChain,
    input: &Rc<RelExpr>,
    group_cols: &[ColId],
    aggs: &[AggCol],
    kind: ReduceKind,
) -> Result<EmitPieces, GnitzSqlError> {
    let mut cb = Circuit::default();
    let union = SetUnion::of(group_cols, aggs);
    let (node, frame, mut agg) = match union.sets[..] {
        [] | [None] => {
            let (node, frame) = emit_rows(chain, &mut cb, input, group_cols, aggs)?;
            let agg = frame.group_aggs(group_cols, aggs)?;
            (node, frame, agg)
        }
        _ => emit_sets(chain, &mut cb, input, group_cols, aggs, &union)?,
    };
    let mut cols: Vec<Slot> = aggs.iter().map(|c| c.col.slot()).collect();
    // The engine reads group existence off a COUNT(*); a hidden one if no
    // aggregate is one.
    if !agg.aggs.iter().any(|d| d.agg_op == WireAggFunc::Count) {
        let def = agg_col_def(WireAggFunc::Count, None, agg.group_cols.is_empty());
        agg.aggs.push(AggDescriptor::COUNT_STAR);
        cols.push((None, def));
    }
    let out = frame.keyed_by(&agg.group_cols, agg.group_cols.iter().copied(), cols)?;
    cb.reduce(node, agg, kind);
    Ok(EmitPieces { circuit: cb, out, pk_repeats: false })
}

/// `input`'s rows as the reduce over `group_cols` computing `aggs` reads them.
/// The exchange ahead of the reduce carries only the PK and the columns the
/// reduce reads. A projection is linear and every aggregate reads only those,
/// so the reduce's output is the same. An ungrouped reduce pre-aggregates ahead
/// of its exchange, and one grouped on the input's PK exchanges nothing: neither
/// relays its input rows.
fn emit_rows(
    chain: &mut ViewChain,
    cb: &mut Circuit,
    input: &Rc<RelExpr>,
    group_cols: &[ColId],
    aggs: &[AggCol],
) -> Result<(NodeId, Frame), GnitzSqlError> {
    let live: ColSet = reduce_reads(group_cols, aggs).into_iter().collect();
    // The spine's output is what the reduce groups and aggregates over, so the
    // group/argument positions, the strategy and the reduce-output layout all
    // resolve against it.
    let (node, frame) = peel(chain, input, &live).open(chain)?.emit(cb, Relabel::Slots, None)?;
    let pk = frame.schema.pk_cols();
    let group = frame.reduce_group(group_cols)?;
    let unread = (0..frame.layout.len())
        .filter(|&slot| !pk.contains(&(slot as u32)))
        .any(|slot| !frame.layout[slot].is_some_and(|id| live.contains(id)));
    if group.is_empty() || group == pk || !unread {
        return Ok((node, frame));
    }
    let items: Vec<ProjEntry> = (frame.layout.iter().zip(frame.schema.columns()))
        .filter_map(|(id, def)| id.filter(|&id| live.contains(id)).map(|id| (id, def)))
        .map(|(id, def)| ProjEntry::passthrough(HirCol::new(id, def.clone())))
        .collect();
    let (map, pruned) = physical::projection_map(&items, &frame)?;
    Ok((map.map_or(node, |map| cb.map_expr(node, map)), pruned))
}

/// The rows the reduce over `group_cols` computing `aggs` reads, whose sets
/// `union` names, over one read of `input`, and the reduce's group and
/// aggregate columns over them. One DISTINCT argument's set is read as it is.
/// Several sets are read as their union, each image keyed by one constant.
fn emit_sets(
    chain: &mut ViewChain,
    cb: &mut Circuit,
    input: &Rc<RelExpr>,
    group_cols: &[ColId],
    aggs: &[AggCol],
    union: &SetUnion,
) -> Result<(NodeId, Frame, GroupAggs), GnitzSqlError> {
    let live: ColSet = reduce_reads(group_cols, aggs).into_iter().collect();
    let (rows, rows_frame) = peel(chain, input, &live).open(chain)?.emit(cb, Relabel::Slots, None)?;
    if let [Some(arg)] = union.sets[..] {
        let (node, frame) = value_set(cb, input, &union.groups, arg, rows, &rows_frame)?;
        let agg = frame.group_aggs(group_cols, aggs)?;
        return Ok((node, frame, agg));
    }
    let in_cols = input.cols();
    let key = ColumnDef::new("_set_key", TypeCode::U64, false).hidden();
    let payload = union.payload(|id| hircol_of(&in_cols, id).def.clone());
    let mut branches = Vec::with_capacity(union.sets.len());
    for &set in &union.sets {
        let (node, from) = match set {
            None => (rows, rows_frame.clone()),
            Some(arg) => value_set(cb, input, &union.groups, arg, rows, &rows_frame)?,
        };
        let image = union.image(set, |id| Ok(BExpr::ColRef(from.slot(id)?)))?;
        let items = std::iter::once((BExpr::LitInt(0), None, key.clone()))
            .chain((image.into_iter().zip(payload.iter().cloned())).map(|(e, (id, def))| (e, id, def)))
            .collect();
        let (map, mapped) = physical::keyed_map(items, &from)?;
        // The constant ahead of the payload keys the image.
        let npk = mapped.schema.pk_cols().len();
        let keep: Vec<u32> = (npk + 1..mapped.layout.len()).map(|s| s as u32).collect();
        let node = cb.map_expr(node, map);
        branches.push(cb.map_reindex(node, &[(npk as u32, TypeCode::U64)], &keep, NullKeys::Keep));
    }
    let node = (branches.into_iter())
        .reduce(|a, b| cb.union(a, b))
        .expect("a union of at least two sets");
    let frame = Frame::keyed(vec![key], payload)?;
    let aggs = (aggs.iter())
        .map(|c| {
            let (op, at) = union.read_by(c);
            AggDescriptor::of(op, (1 + at) as u32)
        })
        .collect();
    let group_cols = frame.reduce_group(&union.groups)?;
    Ok((node, frame, GroupAggs { group_cols, aggs }))
}

/// The set of `input`'s distinct `(groups, arg)` values, over its rows `rows`
/// emitted as `frame`: keyed by its element, and clamped.
fn value_set(
    cb: &mut Circuit,
    input: &Rc<RelExpr>,
    groups: &[ColId],
    arg: ColId,
    rows: NodeId,
    frame: &Frame,
) -> Result<(NodeId, Frame), GnitzSqlError> {
    let in_cols = input.cols();
    let mut keys = groups.to_vec();
    if !keys.contains(&arg) {
        keys.push(arg);
    }
    let cols: Vec<HirCol> = keys.iter().map(|&k| hircol_of(&in_cols, k).clone()).collect();
    let leaf = RelExpr::project(Rc::clone(input), ProjEntry::passthroughs(cols.clone()));
    let set = RelExpr::distinct(leaf, "DISTINCT aggregate")?;
    let leaf = setop::Leaf { cols, node: rows, frame: frame.clone() };
    let frame = setop::emit_keyed(cb, &set, &[leaf])?;
    Ok((cb.out(), frame))
}

/// Lower an `Ordered` node over `input` to circuit pieces.
pub(super) fn lower_ordered(
    chain: &mut ViewChain,
    input: &Rc<RelExpr>,
    partition: &[ColId],
    order: &[OrderCol],
    op: &OrderedOp,
) -> Result<EmitPieces, GnitzSqlError> {
    let live: ColSet = input.cols().iter().map(|c| c.id).collect();
    let mut cb = Circuit::default();
    let (node, frame) = peel(chain, input, &live)
        .open(chain)?
        .emit(&mut cb, Relabel::Never, None)?;
    let npk = frame.schema.pk_cols().len();
    debug_assert!(
        frame.schema.pk_cols().iter().copied().eq(0..npk as u32),
        "the input leads with its key, which the index carries as its tie-break"
    );

    let aggs: &[AggCol] = match op {
        OrderedOp::Window { aggs, .. } => aggs,
        OrderedOp::TopN(_) => &[],
    };
    let group = frame.group_aggs(partition, aggs)?;
    crate::tail::reject_order_key_count(order.len())?;
    let keys = frame.order_keys(order)?;

    // The columns the operator adds behind its input's.
    let tail = op.added_cols().map(HirCol::slot).collect();
    let out = frame.keyed_by(&group.group_cols, 0..frame.schema.columns().len() as u32, tail)?;
    // The operator, and whether a partition — the key — holds more than one row.
    let pk_repeats = match op {
        OrderedOp::TopN(slots) => {
            cb.top_n(node, &group.group_cols, &keys, *slots);
            slots.keep > 1
        }
        OrderedOp::Window { rank, dense_rank, .. } => {
            cb.window(node, group, &keys, (rank.is_some(), dense_rank.is_some()));
            true
        }
    };
    Ok(EmitPieces { circuit: cb, out, pk_repeats })
}
