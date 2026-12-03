//! Direct `SELECT`: an ad-hoc SELECT reads exactly one relation, served through
//! the **parameterized bounded read** (a `ReadSpec` rows sink executed
//! server-side: bound pushdown, predicate, projection, ORDER BY / LIMIT top-k)
//! or, for aggregate / DISTINCT shapes, through the **fold sink** (a per-worker
//! hash-fold + client finishing) — except a DISTINCT over rows already a set,
//! which reads as rows. A FROM-less SELECT reads nothing: its one
//! constant row is a projection over the global ground row, computed at plan time.
//!
//! A query that *derives* a new relation — a JOIN, a set operation, an EXISTS/IN
//! or scalar subquery — has no single-relation sink and is rejected
//! ([`crate::error::derivation`]), pointing at CREATE VIEW: the binder refuses a
//! set operation, a joining FROM and a subquery where it meets one, and the read
//! lowering a CTE or derived table that derives. A read the direct path merely cannot
//! express is a feature-named rejection, never that template. The body and its
//! CTEs bind through the view binder (`hir::bind_adhoc_read`), so a CTE reads
//! through the sink of the flat query it composes to.
//!
//! Planning is separate from dispatch, and the seam is [`ReadPlan`]:
//! [`plan_read`] validates, resolves, and decides the sink's access and reply
//! shape without reaching a server; [`execute_select`] runs the resulting plan and
//! `dml::explain` formats the same plan instead of dispatching it.

use crate::SqlResult;
use crate::access::bound_and_predicate;
use crate::catalog::Catalog;
use crate::error::GnitzSqlError;
use crate::exec::agg_finish::FoldFinish;
use crate::exec::client_map::ClientMap;
use crate::exec::order::ResultCut;
use crate::hir::{AdhocRead, AdhocShape, FoldPieces, RowsReply, bind_adhoc_read};
use crate::project::compute_map;
use crate::tail::extract_limit_offset;
use crate::validate::{QueryEnvelope, reject_unhonored_query_clauses};
use gnitz_core::{GnitzClient, RelDescriptor, ScanReply, Schema, ZSetBatch};
use gnitz_wire::{ReadBound, ReadSink, ReadSpec, RowsCut, SinkKind, WeightSlots};
use sqlparser::ast::Query;
use std::num::NonZeroU64;
use std::sync::Arc;

// ---------------------------------------------------------------------------
// The planning seam
// ---------------------------------------------------------------------------

/// A finished ad-hoc read: what it reads and the client finish over the result.
#[derive(Clone)]
pub(crate) struct ReadPlan {
    pub(super) case: ReadCase,
    /// The result's: the rows reply, the fold's finalize output, or the constant row.
    pub(super) schema: Arc<Schema>,
    /// ORDER BY / OFFSET / LIMIT over the finished result; unordered for a constant row,
    /// which one row sorts to itself.
    pub(super) cut: ResultCut,
}

#[derive(Clone)]
pub(super) enum ReadCase {
    /// A read whose reply is the result, under [`ReadPlan::schema`].
    Rows {
        read: SpecRead,
        /// [`RowsReply::copied`].
        copied: Vec<(u32, u32)>,
        /// `FOR UPDATE`: inside a transaction, the rows the result holds are
        /// locked ([`GnitzClient::txn_read_for_update`]). Only a read of a
        /// table sets it.
        locks: bool,
    },
    Fold {
        read: SpecRead,
        finish: Box<FoldFinish>,
        /// The reduce input the fold spec's columns index; what EXPLAIN names them against.
        reduce_schema: Arc<Schema>,
        /// Nothing in the layout tells a DISTINCT fold from a zero-aggregate GROUP BY.
        is_distinct: bool,
    },
    /// A FROM-less SELECT: its one row, finished at plan time.
    Constant { row: ZSetBatch },
}

/// The relation a `ReadSpec` names, and what ships.
#[derive(Clone)]
pub(super) struct SpecRead {
    /// As the query names it.
    pub(super) name: String,
    pub(super) desc: Arc<RelDescriptor>,
    pub(super) spec: ReadSpec,
}

impl ReadPlan {
    /// The schema of the batch the read produces before client finishing: the rows reply,
    /// the fold's partial reply, or the constant row.
    #[cfg(test)]
    pub(crate) fn reply_schema(&self) -> &Schema {
        match &self.case {
            ReadCase::Fold { finish, .. } => finish.partial_schema(),
            ReadCase::Rows { .. } | ReadCase::Constant { .. } => &self.schema,
        }
    }

    /// The result's schema, after any client finishing.
    #[cfg(test)]
    pub(crate) fn result_schema(&self) -> &Schema {
        &self.schema
    }

    /// Whether the read locks the rows it returns.
    pub(crate) fn locks(&self) -> bool {
        matches!(self.case, ReadCase::Rows { locks: true, .. })
    }

    /// The `ReadSpec` this read ships; `None` for a constant row.
    #[cfg(test)]
    pub(crate) fn spec(&self) -> Option<&ReadSpec> {
        self.spec_read().map(|read| &read.spec)
    }

    /// This read as the subscription a delta read carries: a rows read with
    /// nothing ordered, cut or folded, since a delta of any of those is not
    /// that read of a delta.
    pub(crate) fn into_subscription(self) -> Result<gnitz_core::Subscription, GnitzSqlError> {
        // The sink ships a cut for a LIMIT only; the slice counts an OFFSET too.
        let ReadPlan { case, schema, cut } = self;
        match case {
            ReadCase::Rows { locks: true, .. } => Err(crate::error::unsupported_clause("a subscription", "FOR UPDATE")),
            ReadCase::Rows { read, copied, .. } if cut.is_identity() => {
                // An index survives where every column it lists does, under the
                // reply's numbering.
                let at = |c: &u32| copied.iter().find(|(src, _)| src == c).map(|&(_, to)| to);
                let indexes = read.desc.indexes.iter().filter_map(|ix| {
                    let cols: Option<Vec<u32>> = ix.cols.as_slice().iter().map(at).collect();
                    Some(gnitz_wire::RelIndex {
                        cols: gnitz_wire::PkColList::from_slice(&cols?),
                        is_unique: ix.is_unique,
                    })
                });
                Ok(gnitz_core::Subscription {
                    indexes: indexes.collect(),
                    spec: read.spec.encode(),
                    schema,
                    upstream: read.desc,
                })
            }
            // A FROM-less SELECT reads no relation, so it has no feed to subscribe to.
            ReadCase::Constant { .. } => Err(crate::error::unsupported_clause(
                "a subscription",
                "a SELECT without FROM",
            )),
            _ => Err(crate::error::unsupported_clause(
                "a subscription",
                "an aggregate, DISTINCT, ORDER BY, LIMIT or OFFSET",
            )),
        }
    }

    /// The relation read and what ships; `None` for a constant row.
    pub(super) fn spec_read(&self) -> Option<&SpecRead> {
        match &self.case {
            ReadCase::Rows { read, .. } | ReadCase::Fold { read, .. } => Some(read),
            ReadCase::Constant { .. } => None,
        }
    }

    /// Whether the result is `LIMIT 0`'s: answered from the schema alone, with
    /// no request issued.
    pub(crate) fn answers_from_schema(&self) -> bool {
        self.cut.keeps_nothing()
    }
}

/// Validate an ad-hoc SELECT's shape, bind it to the one relation it reads, and
/// decide its access and sink. An EXPLAIN plans the query it wraps through this
/// same function.
pub(crate) fn plan_read(query: &Query, cat: &dyn Catalog) -> Result<ReadPlan, GnitzSqlError> {
    // ORDER BY / LIMIT / OFFSET are the client finish's; any other query clause is refused.
    reject_unhonored_query_clauses(query, QueryEnvelope::DirectSelect, "direct SELECT")?;
    let locks = locks_rows(query, cat.schema_name())?;
    let (limit, offset) = extract_limit_offset(query)?;
    let slice = WeightSlots {
        skip: offset.unwrap_or(0) as u64,
        keep: limit.map_or(u64::MAX, |l| l as u64),
    };
    let (desc, name, conjuncts, shape) = match bind_adhoc_read(cat, query)? {
        AdhocRead::Relation { desc, name, conjuncts, shape } => (desc, name, conjuncts, shape),
        AdhocRead::Constant(RowsReply { src, schema, program, .. }) => {
            // A FROM-less SELECT's one row, finished at plan time: the items over the
            // global ground row. One row sorts to itself, so its order is dropped.
            let mut ground_row = ZSetBatch::with_capacity(&src, 1);
            ground_row.builder().begin_row(gnitz_wire::global_group_key(), 1);
            let row = ClientMap::new(program, src, Arc::clone(&schema))?.apply(ground_row)?;
            return Ok(ReadPlan {
                cut: ResultCut::new(&schema, &[], slice)?,
                schema,
                case: ReadCase::Constant { row },
            });
        }
    };
    if locks && desc.class != gnitz_wire::RelClass::Table {
        let kind = desc.class.noun();
        return Err(GnitzSqlError::rejected(format!(
            "cannot lock rows in {kind} \"{name}\""
        )));
    }
    if locks && matches!(shape, AdhocShape::Fold { .. }) {
        return Err(GnitzSqlError::rejected(
            "FOR UPDATE is not allowed with aggregate functions",
        ));
    }
    let (bound, predicate) = bound_and_predicate(&desc.schema, &conjuncts, &desc.indexes)?;
    // A worker walks every bound but a secondary index's in ascending PK order.
    let in_pk_order = match &bound {
        ReadBound::Range(r) => r.walks_pk(desc.schema.pk_cols()),
        ReadBound::None | ReadBound::PkSet(_) => true,
    };
    let read = |sink| SpecRead {
        name,
        desc: Arc::clone(&desc),
        spec: ReadSpec { bound, exclude: None, predicate, sink },
    };
    let (case, schema, order) = match shape {
        AdhocShape::Fold { pieces, is_distinct } => {
            let FoldPieces {
                reduce_schema,
                agg,
                maps,
                sets,
                having,
                finalize: RowsReply { src, schema, program, order, .. },
            } = *pieces;
            // Compiled here rather than at finish, so every rejection is pre-dispatch.
            let finalize = ClientMap::new(program, src, Arc::clone(&schema))?;
            let finish = FoldFinish::new(&agg, sets, &having, finalize)?;
            let mut maps = maps.into_iter();
            let sink = ReadSink {
                map: maps.next(),
                kind: SinkKind::Fold { agg, also: maps.collect() },
            };
            let case = ReadCase::Fold {
                read: read(sink),
                finish: Box::new(finish),
                reduce_schema,
                is_distinct,
            };
            (case, schema, order)
        }
        AdhocShape::Rows(RowsReply {
            schema,
            program,
            order,
            sink_order,
            pk_ordered,
            copied,
            ..
        }) => {
            // OFFSET+LIMIT logical rows; an OFFSET with no LIMIT cuts nothing.
            let worker_cut = slice
                .end()
                .and_then(NonZeroU64::new)
                // A worker walking in the order asked for meets its smallest rows
                // first, so it stops at the slice's end instead of ranking every row.
                .map(|k| RowsCut {
                    k,
                    order: match in_pk_order && pk_ordered {
                        true => Vec::new(),
                        false => sink_order,
                    },
                });
            let sink = ReadSink {
                map: program.map(|p| compute_map(p, &schema)),
                kind: SinkKind::Rows { cut: worker_cut },
            };
            (ReadCase::Rows { read: read(sink), copied, locks }, schema, order)
        }
    };
    let cut = ResultCut::new(&schema, &order, slice)?;
    Ok(ReadPlan { case, schema, cut })
}

/// Whether `query`, read in schema `schema`, locks the rows it reads (`FOR
/// UPDATE`); `false` where it reads no relation. Refused, in PostgreSQL's
/// words where it has them, where it locks in a way this planner does not: a
/// shared lock, one that does not wait, or one over anything but one table
/// named in FROM with no WITH, set operation, DISTINCT, GROUP BY or HAVING.
fn locks_rows(query: &Query, schema: &str) -> Result<bool, GnitzSqlError> {
    use crate::ast_util::{group_by_is_present, select_is_distinct, single_part_ident, single_plain_relation};
    use sqlparser::ast::{LockType, NonBlock, SetExpr};
    if query.locks.is_empty() {
        return Ok(false);
    }
    for lock in &query.locks {
        if lock.lock_type == LockType::Share {
            return Err(GnitzSqlError::rejected(
                "FOR SHARE is not supported: a row is locked by writing it back at COMMIT, so two \
                 transactions sharing one would conflict; use FOR UPDATE",
            ));
        }
        if let Some(nonblock) = lock.nonblock {
            let word = match nonblock {
                NonBlock::Nowait => "NOWAIT",
                NonBlock::SkipLocked => "SKIP LOCKED",
            };
            return Err(GnitzSqlError::rejected(format!(
                "FOR UPDATE {word} is not supported: no statement waits for a lock, a conflicting \
                 commit refuses the COMMIT instead"
            )));
        }
        if let Some(of) = &lock.of
            && single_part_ident(of).is_none()
        {
            return Err(GnitzSqlError::rejected(
                "FOR UPDATE must specify unqualified relation names",
            ));
        }
    }
    let not_allowed = |what: &str| GnitzSqlError::rejected(format!("FOR UPDATE is not allowed with {what}"));
    let select = match query.body.as_ref() {
        SetExpr::Select(select) => select,
        SetExpr::SetOperation { .. } => return Err(not_allowed("UNION/INTERSECT/EXCEPT")),
        // Any other body is the binder's to refuse, as in any direct SELECT.
        _ => return Ok(true),
    };
    if select_is_distinct(select) {
        return Err(not_allowed("DISTINCT clause"));
    }
    if group_by_is_present(&select.group_by) {
        return Err(not_allowed("GROUP BY clause"));
    }
    if select.having.is_some() {
        return Err(not_allowed("HAVING clause"));
    }
    if !select.from.is_empty() && query.with.is_some() {
        return Err(GnitzSqlError::rejected(
            "FOR UPDATE: a WITH query cannot be locked; name the table in FROM",
        ));
    }
    // The relation the SELECT locks; a FROM-less one locks none, so an OF
    // names nothing in it.
    let alias = match single_plain_relation(&select.from) {
        Some(table) => Some(crate::names::extract_table_ref(table, schema, "FOR UPDATE")?.alias),
        None if select.from.is_empty() => None,
        // A join is the binder's to refuse, as in any direct SELECT.
        None if select.from.len() > 1 || !select.from[0].joins.is_empty() => return Ok(true),
        None => {
            return Err(GnitzSqlError::rejected(
                "FOR UPDATE: only a table named in FROM can be locked",
            ));
        }
    };
    // An OF names the alias as a qualifier does, its case ignored.
    let names_alias = |of| {
        single_part_ident(of)
            .zip(alias.as_deref())
            .is_some_and(|(o, a)| o.eq_ignore_ascii_case(a))
    };
    if let Some(of) = (query.locks.iter())
        .filter_map(|l| l.of.as_ref())
        .find(|of| !names_alias(of))
    {
        return Err(GnitzSqlError::rejected(format!(
            "relation \"{of}\" in FOR UPDATE clause not found in FROM clause"
        )));
    }
    Ok(alias.is_some())
}

// ---------------------------------------------------------------------------
// The dispatch tail
// ---------------------------------------------------------------------------

/// Run one planned `SELECT`, reading local-first: a relation the client's copy
/// holds is answered off it, and every other one over the wire. Inside a
/// transaction the read sees the transaction's own writes: its rows of a table
/// it wrote come back as one more partial, which the fold's finish and the
/// result cut take with the workers'.
pub(crate) async fn execute_select(client: &mut GnitzClient, plan: ReadPlan) -> Result<SqlResult, GnitzSqlError> {
    let ReadPlan { case, schema, cut } = plan;
    if cut.keeps_nothing() {
        return Ok(SqlResult::Rows(ScanReply {
            batch: ZSetBatch::new(&schema),
            lsn: None,
        }));
    }
    let (batch, lsn) = match case {
        ReadCase::Constant { row } => (row, None),
        // Outside a transaction a lock would be released at once, as in
        // PostgreSQL's autocommit, so the read is a plain one. As in
        // PostgreSQL, the rows an OFFSET skips are locked too.
        ReadCase::Rows { read, locks: true, .. } if client.txn_active() => {
            let lock = |rows: &ZSetBatch| cut.cuts().then(|| cut.through_offset().apply(rows.clone()));
            let reply = client.txn_read_for_update(&read.desc, read.spec, &schema, lock).await?;
            (reply.batch, reply.lsn)
        }
        ReadCase::Rows { read, .. } => {
            let reply = client.txn_scan_spec(&read.desc, read.spec, &schema).await?;
            (reply.batch, reply.lsn)
        }
        ReadCase::Fold { read, mut finish, .. } => {
            // A wire error (the per-worker group cap included) is hard: the fold is
            // mid-flight on the workers and cannot fall back.
            let partial = client
                .txn_scan_spec(&read.desc, read.spec, finish.partial_schema())
                .await?;
            (finish.finish(partial.batch)?, partial.lsn)
        }
    };
    Ok(SqlResult::Rows(ScanReply { batch: cut.apply(batch), lsn }))
}
