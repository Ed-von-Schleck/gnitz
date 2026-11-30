//! Transactions as a client runs them. One transaction per client:
//! [`GnitzClient::txn_begin`] opens the buffer every write path then routes
//! into, [`GnitzClient::txn_commit`] ships it as one atomic frame, and
//! [`GnitzClient::txn_rollback`] discards it. Each refuses a call out of turn:
//! a BEGIN inside a transaction, a COMMIT or ROLLBACK outside one.
//! [`GnitzClient::txn_abort`] marks the open transaction failed, as a failed
//! statement does in PostgreSQL: it then refuses every write and a BEGIN until
//! a COMMIT or ROLLBACK ends it, and is discarded however it ends.
//!
//! Savepoints ([`GnitzClient::txn_savepoint`]) mark points of the buffer a
//! [`GnitzClient::txn_rollback_to`] returns it to, which also ends an abort.
//! The buffer's constraints are checked by COMMIT alone, savepoint or not.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use gnitz_expr::{LogicalProgram, OnEvalError, RowFilter, leading_pk};
use gnitz_wire::Target;
use gnitz_wire::multi_frame::ReadBasis;
use gnitz_wire::{
    CatalogColumn, FkAction, PkBuf, PkKeys, ReadBound, ReadSink, ReadSpec, RelClass, WireConflictMode, WireFault,
    WireStatus,
};
use gnitz_zset::algebra::SinkPlan;
use gnitz_zset::repr::{MemBatch, Pick, gather_rows};

use crate::catalog::{Catalog, CatalogRelation};
use crate::client::GnitzClient;
use crate::connection::{RelDescriptor, Request, ScanReply};
use crate::error::{ClientError, conflict};
use crate::write_frames::PushFamily;
use crate::{Schema, ZSetBatch};

/// The keys-only read of `schema`: a reply of its PK columns alone, and a rows sink
/// whose zero-instruction map fills no payload slot.
pub(crate) fn key_reply(schema: &Schema) -> (Arc<Schema>, ReadSink) {
    let reply = Schema::from_parts(
        schema.hidden_key_columns().collect(),
        leading_pk(schema.pk_cols().len()),
    )
    .expect("a schema's own PK columns are an admissible schema");
    let map = LogicalProgram::copy_cols(&[]).to_map(Vec::new());
    (Arc::new(reply), ReadSink { map: Some(map), ..ReadSink::all_rows() })
}

impl GnitzClient {
    /// True while a transaction is open, aborted or not.
    pub fn txn_active(&self) -> bool {
        self.txn.is_some()
    }

    /// True while the open transaction is aborted.
    pub fn txn_aborted(&self) -> bool {
        self.txn.as_ref().is_some_and(|t| t.aborted)
    }

    /// Refuses while the open transaction is aborted, as every statement but its
    /// COMMIT or ROLLBACK is.
    pub fn txn_refuse_aborted(&self) -> Result<(), ClientError> {
        match &self.txn {
            Some(txn) => txn.refuse_aborted(),
            None => Ok(()),
        }
    }

    /// Abort the open transaction, if one is open: it stays open until a COMMIT
    /// or ROLLBACK ends it, and neither lands its writes.
    pub fn txn_abort(&mut self) {
        if let Some(txn) = &mut self.txn {
            txn.aborted = true;
        }
    }

    /// Open a savepoint in the open transaction (SAVEPOINT): a point of its
    /// buffer [`Self::txn_rollback_to`] returns it to. Savepoints stack; `name`
    /// is what [`Self::txn_savepoint_named`] finds it by, and may repeat, the
    /// newest shadowing the older. Errors when no transaction is open, and
    /// refuses an aborted one.
    pub fn txn_savepoint(&mut self, name: Option<&str>) -> Result<SavepointId, ClientError> {
        self.txn.as_mut().ok_or_else(no_transaction)?.open_savepoint(name)
    }

    /// The newest open savepoint named `name`. Errors when no transaction is
    /// open or none of its savepoints is `name`.
    pub fn txn_savepoint_named(&self, name: &str) -> Result<SavepointId, ClientError> {
        self.txn.as_ref().ok_or_else(no_transaction)?.savepoint_named(name)
    }

    /// Return the open transaction to savepoint `at` (ROLLBACK TO SAVEPOINT):
    /// every write buffered since it is discarded and every savepoint opened
    /// since it is released. It stays open, and the transaction is no longer
    /// aborted. Errors when no transaction is open or `at` is not open.
    pub fn txn_rollback_to(&mut self, at: SavepointId) -> Result<(), ClientError> {
        self.txn.as_mut().ok_or_else(no_transaction)?.rollback_to_savepoint(at)
    }

    /// Release savepoint `at` and every one opened after it (RELEASE
    /// SAVEPOINT), keeping the writes buffered since. Errors when no
    /// transaction is open or `at` is not open, and refuses an aborted one.
    pub fn txn_release(&mut self, at: SavepointId) -> Result<(), ClientError> {
        self.txn.as_mut().ok_or_else(no_transaction)?.release_savepoint(at)
    }

    /// Open a transaction; errors if one is already open. Each family it buffers
    /// carries the basis of the read it was built from, which COMMIT checks.
    pub fn txn_begin(&mut self) -> Result<(), ClientError> {
        self.txn_refuse_aborted()?;
        if self.txn.is_some() {
            return Err(ClientError::from("transaction already open"));
        }
        self.txn = Some(TxnBuffer::default());
        Ok(())
    }

    /// Discard the open transaction (ROLLBACK): drop the buffer, sending
    /// nothing. Errors if no transaction is open.
    pub fn txn_rollback(&mut self) -> Result<(), ClientError> {
        self.txn.take().map(|_| ()).ok_or_else(no_transaction)
    }

    /// Commit the open transaction atomically and return its durable zone LSN, `0`
    /// when it wrote nothing. Errors if no transaction is open, and refuses an
    /// aborted one, sending nothing; the transaction is closed even when the
    /// commit fails. The buffer ships as one `PUSH_TXN` frame, whose families
    /// land together under one zone LSN or not at all; an empty buffer sends
    /// nothing.
    ///
    /// A `StaleCatalog` refusal is reported as `TxnConflict`: a relation the
    /// transaction wrote has been altered since this client resolved it — which
    /// may have been before BEGIN, a write buffered under a kept descriptor
    /// sending no request of its own. The recovery is a conflict's: nothing was
    /// written, and the transaction run again resolves the relations it wrote
    /// afresh.
    pub async fn txn_commit(&mut self) -> Result<u64, ClientError> {
        let buf = self.txn.take().ok_or_else(no_transaction)?;
        if buf.aborted {
            return Err(ClientError::from(
                "the transaction was aborted by a failed statement; it is rolled back",
            ));
        }
        if buf.families.is_empty() {
            return Ok(0);
        }
        let buf = buf.unsealed();
        self.ack(Request::PushTxn(&buf.families)).await.map_err(|e| match e {
            ClientError::Refused(WireFault { status: WireStatus::StaleCatalog, text }) => {
                self.kept.retain(|_, rel| !buf.tids.contains_key(&rel.tid));
                conflict(text)
            }
            e => e,
        })
    }

    /// [`Self::read_modify_write_all`] of one table.
    pub async fn read_modify_write<E: From<ClientError>>(
        &mut self,
        read: RmwRead<'_>,
        build: impl FnOnce(ZSetBatch) -> Result<ZSetBatch, E>,
    ) -> Result<usize, E> {
        let mut build = Some(build);
        self.read_modify_write_all([read], |_, held| build.take().expect("one read, one build")(held))
            .await
    }

    /// Read every table of `reads` as the open transaction sees it, in one
    /// request, and write what `build` returns for each table's rows, on the
    /// condition that no key a table's write carries was written after its
    /// read — no row of the table at all, for a read marked `whole_table`.
    /// Each table is named once, and `build` returns a batch in its table's
    /// layout. Returns the written row count.
    ///
    /// The statement writes all of it or nothing: every read and build is done
    /// before anything is buffered. Inside a transaction COMMIT checks the
    /// condition. In autocommit the statement is a transaction of its own,
    /// committed here; a conflict is refused `TxnConflict` with nothing written,
    /// and is the caller's to run again.
    pub async fn read_modify_write_all<'a, E: From<ClientError>>(
        &mut self,
        reads: impl IntoIterator<Item = RmwRead<'a>>,
        mut build: impl FnMut(&RelDescriptor, ZSetBatch) -> Result<ZSetBatch, E>,
    ) -> Result<usize, E> {
        struct Planned<'a> {
            target: &'a RelDescriptor,
            /// What the server is asked; `None` where every key the read
            /// bounds is the transaction's own, so the write depends on no
            /// committed state.
            ask: Option<ReadSpec>,
            own: ZSetBatch,
            whole_table: bool,
        }
        self.txn_refuse_aborted()?;
        let mut planned: Vec<Planned<'a>> = Vec::new();
        for RmwRead {
            target,
            bound,
            predicate,
            keys,
            whole_table,
        } in reads
        {
            if planned.iter().any(|p| p.target.tid == target.tid) {
                let e = format!("a read-modify-write names relation {} twice", target.tid);
                return Err(ClientError::from(e).into());
            }
            let (reply, sink) = match keys {
                true => key_reply(&target.schema),
                false => (Arc::clone(&target.schema), ReadSink::all_rows()),
            };
            let spec = ReadSpec { bound, exclude: None, predicate, sink };
            // A layout change is refused here, before the first push: `push`
            // checks against the same family, and a build keeps the layout.
            let (ask, own) = self.txn_split_read(target, spec, &reply)?;
            planned.push(Planned { target, ask, own, whole_table });
        }
        let scans: Vec<(Target, &ReadSpec, &Arc<Schema>)> = (planned.iter())
            .filter_map(|p| Some((Target::from(p.target), p.ask.as_ref()?, p.own.schema())))
            .collect();
        let mut replies = self.scan_many(&scans).await?.into_iter();
        let mut built = Vec::with_capacity(planned.len());
        for Planned { target, ask, own, whole_table } in planned {
            let (held, basis) = match ask {
                None => (own, None),
                Some(_) => {
                    let ScanReply { mut batch, lsn } = replies.next().expect("a reply per read asked");
                    batch.extend_from_owned(own);
                    let lsn = lsn.expect("a server read carries its watermark");
                    (batch, Some(ReadBasis { lsn, whole_table }))
                }
            };
            let batch = build(target, held)?;
            debug_assert!(
                (batch.schema().layout()).same_region_types(target.schema.layout()),
                "a build keeps its table's layout"
            );
            built.push((target, batch, basis));
        }
        let mut own = TxnBuffer::default();
        let txn = self.txn.as_mut().unwrap_or(&mut own);
        let mut count = 0;
        for (target, batch, basis) in built {
            count += batch.len();
            txn.push(target, batch, WireConflictMode::Update, basis)?;
        }
        // Autocommit: the statement is a transaction of its own.
        if self.txn.is_none() && !own.families.is_empty() {
            self.ack(Request::PushTxn(&own.families)).await?;
        }
        Ok(count)
    }

    /// [`Self::scan_spec`] as the open transaction sees it: the server's rows
    /// less every key the transaction wrote, and its own live rows of them
    /// through `spec` appended, one partial more beside the workers'
    /// ([`TxnBuffer::split_read`]). Outside a transaction it is `scan_spec`.
    /// A bound the transaction wrote every key of asks the server nothing, and
    /// the reply then carries no LSN. Refused where the server cannot answer
    /// with the transaction's writes in ([`Self::txn_refuse_unseen`]).
    pub async fn txn_scan_spec(
        &mut self,
        target: &RelDescriptor,
        spec: ReadSpec,
        reply_schema: &Arc<Schema>,
    ) -> Result<ScanReply, ClientError> {
        self.txn_refuse_unseen(target).await?;
        let (ask, own) = self.txn_split_read(target, spec, reply_schema)?;
        let Some(spec) = ask else {
            return Ok(ScanReply { batch: own, lsn: None });
        };
        let mut reply = self.scan_spec(target, spec, reply_schema).await?;
        reply.batch.extend_from_owned(own);
        Ok(reply)
    }

    /// A read of `target` under `spec`, replied in `reply`'s layout, split
    /// between the server and the open transaction
    /// ([`TxnBuffer::split_read`]): the spec the server is asked, `None` where
    /// the transaction holds every row the read bounds, and the transaction's
    /// own partial, empty outside a transaction.
    fn txn_split_read(
        &mut self,
        target: &RelDescriptor,
        spec: ReadSpec,
        reply: &Arc<Schema>,
    ) -> Result<(Option<ReadSpec>, ZSetBatch), ClientError> {
        match self.txn.as_mut() {
            Some(txn) => txn.split_read(target.tid, &target.schema, spec, reply),
            None => Ok((Some(spec), ZSetBatch::new(reply))),
        }
    }

    /// Refuses a read of `target` the server cannot answer with the open
    /// transaction's writes in ([`unseen_writes`]): only a view's, or a
    /// table's while the transaction deletes rows, can be. The catalog that is
    /// decided over is read once per transaction, and again for a relation it
    /// does not hold: a relation's sources and foreign keys never change, and
    /// every relation a read reaches is older than the relation read.
    async fn txn_refuse_unseen(&mut self, target: &RelDescriptor) -> Result<(), ClientError> {
        let Some(txn) = self.txn.as_mut() else {
            return Ok(());
        };
        let written: Vec<u64> = txn.tids.keys().copied().collect();
        let deleting: Vec<u64> = written.iter().copied().filter(|&t| txn.deletes_from(t)).collect();
        let checked = match target.class {
            RelClass::Table => !deleting.is_empty(),
            RelClass::View | RelClass::BoundedView | RelClass::FedView => !written.is_empty(),
            // No transaction writes a stream or a system family.
            RelClass::Stream | RelClass::Catalog => false,
        };
        if !checked {
            return Ok(());
        }
        let id = self.mirror_upstream(target.tid).unwrap_or(target.tid);
        let held = (self.txn.as_ref().and_then(|t| t.catalog.as_ref())).is_some_and(|c| c.relation(id).is_some());
        if !held {
            let cat = self.catalog().await?;
            self.txn.as_mut().expect("the transaction is open").catalog = Some(cat);
        }
        let cat = (self.txn.as_ref().and_then(|t| t.catalog.as_ref())).expect("read above");
        match unseen_writes(cat, id, &written, &deleting) {
            Some(why) => Err(ClientError::from(why)),
            None => Ok(()),
        }
    }
}

/// `live`, a transaction's live rows of a table in `schema`'s layout, through
/// what `spec` does to the table's rows past its bound's keys: the range walk,
/// the predicate and the sink, the kernel each worker runs. Replied in
/// `reply_schema`, as the workers' partials are; refused where an evaluation
/// error reaches a verdict or a mapped value, as a worker refuses the read.
fn own_partial(
    schema: &Arc<Schema>,
    spec: &ReadSpec,
    live: ZSetBatch,
    reply_schema: &Arc<Schema>,
) -> Result<ZSetBatch, ClientError> {
    let layout = schema.layout();
    // A sink's groups are at most its rows, so no group cap applies.
    let mut sink = SinkPlan::from_wire(layout, &spec.sink, usize::MAX, OnEvalError::Refuse)?;
    if sink.output_schema().layout_digest() != reply_schema.layout().layout_digest() {
        return Err(ClientError::from("reply schema does not match the output layout"));
    }
    if live.is_empty() {
        return Ok(ZSetBatch::new(reply_schema));
    }
    let mut filter = RowFilter::for_read(&spec.predicate, spec.bound.range(), layout, OnEvalError::Refuse)
        .map_err(|e| ClientError::from(e.to_string()))?;
    sink.push(Cow::Owned(live.into_batch()), &mut filter)?;
    if let Some(e) = filter.failure().or(sink.failure()) {
        return Err(e.into());
    }
    Ok(ZSetBatch::of(reply_schema, sink.finish()))
}

/// Why a read of relation `id` cannot see the writes of a transaction that has
/// written the tables `written` and deletes rows of the tables `deleting`;
/// `None` where nothing stands in its way. Those are a read of a view reaching
/// a table the transaction writes — by its own rows, or by an `ON DELETE
/// CASCADE` from a row it deletes — since the server maintains a view from
/// committed writes alone, and a read of a table such a cascade reaches, since
/// the server applies a cascade only at COMMIT. A relation `cat` does not hold
/// is the server's to refuse.
fn unseen_writes(cat: &Catalog, id: u64, written: &[u64], deleting: &[u64]) -> Option<String> {
    let rel = cat.relation(id)?;
    // Each table a cascade reaches, and the table whose delete it starts from.
    let mut cascaded: HashMap<u64, u64> = HashMap::new();
    let mut parents: Vec<(u64, u64)> = deleting.iter().map(|&t| (t, t)).collect();
    while let Some((parent, origin)) = parents.pop() {
        let cascading = |c: &CatalogColumn| {
            c.fk.is_some_and(|fk| fk.table_id == parent && fk.on_delete == FkAction::Cascade)
        };
        for child in cat.referencing(parent).filter(|r| r.columns.iter().any(cascading)) {
            if let std::collections::hash_map::Entry::Vacant(e) = cascaded.entry(child.id) {
                e.insert(origin);
                parents.push((child.id, origin));
            }
        }
    }
    let name = |id: u64| {
        cat.relation(id)
            .map_or_else(|| id.to_string(), CatalogRelation::qualified)
    };
    let cascade = |table: u64, origin: u64| {
        format!(
            "a delete from '{}' in this transaction cascades to '{}', which COMMIT applies",
            name(origin),
            name(table)
        )
    };
    if !rel.class().is_view() {
        let &origin = cascaded.get(&id)?;
        return Some(format!(
            "cannot read table '{}' inside this transaction: {}",
            rel.qualified(),
            cascade(id, origin)
        ));
    }
    // The view's sources, transitively, nearest first.
    let mut seen: Vec<u64> = Vec::new();
    let mut next: Vec<u64> = rel.reads.clone();
    while !next.is_empty() {
        for &src in &next {
            let why = match cascaded.get(&src) {
                _ if written.contains(&src) => format!("this transaction has written '{}'", name(src)),
                Some(&origin) => cascade(src, origin),
                None => continue,
            };
            return Some(format!(
                "cannot read view '{}' inside this transaction, which the server maintains from \
                 committed writes only: {why}",
                rel.qualified()
            ));
        }
        seen.extend(&next);
        next = (next.iter().filter_map(|&s| cat.relation(s)))
            .flat_map(|r| r.reads.iter().copied())
            .filter(|s| !seen.contains(s))
            .collect();
        next.sort_unstable();
        next.dedup();
    }
    None
}

/// One table a [`GnitzClient::read_modify_write_all`] reads and writes: its rows
/// under `bound` and `predicate`, only their keys when `keys`.
pub struct RmwRead<'a> {
    pub target: &'a RelDescriptor,
    pub bound: ReadBound,
    pub predicate: Vec<u8>,
    pub keys: bool,
    /// The write depends on every row of the table, not only on the rows it
    /// writes: a commit to any row of the table after the read refuses it.
    pub whole_table: bool,
}

fn no_transaction() -> ClientError {
    ClientError::from("no transaction open")
}

/// A transaction's buffered writes, which [`GnitzClient::txn_commit`] ships as one
/// `PUSH_TXN` frame; dropping it sends nothing. Per tid, the families are the
/// maximal same-mode runs of the writes in call order, the order the engine
/// validates and applies them in.
#[derive(Default)]
pub(crate) struct TxnBuffer {
    /// Creation order; per tid, maximal same-mode runs of the caller's op
    /// sequence. Only a tid's last family can still grow (a matching-mode
    /// append extends it), which is what makes indexing a tid's families in
    /// creation order the same as indexing in append order.
    families: Vec<PushFamily>,
    /// Every tid with a family.
    tids: HashMap<u64, TidWrites>,
    /// Set by [`GnitzClient::txn_abort`]; refuses every later write.
    aborted: bool,
    /// The open savepoints, oldest first.
    savepoints: Vec<Savepoint>,
    /// The id the next savepoint opened takes.
    next_savepoint: u64,
    /// The catalog [`GnitzClient::txn_refuse_unseen`] last read.
    catalog: Option<Catalog>,
}

/// A savepoint of a transaction, as [`GnitzClient::txn_savepoint`] opened it:
/// no two of one transaction share one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SavepointId(u64);

/// An open savepoint: the families the buffer held when it was opened. No
/// write extends one of those while it is open, so a rollback to it is a
/// truncation.
struct Savepoint {
    id: SavepointId,
    name: Option<String>,
    families: usize,
}

/// One tid's families and the read index over them.
#[derive(Default)]
struct TidWrites {
    /// Its families' indices in `families`, in creation order.
    fams: Vec<usize>,
    /// Rows already folded into `last_op`: those of every family before
    /// `fams[at]`, and the first `rows` of `fams[at]`. Only the last family
    /// grows, so this is a watermark.
    at: usize,
    rows: usize,
    /// PK → `(position in fams, row index)` of the LAST op buffered on that PK,
    /// in key order. Row indices are stable: `push` only ever extends a family
    /// batch or pushes a new one. Weight-0 rows are not indexed — they are
    /// inert, exactly as the engine's fold treats them.
    last_op: BTreeMap<PkBuf, (usize, usize)>,
    /// The keys of `last_op` whose op retracts.
    deletes: usize,
}

impl TidWrites {
    /// The read index, once every row buffered since the last catch-up is
    /// folded into it. Each row is folded at most once, so the whole index
    /// costs O(rows buffered) across the transaction however often it is read —
    /// and nothing at all for a transaction that never reads.
    fn index(&mut self, families: &[PushFamily]) -> &BTreeMap<PkBuf, (usize, usize)> {
        let TidWrites { fams, at, rows, last_op, deletes } = self;
        let weight = |(p, row): (usize, usize)| families[fams[p]].batch.view().get_weight(row);
        let from = *at;
        for (p, &fam) in fams.iter().enumerate().skip(from) {
            let batch = families[fam].batch.view();
            let start = if p == from { *rows } else { 0 };
            for row in start..batch.len() {
                let w = batch.get_weight(row);
                if w != 0 {
                    let old = last_op.insert(PkBuf::from_bytes(batch.get_pk_bytes(row)), (p, row));
                    *deletes -= old.is_some_and(|op| weight(op) < 0) as usize;
                    *deletes += (w < 0) as usize;
                }
            }
            (*at, *rows) = (p, batch.len());
        }
        last_op
    }
}

impl TxnBuffer {
    /// The buffer's one write entry point: append `batch` to `tid`'s current run,
    /// or open a new family when the mode differs (or `tid` has no family yet).
    /// Empty batches contribute nothing and open no family.
    /// `basis`: the read `batch` was built from, `None` for none; a family
    /// holds the [merge](ReadBasis::merge) of its batches'. A family the newest
    /// savepoint holds is not extended: the write opens a new one.
    ///
    /// `Error` mode rejects the whole transaction if any of these rows' PKs
    /// already exist, checked cumulatively in frame order against committed state
    /// and earlier families. A delete is a batch of `-1` rows in `Update` mode, so
    /// "delete k; insert k" emits an Update family `[D(k)]` then an Error family
    /// `[I(k)]`, in that order.
    ///
    /// Refused when `batch` is not in the layout `tid` already holds. A batch shared
    /// with its caller is buffered without a copy, and copied only when the family it
    /// opened is extended while the caller still holds it.
    pub(crate) fn push(
        &mut self,
        target: impl Into<Target>,
        batch: impl Into<Arc<ZSetBatch>>,
        mode: WireConflictMode,
        basis: Option<ReadBasis>,
    ) -> Result<(), ClientError> {
        self.refuse_aborted()?;
        let (target, batch) = (target.into(), batch.into());
        let tid = target.tid;
        if batch.is_empty() {
            return Ok(());
        }
        self.check_layout(tid, batch.schema())?;
        let sealed = self.savepoints.last().map_or(0, |s| s.families);
        let last = self.tids.get(&tid).and_then(|t| t.fams.last().copied());
        match last.filter(|&i| i >= sealed && self.families[i].mode == mode) {
            Some(i) => {
                let f = &mut self.families[i];
                // Copies the batch first while its pusher still shares it, so a
                // shared batch is never written; row indices are kept either way.
                Arc::make_mut(&mut f.batch).extend_from(&batch);
                f.basis = ReadBasis::merge(f.basis, basis);
                if f.target.token == 0 {
                    f.target = target;
                }
            }
            None => {
                self.tids.entry(tid).or_default().fams.push(self.families.len());
                self.families.push(PushFamily { target, batch, mode, basis });
            }
        }
        Ok(())
    }

    /// The buffer as COMMIT ships it: its families as they would be had no
    /// savepoint kept a write from extending one.
    fn unsealed(self) -> TxnBuffer {
        if self.families.len() == self.tids.len() {
            return self;
        }
        let mut out = TxnBuffer::default();
        for f in self.families {
            out.push(f.target, f.batch, f.mode, f.basis)
                .expect("a buffered family is admissible");
        }
        out
    }

    /// `schema` has the layout of `tid`'s first family, which every later one
    /// shares. Refused `TxnConflict` otherwise, as COMMIT refuses a relation
    /// altered since the transaction wrote it.
    fn check_layout(&self, tid: u64, schema: &Schema) -> Result<(), ClientError> {
        let Some(t) = self.tids.get(&tid) else {
            return Ok(());
        };
        match self.families[t.fams[0]]
            .batch
            .schema()
            .layout()
            .same_region_types(schema.layout())
        {
            true => Ok(()),
            false => Err(conflict(format!(
                "relation {tid} changed layout during this transaction"
            ))),
        }
    }

    /// See [`GnitzClient::txn_savepoint`].
    fn open_savepoint(&mut self, name: Option<&str>) -> Result<SavepointId, ClientError> {
        self.refuse_aborted()?;
        let id = SavepointId(self.next_savepoint);
        self.next_savepoint += 1;
        let (name, families) = (name.map(str::to_owned), self.families.len());
        self.savepoints.push(Savepoint { id, name, families });
        Ok(id)
    }

    /// See [`GnitzClient::txn_rollback_to`].
    fn rollback_to_savepoint(&mut self, id: SavepointId) -> Result<(), ClientError> {
        let at = self.savepoint(id)?;
        self.savepoints.truncate(at + 1);
        self.rollback(self.savepoints[at].families);
        self.aborted = false;
        Ok(())
    }

    /// See [`GnitzClient::txn_release`].
    fn release_savepoint(&mut self, id: SavepointId) -> Result<(), ClientError> {
        self.refuse_aborted()?;
        let at = self.savepoint(id)?;
        self.savepoints.truncate(at);
        Ok(())
    }

    /// See [`GnitzClient::txn_savepoint_named`].
    fn savepoint_named(&self, name: &str) -> Result<SavepointId, ClientError> {
        (self.savepoints.iter().rev().find(|s| s.name.as_deref() == Some(name)))
            .map(|s| s.id)
            .ok_or_else(|| ClientError::from(format!("savepoint \"{name}\" does not exist")))
    }

    /// Where savepoint `id` is among the open ones.
    fn savepoint(&self, id: SavepointId) -> Result<usize, ClientError> {
        (self.savepoints.iter().position(|s| s.id == id)).ok_or_else(|| ClientError::from("savepoint does not exist"))
    }

    /// Return the buffer to its first `families` families, none of which has
    /// grown since: those opened after are dropped, and a table first written
    /// after is gone. A tid's read index that folded a dropped family is
    /// rebuilt from scratch by its next read.
    fn rollback(&mut self, families: usize) {
        self.families.truncate(families);
        self.tids.retain(|_, t| {
            // A tid's families are in creation order, so those kept are a prefix.
            t.fams.truncate(t.fams.partition_point(|&f| f < families));
            if t.at >= t.fams.len() {
                (t.at, t.rows, t.deletes) = (0, 0, 0);
                t.last_op.clear();
            }
            !t.fams.is_empty()
        });
    }

    fn refuse_aborted(&self) -> Result<(), ClientError> {
        match self.aborted {
            true => Err(ClientError::from(
                "current transaction is aborted, commands ignored until end of transaction block",
            )),
            false => Ok(()),
        }
    }

    /// The keys of `tid` this transaction has written, whatever its last op on
    /// each: what a server read must leave out, ascending. `None` when it
    /// wrote none.
    fn written_keys(&mut self, tid: u64, stride: usize) -> Option<PkKeys> {
        let index = self.tids.get_mut(&tid)?.index(&self.families);
        if index.is_empty() {
            return None;
        }
        let bytes: Vec<u8> = index.keys().flat_map(PkBuf::pk_bytes).copied().collect();
        Some(PkKeys::from_sorted(stride, bytes))
    }

    /// Whether the last op of this transaction on some key of `tid` is a
    /// retraction: a row COMMIT deletes, and so cascades from.
    fn deletes_from(&mut self, tid: u64) -> bool {
        let Some(t) = self.tids.get_mut(&tid) else {
            return false;
        };
        t.index(&self.families);
        t.deletes > 0
    }

    /// This transaction's live rows of `tid` in `schema`'s layout: the last op
    /// on each key it wrote where that op inserts, each at weight 1, ascending
    /// by key — under a `PkSet` bound, those of the bound's keys alone. Neither
    /// a range bound nor a predicate is applied.
    fn live_rows(&mut self, tid: u64, schema: &Arc<Schema>, bound: &ReadBound) -> ZSetBatch {
        let families = &self.families;
        let Some(t) = self.tids.get_mut(&tid) else {
            return ZSetBatch::new(schema);
        };
        // This tid's families alone: a gather's sources all share its layout.
        let views: Vec<MemBatch<'_>> = t.fams.iter().map(|&f| families[f].batch.view()).collect();
        let index = t.index(families);
        // A key set ascends, as the index does.
        let ops: Box<dyn Iterator<Item = &(usize, usize)>> = match bound {
            ReadBound::PkSet(set) => Box::new(set.iter().filter_map(|k| index.get(k))),
            _ => Box::new(index.values()),
        };
        let picks: Vec<Pick> = ops
            .filter(|&&(fam, row)| views[fam].get_weight(row) > 0)
            .map(|&(fam, row)| (fam as u32, row as u32, 1))
            .collect();
        ZSetBatch::of(schema, gather_rows(&views, schema.layout(), &picks, 0))
    }

    /// A read of `tid` under `spec`, replied in `reply`'s layout, split between
    /// the server and this transaction: the spec the server is asked, `spec`
    /// less every key the transaction wrote — a `PkSet` bound narrowed to the
    /// others, any other bound carrying them as its exclusion; `None` where
    /// the bound is its keys alone — and the transaction's live rows through
    /// `spec` ([`own_partial`]), disjoint from the server's by key. Refused
    /// where `schema` is not the layout `tid`'s writes hold.
    fn split_read(
        &mut self,
        tid: u64,
        schema: &Arc<Schema>,
        mut spec: ReadSpec,
        reply: &Arc<Schema>,
    ) -> Result<(Option<ReadSpec>, ZSetBatch), ClientError> {
        if !self.tids.contains_key(&tid) {
            return Ok((Some(spec), ZSetBatch::new(reply)));
        }
        self.check_layout(tid, schema)?;
        let live = self.live_rows(tid, schema, &spec.bound);
        let own = own_partial(schema, &spec, live, reply)?;
        let asked = match &mut spec.bound {
            ReadBound::PkSet(set) => {
                let index = self.tids.get_mut(&tid).expect("checked above").index(&self.families);
                set.retain(|k| !index.contains_key(k));
                !set.is_empty()
            }
            _ => {
                spec.exclude = self.written_keys(tid, schema.layout().pk_stride());
                true
            }
        };
        Ok((asked.then_some(spec), own))
    }
}

#[cfg(test)]
#[path = "tests/txn.rs"]
mod tests;

#[cfg(test)]
#[path = "benches/txn.rs"]
mod bench;
