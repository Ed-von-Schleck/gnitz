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
//!
//! A DELETE ([`GnitzClient::delete_where`]) inside a transaction applies the
//! `ON DELETE CASCADE` foreign keys it reaches at once, as PostgreSQL does: the
//! rows referencing a deleted row, read as the transaction sees them, are
//! retracted by the same statement, down every cascade chain. COMMIT cascades
//! again on the server, which deletes the references another client committed
//! after those reads.
//!
//! [`GnitzClient::txn_held_keys`] reads which keys are held as the transaction
//! sees them, for a caller to refuse an insert before COMMIT would.

use std::borrow::Cow;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use gnitz_expr::{LogicalProgram, OnEvalError, RowFilter, leading_pk};
use gnitz_wire::multi_frame::ReadBasis;
use gnitz_wire::{KeyRange, MAX_RANGE_SPANS, PkColList, SCAN_MULTI_MAX_RELATIONS, Target};
use gnitz_wire::{PkBuf, PkKeys, ReadBound, ReadSink, ReadSpec, RelClass, WireConflictMode, WireFault, WireStatus};
use gnitz_zset::algebra::SinkPlan;
use gnitz_zset::repr::{MemBatch, Pick, gather_rows};

use crate::client::GnitzClient;
use crate::connection::{RelDescriptor, Request, ScanReply};
use crate::error::{ClientError, conflict};
use crate::rel_name::RelName;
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

    /// True while the open transaction has a savepoint open.
    pub fn txn_savepoint_open(&self) -> bool {
        self.txn.as_ref().is_some_and(|t| !t.savepoints.is_empty())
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

    /// A read of table `target` that locks rows (SELECT … FOR UPDATE), inside
    /// the open transaction: `spec`'s rows, replied in `reply`, a layout
    /// keeping the table's key region. `lock` picks, from those rows, the ones
    /// whose keys it locks; `None` locks every row. Each row of those keys
    /// that the server answered is written back unchanged, a read-modify-write
    /// of that row, so a commit to one of its keys after this read refuses the
    /// transaction's COMMIT, and the COMMIT refuses another transaction whose
    /// read of one of them it follows. A row the transaction wrote itself is
    /// not written again.
    ///
    /// The rows are read whole once and `spec`'s sink runs on the client, so
    /// the rows written back are the ones that read returned. The workers
    /// apply `spec`'s cut only where it reads the table's own layout; through
    /// a map, every row the bound and predicate select is shipped. Refused
    /// outside a transaction, while it is aborted, and where
    /// [`Self::txn_scan_spec`] refuses the read.
    pub async fn txn_read_for_update(
        &mut self,
        target: &RelDescriptor,
        spec: ReadSpec,
        reply: &Arc<Schema>,
        lock: impl FnOnce(&ZSetBatch) -> Option<ZSetBatch>,
    ) -> Result<ScanReply, ClientError> {
        if self.txn.is_none() {
            return Err(no_transaction());
        }
        self.txn_refuse_aborted()?;
        self.txn_refuse_unseen(target)?;
        let schema = &target.schema;
        debug_assert!(
            reply.layout().same_key_types(schema.layout()),
            "a locking read keeps its table's key"
        );
        let ReadSpec { bound, predicate, sink, .. } = spec;
        let whole_rows = match sink.map {
            None => sink.clone(),
            Some(_) => ReadSink::all_rows(),
        };
        let read = ReadSpec {
            bound,
            exclude: None,
            predicate,
            sink: whole_rows,
        };
        // The rows read already satisfy the bound and predicate: only the
        // sink is left to run over them.
        let finish = ReadSpec {
            bound: ReadBound::None,
            exclude: None,
            predicate: Vec::new(),
            sink,
        };
        let (ask, own) = self.txn_split_read(target, read, schema)?;
        let Some(ask) = ask else {
            // Every row is the transaction's own: there is nothing to lock.
            return Ok(ScanReply {
                batch: own_partial(schema, &finish, own, reply)?,
                lsn: None,
            });
        };
        let ScanReply { batch: served, lsn } = self.scan_served(target, &ask, schema).await?;
        let lsn = lsn.expect("a server read carries its watermark");
        let mut held = served.clone();
        held.extend_from_owned(own);
        let rows = own_partial(schema, &finish, held, reply)?;
        let view = served.view();
        let mut locked: Vec<u32> = match lock(&rows) {
            None => (0..served.len() as u32).collect(),
            Some(keys) => {
                let keys_view = keys.view();
                let keys: HashSet<&[u8]> = (0..keys.len()).map(|r| keys_view.get_pk_bytes(r)).collect();
                (0..served.len() as u32)
                    .filter(|&r| keys.contains(view.get_pk_bytes(r as usize)))
                    .collect()
            }
        };
        // In key order, the order a worker's unique-key rule cancels a row
        // written back unchanged in.
        locked.sort_unstable_by_key(|&r| view.get_pk_bytes(r as usize));
        let locked = served.gathered(&locked);
        let basis = Some(ReadBasis { lsn, whole_table: false });
        let txn = self.txn.as_mut().expect("checked above");
        txn.push(target, locked, WireConflictMode::Update, basis)?;
        Ok(ScanReply { batch: rows, lsn: Some(lsn) })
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
        self.txn_refuse_unseen(target)?;
        self.txn_read(target, spec, reply_schema).await
    }

    /// The keys of `keys` that `target` holds as the open transaction sees it,
    /// in a batch of its PK columns alone ([`key_reply`]); outside a
    /// transaction, as committed. The read is no basis of any write: COMMIT
    /// depends on nothing it returned. A delete's `ON DELETE CASCADE` is not
    /// in it, as it is not in the keys COMMIT checks an insert against: COMMIT
    /// applies a cascade after them.
    pub async fn txn_held_keys(&mut self, target: &RelDescriptor, keys: PkKeys) -> Result<ZSetBatch, ClientError> {
        let (reply, sink) = key_reply(&target.schema);
        let spec = ReadSpec {
            bound: ReadBound::PkSet(keys),
            exclude: None,
            predicate: Vec::new(),
            sink,
        };
        Ok(self.txn_read(target, spec, &reply).await?.batch)
    }

    /// A read of `target` under `spec`, replied in `reply`, as the open
    /// transaction sees it ([`Self::txn_split_read`]): the server's rows, and
    /// the transaction's own partial appended.
    async fn txn_read(
        &mut self,
        target: &RelDescriptor,
        spec: ReadSpec,
        reply: &Arc<Schema>,
    ) -> Result<ScanReply, ClientError> {
        let (ask, own) = self.txn_split_read(target, spec, reply)?;
        let Some(spec) = ask else {
            return Ok(ScanReply { batch: own, lsn: None });
        };
        let mut read = self.scan_spec(target, spec, reply).await?;
        read.batch.extend_from_owned(own);
        Ok(read)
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
    /// table's while the transaction deletes rows by a blind push
    /// ([`Self::push`]), whose cascade it has not applied, can be. Decided
    /// over `target`'s descriptor alone.
    fn txn_refuse_unseen(&mut self, target: &RelDescriptor) -> Result<(), ClientError> {
        let Some(txn) = self.txn.as_mut() else {
            return Ok(());
        };
        let written: Vec<u64> = txn.tids.keys().copied().collect();
        let deleting: Vec<u64> = (target.reach.cascaded_from.iter().copied())
            .filter(|&t| txn.deletes_blind(t))
            .collect();
        // An alias is named by the view it reads, whose refusal it shares.
        let shown = self.mirror_upstream(target.tid).unwrap_or(target.tid);
        let name = |tid: u64| self.relation_name(if tid == target.tid { shown } else { tid });
        match unseen_writes(target, &written, &deleting, name) {
            Some(why) => Err(ClientError::RefusedInTransaction(why)),
            None => Ok(()),
        }
    }

    /// What a message calls relation `tid`: the name this client resolved it
    /// under, or mirrors it as.
    fn relation_name(&self, tid: u64) -> String {
        (self.kept.iter().find(|(_, d)| d.tid == tid).map(|(name, _)| name))
            .or_else(|| self.mirrored_name(tid))
            .map_or_else(|| format!("relation {tid}"), |name| name.key().to_owned())
    }

    /// DELETE: retract the rows of `target` under `bound` and `predicate`, and
    /// return how many. Outside a transaction it is a
    /// [`Self::read_modify_write`] of their keys, and the server applies the
    /// `ON DELETE CASCADE` foreign keys referencing them.
    ///
    /// Inside one the statement applies those cascades itself, as PostgreSQL
    /// does, so every later statement sees them: each row referencing a
    /// deleted row through such a key, read as the transaction sees it, is
    /// retracted too, and so on down the chain, each row once. The keys are
    /// `target`'s descriptor's, and each child's; every read carries its
    /// table's descriptor token, so a key created or dropped since refuses
    /// the statement `StaleCatalog`. Each read is a read-modify-write of its
    /// table, so a row it retracts that another client commits to after the
    /// read refuses the COMMIT; a reference committed after the read is the
    /// COMMIT's own cascade to delete. The statement buffers all of it or
    /// nothing. The count is `target`'s rows alone.
    pub async fn delete_where(
        &mut self,
        target: &RelDescriptor,
        bound: ReadBound,
        predicate: Vec<u8>,
    ) -> Result<usize, ClientError> {
        let cascading = self.txn.is_some() && target.reach.cascades().next().is_some();
        let read = RmwRead {
            target,
            bound,
            predicate,
            keys: !cascading,
            whole_table: false,
        };
        if !cascading {
            let retract =
                |held: ZSetBatch| Ok::<_, ClientError>(ZSetBatch::key_rows(&target.schema, held.view().pk(), -1));
            return self.read_modify_write(read, retract).await;
        }
        let mut pending = Cascades::new();
        let txn = self.txn.as_mut().expect("the transaction is open");
        // A statement that fails part-way leaves no write behind, and one run
        // again after a stale descriptor reads every row afresh.
        let start = txn.open_savepoint(None)?;
        let ran = match self
            .read_modify_write(read, |held| retract(target, held, &mut pending))
            .await
        {
            Ok(count) => self.txn_cascade(pending).await.map(|()| count),
            Err(e) => Err(e),
        };
        let txn = self.txn.as_mut().expect("the transaction is open");
        if ran.is_err() {
            txn.rollback_to_savepoint(start)?;
        }
        txn.release_savepoint(start)?;
        ran
    }

    /// [`Self::delete_where`]'s cascade inside a transaction, from the
    /// referenced values `pending` its target's rows left behind: a round of
    /// reads per step down the chains, each reading at most one foreign key
    /// of each table, under a range of those values — which the key's index
    /// serves.
    async fn txn_cascade(&mut self, mut pending: Cascades) -> Result<(), ClientError> {
        loop {
            pending.retain(|_, (_, values)| !values.is_empty());
            if pending.is_empty() {
                return Ok(());
            }
            // One read per table a round, as a read-modify-write names each
            // table once, and as many tables as one multi-read carries; a
            // range holds at most `MAX_RANGE_SPANS` values.
            let mut round: Vec<(Arc<RelDescriptor>, u32, Vec<u128>)> = Vec::new();
            for (&(child, col), (name, values)) in &mut pending {
                if round.len() == SCAN_MULTI_MAX_RELATIONS {
                    break;
                }
                if round.iter().any(|(d, ..)| d.tid == child) {
                    continue;
                }
                let desc = self.resolve_child(child, name).await?;
                let take = std::iter::from_fn(|| values.pop_first()).take(MAX_RANGE_SPANS);
                round.push((desc, col, take.collect()));
            }
            let mut reads = Vec::with_capacity(round.len());
            for (target, col, values) in &round {
                let cols = PkColList::from_slice(&[*col]);
                let range = KeyRange::with_spans(cols, &[], values.iter().map(|&v| (v, v)))?;
                reads.push(RmwRead {
                    target,
                    bound: ReadBound::Range(range),
                    predicate: Vec::new(),
                    keys: target.reach.cascades().next().is_none(),
                    whole_table: false,
                });
            }
            let done = self
                .read_modify_write_all(reads, |t, held| retract(t, held, &mut pending))
                .await;
            if let Err(e) = done {
                if e.status() == Some(WireStatus::StaleCatalog) {
                    self.kept.retain(|_, rel| !round.iter().any(|(d, ..)| d.tid == rel.tid));
                }
                return Err(e);
            }
        }
    }

    /// The descriptor of table `child`, named `name` by a descriptor's foreign
    /// key ([`gnitz_wire::FkChild`]): the one this client keeps under that
    /// name, or a fresh RESOLVE. A name that resolves to another table is
    /// refused `StaleCatalog`, so the statement is planned again.
    pub async fn resolve_child(&mut self, child: u64, name: &RelName) -> Result<Arc<RelDescriptor>, ClientError> {
        let desc = match self.kept_desc(name) {
            Some(desc) => desc,
            None => self.resolve_relation(name).await?,
        };
        if desc.tid != child {
            self.kept.remove(name);
            return Err(ClientError::Refused(WireFault {
                status: WireStatus::StaleCatalog,
                text: format!("table '{name}' changed during this transaction"),
            }));
        }
        Ok(desc)
    }
}

/// A cascade's reads left to run: per `(child, FK column)`, the child's name
/// and the referenced values not yet read. A statement retracts each row
/// once, and a referenced column is a key, so no value comes up twice.
type Cascades = BTreeMap<(u64, u32), (RelName, BTreeSet<u128>)>;

/// The retraction of `held`, rows of `target`, noting in `pending` the values
/// they leave behind for each `ON DELETE CASCADE` key referencing `target`.
fn retract(target: &RelDescriptor, held: ZSetBatch, pending: &mut Cascades) -> Result<ZSetBatch, ClientError> {
    let view = held.view();
    for edge in target.reach.cascades() {
        let referenced = held.schema().layout().locate(edge.parent_col as usize);
        let (_, values) = match pending.entry((edge.child, edge.fk_col)) {
            Entry::Occupied(e) => e.into_mut(),
            Entry::Vacant(e) => e.insert((RelName::new(&edge.schema, &edge.name)?, BTreeSet::new())),
        };
        // A NULL references nothing.
        values.extend(
            (0..held.len())
                .filter(|&row| !referenced.is_null(&view, row))
                .map(|row| referenced.opk_image(&view, row)),
        );
    }
    Ok(ZSetBatch::key_rows(&target.schema, view.pk(), -1))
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

/// Why a read of `target` cannot see the writes of a transaction that has
/// written the tables `written` and deletes rows of the tables `deleting` by a
/// blind push, whose cascade only COMMIT applies; `None` where nothing stands
/// in its way. Those are a read of a view reading a table the transaction
/// writes, since the server maintains a view from committed writes alone, and
/// a read of a table — or of a view over one — such a cascade reaches. `name`
/// names a relation by id.
fn unseen_writes(
    target: &RelDescriptor,
    written: &[u64],
    deleting: &[u64],
    name: impl Fn(u64) -> String,
) -> Option<String> {
    let cascading = || {
        deleting
            .iter()
            .copied()
            .find(|d| target.reach.cascaded_from.contains(d))
    };
    match target.class {
        RelClass::Table => {
            let origin = cascading()?;
            let table = name(target.tid);
            Some(format!(
                "cannot read table '{table}' inside this transaction: a delete pushed to '{}' in this \
                 transaction cascades to '{table}', which COMMIT applies",
                name(origin)
            ))
        }
        class if class.is_view() => {
            let why = match written.iter().find(|w| target.reach.reads.contains(w)) {
                Some(&w) => format!("this transaction has written '{}'", name(w)),
                None => format!(
                    "a delete pushed to '{}' in this transaction cascades to a table it reads, which COMMIT applies",
                    name(cascading()?)
                ),
            };
            Some(format!(
                "cannot read view '{}' inside this transaction, which the server maintains from committed \
                 writes only: {why}",
                name(target.tid)
            ))
        }
        // A stream or a system family, which no transaction writes.
        _ => None,
    }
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
    /// The families a blind push ([`Self::push_blind`]) has retracted rows
    /// in.
    blind_deletes: BTreeSet<usize>,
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
}

impl TidWrites {
    /// The read index, once every row buffered since the last catch-up is
    /// folded into it. Each row is folded at most once, so the whole index
    /// costs O(rows buffered) across the transaction however often it is read —
    /// and nothing at all for a transaction that never reads.
    fn index(&mut self, families: &[PushFamily]) -> &BTreeMap<PkBuf, (usize, usize)> {
        let TidWrites { fams, at, rows, last_op } = self;
        let from = *at;
        for (p, &fam) in fams.iter().enumerate().skip(from) {
            let batch = families[fam].batch.view();
            let start = if p == from { *rows } else { 0 };
            for row in start..batch.len() {
                if batch.get_weight(row) != 0 {
                    last_op.insert(PkBuf::from_bytes(batch.get_pk_bytes(row)), (p, row));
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

    /// [`Self::push`] of a batch no read was built from, as
    /// [`GnitzClient::push`] buffers one: a retraction in it is noted, as
    /// one whose cascade only COMMIT applies.
    pub(crate) fn push_blind(
        &mut self,
        target: impl Into<Target>,
        batch: impl Into<Arc<ZSetBatch>>,
        mode: WireConflictMode,
    ) -> Result<(), ClientError> {
        let (target, batch) = (target.into(), batch.into());
        let (tid, view) = (target.tid, batch.view());
        let retracts = (0..view.len()).any(|row| view.get_weight(row) < 0);
        self.push(target, batch, mode, None)?;
        if retracts {
            let fam = self.tids[&tid].fams.last();
            self.blind_deletes
                .insert(*fam.expect("a retraction opens or extends a family"));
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
        self.blind_deletes.split_off(&families);
        self.tids.retain(|_, t| {
            // A tid's families are in creation order, so those kept are a prefix.
            t.fams.truncate(t.fams.partition_point(|&f| f < families));
            if t.at >= t.fams.len() {
                (t.at, t.rows) = (0, 0);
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
    /// retraction a blind push buffered: a row COMMIT deletes, and so cascades
    /// from, where no statement has.
    fn deletes_blind(&mut self, tid: u64) -> bool {
        let (families, blind) = (&self.families, &self.blind_deletes);
        let Some(t) = self.tids.get_mut(&tid) else {
            return false;
        };
        if !t.fams.iter().any(|f| blind.contains(f)) {
            return false;
        }
        t.index(families);
        let fams = &t.fams;
        (t.last_op.values())
            .any(|&(p, row)| blind.contains(&fams[p]) && families[fams[p]].batch.view().get_weight(row) < 0)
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
