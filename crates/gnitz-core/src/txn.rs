//! Transactions as a client runs them. One transaction per client:
//! [`GnitzClient::txn_begin`] opens the buffer every write path then routes
//! into, [`GnitzClient::txn_commit`] ships it as one atomic frame, and
//! [`GnitzClient::txn_rollback`] discards it. Each refuses a call out of turn:
//! a BEGIN inside a transaction, a COMMIT or ROLLBACK outside one.
//! [`GnitzClient::txn_abort`] marks the open transaction failed, as a failed
//! statement does in PostgreSQL: it then refuses every write, savepoint and
//! BEGIN until a COMMIT or ROLLBACK ends it, discarding it, or a ROLLBACK TO a
//! savepoint recovers it.
//!
//! Savepoints ([`GnitzClient::txn_savepoint`]) mark points of the buffer a
//! [`GnitzClient::txn_rollback_to`] returns it to. This module checks no
//! constraint of the buffer before COMMIT, savepoint or not.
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
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use gnitz_expr::{LogicalProgram, OnEvalError, RowFilter, leading_pk};
use gnitz_wire::multi_frame::{BLIND, ReadBasis};
use gnitz_wire::{KeyRange, MAX_RANGE_SPANS, PkColList, SCAN_MULTI_MAX_RELATIONS, Target};
use gnitz_wire::{PkBuf, PkKeys, ReadBound, ReadSink, ReadSpec, RelClass, WireConflictMode, WireFault, WireStatus};
use gnitz_zset::algebra::SinkPlan;
use gnitz_zset::repr::{MemBatch, Pick, gather_rows};

use crate::client::GnitzClient;
use crate::connection::{RelDescriptor, Request, ScanReply};
use crate::error::{ClientError, conflict};
use crate::rel_name::RelName;
use crate::write_frames::PushFamily;
use crate::{RowMark, Schema, ZSetBatch};
use writes::{Mark, TableWrites};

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
        self.txn.as_ref().map_or(Ok(()), TxnBuffer::refuse_aborted)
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
        self.txn_mut()?.open_savepoint(name)
    }

    /// The newest open savepoint named `name`. Errors when no transaction is
    /// open or none of its savepoints is `name`.
    pub fn txn_savepoint_named(&self, name: &str) -> Result<SavepointId, ClientError> {
        self.txn.as_ref().ok_or_else(no_transaction)?.savepoint_named(name)
    }

    /// Return the open transaction to savepoint `at` (ROLLBACK TO SAVEPOINT):
    /// every write buffered since it is discarded, a table first written since
    /// it is gone, and every savepoint opened since it is released. It stays
    /// open, and the transaction is no longer aborted. Errors when no
    /// transaction is open or `at` is not open.
    pub fn txn_rollback_to(&mut self, at: SavepointId) -> Result<(), ClientError> {
        self.txn_mut()?.rollback_to_savepoint(at)
    }

    /// Release savepoint `at` and every one opened after it (RELEASE
    /// SAVEPOINT), keeping the writes buffered since. Errors when no
    /// transaction is open or `at` is not open, and refuses an aborted one.
    pub fn txn_release(&mut self, at: SavepointId) -> Result<(), ClientError> {
        self.txn_mut()?.release_savepoint(at)
    }

    /// The open transaction's buffer; errors when none is open.
    fn txn_mut(&mut self) -> Result<&mut TxnBuffer, ClientError> {
        self.txn.as_mut().ok_or_else(no_transaction)
    }

    /// Open a transaction; errors if one is already open, and refuses an
    /// aborted one. Each family it buffers carries the basis of the read it was
    /// built from, which COMMIT checks.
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
        let written: Vec<u64> = buf.tables.iter().map(TableWrites::tid).collect();
        let families = buf.into_families();
        if families.is_empty() {
            return Ok(0);
        }
        self.ack(Request::PushTxn(&families)).await.map_err(|e| match e {
            ClientError::Refused(WireFault { status: WireStatus::StaleCatalog, text }) => {
                self.kept.retain(|_, rel| !written.contains(&rel.tid));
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

    /// Read every table of `reads` as the open transaction sees it, in as few
    /// requests as a multi-read carries, and write what `build` returns for each table's rows, on the
    /// condition that no key a table's write carries was written after its
    /// read — no row of the table at all, for a read marked `whole_table`.
    /// Each table is named once, and `build` returns a batch in its table's
    /// layout. Returns the written row count.
    ///
    /// The statement writes all of it or nothing: every read and build is done
    /// before anything is buffered. Inside a transaction COMMIT checks the
    /// condition. In autocommit the statement is a transaction of its own,
    /// committed here; a conflict is refused `TxnConflict` with nothing written,
    /// and is the caller's to run again. A read is refused where
    /// [`Self::txn_scan_spec`] refuses one.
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
            self.txn_refuse_unseen(target)?;
            let spec = ReadSpec { bound, exclude: None, predicate, sink };
            // A layout change is refused here, before the first push: `push`
            // checks against the same family, and a build keeps the layout.
            let (ask, own) = split_read(self.txn.as_mut(), target.tid, &target.schema, spec, &reply)?;
            planned.push(Planned { target, ask, own, whole_table });
        }
        let scans: Vec<(Target, &ReadSpec, &Arc<Schema>)> = (planned.iter())
            .filter_map(|p| Some((Target::from(p.target), p.ask.as_ref()?, p.own.schema())))
            .collect();
        // Each table's write is checked against its own read alone, so the
        // reads need not share one multi-read.
        let mut replies = Vec::with_capacity(scans.len());
        for scans in scans.chunks(SCAN_MULTI_MAX_RELATIONS) {
            replies.extend(self.scan_many(scans).await?);
        }
        let mut replies = replies.into_iter();
        let mut built = Vec::with_capacity(planned.len());
        for Planned { target, ask, own, whole_table } in planned {
            // A read of the transaction's own rows alone depends on no commit,
            // and is no blind write's: [`writes::ReadIndex::blind_deletes`].
            let (held, lsn) = match ask {
                None => (own, BLIND),
                Some(_) => {
                    let ScanReply { mut batch, lsn } = replies.next().expect("a reply per read asked");
                    batch.extend_from_owned(own);
                    (batch, lsn.expect("a server read carries its watermark"))
                }
            };
            let batch = build(target, held)?;
            debug_assert!(
                (batch.schema().layout()).same_region_types(target.schema.layout()),
                "a build keeps its table's layout"
            );
            built.push((target, batch, Some(ReadBasis { lsn, whole_table })));
        }
        // Autocommit: the statement is a transaction of its own.
        let mut auto = None;
        let txn = match self.txn.as_mut() {
            Some(txn) => txn,
            None => auto.insert(TxnBuffer::default()),
        };
        let mut count = 0;
        for (target, batch, basis) in built {
            count += batch.len();
            txn.push(target, batch, WireConflictMode::Update, basis)?;
        }
        if let Some(own) = auto
            && !own.tables.is_empty()
        {
            self.ack(Request::PushTxn(&own.into_families())).await?;
        }
        Ok(count)
    }

    /// A read of table `target` that locks rows (SELECT … FOR UPDATE), inside
    /// the open transaction: `spec`'s rows, replied in `reply`, a layout
    /// keeping the table's key region. `lock` picks, from those rows, the ones
    /// whose keys it locks; `None` locks every row. Each row of those keys is
    /// read again whole, by key, and written back unchanged, a read-modify-write
    /// of that row whose basis is the first read: a commit to one of its keys
    /// after that read refuses the transaction's COMMIT — refused at once
    /// `TxnConflict` where it deleted the row before the second read — and the
    /// COMMIT refuses another transaction whose read of one of them it follows.
    /// A row the transaction wrote itself is not written again. Refused outside
    /// a transaction, while it is aborted, and where [`Self::txn_scan_spec`]
    /// refuses the read.
    pub async fn txn_read_for_update(
        &mut self,
        target: &RelDescriptor,
        spec: ReadSpec,
        reply: &Arc<Schema>,
        lock: impl FnOnce(&ZSetBatch) -> Option<ZSetBatch>,
    ) -> Result<ScanReply, ClientError> {
        self.txn_mut()?.refuse_aborted()?;
        let schema = &target.schema;
        debug_assert!(
            reply.layout().same_key_types(schema.layout()),
            "a locking read keeps its table's key"
        );
        // A table's read is the server's, so it carries an LSN where it asked
        // the server at all.
        let ScanReply { batch, lsn } = self.txn_scan_spec(target, spec, reply).await?;
        let Some(lsn) = lsn else {
            // Every row is the transaction's own: there is nothing to lock.
            return Ok(ScanReply { batch, lsn: None });
        };
        let mut keys = lock(&batch).as_ref().unwrap_or(&batch).pk_keys();
        if let Some(t) = self.txn.as_mut().expect("checked above").table_mut(target.tid) {
            let (_, index) = t.indexed();
            keys.retain(|k| !index.last_op.contains_key(k));
        }
        if !keys.is_empty() {
            let asked = keys.len();
            let whole = ReadSpec::all_rows(ReadBound::PkSet(keys));
            let rows = self.scan_served(target, &whole, schema).await?.batch;
            if rows.len() != asked {
                return Err(conflict(format!(
                    "a row of relation {} this read locks was deleted since it was read",
                    target.tid
                )));
            }
            // In key order, the order a worker's unique-key rule cancels a row
            // written back unchanged in.
            let locked = ZSetBatch::of(schema, rows.into_batch().into_consolidated());
            let basis = Some(ReadBasis { lsn, whole_table: false });
            let txn = self.txn.as_mut().expect("checked above");
            txn.push(target, locked, WireConflictMode::Update, basis)?;
        }
        Ok(ScanReply { batch, lsn: Some(lsn) })
    }

    /// [`Self::scan_spec`] as the open transaction sees it: the server's rows
    /// less every key the transaction wrote, and its own live rows of them
    /// through `spec` appended, one partial more beside the workers'
    /// ([`split_read`]). Outside a transaction it is `scan_spec`. A bound the
    /// transaction wrote every key of asks the server nothing, and the reply
    /// then carries no LSN. Refused where the server cannot answer with the
    /// transaction's writes in ([`Self::txn_refuse_unseen`]).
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
    /// transaction sees it ([`split_read`]): the server's rows, and the
    /// transaction's own partial appended.
    async fn txn_read(
        &mut self,
        target: &RelDescriptor,
        spec: ReadSpec,
        reply: &Arc<Schema>,
    ) -> Result<ScanReply, ClientError> {
        let (ask, own) = split_read(self.txn.as_mut(), target.tid, &target.schema, spec, reply)?;
        let Some(spec) = ask else {
            return Ok(ScanReply { batch: own, lsn: None });
        };
        let mut read = self.scan_spec(target, spec, reply).await?;
        read.batch.extend_from_owned(own);
        Ok(read)
    }

    /// Refuses a read of `target` the server cannot answer with the open
    /// transaction's writes in: a read of a view reading a table the
    /// transaction wrote, since the server maintains a view from committed
    /// writes alone, and a read of a table — or of a view over one — a cascade
    /// reaches from a table the transaction deletes rows of by a blind push
    /// ([`Self::push`]), which only COMMIT applies. Decided over `target`'s
    /// descriptor alone.
    fn txn_refuse_unseen(&mut self, target: &RelDescriptor) -> Result<(), ClientError> {
        let Some(txn) = self.txn.as_mut() else {
            return Ok(());
        };
        let written = (target.reach.reads.iter().copied()).find(|&t| txn.table_mut(t).is_some());
        let deleting = (target.reach.cascaded_from.iter().copied())
            .find(|&t| (txn.table_mut(t)).is_some_and(|t| t.indexed().1.blind_deletes > 0));
        // An alias is named by the view it reads, whose refusal it shares: by
        // the name this client resolved it under, or mirrors it as.
        let shown = self.mirror_upstream(target.tid).unwrap_or(target.tid);
        let name = |tid: u64| {
            let tid = if tid == target.tid { shown } else { tid };
            (self.kept.iter().find(|(_, d)| d.tid == tid).map(|(name, _)| name))
                .or_else(|| self.mirrored_name(tid))
                .map_or_else(|| format!("relation {tid}"), |name| name.key().to_owned())
        };
        let why = match target.class {
            RelClass::Table => {
                let Some(origin) = deleting else {
                    return Ok(());
                };
                let table = name(target.tid);
                format!(
                    "cannot read table '{table}' inside this transaction: a delete pushed to '{}' in this \
                     transaction cascades to '{table}', which COMMIT applies",
                    name(origin)
                )
            }
            class if class.is_view() => {
                let why = match (written, deleting) {
                    (Some(w), _) => format!("this transaction has written '{}'", name(w)),
                    (None, Some(origin)) => format!(
                        "a delete pushed to '{}' in this transaction cascades to a table it reads, which COMMIT \
                         applies",
                        name(origin)
                    ),
                    (None, None) => return Ok(()),
                };
                format!(
                    "cannot read view '{}' inside this transaction, which the server maintains from committed \
                     writes only: {why}",
                    name(target.tid)
                )
            }
            // A stream or a system family, which no transaction writes.
            _ => return Ok(()),
        };
        Err(ClientError::RefusedInTransaction(why))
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
            keys: !cascading || referenced_by_key(target),
            whole_table: false,
        };
        if !cascading {
            let retract =
                |held: ZSetBatch| Ok::<_, ClientError>(ZSetBatch::key_rows(&target.schema, held.view().pk(), -1));
            return self.read_modify_write(read, retract).await;
        }
        // A statement that fails part-way leaves no write behind, and one run
        // again after a stale descriptor reads every row afresh.
        let start = self.txn_savepoint(None)?;
        let ran = self.txn_cascade(read).await;
        if ran.is_err() {
            self.txn_rollback_to(start)?;
        }
        self.txn_release(start)?;
        ran
    }

    /// Retract every row of each of `targets`, each named once, in one
    /// [`Self::read_modify_write_all`] of their keys. As PostgreSQL's TRUNCATE
    /// locks its tables, a row another client commits to one of them after the
    /// read refuses the write, whatever its key.
    pub async fn truncate<'a>(
        &mut self,
        targets: impl IntoIterator<Item = &'a RelDescriptor>,
    ) -> Result<usize, ClientError> {
        let reads = targets.into_iter().map(|target| RmwRead {
            target,
            bound: ReadBound::None,
            predicate: Vec::new(),
            keys: true,
            whole_table: true,
        });
        let retract = |t: &RelDescriptor, held: ZSetBatch| Ok(ZSetBatch::key_rows(&t.schema, held.view().pk(), -1));
        self.read_modify_write_all(reads, retract).await
    }

    /// [`Self::delete_where`] inside a transaction, of a target an `ON DELETE
    /// CASCADE` key references: `read`'s rows, then a round of reads per step
    /// down the chains from the referenced values they leave behind, each
    /// reading at most one foreign key of each table, under a range of those
    /// values — which the key's index serves.
    async fn txn_cascade(&mut self, read: RmwRead<'_>) -> Result<usize, ClientError> {
        let mut pending = Cascades::new();
        let count = (self.read_modify_write_all([read], |t, held| retract(t, held, &mut pending))).await?;
        loop {
            pending.retain(|_, (_, values)| !values.is_empty());
            if pending.is_empty() {
                return Ok(count);
            }
            // One read per table a round, as a read-modify-write names each
            // table once; a range holds at most `MAX_RANGE_SPANS` values.
            let mut round: Vec<(Arc<RelDescriptor>, u32, Vec<u128>)> = Vec::new();
            for (&(child, col), (name, values)) in &mut pending {
                if round.iter().any(|(d, ..)| d.tid == child) {
                    continue;
                }
                // The table its foreign key names: the descriptor this client
                // keeps under that name, or a fresh RESOLVE. A name that
                // resolves to another table is refused `StaleCatalog`, so the
                // statement is planned again.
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
                    keys: referenced_by_key(target),
                    whole_table: false,
                });
            }
            let done = (self.read_modify_write_all(reads, |t, held| retract(t, held, &mut pending))).await;
            // A child is no name a plan resolves again: forgotten, the
            // statement run again resolves it afresh.
            if let Err(e) = &done
                && e.status() == Some(WireStatus::StaleCatalog)
            {
                self.kept.retain(|_, rel| !round.iter().any(|(d, ..)| d.tid == rel.tid));
            }
            done?;
        }
    }
}

/// A cascade's reads left to run: per `(child, FK column)`, the child's name
/// and the referenced values not yet read. A statement retracts each row
/// once, and a referenced column is a key, so no value comes up twice.
type Cascades = BTreeMap<(u64, u32), (RelName, BTreeSet<u128>)>;

/// Whether every `ON DELETE CASCADE` key referencing `target` references a
/// PK column, so a read of its keys alone holds every value a cascade from its
/// rows reads by ([`retract`]).
fn referenced_by_key(target: &RelDescriptor) -> bool {
    (target.reach.cascades()).all(|edge| target.schema.layout().is_pk_col(edge.parent_col as usize))
}

/// The retraction of `held`, rows of `target` — its keys alone where
/// [`referenced_by_key`] — noting in `pending` the values they leave behind
/// for each `ON DELETE CASCADE` key referencing `target`.
fn retract(target: &RelDescriptor, held: ZSetBatch, pending: &mut Cascades) -> Result<ZSetBatch, ClientError> {
    let view = held.view();
    for edge in target.reach.cascades() {
        let (_, values) = match pending.entry((edge.child, edge.fk_col)) {
            Entry::Occupied(e) => e.into_mut(),
            Entry::Vacant(e) => e.insert((RelName::new(&edge.schema, &edge.name)?, BTreeSet::new())),
        };
        // Located in the table's layout, whose key region `held` keeps: a key
        // column reads the same off keys alone as off whole rows. A NULL
        // references nothing.
        let referenced = target.schema.layout().locate(edge.parent_col as usize);
        let held = (0..held.len()).filter(|&row| !referenced.is_null(&view, row));
        values.extend(held.map(|row| referenced.opk_image(&view, row)));
    }
    Ok(ZSetBatch::key_rows(&target.schema, view.pk(), -1))
}

/// A read of `tid` under `spec`, replied in `reply`'s layout, split between
/// the server and transaction `txn` by one walk of the keys it wrote to `tid`:
/// the spec the server is asked, `spec` less those keys — a `PkSet` bound
/// narrowed to the others, any other bound carrying them as its exclusion;
/// `None` where the bound is its keys alone — and the transaction's live rows
/// among them, the last op on each key where that op inserts, at weight 1,
/// disjoint from the server's by key. Those rows go through what `spec` does
/// to the table's rows past its bound's keys — the range walk, the predicate
/// and the sink, the kernel each worker runs — replied as the workers'
/// partials are, and refused where an evaluation error reaches a verdict or a
/// mapped value, as a worker refuses the read. Outside a transaction, and of
/// a table it never wrote, it is `spec` and no rows. Refused where `schema` is
/// not the layout `tid`'s writes hold.
fn split_read(
    txn: Option<&mut TxnBuffer>,
    tid: u64,
    schema: &Arc<Schema>,
    mut spec: ReadSpec,
    reply: &Arc<Schema>,
) -> Result<(Option<ReadSpec>, ZSetBatch), ClientError> {
    let Some(t) = txn.and_then(|txn| txn.table_mut(tid)) else {
        return Ok((Some(spec), ZSetBatch::new(reply)));
    };
    t.check_layout(schema)?;
    let (runs, index) = t.indexed();
    let mut picks: Vec<Pick> = Vec::new();
    let mut pick = |&(run, row): &(usize, usize)| {
        if runs[run].batch.view().get_weight(row) > 0 {
            picks.push((run as u32, row as u32, 1));
        }
    };
    let layout = schema.layout();
    // A key set ascends, as the index does, so the picks ascend by key.
    let asked = match &mut spec.bound {
        ReadBound::PkSet(set) => {
            set.retain(|k| index.last_op.get(k).map(&mut pick).is_none());
            !set.is_empty()
        }
        _ => {
            let stride = layout.pk_stride();
            let mut written = Vec::with_capacity(index.last_op.len() * stride);
            for (key, op) in &index.last_op {
                written.extend_from_slice(key.pk_bytes());
                pick(op);
            }
            spec.exclude = (!written.is_empty()).then(|| PkKeys::from_sorted(stride, written));
            true
        }
    };
    if picks.is_empty() {
        return Ok((asked.then_some(spec), ZSetBatch::new(reply)));
    }
    // The gather's sources are the families picked from alone, so a read
    // costs no more for every family the table holds; they all share its
    // layout.
    let mut sources: Vec<u32> = picks.iter().map(|p| p.0).collect();
    sources.sort_unstable();
    sources.dedup();
    let views: Vec<MemBatch<'_>> = (sources.iter()).map(|&r| runs[r as usize].batch.view()).collect();
    for p in &mut picks {
        p.0 = sources.binary_search(&p.0).expect("a picked family") as u32;
    }
    // A sink's groups are at most its rows, so no group cap applies.
    let mut sink = SinkPlan::from_wire(layout, &spec.sink, usize::MAX, OnEvalError::Refuse)?;
    if sink.output_schema().layout_digest() != reply.layout().layout_digest() {
        return Err(ClientError::from("reply schema does not match the output layout"));
    }
    let mut filter = RowFilter::for_read(&spec.predicate, spec.bound.range(), layout, OnEvalError::Refuse)
        .map_err(|e| ClientError::from(e.to_string()))?;
    sink.push(Cow::Owned(gather_rows(&views, layout, &picks, 0)), &mut filter)?;
    if let Some(e) = filter.failure().or(sink.failure()) {
        return Err(e.into());
    }
    Ok((asked.then_some(spec), ZSetBatch::of(reply, sink.finish())))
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
/// `PUSH_TXN` frame; dropping it sends nothing. Per table, the families are the
/// maximal runs of its writes, in call order, under one target, mode and basis:
/// the order the engine validates and applies them in. The engine folds each
/// table's families apart from the others', so the frame carries a table's
/// together, the tables in the order of their first write.
#[derive(Default)]
pub(crate) struct TxnBuffer {
    /// Every table written, in the order of its first write.
    tables: Vec<TableWrites>,
    /// Set by [`GnitzClient::txn_abort`]; refuses every later write.
    aborted: bool,
    /// The open savepoints, oldest first.
    savepoints: Vec<Savepoint>,
}

/// A savepoint, as [`GnitzClient::txn_savepoint`] opened it: no two the process
/// opens share one, so a savepoint a transaction has ended names none of a
/// later one's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SavepointId(u64);

/// The id the next savepoint opened takes.
static NEXT_SAVEPOINT: AtomicU64 = AtomicU64::new(0);

/// An open savepoint.
struct Savepoint {
    id: SavepointId,
    name: Option<String>,
    /// The extent of each table the buffer held when it was opened, in
    /// [`TxnBuffer::tables`] order — a prefix of the tables, since a table is
    /// only ever appended.
    marks: Vec<Mark>,
}

/// One table's writes, in a module of its own so that nothing outside it
/// reads the read index but through [`TableWrites::indexed`], which folds in
/// every row buffered since its last read first.
mod writes {
    use super::*;

    /// A table's extent: its family count, and its last family's extent.
    #[derive(Clone, Copy)]
    pub(super) struct Mark {
        runs: usize,
        last: RowMark,
    }

    /// One table's families and the read index over them.
    pub(super) struct TableWrites {
        /// Its families, in call order, at least one. Only the last one grows,
        /// and only by appended rows, so row indices are stable.
        runs: Vec<PushFamily>,
        index: ReadIndex,
    }

    /// The read index over a table's families, as of the rows folded into it.
    #[derive(Default)]
    pub(super) struct ReadIndex {
        /// Rows already folded: those of every family before `runs[at]`, and
        /// the first `rows` of `runs[at]`.
        at: usize,
        rows: usize,
        /// PK → `(family, row)` of the LAST op buffered on that PK, in key
        /// order. Weight-0 rows are not indexed — they are inert, exactly as
        /// the engine's fold treats them.
        pub(super) last_op: BTreeMap<PkBuf, (usize, usize)>,
        /// The keys of `last_op` whose op is a retraction no read was built
        /// from: a row COMMIT deletes, and so cascades from, where no
        /// statement has.
        pub(super) blind_deletes: usize,
    }

    impl TableWrites {
        /// A table's writes, its first family `first`.
        pub(super) fn new(first: PushFamily) -> TableWrites {
            TableWrites {
                runs: vec![first],
                index: ReadIndex::default(),
            }
        }

        pub(super) fn tid(&self) -> u64 {
            self.runs[0].target.tid
        }

        #[cfg(test)]
        pub(super) fn runs(&self) -> &[PushFamily] {
            &self.runs
        }

        pub(super) fn into_runs(self) -> Vec<PushFamily> {
            self.runs
        }

        /// Append `f` to the last family where that is under the same target,
        /// mode and basis, or open it as the next. Refused where `f` is not in
        /// the table's layout ([`Self::check_layout`]).
        pub(super) fn push(&mut self, f: PushFamily) -> Result<(), ClientError> {
            self.check_layout(f.batch.schema())?;
            let last = self.runs.last_mut().expect("a written table holds a family");
            match (last.target, last.mode, last.basis) == (f.target, f.mode, f.basis) {
                // Copies the batch first while its pusher still shares it, so
                // a shared batch is never written; row indices are kept
                // either way.
                true => Arc::make_mut(&mut last.batch).extend_from(&f.batch),
                false => self.runs.push(f),
            }
            Ok(())
        }

        /// Its families and the read index over every row they hold. Each row
        /// is folded at most once, so the whole index costs O(rows buffered)
        /// across the transaction however often it is read — and nothing at
        /// all for a transaction that never reads.
        pub(super) fn indexed(&mut self) -> (&[PushFamily], &ReadIndex) {
            let TableWrites { runs, index } = self;
            let ReadIndex { at, rows, last_op, blind_deletes } = index;
            let blind = |&(r, row): &(usize, usize)| {
                let run: &PushFamily = &runs[r];
                run.basis.is_none() && run.batch.view().get_weight(row) < 0
            };
            let from = *at;
            for (r, run) in runs.iter().enumerate().skip(from) {
                let batch = run.batch.view();
                let start = if r == from { *rows } else { 0 };
                for row in start..batch.len() {
                    if batch.get_weight(row) != 0 {
                        let was = last_op.insert(PkBuf::from_bytes(batch.get_pk_bytes(row)), (r, row));
                        *blind_deletes -= usize::from(was.as_ref().is_some_and(blind));
                        *blind_deletes += usize::from(blind(&(r, row)));
                    }
                }
                (*at, *rows) = (r, batch.len());
            }
            (runs, index)
        }

        /// The keys the read index holds, folding nothing in.
        #[cfg(test)]
        pub(super) fn indexed_keys(&self) -> usize {
            self.index.last_op.len()
        }

        /// Its extent now.
        pub(super) fn mark(&self) -> Mark {
            let last = self.runs.last().expect("a written table holds a family");
            Mark {
                runs: self.runs.len(),
                last: last.batch.mark(),
            }
        }

        /// Return it to extent `m`, which it has grown from since. A read
        /// index that folded a row past `m` is rebuilt from scratch by its
        /// next read.
        pub(super) fn truncate(&mut self, m: Mark) {
            self.runs.truncate(m.runs);
            let last = self.runs.last_mut().expect("a written table holds a family");
            if last.batch.mark() != m.last {
                let grown = Arc::get_mut(&mut last.batch).expect("appended to since the mark, so held here alone");
                grown.truncate_to(m.last);
            }
            if (self.index.at, self.index.rows) > (m.runs - 1, last.batch.len()) {
                self.index = ReadIndex::default();
            }
        }

        /// `schema` has the layout of the table's first family, which every
        /// later one shares. Refused `TxnConflict` otherwise, as COMMIT
        /// refuses a relation altered since the transaction wrote it.
        pub(super) fn check_layout(&self, schema: &Schema) -> Result<(), ClientError> {
            match (self.runs[0].batch.schema().layout()).same_region_types(schema.layout()) {
                true => Ok(()),
                false => Err(conflict(format!(
                    "relation {} changed layout during this transaction",
                    self.tid()
                ))),
            }
        }
    }
}

impl TxnBuffer {
    /// The buffer's one write entry point: append `batch` to `tid`'s last
    /// family where that is under the same target, mode and basis, or open a
    /// new one. Empty batches contribute nothing and open no family.
    /// `basis`: the read `batch` was built from, `None` for none; a family
    /// holds the writes of one read, which COMMIT checks them against.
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
        if batch.is_empty() {
            return Ok(());
        }
        let f = PushFamily { target, batch, mode, basis };
        match self.table_mut(target.tid) {
            Some(t) => t.push(f),
            None => {
                self.tables.push(TableWrites::new(f));
                Ok(())
            }
        }
    }

    /// The families COMMIT ships.
    fn into_families(self) -> Vec<PushFamily> {
        self.tables.into_iter().flat_map(TableWrites::into_runs).collect()
    }

    /// `tid`'s writes, if it has any.
    fn table_mut(&mut self, tid: u64) -> Option<&mut TableWrites> {
        self.tables.iter_mut().find(|t| t.tid() == tid)
    }

    /// See [`GnitzClient::txn_savepoint`].
    fn open_savepoint(&mut self, name: Option<&str>) -> Result<SavepointId, ClientError> {
        self.refuse_aborted()?;
        let id = SavepointId(NEXT_SAVEPOINT.fetch_add(1, Ordering::Relaxed));
        let marks = self.tables.iter().map(TableWrites::mark).collect();
        self.savepoints
            .push(Savepoint { id, name: name.map(str::to_owned), marks });
        Ok(id)
    }

    /// See [`GnitzClient::txn_rollback_to`].
    fn rollback_to_savepoint(&mut self, id: SavepointId) -> Result<(), ClientError> {
        let at = self.savepoint(id)?;
        self.savepoints.truncate(at + 1);
        let marks = &self.savepoints[at].marks;
        self.tables.truncate(marks.len());
        for (t, &m) in self.tables.iter_mut().zip(marks) {
            t.truncate(m);
        }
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

    fn refuse_aborted(&self) -> Result<(), ClientError> {
        match self.aborted {
            true => Err(ClientError::from(
                "current transaction is aborted, commands ignored until end of transaction block",
            )),
            false => Ok(()),
        }
    }
}

#[cfg(test)]
#[path = "tests/txn.rs"]
mod tests;

#[cfg(test)]
#[path = "benches/txn.rs"]
mod bench;
