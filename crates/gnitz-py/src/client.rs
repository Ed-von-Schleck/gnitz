//! Every verb, written once on the `_Client` base, and transactions.
//!
//! A verb is `op`, what it does with the client, and `convert`, what turns the
//! client's answer into its Python value under the GIL. How it waits is the
//! class's: `blocking` runs it on the calling thread, `aio` on an asyncio event
//! loop. Every key and row it hands the wire is encoded by `write`, and every
//! row it gets back decoded by `read`; nothing here dispatches on a column type.

use std::sync::{Arc, Mutex, MutexGuard, TryLockError};
use std::time::Duration;

use pyo3::IntoPyObjectExt;
use pyo3::exceptions::{PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyBytes, PyList};

use gnitz_core::{BoxFut, ClientError, GnitzClient, MirrorReads, RelName, SavepointId, Sent, TableDef, ZSetBatch};
use gnitz_mirror::{Mirror, MirrorConfig};
use gnitz_sql::GnitzSqlError;
use gnitz_wire::multi_frame::{DeltaCursor, SubId};
use gnitz_wire::{KeyRange, PkColList, PkListRole, ReadBound, ReadSpec, WireConflictMode};

use crate::aio::{LoopCore, LoopHandle};
use crate::blocking;
use crate::client_err;
use crate::read::scan_result;
use crate::reply::{PyPollResult, PySynced, sql_results};
use crate::schema::PySchema;
use crate::write::{PyZSetBatch, py_key_image, py_pk_keys};
use gnitz_foundation::sync::lock;

/// How a client waits, which is the whole difference between its two classes.
pub(crate) enum Mode {
    /// `None` once closed. Held by the verb running on it: one that finds it
    /// held — from another thread, or from Python the running verb ran — is
    /// refused.
    Blocking(Mutex<Option<Box<GnitzClient>>>),
    Loop(LoopHandle),
}

/// The verbs both client classes inherit. A verb's value is its result on a
/// `GnitzClient`, and a future of it on an `AsyncGnitzClient`.
#[pyclass(name = "_Client", subclass, frozen, module = "gnitz._native")]
pub struct PyClient {
    mode: Mode,
    /// The schema of a relation named without one, in SQL and in every verb
    /// that takes a name.
    schema: Mutex<Arc<str>>,
}

/// A verb the client finishes itself: `body` runs with the client `c` to
/// itself, and its value is the verb's.
macro_rules! whole {
    (|$c:ident| $body:expr) => {
        move |$c| Box::pin(async move { Ok(gnitz_core::Sent::ready(Ok($body))) })
    };
}
pub(crate) use whole;

/// A verb that is one request: `pending` is submitted, and its reply awaited
/// with the client already free for the next call.
macro_rules! single {
    (|$c:ident| $pending:expr) => {
        move |$c| Box::pin(async move { Ok($pending.detach()) })
    };
}

impl PyClient {
    /// A client that waits as `mode` does.
    pub(crate) fn init(mode: Mode, schema: &str) -> PyClassInitializer<Self> {
        PyClassInitializer::from(PyClient {
            mode,
            schema: Mutex::new(Arc::from(schema)),
        })
    }

    /// The blocking client's slot, `None` once closed: an error on a client
    /// that lives on an event loop, and on one a verb is running on.
    pub(crate) fn blocking_slot(&self) -> PyResult<MutexGuard<'_, Option<Box<GnitzClient>>>> {
        let Mode::Blocking(slot) = &self.mode else {
            return Err(PyTypeError::new_err(
                "this client lives on an event loop: use `async with`, not `with`",
            ));
        };
        match slot.try_lock() {
            Ok(slot) => Ok(slot),
            Err(TryLockError::Poisoned(slot)) => Ok(slot.into_inner()),
            Err(TryLockError::WouldBlock) => Err(PyRuntimeError::new_err("this client is running another call")),
        }
    }

    /// Run `f` on the blocking client: an error on a closed one, as
    /// [`Self::blocking_slot`] gives.
    pub(crate) fn blocking<R>(&self, f: impl FnOnce(&mut GnitzClient) -> PyResult<R>) -> PyResult<R> {
        match self.blocking_slot()?.as_deref_mut() {
            Some(c) => f(c),
            None => Err(client_err(ClientError::Closed)),
        }
    }

    /// The event loop's half of a client on one: an error on a blocking client.
    pub(crate) fn on_loop(&self) -> PyResult<&LoopCore> {
        match &self.mode {
            Mode::Loop(handle) => Ok(handle.get()),
            Mode::Blocking(_) => Err(PyTypeError::new_err("this client blocks: use `with`, not `async with`")),
        }
    }

    /// Run one verb: `op` on the client, and `convert` on what it yields.
    fn run<T, R, O, C>(slf: &Bound<'_, Self>, op: O, convert: C) -> PyResult<Py<PyAny>>
    where
        T: Send + 'static,
        R: for<'py> IntoPyObject<'py>,
        O: VerbOp<T>,
        C: FnOnce(Python<'_>, T) -> PyResult<R> + Send + 'static,
    {
        match &slf.get().mode {
            Mode::Blocking(_) => {
                let reply = slf.get().blocking(|c| {
                    blocking::call(c, slf.py(), async move |c| {
                        let sent = op(c).await?;
                        Ok::<_, GnitzSqlError>(c.wait(sent).await?)
                    })
                })?;
                convert(slf.py(), reply)?.into_py_any(slf.py())
            }
            Mode::Loop(handle) => handle.get().submit(slf.py(), op, convert),
        }
    }

    /// Answer `read` out of the client's memory. A blocking client does so in
    /// place, GIL held; one on an event loop is reached in its turn, like any
    /// call.
    fn peek<T>(slf: &Bound<'_, Self>, read: impl FnOnce(&mut GnitzClient) -> T + Send + 'static) -> PyResult<Py<PyAny>>
    where
        T: for<'py> IntoPyObject<'py> + Send + 'static,
    {
        match &slf.get().mode {
            Mode::Blocking(_) => slf.get().blocking(|c| read(c).into_py_any(slf.py())),
            Mode::Loop(_) => Self::run(slf, whole!(|c| read(c)), value),
        }
    }

    /// The schema a relation named without one is in.
    fn schema_name(&self) -> Arc<str> {
        Arc::clone(&lock(&self.schema))
    }

    /// The relation a verb's `name` or `schema.name` argument names, split at
    /// its first `.`; a bare name is in the client's current schema.
    fn relation(&self, text: &str) -> PyResult<RelName> {
        match text.split_once('.') {
            Some((schema, name)) => RelName::new(schema, name),
            None => RelName::unqualified(&lock(&self.schema), text),
        }
        .map_err(|e| client_err(e.into()))
    }

    /// The rows `spec` selects of relation `tid` in `schema`'s layout, off this
    /// client's local copy if it mirrors one.
    fn read(slf: &Bound<'_, Self>, tid: u64, schema: PySchema, spec: ReadSpec) -> PyResult<Py<PyAny>> {
        Self::run(slf, single!(|c| c.scan_spec(tid, spec, &schema.rust)), scan_result)
    }
}

/// A verb's answer as itself.
fn value<T>(_: Python<'_>, v: T) -> PyResult<T> {
    Ok(v)
}

/// `None`, whatever the verb answered.
fn none<T>(py: Python<'_>, _: T) -> PyResult<Py<PyAny>> {
    Ok(py.None())
}

/// A delta read's `cursor` and `spec` arguments: `(tag, tick)` or none, and
/// the view whole where no spec is given.
fn delta_args(cursor: Option<(u64, u64)>, spec: Option<Vec<u8>>) -> PyResult<(Option<DeltaCursor>, Vec<u8>)> {
    let cursor = cursor
        .map(|(tag, tick)| {
            DeltaCursor::from_pair(tag, tick).ok_or_else(|| {
                PyValueError::new_err("a delta cursor at tick 0 continues no round; read the view whole")
            })
        })
        .transpose()?;
    Ok((
        cursor,
        spec.unwrap_or_else(|| ReadSpec::all_rows(ReadBound::None).encode()),
    ))
}

#[pymethods]
impl PyClient {
    #[getter]
    fn schema(&self) -> String {
        self.schema_name().to_string()
    }

    #[setter]
    fn set_schema(&self, schema: String) {
        *lock(&self.schema) = schema.into();
    }

    /// Request frames this connection has written — what a test asserts a
    /// mirrored read does not move. Answers on a poisoned store.
    #[getter]
    fn requests_sent(slf: &Bound<'_, Self>) -> PyResult<Py<PyAny>> {
        Self::peek(slf, |c| c.requests_sent())
    }

    // ----- DDL -----

    /// create_table(table_name, schema). Partitioned, default distribution; no
    /// inline UNIQUE surface.
    fn create_table(slf: &Bound<'_, Self>, table_name: String, schema: PySchema) -> PyResult<Py<PyAny>> {
        let table = slf.get().relation(&table_name)?;
        Self::run(
            slf,
            whole!(|c| c.create_table(&TableDef::new(table, (*schema.rust).clone())).await?),
            value,
        )
    }

    // ----- DML -----

    /// push(target_id, batch, mode="update") -> ingest_lsn: int.
    ///
    /// `"update"` silently upserts on a PK conflict (DBSP z-set retraction
    /// semantics); `"error"` rejects the batch, as SQL `INSERT` does. Inside a
    /// transaction the batch is buffered and the returned LSN is 0. The batch
    /// is pushed as it is at the call: appending to it afterwards changes
    /// nothing already sent.
    #[pyo3(signature = (target_id, batch, mode = "update"))]
    fn push(slf: &Bound<'_, Self>, target_id: u64, batch: PyRef<'_, PyZSetBatch>, mode: &str) -> PyResult<Py<PyAny>> {
        let mode: WireConflictMode = mode.parse().map_err(|e: String| PyValueError::new_err(e))?;
        let rows = Arc::clone(&batch.batch);
        drop(batch);
        Self::run(slf, single!(|c| c.push(target_id, rows, mode)), value)
    }

    /// delete(target_id, schema, pks) — `pks` is a sequence where each element
    /// is the key's value (single-column PK) or a tuple of its column values
    /// (compound PK).
    fn delete(
        slf: &Bound<'_, Self>,
        target_id: u64,
        schema: PySchema,
        pks: Vec<Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let batch = ZSetBatch::key_rows(&schema.rust, py_pk_keys(&schema.rust, &pks)?.as_bytes());
        Self::run(
            slf,
            single!(|c| c.push(target_id, batch, WireConflictMode::Update)),
            none,
        )
    }

    /// A context manager around one transaction of this client's: a clean exit
    /// commits it under one durable zone LSN, an exception discards it.
    ///
    /// ```python
    /// with client.transaction() as txn:
    ///     txn.push(orders_tid, orders_batch)
    ///     txn.delete(carts_tid, cart_schema, [pk])
    /// ```
    ///
    /// Entered while a transaction is open, it is a savepoint of that one
    /// instead: a clean exit releases it, keeping its writes, and an exception
    /// rolls the transaction back to it and releases it.
    ///
    /// On an `AsyncGnitzClient` it is entered with `async with`.
    fn transaction(slf: &Bound<'_, Self>) -> PyTxn {
        PyTxn {
            client: slf.clone().unbind(),
            blocks: Mutex::default(),
        }
    }

    // ----- Reads -----

    /// resolve_table(table_name) -> (tid: int, schema: Schema)
    fn resolve_table(slf: &Bound<'_, Self>, table_name: String) -> PyResult<Py<PyAny>> {
        let table = slf.get().relation(&table_name)?;
        Self::run(slf, whole!(|c| c.resolve_relation(&table).await?), |_, rel| {
            Ok((rel.tid, PySchema { rust: Arc::clone(&rel.schema) }))
        })
    }

    /// scan(target_id, schema) -> ScanResult
    ///
    /// Every row of the relation in `schema`'s layout, off this client's local
    /// copy if it mirrors one. `lsn` is `None` for a local answer; a copy's
    /// freshness is `cursor(view_id)`.
    fn scan(slf: &Bound<'_, Self>, target_id: u64, schema: PySchema) -> PyResult<Py<PyAny>> {
        Self::read(slf, target_id, schema, ReadSpec::all_rows(ReadBound::None))
    }

    /// scan_many(pairs) -> list[ScanResult]
    ///
    /// Consistent snapshot of N relations at one server-side SAL cut, in request
    /// order: an atomic multi-table transaction is never observed torn across it.
    /// `pairs` is a list of `(table_id, schema)`.
    fn scan_many(slf: &Bound<'_, Self>, pairs: Vec<(u64, PySchema)>) -> PyResult<Py<PyAny>> {
        let spec = ReadSpec::all_rows(ReadBound::None);
        Self::run(
            slf,
            single!(|c| {
                let scans: Vec<_> = pairs.iter().map(|(tid, s)| ((*tid).into(), &spec, &s.rust)).collect();
                c.scan_many(&scans)
            }),
            |py, replies| {
                replies
                    .into_iter()
                    .map(|reply| scan_result(py, reply))
                    .collect::<PyResult<Vec<_>>>()
            },
        )
    }

    /// seek(table_id, schema, pk) -> ScanResult.
    ///
    /// The rows keyed `pk` — a single-column key's value, or a compound key's
    /// tuple of column values in PK order — read where `scan` reads.
    fn seek(slf: &Bound<'_, Self>, table_id: u64, schema: PySchema, pk: Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let keys = py_pk_keys(&schema.rust, std::slice::from_ref(&pk))?;
        Self::read(slf, table_id, schema, ReadSpec::all_rows(ReadBound::PkSet(keys)))
    }

    /// seek_by_index(table_id, schema, col_indices, key_vals) -> ScanResult.
    ///
    /// The rows whose `col_indices` columns hold `key_vals`, read where `scan`
    /// reads. `key_vals` may stop short of the last column where every column
    /// past it is NOT NULL.
    fn seek_by_index(
        slf: &Bound<'_, Self>,
        table_id: u64,
        schema: PySchema,
        col_indices: Vec<u32>,
        key_vals: Bound<'_, PyList>,
    ) -> PyResult<Py<PyAny>> {
        let columns = schema.rust.columns();
        let cols = PkColList::checked(&col_indices, columns.len()).map_err(|rule| {
            PyValueError::new_err(format!("seek_by_index: {}", rule.for_role(PkListRole::ColumnList)))
        })?;
        if !(1..=col_indices.len()).contains(&key_vals.len()) {
            return Err(PyValueError::new_err(format!(
                "seek_by_index: key value count {} must be in 1..={}",
                key_vals.len(),
                col_indices.len()
            )));
        }
        let keys = col_indices
            .iter()
            .zip(key_vals.iter())
            .map(|(&c, v)| py_key_image(&columns[c as usize], &v))
            .collect::<PyResult<Vec<u128>>>()?;
        let range = KeyRange::point(cols, &keys);
        if !range.is_exact(|c| columns[c as usize].is_nullable) {
            return Err(PyValueError::new_err(
                "seek_by_index: the key values stop short of a nullable column, whose NULL rows no walk reaches",
            ));
        }
        Self::read(slf, table_id, schema, ReadSpec::all_rows(ReadBound::Range(range)))
    }

    /// execute_sql(sql) -> list of result dicts
    ///
    /// A `SELECT` (and the `EXPLAIN` of one) over a view this client mirrors is
    /// planned and answered against the local copy; every other statement, and
    /// every read of a relation the copy does not hold, runs on the connection.
    fn execute_sql(slf: &Bound<'_, Self>, sql: String) -> PyResult<Py<PyAny>> {
        let sn = slf.get().schema_name();
        Self::run(slf, whole!(|c| gnitz_sql::execute(c, &sn, &sql).await?), sql_results)
    }

    // ----- Delta feeds -----

    /// subscription(sql) -> (view_id, schema, spec)
    ///
    /// Plan `sql`, one `SELECT` over one view with a delta feed, as what
    /// `delta_read` and `subscribe` take to answer with only the rows and
    /// columns it keeps: the view's id, the schema the replies come in, and the
    /// spec to pass. The view's key rides along, hidden where the `SELECT` does
    /// not name it. An aggregate, `DISTINCT`, `ORDER BY` and `LIMIT` are refused.
    fn subscription(slf: &Bound<'_, Self>, sql: String) -> PyResult<Py<PyAny>> {
        let sn = slf.get().schema_name();
        Self::run(
            slf,
            whole!(|c| gnitz_sql::plan_subscription(c, &sn, &sql).await?),
            |py, s| {
                Ok((
                    s.upstream.tid,
                    PySchema { rust: s.schema },
                    PyBytes::new(py, &s.spec).unbind(),
                ))
            },
        )
    }

    /// delta_read(view_id, schema, cursor=None, spec=None) -> (rows, cursor)
    ///
    /// With no `cursor`, the view's whole current value; with one, the view's
    /// deltas since it, which carry every push acknowledged before the call.
    /// Either way, the cursor past them, which the next read continues from.
    /// Under a `subscription`'s `spec` and `schema` it is what the subscription
    /// keeps of the view; every later read of that copy takes the same two.
    /// Raises `GnitzDeltaExpiredError` for a cursor whose rounds are gone, or
    /// that is another boot's, another relation's or another `spec`'s: read
    /// the view whole again.
    #[pyo3(signature = (view_id, schema, cursor = None, spec = None))]
    fn delta_read(
        slf: &Bound<'_, Self>,
        view_id: u64,
        schema: PySchema,
        cursor: Option<(u64, u64)>,
        spec: Option<Vec<u8>>,
    ) -> PyResult<Py<PyAny>> {
        let (cursor, spec) = delta_args(cursor, spec)?;
        Self::run(
            slf,
            single!(|c| c.delta_read(view_id, cursor, &schema.rust, &spec)),
            |py, (reply, cursor)| Ok((scan_result(py, reply)?, cursor.pair())),
        )
    }

    /// subscribe(view_id, schema, cursor=None, spec=None) -> (int, ScanResult, (int, int))
    ///
    /// A delta read after `cursor` — whole with none — that stays subscribed
    /// from the cursor it answers with. `sync` answers with the deltas since.
    #[pyo3(signature = (view_id, schema, cursor = None, spec = None))]
    fn subscribe(
        slf: &Bound<'_, Self>,
        view_id: u64,
        schema: PySchema,
        cursor: Option<(u64, u64)>,
        spec: Option<Vec<u8>>,
    ) -> PyResult<Py<PyAny>> {
        let (cursor, spec) = delta_args(cursor, spec)?;
        Self::run(
            slf,
            whole!(|c| c.subscribe(view_id, cursor, &schema.rust, &spec).await?),
            |py, (id, rows, cursor)| Ok((id.get(), scan_result(py, rows)?, cursor.pair())),
        )
    }

    /// unsubscribe(sub) -> None
    ///
    /// End a subscription: no `sync` reports it again, and the next one tells
    /// the server. An id this client does not hold is ignored.
    fn unsubscribe(slf: &Bound<'_, Self>, sub: u64) -> PyResult<Py<PyAny>> {
        let sub = SubId::new(sub);
        Self::run(slf, whole!(|c| sub.map_or((), |id| c.unsubscribe(id))), none)
    }

    /// sync(wait=0.0) -> Synced
    ///
    /// Bring every subscription of this connection up to every push
    /// acknowledged before the call. With nothing to report, the server holds
    /// the reply for up to `wait` seconds. On an event loop it returns an
    /// awaitable, the client's other calls are answered meanwhile and leave
    /// the sync held, and a sync whose task is cancelled loses nothing: the
    /// next sync brings it.
    ///
    /// A subscription that ended and a view that failed raise nothing: each
    /// carries its exception in its entry's `error`, and on a poisoned store
    /// every mirrored view's is a `GnitzMirrorPoisonedError`. A connection
    /// lost during the sync fails each view it did not advance; one already
    /// lost when the sync is called raises `GnitzConnectionError`.
    #[pyo3(signature = (wait = 0.0))]
    fn sync(slf: &Bound<'_, Self>, wait: f64) -> PyResult<Py<PyAny>> {
        let wait = wait_secs(wait)?;
        match &slf.get().mode {
            Mode::Loop(handle) => handle.get().sync(slf.py(), wait),
            Mode::Blocking(_) => Self::run(slf, whole!(|c| c.sync(wait).await?), PySynced::new),
        }
    }

    // ----- Mirroring -----

    /// mirror_at(base_dir, read_your_writes=False)
    ///
    /// Open (or resume) the local copy directory at `base_dir` and read this
    /// client's mirrored views through it. One store per directory, and one per
    /// client: a second call is refused. `close_mirror()` releases it, and so
    /// does closing the client. With `read_your_writes`, a copy answers a read
    /// only once a sync has carried every write this client sent that may
    /// change it. Until then a mirrored view is read upstream and an alias is
    /// refused.
    #[pyo3(signature = (base_dir, read_your_writes = false))]
    fn mirror_at(slf: &Bound<'_, Self>, base_dir: String, read_your_writes: bool) -> PyResult<Py<PyAny>> {
        let reads = match read_your_writes {
            true => MirrorReads::OwnWrites,
            false => MirrorReads::LastPoll,
        };
        Self::run(
            slf,
            whole!(|c| c
                .attach_mirror(move || Mirror::open(&base_dir, MirrorConfig::from_env()), reads)
                .await?),
            none,
        )
    }

    /// mirror_view(name) -> PollResult
    ///
    /// Register the view and bring its copy up to date; idempotent. The copy
    /// advances from its cursor or is read whole, which the result's
    /// `reseeded` tells. Only a view created `WITH (delta = '<size>')` can be
    /// mirrored.
    ///
    /// A mirrored read answers at the last poll, not at what the server holds
    /// now.
    fn mirror_view(slf: &Bound<'_, Self>, name: String) -> PyResult<Py<PyAny>> {
        let view = slf.get().relation(&name)?;
        Self::run(slf, whole!(|c| c.mirror_view(&view).await?), |py, o| {
            Ok(PyPollResult::new(py, o))
        })
    }

    /// mirror_subscription(alias, sql) -> PollResult
    ///
    /// Mirror what `sql` keeps of one view — a `SELECT` as `subscription` takes
    /// it — as the local relation `_local.<alias>`, and bring its copy up to
    /// date; idempotent as `mirror_view` is. The server sends only those rows
    /// and columns, and the copy carries each of the view's indexes whose
    /// columns the `SELECT` keeps.
    ///
    /// A read of `_local.<alias>` is answered off the copy and never upstream;
    /// the view itself is still read upstream, whole. Several aliases may read
    /// one view. `sync` advances an alias with the mirrored views, and may
    /// plan `sql` again.
    fn mirror_subscription(slf: &Bound<'_, Self>, alias: String, sql: String) -> PyResult<Py<PyAny>> {
        let sn = slf.get().schema_name();
        Self::run(
            slf,
            whole!(|c| gnitz_sql::mirror_subscription(c, &sn, &alias, &sql).await?),
            |py, o| Ok(PyPollResult::new(py, o)),
        )
    }

    /// forget_view(view_id) — stop mirroring the relation. The copy goes, and a
    /// later read of it is delegated upstream.
    fn forget_view(slf: &Bound<'_, Self>, view_id: u64) -> PyResult<Py<PyAny>> {
        Self::run(slf, whole!(|c| c.forget_view(view_id).await?), none)
    }

    /// Make every copy and its cursor durable. A failure leaves the store
    /// usable, so a retry is sound.
    fn checkpoint(slf: &Bound<'_, Self>) -> PyResult<Py<PyAny>> {
        Self::run(slf, whole!(|c| c.checkpoint_mirror().await?), none)
    }

    // ----- Replication -----

    /// replication_status(at=0, wait=0.0) -> (history, position)
    ///
    /// The server's replication history and position: a follower's, the
    /// position it applied through, held up to `wait` seconds for it to reach
    /// `at`; a primary's, the end of its log, made durable first.
    #[pyo3(signature = (at = 0, wait = 0.0))]
    fn replication_status(slf: &Bound<'_, Self>, at: u64, wait: f64) -> PyResult<Py<PyAny>> {
        let wait = wait_secs(wait)?;
        Self::run(slf, whole!(|c| c.repl_status(at, wait).await?), value)
    }

    /// promote() — stop following the primary: the server takes writes from
    /// here on.
    fn promote(slf: &Bound<'_, Self>) -> PyResult<Py<PyAny>> {
        Self::run(slf, whole!(|c| c.promote().await?), none)
    }

    /// close_mirror()
    ///
    /// Checkpoint (unless poisoned) and release the store, reporting the final
    /// checkpoint rather than letting the destructor swallow it. The connection
    /// stays open and `mirror_at` may be called again. It is also the only
    /// recovery from a poisoned copy.
    pub(crate) fn close_mirror(slf: &Bound<'_, Self>) -> PyResult<Py<PyAny>> {
        Self::run(slf, whole!(|c| c.close_mirror().await?), none)
    }

    /// Every registration this client holds, valid copy or not — wider than the
    /// views `cursor` answers for by the ones a poll has yet to seed.
    fn mirrored_ids(slf: &Bound<'_, Self>) -> PyResult<Py<PyAny>> {
        Self::peek(slf, |c| c.mirrored_ids())
    }

    /// cursor(view_id) -> (tag, tick) | None
    ///
    /// The round a local read of `view_id` answers at, or `None` when there is no
    /// valid copy. A discarded copy is told by `PollResult.reseeded`, never by
    /// its cursor.
    fn cursor(slf: &Bound<'_, Self>, view_id: u64) -> PyResult<Py<PyAny>> {
        Self::peek(slf, move |c| c.cursor_of(view_id).map(DeltaCursor::pair))
    }

    /// Whether this client's store is poisoned. Answers on a poisoned store —
    /// diagnosing one is what it is for.
    #[getter]
    fn mirror_poisoned(slf: &Bound<'_, Self>) -> PyResult<Py<PyAny>> {
        Self::peek(slf, |c| c.mirror_poisoned())
    }

    /// reconnect(target)
    ///
    /// Replace the connection, keeping every mirrored copy — what a host does
    /// after a server restart. Refused inside a transaction. Every copy stops
    /// answering reads until the next poll, so a read before it goes upstream.
    fn reconnect(slf: &Bound<'_, Self>, target: String) -> PyResult<Py<PyAny>> {
        Self::run(slf, whole!(|c| c.reconnect(&target).await?), none)
    }
}

/// The server a connection dials: `target`, or `GNITZ_TARGET` where it is not
/// given.
pub(crate) fn resolve_target(target: Option<String>) -> PyResult<String> {
    match target {
        Some(target) => Ok(target),
        None => gnitz_core::env_target().map_err(PyValueError::new_err)?.ok_or_else(|| {
            PyValueError::new_err("no target: pass the server's socket path or tls:// target, or set GNITZ_TARGET")
        }),
    }
}

// ---------------------------------------------------------------------------
// Transactions
// ---------------------------------------------------------------------------

/// The context manager `transaction()` returns: entering it opens the client's
/// transaction, or a savepoint in the one already open, and hands back the
/// client.
#[pyclass(name = "Txn", frozen, generic, module = "gnitz._native")]
pub struct PyTxn {
    client: Py<PyClient>,
    /// What each block this object is entered as and has not ended began,
    /// innermost last: the transaction (`None`) or a savepoint. Pushed and
    /// popped by the client's own calls, so in the order they run on it.
    blocks: Mutex<Vec<Option<SavepointId>>>,
}

#[pymethods]
impl PyTxn {
    fn __enter__(&self, py: Python<'_>) -> PyResult<Py<PyClient>> {
        self.client.get().blocking(|c| self.begin(c).map_err(client_err))?;
        Ok(self.client.clone_ref(py))
    }

    /// Ends the transaction or savepoint and lets the block's exception through.
    fn __exit__(&self, py: Python<'_>, exc_type: Py<PyAny>, _exc_val: Py<PyAny>, _exc_tb: Py<PyAny>) -> PyResult<bool> {
        let clean = exc_type.is_none(py);
        match self.client.get().blocking_slot()?.as_deref_mut() {
            Some(client) => blocking::call(client, py, async |c| self.end(c, clean).await)?,
            // The block's own exception outranks a client it closed, whose
            // transaction closed with it.
            None if !clean => {}
            None => return Err(client_err(ClientError::Closed)),
        }
        Ok(false)
    }

    /// `gnitz.aio._entered` over the entry's future.
    fn __aenter__(slf: &Bound<'_, Self>) -> PyResult<Py<PyAny>> {
        let (py, client) = (slf.py(), &slf.get().client);
        let (entered, txn) = (client.clone_ref(py), slf.clone().unbind());
        let began = (client.get().on_loop()?).submit(py, whole!(|c| txn.get().begin(c)?), move |_, ()| Ok(entered))?;
        static ENTERED: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
        Ok(ENTERED
            .import(py, "gnitz.aio", "_entered")?
            .call1((began, slf))?
            .unbind())
    }

    /// As `__exit__`, awaited.
    fn __aexit__(
        slf: &Bound<'_, Self>,
        exc_type: Py<PyAny>,
        _exc_val: Py<PyAny>,
        _exc_tb: Py<PyAny>,
    ) -> PyResult<Py<PyAny>> {
        let (py, core) = (slf.py(), slf.get().client.get().on_loop()?);
        let clean = exc_type.is_none(py);
        // The block's own exception outranks a client it closed, whose
        // transaction closed with it.
        if !clean && core.closing() {
            return core.settled(py, false.into_py_any(py));
        }
        let txn = slf.clone().unbind();
        core.submit(py, whole!(|c| txn.get().end(c, clean).await?), |_, ()| Ok(false))
    }
}

impl PyTxn {
    /// How a block begins: it opens the transaction, or a savepoint in the one
    /// already open.
    fn begin(&self, c: &mut GnitzClient) -> Result<(), ClientError> {
        let began = match c.txn_active() {
            true => Some(c.txn_savepoint(None)?),
            false => {
                c.txn_begin()?;
                None
            }
        };
        lock(&self.blocks).push(began);
        Ok(())
    }

    /// How a block ends; nothing where no entry began one. A clean exit
    /// commits the transaction, or releases the block's savepoint. An
    /// exception discards whatever transaction is still open, or the block's
    /// savepoint's writes. Where the block itself ended that savepoint, which
    /// no later one shares, the block's own exception outranks the failure to
    /// find it.
    async fn end(&self, c: &mut GnitzClient, clean: bool) -> Result<(), ClientError> {
        let Some(savepoint) = lock(&self.blocks).pop() else {
            return Ok(());
        };
        match (savepoint, clean) {
            (None, true) => {
                c.txn_commit().await?;
            }
            (None, false) if c.txn_active() => c.txn_rollback()?,
            (None, false) => {}
            (Some(at), true) => c.txn_end_savepoint(at, true)?,
            (Some(at), false) => {
                let _ = c.txn_end_savepoint(at, false);
            }
        }
        Ok(())
    }
}

/// A verb's request: runs on the client and yields the verb's answer.
pub(crate) trait VerbOp<T>:
    for<'a> FnOnce(&'a mut GnitzClient) -> BoxFut<'a, Result<Sent<T>, GnitzSqlError>> + Send + 'static
{
}

impl<T, F> VerbOp<T> for F where
    F: for<'a> FnOnce(&'a mut GnitzClient) -> BoxFut<'a, Result<Sent<T>, GnitzSqlError>> + Send + 'static
{
}

/// A `wait` argument of seconds as a duration.
fn wait_secs(wait: f64) -> PyResult<Duration> {
    Duration::try_from_secs_f64(wait)
        .map_err(|_| PyValueError::new_err(format!("wait must be a non-negative number of seconds, not {wait}")))
}
