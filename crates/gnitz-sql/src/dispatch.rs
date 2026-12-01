//! Statement dispatch: routes a `Statement` to its handler in `ddl` or `dml`,
//! each planned against the statement's catalog and then run on the client.

use crate::SqlResult;
use crate::analyze;
use crate::catalog::Catalog;
use crate::dml::ReadPlan;
use crate::error::{GnitzSqlError, reject_if, unsupported_clause};
use crate::names::extract_global_name;
use crate::select_cache::Script;
use crate::source::{StatementText, split_statements};
use crate::{ddl, dml};
use gnitz_core::{GnitzClient, RelDescriptor, RelName, ScanReply};
use gnitz_wire::WireStatus;
use sqlparser::ast::{Ident, Query, Statement};
use std::cell::{Cell, RefCell};
use std::sync::Arc;

/// Which descriptors the client holds a plan may read before it asks the server:
/// a mirrored copy's, then a kept one.
#[derive(Clone, Copy)]
pub(crate) struct Descriptors {
    mirrored: bool,
    kept: bool,
}

impl Descriptors {
    /// Only the server's: DDL, a subscription, and DML no longer trusting kept ones.
    pub(crate) const SERVER: Self = Descriptors { mirrored: false, kept: false };
    /// A mirrored copy's: an EXPLAIN, and a SELECT no longer trusting kept ones.
    const MIRRORED: Self = Descriptors { mirrored: true, kept: false };
    /// A mirrored copy's, then a kept one: a SELECT.
    const MIRRORED_OR_KEPT: Self = Descriptors { mirrored: true, kept: true };
    /// A kept one: DML.
    const KEPT: Self = Descriptors { mirrored: false, kept: true };
}

/// One run of a plan: the names the server answered in earlier runs, then what
/// the client holds, else a miss, answered as absent, that voids the run.
struct Run<'a> {
    client: &'a GnitzClient,
    schema_name: &'a str,
    descriptors: Descriptors,
    /// What the server answered, absence included.
    resolved: &'a [(RelName, Option<Arc<RelDescriptor>>)],
    /// Whether a kept descriptor went into this run.
    kept: Cell<bool>,
    /// The first name this run asked for that nothing above answers.
    missed: RefCell<Option<RelName>>,
}

impl Catalog for Run<'_> {
    fn schema_name(&self) -> &str {
        self.schema_name
    }

    fn probe(&self, name: &RelName) -> Option<Arc<RelDescriptor>> {
        if let Some((_, desc)) = self.resolved.iter().find(|(n, _)| n == name) {
            return desc.clone();
        }
        if self.descriptors.mirrored
            && let Some(desc) = self.client.mirrored_desc(name)
        {
            return Some(desc);
        }
        if self.descriptors.kept
            && let Some(desc) = self.client.kept_desc(name)
        {
            self.kept.set(true);
            return Some(desc);
        }
        self.missed.borrow_mut().get_or_insert_with(|| name.clone());
        None
    }
}

/// Plan against the descriptors `client` supplies for the names the plan asks
/// for: one it holds that `descriptors` admits, else the server's. A name in a
/// missing schema is absent, and a plan that fails over one reports the missing
/// schema. Also answers whether a kept one went into the plan.
pub(crate) async fn planned<T>(
    client: &mut GnitzClient,
    schema_name: &str,
    descriptors: Descriptors,
    plan: impl Fn(&dyn Catalog) -> Result<T, GnitzSqlError>,
) -> (Result<T, GnitzSqlError>, bool) {
    let mut resolved = Vec::new();
    let mut missing_schema = None;
    loop {
        // `run` borrows `client`, so it ends before the resolve below.
        let missing = {
            let run = Run {
                client: &*client,
                schema_name,
                descriptors,
                resolved: &resolved,
                kept: Cell::new(false),
                missed: RefCell::new(None),
            };
            let planned = plan(&run);
            // A run that missed planned from an absence the server may not
            // confirm, so only a run that missed nothing stands.
            match run.missed.into_inner() {
                None => {
                    let planned = planned.map_err(|e| missing_schema.map_or(e, GnitzSqlError::Client));
                    return (planned, run.kept.get());
                }
                Some(name) => name,
            }
        };
        match client.resolve(&missing).await {
            Ok(desc) => resolved.push((missing, desc)),
            // RESOLVE refuses `NotFound` only for a missing schema.
            Err(e) if e.status() == Some(WireStatus::NotFound) => {
                missing_schema.get_or_insert(e);
                resolved.push((missing, None));
            }
            // The server's answer for a name the client did not hold: no kept
            // descriptor decided it, so it stands.
            Err(e) => return (Err(e.into()), false),
        }
    }
}

/// Times [`planned_kept`] plans a statement, and [`execute_script`] runs an
/// implicit transaction, before a refusal that wrote nothing — `StaleCatalog`
/// or `TxnConflict` — is the caller's to see. There is no backoff.
const RUN_MAX_ATTEMPTS: usize = 4;

/// Plan and `run` a statement from the descriptors the client holds, until one
/// of them is in doubt and every later plan asks the server. A kept descriptor
/// may be stale, and only a request carrying its token finds that out, so:
///
/// - a `run` refused `StaleCatalog` wrote nothing, and the statement is planned
///   and run again, every later plan asking the server;
/// - a `run` refused `TxnConflict` — an autocommit read-modify-write whose
///   keys were written again after its read — wrote nothing, and the statement is
///   planned from the same descriptors and run again, reading afresh;
/// - a plan that fails, or one `checked` denies sends such a request, stands
///   only when no kept descriptor went into it; otherwise the statement is
///   planned again.
async fn planned_kept<P>(
    client: &mut GnitzClient,
    schema_name: &str,
    mut descriptors: Descriptors,
    plan: impl Fn(&dyn Catalog) -> Result<P, GnitzSqlError>,
    checked: impl Fn(&P) -> bool,
    run: impl AsyncFn(&mut GnitzClient, P) -> Result<SqlResult, GnitzSqlError>,
) -> Result<SqlResult, GnitzSqlError> {
    let mut attempt = 0;
    loop {
        attempt += 1;
        let plan = match planned(client, schema_name, descriptors, &plan).await {
            (Ok(plan), from_kept) if !from_kept || checked(&plan) => plan,
            (Err(e), false) => return Err(e),
            _ => {
                descriptors.kept = false;
                continue;
            }
        };
        match run(client, plan).await {
            Err(GnitzSqlError::Client(e)) if attempt < RUN_MAX_ATTEMPTS => match e.status() {
                Some(WireStatus::StaleCatalog) => descriptors.kept = false,
                // Only an autocommit statement's push is its own.
                Some(WireStatus::TxnConflict) if !client.txn_active() => {}
                _ => return Err(GnitzSqlError::Client(e)),
            },
            done => return done,
        }
    }
}

/// Plan a `SELECT` with `plan` and run it: what [`execute_statement`] does
/// with one.
async fn execute_select(
    client: &mut GnitzClient,
    schema_name: &str,
    plan: impl Fn(&dyn Catalog) -> Result<ReadPlan, GnitzSqlError>,
) -> Result<SqlResult, GnitzSqlError> {
    planned_kept(
        client,
        schema_name,
        Descriptors::MIRRORED_OR_KEPT,
        plan,
        |plan| !plan.answers_from_schema(),
        dml::execute_select,
    )
    .await
}

/// The rows `sql`, one `SELECT` the client composed, reads.
pub(crate) async fn read_rows(
    client: &mut GnitzClient,
    schema_name: &str,
    sql: &str,
) -> Result<ScanReply, GnitzSqlError> {
    let parsed = split_statements(sql)?;
    let [(Statement::Query(query), _)] = &parsed[..] else {
        unreachable!("a composed read is one SELECT");
    };
    match execute_select(client, schema_name, |cat| dml::plan_read(query, cat)).await? {
        SqlResult::Rows(reply) => Ok(reply),
        _ => unreachable!("a SELECT answers rows"),
    }
}

/// How [`in_session`] runs a statement while the open transaction is aborted,
/// and whether its failure aborts it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Turn {
    /// Refused while aborted; its failure aborts.
    Statement,
    /// BEGIN, COMMIT and ROLLBACK: run while aborted, BEGIN refusing one
    /// itself; their failure does not abort it.
    Control,
    /// ROLLBACK TO SAVEPOINT: run while aborted, which it ends; its failure
    /// aborts.
    RollbackTo,
}

impl Turn {
    fn of(stmt: &Statement) -> Turn {
        match stmt {
            Statement::Rollback { savepoint: Some(_), .. } => Turn::RollbackTo,
            Statement::StartTransaction { .. } | Statement::Commit { .. } | Statement::Rollback { .. } => Turn::Control,
            _ => Turn::Statement,
        }
    }
}

/// Run `run`, one statement, in the client's session, as PostgreSQL does: while
/// the open transaction is aborted it is refused, and its failure aborts the
/// transaction, but as `turn` says otherwise.
async fn in_session<T>(
    client: &mut GnitzClient,
    turn: Turn,
    run: impl AsyncFnOnce(&mut GnitzClient) -> Result<T, GnitzSqlError>,
) -> Result<T, GnitzSqlError> {
    if turn == Turn::Statement {
        client.txn_refuse_aborted()?;
    }
    let ran = run(client).await;
    if ran.is_err() && turn != Turn::Control {
        client.txn_abort();
    }
    ran
}

/// Run `script` as PostgreSQL runs a query of several statements. A COMMIT or
/// ROLLBACK closes a block of the statements since the previous one; the
/// statements after the last one are a block too. Outside a transaction, a
/// block of reads and writes — an INSERT, UPDATE, DELETE, TRUNCATE, SELECT or
/// EXPLAIN — two or more of them or closed by a COMMIT or ROLLBACK, is one
/// implicit transaction: a closing ROLLBACK discards it, and otherwise all of
/// it lands or none; a conflict, at a statement or at its COMMIT, runs it again
/// whole, as [`planned_kept`] runs a single autocommit write again. A statement
/// in it that only a transaction refuses
/// ([`ClientError::RefusedInTransaction`](gnitz_core::ClientError::RefusedInTransaction))
/// discards it, nothing in it having been written, and the block runs again
/// from its start statement by statement, as any other block runs: each
/// statement written as it runs — but for a block its ROLLBACK closes, which
/// fails with that refusal, since so run it would write what it discards. The
/// first failure ends the script; a
/// transaction begun in it stays open, aborted by that failure.
pub(crate) async fn execute_script(
    client: &mut GnitzClient,
    schema_name: &str,
    script: Script<'_>,
) -> Result<Vec<SqlResult>, GnitzSqlError> {
    let stmts = match script {
        Script::Select(select) => {
            let run = async |c: &mut GnitzClient| execute_select(c, schema_name, |cat| select.plan(cat)).await;
            return Ok(vec![in_session(client, Turn::Statement, run).await?]);
        }
        Script::Statements(stmts) => stmts,
    };
    let mut results = Vec::with_capacity(stmts.len());
    for block in stmts.split_inclusive(|(stmt, _)| ends_transaction(stmt)) {
        let ran = match !client.txn_active() && implicit_transaction(block) {
            true => match in_implicit_transaction(client, schema_name, block).await {
                Err(e) if e.refused_in_transaction() && !rolls_back(block) => {
                    each_statement(client, schema_name, block).await?
                }
                ran => ran?,
            },
            false => each_statement(client, schema_name, block).await?,
        };
        results.extend(ran);
    }
    Ok(results)
}

/// A COMMIT or a ROLLBACK of the whole transaction, in any spelling.
fn ends_transaction(stmt: &Statement) -> bool {
    matches!(
        stmt,
        Statement::Commit { .. } | Statement::Rollback { savepoint: None, .. }
    )
}

/// Whether `block` ends in a ROLLBACK of the whole transaction.
fn rolls_back(block: &[(Statement, StatementText<'_>)]) -> bool {
    matches!(block.last(), Some((Statement::Rollback { savepoint: None, .. }, _)))
}

/// Run `block` as one implicit transaction, its closing COMMIT or ROLLBACK, if
/// any, ending it. A failure rolls it back, so it leaves no transaction open.
async fn in_implicit_transaction(
    client: &mut GnitzClient,
    schema_name: &str,
    block: &[(Statement, StatementText<'_>)],
) -> Result<Vec<SqlResult>, GnitzSqlError> {
    let mut attempt = 0;
    loop {
        attempt += 1;
        client.txn_begin()?;
        let ran = match each_statement(client, schema_name, block).await {
            // The block's closing COMMIT or ROLLBACK has ended the transaction.
            Ok(results) if !client.txn_active() => Ok(results),
            Ok(results) => client.txn_commit().await.map(|_| results).map_err(GnitzSqlError::from),
            Err(e) => {
                // A failed COMMIT has closed the transaction already.
                if client.txn_active() {
                    client.txn_rollback()?;
                }
                Err(e)
            }
        };
        match ran {
            Err(GnitzSqlError::Client(e))
                if e.status() == Some(WireStatus::TxnConflict) && attempt < RUN_MAX_ATTEMPTS => {}
            ran => return ran,
        }
    }
}

async fn each_statement(
    client: &mut GnitzClient,
    schema_name: &str,
    stmts: &[(Statement, StatementText<'_>)],
) -> Result<Vec<SqlResult>, GnitzSqlError> {
    let mut results = Vec::with_capacity(stmts.len());
    for (stmt, text) in stmts {
        let run = async |c: &mut GnitzClient| execute_statement(c, schema_name, stmt, *text).await;
        results.push(in_session(client, Turn::of(stmt), run).await?);
    }
    Ok(results)
}

/// Refuses `what` outside a transaction, in PostgreSQL's words.
fn in_transaction_block(client: &GnitzClient, what: &str) -> Result<(), GnitzSqlError> {
    match client.txn_active() {
        true => Ok(()),
        false => Err(GnitzSqlError::rejected(format!(
            "{what} can only be used in transaction blocks"
        ))),
    }
}

/// A savepoint's name as PostgreSQL keeps it: an unquoted one folded to
/// lowercase, a quoted one as written.
fn savepoint_name(name: &Ident) -> String {
    match name.quote_style {
        None => name.value.to_ascii_lowercase(),
        Some(_) => name.value.clone(),
    }
}

/// Whether [`execute_script`] runs `block`, outside a transaction, as one
/// implicit transaction: the statements a transaction may hold, two or more.
/// DDL, which a transaction refuses, and transaction control run statement by
/// statement.
fn implicit_transaction(block: &[(Statement, StatementText<'_>)]) -> bool {
    // Only a block's last statement ends a transaction.
    let held = |stmt: &Statement| {
        matches!(
            stmt,
            Statement::Insert(_)
                | Statement::Update(_)
                | Statement::Delete(_)
                | Statement::Truncate(_)
                | Statement::Query(_)
                | Statement::Explain { .. }
        ) || ends_transaction(stmt)
    };
    block.len() >= 2 && block.iter().all(|(stmt, _)| held(stmt))
}

/// Route one statement, each planned from the [`Descriptors`] it admits: an
/// EXPLAIN sends no request to check a kept one.
async fn execute_statement(
    client: &mut GnitzClient,
    schema_name: &str,
    stmt: &Statement,
    text: StatementText<'_>,
) -> Result<SqlResult, GnitzSqlError> {
    match stmt {
        // Bare `DESC t` is `Statement::ExplainTable`, table introspection, and falls to
        // the catch-all below; `explained_query` rejects the EXPLAIN of a non-SELECT.
        Statement::Explain { .. } => {
            let query = dml::explained_query(stmt)?;
            let plan = planned(client, schema_name, Descriptors::MIRRORED, |cat| {
                dml::plan_read(query, cat)
            })
            .await
            .0?;
            Ok(dml::execute_explain(client, &plan))
        }
        Statement::Query(query) => execute_select(client, schema_name, |cat| dml::plan_read(query, cat)).await,
        // Transaction control is a pure client-state-machine transition, so the
        // arm is the whole consumer. As in PostgreSQL, a BEGIN inside a
        // transaction and a COMMIT or ROLLBACK outside one succeed doing
        // nothing. `transaction`, `begin` and `has_end_keyword` are inert
        // phrasing.
        Statement::StartTransaction {
            modes,
            begin: _,
            transaction: _,
            modifier,
            statements,
            exception,
            has_end_keyword: _,
        } => {
            const CTX: &str = "BEGIN";
            // gnitz has one fixed isolation: atomicity + constraint consistency.
            reject_if(
                !modes.is_empty(),
                CTX,
                "transaction modes (READ ONLY / ISOLATION LEVEL)",
            )?;
            reject_if(modifier.is_some(), CTX, "a BEGIN modifier (DEFERRED / TRY / CATCH)")?;
            reject_if(!statements.is_empty(), CTX, "a BEGIN ... END block")?;
            reject_if(exception.is_some(), CTX, "an EXCEPTION clause")?;
            match client.txn_active() {
                // An aborted transaction refuses its BEGIN.
                true => client.txn_refuse_aborted()?,
                false => client.txn_begin()?,
            }
            Ok(SqlResult::TransactionStarted)
        }
        // `end` is inert (`END` is a `COMMIT` spelling).
        Statement::Commit { chain, end: _, modifier } => {
            const CTX: &str = "COMMIT";
            // AND CHAIN would open an immediate successor transaction.
            reject_if(*chain, CTX, "AND CHAIN")?;
            reject_if(modifier.is_some(), CTX, "a COMMIT modifier (TRY / CATCH)")?;
            if !client.txn_active() {
                return Ok(SqlResult::TransactionCommitted { lsn: 0 });
            }
            // An aborted transaction is rolled back, as PostgreSQL's COMMIT
            // of one reports; `txn_commit` refuses one instead.
            if client.txn_aborted() {
                client.txn_rollback()?;
                return Ok(SqlResult::TransactionRolledBack);
            }
            // A conflict is surfaced, not retried: the transaction is already
            // closed.
            Ok(SqlResult::TransactionCommitted { lsn: client.txn_commit().await? })
        }
        Statement::Rollback { chain, savepoint } => {
            const CTX: &str = "ROLLBACK";
            reject_if(*chain, CTX, "AND CHAIN")?;
            if let Some(name) = savepoint {
                in_transaction_block(client, "ROLLBACK TO SAVEPOINT")?;
                client.txn_rollback_to(client.txn_savepoint_named(&savepoint_name(name))?)?;
                return Ok(SqlResult::Savepoint { tag: "ROLLBACK" });
            }
            if client.txn_active() {
                client.txn_rollback()?;
            }
            Ok(SqlResult::TransactionRolledBack)
        }
        Statement::Savepoint { name } => {
            in_transaction_block(client, "SAVEPOINT")?;
            client.txn_savepoint(Some(&savepoint_name(name)))?;
            Ok(SqlResult::Savepoint { tag: "SAVEPOINT" })
        }
        Statement::ReleaseSavepoint { name } => {
            in_transaction_block(client, "RELEASE SAVEPOINT")?;
            client.txn_release(client.txn_savepoint_named(&savepoint_name(name))?)?;
            Ok(SqlResult::Savepoint { tag: "RELEASE" })
        }
        // A write's rows are checked wherever they land: sent, by its own
        // request; buffered in a transaction, by the COMMIT that ships it.
        Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_) => {
            let in_txn = client.txn_active();
            planned_kept(
                client,
                schema_name,
                Descriptors::KEPT,
                |cat| dml::plan_write(stmt, cat, in_txn),
                |_| true,
                dml::execute_write,
            )
            .await
        }
        Statement::Truncate(t) => {
            planned_kept(
                client,
                schema_name,
                Descriptors::KEPT,
                |cat| dml::plan_truncate(t, cat),
                |_| true,
                dml::execute_truncate,
            )
            .await
        }
        Statement::CreateTable(_)
        | Statement::CreateSchema { .. }
        | Statement::Drop { .. }
        | Statement::CreateView(_)
        | Statement::CreateIndex(_)
        | Statement::AlterTable(_)
        | Statement::AlterView(_)
        | Statement::Analyze(_)
            if client.txn_active() =>
        {
            Err(GnitzSqlError::rejected(
                "this statement is not allowed inside a transaction",
            ))
        }
        Statement::CreateTable(create) => {
            if let Some(plan) = planned(client, schema_name, Descriptors::SERVER, |cat| {
                ddl::plan_create_table(create, cat)
            })
            .await
            .0?
            {
                client.create_table(&plan).await?;
            }
            Ok(SqlResult::Ddl { tag: "CREATE TABLE" })
        }
        // `Drop` and `CreateSchema` reject their clauses in the router: sqlparser
        // gives neither a payload struct, so their executors could destructure
        // them only by taking the whole `Statement` back.
        Statement::Drop {
            object_type,
            names,
            if_exists,
            cascade,
            // Every drop's default: it is refused while anything outside it
            // depends on a target, and sqlparser refuses it beside CASCADE.
            restrict: _,
            purge,
            temporary,
            table,
        } => {
            const CTX: &str = "DROP";
            reject_if(*purge, CTX, "PURGE")?;
            reject_if(*temporary, CTX, "TEMPORARY")?;
            reject_if(table.is_some(), CTX, "ON <table> (MySQL DROP INDEX target)")?;
            let tag = ddl::execute_drop(client, schema_name, object_type, names, *if_exists, *cascade).await?;
            Ok(SqlResult::Ddl { tag })
        }
        Statement::CreateSchema {
            schema_name: name,
            or_replace,
            if_not_exists,
            with,
            options,
            default_collate_spec,
            clone,
        } => {
            const CTX: &str = "CREATE SCHEMA";
            reject_if(*or_replace, CTX, "OR REPLACE")?;
            reject_if(with.is_some(), CTX, "WITH options")?;
            reject_if(options.is_some(), CTX, "OPTIONS")?;
            reject_if(default_collate_spec.is_some(), CTX, "DEFAULT COLLATE")?;
            reject_if(clone.is_some(), CTX, "CLONE")?;
            let sqlparser::ast::SchemaName::Simple(name) = name else {
                return Err(unsupported_clause(CTX, "AUTHORIZATION"));
            };
            let name = extract_global_name(name, "schema", CTX)?;
            client.create_schema(&name, *if_not_exists).await?;
            Ok(SqlResult::Ddl { tag: "CREATE SCHEMA" })
        }
        Statement::CreateView(cv) => {
            if let Some(chain) = planned(client, schema_name, Descriptors::SERVER, |cat| {
                ddl::plan_create_view(cv, text, cat)
            })
            .await
            .0?
            {
                client.create_view_chain(chain).await?;
            }
            Ok(SqlResult::Ddl { tag: "CREATE VIEW" })
        }
        Statement::CreateIndex(ci) => {
            ddl::execute_create_index(client, schema_name, ci).await?;
            Ok(SqlResult::Ddl { tag: "CREATE INDEX" })
        }
        Statement::AlterTable(a) => {
            if let Some(plan) = planned(client, schema_name, Descriptors::SERVER, |cat| {
                ddl::plan_alter_table(a, cat)
            })
            .await
            .0?
            {
                ddl::execute_alter_table(client, plan).await?;
            }
            Ok(SqlResult::Ddl { tag: "ALTER TABLE" })
        }
        Statement::AlterView(av) => {
            if let Some(chain) = planned(client, schema_name, Descriptors::SERVER, |cat| {
                ddl::plan_alter_view(av, text, cat)
            })
            .await
            .0?
            {
                client.create_view_chain(chain).await?;
            }
            Ok(SqlResult::Ddl { tag: "ALTER VIEW" })
        }
        Statement::Analyze(analyze) => analyze::execute(client, schema_name, analyze).await,
        _ => Err(GnitzSqlError::rejected(format!("unsupported SQL statement: {stmt}"))),
    }
}

/// Plan `query`, a `SELECT` over one fed view, as a subscription, against the
/// server's own descriptors: what a copy holds is no source to subscribe to.
pub(crate) async fn plan_subscription(
    client: &mut GnitzClient,
    schema_name: &str,
    query: &Query,
) -> Result<gnitz_core::Subscription, GnitzSqlError> {
    planned(client, schema_name, Descriptors::SERVER, |cat| {
        dml::plan_read(query, cat)
    })
    .await
    .0?
    .into_subscription()
}

#[cfg(all(test, feature = "integration"))]
#[path = "tests/dispatch.rs"]
mod tests;
