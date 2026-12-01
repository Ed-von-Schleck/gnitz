//! The SQL front end: parses, plans and runs statements against a `GnitzClient`.
//!
//! Unit tests live in `tests/<module>.rs`, attached with `#[path]` to the module
//! they cover, so each stays that module's own `tests` child and reaches its
//! private items; tests no single module owns live in `suites/`.

#![warn(unreachable_pub)]

mod access;
mod agg;
mod analyze;
mod ast_util;
mod bind;
mod catalog;
mod ddl;
mod dialect;
mod dispatch;
mod dml;
mod error;
mod exec;
mod expr_lower;
mod hir;
mod ir;
mod literal;
mod names;
mod project;
mod rules;
mod select_cache;
mod source;
#[cfg(test)]
mod suites;
mod tail;
#[cfg(test)]
mod test_support;
mod types;
mod validate;

#[cfg(test)]
#[path = "tests/lib.rs"]
mod tests;

pub use ddl::options::{with_option_names, with_options};
pub use ddl::render::{
    create_index_statements, create_schema_statement, create_table_statement, create_view_statement, qualified_name,
};
pub use dialect::GnitzDialect;
pub use error::GnitzSqlError;
pub use literal::{Placed, parse_bool, place_scaled};
pub use names::{
    column_text, parse_identifier, parse_relation_name, parse_schema_name, relation_name, relation_text,
    table_factor_name,
};
pub use source::Offsets;
pub use sqlparser;
pub use types::type_names;

use gnitz_core::{ClientError, GnitzClient, Planner, PollOutcome, ScanReply, Subscription};
use sqlparser::ast::Statement;
use std::sync::Arc;

/// Result of executing a single SQL statement.
#[derive(Debug)]
pub enum SqlResult {
    /// A statement that reports only its command tag succeeded: a CREATE, DROP
    /// or ALTER (or, under `IF [NOT] EXISTS`, had nothing to do), a TRUNCATE or
    /// an ANALYZE. `tag` is the command tag, e.g. `CREATE INDEX`.
    Ddl {
        tag: &'static str,
    },
    /// An INSERT, UPDATE or DELETE wrote `count` rows; `tag` is its verb.
    RowsAffected {
        tag: &'static str,
        count: usize,
    },
    Rows(ScanReply),
    /// `BEGIN` / `START TRANSACTION`: a client-side transaction buffer opened,
    /// or was open already.
    TransactionStarted,
    /// `COMMIT`: the buffer shipped as one atomic frame. `lsn` is the zone LSN,
    /// 0 for an empty commit or a COMMIT with no transaction open.
    TransactionCommitted {
        lsn: u64,
    },
    /// `ROLLBACK`: the buffer discarded, if one was open; nothing sent.
    TransactionRolledBack,
    /// `SAVEPOINT`, `RELEASE` or `ROLLBACK TO SAVEPOINT` moved the open
    /// transaction's savepoints; `tag` is the command tag: `SAVEPOINT`,
    /// `RELEASE` or `ROLLBACK`.
    Savepoint {
        tag: &'static str,
    },
}

/// Parse `sql` and run each statement, one `SqlResult` per statement. A `SELECT`
/// (and its `EXPLAIN`) over a relation the client's local copy holds is answered
/// off that copy; everything else runs on the connection.
///
/// The statements run as PostgreSQL runs them: a failure inside an open
/// transaction, a script that does not parse included, aborts it, and outside
/// one two or more reads and writes, or ones a COMMIT or ROLLBACK closes, are
/// one implicit transaction. Statements of any other kind run one at a
/// time, each committed as it runs, and so do ones that reach a statement only
/// a transaction refuses, unless a ROLLBACK closes them: then they fail with
/// that refusal and write nothing. A BEGIN inside a transaction, and a COMMIT or ROLLBACK
/// outside one, succeeds and does nothing.
///
/// A script of one `SELECT` run again on its thread is parsed no more. A rows
/// read also keeps its plan, made again only when the session's schema name
/// changes or a relation it reads resolves to another descriptor; any other
/// read is planned on every run.
pub async fn execute(client: &mut GnitzClient, schema_name: &str, sql: &str) -> Result<Vec<SqlResult>, GnitzSqlError> {
    // A script that does not parse fails inside an open transaction too.
    let script = select_cache::parse(sql).inspect_err(|_| client.txn_abort())?;
    dispatch::execute_script(client, schema_name, script).await
}

/// Every function name a statement may call, in the spelling the binder matches
/// case-insensitively: the scalar functions, the ones sqlparser parses into
/// their own nodes, the aggregates and the window-only ranking functions.
pub fn function_names() -> impl Iterator<Item = &'static str> {
    bind::scalar_call_names()
        .chain(bind::KEYWORD_CALLS.iter().copied())
        .chain(agg::agg_names())
        .chain(hir::ranking_names())
}

/// Every unit name `EXTRACT` and `DATE_PART` accept, singular and lowercase.
pub fn calendar_field_names() -> impl Iterator<Item = &'static str> {
    bind::CALENDAR_FIELDS.iter().map(|&(n, _)| n)
}

/// Plan `sql`, one `SELECT` over one view with a delta feed, as a subscription:
/// what a delta read of the view carries to be answered with only the rows and
/// columns the `SELECT` keeps. The view's key rides along, hidden where the
/// `SELECT` does not name it.
pub async fn plan_subscription(
    client: &mut GnitzClient,
    schema_name: &str,
    sql: &str,
) -> Result<Subscription, GnitzSqlError> {
    match &source::split_statements(sql)?[..] {
        [(Statement::Query(query), _)] => dispatch::plan_subscription(client, schema_name, query).await,
        [_] => Err(error::unsupported_clause(
            "a subscription",
            "a statement other than SELECT",
        )),
        [] => Err(GnitzSqlError::rejected("a subscription needs a SELECT over a view")),
        _ => Err(error::unsupported_clause("a subscription", "more than one statement")),
    }
}

/// Mirror `sql` as the local relation `alias`; see
/// [`GnitzClient::mirror_subscription`]. A poll may plan `sql` again, in
/// `schema_name`.
pub async fn mirror_subscription(
    client: &mut GnitzClient,
    schema_name: &str,
    alias: &str,
    sql: &str,
) -> Result<PollOutcome, GnitzSqlError> {
    let (schema_name, sql) = (schema_name.to_string(), sql.to_string());
    let plan: Planner = Arc::new(move |client| {
        let (schema_name, sql) = (schema_name.clone(), sql.clone());
        Box::pin(async move {
            plan_subscription(client, &schema_name, &sql)
                .await
                .map_err(|e| match e {
                    GnitzSqlError::Client(e) => e,
                    e => ClientError::from(e.to_string()),
                })
        })
    });
    Ok(client.mirror_subscription(alias, plan).await?)
}

// A host spawns a statement onto a multi-thread runtime, or runs it with the
// GIL released; both need its future `Send`.
const _: fn() = || {
    fn assert_send_value<T: Send>(_: T) {}
    let _ = |client: &mut GnitzClient| assert_send_value(execute(client, "", ""));
};
