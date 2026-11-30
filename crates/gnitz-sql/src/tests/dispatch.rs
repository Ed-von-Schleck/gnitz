//! [`planned_kept`]'s reruns, over a plan that reads no relation and so sends
//! no request of its own.

use super::*;
use gnitz_core::{ClientError, block_on};
use gnitz_test_harness::ServerHandle;
use gnitz_wire::WireFault;

/// `planned_kept` over `client` with a `run` refused `status` on its first
/// `refusals` runs: the outcome, and the runs it made.
fn reruns(client: &mut GnitzClient, status: WireStatus, refusals: usize) -> (Result<SqlResult, GnitzSqlError>, usize) {
    let runs = Cell::new(0);
    let result = block_on(planned_kept(
        client,
        "s",
        Descriptors::KEPT,
        |_: &dyn Catalog| Ok(()),
        |_: &()| true,
        async |_: &mut GnitzClient, (): ()| {
            runs.update(|v| v + 1);
            match runs.get() <= refusals {
                true => Err(GnitzSqlError::Client(ClientError::Refused(WireFault {
                    status,
                    text: String::new(),
                }))),
                false => Ok(SqlResult::TransactionStarted),
            }
        },
    ));
    (result, runs.get())
}

/// A run refused with nothing written — a stale catalog, or an autocommit
/// statement's conflict — is run again up to the bound, and past it the refusal
/// is the caller's. Any other refusal, and a conflict inside an open
/// transaction, is the caller's at once.
#[test]
fn only_a_refusal_that_wrote_nothing_is_run_again() {
    use WireStatus as S;
    let srv = ServerHandle::start();
    let mut client = GnitzClient::connect(srv.sock_path()).unwrap();
    let n = RUN_MAX_ATTEMPTS;
    for (in_txn, status, refusals, ok, want_runs) in [
        (false, S::StaleCatalog, n - 1, true, n),
        (false, S::StaleCatalog, n, false, n),
        (false, S::TxnConflict, n - 1, true, n),
        (false, S::TxnConflict, n, false, n),
        (false, S::NotFound, 1, false, 1),
        (true, S::TxnConflict, 1, false, 1),
    ] {
        if in_txn && !client.txn_active() {
            client.txn_begin().unwrap();
        }
        let (result, runs) = reruns(&mut client, status, refusals);
        let what = format!("{status:?} refused {refusals} times, in a transaction: {in_txn}");
        match ok {
            true => assert!(matches!(result, Ok(SqlResult::TransactionStarted)), "{what}"),
            false => assert!(
                matches!(&result, Err(GnitzSqlError::Client(e)) if e.status() == Some(status)),
                "{what}"
            ),
        }
        assert_eq!(runs, want_runs, "{what}");
    }
}

/// Which statements an aborted transaction runs, and whose failure aborts it:
/// ROLLBACK TO runs as BEGIN, COMMIT and ROLLBACK do, but fails as any other
/// statement does. A savepoint's name folds as an identifier does unless it is
/// quoted.
#[test]
fn each_statement_takes_its_turn_in_a_session() {
    use sqlparser::parser::Parser;
    let parse = |sql: &str| Parser::parse_sql(&crate::GnitzDialect, sql).unwrap().remove(0);
    for (sql, turn) in [
        ("BEGIN", Turn::Control),
        ("COMMIT", Turn::Control),
        ("ROLLBACK", Turn::Control),
        ("ROLLBACK TO s", Turn::RollbackTo),
        ("ROLLBACK WORK TO SAVEPOINT s", Turn::RollbackTo),
        ("SAVEPOINT s", Turn::Statement),
        ("RELEASE s", Turn::Statement),
        ("INSERT INTO t VALUES (1)", Turn::Statement),
    ] {
        assert_eq!(Turn::of(&parse(sql)), turn, "{sql}");
    }
    for (sql, name) in [("SAVEPOINT Mixed", "mixed"), ("SAVEPOINT \"Mixed\"", "Mixed")] {
        let Statement::Savepoint { name: ident } = parse(sql) else {
            panic!("{sql}")
        };
        assert_eq!(savepoint_name(&ident), name);
    }
}

/// Which blocks of a script run as one implicit transaction: two or more
/// statements a transaction may hold, reads among them.
#[test]
fn a_block_of_reads_and_writes_is_one_implicit_transaction() {
    let implicit_of = |sql: &str| implicit_transaction(&crate::source::split_statements(sql).unwrap());
    for (sql, implicit) in [
        ("INSERT INTO t VALUES (1); SELECT * FROM t", true),
        ("SELECT * FROM t; EXPLAIN SELECT * FROM t", true),
        ("DELETE FROM t; TRUNCATE t; COMMIT", true),
        ("INSERT INTO t VALUES (1)", false),
        (
            "INSERT INTO t VALUES (1); CREATE TABLE u (id BIGINT PRIMARY KEY)",
            false,
        ),
        ("INSERT INTO t VALUES (1); SAVEPOINT a", false),
        ("BEGIN; INSERT INTO t VALUES (1)", false),
    ] {
        assert_eq!(implicit_of(sql), implicit, "{sql}");
    }
}
