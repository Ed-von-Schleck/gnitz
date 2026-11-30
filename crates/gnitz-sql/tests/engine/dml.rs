//! Writes through the planner into the engine: the targets and clauses a write
//! may name, transaction control, ON CONFLICT and UPDATE/DELETE against buffered
//! and committed rows, and reads past one reply frame.

use super::*;
use gnitz_wire::WireStatus::{Error, IntegrityViolation};

/// A write the planner refuses reaches the caller as its rejection and writes
/// nothing, at each verb; the planner's own tests hold the rules.
#[test]
fn a_refused_write_writes_nothing() {
    let mut db = Db::boot(1);
    db.exec(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT NOT NULL, s TEXT);
         CREATE TABLE sr (id SERIAL PRIMARY KEY, v BIGINT NOT NULL);
         INSERT INTO t VALUES (1, 10, 'a')",
    );
    for (sql, needle) in [
        ("INSERT INTO t VALUES (2, 20, 'b'), (3, NULL, 'c')", "NOT NULL"),
        ("UPDATE t SET v = UPPER(s)", "cannot assign a value of type TEXT"),
        ("DELETE FROM t LIMIT 1", "LIMIT"),
        ("INSERT INTO sr VALUES (1), (NULL)", "NOT NULL"),
    ] {
        db.refuses(sql, Error, needle);
    }
    assert_eq!(db.scan("t", &["id", "v"]), [[1, 10, 1]]);
    // The refused statement drew no SERIAL id.
    db.exec("INSERT INTO sr VALUES (7)");
    assert_eq!(db.scan("sr", &["id", "v"]), [[1, 7, 1]]);
}

/// Transaction control is a client-side state machine: each isolation or
/// chaining clause is refused naming itself, and opens, ends or aborts no
/// transaction. EXPLAIN issues strictly less than a SELECT, so it runs inside
/// one.
#[test]
fn transaction_control_refuses_what_it_cannot_honour() {
    const CLAUSES: [(&str, &str); 5] = [
        ("BEGIN READ ONLY", "transaction modes"),
        ("START TRANSACTION ISOLATION LEVEL SERIALIZABLE", "transaction modes"),
        ("BEGIN DEFERRED", "BEGIN modifier"),
        ("COMMIT AND CHAIN", "AND CHAIN"),
        ("ROLLBACK AND CHAIN", "AND CHAIN"),
    ];
    let mut db = Db::boot(1);
    db.exec("CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT)");
    for (sql, needle) in CLAUSES {
        db.refuses(sql, Error, needle);
        assert!(!db.client.txn_active(), "`{sql}` opened a transaction");
    }

    db.exec("BEGIN; INSERT INTO t VALUES (1, 10)");
    for (sql, needle) in CLAUSES {
        db.refuses(sql, Error, needle);
        assert!(
            db.client.txn_active() && !db.client.txn_aborted(),
            "`{sql}` ended or aborted the transaction"
        );
    }
    let plan = db.read("EXPLAIN SELECT v FROM t WHERE id = 5");
    assert_eq!(visible_names(plan.schema()), ["plan"]);
    assert!(!plan.is_empty() && db.client.txn_active());
    db.exec("COMMIT");
    assert_eq!(db.scan("t", &["id", "v"]), [[1, 10, 1]]);
}

/// As in PostgreSQL, a COMMIT or ROLLBACK with no transaction open, and a BEGIN
/// inside one, succeed and change nothing: the open transaction keeps its
/// writes. A BEGIN in an aborted transaction is refused as every statement but
/// COMMIT and ROLLBACK is.
#[test]
fn transaction_control_out_of_turn_does_nothing() {
    let mut db = Db::boot(1);
    db.exec("CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT)");
    for sql in ["COMMIT", "END", "ROLLBACK", "ABORT"] {
        let done = db.exec(sql);
        assert!(
            matches!(
                done,
                SqlResult::TransactionCommitted { lsn: 0 } | SqlResult::TransactionRolledBack
            ),
            "`{sql}`: {done:?}"
        );
        assert!(!db.client.txn_active(), "`{sql}` opened a transaction");
    }

    db.exec("BEGIN; INSERT INTO t VALUES (1, 10)");
    for sql in ["BEGIN", "START TRANSACTION"] {
        assert!(matches!(db.exec(sql), SqlResult::TransactionStarted), "`{sql}`");
    }
    db.exec("INSERT INTO t VALUES (2, 20)");
    assert!(db.client.txn_active() && !db.client.txn_aborted());
    assert!(db.peer().scan("t", &["id", "v"]).is_empty(), "a nested BEGIN committed");
    assert!(matches!(db.exec("COMMIT"), SqlResult::TransactionCommitted { lsn } if lsn > 0));
    assert_eq!(db.scan("t", &["id", "v"]), [[1, 10, 1], [2, 20, 1]]);

    db.exec("BEGIN; INSERT INTO t VALUES (3, 30)");
    db.try_exec("INSERT INTO nope VALUES (1, 1)")
        .expect_err("`nope` does not exist");
    db.refuses("BEGIN", Error, "current transaction is aborted");
    assert!(db.client.txn_aborted());
    assert!(matches!(db.exec("ROLLBACK"), SqlResult::TransactionRolledBack));
    assert_eq!(db.scan("t", &["id", "v"]), [[1, 10, 1], [2, 20, 1]]);
}

/// As in PostgreSQL, any other statement that fails inside a transaction aborts
/// it, whichever call began it: every later statement but COMMIT and ROLLBACK
/// is refused, and a COMMIT rolls it back. A statement refused only inside a
/// transaction is no exception, nor is a script that does not parse.
#[test]
fn a_failed_statement_aborts_the_transaction() {
    let mut db = Db::boot(1);
    db.exec("CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT); BEGIN; INSERT INTO t VALUES (1, 10)");
    db.try_exec(
        "COMMIT; BEGIN; INSERT INTO t VALUES (2, 20); INSERT INTO nope VALUES (1, 1); INSERT INTO t VALUES (3, 30)",
    )
    .expect_err("`nope` does not exist");
    assert!(db.client.txn_aborted(), "the transaction this call began is aborted");
    for sql in ["INSERT INTO t VALUES (4, 40)", "SELECT * FROM t", "BEGIN"] {
        db.refuses(sql, Error, "current transaction is aborted");
    }
    assert!(matches!(db.exec("COMMIT"), SqlResult::TransactionRolledBack));
    assert_eq!(db.scan("t", &["id", "v"]), [[1, 10, 1]]);

    for (sql, needle) in [
        (
            "CREATE TABLE t2 (id BIGINT PRIMARY KEY)",
            "not allowed inside a transaction",
        ),
        ("CREATE VIEW v AS SELECT id FROM t", "not allowed inside a transaction"),
        ("CREATE INDEX ON t (v)", "not allowed inside a transaction"),
        ("DROP TABLE t", "not allowed inside a transaction"),
        ("SHOW TABLES", "unsupported SQL statement"),
        (
            "INSERT INTO _system.tables VALUES (999999, 1, 'x', 0, 0)",
            "is a system table",
        ),
        ("DELETE FROM _system.tables WHERE table_id = 2", "is a system table"),
        ("SELECT FROM WHERE", "Expected"),
    ] {
        db.exec("BEGIN; INSERT INTO t VALUES (2, 20)");
        db.refuses(sql, Error, needle);
        assert!(db.client.txn_aborted(), "`{sql}` left the transaction unaborted");
        db.exec("ROLLBACK");
    }
    assert_eq!(db.scan("t", &["id", "v"]), [[1, 10, 1]]);
}

/// Savepoints, as PostgreSQL has them: ROLLBACK TO discards the writes after
/// the savepoint and keeps it, RELEASE keeps them, and a name may repeat, the
/// newest answering. Outside a transaction each is refused, and inside one an
/// unknown name aborts it.
#[test]
fn savepoints_roll_back_part_of_a_transaction() {
    let mut db = Db::boot(1);
    db.exec("CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT)");
    for (sql, what) in [
        ("SAVEPOINT a", "SAVEPOINT"),
        ("RELEASE SAVEPOINT a", "RELEASE SAVEPOINT"),
        ("ROLLBACK TO SAVEPOINT a", "ROLLBACK TO SAVEPOINT"),
    ] {
        db.refuses(sql, Error, &format!("{what} can only be used in transaction blocks"));
    }

    db.exec(
        "BEGIN; INSERT INTO t VALUES (1, 10); SAVEPOINT a; INSERT INTO t VALUES (2, 20);
         SAVEPOINT A; UPDATE t SET v = v + 1; INSERT INTO t VALUES (3, 30)",
    );
    // The newest `a`: the UPDATE and the third row are gone, the second row stays.
    assert!(matches!(
        db.exec("ROLLBACK TO a"),
        SqlResult::Savepoint { tag: "ROLLBACK" }
    ));
    // An UPDATE reads none of the rows the rollback discarded.
    assert!(matches!(
        db.exec("UPDATE t SET v = v + 100"),
        SqlResult::RowsAffected { count: 2, .. }
    ));
    db.exec("ROLLBACK TO SAVEPOINT a; RELEASE a; INSERT INTO t VALUES (4, 40)");
    db.exec(r#"SAVEPOINT "Q"; INSERT INTO t VALUES (5, 50); RELEASE "Q""#);
    db.refuses("RELEASE SAVEPOINT q", Error, r#"savepoint "q" does not exist"#);
    assert!(db.client.txn_aborted(), "an unknown savepoint aborts the transaction");
    db.refuses("SAVEPOINT b", Error, "current transaction is aborted");
    db.refuses("RELEASE a", Error, "current transaction is aborted");
    db.refuses("ROLLBACK TO b", Error, r#"savepoint "b" does not exist"#);
    // The first `a` survives, and returning to it ends the abort.
    db.exec("ROLLBACK TO a; INSERT INTO t VALUES (6, 60); COMMIT");
    assert_eq!(db.scan("t", &["id", "v"]), [[1, 10, 1], [6, 60, 1]]);
}

/// Inside a transaction, a write that breaks a UNIQUE or foreign key is
/// buffered, savepoint or not, and COMMIT refuses it, writing nothing: the
/// constraints behave as PostgreSQL's DEFERRABLE INITIALLY DEFERRED ones. A
/// ROLLBACK TO a savepoint before such a write discards it, so the COMMIT
/// lands the rest.
#[test]
fn a_transactions_constraints_are_checked_at_commit() {
    let mut db = Db::boot(4);
    db.exec(
        "CREATE TABLE parent (id BIGINT PRIMARY KEY);
         CREATE TABLE child (id BIGINT PRIMARY KEY, p BIGINT REFERENCES parent(id));
         CREATE TABLE u (id BIGINT PRIMARY KEY, k BIGINT UNIQUE);
         INSERT INTO parent VALUES (1); INSERT INTO u VALUES (1, 10)",
    );
    for broken in [
        "INSERT INTO child VALUES (1, 99)",
        "INSERT INTO u VALUES (2, 10)",
        "UPDATE u SET k = 10 WHERE id = 1; INSERT INTO u VALUES (3, 10)",
        "DELETE FROM parent WHERE id = 1; INSERT INTO child VALUES (2, 1)",
    ] {
        db.exec("BEGIN; INSERT INTO parent VALUES (2); SAVEPOINT s");
        db.exec(broken);
        assert!(!db.client.txn_aborted(), "`{broken}` was refused at its statement");
        db.exec("ROLLBACK TO s; RELEASE s; INSERT INTO parent VALUES (3); COMMIT");
        assert_eq!(db.scan("parent", &["id"]), [[1, 1], [2, 1], [3, 1]], "{broken}");
        db.exec("DELETE FROM parent WHERE id > 1");

        db.exec(&format!("BEGIN; INSERT INTO parent VALUES (2); SAVEPOINT s; {broken}"));
        db.refuses("COMMIT", IntegrityViolation, "");
        assert!(!db.client.txn_active());
        assert_eq!(db.scan("parent", &["id"]), [[1, 1]], "{broken}");
    }
}

/// Under a savepoint a plain INSERT checks its keys at the statement, as the
/// transaction sees them, and refuses a held one with COMMIT's message: a
/// committed key, the transaction's own insert, a key the VALUES repeat. The
/// refusal aborts the transaction and a ROLLBACK TO recovers it; a key the
/// transaction deleted is free again. Without a savepoint a broken key is
/// COMMIT's to refuse, in the same words.
#[test]
fn an_insert_under_a_savepoint_checks_its_keys_at_the_statement() {
    let mut db = Db::boot(4);
    db.exec(
        "CREATE TABLE t (a BIGINT, b DECIMAL(5, 2), v BIGINT, PRIMARY KEY (a, b));
         INSERT INTO t VALUES (1, 1.5, 10)",
    );
    // The constraint is named for the test's own schema.
    const DUP: &str = r#"_t_pkey": "#;
    let held = format!("{DUP}Key (a, b)=(1, 1.50) already exists");

    db.exec("BEGIN; INSERT INTO t VALUES (2, 0, 20); SAVEPOINT s");
    db.refuses(
        "INSERT INTO t VALUES (3, 0, 30), (1, 1.5, 11)",
        IntegrityViolation,
        &held,
    );
    assert!(db.client.txn_aborted(), "a refused INSERT aborts the transaction");
    db.exec("ROLLBACK TO s");
    db.refuses(
        "INSERT INTO t VALUES (2, 0, 21) RETURNING v",
        IntegrityViolation,
        &format!("{DUP}Key (a, b)=(2, 0.00) already exists"),
    );
    db.exec("ROLLBACK TO s");
    db.refuses(
        "INSERT INTO t VALUES (3, 0, 30), (4, 0, 40), (3, 0, 31)",
        IntegrityViolation,
        &format!("{DUP}Batch contains multiple rows with key (a, b)=(3, 0.00)"),
    );
    db.exec("ROLLBACK TO s; DELETE FROM t WHERE a = 1; INSERT INTO t VALUES (1, 1.5, 12), (3, 0, 30); COMMIT");
    assert_eq!(db.scan("t", &["a", "v"]), [[1, 12, 1], [2, 20, 1], [3, 30, 1]]);

    db.exec("BEGIN; INSERT INTO t VALUES (1, 1.5, 13)");
    assert!(!db.client.txn_aborted(), "without a savepoint the key waits for COMMIT");
    db.refuses("COMMIT", IntegrityViolation, &held);
    assert_eq!(db.scan("t", &["a", "v"]), [[1, 12, 1], [2, 20, 1], [3, 30, 1]]);
}

/// The key check of an INSERT under a savepoint is no read its COMMIT depends
/// on, as an `ON CONFLICT`'s is: another client writing the key and deleting
/// it again before the COMMIT refuses nothing, and a key another client
/// commits in between is refused by the COMMIT's own check.
#[test]
fn an_inserts_key_check_is_no_read_its_commit_depends_on() {
    let mut a = Db::boot(4);
    let mut b = a.peer();
    a.exec("CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT); BEGIN; SAVEPOINT s; INSERT INTO t VALUES (1, 10)");
    b.exec("INSERT INTO t VALUES (1, 20)");
    b.exec("DELETE FROM t WHERE id = 1");
    a.exec("COMMIT");
    assert_eq!(a.scan("t", &["id", "v"]), [[1, 10, 1]]);

    a.exec("BEGIN; SAVEPOINT s; INSERT INTO t VALUES (2, 20)");
    b.exec("INSERT INTO t VALUES (2, 21)");
    a.refuses("COMMIT", IntegrityViolation, "Key (id)=(2) already exists");
    assert_eq!(a.scan("t", &["id", "v"]), [[1, 10, 1], [2, 21, 1]]);
}

/// Outside a transaction, a script of reads and writes is one implicit
/// transaction: a failure anywhere in it writes none of it. One writing a
/// stream, which only a transaction refuses, runs one statement at a time.
#[test]
fn a_script_of_writes_is_one_transaction() {
    let mut db = Db::boot(1);
    db.exec(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT);
         CREATE TABLE s (id BIGINT PRIMARY KEY, v BIGINT) WITH (stream = true);
         CREATE VIEW sv AS SELECT id, v FROM s",
    );
    let refused = [
        "INSERT INTO t VALUES (1, 10); INSERT INTO nope VALUES (1, 1)",
        "INSERT INTO t VALUES (1, 10); INSERT INTO t VALUES (1, 11)",
        "INSERT INTO t VALUES (1, 10); UPDATE t SET nope = 1 WHERE id = 1",
    ];
    for sql in refused {
        db.try_exec(sql).expect_err(sql);
        assert!(!db.client.txn_active(), "`{sql}` left a transaction open");
        assert!(db.scan("t", &["id", "v"]).is_empty(), "`{sql}` wrote");
    }
    // The UPDATE reads the INSERT beside it.
    let results = db
        .try_exec("INSERT INTO t VALUES (1, 10), (2, 20); UPDATE t SET v = v + 1; DELETE FROM t WHERE id = 2")
        .unwrap();
    let counts: Vec<usize> = (results.iter())
        .map(|r| match r {
            SqlResult::RowsAffected { count, .. } => *count,
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(counts, [2, 2, 1]);
    assert_eq!(db.scan("t", &["id", "v"]), [[1, 11, 1]]);

    db.try_exec("INSERT INTO t VALUES (3, 30); SELECT * FROM t; INSERT INTO nope VALUES (1, 1)")
        .expect_err("`nope` does not exist");
    db.try_exec("INSERT INTO s VALUES (1, 1); INSERT INTO t VALUES (4, 40); INSERT INTO nope VALUES (1, 1)")
        .expect_err("`nope` does not exist");
    assert_eq!(db.scan("t", &["id", "v"]), [[1, 11, 1], [4, 40, 1]]);
    assert_eq!(db.scan("sv", &["id", "v"]), [[1, 1, 1]]);
}

/// Outside a transaction, a COMMIT or ROLLBACK closes the implicit transaction
/// of the writes before it, as in PostgreSQL: a ROLLBACK discards them, and the
/// writes after it are a script of their own. A closing clause the COMMIT
/// refuses writes none of the block.
#[test]
fn a_commit_or_rollback_closes_a_script_of_writes() {
    let mut db = Db::boot(1);
    db.exec("CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT)");
    let results = db.try_exec("INSERT INTO t VALUES (1, 10); COMMIT").unwrap();
    assert!(matches!(
        &results[..],
        [SqlResult::RowsAffected { count: 1, .. }, SqlResult::TransactionCommitted { lsn }] if *lsn > 0
    ));
    for sql in [
        "INSERT INTO t VALUES (2, 20); ROLLBACK",
        "INSERT INTO t VALUES (2, 20); UPDATE t SET v = 0; END",
        "INSERT INTO t VALUES (4, 40); ABORT; INSERT INTO t VALUES (3, 30); UPDATE t SET v = v + 1 WHERE id = 3",
    ] {
        db.exec(sql);
    }
    assert!(!db.client.txn_active());
    assert_eq!(db.scan("t", &["id", "v"]), [[1, 0, 1], [2, 0, 1], [3, 31, 1]]);

    for sql in [
        "INSERT INTO t VALUES (4, 40); INSERT INTO t VALUES (1, 1); COMMIT",
        "DELETE FROM t; COMMIT AND CHAIN",
    ] {
        db.try_exec(sql).expect_err(sql);
        assert!(!db.client.txn_active(), "`{sql}` left a transaction open");
    }
    assert_eq!(db.scan("t", &["id", "v"]), [[1, 0, 1], [2, 0, 1], [3, 31, 1]]);
}

/// An implicit transaction its COMMIT finds conflicting is run again whole, as
/// one autocommit write is: here every write was buffered under a descriptor
/// another client's `ADD COLUMN` made stale.
#[test]
fn a_conflicting_script_of_writes_is_run_again() {
    let mut a = Db::boot(1);
    let mut b = a.peer();
    a.exec("CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT); INSERT INTO t VALUES (1, 10)");
    b.exec("ALTER TABLE t ADD COLUMN c BIGINT");
    a.exec("INSERT INTO t (id, v) VALUES (2, 20); UPDATE t SET v = v + 1 WHERE id = 1");
    assert!(!a.client.txn_active());
    assert_eq!(a.scan("t", &["id", "v"]), [[1, 11, 1], [2, 20, 1]]);
    // A closing COMMIT is the implicit transaction's, and is run again with it.
    b.exec("ALTER TABLE t ADD COLUMN d BIGINT");
    a.exec("INSERT INTO t (id, v) VALUES (3, 30); COMMIT");
    assert!(!a.client.txn_active());
    assert_eq!(a.scan("t", &["id", "v"]), [[1, 11, 1], [2, 20, 1], [3, 30, 1]]);
}

/// Another client's `ADD COLUMN` inside a transaction fails its COMMIT cleanly,
/// writing nothing.
#[test]
fn a_concurrent_add_column_fails_the_commit_cleanly() {
    let mut a = Db::boot(1);
    let mut b = a.peer();
    a.exec(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT); INSERT INTO t VALUES (1, 10);
         BEGIN; INSERT INTO t VALUES (2, 20)",
    );
    b.exec("ALTER TABLE t ADD COLUMN c BIGINT");
    a.exec("INSERT INTO t (id, v) VALUES (3, 30)");
    a.refuses("COMMIT", WireStatus::TxnConflict, "no longer resolves");
    assert!(!a.client.txn_active());
    assert_eq!(a.scan("t", &["id", "v"]), [[1, 10, 1]]);
}

/// A reply of any schema splits across frames, a TEXT column included: each
/// frame carries a heap compacted to its own rows, and the DML reads built on
/// one (DELETE's key read-back, UPDATE's row read-back) inherit that.
#[test]
fn a_text_table_past_one_frame_reads_back_whole() {
    const ROWS: u64 = 5_000;
    /// `v = id % GROUPS`, so any one `v` value selects `ROWS / GROUPS` rows.
    const GROUPS: u64 = 100;
    const PER_GROUP: usize = (ROWS / GROUPS) as usize;
    let mut db = Db::boot_with_env(4, &[("GNITZ_REPLY_FRAME_BUDGET", "16384")]);
    db.exec("CREATE TABLE t (id BIGINT UNSIGNED PRIMARY KEY, v BIGINT UNSIGNED NOT NULL, s TEXT NOT NULL)");
    let rel = db.rel("t");

    // Binary push, not `INSERT … VALUES`: the parse cost would dominate.
    let text = "x".repeat(800);
    let mut batch = ZSetBatch::new(&rel.schema);
    let mut app = batch.builder();
    for id in 0..ROWS {
        app.begin_row(id as u128, 1)
            .put_int((id % GROUPS) as u128)
            .put_string(&text);
    }
    block_on(db.client.push(rel.tid, batch, gnitz_wire::WireConflictMode::Update)).unwrap();

    // Checked by content, not by count: each frame's rows are appended into one
    // batch, and the null words and German cells of a frame are indexed by its
    // own row numbers, so a wrong offset moves values without losing any.
    let batch = db.read("SELECT * FROM t");
    let schema = batch.schema();
    assert_eq!(batch.len(), ROWS as usize);
    let (id_ci, v_ci) = (col_idx(schema, "id"), col_idx(schema, "v"));
    let s = schema.layout().locate(col_idx(schema, "s"));
    let mut seen = vec![false; ROWS as usize];
    for row in 0..batch.len() {
        let id = cell(&batch, id_ci, row) as u64;
        assert!(
            id < ROWS && !std::mem::replace(&mut seen[id as usize], true),
            "row {row}: id {id}"
        );
        assert_eq!(cell(&batch, v_ci, row) as u64, id % GROUPS, "row {row}");
        assert_eq!(
            gnitz_wire::german_string_content(s.german_cell(&batch.view(), row), batch.view().blob()),
            text.as_bytes(),
            "row {row}"
        );
        assert_eq!(batch.view().get_weight(row), 1, "row {row}");
    }

    let count = |db: &mut Db, pred: &str| db.rows(&format!("SELECT COUNT(*) AS n FROM t {pred}"), &["n"]);
    assert_eq!(db.affected("DELETE FROM t WHERE v = 7"), PER_GROUP);
    assert_eq!(count(&mut db, ""), [[(ROWS as usize - PER_GROUP) as i64, 1]]);
    assert_eq!(db.affected("UPDATE t SET v = 4242 WHERE v = 9"), PER_GROUP);
    assert_eq!(count(&mut db, "WHERE v = 4242"), [[PER_GROUP as i64, 1]]);
    assert_eq!(db.affected("UPDATE t SET v = v + 1"), ROWS as usize - PER_GROUP);
    assert_eq!(count(&mut db, "WHERE v = 4243"), [[PER_GROUP as i64, 1]]);
    assert_eq!(db.affected("DELETE FROM t"), ROWS as usize - PER_GROUP);
    assert_eq!(count(&mut db, ""), [[0, 1]]);
}

// ── ON CONFLICT / UPDATE / DELETE ────────────────────────────────────────────

/// Inside a transaction, ON CONFLICT resolves each VALUES row against a buffered
/// row, a buffered delete and a committed row. The VALUES rows run opposite to
/// the order the existing rows come back in, so each merge must read its own
/// incoming row.
#[test]
fn on_conflict_in_a_transaction_resolves_against_buffered_and_committed_rows() {
    let mut db = Db::boot(2);
    db.exec(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT, w BIGINT);
         CREATE TABLE u (id BIGINT PRIMARY KEY, v BIGINT);
         INSERT INTO t VALUES (1, 10, 1), (2, 20, 2), (3, 30, 5);
         INSERT INTO u VALUES (1, 10), (2, 20), (3, 30);
         BEGIN;
         INSERT INTO t VALUES (4, 40, 7);
         DELETE FROM t WHERE id = 2",
    );
    let sql = "INSERT INTO t VALUES (4, 400, 0), (3, 300, 0), (2, 200, 0) \
               ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v, w = w + 1";
    assert_eq!(db.affected(sql), 3);
    db.exec("INSERT INTO u VALUES (4, 40); DELETE FROM u WHERE id = 2");
    let sql = "INSERT INTO u VALUES (5, 50), (4, 400), (3, 300), (2, 200) ON CONFLICT (id) DO NOTHING";
    assert_eq!(db.affected(sql), 2);
    db.exec("COMMIT");

    assert_eq!(
        db.scan("t", &["id", "v", "w"]),
        at_weight_one(&[vec![1, 10, 1], vec![2, 200, 0], vec![3, 300, 6], vec![4, 400, 8]])
    );
    assert_eq!(
        db.scan("u", &["id", "v"]),
        at_weight_one(&[vec![1, 10], vec![2, 200], vec![3, 30], vec![4, 40], vec![5, 50]])
    );
}

/// A non-key WHERE inside a transaction matches committed and buffered rows
/// alike, each exactly once, and sees the transaction's own earlier updates.
#[test]
fn update_and_delete_in_a_transaction_match_committed_and_buffered_rows() {
    let mut db = Db::boot(2);
    db.exec(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT, s TEXT);
         INSERT INTO t VALUES (1, 1, 'a'), (2, 2, 'b'), (3, 3, 'c');
         BEGIN;
         INSERT INTO t VALUES (4, 4, 'd'), (5, 5, 'e')",
    );
    assert_eq!(db.affected("UPDATE t SET v = v + 10 WHERE v >= 3"), 3);
    assert_eq!(db.affected("DELETE FROM t WHERE v < 2 OR v = 14"), 2);
    assert_eq!(db.affected("UPDATE t SET s = 'z' WHERE v = 15"), 1);
    db.exec("COMMIT");

    assert_eq!(
        db.scan("t", &["id", "v"]),
        at_weight_one(&[vec![2, 2], vec![3, 13], vec![5, 15]])
    );
    for (s, id) in [("b", 2), ("c", 3), ("z", 5)] {
        let sql = format!("SELECT id FROM t WHERE s = '{s}'");
        assert_eq!(db.rows(&sql, &["id"]), [[id, 1]], "{sql}");
    }
}

/// `p ◄ ch` under ON DELETE CASCADE, `p` rows 1 and 2, `ch` rows (10, 1, 0)
/// and (20, 2, 0).
const P_CH: &str = "CREATE TABLE p (id BIGINT PRIMARY KEY, x BIGINT);
     CREATE TABLE ch (id BIGINT PRIMARY KEY, pid BIGINT REFERENCES p(id) ON DELETE CASCADE, v BIGINT);
     INSERT INTO p VALUES (1, 0), (2, 0); INSERT INTO ch VALUES (10, 1, 0), (20, 2, 0)";

/// As in PostgreSQL, a DELETE inside a transaction applies its cascade itself:
/// the next statement reads the child without the rows it took, so an UPDATE
/// of one touches nothing, an upsert or an INSERT of its key inserts, and a
/// SELECT of the child reads the cascade.
#[test]
fn a_delete_in_a_transaction_cascades_before_the_next_statement() {
    let after = |stmt: &str, count: usize, want: &[[i64; 3]]| {
        let mut db = Db::boot(4);
        db.exec(P_CH);
        db.exec("BEGIN");
        assert_eq!(db.affected("DELETE FROM p WHERE id = 1"), 1);
        assert_eq!(db.scan("ch", &["id", "pid", "v"]), [[20, 2, 0, 1]]);
        assert_eq!(db.affected(stmt), count, "{stmt}");
        db.exec("COMMIT");
        let want: Vec<Vec<i64>> = want.iter().map(|r| [&r[..], &[1]].concat()).collect();
        assert_eq!(db.scan("ch", &["id", "pid", "v"]), want, "{stmt}");
        assert_eq!(db.scan("p", &["id"]), [[2, 1]]);
    };
    after("UPDATE ch SET pid = 2 WHERE id = 10", 0, &[[20, 2, 0]]);
    after(
        "INSERT INTO ch VALUES (10, 2, 8) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
        1,
        &[[10, 2, 8], [20, 2, 0]],
    );
    after("INSERT INTO ch VALUES (10, 2, 7)", 1, &[[10, 2, 7], [20, 2, 0]]);
    after("UPDATE ch SET v = v + 1 WHERE pid = 1", 0, &[[20, 2, 0]]);
}

/// A DELETE inside a transaction cascades down every level and round a
/// self-reference, through a non-key referenced column too, each row once —
/// rows the transaction inserted included, rows it already deleted skipped —
/// and outside a transaction the server cascades the same rows.
#[test]
fn a_cascade_in_a_transaction_reaches_every_level_once() {
    const DDL: &str = "CREATE TABLE a (id BIGINT PRIMARY KEY, code BIGINT);
         CREATE UNIQUE INDEX a_code ON a(code);
         CREATE TABLE b (id BIGINT PRIMARY KEY, a_code BIGINT REFERENCES a(code) ON DELETE CASCADE);
         CREATE TABLE c (id BIGINT PRIMARY KEY, b_id BIGINT REFERENCES b(id) ON DELETE CASCADE);
         CREATE TABLE tree (id BIGINT PRIMARY KEY, up BIGINT REFERENCES tree(id) ON DELETE CASCADE,
                            c_id BIGINT REFERENCES c(id) ON DELETE CASCADE);
         INSERT INTO a VALUES (1, 100), (2, 200);
         INSERT INTO b VALUES (10, 100), (11, 100), (20, 200);
         INSERT INTO c VALUES (100, 10), (110, 11), (200, 20);
         INSERT INTO tree VALUES (1, NULL, 100), (2, 1, NULL), (3, 2, NULL), (4, 3, NULL),
                                 (5, 7, NULL), (6, 5, NULL), (7, 6, NULL), (8, NULL, 200)";
    let want = |db: &mut Db| {
        assert_eq!(db.scan("a", &["id"]), [[2, 1]]);
        assert_eq!(db.scan("b", &["id"]), [[20, 1]]);
        assert_eq!(db.scan("c", &["id"]), [[200, 1]]);
        assert_eq!(db.scan("tree", &["id"]), [[8, 1]]);
    };
    for in_txn in [true, false] {
        let mut db = Db::boot(4);
        db.exec(DDL);
        if in_txn {
            db.exec("BEGIN; INSERT INTO c VALUES (111, 11); INSERT INTO tree VALUES (9, 4, 111)");
            db.exec("DELETE FROM c WHERE id = 110");
            assert_eq!(db.affected("DELETE FROM a WHERE id = 1"), 1);
            // A ring: 5 ◄ 6 ◄ 7 ◄ 5.
            assert_eq!(db.affected("DELETE FROM tree WHERE id = 6"), 1);
            want(&mut db);
            db.exec("COMMIT");
        } else {
            db.exec("DELETE FROM a WHERE id = 1");
            db.exec("DELETE FROM tree WHERE id = 6");
        }
        want(&mut db);
    }
}

/// A cascade's reads are a transaction's reads: a row of the child another
/// client changes after the DELETE read it fails the COMMIT as a conflict, and
/// a row another client points at the deleted parent after the read is
/// deleted by the COMMIT.
#[test]
fn a_cascade_in_a_transaction_against_a_concurrent_write() {
    let mut a = Db::boot(4);
    let mut b = a.peer();
    a.exec(P_CH);
    a.exec("BEGIN; DELETE FROM p WHERE id = 1");
    b.exec("UPDATE ch SET v = 5 WHERE id = 10");
    a.refuses("COMMIT", WireStatus::TxnConflict, "conflict");
    assert_eq!(a.scan("ch", &["id", "v"]), [[10, 5, 1], [20, 0, 1]]);

    a.exec("BEGIN; DELETE FROM p WHERE id = 1");
    b.exec("UPDATE ch SET pid = 1 WHERE id = 20");
    assert_eq!(
        a.scan("ch", &["id", "pid"]),
        [[20, 1, 1]],
        "the peer's row, which no cascade read"
    );
    a.exec("COMMIT");
    assert_eq!(a.scan("p", &["id"]), [[2, 1]]);
    assert!(a.scan("ch", &["id"]).is_empty());
}

/// A cascading child another client creates after this client resolved the
/// parent changes the parent's descriptor: the DELETE built from the old one
/// is refused `StaleCatalog`, planned again, and cascades into the new child.
#[test]
fn a_cascade_in_a_transaction_follows_a_child_created_since() {
    let mut a = Db::boot(4);
    let mut b = a.peer();
    a.exec("CREATE TABLE p (id BIGINT PRIMARY KEY, x BIGINT); INSERT INTO p VALUES (1, 0), (2, 0)");
    a.exec("BEGIN");
    assert_eq!(a.scan("p", &["id"]), [[1, 1], [2, 1]]);
    b.exec(
        "CREATE TABLE ch (id BIGINT PRIMARY KEY, pid BIGINT REFERENCES p(id) ON DELETE CASCADE);
         INSERT INTO ch VALUES (10, 1), (20, 2)",
    );
    assert_eq!(a.affected("DELETE FROM p WHERE id = 1"), 1);
    assert_eq!(a.scan("ch", &["id"]), [[20, 1]]);
    a.exec("COMMIT");
    assert_eq!(b.scan("ch", &["id"]), [[20, 1]]);
}

/// An ORDER BY key over a CTE names the CTE's column, whatever the source calls it.
#[test]
fn an_order_by_over_a_cte_names_the_cte_column() {
    let mut db = Db::boot(4);
    db.exec("CREATE TABLE t (id BIGINT PRIMARY KEY, w BIGINT NOT NULL)");
    db.insert("t", &["id", "w"], &[vec![1, 30], vec![2, 20], vec![3, 10]]);
    // x.id is t.w and x.w is t.id. The smallest x.id is 10, on the row whose x.w is 3.
    for sql in [
        "WITH x AS (SELECT w AS id, id AS w FROM t) SELECT w FROM x ORDER BY id LIMIT 1",
        "WITH x AS (SELECT w AS id, id AS w FROM t) SELECT * FROM x ORDER BY x.w DESC LIMIT 1",
    ] {
        assert_eq!(db.rows(sql, &["w"]), at_weight_one(&[vec![3]]), "`{sql}`");
    }
}

/// An ad-hoc read through CTEs returns what the flat query returns.
#[test]
fn a_read_through_ctes_matches_the_flat_query() {
    let mut db = Db::boot(4);
    db.exec("CREATE TABLE t (id BIGINT PRIMARY KEY, g BIGINT NOT NULL, v BIGINT)");
    let rows: Vec<Vec<i64>> = (1..=200).map(|i| vec![i, i % 7, (i * 37) % 101]).collect();
    db.insert("t", &["id", "g", "v"], &rows);
    for (cte, flat, cols) in [
        (
            "WITH x AS (SELECT g, COUNT(*) AS n, SUM(v) AS s FROM t GROUP BY g) SELECT g, n, s FROM x",
            "SELECT g, COUNT(*) AS n, SUM(v) AS s FROM t GROUP BY g",
            vec!["g", "n", "s"],
        ),
        (
            "WITH x AS (SELECT g, SUM(v) AS s FROM t WHERE id > 30 GROUP BY g) SELECT g, s * 2 AS d FROM x WHERE s > 1150",
            "SELECT g, SUM(v) * 2 AS d FROM t WHERE id > 30 GROUP BY g HAVING SUM(v) > 1150",
            vec!["g", "d"],
        ),
        (
            "WITH x AS (SELECT id, v + 1 AS q, g FROM t WHERE g < 5), y AS (SELECT q * 2 AS r, g FROM x WHERE id > 10) SELECT g, SUM(r) AS s FROM y GROUP BY g",
            "SELECT g, SUM((v + 1) * 2) AS s FROM t WHERE g < 5 AND id > 10 GROUP BY g",
            vec!["g", "s"],
        ),
        (
            "WITH x AS (SELECT v AS id, id AS v FROM t) SELECT v FROM x ORDER BY id DESC, v LIMIT 5",
            "SELECT id AS v FROM t ORDER BY t.v DESC, t.id LIMIT 5",
            vec!["v"],
        ),
        (
            "WITH x AS (SELECT 40 + 2 AS a) SELECT a + 1 AS b FROM x",
            "SELECT 43 AS b",
            vec!["b"],
        ),
        (
            "WITH x AS (SELECT * FROM t) SELECT DISTINCT x.g FROM x WHERE x.v > 50",
            "SELECT DISTINCT g FROM t WHERE v > 50",
            vec!["g"],
        ),
        (
            "WITH x AS (SELECT * FROM t) SELECT x.* FROM x WHERE id < 4",
            "SELECT * FROM t WHERE id < 4",
            vec!["id", "g", "v"],
        ),
    ] {
        let (c, f) = (db.rows(cte, &cols), db.rows(flat, &cols));
        assert!(!f.is_empty(), "`{flat}` selects nothing");
        assert_eq!(c, f, "`{cte}`");
    }
}

/// A TRUNCATE planned from descriptors another client's DDL has made stale —
/// a referencing table altered, or dropped — is planned again from the
/// server's, its referencing tables included.
#[test]
fn a_truncate_follows_its_referencing_tables_changed_since() {
    let mut a = Db::boot(1);
    let mut b = a.peer();
    a.exec(
        "CREATE TABLE p (id BIGINT PRIMARY KEY);
         CREATE TABLE ch (id BIGINT PRIMARY KEY, pid BIGINT REFERENCES p(id));
         INSERT INTO p VALUES (1); INSERT INTO ch VALUES (10, 1)",
    );
    b.exec("CREATE TABLE gc (id BIGINT PRIMARY KEY, cid BIGINT REFERENCES ch(id)); INSERT INTO gc VALUES (100, 10)");
    a.exec("TRUNCATE p CASCADE");
    assert!(a.scan("gc", &["id"]).is_empty());
    a.exec("INSERT INTO p VALUES (2)");
    b.exec("DROP TABLE gc; DROP TABLE ch");
    a.exec("TRUNCATE p");
    assert!(a.scan("p", &["id"]).is_empty());
}

/// A group of statements its ROLLBACK closes, one of them refused inside a
/// transaction, fails with that refusal and writes nothing: run statement by
/// statement, it would write what it discards.
#[test]
fn a_rolled_back_group_writes_nothing_when_a_read_is_refused() {
    let mut db = Db::boot(1);
    db.exec("CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT); CREATE VIEW vt AS SELECT id, v FROM t");
    let e = db.try_exec("INSERT INTO t VALUES (1, 10); SELECT * FROM vt; ROLLBACK");
    assert!(e.is_err_and(|e| e.to_string().contains("cannot read view")));
    assert!(!db.client.txn_active());
    assert!(db.scan("t", &["id", "v"]).is_empty());
}

/// A TRUNCATE of more tables than one multi-read carries reads them all.
#[test]
fn a_truncate_of_many_tables_empties_each() {
    let mut db = Db::boot(1);
    let names: Vec<String> = (0..20).map(|i| format!("t{i}")).collect();
    for name in &names {
        db.exec(&format!(
            "CREATE TABLE {name} (id BIGINT PRIMARY KEY); INSERT INTO {name} VALUES (1)"
        ));
    }
    db.exec(&format!("TRUNCATE {}", names.join(", ")));
    for name in &names {
        assert!(db.scan(name, &["id"]).is_empty(), "{name}");
    }
}
