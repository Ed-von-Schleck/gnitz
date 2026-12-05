#![cfg(feature = "integration")]

//! The acceptance suite for a client that mirrors: one `GnitzClient` with a
//! store attached, read through the SQL layer against a live server.
//!
//! A Rust integration test rather than a pytest: it reaches a real server through
//! `gnitz-test-harness` and builds its `ReadSpec`s through `gnitz-sql`, both
//! **dev**-dependencies, so neither enters the crate's dependency graph.
//!
//! `tests/store.rs` beside it covers the store alone, with no server and no
//! client.
//!
//! **No test runs at one worker.** At W=1 there is one slice, so a mirror that
//! mishandled the concatenation of W slices would still pass, and the
//! replicated-vs-keyed routing split collapses to the same thing. Four is the
//! default; the shape cases also run at two, which moves that split rather than
//! removing it.

mod support;

#[path = "benches/mirror.rs"]
mod bench;

use gnitz_core::block_on;
use gnitz_core::{ClientError, GnitzClient, MirrorReads, PollOutcome, PollResult, RelName, Schema, TableDef};
use gnitz_mirror::{Mirror, MirrorConfig};
use gnitz_sql::GnitzSqlError;
use gnitz_test_harness::{ServerHandle, assert_child_ok, run_test_in_child};
use gnitz_wire::WireStatus;
use gnitz_wire::multi_frame::SubId;
use std::time::Duration;
use support::common::{block_copy, has_copy, has_manifest, manifest_inode, unblock_copy};
use support::{Answer, agreement, assert_advanced, canonical, canonical_rows, cost, differential, poll, query, sql};

/// `schema.name`.
fn rel(schema: &str, name: &str) -> RelName {
    RelName::new(schema, name).unwrap()
}

/// Four workers, because that is the only count that exercises the fan-out.
const WORKERS: usize = 4;
/// Feed budget: large enough that nothing in this suite is swept out from under
/// a cursor except where a test means it to be.
const FEED: &str = "8 MB";

/// A test's server plus the two clients it needs: one with a store attached, one
/// that reads the same relations directly for the differential.
struct Fixture {
    server: ServerHandle,
    direct: GnitzClient,
    /// `Option` so a test can close or drop it, releasing the directory.
    mirror: Option<GnitzClient>,
    dir: tempfile::TempDir,
}

/// An opener of the store on `dir`, which must be free when it runs.
fn opener(dir: &str, config: MirrorConfig) -> impl FnOnce() -> Result<Mirror, String> + Send + 'static {
    let dir = dir.to_string();
    move || Mirror::open(&dir, config)
}

/// A client on `target` with a store on `dir` attached.
fn mirroring_client(target: &str, dir: &str) -> GnitzClient {
    mirroring_client_with(target, dir, MirrorConfig::default(), MirrorReads::LastPoll)
}

/// [`mirroring_client`] with a store configured by `config`, read as `reads`.
fn mirroring_client_with(target: &str, dir: &str, config: MirrorConfig, reads: MirrorReads) -> GnitzClient {
    let mut client = GnitzClient::connect(target).unwrap();
    block_on(client.attach_mirror(opener(dir, config), reads)).expect("a fresh client attaches it");
    client
}

/// Create `schema.name` as a view over `body` that keeps a delta feed — the only
/// kind a client can mirror.
fn fed_view(client: &mut GnitzClient, schema: &str, name: &str, body: &str) {
    sql(
        client,
        schema,
        &format!("CREATE VIEW {name} WITH (delta = '{FEED}') AS {body}"),
    );
}

impl Fixture {
    fn start() -> Fixture {
        Fixture::start_with(WORKERS, &[])
    }

    /// At a chosen worker count, with server-side environment of its own — the
    /// harness sets it on the server process alone.
    fn start_with(workers: usize, env: &[(&str, &str)]) -> Fixture {
        let server = ServerHandle::start_with_env(workers, env);
        let dir = tempfile::tempdir().unwrap();
        let mut direct = GnitzClient::connect(server.sock_path()).unwrap();
        seed(&mut direct);
        let mirror = mirroring_client(server.sock_path(), dir.path().to_str().unwrap());
        Fixture {
            server,
            direct,
            mirror: Some(mirror),
            dir,
        }
    }

    fn mirror(&mut self) -> &mut GnitzClient {
        self.mirror.as_mut().unwrap()
    }

    fn base_dir(&self) -> String {
        self.dir.path().to_str().unwrap().to_string()
    }

    /// Replace the connection, keeping the copies — what a host does after the
    /// server it was talking to went away.
    fn reconnect_mirror(&mut self) {
        let target = self.server.sock_path().to_string();
        block_on(self.mirror().reconnect(&target)).expect("reconnect");
    }

    /// Restart the server, and give the direct client a live connection.
    fn restart_server(&mut self) {
        self.server.restart().unwrap();
        self.direct = GnitzClient::connect(self.server.sock_path()).unwrap();
    }

    /// Close the client's store — the exit checkpoint — and release the
    /// directory.
    fn close(&mut self) {
        let mut client = self.mirror.take().expect("a client to close");
        block_on(client.close_mirror()).expect("exit checkpoint");
    }

    /// [`Fixture::close`], then a fresh client on the same directory.
    fn reopen(&mut self) {
        self.close();
        self.open();
    }

    /// [`Fixture::reopen`], the fresh client reading its copies as `reads`.
    fn reopen_reading(&mut self, reads: MirrorReads) {
        self.close();
        self.open_reading(reads);
    }

    /// Open a fresh client on the directory, which must be free: a test models
    /// a crash by dropping the client without closing it, then calls this.
    fn open(&mut self) {
        self.open_reading(MirrorReads::LastPoll);
    }

    /// [`Fixture::open`], the fresh client reading its copies as `reads`.
    fn open_reading(&mut self, reads: MirrorReads) {
        assert!(self.mirror.is_none(), "the directory is still held");
        let dir = self.base_dir();
        let client = mirroring_client_with(self.server.sock_path(), &dir, MirrorConfig::default(), reads);
        self.mirror = Some(client);
    }

    /// Make the named views of `schema` emit the rounds the pushes so far
    /// produced: a read against the server drains its pending ticks. `COUNT(*)`
    /// because only the drain is wanted: it folds server-side and replies with
    /// one row per worker where `SELECT *` ships the view.
    fn tick(&mut self, schema: &str, views: &[impl AsRef<str>]) {
        for v in views {
            let name = v.as_ref();
            let _ = query(&mut self.direct, schema, &format!("SELECT COUNT(*) AS n FROM {name}"));
        }
    }

    /// Carry every push so far into the copies: a poll drains the ticks they
    /// left pending, as a read against the server does.
    fn drain(&mut self) -> Vec<PollOutcome> {
        poll(self.mirror(), Duration::ZERO)
    }

    /// Mirror `schema.name`, and return its id.
    fn mirror_id(&mut self, schema: &str, name: &str) -> u64 {
        block_on(self.mirror().mirror_view(&rel(schema, name)))
            .expect(name)
            .view_id
    }

    /// `m` mirrored delta-fed views of `t`, named `<prefix>0..m`, each selecting
    /// `a, b, v` where `v >= i` — so they differ only in a `WHERE` and a
    /// misdirected reply lands rows that are individually plausible. Each first
    /// registration bootstraps; drained, so every copy holds a round.
    fn many_views(&mut self, prefix: &str, m: usize) -> Vec<(String, u64)> {
        let names: Vec<String> = (0..m).map(|i| format!("{prefix}{i}")).collect();
        for (i, name) in names.iter().enumerate() {
            fed_view(
                &mut self.direct,
                "s",
                name,
                &format!("SELECT a, b, v FROM t WHERE v >= {i}"),
            );
        }
        let views: Vec<(String, u64)> = names
            .into_iter()
            .map(|name| {
                let out = block_on(self.mirror().mirror_view(&rel("s", &name))).expect("mirror");
                assert!(out.result.reseeded(), "{name}: a first registration bootstraps");
                (name, out.view_id)
            })
            .collect();
        self.drain();
        views
    }

    /// Mirror both views of the shared schema, and return their ids. Nearly
    /// every test wants both: the keyed one carries the compound PK, the
    /// replicated one the worker-0 feed.
    fn mirror_both(&mut self) -> (u64, u64) {
        (self.mirror_id("s", "v_keyed"), self.mirror_id("s", "v_repl"))
    }

    /// Run one `SELECT` through the mirroring client.
    fn local(&mut self, sql_text: &str) -> gnitz_core::ZSetBatch {
        query(self.mirror(), "s", sql_text)
    }

    /// [`differential`] for a relation the mirroring client holds a valid copy of.
    fn differential(&mut self, schema: &str, sql_text: &str) -> usize {
        differential(
            self.mirror.as_mut().unwrap(),
            &mut self.direct,
            schema,
            sql_text,
            Answer::Local,
        )
    }

    /// [`differential`] for a relation the mirroring client must delegate.
    fn delegated(&mut self, schema: &str, sql_text: &str) -> usize {
        differential(
            self.mirror.as_mut().unwrap(),
            &mut self.direct,
            schema,
            sql_text,
            Answer::Upstream,
        )
    }
}

/// The schema every test shares.
///
/// `v_keyed` has a **two-column PK**: a single-column `BIGINT` PK makes a wrong
/// PK stride look right. `v_repl` is replicated, so its feed lives on worker 0
/// alone.
fn seed(client: &mut GnitzClient) {
    block_on(client.create_schema("s", false)).unwrap();
    sql(
        client,
        "s",
        "CREATE TABLE t (a BIGINT NOT NULL, b BIGINT NOT NULL, v BIGINT NOT NULL, \
                         f DOUBLE PRECISION NOT NULL, body TEXT NOT NULL, PRIMARY KEY (a, b))",
    );
    sql(
        client,
        "s",
        "CREATE TABLE r (id BIGINT NOT NULL PRIMARY KEY, v BIGINT NOT NULL) WITH (replicated = true)",
    );
    fed_view(client, "s", "v_keyed", "SELECT a, b, v, f, body FROM t WHERE v >= 0");
    fed_view(client, "s", "v_repl", "SELECT id, v FROM r WHERE v > 3");
}

/// Inserts, then an UPDATE and a DELETE over part of the range — so a round
/// carries fresh keys, the retract/insert pair a PK-conflicting insert produces,
/// and pure retractions. Without the last two, the retraction half goes
/// untested: a capture that shipped `+1` with no `-1` passes a row-set check.
fn churn(client: &mut GnitzClient, lo: i64, hi: i64) {
    let rows: Vec<String> = (lo..=hi)
        .map(|i| format!("({}, {}, {}, {}.5, 'body-{i:0>20}')", i, i % 7, i * 3, i))
        .collect();
    sql(client, "s", &format!("INSERT INTO t VALUES {}", rows.join(",")));
    let rrows: Vec<String> = (lo..=hi).map(|i| format!("({i}, {})", i * 2)).collect();
    sql(client, "s", &format!("INSERT INTO r VALUES {}", rrows.join(",")));
    let span = hi - lo + 1;
    sql(
        client,
        "s",
        &format!("UPDATE t SET v = v + 1 WHERE a >= {lo} AND a < {}", lo + span / 3),
    );
    sql(client, "s", &format!("DELETE FROM t WHERE a > {}", hi - span / 4));
    sql(
        client,
        "s",
        &format!("UPDATE r SET v = v + 5 WHERE id < {}", lo + span / 3),
    );
}

/// A view whose feed keeps about one round.
const TINY: &str = "CREATE VIEW v_tiny WITH (delta = '1 KB') AS SELECT a, b, v, body FROM t WHERE v >= 0";

/// Push the workers' retention floor past every cursor of `v_tiny` without
/// polling: a feed keeps its newest round whatever its size, so it takes rounds
/// over the budget, each ticked by a read, to drop the first. Inserts keys from
/// `base` up.
fn expire_tiny(direct: &mut GnitzClient, base: i64) {
    for j in 0..3 {
        let lo = base + j * 400;
        let rows: Vec<String> = (lo..lo + 400)
            .map(|i| format!("({i}, {}, {i}, 0.5, '{i:x>200}')", i % 7))
            .collect();
        sql(direct, "s", &format!("INSERT INTO t VALUES {}", rows.join(",")));
        query(direct, "s", "SELECT a FROM v_tiny WHERE a = 1");
    }
}

/// A stream in the shared schema.
const STREAM: &str = "CREATE TABLE ev (id BIGINT NOT NULL PRIMARY KEY, kind BIGINT NOT NULL, \
                      amount BIGINT NOT NULL) WITH (stream = true)";

// ---------------------------------------------------------------------------
// The differential
// ---------------------------------------------------------------------------

/// Every sink a direct SELECT can land on — the whole-relation read, the
/// bounded/projected rows sink and the aggregate fold — and ordered windows,
/// including `LIMIT … OFFSET` over a tie-heavy sort key where a different
/// tie-break selects different rows.
const MENU: &[&str] = &[
    "SELECT * FROM v_keyed",
    "SELECT a, b, v FROM v_keyed WHERE a = 42",
    "SELECT a, v FROM v_keyed WHERE a > 100 AND a < 140",
    "SELECT b, COUNT(*) AS n, SUM(v) AS total, MIN(a) AS lo, MAX(a) AS hi FROM v_keyed GROUP BY b",
    "SELECT COUNT(*) AS n, SUM(v) AS total FROM v_keyed",
    "SELECT DISTINCT b FROM v_keyed",
    "SELECT b, SUM(v) AS total FROM v_keyed GROUP BY b HAVING SUM(v) > 1000",
    "SELECT * FROM v_repl",
    "SELECT COUNT(*) AS n, SUM(v) AS total FROM v_repl",
    "SELECT a, b, v FROM v_keyed ORDER BY a DESC, b ASC",
    "SELECT a, b, body FROM v_keyed WHERE v > 100 ORDER BY a ASC, b DESC LIMIT 23",
    // `b` is `a % 7`, so the sort key ties in blocks of ~40 rows: which rows the
    // window selects depends on the whole tie-break, not just on `b`.
    "SELECT a, b FROM v_keyed ORDER BY b ASC, a ASC LIMIT 19 OFFSET 31",
    "SELECT a, b FROM v_keyed ORDER BY b DESC, a DESC LIMIT 19 OFFSET 31",
    "SELECT id, v FROM v_repl ORDER BY v DESC, id ASC LIMIT 15 OFFSET 7",
];

/// A mirrored read equals the same read against the server, over the whole
/// [`MENU`], after the bootstrap and after each of two polls that each span
/// several rounds hitting keys the copy already holds: one round's reply is
/// sorted and distinct, a multi-round reply is neither.
///
/// The comparison runs after the ordinary client-side finishing on both sides,
/// which is the point: the local reply is a single-worker reply, and the
/// finishers take it unchanged.
#[test]
fn a_mirrored_read_equals_the_server_read() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 200);
    fx.mirror_both();
    fx.drain();

    for round in 0..3 {
        if round > 0 {
            for step in 1..=3 {
                let lo = round * 40;
                sql(
                    &mut fx.direct,
                    "s",
                    &format!("UPDATE t SET v = v + {step} WHERE a >= {lo} AND a < {}", lo + 25),
                );
            }
            let lo = 161 + round * 40;
            churn(&mut fx.direct, lo, lo + 39);
            fx.drain();
        }
        let compared: usize = MENU.iter().map(|q| fx.differential("s", q)).sum();
        assert!(
            compared > 300,
            "round {round}: the differential compared only {compared} rows"
        );
        assert_floats_close(&mut fx, "SELECT b, SUM(f) AS tf, AVG(f) AS af FROM v_keyed GROUP BY b");
    }
}

/// Assert a float aggregate reads the same groups at the same weights locally and
/// on the server, with each value within reassociation tolerance.
///
/// Float SUM/AVG is order-dependent — addition is non-associative — and the
/// mirror is one partition where the server is W. This is the same divergence
/// the server already has between two worker counts, not a mirror defect.
fn assert_floats_close(fx: &mut Fixture, q: &str) {
    let local = canonical(&fx.local(q));
    let remote = canonical(&query(&mut fx.direct, "s", q));
    assert_eq!(local.len(), remote.len(), "{q}: the same groups");
    for ((lk, lw), (rk, rw)) in local.iter().zip(&remote) {
        assert_eq!((&lk.0, lw), (&rk.0, rw), "{q}: groups line up by key, at exact weights");
        for (lc, rc) in lk.1.iter().zip(&rk.1) {
            let (Some(lb), Some(rb)) = (lc, rc) else {
                assert_eq!(lc, rc, "{q}: a null on one side only");
                continue;
            };
            let (lv, rv) = (f64_of(lb), f64_of(rb));
            assert!(
                (lv - rv).abs() <= 1e-6 * rv.abs().max(1.0),
                "{q}: diverged beyond reassociation: {lv} vs {rv}",
            );
        }
    }
}

fn f64_of(b: &[u8]) -> f64 {
    f64::from_le_bytes(b.try_into().expect("an eight-byte cell"))
}

/// Many views of one table: registration is idempotent, a poll with nothing
/// pushed moves nothing, and one batched poll advances every view weight-exact.
///
/// They differ only in a `WHERE`, so a misdirected position lands rows that are
/// individually plausible: only the weights say otherwise.
#[test]
fn many_views_of_one_table_advance_in_one_poll() {
    const M: usize = 6;
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 120);
    let views = fx.many_views("m", M);
    let cursors = |fx: &mut Fixture| {
        views
            .iter()
            .map(|(_, id)| fx.mirror().cursor_of(*id))
            .collect::<Vec<_>>()
    };
    let settled = cursors(&mut fx);

    for (name, id) in &views {
        let out = block_on(fx.mirror().mirror_view(&rel("s", name))).expect("re-register");
        assert_eq!(out.view_id, *id, "{name}: the same relation keeps its id");
        assert!(!out.result.reseeded(), "{name}: a re-registration resumes");
    }
    let report = poll(fx.mirror(), Duration::ZERO);
    assert_eq!(report.len(), M, "one entry per view: {report:?}");
    assert!(
        !report.iter().any(|o| o.result.reseeded()),
        "an empty poll reseeds nothing"
    );
    assert_eq!(
        cursors(&mut fx),
        settled,
        "neither a re-registration nor an empty poll moves a cursor",
    );

    // A round with retractions in it.
    churn(&mut fx.direct, 121, 240);
    let names: Vec<&str> = views.iter().map(|(n, _)| n.as_str()).collect();
    let report = fx.drain();
    assert_eq!(report.len(), M, "one entry per view: {report:?}");
    assert_advanced(&report);
    let compared: usize = names
        .iter()
        .map(|name| fx.differential("s", &format!("SELECT * FROM {name}")))
        .sum();
    assert!(compared > M * 100, "the comparison covered {compared} rows");
}

// ---------------------------------------------------------------------------
// The round trip
// ---------------------------------------------------------------------------

/// What each mirror call costs in requests — counts, not clocks.
///
/// Mirroring a view is one RESOLVE and one bootstrap read, which leaves the
/// copy subscribed. A mirrored SELECT issues none, and neither does its
/// `EXPLAIN`. A delegated read resolves its relation once, and a poll of both
/// views is one request.
#[test]
fn each_mirror_call_costs_what_it_must() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 40);
    let m = fx.mirror();

    for view in ["v_keyed", "v_repl"] {
        let (_, sent) = cost(m, |m| block_on(m.mirror_view(&rel("s", view))).expect("mirror"));
        assert_eq!(sent, 2, "{view}: one RESOLVE, one bootstrap read");
    }
    let (_, sent) = cost(m, |m| query(m, "s", "SELECT a, b, v FROM v_keyed WHERE a = 7"));
    assert_eq!(sent, 0, "a mirrored SELECT issues no request at all");

    let (plan, sent) = cost(m, |m| query(m, "s", "EXPLAIN SELECT a, b, v FROM v_keyed WHERE a = 7"));
    assert_eq!(sent, 0, "nor does its EXPLAIN");
    let lines = plan_lines(&plan);
    assert!(
        lines.iter().any(|l| l == "read view v_keyed (local copy)"),
        "the plan names the local copy: {lines:?}",
    );

    let (_, sent) = cost(m, |m| query(m, "s", "SELECT a, b, v FROM t WHERE a = 7"));
    assert_eq!(sent, 2, "a delegated read costs one RESOLVE and one read");

    let (_, sent) = cost(m, |m| poll(m, Duration::ZERO));
    assert_eq!(sent, 1, "a poll of both views is one request");
}

/// A `CREATE VIEW` over a mirrored view binds the server's id, not the local
/// registration's. The registration is only as fresh as the last poll, and this
/// statement writes a durable catalog row against it. The view is recreated
/// upstream under a fresh id here; the new view must read that one.
#[test]
fn a_view_created_over_a_mirrored_view_binds_the_servers_id() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 10);
    fx.mirror_both();
    fx.drain();

    // Recreate the mirrored view upstream: same name, fresh id. Nothing tells the
    // mirror, so its registration still binds the retired one.
    sql(&mut fx.direct, "s", "DROP VIEW v_keyed");
    fed_view(
        &mut fx.direct,
        "s",
        "v_keyed",
        "SELECT a, b, v, f, body FROM t WHERE v >= 0",
    );

    // The same statement through both clients. Bound to the retired id, the
    // mirroring client's view would backfill from a relation that no longer
    // exists and come back empty.
    sql(fx.mirror(), "s", "CREATE VIEW over_mirror AS SELECT a, b FROM v_keyed");
    sql(
        &mut fx.direct,
        "s",
        "CREATE VIEW over_direct AS SELECT a, b FROM v_keyed",
    );
    let [got, want] =
        ["over_mirror", "over_direct"].map(|v| canonical(&query(&mut fx.direct, "s", &format!("SELECT * FROM {v}"))));
    assert!(!want.is_empty(), "the comparison needs rows to differ over");
    assert_eq!(got, want, "the new view reads the live v_keyed, not the retired one");
}

// ---------------------------------------------------------------------------
// Refusals
// ---------------------------------------------------------------------------

/// Only a view with a delta feed can be mirrored, only by a client with a store
/// attached, and a store is attached once. Every refusal says why.
#[test]
fn every_refusal_says_why() {
    let mut fx = Fixture::start();
    sql(&mut fx.direct, "s", STREAM);
    sql(&mut fx.direct, "s", "CREATE VIEW plain AS SELECT a, b, v FROM t");
    sql(
        &mut fx.direct,
        "s",
        "CREATE VIEW bounded WITH (capacity = '4 MB') AS SELECT a, b, v FROM t WHERE v > 0",
    );
    for (name, why) in [
        ("t", "is a table; only a view can be mirrored"),
        ("ev", "is a stream; only a view can be mirrored"),
        ("plain", "keeps no delta feed"),
        ("bounded", "is capacity-bounded"),
    ] {
        let e = block_on(fx.mirror().mirror_view(&rel("s", name)))
            .unwrap_err()
            .to_string();
        assert!(e.contains(why), "{name}: {e}");
    }
    assert!(fx.mirror().mirrored_ids().is_empty(), "a refusal registers nothing");

    let mut plain = GnitzClient::connect(fx.server.sock_path()).unwrap();
    let e = block_on(plain.mirror_view(&rel("s", "v_keyed"))).unwrap_err();
    assert!(
        matches!(&e, ClientError::Refused(f) if f.text.contains("mirrors nothing")),
        "a client with no store says so: {e}"
    );

    let second_dir = tempfile::tempdir().unwrap();
    let second_path = second_dir.path().to_str().unwrap();
    let e = block_on(
        fx.mirror()
            .attach_mirror(opener(second_path, MirrorConfig::default()), MirrorReads::LastPoll),
    )
    .unwrap_err()
    .to_string();
    assert!(e.contains("already mirrors"), "{e}");
    assert!(
        !std::path::Path::new(&support::common::root(second_path)).exists(),
        "a refused attach opens nothing"
    );
}

/// A storage fault reaches the host as an error and degrades one copy; the
/// process and the store both live.
///
/// This is the acceptance test for making the engine safe to link, and it drives
/// the `Err` channel — the one that holds in both build profiles. The seam
/// substitutes an `Err` at the engine's own ingest site, so the path runs
/// without a real disk fault.
///
/// In a child process, because a fault seam is read once per process.
#[test]
#[cfg_attr(not(debug_assertions), ignore = "the seam folds away in a release build")]
fn a_storage_fault_does_not_kill_the_host() {
    run_child(
        "storage_fault_child",
        &[("GNITZ_INJECT_INGEST_APPLY_ERROR", "store")],
        "the host must survive a storage fault and see an error",
    );
}

/// Runs only in the child the test above spawns. The armed fault fails every
/// store ingest in this process, so no sibling copy survives here;
/// `tests/store.rs` covers that.
#[test]
fn storage_fault_child() {
    let Some((sock, dir)) = child_target() else { return };
    let mut direct = GnitzClient::connect(&sock).unwrap();
    let mut mirror = mirroring_client(&sock, &dir);
    let err =
        block_on(mirror.mirror_view(&rel("s", "v_keyed"))).expect_err("the armed seam must fail the bootstrap ingest");
    assert!(
        !matches!(err, ClientError::MirrorPoisoned),
        "an ingest fault damages one copy, so it must not poison the store: {err}",
    );
    assert!(!mirror.mirror_poisoned(), "the handle stays usable");

    // The registration outlives the failed bootstrap; the copy behind it does
    // not, so the read is delegated rather than answered off an erased copy.
    let [tid] = mirror.mirrored_ids()[..] else {
        panic!("the failed ingest must leave exactly its own registration behind")
    };
    assert!(
        mirror.cursor_of(tid).is_none(),
        "an erased copy is not answered locally"
    );
    differential(&mut mirror, &mut direct, "s", "SELECT * FROM v_keyed", Answer::Upstream);

    // The store is intact, so it still publishes.
    block_on(mirror.checkpoint_mirror()).expect("a store with one erased copy is still safe to publish");
    // A poll succeeds at the call level, with that view's failure inside.
    let report = poll(&mut mirror, Duration::ZERO);
    assert!(
        matches!(&report[..], [o] if o.view_id == tid && matches!(o.result, PollResult::Failed(_))),
        "the armed seam refuses every re-bootstrap too: {report:?}",
    );
}

// ---------------------------------------------------------------------------
// Persistence and recovery
// ---------------------------------------------------------------------------

/// A reopen resumes each copy from its checkpoint rather than reseeding; two
/// stores on two directories in one process each keep their own; and a close
/// that changes nothing writes nothing, nor does one behind a re-mirror and a
/// poll that moved nothing — a publish renames a fresh inode in, so an
/// unchanged inode is a skipped publish.
#[test]
fn a_reopen_resumes_every_copy_and_a_quiet_close_writes_nothing() {
    let mut fx = Fixture::start();
    let second_dir = tempfile::tempdir().unwrap();
    let second_path = second_dir.path().to_str().unwrap().to_string();
    let mut second = mirroring_client(fx.server.sock_path(), &second_path);

    churn(&mut fx.direct, 1, 80);
    let keyed = fx.mirror_id("s", "v_keyed");
    let repl = block_on(second.mirror_view(&rel("s", "v_repl")))
        .expect("mirror v_repl")
        .view_id;
    churn(&mut fx.direct, 81, 120);
    fx.drain();
    poll(&mut second, Duration::ZERO);
    block_on(fx.mirror().checkpoint_mirror()).expect("checkpoint");
    block_on(second.checkpoint_mirror()).expect("checkpoint the second store");
    let inodes = |base_dir: &str| [manifest_inode(base_dir, keyed), manifest_inode(&second_path, repl)];
    let published = inodes(&fx.base_dir());

    // Both close — the exit checkpoint — with nothing moved since the last one.
    fx.reopen();
    block_on(second.close_mirror()).expect("close the second store");
    assert_eq!(
        inodes(&fx.base_dir()),
        published,
        "closing a store whose copies did not move must write nothing",
    );
    block_on(second.attach_mirror(opener(&second_path, MirrorConfig::default()), MirrorReads::LastPoll))
        .expect("a later attach on the same connection is legal");

    for (client, view, id) in [(fx.mirror(), "v_keyed", keyed), (&mut second, "v_repl", repl)] {
        let out = block_on(client.mirror_view(&rel("s", view))).expect("re-mirror");
        assert_eq!(out.view_id, id, "{view}: the reopen lands on the same id");
        assert!(
            !out.result.reseeded(),
            "{view} was checkpointed and must resume, not bootstrap"
        );
    }
    fx.differential("s", "SELECT * FROM v_keyed");
    differential(&mut second, &mut fx.direct, "s", "SELECT * FROM v_repl", Answer::Local);

    // The re-mirror moved each cursor to the round it read through. With no
    // write to the server since, a registration that already stands and a poll
    // that carries nothing leave the stores as that checkpoint published them.
    block_on(fx.mirror().checkpoint_mirror()).expect("checkpoint");
    block_on(second.checkpoint_mirror()).expect("checkpoint the second store");
    let published = inodes(&fx.base_dir());
    for (client, view) in [(fx.mirror(), "v_keyed"), (&mut second, "v_repl")] {
        let out = block_on(client.mirror_view(&rel("s", view))).expect("mirror it again");
        assert!(matches!(out.result, PollResult::Advanced), "{view}: {:?}", out.result);
        let report = poll(client, Duration::ZERO);
        assert!(
            matches!(&report[..], [o] if matches!(o.result, PollResult::Advanced)),
            "{view}: {report:?}"
        );
    }
    fx.close();
    block_on(second.close_mirror()).expect("close the second store");
    assert_eq!(
        inodes(&fx.base_dir()),
        published,
        "a registration that stands and a poll that carries nothing must write nothing",
    );
}

/// A client dropped without a close forfeits the rounds since its last
/// checkpoint and nothing else: the reopened copies resume at that checkpoint's
/// cursor rather than bootstrapping, and the feed delivers the forfeited rounds
/// once — a second application leaves the row set identical and doubles them.
#[test]
fn a_dropped_client_resumes_at_its_last_checkpoint() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 60);
    let (keyed, _) = fx.mirror_both();
    fx.drain();
    block_on(fx.mirror().checkpoint_mirror()).expect("checkpoint");
    let published = fx.mirror().cursor_of(keyed).expect("a checkpointed round");
    churn(&mut fx.direct, 61, 120);
    fx.drain();
    assert!(
        fx.mirror().cursor_of(keyed).is_some_and(|c| c.tick > published.tick),
        "rounds past the checkpoint, for the drop to forfeit",
    );

    fx.mirror = None;
    fx.open();
    for view in ["v_keyed", "v_repl"] {
        let out = block_on(fx.mirror().mirror_view(&rel("s", view))).expect("re-mirror");
        assert!(
            !out.result.reseeded(),
            "{view}: the feed still covers the forfeited rounds"
        );
        fx.differential("s", &format!("SELECT * FROM {view}"));
    }
}

/// A failed exit checkpoint is `close_mirror`'s own result, and the store is
/// released all the same.
#[test]
fn a_failed_exit_checkpoint_is_reported_and_releases_the_store() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 40);
    let (keyed, _) = fx.mirror_both();
    let dir = fx.base_dir();

    block_copy(&dir, keyed);
    let err = block_on(fx.mirror().close_mirror()).expect_err("a checkpoint into a blocked copy");
    assert!(matches!(err, ClientError::Mirror(_)), "{err}");
    unblock_copy(&dir, keyed);
    block_on(
        fx.mirror()
            .attach_mirror(opener(&dir, MirrorConfig::default()), MirrorReads::LastPoll),
    )
    .expect("the failed close released the directory and the client's slot");
}

/// A copy answers at its last polled round, so a write through the mirroring
/// client itself is not read back until a poll carries it, and one poll, a
/// single request, carries it.
#[test]
fn a_mirrored_read_does_not_see_this_clients_own_write_before_a_poll() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 40);
    fx.mirror_both();
    fx.drain();
    let q = "SELECT * FROM v_keyed";
    let before = canonical(&fx.local(q));

    sql(fx.mirror(), "s", "INSERT INTO t VALUES (1000, 1, 5, 0.5, 'late')");
    let (unmoved, sent) = cost(fx.mirror(), |m| query(m, "s", q));
    assert_eq!(sent, 0, "the read is still answered off the copy");
    assert_eq!(canonical(&unmoved), before, "at the round the copy was last polled to");

    let (report, sent) = cost(fx.mirror(), |m| poll(m, Duration::ZERO));
    assert_eq!(sent, 1, "one request, and none of them a read of the view");
    assert_advanced(&report);
    assert_eq!(
        canonical(&fx.local(q)).len(),
        before.len() + 1,
        "the poll carries the write"
    );
    fx.differential("s", q);
}

/// A sync sent ahead of a write is not taken to carry it, though its answer
/// arrives after the write's: the read after it still goes upstream. The sync
/// after it is not held while the copy is behind the write, and from then on
/// the copy answers the read.
#[test]
fn read_your_writes_counts_a_sync_from_when_it_was_sent() {
    let mut fx = Fixture::start();
    fx.reopen_reading(MirrorReads::OwnWrites);
    churn(&mut fx.direct, 1, 40);
    fx.mirror_both();
    fx.drain();
    let q = "SELECT * FROM v_keyed";
    let before = fx.differential("s", q);

    let t0 = std::time::Instant::now();
    let sent = fx.mirror().begin_sync(HELD);
    sql(fx.mirror(), "s", "INSERT INTO t VALUES (1000, 1, 5, 0.5, 'late')");
    let synced = block_on(fx.mirror().wait(sent));
    block_on(fx.mirror().finish_sync(synced)).expect("finish the sync");
    assert_eq!(fx.delegated("s", q), before + 1, "the upstream read holds the write");

    assert_advanced(&poll(fx.mirror(), HELD));
    assert!(t0.elapsed() < RELEASED, "neither sync waited out its wait");
    assert_eq!(
        fx.differential("s", q),
        before + 1,
        "answered off the copy, with the write"
    );
}

/// Only a write that may change a copy sends its reads upstream: one to a
/// table the view reads, one to a table a delete cascades from into those,
/// or a DDL. The other copies keep answering.
#[test]
fn read_your_writes_delegates_only_the_views_a_write_may_change() {
    let mut fx = Fixture::start();
    fx.reopen_reading(MirrorReads::OwnWrites);
    churn(&mut fx.direct, 1, 40);
    sql(&mut fx.direct, "s", "CREATE TABLE parent (id BIGINT PRIMARY KEY)");
    sql(
        &mut fx.direct,
        "s",
        "CREATE TABLE child (id BIGINT PRIMARY KEY, parent_id BIGINT NOT NULL \
         REFERENCES parent(id) ON DELETE CASCADE)",
    );
    sql(&mut fx.direct, "s", "INSERT INTO parent VALUES (1), (2)");
    sql(&mut fx.direct, "s", "INSERT INTO child VALUES (10, 1), (20, 2)");
    fed_view(&mut fx.direct, "s", "v_child", "SELECT id, parent_id FROM child");
    fx.mirror_both();
    fx.mirror_id("s", "v_child");
    fx.drain();
    let (keyed, repl, child) = ("SELECT * FROM v_keyed", "SELECT * FROM v_repl", "SELECT * FROM v_child");
    let (k, r) = (fx.differential("s", keyed), fx.differential("s", repl));
    assert_eq!(fx.differential("s", child), 2);

    sql(fx.mirror(), "s", "INSERT INTO t VALUES (1000, 1, 5, 0.5, 'late')");
    assert_eq!(fx.delegated("s", keyed), k + 1, "t is what v_keyed reads");
    assert_eq!(fx.differential("s", repl), r, "v_repl reads r alone");
    assert_eq!(fx.differential("s", child), 2, "v_child reads child alone");
    fx.drain();

    sql(fx.mirror(), "s", "DELETE FROM parent WHERE id = 1");
    assert_eq!(fx.delegated("s", child), 1, "the delete cascades into child");
    assert_eq!(fx.differential("s", keyed), k + 1);
    fx.drain();

    sql(fx.mirror(), "s", "CREATE TABLE unrelated (id BIGINT PRIMARY KEY)");
    assert_eq!(fx.delegated("s", repl), r, "a DDL may change any view");
    assert_eq!(fx.delegated("s", keyed), k + 1);
}

/// Writes are counted per connection: the count a copy held on the replaced
/// connection says nothing of the new one's writes.
#[test]
fn read_your_writes_counts_writes_afresh_on_a_new_connection() {
    let mut fx = Fixture::start();
    fx.reopen_reading(MirrorReads::OwnWrites);
    churn(&mut fx.direct, 1, 40);
    fx.mirror_both();
    let q = "SELECT * FROM v_keyed";
    sql(fx.mirror(), "s", "INSERT INTO t VALUES (1000, 1, 5, 0.5, 'late')");
    assert_advanced(&fx.drain());
    fx.reconnect_mirror();
    fx.drain();
    let before = fx.differential("s", q);

    sql(fx.mirror(), "s", "INSERT INTO t VALUES (1001, 1, 5, 0.5, 'late')");
    assert_eq!(fx.delegated("s", q), before + 1, "the new connection's first write");
}

/// An alias is read off its copy alone, so under read-your-writes a read of
/// one that may not hold this client's write is refused, and is answered off
/// the copy once a poll carries the write.
#[test]
fn read_your_writes_refuses_an_alias_read_until_a_poll_carries_the_write() {
    let mut fx = Fixture::start();
    fx.reopen_reading(MirrorReads::OwnWrites);
    churn(&mut fx.direct, 1, 40);
    let even = "SELECT a, b, v FROM v_keyed WHERE v % 2 = 0";
    fx.alias("even", even);
    let before = fx.kept("even", even);

    sql(fx.mirror(), "s", "INSERT INTO t VALUES (1000, 1, 6, 0.5, 'late')");
    let refused = block_on(gnitz_sql::execute(fx.mirror(), "s", "SELECT * FROM _local.even"))
        .expect_err("the copy does not hold the write");
    assert!(
        matches!(&refused, GnitzSqlError::Client(ClientError::MirrorBehind(name)) if name.name() == "even"),
        "{refused}"
    );

    assert_advanced(&fx.drain());
    assert_eq!(fx.kept("even", even), before + 1);
}

// ---------------------------------------------------------------------------
// A poll that drains, and a poll that waits
// ---------------------------------------------------------------------------

/// Run `statement` against the server from a connection of its own, `after`
/// from now.
fn later(fx: &Fixture, after: Duration, statement: &'static str) -> std::thread::JoinHandle<()> {
    let target = fx.server.sock_path().to_string();
    std::thread::spawn(move || {
        let mut client = GnitzClient::connect(&target).unwrap();
        std::thread::sleep(after);
        sql(&mut client, "s", statement);
    })
}

/// The wait a poll asks for, and the bound on one released early — far enough
/// apart that a loaded machine cannot blur them.
const HELD: Duration = Duration::from_secs(60);
const RELEASED: Duration = Duration::from_secs(20);

/// A waiting poll with nothing to report is held for its wait, and a commit
/// ends it at once.
#[test]
fn a_waiting_poll_is_held_until_a_commit_reaches_a_view() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 40);
    fx.mirror_both();
    fx.drain();

    let wait = Duration::from_millis(300);
    let t0 = std::time::Instant::now();
    let report = poll(fx.mirror(), wait);
    assert!(t0.elapsed() >= wait, "nothing changed, so the reply was held");
    assert_advanced(&report);

    let writer = later(
        &fx,
        Duration::from_millis(200),
        "UPDATE t SET v = v + 100 WHERE a <= 10; INSERT INTO t VALUES (1000, 1, 5, 0.5, 'late')",
    );
    let t0 = std::time::Instant::now();
    poll(fx.mirror(), HELD);
    assert!(t0.elapsed() < RELEASED, "the commit released it, not the wait");
    writer.join().unwrap();
    // The writer's second commit may have missed the poll its first one ended.
    fx.drain();
    assert!(fx.differential("s", "SELECT * FROM v_keyed") > 30);
}

/// A commit to a relation a view reads ends no wait when the view lets none of
/// it through: the poll is held on behind the round that left it nothing, and
/// answered by the next commit a row of which reaches the view.
#[test]
fn a_commit_the_view_filters_out_does_not_end_the_wait() {
    const GAP: Duration = Duration::from_millis(1200);
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 40);
    let (keyed, _) = fx.mirror_both();
    fx.drain();
    let settled = fx.mirror().cursor_of(keyed).expect("a settled copy");

    // `v_keyed` keeps `v >= 0`.
    let target = fx.server.sock_path().to_string();
    let t0 = std::time::Instant::now();
    let writer = std::thread::spawn(move || {
        let mut client = GnitzClient::connect(&target).unwrap();
        std::thread::sleep(Duration::from_millis(200));
        sql(&mut client, "s", "INSERT INTO t VALUES (2000, 1, -5, 0.5, 'filtered')");
        std::thread::sleep(GAP);
        sql(&mut client, "s", "INSERT INTO t VALUES (2001, 1, 5, 0.5, 'kept')");
    });
    poll(fx.mirror(), HELD);
    let took = t0.elapsed();
    writer.join().unwrap();
    assert!(took >= GAP, "the commit the view kept nothing of ended the wait");
    assert!(took < RELEASED, "the commit the view kept a row of released it");
    assert!(fx.differential("s", "SELECT * FROM v_keyed WHERE a >= 2000") > 0);
    let now = fx.mirror().cursor_of(keyed).expect("still a copy");
    assert!(now.tick > settled.tick);
}

/// A subscriber looping on a waiting poll under back-to-back commits is
/// answered no more often than the server's drain gap allows.
#[test]
fn a_waiting_loop_under_back_to_back_commits_is_paced() {
    const COMMITS: usize = 60;
    /// The gap between two drains waiting polls ask for, which this test sets on
    /// its server.
    const GAP_MS: u128 = 10;

    let gap = GAP_MS.to_string();
    let mut fx = Fixture::start_with(WORKERS, &[("GNITZ_PATIENT_TICK_GAP_MS", &gap)]);
    churn(&mut fx.direct, 1, 40);
    fx.mirror_both();
    fx.drain();
    let q = "SELECT * FROM v_keyed";
    let before = canonical(&fx.local(q)).len();

    let target = fx.server.sock_path().to_string();
    let writer = std::thread::spawn(move || {
        let mut client = GnitzClient::connect(&target).unwrap();
        for i in 0..COMMITS {
            sql(
                &mut client,
                "s",
                &format!("INSERT INTO t VALUES ({}, 1, 5, 0.5, 'burst')", 5000 + i),
            );
        }
    });
    let t0 = std::time::Instant::now();
    let mut replies = 0;
    while canonical(&fx.local(q)).len() < before + COMMITS {
        poll(fx.mirror(), HELD);
        replies += 1;
    }
    let elapsed = t0.elapsed().as_millis();
    writer.join().unwrap();
    assert!(
        replies <= elapsed / GAP_MS + 2,
        "{replies} replies in {elapsed} ms: closer together than the gap"
    );
    fx.differential("s", q);
}

/// A view dropped under a waiting poll ends the wait with that view's own
/// failure.
#[test]
fn a_view_dropped_under_a_waiting_poll_ends_the_wait() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 40);
    fx.mirror_both();
    fed_view(&mut fx.direct, "s", "v_doomed", "SELECT a, b, v FROM t WHERE v >= 1");
    let doomed = fx.mirror_id("s", "v_doomed");
    fx.drain();

    let dropper = later(&fx, Duration::from_millis(200), "DROP VIEW v_doomed");
    let t0 = std::time::Instant::now();
    let report = poll(fx.mirror(), HELD);
    assert!(t0.elapsed() < RELEASED, "the drop released it");
    dropper.join().unwrap();
    for o in &report {
        assert_eq!(
            matches!(o.result, PollResult::Failed(_)),
            o.view_id == doomed,
            "only the dropped view fails: {report:?}"
        );
    }
}

/// More views than the server reads at one cut are still one request and one
/// wait.
#[test]
fn a_wait_covers_more_views_than_one_cut_reads() {
    const M: usize = 70;
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 60);
    let views = fx.many_views("w", M);

    // View `i` keeps `v >= i`, so this row reaches every one of them.
    let writer = later(
        &fx,
        Duration::from_millis(200),
        "INSERT INTO t VALUES (3000, 1, 69, 0.5, 'wide')",
    );
    let t0 = std::time::Instant::now();
    let (report, sent) = cost(fx.mirror(), |m| poll(m, HELD));
    assert!(t0.elapsed() < RELEASED, "the commit released it");
    writer.join().unwrap();
    assert_eq!(sent, 1, "{M} views ride one request");
    assert_eq!(report.len(), M, "one entry per view");
    assert_advanced(&report);
    for (name, _) in [&views[0], &views[M - 1]] {
        assert!(fx.differential("s", &format!("SELECT * FROM {name}")) > 20, "{name}");
    }
}

/// A copy's cursor is a round of its own view: a round that reaches only
/// another view moves neither the cursor nor what a checkpoint publishes.
#[test]
fn a_round_of_another_view_moves_no_cursor() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 40);
    let keyed = fx.mirror_id("s", "v_keyed");
    fx.drain();
    block_on(fx.mirror().checkpoint_mirror()).expect("checkpoint");
    let at = fx.mirror().cursor_of(keyed).expect("a settled copy");
    let published = manifest_inode(&fx.base_dir(), keyed);

    // `v_keyed` reads `t` alone; the read of `v_repl` ticks the push to `r`.
    let before = canonical(&query(&mut fx.direct, "s", "SELECT * FROM v_repl"));
    sql(&mut fx.direct, "s", "INSERT INTO r VALUES (9001, 18002), (9002, 18004)");
    let after = canonical(&query(&mut fx.direct, "s", "SELECT * FROM v_repl"));
    assert_ne!(before, after, "a round reached the other view");

    let report = fx.drain();
    assert!(
        matches!(report.as_slice(), [o] if matches!(o.result, PollResult::Advanced)),
        "{report:?}"
    );
    assert_eq!(fx.mirror().cursor_of(keyed), Some(at));
    block_on(fx.mirror().checkpoint_mirror()).expect("checkpoint");
    assert_eq!(
        manifest_inode(&fx.base_dir(), keyed),
        published,
        "a copy that did not move is not published again"
    );
}

/// A waiting sync holds up no request of its connection: one sent behind it
/// is answered while it waits. The next sync ends its hold, and the two are
/// answered in the order they were sent, outside the order of replies.
#[test]
fn a_waiting_sync_holds_up_no_request_and_the_next_sync_ends_it() {
    use gnitz_wire::multi_frame::{DeltaPollItem, encode_delta_poll};
    use gnitz_wire::{ControlHeader, append_frame};
    use std::io::{Read, Write};

    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 40);
    let (keyed, _) = fx.mirror_both();
    fx.drain();
    let whole = gnitz_wire::ReadSpec::all_rows(gnitz_wire::ReadBound::None).encode();
    let from = fx.mirror().cursor_of(keyed);
    assert!(from.is_some(), "a settled copy");
    let desc = block_on(fx.mirror().resolve_relation(&rel("s", "v_keyed"))).expect("resolve");
    let item = DeltaPollItem {
        view: gnitz_wire::Target::from(&*desc),
        from,
        reply_layout: desc.schema.layout().layout_digest(),
        spec: &whole,
    };
    let sync = |wait: Duration| {
        let hdr = ControlHeader::naming(gnitz_wire::ClientVerb::SyncPushed, 0.into(), wait.as_millis() as u64);
        let mut frame = Vec::new();
        // Naming the subscription below: a sync that names none holds none.
        append_frame(
            &mut frame,
            &hdr,
            &gnitz_wire::multi_frame::encode_held([SubId::FIRST]),
            None,
        );
        frame
    };
    let poll = |keep: Option<SubId>| {
        let mut frame = Vec::new();
        encode_delta_poll(&mut frame, &[item], keep);
        frame
    };

    let mut raw = std::os::unix::net::UnixStream::connect(fx.server.sock_path()).unwrap();
    let send = |raw: &mut std::os::unix::net::UnixStream, payload: &[u8]| {
        raw.write_all(&gnitz_wire::frame_len_prefix(payload.len())).unwrap();
        raw.write_all(payload).unwrap();
    };
    let recv = |raw: &mut std::os::unix::net::UnixStream| {
        let mut len = [0u8; gnitz_wire::FRAME_LEN_PREFIX_BYTES];
        raw.read_exact(&mut len).unwrap();
        let mut payload = vec![0u8; u32::from_le_bytes(len) as usize];
        raw.read_exact(&mut payload).unwrap();
        payload
    };
    let next_is_sync = |raw: &mut std::os::unix::net::UnixStream, which: &str| {
        let reply = recv(raw);
        let ctrl = gnitz_wire::peek_control_block(&reply).expect("a control header");
        assert!(ctrl.fault(&reply).is_none(), "{which} is answered, not refused");
        match ctrl.server_lane().expect("a well-formed lane") {
            gnitz_wire::ServerLane::Reply => false,
            gnitz_wire::ServerLane::SyncAnswer => true,
            gnitz_wire::ServerLane::PushedTrain { .. } => panic!("{which}: a quiet view is sent no train"),
        }
    };
    send(&mut raw, &gnitz_wire::HELLO);
    assert_eq!(
        recv(&mut raw),
        gnitz_wire::server_hello(gnitz_wire::AuthStatus::Accepted)
    );
    send(&mut raw, &poll(Some(SubId::FIRST)));
    assert!(!next_is_sync(&mut raw, "the subscribing read"));

    let t0 = std::time::Instant::now();
    send(&mut raw, &sync(HELD));
    send(&mut raw, &poll(None));
    assert!(
        !next_is_sync(&mut raw, "the read behind the sync"),
        "the sync is still held"
    );
    assert!(t0.elapsed() < RELEASED, "the read did not wait with the sync");

    send(&mut raw, &sync(Duration::ZERO));
    assert!(next_is_sync(&mut raw, "the waiting sync"));
    assert!(next_is_sync(&mut raw, "the sync behind it"));
    assert!(t0.elapsed() < RELEASED, "the second sync ended the hold of the first");
}

/// A poll taken in its two halves leaves the client free while the server
/// holds its request: a request made meanwhile is answered and leaves it
/// held, a commit ends the hold, and the second half then reports every view.
#[test]
fn a_held_poll_leaves_its_client_free() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 40);
    let (keyed, repl) = fx.mirror_both();
    fx.drain();

    let t0 = std::time::Instant::now();
    let mut synced = fx.mirror().begin_sync(HELD);
    block_on(fx.mirror().resolve_relation(&rel("s", "t"))).expect("a request beside the held poll");
    assert!(
        t0.elapsed() < RELEASED,
        "the request beside it did not wait with the poll"
    );
    assert!(synced.try_take().is_none(), "the request beside it left the poll held");
    sql(&mut fx.direct, "s", "INSERT INTO t VALUES (3999, 1, 5, 0.5, 'held')");
    let synced = block_on(fx.mirror().wait(synced));
    assert!(t0.elapsed() < RELEASED, "the commit released the poll");
    let report = block_on(fx.mirror().finish_sync(synced))
        .expect("the second half")
        .take()
        .mirrored;
    assert_eq!(report.len(), 2, "one entry per view: {report:?}");
    assert_advanced(&report);

    // A view forgotten between the halves is left out, and the rest go on.
    sql(&mut fx.direct, "s", "INSERT INTO t VALUES (4000, 1, 5, 0.5, 'between')");
    let synced = fx.mirror().begin_sync(Duration::ZERO);
    block_on(fx.mirror().forget_view(repl)).expect("forget");
    let synced = block_on(fx.mirror().wait(synced));
    let report = block_on(fx.mirror().finish_sync(synced))
        .expect("the second half")
        .take()
        .mirrored;
    assert_eq!(report.len(), 1, "{report:?}");
    assert_eq!(report[0].view_id, keyed);
    assert!(fx.differential("s", "SELECT * FROM v_keyed WHERE a >= 4000") > 0);
}

/// A copy of `v_keyed` kept by hand: the bag its delta reads and pushed trains
/// add up to, and the cursor past them.
struct Reader {
    desc: std::sync::Arc<gnitz_core::RelDescriptor>,
    whole: Vec<u8>,
    copy: std::collections::BTreeMap<gnitz_zset_testkit::RowKey, i64>,
    cursor: gnitz_wire::multi_frame::DeltaCursor,
}

impl Reader {
    fn bootstrap(client: &mut GnitzClient) -> Reader {
        let desc = block_on(client.resolve_relation(&rel("s", "v_keyed"))).expect("resolve");
        let whole = gnitz_wire::ReadSpec::all_rows(gnitz_wire::ReadBound::None).encode();
        let (rows, cursor) = block_on(client.delta_read(&*desc, None, &desc.schema, &whole)).expect("bootstrap");
        let copy = canonical(&rows.batch);
        Reader { desc, whole, copy, cursor }
    }

    /// Stay subscribed from the cursor: the read that does it is applied, as
    /// a delta read from there would be.
    fn subscribe(&mut self, client: &mut GnitzClient) -> SubId {
        let from = Some(self.cursor);
        let (sub, rows, cursor) =
            block_on(client.subscribe(&*self.desc, from, &self.desc.schema, &self.whole)).expect("subscribe");
        self.apply((rows, cursor));
        sub
    }

    /// Add one delta to the copy, weights and all; its row count.
    fn apply(&mut self, (rows, cursor): (gnitz_core::ScanReply, gnitz_wire::multi_frame::DeltaCursor)) -> usize {
        let n = rows.batch.len();
        for (row, w) in canonical_rows(&rows.batch) {
            *self.copy.entry(row).or_insert(0) += w;
        }
        self.copy.retain(|_, w| *w != 0);
        self.cursor = cursor;
        n
    }

    /// One sync of `client`, whose one subscription is `sub`, applied.
    fn sync(&mut self, client: &mut GnitzClient, sub: SubId, wait: Duration) -> usize {
        let mut pushed = block_on(client.sync(wait)).expect("sync").pushed;
        assert_eq!(pushed.len(), 1, "one entry per subscription");
        let pushed = pushed.pop().unwrap();
        assert_eq!(pushed.sub, sub);
        self.apply(pushed.result.expect("the subscription is held"))
    }

    /// The copy is the view, weight for weight, and not the empty one.
    fn assert_converged(&self, client: &mut GnitzClient, what: &str) {
        let live = Reader::bootstrap(client).copy;
        assert!(!live.is_empty(), "{what}: an empty view agrees with anything");
        assert_eq!(self.copy, live, "{what}");
    }
}

/// A reader subscribed from its cursor is handed, by each sync, exactly the
/// deltas a delta read would have returned — retractions among them.
#[test]
fn a_sync_hands_a_reader_the_deltas_pushed_for_it() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 40);
    let mut reader = Reader::bootstrap(&mut fx.direct);
    let sub = reader.subscribe(&mut fx.direct);
    assert_eq!(
        reader.sync(&mut fx.direct, sub, Duration::ZERO),
        0,
        "nothing was pushed yet"
    );

    for round in 0..3 {
        churn(&mut fx.direct, 100 * (round + 1), 100 * (round + 1) + 30);
        sql(&mut fx.direct, "s", "UPDATE t SET v = v + 1 WHERE a <= 10");
        let (rows, sent) = cost(&mut fx.direct, |c| reader.sync(c, sub, Duration::ZERO));
        assert!(rows > 0, "round {round}: the sync carries the pushes before it");
        assert_eq!(
            sent, 1,
            "round {round}: one request, and none of them a read of the view"
        );
        reader.assert_converged(&mut fx.direct, &format!("round {round}"));
    }

    // Ended, the subscription is no entry of a sync, and its cursor continues.
    fx.direct.unsubscribe(sub);
    churn(&mut fx.direct, 900, 910);
    assert!(
        block_on(fx.direct.sync(Duration::ZERO))
            .expect("sync")
            .pushed
            .is_empty()
    );
    let (desc, whole) = (reader.desc.clone(), reader.whole.clone());
    let polled = block_on(fx.direct.delta_read(&*desc, Some(reader.cursor), &desc.schema, &whole)).expect("poll");
    assert!(reader.apply(polled) > 0);
    reader.assert_converged(&mut fx.direct, "after a delta read from the subscription's cursor");
}

/// A subscription a sync no longer names is ended at the server by that sync.
/// The queue one connection is pushed through is its subscriptions' together,
/// which is what shows it: a train two subscriptions cannot both be queued
/// fits once one of them is gone.
#[test]
fn a_subscription_a_sync_does_not_name_is_ended_at_the_server() {
    let mut fx = Fixture::start_with(WORKERS, &[("GNITZ_PUSH_QUEUE_BYTES", "4096")]);
    churn(&mut fx.direct, 1, 20);
    // One train of this many rows is more than half the queue and less than
    // all of it.
    let burst = |client: &mut GnitzClient, lo: i64| {
        let rows: Vec<String> = (lo..lo + 24)
            .map(|i| format!("({i}, {}, {}, {i}.5, 'body-{i:0>20}')", i % 7, i * 3))
            .collect();
        sql(client, "s", &format!("INSERT INTO t VALUES {}", rows.join(",")));
    };
    let pushed = |client: &mut GnitzClient| -> Vec<(SubId, Result<usize, String>)> {
        let synced = block_on(client.sync(Duration::ZERO)).expect("sync");
        let entry = |p: gnitz_core::Pushed| {
            (
                p.sub,
                p.result.map(|(rows, _)| rows.batch.len()).map_err(|e| e.to_string()),
            )
        };
        synced.pushed.into_iter().map(entry).collect()
    };

    // Two held: the second's train does not fit behind the first's.
    let first = Reader::bootstrap(&mut fx.direct).subscribe(&mut fx.direct);
    let second = Reader::bootstrap(&mut fx.direct).subscribe(&mut fx.direct);
    assert!(pushed(&mut fx.direct).iter().all(|(_, rows)| *rows == Ok(0)));
    burst(&mut fx.direct, 1000);
    let both = pushed(&mut fx.direct);
    assert!(
        matches!(&both[..], [(a, Ok(rows)), (b, Err(lagged))] if (*a, *b) == (first, second) && *rows > 0 && lagged.contains("fell behind")),
        "{both:?}"
    );

    // One let go of and one held: the sync that leaves the first out ends it,
    // and the same train fits.
    let third = Reader::bootstrap(&mut fx.direct).subscribe(&mut fx.direct);
    fx.direct.unsubscribe(first);
    assert_eq!(pushed(&mut fx.direct), [(third, Ok(0))]);
    burst(&mut fx.direct, 2000);
    let one = pushed(&mut fx.direct);
    assert!(
        matches!(&one[..], [(sub, Ok(rows))] if *sub == third && *rows > 0),
        "{one:?}"
    );
}

/// A mirror and a reader on one connection are brought up to date by one
/// sync, each by the trains of its own subscriptions.
#[test]
fn a_mirror_and_a_reader_share_a_connection() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 40);
    fx.mirror_both();
    fx.drain();
    let mut reader = Reader::bootstrap(fx.mirror());
    let sub = reader.subscribe(fx.mirror());

    for round in 0..4 {
        churn(&mut fx.direct, 100 * (round + 1), 100 * (round + 1) + 30);
        // One sync brings the trains of both.
        assert!(reader.sync(fx.mirror(), sub, Duration::ZERO) > 0, "round {round}");
        reader.assert_converged(&mut fx.direct, &format!("round {round}: the reader"));
        assert!(
            fx.differential("s", "SELECT * FROM v_keyed") > 30,
            "round {round}: the mirror"
        );
    }
}

#[test]
fn a_reconnect_ends_a_readers_subscription() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 40);
    fx.mirror_both();
    let mut reader = Reader::bootstrap(fx.mirror());
    let sub = reader.subscribe(fx.mirror());
    assert_eq!(reader.sync(fx.mirror(), sub, Duration::ZERO), 0);

    fx.reconnect_mirror();
    churn(&mut fx.direct, 100, 130);
    let mut pushed = block_on(fx.mirror().sync(Duration::ZERO)).expect("sync").pushed;
    let ended = pushed.pop().expect("one entry for the subscription");
    assert!(pushed.is_empty() && ended.sub == sub && ended.result.is_err());

    let (desc, whole) = (reader.desc.clone(), reader.whole.clone());
    let polled = block_on(
        fx.mirror()
            .delta_read(&*desc, Some(reader.cursor), &desc.schema, &whole),
    )
    .expect("poll");
    assert!(reader.apply(polled) > 0);
    let again = reader.subscribe(fx.mirror());
    assert_ne!(again, sub, "an id is one subscription's");
    churn(&mut fx.direct, 200, 230);
    assert!(reader.sync(fx.mirror(), again, Duration::ZERO) > 0);
    reader.assert_converged(&mut fx.direct, "after the reconnect");
}

/// A subscription the server refuses is a refused read and nothing else: no
/// sync reports it, and the reader's cursor is untouched.
#[test]
fn a_refused_subscription_is_its_error_alone() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 40);
    let mut reader = Reader::bootstrap(&mut fx.direct);
    let held = reader.subscribe(&mut fx.direct);
    let foreign = gnitz_wire::multi_frame::DeltaCursor {
        tag: reader.cursor.tag ^ 1,
        ..reader.cursor
    };
    let (desc, whole) = (reader.desc.clone(), reader.whole.clone());
    let refused = block_on(fx.direct.subscribe(&*desc, Some(foreign), &desc.schema, &whole));
    let Err(ClientError::Refused(fault)) = refused else {
        panic!("a foreign cursor is refused")
    };
    assert_eq!(fault.status, WireStatus::DeltaExpired);

    churn(&mut fx.direct, 100, 130);
    assert!(
        reader.sync(&mut fx.direct, held, Duration::ZERO) > 0,
        "the one entry is the held subscription's"
    );
    reader.assert_converged(&mut fx.direct, "the held subscription");
}

/// A reader that subscribes with no cursor is bootstrapped and subscribed by
/// one request, and its copy follows the view from there.
#[test]
fn a_subscribe_with_no_cursor_is_one_request() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 40);
    let mut reader = Reader::bootstrap(&mut fx.direct);
    let before = fx.direct.requests_sent();
    let (desc, whole) = (reader.desc.clone(), reader.whole.clone());
    let (sub, rows, cursor) = block_on(fx.direct.subscribe(&*desc, None, &desc.schema, &whole)).expect("subscribe");
    assert_eq!(canonical(&rows.batch), reader.copy, "the view whole");
    reader.cursor = cursor;
    assert_eq!(reader.sync(&mut fx.direct, sub, Duration::ZERO), 0);
    assert_eq!(
        fx.direct.requests_sent() - before,
        2,
        "the read that subscribes, and the sync"
    );

    churn(&mut fx.direct, 100, 130);
    assert!(reader.sync(&mut fx.direct, sub, Duration::ZERO) > 0);
    reader.assert_converged(&mut fx.direct, "from a whole read");
}

/// A whole read over a view its spec keeps nothing of reports no row and is
/// answered with a cursor the feed continues.
#[test]
fn a_whole_read_of_nothing_is_answered_with_a_cursor() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 40);
    let sub = block_on(gnitz_sql::plan_subscription(
        &mut fx.direct,
        "s",
        "SELECT a, v FROM v_keyed WHERE v < -1000000",
    ))
    .expect("a subscription that keeps no row");

    let (rows, cursor) =
        block_on(fx.direct.delta_read(&*sub.upstream, None, &sub.schema, &sub.spec)).expect("a whole read");
    assert_eq!(rows.batch.len(), 0);
    let (rows, next) = block_on(
        fx.direct
            .delta_read(&*sub.upstream, Some(cursor), &sub.schema, &sub.spec),
    )
    .expect("the cursor is the feed's own");
    assert_eq!((rows.batch.len(), next.tag), (0, cursor.tag));
}

/// A server restart ends every feed, so a cursor checkpointed before it carries a
/// tag the new boot does not continue: re-mirroring reseeds each copy under its
/// id, inside the call.
///
/// A view over a stream comes back at the value it would have if the stream had
/// never received a row, and the copy must follow it *there*: one that resumed
/// across the restart would hold rows the server no longer has.
#[test]
fn a_cursor_from_before_a_server_restart_reseeds() {
    let mut fx = Fixture::start();
    sql(&mut fx.direct, "s", STREAM);
    fed_view(
        &mut fx.direct,
        "s",
        "v_stream",
        "SELECT kind, SUM(amount) AS total FROM ev GROUP BY kind",
    );
    let events: Vec<String> = (0..160).map(|i| format!("({i}, {}, {})", i % 5, i + 1)).collect();
    sql(
        &mut fx.direct,
        "s",
        &format!("INSERT INTO ev VALUES {}", events.join(",")),
    );
    churn(&mut fx.direct, 1, 60);
    let (keyed, repl) = fx.mirror_both();
    let stream = fx.mirror_id("s", "v_stream");
    let views = [("v_keyed", keyed), ("v_repl", repl), ("v_stream", stream)];
    fx.drain();
    fx.differential("s", "SELECT * FROM v_stream");

    fx.close();
    fx.restart_server();
    churn(&mut fx.direct, 61, 120);
    fx.open();
    for (name, id) in views {
        let out = block_on(fx.mirror().mirror_view(&rel("s", name))).expect(name);
        assert_eq!(out.view_id, id, "{name}: a restart keeps the id");
        assert!(out.result.reseeded(), "{name}: a foreign tag must reseed, not advance");
    }
    fx.differential("s", "SELECT * FROM v_keyed");
    fx.differential("s", "SELECT * FROM v_repl");
    // Spelled out rather than run through the differential: both sides are empty,
    // which it refuses as a pass that agrees about nothing.
    assert!(
        fx.mirror().cursor_of(stream).is_some(),
        "the stream view's copy answers locally"
    );
    assert!(
        canonical(&fx.local("SELECT * FROM v_stream")).is_empty(),
        "a view over a stream comes back with zero rows, and the copy must follow it there",
    );
}

// ---------------------------------------------------------------------------
// Store shapes
// ---------------------------------------------------------------------------

/// The schema the shape cases seed for themselves.
///
/// `t` and `u` are two base tables where `u.tid` covers only the lower part of
/// `t.id`, so an outer join has unmatched rows and an `EXCEPT` is non-empty. `n`
/// has a nullable payload of every width, `k` a four-column PK carrying negative
/// and mixed-sign values — the OPK sign flip — and `blb` a `BLOB` payload, which
/// only the binary `create_table` API admits: no SQL type maps to it.
///
/// Beside the shared `seed` rather than folded into it: every other test would
/// otherwise carry these relations through every churn.
const SH: &str = "sh";

fn seed_shapes(client: &mut GnitzClient) {
    block_on(client.create_schema(SH, false)).unwrap();
    for table in [
        "t (id BIGINT NOT NULL PRIMARY KEY, v BIGINT NOT NULL, body TEXT NOT NULL)",
        "u (id BIGINT NOT NULL PRIMARY KEY, tid BIGINT NOT NULL, w BIGINT NOT NULL)",
        "n (id BIGINT NOT NULL PRIMARY KEY, i BIGINT, s TEXT, d DOUBLE PRECISION, r REAL)",
        "k (a BIGINT NOT NULL, b INTEGER NOT NULL, c SMALLINT NOT NULL, d BIGINT NOT NULL, \
            v BIGINT NOT NULL, PRIMARY KEY (a, b, c, d))",
    ] {
        sql(client, SH, &format!("CREATE TABLE {table}"));
    }
    let cols = vec![
        gnitz_wire::ColumnDef::new("id", gnitz_wire::TypeCode::I64, false),
        gnitz_wire::ColumnDef::new("b", gnitz_wire::TypeCode::Blob, true),
    ];
    let def = TableDef::new(rel(SH, "blb"), Schema::from_parts(cols, &[0]).unwrap());
    block_on(client.create_table(&def)).expect("a BLOB column is admissible through the binary API");
}

/// Fresh keys in every table: `u` reaching only halfway up `t`'s range, every
/// nullable column of `n` null on one row in three, `k`'s key centred on zero.
fn churn_shapes(client: &mut GnitzClient, lo: i64, hi: i64) {
    let mid = lo + (hi - lo) / 2;
    let insert = |client: &mut GnitzClient, table: &str, rows: Vec<String>| {
        sql(client, SH, &format!("INSERT INTO {table} VALUES {}", rows.join(",")));
    };
    let t = (lo..=hi).map(|i| format!("({i}, {}, 'body-{i:0>20}')", i * 3));
    insert(client, "t", t.collect());
    let u = (lo..=mid).map(|i| format!("({i}, {i}, {})", i * 7));
    insert(client, "u", u.collect());
    let n = (lo..=hi).map(|i| match i % 3 {
        0 => format!("({i}, NULL, NULL, NULL, NULL)"),
        _ => format!("({i}, {}, 'text-{i:0>12}', {i}.25, {i}.5)", i * 3),
    });
    insert(client, "n", n.collect());
    let k = (lo - mid..=hi - mid).map(|i| format!("({i}, {}, {}, {}, {})", -i, i % 7, i * 2, i * 11));
    insert(client, "k", k.collect());

    let rel = block_on(client.resolve_relation(&rel(SH, "blb"))).unwrap();
    let mut batch = gnitz_core::ZSetBatch::new(&rel.schema);
    {
        let mut app = batch.builder();
        for i in lo..=hi {
            app.begin_row(i as u128, 1);
            if i % 4 == 0 {
                app.put_null();
            } else {
                app.put_blob(&vec![(i % 251) as u8; 1 + (i as usize % 17)]);
            }
        }
    }
    block_on(client.push(rel.tid, batch, gnitz_wire::WireConflictMode::Update)).expect("push blobs");
}

/// A round that touches only keys the copies already hold — the retract/insert
/// pair a PK-conflicting update produces, present values turned into nulls, and
/// pure retractions. A poll that covered only fresh keys would never fold a
/// weight onto an existing element.
fn rechurn_shapes(client: &mut GnitzClient, lo: i64, hi: i64) {
    for statement in [
        format!("UPDATE t SET v = v + 7 WHERE id >= {lo} AND id <= {hi}"),
        format!("UPDATE u SET w = w + 11 WHERE id >= {lo} AND id <= {hi}"),
        format!("UPDATE n SET i = NULL, s = NULL WHERE id >= {lo} AND id <= {hi}"),
        format!("UPDATE n SET d = NULL, r = NULL WHERE id > {hi}"),
        "UPDATE k SET v = v - 1 WHERE a < 0".to_string(),
        format!("DELETE FROM t WHERE id = {lo}"),
        format!("DELETE FROM u WHERE id = {}", lo + 1),
        format!("DELETE FROM n WHERE id = {lo}"),
        format!("DELETE FROM k WHERE a = {lo}"),
        format!("DELETE FROM blb WHERE id = {lo}"),
    ] {
        sql(client, SH, &statement);
    }
}

/// The view bodies, each with the reads that reach past its `SELECT *`.
const SHAPE_VIEWS: &[(&str, &str, &[&str])] = &[
    (
        "v_join",
        "SELECT t.id, t.body, u.w FROM t JOIN u ON t.id = u.tid",
        &["SELECT id, w FROM v_join WHERE w > 200"],
    ),
    (
        "v_left",
        "SELECT t.id, t.v, u.w FROM t LEFT JOIN u ON t.id = u.tid",
        &["SELECT id, v, w FROM v_left WHERE w IS NULL"],
    ),
    (
        "v_group",
        "SELECT tid, COUNT(*) AS n, SUM(w) AS total FROM u GROUP BY tid",
        &["SELECT tid, total FROM v_group WHERE total > 200"],
    ),
    (
        // `w` is null-filled by the outer join, so this keys by `_group_pk`.
        "v_group_null",
        "SELECT w, COUNT(*) AS n FROM v_left GROUP BY w",
        &["SELECT w, n FROM v_group_null WHERE n > 1"],
    ),
    (
        "v_except",
        "SELECT id FROM t EXCEPT SELECT tid FROM u",
        &["SELECT id FROM v_except WHERE id > 30"],
    ),
    (
        // A TEXT column is keyed by its hash, so this keys by `_set_pk`.
        "v_distinct",
        "SELECT DISTINCT body FROM t",
        &["SELECT body FROM v_distinct WHERE body > 'body-00000000000000000040'"],
    ),
    (
        // An id `u` covers appears in both arms, so its element carries weight
        // 2: a copy with set semantics would still hold every row.
        "v_bag",
        "SELECT id FROM t UNION ALL SELECT tid FROM u",
        &["SELECT id FROM v_bag WHERE id > 20"],
    ),
    (
        // Over `v_group`, so the copy is fed by a view whose own source is a
        // maintained view rather than a base table.
        "v_chain",
        "SELECT tid, total FROM v_group WHERE total > 100",
        &["SELECT tid FROM v_chain WHERE tid > 20"],
    ),
    (
        "v_null",
        "SELECT id, i, s, d, r FROM n",
        &[
            "SELECT id, i FROM v_null WHERE i IS NULL",
            "SELECT id, s FROM v_null WHERE s IS NULL",
            "SELECT id, d, r FROM v_null WHERE d IS NOT NULL",
        ],
    ),
    (
        "v_blob",
        "SELECT id, b FROM blb",
        &["SELECT id, b FROM v_blob WHERE b IS NULL"],
    ),
    (
        // A point lookup and a range, both across the sign boundary.
        "v_pk",
        "SELECT a, b, c, d, v FROM k",
        &[
            "SELECT a, b, c, d, v FROM v_pk WHERE a = -17 AND b = 17 AND c = -3 AND d = -34",
            "SELECT a, v FROM v_pk WHERE a > -12 AND a < 12",
        ],
    ),
];

/// Every store shape a view body produces, mirrored in one handle, against a
/// server at four workers and at two.
///
/// Each puts a hidden synthetic key (`_join_pk`, `_group_pk`, `_set_pk`), a
/// compound signed key or a nullable payload through local registration,
/// `pk_stride` and the null bitmap, where a wrong shape is silently wrong rather
/// than an error. Two
/// workers is the other split where a mishandled concatenation of per-worker
/// bootstrap trains is real.
#[test]
fn every_view_body_shape_mirrors() {
    for workers in [WORKERS, 2] {
        let mut fx = Fixture::start_with(workers, &[]);
        seed_shapes(&mut fx.direct);
        churn_shapes(&mut fx.direct, 1, 80);
        for (name, body, _) in SHAPE_VIEWS {
            fed_view(&mut fx.direct, SH, name, body);
        }

        let names: Vec<&str> = SHAPE_VIEWS.iter().map(|(n, _, _)| *n).collect();
        for name in &names {
            let out = block_on(fx.mirror().mirror_view(&rel(SH, name))).expect(name);
            assert!(out.result.reseeded(), "{name}: a first registration bootstraps");
        }

        let mut compared = 0;
        for round in 0..3 {
            if round > 0 {
                rechurn_shapes(&mut fx.direct, 2 + round * 10, 40 + round * 10);
            }
            fx.drain();
            for (name, _, reads) in SHAPE_VIEWS {
                compared += fx.differential(SH, &format!("SELECT * FROM {name}"));
                for read in *reads {
                    compared += fx.differential(SH, read);
                }
            }
        }
        assert!(
            compared > 1500,
            "W={workers}: the shape differential compared only {compared} rows"
        );
    }
}

/// A bootstrap and a poll that each span many reply frames, over an
/// all-fixed-width view — every frame's data block a pure region copy, with no
/// heap to relocate — and over long TEXT, where every row points into the
/// batch's string heap and each frame ships a heap compacted to its own rows. A
/// loop that stopped at the first block loses rows silently.
///
/// The views are created over already-populated tables, so this also covers a
/// first bootstrap whose rows all arrived through a `CREATE VIEW` backfill —
/// rows the delta feed never carries.
#[test]
fn a_bootstrap_and_a_poll_span_many_frames() {
    let mut fx = Fixture::start_with(WORKERS, &[("GNITZ_REPLY_FRAME_BUDGET", "16384")]);
    block_on(fx.direct.create_schema("fr", false)).unwrap();
    sql(
        &mut fx.direct,
        "fr",
        "CREATE TABLE w (id BIGINT NOT NULL PRIMARY KEY, a BIGINT NOT NULL, b BIGINT NOT NULL, c BIGINT NOT NULL)",
    );
    sql(
        &mut fx.direct,
        "fr",
        "CREATE TABLE d (id BIGINT NOT NULL PRIMARY KEY, k BIGINT NOT NULL, body TEXT NOT NULL)",
    );
    // Rows per round. 200 bytes of heap per TEXT row, so a round of them is
    // ~1 MB across four workers — ~16× the frame budget on each of them.
    const WIDE: i64 = 20_000;
    const TEXT: i64 = 5_000;
    let fill = |client: &mut GnitzClient, round: i64| {
        for lo in (round * WIDE + 1..=(round + 1) * WIDE).step_by(1_000) {
            let rows: Vec<String> = (lo..lo + 1_000)
                .map(|i| format!("({i}, {}, {}, {})", i * 2, i * 3, i * 5))
                .collect();
            sql(client, "fr", &format!("INSERT INTO w VALUES {}", rows.join(",")));
        }
        for lo in (round * TEXT + 1..=(round + 1) * TEXT).step_by(500) {
            let rows: Vec<String> = (lo..lo + 500)
                .map(|i| format!("({i}, {}, 'row-{i}-{}')", i % 7, "z".repeat(200)))
                .collect();
            sql(client, "fr", &format!("INSERT INTO d VALUES {}", rows.join(",")));
        }
    };
    fill(&mut fx.direct, 0);
    fed_view(&mut fx.direct, "fr", "v_wide", "SELECT id, a, b, c FROM w WHERE a >= 0");
    fed_view(&mut fx.direct, "fr", "v_text", "SELECT id, k, body FROM d WHERE k >= 0");

    let views = [("v_wide", WIDE), ("v_text", TEXT)];
    for (view, _) in views {
        fx.mirror_id("fr", view);
    }
    for round in 1..=2 {
        if round == 2 {
            fill(&mut fx.direct, 1);
        }
        fx.drain();
        for (view, per_round) in views {
            let n = fx.differential("fr", &format!("SELECT * FROM {view}"));
            assert!(
                n as i64 >= per_round * round,
                "{view}: round {round} carried only {n} rows"
            );
        }
    }
}

/// Two schemas in one handle, and forgetting a view out of one.
///
/// A record carries its own schema name and the store enters no schema of its
/// own, so a retraction takes down exactly one view and leaves every other view
/// of that schema readable. Mirrored again — same server id, same layout — the
/// forgotten view bootstraps a fresh copy: the retraction removed the record and
/// the directory, and nothing weaker catches a mistake there, since a view
/// recreated upstream takes a *new* id.
#[test]
fn two_schemas_share_one_handle() {
    let mut fx = Fixture::start();
    seed_shapes(&mut fx.direct);
    churn_shapes(&mut fx.direct, 1, 60);
    churn(&mut fx.direct, 1, 60);
    fed_view(&mut fx.direct, SH, "v_lin", "SELECT id, v, body FROM t WHERE v > 10");
    fed_view(
        &mut fx.direct,
        SH,
        "v_grp",
        "SELECT tid, SUM(w) AS total FROM u GROUP BY tid",
    );

    let (keyed, _) = fx.mirror_both();
    let lin = fx.mirror_id(SH, "v_lin");
    fx.mirror_id(SH, "v_grp");
    fx.drain();
    fx.differential("s", "SELECT * FROM v_keyed");
    fx.differential(SH, "SELECT * FROM v_lin");
    fx.differential(SH, "SELECT * FROM v_grp");

    block_on(fx.mirror().forget_view(lin)).expect("forget v_lin");
    assert!(
        fx.mirror().cursor_of(keyed).is_some(),
        "forgetting one view must not disturb another schema's copy"
    );
    fx.drain();
    fx.differential(SH, "SELECT * FROM v_grp");
    fx.differential("s", "SELECT * FROM v_keyed");
    fx.delegated(SH, "SELECT * FROM v_lin");

    let again = block_on(fx.mirror().mirror_view(&rel(SH, "v_lin"))).expect("re-mirror v_lin");
    assert_eq!(again.view_id, lin, "the same relation comes back under the same id");
    assert!(again.result.reseeded(), "a forgotten copy bootstraps afresh");
    fx.differential(SH, "SELECT * FROM v_lin");
}

/// A view dropped upstream fails its own poll forever, and nothing else stops.
///
/// Both halves come off the returned report — a `Failed` entry at the dropped
/// view's id and an `Advanced` one at the survivor's, with the round the
/// survivor now answers at beside it. The dropped view's copy **keeps answering
/// locally** until it is forgotten: the copy answers as of its last poll and that
/// round is real.
#[test]
fn a_view_dropped_upstream_names_itself_and_stops_nothing_else() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 60);
    let (keyed, repl_id) = fx.mirror_both();
    fx.drain();
    let before_repl = fx.local("SELECT * FROM v_repl");
    let before_keyed = fx.mirror().cursor_of(keyed).expect("a cursor");

    sql(&mut fx.direct, "s", "DROP VIEW v_repl");
    churn(&mut fx.direct, 61, 120);
    let report = fx.drain();
    let dead = report
        .iter()
        .find(|o| o.view_id == repl_id)
        .expect("the dropped view is reported under its own id");
    assert!(
        matches!(&dead.result, PollResult::Failed(e) if e.status() == Some(WireStatus::NotFound)),
        "the dropped view fails as not found: {:?}",
        dead.result,
    );

    let alive = report
        .iter()
        .find(|o| o.view_id == keyed)
        .expect("every view is attempted");
    assert!(matches!(alive.result, PollResult::Advanced));
    assert!(
        alive.cursor.is_some_and(|c| c.tick > before_keyed.tick),
        "the survivor advanced, and the report says to which round",
    );
    assert_eq!(
        alive.cursor,
        fx.mirror().cursor_of(keyed),
        "the reported round is the one the copy answers at",
    );
    fx.differential("s", "SELECT * FROM v_keyed");

    let still = fx.local("SELECT * FROM v_repl");
    assert_eq!(
        canonical(&before_repl),
        canonical(&still),
        "the dropped view's copy answers its last round until it is forgotten",
    );

    block_on(fx.mirror().forget_view(repl_id)).expect("forget the dead registration");
    let report = poll(fx.mirror(), Duration::ZERO);
    assert!(
        matches!(&report[..], [o] if o.view_id == keyed && matches!(o.result, PollResult::Advanced)),
        "only the survivor is reported, and it advances: {report:?}",
    );
}

/// A view recreated upstream under the same name takes a fresh id, and the poll
/// follows it there — re-resolving, retracting the old registration, registering
/// and reseeding the new one — without the host re-registering. A recovery that
/// bootstrapped in place would read a relation that no longer exists.
///
/// Both arms that reach it: a poll on the connection the copy was synced on,
/// and the first poll after a reconnect. Each recreation changes the
/// column set too — the reachable form of a schema change under a live mirror,
/// since `ALTER TABLE` is refused while a dependent view exists.
#[test]
fn a_recreated_view_is_followed_to_its_new_id() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 60);
    let (mut old, repl) = fx.mirror_both();
    fx.drain();

    let rounds: [(i64, &[&str], bool); 2] = [(1, &["a", "b", "v"], false), (2, &["a", "b", "v", "f", "body"], true)];
    for (round, cols, reconnect) in rounds {
        sql(&mut fx.direct, "s", "DROP VIEW v_keyed");
        fed_view(
            &mut fx.direct,
            "s",
            "v_keyed",
            &format!("SELECT {} FROM t WHERE v >= 0", cols.join(", ")),
        );
        churn(&mut fx.direct, 1 + round * 60, 60 + round * 60);
        if reconnect {
            fx.reconnect_mirror();
        }

        let report = poll(fx.mirror(), Duration::ZERO);
        let new = report
            .iter()
            .find(|o| o.view_id != old && o.view_id != repl)
            .unwrap_or_else(|| panic!("round {round}: the recreated view is reported at a fresh id: {report:?}"));
        assert!(new.result.reseeded(), "round {round}: and it reseeded");
        let new = new.view_id;
        assert!(
            !fx.mirror().mirrored_ids().contains(&old),
            "round {round}: the stale id is retracted, not kept beside the new one",
        );
        assert!(fx.mirror().cursor_of(new).is_some());
        assert_eq!(
            fx.local("SELECT * FROM v_keyed").schema().columns().len(),
            cols.len(),
            "round {round}: the copy reads under the new column set",
        );
        fx.drain();
        fx.differential("s", "SELECT * FROM v_keyed");
        fx.differential("s", "SELECT a, v FROM v_keyed WHERE a > 20 AND a < 60");
        old = new;
    }
}

/// A reconnect is refused inside a transaction, keeps every registration, and
/// closes the read gate until the next poll: one request, re-reading nothing
/// on the server the cursors came from.
#[test]
fn a_reconnect_keeps_the_registrations_and_closes_the_read_gate() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 60);
    let (keyed, repl) = fx.mirror_both();
    fx.drain();

    let target = fx.server.sock_path().to_string();
    fx.mirror().txn_begin().expect("begin");
    let refused = block_on(fx.mirror().reconnect(&target)).unwrap_err().to_string();
    assert!(refused.contains("inside a transaction"), "{refused}");
    fx.mirror().txn_rollback().expect("rollback");

    fx.reconnect_mirror();
    let ids: std::collections::BTreeSet<u64> = fx.mirror().mirrored_ids().into_iter().collect();
    assert_eq!(ids, [keyed, repl].into(), "the poll's work list survives a reconnect");
    for tid in [keyed, repl] {
        assert!(
            fx.mirror().cursor_of(tid).is_none(),
            "no copy is confirmed on this connection, so the gate is shut"
        );
    }
    fx.delegated("s", "SELECT * FROM v_keyed");

    churn(&mut fx.direct, 61, 90);
    let (report, sent) = cost(fx.mirror(), |m| poll(m, Duration::ZERO));
    assert_eq!(sent, 1, "every stored cursor rides one request");
    assert_eq!(report.len(), 2);
    // The server continues every cursor, so nothing is re-read.
    assert_advanced(&report);
    assert!(fx.mirror().cursor_of(keyed).is_some() && fx.mirror().cursor_of(repl).is_some());
    fx.differential("s", "SELECT * FROM v_keyed");
    fx.differential("s", "SELECT * FROM v_repl");
}

/// An expired cursor — one the retention sweep has rolled past — is recovered
/// inside the poll.
///
/// The server refuses it with its own status; the handle discards the copy and
/// re-reads it whole, and the host sees a `Reseeded` rather than an error whose
/// advice it has no way to act on.
#[test]
fn an_expired_cursor_reseeds_inside_the_poll() {
    let mut fx = Fixture::start();
    sql(&mut fx.direct, "s", TINY);
    churn(&mut fx.direct, 1, 60);
    let tid = fx.mirror_id("s", "v_tiny");
    fx.drain();

    expire_tiny(&mut fx.direct, 1_000);

    let report = fx.drain();
    assert!(
        report.iter().any(|o| o.view_id == tid && o.result.reseeded()),
        "an expired cursor is recovered by reseeding: {report:?}",
    );
    fx.drain();
    fx.differential("s", "SELECT * FROM v_tiny");
    fx.differential("s", "SELECT a, v FROM v_tiny WHERE a > 1500");
}

// ---------------------------------------------------------------------------
// Upstream DDL
// ---------------------------------------------------------------------------

/// Every DDL bundle **through the mirroring client** that retires a view retires
/// its copy, whatever verb built it — the VIEW_TAB batch the statement pushed is
/// what says so, so no verb carries a teardown of its own.
///
/// The copy and the DDL path share one object, so without it a `SELECT` after a
/// `DROP VIEW` on this same client answers rows off a view it just dropped.
#[test]
fn a_ddl_that_retires_a_view_retires_its_copy() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 40);
    fed_view(&mut fx.direct, "s", "v_drop", "SELECT a, b, v FROM t WHERE v >= 0");
    fed_view(&mut fx.direct, "s", "v_rep", "SELECT a, b, v FROM t WHERE b = 1");
    block_on(fx.direct.create_schema("s2", false)).expect("a second schema");
    sql(
        &mut fx.direct,
        "s2",
        "CREATE TABLE u (id BIGINT NOT NULL PRIMARY KEY, v BIGINT NOT NULL)",
    );
    sql(&mut fx.direct, "s2", "INSERT INTO u VALUES (1, 10), (2, 20), (3, 30)");
    fed_view(&mut fx.direct, "s2", "v_u", "SELECT id, v FROM u WHERE v > 0");

    let replace = format!("CREATE OR REPLACE VIEW v_rep WITH (delta = '{FEED}') AS SELECT a, b, v FROM t WHERE b = 2");
    /// `(schema, view, the DDL that retires it)`.
    type Case<'a> = (&'a str, &'a str, &'a dyn Fn(&mut GnitzClient));
    let cases: [Case; 3] = [
        ("s", "v_drop", &|m| sql(m, "s", "DROP VIEW v_drop")),
        // The retired view's lone `-1` rides the same batch as the replacement's
        // `+1`s, which take a fresh id.
        ("s", "v_rep", &|m| sql(m, "s", &replace)),
        // One `-1` per member view, all in one bundle.
        ("s2", "v_u", &|m| {
            block_on(m.drop_schema(&["s2"], true, false)).expect("drop the schema")
        }),
    ];
    for (schema, view, retire) in cases {
        let tid = fx.mirror_id(schema, view);
        fx.drain();
        assert!(
            fx.mirror().cursor_of(tid).is_some(),
            "{view}: the copy answers before the DDL"
        );
        retire(fx.mirror());
        assert!(fx.mirror().cursor_of(tid).is_none(), "{view}: the copy stops answering");
        assert!(
            !fx.mirror().mirrored_ids().contains(&tid),
            "{view}: and the registration goes with it",
        );
    }
    fx.delegated("s", "SELECT * FROM v_rep");
}

/// A name whose copy answers reads is planned from the copy's descriptor, kept
/// descriptor or not: the read and its EXPLAIN agree, and neither asks the
/// server.
#[test]
fn a_mirrored_name_is_read_off_its_copy_whatever_is_kept() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 60);
    let old = fx.mirror_id("s", "v_keyed");
    fx.drain();

    sql(&mut fx.direct, "s", "DROP VIEW v_keyed");
    fed_view(&mut fx.direct, "s", "v_keyed", "SELECT a, b, v FROM t WHERE b = 3");
    let new = block_on(fx.mirror().resolve_relation(&rel("s", "v_keyed")))
        .expect("resolve")
        .tid;
    assert_ne!(new, old, "the kept descriptor names the recreated view");

    let (_, requests) = cost(fx.mirror(), |c| query(c, "s", "SELECT * FROM v_keyed"));
    assert_eq!(requests, 0, "the copy answers the read");
    let (plan, sent) = cost(fx.mirror(), |m| query(m, "s", "EXPLAIN SELECT * FROM v_keyed"));
    assert_eq!(sent, 0, "nor does its EXPLAIN");
    let lines = plan_lines(&plan);
    assert!(lines.iter().any(|l| l == "read view v_keyed (local copy)"), "{lines:?}");
}

/// A rename **through the mirroring client** renames the copy rather than
/// destroying it.
///
/// A rename keeps the id, the layout and the rows, so the store's registration
/// takes its in-place arm — the same one a rename by *another* client takes
/// (`a_view_renamed_by_another_client_fails_until_its_new_name_is_mirrored`). The same
/// upstream event must not cost a full re-bootstrap merely because this
/// connection is the one that issued it.
#[test]
fn a_rename_through_the_mirroring_client_keeps_the_copy() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 40);
    let tid = fx.mirror_id("s", "v_keyed");
    fx.drain();
    let before = fx.mirror().cursor_of(tid).expect("a round to answer at");

    sql(fx.mirror(), "s", "ALTER TABLE v_keyed RENAME TO v_moved");

    assert_eq!(
        fx.mirror().cursor_of(tid),
        Some(before),
        "the copy survives a rename this client issued, at the feed position it had",
    );
    fx.differential("s", "SELECT * FROM v_moved");
    // The old name is gone rather than answering off the copy.
    assert!(
        block_on(gnitz_sql::execute(fx.mirror(), "s", "SELECT * FROM v_keyed")).is_err(),
        "a renamed view must not keep answering under its old name",
    );

    // The feed continues under the new name — the rename moved the binding, not
    // just the label.
    churn(&mut fx.direct, 41, 80);
    fx.drain();
    assert!(
        fx.mirror().cursor_of(tid).is_some_and(|c| c.tick > before.tick),
        "the copy advances after the rename",
    );
    fx.differential("s", "SELECT * FROM v_moved");
}

/// A rename through a client that has **not** claimed the copy retracts the
/// record instead of binding it.
///
/// After a reopen the store holds every copy a previous session left and this
/// session has registered none of them. Binding one here would mirror a view the
/// host never asked for; leaving it would leave a stale name in the store's
/// record, which a later registration's name scan would match against a
/// different view created under it.
#[test]
fn a_rename_by_a_client_that_never_claimed_the_copy_retracts_the_record() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 40);
    let tid = fx.mirror_id("s", "v_keyed");
    fx.drain();

    fx.reopen();
    assert!(
        !fx.mirror().mirrored_ids().contains(&tid),
        "the new session claimed nothing",
    );
    assert!(
        has_copy(&fx.base_dir(), tid),
        "but the store still holds the replayed copy"
    );

    sql(fx.mirror(), "s", "ALTER TABLE v_keyed RENAME TO v_moved");
    assert!(
        !has_copy(&fx.base_dir(), tid),
        "an unclaimed record is retracted with its directory, not left naming the old name",
    );

    // The freed name is now genuinely free: a new view under it mirrors clean.
    fed_view(&mut fx.direct, "s", "v_keyed", "SELECT a, b, v FROM t WHERE b = 3");
    let fresh = fx.mirror_id("s", "v_keyed");
    assert_ne!(fresh, tid);
    fx.drain();
    fx.differential("s", "SELECT * FROM v_keyed");
}

/// `DROP VIEW v_0; ALTER VIEW v_1 RENAME TO v_0` upstream, with both mirrored:
/// `A`'s registration moves onto `B`, whose copy is live, and `B`'s rounds are
/// applied once — a second application leaves the row set identical and every
/// weight in the overlap doubled.
#[test]
fn a_drop_and_a_rename_into_the_freed_name_report_once_each() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 60);
    let [(_, a), (_, b)] = fx.many_views("v_", 2)[..] else {
        unreachable!()
    };

    // Rounds both copies are behind on, so `B`'s reply carries rows.
    churn(&mut fx.direct, 61, 120);
    sql(&mut fx.direct, "s", "DROP VIEW v_0");
    sql(&mut fx.direct, "s", "ALTER TABLE v_1 RENAME TO v_0");
    let report = fx.drain();
    assert!(
        matches!(&report[..], [o] if o.view_id == b && matches!(o.result, PollResult::Advanced)),
        "one entry per mirrored view, at the id it ended up under, and the \
         survivor advanced rather than being reseeded by the other's recovery: {report:?}",
    );
    assert!(
        !fx.mirror().mirrored_ids().contains(&a),
        "the dropped view's registration moved rather than staying beside it",
    );
    fx.drain();
    fx.differential("s", "SELECT * FROM v_0");
}

/// A view another client renamed fails its poll as not found — nothing resolves
/// under the name it was mirrored as — with its copy still answering at its last
/// round, and mirroring the new name takes that copy up where it stood; and a
/// new view created under the old name is another copy, which leaves the
/// renamed one answering.
#[test]
fn a_view_renamed_by_another_client_fails_until_its_new_name_is_mirrored() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 60);
    let tid = fx.mirror_id("s", "v_keyed");
    fx.drain();
    let before = fx.mirror().cursor_of(tid).expect("a round to answer at");
    let held = fx.local("SELECT * FROM v_keyed");

    sql(&mut fx.direct, "s", "ALTER TABLE v_keyed RENAME TO v_moved");
    churn(&mut fx.direct, 61, 120);
    for _ in 0..2 {
        let report = fx.drain();
        assert!(
            matches!(
                &report[..],
                [o] if o.view_id == tid
                    && o.cursor == Some(before)
                    && matches!(&o.result, PollResult::Failed(e) if e.status() == Some(WireStatus::NotFound))
            ),
            "the old name resolves to nothing: {report:?}",
        );
    }
    assert_eq!(
        canonical(&fx.local("SELECT * FROM v_keyed")),
        canonical(&held),
        "the copy answers its last round under the name it was mirrored as",
    );

    let out = block_on(fx.mirror().mirror_view(&rel("s", "v_moved"))).expect("mirror the new name");
    assert_eq!(out.view_id, tid, "a rename keeps the id");
    assert!(
        matches!(out.result, PollResult::Advanced) && out.cursor.is_some_and(|c| c.tick > before.tick),
        "the copy resumes from its cursor rather than reseeding: {out:?}",
    );
    assert_eq!(
        fx.mirror().mirrored_ids(),
        [tid],
        "one registration, under the new name"
    );
    fx.differential("s", "SELECT * FROM v_moved");

    fed_view(&mut fx.direct, "s", "v_keyed", "SELECT a, b, v FROM t WHERE b = 3");
    let fresh = fx.mirror_id("s", "v_keyed");
    assert_ne!(fresh, tid);
    assert!(
        fx.mirror().cursor_of(tid).is_some(),
        "the renamed view's copy survives a new view under its old name",
    );
    assert!(fx.mirror().cursor_of(fresh).is_some());
    fx.drain();
    fx.differential("s", "SELECT * FROM v_moved");
    fx.differential("s", "SELECT * FROM v_keyed");
}

/// The lines of an `EXPLAIN` reply.
fn plan_lines(plan: &gnitz_core::ZSetBatch) -> Vec<String> {
    canonical_rows(plan)
        .into_iter()
        .filter_map(|((_, cells), _)| Some(String::from_utf8_lossy(cells.first()?.as_ref()?).into_owned()))
        .collect()
}

/// What EXPLAIN's `access:` line says of `q`, read through the mirroring client.
fn access(fx: &mut Fixture, q: &str) -> String {
    let lines = plan_lines(&query(fx.mirror(), "s", &format!("EXPLAIN {q}")));
    let [access] = &lines
        .iter()
        .filter_map(|l| l.strip_prefix("access: "))
        .collect::<Vec<_>>()[..]
    else {
        panic!("one access line: {lines:?}");
    };
    access.to_string()
}

/// An index created on a mirrored view upstream reaches the copy at the next
/// poll, filled from the rows the copy holds, and one dropped leaves it there.
/// One the view already has is filled at the bootstrap.
#[test]
fn an_index_created_upstream_is_used_after_one_poll() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 60);
    let tid = fx.mirror_id("s", "v_keyed");
    fx.drain();
    let q = "SELECT a, v FROM v_keyed WHERE v = 7";
    let unindexed = access(&mut fx, q);

    sql(&mut fx.direct, "s", "CREATE INDEX by_v ON v_keyed(v)");
    let report = fx.drain();
    assert!(
        matches!(&report[..], [o] if o.view_id == tid && matches!(o.result, PollResult::Advanced)),
        "the rows stay; the index is filled from them: {report:?}",
    );
    let indexed = access(&mut fx, q);
    assert!(
        indexed.contains("index") && indexed != unindexed,
        "{unindexed} -> {indexed}"
    );
    fx.differential("s", q);

    sql(&mut fx.direct, "s", "DROP INDEX by_v");
    let report = fx.drain();
    assert!(
        matches!(&report[..], [o] if o.view_id == tid && matches!(o.result, PollResult::Advanced)),
        "{report:?}",
    );
    assert_eq!(access(&mut fx, q), unindexed);
    fx.differential("s", q);

    sql(&mut fx.direct, "s", "CREATE INDEX r_by_v ON v_repl(v)");
    fx.mirror_id("s", "v_repl");
    let q = "SELECT id, v FROM v_repl WHERE v = 60";
    assert_eq!(access(&mut fx, q), "index range on (v)");
    fx.differential("s", q);
}

/// Two views cross-renamed upstream: `v_0 → v_c`, then `v_1 → v_0`. Mirroring
/// the reused name retracts the copy that lost it. Both views share a layout, so
/// the registration at `v_1`'s id takes the rename-in-place arm.
#[test]
fn a_cross_rename_retracts_the_copy_that_lost_its_name() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 60);
    let [(_, a), (_, b)] = fx.many_views("v_", 2)[..] else {
        unreachable!()
    };
    assert!(has_copy(&fx.base_dir(), a), "v_0's copy is on disk");

    sql(&mut fx.direct, "s", "ALTER TABLE v_0 RENAME TO v_c");
    sql(&mut fx.direct, "s", "ALTER TABLE v_1 RENAME TO v_0");

    let out = block_on(fx.mirror().mirror_view(&rel("s", "v_0"))).expect("re-mirror");
    assert_eq!(out.view_id, b, "the reused name now resolves to the other view");
    // The arm under test: `v_1`'s record stood, so its copy kept its cursor and
    // advanced. A reseed here would mean the registration fell through to the
    // arm that always retracted, and the assertions below would prove nothing.
    assert!(
        !out.result.reseeded(),
        "the record at this id stands, so the rename is in place: {:?}",
        out.result
    );
    assert!(
        !fx.mirror().mirrored_ids().contains(&a),
        "the client drops the displaced copy's binding",
    );
    assert!(
        !has_copy(&fx.base_dir(), a),
        "and the displaced copy's directory is gone, not left behind",
    );
    fx.drain();
    fx.differential("s", "SELECT * FROM v_0");
}

// ---------------------------------------------------------------------------
// Poison
// ---------------------------------------------------------------------------

/// A poisoned store refuses a mirrored read rather than answering it, an unheld
/// relation still reads through the same client, and `close_mirror` is the way
/// out.
///
/// In a child because the seam is read once per process. It drives the panic
/// guard end to end: nothing but a panic reaches its arm.
#[test]
#[cfg_attr(not(debug_assertions), ignore = "the seam folds away in a release build")]
fn a_poisoned_store_refuses_the_reads_it_would_answer() {
    run_child(
        "poisoned_read_child",
        &[("GNITZ_INJECT_MIRROR_INGEST_PANIC", "1")],
        "a poisoned copy must refuse its own reads and leave every other one alone",
    );
}

/// Runs only in the child the test above spawns.
#[test]
fn poisoned_read_child() {
    let Some((sock, dir)) = child_target() else { return };
    let mut direct = GnitzClient::connect(&sock).unwrap();
    let mut mirror = mirroring_client(&sock, &dir);
    let tid = block_on(mirror.mirror_view(&rel("s", "v_keyed")))
        .expect("the bootstrap succeeds")
        .view_id;
    assert!(
        mirror.cursor_of(tid).is_some(),
        "the copy is valid before the poll that panics"
    );

    churn(&mut direct, 41, 80);
    let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        block_on(mirror.sync(Duration::ZERO)).map(|s| s.mirrored)
    }));
    assert!(unwound.is_err(), "the armed seam must panic under the store's lock");
    assert!(
        mirror.mirror_poisoned(),
        "the unwind through the store's lock poisons it",
    );

    // The copy is still gated in — cursor and registration both stand — so this
    // is a read the store would otherwise have answered.
    assert!(mirror.cursor_of(tid).is_some());
    let err = block_on(gnitz_sql::execute(&mut mirror, "s", "SELECT * FROM v_keyed"))
        .expect_err("a poisoned copy must refuse the read it would answer");
    assert!(
        matches!(err, GnitzSqlError::Client(ClientError::MirrorPoisoned)),
        "{err}"
    );

    // Mirroring another view is refused before a round trip finds out.
    let (refused, sent) = cost(&mut mirror, |m| block_on(m.mirror_view(&rel("s", "v_repl"))).err());
    assert!(matches!(refused, Some(ClientError::MirrorPoisoned)), "{refused:?}");
    assert_eq!(sent, 0);

    // A sync goes on for the connection and reports each copy failed, without
    // touching the store. The first names none of the copies' subscriptions,
    // which ends them; with no reader subscribed, the next is no request.
    for (round, owed) in [(1, 1), (2, 0)] {
        let (report, sent) = cost(&mut mirror, |m| block_on(m.sync(Duration::ZERO)));
        let report = report.expect("a sync is not the store's").mirrored;
        assert_eq!(sent, owed, "sync {round}");
        assert!(!report.is_empty(), "sync {round}");
        for out in &report {
            assert!(
                matches!(out.result, PollResult::Failed(ClientError::MirrorPoisoned)),
                "sync {round}: {report:?}"
            );
            assert_eq!(out.cursor, None, "sync {round}: {report:?}");
        }
    }

    // A relation the copy does not hold is unaffected: poison must not take
    // every read on the connection down with it.
    differential(&mut mirror, &mut direct, "s", "SELECT * FROM t", Answer::Upstream);

    // A DDL that retires the mirrored view must not fail because the store
    // refuses the teardown: the client-side gate is what stops the copy
    // answering, and everything past it is reclamation.
    block_on(gnitz_sql::execute(&mut mirror, "s", "DROP VIEW v_keyed"))
        .expect("a poisoned store must not fail a DDL that already committed");
    assert!(
        mirror.cursor_of(tid).is_none(),
        "and the copy stops answering all the same"
    );

    // `close_mirror` publishes no checkpoint, releases the directory, and leaves
    // the connection usable — the only recovery a poisoned copy has.
    block_on(mirror.close_mirror()).expect("closing a poisoned store is not an error");
    assert!(
        !has_manifest(&dir, tid),
        "a poisoned store must publish nothing on the way out",
    );
    assert!(!mirror.mirror_poisoned(), "the poison went with the store");
    block_on(mirror.attach_mirror(opener(&dir, MirrorConfig::default()), MirrorReads::LastPoll))
        .expect("a later attach on the same connection is legal");
    let recovered = block_on(mirror.mirror_view(&rel("s", "v_repl"))).expect("and it bootstraps again");
    assert!(recovered.result.reseeded());
}

// ---------------------------------------------------------------------------
// Child-process plumbing
// ---------------------------------------------------------------------------

/// Start a child on `name` against a seeded, churned server and an empty mirror
/// directory, with `envs` on top, and assert it ran and passed.
fn run_child(name: &str, envs: &[(&str, &str)], what: &str) {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 40);
    // The directory is the child's to open.
    fx.mirror = None;
    let dir = fx.base_dir();
    let mut all = vec![
        ("GNITZ_MIRROR_SOCK", fx.server.sock_path()),
        ("GNITZ_MIRROR_DIR", dir.as_str()),
    ];
    all.extend_from_slice(envs);
    let out = run_test_in_child(module_path!(), name, &all);
    assert_child_ok(&out, what);
}

/// What a parent handed this child, or `None` in the parent's own run of the
/// same test — every child test is also collected by the outer `cargo test`.
fn child_target() -> Option<(String, String)> {
    Some((
        std::env::var("GNITZ_MIRROR_SOCK").ok()?,
        std::env::var("GNITZ_MIRROR_DIR").ok()?,
    ))
}

// ---------------------------------------------------------------------------
// Subscriptions
// ---------------------------------------------------------------------------

/// A copy is subscribed once it is read, so every later poll is one request
/// however much it carries; and a subscription whose trains outgrow what the
/// server queues for a connection is ended there, continued by a delta read in
/// the same poll and taken up again.
#[test]
fn a_subscription_that_falls_behind_is_continued_by_a_delta_read() {
    let mut fx = Fixture::start_with(WORKERS, &[("GNITZ_PUSH_QUEUE_BYTES", "4096")]);
    churn(&mut fx.direct, 1, 20);
    fx.mirror_both();
    fx.drain();

    sql(&mut fx.direct, "s", "INSERT INTO t VALUES (5000, 1, 2, 3.5, 'one row')");
    let (report, sent) = cost(fx.mirror(), |m| poll(m, Duration::ZERO));
    assert_eq!(sent, 1, "a train that fits the queue rides the one request");
    assert_advanced(&report);
    fx.differential("s", "SELECT * FROM v_keyed");

    // Far more than the queue holds, in several rounds.
    for lo in [100, 400, 700] {
        churn(&mut fx.direct, lo, lo + 250);
    }
    let (report, sent) = cost(fx.mirror(), |m| poll(m, Duration::ZERO));
    assert!(
        sent > 1,
        "the ended subscriptions were continued by a delta read: {sent} requests"
    );
    // Falling behind is nobody's failure, and nothing is re-read whole.
    assert_advanced(&report);
    assert!(fx.differential("s", "SELECT * FROM v_keyed") > 100);
    fx.differential("s", "SELECT * FROM v_repl");

    sql(&mut fx.direct, "s", "INSERT INTO t VALUES (5001, 1, 2, 3.5, 'one row')");
    let (_, sent) = cost(fx.mirror(), |m| poll(m, Duration::ZERO));
    assert_eq!(sent, 1, "and the copies are subscribed again");
    fx.differential("s", "SELECT * FROM v_keyed");
    fx.differential("s", "SELECT * FROM v_repl");
}

/// Subscribers of one view share its reads and nothing else: each copy equals
/// the view weight for weight, one that joins late catches up from its own
/// cursor, and one that leaves — by forgetting the view, or with its
/// connection — ends nothing for the rest.
#[test]
fn many_subscribers_of_one_view_each_converge() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 40);
    let target = fx.server.sock_path().to_string();
    let dirs: Vec<tempfile::TempDir> = (0..6).map(|_| tempfile::tempdir().unwrap()).collect();
    let join = |dir: &tempfile::TempDir| {
        let mut client = mirroring_client(&target, dir.path().to_str().unwrap());
        block_on(client.mirror_view(&rel("s", "v_keyed"))).expect("mirror");
        client
    };
    let agree = |client: &mut GnitzClient, direct: &mut GnitzClient, what: &str| {
        let (report, sent) = cost(client, |c| poll(c, Duration::ZERO));
        assert_eq!(sent, 1, "{what}: one request");
        assert_advanced(&report);
        let rows = differential(client, direct, "s", "SELECT * FROM v_keyed", Answer::Local);
        assert!(rows > 0, "{what}");
    };

    let mut clients: Vec<GnitzClient> = dirs[..4].iter().map(join).collect();
    for round in 0..4 {
        churn(&mut fx.direct, 100 + round * 50, 130 + round * 50);
        for (i, client) in clients.iter_mut().enumerate() {
            agree(client, &mut fx.direct, &format!("round {round}, subscriber {i}"));
        }
    }

    // One joins from a copy rounds behind the rest; one forgets the view and
    // one goes with its connection.
    let mut late = join(&dirs[4]);
    churn(&mut fx.direct, 400, 430);
    let mut gone = clients.pop().unwrap();
    let view = gone.mirrored_ids()[0];
    block_on(gone.forget_view(view)).expect("forget");
    differential(
        &mut gone,
        &mut fx.direct,
        "s",
        "SELECT * FROM v_keyed",
        Answer::Upstream,
    );
    drop(clients.pop().unwrap());
    churn(&mut fx.direct, 500, 530);
    agree(&mut late, &mut fx.direct, "the late subscriber");
    for (i, client) in clients.iter_mut().enumerate() {
        agree(client, &mut fx.direct, &format!("subscriber {i} after two left"));
    }

    // A wait is released for every subscriber by the one commit.
    let waiters: Vec<_> = clients
        .into_iter()
        .map(|mut client| {
            std::thread::spawn(move || {
                let started = std::time::Instant::now();
                poll(&mut client, Duration::from_secs(60));
                assert!(started.elapsed() < Duration::from_secs(30), "the commit ended the wait");
                client
            })
        })
        .collect();
    std::thread::sleep(Duration::from_millis(200));
    sql(
        &mut fx.direct,
        "s",
        "INSERT INTO t VALUES (6000, 1, 2, 3.5, 'the release')",
    );
    for (i, waiter) in waiters.into_iter().enumerate() {
        let mut client = waiter.join().unwrap();
        let rows = differential(&mut client, &mut fx.direct, "s", "SELECT * FROM v_keyed", Answer::Local);
        assert!(rows > 0, "waiter {i}");
    }
}

// ---------------------------------------------------------------------------
// Aliases: a subscription mirrored as a relation of `_local`
// ---------------------------------------------------------------------------

impl Fixture {
    /// Mirror what `sql_text` keeps of its view as `_local.<alias>`.
    fn alias(&mut self, alias: &str, sql_text: &str) -> PollOutcome {
        block_on(gnitz_sql::mirror_subscription(self.mirror(), "s", alias, sql_text)).expect("mirror the subscription")
    }

    /// `local_sql` over an alias, answered off its copy, against `served_sql`
    /// over the view: [`agreement`].
    fn agree(&mut self, local_sql: &str, served_sql: &str) -> usize {
        agreement(
            self.mirror.as_mut().unwrap(),
            &mut self.direct,
            "s",
            local_sql,
            served_sql,
            Answer::Local,
        )
    }

    /// The whole alias against the `SELECT` it copies.
    fn kept(&mut self, alias: &str, sql_text: &str) -> usize {
        self.agree(&format!("SELECT * FROM _local.{alias}"), sql_text)
    }
}

/// Two aliases of one view are two copies, each of the columns its `SELECT`
/// names and the rows its `WHERE` passes; a read of one plans against those
/// columns, and the view's own name stays an upstream relation, read whole.
#[test]
fn two_aliases_of_one_view_each_keep_what_their_select_keeps() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 200);
    let even = "SELECT a, b, v FROM v_keyed WHERE v % 2 = 0";
    let mine = "SELECT a, b, body FROM v_keyed WHERE a >= 50 AND a < 120";
    let (e, m) = (fx.alias("even", even), fx.alias("mine", mine));
    assert!(
        e.result.reseeded() && m.result.reseeded(),
        "a first registration bootstraps"
    );
    assert_ne!(e.view_id, m.view_id, "two copies of one upstream view");
    fx.kept("even", even);
    fx.kept("mine", mine);
    for (lo, hi) in [(201, 400), (401, 500)] {
        churn(&mut fx.direct, lo, hi);
        sql(&mut fx.direct, "s", "UPDATE t SET v = v + 1 WHERE a >= 50 AND a < 90");
        assert_advanced(&fx.drain());
        fx.kept("even", even);
        fx.kept("mine", mine);
    }

    fx.agree(
        "SELECT a FROM _local.even WHERE v > 300",
        "SELECT a FROM v_keyed WHERE v % 2 = 0 AND v > 300",
    );
    assert!(
        block_on(gnitz_sql::execute(fx.mirror(), "s", "SELECT body FROM _local.even")).is_err(),
        "a column the alias does not keep"
    );
    fx.delegated("s", "SELECT a, b, v, body FROM v_keyed");
}

/// An alias whose `SELECT` leaves out the view's key keeps it hidden, so rows
/// that agree on every selected column stay rows of their own.
#[test]
fn an_alias_that_does_not_select_the_key_keeps_its_rows_apart() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 200);
    let vs = "SELECT v FROM v_keyed WHERE v > 100";
    fx.alias("vs", vs);
    fx.kept("vs", vs);
    churn(&mut fx.direct, 201, 300);
    sql(&mut fx.direct, "s", "UPDATE t SET v = 500 WHERE a > 100 AND a < 150");
    fx.drain();
    fx.kept("vs", vs);
    fx.agree(
        "SELECT v, COUNT(*) AS n FROM _local.vs GROUP BY v",
        "SELECT v, COUNT(*) AS n FROM v_keyed WHERE v > 100 GROUP BY v",
    );
}

/// An alias over an aggregate: groups leave its filter and come back as their
/// totals move.
#[test]
fn an_alias_over_an_aggregate_follows_its_groups_across_the_filter() {
    let mut fx = Fixture::start();
    fed_view(
        &mut fx.direct,
        "s",
        "g",
        "SELECT b, COUNT(*) AS n, SUM(v) AS total FROM t GROUP BY b",
    );
    churn(&mut fx.direct, 1, 300);
    let big = "SELECT b, total FROM g WHERE total > 10000";
    fx.alias("big", big);
    assert_eq!(fx.kept("big", big), 7);
    sql(&mut fx.direct, "s", "UPDATE t SET v = v - 1000 WHERE a < 100 AND b < 3");
    fx.drain();
    assert_eq!(fx.kept("big", big), 4, "three groups left the filter");
    sql(&mut fx.direct, "s", "UPDATE t SET v = v + 2000 WHERE a < 50 AND b = 0");
    fx.drain();
    assert_eq!(fx.kept("big", big), 5, "one came back");
}

/// `_local` is no schema of the server's, and an alias takes only reads.
#[test]
fn an_alias_is_a_local_relation_and_nothing_else() {
    let mut fx = Fixture::start();
    fx.alias("even", "SELECT a, b, v FROM v_keyed WHERE v % 2 = 0");
    for stmt in [
        "CREATE SCHEMA _local",
        "CREATE TABLE _local.even (id BIGINT NOT NULL PRIMARY KEY)",
        "SELECT * FROM _local.even",
    ] {
        assert!(
            block_on(gnitz_sql::execute(&mut fx.direct, "s", stmt)).is_err(),
            "{stmt}: no server holds `_local`"
        );
    }
    for stmt in [
        "INSERT INTO _local.even VALUES (1, 2, 3)",
        "DELETE FROM _local.even WHERE a = 1",
    ] {
        assert!(
            block_on(gnitz_sql::execute(fx.mirror(), "s", stmt)).is_err(),
            "{stmt}: an alias takes only reads"
        );
    }
}

/// An alias keeps each index of its view whose columns it keeps, as a local
/// store over its own rows: under the alias's column numbers, and holding
/// nothing its `WHERE` dropped. One the view had is filled at the bootstrap,
/// one created upstream at the next poll.
#[test]
fn an_alias_keeps_the_indexes_whose_columns_it_keeps() {
    let mut fx = Fixture::start();
    sql(&mut fx.direct, "s", "CREATE INDEX by_b ON v_keyed(b)");
    churn(&mut fx.direct, 1, 2000);
    // `v` leads the SELECT list, so it is not at its upstream column number.
    fx.alias("even", "SELECT v, a, b FROM v_keyed WHERE v % 2 = 0");
    fx.alias("low", "SELECT a, b FROM v_keyed WHERE a < 500");
    assert_eq!(
        access(&mut fx, "SELECT a FROM _local.low WHERE b = 3"),
        "index range on (b)"
    );
    assert_eq!(
        access(&mut fx, "SELECT b FROM _local.low WHERE a = 42 AND b = 0"),
        "pk point lookup"
    );
    let q = "SELECT a FROM _local.even WHERE v = 700";
    assert_eq!(access(&mut fx, q), "full scan");

    sql(&mut fx.direct, "s", "CREATE INDEX by_v ON v_keyed(v)");
    // The rows stay; the index is filled from them.
    assert_advanced(&fx.drain());
    assert_eq!(access(&mut fx, q), "index range on (v)");
    assert!(
        block_on(gnitz_sql::execute(
            fx.mirror(),
            "s",
            "SELECT a FROM _local.even WHERE body = 'x'"
        ))
        .is_err(),
        "a column the alias does not keep"
    );

    let reads = [
        (
            "SELECT a, v FROM _local.even WHERE v = 700",
            "SELECT a, v FROM v_keyed WHERE v = 700",
        ),
        (
            "SELECT a, v FROM _local.even WHERE v >= 900 AND v < 960",
            "SELECT a, v FROM v_keyed WHERE v % 2 = 0 AND v >= 900 AND v < 960",
        ),
        (
            "SELECT a FROM _local.low WHERE b = 3",
            "SELECT a FROM v_keyed WHERE a < 500 AND b = 3",
        ),
    ];
    for (local, served) in reads {
        fx.agree(local, served);
    }
    churn(&mut fx.direct, 2001, 2600);
    sql(&mut fx.direct, "s", "UPDATE t SET v = 700 WHERE a IN (7, 8, 9)");
    sql(&mut fx.direct, "s", "UPDATE t SET v = 701 WHERE a = 200");
    fx.drain();
    for (local, served) in reads {
        fx.agree(local, served);
    }
    assert!(!canonical(&query(&mut fx.direct, "s", "SELECT a FROM v_keyed WHERE v = 701")).is_empty());
    assert!(
        canonical(&fx.local("SELECT a FROM _local.even WHERE v = 701")).is_empty(),
        "an odd v is outside the alias, index and all"
    );
}

/// The same `SELECT` under an alias resumes the copy a reopen finds; another
/// one — other rows or other columns — holds a foreign cursor, and reseeds.
#[test]
fn an_alias_resumes_and_another_select_under_it_reseeds() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 200);
    let first = "SELECT a, b, v FROM v_keyed WHERE v > 100";
    assert!(fx.alias("sub", first).result.reseeded());
    fx.reopen();
    assert!(
        !fx.alias("sub", first).result.reseeded(),
        "the same SELECT resumes its persisted cursor"
    );
    churn(&mut fx.direct, 201, 300);
    fx.reopen();
    for other in [
        "SELECT a, b, v FROM v_keyed WHERE v > 400",
        "SELECT a, b, v, body FROM v_keyed WHERE v > 400",
    ] {
        assert!(
            fx.alias("sub", other).result.reseeded(),
            "{other}: another SELECT's cursor is foreign"
        );
        fx.kept("sub", other);
    }
    assert_eq!(fx.mirror().mirrored_ids().len(), 1, "one alias, one copy");
}

/// An alias holds an id, which a recreated view does not keep, and a plan
/// compiled against the view's schema, which it may not keep either. A poll
/// plans the `SELECT` again from its text; until that succeeds the alias is
/// failed, and its copy answers at the round it reached.
#[test]
fn an_alias_follows_its_view_through_a_drop_and_a_recreate() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 200);
    let even = "SELECT a, b, v FROM v_keyed WHERE v % 2 = 0";
    let id = fx.alias("even", even).view_id;
    let held = canonical(&fx.local("SELECT * FROM _local.even"));

    sql(&mut fx.direct, "s", "DROP VIEW v_keyed");
    for _ in 0..2 {
        let report = fx.drain();
        assert!(
            matches!(&report[..], [o] if o.view_id == id && matches!(o.result, PollResult::Failed(_))),
            "{report:?}"
        );
    }
    assert_eq!(
        canonical(&fx.local("SELECT * FROM _local.even")),
        held,
        "the copy answers at the round it reached"
    );

    fed_view(
        &mut fx.direct,
        "s",
        "v_keyed",
        "SELECT a, b, v, body FROM t WHERE v > 50",
    );
    churn(&mut fx.direct, 201, 300);
    let report = fx.drain();
    assert!(
        matches!(&report[..], [o] if o.view_id == id && o.result.reseeded()),
        "{report:?}"
    );
    fx.kept("even", even);
    churn(&mut fx.direct, 301, 400);
    let report = fx.drain();
    assert!(
        matches!(&report[..], [o] if matches!(o.result, PollResult::Advanced)),
        "{report:?}"
    );
    fx.kept("even", even);

    // Recreated without a column the SELECT names: there is no plan to make.
    sql(&mut fx.direct, "s", "DROP VIEW v_keyed");
    fed_view(&mut fx.direct, "s", "v_keyed", "SELECT a, b, body FROM t WHERE v > 50");
    let report = fx.drain();
    assert!(
        matches!(&report[..], [PollOutcome { result: PollResult::Failed(e), .. }] if e.to_string().contains("'v'")),
        "{report:?}"
    );
}

/// A restarted server continues no cursor an earlier boot handed out: the
/// first poll on the new connection reads an alias whole.
#[test]
fn an_alias_reseeds_after_a_server_restart() {
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 60);
    let even = "SELECT a, b, v FROM v_keyed WHERE v % 2 = 0";
    fx.alias("even", even);
    fx.restart_server();
    fx.reconnect_mirror();
    churn(&mut fx.direct, 61, 120);
    let report = fx.drain();
    assert!(matches!(&report[..], [o] if o.result.reseeded()), "{report:?}");
    fx.kept("even", even);
}

/// A held poll over several copies — aliases of one view and a mirrored view of
/// another table — sleeps through a commit that reaches the view and leaves
/// every copy nothing, and one answer carries whichever copies the next commit
/// reached.
#[test]
fn a_held_poll_sleeps_through_commits_no_copy_keeps_a_row_of() {
    const GAP: Duration = Duration::from_millis(600);
    let mut fx = Fixture::start();
    churn(&mut fx.direct, 1, 60);
    let aliases = [
        ("a7", "SELECT a, b, v FROM v_keyed WHERE a = 7"),
        ("a9", "SELECT a, b, v FROM v_keyed WHERE a = 9"),
        ("big", "SELECT a, b, v FROM v_keyed WHERE v > 100000"),
    ];
    for (alias, sql_text) in aliases {
        fx.alias(alias, sql_text);
    }
    fx.mirror_id("s", "v_repl");

    for (i, last) in [
        "UPDATE t SET v = v + 2 WHERE a = 9",
        "INSERT INTO t VALUES (9000, 1, 200000, 0.5, 'big')",
        "UPDATE r SET v = v + 1 WHERE id = 30",
        "UPDATE t SET v = 300000 WHERE a IN (7, 9)",
        "DELETE FROM t WHERE a = 7",
    ]
    .into_iter()
    .enumerate()
    {
        let target = fx.server.sock_path().to_string();
        let t0 = std::time::Instant::now();
        let writer = std::thread::spawn(move || {
            let mut client = GnitzClient::connect(&target).unwrap();
            // `v_keyed` keeps this row; no copy does.
            sql(
                &mut client,
                "s",
                &format!("INSERT INTO t VALUES ({}, 1, 5, 0.5, 'elsewhere')", 5000 + i),
            );
            std::thread::sleep(GAP);
            sql(&mut client, "s", last);
        });
        let report = poll(fx.mirror(), HELD);
        let took = t0.elapsed();
        writer.join().unwrap();
        assert!(took >= GAP, "{last}: a commit no copy keeps a row of ended the wait");
        assert!(took < RELEASED, "{last}: the commit a copy keeps a row of released it");
        assert_advanced(&report);
        for (alias, sql_text) in aliases {
            let (local, sent) = cost(fx.mirror(), |m| query(m, "s", &format!("SELECT * FROM _local.{alias}")));
            assert_eq!(sent, 0, "{last}: {alias} is answered off its copy");
            assert_eq!(
                canonical(&local),
                canonical(&query(&mut fx.direct, "s", sql_text)),
                "{last}: {alias}"
            );
        }
        fx.differential("s", "SELECT * FROM v_repl");
    }
    assert!(
        canonical(&fx.local("SELECT * FROM _local.a7")).is_empty(),
        "the DELETE emptied a7"
    );
}

// ---------------------------------------------------------------------------
// Store jobs a sync does not live to see end
// ---------------------------------------------------------------------------

mod cut_short {
    use super::*;
    use gnitz_core::{BlockingHost, Host, Interest, Job};
    use std::future::Future;
    use std::os::fd::OwnedFd;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll, Waker};

    /// What a test holds of its client's host: while `defer` is set, the jobs
    /// the client offloaded and nothing has run yet.
    #[derive(Clone, Default)]
    struct Script {
        defer: Arc<AtomicBool>,
        jobs: Arc<Mutex<Vec<Job>>>,
    }

    struct ScriptHost {
        inner: BlockingHost,
        s: Script,
    }

    impl Host for ScriptHost {
        fn attach(&mut self, fd: OwnedFd) -> std::io::Result<()> {
            self.inner.attach(fd)
        }
        fn poll_io(&mut self, want: Interest, cx: &mut Context<'_>) -> Poll<Result<Interest, ClientError>> {
            self.inner.poll_io(want, cx)
        }
        fn spawn(&mut self, job: Job) {
            if self.s.defer.load(Ordering::SeqCst) {
                self.s.jobs.lock().unwrap().push(job);
            } else {
                job()
            }
        }
    }

    fn scripted(target: &str, dir: &str) -> (GnitzClient, Script) {
        let s = Script::default();
        let host = ScriptHost {
            inner: BlockingHost::default(),
            s: s.clone(),
        };
        let mut client = block_on(GnitzClient::connect_with(target, Box::new(host))).unwrap();
        block_on(client.attach_mirror(opener(dir, MirrorConfig::default()), MirrorReads::LastPoll)).unwrap();
        (client, s)
    }

    /// Where [`cut_sync`] cuts a sync at its k-th store job.
    enum Cut {
        /// Drop the sync's future, then run the job.
        Future,
        /// Drop the job, and poll the sync on to its end.
        Job,
    }

    /// Drive `client.sync(ZERO)` with `s` deferring its store jobs, cut at the
    /// k-th as `cut` says. Answers the sync's result, `None` if its future was
    /// dropped, and how many jobs it reached.
    fn cut_sync(
        client: &mut GnitzClient,
        s: &Script,
        k: usize,
        cut: Cut,
    ) -> (Option<Result<gnitz_core::Synced, ClientError>>, usize) {
        s.defer.store(true, Ordering::SeqCst);
        let mut cx = Context::from_waker(Waker::noop());
        let mut ran = 0;
        let mut fut = Box::pin(client.sync(Duration::ZERO));
        let done = loop {
            match fut.as_mut().poll(&mut cx) {
                Poll::Ready(r) => break Some(r),
                Poll::Pending => {
                    let job = s.jobs.lock().unwrap().pop().expect("pending on a job");
                    ran += 1;
                    match cut {
                        _ if ran != k => job(),
                        Cut::Future => {
                            drop(fut);
                            job();
                            break None;
                        }
                        Cut::Job => drop(job),
                    }
                }
            }
        };
        s.defer.store(false, Ordering::SeqCst);
        (done, ran)
    }

    /// Drop a sync's future while its k-th store job is still to run, then run
    /// the job: for every k of a sync that replaces an expired copy.
    #[test]
    fn a_copy_replaced_under_a_dropped_sync_is_reported_reseeded() {
        let mut fx = Fixture::start();
        fx.close();
        sql(&mut fx.direct, "s", TINY);
        churn(&mut fx.direct, 1, 60);
        let mut cuts = 0;
        let mut lost = Vec::new();
        for k in 1..=12usize {
            let dir = tempfile::tempdir().unwrap();
            let (mut client, s) = scripted(fx.server.sock_path(), dir.path().to_str().unwrap());
            let tid = block_on(client.mirror_view(&rel("s", "v_tiny")))
                .expect("mirror")
                .view_id;
            poll(&mut client, Duration::ZERO);
            let before = client.cursor_of(tid).expect("a copy");
            expire_tiny(&mut fx.direct, 100_000 * k as i64);
            let (done, ran) = cut_sync(&mut client, &s, k, Cut::Future);
            let mut reseeded = match done {
                Some(r) => {
                    let r = r
                        .expect("sync")
                        .mirrored
                        .iter()
                        .any(|o| o.view_id == tid && o.result.reseeded());
                    assert!(
                        r,
                        "k={k}: an uncut sync over an expired cursor must reseed (ran {ran} jobs)"
                    );
                    r
                }
                None => {
                    cuts += 1;
                    false
                }
            };
            for _ in 0..3 {
                let outs = poll(&mut client, Duration::ZERO);
                for o in &outs {
                    assert!(!matches!(o.result, PollResult::Failed(_)), "k={k}: {o:?}");
                }
                reseeded |= outs.iter().any(|o| o.view_id == tid && o.result.reseeded());
            }
            let after = client.cursor_of(tid).expect("a copy");
            assert_ne!(before, after);
            if !reseeded {
                lost.push((k, ran));
            }
            differential(&mut client, &mut fx.direct, "s", "SELECT * FROM v_tiny", Answer::Local);
            block_on(client.close_mirror()).unwrap();
        }
        assert!(cuts >= 1, "no future was dropped");
        assert!(
            lost.is_empty(),
            "a copy was replaced and no sync reported it: (k, jobs run) = {lost:?}"
        );
    }

    /// A sync that advances subscribed copies by pushed trains, its k-th store
    /// job dropped by the host: the trains it took are lost, so no subscription
    /// may stand ahead of its copy.
    #[test]
    fn a_dropped_job_under_a_pushed_advance_leaves_no_subscription_ahead() {
        let mut fx = Fixture::start();
        fx.close();
        churn(&mut fx.direct, 1, 60);
        let mut cuts = 0;
        for k in 1..=4usize {
            let dir = tempfile::tempdir().unwrap();
            let (mut client, s) = scripted(fx.server.sock_path(), dir.path().to_str().unwrap());
            block_on(client.mirror_view(&rel("s", "v_keyed"))).expect("mirror");
            block_on(client.mirror_view(&rel("s", "v_repl"))).expect("mirror");
            poll(&mut client, Duration::ZERO);
            let lo = 20_000 * k as i64;
            churn(&mut fx.direct, lo, lo + 40);
            fx.tick("s", &["v_keyed", "v_repl"]);
            let (done, ran) = cut_sync(&mut client, &s, k, Cut::Job);
            if ran >= k {
                cuts += 1;
                assert!(done.is_some_and(|r| r.is_err()), "k={k}: a dropped job is an error");
            }
            churn(&mut fx.direct, lo + 100, lo + 130);
            fx.tick("s", &["v_keyed", "v_repl"]);
            for _ in 0..3 {
                for o in &poll(&mut client, Duration::ZERO) {
                    assert!(!matches!(o.result, PollResult::Failed(_)), "k={k}: {o:?}");
                }
            }
            differential(&mut client, &mut fx.direct, "s", "SELECT * FROM v_keyed", Answer::Local);
            differential(&mut client, &mut fx.direct, "s", "SELECT * FROM v_repl", Answer::Local);
            block_on(client.close_mirror()).unwrap();
        }
        assert!(cuts >= 1, "nothing was cut");
    }

    /// A sync that advances copies by a delta read (no subscription yet), its
    /// k-th store job dropped by the host: the read's blocks are lost, and no
    /// subscription may stand ahead of the copy.
    #[test]
    fn a_dropped_job_under_a_read_keeps_no_subscription() {
        let mut fx = Fixture::start();
        fx.close();
        churn(&mut fx.direct, 1, 60);
        let mut cuts = 0;
        for k in 1..=3usize {
            let dir = tempfile::tempdir().unwrap();
            let (mut client, s) = scripted(fx.server.sock_path(), dir.path().to_str().unwrap());
            block_on(client.mirror_view(&rel("s", "v_keyed"))).expect("mirror");
            block_on(client.mirror_view(&rel("s", "v_repl"))).expect("mirror");
            poll(&mut client, Duration::ZERO);
            let lo = 40_000 * k as i64;
            churn(&mut fx.direct, lo, lo + 40);
            fx.tick("s", &["v_keyed", "v_repl"]);
            // No subscription on the new connection: the sync reads.
            let target = fx.server.sock_path().to_string();
            block_on(client.reconnect(&target)).expect("reconnect");
            let (_, ran) = cut_sync(&mut client, &s, k, Cut::Job);
            if ran >= k {
                cuts += 1;
            }
            churn(&mut fx.direct, lo + 100, lo + 130);
            fx.tick("s", &["v_keyed", "v_repl"]);
            for _ in 0..3 {
                let _ = block_on(client.sync(Duration::ZERO));
            }
            differential(&mut client, &mut fx.direct, "s", "SELECT * FROM v_keyed", Answer::Local);
            differential(&mut client, &mut fx.direct, "s", "SELECT * FROM v_repl", Answer::Local);
            block_on(client.close_mirror()).unwrap();
        }
        assert!(cuts >= 1);
    }
}
