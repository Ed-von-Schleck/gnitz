"""gnitz against reference SQL engines, over generated histories.

Each Hypothesis example is a fresh gnitz server (1-4 workers, sometimes with
the RAM tier, checkpoints and tick coalescing shrunk to their minimum) and a
fresh copy of the same schema in every reference engine. Rules create tables,
streams, indexes and views, write through every path a client has, run
transactions, and restart the server, gracefully or by SIGKILL; `check`
compares every table and view, and `adhoc_read` a plain SELECT. Reading is
a rule of its own, so a tick can carry any number of commits.

With a follower (`DIFFTEST_FOLLOWER=1`) every example also runs one, at a
worker count of its own, and `check` holds it to the references as it holds
the primary, once it has applied every write the primary acknowledged; a
relation reading a stream is left out, since a follower is sent no stream's
rows. Rules restart the follower, and fail over to it: promote it, stop the
primary, and follow the promoted server with a new follower. A sweep's
primary keeps one epoch of its log, so a follower that falls behind reads
the whole database again.

The verdict is Postgres's answer when Postgres runs, else the other references'
agreed one; a reference that disagrees with it is a harness finding, never
gnitz's. Results compare as Z-sets: a view's rows with their weights against
the reference's rows with their multiplicities.
"""

from __future__ import annotations

import functools
import shutil
import time
from collections import Counter
from decimal import Decimal, localcontext
from fractions import Fraction

import gen as G
import gnitz
from _replication import RETAIN, caught_up, follower_of, primary
from _serverproc import SWEEP_ENV, ServerProc
from engines import EngineError, GnitzEngine, norm_row, run_script, runs
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, initialize, precondition, rule, run_state_machine_as_test
from report import STATS, GnitzFinding, HarnessFinding, write_repro
from sqlast import INDEXABLE, Abstain, Relation, Write, output_columns, relations_of

MAX_TABLES = 3
MAX_VIEWS = 8


def guarded(fn):
    """Mark the machine broken when a rule raises, so teardown does not run a
    final check over the wreck and bury the first failure under a second. A
    finding has saved its repro; Hypothesis ending the example (StopTest, a
    BaseException) is no failure."""

    @functools.wraps(fn)
    def wrapper(self, *args, **kwargs):
        try:
            return fn(self, *args, **kwargs)
        except BaseException as e:
            if not self.broken and isinstance(e, Exception):
                self.save_repro(type(e).__name__)
            self.broken = True
            raise

    return wrapper


def _same(a, b) -> bool:
    if a[0] != b[0]:
        return False
    return a[0] == "err" or a[1] == b[1]


def _outcome(r) -> str:
    return r[1] if r[0] == "err" else "ok"


def _show(row) -> str:
    """A normalised row as SQL-ish text: a number exactly, to 20 digits."""

    def one(v):
        if isinstance(v, Fraction):
            if v.denominator == 1:
                return str(v.numerator)
            with localcontext() as ctx:
                ctx.prec = 20
                return str(Decimal(v.numerator) / Decimal(v.denominator))
        return "NULL" if v is None else repr(v)

    return "(" + ", ".join(one(v) for v in row) + ")"


def _diff(got, want) -> str:
    if isinstance(got, list):
        return (
            "gnitz (in order):\n"
            + "\n".join(f"  {w} × {_show(r)}" for r, w in got[:20])
            + "\nreference (in order):\n"
            + "\n".join(f"  {w} × {_show(r)}" for r, w in want[:20])
        )
    keys = [k for k in {**got, **want} if got.get(k, 0) != want.get(k, 0)]
    return "\n".join(f"  gnitz weight {got.get(k, 0)}, reference {want.get(k, 0)}: {_show(k)}" for k in keys[:20])


class Differential(RuleBasedStateMachine):
    cfg = None  # the session's Config, set by test_differential

    def __init__(self):
        super().__init__()
        self.reg = self.cfg.registry
        self.gd = self.cfg.gnitz
        self.refs = self.cfg.refs
        for r in self.refs:
            r.reset()
        self.rels: dict[str, Relation] = {}
        self.history: list[dict] = []
        self.n = 0
        self.gnitz = None
        # The server following `gnitz`, when the session runs one.
        self.follower = None
        self.broken = False
        self.stream_seq = 0
        # Statements that changed something, and their count at the last boot
        # and the last check: a restart of a server nothing was written to
        # since its boot tests nothing a boot did not, and a check of relations
        # nothing changed since the last one nothing either.
        self.mutations = self.boot_mark = self.check_mark = 0

    # ── bookkeeping ─────────────────────────────────────────────────────────

    def fresh(self, prefix: str) -> str:
        self.n += 1
        return f"{prefix}{self.n}"

    def of_kind(self, kind) -> list[Relation]:
        return [r for r in self.rels.values() if r.kind == kind]

    def note(self, text: str):
        self.history.append({e: f"-- {text}" for e in self.engines()})

    def engines(self) -> list[str]:
        return ["gnitz"] + [r.name for r in self.refs]

    def begin(self, gnitz_sql: str) -> dict:
        step = {"gnitz": gnitz_sql}
        self.history.append(step)
        return step

    def save_repro(self, kind: str) -> str:
        paths = write_repro(self.cfg.root / "repro", kind, self.history, self.engines())
        return "repro scripts:\n" + "\n".join(f"  {p}" for p in paths)

    def finding(self, cls, msg: str):
        self.broken = True
        raise cls(f"{msg}\n{self.save_repro(cls.__name__)}")

    # ── running a statement everywhere ──────────────────────────────────────

    def admitted(self, sql: str) -> dict | None:
        """Run `sql` on gnitz, recording a refusal; its step, if admitted."""
        step = self.begin(sql)
        try:
            self.gnitz.execute(sql)
        except EngineError as e:
            STATS.refused(str(e), sql)
            return None
        return step

    def on_refs(self, step: dict, render, reads: set[str], writes: set[str], must_accept: str | None = None):
        """Run `render(dialect)` (a statement, or a list run as a script) on
        every reference that tracks `reads`; one that abstains, or no longer
        tracks them, stops tracking `writes`. With no `writes` it is a read.
        A reference rejecting it is a harness finding when `must_accept` says
        what it is. Returns {name: ("ok", rows) | ("err", message)}."""
        if writes:
            self.mutations += 1
        out = {}
        for ref in self.refs:
            if reads & ref.tainted:
                ref.tainted |= writes
                continue
            try:
                sql = render(ref.dialect)
            except Abstain as e:
                STATS.abstained[f"{ref.name}: {e}"] += 1
                ref.tainted |= writes
                continue
            step[ref.name] = sql if isinstance(sql, str) else "; ".join(sql)
            res = run_script(ref.rows, sql)
            # A write's rows (DuckDB answers one with a count) are no answer.
            out[ref.name] = ("ok", []) if writes and res[0] == "ok" else res
            if must_accept and out[ref.name][0] == "err":
                self.finding(HarnessFinding, f"{ref.name} rejected {must_accept}: {out[ref.name][1]}")
        return out

    def verdict(self, answers: dict):
        """The reference answer gnitz is held to, or None when no reference answered."""
        if not answers:
            return None
        names = list(answers)
        first = answers[names[0]]
        for n in names[1:]:
            if not _same(answers[n], first):
                self.finding(
                    HarnessFinding,
                    "references disagree:\n"
                    + "\n".join(f"  {k}: {v[0]} {v[1] if v[0] == 'err' else v[1][:10]}" for k, v in answers.items()),
                )
        return answers.get("postgres", first)

    def judge(self, what: str, got, answers: dict):
        """gnitz accepted a write exactly when the reference did."""
        want = self.verdict(answers)
        if want is not None and want[0] != got[0]:
            self.finding(
                GnitzFinding,
                f"{what}: {got[0]} in gnitz, {want[0]} in the reference\n"
                f"  gnitz: {_outcome(got)}\n  reference: {_outcome(want)}",
            )

    def constrained_by(self, t: Relation) -> set[str]:
        """The tables a write to `t` reads to check its constraints: those its
        foreign keys name, and those whose foreign keys name it."""
        out = {target for _, target, _ in t.refs}
        out |= {r.name for r in self.of_kind("table") if any(target == t.name for _, target, _ in r.refs)}
        return out

    def unconstrained(self) -> list[Relation]:
        """The tables no UNIQUE column or foreign key can make a write to fail."""
        return [t for t in self.of_kind("table") if not t.unique and not self.constrained_by(t)]

    def write(self, w: Write):
        t = w.table
        if w.push and w.kind == "delete":
            sql, run = f"-- push delete from {t.name}: keys {w.rows}", lambda _: self.gnitz.delete(t, w.rows)
        elif w.push:
            sql, run = f"-- push into {t.name}: {w.rows}", lambda _: self.gnitz.push(t, w.rows)
        else:
            sql, run = self.gd.write(w), self.gnitz.execute
        step = self.begin(sql)
        got = run_script(run, sql)
        reads = {t.name} | self.constrained_by(t)
        self.judge("write", got, self.on_refs(step, lambda d: d.write(w), reads, {t.name}))

    def compare(
        self, sql: str, render, reads: set[str], ordered: bool, what: str, refusable=False, engine=None
    ) -> bool:
        """Read `sql` in gnitz — `engine`, the primary unless given — and
        `render` in the references and hold one to the other. A gnitz refusal
        is recorded when `refusable`, else a finding; returns whether gnitz
        answered."""
        engine = engine or self.gnitz
        step = self.begin(sql)
        try:
            got = engine.ordered(sql) if ordered else engine.bag(sql)
        except EngineError as e:
            if str(e).startswith("GnitzDataError:"):
                # An expression with no value, which the reference must raise too.
                want = self.verdict(self.on_refs(step, render, reads, set()))
                if want is None:
                    STATS.unjudged += 1
                    return True
                STATS.checks += 1
                if want[0] != "err":
                    self.finding(GnitzFinding, f"{what} raised {e} in gnitz, the reference answered\n{sql}")
                return True
            if not refusable:
                self.finding(GnitzFinding, f"reading {what} failed in gnitz: {e}")
            STATS.refused(str(e), sql)
            return False
        answers = self.on_refs(step, render, reads, set(), must_accept=f"the read of {what}")
        answers = {n: ("ok", runs((r, 1) for r in v) if ordered else Counter(v)) for n, (_, v) in answers.items()}
        want = self.verdict(answers)
        if want is None:
            STATS.unjudged += 1
            return True
        STATS.checks += 1
        if got != want[1]:
            self.finding(GnitzFinding, f"{what} differs from the reference\n{sql}\n{_diff(got, want[1])}")
        return True

    def check_all(self):
        self.check_relations(self.gnitz)
        if self.follower is not None:
            self.await_follower()
            self.note("the follower, from here to the next note")
            self.check_relations(self.follower, " on the follower")
            self.note("the primary")
        self.check_mark = self.mutations

    def check_relations(self, engine, where=""):
        """Hold `engine` to the references: every relation but a stream, and on
        the follower, which is sent no stream's rows, every one reading one."""
        for rel in list(self.rels.values()):
            if rel.kind == "stream":
                continue
            if engine is self.follower and any(self.rels[s].kind == "stream" for s in rel.sources if s in self.rels):
                continue
            sql = f"SELECT * FROM {rel.name}"
            self.compare(sql, lambda d, sql=sql: sql, {rel.name} | rel.sources, False, rel.name + where, engine=engine)

    def await_follower(self):
        """Wait for the follower to apply every write the primary acknowledged."""
        try:
            caught_up(self.gnitz.proc.target, self.follower.proc.target)
        except (AssertionError, gnitz.GnitzError) as e:
            self.finding(
                GnitzFinding,
                f"the follower did not catch up: {e}\n--- follower log tail ---\n{self.follower.proc.log_tail()}",
            )

    # ── lifecycle ───────────────────────────────────────────────────────────

    @initialize(workers=st.integers(1, 4), sweep=st.booleans())
    @guarded
    def boot(self, workers, sweep):
        d = self.cfg.root / "ex"
        shutil.rmtree(d, ignore_errors=True)
        d.mkdir(parents=True)
        proc = ServerProc(str(d / "data"), str(d / "s.sock"))
        if sweep:
            # The RAM tier spills at once, checkpoints come often, and a tick
            # fires on its own after a handful of rows.
            proc.extra_env = {**SWEEP_ENV, "GNITZ_TICK_COALESCE_ROWS": "4"}
        if self.cfg.follower:
            primary(proc, retain="1B" if sweep else RETAIN)
        proc.start(workers=workers)
        self.gnitz = GnitzEngine(proc)
        self.gnitz.connect()
        self.note(f"server: {workers} workers{', sweep' if sweep else ''}")
        if self.cfg.follower:
            self.start_follower(workers % 4 + 1)

    def start_follower(self, workers):
        """A follower of `gnitz` on a fresh data directory, itself keeping its
        log, so a failover can follow it in turn."""
        d = self.cfg.root / self.fresh("fo")
        shutil.rmtree(d, ignore_errors=True)
        d.mkdir(parents=True)
        proc = primary(follower_of(self.gnitz.proc, str(d / "data"), str(d / "s.sock")))
        proc.start(workers=workers)
        self.follower = GnitzEngine(proc)
        self.follower.connect()
        self.note(f"follower: {workers} workers")

    def teardown(self):
        try:
            if self.gnitz is not None and not self.broken and self.mutations != self.check_mark:
                self.check_all()
        finally:
            for engine in (self.follower, self.gnitz):
                if engine is not None:
                    engine.stop()

    @precondition(lambda self: self.mutations != self.boot_mark)
    @rule(graceful=st.booleans(), workers=st.integers(1, 4))
    @guarded
    def restart(self, graceful, workers):
        self.note(f"restart ({'graceful' if graceful else 'SIGKILL'}) at {workers} workers")
        self.gnitz.proc.restart(graceful=graceful, workers=workers)
        self.gnitz.connect()
        self.booted()

    def booted(self):
        """The server the references are held to has just booted."""
        # A boot empties every stream: what it ingested exists only as deltas.
        for s in self.of_kind("stream"):
            step = self.begin(f"-- boot: stream {s.name} holds nothing now")
            self.on_refs(step, lambda d, s=s: f"DELETE FROM {s.name}", {s.name}, {s.name})
        # What recovery left is worth a check, a further restart not yet.
        self.mutations += 1
        self.boot_mark = self.mutations

    @precondition(lambda self: self.follower is not None and self.mutations != self.check_mark)
    @rule(graceful=st.booleans(), workers=st.integers(1, 4))
    @guarded
    def restart_follower(self, graceful, workers):
        self.note(f"follower restart ({'graceful' if graceful else 'SIGKILL'}) at {workers} workers")
        self.follower.proc.restart(graceful=graceful, workers=workers)
        self.follower.connect()

    @precondition(lambda self: self.follower is not None)
    @rule(workers=st.integers(1, 4))
    @guarded
    def failover(self, workers):
        """Once the follower holds every acknowledged write, stop the primary,
        promote the follower, and follow it with a new one."""
        self.await_follower()
        self.note("failover: the primary stops, the follower is promoted")
        self.gnitz.stop()
        try:
            self.follower.conn.promote()
        except gnitz.GnitzError as e:
            self.finding(GnitzFinding, f"promoting the follower failed: {e}")
        self.gnitz, self.follower = self.follower, None
        # It boots as a primary from here on.
        self.gnitz.proc.extra_args = [a for a in self.gnitz.proc.extra_args if not a.startswith("--follow=")]
        self.booted()
        self.start_follower(workers)

    # ── DDL ─────────────────────────────────────────────────────────────────

    @precondition(lambda self: sum(r.kind != "view" for r in self.rels.values()) < MAX_TABLES)
    @rule(data=st.data())
    @guarded
    def create_table(self, data):
        stream = not self.of_kind("stream") and data.draw(st.integers(0, 3)) == 0
        rel = G.table_schema(data.draw, self.fresh("s" if stream else "t"), stream, self.of_kind("table"))
        step = self.admitted(self.gd.create_table(rel))
        if step is None:
            return
        self.on_refs(step, lambda d: d.create_table(rel), set(), {rel.name}, must_accept="a table gnitz created")
        self.rels[rel.name] = rel

    @precondition(lambda self: any(c.type in INDEXABLE for t in self.of_kind("table") for c in t.payload))
    @rule(data=st.data())
    @guarded
    def create_index(self, data):
        t = data.draw(
            st.sampled_from([t for t in self.of_kind("table") if any(c.type in INDEXABLE for c in t.payload)])
        )
        col = data.draw(st.sampled_from([c.name for c in t.payload if c.type in INDEXABLE]))
        if self.admitted(self.gd.create_index(self.fresh("ix"), t.name, col)) is not None:
            self.mutations += 1

    @precondition(lambda self: len(self.of_kind("view")) < MAX_VIEWS and any(r.buildable for r in self.rels.values()))
    @rule(data=st.data())
    @guarded
    def create_view(self, data):
        g = G.Gen(data.draw, list(self.rels.values()), horizon=self.stream_seq)
        name = self.fresh("v")
        k = data.draw(st.integers(0, 7))
        if k == 0 and self.of_kind("table"):
            opts, q = {"capacity": "1 KB"}, g.capacity_body()
        else:
            opts, q = {"compress": k == 1}, g.view_body()
        sources = set(relations_of(q))
        for s in list(sources):
            sources |= self.rels[s].sources
        rel = Relation(name, "view", tuple(output_columns(q)), sources=frozenset(sources), opts=opts, query=q)
        STATS.views_tried += 1
        step = self.admitted(self.gd.create_view(rel))
        if step is None:
            return
        STATS.views_admitted += 1
        self.on_refs(step, lambda d: d.create_view(rel), sources, {name}, must_accept="a view gnitz admitted")
        self.rels[name] = rel

    def droppable(self) -> list[Relation]:
        return [v for v in self.of_kind("view") if not any(v.name in r.sources for r in self.rels.values())]

    @precondition(lambda self: self.droppable())
    @rule(data=st.data())
    @guarded
    def drop_view(self, data):
        v = data.draw(st.sampled_from(self.droppable()))
        sql = self.gd.drop_view(v.name)
        step = self.begin(sql)
        self.gnitz.execute(sql)
        # A reference that never created the view holds it tainted, and sits this out.
        self.on_refs(step, lambda d: d.drop_view(v.name), {v.name}, {v.name}, must_accept="a view drop")
        for ref in self.refs:
            ref.tainted.discard(v.name)
        del self.rels[v.name]

    # ── writes ──────────────────────────────────────────────────────────────

    @precondition(lambda self: self.of_kind("table"))
    @rule(data=st.data())
    @guarded
    def insert(self, data):
        t = data.draw(st.sampled_from(self.of_kind("table")))
        kind = data.draw(st.sampled_from(("insert", "insert", "upsert", "upsert", "push", "push")))
        rows = G.rows(data.draw, t, data.draw(st.integers(1, 5)), distinct_keys=kind != "insert")
        payload = tuple(c.name for c in t.payload)
        if kind == "push":
            # A push upserts: a row whose key exists replaces it.
            self.write(Write("upsert", t, rows, update_cols=payload, push=True))
        elif kind == "upsert":
            cols = tuple(c for c in payload if data.draw(st.booleans()))
            self.write(Write("upsert", t, rows, update_cols=cols))
        else:
            self.write(Write("insert", t, rows))

    @precondition(lambda self: self.of_kind("stream"))
    @rule(data=st.data())
    @guarded
    def stream_insert(self, data):
        s = data.draw(st.sampled_from(self.of_kind("stream")))
        self.stream_seq += 1
        rows = G.rows(data.draw, s, data.draw(st.integers(1, 5)), distinct_keys=False)
        self.write(Write("insert", s, rows, seq=self.stream_seq))

    @precondition(lambda self: any(t.payload for t in self.of_kind("table")))
    @rule(data=st.data())
    @guarded
    def update(self, data):
        t = data.draw(st.sampled_from([t for t in self.of_kind("table") if t.payload]))
        scope = [(None, c) for c in t.columns]
        g = G.Gen(data.draw, [])
        cols = [c for c in t.payload if data.draw(st.booleans())] or [t.payload[0]]
        sets = tuple((c.name, g.expr(scope, c.type, 1)) for c in cols)
        self.write(Write("update", t, set_=sets, where=g.maybe_where(scope)))

    @precondition(lambda self: self.of_kind("table"))
    @rule(data=st.data())
    @guarded
    def delete(self, data):
        t = data.draw(st.sampled_from(self.of_kind("table")))
        if data.draw(st.booleans()):
            keys = tuple(
                tuple(G.value(data.draw, t.col(k).type, key=True) for k in t.pk)
                for _ in range(data.draw(st.integers(1, 3)))
            )
            self.write(Write("delete", t, rows=keys, push=True))
        else:
            g = G.Gen(data.draw, [])
            scope = [(None, c) for c in t.columns]
            self.write(Write("delete", t, where=g.pred(scope, 1) if data.draw(st.integers(0, 5)) else None))

    @precondition(lambda self: self.unconstrained())
    @rule(data=st.data(), commit=st.booleans())
    @guarded
    def transaction(self, data, commit):
        """BEGIN, one to three writes that cannot fail, then COMMIT or ROLLBACK.
        Inserted keys are ones a reference does not hold, and no table written
        has a constraint, so the writes are valid whatever gnitz holds; a
        failure anywhere is then gnitz's or the harness's, and is compared like
        any write's."""
        writes = []
        for _ in range(data.draw(st.integers(1, 3))):
            t = data.draw(st.sampled_from(self.unconstrained()))
            kind = data.draw(st.sampled_from(("insert", "update", "delete")))
            g = G.Gen(data.draw, [])
            scope = [(None, c) for c in t.columns]
            if kind == "insert":
                held = self.held_keys(t) | {self.key_of(t, r) for w in writes if w.table is t for r in w.rows}
                rows = [
                    r
                    for r in G.rows(data.draw, t, data.draw(st.integers(1, 3)), distinct_keys=True)
                    if self.key_of(t, r) not in held
                ]
                if rows:
                    writes.append(Write("insert", t, tuple(rows)))
            elif kind == "update" and t.payload:
                c = data.draw(st.sampled_from(t.payload))
                # A literal, never NULL: no NOT NULL column can reject it.
                writes.append(Write("update", t, set_=((c.name, g.lit(c.type)),), where=g.maybe_where(scope)))
            else:
                writes.append(Write("delete", t, where=g.pred(scope, 1)))
        if not writes:
            return
        touched = {w.table.name for w in writes}

        def script(d):
            return ["BEGIN", *(d.write(w) for w in writes), "COMMIT" if commit else "ROLLBACK"]

        gsqls = script(self.gd)
        step = self.begin("; ".join(gsqls))
        got = run_script(self.gnitz.execute, gsqls)
        # Sitting the transaction out leaves every table it writes behind.
        self.judge("transaction", got, self.on_refs(step, script, touched, touched))

    def key_of(self, t: Relation, row) -> tuple:
        return norm_row(t.key_of(row))

    def held_keys(self, t: Relation) -> set:
        sql = f"SELECT {', '.join(t.pk)} FROM {t.name}"
        for ref in self.refs:
            if t.name not in ref.tainted:
                return set(ref.rows(sql))
        # No reference tracks the table; read gnitz's own keys. This drains its
        # pending ticks, which only costs the coalescing this step could have had.
        return set(self.gnitz.bag(sql))

    # ── reads ───────────────────────────────────────────────────────────────

    @precondition(lambda self: self.mutations != self.check_mark)
    @rule()
    @guarded
    def check(self):
        self.check_all()

    @precondition(lambda self: any(r.kind != "stream" for r in self.rels.values()))
    @rule(data=st.data())
    @guarded
    def adhoc_read(self, data):
        rel = data.draw(st.sampled_from([r for r in self.rels.values() if r.kind != "stream"]))
        q, ordered = G.Gen(data.draw, []).adhoc(rel)
        STATS.adhoc_tried += 1
        if self.compare(
            self.gd.query(q),
            lambda d: d.query(q),
            {rel.name} | rel.sources,
            ordered,
            f"plain SELECT over {rel.name}",
            refusable=True,
        ):
            STATS.adhoc_admitted += 1


def test_witnesses(difftest):
    """Every listed divergence still holds: gnitz returns what its entry says,
    and Postgres, rendered plainly, does not agree. Each witness runs in a
    schema of its own on gnitz."""
    d = difftest.root / "witness"
    shutil.rmtree(d, ignore_errors=True)
    d.mkdir(parents=True)
    proc = ServerProc(str(d / "data"), str(d / "s.sock")).start(workers=2)
    g = GnitzEngine(proc)
    pg = next((r for r in difftest.refs if r.name == "postgres"), None)
    stale = []
    try:
        g.connect()
        for i, w in enumerate(difftest.registry.divergences):
            g.execute(f"CREATE SCHEMA w{i}")
            g.connect(schema=f"w{i}")
            for s in w.setup:
                g.execute(s)
            if w.write is not None:
                g.execute(w.write)
            if w.expect_gnitz_error is not None:
                got = run_script(g.execute, w.query)
                if got[0] != "err" or w.expect_gnitz_error not in got[1]:
                    stale.append(f"{w.id}: gnitz no longer raises {w.expect_gnitz_error!r} (got {_outcome(got)})")
            else:
                got = run_script(g.bag, w.query)
                want = ("ok", Counter(norm_row(r) for r in w.expect_gnitz))
                if got != want:
                    stale.append(f"{w.id}: gnitz returns {got[1]}, the entry says {want[1]}")
            if pg is not None:
                pg.reset()
                for s in w.setup:
                    pg.rows(s)
                if w.write is not None:
                    # Postgres may refuse it: that is the divergence.
                    run_script(pg.rows, w.write)
                pg_got = run_script(pg.rows, w.query)
                if pg_got[0] == "ok":
                    pg_got = ("ok", Counter(pg_got[1]))
                if _same(pg_got, got):
                    stale.append(f"{w.id}: Postgres now agrees with gnitz ({got[1]}); delete or re-examine the entry")
    finally:
        g.stop()
    assert not stale, "stale entries in intentional.toml:\n" + "\n".join(stale)


def test_differential(difftest):
    Differential.cfg = difftest
    deadline = None if difftest.duration is None else time.monotonic() + difftest.duration
    while True:
        run_state_machine_as_test(Differential, settings=difftest.settings)
        if deadline is None or time.monotonic() >= deadline:
            break
    failures = STATS.floor_failures()
    assert not failures, "\n".join(failures)
