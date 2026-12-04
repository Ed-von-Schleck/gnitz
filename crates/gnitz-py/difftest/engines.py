"""The engines a run compares: gnitz under test, and the references.

Every answer leaves here normalised, so a comparison is plain equality: a
number is a `Fraction` (so 1, 1.0, Decimal('1.00') and True agree, as they do
in SQL), a date its ISO text, and a result a `Counter` of rows, or a list of
`(row, weight)` runs where the order is what is checked.
"""

from __future__ import annotations

import datetime
import shutil
import sqlite3
import subprocess
from collections import Counter
from contextlib import contextmanager
from decimal import Decimal
from fractions import Fraction
from pathlib import Path

import gnitz
from _read import reply
from render import DuckDB, Postgres, SQLite


def norm_value(v):
    if v is None or isinstance(v, str):
        return v
    if isinstance(v, (int, float, Decimal)):
        return Fraction(v)
    if isinstance(v, datetime.datetime):
        return v.isoformat(sep=" ")
    if isinstance(v, datetime.date):
        return v.isoformat()
    raise TypeError(f"no normal form for {type(v).__name__}: {v!r}")


def norm_row(row) -> tuple:
    return tuple(norm_value(v) for v in row)


def runs(pairs) -> list[tuple]:
    """`(row, weight)` pairs in order, equal neighbours summed into one run,
    so how a multiplicity is split across entries does not matter."""
    out: list[list] = []
    for row, w in pairs:
        if out and out[-1][0] == row:
            out[-1][1] += w
        else:
            out.append([row, w])
    return [tuple(r) for r in out]


class EngineError(Exception):
    """A statement the engine rejected, with its message."""


def run_script(run, stmts) -> tuple:
    """Run `stmts` (one statement, or a list) through `run` in order, the
    first error ending the script; one inside a BEGIN … COMMIT is followed by
    a ROLLBACK. Returns ("ok", the last statement's result) or ("err",
    message)."""
    if isinstance(stmts, str):
        stmts = [stmts]
    res = []
    for i, s in enumerate(stmts):
        try:
            res = run(s)
        except EngineError as e:
            if stmts[0] == "BEGIN" and 0 < i < len(stmts) - 1:
                try:
                    run("ROLLBACK")
                except EngineError:
                    pass
            return ("err", f"{s}: {e}" if len(stmts) > 1 else str(e))
    return ("ok", res)


# ── references ───────────────────────────────────────────────────────────────


class Reference:
    """One reference engine, held for a session and reset per example.
    `tainted` holds the relations whose contents it no longer tracks, because
    it sat out a write to one (or their creation): it abstains from every
    statement reading them from then on."""

    name = ""

    def __init__(self, dialect, conn):
        self.dialect = dialect
        self.conn = conn
        self.tainted: set[str] = set()

    def reset(self):
        self.tainted.clear()
        self.clear()

    def clear(self):
        """Drop every relation."""
        raise NotImplementedError

    def rows(self, sql: str) -> list[tuple]:
        try:
            cur = self.conn.execute(sql)
            return [norm_row(r) for r in cur.fetchall()] if cur.description else []
        except Exception as e:
            raise EngineError(f"{type(e).__name__}: {e}") from None


class PostgresRef(Reference):
    name = "postgres"

    def __init__(self, registry, conn):
        super().__init__(Postgres(registry), conn)

    def clear(self):
        self.conn.execute("DROP SCHEMA IF EXISTS difftest CASCADE")
        self.conn.execute("CREATE SCHEMA difftest")
        self.conn.execute("SET search_path TO difftest")


class DuckDBRef(Reference):
    name = "duckdb"

    def __init__(self, registry):
        import duckdb

        super().__init__(DuckDB(registry), duckdb.connect(":memory:"))

    def clear(self):
        # A schema drop rather than a new database, which costs ten times more.
        self.conn.execute("DROP SCHEMA IF EXISTS difftest CASCADE")
        self.conn.execute("CREATE SCHEMA difftest")
        self.conn.execute("USE difftest")


class SQLiteRef(Reference):
    name = "sqlite"

    def __init__(self, registry):
        super().__init__(SQLite(registry), None)

    def clear(self):
        if self.conn is not None:
            self.conn.close()
        self.conn = sqlite3.connect(":memory:", isolation_level=None)
        # Postgres's LIKE is case-sensitive; SQLite's is not unless told, and it
        # enforces a foreign key only when told.
        self.conn.execute("PRAGMA case_sensitive_like = ON")
        self.conn.execute("PRAGMA foreign_keys = ON")


# ── the Postgres server a session runs ───────────────────────────────────────


class PostgresServer:
    """A private Postgres cluster under the repo's tmp/, made by `initdb` once
    and started per session. The C locale makes text compare by bytes, as it
    does in gnitz; it listens on a Unix socket only."""

    def __init__(self, root: Path):
        self.root = root
        self.data = root / "data"
        self.sock = root / "s"
        self.log = root / "postgres.log"

    def start(self):
        for tool in ("initdb", "pg_ctl"):
            if shutil.which(tool) is None:
                raise RuntimeError(
                    f"`{tool}` is not on PATH: the difftest's Postgres reference needs the "
                    "PostgreSQL server binaries (e.g. `dnf install postgresql-server`); "
                    "DIFFTEST_REFS=duckdb,sqlite runs without it"
                )
        if not (self.data / "PG_VERSION").exists():
            shutil.rmtree(self.data, ignore_errors=True)
            self.data.parent.mkdir(parents=True, exist_ok=True)
            subprocess.run(
                ["initdb", "-D", str(self.data), "-A", "trust", "-U", "postgres", "--locale=C", "-E", "UTF8"],
                check=True,
                capture_output=True,
            )
        self.sock.mkdir(parents=True, exist_ok=True)
        if len(str(self.sock / ".s.PGSQL.5432")) > 107:
            raise RuntimeError(f"Postgres socket path too long for AF_UNIX: {self.sock}")
        self.stop()
        subprocess.run(
            [
                "pg_ctl",
                "-D",
                str(self.data),
                "-l",
                str(self.log),
                "-w",
                "start",
                "-o",
                f"-k {self.sock} -c listen_addresses='' -c fsync=off -c synchronous_commit=off -c full_page_writes=off",
            ],
            check=True,
            capture_output=True,
        )

    def connect(self):
        import psycopg

        # No server-side prepared statements: every example recreates relations
        # of the same names with other columns, which a cached plan rejects.
        conn = psycopg.connect(
            host=str(self.sock), user="postgres", dbname="postgres", autocommit=True, prepare_threshold=None
        )
        collate = conn.execute("SELECT datcollate FROM pg_database WHERE datname = 'postgres'").fetchone()[0]
        if collate != "C":
            raise RuntimeError(f"Postgres reference must collate by bytes, has {collate!r}; delete {self.data}")
        return conn

    def stop(self):
        if (self.data / "postmaster.pid").exists():
            subprocess.run(["pg_ctl", "-D", str(self.data), "-m", "fast", "-w", "stop"], capture_output=True)


# ── gnitz ────────────────────────────────────────────────────────────────────


class GnitzLost(Exception):
    """The server under test stopped answering."""


class GnitzEngine:
    """One server under test, owned by one example."""

    def __init__(self, proc):
        self.proc = proc
        self.conn = None

    @contextmanager
    def _mapped(self):
        try:
            yield
        except gnitz.GnitzConnectionError as e:
            raise GnitzLost(f"{e}\n--- server log tail ---\n{self.proc.log_tail()}") from None
        except gnitz.GnitzError as e:
            raise EngineError(f"{type(e).__name__}: {e}") from None

    def _close(self):
        if self.conn is not None:
            try:
                self.conn.close()
            except Exception:
                pass
            self.conn = None

    def connect(self, schema: str = "public"):
        self._close()
        self.conn = gnitz.connect(self.proc.target, schema=schema)

    def execute(self, sql: str):
        with self._mapped():
            return self.conn.execute_sql(sql)

    def push(self, rel, rows):
        """Push `rows` of `rel` at weight 1: an upsert for a table."""
        with self._mapped():
            tid, sch = self.conn.resolve_table(rel.name)
            names = [c.name for c in rel.columns]
            self.conn.push(tid, gnitz.ZSetBatch(sch).extend(dict(zip(names, r, strict=True)) for r in rows))

    def delete(self, rel, keys):
        """Delete the rows of `rel` under `keys`, one tuple each."""
        with self._mapped():
            tid, sch = self.conn.resolve_table(rel.name)
            self.conn.delete(tid, sch, [k[0] if len(k) == 1 else k for k in keys])

    def _read(self, sql: str):
        return ((norm_row(tuple(r)), r._weight) for r in reply(self.execute(sql)))

    def bag(self, sql: str) -> Counter:
        # A negative weight is kept: no reference answer holds one, so it fails
        # the comparison rather than vanishing.
        acc: Counter = Counter()
        for row, w in self._read(sql):
            acc[row] += w
        return Counter({k: w for k, w in acc.items() if w != 0})

    def ordered(self, sql: str) -> list[tuple]:
        return runs(self._read(sql))

    def stop(self):
        self._close()
        self.proc.stop()
