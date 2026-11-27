"""SQL text for each engine, from one tree.

`Dialect` prints the tree as written, and `Gnitz`, what is under test, adds
only gnitz's own clauses. `RefDialect` renders Postgres semantics, except where
a listed divergence (registry.py) makes it render gnitz's instead; a reference
dialect that cannot express a construct either way raises `Abstain`, and that
engine sits the statement out.
"""

from __future__ import annotations

import dataclasses

from sqlast import (
    BOOL, DATE, DECIMAL, DOUBLE, INT, RANKS, TEXT, Abstain, Agg, Arith, Between, Case, Cast,
    Cmp, Col, Column, Concat, Derived, Exists, Func, InList, InSub, IsNull, Join, Like, Lit,
    Logic, Neg, Not, Quant, Rel, Relation, Scalar, Select, SetOp, Write,
)


def _neg_wrap(s: str) -> str:
    return f"({s})" if s.startswith("-") else s


class Dialect:
    name = ""
    TYPES: dict[str, str] = {}

    def __init__(self, registry):
        self.reg = registry

    # ── literals ────────────────────────────────────────────────────────────

    def type_name(self, t: str) -> str:
        if t not in self.TYPES:
            raise Abstain(f"{self.name} has no {t} type")
        return self.TYPES[t]

    def lit(self, v, t: str) -> str:
        if v is None:
            return "NULL"
        if t == INT:
            return _neg_wrap(str(v))
        if t == TEXT:
            return "'" + v.replace("'", "''") + "'"
        if t == BOOL:
            return "TRUE" if v else "FALSE"
        if t == DOUBLE:
            # A bare `0.5` is a NUMERIC (gnitz: DECIMAL) in Postgres and gnitz,
            # and a REAL in SQLite; the cast makes it the DOUBLE it is in every
            # engine.
            return f"CAST({float(v)!r} AS {self.type_name(DOUBLE)})"
        if t == DECIMAL:
            return f"CAST('{v}' AS {self.type_name(DECIMAL)})"
        if t == DATE:
            return self.date_lit(v)
        raise AssertionError(t)

    def date_lit(self, v) -> str:
        return f"CAST('{v.isoformat()}' AS DATE)"

    # ── expressions ─────────────────────────────────────────────────────────

    def expr(self, e) -> str:
        self.type_name(e.type)
        return getattr(self, "e_" + type(e).__name__)(e)

    def e_Col(self, e: Col):
        return f"{e.qual}.{e.name}" if e.qual else e.name

    def e_Lit(self, e: Lit):
        return self.lit(e.value, e.type)

    def e_Arith(self, e: Arith):
        return f"({self.expr(e.a)} {e.op} {self.expr(e.b)})"

    def e_Neg(self, e: Neg):
        return f"(-{self.expr(e.a)})"

    def e_Concat(self, e: Concat):
        return f"({self.expr(e.a)} || {self.expr(e.b)})"

    def e_Cmp(self, e: Cmp):
        return f"({self.expr(e.a)} {e.op} {self.expr(e.b)})"

    def e_Logic(self, e: Logic):
        return f"({self.expr(e.a)} {e.op} {self.expr(e.b)})"

    def e_Not(self, e: Not):
        return f"(NOT {self.expr(e.a)})"

    def e_IsNull(self, e: IsNull):
        return f"({self.expr(e.a)} IS {'NOT ' if e.negated else ''}NULL)"

    def e_Between(self, e: Between):
        return f"({self.expr(e.a)} BETWEEN {self.expr(e.lo)} AND {self.expr(e.hi)})"

    def e_InList(self, e: InList):
        items = ", ".join(self.expr(i) for i in e.items)
        return f"({self.expr(e.a)} {'NOT ' if e.negated else ''}IN ({items}))"

    def e_Like(self, e: Like):
        return f"({self.expr(e.a)} {'NOT ' if e.negated else ''}LIKE {self.lit(e.pattern, TEXT)})"

    def e_Func(self, e: Func):
        return f"{e.name}({', '.join(self.expr(a) for a in e.args)})"

    def e_Case(self, e: Case):
        return f"(CASE WHEN {self.expr(e.cond)} THEN {self.expr(e.then)} ELSE {self.expr(e.else_)} END)"

    def e_Cast(self, e: Cast):
        return f"CAST({self.expr(e.a)} AS {self.type_name(e.type)})"

    def exact_avg(self, arg: str, over: str) -> str:
        """An AVG over an integer or DECIMAL `arg` (with its DISTINCT), and
        the OVER clause each aggregate call takes."""
        return f"AVG({arg}){over}"

    def order_item(self, expr: str, desc: bool) -> str:
        return f"{expr} DESC" if desc else expr

    def e_Agg(self, e: Agg):
        over = ""
        if e.window:
            parts = []
            if e.partition:
                parts.append("PARTITION BY " + ", ".join(self.expr(p) for p in e.partition))
            if e.order:
                parts.append("ORDER BY " + ", ".join(self.order_item(self.expr(o), d) for o, d in e.order))
            over = f" OVER ({' '.join(parts)})"
        if e.arg is None:
            return (f"{e.fn}()" if e.fn in RANKS else "COUNT(*)") + over
        arg = ("DISTINCT " if e.distinct else "") + self.expr(e.arg)
        if e.fn == "AVG" and e.arg.type != DOUBLE:
            return self.exact_avg(arg, over)
        return f"{e.fn}({arg}){over}"

    def e_Exists(self, e: Exists):
        return f"({'NOT ' if e.negated else ''}EXISTS ({self.query(e.query)}))"

    def e_InSub(self, e: InSub):
        return f"({self.expr(e.a)} {'NOT ' if e.negated else ''}IN ({self.query(e.query)}))"

    def e_Quant(self, e: Quant):
        return f"({self.expr(e.a)} {e.op} {e.quant} ({self.query(e.query)}))"

    def e_Scalar(self, e: Scalar):
        return f"({self.query(e.query)})"

    # ── queries ─────────────────────────────────────────────────────────────

    def query(self, q) -> str:
        if isinstance(q, SetOp):
            return self.setop(q)
        return self.select(q)

    def setop(self, q: SetOp) -> str:
        return f"{self.select(q.left)} {q.op}{' ALL' if q.all else ''} {self.select(q.right)}"

    def rel(self, s: Rel) -> str:
        return f"{s.rel.name} AS {s.alias}"

    def src(self, s, ctes: list[str]) -> str:
        if isinstance(s, Rel):
            return self.rel(s)
        if isinstance(s, Join):
            left, right = self.src(s.left, ctes), self.src(s.right, ctes)
            if s.kind == "CROSS":
                return f"{left} CROSS JOIN {right}"
            return f"{left} {s.kind} JOIN {right} ON {self.expr(s.on)}"
        if isinstance(s, Derived):
            body = self.query(s.query)
            if s.as_cte:
                ctes.append(f"{s.alias}_cte AS ({body})")
                return f"{s.alias}_cte AS {s.alias}"
            return f"({body}) AS {s.alias}"
        raise AssertionError(s)

    def select(self, q: Select) -> str:
        if q.qualify is not None and not self.native_qualify():
            return self.qualify_as_subquery(q)
        ctes: list[str] = []
        src = self.src(q.src, ctes)
        items = ", ".join(f"{self.expr(e)} AS {a}" for e, a in q.items)
        out = f"SELECT {'DISTINCT ' if q.distinct else ''}{items} FROM {src}"
        if q.where is not None:
            out += f" WHERE {self.expr(q.where)}"
        if q.group_by:
            out += " GROUP BY " + ", ".join(self.expr(g) for g in q.group_by)
        if q.having is not None:
            out += f" HAVING {self.expr(q.having)}"
        if q.qualify is not None:
            out += f" QUALIFY {self.expr(q.qualify)}"
        if q.order:
            out += " ORDER BY " + ", ".join(self.order_item(self.expr(e), d) for e, d in q.order)
        if q.limit is not None:
            out += f" LIMIT {q.limit}"
        if q.offset is not None:
            out += f" OFFSET {q.offset}"
        if ctes:
            out = "WITH " + ", ".join(ctes) + " " + out
        return out

    def native_qualify(self) -> bool:
        return False

    def qualify_as_subquery(self, q: Select) -> str:
        inner = dataclasses.replace(q, items=q.items + ((q.qualify, "keep_"),), qualify=None,
                                    distinct=False, order=(), limit=None, offset=None)
        cols = ", ".join(f"qualified_.{a}" for _, a in q.items)
        return f"SELECT {cols} FROM ({self.select(inner)}) AS qualified_ WHERE qualified_.keep_"

    # ── DDL ─────────────────────────────────────────────────────────────────

    def create_table(self, rel: Relation) -> str:
        cols = [f"{c.name} {self.type_name(c.type)}{'' if c.nullable else ' NOT NULL'}" for c in rel.columns]
        cols.append(f"PRIMARY KEY ({', '.join(rel.pk)})")
        return f"CREATE TABLE {rel.name} ({', '.join(cols)})"

    def create_view(self, rel: Relation) -> str:
        return f"CREATE VIEW {rel.name} AS {self.query(rel.query)}"

    def drop_view(self, name: str) -> str:
        return f"DROP VIEW {name}"

    # ── writes ──────────────────────────────────────────────────────────────

    def values(self, rows, columns) -> str:
        return ", ".join("(" + ", ".join(self.lit(v, c.type) for v, c in zip(row, columns)) + ")"
                         for row in rows)

    def insert(self, rel: Relation, rows, columns) -> str:
        return (f"INSERT INTO {rel.name} ({', '.join(c.name for c in columns)}) "
                f"VALUES {self.values(rows, columns)}")

    def write(self, w: Write) -> str:
        t = w.table
        if w.kind in ("insert", "upsert"):
            out = self.insert(t, w.rows, t.columns)
            if w.kind == "upsert":
                sets = ", ".join(f"{c} = EXCLUDED.{c}" for c in w.update_cols)
                out += f" ON CONFLICT ({', '.join(t.pk)}) " + (f"DO UPDATE SET {sets}" if sets else "DO NOTHING")
            return out
        where = self.expr(w.where) if w.where is not None else None
        if w.rows:
            where = " OR ".join(
                "(" + " AND ".join(f"{k} = {self.lit(v, t.col(k).type)}" for k, v in zip(t.pk, key)) + ")"
                for key in w.rows)
        if w.kind == "update":
            out = f"UPDATE {t.name} SET " + ", ".join(f"{c} = {self.expr(e)}" for c, e in w.set_)
        elif w.kind == "delete":
            out = f"DELETE FROM {t.name}"
        else:
            raise AssertionError(w.kind)
        return out + (f" WHERE {where}" if where is not None else "")


class Gnitz(Dialect):
    name = "gnitz"
    TYPES = {INT: "BIGINT", TEXT: "TEXT", DOUBLE: "DOUBLE", BOOL: "BOOLEAN", DECIMAL: "DECIMAL(12, 2)", DATE: "DATE"}

    def native_qualify(self):
        return True

    @staticmethod
    def with_(opts: dict) -> str:
        items = [f"{k} = {v!r}" if isinstance(v, str) else f"{k} = true"
                 for k, v in opts.items() if v and k != "cluster_by"]
        out = f" WITH ({', '.join(items)})" if items else ""
        if opts.get("cluster_by"):
            out += f" CLUSTER BY {', '.join(opts['cluster_by'])}"
        return out

    def create_table(self, rel):
        return super().create_table(rel) + self.with_({"stream": rel.kind == "stream", **rel.opts})

    def create_view(self, rel):
        return f"CREATE VIEW {rel.name}{self.with_(rel.opts)} AS {self.query(rel.query)}"

    def create_index(self, name, table, col):
        return f"CREATE INDEX {name} ON {table} ({col})"


SEQ = Column("seq_", INT, False)


class RefDialect(Dialect):
    """A reference engine's dialect: Postgres semantics.

    A stream keeps no rows, so a view sees only what is pushed after it exists.
    A reference holds a stream as a table with no key (several rows may share
    one) and a `seq_` column stamping each push, and a view reads the pushes
    after its creation's horizon."""

    # Divergence ids whose Postgres semantics this dialect cannot render, with
    # the reason: while such an id is unlisted, the dialect abstains.
    CANNOT: dict[str, str] = {}

    def gnitz_semantics(self, id: str) -> bool:
        """Whether to render gnitz's semantics for divergence `id`: while the
        registry lists it."""
        if self.reg.active(id):
            return True
        if id in self.CANNOT:
            raise Abstain(self.CANNOT[id])
        return False

    def int_div(self) -> str:
        return "/"

    # Set while a view body renders: gnitz makes an evaluation error NULL in a
    # view, and refuses a plain SELECT as Postgres does.
    in_view = False

    def create_view(self, rel):
        self.in_view = True
        try:
            return super().create_view(rel)
        finally:
            self.in_view = False

    def raises_on_zero(self, e) -> bool:
        """Whether this engine raises on `e`'s zero divisor, as Postgres does."""
        return True

    def e_Arith(self, e):
        if e.op not in "/%":
            return super().e_Arith(e)
        b = self.expr(e.b)
        if self.in_view and self.gnitz_semantics("evaluation-error-is-null"):
            b = f"NULLIF({b}, 0)"
        elif not self.in_view and not self.raises_on_zero(e):
            raise Abstain(f"{self.name} does not raise on a zero divisor of a {e.type} where Postgres does")
        op = self.int_div() if (e.op == "/" and e.type == INT) else e.op
        return f"({self.expr(e.a)} {op} {b})"

    def exact_avg(self, arg, over):
        if not self.gnitz_semantics("quotient-is-double"):
            return super().exact_avg(arg, over)
        # gnitz's AVG: the exact SUM cast to DOUBLE, divided by the count.
        return (f"(CAST(SUM({arg}){over} AS {self.type_name(DOUBLE)}) "
                f"/ NULLIF(COUNT({arg}){over}, 0))")

    def order_item(self, expr, desc):
        # Postgres's NULL placement: last ascending, first descending. gnitz is
        # rendered without one, which is what checks that its default is this.
        return f"{expr} DESC NULLS FIRST" if desc else f"{expr} ASC NULLS LAST"

    def rel(self, s):
        if s.rel.kind != "stream":
            return super().rel(s)
        cols = ", ".join(c.name for c in s.rel.columns)
        return f"(SELECT {cols} FROM {s.rel.name} WHERE seq_ > {s.after}) AS {s.alias}"

    def create_table(self, rel):
        if rel.kind != "stream":
            return super().create_table(rel)
        cols = [f"{c.name} {self.type_name(c.type)}{'' if c.nullable else ' NOT NULL'}"
                for c in (*rel.columns, SEQ)]
        return f"CREATE TABLE {rel.name} ({', '.join(cols)})"

    def write(self, w):
        if w.table.kind != "stream":
            return super().write(w)
        return self.insert(w.table, [(*r, w.seq) for r in w.rows], (*w.table.columns, SEQ))


class Postgres(RefDialect):
    name = "postgres"
    TYPES = {INT: "BIGINT", TEXT: "TEXT", DOUBLE: "DOUBLE PRECISION", BOOL: "BOOLEAN", DECIMAL: "NUMERIC(12, 2)", DATE: "DATE"}


class DuckDB(RefDialect):
    name = "duckdb"
    TYPES = {INT: "BIGINT", TEXT: "VARCHAR", DOUBLE: "DOUBLE", BOOL: "BOOLEAN", DECIMAL: "DECIMAL(12, 2)", DATE: "DATE"}
    CANNOT = {"quotient-is-double": "DuckDB averages an integer as DOUBLE, not NUMERIC"}

    def int_div(self):
        # DuckDB's `/` of two integers is a DOUBLE; `//` truncates as Postgres's `/` does.
        return "//"

    def raises_on_zero(self, e):
        # Its integer `//` and `%` raise; a float `/` is infinite.
        return e.type == INT

    def e_Func(self, e):
        if e.name in ("UPPER", "LOWER"):
            # DuckDB case-converts beyond ASCII; Postgres under the C locale does not.
            raise Abstain("UPPER/LOWER beyond ASCII")
        return super().e_Func(e)


class SQLite(RefDialect):
    name = "sqlite"
    # No DECIMAL: SQLite has no exact decimal type.
    TYPES = {INT: "INTEGER", TEXT: "TEXT", DOUBLE: "REAL", BOOL: "INTEGER", DATE: "TEXT"}
    CANNOT = {
        "evaluation-error-is-null": "SQLite gives NULL on a zero divisor where Postgres raises",
        "quotient-is-double": "SQLite averages as REAL, not NUMERIC",
    }

    def raises_on_zero(self, e):
        return False

    def date_lit(self, v):
        # A date is ISO text in SQLite, which orders as the date does.
        return f"'{v.isoformat()}'"

    def e_Cast(self, e):
        if e.a.type == DOUBLE and e.type == INT:
            raise Abstain("SQLite truncates a DOUBLE cast to an integer where Postgres rounds")
        return super().e_Cast(e)

    def e_Quant(self, e):
        raise Abstain("SQLite has no ANY/ALL subquery comparison")

    def select(self, q):
        if q.offset is not None and q.limit is None:
            # SQLite takes OFFSET only after a LIMIT; -1 is "no limit".
            q = dataclasses.replace(q, limit=-1)
        return super().select(q)

    def setop(self, q):
        if q.all and q.op != "UNION":
            raise Abstain(f"SQLite has no {q.op} ALL")
        return super().setop(q)
