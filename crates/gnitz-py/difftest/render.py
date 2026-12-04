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
    BOOL,
    DATE,
    DEC3,
    DECIMAL,
    DOUBLE,
    I16,
    I32,
    INT,
    INTEGRAL,
    NARROW_RANGE,
    RANKS,
    TEMPORAL,
    TEXT,
    TIMESTAMP,
    Abstain,
    Agg,
    Arith,
    Between,
    Case,
    Cast,
    Cmp,
    Col,
    Column,
    Concat,
    DateTrunc,
    Derived,
    Exists,
    Extract,
    Func,
    InList,
    InSub,
    IsNull,
    Join,
    Like,
    Lit,
    Logic,
    Neg,
    Not,
    Order,
    Quant,
    Rel,
    Relation,
    Scalar,
    Select,
    SetOp,
    Write,
    can_raise,
)


def _neg_wrap(s: str) -> str:
    return f"({s})" if s.startswith("-") else s


def widen(e):
    """A node whose narrow result can leave its type ([`Expr.overflows`]) as
    the same computation over BIGINT operands, typed BIGINT; a narrowing cast
    as its operand."""
    wide = lambda a: Cast(a, INT)
    if isinstance(e, Cast):
        return e.a
    if isinstance(e, Arith):
        return dataclasses.replace(e, a=wide(e.a), b=wide(e.b), type=INT)
    if isinstance(e, Neg):
        return Neg(wide(e.a))
    return dataclasses.replace(e, args=tuple(wide(a) for a in e.args), type=INT)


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
        if t in (INT, I32):
            # An INT where it fits one, in PostgreSQL and gnitz alike.
            return _neg_wrap(str(v))
        if t == I16:
            return f"CAST({v} AS {self.type_name(I16)})"
        if t == TEXT:
            return "'" + v.replace("'", "''") + "'"
        if t == BOOL:
            return "TRUE" if v else "FALSE"
        if t == DOUBLE:
            # A bare `0.5` is a NUMERIC (gnitz: DECIMAL) in Postgres and gnitz,
            # and a REAL in SQLite; the cast makes it the DOUBLE it is in every
            # engine.
            return f"CAST({float(v)!r} AS {self.type_name(DOUBLE)})"
        if t in (DECIMAL, DEC3):
            return f"CAST('{v}' AS {self.type_name(t)})"
        if t == DATE:
            return self.date_lit(v)
        if t == TIMESTAMP:
            return f"CAST('{v.isoformat(sep=' ')}' AS {self.type_name(TIMESTAMP)})"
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
        op = "ILIKE" if e.ci else "LIKE"
        return f"({self.expr(e.a)} {'NOT ' if e.negated else ''}{op} {self.lit(e.pattern, TEXT)})"

    def e_Extract(self, e: Extract):
        return f"EXTRACT({e.field} FROM {self.expr(e.a)})"

    def e_DateTrunc(self, e: DateTrunc):
        return f"DATE_TRUNC('{e.unit}', {self.expr(e.a)})"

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

    def order_item(self, o: Order) -> str:
        return self.expr(o.expr) + (" DESC" if o.desc else "") + (f" NULLS {o.nulls}" if o.nulls else "")

    def e_Agg(self, e: Agg):
        over = ""
        if e.window:
            parts = []
            if e.partition:
                parts.append("PARTITION BY " + ", ".join(self.expr(p) for p in e.partition))
            if e.order:
                parts.append("ORDER BY " + ", ".join(self.order_item(o) for o in e.order))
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
            out += " ORDER BY " + ", ".join(self.order_item(o) for o in q.order)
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
        inner = dataclasses.replace(
            q, items=(*q.items, (q.qualify, "keep_")), qualify=None, distinct=False, order=(), limit=None, offset=None
        )
        cols = ", ".join(f"qualified_.{a}" for _, a in q.items)
        return f"SELECT {cols} FROM ({self.select(inner)}) AS qualified_ WHERE qualified_.keep_"

    # ── DDL ─────────────────────────────────────────────────────────────────

    def column_def(self, rel: Relation, c: Column) -> str:
        out = f"{c.name} {self.type_name(c.type)}{'' if c.nullable else ' NOT NULL'}"
        if c.name in rel.unique:
            out += " UNIQUE" + self.unique_suffix()
        for col, target, key in rel.refs:
            if col == c.name:
                out += f" REFERENCES {target} ({key})"
        return out

    def unique_suffix(self) -> str:
        """What follows a UNIQUE column's constraint."""
        return ""

    def create_table(self, rel: Relation) -> str:
        cols = [self.column_def(rel, c) for c in rel.columns]
        cols.append(f"PRIMARY KEY ({', '.join(rel.pk)})")
        return f"CREATE TABLE {rel.name} ({', '.join(cols)})"

    def create_view(self, rel: Relation) -> str:
        return f"CREATE VIEW {rel.name} AS {self.query(rel.query)}"

    def drop_view(self, name: str) -> str:
        return f"DROP VIEW {name}"

    # ── writes ──────────────────────────────────────────────────────────────

    def values(self, rows, columns) -> str:
        return ", ".join(
            "(" + ", ".join(self.lit(v, c.type) for v, c in zip(row, columns, strict=True)) + ")" for row in rows
        )

    def insert(self, rel: Relation, rows, columns) -> str:
        return f"INSERT INTO {rel.name} ({', '.join(c.name for c in columns)}) VALUES {self.values(rows, columns)}"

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
                "(" + " AND ".join(f"{k} = {self.lit(v, t.col(k).type)}" for k, v in zip(t.pk, key, strict=True)) + ")"
                for key in w.rows
            )
        if w.kind == "update":
            out = f"UPDATE {t.name} SET " + ", ".join(f"{c} = {self.expr(e)}" for c, e in w.set_)
        elif w.kind == "delete":
            out = f"DELETE FROM {t.name}"
        else:
            raise AssertionError(w.kind)
        return out + (f" WHERE {where}" if where is not None else "")


class Gnitz(Dialect):
    name = "gnitz"
    TYPES = {
        INT: "BIGINT",
        I32: "INT",
        I16: "SMALLINT",
        TEXT: "TEXT",
        DOUBLE: "DOUBLE",
        BOOL: "BOOLEAN",
        DECIMAL: "DECIMAL(12, 2)",
        DEC3: "DECIMAL(6, 3)",
        DATE: "DATE",
        TIMESTAMP: "TIMESTAMP",
    }

    def native_qualify(self):
        return True

    @staticmethod
    def with_(opts: dict) -> str:
        items = [
            f"{k} = {v!r}" if isinstance(v, str) else f"{k} = true" for k, v in opts.items() if v and k != "cluster_by"
        ]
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

    def unique_suffix(self):
        if self.gnitz_semantics("unique-checked-per-statement"):
            return self.statement_unique()
        return ""

    def statement_unique(self) -> str:
        """What makes a UNIQUE column checked at a statement's end."""
        return ""

    def create_view(self, rel):
        self.in_view = True
        try:
            return super().create_view(rel)
        finally:
            self.in_view = False

    def raises_on_zero(self, e) -> bool:
        """Whether this engine raises on `e`'s zero divisor, as Postgres does."""
        return True

    def view_nulls(self) -> bool:
        """Whether an expression with no value renders as gnitz's NULL here."""
        return self.in_view and self.gnitz_semantics("evaluation-error-is-null")

    def narrow_overflows(self, e) -> bool:
        """Whether this engine raises on a narrow integer result outside its
        type, as Postgres does."""
        return True

    def checked(self, wide: str, t: str) -> str:
        """`wide`, a BIGINT, as the narrow type `t`, NULL outside it: what a
        gnitz view reads for a result with no value."""
        lo, hi = NARROW_RANGE[t]
        return f"(CASE WHEN {wide} BETWEEN {lo} AND {hi} THEN CAST({wide} AS {self.type_name(t)}) END)"

    def expr(self, e) -> str:
        # A node whose narrow result can leave its type: in a view, the node
        # computed at BIGINT and checked into its type, as gnitz reads it.
        if e.overflows:
            if self.view_nulls():
                return self.checked(self.expr(widen(e)), e.type)
            if not self.narrow_overflows(e):
                raise Abstain(f"{self.name} does not raise on a {e.type} result outside its type")
        return super().expr(e)

    def e_Arith(self, e):
        if e.type in TEMPORAL or TEMPORAL & {e.a.type, e.b.type}:
            self.temporal_arith(e)
        if e.op not in "/%":
            return super().e_Arith(e)
        b = self.expr(e.b)
        if self.view_nulls():
            b = f"NULLIF({b}, 0)"
        elif not self.in_view and not self.raises_on_zero(e):
            raise Abstain(f"{self.name} does not raise on a zero divisor of a {e.type} where Postgres does")
        op = self.int_div() if (e.op == "/" and e.type in INTEGRAL) else e.op
        return f"({self.expr(e.a)} {op} {b})"

    def temporal_arith(self, e):
        """A dialect without date arithmetic abstains here."""

    def e_Logic(self, e):
        # gnitz's AND and OR raise only when the other operand does not decide
        # them; a reference evaluates left to right, so the operand that cannot
        # raise goes first, and with two that can, the order decides.
        if self.in_view or not self.gnitz_semantics("connective-raises-only-undecided"):
            return super().e_Logic(e)
        a, b = can_raise(e.a), can_raise(e.b)
        if a and b:
            raise Abstain("both operands of AND/OR can raise, which a reference evaluates in order")
        if a:
            return f"({self.expr(e.b)} {e.op} {self.expr(e.a)})"
        return super().e_Logic(e)

    def e_Extract(self, e):
        # Postgres's EXTRACT is a NUMERIC; gnitz's an integer.
        return f"CAST({super().e_Extract(e)} AS {self.type_name(INT)})"

    def exact_avg(self, arg, over):
        if not self.gnitz_semantics("quotient-is-double"):
            return super().exact_avg(arg, over)
        # gnitz's AVG: the exact SUM cast to DOUBLE, divided by the count.
        return f"(CAST(SUM({arg}){over} AS {self.type_name(DOUBLE)}) / NULLIF(COUNT({arg}){over}, 0))"

    def order_item(self, o):
        # Postgres's NULL placement: last ascending, first descending. gnitz is
        # rendered without one where none is written, which is what checks
        # that its default is this.
        nulls = o.nulls or ("FIRST" if o.desc else "LAST")
        return f"{self.expr(o.expr)} {'DESC' if o.desc else 'ASC'} NULLS {nulls}"

    def rel(self, s):
        if s.rel.kind != "stream":
            return super().rel(s)
        cols = ", ".join(c.name for c in s.rel.columns)
        return f"(SELECT {cols} FROM {s.rel.name} WHERE seq_ > {s.after}) AS {s.alias}"

    def create_table(self, rel):
        if rel.kind != "stream":
            return super().create_table(rel)
        cols = [f"{c.name} {self.type_name(c.type)}{'' if c.nullable else ' NOT NULL'}" for c in (*rel.columns, SEQ)]
        return f"CREATE TABLE {rel.name} ({', '.join(cols)})"

    def write(self, w):
        if w.table.kind != "stream":
            return super().write(w)
        return self.insert(w.table, [(*r, w.seq) for r in w.rows], (*w.table.columns, SEQ))


class Postgres(RefDialect):
    name = "postgres"

    def statement_unique(self):
        return " DEFERRABLE"

    TYPES = {
        INT: "BIGINT",
        I32: "INTEGER",
        I16: "SMALLINT",
        TEXT: "TEXT",
        DOUBLE: "DOUBLE PRECISION",
        BOOL: "BOOLEAN",
        DECIMAL: "NUMERIC(12, 2)",
        DEC3: "NUMERIC(6, 3)",
        DATE: "DATE",
        TIMESTAMP: "TIMESTAMP",
    }


class DuckDB(RefDialect):
    name = "duckdb"
    TYPES = {
        INT: "BIGINT",
        I32: "INTEGER",
        I16: "SMALLINT",
        TEXT: "VARCHAR",
        DOUBLE: "DOUBLE",
        BOOL: "BOOLEAN",
        DECIMAL: "DECIMAL(12, 2)",
        DEC3: "DECIMAL(6, 3)",
        DATE: "DATE",
        TIMESTAMP: "TIMESTAMP",
    }
    CANNOT = {"quotient-is-double": "DuckDB averages an integer as DOUBLE, not NUMERIC"}

    def write(self, w):
        if w.where is not None and can_raise(w.where):
            # DuckDB makes an error in an UPDATE's or DELETE's WHERE no match.
            raise Abstain("DuckDB's WHERE of a write swallows an error")
        return super().write(w)

    def create_table(self, rel):
        if rel.unique or rel.refs:
            # DuckDB checks a UNIQUE or foreign key over-eagerly within one
            # statement, refusing writes Postgres takes.
            raise Abstain("DuckDB's constraint checks")
        return super().create_table(rel)

    def int_div(self):
        # DuckDB's `/` of two integers is a DOUBLE; `//` truncates as Postgres's `/` does.
        return "//"

    def raises_on_zero(self, e):
        # Its integer `//` and `%` raise; a float `/` is infinite.
        return e.type in INTEGRAL

    def e_Func(self, e):
        if e.name in ("UPPER", "LOWER"):
            # DuckDB case-converts beyond ASCII; Postgres under the C locale does not.
            raise Abstain("UPPER/LOWER beyond ASCII")
        return super().e_Func(e)


class SQLite(RefDialect):
    name = "sqlite"
    # No DECIMAL: SQLite has no exact decimal type, nor a timestamp.
    TYPES = {
        INT: "INTEGER",
        I32: "INTEGER",
        I16: "INTEGER",
        TEXT: "TEXT",
        DOUBLE: "REAL",
        BOOL: "INTEGER",
        DATE: "TEXT",
    }
    # Functions SQLite has not, or has with another meaning.
    NO_FUNCS = frozenset(
        {
            "GREATEST",
            "LEAST",
            "MOD",
            "REVERSE",
            "LPAD",
            "RPAD",
            "SPLIT_PART",
            "LEFT",
            "RIGHT",
            "STRPOS",
            "CEIL",
            "FLOOR",
            "TRUNC",
            "SIGN",
            "CONCAT",
        }
    )
    CANNOT = {
        "evaluation-error-is-null": "SQLite gives NULL on a zero divisor where Postgres raises",
        "quotient-is-double": "SQLite averages as REAL, not NUMERIC",
    }

    def raises_on_zero(self, e):
        return False

    def narrow_overflows(self, e):
        # Every SQLite integer is 64 bits.
        return False

    def statement_unique(self):
        raise Abstain("SQLite checks a UNIQUE column row by row")

    def temporal_arith(self, e):
        raise Abstain("SQLite has no date arithmetic")

    def e_Func(self, e):
        if e.name in self.NO_FUNCS:
            raise Abstain(f"SQLite has no {e.name}")
        return super().e_Func(e)

    def e_Agg(self, e):
        # No BOOL_AND/BOOL_OR; a BOOLEAN is an INTEGER 0 or 1 here, ordered as FALSE < TRUE.
        truth = {"BOOL_AND": "MIN", "BOOL_OR": "MAX"}.get(e.fn)
        return super().e_Agg(dataclasses.replace(e, fn=truth) if truth else e)

    def e_Extract(self, e):
        raise Abstain("SQLite has no EXTRACT")

    def e_DateTrunc(self, e):
        raise Abstain("SQLite has no DATE_TRUNC")

    def e_Like(self, e):
        if e.ci:
            raise Abstain("SQLite has no ILIKE")
        return super().e_Like(e)

    def date_lit(self, v):
        # A date is ISO text in SQLite, which orders as the date does.
        return f"'{v.isoformat()}'"

    def e_Cast(self, e):
        if e.a.type == DOUBLE and e.type in INTEGRAL:
            raise Abstain("SQLite truncates a DOUBLE cast to an integer where Postgres rounds")
        if e.a.type == BOOL and e.type == TEXT:
            raise Abstain("SQLite's BOOLEAN is the integer it is stored as")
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
