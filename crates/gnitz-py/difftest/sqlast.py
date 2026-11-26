"""The typed SQL tree the generator builds and every dialect renders.

A node knows its result type and whether it can be NULL; nothing here knows a
dialect. Nullability is conservative: a node claims NOT NULL only where every
engine agrees it cannot be NULL, because the generator offers NOT NULL columns
to the constructs gnitz admits only over provably non-null operands.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

INT, TEXT, DOUBLE, BOOL, DECIMAL, DATE = "int", "text", "double", "bool", "decimal", "date"
TYPES = (INT, TEXT, DOUBLE, BOOL, DECIMAL, DATE)

# Types a join, GROUP BY, DISTINCT, set operation or window partition takes as
# a key: every type but the floats (keys.md).
KEYABLE = frozenset({INT, TEXT, BOOL, DECIMAL, DATE})
# Types a primary-key, UNIQUE or indexed column may have, of those generated.
STORED_KEY = frozenset({INT, DATE})
INDEXABLE = frozenset({INT, DECIMAL, DATE})
NUMERIC = frozenset({INT, DOUBLE, DECIMAL})


class Abstain(Exception):
    """A dialect cannot express a node with the reference semantics."""


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    nullable: bool


@dataclass
class Relation:
    """A table, stream or view, as every engine holds it. A table's key
    columns lead its columns."""
    name: str
    kind: str                       # "table" | "stream" | "view"
    columns: tuple[Column, ...]
    pk: tuple[str, ...] = ()        # tables and streams only
    sources: frozenset[str] = frozenset()
    opts: dict = field(default_factory=dict)   # gnitz's WITH options, and CLUSTER BY
    query: Any = None               # a view's body

    def col(self, name: str) -> Column:
        return next(c for c in self.columns if c.name == name)

    @property
    def payload(self) -> tuple[Column, ...]:
        return self.columns[len(self.pk):]

    @property
    def buildable(self) -> bool:
        """Whether a view may read it: nothing reads a capacity-bounded view."""
        return not self.opts.get("capacity")

    def key_of(self, row: tuple) -> tuple:
        return row[:len(self.pk)]


# ── expressions ──────────────────────────────────────────────────────────────

class Expr:
    type: str
    nullable: bool

    def children(self) -> tuple["Expr", ...]:
        return ()

    def walk(self):
        yield self
        for c in self.children():
            yield from c.walk()


class Strict(Expr):
    """A node that is NULL exactly when one of its operands is."""

    @property
    def nullable(self) -> bool:
        return any(c.nullable for c in self.children())


@dataclass(frozen=True)
class Col(Expr):
    qual: str | None
    name: str
    type: str
    nullable: bool


@dataclass(frozen=True)
class Lit(Expr):
    value: Any
    type: str

    @property
    def nullable(self) -> bool:
        return self.value is None


@dataclass(frozen=True)
class Arith(Strict):
    op: str                         # + - * / %
    a: Expr
    b: Expr
    type: str

    @property
    def nullable(self) -> bool:
        # A zero divisor gives NULL in gnitz.
        return super().nullable or self.op in "/%"

    def children(self):
        return (self.a, self.b)


@dataclass(frozen=True)
class Neg(Strict):
    a: Expr

    @property
    def type(self):
        return self.a.type

    def children(self):
        return (self.a,)


@dataclass(frozen=True)
class Concat(Strict):
    a: Expr
    b: Expr
    type: str = TEXT

    def children(self):
        return (self.a, self.b)


@dataclass(frozen=True)
class Cmp(Strict):
    op: str                         # = <> < <= > >=
    a: Expr
    b: Expr
    type: str = BOOL

    def children(self):
        return (self.a, self.b)


@dataclass(frozen=True)
class Logic(Strict):
    op: str                         # AND | OR
    a: Expr
    b: Expr
    type: str = BOOL

    def children(self):
        return (self.a, self.b)


@dataclass(frozen=True)
class Not(Strict):
    a: Expr
    type: str = BOOL

    def children(self):
        return (self.a,)


@dataclass(frozen=True)
class IsNull(Expr):
    a: Expr
    negated: bool
    type: str = BOOL
    nullable: bool = False

    def children(self):
        return (self.a,)


@dataclass(frozen=True)
class Between(Strict):
    a: Expr
    lo: Expr
    hi: Expr
    type: str = BOOL

    def children(self):
        return (self.a, self.lo, self.hi)


@dataclass(frozen=True)
class InList(Strict):
    a: Expr
    items: tuple[Expr, ...]
    negated: bool
    type: str = BOOL

    def children(self):
        return (self.a, *self.items)


@dataclass(frozen=True)
class Like(Strict):
    a: Expr
    pattern: str
    negated: bool
    type: str = BOOL

    def children(self):
        return (self.a,)


@dataclass(frozen=True)
class Func(Strict):
    """A scalar function whose NULL behaviour is "NULL in, NULL out", except
    COALESCE, which is NULL only when every argument is."""
    name: str                       # ABS UPPER LOWER LENGTH SUBSTR COALESCE ROUND
    args: tuple[Expr, ...]
    type: str

    @property
    def nullable(self):
        if self.name == "COALESCE":
            return all(a.nullable for a in self.args)
        return super().nullable

    def children(self):
        return self.args


@dataclass(frozen=True)
class Case(Expr):
    cond: Expr
    then: Expr
    else_: Expr

    @property
    def type(self):
        return self.then.type

    @property
    def nullable(self):
        return self.then.nullable or self.else_.nullable

    def children(self):
        return (self.cond, self.then, self.else_)


@dataclass(frozen=True)
class Cast(Strict):
    a: Expr
    type: str

    @property
    def nullable(self):
        # A value that does not fit the target type casts to NULL in gnitz.
        return super().nullable or (self.a.type == DOUBLE and self.type == INT)

    def children(self):
        return (self.a,)


RANKS = frozenset({"ROW_NUMBER", "RANK", "DENSE_RANK"})


@dataclass(frozen=True)
class Agg(Expr):
    """An aggregate, or with `window` set a window call over `partition` and
    `order`; a rank is a window call only."""
    fn: str                         # COUNT SUM MIN MAX AVG, or a rank; arg None = COUNT(*)
    arg: Expr | None
    distinct: bool = False
    window: bool = False
    partition: tuple[Expr, ...] = ()
    order: tuple[tuple[Expr, bool], ...] = ()   # (expr, descending)

    @property
    def type(self):
        if self.fn in RANKS or self.fn == "COUNT":
            return INT
        if self.fn == "AVG":
            return DOUBLE
        return self.arg.type

    @property
    def nullable(self):
        return not (self.fn in RANKS or self.fn == "COUNT")

    def children(self):
        arg = (self.arg,) if self.arg is not None else ()
        return (*self.partition, *(e for e, _ in self.order), *arg)


@dataclass(frozen=True)
class Exists(Expr):
    query: "Select"
    negated: bool
    type: str = BOOL
    nullable: bool = False


@dataclass(frozen=True)
class InSub(Expr):
    a: Expr
    query: "Select"
    negated: bool
    type: str = BOOL
    nullable: bool = True

    def children(self):
        return (self.a,)


@dataclass(frozen=True)
class Quant(Expr):
    a: Expr
    op: str
    quant: str                      # ANY | ALL
    query: "Select"
    type: str = BOOL
    nullable: bool = True

    def children(self):
        return (self.a,)


@dataclass(frozen=True)
class Scalar(Expr):
    query: "Select"
    nullable: bool = True

    @property
    def type(self):
        return self.query.items[0][0].type


# ── queries ──────────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class Rel:
    rel: Relation
    alias: str
    # A stream read by a view: the push sequence number the view's creation
    # saw, after which it reads the stream's pushes.
    after: int | None = None

    def scope(self) -> list[tuple[str, Column]]:
        return [(self.alias, c) for c in self.rel.columns]

    def key(self) -> tuple[Col, ...]:
        return tuple(Col(self.alias, k, self.rel.col(k).type, False) for k in self.rel.pk)


@dataclass(frozen=True)
class Join:
    kind: str                       # INNER LEFT RIGHT FULL CROSS
    left: Any
    right: Any
    on: Expr | None

    def scope(self) -> list[tuple[str, Column]]:
        lnull = self.kind in ("RIGHT", "FULL")
        rnull = self.kind in ("LEFT", "FULL")
        left = [(q, Column(c.name, c.type, c.nullable or lnull)) for q, c in self.left.scope()]
        right = [(q, Column(c.name, c.type, c.nullable or rnull)) for q, c in self.right.scope()]
        return left + right


@dataclass(frozen=True)
class Derived:
    query: Any                      # Select | SetOp
    alias: str
    as_cte: bool

    def scope(self) -> list[tuple[str, Column]]:
        return [(self.alias, c) for c in output_columns(self.query)]


@dataclass(frozen=True)
class Select:
    items: tuple[tuple[Expr, str], ...]
    src: Any                        # Rel | Join | Derived
    where: Expr | None = None
    group_by: tuple[Expr, ...] = ()
    having: Expr | None = None
    distinct: bool = False
    qualify: Expr | None = None
    order: tuple[tuple[Expr, bool], ...] = ()
    limit: int | None = None
    offset: int | None = None


@dataclass(frozen=True)
class SetOp:
    op: str                         # UNION INTERSECT EXCEPT
    all: bool
    left: Select
    right: Select


def is_constant(e: Expr) -> bool:
    """No column and no subquery in it: the same value for every row."""
    return not any(isinstance(n, (Col, Exists, InSub, Quant, Scalar)) for n in e.walk())


def output_columns(q) -> list[Column]:
    if isinstance(q, SetOp):
        left, right = output_columns(q.left), output_columns(q.right)
        return [Column(a.name, a.type, a.nullable or b.nullable) for a, b in zip(left, right)]
    return [Column(alias, e.type, e.nullable) for e, alias in q.items]


def relations_of(q) -> set[str]:
    """Names of every relation a query reads, subqueries included."""
    out: set[str] = set()

    def src(s):
        if isinstance(s, Rel):
            out.add(s.rel.name)
        elif isinstance(s, Join):
            src(s.left)
            src(s.right)
        elif isinstance(s, Derived):
            query(s.query)

    def expr(e):
        if e is None:
            return
        for n in e.walk():
            if isinstance(n, (Exists, InSub, Quant, Scalar)):
                query(n.query)

    def query(x):
        if isinstance(x, SetOp):
            query(x.left)
            query(x.right)
            return
        src(x.src)
        for e, _ in x.items:
            expr(e)
        for e in (x.where, x.having, x.qualify, *x.group_by):
            expr(e)

    query(q)
    return out


@dataclass
class Write:
    """One write statement, rendered per dialect; `push` marks a gnitz push.

    An upsert with no `update_cols` does nothing on a conflict. A delete with
    `rows` deletes those keys, one tuple each."""
    kind: str                       # insert | upsert | update | delete
    table: Relation
    rows: tuple[tuple[Any, ...], ...] = ()
    set_: tuple[tuple[str, Expr], ...] = ()
    where: Expr | None = None
    update_cols: tuple[str, ...] = ()
    push: bool = False
    seq: int | None = None          # a stream insert's push sequence number
