"""The typed SQL tree the generator builds and every dialect renders.

A node knows its result type and whether it can be NULL; nothing here knows a
dialect. Nullability is conservative: a node claims NOT NULL only where every
engine agrees it cannot be NULL, because the generator offers NOT NULL columns
to the constructs gnitz admits only over provably non-null operands.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

# INT is a BIGINT; I32 and I16 are INT and SMALLINT. DECIMAL is DECIMAL(12, 2)
# and DEC3 DECIMAL(6, 3).
INT, I32, I16 = "int", "int32", "int16"
TEXT, DOUBLE, BOOL, DECIMAL, DEC3, DATE, TIMESTAMP = "text", "double", "bool", "decimal", "dec3", "date", "timestamp"
TYPES = (INT, I32, I16, TEXT, DOUBLE, BOOL, DECIMAL, DEC3, DATE, TIMESTAMP)

INTEGRAL = frozenset({INT, I32, I16})
# A narrow integer type's least and greatest values, past which its arithmetic
# overflows.
NARROW_RANGE = {I32: (-2**31, 2**31 - 1), I16: (-2**15, 2**15 - 1)}
NARROW = frozenset(NARROW_RANGE)
DECIMALS = frozenset({DECIMAL, DEC3})
EXACT = INTEGRAL | DECIMALS
TEMPORAL = frozenset({DATE, TIMESTAMP})
# Types a join, GROUP BY, DISTINCT, set operation or window partition takes as
# a key: every type but the floats (keys.md).
KEYABLE = frozenset(TYPES) - {DOUBLE}
# Types a primary-key, UNIQUE or indexed column may have, of those generated.
STORED_KEY = INTEGRAL | TEMPORAL
INDEXABLE = EXACT | TEMPORAL
NUMERIC = EXACT | {DOUBLE}
# The width order of the exact types: an operation over two of them is typed
# at the later, as PostgreSQL and gnitz type it.
_EXACT_ORDER = (I16, I32, INT, DECIMAL, DEC3)


def narrows_int(a: str, b: str) -> bool:
    """Whether an integer of type `a` brought to the integer type `b` can leave it."""
    return a in INTEGRAL and b in INTEGRAL and _EXACT_ORDER.index(a) > _EXACT_ORDER.index(b)


def family(t: str) -> frozenset[str]:
    """The types `t` compares, joins and meets in a set operation with."""
    if t in EXACT:
        return EXACT
    if t in TEMPORAL:
        return TEMPORAL
    return frozenset({t})


def join_type(a: str, b: str) -> str:
    """The type two operands of one family meet at."""
    if a == b:
        return a
    if a in EXACT and b in EXACT:
        return max(a, b, key=_EXACT_ORDER.index)
    if a in TEMPORAL and b in TEMPORAL:
        return TIMESTAMP
    raise AssertionError((a, b))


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
    unique: tuple[str, ...] = ()    # a table's UNIQUE columns
    # A table's foreign keys: (column, referenced table, its key column).
    refs: tuple[tuple[str, str, str], ...] = ()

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
    # Whether the node's narrow integer result can leave its type: no value,
    # which a gnitz view reads as NULL and a plain query raises on.
    overflows = False

    def children(self) -> tuple["Expr", ...]:
        return ()

    def walk(self):
        yield self
        for c in self.children():
            yield from c.walk()


class Strict(Expr):
    """A node that is NULL exactly when one of its operands is, or its result
    overflows."""

    @property
    def nullable(self) -> bool:
        return self.overflows or any(c.nullable for c in self.children())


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
    def overflows(self) -> bool:
        # A sum, difference or product can, and a quotient by -1.
        if self.type not in NARROW:
            return False
        return self.op in "+-*" or (self.op == "/" and (not isinstance(self.b, Lit) or self.b.value == -1))

    @property
    def nullable(self) -> bool:
        # A zero divisor gives NULL in a gnitz view.
        return super().nullable or self.op in "/%"

    def children(self):
        return (self.a, self.b)


@dataclass(frozen=True)
class Neg(Strict):
    a: Expr

    @property
    def type(self):
        return self.a.type

    @property
    def overflows(self):
        # The least value of a narrow integer negates out of its type.
        return self.type in NARROW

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
    ci: bool = False                # ILIKE
    type: str = BOOL

    def children(self):
        return (self.a,)


@dataclass(frozen=True)
class Func(Strict):
    """A scalar function whose NULL behaviour is "NULL in, NULL out", except
    COALESCE, GREATEST and LEAST, which are NULL only when every argument is,
    CONCAT, which skips a NULL, and NULLIF, which makes one."""
    name: str
    args: tuple[Expr, ...]
    type: str

    @property
    def nullable(self):
        if self.name in ("COALESCE", "GREATEST", "LEAST"):
            return all(a.nullable for a in self.args)
        if self.name == "CONCAT":
            return False
        if self.name == "NULLIF":
            return True
        return super().nullable

    @property
    def overflows(self):
        return self.name == "ABS" and self.type in NARROW

    def children(self):
        return self.args


@dataclass(frozen=True)
class Extract(Strict):
    field: str                      # YEAR MONTH DAY HOUR MINUTE DOW DOY QUARTER
    a: Expr
    type: str = INT

    def children(self):
        return (self.a,)


@dataclass(frozen=True)
class DateTrunc(Strict):
    unit: str                       # year month day hour
    a: Expr
    type: str = TIMESTAMP

    def children(self):
        return (self.a,)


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
    def overflows(self):
        return narrows_int(self.a.type, self.type)

    @property
    def nullable(self):
        # A value that does not fit the target type casts to NULL in a gnitz view.
        return super().nullable or (self.type in INTEGRAL and self.a.type not in INTEGRAL)

    def children(self):
        return (self.a,)


RANKS = frozenset({"ROW_NUMBER", "RANK", "DENSE_RANK"})


@dataclass(frozen=True)
class Order:
    """One ORDER BY item: `nulls` is "FIRST", "LAST" or None for the default."""
    expr: Expr
    desc: bool
    nulls: str | None = None


@dataclass(frozen=True)
class Agg(Expr):
    """An aggregate, or with `window` set a window call over `partition` and
    `order`; a rank is a window call only."""
    fn: str                         # COUNT SUM MIN MAX AVG BOOL_AND BOOL_OR, or a rank; arg None = COUNT(*)
    arg: Expr | None
    distinct: bool = False
    window: bool = False
    partition: tuple[Expr, ...] = ()
    order: tuple["Order", ...] = ()

    @property
    def type(self):
        if self.fn in RANKS or self.fn == "COUNT":
            return INT
        if self.fn == "AVG":
            return DOUBLE
        if self.fn == "SUM" and self.arg.type in INTEGRAL:
            # A sum of integers is a BIGINT, whatever their width.
            return INT
        return self.arg.type

    @property
    def nullable(self):
        return not (self.fn in RANKS or self.fn == "COUNT")

    def children(self):
        arg = (self.arg,) if self.arg is not None else ()
        return (*self.partition, *(o.expr for o in self.order), *arg)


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
    order: tuple[Order, ...] = ()
    limit: int | None = None
    offset: int | None = None


@dataclass(frozen=True)
class SetOp:
    op: str                         # UNION INTERSECT EXCEPT
    all: bool
    left: Select
    right: Select


def can_raise(e: Expr) -> bool:
    """Whether evaluating `e` outside a view can be an error: a division by
    what may be zero, or a narrow integer result outside its type."""
    return any(n.overflows or (isinstance(n, Arith) and n.op in "/%" and not (
        isinstance(n.b, Lit) and n.b.value not in (0, None))) for n in e.walk())


def is_constant(e: Expr) -> bool:
    """No column and no subquery in it: the same value for every row."""
    return not any(isinstance(n, (Col, Exists, InSub, Quant, Scalar)) for n in e.walk())


def output_columns(q) -> list[Column]:
    if isinstance(q, SetOp):
        left, right = output_columns(q.left), output_columns(q.right)
        return [Column(a.name, join_type(a.type, b.type), a.nullable or b.nullable) for a, b in zip(left, right)]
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
