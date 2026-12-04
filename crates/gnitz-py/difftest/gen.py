"""Random schemas, rows, writes and queries, drawn through Hypothesis.

The generator draws from the view grammar `docs/src/sql/views.md` admits, and
keeps to the shapes the documentation says are admitted; a refusal is
recorded, not failed (report.py).

Values come from small domains on purpose: keys collide, groups repeat, joins
match, and a retraction hits a row that is there. Doubles are multiples of 1/4
of small magnitude, so every sum, product and average is exact or rounds
identically in every engine, whatever order rows are added in. A narrow
integer column sometimes holds its type's least or greatest value, so its
arithmetic overflows the type; a BIGINT, a DECIMAL and an aggregate never overflow, which
is what each product's bounded operand (a literal, or a column or literal at
depth 0) keeps them from.
"""

from __future__ import annotations

import datetime
from decimal import Decimal

from hypothesis import strategies as st
from sqlast import (
    BOOL,
    DATE,
    DEC3,
    DECIMAL,
    DECIMALS,
    DOUBLE,
    EXACT,
    I16,
    I32,
    INT,
    INTEGRAL,
    KEYABLE,
    NARROW,
    NARROW_RANGE,
    NUMERIC,
    RANKS,
    STORED_KEY,
    TEMPORAL,
    TEXT,
    TIMESTAMP,
    TYPES,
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
    can_raise,
    family,
    is_constant,
    join_type,
    narrows_int,
)

TEXTS = ("", "a", "b", "A", "B", "_", "ab", "a_b", "é", "ba", " a", "b ", "a,b")
LIKE_PATTERNS = ("a%", "%b", "_", "%", "a_b", "%_%", "B%", "")
DATE0 = datetime.date(2026, 1, 1)
TS0 = datetime.datetime(2026, 1, 1)
PAYLOAD_TYPES = (INT, INT, I32, I16, TEXT, DOUBLE, BOOL, DECIMAL, DEC3, DATE, TIMESTAMP)
ORDERED = frozenset(TYPES) - {BOOL}  # types with a range order
TRUTH_AGGS = ("BOOL_AND", "BOOL_OR")
# The argument types each aggregate takes; COUNT takes any.
AGG_TYPES = {
    "SUM": NUMERIC,
    "AVG": NUMERIC,
    "MIN": ORDERED,
    "MAX": ORDERED,
    **dict.fromkeys(TRUTH_AGGS, frozenset({BOOL})),
}
# EXTRACT fields: PostgreSQL takes no time-of-day field from a DATE.
DATE_FIELDS = ("YEAR", "MONTH", "DAY", "DOW", "DOY", "QUARTER")
TS_FIELDS = (*DATE_FIELDS, "HOUR", "MINUTE")
TRUNC_UNITS = ("year", "month", "day", "hour")


def value(draw, t: str, key: bool = False, edges: bool = True):
    """A value of type `t`; with `edges` a narrow integer sometimes its type's
    least or greatest value."""
    if t in INTEGRAL:
        if key:
            return draw(st.integers(-3, 7))
        if t in NARROW and edges and draw(st.integers(0, 3)) == 0:
            lo, hi = NARROW_RANGE[t]
            return draw(st.sampled_from((lo, lo + 1, hi - 1, hi)))
        return draw(st.one_of(st.integers(-5, 5), st.sampled_from((-1000, 1000))) if t == INT else st.integers(-5, 5))
    if t == TEXT:
        return draw(st.sampled_from(TEXTS))
    if t == DOUBLE:
        return draw(st.integers(-40, 40)) / 4
    if t == BOOL:
        return draw(st.booleans())
    if t == DECIMAL:
        return Decimal(draw(st.integers(-999, 999))).scaleb(-2)
    if t == DEC3:
        return Decimal(draw(st.integers(-9999, 9999))).scaleb(-3)
    if t == DATE:
        return DATE0 + datetime.timedelta(days=draw(st.integers(0, 9)))
    if t == TIMESTAMP:
        return TS0 + datetime.timedelta(
            days=draw(st.integers(0, 9)),
            hours=draw(st.sampled_from((0, 1, 13, 23))),
            minutes=draw(st.sampled_from((0, 30))),
        )
    raise AssertionError(t)


def cell(draw, c: Column, key: bool = False):
    if c.nullable and draw(st.integers(0, 3)) == 0:
        return None
    return value(draw, c.type, key)


class Gen:
    """One drawing session over the relations that exist right now."""

    def __init__(self, draw, rels: list[Relation], horizon: int | None = None):
        self.draw = draw
        self.rels = rels
        # The stream pushes so far: a view created now reads a stream's later ones.
        self.horizon = horizon
        self.n = 0

    # ── drawing helpers ─────────────────────────────────────────────────────

    def alias(self) -> str:
        self.n += 1
        return f"r{self.n}"

    def choice(self, seq):
        seq = list(seq)
        return self.draw(st.sampled_from(seq))

    def chance(self, k: int) -> bool:
        """True with probability 1/k."""
        return self.draw(st.integers(0, k - 1)) == 0

    def lit(self, t: str) -> Lit:
        # No edge value: Postgres folds a constant subexpression when it plans
        # a query, raising on an overflow in it even where no row reaches it.
        return Lit(value(self.draw, t, edges=False), t)

    def cols(self, scope, types=None, notnull=False):
        return [(q, c) for q, c in scope if (types is None or c.type in types) and (not notnull or not c.nullable)]

    def col(self, scope, types=None, notnull=False) -> Col | None:
        cands = self.cols(scope, types, notnull)
        if not cands:
            return None
        q, c = self.choice(cands)
        return Col(q, c.name, c.type, c.nullable)

    def buildable(self, need_key=False) -> list[Relation]:
        return [r for r in self.rels if r.buildable and (not need_key or r.kind == "table")]

    def shared_types(self, a, b, types, notnull=False) -> list[str]:
        """The types of `types` both scopes have a column of."""
        return sorted(
            {c.type for _, c in self.cols(a, types, notnull)} & {c.type for _, c in self.cols(b, types, notnull)}
        )

    # ── scalar expressions ──────────────────────────────────────────────────

    def expr(self, scope, t: str, depth: int = 2):
        c = self.col(scope, {t})
        kinds = ["lit"] + (["col", "col", "col"] if c is not None else []) + (["compound"] * 2 if depth > 0 else [])
        k = self.choice(kinds)
        if k == "col":
            return c
        if k == "lit":
            return self.lit(t)
        return self.compound(scope, t, depth - 1)

    def operand(self, scope, t: str):
        """A column or a literal of type `t`: a product's bounded operand."""
        return self.expr(scope, t, 0)

    def compound(self, scope, t: str, depth: int):
        if t == BOOL:
            return self.pred(scope, depth)
        e = lambda tt=t: self.expr(scope, tt, depth)
        null = Lit(None, t)
        shapes = [
            lambda: Case(self.pred(scope, depth), e(), e()),
            lambda: Case(self.pred(scope, depth), e(), null),
            lambda: Func("COALESCE", (e(), e()), t),
            lambda: Func("COALESCE", (null, e()), t),
            lambda: Func("NULLIF", (e(), e()), t),
        ]
        if t in ORDERED:
            shapes.append(lambda: Func(self.choice(("GREATEST", "LEAST")), (e(), e()), t))
        if t in NUMERIC:
            shapes.append(lambda: Func("ABS", (e(),), t))
        if t in EXACT:
            shapes.append(lambda: Neg(e()))
        if t in INTEGRAL:
            shapes += self.integral_shapes(scope, t, depth)
        elif t == DOUBLE:
            # No DECIMAL operand: its hundredths are no binary fraction, and a
            # float sum of them depends on the order rows are added in.
            shapes += [
                lambda: Arith(self.choice("+-"), e(), e(), DOUBLE),
                lambda: Arith("*", e(), Lit(self.choice((0.5, 2.0, -0.25, 3.0)), DOUBLE), DOUBLE),
                lambda: Arith("*", self.operand(scope, DOUBLE), self.operand(scope, DOUBLE), DOUBLE),
                lambda: Arith(self.choice("+-*"), self.operand(scope, INT), self.operand(scope, DOUBLE), DOUBLE),
                lambda: Cast(e(INT), DOUBLE),
                lambda: Arith("/", e(), Lit(self.choice((2.0, 4.0)), DOUBLE), DOUBLE),
                lambda: Func(self.choice(("CEIL", "FLOOR", "SIGN")), (e(),), DOUBLE),
            ]
        elif t in DECIMALS:
            # DECIMAL(6, 3) meets nothing that leaves its 999.999 when stored.
            partner = (
                (lambda: self.operand(scope, DECIMAL))
                if t == DEC3
                else (lambda: self.operand(scope, self.choice(sorted(INTEGRAL))))
            )
            shapes += [
                lambda: Arith(self.choice("+-"), e(), e(), t),
                lambda: Arith(self.choice("+-"), partner(), e(), t),
                lambda: Arith("*", e(), Lit(self.choice((2, 3, -1)), INT), t),
                lambda: Func("ROUND", (e(),), t),
                lambda: Func("ROUND", (e(), Lit(1, INT)), t),
                lambda: Func(self.choice(("CEIL", "FLOOR", "TRUNC")), (e(),), t),
                lambda: Cast(e(DEC3 if t == DECIMAL else DECIMAL), t),
            ]
            if t == DECIMAL:
                shapes.append(lambda: Cast(self.operand(scope, INT), DECIMAL))
        elif t == TEXT:
            shapes += [
                lambda: Concat(e(), e()),
                lambda: Func("UPPER", (e(),), TEXT),
                lambda: Func("LOWER", (e(),), TEXT),
                lambda: Func("SUBSTR", (e(), Lit(1, INT), Lit(self.choice((1, 2)), INT)), TEXT),
                lambda: Func(self.choice(("TRIM", "LTRIM", "RTRIM", "REVERSE")), (e(),), TEXT),
                lambda: Func(
                    "REPLACE", (e(), Lit(self.choice(("a", " ")), TEXT), Lit(self.choice(("", "zz")), TEXT)), TEXT
                ),
                lambda: Func(
                    self.choice(("LPAD", "RPAD")),
                    (e(), Lit(self.choice((1, 3)), INT), Lit(self.choice(("*", "xy")), TEXT)),
                    TEXT,
                ),
                lambda: Func(
                    "SPLIT_PART", (e(), Lit(self.choice((",", "a", " ")), TEXT), Lit(self.choice((1, 2)), INT)), TEXT
                ),
                lambda: Func(self.choice(("LEFT", "RIGHT")), (e(), Lit(self.choice((1, 2)), INT)), TEXT),
                lambda: Func("CONCAT", (e(), e(self.choice((TEXT, INT)))), TEXT),
                lambda: Cast(e(self.choice((INT, I32, DECIMAL, DATE, TIMESTAMP, BOOL))), TEXT),
            ]
        elif t == DATE:
            shapes += [
                lambda: Arith(self.choice("+-"), e(), Lit(self.choice((1, 7, -3, 30)), I32), DATE),
                lambda: Arith("+", e(), self.operand(scope, I16), DATE),
                lambda: Cast(e(TIMESTAMP), DATE),
            ]
        elif t == TIMESTAMP:
            shapes += [
                lambda: DateTrunc(self.choice(TRUNC_UNITS), e()),
                lambda: Cast(e(DATE), TIMESTAMP),
            ]
        out = self.choice(shapes)()
        # Postgres evaluates a constant while it plans, a CASE branch's too, so
        # one that can raise raises over no rows, where gnitz evaluates nothing.
        return self.lit(t) if is_constant(out) and can_raise(out) else out

    def integral_shapes(self, scope, t: str, depth: int) -> list:
        e = lambda tt=t: self.expr(scope, tt, depth)
        small = lambda vals: Lit(self.choice(vals), t)
        narrower = sorted(x for x in INTEGRAL if narrows_int(t, x))
        wider = sorted(x for x in INTEGRAL if narrows_int(x, t))
        shapes = [
            lambda: Arith(self.choice("+-"), e(), e(), t),
            lambda: Arith("*", e(), small((2, 3, -2, 5)), t),
            lambda: Arith("*", e(), self.operand(scope, t), t),
            lambda: Arith("/", e(), small((2, 3, -2, 5, -1)), t),
            lambda: Arith("%", e(), small((2, 3, 5)), t),
            lambda: Arith(self.choice("/%"), e(), e(), t),
            lambda: Func("MOD", (e(), small((2, 3, 5))), t),
            lambda: Cast(e(DOUBLE), t),
            lambda: Cast(e(DECIMAL), t),
        ]
        if narrower:
            shapes += [
                lambda: Arith(self.choice("+-"), self.expr(scope, self.choice(narrower), depth), e(), t),
                lambda: Cast(self.expr(scope, self.choice(narrower), depth), t),
            ]
        if wider:
            shapes.append(lambda: Cast(self.expr(scope, self.choice(wider), depth), t))
        if t == INT:
            shapes += [
                lambda: Func("LENGTH", (e(TEXT),), INT),
                lambda: Func("STRPOS", (e(TEXT), Lit(self.choice(("a", "b")), TEXT)), INT),
                lambda: Extract(self.choice(DATE_FIELDS), e(DATE)),
                lambda: Extract(self.choice(TS_FIELDS), e(TIMESTAMP)),
                lambda: Arith("-", e(DATE), e(DATE), INT),
            ]
        return shapes

    def comparable_type(self, scope) -> str:
        present = sorted({c.type for _, c in scope})
        return self.choice(present) if present else INT

    def partner_type(self, scope, t: str) -> str:
        """The type compared with an operand of type `t`: mostly `t`, now and
        then another of its family the scope has a column of."""
        others = sorted({c.type for _, c in scope} & family(t))
        return self.choice(others) if others and self.chance(3) else t

    def pred(self, scope, depth: int = 1):
        kinds = ["cmp", "cmp", "cmp", "isnull", "between", "inlist"]
        if self.cols(scope, {TEXT}):
            kinds.append("like")
        if self.cols(scope, {BOOL}):
            kinds.append("boolcol")
        if depth > 0:
            kinds += ["and", "or", "not"]
        k = self.choice(kinds)
        if k == "cmp":
            t = self.comparable_type(scope)
            op = self.choice(("=", "<>") if t == BOOL else ("=", "<>", "<", "<=", ">", ">="))
            return Cmp(op, self.expr(scope, t, 1), self.expr(scope, self.partner_type(scope, t), 0))
        if k == "isnull":
            c = self.col(scope) or self.lit(INT)
            return IsNull(c, self.draw(st.booleans()))
        if k == "between":
            t = self.choice(sorted({c.type for _, c in self.cols(scope, ORDERED)}) or [INT])
            return Between(self.expr(scope, t, 0), self.lit(t), self.lit(t))
        if k == "inlist":
            t = self.comparable_type(scope)
            items = tuple(self.lit(t) for _ in range(self.draw(st.integers(1, 3))))
            return InList(self.expr(scope, t, 0), items, self.draw(st.booleans()))
        if k == "like":
            return Like(
                self.col(scope, {TEXT}), self.choice(LIKE_PATTERNS), self.draw(st.booleans()), ci=self.chance(3)
            )
        if k == "boolcol":
            return self.col(scope, {BOOL})
        if k == "not":
            return Not(self.pred(scope, depth - 1))
        return Logic(k.upper(), self.pred(scope, depth - 1), self.pred(scope, depth - 1))

    def maybe_where(self, scope):
        return self.pred(scope, 1) if not self.chance(3) else None

    # ── projections ─────────────────────────────────────────────────────────

    def items(self, scope, lo=1, hi=4, types=None):
        """Output items: mostly plain columns, some expressions."""
        out = []
        for i in range(self.draw(st.integers(lo, hi))):
            if self.chance(3):
                t = self.choice(sorted(types or TYPES))
                e = self.expr(scope, t, 1)
            else:
                e = self.col(scope, types) or self.lit(INT)
            out.append((e, f"c{i}"))
        return tuple(out)

    def order(self, e, desc: bool | None = None) -> Order:
        """`e` in an ORDER BY, its NULL placement written now and then."""
        return Order(e, self.draw(st.booleans()) if desc is None else desc, self.choice((None, None, "FIRST", "LAST")))

    # ── sources ─────────────────────────────────────────────────────────────

    def rel_src(self, need_key=False) -> Rel:
        rel = self.choice(self.buildable(need_key))
        return Rel(rel, self.alias(), self.horizon if rel.kind == "stream" else None)

    def join_src(self):
        a, b = self.rel_src(), self.rel_src()
        kind = self.choice(("INNER", "INNER", "LEFT", "RIGHT", "FULL", "RANGE_INNER", "RANGE_LEFT", "CROSS"))
        src = self.joined(a, b, kind)
        if self.chance(4):
            c = self.rel_src()
            src = self.joined(src, c, self.choice(("INNER", "LEFT")))
        return src

    def key_pair(self, ls, rs):
        """An equality of a left and a right key: one type, or two exact
        numbers of different types; an integer one now and then shifted."""
        types = self.shared_types(ls, rs, KEYABLE)
        lex, rex = self.cols(ls, EXACT), self.cols(rs, EXACT)
        if lex and rex and (not types or self.chance(3)):
            a, b = self.col(ls, EXACT), self.col(rs, EXACT)
        elif types:
            t = self.choice(types)
            a, b = self.col(ls, {t}), self.col(rs, {t})
        else:
            return None
        if a.type in INTEGRAL and self.chance(6):
            a = Arith("+", a, Lit(1, I32), join_type(a.type, I32))
        return Cmp("=", a, b)

    def joined(self, left, right, kind):
        ls, rs = left.scope(), right.scope()
        if kind.startswith("RANGE"):
            types = self.shared_types(ls, rs, INTEGRAL | DECIMALS | {DATE})
            if types:
                t = self.choice(types)
                on = Cmp(self.choice(("<", "<=", ">", ">=")), self.col(ls, {t}), self.col(rs, {t}))
                return Join(kind.removeprefix("RANGE_"), left, right, on)
            kind = "CROSS"
        if kind == "CROSS":
            return Join("CROSS", left, right, None)
        on = self.key_pair(ls, rs)
        if on is None:
            return Join("CROSS", left, right, None)
        if self.chance(4) and (second := self.key_pair(ls, rs)) is not None:
            on = Logic("AND", on, second)
        # A condition on the side an outer join fills with NULLs, or on either
        # side of an inner one, which narrows the rows that match.
        residual = {"INNER": ls + rs, "LEFT": rs, "RIGHT": ls}.get(kind)
        if residual is not None and self.chance(4):
            on = Logic("AND", on, self.pred(residual, 0))
        return Join(kind, left, right, on)

    # ── query shapes ────────────────────────────────────────────────────────

    def view_body(self):
        shapes = [
            "project",
            "join",
            "join",
            "aggregate",
            "aggregate",
            "join_aggregate",
            "distinct",
            "setop",
            "subquery",
            "subquery",
            "scalar",
            "derived",
            "topn",
        ]
        if self.buildable(need_key=True):
            shapes += ["window", "window", "qualify"]
        return getattr(self, "q_" + self.choice(shapes))()

    def capacity_body(self):
        """A capacity-bounded view's body: a filter and projection over a table,
        the shape whose evicted rows gnitz recomputes from stored rows."""
        return self.q_project(self.rel_src(need_key=True))

    def q_project(self, src=None):
        src = src or self.rel_src()
        scope = src.scope()
        return Select(self.items(scope), src, self.maybe_where(scope))

    def q_join(self):
        src = self.join_src()
        scope = src.scope()
        return Select(self.items(scope, 1, 5), src, self.maybe_where(scope))

    def agg_arg(self, scope, types):
        """An aggregate's argument: mostly a column, now and then an expression."""
        if self.chance(3):
            t = self.choice(sorted(types or TYPES))
            return self.pred(scope, 1) if t == BOOL else self.expr(scope, t, 1)
        return self.col(scope, types)

    def aggregate_over(self, src):
        scope = src.scope()
        group = []
        for _ in range(self.draw(st.integers(0, 2))):
            g = self.col(scope, KEYABLE)
            if g is not None and g not in group:
                group.append(g)
        if group and self.chance(4):
            # A group key that is an expression, written the same in the list.
            g = self.choice(group)
            if g.type in INTEGRAL:
                group[group.index(g)] = Arith("%", g, Lit(3, I32), join_type(g.type, I32))
        aggs = []
        for _ in range(self.draw(st.integers(1, 3))):
            fn = self.choice(("COUNT", "COUNT", "SUM", "MIN", "MAX", "AVG", *TRUTH_AGGS))
            if fn == "COUNT" and self.chance(2):
                aggs.append(Agg("COUNT", None))
                continue
            arg = self.agg_arg(scope, AGG_TYPES.get(fn))
            if arg is None:
                aggs.append(Agg("COUNT", None))
                continue
            aggs.append(Agg(fn, arg, self.chance(4) and arg.type != DOUBLE))
        items = tuple((g, f"g{i}") for i, g in enumerate(group)) + tuple((a, f"a{i}") for i, a in enumerate(aggs))
        having = None
        if self.chance(3):
            a = self.choice(aggs)
            if a.type in EXACT:
                having = Cmp(self.choice((">", ">=", "<", "<>")), a, self.lit(a.type))
        return Select(items, src, self.maybe_where(scope), tuple(group), having)

    def q_aggregate(self):
        return self.aggregate_over(self.rel_src())

    def q_join_aggregate(self):
        return self.aggregate_over(self.join_src())

    def q_distinct(self, src=None):
        src = src or self.rel_src()
        scope = src.scope()
        return Select(self.items(scope, 1, 3, KEYABLE), src, self.maybe_where(scope), distinct=True)

    def q_setop(self):
        a = self.rel_src()
        sa = a.scope()
        types = [c.type for _, c in self.cols(sa, KEYABLE)]
        if not types:
            return self.q_project()
        width = self.draw(st.integers(1, min(3, len(types))))
        left_items, want = [], []
        for i in range(width):
            c = self.col(sa, KEYABLE)
            left_items.append((c, f"c{i}"))
            want.append(c.type)
        b = self.rel_src()
        sb = b.scope()
        # An exact column meets any exact one, at the finer type.
        meets = lambda t: (EXACT if t in EXACT else {t}) if self.chance(3) else {t}
        right_items = tuple((self.col(sb, meets(t)) or self.lit(t), f"c{i}") for i, t in enumerate(want))
        left = Select(tuple(left_items), a, self.maybe_where(sa))
        right = Select(right_items, b, self.maybe_where(sb))
        return SetOp(self.choice(("UNION", "INTERSECT", "EXCEPT")), self.draw(st.booleans()), left, right)

    def q_subquery(self):
        outer = self.rel_src()
        os_ = outer.scope()
        inner = self.rel_src()
        is_ = inner.scope()
        k = self.choice(("exists", "in", "not_in", "quant"))
        if k == "exists":
            t = self.choice(self.shared_types(os_, is_, KEYABLE) or [None])
            if t is None:
                # An EXISTS needs a correlation with its outer row.
                return self.q_project()
            where = Cmp("=", self.col(is_, {t}), self.col(os_, {t}))
            if self.chance(2):
                where = Logic("AND", where, self.pred(is_, 0))
            sub = Select(((Lit(1, INT), "one"),), inner, where)
            cond = Exists(sub, self.draw(st.booleans()))
        elif k in ("in", "not_in"):
            notnull = k == "not_in"
            types = self.shared_types(os_, is_, KEYABLE, notnull)
            if not types:
                return self.q_project()
            t = self.choice(types)
            sub = Select(((self.col(is_, {t}, notnull), "v"),), inner, self.maybe_where(is_))
            cond = InSub(self.col(os_, {t}, notnull), sub, k == "not_in")
        else:
            op, q = self.choice(("=", "<>", "<", "<=", ">", ">=")), self.choice(("ANY", "ALL"))
            # `<> ALL` is NOT IN, which a nullable outer operand cannot take.
            outer_notnull = (op, q) == ("<>", "ALL")
            quantifiable = EXACT | TEMPORAL
            types = sorted(
                {c.type for _, c in self.cols(os_, quantifiable, outer_notnull)}
                & {c.type for _, c in self.cols(is_, quantifiable, True)}
            )
            if not types:
                return self.q_project()
            t = self.choice(types)
            sub = Select(((self.col(is_, {t}, True), "v"),), inner, self.maybe_where(is_))
            cond = Quant(self.col(os_, {t}, outer_notnull), op, q, sub)
        where = cond if not self.chance(3) else Logic("AND", cond, self.pred(os_, 0))
        return Select(self.items(os_), outer, where)

    def q_scalar(self):
        outer = self.rel_src()
        os_ = outer.scope()
        inner = self.rel_src()
        is_ = inner.scope()
        fn = self.choice(("SUM", "COUNT", "MIN", "MAX", *TRUTH_AGGS))
        types = AGG_TYPES.get(fn, ORDERED)
        arg = self.col(is_, types if fn == "SUM" else types - {DOUBLE})
        if arg is None:
            fn, arg = "COUNT", None
        where = None
        types = self.shared_types(os_, is_, KEYABLE)
        if types and not self.chance(4):
            t = self.choice(types)
            where = Cmp("=", self.col(is_, {t}), self.col(os_, {t}))
        sub = Select(((Agg(fn, arg), "v"),), inner, where)
        items = (*self.items(os_, 1, 2), (Scalar(sub), "sub"))
        return Select(items, outer, self.maybe_where(os_))

    def q_derived(self):
        inner = self.choice((self.q_project, self.q_aggregate, self.q_join, self.q_setop))()
        d = Derived(inner, self.alias(), self.draw(st.booleans()))
        scope = d.scope()
        return Select(self.items(scope, 1, 3), d, self.maybe_where(scope))

    def ordered_items(self, scope, lo, hi):
        """Output items with at least one that is not a literal, so a total
        order over them exists."""
        items = self.items(scope, lo, hi)
        if all(is_constant(e) for e, _ in items):
            items += ((self.col(scope), f"c{len(items)}"),)
        return items

    def total_order(self, items):
        """ORDER BY every output item that is not a constant (an integer there
        names a position in some engines, `(-1)` included): rows equal on it
        are equal rows, so a cut at any position keeps the same bag in every
        engine."""
        return tuple(self.order(e) for e, _ in items if not is_constant(e))

    def q_topn(self, src=None, cut=True):
        """An ORDER BY with a LIMIT (with `cut` unset, perhaps none) and perhaps an OFFSET."""
        src = src or self.rel_src()
        scope = src.scope()
        items = self.ordered_items(scope, 1, 4)
        return Select(
            items,
            src,
            self.maybe_where(scope),
            order=self.total_order(items),
            limit=self.draw(st.integers(1, 5)) if cut or self.draw(st.booleans()) else None,
            offset=self.draw(st.integers(1, 3)) if self.chance(3) else None,
        )

    def window(self, src: Rel, fn: str | None = None) -> Agg:
        scope = src.scope()
        key = src.key()
        fn = fn or self.choice(("ROW_NUMBER", "RANK", "DENSE_RANK", "SUM", "COUNT", "MIN", "MAX", "AVG", *TRUTH_AGGS))
        ranked = fn in RANKS
        ordered = ranked or not self.chance(3)
        part = ()
        if self.draw(st.booleans()) or not ordered:
            # A window over its whole partition needs a NOT NULL partition key.
            p = self.col(scope, KEYABLE, notnull=not ordered)
            part = (p,) if p is not None else ()
        if not ordered and not part:
            ordered = True
        order = ()
        if ordered:
            order = (self.order(self.col(scope, ORDERED) or key[0]),)
            if fn == "ROW_NUMBER":
                # Numbering among ties is arbitrary in SQL; the key makes it total.
                order += tuple(Order(k, False) for k in key)
        arg = None
        if not ranked and not (fn == "COUNT" and self.chance(2)):
            arg = self.col(scope, AGG_TYPES.get(fn, ORDERED))
            if arg is None:
                fn, arg = "COUNT", None
        return Agg(fn, arg, window=True, partition=part, order=order)

    def q_window(self):
        src = self.rel_src(need_key=True)
        scope = src.scope()
        key = tuple((k, f"k{i}") for i, k in enumerate(src.key()))
        items = key + self.items(scope, 0, 2) + ((self.window(src), "w"),)
        return Select(items, src, self.maybe_where(scope))

    def q_qualify(self):
        src = self.rel_src(need_key=True)
        scope = src.scope()
        items = tuple((k, f"k{i}") for i, k in enumerate(src.key())) + self.items(scope, 0, 2)
        rn = Cmp(self.choice(("<=", "=", "<")), self.window(src, "ROW_NUMBER"), Lit(self.draw(st.integers(1, 3)), INT))
        return Select(items, src, self.maybe_where(scope), qualify=rn)

    # ── plain SELECTs over one relation ─────────────────────────────────────

    def adhoc(self, rel: Relation) -> tuple[Select, bool]:
        """A plain SELECT, and whether its row order is what is checked."""
        src = Rel(rel, self.alias())
        k = self.choice(("filter", "aggregate", "distinct", "ordered"))
        if k == "aggregate":
            return self.aggregate_over(src), False
        if k == "distinct":
            return self.q_distinct(src), False
        if k == "ordered":
            return self.q_topn(src, cut=False), True
        return self.q_project(src), False


# ── schemas ──────────────────────────────────────────────────────────────────


def table_schema(draw, name: str, stream: bool, tables: list[Relation]) -> Relation:
    """A table or stream. A table sometimes has a UNIQUE column, and a foreign
    key onto the single-column key of a table that exists."""
    compound = draw(st.integers(0, 3)) == 0
    pk_cols = [Column("id", draw(st.sampled_from((INT, INT, I32, I16))), False)]
    if compound:
        pk_cols = [Column("k1", INT, False), Column("k2", draw(st.sampled_from(sorted(STORED_KEY))), False)]
    payload = []
    for i in range(draw(st.integers(1, 4))):
        t = draw(st.sampled_from(PAYLOAD_TYPES))
        payload.append(Column(f"{t[0]}{i}", t, draw(st.integers(0, 2)) != 0))
    opts, unique, refs = {}, (), ()
    if not stream:
        if compound and draw(st.booleans()):
            opts["cluster_by"] = ("k1",)
        else:
            opts["replicated"] = draw(st.integers(0, 3)) == 0
            opts["compress"] = draw(st.integers(0, 3)) == 0
        keyed = [c.name for c in payload if c.type in STORED_KEY]
        if keyed and draw(st.integers(0, 3)) == 0:
            unique = (draw(st.sampled_from(keyed)),)
        targets = [t for t in tables if t.kind == "table" and len(t.pk) == 1]
        if targets and draw(st.integers(0, 3)) == 0:
            target = draw(st.sampled_from(targets))
            fk = Column("fk", target.col(target.pk[0]).type, draw(st.booleans()))
            payload.append(fk)
            refs = ((fk.name, target.name, target.pk[0]),)
    return Relation(
        name,
        "stream" if stream else "table",
        tuple(pk_cols + payload),
        pk=tuple(c.name for c in pk_cols),
        opts=opts,
        unique=unique,
        refs=refs,
    )


def rows(draw, rel: Relation, n: int, distinct_keys: bool) -> tuple[tuple, ...]:
    """`n` rows of `rel`, a foreign key drawn from the keys a target holds or
    might."""
    keyed = set(rel.pk) | {fk for fk, _, _ in rel.refs}
    out, seen = [], set()
    for _ in range(n):
        row = tuple(cell(draw, c, key=c.name in keyed) for c in rel.columns)
        key = rel.key_of(row)
        if distinct_keys and key in seen:
            continue
        seen.add(key)
        out.append(row)
    return tuple(out)
