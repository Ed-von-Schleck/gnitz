//! Scalar binding: the one `Expr → BExpr<R>` recursion, parametrized by a leaf
//! ([`LeafBinder`]) that makes every schema-aware decision, the leaf-free constant
//! decoder ([`bind_constant`]), and the leaf over one relation's columns
//! ([`bind_single_table`]).

use std::convert::Infallible;

use crate::agg::{AggArg, AggFunc};
use crate::ast_util::{
    AggCall, CallSurface, PlainCall, classify_agg_call, col_ref_parts, peel_nested, single_part_ident,
};
use crate::error::{GnitzSqlError, reject_if, unsupported_clause};
use crate::expr_lower::fold_constant;
use crate::ir::{
    BExpr, BOOL, BinOp, BoundExpr, FloatUnaryOp, LeafTyping, NumFunc, NumLit, STR_FUNC_NAMES, StrArg, StrFunc, TrimMode,
};
use crate::literal::{decimal_of_number_text, invalid_literal, parse_bool, parse_temporal};
use crate::rules::single_relation_col_idx;
use crate::types::sql_col_type;
use gnitz_core::Schema;
use gnitz_expr::{CalendarOp, LikePattern};
use gnitz_wire::{ColType, ColumnDef};
use sqlparser::ast::{
    BinaryOperator, CaseWhen, CeilFloorKind, DataType, DateTimeField, Expr, Function, InTarget, TrimWhereField,
    TypedString, UnaryOperator, Value, WindowType,
};

impl AggCall<'_> {
    /// The argument this call folds, bound through `leaf`. Under `FILTER (WHERE
    /// cond)` that is the argument where `cond` holds and NULL elsewhere, which
    /// every aggregate skips, so a row whose `cond` is false or NULL takes no
    /// part. A plain `COUNT` reads only its argument's null-ness, so it folds a
    /// `TRUE` for each row it counts instead of a copy of the argument.
    pub(crate) fn bind<R: Clone>(self, leaf: &dyn LeafBinder<R>) -> Result<AggArg<BExpr<R>>, GnitzSqlError> {
        let arg = self.arg.try_map(|e| bind_structural(e, leaf))?;
        let Some(cond) = self.filter else {
            return Ok(arg);
        };
        let cond = bind_structural(cond, leaf)?;
        let only = |when: BExpr<R>, then: BExpr<R>| BExpr::Case {
            branches: vec![(when, then)],
            else_: Box::new(BExpr::LitNull),
        };
        Ok(match arg {
            AggArg::Star => AggArg::All(only(cond, BExpr::LitBool(true))),
            AggArg::All(x) if self.func == AggFunc::Count => {
                let when = match null_test(x, false, leaf) {
                    BExpr::LitBool(true) => cond,
                    present => BExpr::bin(cond, BinOp::And, present),
                };
                AggArg::All(only(when, BExpr::LitBool(true)))
            }
            AggArg::All(x) => AggArg::All(only(cond, x)),
            AggArg::Distinct(x) => AggArg::Distinct(only(cond, x)),
        })
    }
}

/// A WHERE / ON clause as its bound conjunct list — the one home of that shape,
/// which every access recognizer and predicate compiler reads. Bound whole, then
/// split at every top-level `AND`, so a desugar that produces one (BETWEEN)
/// contributes its conjuncts like the written ones.
pub(crate) fn bind_conjuncts<R: Clone>(expr: &Expr, leaf: &dyn LeafBinder<R>) -> Result<Vec<BExpr<R>>, GnitzSqlError> {
    Ok(bind_structural(expr, leaf)?.conjuncts())
}

/// The schema-aware leaves of `bind_structural`, generic over the leaf reference
/// type `R` (the `ColRef` payload). [`LeafTyping`] is how a reference it handed
/// out is declared, which [`nullness`] folds a test by.
pub(crate) trait LeafBinder<R>: LeafTyping<R> {
    /// A whole expression this leaf's context names, claimed before the recursion
    /// descends into it — a GROUP BY key over a grouped relation. `None` recurses
    /// as usual, so declining cannot mask the recursion's own error.
    fn bind_node(&self, _e: &Expr) -> Option<BExpr<R>> {
        None
    }
    /// A column reference, as its written qualifier and name.
    fn bind_column(&self, qual: Option<&str>, name: &str) -> Result<BExpr<R>, GnitzSqlError>;
    /// An aggregate call. Only a grouped body hosts one.
    fn bind_aggregate(&self, _call: AggCall<'_>) -> Result<BExpr<R>, GnitzSqlError> {
        Err(GnitzSqlError::rejected("aggregate functions are not allowed here"))
    }
    /// A windowed call (`f(…) OVER (…)`). Only a view body's SELECT list, QUALIFY
    /// and ORDER BY admit one; every other context keeps this rejection.
    fn bind_window(&self, _f: &Function, _over: &WindowType) -> Result<BExpr<R>, GnitzSqlError> {
        Err(GnitzSqlError::rejected(
            "window functions (OVER) are only supported in the SELECT list, QUALIFY and ORDER BY of a \
             CREATE VIEW body, and cannot be nested in another window function's operands",
        ))
    }
    /// A call of the current time ([`is_now`]). Only a view body's WHERE, which
    /// reads it off `_system.clock`, admits one.
    fn bind_now(&self, _f: &Function) -> Result<BExpr<R>, GnitzSqlError> {
        Err(now_refused())
    }
    /// A subquery node — `[NOT] EXISTS`, `[NOT] IN (SELECT …)`, a scalar
    /// `(SELECT …)`, or an `ANY`/`ALL`/`SOME` comparison. The default is the
    /// per-kind placement rejection.
    fn bind_subquery(&self, e: &Expr) -> Result<BExpr<R>, GnitzSqlError> {
        Err(unsupported_subquery(e))
    }
}

/// The "no current time here" rejection — the [`LeafBinder::bind_now`] default.
pub(crate) fn now_refused() -> GnitzSqlError {
    GnitzSqlError::rejected(
        "NOW(): the current time is read only in a view body's WHERE clause, \
         compared against an expression over one relation's columns",
    )
}

/// The per-kind "no subquery here" rejection — the [`LeafBinder::bind_subquery`]
/// default.
pub(crate) fn unsupported_subquery(e: &Expr) -> GnitzSqlError {
    GnitzSqlError::rejected(match e {
        Expr::Subquery(_) => "scalar subqueries are not supported",
        Expr::AnyOp { .. } | Expr::AllOp { .. } => "ANY/SOME/ALL subquery comparisons are not supported",
        _ => {
            "[NOT] EXISTS/IN (SELECT …) is only supported in a CREATE VIEW body's \
              WHERE clause or SELECT list"
        }
    })
}

/// SQL literal → `BExpr`. Leaf-free (no `ColRef` produced), so it is generic
/// over `R` without a `Clone` bound. An integer past `i64` binds to `LitWide`
/// up to `u128::MAX`; a fraction, an exponent or a longer integer to
/// [`BExpr::fraction`]'s DECIMAL or DOUBLE literal.
fn bind_literal<R>(v: &Value) -> Result<BExpr<R>, GnitzSqlError> {
    match v {
        Value::Null => Ok(BExpr::LitNull),
        Value::Number(n, _) => {
            if let Ok(i) = n.parse::<i64>() {
                return Ok(BExpr::LitInt(i));
            }
            if n.bytes().all(|b| b.is_ascii_digit())
                && let Ok(mag) = n.parse::<u128>()
            {
                return Ok(BExpr::LitWide(NumLit { mag, neg: false }));
            }
            n.parse::<f64>()
                .map(|v| BExpr::fraction(v, decimal_of_number_text(n)))
                .map_err(|_| GnitzSqlError::rejected(format!("invalid number literal: {n}")))
        }
        Value::SingleQuotedString(s) => Ok(BExpr::LitStr(s.clone())),
        Value::Boolean(b) => Ok(BExpr::LitBool(*b)),
        _ => Err(GnitzSqlError::rejected(format!(
            "value type not supported in expressions: {v:?}"
        ))),
    }
}

/// One relation's columns as a leaf: a reference binds to its schema position,
/// and a written qualifier must name `alias`. Aggregates, window calls and
/// subqueries keep the trait's rejecting defaults.
struct SchemaLeaf<'a> {
    cols: &'a [ColumnDef],
    alias: &'a str,
}

impl LeafTyping<usize> for SchemaLeaf<'_> {
    fn decl(&self, i: &usize) -> (ColType, bool) {
        self.cols.decl(i)
    }
}

impl LeafBinder<usize> for SchemaLeaf<'_> {
    fn bind_column(&self, qual: Option<&str>, name: &str) -> Result<BoundExpr, GnitzSqlError> {
        Ok(BExpr::ColRef(single_relation_col_idx(
            self.cols, self.alias, qual, name,
        )?))
    }
}

/// Bind an expression against one relation's schema under `alias`, the qualifier
/// a written column reference must name: a column to its schema position. It
/// hosts no aggregate, window call or subquery.
pub(crate) fn bind_single_table(expr: &Expr, schema: &Schema, alias: &str) -> Result<BoundExpr, GnitzSqlError> {
    bind_structural(expr, &SchemaLeaf { cols: schema.columns(), alias })
}

/// `CAST(e AS dt)`; a string literal cast to DATE/TIMESTAMP folds to its value,
/// and a string or integer literal cast to BOOLEAN to its.
fn bind_cast<R>(e: BExpr<R>, dt: &DataType) -> Result<BExpr<R>, GnitzSqlError> {
    let to = sql_col_type(dt)?;
    Ok(match e {
        BExpr::LitStr(s) if to == BOOL => {
            BExpr::LitBool(parse_bool(&s).ok_or_else(|| GnitzSqlError::rejected(invalid_literal(to, &s)))?)
        }
        BExpr::LitInt(v) if to == BOOL => BExpr::LitBool(v != 0),
        BExpr::LitStr(s) if to.tc.is_temporal() => BExpr::LitTemporal {
            tc: to.tc,
            v: parse_temporal(to.tc, &s).ok_or_else(|| GnitzSqlError::rejected(invalid_literal(to, &s)))?,
        },
        e => BExpr::Cast { expr: Box::new(e), to },
    })
}

/// `DATE '…'` (and the ODBC `{d '…'}`) is `CAST('…' AS DATE)`.
fn bind_typed_string<R>(ts: &TypedString) -> Result<BExpr<R>, GnitzSqlError> {
    let TypedString { data_type, value, uses_odbc_syntax: _ } = ts;
    match &value.value {
        Value::SingleQuotedString(s) => bind_cast(BExpr::LitStr(s.clone()), data_type),
        v => Err(GnitzSqlError::rejected(format!(
            "{data_type} literal must be a single-quoted string, got {v}"
        ))),
    }
}

/// A unary operator over its bound operand. A negated literal leaves here as the
/// literal `-1`. Unary `+` folds over a numeric literal or NULL and nothing
/// else, as in PostgreSQL: a total identity would accept `+'abc'` and `+(a > 1)`.
fn bind_unary<R>(op: &UnaryOperator, inner: BExpr<R>) -> Result<BExpr<R>, GnitzSqlError> {
    match (op, inner) {
        (UnaryOperator::Minus, inner) => Ok(inner.negate_literal().unwrap_or_else(|inner| BExpr::Func {
            f: NumFunc::Unary(FloatUnaryOp::Neg),
            arg: Box::new(inner),
        })),
        (UnaryOperator::Not, inner) => Ok(BExpr::Not(Box::new(inner))),
        (
            UnaryOperator::Plus,
            inner @ (BExpr::LitInt(_)
            | BExpr::LitDec { .. }
            | BExpr::LitFloat { .. }
            | BExpr::LitWide(_)
            | BExpr::LitNull),
        ) => Ok(inner),
        (o, _) => Err(GnitzSqlError::rejected(format!("unary operator {o} not supported"))),
    }
}

/// The one structural recursion. Needs no schema — every schema-aware decision
/// is a leaf method.
pub(crate) fn bind_structural<R: Clone>(expr: &Expr, leaf: &dyn LeafBinder<R>) -> Result<BExpr<R>, GnitzSqlError> {
    if let Some(claimed) = leaf.bind_node(expr) {
        return Ok(claimed);
    }
    match expr {
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) => {
            let (qual, name) =
                col_ref_parts(expr).ok_or_else(|| GnitzSqlError::rejected("expected a column reference"))?;
            leaf.bind_column(qual, name)
        }
        // The names of [`scalar_calls`] bind here, above the leaf, so no leaf
        // carries them. Any other name is an aggregate's or no function's.
        Expr::Function(f @ Function { over: Some(over), .. }) => leaf.bind_window(f, over),
        Expr::Function(f) => match scalar_call(f) {
            Some((name, call)) => bind_scalar_call(name, call, f, leaf),
            None => match single_part_ident(&f.name) {
                _ if is_now(f) => leaf.bind_now(f),
                Some(n) if VOLATILE_FNS.iter().any(|v| n.eq_ignore_ascii_case(v)) => {
                    Err(GnitzSqlError::rejected(format!(
                        "{}: a non-deterministic function is not supported",
                        n.to_ascii_uppercase()
                    )))
                }
                _ => leaf.bind_aggregate(classify_agg_call(f, CallSurface::Aggregate)?),
            },
        },
        // CEIL/FLOOR are keyword-dispatched by sqlparser into their own AST nodes
        // and never arrive as `Expr::Function` (CEILING, which is not, does).
        Expr::Ceil { expr: e, field } => bind_ceil_floor(FloatUnaryOp::Ceil, "CEIL", e, field, leaf),
        Expr::Floor { expr: e, field } => bind_ceil_floor(FloatUnaryOp::Floor, "FLOOR", e, field, leaf),
        Expr::Cast {
            // A failed cast is already NULL, which is what TRY_CAST/SAFE_CAST mean.
            kind: _,
            expr: e,
            data_type,
            format,
        } => {
            reject_if(format.is_some(), "CAST", "FORMAT")?;
            bind_cast(bind_structural(e, leaf)?, data_type)
        }
        Expr::Extract { field, syntax: _, expr: e } => Ok(BExpr::Calendar {
            op: calendar_field(&field.to_string())
                .ok_or_else(|| GnitzSqlError::rejected(format!("EXTRACT: field {field} is not supported")))?,
            arg: Box::new(bind_structural(e, leaf)?),
        }),
        // SUBSTR and SUBSTRING, the `FROM/FOR` form and the comma form, all
        // arrive as this one keyword-dispatched node; `special`/`shorthand` only
        // record which spelling was written. An absent FROM starts at 1.
        Expr::Substring {
            expr: e,
            substring_from,
            substring_for,
            special: _,
            shorthand: _,
        } => {
            let mut args = vec![
                bind_structural(e, leaf)?,
                match substring_from {
                    Some(f) => bind_structural(f, leaf)?,
                    None => BExpr::LitInt(1),
                },
            ];
            if let Some(l) = substring_for {
                args.push(bind_structural(l, leaf)?);
            }
            Ok(BExpr::StrCall { f: StrFunc::Substr, args })
        }
        Expr::Trim {
            trim_where,
            trim_what,
            expr: e,
            trim_characters,
        } => {
            reject_if(trim_characters.is_some(), "TRIM", "the (… , <characters>) form")?;
            Ok(BExpr::TrimCall {
                s: Box::new(bind_structural(e, leaf)?),
                mode: match trim_where {
                    Some(TrimWhereField::Leading) => TrimMode::Leading,
                    Some(TrimWhereField::Trailing) => TrimMode::Trailing,
                    Some(TrimWhereField::Both) | None => TrimMode::Both,
                },
                set: trim_set(trim_what.as_deref())?,
            })
        }
        // `POSITION(needle IN hay)` is `STRPOS(hay, needle)` with its arguments
        // the other way round.
        Expr::Position { expr: needle, r#in: hay } => Ok(BExpr::StrCall {
            f: StrFunc::Pos,
            args: vec![bind_structural(hay, leaf)?, bind_structural(needle, leaf)?],
        }),
        // `a IS [NOT] DISTINCT FROM b` is the null-safe `<>` (`=`): with a NULL
        // on either side the null flags are compared instead of the values —
        // `CASE WHEN a IS NULL OR b IS NULL THEN (a IS NULL) <> (b IS NULL) ELSE a <> b END`
        // — so every branch is definite and the two polarities are one shape.
        Expr::IsDistinctFrom(a, b) | Expr::IsNotDistinctFrom(a, b) => {
            let op = if matches!(expr, Expr::IsDistinctFrom(..)) {
                BinOp::Ne
            } else {
                BinOp::Eq
            };
            let (a, b) = (bind_structural(a, leaf)?, bind_structural(b, leaf)?);
            // Two never-NULL operands make the null branch dead, so the whole
            // CASE is the plain comparison.
            if let (Nullness::Never, Nullness::Never) = (nullness(&a, leaf), nullness(&b, leaf)) {
                return Ok(BExpr::bin(a, op, b));
            }
            let (a_null, b_null) = (null_test(a.clone(), true, leaf), null_test(b.clone(), true, leaf));
            let cmp = BExpr::bin(a, op, b);
            Ok(BExpr::Case {
                branches: vec![(
                    BExpr::bin(a_null.clone(), BinOp::Or, b_null.clone()),
                    BExpr::bin(a_null, op, b_null),
                )],
                else_: Box::new(cmp),
            })
        }
        // LIKE and ILIKE differ only in `ci`.
        Expr::Like {
            negated,
            any,
            expr: subject,
            pattern,
            escape_char,
        }
        | Expr::ILike {
            negated,
            any,
            expr: subject,
            pattern,
            escape_char,
        } => {
            reject_if(*any, "LIKE", "ANY")?;
            let escape = like_escape(escape_char.as_deref())?;
            let node = BExpr::Like {
                s: Box::new(bind_structural(subject, leaf)?),
                pattern: like_pattern(pattern, escape)?,
                ci: matches!(expr, Expr::ILike { .. }),
            };
            Ok(maybe_negate(node, *negated))
        }
        Expr::IsNull(i) => Ok(null_test(bind_structural(i, leaf)?, true, leaf)),
        Expr::IsNotNull(i) => Ok(null_test(bind_structural(i, leaf)?, false, leaf)),
        // `b IS [NOT] TRUE/FALSE` is definite where `b` is NULL: a CASE whose
        // one test is `b` or `NOT b`, neither of which a NULL takes.
        Expr::IsTrue(i) | Expr::IsNotTrue(i) | Expr::IsFalse(i) | Expr::IsNotFalse(i) => {
            let b = bind_structural(i, leaf)?;
            let test = match expr {
                Expr::IsTrue(_) | Expr::IsNotTrue(_) => b,
                _ => BExpr::Not(Box::new(b)),
            };
            let holds = matches!(expr, Expr::IsTrue(_) | Expr::IsFalse(_));
            Ok(BExpr::Case {
                branches: vec![(test, BExpr::LitBool(holds))],
                else_: Box::new(BExpr::LitBool(!holds)),
            })
        }
        // `b IS [NOT] UNKNOWN` is `IS [NOT] NULL` over a BOOLEAN.
        Expr::IsUnknown(i) | Expr::IsNotUnknown(i) => {
            let b = bind_structural(i, leaf)?;
            let ty = b.infer_ty(leaf);
            if ty != BOOL && !matches!(b, BExpr::LitNull) {
                return Err(GnitzSqlError::rejected(format!(
                    "IS UNKNOWN takes a BOOLEAN, not {ty}; use IS NULL"
                )));
            }
            Ok(null_test(b, matches!(expr, Expr::IsUnknown(_)), leaf))
        }
        Expr::Nested(i) => bind_structural(i, leaf),
        Expr::Value(vws) => bind_literal(&vws.value),
        Expr::TypedString(ts) => bind_typed_string(ts),
        // Searched CASE binds each `(condition, result)`; the simple-operand form
        // desugars each WHEN value `w` to `operand = w`. A missing ELSE is the
        // implicit ELSE NULL.
        //
        // The operand binds once and is cloned per branch. Re-binding it is not
        // the same thing: each bind of a subquery records a second subquery,
        // which decorrelation joins a second time.
        Expr::Case {
            operand,
            conditions,
            else_result,
            case_token: _,
            end_token: _,
        } => {
            let operand = operand.as_deref().map(|op| bind_structural(op, leaf)).transpose()?;
            let mut branches = Vec::with_capacity(conditions.len());
            for CaseWhen { condition, result } in conditions {
                let cond = match &operand {
                    Some(op) => BExpr::bin(op.clone(), BinOp::Eq, bind_structural(condition, leaf)?),
                    None => bind_structural(condition, leaf)?,
                };
                branches.push((cond, bind_structural(result, leaf)?));
            }
            let else_ = match else_result {
                Some(e) => bind_structural(e, leaf)?,
                None => BExpr::LitNull,
            };
            Ok(BExpr::Case { branches, else_: Box::new(else_) })
        }
        Expr::BinaryOp { left, op, right } => {
            let l = bind_structural(left, leaf)?;
            let r = bind_structural(right, leaf)?;
            Ok(BExpr::bin(l, map_binop(op)?, r))
        }
        Expr::UnaryOp { op, expr } => bind_unary(op, bind_structural(expr, leaf)?),
        // `e BETWEEN lo AND hi` ≡ `e >= lo AND e <= hi`; NOT BETWEEN negates it.
        // NULL semantics are SQL-correct under either form (a NULL operand makes
        // the AND NULL, and NOT(NULL) is NULL → the row is excluded). The subject
        // binds once and is cloned, for the simple-CASE operand's reason above.
        Expr::Between { expr: e, negated, low, high } => {
            let subject = bind_structural(e, leaf)?;
            let ge = BExpr::bin(subject.clone(), BinOp::Ge, bind_structural(low, leaf)?);
            let le = BExpr::bin(subject, BinOp::Le, bind_structural(high, leaf)?);
            Ok(maybe_negate(BExpr::bin(ge, BinOp::And, le), *negated))
        }
        // `e IN (l)` IS `e = l` — the same structural desugar as BETWEEN above. Two or
        // more items keep the faithful `InList` node for lowering to shape. `NOT IN`
        // wraps whichever node the arity picked.
        Expr::In { global: true, .. } => Err(unsupported_clause("IN", "GLOBAL")),
        Expr::In {
            expr: e,
            target: InTarget::List(list),
            negated,
            global: false,
        } => {
            let node = match list.as_slice() {
                [] => return Err(GnitzSqlError::rejected("IN with an empty list")),
                [only] => BExpr::bin(bind_structural(e, leaf)?, BinOp::Eq, bind_structural(only, leaf)?),
                _ => BExpr::InList {
                    inner: Box::new(bind_structural(e, leaf)?),
                    items: list
                        .iter()
                        .map(|it| bind_structural(it, leaf))
                        .collect::<Result<Vec<_>, _>>()?,
                },
            };
            Ok(maybe_negate(node, *negated))
        }
        // Subquery placement is the leaf's decision.
        Expr::Exists { .. }
        | Expr::In { target: InTarget::Subquery(_), .. }
        | Expr::Subquery(_)
        | Expr::AnyOp { .. }
        | Expr::AllOp { .. } => leaf.bind_subquery(expr),
        // Rendered as SQL, never `Debug`: the parser's `Debug` is a wall of
        // spans, and the reader wants the form they wrote.
        _ => Err(GnitzSqlError::rejected(format!("expression not supported: {expr}"))),
    }
}

/// The bytes a TRIM strips: an ASCII string literal, defaulting to a single
/// space. The set is compile-time data, so a NULL one is rejected here, where
/// PostgreSQL's `btrim(s, NULL)` is NULL per row.
fn trim_set(trim_what: Option<&Expr>) -> Result<String, GnitzSqlError> {
    let Some(e) = trim_what else {
        return Ok(" ".to_string());
    };
    let bad = || GnitzSqlError::rejected("TRIM: the characters to trim must be an ASCII string literal");
    literal_expr_string(e).filter(|s| s.is_ascii()).ok_or_else(bad)
}

/// The `NOT` wrapper the negatable predicates (BETWEEN, IN, LIKE, a subquery's
/// `NOT EXISTS` / `NOT IN`) share.
pub(crate) fn maybe_negate<R>(node: BExpr<R>, negated: bool) -> BExpr<R> {
    if negated { BExpr::Not(Box::new(node)) } else { node }
}

/// The string a compile-time-data position (TRIM's byte set, LIKE's pattern)
/// spells, read through [`bind_constant`] so `TRIM(s, ('ab'))` reads like
/// `TRIM(s, 'ab')`. `None` for anything else.
fn literal_expr_string(e: &Expr) -> Option<String> {
    match bind_constant(e) {
        Ok(BExpr::LitStr(s)) => Some(s),
        _ => None,
    }
}

/// The one decoder for a constant position: a literal, parenthesized, signed and
/// cast as written, read by the binder's own literal rules, so a VALUES cell and
/// a WHERE operand cannot disagree on one. A cast or sign the binder does not
/// fold to a literal is evaluated by [`fold_constant`], as the same expression
/// over a column would be.
pub(crate) fn bind_constant(e: &Expr) -> Result<BExpr<Infallible>, GnitzSqlError> {
    bind_constant_into(e, None)
}

/// [`bind_constant`] of a value assigned into column `into` (a VALUES cell): a
/// cast or sign over a literal folds to the column's value, assigned as a
/// computed value is.
pub(crate) fn bind_constant_into(e: &Expr, into: Option<&ColumnDef>) -> Result<BExpr<Infallible>, GnitzSqlError> {
    let tree = constant_tree(e, e)?;
    if tree.is_literal() {
        Ok(tree)
    } else {
        fold_constant(&tree, into)
    }
}

/// The bound form of `e`, a constant expression inside `whole`: literals under
/// signs and casts.
fn constant_tree(e: &Expr, whole: &Expr) -> Result<BExpr<Infallible>, GnitzSqlError> {
    match peel_nested(e) {
        Expr::Value(v) => bind_literal(&v.value),
        Expr::TypedString(ts) => bind_typed_string(ts),
        Expr::UnaryOp {
            op: op @ (UnaryOperator::Minus | UnaryOperator::Plus),
            expr,
        } => bind_unary(op, constant_tree(expr, whole)?),
        Expr::Cast { expr, data_type, format: None, kind: _ } => bind_cast(constant_tree(expr, whole)?, data_type),
        _ => Err(GnitzSqlError::rejected(format!(
            "expected a constant, got the expression: {whole}"
        ))),
    }
}

/// A string literal only, so `s LIKE NULL` is rejected where PostgreSQL
/// evaluates it to NULL.
fn like_pattern(pattern: &Expr, escape: Option<char>) -> Result<LikePattern, GnitzSqlError> {
    let bad = || GnitzSqlError::rejected("LIKE pattern must be a string literal");
    let s = literal_expr_string(pattern).ok_or_else(bad)?;
    LikePattern::encode(&s, escape)
        .ok_or_else(|| GnitzSqlError::rejected("LIKE pattern must not end with escape character"))
}

/// `\` by default, as in PostgreSQL and MySQL; `None` for `ESCAPE ''`.
fn like_escape(escape_char: Option<&Expr>) -> Result<Option<char>, GnitzSqlError> {
    let Some(e) = escape_char else { return Ok(Some('\\')) };
    let bad = || GnitzSqlError::rejected("LIKE: ESCAPE must be a single character or ''");
    let s = literal_expr_string(e).ok_or_else(bad)?;
    let mut chars = s.chars();
    match (chars.next(), chars.next()) {
        (None, _) => Ok(None),
        (Some(c), None) => Ok(Some(c)),
        _ => Err(bad()),
    }
}

/// What a structurally-bound function name binds to.
#[derive(Clone, Copy)]
enum Call {
    Coalesce,
    Nullif,
    /// A unary numeric transform over its single argument.
    Unary(FloatUnaryOp),
    Round,
    /// A binary operator spelled as a call: `MOD(a, b)`, `POWER(a, b)`.
    Binary(BinOp),
    /// GREATEST (`true`) / LEAST (`false`).
    MinMax(bool),
    /// A string function, sized by [`StrFunc::signature`].
    Str(StrFunc),
    /// `IF(c, a, b)`: a one-branch CASE.
    If,
    /// `IFNULL` / `NVL`: two-argument COALESCE.
    Ifnull,
    /// `LTRIM`/`RTRIM`: one argument, or two with a literal trim set.
    Trim1(TrimMode),
    Concat,
    /// `DATE_TRUNC('unit', x)` and `DATE_PART('field', x)`: a literal unit
    /// name, then the temporal operand.
    DateTrunc,
    DatePart,
}

impl Call {
    /// The `(min, max)` argument count this call takes, `max` unbounded when
    /// `None` — the one arity declaration per call. `Ifnull` is a two-argument
    /// `COALESCE`, and this is the only thing that distinguishes them.
    fn arity(self) -> (usize, Option<usize>) {
        match self {
            Call::Coalesce | Call::MinMax(_) | Call::Concat => (1, None),
            Call::Ifnull | Call::Nullif | Call::Binary(_) | Call::DateTrunc | Call::DatePart => (2, Some(2)),
            Call::If => (3, Some(3)),
            Call::Unary(_) => (1, Some(1)),
            Call::Round | Call::Trim1(_) => (1, Some(2)),
            Call::Str(f) => {
                let sig = f.signature();
                // A trailing slot a call need not write may be omitted.
                (sig.iter().filter(|a| a.required()).count(), Some(sig.len()))
            }
        }
    }
}

/// The function names `bind_structural` binds above the leaf, keyed by their SQL
/// spelling (which also names the call in its arity errors), beside the string
/// functions' [`STR_FUNC_NAMES`]. Matched case-insensitively. Read through
/// [`scalar_calls`], the one name→call map, like `AGG_NAMES` is for the
/// aggregates: a name added here reaches every binding context at once.
const SCALAR_CALLS: &[(&str, Call)] = &[
    ("COALESCE", Call::Coalesce),
    ("NULLIF", Call::Nullif),
    ("ABS", Call::Unary(FloatUnaryOp::Abs)),
    ("CEILING", Call::Unary(FloatUnaryOp::Ceil)),
    ("TRUNC", Call::Unary(FloatUnaryOp::Trunc)),
    ("SQRT", Call::Unary(FloatUnaryOp::Sqrt)),
    ("LN", Call::Unary(FloatUnaryOp::Ln)),
    ("LOG", Call::Unary(FloatUnaryOp::Log10)),
    ("EXP", Call::Unary(FloatUnaryOp::Exp)),
    ("SIGN", Call::Unary(FloatUnaryOp::Sign)),
    ("POWER", Call::Binary(BinOp::Pow)),
    ("POW", Call::Binary(BinOp::Pow)),
    ("ROUND", Call::Round),
    ("MOD", Call::Binary(BinOp::Mod)),
    ("GREATEST", Call::MinMax(true)),
    ("LEAST", Call::MinMax(false)),
    ("IF", Call::If),
    ("IFNULL", Call::Ifnull),
    ("NVL", Call::Ifnull),
    ("LTRIM", Call::Trim1(TrimMode::Leading)),
    ("RTRIM", Call::Trim1(TrimMode::Trailing)),
    ("CONCAT", Call::Concat),
    ("DATE_TRUNC", Call::DateTrunc),
    ("DATE_PART", Call::DatePart),
];

/// Functions sqlparser parses into their own expression nodes, which
/// `bind_structural` binds by node.
pub(crate) const KEYWORD_CALLS: &[&str] = &[
    "CAST",
    "CEIL",
    "EXTRACT",
    "FLOOR",
    "POSITION",
    "SAFE_CAST",
    "SUBSTR",
    "TRIM",
    "TRY_CAST",
];

/// Every scalar call by name: [`SCALAR_CALLS`], then the string functions.
fn scalar_calls() -> impl Iterator<Item = (&'static str, Call)> {
    SCALAR_CALLS
        .iter()
        .copied()
        .chain(STR_FUNC_NAMES.iter().map(|&(n, f)| (n, Call::Str(f))))
}

/// The names of [`scalar_calls`].
pub(crate) fn scalar_call_names() -> impl Iterator<Item = &'static str> {
    scalar_calls().map(|(n, _)| n)
}

/// Whether `f` calls the current time, `NOW()` or `CURRENT_TIMESTAMP`, which a
/// view body's WHERE reads off `_system.clock` ([`LeafBinder::bind_now`]).
fn is_now(f: &Function) -> bool {
    single_part_ident(&f.name)
        .is_some_and(|n| n.eq_ignore_ascii_case("NOW") || n.eq_ignore_ascii_case("CURRENT_TIMESTAMP"))
}

/// Whether `e` calls the current time outside a subquery's body, where a
/// subquery's own leaf refuses it.
pub(crate) fn mentions_now(e: &Expr) -> bool {
    crate::ast_util::expr_any(e, &|x| matches!(x, Expr::Function(f) if is_now(f)))
}

/// The clock functions but [`is_now`]'s, and the random functions, beside
/// [`SCALAR_CALLS`] so the name tables live together. Listed to say *why* they
/// are refused, which the unknown-name error they would otherwise take cannot:
/// nothing re-evaluates a coin flip off an input delta, nor a clock off any but
/// `_system.clock`'s, so they are not pending support.
const VOLATILE_FNS: &[&str] = &[
    "CURRENT_DATE",
    "CURRENT_TIME",
    "LOCALTIME",
    "LOCALTIMESTAMP",
    "RANDOM",
    "RAND",
];

/// The calendar field a unit name selects, as `EXTRACT` (which is how
/// sqlparser spells its field) and `DATE_PART` write it. Case and a plural `s`
/// are ignored. `DATE_TRUNC`'s units are this same vocabulary read through
/// [`CalendarOp::trunc_of`], so they are not spelled a second time.
fn calendar_field(name: &str) -> Option<CalendarOp> {
    let n = name.trim().to_ascii_lowercase();
    let n = n.strip_suffix('s').filter(|s| !s.is_empty()).unwrap_or(&n);
    CALENDAR_FIELDS.iter().find(|&&(f, _)| f == n).map(|&(_, op)| op)
}

/// The unit names [`calendar_field`] reads, singular and lowercase.
pub(crate) const CALENDAR_FIELDS: &[(&str, CalendarOp)] = &[
    ("year", CalendarOp::Year),
    ("quarter", CalendarOp::Quarter),
    ("month", CalendarOp::Month),
    ("week", CalendarOp::Week),
    ("isoweek", CalendarOp::Week),
    ("day", CalendarOp::Day),
    ("dow", CalendarOp::Dow),
    ("dayofweek", CalendarOp::Dow),
    ("isodow", CalendarOp::Isodow),
    ("doy", CalendarOp::Doy),
    ("dayofyear", CalendarOp::Doy),
    ("hour", CalendarOp::Hour),
    ("minute", CalendarOp::Minute),
    ("second", CalendarOp::Second),
    ("epoch", CalendarOp::Epoch),
];

fn scalar_call(f: &Function) -> Option<(&'static str, Call)> {
    let n = single_part_ident(&f.name)?;
    scalar_calls().find(|(name, _)| n.eq_ignore_ascii_case(name))
}

/// Bind one of the [`scalar_calls`].
fn bind_scalar_call<R: Clone>(
    name: &str,
    call: Call,
    f: &Function,
    leaf: &dyn LeafBinder<R>,
) -> Result<BExpr<R>, GnitzSqlError> {
    let args = PlainCall::check(f, CallSurface::Scalar(name))?.args(name, call.arity())?;
    match call {
        Call::Coalesce | Call::Ifnull => bind_coalesce(&args, leaf),
        // `NULLIF(a, b)` ≡ `CASE WHEN a = b THEN NULL ELSE a END`.
        Call::Nullif => {
            let a = bind_structural(args[0], leaf)?;
            let b = bind_structural(args[1], leaf)?;
            Ok(BExpr::Case {
                branches: vec![(BExpr::bin(a.clone(), BinOp::Eq, b), BExpr::LitNull)],
                else_: Box::new(a),
            })
        }
        Call::Unary(op) => Ok(BExpr::Func {
            f: NumFunc::Unary(op),
            arg: Box::new(bind_structural(args[0], leaf)?),
        }),
        // The scale is read first, so `ROUND(x, 2.5)` names its own defect.
        Call::Round => {
            let f = match args.get(1).map(|n| round_scale(n)).transpose()? {
                Some(n) if n != 0 => NumFunc::Round(n),
                _ => NumFunc::Unary(FloatUnaryOp::Round),
            };
            Ok(BExpr::Func {
                f,
                arg: Box::new(bind_structural(args[0], leaf)?),
            })
        }
        Call::Binary(op) => {
            let a = bind_structural(args[0], leaf)?;
            let b = bind_structural(args[1], leaf)?;
            Ok(BExpr::bin(a, op, b))
        }
        // Lowering skips a NULL argument, so no argument needs a null-test
        // rewrite and a computed argument is as good as a column.
        Call::MinMax(is_max) => Ok(BExpr::MinMaxN { is_max, args: bind_all(&args, leaf)? }),
        Call::Str(sf) => bind_str_call(sf, &args, leaf),
        Call::If => {
            let c = bind_structural(args[0], leaf)?;
            let a = bind_structural(args[1], leaf)?;
            let b = bind_structural(args[2], leaf)?;
            Ok(BExpr::Case {
                branches: vec![(c, a)],
                else_: Box::new(b),
            })
        }
        // The subject binds before the set is decoded, so `LTRIM(bad, 'x')`
        // names the operand rather than the set.
        Call::Trim1(mode) => Ok(BExpr::TrimCall {
            s: Box::new(bind_structural(args[0], leaf)?),
            mode,
            set: trim_set(args.get(1).copied())?,
        }),
        Call::Concat => Ok(BExpr::ConcatN { args: bind_all(&args, leaf)? }),
        Call::DateTrunc | Call::DatePart => {
            let unit = literal_expr_string(args[0])
                .ok_or_else(|| GnitzSqlError::rejected(format!("{name}: the unit must be a string literal")))?;
            // DATE_TRUNC takes the truncating half of the same vocabulary, so
            // the fields with no truncation (DOW, EPOCH, …) fall out as
            // unsupported units here rather than needing a second table.
            let op = calendar_field(&unit).and_then(|op| match call {
                Call::DateTrunc => op.trunc_of(),
                _ => Some(op),
            });
            Ok(BExpr::Calendar {
                op: op.ok_or_else(|| GnitzSqlError::rejected(format!("{name}: unit {unit:?} is not supported")))?,
                arg: Box::new(bind_structural(args[1], leaf)?),
            })
        }
    }
}

/// A string function call, its omitted trailing slots supplied as the literal
/// defaults [`StrFunc::signature`] declares, so the node carries every defaulted
/// slot (an omitted `IntOpt` stays absent).
fn bind_str_call<R: Clone>(f: StrFunc, args: &[&Expr], leaf: &dyn LeafBinder<R>) -> Result<BExpr<R>, GnitzSqlError> {
    let sig = f.signature();
    let mut bound = bind_all(args, leaf)?;
    bound.extend(
        sig[args.len()..]
            .iter()
            .filter_map(|a| StrArg::default(*a))
            .map(|d| BExpr::LitStr(d.to_string())),
    );
    Ok(BExpr::StrCall { f, args: bound })
}

/// Every argument of a call, bound in written order.
fn bind_all<R: Clone>(args: &[&Expr], leaf: &dyn LeafBinder<R>) -> Result<Vec<BExpr<R>>, GnitzSqlError> {
    args.iter().map(|a| bind_structural(a, leaf)).collect()
}

/// The `n` of `ROUND(x, n)`: an integer literal, optionally signed, in
/// `-15..=15`. f64 carries ~15–17 significant decimal digits, so a wider scale
/// has no digits left to round at.
fn round_scale(e: &Expr) -> Result<i8, GnitzSqlError> {
    let bad = || GnitzSqlError::rejected("ROUND: scale must be an integer literal in -15..=15");
    let BExpr::LitInt(n) = bind_constant(e).map_err(|_| bad())? else {
        return Err(bad());
    };
    i8::try_from(n).ok().filter(|n| (-15..=15).contains(n)).ok_or_else(bad)
}

/// `CEIL(x)` / `FLOOR(x)`. Only the bare-call parse binds: `CEIL(x TO DAY)` and
/// `CEIL(x, 2)` carry a field the node has no place for, so they are rejected
/// rather than having the field dropped.
fn bind_ceil_floor<R: Clone>(
    f: FloatUnaryOp,
    name: &str,
    e: &Expr,
    field: &CeilFloorKind,
    leaf: &dyn LeafBinder<R>,
) -> Result<BExpr<R>, GnitzSqlError> {
    if !matches!(field, CeilFloorKind::DateTimeField(DateTimeField::NoDateTime)) {
        return Err(GnitzSqlError::rejected(format!(
            "{name}: only the plain {name}(x) form is supported"
        )));
    }
    Ok(BExpr::Func {
        f: NumFunc::Unary(f),
        arg: Box::new(bind_structural(e, leaf)?),
    })
}

/// sqlparser binary op → `BinOp` (the single, complete map).
pub(crate) fn map_binop(op: &BinaryOperator) -> Result<BinOp, GnitzSqlError> {
    Ok(match op {
        BinaryOperator::Plus => BinOp::Add,
        BinaryOperator::Minus => BinOp::Sub,
        BinaryOperator::Multiply => BinOp::Mul,
        BinaryOperator::Divide => BinOp::Div,
        BinaryOperator::Modulo => BinOp::Mod,
        BinaryOperator::Eq => BinOp::Eq,
        BinaryOperator::NotEq => BinOp::Ne,
        BinaryOperator::Gt => BinOp::Gt,
        BinaryOperator::GtEq => BinOp::Ge,
        BinaryOperator::Lt => BinOp::Lt,
        BinaryOperator::LtEq => BinOp::Le,
        BinaryOperator::And => BinOp::And,
        BinaryOperator::Or => BinOp::Or,
        BinaryOperator::StringConcat => BinOp::Concat,
        o => return Err(GnitzSqlError::rejected(format!("binary operator {o} not supported"))),
    })
}

/// `COALESCE(args…)` desugars right-to-left into CASE: the first non-NULL operand
/// is the result. Every operand binds; one whose nullness is settled at bind time
/// — a literal, a NOT NULL column — ends or leaves the chain there.
fn bind_coalesce<R: Clone>(args: &[&Expr], leaf: &dyn LeafBinder<R>) -> Result<BExpr<R>, GnitzSqlError> {
    let mut values = bind_all(args, leaf)?;
    let mut out = values.pop().expect("arity checked");
    for v in values.into_iter().rev() {
        out = match nullness(&v, leaf) {
            Nullness::Never => v,
            Nullness::Always => out,
            Nullness::Unknown => BExpr::coalesce(v, out),
        };
    }
    Ok(out)
}

/// What is settled about a bound value's nullness at bind time.
enum Nullness {
    /// Provably never NULL.
    Never,
    /// Provably always NULL — the `LitNull` literal, the one value the prover
    /// reports as nullable *because* it is always NULL.
    Always,
    /// Only the row can tell.
    Unknown,
}

/// A bound value's [`Nullness`], each reference as `leaf` declares it.
fn nullness<R>(value: &BExpr<R>, leaf: &dyn LeafBinder<R>) -> Nullness {
    match value {
        BExpr::LitNull => Nullness::Always,
        v if v.never_null(leaf) => Nullness::Never,
        _ => Nullness::Unknown,
    }
}

/// `value IS [NOT] NULL`, settled at bind time wherever the value's nullness is
/// provable, so a never-null operand costs no test at runtime and a filter over
/// one can be elided whole. Anything else is a `NullTest` over the value.
fn null_test<R>(value: BExpr<R>, want_null: bool, leaf: &dyn LeafBinder<R>) -> BExpr<R> {
    match nullness(&value, leaf) {
        Nullness::Never => BExpr::LitBool(!want_null),
        Nullness::Always => BExpr::LitBool(want_null),
        Nullness::Unknown => BExpr::NullTest { inner: Box::new(value), want_null },
    }
}

#[cfg(test)]
#[path = "tests/bind.rs"]
mod tests;
