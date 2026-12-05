# Incremental maintenance

gnitz implements DBSP. It compiles each view into a circuit of operators. The
circuit takes the change that a write makes to one of the view's sources and
computes the change it makes to the view. The view is not recomputed from its
sources when they change.

> The numbered results below cite Budiu et al., *DBSP: Automatic Incremental
> View Maintenance for Rich Query Languages*, [PVLDB 16(7):1601–1614,
> 2023](https://www.vldb.org/pvldb/vol16/p1601-budiu.pdf). The arXiv preprint
> (2203.16684v1) numbers two of them differently: Inversion is Thm 2.22 there,
> and Prop 4.5 is Prop 4.6.

## Changes and states

DBSP works on sequences of Z-sets over time, which the paper calls streams.
They have nothing to do with gnitz's
[streams](../concepts/relations.md#streams). Three operators on these
sequences matter here:

- The integral `I` sums the changes so far, `I(dA)ₜ = dA₀ + … + dAₜ`, which
  gives the state they add up to.
- The differentiator `D` turns a sequence of states back into changes.
- The delay `z⁻¹` shifts a sequence by one step, so `z⁻¹(I(dA))` is the state
  before the current change.

A query becomes incremental in two steps. First, each operator on Z-sets is
lifted to sequences by applying it at every step, `(↑f)(s)[t] = f(s[t])`
(Def 2.3). The incremental form of an operator `Q` on sequences is then
`Q^Δ = D ∘ Q ∘ I` (Def 3.1). Since `D` and `I` are inverses (Thm 2.20,
*Inversion*), the chain rule `(Q₁ ∘ Q₂)^Δ = Q₁^Δ ∘ Q₂^Δ` holds (Prop 3.2), so
each operator in a circuit can be made incremental separately.

gnitz uses this to compile circuits in incremental form directly. Each
operator takes the change to its input and emits the change to its output, and
nothing is ever differentiated. Operators that need the history of an input
read its integral, which gnitz stores as a [trace](#traces). The output of a
circuit is the change to the view.

One run of a view's circuit is an *epoch*. An epoch takes the change from a
single source, so a circuit never sees changes to two of its sources at once.
[Joins](#joins) depend on this.

A view's circuit holds at most one join, grouping, window or combination of set
operations, with the filters and projections around it. Each such operation
nested below it is computed by a hidden view, which the circuit reads as a
source.

## Linear operators

An operator `L` is linear if `L(A + B) = L(A) + L(B)`. Filters, projections and
other maps, negation, and `UNION ALL` are linear. A linear operator is its own
incremental form (Thm 3.3, *Linear*). It is applied to the change directly,
keeps no state, and accepts unconsolidated input.

## Joins

A join is bilinear: an output row's weight is the product of the weights of
the two rows it joins. Thm 3.4 (*Bilinear*) gives its incremental form in terms
of the changes `dA` and `dB` of its two inputs:

```text
(A ⋈ B)^Δ = dA ⋈ dB + z⁻¹(I(dA)) ⋈ dB + dA ⋈ z⁻¹(I(dB))
          = I(dA) ⋈ dB + dA ⋈ z⁻¹(I(dB))
```

Because an epoch has a single source, `dA ⋈ dB` is zero, and the circuit
computes the other two terms of the first form,
`z⁻¹(I(dA)) ⋈ dB + dA ⋈ z⁻¹(I(dB))`.

Each change is consolidated, then joined with the other input's
[trace](#traces). The trace of `B` holds `z⁻¹(I(dB))`, the state of `B` before
the epoch.

The compiler rejects a join in which one source feeds both `dA` and the trace
of `B`. An epoch of that source would change both inputs at once, and the term
`dA ⋈ dB` would be lost. The planner therefore computes one side of a self-join
as a hidden view, which is a source of its own. A write to the table then
reaches the two sides in two epochs, and the second epoch joins against a trace
that already includes the first change.

A join on an equality emits rows of the form `[join key, left columns…, right
columns…]`, whichever input changed. A join without a key is a cross join and
can only be `INNER`. An epoch of it emits `|change| × |other side|` rows.

## Outer joins

A `LEFT` join emits each row of the preserved side with its matches, or, if it
has none, once with `NULL`s in place of the other side. `RIGHT` is the mirror
image, and `FULL` does both. A join on a range alone can only be `LEFT`. This
is not bilinear, because whether the `NULL`-filled row exists depends on
whether there is a match.

gnitz has no outer-join operator. A left join on an equality is the inner join
plus the rows of `A` that match nothing, filled with `NULL`s:

```pikchr
A: text "A"
arrow right 0.3in
J1: box "join" rad 0.08 wid 0.55in ht 0.3in
B: text "B" at J1.s + (0, -0.4in)
arrow from B.n to J1.s
K: box "distinct of" "B's join keys" rad 0.08 fit with .n at B.s + (0, -0.2in)
arrow from B.s to K.n
J2: box "join" rad 0.08 wid 0.55in ht 0.3in with .w at K.e + (0.35in, 0)
arrow from K.e to J2.w
M: box "A − matched" rad 0.08 fit with .w at J2.e + (0.8in, 0)
arrow from J2.e to M.w "matched" above
F: box "fill B's columns" "with NULLs" rad 0.08 fit with .w at M.e + (0.9in, 0)
arrow from M.e to F.w "unmatched" above
S: circle "+" rad 0.13in at (F.x, J1.y)
arrow from J1.e to S.w "pairs" above
arrow from F.n to S.s
arrow from S.e right 0.3in
text "A LEFT JOIN B" with .w at last arrow.end + (0.05in, 0)
arrow from A.s down until even with J2.s + (0, -0.25in) then right until even with J2 then to J2.s
arrow from A.s down until even with M.s + (0, -0.45in) then right until even with M then to M.s
```

The diagram shows the operators on whole relations. The circuit runs the
incremental form of each.

Take a row `x` of `A` of weight `w ≥ 0` whose matches in `B` have a total
weight of `S ≥ 0`. Its unmatched row must have weight `w · [S = 0]`. The
distinct holds each join key of `B` once, so joining `A` with it gives `x` at
weight `w · [S > 0]`, and subtracting that from `A` leaves `w · [S = 0]`.
Where `B` is unique on the join key, the matched rows are taken from the inner
join's rows, and there is no distinct and no second join.

A join with a range condition matches on more than equal keys, so the
distinct of `B`'s keys does not tell whether a row of `A` has a match. Where the
join also has an equality, the inner join's rows, projected onto the columns of
`A`, give each row of `A` at weight `w · S`, and `A` minus those rows, clamped
at zero, is again `w · [S = 0]`. The clamp is left out where `B` is unique on
the equality. In a `LEFT` join on the range alone, a row of `A` matches some
row of `B` exactly when it matches the largest or the smallest value of `B`'s
column, so `A` is joined with that one value, which a `MAX` or `MIN` over `B`
keeps.

`EXISTS` and `IN` keep the matched rows of `A`, computed in the same way, and
`NOT EXISTS` and `NOT IN` its unmatched rows.

## Non-linear operators

Distinct and most aggregates need the net weight of each input row, so the
engine consolidates their input first.

Distinct maps every positive weight to 1 and every other weight to 0
(Def 4.3). Its incremental form (Prop 4.7) needs one lookup in the integral for
each changed row. A row enters the output when its weight becomes positive and
leaves it when the weight drops to zero or below.

An aggregate emits, for each group that a change touches, the group's old row,
if there was one, at weight `-1` and its new row, if there is one, at `+1`,
that is `Agg(history + change) − Agg(history)`.

- Every aggregate but `MIN` and `MAX` is linear. The new value is the old value
  plus the change's contribution, and the history is not read. A grouping
  whose aggregates are all counts and sums of non-float columns does not
  consolidate its input.
- `MIN` and `MAX` need the next smallest value when the current minimum is
  deleted, so they keep an index of each group's values.
- Float addition is not associative, so a floating-point `SUM` or `AVG` depends
  on the order in which values are added. Its last digits can change with the
  worker count or with the order in which rows arrive.

## Set operations

`UNION`, `INTERSECT` and `EXCEPT`, each with or without `ALL`, and `DISTINCT`
are computed from weights alone. Each is a sum of its inputs, some of them
negated, combined with two clamps on the weight: `distinct` clamps a weight to
`[0, 1]` and `positive_part` clamps it to `[0, ∞)`. Rows are compared whole:

```text
UNION ALL      A + B
UNION          distinct(A + B)
EXCEPT ALL     positive_part(A − B)
EXCEPT         positive_part(distinct(A) − B)
INTERSECT ALL  A − positive_part(A − B)        (the smaller of the two weights)
INTERSECT      distinct(A) − positive_part(distinct(A) − B)
```

When only the sign of an operand's weight matters, as for the operands of a
`UNION` (Prop 4.5) and the right operand of an `EXCEPT`, the planner drops that
operand's own `DISTINCT`. This holds only for inputs without negative weights,
which tables guarantee, and streams do while each retraction matches a row its
view received ([Weights](zsets.md#weights)).

gnitz has no anti-join operator. `EXCEPT` is a clamped difference, and the
unmatched rows of an outer join or a `NOT EXISTS` are computed as in
[Outer joins](#outer-joins).

## Windows

A `QUALIFY` that bounds a `ROW_NUMBER` used nowhere else becomes a top-N per
partition. Every other window with an `ORDER BY`, except an aggregate over its
whole partition, is an operator that keeps each partition sorted, grouped by
the partition columns. A changed row reads the rows of its partition that come
before it and emits again the rows at or after it. A window over its whole
partition is computed as a join of the rows with a grouping by partition, so
its partition columns follow the rules for join keys. Outside a top-N,
`ROW_NUMBER` orders rows by the `ORDER BY` followed by the input's unique key,
so its input must have a unique key.

## Traces

An operator's trace is the integral of its input. Each change is added to a
store, and the operator reads the store through a cursor. The cursor merges the
store's runs in memory and on disk as it reads, adds up the weights of equal
rows, and skips rows whose weights add up to zero. This works because every run
is sorted by key and then by the other columns
([Consolidation](zsets.md#consolidation)).

An operator reading a trace sees `z⁻¹(I(A))`, the integral before the current
change. There are two exceptions, which read the integral with the current
change included: the value index of `MIN` and `MAX`, and a clamp that reads
tables' stores.

Some traces are not stores of their own:

- A join on an equality whose input is a table re-keyed on a leading part of
  its own key, and whose change reaches the join without an exchange, reads the
  table's store, as of the last change the view received, instead of keeping a
  copy.
- A clamp whose input is built from tables' rows by filters, maps that keep the
  key, sums and negation reads those tables' stores.
- A join that reads the output of a clamp with a history of its own reads that
  history, clamped as it reads it.
- A grouping whose output is the view's own rows reads the view's store.
