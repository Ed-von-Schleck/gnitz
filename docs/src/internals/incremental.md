# Incremental maintenance

gnitz implements DBSP. It compiles each view into a circuit of operators. The
circuit takes the change that a write makes to one of the view's sources and
computes the change it makes to the view. The view is never recomputed from
its sources.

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
This makes the term `dA ⋈ dB` of a join zero ([Joins](#joins)).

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

gnitz computes `dA ⋈ z⁻¹(I(dB)) + dB ⋈ z⁻¹(I(dA))`. Each input's change is
joined with the other input's state as it was before the epoch. Because an
epoch has a single source, `dA ⋈ dB` is zero, and this sum equals the first
form of the theorem. Each change is consolidated before it is joined.

The compiler rejects a join in which a source feeds both a change and the state
that change is joined with. Such an epoch would change both inputs at once, and
their product would be lost. The planner therefore computes one side of a
self-join as a separate hidden view, which counts as a source of its own. A
write to the table then reaches the two sides in two epochs, and the second
epoch joins against a state that already includes the first change.

A keyed join emits rows of the form `[join key, left columns…, right
columns…]`, where left and right are the sides as written in the query,
whichever input changed. The join key appears once. A join without a key is a
cross join and can only be `INNER`. Its change is sent to every worker and
joined with that worker's rows of the other side, so an epoch emits
`|change| × |other side|` rows.

## Outer joins

A `LEFT` join emits each row of the preserved side with its matches, or, if it
has none, once with `NULL`s in place of the other side. `RIGHT` is the mirror
image, and `FULL` does both. This is not bilinear, because whether the
`NULL`-filled row exists depends on whether there is a match.

gnitz has no outer-join operator. A left join is computed as the inner join
plus the unmatched rows, filled with `NULL`s. Take a preserved row `x` of
weight `w ≥ 0` whose matches have a total weight of `S ≥ 0`. The unmatched
rows hold `x` at weight `w · [S = 0]`. The engine computes them as the
preserved side minus its matched rows, and clamps the difference at zero where
one row can match several rows on the other side. Any way of computing the
unmatched rows has to meet two requirements:

- It must get the weights right when rows of the preserved side repeat, as they
  can in a `UNION ALL`. Treating a matched row of weight `w` as having weight 1
  would leave a `NULL`-filled copy of it at weight `w − 1`.
- It must be computable on each worker from the rows that worker already has,
  so that the unmatched rows cancel before anything is sent to another worker.

## Non-linear operators

The remaining operators read the integral of their input and need its actual
weights, so the engine consolidates their input first.

Distinct maps every positive weight to 1 and every other weight to 0
(Def 4.3). Its incremental form (Prop 4.7) needs one lookup in the integral for
each changed row. A row enters the output when its weight becomes positive and
leaves it when the weight drops to zero or below.

An aggregate emits, for each group that a change touches, the group's old row
at weight `-1` and its new row at `+1`, that is
`Agg(history + change) − Agg(history)`.

- `COUNT` and an integer `SUM` are linear. The new value is the old value plus
  the change's contribution, and the history is not read. A grouping whose
  aggregates are all of this kind does not consolidate its input.
- `MIN` and `MAX` are not linear. When the current minimum is deleted, the next
  smallest value is needed, so these aggregates keep an index of each group's
  values.
- Float addition is not associative, so a floating-point `SUM` or `AVG` depends
  on the order in which values are added. Its last digits can change with the
  worker count or with the order in which rows arrive.

## Set operations

`UNION`, `INTERSECT` and `EXCEPT`, each with or without `ALL`, and `DISTINCT`
are computed from weights alone. Each is a sum of its inputs, some of them
negated, combined with two clamps on the weight: `distinct` clamps a weight to
`[0, 1]` and `positive_part` clamps it to `[0, ∞)`. Each input is keyed by its
whole row:

```text
UNION ALL      A + B
EXCEPT ALL     positive_part(A − B)
INTERSECT ALL  A − positive_part(A − B)        (the smaller of the two weights)
```

The `DISTINCT` forms apply `distinct` to the result. When only the sign of an
operand's weight matters, the planner drops that operand's own `DISTINCT`. This
rule (Prop 4.5) holds only for inputs without negative weights, which tables
guarantee ([Weights](zsets.md#weights)).

gnitz has no anti-join operator. `positive_part` is used by the set operations
above and for the unmatched rows of range joins, both in outer joins and under
`EXISTS` and `IN`.

## Windows

A `QUALIFY` that bounds a `ROW_NUMBER` used nowhere else becomes a top-N per
partition. Every other window with an `ORDER BY` is an operator that keeps each
partition sorted, grouped by the partition columns. A changed row reads the
rows of its partition that come before it and emits again the rows at or after
it. A window over its whole partition is computed as a join of the rows with a
grouping by partition, so its partition columns follow the rules for join keys.
Outside a top-N, `ROW_NUMBER` orders rows by the `ORDER BY` followed by the
input's unique key, so its input must have a unique key.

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

- A join input that is a table keyed on a leading part of its own key reads the
  table's store, as of the last change the view received, instead of keeping a
  copy.
- A clamp whose input is built from tables' rows by filters, maps, sums and
  negation reads those tables' stores.
- A join that reads a clamp's output reads the clamp's own history.
- A grouping whose output is the view's own rows reads the view's store.
