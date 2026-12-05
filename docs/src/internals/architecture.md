# Architecture

gnitz has a client side and an engine, which communicate over gnitz's own wire
protocol. The client side consists of the client libraries and the shell. It
parses and plans SQL, and sends each view to the server as a circuit of
operators. The engine is a multi-process [server](../ops/deployment.md) that
compiles and runs circuits and stores relations. It does not include the SQL
planner. Both sides exchange Z-sets, and a client's batch of rows has the same
type as the engine's.

## Processes

```text
      shell, Python and Rust clients
                  │  ▲
                  ▼  │  wire protocol
            ┌──────────────┐
            │    master    │
            └──────────────┘
              │          ▲
          SAL │          │ one ring buffer per worker
              ▼          │
┌──────────┬──────────┬─────┬──────────┐
│ worker 1 │ worker 2 │  …  │ worker N │
└──────────┴──────────┴─────┴──────────┘
 ◄───────────── exchange ─────────────►
```

The master accepts clients and coordinates the workers.
[`--workers`](../ops/deployment.md#workers) sets how many workers there are.
The master sends writes and commands to the workers through the SAL, a shared
append-only log that is also the server's write-ahead log. Each worker replies
through a ring buffer of its own. When an operator needs all rows with the
same key on one worker, the workers send each other rows over the exchange.

Each worker holds its share of every relation and runs every view's circuit
over that share. A table's rows are spread over the workers by a hash of their
key, or of a leading part of the key with `CLUSTER BY`. A `replicated` table is
copied to every worker.

A relation's id is larger than the ids of all relations it reads, so sorting
relations by id puts each one after its dependencies.

## Crates

| Crate | Role |
|-------|------|
| `gnitz-foundation` | Process and OS support: logging, `GNITZ_*` environment overrides, fault injection, the host's RAM and CPU quota, and the counters and random number generator used by tests and benchmarks |
| `gnitz-wire` | The wire protocol and the circuit graph, which client and engine must agree on, and the hash functions both use |
| `gnitz-expr` | The expression evaluator that both client and engine run, and the schema it reads rows through |
| `gnitz-core` | The client core: connection, protocol, the client's schema and batch, and the mirror state machine |
| `gnitz-sql` | The SQL parser, binder and planner |
| `gnitz-tokio` | The Rust async client |
| `gnitz-py` | The Python client, which includes the planner |
| `gnitz-cli` | The shell, `gnitz` |
| `gnitz-dump` | Logical dump and restore |
| `gnitz-zset` | The Z-set kernel: keys, columnar batches and their wire format, and every function of a single Z-set |
| `gnitz-trace` | Traces: sorted runs, the shard file, the cursor that merges runs, and the operators that read a trace |
| `gnitz-store` | The LSM store, the relation registry, and the read executor |
| `gnitz-server` | The server: the circuit compiler, the bytecode VM, epoch execution and the system catalog, and the runtime that drives them |
| `gnitz-mirror` | The store behind a [mirror](../clients/mirrors.md), which a client opens |

`gnitz-zset-testkit`, `gnitz-test-harness` and `gnitz-fuzz` are used only by
tests and fuzzing. The doc comment at the root of each crate describes it in
more detail.

Each arrow points from a crate to a crate it links. A link that follows from a
longer path is not drawn. Every crate above `gnitz-zset` also links
`gnitz-foundation`.

```text
gnitz-cli       gnitz-py          gnitz-tokio     gnitz-server
    │            │    │               │             │      │
    ▼            │    ▼               │             │      │
gnitz-dump       │ gnitz-mirror ──────┼─────────────┼───┐  │
    │            │    │               │             │   ▼  ▼
    ▼            │    │               │             │ gnitz-store
gnitz-sql ◄──────┘    │               │             │      │
    │                 │               │             │      ▼
    ▼                 │               │             │ gnitz-trace
gnitz-core ◄──────────┴───────────────┴─────────────┘      │
    │                                                      │
    ▼                                                      │
gnitz-zset ◄───────────────────────────────────────────────┘
    │
    ▼
gnitz-expr ──► gnitz-wire
```

`gnitz-mirror` is part of the client side but is built on the engine's store.

Two rules decide where code belongs:

- Work on individual rows belongs in `gnitz-zset`, `gnitz-trace` and
  `gnitz-expr`. Every operator, merge, sort, encoder and cursor is in the first
  two, and the expression evaluator is in `gnitz-expr`. The crates above call
  into them once per batch, per run or per key lookup. A loop over rows in a
  higher crate may decide what to do and read rows through the kernel's
  accessors, but it does not compute Z-sets itself. This applies to clients
  too.
- A client links no circuit compiler, VM or catalog. All of them are in
  `gnitz-server`, which is a binary and so cannot be linked.

## The engine's layers

The engine is built in layers, and each layer depends only on the layers below
it:

```text
┌─ gnitz-server ───────────────────────────────────────────────┐
│ runtime    the processes and their connections               │
│ catalog    the system tables and DDL                         │
│ query      the circuit compiler, the VM and epoch execution  │
├─ gnitz-store ────────────────────────────────────────────────┤
│ read       the read executor                                 │
│ relation   the relation registry                             │
│ storage    the LSM                                           │
├─ gnitz-trace ────────────────────────────────────────────────┤
│ stream     the operators that read a trace                   │
│ runs       sorted runs, the shard file, the cursor           │
├─ gnitz-zset ─────────────────────────────────────────────────┤
│ algebra    the functions of one Z-set                        │
│ repr       a Z-set as bytes in memory and on the wire        │
│ schema     keys, sorting and derived schemas                 │
└──────────────────────────────────────────────────────────────┘
  gnitz-foundation, gnitz-wire, gnitz-expr
```

`runtime` also uses `gnitz-core`, because a follower reads from its primary as
a client.

There are two layers of operators. `algebra` holds the functions of a single
Z-set, which both reads and circuits use. `stream` holds the operators that
combine an epoch's change with a cursor over the history of their input. Only
circuits run them, and `gnitz-store` does not refer to them.

The layers inside one crate are not separate compilation units, so a test in
each crate reads its source and checks that no layer refers to a layer above
it. Only `runtime` may end the process. Every layer below it returns its
errors to the caller.
