# Architecture

gnitz has a client side and an engine, which communicate over gnitz's own wire
protocol. The client side consists of the client libraries and the shell. It
parses and plans SQL, and sends each view to the server as a circuit of
operators. The engine is a multi-process [server](../ops/deployment.md) that
compiles and runs circuits and stores relations. It does not include the SQL
planner. Both sides exchange Z-sets, and a client's batch of rows has the same
type as the engine's.

## Processes

A server consists of a master process and a number of worker processes. The
master accepts clients and coordinates the workers. Each worker holds its share
of every relation and runs every view's circuit over that share. A table's rows
are spread over the workers by a hash of their key, or of a leading part of the
key with `CLUSTER BY`. A `replicated` table is copied to every worker.

The master sends writes and commands to the workers through a shared
append-only log, the SAL, which also serves as the server's write-ahead log.
Workers reply to the master through their own ring buffers. When an operator
needs all rows with the same key on one worker, the workers send each other
rows over an exchange.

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

Two rules decide where code belongs:

- Work on individual rows belongs in `gnitz-zset` and `gnitz-trace`. Every
  operator, merge, sort, encoder and cursor is there, and the crates above call
  into them once per batch, per run or per key lookup. A loop over rows in a
  higher crate may decide what to do and read rows through the kernel's
  accessors, but it does not compute Z-sets itself. This applies to clients
  too.
- A client links no circuit compiler, VM or catalog, and the crate graph
  enforces this. Every client links `gnitz-zset`, a client that holds a mirror
  also links `gnitz-trace` and `gnitz-store`, and `gnitz-server` is a binary
  that nothing can link. `gnitz-mirror` is part of the client side but is
  built on the engine's store, and it links neither the planner nor the DBSP
  layer.

## The engine's layers

The engine is built in layers, and each layer depends only on the layers below
it. Three of the boundaries between layers are also crate boundaries:

```text
runtime        → catalog, query, and the crates below
catalog        → query, and the crates below
query          → the crates below
  ── gnitz-server above, gnitz-store below ──
read           → relation, storage, runs, and the kernel
relation       → storage, runs, and the kernel
storage        → runs, and the kernel
  ── gnitz-store above, gnitz-trace below ──
stream         → runs, and the kernel
runs           → the kernel
  ── gnitz-trace above, gnitz-zset below ──
algebra        → repr, schema
repr           → schema
schema           (the bottom layer)
```

`gnitz-foundation`, `gnitz-wire` and `gnitz-expr` are below all of these.

There are two layers of operators. `algebra` holds the functions of a single
Z-set, which both reads and circuits use. `stream` holds the operators that
combine an epoch's change with a cursor over the history of their input. Only
circuits run them, and `gnitz-store` does not refer to them.

The layers inside one crate are not separate compilation units, so a test in
each crate reads its source and checks that no layer refers to a layer above
it. Only `runtime` may end the process. Every layer below it returns its
errors to the caller.
