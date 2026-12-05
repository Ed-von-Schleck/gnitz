# Architecture

gnitz has a client side and an engine, which communicate over gnitz's own wire
protocol. The client side consists of the client libraries and the shell. It
parses and plans SQL, and sends each view to the server as a circuit of
operators. The engine is a multi-process [server](../ops/deployment.md) that
compiles and runs circuits and stores relations. It does not include the SQL
planner. Both sides exchange Z-sets, and a client's batch of rows has the same
type as the engine's.

## Processes

```pikchr
C: text "shell, Python and Rust clients"
M: box "master" rad 0.08 wid 1.2in ht 0.4in at (C.x, C.y - 0.75in)
arrow <-> from C.s to M.n " wire protocol" ljust
W1: box "worker 1" rad 0.08 wid 0.9in ht 0.4in at (M.x - 1.65in, M.y - 1.15in)
W2: box "worker 2" same at (M.x - 0.55in, W1.y)
text "…" at (M.x + 0.55in, W1.y)
WN: box "worker N" same at (M.x + 1.65in, W1.y)
R: box dashed rad 0.08 wid 4.5in ht 0.95in at (M.x, W1.y - 0.2in)
arrow <-> from W1.s - (0, 0.12in) to WN.s - (0, 0.12in) "exchange" below
arrow from M.s - (0.35in, 0) down until even with R.n "SAL " rjust
arrow from R.n + (0.35in, 0) up until even with M.s " one ring buffer per worker" ljust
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
longer path is not drawn, and neither is `gnitz-foundation`, which
`gnitz-core` and `gnitz-trace` link.

```pikchr
boxwid = 1.15in
boxht = 0.3in
boxrad = 0.06in
CLI: box "gnitz-cli" mono
PY: box "gnitz-py" mono at CLI + (1.45in, 0)
TOK: box "gnitz-tokio" mono at PY + (1.45in, 0)
SRV: box "gnitz-server" mono at TOK + (1.45in, 0)
DUMP: box "gnitz-dump" mono at CLI - (0, 0.65in)
MIR: box "gnitz-mirror" mono at PY - (0, 0.65in)
SQL: box "gnitz-sql" mono at DUMP - (0, 0.65in)
STORE: box "gnitz-store" mono at (SRV.x, SQL.y)
CORE: box "gnitz-core" mono at SQL - (0, 0.65in)
TRACE: box "gnitz-trace" mono at (SRV.x, CORE.y)
ZSET: box "gnitz-zset" mono at CORE - (0, 0.65in)
EXPR: box "gnitz-expr" mono at ZSET - (0, 0.65in)
WIRE: box "gnitz-wire" mono at (PY.x, EXPR.y)
arrow from CLI.s to DUMP.n
arrow from DUMP.s to SQL.n
arrow from SQL.s to CORE.n
arrow from CORE.s to ZSET.n
arrow from ZSET.s to EXPR.n
arrow from EXPR.e to WIRE.w
arrow from SRV.s to STORE.n
arrow from STORE.s to TRACE.n
arrow from TRACE.s down until even with ZSET then to ZSET.e
arrow from PY.s to MIR.n
arrow from PY.w left 0.12in then down until even with SQL then to SQL.e
arrow from MIR.s down until even with CORE then to CORE.e
line from TOK.s down until even with CORE then left until even with MIR.s
line from SRV.w left 0.15in then down until even with CORE then left until even with TOK.s
arrow from MIR.e right until even with STORE.n - (0.35in, 0) then down until even with STORE.n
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

The engine is built in layers, and each layer depends only on the layers after
it in this table:

| Crate | Layer | Contents |
|---|---|---|
| `gnitz-server` | `runtime` | The processes and their connections |
| | `catalog` | The system tables and DDL |
| | `query` | The circuit compiler, the VM and epoch execution |
| `gnitz-store` | `read` | The read executor |
| | `relation` | The relation registry |
| | `storage` | The LSM |
| `gnitz-trace` | `stream` | The operators that read a trace |
| | `runs` | Sorted runs, the shard file, the cursor |
| `gnitz-zset` | `algebra` | The functions of one Z-set |
| | `repr` | A Z-set as bytes in memory and on the wire |
| | `schema` | Keys, sorting and derived schemas |

Every layer may also use `gnitz-foundation`, `gnitz-wire` and `gnitz-expr`.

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
