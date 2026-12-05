# Working on gnitz

This file describes how to build, test, measure and release gnitz. How the
engine works is described in the documentation's
[How gnitz works](docs/src/internals/zsets.md) part.

## Prerequisites

Linux with an io_uring kernel (≥ 6.7: `IORING_OP_FUTEX_WAIT`); stable Rust, at
least the workspace's `rust-version`; [`uv`](https://docs.astral.sh/uv/), which
drives Python and `maturin`. On macOS, work in a Linux VM such as
[Lima](https://lima-vm.io).

All development happens on `main`.

## Build targets

`make help` lists every target with its own description. The ones whose
semantics are not obvious from the name:

- **`make verify`** = `fmt-check` + `clippy` (warnings are errors) + `py-lint`
  (ruff over every Python file) + `test`. Run it before every commit; there
  is no CI.
- **`make test`** builds all workspace crates except `gnitz-py` (a pyo3
  extension can't link a test harness). `make test T=name` runs one test;
  `make rust-engine-test` is the faster engine-only loop.
- **`make e2e`** rebuilds *both* the server binary and the Python extension
  (which carries the SQL planner) before running pytest. Maturin does nothing
  when nothing changed, so never skip the rebuild.
- **`make difftest`** holds gnitz to PostgreSQL, DuckDB and SQLite over
  randomly generated histories (`DURATION=` seconds; needs the PostgreSQL
  server binaries). PostgreSQL is the semantic reference: a divergence from it
  is a bug unless `crates/gnitz-py/difftest/intentional.toml` marks it
  `intentional`, and only the project owner marks one. A known bug is listed
  there as `open` so runs keep going while it is unfixed. `make e2e` runs a
  fixed-seed slice of it against DuckDB and SQLite.
- **`make e2e-checked`** runs the suite against release codegen with the Z-set
  layout verifiers left in. Release builds leave the layout verifiers out,
  so run it when the unsafe batch kernels changed or a bug shows only in
  release.
- **`make image`** builds the server's container image, and **`make
  image-test`** boots it as it is deployed. The server refuses to boot without
  io_uring, which every container runtime's default seccomp profile denies, so
  the image runs only under `container/seccomp.json`.
- **`make docs`** builds the documentation in `docs/` with mdBook, which
  `.github/workflows/docs.yml` publishes from `main`. Diagrams are
  [Pikchr](https://pikchr.org) blocks, rendered into the page by
  `mdbook-pikchr`, which `cargo install mdbook-pikchr` installs. Every `sql`
  block in the docs (and in `README.md`) runs in `make e2e`, and every
  `sql,refused` block must be refused there with the error the `text` block
  after it shows, so a planner change that alters what SQL is accepted, or how
  it is refused, updates the docs with it. `make test` fails when a function,
  type, shell meta-command or server option, environment variable or exit code
  is missing from its page.
- **`make demo-gif`** records the README's demo, `docs/demo/demo.gif`, with
  [VHS](https://github.com/charmbracelet/vhs) (needs `vhs`, `ttyd` and
  `tmux`). Nothing checks the GIF, so a change to what the shell prints records
  it again.

The Python extension that ships is the one maturin installs at
`crates/gnitz-py/python/gnitz/_native*.so`. `crates/target/*/libgnitz.so` is
cargo's own output. Nothing links it and it can be arbitrarily stale, so
never measure it.

## Where code and tests go

Each crate's root doc comment says what the crate is, and each subsystem's
`mod.rs` header describes its public interface and internal structure. In the
engine crates, `tests/rungs.rs` reads the source and checks the layering.

- A module's unit tests live in `<dir>/tests/<module>.rs`, attached back with
  `#[cfg(test)] #[path]` so they keep private access; `<dir>/mod.rs`'s own go
  to `<dir>/tests/<dir-name>.rs`. Tests no single module owns live in the
  subsystem's `suites/`, which reaches only that subsystem's surface.
- Test helpers live in each engine crate's `test_support`. A helper stays
  crate-internal unless another crate's tests need it; only then does it go in
  the `shared` part of `gnitz-zset`'s, which is compiled again as
  `gnitz-zset-testkit` and so turns whatever it touches into published API.
- The E2E suite's directories are described in `crates/gnitz-py/tests/README.md`.

## Running E2E tests

Always run E2E with several workers: a single worker skips the exchange and
fan-out paths and misses distributed bugs.

```bash
make e2e                       # rebuilds server and extension, GNITZ_WORKERS=4
make e2e K='joins' WORKERS=1   # pytest -k filter; override worker count
make test T=name               # one Rust test (make rust-engine-test = engine only)
```

When piping `make e2e` or any other command through `| tail`, the exit code is
`tail`'s, not the tests'.

The suite refuses to start on a server binary or extension older than the
newest Rust source, so a bare `uv run pytest` cannot silently test the previous
build. `GNITZ_ALLOW_STALE_BIN=1` overrides it.

## Environment variables

The knobs a development session usually reaches for. Every `GNITZ_*` override
is declared next to the value it overrides, with its default; the ones a server
operator sets are in the documentation's Configuration page.

| Var | Effect |
|-----|--------|
| `GNITZ_WORKERS` | Worker count (Makefile/tests → server `--workers`) |
| `GNITZ_LOG_LEVEL` | `quiet` / `normal` / `verbose` (`debug` = alias) |
| `GNITZ_SERVER_BIN` | The server binary the test suites, a `gnitz` shell given no server, and `gnitz.local_server` run (e.g. aim E2E at the release build) |
| `GNITZ_TARGET` | The server the `gnitz` shell and a Python `connect()` given none dial |
| `GNITZ_RAM_TIER_BYTES` | Per-store RAM-tier ceiling before it spills to a shard; shrink it to reach the disk regime on small data |
| `GNITZ_RECORD_FRAMES` | A directory every client connection of the process records its frames into: fuzz seeds |

## Logs

```bash
make e2e-debug K='<expr>'      # rebuilds first, then runs with GNITZ_LOG_LEVEL=debug at W=4
```

Log lines have the form `<unix seconds>.<ms> <tag> <level> <message>`, where
the tag is `M` for the master and `W0` to `WN` for the workers. For temporary logging use the `gnitz_debug!` / `gnitz_info!` macros,
and remove them before committing.

Everything is under the gitignored `<repo>/tmp`. Copy out what you need before
running again.

- **Session server stderr:** `tmp/server_debug.log`, on disk regardless of
  pytest's capture mode (`-s` does not show it).
- **A test's own server** (the `own_server` fixture): `<data_dir>.log`, stdout
  and stderr of every boot that test ran.
- **Workers:** `<data_dir>/worker_<N>.log`; the session server's are copied to
  `tmp/last_worker_N.log` at teardown.
- **Data dirs:** `tmp/pytest-of-<user>/pytest-<N>/`. A green run deletes them; a
  failed test's is kept for post-mortem. `make clean` reclaims them.

Live tail: `tail -f tmp/pytest-of-*/pytest-*/*/data/worker_*.log`

## Debugging failures

1. **Confirm the suspected path actually runs before debugging why it
   misbehaves.** A plausible model can frame the whole hunt around code that
   never executes; when hypotheses keep diverging or contradicting a confirmed
   symptom, suspect the framing, not the bug's subtlety.
2. **A passing check only rules out the failure it was built to detect.**
   Before concluding that something is correct, check the property that
   defines correctness. In a Z-set engine that property is the weights, so
   comparing which rows are present is not enough. Also ask what a different
   kind of failure would look like.
3. **Confirm the size before optimizing the cost.** A path that is slow only at
   an input size nothing can produce is not slow. Bound the reachable input
   from its producer first.
4. **Log first, never guess.** Rebuilds are expensive, so instrument before
   trying a fix: add temporary `gnitz_debug!` lines at the suspected boundary
   and run with `GNITZ_LOG_LEVEL=debug` and `RUST_BACKTRACE=1`.
5. **Reproduce on a single test** with `pytest <test-file>::<test> -v` at
   `GNITZ_WORKERS=4`, and run it a few times: a flaky failure often points to
   a race that one deterministic run masks.
6. **Read the master and worker logs side by side.** The master log shows what
   was dispatched and the worker logs show what was processed. Look for places
   where their order disagrees.
7. **Use the debug binary.** Release compiles out the debug assertions and the
   layout verifiers, so a corrupt batch flows on silently.
8. **Isolate with 1 worker.** Passing with W=1 but failing with W=4 puts the bug
   in exchange or fan-out, not computation.
9. **Bisect by sub-path.** Disable a new fast path to confirm the bug is in the
   new code.

## Benchmarking

```bash
make bench                              # every scenario, 4 workers
make bench SCENARIO=join,fanout         # knobs: SCENARIO, FAMILY, REGIME, ROWS, WORKERS, LABEL
make bench-compare A=<dir> B=<dir>      # what moved between two results directories
make bench-profile SCENARIO=join        # the same scenario, explained: flamegraphs, syscalls, syncs, mallocs, tick waits
```

Results land in the gitignored `benchmarks/results/`, one directory per run.

A scenario takes one fresh server through a series of phases: a bulk load, a
graceful stop and boot, batches paced by the server's own ticks, small writes
each read back at once, rewrites and deletes, a kill and recovery, and finally
every view created a second time. Every number is measured over one phase, and
a phase ends only when every view is up to date. A push is acknowledged before
its tick runs, so the time a push takes is not the cost of maintaining a
view.

The numbers that count are counts: instructions, syscalls, syncs, bytes
written and shard bytes, each taken per process group (client, master,
workers). Two runs of the same code agree closely on counts but not on
durations, so don't use a duration to decide what a count can decide.
`bench-compare` knows the noise of each metric and prints only changes larger
than it.

Every scenario checks its results. At the end it creates each view a second
time, which computes it from scratch, and compares the two, weights included.
Views with a floating-point aggregate are skipped, since their last digits
depend on the order of additions. A benchmark that computed wrong rows reports
no numbers.

A profile layer helps explain a number, but its own numbers do not count,
because profiling changes what it measures. Each layer gets a run of its
own. The layers need
a kernel that lets an unprivileged `perf` see the whole machine, a readable
tracefs, and `bpftrace` under `sudo -n`; a layer this machine cannot deliver is
refused before anything runs.

`make bench-disk` measures disk use. It runs the scenarios that vary the
shape of the data through each of their storage regimes, and prints for each
store what `gnitz-server --disk-usage <data_dir>` reports (the data directory
by relation, store, LSM level and shard region), the same shards summed by
region class, and how many of the store's rows cancel out.

Workflow: `make bench LABEL=before` → change → `make bench LABEL=after` →
`make bench-compare`; where a number moved and the reason is not obvious,
`make bench-profile` on that scenario.

### Rust micro-benchmarks

`make bench` is end-to-end (full server and IPC), so it can't isolate a tight
in-process loop. For that, the engine carries `#[ignore]`d benchmark tests that
print what they measured and must be run in `--release`.

`make bench-rust` runs the set, `make bench-rust T=<name>` one of them. It
builds the whole workspace in release, so iterate on a single crate with cargo
directly:

```bash
cd crates && cargo test -p gnitz-zset --release <name>_bench \
    -- --ignored --nocapture --test-threads=1
# shards, cursors and stream operators: -p gnitz-trace; LSM, registry and read-executor
# benchmarks: -p gnitz-store; catalog/compiler and reactor/IPC: -p gnitz-server
```

A module's benchmarks live in `<dir>/benches/<module>.rs`, attached the way its
unit tests are and beside them, so they keep private access; no benchmark lives
in a `tests/` file. Name one `*_bench`, mark it `#[ignore]`, and measure only the
hot region: instructions retired when the question is cost, wall-clock time
when it is latency. Wrap anything the optimizer could remove in
`std::hint::black_box`.

## Fuzzing

Everything a network delivers is fuzzed: the frames a client sends a server,
and the frames a server sends back.

```bash
make fuzz-seeds                # record the traffic of every test that drives a server
make fuzz-server JOBS=8        # real servers under AFL++: socket to store, master and workers
make fuzz T=traffic            # in-process under libFuzzer + ASan: traffic, program, reply or hello
make fuzz-replay IN=<file>     # one input, every frame traced
```

How seeds and inputs are built is `gnitz-fuzz`'s crate doc; no corpus is
checked in. A recording replays only against the catalog it was taken on, so a test recorded for seeds
owns its server; the E2E suite gives each test one while `GNITZ_RECORD_FRAMES`
is set. A recording of another wire format version is refused: record again
after a format change.

**A finding** is a server that stops, sends a frame a client cannot decode,
leaves a request unanswered, keeps state no client can read back, or does not
boot again on its own data; or a client that panics, or leaves a request
unanswered, on any reply stream. A refusal is never a finding.

An in-process target is a `*_fuzz` test in a `fuzz/` module beside the code it
reaches, attached as that module's tests and benchmarks are; plain `cargo test`
runs each briefly on random inputs, except one linking `gnitz-fuzz`, which
builds only under `cargo bolero`: its field map hooks every wire decode, and no
test or benchmark build may carry it. Fuzzing needs a nightly toolchain,
`cargo-afl` and `cargo-bolero`.

## Releases

A pushed version tag is a release: the GitHub release with the shell's and the
server's archives and installers, the server image on ghcr.io, the Python
wheels on PyPI and the crates on crates.io. `dist-workspace.toml` configures
it, and `.github/workflows/release.yml` is generated from it by `dist
generate` and is never edited by hand. Jobs that dist does not know about live
in the other workflows, which it calls, except the PyPI and crates.io uploads:
`publish-pypi.yml` and `publish-crates.yml` are workflows of their own, each
trusted by its registry. The first runs once `release.yml` has, the second
beside it on the same tag; either can be run by hand for a tag, and each
file's header says why it runs when it does.

A client speaks only to a server of its own release, so one version moves
everything: the workspace version, the workspace's exact pins on its own crates
and the `gnitz[server]` extra's pin on `gnitz-server` change together, and a
release refuses to build if they disagree. A server opens only a data
directory of its own storage format; data crosses a format change by dump and
restore.
