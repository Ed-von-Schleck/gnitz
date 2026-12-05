Never check if failures are pre-existing; as a rule, all tests are green at the start of a session.

Never check or confirm that compilation warnings or Clippy errors/warnings are caused by the current session, always directly fix them.

Use `semble search` (the semble MCP server is installed) to find code by describing what it does or naming a symbol/identifier instead of grep. There are other useful semble commands as well. Prefer it over grep + read every time. Use `semble clear all` to clear a stale index.

gnitz is **pre-alpha** and not used in production anywhere. All development happens on `main`; never branch off.

The fundamental mottos are "ZSets all the way down" and "ZSets over the wire". Never go against these ideas.

**Read before working:**
- Before reasoning about storage, operators, merge paths or keys: `docs/src/internals/` — it overwrites
  standard-database assumptions that are wrong here (weights, identity by (PK, payload), non-unique PKs,
  consolidation order).
- Before building, testing, debugging or benchmarking: `CONTRIBUTING.md`.
- What a crate or subsystem is: its `lib.rs` / `mod.rs` header.
- What gnitz does for a user: `docs/src/`.

**Where facts live.** This file holds instructions only. User-facing behaviour belongs in `docs/src/`,
engine design and cross-cutting contracts in `docs/src/internals/`, development workflow in
`CONTRIBUTING.md`, and a module's mechanisms in its own doc comment, next to the code that would
falsify it. Put new facts there, never here.

**Plans (`plans/`):**
- Never cite a plan path/filename in code, tests, or comments.
- Not ground truth: validate against source/tests/git; only edit the plan named for the task.
- Authoring: state one committed design — no history, no optional/either-or, no "follow-on/future-work" (fold in, spin out a new plan, or drop); include validated snippets; never cross-link plans (state needed facts inline); out-of-scope bugs get their own plan. When a plan is written, all decisions need to be made - no "gates" in plans are allowed.
- Don't write memories about a specific plan (they're transient).

**Comments:**
- Say whether a comment describes current behaviour or a cost the code avoids; a
  counterfactual read as behaviour sends the next reader down the wrong path.
- Scope a contract to what it governs — a claim true only of its own function must not read
  as a system invariant.
