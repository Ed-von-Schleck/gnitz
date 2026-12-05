# Security Policy

gnitz is pre-alpha and not used in production anywhere.

## Supported versions

Only the latest release receives security fixes. Clients and servers must run
the same release, so taking a fix means upgrading both; a release that changes
the storage format needs a dump and restore (*Backup and upgrades* in the
documentation).

## Reporting a vulnerability

Do not open a public issue. Report privately through GitHub's
[private vulnerability reporting](https://github.com/Ed-von-Schleck/gnitz/security/advisories/new),
with the affected version, the server's command line, steps to reproduce (a
`make fuzz-replay` input is welcome), and what an attacker needs and gains.

A confirmed problem is fixed in a release and disclosed in a GitHub security
advisory once that release is out.

## Scope

There are no roles or per-relation permissions: a client that gets in may run
any statement. The
[security documentation](https://ed-von-schleck.github.io/gnitz/ops/security.html)
describes the rest.

In scope:

- getting in without the configured authentication — access token, client
  certificate, or Unix socket permissions;
- a TLS client accepting a server certificate it should refuse;
- a connection that has not authenticated crashing or hanging the server, or
  holding more than its handshake (TLS, then one HELLO frame of at most 264
  bytes) for longer than `GNITZ_HELLO_TIMEOUT_MS`;
- memory unsafety reachable from frames a client sends a server, or a server
  sends a client — a primary's to its follower included;
- memory unsafety in the shell reading a dump for `\restore`.

Out of scope:

- anything a client that got in may do, including expensive queries and
  `DROP`, and the statements an untrusted dump runs on `\restore`;
- filling the connection cap (`GNITZ_MAX_CONNS`), which counts connections
  still in their handshake;
- an attacker who can write the data directory, its backups, a mirror
  directory, the token file or the binaries;
- the documented limits of authentication: a loopback TLS listener without
  `--auth-tokens` admits every local user; `--allow-unauthenticated` admits
  anyone who can reach the port; a revoked token or reloaded CA applies only
  to connections accepted afterwards; any certificate the client CA signs gets
  in, with no revocation list;
- the dev-only crates and tooling: `gnitz-fuzz`, `gnitz-test-harness`,
  `gnitz-zset-testkit`, benchmarks.
