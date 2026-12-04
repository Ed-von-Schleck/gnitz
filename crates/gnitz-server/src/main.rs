//! GnitzDB's server binary: the DBSP layer — the circuit compiler, the bytecode
//! VM, epoch execution and the system-table catalog — plus the process model,
//! wire protocol and reactor that drive it.
//!
//! Three crates sit beneath it. `gnitz-zset` is the kernel: the schema, the
//! columnar batch and the functions of one Z-set. `gnitz-trace` keeps a Z-set's
//! history as runs, with the cursor over them and the operators that read it.
//! `gnitz-store` keeps Z-sets: the LSM, the relation registry and the `ReadSpec`
//! executor. That split is what makes "a client links no compiler, no VM and no
//! catalog" a fact of the crate graph rather than a convention: a host holding a
//! mirrored view links those three, and nothing in this crate is linkable at all.
//!
//! The three module roots below are the layer ladder: `runtime` over `catalog`
//! over `query` over everything `gnitz-store`, `gnitz-trace` and `gnitz-zset` publish. The submodules under
//! each root are private; what a root re-exports is what it publishes to the
//! rungs above it, scoped `pub(in crate::<root>)` when it publishes to none.
//! There is no crate-root re-export façade: a type's rung is part of what its
//! path says.
//!
//! Unit tests live in `tests/<module>.rs`, attached with `#[path]` to the module
//! they cover, so each stays that module's own `tests` child and reaches its
//! private items.

// Neither rung below `runtime` ends the process; `tests/rungs.rs` covers the
// spellings this lint does not.
#[deny(clippy::exit)]
mod catalog;
#[deny(clippy::exit)]
mod query;
mod runtime;

use gnitz_foundation::gnitz_error;
use gnitz_foundation::log::Level;
use runtime::ServerExit;
use rustls::pki_types::ServerName;
use std::env;
use std::io::{self, Write};
use std::process;

const HELP_TEXT: &str = "\
gnitz-server — GnitzDB database server

Usage:
  gnitz-server [OPTIONS] <data_dir> <socket_path>
  gnitz-server --disk-usage <data_dir>
  gnitz-server --new-token <token_file> <name>

Arguments:
  <data_dir>      Path to the database data directory (created if absent)
  <socket_path>   Path for the Unix domain socket to listen on

Options:
  --workers=N|auto     Number of worker processes (default: 1). `auto` takes
                       one per physical core the process may run on — or per
                       whole CPU of a cgroup CPU quota narrower than that —
                       less one for the master. A boot at a different count
                       than the last relays the data onto the new count.
  --log-level=LEVEL    Set log verbosity: quiet, normal, verbose (default: quiet)
  --tls-listen=IP:PORT Additionally listen for TLS 1.3 clients on this TCP
                       address (port 0 = ephemeral). The bound address is
                       written to <data_dir>/tls_endpoint. A NON-LOOPBACK bind
                       REQUIRES --auth-tokens, --tls-client-ca or
                       --allow-unauthenticated. A loopback bind is turnkey.
  --tls-cert=PEM       Server certificate chain, e.g. Let's Encrypt's
                       fullchain.pem (requires --tls-key and --tls-listen).
                       Without cert+key a self-signed certificate for
                       localhost, 127.0.0.1, ::1 and every --tls-name is
                       minted into <data_dir>/tls_cert.pem (its key into
                       tls_key.pem, owner-only) and kept across boots: a client
                       trusts it with ca=<copy of tls_cert.pem>. Delete both
                       files to mint a new one at the next boot. A bind to one
                       non-loopback address REQUIRES cert+key or --tls-name.
  --tls-key=PEM        Server private key (see --tls-cert)
  --tls-name=NAME[,NAME...]
                       DNS names or IP addresses the minted certificate covers
                       beside loopback: the names clients dial. A kept
                       certificate that does not cover them refuses the boot.
  --auth-tokens=FILE   Require an access token on every TLS connection, loopback
                       included: one of those whose SHA-256 FILE holds, one
                       `<name> <sha256-hex>` line each. Mint one with
                       --new-token. The AF_UNIX socket asks for none: it is
                       gated by filesystem permissions.
  --tls-client-ca=PEM  Enable REQUIRED mTLS: clients must present an X.509
                       certificate chaining to this CA (chain) to complete the
                       handshake. Use a DEDICATED client-auth CA — any leaf the
                       CA signs authenticates (a leaf with no extended-key-usage
                       extension authenticates too). No CRL/OCSP: revoke by rotating the CA,
                       which invalidates all clients at once. Combined with
                       --auth-tokens, a client needs both.
  --allow-unauthenticated
                       Escape hatch: permit a non-loopback bind with NO client
                       authentication — anyone who can reach the port gets full
                       DDL/DML/scan access. Prefer --auth-tokens. Note: without
                       --auth-tokens a loopback bind trusts every local UID (like
                       the always-on AF_UNIX socket), gated only by network
                       reachability and filesystem permissions.
  --socket-mode=MODE   Permission bits of <socket_path>, in octal (default:
                       600, owner only). Connecting needs write permission on
                       the socket, and the AF_UNIX socket asks for no token,
                       so the mode decides who gets full DDL/DML/scan access:
                       660 admits the socket's group.
  --backup-dir=DIR     Let clients BACKUP: each backup is a new entry of DIR, an
                       existing directory, holding a copy of the data directory
                       at a checkpoint — every store hard-linked where DIR
                       shares the data directory's filesystem, copied where it
                       does not. Start a server on an entry to restore it, at
                       any worker count. Without it BACKUP is refused.
  --repl-retain=SIZE   Keep the log for followers: each epoch the log drops at a
                       checkpoint is kept in <data_dir>/repl, the oldest
                       deleted once they hold more than SIZE (B, KB, MB or GB;
                       the newest holding a write is always kept). A follower
                       that falls further behind reads the whole database
                       again. Without it, a follower is refused, and a
                       follower promoted is followed by none.
  --follow=TARGET      Run as a follower of the server at TARGET (a socket path
                       or tls://HOST:PORT; GNITZ_TOKEN carries its access token):
                       read the primary's database, then apply every zone it
                       commits, maintaining every view here. Writes are refused
                       until a client sends PROMOTE. A data directory that
                       followed another server, or took writes of its own,
                       first asks TARGET where it stands, serving nothing
                       until it answers: it goes on from there, dropping the
                       writes TARGET never had while no checkpoint holds them.
                       A follower reads the whole database again otherwise;
                       a data directory holding writes it took as a primary
                       refuses to start.
  --new-token          Start no server: mint an access token named <name>,
                       append its SHA-256 to <token_file> (written anew, owner-
                       only) and print the token, which is kept nowhere else.
  --disk-usage         Start no server: print what <data_dir> holds on disk, by
                       relation id, store and LSM level, with each shard
                       region's share and the shards two stores hold byte for
                       byte. Reads the files alone, so it also runs beside a
                       live server.
  --help, -h           Show this help message and exit

Every option is --flag=VALUE: a space-separated value is not accepted, and an
unrecognised argument is an error.

Signals:
  SIGTERM, SIGINT  Checkpoint and stop.
  SIGHUP           Reload the TLS listener: its --tls-cert and --tls-key (a
                   renewal), its client CA and its token file (a revocation),
                   for the connections accepted from then on. A minted
                   certificate is read at boot alone. A reload that fails
                   keeps what is served and logs why.

Environment:
  A variable that is set to a value it cannot be read as stops the server
  with exit code 64; unset takes the default.

  GNITZ_LOG_LEVEL          Same as --log-level; CLI flag takes precedence
  GNITZ_CHECKPOINT_BYTES   SAL checkpoint threshold in bytes (default: 75% of SAL size)
  GNITZ_CPU_AFFINITY       Pin the master and each worker to CPUs (default: on; 0 disables).
                           Set to 0 when servers share a host without per-server cpusets.
  GNITZ_MAX_CONNS          Cap on open client connections, every transport together
                           (default: 256). A connection accepted past it is closed at once.
  GNITZ_HELLO_TIMEOUT_MS   How long a connection may take from accept to its HELLO, TLS
                           handshake included, before it is closed (default: longer
                           than a client waits for its own connect).

Exit codes:
  0    clean shutdown
  64   the arguments above, or a GNITZ_* variable, are refused: a refused
       argument before anything was created. A restart with the same
       arguments and environment is refused again
  65   the data directory was written in a storage format this build does not
       read; nothing in it was changed, and a restart is refused again
  1    boot failure
  2    a worker process died while serving
  134  fail-stop abort (128 + SIGABRT)
";

/// Parse `--workers=N` into `1..=MAX_WORKERS`, or `--workers=auto` into `None`.
fn parse_workers(val: &str) -> Result<Option<u32>, String> {
    const MAX: u32 = gnitz_wire::MAX_WORKERS as u32;
    if val == "auto" {
        return Ok(None);
    }
    val.parse()
        .ok()
        .filter(|n| (1..=MAX).contains(n))
        .map(Some)
        .ok_or_else(|| format!("--workers must be auto or between 1 and {MAX} (got {val:?})"))
}

/// What argv asks for: each flag parsed, and the TLS flags checked against each
/// other.
struct Args {
    level: Level,
    /// `None` when no TLS listener was asked for.
    tls: Option<runtime::TlsArgs>,
    server: runtime::ServerArgs,
}

/// Parse argv (program name excluded), with `GNITZ_LOG_LEVEL` as `env_level`.
fn parse_args(args: &[String], env_level: Option<&str>) -> Result<Args, String> {
    let mut level = match env_level {
        Some(v) => Level::parse(v).map_err(|e| format!("GNITZ_LOG_LEVEL: {e}"))?,
        None => Level::Quiet,
    };
    let mut workers = Some(1);
    let (mut tls_listen, mut cert, mut key, mut client_ca, mut auth_tokens) = (None, None, None, None, None);
    let mut names = Vec::new();
    let mut allow_unauthenticated = false;
    let mut backup_dir = None;
    let mut repl_retain = None;
    let mut follow = None;
    let mut socket_mode = 0o600;
    let mut positional: Vec<&String> = Vec::new();
    for arg in args {
        if let Some(val) = arg.strip_prefix("--log-level=") {
            level = Level::parse(val)?;
        } else if let Some(val) = arg.strip_prefix("--workers=") {
            workers = parse_workers(val)?;
        } else if let Some(val) = arg.strip_prefix("--tls-listen=") {
            let addr = val
                .parse()
                .map_err(|_| format!("invalid --tls-listen address {val:?} (expected IP:PORT)"))?;
            tls_listen = Some(addr);
        } else if let Some(val) = arg.strip_prefix("--tls-cert=") {
            cert = Some(val.to_string());
        } else if let Some(val) = arg.strip_prefix("--tls-key=") {
            key = Some(val.to_string());
        } else if let Some(val) = arg.strip_prefix("--tls-client-ca=") {
            client_ca = Some(val.to_string());
        } else if let Some(val) = arg.strip_prefix("--tls-name=") {
            for name in val.split(',') {
                let parsed = ServerName::try_from(name.to_string()).map_err(|e| format!("--tls-name {name:?}: {e}"))?;
                names.push(parsed);
            }
        } else if let Some(val) = arg.strip_prefix("--auth-tokens=") {
            auth_tokens = Some(val.to_string());
        } else if arg == "--allow-unauthenticated" {
            allow_unauthenticated = true;
        } else if let Some(val) = arg.strip_prefix("--socket-mode=") {
            socket_mode = parse_socket_mode(val)?;
        } else if let Some(val) = arg.strip_prefix("--backup-dir=") {
            backup_dir = Some(parse_backup_dir(val)?);
        } else if let Some(val) = arg.strip_prefix("--repl-retain=") {
            repl_retain = Some(
                gnitz_wire::parse_size(val)
                    .map_err(|_| {
                        format!("--repl-retain must be a positive size such as 1GB (B, KB, MB or GB; got {val:?})")
                    })?
                    .get(),
            );
        } else if let Some(val) = arg.strip_prefix("--follow=") {
            if val.is_empty() {
                return Err("--follow needs the primary's target".to_string());
            }
            follow = Some(val.to_string());
        } else if arg.starts_with('-') {
            return Err(format!("unknown option {arg:?}"));
        } else {
            positional.push(arg);
        }
    }
    let [data_dir, socket_path] = positional[..] else {
        return Err(format!("expected <data_dir> <socket_path>, got {positional:?}"));
    };
    let tls = match tls_listen {
        Some(listen) => Some(runtime::TlsArgs {
            listen,
            cert: match (cert, key) {
                (None, None) => runtime::CertSource::Minted(names),
                (Some(cert), Some(key)) if names.is_empty() => runtime::CertSource::Operator { cert, key },
                (Some(_), Some(_)) => {
                    let e = "--tls-name names the minted certificate; an operator certificate (--tls-cert) \
                             carries its own names";
                    return Err(e.to_string());
                }
                _ => return Err("--tls-cert and --tls-key must be given together".to_string()),
            },
            client_ca,
            auth_tokens,
            allow_unauthenticated,
        }),
        None if cert.is_some()
            || key.is_some()
            || client_ca.is_some()
            || auth_tokens.is_some()
            || !names.is_empty()
            || allow_unauthenticated =>
        {
            return Err("--tls-cert, --tls-key, --tls-name, --tls-client-ca, --auth-tokens and \
                        --allow-unauthenticated require --tls-listen"
                .to_string());
        }
        None => None,
    };
    Ok(Args {
        level,
        tls,
        server: runtime::ServerArgs {
            data_dir: data_dir.clone(),
            socket_path: socket_path.clone(),
            socket_mode,
            workers,
            backup_dir,
            repl_retain,
            follow,
        },
    })
}

/// `--socket-mode=MODE`: permission bits in octal, at most `777`.
fn parse_socket_mode(val: &str) -> Result<u32, String> {
    u32::from_str_radix(val, 8)
        .ok()
        .filter(|&mode| mode <= 0o777)
        .ok_or_else(|| format!("--socket-mode must be octal permission bits, at most 777 (got {val:?})"))
}

/// `--backup-dir=DIR`: a directory that exists, as an absolute path, so a
/// backup's entry does not move with the server's working directory.
fn parse_backup_dir(val: &str) -> Result<String, String> {
    let dir = std::fs::canonicalize(val).map_err(|e| format!("--backup-dir={val}: {e}"))?;
    if !dir.is_dir() {
        return Err(format!("--backup-dir={val}: not a directory"));
    }
    dir.into_os_string()
        .into_string()
        .map_err(|_| format!("--backup-dir={val}: not a UTF-8 path"))
}

/// Ends the process at a panic, whichever profile compiled it: only the
/// workspace's release profile is `panic = "abort"`. Workers inherit the hook
/// across the fork.
fn abort_on_panic() {
    let report = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        report(info);
        process::abort();
    }));
}

/// Write `text` and flush it. `print!` panics on a write error, which the
/// panic hook turns into a fail-stop abort.
fn write_flushed(out: &mut impl Write, text: &str) -> io::Result<()> {
    out.write_all(text.as_bytes())?;
    out.flush()
}

/// Write a listing: a reader that closed its end early (`| head`) has all it
/// wanted.
fn print_listing(out: &mut impl Write, text: &str) -> Result<(), String> {
    match write_flushed(out, text) {
        Err(e) if e.kind() != io::ErrorKind::BrokenPipe => Err(format!("stdout: {e}")),
        _ => Ok(()),
    }
}

fn main() {
    abort_on_panic();
    // A `GNITZ_*` value the server cannot read is a refused configuration, which
    // a restart refuses again: the status a supervisor does not restart on.
    gnitz_foundation::env::exit_on_refusal(ServerExit::Usage.code(), "Error: ");
    let args: Vec<String> = env::args().skip(1).collect();
    // The commands that start no server.
    let one_shot = match &args[..] {
        _ if args.iter().any(|a| a == "--help" || a == "-h") => {
            Some(print_listing(&mut io::stdout().lock(), HELP_TEXT))
        }
        [flag, data_dir] if flag == "--disk-usage" => Some(
            gnitz_store::relation::disk_usage(data_dir)
                .and_then(|usage| print_listing(&mut io::stdout().lock(), &usage.to_string())),
        ),
        [flag, token_file, name] if flag == "--new-token" => {
            Some(runtime::mint_token(token_file, name).and_then(|token| {
                // The token's hash is in the file already: one nobody saw must be deleted.
                write_flushed(&mut io::stdout().lock(), &format!("{token}\n")).map_err(|e| {
                    format!(
                        "the token {name:?} was minted into {token_file} but could not be printed \
                         (stdout: {e}); delete its line and mint it again"
                    )
                })?;
                // Best effort: `eprintln!` would abort on a closed stderr after the
                // token was delivered.
                let _ = writeln!(
                    io::stderr(),
                    "Minted access token {name:?} into {token_file}. It is shown once and kept nowhere: \
                     store it where its client reads it. Revoke it by deleting its line, then SIGHUP the server."
                );
                Ok(())
            }))
        }
        _ => None,
    };
    if let Some(done) = one_shot {
        if let Err(e) = done {
            eprintln!("Error: {e}");
            process::exit(ServerExit::BootFailed.code());
        }
        process::exit(ServerExit::Clean.code());
    }
    let env_level = gnitz_foundation::env::raw("GNITZ_LOG_LEVEL");
    let refuse = |e: String| -> ! {
        eprintln!("Error: {e}");
        eprintln!("Try 'gnitz-server --help' for usage information");
        process::exit(ServerExit::Usage.code());
    };
    let args = parse_args(&args, env_level.as_deref()).unwrap_or_else(|e| refuse(e));
    gnitz_foundation::log::set_level(args.level);
    gnitz_foundation::log::set_tag(gnitz_foundation::log::Tag::Master);
    // Before the boot: a bind the policy refuses and a PEM file that does not
    // load are refusals of argv.
    let tls = args
        .tls
        .map(runtime::TlsArgs::resolve)
        .transpose()
        .unwrap_or_else(|e| refuse(e));
    let exit = runtime::server_main(args.server, tls).unwrap_or_else(|e| {
        gnitz_error!("{e}");
        ServerExit::BootFailed
    });
    process::exit(exit.code());
}

#[cfg(test)]
mod test_support;

/// Tests no single module owns: the rung guard over `catalog/`, `query/` and
/// `runtime/`.
#[cfg(test)]
#[path = "tests/rungs.rs"]
mod rung_tests;

#[cfg(test)]
#[path = "tests/main.rs"]
mod tests;
