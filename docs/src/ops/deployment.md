# Deployment

A server is one process tree on one host: a *master* process, which accepts
clients and coordinates, and a number of *worker* processes, each holding a
share of every table's rows and maintaining the views over that share. It
keeps its data in a data directory and listens on a Unix socket, and
optionally on a TLS address. A second server can keep a copy of it and take
over when it is lost: see [Replication and failover](replication.md).

```sh
gnitz-server --workers=auto /var/lib/gnitz /run/gnitz/gnitz.sock
```

Run clients and the server of the same release: a client of another release is
refused, the refusal naming both releases. Pin versions together.

## Host requirements

| Requirement | Why | If it is missing, the boot says |
|---|---|---|
| Linux ≥ 6.7 | The server's event loop needs io_uring's `IORING_OP_FUTEX_WAIT` | `kernel … lacks io_uring IORING_OP_FUTEX_WAIT` |
| io_uring allowed | `kernel.io_uring_disabled` must be `0` (or `1` with the server in `kernel.io_uring_group`), and a seccomp filter must allow `io_uring_setup`, `io_uring_enter` and `io_uring_register` | `kernel.io_uring_disabled=…`, or `a seccomp filter denies it …` |
| x86-64 with AVX2, or aarch64 | The release binaries target x86-64-v3 | the binary dies on an illegal instruction |

## Workers

`--workers=N` runs `N` worker processes; `--workers=auto` runs one per physical
core the server may use, less one for the master, and at least one. Under a
CPU quota narrower than the cores, such as a container's `--cpus`, it counts
whole CPUs of the quota instead.

Where there are fewer workers than cores, the master and each worker are
pinned to cores of their own. A quota below the CPUs the server may run on
turns pinning off, and so does `GNITZ_CPU_AFFINITY=0`. The log names the count
and placement at boot.

Changing the worker count is safe: a boot at a different count first
redistributes the stored data onto the new count.

## Durability and stopping

Every write to a table is appended to the server's write-ahead log and synced
to disk before it is acknowledged. A *checkpoint* persists the stored tables
and views, after which the log before it is no longer needed; the server takes
one whenever the log reaches
[`GNITZ_CHECKPOINT_BYTES`](configuration.md#environment).

`SIGTERM` or `SIGINT` finishes pending view updates, checkpoints and exits 0.
Give the service manager a stop timeout longer than the largest checkpoint you
expect — two minutes is a reasonable start. A `SIGKILL` or a crash loses no
acknowledged write to a table; the next boot replays the log since the last
checkpoint.

The log takes its whole size on disk at the first boot, so appending to it
needs no more. The stored tables and views take more as they grow, and a server
whose disk fills stops: with [exit code](configuration.md#exit-codes) 2 where
a worker's write fails first, 134 where the master's does. Once the volume has
room again it boots, and loses no acknowledged write; the systemd unit retries
every five seconds until it does.

## Logs

The master process logs to stderr, and each worker to `worker_<N>.log` in the
data directory, at the [`--log-level`](configuration.md#options). There is no
metrics endpoint.

## systemd

The release archive carries `gnitz-server.service`:

```sh
sudo install -m 0755 gnitz-server /usr/local/bin/
sudo install -m 0644 gnitz-server.service /etc/systemd/system/
sudo useradd --system --no-create-home --shell /usr/sbin/nologin gnitz
sudo systemctl enable --now gnitz-server
```

The data lives in `/var/lib/gnitz`. Clients connect over
`/run/gnitz/gnitz.sock`, which members of the `gnitz` group may use
(`sudo usermod -aG gnitz <user>`). For clients over the network, add a TLS
listener to `ExecStart` as described in [Security](security.md), and mint
tokens as the server's user, so that it can read the file:

```sh
sudo -u gnitz gnitz-server --new-token /var/lib/gnitz/tokens app
```

`systemctl reload gnitz-server` reloads certificates and tokens. The unit
mounts the file system read-only apart from `/var/lib/gnitz`, so a
`--backup-dir` elsewhere needs a `ReadWritePaths=` line for it.

## Containers

Each release publishes `ghcr.io/ed-von-schleck/gnitz-server` for amd64 and
arm64, tagged with its version number (no leading `v`), and attaches the
seccomp profile it runs under to the release. `latest` moves with every
release, so pin the version your clients run; `gnitz --version` prints it.

The default seccomp profiles of Docker (since 25) and podman deny io_uring, so
the server runs under `seccomp.json`: Docker's default profile with the three io_uring
calls allowed, otherwise as confined as any container. It needs no capability
and no `--privileged`.

```sh
VERSION=$(gnitz --version | cut -d' ' -f2)
curl -LO https://github.com/Ed-von-Schleck/gnitz/releases/download/v$VERSION/seccomp.json
docker volume create gnitz
# mint an access token into the volume; it is printed once
docker run --rm -v gnitz:/data ghcr.io/ed-von-schleck/gnitz-server:$VERSION --new-token /data/tokens app

docker run -d --name gnitz \
    --security-opt seccomp=seccomp.json \
    --stop-timeout 120 \
    -v gnitz:/data -p 7543:7543 \
    ghcr.io/ed-von-schleck/gnitz-server:$VERSION --workers=auto \
        --tls-listen=0.0.0.0:7543 --tls-name=db.example.com --auth-tokens=/data/tokens \
        /data /data/gnitz.sock
```

`podman run` takes the same flags. Rootless podman forwards a client that
dials `localhost` into the container over IPv6, which a listener on
`0.0.0.0` does not accept: under podman, listen on `--tls-listen=[::]:7543`,
or have clients dial `127.0.0.1`. Without arguments the image runs
`--workers=auto /data /data/gnitz.sock`: a Unix socket in the volume and no
network listener.

- **Data.** Mount a volume at `/data`; never use the container's writable layer.
- **Logs.** The master logs to stderr (`docker logs`); each worker to
  `/data/worker_<N>.log`. The image sets `GNITZ_LOG_LEVEL=normal`.
- **Unix socket.** The server runs as the image's `nonroot` user (65532), and
  the [socket](security.md#the-unix-socket) admits only its owner. A client
  container sharing the volume can dial `/data/gnitz.sock` when it runs as that
  user (`--user 65532`). For a client on the host, run the server as the host
  user (`--user "$(id -u):$(id -g)"`, plus `--userns=keep-id` under rootless
  podman) on a host directory mounted at `/data`.
- **Memory.** The image sets `GLIBC_TUNABLES=glibc.malloc.hugetlb=1` so the heap
  uses transparent huge pages where the host allows them; `-e GLIBC_TUNABLES=`
  turns it off.

### Docker Compose

```yaml
services:
  gnitz:
    image: ghcr.io/ed-von-schleck/gnitz-server:${VERSION}
    command: [--workers=auto, --tls-listen=0.0.0.0:7543, --tls-name=db.example.com,
              --auth-tokens=/data/tokens, /data, /data/gnitz.sock]
    security_opt: [seccomp=./seccomp.json]
    stop_grace_period: 2m
    ports: ["7543:7543"]
    volumes: [gnitz:/data]
volumes:
  gnitz:
```

`VERSION` is taken from the environment, set as above. The server refuses to
start without the token file, so mint a token into the volume first:

```sh
export VERSION
docker compose run --rm gnitz --new-token /data/tokens app
docker compose up -d
```
