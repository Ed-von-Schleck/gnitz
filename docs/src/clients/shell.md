# The shell

```text
gnitz [OPTIONS] [TARGET]
```

`gnitz` is an interactive SQL shell in the style of `psql`. `TARGET` is a Unix
socket path or a [`tls://` target](../ops/security.md#target-syntax); without
one it uses `GNITZ_TARGET`. With neither it runs a one-worker `gnitz-server`
for the session — the one `GNITZ_SERVER_BIN` names, else the one installed
beside the shell, else the one on `PATH` — and deletes its data on exit.

| Option | |
|---|---|
| `--data DIR` | Run the session's own server on `DIR`, and keep the data there. |
| `-s`, `--schema SCHEMA` | The schema unqualified names resolve in (default `public`). |
| `-c`, `--command CMD` | Run `CMD` — SQL or a meta-command — and exit. Repeatable. |
| `-f`, `--file FILE` | Run the commands in `FILE` (`-` for stdin) and exit. Repeatable. |
| `-F`, `--format FMT` | `aligned` (default), `unaligned`, `csv` or `json`. |
| `-x`, `--expanded` | One field per line. |
| `--continue-on-error` | Keep running a script after a command fails. |
| `--vi` | vi key bindings. |
| `--no-color` | No styling. |

```sh
gnitz /run/gnitz/gnitz.sock -c 'SELECT * FROM revenue' -F csv > revenue.csv
gnitz --data ./devdb -f schema.sql
```

Statements end with `;`. Tab completes keywords, names and meta-commands.
Each statement runs on its own, as `psql` sends them, so several writes on one
line are not one
[transaction](../sql/transactions.md#statements-sent-together). The prompt
ends in `=*>` inside a transaction, and in `=!>` inside an aborted one.

## Meta-commands

| Command | |
|---|---|
| `\?` | Help. |
| `\q` | Quit. |
| `\c [TARGET]` | Reconnect, to `TARGET` if given. |
| `\conninfo` | Show the connection. |
| `\use SCHEMA` | Resolve unqualified names in `SCHEMA`. |
| `\d [NAME]` | List relations, or describe `NAME`; `\d+ NAME` also shows a view's definition and the columns `\d` leaves out: a view's hidden key columns, which identify its rows but are not returned, and a table's dropped columns. |
| `\dt`, `\dv`, `\ds`, `\di`, `\dS` `[PATTERN]` | List tables, views, streams, indexes or system relations, those matching `PATTERN` if given. |
| `\dn` | List schemas. |
| `\watch VIEW`, `\watch SELECT …` | Follow a [delta-fed](../concepts/feeds.md) view's changes until Ctrl-C; see [below](#watching-a-view). |
| `\x [on\|off\|auto]` | Expanded output. |
| `\a` | Toggle aligned and unaligned output. |
| `\pset [OPTION [VALUE]]` | Show or set output options. |
| `\set [NAME [VALUE]]` | Show the variables, or show or set one; see [below](#on_error_rollback). |
| `\timing [on\|off]` | Time each statement. |
| `\o [FILE]` | Send results to `FILE`, or back to the terminal. |
| `\i FILE` | Run the commands in `FILE`. |
| `\e [FILE]` | Edit the last statement, or `FILE`, in `$VISUAL`, else `$EDITOR`, else `vi`. |
| `\echo [TEXT]` | Print `TEXT`. |
| `\! [COMMAND]` | Run a shell command. |
| `\dump DIR`, `\restore DIR` | Dump the database into `DIR`, or restore a dump; see [Backup and upgrades](../ops/backup.md#dumps). |
| `\backup NAME` | Have the server make a [backup](../ops/backup.md#backups) named `NAME`. |
| `\replication` | Show the server's [replication](../ops/replication.md#watching-it) history and position. |
| `\promote` | [Promote](../ops/replication.md#failover) a follower: it takes writes from then on. |

## `ON_ERROR_ROLLBACK`

`\set ON_ERROR_ROLLBACK on` makes a failed statement inside a transaction fail
alone, as in `psql`: each statement in a transaction runs under a
[savepoint](../sql/transactions.md#savepoints) of its own, which a failure
rolls back to, so the transaction stays open and unaborted. `interactive` does
so only in an interactive session, not in a script; `off`, the default, lets a
failure abort the transaction. A duplicate key fails its `INSERT` alone, since
a savepoint is open; a broken `UNIQUE` or foreign key is still reported by the
`COMMIT`.

## Watching a view

```sql
CREATE TABLE orders (id BIGINT PRIMARY KEY, customer TEXT, amount BIGINT);
CREATE VIEW big WITH (delta = '16 MB') AS SELECT id, amount FROM orders WHERE amount > 100;
```

`\watch big` then prints `big` whole, then each change to it as it is made
from another session: inserted rows with weight `+1`, deleted ones with `-1`,
and an update as one of each. Here another session ran
`UPDATE orders SET amount = 200 WHERE id = 1`:

```text
── 13:23:52 delta  +1 −1
╭────────┬────┬────────╮
│ weight ┆ id ┆ amount │
╞════════╪════╪════════╡
│     -1 ┆  1 ┆    150 │
│     +1 ┆  1 ┆    200 │
╰────────┴────┴────────╯
```

Changes made in quick succession may arrive as one, already summed.

`\watch SELECT id FROM big WHERE amount > 1000` follows only the rows and
columns that `SELECT` keeps of the view. It reads one delta-fed view, and
takes no aggregate, `DISTINCT`, `ORDER BY` or `LIMIT`.
