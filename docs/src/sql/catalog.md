# The catalog

The schema `_system` holds the catalog, the definitions of everything in the
database, as ordinary relations:

| Relation | Holds |
|---|---|
| `schemas` | The schemas |
| `tables` | The tables and streams |
| `views` | The views |
| `columns` | The columns of every table and view |
| `indices` | The indexes |
| `circuits` | Each view's compiled form |
| `sequences` | The counters behind ids and `SERIAL` columns |
| `clock` | The one row that [`NOW()`](views.md#what-a-view-body-can-contain) reads |

A `SELECT` reads them like any table, and a view may read any of them but
`sequences`. Only DDL changes `_system`, and a view reading it reflects a DDL
statement by the time the statement is acknowledged. `_system` itself is
schema 1, so this lists the user's tables:

```sql
SELECT name, stream FROM _system.tables WHERE schema_id > 1;
```

A view reading `_system` is rebuilt from it whenever the server starts.
