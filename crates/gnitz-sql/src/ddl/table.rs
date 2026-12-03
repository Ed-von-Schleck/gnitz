//! DDL: CREATE TABLE (with FK resolution, UNIQUE, CLUSTER BY, REPLICATED),
//! DROP, and CREATE INDEX.

use super::guard::{
    ColumnDecl, KeyConstraint, index_column_names, read_column, read_table_constraint, reject_index_type_and_options,
    simple_ident_expr,
};
use super::options::parse_table_options;
use crate::catalog::Catalog;
use crate::error::{GnitzSqlError, reject_if, unsupported_clause};
use crate::names::{extract_global_name, extract_object_name};
use crate::rules::{ClassWant, reject_duplicate_names, require_class, require_column};
use gnitz_core::{GnitzClient, InlineUniqueIndex, RelName, Schema, TableDef};
use gnitz_wire::{ColType, ColumnDef, FkAction, FkRef, PkColList, PkListRole, TableProps};
use sqlparser::ast::{ObjectType, WrappedCollection};
use std::collections::BTreeMap;

/// The FK child-type rule: a child adopts the referenced type, so its type must
/// equal it or be an integer whose domain fits inside it.
fn check_fk_type_compat(fk_col_type: ColType, parent_col_type: ColType) -> Result<(), GnitzSqlError> {
    if fk_col_type != parent_col_type && !fk_col_type.tc.int_domain_fits(parent_col_type.tc) {
        return Err(GnitzSqlError::rejected(format!(
            "FK type mismatch: column type {fk_col_type} cannot reference column type \
             {parent_col_type} — the child column adopts the referenced type, which would \
             narrow, re-sign or restate {fk_col_type}; declare the child with a type whose range \
             fits within {parent_col_type}",
        )));
    }
    Ok(())
}

/// Resolve a PRIMARY KEY / UNIQUE / CREATE INDEX / CLUSTER BY column list against `cols`, in
/// declared order — order drives the composite index's leading-key span and its
/// prefix seeks. `ctx` names the surface in both messages.
fn resolve_index_columns(names: &[&str], cols: &[ColumnDef], ctx: &str) -> Result<Vec<u32>, GnitzSqlError> {
    let mut indices: Vec<u32> = Vec::with_capacity(names.len());
    for &name in names {
        let idx = require_column(cols, name).map_err(|e| e.in_clause(ctx))? as u32;
        if indices.contains(&idx) {
            return Err(GnitzSqlError::rejected(format!("{ctx}: duplicate column '{name}'")));
        }
        indices.push(idx);
    }
    Ok(indices)
}

/// Reject every `CREATE TABLE` clause the planner does not consume.
fn reject_unhonored_create_table_clauses(create: &sqlparser::ast::CreateTable) -> Result<(), GnitzSqlError> {
    const CTX: &str = "CREATE TABLE";
    let sqlparser::ast::CreateTable {
        // Consumed; the columns and constraints are read by `plan_create_table`.
        name: _,
        columns: _,
        constraints: _,
        cluster_by: _,
        table_options: _,
        // Consumed: `plan_create_table`'s skip route.
        if_not_exists: _,
        // Rejected: each silently changes the result if dropped.
        or_replace,
        temporary,
        global,
        query,
        like,
        clone,
        inherits,
        on_commit,
        primary_key,
        partition_by,
        partition_of,
        for_values,
        multiset,
        // No gnitz-honorable semantics — storage/engine/vendor metadata accepted as
        // no-ops. `with_data` is read only by CTAS, rejected below.
        external: _,
        dynamic: _,
        transient: _,
        volatile: _,
        iceberg: _,
        snapshot: _,
        hive_distribution: _,
        hive_formats: _,
        file_format: _,
        location: _,
        version: _,
        sqlite_table_options: _,
        unlogged: _,
        with_connection: _,
        fallback: _,
        with_data: _,
        comment: _,
        on_cluster: _,
        order_by: _,
        clustered_by: _,
        copy_grants: _,
        enable_schema_evolution: _,
        change_tracking: _,
        data_retention_time_in_days: _,
        max_data_extension_time_in_days: _,
        default_ddl_collation: _,
        with_aggregation_policy: _,
        with_row_access_policy: _,
        with_storage_lifecycle_policy: _,
        with_tags: _,
        external_volume: _,
        base_location: _,
        catalog: _,
        catalog_sync: _,
        storage_serialization_policy: _,
        target_lag: _,
        warehouse: _,
        refresh_mode: _,
        initialize: _,
        require_user: _,
        diststyle: _,
        distkey: _,
        sortkey: _,
        backup: _,
    } = create;

    reject_if(query.is_some(), CTX, "AS SELECT (CTAS)")?;
    reject_if(*or_replace, CTX, "OR REPLACE (it would discard the table's rows)")?;
    reject_if(*temporary, CTX, "TEMPORARY")?;
    reject_if(global.is_some(), CTX, "GLOBAL/LOCAL")?;
    reject_if(like.is_some(), CTX, "LIKE")?;
    reject_if(clone.is_some(), CTX, "CLONE")?;
    reject_if(inherits.is_some(), CTX, "INHERITS")?;
    reject_if(on_commit.is_some(), CTX, "ON COMMIT")?;
    reject_if(primary_key.is_some(), CTX, "PRIMARY KEY expression")?;
    reject_if(partition_of.is_some() || for_values.is_some(), CTX, "PARTITION OF")?;
    reject_if(partition_by.is_some(), CTX, "PARTITION BY")?;
    reject_if(multiset.is_some(), CTX, "MULTISET/SET table kind")?;
    Ok(())
}

/// The distribution prefix length `cluster` declares, or `Err` unless it is a
/// non-empty leading prefix of `schema`'s PK, in PK order: the distribution key
/// is a leading PK prefix so write-side routing is a byte-slice of the OPK
/// region.
fn dist_prefix_len(schema: &Schema, cluster: &[u32]) -> Result<u8, GnitzSqlError> {
    let pk = schema.pk_cols();
    if let Some(&c) = cluster.iter().find(|c| !pk.contains(c)) {
        return Err(GnitzSqlError::rejected(format!(
            "CLUSTER BY column '{}' is not a PRIMARY KEY column",
            schema.columns()[c as usize].name
        )));
    }
    if cluster.is_empty() || !pk.starts_with(cluster) {
        return Err(GnitzSqlError::rejected(
            "CLUSTER BY columns must be a leading prefix of the PRIMARY KEY, \
             in PK order; reorder the PK so the distribution column(s) lead",
        ));
    }
    Ok(u8::try_from(cluster.len()).expect("an admitted PRIMARY KEY's prefix fits a u8"))
}

/// Plan a `CREATE TABLE` into the bundle its commit writes, an unnamed UNIQUE
/// left for the writer to name; `None` when `IF NOT EXISTS` finds the name taken.
pub(crate) fn plan_create_table(
    create: &sqlparser::ast::CreateTable,
    cat: &dyn Catalog,
) -> Result<Option<TableDef>, GnitzSqlError> {
    reject_unhonored_create_table_clauses(create)?;
    let schema_name = cat.schema_name();
    let table_name = extract_object_name(&create.name, schema_name, "CREATE TABLE")?;
    // `IF NOT EXISTS` tests the name alone, as Postgres does: any relation
    // standing under it ends the statement, whatever its kind and whatever its
    // definition would have refused. Probed only under the clause, so a plain
    // CREATE TABLE resolves nothing.
    if create.if_not_exists && cat.probe(&table_name).is_some() {
        return Ok(None);
    }

    let options = parse_table_options(&create.table_options)?;

    // Before any column list is resolved: a repeat would otherwise surface as an
    // ambiguous *reference*, when it is the definition that is wrong.
    reject_duplicate_names(create.columns.iter().map(|c| c.name.value.as_str()), "table definition")?;

    // Every column, then every constraint, each in declaration order: a column
    // option is a constraint over its own column.
    let mut cols = Vec::with_capacity(create.columns.len());
    let mut serial = Vec::new();
    let mut constraints = Vec::new();
    for (i, col) in create.columns.iter().enumerate() {
        let ColumnDecl { def, serial: s, constraints: c } = read_column(col)?;
        cols.push(def);
        if s {
            serial.push(i as u32);
        }
        constraints.extend(c);
    }
    for c in &create.constraints {
        constraints.push(read_table_constraint(c)?);
    }

    let mut pk: Vec<u32> = Vec::new();
    let mut unique = Vec::new();
    // Each REFERENCES, qualified: resolved once every declaration is checked.
    let mut fk_sites: Vec<(usize, RelName, Option<&str>, FkAction)> = Vec::new();
    for c in constraints {
        match c {
            KeyConstraint::PrimaryKey(names) => {
                // Resolved before the conflict is reported, so an unknown column
                // name is named rather than eclipsed by it.
                let key = resolve_index_columns(&names, &cols, "PRIMARY KEY")?;
                if !pk.is_empty() {
                    return Err(GnitzSqlError::rejected("Multiple PRIMARY KEYs defined"));
                }
                // The null bitmap excludes the PK region, so a nullable PK has no
                // place to carry the null: PRIMARY KEY implies NOT NULL, coerced
                // rather than rejected.
                for &c in &key {
                    cols[c as usize].is_nullable = false;
                }
                pk = key;
            }
            // Resolved once the FK-adopted column types are known: an index
            // key's admissibility reads them.
            KeyConstraint::Unique(names, name) => unique.push((names, name)),
            KeyConstraint::ForeignKey { child, parent, referred, on_delete } => {
                let child = require_column(&cols, child).map_err(|e| e.in_clause("FOREIGN KEY"))?;
                if fk_sites.iter().any(|s| s.0 == child) {
                    return Err(GnitzSqlError::rejected(format!(
                        "column '{}' carries more than one FOREIGN KEY",
                        cols[child].name
                    )));
                }
                let parent = extract_object_name(parent, schema_name, "REFERENCES")?;
                fk_sites.push((child, parent, referred, on_delete));
            }
        }
    }

    // The generated id has no compound form: a column spelled SERIAL is the table's
    // whole primary key.
    if let Some(&c) = serial.iter().find(|&&c| pk != [c]) {
        return Err(GnitzSqlError::rejected(format!(
            "SERIAL column '{}' must be the table's only SERIAL column and its single-column PRIMARY KEY",
            cols[c as usize].name
        )));
    }

    // A stream holds no rows to index.
    if options.stream
        && let Some((names, _)) = unique.first()
    {
        return Err(GnitzSqlError::rejected(format!(
            "a stream cannot carry a UNIQUE constraint (column(s) {}): it holds no rows to index",
            names.join(", ")
        )));
    }

    // Each FK REWRITES its child column's type to the parent's, so the
    // self-references go last: one adopts the PK column's type, which a
    // cross-table FK on that column rewrites. A self-reference resolves against
    // the in-flight columns and the whole PK, the table not being in the catalog
    // yet; any other against the registered relation. The engine holds the target
    // to a base table's lone PK or a column with a single-column UNIQUE index.
    fk_sites.sort_by_key(|site| site.1 == table_name);
    let mut fks = BTreeMap::new();
    for (child, parent, referred, on_delete) in fk_sites {
        let probed;
        let (pcols, lone_pk, table_id) = if parent == table_name {
            let lone_pk = match pk[..] {
                [c] => Some(c as usize),
                _ => None,
            };
            (&cols[..], lone_pk, gnitz_core::pending_id(0))
        } else {
            probed = cat.probe_relation(&parent)?;
            (
                probed.schema.columns(),
                probed.schema.layout().lone_pk_col(),
                probed.tid,
            )
        };
        let col = match referred {
            Some(name) => {
                require_column(pcols, name).map_err(|e| e.in_clause(&format!("FOREIGN KEY REFERENCES {parent}")))?
            }
            None => lone_pk.ok_or_else(|| {
                GnitzSqlError::rejected(format!(
                    "FK against '{parent}' must name the referenced column (its primary key is not a single column)"
                ))
            })?,
        };
        let ty = pcols[col].ty;
        check_fk_type_compat(cols[child].ty, ty)?;
        cols[child].ty = ty;
        fks.insert(child, FkRef { table_id, col: col as u32, on_delete });
    }

    let schema = Schema::from_parts(cols, &pk).map_err(GnitzSqlError::rejected)?;
    // CLUSTER BY (hash distribution key), over the admitted PK. The named columns
    // must be the PK's leading prefix in PK order; the prefix length `k` is
    // persisted in `TABLE_TAB.dist_prefix` and drives write-side routing and
    // co-partition detection. No clause ⇒ `k = 0` ⇒ default full-PK distribution.
    let prefix_len = match &create.cluster_by {
        None => 0,
        Some(WrappedCollection::NoWrapping(exprs) | WrappedCollection::Parentheses(exprs)) => {
            let names = exprs
                .iter()
                .map(|e| simple_ident_expr(e, "CLUSTER BY"))
                .collect::<Result<Vec<_>, _>>()?;
            dist_prefix_len(&schema, &resolve_index_columns(&names, schema.columns(), "CLUSTER BY")?)?
        }
    };
    let props = TableProps {
        serial: !serial.is_empty(),
        distribution: options
            .distribution
            .cluster_by(prefix_len)
            .map_err(GnitzSqlError::rejected)?,
        ..options
    };
    props
        .validate(schema.pk_cols().len())
        .map_err(GnitzSqlError::rejected)?;

    // An unnamed UNIQUE may not repeat a column list another declares, the
    // rule CREATE INDEX holds an unnamed index to: `a INT UNIQUE UNIQUE` is one
    // constraint written twice. Two written names on one column list are two
    // indexes, as two CREATE INDEX statements make; a written name's
    // collisions are the engine's index-name rule.
    let mut unique_indexes: Vec<InlineUniqueIndex> = Vec::with_capacity(unique.len());
    for (names, name) in unique {
        let cols = index_cols(&schema, &names, "UNIQUE")?;
        if unique_indexes
            .iter()
            .any(|d| d.cols == cols && (d.name.is_none() || name.is_none()))
        {
            return Err(GnitzSqlError::rejected(format!(
                "duplicate UNIQUE constraint on column(s) ({})",
                names.join(", ")
            )));
        }
        unique_indexes.push(InlineUniqueIndex { cols, name: name.map(str::to_owned) });
    }

    Ok(Some(TableDef {
        name: table_name,
        schema,
        fks,
        props,
        unique_indexes,
    }))
}

/// `DROP SCHEMA | TABLE | VIEW | INDEX`; returns the statement's command tag.
pub(crate) async fn execute_drop(
    client: &mut GnitzClient,
    schema_name: &str,
    object_type: &ObjectType,
    names: &[sqlparser::ast::ObjectName],
    if_exists: bool,
    cascade: bool,
) -> Result<&'static str, GnitzSqlError> {
    const CTX: &str = "DROP";
    // CASCADE widens a schema's drop to the relations in it; no other kind
    // has members to take along.
    reject_if(cascade && !matches!(object_type, ObjectType::Schema), CTX, "CASCADE")?;
    // A schema or index name is global, so a qualifier on one means nothing.
    let global = |noun: &str| {
        names
            .iter()
            .map(|n| extract_global_name(n, noun, CTX))
            .collect::<Result<Vec<&str>, _>>()
    };
    let relations = || {
        names
            .iter()
            .map(|n| extract_object_name(n, schema_name, CTX))
            .collect::<Result<Vec<RelName>, _>>()
    };
    // `IF EXISTS` rides the verb, which resolves its own targets. It softens
    // nothing else: one refusal still fails the whole statement.
    match object_type {
        ObjectType::Schema => {
            client.drop_schema(&global("schema")?, cascade, if_exists).await?;
            Ok("DROP SCHEMA")
        }
        ObjectType::Index => {
            client.drop_indexes_by_name(&global("index")?, if_exists).await?;
            Ok("DROP INDEX")
        }
        ObjectType::View => {
            client.drop_view(&relations()?, if_exists).await?;
            Ok("DROP VIEW")
        }
        ObjectType::Table => {
            client.drop_table(&relations()?, if_exists).await?;
            Ok("DROP TABLE")
        }
        _ => Err(unsupported_clause(CTX, &object_type.to_string())),
    }
}

/// `CREATE [UNIQUE] INDEX [IF NOT EXISTS]`.
pub(crate) async fn execute_create_index(
    client: &mut GnitzClient,
    schema_name: &str,
    ci: &sqlparser::ast::CreateIndex,
) -> Result<(), GnitzSqlError> {
    const CTX: &str = "CREATE INDEX";
    let sqlparser::ast::CreateIndex {
        name,
        table_name,
        columns,
        unique,
        if_not_exists,
        // Rejected: each silently changes the index if dropped. `using` is
        // accepted only for the BTree default, gnitz's ordered index.
        using,
        concurrently,
        r#async,
        include,
        nulls_distinct,
        with,
        predicate,
        index_options,
        alter_options,
    } = ci;
    reject_if(predicate.is_some(), CTX, "WHERE (partial index)")?;
    reject_if(!alter_options.is_empty(), CTX, "ALTER options (ALGORITHM / LOCK)")?;
    reject_index_type_and_options(using, index_options, include, CTX)?;
    reject_if(*concurrently, CTX, "CONCURRENTLY")?;
    reject_if(*r#async, CTX, "ASYNC")?;
    reject_if(nulls_distinct.is_some(), CTX, "NULLS [NOT] DISTINCT")?;
    reject_if(!with.is_empty(), CTX, "WITH (storage parameters)")?;
    let columns = index_column_names(columns, CTX)?;
    let owner_name = extract_object_name(table_name, schema_name, CTX)?;
    let explicit_name = name
        .as_ref()
        .map(|n| extract_global_name(n, "index", CTX))
        .transpose()?;
    // The one resolve on this path: `create_index` takes the descriptor. The
    // owner, its kind and the column list are resolved before `IF NOT EXISTS`
    // tests the name, as Postgres orders them; index names are global, so the
    // name may stand on any relation. sqlparser requires a name under the clause.
    let target = client.resolve_relation(&owner_name).await?;
    require_class(&target, &owner_name, ClassWant::Indexable, CTX)?;
    let key = index_cols(&target.schema, &columns, CTX)?;
    client
        .create_index(&owner_name, &target, key, explicit_name, *unique, *if_not_exists)
        .await?;
    Ok(())
}

/// The key of an index on `columns` of `schema`, in that order, as CREATE INDEX,
/// an inline UNIQUE and `ALTER TABLE … ADD CONSTRAINT UNIQUE` (which `ctx`
/// names) ask for it, or why no index can be built on it.
pub(super) fn index_cols(schema: &Schema, columns: &[&str], ctx: &str) -> Result<PkColList, GnitzSqlError> {
    let key = resolve_index_columns(columns, schema.columns(), ctx)?;
    let cols = schema.columns();
    gnitz_wire::validate_index_key(&key, cols.len(), schema.pk_cols().len(), |c| cols[c as usize].ty.tc).map_err(
        |rule| {
            let named = rule.named(PkListRole::ColumnList, |c| cols.get(c as usize).map(|d| &*d.name));
            GnitzSqlError::rejected(format!("{ctx}: {named}"))
        },
    )
}

#[cfg(test)]
#[path = "tests/table.rs"]
mod tests;
