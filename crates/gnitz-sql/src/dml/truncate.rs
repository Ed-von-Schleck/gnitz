//! TRUNCATE: a DELETE of every row of each table it names, all in one
//! write, so the tables are emptied together or not at all.
//!
//! As in PostgreSQL, a table another table's foreign key references is emptied
//! only beside that table: whether or not a referencing row exists, and whatever
//! the key's ON DELETE says. `CASCADE` adds every such table, transitively.

use crate::SqlResult;
use crate::catalog::Catalog;
use crate::error::{GnitzSqlError, reject_if};
use crate::names::extract_object_name;
use crate::rules::{ClassWant, require_class};
use gnitz_core::{GnitzClient, RelDescriptor, RelName, RmwRead, ZSetBatch};
use gnitz_wire::ReadBound;
use sqlparser::ast::{CascadeOption, Truncate, TruncateIdentityOption};
use std::sync::Arc;

/// The tables a TRUNCATE names, each once, in the order first named.
pub(crate) struct TruncatePlan {
    targets: Vec<(RelName, Arc<RelDescriptor>)>,
    cascade: bool,
}

pub(crate) fn plan_truncate(t: &Truncate, cat: &dyn Catalog) -> Result<TruncatePlan, GnitzSqlError> {
    const CTX: &str = "TRUNCATE";
    let Truncate {
        table_names,
        partitions,
        // Inert: the optional `TABLE` keyword.
        table: _,
        if_exists,
        identity,
        cascade,
        on_cluster,
    } = t;
    reject_if(partitions.is_some(), CTX, "PARTITION")?;
    reject_if(*if_exists, CTX, "IF EXISTS")?;
    reject_if(on_cluster.is_some(), CTX, "ON CLUSTER")?;
    // A SERIAL column's sequence is the server's and moves only forward.
    reject_if(
        matches!(identity, Some(TruncateIdentityOption::Restart)),
        CTX,
        "RESTART IDENTITY",
    )?;
    let mut targets: Vec<(RelName, Arc<RelDescriptor>)> = Vec::with_capacity(table_names.len());
    // `ONLY` and `*` choose whether inheriting tables are emptied too; no table
    // inherits from another.
    for target in table_names {
        let name = extract_object_name(&target.name, cat.schema_name(), CTX)?;
        let rel = cat.probe_relation(&name)?;
        require_class(&rel, &name, ClassWant::BaseTable, CTX)?;
        if !targets.iter().any(|(_, t)| t.tid == rel.tid) {
            targets.push((name, rel));
        }
    }
    Ok(TruncatePlan {
        targets,
        cascade: matches!(cascade, Some(CascadeOption::Cascade)),
    })
}

/// Run a planned TRUNCATE: one read of every table's keys and one write
/// retracting them, buffered inside an open transaction. As PostgreSQL's
/// TRUNCATE locks its tables, a row another client commits to one of them
/// after the read refuses the write, whatever its key.
pub(crate) async fn execute_truncate(client: &mut GnitzClient, plan: TruncatePlan) -> Result<SqlResult, GnitzSqlError> {
    let targets = with_referencing(client, plan).await?;
    let reads = targets.iter().map(|target| RmwRead {
        target,
        bound: ReadBound::None,
        predicate: Vec::new(),
        keys: true,
        whole_table: true,
    });
    client
        .read_modify_write_all(reads, |t, held| {
            Ok::<_, GnitzSqlError>(ZSetBatch::key_rows(&t.schema, held.view().pk(), -1))
        })
        .await?;
    Ok(SqlResult::Ddl { tag: "TRUNCATE TABLE" })
}

/// `plan`'s tables, and under CASCADE every table whose foreign key references
/// one of them, as their descriptors name them; without it, a referencing
/// table not named is refused. A key created or dropped since a descriptor was
/// resolved refuses the write `StaleCatalog`, and the statement is planned
/// again.
async fn with_referencing(
    client: &mut GnitzClient,
    plan: TruncatePlan,
) -> Result<Vec<Arc<RelDescriptor>>, GnitzSqlError> {
    let TruncatePlan { mut targets, cascade } = plan;
    let qualified = |name: &RelName| gnitz_wire::qualified_key(name.schema(), name.name());
    let mut at = 0;
    while let Some((parent, desc)) = targets.get(at).cloned() {
        at += 1;
        for child in &desc.reach.children {
            if targets.iter().any(|(_, t)| t.tid == child.child) {
                continue;
            }
            let name = RelName::new(&child.schema, &child.name).map_err(GnitzSqlError::Internal)?;
            if !cascade {
                return Err(GnitzSqlError::rejected(format!(
                    "TRUNCATE: cannot truncate a table referenced in a foreign key constraint: \
                     '{}' references '{}'; truncate '{0}' in the same statement, or use CASCADE",
                    qualified(&name),
                    qualified(&parent),
                )));
            }
            let child = client.resolve_child(child.child, &name).await?;
            targets.push((name, child));
        }
    }
    Ok(targets.into_iter().map(|(_, desc)| desc).collect())
}

#[cfg(test)]
#[path = "tests/truncate.rs"]
mod tests;
