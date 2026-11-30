//! TRUNCATE: a DELETE of every row of each table it names, all in one
//! transaction, so the tables are emptied together or not at all.
//!
//! As in PostgreSQL, a table another table's foreign key references is emptied
//! only beside that table: whether or not a referencing row exists, and whatever
//! the key's ON DELETE says. `CASCADE` adds every such table, transitively.

use super::write::{Write, WritePlan, execute_write};
use crate::SqlResult;
use crate::catalog::Catalog;
use crate::error::{GnitzSqlError, reject_if};
use crate::names::extract_object_name;
use crate::rules::{ClassWant, require_class};
use gnitz_core::{GnitzClient, RelDescriptor, RelName};
use gnitz_wire::ReadBound;
use sqlparser::ast::{CascadeOption, Truncate, TruncateIdentityOption};
use std::sync::Arc;

/// The tables a TRUNCATE names, each once, in the order first named.
pub(crate) struct TruncatePlan {
    targets: Vec<Arc<RelDescriptor>>,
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
    let mut targets: Vec<Arc<RelDescriptor>> = Vec::with_capacity(table_names.len());
    // `ONLY` and `*` choose whether inheriting tables are emptied too; no table
    // inherits from another.
    for target in table_names {
        let name = extract_object_name(&target.name, cat.schema_name(), CTX)?;
        let rel = cat.probe_relation(&name)?;
        require_class(&rel, &name, ClassWant::BaseTable, CTX)?;
        if !targets.iter().any(|t| t.tid == rel.tid) {
            targets.push(rel);
        }
    }
    Ok(TruncatePlan {
        targets,
        cascade: matches!(cascade, Some(CascadeOption::Cascade)),
    })
}

/// Run a planned TRUNCATE: inside an open transaction its deletes are buffered
/// with the rest; otherwise they are one transaction of their own.
pub(crate) async fn execute_truncate(client: &mut GnitzClient, plan: TruncatePlan) -> Result<SqlResult, GnitzSqlError> {
    let targets = with_referencing(client, plan).await?;
    let own = !client.txn_active();
    if own {
        client.txn_begin()?;
    }
    for target in targets {
        // The read a WHERE-less DELETE plans: the whole table, unfiltered.
        let write = Write::Delete {
            bound: ReadBound::None,
            predicate: Vec::new(),
        };
        if let Err(e) = execute_write(client, WritePlan { target, write }).await {
            if own {
                client.txn_rollback()?;
            }
            return Err(e);
        }
    }
    if own {
        client.txn_commit().await?;
    }
    Ok(SqlResult::Ddl { tag: "TRUNCATE TABLE" })
}

/// `plan`'s tables, and under CASCADE every table whose foreign key references
/// one of them; without it, a referencing table not named is refused.
async fn with_referencing(
    client: &mut GnitzClient,
    plan: TruncatePlan,
) -> Result<Vec<Arc<RelDescriptor>>, GnitzSqlError> {
    let TruncatePlan { mut targets, cascade } = plan;
    let catalog = client.catalog().await?;
    let mut at = 0;
    while let Some(tid) = targets.get(at).map(|t| t.tid) {
        at += 1;
        // A target the catalog lacks was dropped since it resolved: its delete
        // is refused as stale, and the statement planned again.
        let Some(parent) = catalog.relation(tid) else {
            continue;
        };
        for child in catalog.referencing(tid) {
            if targets.iter().any(|t| t.tid == child.id) {
                continue;
            }
            if !cascade {
                return Err(GnitzSqlError::rejected(format!(
                    "TRUNCATE: cannot truncate a table referenced in a foreign key constraint: \
                     '{}' references '{}'; truncate '{0}' in the same statement, or use CASCADE",
                    child.qualified(),
                    parent.qualified(),
                )));
            }
            let name = RelName::new(&child.schema, &child.name).map_err(GnitzSqlError::Internal)?;
            targets.push(client.resolve_relation(&name).await?);
        }
    }
    Ok(targets)
}

#[cfg(test)]
#[path = "tests/truncate.rs"]
mod tests;
