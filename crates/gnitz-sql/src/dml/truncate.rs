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

/// The tables a TRUNCATE empties, each once: those it names, in the order
/// first named, then under CASCADE every table whose foreign key references one
/// of them, as their descriptors name them.
pub(crate) struct TruncatePlan {
    targets: Vec<Arc<RelDescriptor>>,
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
    // A referencing table not named is refused without CASCADE. Every
    // target's token goes with the write, a parent's covering its children's
    // names: a key created or dropped since refuses it `StaleCatalog`, and the
    // statement is planned again.
    let cascade = matches!(cascade, Some(CascadeOption::Cascade));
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
            let rel = cat.probe_relation(&name)?;
            targets.push((name, rel));
        }
    }
    Ok(TruncatePlan {
        targets: targets.into_iter().map(|(_, desc)| desc).collect(),
    })
}

/// Run a planned TRUNCATE: one read of every table's keys and one write
/// retracting them, buffered inside an open transaction. As PostgreSQL's
/// TRUNCATE locks its tables, a row another client commits to one of them
/// after the read refuses the write, whatever its key.
pub(crate) async fn execute_truncate(client: &mut GnitzClient, plan: TruncatePlan) -> Result<SqlResult, GnitzSqlError> {
    let reads = plan.targets.iter().map(|target| RmwRead {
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

#[cfg(test)]
#[path = "tests/truncate.rs"]
mod tests;
