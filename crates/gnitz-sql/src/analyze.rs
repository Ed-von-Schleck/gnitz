//! `ANALYZE`: the views it names planned again from their definitions, against
//! what the relations they read hold now.
//!
//! A view's join order is chosen when it is planned, which is usually before its
//! sources hold rows; then only the shape of its body informs it. `ANALYZE`
//! plans each view once to learn what its join order asks of its relations —
//! their rows, and the distinct values and least and greatest value of each
//! column compared to a constant — measures that by ordinary reads, and plans
//! the view again with the measures. They inform that planning alone and are
//! kept nowhere. A view whose order asks nothing, or whose plan comes out the
//! same, is left as it stands.

use crate::catalog::{Catalog, ColMeasures};
use crate::dispatch::{Descriptors, planned, read_rows};
use crate::error::{GnitzSqlError, missing_relation, reject_if};
use crate::names::{column_text, extract_object_name};
use crate::source::split_statements;
use crate::{SqlResult, create_view_statement, ddl, qualified_name};
use gnitz_core::{CatalogRelation, GnitzClient, RelDescriptor, RelName, RelProps};
use gnitz_wire::{RelClass, TypeCode};
use rustc_hash::FxHashMap;
use sqlparser::ast::{Analyze, Statement};
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::sync::Arc;

/// What `ANALYZE` read of one relation.
#[derive(Debug)]
pub(crate) struct Measures {
    /// Its rows, at least one: a relation with no rows still has its rows'
    /// share of a join.
    pub(crate) rows: f64,
    /// The columns a plan asked about, by schema position.
    pub(crate) cols: FxHashMap<usize, ColMeasures>,
}

/// A catalog answering, over `cat`, what `measures` holds, and noting each
/// relation, and column of it, a plan asks about.
pub(crate) struct Measuring<'a> {
    cat: &'a dyn Catalog,
    measures: &'a FxHashMap<u64, Measures>,
    asked: RefCell<FxHashMap<u64, BTreeSet<usize>>>,
}

impl<'a> Measuring<'a> {
    pub(crate) fn new(cat: &'a dyn Catalog, measures: &'a FxHashMap<u64, Measures>) -> Self {
        Measuring { cat, measures, asked: RefCell::default() }
    }
}

impl Catalog for Measuring<'_> {
    fn schema_name(&self) -> &str {
        self.cat.schema_name()
    }

    fn probe(&self, name: &RelName) -> Option<Arc<RelDescriptor>> {
        self.cat.probe(name)
    }

    fn measured_rows(&self, tid: u64) -> Option<f64> {
        self.asked.borrow_mut().entry(tid).or_default();
        Some(self.measures.get(&tid)?.rows)
    }

    fn measured_column(&self, tid: u64, col: usize) -> Option<ColMeasures> {
        self.asked.borrow_mut().entry(tid).or_default().insert(col);
        self.measures.get(&tid)?.cols.get(&col).copied()
    }
}

/// Run `analyze`. A bare `ANALYZE` plans every view again, and `ANALYZE r` the
/// views reading relation `r`; a view another view reads, or that has an index,
/// is left out, since replacing it is refused.
pub(crate) async fn execute(
    client: &mut GnitzClient,
    schema_name: &str,
    analyze: &Analyze,
) -> Result<SqlResult, GnitzSqlError> {
    const CTX: &str = "ANALYZE";
    let Analyze {
        table_name,
        partitions,
        for_columns,
        columns,
        cache_metadata,
        noscan,
        compute_statistics,
        has_table_keyword,
    } = analyze;
    reject_if(*has_table_keyword, CTX, "TABLE")?;
    reject_if(partitions.is_some(), CTX, "PARTITION")?;
    reject_if(*for_columns || !columns.is_empty(), CTX, "a column list")?;
    reject_if(*cache_metadata, CTX, "CACHE METADATA")?;
    reject_if(*noscan, CTX, "NOSCAN")?;
    reject_if(*compute_statistics, CTX, "COMPUTE STATISTICS")?;

    let cat = client.catalog().await?;
    let named = match table_name {
        Some(name) => {
            let name = extract_object_name(name, schema_name, CTX)?;
            Some(cat.get(&name).ok_or_else(|| missing_relation(&name))?.id)
        }
        None => None,
    };
    let views: Vec<&CatalogRelation> = (cat.relations.iter())
        .filter(|r| matches!(r.props, RelProps::View(_)))
        .filter(|r| named.is_none_or(|id| r.reads.contains(&id)))
        .filter(|r| r.indexes.is_empty() && cat.readers(r.id).next().is_none())
        .collect();
    let texts = (views.iter())
        .map(|v| create_view_statement(&cat, v).map_err(GnitzSqlError::rejected))
        .collect::<Result<Vec<_>, _>>()?;
    let mut parsed = Vec::with_capacity(views.len());
    for text in &texts {
        let mut statements = split_statements(text)?;
        let [(Statement::CreateView(cv), text)] = &mut statements[..] else {
            unreachable!("a view is declared by one CREATE VIEW");
        };
        cv.or_replace = true;
        parsed.push((cv.clone(), *text));
    }

    // What each view's plan asks of the relations it reads; a view asking
    // nothing plans as it was planned.
    let mut asked: FxHashMap<u64, BTreeSet<usize>> = FxHashMap::default();
    let mut replans = Vec::new();
    for (view, (cv, text)) in views.iter().zip(&parsed) {
        let none = FxHashMap::default();
        let probe = planned(client, schema_name, Descriptors::SERVER, |cat| {
            let measuring = Measuring::new(cat, &none);
            ddl::plan_create_view(cv, *text, &measuring)?;
            Ok(measuring.asked.into_inner())
        })
        .await
        .0?;
        if !probe.is_empty() {
            for (tid, cols) in probe {
                asked.entry(tid).or_default().extend(cols);
            }
            replans.push((view, cv, *text));
        }
    }

    let mut measures = FxHashMap::default();
    for (tid, cols) in &asked {
        // A stream holds no rows, and a system family is no table of a client's.
        if let Some(rel) = cat.relation(*tid)
            && matches!(rel.class(), RelClass::Table | RelClass::View)
        {
            measures.insert(*tid, measure(client, schema_name, rel, cols).await?);
        }
    }

    for (view, cv, text) in replans {
        let chain = planned(client, schema_name, Descriptors::SERVER, |cat| {
            ddl::plan_create_view(cv, text, &Measuring::new(cat, &measures))
        })
        .await
        .0?;
        if let Some(mut chain) = chain {
            // The body as its definition spells it, not as rendered to plan it.
            chain.definition = view.definition.clone();
            client.create_view_chain(chain).await?;
        }
    }
    Ok(SqlResult::Ddl { tag: "ANALYZE" })
}

/// Whether a column's least and greatest value are read: a number's.
fn numeric(tc: TypeCode) -> bool {
    use TypeCode::*;
    matches!(tc, U8 | I8 | U16 | I16 | U32 | I32 | U64 | I64 | F32 | F64 | Decimal)
}

/// What `rel` holds of the columns `asked`, by schema position: one read for
/// its rows and their numeric columns' bounds, and one per other non-float
/// column grouped by it, whose groups are its distinct values. A hidden column
/// no read names is left unmeasured.
async fn measure(
    client: &mut GnitzClient,
    schema_name: &str,
    rel: &CatalogRelation,
    asked: &BTreeSet<usize>,
) -> Result<Measures, GnitzSqlError> {
    let name = qualified_name(rel);
    let cols: Vec<(usize, _)> = (asked.iter())
        .filter_map(|&i| Some((i, &rel.columns.get(i)?.def)))
        .filter(|(_, c)| !c.is_hidden)
        .collect();
    let mut items = vec!["COUNT(*)".to_string()];
    for (_, c) in cols.iter().filter(|(_, c)| numeric(c.ty.tc)) {
        let col = column_text(&c.name);
        items.push(format!("MIN(CAST({col} AS DOUBLE)), MAX(CAST({col} AS DOUBLE))"));
    }
    let head = read_rows(client, schema_name, &format!("SELECT {} FROM {name}", items.join(", "))).await?;
    let unreadable = |e: gnitz_core::ValueError| GnitzSqlError::rejected(format!("ANALYZE {}: {e}", rel.qualified()));
    let row = head.batch.rows().next().expect("a global aggregate answers one row");
    let rows = (row.get::<i64>(0).map_err(unreadable)? as f64).max(1.0);

    let mut measured = FxHashMap::default();
    let mut at = 1;
    for (i, c) in cols {
        let bounds = match numeric(c.ty.tc) {
            true => {
                let least = row.get::<Option<f64>>(at).map_err(unreadable)?;
                let most = row.get::<Option<f64>>(at + 1).map_err(unreadable)?;
                at += 2;
                least.zip(most)
            }
            false => None,
        };
        let distinct = match c.ty.tc.is_float() {
            true => None,
            // A key of one column holds as many values as rows.
            false if rel.pk.as_slice() == [i as u32] => Some(rows),
            false => {
                let col = column_text(&c.name);
                let groups =
                    read_rows(client, schema_name, &format!("SELECT {col} FROM {name} GROUP BY {col}")).await?;
                Some((groups.batch.rows().len() as f64).max(1.0))
            }
        };
        measured.insert(i, ColMeasures { distinct, bounds });
    }
    Ok(Measures { rows, cols: measured })
}
