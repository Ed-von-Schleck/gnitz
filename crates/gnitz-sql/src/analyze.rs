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
use crate::ddl::render::view_body;
use crate::ddl::view_def::ViewDefinition;
use crate::dispatch::{Descriptors, planned, read_rows};
use crate::error::{GnitzSqlError, missing_relation, reject_if};
use crate::hir::{LoweredView, ViewBody, bind_and_lower};
use crate::names::{column_text, extract_object_name};
use crate::{GnitzDialect, SqlResult, qualified_name};
use gnitz_core::{CatalogRelation, GnitzClient, RelDescriptor, RelName, RelProps, ViewBundle};
use gnitz_wire::{RelClass, TypeCode};
use rustc_hash::FxHashMap;
use sqlparser::ast::{Analyze, Ident, Query};
use sqlparser::parser::Parser;
use std::cell::RefCell;
use std::sync::Arc;

const CTX: &str = "ANALYZE";

/// What `ANALYZE` read of one relation, by what a plan asked of it.
#[derive(Debug, Default)]
pub(crate) struct Measures {
    /// Its rows, at least one: a relation with no rows still has its rows'
    /// share of a join. `None` until read.
    pub(crate) rows: Option<f64>,
    /// The columns a plan asked about, by schema position.
    pub(crate) cols: FxHashMap<usize, ColMeasures>,
}

/// A catalog answering, over `cat`, what `measures` holds, and noting in `asked`
/// each relation, and column of it, a plan asks about.
pub(crate) struct Measuring<'a> {
    cat: &'a dyn Catalog,
    measures: &'a FxHashMap<u64, Measures>,
    asked: RefCell<FxHashMap<u64, Measures>>,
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
        self.measures.get(&tid)?.rows
    }

    fn measured_column(&self, tid: u64, col: usize) -> ColMeasures {
        let mut asked = self.asked.borrow_mut();
        asked.entry(tid).or_default().cols.entry(col).or_default();
        let measured = self.measures.get(&tid).and_then(|m| m.cols.get(&col));
        measured.copied().unwrap_or_default()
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
    let views = (cat.relations.iter())
        .filter(|r| matches!(r.props, RelProps::View(_)))
        .filter(|r| named.is_none_or(|id| r.reads.contains(&id)))
        .filter(|r| r.indexes.is_empty() && cat.readers(r.id).next().is_none());

    // What each view's plan asks of the relations it reads; a view asking
    // nothing plans as it was planned.
    let mut measures = FxHashMap::<u64, Measures>::default();
    let mut replans = Vec::new();
    for view in views {
        let def = ViewDefinition::decode(&view.definition)
            .map_err(|e| GnitzSqlError::rejected(format!("{}: {e}", view.qualified())))?;
        let body = view_body(&cat, &def).map_err(GnitzSqlError::rejected)?;
        let body = Parser::new(&GnitzDialect).try_with_sql(&body)?.parse_query()?;
        let asked = planned(client, schema_name, Descriptors::SERVER, |cat| {
            let measuring = Measuring::new(cat, &measures);
            plan(&measuring, view, &body)?;
            Ok(measuring.asked.into_inner())
        })
        .await
        .0?;
        if !asked.is_empty() {
            for (tid, m) in asked {
                measures.entry(tid).or_default().cols.extend(m.cols);
            }
            replans.push((view, body));
        }
    }

    for (tid, m) in &mut measures {
        // A stream holds no rows, and a system family is no table of a client's.
        if let Some(rel) = cat.relation(*tid)
            && matches!(rel.class(), RelClass::Table | RelClass::View)
        {
            measure(client, schema_name, rel, m).await?;
        }
    }

    for (view, body) in replans {
        let chain = planned(client, schema_name, Descriptors::SERVER, |cat| {
            plan(&Measuring::new(cat, &measures), view, &body)
        })
        .await
        .0?;
        client.create_view_chain(chain).await?;
    }
    Ok(SqlResult::Ddl { tag: CTX })
}

/// View `rel` planned again from `body`, its definition's body as the catalog
/// names its relations now: the chain replacing it under its standing options
/// and definition.
fn plan(cat: &dyn Catalog, rel: &CatalogRelation, body: &Query) -> Result<ViewBundle, GnitzSqlError> {
    let view = ViewBody {
        stmt: CTX,
        replacing: Some(rel.id),
        bounded: rel.class() == RelClass::BoundedView,
    };
    let names: Vec<Ident> = rel.visible_columns().map(|c| Ident::new(&*c.name)).collect();
    let LoweredView { segments, view, .. } = bind_and_lower(cat, body, view, names.iter())?;
    Ok(ViewBundle {
        name: RelName::new(&rel.schema, &rel.name).map_err(GnitzSqlError::rejected)?,
        props: None,
        replacing: Some(rel.id),
        segments,
        view,
        definition: rel.definition.clone(),
    })
}

/// Whether a column's least and greatest value are read: a number's.
fn numeric(tc: TypeCode) -> bool {
    use TypeCode::*;
    matches!(tc, U8 | I8 | U16 | I16 | U32 | I32 | U64 | I64 | F32 | F64 | Decimal)
}

/// Read what `rel` holds of what `m` asks, its columns by schema position: one
/// read for its rows and their numeric columns' bounds, and one per other
/// non-float column grouped by it, whose groups are its distinct values. A
/// hidden column no read names is left unmeasured.
async fn measure(
    client: &mut GnitzClient,
    schema_name: &str,
    rel: &CatalogRelation,
    m: &mut Measures,
) -> Result<(), GnitzSqlError> {
    let name = qualified_name(rel);
    let cols: Vec<_> = (m.cols.iter_mut())
        .filter_map(|(&i, measured)| Some((i, &rel.columns.get(i)?.def, measured)))
        .filter(|(_, c, _)| !c.is_hidden)
        .collect();
    let mut items = vec!["COUNT(*)".to_string()];
    for (_, c, _) in cols.iter().filter(|(_, c, _)| numeric(c.ty.tc)) {
        let col = column_text(&c.name);
        items.push(format!("MIN(CAST({col} AS DOUBLE)), MAX(CAST({col} AS DOUBLE))"));
    }
    let head = read_rows(client, schema_name, &format!("SELECT {} FROM {name}", items.join(", "))).await?;
    let unreadable = |e: gnitz_core::ValueError| GnitzSqlError::rejected(format!("{CTX} {}: {e}", rel.qualified()));
    let row = head.batch.rows().next().expect("a global aggregate answers one row");
    let rows = (row.get::<i64>(0).map_err(unreadable)? as f64).max(1.0);
    m.rows = Some(rows);

    let mut at = 1;
    for (i, c, measured) in cols {
        if numeric(c.ty.tc) {
            let least = row.get::<Option<f64>>(at).map_err(unreadable)?;
            let most = row.get::<Option<f64>>(at + 1).map_err(unreadable)?;
            measured.bounds = least.zip(most);
            at += 2;
        }
        measured.distinct = match c.ty.tc.is_float() {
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
    }
    Ok(())
}
