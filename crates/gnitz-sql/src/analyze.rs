//! `ANALYZE`: the views it names planned again from their definitions, against
//! what the relations they read hold now.
//!
//! A view's join order is chosen when it is planned, which is usually before its
//! sources hold rows; then only the shape of its body informs it. `ANALYZE`
//! plans each view once to learn what its join order asks of its relations —
//! their rows, and the rows their comparisons with constants keep — counts that
//! by ordinary reads, and plans the view again with the counts. Each equi-join
//! its order weighs is measured too: both relations' filtered rows grouped by
//! their join key, whose matching groups give the join's own rows — what a
//! filter correlated with how many rows a key joins makes of it, which the
//! relations' counts alone do not tell. They inform that planning alone and are
//! kept nowhere. A view whose order asks nothing, or whose plan comes out the
//! same, is left as it stands.

use crate::catalog::{Catalog, JoinOperand};
use crate::ddl::render::view_body;
use crate::ddl::view_def::ViewDefinition;
use crate::dispatch::{Descriptors, planned, read_rows};
use crate::error::{GnitzSqlError, missing_relation, reject_if};
use crate::hir::{LoweredView, ViewBody, bind_and_lower};
use crate::names::extract_object_name;
use crate::{GnitzDialect, SqlResult, qualified_name};
use gnitz_core::{CatalogRelation, GnitzClient, RelDescriptor, RelName, RelProps, ViewBundle};
use gnitz_core::{Decimal, Value};
use gnitz_wire::RelClass;
use rustc_hash::FxHashMap;
use sqlparser::ast::{Analyze, Ident, Query};
use sqlparser::parser::Parser;
use std::cell::RefCell;
use std::sync::Arc;

const CTX: &str = "ANALYZE";

/// What `ANALYZE` read, by what a plan asked: each relation's rows a filter
/// keeps, and each equi-join's rows, `None` until read.
#[derive(Debug, Default)]
pub(crate) struct Analyzed {
    pub(crate) rows: FxHashMap<(u64, String), Option<f64>>,
    pub(crate) joins: FxHashMap<[JoinOperand; 2], Option<f64>>,
}

/// A catalog answering, over `cat`, what `read` holds, and noting in `asked`
/// each count and join a plan asks about.
pub(crate) struct Measuring<'a> {
    cat: &'a dyn Catalog,
    read: &'a Analyzed,
    asked: RefCell<Analyzed>,
}

impl<'a> Measuring<'a> {
    pub(crate) fn new(cat: &'a dyn Catalog, read: &'a Analyzed) -> Self {
        Measuring { cat, read, asked: RefCell::default() }
    }
}

impl Catalog for Measuring<'_> {
    fn schema_name(&self) -> &str {
        self.cat.schema_name()
    }

    fn probe(&self, name: &RelName) -> Option<Arc<RelDescriptor>> {
        self.cat.probe(name)
    }

    fn measured_rows(&self, tid: u64, filter: &str) -> Option<f64> {
        let key = (tid, filter.to_string());
        let measured = self.read.rows.get(&key).copied().flatten();
        self.asked.borrow_mut().rows.entry(key).or_default();
        measured
    }

    fn measured_join(&self, sides: &[JoinOperand; 2]) -> Option<f64> {
        self.asked.borrow_mut().joins.entry(sides.clone()).or_default();
        *self.read.joins.get(sides)?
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
    let mut read = Analyzed::default();
    let mut replans = Vec::new();
    for view in views {
        let def = ViewDefinition::decode(&view.definition)
            .map_err(|e| GnitzSqlError::rejected(format!("{}: {e}", view.qualified())))?;
        let body = view_body(&cat, &def).map_err(GnitzSqlError::rejected)?;
        let body = Parser::new(&GnitzDialect).try_with_sql(&body)?.parse_query()?;
        let asked = planned(client, schema_name, Descriptors::SERVER, |cat| {
            let measuring = Measuring::new(cat, &read);
            plan(&measuring, view, &body)?;
            Ok(measuring.asked.into_inner())
        })
        .await
        .0?;
        // A join is asked about beside the relations it joins.
        if !asked.rows.is_empty() {
            read.rows.extend(asked.rows);
            read.joins.extend(asked.joins);
            replans.push((view, body));
        }
    }

    // Each operand's keys read once, however many joins it is a side of; their
    // groups' rows are the operand's filtered rows too.
    let mut keys = FxHashMap::<JoinOperand, KeyCounts>::default();
    for (sides, measured) in &mut read.joins {
        let [Some(a), Some(b)] = sides.each_ref().map(|s| cat.relation(s.tid)) else {
            continue;
        };
        for (side, rel) in sides.iter().zip([a, b]) {
            if !keys.contains_key(side) {
                let counts = key_counts(client, schema_name, rel, side).await?;
                read.rows.insert((side.tid, side.filter.clone()), Some(counts.rows));
                keys.insert(side.clone(), counts);
            }
        }
        // The pairs agreeing on a key, counted over the side holding fewer keys.
        let [a, b] = sides.each_ref().map(|s| &keys[s].groups);
        let (small, large) = match a.len() <= b.len() {
            true => (a, b),
            false => (b, a),
        };
        *measured = Some(
            small
                .iter()
                .map(|(k, n)| n * large.get(k).copied().unwrap_or(0.0))
                .sum(),
        );
    }
    drop(keys);
    for ((tid, filter), measured) in read.rows.iter_mut().filter(|(_, m)| m.is_none()) {
        if let Some(rel) = cat.relation(*tid) {
            *measured = Some(count(client, schema_name, rel, filter).await?);
        }
    }

    for (view, body) in replans {
        let chain = planned(client, schema_name, Descriptors::SERVER, |cat| {
            plan(&Measuring::new(cat, &read), view, &body)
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

/// `rel`'s rows `filter`, an SQL condition or empty, keeps, at least one: a
/// relation with no rows still has its rows' share of a join.
async fn count(
    client: &mut GnitzClient,
    schema_name: &str,
    rel: &CatalogRelation,
    filter: &str,
) -> Result<f64, GnitzSqlError> {
    let sql = format!("SELECT COUNT(*) FROM {}{}", qualified_name(rel), where_clause(filter));
    let reply = read_rows(client, schema_name, &sql).await?;
    let row = reply.batch.rows().next().expect("a global aggregate answers one row");
    let rows = row.get::<i64>(0).map_err(|e| unreadable(rel, e))?;
    Ok((rows as f64).max(1.0))
}

/// `filter`, an SQL condition or empty, as a read's WHERE clause.
fn where_clause(filter: &str) -> String {
    match filter.is_empty() {
        true => String::new(),
        false => format!(" WHERE {filter}"),
    }
}

fn unreadable(rel: &CatalogRelation, e: gnitz_core::ValueError) -> GnitzSqlError {
    GnitzSqlError::rejected(format!("{CTX} {}: {e}", rel.qualified()))
}

/// One value of a join key column, as an equi-join compares it to the other
/// side's: a number by its value and scale, trailing zeros dropped, whatever
/// its type — a DATE or TIMESTAMP by the integer it is stored as — and a string
/// or blob by its bytes.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum KeyAtom {
    Num(i128, u8),
    Bytes(Box<[u8]>),
}

impl KeyAtom {
    /// `v` as a key compares it; `None` for NULL, which matches nothing, and
    /// for a float, which keys no join.
    fn of(v: Value<'_>) -> Option<KeyAtom> {
        let int = |x: i128| KeyAtom::Num(x, 0);
        Some(match v {
            Value::Null | Value::F32(_) | Value::F64(_) => return None,
            Value::Bool(x) => int(x.into()),
            Value::I8(x) => int(x.into()),
            Value::I16(x) => int(x.into()),
            Value::I32(x) => int(x.into()),
            Value::I64(x) => int(x.into()),
            Value::I128(x) => int(x),
            Value::U8(x) => int(x.into()),
            Value::U16(x) => int(x.into()),
            Value::U32(x) => int(x.into()),
            Value::U64(x) => int(x.into()),
            // Its bits: no join equates a 128-bit unsigned column to a signed
            // one, so such a value meets only one read the same way.
            Value::U128(x) => int(x as i128),
            Value::Uuid(x) => int(x.0 as i128),
            Value::Date(x) => int(x.0.into()),
            Value::Timestamp(x) => int(x.0.into()),
            Value::Decimal(Decimal { mut value, mut scale }) => {
                while scale > 0 && value % 10 == 0 {
                    (value, scale) = (value / 10, scale - 1);
                }
                KeyAtom::Num(value.into(), scale)
            }
            Value::String(x) => KeyAtom::Bytes(x.as_bytes().into()),
            Value::Blob(x) => KeyAtom::Bytes(x.into()),
        })
    }
}

/// An operand's rows, at least one, and how many of them hold each key with no
/// NULL in it.
struct KeyCounts {
    rows: f64,
    groups: FxHashMap<Vec<KeyAtom>, f64>,
}

/// Read `side` of relation `rel` grouped by its key.
async fn key_counts(
    client: &mut GnitzClient,
    schema_name: &str,
    rel: &CatalogRelation,
    side: &JoinOperand,
) -> Result<KeyCounts, GnitzSqlError> {
    let cols = &side.cols;
    let list = cols.join(", ");
    let sql = format!(
        "SELECT {list}, COUNT(*) FROM {}{} GROUP BY {list}",
        qualified_name(rel),
        where_clause(&side.filter)
    );
    let reply = read_rows(client, schema_name, &sql).await?;
    let unreadable = |e| unreadable(rel, e);
    let mut counts = KeyCounts { rows: 0.0, groups: FxHashMap::default() };
    for row in reply.batch.rows() {
        let n = row.get::<i64>(cols.len()).map_err(unreadable)? as f64;
        counts.rows += n;
        let key: Option<Vec<KeyAtom>> = (0..cols.len())
            .map(|i| row.get::<Value>(i).map(KeyAtom::of))
            .collect::<Result<_, _>>()
            .map_err(unreadable)?;
        if let Some(key) = key {
            *counts.groups.entry(key).or_default() += n;
        }
    }
    counts.rows = counts.rows.max(1.0);
    Ok(counts)
}
