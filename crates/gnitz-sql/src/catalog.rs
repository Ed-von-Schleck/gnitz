//! The relations a statement's plan reads, as every planner probes them.

use crate::error::{GnitzSqlError, missing_relation};
use gnitz_core::{RelDescriptor, RelName};
use std::sync::Arc;

/// The relations a statement's plan reads.
pub(crate) trait Catalog {
    /// The session's schema.
    fn schema_name(&self) -> &str;

    /// The relation `name` resolves to, `None` for a free name.
    fn probe(&self, name: &RelName) -> Option<Arc<RelDescriptor>>;

    /// The rows of relation `tid` that `filter`, an SQL condition over its
    /// columns or empty for all of them, keeps, at least one, as an `ANALYZE`
    /// planning this statement counted them; `None` where none did.
    fn measured_rows(&self, _tid: u64, _filter: &str) -> Option<f64> {
        None
    }

    /// The rows the equi-join of two relations' filtered rows holds — the pairs
    /// agreeing on every key column, none of them NULL — as an `ANALYZE`
    /// planning this statement read it, `None` where none did.
    fn measured_join(&self, _sides: &[JoinOperand; 2]) -> Option<f64> {
        None
    }

    /// The relation `name` a statement reads: [`Self::probe`], with absence an error.
    fn probe_relation(&self, name: &RelName) -> Result<Arc<RelDescriptor>, GnitzSqlError> {
        self.probe(name).ok_or_else(|| missing_relation(name))
    }
}

/// One side of an equi-join: the rows of relation `tid` that `filter`, an SQL
/// condition over its columns or empty, keeps, keyed by its columns `cols`, as
/// SQL names them, in the order they are equated to the other side's.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct JoinOperand {
    pub(crate) tid: u64,
    pub(crate) cols: Vec<String>,
    pub(crate) filter: String,
}
