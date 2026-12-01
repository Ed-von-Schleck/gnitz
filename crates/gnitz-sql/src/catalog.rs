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

    /// The rows of relation `tid` as an `ANALYZE` planning this statement
    /// counted them; `None` where none did.
    fn measured_rows(&self, _tid: u64) -> Option<f64> {
        None
    }

    /// Column `col`, by schema position, of relation `tid` as an `ANALYZE`
    /// planning this statement read it; `None` where none did.
    fn measured_column(&self, _tid: u64, _col: usize) -> Option<ColMeasures> {
        None
    }

    /// The relation `name` a statement reads: [`Self::probe`], with absence an error.
    fn probe_relation(&self, name: &RelName) -> Result<Arc<RelDescriptor>, GnitzSqlError> {
        self.probe(name).ok_or_else(|| missing_relation(name))
    }
}

/// What an `ANALYZE` read of one column.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ColMeasures {
    /// Its distinct values, at least one; `None` for a float column, which no
    /// read groups by.
    pub(crate) distinct: Option<f64>,
    /// Its least and greatest value, for a numeric column holding one.
    pub(crate) bounds: Option<(f64, f64)>,
}
