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
    /// planning this statement read it.
    fn measured_column(&self, _tid: u64, _col: usize) -> ColMeasures {
        ColMeasures::default()
    }

    /// The equi-join of two relations' filtered rows as an `ANALYZE` planning
    /// this statement read it, `None` where none did.
    fn measured_join(&self, _sides: &[JoinOperand; 2]) -> Option<JoinMeasures> {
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

/// What an `ANALYZE` read of an equi-join of two [`JoinOperand`]s.
#[derive(Clone, Copy, Debug)]
pub(crate) struct JoinMeasures {
    /// Each side's rows, at least one.
    pub(crate) rows: [f64; 2],
    /// The rows their join holds: the pairs that agree on every key column,
    /// none of them NULL.
    pub(crate) joined: f64,
}

/// What an `ANALYZE` read of one column.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ColMeasures {
    /// Its distinct values, at least one; `None` where no read grouped by it,
    /// as none does a float column.
    pub(crate) distinct: Option<f64>,
    /// Its least and greatest value, where a read found a numeric column
    /// holding one.
    pub(crate) bounds: Option<(f64, f64)>,
}
