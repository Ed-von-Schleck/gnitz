//! A table's non-column properties and a view's `WITH` options.

use std::num::NonZeroU64;

/// How a table's rows are spread over the workers.
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub enum TableDistribution {
    /// Hash-distributed by the first `prefix_len` PK columns; `0` = the full PK.
    Keyed { prefix_len: u8 },
    /// A full copy on every worker.
    Replicated,
}

impl TableDistribution {
    /// This distribution under a `CLUSTER BY` prefix of `prefix_len` PK columns,
    /// `0` for none: a keyed one takes the prefix, a replicated one refuses any.
    pub fn cluster_by(self, prefix_len: u8) -> Result<Self, String> {
        match (self, prefix_len) {
            (TableDistribution::Keyed { .. }, prefix_len) => Ok(TableDistribution::Keyed { prefix_len }),
            (TableDistribution::Replicated, 0) => Ok(TableDistribution::Replicated),
            (TableDistribution::Replicated, k) => Err(format!(
                "REPLICATED and CLUSTER BY are mutually exclusive: a replicated table keeps \
                 a full copy on every worker, so a hash-distribution prefix (k={k}) is meaningless"
            )),
        }
    }
}

/// Hash-distributed by the full PK.
impl Default for TableDistribution {
    fn default() -> Self {
        TableDistribution::Keyed { prefix_len: 0 }
    }
}

/// The non-column properties of a `CREATE TABLE`, as its `TABLE_TAB` row states
/// them.
#[derive(Copy, Clone, Default, PartialEq, Eq, Debug)]
pub struct TableProps {
    /// A storeless ingestion point rather than a table: it holds no rows, its
    /// key is not unique, and nothing it ingests survives a restart.
    pub stream: bool,
    /// INSERT draws the table's single PK column from a sequence.
    pub serial: bool,
    /// Where the rows live. A `Keyed` prefix is `CLUSTER BY` the PK's leading
    /// prefix; the SQL planner validates it against the PK.
    pub distribution: TableDistribution,
    /// The table's store codes its shards' heaps under a symbol table where
    /// that pays.
    pub compress: bool,
}

impl TableProps {
    /// The rules these properties must meet against a PK of `pk_len` columns,
    /// and between each other.
    pub fn validate(&self, pk_len: usize) -> Result<(), String> {
        if let TableDistribution::Keyed { prefix_len } = self.distribution
            && prefix_len as usize > pk_len
        {
            return Err(format!(
                "distribution prefix length {prefix_len} exceeds PK column count {pk_len}"
            ));
        }
        if self.compress && self.stream {
            return Err("a stream cannot be compressed: it holds no rows".to_string());
        }
        if self.serial && self.stream {
            return Err("a stream cannot be SERIAL: it holds no rows to seed the generator from".to_string());
        }
        if self.serial && pk_len != 1 {
            return Err("a SERIAL table's primary key is its one SERIAL column".to_string());
        }
        Ok(())
    }
}

/// The `WITH (…)` options of one user-named view.
#[derive(Copy, Clone, Default, PartialEq, Eq, Debug)]
pub struct ViewProps {
    pub budget: ViewBudget,
    /// `WITH (compress = …)`: the view's output store codes its heaps.
    pub compress: bool,
}

/// The byte budget a view's `WITH (…)` names, if any.
#[derive(Copy, Clone, Default, PartialEq, Eq, Debug)]
pub enum ViewBudget {
    #[default]
    Plain,
    /// `WITH (capacity = …)`: the view's output store is bounded, dehydrating past it.
    Bounded { capacity_bytes: NonZeroU64 },
    /// `WITH (delta = …)`: the view keeps its recent deltas in a store of its own.
    Fed { delta_bytes: NonZeroU64 },
}

impl ViewBudget {
    /// The props two optional budgets name.
    pub fn from_budgets(
        capacity_bytes: Option<NonZeroU64>,
        delta_bytes: Option<NonZeroU64>,
    ) -> Result<ViewBudget, String> {
        match (capacity_bytes, delta_bytes) {
            (None, None) => Ok(ViewBudget::Plain),
            (Some(capacity_bytes), None) => Ok(ViewBudget::Bounded { capacity_bytes }),
            (None, Some(delta_bytes)) => Ok(ViewBudget::Fed { delta_bytes }),
            (Some(_), Some(_)) => Err("a capacity-bounded view cannot carry a delta feed: its bootstrap read \
                                       hydrates from the source relation's live store, which no tick round governs"
                .to_string()),
        }
    }

    pub fn capacity_bytes(self) -> Option<u64> {
        match self {
            ViewBudget::Bounded { capacity_bytes } => Some(capacity_bytes.get()),
            _ => None,
        }
    }

    pub fn delta_bytes(self) -> Option<u64> {
        match self {
            ViewBudget::Fed { delta_bytes } => Some(delta_bytes.get()),
            _ => None,
        }
    }
}

/// Binary units a size string takes, ascending.
const SIZE_UNITS: [(&str, u64); 4] = [("B", 1), ("KB", 1 << 10), ("MB", 1 << 20), ("GB", 1 << 30)];

/// Why a string is no size.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SizeError {
    /// Not `<uint><unit>`.
    Malformed,
    /// Zero, or past a `u64`.
    OutOfRange,
}

/// `<uint><unit>`, with optional spaces around and between, unit in {B, KB,
/// MB, GB} in any case, binary (KB = 2^10): a view's `capacity` and `delta`,
/// and the server's `--repl-retain`. Zero is out of range: every size names a
/// store that must hold something.
pub fn parse_size(text: &str) -> Result<NonZeroU64, SizeError> {
    let trimmed = text.trim();
    let digits = trimmed.len() - trimmed.trim_start_matches(|c: char| c.is_ascii_digit()).len();
    let (num, unit) = trimmed.split_at(digits);
    // `None` for a count too long for a `u64`, which is out of range, not malformed.
    let num = match num.parse::<u64>() {
        Ok(n) => Some(n),
        Err(e) if *e.kind() == std::num::IntErrorKind::PosOverflow => None,
        Err(_) => return Err(SizeError::Malformed),
    };
    let unit = unit.trim();
    let mult = (SIZE_UNITS.iter())
        .find(|(u, _)| unit.eq_ignore_ascii_case(u))
        .map(|&(_, m)| m)
        .ok_or(SizeError::Malformed)?;
    num.and_then(|n| n.checked_mul(mult))
        .and_then(NonZeroU64::new)
        .ok_or(SizeError::OutOfRange)
}

/// `bytes` in the largest unit that divides it: [`parse_size`]'s inverse.
pub fn size_text(bytes: u64) -> String {
    let (unit, mult) = (SIZE_UNITS.iter().rev())
        .find(|&&(_, m)| bytes.is_multiple_of(m))
        .expect("every count is a whole number of bytes");
    format!("{} {unit}", bytes / mult)
}

#[cfg(test)]
#[path = "tests/props.rs"]
mod tests;
