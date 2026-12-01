//! The gnitz client core: the connection to a server and the wire protocol it
//! speaks, the client-side schema and batch and the typed values its rows read
//! as, the DDL and transaction verbs, and the mirror state machine.
//!
//! A module's unit tests sit in the `tests/` directory beside it; tests no single
//! module owns — the client against a real server, gated on the `integration`
//! feature — live in `suites/`.

mod batch;
mod catalog;
mod client;
mod connection;
mod ddl;
mod error;
mod host;
mod mirror;
mod pushed;
pub mod recording;
mod rel_name;
mod repl;
mod row;
mod schema;
mod snapshot;
#[cfg(all(test, feature = "integration"))]
mod suites;
#[cfg(test)]
mod test_support;
mod transport;
mod txn;
mod write_frames;

pub use batch::{RowMark, ZSetBatch};
pub use catalog::{CATALOG_FAMILIES, Catalog, CatalogRelation, RelProps};
pub use client::{GnitzClient, env_target};
pub use connection::{MAX_IN_FLIGHT, MAX_QUEUED_BYTES, RelDescriptor, ScanReply};
pub use ddl::{ColumnChange, InlineUniqueIndex, PlannedView, TableDef, ViewBundle, pending_id};
pub use error::{ClientError, ProtocolError, not_found};
pub use gnitz_wire::repl::ReplCut;
pub use host::{BlockingHost, BoxFut, Host, Job, Op, Pending, Promise, Sent, block_on, finished, promise, serve};
pub use mirror::{MirrorReads, MirrorStore, Planner, PollOutcome, PollResult, Subscription};
pub use pushed::{Delivery, Pushed, Synced};
pub use rel_name::RelName;
pub use repl::{ReplGroup, ReplReply, ReplZone};
pub use row::{ColumnIndex, Date, Decimal, FromValue, Row, Timestamp, Uuid, Value, ValueError};
pub use schema::{Schema, sys_schema};
pub use snapshot::DEFAULT_PAGE_ROWS;
pub use transport::{ClientTransport, Interest};
pub use txn::{RmwRead, SavepointId};
