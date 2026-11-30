from gnitz._native import (
    GnitzError, GnitzRefusedError, GnitzConnectionError,
    GnitzConflictError, GnitzDeltaExpiredError,
    GnitzSalFullError, GnitzMirrorPoisonedError, GnitzMirrorBehindError,
    GnitzNotFoundError, GnitzIntegrityError, GnitzDataError, Row, ScanResult,
    ColumnDef, Schema, ZSetBatch, GnitzClient, AsyncGnitzClient,
    PollResult, Pushed, Synced,
    FIRST_USER_TABLE_ID, MAX_COLUMNS, MAX_IN_FLIGHT,
    fault_seams,
)
from gnitz.server import LocalServer, find_server, local_server
from gnitz._types import (
    TypeCode, SqlResult,
    DdlResult, RowsAffectedResult, RowsResult,
    TransactionStartedResult, TransactionCommittedResult,
    TransactionRolledBackResult, SavepointResult,
)

# A type checker takes a typed package's imports as private unless they are
# listed here.
__all__ = [
    "GnitzError", "GnitzRefusedError", "GnitzConnectionError",
    "GnitzConflictError", "GnitzDeltaExpiredError",
    "GnitzSalFullError", "GnitzMirrorPoisonedError", "GnitzMirrorBehindError",
    "GnitzNotFoundError",
    "GnitzIntegrityError", "GnitzDataError", "Row", "ScanResult",
    "ColumnDef", "Schema", "ZSetBatch", "GnitzClient", "AsyncGnitzClient",
    "PollResult", "Pushed", "Synced",
    "FIRST_USER_TABLE_ID", "MAX_COLUMNS", "MAX_IN_FLIGHT",
    "fault_seams",
    "TypeCode", "SqlResult",
    "DdlResult", "RowsAffectedResult", "RowsResult",
    "TransactionStartedResult", "TransactionCommittedResult",
    "TransactionRolledBackResult", "SavepointResult",
    "connect", "LocalServer", "find_server", "local_server",
]


def connect(target: str | None = None, schema: str = "public") -> GnitzClient:
    """A connection to the server at `target` — a Unix socket path or a
    ``tls://`` target, ``GNITZ_TARGET`` where it is not given — whose
    unqualified relation names resolve in `schema`; `other.name` names a
    relation of another schema."""
    return GnitzClient(target, schema)
