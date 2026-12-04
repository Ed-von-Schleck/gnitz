from gnitz._native import (
    FIRST_USER_TABLE_ID,
    MAX_COLUMNS,
    MAX_IN_FLIGHT,
    AsyncGnitzClient,
    ColumnDef,
    GnitzClient,
    GnitzConflictError,
    GnitzConnectionError,
    GnitzDataError,
    GnitzDeltaExpiredError,
    GnitzError,
    GnitzIntegrityError,
    GnitzMirrorBehindError,
    GnitzMirrorPoisonedError,
    GnitzNotFoundError,
    GnitzRefusedError,
    GnitzSalFullError,
    PollResult,
    Pushed,
    Row,
    ScanResult,
    Schema,
    Synced,
    ZSetBatch,
    fault_seams,
)
from gnitz._types import (
    DdlResult,
    RowsAffectedResult,
    RowsResult,
    SavepointResult,
    SqlResult,
    TransactionCommittedResult,
    TransactionRolledBackResult,
    TransactionStartedResult,
    TypeCode,
)
from gnitz.server import LocalServer, find_server, local_server

# A type checker takes a typed package's imports as private unless they are
# listed here.
__all__ = [
    "FIRST_USER_TABLE_ID",
    "MAX_COLUMNS",
    "MAX_IN_FLIGHT",
    "AsyncGnitzClient",
    "ColumnDef",
    "DdlResult",
    "GnitzClient",
    "GnitzConflictError",
    "GnitzConnectionError",
    "GnitzDataError",
    "GnitzDeltaExpiredError",
    "GnitzError",
    "GnitzIntegrityError",
    "GnitzMirrorBehindError",
    "GnitzMirrorPoisonedError",
    "GnitzNotFoundError",
    "GnitzRefusedError",
    "GnitzSalFullError",
    "LocalServer",
    "PollResult",
    "Pushed",
    "Row",
    "RowsAffectedResult",
    "RowsResult",
    "SavepointResult",
    "ScanResult",
    "Schema",
    "SqlResult",
    "Synced",
    "TransactionCommittedResult",
    "TransactionRolledBackResult",
    "TransactionStartedResult",
    "TypeCode",
    "ZSetBatch",
    "connect",
    "fault_seams",
    "find_server",
    "local_server",
]


def connect(target: str | None = None, schema: str = "public") -> GnitzClient:
    """A connection to the server at `target` — a Unix socket path or a
    ``tls://`` target, ``GNITZ_TARGET`` where it is not given — whose
    unqualified relation names resolve in `schema`; `other.name` names a
    relation of another schema."""
    return GnitzClient(target, schema)
