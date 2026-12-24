"""PyMongoMulti: unified interface for multiple independent MongoDB clusters."""

from pymongomulti.asynchronous import (
    AsyncMultiCollection,
    AsyncMultiCursor,
    AsyncMultiDatabase,
    AsyncMultiMongoClient,
)
from pymongomulti.changestream import MultiChangeStream
from pymongomulti.client import MultiMongoClient
from pymongomulti.collection import MultiCollection
from pymongomulti.config import ClusterConfig, MultiClientOptions, redact_uri
from pymongomulti.coordinator import DistributedCoordinator
from pymongomulti.cursor import MultiCursor
from pymongomulti.database import MultiDatabase
from pymongomulti.document import TrackedDocument, unwrap_document, wrap_document
from pymongomulti.errors import (
    AggregationMemoryLimitError,
    AmbiguousWriteError,
    ChangeStreamRecoveryError,
    ClusterConnectionError,
    ClusterFailure,
    CompensationError,
    ConfigurationError,
    ConsistencyError,
    CoordinatorUnavailableError,
    DistributedTransactionError,
    GlobalDuplicateKeyError,
    MigrationError,
    MultiMongoError,
    PartialReadError,
    PartialWriteError,
    PartitionOwnershipError,
    ReplicationError,
    RoutingError,
    UnsupportedOperationError,
    WriteOutcome,
)
from pymongomulti.results import (
    MultiBulkWriteResult,
    MultiDeleteResult,
    MultiInsertManyResult,
    MultiInsertOneResult,
    MultiUpdateResult,
)
from pymongomulti.transactions import MultiSession, SagaTransaction

__version__ = "0.2.0"

__all__ = [
    "AggregationMemoryLimitError",
    "AmbiguousWriteError",
    "AsyncMultiCollection",
    "AsyncMultiCursor",
    "AsyncMultiDatabase",
    "AsyncMultiMongoClient",
    "ChangeStreamRecoveryError",
    "ClusterConfig",
    "ClusterConnectionError",
    "ClusterFailure",
    "CompensationError",
    "ConfigurationError",
    "ConsistencyError",
    "CoordinatorUnavailableError",
    "DistributedCoordinator",
    "DistributedTransactionError",
    "GlobalDuplicateKeyError",
    "MigrationError",
    "MultiBulkWriteResult",
    "MultiChangeStream",
    "MultiClientOptions",
    "MultiCollection",
    "MultiCursor",
    "MultiDatabase",
    "MultiDeleteResult",
    "MultiInsertManyResult",
    "MultiInsertOneResult",
    "MultiMongoClient",
    "MultiMongoError",
    "MultiSession",
    "MultiUpdateResult",
    "PartialReadError",
    "PartialWriteError",
    "PartitionOwnershipError",
    "ReplicationError",
    "RoutingError",
    "SagaTransaction",
    "TrackedDocument",
    "UnsupportedOperationError",
    "WriteOutcome",
    "__version__",
    "redact_uri",
    "unwrap_document",
    "wrap_document",
]
