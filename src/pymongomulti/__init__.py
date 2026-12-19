"""PyMongoMulti: unified interface for multiple independent MongoDB clusters."""

from pymongomulti.asynchronous import (
    AsyncMultiCollection,
    AsyncMultiCursor,
    AsyncMultiDatabase,
    AsyncMultiMongoClient,
)
from pymongomulti.client import MultiMongoClient
from pymongomulti.collection import MultiCollection
from pymongomulti.config import ClusterConfig, MultiClientOptions, redact_uri
from pymongomulti.cursor import MultiCursor
from pymongomulti.database import MultiDatabase
from pymongomulti.document import TrackedDocument, unwrap_document, wrap_document
from pymongomulti.errors import (
    AmbiguousWriteError,
    ClusterConnectionError,
    ClusterFailure,
    ConfigurationError,
    MultiMongoError,
    PartialReadError,
    PartialWriteError,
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

__version__ = "0.1.0"

__all__ = [
    "AmbiguousWriteError",
    "AsyncMultiCollection",
    "AsyncMultiCursor",
    "AsyncMultiDatabase",
    "AsyncMultiMongoClient",
    "ClusterConfig",
    "ClusterConnectionError",
    "ClusterFailure",
    "ConfigurationError",
    "MultiBulkWriteResult",
    "MultiClientOptions",
    "MultiCollection",
    "MultiCursor",
    "MultiDatabase",
    "MultiDeleteResult",
    "MultiInsertManyResult",
    "MultiInsertOneResult",
    "MultiMongoClient",
    "MultiMongoError",
    "MultiUpdateResult",
    "PartialReadError",
    "PartialWriteError",
    "RoutingError",
    "TrackedDocument",
    "UnsupportedOperationError",
    "WriteOutcome",
    "__version__",
    "redact_uri",
    "unwrap_document",
    "wrap_document",
]
