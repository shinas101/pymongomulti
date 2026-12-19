"""Exception hierarchy and failure outcome types for PyMongoMulti."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class WriteOutcome(str, Enum):
    """Outcome classification for a cluster participating in a write operation."""

    SUCCEEDED = "succeeded"
    FAILED = "failed"
    UNATTEMPTED = "unattempted"
    UNKNOWN = "unknown"


@dataclass(frozen=True, slots=True)
class ClusterFailure:
    """Structured failure record for a single cluster."""

    cluster_id: str
    error: Exception
    outcome: WriteOutcome = WriteOutcome.FAILED
    message: str = ""

    def __post_init__(self) -> None:
        if not self.message:
            object.__setattr__(self, "message", f"{type(self.error).__name__}: {self.error}")


class MultiMongoError(Exception):
    """Base exception for all PyMongoMulti errors."""


class ConfigurationError(MultiMongoError):
    """Raised when client, cluster, or strategy configuration is invalid."""


class ClusterConnectionError(MultiMongoError):
    """Raised when connecting to or pinging one or more clusters fails."""

    def __init__(
        self,
        message: str,
        *,
        cluster_id: str | None = None,
        errors: dict[str, Exception] | None = None,
    ) -> None:
        super().__init__(message)
        self.cluster_id = cluster_id
        self.errors: dict[str, Exception] = dict(errors) if errors else {}


class RoutingError(MultiMongoError):
    """Raised when query or write routing cannot determine a valid destination."""


class PartialReadError(MultiMongoError):
    """Raised in strict mode when one or more clusters fail during a read operation."""

    def __init__(
        self,
        message: str,
        *,
        errors: dict[str, Exception],
        partial_results: Any = None,
        succeeded_clusters: tuple[str, ...] = (),
    ) -> None:
        super().__init__(message)
        self.errors: dict[str, Exception] = dict(errors)
        self.partial_results = partial_results
        self.succeeded_clusters = succeeded_clusters


class PartialWriteError(MultiMongoError):
    """Raised when a distributed write fails on one or more clusters.

    Preserves per-cluster outcomes (`SUCCEEDED`, `FAILED`, `UNATTEMPTED`, `UNKNOWN`)
    and any partial result object without implying rollback of committed writes.
    """

    def __init__(
        self,
        message: str,
        *,
        errors: dict[str, Exception],
        outcomes: dict[str, WriteOutcome],
        partial_result: Any = None,
        failures: dict[str, ClusterFailure] | None = None,
    ) -> None:
        super().__init__(message)
        self.errors: dict[str, Exception] = dict(errors)
        self.outcomes: dict[str, WriteOutcome] = dict(outcomes)
        self.partial_result = partial_result
        self.failures: dict[str, ClusterFailure] = (
            dict(failures)
            if failures
            else {
                cid: ClusterFailure(cluster_id=cid, error=err, outcome=self.outcomes.get(cid, WriteOutcome.FAILED))
                for cid, err in self.errors.items()
            }
        )


class AmbiguousWriteError(MultiMongoError):
    """Raised when a single-document or sequential write has an ambiguous outcome.

    For example, a network timeout or connection reset after sending a write where
    the server may or may not have applied the mutation. Callers must not assume
    the write did not happen and must not retry blindly on another cluster.
    """

    def __init__(
        self,
        message: str,
        *,
        cluster_id: str,
        cause: Exception,
        operation: str = "",
        outcomes: dict[str, WriteOutcome] | None = None,
    ) -> None:
        super().__init__(message)
        self.cluster_id = cluster_id
        self.cause = cause
        self.operation = operation
        self.outcomes: dict[str, WriteOutcome] = dict(outcomes) if outcomes else {
            cluster_id: WriteOutcome.UNKNOWN
        }


class UnsupportedOperationError(MultiMongoError):
    """Raised when an operation or option combination has no safe distributed semantics."""
