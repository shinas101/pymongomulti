"""Exception hierarchy, failure outcome tracking, and safe error classification."""

from __future__ import annotations

import re
from dataclasses import dataclass
from enum import Enum
from typing import Any

from pymongo.errors import (
    AutoReconnect,
    BulkWriteError,
    ConnectionFailure,
    DuplicateKeyError,
    ExecutionTimeout,
    NetworkTimeout,
    OperationFailure,
    WriteConcernError,
)

_URI_CREDS_RE = re.compile(r"(mongodb(?:\+srv)?://)([^/@\s]+)@")

_AMBIGUOUS_ERRORS = (
    ConnectionFailure,
    AutoReconnect,
    NetworkTimeout,
    ExecutionTimeout,
    WriteConcernError,
)

_QUOTA_PHRASES = (
    "over your space quota",
    "space quota",
    "quota exceeded",
    "no space left",
    "disk full",
    "writes are blocked",
)


def _redact(text: str) -> str:
    """Mask ``user:pass@`` credentials inside MongoDB URIs."""
    return _URI_CREDS_RE.sub(r"\1***:***@", text)


class WriteOutcome(str, Enum):
    """Per-cluster outcome for a distributed write operation."""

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
            object.__setattr__(
                self, "message", _redact(f"{type(self.error).__name__}: {self.error}")
            )


class MultiMongoError(Exception):
    """Base exception for all PyMongoMulti errors (always redacts URI credentials)."""

    def __init__(self, message: str = "") -> None:
        super().__init__(_redact(message))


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
    """Raised when read or write routing cannot select a valid destination."""


class PartialReadError(MultiMongoError):
    """Raised in ``strict`` mode (or when all clusters fail) during a read."""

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

    Preserves per-cluster ``outcomes`` (``SUCCEEDED``, ``FAILED``, ``UNATTEMPTED``,
    ``UNKNOWN``) and any ``partial_result`` without implying rollback.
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
                cid: ClusterFailure(
                    cluster_id=cid,
                    error=err,
                    outcome=self.outcomes.get(cid, WriteOutcome.FAILED),
                )
                for cid, err in self.errors.items()
            }
        )


class AmbiguousWriteError(MultiMongoError):
    """Raised when a write may or may not have been applied (e.g. network timeout).

    Callers must never assume the write failed and must not retry blindly on
    another cluster.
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
        self.outcomes: dict[str, WriteOutcome] = (
            dict(outcomes) if outcomes else {cluster_id: WriteOutcome.UNKNOWN}
        )


class UnsupportedOperationError(MultiMongoError):
    """Raised when an operation or option has no safe distributed semantics."""


class AggregationMemoryLimitError(MultiMongoError):
    """Raised when distributed aggregation exceeds ``memory_limit_mb`` with ``allowDiskUse=False``."""


class ChangeStreamRecoveryError(MultiMongoError):
    """Raised when a change stream encounters an unrecoverable error (e.g. expired resume token)."""

    def __init__(self, message: str, *, cluster_id: str | None = None, cause: Exception | None = None) -> None:
        super().__init__(message)
        self.cluster_id = cluster_id
        self.cause = cause


class CoordinatorUnavailableError(MultiMongoError):
    """Raised when a coordinator-dependent operation cannot reach the metadata store."""


class GlobalDuplicateKeyError(DuplicateKeyError, MultiMongoError):
    """Raised when a write violates a global unique index across clusters."""


class PartitionOwnershipError(MultiMongoError):
    """Raised when partition ownership or write-fencing epoch validation fails."""


class MigrationError(MultiMongoError):
    """Raised when a partition migration or cluster rebalance fails."""


class ReplicationError(MultiMongoError):
    """Raised when application-level replication fails or detects a conflict."""


class DistributedTransactionError(MultiMongoError):
    """Raised when a distributed saga or multi-session transaction fails."""


class CompensationError(DistributedTransactionError):
    """Raised when one or more saga compensation callbacks fail."""


class ConsistencyError(MultiMongoError):
    """Raised when optimistic concurrency or consistency checks fail after retries."""


def is_ambiguous_error(exc: Exception) -> bool:
    """Return ``True`` if ``exc`` leaves write application on the server uncertain."""
    return isinstance(exc, _AMBIGUOUS_ERRORS)


def classify_write_error(exc: Exception) -> WriteOutcome:
    """Classify a write exception as ``UNKNOWN`` (ambiguous) or ``FAILED``."""
    return WriteOutcome.UNKNOWN if is_ambiguous_error(exc) else WriteOutcome.FAILED


def is_quota_exceeded_error(exc: Exception) -> bool:
    """Return ``True`` if ``exc`` is a definite storage-quota / disk-full rejection."""
    if isinstance(exc, BulkWriteError):
        details = exc.details if isinstance(exc.details, dict) else {}
        if details.get("nInserted", 0) > 0:
            return False
    if not isinstance(exc, OperationFailure):
        return False
    if exc.code in (14031, 12501, 16807):
        return True
    msg = str(exc).lower()
    return any(phrase in msg for phrase in _QUOTA_PHRASES)


def raise_sequential_write_error(
    operation: str,
    cluster_id: str,
    exc: Exception,
    outcomes: dict[str, WriteOutcome],
    partial_result: Any = None,
) -> None:
    """Raise ``AmbiguousWriteError`` or ``PartialWriteError`` with consistent context."""
    outcome = classify_write_error(exc)
    outcomes[cluster_id] = outcome
    if outcome == WriteOutcome.UNKNOWN:
        raise AmbiguousWriteError(
            f"{operation} on cluster {cluster_id!r} had an ambiguous outcome: {exc}",
            cluster_id=cluster_id,
            cause=exc,
            operation=operation,
            outcomes=outcomes,
        ) from exc
    raise PartialWriteError(
        f"{operation} failed on cluster {cluster_id!r}: {exc}",
        errors={cluster_id: exc},
        outcomes=outcomes,
        partial_result=partial_result,
    ) from exc
