"""Base protocols and context objects for read and write routing strategies."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence


@dataclass(frozen=True, slots=True)
class ReadContext:
    """Context passed to a ``ReadStrategy`` when selecting clusters to query."""

    cluster_ids: tuple[str, ...]
    primary_cluster: str
    operation: str
    database: str
    collection: str
    filter: Mapping[str, Any] | None = None


@dataclass(frozen=True, slots=True)
class WriteContext:
    """Context passed to a ``WriteStrategy`` when selecting a target cluster for an insert."""

    cluster_ids: tuple[str, ...]
    primary_cluster: str
    operation: str
    database: str
    collection: str
    document: Mapping[str, Any] | None = None


@runtime_checkable
class ReadStrategy(Protocol):
    """Protocol for read routing strategies."""

    @property
    def name(self) -> str:
        """Human-readable strategy name."""
        ...

    @property
    def is_parallel(self) -> bool:
        """Whether clusters should be queried concurrently."""
        ...

    def select_clusters(self, context: ReadContext) -> Sequence[str]:
        """Return ordered cluster IDs to query for the given read operation."""
        ...


@runtime_checkable
class WriteStrategy(Protocol):
    """Protocol for insert routing strategies."""

    @property
    def name(self) -> str:
        """Human-readable strategy name."""
        ...

    def select_cluster(self, context: WriteContext) -> str:
        """Return the single target cluster ID for the given insert operation."""
        ...

    def record_write(self, cluster_id: str, count: int = 1) -> None:
        """Optional hook called after a write is routed/completed."""
        ...
