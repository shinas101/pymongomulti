"""Query and write routing coordinator."""

from __future__ import annotations

import threading
import time
from typing import TYPE_CHECKING, Any

from pymongomulti.errors import ConfigurationError, RoutingError
from pymongomulti.strategies import (
    CustomWriteStrategy,
    FirstMatchReadStrategy,
    HashWriteStrategy,
    LeastUsedWriteStrategy,
    ParallelReadStrategy,
    PrimaryReadStrategy,
    PrimaryWriteStrategy,
    RandomWriteStrategy,
    ReadContext,
    ReadStrategy,
    RoundRobinWriteStrategy,
    SequentialReadStrategy,
    WriteContext,
    WriteStrategy,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence


def resolve_read_strategy(strategy: Any) -> ReadStrategy:
    """Resolve a read strategy name or instance into a ``ReadStrategy``."""
    if isinstance(strategy, str):
        mapping: dict[str, Callable[[], ReadStrategy]] = {
            "parallel": ParallelReadStrategy,
            "sequential": SequentialReadStrategy,
            "primary": PrimaryReadStrategy,
            "first_match": FirstMatchReadStrategy,
        }
        factory = mapping.get(strategy)
        if factory is None:
            raise ConfigurationError(
                f"Unknown read_strategy {strategy!r}; "
                f"expected one of {sorted(mapping)} or a ReadStrategy instance."
            )
        return factory()
    if isinstance(strategy, ReadStrategy):
        return strategy
    raise ConfigurationError(
        f"Invalid read_strategy {strategy!r}; expected a strategy name or ReadStrategy instance."
    )


def resolve_write_strategy(
    strategy: Any,
    *,
    cluster_ids: Sequence[str],
    hash_key: str | Sequence[str] | Callable[[Mapping[str, Any]], Any] | None = "_id",
) -> WriteStrategy:
    """Resolve a write strategy name, callable, or instance into a ``WriteStrategy``."""
    if isinstance(strategy, str):
        if strategy == "round_robin":
            return RoundRobinWriteStrategy()
        if strategy == "random":
            return RandomWriteStrategy()
        if strategy == "primary":
            return PrimaryWriteStrategy()
        if strategy == "hash":
            effective_key = "_id" if hash_key is None else hash_key
            return HashWriteStrategy(hash_key=effective_key)
        if strategy == "least_used":
            return LeastUsedWriteStrategy(cluster_ids=cluster_ids)
        raise ConfigurationError(
            f"Unknown write_strategy {strategy!r}; expected one of "
            "['hash', 'least_used', 'primary', 'random', 'round_robin'], "
            "a callable, or a WriteStrategy instance."
        )
    if isinstance(strategy, WriteStrategy):
        return strategy
    if callable(strategy):
        return CustomWriteStrategy(strategy)
    raise ConfigurationError(
        f"Invalid write_strategy {strategy!r}; expected a strategy name, callable, or WriteStrategy."
    )


class ClusterRouter:
    """Coordinates read and insert routing across configured clusters."""

    def __init__(
        self,
        cluster_ids: Sequence[str],
        *,
        read_strategy: Any = "parallel",
        write_strategy: Any = "round_robin",
        primary_cluster: str | None = None,
        hash_key: str | Sequence[str] | Callable[[Mapping[str, Any]], Any] | None = "_id",
    ) -> None:
        if not cluster_ids:
            raise ConfigurationError("ClusterRouter requires at least one cluster.")
        self._cluster_ids = tuple(cluster_ids)
        self._cluster_set = frozenset(self._cluster_ids)

        if primary_cluster is None:
            self._primary_cluster = self._cluster_ids[0]
        elif primary_cluster in self._cluster_set:
            self._primary_cluster = primary_cluster
        else:
            raise ConfigurationError(
                f"primary_cluster {primary_cluster!r} is not in configured clusters "
                f"{self._cluster_ids!r}."
            )

        self._read_strategy = resolve_read_strategy(read_strategy)
        self._write_strategy = resolve_write_strategy(
            write_strategy,
            cluster_ids=self._cluster_ids,
            hash_key=hash_key,
        )
        self._full_lock = threading.Lock()
        self._full_clusters: dict[str, float] = {}

    @property
    def cluster_ids(self) -> tuple[str, ...]:
        return self._cluster_ids

    @property
    def primary_cluster(self) -> str:
        return self._primary_cluster

    @property
    def read_strategy(self) -> ReadStrategy:
        return self._read_strategy

    @property
    def write_strategy(self) -> WriteStrategy:
        return self._write_strategy

    def validate_cluster_id(self, cluster_id: str) -> str:
        """Verify that ``cluster_id`` refers to a configured cluster."""
        if cluster_id not in self._cluster_set:
            raise RoutingError(
                f"Unknown cluster {cluster_id!r}; configured clusters are {self._cluster_ids!r}."
            )
        return cluster_id

    def add_cluster(self, cluster_id: str) -> None:
        """Dynamically register an additional cluster ID for routing."""
        if cluster_id in self._cluster_set:
            raise ConfigurationError(f"Cluster {cluster_id!r} is already registered.")
        self._cluster_ids = (*self._cluster_ids, cluster_id)
        self._cluster_set = frozenset(self._cluster_ids)

    def select_read_clusters(
        self,
        *,
        operation: str,
        database: str,
        collection: str,
        filter: Mapping[str, Any] | None = None,
    ) -> tuple[str, ...]:
        """Return validated, ordered cluster IDs to query for a read operation."""
        ctx = ReadContext(
            cluster_ids=self._cluster_ids,
            primary_cluster=self._primary_cluster,
            operation=operation,
            database=database,
            collection=collection,
            filter=filter,
        )
        selected = tuple(self._read_strategy.select_clusters(ctx))
        if not selected:
            raise RoutingError(
                f"Read strategy {self._read_strategy.name!r} selected no clusters for {operation}."
            )
        for cid in selected:
            self.validate_cluster_id(cid)
        return selected

    def mark_cluster_full(self, cluster_id: str, cooldown: float = 60.0) -> None:
        """Temporarily mark ``cluster_id`` as full so inserts route to other clusters."""
        if cooldown <= 0:
            return
        with self._full_lock:
            self._full_clusters[cluster_id] = time.monotonic() + cooldown

    def clear_cluster_full(self, cluster_id: str) -> None:
        """Clear full-cluster status (e.g. after deletions free space)."""
        with self._full_lock:
            self._full_clusters.pop(cluster_id, None)

    def available_insert_clusters(self, exclude: frozenset[str] = frozenset()) -> tuple[str, ...]:
        """Return candidate clusters not currently excluded or in full-quota cooldown."""
        now = time.monotonic()
        with self._full_lock:
            expired = [cid for cid, exp in self._full_clusters.items() if exp <= now]
            for cid in expired:
                del self._full_clusters[cid]
            full_set = frozenset(self._full_clusters.keys())

        candidates = tuple(
            cid for cid in self._cluster_ids if cid not in full_set and cid not in exclude
        )
        if not candidates:
            # If all non-excluded clusters are marked full, re-probe them rather than failing blindly.
            candidates = tuple(cid for cid in self._cluster_ids if cid not in exclude)
        return candidates

    def select_insert_cluster(
        self,
        *,
        operation: str,
        database: str,
        collection: str,
        document: Mapping[str, Any] | None = None,
        exclude: frozenset[str] = frozenset(),
    ) -> str:
        """Return a validated single cluster ID for an insert operation."""
        candidates = self.available_insert_clusters(exclude=exclude)
        if not candidates:
            raise RoutingError(f"No clusters available for {operation}.")
        ctx = WriteContext(
            cluster_ids=candidates,
            primary_cluster=(
                self._primary_cluster if self._primary_cluster in candidates else candidates[0]
            ),
            operation=operation,
            database=database,
            collection=collection,
            document=document,
        )
        chosen = self._write_strategy.select_cluster(ctx)
        return self.validate_cluster_id(chosen)
