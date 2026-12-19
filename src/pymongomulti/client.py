"""MultiMongoClient: unified synchronous client across independent MongoDB clusters."""

from __future__ import annotations

import contextlib
import threading
from typing import Any

from pymongo import MongoClient

from pymongomulti.config import (
    WRAPPER_OPTION_KEYS,
    ClusterConfig,
    ClusterInput,
    MultiClientOptions,
    parse_clusters,
    redact_text,
)
from pymongomulti.database import MultiDatabase
from pymongomulti.errors import (
    ClusterConnectionError,
    MultiMongoError,
    PartialReadError,
)
from pymongomulti.executor import BoundedExecutor
from pymongomulti.router import ClusterRouter


class MultiMongoClient:
    """Unified, PyMongo-compatible client managing multiple independent MongoDB clusters.

    Each configured cluster is backed by one persistent ``pymongo.MongoClient``
    with lazy connection semantics, credential redaction, and a shared bounded
    thread pool.
    """

    def __init__(
        self,
        clusters: ClusterInput,
        *,
        read_strategy: Any = "parallel",
        write_strategy: Any = "round_robin",
        failure_policy: str = "strict",
        max_workers: int | None = None,
        track_source: bool = True,
        primary_cluster: str | None = None,
        hash_key: Any = "_id",
        operation_timeout: float | None = None,
        failover_on_full: bool = True,
        full_cluster_cooldown: float = 60.0,
        **pymongo_kwargs: Any,
    ) -> None:
        self._configs: tuple[ClusterConfig, ...] = parse_clusters(clusters)
        self._options = MultiClientOptions(
            read_strategy=read_strategy,
            write_strategy=write_strategy,
            failure_policy=failure_policy,  # type: ignore[arg-type]
            max_workers=max_workers,
            track_source=track_source,
            primary_cluster=primary_cluster,
            hash_key=hash_key,
            operation_timeout=operation_timeout,
            failover_on_full=failover_on_full,
            full_cluster_cooldown=full_cluster_cooldown,
        )
        self._pymongo_kwargs: dict[str, Any] = dict(pymongo_kwargs)

        self._router = ClusterRouter(
            [cfg.name for cfg in self._configs],
            read_strategy=self._options.read_strategy,
            write_strategy=self._options.write_strategy,
            primary_cluster=self._options.primary_cluster,
            hash_key=self._options.hash_key,
        )

        worker_count = (
            self._options.max_workers
            if self._options.max_workers is not None
            else min(32, max(4, len(self._configs) * 2))
        )
        self._executor = BoundedExecutor(max_workers=worker_count)
        self._clients: dict[str, MongoClient[dict[str, Any]]] = {}
        self._lock = threading.RLock()
        self._closed = False

        try:
            for cfg in self._configs:
                merged_opts = dict(self._pymongo_kwargs)
                merged_opts.update(cfg.options)
                for key in WRAPPER_OPTION_KEYS:
                    merged_opts.pop(key, None)
                self._clients[cfg.name] = MongoClient(cfg.uri, **merged_opts)
        except Exception as exc:
            self._cleanup_clients()
            self._executor.shutdown(wait=False)
            raise ClusterConnectionError(
                f"Failed to initialize MongoClient: {redact_text(str(exc))}"
            ) from exc

    def _cleanup_clients(self) -> None:
        for client in self._clients.values():
            with contextlib.suppress(Exception):
                client.close()
        self._clients.clear()

    def _ensure_open(self) -> None:
        if self._closed:
            raise MultiMongoError("Cannot perform operation on a closed MultiMongoClient.")

    @property
    def cluster_ids(self) -> tuple[str, ...]:
        """Ordered tuple of configured cluster identifiers."""
        return self._router.cluster_ids

    @property
    def cluster_configs(self) -> tuple[ClusterConfig, ...]:
        """Validated cluster configurations (with redacted URIs)."""
        return self._configs

    @property
    def options(self) -> MultiClientOptions:
        """Wrapper options configured on this client."""
        return self._options

    @property
    def router(self) -> ClusterRouter:
        """The routing coordinator for this client."""
        return self._router

    @property
    def executor(self) -> BoundedExecutor:
        """The shared bounded executor for this client."""
        return self._executor

    @property
    def closed(self) -> bool:
        """Whether ``close()`` has been called on this client."""
        return self._closed

    def on(self, cluster_id: str) -> MongoClient[dict[str, Any]]:
        """Return the native ``pymongo.MongoClient`` for ``cluster_id``."""
        self._ensure_open()
        self._router.validate_cluster_id(cluster_id)
        return self._clients[cluster_id]

    def ping(self, cluster_id: str | None = None) -> dict[str, bool]:
        """Explicitly health-check one or all clusters using MongoDB's ``ping`` command.

        In ``strict`` mode, raises ``ClusterConnectionError`` if any checked cluster fails.
        In ``partial`` mode, returns ``{cluster_id: True/False}`` for each checked cluster.
        """
        self._ensure_open()
        targets = (self._router.validate_cluster_id(cluster_id),) if cluster_id else self.cluster_ids

        def _ping_one(cid: str) -> bool:
            self._clients[cid].admin.command("ping")
            return True

        outcomes = self._executor.map_clusters(
            targets,
            _ping_one,
            timeout=self._options.operation_timeout,
        )
        results: dict[str, bool] = {}
        errors: dict[str, Exception] = {}
        for cid in targets:
            res, err = outcomes[cid]
            if err is not None:
                results[cid] = False
                errors[cid] = err
            else:
                results[cid] = bool(res)

        if errors and self._options.failure_policy == "strict":
            failed_list = ", ".join(sorted(errors))
            raise ClusterConnectionError(
                f"Ping failed for cluster(s): {failed_list}",
                cluster_id=next(iter(errors)) if len(errors) == 1 else None,
                errors=errors,
            )
        return results

    def list_database_names(self) -> list[str]:
        """Return sorted unique database names across all queried clusters."""
        self._ensure_open()
        targets = self._router.select_read_clusters(
            operation="list_database_names",
            database="admin",
            collection="$cmd",
        )

        def _list_one(cid: str) -> list[str]:
            return self._clients[cid].list_database_names()

        if self._router.read_strategy.is_parallel and len(targets) > 1:
            outcomes = self._executor.map_clusters(
                targets,
                _list_one,
                timeout=self._options.operation_timeout,
            )
        else:
            outcomes = {}
            for cid in targets:
                try:
                    outcomes[cid] = (_list_one(cid), None)
                except Exception as exc:
                    outcomes[cid] = (None, exc)

        names: set[str] = set()
        errors: dict[str, Exception] = {}
        succeeded: list[str] = []
        for cid in targets:
            res, err = outcomes[cid]
            if err is not None:
                errors[cid] = err
            elif res is not None:
                names.update(res)
                succeeded.append(cid)

        sorted_names = sorted(names)
        if errors and self._options.failure_policy == "strict":
            raise PartialReadError(
                f"list_database_names failed on cluster(s): {', '.join(sorted(errors))}",
                errors=errors,
                partial_results=sorted_names,
                succeeded_clusters=tuple(succeeded),
            )
        return sorted_names

    def get_database(self, name: str) -> MultiDatabase:
        """Return a ``MultiDatabase`` handle for ``name``."""
        self._ensure_open()
        if not name or not isinstance(name, str):
            raise ValueError("Database name must be a non-empty string.")
        return MultiDatabase(self, name)

    def __getitem__(self, name: str) -> MultiDatabase:
        return self.get_database(name)

    def __getattr__(self, name: str) -> MultiDatabase:
        if name.startswith("_"):
            raise AttributeError(name)
        return self.get_database(name)

    def close(self) -> None:
        """Idempotently close all underlying ``MongoClient`` instances and the executor."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._cleanup_clients()
        self._executor.shutdown(wait=True)

    def __enter__(self) -> MultiMongoClient:
        self._ensure_open()
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    def __repr__(self) -> str:
        clusters_repr = ", ".join(f"{c.name}={c.redacted_uri!r}" for c in self._configs)
        return (
            f"MultiMongoClient(clusters=[{clusters_repr}], "
            f"read_strategy={self._router.read_strategy.name!r}, "
            f"write_strategy={self._router.write_strategy.name!r}, "
            f"failure_policy={self._options.failure_policy!r}, "
            f"closed={self._closed})"
        )

    def __eq__(self, other: object) -> bool:
        return self is other

    def __hash__(self) -> int:
        return id(self)
