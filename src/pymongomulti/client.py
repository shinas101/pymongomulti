"""MultiMongoClient: unified synchronous client across independent MongoDB clusters."""

from __future__ import annotations

import contextlib
import threading
import time
from typing import Any

from pymongo import MongoClient

from pymongomulti.changestream import MultiChangeStream
from pymongomulti.config import (
    WRAPPER_OPTION_KEYS,
    ClusterConfig,
    ClusterInput,
    MultiClientOptions,
    parse_clusters,
    redact_text,
)
from pymongomulti.coordinator import DistributedCoordinator
from pymongomulti.database import MultiDatabase
from pymongomulti.errors import (
    ClusterConnectionError,
    MultiMongoError,
    PartialReadError,
)
from pymongomulti.executor import BoundedExecutor
from pymongomulti.metrics import MetricsRecorder
from pymongomulti.partitions import PartitionManager
from pymongomulti.rebalance import RebalanceManager, RebalanceStrategy
from pymongomulti.replication import ReplicationManager
from pymongomulti.router import ClusterRouter
from pymongomulti.transactions import MultiSession, SagaTransaction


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
        deduplicate: bool = False,
        coordinator_uri: str | None = None,
        coordinator_database: str = "_pymongomulti",
        global_unique: bool = False,
        auto_rebalance: bool = False,
        replication_factor: int = 1,
        num_partitions: int = 4096,
        allow_unacknowledged: bool = False,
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
            deduplicate=deduplicate,
            coordinator_uri=coordinator_uri,
            coordinator_database=coordinator_database,
            global_unique=global_unique,
            auto_rebalance=auto_rebalance,
            replication_factor=replication_factor,
            num_partitions=num_partitions,
            allow_unacknowledged=allow_unacknowledged,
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
        self._metrics = MetricsRecorder(self._router.cluster_ids)
        self._coordinator: DistributedCoordinator | None = (
            DistributedCoordinator(
                self._options.coordinator_uri,
                database=self._options.coordinator_database,
                **{
                    k: v
                    for k, v in self._pymongo_kwargs.items()
                    if k in ("serverSelectionTimeoutMS", "connectTimeoutMS", "tls", "tlsCAFile")
                },
            )
            if self._options.coordinator_uri
            else None
        )
        self._partitions: PartitionManager | None = (
            PartitionManager(
                self._coordinator, num_partitions=self._options.num_partitions
            )
            if self._coordinator is not None
            else None
        )
        self._rebalancer: RebalanceManager | None = (
            RebalanceManager(self, self._partitions)
            if self._partitions is not None
            else None
        )
        self._replicator: ReplicationManager | None = (
            ReplicationManager(self, self._options.replication_factor)
            if self._options.replication_factor > 1
            else None
        )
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
    def coordinator(self) -> DistributedCoordinator | None:
        """Optional MongoDB-backed distributed coordinator."""
        return self._coordinator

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

    def watch(
        self,
        pipeline: Any = None,
        full_document: str | None = None,
        resume_after: Any = None,
        max_await_time_ms: int | None = None,
        batch_size: int | None = None,
        **kwargs: Any,
    ) -> MultiChangeStream:
        """Open a multiplexed change stream across all configured clusters."""
        self._ensure_open()
        return MultiChangeStream(
            {cid: self._clients[cid].watch for cid in self.cluster_ids},
            pipeline=pipeline,
            full_document=full_document,
            resume_after=resume_after,
            max_await_time_ms=max_await_time_ms,
            batch_size=batch_size,
            failure_policy=self._options.failure_policy,
            track_source=self._options.track_source,
            **kwargs,
        )

    def health(self) -> dict[str, Any]:
        """Check availability and ping latency of all clusters (and coordinator if configured)."""
        self._ensure_open()

        def _check(cid: str) -> dict[str, Any]:
            t0 = time.perf_counter()
            self._clients[cid].admin.command("ping")
            return {"available": True, "latency_ms": round((time.perf_counter() - t0) * 1000, 2)}

        outcomes = self._executor.map_clusters(
            self.cluster_ids, _check, timeout=self._options.operation_timeout
        )
        clusters_health: dict[str, dict[str, Any]] = {}
        healthy_count = 0
        for cid in self.cluster_ids:
            res, err = outcomes[cid]
            if err is not None:
                clusters_health[cid] = {"available": False, "error": redact_text(str(err))}
            else:
                healthy_count += 1
                clusters_health[cid] = dict(res or {"available": True})

        status = (
            "healthy"
            if healthy_count == len(self.cluster_ids)
            else ("degraded" if healthy_count > 0 else "unavailable")
        )
        return {
            "status": status,
            "mode": "lightweight",
            "clusters": clusters_health,
            "coordinator": None,
        }

    def stats(self) -> dict[str, Any]:
        """Return in-process operation, latency, and failover metrics."""
        self._ensure_open()
        return self._metrics.snapshot()

    def cluster_stats(self, database: str = "admin") -> dict[str, Any]:
        """Return per-cluster storage/document stats where server permissions allow."""
        self._ensure_open()

        def _stat_one(cid: str) -> dict[str, Any]:
            raw = self._clients[cid][database].command("dbStats")
            return {
                "collections": raw.get("collections"),
                "objects": raw.get("objects"),
                "dataSize": raw.get("dataSize"),
                "storageSize": raw.get("storageSize"),
                "indexSize": raw.get("indexSize"),
            }

        outcomes = self._executor.map_clusters(
            self.cluster_ids, _stat_one, timeout=self._options.operation_timeout
        )
        out: dict[str, Any] = {}
        for cid in self.cluster_ids:
            res, err = outcomes[cid]
            out[cid] = res if err is None else {"error": redact_text(str(err))}
        return out

    def partition_stats(self, namespace: str | None = None) -> dict[str, Any]:
        """Return virtual partition ownership summary (requires coordinated mode)."""
        self._ensure_open()
        if self._partitions is None:
            return {"enabled": False, "mode": "lightweight", "partitions": 0}
        return self._partitions.stats(namespace)

    def replication_status(self) -> dict[str, Any]:
        """Return replication lag and checkpoint summary (requires coordinated mode)."""
        self._ensure_open()
        if self._replicator is None:
            return {"enabled": False, "replication_factor": self._options.replication_factor, "clusters": {}}
        return self._replicator.status()

    def start_session(self, **kwargs: Any) -> MultiSession:
        """Start a ``MultiSession`` managing independent native sessions per cluster."""
        self._ensure_open()
        return MultiSession(self, **kwargs)

    def saga(self, *, timeout: float | None = None) -> SagaTransaction:
        """Start a coordinated ``SagaTransaction`` with reverse compensation."""
        self._ensure_open()
        return SagaTransaction(self, timeout=timeout)

    def migration_status(self) -> dict[str, Any]:
        """Return active and recent rebalance/migration status (requires coordinated mode)."""
        self._ensure_open()
        if self._coordinator is None:
            return {"enabled": False, "active_migrations": []}
        rows = list(self._coordinator.migrations.find({}).sort("updated_at", -1).limit(20))
        active = [dict(r) for r in rows if r.get("state") in ("STARTED", "COPYING", "VERIFIED")]
        return {"enabled": True, "active_migrations": active, "recent": [dict(r) for r in rows]}

    def add_cluster(
        self,
        cluster_id: str,
        uri: str,
        *,
        weight: float = 1.0,
        **options: Any,
    ) -> None:
        """Dynamically add a new cluster to this client (and coordinator if configured)."""
        self._ensure_open()
        cfg = ClusterConfig(name=cluster_id, uri=uri, options=options)
        with self._lock:
            self._router.add_cluster(cfg.name)
            merged_opts = dict(self._pymongo_kwargs)
            merged_opts.update(cfg.options)
            for key in WRAPPER_OPTION_KEYS:
                merged_opts.pop(key, None)
            self._clients[cfg.name] = MongoClient(cfg.uri, **merged_opts)
            self._configs = (*self._configs, cfg)
            self._metrics.add_cluster(cfg.name)
        if self._coordinator is not None:
            self._coordinator.register_clusters([cfg.name], weights={cfg.name: weight})

    def rebalance(
        self,
        *,
        namespace: str | None = None,
        strategy: RebalanceStrategy = "storage",
        max_workers: int = 4,
        dry_run: bool = True,
        capacity_limits: dict[str, int] | None = None,
        utilization_threshold: float = 0.85,
        offline: bool = False,
    ) -> dict[str, Any]:
        """Plan or execute partition rebalancing across clusters (requires coordinator_uri)."""
        self._ensure_open()
        if self._rebalancer is None or self._partitions is None:
            raise MultiMongoError("rebalance() requires coordinator_uri to be configured.")
        ns = namespace or "default.default"
        self._partitions.initialize_namespace(ns, self.cluster_ids)
        moves = self._rebalancer.plan_rebalance(
            namespace=ns,
            strategy=strategy,
            capacity_limits=capacity_limits,
            utilization_threshold=utilization_threshold,
        )
        if dry_run or not moves:
            return {"dry_run": dry_run, "planned_moves": len(moves), "moves": moves, "completed": []}

        completed: list[dict[str, Any]] = []
        for mv in moves:
            completed.append(
                self._rebalancer.migrate_partition(
                    namespace=mv["namespace"],
                    partition_id=mv["partition_id"],
                    source=mv["source"],
                    target=mv["target"],
                    offline=offline,
                )
            )
        return {
            "dry_run": False,
            "planned_moves": len(moves),
            "moves": moves,
            "completed": completed,
        }

    def drain_cluster(
        self,
        cluster_id: str,
        *,
        namespace: str,
        dry_run: bool = False,
        offline: bool = False,
    ) -> dict[str, Any]:
        """Safely migrate all partitions off ``cluster_id`` onto remaining clusters."""
        self._ensure_open()
        self._router.validate_cluster_id(cluster_id)
        if self._rebalancer is None or self._partitions is None:
            raise MultiMongoError("drain_cluster() requires coordinator_uri to be configured.")
        moves = self._rebalancer.plan_rebalance(namespace=namespace, drain_cluster=cluster_id)
        if dry_run or not moves:
            return {"dry_run": dry_run, "planned_moves": len(moves), "moves": moves, "completed": []}
        completed = [
            self._rebalancer.migrate_partition(
                namespace=mv["namespace"],
                partition_id=mv["partition_id"],
                source=mv["source"],
                target=mv["target"],
                offline=offline,
            )
            for mv in moves
        ]
        return {
            "dry_run": False,
            "planned_moves": len(moves),
            "moves": moves,
            "completed": completed,
        }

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
            if self._replicator is not None:
                self._replicator.stop()
            self._cleanup_clients()
            if self._coordinator is not None:
                self._coordinator.close()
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
