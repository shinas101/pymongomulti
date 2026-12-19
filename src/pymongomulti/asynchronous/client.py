"""AsyncMultiMongoClient: native asynchronous multi-cluster MongoDB client."""

from __future__ import annotations

import asyncio
import contextlib
from typing import TYPE_CHECKING, Any, TypeVar

from pymongo import AsyncMongoClient

from pymongomulti.asynchronous.database import AsyncMultiDatabase
from pymongomulti.config import (
    WRAPPER_OPTION_KEYS,
    ClusterConfig,
    ClusterInput,
    MultiClientOptions,
    parse_clusters,
    redact_text,
)
from pymongomulti.errors import (
    ClusterConnectionError,
    MultiMongoError,
    PartialReadError,
)
from pymongomulti.router import ClusterRouter

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence

R = TypeVar("R")


class AsyncMultiMongoClient:
    """Native asynchronous multi-cluster client backed by ``pymongo.AsyncMongoClient``."""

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
        )
        self._pymongo_kwargs: dict[str, Any] = dict(pymongo_kwargs)

        self._router = ClusterRouter(
            [cfg.name for cfg in self._configs],
            read_strategy=self._options.read_strategy,
            write_strategy=self._options.write_strategy,
            primary_cluster=self._options.primary_cluster,
            hash_key=self._options.hash_key,
        )

        concurrency = (
            self._options.max_workers
            if self._options.max_workers is not None
            else min(32, max(4, len(self._configs) * 2))
        )
        self._concurrency_limit = concurrency
        self._clients: dict[str, AsyncMongoClient[dict[str, Any]]] = {}
        self._closed = False

        try:
            for cfg in self._configs:
                merged_opts = dict(self._pymongo_kwargs)
                merged_opts.update(cfg.options)
                for key in WRAPPER_OPTION_KEYS:
                    merged_opts.pop(key, None)
                self._clients[cfg.name] = AsyncMongoClient(cfg.uri, **merged_opts)
        except Exception as exc:
            self._clients.clear()
            raise ClusterConnectionError(
                f"Failed to initialize AsyncMongoClient: {redact_text(str(exc))}"
            ) from exc

    def _ensure_open(self) -> None:
        if self._closed:
            raise MultiMongoError("Cannot perform operation on a closed AsyncMultiMongoClient.")

    @property
    def cluster_ids(self) -> tuple[str, ...]:
        return self._router.cluster_ids

    @property
    def cluster_configs(self) -> tuple[ClusterConfig, ...]:
        return self._configs

    @property
    def options(self) -> MultiClientOptions:
        return self._options

    @property
    def router(self) -> ClusterRouter:
        return self._router

    @property
    def closed(self) -> bool:
        return self._closed

    def on(self, cluster_id: str) -> AsyncMongoClient[dict[str, Any]]:
        """Return the native ``pymongo.AsyncMongoClient`` for ``cluster_id``."""
        self._ensure_open()
        self._router.validate_cluster_id(cluster_id)
        return self._clients[cluster_id]

    async def _map_clusters(
        self,
        cluster_ids: Sequence[str],
        coro_fn: Callable[[str], Awaitable[R]],
    ) -> dict[str, tuple[R | None, Exception | None]]:
        ids = list(cluster_ids)
        if not ids:
            return {}
        sem = asyncio.Semaphore(self._concurrency_limit)

        async def _run_one(cid: str) -> tuple[str, R | None, Exception | None]:
            async with sem:
                try:
                    coro = coro_fn(cid)
                    if self._options.operation_timeout is not None:
                        res = await asyncio.wait_for(
                            coro, timeout=self._options.operation_timeout
                        )
                    else:
                        res = await coro
                    return cid, res, None
                except Exception as exc:
                    return cid, None, exc

        results = await asyncio.gather(*(_run_one(cid) for cid in ids))
        return {cid: (res, err) for cid, res, err in results}

    async def ping(self, cluster_id: str | None = None) -> dict[str, bool]:
        """Explicitly health-check one or all clusters using MongoDB's ``ping`` command."""
        self._ensure_open()
        targets = (self._router.validate_cluster_id(cluster_id),) if cluster_id else self.cluster_ids

        async def _ping_one(cid: str) -> bool:
            await self._clients[cid].admin.command("ping")
            return True

        outcomes = await self._map_clusters(targets, _ping_one)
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
            raise ClusterConnectionError(
                f"Ping failed for cluster(s): {', '.join(sorted(errors))}",
                cluster_id=next(iter(errors)) if len(errors) == 1 else None,
                errors=errors,
            )
        return results

    async def list_database_names(self) -> list[str]:
        self._ensure_open()
        targets = self._router.select_read_clusters(
            operation="list_database_names",
            database="admin",
            collection="$cmd",
        )

        async def _list_one(cid: str) -> list[str]:
            return await self._clients[cid].list_database_names()

        if self._router.read_strategy.is_parallel and len(targets) > 1:
            outcomes = await self._map_clusters(targets, _list_one)
        else:
            outcomes = {}
            for cid in targets:
                try:
                    outcomes[cid] = (await _list_one(cid), None)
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

    def get_database(self, name: str) -> AsyncMultiDatabase:
        self._ensure_open()
        if not name or not isinstance(name, str):
            raise ValueError("Database name must be a non-empty string.")
        return AsyncMultiDatabase(self, name)

    def __getitem__(self, name: str) -> AsyncMultiDatabase:
        return self.get_database(name)

    def __getattr__(self, name: str) -> AsyncMultiDatabase:
        if name.startswith("_"):
            raise AttributeError(name)
        return self.get_database(name)

    async def close(self) -> None:
        """Idempotently close all underlying ``AsyncMongoClient`` instances."""
        if self._closed:
            return
        self._closed = True
        clients = list(self._clients.values())
        self._clients.clear()
        for client in clients:
            with contextlib.suppress(Exception):
                await client.close()

    async def __aenter__(self) -> AsyncMultiMongoClient:
        self._ensure_open()
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        await self.close()

    def __repr__(self) -> str:
        clusters_repr = ", ".join(f"{c.name}={c.redacted_uri!r}" for c in self._configs)
        return (
            f"AsyncMultiMongoClient(clusters=[{clusters_repr}], "
            f"read_strategy={self._router.read_strategy.name!r}, "
            f"write_strategy={self._router.write_strategy.name!r}, "
            f"failure_policy={self._options.failure_policy!r}, "
            f"closed={self._closed})"
        )
