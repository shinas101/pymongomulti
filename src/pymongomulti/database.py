"""MultiDatabase: unified database proxy across independent MongoDB clusters."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from pymongomulti.collection import MultiCollection
from pymongomulti.errors import PartialReadError

if TYPE_CHECKING:
    from pymongo.database import Database

    from pymongomulti.client import MultiMongoClient


class MultiDatabase:
    """Proxy representing a logical database across all clusters in a ``MultiMongoClient``."""

    def __init__(self, client: MultiMongoClient, name: str) -> None:
        self._client = client
        self._name = name

    @property
    def client(self) -> MultiMongoClient:
        """Parent ``MultiMongoClient``."""
        return self._client

    @property
    def name(self) -> str:
        """Database name."""
        return self._name

    def on(self, cluster_id: str) -> Database[dict[str, Any]]:
        """Return the native ``pymongo.database.Database`` for ``cluster_id``."""
        return self._client.on(cluster_id)[self._name]

    def list_collection_names(self, filter: dict[str, Any] | None = None) -> list[str]:
        """Return sorted unique collection names across all queried clusters."""
        self._client._ensure_open()
        targets = self._client.router.select_read_clusters(
            operation="list_collection_names",
            database=self._name,
            collection="$cmd",
            filter=filter,
        )

        def _list_one(cid: str) -> list[str]:
            return self._client.on(cid)[self._name].list_collection_names(filter=filter)

        if self._client.router.read_strategy.is_parallel and len(targets) > 1:
            outcomes = self._client.executor.map_clusters(
                targets,
                _list_one,
                timeout=self._client.options.operation_timeout,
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
        if errors and self._client.options.failure_policy == "strict":
            raise PartialReadError(
                f"list_collection_names failed on cluster(s): {', '.join(sorted(errors))}",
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
    ) -> Any:
        """Open a multiplexed change stream for this database across all clusters."""
        from pymongomulti.changestream import MultiChangeStream

        self._client._ensure_open()
        return MultiChangeStream(
            {cid: self.on(cid).watch for cid in self._client.cluster_ids},
            pipeline=pipeline,
            full_document=full_document,
            resume_after=resume_after,
            max_await_time_ms=max_await_time_ms,
            batch_size=batch_size,
            failure_policy=self._client.options.failure_policy,
            track_source=self._client.options.track_source,
            **kwargs,
        )

    def get_collection(self, name: str) -> MultiCollection:
        """Return a ``MultiCollection`` handle for ``name``."""
        self._client._ensure_open()
        if not name or not isinstance(name, str):
            raise ValueError("Collection name must be a non-empty string.")
        return MultiCollection(self, name)

    def __getitem__(self, name: str) -> MultiCollection:
        return self.get_collection(name)

    def __getattr__(self, name: str) -> MultiCollection:
        if name.startswith("_"):
            raise AttributeError(name)
        return self.get_collection(name)

    def __repr__(self) -> str:
        return f"MultiDatabase(client={self._client!r}, name={self._name!r})"

    def __eq__(self, other: object) -> bool:
        return isinstance(other, MultiDatabase) and self._client is other._client and self._name == other._name

    def __hash__(self) -> int:
        return hash((id(self._client), self._name))
