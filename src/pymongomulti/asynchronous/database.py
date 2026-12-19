"""AsyncMultiDatabase: native asynchronous database proxy."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from pymongomulti.asynchronous.collection import AsyncMultiCollection
from pymongomulti.errors import PartialReadError

if TYPE_CHECKING:
    from pymongo.asynchronous.database import AsyncDatabase

    from pymongomulti.asynchronous.client import AsyncMultiMongoClient


class AsyncMultiDatabase:
    """Asynchronous proxy representing a logical database across all clusters."""

    def __init__(self, client: AsyncMultiMongoClient, name: str) -> None:
        self._client = client
        self._name = name

    @property
    def client(self) -> AsyncMultiMongoClient:
        return self._client

    @property
    def name(self) -> str:
        return self._name

    def on(self, cluster_id: str) -> AsyncDatabase[dict[str, Any]]:
        """Return the native ``pymongo.asynchronous.database.AsyncDatabase`` for ``cluster_id``."""
        return self._client.on(cluster_id)[self._name]

    async def list_collection_names(self, filter: dict[str, Any] | None = None) -> list[str]:
        self._client._ensure_open()
        targets = self._client.router.select_read_clusters(
            operation="list_collection_names",
            database=self._name,
            collection="$cmd",
            filter=filter,
        )

        async def _list_one(cid: str) -> list[str]:
            return await self._client.on(cid)[self._name].list_collection_names(filter=filter)

        if self._client.router.read_strategy.is_parallel and len(targets) > 1:
            outcomes = await self._client._map_clusters(targets, _list_one)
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
        if errors and self._client.options.failure_policy == "strict":
            raise PartialReadError(
                f"list_collection_names failed on cluster(s): {', '.join(sorted(errors))}",
                errors=errors,
                partial_results=sorted_names,
                succeeded_clusters=tuple(succeeded),
            )
        return sorted_names

    def get_collection(self, name: str) -> AsyncMultiCollection:
        self._client._ensure_open()
        if not name or not isinstance(name, str):
            raise ValueError("Collection name must be a non-empty string.")
        return AsyncMultiCollection(self, name)

    def __getitem__(self, name: str) -> AsyncMultiCollection:
        return self.get_collection(name)

    def __getattr__(self, name: str) -> AsyncMultiCollection:
        if name.startswith("_"):
            raise AttributeError(name)
        return self.get_collection(name)

    def __repr__(self) -> str:
        return f"AsyncMultiDatabase(client={self._client!r}, name={self._name!r})"
