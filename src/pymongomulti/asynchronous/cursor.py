"""AsyncMultiCursor: native asynchronous lazy distributed cursor."""

from __future__ import annotations

import asyncio
import contextlib
import heapq
from typing import TYPE_CHECKING, Any

from pymongo.errors import InvalidOperation

from pymongomulti.document import wrap_document
from pymongomulti.errors import PartialReadError, UnsupportedOperationError
from pymongomulti.merge import (
    BSONSortKey,
    SortSpec,
    extract_sort_key,
    normalize_sort_spec,
    prepare_sort_projection,
    strip_injected_fields,
)

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Mapping, Sequence

    from pymongo.asynchronous.cursor import AsyncCursor

    from pymongomulti.asynchronous.collection import AsyncMultiCollection


class AsyncMultiCursor:
    """Lazy, single-consumer asynchronous distributed cursor across MongoDB clusters."""

    def __init__(
        self,
        collection: AsyncMultiCollection,
        filter: Mapping[str, Any] | None = None,
        projection: Mapping[str, Any] | Sequence[str] | None = None,
        skip: int = 0,
        limit: int = 0,
        sort: str | Sequence[tuple[str, int]] | Mapping[str, int] | None = None,
        batch_size: int = 0,
        hint: Any = None,
        max_time_ms: int | None = None,
        collation: Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> None:
        if kwargs.get("session") is not None:
            raise UnsupportedOperationError(
                "Cross-cluster AsyncClientSession is not supported on AsyncMultiCursor; "
                "use collection.on(cluster_id).find(...)."
            )
        if skip < 0:
            raise ValueError("skip must be >= 0.")
        if limit < 0:
            raise UnsupportedOperationError(
                "Negative limits are not supported on AsyncMultiCursor; use limit >= 0."
            )
        if batch_size < 0:
            raise ValueError("batch_size must be >= 0.")

        self._collection = collection
        self._filter: Mapping[str, Any] | None = dict(filter) if filter is not None else None
        self._projection = projection
        self._skip = skip
        self._limit = limit
        self._sort_spec: SortSpec | None = normalize_sort_spec(sort) if sort is not None else None
        self._batch_size = batch_size
        self._hint = hint
        self._max_time_ms = max_time_ms
        self._collation = dict(collation) if collation is not None else None
        self._extra_kwargs = dict(kwargs)

        self._started = False
        self._closed = False
        self._exhausted = False
        self._cursors: dict[str, AsyncCursor[dict[str, Any]]] = {}
        self._aiter: AsyncIterator[Any] | None = None
        self._errors: dict[str, Exception] = {}

    @property
    def collection(self) -> AsyncMultiCollection:
        return self._collection

    @property
    def alive(self) -> bool:
        return not self._closed and not self._exhausted

    @property
    def errors(self) -> dict[str, Exception]:
        return dict(self._errors)

    @property
    def is_partial(self) -> bool:
        return bool(self._errors)

    def _check_not_started(self) -> None:
        if self._started:
            raise InvalidOperation("Cannot set options after executing the query.")

    def sort(
        self,
        key_or_list: str | Sequence[tuple[str, int]] | Mapping[str, int],
        direction: int | None = None,
    ) -> AsyncMultiCursor:
        self._check_not_started()
        self._sort_spec = normalize_sort_spec(key_or_list, direction)
        return self

    def skip(self, skip: int) -> AsyncMultiCursor:
        self._check_not_started()
        if skip < 0:
            raise ValueError("skip must be >= 0.")
        self._skip = skip
        return self

    def limit(self, limit: int) -> AsyncMultiCursor:
        self._check_not_started()
        if limit < 0:
            raise UnsupportedOperationError(
                "Negative limits are not supported on AsyncMultiCursor; use limit >= 0."
            )
        self._limit = limit
        return self

    def batch_size(self, batch_size: int) -> AsyncMultiCursor:
        self._check_not_started()
        if batch_size < 0:
            raise ValueError("batch_size must be >= 0.")
        self._batch_size = batch_size
        return self

    def hint(self, index: Any) -> AsyncMultiCursor:
        self._check_not_started()
        self._hint = index
        return self

    def max_time_ms(self, max_time_ms: int | None) -> AsyncMultiCursor:
        self._check_not_started()
        self._max_time_ms = max_time_ms
        return self

    def clone(self) -> AsyncMultiCursor:
        return AsyncMultiCursor(
            self._collection,
            filter=self._filter,
            projection=self._projection,
            skip=self._skip,
            limit=self._limit,
            sort=self._sort_spec,
            batch_size=self._batch_size,
            hint=self._hint,
            max_time_ms=self._max_time_ms,
            collation=self._collation,
            **self._extra_kwargs,
        )

    async def rewind(self) -> AsyncMultiCursor:
        await self._close_underlying()
        self._started = False
        self._closed = False
        self._exhausted = False
        self._aiter = None
        self._errors.clear()
        return self

    async def _close_underlying(self) -> None:
        for cur in self._cursors.values():
            with contextlib.suppress(Exception):
                await cur.close()
        self._cursors.clear()

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._exhausted = True
        await self._close_underlying()

    async def __aenter__(self) -> AsyncMultiCursor:
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        await self.close()

    def _validate_collation(self, cluster_count: int) -> None:
        if self._collation is not None and self._sort_spec is not None and cluster_count > 1:
            locale = self._collation.get("locale")
            if locale and locale != "simple":
                raise UnsupportedOperationError(
                    f"Non-simple collation ({locale!r}) with distributed sort across "
                    "multiple clusters is not supported."
                )

    def _build_cluster_cursor(
        self,
        cid: str,
        adjusted_projection: dict[str, Any] | None,
    ) -> AsyncCursor[dict[str, Any]]:
        native_col = self._collection.on(cid)
        cur = native_col.find(
            self._filter,
            projection=adjusted_projection,
            collation=self._collation,
            **self._extra_kwargs,
        )
        if self._sort_spec is not None:
            cur = cur.sort(list(self._sort_spec))
        if self._limit > 0:
            cur = cur.limit(self._skip + self._limit)
        if self._batch_size > 0:
            cur = cur.batch_size(self._batch_size)
        if self._hint is not None:
            cur = cur.hint(self._hint)
        if self._max_time_ms is not None:
            cur = cur.max_time_ms(self._max_time_ms)
        return cur

    async def _build_async_iterator(self) -> AsyncIterator[Any]:
        self._collection.client._ensure_open()
        targets = self._collection.client.router.select_read_clusters(
            operation="find",
            database=self._collection.database.name,
            collection=self._collection.name,
            filter=self._filter,
        )
        self._validate_collation(len(targets))
        adjusted_proj, injected = prepare_sort_projection(self._projection, self._sort_spec)
        track = self._collection.client.options.track_source

        for cid in targets:
            try:
                self._cursors[cid] = self._build_cluster_cursor(cid, adjusted_proj)
            except Exception as exc:
                self._errors[cid] = exc
                if self._collection.client.options.failure_policy == "strict":
                    await self.close()
                    raise PartialReadError(
                        f"Failed to initialize async cursor on cluster {cid!r}: {exc}",
                        errors=self._errors,
                    ) from exc

        if not self._cursors:
            raise PartialReadError(
                "Failed to initialize async cursors on all queried clusters.",
                errors=self._errors,
            )

        try:
            if self._sort_spec is None:
                skipped = 0
                yielded = 0
                for cid, cur in list(self._cursors.items()):
                    try:
                        async for doc in cur:
                            wrapped = wrap_document(doc, cid, track_source=track)
                            if injected:
                                strip_injected_fields(wrapped, injected)
                            if skipped < self._skip:
                                skipped += 1
                                continue
                            yield wrapped
                            yielded += 1
                            if self._limit > 0 and yielded >= self._limit:
                                return
                    except Exception as exc:
                        self._errors[cid] = exc
                        if self._collection.client.options.failure_policy == "strict":
                            await self.close()
                            raise PartialReadError(
                                f"Async cursor iteration failed on cluster {cid!r}: {exc}",
                                errors=self._errors,
                            ) from exc
            else:
                sort_spec = self._sort_spec
                cluster_list = list(self._cursors.items())
                heap: list[tuple[BSONSortKey, int, int, Any]] = []
                seq = 0

                async def _next_doc(c_idx: int) -> Any:
                    cid, cur = cluster_list[c_idx]
                    try:
                        doc = await cur.__anext__()
                        return wrap_document(doc, cid, track_source=track)
                    except StopAsyncIteration:
                        return None
                    except Exception as exc:
                        self._errors[cid] = exc
                        if self._collection.client.options.failure_policy == "strict":
                            await self.close()
                            raise PartialReadError(
                                f"Async cursor iteration failed on cluster {cid!r}: {exc}",
                                errors=self._errors,
                            ) from exc
                        return None

                first_docs = await asyncio.gather(
                    *(_next_doc(i) for i in range(len(cluster_list)))
                )
                for idx, doc in enumerate(first_docs):
                    if doc is not None:
                        key = extract_sort_key(doc, sort_spec)
                        heapq.heappush(heap, (key, idx, seq, doc))
                        seq += 1

                skipped = 0
                yielded = 0
                while heap:
                    _k, idx, _s, doc = heapq.heappop(heap)
                    nxt = await _next_doc(idx)
                    if nxt is not None:
                        nxt_key = extract_sort_key(nxt, sort_spec)
                        heapq.heappush(heap, (nxt_key, idx, seq, nxt))
                        seq += 1

                    if skipped < self._skip:
                        skipped += 1
                        continue
                    if injected:
                        strip_injected_fields(doc, injected)
                    yield doc
                    yielded += 1
                    if self._limit > 0 and yielded >= self._limit:
                        return
        finally:
            self._exhausted = True
            await self._close_underlying()

    def __aiter__(self) -> AsyncMultiCursor:
        if self._closed:
            raise InvalidOperation("Cannot iterate over a closed AsyncMultiCursor.")
        if not self._started:
            self._started = True
            self._aiter = self._build_async_iterator()
        return self

    async def __anext__(self) -> Any:
        if self._closed:
            raise StopAsyncIteration
        if not self._started:
            self.__aiter__()
        assert self._aiter is not None
        try:
            return await self._aiter.__anext__()
        except StopAsyncIteration:
            self._exhausted = True
            await self.close()
            raise

    async def to_list(self, length: int | None = None) -> list[Any]:
        if length is not None and length < 0:
            raise ValueError("length must be >= 0.")
        items: list[Any] = []
        async for doc in self:
            items.append(doc)
            if length is not None and len(items) >= length:
                break
        return items
