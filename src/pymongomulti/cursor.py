"""MultiCursor: lazy distributed cursor with BSON-accurate k-way merge."""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING, Any

from pymongo.errors import InvalidOperation

from pymongomulti.dedup import (
    DeduplicationConfig,
    DedupStrategy,
    MissingKeyPolicy,
    deduplicate_iter,
    normalize_dedup_keys,
)
from pymongomulti.document import wrap_document
from pymongomulti.errors import PartialReadError, UnsupportedOperationError
from pymongomulti.merge import (
    SortSpec,
    build_collator,
    kway_merge_iters,
    normalize_sort_spec,
    prepare_sort_projection,
    strip_injected_fields,
)

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping, Sequence

    from pymongo.cursor import Cursor

    from pymongomulti.collection import MultiCollection


class MultiCursor:
    """Lazy, single-consumer distributed cursor across multiple MongoDB clusters.

    Unsorted queries stream lazily cluster-by-cluster. Globally sorted queries use
    an ``O(N log K)`` time, ``O(K)`` auxiliary memory ``heapq`` k-way merge with
    MongoDB BSON comparison semantics.
    """

    def __init__(
        self,
        collection: MultiCollection,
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
                "Cross-cluster ClientSession is not supported on MultiCursor; "
                "use collection.on(cluster_id).find(...)."
            )
        if skip < 0:
            raise ValueError("skip must be >= 0.")
        if limit < 0:
            raise UnsupportedOperationError(
                "Negative limits are not supported on MultiCursor; use limit >= 0."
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
        self._dedup_config: DeduplicationConfig | None = (
            DeduplicationConfig(keys=("_id",))
            if (collection.client.options.deduplicate or collection.client.options.replication_factor > 1)
            else None
        )

        self._started = False
        self._closed = False
        self._exhausted = False
        self._cursors: dict[str, Cursor[dict[str, Any]]] = {}
        self._iter: Iterator[Any] | None = None
        self._errors: dict[str, Exception] = {}

    @property
    def collection(self) -> MultiCollection:
        return self._collection

    @property
    def alive(self) -> bool:
        return not self._closed and not self._exhausted

    @property
    def errors(self) -> dict[str, Exception]:
        """Per-cluster errors encountered during cursor execution (in ``partial`` mode)."""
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
    ) -> MultiCursor:
        self._check_not_started()
        self._sort_spec = normalize_sort_spec(key_or_list, direction)
        return self

    def skip(self, skip: int) -> MultiCursor:
        self._check_not_started()
        if skip < 0:
            raise ValueError("skip must be >= 0.")
        self._skip = skip
        return self

    def limit(self, limit: int) -> MultiCursor:
        self._check_not_started()
        if limit < 0:
            raise UnsupportedOperationError(
                "Negative limits are not supported on MultiCursor; use limit >= 0."
            )
        self._limit = limit
        return self

    def batch_size(self, batch_size: int) -> MultiCursor:
        self._check_not_started()
        if batch_size < 0:
            raise ValueError("batch_size must be >= 0.")
        self._batch_size = batch_size
        return self

    def hint(self, index: Any) -> MultiCursor:
        self._check_not_started()
        self._hint = index
        return self

    def max_time_ms(self, max_time_ms: int | None) -> MultiCursor:
        self._check_not_started()
        self._max_time_ms = max_time_ms
        return self

    def deduplicate(
        self,
        key: str | Sequence[str] = "_id",
        strategy: DedupStrategy = "first",
        *,
        missing: MissingKeyPolicy = "include",
        max_keys: int | None = None,
        memory_limit_mb: float | None = None,
        disk_spill: bool = False,
    ) -> MultiCursor:
        """Enable global deduplication across clusters before global ``skip`` and ``limit``."""
        self._check_not_started()
        self._dedup_config = DeduplicationConfig(
            keys=normalize_dedup_keys(key),
            strategy=strategy,
            missing=missing,
            max_keys=max_keys,
            memory_limit_mb=memory_limit_mb,
            disk_spill=disk_spill,
        )
        return self

    def clone(self) -> MultiCursor:
        """Return an unexecuted copy of this cursor with identical options."""
        cloned = MultiCursor(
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
        cloned._dedup_config = self._dedup_config
        return cloned

    def rewind(self) -> MultiCursor:
        """Close any active underlying cursors and reset iteration state."""
        self._close_underlying()
        self._started = False
        self._closed = False
        self._exhausted = False
        self._iter = None
        self._errors.clear()
        return self

    def _close_underlying(self) -> None:
        for cur in self._cursors.values():
            with contextlib.suppress(Exception):
                cur.close()
        self._cursors.clear()

    def close(self) -> None:
        """Release all underlying PyMongo cursors."""
        if self._closed:
            return
        self._closed = True
        self._exhausted = True
        self._close_underlying()

    def __enter__(self) -> MultiCursor:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    def _validate_collation(self, cluster_count: int) -> Any | None:
        if self._collation is not None and self._sort_spec is not None and cluster_count > 1:
            return build_collator(self._collation)
        return None

    def _build_cluster_cursor(
        self,
        cid: str,
        adjusted_projection: dict[str, Any] | None,
    ) -> Cursor[dict[str, Any]]:
        native_col = self._collection.on(cid)
        cur = native_col.find(
            self._filter,
            projection=adjusted_projection,
            collation=self._collation,
            **self._extra_kwargs,
        )
        if self._sort_spec is not None:
            cur = cur.sort(list(self._sort_spec))
        if self._limit > 0 and self._dedup_config is None:
            # Push global skip + limit as local upper bound when not deduplicating.
            cur = cur.limit(self._skip + self._limit)
        if self._batch_size > 0:
            cur = cur.batch_size(self._batch_size)
        if self._hint is not None:
            cur = cur.hint(self._hint)
        if self._max_time_ms is not None:
            cur = cur.max_time_ms(self._max_time_ms)
        return cur

    def _build_iterator(self) -> Iterator[Any]:
        self._collection.client._ensure_open()
        targets = self._collection.client.router.select_read_clusters(
            operation="find",
            database=self._collection.database.name,
            collection=self._collection.name,
            filter=self._filter,
        )
        collator = self._validate_collation(len(targets))
        needed_fields = list(self._sort_spec or ())
        if self._dedup_config is not None:
            needed_fields.extend((k, 1) for k in self._dedup_config.keys)
        adjusted_proj, injected = prepare_sort_projection(
            self._projection, tuple(needed_fields) if needed_fields else None
        )
        track = self._collection.client.options.track_source

        for cid in targets:
            try:
                self._cursors[cid] = self._build_cluster_cursor(cid, adjusted_proj)
            except Exception as exc:
                self._errors[cid] = exc
                if self._collection.client.options.failure_policy == "strict":
                    self.close()
                    raise PartialReadError(
                        f"Failed to initialize cursor on cluster {cid!r}: {exc}",
                        errors=self._errors,
                    ) from exc

        if not self._cursors:
            raise PartialReadError(
                "Failed to initialize cursors on all queried clusters.",
                errors=self._errors,
            )

        try:
            if self._sort_spec is None:
                def _unsorted_stream() -> Iterator[Any]:
                    for cid, cur in list(self._cursors.items()):
                        try:
                            for doc in cur:
                                yield wrap_document(doc, cid, track_source=track)
                        except Exception as exc:
                            self._errors[cid] = exc
                            if self._collection.client.options.failure_policy == "strict":
                                self.close()
                                raise PartialReadError(
                                    f"Cursor iteration failed on cluster {cid!r}: {exc}",
                                    errors=self._errors,
                                ) from exc

                stream: Iterator[Any] = _unsorted_stream()
            else:
                raw_iters = []
                for cid, cur in self._cursors.items():
                    def _raw_stream(c_id: str = cid, c_cur: Cursor[dict[str, Any]] = cur) -> Iterator[Any]:
                        try:
                            for doc in c_cur:
                                yield wrap_document(doc, c_id, track_source=track)
                        except Exception as exc:
                            self._errors[c_id] = exc
                            if self._collection.client.options.failure_policy == "strict":
                                self.close()
                                raise PartialReadError(
                                    f"Cursor iteration failed on cluster {c_id!r}: {exc}",
                                    errors=self._errors,
                                ) from exc

                    raw_iters.append(_raw_stream())

                stream = kway_merge_iters(
                    raw_iters,
                    self._sort_spec,
                    skip=0,
                    limit=0,
                    collator=collator,
                )

            if self._dedup_config is not None:
                stream = deduplicate_iter(stream, self._dedup_config)

            skipped = 0
            yielded = 0
            for doc in stream:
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
            self._close_underlying()

    def __iter__(self) -> MultiCursor:
        if self._closed:
            raise InvalidOperation("Cannot iterate over a closed MultiCursor.")
        if not self._started:
            self._started = True
            self._iter = self._build_iterator()
        return self

    def __next__(self) -> Any:
        if self._closed:
            raise StopIteration
        if not self._started:
            self.__iter__()
        assert self._iter is not None
        try:
            return next(self._iter)
        except StopIteration:
            self._exhausted = True
            self.close()
            raise

    def next(self) -> Any:
        """PyMongo-compatible alias for ``__next__()``."""
        return self.__next__()

    def to_list(self, length: int | None = None) -> list[Any]:
        """Materialize up to ``length`` documents (or all remaining if ``None``) into a list."""
        if length is not None and length < 0:
            raise ValueError("length must be >= 0.")
        items: list[Any] = []
        for doc in self:
            items.append(doc)
            if length is not None and len(items) >= length:
                break
        return items
