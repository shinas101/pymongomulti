"""MultiCollection: unified collection proxy with distributed CRUD semantics."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any

from pymongo.errors import (
    AutoReconnect,
    BulkWriteError,
    ConnectionFailure,
    ExecutionTimeout,
    InvalidOperation,
    NetworkTimeout,
    OperationFailure,
    WriteConcernError,
)
from pymongo.operations import (
    DeleteMany,
    DeleteOne,
    IndexModel,
    InsertOne,
    ReplaceOne,
    UpdateMany,
    UpdateOne,
)

from pymongomulti.aggregate import plan_aggregation, reduce_aggregation_results
from pymongomulti.document import wrap_document
from pymongomulti.errors import (
    AmbiguousWriteError,
    PartialReadError,
    PartialWriteError,
    UnsupportedOperationError,
    WriteOutcome,
)
from pymongomulti.results import (
    MultiBulkWriteResult,
    MultiDeleteResult,
    MultiInsertManyResult,
    MultiInsertOneResult,
    MultiUpdateResult,
)
from pymongomulti.strategies.write import HashWriteStrategy, normalize_hash_key

if TYPE_CHECKING:
    from pymongo.collection import Collection

    from pymongomulti.client import MultiMongoClient
    from pymongomulti.database import MultiDatabase

_AMBIGUOUS_ERRORS = (
    ConnectionFailure,
    AutoReconnect,
    NetworkTimeout,
    ExecutionTimeout,
    WriteConcernError,
)


def _is_ambiguous_error(exc: Exception) -> bool:
    return isinstance(exc, _AMBIGUOUS_ERRORS)


_QUOTA_PHRASES = (
    "over your space quota",
    "space quota",
    "quota exceeded",
    "no space left",
    "disk full",
    "writes are blocked",
)


def _is_quota_exceeded_error(exc: Exception) -> bool:
    """Return True if ``exc`` is a definite server-side storage/quota rejection."""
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


def _dedup_bson_values(values: Iterable[Any]) -> list[Any]:
    """Deduplicate BSON/Python values (including unhashable dicts/lists) preserving order."""
    seen_hashable: set[tuple[type[Any], Any]] = set()
    seen_bytes: set[bytes] = set()
    result: list[Any] = []
    for val in values:
        try:
            key = (type(val), val)
            if key not in seen_hashable:
                seen_hashable.add(key)
                result.append(val)
        except TypeError:
            raw = normalize_hash_key(val)
            if raw not in seen_bytes:
                seen_bytes.add(raw)
                result.append(val)
    return result


class MultiCollection:
    """Proxy representing a logical collection across all clusters in a ``MultiMongoClient``."""

    def __init__(self, database: MultiDatabase, name: str) -> None:
        self._database = database
        self._name = name

    @property
    def database(self) -> MultiDatabase:
        """Parent ``MultiDatabase``."""
        return self._database

    @property
    def client(self) -> MultiMongoClient:
        """Parent ``MultiMongoClient``."""
        return self._database.client

    @property
    def name(self) -> str:
        """Collection name."""
        return self._name

    @property
    def full_name(self) -> str:
        """Full ``database.collection`` namespace."""
        return f"{self._database.name}.{self._name}"

    def on(self, cluster_id: str) -> Collection[dict[str, Any]]:
        """Return the native ``pymongo.collection.Collection`` for ``cluster_id``."""
        return self._database.on(cluster_id)[self._name]

    def _reject_session(self, session: Any) -> None:
        if session is not None:
            raise UnsupportedOperationError(
                "Cross-cluster ClientSession is not supported; use collection.on(cluster_id) "
                "for single-cluster transactions or sessions."
            )

    def _ensure_acknowledged_writes(self, cluster_ids: Sequence[str]) -> None:
        for cid in cluster_ids:
            wc = self.on(cid).write_concern
            if not wc.acknowledged:
                raise UnsupportedOperationError(
                    f"Unacknowledged write concern on cluster {cid!r} is not supported "
                    "for coordinated distributed writes."
                )

    def _validate_upsert_routing(
        self,
        filter: Mapping[str, Any],
        *,
        upsert: bool,
        allow_single_cluster: bool = True,
    ) -> str | None:
        """Validate whether ``upsert=True`` has unambiguous destination ownership.

        Returns a single target cluster ID if routing is deterministically scoped to
        one cluster, or ``None`` if only 1 cluster exists. Raises
        ``UnsupportedOperationError`` if upsert would be ambiguous across clusters.
        """
        if not upsert:
            return None
        cluster_ids = self.client.cluster_ids
        if allow_single_cluster and len(cluster_ids) == 1:
            return cluster_ids[0]

        strategy = self.client.router.write_strategy
        if isinstance(strategy, HashWriteStrategy) and isinstance(strategy._hash_key, str):
            key = strategy._hash_key
            if key in filter and not (
                isinstance(filter[key], Mapping)
                and any(str(k).startswith("$") for k in filter[key])
            ):
                return self.client.router.select_insert_cluster(
                    operation="upsert",
                    database=self._database.name,
                    collection=self._name,
                    document={key: filter[key]},
                )

        raise UnsupportedOperationError(
            "upsert=True requires explicit destination routing via collection.on(cluster_id) "
            "unless using a single cluster or deterministic hash-key equality filter."
        )

    def _run_read(
        self,
        targets: tuple[str, ...],
        fn: Any,
    ) -> dict[str, tuple[Any, Exception | None]]:
        if self.client.router.read_strategy.is_parallel and len(targets) > 1:
            return self.client.executor.map_clusters(
                targets,
                fn,
                timeout=self.client.options.operation_timeout,
            )
        outcomes: dict[str, tuple[Any, Exception | None]] = {}
        for cid in targets:
            try:
                outcomes[cid] = (fn(cid), None)
            except Exception as exc:
                outcomes[cid] = (None, exc)
        return outcomes

    # ------------------------------------------------------------------
    # Reads
    # ------------------------------------------------------------------

    def find(
        self,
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
    ) -> Any:
        """Query all configured clusters lazily via ``MultiCursor``."""
        from pymongomulti.cursor import MultiCursor

        self.client._ensure_open()
        return MultiCursor(
            self,
            filter=filter,
            projection=projection,
            skip=skip,
            limit=limit,
            sort=sort,
            batch_size=batch_size,
            hint=hint,
            max_time_ms=max_time_ms,
            collation=collation,
            **kwargs,
        )

    def find_one(
        self,
        filter: Mapping[str, Any] | None = None,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        """Find a single matching document across queried clusters."""
        self.client._ensure_open()
        self._reject_session(kwargs.get("session"))
        track = self.client.options.track_source
        targets = self.client.router.select_read_clusters(
            operation="find_one",
            database=self._database.name,
            collection=self._name,
            filter=filter,
        )
        strategy_name = self.client.router.read_strategy.name
        has_sort = bool(kwargs.get("sort"))

        if has_sort and strategy_name == "first_match" and len(targets) > 1:
            raise UnsupportedOperationError(
                "find_one() with sort cannot use 'first_match' read_strategy because it "
                "stops before inspecting all clusters."
            )

        if strategy_name == "first_match" and not has_sort:
            errors: dict[str, Exception] = {}
            for cid in targets:
                try:
                    doc = self.on(cid).find_one(filter, *args, **kwargs)
                    if doc is not None:
                        return wrap_document(doc, cid, track_source=track)
                except Exception as exc:
                    errors[cid] = exc
                    if self.client.options.failure_policy == "strict":
                        raise PartialReadError(
                            f"find_one failed on cluster {cid!r}: {exc}",
                            errors=errors,
                            partial_results=None,
                        ) from exc
            if errors and len(errors) == len(targets):
                raise PartialReadError(
                    "find_one failed on all queried clusters.",
                    errors=errors,
                    partial_results=None,
                )
            return None

        def _query_one(cid: str) -> Any:
            return self.on(cid).find_one(filter, *args, **kwargs)

        outcomes = self._run_read(targets, _query_one)
        errors = {}
        candidates: list[tuple[str, Any]] = []
        succeeded: list[str] = []
        for cid in targets:
            res, err = outcomes[cid]
            if err is not None:
                errors[cid] = err
            else:
                succeeded.append(cid)
                if res is not None:
                    candidates.append((cid, wrap_document(res, cid, track_source=track)))

        if errors and self.client.options.failure_policy == "strict":
            first_doc = candidates[0][1] if candidates else None
            raise PartialReadError(
                f"find_one failed on cluster(s): {', '.join(sorted(errors))}",
                errors=errors,
                partial_results=first_doc,
                succeeded_clusters=tuple(succeeded),
            )

        if not candidates:
            if errors and not succeeded:
                raise PartialReadError(
                    "find_one failed on all queried clusters.",
                    errors=errors,
                    partial_results=None,
                )
            return None

        if has_sort and len(candidates) > 1:
            from pymongomulti.merge import extract_sort_key, normalize_sort_spec

            sort_spec = normalize_sort_spec(kwargs["sort"])
            _best_cid, best_doc = min(
                candidates,
                key=lambda item: extract_sort_key(item[1], sort_spec),
            )
            return best_doc

        return candidates[0][1]

    def count_documents(
        self,
        filter: Mapping[str, Any],
        session: Any = None,
        comment: Any = None,
        **kwargs: Any,
    ) -> int:
        """Count matching documents across all queried clusters."""
        self.client._ensure_open()
        self._reject_session(session)
        targets = self.client.router.select_read_clusters(
            operation="count_documents",
            database=self._database.name,
            collection=self._name,
            filter=filter,
        )

        def _count_one(cid: str) -> int:
            return self.on(cid).count_documents(filter, comment=comment, **kwargs)

        outcomes = self._run_read(targets, _count_one)
        total = 0
        errors: dict[str, Exception] = {}
        succeeded: list[str] = []
        for cid in targets:
            res, err = outcomes[cid]
            if err is not None:
                errors[cid] = err
            else:
                total += int(res)
                succeeded.append(cid)

        if errors and (self.client.options.failure_policy == "strict" or not succeeded):
            raise PartialReadError(
                f"count_documents failed on cluster(s): {', '.join(sorted(errors))}",
                errors=errors,
                partial_results=total,
                succeeded_clusters=tuple(succeeded),
            )
        return total

    def estimated_document_count(
        self,
        comment: Any = None,
        **kwargs: Any,
    ) -> int:
        """Sum estimated document counts across all queried clusters."""
        self.client._ensure_open()
        targets = self.client.router.select_read_clusters(
            operation="estimated_document_count",
            database=self._database.name,
            collection=self._name,
        )

        def _est_one(cid: str) -> int:
            return self.on(cid).estimated_document_count(comment=comment, **kwargs)

        outcomes = self._run_read(targets, _est_one)
        total = 0
        errors: dict[str, Exception] = {}
        succeeded: list[str] = []
        for cid in targets:
            res, err = outcomes[cid]
            if err is not None:
                errors[cid] = err
            else:
                total += int(res)
                succeeded.append(cid)

        if errors and (self.client.options.failure_policy == "strict" or not succeeded):
            raise PartialReadError(
                f"estimated_document_count failed on cluster(s): {', '.join(sorted(errors))}",
                errors=errors,
                partial_results=total,
                succeeded_clusters=tuple(succeeded),
            )
        return total

    def distinct(
        self,
        key: str,
        filter: Mapping[str, Any] | None = None,
        session: Any = None,
        comment: Any = None,
        hint: Any = None,
        **kwargs: Any,
    ) -> list[Any]:
        """Return deduplicated distinct values for ``key`` across queried clusters."""
        self.client._ensure_open()
        self._reject_session(session)
        targets = self.client.router.select_read_clusters(
            operation="distinct",
            database=self._database.name,
            collection=self._name,
            filter=filter,
        )

        def _distinct_one(cid: str) -> list[Any]:
            return self.on(cid).distinct(key, filter=filter, comment=comment, hint=hint, **kwargs)

        outcomes = self._run_read(targets, _distinct_one)
        all_values: list[Any] = []
        errors: dict[str, Exception] = {}
        succeeded: list[str] = []
        for cid in targets:
            res, err = outcomes[cid]
            if err is not None:
                errors[cid] = err
            else:
                all_values.extend(res)
                succeeded.append(cid)

        deduped = _dedup_bson_values(all_values)
        if errors and (self.client.options.failure_policy == "strict" or not succeeded):
            raise PartialReadError(
                f"distinct failed on cluster(s): {', '.join(sorted(errors))}",
                errors=errors,
                partial_results=deduped,
                succeeded_clusters=tuple(succeeded),
            )
        return deduped

    # ------------------------------------------------------------------
    # Writes
    # ------------------------------------------------------------------

    def insert_one(
        self,
        document: Mapping[str, Any],
        bypass_document_validation: bool | None = None,
        session: Any = None,
        comment: Any = None,
    ) -> MultiInsertOneResult:
        """Insert a single document into the routed cluster, failing over if full."""
        self.client._ensure_open()
        self._reject_session(session)
        failover = self.client.options.failover_on_full
        cooldown = self.client.options.full_cluster_cooldown
        attempted: set[str] = set()
        errors: dict[str, Exception] = {}
        outcomes: dict[str, WriteOutcome] = {}

        while len(attempted) < len(self.client.cluster_ids):
            target = self.client.router.select_insert_cluster(
                operation="insert_one",
                database=self._database.name,
                collection=self._name,
                document=document,
                exclude=frozenset(attempted),
            )
            attempted.add(target)
            try:
                res = self.on(target).insert_one(
                    dict(document),
                    bypass_document_validation=bypass_document_validation,
                    comment=comment,
                )
                return MultiInsertOneResult(
                    inserted_id=res.inserted_id,
                    acknowledged=res.acknowledged,
                    cluster_id=target,
                    raw_result=res,
                )
            except Exception as exc:
                if _is_ambiguous_error(exc):
                    raise AmbiguousWriteError(
                        f"insert_one on cluster {target!r} had an ambiguous outcome: {exc}",
                        cluster_id=target,
                        cause=exc,
                        operation="insert_one",
                    ) from exc
                errors[target] = exc
                outcomes[target] = WriteOutcome.FAILED
                if failover and _is_quota_exceeded_error(exc):
                    self.client.router.mark_cluster_full(target, cooldown=cooldown)
                    if len(attempted) < len(self.client.cluster_ids):
                        continue
                raise PartialWriteError(
                    f"insert_one failed on cluster {target!r}: {exc}",
                    errors=errors,
                    outcomes=outcomes,
                ) from exc

        raise PartialWriteError(  # pragma: no cover
            "insert_one failed on all clusters.",
            errors=errors,
            outcomes=outcomes,
        )

    def insert_many(
        self,
        documents: Iterable[Mapping[str, Any]],
        ordered: bool = True,
        bypass_document_validation: bool | None = None,
        session: Any = None,
        comment: Any = None,
    ) -> MultiInsertManyResult:
        """Insert multiple documents, preserving input order in ``inserted_ids``."""
        self.client._ensure_open()
        self._reject_session(session)
        docs = [dict(d) for d in documents]
        if not docs:
            raise InvalidOperation("documents must be a non-empty list")

        self._ensure_acknowledged_writes(self.client.cluster_ids)

        assignments = [
            self.client.router.select_insert_cluster(
                operation="insert_many",
                database=self._database.name,
                collection=self._name,
                document=doc,
            )
            for doc in docs
        ]

        inserted_ids: list[Any] = [None] * len(docs)
        cluster_results: dict[str, Any] = {}
        errors: dict[str, Exception] = {}
        outcomes: dict[str, WriteOutcome] = dict.fromkeys(set(assignments), WriteOutcome.UNATTEMPTED)

        if ordered:
            # Execute contiguous runs sequentially so ordered failure stops subsequent writes.
            idx = 0
            while idx < len(docs):
                cid = assignments[idx]
                end = idx + 1
                while end < len(docs) and assignments[end] == cid:
                    end += 1
                batch = docs[idx:end]
                try:
                    res = self.on(cid).insert_many(
                        batch,
                        ordered=True,
                        bypass_document_validation=bypass_document_validation,
                        comment=comment,
                    )
                    for offset, inserted_id in enumerate(res.inserted_ids):
                        inserted_ids[idx + offset] = inserted_id
                    cluster_results.setdefault(cid, []).append(res)
                    outcomes[cid] = WriteOutcome.SUCCEEDED
                except Exception as exc:
                    is_ambig = _is_ambiguous_error(exc)
                    outcomes[cid] = WriteOutcome.UNKNOWN if is_ambig else WriteOutcome.FAILED
                    errors[cid] = exc
                    partial = MultiInsertManyResult(
                        inserted_ids=inserted_ids,
                        acknowledged=not is_ambig,
                        cluster_results=cluster_results,
                        errors=errors,
                        outcomes=outcomes,
                        is_partial=True,
                    )
                    if is_ambig:
                        raise AmbiguousWriteError(
                            f"insert_many on cluster {cid!r} had an ambiguous outcome: {exc}",
                            cluster_id=cid,
                            cause=exc,
                            operation="insert_many",
                            outcomes=outcomes,
                        ) from exc
                    raise PartialWriteError(
                        f"Ordered insert_many failed on cluster {cid!r}: {exc}",
                        errors=errors,
                        outcomes=outcomes,
                        partial_result=partial,
                    ) from exc
                idx = end
        else:
            grouped: dict[str, list[tuple[int, dict[str, Any]]]] = {}
            for i, (cid, doc) in enumerate(zip(assignments, docs, strict=True)):
                grouped.setdefault(cid, []).append((i, doc))

            def _insert_cluster(cid: str) -> Any:
                batch = [item[1] for item in grouped[cid]]
                return self.on(cid).insert_many(
                    batch,
                    ordered=False,
                    bypass_document_validation=bypass_document_validation,
                    comment=comment,
                )

            exec_outcomes: dict[str, tuple[Any, Exception | None]] = (
                self.client.executor.map_clusters(
                    list(grouped.keys()),
                    _insert_cluster,
                    timeout=self.client.options.operation_timeout,
                )
            )
            for cid, (res, err) in exec_outcomes.items():
                if err is not None:
                    errors[cid] = err
                    outcomes[cid] = (
                        WriteOutcome.UNKNOWN if _is_ambiguous_error(err) else WriteOutcome.FAILED
                    )
                else:
                    assert res is not None
                    cluster_results[cid] = res
                    outcomes[cid] = WriteOutcome.SUCCEEDED
                    for (orig_idx, _), inserted_id in zip(
                        grouped[cid], res.inserted_ids, strict=True
                    ):
                        inserted_ids[orig_idx] = inserted_id

            if errors:
                any_unknown = any(o == WriteOutcome.UNKNOWN for o in outcomes.values())
                partial = MultiInsertManyResult(
                    inserted_ids=inserted_ids,
                    acknowledged=not any_unknown,
                    cluster_results=cluster_results,
                    errors=errors,
                    outcomes=outcomes,
                    is_partial=True,
                )
                raise PartialWriteError(
                    f"Unordered insert_many failed on cluster(s): {', '.join(sorted(errors))}",
                    errors=errors,
                    outcomes=outcomes,
                    partial_result=partial,
                )

        return MultiInsertManyResult(
            inserted_ids=inserted_ids,
            acknowledged=True,
            cluster_results=cluster_results,
            errors=errors,
            outcomes=outcomes,
            is_partial=False,
        )

    def _sequential_single_update(
        self,
        *,
        operation: str,
        filter: Mapping[str, Any],
        payload: Any,
        upsert: bool,
        sort: Any,
        kwargs: dict[str, Any],
    ) -> MultiUpdateResult:
        self.client._ensure_open()
        self._reject_session(kwargs.get("session"))
        if sort is not None and len(self.client.cluster_ids) > 1:
            raise UnsupportedOperationError(
                f"{operation} with sort across multiple clusters cannot guarantee global sort order; "
                "use collection.on(cluster_id)."
            )

        scoped_target = self._validate_upsert_routing(filter, upsert=upsert)
        targets = (scoped_target,) if scoped_target is not None else self.client.cluster_ids
        self._ensure_acknowledged_writes(targets)

        outcomes: dict[str, WriteOutcome] = dict.fromkeys(targets, WriteOutcome.UNATTEMPTED)
        raw_results: dict[str, Any] = {}

        for cid in targets:
            try:
                col = self.on(cid)
                if operation == "update_one":
                    res = col.update_one(filter, payload, upsert=upsert, sort=sort, **kwargs)
                else:
                    res = col.replace_one(filter, payload, upsert=upsert, sort=sort, **kwargs)
                raw_results[cid] = res
                outcomes[cid] = WriteOutcome.SUCCEEDED
                if res.matched_count > 0 or res.upserted_id is not None:
                    upserted_ids = {cid: res.upserted_id} if res.upserted_id is not None else {}
                    return MultiUpdateResult(
                        acknowledged=res.acknowledged,
                        _matched_count=res.matched_count,
                        _modified_count=res.modified_count,
                        _upserted_id=res.upserted_id,
                        upserted_ids=upserted_ids,
                        raw_results=raw_results,
                        outcomes=outcomes,
                        is_partial=False,
                    )
            except Exception as exc:
                is_ambig = _is_ambiguous_error(exc)
                outcomes[cid] = WriteOutcome.UNKNOWN if is_ambig else WriteOutcome.FAILED
                if is_ambig:
                    raise AmbiguousWriteError(
                        f"{operation} on cluster {cid!r} had an ambiguous outcome: {exc}",
                        cluster_id=cid,
                        cause=exc,
                        operation=operation,
                        outcomes=outcomes,
                    ) from exc
                raise PartialWriteError(
                    f"{operation} failed on cluster {cid!r}: {exc}",
                    errors={cid: exc},
                    outcomes=outcomes,
                    partial_result=MultiUpdateResult(
                        acknowledged=False,
                        _matched_count=None,
                        _modified_count=None,
                        raw_results=raw_results,
                        errors={cid: exc},
                        outcomes=outcomes,
                        is_partial=True,
                    ),
                ) from exc

        return MultiUpdateResult(
            acknowledged=True,
            _matched_count=0,
            _modified_count=0,
            _upserted_id=None,
            raw_results=raw_results,
            outcomes=outcomes,
            is_partial=False,
        )

    def update_one(
        self,
        filter: Mapping[str, Any],
        update: Mapping[str, Any] | Sequence[Mapping[str, Any]],
        upsert: bool = False,
        bypass_document_validation: bool | None = None,
        collation: Any = None,
        array_filters: Sequence[Mapping[str, Any]] | None = None,
        hint: Any = None,
        session: Any = None,
        let: Mapping[str, Any] | None = None,
        sort: Mapping[str, Any] | None = None,
        comment: Any = None,
    ) -> MultiUpdateResult:
        """Update at most one matching document sequentially across clusters."""
        return self._sequential_single_update(
            operation="update_one",
            filter=filter,
            payload=update,
            upsert=upsert,
            sort=sort,
            kwargs={
                "bypass_document_validation": bypass_document_validation,
                "collation": collation,
                "array_filters": array_filters,
                "hint": hint,
                "session": session,
                "let": let,
                "comment": comment,
            },
        )

    def replace_one(
        self,
        filter: Mapping[str, Any],
        replacement: Mapping[str, Any],
        upsert: bool = False,
        bypass_document_validation: bool | None = None,
        collation: Any = None,
        hint: Any = None,
        session: Any = None,
        let: Mapping[str, Any] | None = None,
        sort: Mapping[str, Any] | None = None,
        comment: Any = None,
    ) -> MultiUpdateResult:
        """Replace at most one matching document sequentially across clusters."""
        return self._sequential_single_update(
            operation="replace_one",
            filter=filter,
            payload=replacement,
            upsert=upsert,
            sort=sort,
            kwargs={
                "bypass_document_validation": bypass_document_validation,
                "collation": collation,
                "hint": hint,
                "session": session,
                "let": let,
                "comment": comment,
            },
        )

    def update_many(
        self,
        filter: Mapping[str, Any],
        update: Mapping[str, Any] | Sequence[Mapping[str, Any]],
        upsert: bool = False,
        array_filters: Sequence[Mapping[str, Any]] | None = None,
        bypass_document_validation: bool | None = None,
        collation: Any = None,
        hint: Any = None,
        session: Any = None,
        let: Mapping[str, Any] | None = None,
        comment: Any = None,
    ) -> MultiUpdateResult:
        """Update all matching documents across all relevant clusters."""
        self.client._ensure_open()
        self._reject_session(session)
        scoped_target = self._validate_upsert_routing(filter, upsert=upsert)
        targets = (scoped_target,) if scoped_target is not None else self.client.cluster_ids
        self._ensure_acknowledged_writes(targets)

        def _update_one_cluster(cid: str) -> Any:
            return self.on(cid).update_many(
                filter,
                update,
                upsert=upsert,
                array_filters=array_filters,
                bypass_document_validation=bypass_document_validation,
                collation=collation,
                hint=hint,
                let=let,
                comment=comment,
            )

        exec_outcomes = self.client.executor.map_clusters(
            targets,
            _update_one_cluster,
            timeout=self.client.options.operation_timeout,
        )

        raw_results: dict[str, Any] = {}
        errors: dict[str, Exception] = {}
        outcomes: dict[str, WriteOutcome] = {}
        matched = 0
        modified = 0
        upserted_ids: dict[str, Any] = {}

        for cid in targets:
            res, err = exec_outcomes[cid]
            if err is not None:
                errors[cid] = err
                outcomes[cid] = (
                    WriteOutcome.UNKNOWN if _is_ambiguous_error(err) else WriteOutcome.FAILED
                )
            else:
                assert res is not None
                raw_results[cid] = res
                outcomes[cid] = WriteOutcome.SUCCEEDED
                matched += res.matched_count
                modified += res.modified_count
                if res.upserted_id is not None:
                    upserted_ids[cid] = res.upserted_id

        if errors:
            any_unknown = any(o == WriteOutcome.UNKNOWN for o in outcomes.values())
            partial = MultiUpdateResult(
                acknowledged=not any_unknown,
                _matched_count=None if any_unknown else matched,
                _modified_count=None if any_unknown else modified,
                _upserted_id=next(iter(upserted_ids.values()), None),
                upserted_ids=upserted_ids,
                raw_results=raw_results,
                errors=errors,
                outcomes=outcomes,
                is_partial=True,
            )
            raise PartialWriteError(
                f"update_many failed on cluster(s): {', '.join(sorted(errors))}",
                errors=errors,
                outcomes=outcomes,
                partial_result=partial,
            )

        return MultiUpdateResult(
            acknowledged=True,
            _matched_count=matched,
            _modified_count=modified,
            _upserted_id=next(iter(upserted_ids.values()), None),
            upserted_ids=upserted_ids,
            raw_results=raw_results,
            outcomes=outcomes,
            is_partial=False,
        )

    def delete_one(
        self,
        filter: Mapping[str, Any],
        collation: Any = None,
        hint: Any = None,
        session: Any = None,
        let: Mapping[str, Any] | None = None,
        comment: Any = None,
    ) -> MultiDeleteResult:
        """Delete at most one matching document sequentially across clusters."""
        self.client._ensure_open()
        self._reject_session(session)
        targets = self.client.cluster_ids
        self._ensure_acknowledged_writes(targets)

        outcomes: dict[str, WriteOutcome] = dict.fromkeys(targets, WriteOutcome.UNATTEMPTED)
        raw_results: dict[str, Any] = {}

        for cid in targets:
            try:
                res = self.on(cid).delete_one(
                    filter, collation=collation, hint=hint, let=let, comment=comment
                )
                raw_results[cid] = res
                outcomes[cid] = WriteOutcome.SUCCEEDED
                if res.deleted_count > 0:
                    self.client.router.clear_cluster_full(cid)
                    return MultiDeleteResult(
                        acknowledged=res.acknowledged,
                        _deleted_count=res.deleted_count,
                        raw_results=raw_results,
                        outcomes=outcomes,
                        is_partial=False,
                    )
            except Exception as exc:
                is_ambig = _is_ambiguous_error(exc)
                outcomes[cid] = WriteOutcome.UNKNOWN if is_ambig else WriteOutcome.FAILED
                if is_ambig:
                    raise AmbiguousWriteError(
                        f"delete_one on cluster {cid!r} had an ambiguous outcome: {exc}",
                        cluster_id=cid,
                        cause=exc,
                        operation="delete_one",
                        outcomes=outcomes,
                    ) from exc
                raise PartialWriteError(
                    f"delete_one failed on cluster {cid!r}: {exc}",
                    errors={cid: exc},
                    outcomes=outcomes,
                    partial_result=MultiDeleteResult(
                        acknowledged=False,
                        _deleted_count=None,
                        raw_results=raw_results,
                        errors={cid: exc},
                        outcomes=outcomes,
                        is_partial=True,
                    ),
                ) from exc

        return MultiDeleteResult(
            acknowledged=True,
            _deleted_count=0,
            raw_results=raw_results,
            outcomes=outcomes,
            is_partial=False,
        )

    def delete_many(
        self,
        filter: Mapping[str, Any],
        collation: Any = None,
        hint: Any = None,
        session: Any = None,
        let: Mapping[str, Any] | None = None,
        comment: Any = None,
    ) -> MultiDeleteResult:
        """Delete all matching documents across all configured clusters."""
        self.client._ensure_open()
        self._reject_session(session)
        targets = self.client.cluster_ids
        self._ensure_acknowledged_writes(targets)

        def _delete_one_cluster(cid: str) -> Any:
            return self.on(cid).delete_many(
                filter, collation=collation, hint=hint, let=let, comment=comment
            )

        exec_outcomes = self.client.executor.map_clusters(
            targets,
            _delete_one_cluster,
            timeout=self.client.options.operation_timeout,
        )

        raw_results: dict[str, Any] = {}
        errors: dict[str, Exception] = {}
        outcomes: dict[str, WriteOutcome] = {}
        deleted = 0

        for cid in targets:
            res, err = exec_outcomes[cid]
            if err is not None:
                errors[cid] = err
                outcomes[cid] = (
                    WriteOutcome.UNKNOWN if _is_ambiguous_error(err) else WriteOutcome.FAILED
                )
            else:
                assert res is not None
                raw_results[cid] = res
                outcomes[cid] = WriteOutcome.SUCCEEDED
                deleted += res.deleted_count
                if res.deleted_count > 0:
                    self.client.router.clear_cluster_full(cid)

        if errors:
            any_unknown = any(o == WriteOutcome.UNKNOWN for o in outcomes.values())
            partial = MultiDeleteResult(
                acknowledged=not any_unknown,
                _deleted_count=None if any_unknown else deleted,
                raw_results=raw_results,
                errors=errors,
                outcomes=outcomes,
                is_partial=True,
            )
            raise PartialWriteError(
                f"delete_many failed on cluster(s): {', '.join(sorted(errors))}",
                errors=errors,
                outcomes=outcomes,
                partial_result=partial,
            )

        return MultiDeleteResult(
            acknowledged=True,
            _deleted_count=deleted,
            raw_results=raw_results,
            outcomes=outcomes,
            is_partial=False,
        )

    def _sequential_find_one_and(
        self,
        *,
        operation: str,
        filter: Mapping[str, Any],
        payload: Any = None,
        upsert: bool = False,
        sort: Any = None,
        kwargs: dict[str, Any],
    ) -> Any:
        self.client._ensure_open()
        self._reject_session(kwargs.get("session"))
        if sort is not None and len(self.client.cluster_ids) > 1:
            raise UnsupportedOperationError(
                f"{operation} with sort across multiple clusters cannot guarantee global sort order; "
                "use collection.on(cluster_id)."
            )

        scoped_target = self._validate_upsert_routing(filter, upsert=upsert)
        targets = (scoped_target,) if scoped_target is not None else self.client.cluster_ids
        self._ensure_acknowledged_writes(targets)

        track = self.client.options.track_source
        outcomes: dict[str, WriteOutcome] = dict.fromkeys(targets, WriteOutcome.UNATTEMPTED)

        for cid in targets:
            try:
                col = self.on(cid)
                if operation == "find_one_and_update":
                    doc = col.find_one_and_update(filter, payload, upsert=upsert, sort=sort, **kwargs)
                elif operation == "find_one_and_replace":
                    doc = col.find_one_and_replace(filter, payload, upsert=upsert, sort=sort, **kwargs)
                else:
                    doc = col.find_one_and_delete(filter, sort=sort, **kwargs)
                outcomes[cid] = WriteOutcome.SUCCEEDED
                if doc is not None:
                    return wrap_document(doc, cid, track_source=track)
            except Exception as exc:
                is_ambig = _is_ambiguous_error(exc)
                outcomes[cid] = WriteOutcome.UNKNOWN if is_ambig else WriteOutcome.FAILED
                if is_ambig:
                    raise AmbiguousWriteError(
                        f"{operation} on cluster {cid!r} had an ambiguous outcome: {exc}",
                        cluster_id=cid,
                        cause=exc,
                        operation=operation,
                        outcomes=outcomes,
                    ) from exc
                raise PartialWriteError(
                    f"{operation} failed on cluster {cid!r}: {exc}",
                    errors={cid: exc},
                    outcomes=outcomes,
                ) from exc
        return None

    def find_one_and_update(
        self,
        filter: Mapping[str, Any],
        update: Mapping[str, Any] | Sequence[Mapping[str, Any]],
        projection: Mapping[str, Any] | Iterable[str] | None = None,
        sort: Any = None,
        upsert: bool = False,
        return_document: bool = False,
        array_filters: Sequence[Mapping[str, Any]] | None = None,
        hint: Any = None,
        session: Any = None,
        let: Mapping[str, Any] | None = None,
        comment: Any = None,
        **kwargs: Any,
    ) -> Any:
        """Atomically find and update at most one document sequentially across clusters."""
        return self._sequential_find_one_and(
            operation="find_one_and_update",
            filter=filter,
            payload=update,
            upsert=upsert,
            sort=sort,
            kwargs={
                "projection": projection,
                "return_document": return_document,
                "array_filters": array_filters,
                "hint": hint,
                "session": session,
                "let": let,
                "comment": comment,
                **kwargs,
            },
        )

    def find_one_and_replace(
        self,
        filter: Mapping[str, Any],
        replacement: Mapping[str, Any],
        projection: Mapping[str, Any] | Iterable[str] | None = None,
        sort: Any = None,
        upsert: bool = False,
        return_document: bool = False,
        hint: Any = None,
        session: Any = None,
        let: Mapping[str, Any] | None = None,
        comment: Any = None,
        **kwargs: Any,
    ) -> Any:
        """Atomically find and replace at most one document sequentially across clusters."""
        return self._sequential_find_one_and(
            operation="find_one_and_replace",
            filter=filter,
            payload=replacement,
            upsert=upsert,
            sort=sort,
            kwargs={
                "projection": projection,
                "return_document": return_document,
                "hint": hint,
                "session": session,
                "let": let,
                "comment": comment,
                **kwargs,
            },
        )

    def find_one_and_delete(
        self,
        filter: Mapping[str, Any],
        projection: Mapping[str, Any] | Iterable[str] | None = None,
        sort: Any = None,
        hint: Any = None,
        session: Any = None,
        let: Mapping[str, Any] | None = None,
        comment: Any = None,
        **kwargs: Any,
    ) -> Any:
        """Atomically find and delete at most one document sequentially across clusters."""
        return self._sequential_find_one_and(
            operation="find_one_and_delete",
            filter=filter,
            sort=sort,
            kwargs={
                "projection": projection,
                "hint": hint,
                "session": session,
                "let": let,
                "comment": comment,
                **kwargs,
            },
        )

    # ------------------------------------------------------------------
    # Bulk Write, Indexes, and Aggregation
    # ------------------------------------------------------------------

    def _validate_bulk_requests(self, requests: Sequence[Any]) -> None:
        if not requests:
            raise InvalidOperation("requests must be a non-empty list")
        supported = (InsertOne, UpdateOne, UpdateMany, ReplaceOne, DeleteOne, DeleteMany)
        for idx, req in enumerate(requests):
            if not isinstance(req, supported):
                raise UnsupportedOperationError(
                    f"Unsupported bulk_write operation at index {idx}: {type(req).__name__}."
                )
            if isinstance(req, (UpdateOne, ReplaceOne, UpdateMany)):
                self._validate_upsert_routing(req._filter, upsert=bool(req._upsert))
            if (
                isinstance(req, (UpdateOne, ReplaceOne))
                and req._sort is not None
                and len(self.client.cluster_ids) > 1
            ):
                raise UnsupportedOperationError(
                    f"bulk_write {type(req).__name__} with sort at index {idx} cannot guarantee "
                    "global sort order across multiple clusters."
                )

    @staticmethod
    def _remap_bulk_error(exc: Exception, orig_indices: Sequence[int]) -> Exception:
        if isinstance(exc, BulkWriteError) and isinstance(exc.details, dict):
            details = dict(exc.details)
            remapped_errors = []
            for we in details.get("writeErrors", []):
                we_copy = dict(we)
                local_idx = we_copy.get("index")
                if isinstance(local_idx, int) and 0 <= local_idx < len(orig_indices):
                    we_copy["index"] = orig_indices[local_idx]
                remapped_errors.append(we_copy)
            details["writeErrors"] = remapped_errors
            return BulkWriteError(details)
        return exc

    def bulk_write(
        self,
        requests: Sequence[Any],
        ordered: bool = True,
        bypass_document_validation: bool | None = None,
        session: Any = None,
        comment: Any = None,
        let: Mapping[str, Any] | None = None,
    ) -> MultiBulkWriteResult:
        """Execute a batch of write operations with distributed safety guarantees."""
        self.client._ensure_open()
        self._reject_session(session)
        req_list = list(requests)
        self._validate_bulk_requests(req_list)
        self._ensure_acknowledged_writes(self.client.cluster_ids)

        inserted_count = 0
        matched_count = 0
        modified_count = 0
        deleted_count = 0
        upserted_count = 0
        upserted_ids: dict[int, Any] = {}
        cluster_results: dict[str, Any] = {}
        errors: dict[str, Exception] = {}
        outcomes: dict[str, WriteOutcome] = dict.fromkeys(
            self.client.cluster_ids, WriteOutcome.UNATTEMPTED
        )

        def _exec_single_op(orig_idx: int, op: Any) -> None:
            nonlocal inserted_count, matched_count, modified_count, deleted_count, upserted_count
            if isinstance(op, InsertOne):
                r1 = self.insert_one(
                    op._doc,
                    bypass_document_validation=bypass_document_validation,
                    comment=comment,
                )
                inserted_count += 1
                cluster_results.setdefault(r1.cluster_id, []).append(r1.raw_result)
                outcomes[r1.cluster_id] = WriteOutcome.SUCCEEDED
            elif isinstance(op, UpdateOne):
                r2 = self.update_one(
                    op._filter,
                    op._doc,
                    upsert=bool(op._upsert),
                    collation=op._collation,
                    array_filters=op._array_filters,
                    hint=op._hint,
                    sort=op._sort,
                    bypass_document_validation=bypass_document_validation,
                    let=let,
                    comment=comment,
                )
                matched_count += r2.matched_count
                modified_count += r2.modified_count
                if r2.upserted_id is not None:
                    upserted_count += 1
                    upserted_ids[orig_idx] = r2.upserted_id
                for cid, raw in r2.raw_results.items():
                    cluster_results.setdefault(cid, []).append(raw)
                    outcomes[cid] = WriteOutcome.SUCCEEDED
            elif isinstance(op, ReplaceOne):
                r3 = self.replace_one(
                    op._filter,
                    op._doc,
                    upsert=bool(op._upsert),
                    collation=op._collation,
                    hint=op._hint,
                    sort=op._sort,
                    bypass_document_validation=bypass_document_validation,
                    let=let,
                    comment=comment,
                )
                matched_count += r3.matched_count
                modified_count += r3.modified_count
                if r3.upserted_id is not None:
                    upserted_count += 1
                    upserted_ids[orig_idx] = r3.upserted_id
                for cid, raw in r3.raw_results.items():
                    cluster_results.setdefault(cid, []).append(raw)
                    outcomes[cid] = WriteOutcome.SUCCEEDED
            elif isinstance(op, DeleteOne):
                r4 = self.delete_one(
                    op._filter,
                    collation=op._collation,
                    hint=op._hint,
                    let=let,
                    comment=comment,
                )
                deleted_count += r4.deleted_count
                for cid, raw in r4.raw_results.items():
                    cluster_results.setdefault(cid, []).append(raw)
                    outcomes[cid] = WriteOutcome.SUCCEEDED
            elif isinstance(op, UpdateMany):
                r5 = self.update_many(
                    op._filter,
                    op._doc,
                    upsert=bool(op._upsert),
                    array_filters=op._array_filters,
                    collation=op._collation,
                    hint=op._hint,
                    bypass_document_validation=bypass_document_validation,
                    let=let,
                    comment=comment,
                )
                matched_count += r5.matched_count
                modified_count += r5.modified_count
                if r5.upserted_id is not None:
                    upserted_count += 1
                    upserted_ids[orig_idx] = r5.upserted_id
                for cid, raw in r5.raw_results.items():
                    cluster_results.setdefault(cid, []).append(raw)
                    outcomes[cid] = WriteOutcome.SUCCEEDED
            elif isinstance(op, DeleteMany):
                r6 = self.delete_many(
                    op._filter,
                    collation=op._collation,
                    hint=op._hint,
                    let=let,
                    comment=comment,
                )
                deleted_count += r6.deleted_count
                for cid, raw in r6.raw_results.items():
                    cluster_results.setdefault(cid, []).append(raw)
                    outcomes[cid] = WriteOutcome.SUCCEEDED

        if ordered:
            # Batch contiguous InsertOne runs targeting the same cluster; execute other ops in order.
            idx = 0
            pending_cid: str | None = None
            while idx < len(req_list):
                op = req_list[idx]
                if isinstance(op, InsertOne):
                    cid = (
                        pending_cid
                        if pending_cid is not None
                        else self.client.router.select_insert_cluster(
                            operation="bulk_write",
                            database=self._database.name,
                            collection=self._name,
                            document=op._doc,
                        )
                    )
                    pending_cid = None
                    batch_ops = [op]
                    batch_indices = [idx]
                    end = idx + 1
                    while end < len(req_list) and isinstance(req_list[end], InsertOne):
                        next_cid = self.client.router.select_insert_cluster(
                            operation="bulk_write",
                            database=self._database.name,
                            collection=self._name,
                            document=req_list[end]._doc,
                        )
                        if next_cid != cid:
                            pending_cid = next_cid
                            break
                        batch_ops.append(req_list[end])
                        batch_indices.append(end)
                        end += 1
                    try:
                        bw_res = self.on(cid).bulk_write(
                            batch_ops,
                            ordered=True,
                            bypass_document_validation=bypass_document_validation,
                            comment=comment,
                            let=let,
                        )
                        inserted_count += bw_res.inserted_count
                        cluster_results.setdefault(cid, []).append(bw_res)
                        outcomes[cid] = WriteOutcome.SUCCEEDED
                    except Exception as exc:
                        remapped = self._remap_bulk_error(exc, batch_indices)
                        is_ambig = _is_ambiguous_error(exc)
                        outcomes[cid] = WriteOutcome.UNKNOWN if is_ambig else WriteOutcome.FAILED
                        errors[cid] = remapped
                        if is_ambig:
                            raise AmbiguousWriteError(
                                f"bulk_write on cluster {cid!r} had an ambiguous outcome: {remapped}",
                                cluster_id=cid,
                                cause=remapped,
                                operation="bulk_write",
                                outcomes=outcomes,
                            ) from exc
                        partial = MultiBulkWriteResult(
                            acknowledged=True,
                            _inserted_count=inserted_count,
                            _matched_count=matched_count,
                            _modified_count=modified_count,
                            _deleted_count=deleted_count,
                            _upserted_count=upserted_count,
                            upserted_ids=upserted_ids,
                            cluster_results=cluster_results,
                            errors=errors,
                            outcomes=outcomes,
                            is_partial=True,
                        )
                        raise PartialWriteError(
                            f"Ordered bulk_write failed on cluster {cid!r}: {remapped}",
                            errors=errors,
                            outcomes=outcomes,
                            partial_result=partial,
                        ) from exc
                    idx = end
                else:
                    try:
                        _exec_single_op(idx, op)
                    except AmbiguousWriteError:
                        raise
                    except PartialWriteError as exc:
                        errors.update(exc.errors)
                        outcomes.update(exc.outcomes)
                        raise PartialWriteError(
                            f"Ordered bulk_write failed at operation index {idx}: {exc}",
                            errors=errors,
                            outcomes=outcomes,
                            partial_result=MultiBulkWriteResult(
                                acknowledged=False,
                                _inserted_count=None,
                                _matched_count=None,
                                _modified_count=None,
                                _deleted_count=None,
                                _upserted_count=None,
                                upserted_ids=upserted_ids,
                                cluster_results=cluster_results,
                                errors=errors,
                                outcomes=outcomes,
                                is_partial=True,
                            ),
                        ) from exc
                    idx += 1
        else:
            # Unordered: batch InsertOne per cluster concurrently; run other ops safely.
            insert_batches: dict[str, list[tuple[int, Any]]] = {}
            other_ops: list[tuple[int, Any]] = []
            for idx, op in enumerate(req_list):
                if isinstance(op, InsertOne):
                    cid = self.client.router.select_insert_cluster(
                        operation="bulk_write",
                        database=self._database.name,
                        collection=self._name,
                        document=op._doc,
                    )
                    insert_batches.setdefault(cid, []).append((idx, op))
                else:
                    other_ops.append((idx, op))

            if insert_batches:
                def _run_insert_batch(cid: str) -> Any:
                    ops_only = [pair[1] for pair in insert_batches[cid]]
                    return self.on(cid).bulk_write(
                        ops_only,
                        ordered=False,
                        bypass_document_validation=bypass_document_validation,
                        comment=comment,
                        let=let,
                    )

                exec_outcomes = self.client.executor.map_clusters(
                    list(insert_batches.keys()),
                    _run_insert_batch,
                    timeout=self.client.options.operation_timeout,
                )
                for cid, (res, err) in exec_outcomes.items():
                    if err is not None:
                        orig_indices = [pair[0] for pair in insert_batches[cid]]
                        remapped = self._remap_bulk_error(err, orig_indices)
                        errors[cid] = remapped
                        outcomes[cid] = (
                            WriteOutcome.UNKNOWN if _is_ambiguous_error(err) else WriteOutcome.FAILED
                        )
                    else:
                        assert res is not None
                        inserted_count += res.inserted_count
                        cluster_results.setdefault(cid, []).append(res)
                        outcomes[cid] = WriteOutcome.SUCCEEDED

            for idx, op in other_ops:
                try:
                    _exec_single_op(idx, op)
                except AmbiguousWriteError as exc:
                    errors[exc.cluster_id] = exc
                    outcomes.update(exc.outcomes)
                except PartialWriteError as exc:
                    errors.update(exc.errors)
                    outcomes.update(exc.outcomes)

            if errors:
                any_unknown = any(o == WriteOutcome.UNKNOWN for o in outcomes.values())
                partial = MultiBulkWriteResult(
                    acknowledged=not any_unknown,
                    _inserted_count=None if any_unknown else inserted_count,
                    _matched_count=None if any_unknown else matched_count,
                    _modified_count=None if any_unknown else modified_count,
                    _deleted_count=None if any_unknown else deleted_count,
                    _upserted_count=None if any_unknown else upserted_count,
                    upserted_ids=upserted_ids,
                    cluster_results=cluster_results,
                    errors=errors,
                    outcomes=outcomes,
                    is_partial=True,
                )
                raise PartialWriteError(
                    f"Unordered bulk_write failed on cluster(s): {', '.join(sorted(errors))}",
                    errors=errors,
                    outcomes=outcomes,
                    partial_result=partial,
                )

        return MultiBulkWriteResult(
            acknowledged=True,
            _inserted_count=inserted_count,
            _matched_count=matched_count,
            _modified_count=modified_count,
            _deleted_count=deleted_count,
            _upserted_count=upserted_count,
            upserted_ids=upserted_ids,
            cluster_results=cluster_results,
            errors=errors,
            outcomes=outcomes,
            is_partial=False,
        )

    def create_index(
        self,
        keys: Any,
        session: Any = None,
        comment: Any = None,
        **kwargs: Any,
    ) -> str:
        """Create an index on all configured clusters."""
        self.client._ensure_open()
        self._reject_session(session)
        targets = self.client.cluster_ids

        def _create_one(cid: str) -> str:
            return self.on(cid).create_index(keys, comment=comment, **kwargs)

        exec_outcomes = self.client.executor.map_clusters(
            targets, _create_one, timeout=self.client.options.operation_timeout
        )
        errors: dict[str, Exception] = {}
        outcomes: dict[str, WriteOutcome] = {}
        names: list[str] = []
        for cid in targets:
            res, err = exec_outcomes[cid]
            if err is not None:
                errors[cid] = err
                outcomes[cid] = WriteOutcome.FAILED
            else:
                outcomes[cid] = WriteOutcome.SUCCEEDED
                if res is not None:
                    names.append(res)
        if errors:
            raise PartialWriteError(
                f"create_index failed on cluster(s): {', '.join(sorted(errors))}",
                errors=errors,
                outcomes=outcomes,
            )
        return names[0]

    def create_indexes(
        self,
        indexes: Sequence[IndexModel],
        session: Any = None,
        comment: Any = None,
        **kwargs: Any,
    ) -> list[str]:
        """Create multiple indexes on all configured clusters."""
        self.client._ensure_open()
        self._reject_session(session)
        targets = self.client.cluster_ids

        def _create_many(cid: str) -> list[str]:
            return self.on(cid).create_indexes(indexes, comment=comment, **kwargs)

        exec_outcomes = self.client.executor.map_clusters(
            targets, _create_many, timeout=self.client.options.operation_timeout
        )
        errors: dict[str, Exception] = {}
        outcomes: dict[str, WriteOutcome] = {}
        first_names: list[str] = []
        for cid in targets:
            res, err = exec_outcomes[cid]
            if err is not None:
                errors[cid] = err
                outcomes[cid] = WriteOutcome.FAILED
            else:
                outcomes[cid] = WriteOutcome.SUCCEEDED
                if res is not None and not first_names:
                    first_names = list(res)
        if errors:
            raise PartialWriteError(
                f"create_indexes failed on cluster(s): {', '.join(sorted(errors))}",
                errors=errors,
                outcomes=outcomes,
            )
        return first_names

    def list_indexes(
        self,
        session: Any = None,
        comment: Any = None,
    ) -> list[dict[str, Any]]:
        """List deduplicated index definitions across queried clusters."""
        self.client._ensure_open()
        self._reject_session(session)
        targets = self.client.router.select_read_clusters(
            operation="list_indexes",
            database=self._database.name,
            collection=self._name,
        )

        def _list_one(cid: str) -> list[dict[str, Any]]:
            return [dict(d) for d in self.on(cid).list_indexes(comment=comment)]

        outcomes = self._run_read(targets, _list_one)
        seen_names: set[str] = set()
        result: list[dict[str, Any]] = []
        errors: dict[str, Exception] = {}
        succeeded: list[str] = []
        for cid in targets:
            res, err = outcomes[cid]
            if err is not None:
                errors[cid] = err
            else:
                succeeded.append(cid)
                for idx_doc in res:
                    name = str(idx_doc.get("name", ""))
                    if name not in seen_names:
                        seen_names.add(name)
                        result.append(dict(idx_doc))
        if errors and (self.client.options.failure_policy == "strict" or not succeeded):
            raise PartialReadError(
                f"list_indexes failed on cluster(s): {', '.join(sorted(errors))}",
                errors=errors,
                partial_results=result,
                succeeded_clusters=tuple(succeeded),
            )
        return result

    def index_information(
        self,
        session: Any = None,
        comment: Any = None,
    ) -> dict[str, Any]:
        """Return merged index information dictionary across queried clusters."""
        self.client._ensure_open()
        self._reject_session(session)
        targets = self.client.router.select_read_clusters(
            operation="index_information",
            database=self._database.name,
            collection=self._name,
        )

        def _info_one(cid: str) -> dict[str, Any]:
            return dict(self.on(cid).index_information(comment=comment))

        outcomes = self._run_read(targets, _info_one)
        merged: dict[str, Any] = {}
        errors: dict[str, Exception] = {}
        succeeded: list[str] = []
        for cid in targets:
            res, err = outcomes[cid]
            if err is not None:
                errors[cid] = err
            else:
                succeeded.append(cid)
                for k, v in res.items():
                    merged.setdefault(k, v)
        if errors and (self.client.options.failure_policy == "strict" or not succeeded):
            raise PartialReadError(
                f"index_information failed on cluster(s): {', '.join(sorted(errors))}",
                errors=errors,
                partial_results=merged,
                succeeded_clusters=tuple(succeeded),
            )
        return merged

    def drop_index(
        self,
        index_or_name: Any,
        session: Any = None,
        comment: Any = None,
        **kwargs: Any,
    ) -> None:
        """Drop an index across all configured clusters."""
        self.client._ensure_open()
        self._reject_session(session)
        targets = self.client.cluster_ids

        def _drop_one(cid: str) -> None:
            self.on(cid).drop_index(index_or_name, comment=comment, **kwargs)

        exec_outcomes = self.client.executor.map_clusters(
            targets, _drop_one, timeout=self.client.options.operation_timeout
        )
        errors: dict[str, Exception] = {}
        outcomes: dict[str, WriteOutcome] = {}
        for cid in targets:
            _, err = exec_outcomes[cid]
            if err is not None:
                errors[cid] = err
                outcomes[cid] = WriteOutcome.FAILED
            else:
                outcomes[cid] = WriteOutcome.SUCCEEDED
        if errors:
            raise PartialWriteError(
                f"drop_index failed on cluster(s): {', '.join(sorted(errors))}",
                errors=errors,
                outcomes=outcomes,
            )

    def drop_indexes(
        self,
        session: Any = None,
        comment: Any = None,
        **kwargs: Any,
    ) -> None:
        """Drop all non-``_id`` indexes across all configured clusters."""
        self.client._ensure_open()
        self._reject_session(session)
        targets = self.client.cluster_ids

        def _drop_all(cid: str) -> None:
            self.on(cid).drop_indexes(comment=comment, **kwargs)

        exec_outcomes = self.client.executor.map_clusters(
            targets, _drop_all, timeout=self.client.options.operation_timeout
        )
        errors: dict[str, Exception] = {}
        outcomes: dict[str, WriteOutcome] = {}
        for cid in targets:
            _, err = exec_outcomes[cid]
            if err is not None:
                errors[cid] = err
                outcomes[cid] = WriteOutcome.FAILED
            else:
                outcomes[cid] = WriteOutcome.SUCCEEDED
        if errors:
            raise PartialWriteError(
                f"drop_indexes failed on cluster(s): {', '.join(sorted(errors))}",
                errors=errors,
                outcomes=outcomes,
            )

    def aggregate(
        self,
        pipeline: Sequence[Mapping[str, Any]],
        session: Any = None,
        let: Mapping[str, Any] | None = None,
        comment: Any = None,
        **kwargs: Any,
    ) -> list[dict[str, Any]]:
        """Execute a validated distributed aggregation pipeline across queried clusters."""
        self.client._ensure_open()
        self._reject_session(session)
        plan = plan_aggregation(pipeline)
        targets = self.client.router.select_read_clusters(
            operation="aggregate",
            database=self._database.name,
            collection=self._name,
        )

        def _agg_one(cid: str) -> list[dict[str, Any]]:
            return list(
                self.on(cid).aggregate(plan.cluster_pipeline, let=let, comment=comment, **kwargs)
            )

        outcomes = self._run_read(targets, _agg_one)
        per_cluster_docs: list[list[dict[str, Any]]] = []
        errors: dict[str, Exception] = {}
        succeeded: list[str] = []
        for cid in targets:
            res, err = outcomes[cid]
            if err is not None:
                errors[cid] = err
            else:
                succeeded.append(cid)
                per_cluster_docs.append(res)

        reduced = reduce_aggregation_results(plan, per_cluster_docs)
        if errors and (self.client.options.failure_policy == "strict" or not succeeded):
            raise PartialReadError(
                f"aggregate failed on cluster(s): {', '.join(sorted(errors))}",
                errors=errors,
                partial_results=reduced,
                succeeded_clusters=tuple(succeeded),
            )
        return reduced

    def __repr__(self) -> str:
        return f"MultiCollection(database={self._database!r}, name={self._name!r})"

    def __eq__(self, other: object) -> bool:
        return (
            isinstance(other, MultiCollection)
            and self._database == other._database
            and self._name == other._name
        )

    def __hash__(self) -> int:
        return hash((self._database, self._name))
