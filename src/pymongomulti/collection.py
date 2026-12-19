"""MultiCollection: unified synchronous collection proxy across MongoDB clusters."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from pymongo.errors import InvalidOperation
from pymongo.operations import (
    DeleteMany,
    DeleteOne,
    IndexModel,
    InsertOne,
    ReplaceOne,
    UpdateMany,
    UpdateOne,
)

from pymongomulti._helpers import (
    build_delete_many_result,
    build_update_many_result,
    check_read_errors,
    collect_read_results,
    dedup_bson_values,
    reject_session,
    remap_bulk_error,
    validate_bulk_requests,
    validate_upsert_routing,
)
from pymongomulti.aggregate import plan_aggregation, reduce_aggregation_results
from pymongomulti.document import wrap_document
from pymongomulti.errors import (
    AmbiguousWriteError,
    PartialReadError,
    PartialWriteError,
    UnsupportedOperationError,
    WriteOutcome,
    classify_write_error,
    is_ambiguous_error,
    is_quota_exceeded_error,
    raise_sequential_write_error,
)
from pymongomulti.merge import extract_sort_key, normalize_sort_spec
from pymongomulti.results import (
    MultiBulkWriteResult,
    MultiDeleteResult,
    MultiInsertManyResult,
    MultiInsertOneResult,
    MultiUpdateResult,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Mapping, Sequence

    from pymongo.collection import Collection

    from pymongomulti.client import MultiMongoClient
    from pymongomulti.cursor import MultiCursor
    from pymongomulti.database import MultiDatabase

# Preserved for internal callers/tests importing from collection.
_is_quota_exceeded_error = is_quota_exceeded_error


class MultiCollection:
    """Proxy representing a logical collection across all clusters in a ``MultiMongoClient``.

    Reads fan out according to ``read_strategy``; inserts route via ``write_strategy``
    (with automatic failover if a cluster hits its storage quota); single-document
    mutations execute sequentially in deterministic cluster order to guarantee at most
    one match/deletion globally.
    """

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

    def _ensure_acknowledged_writes(self, cluster_ids: Sequence[str]) -> None:
        for cid in cluster_ids:
            if not self.on(cid).write_concern.acknowledged:
                raise UnsupportedOperationError(
                    f"Unacknowledged write concern on cluster {cid!r} is not supported "
                    "for coordinated distributed writes."
                )

    def _run_read(
        self,
        targets: tuple[str, ...],
        fn: Callable[[str], Any],
    ) -> dict[str, tuple[Any, Exception | None]]:
        """Run ``fn(cluster_id)`` in parallel or sequentially per ``read_strategy``."""
        if self.client.router.read_strategy.is_parallel and len(targets) > 1:
            return self.client.executor.map_clusters(
                targets, fn, timeout=self.client.options.operation_timeout
            )
        outcomes: dict[str, tuple[Any, Exception | None]] = {}
        for cid in targets:
            try:
                outcomes[cid] = (fn(cid), None)
            except Exception as exc:
                outcomes[cid] = (None, exc)
        return outcomes

    def _run_all_clusters(
        self,
        operation: str,
        fn: Callable[[str], Any],
    ) -> dict[str, tuple[Any, Exception | None]]:
        """Run a cluster-wide admin/index write across all clusters and raise on any error."""
        targets = self.client.cluster_ids
        exec_outcomes = self.client.executor.map_clusters(
            targets, fn, timeout=self.client.options.operation_timeout
        )
        errors: dict[str, Exception] = {}
        outcomes: dict[str, WriteOutcome] = {}
        for cid in targets:
            _, err = exec_outcomes[cid]
            if err is not None:
                errors[cid] = err
                outcomes[cid] = classify_write_error(err)
            else:
                outcomes[cid] = WriteOutcome.SUCCEEDED
        if errors:
            raise PartialWriteError(
                f"{operation} failed on cluster(s): {', '.join(sorted(errors))}",
                errors=errors,
                outcomes=outcomes,
            )
        return exec_outcomes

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
    ) -> MultiCursor:
        """Query configured clusters lazily via ``MultiCursor``."""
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
        """Return a single matching document (wrapped with ``.source``) or ``None``."""
        self.client._ensure_open()
        reject_session(kwargs.get("session"))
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
            return self._find_one_first_match(targets, filter, track, *args, **kwargs)

        outcomes = self._run_read(targets, lambda cid: self.on(cid).find_one(filter, *args, **kwargs))
        successes, errors, succeeded = collect_read_results(
            "find_one", targets, outcomes, self.client.options.failure_policy
        )
        candidates = [
            (cid, wrap_document(doc, cid, track_source=track))
            for cid, doc in successes
            if doc is not None
        ]
        first_doc = candidates[0][1] if candidates else None
        if errors and self.client.options.failure_policy == "strict":
            raise PartialReadError(
                f"find_one failed on cluster(s): {', '.join(sorted(errors))}",
                errors=errors,
                partial_results=first_doc,
                succeeded_clusters=tuple(succeeded),
            )
        if not candidates:
            check_read_errors("find_one", errors, succeeded, self.client.options.failure_policy, None)
            return None
        if has_sort and len(candidates) > 1:
            sort_spec = normalize_sort_spec(kwargs["sort"])
            return min(candidates, key=lambda item: extract_sort_key(item[1], sort_spec))[1]
        return first_doc

    def _find_one_first_match(
        self,
        targets: tuple[str, ...],
        filter: Mapping[str, Any] | None,
        track: bool,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        errors: dict[str, Exception] = {}
        succeeded: list[str] = []
        for cid in targets:
            try:
                doc = self.on(cid).find_one(filter, *args, **kwargs)
                succeeded.append(cid)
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
        check_read_errors("find_one", errors, succeeded, self.client.options.failure_policy, None)
        return None

    def count_documents(
        self,
        filter: Mapping[str, Any],
        session: Any = None,
        comment: Any = None,
        **kwargs: Any,
    ) -> int:
        """Count matching documents across all queried clusters."""
        self.client._ensure_open()
        reject_session(session)
        targets = self.client.router.select_read_clusters(
            operation="count_documents",
            database=self._database.name,
            collection=self._name,
            filter=filter,
        )
        outcomes = self._run_read(
            targets, lambda cid: self.on(cid).count_documents(filter, comment=comment, **kwargs)
        )
        successes, errors, succeeded = collect_read_results(
            "count_documents", targets, outcomes, self.client.options.failure_policy
        )
        total = sum(int(res) for _, res in successes)
        check_read_errors(
            "count_documents", errors, succeeded, self.client.options.failure_policy, total
        )
        return total

    def estimated_document_count(self, comment: Any = None, **kwargs: Any) -> int:
        """Sum estimated document counts across all queried clusters."""
        self.client._ensure_open()
        targets = self.client.router.select_read_clusters(
            operation="estimated_document_count",
            database=self._database.name,
            collection=self._name,
        )
        outcomes = self._run_read(
            targets, lambda cid: self.on(cid).estimated_document_count(comment=comment, **kwargs)
        )
        successes, errors, succeeded = collect_read_results(
            "estimated_document_count", targets, outcomes, self.client.options.failure_policy
        )
        total = sum(int(res) for _, res in successes)
        check_read_errors(
            "estimated_document_count", errors, succeeded, self.client.options.failure_policy, total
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
        reject_session(session)
        targets = self.client.router.select_read_clusters(
            operation="distinct",
            database=self._database.name,
            collection=self._name,
            filter=filter,
        )
        outcomes = self._run_read(
            targets,
            lambda cid: self.on(cid).distinct(key, filter=filter, comment=comment, hint=hint, **kwargs),
        )
        successes, errors, succeeded = collect_read_results(
            "distinct", targets, outcomes, self.client.options.failure_policy
        )
        deduped = dedup_bson_values(v for _, vals in successes for v in vals)
        check_read_errors("distinct", errors, succeeded, self.client.options.failure_policy, deduped)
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
        """Insert a single document, automatically failing over if a cluster is full."""
        self.client._ensure_open()
        reject_session(session)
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
                if is_ambiguous_error(exc):
                    raise AmbiguousWriteError(
                        f"insert_one on cluster {target!r} had an ambiguous outcome: {exc}",
                        cluster_id=target,
                        cause=exc,
                        operation="insert_one",
                    ) from exc
                errors[target] = exc
                outcomes[target] = WriteOutcome.FAILED
                if failover and is_quota_exceeded_error(exc):
                    self.client.router.mark_cluster_full(target, cooldown=cooldown)
                    if len(attempted) < len(self.client.cluster_ids):
                        continue
                raise PartialWriteError(
                    f"insert_one failed on cluster {target!r}: {exc}",
                    errors=errors,
                    outcomes=outcomes,
                ) from exc

        raise PartialWriteError(  # pragma: no cover
            "insert_one failed on all clusters.", errors=errors, outcomes=outcomes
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
        reject_session(session)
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
            idx = 0
            while idx < len(docs):
                cid = assignments[idx]
                end = idx + 1
                while end < len(docs) and assignments[end] == cid:
                    end += 1
                try:
                    res = self.on(cid).insert_many(
                        docs[idx:end],
                        ordered=True,
                        bypass_document_validation=bypass_document_validation,
                        comment=comment,
                    )
                    for offset, inserted_id in enumerate(res.inserted_ids):
                        inserted_ids[idx + offset] = inserted_id
                    cluster_results.setdefault(cid, []).append(res)
                    outcomes[cid] = WriteOutcome.SUCCEEDED
                except Exception as exc:
                    outcomes[cid] = classify_write_error(exc)
                    errors[cid] = exc
                    partial = MultiInsertManyResult(
                        inserted_ids=inserted_ids,
                        acknowledged=outcomes[cid] != WriteOutcome.UNKNOWN,
                        cluster_results=cluster_results,
                        errors=errors,
                        outcomes=outcomes,
                        is_partial=True,
                    )
                    raise_sequential_write_error("insert_many", cid, exc, outcomes, partial)
                idx = end
        else:
            grouped: dict[str, list[tuple[int, dict[str, Any]]]] = {}
            for i, (cid, doc) in enumerate(zip(assignments, docs, strict=True)):
                grouped.setdefault(cid, []).append((i, doc))

            exec_outcomes: dict[str, tuple[Any, Exception | None]] = self.client.executor.map_clusters(
                list(grouped.keys()),
                lambda cid: self.on(cid).insert_many(
                    [item[1] for item in grouped[cid]],
                    ordered=False,
                    bypass_document_validation=bypass_document_validation,
                    comment=comment,
                ),
                timeout=self.client.options.operation_timeout,
            )
            for cid, (res, err) in exec_outcomes.items():
                if err is not None:
                    errors[cid] = err
                    outcomes[cid] = classify_write_error(err)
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
        reject_session(kwargs.get("session"))
        if sort is not None and len(self.client.cluster_ids) > 1:
            raise UnsupportedOperationError(
                f"{operation} with sort across multiple clusters cannot guarantee global sort order; "
                "use collection.on(cluster_id)."
            )

        scoped = validate_upsert_routing(
            self.client.router, self._database.name, self._name, filter, upsert=upsert
        )
        targets = (scoped,) if scoped is not None else self.client.cluster_ids
        self._ensure_acknowledged_writes(targets)

        outcomes: dict[str, WriteOutcome] = dict.fromkeys(targets, WriteOutcome.UNATTEMPTED)
        raw_results: dict[str, Any] = {}

        for cid in targets:
            try:
                col = self.on(cid)
                res = (
                    col.update_one(filter, payload, upsert=upsert, sort=sort, **kwargs)
                    if operation == "update_one"
                    else col.replace_one(filter, payload, upsert=upsert, sort=sort, **kwargs)
                )
                raw_results[cid] = res
                outcomes[cid] = WriteOutcome.SUCCEEDED
                if res.matched_count > 0 or res.upserted_id is not None:
                    upserted = {cid: res.upserted_id} if res.upserted_id is not None else {}
                    return MultiUpdateResult(
                        acknowledged=res.acknowledged,
                        _matched_count=res.matched_count,
                        _modified_count=res.modified_count,
                        _upserted_id=res.upserted_id,
                        upserted_ids=upserted,
                        raw_results=raw_results,
                        outcomes=outcomes,
                        is_partial=False,
                    )
            except Exception as exc:
                partial = MultiUpdateResult(
                    acknowledged=False,
                    _matched_count=None,
                    _modified_count=None,
                    raw_results=raw_results,
                    errors={cid: exc},
                    outcomes=outcomes,
                    is_partial=True,
                )
                raise_sequential_write_error(operation, cid, exc, outcomes, partial)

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
        reject_session(session)
        scoped = validate_upsert_routing(
            self.client.router, self._database.name, self._name, filter, upsert=upsert
        )
        targets = (scoped,) if scoped is not None else self.client.cluster_ids
        self._ensure_acknowledged_writes(targets)

        exec_outcomes = self.client.executor.map_clusters(
            targets,
            lambda cid: self.on(cid).update_many(
                filter,
                update,
                upsert=upsert,
                array_filters=array_filters,
                bypass_document_validation=bypass_document_validation,
                collation=collation,
                hint=hint,
                let=let,
                comment=comment,
            ),
            timeout=self.client.options.operation_timeout,
        )
        return build_update_many_result("update_many", targets, exec_outcomes)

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
        reject_session(session)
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
                partial = MultiDeleteResult(
                    acknowledged=False,
                    _deleted_count=None,
                    raw_results=raw_results,
                    errors={cid: exc},
                    outcomes=outcomes,
                    is_partial=True,
                )
                raise_sequential_write_error("delete_one", cid, exc, outcomes, partial)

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
        reject_session(session)
        targets = self.client.cluster_ids
        self._ensure_acknowledged_writes(targets)

        exec_outcomes = self.client.executor.map_clusters(
            targets,
            lambda cid: self.on(cid).delete_many(
                filter, collation=collation, hint=hint, let=let, comment=comment
            ),
            timeout=self.client.options.operation_timeout,
        )
        return build_delete_many_result("delete_many", targets, exec_outcomes, self.client.router)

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
        reject_session(kwargs.get("session"))
        if sort is not None and len(self.client.cluster_ids) > 1:
            raise UnsupportedOperationError(
                f"{operation} with sort across multiple clusters cannot guarantee global sort order; "
                "use collection.on(cluster_id)."
            )

        scoped = validate_upsert_routing(
            self.client.router, self._database.name, self._name, filter, upsert=upsert
        )
        targets = (scoped,) if scoped is not None else self.client.cluster_ids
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
                raise_sequential_write_error(operation, cid, exc, outcomes)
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
        validate_bulk_requests(requests, self.client.router, self._database.name, self._name)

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
        reject_session(session)
        req_list = list(requests)
        self._validate_bulk_requests(req_list)
        self._ensure_acknowledged_writes(self.client.cluster_ids)

        counts = {"inserted": 0, "matched": 0, "modified": 0, "deleted": 0, "upserted": 0}
        upserted_ids: dict[int, Any] = {}
        cluster_results: dict[str, Any] = {}
        errors: dict[str, Exception] = {}
        outcomes: dict[str, WriteOutcome] = dict.fromkeys(
            self.client.cluster_ids, WriteOutcome.UNATTEMPTED
        )

        def _exec_single_op(orig_idx: int, op: Any) -> None:
            if isinstance(op, InsertOne):
                r1 = self.insert_one(
                    op._doc, bypass_document_validation=bypass_document_validation, comment=comment
                )
                counts["inserted"] += 1
                cluster_results.setdefault(r1.cluster_id, []).append(r1.raw_result)
                outcomes[r1.cluster_id] = WriteOutcome.SUCCEEDED
            elif isinstance(op, UpdateOne):
                r = self.update_one(
                    op._filter, op._doc, upsert=bool(op._upsert), collation=op._collation,
                    array_filters=op._array_filters, hint=op._hint, sort=op._sort,
                    bypass_document_validation=bypass_document_validation, let=let, comment=comment,
                )
                counts["matched"] += r.matched_count
                counts["modified"] += r.modified_count
                if r.upserted_id is not None:
                    counts["upserted"] += 1
                    upserted_ids[orig_idx] = r.upserted_id
                for cid, raw in r.raw_results.items():
                    cluster_results.setdefault(cid, []).append(raw)
                    outcomes[cid] = WriteOutcome.SUCCEEDED
            elif isinstance(op, ReplaceOne):
                r = self.replace_one(
                    op._filter, op._doc, upsert=bool(op._upsert), collation=op._collation,
                    hint=op._hint, sort=op._sort,
                    bypass_document_validation=bypass_document_validation, let=let, comment=comment,
                )
                counts["matched"] += r.matched_count
                counts["modified"] += r.modified_count
                if r.upserted_id is not None:
                    counts["upserted"] += 1
                    upserted_ids[orig_idx] = r.upserted_id
                for cid, raw in r.raw_results.items():
                    cluster_results.setdefault(cid, []).append(raw)
                    outcomes[cid] = WriteOutcome.SUCCEEDED
            elif isinstance(op, DeleteOne):
                r_del = self.delete_one(
                    op._filter, collation=op._collation, hint=op._hint, let=let, comment=comment
                )
                counts["deleted"] += r_del.deleted_count
                for cid, raw in r_del.raw_results.items():
                    cluster_results.setdefault(cid, []).append(raw)
                    outcomes[cid] = WriteOutcome.SUCCEEDED
            elif isinstance(op, UpdateMany):
                r = self.update_many(
                    op._filter, op._doc, upsert=bool(op._upsert), array_filters=op._array_filters,
                    collation=op._collation, hint=op._hint,
                    bypass_document_validation=bypass_document_validation, let=let, comment=comment,
                )
                counts["matched"] += r.matched_count
                counts["modified"] += r.modified_count
                if r.upserted_id is not None:
                    counts["upserted"] += 1
                    upserted_ids[orig_idx] = r.upserted_id
                for cid, raw in r.raw_results.items():
                    cluster_results.setdefault(cid, []).append(raw)
                    outcomes[cid] = WriteOutcome.SUCCEEDED
            elif isinstance(op, DeleteMany):
                r_del = self.delete_many(
                    op._filter, collation=op._collation, hint=op._hint, let=let, comment=comment
                )
                counts["deleted"] += r_del.deleted_count
                for cid, raw in r_del.raw_results.items():
                    cluster_results.setdefault(cid, []).append(raw)
                    outcomes[cid] = WriteOutcome.SUCCEEDED

        if ordered:
            idx = 0
            pending_cid: str | None = None
            while idx < len(req_list):
                op = req_list[idx]
                if isinstance(op, InsertOne):
                    cid = pending_cid or self.client.router.select_insert_cluster(
                        operation="bulk_write", database=self._database.name,
                        collection=self._name, document=op._doc,
                    )
                    pending_cid = None
                    batch_ops = [op]
                    batch_indices = [idx]
                    end = idx + 1
                    while end < len(req_list) and isinstance(req_list[end], InsertOne):
                        next_cid = self.client.router.select_insert_cluster(
                            operation="bulk_write", database=self._database.name,
                            collection=self._name, document=req_list[end]._doc,
                        )
                        if next_cid != cid:
                            pending_cid = next_cid
                            break
                        batch_ops.append(req_list[end])
                        batch_indices.append(end)
                        end += 1
                    try:
                        bw_res = self.on(cid).bulk_write(
                            batch_ops, ordered=True,
                            bypass_document_validation=bypass_document_validation,
                            comment=comment, let=let,
                        )
                        counts["inserted"] += bw_res.inserted_count
                        cluster_results.setdefault(cid, []).append(bw_res)
                        outcomes[cid] = WriteOutcome.SUCCEEDED
                    except Exception as exc:
                        remapped = remap_bulk_error(exc, batch_indices)
                        partial = MultiBulkWriteResult(
                            acknowledged=not is_ambiguous_error(exc),
                            _inserted_count=counts["inserted"],
                            _matched_count=counts["matched"],
                            _modified_count=counts["modified"],
                            _deleted_count=counts["deleted"],
                            _upserted_count=counts["upserted"],
                            upserted_ids=upserted_ids,
                            cluster_results=cluster_results,
                            errors={cid: remapped},
                            outcomes=outcomes,
                            is_partial=True,
                        )
                        raise_sequential_write_error("bulk_write", cid, remapped, outcomes, partial)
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
                                _inserted_count=None, _matched_count=None, _modified_count=None,
                                _deleted_count=None, _upserted_count=None,
                                upserted_ids=upserted_ids, cluster_results=cluster_results,
                                errors=errors, outcomes=outcomes, is_partial=True,
                            ),
                        ) from exc
                    idx += 1
        else:
            insert_batches: dict[str, list[tuple[int, Any]]] = {}
            other_ops: list[tuple[int, Any]] = []
            for idx, op in enumerate(req_list):
                if isinstance(op, InsertOne):
                    cid = self.client.router.select_insert_cluster(
                        operation="bulk_write", database=self._database.name,
                        collection=self._name, document=op._doc,
                    )
                    insert_batches.setdefault(cid, []).append((idx, op))
                else:
                    other_ops.append((idx, op))

            if insert_batches:
                exec_outcomes = self.client.executor.map_clusters(
                    list(insert_batches.keys()),
                    lambda cid: self.on(cid).bulk_write(
                        [p[1] for p in insert_batches[cid]], ordered=False,
                        bypass_document_validation=bypass_document_validation,
                        comment=comment, let=let,
                    ),
                    timeout=self.client.options.operation_timeout,
                )
                for cid, (res, err) in exec_outcomes.items():
                    if err is not None:
                        errors[cid] = remap_bulk_error(err, [p[0] for p in insert_batches[cid]])
                        outcomes[cid] = classify_write_error(err)
                    else:
                        assert res is not None
                        counts["inserted"] += res.inserted_count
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
                    _inserted_count=None if any_unknown else counts["inserted"],
                    _matched_count=None if any_unknown else counts["matched"],
                    _modified_count=None if any_unknown else counts["modified"],
                    _deleted_count=None if any_unknown else counts["deleted"],
                    _upserted_count=None if any_unknown else counts["upserted"],
                    upserted_ids=upserted_ids, cluster_results=cluster_results,
                    errors=errors, outcomes=outcomes, is_partial=True,
                )
                raise PartialWriteError(
                    f"Unordered bulk_write failed on cluster(s): {', '.join(sorted(errors))}",
                    errors=errors, outcomes=outcomes, partial_result=partial,
                )

        return MultiBulkWriteResult(
            acknowledged=True,
            _inserted_count=counts["inserted"],
            _matched_count=counts["matched"],
            _modified_count=counts["modified"],
            _deleted_count=counts["deleted"],
            _upserted_count=counts["upserted"],
            upserted_ids=upserted_ids, cluster_results=cluster_results,
            errors=errors, outcomes=outcomes, is_partial=False,
        )

    def create_index(self, keys: Any, session: Any = None, comment: Any = None, **kwargs: Any) -> str:
        """Create an index on all configured clusters."""
        self.client._ensure_open()
        reject_session(session)
        res = self._run_all_clusters(
            "create_index", lambda cid: self.on(cid).create_index(keys, comment=comment, **kwargs)
        )
        return str(res[self.client.cluster_ids[0]][0])

    def create_indexes(
        self, indexes: Sequence[IndexModel], session: Any = None, comment: Any = None, **kwargs: Any
    ) -> list[str]:
        """Create multiple indexes on all configured clusters."""
        self.client._ensure_open()
        reject_session(session)
        res = self._run_all_clusters(
            "create_indexes",
            lambda cid: self.on(cid).create_indexes(indexes, comment=comment, **kwargs),
        )
        return list(res[self.client.cluster_ids[0]][0] or [])

    def list_indexes(self, session: Any = None, comment: Any = None) -> list[dict[str, Any]]:
        """List deduplicated index definitions across queried clusters."""
        self.client._ensure_open()
        reject_session(session)
        targets = self.client.router.select_read_clusters(
            operation="list_indexes", database=self._database.name, collection=self._name
        )
        outcomes = self._run_read(
            targets, lambda cid: [dict(d) for d in self.on(cid).list_indexes(comment=comment)]
        )
        successes, errors, succeeded = collect_read_results(
            "list_indexes", targets, outcomes, self.client.options.failure_policy
        )
        seen: set[str] = set()
        result: list[dict[str, Any]] = []
        for _, docs in successes:
            for doc in docs:
                name = str(doc.get("name", ""))
                if name not in seen:
                    seen.add(name)
                    result.append(doc)
        check_read_errors(
            "list_indexes", errors, succeeded, self.client.options.failure_policy, result
        )
        return result

    def index_information(self, session: Any = None, comment: Any = None) -> dict[str, Any]:
        """Return merged index information dictionary across queried clusters."""
        self.client._ensure_open()
        reject_session(session)
        targets = self.client.router.select_read_clusters(
            operation="index_information", database=self._database.name, collection=self._name
        )
        outcomes = self._run_read(
            targets, lambda cid: dict(self.on(cid).index_information(comment=comment))
        )
        successes, errors, succeeded = collect_read_results(
            "index_information", targets, outcomes, self.client.options.failure_policy
        )
        merged: dict[str, Any] = {}
        for _, info in successes:
            for k, v in info.items():
                merged.setdefault(k, v)
        check_read_errors(
            "index_information", errors, succeeded, self.client.options.failure_policy, merged
        )
        return merged

    def drop_index(
        self, index_or_name: Any, session: Any = None, comment: Any = None, **kwargs: Any
    ) -> None:
        """Drop an index across all configured clusters."""
        self.client._ensure_open()
        reject_session(session)
        self._run_all_clusters(
            "drop_index",
            lambda cid: self.on(cid).drop_index(index_or_name, comment=comment, **kwargs),
        )

    def drop_indexes(self, session: Any = None, comment: Any = None, **kwargs: Any) -> None:
        """Drop all non-``_id`` indexes across all configured clusters."""
        self.client._ensure_open()
        reject_session(session)
        self._run_all_clusters(
            "drop_indexes", lambda cid: self.on(cid).drop_indexes(comment=comment, **kwargs)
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
        reject_session(session)
        plan = plan_aggregation(pipeline)
        targets = self.client.router.select_read_clusters(
            operation="aggregate", database=self._database.name, collection=self._name
        )
        outcomes = self._run_read(
            targets,
            lambda cid: list(
                self.on(cid).aggregate(plan.cluster_pipeline, let=let, comment=comment, **kwargs)
            ),
        )
        successes, errors, succeeded = collect_read_results(
            "aggregate", targets, outcomes, self.client.options.failure_policy
        )
        reduced = reduce_aggregation_results(plan, [docs for _, docs in successes])
        check_read_errors("aggregate", errors, succeeded, self.client.options.failure_policy, reduced)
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
