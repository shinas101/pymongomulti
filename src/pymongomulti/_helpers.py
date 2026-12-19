"""Shared validation, error-handling, and result-reduction helpers for sync & async."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any

from pymongo.errors import BulkWriteError, InvalidOperation
from pymongo.operations import (
    DeleteMany,
    DeleteOne,
    InsertOne,
    ReplaceOne,
    UpdateMany,
    UpdateOne,
)

from pymongomulti.errors import (
    PartialReadError,
    PartialWriteError,
    UnsupportedOperationError,
    WriteOutcome,
    classify_write_error,
)
from pymongomulti.results import (
    MultiDeleteResult,
    MultiUpdateResult,
)
from pymongomulti.strategies.write import HashWriteStrategy, normalize_hash_key

if TYPE_CHECKING:
    from pymongomulti.router import ClusterRouter

SUPPORTED_BULK_OPS = (InsertOne, UpdateOne, UpdateMany, ReplaceOne, DeleteOne, DeleteMany)


def reject_session(session: Any) -> None:
    """Reject cross-cluster sessions with an actionable error."""
    if session is not None:
        raise UnsupportedOperationError(
            "Cross-cluster ClientSession is not supported; use collection.on(cluster_id) "
            "for single-cluster sessions or transactions."
        )


def dedup_bson_values(values: Iterable[Any]) -> list[Any]:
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


def validate_upsert_routing(
    router: ClusterRouter,
    database: str,
    collection: str,
    filter: Mapping[str, Any],
    *,
    upsert: bool,
) -> str | None:
    """Return a single target cluster ID if ``upsert=True`` has unambiguous ownership.

    Raises ``UnsupportedOperationError`` when an upsert would be ambiguous across clusters.
    """
    if not upsert:
        return None
    if len(router.cluster_ids) == 1:
        return router.cluster_ids[0]

    strategy = router.write_strategy
    if isinstance(strategy, HashWriteStrategy) and isinstance(strategy._hash_key, str):
        key = strategy._hash_key
        if key in filter and not (
            isinstance(filter[key], Mapping)
            and any(str(k).startswith("$") for k in filter[key])
        ):
            return router.select_insert_cluster(
                operation="upsert",
                database=database,
                collection=collection,
                document={key: filter[key]},
            )

    raise UnsupportedOperationError(
        "upsert=True requires explicit destination routing via collection.on(cluster_id) "
        "unless using a single cluster or deterministic hash-key equality filter."
    )


def validate_bulk_requests(
    requests: Sequence[Any],
    router: ClusterRouter,
    database: str,
    collection: str,
) -> None:
    """Validate all bulk_write operations upfront before any write executes."""
    if not requests:
        raise InvalidOperation("requests must be a non-empty list")
    for idx, req in enumerate(requests):
        if not isinstance(req, SUPPORTED_BULK_OPS):
            raise UnsupportedOperationError(
                f"Unsupported bulk_write operation at index {idx}: {type(req).__name__}."
            )
        if isinstance(req, (UpdateOne, ReplaceOne, UpdateMany)):
            validate_upsert_routing(
                router, database, collection, req._filter, upsert=bool(req._upsert)
            )
        if (
            isinstance(req, (UpdateOne, ReplaceOne))
            and req._sort is not None
            and len(router.cluster_ids) > 1
        ):
            raise UnsupportedOperationError(
                f"bulk_write {type(req).__name__} with sort at index {idx} cannot guarantee "
                "global sort order across multiple clusters."
            )


def remap_bulk_error(exc: Exception, orig_indices: Sequence[int]) -> Exception:
    """Map per-cluster ``BulkWriteError`` item indices back to original request indices."""
    if isinstance(exc, BulkWriteError) and isinstance(exc.details, dict):
        details = dict(exc.details)
        remapped = []
        for we in details.get("writeErrors", []):
            we_copy = dict(we)
            local_idx = we_copy.get("index")
            if isinstance(local_idx, int) and 0 <= local_idx < len(orig_indices):
                we_copy["index"] = orig_indices[local_idx]
            remapped.append(we_copy)
        details["writeErrors"] = remapped
        return BulkWriteError(details)
    return exc


def collect_read_results(
    operation: str,
    targets: Sequence[str],
    outcomes: Mapping[str, tuple[Any, Exception | None]],
    failure_policy: str,
) -> tuple[list[tuple[str, Any]], dict[str, Exception], list[str]]:
    """Split per-cluster read outcomes into ``(successes, errors, succeeded_ids)``."""
    successes: list[tuple[str, Any]] = []
    errors: dict[str, Exception] = {}
    succeeded: list[str] = []
    for cid in targets:
        res, err = outcomes[cid]
        if err is not None:
            errors[cid] = err
        else:
            succeeded.append(cid)
            successes.append((cid, res))
    return successes, errors, succeeded


def check_read_errors(
    operation: str,
    errors: dict[str, Exception],
    succeeded: Sequence[str],
    failure_policy: str,
    partial_results: Any,
) -> None:
    """Raise ``PartialReadError`` if ``strict`` mode or if all clusters failed."""
    if errors and (failure_policy == "strict" or not succeeded):
        raise PartialReadError(
            f"{operation} failed on cluster(s): {', '.join(sorted(errors))}",
            errors=errors,
            partial_results=partial_results,
            succeeded_clusters=tuple(succeeded),
        )


def build_update_many_result(
    operation: str,
    targets: Sequence[str],
    exec_outcomes: Mapping[str, tuple[Any, Exception | None]],
) -> MultiUpdateResult:
    """Aggregate ``update_many`` results across clusters or raise ``PartialWriteError``."""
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
            outcomes[cid] = classify_write_error(err)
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
            f"{operation} failed on cluster(s): {', '.join(sorted(errors))}",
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


def build_delete_many_result(
    operation: str,
    targets: Sequence[str],
    exec_outcomes: Mapping[str, tuple[Any, Exception | None]],
    router: ClusterRouter,
) -> MultiDeleteResult:
    """Aggregate ``delete_many`` results across clusters or raise ``PartialWriteError``."""
    raw_results: dict[str, Any] = {}
    errors: dict[str, Exception] = {}
    outcomes: dict[str, WriteOutcome] = {}
    deleted = 0

    for cid in targets:
        res, err = exec_outcomes[cid]
        if err is not None:
            errors[cid] = err
            outcomes[cid] = classify_write_error(err)
        else:
            assert res is not None
            raw_results[cid] = res
            outcomes[cid] = WriteOutcome.SUCCEEDED
            deleted += res.deleted_count
            if res.deleted_count > 0:
                router.clear_cluster_full(cid)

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
            f"{operation} failed on cluster(s): {', '.join(sorted(errors))}",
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
