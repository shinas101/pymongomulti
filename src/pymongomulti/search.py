"""Federated Atlas Search ($search) across independent MongoDB clusters."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, Literal

from pymongo.errors import OperationFailure

from pymongomulti.document import wrap_document
from pymongomulti.errors import PartialReadError, UnsupportedOperationError
from pymongomulti.strategies.write import normalize_hash_key

RankingStrategy = Literal["rrf", "score"]


def build_atlas_search_stage(
    query_or_spec: str | Mapping[str, Any],
    *,
    index: str = "default",
    path: str | Sequence[str] | Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Build a MongoDB Atlas ``$search`` aggregation stage."""
    if isinstance(query_or_spec, Mapping):
        stage_body = dict(query_or_spec)
        stage_body.setdefault("index", index)
        return {"$search": stage_body}

    if not isinstance(query_or_spec, str) or not query_or_spec.strip():
        raise ValueError("query_or_spec must be a non-empty string or a $search mapping.")

    search_path: Any = path if path is not None else {"wildcard": "*"}
    if isinstance(search_path, Sequence) and not isinstance(search_path, str):
        search_path = list(search_path)
    return {
        "$search": {
            "index": index,
            "text": {"query": query_or_spec, "path": search_path},
        }
    }


def is_missing_search_index_error(exc: Exception) -> bool:
    """Return ``True`` if ``exc`` indicates an Atlas Search index is missing/unavailable."""
    if not isinstance(exc, OperationFailure):
        return False
    msg = str(exc).lower()
    return any(
        phrase in msg
        for phrase in ("$search", "search index", "index not found", "unrecognized pipeline stage")
    )


def fuse_search_results(
    per_cluster_docs: Mapping[str, Sequence[Mapping[str, Any]]],
    *,
    ranking: RankingStrategy = "rrf",
    rrf_k: int = 60,
    skip: int = 0,
    limit: int = 20,
    track_source: bool = True,
) -> list[Any]:
    """Fuse per-cluster Atlas Search hits using Reciprocal Rank Fusion (``rrf``) or raw ``score``.

    Note: Independent Atlas Search clusters compute BM25/IDF scores over their own
    local corpora, so raw ``score`` values are not globally calibrated. ``rrf`` is
    recommended for multi-cluster ranking.
    """
    if ranking not in ("rrf", "score"):
        raise UnsupportedOperationError(
            f"Unsupported search ranking strategy {ranking!r}; expected 'rrf' or 'score'."
        )
    if skip < 0 or limit < 0:
        raise ValueError("skip and limit must be >= 0.")

    if ranking == "score":
        all_hits: list[Any] = []
        for cid, docs in per_cluster_docs.items():
            for doc in docs:
                all_hits.append(wrap_document(dict(doc), cid, track_source=track_source))
        all_hits.sort(key=lambda d: float(d.get("_search_score", 0.0)), reverse=True)
        end = skip + limit if limit > 0 else None
        return all_hits[skip:end]

    # Reciprocal Rank Fusion: score(doc) = sum(1 / (rrf_k + rank_in_cluster))
    fused_scores: dict[bytes, float] = {}
    best_doc: dict[bytes, Any] = {}

    for cid, docs in per_cluster_docs.items():
        for rank, doc in enumerate(docs, start=1):
            key = (
                normalize_hash_key((cid, doc["_id"]))
                if "_id" in doc
                else normalize_hash_key((cid, rank))
            )
            fused_scores[key] = fused_scores.get(key, 0.0) + (1.0 / (rrf_k + rank))
            if key not in best_doc:
                wrapped = wrap_document(dict(doc), cid, track_source=track_source)
                best_doc[key] = wrapped

    ordered_keys = sorted(fused_scores.keys(), key=lambda k: fused_scores[k], reverse=True)
    end = skip + limit if limit > 0 else None
    results: list[Any] = []
    for k in ordered_keys[skip:end]:
        doc = best_doc[k]
        doc["_rrf_score"] = fused_scores[k]
        results.append(doc)
    return results


def collect_search_outcomes(
    targets: Sequence[str],
    outcomes: Mapping[str, tuple[Any, Exception | None]],
    *,
    allow_missing_index: bool,
    failure_policy: str,
) -> dict[str, list[dict[str, Any]]]:
    """Filter per-cluster search outcomes, tolerating missing indexes when configured."""
    per_cluster: dict[str, list[dict[str, Any]]] = {}
    errors: dict[str, Exception] = {}
    succeeded: list[str] = []

    for cid in targets:
        docs, err = outcomes[cid]
        if err is not None:
            if allow_missing_index and is_missing_search_index_error(err):
                continue
            errors[cid] = err
        else:
            succeeded.append(cid)
            per_cluster[cid] = list(docs or ())

    if errors and (failure_policy == "strict" or not succeeded):
        raise PartialReadError(
            f"atlas_search failed on cluster(s): {', '.join(sorted(errors))}",
            errors=errors,
            partial_results=per_cluster,
            succeeded_clusters=tuple(succeeded),
        )
    return per_cluster
