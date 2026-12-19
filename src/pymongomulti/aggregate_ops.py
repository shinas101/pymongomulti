"""Coordinator-side aggregation stage executors ($lookup, $graphLookup, $facet, window, $merge, $out)."""

from __future__ import annotations

import contextlib
import copy
import os
import sqlite3
import tempfile
import uuid
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any

import bson
from pymongo.errors import DuplicateKeyError

from pymongomulti.errors import (
    AggregationMemoryLimitError,
    UnsupportedOperationError,
)
from pymongomulti.merge import bson_compare, extract_sort_key, normalize_sort_spec
from pymongomulti.strategies.write import _extract_dotted, normalize_hash_key

if TYPE_CHECKING:
    from pymongomulti.database import MultiDatabase

_MAX_BSON_SIZE = 16 * 1024 * 1024
_IN_BATCH_SIZE = 500


def _estimate_docs_bytes(docs: Sequence[Mapping[str, Any]]) -> int:
    total = 0
    for d in docs:
        try:
            total += len(bson.encode(dict(d)))
        except Exception:
            total += len(repr(d))
    return total


def enforce_memory_limit(
    docs: list[dict[str, Any]],
    *,
    memory_limit_mb: float | None,
    allow_disk_use: bool,
) -> None:
    """Enforce ``memory_limit_mb`` when ``allow_disk_use=False``."""
    if memory_limit_mb is None:
        return
    limit_bytes = int(memory_limit_mb * 1024 * 1024)
    used = _estimate_docs_bytes(docs)
    if used > limit_bytes and not allow_disk_use:
        raise AggregationMemoryLimitError(
            f"Aggregation intermediate result ({used / (1024 * 1024):.2f} MiB) exceeded "
            f"memory_limit_mb={memory_limit_mb} with allowDiskUse=False."
        )


class DiskSpillBuffer:
    """Temporary BSON-on-SQLite buffer used when ``allowDiskUse=True``."""

    def __init__(self) -> None:
        fd, path = tempfile.mkstemp(prefix="pymongomulti_agg_", suffix=".sqlite")
        os.close(fd)
        self._path = path
        self._conn = sqlite3.connect(path)
        self._conn.execute("CREATE TABLE docs (idx INTEGER PRIMARY KEY AUTOINCREMENT, raw BLOB)")

    def write_all(self, docs: Sequence[Mapping[str, Any]]) -> None:
        rows = [(bson.encode(dict(d)),) for d in docs]
        self._conn.executemany("INSERT INTO docs (raw) VALUES (?)", rows)
        self._conn.commit()

    def read_all(self) -> list[dict[str, Any]]:
        cur = self._conn.execute("SELECT raw FROM docs ORDER BY idx")
        return [bson.decode(row[0]) for row in cur]

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self._conn.close()
        with contextlib.suppress(OSError):
            os.unlink(self._path)


def _extract_lookup_keys(doc: Mapping[str, Any], field: str) -> list[Any]:
    found, val = _extract_dotted(doc, field)
    if not found:
        return [None]
    if isinstance(val, list):
        return val
    return [val]


def _batched_in_query(
    foreign_col: Any,
    foreign_field: str,
    keys: Sequence[Any],
    extra_match: Mapping[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Fetch matching foreign documents in bounded ``$in`` batches (avoids N+1 queries)."""
    unique_keys: list[Any] = []
    seen: set[bytes] = set()
    for k in keys:
        kb = normalize_hash_key(k)
        if kb not in seen:
            seen.add(kb)
            unique_keys.append(k)

    results: list[dict[str, Any]] = []
    for i in range(0, len(unique_keys), _IN_BATCH_SIZE):
        batch = unique_keys[i : i + _IN_BATCH_SIZE]
        flt: dict[str, Any] = {foreign_field: {"$in": batch}}
        if extra_match:
            flt = {"$and": [flt, dict(extra_match)]}
        results.extend(dict(d) for d in foreign_col.find(flt))
    return results


def _exec_lookup(
    docs: list[dict[str, Any]],
    spec: Mapping[str, Any],
    database: MultiDatabase,
) -> list[dict[str, Any]]:
    foreign_col = database[spec["from"]]
    local_field: str = spec["localField"]
    foreign_field: str = spec["foreignField"]
    as_field: str = spec["as"]

    all_local_keys: list[Any] = []
    for doc in docs:
        all_local_keys.extend(_extract_lookup_keys(doc, local_field))

    foreign_docs = _batched_in_query(foreign_col, foreign_field, all_local_keys)
    hash_index: dict[bytes, list[dict[str, Any]]] = {}
    for fdoc in foreign_docs:
        for fk in _extract_lookup_keys(fdoc, foreign_field):
            hash_index.setdefault(normalize_hash_key(fk), []).append(fdoc)

    out: list[dict[str, Any]] = []
    for doc in docs:
        matched: list[dict[str, Any]] = []
        seen_ids: set[bytes] = set()
        for lk in _extract_lookup_keys(doc, local_field):
            for fdoc in hash_index.get(normalize_hash_key(lk), ()):
                fid = normalize_hash_key(fdoc.get("_id")) if "_id" in fdoc else id(fdoc).to_bytes(8, "big")
                if fid not in seen_ids:
                    seen_ids.add(fid)
                    matched.append(copy.deepcopy(fdoc))
        new_doc = dict(doc)
        new_doc[as_field] = matched
        out.append(new_doc)
    return out


def _resolve_expr(doc: Mapping[str, Any], expr: Any) -> Any:
    if isinstance(expr, str) and expr.startswith("$"):
        found, val = _extract_dotted(doc, expr[1:])
        return val if found else None
    return expr


def _exec_graph_lookup(
    docs: list[dict[str, Any]],
    spec: Mapping[str, Any],
    database: MultiDatabase,
    *,
    max_visited: int = 10000,
) -> list[dict[str, Any]]:
    foreign_col = database[spec["from"]]
    connect_from: str = spec["connectFromField"]
    connect_to: str = spec["connectToField"]
    as_field: str = spec["as"]
    max_depth: int | None = spec.get("maxDepth")
    depth_field: str | None = spec.get("depthField")
    restrict: Mapping[str, Any] | None = spec.get("restrictSearchWithMatch")

    out: list[dict[str, Any]] = []
    for doc in docs:
        start_val = _resolve_expr(doc, spec["startWith"])
        frontier: list[Any] = start_val if isinstance(start_val, list) else [start_val]
        frontier = [v for v in frontier if v is not None]

        visited_ids: set[bytes] = set()
        collected: list[dict[str, Any]] = []
        depth = 0

        while frontier and (max_depth is None or depth <= max_depth):
            if len(visited_ids) >= max_visited:
                raise AggregationMemoryLimitError(
                    f"$graphLookup exceeded max_visited={max_visited} resource limit."
                )
            fetched = _batched_in_query(foreign_col, connect_to, frontier, restrict)
            next_frontier: list[Any] = []
            for fdoc in fetched:
                fid = normalize_hash_key(fdoc.get("_id")) if "_id" in fdoc else normalize_hash_key(fdoc)
                if fid in visited_ids:
                    continue
                visited_ids.add(fid)
                entry = copy.deepcopy(fdoc)
                if depth_field:
                    entry[depth_field] = depth
                collected.append(entry)
                nxt_val = _extract_lookup_keys(fdoc, connect_from)
                next_frontier.extend(v for v in nxt_val if v is not None)
            frontier = next_frontier
            depth += 1

        new_doc = dict(doc)
        new_doc[as_field] = collected
        out.append(new_doc)
    return out


def _exec_window_fields(docs: list[dict[str, Any]], spec: Mapping[str, Any]) -> list[dict[str, Any]]:
    part_expr = spec.get("partitionBy")
    sort_by = spec.get("sortBy")
    output_spec: Mapping[str, Any] = spec["output"]

    sort_spec = normalize_sort_spec(sort_by) if sort_by else None

    partitions: dict[bytes, list[dict[str, Any]]] = {}
    for doc in docs:
        pkey = normalize_hash_key(_resolve_expr(doc, part_expr)) if part_expr is not None else b"__all__"
        partitions.setdefault(pkey, []).append(dict(doc))

    result: list[dict[str, Any]] = []
    for part_docs in partitions.values():
        if sort_spec is not None:
            part_docs.sort(key=lambda d: extract_sort_key(d, sort_spec))

        n = len(part_docs)
        for idx, doc in enumerate(part_docs):
            for out_field, win_spec in output_spec.items():
                if not isinstance(win_spec, Mapping):
                    raise UnsupportedOperationError(f"Invalid window output spec for {out_field!r}.")
                op = next(iter(k for k in win_spec if k != "window"), None)
                if op is None:
                    raise UnsupportedOperationError(f"Missing window operator for {out_field!r}.")
                expr = win_spec[op]
                window_def = win_spec.get("window")
                if window_def is not None:
                    if not isinstance(window_def, Mapping) or "documents" not in window_def:
                        raise UnsupportedOperationError(
                            f"Only document-based windows are supported, got {window_def!r}."
                        )
                    lo_raw, hi_raw = window_def["documents"]
                    lo = 0 if lo_raw == "unbounded" else (idx if lo_raw == "current" else max(0, idx + int(lo_raw)))
                    hi = (n - 1) if hi_raw == "unbounded" else (idx if hi_raw == "current" else min(n - 1, idx + int(hi_raw)))
                else:
                    lo, hi = 0, n - 1

                slice_docs = part_docs[lo : hi + 1] if lo <= hi else []
                if op == "$sum":
                    doc[out_field] = sum(
                        v for v in (_resolve_expr(d, expr) for d in slice_docs) if isinstance(v, (int, float))
                    )
                elif op == "$avg":
                    vals = [
                        v for v in (_resolve_expr(d, expr) for d in slice_docs) if isinstance(v, (int, float))
                    ]
                    doc[out_field] = sum(vals) / len(vals) if vals else None
                elif op == "$min":
                    vals = [v for v in (_resolve_expr(d, expr) for d in slice_docs) if v is not None]
                    doc[out_field] = min(vals, key=_WinCmpKey) if vals else None
                elif op == "$max":
                    vals = [v for v in (_resolve_expr(d, expr) for d in slice_docs) if v is not None]
                    doc[out_field] = max(vals, key=_WinCmpKey) if vals else None
                elif op == "$count":
                    doc[out_field] = len(slice_docs)
                elif op == "$documentNumber":
                    doc[out_field] = idx + 1
                elif op in ("$rank", "$denseRank"):
                    if sort_spec is None:
                        raise UnsupportedOperationError(f"{op} requires sortBy in $setWindowFields.")
                    if idx == 0:
                        doc[out_field] = 1
                    else:
                        prev_k = extract_sort_key(part_docs[idx - 1], sort_spec)
                        cur_k = extract_sort_key(doc, sort_spec)
                        if cur_k == prev_k:
                            doc[out_field] = part_docs[idx - 1][out_field]
                        elif op == "$rank":
                            doc[out_field] = idx + 1
                        else:
                            doc[out_field] = part_docs[idx - 1][out_field] + 1
                else:
                    raise UnsupportedOperationError(f"Unsupported window accumulator {op!r}.")
            result.append(doc)
    return result


class _WinCmpKey:
    __slots__ = ("val",)

    def __init__(self, val: Any) -> None:
        self.val = val

    def __lt__(self, other: _WinCmpKey) -> bool:
        return bson_compare(self.val, other.val) < 0


def _exec_merge(
    docs: list[dict[str, Any]],
    spec: str | Mapping[str, Any],
    database: MultiDatabase,
) -> list[dict[str, Any]]:
    if isinstance(spec, str):
        target_col = database[spec]
        on_fields: tuple[str, ...] = ("_id",)
        when_matched = "merge"
        when_not_matched = "insert"
    else:
        into = spec["into"]
        if isinstance(into, Mapping):
            target_col = database.client[into["db"]][into["coll"]]
        else:
            target_col = database[into]
        on_raw = spec.get("on", "_id")
        on_fields = (on_raw,) if isinstance(on_raw, str) else tuple(on_raw)
        when_matched = spec.get("whenMatched", "merge")
        when_not_matched = spec.get("whenNotMatched", "insert")

    for doc in docs:
        flt = {k: doc.get(k) for k in on_fields}
        existing = target_col.find_one(flt)
        if existing is not None:
            if when_matched == "fail":
                raise DuplicateKeyError(f"$merge matched existing document for {flt!r}.")
            if when_matched == "keepExisting":
                continue
            target_native = target_col.on(existing.source) if existing.source else target_col
            if when_matched == "replace":
                rep = dict(doc)
                rep.pop("_id", None)
                target_native.replace_one({"_id": existing["_id"]}, rep)
            elif when_matched == "merge":
                upd = {k: v for k, v in doc.items() if k != "_id"}
                target_native.update_one({"_id": existing["_id"]}, {"$set": upd})
            else:
                raise UnsupportedOperationError(f"Unsupported $merge whenMatched={when_matched!r}.")
        else:
            if when_not_matched == "fail":
                raise UnsupportedOperationError(f"$merge whenNotMatched='fail' for {flt!r}.")
            if when_not_matched == "discard":
                continue
            if when_not_matched == "insert":
                target_col.insert_one(doc)
            else:
                raise UnsupportedOperationError(
                    f"Unsupported $merge whenNotMatched={when_not_matched!r}."
                )
    return []


def _exec_out(
    docs: list[dict[str, Any]],
    spec: str | Mapping[str, Any],
    database: MultiDatabase,
) -> list[dict[str, Any]]:
    if isinstance(spec, str):
        target_db = database
        target_name = spec
    else:
        target_db = database.client[spec["db"]] if "db" in spec else database
        target_name = spec["coll"]

    tmp_name = f"_pymongomulti_tmp_out_{uuid.uuid4().hex[:12]}"
    tmp_col = target_db[tmp_name]
    try:
        if docs:
            tmp_col.insert_many(docs, ordered=True)
        # Staged publication: drop target across clusters then copy/rename per cluster.
        target_col = target_db[target_name]
        for cid in target_db.client.cluster_ids:
            native_db = target_db.on(cid)
            if tmp_name in native_db.list_collection_names():
                native_db[tmp_name].rename(target_name, dropTarget=True)
            else:
                target_col.on(cid).drop()
    finally:
        for cid in target_db.client.cluster_ids:
            with contextlib.suppress(Exception):
                target_db.on(cid).drop_collection(tmp_name)
    return []


def execute_coordinator_stages(
    docs: list[dict[str, Any]],
    stages: Sequence[Mapping[str, Any]],
    database: MultiDatabase,
    *,
    memory_limit_mb: float | None = None,
    allow_disk_use: bool = False,
    local_pipeline_runner: Callable[[list[dict[str, Any]], Sequence[Mapping[str, Any]]], list[dict[str, Any]]] | None = None,
) -> list[dict[str, Any]]:
    """Execute coordinator-side stages sequentially over ``docs`` with memory bounds."""
    current = docs
    spill: DiskSpillBuffer | None = None
    try:
        enforce_memory_limit(current, memory_limit_mb=memory_limit_mb, allow_disk_use=allow_disk_use)
        for stage in stages:
            stage_name, stage_val = next(iter(stage.items()))
            if stage_name == "$lookup":
                current = _exec_lookup(current, stage_val, database)
            elif stage_name == "$graphLookup":
                current = _exec_graph_lookup(current, stage_val, database)
            elif stage_name == "$facet":
                facet_doc: dict[str, Any] = {}
                for branch, sub_pipeline in stage_val.items():
                    if local_pipeline_runner is not None:
                        facet_doc[branch] = local_pipeline_runner(copy.deepcopy(current), sub_pipeline)
                    else:
                        facet_doc[branch] = run_local_stages(copy.deepcopy(current), sub_pipeline)
                encoded_size = len(bson.encode(facet_doc))
                if encoded_size > _MAX_BSON_SIZE:
                    raise AggregationMemoryLimitError(
                        f"$facet output ({encoded_size} bytes) exceeds 16 MiB BSON document limit."
                    )
                current = [facet_doc]
            elif stage_name == "$setWindowFields":
                current = _exec_window_fields(current, stage_val)
            elif stage_name == "$merge":
                current = _exec_merge(current, stage_val, database)
            elif stage_name == "$out":
                current = _exec_out(current, stage_val, database)
            else:
                current = run_local_stages(current, [stage])

            if allow_disk_use and memory_limit_mb is not None:
                used = _estimate_docs_bytes(current)
                if used > int(memory_limit_mb * 1024 * 1024):
                    spill = DiskSpillBuffer()
                    spill.write_all(current)
                    current = spill.read_all()
            else:
                enforce_memory_limit(
                    current, memory_limit_mb=memory_limit_mb, allow_disk_use=allow_disk_use
                )
        return current
    finally:
        if spill is not None:
            spill.close()


def run_local_stages(
    docs: list[dict[str, Any]],
    stages: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Execute simple post-coordinator stages (``$match``, ``$project``, ``$sort``, ``$skip``, ``$limit``, ``$count``) in Python."""
    current = list(docs)
    for stage in stages:
        name, val = next(iter(stage.items()))
        if name == "$sort":
            spec = normalize_sort_spec(val)
            current.sort(key=lambda d: extract_sort_key(d, spec))
        elif name == "$skip":
            current = current[int(val) :]
        elif name == "$limit":
            lim = int(val)
            current = current[:lim] if lim > 0 else []
        elif name == "$count":
            current = [{str(val): len(current)}] if current else []
        elif name == "$match":
            current = [d for d in current if _simple_match(d, val)]
        elif name == "$project":
            current = [_simple_project(d, val) for d in current]
        elif name in ("$addFields", "$set"):
            for d in current:
                for k, v in val.items():
                    d[k] = _resolve_expr(d, v)
        elif name == "$unset":
            fields = [val] if isinstance(val, str) else list(val)
            for d in current:
                for f in fields:
                    d.pop(f, None)
        else:
            raise UnsupportedOperationError(f"Unsupported post-coordinator stage {name!r}.")
    return current


def _simple_match(doc: Mapping[str, Any], flt: Mapping[str, Any]) -> bool:
    for k, cond in flt.items():
        if k == "$and":
            return all(_simple_match(doc, c) for c in cond)
        if k == "$or":
            return any(_simple_match(doc, c) for c in cond)
        found, val = _extract_dotted(doc, k)
        if isinstance(cond, Mapping) and any(str(op).startswith("$") for op in cond):
            for op, target in cond.items():
                if op == "$eq" and (not found or bson_compare(val, target) != 0):
                    return False
                if op == "$ne" and found and bson_compare(val, target) == 0:
                    return False
                if op == "$gt" and (not found or bson_compare(val, target) <= 0):
                    return False
                if op == "$gte" and (not found or bson_compare(val, target) < 0):
                    return False
                if op == "$lt" and (not found or bson_compare(val, target) >= 0):
                    return False
                if op == "$lte" and (not found or bson_compare(val, target) > 0):
                    return False
                if op == "$in" and (not found or not any(bson_compare(val, x) == 0 for x in target)):
                    return False
        else:
            if not found or bson_compare(val, cond) != 0:
                return False
    return True


def _simple_project(doc: Mapping[str, Any], proj: Mapping[str, Any]) -> dict[str, Any]:
    non_id = [v for k, v in proj.items() if k != "_id"]
    is_inc = any(bool(v) for v in non_id) if non_id else (proj.get("_id") in (1, True))
    if is_inc:
        out: dict[str, Any] = {}
        if proj.get("_id", 1) not in (0, False) and "_id" in doc:
            out["_id"] = doc["_id"]
        for k, v in proj.items():
            if k != "_id" and v:
                if isinstance(v, str) and v.startswith("$"):
                    out[k] = _resolve_expr(doc, v)
                elif k in doc:
                    out[k] = doc[k]
        return out
    out = dict(doc)
    for k, v in proj.items():
        if v in (0, False):
            out.pop(k, None)
    return out
