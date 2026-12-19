"""Conservative distributed aggregation pipeline validation and reduction."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from pymongomulti.errors import UnsupportedOperationError
from pymongomulti.merge import (
    SortSpec,
    bson_compare,
    extract_sort_key,
    normalize_sort_spec,
)
from pymongomulti.strategies.write import normalize_hash_key

SUPPORTED_STAGES: frozenset[str] = frozenset(
    {"$match", "$project", "$sort", "$skip", "$limit", "$count", "$group"}
)
SUPPORTED_ACCUMULATORS: frozenset[str] = frozenset({"$sum", "$min", "$max", "$count", "$avg"})


@dataclass(frozen=True, slots=True)
class GroupFieldPlan:
    """How a single output field in a ``$group`` stage is accumulated and merged."""

    output_field: str
    accumulator: str
    expr: Any


@dataclass(frozen=True, slots=True)
class AggregationPlan:
    """Validated execution plan for a distributed aggregation pipeline."""

    cluster_pipeline: list[dict[str, Any]]
    group_plan: tuple[GroupFieldPlan, ...] | None
    count_field: str | None
    post_sort: SortSpec | None
    post_skip: int
    post_limit: int


def _validate_group_stage(spec: Mapping[str, Any]) -> tuple[dict[str, Any], tuple[GroupFieldPlan, ...]]:
    if "_id" not in spec:
        raise UnsupportedOperationError("$group stage must specify '_id'.")
    cluster_group: dict[str, Any] = {"_id": spec["_id"]}
    plans: list[GroupFieldPlan] = []

    for out_field, acc_spec in spec.items():
        if out_field == "_id":
            continue
        if not isinstance(acc_spec, Mapping) or len(acc_spec) != 1:
            raise UnsupportedOperationError(
                f"Unsupported $group accumulator specification for {out_field!r}: {acc_spec!r}."
            )
        acc_op, acc_expr = next(iter(acc_spec.items()))
        if acc_op not in SUPPORTED_ACCUMULATORS:
            raise UnsupportedOperationError(
                f"Unsupported $group accumulator {acc_op!r}; "
                f"supported accumulators are {sorted(SUPPORTED_ACCUMULATORS)}."
            )
        plans.append(GroupFieldPlan(output_field=out_field, accumulator=acc_op, expr=acc_expr))
        if acc_op == "$avg":
            cluster_group[f"__avg_sum_{out_field}"] = {"$sum": acc_expr}
            cluster_group[f"__avg_cnt_{out_field}"] = {
                "$sum": {"$cond": [{"$isNumber": acc_expr}, 1, 0]}
            }
        elif acc_op == "$count":
            cluster_group[out_field] = {"$sum": 1}
        else:
            cluster_group[out_field] = {acc_op: acc_expr}

    return cluster_group, tuple(plans)


def plan_aggregation(pipeline: Sequence[Mapping[str, Any]]) -> AggregationPlan:
    """Validate ``pipeline`` and split it into per-cluster stages and coordinator reduction."""
    if not isinstance(pipeline, Sequence) or isinstance(pipeline, (str, bytes)):
        raise UnsupportedOperationError("pipeline must be a sequence of stage dictionaries.")

    cluster_pipeline: list[dict[str, Any]] = []
    group_plan: tuple[GroupFieldPlan, ...] | None = None
    count_field: str | None = None
    post_sort: SortSpec | None = None
    post_skip = 0
    post_limit = 0
    seen_reducing_stage = False

    for stage in pipeline:
        if not isinstance(stage, Mapping) or len(stage) != 1:
            raise UnsupportedOperationError(
                f"Each aggregation stage must be a single-key dict, got {stage!r}."
            )
        stage_name, stage_val = next(iter(stage.items()))
        if stage_name not in SUPPORTED_STAGES:
            raise UnsupportedOperationError(
                f"Aggregation stage {stage_name!r} is not supported across clusters; "
                "use collection.on(cluster_id).aggregate(...) for single-cluster pipelines."
            )

        if stage_name == "$group":
            if seen_reducing_stage:
                raise UnsupportedOperationError(
                    "Multiple reducing stages ($group / $count) in one distributed pipeline are not supported."
                )
            seen_reducing_stage = True
            cluster_group, group_plan = _validate_group_stage(stage_val)
            cluster_pipeline.append({"$group": cluster_group})
        elif stage_name == "$count":
            if seen_reducing_stage:
                raise UnsupportedOperationError(
                    "Multiple reducing stages ($group / $count) in one distributed pipeline are not supported."
                )
            if not isinstance(stage_val, str) or not stage_val:
                raise UnsupportedOperationError("$count stage requires a non-empty string field name.")
            seen_reducing_stage = True
            count_field = stage_val
            cluster_pipeline.append({"$count": stage_val})
        elif stage_name == "$sort":
            if not isinstance(stage_val, Mapping) or not stage_val:
                raise UnsupportedOperationError("$sort stage requires a non-empty mapping.")
            post_sort = normalize_sort_spec(stage_val)
            if not seen_reducing_stage:
                cluster_pipeline.append({"$sort": dict(stage_val)})
        elif stage_name == "$skip":
            if not isinstance(stage_val, int) or stage_val < 0:
                raise UnsupportedOperationError("$skip stage requires a non-negative integer.")
            post_skip += stage_val
        elif stage_name == "$limit":
            if not isinstance(stage_val, int) or stage_val < 0:
                raise UnsupportedOperationError("$limit stage requires a non-negative integer.")
            post_limit = stage_val if post_limit == 0 else min(post_limit, stage_val)
        elif stage_name in ("$match", "$project"):
            if seen_reducing_stage:
                raise UnsupportedOperationError(
                    f"{stage_name} after $group or $count is not supported in distributed pipelines."
                )
            if post_skip > 0 or post_limit > 0:
                raise UnsupportedOperationError(
                    f"{stage_name} after $skip or $limit is not supported in distributed pipelines."
                )
            cluster_pipeline.append({stage_name: stage_val})

    if not seen_reducing_stage and post_limit > 0:
        cluster_pipeline.append({"$limit": post_skip + post_limit})

    return AggregationPlan(
        cluster_pipeline=cluster_pipeline,
        group_plan=group_plan,
        count_field=count_field,
        post_sort=post_sort,
        post_skip=post_skip,
        post_limit=post_limit,
    )


def reduce_aggregation_results(
    plan: AggregationPlan,
    per_cluster_docs: Sequence[Sequence[dict[str, Any]]],
) -> list[dict[str, Any]]:
    """Merge per-cluster aggregation results according to ``plan``."""
    if plan.count_field is not None:
        total = 0
        for docs in per_cluster_docs:
            for d in docs:
                total += int(d.get(plan.count_field, 0))
        results: list[dict[str, Any]] = [{plan.count_field: total}] if total > 0 else []
    elif plan.group_plan is not None:
        merged_groups: dict[bytes, dict[str, Any]] = {}
        avg_state: dict[bytes, dict[str, list[float | int]]] = {}

        for docs in per_cluster_docs:
            for doc in docs:
                group_id = doc.get("_id")
                key_bytes = normalize_hash_key(group_id)
                if key_bytes not in merged_groups:
                    merged_groups[key_bytes] = {"_id": group_id}
                    avg_state[key_bytes] = {}

                target = merged_groups[key_bytes]
                for field_plan in plan.group_plan:
                    out = field_plan.output_field
                    acc = field_plan.accumulator
                    if acc == "$avg":
                        s_val = doc.get(f"__avg_sum_{out}", 0)
                        c_val = doc.get(f"__avg_cnt_{out}", 0)
                        pair = avg_state[key_bytes].setdefault(out, [0, 0])
                        pair[0] += s_val
                        pair[1] += c_val
                    elif acc in ("$sum", "$count"):
                        target[out] = target.get(out, 0) + doc.get(out, 0)
                    elif acc == "$min":
                        val = doc.get(out)
                        if val is not None and (out not in target or target[out] is None or bson_compare(val, target[out]) < 0):
                            target[out] = val
                        elif out not in target:
                            target[out] = None
                    elif acc == "$max":
                        val = doc.get(out)
                        if val is not None and (out not in target or target[out] is None or bson_compare(val, target[out]) > 0):
                            target[out] = val
                        elif out not in target:
                            target[out] = None

        results = []
        for key_bytes, doc in merged_groups.items():
            for field_plan in plan.group_plan:
                if field_plan.accumulator == "$avg":
                    total_sum, total_cnt = avg_state[key_bytes].get(field_plan.output_field, [0, 0])
                    doc[field_plan.output_field] = (
                        total_sum / total_cnt if total_cnt > 0 else None
                    )
            results.append(doc)
    else:
        results = [doc for docs in per_cluster_docs for doc in docs]

    if plan.post_sort is not None:
        sort_spec = plan.post_sort
        results.sort(key=lambda d: extract_sort_key(d, sort_spec))

    if plan.post_skip > 0 or plan.post_limit > 0:
        end = plan.post_skip + plan.post_limit if plan.post_limit > 0 else None
        results = results[plan.post_skip : end]

    return results
