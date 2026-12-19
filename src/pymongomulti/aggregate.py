"""Distributed aggregation pipeline planner, classifier, and coordinator reducer."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import Enum
from typing import Any

from pymongomulti.errors import UnsupportedOperationError
from pymongomulti.merge import (
    SortSpec,
    bson_compare,
    extract_sort_key,
    normalize_sort_spec,
)
from pymongomulti.strategies.write import normalize_hash_key

PUSHDOWN_STAGES: frozenset[str] = frozenset(
    {
        "$match",
        "$project",
        "$addFields",
        "$set",
        "$unset",
        "$replaceRoot",
        "$replaceWith",
        "$unwind",
    }
)

COORDINATOR_STAGES: frozenset[str] = frozenset(
    {
        "$unionWith",
        "$lookup",
        "$graphLookup",
        "$facet",
        "$setWindowFields",
        "$merge",
        "$out",
    }
)

SUPPORTED_STAGES: frozenset[str] = (
    PUSHDOWN_STAGES | COORDINATOR_STAGES | frozenset({"$sort", "$skip", "$limit", "$count", "$group"})
)
SUPPORTED_ACCUMULATORS: frozenset[str] = frozenset({"$sum", "$min", "$max", "$count", "$avg"})


class ExecutionMode(str, Enum):
    """Classification of how an aggregation stage executes across clusters."""

    SERVER_PUSHDOWN = "server_pushdown"
    DISTRIBUTED_PARTIAL = "distributed_partial"
    GLOBAL_STREAMING = "global_streaming"
    GLOBAL_BLOCKING = "global_blocking"
    COORDINATED_WRITE = "coordinated_write"


@dataclass(frozen=True, slots=True)
class StagePlan:
    """Planner classification for a single pipeline stage."""

    stage_name: str
    mode: ExecutionMode
    spec: Any


@dataclass(frozen=True, slots=True)
class GroupFieldPlan:
    """How a single output field in a ``$group`` stage is accumulated and merged."""

    output_field: str
    accumulator: str
    expr: Any


@dataclass(frozen=True, slots=True)
class UnionWithPlan:
    """Validated ``$unionWith`` stage specification."""

    collection: str
    pipeline: tuple[dict[str, Any], ...] = ()


@dataclass(frozen=True, slots=True)
class AggregationPlan:
    """Validated execution plan for a distributed aggregation pipeline."""

    cluster_pipeline: list[dict[str, Any]]
    group_plan: tuple[GroupFieldPlan, ...] | None
    count_field: str | None
    post_sort: SortSpec | None
    post_skip: int
    post_limit: int
    unions: tuple[UnionWithPlan, ...] = ()
    coordinator_stages: tuple[dict[str, Any], ...] = ()
    stage_plans: tuple[StagePlan, ...] = ()
    has_blocking_stage: bool = False


def _validate_group_stage(
    spec: Mapping[str, Any],
) -> tuple[dict[str, Any], tuple[GroupFieldPlan, ...]]:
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


def _validate_coordinator_stage(stage_name: str, stage_val: Any) -> ExecutionMode:
    if stage_name == "$lookup":
        if not isinstance(stage_val, Mapping):
            raise UnsupportedOperationError("$lookup requires a mapping specification.")
        if "pipeline" in stage_val or "let" in stage_val:
            raise UnsupportedOperationError(
                "$lookup with correlated 'let'/'pipeline' is not supported across clusters; "
                "use localField/foreignField equality joins."
            )
        for req in ("from", "localField", "foreignField", "as"):
            if not isinstance(stage_val.get(req), str) or not stage_val[req]:
                raise UnsupportedOperationError(f"$lookup requires a non-empty string {req!r}.")
        return ExecutionMode.GLOBAL_BLOCKING

    if stage_name == "$graphLookup":
        if not isinstance(stage_val, Mapping):
            raise UnsupportedOperationError("$graphLookup requires a mapping specification.")
        for req in ("from", "connectFromField", "connectToField", "as"):
            if not isinstance(stage_val.get(req), str) or not stage_val[req]:
                raise UnsupportedOperationError(
                    f"$graphLookup requires a non-empty string {req!r}."
                )
        if "startWith" not in stage_val:
            raise UnsupportedOperationError("$graphLookup requires 'startWith'.")
        return ExecutionMode.GLOBAL_BLOCKING

    if stage_name == "$facet":
        if not isinstance(stage_val, Mapping) or not stage_val:
            raise UnsupportedOperationError("$facet requires a non-empty mapping of sub-pipelines.")
        for key, sub in stage_val.items():
            if not isinstance(sub, Sequence):
                raise UnsupportedOperationError(f"$facet branch {key!r} must be a pipeline list.")
            plan_aggregation(sub)
        return ExecutionMode.GLOBAL_BLOCKING

    if stage_name == "$setWindowFields":
        if not isinstance(stage_val, Mapping) or not isinstance(stage_val.get("output"), Mapping):
            raise UnsupportedOperationError("$setWindowFields requires an 'output' mapping.")
        return ExecutionMode.GLOBAL_BLOCKING

    if stage_name in ("$merge", "$out"):
        if isinstance(stage_val, str) and stage_val:
            return ExecutionMode.COORDINATED_WRITE
        if isinstance(stage_val, Mapping) and (
            isinstance(stage_val.get("into"), (str, Mapping))
            or isinstance(stage_val.get("coll"), str)
        ):
            return ExecutionMode.COORDINATED_WRITE
        raise UnsupportedOperationError(f"Invalid {stage_name} specification: {stage_val!r}.")

    return ExecutionMode.GLOBAL_STREAMING


def plan_aggregation(pipeline: Sequence[Mapping[str, Any]]) -> AggregationPlan:
    """Validate ``pipeline`` and classify stages into server pushdown vs coordinator work."""
    if not isinstance(pipeline, Sequence) or isinstance(pipeline, (str, bytes)):
        raise UnsupportedOperationError("pipeline must be a sequence of stage dictionaries.")

    cluster_pipeline: list[dict[str, Any]] = []
    coordinator_stages: list[dict[str, Any]] = []
    stage_plans: list[StagePlan] = []
    group_plan: tuple[GroupFieldPlan, ...] | None = None
    count_field: str | None = None
    post_sort: SortSpec | None = None
    post_skip = 0
    post_limit = 0
    seen_reducing_stage = False
    seen_coordinator_stage = False
    unions: list[UnionWithPlan] = []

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
            if seen_coordinator_stage:
                coordinator_stages.append({"$group": dict(stage_val)})
                stage_plans.append(
                    StagePlan(stage_name, ExecutionMode.GLOBAL_BLOCKING, stage_val)
                )
            else:
                cluster_pipeline.append({"$group": cluster_group})
                stage_plans.append(
                    StagePlan(stage_name, ExecutionMode.DISTRIBUTED_PARTIAL, stage_val)
                )
        elif stage_name == "$count":
            if seen_reducing_stage:
                raise UnsupportedOperationError(
                    "Multiple reducing stages ($group / $count) in one distributed pipeline are not supported."
                )
            if not isinstance(stage_val, str) or not stage_val:
                raise UnsupportedOperationError("$count stage requires a non-empty string field name.")
            seen_reducing_stage = True
            count_field = stage_val
            if seen_coordinator_stage:
                coordinator_stages.append({"$count": stage_val})
                stage_plans.append(
                    StagePlan(stage_name, ExecutionMode.GLOBAL_BLOCKING, stage_val)
                )
            else:
                cluster_pipeline.append({"$count": stage_val})
                stage_plans.append(
                    StagePlan(stage_name, ExecutionMode.DISTRIBUTED_PARTIAL, stage_val)
                )
        elif stage_name == "$sort":
            if not isinstance(stage_val, Mapping) or not stage_val:
                raise UnsupportedOperationError("$sort stage requires a non-empty mapping.")
            post_sort = normalize_sort_spec(stage_val)
            if seen_coordinator_stage:
                coordinator_stages.append({"$sort": dict(stage_val)})
                stage_plans.append(
                    StagePlan(stage_name, ExecutionMode.GLOBAL_BLOCKING, stage_val)
                )
            elif not seen_reducing_stage:
                cluster_pipeline.append({"$sort": dict(stage_val)})
                stage_plans.append(
                    StagePlan(stage_name, ExecutionMode.GLOBAL_STREAMING, stage_val)
                )
            else:
                stage_plans.append(
                    StagePlan(stage_name, ExecutionMode.GLOBAL_BLOCKING, stage_val)
                )
        elif stage_name == "$skip":
            if not isinstance(stage_val, int) or stage_val < 0:
                raise UnsupportedOperationError("$skip stage requires a non-negative integer.")
            if seen_coordinator_stage:
                coordinator_stages.append({"$skip": stage_val})
            else:
                post_skip += stage_val
            stage_plans.append(StagePlan(stage_name, ExecutionMode.GLOBAL_STREAMING, stage_val))
        elif stage_name == "$limit":
            if not isinstance(stage_val, int) or stage_val < 0:
                raise UnsupportedOperationError("$limit stage requires a non-negative integer.")
            if seen_coordinator_stage:
                coordinator_stages.append({"$limit": stage_val})
            else:
                post_limit = stage_val if post_limit == 0 else min(post_limit, stage_val)
            stage_plans.append(StagePlan(stage_name, ExecutionMode.GLOBAL_STREAMING, stage_val))
        elif stage_name in PUSHDOWN_STAGES:
            if seen_reducing_stage or seen_coordinator_stage:
                coordinator_stages.append({stage_name: stage_val})
                stage_plans.append(
                    StagePlan(stage_name, ExecutionMode.GLOBAL_STREAMING, stage_val)
                )
            elif post_skip > 0 or post_limit > 0:
                raise UnsupportedOperationError(
                    f"{stage_name} after $skip or $limit is not supported in distributed pipelines."
                )
            else:
                cluster_pipeline.append({stage_name: stage_val})
                stage_plans.append(
                    StagePlan(stage_name, ExecutionMode.SERVER_PUSHDOWN, stage_val)
                )
        elif stage_name == "$unionWith":
            if seen_reducing_stage:
                raise UnsupportedOperationError(
                    "$unionWith after $group or $count is not supported in distributed pipelines."
                )
            if isinstance(stage_val, str) and stage_val:
                unions.append(UnionWithPlan(collection=stage_val))
            elif isinstance(stage_val, Mapping) and isinstance(stage_val.get("coll"), str):
                sub = [dict(s) for s in stage_val.get("pipeline", ())]
                plan_aggregation(sub)
                unions.append(UnionWithPlan(collection=stage_val["coll"], pipeline=tuple(sub)))
            else:
                raise UnsupportedOperationError(f"Invalid $unionWith specification: {stage_val!r}.")
            stage_plans.append(StagePlan(stage_name, ExecutionMode.GLOBAL_STREAMING, stage_val))
        else:
            # $lookup, $graphLookup, $facet, $setWindowFields, $merge, $out
            mode = _validate_coordinator_stage(stage_name, stage_val)
            seen_coordinator_stage = True
            coordinator_stages.append({stage_name: stage_val})
            stage_plans.append(StagePlan(stage_name, mode, stage_val))

    if (
        not seen_reducing_stage
        and not seen_coordinator_stage
        and post_limit > 0
        and not unions
    ):
        cluster_pipeline.append({"$limit": post_skip + post_limit})

    has_blocking = any(
        sp.mode in (ExecutionMode.GLOBAL_BLOCKING, ExecutionMode.COORDINATED_WRITE)
        for sp in stage_plans
    )
    return AggregationPlan(
        cluster_pipeline=cluster_pipeline,
        group_plan=group_plan,
        count_field=count_field,
        post_sort=post_sort,
        post_skip=post_skip,
        post_limit=post_limit,
        unions=tuple(unions),
        coordinator_stages=tuple(coordinator_stages),
        stage_plans=tuple(stage_plans),
        has_blocking_stage=has_blocking,
    )


def explain_aggregation(
    pipeline: Sequence[Mapping[str, Any]],
    cluster_ids: Sequence[str],
    *,
    memory_limit_mb: float | None = None,
    allow_disk_use: bool = False,
) -> dict[str, Any]:
    """Return a structured distributed execution plan for ``pipeline`` without running it."""
    plan = plan_aggregation(pipeline)
    return {
        "clusters": list(cluster_ids),
        "server_pipeline": plan.cluster_pipeline,
        "coordinator_stages": list(plan.coordinator_stages),
        "unions": [u.collection for u in plan.unions],
        "stages": [
            {"stage": sp.stage_name, "mode": sp.mode.value} for sp in plan.stage_plans
        ],
        "has_blocking_stage": plan.has_blocking_stage,
        "memory_limit_mb": memory_limit_mb,
        "allowDiskUse": allow_disk_use,
    }


def reduce_aggregation_results(
    plan: AggregationPlan,
    per_cluster_docs: Sequence[Sequence[dict[str, Any]]],
) -> list[dict[str, Any]]:
    """Merge per-cluster aggregation results according to ``plan``."""
    if plan.count_field is not None and not plan.coordinator_stages:
        total = 0
        for docs in per_cluster_docs:
            for d in docs:
                total += int(d.get(plan.count_field, 0))
        results: list[dict[str, Any]] = [{plan.count_field: total}] if total > 0 else []
    elif plan.group_plan is not None and not plan.coordinator_stages:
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
                        if val is not None and (
                            out not in target
                            or target[out] is None
                            or bson_compare(val, target[out]) < 0
                        ):
                            target[out] = val
                        elif out not in target:
                            target[out] = None
                    elif acc == "$max":
                        val = doc.get(out)
                        if val is not None and (
                            out not in target
                            or target[out] is None
                            or bson_compare(val, target[out]) > 0
                        ):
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

    if plan.post_sort is not None and not plan.coordinator_stages:
        sort_spec = plan.post_sort
        results.sort(key=lambda d: extract_sort_key(d, sort_spec))

    if (plan.post_skip > 0 or plan.post_limit > 0) and not plan.coordinator_stages:
        end = plan.post_skip + plan.post_limit if plan.post_limit > 0 else None
        results = results[plan.post_skip : end]

    return results
