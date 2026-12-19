"""Unit tests for Phase 2: aggregation planner, $lookup, $graphLookup, $facet, window, spill, Atlas Search."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest
from pymongo.errors import OperationFailure

from pymongomulti import AggregationMemoryLimitError, MultiMongoClient
from pymongomulti.aggregate import ExecutionMode, explain_aggregation
from pymongomulti.aggregate_ops import DiskSpillBuffer, execute_coordinator_stages
from pymongomulti.search import collect_search_outcomes, fuse_search_results


def test_explain_aggregation_classifies_stages() -> None:
    plan = explain_aggregation(
        [
            {"$match": {"active": True}},
            {"$sort": {"_id": -1}},
            {"$lookup": {"from": "users", "localField": "uid", "foreignField": "_id", "as": "u"}},
            {"$limit": 10},
        ],
        ["cluster_1", "cluster_2"],
        memory_limit_mb=64,
        allow_disk_use=True,
    )
    assert plan["stages"] == [
        {"stage": "$match", "mode": ExecutionMode.SERVER_PUSHDOWN.value},
        {"stage": "$sort", "mode": ExecutionMode.GLOBAL_STREAMING.value},
        {"stage": "$lookup", "mode": ExecutionMode.GLOBAL_BLOCKING.value},
        {"stage": "$limit", "mode": ExecutionMode.GLOBAL_STREAMING.value},
    ]
    assert plan["has_blocking_stage"] is True
    assert plan["memory_limit_mb"] == 64


def test_batched_lookup_avoids_n_plus_1() -> None:
    with MultiMongoClient(["mongodb://localhost:27017/"]) as client:
        db = client["app"]
        foreign = MagicMock()
        foreign.find.return_value = iter(
            [
                {"_id": 10, "name": "Alice"},
                {"_id": 20, "name": "Bob"},
            ]
        )
        db.get_collection = MagicMock(return_value=foreign)  # type: ignore[method-assign]

        orders = [
            {"_id": 1, "uid": 10},
            {"_id": 2, "uid": 20},
            {"_id": 3, "uid": 10},
        ]
        out = execute_coordinator_stages(
            orders,
            [{"$lookup": {"from": "users", "localField": "uid", "foreignField": "_id", "as": "u"}}],
            db,
        )
        assert foreign.find.call_count == 1  # single batched $in query
        assert out[0]["u"][0]["name"] == "Alice"
        assert out[1]["u"][0]["name"] == "Bob"
        assert out[2]["u"][0]["name"] == "Alice"


def test_graph_lookup_prevents_cycles_and_respects_max_depth() -> None:
    with MultiMongoClient(["mongodb://localhost:27017/"]) as client:
        db = client["app"]
        nodes = {
            "A": {"_id": "A", "next": "B"},
            "B": {"_id": "B", "next": "C"},
            "C": {"_id": "C", "next": "A"},  # cycle back to A
        }
        foreign = MagicMock()
        foreign.find.side_effect = lambda flt: iter(
            [nodes[k] for k in flt["_id"]["$in"] if k in nodes]
        )
        db.get_collection = MagicMock(return_value=foreign)  # type: ignore[method-assign]

        out = execute_coordinator_stages(
            [{"_id": 1, "start": "A"}],
            [
                {
                    "$graphLookup": {
                        "from": "nodes",
                        "startWith": "$start",
                        "connectFromField": "next",
                        "connectToField": "_id",
                        "as": "chain",
                        "depthField": "depth",
                        "maxDepth": 5,
                    }
                }
            ],
            db,
        )
        assert [(n["_id"], n["depth"]) for n in out[0]["chain"]] == [("A", 0), ("B", 1), ("C", 2)]


def test_facet_and_window_fields_and_memory_limit() -> None:
    with MultiMongoClient(["mongodb://localhost:27017/"]) as client:
        db = client["app"]
        docs = [
            {"_id": 1, "dept": "eng", "sal": 100},
            {"_id": 2, "dept": "eng", "sal": 200},
            {"_id": 3, "dept": "sales", "sal": 150},
        ]
        win_out = execute_coordinator_stages(
            docs,
            [
                {
                    "$setWindowFields": {
                        "partitionBy": "$dept",
                        "sortBy": {"sal": 1},
                        "output": {
                            "running_sum": {"$sum": "$sal", "window": {"documents": ["unbounded", "current"]}},
                            "rank": {"$rank": {}},
                        },
                    }
                }
            ],
            db,
        )
        eng = [d for d in win_out if d["dept"] == "eng"]
        assert [(d["_id"], d["running_sum"], d["rank"]) for d in eng] == [
            (1, 100, 1),
            (2, 300, 2),
        ]

        facet_out = execute_coordinator_stages(
            docs,
            [
                {
                    "$facet": {
                        "top": [{"$sort": {"sal": -1}}, {"$limit": 1}],
                        "total": [{"$count": "n"}],
                    }
                }
            ],
            db,
        )
        assert facet_out[0]["top"][0]["_id"] == 2
        assert facet_out[0]["total"] == [{"n": 3}]

        with pytest.raises(AggregationMemoryLimitError):
            execute_coordinator_stages(
                docs, [], db, memory_limit_mb=0.00001, allow_disk_use=False
            )

        spill = DiskSpillBuffer()
        try:
            spill.write_all(docs)
            assert spill.read_all() == docs
        finally:
            spill.close()


def test_federated_atlas_search_rrf_and_missing_index() -> None:
    per_cluster = {
        "cluster_1": [
            {"_id": "a", "_search_score": 10.0},
            {"_id": "b", "_search_score": 5.0},
        ],
        "cluster_2": [
            {"_id": "c", "_search_score": 9.0},
        ],
    }
    fused = fuse_search_results(per_cluster, ranking="rrf", rrf_k=60, limit=3)
    assert len(fused) == 3
    assert {d.source for d in fused} == {"cluster_1", "cluster_2"}
    assert "_rrf_score" in fused[0]

    outcomes = {
        "cluster_1": ([{"_id": "a"}], None),
        "cluster_2": (None, OperationFailure("Atlas $search index not found")),
    }
    filtered = collect_search_outcomes(
        ["cluster_1", "cluster_2"], outcomes, allow_missing_index=True, failure_policy="strict"
    )
    assert list(filtered.keys()) == ["cluster_1"]
