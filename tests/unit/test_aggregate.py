"""Unit tests for distributed aggregation planning and reduction."""

from __future__ import annotations

import pytest

from pymongomulti.aggregate import plan_aggregation, reduce_aggregation_results
from pymongomulti.errors import UnsupportedOperationError


def test_aggregation_avg_reduces_sums_and_counts() -> None:
    # Cluster 1 has [10, 20] (avg 15, sum 30, count 2)
    # Cluster 2 has [100] (avg 100, sum 100, count 1)
    # True global avg is (30 + 100) / (2 + 1) = 130 / 3 = 43.333..., NOT (15 + 100) / 2 = 57.5!
    plan = plan_aggregation(
        [
            {"$match": {"status": "alive"}},
            {
                "$group": {
                    "_id": "$category",
                    "avg_score": {"$avg": "$score"},
                    "total_score": {"$sum": "$score"},
                    "min_score": {"$min": "$score"},
                    "max_score": {"$max": "$score"},
                    "n": {"$count": {}},
                }
            },
            {"$sort": {"_id": 1}},
        ]
    )
    cluster_1_docs = [
        {"_id": "sci-fi", "__avg_sum_avg_score": 30, "__avg_cnt_avg_score": 2, "total_score": 30, "min_score": 10, "max_score": 20, "n": 2}
    ]
    cluster_2_docs = [
        {"_id": "sci-fi", "__avg_sum_avg_score": 100, "__avg_cnt_avg_score": 1, "total_score": 100, "min_score": 100, "max_score": 100, "n": 1}
    ]
    reduced = reduce_aggregation_results(plan, [cluster_1_docs, cluster_2_docs])
    assert len(reduced) == 1
    row = reduced[0]
    assert row["_id"] == "sci-fi"
    assert row["avg_score"] == pytest.approx(130 / 3)
    assert row["total_score"] == 130
    assert row["min_score"] == 10
    assert row["max_score"] == 100
    assert row["n"] == 3


def test_aggregation_count_stage() -> None:
    plan = plan_aggregation([{"$match": {"ok": True}}, {"$count": "total"}])
    assert reduce_aggregation_results(plan, [[{"total": 4}], [{"total": 6}]]) == [{"total": 10}]
    assert reduce_aggregation_results(plan, [[], []]) == []


def test_aggregation_rejects_unsupported_stages_and_accumulators() -> None:
    with pytest.raises(UnsupportedOperationError, match=r"\$lookup"):
        plan_aggregation([{"$lookup": {"from": "other", "localField": "a", "foreignField": "b", "as": "c"}}])

    with pytest.raises(UnsupportedOperationError, match=r"\$out"):
        plan_aggregation([{"$out": "target"}])

    with pytest.raises(UnsupportedOperationError, match=r"\$push"):
        plan_aggregation([{"$group": {"_id": "$k", "items": {"$push": "$v"}}}])
