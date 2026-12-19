"""Unit tests for read and write routing strategies."""

from __future__ import annotations

import concurrent.futures
from collections import Counter

import pytest
from bson import ObjectId

from pymongomulti.errors import RoutingError
from pymongomulti.router import ClusterRouter
from pymongomulti.strategies import (
    HashWriteStrategy,
    LeastUsedWriteStrategy,
    WriteContext,
    normalize_hash_key,
)


def test_round_robin_thread_safe_distribution() -> None:
    router = ClusterRouter(["c1", "c2", "c3"], write_strategy="round_robin")

    def _pick(_: int) -> str:
        return router.select_insert_cluster(
            operation="insert_one", database="db", collection="col", document={"x": 1}
        )

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        picks = list(pool.map(_pick, range(300)))

    counts = Counter(picks)
    assert counts == {"c1": 100, "c2": 100, "c3": 100}


def test_hash_routing_deterministic_across_calls() -> None:
    oid = ObjectId("65f1a2b3c4d5e6f7a8b9c0d1")
    s1 = HashWriteStrategy(hash_key="_id")
    s2 = HashWriteStrategy(hash_key="_id")
    ctx = WriteContext(
        cluster_ids=("c1", "c2", "c3"),
        primary_cluster="c1",
        operation="insert_one",
        database="db",
        collection="col",
        document={"_id": oid, "name": "test"},
    )
    assert s1.select_cluster(ctx) == s2.select_cluster(ctx)
    assert normalize_hash_key(oid) == normalize_hash_key(ObjectId("65f1a2b3c4d5e6f7a8b9c0d1"))


def test_hash_routing_missing_key_raises() -> None:
    s = HashWriteStrategy(hash_key="tenant_id")
    ctx = WriteContext(
        cluster_ids=("c1", "c2"),
        primary_cluster="c1",
        operation="insert_one",
        database="db",
        collection="col",
        document={"name": "no_tenant"},
    )
    with pytest.raises(RoutingError, match="missing"):
        s.select_cluster(ctx)


def test_least_used_routing_balances_and_tracks_stats() -> None:
    s = LeastUsedWriteStrategy(cluster_ids=("c1", "c2", "c3"))
    ctx = WriteContext(
        cluster_ids=("c1", "c2", "c3"),
        primary_cluster="c1",
        operation="insert_one",
        database="db",
        collection="col",
        document={"x": 1},
    )
    picks = [s.select_cluster(ctx) for _ in range(6)]
    assert picks == ["c1", "c2", "c3", "c1", "c2", "c3"]
    assert s.usage_stats() == {"c1": 2, "c2": 2, "c3": 2}


def test_custom_write_strategy_validates_destination() -> None:
    router = ClusterRouter(
        ["c1", "c2"],
        write_strategy=lambda doc, clusters: "invalid_cluster",
    )
    with pytest.raises(RoutingError, match="invalid cluster"):
        router.select_insert_cluster(
            operation="insert_one", database="db", collection="col", document={}
        )

