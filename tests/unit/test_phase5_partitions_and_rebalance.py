"""Unit tests for Phase 5: virtual partitions, ownership fencing, add_cluster, and rebalancing."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from pymongomulti import MultiMongoClient, PartitionOwnershipError
from pymongomulti.coordinator import DistributedCoordinator
from pymongomulti.errors import MigrationError
from pymongomulti.partitions import PartitionManager, extract_exact_shard_key, partition_for_key


def test_partition_hashing_and_exact_shard_key_extraction() -> None:
    p1 = partition_for_key("tenant_42", 4096)
    p2 = partition_for_key("tenant_42", 4096)
    assert 0 <= p1 < 4096
    assert p1 == p2
    assert extract_exact_shard_key({"_id": 123}, "_id") == (True, 123)
    assert extract_exact_shard_key({"_id": {"$eq": 123}}, "_id") == (True, 123)
    assert extract_exact_shard_key({"_id": {"$gt": 10}}, "_id") == (False, None)


def test_partition_manager_weighted_and_fenced() -> None:
    parts: dict[int, dict[str, object]] = {}
    pcol = MagicMock()
    pcol.count_documents.return_value = 0

    def _update(flt, upd, **_kw):
        pid = flt["partition_id"]
        if "$setOnInsert" in upd and pid not in parts:
            parts[pid] = dict(upd["$setOnInsert"])
        return MagicMock()

    pcol.update_one.side_effect = _update
    pcol.find.side_effect = lambda _flt: list(parts.values())

    fake_client = MagicMock()
    fake_client.get_database.return_value.__getitem__.side_effect = (
        lambda name: pcol if name == "partitions" else MagicMock()
    )
    coord = DistributedCoordinator("mongodb://localhost:27017/", client=fake_client)
    coord._initialized = True

    pm = PartitionManager(coord, num_partitions=12)
    pm.initialize_namespace("db.col", ["c1", "c2"], weights={"c1": 2.0, "c2": 1.0})
    assert len(parts) == 12
    c1_count = sum(1 for p in parts.values() if p["owner"] == "c1")
    c2_count = sum(1 for p in parts.values() if p["owner"] == "c2")
    assert c1_count > c2_count

    owner, epoch = pm.get_owner("db.col", 0)
    assert owner in ("c1", "c2")
    assert epoch == 1

    # Fenced partition raises PartitionOwnershipError
    parts[0]["state"] = "FENCED"
    pm.invalidate_cache("db.col")
    with pytest.raises(PartitionOwnershipError, match="FENCED"):
        pm.get_owner("db.col", 0)


def test_add_cluster_and_rebalance_dry_run_and_migrate_verification() -> None:
    with MultiMongoClient(
        ["mongodb://localhost:27017/", "mongodb://localhost:27018/"],
        coordinator_uri="mongodb://localhost:27020/",
        num_partitions=4,
    ) as client:
        coord = MagicMock()
        coord.acquire_lease.return_value = 1
        coord.partitions.count_documents.return_value = 4
        coord.partitions.find.return_value = [
            {"namespace": "db.col", "partition_id": 0, "owner": "cluster_1", "epoch": 1, "state": "ACTIVE"},
            {"namespace": "db.col", "partition_id": 1, "owner": "cluster_1", "epoch": 1, "state": "ACTIVE"},
            {"namespace": "db.col", "partition_id": 2, "owner": "cluster_1", "epoch": 1, "state": "ACTIVE"},
            {"namespace": "db.col", "partition_id": 3, "owner": "cluster_2", "epoch": 1, "state": "ACTIVE"},
        ]
        client._coordinator = coord
        client._partitions._coord = coord  # type: ignore[union-attr]

        client.add_cluster("cluster_3", "mongodb://localhost:27019/")
        assert "cluster_3" in client.cluster_ids

        plan = client.rebalance(namespace="db.col", strategy="balanced", dry_run=True)
        assert plan["dry_run"] is True
        assert plan["planned_moves"] >= 1

        # Verify source data is NEVER deleted if destination verification fails
        src_col = MagicMock()
        src_col.find.return_value = [{"_id": "k1"}, {"_id": "k2"}]
        dst_col = MagicMock()
        dst_col.count_documents.return_value = 0  # verification fails!

        client._clients["cluster_1"] = MagicMock(
            __getitem__=lambda _s, _n: MagicMock(__getitem__=lambda _s2, _n2: src_col)
        )
        client._clients["cluster_2"] = MagicMock(
            __getitem__=lambda _s, _n: MagicMock(__getitem__=lambda _s2, _n2: dst_col)
        )
        pid = partition_for_key("k1", 4)
        with pytest.raises(MigrationError, match="verification failed"):
            client._rebalancer.migrate_partition(  # type: ignore[union-attr]
                namespace="db.col",
                partition_id=pid,
                source="cluster_1",
                target="cluster_2",
                offline=True,
            )
        assert src_col.delete_many.call_count == 0
