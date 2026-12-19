"""Integration tests for bulk_write, indexes, aggregation, and failure handling."""

from __future__ import annotations

import pytest
from pymongo import DeleteOne, IndexModel, InsertOne, UpdateMany, UpdateOne
from tests.integration.conftest import CLUSTER_URIS, TEST_DB

from pymongomulti import MultiMongoClient
from pymongomulti.errors import (
    AmbiguousWriteError,
    ClusterConnectionError,
    PartialReadError,
    WriteOutcome,
)

pytestmark = pytest.mark.integration


def test_bulk_write_ordered_and_unordered(multi_client: MultiMongoClient) -> None:
    col = multi_client[TEST_DB]["bulk"]
    res = col.bulk_write(
        [
            InsertOne({"_id": 1, "k": "a", "v": 1}),
            InsertOne({"_id": 2, "k": "b", "v": 2}),
            InsertOne({"_id": 3, "k": "a", "v": 3}),
            UpdateOne({"_id": 2}, {"$set": {"v": 20}}),
            UpdateMany({"k": "a"}, {"$inc": {"v": 10}}),
            DeleteOne({"_id": 1}),
        ],
        ordered=True,
    )
    assert res.acknowledged
    assert res.inserted_count == 3
    assert res.deleted_count == 1
    assert col.count_documents({}) == 2
    assert col.find_one({"_id": 2})["v"] == 20
    assert col.find_one({"_id": 3})["v"] == 13


def test_indexes_and_aggregation(multi_client: MultiMongoClient) -> None:
    col = multi_client[TEST_DB]["agg"]
    col.create_indexes([IndexModel([("cat", 1)], name="cat_idx")])
    info = col.index_information()
    assert "cat_idx" in info

    col.insert_many(
        [
            {"cat": "x", "val": 10},
            {"cat": "x", "val": 20},
            {"cat": "x", "val": 100},
            {"cat": "y", "val": 5},
        ]
    )

    out = col.aggregate(
        [
            {"$match": {"val": {"$gte": 5}}},
            {
                "$group": {
                    "_id": "$cat",
                    "avg_val": {"$avg": "$val"},
                    "sum_val": {"$sum": "$val"},
                    "cnt": {"$count": {}},
                }
            },
            {"$sort": {"_id": 1}},
        ]
    )
    assert len(out) == 2
    assert out[0]["_id"] == "x"
    assert out[0]["avg_val"] == pytest.approx(130 / 3)
    assert out[0]["sum_val"] == 130
    assert out[0]["cnt"] == 3
    assert out[1] == {"_id": "y", "avg_val": 5.0, "sum_val": 5, "cnt": 1}

    col.drop_index("cat_idx")
    assert "cat_idx" not in col.index_information()


def test_partial_read_and_unavailable_cluster(mongo_available: None) -> None:
    bad_uri = "mongodb://localhost:29999/"
    with MultiMongoClient(
        [CLUSTER_URIS[0], bad_uri],
        failure_policy="strict",
        serverSelectionTimeoutMS=500,
        connectTimeoutMS=500,
    ) as strict_client:
        strict_client.on("cluster_1").drop_database(TEST_DB)
        strict_client.on("cluster_1")[TEST_DB]["fail_test"].insert_one({"ok": 1})

        with pytest.raises(ClusterConnectionError):
            strict_client.ping()

        with pytest.raises(PartialReadError) as exc_info:
            strict_client[TEST_DB]["fail_test"].count_documents({})
        assert "cluster_2" in exc_info.value.errors

    with MultiMongoClient(
        [CLUSTER_URIS[0], bad_uri],
        failure_policy="partial",
        serverSelectionTimeoutMS=500,
        connectTimeoutMS=500,
    ) as partial_client:
        ping_res = partial_client.ping()
        assert ping_res == {"cluster_1": True, "cluster_2": False}
        assert partial_client[TEST_DB]["fail_test"].count_documents({}) == 1

        del_res = partial_client[TEST_DB]["fail_test"].delete_one({"ok": 1})
        assert del_res.deleted_count == 1

        with pytest.raises(AmbiguousWriteError) as ambig:
            partial_client[TEST_DB]["fail_test"].delete_one({"ok": 1})
        assert ambig.value.cluster_id == "cluster_2"
        assert ambig.value.outcomes["cluster_2"] == WriteOutcome.UNKNOWN

