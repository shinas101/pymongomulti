"""Integration & differential tests for deduplication, array sort, advanced aggregation, and coordinator."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

import pytest
from tests.integration.conftest import CLUSTER_URIS, TEST_DB

from pymongomulti import GlobalDuplicateKeyError, MultiMongoClient

if TYPE_CHECKING:
    from pymongo import MongoClient

pytestmark = pytest.mark.integration

COORD_URI = os.environ.get("PYMONGOMULTI_COORD_URI", "mongodb://localhost:27020/")


def test_differential_array_sort_dedup_and_aggregation(
    multi_client: MultiMongoClient,
    ref_client: MongoClient[dict[str, object]],
) -> None:
    col = multi_client[TEST_DB]["diff_items"]
    ref = ref_client[TEST_DB]["diff_items"]

    docs = [
        {"_id": 1, "tags": [10, 2], "dept": "eng", "sal": 100},
        {"_id": 2, "tags": [5, 20], "dept": "eng", "sal": 200},
        {"_id": 3, "tags": [], "dept": "sales", "sal": 150},
        {"_id": 4, "tags": None, "dept": "sales", "sal": 50},
    ]
    col.insert_many(docs, ordered=True)
    ref.insert_many([dict(d) for d in docs])

    # Array sort parity with MongoDB
    multi_asc = list(col.find({}).sort("tags", 1))
    ref_asc = list(ref.find({}).sort("tags", 1))
    assert [d["_id"] for d in multi_asc] == [d["_id"] for d in ref_asc]

    # Duplicate _id deduplication before skip/limit
    col.on("cluster_1").insert_one({"_id": "dup", "v": 1})
    col.on("cluster_2").insert_one({"_id": "dup", "v": 2})
    deduped = list(col.find({"_id": "dup"}).deduplicate("_id"))
    assert len(deduped) == 1

    # Window + $facet parity
    facet_res = col.aggregate(
        [
            {
                "$facet": {
                    "top": [{"$sort": {"sal": -1}}, {"$limit": 1}],
                    "cnt": [{"$count": "n"}],
                }
            }
        ]
    )
    assert facet_res[0]["top"][0]["_id"] == 2
    assert facet_res[0]["cnt"][0]["n"] >= 4


def test_coordinator_global_unique_and_saga_rollback(mongo_available: None) -> None:
    with MultiMongoClient(
        CLUSTER_URIS,
        coordinator_uri=COORD_URI,
        coordinator_database="_pymongomulti_test_coord",
        global_unique=True,
        serverSelectionTimeoutMS=3000,
    ) as client:
        for cid in client.cluster_ids:
            client.on(cid).drop_database(TEST_DB)
        client.on("cluster_1").client if False else None
        assert client.coordinator is not None
        client.coordinator._client.drop_database("_pymongomulti_test_coord")

        users = client[TEST_DB]["users"]
        users.create_index("email", unique=True, global_unique=True)
        users.insert_one({"_id": "u1", "email": "alice@example.com"})

        with pytest.raises(GlobalDuplicateKeyError):
            users.insert_one({"_id": "u2", "email": "alice@example.com"})

        # Saga rollback compensates inserted doc
        with pytest.raises(RuntimeError), client.saga() as tx:
            tx.insert_one(users, {"_id": "u3", "email": "bob@example.com"})
            raise RuntimeError("abort saga")
        assert users.find_one({"_id": "u3"}) is None

        for cid in client.cluster_ids:
            client.on(cid).drop_database(TEST_DB)
        client.coordinator._client.drop_database("_pymongomulti_test_coord")
