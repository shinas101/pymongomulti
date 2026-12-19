"""Integration tests for synchronous CRUD, sorting, projections, and reference parity."""

from __future__ import annotations

import concurrent.futures
import datetime as dt

import pytest
from bson import Decimal128, Int64, MaxKey, MinKey, ObjectId
from tests.integration.conftest import CLUSTER_URIS, TEST_DB

from pymongomulti import MultiMongoClient
from pymongomulti.errors import UnsupportedOperationError

pytestmark = pytest.mark.integration


def test_ping_and_single_cluster_compat(mongo_available: None) -> None:
    with MultiMongoClient([CLUSTER_URIS[0]], serverSelectionTimeoutMS=3000) as c:
        assert c.ping() == {"cluster_1": True}
        col = c[TEST_DB]["single"]
        col.drop_indexes()
        res = col.insert_one({"name": "solo"})
        assert res.acknowledged
        doc = col.find_one({"name": "solo"})
        assert doc is not None
        assert doc["name"] == "solo"
        assert doc.source == "cluster_1"
        c.on("cluster_1").drop_database(TEST_DB)


def test_crud_and_source_tracking(multi_client: MultiMongoClient) -> None:
    col = multi_client[TEST_DB]["movies"]
    r1 = col.insert_one({"title": "Interstellar", "status": "pending", "year": 2014})
    r2 = col.insert_one({"title": "Inception", "status": "pending", "year": 2010})
    r3 = col.insert_one({"title": "Dunkirk", "status": "alive", "year": 2017})
    assert {r1.cluster_id, r2.cluster_id, r3.cluster_id} == {"cluster_1", "cluster_2", "cluster_3"}

    doc = col.find_one({"title": "Interstellar"})
    assert doc is not None
    assert doc.source == r1.cluster_id

    # Direct native update via doc.source
    col.on(doc.source).update_one({"_id": doc["_id"]}, {"$set": {"status": "alive"}})
    assert col.find_one({"title": "Interstellar"})["status"] == "alive"

    upd = col.update_many({"status": "pending"}, {"$set": {"status": "alive"}})
    assert upd.matched_count == 1
    assert upd.modified_count == 1
    assert col.count_documents({"status": "alive"}) == 3


def test_duplicate_ids_across_clusters(multi_client: MultiMongoClient) -> None:
    col = multi_client[TEST_DB]["dup_ids"]
    col.on("cluster_1").insert_one({"_id": "shared_id", "cluster": 1})
    col.on("cluster_2").insert_one({"_id": "shared_id", "cluster": 2})

    docs = list(col.find({"_id": "shared_id"}))
    assert len(docs) == 2
    assert {d.source for d in docs} == {"cluster_1", "cluster_2"}

    # Single-doc delete_one must delete at most ONE globally
    del_res = col.delete_one({"_id": "shared_id"})
    assert del_res.deleted_count == 1
    assert col.count_documents({"_id": "shared_id"}) == 1

    # Single-doc update_one must match at most ONE globally
    upd_res = col.update_one({"_id": "shared_id"}, {"$set": {"touched": True}})
    assert upd_res.matched_count == 1
    assert col.count_documents({"touched": True}) == 1


def test_global_sort_pagination_and_reference_parity(
    multi_client: MultiMongoClient,
    ref_client,
) -> None:
    col = multi_client[TEST_DB]["items"]
    ref = ref_client[TEST_DB]["items"]

    # Insert mixed BSON types and missing fields across all 3 clusters + reference
    docs = [
        {"_id": 1, "score": 10, "tag": "b"},
        {"_id": 2, "score": Int64(10), "tag": "a"},
        {"_id": 3, "score": Decimal128("10.5"), "tag": "c"},
        {"_id": 4, "score": None, "tag": "z"},
        {"_id": 5, "tag": "missing_score"},
        {"_id": 6, "score": -5, "tag": "neg"},
        {"_id": 7, "score": MinKey(), "tag": "min"},
        {"_id": 8, "score": MaxKey(), "tag": "max"},
        {"_id": 9, "score": True, "tag": "bool"},
        {"_id": 10, "score": "str_val", "tag": "str"},
        {"_id": 11, "score": ObjectId("65f1a2b3c4d5e6f7a8b9c0d1"), "tag": "oid"},
        {"_id": 12, "score": dt.datetime(2025, 1, 1, tzinfo=dt.timezone.utc), "tag": "dt"},
    ]
    col.insert_many(docs, ordered=True)
    ref.insert_many([dict(d) for d in docs])

    # Compare full sorted order against reference MongoDB
    multi_sorted = list(col.find({}).sort([("score", 1), ("tag", 1)]).skip(2).limit(7))
    ref_sorted = list(ref.find({}).sort([("score", 1), ("tag", 1)]).skip(2).limit(7))
    assert [d["_id"] for d in multi_sorted] == [d["_id"] for d in ref_sorted]

    # Projection excluding sort field must not leak _id or score
    projected = list(col.find({}, {"_id": 0, "tag": 1}).sort("score", -1).limit(5))
    ref_projected = list(ref.find({}, {"_id": 0, "tag": 1}).sort("score", -1).limit(5))
    assert projected == ref_projected
    for d in projected:
        assert "_id" not in d
        assert "score" not in d


def test_insert_many_preserves_order_and_distinct(multi_client: MultiMongoClient) -> None:
    col = multi_client[TEST_DB]["ordered_ids"]
    docs = [{"_id": f"doc_{i}", "group": i % 4} for i in range(12)]
    res = col.insert_many(docs, ordered=True)
    assert res.inserted_ids == [f"doc_{i}" for i in range(12)]
    assert sorted(col.distinct("group")) == [0, 1, 2, 3]


def test_concurrent_inserts_and_routing(multi_client: MultiMongoClient) -> None:
    col = multi_client[TEST_DB]["concurrent"]

    def _insert(i: int) -> str:
        return col.insert_one({"seq": i}).cluster_id

    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
        cids = list(pool.map(_insert, range(90)))

    assert len(cids) == 90
    assert cids.count("cluster_1") == 30
    assert cids.count("cluster_2") == 30
    assert cids.count("cluster_3") == 30
    assert col.count_documents({}) == 90


def test_upsert_rejected_without_explicit_routing(multi_client: MultiMongoClient) -> None:
    col = multi_client[TEST_DB]["upserts"]
    with pytest.raises(UnsupportedOperationError):
        col.update_one({"_id": 1}, {"$set": {"a": 1}}, upsert=True)
