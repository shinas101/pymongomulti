"""Integration tests for AsyncMultiMongoClient and AsyncMultiCursor."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from tests.integration.conftest import TEST_DB

if TYPE_CHECKING:
    from pymongomulti import AsyncMultiMongoClient

pytestmark = pytest.mark.integration


async def test_async_crud_and_sorted_cursor(async_multi_client: AsyncMultiMongoClient) -> None:
    assert await async_multi_client.ping() == {
        "cluster_1": True,
        "cluster_2": True,
        "cluster_3": True,
    }
    col = async_multi_client[TEST_DB]["async_items"]
    docs = [{"_id": i, "score": 100 - i} for i in range(15)]
    res = await col.insert_many(docs, ordered=True)
    assert res.inserted_ids == list(range(15))
    assert await col.count_documents({}) == 15

    fetched = [doc async for doc in col.find({}).sort("score", 1).skip(3).limit(5)]
    assert [d["score"] for d in fetched] == [89, 90, 91, 92, 93]
    assert all(d.source is not None for d in fetched)

    upd = await col.update_many({"score": {"$gte": 95}}, {"$set": {"top": True}})
    assert upd.matched_count == 6
    assert await col.count_documents({"top": True}) == 6

    del_one = await col.delete_one({"top": True})
    assert del_one.deleted_count == 1
    assert await col.count_documents({"top": True}) == 5
