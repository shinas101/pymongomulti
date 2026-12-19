"""Unit tests for validation, error paths, MultiCursor guards, and AsyncMultiMongoClient."""

from __future__ import annotations

import pytest
from pymongo.errors import InvalidOperation

from pymongomulti import AsyncMultiMongoClient, MultiMongoClient
from pymongomulti.errors import MultiMongoError, RoutingError, UnsupportedOperationError


def test_cursor_option_validation_and_mutation_guards() -> None:
    with MultiMongoClient(["mongodb://localhost:27017/"]) as client:
        col = client["db"]["col"]
        with pytest.raises(UnsupportedOperationError, match="Negative limits"):
            col.find({}).limit(-1)
        with pytest.raises(ValueError, match="skip"):
            col.find({}).skip(-1)
        with pytest.raises(UnsupportedOperationError, match="ClientSession"):
            col.find({}, session=object())

        cur = col.find({})
        cur.sort("a", 1).skip(5).limit(10).batch_size(20).hint("_id_").max_time_ms(500)
        cloned = cur.clone()
        assert cloned is not cur
        cur.close()
        with pytest.raises(InvalidOperation):
            iter(cur)


def test_collection_rejects_session_and_ambiguous_upsert() -> None:
    with MultiMongoClient(
        ["mongodb://localhost:27017/", "mongodb://localhost:27018/"]
    ) as client:
        col = client["db"]["col"]
        with pytest.raises(UnsupportedOperationError, match="ClientSession"):
            col.insert_one({"a": 1}, session=object())
        with pytest.raises(UnsupportedOperationError, match="upsert=True"):
            col.update_one({"a": 1}, {"$set": {"b": 2}}, upsert=True)
        with pytest.raises(UnsupportedOperationError, match="upsert=True"):
            col.update_many({"a": 1}, {"$set": {"b": 2}}, upsert=True)
        with pytest.raises(UnsupportedOperationError, match="sort"):
            col.update_one({"a": 1}, {"$set": {"b": 2}}, sort={"a": 1})


async def test_async_client_lifecycle_and_redaction() -> None:
    client = AsyncMultiMongoClient(
        [
            "mongodb://user1:pass1@localhost:27017/",
            "mongodb://user2:pass2@localhost:27018/",
        ]
    )
    rep = repr(client)
    assert "pass1" not in rep
    assert "pass2" not in rep
    assert "user1" not in rep
    assert client.cluster_ids == ("cluster_1", "cluster_2")
    assert client["db"]["col"].full_name == "db.col"

    with pytest.raises(RoutingError):
        client.on("missing")

    await client.close()
    await client.close()  # idempotent
    assert client.closed is True
    with pytest.raises(MultiMongoError):
        client.on("cluster_1")

