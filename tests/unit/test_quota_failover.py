"""Unit tests for automatic failover when a cluster exceeds its storage quota."""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pytest
from pymongo.errors import BulkWriteError, ConnectionFailure, DuplicateKeyError, OperationFailure

from pymongomulti import AsyncMultiMongoClient, MultiMongoClient
from pymongomulti.collection import _is_quota_exceeded_error
from pymongomulti.errors import AmbiguousWriteError, PartialWriteError


def _atlas_quota_error() -> OperationFailure:
    return OperationFailure(
        "you are over your space quota, using 521 MB of 512 MB. Writes are blocked on your cluster.",
        code=8000,
    )


def test_is_quota_exceeded_error_classification() -> None:
    assert _is_quota_exceeded_error(_atlas_quota_error()) is True
    assert _is_quota_exceeded_error(OperationFailure("disk full", code=14031)) is True
    assert _is_quota_exceeded_error(DuplicateKeyError("dup key", code=11000)) is False
    assert _is_quota_exceeded_error(ConnectionFailure("timeout")) is False
    assert _is_quota_exceeded_error(BulkWriteError({"nInserted": 2, "writeErrors": []})) is False


def test_insert_one_fails_over_when_cluster_is_full_and_caches_cooldown() -> None:
    with MultiMongoClient(
        ["mongodb://localhost:27017/", "mongodb://localhost:27018/"],
        write_strategy="round_robin",
        failover_on_full=True,
        full_cluster_cooldown=60.0,
    ) as client:
        col = client["db"]["col"]
        mock_c1 = MagicMock()
        mock_c1.insert_one.side_effect = _atlas_quota_error()
        mock_c2 = MagicMock()
        mock_c2.insert_one.return_value = MagicMock(inserted_id="id_1", acknowledged=True)

        client._clients["cluster_1"] = MagicMock(__getitem__=lambda _s, _n: MagicMock(__getitem__=lambda _s2, _n2: mock_c1))
        client._clients["cluster_2"] = MagicMock(__getitem__=lambda _s, _n: MagicMock(__getitem__=lambda _s2, _n2: mock_c2))

        # First insert hits cluster_1 -> quota error -> automatically fails over to cluster_2
        res1 = col.insert_one({"a": 1})
        assert res1.cluster_id == "cluster_2"
        assert res1.inserted_id == "id_1"
        assert mock_c1.insert_one.call_count == 1
        assert mock_c2.insert_one.call_count == 1

        # Second insert skips cluster_1 because it is in cooldown
        res2 = col.insert_one({"a": 2})
        assert res2.cluster_id == "cluster_2"
        assert mock_c1.insert_one.call_count == 1
        assert mock_c2.insert_one.call_count == 2

        # Clearing full status makes cluster_1 eligible again
        client.router.clear_cluster_full("cluster_1")
        assert "cluster_1" in client.router.available_insert_clusters()


def test_insert_one_does_not_fail_over_on_duplicate_or_ambiguous_or_disabled() -> None:
    with MultiMongoClient(
        ["mongodb://localhost:27017/", "mongodb://localhost:27018/"],
        write_strategy="primary",
    ) as client:
        col = client["db"]["col"]
        mock_c1 = MagicMock()
        mock_c2 = MagicMock()
        client._clients["cluster_1"] = MagicMock(__getitem__=lambda _s, _n: MagicMock(__getitem__=lambda _s2, _n2: mock_c1))
        client._clients["cluster_2"] = MagicMock(__getitem__=lambda _s, _n: MagicMock(__getitem__=lambda _s2, _n2: mock_c2))

        mock_c1.insert_one.side_effect = DuplicateKeyError("dup", code=11000)
        with pytest.raises(PartialWriteError):
            col.insert_one({"_id": 1})
        assert mock_c2.insert_one.call_count == 0

        mock_c1.insert_one.side_effect = ConnectionFailure("reset")
        with pytest.raises(AmbiguousWriteError):
            col.insert_one({"_id": 2})
        assert mock_c2.insert_one.call_count == 0

    with MultiMongoClient(
        ["mongodb://localhost:27017/", "mongodb://localhost:27018/"],
        write_strategy="primary",
        failover_on_full=False,
    ) as client_no_failover:
        col = client_no_failover["db"]["col"]
        mock_c1 = MagicMock()
        mock_c1.insert_one.side_effect = _atlas_quota_error()
        client_no_failover._clients["cluster_1"] = MagicMock(__getitem__=lambda _s, _n: MagicMock(__getitem__=lambda _s2, _n2: mock_c1))
        with pytest.raises(PartialWriteError):
            col.insert_one({"a": 1})


async def test_async_insert_one_fails_over_when_cluster_is_full() -> None:
    async with AsyncMultiMongoClient(
        ["mongodb://localhost:27017/", "mongodb://localhost:27018/"],
        write_strategy="round_robin",
    ) as client:
        col = client["db"]["col"]
        mock_c1 = MagicMock()
        mock_c1.insert_one = AsyncMock(side_effect=_atlas_quota_error())
        mock_c2 = MagicMock()
        mock_c2.insert_one = AsyncMock(return_value=MagicMock(inserted_id="aid_1", acknowledged=True))

        client._clients["cluster_1"] = MagicMock(__getitem__=lambda _s, _n: MagicMock(__getitem__=lambda _s2, _n2: mock_c1))
        client._clients["cluster_2"] = MagicMock(__getitem__=lambda _s, _n: MagicMock(__getitem__=lambda _s2, _n2: mock_c2))

        res = await col.insert_one({"a": 1})
        assert res.cluster_id == "cluster_2"
        assert res.inserted_id == "aid_1"
