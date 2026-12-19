"""Integration test fixtures connecting to 3 independent MongoDB clusters + reference DB."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

import pytest
from pymongo import MongoClient

from pymongomulti import AsyncMultiMongoClient, MultiMongoClient

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator

CLUSTER_URIS = [
    os.environ.get("PYMONGOMULTI_URI_1", "mongodb://localhost:27017/"),
    os.environ.get("PYMONGOMULTI_URI_2", "mongodb://localhost:27018/"),
    os.environ.get("PYMONGOMULTI_URI_3", "mongodb://localhost:27019/"),
]
REF_URI = os.environ.get("PYMONGOMULTI_REF_URI", "mongodb://localhost:27020/")
TEST_DB = "pymongomulti_test"


def _clusters_reachable() -> bool:
    for uri in [*CLUSTER_URIS, REF_URI]:
        try:
            c: MongoClient[dict[str, object]] = MongoClient(uri, serverSelectionTimeoutMS=1000)
            c.admin.command("ping")
            c.close()
        except Exception:
            return False
    return True


@pytest.fixture(scope="session")
def mongo_available() -> None:
    if not _clusters_reachable():
        pytest.skip("MongoDB Docker Compose clusters are not reachable on ports 27017-27020.")


@pytest.fixture
def multi_client(mongo_available: None) -> Iterator[MultiMongoClient]:
    client = MultiMongoClient(
        CLUSTER_URIS,
        read_strategy="parallel",
        write_strategy="round_robin",
        failure_policy="strict",
        max_workers=8,
        serverSelectionTimeoutMS=3000,
    )
    for cid in client.cluster_ids:
        client.on(cid).drop_database(TEST_DB)
    yield client
    for cid in client.cluster_ids:
        client.on(cid).drop_database(TEST_DB)
    client.close()


@pytest.fixture
def ref_client(mongo_available: None) -> Iterator[MongoClient[dict[str, object]]]:
    client: MongoClient[dict[str, object]] = MongoClient(REF_URI, serverSelectionTimeoutMS=3000)
    client.drop_database(TEST_DB)
    yield client
    client.drop_database(TEST_DB)
    client.close()


@pytest.fixture
async def async_multi_client(mongo_available: None) -> AsyncIterator[AsyncMultiMongoClient]:
    client = AsyncMultiMongoClient(
        CLUSTER_URIS,
        read_strategy="parallel",
        write_strategy="round_robin",
        failure_policy="strict",
        max_workers=8,
        serverSelectionTimeoutMS=3000,
    )
    for cid in client.cluster_ids:
        await client.on(cid).drop_database(TEST_DB)
    yield client
    for cid in client.cluster_ids:
        await client.on(cid).drop_database(TEST_DB)
    await client.close()

