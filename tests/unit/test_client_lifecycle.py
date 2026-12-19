"""Unit tests for TrackedDocument, BoundedExecutor, and MultiMongoClient lifecycle."""

from __future__ import annotations

import pytest

from pymongomulti import MultiMongoClient, TrackedDocument, unwrap_document, wrap_document
from pymongomulti.errors import MultiMongoError, RoutingError
from pymongomulti.executor import BoundedExecutor


def test_tracked_document_preserves_dict_semantics() -> None:
    raw = {"_id": 1, "title": "Interstellar"}
    doc = wrap_document(raw, "cluster_2")
    assert isinstance(doc, dict)
    assert isinstance(doc, TrackedDocument)
    assert doc.source == "cluster_2"
    assert doc["title"] == "Interstellar"
    assert "_source" not in doc
    assert doc == {"_id": 1, "title": "Interstellar"}
    assert unwrap_document(doc) == {"_id": 1, "title": "Interstellar"}
    assert type(unwrap_document(doc)) is dict
    assert doc.copy().source == "cluster_2"


def test_wrap_document_disabled() -> None:
    raw = {"_id": 1}
    doc = wrap_document(raw, "cluster_1", track_source=False)
    assert type(doc) is dict


def test_client_lifecycle_and_credential_redaction() -> None:
    client = MultiMongoClient(
        [
            "mongodb://alice:secret1@localhost:27017/",
            "mongodb://bob:secret2@localhost:27018/",
        ],
        max_workers=4,
        maxPoolSize=50,
    )
    rep = repr(client)
    assert "secret1" not in rep
    assert "secret2" not in rep
    assert "alice" not in rep
    assert "bob" not in rep
    assert client.cluster_ids == ("cluster_1", "cluster_2")

    db = client["DDlinks"]
    col = db.directlinks
    assert col.full_name == "DDlinks.directlinks"
    assert client.on("cluster_1") is not None
    assert db.on("cluster_2").name == "DDlinks"
    assert col.on("cluster_1").name == "directlinks"

    with pytest.raises(RoutingError):
        client.on("nonexistent")

    client.close()
    client.close()  # idempotent
    assert client.closed is True

    with pytest.raises(MultiMongoError):
        client.on("cluster_1")


def test_client_context_manager() -> None:
    with MultiMongoClient(["mongodb://localhost:27017/"]) as client:
        assert not client.closed
    assert client.closed


def test_executor_nested_submit_does_not_deadlock() -> None:
    ex = BoundedExecutor(max_workers=1)
    try:
        def outer() -> int:
            inner_fut = ex.submit(lambda: 41)
            return inner_fut.result(timeout=2) + 1

        assert ex.submit(outer).result(timeout=2) == 42
    finally:
        ex.shutdown()
