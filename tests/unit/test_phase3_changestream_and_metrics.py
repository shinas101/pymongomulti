"""Unit tests for Phase 3: multiplexed change streams, checkpoints, and diagnostics."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest
from pymongo.errors import ConnectionFailure, OperationFailure

from pymongomulti import ChangeStreamRecoveryError, MultiChangeStream, MultiMongoClient
from pymongomulti.errors import PartialReadError


def test_changestream_multiplexing_checkpoints_and_recovery() -> None:
    events_c1 = [
        {"_id": {"_data": "t1_1"}, "operationType": "insert", "fullDocument": {"_id": 1}},
    ]
    events_c2 = [
        {"_id": {"_data": "t2_1"}, "operationType": "update", "fullDocument": {"_id": 2}},
    ]

    s1 = MagicMock()
    s1.__iter__ = lambda _s: iter(events_c1)
    s2 = MagicMock()
    s2.__iter__ = lambda _s: iter(events_c2)

    with MultiChangeStream(
        {"cluster_1": lambda _p, **_kw: s1, "cluster_2": lambda _p, **_kw: s2},
        max_retries=0,
    ) as stream:
        collected = list(stream)

    assert len(collected) == 2
    assert {e.source for e in collected} == {"cluster_1", "cluster_2"}
    ckpt = stream.checkpoint()
    assert ckpt["tokens"]["cluster_1"] == {"_data": "t1_1"}
    assert ckpt["tokens"]["cluster_2"] == {"_data": "t2_1"}


def test_changestream_expired_token_and_retry() -> None:
    # Transient error retries and succeeds
    calls = {"n": 0}
    good_stream = MagicMock()
    good_stream.__iter__ = lambda _s: iter([{"_id": {"_data": "ok"}, "operationType": "insert"}])

    def _flaky(_p, **_kw):
        calls["n"] += 1
        if calls["n"] == 1:
            raise ConnectionFailure("transient")
        return good_stream

    with MultiChangeStream({"c1": _flaky}, max_retries=2, base_backoff=0.01, max_backoff=0.02) as s:
        ev = list(s)
    assert len(ev) == 1
    assert calls["n"] == 2

    # Expired resume token fails immediately with ChangeStreamRecoveryError
    def _expired(_p, **_kw):
        raise OperationFailure("ChangeStreamHistoryLost", code=286)

    with MultiChangeStream({"c1": _expired}, max_retries=3) as s_exp, pytest.raises(
        ChangeStreamRecoveryError
    ):
        list(s_exp)

    # Partial mode tolerates single cluster failure if another succeeds
    ok_stream = MagicMock()
    ok_stream.__iter__ = lambda _s: iter([{"_id": "x", "operationType": "delete"}])

    def _bad(_p, **_kw):
        raise RuntimeError("boom")

    with MultiChangeStream(
        {"c1": _bad, "c2": lambda _p, **_kw: ok_stream},
        max_retries=0,
        failure_policy="partial",
    ) as s_partial:
        evs = list(s_partial)
    assert len(evs) == 1
    assert evs[0].source == "c2"

    with MultiChangeStream(
        {"c1": _bad, "c2": _bad},
        max_retries=0,
        failure_policy="partial",
    ) as s_all_bad, pytest.raises(PartialReadError):
        list(s_all_bad)


def test_client_observability_diagnostics() -> None:
    with MultiMongoClient(["mongodb://localhost:27017/"]) as client:
        mock_native = MagicMock()
        mock_native.admin.command.return_value = {"ok": 1}
        mock_native.__getitem__.return_value.command.return_value = {
            "collections": 2,
            "objects": 10,
            "dataSize": 1024,
            "storageSize": 4096,
            "indexSize": 512,
        }
        client._clients["cluster_1"] = mock_native

        h = client.health()
        assert h["status"] == "healthy"
        assert h["clusters"]["cluster_1"]["available"] is True

        st = client.stats()
        assert st["read_count"] == 0

        cs = client.cluster_stats("app")
        assert cs["cluster_1"]["objects"] == 10

        assert client.partition_stats()["enabled"] is False
        assert client.replication_status()["replication_factor"] == 1
        assert client.migration_status()["enabled"] is False
