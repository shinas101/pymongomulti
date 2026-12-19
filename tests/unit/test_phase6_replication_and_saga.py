"""Unit tests for Phase 6: replication, loop prevention, MultiSession, and Saga transactions."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from pymongomulti import CompensationError, MultiMongoClient
from pymongomulti.replication import select_replicas


def test_select_replicas_and_event_application_with_loop_prevention() -> None:
    assert select_replicas("c1", ["c1", "c2", "c3"], 2) == ("c2",)
    assert select_replicas("c2", ["c1", "c2", "c3"], 3) == ("c3", "c1")

    with MultiMongoClient(
        ["mongodb://localhost:27017/", "mongodb://localhost:27018/"],
        coordinator_uri="mongodb://localhost:27020/",
        replication_factor=2,
    ) as client:
        coord = MagicMock()
        client._coordinator = coord
        rep_col = MagicMock()
        client._clients["cluster_2"] = MagicMock(
            __getitem__=lambda _s, _n: MagicMock(__getitem__=lambda _s2, _n2: rep_col)
        )

        # Replicate insert from cluster_1 -> cluster_2
        assert client._replicator is not None
        applied = client._replicator.apply_event(
            {
                "_id": {"_data": "tok1"},
                "operationType": "insert",
                "documentKey": {"_id": 101},
                "fullDocument": {"_id": 101, "name": "test"},
            },
            source_cluster="cluster_1",
            namespace="db.col",
        )
        assert applied == 1
        rep_col.replace_one.assert_called_once_with(
            {"_id": 101}, {"_id": 101, "name": "test"}, upsert=True
        )

        # Replicate delete
        applied_del = client._replicator.apply_event(
            {"_id": {"_data": "tok2"}, "operationType": "delete", "documentKey": {"_id": 101}},
            source_cluster="cluster_1",
            namespace="db.col",
        )
        assert applied_del == 1
        rep_col.delete_one.assert_called_once_with({"_id": 101})


def test_multi_session_isolates_native_sessions_per_cluster() -> None:
    with MultiMongoClient(
        ["mongodb://localhost:27017/", "mongodb://localhost:27018/"]
    ) as client:
        s1 = MagicMock()
        s2 = MagicMock()
        client._clients["cluster_1"] = MagicMock(start_session=MagicMock(return_value=s1))
        client._clients["cluster_2"] = MagicMock(start_session=MagicMock(return_value=s2))

        with client.start_session() as sess:
            assert sess.on("cluster_1") is s1
            assert sess.on("cluster_2") is s2
            sess.start_transaction("cluster_1")
            sess.commit_transaction("cluster_1")
        s1.end_session.assert_called_once()
        s2.end_session.assert_called_once()


def test_saga_reverse_compensation_and_failure_reporting() -> None:
    with MultiMongoClient(["mongodb://localhost:27017/"]) as client:
        order: list[str] = []
        with pytest.raises(RuntimeError, match="boom"), client.saga() as tx:
            tx.run_step("s1", lambda: order.append("do_1"), lambda: order.append("undo_1"))
            tx.run_step("s2", lambda: order.append("do_2"), lambda: order.append("undo_2"))
            raise RuntimeError("boom")
        assert order == ["do_1", "do_2", "undo_2", "undo_1"]

        def _bad_comp() -> None:
            raise OSError("comp failed")

        with pytest.raises(CompensationError), client.saga() as tx2:
            tx2.run_step("s1", lambda: None, _bad_comp)
            raise ValueError("trigger rollback")
