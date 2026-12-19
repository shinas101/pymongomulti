"""Unit tests for Phase 4: coordinator leases, unique-key state machine, reconciliation, and sorted mutations."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest
from pymongo.errors import ConnectionFailure, DuplicateKeyError

from pymongomulti import (
    AmbiguousWriteError,
    DistributedCoordinator,
    GlobalDuplicateKeyError,
    MultiMongoClient,
    PartitionOwnershipError,
    UnsupportedOperationError,
)


def test_coordinator_leases_and_fencing_epochs() -> None:
    fake_client = MagicMock()
    leases_col = MagicMock()
    fake_client.get_database.return_value.__getitem__.side_effect = (
        lambda name: leases_col if name == "leases" else MagicMock()
    )
    coord = DistributedCoordinator("mongodb://localhost:27017/", client=fake_client)
    coord._initialized = True

    leases_col.find_one_and_update.return_value = None
    leases_col.insert_one.return_value = MagicMock()
    assert coord.acquire_lease("mig_1", "worker_a") == 1

    leases_col.insert_one.side_effect = DuplicateKeyError("dup")
    leases_col.find_one_and_update.return_value = None
    with pytest.raises(PartitionOwnershipError):
        coord.acquire_lease("mig_1", "worker_b")


def test_unique_key_state_machine_and_reconciliation() -> None:
    store: dict[str, dict[str, object]] = {}
    unique_col = MagicMock()
    ops_col = MagicMock()

    def _insert(doc):
        k = f"{doc['namespace']}:{doc['index_name']}:{doc['key_hash']}"
        if k in store:
            raise DuplicateKeyError("dup")
        store[k] = dict(doc, _id=k)
        return MagicMock()

    def _find_one(flt):
        if "key_hash" in flt:
            k = f"{flt['namespace']}:{flt['index_name']}:{flt['key_hash']}"
            return store.get(k)
        return None

    def _update_one(flt, upd, **_kw):
        for v in store.values():
            if all(v.get(fk) == fv for fk, fv in flt.items()):
                v.update(upd["$set"])
        return MagicMock()

    def _delete_one(flt):
        to_del = [
            k
            for k, v in store.items()
            if all(v.get(fk) == fv for fk, fv in flt.items())
        ]
        for k in to_del:
            del store[k]
        return MagicMock()

    def _find(flt):
        states = flt["state"]["$in"]
        return [
            dict(v, _id=k)
            for k, v in store.items()
            if v["namespace"] == flt["namespace"] and v["state"] in states
        ]

    unique_col.insert_one.side_effect = _insert
    unique_col.find_one.side_effect = _find_one
    unique_col.update_one.side_effect = _update_one
    unique_col.delete_one.side_effect = _delete_one
    unique_col.find.side_effect = _find

    fake_db = {
        "unique_keys": unique_col,
        "operations": ops_col,
    }
    fake_client = MagicMock()
    fake_client.get_database.return_value.__getitem__.side_effect = (
        lambda name: fake_db.get(name, MagicMock())
    )

    coord = DistributedCoordinator("mongodb://localhost:27017/", client=fake_client)
    coord._initialized = True

    coord.reserve_unique_key(
        namespace="db.users",
        index_name="email_1",
        key_hash="h1",
        doc_id_hash="d1",
        cluster_id="cluster_1",
        op_id="op1",
    )
    assert store["db.users:email_1:h1"]["state"] == "RESERVED"

    # Different doc_id_hash with same key_hash raises GlobalDuplicateKeyError (which is a DuplicateKeyError)
    with pytest.raises(GlobalDuplicateKeyError):
        coord.reserve_unique_key(
            namespace="db.users",
            index_name="email_1",
            key_hash="h1",
            doc_id_hash="d2",
            cluster_id="cluster_2",
            op_id="op2",
        )

    coord.mark_unique_key_written(
        namespace="db.users", index_name="email_1", key_hash="h1", op_id="op1"
    )
    assert store["db.users:email_1:h1"]["state"] == "WRITTEN"

    # Reconcile promotes WRITTEN -> COMMITTED when doc exists on target cluster
    stats = coord.reconcile_unique_reservations("db.users", lambda _cid, _dh: True)
    assert stats == {"promoted": 1, "cleaned": 0}
    assert store["db.users:email_1:h1"]["state"] == "COMMITTED"


def test_global_unique_insert_and_ambiguous_keeps_reservation() -> None:
    with MultiMongoClient(
        ["mongodb://localhost:27017/", "mongodb://localhost:27018/"],
        coordinator_uri="mongodb://localhost:27020/",
        global_unique=True,
    ) as client:
        coord = MagicMock()
        coord.list_unique_indexes.return_value = [{"index_name": "email_1", "keys": ["email"]}]
        coord.start_operation.return_value = "op_123"
        client._coordinator = coord

        col = client["app"]["users"]
        mcol1 = MagicMock()
        mcol1.insert_one.side_effect = ConnectionFailure("ambiguous timeout")
        client._clients["cluster_1"] = MagicMock(
            __getitem__=lambda _s, _n: MagicMock(__getitem__=lambda _s2, _n2: mcol1)
        )

        with pytest.raises(AmbiguousWriteError):
            col.insert_one({"_id": 1, "email": "a@example.com"})

        # Must NOT release reservation on ambiguous failure
        assert coord.release_reserved_key.call_count == 0
        coord.update_operation.assert_any_call("op_123", "AMBIGUOUS", error="ambiguous timeout")

        with pytest.raises(UnsupportedOperationError, match="sparse"):
            col.create_index("email", unique=True, global_unique=True, sparse=True)
