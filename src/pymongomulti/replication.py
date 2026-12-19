"""Opt-in application-level replication with durable checkpoints and loop prevention."""

from __future__ import annotations

import contextlib
import threading
import time
from typing import TYPE_CHECKING, Any

from pymongomulti.errors import ReplicationError
from pymongomulti.partitions import partition_for_key

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from pymongomulti.client import MultiMongoClient


def select_replicas(
    primary: str,
    cluster_ids: Sequence[str],
    replication_factor: int,
) -> tuple[str, ...]:
    """Deterministically select ``replication_factor - 1`` replica clusters after ``primary``."""
    if replication_factor <= 1 or len(cluster_ids) <= 1:
        return ()
    idx = list(cluster_ids).index(primary) if primary in cluster_ids else 0
    ordered = list(cluster_ids[idx + 1 :]) + list(cluster_ids[:idx])
    needed = min(replication_factor - 1, len(ordered))
    return tuple(ordered[:needed])


class ReplicationManager:
    """Eventual-consistency application-level replication manager."""

    def __init__(self, client: MultiMongoClient, replication_factor: int) -> None:
        self._client = client
        self._replication_factor = replication_factor
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._workers: list[threading.Thread] = []
        self._replicated_count = 0
        self._last_lag_seconds = 0.0

    @property
    def replication_factor(self) -> int:
        return self._replication_factor

    def initial_sync(self, namespace: str, *, batch_size: int = 200) -> dict[str, int]:
        """Idempotently copy documents from primaries to replicas for ``namespace``."""
        db_name, col_name = namespace.split(".", 1)
        cids = self._client.cluster_ids
        synced = 0
        for primary in cids:
            replicas = select_replicas(primary, cids, self._replication_factor)
            if not replicas:
                continue
            src_col = self._client.on(primary)[db_name][col_name]
            for doc in src_col.find({}, batch_size=batch_size):
                item = dict(doc)
                for rep in replicas:
                    self._client.on(rep)[db_name][col_name].replace_one(
                        {"_id": item["_id"]}, item, upsert=True
                    )
                    synced += 1
        with self._lock:
            self._replicated_count += synced
        return {"synced_copies": synced}

    def apply_event(
        self,
        event: Mapping[str, Any],
        *,
        source_cluster: str,
        namespace: str,
    ) -> int:
        """Idempotently apply a single change-stream event from ``source_cluster`` to replicas.

        Enforces primary-ownership loop prevention: events originating on a cluster
        that is not the primary owner for that document's partition are ignored.
        """
        db_name, col_name = namespace.split(".", 1)
        op_type = event.get("operationType")
        doc_key = event.get("documentKey", {}).get("_id")
        if doc_key is None:
            return 0

        # Primary-ownership loop prevention when partition manager is active
        pm = self._client._partitions
        if pm is not None:
            pid = partition_for_key(doc_key, pm.num_partitions)
            with contextlib.suppress(Exception):
                owner, _epoch = pm.get_owner(namespace, pid)
                if owner != source_cluster:
                    return 0

        replicas = select_replicas(source_cluster, self._client.cluster_ids, self._replication_factor)
        if not replicas:
            return 0

        applied = 0
        for rep in replicas:
            dst_col = self._client.on(rep)[db_name][col_name]
            if op_type == "delete":
                dst_col.delete_one({"_id": doc_key})
                applied += 1
            elif op_type in ("insert", "update", "replace"):
                full = event.get("fullDocument")
                if full is not None:
                    dst_col.replace_one({"_id": doc_key}, dict(full), upsert=True)
                    applied += 1

        coord = self._client.coordinator
        if coord is not None and "_id" in event:
            coord.replication_checkpoints.update_one(
                {"_id": f"{source_cluster}:{namespace}"},
                {
                    "$set": {
                        "source_cluster": source_cluster,
                        "namespace": namespace,
                        "token": event["_id"],
                        "updated_at": time.time(),
                    },
                    "$inc": {"replicated_count": applied},
                },
                upsert=True,
            )
        with self._lock:
            self._replicated_count += applied
        return applied

    def promote_replica(self, namespace: str, partition_id: int, new_primary: str) -> int:
        """Safely promote a replica to primary only after acquiring a fenced coordinator lease."""
        coord = self._client.coordinator
        pm = self._client._partitions
        if coord is None or pm is None:
            raise ReplicationError("Safe primary promotion requires coordinator_uri.")
        lease_id = f"promote_{namespace}_{partition_id}"
        owner_id = f"promoter_{new_primary}"
        epoch = coord.acquire_lease(lease_id, owner_id, ttl_seconds=30.0)
        try:
            coord.partitions.update_one(
                {"namespace": namespace, "partition_id": partition_id},
                {"$set": {"owner": new_primary, "state": "ACTIVE", "updated_at": time.time()}, "$inc": {"epoch": 1}},
            )
            pm.invalidate_cache(namespace)
            return epoch
        finally:
            coord.release_lease(lease_id, owner_id, epoch)

    def status(self) -> dict[str, Any]:
        checkpoints: list[dict[str, Any]] = []
        if self._client.coordinator is not None:
            checkpoints = [dict(d) for d in self._client.coordinator.replication_checkpoints.find({})]
        with self._lock:
            return {
                "enabled": self._replication_factor > 1,
                "replication_factor": self._replication_factor,
                "replicated_count": self._replicated_count,
                "lag_seconds": self._last_lag_seconds,
                "checkpoints": checkpoints,
            }

    def stop(self) -> None:
        self._stop_event.set()
        for w in self._workers:
            w.join(timeout=1.0)
        self._workers.clear()
