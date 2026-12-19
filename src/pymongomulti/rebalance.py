"""Storage-aware data rebalancing, safe partition migration, and cluster draining."""

from __future__ import annotations

import contextlib
import time
import uuid
from typing import TYPE_CHECKING, Any, Literal

from pymongomulti.errors import MigrationError
from pymongomulti.partitions import PartitionManager, partition_for_key

if TYPE_CHECKING:
    from collections.abc import Mapping

    from pymongomulti.client import MultiMongoClient

RebalanceStrategy = Literal["storage", "count", "balanced"]


class RebalanceManager:
    """Plans and executes fenced, verifiable virtual-partition migrations."""

    def __init__(self, client: MultiMongoClient, partition_manager: PartitionManager) -> None:
        self._client = client
        self._pm = partition_manager

    def plan_rebalance(
        self,
        *,
        namespace: str,
        strategy: RebalanceStrategy = "storage",
        capacity_limits: Mapping[str, int] | None = None,
        utilization_threshold: float = 0.85,
        drain_cluster: str | None = None,
        database: str | None = None,
    ) -> list[dict[str, Any]]:
        """Compute partition moves required to balance load or drain ``drain_cluster``."""
        coord = self._client.coordinator
        if coord is None:
            raise MigrationError("Rebalancing requires coordinator_uri to be configured.")

        cids = list(self._client.cluster_ids)
        if drain_cluster is not None:
            targets = [c for c in cids if c != drain_cluster]
            if not targets:
                raise MigrationError("Cannot drain the only configured cluster.")
            rows = list(coord.partitions.find({"namespace": namespace, "owner": drain_cluster}))
            return [
                {
                    "namespace": namespace,
                    "partition_id": int(r["partition_id"]),
                    "source": drain_cluster,
                    "target": targets[idx % len(targets)],
                }
                for idx, r in enumerate(rows)
            ]

        rows = list(coord.partitions.find({"namespace": namespace}))
        if not rows or len(cids) < 2:
            return []

        counts_by_cluster: dict[str, list[int]] = {c: [] for c in cids}
        for r in rows:
            owner = str(r["owner"])
            if owner in counts_by_cluster:
                counts_by_cluster[owner].append(int(r["partition_id"]))

        # Weight / load score per cluster
        loads: dict[str, float] = {}
        if strategy == "storage":
            db_name = database or namespace.split(".", 1)[0]
            cstats = self._client.cluster_stats(db_name)
            for c in cids:
                data_sz = float(cstats.get(c, {}).get("dataSize") or 0)
                cap = float((capacity_limits or {}).get(c, 0))
                if cap > 0 and data_sz / cap > utilization_threshold:
                    loads[c] = (data_sz / cap) * 100.0
                else:
                    loads[c] = data_sz + len(counts_by_cluster[c])
        elif strategy == "count":
            db_name, col_name = namespace.split(".", 1)
            for c in cids:
                loads[c] = float(self._client.on(c)[db_name][col_name].estimated_document_count())
        else:
            for c in cids:
                loads[c] = float(len(counts_by_cluster[c]))

        moves: list[dict[str, Any]] = []
        # Move partitions from highest-partition-count / overloaded cluster to underloaded ones
        avg_parts = len(rows) // len(cids)
        overloaded = sorted(
            [c for c in cids if len(counts_by_cluster[c]) > avg_parts + 1],
            key=lambda c: loads[c],
            reverse=True,
        )
        underloaded = sorted(
            [c for c in cids if len(counts_by_cluster[c]) < avg_parts],
            key=lambda c: loads[c],
        )

        u_idx = 0
        for src in overloaded:
            while len(counts_by_cluster[src]) > avg_parts and u_idx < len(underloaded):
                dst = underloaded[u_idx]
                if len(counts_by_cluster[dst]) >= avg_parts:
                    u_idx += 1
                    continue
                pid = counts_by_cluster[src].pop()
                counts_by_cluster[dst].append(pid)
                moves.append(
                    {
                        "namespace": namespace,
                        "partition_id": pid,
                        "source": src,
                        "target": dst,
                    }
                )
        return moves

    def migrate_partition(
        self,
        *,
        namespace: str,
        partition_id: int,
        source: str,
        target: str,
        shard_key: str = "_id",
        batch_size: int = 200,
        rate_limit_delay: float = 0.0,
        offline: bool = False,
    ) -> dict[str, Any]:
        """Execute a fenced, verified migration for a single virtual partition.

        Protocol:
          1. Acquire fenced migration lease.
          2. Start capturing concurrent changes on source (unless ``offline=True``).
          3. Copy matching documents in bounded batches.
          4. Replay captured changes.
          5. Fence stale writes at source.
          6. Verify destination completeness before any deletion.
          7. Atomically update partition ownership & increment epoch.
          8. Clean up verified source documents.
        """
        coord = self._client.coordinator
        if coord is None:
            raise MigrationError("Migration requires coordinator_uri.")

        db_name, col_name = namespace.split(".", 1)
        src_col = self._client.on(source)[db_name][col_name]
        dst_col = self._client.on(target)[db_name][col_name]

        mig_id = uuid.uuid4().hex
        worker_id = f"rebalancer_{uuid.uuid4().hex[:8]}"
        lease_id = f"mig_{namespace}_{partition_id}"
        epoch = coord.acquire_lease(lease_id, worker_id, ttl_seconds=120.0)

        coord.migrations.insert_one(
            {
                "_id": mig_id,
                "namespace": namespace,
                "partition_id": partition_id,
                "source": source,
                "target": target,
                "epoch": epoch,
                "state": "STARTED",
                "copied": 0,
                "offline": offline,
                "created_at": time.time(),
                "updated_at": time.time(),
            }
        )

        change_stream = None
        captured_ids: list[Any] = []
        deleted_ids: list[Any] = []
        try:
            if not offline:
                with contextlib.suppress(Exception):
                    change_stream = src_col.watch(full_document="updateLookup")

            coord.migrations.update_one(
                {"_id": mig_id}, {"$set": {"state": "COPYING", "updated_at": time.time()}}
            )

            # Copy matching documents in bounded batches
            copied_ids: list[Any] = []
            batch: list[dict[str, Any]] = []
            for doc in src_col.find({}):
                if shard_key not in doc:
                    continue
                if partition_for_key(doc[shard_key], self._pm.num_partitions) != partition_id:
                    continue
                batch.append(dict(doc))
                copied_ids.append(doc["_id"])
                if len(batch) >= batch_size:
                    for item in batch:
                        dst_col.replace_one({"_id": item["_id"]}, item, upsert=True)
                    batch.clear()
                    if rate_limit_delay > 0:
                        time.sleep(rate_limit_delay)

            for item in batch:
                dst_col.replace_one({"_id": item["_id"]}, item, upsert=True)

            # Drain any captured change-stream events
            if change_stream is not None:
                while True:
                    ev = change_stream.try_next()
                    if ev is None:
                        break
                    op_type = ev.get("operationType")
                    doc_key = ev.get("documentKey", {}).get("_id")
                    if op_type == "delete" and doc_key is not None:
                        deleted_ids.append(doc_key)
                    elif ev.get("fullDocument") is not None:
                        full = dict(ev["fullDocument"])
                        if (
                            shard_key in full
                            and partition_for_key(full[shard_key], self._pm.num_partitions)
                            == partition_id
                        ):
                            dst_col.replace_one({"_id": full["_id"]}, full, upsert=True)
                            captured_ids.append(full["_id"])

            for did in deleted_ids:
                dst_col.delete_one({"_id": did})

            # Fence stale writes before verifying completeness
            coord.partitions.update_one(
                {"namespace": namespace, "partition_id": partition_id},
                {"$set": {"state": "FENCED", "updated_at": time.time()}, "$inc": {"epoch": 1}},
            )
            self._pm.invalidate_cache(namespace)

            # Verify destination completeness before touching source data
            expected_ids = set(copied_ids) - set(deleted_ids) | set(captured_ids)
            if expected_ids:
                found_count = dst_col.count_documents({"_id": {"$in": list(expected_ids)}})
                if found_count < len(expected_ids):
                    raise MigrationError(
                        f"Destination verification failed for partition {partition_id}: "
                        f"expected {len(expected_ids)}, found {found_count}."
                    )

            coord.migrations.update_one(
                {"_id": mig_id},
                {
                    "$set": {
                        "state": "VERIFIED",
                        "copied": len(expected_ids),
                        "updated_at": time.time(),
                    }
                },
            )

            # Atomically transfer ownership & un-fence
            coord.partitions.update_one(
                {"namespace": namespace, "partition_id": partition_id},
                {
                    "$set": {
                        "owner": target,
                        "state": "ACTIVE",
                        "updated_at": time.time(),
                    },
                    "$inc": {"epoch": 1},
                },
            )
            self._pm.invalidate_cache(namespace)

            # Safely delete verified source copies
            if expected_ids:
                src_col.delete_many({"_id": {"$in": list(expected_ids)}})

            coord.migrations.update_one(
                {"_id": mig_id},
                {"$set": {"state": "COMMITTED", "updated_at": time.time()}},
            )
            return {
                "migration_id": mig_id,
                "partition_id": partition_id,
                "source": source,
                "target": target,
                "migrated_docs": len(expected_ids),
                "state": "COMMITTED",
            }
        except Exception as exc:
            coord.migrations.update_one(
                {"_id": mig_id},
                {"$set": {"state": "FAILED", "error": str(exc), "updated_at": time.time()}},
            )
            # Restore ACTIVE state on source if fenced prior to ownership flip
            coord.partitions.update_one(
                {"namespace": namespace, "partition_id": partition_id, "owner": source},
                {"$set": {"state": "ACTIVE", "updated_at": time.time()}},
            )
            self._pm.invalidate_cache(namespace)
            raise
        finally:
            if change_stream is not None:
                with contextlib.suppress(Exception):
                    change_stream.close()
            with contextlib.suppress(Exception):
                coord.release_lease(lease_id, worker_id, epoch)
