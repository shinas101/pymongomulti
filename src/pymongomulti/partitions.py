"""Virtual partitioning, deterministic shard-key routing, and fenced ownership."""

from __future__ import annotations

import hashlib
import threading
import time
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

from pymongomulti.errors import PartitionOwnershipError
from pymongomulti.strategies.write import _extract_dotted, normalize_hash_key

if TYPE_CHECKING:
    from pymongomulti.coordinator import DistributedCoordinator


def partition_for_key(value: Any, num_partitions: int = 4096) -> int:
    """Deterministically map a shard-key value to a virtual partition ID ``0..num_partitions-1``."""
    digest = hashlib.sha256(normalize_hash_key(value)).digest()
    return int.from_bytes(digest[:8], "big") % num_partitions


def extract_exact_shard_key(filter: Mapping[str, Any] | None, shard_key: str) -> tuple[bool, Any]:
    """Return ``(True, value)`` if ``filter`` specifies an exact equality match on ``shard_key``."""
    if not filter:
        return False, None
    if shard_key in filter:
        val = filter[shard_key]
        if isinstance(val, Mapping):
            if "$eq" in val and len(val) == 1:
                return True, val["$eq"]
            return False, None
        return True, val
    return False, None


class PartitionManager:
    """Manages persistent virtual partition ownership with epoch-cached routing."""

    def __init__(
        self,
        coordinator: DistributedCoordinator,
        *,
        num_partitions: int = 4096,
        cache_ttl: float = 5.0,
    ) -> None:
        self._coord = coordinator
        self._num_partitions = num_partitions
        self._cache_ttl = cache_ttl
        self._lock = threading.Lock()
        self._cache: dict[str, tuple[float, dict[int, tuple[str, int, str]]]] = {}

    @property
    def num_partitions(self) -> int:
        return self._num_partitions

    def initialize_namespace(
        self,
        namespace: str,
        cluster_ids: Sequence[str],
        weights: Mapping[str, float] | None = None,
    ) -> None:
        """Idempotently initialize virtual partition ownership for ``namespace``."""
        self._coord.ensure_indexes()
        existing = self._coord.partitions.count_documents({"namespace": namespace})
        if existing >= self._num_partitions:
            return

        # Weighted round-robin assignment across 0..num_partitions-1
        expanded: list[str] = []
        for cid in cluster_ids:
            w = max(1, round(float((weights or {}).get(cid, 1.0)) * 10))
            expanded.extend([cid] * w)
        if not expanded:
            expanded = list(cluster_ids)

        now = time.time()
        docs = [
            {
                "namespace": namespace,
                "partition_id": pid,
                "owner": expanded[pid % len(expanded)],
                "epoch": 1,
                "state": "ACTIVE",
                "replicas": [],
                "updated_at": now,
            }
            for pid in range(self._num_partitions)
        ]
        # Bulk upsert missing partitions idempotently
        for pid_doc in docs:
            self._coord.partitions.update_one(
                {"namespace": namespace, "partition_id": pid_doc["partition_id"]},
                {"$setOnInsert": pid_doc},
                upsert=True,
            )
        self.invalidate_cache(namespace)

    def invalidate_cache(self, namespace: str | None = None) -> None:
        with self._lock:
            if namespace is None:
                self._cache.clear()
            else:
                self._cache.pop(namespace, None)

    def _load_namespace(self, namespace: str) -> dict[int, tuple[str, int, str]]:
        now = time.monotonic()
        with self._lock:
            entry = self._cache.get(namespace)
            if entry is not None and (now - entry[0]) < self._cache_ttl:
                return entry[1]

        rows = list(self._coord.partitions.find({"namespace": namespace}))
        mapping = {
            int(r["partition_id"]): (str(r["owner"]), int(r.get("epoch", 1)), str(r.get("state", "ACTIVE")))
            for r in rows
        }
        with self._lock:
            self._cache[namespace] = (now, mapping)
        return mapping

    def get_owner(self, namespace: str, partition_id: int) -> tuple[str, int]:
        """Return ``(owner_cluster_id, epoch)`` for ``partition_id``, checking fencing state."""
        mapping = self._load_namespace(namespace)
        if partition_id not in mapping:
            raise PartitionOwnershipError(
                f"Partition {partition_id} has no registered owner in {namespace!r}."
            )
        owner, epoch, state = mapping[partition_id]
        if state == "FENCED":
            raise PartitionOwnershipError(
                f"Partition {partition_id} in {namespace!r} is currently FENCED for migration."
            )
        return owner, epoch

    def route_document(
        self, namespace: str, doc: Mapping[str, Any], shard_key: str = "_id"
    ) -> tuple[int, str, int] | None:
        """Return ``(partition_id, owner, epoch)`` if ``shard_key`` is present in ``doc``."""
        found, val = _extract_dotted(doc, shard_key)
        if not found:
            return None
        pid = partition_for_key(val, self._num_partitions)
        owner, epoch = self.get_owner(namespace, pid)
        return pid, owner, epoch

    def stats(self, namespace: str | None = None) -> dict[str, Any]:
        flt = {"namespace": namespace} if namespace else {}
        rows = list(self._coord.partitions.find(flt))
        by_cluster: dict[str, int] = {}
        fenced = 0
        for r in rows:
            owner = str(r["owner"])
            by_cluster[owner] = by_cluster.get(owner, 0) + 1
            if r.get("state") == "FENCED":
                fenced += 1
        return {
            "enabled": True,
            "num_partitions": self._num_partitions,
            "total_assigned": len(rows),
            "fenced": fenced,
            "by_cluster": by_cluster,
        }
