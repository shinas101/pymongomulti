"""MongoDB-backed distributed coordinator for metadata, leases, unique keys, and journals."""

from __future__ import annotations

import contextlib
import hashlib
import time
import uuid
from typing import TYPE_CHECKING, Any

from pymongo import MongoClient, ReturnDocument, WriteConcern
from pymongo.errors import DuplicateKeyError

from pymongomulti.config import redact_text
from pymongomulti.errors import (
    CoordinatorUnavailableError,
    GlobalDuplicateKeyError,
    PartitionOwnershipError,
)
from pymongomulti.strategies.write import _extract_dotted, normalize_hash_key

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence


def compute_key_hash(doc: Mapping[str, Any], keys: Sequence[str]) -> str | None:
    """Compute a deterministic SHA-256 hex digest for ``keys`` in ``doc``.

    Returns ``None`` if any key component is missing.
    """
    parts: list[bytes] = []
    for field in keys:
        found, val = _extract_dotted(doc, field)
        if not found:
            return None
        if isinstance(val, list):
            # Multikey arrays are rejected for global unique indexes at creation/write time.
            return None
        encoded = normalize_hash_key(val)
        parts.append(len(encoded).to_bytes(4, "big") + encoded)
    return hashlib.sha256(b"".join(parts)).hexdigest()


class DistributedCoordinator:
    """MongoDB-backed metadata store providing cross-process coordination.

    Uses ``w="majority"`` acknowledged writes, atomic ``find_one_and_update``
    compare-and-swap, monotonic fencing epochs, and durable operation journals.
    Never relies on Python process-local locks for distributed correctness.
    """

    def __init__(
        self,
        uri: str,
        *,
        database: str = "_pymongomulti",
        client: MongoClient[dict[str, Any]] | None = None,
        **pymongo_kwargs: Any,
    ) -> None:
        self._uri = uri
        self._db_name = database
        self._owns_client = client is None
        try:
            self._client: MongoClient[dict[str, Any]] = (
                client
                if client is not None
                else MongoClient(uri, **pymongo_kwargs)
            )
            wc = WriteConcern(w="majority", j=True)
            self._db = self._client.get_database(database, write_concern=wc)
        except Exception as exc:
            raise CoordinatorUnavailableError(
                f"Failed to initialize coordinator ({redact_text(uri)}): {redact_text(str(exc))}"
            ) from exc

        self._initialized = False
        self._closed = False

    @property
    def db(self) -> Any:
        return self._db

    @property
    def clusters(self) -> Any:
        return self._db["clusters"]

    @property
    def partitions(self) -> Any:
        return self._db["partitions"]

    @property
    def document_owners(self) -> Any:
        return self._db["document_owners"]

    @property
    def unique_keys(self) -> Any:
        return self._db["unique_keys"]

    @property
    def unique_indexes(self) -> Any:
        return self._db["unique_indexes"]

    @property
    def operations(self) -> Any:
        return self._db["operations"]

    @property
    def migrations(self) -> Any:
        return self._db["migrations"]

    @property
    def leases(self) -> Any:
        return self._db["leases"]

    @property
    def replication_checkpoints(self) -> Any:
        return self._db["replication_checkpoints"]

    @property
    def transactions(self) -> Any:
        return self._db["transactions"]

    def ensure_indexes(self) -> None:
        """Idempotently create required indexes on coordinator metadata collections."""
        if self._initialized:
            return
        try:
            self.unique_keys.create_index(
                [("namespace", 1), ("index_name", 1), ("key_hash", 1)],
                unique=True,
                name="uniq_coord_key",
            )
            self.unique_indexes.create_index(
                [("namespace", 1), ("index_name", 1)],
                unique=True,
                name="uniq_coord_idx",
            )
            self.partitions.create_index(
                [("namespace", 1), ("partition_id", 1)],
                unique=True,
                name="uniq_coord_part",
            )
            self.document_owners.create_index(
                [("namespace", 1), ("doc_id_hash", 1)],
                unique=True,
                name="uniq_coord_owner",
            )
            self._initialized = True
        except Exception as exc:
            raise CoordinatorUnavailableError(
                f"Coordinator metadata initialization failed: {redact_text(str(exc))}"
            ) from exc

    def ping(self) -> bool:
        try:
            self._client.admin.command("ping")
            return True
        except Exception as exc:
            raise CoordinatorUnavailableError(
                f"Coordinator ping failed: {redact_text(str(exc))}"
            ) from exc

    def register_clusters(self, cluster_ids: Sequence[str], weights: Mapping[str, float] | None = None) -> None:
        self.ensure_indexes()
        now = time.time()
        try:
            for cid in cluster_ids:
                self.clusters.update_one(
                    {"_id": cid},
                    {
                        "$set": {
                            "status": "active",
                            "weight": float((weights or {}).get(cid, 1.0)),
                            "updated_at": now,
                        },
                        "$setOnInsert": {"created_at": now},
                    },
                    upsert=True,
                )
        except Exception as exc:
            raise CoordinatorUnavailableError(f"Failed to register clusters: {exc}") from exc

    # ------------------------------------------------------------------
    # Leases & Fencing Tokens
    # ------------------------------------------------------------------

    def acquire_lease(
        self,
        lease_id: str,
        owner_id: str,
        *,
        ttl_seconds: float = 30.0,
    ) -> int:
        """Atomically acquire or renew a fenced lease, returning its monotonic ``epoch``."""
        self.ensure_indexes()
        now = time.time()
        expires_at = now + ttl_seconds
        try:
            # 1. Try taking an expired or already-owned lease atomically
            doc = self.leases.find_one_and_update(
                {
                    "_id": lease_id,
                    "$or": [
                        {"expires_at": {"$lte": now}},
                        {"owner": owner_id},
                    ],
                },
                {
                    "$set": {"owner": owner_id, "expires_at": expires_at, "updated_at": now},
                    "$inc": {"epoch": 1},
                },
                return_document=ReturnDocument.AFTER,
            )
            if doc is not None:
                return int(doc["epoch"])

            # 2. Try inserting a brand new lease
            try:
                self.leases.insert_one(
                    {
                        "_id": lease_id,
                        "owner": owner_id,
                        "epoch": 1,
                        "expires_at": expires_at,
                        "updated_at": now,
                    }
                )
                return 1
            except DuplicateKeyError:
                # Re-attempt CAS in case it just expired or was created concurrently
                doc = self.leases.find_one_and_update(
                    {"_id": lease_id, "expires_at": {"$lte": now}},
                    {
                        "$set": {"owner": owner_id, "expires_at": expires_at, "updated_at": now},
                        "$inc": {"epoch": 1},
                    },
                    return_document=ReturnDocument.AFTER,
                )
                if doc is not None:
                    return int(doc["epoch"])
                raise PartitionOwnershipError(
                    f"Lease {lease_id!r} is currently held by another owner."
                ) from None
        except PartitionOwnershipError:
            raise
        except Exception as exc:
            raise CoordinatorUnavailableError(f"Lease acquisition failed: {exc}") from exc

    def release_lease(self, lease_id: str, owner_id: str, epoch: int) -> None:
        try:
            self.leases.delete_one({"_id": lease_id, "owner": owner_id, "epoch": epoch})
        except Exception as exc:
            raise CoordinatorUnavailableError(f"Lease release failed: {exc}") from exc

    # ------------------------------------------------------------------
    # Durable Operation Journal
    # ------------------------------------------------------------------

    def start_operation(self, op_type: str, namespace: str, payload: Mapping[str, Any]) -> str:
        self.ensure_indexes()
        op_id = uuid.uuid4().hex
        try:
            self.operations.insert_one(
                {
                    "_id": op_id,
                    "op_type": op_type,
                    "namespace": namespace,
                    "state": "STARTED",
                    "payload": dict(payload),
                    "created_at": time.time(),
                    "updated_at": time.time(),
                }
            )
            return op_id
        except Exception as exc:
            raise CoordinatorUnavailableError(f"Journal write failed: {exc}") from exc

    def update_operation(self, op_id: str, state: str, **extra: Any) -> None:
        try:
            self.operations.update_one(
                {"_id": op_id},
                {"$set": {"state": state, "updated_at": time.time(), **extra}},
            )
        except Exception as exc:
            raise CoordinatorUnavailableError(f"Journal update failed: {exc}") from exc

    # ------------------------------------------------------------------
    # Global Unique Indexes & Recoverable Reservations
    # ------------------------------------------------------------------

    def register_unique_index(self, namespace: str, index_name: str, keys: Sequence[str]) -> None:
        self.ensure_indexes()
        try:
            self.unique_indexes.update_one(
                {"namespace": namespace, "index_name": index_name},
                {"$set": {"keys": list(keys), "updated_at": time.time()}},
                upsert=True,
            )
        except Exception as exc:
            raise CoordinatorUnavailableError(f"Failed to register unique index: {exc}") from exc

    def list_unique_indexes(self, namespace: str) -> list[dict[str, Any]]:
        self.ensure_indexes()
        try:
            return [dict(d) for d in self.unique_indexes.find({"namespace": namespace})]
        except Exception as exc:
            raise CoordinatorUnavailableError(f"Failed to list unique indexes: {exc}") from exc

    def reserve_unique_key(
        self,
        *,
        namespace: str,
        index_name: str,
        key_hash: str,
        doc_id_hash: str,
        cluster_id: str,
        op_id: str,
    ) -> None:
        """Reserve a global unique key in ``RESERVED`` state."""
        self.ensure_indexes()
        try:
            self.unique_keys.insert_one(
                {
                    "namespace": namespace,
                    "index_name": index_name,
                    "key_hash": key_hash,
                    "doc_id_hash": doc_id_hash,
                    "cluster_id": cluster_id,
                    "op_id": op_id,
                    "state": "RESERVED",
                    "created_at": time.time(),
                    "updated_at": time.time(),
                }
            )
        except DuplicateKeyError as exc:
            existing = self.unique_keys.find_one(
                {"namespace": namespace, "index_name": index_name, "key_hash": key_hash}
            )
            if existing is not None and existing.get("doc_id_hash") == doc_id_hash:
                return
            raise GlobalDuplicateKeyError(
                f"Global unique key violation on {namespace}.{index_name} (key_hash={key_hash[:12]}...)."
            ) from exc
        except Exception as exc:
            raise CoordinatorUnavailableError(f"Unique key reservation failed: {exc}") from exc

    def mark_unique_key_written(
        self, *, namespace: str, index_name: str, key_hash: str, op_id: str
    ) -> None:
        try:
            self.unique_keys.update_one(
                {
                    "namespace": namespace,
                    "index_name": index_name,
                    "key_hash": key_hash,
                    "op_id": op_id,
                    "state": "RESERVED",
                },
                {"$set": {"state": "WRITTEN", "updated_at": time.time()}},
            )
        except Exception as exc:
            raise CoordinatorUnavailableError(f"Failed to mark key WRITTEN: {exc}") from exc

    def commit_unique_key(
        self, *, namespace: str, index_name: str, key_hash: str, op_id: str
    ) -> None:
        try:
            self.unique_keys.update_one(
                {
                    "namespace": namespace,
                    "index_name": index_name,
                    "key_hash": key_hash,
                    "op_id": op_id,
                },
                {"$set": {"state": "COMMITTED", "updated_at": time.time()}},
            )
        except Exception as exc:
            raise CoordinatorUnavailableError(f"Failed to commit unique key: {exc}") from exc

    def release_reserved_key(
        self, *, namespace: str, index_name: str, key_hash: str, op_id: str
    ) -> None:
        """Delete a key reservation ONLY if still in ``RESERVED`` state (definite pre-write abort)."""
        try:
            self.unique_keys.delete_one(
                {
                    "namespace": namespace,
                    "index_name": index_name,
                    "key_hash": key_hash,
                    "op_id": op_id,
                    "state": "RESERVED",
                }
            )
        except Exception as exc:
            raise CoordinatorUnavailableError(f"Failed to release reserved key: {exc}") from exc

    def delete_committed_keys_for_doc(self, namespace: str, doc_id_hash: str) -> None:
        try:
            self.unique_keys.delete_many({"namespace": namespace, "doc_id_hash": doc_id_hash})
            self.document_owners.delete_one({"namespace": namespace, "doc_id_hash": doc_id_hash})
        except Exception as exc:
            raise CoordinatorUnavailableError(f"Failed to delete keys for doc: {exc}") from exc

    def reconcile_unique_reservations(
        self,
        namespace: str,
        doc_exists_fn: Callable[[str, str], bool],
    ) -> dict[str, int]:
        """Reconcile interrupted ``RESERVED`` / ``WRITTEN`` keys against target clusters.

        Never releases an uncertain reservation based on timeout/TTL alone; verifies
        actual document presence on ``cluster_id`` first.
        """
        self.ensure_indexes()
        promoted = 0
        cleaned = 0
        try:
            pending = list(
                self.unique_keys.find(
                    {"namespace": namespace, "state": {"$in": ["RESERVED", "WRITTEN"]}}
                )
            )
            for rec in pending:
                cid = rec["cluster_id"]
                doc_id_hash = rec["doc_id_hash"]
                if doc_exists_fn(cid, doc_id_hash):
                    self.unique_keys.update_one(
                        {"_id": rec["_id"]},
                        {"$set": {"state": "COMMITTED", "updated_at": time.time()}},
                    )
                    promoted += 1
                elif rec["state"] == "RESERVED":
                    op_doc = self.operations.find_one({"_id": rec.get("op_id")})
                    if op_doc is not None and op_doc.get("state") in ("FAILED", "ABORTED"):
                        self.unique_keys.delete_one({"_id": rec["_id"], "state": "RESERVED"})
                        cleaned += 1
            return {"promoted": promoted, "cleaned": cleaned}
        except Exception as exc:
            raise CoordinatorUnavailableError(f"Reconciliation failed: {exc}") from exc

    # ------------------------------------------------------------------
    # Document Ownership Tracking
    # ------------------------------------------------------------------

    def record_owner(self, namespace: str, doc_id: Any, cluster_id: str, epoch: int = 1) -> None:
        doc_id_hash = hashlib.sha256(normalize_hash_key(doc_id)).hexdigest()
        try:
            self.document_owners.update_one(
                {"namespace": namespace, "doc_id_hash": doc_id_hash},
                {
                    "$set": {
                        "doc_id": doc_id,
                        "cluster_id": cluster_id,
                        "epoch": epoch,
                        "updated_at": time.time(),
                    }
                },
                upsert=True,
            )
        except Exception as exc:
            raise CoordinatorUnavailableError(f"Failed to record document owner: {exc}") from exc

    def get_owner(self, namespace: str, doc_id: Any) -> str | None:
        doc_id_hash = hashlib.sha256(normalize_hash_key(doc_id)).hexdigest()
        try:
            rec = self.document_owners.find_one({"namespace": namespace, "doc_id_hash": doc_id_hash})
            return str(rec["cluster_id"]) if rec is not None else None
        except Exception as exc:
            raise CoordinatorUnavailableError(f"Failed to look up document owner: {exc}") from exc

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._owns_client:
            with contextlib.suppress(Exception):
                self._client.close()
