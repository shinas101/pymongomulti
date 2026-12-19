"""Built-in insert/write routing strategies."""

from __future__ import annotations

import datetime as dt
import hashlib
import itertools
import random
import struct
import threading
import uuid
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any

from bson import Binary, Decimal128, Int64, ObjectId

from pymongomulti.errors import RoutingError

if TYPE_CHECKING:
    from pymongomulti.strategies.base import WriteContext


class RoundRobinWriteStrategy:
    """Thread-safe round-robin insert routing across configured clusters."""

    def __init__(self) -> None:
        self._counter = itertools.count()
        self._lock = threading.Lock()

    @property
    def name(self) -> str:
        return "round_robin"

    def select_cluster(self, context: WriteContext) -> str:
        if not context.cluster_ids:
            raise RoutingError("No clusters available for round_robin routing.")
        with self._lock:
            idx = next(self._counter)
        return context.cluster_ids[idx % len(context.cluster_ids)]

    def record_write(self, cluster_id: str, count: int = 1) -> None:
        pass


class RandomWriteStrategy:
    """Uniform random insert routing across configured clusters."""

    @property
    def name(self) -> str:
        return "random"

    def select_cluster(self, context: WriteContext) -> str:
        if not context.cluster_ids:
            raise RoutingError("No clusters available for random routing.")
        return random.choice(context.cluster_ids)

    def record_write(self, cluster_id: str, count: int = 1) -> None:
        pass


class PrimaryWriteStrategy:
    """Route all inserts to the designated primary cluster."""

    @property
    def name(self) -> str:
        return "primary"

    def select_cluster(self, context: WriteContext) -> str:
        if context.primary_cluster not in context.cluster_ids:
            raise RoutingError(
                f"Primary cluster {context.primary_cluster!r} is not in configured clusters."
            )
        return context.primary_cluster

    def record_write(self, cluster_id: str, count: int = 1) -> None:
        pass


def _extract_dotted(doc: Mapping[str, Any], path: str) -> tuple[bool, Any]:
    """Extract a possibly nested dotted field from a mapping."""
    if "." not in path:
        if path in doc:
            return True, doc[path]
        return False, None
    current: Any = doc
    for part in path.split("."):
        if isinstance(current, Mapping) and part in current:
            current = current[part]
        else:
            return False, None
    return True, current


def normalize_hash_key(value: Any) -> bytes:
    """Deterministically serialize a BSON/Python value to canonical bytes for hashing.

    Never uses Python's process-randomized ``hash()``.
    """
    if value is None:
        return b"\x00"
    if isinstance(value, bool):
        return b"\x01" + (b"\x01" if value else b"\x00")
    if isinstance(value, (int, Int64)):
        return b"\x02" + int(value).to_bytes(16, "big", signed=True)
    if isinstance(value, float):
        return b"\x03" + struct.pack(">d", value)
    if isinstance(value, Decimal128):
        return b"\x04" + str(value).encode("utf-8")
    if isinstance(value, str):
        encoded = value.encode("utf-8")
        return b"\x05" + len(encoded).to_bytes(4, "big") + encoded
    if isinstance(value, ObjectId):
        return b"\x06" + value.binary
    if isinstance(value, (bytes, bytearray, Binary)):
        raw = bytes(value)
        return b"\x07" + len(raw).to_bytes(4, "big") + raw
    if isinstance(value, uuid.UUID):
        return b"\x08" + value.bytes
    if isinstance(value, dt.datetime):
        aware = (
            value.replace(tzinfo=dt.timezone.utc)
            if value.tzinfo is None
            else value.astimezone(dt.timezone.utc)
        )
        return b"\x09" + struct.pack(">d", aware.timestamp())
    if isinstance(value, (list, tuple)):
        parts = [b"\x0a", len(value).to_bytes(4, "big")]
        for item in value:
            parts.append(normalize_hash_key(item))
        return b"".join(parts)
    if isinstance(value, Mapping):
        parts = [b"\x0b", len(value).to_bytes(4, "big")]
        for k in sorted(value.keys(), key=str):
            parts.append(normalize_hash_key(str(k)))
            parts.append(normalize_hash_key(value[k]))
        return b"".join(parts)
    raise RoutingError(f"Unsupported hash key type: {type(value).__name__}.")


class HashWriteStrategy:
    """Deterministic SHA-256 hash-based insert routing.

    Cluster selection is deterministic across processes and Python restarts for a fixed
    cluster list. Cluster membership changes remap keys according to ``digest % len(clusters)``.
    """

    def __init__(
        self,
        hash_key: str | Sequence[str] | Callable[[Mapping[str, Any]], Any] = "_id",
    ) -> None:
        self._hash_key = hash_key

    @property
    def name(self) -> str:
        return "hash"

    def _resolve_key_value(self, doc: Mapping[str, Any]) -> Any:
        if callable(self._hash_key):
            return self._hash_key(doc)
        if isinstance(self._hash_key, str):
            found, val = _extract_dotted(doc, self._hash_key)
            if not found:
                raise RoutingError(
                    f"Cannot hash-route document: key {self._hash_key!r} is missing."
                )
            return val
        if isinstance(self._hash_key, Sequence):
            values: list[Any] = []
            for key in self._hash_key:
                found, val = _extract_dotted(doc, key)
                if not found:
                    raise RoutingError(
                        f"Cannot hash-route document: composite key component {key!r} is missing."
                    )
                values.append(val)
            return tuple(values)
        raise RoutingError(f"Invalid hash_key specification: {self._hash_key!r}.")

    def select_cluster(self, context: WriteContext) -> str:
        if not context.cluster_ids:
            raise RoutingError("No clusters available for hash routing.")
        if context.document is None:
            raise RoutingError("Hash routing requires a document.")
        key_val = self._resolve_key_value(context.document)
        key_bytes = normalize_hash_key(key_val)
        digest = hashlib.sha256(key_bytes).digest()
        slot = int.from_bytes(digest[:8], "big") % len(context.cluster_ids)
        return context.cluster_ids[slot]

    def record_write(self, cluster_id: str, count: int = 1) -> None:
        pass


class LeastUsedWriteStrategy:
    """Route inserts to the cluster with the lowest cached insert count.

    Uses in-memory, thread-safe counters updated as writes are routed—avoiding
    database metadata queries on the write hot path.
    """

    def __init__(self, cluster_ids: Sequence[str] = ()) -> None:
        self._lock = threading.Lock()
        self._counts: dict[str, int] = dict.fromkeys(cluster_ids, 0)

    @property
    def name(self) -> str:
        return "least_used"

    def usage_stats(self) -> dict[str, int]:
        """Return a snapshot of cached per-cluster write counts."""
        with self._lock:
            return dict(self._counts)

    def select_cluster(self, context: WriteContext) -> str:
        if not context.cluster_ids:
            raise RoutingError("No clusters available for least_used routing.")
        with self._lock:
            for cid in context.cluster_ids:
                self._counts.setdefault(cid, 0)
            chosen = min(context.cluster_ids, key=lambda cid: self._counts[cid])
            self._counts[chosen] += 1
            return chosen

    def record_write(self, cluster_id: str, count: int = 1) -> None:
        with self._lock:
            self._counts[cluster_id] = self._counts.get(cluster_id, 0) + count


class CustomWriteStrategy:
    """Adapter for a user-supplied routing callable ``(doc, cluster_ids) -> cluster_id``."""

    def __init__(
        self,
        func: Callable[[Mapping[str, Any] | None, tuple[str, ...]], str],
    ) -> None:
        if not callable(func):
            raise RoutingError("Custom write strategy must be callable.")
        self._func = func

    @property
    def name(self) -> str:
        return "custom"

    def select_cluster(self, context: WriteContext) -> str:
        chosen = self._func(context.document, context.cluster_ids)
        if not isinstance(chosen, str) or chosen not in context.cluster_ids:
            raise RoutingError(
                f"Custom write router returned invalid cluster {chosen!r}; "
                f"expected one of {context.cluster_ids!r}."
            )
        return chosen

    def record_write(self, cluster_id: str, count: int = 1) -> None:
        pass
