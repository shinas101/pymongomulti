"""Lazy and bounded-memory global document deduplication."""

from __future__ import annotations

import contextlib
import os
import sqlite3
import tempfile
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal

from pymongo.errors import DuplicateKeyError

from pymongomulti.errors import MultiMongoError, UnsupportedOperationError
from pymongomulti.strategies.write import _extract_dotted, normalize_hash_key

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping, Sequence

DedupStrategy = Literal["first", "last", "error"]
MissingKeyPolicy = Literal["include", "ignore", "error"]

_MISSING_SENTINEL = b"\xff__pymongomulti_missing__"


@dataclass(frozen=True, slots=True)
class DeduplicationConfig:
    """Configuration for cursor-level global document deduplication."""

    keys: tuple[str, ...]
    strategy: DedupStrategy = "first"
    missing: MissingKeyPolicy = "include"
    max_keys: int | None = None
    memory_limit_mb: float | None = None
    disk_spill: bool = False

    def __post_init__(self) -> None:
        if not self.keys:
            raise ValueError("Deduplication requires at least one key field.")
        if self.strategy not in ("first", "last", "error"):
            raise UnsupportedOperationError(
                f"Unsupported deduplication strategy {self.strategy!r}; "
                "expected 'first', 'last', or 'error'."
            )
        if self.missing not in ("include", "ignore", "error"):
            raise UnsupportedOperationError(
                f"Unsupported missing-key policy {self.missing!r}; "
                "expected 'include', 'ignore', or 'error'."
            )
        if self.max_keys is not None and self.max_keys < 1:
            raise ValueError("max_keys must be >= 1 when specified.")
        if self.memory_limit_mb is not None and self.memory_limit_mb <= 0:
            raise ValueError("memory_limit_mb must be > 0 when specified.")


def normalize_dedup_keys(key: str | Sequence[str]) -> tuple[str, ...]:
    """Normalize a single key name or sequence of key names into a tuple."""
    if isinstance(key, str):
        if not key:
            raise ValueError("Deduplication key must be non-empty.")
        return (key,)
    keys = tuple(key)
    if not keys or any(not isinstance(k, str) or not k for k in keys):
        raise ValueError("Deduplication keys must be non-empty strings.")
    return keys


def extract_dedup_key_bytes(
    doc: Mapping[str, Any],
    keys: tuple[str, ...],
    missing: MissingKeyPolicy,
) -> bytes | None:
    """Extract canonical, collision-safe BSON key bytes for ``doc``.

    Returns ``None`` when ``missing == 'ignore'`` and any key component is absent.
    """
    parts: list[bytes] = []
    for k in keys:
        found, val = _extract_dotted(doc, k)
        if not found:
            if missing == "error":
                raise MultiMongoError(
                    f"Document is missing required deduplication key {k!r}."
                )
            if missing == "ignore":
                return None
            parts.append(_MISSING_SENTINEL)
        else:
            encoded = normalize_hash_key(val)
            parts.append(len(encoded).to_bytes(4, "big") + encoded)
    return b"".join(parts)


class _SpillKeySet:
    """In-memory key set that optionally spills to a temporary SQLite database."""

    def __init__(self, max_in_memory: int | None, disk_spill: bool) -> None:
        self._max_in_memory = max_in_memory
        self._disk_spill = disk_spill
        self._mem: set[bytes] = set()
        self._db_path: str | None = None
        self._conn: sqlite3.Connection | None = None

    def _ensure_db(self) -> sqlite3.Connection:
        if self._conn is None:
            fd, path = tempfile.mkstemp(prefix="pymongomulti_dedup_", suffix=".sqlite")
            os.close(fd)
            self._db_path = path
            conn = sqlite3.connect(path)
            conn.execute("CREATE TABLE seen (k BLOB PRIMARY KEY)")
            self._conn = conn
        return self._conn

    def add_if_absent(self, key: bytes) -> bool:
        """Return ``True`` if ``key`` was not yet seen and record it; ``False`` if duplicate."""
        if key in self._mem:
            return False
        if self._conn is not None:
            row = self._conn.execute("SELECT 1 FROM seen WHERE k = ?", (key,)).fetchone()
            if row is not None:
                return False
            self._conn.execute("INSERT INTO seen (k) VALUES (?)", (key,))
            return True

        if self._max_in_memory is not None and len(self._mem) >= self._max_in_memory:
            if not self._disk_spill:
                raise MultiMongoError(
                    f"Deduplication exceeded in-memory limit of {self._max_in_memory} keys "
                    "and disk_spill=False."
                )
            conn = self._ensure_db()
            conn.executemany("INSERT OR IGNORE INTO seen (k) VALUES (?)", [(k,) for k in self._mem])
            self._mem.clear()
            conn.execute("INSERT INTO seen (k) VALUES (?)", (key,))
            return True

        self._mem.add(key)
        return True

    def close(self) -> None:
        self._mem.clear()
        if self._conn is not None:
            with contextlib.suppress(Exception):
                self._conn.close()
            self._conn = None
        if self._db_path is not None:
            with contextlib.suppress(OSError):
                os.unlink(self._db_path)
            self._db_path = None


def resolve_max_keys(config: DeduplicationConfig) -> int | None:
    """Convert ``memory_limit_mb`` (~128 bytes/key estimate) or ``max_keys`` to a key cap."""
    if config.max_keys is not None:
        return config.max_keys
    if config.memory_limit_mb is not None:
        return max(1, int((config.memory_limit_mb * 1024 * 1024) // 128))
    return None


def deduplicate_iter(
    docs: Iterator[Any],
    config: DeduplicationConfig,
) -> Iterator[Any]:
    """Deduplicate a stream of documents according to ``config``.

    - ``first``: lazy streaming, yields the first document for each key.
    - ``error``: lazy streaming, raises ``DuplicateKeyError`` on duplicate keys.
    - ``last``: blocking, buffers the last document per key before yielding in
      insertion order of keys.
    """
    max_keys = resolve_max_keys(config)

    if config.strategy == "last":
        # Blocking strategy: must consume the full stream to know the final occurrence.
        seen_docs: dict[bytes, Any] = {}
        keyed_count = 0
        for seq, doc in enumerate(docs):
            key_bytes = extract_dedup_key_bytes(doc, config.keys, config.missing)
            if key_bytes is None:
                # Preserve exact stream position for missing="ignore" documents.
                seen_docs[b"\xfe__pass__" + seq.to_bytes(8, "big")] = doc
                continue
            if key_bytes not in seen_docs:
                if max_keys is not None and keyed_count >= max_keys:
                    raise MultiMongoError(
                        f"Deduplication strategy 'last' exceeded max_keys={max_keys}."
                    )
                keyed_count += 1
            seen_docs.pop(key_bytes, None)
            seen_docs[key_bytes] = doc
        yield from seen_docs.values()
        return

    seen = _SpillKeySet(max_keys, config.disk_spill)
    try:
        for doc in docs:
            key_bytes = extract_dedup_key_bytes(doc, config.keys, config.missing)
            if key_bytes is None:
                yield doc
                continue
            if seen.add_if_absent(key_bytes):
                yield doc
            elif config.strategy == "error":
                raise DuplicateKeyError(
                    f"Duplicate document encountered for deduplication key(s) {config.keys!r}."
                )
    finally:
        seen.close()
