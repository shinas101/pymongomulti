"""Dictionary-compatible document wrapper with out-of-band source cluster metadata."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Mapping


class TrackedDocument(dict[str, Any]):
    """A ``dict`` subclass carrying the originating cluster identifier in ``.source``.

    The source metadata is stored as an instance attribute outside the dictionary's
    key-value mapping, so BSON serialization, ``dict`` equality, key iteration, and
    field lookups remain identical to a plain ``dict``.

    Note on custom ``document_class``:
        When ``track_source=True`` (the default), plain ``dict`` documents returned
        by PyMongo are wrapped in ``TrackedDocument``. If a user configures a custom
        ``document_class`` on ``MongoClient``, set ``track_source=False`` to receive
        unmodified instances of that custom class.
    """

    __slots__ = ("_source",)

    def __init__(self, mapping: Mapping[str, Any] | None = None, *, source: str | None = None) -> None:
        if mapping is not None:
            super().__init__(mapping)
        else:
            super().__init__()
        self._source = source

    @property
    def source(self) -> str | None:
        """Cluster identifier where this document was read from."""
        return self._source

    def copy(self) -> TrackedDocument:
        """Return a shallow copy preserving ``.source``."""
        return TrackedDocument(self, source=self._source)

    def __reduce__(self) -> tuple[Any, ...]:
        return (self.__class__, (dict(self),), {"_source": self._source})

    def __setstate__(self, state: dict[str, Any]) -> None:
        self._source = state.get("_source")


def wrap_document(doc: Any, source: str, *, track_source: bool = True) -> Any:
    """Wrap a document with ``TrackedDocument`` if source tracking is enabled."""
    if not track_source or doc is None:
        return doc
    if isinstance(doc, TrackedDocument):
        return TrackedDocument(doc, source=source)
    if isinstance(doc, dict):
        return TrackedDocument(doc, source=source)
    return doc


def unwrap_document(doc: Mapping[str, Any]) -> dict[str, Any]:
    """Return a plain ``dict`` copy of a document without any wrapper."""
    if isinstance(doc, TrackedDocument):
        return dict(doc)
    return dict(doc)
