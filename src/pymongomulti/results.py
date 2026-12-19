"""PyMongo-compatible distributed result objects for PyMongoMulti."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from pymongo.errors import InvalidOperation

from pymongomulti.errors import WriteOutcome


@dataclass(frozen=True, slots=True)
class MultiInsertOneResult:
    """Result of a distributed ``insert_one`` operation."""

    inserted_id: Any
    acknowledged: bool
    cluster_id: str
    raw_result: Any = None
    cluster_results: dict[str, Any] = field(default_factory=dict)
    errors: dict[str, Exception] = field(default_factory=dict)
    outcomes: dict[str, WriteOutcome] = field(default_factory=dict)
    is_partial: bool = False

    def __post_init__(self) -> None:
        if not self.cluster_results and self.raw_result is not None:
            object.__setattr__(self, "cluster_results", {self.cluster_id: self.raw_result})
        if not self.outcomes:
            object.__setattr__(
                self,
                "outcomes",
                {self.cluster_id: WriteOutcome.SUCCEEDED if not self.errors else WriteOutcome.FAILED},
            )


@dataclass(frozen=True, slots=True)
class MultiInsertManyResult:
    """Result of a distributed ``insert_many`` operation."""

    inserted_ids: list[Any]
    acknowledged: bool
    cluster_results: dict[str, Any] = field(default_factory=dict)
    errors: dict[str, Exception] = field(default_factory=dict)
    outcomes: dict[str, WriteOutcome] = field(default_factory=dict)
    is_partial: bool = False


@dataclass(frozen=True, slots=True)
class MultiUpdateResult:
    """Result of a distributed ``update_one``, ``update_many``, or ``replace_one`` operation."""

    acknowledged: bool
    _matched_count: int | None
    _modified_count: int | None
    _upserted_id: Any = None
    upserted_ids: dict[str, Any] = field(default_factory=dict)
    raw_results: dict[str, Any] = field(default_factory=dict)
    cluster_results: dict[str, Any] = field(default_factory=dict)
    errors: dict[str, Exception] = field(default_factory=dict)
    outcomes: dict[str, WriteOutcome] = field(default_factory=dict)
    is_partial: bool = False

    def __post_init__(self) -> None:
        if not self.cluster_results and self.raw_results:
            object.__setattr__(self, "cluster_results", dict(self.raw_results))
        elif not self.raw_results and self.cluster_results:
            object.__setattr__(self, "raw_results", dict(self.cluster_results))

    @property
    def matched_count(self) -> int:
        if not self.acknowledged or self._matched_count is None:
            raise InvalidOperation(
                "matched_count is unavailable because the write was unacknowledged or outcome is unknown."
            )
        return self._matched_count

    @property
    def modified_count(self) -> int:
        if not self.acknowledged or self._modified_count is None:
            raise InvalidOperation(
                "modified_count is unavailable because the write was unacknowledged or outcome is unknown."
            )
        return self._modified_count

    @property
    def upserted_id(self) -> Any:
        if not self.acknowledged:
            raise InvalidOperation(
                "upserted_id is unavailable because the write was unacknowledged."
            )
        return self._upserted_id


@dataclass(frozen=True, slots=True)
class MultiDeleteResult:
    """Result of a distributed ``delete_one`` or ``delete_many`` operation."""

    acknowledged: bool
    _deleted_count: int | None
    raw_results: dict[str, Any] = field(default_factory=dict)
    cluster_results: dict[str, Any] = field(default_factory=dict)
    errors: dict[str, Exception] = field(default_factory=dict)
    outcomes: dict[str, WriteOutcome] = field(default_factory=dict)
    is_partial: bool = False

    def __post_init__(self) -> None:
        if not self.cluster_results and self.raw_results:
            object.__setattr__(self, "cluster_results", dict(self.raw_results))
        elif not self.raw_results and self.cluster_results:
            object.__setattr__(self, "raw_results", dict(self.cluster_results))

    @property
    def deleted_count(self) -> int:
        if not self.acknowledged or self._deleted_count is None:
            raise InvalidOperation(
                "deleted_count is unavailable because the write was unacknowledged or outcome is unknown."
            )
        return self._deleted_count


@dataclass(frozen=True, slots=True)
class MultiBulkWriteResult:
    """Result of a distributed ``bulk_write`` operation."""

    acknowledged: bool
    _inserted_count: int | None
    _matched_count: int | None
    _modified_count: int | None
    _deleted_count: int | None
    _upserted_count: int | None
    upserted_ids: dict[int, Any] = field(default_factory=dict)
    cluster_results: dict[str, Any] = field(default_factory=dict)
    errors: dict[str, Exception] = field(default_factory=dict)
    outcomes: dict[str, WriteOutcome] = field(default_factory=dict)
    is_partial: bool = False

    @property
    def inserted_count(self) -> int:
        if not self.acknowledged or self._inserted_count is None:
            raise InvalidOperation("inserted_count is unavailable for unacknowledged/unknown write.")
        return self._inserted_count

    @property
    def matched_count(self) -> int:
        if not self.acknowledged or self._matched_count is None:
            raise InvalidOperation("matched_count is unavailable for unacknowledged/unknown write.")
        return self._matched_count

    @property
    def modified_count(self) -> int:
        if not self.acknowledged or self._modified_count is None:
            raise InvalidOperation("modified_count is unavailable for unacknowledged/unknown write.")
        return self._modified_count

    @property
    def deleted_count(self) -> int:
        if not self.acknowledged or self._deleted_count is None:
            raise InvalidOperation("deleted_count is unavailable for unacknowledged/unknown write.")
        return self._deleted_count

    @property
    def upserted_count(self) -> int:
        if not self.acknowledged or self._upserted_count is None:
            raise InvalidOperation("upserted_count is unavailable for unacknowledged/unknown write.")
        return self._upserted_count
