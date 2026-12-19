"""Built-in read routing strategies."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence

    from pymongomulti.strategies.base import ReadContext


class ParallelReadStrategy:
    """Query all configured clusters concurrently."""

    @property
    def name(self) -> str:
        return "parallel"

    @property
    def is_parallel(self) -> bool:
        return True

    def select_clusters(self, context: ReadContext) -> Sequence[str]:
        return context.cluster_ids


class SequentialReadStrategy:
    """Query all configured clusters sequentially in deterministic order."""

    @property
    def name(self) -> str:
        return "sequential"

    @property
    def is_parallel(self) -> bool:
        return False

    def select_clusters(self, context: ReadContext) -> Sequence[str]:
        return context.cluster_ids


class PrimaryReadStrategy:
    """Query only the designated primary cluster."""

    @property
    def name(self) -> str:
        return "primary"

    @property
    def is_parallel(self) -> bool:
        return False

    def select_clusters(self, context: ReadContext) -> Sequence[str]:
        return (context.primary_cluster,)


class FirstMatchReadStrategy:
    """Query clusters sequentially and stop at the first matching result where applicable."""

    @property
    def name(self) -> str:
        return "first_match"

    @property
    def is_parallel(self) -> bool:
        return False

    def select_clusters(self, context: ReadContext) -> Sequence[str]:
        return context.cluster_ids
