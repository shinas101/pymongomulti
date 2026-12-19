"""MultiSession (per-cluster native sessions) and durable Saga transactions."""

from __future__ import annotations

import contextlib
import time
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from pymongomulti.errors import CompensationError, DistributedTransactionError

if TYPE_CHECKING:
    from pymongo.client_session import ClientSession

    from pymongomulti.client import MultiMongoClient
    from pymongomulti.collection import MultiCollection


class MultiSession:
    """Manages independent native PyMongo ``ClientSession``s per cluster.

    Native MongoDB ACID transactions are scoped per cluster via ``session.on(cluster_id)``.
    A ``ClientSession`` is never shared across different ``MongoClient`` instances.
    """

    def __init__(self, client: MultiMongoClient, **session_kwargs: Any) -> None:
        self._client = client
        self._kwargs = dict(session_kwargs)
        self._sessions: dict[str, ClientSession] = {}
        self._ended = False

    def on(self, cluster_id: str) -> ClientSession:
        """Return (lazily starting) the native ``ClientSession`` for ``cluster_id``."""
        if self._ended:
            raise DistributedTransactionError("MultiSession has already ended.")
        self._client.router.validate_cluster_id(cluster_id)
        if cluster_id not in self._sessions:
            self._sessions[cluster_id] = self._client.on(cluster_id).start_session(**self._kwargs)
        return self._sessions[cluster_id]

    def start_transaction(self, cluster_id: str, **kwargs: Any) -> None:
        self.on(cluster_id).start_transaction(**kwargs)

    def commit_transaction(self, cluster_id: str) -> None:
        if cluster_id in self._sessions:
            self._sessions[cluster_id].commit_transaction()

    def abort_transaction(self, cluster_id: str) -> None:
        if cluster_id in self._sessions:
            self._sessions[cluster_id].abort_transaction()

    def end_session(self) -> None:
        if self._ended:
            return
        self._ended = True
        for sess in self._sessions.values():
            with contextlib.suppress(Exception):
                sess.end_session()
        self._sessions.clear()

    def __enter__(self) -> MultiSession:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.end_session()


@dataclass(slots=True)
class _SagaStep:
    name: str
    compensate_fn: Callable[[], None]


class SagaTransaction:
    """Coordinated Saga workflow with durable journal and reverse compensation.

    Note: Sagas provide eventual atomicity via compensating actions, not true
    cross-cluster ACID isolation.
    """

    def __init__(self, client: MultiMongoClient, *, timeout: float | None = None) -> None:
        self._client = client
        self._timeout = timeout
        self._started_at = time.monotonic()
        self._tx_id = uuid.uuid4().hex
        self._steps: list[_SagaStep] = []
        self._closed = False

        coord = self._client.coordinator
        if coord is not None:
            coord.transactions.insert_one(
                {
                    "_id": self._tx_id,
                    "state": "IN_PROGRESS",
                    "steps": [],
                    "created_at": time.time(),
                    "updated_at": time.time(),
                }
            )

    @property
    def transaction_id(self) -> str:
        return self._tx_id

    def _check_deadline(self) -> None:
        if self._timeout is not None and (time.monotonic() - self._started_at) > self._timeout:
            raise DistributedTransactionError(
                f"Saga transaction {self._tx_id!r} exceeded timeout={self._timeout}s."
            )

    def _journal_step(self, step_name: str, metadata: Mapping[str, Any]) -> None:
        coord = self._client.coordinator
        if coord is not None:
            coord.transactions.update_one(
                {"_id": self._tx_id},
                {
                    "$push": {"steps": {"name": step_name, "meta": dict(metadata), "ts": time.time()}},
                    "$set": {"updated_at": time.time()},
                },
            )

    def insert_one(self, collection: MultiCollection, document: Mapping[str, Any]) -> Any:
        """Execute ``collection.insert_one`` and register automatic delete compensation."""
        self._check_deadline()
        res = collection.insert_one(document)
        cid = res.cluster_id
        ins_id = res.inserted_id
        self._journal_step("insert_one", {"ns": collection.full_name, "cluster_id": cid, "id": ins_id})
        self._steps.append(
            _SagaStep(
                name=f"insert_one:{collection.full_name}",
                compensate_fn=lambda: collection.on(cid).delete_one({"_id": ins_id}),  # type: ignore[arg-type]
            )
        )
        return res

    def update_one(
        self,
        collection: MultiCollection,
        filter: Mapping[str, Any],
        update: Mapping[str, Any],
        *,
        compensate: Mapping[str, Any] | Callable[[], None] | None = None,
    ) -> Any:
        """Execute ``collection.update_one`` and register ``compensate`` update or callable."""
        self._check_deadline()
        res = collection.update_one(filter, update)
        if res.matched_count == 0:
            raise DistributedTransactionError(
                f"Saga update_one matched 0 documents on {collection.full_name} for {filter!r}."
            )
        matched_cid = next(
            (cid for cid, r in res.raw_results.items() if getattr(r, "matched_count", 0) > 0),
            None,
        )
        self._journal_step("update_one", {"ns": collection.full_name, "cluster_id": matched_cid})
        if callable(compensate):
            self._steps.append(_SagaStep(name=f"update_one:{collection.full_name}", compensate_fn=compensate))
        elif isinstance(compensate, Mapping):
            comp_upd = dict(compensate)
            if matched_cid is not None:
                target_col = collection.on(matched_cid)
                self._steps.append(
                    _SagaStep(
                        name=f"update_one:{collection.full_name}",
                        compensate_fn=lambda: target_col.update_one(filter, comp_upd),  # type: ignore[arg-type]
                    )
                )
        return res

    def run_step(
        self,
        name: str,
        action: Callable[[], Any],
        compensate: Callable[[], None],
    ) -> Any:
        """Run an arbitrary saga step with an explicit compensation callback."""
        self._check_deadline()
        out = action()
        self._journal_step(name, {})
        self._steps.append(_SagaStep(name=name, compensate_fn=compensate))
        return out

    def commit(self) -> None:
        if self._closed:
            return
        self._closed = True
        coord = self._client.coordinator
        if coord is not None:
            coord.transactions.update_one(
                {"_id": self._tx_id},
                {"$set": {"state": "COMMITTED", "updated_at": time.time()}},
            )

    def rollback(self) -> None:
        """Execute registered compensations in reverse order."""
        if self._closed:
            return
        self._closed = True
        coord = self._client.coordinator
        if coord is not None:
            coord.transactions.update_one(
                {"_id": self._tx_id},
                {"$set": {"state": "COMPENSATING", "updated_at": time.time()}},
            )

        failures: dict[str, Exception] = {}
        for step in reversed(self._steps):
            try:
                step.compensate_fn()
            except Exception as exc:
                failures[step.name] = exc

        if failures:
            if coord is not None:
                coord.transactions.update_one(
                    {"_id": self._tx_id},
                    {
                        "$set": {
                            "state": "COMPENSATION_FAILED",
                            "errors": {k: str(v) for k, v in failures.items()},
                            "updated_at": time.time(),
                        }
                    },
                )
            raise CompensationError(
                f"Saga {self._tx_id!r} compensation failed on step(s): {', '.join(failures)}"
            )

        if coord is not None:
            coord.transactions.update_one(
                {"_id": self._tx_id},
                {"$set": {"state": "ROLLED_BACK", "updated_at": time.time()}},
            )

    def __enter__(self) -> SagaTransaction:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        if exc_type is not None:
            self.rollback()
        else:
            self.commit()
