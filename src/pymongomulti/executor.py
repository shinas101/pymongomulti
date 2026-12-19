"""Bounded thread-pool executor for concurrent cluster operations."""

from __future__ import annotations

import threading
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from typing import TYPE_CHECKING, TypeVar

from pymongomulti.errors import MultiMongoError

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

T = TypeVar("T")
R = TypeVar("R")


class BoundedExecutor:
    """Thread-safe, bounded ``ThreadPoolExecutor`` wrapper shared by a ``MultiMongoClient``.

    Limits both worker threads and in-flight submissions, prevents nested-submission
    deadlocks, and supports idempotent shutdown.
    """

    def __init__(self, max_workers: int, *, max_pending: int | None = None) -> None:
        if max_workers < 1:
            raise ValueError("max_workers must be >= 1.")
        self._max_workers = max_workers
        self._max_pending = max_pending if max_pending is not None else max_workers * 4
        self._semaphore = threading.Semaphore(self._max_pending)
        self._pool = ThreadPoolExecutor(
            max_workers=max_workers,
            thread_name_prefix="pymongomulti",
        )
        self._worker_local = threading.local()
        self._lock = threading.Lock()
        self._closed = False

    @property
    def max_workers(self) -> int:
        return self._max_workers

    @property
    def closed(self) -> bool:
        with self._lock:
            return self._closed

    def _is_worker_thread(self) -> bool:
        return getattr(self._worker_local, "executor_id", None) == id(self)

    def _run_with_marker(self, fn: Callable[..., R], *args: object, **kwargs: object) -> R:
        self._worker_local.executor_id = id(self)
        try:
            return fn(*args, **kwargs)
        finally:
            self._worker_local.executor_id = None

    def submit(self, fn: Callable[..., R], *args: object, **kwargs: object) -> Future[R]:
        """Submit a task to the bounded pool, or run inline if already on a worker thread."""
        with self._lock:
            if self._closed:
                raise MultiMongoError("Cannot submit tasks after MultiMongoClient has been closed.")

        if self._is_worker_thread():
            fut: Future[R] = Future()
            try:
                fut.set_result(fn(*args, **kwargs))
            except BaseException as exc:
                fut.set_exception(exc)
            return fut

        self._semaphore.acquire()
        try:
            with self._lock:
                if self._closed:
                    raise MultiMongoError(
                        "Cannot submit tasks after MultiMongoClient has been closed."
                    )
                def _run() -> R:
                    return self._run_with_marker(fn, *args, **kwargs)

                future = self._pool.submit(_run)
        except BaseException:
            self._semaphore.release()
            raise

        future.add_done_callback(lambda _f: self._semaphore.release())
        return future

    def map_clusters(
        self,
        cluster_ids: Iterable[str],
        fn: Callable[[str], R],
        *,
        timeout: float | None = None,
    ) -> dict[str, tuple[R | None, Exception | None]]:
        """Execute ``fn(cluster_id)`` across clusters concurrently and collect results/errors.

        Returns a dict mapping each ``cluster_id`` to ``(result, None)`` on success or
        ``(None, exception)`` on failure/timeout.
        """
        ids = list(cluster_ids)
        if not ids:
            return {}

        if len(ids) == 1 or self._is_worker_thread():
            outcomes: dict[str, tuple[R | None, Exception | None]] = {}
            for cid in ids:
                try:
                    outcomes[cid] = (fn(cid), None)
                except Exception as exc:
                    outcomes[cid] = (None, exc)
            return outcomes

        futures: dict[Future[R], str] = {}
        outcomes = {}
        try:
            for cid in ids:
                fut = self.submit(fn, cid)
                futures[fut] = cid

            for fut in as_completed(list(futures.keys()), timeout=timeout):
                cid = futures[fut]
                try:
                    outcomes[cid] = (fut.result(), None)
                except Exception as exc:
                    outcomes[cid] = (None, exc)
        except TimeoutError as exc:
            for fut, cid in futures.items():
                if cid not in outcomes:
                    fut.cancel()
                    outcomes[cid] = (None, exc)
        return outcomes

    def shutdown(self, *, wait: bool = True, cancel_futures: bool = False) -> None:
        """Idempotently shut down the underlying thread pool."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
        self._pool.shutdown(wait=wait, cancel_futures=cancel_futures)
