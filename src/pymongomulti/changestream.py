"""Multiplexed change streams across independent MongoDB clusters."""

from __future__ import annotations

import contextlib
import logging
import queue
import random
import threading
import time
from collections.abc import Iterator, Mapping, Sequence
from typing import Any

from pymongo.errors import OperationFailure

from pymongomulti.document import wrap_document
from pymongomulti.errors import ChangeStreamRecoveryError, PartialReadError

logger = logging.getLogger("pymongomulti.changestream")

_EXPIRED_TOKEN_CODES = frozenset({260, 280, 286})  # InvalidResumeToken / ChangeStreamHistoryLost


def is_expired_resume_token_error(exc: Exception) -> bool:
    """Return ``True`` if ``exc`` indicates a change stream resume token is no longer valid."""
    if not isinstance(exc, OperationFailure):
        return False
    if exc.code in _EXPIRED_TOKEN_CODES:
        return True
    msg = str(exc).lower()
    return "resume token" in msg or "change stream history lost" in msg or "invalidate" in msg


class MultiChangeStream:
    """Multiplexed change stream reading from one native stream per cluster.

    Delivers events at-least-once with per-cluster ordering, bounded backpressure
    queues, independent resume tokens, and exponential backoff reconnection.
    Does not guarantee global chronological ordering across independent clusters.
    """

    def __init__(
        self,
        watch_fn_by_cluster: Mapping[str, Any],
        *,
        pipeline: Sequence[Mapping[str, Any]] | None = None,
        full_document: str | None = None,
        resume_after: Mapping[str, Any] | None = None,
        max_await_time_ms: int | None = None,
        batch_size: int | None = None,
        max_queue_size: int = 1024,
        max_retries: int = 5,
        base_backoff: float = 0.25,
        max_backoff: float = 10.0,
        failure_policy: str = "strict",
        track_source: bool = True,
        **kwargs: Any,
    ) -> None:
        if max_queue_size < 1:
            raise ValueError("max_queue_size must be >= 1.")
        if max_retries < 0:
            raise ValueError("max_retries must be >= 0.")

        self._watch_fns = dict(watch_fn_by_cluster)
        self._pipeline = list(pipeline) if pipeline is not None else None
        self._full_document = full_document
        self._max_await_time_ms = max_await_time_ms
        self._batch_size = batch_size
        self._extra_kwargs = dict(kwargs)
        self._max_retries = max_retries
        self._base_backoff = base_backoff
        self._max_backoff = max_backoff
        self._failure_policy = failure_policy
        self._track_source = track_source

        # Accept either {"tokens": {...}} checkpoint dict or direct {cluster_id: token}.
        raw_tokens = resume_after.get("tokens", resume_after) if resume_after else {}
        self._tokens_lock = threading.Lock()
        self._resume_tokens: dict[str, Any] = {
            cid: raw_tokens.get(cid) for cid in self._watch_fns
        }

        self._queue: queue.Queue[tuple[str, Any, Exception | None]] = queue.Queue(
            maxsize=max_queue_size
        )
        self._stop_event = threading.Event()
        self._streams_lock = threading.Lock()
        self._native_streams: dict[str, Any] = {}
        self._threads: list[threading.Thread] = []
        self._errors: dict[str, Exception] = {}
        self._active_workers = len(self._watch_fns)
        self._active_lock = threading.Lock()
        self._started = False
        self._closed = False

    @property
    def resume_token(self) -> dict[str, Any]:
        """Snapshot of per-cluster resume tokens."""
        with self._tokens_lock:
            return dict(self._resume_tokens)

    @property
    def errors(self) -> dict[str, Exception]:
        with self._tokens_lock:
            return dict(self._errors)

    def checkpoint(self) -> dict[str, Any]:
        """Return a JSON/BSON-serializable distributed checkpoint."""
        return {
            "tokens": self.resume_token,
            "updated_at": time.time(),
        }

    def _put_event(self, item: tuple[str, Any, Exception | None]) -> bool:
        while not self._stop_event.is_set():
            try:
                self._queue.put(item, timeout=0.1)
                return True
            except queue.Full:
                continue
        return False

    def _worker_done(self) -> None:
        with self._active_lock:
            self._active_workers -= 1
            if self._active_workers == 0:
                with contextlib.suppress(queue.Full):
                    self._queue.put_nowait(("__eof__", None, None))

    def _run_cluster_stream(self, cid: str) -> None:
        retries = 0
        try:
            while not self._stop_event.is_set():
                with self._tokens_lock:
                    token = self._resume_tokens.get(cid)
                watch_kwargs: dict[str, Any] = dict(self._extra_kwargs)
                if self._full_document is not None:
                    watch_kwargs["full_document"] = self._full_document
                if token is not None:
                    watch_kwargs["resume_after"] = token
                if self._max_await_time_ms is not None:
                    watch_kwargs["max_await_time_ms"] = self._max_await_time_ms
                if self._batch_size is not None:
                    watch_kwargs["batch_size"] = self._batch_size

                stream = None
                try:
                    stream = self._watch_fns[cid](self._pipeline, **watch_kwargs)
                    with self._streams_lock:
                        self._native_streams[cid] = stream
                    retries = 0
                    for event in stream:
                        if self._stop_event.is_set():
                            return
                        if isinstance(event, Mapping) and "_id" in event:
                            with self._tokens_lock:
                                self._resume_tokens[cid] = event["_id"]
                        wrapped = wrap_document(dict(event), cid, track_source=self._track_source)
                        if not self._put_event((cid, wrapped, None)):
                            return
                    # Stream ended cleanly (e.g., invalidate)
                    return
                except Exception as exc:
                    if self._stop_event.is_set():
                        return
                    if is_expired_resume_token_error(exc):
                        err = ChangeStreamRecoveryError(
                            f"Resume token expired or history lost on cluster {cid!r}: {exc}",
                            cluster_id=cid,
                            cause=exc,
                        )
                        with self._tokens_lock:
                            self._errors[cid] = err
                        self._put_event((cid, None, err))
                        return
                    if retries >= self._max_retries:
                        with self._tokens_lock:
                            self._errors[cid] = exc
                        self._put_event((cid, None, exc))
                        return
                    retries += 1
                    delay = min(self._max_backoff, self._base_backoff * (2 ** (retries - 1)))
                    delay *= 0.5 + random.random() * 0.5
                    logger.warning(
                        "Change stream on %s failed (%s); retrying in %.2fs (%d/%d)",
                        cid,
                        exc,
                        delay,
                        retries,
                        self._max_retries,
                    )
                    self._stop_event.wait(delay)
                finally:
                    if stream is not None:
                        with contextlib.suppress(Exception):
                            stream.close()
                        with self._streams_lock:
                            self._native_streams.pop(cid, None)
        finally:
            self._worker_done()

    def _start(self) -> None:
        if self._started:
            return
        self._started = True
        for cid in self._watch_fns:
            t = threading.Thread(
                target=self._run_cluster_stream,
                args=(cid,),
                name=f"pymongomulti-watch-{cid}",
                daemon=True,
            )
            self._threads.append(t)
            t.start()

    def __iter__(self) -> Iterator[Any]:
        self._start()
        return self

    def __next__(self) -> Any:
        if self._closed:
            raise StopIteration
        self._start()
        while True:
            cid, event, err = self._queue.get()
            if cid == "__eof__":
                with self._tokens_lock:
                    errs = dict(self._errors)
                if errs and len(errs) == len(self._watch_fns):
                    raise PartialReadError(
                        "All cluster change streams failed.", errors=errs
                    )
                raise StopIteration
            if err is not None:
                if isinstance(err, ChangeStreamRecoveryError) or self._failure_policy == "strict":
                    self.close()
                    if isinstance(err, ChangeStreamRecoveryError):
                        raise err
                    raise PartialReadError(
                        f"Change stream failed on cluster {cid!r}: {err}",
                        errors={cid: err},
                    ) from err
                continue
            return event

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._stop_event.set()
        with self._streams_lock:
            streams = list(self._native_streams.values())
            self._native_streams.clear()
        for s in streams:
            with contextlib.suppress(Exception):
                s.close()
        for t in self._threads:
            t.join(timeout=1.0)
        self._threads.clear()

    def __enter__(self) -> MultiChangeStream:
        self._start()
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()
