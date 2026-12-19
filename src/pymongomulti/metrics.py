"""Lightweight, thread-safe observability metrics for PyMongoMulti."""

from __future__ import annotations

import threading
from dataclasses import dataclass


@dataclass(slots=True)
class _ClusterCounters:
    reads: int = 0
    writes: int = 0
    errors: int = 0
    failovers: int = 0
    total_latency_ms: float = 0.0


class MetricsRecorder:
    """Thread-safe per-cluster operation counters and latency tracker."""

    def __init__(self, cluster_ids: tuple[str, ...]) -> None:
        self._lock = threading.Lock()
        self._clusters: dict[str, _ClusterCounters] = {
            cid: _ClusterCounters() for cid in cluster_ids
        }

    def add_cluster(self, cluster_id: str) -> None:
        with self._lock:
            self._clusters.setdefault(cluster_id, _ClusterCounters())

    def record_read(self, cluster_id: str, latency_ms: float, *, ok: bool = True) -> None:
        with self._lock:
            c = self._clusters.setdefault(cluster_id, _ClusterCounters())
            c.reads += 1
            c.total_latency_ms += latency_ms
            if not ok:
                c.errors += 1

    def record_write(
        self, cluster_id: str, latency_ms: float, *, ok: bool = True, failover: bool = False
    ) -> None:
        with self._lock:
            c = self._clusters.setdefault(cluster_id, _ClusterCounters())
            c.writes += 1
            c.total_latency_ms += latency_ms
            if not ok:
                c.errors += 1
            if failover:
                c.failovers += 1

    def snapshot(self) -> dict[str, object]:
        with self._lock:
            total_reads = sum(c.reads for c in self._clusters.values())
            total_writes = sum(c.writes for c in self._clusters.values())
            total_errors = sum(c.errors for c in self._clusters.values())
            total_failovers = sum(c.failovers for c in self._clusters.values())
            total_ops = total_reads + total_writes
            total_lat = sum(c.total_latency_ms for c in self._clusters.values())
            per_cluster = {
                cid: {
                    "reads": c.reads,
                    "writes": c.writes,
                    "errors": c.errors,
                    "failovers": c.failovers,
                    "avg_latency_ms": (
                        round(c.total_latency_ms / (c.reads + c.writes), 3)
                        if (c.reads + c.writes) > 0
                        else 0.0
                    ),
                }
                for cid, c in self._clusters.items()
            }
            return {
                "read_count": total_reads,
                "write_count": total_writes,
                "error_count": total_errors,
                "failover_count": total_failovers,
                "avg_latency_ms": round(total_lat / total_ops, 3) if total_ops > 0 else 0.0,
                "clusters": per_cluster,
            }
