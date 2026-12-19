"""Streaming memory and throughput benchmark for MultiCursor."""

from __future__ import annotations

import time
import tracemalloc
from typing import TYPE_CHECKING

import pytest
from tests.integration.conftest import TEST_DB

if TYPE_CHECKING:
    from pymongomulti import MultiMongoClient

pytestmark = [pytest.mark.integration, pytest.mark.benchmark]


def test_sorted_cursor_bounded_memory_benchmark(multi_client: MultiMongoClient) -> None:
    col = multi_client[TEST_DB]["bench"]
    total_docs = 6000
    batch = [{"_id": i, "val": (i * 7919) % total_docs, "pad": "x" * 200} for i in range(total_docs)]
    col.insert_many(batch, ordered=False)

    tracemalloc.start()
    t0 = time.perf_counter()
    count = 0
    prev = -1
    with col.find({}).sort("val", 1).batch_size(200) as cursor:
        for doc in cursor:
            assert doc["val"] >= prev
            prev = doc["val"]
            count += 1
    elapsed = time.perf_counter() - t0
    _current, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    assert count == total_docs
    # Peak Python memory during streaming merge should stay well below full dataset size
    assert peak < 15 * 1024 * 1024, f"Peak memory too high: {peak / (1024 * 1024):.2f} MiB"
    print(f"\nStreamed {total_docs} sorted docs in {elapsed:.3f}s, peak={peak / 1024:.1f} KiB")
