"""Unit tests for Phase 1: global deduplication, array sorting, PyICU collation, $unionWith."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest
from pymongo.errors import DuplicateKeyError

from pymongomulti import AsyncMultiMongoClient, MultiMongoClient
from pymongomulti.dedup import DeduplicationConfig, deduplicate_iter
from pymongomulti.document import TrackedDocument
from pymongomulti.errors import MultiMongoError, UnsupportedOperationError
from pymongomulti.merge import extract_sort_key, kway_merge_iters, normalize_sort_spec


def test_dedup_first_last_error_and_missing_policies() -> None:
    docs = [
        TrackedDocument({"_id": 1, "title": "A", "year": 2020}, source="c1"),
        TrackedDocument({"_id": 2, "title": "A", "year": 2020}, source="c2"),
        TrackedDocument({"_id": 3, "title": "B", "year": 2021}, source="c1"),
    ]

    first = list(
        deduplicate_iter(iter(docs), DeduplicationConfig(keys=("title", "year"), strategy="first"))
    )
    assert [(d["_id"], d.source) for d in first] == [(1, "c1"), (3, "c1")]

    last = list(
        deduplicate_iter(iter(docs), DeduplicationConfig(keys=("title", "year"), strategy="last"))
    )
    assert [(d["_id"], d.source) for d in last] == [(2, "c2"), (3, "c1")]

    with pytest.raises(DuplicateKeyError):
        list(
            deduplicate_iter(
                iter(docs), DeduplicationConfig(keys=("title", "year"), strategy="error")
            )
        )

    # Missing key policies
    with_missing = [
        {"_id": 1},
        {"_id": 2},
        {"_id": 3, "tag": "x"},
        {"_id": 4, "tag": "x"},
    ]
    inc = list(
        deduplicate_iter(iter(with_missing), DeduplicationConfig(keys=("tag",), missing="include"))
    )
    assert [d["_id"] for d in inc] == [1, 3]

    ign = list(
        deduplicate_iter(iter(with_missing), DeduplicationConfig(keys=("tag",), missing="ignore"))
    )
    assert [d["_id"] for d in ign] == [1, 2, 3]

    # strategy="last" with missing="ignore" preserves stream position of passthrough docs
    mixed = [
        {"_id": 1, "tag": "A"},
        {"_id": 2},
        {"_id": 3, "tag": "A"},
    ]
    ign_last = list(
        deduplicate_iter(
            iter(mixed), DeduplicationConfig(keys=("tag",), strategy="last", missing="ignore")
        )
    )
    assert [d["_id"] for d in ign_last] == [2, 3]

    with pytest.raises(MultiMongoError, match="missing"):
        list(
            deduplicate_iter(
                iter(with_missing), DeduplicationConfig(keys=("tag",), missing="error")
            )
        )


def test_dedup_disk_spill_and_memory_limit() -> None:
    docs = [{"_id": i % 5, "v": i} for i in range(25)]
    out = list(
        deduplicate_iter(
            iter(docs),
            DeduplicationConfig(keys=("_id",), max_keys=2, disk_spill=True),
        )
    )
    assert [d["_id"] for d in out] == [0, 1, 2, 3, 4]

    with pytest.raises(MultiMongoError, match="disk_spill=False"):
        list(
            deduplicate_iter(
                iter(docs),
                DeduplicationConfig(keys=("_id",), max_keys=2, disk_spill=False),
            )
        )


def test_cursor_deduplicate_before_skip_and_limit() -> None:
    with MultiMongoClient(
        ["mongodb://localhost:27017/", "mongodb://localhost:27018/"]
    ) as client:
        col = client["db"]["col"]
        c1_docs = [{"_id": 1, "k": "a"}, {"_id": 2, "k": "b"}, {"_id": 3, "k": "c"}]
        c2_docs = [{"_id": 1, "k": "a"}, {"_id": 4, "k": "d"}]

        cur1 = MagicMock()
        cur1.__iter__ = lambda _s: iter(c1_docs)
        cur2 = MagicMock()
        cur2.__iter__ = lambda _s: iter(c2_docs)

        mcol1 = MagicMock()
        mcol1.find.return_value = cur1
        mcol2 = MagicMock()
        mcol2.find.return_value = cur2

        client._clients["cluster_1"] = MagicMock(__getitem__=lambda _s, _n: MagicMock(__getitem__=lambda _s2, _n2: mcol1))
        client._clients["cluster_2"] = MagicMock(__getitem__=lambda _s, _n: MagicMock(__getitem__=lambda _s2, _n2: mcol2))

        res = list(col.find({}).deduplicate("_id").skip(1).limit(2))
        assert [d["_id"] for d in res] == [2, 3]


def test_sync_cursor_sort_then_dedup_last_preserves_sorted_order() -> None:
    with MultiMongoClient(
        ["mongodb://localhost:27017/", "mongodb://localhost:27018/"]
    ) as client:
        col = client["db"]["col"]
        c1_docs = [{"_id": 1, "key": "A", "rank": 1}, {"_id": 3, "key": "A", "rank": 3}]
        c2_docs = [{"_id": 2, "key": "B", "rank": 2}]

        def _make_cur(docs):
            cur = MagicMock()
            cur.sort.return_value = cur
            cur.limit.return_value = cur
            cur.__iter__ = lambda _s: iter(docs)
            return cur

        mcol1 = MagicMock(find=MagicMock(side_effect=lambda *_a, **_kw: _make_cur(c1_docs)))
        mcol2 = MagicMock(find=MagicMock(side_effect=lambda *_a, **_kw: _make_cur(c2_docs)))
        client._clients["cluster_1"] = MagicMock(
            __getitem__=lambda _s, _n: MagicMock(__getitem__=lambda _s2, _n2: mcol1)
        )
        client._clients["cluster_2"] = MagicMock(
            __getitem__=lambda _s, _n: MagicMock(__getitem__=lambda _s2, _n2: mcol2)
        )

        all_last = list(col.find({}).sort("rank", 1).deduplicate("key", strategy="last"))
        assert [(d["key"], d["rank"]) for d in all_last] == [("B", 2), ("A", 3)]

        first_one = list(col.find({}).sort("rank", 1).deduplicate("key", strategy="last").limit(1))
        assert [(d["key"], d["rank"]) for d in first_one] == [("B", 2)]


async def test_async_cursor_sort_then_dedup_last_preserves_sorted_order() -> None:
    async with AsyncMultiMongoClient(
        ["mongodb://localhost:27017/", "mongodb://localhost:27018/"]
    ) as client:
        col = client["db"]["col"]
        c1_docs = [{"_id": 1, "key": "A", "rank": 1}, {"_id": 3, "key": "A", "rank": 3}]
        c2_docs = [{"_id": 2, "key": "B", "rank": 2}]

        class _FakeAsyncCur:
            def __init__(self, docs):
                self._docs = list(docs)
                self._idx = 0

            def sort(self, *_a, **_kw):
                return self

            def limit(self, *_a, **_kw):
                return self

            def __aiter__(self):
                return self

            async def __anext__(self):
                if self._idx >= len(self._docs):
                    raise StopAsyncIteration
                item = self._docs[self._idx]
                self._idx += 1
                return item

            async def close(self):
                pass

        mcol1 = MagicMock(find=MagicMock(side_effect=lambda *_a, **_kw: _FakeAsyncCur(c1_docs)))
        mcol2 = MagicMock(find=MagicMock(side_effect=lambda *_a, **_kw: _FakeAsyncCur(c2_docs)))
        client._clients["cluster_1"] = MagicMock(
            __getitem__=lambda _s, _n: MagicMock(__getitem__=lambda _s2, _n2: mcol1)
        )
        client._clients["cluster_2"] = MagicMock(
            __getitem__=lambda _s, _n: MagicMock(__getitem__=lambda _s2, _n2: mcol2)
        )

        all_last = [
            d async for d in col.find({}).sort("rank", 1).deduplicate("key", strategy="last")
        ]
        assert [(d["key"], d["rank"]) for d in all_last] == [("B", 2), ("A", 3)]

        first_one = [
            d
            async for d in col.find({}).sort("rank", 1).deduplicate("key", strategy="last").limit(1)
        ]
        assert [(d["key"], d["rank"]) for d in first_one] == [("B", 2)]


def test_array_sorting_ascending_descending_and_empty() -> None:
    # Ascending: uses min element; Descending: uses max element; Empty array sorts below None.
    docs = [
        {"_id": 1, "tags": [10, 2]},
        {"_id": 2, "tags": [5, 20]},
        {"_id": 3, "tags": []},
        {"_id": 4, "tags": None},
    ]
    asc_spec = normalize_sort_spec("tags", 1)
    asc_sorted = sorted(docs, key=lambda d: extract_sort_key(d, asc_spec))
    assert [d["_id"] for d in asc_sorted] == [3, 4, 1, 2]  # [] < None < 2 < 5

    desc_spec = normalize_sort_spec("tags", -1)
    desc_sorted = sorted(docs, key=lambda d: extract_sort_key(d, desc_spec))
    assert [d["_id"] for d in desc_sorted] == [2, 1, 4, 3]  # 20 > 10 > None > []

    # Nested dotted path into array of subdocuments
    nested = [
        {"_id": "a", "items": [{"price": 30}, {"price": 5}]},
        {"_id": "b", "items": [{"price": 10}]},
    ]
    nested_spec = normalize_sort_spec("items.price", 1)
    merged = list(
        kway_merge_iters([iter([nested[0]]), iter([nested[1]])], nested_spec)
    )
    assert [d["_id"] for d in merged] == ["a", "b"]


def test_collation_without_pyicu_raises_cleanly() -> None:
    with MultiMongoClient(
        ["mongodb://localhost:27017/", "mongodb://localhost:27018/"]
    ) as client:
        cur = client["db"]["col"].find({}, collation={"locale": "en"}).sort("name", 1)
        try:
            import icu  # noqa: F401
        except ImportError:
            with pytest.raises(UnsupportedOperationError, match="PyICU"):
                list(cur)
