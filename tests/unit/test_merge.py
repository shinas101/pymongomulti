"""Unit tests for BSON comparison, projection adjustment, and k-way merge."""

from __future__ import annotations

import datetime as dt
import math

import pytest
from bson import Binary, Decimal128, Int64, MaxKey, MinKey, ObjectId, Regex, Timestamp
from hypothesis import given
from hypothesis import strategies as st

from pymongomulti.errors import UnsupportedOperationError
from pymongomulti.merge import (
    bson_compare,
    kway_merge_iters,
    normalize_sort_spec,
    prepare_sort_projection,
    strip_injected_fields,
)


def test_bson_type_order() -> None:
    ordered = [
        MinKey(),
        None,
        float("nan"),
        float("-inf"),
        -100,
        Int64(-5),
        Decimal128("3.14"),
        10,
        float("inf"),
        "alpha",
        "beta",
        {"a": 1},
        {"a": 2},
        Binary(b"\x01"),
        Binary(b"\x01\x02"),
        ObjectId("000000000000000000000001"),
        ObjectId("000000000000000000000002"),
        False,
        True,
        dt.datetime(2020, 1, 1, tzinfo=dt.timezone.utc),
        dt.datetime(2021, 1, 1),
        Timestamp(100, 1),
        Timestamp(100, 2),
        Regex("abc"),
        MaxKey(),
    ]
    for i in range(len(ordered) - 1):
        assert bson_compare(ordered[i], ordered[i + 1]) == -1
        assert bson_compare(ordered[i + 1], ordered[i]) == 1
    for item in ordered:
        assert bson_compare(item, item) == 0


def test_bson_bool_not_confused_with_int() -> None:
    # In Python isinstance(True, int) is True; in BSON numbers sort before booleans!
    assert bson_compare(1, False) == -1
    assert bson_compare(True, 999999) == 1


def test_bson_rejects_array_sorting() -> None:
    with pytest.raises(UnsupportedOperationError, match="array"):
        bson_compare([1, 2], [3, 4])


def test_kway_merge_compound_sort_skip_limit() -> None:
    c1 = [
        {"_id": 1, "score": 10, "name": "a"},
        {"_id": 4, "score": 10, "name": "d"},
        {"_id": 7, "score": 5},  # missing name -> None (lowest)
    ]
    c2 = [
        {"_id": 2, "score": 20, "name": "b"},
        {"_id": 5, "score": 10, "name": "c"},
    ]
    c3 = [
        {"_id": 3, "score": 10, "name": "b"},
    ]

    sort_spec = normalize_sort_spec([("score", -1), ("name", 1)])
    # Sort c1, c2, c3 according to sort_spec
    from pymongomulti.merge import extract_sort_key

    c1.sort(key=lambda d: extract_sort_key(d, sort_spec))
    c2.sort(key=lambda d: extract_sort_key(d, sort_spec))
    c3.sort(key=lambda d: extract_sort_key(d, sort_spec))

    merged = list(kway_merge_iters([iter(c1), iter(c2), iter(c3)], sort_spec, skip=1, limit=3))
    assert [d["_id"] for d in merged] == [1, 3, 5]


@given(
    lists=st.lists(
        st.lists(st.integers(min_value=-1000, max_value=1000), max_size=20),
        min_size=1,
        max_size=5,
    ),
    skip=st.integers(min_value=0, max_value=10),
    limit=st.integers(min_value=0, max_value=20),
    direction=st.sampled_from([1, -1]),
)
def test_kway_merge_matches_global_sort_property(
    lists: list[list[int]],
    skip: int,
    limit: int,
    direction: int,
) -> None:
    sort_spec = normalize_sort_spec("v", direction)
    sorted_iters = []
    all_vals: list[int] = []
    for lst in lists:
        s = sorted(lst, reverse=(direction == -1))
        sorted_iters.append(iter([{"v": x} for x in s]))
        all_vals.extend(lst)

    expected = sorted(all_vals, reverse=(direction == -1))
    expected = expected[skip : skip + limit] if limit > 0 else expected[skip:]
    actual = [d["v"] for d in kway_merge_iters(sorted_iters, sort_spec, skip=skip, limit=limit)]
    assert actual == expected


def test_prepare_and_strip_sort_projection() -> None:
    sort_spec = normalize_sort_spec([("_id", -1), ("age", 1)])
    proj, injected = prepare_sort_projection({"_id": 0, "name": 1}, sort_spec)
    assert proj == {"_id": 1, "name": 1, "age": 1}
    assert set(injected) == {"_id", "age"}

    doc = {"_id": 123, "name": "Alice", "age": 30}
    strip_injected_fields(doc, injected)
    assert doc == {"name": "Alice"}


def test_prepare_sort_projection_exclusion() -> None:
    sort_spec = normalize_sort_spec("age", 1)
    proj, injected = prepare_sort_projection({"age": 0, "secret": 0}, sort_spec)
    assert proj == {"secret": 0}
    assert injected == ("age",)

    doc = {"_id": 1, "name": "Bob", "age": 42}
    strip_injected_fields(doc, injected)
    assert doc == {"_id": 1, "name": "Bob"}


def test_nan_comparison() -> None:
    assert math.isnan(float("nan"))
    assert bson_compare(float("nan"), float("-inf")) == -1
    assert bson_compare(None, float("nan")) == -1
