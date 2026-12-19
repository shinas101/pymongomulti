"""BSON-accurate comparison, projection adjustment, and O(N log K) k-way merge."""

from __future__ import annotations

import datetime as dt
import heapq
import math
import re
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from bson import Binary, Decimal128, Int64, MaxKey, MinKey, ObjectId, Regex, Timestamp

from pymongomulti.errors import UnsupportedOperationError

SortSpec = tuple[tuple[str, int], ...]

_MISSING = object()
_EMPTY_ARRAY = object()

_SUPPORTED_COLLATION_KEYS = frozenset({"locale", "strength", "caseLevel", "numericOrdering"})


def build_collator(collation: Mapping[str, Any] | None) -> Any | None:
    """Build an optional ``PyICU`` collator matching supported MongoDB collation options.

    Returns ``None`` for ``None`` or ``"simple"`` locale. Raises
    ``UnsupportedOperationError`` if a non-simple collation is requested without
    ``PyICU`` installed or with unsupported collation options.
    """
    if collation is None:
        return None
    locale = collation.get("locale")
    if not locale or locale == "simple":
        return None

    unsupported_keys = set(collation.keys()) - _SUPPORTED_COLLATION_KEYS
    if unsupported_keys:
        raise UnsupportedOperationError(
            f"Collation option(s) {sorted(unsupported_keys)} are not supported for "
            "distributed sorting across clusters."
        )

    try:
        import icu  # type: ignore[import-not-found]
    except ImportError as exc:
        raise UnsupportedOperationError(
            f"Non-simple collation ({locale!r}) with distributed sort across multiple "
            "clusters requires the optional 'PyICU' package."
        ) from exc

    collator = icu.Collator.createInstance(icu.Locale(str(locale)))
    strength = collation.get("strength")
    if strength is not None:
        strength_map = {
            1: icu.Collator.PRIMARY,
            2: icu.Collator.SECONDARY,
            3: icu.Collator.TERTIARY,
            4: icu.Collator.QUATERNARY,
            5: icu.Collator.IDENTICAL,
        }
        if strength not in strength_map:
            raise UnsupportedOperationError(f"Unsupported collation strength: {strength!r}.")
        collator.setStrength(strength_map[strength])

    if "caseLevel" in collation:
        collator.setAttribute(
            icu.UCollAttribute.CASE_LEVEL,
            icu.UCollAttributeValue.ON if collation["caseLevel"] else icu.UCollAttributeValue.OFF,
        )
    if "numericOrdering" in collation:
        collator.setAttribute(
            icu.UCollAttribute.NUMERIC_COLLATION,
            icu.UCollAttributeValue.ON
            if collation["numericOrdering"]
            else icu.UCollAttributeValue.OFF,
        )
    return collator


def normalize_sort_spec(
    key_or_list: str | Sequence[tuple[str, int]] | Mapping[str, int],
    direction: int | None = None,
) -> SortSpec:
    """Normalize a PyMongo sort specification into ``((field, direction), ...)``."""
    if isinstance(key_or_list, str):
        dir_val = 1 if direction is None else direction
        if dir_val not in (1, -1):
            raise UnsupportedOperationError(
                f"Unsupported sort direction {dir_val!r} for field {key_or_list!r}; expected 1 or -1."
            )
        return ((key_or_list, dir_val),)

    if direction is not None:
        raise ValueError("direction cannot be specified when key_or_list is a sequence or mapping.")

    items = list(key_or_list.items()) if isinstance(key_or_list, Mapping) else list(key_or_list)
    if not items:
        raise ValueError("sort specification must not be empty.")

    normalized: list[tuple[str, int]] = []
    for item in items:
        if not isinstance(item, (tuple, list)) or len(item) != 2:
            raise UnsupportedOperationError(f"Invalid sort item {item!r}.")
        field, dir_val = item
        if not isinstance(field, str) or not field:
            raise UnsupportedOperationError(f"Sort field must be a non-empty string, got {field!r}.")
        if dir_val not in (1, -1):
            raise UnsupportedOperationError(
                f"Unsupported sort direction {dir_val!r} for field {field!r}; "
                "only ascending (1) and descending (-1) sorts are supported."
            )
        normalized.append((field, dir_val))
    return tuple(normalized)


def _bson_type_rank(value: Any) -> int:
    """Return MongoDB BSON type comparison rank (0 = lowest, 12 = highest)."""
    if isinstance(value, MinKey):
        return 0
    if value is None or value is _MISSING:
        return 1
    if isinstance(value, bool):
        return 8
    if isinstance(value, (int, float, Int64, Decimal128)):
        return 2
    if isinstance(value, str):
        return 3
    if isinstance(value, Mapping):
        return 4
    if isinstance(value, (list, tuple)):
        raise UnsupportedOperationError(
            "Sorting on array values across clusters is not supported."
        )
    if isinstance(value, (bytes, bytearray, Binary)):
        return 6
    if isinstance(value, ObjectId):
        return 7
    if isinstance(value, dt.datetime):
        return 9
    if isinstance(value, Timestamp):
        return 10
    if isinstance(value, (Regex, re.Pattern)):
        return 11
    if isinstance(value, MaxKey):
        return 12
    raise UnsupportedOperationError(
        f"Unsupported BSON type for distributed sorting: {type(value).__name__}."
    )


def _to_decimal(value: int | float | Int64 | Decimal128) -> tuple[bool, Decimal]:
    """Convert numeric value to ``(is_nan, Decimal)``."""
    if isinstance(value, Decimal128):
        dec = value.to_decimal()
        return dec.is_nan(), dec
    if isinstance(value, float):
        if math.isnan(value):
            return True, Decimal("NaN")
        return False, Decimal.from_float(value)
    return False, Decimal(int(value))


def _compare_numbers(a: Any, b: Any) -> int:
    if isinstance(a, (int, Int64)) and isinstance(b, (int, Int64)):
        ia, ib = int(a), int(b)
        return (ia > ib) - (ia < ib)
    nan_a, dec_a = _to_decimal(a)
    nan_b, dec_b = _to_decimal(b)
    if nan_a and nan_b:
        return 0
    if nan_a:
        return -1
    if nan_b:
        return 1
    return (dec_a > dec_b) - (dec_a < dec_b)


def _compare_dates(a: dt.datetime, b: dt.datetime) -> int:
    ua = a.replace(tzinfo=dt.timezone.utc) if a.tzinfo is None else a.astimezone(dt.timezone.utc)
    ub = b.replace(tzinfo=dt.timezone.utc) if b.tzinfo is None else b.astimezone(dt.timezone.utc)
    return (ua > ub) - (ua < ub)


def bson_compare(a: Any, b: Any) -> int:
    """Compare two BSON values according to MongoDB's BSON comparison order.

    Returns ``-1`` if ``a < b``, ``0`` if ``a == b``, ``1`` if ``a > b``.
    """
    rank_a = _bson_type_rank(a)
    rank_b = _bson_type_rank(b)
    if rank_a != rank_b:
        return -1 if rank_a < rank_b else 1

    if rank_a in (0, 1, 12):  # MinKey, Null/Missing, MaxKey
        return 0
    if rank_a == 2:
        return _compare_numbers(a, b)
    if rank_a == 3:
        return int(a > b) - int(a < b)
    if rank_a == 4:
        items_a = list(a.items())
        items_b = list(b.items())
        for (ka, va), (kb, vb) in zip(items_a, items_b, strict=False):
            if ka != kb:
                return -1 if str(ka) < str(kb) else 1
            cmp_v = bson_compare(va, vb)
            if cmp_v != 0:
                return cmp_v
        return (len(items_a) > len(items_b)) - (len(items_a) < len(items_b))
    if rank_a == 6:
        sub_a = a.subtype if isinstance(a, Binary) else 0
        sub_b = b.subtype if isinstance(b, Binary) else 0
        ba, bb = bytes(a), bytes(b)
        if len(ba) != len(bb):
            return -1 if len(ba) < len(bb) else 1
        if sub_a != sub_b:
            return -1 if sub_a < sub_b else 1
        return int(ba > bb) - int(ba < bb)
    if rank_a == 7:
        return int(a.binary > b.binary) - int(a.binary < b.binary)
    if rank_a == 8:
        return (bool(a) > bool(b)) - (bool(a) < bool(b))
    if rank_a == 9:
        return _compare_dates(a, b)
    if rank_a == 10:
        ta, tb = (a.time, a.inc), (b.time, b.inc)
        return (ta > tb) - (ta < tb)
    if rank_a == 11:
        pa = a.pattern if isinstance(a, (Regex, re.Pattern)) else str(a)
        pb = b.pattern if isinstance(b, (Regex, re.Pattern)) else str(b)
        if pa != pb:
            return -1 if pa < pb else 1
        fa = str(a.flags)
        fb = str(b.flags)
        return (fa > fb) - (fa < fb)
    return 0  # pragma: no cover


def _extract_sort_candidates(cur: Any, parts: list[str], idx: int) -> list[Any]:
    """Extract all candidate sort values along ``parts[idx:]``, expanding arrays."""
    if isinstance(cur, list):
        if not cur:
            return [_EMPTY_ARRAY]
        out: list[Any] = []
        for elem in cur:
            out.extend(_extract_sort_candidates(elem, parts, idx))
        return out or [_EMPTY_ARRAY]

    if idx >= len(parts):
        return [cur]

    part = parts[idx]
    if isinstance(cur, Mapping) and part in cur:
        return _extract_sort_candidates(cur[part], parts, idx + 1)
    return [_MISSING]


def _normalize_for_sort(value: Any, collator: Any = None) -> tuple[int, Any]:
    """Precompute ``(bson_rank, normalized_comparable)`` once per document for fast heap sifts."""
    if value is _EMPTY_ARRAY:
        return 0, 1
    rank = _bson_type_rank(value)
    if rank == 0:
        return 0, 0
    if rank in (1, 12):
        return rank, None
    if rank == 2:
        if isinstance(value, (int, Int64)):
            return rank, (1, int(value))
        nan_v, dec_v = _to_decimal(value)
        return rank, (0, 0) if nan_v else (1, dec_v)
    if rank == 3 and collator is not None:
        return rank, collator.getSortKey(value)
    if rank == 6:
        sub = value.subtype if isinstance(value, Binary) else 0
        raw = bytes(value)
        return rank, (len(raw), sub, raw)
    if rank == 7:
        return rank, value.binary
    if rank == 8:
        return rank, bool(value)
    if rank == 9:
        aware = (
            value.replace(tzinfo=dt.timezone.utc)
            if value.tzinfo is None
            else value.astimezone(dt.timezone.utc)
        )
        return rank, aware
    if rank == 10:
        return rank, (value.time, value.inc)
    if rank == 11:
        pat = value.pattern if isinstance(value, (Regex, re.Pattern)) else str(value)
        return rank, (pat, str(value.flags))
    return rank, value


def _compare_normalized(a: tuple[int, Any], b: tuple[int, Any]) -> int:
    ra, va = a
    rb, vb = b
    if ra != rb:
        return -1 if ra < rb else 1
    if ra == 0:
        return int(va > vb) - int(va < vb)
    if ra in (1, 12):
        return 0
    if ra == 4:
        return bson_compare(va, vb)
    return int(va > vb) - int(va < vb)


@dataclass(slots=True)
class BSONSortKey:
    """Comparable sort key wrapper respecting BSON order and per-field direction."""

    values: tuple[tuple[int, Any], ...]
    directions: tuple[int, ...]

    def __lt__(self, other: BSONSortKey) -> bool:
        for val_a, val_b, direction in zip(
            self.values, other.values, self.directions, strict=True
        ):
            cmp_res = _compare_normalized(val_a, val_b)
            if cmp_res != 0:
                return (cmp_res < 0) if direction == 1 else (cmp_res > 0)
        return False

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, BSONSortKey):
            return False
        return all(
            _compare_normalized(a, b) == 0 for a, b in zip(self.values, other.values, strict=True)
        )


def _extract_field_sort_val(
    doc: Mapping[str, Any], path: str, direction: int, collator: Any = None
) -> tuple[int, Any]:
    parts = path.split(".")
    candidates = _extract_sort_candidates(doc, parts, 0)
    if len(candidates) == 1:
        return _normalize_for_sort(candidates[0], collator=collator)
    # MongoDB array sort semantics: min element for ascending, max element for descending.
    normalized = [_normalize_for_sort(c, collator=collator) for c in candidates]
    best = normalized[0]
    for item in normalized[1:]:
        cmp_res = _compare_normalized(item, best)
        if (direction == 1 and cmp_res < 0) or (direction == -1 and cmp_res > 0):
            best = item
    return best


def extract_sort_key(
    doc: Mapping[str, Any], sort_spec: SortSpec, collator: Any = None
) -> BSONSortKey:
    """Extract a pre-normalized ``BSONSortKey`` from ``doc`` according to ``sort_spec``."""
    values = tuple(
        _extract_field_sort_val(doc, field, direction, collator=collator)
        for field, direction in sort_spec
    )
    directions = tuple(direction for _, direction in sort_spec)
    return BSONSortKey(values=values, directions=directions)


def prepare_sort_projection(
    projection: Mapping[str, Any] | Sequence[str] | None,
    sort_spec: SortSpec | None,
) -> tuple[dict[str, Any] | None, tuple[str, ...]]:
    """Adjust projection so all sort fields are available during merge without leaking them.

    Returns ``(adjusted_projection, injected_fields)``.
    """
    if projection is None:
        return None, ()

    if isinstance(projection, (list, tuple)):
        proj: dict[str, Any] = dict.fromkeys(projection, 1)
    elif isinstance(projection, Mapping):
        proj = dict(projection)
    else:
        raise UnsupportedOperationError(f"Unsupported projection type: {type(projection).__name__}.")

    if not sort_spec or not proj:
        return proj, ()

    # Reject projection operators that cannot be safely rewritten around sort keys.
    for k, v in proj.items():
        if str(k).startswith("$") or (isinstance(v, Mapping) and any(str(op).startswith("$") for op in v)):
            raise UnsupportedOperationError(
                f"Projection operator in {k!r} cannot be safely combined with distributed sort."
            )

    non_id_values = [v for k, v in proj.items() if k != "_id"]
    is_inclusion = any(bool(v) for v in non_id_values) if non_id_values else (proj.get("_id") in (1, True))

    injected: list[str] = []
    for field, _ in sort_spec:
        if is_inclusion:
            if field == "_id":
                if proj.get("_id") in (0, False):
                    proj["_id"] = 1
                    injected.append("_id")
            else:
                # Check if field or any parent prefix is already included.
                parts = field.split(".")
                already = any(".".join(parts[:i]) in proj and bool(proj[".".join(parts[:i])]) for i in range(1, len(parts) + 1))
                if not already:
                    proj[field] = 1
                    injected.append(field)
        else:
            # Exclusion projection
            parts = field.split(".")
            for i in range(1, len(parts) + 1):
                prefix = ".".join(parts[:i])
                if prefix in proj and proj[prefix] in (0, False):
                    del proj[prefix]
                    injected.append(prefix)

    return proj, tuple(injected)


def strip_injected_fields(doc: Any, injected_fields: Sequence[str]) -> Any:
    """Remove internally requested sort fields from a returned document."""
    if not injected_fields or not isinstance(doc, dict):
        return doc
    for field in injected_fields:
        if "." not in field:
            doc.pop(field, None)
        else:
            parts = field.split(".")
            cur: Any = doc
            for part in parts[:-1]:
                if isinstance(cur, dict) and part in cur:
                    cur = cur[part]
                else:
                    cur = None
                    break
            if isinstance(cur, dict):
                cur.pop(parts[-1], None)
    return doc


def kway_merge_iters(
    iterators: Sequence[Iterator[Any]],
    sort_spec: SortSpec,
    *,
    skip: int = 0,
    limit: int = 0,
    collator: Any = None,
) -> Iterator[Any]:
    """Lazily merge K pre-sorted iterators in O(N log K) time and O(K) auxiliary memory.

    ``limit == 0`` means unlimited.
    """
    heap: list[tuple[BSONSortKey, int, int, Any]] = []
    seq = 0

    for cluster_idx, it in enumerate(iterators):
        try:
            doc = next(it)
        except StopIteration:
            continue
        key = extract_sort_key(doc, sort_spec, collator=collator)
        heapq.heappush(heap, (key, cluster_idx, seq, doc))
        seq += 1

    skipped = 0
    yielded = 0
    while heap:
        _key, cluster_idx, _seq, doc = heapq.heappop(heap)
        try:
            nxt = next(iterators[cluster_idx])
        except StopIteration:
            pass
        else:
            nxt_key = extract_sort_key(nxt, sort_spec, collator=collator)
            heapq.heappush(heap, (nxt_key, cluster_idx, seq, nxt))
            seq += 1

        if skipped < skip:
            skipped += 1
            continue

        yield doc
        yielded += 1
        if limit > 0 and yielded >= limit:
            break
