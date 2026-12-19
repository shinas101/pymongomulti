# PyMongoMulti

A unified, PyMongo-compatible interface for interacting with multiple independent MongoDB clusters.

PyMongoMulti delegates connection pooling, authentication, BSON encoding, server selection, and native retries to `pymongo` while providing distributed read/write routing, BSON-accurate global sorting, automatic storage-quota failover, out-of-band document source tracking, and explicit failure semantics.

## Installation

Requires Python 3.10+ and `pymongo>=4.9,<5.0`.

```bash
# Install directly from GitHub
pip install git+https://github.com/shinas101/pymongomulti.git

# Or install from a local clone (editable for development)
git clone https://github.com/shinas101/pymongomulti.git
cd pymongomulti
pip install -e ".[dev]"
```

## Quick Start

```python
import os
from pymongomulti import MultiMongoClient

client = MultiMongoClient(
    [
        os.environ["MONGO_URI_1"],
        os.environ["MONGO_URI_2"],
        os.environ["MONGO_URI_3"],
    ],
    read_strategy="parallel",
    write_strategy="round_robin",
    failure_policy="strict",
    failover_on_full=True,
    max_workers=10,
    maxPoolSize=100,
    serverSelectionTimeoutMS=10000,
)

db = client["DDlinks"]
collection = db["directlinks"]

# Inserts automatically route via write_strategy (and fail over if a cluster is full)
collection.insert_one({"title": "Interstellar"})

# Reads attach out-of-band .source metadata without modifying the stored document
doc = collection.find_one({"title": "Interstellar"})
if doc is not None:
    print(doc, doc.source)  # e.g. "cluster_1"
    collection.on(doc.source).update_one({"_id": doc["_id"]}, {"$set": {"status": "alive"}})

# Lazy O(N log K) BSON-accurate globally sorted cursor
cursor = (
    collection.find({"status": "alive"})
    .sort("_id", -1)
    .skip(100)
    .limit(50)
    .batch_size(20)
)
for item in cursor:
    print(item, item.source)

result = collection.update_many(
    {"status": "pending"},
    {"$set": {"status": "alive"}},
)
print(result.matched_count, result.modified_count)

client.close()
```

### Named Clusters & Per-Cluster Options

```python
with MultiMongoClient(
    {
        "us_east": os.environ["MONGO_US_EAST_URI"],
        "eu_west": {
            "uri": os.environ["MONGO_EU_WEST_URI"],
            "maxPoolSize": 50,
        },
    },
    write_strategy="hash",
    hash_key="tenant_id",
) as client:
    native_client = client.on("us_east")
    native_db = client["app"].on("eu_west")
    native_col = client["app"]["users"].on("us_east")
```

### Native Async Support

`AsyncMultiMongoClient` wraps `pymongo.AsyncMongoClient` natively with `asyncio.Semaphore` bounded concurrency:

```python
from pymongomulti import AsyncMultiMongoClient

async with AsyncMultiMongoClient(uris) as client:
    col = client["app"]["items"]
    await col.insert_one({"name": "widget"})
    async for doc in col.find({}).sort("_id", -1).limit(10):
        print(doc, doc.source)
```

---

## What Is Possible (Supported)

- **Unified Sync & Async CRUD**: `find`, `find_one`, `count_documents`, `estimated_document_count`, `distinct`, `insert_one`, `insert_many`, `update_one`, `update_many`, `replace_one`, `delete_one`, `delete_many`, `find_one_and_update/replace/delete`, and `bulk_write` (with `BulkWriteError` index remapping).
- **Safe Single-Document Mutations**: `update_one`, `replace_one`, `delete_one`, and `find_one_and_*` run sequentially in deterministic cluster order and stop at the first match/deletion or ambiguous error.
- **Lazy Distributed Cursor**: Unsorted streaming plus `O(N log K)` time / `O(K)` auxiliary memory `heapq` k-way merge for global `sort()`, `skip()`, `limit()`, `batch_size()`, `hint()`, `max_time_ms()`, and safe projection handling.
- **Automatic Storage-Quota Failover**: When `failover_on_full=True` (default), `insert_one` automatically moves to the next cluster on space-quota / disk-full errors (`code: 8000` / `14031` / `12501` / `16807`) and caches a cooldown (`full_cluster_cooldown=60.0`).
- **Routing Strategies**:
  - Reads: `parallel`, `sequential`, `primary`, `first_match`.
  - Writes: `round_robin`, `random`, `primary`, `hash` (deterministic SHA-256), `least_used`, or custom callable.
- **Index Management**: `create_index`, `create_indexes`, `list_indexes`, `index_information`, `drop_index`, `drop_indexes` across all clusters.
- **Conservative Aggregation**: `aggregate()` supporting `$match`, `$project`, `$sort`, `$skip`, `$limit`, `$count`, and `$group` (`$sum`, `$min`, `$max`, `$count`, and exact sum+count `$avg` reduction).
- **Failure Policies & Credential Redaction**: `strict` (fail on any cluster error) and `partial` (allow incomplete reads with inspectable errors); URI credentials are always redacted in `repr()` and exceptions.
- **Native Escape Hatch**: `.on(cluster_id)` on client, database, and collection for single-cluster features (transactions, sessions, Atlas `$search`, `$lookup`, `explain()`).

---

## What Is NOT Possible (Limitations & Non-Goals)

- **No cross-cluster ACID transactions or `ClientSession`s** (rejected with `UnsupportedOperationError`; use `.on(cluster_id)`).
- **No globally enforced unique indexes** (`unique=True` is enforced per cluster only).
- **No cross-cluster snapshot consistency, automatic replication, or data rebalancing**.
- **No automatic deduplication** of identical documents or duplicate `_id`s across clusters (use `doc.source` to disambiguate).
- **No cross-cluster `$lookup`, `$graphLookup`, `$unionWith`, `$out`, `$merge`, `$facet`, or `$setWindowFields`** in `aggregate()`.
- **No distributed Atlas `$search` aggregation** out of the box (run `col.on(cid).aggregate([{"$search": ...}])` per cluster).
- **No array-value sorting or non-simple collations** in multi-cluster sorted queries (`UnsupportedOperationError`).
- **No ambiguous `upsert=True` or cross-cluster `sort` on single-document mutations** (requires `.on(cluster_id)` or deterministic `hash` key equality).
- **No unacknowledged writes** (`w=0`) on coordinated distributed write operations.
- **No `watch()` change streams** globally (use `col.on(cluster_id).watch()`).

---

## Testing

```bash
# Unit tests, lint, and type checking (no MongoDB required)
pytest tests/unit -v
ruff check src tests
mypy src

# Integration tests & streaming benchmark (requires Docker)
docker compose up -d --wait
pytest tests/integration -v
pytest tests/benchmarks -v
docker compose down -v
```

## Documentation

- [Project Structure & File Reference](docs/project-structure.md)
- [Compatibility Matrix](docs/compatibility-matrix.md)
- [Migration Guide from PyMongo](docs/migration-guide.md)
- [Architecture & Performance](docs/architecture.md)
