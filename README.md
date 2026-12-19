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

## Operating Modes

- **Lightweight Mode (Default)**: Zero extra infrastructure; `pymongo` is the only runtime dependency. Supports distributed CRUD, lazy BSON k-way sorting, global deduplication, aggregation (`$lookup`, `$graphLookup`, `$facet`, `$unionWith`, `$setWindowFields`, `$merge`, `$out`), federated Atlas `$search`, multiplexed `watch()` change streams, and automatic storage-quota failover.
- **Coordinated Mode (Optional)**: Pass `coordinator_uri=...` (an existing or dedicated MongoDB URI) to enable global unique indexes (`global_unique=True`), 4096 virtual partitions, fenced data rebalancing (`rebalance()`, `drain_cluster()`, `add_cluster()`), optional replication (`replication_factor > 1`), coordinated upserts, optimistic sorted mutations, and durable `saga()` transactions.

---

## Capability Summary

See [docs/compatibility-matrix.md](docs/compatibility-matrix.md) for the full 5-tier matrix (**Fully supported**, **Supported with coordinator**, **Supported with restrictions**, **Experimental**, and **Fundamentally unsupported**).

- **Fully supported**: Sync/Async CRUD, lazy `O(N log K)` BSON sorting (including arrays), `deduplicate()`, `bulk_write()`, indexes, quota failover, `health()`/`stats()`.
- **Supported with coordinator**: `create_index(..., global_unique=True)`, `rebalance()`, `drain_cluster()`, coordinated `upsert=True`, optimistic sorted mutations, durable `saga()` journal.
- **Supported with restrictions**: Coordinator-side aggregation (`$lookup`, `$graphLookup`, `$facet`, `$setWindowFields`, `$merge`, staged `$out`), `atlas_search()` (RRF fusion), `PyICU` non-simple collations, `watch()` (per-cluster ordering).
- **Fundamentally unsupported**: True cross-cluster ACID transactions or global snapshot MVCC across independent MongoDB deployments (use `client.start_session()` for per-cluster ACID or `client.saga()` for compensating workflows).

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
