# PyMongoMulti

**A unified, PyMongo-compatible client for operating multiple independent MongoDB clusters as one logical database.**

PyMongoMulti uses composition over `pymongo.MongoClient` and `pymongo.AsyncMongoClient`—delegating connection pooling, TLS, authentication, BSON encoding, server selection, and native retries directly to PyMongo while adding distributed routing, `O(N log K)` BSON-accurate global sorting, automatic storage-quota failover, and an optional MongoDB-backed coordinator for global uniqueness, partitioning, rebalancing, and Sagas.

---

## Design Philosophy

- **Zero mandatory infrastructure**: Lightweight mode requires only `pymongo>=4.9,<5.0`.
- **Correctness over magic**: Single-document mutations (`update_one`, `delete_one`, `replace_one`, `find_one_and_*`) execute sequentially in deterministic cluster order and stop at the first match—never concurrently across clusters.
- **Never hide uncertainty**: Ambiguous network/timeout errors raise `AmbiguousWriteError` immediately without unsafe blind retries; `strict` mode never returns silently incomplete reads.
- **Direct native escape hatch**: Drop down to the underlying PyMongo `MongoClient`, `Database`, or `Collection` at any time with `.on(cluster_id)`.

---

## Installation

Requires **Python 3.10+** and `pymongo>=4.9,<5.0`.

```bash
# From PyPI
pip install pymongomulti

# Or directly from GitHub
pip install git+https://github.com/shinas101/pymongomulti.git

# Optional: non-simple collation support for multi-cluster sorted queries
pip install PyICU
```

For local development:

```bash
git clone https://github.com/shinas101/pymongomulti.git
cd pymongomulti
pip install -e ".[dev]"
```

---

## Quick Start

### Synchronous (`MultiMongoClient`)

```python
import os
from pymongomulti import MultiMongoClient

with MultiMongoClient(
    [
        os.environ["MONGO_URI_1"],
        os.environ["MONGO_URI_2"],
        os.environ["MONGO_URI_3"],
    ],
    read_strategy="parallel",       # "parallel" | "sequential" | "primary" | "first_match"
    write_strategy="round_robin",   # "round_robin" | "random" | "primary" | "hash" | "least_used" | callable
    failure_policy="strict",        # "strict" | "partial"
    failover_on_full=True,          # auto-failover inserts on storage-quota / disk-full errors
    max_workers=10,
    maxPoolSize=100,
    serverSelectionTimeoutMS=10000,
) as client:
    col = client["DDlinks"]["directlinks"]

    # Inserts route via write_strategy (and fail over automatically if a cluster is full)
    res = col.insert_one({"title": "Interstellar", "status": "pending"})

    # Returned documents carry out-of-band .source metadata without mutating BSON
    doc = col.find_one({"title": "Interstellar"})
    if doc is not None:
        print(doc, "from:", doc.source)
        col.on(doc.source).update_one({"_id": doc["_id"]}, {"$set": {"status": "alive"}})

    # Lazy O(N log K) time / O(K) memory BSON-accurate globally sorted cursor
    cursor = (
        col.find({"status": "alive"})
        .sort("_id", -1)
        .skip(100)
        .limit(50)
        .batch_size(20)
    )
    for item in cursor:
        print(item["title"], item.source)

    # Multi-cluster bulk update
    upd = col.update_many({"status": "pending"}, {"$set": {"status": "alive"}})
    print(upd.matched_count, upd.modified_count)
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

### Native Async (`AsyncMultiMongoClient`)

Backed by `pymongo.AsyncMongoClient` and `asyncio.Semaphore` bounded concurrency:

```python
from pymongomulti import AsyncMultiMongoClient

async with AsyncMultiMongoClient(uris) as client:
    col = client["app"]["items"]
    await col.insert_one({"name": "widget"})

    async for doc in col.find({}).sort("_id", -1).limit(10):
        print(doc, doc.source)
```

---

## Core Capabilities

### 1. Routing & Automatic Storage-Quota Failover
- **Read strategies**: `parallel`, `sequential`, `primary`, `first_match`.
- **Write strategies**: thread-safe `round_robin`, `random`, `primary`, deterministic SHA-256 `hash`, cached-counter `least_used`, or a validated custom callable `(doc, cluster_ids) -> cluster_id`.
- **Quota failover (`failover_on_full=True`)**: Definite server-side storage rejections (e.g., MongoDB Atlas `code: 8000` *"over your space quota"* or `14031`/`12501`/`16807`) mark the cluster in a cooldown cache (`full_cluster_cooldown=60.0`) and transparently route `insert_one` to the next available cluster. Deletions (`delete_one`/`delete_many`) clear the cooldown immediately.

### 2. Global Deduplication & BSON Sorting
- **Cursor deduplication** runs *before* global `skip()` and `limit()`, supporting single/compound/nested keys, `"first"`, `"last"` (blocking), and `"error"` strategies, plus optional SQLite disk spilling:
  ```python
  docs = list(
      col.find({})
      .sort("created_at", -1)
      .deduplicate(key=["title", "year"], strategy="first", max_keys=50_000, disk_spill=True)
      .skip(20)
      .limit(20)
  )
  ```
- **BSON comparator** supports all BSON types, mixed numeric comparisons (`int`, `Int64`, `float`, `Decimal128`, `NaN`), missing fields, and MongoDB array sort-key extraction (min element ascending, max element descending, `[]` below `None`).

### 3. Distributed Aggregation & Federated Atlas Search
- **Pushdown & partial reduction**: `$match`, `$project`, `$addFields`, `$set`, `$unset`, `$replaceRoot`, `$replaceWith`, `$unwind`, `$sort`, `$skip`, `$limit`, `$count`, `$group` (`$sum`, `$min`, `$max`, `$count`, exact sum+count `$avg`), and `$unionWith`.
- **Coordinator-side stages**: Batched `$in` `$lookup` (no N+1 queries), cycle-safe BFS `$graphLookup`, shared-scan `$facet`, partition-aware `$setWindowFields`, `$merge`, and staged `$out` with bounded memory (`memory_limit_mb`) and `allowDiskUse=True` SQLite spilling.
- **Query plan inspection**: `col.explain_aggregate(pipeline)`.
- **Federated Atlas Search**:
  ```python
  hits = col.atlas_search("interstellar", index="default", ranking="rrf", limit=10)
  ```
  *(Independent Atlas Search clusters compute BM25/IDF scores over their own local corpora; Reciprocal Rank Fusion (`rrf`) is used by default and is not equivalent to a single global search index.)*

### 4. Multiplexed Change Streams (`watch()`)
```python
with col.watch(full_document="updateLookup") as stream:
    for event in stream:
        print(event.source, event["operationType"])
        checkpoint = stream.checkpoint()  # serializable per-cluster resume tokens
```
Provides one native stream per cluster, bounded backpressure queues, exponential backoff with jitter, and expired-token detection (`ChangeStreamRecoveryError`). Guarantees per-cluster ordering, not global cross-cluster chronological ordering.

### 5. Coordinated Mode (Optional)
Pass `coordinator_uri` to enable MongoDB-backed coordination (`_pymongomulti` metadata database with `w="majority"`):

```python
with MultiMongoClient(
    {"cluster_1": URI_1, "cluster_2": URI_2, "cluster_3": URI_3},
    coordinator_uri=META_URI,
    global_unique=True,
    num_partitions=4096,
) as client:
    users = client["app"]["users"]
    users.create_index("email", unique=True, global_unique=True)

    # Fenced virtual partition rebalancing
    plan = client.rebalance(namespace="app.users", strategy="storage", dry_run=True)

    # Durable Saga workflow with reverse compensation
    with client.saga(timeout=30.0) as tx:
        tx.insert_one(users, {"_id": "u1", "email": "alice@example.com"})
```

- **Global unique indexes**: Recoverable `RESERVED -> WRITTEN -> COMMITTED` state machine with reconciliation (`GlobalDuplicateKeyError` subclasses `pymongo.errors.DuplicateKeyError`).
- **Virtual partitioning & rebalancing**: 4096 deterministic partitions, fenced leases, destination verification before source deletion, `add_cluster()`, `rebalance()`, and `drain_cluster()`.
- **Per-cluster ACID & Sagas**: `client.start_session()` (`MultiSession`) isolates native `ClientSession`s per cluster; `client.saga()` records durable steps and runs reverse compensations on failure.

### 6. Observability & Error Handling
- **Diagnostics**: `client.health()`, `client.stats()`, `client.cluster_stats()`, `client.partition_stats()`, `client.replication_status()`, `client.migration_status()`.
- **Credential redaction**: `user:pass@` is automatically masked in `repr()` and all `MultiMongoError` messages.
- **Exception hierarchy**: `MultiMongoError`, `ConfigurationError`, `ClusterConnectionError`, `RoutingError`, `PartialReadError`, `PartialWriteError`, `AmbiguousWriteError`, `UnsupportedOperationError`, `AggregationMemoryLimitError`, `ChangeStreamRecoveryError`, `CoordinatorUnavailableError`, `GlobalDuplicateKeyError`, `PartitionOwnershipError`, `MigrationError`, `ReplicationError`, `DistributedTransactionError`, `CompensationError`, `ConsistencyError`.

---

## Compatibility & Explicit Non-Goals

See [docs/compatibility-matrix.md](docs/compatibility-matrix.md) for the complete 5-tier matrix (**Fully supported**, **Supported with coordinator**, **Supported with restrictions**, **Experimental**, **Fundamentally unsupported**).

PyMongoMulti does **not** claim support for:
- True cross-cluster ACID transactions or global snapshot MVCC across independent MongoDB deployments.
- Global unique indexes without all writers participating in the coordinator protocol.
- Global chronological ordering across independent change streams.

---

## Testing

```bash
# Unit tests, lint, and strict type checking (no MongoDB required)
pytest tests/unit -v
ruff check src tests
mypy src

# Integration tests & streaming memory benchmark (requires Docker)
docker compose up -d --wait
pytest tests/integration -v
pytest tests/benchmarks -v
docker compose down -v
```

## Documentation

- [Compatibility Matrix](docs/compatibility-matrix.md)
- [Migration Guide from PyMongo](docs/migration-guide.md)
- [Architecture & Performance](docs/architecture.md)
- [Changelog](CHANGELOG.md)
- [Contributing](CONTRIBUTING.md)
