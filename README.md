# PyMongoMulti

A unified, PyMongo-compatible interface for interacting with multiple independent MongoDB clusters.

PyMongoMulti delegates connection pooling, authentication, BSON encoding, server selection, and native retries to `pymongo` while providing distributed read/write routing, BSON-accurate global sorting, out-of-band document source tracking, and explicit failure semantics.

## Installation

```bash
pip install pymongomulti
```

Requires Python 3.10+ and `pymongo>=4.9,<5.0`.

## Quick Start

```python
from pymongomulti import MultiMongoClient

client = MultiMongoClient(
    [
        "mongodb+srv://user:pass@cluster1.mongodb.net/",
        "mongodb+srv://user:pass@cluster2.mongodb.net/",
        "mongodb+srv://user:pass@cluster3.mongodb.net/",
    ],
    read_strategy="parallel",
    write_strategy="round_robin",
    failure_policy="strict",
    max_workers=10,
    maxPoolSize=100,
    serverSelectionTimeoutMS=10000,
)

db = client["DDlinks"]
collection = db["directlinks"]

collection.insert_one({"title": "Interstellar"})

doc = collection.find_one({"title": "Interstellar"})
print(doc, doc.source)  # e.g. "cluster_1"

cursor = (
    collection.find({"status": "alive"})
    .sort("_id", -1)
    .skip(100)
    .limit(50)
    .batch_size(20)
)

for doc in cursor:
    print(doc, doc.source)

result = collection.update_many(
    {"status": "pending"},
    {"$set": {"status": "alive"}},
)
print(result.matched_count, result.modified_count)

client.close()
```

## Named Clusters & Per-Cluster Options

```python
import os
from pymongomulti import MultiMongoClient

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
    # Direct access to native PyMongo objects
    native_client = client.on("us_east")
    native_db = client["app"].on("eu_west")
    native_col = client["app"]["users"].on("us_east")
```

## Native Async Support

`AsyncMultiMongoClient` wraps `pymongo.AsyncMongoClient` natively with `asyncio.Semaphore` bounded concurrency:

```python
from pymongomulti import AsyncMultiMongoClient

async with AsyncMultiMongoClient(uris) as client:
    col = client["app"]["items"]
    await col.insert_one({"name": "widget"})
    async for doc in col.find({}).sort("_id", -1).limit(10):
        print(doc, doc.source)
```

## Documentation

- [Compatibility Matrix](docs/compatibility-matrix.md)
- [Migration Guide from PyMongo](docs/migration-guide.md)
- [Architecture & Performance](docs/architecture.md)

## Explicit Non-Goals

PyMongoMulti does **not** claim support for:

- Distributed ACID transactions across clusters
- Globally enforced unique indexes
- Cross-cluster snapshot consistency
- Transparent cross-cluster `ClientSession`s
- Automatic replication or data rebalancing
- Exactly-once distributed writes
- Automatic deduplication across independent clusters
- Full MongoDB sharding semantics

For single-cluster transactions, sessions, `$lookup`, or `$out`/`$merge`, use `collection.on(cluster_id)` to access the native PyMongo `Collection`.
