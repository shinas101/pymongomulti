# Architecture & Performance

## Composition Over Inheritance

`MultiMongoClient` owns one persistent `pymongo.MongoClient` (or `pymongo.AsyncMongoClient`) per configured cluster. Connection pooling, TLS, SCRAM/OIDC authentication, BSON encoding, server selection, and native `retryWrites`/`retryReads` are delegated directly to PyMongo.

## Concurrency Model

- **Synchronous**: A single bounded `BoundedExecutor` (`ThreadPoolExecutor` + `Semaphore`) is shared per `MultiMongoClient`. Nested submissions from within an executor worker thread run inline to prevent thread-pool starvation deadlocks.
- **Asynchronous**: `AsyncMultiMongoClient` uses native `pymongo.AsyncMongoClient` coroutines with `asyncio.Semaphore` concurrency bounds.

## Cursor & Merge Complexity

- **Unsorted `find()`**: Streams lazily cluster-by-cluster with `O(1)` extra memory beyond PyMongo's cursor batch buffer.
- **Sorted `find().sort(...)`**: Pushes `filter`, `projection`, `sort`, and `limit(skip + limit)` to MongoDB, then performs a `heapq` k-way merge in `O(N log K)` time and `O(K)` auxiliary memory using MongoDB BSON type comparison rules.

