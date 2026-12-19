# Project Structure & File Reference

Detailed overview of every folder and file in `pymongomulti`.

---

## Root Directory

| File / Folder | Purpose |
| --- | --- |
| `pyproject.toml` | PEP 621 package metadata, `pymongo>=4.9,<5.0` runtime dependency, optional `[dev]` tools (`pytest`, `pytest-asyncio`, `pytest-cov`, `hypothesis`, `ruff`, `mypy`, `build`), and tool configuration for `pytest`, `ruff`, `mypy` (`strict = true`), and `coverage`. |
| `README.md` | Package overview, installation instructions, quick-start sync/async examples, named cluster configuration, links to `docs/`, and explicit non-goals. |
| `CHANGELOG.md` | Version history and release notes (`0.1.0`). |
| `CONTRIBUTING.md` | Local development setup, lint/type-check/unit-test commands, and Docker Compose integration test instructions. |
| `compose.yaml` | Docker Compose definition spinning up 3 independent MongoDB 7 instances (`mongo1` on `27017`, `mongo2` on `27018`, `mongo3` on `27019`) plus 1 reference instance (`mongo_ref` on `27020`) with `mongosh` healthchecks. |
| `.github/` | GitHub Actions CI configuration. |
| `docs/` | Architecture, compatibility, migration, and project-structure documentation. |
| `examples/` | Runnable synchronous and asynchronous usage scripts. |
| `src/` | `src`-layout Python package root containing `pymongomulti`. |
| `tests/` | Unit, integration, and benchmark test suites. |

---

## `.github/`

- **`.github/workflows/ci.yml`**: Two-job GitHub Actions workflow:
  1. `lint-type-unit`: runs on Python `3.10`, `3.11`, and `3.12`; executes `ruff check src tests`, `mypy src`, `pytest tests/unit --cov=pymongomulti`, and `python -m build`.
  2. `integration`: starts `compose.yaml` via `docker compose up -d --wait`, runs `pytest tests/integration -v`, and tears down containers on exit.

---

## `docs/`

| File | Purpose |
| --- | --- |
| `docs/architecture.md` | Explains composition over `MongoClient`/`AsyncMongoClient`, bounded thread-pool/semaphore concurrency, and `O(N log K)` / `O(K)` cursor merge complexity. |
| `docs/compatibility-matrix.md` | Method-by-method table comparing sync (`Multi*`) and async (`AsyncMulti*`) support and distributed semantics. |
| `docs/migration-guide.md` | Step-by-step guide for migrating existing PyMongo code to `MultiMongoClient`, `doc.source`, and distributed error types. |
| `docs/project-structure.md` | This file: detailed reference of every folder and file in the repository. |

---

## `examples/`

| File | Purpose |
| --- | --- |
| `examples/basic_sync.py` | Demonstrates `MultiMongoClient` with environment-configured URIs, `insert_one`, `find_one`, and `doc.source`. |
| `examples/async_example.py` | Demonstrates `AsyncMultiMongoClient` with `async with`, `await col.insert_one(...)`, and `async for` over a sorted `AsyncMultiCursor`. |

---

## `src/pymongomulti/` (Core Package)

| File | Purpose |
| --- | --- |
| `src/pymongomulti/__init__.py` | Public package entry point exporting `MultiMongoClient`, `AsyncMultiMongoClient`, databases, collections, cursors, `TrackedDocument`, result classes, exceptions, and `redact_uri`. |
| `src/pymongomulti/py.typed` | PEP 561 marker indicating the package ships inline type annotations. |
| `src/pymongomulti/_helpers.py` | Shared internal helpers for session rejection, BSON value deduplication, upsert/bulk validation, `BulkWriteError` index remapping, and read/write outcome aggregation. |
| `src/pymongomulti/config.py` | Parses list/dict/`ClusterConfig` inputs (`parse_clusters`), validates URIs with `pymongo.uri_parser.parse_uri`, detects duplicate cluster names/endpoints, redacts credentials (`redact_uri`, `redact_text`), and separates `WRAPPER_OPTION_KEYS` (`MultiClientOptions`) from PyMongo kwargs. |
| `src/pymongomulti/errors.py` | Exception hierarchy (`MultiMongoError`, `ConfigurationError`, `ClusterConnectionError`, `RoutingError`, `PartialReadError`, `PartialWriteError`, `AmbiguousWriteError`, `UnsupportedOperationError`) plus `WriteOutcome` (`SUCCEEDED`, `FAILED`, `UNATTEMPTED`, `UNKNOWN`) and `ClusterFailure`. |
| `src/pymongomulti/document.py` | `TrackedDocument` (`dict` subclass storing `.source` in `__slots__` outside BSON keys), `wrap_document()`, and `unwrap_document()`. |
| `src/pymongomulti/results.py` | PyMongo-compatible distributed result dataclasses (`MultiInsertOneResult`, `MultiInsertManyResult`, `MultiUpdateResult`, `MultiDeleteResult`, `MultiBulkWriteResult`) that preserve raw per-cluster results and raise `InvalidOperation` when counts are unknown or unacknowledged. |
| `src/pymongomulti/executor.py` | `BoundedExecutor` wrapping `ThreadPoolExecutor` with a `Semaphore` to bound in-flight tasks, `map_clusters()` for concurrent per-cluster execution, inline execution for nested worker submissions to avoid deadlocks, and idempotent `shutdown()`. |
| `src/pymongomulti/router.py` | `ClusterRouter` plus `resolve_read_strategy()` and `resolve_write_strategy()`, validating cluster IDs, primary cluster membership, and read/insert routing decisions. |
| `src/pymongomulti/client.py` | `MultiMongoClient`: manages one persistent `pymongo.MongoClient` per cluster, lazy connections, `.on(cluster_id)` native access, `ping()`, `list_database_names()`, dict/attribute database access, credential-redacted `__repr__`, context manager, and idempotent `close()`. |
| `src/pymongomulti/database.py` | `MultiDatabase`: database proxy providing `.on(cluster_id)`, `list_collection_names()`, and dict/attribute `MultiCollection` access. |
| `src/pymongomulti/collection.py` | `MultiCollection`: implements distributed reads (`find`, `find_one`, `count_documents`, `estimated_document_count`, `distinct`), writes (`insert_one`, `insert_many`, sequential `update_one`/`replace_one`/`delete_one`/`find_one_and_*`, concurrent `update_many`/`delete_many`), `bulk_write` (with index remapping), index management (`create_index`, `create_indexes`, `list_indexes`, `index_information`, `drop_index`, `drop_indexes`), and `aggregate()`. |
| `src/pymongomulti/cursor.py` | `MultiCursor`: lazy single-consumer cursor supporting `sort`, `skip`, `limit`, `batch_size`, `hint`, `max_time_ms`, `clone`, `rewind`, `close`, `to_list`, and context manager; streams unsorted queries and uses `kway_merge_iters` for sorted queries. |
| `src/pymongomulti/merge.py` | MongoDB BSON type comparison engine (`bson_compare`, `_normalize_for_sort`, `BSONSortKey`, `extract_sort_key`), array-sort rejection, projection rewriting/stripping for sort fields (`prepare_sort_projection`, `strip_injected_fields`), and `O(N log K)` / `O(K)` `heapq` k-way merge (`kway_merge_iters`). |
| `src/pymongomulti/aggregate.py` | Conservative distributed aggregation planner and reducer (`plan_aggregation`, `reduce_aggregation_results`) supporting `$match`, `$project`, `$sort`, `$skip`, `$limit`, `$count`, and `$group` (`$sum`, `$min`, `$max`, `$count`, and exact sum+count `$avg` reduction). |

---

## `src/pymongomulti/strategies/` (Routing Strategies)

| File | Purpose |
| --- | --- |
| `src/pymongomulti/strategies/__init__.py` | Re-exports strategy protocols, context dataclasses, and built-in read/write strategy classes. |
| `src/pymongomulti/strategies/base.py` | Defines `ReadContext`, `WriteContext`, `ReadStrategy`, and `WriteStrategy` protocols. |
| `src/pymongomulti/strategies/read.py` | Implements `ParallelReadStrategy`, `SequentialReadStrategy`, `PrimaryReadStrategy`, and `FirstMatchReadStrategy`. |
| `src/pymongomulti/strategies/write.py` | Implements `RoundRobinWriteStrategy` (locked counter), `RandomWriteStrategy`, `PrimaryWriteStrategy`, `HashWriteStrategy` (deterministic SHA-256 over `normalize_hash_key`), `LeastUsedWriteStrategy` (cached in-memory counters), and `CustomWriteStrategy` (callable destination validator). |

---

## `src/pymongomulti/asynchronous/` (Native Async Implementation)

| File | Purpose |
| --- | --- |
| `src/pymongomulti/asynchronous/__init__.py` | Re-exports `AsyncMultiMongoClient`, `AsyncMultiDatabase`, `AsyncMultiCollection`, and `AsyncMultiCursor`. |
| `src/pymongomulti/asynchronous/client.py` | `AsyncMultiMongoClient` backed by `pymongo.AsyncMongoClient`, `asyncio.Semaphore`-bounded `_map_clusters()`, `ping()`, `list_database_names()`, `async with`, and `await close()`. |
| `src/pymongomulti/asynchronous/database.py` | `AsyncMultiDatabase` providing `.on(cluster_id)`, `await list_collection_names()`, and `AsyncMultiCollection` access. |
| `src/pymongomulti/asynchronous/collection.py` | `AsyncMultiCollection` mirroring all `MultiCollection` CRUD, `bulk_write`, index, and `aggregate` methods using `await` and native `AsyncCollection`. |
| `src/pymongomulti/asynchronous/cursor.py` | `AsyncMultiCursor` with parallel initial `K`-cursor priming (`asyncio.gather`), lazy unsorted `async for` streaming, and `O(N log K)` / `O(K)` async `heapq` k-way merge. |

---

## `tests/`

### `tests/unit/` (No MongoDB required)

| File | Purpose |
| --- | --- |
| `tests/unit/test_aggregate.py` | Tests `$avg` sum+count reduction, `$count`, and rejection of unsupported stages/accumulators. |
| `tests/unit/test_client_lifecycle.py` | Tests `TrackedDocument` semantics, `MultiMongoClient` lifecycle/redaction/context manager, and `BoundedExecutor` deadlock prevention. |
| `tests/unit/test_config.py` | Tests URI credential redaction, list/dict cluster parsing, duplicate detection, and option validation. |
| `tests/unit/test_merge.py` | Tests BSON type ordering, `bool` vs `int`, `NaN`, array sort rejection, projection injection/stripping, and Hypothesis property-based k-way merge parity. |
| `tests/unit/test_strategies.py` | Tests concurrent `round_robin`, deterministic `hash`, missing hash key errors, `least_used` stats, and custom strategy validation. |
| `tests/unit/test_validation_and_async_unit.py` | Tests `MultiCursor` option guards, `session`/`upsert`/`sort` rejections, and `AsyncMultiMongoClient` lifecycle/redaction. |

### `tests/integration/` (Requires Docker Compose MongoDB clusters)

| File | Purpose |
| --- | --- |
| `tests/integration/conftest.py` | Session/function fixtures connecting to ports `27017`–`27020` (`multi_client`, `ref_client`, `async_multi_client`), auto-skipping if clusters are unreachable. |
| `tests/integration/test_sync_crud_and_cursor.py` | Tests `ping`, single-cluster compat, CRUD + `.source`, duplicate `_id` safety, reference MongoDB sort/projection parity, `insert_many` order, `distinct`, concurrent inserts, and upsert rejection. |
| `tests/integration/test_failures_and_bulk.py` | Tests `bulk_write`, indexes, distributed `aggregate()`, `strict` vs `partial` read failures, and `AmbiguousWriteError` on unreachable clusters. |
| `tests/integration/test_async_integration.py` | Tests `AsyncMultiMongoClient` `ping`, `insert_many`, sorted `AsyncMultiCursor`, `update_many`, and `delete_one`. |

### `tests/benchmarks/`

| File | Purpose |
| --- | --- |
| `tests/benchmarks/test_streaming_benchmark.py` | Benchmarks sorted streaming over 6,000 documents across 3 clusters using `tracemalloc` to verify bounded Python memory usage. |
