# PyMongo Compatibility & Capability Matrix

Operations are grouped into five explicit support tiers:

1. **Fully supported** (Lightweight Mode, no external coordinator)
2. **Supported with coordinator** (`coordinator_uri=...`)
3. **Supported with restrictions** (documented trade-offs/limits)
4. **Experimental** (functional, opt-in, verify for your workload)
5. **Fundamentally unsupported** with independent MongoDB deployments

---

| Operation / Feature | Sync (`Multi*`) | Async (`AsyncMulti*`) | Tier & Notes |
| --- | --- | --- | --- |
| `find()`, `find_one()`, `count_documents()`, `estimated_document_count()`, `distinct()` | Yes | Yes | **Fully supported.** Lazy streaming or `O(N log K)` BSON k-way merge. |
| `insert_one()`, `insert_many()` | Yes | Yes | **Fully supported.** Routes via `write_strategy`; automatic quota failover (`failover_on_full=True`). |
| `update_one()`, `replace_one()`, `delete_one()`, `find_one_and_*()` | Yes | Yes | **Fully supported.** Sequential in deterministic cluster order; stops on first match/delete or ambiguous error. |
| `update_many()`, `delete_many()` | Yes | Yes | **Fully supported.** Concurrent across all clusters. |
| `bulk_write()` | Yes | Yes | **Fully supported.** Ordered & unordered; remaps `BulkWriteError` indices. |
| `create_index()`, `create_indexes()`, `list_indexes()`, `index_information()`, `drop_index()`, `drop_indexes()` | Yes | Yes | **Fully supported** (per-cluster enforcement unless `global_unique=True`). |
| `find().deduplicate(...)` | Yes | Yes | **Fully supported.** `first`, `last` (blocking), `error`; optional SQLite disk spill. |
| Array-valued sort fields | Yes | Yes | **Fully supported.** MongoDB min (asc) / max (desc) element extraction; `[]` sorts below `None`. |
| `$match`, `$project`, `$addFields`, `$set`, `$unset`, `$replaceRoot`, `$replaceWith`, `$unwind`, `$sort`, `$skip`, `$limit`, `$count`, `$group`, `$unionWith` | Yes | Yes | **Fully supported.** Exact `$avg` sum+count reduction; `$unionWith` preserves duplicates. |
| `$lookup`, `$graphLookup`, `$facet`, `$setWindowFields`, `$merge`, `$out`, `explain_aggregate()` | Yes | `explain_aggregate` only | **Supported with restrictions.** Coordinator-side execution; `memory_limit_mb` + `allowDiskUse=True` spill; `$out` uses staged publication (not globally atomic). |
| `atlas_search()` | Yes | Yes | **Supported with restrictions.** Federated per-cluster `$search` with RRF or raw score fusion; not equivalent to a single global search index. |
| Non-simple `collation` with distributed `sort()` | Yes (with `PyICU`) | Yes (with `PyICU`) | **Supported with restrictions.** Optional `PyICU` required for multi-cluster non-simple locales (`locale`, `strength`, `caseLevel`, `numericOrdering`). |
| `watch()` (Multiplexed Change Streams) | Yes | No | **Supported with restrictions.** Per-cluster ordering, bounded queues, checkpoints, backoff; no global cross-cluster chronological order. |
| `health()`, `stats()`, `cluster_stats()` | Yes | No | **Fully supported.** |
| Global unique indexes (`global_unique=True`) | Yes | No | **Supported with coordinator.** `RESERVED -> WRITTEN -> COMMITTED` state machine; rejects `sparse`/`partialFilterExpression`/`collation`. |
| Sorted single-doc mutations & coordinated `upsert=True` | Yes | No | **Supported with coordinator.** Optimistic candidate selection + conditional write (`ConsistencyError` on contention). |
| Virtual partitions (`4096`), `add_cluster()`, `rebalance()`, `drain_cluster()` | Yes | No | **Supported with coordinator.** Fenced leases + verified completeness before source deletion. |
| `replication_factor > 1`, `initial_sync()`, `apply_event()` | Yes | No | **Experimental (with coordinator).** Eventual consistency via primary ownership; requires fenced promotion. |
| `start_session()` (`MultiSession`) & `saga()` (`SagaTransaction`) | Yes | No | **Supported with restrictions / coordinator.** Per-cluster native ACID sessions; durable Saga reverse compensation (not cross-cluster ACID). |
| `allow_unacknowledged=True` (`w=0`) | Opt-in | Opt-in | **Supported with restrictions.** Disables global uniqueness, failover, and transaction tracking. |
| Cross-cluster ACID transactions / global snapshot MVCC | No | No | **Fundamentally unsupported** with independent MongoDB deployments. |
| Global unique indexes without coordinator participation by all writers | No | No | **Fundamentally unsupported** without coordinator protocol. |
