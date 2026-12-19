# PyMongo Compatibility Matrix

| Operation | Sync (`Multi*`) | Async (`AsyncMulti*`) | Distributed Semantics & Notes |
| --- | --- | --- | --- |
| `find()` | Supported | Supported | Lazy streaming (unsorted) or `O(N log K)` BSON k-way merge (sorted). |
| `find_one()` | Supported | Supported | Supports `parallel`, `sequential`, `primary`, `first_match` (unless `sort` is set). |
| `count_documents()` | Supported | Supported | Sums counts across queried clusters. |
| `estimated_document_count()` | Supported | Supported | Sums estimated counts across queried clusters. |
| `distinct()` | Supported | Supported | Deduplicates BSON values across queried clusters. |
| `insert_one()` | Supported | Supported | Routed to one cluster by `write_strategy`. |
| `insert_many()` | Supported | Supported | Preserves input order in `inserted_ids`; `ordered=True` stops on failure. |
| `update_one()` / `replace_one()` | Supported | Supported | Sequential in deterministic cluster order; stops on `matched_count > 0` or ambiguous error. `upsert=True` requires explicit or deterministic hash-key routing. |
| `update_many()` | Supported | Supported | Concurrent across all clusters; `upsert=True` rejected across multiple clusters. |
| `delete_one()` | Supported | Supported | Sequential in deterministic cluster order; stops on `deleted_count > 0` or ambiguous error. |
| `delete_many()` | Supported | Supported | Concurrent across all clusters. |
| `find_one_and_update/replace/delete()` | Supported | Supported | Sequential in deterministic cluster order; stops on first match. |
| `bulk_write()` | Supported | Supported | Ordered & unordered; remaps `writeErrors` to original operation indices. |
| `create_index()` / `create_indexes()` | Supported | Supported | Applied across all clusters (`unique=True` is per-cluster only). |
| `list_indexes()` / `index_information()` | Supported | Supported | Merged across queried clusters. |
| `drop_index()` / `drop_indexes()` | Supported | Supported | Applied across all clusters. |
| `aggregate()` | Conservative subset | Conservative subset | `$match`, `$project`, `$sort`, `$skip`, `$limit`, `$count`, and `$group` (`$sum`, `$min`, `$max`, `$count`, `$avg`). |
| `session` / transactions | Rejected | Rejected | Use `collection.on(cluster_id)` for single-cluster sessions. |
| `watch()` (Change Streams) | Not supported | Not supported | Use `collection.on(cluster_id).watch()`. |
