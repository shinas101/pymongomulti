# Migration Guide from PyMongo

1. **Replace `MongoClient` with `MultiMongoClient`**:

   ```python
   # Before
   from pymongo import MongoClient
   client = MongoClient(uri, maxPoolSize=100)

   # After
   from pymongomulti import MultiMongoClient
   client = MultiMongoClient([uri1, uri2, uri3], maxPoolSize=100)
   ```

2. **Database, collection, and cursor code remains unchanged**:

   `client["db"]["col"]` and `client.db.col` work identically. `find()`, `sort()`, `skip()`, `limit()`, `batch_size()`, `insert_one()`, `update_many()`, and `delete_one()` preserve PyMongo signatures.

3. **Use `doc.source` for targeted follow-up writes**:

   ```python
   doc = collection.find_one({"title": "Interstellar"})
   if doc is not None:
       collection.on(doc.source).update_one({"_id": doc["_id"]}, {"$set": {"seen": True}})
   ```

4. **Handle distributed exceptions**:

   Catch `MultiMongoError`, `PartialReadError`, `PartialWriteError`, `AmbiguousWriteError`, and `UnsupportedOperationError` where appropriate.

