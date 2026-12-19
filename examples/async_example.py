"""AsyncMultiMongoClient usage example."""

from __future__ import annotations

import asyncio
import os

from pymongomulti import AsyncMultiMongoClient


async def main() -> None:
    uris = [
        os.environ.get("MONGO_URI_1", "mongodb://localhost:27017/"),
        os.environ.get("MONGO_URI_2", "mongodb://localhost:27018/"),
        os.environ.get("MONGO_URI_3", "mongodb://localhost:27019/"),
    ]

    async with AsyncMultiMongoClient(uris) as client:
        col = client["DDlinks"]["directlinks"]
        await col.insert_one({"title": "Arrival", "status": "alive"})
        async for doc in col.find({"status": "alive"}).sort("_id", -1).limit(10):
            print(doc, doc.source)


if __name__ == "__main__":
    asyncio.run(main())
