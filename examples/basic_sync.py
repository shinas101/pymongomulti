"""Basic synchronous PyMongoMulti usage example."""

from __future__ import annotations

import os

from pymongomulti import MultiMongoClient


def main() -> None:
    uris = [
        os.environ.get("MONGO_URI_1", "mongodb://localhost:27017/"),
        os.environ.get("MONGO_URI_2", "mongodb://localhost:27018/"),
        os.environ.get("MONGO_URI_3", "mongodb://localhost:27019/"),
    ]

    with MultiMongoClient(
        uris,
        read_strategy="parallel",
        write_strategy="round_robin",
        failure_policy="strict",
        max_workers=10,
        serverSelectionTimeoutMS=5000,
    ) as client:
        col = client["DDlinks"]["directlinks"]
        col.insert_one({"title": "Interstellar", "status": "alive"})
        doc = col.find_one({"title": "Interstellar"})
        if doc is not None:
            print(doc, "from", doc.source)


if __name__ == "__main__":
    main()

