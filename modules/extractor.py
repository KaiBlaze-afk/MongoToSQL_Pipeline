# =============================================================================
# modules/extractor.py — MongoDB connection and document extraction
# =============================================================================

import logging
from datetime import datetime, timezone

from pymongo import MongoClient
from pymongo.collection import Collection

from modules.config import MONGO_CONFIG

logger = logging.getLogger(__name__)


def get_mongo_client() -> MongoClient:
    """Connect to MongoDB and verify the connection with a ping."""
    cfg = MONGO_CONFIG
    if cfg.get("username"):
        uri = (
            f"mongodb://{cfg['username']}:{cfg['password']}"
            f"@{cfg['host']}:{cfg['port']}/{cfg['database']}"
            f"?authSource={cfg.get('auth_source', 'admin')}"
        )
    else:
        uri = f"mongodb://{cfg['host']}:{cfg['port']}"

    client = MongoClient(uri, serverSelectionTimeoutMS=5_000)
    client[cfg["database"]].command("ping")
    return client


def get_collection(client: MongoClient, collection_name: str) -> Collection:
    return client[MONGO_CONFIG["database"]][collection_name]


def discover_collections(client: MongoClient, exclude: list[str] | None = None) -> list[str]:
    """
    List all user-defined collections in the configured database.
    Skips system.* collections and anything in the exclude list.
    Returns names sorted alphabetically.
    """
    db = client[MONGO_CONFIG["database"]]
    exclude_set = set(exclude or [])
    collections = sorted(
        name for name in db.list_collection_names()
        if not name.startswith("system.") and name not in exclude_set
    )
    return collections


def fetch_all_documents(collection: Collection) -> list[dict]:
    """Full load — return every document in the collection."""
    return list(collection.find({}))


def _detect_updated_at_type(collection: Collection) -> str:
    """
    Peek at one document to check whether updated_at is a native BSON
    datetime or an ISO 8601 string. Returns "datetime" | "string" | "unknown".
    """
    sample = collection.find_one({"updated_at": {"$exists": True}}, {"updated_at": 1})
    if not sample:
        return "unknown"
    val = sample.get("updated_at")
    if isinstance(val, datetime):
        return "datetime"
    if isinstance(val, str):
        return "string"
    return "unknown"


def fetch_updated_documents(collection: Collection, since: datetime) -> list[dict]:
    """
    Incremental load — return documents with updated_at strictly after `since`.

    Handles both storage formats:
      • Native BSON datetime → compare with a datetime object
      • ISO 8601 string      → compare with a formatted string
        (ISO 8601 is lexicographically sortable so $gt works correctly)
    """
    field_type = _detect_updated_at_type(collection)

    if field_type == "string":
        since_value = since.strftime("%Y-%m-%dT%H:%M:%SZ")
    else:
        if since.tzinfo is None:
            since = since.replace(tzinfo=timezone.utc)
        since_value = since

    return list(collection.find({"updated_at": {"$gt": since_value}}))
