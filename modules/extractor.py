import logging
from datetime import datetime, timezone

from pymongo import MongoClient
from pymongo.collection import Collection

from modules.config import MONGO_CONFIG

logger = logging.getLogger(__name__)

def get_mongo_client() -> MongoClient:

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

    db = client[MONGO_CONFIG["database"]]
    exclude_set = set(exclude or [])
    collections = sorted(
        name for name in db.list_collection_names()
        if not name.startswith("system.") and name not in exclude_set
    )
    return collections

def fetch_all_documents(collection: Collection) -> list[dict]:
        return list(collection.find({}))

def _detect_updated_at_type(collection: Collection) -> str:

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

    field_type = _detect_updated_at_type(collection)

    if field_type == "string":
        since_value = since.strftime("%Y-%m-%dT%H:%M:%SZ")
    else:
        if since.tzinfo is None:
            since = since.replace(tzinfo=timezone.utc)
        since_value = since

    return list(collection.find({"updated_at": {"$gt": since_value}}))
