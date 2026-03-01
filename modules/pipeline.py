# =============================================================================
# modules/pipeline.py — Orchestrator: loops over all discovered collections
# =============================================================================

import logging
import warnings
import sys
from datetime import datetime

warnings.filterwarnings("ignore")

from modules.config      import EXCLUDE_COLLECTIONS
from modules.extractor   import (
    get_mongo_client, get_collection,
    discover_collections,
    fetch_all_documents, fetch_updated_documents,
)
from modules.transformer import documents_to_dataframe, document_to_dataframe
from modules.loader      import (
    ensure_database, get_connection,
    table_exists, evolve_schema, create_table,
    get_max_updated_at,
    full_load, incremental_load_document,
)

# ── Logging ───────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(message)s",
    datefmt="%H:%M:%S",
)
for _lib in ("pymongo", "modules.extractor", "modules.loader",
             "modules.transformer", "pymysql"):
    logging.getLogger(_lib).setLevel(logging.WARNING)

logger = logging.getLogger("pipeline")


# =============================================================================
# Per-collection logic
# =============================================================================

def run_collection(mongo_client, mysql_conn, collection_name: str) -> None:
    logger.info("── %s", collection_name)

    collection = get_collection(mongo_client, collection_name)
    table_name = collection_name

    # ── Full load ─────────────────────────────────────────────────────────────
    if not table_exists(mysql_conn, table_name):
        logger.info("   full load (new table)")
        docs = fetch_all_documents(collection)
        if not docs:
            logger.info("   collection is empty, skipping")
            return
        df = documents_to_dataframe(docs)
        create_table(mysql_conn, table_name, df)
        full_load(mysql_conn, table_name, df)
        logger.info("   %d rows inserted", len(df))
        return

    # ── Incremental load ──────────────────────────────────────────────────────
    watermark = get_max_updated_at(mysql_conn, table_name)

    if watermark is None:
        logger.info("   full load (empty table)")
        docs = fetch_all_documents(collection)
        if not docs:
            logger.info("   collection is empty, skipping")
            return
        df = documents_to_dataframe(docs)
        full_load(mysql_conn, table_name, df)
        logger.info("   %d rows inserted", len(df))
        return

    logger.info("   incremental since %s", watermark.strftime("%Y-%m-%d %H:%M:%S"))
    docs = fetch_updated_documents(collection, watermark)

    if not docs:
        logger.info("   no updates")
        return

    logger.info("   %d doc(s) to process", len(docs))

    for doc in docs:
        doc_id = str(doc.get("_id", ""))
        new_df = document_to_dataframe(doc)

        # Schema evolution (Case 2 — new key added to document)
        newly_added = evolve_schema(mysql_conn, table_name, new_df)
        if newly_added:
            logger.info("   schema evolved: +%s", newly_added)

        incremental_load_document(mysql_conn, table_name, doc_id, new_df)

    logger.info("   done")


# =============================================================================
# Entry point
# =============================================================================

def run(source_db: str | None = None, target_db: str | None = None) -> None:
    """
    Run the full pipeline.

    source_db — override MONGO_CONFIG["database"] at runtime
    target_db — override MYSQL_CONFIG["database"] at runtime
    """
    import modules.config as cfg

    if source_db:
        cfg.MONGO_CONFIG["database"] = source_db
    if target_db:
        cfg.MYSQL_CONFIG["database"] = target_db

    logger.info(
        "source: %s  →  target: %s",
        cfg.MONGO_CONFIG["database"],
        cfg.MYSQL_CONFIG["database"],
    )

    start = datetime.now()

    ensure_database()
    mongo_client = get_mongo_client()
    mysql_conn   = get_connection()

    target = discover_collections(mongo_client, exclude=EXCLUDE_COLLECTIONS)
    logger.info("collections: %s", target)

    if not target:
        logger.warning("no collections found, nothing to migrate")
        mongo_client.close()
        mysql_conn.close()
        return

    try:
        for col_name in target:
            try:
                run_collection(mongo_client, mysql_conn, col_name)
            except Exception as exc:
                logger.error("   ERROR [%s]: %s", col_name, exc)
    finally:
        mongo_client.close()
        mysql_conn.close()

    logger.info("done in %.2fs", (datetime.now() - start).total_seconds())
