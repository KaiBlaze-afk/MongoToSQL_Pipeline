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
    ensure_log_table, start_log, finish_log, get_last_watermark,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(message)s",
    datefmt="%H:%M:%S",
)
for _lib in ("pymongo", "modules.extractor", "modules.loader",
             "modules.transformer", "pymysql"):
    logging.getLogger(_lib).setLevel(logging.WARNING)

logger = logging.getLogger("pipeline")

def _drop_database(db_name: str) -> None:
    from modules.loader.connection import _connect
    conn = _connect(with_db=False)
    cur  = conn.cursor()
    cur.execute(f"DROP DATABASE IF EXISTS `{db_name}`")
    conn.commit()
    cur.close()
    conn.close()

def run_collection(mongo_client, mysql_conn, collection_name: str) -> None:
    logger.info("── %s", collection_name)

    collection = get_collection(mongo_client, collection_name)
    table_name = collection_name
    log_id     = None

    try:
        
        if not table_exists(mysql_conn, table_name):
            logger.info("   full load (new table)")
            docs = fetch_all_documents(collection)
            if not docs:
                logger.info("   collection is empty, skipping")
                return

            log_id = start_log(mysql_conn, table_name, "full")
            df = documents_to_dataframe(docs)
            create_table(mysql_conn, table_name, df)
            full_load(mysql_conn, table_name, df)

            watermark = get_max_updated_at(mysql_conn, table_name)
            finish_log(mysql_conn, log_id, watermark, "complete")
            logger.info("   %d rows inserted", len(df))
            return

        
        watermark = get_last_watermark(mysql_conn, table_name)

        if watermark is None:
            
            logger.info("   full load (no prior successful run in log)")
            docs = fetch_all_documents(collection)
            if not docs:
                logger.info("   collection is empty, skipping")
                return

            log_id = start_log(mysql_conn, table_name, "full")
            df = documents_to_dataframe(docs)
            full_load(mysql_conn, table_name, df)

            watermark = get_max_updated_at(mysql_conn, table_name)
            finish_log(mysql_conn, log_id, watermark, "complete")
            logger.info("   %d rows inserted", len(df))
            return

        
        logger.info("   incremental since %s", watermark.strftime("%Y-%m-%d %H:%M:%S"))
        log_id = start_log(mysql_conn, table_name, "incremental")
        docs   = fetch_updated_documents(collection, watermark)

        if not docs:
            finish_log(mysql_conn, log_id, watermark, "complete")
            logger.info("   no updates")
            return

        logger.info("   %d doc(s) to process", len(docs))

        for doc in docs:
            doc_id = str(doc.get("_id", ""))
            new_df = document_to_dataframe(doc)

            newly_added = evolve_schema(mysql_conn, table_name, new_df)
            if newly_added:
                logger.info("   schema evolved: +%s", newly_added)

            incremental_load_document(mysql_conn, table_name, doc_id, new_df)

        new_watermark = get_max_updated_at(mysql_conn, table_name)
        finish_log(mysql_conn, log_id, new_watermark, "complete")
        logger.info("   done")

    except Exception:
        if log_id:
            finish_log(mysql_conn, log_id, None, "failed")
        raise


def run_full_collection(mongo_client, mysql_conn, collection_name: str) -> None:
    logger.info("── %s", collection_name)

    collection = get_collection(mongo_client, collection_name)
    table_name = collection_name
    log_id     = None

    try:
        docs = fetch_all_documents(collection)
        if not docs:
            logger.info("   collection is empty, skipping")
            return

        log_id = start_log(mysql_conn, table_name, "full")
        df     = documents_to_dataframe(docs)
        create_table(mysql_conn, table_name, df)
        full_load(mysql_conn, table_name, df)

        watermark = get_max_updated_at(mysql_conn, table_name)
        finish_log(mysql_conn, log_id, watermark, "complete")
        logger.info("   %d rows inserted", len(df))

    except Exception:
        if log_id:
            finish_log(mysql_conn, log_id, None, "failed")
        raise



def run(
    source_db:   str | None  = None,
    target_db:   str | None  = None,
    mode:        str          = "incremental",   
    collections: list | None = None,             
) -> None:
    import modules.config as cfg
    import pymysql

    if source_db:
        cfg.MONGO_CONFIG["database"] = source_db
    if target_db:
        cfg.MYSQL_CONFIG["database"] = target_db

    src = cfg.MONGO_CONFIG["database"]
    tgt = cfg.MYSQL_CONFIG["database"]

    logger.info("source: %s  →  target: %s  [%s]", src, tgt, mode)

    start        = datetime.now()
    mongo_client = get_mongo_client()

    
    if mode == "full":
        logger.info("dropping database '%s' ...", tgt)
        _drop_database(tgt)
        logger.info("database dropped")

    ensure_database()
    mysql_conn = get_connection()
    ensure_log_table(mysql_conn)

    
    all_collections = discover_collections(mongo_client, exclude=EXCLUDE_COLLECTIONS)

    if not all_collections:
        logger.warning("no collections found, nothing to migrate")
        mongo_client.close()
        mysql_conn.close()
        return

    if mode == "incremental" and collections:
        
        unknown = [c for c in collections if c not in all_collections]
        if unknown:
            logger.warning("unknown collection(s) ignored: %s", unknown)
        target = [c for c in collections if c in all_collections]
        if not target:
            logger.error("none of the requested collections exist — aborting")
            mongo_client.close()
            mysql_conn.close()
            return
    else:
        target = all_collections

    logger.info("collections: %s", target)

    try:
        for col_name in target:
            try:
                if mode == "full":
                    run_full_collection(mongo_client, mysql_conn, col_name)
                else:
                    run_collection(mongo_client, mysql_conn, col_name)
            except Exception as exc:
                logger.error("   ERROR [%s]: %s", col_name, exc)
    finally:
        mongo_client.close()
        mysql_conn.close()

    logger.info("done in %.2fs", (datetime.now() - start).total_seconds())