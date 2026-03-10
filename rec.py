
import sys
from datetime import datetime, timedelta

import pymysql.cursors

from modules.config    import MONGO_CONFIG, MYSQL_CONFIG, EXCLUDE_COLLECTIONS
from modules.extractor import get_mongo_client, discover_collections
from modules.loader    import get_connection, table_exists, get_table_columns



def _scalar(conn, sql, params=None):
    cur = conn.cursor()
    cur.execute(sql, params or ())
    row = cur.fetchone()
    cur.close()
    return row[0] if row else None


def _fetch(conn, sql, params=None):
    cur = conn.cursor(pymysql.cursors.DictCursor)
    cur.execute(sql, params or ())
    rows = cur.fetchall()
    cur.close()
    return rows


def _norm_ts(v, round_ms=False):
    if v is None:
        return None
    dt = None
    if isinstance(v, str):
        for fmt in ("%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%dT%H:%M:%S.%fZ",
                    "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S"):
            try:
                dt = datetime.strptime(v, fmt).replace(tzinfo=None)
                break
            except ValueError:
                continue
    elif isinstance(v, datetime):
        dt = v.replace(tzinfo=None)
    if dt is None:
        return None
    if round_ms and dt.microsecond >= 500000:
        dt = dt + timedelta(seconds=1)
    return dt.replace(microsecond=0)



_FLATTEN_JS = """
function(doc) {
    const result = new Set();
    function isDate(v) {
        return Object.prototype.toString.call(v) === '[object Date]';
    }
    function flatten(obj, prefix) {
        for (const key in obj) {
            if (key === '_id') continue;
            const value = obj[key];
            const newKey = prefix ? prefix + '_' + key : key;
            if (value === null || value === undefined) {
                result.add(newKey);
            } else if (isDate(value)) {
                result.add(newKey);
            } else if (Array.isArray(value)) {
                if (value.length > 0 && value[0] !== null
                        && typeof value[0] === 'object' && !isDate(value[0])) {
                    flatten(value[0], newKey);
                } else {
                    result.add(newKey);
                }
            } else if (typeof value === 'object') {
                flatten(value, newKey);
            } else {
                result.add(newKey);
            }
        }
    }
    flatten(doc, '');
    return Array.from(result);
}
"""

_FIXED_KEYS = {"_id", "id", "synthetic_pk", "is_deleted", "updated_at"}


def _mongo_column_count(collection):
    try:
        pipeline = [
            {"$project": {
                "keys": {
                    "$function": {
                        "lang": "js",
                        "args": ["$$ROOT"],
                        "body": _FLATTEN_JS,
                    }
                }
            }},
            {"$unwind": "$keys"},
            {"$group": {"_id": None, "columns": {"$addToSet": "$keys"}}},
            {"$project": {"_id": 0, "columns": 1}},
        ]
        result = list(collection.aggregate(pipeline))
        if not result:
            return set()
        cols = set(result[0].get("columns", [])) - _FIXED_KEYS
        return cols
    except Exception as e:
        return set()


def _mongo_doc_count(collection):
    return collection.count_documents({})


def _mongo_updated_at_map(collection, ids):
    docs = collection.find(
        {"_id": {"$in": list(ids)}},
        {"_id": 1, "updated_at": 1}
    )
    result = {}
    for doc in docs:
        result[str(doc["_id"])] = _norm_ts(doc.get("updated_at"), round_ms=True)
    return result



_FIXED_COLS = {"id", "synthetic_pk", "_id", "is_deleted", "updated_at"}


def _mysql_column_count(mysql_conn, table):
    all_cols = set(get_table_columns(mysql_conn, table).keys())
    return all_cols - _FIXED_COLS


def _mysql_uid_count(mysql_conn, table):
    return _scalar(mysql_conn,
        f"SELECT COUNT(DISTINCT `_id`) FROM `{table}` WHERE is_deleted=0") or 0


def _mysql_updated_at_map(mysql_conn, table):
    rows = _fetch(mysql_conn, f"""
        SELECT `_id`, MAX(`updated_at`) AS updated_at
        FROM `{table}`
        WHERE is_deleted = 0
        GROUP BY `_id`
    """)
    return {r["_id"]: _norm_ts(r["updated_at"]) for r in rows}



def reconcile_collection(mongo_client, mysql_conn, name):
    db         = mongo_client[MONGO_CONFIG["database"]]
    collection = db[name]

    mongo_cols = _mongo_column_count(collection)
    mysql_cols = _mysql_column_count(mysql_conn, name)

    mongo_col_count = len(mongo_cols)
    mysql_col_count = len(mysql_cols)
    cols_match      = mongo_col_count == mysql_col_count

    extra_in_mysql  = sorted(mysql_cols - mongo_cols)
    extra_in_mongo  = sorted(mongo_cols - mysql_cols)

    mongo_doc_count = _mongo_doc_count(collection)
    mysql_uid_count = _mysql_uid_count(mysql_conn, name)
    ids_match       = mongo_doc_count == mysql_uid_count

    mysql_ts_map = _mysql_updated_at_map(mysql_conn, name)
    mysql_ids    = set(mysql_ts_map.keys())

    from bson import ObjectId
    def _to_mongo_id(s):
        try:    return ObjectId(s)
        except: return s

    mongo_ids_for_query = [_to_mongo_id(i) for i in mysql_ids]
    mongo_ts_map = _mongo_updated_at_map(collection, mongo_ids_for_query)

    match_count    = 0
    mismatch_count = 0
    missing_count  = 0
    mismatch_ids   = []

    for uid, mysql_ts in mysql_ts_map.items():
        if uid not in mongo_ts_map:
            missing_count += 1
            continue
        mongo_ts = mongo_ts_map[uid]
        if mongo_ts == mysql_ts:
            match_count += 1
        else:
            mismatch_count += 1
            if len(mismatch_ids) < 5:
                mismatch_ids.append({
                    "_id":      uid,
                    "mongo_ts": str(mongo_ts),
                    "mysql_ts": str(mysql_ts),
                })

    return {
        "name":             name,
        "mongo_doc_count":  mongo_doc_count,
        "mysql_uid_count":  mysql_uid_count,
        "ids_match":        ids_match,
        "mongo_col_count":  mongo_col_count,
        "mysql_col_count":  mysql_col_count,
        "cols_match":       cols_match,
        "extra_in_mysql":   extra_in_mysql,
        "extra_in_mongo":   extra_in_mongo,
        "ts_match":         match_count,
        "ts_mismatch":      mismatch_count,
        "ts_missing":       missing_count,
        "mismatch_ids":     mismatch_ids,
    }



def _print_table(headers, rows):
    widths = [len(h) for h in headers]
    for row in rows:
        for i, cell in enumerate(row):
            widths[i] = max(widths[i], len(str(cell)))

    sep = "  +" + "+".join("-" * (w + 2) for w in widths) + "+"

    def _row(cells):
        parts = [" " + str(c).ljust(w) + " " for c, w in zip(cells, widths)]
        return "  |" + "|".join(parts) + "|"

    print(sep)
    print(_row(headers))
    print(sep)
    for r in rows:
        print(_row(r))
    print(sep)



def print_report(summaries, source_db, target_db):
    W   = 76
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    print()
    print("=" * W)
    print("  POST-PIPELINE RECONCILIATION")
    print(f"  {now}   {source_db} (Mongo)  ->  {target_db} (MySQL)")
    print("=" * W)

    all_mismatch_blocks = []

    for s in summaries:
        all_ok = s["ids_match"] and s["cols_match"] and s["ts_mismatch"] == 0
        icon   = "[OK]" if all_ok else "[FAIL]"

        print()
        print(f"  {icon}  {s['name']}")
        print("  " + "-" * (W - 2))

        rows = [
            [
                "Document / ID count",
                f"{s['mongo_doc_count']:,}",
                f"{s['mysql_uid_count']:,}",
                "OK" if s["ids_match"] else "FAIL",
                "" if s["ids_match"] else
                f"{abs(s['mongo_doc_count'] - s['mysql_uid_count']):+,} diff",
            ],
            [
                "Column count",
                f"{s['mongo_col_count']:,}",
                f"{s['mysql_col_count']:,}",
                "OK" if s["cols_match"] else "FAIL",
                "" if s["cols_match"] else
                (f"+mysql: {s['extra_in_mysql'][:3]}" if s["extra_in_mysql"]
                 else f"+mongo: {s['extra_in_mongo'][:3]}"),
            ],
        ]

        _print_table(["Check", "MongoDB", "MySQL", "Status", "Notes"], rows)

        ts_status = "OK" if s["ts_mismatch"] == 0 else "FAIL"
        ts_note   = f"  ({s['ts_missing']} missing from Mongo)" if s["ts_missing"] else ""
        print(f"\n  updated_at  [{ts_status}]  "
              f"{s['ts_match']} matched  /  {s['ts_mismatch']} mismatched"
              f"{ts_note}")

        if s["mismatch_ids"]:
            all_mismatch_blocks.append((s["name"], s["mismatch_ids"]))

    if all_mismatch_blocks:
        print()
        print("=" * W)
        print("  UPDATED_AT MISMATCHES  (sample, up to 5 per collection)")
        print("-" * W)
        for col_name, mids in all_mismatch_blocks:
            print(f"\n  {col_name}")
            ts_rows = [
                [m["_id"], m["mongo_ts"][:19], m["mysql_ts"][:19]]
                for m in mids
            ]
            _print_table(["_id", "Mongo updated_at", "MySQL updated_at"], ts_rows)

    print()
    print("=" * W)
    print("  SUMMARY")
    print("-" * W)

    sum_rows = []
    for s in summaries:
        sum_rows.append([
            s["name"],
            f"{s['mongo_doc_count']:,}",
            f"{s['mysql_uid_count']:,}",
            "OK"   if s["ids_match"]  else "FAIL",
            f"{s['mongo_col_count']:,}",
            f"{s['mysql_col_count']:,}",
            "OK"   if s["cols_match"] else "FAIL",
            f"{s['ts_match']:,}",
            f"{s['ts_mismatch']:,}",
        ])

    _print_table(
        ["Collection", "Mongo docs", "MySQL IDs", "IDs",
         "Mongo cols", "MySQL cols", "Cols",
         "TS match", "TS mismatch"],
        sum_rows,
    )

    total_mismatch = sum(s["ts_mismatch"] for s in summaries)
    all_synced = all(
        s["ids_match"] and s["cols_match"] and s["ts_mismatch"] == 0
        for s in summaries
    )

    print()
    if all_synced:
        print("  [OK]  All collections in sync.")
    else:
        if not all(s["ids_match"] for s in summaries):
            print("  [FAIL]  Document count mismatch — some IDs may be missing.")
        if not all(s["cols_match"] for s in summaries):
            print("  [FAIL]  Column count mismatch — schema may have drifted.")
        if total_mismatch:
            print(f"  [FAIL]  {total_mismatch} updated_at mismatch(es) — data may differ.")

    print()
    print("=" * W)
    print()



def run(mongo_client=None, mysql_conn=None,
        source_db=None, target_db=None, collections=None):
    import modules.config as cfg
    owns = mongo_client is None

    if owns:
        if source_db: cfg.MONGO_CONFIG["database"] = source_db
        if target_db: cfg.MYSQL_CONFIG["database"] = target_db
        print(f"\n  Reconciling  MongoDB({cfg.MONGO_CONFIG['database']})"
              f"  ->  MySQL({cfg.MYSQL_CONFIG['database']}) ...")
        mongo_client = get_mongo_client()
        mysql_conn   = get_connection()

    src = cfg.MONGO_CONFIG["database"]
    tgt = cfg.MYSQL_CONFIG["database"]

    if collections is None:
        collections = discover_collections(mongo_client, exclude=EXCLUDE_COLLECTIONS)

    summaries = []
    for col in collections:
        if not table_exists(mysql_conn, col):
            print(f"  Skipping {col} -- table not found in MySQL")
            continue
        print(f"  Checking {col} ...", end="\r", flush=True)
        summaries.append(reconcile_collection(mongo_client, mysql_conn, col))

    if owns:
        mongo_client.close()
        mysql_conn.close()

    print(" " * 50, end="\r")
    if summaries:
        print_report(summaries, src, tgt)


if __name__ == "__main__":
    args = sys.argv[1:]
    run(
        source_db=args[0] if len(args) >= 1 else None,
        target_db=args[1] if len(args) >= 2 else None,
    )