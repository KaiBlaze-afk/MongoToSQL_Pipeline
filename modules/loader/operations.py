import logging
from datetime import datetime
from typing import Optional

import pandas as pd
import pymysql.cursors

from modules.config import INSERT_BATCH_SIZE
from modules.loader.schema import FIXED_COLS

logger = logging.getLogger(__name__)

def _is_null(v) -> bool:

    if v is None:
        return True
    if isinstance(v, float) and pd.isna(v):
        return True
    if isinstance(v, type(pd.NaT)) and pd.isnull(v):
        return True
    return False

def _to_row_dicts(df: pd.DataFrame) -> list[dict]:

    return [
        {k: (None if _is_null(v) else v) for k, v in row.items()}
        for row in df.to_dict(orient="records")
    ]

def _insert_sql(table_name: str, columns: list[str]) -> str:
    cols = ", ".join(f"`{c}`" for c in columns)
    vals = ", ".join("%s" for _ in columns)
    return f"INSERT INTO `{table_name}` ({cols}) VALUES ({vals})"

def get_max_updated_at(conn, table_name: str) -> Optional[datetime]:

    cur = conn.cursor()
    cur.execute(f"SELECT MAX(`updated_at`) FROM `{table_name}`")
    result = cur.fetchone()[0]
    cur.close()
    return result

def get_active_rows(conn, table_name: str, doc_id: str) -> pd.DataFrame:

    cur = conn.cursor(pymysql.cursors.DictCursor)
    cur.execute(
        f"SELECT * FROM `{table_name}` WHERE `_id` = %s AND `is_deleted` = 0",
        (doc_id,),
    )
    rows = cur.fetchall()
    cur.close()
    return pd.DataFrame(rows) if rows else pd.DataFrame()

def insert_rows(conn, table_name: str, df: pd.DataFrame) -> None:

    if df.empty:
        return

    cols = [c for c in df.columns if c != "id"]
    if "is_deleted" not in cols:
        df = df.copy()
        df["is_deleted"] = 0
        cols.append("is_deleted")

    sql  = _insert_sql(table_name, cols)
    rows = _to_row_dicts(df[cols])
    data = [tuple(r[c] for c in cols) for r in rows]

    cur = conn.cursor()
    for i in range(0, len(data), INSERT_BATCH_SIZE):
        cur.executemany(sql, data[i : i + INSERT_BATCH_SIZE])
    conn.commit()
    cur.close()

def update_row(conn, table_name: str, synthetic_pk: str, row: dict) -> None:

    skip = {"id", "synthetic_pk", "is_deleted"}
    pairs = {k: v for k, v in row.items() if k not in skip}
    if not pairs:
        return

    set_sql = ", ".join(f"`{k}` = %s" for k in pairs)
    values  = [None if _is_null(v) else v for v in pairs.values()]
    values.append(synthetic_pk)

    cur = conn.cursor()
    cur.execute(
        f"UPDATE `{table_name}` SET {set_sql} "
        "WHERE `synthetic_pk` = %s AND `is_deleted` = 0",
        values,
    )
    conn.commit()
    cur.close()

def soft_delete_all(conn, table_name: str, doc_id: str) -> int:

    cur = conn.cursor()
    cur.execute(
        f"UPDATE `{table_name}` SET `is_deleted` = 1 "
        "WHERE `_id` = %s AND `is_deleted` = 0",
        (doc_id,),
    )
    count = cur.rowcount
    conn.commit()
    cur.close()
    return count

def soft_delete_by_pk(conn, table_name: str, synthetic_pk: str) -> None:

    cur = conn.cursor()
    cur.execute(
        f"UPDATE `{table_name}` SET `is_deleted` = 1 "
        "WHERE `synthetic_pk` = %s AND `is_deleted` = 0",
        (synthetic_pk,),
    )
    conn.commit()
    cur.close()