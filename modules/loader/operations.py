# =============================================================================
# modules/loader/operations.py — Row-level MySQL operations
#
# Covers: watermark query, active row fetch, insert, update, soft-delete
# =============================================================================

import logging
from datetime import datetime
from typing import Optional

import pandas as pd
import pymysql.cursors

from modules.config import INSERT_BATCH_SIZE
from modules.loader.schema import FIXED_COLS

logger = logging.getLogger(__name__)


# ── Helpers ───────────────────────────────────────────────────────────────────

def _is_null(v) -> bool:
    """Return True for any null-like value: None, float NaN, or pandas NaT."""
    if v is None:
        return True
    if isinstance(v, float) and pd.isna(v):
        return True
    if isinstance(v, type(pd.NaT)) and pd.isnull(v):
        return True
    return False


def _to_row_dicts(df: pd.DataFrame) -> list[dict]:
    """Convert DataFrame rows to plain dicts, replacing NaN/NaT with None."""
    return [
        {k: (None if _is_null(v) else v) for k, v in row.items()}
        for row in df.to_dict(orient="records")
    ]


def _insert_sql(table_name: str, columns: list[str]) -> str:
    cols = ", ".join(f"`{c}`" for c in columns)
    vals = ", ".join("%s" for _ in columns)
    return f"INSERT INTO `{table_name}` ({cols}) VALUES ({vals})"


# ── Watermark ─────────────────────────────────────────────────────────────────

def get_max_updated_at(conn, table_name: str) -> Optional[datetime]:
    """Return the maximum updated_at across ALL rows (including soft-deleted)."""
    cur = conn.cursor()
    cur.execute(f"SELECT MAX(`updated_at`) FROM `{table_name}`")
    result = cur.fetchone()[0]
    cur.close()
    return result


# ── Reads ─────────────────────────────────────────────────────────────────────

def get_active_rows(conn, table_name: str, doc_id: str) -> pd.DataFrame:
    """Return all non-soft-deleted rows for a given _id."""
    cur = conn.cursor(pymysql.cursors.DictCursor)
    cur.execute(
        f"SELECT * FROM `{table_name}` WHERE `_id` = %s AND `is_deleted` = 0",
        (doc_id,),
    )
    rows = cur.fetchall()
    cur.close()
    return pd.DataFrame(rows) if rows else pd.DataFrame()


# ── Writes ────────────────────────────────────────────────────────────────────

def insert_rows(conn, table_name: str, df: pd.DataFrame) -> None:
    """Batch-insert all rows. Auto-assigns `id`; sets `is_deleted = 0`."""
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
    """UPDATE an active row matched by synthetic_pk."""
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
    """Soft-delete every active row for a given _id. Returns affected count."""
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
    """Soft-delete a single row identified by its synthetic_pk."""
    cur = conn.cursor()
    cur.execute(
        f"UPDATE `{table_name}` SET `is_deleted` = 1 "
        "WHERE `synthetic_pk` = %s AND `is_deleted` = 0",
        (synthetic_pk,),
    )
    conn.commit()
    cur.close()