import logging

import pandas as pd

from modules.loader.schema     import FIXED_COLS, get_table_columns
from modules.loader.operations import (
    get_active_rows,
    insert_rows,
    update_row,
    soft_delete_all,
    soft_delete_by_pk,
)

logger = logging.getLogger(__name__)

def full_load(conn, table_name: str, df: pd.DataFrame) -> None:

    insert_rows(conn, table_name, df)
    logger.debug("Full load: %d rows → `%s`.", len(df), table_name)

def _detect_scalar_deletion(
    existing_df: pd.DataFrame,
    new_df: pd.DataFrame,
    table_cols: dict[str, str],
) -> bool:

    skip = FIXED_COLS | {"id"}
    for col in table_cols:
        if col in skip:
            continue
        if col not in existing_df.columns:
            continue
        if existing_df[col].dropna().empty:
            continue
        if col not in new_df.columns or new_df[col].dropna().empty:
            return True
    return False

def incremental_load_document(
    conn,
    table_name: str,
    doc_id: str,
    new_df: pd.DataFrame,
) -> None:

    existing_df = get_active_rows(conn, table_name, doc_id)
    table_cols  = get_table_columns(conn, table_name)

    if existing_df.empty:
        logger.debug("[Case 1] New doc _id=%s → INSERT %d rows", doc_id, len(new_df))
        insert_rows(conn, table_name, new_df)
        return

    existing_pks = set(existing_df["synthetic_pk"].tolist())
    new_pks      = set(new_df["synthetic_pk"].tolist())

    if _detect_scalar_deletion(existing_df, new_df, table_cols):
        logger.debug("[Case 6] Scalar deleted for _id=%s → soft-delete all + re-insert", doc_id)
        soft_delete_all(conn, table_name, doc_id)
        insert_rows(conn, table_name, new_df)
        return

    for pk in existing_pks - new_pks:
        logger.debug("[Case 7] Array item deleted → soft-delete pk=%s", pk)
        soft_delete_by_pk(conn, table_name, pk)

    new_only = new_pks - existing_pks
    if new_only:
        to_insert = new_df[new_df["synthetic_pk"].isin(new_only)]
        logger.debug("[Case 3] New array items for _id=%s → INSERT %d rows", doc_id, len(to_insert))
        insert_rows(conn, table_name, to_insert)

    for pk in existing_pks & new_pks:
        new_row      = new_df[new_df["synthetic_pk"] == pk].iloc[0].to_dict()
        existing_row = existing_df[existing_df["synthetic_pk"] == pk].iloc[0].to_dict()

        changed = any(
            _norm(new_row.get(col)) != _norm(existing_row.get(col))
            for col in new_row
            if col not in ("id", "synthetic_pk", "is_deleted")
        )

        if changed:
            logger.debug("[Case 4/5] Value change for pk=%s → UPDATE", pk)
            update_row(conn, table_name, pk, new_row)

def _norm(val):

    if val is None:
        return None
    if isinstance(val, float) and pd.isna(val):
        return None
    if isinstance(val, type(pd.NaT)) and pd.isnull(val):
        return None
    return val