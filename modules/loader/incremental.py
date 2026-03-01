# =============================================================================
# modules/loader/incremental.py — Full load and incremental mutation logic
#
# Handles all 7 document mutation cases:
#   1  New document               → INSERT all rows
#   2  New scalar key             → ALTER TABLE (via evolve_schema) + UPDATE rows
#   3  New array item             → INSERT new synthetic_pk rows
#   4  Scalar value changed       → UPDATE all rows for this _id
#   5  Array item value changed   → UPDATE that specific synthetic_pk row
#   6  Scalar key deleted         → soft-delete all rows, re-INSERT with NULL
#   7  Array item deleted         → soft-delete that specific synthetic_pk row
# =============================================================================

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
    """Insert all rows. Table must already be created before calling this."""
    insert_rows(conn, table_name, df)
    logger.debug("Full load: %d rows → `%s`.", len(df), table_name)


def _detect_scalar_deletion(
    existing_df: pd.DataFrame,
    new_df: pd.DataFrame,
    table_cols: dict[str, str],
) -> bool:
    """
    Return True (Case 6) if a scalar column that was non-NULL for this _id
    in MySQL is now NULL or absent across ALL incoming rows.
    Covers both $unset and explicit null assignments.
    """
    skip = FIXED_COLS | {"id"}
    for col in table_cols:
        if col in skip:
            continue
        if col not in existing_df.columns:
            continue
        if existing_df[col].dropna().empty:
            continue  # was already all-NULL — not a deletion event
        if col not in new_df.columns or new_df[col].dropna().empty:
            return True
    return False


def incremental_load_document(
    conn,
    table_name: str,
    doc_id: str,
    new_df: pd.DataFrame,
) -> None:
    """
    Apply the correct mutation strategy for one updated MongoDB document.
    evolve_schema() (Case 2) must be called by the caller before this function.
    """
    existing_df = get_active_rows(conn, table_name, doc_id)
    table_cols  = get_table_columns(conn, table_name)

    # ── Case 1: brand new document ────────────────────────────────────────────
    if existing_df.empty:
        logger.debug("[Case 1] New doc _id=%s → INSERT %d rows", doc_id, len(new_df))
        insert_rows(conn, table_name, new_df)
        return

    existing_pks = set(existing_df["synthetic_pk"].tolist())
    new_pks      = set(new_df["synthetic_pk"].tolist())

    # ── Case 6: scalar key deleted ────────────────────────────────────────────
    # Check before cases 3/4/5 — most disruptive change, needs full re-insert
    if _detect_scalar_deletion(existing_df, new_df, table_cols):
        logger.debug("[Case 6] Scalar deleted for _id=%s → soft-delete all + re-insert", doc_id)
        soft_delete_all(conn, table_name, doc_id)
        insert_rows(conn, table_name, new_df)
        return

    # ── Case 7: array item deleted ────────────────────────────────────────────
    for pk in existing_pks - new_pks:
        logger.debug("[Case 7] Array item deleted → soft-delete pk=%s", pk)
        soft_delete_by_pk(conn, table_name, pk)

    # ── Case 3: new array item ────────────────────────────────────────────────
    new_only = new_pks - existing_pks
    if new_only:
        to_insert = new_df[new_df["synthetic_pk"].isin(new_only)]
        logger.debug("[Case 3] New array items for _id=%s → INSERT %d rows", doc_id, len(to_insert))
        insert_rows(conn, table_name, to_insert)

    # ── Cases 4 & 5: value changed (scalar or array item) ────────────────────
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
    """Normalise a value for comparison: None, NaN, and NaT all become None."""
    if val is None:
        return None
    if isinstance(val, float) and pd.isna(val):
        return None
    if isinstance(val, type(pd.NaT)) and pd.isnull(val):
        return None
    return val