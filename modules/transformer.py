# =============================================================================
# modules/transformer.py — Flatten nested MongoDB documents → pandas DataFrame
#
# Rules:
#   • dict  → flatten inline, keys joined with "_"
#   • list  → explode (one row per element)
#   • multiple lists at same level → cartesian cross-join
#   • lists inside lists → recursive explode
#   • synthetic_pk = "{_id}__{field}:{idx}__..." or "{_id}__scalar"
# =============================================================================

import json
import logging
from datetime import datetime
from itertools import product as cartesian_product
from typing import Any

import numpy as np
import pandas as pd
from bson import ObjectId

logger = logging.getLogger(__name__)

# ── MySQL type priority list ──────────────────────────────────────────────────
# bool MUST come before int — bool is a subclass of int in Python
_TYPE_MAP = [
    (bool,     "TINYINT(1)"),
    (int,      "BIGINT"),
    (float,    "DOUBLE"),
    (datetime, "DATETIME"),
    (ObjectId, "VARCHAR(255)"),
    (str,      "TEXT"),
]

# ISO 8601 patterns tried in order (most specific first)
_DATETIME_FORMATS = [
    "%Y-%m-%dT%H:%M:%SZ",
    "%Y-%m-%dT%H:%M:%S.%fZ",
    "%Y-%m-%dT%H:%M:%S%z",
    "%Y-%m-%dT%H:%M:%S.%f%z",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%dT%H:%M:%S.%f",
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d",
]


def _parse_datetime_string(val: str) -> datetime | None:
    for fmt in _DATETIME_FORMATS:
        try:
            return datetime.strptime(val, fmt)
        except ValueError:
            continue
    return None


def convert_value(val: Any) -> Any:
    """Convert a raw MongoDB value to a MySQL-safe Python type."""
    if val is None:
        return None
    if isinstance(val, float) and np.isnan(val):
        return None
    if isinstance(val, ObjectId):
        return str(val)
    if isinstance(val, bool):
        return int(val)
    if isinstance(val, datetime):
        return val.replace(tzinfo=None)
    if isinstance(val, str):
        parsed = _parse_datetime_string(val)
        if parsed is not None:
            return parsed.replace(tzinfo=None)
        return val
    if isinstance(val, (dict, list)):
        return json.dumps(val, default=str)
    return val


def infer_mysql_type(series: pd.Series) -> str:
    """Infer the best MySQL column type from a pandas Series."""
    non_null = series.dropna()
    if non_null.empty:
        return "TEXT"
    sample = non_null.head(200).tolist()
    for py_type, sql_type in _TYPE_MAP:
        if all(isinstance(v, py_type) for v in sample):
            return sql_type
    return "TEXT"


# ── Core recursive flattening ─────────────────────────────────────────────────

def _flatten(doc: dict, prefix: str = "") -> list[tuple[dict, dict]]:
    """
    Recursively flatten a document dict.

    Returns list of (flat_row, index_sig) tuples where:
      flat_row   — flat column→value dict
      index_sig  — {array_field: index} used to build synthetic_pk
    """
    base_row: dict = {}
    explosion_groups: list[list[tuple[dict, dict]]] = []

    for key, value in doc.items():
        col = f"{prefix}{key}" if prefix else key

        if isinstance(value, dict):
            sub = _flatten(value, prefix=col + "_")
            if len(sub) == 1 and not sub[0][1]:
                base_row.update(sub[0][0])
            else:
                explosion_groups.append(sub)

        elif isinstance(value, list):
            if not value:
                base_row[col] = None
                continue
            group: list[tuple[dict, dict]] = []
            for idx, item in enumerate(value):
                if isinstance(item, dict):
                    for sub_row, sub_sig in _flatten(item, prefix=col + "_"):
                        group.append((sub_row, {col: idx, **sub_sig}))
                elif isinstance(item, list):
                    for sub_row, sub_sig in _flatten({key: item}, prefix=prefix):
                        group.append((sub_row, {col: idx, **sub_sig}))
                else:
                    group.append(({col: convert_value(item)}, {col: idx}))
            explosion_groups.append(group)

        else:
            base_row[col] = convert_value(value)

    if not explosion_groups:
        return [(base_row, {})]

    result: list[tuple[dict, dict]] = []
    for combo in cartesian_product(*explosion_groups):
        merged_row = dict(base_row)
        merged_sig: dict = {}
        for part_row, part_sig in combo:
            merged_row.update(part_row)
            merged_sig.update(part_sig)
        result.append((merged_row, merged_sig))

    return result


def _make_synthetic_pk(doc_id: str, index_sig: dict) -> str:
    """
    Build a stable, deterministic synthetic PK.
      No arrays:    "{doc_id}__scalar"
      With arrays:  "{doc_id}__{field1}:{idx1}__{field2}:{idx2}..."
    """
    if not index_sig:
        return f"{doc_id}__scalar"
    parts = "__".join(f"{k}:{v}" for k, v in sorted(index_sig.items()))
    return f"{doc_id}__{parts}"


def document_to_dataframe(doc: dict) -> pd.DataFrame:
    """Convert a single MongoDB document to a pandas DataFrame."""
    doc_id = str(doc.get("_id", ""))
    rows = []
    for flat_row, index_sig in _flatten(doc):
        flat_row["synthetic_pk"] = _make_synthetic_pk(doc_id, index_sig)
        flat_row["_id"] = doc_id
        rows.append(flat_row)

    df = pd.DataFrame(rows)
    _reorder_columns(df)
    return df


def documents_to_dataframe(docs: list[dict]) -> pd.DataFrame:
    """Convert a list of MongoDB documents to a single unioned DataFrame."""
    if not docs:
        return pd.DataFrame()
    import warnings
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        df = pd.concat(
            [document_to_dataframe(doc) for doc in docs],
            ignore_index=True,
            sort=False,
        )
    _reorder_columns(df)
    return df


def _reorder_columns(df: pd.DataFrame) -> None:
    """Move synthetic_pk and _id to front; is_deleted and updated_at to back."""
    front = [c for c in ("synthetic_pk", "_id") if c in df.columns]
    back  = [c for c in ("is_deleted", "updated_at") if c in df.columns]
    mid   = [c for c in df.columns if c not in front + back]
    for i, col in enumerate(front + mid + back):
        df.insert(i, col, df.pop(col))
