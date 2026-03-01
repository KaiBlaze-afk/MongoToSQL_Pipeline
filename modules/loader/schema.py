# =============================================================================
# modules/loader/schema.py — Table DDL, creation, and schema evolution
# =============================================================================

import logging

import pymysql.cursors

from modules.config import MYSQL_CONFIG
from modules.transformer import infer_mysql_type

logger = logging.getLogger(__name__)

# ── Fixed columns present in every migrated table ────────────────────────────
# id           — auto-increment surrogate (survives soft-delete + re-insert cycles)
# synthetic_pk — stable row identity: {_id}__{array_field}:{idx}...
# _id          — original MongoDB document id
# is_deleted   — soft-delete flag (0 = active, 1 = deleted)
# updated_at   — mirrored from MongoDB; used as the incremental watermark

FIXED_DDL: dict[str, str] = {
    "id":           "INT AUTO_INCREMENT PRIMARY KEY",
    "synthetic_pk": "VARCHAR(768) NOT NULL",
    "_id":          "VARCHAR(255) NOT NULL",
    "is_deleted":   "TINYINT(1)   NOT NULL DEFAULT 0",
    "updated_at":   "DATETIME",
}
FIXED_COLS: set[str] = set(FIXED_DDL)


def table_exists(conn, table_name: str) -> bool:
    cur = conn.cursor()
    cur.execute(
        "SELECT COUNT(*) FROM information_schema.tables "
        "WHERE table_schema = %s AND table_name = %s",
        (MYSQL_CONFIG["database"], table_name),
    )
    exists = cur.fetchone()[0] > 0
    cur.close()
    return exists


def get_table_columns(conn, table_name: str) -> dict[str, str]:
    """Return {column_name: COLUMN_TYPE} for an existing table."""
    cur = conn.cursor()
    cur.execute(
        "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.columns "
        "WHERE table_schema = %s AND table_name = %s "
        "ORDER BY ORDINAL_POSITION",
        (MYSQL_CONFIG["database"], table_name),
    )
    cols = {row[0]: row[1] for row in cur.fetchall()}
    cur.close()
    return cols


def create_table(conn, table_name: str, df) -> None:
    """
    CREATE TABLE inferred from a DataFrame.
    Fixed columns are defined explicitly; dynamic columns are type-inferred.
    """
    col_defs = []

    for col, ddl in FIXED_DDL.items():
        col_defs.append(f"  `{col}` {ddl}")

    for col in df.columns:
        if col in FIXED_COLS or col == "id":
            continue
        sql_type = infer_mysql_type(df[col])
        col_defs.append(f"  `{col}` {sql_type}")

    col_defs += [
        "  INDEX `idx_synthetic_pk` (`synthetic_pk`(255))",
        "  INDEX `idx_id` (`_id`)",
        "  INDEX `idx_updated_at` (`updated_at`)",
        "  INDEX `idx_is_deleted` (`is_deleted`)",
    ]

    ddl_sql = (
        f"CREATE TABLE IF NOT EXISTS `{table_name}` (\n"
        + ",\n".join(col_defs)
        + "\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"
    )

    cur = conn.cursor()
    cur.execute(ddl_sql)
    conn.commit()
    cur.close()
    logger.debug("Created table `%s`.", table_name)


def evolve_schema(conn, table_name: str, df) -> list[str]:
    """
    Add any columns present in df but missing from the MySQL table.
    MySQL automatically sets existing rows to NULL for new columns.
    Returns the list of newly added column names.
    """
    existing = get_table_columns(conn, table_name)
    added = []
    cur = conn.cursor()

    for col in df.columns:
        if col in existing or col in FIXED_COLS or col == "id":
            continue
        sql_type = infer_mysql_type(df[col])
        cur.execute(f"ALTER TABLE `{table_name}` ADD COLUMN `{col}` {sql_type}")
        added.append(col)

    if added:
        conn.commit()
    cur.close()
    return added
