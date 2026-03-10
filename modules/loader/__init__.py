from modules.loader.connection  import get_connection, ensure_database
from modules.loader.schema      import (
    table_exists,
    get_table_columns,
    create_table,
    evolve_schema,
    FIXED_DDL,
    FIXED_COLS,
)
from modules.loader.operations  import (
    get_max_updated_at,
    get_active_rows,
    insert_rows,
    update_row,
    soft_delete_all,
    soft_delete_by_pk,
)
from modules.loader.incremental import full_load, incremental_load_document
from modules.loader.log         import (
    ensure_log_table,
    start_log,
    finish_log,
    get_last_watermark,
)

__all__ = [
    "get_connection", "ensure_database",
    "table_exists", "get_table_columns", "create_table", "evolve_schema",
    "FIXED_DDL", "FIXED_COLS",
    "get_max_updated_at", "get_active_rows",
    "insert_rows", "update_row", "soft_delete_all", "soft_delete_by_pk",
    "full_load", "incremental_load_document",
    "ensure_log_table", "start_log", "finish_log", "get_last_watermark",
]