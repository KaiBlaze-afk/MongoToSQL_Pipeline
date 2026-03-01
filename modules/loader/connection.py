# =============================================================================
# modules/loader/connection.py — MySQL connection management
# =============================================================================

import pymysql
import pymysql.cursors

from modules.config import MYSQL_CONFIG


def _connect(with_db: bool = True) -> pymysql.connections.Connection:
    cfg = {
        "host":    MYSQL_CONFIG["host"],
        "port":    MYSQL_CONFIG["port"],
        "user":    MYSQL_CONFIG["user"],
        "password":MYSQL_CONFIG["password"],
        "charset": MYSQL_CONFIG.get("charset", "utf8mb4"),
    }
    if with_db:
        cfg["db"] = MYSQL_CONFIG["database"]
    return pymysql.connect(**cfg)


def ensure_database() -> None:
    """Create the target MySQL database if it does not exist."""
    conn = _connect(with_db=False)
    cur  = conn.cursor()
    db   = MYSQL_CONFIG["database"]
    cur.execute(
        f"CREATE DATABASE IF NOT EXISTS `{db}` "
        "CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci"
    )
    conn.commit()
    cur.close()
    conn.close()


def get_connection() -> pymysql.connections.Connection:
    """Return an open connection to the target MySQL database."""
    return _connect(with_db=True)
