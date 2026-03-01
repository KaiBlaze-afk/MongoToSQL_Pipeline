# =============================================================================
# modules/config.py — Connection settings and pipeline configuration
# =============================================================================

MONGO_CONFIG = {
    "host": "localhost",
    "port": 27017,
    "database": "source_db",
    "username": None,        # set if auth is enabled
    "password": None,        # set if auth is enabled
    "auth_source": "admin",  # only used when username is set
}

MYSQL_CONFIG = {
    "host": "localhost",
    "port": 3306,
    "user": "root",
    "password": "",
    "database": "target_db",
    "charset": "utf8mb4",
}

# Collections to exclude from auto-discovery (everything else is migrated)
EXCLUDE_COLLECTIONS: list[str] = [
    # "audit_logs",
]

# Batch size for MySQL INSERT executemany() calls
INSERT_BATCH_SIZE = 500
