
MONGO_CONFIG = {
    "host": "localhost",
    "port": 27017,
    "database": "source_db",
    "username": None,
    "password": None,
    "auth_source": "admin",
}

MYSQL_CONFIG = {
    "host": "localhost",
    "port": 3306,
    "user": "root",
    "password": "",
    "database": "target_db",
    "charset": "utf8mb4",
}

EXCLUDE_COLLECTIONS: list[str] = [
]

INSERT_BATCH_SIZE = 500
