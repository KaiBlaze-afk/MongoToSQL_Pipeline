import logging
from datetime import datetime
from typing import Optional

logger = logging.getLogger(__name__)

LOG_TABLE = "_pipeline_log"

_CREATE_DDL = """
CREATE TABLE IF NOT EXISTS `_pipeline_log` (
    `id`         INT AUTO_INCREMENT PRIMARY KEY,
    `table_name` VARCHAR(255) NOT NULL,
    `load_type`  VARCHAR(20)  NOT NULL,
    `start_time` DATETIME     NOT NULL,
    `end_time`   DATETIME,
    `watermark`  DATETIME,
    `status`     VARCHAR(20)  NOT NULL DEFAULT 'running',
    INDEX `idx_log_table` (`table_name`),
    INDEX `idx_log_status` (`status`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""


def ensure_log_table(conn) -> None:
    cur = conn.cursor()
    cur.execute(_CREATE_DDL)
    conn.commit()
    cur.close()


def start_log(conn, table_name: str, load_type: str) -> int:
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO `_pipeline_log` (table_name, load_type, start_time, status) "
        "VALUES (%s, %s, %s, 'running')",
        (table_name, load_type, datetime.now()),
    )
    conn.commit()
    log_id = cur.lastrowid
    cur.close()
    return log_id


def finish_log(conn, log_id: int, watermark: Optional[datetime], status: str) -> None:
    cur = conn.cursor()
    cur.execute(
        "UPDATE `_pipeline_log` "
        "SET end_time=%s, watermark=%s, status=%s "
        "WHERE id=%s",
        (datetime.now(), watermark, status, log_id),
    )
    conn.commit()
    cur.close()


def get_last_watermark(conn, table_name: str) -> Optional[datetime]:
    cur = conn.cursor()
    cur.execute(
        "SELECT watermark FROM `_pipeline_log` "
        "WHERE table_name = %s AND status = 'complete' "
        "ORDER BY id DESC LIMIT 1",
        (table_name,),
    )
    row = cur.fetchone()
    cur.close()
    return row[0] if row else None