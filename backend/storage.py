"""
storage.py
----------
Persistence layer abstraction.

Supports two backends (configured in config.yaml):
  - SQLite  : local development / testing (default)
  - DynamoDB: AWS cloud deployment

Both expose the same interface:
    store(payload)          -> None
    get_latest(n)           -> list[dict]
    get_by_type(type, n)    -> list[dict]
    get_stats()             -> dict
"""

import os
import json
import logging
import sqlite3
import threading
from datetime import datetime, timezone

logger = logging.getLogger("Storage")

# ------------------------------------------------------------------
# SQLite Storage
# ------------------------------------------------------------------

class SQLiteStorage:
    """
    SQLite-based persistent storage for sensor payloads.
    Thread-safe via a module-level lock.
    """

    def __init__(self, db_path: str):
        os.makedirs(os.path.dirname(db_path), exist_ok=True)
        self._db_path = db_path
        self._lock = threading.Lock()
        self._init_db()
        logger.info("SQLite storage ready at %s", db_path)

    def _get_conn(self):
        conn = sqlite3.connect(self._db_path, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self):
        """Create tables if they do not already exist."""
        with self._lock:
            conn = self._get_conn()
            conn.execute("""
                CREATE TABLE IF NOT EXISTS sensor_payloads (
                    id              INTEGER PRIMARY KEY AUTOINCREMENT,
                    sensor_id       TEXT NOT NULL,
                    sensor_type     TEXT NOT NULL,
                    fog_node_id     TEXT,
                    has_anomaly     INTEGER DEFAULT 0,
                    anomaly_count   INTEGER DEFAULT 0,
                    mean_value      REAL,
                    min_value       REAL,
                    max_value       REAL,
                    reading_count   INTEGER,
                    received_at     TEXT NOT NULL,
                    raw_payload     TEXT NOT NULL
                )
            """)
            conn.commit()
            conn.close()

    def store(self, payload: dict):
        """Persist a processed fog payload."""
        agg = payload.get("aggregate", {})
        anomalies = payload.get("anomalies", [])
        row = (
            payload.get("sensor_id", ""),
            payload.get("sensor_type", ""),
            payload.get("fog_node_id", ""),
            1 if payload.get("has_anomaly") else 0,
            len(anomalies),
            agg.get("mean"),
            agg.get("min"),
            agg.get("max"),
            agg.get("count", len(payload.get("readings", []))),
            datetime.now(timezone.utc).isoformat(),
            json.dumps(payload),
        )
        with self._lock:
            conn = self._get_conn()
            conn.execute("""
                INSERT INTO sensor_payloads
                  (sensor_id, sensor_type, fog_node_id, has_anomaly, anomaly_count,
                   mean_value, min_value, max_value, reading_count, received_at, raw_payload)
                VALUES (?,?,?,?,?,?,?,?,?,?,?)
            """, row)
            conn.commit()
            conn.close()

    def get_latest(self, n: int = 50) -> list:
        """Return the n most recent payloads across all sensor types."""
        with self._lock:
            conn = self._get_conn()
            rows = conn.execute(
                "SELECT raw_payload FROM sensor_payloads ORDER BY id DESC LIMIT ?", (n,)
            ).fetchall()
            conn.close()
        return [json.loads(r["raw_payload"]) for r in rows]

    def get_by_type(self, sensor_type: str, n: int = 100) -> list:
        """Return the n most recent payloads for a specific sensor type."""
        with self._lock:
            conn = self._get_conn()
            rows = conn.execute(
                """SELECT raw_payload FROM sensor_payloads
                   WHERE sensor_type = ?
                   ORDER BY id DESC LIMIT ?""",
                (sensor_type, n)
            ).fetchall()
            conn.close()
        return [json.loads(r["raw_payload"]) for r in rows]

    def get_stats(self) -> dict:
        """Aggregate statistics per sensor type."""
        with self._lock:
            conn = self._get_conn()
            rows = conn.execute("""
                SELECT sensor_type,
                       COUNT(*)           AS total_payloads,
                       SUM(reading_count) AS total_readings,
                       SUM(anomaly_count) AS total_anomalies,
                       AVG(mean_value)    AS overall_mean,
                       MIN(min_value)     AS overall_min,
                       MAX(max_value)     AS overall_max
                FROM sensor_payloads
                GROUP BY sensor_type
            """).fetchall()
            conn.close()
        return {
            r["sensor_type"]: {
                "total_payloads":  r["total_payloads"],
                "total_readings":  r["total_readings"],
                "total_anomalies": r["total_anomalies"],
                "overall_mean":    round(r["overall_mean"] or 0, 3),
                "overall_min":     round(r["overall_min"]  or 0, 3),
                "overall_max":     round(r["overall_max"]  or 0, 3),
            }
            for r in rows
        }


# ------------------------------------------------------------------
# DynamoDB Storage
# ------------------------------------------------------------------

class DynamoDBStorage:
    """
    AWS DynamoDB storage backend.
    Used when backend.storage.type = 'dynamodb' in config.yaml.
    """

    def __init__(self, table_name: str, region: str):
        import boto3
        self._table_name = table_name
        self._dynamodb = boto3.resource("dynamodb", region_name=region)
        self._table = self._dynamodb.Table(table_name)
        logger.info("DynamoDB storage ready (table=%s, region=%s)", table_name, region)

    def store(self, payload: dict):
        import uuid
        item = {
            "pk":           f"{payload.get('sensor_type')}#{payload.get('sensor_id')}",
            "sk":           payload.get("fog_processed_at", datetime.now(timezone.utc).isoformat()),
            "record_id":    str(uuid.uuid4()),
            "sensor_id":    payload.get("sensor_id", ""),
            "sensor_type":  payload.get("sensor_type", ""),
            "fog_node_id":  payload.get("fog_node_id", ""),
            "has_anomaly":  payload.get("has_anomaly", False),
            "aggregate":    payload.get("aggregate", {}),
            "readings":     payload.get("readings", []),
            "anomalies":    payload.get("anomalies", []),
        }
        self._table.put_item(Item=item)

    def get_latest(self, n: int = 50) -> list:
        response = self._table.scan(Limit=n)
        return response.get("Items", [])

    def get_by_type(self, sensor_type: str, n: int = 100) -> list:
        from boto3.dynamodb.conditions import Key
        response = self._table.query(
            IndexName="sensor_type-index",
            KeyConditionExpression=Key("sensor_type").eq(sensor_type),
            Limit=n,
            ScanIndexForward=False,
        )
        return response.get("Items", [])

    def get_stats(self) -> dict:
        # Lightweight scan — for production use a dedicated aggregation Lambda
        response = self._table.scan()
        items = response.get("Items", [])
        stats = {}
        for item in items:
            st = item.get("sensor_type", "unknown")
            if st not in stats:
                stats[st] = {"total_payloads": 0, "total_anomalies": 0}
            stats[st]["total_payloads"] += 1
            if item.get("has_anomaly"):
                stats[st]["total_anomalies"] += 1
        return stats


# ------------------------------------------------------------------
# Factory
# ------------------------------------------------------------------

def create_storage(cfg: dict):
    """
    Instantiate the correct storage backend from config.
    """
    storage_cfg = cfg["backend"]["storage"]
    storage_type = storage_cfg.get("type", "sqlite")

    if storage_type == "dynamodb":
        return DynamoDBStorage(
            table_name=storage_cfg["dynamodb_table"],
            region=storage_cfg["dynamodb_region"],
        )
    else:
        # Default: SQLite
        base = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        db_path = os.path.join(base, storage_cfg["sqlite_path"])
        return SQLiteStorage(db_path=db_path)
