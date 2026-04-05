"""
processor.py
------------
Fog-layer data processing logic.

Responsibilities:
  1. Aggregation  — compute min/max/mean/std over a sliding window of readings.
  2. Anomaly detection — flag readings that exceed per-sensor thresholds.
  3. Enrichment   — attach fog node metadata before forwarding.

The processor is intentionally stateless per call so it can be used in
concurrent contexts without locking overhead.
"""

import statistics
import logging
import os
import uuid
import yaml
from datetime import datetime, timezone

logger = logging.getLogger("FogProcessor")

# Fog Node identity
FOG_NODE_ID = f"fog-{uuid.uuid4().hex[:8]}"


def _load_thresholds() -> dict:
    """Read anomaly thresholds from config.yaml."""
    base = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    path = os.path.join(base, "config", "config.yaml")
    try:
        with open(path) as f:
            cfg = yaml.safe_load(f)
        return {
            s_type: s_cfg.get("anomaly_threshold")
            for s_type, s_cfg in cfg.get("sensors", {}).items()
        }
    except Exception as exc:
        logger.warning("Could not load thresholds: %s", exc)
        return {}


THRESHOLDS = _load_thresholds()


def aggregate(readings: list) -> dict:
    """
    Compute aggregate statistics over a list of reading dicts.

    Parameters
    ----------
    readings : list of dict
        Each dict must have at least {"value": float}.

    Returns
    -------
    dict
        Keys: count, mean, min, max, std_dev
    """
    if not readings:
        return {}
    values = [r["value"] for r in readings]
    return {
        "count":   len(values),
        "mean":    round(statistics.mean(values), 3),
        "min":     round(min(values), 3),
        "max":     round(max(values), 3),
        "std_dev": round(statistics.stdev(values), 3) if len(values) > 1 else 0.0,
    }


def detect_anomalies(sensor_type: str, readings: list) -> list:
    """
    Flag individual readings that exceed the configured threshold.

    Returns a list of (index, value) tuples for anomalous readings.
    """
    threshold = THRESHOLDS.get(sensor_type)
    if threshold is None:
        return []
    return [
        {"index": i, "value": r["value"]}
        for i, r in enumerate(readings)
        if r["value"] >= threshold
    ]


def process(envelope: dict) -> dict:
    """
    Main processing entry point.

    Takes a raw sensor envelope from the sensor layer and returns a
    processed payload ready for dispatch to the backend.

    Parameters
    ----------
    envelope : dict
        {
          "sensor_id": str,
          "sensor_type": str,
          "readings": [ { "value": float, "timestamp": str, ... }, ... ],
          "dispatched_at": str (ISO 8601)
        }

    Returns
    -------
    dict
        Enriched payload including aggregates and anomaly flags.
    """
    sensor_type = envelope.get("sensor_type", "unknown")
    readings = envelope.get("readings", [])

    agg = aggregate(readings)
    anomalies = detect_anomalies(sensor_type, readings)

    processed = {
        # Original fields
        "sensor_id":    envelope.get("sensor_id"),
        "sensor_type":  sensor_type,
        "readings":     readings,
        "dispatched_at": envelope.get("dispatched_at"),

        # Fog-layer additions
        "fog_node_id":       FOG_NODE_ID,
        "fog_processed_at":  datetime.now(timezone.utc).isoformat(),
        "aggregate":         agg,
        "anomalies":         anomalies,
        "has_anomaly":       len(anomalies) > 0,
    }

    if anomalies:
        logger.warning(
            "[%s] %d anomaly(ies) detected in %d readings",
            sensor_type, len(anomalies), len(readings)
        )
    else:
        logger.info(
            "[%s] Processed %d readings | mean=%.2f",
            sensor_type, len(readings), agg.get("mean", 0)
        )

    return processed
