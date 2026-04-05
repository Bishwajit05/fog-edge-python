"""
fog_app.py
----------
Fog Node Flask application.

Exposes a REST API that:
  POST /api/sensor   — receives raw readings from sensor layer
  GET  /api/health   — liveness probe
  GET  /api/stats    — runtime statistics

On receipt of sensor data it:
  1. Validates and parses the envelope
  2. Calls processor.process() for aggregation + anomaly detection
  3. Calls dispatcher.send() to forward to the cloud backend

Run:
    python fog_node/fog_app.py
"""

import os
import sys
import logging
import yaml
from flask import Flask, request, jsonify
from flask_cors import CORS
from datetime import datetime, timezone

# Ensure project root is on path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from fog_node.processor import process
from fog_node.dispatcher import Dispatcher

# ------------------------------------------------------------------
# Logging
# ------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("FogApp")

# ------------------------------------------------------------------
# Config
# ------------------------------------------------------------------
def _load_config() -> dict:
    base = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    path = os.path.join(base, "config", "config.yaml")
    with open(path) as f:
        return yaml.safe_load(f)

cfg = _load_config()

# ------------------------------------------------------------------
# Application
# ------------------------------------------------------------------
app = Flask(__name__)
CORS(app)

dispatcher = Dispatcher()

# Runtime stats
_stats = {
    "total_envelopes_received": 0,
    "total_readings_processed": 0,
    "total_anomalies_detected": 0,
    "total_dispatched_ok":      0,
    "total_dispatch_failed":    0,
    "started_at": datetime.now(timezone.utc).isoformat(),
}


# ------------------------------------------------------------------
# Routes
# ------------------------------------------------------------------

@app.route("/api/health", methods=["GET"])
def health():
    """Liveness probe — used by load balancers and Docker health checks."""
    return jsonify({"status": "ok", "service": "fog-node"}), 200


@app.route("/api/stats", methods=["GET"])
def stats():
    """Return runtime statistics for monitoring."""
    return jsonify(_stats), 200


@app.route("/api/sensor", methods=["POST"])
def ingest_sensor():
    """
    Receive a sensor data envelope from the sensor layer.

    Expected body (JSON):
    {
      "sensor_id": "temperature-abc123",
      "sensor_type": "temperature",
      "readings": [
        { "sensor_id": "...", "sensor_type": "...", "value": 22.5,
          "unit": "Celsius", "timestamp": "2026-04-05T10:00:00+00:00" },
        ...
      ],
      "dispatched_at": "2026-04-05T10:00:09+00:00"
    }
    """
    envelope = request.get_json(silent=True)
    if not envelope:
        return jsonify({"error": "Invalid or missing JSON body"}), 400

    sensor_type = envelope.get("sensor_type")
    readings    = envelope.get("readings", [])

    if not sensor_type:
        return jsonify({"error": "Missing sensor_type"}), 400
    if not readings:
        return jsonify({"error": "No readings in envelope"}), 400

    logger.info(
        "Received %d readings from sensor_id=%s (type=%s)",
        len(readings), envelope.get("sensor_id"), sensor_type
    )

    # ---- Step 1: Process (aggregate + anomaly detection) ----
    processed_payload = process(envelope)

    # ---- Update stats ----
    _stats["total_envelopes_received"] += 1
    _stats["total_readings_processed"] += len(readings)
    _stats["total_anomalies_detected"] += len(processed_payload.get("anomalies", []))

    # ---- Step 2: Dispatch to backend ----
    ok = dispatcher.send(processed_payload)
    if ok:
        _stats["total_dispatched_ok"] += 1
    else:
        _stats["total_dispatch_failed"] += 1

    return jsonify({
        "status": "processed",
        "readings_count": len(readings),
        "anomalies":      len(processed_payload.get("anomalies", [])),
        "dispatched":     ok,
    }), 202


# ------------------------------------------------------------------
# Entry point
# ------------------------------------------------------------------
if __name__ == "__main__":
    host = cfg["fog_node"]["host"]
    port = cfg["fog_node"]["port"]
    logger.info("Starting Fog Node on %s:%s", host, port)
    app.run(host=host, port=port, debug=False)
