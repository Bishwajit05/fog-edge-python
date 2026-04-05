"""
app.py
------
Cloud Backend Flask application.

Exposes:
  POST /api/ingest         — receives processed payloads from Fog Node
  GET  /api/data/latest    — last N payloads across all sensors
  GET  /api/data/<type>    — last N payloads for a specific sensor type
  GET  /api/stats          — per-sensor aggregate statistics
  GET  /api/stream         — Server-Sent Events stream for live dashboard
  GET  /api/health         — liveness probe
  GET  /                   — dashboard HTML page

Architecture for scalability:
  - Ingest endpoint enqueues payload onto QueueHandler (local or SQS)
  - QueueHandler consumer thread drains queue and persists via Storage
  - SSE stream pushes new data to connected dashboard clients in real-time
  - Storage layer is swappable: SQLite (dev) <-> DynamoDB (AWS)

Run:
    python backend/app.py
"""

import os
import sys
import json
import logging
import queue
import time
import yaml
from datetime import datetime, timezone
from flask import Flask, request, jsonify, Response, render_template
from flask_cors import CORS

# Ensure project root is on path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from backend.storage import create_storage
from backend.queue_handler import QueueHandler

# ------------------------------------------------------------------
# Logging
# ------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("BackendApp")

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
# Storage + Queue
# ------------------------------------------------------------------
storage = create_storage(cfg)

# SSE broadcast queue — each connected client gets its own Python queue
_sse_clients: list[queue.Queue] = []

def _on_new_payload(payload: dict):
    """
    Callback invoked by QueueHandler for every dequeued payload.
    1. Persists to storage
    2. Broadcasts to all SSE subscribers
    """
    try:
        storage.store(payload)
        logger.info(
            "Stored payload | type=%-12s readings=%-3d anomaly=%s",
            payload.get("sensor_type"),
            len(payload.get("readings", [])),
            payload.get("has_anomaly", False),
        )
    except Exception as exc:
        logger.error("Storage error: %s", exc)

    # Broadcast to SSE clients
    event_data = json.dumps({
        "sensor_type":  payload.get("sensor_type"),
        "sensor_id":    payload.get("sensor_id"),
        "fog_node_id":  payload.get("fog_node_id"),
        "aggregate":    payload.get("aggregate", {}),
        "has_anomaly":  payload.get("has_anomaly", False),
        "anomaly_count": len(payload.get("anomalies", [])),
        "timestamp":    payload.get("fog_processed_at"),
        # Latest single reading value for the sparkline
        "latest_value": payload["readings"][-1]["value"] if payload.get("readings") else None,
        "unit":         payload["readings"][-1]["unit"]  if payload.get("readings") else "",
    })
    dead = []
    for client_q in _sse_clients:
        try:
            client_q.put_nowait(event_data)
        except queue.Full:
            dead.append(client_q)
    for d in dead:
        _sse_clients.remove(d)


queue_handler = QueueHandler(cfg=cfg, callback=_on_new_payload)
queue_handler.start()

# ------------------------------------------------------------------
# Flask application
# ------------------------------------------------------------------
template_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "templates")
app = Flask(__name__, template_folder=template_dir)
CORS(app)


# ------------------------------------------------------------------
# Routes
# ------------------------------------------------------------------

@app.route("/", methods=["GET"])
def dashboard():
    """Serve the real-time dashboard."""
    return render_template("dashboard.html")


@app.route("/api/health", methods=["GET"])
def health():
    return jsonify({"status": "ok", "service": "backend", "time": datetime.now(timezone.utc).isoformat()}), 200


@app.route("/api/ingest", methods=["POST"])
def ingest():
    """
    Accept processed fog payloads.
    Immediately enqueues for async processing (non-blocking, scalable).
    """
    payload = request.get_json(silent=True)
    if not payload:
        return jsonify({"error": "Invalid or missing JSON body"}), 400

    if not payload.get("sensor_type"):
        return jsonify({"error": "Missing sensor_type"}), 400

    queue_handler.enqueue(payload)
    logger.info(
        "Enqueued payload | type=%s sensor=%s",
        payload.get("sensor_type"), payload.get("sensor_id")
    )
    return jsonify({"status": "accepted"}), 202


@app.route("/api/data/latest", methods=["GET"])
def get_latest():
    """Return the N most recent payloads (default 50)."""
    n = int(request.args.get("n", 50))
    data = storage.get_latest(n)
    return jsonify(data), 200


@app.route("/api/data/<string:sensor_type>", methods=["GET"])
def get_by_type(sensor_type: str):
    """Return the N most recent payloads for a given sensor type."""
    n = int(request.args.get("n", 100))
    data = storage.get_by_type(sensor_type, n)
    return jsonify(data), 200


@app.route("/api/stats", methods=["GET"])
def get_stats():
    """Return aggregate statistics per sensor type."""
    return jsonify(storage.get_stats()), 200


@app.route("/api/stream", methods=["GET"])
def sse_stream():
    """
    Server-Sent Events endpoint.
    Keeps the connection open and streams new sensor events as they arrive.
    The dashboard subscribes to this to get live chart updates.
    """
    client_q: queue.Queue = queue.Queue(maxsize=50)
    _sse_clients.append(client_q)
    logger.info("SSE client connected (total=%d)", len(_sse_clients))

    def event_generator():
        try:
            # Send a heartbeat immediately to confirm connection
            yield "data: {\"type\":\"connected\"}\n\n"
            while True:
                try:
                    data = client_q.get(timeout=20)
                    yield f"data: {data}\n\n"
                except queue.Empty:
                    # Heartbeat to keep connection alive through proxies
                    yield ": heartbeat\n\n"
        except GeneratorExit:
            pass
        finally:
            if client_q in _sse_clients:
                _sse_clients.remove(client_q)
            logger.info("SSE client disconnected (total=%d)", len(_sse_clients))

    return Response(
        event_generator(),
        mimetype="text/event-stream",
        headers={
            "Cache-Control":  "no-cache",
            "X-Accel-Buffering": "no",
        }
    )


# ------------------------------------------------------------------
# Entry point
# ------------------------------------------------------------------
if __name__ == "__main__":
    host = cfg["backend"]["host"]
    port = cfg["backend"]["port"]
    logger.info("Starting Backend on %s:%s", host, port)
    # threaded=True is essential for SSE + concurrent requests
    app.run(host=host, port=port, debug=False, threaded=True)
