"""
base_sensor.py
--------------
Abstract base class for all virtual sensors.
Each sensor generates readings at a configurable frequency and
dispatches batched payloads to the Fog Node at a configurable dispatch rate.
"""

import time
import json
import uuid
import threading
import logging
from abc import ABC, abstractmethod
from datetime import datetime, timezone
import requests

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)


class BaseSensor(ABC):
    """
    Virtual sensor base class.

    Parameters
    ----------
    sensor_type : str
        Human-readable sensor type (e.g. "temperature").
    config : dict
        Sensor-specific configuration slice from config.yaml.
    fog_url : str
        Full HTTP URL of the Fog Node ingestion endpoint.
    """

    def __init__(self, sensor_type: str, config: dict, fog_url: str):
        self.sensor_id = f"{sensor_type}-{uuid.uuid4().hex[:8]}"
        self.sensor_type = sensor_type
        self.unit = config.get("unit", "")
        self.frequency = config.get("frequency", 5)       # seconds between readings
        self.dispatch_rate = config.get("dispatch_rate", 10)  # seconds between dispatches
        self.min_value = config.get("min_value", 0)
        self.max_value = config.get("max_value", 100)
        self.fog_url = fog_url

        self._buffer = []           # local buffer of unshipped readings
        self._buffer_lock = threading.Lock()
        self._running = False
        self.logger = logging.getLogger(self.sensor_id)

    # ------------------------------------------------------------------
    # Abstract interface
    # ------------------------------------------------------------------

    @abstractmethod
    def read(self) -> float:
        """
        Generate and return a single sensor reading.
        Subclasses implement the physics/simulation logic here.
        """

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _reading_loop(self):
        """Continuously generate readings at self.frequency intervals."""
        while self._running:
            value = self.read()
            reading = {
                "sensor_id": self.sensor_id,
                "sensor_type": self.sensor_type,
                "value": round(value, 2),
                "unit": self.unit,
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }
            with self._buffer_lock:
                self._buffer.append(reading)
            self.logger.debug("Reading: %s %s", value, self.unit)
            time.sleep(self.frequency)

    def _dispatch_loop(self):
        """Dispatch buffered readings to the Fog Node every dispatch_rate seconds."""
        while self._running:
            time.sleep(self.dispatch_rate)
            self._dispatch()

    def _dispatch(self):
        """Send the current buffer to the Fog Node and clear it."""
        with self._buffer_lock:
            if not self._buffer:
                return
            payload = list(self._buffer)
            self._buffer.clear()

        envelope = {
            "sensor_id": self.sensor_id,
            "sensor_type": self.sensor_type,
            "readings": payload,
            "dispatched_at": datetime.now(timezone.utc).isoformat(),
        }
        try:
            resp = requests.post(
                self.fog_url,
                json=envelope,
                timeout=5
            )
            self.logger.info(
                "Dispatched %d readings -> Fog Node [HTTP %s]",
                len(payload), resp.status_code
            )
        except requests.exceptions.RequestException as exc:
            self.logger.warning("Dispatch failed: %s — readings kept in buffer", exc)
            # Re-add readings to buffer so they are not lost
            with self._buffer_lock:
                self._buffer = payload + self._buffer

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def start(self):
        """Start reading and dispatch threads."""
        self._running = True
        self._read_thread = threading.Thread(
            target=self._reading_loop, daemon=True, name=f"{self.sensor_id}-read"
        )
        self._dispatch_thread = threading.Thread(
            target=self._dispatch_loop, daemon=True, name=f"{self.sensor_id}-dispatch"
        )
        self._read_thread.start()
        self._dispatch_thread.start()
        self.logger.info(
            "Started | freq=%ss dispatch=%ss fog=%s",
            self.frequency, self.dispatch_rate, self.fog_url
        )

    def stop(self):
        """Stop both threads and flush remaining buffer."""
        self._running = False
        self.logger.info("Stopping — flushing remaining buffer...")
        self._dispatch()
        self.logger.info("Stopped.")
