"""
sensor_manager.py
-----------------
Loads configuration and starts all enabled virtual sensors.
Each sensor runs in its own threads (read + dispatch).
Run this script to start the entire sensor layer.

Usage:
    python -m sensors.sensor_manager
    # or from project root:
    python sensors/sensor_manager.py
"""

import os
import sys
import time
import signal
import logging
import yaml

# Ensure project root is on sys.path when run directly
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from sensors.temperature_sensor import TemperatureSensor
from sensors.humidity_sensor import HumiditySensor
from sensors.co2_sensor import CO2Sensor
from sensors.motion_sensor import MotionSensor
from sensors.pressure_sensor import PressureSensor

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("SensorManager")

# Mapping of sensor type string -> class
SENSOR_CLASSES = {
    "temperature": TemperatureSensor,
    "humidity":    HumiditySensor,
    "co2":         CO2Sensor,
    "motion":      MotionSensor,
    "pressure":    PressureSensor,
}


def load_config(path: str = None) -> dict:
    """Load the YAML config file."""
    if path is None:
        base = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        path = os.path.join(base, "config", "config.yaml")
    with open(path, "r") as f:
        return yaml.safe_load(f)


def build_fog_url(cfg: dict) -> str:
    """Construct the Fog Node sensor-ingest URL from config.
    Docker: FOG_URL env var overrides config.yaml (service name routing)."""
    env_url = os.environ.get("FOG_URL")
    if env_url:
        return env_url
    host = cfg["fog_node"]["host"]
    # Use localhost when connecting from sensors (local mode)
    if host in ("0.0.0.0", ""):
        host = "localhost"
    port = cfg["fog_node"]["port"]
    return f"http://{host}:{port}/api/sensor"


def main():
    cfg = load_config()
    fog_url = build_fog_url(cfg)
    logger.info("Fog Node URL: %s", fog_url)

    sensors = []
    for sensor_type, SensorClass in SENSOR_CLASSES.items():
        sensor_cfg = cfg["sensors"].get(sensor_type, {})
        if not sensor_cfg.get("enabled", True):
            logger.info("Sensor '%s' is disabled — skipping.", sensor_type)
            continue
        sensor = SensorClass(config=sensor_cfg, fog_url=fog_url)
        sensors.append(sensor)
        sensor.start()

    logger.info("All %d sensors started. Press Ctrl+C to stop.", len(sensors))

    # Graceful shutdown on SIGINT / SIGTERM
    def shutdown(signum, frame):
        logger.info("Shutdown signal received — stopping sensors...")
        for s in sensors:
            s.stop()
        logger.info("All sensors stopped.")
        sys.exit(0)

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    # Keep main thread alive
    while True:
        time.sleep(1)


if __name__ == "__main__":
    main()
