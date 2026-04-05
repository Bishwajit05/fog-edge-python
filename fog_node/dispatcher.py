"""
dispatcher.py
-------------
Dispatches processed fog payloads to the cloud backend.

Supports two modes (controlled by config.yaml):
  - HTTP  : POST directly to the backend REST API (default / local mode)
  - AWS SQS : Publish to an SQS queue for scalable cloud ingestion
"""

import json
import logging
import os
import time
import yaml
import requests

logger = logging.getLogger("FogDispatcher")


def _load_config() -> dict:
    base = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    path = os.path.join(base, "config", "config.yaml")
    with open(path) as f:
        return yaml.safe_load(f)


class Dispatcher:
    """
    Handles delivery of processed payloads to the backend.

    Instantiate once at fog-node startup; call send() per payload.
    """

    def __init__(self):
        cfg = _load_config()
        dispatch_cfg = cfg["fog_node"]["dispatch"]
        # Docker: BACKEND_URL env var overrides config.yaml (service name routing)
        self.backend_url   = os.environ.get("BACKEND_URL", dispatch_cfg["backend_url"])
        self.use_sqs       = dispatch_cfg.get("use_aws_sqs", False)
        self.retry_attempts = dispatch_cfg.get("retry_attempts", 3)
        self.retry_delay   = dispatch_cfg.get("retry_delay", 2)

        self._sqs_client = None
        self._sqs_queue_url = cfg["aws"].get("sqs_queue_url", "")

        if self.use_sqs:
            self._init_sqs(cfg["aws"]["region"])

    # ------------------------------------------------------------------
    # SQS initialisation (only used in AWS mode)
    # ------------------------------------------------------------------

    def _init_sqs(self, region: str):
        """Lazily import boto3 and create the SQS client."""
        try:
            import boto3
            self._sqs_client = boto3.client("sqs", region_name=region)
            logger.info("SQS dispatcher initialised (region=%s)", region)
        except ImportError:
            logger.error("boto3 not installed — falling back to HTTP dispatch.")
            self.use_sqs = False

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def send(self, payload: dict) -> bool:
        """
        Dispatch payload to the backend with retry logic.

        Returns True on success, False if all retries exhausted.
        """
        for attempt in range(1, self.retry_attempts + 1):
            try:
                if self.use_sqs:
                    success = self._send_sqs(payload)
                else:
                    success = self._send_http(payload)
                if success:
                    return True
            except Exception as exc:
                logger.warning("Attempt %d/%d failed: %s", attempt, self.retry_attempts, exc)

            if attempt < self.retry_attempts:
                time.sleep(self.retry_delay)

        logger.error("All %d dispatch attempts failed for sensor_type=%s",
                     self.retry_attempts, payload.get("sensor_type"))
        return False

    # ------------------------------------------------------------------
    # Transport implementations
    # ------------------------------------------------------------------

    def _send_http(self, payload: dict) -> bool:
        """POST payload to the backend REST API."""
        resp = requests.post(self.backend_url, json=payload, timeout=10)
        if resp.status_code in (200, 201, 202):
            logger.info(
                "Dispatched [HTTP %d] sensor_type=%s readings=%d",
                resp.status_code,
                payload.get("sensor_type"),
                len(payload.get("readings", []))
            )
            return True
        logger.warning("Backend returned HTTP %d", resp.status_code)
        return False

    def _send_sqs(self, payload: dict) -> bool:
        """Publish payload as a JSON message to the configured SQS queue."""
        if not self._sqs_queue_url:
            raise ValueError("sqs_queue_url is not set in config.yaml")
        response = self._sqs_client.send_message(
            QueueUrl=self._sqs_queue_url,
            MessageBody=json.dumps(payload),
            MessageAttributes={
                "sensor_type": {
                    "DataType": "String",
                    "StringValue": payload.get("sensor_type", "unknown"),
                }
            }
        )
        message_id = response.get("MessageId", "?")
        logger.info(
            "Dispatched [SQS MessageId=%s] sensor_type=%s",
            message_id, payload.get("sensor_type")
        )
        return True
