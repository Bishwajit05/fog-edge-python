"""
queue_handler.py
----------------
Scalable ingestion queue abstraction.

Supports two modes:
  - local : Python in-process queue.Queue (default for local/dev)
  - sqs   : AWS SQS long-polling consumer (cloud deployment)

The QueueHandler runs a background consumer thread that drains the queue
and passes each message to a user-supplied callback.

Usage:
    handler = QueueHandler(cfg, callback=storage.store)
    handler.start()
    # ... later ...
    handler.stop()
"""

import json
import queue
import logging
import threading
import time

logger = logging.getLogger("QueueHandler")


# ------------------------------------------------------------------
# Local (in-process) queue
# ------------------------------------------------------------------

class LocalQueue:
    """
    Thin wrapper around Python's stdlib queue.Queue.
    Provides put/get semantics consistent with the SQS wrapper.
    """

    def __init__(self):
        self._q = queue.Queue()

    def put(self, payload: dict):
        self._q.put(payload)

    def get_messages(self, max_messages: int = 10, wait_seconds: int = 2) -> list:
        """
        Pull up to max_messages from the queue without blocking longer than wait_seconds.
        Returns list of payload dicts (already deserialized).
        """
        messages = []
        deadline = time.time() + wait_seconds
        while len(messages) < max_messages and time.time() < deadline:
            try:
                item = self._q.get(timeout=0.1)
                messages.append(item)
            except queue.Empty:
                break
        return messages

    def ack(self, messages):
        """No-op for local queue — items already removed on get."""
        pass


# ------------------------------------------------------------------
# AWS SQS queue
# ------------------------------------------------------------------

class SQSQueue:
    """
    Long-polling AWS SQS consumer.
    Messages are JSON-serialised fog payloads.
    """

    def __init__(self, queue_url: str, region: str):
        import boto3
        self._queue_url = queue_url
        self._sqs = boto3.client("sqs", region_name=region)
        self._receipts = {}   # message_id -> receipt_handle
        logger.info("SQS queue consumer ready (url=%s)", queue_url)

    def put(self, payload: dict):
        """Publish a message to SQS (used in AWS-only fog dispatch path)."""
        self._sqs.send_message(
            QueueUrl=self._queue_url,
            MessageBody=json.dumps(payload),
        )

    def get_messages(self, max_messages: int = 10, wait_seconds: int = 5) -> list:
        """Long-poll SQS for up to max_messages."""
        response = self._sqs.receive_message(
            QueueUrl=self._queue_url,
            MaxNumberOfMessages=min(max_messages, 10),
            WaitTimeSeconds=wait_seconds,
            MessageAttributeNames=["All"],
        )
        raw = response.get("Messages", [])
        messages = []
        for msg in raw:
            try:
                payload = json.loads(msg["Body"])
                self._receipts[msg["MessageId"]] = msg["ReceiptHandle"]
                messages.append({"id": msg["MessageId"], "payload": payload})
            except (json.JSONDecodeError, KeyError) as exc:
                logger.warning("Malformed SQS message: %s", exc)
        return messages

    def ack(self, messages: list):
        """Delete acknowledged messages from SQS."""
        for msg in messages:
            receipt = self._receipts.pop(msg.get("id", ""), None)
            if receipt:
                self._sqs.delete_message(
                    QueueUrl=self._queue_url,
                    ReceiptHandle=receipt,
                )


# ------------------------------------------------------------------
# High-level handler
# ------------------------------------------------------------------

class QueueHandler:
    """
    Wraps either LocalQueue or SQSQueue and runs a consumer thread
    that calls `callback` for every dequeued payload.
    """

    def __init__(self, cfg: dict, callback):
        """
        Parameters
        ----------
        cfg      : full config dict loaded from config.yaml
        callback : callable(payload: dict) invoked for each message
        """
        queue_cfg = cfg["backend"]["queue"]
        queue_type = queue_cfg.get("type", "local")
        self._poll_interval = queue_cfg.get("poll_interval", 2)
        self._callback = callback
        self._running = False
        self._thread = None

        if queue_type == "sqs":
            aws = cfg["aws"]
            self._queue = SQSQueue(
                queue_url=aws["sqs_queue_url"],
                region=aws["region"],
            )
        else:
            self._queue = LocalQueue()

        logger.info("QueueHandler initialised (type=%s)", queue_type)

    # ------------------------------------------------------------------
    # Public interface for producers (e.g. backend REST ingest endpoint)
    # ------------------------------------------------------------------

    def enqueue(self, payload: dict):
        """Add a payload to the queue (called from the ingest REST endpoint)."""
        self._queue.put(payload)

    # ------------------------------------------------------------------
    # Consumer
    # ------------------------------------------------------------------

    def start(self):
        """Start the background consumer thread."""
        self._running = True
        self._thread = threading.Thread(
            target=self._consume_loop, daemon=True, name="QueueConsumer"
        )
        self._thread.start()
        logger.info("Consumer thread started.")

    def stop(self):
        self._running = False
        if self._thread:
            self._thread.join(timeout=5)
        logger.info("Consumer thread stopped.")

    def _consume_loop(self):
        while self._running:
            try:
                messages = self._queue.get_messages(max_messages=10, wait_seconds=2)
                if messages:
                    for msg in messages:
                        # LocalQueue returns raw dicts; SQSQueue wraps in {"id":…, "payload":…}
                        payload = msg.get("payload", msg) if isinstance(msg, dict) and "payload" in msg else msg
                        try:
                            self._callback(payload)
                        except Exception as exc:
                            logger.error("Callback error: %s", exc)
                    self._queue.ack(messages)
            except Exception as exc:
                logger.error("Consumer loop error: %s", exc)
            time.sleep(self._poll_interval)
