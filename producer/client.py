"""
streamflow.producer.client
--------------------------
Kinesis put_records wrapper with automatic batching (max 500 records
or 5 MB per API call) and exponential backoff on ProvisionedThroughputExceededException.
"""

from __future__ import annotations

import json
import logging
import time
from typing import Any, Sequence

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from .schema import Event

logger = logging.getLogger(__name__)

_MAX_RECORDS_PER_BATCH = 500
_MAX_BYTES_PER_BATCH   = 5 * 1024 * 1024  # 5 MB
_MAX_RECORD_BYTES      = 1 * 1024 * 1024  # 1 MB per record


class KinesisProducer:
    """
    Batching Kinesis producer.

    Usage:
        producer = KinesisProducer(stream_name="streamflow-events")
        producer.send(events)
        stats = producer.flush()
    """

    def __init__(self, stream_name: str, region: str = "us-east-1") -> None:
        self.stream_name = stream_name
        self._client = boto3.client(
            "kinesis",
            region_name=region,
            config=Config(retries={"max_attempts": 5, "mode": "adaptive"}),
        )
        self._buffer: list[dict[str, str]] = []
        self._sent = 0
        self._failed = 0

    def send(self, events: Sequence[Event]) -> None:
        """Buffer events for batch sending."""
        for event in events:
            record = event.to_kinesis_record()
            if len(record["Data"].encode()) > _MAX_RECORD_BYTES:
                logger.warning("Event %s exceeds 1 MB; skipping.", event.event_id)
                self._failed += 1
                continue
            self._buffer.append(record)
            if self._should_flush():
                self._flush_batch()

    def flush(self) -> dict[str, int]:
        """Flush remaining buffered records. Returns send statistics."""
        if self._buffer:
            self._flush_batch()
        return {"sent": self._sent, "failed": self._failed}

    def _should_flush(self) -> bool:
        if len(self._buffer) >= _MAX_RECORDS_PER_BATCH:
            return True
        total_bytes = sum(len(r["Data"].encode()) for r in self._buffer)
        return total_bytes >= _MAX_BYTES_PER_BATCH

    def _flush_batch(self) -> None:
        batch = self._buffer[:_MAX_RECORDS_PER_BATCH]
        self._buffer = self._buffer[_MAX_RECORDS_PER_BATCH:]

        failed = self._put_with_retry(batch)
        self._sent   += len(batch) - len(failed)
        self._failed += len(failed)

        if failed:
            logger.warning("%d records failed after retries.", len(failed))

    def _put_with_retry(
        self, records: list[dict[str, str]], max_retries: int = 3
    ) -> list[dict[str, str]]:
        """Send a batch; retry only the failed subset with exponential backoff."""
        remaining = records
        for attempt in range(max_retries):
            try:
                resp = self._client.put_records(
                    StreamName=self.stream_name,
                    Records=remaining,
                )
            except ClientError as exc:
                logger.error("put_records error: %s", exc)
                return remaining

            if resp["FailedRecordCount"] == 0:
                return []

            failed_indices = {
                i for i, r in enumerate(resp["Records"])
                if "ErrorCode" in r
            }
            remaining = [remaining[i] for i in failed_indices]

            backoff = 0.1 * (2 ** attempt)
            logger.warning(
                "Attempt %d: %d records failed, retrying in %.1fs",
                attempt + 1, len(remaining), backoff,
            )
            time.sleep(backoff)

        return remaining
