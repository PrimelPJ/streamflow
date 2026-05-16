"""
streamflow.consumer.transformer
--------------------------------
Validates and enriches raw Kinesis records.

Validation: checks required envelope fields (event_id, event_type,
tenant_id, timestamp). Does not validate the `payload` sub-object.

Enrichment: adds ingest metadata so downstream queries can distinguish
event time from processing time and trace records back to shard/sequence.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

logger = logging.getLogger(__name__)

REQUIRED_FIELDS = {"event_id", "event_type", "tenant_id", "timestamp"}

VALID_EVENT_TYPES = {
    "page_view", "purchase", "signup", "click", "error", "custom"
}


@dataclass
class TransformResult:
    success:  bool
    record:   dict[str, Any] = field(default_factory=dict)
    error:    str = ""


class Transformer:
    """
    Stateless record transformer. Parses, validates, and enriches
    one raw record at a time.
    """

    def transform(
        self,
        raw: str,
        shard_id: str,
        sequence_number: str,
        arrival_timestamp: float,
    ) -> TransformResult:
        try:
            data = json.loads(raw)
        except json.JSONDecodeError as exc:
            return TransformResult(
                success=False,
                error=f"JSON parse error: {exc}",
            )

        missing = REQUIRED_FIELDS - data.keys()
        if missing:
            return TransformResult(
                success=False,
                error=f"Missing required fields: {sorted(missing)}",
            )

        if data["event_type"] not in VALID_EVENT_TYPES:
            return TransformResult(
                success=False,
                error=f"Unknown event_type: {data['event_type']!r}",
            )

        ingest_ts = datetime.now(tz=timezone.utc).isoformat()
        event_dt  = self._parse_timestamp(data["timestamp"])

        enriched = {
            **data,
            "_meta": {
                "ingest_timestamp":   ingest_ts,
                "shard_id":           shard_id,
                "sequence_number":    sequence_number,
                "arrival_timestamp":  datetime.fromtimestamp(
                    arrival_timestamp, tz=timezone.utc
                ).isoformat(),
                "processing_lag_ms":  self._lag_ms(event_dt),
            },
            # Hive-style partition columns (denormalized for Athena performance)
            "year":  event_dt.strftime("%Y") if event_dt else None,
            "month": event_dt.strftime("%m") if event_dt else None,
            "day":   event_dt.strftime("%d") if event_dt else None,
        }

        return TransformResult(success=True, record=enriched)

    @staticmethod
    def _parse_timestamp(ts: str) -> datetime | None:
        try:
            return datetime.fromisoformat(ts.replace("Z", "+00:00"))
        except (ValueError, AttributeError):
            return None

    @staticmethod
    def _lag_ms(event_dt: datetime | None) -> int | None:
        if event_dt is None:
            return None
        now = datetime.now(tz=timezone.utc)
        return int((now - event_dt).total_seconds() * 1000)
