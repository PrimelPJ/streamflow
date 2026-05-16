"""
streamflow.consumer.s3_writer
------------------------------
Writes transformed records to S3 as NDJSON (newline-delimited JSON).

Partitioning strategy:
    s3://{bucket}/events/year={year}/month={month}/day={day}/{uuid}.ndjson

The Glue ETL job reads from this prefix and converts to Parquet.
Dead-letter records are written to:
    s3://{dlq_bucket}/dlq/year=.../month=.../day=.../{uuid}.ndjson
"""

from __future__ import annotations

import json
import logging
import uuid
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any

import boto3
from botocore.config import Config

logger = logging.getLogger(__name__)

_s3 = boto3.client("s3", config=Config(retries={"max_attempts": 3, "mode": "standard"}))


class S3Writer:
    def __init__(self, raw_bucket: str, dlq_bucket: str) -> None:
        self.raw_bucket = raw_bucket
        self.dlq_bucket = dlq_bucket

    def write_valid(self, records: list[dict[str, Any]]) -> int:
        """
        Group records by (year, month, day) partition and write one
        S3 object per partition per Lambda invocation.
        Returns number of S3 objects written.
        """
        partitions: dict[tuple, list[dict]] = defaultdict(list)
        now = datetime.now(tz=timezone.utc)

        for rec in records:
            year  = rec.get("year")  or now.strftime("%Y")
            month = rec.get("month") or now.strftime("%m")
            day   = rec.get("day")   or now.strftime("%d")
            partitions[(year, month, day)].append(rec)

        written = 0
        for (year, month, day), batch in partitions.items():
            key = (
                f"events/year={year}/month={month}/day={day}"
                f"/{uuid.uuid4()}.ndjson"
            )
            body = "\n".join(json.dumps(r, default=str) for r in batch)
            _s3.put_object(
                Bucket=self.raw_bucket,
                Key=key,
                Body=body.encode("utf-8"),
                ContentType="application/x-ndjson",
            )
            logger.info("Wrote %d records to s3://%s/%s", len(batch), self.raw_bucket, key)
            written += 1

        return written

    def write_invalid(self, records: list[dict[str, Any]]) -> int:
        """Write dead-letter records to the DLQ prefix."""
        now = datetime.now(tz=timezone.utc)
        key = (
            f"dlq/year={now.strftime('%Y')}/month={now.strftime('%m')}"
            f"/day={now.strftime('%d')}/{uuid.uuid4()}.ndjson"
        )
        body = "\n".join(json.dumps(r, default=str) for r in records)
        _s3.put_object(
            Bucket=self.dlq_bucket,
            Key=key,
            Body=body.encode("utf-8"),
            ContentType="application/x-ndjson",
        )
        logger.warning(
            "Wrote %d dead-letter records to s3://%s/%s",
            len(records), self.dlq_bucket, key,
        )
        return 1
