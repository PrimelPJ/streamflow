"""
streamflow.consumer.handler
---------------------------
Lambda entrypoint. Triggered by Kinesis Data Streams.

Each invocation receives a batch of records (up to BATCH_SIZE).
Valid records are enriched and written to S3 as NDJSON.
Invalid records are routed to a dead-letter S3 prefix.

Lambda Kinesis trigger settings (set in infra/main.tf):
    - BatchSize:                  100
    - StartingPosition:           LATEST
    - BisectBatchOnFunctionError: true
    - DestinationConfig.OnFailure: SQS (for unrecoverable batches)
"""

from __future__ import annotations

import base64
import json
import logging
import os
from typing import Any

from .transformer import Transformer, TransformResult
from .s3_writer import S3Writer

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)


def lambda_handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    records = event.get("Records", [])
    logger.info("Processing %d Kinesis records", len(records))

    transformer = Transformer()
    writer      = S3Writer(
        raw_bucket=os.environ["RAW_BUCKET"],
        dlq_bucket=os.environ.get("DLQ_BUCKET", os.environ["RAW_BUCKET"]),
    )

    valid:   list[dict[str, Any]] = []
    invalid: list[dict[str, Any]] = []

    for record in records:
        raw_data = base64.b64decode(record["kinesis"]["data"]).decode("utf-8")
        shard_id  = record["eventSourceARN"].split("/")[-1] + "/" + record["kinesis"]["shardId"]
        sequence  = record["kinesis"]["sequenceNumber"]
        approx_ts = record["kinesis"]["approximateArrivalTimestamp"]

        result: TransformResult = transformer.transform(
            raw=raw_data,
            shard_id=shard_id,
            sequence_number=sequence,
            arrival_timestamp=approx_ts,
        )

        if result.success:
            valid.append(result.record)
        else:
            invalid.append({
                "raw":   raw_data,
                "error": result.error,
                "shard": shard_id,
                "seq":   sequence,
            })

    sent     = writer.write_valid(valid)   if valid   else 0
    rejected = writer.write_invalid(invalid) if invalid else 0

    logger.info(
        "Batch complete. valid=%d invalid=%d s3_objects_written=%d",
        len(valid), len(invalid), sent,
    )

    if invalid:
        logger.warning("Routed %d malformed records to DLQ bucket.", len(invalid))

    return {
        "batchItemFailures": [],  # Rely on BisectBatchOnFunctionError for failures
        "processed": len(valid),
        "rejected":  len(invalid),
    }
