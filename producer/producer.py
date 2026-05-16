"""
streamflow.producer.producer
----------------------------
CLI tool for generating and publishing synthetic events to Kinesis.
Useful for load testing, demos, and pipeline validation.

Usage:
    python -m producer.producer --stream streamflow-events --count 1000 --rate 100
    python -m producer.producer --stream streamflow-events --file events.ndjson
"""

from __future__ import annotations

import argparse
import json
import logging
import random
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from .client import KinesisProducer
from .schema import Event, EventType

logging.basicConfig(
    format="%(asctime)s %(levelname)s %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger(__name__)

TENANT_IDS = ["acme-corp", "globex", "initech", "umbrella", "veridian"]


def _random_event() -> Event:
    event_type = random.choice(list(EventType))
    tenant_id  = random.choice(TENANT_IDS)

    payloads: dict[str, dict] = {
        EventType.PAGE_VIEW: {
            "url":         f"https://{tenant_id}.example.com/page/{uuid.uuid4().hex[:8]}",
            "referrer":    random.choice(["", "https://google.com", "https://twitter.com"]),
            "session_id":  uuid.uuid4().hex,
            "duration_ms": random.randint(0, 30000),
        },
        EventType.PURCHASE: {
            "order_id":     uuid.uuid4().hex[:12].upper(),
            "amount_cents": random.randint(100, 100000),
            "currency":     random.choice(["CAD", "USD", "EUR"]),
            "items":        [{"sku": uuid.uuid4().hex[:8], "qty": random.randint(1, 5)}],
        },
        EventType.SIGNUP: {
            "user_id": uuid.uuid4().hex,
            "email":   f"user_{uuid.uuid4().hex[:6]}@{tenant_id}.example.com",
            "plan":    random.choice(["free", "pro", "enterprise"]),
        },
        EventType.CLICK: {
            "element_id": f"btn-{uuid.uuid4().hex[:6]}",
            "x": random.randint(0, 1920),
            "y": random.randint(0, 1080),
        },
        EventType.ERROR: {
            "code":    random.choice([400, 401, 404, 500, 503]),
            "message": random.choice(["Not found", "Unauthorized", "Internal error"]),
            "path":    f"/api/v1/{uuid.uuid4().hex[:8]}",
        },
        EventType.CUSTOM: {
            "key": uuid.uuid4().hex,
        },
    }

    return Event(
        event_type=event_type,
        tenant_id=tenant_id,
        payload=payloads.get(event_type, {}),
    )


def produce_synthetic(
    stream_name: str,
    count: int,
    rate: int,
    region: str,
) -> None:
    """Generate `count` random events and publish them at `rate` events/second."""
    producer = KinesisProducer(stream_name=stream_name, region=region)
    interval = 1.0 / rate if rate > 0 else 0

    logger.info("Publishing %d events to %s at %d/s", count, stream_name, rate)
    start = time.monotonic()

    for i in range(count):
        event = _random_event()
        producer.send([event])
        if interval:
            time.sleep(interval)
        if (i + 1) % 100 == 0:
            logger.info("Progress: %d/%d", i + 1, count)

    stats = producer.flush()
    elapsed = time.monotonic() - start
    logger.info(
        "Done. Sent=%d Failed=%d Elapsed=%.1fs Throughput=%.0f/s",
        stats["sent"], stats["failed"], elapsed, count / elapsed,
    )


def produce_from_file(stream_name: str, file_path: str, region: str) -> None:
    """Publish events from an NDJSON file."""
    producer = KinesisProducer(stream_name=stream_name, region=region)
    path = Path(file_path)
    if not path.exists():
        logger.error("File not found: %s", file_path)
        sys.exit(1)

    events = []
    with path.open() as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                data = json.loads(line)
                events.append(Event(**data))
            except Exception as exc:
                logger.warning("Skipping malformed record: %s", exc)

    logger.info("Loaded %d events from %s", len(events), file_path)
    producer.send(events)
    stats = producer.flush()
    logger.info("Done. Sent=%d Failed=%d", stats["sent"], stats["failed"])


def main() -> None:
    parser = argparse.ArgumentParser(description="streamflow event producer")
    parser.add_argument("--stream", required=True, help="Kinesis stream name")
    parser.add_argument("--region", default="us-east-1")
    subparsers = parser.add_subparsers(dest="command", required=True)

    synth = subparsers.add_parser("synthetic", help="Generate synthetic events")
    synth.add_argument("--count", type=int, default=100)
    synth.add_argument("--rate",  type=int, default=50, help="Events per second")

    file_cmd = subparsers.add_parser("file", help="Publish events from NDJSON file")
    file_cmd.add_argument("--path", required=True, help="Path to NDJSON file")

    args = parser.parse_args()

    if args.command == "synthetic":
        produce_synthetic(args.stream, args.count, args.rate, args.region)
    elif args.command == "file":
        produce_from_file(args.stream, args.path, args.region)


if __name__ == "__main__":
    main()
