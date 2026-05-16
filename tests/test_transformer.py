"""
tests/test_transformer.py
"""

from __future__ import annotations

import json
import time
from datetime import datetime, timezone, timedelta
from unittest.mock import MagicMock, patch

import pytest

from consumer.transformer import Transformer, TransformResult


@pytest.fixture
def transformer():
    return Transformer()


def _make_record(**overrides) -> str:
    base = {
        "event_id":   "11111111-2222-3333-4444-555555555555",
        "event_type": "page_view",
        "tenant_id":  "acme-corp",
        "timestamp":  datetime.now(tz=timezone.utc).isoformat(),
        "payload":    {"url": "https://acme.example.com"},
    }
    base.update(overrides)
    return json.dumps(base)


class TestTransformer:

    def test_valid_record_succeeds(self, transformer):
        result = transformer.transform(
            raw=_make_record(),
            shard_id="shardId-000000000000",
            sequence_number="49640000000000000000000000000000000000000000000000000000",
            arrival_timestamp=time.time(),
        )
        assert result.success is True
        assert "_meta" in result.record
        assert result.record["year"]  is not None
        assert result.record["month"] is not None
        assert result.record["day"]   is not None

    def test_invalid_json_fails(self, transformer):
        result = transformer.transform(
            raw="not json {{{",
            shard_id="shardId-0",
            sequence_number="seq-1",
            arrival_timestamp=time.time(),
        )
        assert result.success is False
        assert "JSON parse error" in result.error

    def test_missing_fields_fails(self, transformer):
        incomplete = json.dumps({"event_id": "abc", "tenant_id": "x"})
        result = transformer.transform(
            raw=incomplete,
            shard_id="shardId-0",
            sequence_number="seq-2",
            arrival_timestamp=time.time(),
        )
        assert result.success is False
        assert "Missing required fields" in result.error

    def test_unknown_event_type_fails(self, transformer):
        result = transformer.transform(
            raw=_make_record(event_type="not_a_real_type"),
            shard_id="shardId-0",
            sequence_number="seq-3",
            arrival_timestamp=time.time(),
        )
        assert result.success is False
        assert "Unknown event_type" in result.error

    def test_processing_lag_is_computed(self, transformer):
        past_ts = (datetime.now(tz=timezone.utc) - timedelta(seconds=5)).isoformat()
        result = transformer.transform(
            raw=_make_record(timestamp=past_ts),
            shard_id="shardId-0",
            sequence_number="seq-4",
            arrival_timestamp=time.time(),
        )
        assert result.success is True
        lag = result.record["_meta"]["processing_lag_ms"]
        assert lag is not None
        assert lag >= 5000  # at least 5 seconds of lag

    def test_valid_record_contains_meta_fields(self, transformer):
        result = transformer.transform(
            raw=_make_record(),
            shard_id="shardId-000000000001",
            sequence_number="seq-5",
            arrival_timestamp=time.time(),
        )
        meta = result.record["_meta"]
        assert "ingest_timestamp"  in meta
        assert "shard_id"          in meta
        assert "sequence_number"   in meta
        assert "arrival_timestamp" in meta
