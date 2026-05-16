"""
streamflow.producer.schema
--------------------------
Pydantic event models. All events share a required envelope;
the `payload` field is event-type-specific and unvalidated at
the envelope level (validated downstream by consumer).
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field, field_validator


class EventType(str, Enum):
    PAGE_VIEW   = "page_view"
    PURCHASE    = "purchase"
    SIGNUP      = "signup"
    CLICK       = "click"
    ERROR       = "error"
    CUSTOM      = "custom"


class Event(BaseModel):
    """
    Canonical event envelope for all streamflow records.
    Producers serialize this to JSON before publishing to Kinesis.
    """

    event_id:   str       = Field(default_factory=lambda: str(uuid.uuid4()))
    event_type: EventType
    tenant_id:  str       = Field(..., min_length=1, max_length=128)
    timestamp:  datetime  = Field(default_factory=lambda: datetime.now(tz=timezone.utc))
    payload:    dict[str, Any] = Field(default_factory=dict)

    @field_validator("timestamp", mode="before")
    @classmethod
    def parse_timestamp(cls, v: Any) -> datetime:
        if isinstance(v, str):
            return datetime.fromisoformat(v.replace("Z", "+00:00"))
        return v

    def partition_key(self) -> str:
        """Kinesis partition key. Routes all events for a tenant to one shard."""
        return self.tenant_id

    def to_kinesis_record(self) -> dict[str, str]:
        return {
            "Data":         self.model_dump_json(),
            "PartitionKey": self.partition_key(),
        }


class PageViewPayload(BaseModel):
    url:         str
    referrer:    str = ""
    user_agent:  str = ""
    session_id:  str = ""
    duration_ms: int = 0


class PurchasePayload(BaseModel):
    order_id:    str
    amount_cents: int
    currency:    str = "CAD"
    items:       list[dict[str, Any]] = Field(default_factory=list)


class SignupPayload(BaseModel):
    user_id:     str
    email:       str
    plan:        str = "free"
