from __future__ import annotations

import time
from datetime import datetime, timezone
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field

from parp.constants import SIGNAL_TTL_SECONDS


class SignalStatus(str, Enum):
    ACTIVE = "ACTIVE"
    IN_EXECUTION = "IN_EXECUTION"
    BACKLOGGED = "BACKLOGGED"
    DELETED = "DELETED"
    RESOLVED = "RESOLVED"


class SignalSeverity(str, Enum):
    CRITICAL = "CRITICAL"
    HIGH = "HIGH"
    MEDIUM = "MEDIUM"
    LOW = "LOW"


class SignalRecord(BaseModel):
    fingerprint_hash: str
    jira_ticket_id: str | None = None
    service: str
    endpoint: str
    metric_type: str = ""               # primary anomalous metric
    metric_types: list[str] = Field(default_factory=list)
    status: SignalStatus = SignalStatus.ACTIVE
    severity: SignalSeverity = SignalSeverity.MEDIUM
    baseline_mean: float | None = None
    current_mean: float | None = None
    delta_pct: float | None = None
    suppressed_until: str | None = None
    created_at: str = Field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )
    updated_at: str = Field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )
    ttl: int = Field(
        default_factory=lambda: int(time.time()) + SIGNAL_TTL_SECONDS
    )

    def to_dynamo(self) -> dict[str, Any]:
        data = self.model_dump(exclude_none=False)
        return {k: v for k, v in data.items() if v is not None}

    @classmethod
    def from_dynamo(cls, item: dict[str, Any]) -> "SignalRecord":
        return cls(**item)
