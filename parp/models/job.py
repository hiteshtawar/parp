from __future__ import annotations

import time
from datetime import datetime, timezone
from enum import Enum
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, Field

from parp.constants import JOB_TTL_SECONDS


class JobStatus(str, Enum):
    QUEUED = "QUEUED"
    CLASSIFYING = "CLASSIFYING"
    CONTEXT_BUILDING = "CONTEXT_BUILDING"
    PENDING_PLAN_APPROVAL = "PENDING_PLAN_APPROVAL"
    PLAN_APPROVED = "PLAN_APPROVED"
    CODING = "CODING"
    PR_OPEN = "PR_OPEN"
    MERGED = "MERGED"
    CLOSED_UNMERGED = "CLOSED_UNMERGED"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"
    EXPIRED = "EXPIRED"


class JobSource(str, Enum):
    OBSERVABILITY = "OBSERVABILITY"
    MANUAL = "MANUAL"


class ClassifierResult(BaseModel):
    single_service_scope: bool = False
    explicit_ac: bool = False
    estimated_lines_ok: bool = False
    no_db_migration: bool = False
    has_test_coverage: bool = False
    eligible_ticket_type: bool = False
    overall: str = "SKIP"
    reason: str = ""
    raw_score: int = 0


class TestResults(BaseModel):
    passed: bool = False
    failed_tests: list[str] = Field(default_factory=list)
    error_summary: str = ""
    duration_seconds: float = 0.0


class JobRecord(BaseModel):
    job_id: str = Field(default_factory=lambda: str(uuid4()))
    jira_ticket_id: str
    fingerprint_hash: str | None = None
    source: JobSource = JobSource.MANUAL
    status: JobStatus = JobStatus.QUEUED
    classifier_result: ClassifierResult | None = None
    context_summary: str | None = None
    plan: str | None = None
    plan_approved_by: str | None = None
    plan_approved_at: str | None = None
    plan_feedback: str | None = None
    # APM evidence persisted from Stage 1 so Stage 3 (Slack DM) and Stage 5 (PR body)
    # can include trace links and span breakdown without re-fetching from Datadog.
    apm_evidence: dict | None = None

    branch_name: str | None = None
    pr_url: str | None = None
    pr_was_modified: bool | None = None
    test_results: TestResults | None = None
    retry_count: int = 0
    failure_reason: str | None = None
    created_at: str = Field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )
    updated_at: str = Field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )
    ttl: int = Field(
        default_factory=lambda: int(time.time()) + JOB_TTL_SECONDS
    )

    def to_dynamo(self) -> dict[str, Any]:
        data = self.model_dump(exclude_none=False)
        # Serialize nested models
        if self.classifier_result:
            data["classifier_result"] = self.classifier_result.model_dump()
        if self.test_results:
            data["test_results"] = self.test_results.model_dump()
        # DynamoDB doesn't store None — remove null fields
        return {k: v for k, v in data.items() if v is not None}

    @classmethod
    def from_dynamo(cls, item: dict[str, Any]) -> "JobRecord":
        if "classifier_result" in item and isinstance(item["classifier_result"], dict):
            item["classifier_result"] = ClassifierResult(**item["classifier_result"])
        if "test_results" in item and isinstance(item["test_results"], dict):
            item["test_results"] = TestResults(**item["test_results"])
        return cls(**item)
