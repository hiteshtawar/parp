"""Admin API — manual ticket enqueue, job status, health."""
from __future__ import annotations

import logging
import uuid
from typing import Any

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from parp.integrations.sqs import send_message

logger = logging.getLogger(__name__)
router = APIRouter()


class EnqueueRequest(BaseModel):
    jira_ticket_id: str
    source: str = "MANUAL"


class EnqueueResponse(BaseModel):
    job_id: str
    jira_ticket_id: str
    status: str
    message: str


@router.post("/jobs/enqueue", response_model=EnqueueResponse)
async def enqueue_job(request: EnqueueRequest) -> EnqueueResponse:
    """
    Manually queue a Jira ticket into the Part 2 pipeline.

    Generates a job_id and enqueues an EXECUTE_TICKET SQS message.
    The dispatcher seeds pipegate_jobs with jira_ticket_id and source
    automatically when it processes the message — no separate DynamoDB
    write is needed here.
    """
    # Generate the job_id here so the caller gets it back immediately
    # and can poll GET /jobs/{job_id} before the SQS message is processed.
    job_id = str(uuid.uuid4())

    await send_message({
        "type": "EXECUTE_TICKET",
        "job_id": job_id,
        "jira_ticket_id": request.jira_ticket_id,
        "source": request.source,
    })

    logger.info("admin.enqueued job_id=%s jira=%s", job_id, request.jira_ticket_id)
    return EnqueueResponse(
        job_id=job_id,
        jira_ticket_id=request.jira_ticket_id,
        status="QUEUED",
        message="Job queued. Check status at GET /jobs/{job_id}",
    )


@router.get("/jobs/{job_id}")
async def get_job_status(job_id: str) -> dict[str, Any]:
    """
    Return current job state from pipegate_jobs (single source of truth).

    Returns the full job.state dict, which contains all stage outputs
    (context, plan, codegen, create_pr), the top-level
    _status, and infrastructure fields (current_stage, pipeline status).
    """
    from parp.workers.pipeline_runner import _state_store as state_store

    # await: DynamoDB is a network call — yields control to the event loop.
    # Java equivalent: CompletableFuture.get() but async (non-blocking).
    job = await state_store.load(job_id)
    if not job:
        raise HTTPException(status_code=404, detail=f"Job {job_id} not found")

    return {
        "job_id": job.job_id,
        "pipeline_name": job.pipeline_name,
        "current_stage": job.current_stage,
        "status": job.status,
        "state": job.state,
    }


@router.get("/jobs")
async def list_jobs(status: str | None = None, limit: int = 20) -> dict[str, Any]:
    """
    List jobs by pipeline status via the pipeline-status-index GSI.

    Supported status values (pipegate lifecycle):
      queued, running, pending_gate, done, failed, aborted
    """
    from parp.workers.pipeline_runner import _state_store as state_store

    # DynamoDBStateStore does not expose a list_by_status yet — fall back to
    # returning a message so the caller knows to query DynamoDB directly.
    # TODO: add list_by_status() to DynamoDBStateStore using pipeline-status-index.
    return {
        "message": (
            "list_by_status is not yet implemented on DynamoDBStateStore. "
            "Query pipegate_jobs directly using the pipeline-status-index GSI "
            "with pipeline_name='parp-execution' and status=<value>."
        ),
        "supported_statuses": ["queued", "running", "pending_gate", "done", "failed", "aborted"],
    }


@router.post("/signals/poll")
async def trigger_poll() -> dict[str, str]:
    """Manually trigger a Part 1 Datadog poll (for testing)."""
    await send_message({"type": "POLL_METRICS"})
    return {"status": "queued", "message": "POLL_METRICS message sent to parp-queue"}


@router.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok", "service": "story-execution"}
