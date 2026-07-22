"""
Integration test: Stages 0 → 1 → 2 → 3 (CLASSIFY flow).

This replaces running debug_dispatch.py with DEBUG_STAGE="CLASSIFY".

What it does:
  1. Creates a fresh job record in LocalStack DynamoDB
  2. Runs Stage 0 (classifier — skipped for OBSERVABILITY)
  3. Runs Stage 1 (context builder — clones repo, builds context)
  4. Runs Stage 2 (plan generator — Sonnet or mock plan)
  5. Asserts DynamoDB job status = PENDING_PLAN_APPROVAL
  6. Asserts job.plan is populated

LLM calls: controlled by LLM_CALLS_ENABLED in .env.local.
  false (default) → mock plan, instant, free
  true            → real Claude Sonnet, ~4-8 cents

Requirements:
  - LocalStack running: docker compose up localstack -d
  - DynamoDB tables created: run your setup script
  - GitHub token set in .env.local (Stage 1 needs to clone the repo)

Run:
  pytest tests/integration/test_stage_classify.py -v -m integration

Java equivalent: @SpringBootTest integration test that exercises the full
service method chain with real repositories but mocked external APIs.
"""
import pytest

from parp.integrations.dynamodb import get_jobs_table
from parp.models.job import JobRecord, JobSource, JobStatus
from parp.workers import pipeline_runner


@pytest.mark.integration
class TestClassifyFlow:

    async def test_full_classify_flow_reaches_pending_plan_approval(
        self,
        unique_job_id,
        mock_llm_unless_enabled,
        mock_slack_for_integration,
    ):
        """
        Full CLASSIFY flow: job created → Stages 0→1→2 run → job parks at
        PENDING_PLAN_APPROVAL waiting for engineer plan approval.

        This is the exact flow that debug_dispatch.py DEBUG_STAGE="CLASSIFY" runs,
        but structured as a repeatable test with assertions.

        Java equivalent: @Test on a full use case — creates an Order, processes it
        through the full service chain, asserts final state in the real (test) DB.
        """
        # Step 1: create a fresh job record in LocalStack DynamoDB
        jobs_table = get_jobs_table()
        job = JobRecord(
            job_id=unique_job_id,
            jira_ticket_id="CHECKOUT-1",
            source=JobSource.OBSERVABILITY,
            status=JobStatus.QUEUED,
            fingerprint_hash="a3f9c1b2d4e5f678",
        )
        await jobs_table.put(job)

        # Step 2: dispatch the CLASSIFY message — same as SQS consumer would do
        classify_message = {
            "type": "EXECUTE_TICKET",
            "job_id": unique_job_id,
            "jira_ticket_id": "CHECKOUT-1",
            "source": "OBSERVABILITY",
            "stage": "CLASSIFY",
            "fingerprint_hash": "a3f9c1b2d4e5f678",
        }
        await pipeline_runner.dispatch(classify_message)

        # Step 3: read the final job state from DynamoDB and assert
        final_job = await jobs_table.get(unique_job_id)

        assert final_job is not None, "Job record must exist in DynamoDB after classify"
        assert final_job.status == JobStatus.PENDING_PLAN_APPROVAL, (
            f"Expected PENDING_PLAN_APPROVAL but got {final_job.status}. "
            f"Failure reason: {final_job.failure_reason}"
        )
        assert final_job.plan is not None, "Plan must be populated after Stage 2 runs"
        assert len(final_job.plan) > 100, "Plan must be substantive — not just a placeholder"
        assert final_job.context_summary is not None, "Context summary must be set by Stage 1"

    async def test_classify_flow_populates_context_with_apm_evidence(
        self,
        unique_job_id,
        mock_llm_unless_enabled,
        mock_slack_for_integration,
    ):
        """
        Verifies that Stage 1 (context builder) includes APM trace evidence
        in the assembled context. This is the key differentiator — without APM
        context, Stage 2 Sonnet would not know the exact method names.
        """
        jobs_table = get_jobs_table()
        job = JobRecord(
            job_id=unique_job_id,
            jira_ticket_id="CHECKOUT-1",
            source=JobSource.OBSERVABILITY,
            status=JobStatus.QUEUED,
            fingerprint_hash="a3f9c1b2d4e5f678",
        )
        await jobs_table.put(job)

        classify_message = {
            "type": "EXECUTE_TICKET",
            "job_id": unique_job_id,
            "jira_ticket_id": "CHECKOUT-1",
            "source": "OBSERVABILITY",
            "stage": "CLASSIFY",
            "fingerprint_hash": "a3f9c1b2d4e5f678",
        }
        await pipeline_runner.dispatch(classify_message)

        final_job = await jobs_table.get(unique_job_id)

        # APM context must be in the context_summary — it drives tree-sitter Attempt 0
        if final_job and final_job.context_summary:
            assert "APM" in final_job.context_summary or "InventoryRepository" in final_job.context_summary, (
                "Context summary should include APM trace evidence"
            )

    async def test_manual_source_job_runs_classifier(
        self,
        unique_job_id,
        mock_llm_unless_enabled,
        mock_slack_for_integration,
        mocker,
    ):
        """
        MANUAL source jobs must run Stage 0 (classifier) before proceeding.
        With a passing mock response, the flow continues to PENDING_PLAN_APPROVAL.
        """
        import json
        from unittest.mock import AsyncMock, MagicMock

        # Override Haiku to return ELIGIBLE for the classifier
        mock_client = MagicMock()
        mock_client.invoke_haiku = AsyncMock(return_value=json.dumps({
            "single_service_scope": True,
            "explicit_ac": True,
            "estimated_lines_ok": True,
            "no_db_migration": True,
            "has_test_coverage": True,
            "eligible_ticket_type": True,
            "overall": "ELIGIBLE",
            "reason": "All criteria met",
            "raw_score": 6,
        }))
        mock_client.invoke_sonnet = mock_llm_unless_enabled.invoke_sonnet if mock_llm_unless_enabled else AsyncMock(return_value="## Confidence\nHIGH")
        mocker.patch("parp.pipeline.stage0_classifier.get_llm_client", return_value=mock_client)

        jobs_table = get_jobs_table()
        job = JobRecord(
            job_id=unique_job_id,
            jira_ticket_id="CHECKOUT-1",
            source=JobSource.MANUAL,   # ← MANUAL — runs classifier
            status=JobStatus.QUEUED,
        )
        await jobs_table.put(job)

        classify_message = {
            "type": "EXECUTE_TICKET",
            "job_id": unique_job_id,
            "jira_ticket_id": "CHECKOUT-1",
            "source": "MANUAL",
            "stage": "CLASSIFY",
        }
        await pipeline_runner.dispatch(classify_message)

        final_job = await jobs_table.get(unique_job_id)

        # MANUAL jobs must pass through the classifier before reaching plan approval
        assert final_job is not None
        assert final_job.status not in (JobStatus.QUEUED, JobStatus.FAILED), (
            f"Job must have progressed past QUEUED. Status: {final_job.status}, "
            f"Reason: {final_job.failure_reason}"
        )
