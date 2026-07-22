"""
Integration test: Stage 4 → Stage 5 (CODE_GEN flow).

This replaces running debug_dispatch.py with DEBUG_STAGE="CODE_GEN".

What it does:
  1. Reads an existing job from DynamoDB (must have been through CLASSIFY first)
  2. Simulates engineer clicking "Approve" (flips status to PLAN_APPROVED)
  3. Dispatches EXECUTE_CODEGEN — runs Stage 4 (diff generation + git apply + tests)
  4. Runs Stage 5 (branch push + PR creation)
  5. Asserts DynamoDB job status = PR_OPEN
  6. Asserts job.pr_url is populated

Two ways to run this test:
  A. Run test_stage_classify.py first, then pass the job_id here.
  B. Use the REUSE_JOB_ID env var to point at an existing DynamoDB record.

LLM calls: controlled by LLM_CALLS_ENABLED in .env.local.
  false (default) → mock diff, no GitHub PR created
  true            → real Claude Sonnet diff + real GitHub PR

Requirements:
  - LocalStack running: docker compose up localstack -d
  - A job record must be in DynamoDB with status PENDING_PLAN_APPROVAL
  - GITHUB_TOKEN must be set in .env.local for Stage 5

Run:
  pytest tests/integration/test_stage_codegen.py -v -m integration

Java equivalent: @SpringBootTest integration test for the code generation
phase — real filesystem, real git, mocked or real external APIs.
"""
import os

import pytest

from parp.integrations.dynamodb import get_jobs_table
from parp.models.job import JobRecord, JobSource, JobStatus
from parp.workers import pipeline_runner


# The job_id to use for codegen tests.
# Override with: PARP_TEST_JOB_ID=your-uuid pytest tests/integration/test_stage_codegen.py
# Falls back to the hardcoded debug_dispatch.py job_id for convenience.
_DEFAULT_JOB_ID = os.getenv("PARP_TEST_JOB_ID", "c3d4e5f6-a7b8-9012-cdef-123456789013")


async def _approve_plan(job_id: str) -> None:
    """
    Simulates engineer clicking 'Approve' in Slack.
    Mirrors exactly what debug_dispatch.py._approve_plan_in_dynamodb() does.

    Java equivalent: testRepository.save(job.withStatus(PLAN_APPROVED))
    """
    jobs_table = get_jobs_table()
    await jobs_table.update_status(
        job_id,
        JobStatus.PLAN_APPROVED,
        {"approved_by": "pytest integration test (simulated)"},
    )


@pytest.mark.integration
class TestCodegenFlow:

    async def test_codegen_flow_reaches_pr_open(
        self,
        mock_llm_unless_enabled,
        mock_slack_for_integration,
    ):
        """
        Full CODE_GEN flow: plan approved → Stage 4 generates diff → Stage 5 opens PR
        → job status = PR_OPEN.

        Prerequisite: a job with PENDING_PLAN_APPROVAL must exist in DynamoDB.
        Run test_stage_classify.py first to create one, then set PARP_TEST_JOB_ID.

        Java equivalent: @Test that picks up where another test left off —
        like testing the checkout step after a cart has been built.
        """
        jobs_table = get_jobs_table()

        # Verify the prerequisite job exists with a plan
        job = await jobs_table.get(_DEFAULT_JOB_ID)
        if job is None:
            pytest.skip(
                f"Job {_DEFAULT_JOB_ID} not found in DynamoDB. "
                "Run test_stage_classify.py first to create a job with a plan, "
                f"then set PARP_TEST_JOB_ID={_DEFAULT_JOB_ID}"
            )
        if job.plan is None:
            pytest.skip(
                f"Job {_DEFAULT_JOB_ID} has no plan (status={job.status}). "
                "Run the CLASSIFY flow first to generate a plan."
            )

        # Step 1: simulate engineer clicking Approve
        await _approve_plan(_DEFAULT_JOB_ID)

        # Step 2: verify approval was recorded
        approved_job = await jobs_table.get(_DEFAULT_JOB_ID)
        assert approved_job.status == JobStatus.PLAN_APPROVED, (
            f"Expected PLAN_APPROVED after approval, got {approved_job.status}"
        )

        # Step 3: dispatch EXECUTE_CODEGEN — same as SQS consumer would do
        codegen_message = {
            "type": "EXECUTE_CODEGEN",
            "job_id": _DEFAULT_JOB_ID,
        }
        await pipeline_runner.dispatch(codegen_message)

        # Step 4: assert final state
        final_job = await jobs_table.get(_DEFAULT_JOB_ID)

        assert final_job is not None
        assert final_job.status == JobStatus.PR_OPEN, (
            f"Expected PR_OPEN but got {final_job.status}. "
            f"Failure reason: {final_job.failure_reason}"
        )
        assert final_job.pr_url is not None, "PR URL must be set after Stage 5 runs"
        assert "github.com" in final_job.pr_url, "PR URL must point to GitHub"

    async def test_codegen_with_fresh_job(
        self,
        unique_job_id,
        mock_llm_unless_enabled,
        mock_slack_for_integration,
    ):
        """
        End-to-end test: creates a fresh job, runs CLASSIFY, then immediately
        runs CODE_GEN without manual intervention.

        This is the full pipeline in a single test — the closest thing to a
        production end-to-end run. Use this to verify a clean pipeline works
        from scratch with a new JiraTicket ID.

        Java equivalent: a full @SpringBootTest that exercises the complete
        business flow from request → processed → state stored.
        """
        jobs_table = get_jobs_table()

        # Step 1: create a fresh job
        job = JobRecord(
            job_id=unique_job_id,
            jira_ticket_id="CHECKOUT-1",
            source=JobSource.OBSERVABILITY,
            status=JobStatus.QUEUED,
            fingerprint_hash="a3f9c1b2d4e5f678",
        )
        await jobs_table.put(job)

        # Step 2: CLASSIFY (Stages 0 → 1 → 2 → parks at PENDING_PLAN_APPROVAL)
        classify_message = {
            "type": "EXECUTE_TICKET",
            "job_id": unique_job_id,
            "jira_ticket_id": "CHECKOUT-1",
            "source": "OBSERVABILITY",
            "stage": "CLASSIFY",
            "fingerprint_hash": "a3f9c1b2d4e5f678",
        }
        await pipeline_runner.dispatch(classify_message)

        # Verify it parked at plan approval
        after_classify = await jobs_table.get(unique_job_id)
        if after_classify is None or after_classify.status != JobStatus.PENDING_PLAN_APPROVAL:
            pytest.fail(
                f"CLASSIFY flow did not reach PENDING_PLAN_APPROVAL. "
                f"Status: {after_classify.status if after_classify else 'None'}. "
                f"Reason: {after_classify.failure_reason if after_classify else 'job not found'}"
            )

        # Step 3: simulate engineer approval
        await _approve_plan(unique_job_id)

        # Step 4: CODE_GEN (Stages 4 → 5)
        codegen_message = {
            "type": "EXECUTE_CODEGEN",
            "job_id": unique_job_id,
        }
        await pipeline_runner.dispatch(codegen_message)

        # Step 5: assert final state
        final_job = await jobs_table.get(unique_job_id)

        assert final_job is not None
        assert final_job.status == JobStatus.PR_OPEN, (
            f"Full pipeline did not reach PR_OPEN. "
            f"Status: {final_job.status}. Reason: {final_job.failure_reason}"
        )
        assert final_job.pr_url is not None

        print(f"\n✓ Full pipeline succeeded. PR: {final_job.pr_url}")
