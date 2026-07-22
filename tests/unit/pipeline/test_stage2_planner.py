"""
Unit tests for Stage 2 — PlannerTool.

REWRITTEN: old version imported from parp.pipeline.stage2_planner (dead path)
and mocked DynamoDB. This version constructs a PipelineJob directly and calls
PlannerTool().run(job) — matching the current architecture where tools receive
a PipelineJob rather than a job_id and interact with DynamoDB via the dispatcher.

Inputs read from job.state:
  job.state["context"]["context_summary"] — assembled codebase context (required by PlannerTool)
  job.state["_message"]["feedback"]        — engineer feedback on prior plan (optional, REPLAN flow)

Mocked dependencies:
  get_settings()   (parp.tools.plan) — controls llm_calls_enabled
  get_llm_client() (parp.tools.plan) — Sonnet call

No DynamoDB mocking — pipegate's dispatcher handles all persistence.
No job_id required — tests call PlannerTool().run(job) directly.

Java equivalent: @ExtendWith(MockitoExtension.class) tests on a @Service with
all @Autowired dependencies replaced by @Mock stubs.

Run: pytest tests/unit/pipeline/test_stage2_planner.py -v
"""
from __future__ import annotations

import time
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from pipegate.core.job import PipelineJob
from parp.tools.plan import PlannerTool, extract_confidence, extract_files_in_scope


# ── Shared helpers ────────────────────────────────────────────────────────────

def _make_pipeline_job(
    state: dict[str, Any] | None = None,
    job_id: str = "test-job-001",
) -> PipelineJob:
    """
    Build a PipelineJob for planner tests.
    Java equivalent: TestDataFactory.buildJob() with pre-populated localize output.
    """
    return PipelineJob(
        job_id=job_id,
        pipeline_name="parp",
        current_stage="plan",
        state=state if state is not None else {},
        status="running",
        ttl=int(time.time()) + 7776000,
    )


def _make_job_with_context(
    context_summary: str = "=== TICKET ===\nN+1 query in OrderService",
    job_id: str = "test-job-001",
) -> PipelineJob:
    """
    Build a PipelineJob that has localize output already populated.
    Mirrors the state that would exist after ContextTool writes to job.state["context"].
    """
    return _make_pipeline_job(
        job_id=job_id,
        state={
            "context": {"context_summary": context_summary},
            "jira_ticket_id": "CHECKOUT-1",
            "source": "OBSERVABILITY",
        },
    )


_MOCK_SONNET_PLAN = """\
## Files to Investigate
- `OrderService.java` — contains the N+1 loop

## Root Cause Hypothesis
N+1 query in createOrder()

## Proposed Fix Approach
Batch fetch with findAllById()

## Tests to Add or Update
OrderServiceTest.createOrder_withMultipleItems_usesOneQuery

## Rollback Plan
Git revert on parp branch — isolated to one file.

## Confidence
HIGH
APM confirms the exact call site.
"""


# ── PlannerTool.run() ─────────────────────────────────────────────────────────

class TestPlannerToolRun:
    """
    Tests for PlannerTool.run(job).

    Each test constructs a PipelineJob with job.state pre-populated as the
    dispatcher would have set it after ContextTool ran.
    """

    @pytest.mark.asyncio
    async def test_llm_disabled_returns_mock_plan_without_calling_sonnet(self):
        """
        When LLM_CALLS_ENABLED=false (default in local dev), PlannerTool must
        return the hardcoded mock plan without calling Claude Sonnet.
        The result must have "plan" and "_status": "PENDING_PLAN_APPROVAL".

        Java equivalent:
            @TestPropertySource(properties = "llm.calls.enabled=false")
            assertThat(result).containsKey("plan");
            verify(mockLlm, never()).invokeSonnet(any(), any(), anyFloat());
        """
        job = _make_job_with_context()

        mock_settings = MagicMock()
        mock_settings.llm_calls_enabled = False

        mock_llm = MagicMock()
        mock_llm.invoke_sonnet = AsyncMock()

        with (
            patch("parp.tools.plan.get_settings", return_value=mock_settings),
            patch("parp.tools.plan.get_llm_client", return_value=mock_llm),
        ):
            result = await PlannerTool().run(job)

        assert result is not None
        assert "plan" in result
        assert result["_status"] == "PENDING_PLAN_APPROVAL"
        mock_llm.invoke_sonnet.assert_not_called()

    @pytest.mark.asyncio
    async def test_reads_context_summary_from_localize_stage_output(self):
        """
        PlannerTool must read context_summary from job.state["context"]["context_summary"].
        The context is passed to Sonnet as the user prompt.

        Java equivalent: ArgumentCaptor<String> capturing the user prompt passed
        to the mocked LLM; assertThat(capturedPrompt).contains(expectedContext).
        """
        specific_context = "=== TICKET ===\nCHECKOUT-22\nN+1 query in payment flow"
        job = _make_job_with_context(context_summary=specific_context, job_id="test-job-plan-001")

        mock_settings = MagicMock()
        mock_settings.llm_calls_enabled = True

        mock_llm = MagicMock()
        mock_llm.invoke_sonnet = AsyncMock(return_value=_MOCK_SONNET_PLAN)

        with (
            patch("parp.tools.plan.get_settings", return_value=mock_settings),
            patch("parp.tools.plan.get_llm_client", return_value=mock_llm),
        ):
            await PlannerTool().run(job)

        mock_llm.invoke_sonnet.assert_called_once()
        call_kwargs = mock_llm.invoke_sonnet.call_args.kwargs
        user_prompt = call_kwargs.get("user") or mock_llm.invoke_sonnet.call_args.args[1]
        assert specific_context in user_prompt

    @pytest.mark.asyncio
    async def test_engineer_feedback_from_message_state_is_appended_to_user_prompt(self):
        """
        REGENERATE_PLAN flow: the dispatcher seeds job.state["_message"]["feedback"]
        from the engineer's PIPEGATE_RESUME message. PlannerTool must append
        it to the context before calling Sonnet so the revision reflects the comment.

        Java equivalent: ArgumentCaptor asserting that the feedback string
        appears verbatim in the captured user prompt.
        """
        job = _make_pipeline_job(
            state={
                "context": {"context_summary": "=== TICKET ===\nCHECKOUT-23"},
                "_message": {"feedback": "The plan must address cache invalidation"},
                "jira_ticket_id": "CHECKOUT-23",
            }
        )

        mock_settings = MagicMock()
        mock_settings.llm_calls_enabled = True

        mock_llm = MagicMock()
        mock_llm.invoke_sonnet = AsyncMock(return_value=_MOCK_SONNET_PLAN)

        with (
            patch("parp.tools.plan.get_settings", return_value=mock_settings),
            patch("parp.tools.plan.get_llm_client", return_value=mock_llm),
        ):
            await PlannerTool().run(job)

        call_kwargs = mock_llm.invoke_sonnet.call_args.kwargs
        user_prompt = call_kwargs.get("user") or mock_llm.invoke_sonnet.call_args.args[1]
        assert "The plan must address cache invalidation" in user_prompt

    @pytest.mark.asyncio
    async def test_llm_exception_returns_stop_true_and_failed_status(self):
        """
        Sonnet raises an exception (Bedrock unavailable, rate limit, etc.).
        PlannerTool must return {"_stop": True, "_status": "FAILED", "failure_reason": "..."}
        so the dispatcher records the failure and halts the pipeline cleanly.

        Java equivalent:
            when(mockLlm.invokeSonnet(any(), any())).thenThrow(new BedrockException());
            assertEquals(true, result.get("_stop"));
        """
        job = _make_job_with_context(job_id="test-job-plan-fail-001")

        mock_settings = MagicMock()
        mock_settings.llm_calls_enabled = True

        mock_llm = MagicMock()
        mock_llm.invoke_sonnet = AsyncMock(side_effect=RuntimeError("Bedrock service unavailable"))

        with (
            patch("parp.tools.plan.get_settings", return_value=mock_settings),
            patch("parp.tools.plan.get_llm_client", return_value=mock_llm),
        ):
            result = await PlannerTool().run(job)

        assert result is not None
        assert result["_stop"] is True
        assert result["_status"] == "FAILED"
        assert "failure_reason" in result

    @pytest.mark.asyncio
    async def test_successful_plan_generation_includes_pending_plan_approval_status(self):
        """
        After a successful plan generation, the returned dict must include
        "_status": "PENDING_PLAN_APPROVAL" so the dispatcher transitions the
        domain status and the pipeline pauses for engineer review.
        """
        job = _make_job_with_context(job_id="test-job-plan-success-001")

        mock_settings = MagicMock()
        mock_settings.llm_calls_enabled = True

        mock_llm = MagicMock()
        mock_llm.invoke_sonnet = AsyncMock(return_value=_MOCK_SONNET_PLAN)

        with (
            patch("parp.tools.plan.get_settings", return_value=mock_settings),
            patch("parp.tools.plan.get_llm_client", return_value=mock_llm),
        ):
            result = await PlannerTool().run(job)

        assert result is not None
        assert result["_status"] == "PENDING_PLAN_APPROVAL"
        assert result["plan"] == _MOCK_SONNET_PLAN


# ── Pure helper function tests ────────────────────────────────────────────────

class TestExtractConfidence:
    """
    Tests for extract_confidence() — parses the ## Confidence section.
    Used by Stage 3 (Slack approval DM) to show a confidence badge.
    No mocking needed: pure regex logic.
    """

    def test_extracts_high_confidence_from_plan(self):
        plan_text = "## Files to Investigate\n- OrderService.java\n\n## Confidence\nHIGH\nAPM confirms."
        assert extract_confidence(plan_text) == "HIGH"

    def test_extracts_medium_confidence_from_plan(self):
        plan_text = "## Confidence\nMEDIUM\nSome uncertainty remains."
        assert extract_confidence(plan_text) == "MEDIUM"

    def test_extracts_low_confidence_from_plan(self):
        plan_text = "## Confidence\nLOW\nInsufficient evidence to be certain."
        assert extract_confidence(plan_text) == "LOW"

    def test_confidence_extraction_is_case_insensitive(self):
        plan_text = "## Confidence\nhigh\nAll evidence aligns."
        assert extract_confidence(plan_text) == "HIGH"

    def test_missing_confidence_section_returns_medium_as_safe_default(self):
        # Missing section → MEDIUM is the conservative fallback
        plan_text = "## Root Cause\nN+1 query in OrderService"
        assert extract_confidence(plan_text) == "MEDIUM"

    def test_empty_plan_string_returns_medium_as_safe_default(self):
        assert extract_confidence("") == "MEDIUM"


class TestExtractFilesInScope:
    """
    Tests for extract_files_in_scope() — reads file names from the plan.
    Used by Stage 4 (code gen) and Stage 5 (PR body) to list changed files.
    No mocking needed: pure regex logic.
    """

    def test_extracts_java_files_from_plan(self):
        plan_text = (
            "## Files to Investigate\n"
            "- `OrderService.java` — contains the N+1 loop\n"
            "- `InventoryRepository.java` — findAllById is available\n"
            "\n## Root Cause\n..."
        )
        extracted_files = extract_files_in_scope(plan_text)

        assert "OrderService.java" in extracted_files
        assert "InventoryRepository.java" in extracted_files

    def test_extracts_python_files_from_plan(self):
        plan_text = (
            "## Files to Investigate\n"
            "- `triage_worker.py` — main polling loop\n"
            "- `anomaly_detector.py` — detection logic\n"
        )
        extracted_files = extract_files_in_scope(plan_text)

        assert "triage_worker.py" in extracted_files
        assert "anomaly_detector.py" in extracted_files

    def test_returns_empty_list_when_files_section_is_missing(self):
        plan_text = "## Root Cause\nNo files section present in this plan."
        extracted_files = extract_files_in_scope(plan_text)

        assert extracted_files == []

    def test_does_not_extract_markdown_or_config_files(self):
        plan_text = "## Files to Investigate\n- `README.md` — docs only\n- `OrderService.java`"
        extracted_files = extract_files_in_scope(plan_text)

        # README.md is not in the allowed extension set (.java, .py, .kt, .go, .ts)
        assert "README.md" not in extracted_files
        assert "OrderService.java" in extracted_files

    def test_extracts_kotlin_and_typescript_files(self):
        plan_text = (
            "## Files to Investigate\n"
            "- `PaymentService.kt` — Kotlin service under test\n"
            "- `api.ts` — TypeScript API layer\n"
        )
        extracted_files = extract_files_in_scope(plan_text)

        assert "PaymentService.kt" in extracted_files
        assert "api.ts" in extracted_files
