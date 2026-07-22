"""
Unit tests for Layer 2 — PARP pipeline tools.

Each tool takes a PipelineJob and reads all inputs from job.state.
No DynamoDB mocking needed — tools write outputs to the return dict
and pipegate's dispatcher persists them to job.state.

Tools under test:
  ClassifierTool  — Stage 0: eligibility classification
  PlannerTool     — Stage 2: plan generation
  ContextTool    — Stage 1: context assembly
  CodeGenTool     — Stage 4: code generation + test runner
  PRCreatorTool   — Stage 5: PR creation

External dependencies mocked per tool:
  ClassifierTool : LLMClient (Haiku), JiraClient, SlackClient
  PlannerTool    : LLMClient (Sonnet), settings (llm_calls_enabled)
  ContextTool   : _build_context (module-level coroutine)
  CodeGenTool    : _run_codegen (module-level coroutine)
  PRCreatorTool  : _create_pr (module-level coroutine)

Java equivalent: @ExtendWith(MockitoExtension.class) test classes where
all @Autowired collaborators are replaced with @Mock stubs — same pattern,
different syntax.

Run: pytest tests/unit/pipeline/test_tools.py -v
"""
from __future__ import annotations

import json
import time
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from pipegate.core.job import PipelineJob
from parp.tools.classify import ClassifierTool
from parp.tools.plan import PlannerTool
from parp.tools.context import ContextTool
from parp.tools.codegen import CodeGenTool
from parp.tools.create_pr import PRCreatorTool


# ── Shared helpers ────────────────────────────────────────────────────────────

def _make_pipeline_job(
    job_id: str = "test-job-001",
    pipeline_name: str = "parp",
    current_stage: str = "classify",
    state: dict[str, Any] | None = None,
    status: str = "running",
) -> PipelineJob:
    """
    Builds a minimal PipelineJob with controllable state.
    Java equivalent: TestDataFactory.buildJob() — a static factory for test data.
    """
    return PipelineJob(
        job_id=job_id,
        pipeline_name=pipeline_name,
        current_stage=current_stage,
        state=state if state is not None else {},
        status=status,
        ttl=int(time.time()) + 7776000,
    )


def _make_eligible_classifier_response() -> str:
    """Serialized JSON that LLM returns for a fully eligible ticket."""
    return json.dumps({
        "single_service_scope": True,
        "explicit_ac": True,
        "estimated_lines_ok": True,
        "no_db_migration": True,
        "has_test_coverage": True,
        "eligible_ticket_type": True,
        "overall": "ELIGIBLE",
        "reason": "All six criteria met — single-service, explicit AC, small change.",
        "raw_score": 6,
    })


def _make_skip_classifier_response() -> str:
    """Serialized JSON that LLM returns for an ineligible ticket."""
    return json.dumps({
        "single_service_scope": True,
        "explicit_ac": False,
        "estimated_lines_ok": True,
        "no_db_migration": True,
        "has_test_coverage": False,
        "eligible_ticket_type": True,
        "overall": "SKIP",
        "reason": "Missing explicit acceptance criteria and no test coverage.",
        "raw_score": 4,
    })


# ── ClassifierTool ────────────────────────────────────────────────────────────

class TestClassifierTool:
    """
    Tests for ClassifierTool.run(job).

    Inputs read from job.state:
      job.state["jira_ticket_id"] — required; missing → return None
      job.state["source"]         — "OBSERVABILITY" skips LLM; "MANUAL" calls LLM

    Mocked dependencies:
      get_llm_client()    (parp.tools.classify)
      get_slack_client()  (parp.tools.classify)
      get_jira_client()   (parp.integrations.jira)
    """

    @pytest.mark.asyncio
    async def test_observability_source_returns_context_building_without_calling_llm(self):
        """
        OBSERVABILITY tickets are pre-qualified by Part 1 (the triage worker).
        ClassifierTool must return {"_status": "CONTEXT_BUILDING"} immediately
        without calling Claude Haiku — no LLM billing, no latency.

        Java equivalent:
            // when(job.state.get("source")).thenReturn("OBSERVABILITY")
            // verify(mockLlm, never()).invokeHaiku(any(), any())
        """
        job = _make_pipeline_job(
            state={"jira_ticket_id": "CHECKOUT-1", "source": "OBSERVABILITY"}
        )

        mock_llm = MagicMock()
        mock_llm.invoke_haiku = AsyncMock()

        with patch("parp.tools.classify.get_llm_client", return_value=mock_llm):
            result = await ClassifierTool().run(job)

        assert result == {"_status": "CONTEXT_BUILDING"}
        mock_llm.invoke_haiku.assert_not_called()

    @pytest.mark.asyncio
    async def test_manual_source_with_eligible_result_returns_classifier_result_and_context_building(self):
        """
        MANUAL ticket where Haiku returns ELIGIBLE → tool returns a dict with
        classifier_result and _status = CONTEXT_BUILDING so pipegate advances.

        Java equivalent:
            when(mockLlm.invokeHaiku(any(), any())).thenReturn(eligibleJson);
            assertThat(result).containsKey("classifier_result");
        """
        job = _make_pipeline_job(
            state={"jira_ticket_id": "CHECKOUT-2", "source": "MANUAL"}
        )

        mock_llm = MagicMock()
        mock_llm.invoke_haiku = AsyncMock(return_value=_make_eligible_classifier_response())

        mock_jira = MagicMock()
        mock_jira.get_ticket = AsyncMock(return_value={
            "fields": {
                "summary": "N+1 query in OrderService",
                "description": "Fix the N+1 query",
            }
        })

        with (
            patch("parp.tools.classify.get_llm_client", return_value=mock_llm),
            patch("parp.integrations.jira.get_jira_client", return_value=mock_jira),
        ):
            result = await ClassifierTool().run(job)

        assert result is not None
        assert result["_status"] == "CONTEXT_BUILDING"
        assert "classifier_result" in result

    @pytest.mark.asyncio
    async def test_manual_source_with_skip_result_returns_stop_and_skipped_status(self):
        """
        MANUAL ticket where Haiku returns SKIP → tool returns {"_stop": True,
        "_status": "SKIPPED", ...} so pipegate aborts the pipeline gracefully.

        Java equivalent:
            when(mockLlm.invokeHaiku(any(), any())).thenReturn(skipJson);
            assertThat(result.get("_stop")).isEqualTo(true);
        """
        job = _make_pipeline_job(
            state={"jira_ticket_id": "CHECKOUT-3", "source": "MANUAL"}
        )

        mock_llm = MagicMock()
        mock_llm.invoke_haiku = AsyncMock(return_value=_make_skip_classifier_response())

        mock_jira = MagicMock()
        mock_jira.get_ticket = AsyncMock(return_value={
            "fields": {"summary": "Vague feature request", "description": ""}
        })

        mock_slack = MagicMock()
        mock_slack.post_message = AsyncMock(return_value=None)

        mock_settings = MagicMock()
        mock_settings.slack_alerts_channel = "#parp-alerts"

        # get_settings is imported inside _notify_submitter_skipped with
        # `from parp.config import get_settings`, so patch the source module.
        # Java equivalent: Mockito.mockStatic(Settings.class)
        with (
            patch("parp.tools.classify.get_llm_client", return_value=mock_llm),
            patch("parp.tools.classify.get_slack_client", return_value=mock_slack),
            patch("parp.integrations.jira.get_jira_client", return_value=mock_jira),
            patch("parp.config.get_settings", return_value=mock_settings),
        ):
            result = await ClassifierTool().run(job)

        assert result is not None
        assert result["_stop"] is True
        assert result["_status"] == "SKIPPED"

    @pytest.mark.asyncio
    async def test_llm_exception_returns_none(self):
        """
        When Haiku raises an exception (network error, throttling, etc.),
        ClassifierTool must return None — signalling an unexpected failure
        to the dispatcher, which marks the job as "failed".

        Java equivalent:
            when(mockLlm.invokeHaiku(any(), any())).thenThrow(new RuntimeException());
            assertThat(result).isNull();
        """
        job = _make_pipeline_job(
            state={"jira_ticket_id": "CHECKOUT-4", "source": "MANUAL"}
        )

        mock_llm = MagicMock()
        mock_llm.invoke_haiku = AsyncMock(side_effect=RuntimeError("Bedrock throttled"))

        mock_jira = MagicMock()
        mock_jira.get_ticket = AsyncMock(return_value={
            "fields": {"summary": "ticket", "description": ""}
        })

        with (
            patch("parp.tools.classify.get_llm_client", return_value=mock_llm),
            patch("parp.integrations.jira.get_jira_client", return_value=mock_jira),
        ):
            result = await ClassifierTool().run(job)

        assert result is None

    @pytest.mark.asyncio
    async def test_missing_jira_ticket_id_in_job_state_returns_none(self):
        """
        jira_ticket_id is required. If the dispatcher failed to seed it (e.g.
        an unexpected message format), ClassifierTool must return None to fail
        fast rather than calling Jira with an empty string.

        Java equivalent:
            assertThat(tool.run(jobWithoutTicketId)).isNull();
            verify(mockJira, never()).getTicket(any());
        """
        job = _make_pipeline_job(
            state={}  # no jira_ticket_id at all
        )

        mock_llm = MagicMock()
        mock_llm.invoke_haiku = AsyncMock()

        with patch("parp.tools.classify.get_llm_client", return_value=mock_llm):
            result = await ClassifierTool().run(job)

        assert result is None
        mock_llm.invoke_haiku.assert_not_called()


# ── PlannerTool ───────────────────────────────────────────────────────────────

class TestPlannerTool:
    """
    Tests for PlannerTool.run(job).

    Inputs read from job.state:
      job.state["context"]["context_summary"] — assembled codebase context
      job.state["_message"]["feedback"]        — engineer feedback (optional)

    Mocked dependencies:
      get_settings()    (parp.tools.plan) — controls llm_calls_enabled
      get_llm_client()  (parp.tools.plan)
    """

    @pytest.mark.asyncio
    async def test_llm_disabled_returns_mock_plan_without_calling_sonnet(self):
        """
        When LLM_CALLS_ENABLED=false (default in local dev), PlannerTool must
        return the hardcoded mock plan without calling Claude Sonnet.
        The returned dict must have "plan" and "_status": "PENDING_PLAN_APPROVAL".

        Java equivalent: @TestPropertySource(properties = "llm.calls.enabled=false")
        assertThat(result).containsKey("plan");
        """
        job = _make_pipeline_job(
            state={
                "context": {"context_summary": "=== TICKET ===\nN+1 in OrderService"},
            }
        )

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
        PlannerTool must read context_summary from job.state["context"]
        (written by ContextTool). Verifies the stage output key naming contract.

        The test confirms Sonnet is called with the correct context by
        using an ArgumentCaptor-style assertion on the mock's call args.

        Java equivalent: ArgumentCaptor<String> captor = ArgumentCaptor.forClass(String.class);
        verify(mockLlm).invokeSonnet(any(), captor.capture(), anyFloat());
        assertThat(captor.getValue()).contains("my specific context");
        """
        context_text = "=== TICKET ===\nCHECKOUT-5\n=== LAYER 2: AST ==="
        job = _make_pipeline_job(
            state={
                "context": {"context_summary": context_text},
            }
        )

        mock_settings = MagicMock()
        mock_settings.llm_calls_enabled = True

        mock_llm = MagicMock()
        mock_llm.invoke_sonnet = AsyncMock(return_value="## Files to Investigate\n- OrderService.java\n## Confidence\nHIGH")

        with (
            patch("parp.tools.plan.get_settings", return_value=mock_settings),
            patch("parp.tools.plan.get_llm_client", return_value=mock_llm),
        ):
            await PlannerTool().run(job)

        mock_llm.invoke_sonnet.assert_called_once()
        call_kwargs = mock_llm.invoke_sonnet.call_args.kwargs
        user_prompt = call_kwargs.get("user") or mock_llm.invoke_sonnet.call_args.args[1]
        assert context_text in user_prompt

    @pytest.mark.asyncio
    async def test_engineer_feedback_from_message_state_is_appended_to_prompt(self):
        """
        On REGENERATE_PLAN, the dispatcher seeds job.state["_message"]["feedback"]
        from the PIPEGATE_RESUME message. PlannerTool must append it to the prompt
        so Sonnet revises the plan based on the engineer's comment.

        Java equivalent: ArgumentCaptor verifying that the feedback string
        appears in the user prompt passed to the LLM.
        """
        job = _make_pipeline_job(
            state={
                "context": {"context_summary": "=== TICKET ===\nCHECKOUT-6"},
                "_message": {"feedback": "Please emphasize the batch caching approach"},
            }
        )

        mock_settings = MagicMock()
        mock_settings.llm_calls_enabled = True

        mock_llm = MagicMock()
        mock_llm.invoke_sonnet = AsyncMock(return_value="## Files to Investigate\n- OrderService.java\n## Confidence\nMEDIUM")

        with (
            patch("parp.tools.plan.get_settings", return_value=mock_settings),
            patch("parp.tools.plan.get_llm_client", return_value=mock_llm),
        ):
            await PlannerTool().run(job)

        call_kwargs = mock_llm.invoke_sonnet.call_args.kwargs
        user_prompt = call_kwargs.get("user") or mock_llm.invoke_sonnet.call_args.args[1]
        assert "Please emphasize the batch caching approach" in user_prompt

    @pytest.mark.asyncio
    async def test_llm_exception_returns_stop_and_failed_status(self):
        """
        When Sonnet raises an exception, PlannerTool must return
        {"_stop": True, "_status": "FAILED", "failure_reason": "..."} so the
        dispatcher records the failure reason before halting the pipeline.

        Java equivalent: when(mockLlm.invokeSonnet(...)).thenThrow(new RuntimeException())
        assertThat(result.get("_stop")).isEqualTo(true);
        """
        job = _make_pipeline_job(
            state={
                "context": {"context_summary": "=== TICKET ===\nCHECKOUT-7"},
            }
        )

        mock_settings = MagicMock()
        mock_settings.llm_calls_enabled = True

        mock_llm = MagicMock()
        mock_llm.invoke_sonnet = AsyncMock(side_effect=RuntimeError("Bedrock unavailable"))

        with (
            patch("parp.tools.plan.get_settings", return_value=mock_settings),
            patch("parp.tools.plan.get_llm_client", return_value=mock_llm),
        ):
            result = await PlannerTool().run(job)

        assert result is not None
        assert result["_stop"] is True
        assert result["_status"] == "FAILED"


# ── ContextTool ──────────────────────────────────────────────────────────────

class TestContextTool:
    """
    Tests for ContextTool.run(job).

    Inputs read from job.state:
      job.state["jira_ticket_id"] — required; missing → return None
      job.state["apm_evidence"]   — historical APM (may be empty dict)

    The complex _build_context() coroutine is mocked at the module level
    so tests do not require SSM, Jira, Datadog, tree-sitter, or FAISS.
    """

    @pytest.mark.asyncio
    async def test_missing_jira_ticket_id_returns_none(self):
        """
        jira_ticket_id is required for context assembly. Missing → None.
        The tool must not call _build_context at all.
        """
        job = _make_pipeline_job(
            state={}  # no jira_ticket_id
        )

        mock_build_context = AsyncMock()

        with patch("parp.tools.context._build_context", mock_build_context):
            result = await ContextTool().run(job)

        assert result is None
        mock_build_context.assert_not_called()

    @pytest.mark.asyncio
    async def test_successful_context_build_returns_context_summary_and_apm_evidence(self):
        """
        When _build_context succeeds, ContextTool must pass through the returned
        dict so pipegate can save it into job.state["context"].
        The returned dict must contain context_summary and apm_evidence keys.
        """
        expected_result = {
            "context_summary": "=== TICKET ===\nCHECKOUT-8\n=== LAYER 2 ===\nN+1 found",
            "apm_evidence": {"service": "order-service", "slow_spans": []},
        }
        job = _make_pipeline_job(
            state={"jira_ticket_id": "CHECKOUT-8", "apm_evidence": {}}
        )

        # await: _build_context is an async coroutine — patched to return a
        # controlled dict without touching SSM, Jira, or tree-sitter.
        # Java equivalent: when(mockContextBuilder.build(any())).thenReturn(mockContext)
        with patch("parp.tools.context._build_context", new_callable=AsyncMock, return_value=expected_result):
            result = await ContextTool().run(job)

        assert result is not None
        assert "context_summary" in result
        assert "apm_evidence" in result

    @pytest.mark.asyncio
    async def test_context_build_exception_returns_none_and_does_not_propagate(self):
        """
        When an exception occurs inside _build_context (Jira down, tree-sitter
        crash, FAISS index missing), _build_context catches it internally and
        returns None. ContextTool.run() must pass that None through to the
        dispatcher without re-raising — so the consumer loop never crashes.

        Production path: exception → _build_context's try/except → returns None
                         → ContextTool.run() receives None → returns None.

        This test mocks _build_context returning None (its real behaviour on
        internal failure) and verifies the tool propagates None cleanly.

        Java equivalent: the @Service method returning null instead of throwing
        when a dependency fails, so the pipeline executor can record the failure.
        """
        job = _make_pipeline_job(
            state={"jira_ticket_id": "CHECKOUT-9", "apm_evidence": {}}
        )

        # _build_context returns None when an internal exception is caught.
        # await: _build_context is async — patched here as an AsyncMock.
        # Java equivalent: when(mockContextBuilder.build(any())).thenReturn(null)
        with patch(
            "parp.tools.context._build_context",
            new_callable=AsyncMock,
            return_value=None,
        ):
            result = await ContextTool().run(job)

        assert result is None


# ── CodeGenTool ───────────────────────────────────────────────────────────────

class TestCodeGenTool:
    """
    Tests for CodeGenTool.run(job).

    Inputs read from job.state:
      job.state["plan"]["plan"]                — approved remediation plan
      job.state["context"]["context_summary"] — assembled codebase context
      job.state["jira_ticket_id"]              — branch naming + commit message
      job.state["context"]["apm_evidence"]    — service name resolution

    The complex _run_codegen() coroutine is mocked at the module level
    so tests do not require a real git repo, subprocess, or SSM.
    """

    @pytest.mark.asyncio
    async def test_reads_plan_and_context_summary_from_correct_job_state_keys(self):
        """
        CodeGenTool must read plan from job.state["plan"]["plan"] and
        context_summary from job.state["context"]["context_summary"].
        Verifies the exact state key paths so that a stage rename would
        surface as a failing test rather than a silent regression.

        Java equivalent: ArgumentCaptor asserting the exact field paths passed
        to the code generation @Service.
        """
        plan_text = "## Files to Investigate\n- OrderService.java\n## Confidence\nHIGH"
        context_text = "=== TICKET ===\nCHECKOUT-10"
        job = _make_pipeline_job(
            state={
                "plan": {"plan": plan_text},
                "context": {"context_summary": context_text, "apm_evidence": {}},
                "jira_ticket_id": "CHECKOUT-10",
            }
        )

        # _run_codegen is patched to return success — we inspect its call args.
        # Java equivalent: ArgumentCaptor capturing the CodeGenRequest passed
        # to the mocked CodeGenerationService.
        mock_run_codegen = AsyncMock(return_value={
            "branch_name": "parp/checkout-10",
            "test_results": {"passed": True, "failed_tests": [], "error_summary": ""},
            "retry_count": 0,
            "_status": "CODING_COMPLETE",
        })

        with patch("parp.tools.codegen._run_codegen", mock_run_codegen):
            await CodeGenTool().run(job)

        mock_run_codegen.assert_called_once()
        call_kwargs = mock_run_codegen.call_args.kwargs
        assert call_kwargs["plan_text"] == plan_text
        assert call_kwargs["context_summary"] == context_text

    @pytest.mark.asyncio
    async def test_llm_disabled_and_tests_disabled_returns_coding_complete(self):
        """
        With LLM_CALLS_ENABLED=false and TESTS_ENABLED=false, the tool must
        return a dict with branch_name, test_results, and _status: CODING_COMPLETE.
        This is the happy path for local dev without a real git repo.
        """
        job = _make_pipeline_job(
            state={
                "plan": {"plan": "## Confidence\nHIGH"},
                "context": {"context_summary": "context text", "apm_evidence": {}},
                "jira_ticket_id": "CHECKOUT-11",
            }
        )

        # Simulate what _run_codegen returns when LLM+tests are both disabled.
        expected_success_result = {
            "branch_name": "parp/checkout-11",
            "test_results": {"passed": True, "failed_tests": [], "error_summary": "skipped — TESTS_ENABLED=false"},
            "retry_count": 0,
            "_status": "CODING_COMPLETE",
        }
        mock_run_codegen = AsyncMock(return_value=expected_success_result)

        with patch("parp.tools.codegen._run_codegen", mock_run_codegen):
            result = await CodeGenTool().run(job)

        assert result is not None
        assert result["branch_name"] == "parp/checkout-11"
        assert result["_status"] == "CODING_COMPLETE"
        assert result["test_results"]["passed"] is True

    @pytest.mark.asyncio
    async def test_all_retries_exhausted_returns_stop_and_failed(self):
        """
        When _run_codegen exhausts all self-correction retries, it returns
        {"_stop": True, "_status": "FAILED", "failure_reason": "..."}.
        CodeGenTool.run() must pass this through to the dispatcher unchanged.

        Java equivalent:
            when(mockCodeGen.run(any())).thenReturn(Result.failure("Exhausted retries"));
            assertThat(result.get("_stop")).isEqualTo(true);
        """
        job = _make_pipeline_job(
            state={
                "plan": {"plan": "## Confidence\nHIGH"},
                "context": {"context_summary": "context text", "apm_evidence": {}},
                "jira_ticket_id": "CHECKOUT-12",
            }
        )

        failure_result = {
            "_stop": True,
            "_status": "FAILED",
            "failure_reason": "Tests failed after 3 attempts. Failed: OrderServiceTest.createOrder",
        }
        mock_run_codegen = AsyncMock(return_value=failure_result)

        with patch("parp.tools.codegen._run_codegen", mock_run_codegen):
            result = await CodeGenTool().run(job)

        assert result is not None
        assert result["_stop"] is True
        assert result["_status"] == "FAILED"
        assert "failure_reason" in result


# ── PRCreatorTool ─────────────────────────────────────────────────────────────

class TestPRCreatorTool:
    """
    Tests for PRCreatorTool.run(job).

    Inputs read from job.state:
      job.state["codegen"]["branch_name"]    — branch to push
      job.state["plan"]["plan"]              — plan text for PR body
      job.state["jira_ticket_id"]            — PR title + Jira update
      job.state["context"]["apm_evidence"]  — APM section in PR body
      job.state["codegen"]["test_results"]   — test evidence section

    _create_pr() is mocked at the module level to avoid requiring a real
    git repo, GitHub token, SSM config, or subprocess.
    """

    @pytest.mark.asyncio
    async def test_reads_branch_name_from_codegen_stage_output(self):
        """
        PRCreatorTool must read branch_name from job.state["codegen"]["branch_name"]
        (written by CodeGenTool). Verifies the stage output key path contract.

        Java equivalent: ArgumentCaptor asserting the exact field path passed
        to the PR creation @Service.
        """
        job = _make_pipeline_job(
            state={
                "codegen": {
                    "branch_name": "parp/checkout-13",
                    "test_results": {"passed": True, "failed_tests": [], "error_summary": ""},
                },
                "plan": {"plan": "## Files to Investigate\n- OrderService.java\n## Confidence\nHIGH"},
                "jira_ticket_id": "CHECKOUT-13",
                "context": {"apm_evidence": {}},
            }
        )

        mock_create_pr = AsyncMock(return_value={"pr_url": "https://github.com/org/repo/pull/1", "_status": "PR_OPEN"})

        with patch("parp.tools.create_pr._create_pr", mock_create_pr):
            await PRCreatorTool().run(job)

        mock_create_pr.assert_called_once()
        call_kwargs = mock_create_pr.call_args.kwargs
        assert call_kwargs["branch_name"] == "parp/checkout-13"

    @pytest.mark.asyncio
    async def test_git_push_failure_returns_stop_and_failed(self):
        """
        When _create_pr returns a failure dict (git push rejected, auth error, etc.),
        PRCreatorTool.run() must pass it through so the dispatcher halts and records
        the failure reason in job.state["create_pr"].

        Java equivalent:
            when(mockGitClient.push(any())).thenThrow(GitAuthException.class)
            assertThat(result.get("_stop")).isEqualTo(true);
        """
        job = _make_pipeline_job(
            state={
                "codegen": {
                    "branch_name": "parp/checkout-14",
                    "test_results": {"passed": True, "failed_tests": [], "error_summary": ""},
                },
                "plan": {"plan": "## Confidence\nHIGH"},
                "jira_ticket_id": "CHECKOUT-14",
                "context": {"apm_evidence": {}},
            }
        )

        push_failure_result = {
            "_stop": True,
            "_status": "FAILED",
            "failure_reason": "git push failed: remote: Permission to org/repo.git denied",
        }
        mock_create_pr = AsyncMock(return_value=push_failure_result)

        with patch("parp.tools.create_pr._create_pr", mock_create_pr):
            result = await PRCreatorTool().run(job)

        assert result is not None
        assert result["_stop"] is True
        assert result["_status"] == "FAILED"

    @pytest.mark.asyncio
    async def test_successful_pr_creation_returns_pr_url_and_open_status(self):
        """
        When _create_pr succeeds, PRCreatorTool.run() must return
        {"pr_url": "...", "_status": "PR_OPEN"} so pipegate saves the URL into
        job.state["create_pr"]["pr_url"] for the post-merge webhook handler.

        Java equivalent:
            when(mockPrCreator.create(any())).thenReturn(pr);
            assertThat(result.get("_status")).isEqualTo("PR_OPEN");
        """
        job = _make_pipeline_job(
            state={
                "codegen": {
                    "branch_name": "parp/checkout-15",
                    "test_results": {"passed": True, "failed_tests": [], "error_summary": ""},
                },
                "plan": {"plan": "## Files to Investigate\n- OrderService.java\n## Confidence\nHIGH"},
                "jira_ticket_id": "CHECKOUT-15",
                "context": {"apm_evidence": {"service": "order-service", "slow_spans": []}},
            }
        )

        success_result = {
            "pr_url": "https://github.com/org/order-service/pull/42",
            "_status": "PR_OPEN",
        }
        mock_create_pr = AsyncMock(return_value=success_result)

        with patch("parp.tools.create_pr._create_pr", mock_create_pr):
            result = await PRCreatorTool().run(job)

        assert result is not None
        assert result["pr_url"] == "https://github.com/org/order-service/pull/42"
        assert result["_status"] == "PR_OPEN"
