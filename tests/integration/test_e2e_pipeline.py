"""
End-to-end pipeline test across all five observability scenarios.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
HOW TO READ THIS FILE (Java developer edition)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

There are six pytest patterns in this file that have no obvious Java name.
Read these once and the rest of the file will make sense.

PATTERN 1 — @pytest.fixture
────────────────────────────
Java: @BeforeEach setup method, or a @MockBean declared in a @TestConfiguration.

In pytest you write a function and decorate it:
    @pytest.fixture
    def mock_jira_client(mocker):
        return mocker.patch("parp.integrations.jira.get_jira_client", ...)

Pytest injects it automatically into any test function whose signature
lists the fixture name as a parameter — same as @Autowired but for tests.

PATTERN 2 — Fixture injection via function parameters
──────────────────────────────────────────────────────
Pytest injects fixtures via the test function signature:
    async def test_full_pipeline(
        scenario,              # parametrize value — one scenario dict
        unique_job_id,         # from conftest.py — a fresh UUID per test
        mock_stage3_timeout_watcher,  # fixture — patches the 24h watcher
        ...
    ):

PATTERN 3 — mocker.patch()
────────────────────────────
Java: Mockito.when(someBean.someMethod()).thenReturn(value)

mocker.patch("parp.tools.localize.get_apm_client", return_value=mock)
    → replaces get_apm_client() in parp.tools.localize for this test only.
    → automatically un-patched after the test finishes.

RULE: always patch where the name is USED (the importing module),
      not where it is DEFINED (parp.integrations.apm).
      Java equivalent: patching the field on the class under test,
      not the factory that creates the dependency.

PATTERN 4 — MagicMock and AsyncMock
──────────────────────────────────────
mock_client = MagicMock()           → like mock(LLMClient.class)
mock_client.invoke_haiku = AsyncMock(return_value="...")
    → like when(client.invokeHaiku(any())).thenReturn(future)

AsyncMock is required for async def methods.
MagicMock is for sync methods.

PATTERN 5 — Factory fixture (a fixture that returns a function)
────────────────────────────────────────────────────────────────
mock_jira_with_scenario and e2e_mock_llm return a configure(scenario) function.
The test calls configure(scenario) with the parametrize value.

Why: the fixture runs before the test sees "scenario", so it cannot
configure the mock with per-scenario data at setup time.
Java equivalent: calling when(...).thenReturn(scenarioData) inside each @Test.

PATTERN 6 — @pytest.mark.parametrize
──────────────────────────────────────
Java: @ParameterizedTest with @MethodSource

@pytest.mark.parametrize("scenario", SCENARIOS, ids=[s["id"] for s in SCENARIOS])
    → runs the test once per item in SCENARIOS list
    → "scenario" is injected as a parameter

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

What is MOCKED and why:
  Datadog/APM — no real service. APM evidence is seeded into the EXECUTE_TICKET
               message so the dispatcher stores it at job.state["apm_evidence"].
               Stage 1 (localize) deserializes it as historical snapshot.

  Slack       — approval is a human-in-the-loop step. The test auto-approves by
               writing PLAN_APPROVED into pipegate_jobs.state directly — the same
               write that PARPSlackGate.on_verdict("approve") does in production.

  Jira        — ticket content is pre-seeded from the scenario fixture.

  Stage 3 timeout watcher — asyncio background task that waits 24h.
               Replaced with instant noop so the test event loop closes cleanly.

What is REAL and why:
  Git         — real clone + branch creation proves the pipeline actually
               interacts with the repository.

  Anthropic   — controlled by LLM_CALLS_ENABLED flag.
               false (default) → instant mock responses, no billing.
               true            → real Haiku + Sonnet calls (~4-8 cents).

  DynamoDB    — LocalStack provides a real DynamoDB surface.

  GitHub      — real PR creation when GITHUB_TOKEN is configured.

Single source of truth: pipegate_jobs.state
  Every stage writes to job.state[stage_name] — no parp_jobs reads.
  The test oracle reads from the same place.

    job.state["localize"]["context_summary"] set → Stage 1 ran
    job.state["plan"]["plan"] set                → Stage 2 ran
    job.state["plan_approved_by"] set            → approval gate was passed
    job.state["codegen"]["branch_name"] set      → Stage 4 ran
    job.state["create_pr"]["pr_url"] set         → Stage 5 ran

Run:
  pytest tests/integration/test_e2e_pipeline.py -v -s -m integration
  pytest tests/integration/test_e2e_pipeline.py -k n_plus_one -v -s
"""
from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from parp.config import get_settings
from tests.fixtures.observability import SCENARIOS

logger = logging.getLogger(__name__)


# ── Captured codegen mocks ────────────────────────────────────────────────────
#
# Capture a verified-correct Sonnet response once, reuse for free on every run.
# /tmp/parp_codegen_raw.txt is written by _generate_diff when LLM_CALLS_ENABLED=true.
# Inspect it, paste the JSON here, and this scenario never calls Anthropic again.

_CODEGEN_MOCK_JSON_CYCLE = json.dumps({
    "changes": [
        {
            "file_path": "src/main/java/com/checkout/order/model/OrderItem.java",
            "old_content": (
                "    @ManyToOne(fetch = FetchType.LAZY)\n"
                "    @JoinColumn(name = \"order_id\", nullable = false)\n"
                "    private Order order;"
            ),
            "new_content": (
                "    @com.fasterxml.jackson.annotation.JsonBackReference\n"
                "    @ManyToOne(fetch = FetchType.LAZY)\n"
                "    @JoinColumn(name = \"order_id\", nullable = false)\n"
                "    private Order order;"
            ),
        },
        {
            "file_path": "src/main/java/com/checkout/order/model/Order.java",
            "old_content": (
                "    // Intentional issue: EAGER loading of order items causes N+1 on list endpoints\n"
                "    @OneToMany(mappedBy = \"order\", cascade = CascadeType.ALL, fetch = FetchType.EAGER)\n"
                "    private List<OrderItem> items = new ArrayList<>();"
            ),
            "new_content": (
                "    // Intentional issue: EAGER loading of order items causes N+1 on list endpoints\n"
                "    @com.fasterxml.jackson.annotation.JsonManagedReference\n"
                "    @OneToMany(mappedBy = \"order\", cascade = CascadeType.ALL, fetch = FetchType.EAGER)\n"
                "    private List<OrderItem> items = new ArrayList<>();"
            ),
        },
    ]
})

# Map scenario id → captured codegen response.
_SCENARIO_CODEGEN_MOCKS: dict[str, str] = {
    "json_cycle": _CODEGEN_MOCK_JSON_CYCLE,
}


# ── Result object ─────────────────────────────────────────────────────────────

@dataclass
class PipelineResult:
    """
    Captured state after a full pipeline run.
    Read from pipegate_jobs.state — the single source of truth after Phase 3.

    Java equivalent: @Data class capturing stage artifacts from the DB record.
    """
    run_id: str
    pipegate_status: str      # pipegate lifecycle: "done" / "failed" / "aborted"
    domain_status: str | None # PARP domain: "PR_OPEN" / "FAILED" / "SKIPPED" etc.
    context_summary: str | None
    plan: str | None
    plan_approved_by: str | None
    branch_name: str | None
    pr_url: str | None
    failure_reason: str | None

    def stage_trail(self) -> list[str]:
        """
        Derive the stage execution trail from state artifacts.
        Each stage leaves a permanent mark — no in-memory tracking needed.

        Java equivalent: building an ordered List<String> of stage names from
        state fields and asserting List.equals(expectedList).
        """
        trail = ["alert_received"]
        if self.context_summary:
            trail.append("context_built")
        if self.plan:
            trail.append("plan_generated")
        if self.plan_approved_by:
            trail.append("approval_granted")
        if self.branch_name:
            trail.append("code_generated")
        if self.pr_url:
            trail.append("pr_created")
        return trail


# ── Fixtures ──────────────────────────────────────────────────────────────────

@pytest.fixture
def mock_stage3_timeout_watcher(mocker):
    """
    Replace the 24-hour approval timeout watcher with an instant noop.

    In production this background task sleeps 12h + 12h and expires the job.
    In tests we don't want a 24h asyncio task running past the event loop.

    Patch path: parp.tools.approval_gate._approval_timeout_watcher
    (module was parp.pipeline.stage3_approval before Phase 3 migration)

    Java equivalent: @MockBean on a @Scheduled component.
    """
    async def instant_noop(job_id: str) -> None:
        pass

    mocker.patch(
        "parp.tools.approval_gate._approval_timeout_watcher",
        side_effect=instant_noop,
    )


@pytest.fixture
def mock_datadog_apm(mocker):
    """
    Mock Datadog APM client — returns empty evidence on fetch_slow_traces().

    APM evidence is seeded into job.state["apm_evidence"] via the EXECUTE_TICKET
    message (historical snapshot from triage). Stage 1 merges historical + fresh.
    Historical wins when fresh is empty — same code path as sparse APM in prod.

    Patch path: parp.tools.localize.get_apm_client
    (was parp.pipeline.stage1_context_builder.get_apm_client before Phase 3)

    Rule: patch where the name is USED (localize imports get_apm_client),
          not where it is DEFINED (parp.integrations.apm).
    """
    mock_apm_client = MagicMock()
    from parp.integrations.apm import APMEvidence
    mock_apm_client.fetch_slow_traces = AsyncMock(
        return_value=APMEvidence(service="order-service", endpoint="")
    )
    mocker.patch(
        "parp.tools.context.get_apm_client",
        return_value=mock_apm_client,
    )
    return mock_apm_client


@pytest.fixture
def mock_jira_with_scenario(mocker):
    """
    FACTORY FIXTURE — returns a configure(scenario) function.

    The fixture cannot configure the mock at setup time because "scenario"
    only arrives via @parametrize when the test body runs.

    Patches parp.integrations.jira.get_jira_client because that is where
    _fetch_ticket_content() imports it in localize.py and classify.py.
    Patching the source module means ALL callers see the mock.

    Java equivalent: Mockito.mockStatic(JiraClientFactory.class)
    """
    def configure(scenario: dict) -> None:
        mock_jira_client = MagicMock()
        mock_jira_client.get_ticket = AsyncMock(return_value={
            "fields": {
                "summary": scenario["jira_ticket"]["summary"],
                "description": scenario["jira_ticket"]["description"],
            }
        })
        mocker.patch(
            "parp.integrations.jira.get_jira_client",
            return_value=mock_jira_client,
        )
        logger.debug("mock_jira_configured ticket_id=%s", scenario["jira_ticket_id"])

    return configure


@pytest.fixture
def e2e_mock_llm(mocker):
    """
    FACTORY FIXTURE — returns a configure(scenario) function.

    When LLM_CALLS_ENABLED=false (default): patches get_llm_client in all
    three tool modules that import it independently.
    When LLM_CALLS_ENABLED=true: no-op — real Anthropic calls run.

    Patch paths after Phase 3:
      parp.tools.classify.get_llm_client  (was parp.pipeline.stage0_classifier)
      parp.tools.plan.get_llm_client      (was parp.pipeline.stage2_planner)
      parp.integrations.bedrock.get_llm_client  (unchanged — source module)

    Rule: patch in every module that imported the name directly.
    Python each module holds its own reference — patching only the source
    module leaves module-level imports untouched.
    Java equivalent: Mockito.mockStatic(LLMClientFactory.class)
    """
    cfg = get_settings()

    if cfg.llm_calls_enabled:
        def configure(scenario: dict) -> None:
            pass
        return configure

    def configure(scenario: dict) -> MagicMock:
        scenario_id = scenario["id"]

        if scenario_id in _SCENARIO_CODEGEN_MOCKS:
            captured_diff = _SCENARIO_CODEGEN_MOCKS[scenario_id]

            async def _mock_generate_diff(
                context: str, plan: str, test_failure_context: str = ""
            ) -> str:
                return captured_diff

            mocker.patch(
                "parp.tools.codegen._generate_diff",
                side_effect=_mock_generate_diff,
            )
            mocker.patch(
                "parp.tools.codegen._generate_corrected_diff",
                side_effect=_mock_generate_diff,
            )

        apm = scenario["apm_evidence"]
        class_names = apm.get("class_names", [])
        method_names = apm.get("method_names", [])
        endpoint = apm.get("endpoint", "")

        primary_class = class_names[0] if class_names else "OrderService"
        primary_method = method_names[0] if method_names else "processRequest"
        secondary_method = method_names[1] if len(method_names) > 1 else "findAll"

        plan_response = f"""\
## Files to Investigate
- `src/main/java/com/org/order/service/{primary_class}.java` — contains {primary_method}()
- `src/main/java/com/org/order/service/OrderService.java` — orchestrates the flow

## Root Cause Hypothesis
{scenario["description"]}

APM confirms: {primary_class}.{primary_method}() called via {endpoint}.
Spans: {", ".join(
    f"{s['span_name']} x{s['call_count']} at {s['avg_duration_ms']:.0f}ms"
    for s in apm.get("slow_spans", [])[:3]
)}

## Proposed Fix Approach
1. Identify the slow path in {primary_class}.{primary_method}().
2. Replace with a batch alternative or asynchronous equivalent.
3. Add targeted unit test verifying the new behaviour.

## Tests to Add or Update
- Verify {secondary_method} called at most once for a 5-item request.
- Assert p99 below 300ms under 50 rps in the load test.

## Rollback Plan
Git revert on parp/ branch — isolated to {primary_class}.java.

## Confidence
HIGH
APM confirms the exact slow span and call count.
"""

        mock_client = MagicMock()
        mock_client.invoke_sonnet = AsyncMock(return_value=plan_response)

        # Patch in every module that imported the name directly.
        # No classify module — triage qualifies jobs, no LLM classifier needed.
        mocker.patch("parp.integrations.bedrock.get_llm_client", return_value=mock_client)
        mocker.patch("parp.tools.plan.get_llm_client", return_value=mock_client)

        logger.debug("e2e_mock_llm_configured scenario=%s", scenario["id"])
        return mock_client

    return configure


# ── State helpers ─────────────────────────────────────────────────────────────

def _read_result_from_state(job_id: str, state: dict[str, Any], pipegate_status: str) -> PipelineResult:
    """
    Build a PipelineResult from pipegate_jobs.state after the pipeline finishes.

    All stage outputs live in job.state[stage_name] — no parp_jobs reads.

    Java equivalent: mapping a DB entity to a result DTO using field accessors.
    """
    localize_output = state.get("context") or {}
    plan_output = state.get("plan") or {}
    codegen_output = state.get("codegen") or {}
    create_pr_output = state.get("create_pr") or {}

    failure_reason = (
        codegen_output.get("failure_reason")
        or (state.get("classify") or {}).get("failure_reason")
        or (state.get("localize") or {}).get("failure_reason")
        or (state.get("plan") or {}).get("failure_reason")
        or state.get("failure_reason")
    )

    return PipelineResult(
        run_id=job_id,
        pipegate_status=pipegate_status,
        domain_status=state.get("_status"),
        context_summary=localize_output.get("context_summary"),
        plan=plan_output.get("plan"),
        plan_approved_by=state.get("plan_approved_by"),
        branch_name=codegen_output.get("branch_name"),
        pr_url=create_pr_output.get("pr_url"),
        failure_reason=failure_reason,
    )


# ── Pipeline orchestration helper ─────────────────────────────────────────────

async def _run_full_pipeline(scenario: dict, job_id: str) -> PipelineResult:
    """
    Runs the complete pipeline for one scenario and returns the final state.

    Steps:
      1. Seed the job (mirrors what triage + _spawn_job produces), then
         dispatch PIPEGATE_RESUME stage=localize.
         Pipeline runs localize → plan → approval_gate.
         Suspends at pending_gate / PENDING_PLAN_APPROVAL.
         No classify — triage already qualified the anomaly.

      2. Auto-approve: write PLAN_APPROVED into pipegate_jobs.state.
         Same write that PARPSlackGate.on_verdict("approve") does in production.

      3. Dispatch PIPEGATE_RESUME stage=codegen.
         Pipeline runs codegen → create_pr. Completes.

      4. Load final state from pipegate_jobs and return as PipelineResult.

    Java equivalent: an integration test method that calls the pipeline service,
    writes an approval record to the DB, then calls the codegen service,
    then reads the final DB state to assert outcomes.
    """
    from parp.workers.pipeline_runner import _state_store, dispatch
    from pipegate.core.job import PipelineJob

    # ── Step 1: localize → plan → approval_gate ───────────────────────────────
    # Seed the job with triage-style metadata (mirrors what _spawn_job does when
    # triage fans out). Then dispatch directly to localize — no classify stage.
    seed_job = PipelineJob(
        job_id=job_id,
        pipeline_name="parp-execution",
        current_stage="localize",
        metadata={
            "jira_ticket_id":  scenario["jira_ticket_id"],
            "source":          "OBSERVABILITY",
            "apm_evidence":    scenario["apm_evidence"],
            "fingerprint_hash": "test-fingerprint",
        },
        state={},
        status="queued",
    )
    await _state_store.save(seed_job)

    context_message = {
        "type": "PIPEGATE_RESUME",
        "job_id": job_id,
        "stage": "context",
    }
    await dispatch(context_message)
    # await: dispatch runs stages synchronously until it hits the approval gate.
    # Java equivalent: calling the pipeline service method and waiting for return.

    # Verify pipeline suspended at the approval gate before proceeding
    job_after_context = await _state_store.load(job_id)
    assert job_after_context is not None, f"Job {job_id} not found after context dispatch"
    assert job_after_context.status == "pending_gate", (
        f"Expected pipegate status 'pending_gate' after context+plan, "
        f"got '{job_after_context.status}'. "
        f"Domain _status: {job_after_context.state.get('_status')}. "
        f"Failure: {_read_result_from_state(job_id, job_after_context.state, job_after_context.status).failure_reason}"
    )
    assert job_after_context.state.get("_status") == "PENDING_PLAN_APPROVAL", (
        f"Expected domain _status 'PENDING_PLAN_APPROVAL', "
        f"got '{job_after_context.state.get('_status')}'"
    )
    logger.info("e2e.plan_pending job_id=%s — suspended at PENDING_PLAN_APPROVAL", job_id)

    # ── Step 2: auto-approve the plan ─────────────────────────────────────────
    # Simulates engineer clicking "Approve" in Slack.
    # In production: POST /slack/actions → PARPSlackGate.on_verdict("approve") does this.
    # In tests: write directly to pipegate_jobs.state — same fields, same store.
    approval_job = await _state_store.load(job_id)
    approval_job.state["_status"] = "PLAN_APPROVED"
    approval_job.state["plan_approved_by"] = "pytest-auto-approve"
    approval_job.state["plan_approved_at"] = datetime.now(timezone.utc).isoformat()
    approval_job.status = "running"
    await _state_store.save(approval_job)
    logger.info("e2e.plan_auto_approved job_id=%s", job_id)

    # ── Step 3: codegen → create_pr ──────────────────────────────────────────
    codegen_message = {
        "type": "PIPEGATE_RESUME",
        "job_id": job_id,
        "stage": "codegen",
    }
    await dispatch(codegen_message)
    logger.info("e2e.codegen_complete job_id=%s", job_id)

    # ── Step 4: read final state ──────────────────────────────────────────────
    final_job = await _state_store.load(job_id)
    assert final_job is not None, f"Job {job_id} missing from pipegate_jobs after CODE_GEN"

    return _read_result_from_state(job_id, final_job.state, final_job.status)


# ── Tests ─────────────────────────────────────────────────────────────────────

@pytest.mark.integration
@pytest.mark.parametrize("scenario", SCENARIOS, ids=[s["id"] for s in SCENARIOS])
async def test_full_pipeline(
    scenario,
    unique_job_id,
    mock_stage3_timeout_watcher,
    mock_datadog_apm,
    mock_jira_with_scenario,
    e2e_mock_llm,
    mock_slack_for_integration,
    verify_localstack_is_up,
):
    """
    Full pipeline run for each observability scenario.

    MOCK:  Datadog APM, Slack, Jira, Stage 3 timeout watcher
    REAL:  Git, Anthropic (flag-controlled), DynamoDB (LocalStack), GitHub

    Oracle: pipegate_jobs.state — every stage leaves an artifact there.
    """
    mock_jira_with_scenario(scenario)
    e2e_mock_llm(scenario)

    logger.info(
        "e2e.test_start scenario=%s job_id=%s jira=%s",
        scenario["id"], unique_job_id, scenario["jira_ticket_id"],
    )

    result = await _run_full_pipeline(scenario=scenario, job_id=unique_job_id)

    logger.info(
        "e2e.test_complete scenario=%s status=%s branch=%s pr=%s",
        scenario["id"], result.domain_status, result.branch_name, result.pr_url,
    )

    # ── Context and plan ──────────────────────────────────────────────────────
    assert result.context_summary is not None, (
        f"[{scenario['id']}] Stage 1 (localize) did not write context_summary "
        f"to job.state['localize']['context_summary']. "
        f"Failure: {result.failure_reason}"
    )
    assert result.plan is not None, (
        f"[{scenario['id']}] Stage 2 (plan) did not write plan to "
        f"job.state['plan']['plan']. "
        f"Failure: {result.failure_reason}"
    )

    for required_section in ("## Files to Investigate", "## Root Cause Hypothesis", "## Confidence"):
        assert required_section in result.plan, (
            f"[{scenario['id']}] Plan is missing section '{required_section}'."
        )

    # When using real LLM, verify it referenced the primary class from APM evidence.
    cfg = get_settings()
    if cfg.llm_calls_enabled:
        apm = scenario["apm_evidence"]
        primary_class = apm.get("class_names", [""])[0]
        if primary_class:
            assert primary_class in result.plan, (
                f"[{scenario['id']}] Expected plan to reference '{primary_class}' "
                f"from APM evidence. Check APM is flowing into the Sonnet prompt."
            )

    # ── Approval gate ─────────────────────────────────────────────────────────
    assert result.plan_approved_by == "pytest-auto-approve", (
        f"[{scenario['id']}] Auto-approve write not reflected in job.state. "
        f"PipelineStateStore.save() may not have persisted the state correctly."
    )

    # ── Git work ──────────────────────────────────────────────────────────────
    assert result.branch_name is not None, (
        f"[{scenario['id']}] Stage 4 (codegen) did not write branch_name to "
        f"job.state['codegen']['branch_name']. "
        f"Pipegate status: {result.pipegate_status}. Failure: {result.failure_reason}"
    )
    assert result.branch_name.startswith("parp/"), (
        f"[{scenario['id']}] Branch '{result.branch_name}' does not follow parp/<ticket> convention."
    )

    # ── PR created ────────────────────────────────────────────────────────────
    assert result.pr_url is not None, (
        f"[{scenario['id']}] Stage 5 (create_pr) did not write pr_url to "
        f"job.state['create_pr']['pr_url']. "
        f"Pipegate status: {result.pipegate_status}. Failure: {result.failure_reason}"
    )
    assert result.pr_url.startswith("https://github.com/"), (
        f"[{scenario['id']}] pr_url '{result.pr_url}' is not a valid GitHub URL."
    )

    # ── Final domain status ───────────────────────────────────────────────────
    assert result.domain_status == "PR_OPEN", (
        f"[{scenario['id']}] Expected domain _status 'PR_OPEN', "
        f"got '{result.domain_status}'. "
        f"Pipegate status: {result.pipegate_status}. "
        f"Failure: {result.failure_reason}"
    )

    # ── Stage trail — the portfolio oracle ────────────────────────────────────
    # Builds the execution order from artifact presence in job.state.
    # A missing stage shows up as a shorter-than-expected trail.
    trail = result.stage_trail()
    expected_trail = [
        "alert_received",
        "context_built",
        "plan_generated",
        "approval_granted",
        "code_generated",
        "pr_created",
    ]
    assert trail == expected_trail, (
        f"[{scenario['id']}] Stage trail mismatch.\n"
        f"  Expected: {expected_trail}\n"
        f"  Got:      {trail}\n"
        f"  One or more stages did not write their output to pipegate_jobs.state."
    )

    logger.info(
        "e2e.assertions_passed scenario=%s trail=%s pr=%s",
        scenario["id"], trail, result.pr_url,
    )


@pytest.mark.integration
async def test_context_contains_apm_span_names(
    unique_job_id,
    mock_stage3_timeout_watcher,
    mock_datadog_apm,
    mock_jira_with_scenario,
    e2e_mock_llm,
    mock_slack_for_integration,
    verify_localstack_is_up,
):
    """
    Focused assertion: APM span names from the scenario must appear in the
    assembled context that the plan stage sees.

    Uses the N+1 scenario — clearest span names.

    Oracle: job.state["localize"]["context_summary"]
    """
    from parp.workers.pipeline_runner import _state_store, dispatch
    from pipegate.core.job import PipelineJob

    scenario = next(s for s in SCENARIOS if s["id"] == "n_plus_one")
    mock_jira_with_scenario(scenario)
    e2e_mock_llm(scenario)

    # Seed the job with triage metadata then enter at localize (no classify).
    seed_job = PipelineJob(
        job_id=unique_job_id,
        pipeline_name="parp-execution",
        current_stage="localize",
        metadata={
            "jira_ticket_id":  scenario["jira_ticket_id"],
            "source":          "OBSERVABILITY",
            "apm_evidence":    scenario["apm_evidence"],
            "fingerprint_hash": "test-fingerprint",
        },
        state={},
        status="queued",
    )
    await _state_store.save(seed_job)

    context_message = {
        "type": "PIPEGATE_RESUME",
        "job_id": unique_job_id,
        "stage": "context",
    }
    await dispatch(context_message)

    final_job = await _state_store.load(unique_job_id)
    assert final_job is not None

    context_summary = (final_job.state.get("context") or {}).get("context_summary")
    # Pipeline may have suspended at the approval gate (PENDING_PLAN_APPROVAL) —
    # that is fine for this focused test. We only care that localize produced output.
    assert context_summary is not None, (
        "Stage 1 (localize) did not write context_summary. "
        "Check that localize.py returns {'context_summary': ...} and "
        "the dispatcher saves it to job.state['localize']."
    )

    # All N+1 APM span names must appear in the assembled context.
    # This proves APM evidence seeded at job.state["apm_evidence"] flows
    # through _deserialize_historical_apm → merge_apm_evidence → _assemble_context.
    slow_spans = scenario["apm_evidence"]["slow_spans"]
    for span in slow_spans:
        span_name = span["span_name"]
        assert span_name in context_summary, (
            f"Expected span '{span_name}' in job.state['localize']['context_summary']. "
            f"APM evidence is not flowing from job.state into Stage 1 context assembly."
        )
