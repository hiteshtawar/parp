"""
PlannerTool — generates a structured remediation plan using Claude Sonnet.

Implements pipegate.Tool. Reads optional engineer feedback from
job.state["_message"]["feedback"] for REGENERATE_PLAN flows (set by the
dispatcher when the inbound SQS message carries a "feedback" field).

Output includes files to investigate, root cause hypothesis, proposed fix
approach, tests to add, rollback plan, and confidence (HIGH/MEDIUM/LOW).

State reads (from job.state):
  job.state["context"]["context_summary"] — assembled codebase context
  job.state["_message"]["feedback"]        — engineer feedback (optional,
                                             only present on REGENERATE_PLAN)

Returns the plan text and a "_status" key so pipegate routes to the
approval gate. Returns a dict with "_stop": True if the LLM call fails.
"""
from __future__ import annotations

import logging
import re
from typing import Any

from parp.config import get_settings
from parp.integrations.bedrock import get_llm_client
from pipegate.core.job import PipelineJob

logger = logging.getLogger(__name__)

_SYSTEM_PROMPT = """You are a senior checkout engineer with deep expertise in Java, Spring Boot, and distributed systems reliability.

You will be given a Jira ticket and full codebase context. Generate a structured remediation plan.

IMPORTANT: Do NOT write any code. Write a plan only. Code generation happens in the next stage.

Your plan must include these sections (use these exact headers):

## Files to Investigate
List each file and why it's relevant.

## Root Cause Hypothesis
Based on the ticket and code context, what is the likely root cause?

## Proposed Fix Approach
Step-by-step description of the change. Be specific about which functions, queries, or patterns to change.

## Tests to Add or Update
Which test cases should be added or updated to verify the fix?

## Rollback Plan
How can this change be safely reverted if it causes issues?

## Confidence
Rate your confidence: HIGH / MEDIUM / LOW
Explain your reasoning briefly.

Be concise but specific. Engineers will approve or reject this plan before any code is written."""


class PlannerTool:
    """
    pipegate.Tool — Stage 2 plan generator.

    Reads assembled context from job.state["context"]["context_summary"].
    Reads optional feedback from job.state["_message"]["feedback"] —
    the dispatcher seeds "_message" from the inbound SQS message on every
    dispatch, so REGENERATE_PLAN feedback automatically lands here.

    Writes the plan text to the return dict — pipegate saves it into
    job.state["plan"] and routes to the approval gate.

    Java equivalent: a @Service that calls an external AI API and returns
    a result DTO rather than persisting directly.
    """
    name = "plan"

    async def run(self, job: PipelineJob) -> dict[str, Any] | None:
        # job.state["context"] was written by ContextTool in the previous stage.
        context_output: dict = job.state.get("context") or {}
        context_summary: str = context_output.get("context_summary") or "(no context assembled)"

        # job.state["_message"] is refreshed by the dispatcher on every SQS
        # message dispatch. For REGENERATE_PLAN, the Slack gate's on_verdict()
        # enqueues a PIPEGATE_RESUME message with a "feedback" field, which lands
        # here at job.state["_message"]["feedback"].
        message_context: dict = job.state.get("_message") or {}
        feedback: str = message_context.get("feedback") or ""

        logger.info("plan.starting job_id=%s has_feedback=%s", job.job_id, bool(feedback))

        plan = await _generate_plan(job.job_id, context_summary, feedback)
        if plan is None:
            return {
                "_stop": True,
                "_status": "FAILED",
                "failure_reason": "Plan generation LLM call failed",
            }

        logger.info("plan.complete job_id=%s plan_chars=%d", job.job_id, len(plan))
        return {
            "plan": plan,
            "plan_feedback": feedback or None,
            "_status": "PENDING_PLAN_APPROVAL",
        }


# ── Implementation ─────────────────────────────────────────────────────────────

async def _generate_plan(job_id: str, context_summary: str, feedback: str) -> str | None:
    if feedback:
        context_summary = context_summary + f"\n\n=== ENGINEER FEEDBACK ON PREVIOUS PLAN ===\n{feedback}"

    logger.info("plan.generating job_id=%s context_chars=%d", job_id, len(context_summary))

    settings = get_settings()

    if not settings.llm_calls_enabled:
        logger.warning(
            "plan.llm_skipped job_id=%s — LLM_CALLS_ENABLED=false, returning mock plan", job_id
        )
        return _mock_plan(job_id)

    llm = get_llm_client()
    try:
        plan = await llm.invoke_sonnet(
            system=_SYSTEM_PROMPT,
            user=context_summary,
            temperature=0.2,
        )
        # await: Bedrock is a network call — yields control to the event loop.
        # Java equivalent: CompletableFuture.get() but async (non-blocking).
    except Exception:
        logger.exception("plan.llm_error job_id=%s", job_id)
        return None

    logger.info("plan.generated job_id=%s plan_chars=%d", job_id, len(plan))
    return plan


def _mock_plan(job_id: str) -> str:
    """
    Hardcoded plan returned when LLM_CALLS_ENABLED=false.
    Realistic enough to exercise all downstream parsing (confidence, files).
    """
    return f"""\
## Files to Investigate
- `OrderService.java` — contains `createOrder()` where the N+1 loop lives
- `InventoryRepository.java` — `findById()` is being called per item; `findAllById()` is the batch alternative
- `OrderServiceTest.java` — existing tests must pass unchanged after the fix

## Root Cause Hypothesis
`OrderService.createOrder()` calls `validateInventory(itemRequest.productId(), ...)` inside a
`for` loop over order line items. Each iteration fires a separate `SELECT` against the inventory
table. With 5 line items, that is 5 queries (950ms) instead of 1 batch query (~10ms).

## Proposed Fix Approach
1. Before the loop, collect all product IDs into a `List<UUID> productIds`.
2. Call `inventoryRepository.findAllById(productIds)` once to fetch all inventory records.
3. Store the result in a `Map<UUID, Inventory>` keyed by product ID.
4. Inside the loop, look up inventory from the map — zero additional DB calls.
5. Remove the `validateInventory()` call from inside the loop; inline the validation using the map.

## Tests to Add or Update
- `OrderServiceTest.createOrder_withMultipleItems_doesNotExceedOneInventoryQuery` — assert that
  `inventoryRepository.findAllById()` is called exactly once regardless of item count.
- Existing `OrderServiceTest` and `InventoryRepositoryTest` must pass without modification per AC.

## Rollback Plan
The change is isolated to `OrderService.java`. Rolling back is a one-commit revert on the
`parp/{job_id}` branch. No schema migration, no config change, no other service affected.

## Confidence
HIGH
APM traces confirm the exact call site and query. The fix pattern (collect IDs → batch fetch →
map lookup) is the standard Spring Data JPA N+1 resolution. Acceptance criteria are measurable
and the existing test suite covers the method under change.
"""


# ── Public helpers (used by approval_gate.py and create_pr.py) ────────────────

def extract_confidence(plan: str) -> str:
    """Parse the ## Confidence section and return HIGH, MEDIUM, or LOW."""
    match = re.search(r'##\s*Confidence\s*\n+(HIGH|MEDIUM|LOW)', plan, re.IGNORECASE)
    return match.group(1).upper() if match else "MEDIUM"


def extract_files_in_scope(plan: str) -> list[str]:
    """Parse the ## Files to Investigate section and return a list of filenames."""
    match = re.search(r'##\s*Files to Investigate\s*\n+(.*?)(?=##|\Z)', plan, re.DOTALL)
    if not match:
        return []
    section = match.group(1)
    files = re.findall(r'`([^`]+\.(java|py|kt|go|ts))`', section)
    return [f[0] for f in files]
