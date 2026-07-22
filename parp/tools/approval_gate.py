"""
PARPSlackGate — GateTransport that posts the plan approval message to Slack.

Implements pipegate.GateTransport. Sends the plan to #checkout-reliability,
schedules a 24h timeout watcher, and handles reminder/expiry notifications.

State reads (from job.state):
  job.state["plan"]["plan"]            — plan text (written by PlannerTool)
  job.state["jira_ticket_id"]          — ticket displayed in the Slack message
  job.state["context"]["apm_evidence"]  — APM spans injected into the message

on_verdict() writes the approval decision back to job.state via the
PipelineStateStore — no direct parp_jobs write needed.
"""
from __future__ import annotations

import asyncio
import logging
from typing import Any, Callable, Coroutine

from parp.config import get_settings
from parp.constants import MAX_SLOW_SPANS_IN_SLACK
from parp.integrations.slack import get_slack_client
from parp.tools.plan import extract_confidence, extract_files_in_scope
from pipegate.core.job import PipelineJob
from pipegate.core.protocols import GateConfig
from pipegate.state.store import PipelineStateStore

logger = logging.getLogger(__name__)


class PARPSlackGate:
    """
    pipegate.GateTransport — engineer plan approval gate.

    send()       → reads plan, jira_ticket_id, and apm_evidence from job.state,
                   builds Block Kit blocks, posts to #checkout-reliability,
                   spawns the 24h timeout watcher background task.
    on_verdict() → handles Approve / Reject / Modify button clicks from Slack.
                   Writes decision into job.state via the state store — no
                   direct parp_jobs DynamoDB call.
                   Called by parp/api/routes/slack.py after signature verification.
    """
    name = "slack"

    def __init__(
        self,
        enqueue: Callable[[dict[str, Any]], Coroutine],
        state_store: PipelineStateStore,
    ) -> None:
        self._enqueue = enqueue
        self._state_store = state_store

    async def send(self, job: PipelineJob, config: GateConfig) -> None:
        logger.info("approval_gate.send job_id=%s channel=%s", job.job_id, config.channel)
        await _send_approval_message(job)
        logger.info("approval_gate.sent job_id=%s", job.job_id)

    async def on_verdict(
        self, job_id: str, action: str, payload: dict[str, Any]
    ) -> None:
        """
        Handle engineer's decision on the plan approval message.

        Called by parp/api/routes/slack.py for action_ids:
          "plan_approve" → action="approve"
          "plan_reject"  → action="reject",  payload={"rejected_by": user_id}
          "plan_modify"  → action="modify",  payload={"feedback": "...", "requested_by": user_id}
        """
        job = await self._state_store.load(job_id)
        if not job:
            logger.warning("approval_gate.on_verdict.job_not_found job_id=%s", job_id)
            return

        gate_cfg = job.state.get("_gate", {})
        on_approve = gate_cfg.get("on_approve", "codegen")
        on_modify  = gate_cfg.get("on_modify", "plan")

        if action == "approve":
            approved_by = payload.get("approved_by", "")
            # Write approval decision into job.state — no parp_jobs write needed.
            job.state["_status"] = "PLAN_APPROVED"
            job.state["plan_approved_by"] = approved_by
            job.status = "running"
            await self._state_store.save(job)
            await self._enqueue({
                "type": "PIPEGATE_RESUME",
                "job_id": job_id,
                "stage": on_approve,   # "codegen"
            })
            logger.info("approval_gate.approved job_id=%s by=%s", job_id, approved_by)
            try:
                from parp.integrations.jira import get_jira_client
                jira_ticket_id = job.metadata.get("jira_ticket_id", "")
                if jira_ticket_id:
                    await get_jira_client().add_comment(
                        jira_ticket_id,
                        f"PARP plan approved by {approved_by}. Code generation starting.",
                    )
            except Exception:
                logger.exception("approval_gate.approve_jira_failed job_id=%s", job_id)

        elif action == "reject":
            rejected_by = payload.get("rejected_by", "")
            job.state["_status"] = "SKIPPED"
            job.state["failure_reason"] = f"Plan rejected by {rejected_by}"
            job.status = "aborted"
            await self._state_store.save(job)
            try:
                from parp.integrations.jira import get_jira_client
                jira_ticket_id = job.metadata.get("jira_ticket_id", "")
                if jira_ticket_id:
                    await get_jira_client().add_comment(
                        jira_ticket_id,
                        f"PARP plan rejected by engineer ({rejected_by}). Job skipped.",
                    )
            except Exception:
                logger.exception("approval_gate.reject_jira_failed job_id=%s", job_id)
            logger.info("approval_gate.rejected job_id=%s by=%s", job_id, rejected_by)

        elif action == "modify":
            feedback = payload.get("feedback", "")
            requested_by = payload.get("requested_by", "")
            job.state["_status"] = "CONTEXT_BUILDING"
            job.state["plan_feedback"] = feedback
            job.status = "running"
            await self._state_store.save(job)
            await self._enqueue({
                "type": "PIPEGATE_RESUME",
                "job_id": job_id,
                "stage": on_modify,    # "plan" — re-enter plan with feedback
                "feedback": feedback,
            })
            logger.info("approval_gate.modify job_id=%s by=%s", job_id, requested_by)

        else:
            logger.warning("approval_gate.unknown_action job_id=%s action=%s", job_id, action)


# ── Implementation ─────────────────────────────────────────────────────────────

async def _send_approval_message(job: PipelineJob) -> None:
    # Read plan from job.state["plan"]["plan"] — written by PlannerTool.
    # The dispatcher stores PlannerTool's return dict as job.state["plan"].
    plan_stage_output: dict = job.state.get("plan") or {}
    plan_text: str = plan_stage_output.get("plan") or ""

    # jira_ticket_id is seeded into job.metadata by the dispatcher from the
    # inbound SQS message (EXECUTE_TICKET) or the triage trigger seed.
    jira_ticket_id: str = job.metadata.get("jira_ticket_id") or ""

    if not plan_text:
        logger.error("approval_gate.plan_missing job_id=%s", job.job_id)
        return

    cfg = get_settings()
    slack = get_slack_client()

    confidence = extract_confidence(plan_text)
    files_in_scope = extract_files_in_scope(plan_text)

    blocks = slack.build_plan_approval_blocks(
        job_id=job.job_id,
        jira_ticket_id=jira_ticket_id,
        plan=plan_text,
        confidence=confidence,
        files_in_scope=files_in_scope,
    )

    # APM evidence is stored under job.state["context"]["apm_evidence"] —
    # written by ContextTool. The merged version (historical + fresh 24h) lives here.
    context_output: dict = job.state.get("context") or {}
    apm_evidence: dict = context_output.get("apm_evidence") or {}
    if apm_evidence:
        blocks = _inject_apm_block(blocks, apm_evidence)

    if not cfg.slack_calls_enabled:
        logger.warning(
            "approval_gate.slack_skipped job_id=%s — SLACK_CALLS_ENABLED=false, "
            "message would go to %s", job.job_id, cfg.slack_channel_reliability,
        )
        logger.info("approval_gate.preview confidence=%s files=%s", confidence,
                    ", ".join(files_in_scope) or "see plan")
    else:
        try:
            ts = await slack.post_message(
                channel=cfg.slack_channel_reliability,
                text=f"PARP plan ready for `{jira_ticket_id}` — approval needed",
                blocks=blocks,
            )
            # await: Slack is a network call — yields control to the event loop.
            # Java equivalent: CompletableFuture.get() but async (non-blocking).
            logger.info("approval_gate.posted job_id=%s ts=%s", job.job_id, ts)
        except Exception:
            logger.exception("approval_gate.slack_post_failed job_id=%s", job.job_id)

    timeout_task = asyncio.create_task(_approval_timeout_watcher(job.job_id))
    _ = timeout_task  # hold reference so GC doesn't collect mid-execution

    logger.info(
        "approval_gate.awaiting_approval job_id=%s jira=%s confidence=%s",
        job.job_id, jira_ticket_id, confidence,
    )


def _inject_apm_block(blocks: list[dict], apm_evidence: dict) -> list[dict]:
    """Insert APM trace evidence between the plan text and the approval buttons."""
    slow_spans = apm_evidence.get("slow_spans", [])
    if not slow_spans:
        return blocks

    span_lines = []
    for span in slow_spans[:MAX_SLOW_SPANS_IN_SLACK]:
        marker = " 🔴 *N+1*" if span.get("is_n_plus_one") else ""
        span_lines.append(
            f"`{span['span_name']}` × {span['call_count']} calls "
            f"@ {span['avg_duration_ms']:.0f}ms each{marker}"
        )

    total_ms = apm_evidence.get("total_duration_ms", 0)
    db_ms = apm_evidence.get("db_time_ms", 0)
    db_pct = (db_ms / total_ms * 100) if total_ms else 0
    trace_url = apm_evidence.get("trace_viewer_url", "")
    trace_link = f"<{trace_url}|View in Datadog>" if trace_url else ""

    apm_block = {
        "type": "section",
        "text": {
            "type": "mrkdwn",
            "text": (
                f"*APM Trace Evidence*\n"
                f"Total: `{total_ms:.0f}ms` — DB: `{db_ms:.0f}ms` ({db_pct:.0f}% of request)\n\n"
                + "\n".join(span_lines)
                + (f"\n\n{trace_link}" if trace_link else "")
            ),
        },
    }

    insertion_idx = next(
        (i for i, block in reversed(list(enumerate(blocks))) if block.get("type") == "divider"),
        len(blocks) - 1,
    )
    return blocks[:insertion_idx] + [apm_block, {"type": "divider"}] + blocks[insertion_idx:]


async def _approval_timeout_watcher(job_id: str) -> None:
    cfg = get_settings()
    timeout_hours = cfg.plan_approval_timeout_hours
    reminder_hours = timeout_hours / 2

    await asyncio.sleep(reminder_hours * 3600)
    # await: asyncio.sleep yields the event loop — no thread is held while waiting.
    # Java equivalent: ScheduledExecutorService.schedule() but non-blocking.

    # The watcher is a module-level coroutine (no access to the gate instance).
    # Import the shared state store from pipeline_runner — it is the same
    # DynamoDBStateStore instance used by the pipeline for all state I/O.
    from parp.workers.pipeline_runner import _state_store as state_store

    job = await state_store.load(job_id)
    if job and job.state.get("_status") == "PENDING_PLAN_APPROVAL":
        await _send_reminder(job)

    await asyncio.sleep(reminder_hours * 3600)
    job = await state_store.load(job_id)

    if job and job.state.get("_status") == "PENDING_PLAN_APPROVAL":
        job.state["_status"] = "EXPIRED"
        job.state["failure_reason"] = f"Plan approval not received within {timeout_hours}h"
        job.status = "aborted"
        await state_store.save(job)
        logger.warning("approval_gate.expired job_id=%s", job_id)
        await _send_expired_notification(job)


async def _send_reminder(job: PipelineJob) -> None:
    try:
        cfg = get_settings()
        jira_ticket_id = job.metadata.get("jira_ticket_id", "unknown")
        await get_slack_client().post_message(
            channel=cfg.slack_channel_reliability,
            text=(
                f"Reminder: PARP plan for `{jira_ticket_id}` is still awaiting approval. "
                f"It will expire in {cfg.plan_approval_timeout_hours // 2}h if not actioned."
            ),
        )
    except Exception:
        logger.exception("approval_gate.reminder_failed job_id=%s", job.job_id)


async def _send_expired_notification(job: PipelineJob) -> None:
    try:
        cfg = get_settings()
        jira_ticket_id = job.metadata.get("jira_ticket_id", "unknown")
        await get_slack_client().post_message(
            channel=cfg.slack_alerts_channel,
            text=(
                f"⚠️ PARP job for `{jira_ticket_id}` expired — "
                f"plan approval not received within {cfg.plan_approval_timeout_hours}h. "
                f"Re-trigger via: `POST /jobs/enqueue {{\"jira_ticket_id\": \"{jira_ticket_id}\"}}`"
            ),
        )
    except Exception:
        logger.exception("approval_gate.expired_notify_failed job_id=%s", job.job_id)
