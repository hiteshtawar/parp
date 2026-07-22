"""
LeadershipGate — the "Execute Now / Move to Backlog / Delete" human gate.

Implements pipegate.GateTransport. This is the gate between Part 1 (triage)
and Part 2 (execution). It posts the anomaly summary to #checkout-leadership
with three buttons:

  [Execute Now]        → on_verdict("approve")  → pipeline advances to classify
  [Move to Backlog]    → on_verdict("reject")   → job marked aborted
  [Delete]             → on_verdict("reject")   → job marked aborted + signal deleted

Previously this Slack message was posted inside triage._process_anomaly(),
and the button callbacks directly enqueued EXECUTE_TICKET. With the unified
pipeline it becomes a proper gate stage — the job is suspended here and resumes
via on_verdict() when leadership clicks a button.

Wiring the Slack webhook:
  parp/api/routes/slack.py must call this gate's on_verdict() when the
  "execute_now", "move_to_backlog", or "delete_signal" action_id is received.
  See the on_verdict() docstring for the exact call signature.
"""
from __future__ import annotations

import logging
from typing import Any, Callable, Coroutine

from parp.config import get_settings
from parp.constants import MAX_SLOW_SPANS_IN_SLACK
from parp.integrations.dynamodb import get_signals_table
from parp.integrations.slack import get_slack_client
from pipegate.core.job import PipelineJob
from pipegate.core.protocols import GateConfig
from pipegate.state.store import PipelineStateStore

logger = logging.getLogger(__name__)


class LeadershipGate:
    """
    pipegate.GateTransport — leadership approval before execution begins.

    send()       → reads anomaly metadata from job.state, builds Slack Block Kit
                   message with Execute / Backlog / Delete buttons, posts it.

    on_verdict() → called by parp/api/routes/slack.py when a button is clicked.
                   "approve"  → enqueues PIPEGATE_RESUME so the pipeline advances.
                   "reject"   → marks job aborted; optionally deletes the signal.
    """
    name = "slack_leadership"

    def __init__(
        self,
        enqueue: Callable[[dict[str, Any]], Coroutine],
        state_store: PipelineStateStore,
    ) -> None:
        """
        Args:
            enqueue:     Coroutine that sends one SQS message dict.
                         Used by on_verdict to resume the pipeline after approval.
            state_store: Used to update job status on verdict.
        """
        self._enqueue = enqueue
        self._state_store = state_store

    async def send(self, job: PipelineJob, config: GateConfig) -> None:
        """Post the anomaly summary + Execute/Backlog/Delete buttons to Slack."""
        cfg = get_settings()
        slack = get_slack_client()

        # Anomaly metadata is seeded into job.metadata by TriageTool (via _spawn_job).
        # Read from metadata — the dedicated column for application seed context.
        jira_ticket_id = job.metadata.get("jira_ticket_id", "unknown")
        service = job.metadata.get("service", "unknown")
        metric_type = job.metadata.get("metric_type", "unknown")
        severity = job.metadata.get("severity", "MEDIUM")
        delta_pct = float(job.metadata.get("delta_pct", 0))
        apm_evidence = job.metadata.get("apm_evidence", {})
        anomaly_summary = job.metadata.get("anomaly_summary", "Anomaly detected")

        severity_emoji = {
            "CRITICAL": ":red_circle:", "HIGH": ":large_orange_circle:",
            "MEDIUM": ":large_yellow_circle:", "LOW": ":white_circle:",
        }.get(severity, ":white_circle:")

        blocks = [
            {
                "type": "header",
                "text": {
                    "type": "plain_text",
                    "text": f"{severity_emoji} PARP Anomaly Detected — {service}",
                },
            },
            {
                "type": "section",
                "fields": [
                    {"type": "mrkdwn", "text": f"*Metric:*\n`{metric_type}`"},
                    {"type": "mrkdwn", "text": f"*Change:*\n`{delta_pct:+.1f}%`"},
                    {"type": "mrkdwn", "text": f"*Severity:*\n{severity}"},
                    {
                        "type": "mrkdwn",
                        "text": (
                            f"*Jira:* <https://yourorg.atlassian.net/browse/"
                            f"{jira_ticket_id}|{jira_ticket_id}>"
                        ),
                    },
                ],
            },
            {
                "type": "section",
                "text": {"type": "mrkdwn", "text": f"*Summary:* {anomaly_summary}"},
            },
            *_build_apm_blocks(apm_evidence),
            {"type": "divider"},
            {
                "type": "actions",
                "elements": [
                    {
                        "type": "button",
                        "text": {"type": "plain_text", "text": "Execute Now"},
                        "style": "primary",
                        "action_id": "execute_now",
                        # job_id in the value lets the Slack webhook route call on_verdict
                        "value": job.job_id,
                    },
                    {
                        "type": "button",
                        "text": {"type": "plain_text", "text": "Move to Backlog"},
                        "action_id": "move_to_backlog",
                        "value": job.job_id,
                    },
                    {
                        "type": "button",
                        "text": {"type": "plain_text", "text": "Delete"},
                        "style": "danger",
                        "action_id": "delete_signal",
                        "value": job.job_id,
                    },
                ],
            },
        ]

        if not cfg.slack_calls_enabled:
            logger.warning(
                "leadership_gate.slack_skipped job_id=%s — SLACK_CALLS_ENABLED=false",
                job.job_id,
            )
            logger.info(
                "leadership_gate.preview job_id=%s ticket=%s severity=%s",
                job.job_id, jira_ticket_id, severity,
            )
            return

        try:
            await slack.post_message(
                channel=cfg.slack_leadership_channel,
                text=f"PARP anomaly on {service}: {metric_type} {delta_pct:+.1f}% — {jira_ticket_id}",
                blocks=blocks,
            )
            logger.info(
                "leadership_gate.posted job_id=%s channel=%s",
                job.job_id, cfg.slack_leadership_channel,
            )
        except Exception:
            logger.exception("leadership_gate.send_failed job_id=%s", job.job_id)

    async def on_verdict(
        self, job_id: str, action: str, payload: dict[str, Any]
    ) -> None:
        """
        Handle the leadership decision.

        Called by parp/api/routes/slack.py for action_ids:
          "execute_now"     → action="approve"
          "move_to_backlog" → action="reject"
          "delete_signal"   → action="reject", payload={"delete": True}

        On approve: enqueues PIPEGATE_RESUME so the pipeline advances to classify.
        On reject:  marks job aborted; deletes the signal record if payload["delete"].
        """
        job = await self._state_store.load(job_id)
        if not job:
            logger.warning("leadership_gate.on_verdict.job_not_found job_id=%s", job_id)
            return

        gate_cfg = job.state.get("_gate", {})
        on_approve = gate_cfg.get("on_approve", job.current_stage)

        if action == "approve":
            job.state["_status"] = "QUEUED"
            job.status = "running"
            await self._state_store.save(job)
            await self._enqueue({
                "type": "PIPEGATE_RESUME",
                "job_id": job_id,
                "stage": on_approve,   # "classify" — advances past the leadership gate
            })
            logger.info("leadership_gate.approved job_id=%s resume_stage=%s", job_id, on_approve)

        elif action == "reject":
            reject_reason = "Moved to backlog" if not payload.get("delete") else "Deleted by leadership"
            job.state["_status"] = "SKIPPED"
            job.state["failure_reason"] = reject_reason
            job.status = "aborted"
            await self._state_store.save(job)
            logger.info("leadership_gate.rejected job_id=%s delete=%s", job_id, payload.get("delete"))

            if payload.get("delete"):
                fingerprint = job.metadata.get("fingerprint_hash", "")
                if fingerprint:
                    try:
                        await get_signals_table().delete(fingerprint)
                        logger.info("leadership_gate.signal_deleted fingerprint=%s", fingerprint)
                    except Exception:
                        logger.exception("leadership_gate.signal_delete_failed fingerprint=%s", fingerprint)

        else:
            logger.warning("leadership_gate.unknown_action job_id=%s action=%s", job_id, action)


def _build_apm_blocks(apm_evidence: dict[str, Any]) -> list[dict]:
    """Slack blocks for APM span evidence — shown between summary and buttons."""
    slow_spans = apm_evidence.get("slow_spans", [])
    if not slow_spans:
        return []

    span_lines = []
    for s in slow_spans[:MAX_SLOW_SPANS_IN_SLACK]:
        marker = " 🔴 *N+1*" if s.get("is_n_plus_one") else ""
        span_lines.append(
            f"`{s['span_name']}` × {s['call_count']} @ {s['avg_duration_ms']:.0f}ms{marker}"
        )

    total_ms = apm_evidence.get("total_duration_ms", 0)
    db_ms = apm_evidence.get("db_time_ms", 0)
    db_pct = (db_ms / total_ms * 100) if total_ms else 0
    trace_url = apm_evidence.get("trace_viewer_url", "")

    return [
        {"type": "divider"},
        {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": (
                    f"*APM Trace Evidence*\n"
                    f"Total: `{total_ms:.0f}ms` · DB: `{db_ms:.0f}ms` ({db_pct:.0f}%)\n\n"
                    + "\n".join(span_lines)
                    + (f"\n\n<{trace_url}|View trace>" if trace_url else "")
                ),
            },
        },
    ]
