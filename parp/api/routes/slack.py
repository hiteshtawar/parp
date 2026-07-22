"""Slack interactive callback handler — plan approval and leadership gates."""
from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from fastapi import APIRouter, Form, Request, Response

from parp.api.middleware.signature_verify import verify_slack_signature

logger = logging.getLogger(__name__)
router = APIRouter()


@router.post("/slack/actions")
async def slack_actions(request: Request, payload: str = Form(...)) -> Response:
    """Handle all Slack interactive component callbacks."""
    await verify_slack_signature(request)

    data = json.loads(payload)
    callback_type = data.get("type")

    if callback_type == "block_actions":
        return await _handle_block_action(data)
    elif callback_type == "view_submission":
        return await _handle_view_submission(data)

    return Response(status_code=200)


async def _handle_block_action(data: dict[str, Any]) -> Response:
    actions = data.get("actions", [])
    if not actions:
        return Response(status_code=200)

    action = actions[0]
    action_id = action["action_id"]
    job_id = action["value"]          # all buttons now carry job_id as value
    user_id = data["user"]["id"]

    # Import here (not module-level) so settings are loaded before gates are accessed.
    from parp.workers.pipeline_runner import engineer_gate, leadership_gate

    # ── Part 1: Leadership gate (Execute Now / Backlog / Delete) ──────────────
    if action_id == "execute_now":
        await leadership_gate.on_verdict(job_id, "approve", {"approved_by": user_id})
        return Response(
            content=json.dumps({"text": f"Executing — approved by <@{user_id}>"}),
            media_type="application/json",
        )

    if action_id == "move_to_backlog":
        await leadership_gate.on_verdict(job_id, "reject", {"rejected_by": user_id})
        return Response(
            content=json.dumps({"text": f"Moved to backlog by <@{user_id}>"}),
            media_type="application/json",
        )

    if action_id == "delete_signal":
        await leadership_gate.on_verdict(
            job_id, "reject",
            {"rejected_by": user_id, "delete": True},
        )
        return Response(
            content=json.dumps({"text": f"Signal deleted by <@{user_id}>. Suppressed for 14 days."}),
            media_type="application/json",
        )

    # ── Part 2: Engineer plan approval gate ───────────────────────────────────
    if action_id == "plan_approve":
        await engineer_gate.on_verdict(job_id, "approve", {"approved_by": user_id})
        return Response(
            content=json.dumps({"text": f"Plan approved by <@{user_id}>. Generating code..."}),
            media_type="application/json",
        )

    if action_id == "plan_reject":
        await engineer_gate.on_verdict(job_id, "reject", {"rejected_by": user_id})
        return Response(
            content=json.dumps({"text": f"Plan rejected by <@{user_id}>. Job skipped."}),
            media_type="application/json",
        )

    if action_id == "plan_modify":
        from parp.integrations.slack import get_slack_client
        slack = get_slack_client()
        modal = slack.build_modify_modal(job_id)
        await slack.open_modal(trigger_id=data["trigger_id"], view=modal)
        return Response(status_code=200)

    return Response(status_code=200)


async def _handle_view_submission(data: dict[str, Any]) -> Response:
    callback_id = data["view"]["callback_id"]
    if not callback_id.startswith("plan_modify_submit_"):
        return Response(status_code=200)

    job_id = data["view"]["private_metadata"]
    values = data["view"]["state"]["values"]
    feedback = values["feedback_block"]["feedback_input"]["value"]
    user_id = data["user"]["id"]

    from parp.workers.pipeline_runner import engineer_gate
    await engineer_gate.on_verdict(
        job_id, "modify",
        {"feedback": feedback, "requested_by": user_id},
    )
    return Response(status_code=200)
