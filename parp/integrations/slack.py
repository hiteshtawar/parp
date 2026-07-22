"""Async Slack client — socket mode (local) or HTTP mode (prod)."""
from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)


class SlackClient:
    """
    Async Slack client wrapping slack_sdk.web.async_client.AsyncWebClient.

    All methods are natively async — no asyncio.to_thread() needed.
    The SDK uses httpx under the hood and yields to the event loop on every API call.

    Used for:
      - Post messages and DMs (plan approvals, anomaly alerts, PR notifications)
      - Update existing messages (e.g. after plan approval, update buttons to "Approved")
      - Open modals (plan modification feedback form)
      - Build Slack Block Kit payloads (plan approval blocks, APM evidence blocks)

    Java equivalent: a @Service that wraps a RestTemplate or WebClient pointing
    at the Slack Web API, with pre-built message factory methods.
    """

    def __init__(self) -> None:
        from parp.config import get_settings
        self._cfg = get_settings()
        from slack_sdk.web.async_client import AsyncWebClient
        self._client = AsyncWebClient(token=self._cfg.slack_bot_token)

    async def post_message(self, channel: str, text: str, blocks: list[dict] | None = None) -> str:
        kwargs: dict[str, Any] = {"channel": channel, "text": text}
        if blocks:
            kwargs["blocks"] = blocks
        response = await self._client.chat_postMessage(**kwargs)
        ts = response["ts"]
        logger.info("slack.posted channel=%s ts=%s", channel, ts)
        return ts

    async def send_dm(self, user_id: str, text: str, blocks: list[dict] | None = None) -> str:
        open_response = await self._client.conversations_open(users=user_id)
        channel = open_response["channel"]["id"]
        return await self.post_message(channel=channel, text=text, blocks=blocks)

    async def update_message(self, channel: str, ts: str, text: str, blocks: list[dict] | None = None) -> None:
        kwargs: dict[str, Any] = {"channel": channel, "ts": ts, "text": text}
        if blocks:
            kwargs["blocks"] = blocks
        await self._client.chat_update(**kwargs)

    async def open_modal(self, trigger_id: str, view: dict) -> None:
        await self._client.views_open(trigger_id=trigger_id, view=view)

    def build_plan_approval_blocks(
        self,
        job_id: str,
        jira_ticket_id: str,
        plan: str,
        confidence: str,
        files_in_scope: list[str],
    ) -> list[dict]:
        files_text = "\n".join(f"• `{f}`" for f in files_in_scope) if files_in_scope else "_Not specified_"
        truncated_plan = plan[:2800] + "..." if len(plan) > 2800 else plan
        return [
            {
                "type": "header",
                "text": {"type": "plain_text", "text": f"PARP Plan Ready — {jira_ticket_id}"},
            },
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": f"*Confidence:* `{confidence}`\n*Files in scope:*\n{files_text}",
                },
            },
            {"type": "divider"},
            {
                "type": "section",
                "text": {"type": "mrkdwn", "text": f"*Remediation Plan:*\n```{truncated_plan}```"},
            },
            {"type": "divider"},
            {
                "type": "actions",
                "block_id": f"plan_approval_{job_id}",
                "elements": [
                    {
                        "type": "button",
                        "text": {"type": "plain_text", "text": "Approve"},
                        "style": "primary",
                        "action_id": "plan_approve",
                        "value": job_id,
                    },
                    {
                        "type": "button",
                        "text": {"type": "plain_text", "text": "Modify"},
                        "action_id": "plan_modify",
                        "value": job_id,
                    },
                    {
                        "type": "button",
                        "text": {"type": "plain_text", "text": "Reject"},
                        "style": "danger",
                        "action_id": "plan_reject",
                        "value": job_id,
                        "confirm": {
                            "title": {"type": "plain_text", "text": "Reject this plan?"},
                            "text": {"type": "mrkdwn", "text": "The job will be marked SKIPPED."},
                            "confirm": {"type": "plain_text", "text": "Reject"},
                            "deny": {"type": "plain_text", "text": "Cancel"},
                        },
                    },
                ],
            },
        ]

    def build_modify_modal(self, job_id: str) -> dict:
        return {
            "type": "modal",
            "callback_id": f"plan_modify_submit_{job_id}",
            "title": {"type": "plain_text", "text": "Modify Plan"},
            "submit": {"type": "plain_text", "text": "Submit Feedback"},
            "close": {"type": "plain_text", "text": "Cancel"},
            "private_metadata": job_id,
            "blocks": [
                {
                    "type": "input",
                    "block_id": "feedback_block",
                    "element": {
                        "type": "plain_text_input",
                        "action_id": "feedback_input",
                        "multiline": True,
                        "placeholder": {
                            "type": "plain_text",
                            "text": "Describe what to change in the plan...",
                        },
                    },
                    "label": {"type": "plain_text", "text": "Your feedback"},
                }
            ],
        }


_slack_client: SlackClient | None = None


def get_slack_client() -> SlackClient:
    global _slack_client
    if _slack_client is None:
        _slack_client = SlackClient()
    return _slack_client
