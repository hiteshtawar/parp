"""Jira REST API v3 async client via httpx."""
from __future__ import annotations

import base64
import logging
from typing import Any

import httpx

from parp.config import get_settings

logger = logging.getLogger(__name__)


class JiraClient:
    """
    Async Jira REST API v3 client via httpx.

    All methods are natively async — uses httpx.AsyncClient which yields to the
    event loop on every HTTP call. No asyncio.to_thread() needed.

    Used for:
      - create_ticket: Part 1 creates a Jira issue for each new anomaly signal
      - get_ticket: Stage 0 fetches ticket body for classifier, Stage 5 fetches assignee
      - add_comment: Stage 4 comments on failure, Stage 5 links PR
      - transition_ticket: Stage 5 moves ticket to "In Review" after PR is opened

    Includes a local dev stub (returns a fake ticket ID) when jira_api_token is not set,
    so the full pipeline can run without a real Jira account.

    Java equivalent: a @Repository that wraps an httpx RestClient pointing at
    the Jira Cloud REST API, with typed methods for each operation.
    """

    def __init__(self) -> None:
        self._cfg = get_settings()
        credentials = f"{self._cfg.jira_user_email}:{self._cfg.jira_api_token}"
        token = base64.b64encode(credentials.encode()).decode()
        self._headers = {
            "Authorization": f"Basic {token}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        self._base = self._cfg.jira_base_url.rstrip("/")

    async def create_ticket(
        self,
        summary: str,
        description: str,
        issue_type: str = "Bug",
        priority: str = "High",
        labels: list[str] | None = None,
    ) -> str:
        """Creates a Jira issue and returns the ticket ID (e.g. 'CHECKOUT-042')."""
        payload: dict[str, Any] = {
            "fields": {
                "project": {"key": self._cfg.jira_project_key},
                "summary": summary,
                "description": {
                    "type": "doc",
                    "version": 1,
                    "content": [
                        {
                            "type": "paragraph",
                            "content": [{"type": "text", "text": description}],
                        }
                    ],
                },
                "issuetype": {"name": issue_type},
                "priority": {"name": priority},
            }
        }
        if labels:
            payload["fields"]["labels"] = labels

        if not self._base or not self._cfg.jira_api_token:
            # Local dev stub — return a predictable fake ticket ID
            fake_id = f"{self._cfg.jira_project_key}-{abs(hash(summary)) % 9000 + 1000}"
            logger.info("jira.create_ticket.stub id=%s summary=%s", fake_id, summary[:50])
            return fake_id

        async with httpx.AsyncClient(headers=self._headers, timeout=30) as client:
            response = await client.post(
                f"{self._base}/rest/api/3/issue",
                json=payload,
            )
            response.raise_for_status()
            data = response.json()

        ticket_id = data["key"]
        logger.info("jira.ticket_created id=%s summary=%s", ticket_id, summary[:50])
        return ticket_id

    async def get_ticket(self, ticket_id: str) -> dict[str, Any]:
        async with httpx.AsyncClient(headers=self._headers, timeout=30) as client:
            response = await client.get(f"{self._base}/rest/api/3/issue/{ticket_id}")
            response.raise_for_status()
            return response.json()

    async def add_comment(self, ticket_id: str, body: str) -> None:
        payload = {
            "body": {
                "type": "doc",
                "version": 1,
                "content": [
                    {
                        "type": "paragraph",
                        "content": [{"type": "text", "text": body}],
                    }
                ],
            }
        }
        async with httpx.AsyncClient(headers=self._headers, timeout=30) as client:
            response = await client.post(
                f"{self._base}/rest/api/3/issue/{ticket_id}/comment",
                json=payload,
            )
            response.raise_for_status()
        logger.info("jira.comment_added ticket=%s", ticket_id)

    async def transition_ticket(self, ticket_id: str, transition_name: str) -> None:
        async with httpx.AsyncClient(headers=self._headers, timeout=30) as client:
            trans_response = await client.get(
                f"{self._base}/rest/api/3/issue/{ticket_id}/transitions"
            )
            trans_response.raise_for_status()
            transitions = trans_response.json().get("transitions", [])

        transition_id = next(
            (t["id"] for t in transitions if t["name"].lower() == transition_name.lower()),
            None,
        )
        if not transition_id:
            logger.warning("jira.transition_not_found ticket=%s name=%s", ticket_id, transition_name)
            return

        async with httpx.AsyncClient(headers=self._headers, timeout=30) as client:
            response = await client.post(
                f"{self._base}/rest/api/3/issue/{ticket_id}/transitions",
                json={"transition": {"id": transition_id}},
            )
            response.raise_for_status()
        logger.info("jira.transitioned ticket=%s to=%s", ticket_id, transition_name)


_jira_client: JiraClient | None = None


def get_jira_client() -> JiraClient:
    global _jira_client
    if _jira_client is None:
        _jira_client = JiraClient()
    return _jira_client
