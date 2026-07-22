"""GitHub webhook handler — PR merge/close events + incremental index update."""
from __future__ import annotations

import logging
import re
from typing import Any

from fastapi import APIRouter, Header, Request

from parp.api.middleware.signature_verify import verify_github_signature

logger = logging.getLogger(__name__)
router = APIRouter()


@router.post("/github/webhooks")
async def github_webhook(
    request: Request,
    x_github_event: str = Header(default=""),
    x_hub_signature_256: str = Header(default=""),
) -> dict[str, str]:
    body = await request.body()
    await verify_github_signature(body, x_hub_signature_256)

    payload = await request.json()

    if x_github_event == "pull_request":
        action = payload.get("action")
        if action == "closed":
            await _handle_pr_closed(payload)
        return {"status": "processed", "event": "pull_request", "action": action}

    return {"status": "ignored", "event": x_github_event}


async def _handle_pr_closed(payload: dict[str, Any]) -> None:
    pr = payload["pull_request"]
    merged = pr.get("merged", False)
    pr_url = pr["html_url"]
    merge_commit_sha = pr.get("merge_commit_sha")
    repo_name = payload["repository"]["name"]

    # Only process PARP-managed branches (parp/{ticket-slug}).
    head_ref = pr["head"]["ref"]
    if not head_ref.startswith("parp/"):
        logger.debug("github.webhook.not_parp_branch branch=%s", head_ref)
        return

    # Derive the jira_ticket_id from the branch slug.
    # Branch format: parp/{slug} where slug = jira_ticket_id.lower() with
    # non-alphanumeric chars replaced by "-".
    # E.g. "parp/checkout-042" → "CHECKOUT-042"
    jira_ticket_id = _jira_id_from_branch(head_ref)
    if not jira_ticket_id:
        logger.warning("github.webhook.cannot_parse_ticket branch=%s", head_ref)
        return

    # Look up the job in pipegate_jobs — single source of truth.
    from parp.workers.pipeline_runner import _state_store as state_store
    # load_by_state_key is the generic pipegate method — PARP passes the
    # field name it cares about. pipegate has no knowledge of "jira_ticket_id".
    job = await state_store.load_by_state_key("jira_ticket_id", jira_ticket_id)
    if not job:
        logger.warning("github.webhook.job_not_found jira=%s pr_url=%s", jira_ticket_id, pr_url)
        return

    # Confirm this is the job that owns this specific PR (guard against
    # multiple PARP jobs for the same ticket at different times).
    stored_pr_url = job.state.get("create_pr", {}).get("pr_url", "")
    if stored_pr_url and stored_pr_url != pr_url:
        logger.warning(
            "github.webhook.pr_url_mismatch job_id=%s stored=%s received=%s",
            job.job_id, stored_pr_url, pr_url,
        )
        return

    new_domain_status = "MERGED" if merged else "CLOSED_UNMERGED"
    job.state["_status"] = new_domain_status
    job.status = "done"
    await state_store.save(job)
    # await: DynamoDB is a network call — yields control to the event loop.
    # Java equivalent: CompletableFuture.get() but async (non-blocking).

    if merged and merge_commit_sha:
        logger.info(
            "github.pr_merged job_id=%s jira=%s pr=%s commit=%s",
            job.job_id, jira_ticket_id, pr_url, merge_commit_sha,
        )
        try:
            from parp.integrations.jira import get_jira_client
            jira = get_jira_client()
            await jira.transition_ticket(jira_ticket_id, "Done")
            await jira.add_comment(
                jira_ticket_id,
                f"PARP PR merged: {pr_url}\nCommit: {merge_commit_sha}",
            )
        except Exception:
            logger.exception("github.jira_update_failed job_id=%s", job.job_id)

        await _trigger_index_update(repo_name, merge_commit_sha)

        # Resolve the Part 1 signal in parp_signals if this job came from triage.
        fingerprint_hash = job.metadata.get("fingerprint_hash", "")
        if fingerprint_hash:
            try:
                from parp.integrations.dynamodb import get_signals_table
                from parp.models.signal import SignalStatus
                await get_signals_table().update_status(
                    fingerprint_hash, SignalStatus.RESOLVED
                )
                logger.info("github.signal_resolved fingerprint=%s", fingerprint_hash)
            except Exception:
                logger.exception("github.signal_resolve_failed fingerprint=%s", fingerprint_hash)
    else:
        logger.info(
            "github.pr_closed_unmerged job_id=%s jira=%s pr=%s",
            job.job_id, jira_ticket_id, pr_url,
        )
        try:
            from parp.integrations.jira import get_jira_client
            await get_jira_client().add_comment(
                jira_ticket_id,
                f"PARP PR closed without merge: {pr_url}",
            )
        except Exception:
            logger.exception("github.jira_comment_failed job_id=%s", job.job_id)


def _jira_id_from_branch(branch: str) -> str:
    """
    Attempt to recover the original Jira ticket ID from a PARP branch name.

    Branch format: parp/{project}-{number}[-optional-words]
    E.g. "parp/checkout-042"          → "CHECKOUT-042"
         "parp/checkout-042-fix-n1"   → "CHECKOUT-042"

    Returns an empty string when the branch does not match the expected
    Jira ID pattern — the caller logs a warning and skips the event.
    """
    slug = branch.removeprefix("parp/")
    # Match the standard Jira format: one or more word chars, a hyphen,
    # then one or more digits — the ticket key is always the first segment.
    match = re.match(r'^([a-z]+)-(\d+)', slug, re.IGNORECASE)
    if not match:
        return ""
    return f"{match.group(1).upper()}-{match.group(2)}"


async def _trigger_index_update(repo_name: str, commit_sha: str) -> None:
    """Enqueue an incremental re-index for files changed in this commit."""
    from parp.integrations.sqs import send_message
    await send_message({
        "type": "REINDEX_DELTA",
        "repo_name": repo_name,
        "commit_sha": commit_sha,
    })
    logger.info("github.index_update_queued repo=%s commit=%s", repo_name, commit_sha)
