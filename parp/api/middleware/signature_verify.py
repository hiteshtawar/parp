"""Slack and GitHub webhook signature verification."""
from __future__ import annotations

import hashlib
import hmac
import logging
import time

from fastapi import HTTPException, Request

from parp.config import get_settings

logger = logging.getLogger(__name__)


async def verify_slack_signature(request: Request) -> None:
    cfg = get_settings()
    if cfg.is_local and not cfg.slack_signing_secret:
        return  # Skip verification in local dev when secret not configured

    timestamp = request.headers.get("X-Slack-Request-Timestamp", "")
    signature = request.headers.get("X-Slack-Signature", "")
    body = await request.body()

    if abs(time.time() - float(timestamp)) > 300:
        raise HTTPException(status_code=403, detail="Slack request timestamp too old")

    sig_base = f"v0:{timestamp}:{body.decode()}"
    expected = "v0=" + hmac.new(
        cfg.slack_signing_secret.encode(),
        sig_base.encode(),
        hashlib.sha256,
    ).hexdigest()

    if not hmac.compare_digest(expected, signature):
        logger.warning("slack.signature_invalid")
        raise HTTPException(status_code=403, detail="Invalid Slack signature")


async def verify_github_signature(body: bytes, signature_header: str) -> None:
    cfg = get_settings()
    if cfg.is_local and cfg.github_webhook_secret == "local-webhook-secret":
        return  # Skip in local dev

    if not signature_header.startswith("sha256="):
        raise HTTPException(status_code=403, detail="Missing GitHub signature")

    expected = "sha256=" + hmac.new(
        cfg.github_webhook_secret.encode(),
        body,
        hashlib.sha256,
    ).hexdigest()

    if not hmac.compare_digest(expected, signature_header):
        logger.warning("github.signature_invalid")
        raise HTTPException(status_code=403, detail="Invalid GitHub signature")
