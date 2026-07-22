"""Async SQS producer and consumer helpers."""
from __future__ import annotations

import json
import logging
from typing import Any, AsyncIterator

import aioboto3

from parp.config import get_settings

logger = logging.getLogger(__name__)

_session = aioboto3.Session()


async def send_message(message: dict[str, Any], queue_url: str | None = None) -> str:
    cfg = get_settings()
    url = queue_url or cfg.sqs_queue_url
    async with _session.client("sqs", **cfg.boto3_kwargs) as sqs:
        response = await sqs.send_message(
            QueueUrl=url,
            MessageBody=json.dumps(message),
        )
    msg_id = response["MessageId"]
    logger.info("sqs.sent message_id=%s type=%s", msg_id, message.get("type"))
    return msg_id


async def receive_messages(
    queue_url: str | None = None,
    max_messages: int = 1,
    wait_seconds: int | None = None,
) -> list[dict[str, Any]]:
    cfg = get_settings()
    url = queue_url or cfg.sqs_queue_url
    wait = wait_seconds if wait_seconds is not None else cfg.sqs_wait_seconds

    async with _session.client("sqs", **cfg.boto3_kwargs) as sqs:
        response = await sqs.receive_message(
            QueueUrl=url,
            MaxNumberOfMessages=max_messages,
            WaitTimeSeconds=wait,
            VisibilityTimeout=cfg.sqs_visibility_timeout,
            AttributeNames=["All"],
        )
    return response.get("Messages", [])


async def delete_message(receipt_handle: str, queue_url: str | None = None) -> None:
    cfg = get_settings()
    url = queue_url or cfg.sqs_queue_url
    async with _session.client("sqs", **cfg.boto3_kwargs) as sqs:
        await sqs.delete_message(QueueUrl=url, ReceiptHandle=receipt_handle)


async def extend_visibility(
    receipt_handle: str,
    timeout_seconds: int = 300,
    queue_url: str | None = None,
) -> None:
    """Extend visibility timeout mid-processing to prevent re-delivery."""
    cfg = get_settings()
    url = queue_url or cfg.sqs_queue_url
    async with _session.client("sqs", **cfg.boto3_kwargs) as sqs:
        await sqs.change_message_visibility(
            QueueUrl=url,
            ReceiptHandle=receipt_handle,
            VisibilityTimeout=timeout_seconds,
        )
