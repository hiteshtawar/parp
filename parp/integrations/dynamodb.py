"""
Typed DynamoDB helpers for parp_jobs and parp_signals tables.
All operations are async via aioboto3.
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

import aioboto3
from boto3.dynamodb.conditions import Key
from decimal import Decimal

from parp.config import get_settings
from parp.models.job import JobRecord, JobStatus
from parp.models.signal import SignalRecord, SignalStatus

logger = logging.getLogger(__name__)

_session = aioboto3.Session()


def _floats_to_decimal(value: object) -> object:
    """
    Recursively convert all float values to Decimal before writing to DynamoDB.
    DynamoDB's boto3 serializer rejects Python floats — Decimal is required.
    Java equivalent: there is no float/BigDecimal mismatch in the Java SDK,
    this is a Python-specific boto3 constraint.
    """
    if isinstance(value, float):
        return Decimal(str(value))
    if isinstance(value, dict):
        return {key: _floats_to_decimal(val) for key, val in value.items()}
    if isinstance(value, list):
        return [_floats_to_decimal(item) for item in value]
    return value


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class JobsTable:
    def __init__(self) -> None:
        self._cfg = get_settings()
        self._table_name = self._cfg.dynamodb_jobs_table

    async def put(self, job: JobRecord) -> None:
        async with _session.resource("dynamodb", **self._cfg.boto3_kwargs) as ddb:
            table = await ddb.Table(self._table_name)
            await table.put_item(Item=_floats_to_decimal(job.to_dynamo()))
        logger.info("job.created job_id=%s jira=%s", job.job_id, job.jira_ticket_id)

    async def get(self, job_id: str) -> JobRecord | None:
        async with _session.resource("dynamodb", **self._cfg.boto3_kwargs) as ddb:
            table = await ddb.Table(self._table_name)
            response = await table.get_item(
                Key={"job_id": job_id},
                ConsistentRead=True,
            )
        item = response.get("Item")
        return JobRecord.from_dynamo(item) if item else None

    async def get_by_jira_ticket(self, jira_ticket_id: str) -> JobRecord | None:
        async with _session.resource("dynamodb", **self._cfg.boto3_kwargs) as ddb:
            table = await ddb.Table(self._table_name)
            response = await table.query(
                IndexName="jira_ticket_id-index",
                KeyConditionExpression=Key("jira_ticket_id").eq(jira_ticket_id),
                Limit=1,
            )
        items = response.get("Items", [])
        return JobRecord.from_dynamo(items[0]) if items else None

    async def update_status(
        self,
        job_id: str,
        status: JobStatus,
        extra: dict[str, Any] | None = None,
    ) -> None:
        updates: dict[str, Any] = {"status": status.value, "updated_at": _now_iso()}
        if extra:
            updates.update(extra)

        # DynamoDB rejects Python floats — convert all floats to Decimal recursively
        updates = _floats_to_decimal(updates)

        expr = "SET " + ", ".join(f"#k{i} = :v{i}" for i, k in enumerate(updates))
        names = {f"#k{i}": k for i, k in enumerate(updates)}
        values = {f":v{i}": v for i, v in enumerate(updates.values())}

        async with _session.resource("dynamodb", **self._cfg.boto3_kwargs) as ddb:
            table = await ddb.Table(self._table_name)
            await table.update_item(
                Key={"job_id": job_id},
                UpdateExpression=expr,
                ExpressionAttributeNames=names,
                ExpressionAttributeValues=values,
            )
        logger.info("job.status_updated job_id=%s status=%s", job_id, status.value)

    async def list_by_status(self, status: JobStatus, limit: int = 50) -> list[JobRecord]:
        async with _session.resource("dynamodb", **self._cfg.boto3_kwargs) as ddb:
            table = await ddb.Table(self._table_name)
            response = await table.query(
                IndexName="status-updated_at-index",
                KeyConditionExpression=Key("status").eq(status.value),
                ScanIndexForward=False,
                Limit=limit,
            )
        return [JobRecord.from_dynamo(i) for i in response.get("Items", [])]


class SignalsTable:
    def __init__(self) -> None:
        self._cfg = get_settings()
        self._table_name = self._cfg.dynamodb_signals_table

    async def put_if_not_exists(self, signal: SignalRecord) -> bool:
        """Conditional write — returns True if created, False if fingerprint already exists."""
        async with _session.resource("dynamodb", **self._cfg.boto3_kwargs) as ddb:
            table = await ddb.Table(self._table_name)
            try:
                await table.put_item(
                    Item=signal.to_dynamo(),
                    ConditionExpression="attribute_not_exists(fingerprint_hash)",
                )
                logger.info("signal.created fingerprint=%s", signal.fingerprint_hash)
                return True
            except ddb.meta.client.exceptions.ConditionalCheckFailedException:
                logger.debug("signal.exists fingerprint=%s", signal.fingerprint_hash)
                return False

    async def get(self, fingerprint_hash: str) -> SignalRecord | None:
        async with _session.resource("dynamodb", **self._cfg.boto3_kwargs) as ddb:
            table = await ddb.Table(self._table_name)
            response = await table.get_item(
                Key={"fingerprint_hash": fingerprint_hash},
                ConsistentRead=True,
            )
        item = response.get("Item")
        return SignalRecord.from_dynamo(item) if item else None

    async def update_status(
        self,
        fingerprint_hash: str,
        status: SignalStatus,
        extra: dict[str, Any] | None = None,
    ) -> None:
        updates: dict[str, Any] = {"status": status.value, "updated_at": _now_iso()}
        if extra:
            updates.update(extra)

        # DynamoDB rejects Python floats — convert all floats to Decimal recursively
        updates = _floats_to_decimal(updates)

        expr = "SET " + ", ".join(f"#k{i} = :v{i}" for i, k in enumerate(updates))
        names = {f"#k{i}": k for i, k in enumerate(updates)}
        values = {f":v{i}": v for i, v in enumerate(updates.values())}

        async with _session.resource("dynamodb", **self._cfg.boto3_kwargs) as ddb:
            table = await ddb.Table(self._table_name)
            await table.update_item(
                Key={"fingerprint_hash": fingerprint_hash},
                UpdateExpression=expr,
                ExpressionAttributeNames=names,
                ExpressionAttributeValues=values,
            )


_jobs_table: JobsTable | None = None
_signals_table: SignalsTable | None = None


def get_jobs_table() -> JobsTable:
    global _jobs_table
    if _jobs_table is None:
        _jobs_table = JobsTable()
    return _jobs_table


def get_signals_table() -> SignalsTable:
    global _signals_table
    if _signals_table is None:
        _signals_table = SignalsTable()
    return _signals_table
